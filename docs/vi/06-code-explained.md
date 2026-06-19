# 06 — Giải nghĩa source code từ trên xuống

Mục tiêu: sau khi đọc xong bạn nhìn vào *bất kỳ* file nào trong repo và hiểu được vai trò + từng tham số.

Cách đọc: từng section là 1 file / 1 cụm file. Đoạn code in trong khung là trích nguyên văn. Chú thích cho từng dòng có ký hiệu `→`.

---

## Mục lục

1. [Bird's-eye view: cái gì gọi cái gì](#1-birds-eye-view)
2. [`Makefile` — danh sách lệnh](#2-makefile)
3. [`infra/docker-compose/compose.yml` — hạ tầng](#3-compose)
4. [`compose.dev.yml` — override local](#4-compose-dev)
5. [Init scripts — `bootstrap.sh` + 2 Python helper](#5-init-scripts)
6. [`spark-defaults.conf` — cấu hình Spark](#6-spark-conf)
7. [Trino config](#7-trino-conf)
8. [`catalog/` — spec table dạng YAML](#8-catalog)
9. [`contracts/` — DQ checks](#9-contracts)
10. [`pyproject.toml` — Python project](#10-pyproject)
11. [`src/data_platform/` — package chính](#11-src)
12. [`airflow/dags/` — DAG factory + DAG files](#12-airflow)
13. [`tests/` — unit + integration](#13-tests)
14. [Trace 1 row data đi xuyên hệ thống](#14-trace)

---

## 1. Bird's-eye view

Khi bạn gõ `make run-erp-bronze`, chuỗi event sau xảy ra:

```
make run-erp-bronze
  → make spark-deps            (pip install click, pydantic, ...)
  → make run JOB=bronze.ingest_erp_customer_extra
      → docker compose exec spark-master spark-submit
          → python -m data_platform.cli run bronze.ingest_erp_customer_extra
              → cli.py parse argument
              → importlib → data_platform.transform.bronze.ingest_erp_customer_extra
              → call run()
                  → build_spark()                        # tạo SparkSession + Iceberg + S3 config
                  → read_landing_csv()                   # s3a://landing/source_erp/cust_az12.csv
                  → withColumn(_ingest_ts)
                  → write.format("iceberg").mode("append").saveAsTable(TARGET)
                      → Iceberg gọi Lakekeeper REST: POST /v1/{prefix}/namespaces/bronze/tables
                      → Spark ghi Parquet vào s3a://lakehouse/warehouse/bronze/erp_customer_extra/data/
                      → Lakekeeper cập nhật snapshot trong Postgres
```

3 entry point chính của hệ thống:

| Entry | Khi dùng | Code chính |
|---|---|---|
| `Makefile` | Dev gõ tay | shell + docker compose |
| `airflow/dags/...` | Production scheduled | Python → SparkSubmitOperator |
| `pytest tests/` | CI / TDD | Python local Spark |

Cả 3 đều cuối cùng gọi cùng 1 hàm `run()` trong `src/data_platform/transform/...`. Đây là **single source of truth** cho logic — Makefile/Airflow/test chỉ là cách trigger khác nhau.

---

<a id="2-makefile"></a>
## 2. `Makefile` — danh sách lệnh

```makefile
.DEFAULT_GOAL := help        # → gõ `make` không tham số sẽ chạy target `help`
SHELL := /bin/bash           # → bắt buộc bash (không phải sh) để dùng heredoc, $$VAR, ...

COMPOSE := docker compose -f infra/docker-compose/compose.yml \
                          -f infra/docker-compose/compose.dev.yml
# → biến rút gọn. Mỗi target gọi $(COMPOSE) thay vì gõ full path 2 file.
# → 2 file override nhau: dev.yml ghi đè base.yml (worker dev nhỏ hơn).
```

### Target `help`

```makefile
.PHONY: help
help:
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk ...
```

- `.PHONY` — báo make: target này không phải file. Không có `.PHONY` mà repo có file tên `help` → make sẽ skip.
- `grep -E '...## ...'` — chỉ lấy dòng target có comment `##`. Đó là format tự document.
- `awk` — format đẹp ra `  target              comment`.

### Target `up`, `down`, `nuke`, `ps`, `logs`

```makefile
.PHONY: up
up: ## Bring the full stack up
	$(COMPOSE) up -d
```

- `-d` — detached, không block terminal.

```makefile
nuke: ## Stop and delete volumes (DESTRUCTIVE)
	$(COMPOSE) down -v
```

- `-v` — xoá volume → mất data Postgres/MinIO. Khác `down` thường giữ data.

```makefile
logs: ## Tail logs: make logs s=airflow-scheduler
	$(COMPOSE) logs -f $(s)
```

- `$(s)` — biến truyền từ command line. Gõ `make logs s=minio`.
- `-f` — follow (tail -f).

### Target `bootstrap` + `seed`

```makefile
bootstrap: ## Create MinIO buckets, Iceberg namespaces, and register tables
	$(COMPOSE) run --rm bootstrap
```

- `run --rm` — chạy 1 lần, xoá container khi xong. Khác `up` (giữ chạy).
- Service `bootstrap` định nghĩa trong compose có `profiles: ["bootstrap"]` — không tự lên khi `make up`, chỉ chạy khi gọi tay.

```makefile
seed: ## Copy example CSVs into MinIO landing bucket (via mc, no python deps)
	$(COMPOSE) run --rm bootstrap bash -c '\
		apt-get update -qq && apt-get install -y -qq curl >/dev/null 2>&1; \
		curl -sSL https://dl.min.io/client/mc/release/linux-amd64/mc -o /usr/local/bin/mc; \
		chmod +x /usr/local/bin/mc; \
		mc alias set local http://minio:9000 "$$MINIO_ROOT_USER" "$$MINIO_ROOT_PASSWORD"; \
		mc cp --recursive /opt/app/datasets/source_crm/ "local/$$LANDING_BUCKET/source_crm/" 2>/dev/null || true; \
		mc cp --recursive /opt/app/datasets/source_erp/ "local/$$LANDING_BUCKET/source_erp/" 2>/dev/null || true; \
		mc ls --recursive "local/$$LANDING_BUCKET/" \
	'
```

- `$$VAR` — `$$` thoát ký hiệu `$` của make → còn `$VAR` cho bash đọc env.
- `mc` — MinIO Client, CLI làm việc với S3 API. Cài inline mỗi lần (image python:3.11-slim không có sẵn).
- `2>/dev/null || true` — nuốt stderr + không fail nếu folder rỗng. Idempotent.
- `mc ls --recursive` ở cuối — verify content đã lên.

### Target `spark-deps` + `run`

```makefile
spark-deps: ## Install Python deps inside spark-master (idempotent, ~3s first time)
	$(COMPOSE) exec spark-master pip install -q \
		click pydantic pydantic-settings pyyaml structlog boto3
```

- Image `apache/spark` không có các deps của package `data_platform`. Cài lúc runtime.
- `-q` — quiet, tránh log dài.
- Idempotent: pip skip nếu đã cài, ~1s lần 2.

```makefile
run: spark-deps ## Run any job: make run JOB=silver.dim_customer_erp
	@test -n "$(JOB)" || (echo "usage: make run JOB=<layer>.<name>" && exit 1)
	$(COMPOSE) exec -e PYTHONPATH=/opt/app/src spark-master /opt/spark/bin/spark-submit \
		--master spark://spark-master:7077 \
		/opt/app/src/data_platform/cli.py run $(JOB)
```

- `run: spark-deps` — phụ thuộc: chạy `spark-deps` trước.
- `@test -n "$(JOB)"` — `@` ẩn echo command. `test -n` báo lỗi nếu `JOB` rỗng.
- `exec -e PYTHONPATH=/opt/app/src` — set env var TRONG LỆNH EXEC, không cần đổi container.
- `PYTHONPATH=/opt/app/src` — để Python import được `data_platform` (vì package source nằm ở `src/data_platform/`).
- `/opt/spark/bin/spark-submit` — full path vì image official không có PATH.
- `--master spark://spark-master:7077` — báo Spark chạy ở cluster mode standalone.
- `/opt/app/src/data_platform/cli.py run $(JOB)` — app + args.

### Target shortcut

```makefile
run-erp-bronze: ## Run bronze.ingest_erp_customer_extra
	$(MAKE) run JOB=bronze.ingest_erp_customer_extra
```

- `$(MAKE)` thay vì `make` — best practice để xử lý parallel + variable đúng.

### `test`, `lint`, `fmt`

```makefile
test: ## Run unit tests
	uv run pytest tests/unit -v
```

- `uv run` — chạy trong venv của uv (.venv/), không cần `source`.

```makefile
lint:
	uv run ruff check src tests
	uv run ruff format --check src tests
	uv run mypy src
```

- 3 dòng → 3 lệnh tuần tự. Bất kỳ fail → make exit non-zero → CI fail.

---

<a id="3-compose"></a>
## 3. `infra/docker-compose/compose.yml` — hạ tầng

File này định nghĩa 13 service. Đi từng phần:

### YAML anchors (`x-airflow-common`)

```yaml
x-airflow-common: &airflow-common
  image: apache/airflow:2.9.3-python3.11
  env_file: ../../.env
  environment: &airflow-env
    AIRFLOW__CORE__EXECUTOR: ${AIRFLOW__CORE__EXECUTOR:-CeleryExecutor}
    ...
  volumes:
    - ../../airflow/dags:/opt/airflow/dags
    ...
  depends_on:
    postgres-airflow:
      condition: service_healthy
    redis:
      condition: service_healthy
  networks: [lakehouse]
```

- `x-airflow-common` — key bắt đầu bằng `x-` là extension, docker compose bỏ qua.
- `&airflow-common` — định nghĩa **anchor**. Tên này dùng lại ở dưới qua `<<: *airflow-common`.
- 4 service Airflow (webserver, scheduler, worker, triggerer) dùng chung config này → tránh copy-paste.
- `${VAR:-default}` — bash-style: lấy env nếu có, không thì dùng default.
- `condition: service_healthy` — chỉ start khi dependency báo healthy. Khác `service_started` (chỉ chờ container start).

### Service `minio` (object storage)

```yaml
minio:
  image: minio/minio:RELEASE.2024-08-29T01-40-52Z
  container_name: minio
  command: server /data --console-address ":9001"
  environment:
    MINIO_ROOT_USER: ${MINIO_ROOT_USER:-minioadmin}
    MINIO_ROOT_PASSWORD: ${MINIO_ROOT_PASSWORD:-minioadmin}
  ports:
    - "9000:9000"     # S3 API
    - "9001:9001"     # Web console
  volumes:
    - minio-data:/data
  healthcheck:
    test: ["CMD", "curl", "-f", "http://localhost:9000/minio/health/live"]
    interval: 10s
    timeout: 5s
    retries: 5
```

- `image: ...:RELEASE.2024-08-29...` — pin chính xác tag để bài tập không bị lệch khi MinIO release update.
- `command: server /data` — chạy mode server, data ở `/data` (mount qua volume `minio-data`).
- `--console-address ":9001"` — UI ở port 9001 (S3 API mặc định 9000).
- `ports: "9000:9000"` — `host:container`. Truy cập từ máy bạn qua `localhost:9000`.
- `volumes: minio-data:/data` — named volume Docker quản lý. Khác bind mount (host path:container path).
- `healthcheck` — Docker exec lệnh, exit 0 = healthy. `curl -f` fail trên HTTP 4xx/5xx.

### Service `postgres-catalog` (Lakekeeper DB)

```yaml
postgres-catalog:
  image: postgres:16-alpine
  environment:
    POSTGRES_USER: ${POSTGRES_USER:-postgres}
    POSTGRES_PASSWORD: ${POSTGRES_PASSWORD:-postgres}
    POSTGRES_DB: ${CATALOG_DB:-lakekeeper}
  volumes:
    - postgres-catalog-data:/var/lib/postgresql/data
  healthcheck:
    test: ["CMD-SHELL", "pg_isready -U postgres"]
    interval: 5s
    retries: 10
```

- `postgres:16-alpine` — Alpine variant nhẹ (~80MB).
- `POSTGRES_DB: lakekeeper` — Postgres image tự tạo DB tên này lúc init.
- `CMD-SHELL` — chạy qua sh, cho phép pipe/redirect. Khác `CMD` (exec list).
- `pg_isready` — CLI của Postgres, không cần đăng nhập.

### Service `lakekeeper` + `lakekeeper-migrate`

```yaml
lakekeeper:
  image: &lakekeeper_image quay.io/lakekeeper/catalog:v0.6.0
  environment: &lakekeeper_env
    LAKEKEEPER__PG_DATABASE_URL_READ: postgres://postgres:postgres@postgres-catalog:5432/lakekeeper
    LAKEKEEPER__PG_DATABASE_URL_WRITE: postgres://postgres:postgres@postgres-catalog:5432/lakekeeper
    LAKEKEEPER__PG_ENCRYPTION_KEY: dev-encryption-key-change-in-prod
    LAKEKEEPER__BASE_URI: http://lakekeeper:8181
    RUST_LOG: info
  ports: ["8181:8181"]
  depends_on:
    postgres-catalog:
      condition: service_healthy
    lakekeeper-migrate:
      condition: service_completed_successfully
  command: ["serve"]
```

- `&lakekeeper_image` + `*lakekeeper_image` — anchor để 2 service (`lakekeeper`, `lakekeeper-migrate`) dùng chung image, đổi tag 1 chỗ là 2 chỗ đều theo.
- `LAKEKEEPER__PG_...` — env var có double-underscore: chuẩn của Rust crate `config`, mỗi `__` = lồng 1 cấp.
- `READ` / `WRITE` — cùng URL ở dev. Production có thể chỉa read về replica.
- `BASE_URI` — URL public cho client biết.
- `RUST_LOG: info` — log level Rust app.
- `service_completed_successfully` — Lakekeeper chính chỉ start sau khi `lakekeeper-migrate` exit 0. Quan trọng: tránh race condition schema chưa migrate.
- `command: ["serve"]` — subcommand binary. `migrate` dùng cho service kia.

```yaml
lakekeeper-migrate:
  image: *lakekeeper_image
  environment: *lakekeeper_env
  command: ["migrate"]
  restart: on-failure
```

- Same image, same env, khác `command: ["migrate"]` — chỉ apply DB schema rồi exit.
- `restart: on-failure` — retry nếu migrate fail (vd Postgres chưa sẵn sàng tuyệt đối).

### Service `spark-master` + `spark-worker`

```yaml
spark-master:
  image: apache/spark:3.5.2-scala2.12-java17-python3-ubuntu
  user: root
  environment:
    SPARK_NO_DAEMONIZE: "true"
    HOME: /tmp
  command: >
    /opt/spark/bin/spark-class
    org.apache.spark.deploy.master.Master
    --host spark-master --port 7077 --webui-port 8080
  ports:
    - "8083:8080"       # UI mapping: host 8083 → container 8080
    - "7077:7077"       # Spark RPC
  volumes:
    - ../../:/opt/app
    - ./init/spark/conf/spark-defaults.conf:/opt/spark/conf/spark-defaults.conf:ro
    - spark-ivy:/tmp/.ivy2
```

- Tag image dài — đảm bảo có Python 3 (cần cho PySpark), Scala 2.12 (binary compat Iceberg), Java 17.
- `user: root` — image mặc định chạy uid 185. Volume mount permission rắc rối → cho root để học không bị kẹt. Production phải fix.
- `SPARK_NO_DAEMONIZE: "true"` — bảo `spark-class` chạy foreground (mặc định nó fork ra background).
- `HOME: /tmp` — Spark cần `$HOME/.ivy2` ghi được; user root mặc định `/root` OK nhưng nếu sau này đổi user → `/tmp` luôn ghi được.
- `command:` dùng `>` (YAML folded) — nối các dòng thành 1 string với khoảng trắng.
- `spark-class` — tool low-level start JVM class. `Master` là main class của master node.
- `--host spark-master` — bind hostname để worker connect được qua DNS Docker.
- `volumes`:
  - `../../:/opt/app` — bind mount toàn repo vào container → sửa code ở host, container thấy ngay.
  - `spark-defaults.conf:.../spark-defaults.conf:ro` — mount **file đơn**, `:ro` read-only. Mount file (không phải dir) giữ được file khác trong `/opt/spark/conf` (log4j2.properties).
  - `spark-ivy:/tmp/.ivy2` — named volume share giữa master + worker → jar tải 1 lần, dùng chung.

```yaml
spark-worker:
  image: apache/spark:3.5.2-scala2.12-java17-python3-ubuntu
  user: root
  command: >
    /opt/spark/bin/spark-class
    org.apache.spark.deploy.worker.Worker
    --cores 2 --memory 2G --webui-port 8081
    spark://spark-master:7077
  depends_on: [spark-master]
  deploy:
    replicas: 2
```

- `Worker` class.
- `--cores 2 --memory 2G` — limit resource.
- `spark://spark-master:7077` — master URL.
- `depends_on: [spark-master]` — chỉ start sau khi master Up.
- `deploy.replicas: 2` — 2 worker. `compose.dev.yml` override = 1.

### Service `trino`

```yaml
trino:
  image: trinodb/trino:455
  ports: ["8082:8080"]
  volumes:
    - ./init/trino/etc:/etc/trino
  depends_on:
    lakekeeper:
      condition: service_started
```

- Mount toàn dir `init/trino/etc` → ghi đè `/etc/trino` của image (Trino expect cấu hình ở đây).
- `service_started` thay vì `service_healthy` — Lakekeeper không có healthcheck (xem ADR-0003).

### Service Airflow (×4 + helper)

```yaml
postgres-airflow: ...
redis: ...
airflow-init:
  <<: *airflow-common              # merge anchor
  entrypoint: /bin/bash
  command:
    - -c
    - |
      airflow db migrate
      airflow users create --role Admin \
        --username admin --password admin \
        --firstname Admin --lastname User --email admin@example.com || true
  restart: on-failure
```

- `<<: *airflow-common` — merge anchor → service này lấy image/env/volumes/deps của anchor.
- `entrypoint` + `command` — override image entrypoint. Image mặc định là `airflow [command]`.
- `command: |` — block scalar, giữ newline.
- `airflow db migrate` — tạo / upgrade schema metadata.
- `airflow users create ... || true` — `|| true` để không fail nếu user đã tồn tại (idempotent).

```yaml
airflow-webserver:
  <<: *airflow-common
  command: webserver
  ports: ["8080:8080"]
  depends_on:
    airflow-init:
      condition: service_completed_successfully
```

- `command: webserver` — chỉ override `command` cuối (image entry là `airflow $command`).
- `service_completed_successfully` — webserver đợi `airflow-init` exit 0.

`airflow-scheduler`, `airflow-worker`, `airflow-triggerer` — pattern y hệt webserver, khác `command`.

### Service `bootstrap` (one-shot)

```yaml
bootstrap:
  image: python:3.11-slim
  profiles: ["bootstrap"]
  working_dir: /opt/app
  env_file: ../../.env
  volumes:
    - ../../:/opt/app
  command: ["bash", "./infra/docker-compose/init/bootstrap.sh"]
  depends_on:
    minio:
      condition: service_healthy
    lakekeeper:
      condition: service_started
```

- `profiles: ["bootstrap"]` — chỉ start khi profile được kích hoạt (`make bootstrap` dùng `compose run --rm bootstrap`).
- `working_dir: /opt/app` — script chạy với cwd này → đường dẫn tương đối `infra/...` đúng.
- `command:` — script bash, không phải Python.

### `volumes:` + `networks:` ở cuối file

```yaml
volumes:
  minio-data:
  postgres-catalog-data:
  postgres-airflow-data:
  airflow-logs:
  spark-ivy:

networks:
  lakehouse:
    name: lakehouse
    driver: bridge
```

- Named volume — Docker quản lý ở `/var/lib/docker/volumes/`. `nuke` xoá hết.
- Network `lakehouse` driver `bridge` — Docker tạo bridge, service-to-service DNS resolution tự động qua tên container.

---

<a id="4-compose-dev"></a>
## 4. `compose.dev.yml` — override local

```yaml
services:
  spark-worker:
    deploy:
      replicas: 1
    command: >
      /opt/spark/bin/spark-class
      org.apache.spark.deploy.worker.Worker
      --cores 1 --memory 1G --webui-port 8081
      spark://spark-master:7077

  airflow-webserver:
    environment:
      AIRFLOW__WEBSERVER__EXPOSE_CONFIG: "true"
```

- Compose merge 2 file theo thứ tự command line. File sau ghi đè file trước.
- Worker dev nhỏ hơn để laptop chạy được.
- `EXPOSE_CONFIG: true` — UI Airflow cho xem config (hỗ trợ debug, không bật ở production).

---

<a id="5-init-scripts"></a>
## 5. Init scripts

### `bootstrap.sh`

```bash
#!/usr/bin/env bash
set -euo pipefail
```

- `set -e` — exit nếu lệnh fail. `-u` — fail nếu dùng biến chưa set. `-o pipefail` — fail pipeline nếu lệnh giữa pipe fail.

```bash
echo "[bootstrap] installing curl + python deps..."
apt-get update -qq && apt-get install -y -qq curl jq >/dev/null
pip install --quiet pyyaml requests
```

- Cài deps lúc runtime trong image `python:3.11-slim`. Không bake vào image để tiết kiệm thời gian dev.
- `-qq` quiet, `>/dev/null` ẩn output.

```bash
echo "[bootstrap] waiting for Lakekeeper..."
for i in $(seq 1 60); do
  if curl -fsS "${CATALOG_URL%/catalog}/health" >/dev/null 2>&1 \
     || curl -fsS "${CATALOG_URL}/v1/config" >/dev/null 2>&1; then
    echo "[bootstrap] Lakekeeper is up."
    break
  fi
  echo "[bootstrap]   ...not ready yet (attempt $i/60)"
  sleep 2
done
```

- `${CATALOG_URL%/catalog}` — bash trim suffix `/catalog` từ URL. Test cả endpoint `/health` (Lakekeeper management) lẫn `/v1/config` (Iceberg REST).
- Loop 60 × 2s = tối đa 2 phút.
- Cần vì compose `depends_on: service_started` chỉ chờ container start, không chờ app sẵn sàng.

```bash
curl -sSL https://dl.min.io/client/mc/release/linux-amd64/mc -o /usr/local/bin/mc
chmod +x /usr/local/bin/mc
mc alias set local http://minio:9000 "${MINIO_ROOT_USER}" "${MINIO_ROOT_PASSWORD}"
mc mb -p local/${LAKEHOUSE_BUCKET} || true
mc mb -p local/${LANDING_BUCKET}   || true
```

- `mc` = MinIO Client. Tải binary 1 lần (~10MB).
- `mc alias set local <url> <user> <pass>` — alias hôm để gọi gọn.
- `mc mb` — make bucket. `-p` — parent OK if exists. `|| true` — không fail nếu đã tồn tại.

```bash
python infra/docker-compose/init/register_warehouse.py
python infra/docker-compose/init/create_namespaces.py
```

- Gọi 2 script Python kế tiếp.

### `register_warehouse.py`

```python
CATALOG_URL = os.environ["CATALOG_URL"].rsplit("/catalog", 1)[0]
```

- Env `CATALOG_URL=http://lakekeeper:8181/catalog`. `rsplit("/catalog", 1)[0]` = `http://lakekeeper:8181`.
- Vì management API ở `/management/v1/...`, không phải `/catalog/management/...`.

```python
bootstrap_resp = requests.post(
    f"{CATALOG_URL}/management/v1/bootstrap",
    json={"accept-terms-of-use": True},
    timeout=30,
)
```

- Lakekeeper v0.6 yêu cầu **bootstrap server** trước khi tạo warehouse → tạo default project + admin.
- Idempotent: 400/409 nếu đã bootstrap → bỏ qua.

```python
payload = {
    "warehouse-name": WAREHOUSE,                # "lakehouse"
    "storage-profile": {
        "type": "s3",
        "bucket": BUCKET,                       # "lakehouse"
        "key-prefix": "warehouse",              # data sẽ ở s3://lakehouse/warehouse/...
        "endpoint": os.environ["MINIO_ENDPOINT"],
        "region": "us-east-1",                  # bắt buộc với S3 SDK, MinIO bỏ qua giá trị
        "path-style-access": True,              # MinIO yêu cầu path-style (không virtual-host)
        "flavor": "minio",
        "sts-enabled": False,                   # không dùng STS token (MinIO basic auth)
    },
    "storage-credential": {
        "type": "s3",
        "credential-type": "access-key",
        "aws-access-key-id": os.environ["MINIO_ROOT_USER"],
        "aws-secret-access-key": os.environ["MINIO_ROOT_PASSWORD"],
    },
}

resp = requests.post(f"{CATALOG_URL}/management/v1/warehouse", json=payload, ...)
```

- Gửi payload tạo warehouse. Lakekeeper lưu profile + credential (encrypted).
- 409 → đã tồn tại, ignore.

### `create_namespaces.py`

```python
cfg = requests.get(f"{CATALOG_URL}/v1/config", params={"warehouse": WAREHOUSE}, timeout=30)
cfg.raise_for_status()
overrides = cfg.json().get("overrides", {})
prefix = overrides.get("prefix")
```

- Endpoint chuẩn Iceberg REST: `GET /v1/config?warehouse=NAME` → trả `{"overrides": {"prefix": "<UUID>"}, "defaults": {...}}`.
- Spark cũng gọi endpoint này khi kết nối — biết được prefix để build URL các call sau.
- Lakekeeper trả UUID làm prefix, không phải tên.

```python
for ns in doc.get("namespaces", []):
    url = f"{CATALOG_URL}/v1/{prefix}/namespaces"
    resp = requests.post(url, json={"namespace": [ns["name"]], "properties": ...}, ...)
```

- `namespace` là list (Iceberg cho phép nested `["analytics", "finance"]`). Mình dùng flat `["bronze"]`.
- 201 → tạo. 409 → tồn tại, skip.

---

<a id="6-spark-conf"></a>
## 6. `spark-defaults.conf`

```conf
spark.sql.extensions  org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
```

- Bật parser extensions của Iceberg → cho phép `CALL system.rollback_to_snapshot(...)`, `MERGE INTO`, time travel syntax.

```conf
spark.sql.catalog.lakehouse                        org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.lakehouse.type                   rest
spark.sql.catalog.lakehouse.uri                    http://lakekeeper:8181/catalog
spark.sql.catalog.lakehouse.warehouse              lakehouse
spark.sql.catalog.lakehouse.io-impl                org.apache.iceberg.aws.s3.S3FileIO
spark.sql.catalog.lakehouse.s3.endpoint            http://minio:9000
spark.sql.catalog.lakehouse.s3.path-style-access   true
spark.sql.catalog.lakehouse.s3.access-key-id       minioadmin
spark.sql.catalog.lakehouse.s3.secret-access-key   minioadmin
```

- Khai báo catalog tên `lakehouse`. Spark giờ hiểu `lakehouse.silver.dim_x` thuộc Iceberg.
- `.type rest` → backend là REST catalog (Lakekeeper).
- `.uri` → URL của REST endpoint.
- `.warehouse` → Spark gửi tham số này khi GET /v1/config, Lakekeeper trả UUID prefix.
- `.io-impl S3FileIO` → Iceberg ghi file qua AWS SDK trực tiếp, không qua Hadoop S3A. Nhanh hơn cho Iceberg metadata.
- 4 dòng `.s3.*` cuối → credential cho `S3FileIO`.

```conf
spark.sql.defaultCatalog  lakehouse
```

- Bỏ qua phần `lakehouse.` cũng được. `SELECT * FROM silver.dim_x` work luôn.

```conf
spark.sql.adaptive.enabled                     true
spark.sql.adaptive.coalescePartitions.enabled  true
spark.sql.adaptive.skewJoin.enabled            true
```

- Adaptive Query Execution: Spark tự gộp partition nhỏ + handle skew. Mặc định true ở Spark 3.5 nhưng set rõ cho chắc.

```conf
spark.hadoop.fs.s3a.endpoint                  http://minio:9000
spark.hadoop.fs.s3a.access.key                minioadmin
spark.hadoop.fs.s3a.secret.key                minioadmin
spark.hadoop.fs.s3a.path.style.access         true
spark.hadoop.fs.s3a.aws.credentials.provider  org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider
```

- Credential cho **Hadoop S3A** — dùng khi `spark.read.csv("s3a://...")` (đọc landing CSV).
- Khác với S3FileIO ở trên: S3A là implementation S3 của Hadoop, S3FileIO là implementation S3 của Iceberg. 2 thằng độc lập, cần credential riêng.

```conf
spark.jars.packages   org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,\
                     org.apache.iceberg:iceberg-aws-bundle:1.6.1,\
                     software.amazon.awssdk:bundle:2.25.0,\
                     org.apache.hadoop:hadoop-aws:3.3.4
```

- Spark download 4 jar từ Maven Central lúc chạy:
  - `iceberg-spark-runtime` — connector Iceberg ↔ Spark.
  - `iceberg-aws-bundle` — S3FileIO.
  - `software.amazon.awssdk:bundle` — AWS SDK v2 (Iceberg cần).
  - `hadoop-aws` — S3A connector (đọc CSV qua s3a://).
- Phiên bản `3.5_2.12` = Spark 3.5 + Scala 2.12. Phải khớp image.

```conf
spark.jars.ivy  /tmp/.ivy2
```

- Cache jar tải về. Volume `spark-ivy` mount vào đây → restart container không tải lại.

---

<a id="7-trino-conf"></a>
## 7. Trino config

`infra/docker-compose/init/trino/etc/config.properties`:

```properties
coordinator=true
node-scheduler.include-coordinator=true
http-server.http.port=8080
discovery.uri=http://localhost:8080
```

- `coordinator=true` — node này đóng vai coordinator. Single-node setup.
- `include-coordinator=true` — coordinator cũng chạy task (single-node dev).
- `http.port=8080` — port nội bộ. Compose map `8082:8080` ra ngoài.

`jvm.config`:

```
-Xmx2G                # heap tối đa 2GB
-XX:+UseG1GC          # garbage collector G1 (Trino khuyến nghị)
```

`node.properties`:

```properties
node.environment=dev   # tag môi trường
node.id=trino-coordinator
node.data-dir=/data/trino
```

`catalog/iceberg.properties`:

```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=http://lakekeeper:8181/catalog
iceberg.rest-catalog.warehouse=lakehouse
fs.native-s3.enabled=true              # dùng AWS SDK native (không phải Hadoop S3A)
s3.endpoint=http://minio:9000
s3.path-style-access=true
s3.region=us-east-1
s3.aws-access-key=minioadmin
s3.aws-secret-key=minioadmin
```

- Trino đọc Iceberg như Spark — qua REST catalog Lakekeeper, ghi/đọc S3 qua MinIO.
- `fs.native-s3.enabled=true` — Trino 450+ dùng native S3 client, bỏ HDFS layer.

---

<a id="8-catalog"></a>
## 8. `catalog/` — spec table

### `catalog/namespaces.yaml`

```yaml
namespaces:
  - name: bronze
    properties:
      owner: data-platform
      layer: bronze
      description: Raw, append-only landing of source data.
  - name: silver
    ...
  - name: gold
    ...
```

- Đọc bởi `create_namespaces.py` lúc bootstrap.
- `properties` lưu vào metadata Iceberg, hiện trong Lakekeeper UI.

### `catalog/tables/silver/dim_customer_erp.yaml`

```yaml
name: silver.dim_customer_erp
description: Cleaned and conformed customer dimension. Upserted via MERGE on cid.
owner: data-platform
sla:
  freshness: 24h
```

- File **chỉ là tài liệu** trong giai đoạn hiện tại — Spark tạo table on-first-write (xem ADR-0002).
- Review qua PR. Tương lai sẽ có `scripts/sync_catalog.py` apply YAML → DDL.

```yaml
schema:
  - { name: cid,             type: string,    required: true  }
  - { name: bdate,           type: date,      required: false }
  - { name: gen,             type: string,    required: true  }
  - { name: _dwh_update_ts,  type: timestamp, required: true  }
```

- `type` — kiểu Iceberg.
- `required: true` = NOT NULL.
- Cột prefix `_` = audit/technical, convention luôn `required: true`.

```yaml
partition_spec: []
sort_order:
  - { field: cid, direction: asc }
```

- `partition_spec: []` — dim nhỏ, không partition.
- `sort_order: cid asc` — sau khi compaction, file data sort theo cid → query `WHERE cid = X` skip file nhiều hơn.

```yaml
table_properties:
  write.format.default: parquet
  write.parquet.compression-codec: zstd
  format-version: "2"
  write.merge.mode: copy-on-write
```

- `write.format.default: parquet` — file format.
- `compression-codec: zstd` — cân bằng tốc độ + dung lượng tốt hơn snappy.
- `format-version: "2"` — Iceberg v2 hỗ trợ row-level delete (cần cho MERGE merge-on-read).
- `write.merge.mode: copy-on-write` — khi MERGE, rewrite full file thay vì giữ delete file. Dim nhỏ + ít update → cách này đọc nhanh hơn.

---

<a id="9-contracts"></a>
## 9. `contracts/` — DQ checks

### `contracts/silver/dim_customer_erp.yml`

```yaml
checks for silver.dim_customer_erp:
  - row_count > 0:
      name: dim_customer_erp has data
  - duplicate_count(cid) = 0:
      name: cid is unique
  - missing_count(cid) = 0
  - invalid_count(gen) = 0:
      valid values: [Female, Male, "<unknown>"]
  - invalid_count(bdate) = 0:
      valid min: 1900-01-01
      valid max: today
```

- Cú pháp Soda Core SodaCL.
- `checks for <table>` — block check cho table.
- `row_count > 0` — không có row → fail.
- `duplicate_count(cid) = 0` — cid unique. Đây là **regression guard**: nếu ai sửa MERGE sai, check này fail trước khi data lọt xuống gold.
- `invalid_count(<col>) = 0` + `valid values:` — chỉ cho phép 3 giá trị enum. Khi nguồn đẻ giá trị mới → fail → mình biết update map.
- `valid min/max` — range check date.

### `contracts/configuration.yml`

```yaml
data_source lakehouse:
  type: trino
  host: localhost
  port: 8082
  username: soda
  catalog: iceberg
  schema: silver
```

- Soda connect qua Trino chứ không qua Spark — Trino nhanh hơn cho check ad-hoc.

---

<a id="10-pyproject"></a>
## 10. `pyproject.toml`

```toml
[project]
name = "data-platform"
version = "0.1.0"
requires-python = ">=3.11"
dependencies = [
    "pyspark>=3.5.0",
    "click>=8.1.7",
    "pydantic>=2.5.0",
    "pydantic-settings>=2.1.0",
    "pyyaml>=6.0.1",
    "structlog>=24.1.0",
    "boto3>=1.34.0",
]
```

- Chuẩn PEP 621.
- `pyspark` — cần cho test local (test gọi Spark trực tiếp), không phải để chạy trong container.
- `click` — CLI framework.
- `pydantic-settings` — load config từ env vars + .env file.
- `structlog` — structured logging JSON.

```toml
[project.optional-dependencies]
dev = ["pytest>=8.0.0", "pytest-cov>=4.1.0", "ruff>=0.3.0", "mypy>=1.8.0", ...]
dq = ["soda-core-spark>=3.3.0"]
dbt = ["dbt-spark[PyHive]>=1.7.0"]
```

- `uv sync --all-extras` cài cả 3 group.

```toml
[project.scripts]
data-platform = "data_platform.cli:cli"
```

- Sau `uv sync`, có CLI `data-platform run silver.dim_x`.

```toml
[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[tool.hatch.build.targets.wheel]
packages = ["src/data_platform"]
```

- Hatch backend, package nằm ở `src/` (PEP 518 layout).

```toml
[tool.ruff]
target-version = "py311"
line-length = 100
src = ["src", "tests"]

[tool.ruff.lint]
select = ["E", "F", "I", "B", "UP", "SIM", "RUF"]
ignore = ["E501"]
```

- Ruff: linter + formatter siêu nhanh, viết bằng Rust.
- `select`: bật rule group nào (E=pycodestyle errors, F=pyflakes, I=isort, B=bugbear, UP=pyupgrade, SIM=simplify, RUF=ruff-specific).
- `ignore: E501` — bỏ check line-length, dùng formatter cho việc đó.

```toml
[tool.mypy]
strict = true
ignore_missing_imports = true
```

- Strict type check toàn package.

```toml
[tool.pytest.ini_options]
addopts = "-ra --strict-markers"
testpaths = ["tests"]
pythonpath = ["src"]
markers = [
    "integration: integration tests (need the stack up)",
]
```

- `pythonpath = ["src"]` — pytest tự thêm `src/` vào sys.path → import `data_platform` không cần cài.
- `--strict-markers` — marker undeclared → fail.

---

<a id="11-src"></a>
## 11. `src/data_platform/` — package chính

### Layout

```
src/data_platform/
├── __init__.py            # version
├── cli.py                 # entrypoint
├── common/
│   ├── config.py
│   ├── logging.py
│   ├── spark.py
│   ├── cleaning.py
│   └── io.py
├── ingestion/             # rỗng — placeholder
├── transform/
│   ├── bronze/
│   ├── silver/
│   └── gold/
└── quality/               # rỗng — placeholder
```

### `common/config.py`

```python
from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    minio_endpoint: str = "http://minio:9000"
    minio_root_user: str = "minioadmin"
    minio_root_password: str = "minioadmin"

    lakehouse_bucket: str = "lakehouse"
    landing_bucket: str = "landing"

    catalog_url: str = "http://lakekeeper:8181/catalog"
    catalog_warehouse: str = "lakehouse"

    spark_master_url: str = "spark://spark-master:7077"

    app_name: str = "data-platform"
    env: str = "dev"

settings = Settings()
```

- `BaseSettings` — pydantic auto-load từ env vars. Field `minio_endpoint` map sang env `MINIO_ENDPOINT`.
- `env_file=".env"` — đọc file `.env` ở cwd.
- `extra="ignore"` — env var lạ không fail.
- Default value cho phép run dev không cần `.env`.
- `settings = Settings()` — singleton, import `from data_platform.common.config import settings`.

### `common/logging.py`

```python
import structlog

def configure_logging(level: str = "INFO") -> None:
    logging.basicConfig(format="%(message)s", stream=sys.stdout, level=level)
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(getattr(logging, level)),
        cache_logger_on_first_use=True,
    )

def get_logger(name: str) -> structlog.BoundLogger:
    return structlog.get_logger(name)
```

- `processors` — chain xử lý log message. Mỗi processor là 1 hàm.
  - `merge_contextvars` — pull contextvar (vd request_id) vào event dict.
  - `add_log_level` — thêm field `"level"`.
  - `TimeStamper(fmt="iso")` — thêm `"timestamp": "2026-...Z"`.
  - `StackInfoRenderer` — format stack trace nếu có.
  - `JSONRenderer` — serialize cuối cùng thành JSON.
- Output: `{"event": "ingest.done", "rows": 10, "level": "info", "timestamp": "..."}` — đẹp cho Loki / ELK parse.

### `common/spark.py`

```python
def build_spark(app_name: str | None = None) -> SparkSession:
    name = app_name or settings.app_name
    return (
        SparkSession.builder.appName(name)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "rest")
        .config("spark.sql.catalog.lakehouse.uri", settings.catalog_url)
        .config("spark.sql.catalog.lakehouse.warehouse", settings.catalog_warehouse)
        ...
        .getOrCreate()
    )
```

- Lặp lại config trong `spark-defaults.conf`. Hợp lý vì:
  - Trong container: `spark-defaults.conf` đã set, các `.config(...)` là no-op.
  - Test local: không có conf file → config trong code đảm bảo Spark session vẫn correct.
- `.getOrCreate()` — pattern singleton. Nếu đã có session, dùng lại.

### `common/cleaning.py`

```python
from pyspark.sql import Column
from pyspark.sql import functions as F

def clean_text(col: Column) -> Column:
    """Trim + remove CR/LF/TAB. Returns NULL if result is empty."""
    cleaned = F.trim(F.translate(col, "\r\n\t", "   "))
    return F.when(cleaned == "", None).otherwise(cleaned)

def normalize_upper(col: Column) -> Column:
    return F.upper(clean_text(col))
```

- Nhận `Column`, trả `Column` → "expression builder" lazy. Không chạy gì cho đến khi action.
- `F.translate(col, "\r\n\t", "   ")` — thay từng ký tự `\r → ' '`, `\n → ' '`, `\t → ' '`. (Khác `regexp_replace` ở chỗ char-by-char nên nhanh hơn.)
- `F.trim(...)` — bỏ khoảng trắng đầu cuối.
- `F.when(... == "", None).otherwise(...)` — empty → NULL.
- Pure: test rẻ.

### `common/io.py`

```python
def s3a(path: str) -> str:
    return path.replace("s3://", "s3a://", 1)
```

- Hadoop S3A dùng schema `s3a://`. Convert giúp.

```python
def read_landing_csv(spark, key, *, header=True):
    path = s3a(f"s3://{settings.landing_bucket}/{key.lstrip('/')}")
    return spark.read.option("header", str(header).lower()).option("inferSchema", "false").csv(path)
```

- `inferSchema=false` — đọc tất cả cột là string. Bronze nguyên dạng raw.
- `*, header` — keyword-only argument.

```python
def _table_exists(spark, fqn):
    catalog, schema, table = fqn.split(".")
    return spark.catalog.tableExists(f"{catalog}.{schema}.{table}")

def merge_into_iceberg(spark, *, target, source, keys, update_cols):
    if not _table_exists(spark, target):
        source.write.format("iceberg").mode("overwrite").saveAsTable(target)
        return
    source.createOrReplaceTempView("_source")
    on_clause = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    set_clause = ", ".join(f"{c} = s.{c}" for c in update_cols)
    insert_cols = ", ".join(keys + update_cols)
    insert_vals = ", ".join(f"s.{c}" for c in keys + update_cols)
    spark.sql(f"""
        MERGE INTO {target} t
        USING _source s ON {on_clause}
        WHEN MATCHED THEN UPDATE SET {set_clause}
        WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})
    """)
```

- `_table_exists` — wrap `spark.catalog.tableExists` để check trước khi MERGE.
- Lần đầu: table chưa có → `saveAsTable` tạo + ghi.
- Lần sau: build SQL `MERGE INTO ... WHEN MATCHED ... WHEN NOT MATCHED ...`.
- `createOrReplaceTempView("_source")` — đăng ký DataFrame thành table tạm tên `_source` để SQL gọi được.

### `cli.py`

```python
import click

@click.group()
def cli() -> None:
    """data-platform jobs."""

@cli.command()
@click.argument("job")
def run(job: str) -> None:
    """Run a job, e.g. `bronze.ingest_crm_customer`."""
    layer, name = job.split(".", 1)
    module_path = f"data_platform.transform.{layer}.{name}"
    log.info("cli.run", job=job, module=module_path)
    try:
        module = importlib.import_module(module_path)
    except ModuleNotFoundError as exc:
        log.error("cli.unknown_job", job=job, error=str(exc))
        sys.exit(2)
    module.run()
```

- `@click.group()` — function `cli` là group (có subcommand).
- `@cli.command()` — `run` là subcommand.
- `@click.argument("job")` — positional arg.
- `importlib.import_module(...)` — dynamic import dựa trên string `bronze.ingest_crm_customer`.
- Mọi job phải có hàm `run()` không tham số → CLI gọi `module.run()`.

```python
@cli.command()
def seed():
    """Push example CSVs from ./datasets into the MinIO landing bucket."""
    import boto3
    s3 = boto3.client("s3", endpoint_url=settings.minio_endpoint, ...)
    root = Path("datasets")
    for path in root.rglob("*.csv"):
        key = path.relative_to(root).as_posix()
        s3.upload_file(str(path), settings.landing_bucket, key)
```

- `boto3` — AWS SDK Python. MinIO compatible.
- (Hiện tại `make seed` không dùng cái này vì bootstrap container không có boto3 — dùng `mc` thay thế.)

### `transform/bronze/ingest_erp_customer_extra.py`

```python
TARGET = "lakehouse.bronze.erp_customer_extra"
SOURCE_KEY = "source_erp/cust_az12.csv"

def run() -> None:
    spark = build_spark("bronze.ingest_erp_customer_extra")
    log.info("ingest.start", target=TARGET, source=SOURCE_KEY)

    raw = read_landing_csv(spark, SOURCE_KEY)
    enriched = raw.withColumn("_ingest_ts", F.current_timestamp())

    enriched.write.format("iceberg").mode("append").saveAsTable(TARGET)
    log.info("ingest.done", rows=enriched.count())
```

- 4 thao tác:
  1. `build_spark(app_name)` — appname hiện trên Spark UI.
  2. `read_landing_csv(spark, key)` — đọc `s3a://landing/source_erp/cust_az12.csv`.
  3. `withColumn("_ingest_ts", F.current_timestamp())` — thêm cột audit.
  4. `write.format("iceberg").mode("append").saveAsTable(TARGET)` — auto-create lần đầu, append lần sau.

### `transform/silver/dim_customer_erp.py`

```python
def transform_gender(col: Column) -> Column:
    upper = normalize_upper(col)
    return (
        F.when(upper.isin("F", "FEMALE"), F.lit("Female"))
         .when(upper.isin("M", "MALE"),   F.lit("Male"))
         .otherwise(F.lit("<unknown>"))
    )

def validate_birth_date(col: Column) -> Column:
    parsed = F.to_date(clean_text(col), "yyyy-MM-dd")
    return F.when(
        parsed.isNotNull()
        & (parsed < F.current_date())
        & (F.year(parsed) >= MIN_BIRTH_YEAR),
        parsed,
    ).otherwise(F.lit(None).cast("date"))
```

- 2 hàm pure, chỉ phụ thuộc `Column` → test rẻ.

```python
def run() -> None:
    spark = build_spark("silver.dim_customer_erp")
    src = spark.read.table(SOURCE)

    latest = (
        src.withColumn("_rn", F.row_number().over(
            Window.partitionBy("cid").orderBy(F.col("_ingest_ts").desc())))
        .where("_rn = 1")
        .drop("_rn")
    )

    cleaned = (
        latest
        .withColumn("cid", F.regexp_replace(F.col("cid"), "-", ""))
        .withColumn("bdate", validate_birth_date(F.col("bdate")))
        .withColumn("gen", transform_gender(F.col("gen")))
        .withColumn("_dwh_update_ts", F.current_timestamp())
        .select("cid", "bdate", "gen", "_dwh_update_ts")
        .where(F.col("cid").isNotNull())
    )

    merge_into_iceberg(
        spark, target=TARGET, source=cleaned,
        keys=["cid"],
        update_cols=["bdate", "gen", "_dwh_update_ts"],
    )
```

- **5 bước**:
  1. **Dedupe** bằng `row_number()` window: mỗi `cid` giữ row có `_ingest_ts` mới nhất.
  2. **Clean cid**: bỏ ký tự `-`.
  3. **Validate bdate**: parse + reject ngoài range.
  4. **Map gen**: 3 giá trị enum.
  5. **MERGE** upsert theo `cid`.
- `.select(...)` — chỉ giữ cột schema silver, tránh leak `_ingest_ts` của bronze.
- `.where(cid IS NOT NULL)` — chặn NULL key gây duplicate vô hạn.

---

<a id="12-airflow"></a>
## 12. `airflow/dags/`

### `_factories/spark_job.py`

```python
DEFAULT_ARGS = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}
```

- `depends_on_past: False` — task không phụ thuộc run trước.
- `retries: 2` — fail thì retry 2 lần.
- `retry_delay: 5min` — chờ giữa các lần retry.

```python
def build_spark_job_dag(*, job, schedule, upstream_dag_ids=(), start_date=datetime(2026, 1, 1), tags=None):
    layer, name = job.split(".", 1)
    dag_id = f"{layer}.{name}"
    tags_ = list(tags or []) + [layer]

    with DAG(
        dag_id=dag_id,
        schedule=schedule,
        start_date=start_date,
        catchup=False,
        default_args=DEFAULT_ARGS,
        tags=tags_,
        max_active_runs=1,
    ) as dag:
        wait_for = [
            ExternalTaskSensor(
                task_id=f"wait_for_{up.replace('.', '_')}",
                external_dag_id=up,
                allowed_states=["success"],
                mode="reschedule",
                poke_interval=60,
                timeout=60 * 60 * 6,
            )
            for up in upstream_dag_ids
        ]

        run = SparkSubmitOperator(
            task_id="run",
            conn_id="spark_default",
            application="/opt/app/src/data_platform/cli.py",
            application_args=["run", job],
            name=job,
            verbose=True,
            conf={"spark.master": "spark://spark-master:7077"},
        )

        for w in wait_for:
            w >> run

    return dag
```

- `catchup=False` — không backfill từ `start_date` đến hôm nay khi DAG mới enable.
- `max_active_runs=1` — không cho 2 instance cùng chạy → tránh contention.
- `ExternalTaskSensor` — đợi DAG khác xong với cùng `execution_date`.
  - `mode="reschedule"` — không giữ worker slot trong khi đợi (nhả ra, retry sau `poke_interval`).
  - `poke_interval=60` — check mỗi 60s.
  - `timeout=6h` — sau 6h không xong → fail.
- `SparkSubmitOperator` — gọi `spark-submit` qua connection `spark_default` (đã set ở `airflow connections add`).
- `w >> run` — operator `>>` set dependency: sensor xong mới chạy spark.

### DAG files

```python
from _factories.spark_job import build_spark_job_dag

dag = build_spark_job_dag(
    job="silver.dim_customer_erp",
    schedule="15 3 * * *",
    upstream_dag_ids=["bronze.ingest_erp_customer_extra"],
    tags=["erp", "dim"],
)
```

- `"15 3 * * *"` — cron: 03:15 mỗi ngày.
- `upstream_dag_ids` — factory tạo sensor đợi bronze.

---

<a id="13-tests"></a>
## 13. `tests/`

### `conftest.py`

```python
@pytest.fixture(scope="session")
def spark() -> SparkSession:
    return (
        SparkSession.builder.appName("data-platform-tests")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
```

- `scope="session"` — 1 SparkSession dùng chung cho mọi test trong run → tiết kiệm vài giây setup.
- `master("local[2]")` — Spark local 2 thread, không cần cluster.
- `shuffle.partitions=2` — bình thường 200, set 2 cho test nhanh.

### `tests/unit/test_dim_customer_erp.py`

```python
_GEN_SCHEMA = StructType([StructField("gen", StringType(), True)])

@pytest.mark.parametrize("raw,expected", [
    ("F", "Female"),
    ("FEMALE\r", "Female"),
    ...
])
def test_transform_gender(spark, raw, expected):
    df = spark.createDataFrame([(raw,)], schema=_GEN_SCHEMA)
    out = df.select(transform_gender(F.col("gen")).alias("g")).first()
    assert out.g == expected
```

- `schema=_GEN_SCHEMA` rõ ràng → Spark không infer NullType khi value duy nhất là None.
- `@pytest.mark.parametrize` — 1 hàm test, N case. Báo cáo tail rõ case nào fail.
- `.first().g` — DataFrame → Row → field access.

---

<a id="14-trace"></a>
## 14. Trace 1 row data

Theo row `NAS00008,1850-05-05,F\r` từ CSV đến silver:

```
1. File datasets/source_erp/cust_az12.csv chứa:
   NAS00008,1850-05-05,F<CR>

2. make seed
   → mc cp /opt/app/datasets/source_erp/cust_az12.csv → s3://landing/source_erp/cust_az12.csv
   Object trong MinIO, ký tự \r được giữ nguyên.

3. make run-erp-bronze
   → spark-submit cli.py run bronze.ingest_erp_customer_extra
   → cli.py importlib → data_platform.transform.bronze.ingest_erp_customer_extra.run()
   → build_spark() trả SparkSession có Iceberg + S3 config
   → read_landing_csv("source_erp/cust_az12.csv")
      → spark.read.csv("s3a://landing/source_erp/cust_az12.csv", header=True, inferSchema=false)
      → Spark dùng hadoop-aws + spark.hadoop.fs.s3a.* credential → GET object từ MinIO
      → DataFrame [cid, bdate, gen] string string string
   → withColumn("_ingest_ts", F.current_timestamp())
      → DataFrame [cid, bdate, gen, _ingest_ts]
   → write.format("iceberg").mode("append").saveAsTable("lakehouse.bronze.erp_customer_extra")
      → Spark hỏi Lakekeeper: GET /v1/config?warehouse=lakehouse → trả prefix UUID
      → Spark check table có chưa: GET /v1/{prefix}/namespaces/bronze/tables/erp_customer_extra
      → Chưa có → CREATE: POST /v1/{prefix}/namespaces/bronze/tables  (Iceberg metadata)
      → Spark ghi file Parquet vào s3://lakehouse/warehouse/bronze/erp_customer_extra/data/00000-xxx.parquet
      → Spark commit snapshot: POST /v1/{prefix}/namespaces/bronze/tables/erp_customer_extra
      → Row giữ nguyên gen='F\r'.

4. make run-erp-silver
   → cli.py → silver.dim_customer_erp.run()
   → spark.read.table("lakehouse.bronze.erp_customer_extra")
      → Iceberg trả snapshot mới nhất, list file Parquet
      → S3FileIO read file qua AWS SDK + spark.sql.catalog.lakehouse.s3.* credential
   → Window dedupe → row NAS00008 (1 lần ingest) giữ nguyên
   → withColumn("cid", regexp_replace("-", "")) → "NAS00008" (không có dấu, no-op)
   → withColumn("bdate", validate_birth_date(col("bdate")))
      → clean_text("1850-05-05") → "1850-05-05" (không có CR/LF/TAB)
      → F.to_date(..., "yyyy-MM-dd") → date(1850, 5, 5)
      → F.when(year >= 1900, ...).otherwise(NULL) → NULL  ← validate reject
   → withColumn("gen", transform_gender(col("gen")))
      → normalize_upper("F\r")
         → clean_text("F\r") → F.translate "F\r" với "\r\n\t" → " " → "F " → trim → "F"
         → F.when("" == "", None) skip → "F"
         → F.upper("F") → "F"
      → F.when("F".isin("F","FEMALE"), "Female") → "Female"  ← bug CRLF fixed
   → withColumn("_dwh_update_ts", current_timestamp())
   → select cid, bdate, gen, _dwh_update_ts
   → where cid IS NOT NULL → keep
   → merge_into_iceberg
      → table chưa có → saveAsTable (lần đầu); lần sau MERGE.
      → Row final: NAS00008, NULL, Female, <now>

5. make trino → SELECT * → row hiển thị:
   NAS00008 | NULL | Female
```

Hiểu được 14 bước trên = bạn nắm được toàn bộ dòng chảy. Có vấn đề ở bước nào, biết file nào liên quan.

---

## Tự kiểm tra hiểu

1. `spark.jars.packages` ở `spark-defaults.conf` có 4 jar. Bỏ jar nào thì pipeline gãy ở đâu?
2. Nếu xoá `spark.hadoop.fs.s3a.*` credential nhưng giữ `spark.sql.catalog.lakehouse.s3.*` → bước nào fail?
3. Tại sao `merge_into_iceberg` cần `_table_exists` check, không thể chỉ MERGE?
4. `ExternalTaskSensor` với `mode="reschedule"` khác `mode="poke"` ở điểm gì?
5. Nếu xoá dòng `AIRFLOW__CORE__DAG_DISCOVERY_SAFE_MODE: "False"` thì DAG nào biến mất?

Trả lời được → bạn đã nắm. Không → quay lại section tương ứng.
