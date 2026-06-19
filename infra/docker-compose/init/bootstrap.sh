#!/usr/bin/env bash
# One-shot bootstrap: install mc, create MinIO buckets, register Lakekeeper warehouse,
# and create namespaces declared in catalog/namespaces.yaml.
set -euo pipefail

echo "[bootstrap] installing curl + python deps..."
apt-get update -qq && apt-get install -y -qq curl jq >/dev/null
pip install --quiet pyyaml requests

# 1. MinIO buckets
echo "[bootstrap] creating MinIO buckets..."
curl -sSL https://dl.min.io/client/mc/release/linux-amd64/mc -o /usr/local/bin/mc
chmod +x /usr/local/bin/mc
mc alias set local http://minio:9000 "${MINIO_ROOT_USER}" "${MINIO_ROOT_PASSWORD}"
mc mb -p local/${LAKEHOUSE_BUCKET} || true
mc mb -p local/${LANDING_BUCKET}   || true

# 2. Register Lakekeeper warehouse
echo "[bootstrap] registering Lakekeeper warehouse..."
python infra/docker-compose/init/register_warehouse.py

# 3. Create namespaces from catalog/namespaces.yaml
echo "[bootstrap] creating namespaces..."
python infra/docker-compose/init/create_namespaces.py

echo "[bootstrap] done."
