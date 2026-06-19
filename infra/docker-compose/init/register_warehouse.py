"""Register a Lakekeeper warehouse pointing at the MinIO bucket.

Lakekeeper v0.6 requires `POST /management/v1/bootstrap` to create the
default project before any warehouse can be created.
"""

from __future__ import annotations

import os

import requests

CATALOG_URL = os.environ["CATALOG_URL"].rsplit("/catalog", 1)[0]
WAREHOUSE = os.environ["CATALOG_WAREHOUSE"]
BUCKET = os.environ["LAKEHOUSE_BUCKET"]

# 1. Bootstrap server (idempotent: 409 nếu đã bootstrap).
bootstrap_resp = requests.post(
    f"{CATALOG_URL}/management/v1/bootstrap",
    json={"accept-terms-of-use": True},
    timeout=30,
)
if bootstrap_resp.status_code in (200, 201, 204):
    print("[bootstrap-server] OK")
elif bootstrap_resp.status_code in (400, 409):
    print(f"[bootstrap-server] already done ({bootstrap_resp.status_code})")
else:
    raise SystemExit(
        f"[bootstrap-server] failed: {bootstrap_resp.status_code} {bootstrap_resp.text}"
    )

# 2. Register warehouse.
payload = {
    "warehouse-name": WAREHOUSE,
    "storage-profile": {
        "type": "s3",
        "bucket": BUCKET,
        "key-prefix": "warehouse",
        "endpoint": os.environ["MINIO_ENDPOINT"],
        "region": "us-east-1",
        "path-style-access": True,
        "flavor": "minio",
        "sts-enabled": False,
    },
    "storage-credential": {
        "type": "s3",
        "credential-type": "access-key",
        "aws-access-key-id": os.environ["MINIO_ROOT_USER"],
        "aws-secret-access-key": os.environ["MINIO_ROOT_PASSWORD"],
    },
}

resp = requests.post(f"{CATALOG_URL}/management/v1/warehouse", json=payload, timeout=30)
if resp.status_code in (200, 201):
    print(f"[register] created warehouse {WAREHOUSE}")
elif resp.status_code == 409:
    print(f"[register] warehouse {WAREHOUSE} already exists")
else:
    raise SystemExit(f"[register] failed: {resp.status_code} {resp.text}")
