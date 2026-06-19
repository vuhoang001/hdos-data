"""Register a Lakekeeper warehouse pointing at the MinIO bucket."""

from __future__ import annotations

import os

import requests

CATALOG_URL = os.environ["CATALOG_URL"].rsplit("/catalog", 1)[0]
WAREHOUSE = os.environ["CATALOG_WAREHOUSE"]
BUCKET = os.environ["LAKEHOUSE_BUCKET"]

payload = {
    "warehouse-name": WAREHOUSE,
    "project-id": "00000000-0000-0000-0000-000000000000",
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
