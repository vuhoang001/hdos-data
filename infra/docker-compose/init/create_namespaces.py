"""Create Iceberg namespaces declared in catalog/namespaces.yaml."""

from __future__ import annotations

import os
from pathlib import Path

import requests
import yaml

CATALOG_URL = os.environ["CATALOG_URL"]
WAREHOUSE = os.environ["CATALOG_WAREHOUSE"]
NAMESPACES_FILE = Path("catalog/namespaces.yaml")

doc = yaml.safe_load(NAMESPACES_FILE.read_text())
for ns in doc.get("namespaces", []):
    url = f"{CATALOG_URL}/v1/{WAREHOUSE}/namespaces"
    resp = requests.post(url, json={"namespace": [ns["name"]], "properties": ns.get("properties", {})}, timeout=30)
    if resp.status_code in (200, 201):
        print(f"[ns] created {ns['name']}")
    elif resp.status_code == 409:
        print(f"[ns] {ns['name']} already exists")
    else:
        raise SystemExit(f"[ns] failed {ns['name']}: {resp.status_code} {resp.text}")
