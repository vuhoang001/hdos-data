"""Create Iceberg namespaces declared in catalog/namespaces.yaml.

Lakekeeper expects a UUID prefix in REST URLs, not the warehouse name.
We resolve it via the standard Iceberg REST `GET /v1/config?warehouse=NAME`.
"""

from __future__ import annotations

import os
from pathlib import Path

import requests
import yaml

CATALOG_URL = os.environ["CATALOG_URL"]
WAREHOUSE = os.environ["CATALOG_WAREHOUSE"]
NAMESPACES_FILE = Path("catalog/namespaces.yaml")

# 1. Resolve warehouse name -> prefix (UUID).
cfg = requests.get(f"{CATALOG_URL}/v1/config", params={"warehouse": WAREHOUSE}, timeout=30)
cfg.raise_for_status()
overrides = cfg.json().get("overrides", {})
prefix = overrides.get("prefix")
if not prefix:
    raise SystemExit(f"[ns] cannot resolve prefix from /v1/config response: {cfg.text}")
print(f"[ns] resolved warehouse '{WAREHOUSE}' -> prefix '{prefix}'")

# 2. Create namespaces.
doc = yaml.safe_load(NAMESPACES_FILE.read_text())
for ns in doc.get("namespaces", []):
    url = f"{CATALOG_URL}/v1/{prefix}/namespaces"
    resp = requests.post(
        url,
        json={"namespace": [ns["name"]], "properties": ns.get("properties", {})},
        timeout=30,
    )
    if resp.status_code in (200, 201):
        print(f"[ns] created {ns['name']}")
    elif resp.status_code == 409:
        print(f"[ns] {ns['name']} already exists")
    else:
        raise SystemExit(f"[ns] failed {ns['name']}: {resp.status_code} {resp.text}")
