# ADR 0003 — Use official `apache/spark` image instead of `bitnami/spark`

- **Status**: accepted
- **Date**: 2026-06-19

## Context

Original compose used `bitnami/spark:3.5.2`. In August 2025, Broadcom (owner of
Bitnami) ended free publishing of Bitnami images on Docker Hub:

- Existing tags moved to `docker.io/bitnamilegacy/` — free, but **no further
  security updates**.
- Active maintenance moved to a paid offering.

We can't responsibly ship a long-lived platform on a legacy tag that won't get
CVE fixes.

## Decision

Use `apache/spark:3.5.2-scala2.12-java17-python3-ubuntu` — the official Apache
Foundation image. Trade-offs accepted:

| Convention | Bitnami | Apache official |
|---|---|---|
| Start mode | `SPARK_MODE=master\|worker` env | Explicit `spark-class` command |
| Worker resources | `SPARK_WORKER_MEMORY/CORES` env | `--cores N --memory NG` flags |
| Config path | `/opt/bitnami/spark/conf/` | `/opt/spark/conf/` |
| Default user | `1001` | `spark` (uid 185) |
| Ivy cache | `$HOME/.ivy2` writable | Needs `HOME=/tmp` workaround |

## Consequences

- + Maintained image with CVE backports.
- + Aligns with Apache Foundation's reference docker setup.
- − More verbose compose: explicit `command:` per service.
- − Ivy cache needs an explicit volume + `spark.jars.ivy=/tmp/.ivy2` so workers
  don't re-download Iceberg jars each restart.
- − Workers run as `root` for now (writable ivy cache, mounted code). For
  production this should be tightened — open ticket when promoting beyond dev.

## Implementation notes

- Mount `spark-defaults.conf` as a single file, not the whole `conf/` dir, so
  the image's default `log4j2.properties` survives.
- Added `spark-ivy` named volume shared between master + workers to cache jars.
- `compose.dev.yml` overrides worker `command:` (1 core / 1G) to keep laptop dev
  light; base file is 2/2 for "production-ish" multi-worker tests.

## Revisit when

- Apache releases a non-`-ubuntu` minimal variant we want to use.
- We move to Spark on Kubernetes (operator handles all of this).
- A reproducible free alternative to Bitnami appears.
