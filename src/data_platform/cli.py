"""Single entrypoint for every Spark/Python job in the platform.

Usage:
    python -m data_platform.cli run silver.dim_customer
    python -m data_platform.cli seed

Job names follow `<layer>.<job_module>` and map to
`data_platform.transform.<layer>.<job_module>.run`.
Keep this thin — DAGs call it, integration tests call it, humans call it.
"""

from __future__ import annotations

import importlib
import sys
from pathlib import Path

import click

from data_platform.common.logging import configure_logging, get_logger

configure_logging()
log = get_logger("cli")


@click.group()
def cli() -> None:
    """data-platform jobs."""


@cli.command()
@click.argument("job")
def run(job: str) -> None:
    """Run a job, e.g. `bronze.ingest_crm_customer` or `silver.dim_customer`."""
    layer, name = job.split(".", 1)
    module_path = f"data_platform.transform.{layer}.{name}"
    log.info("cli.run", job=job, module=module_path)
    try:
        module = importlib.import_module(module_path)
    except ModuleNotFoundError as exc:
        log.error("cli.unknown_job", job=job, error=str(exc))
        sys.exit(2)
    module.run()


@cli.command()
def seed() -> None:
    """Push example CSVs from ./datasets into the MinIO landing bucket."""
    import boto3

    from data_platform.common.config import settings

    s3 = boto3.client(
        "s3",
        endpoint_url=settings.minio_endpoint,
        aws_access_key_id=settings.minio_root_user,
        aws_secret_access_key=settings.minio_root_password,
        region_name="us-east-1",
    )
    root = Path("datasets")
    for path in root.rglob("*.csv"):
        key = path.relative_to(root).as_posix()
        log.info("seed.upload", key=key, bytes=path.stat().st_size)
        s3.upload_file(str(path), settings.landing_bucket, key)
    log.info("seed.done")


if __name__ == "__main__":
    cli()
