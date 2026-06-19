"""Runtime configuration, loaded from env vars (12-factor)."""

from __future__ import annotations

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):  # type: ignore[misc]   # pydantic-settings không có type stub đủ chi tiết cho strict mypy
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
