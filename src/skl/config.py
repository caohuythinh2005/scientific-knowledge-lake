"""Centralized runtime configuration loaded from environment variables."""

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Platform configuration for object storage, Iceberg, Spark, and Trino."""

    model_config = SettingsConfigDict(
        env_prefix="SKL_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # S3 / MinIO Object Storage
    s3_endpoint: str = Field(default="http://localhost:9000")
    s3_access_key: str = Field(default="")
    s3_secret_key: str = Field(default="")
    s3_region: str = Field(default="us-east-1")
    s3_bucket_raw: str = Field(default="openalex-raw")
    s3_bucket_lakehouse: str = Field(default="openalex-lakehouse")

    # Apache Iceberg Catalog
    iceberg_catalog_name: str = Field(default="skl_catalog")
    iceberg_catalog_uri: str = Field(default="http://localhost:8181")
    iceberg_warehouse: str = Field(default="s3://openalex-lakehouse/warehouse")

    spark_iceberg_enabled: bool = True
    iceberg_catalog_type: str = "rest"
    keep_spark_event_logs: bool = False
    evidence_uri: str = "s3://openalex-lakehouse/evidence"
    kubernetes_namespace: str = "skl-platform"

    @field_validator("iceberg_catalog_name")
    @classmethod
    def validate_catalog_name(cls, value: str) -> str:
        """Require a safe unquoted SQL catalog identifier."""
        if not value.isascii() or not value.isidentifier() or value.lower() != value:
            raise ValueError("Expected a lowercase SQL catalog identifier")
        return value

    # Apache Spark
    spark_app_name: str = Field(default="scientific-knowledge-lake")
    spark_master: str = Field(default="local[*]")

    # Trino Serving Layer
    trino_host: str = Field(default="localhost")
    trino_port: int = Field(default=8080)
    trino_user: str = Field(default="skl_analyst")
    trino_catalog: str = Field(default="iceberg")
    trino_schema: str = Field(default="gold")

    # OpenAlex Snapshot
    openalex_region: str = "us-east-1"
    openalex_snapshot_bucket: str = Field(default="openalex")
    subset_manifest_path: str = Field(default="configs/subset_manifest.json")


def get_settings() -> Settings:
    """Return a validated Settings instance."""
    return Settings()
