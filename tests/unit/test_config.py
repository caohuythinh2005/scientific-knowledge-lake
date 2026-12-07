"""Unit tests for configuration loading."""

from skl.config import Settings


def test_default_settings() -> None:
    """Verify default configuration values are populated."""
    settings = Settings()
    assert settings.iceberg_catalog_name == "skl_catalog"
    assert settings.s3_bucket_raw == "openalex-raw"
    assert settings.trino_catalog == "iceberg"
