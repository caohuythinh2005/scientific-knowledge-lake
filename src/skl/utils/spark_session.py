"""Factory for Spark sessions backed by Iceberg and S3-compatible storage."""

from pyspark.sql import SparkSession

from skl.config import Settings, get_settings


def build_spark_session(
    app_name: str | None = None,
    settings: Settings | None = None,
    extra_conf: dict[str, str] | None = None,
) -> SparkSession:
    """Create the REST-backed platform session or a local test session."""
    cfg = settings or get_settings()
    catalog = f"spark.sql.catalog.{cfg.iceberg_catalog_name}"
    builder = SparkSession.builder.appName(app_name or cfg.spark_app_name).master(cfg.spark_master)
    options = {"spark.sql.session.timeZone": "UTC", "spark.eventLog.enabled": "false"}
    if cfg.spark_iceberg_enabled:
        options.update(
            {
                "spark.sql.extensions": (
                    "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
                ),
                catalog: "org.apache.iceberg.spark.SparkCatalog",
                f"{catalog}.type": cfg.iceberg_catalog_type,
                f"{catalog}.warehouse": cfg.iceberg_warehouse,
            }
        )
        if cfg.iceberg_catalog_type == "rest":
            options.update(
                {
                    f"{catalog}.uri": cfg.iceberg_catalog_uri,
                    f"{catalog}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
                    f"{catalog}.s3.endpoint": cfg.s3_endpoint,
                    f"{catalog}.s3.path-style-access": "true",
                    f"{catalog}.client.region": cfg.s3_region,
                    f"{catalog}.s3.access-key-id": cfg.s3_access_key,
                    f"{catalog}.s3.secret-access-key": cfg.s3_secret_key,
                    "spark.hadoop.fs.s3a.endpoint": cfg.s3_endpoint,
                    "spark.hadoop.fs.s3a.endpoint.region": cfg.s3_region,
                    "spark.hadoop.fs.s3a.access.key": cfg.s3_access_key,
                    "spark.hadoop.fs.s3a.secret.key": cfg.s3_secret_key,
                    "spark.hadoop.fs.s3a.path.style.access": "true",
                    "spark.hadoop.fs.s3a.connection.ssl.enabled": str(
                        cfg.s3_endpoint.startswith("https://")
                    ).lower(),
                    "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
                    "spark.hadoop.fs.s3a.aws.credentials.provider": (
                        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
                    ),
                    "spark.redaction.regex": "(?i)secret|password|token|access[. -]?key",
                }
            )
    options.update(extra_conf or {})
    for key, value in options.items():
        builder.config(key, value)
    return builder.getOrCreate()
