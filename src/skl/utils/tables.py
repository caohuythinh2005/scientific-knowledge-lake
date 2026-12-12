"""Read, pin, and atomically replace Iceberg table contents."""

import re
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as sf

from skl.utils.artifacts import Artifacts


def identifier(value: str) -> str:
    """Validate an unquoted identifier passed through a user-facing command."""
    if not re.fullmatch(r"[a-z][a-z0-9_]*", value):
        raise ValueError(f"Invalid SQL identifier: {value}")
    return value


def apply_ddl(spark: SparkSession, path: Path, catalog: str, namespace: str) -> None:
    """Apply a versioned SQL schema to the selected catalog and namespace."""
    sql = path.read_text().format(catalog=identifier(catalog), namespace=identifier(namespace))
    for statement in sql.split(";"):
        if statement.strip():
            spark.sql(statement)


def replace_rows(
    frame: DataFrame,
    table: str,
    dataset_id: str,
    *,
    snapshot_properties: dict[str, str] | None = None,
) -> None:
    """Overwrite every partition, including partitions now absent from the input."""
    writer = frame.writeTo(table).option("snapshot-property.skl.dataset-id", dataset_id)
    for name, value in (snapshot_properties or {}).items():
        writer.option(f"snapshot-property.{name}", value)
    writer.overwrite(sf.lit(True))


def pin_tables(
    spark: SparkSession,
    prefix: str,
    names: tuple[str, ...],
    dataset_id: str,
) -> dict[str, int]:
    """Resolve the current snapshot for each table and verify common dataset lineage."""
    snapshots = {}
    for name in names:
        table = f"{prefix}.{name}"
        row = spark.sql(f"""
            SELECT s.snapshot_id, s.summary['skl.dataset-id'] AS dataset_id
            FROM {table}.refs r
            JOIN {table}.snapshots s ON r.snapshot_id = s.snapshot_id
            WHERE r.name = 'main'
        """).first()
        if row is None or row.dataset_id != dataset_id:
            raise ValueError(f"{table} does not have a current snapshot for {dataset_id}")
        snapshots[name] = int(row.snapshot_id)
    return snapshots


def read_pinned(
    spark: SparkSession,
    prefix: str,
    snapshots: dict[str, int],
) -> dict[str, DataFrame]:
    """Read all inputs at exactly the selected Iceberg snapshot IDs."""
    return {
        name: spark.read.option("snapshot-id", str(snapshot)).table(f"{prefix}.{name}")
        for name, snapshot in snapshots.items()
    }


def write_with_plan(
    frame: DataFrame,
    table: str,
    dataset_id: str,
    evidence: Artifacts,
    *,
    snapshot_properties: dict[str, str] | None = None,
) -> None:
    """Record the write input plan and atomically replace the table contents."""
    evidence.plan(f"{table.rsplit('.', 1)[-1]}.plan.txt", frame)
    replace_rows(frame, table, dataset_id, snapshot_properties=snapshot_properties)
