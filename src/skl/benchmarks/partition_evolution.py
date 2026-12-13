"""Demonstrate Iceberg partition evolution with old and new files in one table."""

from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as sf

from skl.utils.artifacts import Artifacts
from skl.utils.tables import pin_tables, read_pinned


def _file_inventory(files: DataFrame, year: int) -> list[dict[str, Any]]:
    # This experiment can have at most two specs. Bound driver collection even
    # if a table is modified unexpectedly.
    return [
        row.asDict()
        for row in (
            files.where(sf.col("content") == 0)
            .groupBy("spec_id")
            .agg(
                sf.count("*").alias("files"),
                sf.sum("record_count").alias("rows"),
                sf.sum("file_size_in_bytes").alias("bytes"),
                sf.sum(sf.xxhash64("file_path").cast("decimal(38,0)"))
                .cast("string")
                .alias("path_checksum"),
                sf.count(sf.when(sf.col("partition.publication_year") == year, 1)).alias(
                    "files_in_filter_year"
                ),
                sf.sum(
                    sf.when(
                        sf.col("partition.publication_year") == year, sf.col("file_size_in_bytes")
                    ).otherwise(0)
                ).alias("bytes_in_filter_year"),
            )
            .orderBy("spec_id")
            .limit(3)
            .collect()
        )
    ]


def partition_evolution(
    works: DataFrame, table: str, dataset_id: str, year: int, evidence: Artifacts
) -> dict[str, Any]:
    """Append disjoint halves under different specs and verify mixed-spec reads."""
    source = works.select("work_id", "publication_year")
    even_hash = sf.pmod(sf.xxhash64("work_id"), sf.lit(2)) == 0
    before, after = source.where(even_hash), source.where(~even_hash)
    spark = source.sparkSession
    context = spark.sparkContext
    namespace, name = table.rsplit(".", 1)

    context.setJobGroup("initial-spec", "Write works partitioned by year")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    (
        source.limit(0)
        .writeTo(table)
        .using("iceberg")
        .tableProperty("format-version", "2")
        .partitionedBy(sf.col("publication_year"))
        .create()
    )
    evidence.plan("initial-append.plan.txt", before)
    before.writeTo(table).option("snapshot-property.skl.dataset-id", dataset_id).append()
    original_snapshots = pin_tables(spark, namespace, (name,), dataset_id)
    original_files = _file_inventory(spark.table(f"{table}.files"), year)
    if len(original_files) != 1:
        raise ValueError("The initial half of the partition evolution cohort must contain data")

    context.setJobGroup("evolved-spec", "Add work-ID buckets and append new works")
    spark.sql(f"ALTER TABLE {table} ADD PARTITION FIELD bucket(32, work_id) AS work_id_bucket")
    evidence.plan("evolved-append.plan.txt", after)
    after.writeTo(table).option("snapshot-property.skl.dataset-id", dataset_id).append()
    evolved_snapshots = pin_tables(spark, namespace, (name,), dataset_id)
    mixed_files = _file_inventory(spark.table(f"{table}.files"), year)
    if len(mixed_files) != 2 or original_files[0] not in mixed_files:
        raise RuntimeError("Expected the original files and new files under two partition specs")

    context.setJobGroup("mixed-spec-verification", "Check mixed-spec results against Silver")
    output = read_pinned(spark, namespace, evolved_snapshots)[name].select(*source.columns)
    differences = source.exceptAll(output).unionByName(output.exceptAll(source)).limit(1)
    evidence.plan("mixed-spec-validation.plan.txt", differences)
    if differences.count():
        raise RuntimeError("The evolved table does not match the pinned Silver cohort")
    selected = output.where(sf.col("publication_year") == year)
    evidence.plan("year-filter.plan.txt", selected)
    year_rows = selected.count()

    return {
        "table": table,
        "snapshot_before": original_snapshots[name],
        "snapshot_after": evolved_snapshots[name],
        "files_before": original_files,
        "files_after": mixed_files,
        "filter_year": year,
        "filter_year_rows": year_rows,
        "original_files_retained": True,
        "rows_match": True,
    }
