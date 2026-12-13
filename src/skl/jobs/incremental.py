"""Grow a Silver cohort in place with Iceberg MERGE and check it against a full rebuild.

``init`` copies an existing Silver cohort into a new namespace and records the raw work
references. ``apply`` reads only the Bronze shards that the larger cohort adds, merges them,
and compares every table with the full rebuild of that cohort. ``gold`` recomputes the Gold
tables in full from the merged Silver tables, with the same ordered ``sql/gold`` definitions as
the regular Gold job, and compares them the same way.

Silver keeps a citation only when both works are in the cohort, so a later cohort can make an
older reference valid. ``work_references`` keeps every reference to make that possible.
"""

import argparse
import time
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as sf

from skl.analytics.gold_sql import load_queries
from skl.config import Settings, get_settings
from skl.etl.bronze_to_silver import SILVER_TABLES, normalize, openalex_id, read_bronze
from skl.ingestion.openalex_downloader import LockedSubset, Shard, fetch_subset
from skl.utils.artifacts import Artifacts
from skl.utils.spark_metrics import measured_session
from skl.utils.tables import apply_ddl, identifier, pin_tables, read_pinned, replace_rows

REFERENCES = "work_references"
_DIMENSION_KEYS = {
    "authors": "author_id",
    "institutions": "institution_id",
    "topics": "topic_id",
    "sources": "source_id",
}
_SUMMARY_KEYS = (
    "added-records",
    "deleted-records",
    "added-data-files",
    "deleted-data-files",
    "added-files-size",
    "total-records",
    "total-files-size",
)


def delta_shards(base: LockedSubset, target: LockedSubset) -> list[Shard]:
    """Return the shards the target adds. The base cohort must be contained in the target."""
    wanted = {shard.key: shard.etag for shard in target.shards}
    missing = [shard.key for shard in base.shards if wanted.get(shard.key) != shard.etag]
    if missing:
        raise ValueError(f"{len(missing)} base shards are not in the target cohort: {missing[:3]}")
    known = {shard.key for shard in base.shards}
    return [shard for shard in target.shards if shard.key not in known]


def _references(works: DataFrame) -> DataFrame:
    """Every non-self reference of the given raw works, resolved or not."""
    return (
        works.select(
            openalex_id(sf.col("id"), "W").alias("citing_work_id"),
            sf.col("publication_year").alias("citing_year"),
            sf.explode("referenced_works").alias("reference"),
        )
        .select(
            "citing_work_id",
            openalex_id(sf.col("reference"), "W").alias("cited_work_id"),
            "citing_year",
        )
        .where("citing_work_id IS NOT NULL AND cited_work_id IS NOT NULL")
        .where("citing_work_id != cited_work_id")
        .distinct()
    )


def _bronze(settings: Settings, spark: SparkSession, subset: LockedSubset) -> dict[str, DataFrame]:
    return read_bronze(spark, f"s3a://{settings.s3_bucket_raw}/{subset.dataset_id}", subset)


def _current(spark: SparkSession, table: str) -> tuple[int, dict[str, str]]:
    row = spark.sql(
        f"SELECT s.snapshot_id, s.summary FROM {table}.refs r "
        f"JOIN {table}.snapshots s ON r.snapshot_id = s.snapshot_id WHERE r.name = 'main'"
    ).first()
    assert row is not None
    return int(row.snapshot_id), dict(row.summary)


def _timed_sql(spark: SparkSession, table: str, statement: str) -> dict[str, Any]:
    """Run one write and report its duration and what the new snapshot changed."""
    before = _current(spark, table)[0]
    spark.sparkContext.setJobGroup(table, statement[:80])
    start = time.monotonic()
    spark.sql(statement)
    seconds = time.monotonic() - start
    snapshot, summary = _current(spark, table)
    changed = snapshot != before
    return {
        "seconds": round(seconds, 1),
        "snapshot_id": snapshot,
        "new_snapshot": changed,
        **{key: int(summary.get(key, 0)) for key in _SUMMARY_KEYS if changed},
    }


def _insert_missing(spark: SparkSession, frame: DataFrame, table: str) -> dict[str, Any]:
    """Insert the rows that are not already present, comparing every column null-safely."""
    frame.createOrReplaceTempView("incoming")
    match = " AND ".join(f"t.{name} <=> s.{name}" for name in frame.columns)
    return _timed_sql(
        spark,
        table,
        f"MERGE INTO {table} t USING incoming s ON {match} WHEN NOT MATCHED THEN INSERT *",
    )


def _merge_dimension(spark: SparkSession, frame: DataFrame, table: str, key: str) -> dict[str, Any]:
    """Keep the greatest (has_full_profile, fields...) per key, the rule the full build uses."""
    fields = ["has_full_profile", *(c for c in frame.columns if c not in {key, "has_full_profile"})]
    newer = "struct({}) > struct({})".format(
        ", ".join(f"s.{name}" for name in fields), ", ".join(f"t.{name}" for name in fields)
    )
    frame.createOrReplaceTempView("incoming")
    return _timed_sql(
        spark,
        table,
        f"MERGE INTO {table} t USING incoming s ON t.{key} = s.{key} "
        f"WHEN MATCHED AND {newer} THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
    )


def _merge_works(spark: SparkSession, frame: DataFrame, prefix: str) -> dict[str, Any]:
    """Upsert works, first removing bridge rows of works whose content changed."""
    table = f"{prefix}.works"
    frame.createOrReplaceTempView("incoming")
    differs = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in frame.columns if c != "work_id")
    spark.sql(
        f"SELECT s.work_id FROM incoming s JOIN {table} t ON t.work_id = s.work_id WHERE {differs}"
    ).localCheckpoint().createOrReplaceTempView("changed_works")
    changed = spark.table("changed_works").count()
    if changed:
        for name, column in (
            ("work_authorships", "work_id"),
            ("work_topics", "work_id"),
            ("work_citations", "citing_work_id"),
            (REFERENCES, "citing_work_id"),
        ):
            spark.sql(
                f"DELETE FROM {prefix}.{name} WHERE {column} IN (SELECT work_id FROM changed_works)"
            )
    result = _timed_sql(
        spark,
        table,
        f"MERGE INTO {table} t USING incoming s ON t.work_id = s.work_id "
        f"WHEN MATCHED AND ({differs}) THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
    )
    return {**result, "changed_existing_works": changed}


def _fingerprint(frame: DataFrame, columns: list[str]) -> dict[str, str]:
    """Order-independent row count and content checksum."""
    row = (
        frame.select(
            sf.xxhash64(*columns).cast("decimal(38,0)").alias("hash"),
        )
        .agg(sf.count(sf.lit(1)).alias("rows"), sf.sum("hash").alias("checksum"))
        .first()
    )
    assert row is not None
    return {"rows": str(row.rows), "checksum": str(row.checksum)}


def _compare(spark: SparkSession, prefix: str, expected: str, dataset: str) -> dict[str, Any]:
    """Compare each table with the full rebuild of the same cohort."""
    reference = read_pinned(spark, expected, pin_tables(spark, expected, SILVER_TABLES, dataset))
    report = {}
    for name in SILVER_TABLES:
        columns = reference[name].columns
        actual = _fingerprint(spark.table(f"{prefix}.{name}"), columns)
        wanted = _fingerprint(reference[name], columns)
        report[name] = {"incremental": actual, "full_rebuild": wanted, "match": actual == wanted}
    return report


def seed(spark: SparkSession, settings: Settings, args: argparse.Namespace) -> dict[str, Any]:
    """Copy the base Silver cohort and record the references of its works."""
    catalog = settings.iceberg_catalog_name
    prefix = f"{catalog}.{identifier(args.namespace)}"
    source = f"{catalog}.{identifier(args.expected)}"
    subset = fetch_subset(settings, args.dataset_id)
    apply_ddl(spark, args.ddl_root / "01_silver.sql", catalog, args.namespace)
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {prefix}.{REFERENCES} "
        "(citing_work_id string, cited_work_id string, citing_year int) USING iceberg"
    )
    snapshots = pin_tables(spark, source, SILVER_TABLES, args.dataset_id)
    for name, frame in read_pinned(spark, source, snapshots).items():
        replace_rows(frame, f"{prefix}.{name}", args.dataset_id)
    raw = _bronze(settings, spark, subset)
    replace_rows(_references(raw["works"]), f"{prefix}.{REFERENCES}", args.dataset_id)
    comparison = _compare(spark, prefix, source, args.dataset_id)
    return {
        "dataset_id": args.dataset_id,
        "comparison": comparison,
        "all_match": all(item["match"] for item in comparison.values()),
        "snapshot_ids": {name: _current(spark, f"{prefix}.{name}")[0] for name in SILVER_TABLES},
    }


def apply_delta(
    spark: SparkSession, settings: Settings, args: argparse.Namespace
) -> dict[str, Any]:
    """Merge only the shards that the target cohort adds to the base cohort."""
    catalog = settings.iceberg_catalog_name
    prefix = f"{catalog}.{identifier(args.namespace)}"
    base = fetch_subset(settings, args.base_dataset_id)
    target = fetch_subset(settings, args.dataset_id)
    shards = delta_shards(base, target)
    delta = target.model_copy(update={"shards": shards})
    before = {name: _current(spark, f"{prefix}.{name}")[0] for name in SILVER_TABLES}
    rows_before = {name: spark.table(f"{prefix}.{name}").count() for name in SILVER_TABLES}
    # Every shard of the target, including the added ones, is archived under its own prefix.
    raw = read_bronze(spark, f"s3a://{settings.s3_bucket_raw}/{target.dataset_id}", delta)

    merges: dict[str, Any] = {}
    start = time.monotonic()
    for name, frame in normalize(raw):
        if name == "works":
            merges[name] = _merge_works(spark, frame, prefix)
        elif name in _DIMENSION_KEYS:
            merges[name] = _merge_dimension(spark, frame, f"{prefix}.{name}", _DIMENSION_KEYS[name])
        elif name != "work_citations":
            merges[name] = _insert_missing(spark, frame, f"{prefix}.{name}")

    references = _references(raw["works"])
    merges[REFERENCES] = _insert_missing(spark, references, f"{prefix}.{REFERENCES}")
    added = (
        raw["works"]
        .select(openalex_id(sf.col("id"), "W").alias("work_id"))
        .where("work_id IS NOT NULL")
        .distinct()
    )
    everything = spark.table(f"{prefix}.{REFERENCES}")
    # New edges start at an added work, or are older references that an added work resolves.
    candidates = everything.join(
        added.withColumnRenamed("work_id", "citing_work_id"), "citing_work_id", "left_semi"
    ).unionByName(
        everything.join(
            added.withColumnRenamed("work_id", "cited_work_id"), "cited_work_id", "left_semi"
        )
    )
    edges = (
        candidates.distinct()
        .join(
            spark.table(f"{prefix}.works").select(sf.col("work_id").alias("cited_work_id")),
            "cited_work_id",
            "left_semi",
        )
        .select("citing_work_id", "cited_work_id", "citing_year")
    )
    merges["work_citations"] = _insert_missing(spark, edges, f"{prefix}.work_citations")
    merge_seconds = time.monotonic() - start

    comparison = _compare(spark, prefix, f"{catalog}.{identifier(args.expected)}", args.dataset_id)
    # The pre-merge snapshots must still be readable.
    time_travel = {
        name: spark.read.option("snapshot-id", str(snapshot)).table(f"{prefix}.{name}").count()
        == rows_before[name]
        for name, snapshot in before.items()
    }
    return {
        "base_dataset_id": args.base_dataset_id,
        "dataset_id": args.dataset_id,
        "delta_files": len(shards),
        "delta_compressed_bytes": sum(shard.size for shard in shards),
        "merge_seconds": round(merge_seconds, 1),
        "merges": merges,
        "comparison": comparison,
        "all_match": all(item["match"] for item in comparison.values()),
        "snapshot_ids_before": before,
        "time_travel_ok": time_travel,
    }


def recompute_gold(
    spark: SparkSession, settings: Settings, args: argparse.Namespace
) -> dict[str, Any]:
    """Rebuild Gold in full from the merged Silver tables. This step is not incremental."""
    catalog = settings.iceberg_catalog_name
    source = f"{catalog}.{identifier(args.silver)}"
    target = f"{catalog}.{identifier(args.namespace)}"
    expected = f"{catalog}.{identifier(args.expected)}"
    queries = load_queries(args.gold_sql_root)
    snapshots = {name: _current(spark, f"{source}.{name}")[0] for name in SILVER_TABLES}
    for name, pinned in read_pinned(spark, source, snapshots).items():
        pinned.createOrReplaceTempView(f"silver_{name}")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {target}")
    names = []
    start = time.monotonic()
    for query in queries:
        if query.is_view:
            spark.sql(query.sql).createOrReplaceTempView(query.name)
            continue
        table = f"{target}.{query.name}"
        frame = spark.sql(query.sql)
        if not spark.catalog.tableExists(table):
            writer = frame.limit(0).writeTo(table).using("iceberg")
            if query.partition_by:
                partitions = [sf.col(column) for column in query.partition_by]
                writer = writer.partitionedBy(partitions[0], *partitions[1:])
            writer.create()
        spark.sparkContext.setJobGroup(query.name, f"Write {table}")
        replace_rows(frame, table, args.dataset_id)
        # Later definitions read the materialized table, as in the regular Gold job.
        spark.table(table).createOrReplaceTempView(query.name)
        names.append(query.name)
    seconds = time.monotonic() - start
    reference = read_pinned(
        spark, expected, pin_tables(spark, expected, tuple(names), args.dataset_id)
    )
    comparison = {}
    for name in names:
        columns = reference[name].columns
        actual = _fingerprint(spark.table(f"{target}.{name}"), columns)
        wanted = _fingerprint(reference[name], columns)
        comparison[name] = {
            "incremental": actual,
            "full_rebuild": wanted,
            "match": actual == wanted,
        }
    return {
        "dataset_id": args.dataset_id,
        "input_snapshot_ids": snapshots,
        "gold_tables": names,
        "gold_seconds": round(seconds, 1),
        "comparison": comparison,
        "all_match": all(item["match"] for item in comparison.values()),
    }


def main() -> None:
    """Run one step and persist its evidence."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("init", "apply", "gold"))
    parser.add_argument("dataset_id")
    parser.add_argument("run_id")
    parser.add_argument("--expected", required=True, help="Full-rebuild namespace to compare with")
    parser.add_argument("--silver", default="silver_incr", help="Merged Silver input (gold)")
    parser.add_argument("--base-dataset-id", help="Cohort already in the target (apply)")
    parser.add_argument("--namespace", help="Target; defaults to silver_incr or gold_incr")
    parser.add_argument("--ddl-root", type=Path, default=Path("/opt/skl/sql/ddl"))
    parser.add_argument(
        "--gold-sql-root",
        type=Path,
        default=Path("/opt/skl/sql/gold"),
        help="Ordered Gold SQL definitions (gold)",
    )
    args = parser.parse_args()
    args.namespace = args.namespace or ("gold_incr" if args.mode == "gold" else "silver_incr")
    if args.namespace == args.expected:
        parser.error("Refusing to write into the full-rebuild namespace")
    if (args.mode == "apply") != (args.base_dataset_id is not None):
        parser.error("Pass --base-dataset-id only for apply")
    settings = get_settings()
    evidence = Artifacts(settings, args.run_id)
    evidence.start()
    with measured_session(settings, args.run_id, evidence) as spark:
        step = {"init": seed, "apply": apply_delta, "gold": recompute_gold}[args.mode]
        result = step(spark, settings, args)
        evidence.write_json("result.json", result)
    print("RESULT", result, flush=True)
    if not result["all_match"]:
        raise SystemExit("Incremental tables differ from the full rebuild")


if __name__ == "__main__":
    main()
