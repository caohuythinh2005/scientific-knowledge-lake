"""Orchestrate reproducible Bronze-to-Silver and Silver-to-Gold Spark jobs."""

import hashlib
import json
from collections.abc import Iterator
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as sf

from skl.analytics.gold_sql import load_queries
from skl.config import Settings
from skl.etl.bronze_to_silver import SILVER_TABLES, normalize, read_bronze
from skl.ingestion.openalex_downloader import LockedSubset
from skl.utils.artifacts import Artifacts
from skl.utils.spark_metrics import measured_session
from skl.utils.tables import apply_ddl, identifier, pin_tables, read_pinned, write_with_plan


def _write_frames(
    frames: Iterator[tuple[str, DataFrame]],
    prefix: str,
    dataset_id: str,
    evidence: Artifacts,
) -> list[str]:
    return [_publish(frame, prefix, name, dataset_id, evidence) for name, frame in frames]


def _publish(
    frame: DataFrame,
    prefix: str,
    name: str,
    dataset_id: str,
    evidence: Artifacts,
) -> str:
    frame.sparkSession.sparkContext.setJobGroup(name, f"Write {prefix}.{name}")
    write_with_plan(frame, f"{prefix}.{name}", dataset_id, evidence)
    return name


def run_silver(
    settings: Settings,
    subset: LockedSubset,
    run_id: str,
    namespace: str,
    ddl_root: Path,
    fixture_root: Path | None = None,
) -> None:
    """Load the selected Bronze files and publish new Iceberg Silver snapshots."""
    catalog = settings.iceberg_catalog_name
    prefix = f"{catalog}.{identifier(namespace)}"
    dataset = subset.dataset_id
    base = (
        fixture_root.resolve().as_uri()
        if fixture_root is not None
        else f"s3a://{settings.s3_bucket_raw}/{dataset}"
    )
    evidence = Artifacts(settings, run_id)
    evidence.start()
    evidence.write_json("subset.json", subset.model_dump(mode="json"))
    with measured_session(settings, run_id, evidence) as spark:
        apply_ddl(spark, ddl_root / "01_silver.sql", catalog, namespace)
        raw = read_bronze(spark, base, subset)
        _write_frames(normalize(raw), prefix, dataset, evidence)
        snapshots = pin_tables(spark, prefix, SILVER_TABLES, dataset)
        evidence.write_json(
            "metadata.json",
            {
                "dataset_id": dataset,
                "namespace": namespace,
                "snapshot_ids": snapshots,
            },
        )


def run_gold(
    settings: Settings,
    subset: LockedSubset,
    run_id: str,
    silver: str,
    gold: str,
    ddl_root: Path,
    gold_sql_root: Path | None = None,
) -> None:
    """Read one pinned Silver cohort and materialize the Gold workloads."""
    catalog = settings.iceberg_catalog_name
    source, target = f"{catalog}.{identifier(silver)}", f"{catalog}.{identifier(gold)}"
    dataset = subset.dataset_id
    queries = load_queries(gold_sql_root or ddl_root.parent / "gold")
    evidence = Artifacts(settings, run_id)
    evidence.start()
    evidence.write_json("subset.json", subset.model_dump(mode="json"))
    with measured_session(settings, run_id, evidence) as spark:
        snapshots = pin_tables(spark, source, SILVER_TABLES, dataset)
        for name, pinned in read_pinned(spark, source, snapshots).items():
            pinned.createOrReplaceTempView(f"silver_{name}")
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {target}")
        names = []
        inputs = json.dumps([dataset, source, snapshots], sort_keys=True)
        definition = hashlib.sha256(inputs.encode())
        for query in queries:
            definition.update(json.dumps([query.name, query.sql]).encode())
            if query.is_view:
                spark.sql(query.sql).createOrReplaceTempView(query.name)
                continue
            table = f"{target}.{query.name}"
            exists = spark.catalog.tableExists(table)
            signature = definition.hexdigest()
            matching = (
                exists
                and spark.sql(f"""
                SELECT 1 FROM {table}.refs r JOIN {table}.snapshots s
                ON r.snapshot_id = s.snapshot_id
                WHERE r.name = 'main' AND s.summary['skl.gold-definition'] = '{signature}'
            """).first()
                is not None
            )
            if not matching:
                frame = spark.sql(query.sql)
                if not exists:
                    writer = frame.limit(0).writeTo(table).using("iceberg")
                    if query.partition_by:
                        columns = [sf.col(name) for name in query.partition_by]
                        writer = writer.partitionedBy(columns[0], *columns[1:])
                    writer.create()
                spark.sparkContext.setJobGroup(query.name, f"Write {table}")
                write_with_plan(
                    frame,
                    table,
                    dataset,
                    evidence,
                    snapshot_properties={"skl.gold-definition": signature},
                )
            names.append(query.name)
            spark.table(table).createOrReplaceTempView(query.name)
        evidence.write_json(
            "metadata.json",
            {
                "dataset_id": dataset,
                "input_namespace": silver,
                "input_snapshot_ids": snapshots,
                "namespace": gold,
                "sql_queries": [query.name for query in queries],
                "snapshot_ids": pin_tables(spark, target, tuple(names), dataset),
            },
        )
