"""Orchestrate reproducible Bronze-to-Silver and Silver-to-Gold Spark jobs."""

from collections.abc import Iterator
from pathlib import Path

from pyspark.sql import DataFrame

from skl.analytics.research_metrics import compute_metrics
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
) -> None:
    """Read one pinned Silver cohort and materialize the Gold workloads."""
    catalog = settings.iceberg_catalog_name
    source, target = f"{catalog}.{identifier(silver)}", f"{catalog}.{identifier(gold)}"
    dataset = subset.dataset_id
    evidence = Artifacts(settings, run_id)
    evidence.start()
    evidence.write_json("subset.json", subset.model_dump(mode="json"))
    with measured_session(settings, run_id, evidence) as spark:
        snapshots = pin_tables(spark, source, SILVER_TABLES, dataset)
        apply_ddl(spark, ddl_root / "02_gold.sql", catalog, gold)
        frames = compute_metrics(read_pinned(spark, source, snapshots))
        names = _write_frames(frames, target, dataset, evidence)
        evidence.write_json(
            "metadata.json",
            {
                "dataset_id": dataset,
                "input_namespace": silver,
                "input_snapshot_ids": snapshots,
                "namespace": gold,
                "snapshot_ids": pin_tables(spark, target, tuple(names), dataset),
            },
        )
