"""Command-line interface entrypoint for Scientific Knowledge Lake jobs."""

from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Annotated

import typer

from skl.benchmarks.stretch import StretchSuite, run_stretch
from skl.benchmarks.workloads import run_benchmark
from skl.config import Settings, get_settings
from skl.ingestion.fixture import generate_fixture
from skl.ingestion.openalex_downloader import (
    LockedSubset,
    SubsetSpec,
    fetch_subset,
    ingest_subset,
    json_bytes,
    resolve_subset,
)
from skl.ingestion.synthetic import generate_demo
from skl.jobs.pipeline import run_gold, run_silver

app = typer.Typer(
    name="skl",
    help="Scientific Knowledge Lake CLI for ingestion, Spark ETL, and analytics.",
    no_args_is_help=True,
    pretty_exceptions_show_locals=False,
)


@app.command("show-config")
def show_config() -> None:
    """Print non-sensitive active configuration values."""
    settings = get_settings()
    typer.echo(f"Catalog      : {settings.iceberg_catalog_name} ({settings.iceberg_catalog_uri})")
    typer.echo(f"Warehouse    : {settings.iceberg_warehouse}")
    typer.echo(f"S3 Endpoint  : {settings.s3_endpoint}")
    typer.echo(f"Spark Master : {settings.spark_master}")
    typer.echo(
        f"Trino Target : {settings.trino_host}:{settings.trino_port}/{settings.trino_catalog}"
    )


@app.command("plan")
def plan(output: Path, recipe: Path | None = None) -> None:
    """Lock a cohort using only the upstream manifests and object metadata."""
    settings = get_settings()
    spec = SubsetSpec.model_validate_json(
        (recipe or Path(settings.subset_manifest_path)).read_bytes()
    )
    subset = resolve_subset(settings, spec)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("xb") as handle:
        handle.write(json_bytes(subset.model_dump(mode="json")))
    typer.echo(f"{subset.dataset_id}  {subset.total_bytes:,} bytes  {len(subset.shards)} files")


@app.command("ingest")
def ingest(locked_manifest: Path, fixture_root: Path | None = None) -> None:
    """Copy only locked objects into Bronze and publish their completion manifest."""
    subset = LockedSubset.model_validate_json(locked_manifest.read_bytes())
    ingest_subset(get_settings(), subset, fixture_root)
    typer.echo(subset.dataset_id)


@app.command("fixture")
def fixture(root: Path, works: int | None = None, seed: int = 42) -> None:
    """Create a deterministic synthetic snapshot for smoke tests."""
    subset = generate_fixture(root) if works is None else generate_demo(root, works, seed)
    typer.echo(subset.dataset_id)


@app.command("publish-fixture")
def publish_fixture(works: int | None = None, seed: int = 42) -> None:
    """Write the synthetic cohort to the configured Bronze bucket."""
    with TemporaryDirectory(prefix="skl-fixture-") as folder:
        root = Path(folder)
        subset = generate_fixture(root) if works is None else generate_demo(root, works, seed)
        ingest_subset(get_settings(), subset, root)
    typer.echo(subset.dataset_id)


def _job_subset(settings: Settings, dataset_id: str, fixture_root: Path | None) -> LockedSubset:
    if fixture_root is None:
        return fetch_subset(settings, dataset_id)
    subset = LockedSubset.model_validate_json((fixture_root / "manifest.json").read_bytes())
    if subset.dataset_id != dataset_id or subset.source != "synthetic":
        raise ValueError("The local fixture does not match the requested dataset ID")
    return subset


@app.command("silver")
def silver(
    dataset_id: str,
    run_id: str,
    namespace: str = "silver",
    ddl_root: Path = Path("sql/ddl"),
    fixture_root: Path | None = None,
) -> None:
    """Normalize one completed Bronze cohort into the selected Silver namespace."""
    settings = get_settings()
    subset = _job_subset(settings, dataset_id, fixture_root)
    run_silver(settings, subset, run_id, namespace, ddl_root, fixture_root)


@app.command("gold")
def gold(
    dataset_id: str,
    run_id: str,
    silver_namespace: str = "silver",
    gold_namespace: str = "gold",
    ddl_root: Path = Path("sql/ddl"),
    fixture_root: Path | None = None,
    gold_sql_root: Path | None = None,
) -> None:
    """Publish analytical marts from pinned Silver snapshots."""
    settings = get_settings()
    subset = _job_subset(settings, dataset_id, fixture_root)
    run_gold(settings, subset, run_id, silver_namespace, gold_namespace, ddl_root, gold_sql_root)


@app.command("benchmark")
def benchmark(
    suite: str,
    variant: str,
    dataset_id: str,
    run_id: str,
    silver_namespace: str = "silver",
    partitions: int = 200,
    year: int = 2023,
    baseline_id: str | None = None,
    trino_repetitions: int = 0,
    skew_threshold: str = "256m",
    skew_factor: float = 5.0,
    advisory_size: str = "64m",
    salt_buckets: int = 16,
    warmup_runs: int = 0,
    peer_sample: int = 64,
    fixture_root: Path | None = None,
) -> None:
    """Measure a system experiment against a completed Silver cohort."""
    settings = get_settings()
    subset = _job_subset(settings, dataset_id, fixture_root)
    run_benchmark(
        settings,
        subset,
        run_id,
        suite,
        variant,
        silver_namespace,
        partitions,
        year,
        baseline_id,
        trino_repetitions,
        skew_threshold,
        skew_factor,
        advisory_size,
        salt_buckets,
        warmup_runs,
        peer_sample,
    )


@app.command("stretch")
def stretch(
    suite: Annotated[StretchSuite, typer.Argument()],
    dataset_id: str,
    run_id: str,
    silver_namespace: str = "silver",
    year: int = 2023,
    rsd: float = 0.05,
    max_vertices: int = 0,
    iterations: int = 10,
    repetitions: int = 3,
    file_partitions: int = 16,
    fixture_root: Path | None = None,
) -> None:
    """Run citation PageRank, approximate counts, Bloom filters, or partition evolution."""
    settings = get_settings()
    subset = _job_subset(settings, dataset_id, fixture_root)
    run_stretch(
        settings,
        subset,
        run_id,
        suite,
        silver_namespace,
        year=year,
        rsd=rsd,
        max_vertices=max_vertices,
        iterations=iterations,
        repetitions=repetitions,
        file_partitions=file_partitions,
    )


if __name__ == "__main__":
    app()
