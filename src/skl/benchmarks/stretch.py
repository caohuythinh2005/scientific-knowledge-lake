"""Optional citation ranking, approximate aggregation, and Parquet skipping experiments."""

from pathlib import Path
from time import perf_counter
from typing import Any, Literal
from urllib.parse import urlparse

from pyspark.sql import DataFrame
from pyspark.sql import functions as sf

from skl.analytics.pagerank import citation_pagerank, graphframes_pagerank
from skl.benchmarks.partition_evolution import partition_evolution
from skl.config import Settings
from skl.ingestion.openalex_downloader import LockedSubset
from skl.utils.artifacts import Artifacts
from skl.utils.spark_metrics import measured_session
from skl.utils.tables import identifier, pin_tables, read_pinned, write_with_plan

StretchSuite = Literal[
    "pagerank", "graphframes-pagerank", "approximate", "data-skipping", "partition-evolution"
]
_INPUTS = {
    "pagerank": ("work_citations",),
    "graphframes-pagerank": ("work_citations",),
    "approximate": ("works", "work_authorships"),
    "data-skipping": ("works",),
    "partition-evolution": ("works",),
}
_RANKERS = {
    "pagerank": citation_pagerank,
    "graphframes-pagerank": graphframes_pagerank,
}


def _checkpoint_directory(evidence_uri: str, run_id: str) -> str:
    uri = urlparse(evidence_uri)
    path = f"{uri.path.rstrip('/')}/{run_id}/pagerank-checkpoints"
    if uri.scheme == "s3":
        return f"s3a://{uri.netloc}{path}"
    return (Path(uri.path) / run_id / "pagerank-checkpoints").resolve().as_uri()


def _create_output(
    frame: DataFrame,
    table: str,
    dataset_id: str,
    evidence: Artifacts,
    properties: dict[str, str] | None = None,
) -> dict[str, int]:
    spark = frame.sparkSession
    namespace, name = table.rsplit(".", 1)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    writer = frame.limit(0).writeTo(table).using("iceberg")
    for key, value in (properties or {}).items():
        writer = writer.tableProperty(key, value)
    writer.create()
    write_with_plan(frame, table, dataset_id, evidence)
    return pin_tables(spark, namespace, (name,), dataset_id)


def _approximate(
    inputs: dict[str, DataFrame], year: int, rsd: float, repetitions: int, evidence: Artifacts
) -> dict[str, Any]:
    works = inputs["works"].where(sf.col("publication_year") == year).select("work_id")
    authors = inputs["work_authorships"].select("work_id", "author_id").join(works, "work_id")
    aggregations = {
        "exact": sf.countDistinct("author_id"),
        "hll": sf.approx_count_distinct("author_id", rsd),
    }
    measurements: dict[str, list[dict[str, int | float]]] = {name: [] for name in aggregations}
    context = authors.sparkSession.sparkContext
    context.setJobGroup("approximate-warmup", "Warm up exact and approximate aggregation")
    for expression in aggregations.values():
        authors.agg(expression).collect()
    for repetition in range(repetitions):
        order = tuple(aggregations) if repetition % 2 == 0 else tuple(reversed(aggregations))
        for name in order:
            group = f"{name}-{repetition + 1}"
            context.setJobGroup(group, f"Count distinct authors using {name}")
            frame = authors.agg(aggregations[name].alias("authors"))
            start = perf_counter()
            count = frame.collect()[0].authors
            measurements[name].append({"authors": count, "runtime_seconds": perf_counter() - start})
            if repetition == 0:
                evidence.plan(f"{name}.plan.txt", frame)
    exact = measurements["exact"][0]["authors"]
    estimated = measurements["hll"][0]["authors"]
    return {
        "measurements": measurements,
        "absolute_error": abs(estimated - exact),
        "relative_error": abs(estimated - exact) / exact if exact else None,
    }


def _bloom_probe(
    settings: Settings,
    table: str,
    snapshot_id: int,
    work_id: str,
    repetitions: int,
    evidence: Artifacts,
) -> dict[str, Any]:
    from trino.dbapi import connect

    catalog = identifier(settings.trino_catalog)
    schema, name = table.split(".")[-2:]
    # Read a payload column as well as the count so this probe requires a data scan.
    sql = f"""
        SELECT count(*), sum(publication_year)
        FROM {catalog}.{schema}.{name} FOR VERSION AS OF {snapshot_id}
        WHERE work_id = ?
    """
    measurements: dict[str, list[dict[str, Any]]] = {"bloom_off": [], "bloom_on": []}
    bounds: list[int] = []
    with (
        connect(
            host=settings.trino_host,
            port=settings.trino_port,
            user=settings.trino_user,
            catalog=catalog,
            schema=schema,
            request_timeout=120,
        ) as connection,
        connection.cursor() as cursor,
    ):
        for repetition in range(repetitions + 1):
            order = ("bloom_off", "bloom_on") if repetition % 2 == 0 else ("bloom_on", "bloom_off")
            for mode in order:
                enabled = str(mode == "bloom_on").lower()
                cursor.execute(
                    f"SET SESSION {catalog}.parquet_use_bloom_filter = {enabled}"
                ).fetchall()
                start = perf_counter()
                rows = cursor.execute(sql, [work_id]).fetchall()
                bounds.append(rows[0][0])
                if repetition:
                    measurements[mode].append(
                        {
                            "runtime_seconds": perf_counter() - start,
                            "rows": rows,
                            "query_id": cursor.query_id,
                            "stats": dict(cursor.stats),
                        }
                    )
        for mode in measurements:
            enabled = str(mode == "bloom_on").lower()
            cursor.execute(f"SET SESSION {catalog}.parquet_use_bloom_filter = {enabled}").fetchall()
            plan = cursor.execute(f"EXPLAIN ANALYZE {sql}", [work_id]).fetchall()
            evidence.write(f"{mode}.trino.plan.txt", "\n".join(row[0] for row in plan).encode())
    expected = measurements["bloom_off"][0]["rows"]
    if any(count != 1 for count in bounds) or any(
        measurement["rows"] != expected
        for records in measurements.values()
        for measurement in records
    ):
        raise RuntimeError("Bloom filter scan must return the same single work in both modes")
    return {"probe_work_id": work_id, "measurements": measurements, "output_match": True}


def run_stretch(
    settings: Settings,
    subset: LockedSubset,
    run_id: str,
    suite: StretchSuite,
    silver_namespace: str,
    *,
    year: int = 2023,
    rsd: float = 0.05,
    max_vertices: int = 0,
    iterations: int = 10,
    repetitions: int = 3,
    file_partitions: int = 16,
) -> None:
    """Run one stretch experiment on pinned Silver inputs and retain reproducible evidence."""
    if not (max_vertices == 0 or 1 <= max_vertices <= 100000) or not 1 <= iterations <= 30:
        raise ValueError(
            "Use 0 (full citation graph) or 1–100,000 PageRank vertices and 1–30 iterations"
        )
    if not 1000 <= year <= 9999 or not 0.01 <= rsd <= 0.2 or repetitions < 1:
        raise ValueError(
            "Use a valid year, relative standard deviation in [0.01, 0.2], and repetitions"
        )
    if not 2 <= file_partitions <= 200:
        raise ValueError("Use 2–200 write partitions for the Bloom filter table")
    catalog = identifier(settings.iceberg_catalog_name)
    output_name = identifier(f"{suite.replace('-', '_')}_{run_id.replace('-', '_')}")
    table = f"{catalog}.stretch.{output_name}"
    evidence = Artifacts(settings, run_id)
    evidence.start()
    evidence.write_json("subset.json", subset.model_dump(mode="json"))
    started = perf_counter()
    config = (
        {"spark.cleaner.referenceTracking.cleanCheckpoints": "true"} if suite == "pagerank" else {}
    )
    with measured_session(settings, run_id, evidence, config) as spark:
        prefix = f"{catalog}.{identifier(silver_namespace)}"
        snapshots = pin_tables(spark, prefix, _INPUTS[suite], subset.dataset_id)
        inputs = read_pinned(spark, prefix, snapshots)
        evidence.write_json(
            "metadata.json",
            {
                "suite": suite,
                "dataset_id": subset.dataset_id,
                "compressed_bytes": subset.total_bytes,
                "silver_namespace": silver_namespace,
                "snapshot_ids": snapshots,
                "year": year,
                "rsd": rsd,
                "max_vertices": max_vertices,
                "iterations": iterations,
                "repetitions": repetitions,
                "file_partitions": file_partitions,
            },
        )
        result: dict[str, Any]
        if suite in _RANKERS:
            if suite == "pagerank":
                spark.sparkContext.setCheckpointDir(
                    _checkpoint_directory(settings.evidence_uri, run_id)
                )
            with _RANKERS[suite](inputs["work_citations"], max_vertices, iterations, evidence) as (
                ranks,
                statistics,
            ):
                spark.sparkContext.setJobGroup("pagerank-output", "Write bounded citation PageRank")
                output = _create_output(ranks, table, subset.dataset_id, evidence)
                result = {**statistics, "table": table, "snapshot_id": output[output_name]}
        elif suite == "approximate":
            result = _approximate(inputs, year, rsd, repetitions, evidence)
        elif suite == "partition-evolution":
            result = partition_evolution(inputs["works"], table, subset.dataset_id, year, evidence)
        else:
            spark.sparkContext.setJobGroup(
                "bloom-layout", "Write Parquet with work-ID Bloom filters"
            )
            works = inputs["works"].select("work_id", "publication_year")
            probe = works.agg(
                sf.min_by("work_id", sf.struct(sf.xxhash64("work_id"), "work_id"))
            ).first()
            if probe is None or probe[0] is None:
                raise ValueError("Bloom filter scan requires a non-empty Silver works table")
            output = _create_output(
                works.repartition(file_partitions, sf.xxhash64("work_id")),
                table,
                subset.dataset_id,
                evidence,
                {
                    "write.format.default": "parquet",
                    "write.distribution-mode": "none",
                    "write.parquet.bloom-filter-enabled.column.work_id": "true",
                    "write.metadata.metrics.column.work_id": "none",
                },
            )
            files = spark.table(f"{table}.files").where(sf.col("content") == 0)
            layout = files.agg(
                sf.count("*").alias("files"), sf.sum("file_size_in_bytes").alias("bytes")
            ).first()
            assert layout is not None
            result = {
                "table": table,
                "snapshot_id": output[output_name],
                "layout": layout.asDict(),
                "probe_work_id": probe[0],
            }
    if suite == "data-skipping":
        result.update(
            _bloom_probe(
                settings,
                table,
                result["snapshot_id"],
                result["probe_work_id"],
                repetitions,
                evidence,
            )
        )
    evidence.write_json(
        "result.json", {**result, "total_runtime_seconds": perf_counter() - started}
    )
