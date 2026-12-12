"""Exercise real Spark and Iceberg with deterministic synthetic OpenAlex records."""

import json
import os
from pathlib import Path

import pytest

from skl.benchmarks.workloads import run_benchmark
from skl.config import Settings
from skl.ingestion.fixture import generate_fixture
from skl.jobs.pipeline import run_gold, run_silver
from skl.utils.spark_session import build_spark_session

pytestmark = pytest.mark.skipif(
    not os.environ.get("SKL_SPARK_INTEGRATION"),
    reason="Run make smoke to enable the Spark and Iceberg integration test",
)


def test_silver_gold_and_join_variants(tmp_path: Path) -> None:
    """Verify Iceberg references, graph results, benchmark checksums, and plan capture."""
    settings = Settings(
        spark_master="local[2]",
        iceberg_catalog_name="skl_catalog",
        iceberg_catalog_type="hadoop",
        iceberg_warehouse=(tmp_path / "warehouse").as_uri(),
        evidence_uri=str(tmp_path / "evidence"),
    )
    bronze = tmp_path / "bronze"
    subset = generate_fixture(bronze)
    ddl = Path("sql/ddl")
    run_silver(settings, subset, "silver-fixture", "silver", ddl, bronze)
    run_gold(settings, subset, "gold-fixture", "silver", "gold", ddl)

    spark = build_spark_session(settings=settings)
    try:
        counts = {
            "silver.works": 5,
            "silver.authors": 2,
            "silver.institutions": 2,
            "silver.topics": 2,
            "silver.sources": 1,
            "silver.work_authorships": 7,
            "silver.work_topics": 5,
            "silver.work_citations": 6,
            "gold.country_collaboration": 2,
            "gold.institution_collaboration": 2,
            "gold.citation_network": 4,
        }
        for table, expected in counts.items():
            assert spark.table(f"skl_catalog.{table}").count() == expected
        author = spark.table("skl_catalog.silver.authors").where("author_id = 'A2'").first()
        assert author is not None and author.has_full_profile is False
        graph = (
            spark.table("skl_catalog.gold.citation_network").where("cited_work_id = 'W1'").first()
        )
        assert graph is not None and graph.incoming_cohort_citations == 2
        assert spark.table("skl_catalog.gold.source_oa_trends").where("oa_count > 0").count() == 2
    finally:
        spark.stop()

    tests = (
        ("join_strategy", "sort_merge"),
        ("join_strategy", "broadcast"),
        ("join_strategy", "repartition"),
        ("skew_mitigation", "aqe"),
        ("skew_mitigation", "salted"),
        ("partitioning", "year_bucket"),
    )
    checksums = set()
    for suite, variant in tests:
        run_id = variant.replace("_", "-")
        run_benchmark(settings, subset, run_id, suite, variant, "silver", 4, 2023)
        directory = tmp_path / "evidence" / run_id
        result = json.loads((directory / "result.json").read_text())
        plan = (directory / "final.plan.txt").read_text()
        if suite != "partitioning":
            assert result["joined_rows"] == 7
            checksums.add(result["checksum"])
        else:
            assert result["joined_rows"] == 3
            layout = json.loads((directory / "layout_files.json").read_text())
            assert 0 < layout["file_pruning_fraction"] < 1
        if variant == "broadcast":
            assert "BroadcastHashJoin" in plan
        elif variant == "sort_merge":
            assert "SortMergeJoin" in plan
    assert len(checksums) == 1

    peers = []
    for variant in ("sort_merge", "aqe", "salted"):
        run_id = f"peers-{variant.replace('_', '-')}"
        run_benchmark(
            settings,
            subset,
            run_id,
            "skew_peers",
            variant,
            "silver",
            4,
            2023,
            warmup_runs=1,
            peer_sample=1,
        )
        peers.append(json.loads((tmp_path / "evidence" / run_id / "result.json").read_text()))
        assert peers[-1]["cold_runtime_seconds"] > 0
        stages = json.loads((tmp_path / "evidence" / run_id / "metrics.json").read_text())["stages"]
        warmup, timed = (
            sum(stage["input_rows"] for stage in stages if name in stage["groups"])
            for name in ("warmup", "benchmark")
        )
        assert warmup == timed > 0
    assert {run["joined_rows"] for run in peers} == {25}  # 4 x 4 + 3 x 3
    assert len({run["checksum"] for run in peers}) == 1
