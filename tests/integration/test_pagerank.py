"""Check dangling-rank redistribution on a small directed citation graph."""

import os
from pathlib import Path

import pytest
from pyspark.sql import functions as sf

from skl.analytics.pagerank import citation_pagerank
from skl.config import Settings
from skl.utils.artifacts import Artifacts
from skl.utils.spark_session import build_spark_session

pytestmark = pytest.mark.skipif(
    not os.environ.get("SKL_SPARK_INTEGRATION"),
    reason="Run make smoke to enable the Spark integration test",
)


def test_pagerank_distributes_sink_rank_and_preserves_total_mass(tmp_path: Path) -> None:
    settings = Settings(
        spark_master="local[2]",
        spark_iceberg_enabled=False,
        evidence_uri=str(tmp_path),
    )
    spark = build_spark_session(settings=settings)
    try:
        spark.sparkContext.setCheckpointDir((tmp_path / "checkpoints").as_uri())
        citations = spark.createDataFrame(
            [("A", "B"), ("B", "A"), ("B", "C")],
            ["citing_work_id", "cited_work_id"],
        )
        evidence = Artifacts(settings, "pagerank")
        evidence.start()
        with citation_pagerank(citations, 3, 1, evidence) as (ranks, stats):
            result = ranks.agg(
                *[
                    sf.max(sf.when(sf.col("work_id") == vertex, sf.col("pagerank"))).alias(vertex)
                    for vertex in "ABC"
                ]
            ).first()
            assert result is not None
            base = 0.15 / 3 + 0.85 / 9
            assert result["A"] == pytest.approx(base + 0.85 / 6)
            assert result["B"] == pytest.approx(base + 0.85 / 3)
            assert result["C"] == pytest.approx(base + 0.85 / 6)
            assert stats["rank_sum"] == pytest.approx(1)
    finally:
        spark.stop()


def test_full_graph_includes_works_that_only_cite(tmp_path: Path) -> None:
    """max_vertices=0 ranks every citing or cited work; a top-k bound drops never-cited works."""
    settings = Settings(
        spark_master="local[2]",
        spark_iceberg_enabled=False,
        evidence_uri=str(tmp_path),
    )
    spark = build_spark_session(settings=settings)
    try:
        spark.sparkContext.setCheckpointDir((tmp_path / "checkpoints").as_uri())
        citations = spark.createDataFrame(
            [("A", "B"), ("B", "A"), ("B", "C"), ("D", "A")],
            ["citing_work_id", "cited_work_id"],
        )
        evidence = Artifacts(settings, "pagerank-full")
        evidence.start()
        with citation_pagerank(citations, 0, 5, evidence) as (ranks, stats):
            assert stats["graph"] == "full"
            assert (stats["vertices"], stats["edges"]) == (4, 4)
            assert stats["rank_sum"] == pytest.approx(1)
            assert {row.work_id for row in ranks.collect()} == set("ABCD")
        with citation_pagerank(citations, 3, 5, evidence) as (ranks, stats):
            assert stats["graph"] == "top_3_cited"
            assert {row.work_id for row in ranks.collect()} == set("ABC")
            assert stats["edges"] == 3
    finally:
        spark.stop()
