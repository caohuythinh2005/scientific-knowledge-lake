"""Compute bounded PageRank on the directed Silver citation graph."""

from collections.abc import Iterator
from contextlib import contextmanager
from math import isclose

from pyspark.sql import DataFrame
from pyspark.sql import functions as sf

from skl.utils.artifacts import Artifacts


@contextmanager
def citation_pagerank(
    citations: DataFrame,
    max_vertices: int,
    iterations: int,
    evidence: Artifacts,
) -> Iterator[tuple[DataFrame, dict[str, int | float]]]:
    """Rank a deterministic induced graph, retaining sinks and redistributing their rank."""
    vertices = (
        citations.groupBy(sf.col("cited_work_id").alias("work_id"))
        .count()
        .orderBy(sf.desc("count"), "work_id")
        .limit(max_vertices)
        .select("work_id")
        .persist()
    )
    edges = (
        citations.select(
            sf.col("citing_work_id").alias("source_id"), sf.col("cited_work_id").alias("work_id")
        )
        .join(vertices.withColumnRenamed("work_id", "source_id"), "source_id", "left_semi")
        .join(vertices, "work_id", "left_semi")
    )
    graph = None
    ranks = None
    updated = None
    try:
        context = citations.sparkSession.sparkContext
        context.setJobGroup("pagerank-graph", "Select vertices and construct the citation graph")
        evidence.plan("citation-graph.plan.txt", edges)
        size = vertices.count()
        if not size:
            raise ValueError("PageRank requires at least one citation in the Silver cohort")
        edges = edges.checkpoint(eager=True).persist()
        edge_count = edges.count()
        degree = (
            edges.groupBy(sf.col("source_id").alias("work_id"))
            .count()
            .withColumnRenamed("count", "out_degree")
        )
        graph = (
            vertices.join(degree, "work_id", "left")
            .fillna(0, subset=["out_degree"])
            .checkpoint(eager=True)
            .persist()
        )
        ranks = graph.withColumn("pagerank", sf.lit(1 / size)).persist()
        damping = 0.85
        residual = 0.0
        rank_sum = 1.0
        for iteration in range(iterations):
            context.setJobGroup(f"pagerank-{iteration + 1}", "Update citation PageRank")
            sinks = ranks.where(sf.col("out_degree") == 0).agg(sf.sum("pagerank")).first()
            assert sinks is not None
            distributed_mass = (1 - damping + damping * (sinks[0] or 0.0)) / size
            contributions = (
                ranks.where(sf.col("out_degree") > 0)
                .select(
                    sf.col("work_id").alias("source_id"),
                    (sf.col("pagerank") / sf.col("out_degree")).alias("contribution"),
                )
                .join(edges, "source_id")
                .groupBy("work_id")
                .agg(sf.sum("contribution").alias("incoming"))
            )
            next_step = graph.join(contributions, "work_id", "left").select(
                "work_id",
                "out_degree",
                (distributed_mass + damping * sf.coalesce("incoming", sf.lit(0.0))).alias(
                    "pagerank"
                ),
            )
            if iteration == 0:
                evidence.plan("pagerank-step.plan.txt", next_step)
            # Truncate the iterative query plan before running the next step.
            updated = next_step.checkpoint(eager=True).persist()
            changes = (
                updated.join(
                    ranks.select("work_id", sf.col("pagerank").alias("previous_rank")), "work_id"
                )
                .agg(
                    sf.sum("pagerank"),
                    sf.sum(sf.abs(sf.col("pagerank") - sf.col("previous_rank"))),
                )
                .first()
            )
            assert changes is not None
            rank_sum, residual = changes[0], changes[1]
            ranks.unpersist()
            ranks = updated
            updated = None
        if not isclose(rank_sum, 1.0, abs_tol=1e-8):
            raise RuntimeError("PageRank probability mass did not sum to one")
        yield (
            ranks,
            {
                "vertices": size,
                "edges": edge_count,
                "iterations": iterations,
                "damping": damping,
                "rank_sum": rank_sum,
                "last_l1_change": residual,
            },
        )
    finally:
        if ranks is not None:
            ranks.unpersist()
        if updated is not None:
            updated.unpersist()
        if graph is not None:
            graph.unpersist()
        edges.unpersist()
        vertices.unpersist()
