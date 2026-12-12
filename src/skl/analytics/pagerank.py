"""Compute fixed-iteration PageRank on the directed Silver citation graph.

``max_vertices == 0`` ranks the full in-cohort citation graph: every work that cites or is cited
inside the cohort, with every citation edge. A positive ``max_vertices`` ranks the subgraph
induced by that many most-cited works instead.
"""

from collections.abc import Iterator
from contextlib import contextmanager
from importlib.metadata import version
from math import isclose

from pyspark.sql import DataFrame
from pyspark.sql import functions as sf

from skl.utils.artifacts import Artifacts


def _bounded_vertices(citations: DataFrame, max_vertices: int) -> DataFrame:
    if max_vertices == 0:
        return (
            citations.select(sf.col("citing_work_id").alias("work_id"))
            .union(citations.select(sf.col("cited_work_id").alias("work_id")))
            .distinct()
        )
    return (
        citations.groupBy(sf.col("cited_work_id").alias("work_id"))
        .count()
        .orderBy(sf.desc("count"), "work_id")
        .limit(max_vertices)
        .select("work_id")
    )


def _induced_edges(citations: DataFrame, vertices: DataFrame, full_graph: bool) -> DataFrame:
    edges = citations.select(
        sf.col("citing_work_id").alias("source_id"), sf.col("cited_work_id").alias("work_id")
    )
    if full_graph:
        # Every endpoint is a vertex by construction, so the semi-joins would be redundant.
        return edges
    return edges.join(
        vertices.withColumnRenamed("work_id", "source_id"), "source_id", "left_semi"
    ).join(vertices, "work_id", "left_semi")


def _graph_scope(max_vertices: int) -> str:
    return "full" if max_vertices == 0 else f"top_{max_vertices}_cited"


@contextmanager
def citation_pagerank(
    citations: DataFrame,
    max_vertices: int,
    iterations: int,
    evidence: Artifacts,
) -> Iterator[tuple[DataFrame, dict[str, int | float | str]]]:
    """Rank a deterministic citation graph, retaining sinks and redistributing their rank."""
    vertices = _bounded_vertices(citations, max_vertices).persist()
    edges = _induced_edges(citations, vertices, max_vertices == 0)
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
                "graph": _graph_scope(max_vertices),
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


@contextmanager
def graphframes_pagerank(
    citations: DataFrame,
    max_vertices: int,
    iterations: int,
    evidence: Artifacts,
) -> Iterator[tuple[DataFrame, dict[str, int | float | str]]]:
    """Rank the same citation graph with GraphFrames' fixed-iteration PageRank."""
    from graphframes import GraphFrame

    context = citations.sparkSession.sparkContext
    context.setJobGroup("graphframes-graph", "Construct the GraphFrames citation graph")
    vertices = _bounded_vertices(citations, max_vertices).persist()
    edges = _induced_edges(citations, vertices, max_vertices == 0).persist()
    ranked = None
    scores = None
    try:
        evidence.plan("citation-graph.plan.txt", edges)
        size = vertices.count()
        if not size:
            raise ValueError("PageRank requires at least one citation in the Silver cohort")
        edge_count = edges.count()
        graph = GraphFrame(
            vertices.select(sf.col("work_id").alias("id")),
            edges.select(sf.col("source_id").alias("src"), sf.col("work_id").alias("dst")),
        )
        context.setJobGroup("graphframes-pagerank", "Run GraphFrames citation PageRank")
        ranked = graph.pageRank(resetProbability=0.15, maxIter=iterations)
        scores = ranked.vertices.select("id", "pagerank").persist()
        score_stats = scores.agg(
            sf.count("pagerank"), sf.sum("pagerank"), sf.min("pagerank")
        ).first()
        assert score_stats is not None
        count, raw_sum, minimum = score_stats
        if count != size or raw_sum is None or minimum is None or minimum < 0 or not raw_sum > 0:
            raise RuntimeError("GraphFrames PageRank did not score the original vertex set")
        ranks = scores.join(graph.outDegrees, "id", "left").select(
            sf.col("id").alias("work_id"),
            sf.coalesce("outDegree", sf.lit(0)).cast("long").alias("out_degree"),
            (sf.col("pagerank") / raw_sum).alias("pagerank"),
        )
        normalized = ranks.agg(sf.sum("pagerank")).first()
        assert normalized is not None
        if not isclose(normalized[0], 1.0, abs_tol=1e-8):
            raise RuntimeError("Normalized GraphFrames PageRank mass did not sum to one")
        yield (
            ranks,
            {
                "graph": _graph_scope(max_vertices),
                "vertices": size,
                "edges": edge_count,
                "iterations": iterations,
                "damping": 0.85,
                "graphframes_version": version("graphframes-py"),
                "raw_rank_sum": raw_sum,
                "rank_sum": normalized[0],
            },
        )
    finally:
        if scores is not None:
            scores.unpersist()
        if ranked is not None:
            ranked.unpersist()
        edges.unpersist()
        vertices.unpersist()
