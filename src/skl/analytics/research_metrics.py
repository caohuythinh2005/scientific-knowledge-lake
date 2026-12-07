"""Distributed publication, collaboration, and citation analyses for the Gold layer."""

from collections.abc import Iterator

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as sf
from pyspark.sql.window import Window

INSTITUTIONAL_INPUTS = ("works", "work_authorships", "institutions")


def work_institutions(inputs: dict[str, DataFrame]) -> DataFrame:
    """Return one row per work and distinct identified institution."""
    return (
        inputs["work_authorships"]
        .select("work_id", "institution_id")
        .where(sf.col("institution_id").isNotNull())
        .distinct()
    )


def institution_join(
    works: DataFrame,
    links: DataFrame,
    institutions: DataFrame,
) -> DataFrame:
    """Join work, authorship, and institution records for attribution."""
    return links.join(works, "work_id").join(institutions, "institution_id")


def _pairs(frame: DataFrame, group: str) -> DataFrame:
    a, b = frame.alias("a"), frame.alias("b")
    return (
        a.join(
            b,
            (sf.col("a.work_id") == sf.col("b.work_id"))
            & (sf.col(f"a.{group}") < sf.col(f"b.{group}")),
        )
        .select(
            sf.col("a.publication_year"),
            sf.col(f"a.{group}").alias(f"{group}_a"),
            sf.col(f"b.{group}").alias(f"{group}_b"),
        )
        .groupBy("publication_year", f"{group}_a", f"{group}_b")
        .agg(
            sf.count("*").alias("collaboration_count"),
        )
    )


def citation_band(value: Column) -> Column:
    """Return a stable ordered citation-count bucket number."""
    return (
        sf.when(value.isNull() | (value < 0), -1)
        .when(value == 0, 0)
        .when(value < 10, 1)
        .when(value < 50, 2)
        .when(value < 100, 3)
        .otherwise(4)
    )


def compute_metrics(inputs: dict[str, DataFrame]) -> Iterator[tuple[str, DataFrame]]:
    """Build Gold marts and graph edges from immutable Silver snapshots."""
    works = inputs["works"].where(sf.col("publication_year").isNotNull())
    by_topic = (
        works.select("work_id", "publication_year", "cited_by_count")
        .join(inputs["work_topics"].where(sf.col("is_primary")), "work_id")
        .join(inputs["topics"].select("topic_id", "display_name", "domain"), "topic_id")
        .groupBy("publication_year", "topic_id", "display_name", "domain")
        .agg(
            sf.count("*").alias("publication_count"),
            sf.sum("cited_by_count").alias("citation_count"),
        )
    )
    yield "publications_by_topic", by_topic
    prior = Window.partitionBy("topic_id").orderBy("publication_year")
    yield (
        "topic_growth",
        (
            by_topic.withColumn("previous_count", sf.lag("publication_count").over(prior))
            .withColumn("previous_year", sf.lag("publication_year").over(prior))
            .withColumn(
                "growth_rate",
                sf.when(
                    sf.col("previous_year") == sf.col("publication_year") - 1,
                    sf.col("publication_count") / sf.col("previous_count") - 1,
                ),
            )
            .withColumn(
                "is_emerging",
                sf.coalesce(
                    (sf.col("growth_rate") >= 0.25) & (sf.col("previous_count") >= 20),
                    sf.lit(False),
                ),
            )
        ),
    )
    yield (
        "citation_distribution",
        (
            works.withColumn("citation_band", citation_band(sf.col("cited_by_count")))
            .groupBy("publication_year", "citation_band")
            .agg(sf.count("*").alias("publication_count"))
        ),
    )
    institutions = institution_join(
        works.select("work_id", "publication_year", "cited_by_count"),
        work_institutions(inputs),
        inputs["institutions"].select("institution_id", "country_code", "display_name"),
    ).persist()
    countries = (
        institutions.where(sf.col("country_code").isNotNull())
        .select(
            "work_id",
            "publication_year",
            "country_code",
            "cited_by_count",
        )
        .distinct()
    )
    try:
        yield (
            "institution_output",
            institutions.groupBy(
                "publication_year",
                "institution_id",
                "country_code",
                "display_name",
            ).agg(
                sf.count("*").alias("publication_count"),
                sf.sum("cited_by_count").alias("citation_count"),
            ),
        )
        yield (
            "country_output",
            countries.groupBy("publication_year", "country_code").agg(
                sf.count("*").alias("publication_count"),
                sf.sum("cited_by_count").alias("citation_count"),
            ),
        )
        yield "institution_collaboration", _pairs(institutions, "institution_id")
        yield "country_collaboration", _pairs(countries, "country_code")
    finally:
        institutions.unpersist()

    yield (
        "source_oa_trends",
        (
            works.select("publication_year", "primary_source_id", "oa_status", "is_oa")
            .join(
                inputs["sources"].select(
                    sf.col("source_id").alias("primary_source_id"),
                    "display_name",
                    "issn_l",
                ),
                "primary_source_id",
                "left",
            )
            .groupBy("publication_year", "primary_source_id", "display_name", "issn_l", "oa_status")
            .agg(
                sf.count("*").alias("publication_count"),
                sf.count("is_oa").alias("known_oa_count"),
                sf.count(sf.when(sf.col("is_oa"), 1)).alias("oa_count"),
            )
        ),
    )
    citing = works.select(
        sf.col("work_id").alias("citing_work_id"),
        sf.col("primary_topic_id").alias("citing_topic_id"),
    )
    cited = inputs["works"].select(
        sf.col("work_id").alias("cited_work_id"),
        sf.col("primary_topic_id").alias("cited_topic_id"),
    )
    yield (
        "topic_citation_edges",
        (
            inputs["work_citations"]
            .join(citing, "citing_work_id")
            .join(cited, "cited_work_id")
            .where(sf.col("citing_topic_id").isNotNull() & sf.col("cited_topic_id").isNotNull())
            .groupBy("citing_year", "citing_topic_id", "cited_topic_id")
            .agg(sf.count("*").alias("edge_count"))
        ),
    )
    yield (
        "citation_network",
        inputs["work_citations"]
        .groupBy("cited_work_id")
        .agg(
            sf.count("*").alias("incoming_cohort_citations"),
        )
        .join(
            cited,
            "cited_work_id",
        ),
    )
