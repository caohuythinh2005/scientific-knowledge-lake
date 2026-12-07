"""Normalize OpenAlex JSONL and resolve in-cohort relationships in Spark."""

from collections.abc import Iterator

from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as sf

from skl.etl.schemas import SCHEMAS
from skl.ingestion.openalex_downloader import ENTITIES, LockedSubset

SILVER_TABLES = (*ENTITIES, "work_authorships", "work_topics", "work_citations")

_DIMENSIONS = {
    "authors": ("author", ("display_name", "orcid", "works_count", "cited_by_count")),
    "institutions": ("institution", ("display_name", "country_code", "type", "ror")),
    "topics": ("topic", ("display_name", "subfield", "field", "domain")),
    "sources": ("source", ("display_name", "issn_l", "is_oa", "type")),
}


def openalex_id(value: Column, entity: str) -> Column:
    """Normalize an OpenAlex URL or short identifier, mapping invalid values to null."""
    identifier = sf.regexp_extract(
        sf.trim(value),
        rf"^(?:https?://openalex[.]org/)?({entity}[0-9]+)$",
        1,
    )
    return sf.when(sf.length(identifier) > 0, identifier)


def read_bronze(spark: SparkSession, base: str, subset: LockedSubset) -> dict[str, DataFrame]:
    """Read only the exact file paths listed in the completion manifest."""
    return {
        entity: spark.read.schema(SCHEMAS[entity])
        .option("mode", "FAILFAST")
        .json(
            [f"{base.rstrip('/')}/{shard.key}" for shard in subset.shards if shard.entity == entity]
        )
        for entity in ENTITIES
    }


def _dimension(frame: DataFrame, name: str) -> DataFrame:
    singular, fields = _DIMENSIONS[name]
    paths = {
        field: f"{field}.display_name" if name == "topics" and field != "display_name" else field
        for field in fields
    }
    return frame.select(
        openalex_id(sf.col("id"), singular[0].upper()).alias(f"{singular}_id"),
        *(sf.col(path).alias(field) for field, path in paths.items()),
    ).where(sf.col(f"{singular}_id").isNotNull())


def _resolve_dimension(full: DataFrame, embedded: DataFrame, name: str) -> DataFrame:
    singular, fields = _DIMENSIONS[name]
    key = f"{singular}_id"
    profiles = _dimension(full, name).withColumn("has_full_profile", sf.lit(True))
    references = _dimension(embedded, name).withColumn("has_full_profile", sf.lit(False))
    # Treat full profiles and embedded references as separate candidates. The leading
    # boolean selects a full profile first, then struct ordering breaks ties reproducibly.
    return (
        profiles.unionByName(references)
        .groupBy(key)
        .agg(sf.max(sf.struct("has_full_profile", *fields)).alias("entity"))
        .select(key, "entity.*")
    )


def normalize(raw: dict[str, DataFrame]) -> Iterator[tuple[str, DataFrame]]:
    """Generate entity and bridge frames, releasing cached projections after writes."""
    work = (
        raw["works"]
        .withColumn("work_id", openalex_id(sf.col("id"), "W"))
        .where(sf.col("work_id").isNotNull())
        .drop("id")
    )
    # Each snapshot entity ID should occur only once. Selecting the largest serialized
    # projected record makes conflict resolution deterministic even for mixed input.
    work_fields = [name for name in work.columns if name != "work_id"]
    work = (
        work.groupBy("work_id")
        .agg(sf.max(sf.struct(*work_fields)).alias("record"))
        .select("work_id", "record.*")
        .persist(StorageLevel.DISK_ONLY)
    )
    affiliations = (
        work.select("work_id", sf.explode("authorships").alias("authorship"))
        .select(
            "work_id",
            "authorship.author",
            "authorship.author_position",
            "authorship.is_corresponding",
            sf.explode_outer("authorship.institutions").alias("institution"),
        )
        .persist(StorageLevel.DISK_ONLY)
    )
    topics = work.select(
        "work_id",
        openalex_id(sf.col("primary_topic.id"), "T").alias("primary_topic_id"),
        sf.explode(
            sf.concat(
                sf.coalesce(sf.col("topics"), sf.array()),
                sf.array(sf.col("primary_topic")),
            )
        ).alias("topic"),
    ).persist(StorageLevel.DISK_ONLY)
    try:
        yield (
            "works",
            work.select(
                "work_id",
                "doi",
                "display_name",
                "type",
                "publication_year",
                "cited_by_count",
                "open_access.is_oa",
                "open_access.oa_status",
                openalex_id(sf.col("primary_location.source.id"), "S").alias("primary_source_id"),
                openalex_id(sf.col("primary_topic.id"), "T").alias("primary_topic_id"),
            ),
        )
        embedded = {
            "authors": affiliations.select("author.*"),
            "institutions": affiliations.select("institution.*"),
            "topics": topics.select("topic.*"),
            "sources": work.select("primary_location.source.*"),
        }
        for entity, frame in embedded.items():
            yield entity, _resolve_dimension(raw[entity], frame, entity)

        yield (
            "work_authorships",
            affiliations.select(
                "work_id",
                openalex_id(sf.col("author.id"), "A").alias("author_id"),
                openalex_id(sf.col("institution.id"), "I").alias("institution_id"),
                "author_position",
                "is_corresponding",
            )
            .where(sf.col("author_id").isNotNull())
            .distinct(),
        )
        yield (
            "work_topics",
            topics.select(
                "work_id",
                openalex_id(sf.col("topic.id"), "T").alias("topic_id"),
                "topic.score",
                "primary_topic_id",
            )
            .where(sf.col("topic_id").isNotNull())
            .groupBy("work_id", "topic_id", "primary_topic_id")
            .agg(sf.max("score").alias("score"))
            .select(
                "work_id",
                "topic_id",
                "score",
                sf.col("topic_id").eqNullSafe(sf.col("primary_topic_id")).alias("is_primary"),
            ),
        )
        yield (
            "work_citations",
            work.select(
                sf.col("work_id").alias("citing_work_id"),
                sf.col("publication_year").alias("citing_year"),
                sf.explode("referenced_works").alias("reference"),
            )
            .select(
                "citing_work_id",
                openalex_id(sf.col("reference"), "W").alias("cited_work_id"),
                "citing_year",
            )
            .join(
                work.select(sf.col("work_id").alias("cited_work_id")),
                "cited_work_id",
                "left_semi",
            )
            .where(sf.col("citing_work_id") != sf.col("cited_work_id"))
            .distinct(),
        )
    finally:
        topics.unpersist()
        affiliations.unpersist()
        work.unpersist()
