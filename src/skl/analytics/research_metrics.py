"""Shared institutional join inputs for the Spark benchmarks."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as sf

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
