"""Explicit projections of OpenAlex JSON Lines records used by Silver ETL."""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)


def _strings(*columns: str) -> list[StructField]:
    return [StructField(column, StringType()) for column in columns]


_TAXONOMY = StructType(_strings("id", "display_name"))
AUTHOR = StructType(
    _strings("id", "display_name", "orcid")
    + [
        StructField("works_count", LongType()),
        StructField("cited_by_count", LongType()),
    ]
)
INSTITUTION = StructType(_strings("id", "display_name", "country_code", "type", "ror"))
TOPIC = StructType(
    _strings("id", "display_name")
    + [
        StructField("score", DoubleType()),
        StructField("subfield", _TAXONOMY),
        StructField("field", _TAXONOMY),
        StructField("domain", _TAXONOMY),
    ]
)
SOURCE = StructType(
    _strings("id", "display_name", "type", "issn_l")
    + [
        StructField("is_oa", BooleanType()),
    ]
)
_AUTHORSHIP = StructType(
    _strings("author_position")
    + [
        StructField("author", AUTHOR),
        StructField("institutions", ArrayType(INSTITUTION)),
        StructField("is_corresponding", BooleanType()),
    ]
)
WORK = StructType(
    _strings("id", "doi", "display_name", "type")
    + [
        StructField("publication_year", IntegerType()),
        StructField("cited_by_count", LongType()),
        StructField(
            "open_access",
            StructType(
                _strings("oa_status")
                + [
                    StructField("is_oa", BooleanType()),
                ]
            ),
        ),
        StructField("primary_location", StructType([StructField("source", SOURCE)])),
        StructField("primary_topic", TOPIC),
        StructField("authorships", ArrayType(_AUTHORSHIP)),
        StructField("topics", ArrayType(TOPIC)),
        StructField("referenced_works", ArrayType(StringType())),
    ]
)

SCHEMAS = {
    "works": WORK,
    "authors": AUTHOR,
    "institutions": INSTITUTION,
    "topics": TOPIC,
    "sources": SOURCE,
}
