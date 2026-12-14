# Data Model and Subset Selection

## Deterministic Bronze cohorts

`configs/subset_manifest.json` allocates a 40 GB nominal target across Works (85%), Authors
(12%), Institutions, Topics, and Sources (1% each). `skl plan` reads each entity manifest,
ranks chunk keys by SHA-256 of the fixed seed and object key, and takes the ranked prefix within
each entity's byte allocation. Each entity contributes at least one shard. The first shard that
would exceed a budget ends that entity's selection, so smaller targets remain nested within
larger targets for the same release and seed. The locked total must satisfy the recipe's size
bounds. The release-scale recipe accepts 20–60 GB, and the two smaller recipes support scale
experiments.

A locked cohort records the release date, source bucket, recipe, each upstream manifest hash,
and the selected objects' keys, byte sizes, and ETags. The checked-in October 2026 lock contains
95 Works, 35 Authors, 83 Institutions, 6 Topics, and 136 Sources shards. This totals about 39.18
GB compressed. A shard's `updated_date` is its upstream change partition. A work's publication
year is a separate analytical attribute.

Ingestion streams a selected object under its pinned ETag, checks its byte length, and computes
SHA-256 while staging the compressed bytes. A conditional PUT archives the original bytes with
that checksum as object metadata. On retry, already-archived objects with the matching identity
are reused. The completion manifest identifies all files for Silver and the dataset prefix
isolates different cohort versions. Archive a complete cohort in Bronze before an upstream
release rolls forward. [OpenAlex snapshot sync behavior](https://help.openalex.org/access/sync/)

## Silver table contracts

| Table | Grain and constraints |
| --- | --- |
| `works` | One row per valid OpenAlex work ID. Holds title, type, publication year, global citation count, open-access fields, and nullable primary source and topic keys. Partitioned by publication year. |
| `authors` | One row per author ID from selected profiles or an embedded authorship. Includes ORCID, optional global totals, and `has_full_profile`. |
| `institutions` | One row per institution ID from selected profiles or embedded affiliations. Includes country, type, and ROR when available. |
| `topics` | One row per topic ID from selected profiles or embedded work topics. Includes the domain, field, and subfield labels. |
| `sources` | One row per source ID from selected profiles or a primary work location. Includes type, ISSN-L, and source-level OA status. |
| `work_authorships` | Work, author, and institution with byline and corresponding-author attributes. Scope includes authorships with an unidentified institution and a valid author ID. Bucketed by work ID. |
| `work_topics` | Work and topic with assignment score and primary flag. Bucketed by work ID. |
| `work_citations` | Directed, deduplicated reference from one selected work to another, excluding self-loops. Partitioned by citing year. |

ETL parses explicit structs and normalizes URLs and short IDs to typed OpenAlex identifiers.
Full profiles win when available. The embedded dimensions guarantee that resolved work, author,
institution, topic, and primary source keys survive independent shard selection. The dimension
tables can also contain unreferenced profiles from the selected entity shards. Citation edges
retain only valid endpoints in the cohort. Global `cited_by_count` and incoming citations within
the cohort are separate metrics. Publication analytics describe the selected shard cohort, so
differences in source coverage and updated-date distribution matter when interpreting trends.

```mermaid
erDiagram
    WORKS ||--o{ WORK_AUTHORSHIPS : has
    AUTHORS ||--o{ WORK_AUTHORSHIPS : writes
    INSTITUTIONS o|--o{ WORK_AUTHORSHIPS : affiliates
    WORKS ||--o{ WORK_TOPICS : classifies
    TOPICS ||--o{ WORK_TOPICS : labels
    SOURCES o|--o{ WORKS : publishes
    TOPICS o|--o{ WORKS : primary_topic
    WORKS ||--o{ WORK_CITATIONS : citing_work
    WORKS ||--o{ WORK_CITATIONS : cited_work
```

## Gold semantics

- Publication trends count each work once under its primary topic. Citation distribution includes
  all works with a known year and uses ordered bands for unknown, zero, 1–9, 10–49, 50–99,
  and 100 or more citations.
- Institution and country output use whole counting with one contribution per work and distinct
  institution or country. A work can contribute to several groups. Collaboration counts unordered
  pairs once per shared work. The institution self-join can generate up to
  `n × (n − 1) / 2` pairs for a work with `n` distinct institutions.
- Topic growth compares adjacent calendar years; a missing prior year leaves the rate null.
  Emerging topics require at least 20 works in the prior year and at least 25% growth.
- Source and OA trends report publication totals, known OA status counts, and OA counts. The
  dashboard computes the share over works with known OA status.
- Citation graph marts aggregate directed topic-to-topic edges and per-work incoming counts
  within the selected cohort.
