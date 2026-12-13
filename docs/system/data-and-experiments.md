# Data Model, Locked Cohorts & Experiments Contract

> **Living Doc:** Update this file whenever Iceberg DDL, OpenAlex subset recipes, Gold marts, benchmark suites/variants, or evidence schemas change.

---

## 1. OpenAlex Subset Recipes (`configs/`)

All recipes enforce deterministic SHA-256 key ranking per entity (fixed seed) so smaller cohorts remain strictly nested inside larger cohorts from the same OpenAlex release.

| Recipe / Lock File | Nominal Target | Entity Allocation | Notes |
| :--- | :--- | :--- | :--- |
| `configs/subset_manifest.json` | 40 GB (bounds: 20–60 GB) | Works 85%, Authors 12%, Institutions 1%, Topics 1%, Sources 1% | Main capstone specification recipe |
| `configs/subset.lock.json` | **39.18 GB** compressed | 95 Works, 35 Authors, 83 Institutions, 6 Topics, 136 Sources (355 shards) | Checked-in locked manifest (release `2026-10-14`) |
| `configs/scale/05gb.json` | ~5 GB | Same 5-entity split | Small scale-out & rapid cohort iteration |
| `configs/scale/20gb.json` | ~20 GB | Same 5-entity split | Medium scale-out cohort |
| Synthetic (`publish-fixture`) | 5 works or 16,000 works (`--seed 42`) | All 5 entities + citations/authorships | Functional verification (`verify_cluster.sh`, `make lab`) |

---

## 2. Silver Iceberg Tables (`sql/ddl/01_silver.sql`)

Catalog: `skl_catalog.<silver_namespace>` (default namespace: `silver`; use separate namespaces like `silver_05gb`, `silver_20gb` per scale cohort).

| Table | Partitioning / Bucketing | Grain & Key Columns |
| :--- | :--- | :--- |
| `works` | `PARTITIONED BY (publication_year)` | 1 row/work (`work_id`, `doi`, `display_name`, `type`, `publication_year`, `cited_by_count`, `is_oa`, `oa_status`, `primary_source_id`, `primary_topic_id`) |
| `authors` | Unpartitioned | 1 row/author (`author_id`, `display_name`, `orcid`, `works_count`, `cited_by_count`, `has_full_profile`) |
| `institutions` | Unpartitioned | 1 row/institution (`institution_id`, `display_name`, `country_code`, `type`, `ror`, `has_full_profile`) |
| `topics` | Unpartitioned | 1 row/topic (`topic_id`, `display_name`, `subfield`, `field`, `domain`, `has_full_profile`) |
| `sources` | Unpartitioned | 1 row/source (`source_id`, `display_name`, `issn_l`, `is_oa`, `type`, `has_full_profile`) |
| `work_authorships` | `PARTITIONED BY (bucket(32, work_id))` | Work–Author–Institution bridge (`work_id`, `author_id`, `institution_id`, `author_position`, `is_corresponding`) |
| `work_topics` | `PARTITIONED BY (bucket(32, work_id))` | Work–Topic bridge (`work_id`, `topic_id`, `score`, `is_primary`) |
| `work_citations` | `PARTITIONED BY (citing_year)` | Directed, deduplicated in-cohort edges without self-loops (`citing_work_id`, `cited_work_id`, `citing_year`) |

---

## 3. Gold Iceberg Marts (`sql/ddl/02_gold.sql`)

Catalog: `skl_catalog.<gold_namespace>` (default namespace: `gold`; served in Trino as `iceberg.gold.*`).

| Table | Partitioning | Analytical Meaning |
| :--- | :--- | :--- |
| `publications_by_topic` | `publication_year` | Annual work & citation counts per primary topic |
| `topic_growth` | `publication_year` | Year-over-year growth rate (`is_emerging`: ≥20 prior-year works and ≥25% growth) |
| `citation_distribution` | Unpartitioned | Works per publication year across ordered citation bands (unknown, 0, 1–9, 10–49, 50–99, 100+) |
| `institution_output` | `publication_year` | Whole-counted works & citations per distinct `(work, institution)` |
| `country_output` | Unpartitioned | Whole-counted works & citations per distinct `(work, country_code)` |
| `institution_collaboration` | `publication_year` | Unordered co-authored institution pairs `(institution_id_a, institution_id_b)` |
| `country_collaboration` | Unpartitioned | Unordered cross-country co-authorship pairs |
| `source_oa_trends` | `publication_year` | Publication totals, known OA status counts, and OA counts per primary source |
| `topic_citation_edges` | `citing_year` | Directed `(citing_topic_id → cited_topic_id)` citation graph edges |
| `citation_network` | Unpartitioned | Per-work in-cohort incoming citation degree (`incoming_cohort_citations`, `cited_topic_id`) |

Interactive Trino queries backing Superset charts live in `sql/queries/01_*.sql` through `04_*.sql`.

---

## 4. Benchmark Suites & Variants (`src/skl/benchmarks/workloads.py`)

Representative multi-table distributed workload: 3-table join (`works` ⋈ `work_institutions` ⋈ `institutions`) aggregated by `(publication_year, country_code)` with deterministic `xxhash64` aggregate checksum verification across variants.

| Suite (`skl benchmark <suite>`) | Variants | Harness Script | What Is Measured |
| :--- | :--- | :--- | :--- |
| `join_strategy` | `sort_merge`, `broadcast`, `repartition` | `experiments/join_strategy/run.sh` | Catalyst operators, shuffle exchanges, wall time, shuffle read/write, execution memory, spill |
| `scale_out` | `sort_merge` (across 5 / 20 / 40 GB × 1 / 2 / 4 executors) | `experiments/scale_out/run.sh` | Throughput (rows/s & bytes/s), strong/weak speedup, parallel efficiency |
| `skew_mitigation` | `sort_merge`, `aqe`, `salted` (16 deterministic salt buckets by default; AQE thresholds and bucket count are options) | `experiments/skew_mitigation/run.sh` | Heavy-key profile of authors, institutions, topics, years, authors per work and citations per work (`skew_<key>.json`), task duration percentiles (p50/p95/p99/max), straggler ratio |
| `skew_peers` | `sort_merge`, `aqe`, `aqe_raw` (uncompressed shuffle), `salted`, `salted_hot` (salts only institutions with at least 1% of the links), `broadcast_hot` (broadcasts the peers of those institutions) | `WORKLOAD=peers experiments/skew_mitigation/run.sh` | Same metrics on a join with quadratic per-key cost, where one institution dominates |
| `partitioning` | `year`, `year_bucket` (year + 32 `work_id` buckets) | `experiments/partitioning/run.sh` | Partition pruning ratio, small files (<32 MiB), Spark shuffle, optional Trino latency (`--trino-repetitions`) |
| `citation_join` | `sort_merge`, `shuffle_hash`, `broadcast` (both `works` projections) | `experiments/citation_join/run.sh` | Large-to-large join: `work_citations` ⋈ `works` twice, citations counted per (citing topic, cited topic). Runtime, shuffle I/O and memory per strategy; a broadcast that outgrows memory is recorded as `status: failed` instead of failing the Job |
| `fault_tolerance` | `baseline`, `executor_loss` (requires `--baseline-id` & `SKL_EXECUTORS >= 2`) | `experiments/fault_tolerance/run.sh` | Mid-shuffle executor pod kill (`ExecutorFault`), detection/recovery time, retried stages/tasks, exact checksum equality |

---

## 5. Run Evidence Contract (`s3://openalex-lakehouse/evidence/<run_id>/`)

Every Silver, Gold, and Benchmark run writes immutable verification artifacts:
- `subset.json` — exact `LockedSubset` manifest & dataset ID.
- `metadata.json` — input/output namespaces and pinned Iceberg snapshot IDs.
- `spark.json` — effective Spark configuration, executor count, pod CPU/RAM limits.
- `*plan*.txt` — Spark Catalyst initial and executed `EXPLAIN FORMATTED` physical plans.
- `metrics.json` — stage DAG, attempt-level metrics, Iceberg SQL scan metrics, shuffle/spill bytes, executor removal telemetry.
- `result.json` — (benchmarks) wall time, joined rows, throughput, and aggregate output checksum.
- `raw_logs/` — (optional, when `SKL_KEEP_SPARK_EVENT_LOGS=true`) full Spark event logs for History Server playback.

Summarize completed runs locally with:
```bash
python experiments/summarize.py --output output/report <run_id_1> <run_id_2> ...
```
