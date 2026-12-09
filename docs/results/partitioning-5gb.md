# Partitioning experiment on the 5 GB cohort

Cohort `openalex-2026-10-14-9f8e156f9d113d7771c5d717` (4.21 GB compressed; 2,427,514 works).
Cluster: GKE `skl-gke`, 3 x n2-standard-4 (12 vCPU, 48 GiB), Spark with 2 executors x 1 core / 2 GiB,
200 shuffle partitions, filter year 2023 (74,150 works). One warm-up pair, then 3 measured pairs with
the variants alternated. Run prefix `part-12091958`. Harness: `experiments/partitioning/run.sh`.

All six measured runs produced the same output checksum (`14601690444341557249`) and 85,764 joined
rows, so the layouts are equivalent in result.

| Metric (median of 3) | `year` | `year_bucket` (year + 32 work-ID buckets) |
| --- | ---: | ---: |
| Spark join wall time (s) | 37.81 (range 36.95-38.26) | 37.55 (range 36.27-37.55) |
| Trino year-filtered query (s) | 0.193 | 0.324 |
| Data files in the table | 346 | 6,603 |
| Files smaller than 32 MiB | 346 (100%) | 6,603 (100%) |
| Table data size (MB) | 135.8 | 177.3 |
| Files read for the filtered year | 1 | 32 |
| Bytes read for the filtered year (MB) | 4.59 | 5.25 |
| File pruning fraction | 0.997 | 0.995 |
| Shuffle read = write (MB) | 96.8 | 97.1 |
| Executor CPU utilization | 0.371 | 0.377 |

## Interpretation
- Both layouts prune almost every file for a year filter (99.7% vs 99.5%).
- Bucketing by `work_id` multiplied the file count by 19 and the table size by 1.3, with no gain in Spark
  join time (37.8 s vs 37.5 s, inside the run-to-run range) and identical shuffle volume.
- Trino was about 1.7x slower on the bucketed layout (0.32 s vs 0.19 s). The consistent explanation is
  the cost of opening 32 small files instead of 1, but this experiment did not isolate that cause.
- Every file in both layouts is below the 32 MiB target, so the year layout is also fragmented
  (346 year partitions; works span years 1400-2043). Compaction is the next thing to test.
- Limits: one cohort size, one filter year, 3 repetitions, 2 executors. Do not generalize to the
  20-40 GB cohorts without repeating there.
