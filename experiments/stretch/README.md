# OpenAlex stretch experiments

Each job pins the Silver inputs for a completed cohort. Use a fresh job and run ID for every
trial. Run these jobs after the baseline performance experiments if they share a cluster.

## Run on an OpenAlex cohort

Cohort names are the lock files in `configs/scale/` (`05gb`, `20gb`, `39gb`). The runner checks
through Trino that `silver_<cohort>` belongs to the cohort's dataset, submits one Spark Job per
suite in order, waits for each, and copies its `metadata.json` and `result.json` from the MinIO
evidence bucket to `results/openalex/<cohort>/<run>.json`. Silver is never written; each run
writes its own table in `iceberg.stretch`. Pass several cohorts, or `all`, to run them one after
another; the runner stops at the first failed cohort. `--fetch` takes exactly one cohort.

Each stretch requirement has its own GCP script, which runs one suite on one or more cohorts
(`all` = every cohort, smallest first):

| Requirement | Script | Suite |
| :--- | :--- | :--- |
| Bounded citation PageRank | `scripts/providers/gcp/run-pagerank.sh` | `pagerank` |
| GraphFrames/GraphX | `scripts/providers/gcp/run-graphframes.sh` | `graphframes-pagerank` |
| Approximate algorithms | `scripts/providers/gcp/run-approximate.sh` | `approximate` |
| Bloom filters/data skipping | `scripts/providers/gcp/run-bloom.sh` | `data-skipping` |
| Iceberg partition evolution | `scripts/providers/gcp/run-partition-evolution.sh` | `partition-evolution` |

Each accepts `--dry-run`, `--fetch` and its suite's options (`--help`). They call
`run-stretch.sh`, which can also run several suites in one call:

```bash
./scripts/providers/gcp/run-stretch.sh 39gb --dry-run          # check Silver, print the Jobs
./scripts/providers/gcp/run-stretch.sh 39gb                    # all five suites
./scripts/providers/gcp/update-spark.sh                        # once, after changing src/skl
./scripts/providers/gcp/run-stretch.sh all                     # every cohort, smallest first
./scripts/providers/gcp/run-stretch.sh 05gb --suite approximate --suite data-skipping
./scripts/providers/gcp/run-stretch.sh 20gb --fetch <existing-run>   # copy evidence only
python3 experiments/stretch/summarize.py                       # write results/openalex-summary.md
```

Options: `--suite` (repeatable; `pagerank`, `graphframes-pagerank`, `approximate`,
`data-skipping`, `partition-evolution` or `all`), `--max-vertices` (0 = full graph), `--iterations` (10),
`--repetitions` (3), `--year` (2023), `--file-partitions` (16) and `--timeout` (7200 s). The GCP
wrapper adds `--resume` (start the worker pool if it has no
nodes) and `--project`. Run the suites after the baseline benchmarks if they share the cluster.

On another Kubernetes provider, use the cluster-independent runner with a published image:

```bash
SKL_SPARK_IMAGE=registry.example.com/skl/spark:stretch-01 \
  ./scripts/kubernetes/run-stretch.sh 20gb
```

To submit a single Job by hand, for example on the 5 GB cohort:

```bash
python scripts/kubernetes/submit.py stretch-pr-01 stretch pagerank "$dataset" stretch-pr-01 \
  --silver-namespace silver_05gb --max-vertices 0 --iterations 10
```

## Bounded citation PageRank

"Bounded" means a fixed number of iterations (default 10, at most 30). By default
(`--max-vertices 0`) the graph is the full in-cohort citation graph: every work that cites or is
cited inside the cohort, with every Silver citation edge. Works without any in-cohort citation
are not vertices. The cohorts hold 0.18 M (05gb), 2.45 M (20gb) and 9.34 M (39gb) citation
edges. With `--max-vertices N`, the graph is instead induced by the N most-cited works (ties
broken by work ID); this subgraph is very sparse on these cohorts (10,000 vertices kept only 4,328
edges on 20gb), so use it only for quick checks. `result.json` records the scope as `graph`
(`full` or `top_N_cited`). Initialize rank uniformly, use damping 0.85, and redistribute dangling
rank each iteration. Scores describe the selected graph. Record the number of vertices and edges, probability
mass and final L1 change. Spark checkpoints cut the iterative query lineage and use the run's
evidence location for working storage. High rank identifies a work receiving weight from
other ranked works.

Each run writes its own table. For the example above use:

```sql
SELECT work_id, pagerank, out_degree
FROM iceberg.stretch.pagerank_stretch_pr_01
ORDER BY pagerank DESC, work_id
LIMIT 20;
```

## GraphFrames citation PageRank

The Spark image packages GraphFrames 0.11.0 for Spark 3 and Scala 2.12, including the Python
client and the matching GraphX backend. The `graphframes-pagerank` suite builds the same
graph as `pagerank` and calls GraphFrames' fixed-iteration PageRank with reset probability 0.15.
It records the raw score sum, normalizes stored scores to total 1, and writes a separate Iceberg
table. The manual implementation redistributes sink rank on each iteration. Compare rankings
with that difference in mind. Spark evidence captures the graph input and write plans, along
with stages generated by GraphFrames.

```sql
SELECT work_id, pagerank, out_degree
FROM iceberg.stretch.graphframes_pagerank_stretch_gf_01
ORDER BY pagerank DESC, work_id
LIMIT 20;
```

## Approximate distinct authors

Join authorships to works published in the selected year. Compare exact distinct counting with
Spark HyperLogLog++ on the same pinned inputs. Warm each variant once, alternate the measured
order, and record absolute and relative error. Relative standard deviation is an algorithm
parameter. The observed relative error can differ from it. Compare medians across repetitions
and use the Spark job groups in `metrics.json` to compare shuffle and spill.

## Parquet Bloom filter data skipping

Write the Silver work ID and publication year to a per-run Iceberg table with Parquet Bloom
filters on `work_id`. Hash-distribute the rows across a configurable number of write partitions.
Suppress Iceberg file-level statistics on `work_id` for this experiment to reduce interference
from manifest bounds. Pick one existing work deterministically and query its ID on the same
pinned output snapshot through Trino. The Trino session toggles
`iceberg.parquet_use_bloom_filter`, warms both modes, and alternates the measured order.
Check that both modes return the same row count and payload aggregate. Compare physical bytes
read and durations in `result.json` and the two Trino `EXPLAIN ANALYZE` plans. Parquet row-group
statistics and dictionary filtering can still affect reads, so report their resulting combined
behavior and whether enabling the Bloom filter made a measurable difference.

## Iceberg partition evolution

The suite splits work IDs deterministically by hash parity. It writes the first group into an
Iceberg table partitioned by publication year, then adds 32 work-ID buckets to the partition
spec on that same table. It appends the second group using the new spec. The run checks that
the original file inventory is preserved, two spec IDs are present, and a two-way multiset
comparison matches the pinned Silver input. Each group must contain at least one work.

Review the initial and evolved snapshot IDs, file counts and bytes by spec, and the formatted
year-filter plan. The inventory's filtered file counts are partition metadata statistics.
Use the Spark scan metrics for executed I/O. For the example job above, inspect the files in
Trino with:

```sql
SELECT spec_id, count(*) AS files, sum(record_count) AS rows
FROM iceberg.stretch."partition_evolution_stretch_evolve_01$files"
GROUP BY spec_id
ORDER BY spec_id;
```

## Evidence

Each run writes `subset.json`, `metadata.json`, `spark.json`, `metrics.json`, plans, and a
suite-specific `result.json`. The PageRank and Bloom filter jobs record their output table and
snapshot ID. Partition evolution records both data snapshots and inventories by spec ID.
The SQL scan metrics for the Bloom comparisons are in the Trino statistics and
plans. Spark metrics for that suite describe the table preparation.

The [local smoke summary](results/local-smoke.json), [plan excerpts](results/local-plan-excerpts.txt),
and [scan chart](results/local-bloom-scan.png) document a functional run on the 16,000-work
synthetic cohort. The [GraphFrames and partition evolution summary](results/local-tools-smoke.json)
records the input snapshots, ranks and per-spec file inventories from the same cohort. Use
cluster runs on the selected OpenAlex cohort for performance claims: their records are in
`results/openalex/` and the summary tables in [openalex-summary.md](results/openalex-summary.md).
