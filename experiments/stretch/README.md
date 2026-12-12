# OpenAlex stretch experiments

Each job pins the Silver inputs for a completed cohort. Use a fresh job and run ID for every
trial. Run these jobs after the baseline performance experiments if they share a cluster.

Assuming `dataset` holds the Bronze dataset ID for `silver_05gb`, build and push the updated
Spark image, load `output/images.env`, then submit one job at a time.

```bash
python scripts/kubernetes/submit.py stretch-pr-01 stretch pagerank "$dataset" stretch-pr-01 \
  --silver-namespace silver_05gb --max-vertices 10000 --iterations 10

python scripts/kubernetes/submit.py stretch-hll-01 stretch approximate "$dataset" stretch-hll-01 \
  --silver-namespace silver_05gb --year 2023 --rsd 0.05 --repetitions 3

python scripts/kubernetes/submit.py stretch-bloom-01 stretch data-skipping "$dataset" stretch-bloom-01 \
  --silver-namespace silver_05gb --file-partitions 16 --repetitions 3
```

## Bounded citation PageRank

Rank the works with the most incoming citations in the selected cohort. Break ties by work ID,
keep the requested number of vertices, then retain citation edges with both endpoints in that
set. Initialize rank uniformly, use damping 0.85, and redistribute dangling rank each iteration.
Scores describe this induced subgraph. Record the number of vertices and edges, probability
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

## Evidence

Each run writes `subset.json`, `metadata.json`, `spark.json`, `metrics.json`, plans, and a
suite-specific `result.json`. The PageRank and Bloom filter jobs record their output table and
snapshot ID. The SQL scan metrics for the Bloom comparisons are in the Trino statistics and
plans. Spark metrics for that suite describe the table preparation.

The [local smoke summary](results/local-smoke.json), [plan excerpts](results/local-plan-excerpts.txt),
and [scan chart](results/local-bloom-scan.png) document a functional run on the 16,000-work
synthetic cohort. Use cluster runs on the selected OpenAlex cohort for performance claims.
