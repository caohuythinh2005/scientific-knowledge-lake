# Run the Experiments

Prepare Silver for every cohort first ([Run the OpenAlex pipeline](run-pipeline.md)). All
experiments read pinned Silver snapshots and never write Silver or Gold. The results are
summarized in [Results](../results/README.md) and in Chapter 5 of the report.

## Protocol

- Run equivalent trials sequentially under the same pod limits, shuffle partition count and
  worker topology, with no other Spark Job on the cluster.
- Each Job runs the query twice untimed (`WARMUP_RUNS=2`) and times the third execution, so JVM
  start-up and executor allocation are not measured.
- The runners rotate the variant order between rounds and collect three measured rounds
  (`REPS=3`); report medians and ranges.
- Accept a difference only between runs with the same input snapshots and the same output
  checksum. The checksum is an order-independent sum of `xxhash64` over the output rows.
- A runner resumes after a disconnect when rerun with the same `PREFIX` and settings: completed
  Jobs are kept, missing ones are submitted.

Common settings for the shared runner (`experiments/lib/trials.sh`): `SKL_SILVER_NAMESPACE`,
`SKL_EXECUTORS`, `SKL_SHUFFLE_PARTITIONS`, `REPS`, `WARMUP_RUNS`, `PREFIX`, `VARIANTS`,
`DRY_RUN=true` and `SUMMARIZE=true`.

## Before you start

The experiment runners submit Jobs with `scripts/kubernetes/submit.py` to the current kubectl
context (or `SKL_KUBECTL_CONTEXT`) and need the Spark image that contains the benchmark code.
`output/images.env` (from `make cloud-push`) can be older than the image published by
`update-spark.sh`, so export the newest one:

```bash
./scripts/providers/gcp/update-spark.sh            # only after changing src/skl or the Dockerfile
export SKL_SPARK_IMAGE=$(cat output/gcp/spark-<GCP_PROJECT_ID>.image)
d05=$(python3 src/skl/ingestion/cohorts.py 05gb | cut -f2)   # dataset IDs from the cohort locks
d20=$(python3 src/skl/ingestion/cohorts.py 20gb | cut -f2)
d39=$(python3 src/skl/ingestion/cohorts.py 39gb | cut -f2)
```

The GCP wrappers (`scripts/providers/gcp/run-*.sh`) select the context and the newest image
themselves. Add `DRY_RUN=true` to a runner, or `--dry-run` to a wrapper, to print the Jobs
without submitting them.

## Runners

The commands reproduce the configurations reported in Chapter 5 of the report: four executors
and 32 shuffle partitions unless stated, `REPS=3`, `WARMUP_RUNS=2`. The runner defaults
(2 executors, 200 partitions) are kept for backward compatibility, so set them explicitly.

| Experiment | Command (39 GB unless stated) |
| --- | --- |
| [Join strategy](../../experiments/join_strategy/README.md) | `SKL_EXECUTORS=4 SKL_SHUFFLE_PARTITIONS=32 SKL_SILVER_NAMESPACE=silver_39gb experiments/join_strategy/run.sh "$d39"` |
| [Citation join](../../experiments/citation_join/README.md) | `SKL_EXECUTORS=4 SKL_SHUFFLE_PARTITIONS=32 SKL_SILVER_NAMESPACE=silver_39gb experiments/citation_join/run.sh "$d39"` (the `broadcast` variant is expected to fail from 20 GB and is recorded as failed) |
| Skew profile and [skew mitigation](../../experiments/skew_mitigation/README.md) | `WORKLOAD=peers PEER_SAMPLE=2024 SKEW_THRESHOLD=200k SKEW_FACTOR=1.5 ADVISORY_SIZE=1m SKL_EXECUTORS=4 SKL_SHUFFLE_PARTITIONS=32 SKL_SILVER_NAMESPACE=silver_39gb experiments/skew_mitigation/run.sh "$d39"`; for 5 GB and 20 GB use `PEER_SAMPLE=64 ADVISORY_SIZE=128k` and `PEER_SAMPLE=1024 ADVISORY_SIZE=512k`. `VARIANTS="sort_merge aqe salted"` limits the run to the three main variants |
| Salting sensitivity (20 GB) | `for b in 4 8 16 32; do WORKLOAD=peers PEER_SAMPLE=1024 SALT_BUCKETS=$b VARIANTS="salted salted_hot" REPS=2 PREFIX=sens20b$b SKL_EXECUTORS=4 SKL_SHUFFLE_PARTITIONS=32 SKL_SILVER_NAMESPACE=silver_20gb experiments/skew_mitigation/run.sh "$d20"; done` |
| [Scale-out](../../experiments/scale_out/README.md) | `SKL_SHUFFLE_PARTITIONS=32 COHORTS="05gb:$d05:silver_05gb 20gb:$d20:silver_20gb 39gb:$d39:silver_39gb" experiments/scale_out/run.sh` (1, 2 and 4 executors) |
| Shuffle partition count | `for p in 8 16 32 64 128; do EXECUTOR_COUNTS=4 SKL_SHUFFLE_PARTITIONS=$p PREFIX=psw39p$p SKL_SILVER_NAMESPACE=silver_39gb experiments/scale_out/run.sh "$d39"; done` |
| [Partitioning](../../experiments/partitioning/README.md) (5 GB) | `SKL_SILVER_NAMESPACE=silver_05gb experiments/partitioning/run.sh "$d05"` (2 executors, 200 partitions, filter year 2023) |
| [Fault tolerance](../../experiments/fault_tolerance/README.md) | `./scripts/providers/gcp/run-fault-tolerance.sh 39gb --executors 2 --partitions 32` |
| [Stretch goals](../../experiments/stretch/README.md) | `./scripts/providers/gcp/run-stretch.sh all`, or one requirement: `run-pagerank.sh`, `run-graphframes.sh`, `run-approximate.sh`, `run-bloom.sh`, `run-partition-evolution.sh` (same arguments) |
| [Incremental updates](../../experiments/incremental/README.md) | `python experiments/incremental/submit.py <job> init\|apply\|gold ...` (see its README) |
| [Analytical findings](../../experiments/analytics/README.md) | `experiments/analytics/run.sh 39gb` (exports the `sql/queries/` answers from `gold_39gb` to TSV) |
| Silver profile (EDA) | Run the queries in [`experiments/eda/queries.sql`](../../experiments/eda/queries.sql) in Trino against each `silver_<cohort>` schema |

Each experiment's README lists every option and the evidence it records.

## Evidence

Every run writes a unique prefix `s3://openalex-lakehouse/evidence/<run-id>/`:

- `subset.json`, `metadata.json`, `spark.json`: locked input, Iceberg snapshot IDs, Spark
  settings, executor count and pod sizing.
- `initial.plan.txt`, `final.plan.txt`: formatted plans before execution and after AQE.
- `metrics.json`: stage DAG and attempt-level aggregates, task input and shuffle bytes, spill,
  peak memory, executor add and remove events. Use the stages of the `benchmark` job group;
  metadata reads, layout creation and skew profiling run outside it.
- `result.json`: joined rows, output rows, runtime, throughput and checksum. Its presence marks a
  completed run; a variant that fails by design (an oversized broadcast) records
  `status: failed` with the Spark error.

[Inspect execution plans and the Spark DAG](inspect-plans-and-dag.md) shows how to read these
files and replay a run in the Spark History Server (`SKL_KEEP_SPARK_EVENT_LOGS=true`).

## Summarize

With `SKL_EVIDENCE_URI` pointing at the evidence root and S3 access to MinIO, summarize completed
runs into a CSV and a chart:

```bash
python experiments/summarize.py --output output/report \
  join39-12120442-r1-sort-merge join39-12120442-r1-broadcast join39-12120442-r1-repartition
```

The stretch and fault-tolerance runners copy their records into the repository
(`experiments/stretch/results/`, `experiments/fault_tolerance/results/`) and have their own
`summarize.py`. The run IDs of every reported measurement are listed in the report's run
cross-reference table.
