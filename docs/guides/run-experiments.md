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
`SKL_EXECUTORS` (default 2), `SKL_SHUFFLE_PARTITIONS` (the reported runs use 32), `REPS`,
`WARMUP_RUNS`, `PREFIX`, `DRY_RUN=true` and `SUMMARIZE=true`.

## Runners

`$dataset` is the cohort's dataset ID, printed by
`python3 src/skl/ingestion/cohorts.py 39gb` (second column).

| Experiment | Command (39 GB example) | Variants |
| --- | --- | --- |
| [Join strategy](../../experiments/join_strategy/README.md) | `SKL_EXECUTORS=4 SKL_SILVER_NAMESPACE=silver_39gb experiments/join_strategy/run.sh "$dataset"` | sort-merge, broadcast of institutions, explicit repartition |
| [Large-table citation join](../../experiments/citation_join/README.md) | `SKL_EXECUTORS=4 SKL_SILVER_NAMESPACE=silver_39gb experiments/citation_join/run.sh "$dataset"` | sort-merge, shuffled hash, broadcast (expected to fail from 20 GB) |
| [Skew](../../experiments/skew_mitigation/README.md) | `SKL_EXECUTORS=4 SKL_SILVER_NAMESPACE=silver_39gb experiments/skew_mitigation/run.sh "$dataset"` | skew profile; sort-merge, AQE, AQE without shuffle compression, salting, hot-key salting, hot-key broadcast |
| [Scale-out](../../experiments/scale_out/README.md) | `COHORTS="05gb:$d05:silver_05gb 20gb:$d20:silver_20gb 39gb:$d39:silver_39gb" experiments/scale_out/run.sh` | 1, 2 and 4 executors per cohort |
| [Partitioning](../../experiments/partitioning/README.md) | `SKL_SILVER_NAMESPACE=silver_05gb experiments/partitioning/run.sh "$dataset"` | `year`, `year` + 32 work-ID buckets |
| [Fault tolerance](../../experiments/fault_tolerance/README.md) | `./scripts/providers/gcp/run-fault-tolerance.sh all` | paired baseline and executor loss |
| [Stretch goals](../../experiments/stretch/README.md) | `./scripts/providers/gcp/run-stretch.sh all`, or one requirement: `run-pagerank.sh`, `run-graphframes.sh`, `run-approximate.sh`, `run-bloom.sh`, `run-partition-evolution.sh` | PageRank, GraphFrames PageRank, HyperLogLog++, Bloom filter, partition evolution |
| [Incremental updates](../../experiments/incremental/README.md) | `python experiments/incremental/submit.py <job> init\|apply\|gold ...` | Iceberg `MERGE` against a full rebuild |
| Silver profile (EDA) | queries in [`experiments/eda/queries.sql`](../../experiments/eda/queries.sql), run in Trino per Silver schema | completeness, distributions, integrity |

Every experiment's README lists its options and the evidence it records. Add `DRY_RUN=true`
(or `--dry-run` for the GCP wrappers) to print the Jobs without submitting them.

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
