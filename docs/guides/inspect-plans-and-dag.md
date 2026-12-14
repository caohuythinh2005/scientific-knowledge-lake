# Inspect Execution Plans and the Spark DAG

Every Spark job of the platform (Silver, Gold, benchmarks, stretch suites) records its physical
plans and per-stage metrics in the evidence bucket. This guide shows three ways to read them:
the live Spark UI while a job runs, the Spark History Server after it has finished, and the plan
files alone. All commands use the namespace `skl-platform`; add `--context <context>` when the
cluster is not your current kubectl context.

![Spark UI stage DAG of the 39 GB sort-merge institution join](../../reports/figures/spark-dag.png)

*Stage DAG of the 39 GB sort-merge institution join with four executors, as shown by the
Spark UI. Stages 30, 32 and 34 scan the three Iceberg tables, 33 and 35 hold the two
sort-merge joins, 36–37 the final aggregation.*

## What each run records

A run writes to `s3://openalex-lakehouse/evidence/<run-id>/`:

| File | Contents |
| --- | --- |
| `initial.plan.txt` | `EXPLAIN FORMATTED` of the query before execution |
| `final.plan.txt` | The executed plan after Adaptive Query Execution (shows AQE skew splits, `AQEShuffleRead`, the chosen join operators) |
| `<table>.plan.txt` | Gold: the formatted plan of each published table |
| `citation-graph.plan.txt`, `pagerank-step.plan.txt` | PageRank stretch suites |
| `trino.plan.txt`, `<mode>.trino.plan.txt` | Trino `EXPLAIN ANALYZE` (partitioning, Bloom filter) |
| `metrics.json` | Stage DAG from the event log: stages, parents, task attempts, shuffle and spill bytes, task-duration percentiles, executor add/remove events |
| `spark.json`, `metadata.json`, `result.json` | Spark configuration, pinned snapshots and parameters, runtime and checksum |
| `raw_logs/<application>` | Full Spark event log, only when the job ran with `SKL_KEEP_SPARK_EVENT_LOGS=true` |

## 1. Read the plan files

The quickest check needs no Spark installation. Copy a file out of MinIO with the MinIO client
inside the `minio-0` pod (the credentials are already in its environment):

```bash
run=join39-12120442-r1-sort-merge
kubectl -n skl-platform exec minio-0 -- sh -ec '
  c=$(mktemp -d)
  mc --config-dir "$c" alias set s http://127.0.0.1:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
  mc --config-dir "$c" ls "s/openalex-lakehouse/evidence/$1/"
  mc --config-dir "$c" cat "s/openalex-lakehouse/evidence/$1/final.plan.txt"
  rm -rf "$c"' -- "$run"
```

Look for the operator names: `SortMergeJoin`, `BroadcastHashJoin` with `BroadcastExchange`,
`ShuffledHashJoin`, and `Exchange hashpartitioning(...)` for each shuffle. In AQE runs,
`SortMergeJoin(skew=true)` and `AQEShuffleRead ... skewed` show that a skewed partition was
split. Compare `initial.plan.txt` with `final.plan.txt` to see what AQE changed.

To compare many runs at once, `experiments/summarize.py` reads the evidence of the given run
IDs and writes a CSV and a chart of runtimes, shuffle bytes and spill (see
[Run the experiments](run-experiments.md)).

## 2. Watch the live Spark UI

The Spark driver runs inside the Kubernetes Job pod (client mode), so its UI listens on port
4040 of that pod while the job is running:

```bash
job=join39-12120442-r1-sort-merge
pod=$(kubectl -n skl-platform get pods -l job-name="$job" -o name | head -n 1)
kubectl -n skl-platform port-forward "$pod" 4040:4040
```

Open <http://127.0.0.1:4040>:

- **Jobs → a job → DAG Visualization**: the stage graph with its shuffle boundaries.
- **Stages → a stage**: task-duration summary (median, 75th percentile, max) and the event
  timeline; a skewed stage shows one long task.
- **SQL / DataFrame → a query**: the physical plan as a graph with per-operator metrics
  (rows, shuffle bytes, spill, peak memory), and *Details* for the formatted plan.

The benchmarks run two untimed warm-up executions before the timed one, which gives time to
open the UI. The UI disappears when the job ends; use the History Server afterwards.

## 3. Replay a finished job in the Spark History Server

1. Submit the job with the event log kept. `submit.py` passes the variable to the driver:

   ```bash
   export SKL_KEEP_SPARK_EVENT_LOGS=true
   # then run the experiment runner or submit.py as usual
   ```

2. Copy the event log to the workstation:

   ```bash
   run=<run-id>
   mkdir -p output/spark-events
   kubectl -n skl-platform exec minio-0 -- sh -ec '
     c=$(mktemp -d)
     mc --config-dir "$c" alias set s http://127.0.0.1:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
     for f in $(mc --config-dir "$c" ls "s/openalex-lakehouse/evidence/$1/raw_logs/" | awk "{print \$NF}"); do
       mc --config-dir "$c" cat "s/openalex-lakehouse/evidence/$1/raw_logs/$f"
     done
     rm -rf "$c"' -- "$run" > "output/spark-events/$run"
   ```

3. Start a History Server with the same Spark version as the platform image (3.5.10):

   ```bash
   docker run --rm -p 18080:18080 -v "$PWD/output/spark-events:/events:ro" \
     -e SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file:///events" \
     apache/spark:3.5.10-scala2.12-java17-python3-ubuntu \
     /opt/spark/bin/spark-class org.apache.spark.deploy.history.HistoryServer
   ```

   Open <http://127.0.0.1:18080>. The application shows the same Jobs, Stages, SQL and
   Executors pages as the live UI, including the DAG of every stage.

`output/` is ignored by Git, so event logs stay out of the repository.

## Plans in the report

The report quotes excerpts of `final.plan.txt` for the join strategies, the shuffled hash join
and the AQE skew split (Chapter 5), and the DAG above (Chapter 4). The run IDs of every reported
measurement are listed in the report's run cross-reference table, so each excerpt can be read
again with step 1.
