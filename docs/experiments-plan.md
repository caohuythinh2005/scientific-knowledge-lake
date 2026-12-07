# Distributed Experiments

Run the [Kubernetes deployment](../README.md) and prepare one Silver namespace per cohort.
Use the checked-in cohort lock for the main run. Use the same release for all scale-out cohorts.
Run equivalent trials sequentially under the same pod limits, Spark shuffle partition count,
and worker topology. Alternate variants and collect at least three measured repetitions.
Record warm-up and measured run IDs separately.

| Suite | Cases | Evidence |
| --- | --- | --- |
| [Join strategy](../experiments/join_strategy/README.md) | Sort-merge, broadcast institution dimension, explicit hash repartition | Plan operators, exchanges, wall time, shuffle bytes, task execution memory, and spill |
| [Scale-out](../experiments/scale_out/README.md) | Nested cohorts near 5, 20, and 40 GB with 1, 2, and 4 executors | Joined rows and physical input bytes per second, speedup, parallel efficiency, and CPU utilization |
| [Skew](../experiments/skew_mitigation/README.md) | Baseline, AQE skew splitting, deterministic institution key salting | Heavy keys, task-duration percentiles, shuffle variance, and straggler ratios |
| [Partitioning](../experiments/partitioning/README.md) | Publication year, year plus 32 work-ID buckets | Filtered files and bytes, file counts below 32 MiB, Spark shuffle, and Trino query latency |
| [Fault tolerance](../experiments/fault_tolerance/README.md) | Baseline and one executor loss during the same shuffle workload | Loss and detection timestamps, failed or retried stages/tasks, runtime delta, and checksum match |

## Evidence and interpretation

Every run creates a unique evidence prefix. `subset.json`, `metadata.json`, and `spark.json`
capture the locked input, Iceberg snapshot IDs, Spark settings, executor count, and pod sizing.
The two formatted plans show the initial and executed query plans. `metrics.json` records the
stage DAG and attempt-level aggregates, SQL scan metrics exposed by Iceberg, task input and
shuffle bytes, spill, and executor removal and memory telemetry. `result.json` marks a completed
benchmark and contains joined-row count, throughput, wall time, and the aggregate checksum.

Set `SKL_KEEP_SPARK_EVENT_LOGS=true` on the Spark driver to retain the full event log under its
run's `raw_logs` prefix for Spark History Server playback. Use grouped benchmark metrics for
comparisons. Metadata, layout creation, and skew profiling can launch additional stages outside
the timed benchmark group. Task-level input byte counters can differ from Iceberg's planned
scan bytes. Compare each counter with its matching unit and name.

A distinct institution per work enters the representative three-table join. Compare row count,
joined-row count, and checksum for equivalent variants. Match input snapshots across runs before
claiming differences. Report medians and ranges, identify plan operators from recorded evidence,
and quantify the conditions under which an approach helped. AQE can choose the baseline shape
when skew thresholds are unmet.

With `SKL_EVIDENCE_URI` pointing at the evidence root and local S3 access configured, generate
the comparison artifacts using the completed run IDs.

```bash
python experiments/summarize.py --output output/report   join-merge-01 join-broadcast-01 join-repartition-01
```

For the final report include the cluster topology, actual cohort sizes, snapshot IDs, plan
excerpts and stage DAGs, measured results, and a description of recovery. Pair each system claim
with a measured comparison. Synthetic results serve as functional checks while the report's
full-scale measurements await OpenAlex ingestion and Kubernetes execution.
