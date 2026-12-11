# Scale-Out

```bash
COHORTS="05gb:$dataset05:silver_05gb 20gb:$dataset20:silver_20gb 40gb:$dataset40:silver_40gb" \
  experiments/scale_out/run.sh
```

Each `COHORTS` entry is `label:dataset_id:silver_namespace`. Every cohort runs at 1, 2 and 4
executors. Each Job first runs the query twice untimed (`WARMUP_RUNS=2`); otherwise start-up cost,
which grows with the executor count, hides the speedup. `cold_runtime_seconds` keeps the first run.
Small cohorts also need fewer partitions: about 32 (`SKL_SHUFFLE_PARTITIONS=32`) for 5 GB on four
cores, against the default 200. Keep one value for the whole matrix.
`experiments/summarize.py` warns when a run started fewer executors than requested.

Resolve `configs/scale/05gb.json`, `configs/scale/20gb.json`, and the main recipe against the same
upstream release. Ingest each lock and prepare a dedicated Silver namespace such as
`silver_05gb`, `silver_20gb`, and `silver_40gb`. The hash-ranked shard prefixes remain nested.
Record the actual rather than nominal compressed sizes in the report.

```bash
skl plan output/scale05.lock.json --recipe configs/scale/05gb.json
skl plan output/scale20.lock.json --recipe configs/scale/20gb.json
SKL_EXECUTORS=2 python scripts/kubernetes/submit.py scale-20gb-2-01 benchmark scale_out sort_merge \
  "$dataset20" scale-20gb-2-01 --silver-namespace silver_20gb
```

Run the same cohort at 1, 2, and 4 executors to measure strong scaling. For weak scaling, compare
configurations with a similar work volume per executor, using the observed joined rows and
input bytes as the denominators. Keep cores, heap, and memory overhead per executor fixed.
The summary script calculates strong speedup and efficiency from the median baseline runtime.
