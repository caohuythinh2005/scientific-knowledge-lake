# Scale-Out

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
