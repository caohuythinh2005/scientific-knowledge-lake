# Skew Mitigation

```bash
SKL_SILVER_NAMESPACE=silver_05gb experiments/skew_mitigation/run.sh "$dataset"
```

AQE splits a partition only when it exceeds both the skew threshold (default 256 MB) and the skew
factor (default 5) times the median. Shuffle partitions of the smaller cohorts are far below
256 MB, so the default `aqe` variant leaves them alone. Lower all three settings to test splitting,
and pick values from the shuffle sizes in `metrics.json`:

```bash
SKEW_THRESHOLD=1m SKEW_FACTOR=2 ADVISORY_SIZE=1m PREFIX=skew-low SKL_SILVER_NAMESPACE=silver_05gb \
  experiments/skew_mitigation/run.sh "$dataset"
```

`SortMergeJoin(skew=true)` in the final plan confirms that AQE split a partition. Use a separate
`PREFIX` and summary for each tuning.

Use identical inputs and compare `sort_merge`, `aqe`, and `salted`. The profile ranks heavy
author, institution, topic, and year keys and records their key-frequency distributions. The
salted variant expands each institution into 16 keys and assigns work rows deterministically
using a hash of `work_id`. This isolates the institution-key join as the mitigation target.

```bash
python scripts/kubernetes/submit.py skew-aqe-01 benchmark skew_mitigation aqe "$dataset" skew-aqe-01
```

Inspect the final AQE plan for split shuffle partitions. Compare per-stage median and p95 task
durations, maximum-to-median ratio, variance in shuffle input, spill, and end-to-end wall time.
Report whether AQE's default thresholds encountered skew and whether all outputs match.
