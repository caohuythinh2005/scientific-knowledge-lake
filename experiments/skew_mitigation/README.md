# Skew Mitigation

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
