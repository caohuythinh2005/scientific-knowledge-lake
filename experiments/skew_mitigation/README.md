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

The institution join above costs the same per row, so a key holding 9 % of the rows cannot delay a
job that has only four cores. `WORKLOAD=peers` compares each work with a 1-in-`PEER_SAMPLE` sample
of works from its own institution. The cost of a key grows with the square of its rows, so one
institution dominates. On synthetic data with the 5 GB key distribution (32 partitions, four local
cores, warm), it took 14.9 s unmitigated, 7.3 s with AQE and 6.5 s salted.

```bash
WORKLOAD=peers SKL_EXECUTORS=4 SKL_SHUFFLE_PARTITIONS=32 PREFIX=peers-05gb \
  SKEW_THRESHOLD=200k SKEW_FACTOR=1.5 ADVISORY_SIZE=128k \
  SKL_SILVER_NAMESPACE=silver_05gb experiments/skew_mitigation/run.sh "$dataset"
```

AQE measures skew in compressed bytes. Rows repeating one institution compress well, so a partition
with 18 times the rows may be only a few times larger; that is why the thresholds are this low.

The peers workload also runs `salted_hot`. `salted` copies the peers of every institution once
per salt, which slows the tasks of normal keys. `salted_hot` counts the links per institution
inside the timed query and salts only the institutions that hold at least 1 % of them; the other
keys join unchanged. `broadcast_hot` finds the same institutions, broadcasts their sampled peers
and joins the rest by sort-merge, so the rows of a hot institution stay spread over all tasks.
`aqe_raw` is `aqe` with uncompressed shuffle files: if AQE splits there but not in `aqe`,
compression hid the skew. Pick variants with `VARIANTS="sort_merge aqe aqe_raw"`.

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
