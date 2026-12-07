# Join Strategy

Run the same pinned Silver cohort, partition count, and worker configuration for each variant.
For example, with `dataset` set to the Bronze cohort ID, run the following commands sequentially
and wait for each Job to complete before submitting the next.

```bash
python scripts/kubernetes/submit.py join-merge-01 benchmark join_strategy sort_merge "$dataset" join-merge-01
python scripts/kubernetes/submit.py join-broadcast-01 benchmark join_strategy broadcast "$dataset" join-broadcast-01
python scripts/kubernetes/submit.py join-repartition-01 benchmark join_strategy repartition "$dataset" join-repartition-01
```

The benchmark broadcasts the institution projection only. Compare `SortMergeJoin`,
`BroadcastHashJoin`, and the explicit `Exchange` operators, along with shuffle I/O, spill, and
executor memory. All three output checksums should match.
