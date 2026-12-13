# Citation Join

A join of two large tables. Each citation edge in `work_citations` is joined to `works` twice,
once for the citing work and once for the cited work, and the query counts the citations and the
cited works' citation totals per (citing topic, cited topic). Unlike the institution join, neither
side is small, so this experiment shows where broadcasting stops being a valid choice.

```bash
SKL_SILVER_NAMESPACE=silver_05gb experiments/citation_join/run.sh "$dataset"
VARIANTS="sort_merge shuffle_hash" SKL_SILVER_NAMESPACE=silver_39gb experiments/citation_join/run.sh "$dataset"
```

| Variant | Plan | What to look for |
|---|---|---|
| `sort_merge` | two `SortMergeJoin`, each side shuffled and sorted | the baseline; sort time in the join stages |
| `shuffle_hash` | two `ShuffledHashJoin`, same shuffle, no sort | less CPU per row, more execution memory per task |
| `broadcast` | two `BroadcastHashJoin`, `edges` is not shuffled | driver collect and executor memory grow with `works` |

All variants must report the same `joined_rows` and `checksum`. When the broadcast outgrows the
driver or executor memory, the run records `status: failed` with the Spark error in
`result.json` and the Job still succeeds, so the remaining variants run. Report that failure as
the result: it marks the cohort size at which broadcast is no longer valid. The other settings
(`REPS`, `PREFIX`, `WARMUP_RUNS`, `DRY_RUN`) are described in `experiments/lib/trials.sh`.
