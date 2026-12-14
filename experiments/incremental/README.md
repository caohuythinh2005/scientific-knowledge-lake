# Incremental Silver updates

Grow one Silver namespace from 5 GB to 20 GB to 39 GB with Iceberg `MERGE`, reading only the
Bronze shards each larger cohort adds, and compare every step with the full rebuild of that
cohort. The cohorts are nested and come from one OpenAlex release, so this **simulates** an
update. It is not a comparison of two upstream releases.

## Run

The job source is mounted from a ConfigMap, so no image rebuild is needed.

```bash
export SKL_SPARK_IMAGE=... SKL_EXECUTORS=4 SKL_SHUFFLE_PARTITIONS=200
python experiments/incremental/submit.py <job> init  <dataset_5gb>  <run_id> --expected silver_05gb
python experiments/incremental/submit.py <job> apply <dataset_20gb> <run_id> --expected silver_20gb \
  --base-dataset-id <dataset_5gb>
python experiments/incremental/submit.py <job> gold  <dataset_20gb> <run_id> --expected gold_20gb
# then apply and gold again for 39 GB, with --base-dataset-id <dataset_20gb>
```

`init` and `apply` write `silver_incr`, `gold` writes `gold_incr`. Each run records
`result.json` under the evidence prefix and fails if any table differs from the full rebuild.
`selftest.py` runs the same steps on a split synthetic cohort, including a replayed delta and
the Gold step. Outside the image it uses the checkout's `sql/` and needs the Iceberg runtime jar:

```bash
PYSPARK_SUBMIT_ARGS="--jars output/dependencies/iceberg-spark-runtime-3.5_2.12-1.9.2.jar pyspark-shell" \
  PYTHONPATH=src python experiments/incremental/selftest.py src/skl/jobs/incremental.py
```

## Merge rules

- `works`: upsert by `work_id`.
- Dimensions: keep the greatest `(has_full_profile, fields...)` per ID, as the full build does.
- `work_authorships`, `work_topics`: insert missing rows.
- `work_citations`: Silver drops a reference while its target is outside the cohort. An extra
  `work_references` table keeps all of them, so older references can be resolved later.
- Gold is **recomputed in full** from `silver_incr` with the same ordered `sql/gold` definitions
  as the regular Gold job (`--gold-sql-root`, default `/opt/skl/sql/gold`). It is not incremental.

## Cluster results (2026-12-12 and 13, 4 executors x 1 core x 2 GiB, one run each)

| Step | Added input | Works after | MERGE time | Full Silver rebuild job | Tables matching |
| :--- | ---: | ---: | ---: | ---: | :--- |
| 5 GB base (`init`) | copy | 2,427,514 | - | - | Silver 8/8 |
| 5 to 20 GB | 169 files, 15.3 GB | 11,631,825 | 66 min | 75 min | Silver 8/8 |
| 20 to 39 GB | 112 files, 19.7 GB | 22,707,645 | 142 min | 144 min | Silver 8/8 |

Row counts and order-independent checksums are equal for every table, and the pre-merge
snapshots stayed readable.

Gold, recomputed in full from `silver_incr`, matched all 10 marts of `gold_20gb` (304 s of
writes) and `gold_39gb` (432 s). These runs used the earlier Python Gold definitions; the `gold`
step now runs every `sql/gold` table, including `citation_bands`, `institution_pairs` and
`citation_topic_pairs`. The Silver steps are unchanged.

MERGE time covers the writes only. The full rebuild figure is the whole Job, including startup,
so the two are not measured identically. Each step ran once.

**Reading:** incremental loading was correct but gave little or no speedup here. Each delta was
as large as or larger than the existing table, and much of the work does not scale with the
delta:

- At the 20 to 39 GB step, the longest writes were `work_citations` (23 min), `works` (22 min)
  and `work_references` (17 min).
- `authors`, `institutions`, `topics` and `sources` were rewritten in full, because copy-on-write
  rewrites every file that holds a matched key.

Smaller deltas, or merge-on-read, would be the next things to measure.
