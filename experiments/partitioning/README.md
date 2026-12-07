# Partitioning

Choose a publication year present in the cohort. Run both layouts against the same Silver
snapshots. Each run materializes the full Works projection into its own Iceberg table in the
`bench` namespace, then measures a year-filtered three-table Spark join. The optional Trino
probe executes a matched year-filtered aggregation and saves `EXPLAIN ANALYZE`.

```bash
python scripts/kubernetes/submit.py layout-year-01 benchmark partitioning year \
  "$dataset" layout-year-01 --year 2023 --trino-repetitions 3
python scripts/kubernetes/submit.py layout-bucket-01 benchmark partitioning year_bucket \
  "$dataset" layout-bucket-01 --year 2023 --trino-repetitions 3
```

Compare output checksum, physical storage sizes, the share of files rejected by the year
filter, files smaller than 32 MiB, Spark shuffle bytes, and query latency. The job records
layout construction outside the timed join. Retain experiment tables until the results have
been verified.
