# Analytical Findings

Exports the answers to the project's analytical questions from one Gold cohort, for the report
and the slides. The script runs every statement of [`sql/queries/`](../../sql/queries) in the
Trino coordinator pod against `iceberg.gold_<cohort>` (not the `iceberg.serving` views, so the
cohort is explicit) and writes one TSV with a header per statement.

```bash
experiments/analytics/run.sh 39gb      # needs a running cluster with gold_39gb
```

Results go to `results/gold_<cohort>/<query-file>.<n>.tsv`, for example
`02_research_output_and_collaboration.3.tsv` for the country collaboration pairs of 2023. The
queries are read-only.
