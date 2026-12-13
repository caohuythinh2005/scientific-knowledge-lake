# Scientific Knowledge Lake Dashboard

The versioned Superset export includes ten charts, nine datasets, a Trino connection, and a
a shared publication-year filter. Every dataset is a physical table in `iceberg.serving`, a
schema of views over one Gold cohort that `scripts/kubernetes/serve.sh <cohort>` maintains. The
dashboard never reads Silver. Build the Superset image from `infra/images/superset.Dockerfile` to package
the export as an importable ZIP. The [local lab](../../docs/operations/local-lab.md)
imports it during deployment.

After a Gold job completes, open the dashboard for a cohort. Each run serves the cohort,
uploads and imports this export (no Superset image rebuild needed), then forwards Superset.

```bash
./scripts/providers/gcp/superset.sh 39gb             # serve 39gb, import, then forward
./scripts/providers/gcp/superset.sh 05gb             # switch cohort
```

Open the printed URL (`http://127.0.0.1:18089/superset/dashboard/scientific-knowledge-lake/`).
Change the publication-year filter and check the publication, collaboration, OA, and citation
cards. The import overwrites the connection, datasets, charts and dashboard with the same UUIDs
(`infra/images/superset_import.py`); the stock `superset import-dashboards` command would keep
existing datasets and connections unchanged. Dataset YAML sets `sql: null` explicitly, because an
omitted field keeps the previous value.

To check serving independently, forward `service/trino` on port 8080 and use a Trino client.

```sql
SELECT publication_year, sum(publication_count) AS publications
FROM iceberg.serving.citation_bands
GROUP BY publication_year
ORDER BY publication_year;
```

In the lab, the synthetic cohort gives one work in 2022 and two each in 2023 and 2024.
