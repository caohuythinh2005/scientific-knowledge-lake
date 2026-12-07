# Scientific Knowledge Lake Dashboard

The versioned Superset export includes ten charts, nine datasets, a Trino connection, and a
shared publication-year filter. The datasets depend on the default `iceberg.gold` and
`iceberg.silver` tables. Build the Superset image from `infra/images/superset.Dockerfile` to package
the export as an importable ZIP. The [local lab](../../docs/operations/local-lab.md)
imports it during deployment.

After a Gold job completes, import the dashboard with the configured administrator.

```bash
kubectl -n skl-platform exec deploy/superset -- /bin/sh -ec \
  'superset import-dashboards -p /app/skl/dashboard.zip -u "$SUPERSET_ADMIN_USERNAME"'
kubectl -n skl-platform port-forward service/superset 8088:8088
```

Sign in at `http://localhost:8088` and open `/superset/dashboard/scientific-knowledge-lake/`.
Change the publication-year filter and check the publication, collaboration, OA, and citation
cards. Reimporting the bundle updates the dashboard layout and reuses existing charts
and datasets by UUID.

To check serving independently, forward `service/trino` on port 8080 and use a Trino client.

```sql
SELECT publication_year, sum(publication_count) AS publications
FROM iceberg.gold.citation_distribution
GROUP BY publication_year
ORDER BY publication_year;
```

The synthetic cohort gives one work in 2022 and two each in 2023 and 2024.
