# Run the OpenAlex Pipeline

This guide rebuilds the lakehouse for the three OpenAlex cohorts on an existing GKE cluster:
Bronze ingestion, Silver normalization, Gold analytics and Superset serving. Deploy the platform
first with [Deploy on Kubernetes](deploy-kubernetes.md) or the GKE quick start in the
[README](../../README.md#cloud-deployment--teammate-onboarding-gcp-gke).

```text
configs/scale/<cohort>.lock.json ──ingest──► openalex-raw/<dataset-id>/      (Bronze, immutable)
                                 ──silver──► iceberg.silver_<cohort>.*         (8 tables)
                                 ──gold────► iceberg.gold_<cohort>.*           (sql/gold/*.sql)
                                 ──serve───► iceberg.serving.* ──► Trino ──► Superset
```

## Cohorts

A cohort is a lock file in `configs/scale/`. The lock pins the OpenAlex release, every selected
shard key, its byte size and ETag. The dataset ID is derived from the lock content, so the same
lock always names the same data.

| Cohort | Lock | Compressed input | Shards | Works in Silver |
| --- | --- | ---: | ---: | ---: |
| `05gb` | `configs/scale/05gb.lock.json` | 4.21 GB | 74 | 2,427,514 |
| `20gb` | `configs/scale/20gb.lock.json` | 19.47 GB | 243 | 11,631,825 |
| `39gb` | `configs/scale/39gb.lock.json` | 39.18 GB | 355 | 22,707,645 |

The smaller cohorts are nested in the larger ones: shards are ranked by
`SHA-256(seed, key)` within each entity and each cohort takes a prefix of that ranking.
To build a new lock from a recipe, run `skl plan <output.lock.json>` with a recipe from
`configs/` ([data model](../architecture/data-model.md)).

## 1. Ingest Bronze

Ingestion downloads only the locked shards from the public OpenAlex bucket, verifies byte length
and ETag, stores the original gzip bytes with their SHA-256, and writes the completion manifest
last. Rerunning reuses objects already archived with the same identity.

```bash
source output/images.env          # SKL_SPARK_IMAGE for the Job pod; written by make cloud-push
python scripts/kubernetes/submit.py --locked-manifest configs/scale/39gb.lock.json \
  bronze-39gb ingest
kubectl -n skl-platform logs -f job/bronze-39gb
```

Ingest the smaller cohorts the same way with `05gb.lock.json` and `20gb.lock.json`. Each cohort
is archived under its own `openalex-raw/<dataset-id>/` prefix, so the three cohorts need about
63 GB of Bronze space in total; a rerun of the same cohort skips objects already archived. The
Job runs in the current kubectl context (or `SKL_KUBECTL_CONTEXT`).

## 2. Publish Silver and Gold

```bash
./scripts/providers/gcp/run-silver.sh all --dry-run   # read-only checks
./scripts/providers/gcp/run-silver.sh all             # Bronze → silver_<cohort>
./scripts/providers/gcp/run-gold.sh all               # silver_<cohort> → gold_<cohort>
```

Name cohorts instead of `all` (`run-gold.sh 05gb 39gb`). The runner checks each cohort's Bronze
manifest, skips stages whose Iceberg snapshots already carry the cohort's dataset ID, waits for
matching running Jobs and submits only what is missing. It stops if a table or an active Job
belongs to another dataset. After changing `src/skl` or the Spark Dockerfile, publish a new image
once with `./scripts/providers/gcp/update-spark.sh`.

Silver applies `sql/ddl/01_silver.sql`, reads the Bronze shards with explicit schemas, normalizes
identifiers, resolves embedded entities and writes eight Iceberg tables. Gold runs the numbered
Spark SQL files in `sql/gold/` in filename order on pinned Silver snapshots. Each job writes its
plans and metrics to `evidence/<run-id>/` ([inspect them](inspect-plans-and-dag.md)).

## 3. Serve a cohort

```bash
./scripts/providers/gcp/superset.sh 39gb
```

The command points the `iceberg.serving` views at `gold_39gb` (after checking every table's
dataset ID), imports `dashboard/superset/export` with overwrite, forwards Superset to
`127.0.0.1` and prints the dashboard URL with the admin login. Run it with another cohort to
switch. The Trino queries in `sql/queries/` read the same `iceberg.serving` views.

![Superset dashboard on GKE serving the 39 GB cohort](../../reports/figures/cloud-dashboard.png)

## 4. Check the result

```bash
kubectl -n skl-platform exec deploy/trino-coordinator -- trino --execute \
  "SELECT * FROM iceberg.serving.serving_cohort"
kubectl -n skl-platform exec deploy/trino-coordinator -- trino --execute \
  "SELECT count(*) FROM iceberg.silver_39gb.works"
```

The Silver profile in [results](../results/README.md#silver-data-profile) lists the expected row
counts per table and cohort.

## Pause and resume

`make cloud-pause` scales the worker nodes to zero and keeps the MinIO and PostgreSQL volumes;
`make cloud-resume` restores them (about two minutes until every pod is ready). Closing the
terminal does not stop submitted Jobs; rerun the same runner command to reconnect.
