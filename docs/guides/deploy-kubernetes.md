# Distributed Kubernetes Deployment

Use a Kubernetes cluster with at least three schedulable workers, a default StorageClass, and
enough capacity for four 64 GiB MinIO volumes plus Postgres. Reserve room for additional Spark
executors and their shuffle storage during experiments. Start with at least 24 GiB of allocatable
memory across workers for the serving stack and the default Spark job. For full-scale runs, size
storage and memory using the [capacity assumptions](../architecture/overview.md#capacity-planning).

Build and publish the images to a registry the workers can pull from. For a local Kubernetes lab,
load the default `skl/*:dev` images into each node's container runtime.

```bash
export IMAGE_PREFIX=registry.example.org/skl IMAGE_TAG=lab1
make images push-images
export SKL_MINIO_IMAGE="$IMAGE_PREFIX/minio:$IMAGE_TAG"
export SKL_SPARK_IMAGE="$IMAGE_PREFIX/spark:$IMAGE_TAG"
export SKL_SUPERSET_IMAGE="$IMAGE_PREFIX/superset:$IMAGE_TAG"

cp infra/k8s/platform-secrets.yaml.example infra/k8s/platform-secrets.local.yaml
chmod 600 infra/k8s/platform-secrets.local.yaml
# Set the storage, PostgreSQL, and Superset secrets in the local file.
scripts/kubernetes/deploy.sh
kubectl -n skl-platform rollout status statefulset/minio --timeout=10m
kubectl -n skl-platform rollout status deployment/iceberg-rest --timeout=5m
kubectl -n skl-platform rollout status deployment/trino-worker --timeout=5m
kubectl -n skl-platform rollout status deployment/superset --timeout=5m
```

## Run a distributed smoke test

The first job creates and publishes the synthetic cohort to MinIO. The following two jobs submit
Spark drivers and allocate executors on Kubernetes. Use fresh job and evidence names for reruns.

```bash
python scripts/kubernetes/submit.py demo-bronze publish-fixture
kubectl -n skl-platform wait --for=condition=complete job/demo-bronze --timeout=5m
dataset=$(kubectl -n skl-platform logs job/demo-bronze | tail -n 1)

python scripts/kubernetes/submit.py demo-silver silver "$dataset" demo-silver
kubectl -n skl-platform wait --for=condition=complete job/demo-silver --timeout=15m
python scripts/kubernetes/submit.py demo-gold gold "$dataset" demo-gold
kubectl -n skl-platform wait --for=condition=complete job/demo-gold --timeout=15m
```

A failed Job retains its pod logs. Inspect them with `kubectl -n skl-platform logs job/<name>`.
The platform writes table snapshots, plans, and metrics under `openalex-lakehouse/evidence`.

Import the dashboard from the Superset image after the Gold job completes. The
[dashboard instructions](../../dashboard/superset/README.md) include a Trino query and a browser check.

## Ingest OpenAlex when ready

[The locked manifest](../../configs/subset.lock.json) lists 355 objects from the OpenAlex release dated
2026-10-14, totaling about 39.18 GB compressed. A subsequent upstream release may
replace these objects. The ingester fails if an object has changed. Bronze retains complete
cohorts under content-derived prefixes for exact reruns.

To create a new lock, run `skl plan output/subset.lock.json`. Planning retrieves per-entity
manifests and verifies selected object metadata. It performs zero shard-body downloads.

```bash
python scripts/kubernetes/submit.py --locked-manifest configs/subset.lock.json openalex-bronze ingest
kubectl -n skl-platform logs -f job/openalex-bronze
```

After successful completion, use the printed dataset ID in the Silver and Gold commands above
with fresh job and evidence names. Use the default `silver` and `gold` namespaces for the demo
dashboard, and separate Silver namespaces for experiment cohorts.

