# Local Synthetic Lab

The lab runs Spark drivers and two executor pods on a one-node k3d cluster. An isolated Docker
Compose project on the same network runs MinIO, PostgreSQL, the Iceberg REST catalog, Trino,
and Superset. The shared Iceberg tables use MinIO object storage and the PostgreSQL-backed
REST catalog. This topology supports functional and distributed smoke testing. Use the
[distributed Kubernetes deployment](deploy-kubernetes.md) for multi-node storage and scale measurements.

## Start and verify

Install Docker with the Compose plugin, [k3d](https://k3d.io/v5.8.3/#installation), kubectl
compatible with Kubernetes 1.33, and Python 3.11 or later. Allow about 4 GB of Docker VM RAM
and space for the three project images. The first run builds them. Later runs can reuse the
images with `SKL_LAB_SKIP_BUILD=1`.

```bash
make lab
make lab-status
```

The lab creates an isolated `skl-lab` cluster and writes its kubeconfig to
`output/lab/kubeconfig`; it leaves the default kubeconfig intact. It pauses the lab's serving
containers while Spark jobs are running to fit a small Docker VM. It restarts serving after Gold
succeeds, imports the dashboard, and verifies Trino query results and all ten dashboard charts.

| Service | Local address |
| --- | --- |
| Superset | [Scientific Knowledge Lake](http://127.0.0.1:18088/superset/dashboard/scientific-knowledge-lake/) |
| Trino | `http://127.0.0.1:18080` |
| Iceberg REST | `http://127.0.0.1:18181` |
| MinIO S3 | `http://127.0.0.1:19000` |

The Superset login is `skl_admin`. Read its generated password from
`output/lab/credentials.env`. The lab stores the dataset and run IDs, Spark driver logs, and
`verification.json` under `output/lab/`. Plans, timestamps, and Iceberg snapshots are stored in
the `openalex-lakehouse/evidence` MinIO prefix.

The generator produces 16,000 works across 2018–2025 by default, with citations, cross-country
affiliations, a common institution key, and a growing topic. Use `SKL_LAB_WORKS` and
`SKL_LAB_SEED` to select a different cohort. The CLI writes deterministic gzip objects and a
locked manifest, and the lab publishes them through the normal Bronze path.

```bash
skl fixture output/lab/synthetic --works 16000 --seed 42
```

To inspect logs directly, pass the lab kubeconfig explicitly.

```bash
kubectl --kubeconfig output/lab/kubeconfig -n skl-platform get jobs
kubectl --kubeconfig output/lab/kubeconfig -n skl-platform logs job/<job-name>
```

## Stop and resume

`make lab-stop` stops the lab's containers and cluster and keeps their data volumes. Run
`make lab` to resume and publish a fresh run. Dataset IDs remain the same for a fixed generator
configuration, so the Bronze archive can reuse existing objects.
