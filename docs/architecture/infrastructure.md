# Infrastructure & Kubernetes Topology

> **Living Doc:** Update this file whenever pod replicas, CPU/memory requests & limits, PVC sizes, container images, RBAC, or GKE/EKS cluster parameters change.

---

## 1. Cloud Cluster Profiles

### Primary: Google Kubernetes Engine (`scripts/providers/gcp/up.sh`)
- **Topology:** **Zonal GKE Standard** (default zone `us-central1-a`, region `us-central1`).
  - *Why Zonal Standard (not Regional, not Autopilot)?*
    1. Zonal clusters qualify for GCP's **1 free cluster control plane** credit (`$74.40/mo`).
    2. Regional clusters multiply `--num-nodes` by 3 zones (4 becomes 12 nodes, tripling cost and exceeding Free Trial quotas).
    3. GKE Standard preserves direct node control, fixed pod resource guarantees, and deterministic Spark executor pod termination for fault-tolerance experiments.
- **Node OS & CSI:** `COS_CONTAINERD`, regular release channel, `GcePersistentDiskCsiDriver` add-on (`standard-rwo` / `pd-balanced` default StorageClass).
- **Boot Disk:** `80 GiB` `pd-balanced` per node (`--disk-size`, `--disk-type`).
- **Built-in Sizing Profiles:**
  - **Default (`make cloud-up`):** `4 × e2-standard-4` = **16 vCPU / 64 GiB RAM**, `pd-balanced` disks (requires upgraded account quota: `E2_CPUS ≥ 16`, `SSD_TOTAL_GB ≥ 600`).
  - **Free Trial (`./scripts/cloud.sh up --trial`):** `3 × n2-standard-4` = **12 vCPU / 48 GiB RAM** + **`pd-standard` boot & PVC disks** (switches default StorageClass to `standard`). Verified against live GCP Free Trial quotas (`CPUS_ALL_REGIONS=12`, `N2_CPUS=32`, `IN_USE_ADDRESSES=4`, `SSD_TOTAL_GB=250`, `DISKS_TOTAL_GB=2048`, `PREEMPTIBLE_CPUS=0`).
  - **Spot modifier (`--spot`):** Available when `PREEMPTIBLE_CPUS > 0` (typically after upgrading from Free Trial).

### Secondary / Backup: Amazon EKS (`scripts/providers/aws/up.sh`)
- **Default (`make cloud-up CLOUD=aws`):** `4 × m6i.xlarge` (16 vCPU / 64 GiB RAM), Amazon Linux 2023, `80 GiB` encrypted `gp3` root disks, `aws-ebs-csi-driver` with custom `gp3` default StorageClass (`infra/aws/storageclass-gp3.yaml`).

### Unified Cloud Facade & Pause/Resume Workflow (`scripts/cloud.sh`)
- All day-to-day cluster operations go through `scripts/cloud.sh` (or `make cloud-*` with `CLOUD=gcp|aws`, default `gcp`), which auto-discovers provider plugins under `scripts/providers/<provider>/`:
  - `make cloud-push` → builds/pushes images and publishes the unified contract `output/images.env`.
  - `make cloud-deploy` → executes cloud-agnostic `scripts/kubernetes/deploy.sh --auto-secrets --wait`.
  - `make cloud-pause` → scales worker nodes to `0` (`scripts/providers/<provider>/scale.sh pause`), stopping VM & IPv4 compute charges while **preserving all 261 GiB MinIO & Postgres Persistent Disks** (no need to re-download the 39.18 GB OpenAlex cohort between sessions).
  - `make cloud-resume` → restores the saved node count (default `4`), refreshes kubeconfig, and waits for MinIO, Postgres, Iceberg REST, Trino, and Superset pods to reattach disks and become Ready (~2 minutes).
  - `make cloud-down` → deletes namespace `skl-platform` (releasing all PVCs/disks) and destroys the cluster permanently.

---

## 2. Container Images (`infra/images/`)

| Component | Dockerfile | Local Default Tag | GCP Artifact Registry URI |
| :--- | :--- | :--- | :--- |
| MinIO (server + `mc`) | `infra/images/minio.Dockerfile` | `skl/minio:dev` | `<region>-docker.pkg.dev/<project>/skl/minio:<tag>` |
| Spark 3.5 + PySpark + `skl` | `infra/images/spark.Dockerfile` | `skl/spark:dev` | `<region>-docker.pkg.dev/<project>/skl/spark:<tag>` |
| Superset + Trino driver + assets | `infra/images/superset.Dockerfile` | `skl/superset:dev` | `<region>-docker.pkg.dev/<project>/skl/superset:<tag>` |

Upstream public images pulled directly in K8s manifests:
- `postgres:16.9-alpine`
- `tabulario/iceberg-rest:1.6.0`
- `trinodb/trino:476`

---

## 3. Kubernetes Workloads (`infra/k8s/`, namespace: `skl-platform`)

All internal services are `ClusterIP` (no public LoadBalancers exposed by default; connect via `kubectl port-forward`).

| Workload | Kind | Replicas | Ports | CPU Req / Lim (per pod) | Memory Req / Lim (per pod) | Storage (PVC) |
| :--- | :--- | :---: | :--- | :--- | :--- | :--- |
| `minio` | StatefulSet | 4 | `9000` (S3), `9001` (UI) | `250m` / `2` | `512Mi` / `2Gi` | `4 × 64 GiB` (`256 GiB` nominal) |
| `postgres` | StatefulSet | 1 | `5432` | `100m` / `1` | `256Mi` / `1Gi` | `1 × 5 GiB` |
| `iceberg-rest` | Deployment | 1 | `8181` | `100m` / `1` | `256Mi` / `1Gi` | — |
| `trino-coordinator` | Deployment | 1 | `8080` | `500m` / `2` | `3Gi` / `3Gi` (`-Xmx2G`) | — |
| `trino-worker` | Deployment | 2 | `8080` | `1` / `2` | `3Gi` / `3Gi` (`-Xmx2G`) | — |
| `superset` | Deployment | 1 | `8088` | `250m` / `2` | `512Mi` / `2Gi` | — (uses Postgres `superset` DB) |

### Standing Platform Footprint (Before Launching Spark Jobs)
- **Total CPU Requests:** `4×0.25 + 0.1 + 0.1 + 0.5 + 2×1.0 + 0.25` = **`3.95 vCPU`**
- **Total Memory Requests:** `4×0.5 + 0.25 + 0.25 + 3.0 + 2×3.0 + 0.5` = **`12.0 GiB`**
- **Total Provisioned PVCs:** `4 × 64 GiB + 5 GiB` = **`261 GiB`** (plus `4 × 80 GiB = 320 GiB` node boot disks = **`581 GiB` total**)

> **MinIO Volume Ownership:** The StatefulSet sets `fsGroup: 1000` with `fsGroupChangePolicy: OnRootMismatch`, so the kubelet changes ownership only when the volume root does not match. Without the policy, every `make cloud-resume` recursively changed the ownership of each object file and kept the MinIO pods in `ContainerCreating` for more than 25 minutes on `pd-standard` disks (over 200,000 files per volume).

> **MinIO Capacity Note:** A 4-pod single-drive-per-pod MinIO StatefulSet uses default erasure parity (`EC:2`), giving roughly **~128 GiB effective usable space** out of 256 GiB nominal. That comfortably fits one 39.18 GB compressed Bronze cohort + Silver/Gold Parquet + evidence. If storing multiple large cohorts simultaneously (e.g., 5 GB + 20 GB + 40 GB + layout copies), expand the `volumeClaimTemplates` storage in `infra/k8s/minio/minio.yaml` (e.g., `128Gi` per pod → `512 GiB` nominal / `~256 GiB` usable) before deploying.

### Spark Job Footprint (`scripts/kubernetes/submit.py`)
`scripts/providers/gcp/run-cohort.sh` refreshes GKE credentials when needed and can resume the existing node pool. It delegates Bronze checks and sequential Spark submission to `scripts/kubernetes/run-cohort.sh`. The `run-silver.sh` and `run-gold.sh` entry points select individual stages. All three take one or more cohort names or `all` (for example `run-gold.sh 05gb 20gb 39gb`). A cohort is a lock file `configs/scale/<name>.lock.json` (override the directory with `SKL_COHORT_DIR`); `src/skl/ingestion/cohorts.py` derives its dataset ID from the lock content, so adding a cohort needs no script change. `all` runs every cohort, smallest first, and unknown names fail before the wrapper resumes nodes or pushes an image. Gold definitions are mounted read-only in the driver from a per-Job ConfigMap. The runner displays colored stage readiness and elapsed time while waiting for Kubernetes Jobs.

`scripts/kubernetes/run-stretch.sh <cohort|all>...` resolves the cohort from `configs/scale/<cohort>.lock.json`, checks through Trino that `silver_<cohort>` belongs to its dataset, submits the selected suites (default: all five) sequentially, and copies each run's `metadata.json` and `result.json` from the MinIO evidence bucket (`kubectl exec minio-0 -- mc cat`) to `experiments/stretch/results/openalex/<cohort>/<run>.json`. `--fetch RUN` copies an existing run without submitting. The GCP wrapper at `scripts/providers/gcp/run-stretch.sh` sets `SKL_KUBECTL_CONTEXT` (the kubectl default context is unchanged), can resume the worker pool (`--resume`), and uses `SKL_SPARK_IMAGE` or the newer of `output/gcp/spark-<project>.image` (written by `scripts/providers/gcp/update-spark.sh`) and `output/images.env` (written by `make cloud-push`). One wrapper per stretch requirement (`run-pagerank.sh`, `run-graphframes.sh`, `run-approximate.sh`, `run-bloom.sh`, `run-partition-evolution.sh` under `scripts/providers/gcp/`) runs a single suite on one or more cohorts or `all`.
Silver, Gold, benchmark, and stretch Spark jobs run as ephemeral `batch/v1` Jobs (`backoffLimit: 0`, ServiceAccount `skl-spark` from `infra/k8s/spark/rbac.yaml`):

| Spark Configuration | Driver Pod | Executor Pods | Total Added Requests | Fits `--trial` (12 vCPU / 48 GiB)? | Fits Standard (16 vCPU / 64 GiB)? |
| :--- | :--- | :--- | :--- | :---: | :---: |
| **Default (`SKL_EXECUTORS=2`)** | `1 vCPU`, `2.5 GiB` | `2 × (1 vCPU, 2.5 GiB)` | **`3 vCPU`, `7.5 GiB`** | Yes (`6.95 / ~10.8` allocatable vCPU) | Yes (`6.95 / ~14.4` allocatable vCPU) |
| **Scale-out (`SKL_EXECUTORS=4`)** | `1 vCPU`, `2.5 GiB` | `4 × (1 vCPU, 2.5 GiB)` | **`5 vCPU`, `12.5 GiB`** | Yes (`8.95 / ~10.8` allocatable vCPU, `24.5 / ~39 GiB` RAM) | Yes (`8.95 / ~14.4` allocatable vCPU) |
| **Ingestion (`ingest` / `publish-fixture`)** | `1 vCPU`, `640 MiB` | `0` (pure Python) | **`1 vCPU`, `0.625 GiB`** | Yes | Yes |

> **Free Trial Tip:** When running 4-executor scale-out benchmarks on `--trial` (12 vCPU total across 3 nodes), you can temporarily pause Trino workers (`kubectl -n skl-platform scale deployment/trino-worker --replicas=0`) to reclaim `2 vCPU / 6 GiB` during Spark batch benchmarks, then scale back to `2` when querying in Trino/Superset!

---

## 4. Secrets & Local Access

- Secrets template: `infra/k8s/platform-secrets.yaml.example` (never commit `infra/k8s/platform-secrets.local.yaml`, gitignored).
- `scripts/kubernetes/deploy.sh --auto-secrets` (invoked by `make cloud-deploy`) auto-generates 3 Kubernetes Secrets (`skl-storage`, `skl-postgres`, `skl-superset`) with cryptographically random credentials (`chmod 600`).
- Local UI access via port-forward:
  - **Superset on Kubernetes:** `scripts/kubernetes/superset.sh <cohort>` (required) serves that cohort through `serve.sh`, imports `dashboard/superset/export` with overwrite through `infra/images/superset_import.py`, then forwards from `127.0.0.1:18089` and prints the URL of the repository dashboard (`scientific-knowledge-lake`, which reads `iceberg.serving`) with the admin login; the manually created `scientific-knowledge-lake-openalex-5gb` dashboard has its own UUIDs and is not changed. On Linux it uses `ss` and `ps` to replace a matching Superset tunnel owned by the current user or choose the next available port if another listener occupies the requested port. Use `--dashboard <slug>` for another imported dashboard, `--port <port>` to change the starting port, and `--credentials` to retrieve the deployed admin login. It uses `SKL_KUBECTL_CONTEXT` or the current kubeconfig context; on GKE, `scripts/providers/gcp/superset.sh` sets the context from `configs/gcp.local.env`. The helper waits for an available Superset deployment before replacing a tunnel and reports pod status when the rollout is unavailable. The Compose lab uses port `18088`.
  - **MinIO Console:** `kubectl -n skl-platform port-forward svc/minio 19001:9001` → `http://127.0.0.1:19001`
  - **Trino UI:** `kubectl -n skl-platform port-forward svc/trino 18080:8080` → `http://127.0.0.1:18080`
