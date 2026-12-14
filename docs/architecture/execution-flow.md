# End-to-End Architecture & Execution Flow

> **Living Doc:** Update this file whenever data stages, service interactions, Spark submission mechanics, or publication/recovery contracts change.

---

## 1. Two-Layer Separation (Cloud Substrate vs. Lakehouse Platform)

The platform deliberately separates **cloud infrastructure** from the **distributed lakehouse** so moving between Google Cloud (GKE), AWS (EKS), and local k3d requires zero application code changes:

```text
┌────────────────────────────────────────────────────────────────────────────┐
│ LAYER 2: Cloud-Agnostic Lakehouse (Kubernetes namespace: skl-platform)     │
│   MinIO (4-pod S3) · PostgreSQL · Iceberg REST · Spark on K8s ·            │
│   Trino (1 Coordinator + 2 Workers) · Apache Superset                      │
└────────────────────────────────────▲───────────────────────────────────────┘
                                     │ Standard K8s API + CSI PVC + OCI Registry
┌────────────────────────────────────┴───────────────────────────────────────┐
│ LAYER 1: Cloud Substrate (Swappable)                                       │
│   • GCP (Primary): GKE Standard (Zonal) + Artifact Registry + PD CSI       │
│   • AWS (Backup) : Amazon EKS           + Amazon ECR        + EBS CSI      │
│   • Local Lab    : k3d + Docker Compose (synthetic dev/CI only)            │
└────────────────────────────────────────────────────────────────────────────┘
```

---

## 2. End-to-End Data & Execution Pipeline

```mermaid
flowchart TB
    subgraph External["External Data Source"]
        OA["Public OpenAlex S3 Snapshot\n(s3://openalex, JSONL.gz)"]
        SYN["Deterministic Synthetic Generator\n(fixture / 16k works)"]
    end

    subgraph K8s["Kubernetes Cluster (GKE Standard — namespace: skl-platform)"]
        subgraph Ingestion["Stage 1: Immutable Bronze Ingestion"]
            ING["K8s Job: ingest / publish-fixture\n(submit.py → python -m skl.cli)"]
        end

        subgraph Storage["Stage 2: Distributed Storage & Catalog"]
            MINIO["MinIO StatefulSet (4 pods × 64 GiB PVC)\n• bucket: openalex-raw (Bronze)\n• bucket: openalex-lakehouse (Silver/Gold/Evidence)"]
            PG["PostgreSQL 16.9 (5 GiB PVC)\n• db: iceberg (catalog state)\n• db: superset (BI metadata)"]
            REST["Iceberg REST Catalog (:8181)\nS3FileIO → MinIO"]
            PG <--> REST
        end

        subgraph Compute["Stage 3: Distributed Spark on Kubernetes"]
            SILVER["Spark Driver + N Executor Pods\n(Bronze → Silver Normalization)"]
            GOLD["Spark Driver + N Executor Pods\n(Silver → Gold Joins & Graph Marts)"]
            EXP["Spark Driver + N Executor Pods\n(5 Benchmark Suites + Fault Injection)"]
        end

        subgraph Serving["Stage 4: Interactive Serving & BI"]
            TRINO["Trino 476\n(1 Coordinator + 2 Workers, :8080)"]
            SUP["Apache Superset (:8088)\nPort-forwarded to localhost:18088"]
        end
    end

    OA --> ING
    SYN --> ING
    ING -->|"Conditional PUT + SHA-256 + manifest.json"| MINIO
    MINIO -->|"s3a://openalex-raw/<dataset_id>"| SILVER
    SILVER <-->|"DDL + Atomic Snapshot Commit"| REST
    SILVER -->|"Parquet + Iceberg Metadata"| MINIO
    MINIO -->|"Pinned Silver Snapshot IDs"| GOLD
    MINIO -->|"Pinned Silver Snapshot IDs"| EXP
    GOLD <--> REST
    EXP <--> REST
    GOLD -->|"Gold Iceberg Tables + evidence/<run_id>/"| MINIO
    EXP -->|"EXPLAIN FORMATTED + metrics.json + result.json"| MINIO
    REST --> TRINO
    MINIO -->|"Native S3 Parquet Reads"| TRINO
    TRINO --> SUP
```

---

## 3. Stage-by-Stage Runtime Walkthrough

### Stage 0 — Image Build, Cluster Provisioning & Platform Deployment
1. `make cloud-push` (`scripts/cloud.sh push` → `scripts/providers/<provider>/push.sh`): Ensures the container registry exists, builds `minio`, `spark`, and `superset`, pushes them, and writes the unified contract `output/images.env`.
2. `make cloud-up` (`scripts/cloud.sh up` → `scripts/providers/<provider>/up.sh`, e.g., `./scripts/cloud.sh up --trial` for the 12-vCPU GCP Free Trial quota: 3 × n2-standard-4): Provisions the Kubernetes cluster and configures `~/.kube/config`.
3. `make cloud-deploy` (`scripts/cloud.sh deploy` → cloud-agnostic `scripts/kubernetes/deploy.sh --auto-secrets --wait`): Loads `output/images.env`, generates random secrets into `infra/k8s/platform-secrets.local.yaml` if missing, runs a Kustomize image overlay, and waits for `postgres`, `minio`, `iceberg-rest`, `trino-coordinator`, `trino-worker`, and `superset` rollouts.
   - `iceberg-rest` includes an init container (`buckets`) that waits for MinIO and creates `openalex-raw` (with object locking enabled) and `openalex-lakehouse`.
   - `superset` includes init containers (`wait-for-postgres`, `migrate`) that run `superset db upgrade`, `superset init`, and `superset_bootstrap.py`.

### Stage 1 — Deterministic Subset Locking & Bronze Ingestion
- **Planning (`skl plan`):** Reads a recipe (`configs/subset_manifest.json` for ~40 GB, or `configs/scale/05gb.json` / `20gb.json`), queries OpenAlex entity manifests without downloading shard bodies, deterministically ranks keys by `SHA-256(seed, key)`, and writes a locked cohort JSON (`configs/subset.lock.json`, 355 shards / 39.18 GB compressed).
- **Ingestion (`submit.py --locked-manifest ... ingest`):** Mounts the lock file as an immutable Kubernetes `ConfigMap` (`<job>-subset`), streams each object under its pinned ETag, verifies byte length, computes SHA-256, and uploads via conditional PUT into `s3://openalex-raw/<dataset_id>/`.
- **Completion Gate:** Only after all shards succeed does ingestion write the completion manifest. Retries reuse already-archived objects whose identity/checksum matches.

### Stage 2 — Bronze → Silver Normalization (`submit.py <job> silver <dataset> <run_id>`)
- `submit.py` creates a Kubernetes `Job` (`backoffLimit: 0`) running `spark-submit --master k8s://https://kubernetes.default.svc --deploy-mode client`.
- Inside the Job pod, the Spark Driver uses ServiceAccount `skl-spark` to spawn `SKL_EXECUTORS` (default 2) Executor pods from `/opt/skl/executor-template.yaml`.
- `run_silver()` (`src/skl/jobs/pipeline.py`):
  1. Applies `sql/ddl/01_silver.sql` to create the target Iceberg namespace (e.g., `skl_catalog.silver`) and 8 tables.
  2. Reads Bronze gzip JSONL shards with explicit `StructType` schemas (`src/skl/etl/schemas.py`).
  3. Normalizes IDs, deduplicates entities (full profiles take precedence over embedded references), drops invalid/self-loop citations, and performs atomic Iceberg overwrites tagging each snapshot summary with `dataset_id`.
  4. Writes evidence (`subset.json`, `metadata.json`, `spark.json`, formatted plans, `metrics.json`) to `s3://openalex-lakehouse/evidence/<run_id>/`.

### Stage 3 — Silver → Gold Analytics (`submit.py <job> gold <dataset> <run_id>`)
- `run_gold()` pins every Silver table's current Iceberg snapshot ID (failing fast if any table's snapshot does not match `<dataset_id>`).
- Runs the numbered Spark SQL files in `sql/gold/` in filename order (mounted from a per-Job ConfigMap) and materializes the Gold analytical and graph tables; files marked `-- view` stay session-only.
- Records input/output snapshot IDs, `EXPLAIN FORMATTED` plans, stage DAGs, and shuffle/spill telemetry under `s3://openalex-lakehouse/evidence/<run_id>/`.

### Stage 4 — Interactive Serving (Trino + Superset) & Benchmarks
- **Serving:** Trino connects to `iceberg-rest:8181` and reads Parquet directly from `minio:9000` using Trino's native S3 filesystem (`fs.native-s3.enabled=true`). Superset queries Trino (`trino:8080/iceberg/serving`), a schema of views over one Gold cohort set by `scripts/kubernetes/serve.sh <cohort>`, and is accessed locally via `kubectl -n skl-platform port-forward svc/superset 18088:8088`.
- **Benchmarks (`submit.py <job> benchmark <suite> <variant> ...`):** Executes reproducible variants against pinned Silver snapshots, capturing initial & executed `EXPLAIN FORMATTED` plans, task duration percentiles, shuffle/spill metrics, executor removal events (for fault tolerance), and a deterministic 128-bit/decimal `xxhash64` output checksum so cross-variant equivalence is mathematically verified.
- **Aggregation (`experiments/summarize.py`):** Reads completed `evidence/<run_id>/` artifacts from S3/MinIO to produce summary CSVs and comparison plots under `output/report/`.
- **Stretch experiments (`submit.py <job> stretch <suite> ...`):** Run bounded citation PageRank, approximate author counts, or a Trino Parquet Bloom filter comparison from pinned Silver snapshots. PageRank and the Bloom filter experiment publish separate Iceberg tables in `stretch`.
