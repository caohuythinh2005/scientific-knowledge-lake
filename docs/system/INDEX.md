# System Context Index (Agent Fast-Read Entry Point)

> **Purpose:** This directory (`docs/system/`) is the **living technical blueprint** of **Scientific Knowledge Lake**. Every AI agent and engineer should read this index first to orient in under a minute, and **must update the affected document(s) here whenever code, infrastructure, schemas, CLI flags, or experiments change**.

---

## 1. System at a Glance

| Dimension | Current State |
| :--- | :--- |
| **Mission** | Distributed scholarly metadata lakehouse on OpenAlex (20–60 GB locked cohorts) measuring multi-table distributed joins, skew mitigation, partitioning, scale-out, and executor fault tolerance. |
| **Cloud Interface** | Unified facade `scripts/cloud.sh` (`make cloud-{push,up,deploy,pause,resume,status,down}`, `CLOUD=gcp\|aws`) dispatching dynamically to `scripts/providers/<provider>/` + shared `scripts/lib/common.sh` + unified image contract `output/images.env`. |
| **Primary Cloud** | **Google Cloud Platform (GCP)** — `scripts/providers/gcp/` (Zonal GKE Standard `us-central1-a`, Artifact Registry, PD CSI `standard-rwo`). |
| **Secondary Cloud** | **AWS** — `scripts/providers/aws/` (EKS + ECR + EBS CSI `gp3`), fully isolated behind the provider interface. |
| **Local Dev Stack** | Hybrid local lab (`make lab`): k3d Kubernetes for Spark + Docker Compose for MinIO/Postgres/Iceberg REST/Trino/Superset. |
| **Kubernetes Namespace** | `skl-platform` (all services, jobs, secrets, RBAC). |
| **Storage Layer** | In-cluster **MinIO** (4-pod StatefulSet, S3-compatible) with immutable Bronze (`openalex-raw`) and Lakehouse (`openalex-lakehouse`) buckets. |
| **Table Format & Catalog** | **Apache Iceberg** managed by **Iceberg REST Catalog** (`tabulario/iceberg-rest:1.6.0`) backed by **PostgreSQL 16.9**. |
| **Compute Engine** | **Apache Spark 3.5** using native Kubernetes scheduling (`k8s://https://kubernetes.default.svc`) via `scripts/kubernetes/submit.py`. |
| **Serving & BI** | **Trino 476** (1 Coordinator + 2 Workers) querying Iceberg REST + MinIO; **Apache Superset** querying Trino only. |
| **Languages & Runtime** | Python 3.12 (`src/skl/`), PySpark, SQL (Iceberg DDL + Trino SQL), Bash (`scripts/`, `experiments/`). |

---

## 2. Document Map (`docs/system/`)

Read only the file(s) relevant to your task:

| File | What It Covers | Read When Working On |
| :--- | :--- | :--- |
| [architecture-flow.md](architecture-flow.md) | End-to-end data flow (OpenAlex → Bronze → Silver → Gold → Trino/Superset), Spark-on-K8s execution flow, snapshot pinning, and failure/idempotency contracts. | Any feature, debugging pipeline flow, or onboarding. |
| [codebase-map.md](codebase-map.md) | Complete module-by-module map of `src/skl/`, `scripts/`, `sql/`, `configs/`, `infra/`, `dashboard/`, CLI commands (`skl`), and `SKL_*` environment variables. | Editing Python code, CLI commands, scripts, or configuration. |
| [infrastructure-k8s.md](infrastructure-k8s.md) | Exact Kubernetes topology, pod replicas, CPU/RAM requests & limits, PVCs, container images, RBAC, Spark driver/executor template, and provider plugin architecture (`scripts/providers/`). | Editing `infra/`, `scripts/providers/`, `scripts/kubernetes/`, or sizing clusters. |
| [data-and-experiments.md](data-and-experiments.md) | Locked OpenAlex cohorts (`configs/`), exact Silver (8 tables) & Gold (10 tables) Iceberg schemas/partitioning, all 5 experiment suites & variants, and evidence output contract. | Editing ETL, SQL DDL/queries, analytics, benchmarks, or summarization. |
| [cloud-cost-estimation.md](cloud-cost-estimation.md) | Detailed GCP (`us-central1`) & AWS (`us-east-1`) service pricing per SKU, hourly/session cost calculators across 4 GKE profiles, $300 Free Trial runway, and cost guardrails. | Provisioning clusters, choosing machine types/Spot, scaling disks, or budgeting runs. |
| [changelog.md](changelog.md) | Reverse-chronological log of architectural, infrastructure, schema, and tooling changes. | Checking recent changes or recording your own update. |

---

## 3. Mandatory Code-to-Doc Sync Matrix

Whenever you modify files in column 1, update the corresponding `docs/system/` file(s) **in the same change** and add a bullet to [changelog.md](changelog.md):

| Changed Path(s) | Required `docs/system/` Update(s) |
| :--- | :--- |
| `src/skl/cli.py`, `src/skl/config.py`, `src/skl/**` | [codebase-map.md](codebase-map.md) (+ [architecture-flow.md](architecture-flow.md) if flow changes) |
| `sql/ddl/**`, `sql/queries/**`, `configs/**`, `src/skl/etl/**`, `src/skl/analytics/**` | [data-and-experiments.md](data-and-experiments.md) |
| `src/skl/benchmarks/**`, `experiments/**` | [data-and-experiments.md](data-and-experiments.md) |
| `infra/k8s/**`, `infra/images/**`, `infra/compose/**`, `scripts/kubernetes/**` | [infrastructure-k8s.md](infrastructure-k8s.md) (+ [cloud-cost-estimation.md](cloud-cost-estimation.md) if CPU/RAM/PVC sizes change) |
| `scripts/cloud.sh`, `scripts/lib/**`, `scripts/providers/**`, `scripts/dev/**`, `Makefile` | [infrastructure-k8s.md](infrastructure-k8s.md), [codebase-map.md](codebase-map.md), [cloud-cost-estimation.md](cloud-cost-estimation.md) |
| `dashboard/superset/**` | [architecture-flow.md](architecture-flow.md), [codebase-map.md](codebase-map.md) |

---

## 4. Non-Negotiable System Invariants

1. **Cloud-Agnostic Core:** Keep `infra/k8s/`, `src/skl/`, `scripts/kubernetes/`, `scripts/lib/`, and `experiments/` 100% free of cloud-vendor coupling. All cloud-specific logic belongs strictly inside `scripts/providers/<provider>/` implementing `scripts/providers/INTERFACE.md`.
2. **Immutable Bronze:** Never overwrite or mutate raw objects in `s3://openalex-raw/<dataset_id>/`. Every cohort is content-addressed with SHA-256 metadata and a completion manifest.
3. **Pinned Snapshots:** Gold jobs and benchmarks must verify that every Silver input table's current Iceberg snapshot matches the requested `dataset_id`, then read via explicit snapshot IDs.
4. **Explicit Schemas & Bounded Driver Memory:** Never use `inferSchema=True` on raw OpenAlex JSONL or `.collect()` / `.toPandas()` on unaggregated DataFrames.
5. **Quality Gate:** Run `make lint && make typecheck && make test` before finalizing any change.
6. **Zero Orphan Cloud Spend:** Pause worker nodes between sessions (`make cloud-pause` — keeps 261 GiB MinIO/Postgres PVCs at `~$0.86/day` on GKE), and tear down completely (`make cloud-down`) when the project phase ends so CSI drivers release all Persistent Volumes.

---

## 5. Related Reference Documents

- Official Course Spec: [docs/BDSP_2026_Scientific_Knowledge_Lake_Spec.pdf](../BDSP_2026_Scientific_Knowledge_Lake_Spec.pdf)
- High-Level Architecture ADR: [docs/architecture.md](../architecture.md)
- Data Model Details: [docs/data-model.md](../data-model.md)
- Experiment Protocol: [docs/experiments-plan.md](../experiments-plan.md)
- Team Ownership & Branches: [docs/team-workflow.md](../team-workflow.md)
- Operational Guides: [docs/operations/kubernetes.md](../operations/kubernetes.md), [docs/operations/local-lab.md](../operations/local-lab.md)
