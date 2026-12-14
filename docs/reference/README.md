# Maintainer Reference

> **Purpose:** The living technical reference of **Scientific Knowledge Lake** for maintainers and AI agents. Read this page first to orient in a minute, and **update the affected documents whenever code, infrastructure, schemas, CLI flags or experiments change**. User-facing guides are listed in [docs/README.md](../README.md).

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

## 2. Document Map

| File | What It Covers | Read When Working On |
| :--- | :--- | :--- |
| [architecture/overview.md](../architecture/overview.md) | Architecture decisions, publication and failure handling, capacity planning. | Design questions, onboarding. |
| [architecture/execution-flow.md](../architecture/execution-flow.md) | End-to-end data flow (OpenAlex → Bronze → Silver → Gold → Trino/Superset), Spark-on-K8s execution, snapshot pinning, failure and idempotency contracts. | Any pipeline feature or debugging. |
| [architecture/infrastructure.md](../architecture/infrastructure.md) | Kubernetes topology, replicas, CPU/RAM requests and limits, PVCs, images, RBAC, Spark pod sizing, provider plugins (`scripts/providers/`). | `infra/`, `scripts/providers/`, `scripts/kubernetes/`, cluster sizing. |
| [architecture/data-model.md](../architecture/data-model.md) | Cohort selection, Silver table contracts, entity relationships. | ETL, schemas, cohort locks. |
| [codebase-map.md](codebase-map.md) | Module-by-module map of `src/skl/`, `scripts/`, `sql/`, `configs/`, `infra/`, `dashboard/`, the `skl` CLI and `SKL_*` variables. | Python code, CLI, scripts, configuration. |
| [data-and-experiments.md](data-and-experiments.md) | Locked cohorts, Silver and Gold schemas, experiment suites and variants, evidence contract. | ETL, SQL, analytics, benchmarks, summaries. |
| [cloud-cost.md](cloud-cost.md) | GCP and AWS pricing per SKU, session cost calculators, Free Trial runway, cost guardrails. | Provisioning, machine types, disks, budgets. |
| [changelog.md](changelog.md) | Reverse-chronological log of architectural, infrastructure, schema and tooling changes. | Recent changes; record your own. |

---

## 3. Mandatory Code-to-Doc Sync Matrix

Whenever you modify files in column 1, update the corresponding document(s) **in the same change** and add an entry to [changelog.md](changelog.md):

| Changed Path(s) | Required Update(s) |
| :--- | :--- |
| `src/skl/cli.py`, `src/skl/config.py`, `src/skl/**` | [codebase-map.md](codebase-map.md) (+ [execution-flow.md](../architecture/execution-flow.md) if the flow changes) |
| `sql/ddl/**`, `sql/gold/**`, `sql/queries/**`, `configs/**`, `src/skl/etl/**`, `src/skl/analytics/**` | [data-and-experiments.md](data-and-experiments.md), [data-model.md](../architecture/data-model.md) |
| `src/skl/benchmarks/**`, `experiments/**` | [data-and-experiments.md](data-and-experiments.md), [run-experiments.md](../guides/run-experiments.md), [results](../results/README.md) when results change |
| `infra/k8s/**`, `infra/images/**`, `infra/compose/**`, `scripts/kubernetes/**` | [infrastructure.md](../architecture/infrastructure.md) (+ [cloud-cost.md](cloud-cost.md) if CPU/RAM/PVC sizes change), the affected [guides](../guides/) |
| `scripts/cloud.sh`, `scripts/lib/**`, `scripts/providers/**`, `scripts/dev/**`, `Makefile` | [infrastructure.md](../architecture/infrastructure.md), [codebase-map.md](codebase-map.md), [cloud-cost.md](cloud-cost.md) |
| `dashboard/superset/**` | [execution-flow.md](../architecture/execution-flow.md), [codebase-map.md](codebase-map.md) |

---

## 4. Non-Negotiable System Invariants

1. **Cloud-Agnostic Core:** Keep `infra/k8s/`, `src/skl/`, `scripts/kubernetes/`, `scripts/lib/`, and `experiments/` 100% free of cloud-vendor coupling. All cloud-specific logic belongs strictly inside `scripts/providers/<provider>/` implementing `scripts/providers/INTERFACE.md`.
2. **Immutable Bronze:** Never overwrite or mutate raw objects in `s3://openalex-raw/<dataset_id>/`. Every cohort is content-addressed with SHA-256 metadata and a completion manifest.
3. **Pinned Snapshots:** Gold jobs and benchmarks must verify that every Silver input table's current Iceberg snapshot matches the requested `dataset_id`, then read via explicit snapshot IDs.
4. **Explicit Schemas & Bounded Driver Memory:** Never use `inferSchema=True` on raw OpenAlex JSONL or `.collect()` / `.toPandas()` on unaggregated DataFrames.
5. **Quality Gate:** Run `make lint && make typecheck && make test` before finalizing any change.
6. **Zero Orphan Cloud Spend:** Pause worker nodes between sessions (`make cloud-pause` — keeps 261 GiB MinIO/Postgres PVCs at `~$0.86/day` on GKE), and tear down completely (`make cloud-down`) when the project phase ends so CSI drivers release all Persistent Volumes.

---
