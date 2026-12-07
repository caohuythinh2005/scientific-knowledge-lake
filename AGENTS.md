# AGENTS.md — Engineering & AI Agent Guide

This document defines the architecture, engineering standards, constraints, and operational guidelines for **Scientific Knowledge Lake** (`scientific-knowledge-lake`), a distributed Big Data capstone platform for large-scale scholarly metadata analytics on OpenAlex.

All code, comments, commit messages, SQL scripts, configuration files, and technical documentation in this repository MUST be written in clear, professional **English**.

---

## 1. Project Mission & Non-Negotiable Constraints

**Business Question:** How can a distributed analytical platform efficiently process large-scale scholarly metadata to reveal research trends, collaboration patterns, and citation structure?

**Core Engineering Focus:** Multi-table distributed joins, shuffle behavior, query planning (Spark Catalyst/AQE), data skew mitigation, partitioning trade-offs, scalability, and fault tolerance.

### Hard Requirements (Do Not Violate)
1. **Distributed Deployment:** The platform MUST run on **Kubernetes** or a **cloud distributed environment**. A single-machine Docker Compose setup alone does NOT satisfy the specification.
2. **Reproducible OpenAlex Subset (20–60 GB):** Do NOT attempt to download the full OpenAlex snapshot indiscriminately. Use a documented, deterministic subset-selection strategy (`configs/subset_manifest.json`) preserving cross-entity referential integrity for meaningful multi-table joins.
3. **Minimum Entity Coverage:** Ingest at least **three major OpenAlex entity types** (target: `works`, `authors`, `institutions`, `topics`, `sources`, plus citation/authorship relationships) and resolve nested/multi-valued structures into curated Apache Iceberg tables.
4. **Substantial Distributed Joins & Plan Inspection:** Analytical workloads must execute genuine multi-table distributed joins and graph-like analyses (e.g., institutional collaboration, citation networks). Always capture and analyze Spark physical execution plans (`EXPLAIN FORMATTED` / Spark UI DAGs).
5. **Quantitative System Experiments:** Every architectural claim must be backed by reproducible benchmarks covering:
   - Join strategies (SortMergeJoin vs. BroadcastHashJoin vs. repartitioned/bucketed joins)
   - Data & worker scale-out
   - Data skew detection and mitigation (e.g., key salting, AQE skew join handling)
   - Partitioning layouts (pruning vs. join cost / small-file risk)
   - Fault tolerance (terminating an executor mid-join and documenting recovery)
6. **Immutable Raw Layer:** Never mutate raw OpenAlex payloads stored in the Bronze bucket (`openalex-raw`). All transformations must be reproducible from raw snapshots.

---

## 2. Reference Architecture

```text
OpenAlex Snapshot (S3)
  └──► Downloader (src/skl/ingestion)
        └──► MinIO / S3 Object Storage (Bronze: immutable raw JSONL.gz)
              └──► Apache Spark ETL on Kubernetes (src/skl/etl)
                    └──► Apache Iceberg Tables (Silver: normalized entities & bridges)
                          └──► Apache Spark Analytics (src/skl/analytics)
                                └──► Apache Iceberg Tables (Gold: marts & graph edges)
                                      └──► Trino Interactive SQL (sql/queries)
                                            └──► Apache Superset Dashboard (dashboard/superset)
```

---

## 3. Repository Layout

| Path | Responsibility |
| :--- | :--- |
| `docs/system/` | **Living system knowledge base for AI agents & engineers** (`INDEX.md`, `architecture-flow.md`, `codebase-map.md`, `infrastructure-k8s.md`, `data-and-experiments.md`, `cloud-cost-estimation.md`, `changelog.md`). |
| `docs/` | Official specification PDF (`BDSP_2026_Scientific_Knowledge_Lake_Spec.pdf`), architecture ADRs, data model, experiment protocol, operations guides, and team workflow. |
| `infra/k8s/` | Cloud-agnostic Kubernetes manifests (namespace `skl-platform`, MinIO, PostgreSQL, Iceberg REST catalog, Spark RBAC, Trino, Superset). |
| `infra/images/` | Custom container Dockerfiles (`minio`, `spark`, `superset`). |
| `infra/compose/`, `infra/aws/` | Local lab Docker Compose services and AWS StorageClass manifest. |
| `scripts/cloud.sh`, `scripts/lib/`, `scripts/providers/` | Unified cloud interface (`make cloud-*`), shared shell library, and pluggable cloud adapters (`gcp/` primary, `aws/` backup). |
| `scripts/kubernetes/`, `scripts/dev/`, `scripts/lab/` | Cloud-agnostic Kubernetes deployment/submission (`submit.py`, `deploy.sh`, `verify_cluster.sh`), workstation bootstrap, and local k3d lab. |
| `src/skl/ingestion/` | Deterministic OpenAlex snapshot subset downloaders, manifest validators, and synthetic generators. |
| `src/skl/etl/` | Spark jobs transforming Bronze raw JSONL into curated Silver Iceberg tables. |
| `src/skl/analytics/` | Distributed Spark SQL / DataFrame jobs computing Gold tables, multi-table joins, and graph-like metrics. |
| `src/skl/jobs/`, `src/skl/benchmarks/` | Pipeline orchestration (`run_silver`, `run_gold`), 5 benchmark suites, and executor fault injection. |
| `src/skl/utils/` | Shared `SparkSession` factory, metrics capture, Iceberg table/snapshot helpers, and evidence writers. |
| `sql/ddl/` | Versioned Apache Iceberg DDL scripts for Silver (`01_silver.sql`) and Gold (`02_gold.sql`) namespaces. |
| `sql/queries/` | Interactive Trino SQL queries backing analytics and Superset charts. |
| `experiments/` | Reproducible benchmark harnesses, configs, execution plans, and summary results (`join_strategy/`, `skew_mitigation/`, `partitioning/`, `scale_out/`, `fault_tolerance/`). |
| `dashboard/superset/` | Exported Apache Superset datasets, charts, and dashboard definitions. |
| `tests/` | Unit tests (`tests/unit/`) and integration tests (`tests/integration/`). |

### Living System Documentation Protocol (`docs/system/`)
1. **Fast Orientation First:** At the start of any non-trivial task, read `docs/system/INDEX.md` and only the specific `docs/system/*.md` document(s) relevant to your change before scanning the repository.
2. **Mandatory Sync on Change:** Whenever you modify code, CLI options, `SKL_*` settings, Kubernetes manifests, cloud providers (`scripts/providers/`, `scripts/cloud.sh`), SQL schemas, or experiments, you **MUST** update the corresponding file(s) in `docs/system/` (following the sync matrix in `docs/system/INDEX.md`) and append an entry to `docs/system/changelog.md` in the same change.
3. **Keep Cost Estimates Current:** Any change to default cluster node count, machine type, disk/PVC sizes, or cloud services must be reflected in `docs/system/cloud-cost-estimation.md`.

---

## 4. Coding & Engineering Standards

### Python
- **Version:** Python 3.11+.
- **Typing:** All public functions and methods must include full type annotations and pass `mypy src`.
- **Style & Linting:** Format and lint with `ruff` (`make lint`, `make format`). Line length limit is 100 characters.
- **Configuration:** Never hardcode credentials, S3 endpoints, or cluster URIs. Load all runtime settings through `skl.config.Settings` (`SKL_*` environment variables).
- **Logging:** Use `structlog` (or standard `logging` with structured key-value context) rather than bare `print()` calls in library/job code.

### Apache Spark & Iceberg
- **Explicit Schemas:** Never use `inferSchema=True` on raw OpenAlex JSONL datasets in production ETL jobs. Define explicit `StructType` schemas under `src/skl/etl/`.
- **Session Factory:** Always construct `SparkSession` via `skl.utils.spark_session.build_spark_session()` so Iceberg catalog, S3A, and experiment overrides remain consistent.
- **Idempotency:** Iceberg writes must be idempotent (e.g., `overwritePartitions()`, `MERGE INTO`, or atomic `replaceTable` where appropriate).
- **Avoid Driver OOM:** Never call `.collect()` or `.toPandas()` on unaggregated or large DataFrames.
- **Execution Plan Capture:** For every major join or experiment job, persist `df.explain(mode="formatted")` output alongside runtime and shuffle metrics.

### SQL (Iceberg DDL & Trino)
- Use lowercase `snake_case` for table and column names.
- Explicitly qualify table references (`<catalog>.<schema>.<table>` or `<schema>.<table>`).
- Avoid `SELECT *` in production ETL or serving queries.

### Kubernetes & Infrastructure
- Keep Kubernetes manifests declarative, idempotent, and scoped to the `skl-platform` namespace.
- Store credentials in Kubernetes `Secret` templates (never commit real secrets; commit `.example` or sealed templates only).
- Define explicit CPU/memory `requests` and `limits` for Spark driver/executor pods, Trino workers, and MinIO so scalability and fault-tolerance benchmarks are controlled and repeatable.

---

## 5. Experimentation & Verification Protocol

When implementing or modifying any experiment under `experiments/`:
1. **Reproducibility First:** Record the exact dataset subset manifest, Iceberg snapshot ID, Spark configuration, worker count, and pod resource limits in a metadata JSON file for each run.
2. **Evidence Collection:** Capture:
   - Wall-clock runtime (seconds)
   - Shuffle read/write bytes and spill metrics (memory/disk)
   - Input rows/bytes scanned and partition pruning statistics
   - Spark physical execution plan (`formatted`)
3. **Clean Artifacts:** Commit experiment scripts, aggregated CSV/JSON result summaries, execution plan excerpts, and generated charts. Do NOT commit multi-gigabyte raw data or temporary logs (ignored via `.gitignore`).
4. **Verification Gate:** Before finalizing any code change, run:
   ```bash
   make lint
   make typecheck
   make test
   ```

---

## 6. Evaluation Alignment Reference

All architectural and implementation priorities should align with the course grading weights:

| Evaluation Criterion | Weight | Primary Repository Artifacts |
| :--- | :---: | :--- |
| Large-scale joins | 20% | `src/skl/analytics/`, `experiments/join_strategy/` |
| Data/model design | 15% | `docs/data-model.md`, `sql/ddl/`, `src/skl/etl/` |
| Analytical quality | 15% | `src/skl/analytics/`, `sql/queries/` |
| Execution-plan / performance analysis | 15% | `experiments/`, captured Spark DAGs & `EXPLAIN FORMATTED` |
| Scalability, skew & fault-tolerance experiments | 15% | `experiments/scale_out/`, `experiments/skew_mitigation/`, `experiments/fault_tolerance/` |
| Distributed storage | 10% | `infra/k8s/minio/`, `infra/k8s/iceberg-catalog/`, `experiments/partitioning/` |
| Dashboard | 5% | `dashboard/superset/` |
| Report, reproducibility & presentation | 5% | `README.md`, `docs/`, reproducible `infra/` and `Makefile` |

---

## 7. Git & Collaboration Workflow

- **Branching:** Use descriptive feature branches (`feat/bronze-ingestion`, `feat/silver-iceberg-etl`, `exp/join-strategy-benchmark`, `infra/k8s-spark-operator`).
- **Commit Messages:** Follow Conventional Commits (`feat:`, `fix:`, `docs:`, `infra:`, `exp:`, `refactor:`, `test:`).
- **Scope Discipline:** Keep commits focused and atomic. Never commit `.env`, credentials, raw `.jsonl.gz` archives, or local Spark warehouses.
