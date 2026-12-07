# Scientific Knowledge Lake

Scientific Knowledge Lake is a Kubernetes lakehouse for investigating research trends,
collaboration, citation structure, and the cost of distributed joins. It turns OpenAlex JSON Lines
shards into Apache Iceberg tables with Spark, serves interactive queries through Trino, and presents
results in Superset.

The [course specification](docs/BDSP_2026_Scientific_Knowledge_Lake_Spec.pdf) defines the project.
For rapid onboarding and up-to-date technical details, start with the **living system blueprint**
in [docs/system/INDEX.md](docs/system/INDEX.md) (including
[cloud cost estimation](docs/system/cloud-cost-estimation.md)). The original
[architecture](docs/architecture.md), [data model](docs/data-model.md), and
[experiment protocol](docs/experiments-plan.md) remain available alongside it.

## Start the synthetic lab

With Docker, Docker Compose, k3d, and kubectl available, run `make lab`. The lab provisions its
own Kubernetes cluster for Spark and runs MinIO, PostgreSQL, the Iceberg REST catalog, Trino,
and Superset in Docker Compose. It generates a fixed-seed cohort of 16,000 works, publishes it
through Bronze, Silver, and Gold, and verifies the served results.

Open [the local dashboard](http://127.0.0.1:18088/superset/dashboard/scientific-knowledge-lake/).
The administrator credentials and verification receipt live under `output/lab/`. See the
[local lab guide](docs/operations/local-lab.md) for access, resource sizing, and lifecycle commands.

## Repository map

| Path | Contents |
| --- | --- |
| `docs/system/` | Living system reference for engineers & AI agents (flow, codebase map, K8s topology, data/experiments, cloud pricing, changelog) |
| `src/skl/ingestion/` | OpenAlex subset planning, immutable Bronze upload, and synthetic generation |
| `src/skl/etl/`, `src/skl/analytics/`, `src/skl/jobs/` | Spark transformations, Gold analytics, and job orchestration |
| `sql/ddl/`, `sql/queries/`, `dashboard/superset/` | Iceberg schema, Trino queries, and Superset assets |
| `infra/k8s/`, `infra/compose/`, `infra/images/` | Distributed deployment, local lab services, and runtime images |
| `scripts/cloud.sh`, `scripts/lib/`, `scripts/providers/` | Unified cloud interface (`make cloud-*`) and pluggable provider adapters (`gcp/` primary, `aws/` backup) |
| `scripts/kubernetes/`, `scripts/lab/`, `scripts/dev/` | Deployment, job submission, workstation setup, and local verification entry points |
| `configs/`, `experiments/`, `tests/` | Subset recipes, evidence tooling, and automated checks |

The [distributed deployment guide](docs/operations/kubernetes.md) covers the full Kubernetes
topology and the locked OpenAlex cohort. This workflow remains the basis for scale and recovery
measurements.

## Cloud deployment & teammate onboarding (GCP GKE)

The unified cloud interface (`scripts/cloud.sh`, default provider `gcp`) manages container images,
cluster provisioning, pause/resume scaling, and teammate access:

```bash
# Cluster owner (one-time setup & deployment)
./scripts/dev/setup.sh --user
source .venv/bin/activate
gcloud auth login && gcloud config set project <GCP_PROJECT_ID>
make cloud-push
./scripts/cloud.sh up --trial          # quota-safe 3x n2-standard-4 + pd-standard
make cloud-check
make cloud-deploy
source output/images.env
./scripts/kubernetes/verify_cluster.sh --with-fault-test

# Grant least-privilege IAM access to teammates (no Billing/Owner roles)
./scripts/cloud.sh access grant teammate1@gmail.com teammate2@gmail.com
```

**Teammates joining the shared cluster** (no GCP Free Trial or credit card needed — just use the
Gmail granted above):

```bash
./scripts/dev/setup.sh --user
./scripts/cloud.sh join --project <GCP_PROJECT_ID>
source .venv/bin/activate
source output/images.env
```

Between sessions, pause worker nodes to cut compute cost to ~$0.34/day while preserving all MinIO
and PostgreSQL data (`make cloud-pause` / `make cloud-resume`), or tear down completely with
`make cloud-down`. See [docs/system/cloud-cost-estimation.md](docs/system/cloud-cost-estimation.md)
for full SKU pricing.

## Developer checks

Use Python 3.12 and Java 17 for development. The smoke test uses a local Iceberg warehouse, five
synthetic works, and the Spark Iceberg runtime from Maven Central.

```bash
uv venv --python 3.12
source .venv/bin/activate
make install
make lint
make typecheck
make test
make smoke
```

`make smoke` verifies Silver normalization and Gold results, including cross-country and
institutional collaboration, citation edges, benchmark output equality, and partition pruning.

## Evaluate the system

The experiment harness covers [join strategies](experiments/join_strategy/README.md),
[scale-out](experiments/scale_out/README.md), [skew](experiments/skew_mitigation/README.md),
[partitioning](experiments/partitioning/README.md), and
[executor recovery](experiments/fault_tolerance/README.md).
Each run pins Iceberg snapshots and records the subset, effective Spark configuration, formatted
plans, stage DAGs, task metrics, and a deterministic output checksum. The
[experiment protocol](docs/experiments-plan.md) describes how to compare runs and assemble the report.
