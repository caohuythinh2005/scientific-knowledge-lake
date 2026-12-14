# Scientific Knowledge Lake

Scientific Knowledge Lake is a Kubernetes lakehouse for investigating research trends,
collaboration, citation structure, and the cost of distributed joins. It turns OpenAlex JSON Lines
shards into Apache Iceberg tables with Spark, serves interactive queries through Trino, and presents
results in Superset.

The project answers Project 4 of the course IT4931 *Big Data Storage and Processing* (HUST,
2026). Start with the [documentation](docs/README.md): [architecture](docs/architecture/overview.md),
[data model](docs/architecture/data-model.md), step-by-step guides to
[rebuild the pipeline](docs/guides/run-pipeline.md) and
[reproduce the experiments](docs/guides/run-experiments.md), how to
[inspect plans and the Spark DAG](docs/guides/inspect-plans-and-dag.md), and the
[results](docs/results/README.md). The report and slides are in [reports/](reports/), and the
[team contributions](docs/team/contributions.md) and [use of AI tools](docs/team/ai-usage.md)
are documented.

## Start the synthetic lab

With Docker, Docker Compose, k3d, and kubectl available, run `make lab`. The lab provisions its
own Kubernetes cluster for Spark and runs MinIO, PostgreSQL, the Iceberg REST catalog, Trino,
and Superset in Docker Compose. It generates a fixed-seed cohort of 16,000 works, publishes it
through Bronze, Silver, and Gold, and verifies the served results.

Open [the local dashboard](http://127.0.0.1:18088/superset/dashboard/scientific-knowledge-lake/).
The administrator credentials and verification receipt live under `output/lab/`. See the
[local lab guide](docs/guides/local-lab.md) for access, resource sizing, and lifecycle commands.

## Repository map

| Path | Contents |
| --- | --- |
| `docs/` | Architecture, guides, results, team contributions and the maintainer reference |
| `reports/` | Course report and defense slides (LaTeX sources, figures and PDFs) |
| `src/skl/ingestion/` | OpenAlex subset planning, immutable Bronze upload, and synthetic generation |
| `src/skl/etl/`, `src/skl/analytics/`, `src/skl/jobs/` | Spark transformations, Gold analytics, and job orchestration |
| `sql/ddl/`, `sql/gold/`, `sql/queries/`, `dashboard/superset/` | Silver schema, Gold Spark SQL, Trino queries over `iceberg.serving`, and Superset assets |
| `infra/k8s/`, `infra/compose/`, `infra/images/` | Distributed deployment, local lab services, and runtime images |
| `scripts/cloud.sh`, `scripts/lib/`, `scripts/providers/` | Unified cloud interface (`make cloud-*`) and pluggable provider adapters (`gcp/` primary, `aws/` backup) |
| `scripts/kubernetes/`, `scripts/lab/`, `scripts/dev/` | Deployment, job submission, workstation setup, and local verification entry points |
| `configs/`, `experiments/`, `tests/` | Subset recipes, evidence tooling, and automated checks |

The [distributed deployment guide](docs/guides/deploy-kubernetes.md) covers the full Kubernetes
topology, and [Run the OpenAlex pipeline](docs/guides/run-pipeline.md) rebuilds every cohort from
its lock. This workflow is the basis for the scale and recovery measurements.

## Cloud deployment & teammate onboarding (GCP GKE)

The unified cloud interface (`scripts/cloud.sh`, default provider `gcp`) manages container images,
cluster provisioning, pause/resume scaling, and teammate access:

To save the GCP project for this checkout, copy [the example](configs/gcp.env.example) once
and set `GCP_PROJECT` in the local copy:

```bash
cp configs/gcp.env.example configs/gcp.local.env
```

The local file is Git-ignored. Provider scripts use the first configured project in this
order: `--project`, exported `GCP_PROJECT`, the local file, and the active gcloud project.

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
`make cloud-down`. See [cloud cost](docs/reference/cloud-cost.md)
for full SKU pricing.

### Publish Silver and Gold for existing OpenAlex cohorts

```bash
./scripts/providers/gcp/run-silver.sh all --dry-run
./scripts/providers/gcp/run-gold.sh all --dry-run
./scripts/providers/gcp/update-spark.sh          # only after changing src/skl or the Spark Dockerfile
./scripts/providers/gcp/run-gold.sh all --resume
```

Name one or more cohorts instead of `all`, for example `run-gold.sh 05gb 39gb`. Each cohort is a
lock file `configs/scale/<name>.lock.json` (`05gb`, `20gb`, `39gb`); its dataset ID is derived from
the lock content and it publishes to `silver_<name>` and `gold_<name>`. Add a lock file to add a
cohort. The runner connects to the existing
GKE cluster and uses the Spark image last published by `update-spark.sh` or `make cloud-push`,
whichever is newer. It checks for each cohort's manifest in the
shared Bronze bucket, then checks the current Iceberg snapshots against the dataset ID.
It skips complete stages, waits for existing matching Jobs, and submits any missing jobs in
order. It stops if a target table or active Job belongs to a different dataset. The dry run
uses an active cluster and performs read-only checks. The live run can resume a paused node
pool when requested.

Completed stages appear in green in an interactive terminal. The waiting line shows elapsed
time and the most recent Kubernetes pod count. Set `SKL_KUBE_POLL_SECONDS` to change how
often the runner polls the API. Closing the terminal leaves submitted Spark jobs running on
Kubernetes. Rerun the same command to reconnect and submit any remaining jobs.

Gold discovers the numbered Spark SQL files in `sql/gold/` in filename order. Add a file such
as `90_work_count.sql` with `SELECT count(*) AS work_count FROM silver_works` to publish a
`work_count` table. Filename order resolves dependencies on earlier outputs. A line
`-- view` makes a definition session-only. A line such as `-- partition-by: publication_year`
sets the layout for a new Iceberg table. Silver inputs use the `silver_<table>` names and
read pinned snapshots.

Run `update-spark.sh` once to publish a Spark image with the SQL runner. After that, adding SQL files
does not require rebuilding the image. The Gold Bash runner mounts the definitions in each
Spark driver Job through an immutable ConfigMap. The Spark runner reuses table snapshots
whose Silver inputs and ordered SQL definitions match.

### Serve one cohort to Superset and Trino

```bash
./scripts/providers/gcp/superset.sh 39gb   # serve 39gb, import the dashboard, open it
./scripts/providers/gcp/superset.sh 05gb   # switch the dashboard to another cohort
```

The cohort is required; names are the lock files in `configs/scale/`. Each run points
`iceberg.serving` at that cohort's Gold tables (`scripts/providers/gcp/serve.sh`, which checks
that every table belongs to the cohort's dataset and never writes Silver or Gold), imports
`dashboard/superset/export` with overwrite, and forwards Superset to localhost. Superset and the
queries in `sql/queries/` read only `iceberg.serving`;
`SELECT * FROM iceberg.serving.serving_cohort` shows the cohort being served.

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
[executor recovery](experiments/fault_tolerance/README.md). Run executor-loss trials on the
OpenAlex cohorts with `./scripts/providers/gcp/run-fault-tolerance.sh all`.
Each run pins Iceberg snapshots and records the subset, effective Spark configuration, formatted
plans, stage DAGs, task metrics, and a deterministic output checksum. [Run the experiments](docs/guides/run-experiments.md) lists every runner and the protocol, and
[Inspect execution plans and the Spark DAG](docs/guides/inspect-plans-and-dag.md) shows how to read
the recorded plans, open the live Spark UI, or replay a finished run in the Spark History Server.
The measured results are summarized in [docs/results](docs/results/README.md).
