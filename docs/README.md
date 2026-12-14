# Scientific Knowledge Lake Documentation

Scientific Knowledge Lake is a Kubernetes lakehouse that turns OpenAlex scholarly metadata into
Apache Iceberg tables with Spark, serves them through Trino and Superset, and measures how
distributed joins behave under different strategies, data sizes, skew, layouts and executor
failures. The course report and slides are in [`reports/`](../reports/).

![Platform topology on GKE](../reports/figures/gke-topology.png)

## Where to start

| If you want to… | Read |
| --- | --- |
| Understand the system | [Architecture overview](architecture/overview.md), then [Execution flow](architecture/execution-flow.md) |
| Try it on a laptop | [Local synthetic lab](guides/local-lab.md) |
| Rebuild it on Kubernetes | [Deploy on Kubernetes](guides/deploy-kubernetes.md), then [Run the OpenAlex pipeline](guides/run-pipeline.md) |
| Reproduce the measurements | [Run the experiments](guides/run-experiments.md) |
| See query plans and the Spark DAG | [Inspect execution plans and the Spark DAG](guides/inspect-plans-and-dag.md) |
| Read the results | [Results](results/README.md) |
| Know who did what | [Team contributions](team/contributions.md), [Use of AI tools](team/ai-usage.md) |

## Contents

### Architecture

- [Overview](architecture/overview.md): data flow, design decisions, failure handling, capacity planning.
- [Execution flow](architecture/execution-flow.md): stage-by-stage runtime walkthrough from image build to benchmarks.
- [Data model](architecture/data-model.md): deterministic cohort selection, Silver table contracts, entity relationships.
- [Infrastructure](architecture/infrastructure.md): Kubernetes workloads, resource requests and limits, volumes, Spark pod sizing.

### Guides

- [Local synthetic lab](guides/local-lab.md): k3d and Docker Compose with a 16,000-work synthetic cohort.
- [Deploy on Kubernetes](guides/deploy-kubernetes.md): images, secrets, platform rollout and a distributed smoke test.
- [Run the OpenAlex pipeline](guides/run-pipeline.md): Bronze ingestion, Silver, Gold and Superset for each cohort.
- [Run the experiments](guides/run-experiments.md): protocol, runners, evidence and summaries.
- [Inspect execution plans and the Spark DAG](guides/inspect-plans-and-dag.md): plan files, live Spark UI, History Server.
- [Superset dashboard](../dashboard/superset/README.md): dataset and chart definitions, import and checks.

### Results

- [Results summary](results/README.md): Silver profile, join strategies, scale-out, skew, partitioning, fault tolerance, stretch goals.
- [Partitioning on the 5 GB cohort](results/partitioning-5gb.md).

### Team

- [Contributions](team/contributions.md) and [use of AI tools](team/ai-usage.md).
- [Workflow](team/workflow.md): ownership tracks, handoffs and the shared quality gate.

### Reference

- [Maintainer reference](reference/README.md): system at a glance, document map, code-to-doc sync rules.
- [Codebase map](reference/codebase-map.md), [data and experiments contract](reference/data-and-experiments.md),
  [cloud cost](reference/cloud-cost.md), [changelog](reference/changelog.md).

## Conventions

- Documentation is written in English and lives next to the code it describes: each
  `experiments/<suite>/README.md` documents its runner; this folder holds cross-cutting guides.
- Images shared with the report stay in [`reports/figures/`](../reports/figures/) and are linked
  from here, so each image has one copy. Images used only by these pages go in `docs/figures/`.
- The course specification PDF is course material and is not committed (`/docs/*.pdf` is ignored).
