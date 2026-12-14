# Team Ownership & Contribution Workflow

See [contributions](contributions.md) for the final ownership of each part. This document defines the three-member division of work, repository ownership boundaries,
and handoff interfaces so every team member can contribute cleanly on separate branches
without merge conflicts.

---

## 1. Ownership Matrix

| Track | Scope | Primary Files | Suggested Branch |
| :--- | :--- | :--- | :--- |
| **Part 1 — Distributed Infra, Ingestion & Fault Tolerance** | Workstation/Cloud CLI bootstrap, unified cloud interface (`scripts/cloud.sh`, `scripts/providers/`), Kubernetes platform manifests, OpenAlex subset locking & immutable Bronze ingestion, synthetic cluster verification, and executor-loss fault tolerance. | `infra/`, `scripts/cloud.sh`, `scripts/lib/`, `scripts/providers/`, `scripts/dev/`, `scripts/kubernetes/`, `src/skl/ingestion/`, `src/skl/benchmarks/fault.py`, `experiments/fault_tolerance/`, `tests/unit/test_subset.py`, `tests/unit/test_fault_tolerance.py`, `tests/unit/test_submit.py`, `tests/unit/test_manifests.py` | `feat/infra-ingestion-fault` |
| **Part 2 — Data Model, 5 GB Cohort & Serving** | 5 GB cohort preparation (`configs/scale/05gb.json`), Silver/Gold Iceberg schemas & ETL scripts, partitioning layout benchmarks, Trino SQL queries, and Superset dashboard validation. | `configs/scale/05gb.json`, `sql/ddl/`, `sql/queries/`, `src/skl/etl/`, `src/skl/analytics/`, `experiments/partitioning/`, `dashboard/superset/`, `docs/data-model.md` | `feat/data-model-5gb` |
| **Part 3 — Spark Joins, Skew Mitigation & Scale-Out** | Join strategy comparisons (`SortMergeJoin` vs. `BroadcastHashJoin` vs. `Repartition`), skew profiling & mitigation (AQE / key salting), 5/20/40 GB × 1/2/4 executor scaling matrix, Spark physical plan analysis, and result summarization. | `experiments/join_strategy/`, `experiments/skew_mitigation/`, `experiments/scale_out/`, `experiments/summarize.py`, `src/skl/benchmarks/workloads.py`, `docs/experiments-plan.md` | `exp/spark-joins-skew-scale` |

---

## 2. Handoff Interfaces Between Tracks

### Part 1 → Part 2 & Part 3
After deploying the cluster (`make cloud-push && make cloud-up && make cloud-deploy`), Part 1 runs:
```bash
scripts/kubernetes/verify_cluster.sh --with-fault-test
```
This validates MinIO, PostgreSQL, Iceberg REST, Trino, Superset, Spark on Kubernetes,
synthetic Bronze/Silver/Gold execution, and 1-trial fault recovery, and writes:
- `output/images.env` (unified contract written by `make cloud-push`)
- `output/kubernetes/last-dataset.env` (`SKL_DATASET_ID`, `SKL_SILVER_NAMESPACE`, `SKL_GOLD_NAMESPACE`)

Between working sessions, pause worker nodes to save compute spend while preserving MinIO/Postgres data:
```bash
make cloud-pause     # scale nodes to 0 (~$0.34/day for 261 GiB pd-standard PVCs on GKE)
make cloud-resume    # restore nodes & wait for pods Ready (~2 minutes)
```

Grant or revoke shared GCP cluster access for teammates via their Gmail (no Billing/Owner access):
```bash
./scripts/cloud.sh access grant member2@gmail.com member3@gmail.com
./scripts/cloud.sh access list
```
Teammates connect in two commands (no GCP billing account or credit card required):
```bash
./scripts/dev/setup.sh --user
./scripts/cloud.sh join --project <GCP_PROJECT_ID>
```

Part 1 also runs full fault-tolerance trials via:
```bash
experiments/fault_tolerance/run.sh --dataset "$SKL_DATASET_ID" --trials 3 --summarize
```

### Part 2 Contributions (Starter Scaffold Ready)
`experiments/partitioning/run.sh` is intentionally minimal so Member 2 can own and commit:
1. Automated 5 GB cohort lock, ingestion, and Silver/Gold ETL scripts (`configs/scale/05gb.json` → `silver_05gb` / `gold_05gb`).
2. Data-quality & referential-integrity validation scripts across Bronze → Silver → Gold Iceberg tables.
3. Expanded partitioning layout comparisons (file counts < 32 MiB, partition pruning ratios, Trino `EXPLAIN ANALYZE` latency).
4. Dashboard verification & exported Superset screenshots/artifacts.

### Part 3 Contributions (Starter Scaffolds Ready)
`experiments/join_strategy/run.sh`, `experiments/skew_mitigation/run.sh`, and `experiments/scale_out/run.sh`
are intentionally minimal so Member 3 can own and commit:
1. Multi-trial interleaved execution harnesses (warm-up + ≥3 measured repetitions per variant).
2. Spark Catalyst / AQE physical execution plan (`EXPLAIN FORMATTED`) & DAG comparison notebooks/scripts.
3. Skew sensitivity tuning (AQE advisory partition size, skew factor, salt bucket count) and heavy-key visual analysis.
4. Full 5/20/40 GB × 1/2/4 executor strong & weak scaling matrices with speedup and efficiency plots.

---

## 3. Shared Quality Gate

Before opening a pull request from any track, verify:
```bash
source .venv/bin/activate
make lint
make typecheck
make test
```
