# System Changelog (Living Documentation Sync Log)

> **Rule:** Every code, infrastructure, schema, or experiment change that alters system behavior must append a concise dated entry here and update the relevant document(s) listed in the [maintainer reference](README.md).

---

## 2026-12-14 — Slide additions and analytical findings export
- Added `experiments/analytics/run.sh`: runs every statement of `sql/queries/*.sql` against `iceberg.gold_<cohort>` in the Trino coordinator pod and writes `experiments/analytics/results/gold_<cohort>/*.tsv` for the report. Listed in `docs/guides/run-experiments.md`.
- Slides: new frames for the Silver data model and partition layout, how the Bloom filter and partition evolution suites work, reproduction commands, and the work allocation with AI tool usage. "0 orphan keys" is now stated as referential integrity of authorships.
- Report: chapter 1 names the three dashboard Gold tables and two helper views; chapter 3 adds the open-access status and institution type breakdown from `experiments/eda/results/`.

## 2026-12-14 — Report translated to Vietnamese
- `reports/report/` is now written in Vietnamese (`babel` with the `vietnamese` locale); technical terms stay in English and numbers keep the English format, as in the slides. Cover page, preface, chapters 1–8 and the reference notes were translated; the slides were already in Vietnamese and were rebuilt.
- Removed the leftover local synthetic stretch paragraph and the `reports/figures/bloom_scan.tex` chart (local Trino Bloom scan); the GKE stretch tables remain. The stretch reference now points at `experiments/stretch/results/openalex-summary.md`.
- Chapter 5 states that the partitioning experiment ran only on the 5 GB cohort, before the larger cohorts existed; chapter 6 lists it as a limit and links `docs/guides/run-experiments.md` for the exact commands.
- `reports/README.md` describes the Vietnamese deliverables and drops the obsolete placeholder checklist.

## 2026-12-14 — Documentation published and reorganized
- `docs/` is now tracked; only the course specification PDF stays local (`.gitignore`: `/docs/*.pdf`). The README links that pointed at untracked files now resolve on GitHub.
- New layout: `docs/README.md` (index), `architecture/` (overview, execution flow, data model, infrastructure), `guides/` (local lab, Kubernetes deployment, OpenAlex pipeline, experiments, plans and DAG), `results/`, `team/`, `reference/` (this changelog, maintainer index with the sync matrix, codebase map, data and experiments contract, cloud cost). `docs/system/` and `docs/operations/` were folded into these folders.
- New pages: `guides/run-pipeline.md`, `guides/inspect-plans-and-dag.md` (plan files from MinIO, live Spark UI on port 4040, History Server replay with `SKL_KEEP_SPARK_EVENT_LOGS=true`), `results/README.md`, `team/contributions.md` and `team/ai-usage.md` (drafts for the team to confirm). `guides/run-experiments.md` lists every runner.
- Images shared with the report stay in `reports/figures/` and are linked from the docs. `AGENTS.md` points at `docs/reference/`.
- Corrected stale statements: Gold runs `sql/gold/*.sql` (not `sql/ddl/02_gold.sql`), and the trial profile is 3 × n2-standard-4 (12 vCPU).

## 2026-12-13 — Part 3: citation join and wider skew profile
- Added suite `citation_join` (`experiments/citation_join/run.sh`, `VARIANTS` selects a subset): `work_citations` joined to `works` on both the citing and the cited side, counting citations per topic pair, with `sort_merge`, `shuffle_hash` and `broadcast`. A failed `broadcast` run writes `result.json` with `status: failed` and the error; `experiments/summarize.py` leaves such runs out. Needs a rebuilt Spark image.
- `skew_mitigation` runs also profile `work_id` (authors per work) and `cited_work_id` (citations received), and pin `work_citations` for that.

## 2026-12-11 — Part 3: multi-trial join, skew and scale-out runners
- Added `experiments/lib/trials.sh` and rewrote `experiments/{join_strategy,skew_mitigation,scale_out}/run.sh`: `REPS` rotated rounds, stop on the first failed Job, resume with the same `PREFIX`, and a multi-cohort executor matrix.
- Added `skl benchmark` options `--skew-threshold`, `--skew-factor`, `--advisory-size` (AQE) and `--salt-buckets`; defaults are unchanged. Needs a rebuilt Spark image.
- Benchmarks now wait for all requested executors (up to 300 s) before starting; `experiments/summarize.py` reports `registered_executors` and warns on a shortfall.
- Added `skl benchmark --warmup-runs` (default 0; the Part 3 runners use 2): untimed runs in the same Spark session before the timed one. Results keep both `runtime_seconds` and `cold_runtime_seconds`; do not compare runs with different values.
- Added suite `skew_peers` (`WORKLOAD=peers experiments/skew_mitigation/run.sh`): a join whose cost is dominated by one institution, with `--peer-sample` to bound it.
- Added variant `salted_hot` to `skew_peers`: it finds the institutions holding at least 1% of the links inside the timed query and salts only those, so normal keys are not copied once per salt.
- Added variants `broadcast_hot` (peers of hot institutions joined by broadcast, the rest by sort-merge) and `aqe_raw` (AQE with `spark.shuffle.compress=false`) to `skew_peers`; `VARIANTS` selects a subset in `experiments/skew_mitigation/run.sh`. `spark.json` records `spark.shuffle.compress`.
- Added `tests/unit/test_experiment_runners.py`.

## 2026-12-07 — Pre-Deploy Readiness Check (`make cloud-check`), GKE GAR IAM Binding & Auto-Retry Push Loop
- Added `scripts/providers/gcp/join.sh` (`scripts/cloud.sh join --project <ID>`) for 1-command teammate onboarding (auth, kubeconfig, and automatic latest-tag `output/images.env` sync) and documented cloud workflow in `README.md`.
- Added `scripts/providers/gcp/access.sh` (invoked via `scripts/cloud.sh access grant|revoke|list`) to manage least-privilege teammate Gmail IAM roles (`--level ops|dev`) without granting Billing or Owner access.
- Added `scripts/cloud.sh check` (`make cloud-check`) and `--verify-only` in `providers/{gcp,aws}/push.sh` to validate `output/images.env`, remote registry digests, Kubernetes API reachability, ≥3 Ready nodes, and default StorageClass in one command.
- Updated both `scripts/providers/gcp/push.sh` and `scripts/providers/gcp/up.sh` to idempotently bind `roles/artifactregistry.reader` on the `skl` repository to the GKE node service account (works regardless of whether `push` runs before or after `up`), and improved `skl_wait_platform_ready` in `scripts/lib/common.sh` to dump pod status & warning events on rollout failure.
- Added `skl_push_images_with_retry` to `scripts/lib/common.sh` and wired it into both `scripts/providers/gcp/push.sh` and `scripts/providers/aws/push.sh` (`--max-retries`, default `0` = retry each image until pushed; `--retry-delay`, default `5s`).
- Updated `scripts/providers/gcp/cli.sh` to always link and report `docker-credential-gcloud` alongside `gcloud` and `gke-gcloud-auth-plugin`.

## 2026-12-07 — Verified Free Trial Quota Sizing (`--trial` → `3 × n2-standard-4` + `pd-standard`)
- Audited live GCP Free Trial project quotas (`CPUS_ALL_REGIONS=12`, `N2_CPUS=32`, `E2_CPUS=8`, `IN_USE_ADDRESSES=4`, `SSD_TOTAL_GB=250`, `DISKS_TOTAL_GB=2048`, `PREEMPTIBLE_CPUS=0`).
- Updated `scripts/providers/gcp/up.sh --trial` to provision `3 × n2-standard-4` (12 vCPU / 48 GiB RAM) with `pd-standard` boot disks and automatically switch GKE's default StorageClass to `standard` (`pd-standard`) — avoiding the 250 GB `SSD_TOTAL_GB` limit, fitting 4-executor Spark scale-out alongside Trino, and lowering paused PVC cost to `~$0.35/day`.
- Synced `docs/system/infrastructure-k8s.md` and `docs/system/cloud-cost-estimation.md`.

## 2026-12-07 — Cloud Provider Plugin Architecture (`scripts/providers/`) & Cloud-Agnostic Core Refactor
- **Plugin Interface (`scripts/providers/INTERFACE.md`):**
  - Replaced duplicated `scripts/gcp/` and `scripts/aws/` scripts with modular 5-file provider plugins under `scripts/providers/gcp/` and `scripts/providers/aws/` (`cli.sh`, `push.sh`, `up.sh`, `scale.sh`, `down.sh`).
  - Added `scripts/lib/common.sh` for shared logging, `output/images.env` read/write, random K8s secret generation, and `skl-platform` rollout waits.
  - Upgraded `scripts/cloud.sh` to auto-discover plugins under `scripts/providers/` and dispatch `deploy` directly to the unified cloud-agnostic `scripts/kubernetes/deploy.sh --auto-secrets --wait`.
  - Slimmed `scripts/dev/setup.sh` and `scripts/dev/reset.sh` to delegate provider CLI install/uninstall/status to `scripts/providers/*/cli.sh`.
  - Standardized all 5 `experiments/*/run.sh` harnesses and `scripts/kubernetes/verify_cluster.sh` to source `scripts/lib/common.sh` (`skl_load_images_env`), removing all provider-specific references outside `scripts/providers/`.
  - Updated `Makefile` to expose a single clean `make cloud-{push,up,deploy,pause,resume,status,down}` interface (`CLOUD ?= gcp`) and updated `tests/unit/test_submit.py` to test cloud-neutral & Artifact Registry image URIs.

## 2026-12-07 — Unified Cloud Facade (`scripts/cloud.sh`), Pause/Resume Scaling & 3-Week Cost Plan
- **Unified Cloud Interface:**
  - Added `scripts/cloud.sh` and `make cloud-{push,up,deploy,pause,resume,status,down}` (`CLOUD=gcp|aws`, default `gcp`) as a thin cloud-agnostic facade over `scripts/gcp/` and `scripts/aws/`.
  - Standardized `output/images.env` as the single handoff contract written by both `push_gar.sh` and `push_ecr.sh` and consumed first by `verify_cluster.sh`, `experiments/fault_tolerance/run.sh`, and `deploy_gke.sh`.
- **Pause / Resume Node Scaling:**
  - Added `scripts/gcp/gke_scale.sh` (`make gcp-pause` / `make gcp-resume`) and `scripts/aws/eks_scale.sh` to scale worker nodes `0 ↔ N` while retaining MinIO & Postgres PVCs (~$0.86/day on GKE).
- **Cost Analysis Update:**
  - Added 3-week (21-day) operating cost scenarios (ephemeral vs. 24/7 vs. pause/resume) to `docs/system/cloud-cost-estimation.md`.

## 2026-12-07 — Google Cloud (GKE + Artifact Registry) Migration & Living System Docs
- **Cloud Migration (GCP Primary, AWS Preserved):**
  - Added `scripts/gcp/push_gar.sh`, `scripts/gcp/gke_up.sh` (with `--trial` 8-vCPU `e2-highmem-2` preset and `--spot`), `scripts/gcp/deploy_gke.sh`, and `scripts/gcp/gke_down.sh`.
  - Added `make gcp-push`, `make gcp-up`, `make gcp-deploy`, `make gcp-down` targets in `Makefile`.
  - Updated `scripts/dev/setup.sh` and `scripts/dev/reset.sh` to install/uninstall Google Cloud CLI (`gcloud` + `gke-gcloud-auth-plugin`) by default (`--cloud gcp|aws|all`).
  - Updated `scripts/kubernetes/verify_cluster.sh`, `experiments/fault_tolerance/run.sh`, and `docs/team-workflow.md` to auto-load `output/gcp/images.env` before falling back to `output/aws/images.env`.
- **Living System Context (`docs/system/`):**
  - Created `docs/system/` (`INDEX.md`, `architecture-flow.md`, `codebase-map.md`, `infrastructure-k8s.md`, `data-and-experiments.md`, `cloud-cost-estimation.md`, `changelog.md`) as the fast-read agent knowledge base and GCP/AWS pricing reference.
  - Added mandatory living-documentation sync rules to `AGENTS.md` and linked `docs/system/` from `README.md`.

## 2026-12-06 — Initial AWS EKS Lifecycle, Cluster Verification & Fault Tolerance Harness
- Added `scripts/aws/` (`push_ecr.sh`, `eks_up.sh`, `deploy_eks.sh`, `eks_down.sh`), `infra/aws/storageclass-gp3.yaml`, `scripts/kubernetes/verify_cluster.sh`, `experiments/fault_tolerance/run.sh`, and `docs/team-workflow.md`.
- Core Kubernetes manifests (`infra/k8s/`), Spark/Iceberg ETL & analytics (`src/skl/`), SQL DDLs/queries (`sql/`), locked 39.18 GB OpenAlex manifest (`configs/subset.lock.json`), local synthetic lab (`scripts/lab/`), and Superset dashboard assets established.
