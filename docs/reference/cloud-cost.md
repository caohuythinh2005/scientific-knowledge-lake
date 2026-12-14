# Cloud Cost Estimation & Budget Guardrails

> **Living Doc:** Update this file whenever default machine types, node counts, disk sizes, region, or cloud provider scripts change.
>
> **Reference Region:** `us-central1` (Iowa, GCP — zone `us-central1-a`) vs. `us-east-1` (AWS comparison).
> **Active Free Trial Balance:** **$300.00 USD** (~**₫7,750,351 VND** at `~25,834 VND/USD`, valid 90 days, auto-stops when exhausted unless manually upgraded).
> **Pricing Basis:** Public list rates as of late 2026 (Spot prices fluctuate dynamically by zone capacity; verify exact live billing in [Google Cloud Billing](https://console.cloud.google.com/billing)).

---

## 1. Per-SKU Unit Pricing Breakdown (GCP — `us-central1`)

| Service / Resource | SKU / Tier | Unit Rate (USD) | Our Default Allocation | Effective Cost |
| :--- | :--- | :--- | :--- | :--- |
| **GKE Control Plane (Zonal)** | Standard Zonal cluster (`us-central1-a`) | `$0.10 / hr` list; **`$74.40/mo` Free Tier credit** (covers 1 zonal cluster 100%) | 1 zonal cluster (`skl-gke`) | **`$0.0000 / hr`** |
| **GKE Control Plane (Regional — AVOID)** | Regional cluster (3 zones) | `$0.10 / hr` (NOT covered by Free Tier) + **3× node count** | *Do not use* | `$0.10/hr` + 3× VMs |
| **Worker VM: `e2-standard-4`** | 4 vCPU, 16 GiB RAM (On-Demand) | `$0.1340 / node-hr` | 4 nodes (16 vCPU / 64 GiB) | **`$0.5360 / hr`** |
| **Worker VM: `e2-standard-4` (Spot)** | 4 vCPU, 16 GiB RAM (Spot VM) | `~$0.0780 / node-hr` (`$0.076–$0.080`) | 4 nodes (16 vCPU / 64 GiB) | **`~$0.3120 / hr`** |
| **Worker VM: `e2-highmem-2` (`--trial`)** | 2 vCPU, 16 GiB RAM (On-Demand) | `$0.0904 / node-hr` | 4 nodes (8 vCPU / 64 GiB) | **`$0.3616 / hr`** |
| **Worker VM: `e2-highmem-2` (`--trial --spot`)** | 2 vCPU, 16 GiB RAM (Spot VM) | `~$0.0530 / node-hr` (`$0.052–$0.054`) | 4 nodes (8 vCPU / 64 GiB) | **`~$0.2120 / hr`** |
| **Worker VM: `n2-standard-4` (`--trial`)** | 4 vCPU, 16 GiB RAM (On-Demand — fits `N2_CPUS=32`, `CPUS_ALL_REGIONS=12`) | `$0.1942 / node-hr` | 3 nodes (12 vCPU / 48 GiB) | **`$0.5826 / hr`** |
| **Persistent Disks (`pd-standard` — `--trial`)** | Standard HDD (`standard` StorageClass; uses `DISKS_TOTAL_GB=2048`, **0 GB** of `SSD_TOTAL_GB=250`) | `$0.04 / GiB-month` (`$0.000055 / GiB-hr`) | `3×80` boot + `4×64` MinIO + `5` Postgres = **`501 GiB`** | **`$0.0275 / hr`** (**`$0.35 / day`** paused for 261 GiB PVCs!) |
| **Persistent Disks (`pd-balanced` / `standard-rwo`)** | Balanced SSD (requires `SSD_TOTAL_GB ≥ 600`) | `$0.10 / GiB-month` (`$0.000137 / GiB-hr`) | `4×80` boot + `4×64` MinIO + `5` Postgres = **`581 GiB`** | **`$0.0796 / hr`** (`$58.10 / mo` if 24/7) |
| **Expanded MinIO Disks (optional)** | If MinIO raised to `4×128 GiB` (`512 GiB` nominal) | `$0.10 / GiB-month` | `320 + 512 + 5` = **`837 GiB`** | **`$0.1147 / hr`** (`$83.70 / mo` if 24/7) |
| **External IPv4 (Public GKE Nodes)** | In-use ephemeral IPv4 per worker node | `$0.0050 / IP-hr` | 4 worker nodes | **`$0.0200 / hr`** |
| **Artifact Registry Storage** | `us-central1-docker.pkg.dev` | First `0.5 GB` free, then `$0.10 / GB-month` | ~4.0 GB (3 SKL images, 1–2 tags) | **`~$0.35 / month`** |
| **Artifact Registry → GKE Pull** | Same-region (`us-central1` → `us-central1-a`) | `$0.00 / GB` | All image pulls | **`$0.00`** |
| **Network Ingress (OpenAlex S3 → GKE)** | Inbound internet traffic to GCP | `$0.00 / GB` | 39.18 GB OpenAlex download | **`$0.00`** |
| **Intra-Zone Traffic (MinIO ↔ Spark ↔ Trino)** | Traffic inside `us-central1-a` | `$0.00 / GB` | All shuffles & S3 reads/writes | **`$0.00`** |
| **Internet Egress (GKE → Local PC)** | Premium Tier outbound to internet | `$0.12 / GB` | Evidence JSON/CSV + Superset UI (<1 GB) | **`<$0.15` total** |
| **Cloud Logging (Default GKE Logs)** | First `50 GiB/month` free per project | `$0.00` within free tier | ~2–5 GiB/month | **`$0.00`** |

---

## 2. Total Hourly Cluster Cost by Deployment Profile

All profiles below include **4 nodes + 581 GiB `pd-balanced` disks (`$0.080/hr`) + 4 IPv4s (`$0.020/hr`) + `$0.00` Zonal GKE control plane**:

| Profile | Command | Cluster Spec | Total Cost / Hour | Cost / Hour (VND) | 4-Hour Session | Paused Cost / Day | $300 Credit Runway |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| **P1: Free Trial Quota-Safe (RECOMMENDED)** | `./scripts/cloud.sh up --trial` | 3× `n2-standard-4` On-Demand (12 vCPU / 48 GiB) + `pd-standard` | **`~$0.625 / hr`** | ~16,100 đ | **$2.50** | **`$0.35 / day`** (~9k đ) | ~480 active hrs (~120 sessions) |
| **P2: Standard 16-vCPU Spot** *(needs upgraded quota)* | `./scripts/cloud.sh up --spot` | 4× `e2-standard-4` Spot (16 vCPU / 64 GiB) + `pd-balanced` | **`~$0.41 / hr`** | ~10,600 đ | **$1.65** | `$0.86 / day` (~22k đ) | ~730 active hrs (~182 sessions) |
| **P3: Standard 16-vCPU On-Demand** *(needs upgraded quota)* | `make cloud-up` | 4× `e2-standard-4` (16 vCPU / 64 GiB) + `pd-balanced` | **`~$0.64 / hr`** | ~16,500 đ | **$2.54** | `$0.86 / day` (~22k đ) | ~470 active hrs (~117 sessions) |

> **When to use Spot vs. On-Demand:**
> - Use **Spot (`--spot`)** for infrastructure testing, image debugging, Bronze ingestion, and exploratory ETL (~35–45% cheaper).
> - Use **On-Demand** for **final measured benchmarks** (`join_strategy`, `scale_out`, `skew_mitigation`, `partitioning`, `fault_tolerance`) so unexpected VM preemption never contaminates wall-clock timings or fault-injection results.

---

## 3. GCP vs. AWS Cost Comparison (Equivalent 16 vCPU / 64 GiB Cluster)

| Cost Component | GCP Zonal GKE (`4 × e2-standard-4`) | AWS EKS (`4 × m6i.xlarge`, `us-east-1`) |
| :--- | :---: | :---: |
| Control Plane | **`$0.00 / hr`** (Free Tier zonal) | `$0.100 / hr` |
| 4 Worker VMs (On-Demand / Spot) | `$0.536` / `~$0.312 / hr` | `$0.768` / `~$0.300 / hr` |
| 581 GiB Storage (`pd-balanced` vs. `gp3`) | `$0.080 / hr` | `$0.064 / hr` |
| Networking / Public IPv4 / NAT Gateway | `$0.020 / hr` (no NAT GW needed) | `~$0.065 / hr` (NAT GW `$0.045/hr` + IPv4) |
| **Total On-Demand** | **`~$0.64 / hr`** | **`~$1.00 / hr`** |
| **Total Spot** | **`~$0.41 / hr`** | **`~$0.53 / hr`** |
| **Savings on GCP** | **~36% cheaper On-Demand / ~23% cheaper Spot** | — |

---

## 4. Three-Week (21-Day) Capstone Cost Scenarios on GCP

Comparing real operating patterns over a **3-week (21-day / 504-hour)** project timeline against the **$300 (`₫7,750,351`)** Free Trial credit:

| Scenario (21 Days) | Operating Pattern | Breakdown | Total 3-Week Cost | Remaining Credit |
| :--- | :--- | :--- | :---: | :---: |
| **A. Ephemeral Tear-Down (`make cloud-down`)** | ~4 hrs/day × 21 days (84 active hrs), mix of `--trial --spot` + On-Demand | Compute + disks only while active + Artifact Registry | **`~$35 – $45`** (~0.9–1.15M đ) | **~85% left** *(re-ingests 39 GB on each rebuild)* |
| **B1. Always-On 24/7 (`--trial --spot`)** | 4× `e2-highmem-2` Spot running 504 hrs straight | `504 hrs × $0.31/hr` | **`~$156`** (~4.0M đ) | **~48% left** *(Spot preemption risk during jobs)* |
| **B2. Always-On 24/7 (`--trial` On-Demand)** | 4× `e2-highmem-2` On-Demand running 504 hrs straight | `504 hrs × $0.46/hr` | **`~$232`** (~6.0M đ) | **~23% left** |
| **B3. Always-On 24/7 (Standard 16 vCPU)** | 4× `e2-standard-4` On-Demand running 504 hrs straight | `504 hrs × $0.64/hr` | **`~$322`** (~8.3M đ) | **EXCEEDS $300** *(exhausts credit on Day 19!)* |
| **C. RECOMMENDED — Pause to 0 Nodes (`make cloud-pause` / `resume`)** | Keep 261 GiB MinIO/Postgres PVCs 24/7 (`$0.036/hr` = `$0.86/day` × 21 = `$18`) + run 4 worker nodes ~4–5 hrs/day (~90 hrs) | `$18` PVC retention + `$38–$54` active compute (8 or 16 vCPU On-Demand) + `$0.35` GAR | **`~$56 – $72`** (~1.45–1.85M đ) | **~76–81% left — keeps 39 GB OpenAlex & Superset intact, ~2 min resume!** |

### Projected Full-Capstone Phase Breakdown (Scenario C / Hybrid)

| Phase | Recommended Profile | Est. Active Hours | Est. Cost (USD) | Est. Cost (VND) |
| :--- | :--- | :---: | :---: | :---: |
| 1. Setup, synthetic `verify_cluster.sh`, & fault-tolerance dev | P1 (`--trial --spot`) | 10 hrs | `$3.10` | ~80,000 đ |
| 2. 5 GB cohort ETL, partitioning study, Trino + Superset QA | P2 (`--trial` On-Demand) | 15 hrs | `$6.90` | ~178,000 đ |
| 3. 20 GB & 40 GB OpenAlex ingestion + full 5-suite benchmark matrix (3 trials each) | P4 (`e2-standard-4` On-Demand) | 25 hrs | `$16.00` | ~413,000 đ |
| 4. Re-runs, report figures, & live presentation demo | P4 / P2 | 10 hrs | `$6.40` | ~165,000 đ |
| 5. 21-day PVC retention during `make cloud-pause` (261 GiB) + Artifact Registry + buffer | Paused (`0` nodes) | 21 days idle | `~$22.00` | ~568,000 đ |
| **Total Estimated 3-Week Capstone Spend (with Zero Data Reloads)** | — | **~60 active hrs** | **`~$54.40`** | **~1,405,000 đ** |
| **Remaining Free Trial Credit (out of $300 / ₫7.75M)** | — | — | **`~$245.60` (82% left)** | **~6,345,000 đ** |

---

## 5. Mandatory Cost Guardrails (Never Burn Credit Accidentally)

1. **Pause Between Sessions (`make cloud-pause`) and Tear Down When Finished (`make cloud-down`):**
   ```bash
   make cloud-pause   # End of day: 0 nodes (~$0.86/day for 261 GiB PVCs, keeps all data)
   make cloud-resume  # Next session: restores 4 nodes & pods in ~2 minutes
   make cloud-down    # End of project: deletes namespace, disks, and cluster ($0/day)
   ```
   Leaving `4 × e2-standard-4` running 24/7 burns **`~$15.30 / day`** (exhausting $300 in ~19 days).
2. **Verify Zero Orphaned Persistent Disks After `make gcp-down`:**
   ```bash
   gcloud compute disks list --filter="-users:*"
   ```
   Unattached `pd-balanced` volumes continue billing `$0.10/GiB-month` even after a cluster is deleted. `scripts/providers/gcp/down.sh` deletes namespace `skl-platform` first specifically to prevent orphaned disks.
3. **Keep Artifact Registry Clean:** Delete old unused image tags periodically (keeping only the latest 1–2 tags keeps storage near `$0.35/month`).
4. **Stay Single-Zone (`us-central1-a`):** Never create a regional cluster or pull images from a different region.
5. **Configure Billing Alerts:** In **GCP Console → Billing → Budgets & caps**, set alerts at **20% ($60)**, **50% ($150)**, and **80% ($240)**.
6. **Do Not Expose Public LoadBalancers:** Keep all services `ClusterIP` and access Superset/Trino/MinIO via `kubectl port-forward` (avoids `$18/month` per Forwarding Rule).
7. **Export Evidence Before Teardown:** Remember that `make cloud-down` destroys MinIO Persistent Disks! Always pull `evidence/` summaries (`experiments/summarize.py`) and any screenshots/exports to your local repo `output/` **before** deleting the cluster.
