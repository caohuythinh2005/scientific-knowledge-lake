# Cloud Provider Plugin Interface (`scripts/providers/`)

Every cloud provider supported by **Scientific Knowledge Lake** is implemented as a self-contained directory under `scripts/providers/<provider>/` (for example `gcp/`, `aws/`, or a future `azure/`).

Core Kubernetes manifests (`infra/k8s/`), Python code (`src/skl/`), Spark submission (`scripts/kubernetes/`), and experiment harnesses (`experiments/`) MUST remain 100% provider-agnostic and interact only through:
1. The active Kubernetes context (`~/.kube/config`).
2. The unified image handoff file (`output/images.env`), written via `skl_write_images_env` from `scripts/lib/common.sh`.
3. The unified lifecycle facade (`scripts/cloud.sh`).

---

## Required Plugin Entry Points

Each `scripts/providers/<provider>/` directory implements five executable scripts:

| Script | Invoked By | Contract |
| :--- | :--- | :--- |
| `cli.sh <install\|uninstall\|status>` | `scripts/dev/setup.sh`, `scripts/dev/reset.sh` | Install, remove, or print versions of the provider's CLI tools. Honors `USER_INSTALL`, `BIN_DIR`, `FORCE`, `DRY_RUN`, `USER_ONLY`. |
| `push.sh [options]` | `scripts/cloud.sh push` | Ensure container registry exists, build & push `minio`, `spark`, and `superset`, and call `skl_write_images_env` to publish `output/images.env`. Must support `--dry-run` and `-h/--help`. |
| `up.sh [options]` | `scripts/cloud.sh up` | Provision a Kubernetes cluster with a default CSI StorageClass, configure `~/.kube/config`, and record reproducible cluster metadata under `output/<provider>/`. Must support `--dry-run` and `-h/--help`. |
| `scale.sh <pause\|resume> [options]` | `scripts/cloud.sh pause\|resume` | Scale worker nodes to `0` (`pause`, preserving PVCs and saving previous node count) or back up (`resume`, refreshing kubeconfig and calling `skl_wait_platform_ready`). Must support `--dry-run` and `-h/--help`. |
| `down.sh [options]` | `scripts/cloud.sh down` | Delete namespace `skl-platform` first so CSI releases all PersistentVolumes, then delete the cluster (and optionally the container registry). Must support `--dry-run`, `-y/--yes`, and `-h/--help`. |
| `access.sh <grant\|revoke\|list>` *(optional)* | `scripts/cloud.sh access` | Grant, revoke, or list least-privilege teammate IAM access (Kubernetes + container registry only; never Billing/Owner). |
| `join.sh --project <ID>` *(optional)* | `scripts/cloud.sh join` | Onboard a teammate in one command: login, configure project/zone, fetch kubeconfig, and sync `output/images.env` to the latest registry tag. |

> **Deployment (`scripts/cloud.sh deploy`) is NOT part of the provider plugin:** deploying `infra/k8s/` onto any Kubernetes cluster is 100% cloud-agnostic and handled centrally by `scripts/kubernetes/deploy.sh`.

---

## Adding a New Cloud Provider (e.g., Azure AKS)

1. Create `scripts/providers/azure/{cli,push,up,scale,down}.sh` following the contract above.
2. Make all five scripts executable (`chmod +x`).
3. Immediately use them with zero changes to `scripts/cloud.sh`, `scripts/kubernetes/`, `experiments/`, or `Makefile`:
   ```bash
   ./scripts/dev/setup.sh --user --cloud azure
   make cloud-push CLOUD=azure
   make cloud-up CLOUD=azure
   make cloud-deploy CLOUD=azure
   ```
