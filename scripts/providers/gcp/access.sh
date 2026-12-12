#!/usr/bin/env bash
# Manage GCP IAM access for teammates (Part 2 & Part 3) on the shared GKE project.
# Grants only Kubernetes + Artifact Registry permissions (never Billing or Project Owner).
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"
# shellcheck source=scripts/providers/gcp/project-config.sh
source "$repo_dir/scripts/providers/gcp/project-config.sh"

TAG="gcp-access"
GCP_PROJECT=${GCP_PROJECT:-}
GCP_ZONE=${GCP_ZONE:-$(gcloud config get-value compute/zone 2>/dev/null || true)}
if [[ -z "$GCP_ZONE" || "$GCP_ZONE" == "(unset)" ]]; then
  GCP_ZONE="us-central1-a"
fi
GKE_CLUSTER_NAME=${GKE_CLUSTER_NAME:-skl-gke}
LEVEL="ops"
DRY_RUN=false
EMAILS=()

usage() {
  cat <<'EOF'
Usage: scripts/cloud.sh access <grant|revoke|list> [OPTIONS] [EMAIL ...]

Manage teammate Gmail access to the shared GCP project (never grants Billing/Owner):
  grant   Grant Kubernetes + Artifact Registry access to one or more Gmail accounts
  revoke  Remove Kubernetes + Artifact Registry roles from one or more Gmail accounts
  list    List current user IAM bindings for GKE and Artifact Registry on this project

Access Levels (for grant):
  --level ops  (default) Submit jobs, port-forward, push images, and pause/resume cluster
               Roles: roles/container.clusterAdmin, roles/artifactregistry.writer
  --level dev  Strict least-privilege: submit jobs, view logs, port-forward only
               Roles: roles/container.developer, roles/artifactregistry.reader

Options:
  --project ID   GCP project ID (default: GCP_PROJECT or local config, then active gcloud project)
  --level LEVEL  Access level for grant: ops (default) or dev
  --dry-run      Print planned gcloud IAM commands without modifying IAM
  -h, --help     Show this help message

Examples:
  ./scripts/cloud.sh access grant member2@gmail.com member3@gmail.com
  ./scripts/cloud.sh access grant --level dev guest@gmail.com
  ./scripts/cloud.sh access list
  ./scripts/cloud.sh access revoke guest@gmail.com
EOF
}

(($# >= 1)) || {
  usage >&2
  exit 1
}

if [[ "$1" == "-h" || "$1" == "--help" ]]; then
  usage
  exit 0
fi

ACTION=$1
shift

case "$ACTION" in
  grant|revoke|list) ;;
  *) skl_die "$TAG" "Unknown subcommand '${ACTION}' (expected: grant, revoke, list)" ;;
esac

while (($# > 0)); do
  case "$1" in
    --project)
      (($# >= 2)) || skl_die "$TAG" "--project requires a value"
      GCP_PROJECT=$2
      shift
      ;;
    --level)
      (($# >= 2)) || skl_die "$TAG" "--level requires a value (ops or dev)"
      LEVEL=$2
      shift
      ;;
    --dry-run) DRY_RUN=true ;;
    -h|--help)
      usage
      exit 0
      ;;
    -*)
      skl_die "$TAG" "Unknown option: $1 (run with --help for usage)"
      ;;
    *)
      EMAILS+=("$1")
      ;;
  esac
  shift
done

case "$LEVEL" in
  ops|dev) ;;
  *) skl_die "$TAG" "Unsupported --level '${LEVEL}' (expected: ops or dev)" ;;
esac

skl_require_cmds "$TAG" gcloud
GCP_PROJECT=$(skl_gcp_project "$GCP_PROJECT" "$repo_dir")

if [[ -z "$GCP_PROJECT" || "$GCP_PROJECT" == "(unset)" ]]; then
  if [[ "$DRY_RUN" == true ]]; then
    GCP_PROJECT="<your-gcp-project-id>"
  else
    skl_die "$TAG" "Unable to resolve GCP project ID. Run 'gcloud config set project <PROJECT_ID>' or pass --project."
  fi
fi

validate_email() {
  local email=$1
  if [[ ! "$email" =~ ^[^@[:space:]]+@[^@[:space:]]+\.[^@[:space:]]+$ ]]; then
    skl_die "$TAG" "Invalid email address: '${email}'"
  fi
}

if [[ "$ACTION" == "list" ]]; then
  skl_log "$TAG" "Current user IAM bindings (GKE / Artifact Registry) in project '${GCP_PROJECT}':"
  if [[ "$DRY_RUN" == true ]]; then
    skl_log "$TAG" "[dry-run] Would run: gcloud projects get-iam-policy ${GCP_PROJECT}"
    exit 0
  fi
  gcloud projects get-iam-policy "$GCP_PROJECT" \
    --flatten="bindings[]" \
    --filter="bindings.role:(roles/container.clusterAdmin OR roles/container.developer OR roles/artifactregistry.writer OR roles/artifactregistry.reader)" \
    --format="table(bindings.role,bindings.members)"
  exit 0
fi

((${#EMAILS[@]} >= 1)) || skl_die "$TAG" "Provide at least one Gmail address for '${ACTION}'."

for email in "${EMAILS[@]}"; do
  validate_email "$email"
done

if [[ "$ACTION" == "grant" ]]; then
  if [[ "$LEVEL" == "ops" ]]; then
    ROLES=("roles/container.clusterAdmin" "roles/artifactregistry.writer")
  else
    ROLES=("roles/container.developer" "roles/artifactregistry.reader")
  fi

  for email in "${EMAILS[@]}"; do
    for role in "${ROLES[@]}"; do
      if [[ "$DRY_RUN" == true ]]; then
        skl_log "$TAG" "[dry-run] Would grant ${role} to user:${email} on ${GCP_PROJECT}"
      else
        skl_log "$TAG" "Granting ${role} to user:${email} on ${GCP_PROJECT}..."
        gcloud projects add-iam-policy-binding "$GCP_PROJECT" \
          --member="user:${email}" \
          --role="$role" \
          --condition=None \
          --quiet >/dev/null
      fi
    done
  done

  GCP_REGION="${GCP_ZONE%-*}"
  printf '\n================ Access Granted (%s) ================\n' "$LEVEL"
  printf '  Project : %s\n' "$GCP_PROJECT"
  printf '  Members : %s\n' "${EMAILS[*]}"
  printf '  Roles   : %s\n' "${ROLES[*]}"
  printf '=====================================================\n'
  cat <<EOF

Send these onboarding commands to your teammate(s) (no GCP billing or credit card required):
  ./scripts/dev/setup.sh --user
  ./scripts/cloud.sh join --project ${GCP_PROJECT} --zone ${GCP_ZONE}
  source .venv/bin/activate
  source output/images.env

Share Superset login credentials separately over private chat if they need the dashboard UI.
EOF
  exit 0
fi

# Revoke mode
ALL_MANAGED_ROLES=(
  "roles/container.clusterAdmin"
  "roles/container.developer"
  "roles/artifactregistry.writer"
  "roles/artifactregistry.reader"
)

for email in "${EMAILS[@]}"; do
  for role in "${ALL_MANAGED_ROLES[@]}"; do
    if [[ "$DRY_RUN" == true ]]; then
      skl_log "$TAG" "[dry-run] Would revoke ${role} from user:${email} on ${GCP_PROJECT}"
    else
      if gcloud projects remove-iam-policy-binding "$GCP_PROJECT" \
        --member="user:${email}" \
        --role="$role" \
        --quiet >/dev/null 2>&1; then
        skl_log "$TAG" "Revoked ${role} from user:${email}"
      fi
    fi
  done
done
skl_log "$TAG" "Revocation complete for: ${EMAILS[*]}"
