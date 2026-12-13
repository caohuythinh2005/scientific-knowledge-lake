#!/usr/bin/env bash
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"

tag=superset
port=18089
dashboard=scientific-knowledge-lake
show_credentials=false
cohort=

usage() {
  cat <<'EOF'
Usage: scripts/kubernetes/superset.sh <COHORT> [OPTIONS]
       scripts/kubernetes/superset.sh --credentials

Open the dashboard for one cohort (a configs/scale/<COHORT>.lock.json name such
as 05gb, 20gb or 39gb):
  1. point iceberg.serving at gold_<COHORT> (scripts/kubernetes/serve.sh);
  2. import dashboard/superset/export, overwriting the matching connection,
     datasets, charts and dashboard (infra/images/superset_import.py);
  3. forward Superset to localhost and print the URL and admin login.
Serving is shared: switching changes the dashboard for every viewer. The cluster
is SKL_KUBECTL_CONTEXT or the current context. An existing Superset tunnel for the
same context is replaced; if another process holds the port, the next one is used.

  --port PORT       Local port (default: 18089)
  --dashboard SLUG  Slug of the dashboard to open (default: scientific-knowledge-lake)
  --credentials     Print the admin login and exit
  -h, --help        Show this help message
EOF
}

while (($#)); do
  case "$1" in
    --port|--dashboard)
      (($# >= 2)) && [[ "$2" != -* ]] || skl_die "$tag" "$1 requires a value"
      if [[ "$1" == --port ]]; then
        port=$2
      else
        dashboard=$2
      fi
      shift
      ;;
    --credentials) show_credentials=true ;;
    -h|--help) usage; exit 0 ;;
    -*) skl_die "$tag" "Unknown option: $1 (run with --help for usage)" ;;
    *) [[ -z "$cohort" ]] || skl_die "$tag" "Open one cohort at a time"; cohort=$1 ;;
  esac
  shift
done

[[ "$port" =~ ^[1-9][0-9]{0,4}$ ]] && ((port <= 65535)) \
  || skl_die "$tag" "Local port must be an integer from 1 to 65535"
[[ "$dashboard" =~ ^[a-zA-Z0-9_-]+$ ]] \
  || skl_die "$tag" "Dashboard slug must contain only letters, numbers, underscores, or hyphens"

if [[ "$show_credentials" == false && -z "$cohort" ]]; then
  usage >&2
  exit 2
fi

skl_require_cmds "$tag" kubectl
context=${SKL_KUBECTL_CONTEXT:-$(kubectl config current-context)} \
  || skl_die "$tag" "Select the target Kubernetes context first"
[[ -n "$context" ]] || skl_die "$tag" "Select the target Kubernetes context first"
kube=(kubectl --context "$context" -n skl-platform)

if ! "${kube[@]}" wait --for=condition=Available deployment/superset --timeout=20s >/dev/null; then
  "${kube[@]}" get pods -l app=superset -o wide >&2 || true
  skl_die "$tag" "Superset is not available on $context. Check node and pod scheduling status."
fi

if [[ "$show_credentials" == true ]]; then
  exec "${kube[@]}" exec deploy/superset -c superset -- sh -ec \
    'printf "Username: %s\nPassword: %s\n" "$SUPERSET_ADMIN_USERNAME" "$SUPERSET_ADMIN_PASSWORD"'
fi

SKL_KUBECTL_CONTEXT="$context" "$repo_dir/scripts/kubernetes/serve.sh" "$cohort"

{
  skl_require_cmds "$tag" python3
  bundle=$(mktemp --suffix=.zip)
  trap 'rm -f "$bundle"' EXIT
  rm -f "$bundle"
  (cd "$repo_dir/dashboard/superset" && python3 -m zipfile -c "$bundle" export)
  "${kube[@]}" exec -i deploy/superset -c superset -- sh -ec \
    'cat > /tmp/skl-dashboard.zip' < "$bundle"
  "${kube[@]}" exec -i deploy/superset -c superset -- sh -ec \
    'cat > /tmp/skl-import.py' < "$repo_dir/infra/images/superset_import.py"
  # `superset import-dashboards` keeps existing databases, datasets and charts, so use the
  # overwriting importer. Superset logs start-up warnings; show them only on failure.
  if ! log=$("${kube[@]}" exec deploy/superset -c superset -- sh -ec \
    'python /tmp/skl-import.py /tmp/skl-dashboard.zip "$SUPERSET_ADMIN_USERNAME"
     rm -f /tmp/skl-dashboard.zip /tmp/skl-import.py' 2>&1); then
    printf '%s\n' "$log" >&2
    skl_die "$tag" "Superset could not import dashboard/superset/export."
  fi
  skl_log "$tag" "Imported dashboard/superset/export"
  rm -f "$bundle"
  trap - EXIT
}

skl_require_cmds "$tag" ss ps
listeners=$(ss -H -ltnp "sport = :$port")
replaced=false
while [[ "$listeners" =~ pid=([0-9]+) ]]; do
  pid=${BASH_REMATCH[1]}
  listeners=${listeners#*"pid=$pid"}
  process=$(ps -p "$pid" -o euid=,args=) || continue
  read -r owner command args <<< "$process"
  [[ "$owner" == "$EUID" && "${command##*/}" == kubectl ]] || continue
  args=" $args "
  [[ "$args" == *" port-forward "* && "$args" == *" $port:8088 "* &&
    ( "$args" == *" svc/superset "* || "$args" == *" service/superset "* ) &&
    ( "$args" == *" -n skl-platform "* || "$args" == *" --namespace skl-platform "* ||
      "$args" == *" --namespace=skl-platform "* ) ]] || continue
  if [[ "$args" == *" --context "* || "$args" == *" --context="* ]]; then
    [[ "$args" == *" --context $context "* || "$args" == *" --context=$context "* ]] || continue
  fi
  if kill "$pid" 2>/dev/null; then
    skl_log "$tag" "Stopped previous Superset port-forward on $port (PID $pid)"
    replaced=true
  fi
done

if [[ "$replaced" == true ]]; then
  for ((attempt = 0; attempt < 20; attempt++)); do
    [[ -n "$(ss -H -ltn "sport = :$port")" ]] || break
    sleep 0.1
  done
fi

preferred_port=$port
while [[ -n "$(ss -H -ltn "sport = :$port")" ]]; do
  port=$((port == 65535 ? 1024 : port + 1))
  ((port != preferred_port)) || skl_die "$tag" "No local port is available"
done
if ((port != preferred_port)); then
  skl_log "$tag" "Port $preferred_port is in use. Using $port."
fi

skl_log "$tag" "Kubernetes context: $context"
printf 'Cohort:    %s\n' "$cohort"
printf 'Dashboard: http://127.0.0.1:%s/superset/dashboard/%s/\n' "$port" "$dashboard"
"${kube[@]}" exec deploy/superset -c superset -- sh -ec \
  'printf "Login:     %s / %s\n" "$SUPERSET_ADMIN_USERNAME" "$SUPERSET_ADMIN_PASSWORD"' \
  || skl_warn "$tag" "Could not read the admin login; use --credentials."
printf 'Keep this terminal open. Press Ctrl+C to stop forwarding.\n'
exec "${kube[@]}" port-forward --address 127.0.0.1 svc/superset "$port:8088"
