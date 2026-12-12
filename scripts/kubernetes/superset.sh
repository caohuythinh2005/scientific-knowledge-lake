#!/usr/bin/env bash
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"

tag=superset
port=18089
dashboard=scientific-knowledge-lake-openalex-5gb
show_credentials=false

usage() {
  cat <<'EOF'
Usage: scripts/kubernetes/superset.sh [OPTIONS]

Forward Superset from the current Kubernetes context to localhost.
Replace an existing Superset tunnel for the same context. If another process
holds the requested port, use the next available port.

  --port PORT       Local port (default: 18089)
  --dashboard SLUG  Slug of an existing dashboard (default: scientific-knowledge-lake-openalex-5gb)
  --credentials     Print the deployed Superset admin credentials and exit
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
    *) skl_die "$tag" "Unknown option: $1 (run with --help for usage)" ;;
  esac
  shift
done

[[ "$port" =~ ^[1-9][0-9]{0,4}$ ]] && ((port <= 65535)) \
  || skl_die "$tag" "Local port must be an integer from 1 to 65535"
[[ "$dashboard" =~ ^[a-zA-Z0-9_-]+$ ]] \
  || skl_die "$tag" "Dashboard slug must contain only letters, numbers, underscores, or hyphens"

skl_require_cmds "$tag" kubectl
context=$(kubectl config current-context) || skl_die "$tag" "Select the target Kubernetes context first"
[[ -n "$context" ]] || skl_die "$tag" "Select the target Kubernetes context first"
kube=(kubectl --context "$context" -n skl-platform)

if ! "${kube[@]}" wait --for=condition=Available deployment/superset --timeout=20s >&2; then
  "${kube[@]}" get pods -l app=superset -o wide >&2 || true
  skl_die "$tag" "Superset is not available on $context. Check node and pod scheduling status."
fi

if [[ "$show_credentials" == true ]]; then
  exec "${kube[@]}" exec deploy/superset -c superset -- sh -ec \
    'printf "Username: %s\nPassword: %s\n" "$SUPERSET_ADMIN_USERNAME" "$SUPERSET_ADMIN_PASSWORD"'
fi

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
printf 'Dashboard: http://127.0.0.1:%s/superset/dashboard/%s/\n' "$port" "$dashboard"
printf 'Keep this terminal open. Press Ctrl+C to stop forwarding.\n'
exec "${kube[@]}" port-forward --address 127.0.0.1 svc/superset "$port:8088"
