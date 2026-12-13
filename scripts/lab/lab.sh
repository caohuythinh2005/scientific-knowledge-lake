#!/usr/bin/env bash
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$repo_dir"
if [[ -d "$repo_dir/.venv/skl-tools" ]]; then export PATH="$PATH:$repo_dir/.venv/skl-tools"; fi
state_dir="$repo_dir/output/lab"
env_file="$state_dir/credentials.env"
kube_file="$state_dir/kubeconfig"
cluster=skl-lab
network=skl-lab
work_count=${SKL_LAB_WORKS:-16000}
seed=${SKL_LAB_SEED:-42}
mkdir -p "$state_dir"
compose() { docker compose --env-file "$env_file" -f infra/compose/compose.yaml "$@"; }

credentials() {
    python3 - "$env_file" <<'PY'
import os
import sys
from secrets import token_hex

try:
    fd = os.open(sys.argv[1], os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
except FileExistsError:
    raise SystemExit(0) from None
with os.fdopen(fd, "w") as target:
    for name, value in {
        "SKL_S3_ACCESS_KEY": "skl_lab",
        "SKL_S3_SECRET_KEY": token_hex(20),
        "POSTGRES_USER": "skl_lab",
        "POSTGRES_PASSWORD": token_hex(20),
        "SUPERSET_SECRET_KEY": token_hex(32),
        "SUPERSET_ADMIN_USERNAME": "skl_admin",
        "SUPERSET_ADMIN_PASSWORD": token_hex(18),
    }.items():
        target.write(f"{name}={value}\n")
PY
}

wait_http() {
    local address=$1 contains=${2:-} response deadline=$((SECONDS + 210))
    until response=$(curl --fail --silent --max-time 4 "$address" 2>/dev/null) \
        && [[ $response == *"$contains"* ]]; do
        if ((SECONDS >= deadline)); then printf 'Timed out at %s\n' "$address" >&2; return 1; fi
        sleep 3
    done
}

wait_job() {
    local job=$1 status deadline=$((SECONDS + 720))
    while true; do
        status=$(kubectl -n skl-platform get job "$job" -o 'jsonpath={.status.conditions[?(@.status=="True")].type}')
        case "$status" in
            *Complete*) kubectl -n skl-platform logs "job/$job" > "$state_dir/$job.log"; return ;;
            *Failed*|*FailureTarget*) kubectl -n skl-platform logs --all-containers "job/$job" >&2 || true; return 1 ;;
        esac
        if ((SECONDS >= deadline)); then
            kubectl -n skl-platform describe job "$job" >&2
            kubectl -n skl-platform get pods -o wide >&2
            return 1
        fi
        sleep 3
    done
}

start_cluster() {
    local temp_config image_key
    if ! docker container inspect "k3d-$cluster-server-0" >/dev/null 2>&1; then
        k3d cluster create "$cluster" --image rancher/k3s:v1.33.6-k3s1 --network "$network" \
            --no-lb --api-port 127.0.0.1:16443 --servers 1 --agents 0 \
            --kubeconfig-update-default=false --kubeconfig-switch-context=false \
            --k3s-arg '--disable=traefik,servicelb,metrics-server,local-storage@server:0' --timeout 7m
    elif [[ $(docker container inspect "k3d-$cluster-server-0" --format '{{.State.Running}}') == false ]]; then
        k3d cluster start "$cluster"
    fi
    temp_config=$(mktemp "$state_dir/kubeconfig.XXXXXX")
    k3d kubeconfig get "$cluster" > "$temp_config"
    mv "$temp_config" "$kube_file"
    export KUBECONFIG="$kube_file"
    kubectl wait --for=condition=Ready node --all --timeout=150s

    image_key="$(docker container inspect "k3d-$cluster-server-0" --format '{{.Id}}') $(docker image inspect skl/spark:dev --format '{{.Id}}')"
    if [[ ! -f "$state_dir/image-imported" || $(< "$state_dir/image-imported") != "$image_key" ]]; then
        k3d image import skl/spark:dev -c "$cluster"
        printf '%s\n' "$image_key" > "$state_dir/image-imported"
    fi
}

service_ip() {
    docker inspect --format "{{(index .NetworkSettings.Networks \"$network\").IPAddress}}" "$(compose ps -q "$1")"
}

configure_cluster() {
    local minio_ip iceberg_ip trino_ip
    minio_ip=$(service_ip minio)
    iceberg_ip=$(service_ip iceberg)
    trino_ip=$(service_ip trino 2>/dev/null || true)
    kubectl apply -f infra/k8s/namespaces/namespace.yaml
    kubectl -n skl-platform apply -f infra/k8s/spark/rbac.yaml
    kubectl -n skl-platform create configmap skl-platform \
        --from-literal="SKL_S3_ENDPOINT=http://$minio_ip:9000" \
        --from-literal="SKL_ICEBERG_CATALOG_URI=http://$iceberg_ip:8181" \
        --from-literal="SKL_TRINO_HOST=${trino_ip:-localhost}" \
        --from-literal=SKL_SPARK_MASTER=k8s://https://kubernetes.default.svc \
        --dry-run=client -o yaml | kubectl -n skl-platform apply -f -

    python3 - "$env_file" <<'PY' | kubectl -n skl-platform apply -f -
import json
import sys
from pathlib import Path

values = dict(line.split("=", 1) for line in Path(sys.argv[1]).read_text().splitlines())
print(json.dumps({
    "apiVersion": "v1", "kind": "Secret", "metadata": {"name": "skl-storage"},
    "type": "Opaque",
    "stringData": {key: values[key] for key in ("SKL_S3_ACCESS_KEY", "SKL_S3_SECRET_KEY")},
}))
PY
}

job() {
    local name=$1
    python3 scripts/kubernetes/submit.py "$@"
    wait_job "$name"
}

run_pipeline() {
    local run dataset
    run="lab-$(date -u +%y%m%d-%H%M%S)"
    export SKL_DRIVER_MEMORY_MIB=${SKL_DRIVER_MEMORY_MIB:-512}
    export SKL_DRIVER_OVERHEAD_MIB=${SKL_DRIVER_OVERHEAD_MIB:-256}
    export SKL_EXECUTOR_MEMORY_MIB=${SKL_EXECUTOR_MEMORY_MIB:-512}
    export SKL_EXECUTOR_OVERHEAD_MIB=${SKL_EXECUTOR_OVERHEAD_MIB:-256}
    export SKL_EXECUTORS=${SKL_EXECUTORS:-2}
    export SKL_SHUFFLE_PARTITIONS=${SKL_SHUFFLE_PARTITIONS:-12}
    job "$run-bronze" publish-fixture --works "$work_count" --seed "$seed"
    dataset=$(tail -n 1 "$state_dir/$run-bronze.log")
    [[ $dataset == synthetic-* ]]
    job "$run-silver" silver "$dataset" "$run-silver"
    job "$run-gold" gold "$dataset" "$run-gold"
    printf '%s\n' "$dataset" > "$state_dir/dataset-id"
    printf '%s\n' "$run" > "$state_dir/run-id"
}

serve() {
    compose up -d trino superset
    wait_http http://127.0.0.1:18080/v1/info '"starting":false'
    wait_http http://127.0.0.1:18088/health
    configure_cluster
    # The dashboard reads iceberg.serving; serve the synthetic Gold namespace as cohort "gold".
    SKL_TRINO_EXEC="docker compose --env-file $env_file -f infra/compose/compose.yaml exec -T trino trino" \
        scripts/kubernetes/serve.sh --namespace gold
    compose exec -T superset /bin/sh -ec \
        'superset import-dashboards -p /app/skl/dashboard.zip -u "$SUPERSET_ADMIN_USERNAME"'
    # shellcheck disable=SC2046  # one Gold table name per word
    python3 scripts/lab/verify.py --expected-works "$work_count" \
        --credentials "$env_file" --output "$state_dir/verification.json" \
        --gold-tables $(python3 src/skl/analytics/gold_sql.py sql/gold)
}

case "${1:-up}" in
    up)
        command -v kubectl >/dev/null
        command -v k3d >/dev/null
        credentials
        docker network inspect "$network" >/dev/null 2>&1 || docker network create "$network"
        if [[ ${SKL_LAB_SKIP_BUILD:-0} != 1 ]]; then make images; fi
        compose stop trino superset
        compose up -d iceberg
        wait_http http://127.0.0.1:18181/v1/config
        start_cluster
        configure_cluster
        run_pipeline
        serve
        ;;
    status)
        compose ps -a
        if [[ -s $kube_file ]]; then kubectl --kubeconfig "$kube_file" -n skl-platform get jobs; fi
        if [[ -f "$state_dir/verification.json" ]]; then cat "$state_dir/verification.json"; fi
        ;;
    stop)
        compose stop
        if docker container inspect "k3d-$cluster-server-0" >/dev/null 2>&1; then
            k3d cluster stop "$cluster"
        fi
        ;;
    *)
        printf 'Usage: %s [up|status|stop]\n' "$0" >&2
        exit 2
        ;;
esac
