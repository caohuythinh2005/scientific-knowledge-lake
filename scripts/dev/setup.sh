#!/usr/bin/env bash
# Workstation bootstrap for Scientific Knowledge Lake.
# Installs kubectl, delegates cloud CLI installation to scripts/providers/<cloud>/cli.sh,
# and creates the project Python virtual environment (.venv).
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"

TAG="setup"
PYTHON_VERSION=${SKL_PYTHON_VERSION:-3.12}
KUBECTL_VERSION=${KUBECTL_VERSION:-}
CLOUD_PROVIDER=${SKL_CLOUD_PROVIDER:-gcp}

USER_INSTALL=false
SKIP_CLI=false
SKIP_VENV=false
FORCE=false

list_providers() {
  local dir
  for dir in "$repo_dir"/scripts/providers/*/; do
    [[ -d "$dir" ]] || continue
    basename "$dir"
  done
}

usage() {
  local providers
  providers=$(list_providers | paste -sd '|' -)
  cat <<EOF
Usage: scripts/dev/setup.sh [OPTIONS]

Bootstrap local development, Kubernetes, and cloud CLI tools for Scientific Knowledge Lake:
  - Provider CLI plugin(s) from scripts/providers/<cloud>/cli.sh (available: ${providers}, or 'all')
  - kubectl (verified via SHA-256)
  - Python virtual environment (.venv) with pyproject.toml extras [dev,experiments,cluster]
  - Optional requirements.txt (installed automatically if present)

Options:
  --cloud TARGET  Provider CLI plugin to install: ${providers}, or all (default: gcp)
  --user          Install CLIs into ~/.local/bin and ~/.local/* (no sudo required)
  --skip-cli      Skip installing provider CLIs and kubectl
  --skip-venv     Skip creating .venv and installing Python dependencies
  --force         Reinstall CLIs even if already available on PATH
  -h, --help      Show this help message
EOF
}

while (($# > 0)); do
  case "$1" in
    --cloud)
      (($# >= 2)) || skl_die "$TAG" "--cloud requires a value"
      CLOUD_PROVIDER=$2
      shift
      ;;
    --user) USER_INSTALL=true ;;
    --skip-cli) SKIP_CLI=true ;;
    --skip-venv) SKIP_VENV=true ;;
    --force) FORCE=true ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      skl_die "$TAG" "Unknown option: $1 (run with --help for usage)"
      ;;
  esac
  shift
done

if [[ "$(uname -s)" != "Linux" ]]; then
  skl_die "$TAG" "This installer currently supports Linux only (detected: $(uname -s))."
fi

case "$(uname -m)" in
  x86_64) KUBE_ARCH="amd64" ;;
  aarch64|arm64) KUBE_ARCH="arm64" ;;
  *) skl_die "$TAG" "Unsupported CPU architecture: $(uname -m)" ;;
esac

selected_providers=()
if [[ "$CLOUD_PROVIDER" == "all" ]]; then
  while IFS= read -r provider; do
    [[ -n "$provider" ]] && selected_providers+=("$provider")
  done < <(list_providers)
else
  [[ -x "$repo_dir/scripts/providers/${CLOUD_PROVIDER}/cli.sh" ]] \
    || skl_die "$TAG" "Unsupported --cloud '${CLOUD_PROVIDER}'. Available: $(list_providers | paste -sd ', ' -), all"
  selected_providers+=("$CLOUD_PROVIDER")
fi

if [[ "$USER_INSTALL" == true ]]; then
  BIN_DIR=${INSTALL_BIN_DIR:-"$HOME/.local/bin"}
  mkdir -p "$BIN_DIR"
else
  BIN_DIR=${INSTALL_BIN_DIR:-"/usr/local/bin"}
fi

ORIGINAL_PATH=$PATH
export PATH="$HOME/.local/bin:$BIN_DIR:$PATH"
export USER_INSTALL BIN_DIR FORCE

run_install_cmd() {
  if [[ "$USER_INSTALL" == true || "$EUID" -eq 0 ]]; then
    "$@"
  elif command -v sudo >/dev/null 2>&1; then
    sudo "$@"
  else
    skl_die "$TAG" "Root privileges required for $BIN_DIR. Re-run with --user."
  fi
}

install_kubectl() {
  if [[ "$FORCE" == false ]] && command -v kubectl >/dev/null 2>&1; then
    skl_log "$TAG" "kubectl already installed: $(kubectl version --client --short 2>/dev/null || kubectl version --client 2>&1 | head -n 1)"
    return
  fi

  skl_require_cmds "$TAG" curl sha256sum
  local tmp_dir
  tmp_dir=$(mktemp -d)
  trap 'rm -rf "$tmp_dir"' RETURN

  local version="$KUBECTL_VERSION"
  if [[ -z "$version" ]]; then
    version=$(curl --fail --location --silent --show-error https://dl.k8s.io/release/stable.txt)
  fi

  local base_url="https://dl.k8s.io/release/${version}/bin/linux/${KUBE_ARCH}"
  skl_log "$TAG" "Downloading kubectl $version ($KUBE_ARCH)..."
  curl --fail --location --silent --show-error "${base_url}/kubectl" -o "$tmp_dir/kubectl"
  curl --fail --location --silent --show-error "${base_url}/kubectl.sha256" -o "$tmp_dir/kubectl.sha256"

  (
    cd "$tmp_dir"
    printf '%s  kubectl\n' "$(cat kubectl.sha256)" | sha256sum --check --status
  )
  run_install_cmd install -m 0755 "$tmp_dir/kubectl" "$BIN_DIR/kubectl"
}

setup_python_venv() {
  local venv_dir="$repo_dir/.venv"
  local venv_python="$venv_dir/bin/python"

  if ! command -v uv >/dev/null 2>&1 && command -v curl >/dev/null 2>&1; then
    skl_log "$TAG" "Installing uv (fast Python & virtualenv manager)..."
    curl --fail --location --silent --show-error https://astral.sh/uv/install.sh | sh
    export PATH="$HOME/.local/bin:$PATH"
  fi

  if command -v uv >/dev/null 2>&1; then
    if [[ ! -x "$venv_python" ]]; then
      skl_log "$TAG" "Creating .venv with Python $PYTHON_VERSION via uv..."
      uv venv --python "$PYTHON_VERSION" "$venv_dir"
    else
      skl_log "$TAG" "Reusing existing .venv ($("$venv_python" --version 2>&1))"
    fi
    uv pip install --python "$venv_python" -e "$repo_dir[dev,experiments,cluster]"
    [[ -f "$repo_dir/requirements.txt" ]] && uv pip install --python "$venv_python" -r "$repo_dir/requirements.txt"
  else
    local py_bin=""
    local candidate
    for candidate in "python${PYTHON_VERSION}" python3.12 python3.11 python3; do
      if command -v "$candidate" >/dev/null 2>&1; then
        py_bin="$candidate"
        break
      fi
    done
    [[ -n "$py_bin" ]] || skl_die "$TAG" "Python >= 3.11 is required."
    [[ -x "$venv_python" ]] || "$py_bin" -m venv "$venv_dir"
    "$venv_python" -m pip install --upgrade pip setuptools wheel
    "$venv_python" -m pip install -e "$repo_dir[dev,experiments,cluster]"
    [[ -f "$repo_dir/requirements.txt" ]] && "$venv_python" -m pip install -r "$repo_dir/requirements.txt"
  fi
}

setup_env_file() {
  if [[ ! -f "$repo_dir/.env" && -f "$repo_dir/.env.example" ]]; then
    skl_log "$TAG" "Creating .env from .env.example..."
    cp "$repo_dir/.env.example" "$repo_dir/.env"
    chmod 600 "$repo_dir/.env"
  fi
}

print_summary() {
  printf '\n================ Setup Summary ================\n'
  local provider
  for provider in "${selected_providers[@]}"; do
    "$repo_dir/scripts/providers/${provider}/cli.sh" status
  done
  if command -v kubectl >/dev/null 2>&1; then
    printf '  kubectl : %s\n' "$(kubectl version --client 2>&1 | head -n 1)"
  else
    printf '  kubectl : not installed\n'
  fi
  if [[ -x "$repo_dir/.venv/bin/python" ]]; then
    printf '  python  : %s (%s)\n' "$("$repo_dir/.venv/bin/python" --version 2>&1)" "$repo_dir/.venv/bin/python"
  fi
  if [[ -x "$repo_dir/.venv/bin/skl" ]]; then
    printf '  skl     : installed (%s)\n' "$repo_dir/.venv/bin/skl"
  fi
  if command -v docker >/dev/null 2>&1; then
    printf '  docker  : %s\n' "$(docker --version 2>&1)"
  else
    skl_warn "$TAG" "docker is not installed (required for building/pushing images and local lab)."
  fi
  printf '===============================================\n\n'

  if [[ ":$ORIGINAL_PATH:" != *":$BIN_DIR:"* ]]; then
    skl_warn "$TAG" "$BIN_DIR is not in your shell PATH. Add: export PATH=\"$BIN_DIR:\$PATH\""
  fi
}

if [[ "$SKIP_CLI" == false ]]; then
  for provider in "${selected_providers[@]}"; do
    "$repo_dir/scripts/providers/${provider}/cli.sh" install
  done
  install_kubectl
fi

if [[ "$SKIP_VENV" == false ]]; then
  setup_python_venv
fi

setup_env_file
print_summary
