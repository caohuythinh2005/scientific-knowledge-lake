#!/usr/bin/env bash
# GCP CLI plugin (gcloud + gke-gcloud-auth-plugin) for scripts/dev/setup.sh and reset.sh.
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"

TAG="provider-gcp-cli"
USER_INSTALL=${USER_INSTALL:-false}
USER_ONLY=${USER_ONLY:-false}
FORCE=${FORCE:-false}
DRY_RUN=${DRY_RUN:-false}

if [[ "$USER_INSTALL" == true ]]; then
  BIN_DIR=${BIN_DIR:-"$HOME/.local/bin"}
  GCLOUD_INSTALL_DIR="$HOME/.local/google-cloud-sdk"
else
  BIN_DIR=${BIN_DIR:-"/usr/local/bin"}
  GCLOUD_INSTALL_DIR="/usr/local/google-cloud-sdk"
fi

run_install_cmd() {
  if [[ "$USER_INSTALL" == true || "$EUID" -eq 0 ]]; then
    "$@"
  elif command -v sudo >/dev/null 2>&1; then
    sudo "$@"
  else
    skl_die "$TAG" "Root privileges required for $BIN_DIR. Re-run with --user."
  fi
}

remove_path() {
  local target=$1
  [[ -e "$target" || -L "$target" ]] || return 0
  if [[ "$DRY_RUN" == true ]]; then
    skl_log "$TAG" "[dry-run] would remove: $target"
  elif [[ -w "$(dirname "$target")" ]]; then
    skl_log "$TAG" "Removing $target"
    rm -rf "$target"
  elif [[ "$EUID" -eq 0 ]]; then
    skl_log "$TAG" "Removing $target"
    rm -rf "$target"
  elif command -v sudo >/dev/null 2>&1; then
    skl_log "$TAG" "Removing $target"
    sudo rm -rf "$target"
  else
    skl_die "$TAG" "Root privileges required to remove $target."
  fi
}

install_cli() {
  local gcloud_arch
  case "$(uname -m)" in
    x86_64) gcloud_arch="x86_64" ;;
    aarch64|arm64) gcloud_arch="arm" ;;
    *) skl_die "$TAG" "Unsupported CPU architecture: $(uname -m)" ;;
  esac

  local need_gcloud=true
  if [[ "$FORCE" == false ]] && command -v gcloud >/dev/null 2>&1; then
    skl_log "$TAG" "gcloud already installed: $(gcloud version 2>/dev/null | head -n 1)"
    need_gcloud=false
  fi

  if [[ "$need_gcloud" == true ]]; then
    skl_require_cmds "$TAG" curl tar
    local tmp_dir
    tmp_dir=$(mktemp -d)
    trap 'rm -rf "$tmp_dir"' RETURN

    local tarball="$tmp_dir/google-cloud-cli.tar.gz"
    local url="https://dl.google.com/dl/cloudsdk/channels/rapid/downloads/google-cloud-cli-linux-${gcloud_arch}.tar.gz"
    skl_log "$TAG" "Downloading Google Cloud CLI (${gcloud_arch})..."
    curl --fail --location --silent --show-error "$url" -o "$tarball"

    mkdir -p "$tmp_dir/extract"
    tar -xzf "$tarball" -C "$tmp_dir/extract"

    skl_log "$TAG" "Installing Google Cloud CLI to $GCLOUD_INSTALL_DIR (bin: $BIN_DIR)..."
    run_install_cmd mkdir -p "$BIN_DIR" "$(dirname "$GCLOUD_INSTALL_DIR")"
    run_install_cmd rm -rf "$GCLOUD_INSTALL_DIR"
    run_install_cmd mv "$tmp_dir/extract/google-cloud-sdk" "$GCLOUD_INSTALL_DIR"

    run_install_cmd "$GCLOUD_INSTALL_DIR/install.sh" \
      --quiet \
      --path-update=false \
      --command-completion=false \
      --usage-reporting=false

    local tool
    for tool in gcloud gsutil bq docker-credential-gcloud; do
      if [[ -x "$GCLOUD_INSTALL_DIR/bin/$tool" ]]; then
        run_install_cmd ln -sfn "$GCLOUD_INSTALL_DIR/bin/$tool" "$BIN_DIR/$tool"
      fi
    done
  fi

  local gcloud_bin gcloud_bin_dir
  if [[ -x "$GCLOUD_INSTALL_DIR/bin/gcloud" ]]; then
    gcloud_bin="$GCLOUD_INSTALL_DIR/bin/gcloud"
  else
    gcloud_bin=$(command -v gcloud)
  fi
  gcloud_bin_dir=$(dirname "$(readlink -f "$gcloud_bin")")

  # Ensure docker-credential-gcloud is always linked on PATH (even on re-runs).
  if [[ -x "$gcloud_bin_dir/docker-credential-gcloud" ]] && ! command -v docker-credential-gcloud >/dev/null 2>&1; then
    run_install_cmd mkdir -p "$BIN_DIR"
    run_install_cmd ln -sfn "$gcloud_bin_dir/docker-credential-gcloud" "$BIN_DIR/docker-credential-gcloud"
  fi

  if [[ "$FORCE" == false ]] && command -v gke-gcloud-auth-plugin >/dev/null 2>&1; then
    skl_log "$TAG" "gke-gcloud-auth-plugin already installed: $(gke-gcloud-auth-plugin --version 2>&1 | head -n 1)"
    return 0
  fi

  skl_log "$TAG" "Installing gke-gcloud-auth-plugin component..."
  run_install_cmd "$gcloud_bin" components install gke-gcloud-auth-plugin --quiet

  local plugin_bin="${gcloud_bin_dir}/gke-gcloud-auth-plugin"
  if [[ -x "$plugin_bin" ]]; then
    run_install_cmd ln -sfn "$plugin_bin" "$BIN_DIR/gke-gcloud-auth-plugin"
  fi
}

uninstall_cli() {
  local user_bin=${INSTALL_BIN_DIR:-"$HOME/.local/bin"}
  local targets=(
    "$user_bin/gcloud"
    "$user_bin/gsutil"
    "$user_bin/bq"
    "$user_bin/docker-credential-gcloud"
    "$user_bin/gke-gcloud-auth-plugin"
    "$HOME/.local/google-cloud-sdk"
  )
  local target
  for target in "${targets[@]}"; do
    remove_path "$target"
  done

  if [[ "$USER_ONLY" == false ]]; then
    local sys_bin=${INSTALL_BIN_DIR:-"/usr/local/bin"}
    local sys_targets=(
      "$sys_bin/gcloud"
      "$sys_bin/gsutil"
      "$sys_bin/bq"
      "$sys_bin/docker-credential-gcloud"
      "$sys_bin/gke-gcloud-auth-plugin"
      "/usr/local/google-cloud-sdk"
    )
    for target in "${sys_targets[@]}"; do
      remove_path "$target"
    done
  fi
}

status_cli() {
  if command -v gcloud >/dev/null 2>&1; then
    printf '  gcloud  : %s\n' "$(gcloud version 2>/dev/null | head -n 1)"
  else
    printf '  gcloud  : not installed\n'
  fi
  if command -v gke-gcloud-auth-plugin >/dev/null 2>&1; then
    printf '  gke-auth: %s\n' "$(gke-gcloud-auth-plugin --version 2>&1 | head -n 1)"
  else
    printf '  gke-auth: not installed\n'
  fi
  if command -v docker-credential-gcloud >/dev/null 2>&1; then
    printf '  gar-auth: %s\n' "$(command -v docker-credential-gcloud)"
  else
    printf '  gar-auth: not installed\n'
  fi
}

case "${1:-}" in
  install) install_cli ;;
  uninstall) uninstall_cli ;;
  status) status_cli ;;
  *) skl_die "$TAG" "Usage: $0 <install|uninstall|status>" ;;
esac
