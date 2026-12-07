#!/usr/bin/env bash
# AWS CLI plugin (aws CLI v2 + eksctl) for scripts/dev/setup.sh and reset.sh.
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"

TAG="provider-aws-cli"
USER_INSTALL=${USER_INSTALL:-false}
USER_ONLY=${USER_ONLY:-false}
FORCE=${FORCE:-false}
DRY_RUN=${DRY_RUN:-false}
EKSCTL_VERSION=${EKSCTL_VERSION:-}

if [[ "$USER_INSTALL" == true ]]; then
  BIN_DIR=${BIN_DIR:-"$HOME/.local/bin"}
  AWS_INSTALL_DIR="$HOME/.local/aws-cli"
else
  BIN_DIR=${BIN_DIR:-"/usr/local/bin"}
  AWS_INSTALL_DIR="/usr/local/aws-cli"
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
  elif [[ -w "$(dirname "$target")" || "$EUID" -eq 0 ]]; then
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
  local aws_arch eksctl_arch
  case "$(uname -m)" in
    x86_64)
      aws_arch="x86_64"
      eksctl_arch="amd64"
      ;;
    aarch64|arm64)
      aws_arch="aarch64"
      eksctl_arch="arm64"
      ;;
    *) skl_die "$TAG" "Unsupported CPU architecture: $(uname -m)" ;;
  esac

  local tmp_dir
  tmp_dir=$(mktemp -d)
  trap 'rm -rf "$tmp_dir"' RETURN

  if [[ "$FORCE" == false ]] && command -v aws >/dev/null 2>&1; then
    skl_log "$TAG" "aws already installed: $(aws --version 2>&1)"
  else
    skl_require_cmds "$TAG" curl unzip
    local zip_path="$tmp_dir/awscliv2.zip"
    local url="https://awscli.amazonaws.com/awscli-exe-linux-${aws_arch}.zip"
    skl_log "$TAG" "Downloading AWS CLI v2 (${aws_arch})..."
    curl --fail --location --silent --show-error "$url" -o "$zip_path"
    unzip -q "$zip_path" -d "$tmp_dir/aws-unzip"
    run_install_cmd mkdir -p "$BIN_DIR" "$AWS_INSTALL_DIR"
    skl_log "$TAG" "Installing AWS CLI v2 to $AWS_INSTALL_DIR (bin: $BIN_DIR)..."
    run_install_cmd "$tmp_dir/aws-unzip/aws/install" \
      --bin-dir "$BIN_DIR" \
      --install-dir "$AWS_INSTALL_DIR" \
      --update
  fi

  if [[ "$FORCE" == false ]] && command -v eksctl >/dev/null 2>&1; then
    skl_log "$TAG" "eksctl already installed: $(eksctl version 2>&1)"
  else
    skl_require_cmds "$TAG" curl tar sha256sum
    local archive="eksctl_Linux_${eksctl_arch}.tar.gz"
    local base_url
    if [[ -n "$EKSCTL_VERSION" ]]; then
      base_url="https://github.com/eksctl-io/eksctl/releases/download/${EKSCTL_VERSION}"
    else
      base_url="https://github.com/eksctl-io/eksctl/releases/latest/download"
    fi
    local work_dir="$tmp_dir/eksctl"
    mkdir -p "$work_dir"
    skl_log "$TAG" "Downloading eksctl (${EKSCTL_VERSION:-latest}, ${eksctl_arch})..."
    curl --fail --location --silent --show-error "${base_url}/${archive}" -o "$work_dir/$archive"
    curl --fail --location --silent --show-error "${base_url}/eksctl_checksums.txt" -o "$work_dir/eksctl_checksums.txt"
    (
      cd "$work_dir"
      grep " ${archive}$" eksctl_checksums.txt | sha256sum --check --status
    )
    tar -xzf "$work_dir/$archive" -C "$work_dir"
    skl_log "$TAG" "Installing eksctl to $BIN_DIR/eksctl..."
    run_install_cmd install -m 0755 "$work_dir/eksctl" "$BIN_DIR/eksctl"
  fi
}

uninstall_cli() {
  local user_bin=${INSTALL_BIN_DIR:-"$HOME/.local/bin"}
  local targets=(
    "$user_bin/aws"
    "$user_bin/aws_completer"
    "$HOME/.local/aws-cli"
    "$user_bin/eksctl"
  )
  local target
  for target in "${targets[@]}"; do
    remove_path "$target"
  done

  if [[ "$USER_ONLY" == false ]]; then
    local sys_bin=${INSTALL_BIN_DIR:-"/usr/local/bin"}
    local sys_targets=(
      "$sys_bin/aws"
      "$sys_bin/aws_completer"
      "/usr/local/aws-cli"
      "$sys_bin/eksctl"
    )
    for target in "${sys_targets[@]}"; do
      remove_path "$target"
    done
  fi
}

status_cli() {
  if command -v aws >/dev/null 2>&1; then
    printf '  aws     : %s\n' "$(aws --version 2>&1)"
  else
    printf '  aws     : not installed\n'
  fi
  if command -v eksctl >/dev/null 2>&1; then
    printf '  eksctl  : %s\n' "$(eksctl version 2>&1)"
  else
    printf '  eksctl  : not installed\n'
  fi
}

case "${1:-}" in
  install) install_cli ;;
  uninstall) uninstall_cli ;;
  status) status_cli ;;
  *) skl_die "$TAG" "Usage: $0 <install|uninstall|status>" ;;
esac
