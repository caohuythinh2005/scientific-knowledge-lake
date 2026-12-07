#!/usr/bin/env bash
# Reset local Python environment, build caches, and optionally installed CLIs
# (delegating cloud provider CLI cleanup to scripts/providers/*/cli.sh).
set -euo pipefail

repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
[[ -f "$repo_dir/pyproject.toml" ]] || {
  printf '[reset] ERROR: Refusing to run outside the repository root (%s).\n' "$repo_dir" >&2
  exit 1
}
cd "$repo_dir"
# shellcheck source=scripts/lib/common.sh
source "$repo_dir/scripts/lib/common.sh"

TAG="reset"
REMOVE_CLI=false
REMOVE_ENV=false
REMOVE_OUTPUT=false
USER_ONLY=false
DRY_RUN=false
ASSUME_YES=false

usage() {
  cat <<'EOF'
Usage: scripts/dev/reset.sh [OPTIONS]

Cleanly reset local setup artifacts for Scientific Knowledge Lake:
  - Virtual environments: .venv/, venv/
  - Python caches & build artifacts: build/, dist/, *.egg-info, .pytest_cache/, .mypy_cache/, .ruff_cache/

Options:
  --cli        Also uninstall kubectl and all provider CLIs via scripts/providers/*/cli.sh
  --user       With --cli, only remove CLIs under ~/.local (no sudo required)
  --env        Also remove .env (preserved by default)
  --output     Also remove output/ (local lab state and cached artifacts)
  --all        Full reset (equivalent to --cli --env --output)
  --dry-run    Show what would be removed without deleting anything
  -y, --yes    Skip confirmation prompt
  -h, --help   Show this help message

Note: User cloud/kube credentials (~/.config/gcloud, ~/.aws, ~/.kube) are never removed.
EOF
}

while (($# > 0)); do
  case "$1" in
    --cli) REMOVE_CLI=true ;;
    --user) USER_ONLY=true ;;
    --env) REMOVE_ENV=true ;;
    --output) REMOVE_OUTPUT=true ;;
    --all)
      REMOVE_CLI=true
      REMOVE_ENV=true
      REMOVE_OUTPUT=true
      ;;
    --dry-run) DRY_RUN=true ;;
    -y|--yes) ASSUME_YES=true ;;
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
    skl_die "$TAG" "Root privileges required to remove $target. Re-run with --user."
  fi
}

confirm_reset() {
  [[ "$DRY_RUN" == true || "$ASSUME_YES" == true ]] && return 0

  printf 'This will reset local setup in: %s\n' "$repo_dir"
  printf '  - Remove .venv/, venv/, and Python/tool caches\n'
  [[ "$REMOVE_ENV" == true ]] && printf '  - Remove .env\n'
  [[ "$REMOVE_OUTPUT" == true ]] && printf '  - Remove output/\n'
  [[ "$REMOVE_CLI" == true ]] && printf '  - Uninstall kubectl and installed cloud provider CLIs\n'

  local reply=""
  read -r -p "Continue? [y/N] " reply
  case "$reply" in
    y|Y|yes|YES) ;;
    *)
      skl_log "$TAG" "Aborted."
      exit 0
      ;;
  esac
}

clean_python_env() {
  local targets=(
    "$repo_dir/.venv" "$repo_dir/venv" "$repo_dir/build" "$repo_dir/dist"
    "$repo_dir/.eggs" "$repo_dir/.pytest_cache" "$repo_dir/.mypy_cache"
    "$repo_dir/.ruff_cache" "$repo_dir/.coverage" "$repo_dir/htmlcov"
  )
  local target
  for target in "${targets[@]}"; do
    remove_path "$target"
  done

  shopt -s nullglob
  local egg
  for egg in "$repo_dir"/*.egg-info "$repo_dir"/src/*.egg-info; do
    remove_path "$egg"
  done
  shopt -u nullglob

  while IFS= read -r -d '' cache_dir; do
    remove_path "$cache_dir"
  done < <(
    find "$repo_dir" \
      \( -path "$repo_dir/.git" -o -path "$repo_dir/.venv" -o -path "$repo_dir/venv" -o -path "$repo_dir/output" \) -prune \
      -o -type d -name '__pycache__' -print0
  )

  while IFS= read -r -d '' pyc_file; do
    remove_path "$pyc_file"
  done < <(
    find "$repo_dir" \
      \( -path "$repo_dir/.git" -o -path "$repo_dir/.venv" -o -path "$repo_dir/venv" -o -path "$repo_dir/output" -o -name '__pycache__' \) -prune \
      -o -type f \( -name '*.pyc' -o -name '*.pyo' \) -print0
  )
}

clean_clis() {
  export USER_ONLY DRY_RUN
  local cli_script
  for cli_script in "$repo_dir"/scripts/providers/*/cli.sh; do
    [[ -x "$cli_script" ]] && "$cli_script" uninstall
  done

  remove_path "${INSTALL_BIN_DIR:-$HOME/.local/bin}/kubectl"
  if [[ "$USER_ONLY" == false ]]; then
    remove_path "${INSTALL_BIN_DIR:-/usr/local/bin}/kubectl"
  fi
}

confirm_reset
clean_python_env
[[ "$REMOVE_ENV" == true ]] && remove_path "$repo_dir/.env"
[[ "$REMOVE_OUTPUT" == true ]] && remove_path "$repo_dir/output"
[[ "$REMOVE_CLI" == true ]] && clean_clis

if [[ "$DRY_RUN" == true ]]; then
  skl_log "$TAG" "Dry run complete. No files were deleted."
else
  skl_log "$TAG" "Reset complete."
  if [[ -n "${VIRTUAL_ENV:-}" && "$VIRTUAL_ENV" == "$repo_dir"* ]]; then
    skl_warn "$TAG" "Your current shell still has an active virtualenv. Run 'deactivate' or open a new shell."
  fi
  printf '\nReinstall anytime with:\n  ./scripts/dev/setup.sh --user\n'
fi
