#!/usr/bin/env bash
# Resolve the GCP project for provider scripts.

skl_gcp_project() {
  local explicit=$1 config="$2/configs/gcp.local.env"
  local line project=
  if [[ -n "$explicit" && "$explicit" != "(unset)" ]]; then
    printf '%s\n' "$explicit"
    return 0
  fi
  if [[ -f "$config" ]]; then
    while IFS= read -r line || [[ -n "$line" ]]; do
      [[ "$line" =~ ^[[:space:]]*(#|$) ]] && continue
      if [[ ! "$line" =~ ^[[:space:]]*GCP_PROJECT=([a-z][a-z0-9-]+)[[:space:]]*$ || -n "$project" ]]; then
        printf 'Set one unquoted GCP_PROJECT value in %s.\n' "$config" >&2
        return 1
      fi
      project=${BASH_REMATCH[1]}
    done <"$config"
    if [[ -z "$project" ]]; then
      printf 'Set GCP_PROJECT in %s.\n' "$config" >&2
      return 1
    fi
    printf '%s\n' "$project"
    return 0
  fi
  gcloud config get-value project 2>/dev/null || true
}
