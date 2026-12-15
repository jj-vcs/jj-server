#!/usr/bin/env bash
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Shared environment loader for jj-server scripts.
#
# Resolution order (first match wins; caller environment variables ALWAYS win):
#   1. ${JJ_SERVER_ENV_FILE} (if set; error if set but unreadable)
#   2. ${REPO_ROOT}/../.env
#   3. ${XDG_CONFIG_HOME:-${HOME}/.config}/jj-server/env
#
# Sourcing this file automatically runs jj_server_load_env unless
# JJ_SERVER_LOAD_ENV_DEFER=1 is set. Repeated loads within the same shell are
# idempotent via _JJ_SERVER_ENV_LOADED (pass --force to reload).

_jj_server_load_env_source_dir() {
  local src="${BASH_SOURCE[0]}"
  cd "$(dirname "${src}")" && pwd
}

jj_server_repo_root() {
  if [[ -n "${JJ_SERVER_REPO_ROOT:-}" ]]; then
    printf '%s\n' "${JJ_SERVER_REPO_ROOT}"
    return 0
  fi
  if [[ -n "${REPO_ROOT:-}" ]]; then
    printf '%s\n' "${REPO_ROOT}"
    return 0
  fi
  local lib_dir
  lib_dir="$(_jj_server_load_env_source_dir)"
  cd "${lib_dir}/../.." && pwd
}

# Expands simple ${VAR} and ${VAR:-default} references against already-set
# shell/environment variables without using eval.
_jj_server_expand_vars() {
  local rest="$1"
  local result=""
  local prefix="" var_name="" has_default="" default_val="" replacement=""

  while [[ "${rest}" == *'$'* ]]; do
    prefix="${rest%%\$*}"
    rest="${rest#*\$}"
    if [[ "${prefix}" == *'\' ]]; then
      result+="${prefix%\\}\$"
      continue
    fi
    result+="${prefix}"
    if [[ "${rest}" =~ ^\{([A-Za-z_][A-Za-z0-9_]*)(:-([^}]*))?\}(.*)$ ]]; then
      var_name="${BASH_REMATCH[1]}"
      has_default="${BASH_REMATCH[2]:-}"
      default_val="${BASH_REMATCH[3]:-}"
      rest="${BASH_REMATCH[4]:-}"
      if [[ -n "${!var_name:-}" ]]; then
        replacement="${!var_name}"
      elif [[ -n "${has_default}" ]]; then
        replacement="${default_val}"
      else
        replacement=""
      fi
      result+="${replacement}"
    else
      result+='$'
    fi
  done
  result+="${rest}"
  printf '%s' "${result}"
}

_jj_server_trim() {
  local s="$1"
  s="${s#"${s%%[![:space:]]*}"}"
  s="${s%"${s##*[![:space:]]}"}"
  printf '%s' "${s}"
}

_jj_server_parse_env_file() {
  local env_file="$1"
  local raw_line="" line="" key="" val="" val_trim=""

  while IFS= read -r raw_line || [[ -n "${raw_line}" ]]; do
    # Strip trailing CR for CRLF compatibility.
    raw_line="${raw_line%$'\r'}"
    line="$(_jj_server_trim "${raw_line}")"

    # Skip blank lines and comments.
    [[ -z "${line}" || "${line}" == \#* ]] && continue

    # Strip optional leading 'export ' prefix.
    if [[ "${line}" =~ ^export[[:space:]]+(.+)$ ]]; then
      line="$(_jj_server_trim "${BASH_REMATCH[1]}")"
    fi

    # Require KEY=VALUE format.
    if [[ "${line}" != *=* ]]; then
      continue
    fi

    key="$(_jj_server_trim "${line%%=*}")"
    val="${line#*=}"

    # Only accept valid shell identifier names.
    if [[ ! "${key}" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
      continue
    fi

    # Caller environment variables ALWAYS win (non-overwriting).
    if [[ -n "${!key:-}" ]]; then
      continue
    fi

    val_trim="$(_jj_server_trim "${val}")"

    if [[ "${val_trim}" == \'*\' && "${#val_trim}" -ge 2 ]]; then
      # Single-quoted: literal contents, no expansion.
      val="${val_trim:1:${#val_trim}-2}"
    elif [[ "${val_trim}" == \"*\" && "${#val_trim}" -ge 2 ]]; then
      # Double-quoted: unescape basic sequences and expand ${VAR}.
      val="${val_trim:1:${#val_trim}-2}"
      val="$(_jj_server_expand_vars "${val}")"
      val="${val//\\\"/\"}"
      val="${val//\\\\/\\}"
    else
      # Unquoted: strip trailing inline comment preceded by whitespace.
      if [[ "${val_trim}" =~ ^(.*[^[:space:]])[[:space:]]+#.*$ ]]; then
        val_trim="$(_jj_server_trim "${BASH_REMATCH[1]}")"
      elif [[ "${val_trim}" == \#* ]]; then
        val_trim=""
      fi
      val="$(_jj_server_expand_vars "${val_trim}")"
    fi

    printf -v "${key}" '%s' "${val}"
    export "${key}"
  done < "${env_file}"
}

_jj_server_bridge_env_vars() {
  # Core GCP / GKE identity (caller non-empty values always preserved).
  GCP_PROJECT_ID="${GCP_PROJECT_ID:-${PROJECT_ID:-${GCP_PROJECT:-my-gcp-project}}}"
  PROJECT_ID="${PROJECT_ID:-${GCP_PROJECT_ID}}"
  GCP_PROJECT="${GCP_PROJECT:-${GCP_PROJECT_ID}}"

  GCP_REGION="${GCP_REGION:-${REGION:-us-central1}}"
  REGION="${REGION:-${GCP_REGION}}"

  GCP_ZONE="${GCP_ZONE:-${ZONE:-${GCP_REGION}-a}}"
  ZONE="${ZONE:-${GCP_ZONE}}"

  GKE_CLUSTER_NAME="${GKE_CLUSTER_NAME:-${CLUSTER_NAME:-jj-server}}"

  GKE_KUBE_CONTEXT="${GKE_KUBE_CONTEXT:-${KUBE_CONTEXT:-gke_${GCP_PROJECT_ID}_${GCP_ZONE}_${GKE_CLUSTER_NAME}}}"
  KUBE_CONTEXT="${KUBE_CONTEXT:-${GKE_KUBE_CONTEXT}}"

  GKE_MASTER_CIDR="${GKE_MASTER_CIDR:-${MASTER_CIDR:-172.16.0.32/28}}"
  MASTER_CIDR="${MASTER_CIDR:-${GKE_MASTER_CIDR}}"

  # Registry / storage.
  if [[ -z "${IMAGE_REGISTRY:-}" ]]; then
    if [[ -n "${AR_REPO:-}" ]]; then
      if [[ "${AR_REPO}" == */* ]]; then
        IMAGE_REGISTRY="${AR_REPO}"
      else
        IMAGE_REGISTRY="${GCP_REGION}-docker.pkg.dev/${GCP_PROJECT_ID}/${AR_REPO}"
      fi
    else
      IMAGE_REGISTRY="${GCP_REGION}-docker.pkg.dev/${GCP_PROJECT_ID}/jj-server"
    fi
  fi
  AR_REPO="${AR_REPO:-${IMAGE_REGISTRY}}"

  GCS_BUCKET="${GCS_BUCKET:-${GCP_PROJECT_ID}-jj-server-blobs}"

  # Endpoints.
  BUILD_HOST="${BUILD_HOST:-build.jj-server.example.com}"
  AGENT_CLI_UPDATER_URL="${AGENT_CLI_UPDATER_URL:-}"
  WORK_ROOT="${WORK_ROOT:-${TMPDIR:-/tmp}/jj-server-work}"

  # Optional credentials / secret URIs (never default to hardcoded secrets).
  MINIO_ACCESS_KEY="${MINIO_ACCESS_KEY:-}"
  MINIO_SECRET_KEY="${MINIO_SECRET_KEY:-}"
  GEMINI_API_KEY_CREDENTIAL_URI="${GEMINI_API_KEY_CREDENTIAL_URI:-secret://jj-server/gemini-api-key}"

  export \
    GCP_PROJECT_ID PROJECT_ID GCP_PROJECT \
    GCP_REGION REGION \
    GCP_ZONE ZONE \
    GKE_CLUSTER_NAME \
    GKE_KUBE_CONTEXT KUBE_CONTEXT \
    GKE_MASTER_CIDR MASTER_CIDR \
    IMAGE_REGISTRY AR_REPO \
    GCS_BUCKET \
    BUILD_HOST \
    AGENT_CLI_UPDATER_URL \
    WORK_ROOT \
    MINIO_ACCESS_KEY MINIO_SECRET_KEY \
    GEMINI_API_KEY_CREDENTIAL_URI
}

jj_server_load_env() {
  local force=0
  if [[ "${1:-}" == "--force" ]]; then
    force=1
  fi

  if [[ "${force}" != "1" && "${_JJ_SERVER_ENV_LOADED:-0}" == "1" ]]; then
    return 0
  fi

  local repo_root parent_dir parent_env xdg_env
  repo_root="$(jj_server_repo_root)"
  JJ_SERVER_ENV_LOADED_FILE=""

  if [[ -n "${JJ_SERVER_ENV_FILE:-}" ]]; then
    if [[ ! -r "${JJ_SERVER_ENV_FILE}" || -d "${JJ_SERVER_ENV_FILE}" ]]; then
      printf 'load_env.sh: ERROR: JJ_SERVER_ENV_FILE is not readable: %s\n' "${JJ_SERVER_ENV_FILE}" >&2
      return 1
    fi
    _jj_server_parse_env_file "${JJ_SERVER_ENV_FILE}"
    JJ_SERVER_ENV_LOADED_FILE="${JJ_SERVER_ENV_FILE}"
  else
    parent_dir="$(cd "${repo_root}/.." 2>/dev/null && pwd || true)"
    parent_env="${parent_dir:+${parent_dir}/.env}"
    xdg_env="${XDG_CONFIG_HOME:-${HOME}/.config}/jj-server/env"

    if [[ -n "${parent_env}" && -r "${parent_env}" && ! -d "${parent_env}" ]]; then
      _jj_server_parse_env_file "${parent_env}"
      JJ_SERVER_ENV_LOADED_FILE="${parent_env}"
    fi

    if [[ -z "${JJ_SERVER_ENV_LOADED_FILE}" && -r "${xdg_env}" && ! -d "${xdg_env}" ]]; then
      _jj_server_parse_env_file "${xdg_env}"
      JJ_SERVER_ENV_LOADED_FILE="${xdg_env}"
    fi
  fi

  _jj_server_bridge_env_vars
  _JJ_SERVER_ENV_LOADED=1
  export JJ_SERVER_ENV_LOADED_FILE
  return 0
}

# Fails fast with exit 2 when GCP_PROJECT_ID is unset or a generic placeholder.
# Optional arguments name additional environment variables that must be non-empty.
jj_server_require_live_env() {
  local project="${GCP_PROJECT_ID:-}"
  case "${project}" in
    ""|"my-gcp-project"|"<YOUR_GCP_PROJECT>"|"example-gcp-project")
      printf 'ERROR: GCP_PROJECT_ID is unset or still set to placeholder (%s).\n' "${project:-<empty>}" >&2
      printf 'Copy .env.example to ../.env or %s/jj-server/env, or set JJ_SERVER_ENV_FILE / GCP_PROJECT_ID.\n' \
        "${XDG_CONFIG_HOME:-${HOME}/.config}" >&2
      exit 2
      ;;
  esac

  local var_name
  for var_name in "$@"; do
    if [[ ! "${var_name}" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
      printf 'ERROR: invalid variable name passed to jj_server_require_live_env: %s\n' "${var_name}" >&2
      exit 2
    fi
    if [[ -z "${!var_name:-}" ]]; then
      printf 'ERROR: required live environment variable %s is unset or empty.\n' "${var_name}" >&2
      exit 2
    fi
  done
}

if [[ "${JJ_SERVER_LOAD_ENV_DEFER:-0}" != "1" ]]; then
  jj_server_load_env
fi
