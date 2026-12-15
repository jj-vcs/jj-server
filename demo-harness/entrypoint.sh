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

# Entrypoint for demo-agent-jj-lite / demo-agent-jj demo-harness containers
# (demo and benchmark test harness, not core jj-server; direct Agent Substrate
# execution via embedded demo-agentd and pure Kubernetes Pods).
set -euo pipefail

if [[ -n "${AGENT_CLI_BIN:-${AGY_BIN:-}}" ]]; then
  export AGENT_CLI_BIN="${AGENT_CLI_BIN:-${AGY_BIN:-}}"
fi
export JJ_SERVER_CLIENT_MODE="${JJ_SERVER_CLIENT_MODE:-jj}"
export WORKSPACE_DIR="${WORKSPACE_DIR:-/workspace}"
export PYTHONDONTWRITEBYTECODE="${PYTHONDONTWRITEBYTECODE:-1}"
export PYTEST_ADDOPTS="${PYTEST_ADDOPTS:--p no:cacheprovider}"
export CI="${CI:-true}"
export TERM="${TERM:-dumb}"

case "${JJ_SERVER_CLIENT_MODE}" in
  jj-lite|jj)
    ;;
  *)
    printf 'entrypoint.sh: unsupported JJ_SERVER_CLIENT_MODE %q (expected jj-lite or jj)\n' \
      "${JJ_SERVER_CLIENT_MODE}" >&2
    exit 2
    ;;
esac

# Toggle `/usr/local/bin/jj` -> `jj-lite` or `jj-client` when flavor binaries are installed.
JJ_BIN_DIR="${JJ_SERVER_CLIENT_BIN_DIR:-/usr/local/bin}"
JJ_LITE_BIN="${JJ_BIN_DIR}/jj-lite"
JJ_CLIENT_BIN="${JJ_BIN_DIR}/jj-client"
JJ_LINK="${JJ_BIN_DIR}/jj"
JJ_SELECTED=""
if [[ -n "${JJ_SERVER_CLIENT_BIN_DIR:-}" || -x "${JJ_LITE_BIN}" || -x "${JJ_CLIENT_BIN}" ]]; then
  if [[ "${JJ_SERVER_CLIENT_MODE}" == "jj" ]]; then
    if [[ ! -x "${JJ_CLIENT_BIN}" ]]; then
      printf 'entrypoint.sh: JJ_SERVER_CLIENT_MODE=jj requested, but %s is not installed (use demo-agent-jj image)\n' \
        "${JJ_CLIENT_BIN}" >&2
      exit 2
    fi
    JJ_SELECTED="${JJ_CLIENT_BIN}"
  else
    if [[ ! -x "${JJ_LITE_BIN}" ]]; then
      printf 'entrypoint.sh: JJ_SERVER_CLIENT_MODE=jj-lite requested, but %s is not installed (use demo-agent-jj-lite image)\n' \
        "${JJ_LITE_BIN}" >&2
      exit 2
    fi
    JJ_SELECTED="${JJ_LITE_BIN}"
  fi

  current_target=""
  if [[ -L "${JJ_LINK}" ]]; then
    current_target="$(readlink -f "${JJ_LINK}" 2>/dev/null || true)"
  fi
  selected_real="$(readlink -f "${JJ_SELECTED}" 2>/dev/null || printf '%s' "${JJ_SELECTED}")"
  if [[ "${current_target}" != "${selected_real}" ]]; then
    if ! ln -sfn "${JJ_SELECTED}" "${JJ_LINK}" 2>/dev/null; then
      # Fallback for non-root UID / readOnlyRootFilesystem containers.
      shim_dir="${JJ_SERVER_RUNTIME_BIN_DIR:-/run/jj-server/bin}"
      mkdir -p "${shim_dir}"
      ln -sfn "${JJ_SELECTED}" "${shim_dir}/jj"
      export PATH="${shim_dir}:${PATH}"
    fi
  fi
  if [[ -z "${JJ_BIN:-}" || "${JJ_BIN}" == "${JJ_LITE_BIN}" || "${JJ_BIN}" == "${JJ_CLIENT_BIN}" || "${JJ_BIN}" == "${JJ_LINK}" ]]; then
    export JJ_BIN="${JJ_SELECTED}"
  fi
fi

if [[ -x "${JJ_BIN_DIR}/jj-vfs" && -z "${JJ_VFS_BIN:-}" && -z "${JJ_SERVER_VFS_BIN:-}" ]]; then
  export JJ_SERVER_VFS_BIN="${JJ_BIN_DIR}/jj-vfs"
fi

if [[ "${JJ_SERVER_CLIENT_MODE}" == "jj" ]]; then
  export JJ_USER="${JJ_USER:-JJ Server Agent}"
  export JJ_EMAIL="${JJ_EMAIL:-agent@jj-server.local}"
fi

JJ_LOG_BIN="${JJ_SELECTED:-${JJ_BIN:-$(command -v jj 2>/dev/null || printf 'jj')}}"
printf 'entrypoint.sh: client_mode=%s bin=%s\n' "${JJ_SERVER_CLIENT_MODE}" "${JJ_LOG_BIN}" >&2

# Trust Agent Substrate egress CA bundle automatically when mounted by atelet.
if [[ -z "${ATE_TRUST_BUNDLE:-}" ]]; then
  if [[ -s "/etc/ate/ca-bundle.crt" ]]; then
    ATE_TRUST_BUNDLE="/etc/ate/ca-bundle.crt"
  else
    ATE_TRUST_BUNDLE="/run/ate/egress-trust-bundle/trust-bundle.pem"
  fi
fi
if [[ -s "${ATE_TRUST_BUNDLE}" ]]; then
  export ATE_TRUST_BUNDLE
  export SSL_CERT_FILE="${SSL_CERT_FILE:-${ATE_TRUST_BUNDLE}}"
  export REQUESTS_CA_BUNDLE="${REQUESTS_CA_BUNDLE:-${ATE_TRUST_BUNDLE}}"
  export NODE_EXTRA_CA_CERTS="${NODE_EXTRA_CA_CERTS:-${ATE_TRUST_BUNDLE}}"
fi

mkdir -p "${WORKSPACE_DIR}" 2>/dev/null || true

if [[ "$#" -gt 0 ]]; then
  exec "$@"
fi

# Default to the embedded direct-Substrate HTTP task runner (demo-agentd) when no command is passed.
DEMO_AGENTD_BIN="${DEMO_AGENTD_BIN:-/usr/local/bin/demo-agentd}"
if [[ -x "${DEMO_AGENTD_BIN}" ]]; then
  exec "${DEMO_AGENTD_BIN}"
fi

printf 'entrypoint.sh: demo-agentd binary not found at %s\n' "${DEMO_AGENTD_BIN}" >&2
exit 127
