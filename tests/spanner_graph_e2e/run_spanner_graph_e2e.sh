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

# Zero-mocks live Spanner Graph E2E, ISO GQL, GCS/local blobstore, and
# Bazel-toggle verification driver for jj-server on GKE.
#
# Usage:
#   run_spanner_graph_e2e.sh [--dry-run] [--report-only] [--check-helm-offline]
#                            [--run-id ID] [--out-dir DIR] [--report-out FILE]
#                            [--system-ns NS] [--agent-ns NS]
#                            [--bazel-disabled-ns NS] [--local-blob-ns NS]
#                            [--gcs-blob-ns NS] [--concurrency N]
#                            [--values FILE] [--helm-set K=V]
#
# Refuses live execution unless SPANNER_GRAPH_E2E_ALLOW_LIVE=1 or --allow-live
# is set (not required for --dry-run or --report-only).
# Raw JSON outputs stay strictly under:
#   ${WORK_ROOT}/spanner_graph_e2e/<run_id>/
# (never inside the repository tree). Spanner Omni in spanner-ns is NEVER deleted.
set -euo pipefail
shopt -s inherit_errexit

export PATH="${HOME}/.local/bin:${HOME}/.cargo/bin:${PATH}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
JJS_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
# shellcheck source=../../tools/lib/load_env.sh
source "${JJS_ROOT}/tools/lib/load_env.sh"

RUN_ID="${RUN_ID:-sg$(date -u +%m%d%H%M%S)}"
KUBE_CONTEXT="${KUBE_CONTEXT:-${GKE_KUBE_CONTEXT}}"
CHART_DIR="${CHART_DIR:-${JJS_ROOT}/deploy/charts/jj-server}"
PROTO_DIR="${PROTO_DIR:-${JJS_ROOT}/proto}"
BASELINE_REPORT="${BASELINE_REPORT:-}"
REPORT_OUT="${REPORT_OUT:-${SCRIPT_DIR}/REPORT.md}"

DEFAULT_OUT_ROOT="${WORK_ROOT}/spanner_graph_e2e"
if [[ "${DEFAULT_OUT_ROOT}" == "${JJS_ROOT}" || "${DEFAULT_OUT_ROOT}" == "${JJS_ROOT}"/* ]]; then
  DEFAULT_OUT_ROOT="/tmp/jj-server-work/spanner_graph_e2e"
fi
OUT_DIR="${OUT_DIR:-${DEFAULT_OUT_ROOT}/${RUN_ID}}"
GOCACHE="${GOCACHE:-${DEFAULT_OUT_ROOT}/go-cache}"

SPANNER_NS="${SPANNER_NS:-spanner-ns}"
SPANNER_POD="${SPANNER_POD:-spanner-a-rt-0}"
SPANNER_BIN="${SPANNER_BIN:-/google/spanner/bin/spanner}"
SPANNER_DATABASE="${SPANNER_DATABASE:-jjserver}"
SPANNER_ENDPOINT="${SPANNER_ENDPOINT:-http://spanner.spanner-ns.svc.cluster.local:15000}"
SPANNER_CLI_ENDPOINT="${SPANNER_CLI_ENDPOINT:-dns:///localhost:15000}"
SPANNER_EXPECTED_PODS="${SPANNER_EXPECTED_PODS:-3}"
SPANNER_GRAPH_NAME="${SPANNER_GRAPH_NAME:-JjServerMetadataGraph}"
SPANNER_META_GRAPH_NAME="${SPANNER_META_GRAPH_NAME:-MetaProvenanceGraph}"

SYSTEM_NS="${SYSTEM_NS:-jj-server-system}"
AGENT_NS="${AGENT_NS:-jj-server-agents}"
BUILD_NS="${BUILD_NS:-jj-server-build}"
BAZEL_DISABLED_NS="${BAZEL_DISABLED_NS:-}"
LOCAL_BLOB_NS="${LOCAL_BLOB_NS:-}"
GCS_BLOB_NS="${GCS_BLOB_NS:-}"

IMAGE_REGISTRY="${IMAGE_REGISTRY:-${GCP_REGION}-docker.pkg.dev/${GCP_PROJECT_ID}/jj-server}"
IMAGE_TAG="${IMAGE_TAG:-v0.1.0}"
CONCURRENCY="${CONCURRENCY:-20}"
COMMITS_PER_SANDBOX="${COMMITS_PER_SANDBOX:-10}"
RECONCILE_ROUNDS="${RECONCILE_ROUNDS:-3}"
COMMIT_CHAIN_DEPTH="${COMMIT_CHAIN_DEPTH:-5}"
GCS_BUCKET="${GCS_BUCKET:-${GCP_PROJECT_ID}-jj-server-blobs}"
GCS_PREFIX="${GCS_PREFIX:-spanner-graph-e2e}"
GCS_TOKEN_FILE="${GCS_TOKEN_FILE:-${HOME}/.config/gcp/agent_oauth_token}"

DRY_RUN=0
REPORT_ONLY=0
ALLOW_LIVE="${SPANNER_GRAPH_E2E_ALLOW_LIVE:-0}"
CHECK_HELM_OFFLINE=0
VALUES_FILES=()
HELM_SET_ARGS=()
EXTRA_GO_ARGS=()
E2E_BIN=""

log() { printf '[spanner-graph-e2e %s] %s\n' "$(date -u +%H:%M:%SZ)" "$*" >&2; }
die() { log "ERROR: $*"; exit 2; }

guard_outside_repo() {
  local raw="$1"
  local label="$2"
  local jjs_real
  jjs_real="$(realpath "${JJS_ROOT}")"
  if [[ "${raw}" == "${JJS_ROOT}" || "${raw}" == "${JJS_ROOT}"/* || "${raw}" == "${jjs_real}" || "${raw}" == "${jjs_real}"/* ]]; then
    die "${label} (${raw}) must never point inside the repository tree"
  fi
  mkdir -p "${raw}"
  local real
  real="$(realpath "${raw}")"
  if [[ "${real}" == "${jjs_real}" || "${real}" == "${jjs_real}"/* ]]; then
    die "${label} (${real}) must never point inside the repository tree"
  fi
}

cleanup() {
  set +e
  if [[ "${DRY_RUN}" == "0" && "${REPORT_ONLY}" == "0" && "${ALLOW_LIVE}" == "1" ]]; then
    # Sweep only ephemeral harness sandbox pods/NetworkPolicies; never touch spanner-ns.
    kubectl --context "${KUBE_CONTEXT}" -n "${AGENT_NS}" delete pods,networkpolicies \
      -l "app.kubernetes.io/managed-by=spanner-graph-e2e" --ignore-not-found --wait=false >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT INT TERM

parse_args() {
  while [[ "$#" -gt 0 ]]; do
    case "$1" in
      --dry-run)
        DRY_RUN=1
        shift
        ;;
      --report-only)
        REPORT_ONLY=1
        shift
        ;;
      --allow-live)
        ALLOW_LIVE=1
        shift
        ;;
      --check-helm-offline)
        CHECK_HELM_OFFLINE=1
        shift
        ;;
      --run-id)
        RUN_ID="$2"
        OUT_DIR="${DEFAULT_OUT_ROOT}/${RUN_ID}"
        shift 2
        ;;
      --out-dir)
        OUT_DIR="$2"
        shift 2
        ;;
      --report-out)
        REPORT_OUT="$2"
        shift 2
        ;;
      --baseline-report)
        BASELINE_REPORT="$2"
        shift 2
        ;;
      --chart-dir)
        CHART_DIR="$2"
        shift 2
        ;;
      --system-ns)
        SYSTEM_NS="$2"
        shift 2
        ;;
      --agent-ns)
        AGENT_NS="$2"
        shift 2
        ;;
      --bazel-disabled-ns)
        BAZEL_DISABLED_NS="$2"
        shift 2
        ;;
      --local-blob-ns)
        LOCAL_BLOB_NS="$2"
        shift 2
        ;;
      --gcs-blob-ns)
        GCS_BLOB_NS="$2"
        shift 2
        ;;
      --concurrency)
        CONCURRENCY="$2"
        shift 2
        ;;
      --image-tag)
        IMAGE_TAG="$2"
        shift 2
        ;;
      --gcs-bucket)
        GCS_BUCKET="$2"
        shift 2
        ;;
      --values|-f)
        VALUES_FILES+=("$2")
        shift 2
        ;;
      --helm-set)
        HELM_SET_ARGS+=("$2")
        shift 2
        ;;
      -h|--help)
        sed -n '1,22p' "$0"
        exit 0
        ;;
      *)
        EXTRA_GO_ARGS+=("$1")
        shift
        ;;
    esac
  done
}

build_harness() {
  guard_outside_repo "${OUT_DIR}" "OUT_DIR"
  guard_outside_repo "${GOCACHE}" "GOCACHE"
  local bin_dir="${OUT_DIR}/bin"
  mkdir -p "${bin_dir}"
  E2E_BIN="${bin_dir}/spanner_graph_e2e"
  log "building Spanner Graph E2E binary (GOPROXY=off) -> ${E2E_BIN}"
  (
    cd "${SCRIPT_DIR}"
    GOPROXY=off GOCACHE="${GOCACHE}" CGO_ENABLED=0 go build -o "${E2E_BIN}" ./cmd/spanner_graph_e2e
  )
}

run_preflight() {
  local missing=() b
  for b in bash go kubectl helm grpcurl; do
    command -v "${b}" >/dev/null 2>&1 || missing+=("${b}")
  done
  if (( ${#missing[@]} > 0 )); then
    if [[ "${DRY_RUN}" == "1" || "${REPORT_ONLY}" == "1" ]]; then
      log "note: tools absent on PATH: ${missing[*]}"
    else
      die "missing required tools on PATH: ${missing[*]}"
    fi
  fi
  bash -n "${SCRIPT_DIR}/run_spanner_graph_e2e.sh" || die "bash -n failed"
  (
    cd "${SCRIPT_DIR}"
    GOPROXY=off GOCACHE="${GOCACHE}" go test -race -count=1 ./...
  )
}

main() {
  parse_args "$@"
  guard_outside_repo "${OUT_DIR}" "OUT_DIR"
  guard_outside_repo "${GOCACHE}" "GOCACHE"

  if [[ "${DRY_RUN}" == "0" && "${REPORT_ONLY}" == "0" ]]; then
    if [[ "${ALLOW_LIVE}" != "1" ]]; then
      die "refusing live execution without SPANNER_GRAPH_E2E_ALLOW_LIVE=1 or --allow-live (pass --dry-run to validate offline)"
    fi
    jj_server_require_live_env
  fi

  run_preflight
  build_harness

  local args=(
    --run-id "${RUN_ID}"
    --kube-context "${KUBE_CONTEXT}"
    --chart-dir "${CHART_DIR}"
    --proto-dir "${PROTO_DIR}"
    --out-dir "${OUT_DIR}"
    --spanner-ns "${SPANNER_NS}"
    --spanner-pod "${SPANNER_POD}"
    --spanner-bin "${SPANNER_BIN}"
    --spanner-database "${SPANNER_DATABASE}"
    --spanner-endpoint "${SPANNER_ENDPOINT}"
    --spanner-cli-endpoint "${SPANNER_CLI_ENDPOINT}"
    --spanner-expected-pods "${SPANNER_EXPECTED_PODS}"
    --graph-name "${SPANNER_GRAPH_NAME}"
    --meta-graph-name "${SPANNER_META_GRAPH_NAME}"
    --system-ns "${SYSTEM_NS}"
    --agent-ns "${AGENT_NS}"
    --build-ns "${BUILD_NS}"
    --image-registry "${IMAGE_REGISTRY}"
    --image-tag "${IMAGE_TAG}"
    --concurrency "${CONCURRENCY}"
    --commits-per-sandbox "${COMMITS_PER_SANDBOX}"
    --reconcile-rounds "${RECONCILE_ROUNDS}"
    --commit-chain-depth "${COMMIT_CHAIN_DEPTH}"
    --gcs-bucket "${GCS_BUCKET}"
    --gcs-prefix "${GCS_PREFIX}"
    --gcs-token-file "${GCS_TOKEN_FILE}"
  )

  if [[ -n "${BASELINE_REPORT}" ]]; then
    args+=(--baseline-report "${BASELINE_REPORT}")
  fi
  if [[ -n "${BAZEL_DISABLED_NS}" ]]; then
    args+=(--bazel-disabled-ns "${BAZEL_DISABLED_NS}")
  fi
  if [[ -n "${LOCAL_BLOB_NS}" ]]; then
    args+=(--local-blob-ns "${LOCAL_BLOB_NS}")
  fi
  if [[ -n "${GCS_BLOB_NS}" ]]; then
    args+=(--gcs-blob-ns "${GCS_BLOB_NS}")
  fi
  if [[ -n "${REPORT_OUT}" && "${DRY_RUN}" == "0" ]]; then
    args+=(--report-out "${REPORT_OUT}")
  fi
  if [[ "${DRY_RUN}" == "1" ]]; then
    args+=(--dry-run)
  fi
  if [[ "${REPORT_ONLY}" == "1" ]]; then
    args+=(--report-only)
  fi
  if [[ "${ALLOW_LIVE}" == "1" && "${DRY_RUN}" == "0" && "${REPORT_ONLY}" == "0" ]]; then
    args+=(--allow-live)
  fi
  if [[ "${CHECK_HELM_OFFLINE}" == "1" ]]; then
    args+=(--check-helm-offline)
  fi

  local vf hs
  for vf in "${VALUES_FILES[@]+"${VALUES_FILES[@]}"}"; do
    args+=(--values "${vf}")
  done
  for hs in "${HELM_SET_ARGS[@]+"${HELM_SET_ARGS[@]}"}"; do
    args+=(--helm-set "${hs}")
  done
  for extra in "${EXTRA_GO_ARGS[@]+"${EXTRA_GO_ARGS[@]}"}"; do
    args+=("${extra}")
  done

  log "invoking ${E2E_BIN} (run_id=${RUN_ID}, out_dir=${OUT_DIR})"
  "${E2E_BIN}" "${args[@]}"
}

main "$@"
