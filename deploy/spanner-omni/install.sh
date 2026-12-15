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

# Installs a 3-node single-zone Spanner Omni cluster on GKE using the official
# OCI Helm chart (oci://us-docker.pkg.dev/spanner-omni/charts/spanner-omni
# version 2.0.0, server image 2026.r5.2), waits for all 3 Spanner pods and the
# bootstrap job to become ready, and creates the GoogleSQL `jjserver` database.
#
# Safety:
#   - Pass --dry-run to validate values and print the exact commands without
#     touching any cluster.
#   - Live installation requires --allow-live or SPANNER_OMNI_ALLOW_LIVE=1.
#   - Never passes --set skipPrepareUpgrade=true.
#
# Usage:
#   ./deploy/spanner-omni/install.sh --dry-run
#   SPANNER_OMNI_ALLOW_LIVE=1 ./deploy/spanner-omni/install.sh
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VALUES_FILE="${VALUES_FILE:-${SCRIPT_DIR}/values-gke-3node.yaml}"

CHART_OCI="${CHART_OCI:-oci://us-docker.pkg.dev/spanner-omni/charts/spanner-omni}"
CHART_VERSION="${CHART_VERSION:-2.0.0}"
RELEASE_NAME="${RELEASE_NAME:-spanner}"
NAMESPACE="${NAMESPACE:-spanner-ns}"
DATABASE_NAME="${DATABASE_NAME:-jjserver}"
EXPECTED_REPLICAS="${EXPECTED_REPLICAS:-3}"

DRY_RUN=0
ALLOW_LIVE="${SPANNER_OMNI_ALLOW_LIVE:-0}"
RECREATE_NAMESPACE=0
SKIP_DB_CREATE=0

usage() {
  cat <<EOF
Usage: $(basename "$0") [options]

Options:
  --dry-run                  Validate configuration and print commands without mutating the cluster.
  --allow-live               Allow live cluster changes (or set SPANNER_OMNI_ALLOW_LIVE=1).
  --namespace <name>         Target Kubernetes namespace (default: ${NAMESPACE}).
  --release <name>           Helm release name (default: ${RELEASE_NAME}).
  --database <name>          GoogleSQL database name to create (default: ${DATABASE_NAME}).
  --chart-version <version>  Spanner Omni OCI chart version (default: ${CHART_VERSION}).
  --values <path>            Path to Helm values YAML (default: ${VALUES_FILE}).
  --recreate-namespace       Delete and recreate the target namespace before install.
  --skip-db-create           Skip creating the GoogleSQL database after install.
  -h, --help                 Show this help message.
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    --allow-live)
      ALLOW_LIVE=1
      shift
      ;;
    --namespace)
      NAMESPACE="${2:?--namespace requires a value}"
      shift 2
      ;;
    --release)
      RELEASE_NAME="${2:?--release requires a value}"
      shift 2
      ;;
    --database)
      DATABASE_NAME="${2:?--database requires a value}"
      shift 2
      ;;
    --chart-version)
      CHART_VERSION="${2:?--chart-version requires a value}"
      shift 2
      ;;
    --values)
      VALUES_FILE="${2:?--values requires a value}"
      shift 2
      ;;
    --recreate-namespace)
      RECREATE_NAMESPACE=1
      shift
      ;;
    --skip-db-create)
      SKIP_DB_CREATE=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "ERROR: unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

log() {
  printf '[spanner-omni-install %s] %s\n' "$(date -u +%H:%M:%SZ)" "$*"
}

die() {
  printf '[spanner-omni-install ERROR] %s\n' "$*" >&2
  exit 1
}

[[ -f "${VALUES_FILE}" ]] || die "values file not found: ${VALUES_FILE}"

# Validate critical invariants in values-gke-3node.yaml before printing or running anything.
if command -v python3 >/dev/null 2>&1; then
  python3 - "${VALUES_FILE}" <<'PY'
import sys
import yaml

with open(sys.argv[1], "r", encoding="utf-8") as fh:
    cfg = yaml.safe_load(fh)

assert isinstance(cfg, dict), "values file must parse as a YAML mapping"
assert cfg.get("skipPrepareUpgrade") is not True, "skipPrepareUpgrade must never be true"
assert (cfg.get("global") or {}).get("platform") == "gke", "global.platform must be gke"
assert (cfg.get("image") or {}).get("tag") == "2026.r5.2", "image.tag must be pinned to 2026.r5.2"
assert (cfg.get("deployment") or {}).get("replicasPerZone") == 3, "deployment.replicasPerZone must be 3"
assert (cfg.get("deployment") or {}).get("rootServersPerZone") == 3, "deployment.rootServersPerZone must be 3"
assert (cfg.get("service") or {}).get("type") == "ClusterIP", "service.type must be ClusterIP"
# Upstream Spanner Omni chart key: disables the Spanner Omni UI pod.
assert (cfg.get("console") or {}).get("enabled") is False, "Spanner Omni UI console.enabled must be false"
assert cfg.get("dataStorageClass") == "premium-rwo", "dataStorageClass must be premium-rwo"
assert cfg.get("logsStorageClass") == "standard-rwo", "logsStorageClass must be standard-rwo"
assert ((cfg.get("storage") or {}).get("data") or {}).get("size") == "100Gi", "storage.data.size must be 100Gi"
assert ((cfg.get("storage") or {}).get("logs") or {}).get("size") == "20Gi", "storage.logs.size must be 20Gi"
assert (cfg.get("monitoring") or {}).get("enabled") is False, "monitoring.enabled must be false"
PY
fi

HELM_CMD=(
  helm upgrade --install "${RELEASE_NAME}" "${CHART_OCI}"
  --version "${CHART_VERSION}"
  --namespace "${NAMESPACE}"
  --create-namespace
  -f "${VALUES_FILE}"
  --wait
  --timeout 15m
)

if [[ "${DRY_RUN}" == "1" ]]; then
  log "DRY_RUN: validated ${VALUES_FILE}"
  if [[ "${RECREATE_NAMESPACE}" == "1" ]]; then
    echo "kubectl delete namespace ${NAMESPACE} --ignore-not-found=true --wait=true"
  fi
  echo "kubectl create namespace ${NAMESPACE} --dry-run=client -o yaml | kubectl apply -f -"
  printf '%q ' "${HELM_CMD[@]}"
  echo
  echo "kubectl -n ${NAMESPACE} wait --for=condition=Ready pod -l app.kubernetes.io/component=spanner --timeout=900s"
  echo "kubectl -n ${NAMESPACE} wait --for=condition=Complete job -l app.kubernetes.io/component=bootstrap --timeout=600s"
  if [[ "${SKIP_DB_CREATE}" == "0" ]]; then
    echo "SPANNER_POD=\$(kubectl -n ${NAMESPACE} get pods -l app.kubernetes.io/component=spanner -o jsonpath='{.items[0].metadata.name}')"
    echo "kubectl -n ${NAMESPACE} exec \"\${SPANNER_POD}\" -- /google/spanner/bin/spanner --suppress-license-warning databases create ${DATABASE_NAME} --database-dialect=GOOGLE_STANDARD_SQL"
  fi
  log "DRY_RUN complete (endpoint: http://spanner.${NAMESPACE}.svc.cluster.local:15000, database: instances/default/databases/${DATABASE_NAME})."
  exit 0
fi

if [[ "${ALLOW_LIVE}" != "1" ]]; then
  die "refusing live mutation without --allow-live or SPANNER_OMNI_ALLOW_LIVE=1 (pass --dry-run to preview)"
fi

command -v kubectl >/dev/null 2>&1 || die "kubectl not found on PATH"
command -v helm >/dev/null 2>&1 || die "helm not found on PATH"

if ! helm upgrade --help >/dev/null 2>&1; then
  die "local helm ($(command -v helm)) is a template-only build without 'upgrade' or OCI pull support; run with standard Helm v3.14+ (or an in-cluster Helm runner job)"
fi

if [[ "${RECREATE_NAMESPACE}" == "1" ]]; then
  log "Deleting existing namespace ${NAMESPACE}..."
  kubectl delete namespace "${NAMESPACE}" --ignore-not-found=true --wait=true
fi

log "Ensuring namespace ${NAMESPACE} exists..."
kubectl create namespace "${NAMESPACE}" --dry-run=client -o yaml | kubectl apply -f -

log "Installing ${RELEASE_NAME} from ${CHART_OCI} (version ${CHART_VERSION})..."
"${HELM_CMD[@]}"

log "Waiting for ${EXPECTED_REPLICAS} Spanner Omni pods in ${NAMESPACE} to become Ready..."
for attempt in $(seq 1 60); do
  pod_count="$(kubectl -n "${NAMESPACE}" get pods -l app.kubernetes.io/component=spanner --no-headers 2>/dev/null | wc -l | tr -d ' ')"
  if [[ "${pod_count}" -ge "${EXPECTED_REPLICAS}" ]]; then
    break
  fi
  if [[ "${attempt}" -eq 60 ]]; then
    die "timed out waiting for ${EXPECTED_REPLICAS} spanner pods (found ${pod_count})"
  fi
  sleep 5
done

kubectl -n "${NAMESPACE}" wait --for=condition=Ready pod -l app.kubernetes.io/component=spanner --timeout=900s
kubectl -n "${NAMESPACE}" wait --for=condition=Complete job -l app.kubernetes.io/component=bootstrap --timeout=600s

SPANNER_POD="$(kubectl -n "${NAMESPACE}" get pods -l app.kubernetes.io/component=spanner -o jsonpath='{.items[0].metadata.name}')"
[[ -n "${SPANNER_POD}" ]] || die "no Spanner Omni pod found with label app.kubernetes.io/component=spanner"

if [[ "${SKIP_DB_CREATE}" == "0" ]]; then
  log "Creating GoogleSQL database '${DATABASE_NAME}' via pod ${SPANNER_POD}..."
  if kubectl -n "${NAMESPACE}" exec "${SPANNER_POD}" -- \
      /google/spanner/bin/spanner --suppress-license-warning databases list \
      | grep -qw "${DATABASE_NAME}"; then
    log "Database '${DATABASE_NAME}' already exists."
  else
    kubectl -n "${NAMESPACE}" exec "${SPANNER_POD}" -- \
      /google/spanner/bin/spanner --suppress-license-warning \
      databases create "${DATABASE_NAME}" \
      --database-dialect=GOOGLE_STANDARD_SQL
  fi
fi

log "Spanner Omni ready:"
log "  Endpoint: http://spanner.${NAMESPACE}.svc.cluster.local:15000"
log "  Database: instances/default/databases/${DATABASE_NAME}"
log "  Deploy jj-server against Spanner Graph:"
log "    helm template jj-server deploy/charts/jj-server --include-crds \\"
log "      --set global.imageRegistry=<YOUR_REGISTRY> \\"
log "      --set storage.datastore=spanner-graph \\"
log "      --set storage.spanner.endpoint=http://spanner.${NAMESPACE}.svc.cluster.local:15000 \\"
log "      --set storage.spanner.database=instances/default/databases/${DATABASE_NAME} \\"
log "      | kubectl apply -f -"
