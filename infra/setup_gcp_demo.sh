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

# End-to-end idempotent GCP, GKE 1.37+, and Agent Substrate v1.0.1 bootstrap
# script for the JJ Server OSS Summit demo.
#
# Usage:
#   PROJECT_ID=my-gcp-project ./infra/setup_gcp_demo.sh --dry-run
#   PROJECT_ID=my-gcp-project ./infra/setup_gcp_demo.sh --profile full
#   PROJECT_ID=my-gcp-project ./infra/setup_gcp_demo.sh --profile dev
#   PROJECT_ID=my-gcp-project OPERATOR_MEMBER=user:alice@example.com \
#     ./infra/setup_gcp_demo.sh --step operator-iam
set -euo pipefail

export PATH="${HOME}/.local/bin:${PATH}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
_CALLER_PROJECT_ID="${PROJECT_ID:-${GCP_PROJECT_ID:-${GCP_PROJECT:-}}}"
_CALLER_AR_REPO="${AR_REPO:-}"
_CALLER_CLUSTER_NAME="${CLUSTER_NAME:-}"
# shellcheck source=../tools/lib/load_env.sh
source "${REPO_ROOT}/tools/lib/load_env.sh"

PROJECT_ID="${_CALLER_PROJECT_ID:-${GCP_PROJECT_ID}}"
OPERATOR_MEMBER="${OPERATOR_MEMBER:-}"
CLUSTER_NAME="${_CALLER_CLUSTER_NAME:-${GKE_CLUSTER_NAME}}"
GKE_VERSION="${GKE_VERSION:-1.37.2-gke.1606000}"
AR_REPO="${_CALLER_AR_REPO:-}"
if [[ -z "${AR_REPO}" ]]; then
  # Other registries (Docker Hub, GHCR, localhost) carry no repository name for this project.
  if [[ "${IMAGE_REGISTRY}" =~ ^[a-z0-9-]+-docker\.pkg\.dev/[^/]+/([^/]+) ]]; then
    AR_REPO="${BASH_REMATCH[1]}"
  else
    AR_REPO="jj-server"
  fi
fi
AR_REPO="${AR_REPO##*/}"
NETWORK="${NETWORK:-default}"
ROUTER_NAME="${ROUTER_NAME:-jj-server-router}"
NAT_NAME="${NAT_NAME:-jj-server-nat}"
MASTER_AUTHORIZED_CIDRS="${MASTER_AUTHORIZED_CIDRS:-}"

NODE_GSA_NAME="${NODE_GSA_NAME:-ate-gke-node}"
SNAPSHOT_TRANSFER_GSA_NAME="${SNAPSHOT_TRANSFER_GSA_NAME:-ate-snapshot-transfer}"
GCS_BLOB_GSA_NAME="${GCS_BLOB_GSA_NAME:-jj-server-gcs}"
OTEL_GSA_NAME="${OTEL_GSA_NAME:-bazel-build-otel}"

SNAPSHOT_BUCKET="${SNAPSHOT_BUCKET:-}"
BLOB_BUCKET="${BLOB_BUCKET:-}"
ENABLE_GCS_BLOBSTORE="${ENABLE_GCS_BLOBSTORE:-0}"
ENABLE_BAZEL="${ENABLE_BAZEL:-}"
ENABLE_SPANNER_API="${ENABLE_SPANNER_API:-0}"
ENABLE_HIGH_DENSITY_SYSCTLS="${ENABLE_HIGH_DENSITY_SYSCTLS:-0}"

SUBSTRATE_VERSION="${SUBSTRATE_VERSION:-v1.0.1}"
SUBSTRATE_COMMIT="${SUBSTRATE_COMMIT:-20778a6dbb01f13024642851bb592bf67c9fec05}"
SUBSTRATE_IMAGE_REPO="${SUBSTRATE_IMAGE_REPO:-ghcr.io/agent-substrate/substrate}"
ATEWORKER_GVISOR_IMAGE="${ATEWORKER_GVISOR_IMAGE:-ghcr.io/agent-substrate/substrate/ateworker-gvisor@sha256:fd0c6a46d6c69d485856171e632906e774594bea9d00011a4d7038be3e084a2a}"
KUBECTL_ATE_BIN="${KUBECTL_ATE_BIN:-${HOME}/.local/bin/kubectl-ate}"
KUBECTL_ATE_SHA256="${KUBECTL_ATE_SHA256:-4e0ae7354d34a58bc094b7d9eb640f759d34300cbc23ee5cdbe3f9e7e06ab35b}"
WORK_DIR="${WORK_DIR:-${WORK_ROOT}/gcp-setup}"
ROLLOUT_TIMEOUT="${ROLLOUT_TIMEOUT:-300s}"

SYSTEM_NODES="${SYSTEM_NODES:-2}"
DATA_NODES="${DATA_NODES:-3}"
WORKER_NODES="${WORKER_NODES:-7}"
BUILDER_NODES="${BUILDER_NODES:-5}"
CAS_NODES="${CAS_NODES:-4}"
BUILD_NODES="${BUILD_NODES:-16}"
BUILD_MACHINE_TYPE="${BUILD_MACHINE_TYPE:-n2d-standard-32}"
BUILD_LARGE_NODES="${BUILD_LARGE_NODES:-4}"

MAINT_EXCL_NAME="${MAINT_EXCL_NAME:-jj-server-recording-freeze}"
MAINT_EXCL_START="${MAINT_EXCL_START:-}"
MAINT_EXCL_END="${MAINT_EXCL_END:-}"

PROFILE="full"
STEP="all"
DRY_RUN=0

readonly REQUIRED_APIS=(
  compute.googleapis.com
  container.googleapis.com
  artifactregistry.googleapis.com
  storage.googleapis.com
  iam.googleapis.com
  iamcredentials.googleapis.com
  sts.googleapis.com
  cloudresourcemanager.googleapis.com
  serviceusage.googleapis.com
  monitoring.googleapis.com
  logging.googleapis.com
  cloudtrace.googleapis.com
)

readonly OPERATOR_ROLES=(
  roles/serviceusage.serviceUsageAdmin
  roles/container.admin
  roles/compute.networkAdmin
  roles/artifactregistry.admin
  roles/storage.admin
  roles/iam.serviceAccountAdmin
  roles/iam.serviceAccountUser
  roles/resourcemanager.projectIamAdmin
  roles/monitoring.editor
)

readonly APP_NAMESPACES=(
  jj-server-system
  jj-server-agents
  jj-server-build
)

usage() {
  cat <<EOF
Usage: PROJECT_ID=<gcp-project-id> $(basename "$0") [options]

Reads GCP_PROJECT_ID, GKE_CLUSTER_NAME, and the Artifact Registry repository
name in IMAGE_REGISTRY from the env file (see tools/lib/load_env.sh). Caller
PROJECT_ID, CLUSTER_NAME, and AR_REPO override those values.

Options:
  --project <id>      Target GCP project ID (or set PROJECT_ID env var).
  --profile <mode>    Cluster profile: 'full' (7 pools, default) or 'dev' (1-node c3).
  --step <name>       Stage to execute:
                        all | operator-iam | apis | network | cluster | pools |
                        iam | substrate | addons | freeze | verify
  --operator <member> Principal to grant setup roles in --step operator-iam
                      (for example: user:alice@example.com).
  --enable-gcs        Also create a GCS blobstore bucket and Workload Identity GSA.
  --no-bazel          Skip builders and bazel-build node pools, cert-manager, and Cloud Trace GSA.
  --dry-run           Print all commands without mutating GCP or Kubernetes.
  -h, --help          Show this help message.
EOF
}

log() {
  printf '[jj-server-gcp %s] %s\n' "$(date -u +%H:%M:%SZ)" "$*"
}

die() {
  printf '[jj-server-gcp ERROR] %s\n' "$*" >&2
  exit 1
}

run_cmd() {
  if (( DRY_RUN == 1 )); then
    printf '[dry-run]'
    local arg
    for arg in "$@"; do
      printf ' %q' "${arg}"
    done
    printf '\n'
    return 0
  fi
  "$@"
}

run_cmd_quiet() {
  if (( DRY_RUN == 1 )); then
    run_cmd "$@"
    return 0
  fi
  "$@" >/dev/null
}

parse_args() {
  while (( $# > 0 )); do
    case "$1" in
      --project)
        PROJECT_ID="${2:?--project requires a value}"
        shift 2
        ;;
      --profile)
        PROFILE="${2:?--profile requires 'full' or 'dev'}"
        shift 2
        ;;
      --step)
        STEP="${2:?--step requires a stage name}"
        shift 2
        ;;
      --operator)
        OPERATOR_MEMBER="${2:?--operator requires an IAM member}"
        shift 2
        ;;
      --enable-gcs)
        ENABLE_GCS_BLOBSTORE=1
        shift
        ;;
      --no-bazel)
        ENABLE_BAZEL=0
        shift
        ;;
      --dry-run)
        DRY_RUN=1
        shift
        ;;
      -h|--help)
        usage
        exit 0
        ;;
      *)
        die "Unknown argument: $1"
        ;;
    esac
  done

  if [[ -z "${PROJECT_ID}" ]]; then
    die "Set PROJECT_ID or pass --project <gcp-project-id>."
  fi
  GCP_PROJECT_ID="${PROJECT_ID}"
  if [[ "${PROFILE}" != "full" && "${PROFILE}" != "dev" ]]; then
    die "--profile must be 'full' or 'dev' (got '${PROFILE}')."
  fi
  if [[ -z "${ENABLE_BAZEL}" ]]; then
    if [[ "${PROFILE}" == "dev" ]]; then
      ENABLE_BAZEL=0
    else
      ENABLE_BAZEL=1
    fi
  fi
  if [[ -z "${SNAPSHOT_BUCKET}" ]]; then
    SNAPSHOT_BUCKET="${PROJECT_ID}-${CLUSTER_NAME}-snapshots"
  fi
  if (( ${#SNAPSHOT_BUCKET} > 56 )); then
    die "SNAPSHOT_BUCKET '${SNAPSHOT_BUCKET}' exceeds 56 chars (Substrate appends '-assets', max 63)."
  fi
  if [[ -z "${BLOB_BUCKET}" ]]; then
    BLOB_BUCKET="${PROJECT_ID}-${CLUSTER_NAME}-blobs"
  fi
}

get_project_number() {
  if (( DRY_RUN == 1 )); then
    printf '%s\n' '<PROJECT_NUMBER>'
    return 0
  fi
  gcloud projects describe "${PROJECT_ID}" --format='value(projectNumber)'
}

preflight() {
  log "Validating local tooling and gcloud configuration (project=${PROJECT_ID}, profile=${PROFILE})..."
  if (( DRY_RUN == 1 )); then
    log "Dry-run mode active: skipping live CLI credential checks."
    return 0
  fi

  jj_server_require_live_env

  local required_bins=(gcloud kubectl gke-gcloud-auth-plugin helm go openssl curl sha256sum git)
  local bin
  for bin in "${required_bins[@]}"; do
    command -v "${bin}" >/dev/null 2>&1 || die "Required tool '${bin}' not found in PATH."
  done

  local active_account
  active_account="$(gcloud auth list --filter=status:ACTIVE --format='value(account)' | head -n 1)"
  [[ -n "${active_account}" ]] || die "No active gcloud account. Run 'gcloud auth login' and 'gcloud auth application-default login'."
  log "Preflight PASS (account=${active_account}, cluster=${CLUSTER_NAME}, zone=${ZONE})."
}

step_operator_iam() {
  if [[ -z "${OPERATOR_MEMBER}" ]]; then
    log "Skipping operator IAM grant (pass --operator user:<email> or set OPERATOR_MEMBER to apply)."
    return 0
  fi
  log "Granting required GCP setup roles on ${PROJECT_ID} to ${OPERATOR_MEMBER}..."
  local role
  for role in "${OPERATOR_ROLES[@]}"; do
    run_cmd_quiet gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
      --member="${OPERATOR_MEMBER}" \
      --role="${role}" \
      --condition=None
  done
  if [[ "${ENABLE_SPANNER_API}" == "1" ]]; then
    run_cmd_quiet gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
      --member="${OPERATOR_MEMBER}" \
      --role="roles/spanner.admin" \
      --condition=None
  fi
}

step_enable_apis() {
  log "Enabling required GCP APIs on ${PROJECT_ID}..."
  local apis=("${REQUIRED_APIS[@]}")
  if [[ "${ENABLE_SPANNER_API}" == "1" ]]; then
    apis+=(spanner.googleapis.com)
  fi
  run_cmd gcloud services enable "${apis[@]}" --project="${PROJECT_ID}"
}

ensure_gsa() {
  local gsa_name="$1"
  local display_name="$2"
  local gsa_email="${gsa_name}@${PROJECT_ID}.iam.gserviceaccount.com"

  if (( DRY_RUN == 0 )) && gcloud iam service-accounts describe "${gsa_email}" \
    --project="${PROJECT_ID}" >/dev/null 2>&1; then
    log "Service account ${gsa_email} already exists."
    return 0
  fi
  log "Creating service account ${gsa_email}..."
  run_cmd gcloud iam service-accounts create "${gsa_name}" \
    --project="${PROJECT_ID}" \
    --display-name="${display_name}"
  if (( DRY_RUN == 0 )); then
    sleep 8
  fi
}

step_network_and_registry() {
  log "Configuring Artifact Registry, Cloud Router/NAT, and GKE node service account..."
  if (( DRY_RUN == 1 )) || ! gcloud artifacts repositories describe "${AR_REPO}" \
    --project="${PROJECT_ID}" --location="${REGION}" >/dev/null 2>&1; then
    run_cmd gcloud artifacts repositories create "${AR_REPO}" \
      --project="${PROJECT_ID}" \
      --location="${REGION}" \
      --repository-format=docker \
      --description="JJ Server container images"
  fi
  run_cmd gcloud auth configure-docker "${REGION}-docker.pkg.dev" --quiet

  ensure_gsa "${NODE_GSA_NAME}" "JJ Server GKE least-privilege node SA"
  local node_gsa_email="${NODE_GSA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"

  run_cmd_quiet gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
    --member="serviceAccount:${node_gsa_email}" \
    --role="roles/container.defaultNodeServiceAccount" \
    --condition=None
  run_cmd_quiet gcloud artifacts repositories add-iam-policy-binding "${AR_REPO}" \
    --project="${PROJECT_ID}" \
    --location="${REGION}" \
    --member="serviceAccount:${node_gsa_email}" \
    --role="roles/artifactregistry.reader" \
    --condition=None

  if (( DRY_RUN == 1 )) || ! gcloud compute routers describe "${ROUTER_NAME}" \
    --project="${PROJECT_ID}" --region="${REGION}" >/dev/null 2>&1; then
    run_cmd gcloud compute routers create "${ROUTER_NAME}" \
      --project="${PROJECT_ID}" \
      --region="${REGION}" \
      --network="${NETWORK}"
  fi
  if (( DRY_RUN == 1 )) || ! gcloud compute routers nats describe "${NAT_NAME}" \
    --router="${ROUTER_NAME}" --project="${PROJECT_ID}" --region="${REGION}" >/dev/null 2>&1; then
    run_cmd gcloud compute routers nats create "${NAT_NAME}" \
      --project="${PROJECT_ID}" \
      --region="${REGION}" \
      --router="${ROUTER_NAME}" \
      --nat-all-subnet-ip-ranges \
      --auto-allocate-nat-external-ips
  fi
}

write_node_system_configs() {
  if (( DRY_RUN == 1 )); then
    log "[dry-run] Write ${WORK_DIR}/build-kubelet.yaml and ${WORK_DIR}/substrate-high-density-sysctl.yaml"
    return 0
  fi
  mkdir -p "${WORK_DIR}"
  cat > "${WORK_DIR}/build-kubelet.yaml" <<'EOF'
kubeletConfig:
  cpuManagerPolicy: static
  singleProcessOomKill: true
EOF
  cat > "${WORK_DIR}/substrate-high-density-sysctl.yaml" <<'EOF'
linuxConfig:
  sysctl:
    net.ipv4.neigh.default.gc_thresh1: "4096"
    net.ipv4.neigh.default.gc_thresh2: "16384"
    net.ipv4.neigh.default.gc_thresh3: "32768"
    fs.inotify.max_user_instances: "65536"
    fs.inotify.max_user_watches: "1048576"
EOF
}

step_create_cluster() {
  local node_gsa_email="${NODE_GSA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
  local auth_args=(--no-enable-master-authorized-networks)
  if [[ -n "${MASTER_AUTHORIZED_CIDRS}" ]]; then
    auth_args=(
      --enable-master-authorized-networks
      "--master-authorized-networks=${MASTER_AUTHORIZED_CIDRS}"
    )
  fi

  local init_machine="e2-standard-8"
  local init_nodes="${SYSTEM_NODES}"
  local init_label="jj-server/pool=system"
  if [[ "${PROFILE}" == "dev" ]]; then
    # Agent Substrate forbids mixed-arch E2 VMs and GKE Sandbox on worker nodes.
    init_machine="c3-standard-8"
    init_nodes="1"
    init_label="jj-server/pool=workers"
  fi

  if (( DRY_RUN == 0 )) && gcloud container clusters describe "${CLUSTER_NAME}" \
    --project="${PROJECT_ID}" --location="${ZONE}" >/dev/null 2>&1; then
    log "GKE cluster ${CLUSTER_NAME} already exists in ${ZONE}."
  else
    log "Creating GKE Standard cluster ${CLUSTER_NAME} (${GKE_VERSION}, RAPID, Dataplane V2, WI)..."
    run_cmd gcloud container clusters create "${CLUSTER_NAME}" \
      --project="${PROJECT_ID}" \
      --location="${ZONE}" \
      --release-channel=rapid \
      --cluster-version="${GKE_VERSION}" \
      --network="${NETWORK}" \
      --enable-ip-alias \
      --enable-private-nodes \
      "${auth_args[@]}" \
      --master-ipv4-cidr="${MASTER_CIDR}" \
      --workload-pool="${PROJECT_ID}.svc.id.goog" \
      --enable-dataplane-v2 \
      --enable-managed-prometheus \
      --service-account="${node_gsa_email}" \
      --machine-type="${init_machine}" \
      --num-nodes="${init_nodes}" \
      --node-labels="${init_label}"
  fi

  run_cmd gcloud container clusters get-credentials "${CLUSTER_NAME}" \
    --project="${PROJECT_ID}" \
    --location="${ZONE}"
}

pool_exists() {
  local pool_name="$1"
  (( DRY_RUN == 0 )) && gcloud container node-pools describe "${pool_name}" \
    --cluster="${CLUSTER_NAME}" \
    --project="${PROJECT_ID}" \
    --location="${ZONE}" >/dev/null 2>&1
}

step_create_node_pools() {
  if [[ "${PROFILE}" == "dev" ]]; then
    log "Dev profile uses the single c3-standard-8 default pool; skipping extra pools."
    return 0
  fi

  write_node_system_configs
  local node_gsa_email="${NODE_GSA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
  local sysctl_args=()
  if [[ "${ENABLE_HIGH_DENSITY_SYSCTLS}" == "1" ]]; then
    sysctl_args=("--system-config-from-file=${WORK_DIR}/substrate-high-density-sysctl.yaml")
  fi

  if ! pool_exists data; then
    run_cmd gcloud container node-pools create data \
      --project="${PROJECT_ID}" \
      --cluster="${CLUSTER_NAME}" \
      --location="${ZONE}" \
      --service-account="${node_gsa_email}" \
      --machine-type=n2-standard-8 \
      --disk-type=pd-ssd \
      --disk-size=200 \
      --num-nodes="${DATA_NODES}" \
      --node-labels="jj-server/pool=data"
  fi

  # Substrate worker pools use uniform C3 VMs without --sandbox=type=gvisor.
  if ! pool_exists workers; then
    run_cmd gcloud container node-pools create workers \
      --project="${PROJECT_ID}" \
      --cluster="${CLUSTER_NAME}" \
      --location="${ZONE}" \
      --service-account="${node_gsa_email}" \
      --machine-type=c3-standard-8 \
      "${sysctl_args[@]}" \
      --num-nodes="${WORKER_NODES}" \
      --node-labels="jj-server/pool=workers"
  fi

  if [[ "${ENABLE_BAZEL}" != "1" ]]; then
    log "ENABLE_BAZEL=0: skipping bazel-build pools (builders, cas, build, build-large)."
    return 0
  fi

  if ! pool_exists builders; then
    run_cmd gcloud container node-pools create builders \
      --project="${PROJECT_ID}" \
      --cluster="${CLUSTER_NAME}" \
      --location="${ZONE}" \
      --service-account="${node_gsa_email}" \
      --machine-type=c3-highmem-8 \
      "${sysctl_args[@]}" \
      --num-nodes="${BUILDER_NODES}" \
      --node-labels="jj-server/pool=builders"
  fi

  if ! pool_exists cas; then
    run_cmd gcloud container node-pools create cas \
      --project="${PROJECT_ID}" \
      --cluster="${CLUSTER_NAME}" \
      --location="${ZONE}" \
      --service-account="${node_gsa_email}" \
      --machine-type=n2-standard-32 \
      --ephemeral-storage-local-ssd=count=4 \
      --num-nodes="${CAS_NODES}" \
      --node-labels="jj-server/pool=cas"
  fi

  # N2D keeps build pool local SSDs separate from the 25,000 GB N2 quota limit.
  if ! pool_exists build; then
    run_cmd gcloud container node-pools create build \
      --project="${PROJECT_ID}" \
      --cluster="${CLUSTER_NAME}" \
      --location="${ZONE}" \
      --service-account="${node_gsa_email}" \
      --machine-type="${BUILD_MACHINE_TYPE}" \
      --ephemeral-storage-local-ssd=count=4 \
      --sandbox=type=gvisor \
      --system-config-from-file="${WORK_DIR}/build-kubelet.yaml" \
      --num-nodes="${BUILD_NODES}" \
      --node-labels="jj-server/pool=build"
  fi

  if ! pool_exists build-large; then
    run_cmd gcloud container node-pools create build-large \
      --project="${PROJECT_ID}" \
      --cluster="${CLUSTER_NAME}" \
      --location="${ZONE}" \
      --service-account="${node_gsa_email}" \
      --machine-type=n2-standard-32 \
      --ephemeral-storage-local-ssd=count=4 \
      --sandbox=type=gvisor \
      --system-config-from-file="${WORK_DIR}/build-kubelet.yaml" \
      --num-nodes="${BUILD_LARGE_NODES}" \
      --node-labels="jj-server/pool=build-large"
  fi
}

ensure_bucket() {
  local bucket_name="$1"
  if (( DRY_RUN == 0 )) && gcloud storage buckets describe "gs://${bucket_name}" \
    --project="${PROJECT_ID}" >/dev/null 2>&1; then
    log "Bucket gs://${bucket_name} already exists."
    return 0
  fi
  run_cmd gcloud storage buckets create "gs://${bucket_name}" \
    --project="${PROJECT_ID}" \
    --location="${REGION}" \
    --uniform-bucket-level-access \
    --public-access-prevention
}

step_buckets_and_workload_identity() {
  log "Provisioning GCS buckets and Workload Identity IAM bindings..."
  local project_number
  project_number="$(get_project_number)"
  local wi_prefix="principal://iam.googleapis.com/projects/${project_number}/locations/global/workloadIdentityPools/${PROJECT_ID}.svc.id.goog/subject"

  local ate_api_wi="${wi_prefix}/ns/ate-system/sa/ate-api-server"
  local atelet_wi="${wi_prefix}/ns/ate-system/sa/atelet"
  local transfer_gsa_email="${SNAPSHOT_TRANSFER_GSA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"

  # 1. Substrate snapshot + paired -assets buckets
  ensure_bucket "${SNAPSHOT_BUCKET}"
  ensure_bucket "${SNAPSHOT_BUCKET}-assets"

  # 2. Substrate snapshot transfer GSA + downscoped impersonation rights
  ensure_gsa "${SNAPSHOT_TRANSFER_GSA_NAME}" "Agent Substrate per-actor snapshot transfer"
  local member role
  for member in "serviceAccount:${transfer_gsa_email}" "${ate_api_wi}"; do
    for role in roles/storage.objectAdmin roles/storage.bucketViewer; do
      run_cmd_quiet gcloud storage buckets add-iam-policy-binding "gs://${SNAPSHOT_BUCKET}" \
        --member="${member}" \
        --role="${role}"
    done
  done
  run_cmd_quiet gcloud iam service-accounts add-iam-policy-binding "${transfer_gsa_email}" \
    --project="${PROJECT_ID}" \
    --member="${ate_api_wi}" \
    --role="roles/iam.serviceAccountTokenCreator" \
    --condition=None

  # 3. Substrate atelet read access to -assets bucket and Artifact Registry
  run_cmd_quiet gcloud storage buckets add-iam-policy-binding "gs://${SNAPSHOT_BUCKET}-assets" \
    --member="${atelet_wi}" \
    --role="roles/storage.objectViewer"
  run_cmd_quiet gcloud artifacts repositories add-iam-policy-binding "${AR_REPO}" \
    --project="${PROJECT_ID}" \
    --location="${REGION}" \
    --member="${atelet_wi}" \
    --role="roles/artifactregistry.reader" \
    --condition=None

  # 4. Direct Gemini ATE egress uses a Kubernetes Secret referenced via
  #    agentRuntime.geminiApiKeyCredentialUri (no Vertex AI IAM required).

  # 5. Optional GCS blobstore GSA for jj-server and jj-meta
  if [[ "${ENABLE_GCS_BLOBSTORE}" == "1" ]]; then
    ensure_bucket "${BLOB_BUCKET}"
    ensure_gsa "${GCS_BLOB_GSA_NAME}" "JJ Server and jj-meta GCS blobstore"
    local gcs_gsa_email="${GCS_BLOB_GSA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
    run_cmd_quiet gcloud storage buckets add-iam-policy-binding "gs://${BLOB_BUCKET}" \
      --member="serviceAccount:${gcs_gsa_email}" \
      --role="roles/storage.objectAdmin"
    local ksa
    for ksa in jj-server jj-meta; do
      run_cmd_quiet gcloud iam service-accounts add-iam-policy-binding "${gcs_gsa_email}" \
        --project="${PROJECT_ID}" \
        --member="serviceAccount:${PROJECT_ID}.svc.id.goog[jj-server-system/${ksa}]" \
        --role="roles/iam.workloadIdentityUser" \
        --condition=None
    done
  fi

  # 6. bazel-build OpenTelemetry Collector Cloud Trace GSA
  if [[ "${ENABLE_BAZEL}" == "1" ]]; then
    ensure_gsa "${OTEL_GSA_NAME}" "bazel-build OpenTelemetry Collector (Cloud Trace)"
    local otel_gsa_email="${OTEL_GSA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
    run_cmd_quiet gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
      --member="serviceAccount:${otel_gsa_email}" \
      --role="roles/cloudtrace.agent" \
      --condition=None
    run_cmd_quiet gcloud iam service-accounts add-iam-policy-binding "${otel_gsa_email}" \
      --project="${PROJECT_ID}" \
      --member="serviceAccount:${PROJECT_ID}.svc.id.goog[jj-server-build/otel-collector]" \
      --role="roles/iam.workloadIdentityUser" \
      --condition=None
  fi
}

step_install_substrate() {
  log "Installing kubectl-ate ${SUBSTRATE_VERSION} and deploying Agent Substrate into ate-system..."
  local substrate_dir="${WORK_DIR}/substrate"
  run_cmd mkdir -p "${WORK_DIR}" "$(dirname "${KUBECTL_ATE_BIN}")"

  if (( DRY_RUN == 1 )) || [[ ! -d "${substrate_dir}/.git" ]]; then
    run_cmd git clone --depth 1 --branch "${SUBSTRATE_VERSION}" \
      https://github.com/agent-substrate/substrate.git "${substrate_dir}"
  fi
  if (( DRY_RUN == 0 )) && [[ "${SUBSTRATE_VERSION}" == "v1.0.1" ]]; then
    local actual_commit
    actual_commit="$(git -C "${substrate_dir}" rev-parse HEAD)"
    [[ "${actual_commit}" == "${SUBSTRATE_COMMIT}" ]] || die "Substrate HEAD ${actual_commit} != ${SUBSTRATE_COMMIT}"
  fi

  if (( DRY_RUN == 1 )); then
    local ate_url="https://github.com/agent-substrate/substrate/releases/download/${SUBSTRATE_VERSION}/kubectl-ate-linux-amd64"
    run_cmd curl -fsSL -o "${KUBECTL_ATE_BIN}" "${ate_url}"
    run_cmd chmod 0755 "${KUBECTL_ATE_BIN}"
  elif [[ ! -x "${KUBECTL_ATE_BIN}" ]] \
    || ! printf '%s  %s\n' "${KUBECTL_ATE_SHA256}" "${KUBECTL_ATE_BIN}" | sha256sum -c - >/dev/null 2>&1; then
    local ate_url="https://github.com/agent-substrate/substrate/releases/download/${SUBSTRATE_VERSION}/kubectl-ate-linux-amd64"
    local tmp_bin
    tmp_bin="$(mktemp "${TMPDIR:-/tmp}/kubectl-ate.XXXXXX")"
    if ! curl -fsSL -o "${tmp_bin}" "${ate_url}"; then
      rm -f "${tmp_bin}"
      die "Failed to download kubectl-ate from ${ate_url}."
    fi
    if ! printf '%s  %s\n' "${KUBECTL_ATE_SHA256}" "${tmp_bin}" | sha256sum -c - >/dev/null 2>&1; then
      rm -f "${tmp_bin}"
      die "SHA-256 mismatch for downloaded kubectl-ate (expected ${KUBECTL_ATE_SHA256})."
    fi
    chmod 0755 "${tmp_bin}"
    mv -f "${tmp_bin}" "${KUBECTL_ATE_BIN}"
  fi

  local ingress_spiffe_ids="spiffe://cluster.local/ns/jj-server-system/sa/demo-subagent-broker,spiffe://cluster.local/ns/jj-server-system/sa/bazel-build,spiffe://cluster.local/ns/ate-system/sa/atenet-client"
  local bootstrap_owners="system:serviceaccount:ate-system:ate-client,system:serviceaccount:jj-server-system:demo-subagent-broker,system:serviceaccount:jj-server-system:bazel-build"

  run_cmd go -C "${substrate_dir}" run ./cmd/ate-setup deploy ate-system \
    --no-dev-env \
    --gcp-project-id="${PROJECT_ID}" \
    --gcp-cluster-name="${CLUSTER_NAME}" \
    --gcp-cluster-location="${ZONE}" \
    --image-repo "${SUBSTRATE_IMAGE_REPO}" \
    --image-tag "${SUBSTRATE_VERSION}" \
    --storage-bucket-name="${SNAPSHOT_BUCKET}" \
    --snapshot-location="gs://${SNAPSHOT_BUCKET}/" \
    --snapshot-transfer-gsa-name="${SNAPSHOT_TRANSFER_GSA_NAME}" \
    --credential-provider='{"name":"k8s.io"}' \
    --ingress-allowed-spiffe-ids="${ingress_spiffe_ids}" \
    --ateapi-authz-bootstrap-owners="${bootstrap_owners}" \
    --sandbox-classes=gvisor \
    --rollout-timeout="${ROLLOUT_TIMEOUT}"

  local ns
  for ns in "${APP_NAMESPACES[@]}"; do
    if (( DRY_RUN == 1 )); then
      run_cmd kubectl create namespace "${ns}"
    else
      kubectl create namespace "${ns}" --dry-run=client -o yaml | kubectl apply -f -
    fi
  done
  run_cmd kubectl label namespace jj-server-system ate.dev/api-access=true --overwrite
}

step_cluster_addons() {
  log "Installing cluster add-ons, secrets, Substrate atespaces, and WorkerPools..."
  if (( DRY_RUN == 1 )); then
    run_cmd kubectl -n jj-server-system create secret generic jjserver-commit-token-secret \
      --from-literal=secret='<32-byte-hex>'
  elif ! kubectl -n jj-server-system get secret jjserver-commit-token-secret >/dev/null 2>&1; then
    local secret_hex
    secret_hex="$(openssl rand -hex 32)"
    kubectl -n jj-server-system create secret generic jjserver-commit-token-secret \
      --from-literal="secret=${secret_hex}" \
      --dry-run=client -o yaml | kubectl apply -f -
  fi

  if [[ "${ENABLE_BAZEL}" == "1" ]]; then
    run_cmd helm repo add jetstack https://charts.jetstack.io --force-update
    run_cmd helm repo update jetstack
    run_cmd helm upgrade --install cert-manager jetstack/cert-manager \
      --version v1.21.3 \
      --namespace cert-manager \
      --create-namespace \
      --set crds.enabled=true \
      --set crds.keep=true \
      --set-string "nodeSelector.jj-server/pool=system" \
      --set-string "webhook.nodeSelector.jj-server/pool=system" \
      --set-string "cainjector.nodeSelector.jj-server/pool=system" \
      --set-string "startupapicheck.nodeSelector.jj-server/pool=system" \
      --wait --timeout 5m
  fi

  if [[ "${PROFILE}" == "full" ]]; then
    run_cmd helm repo add cnpg https://cloudnative-pg.github.io/charts --force-update
    run_cmd helm repo update cnpg
    run_cmd helm upgrade --install cnpg cnpg/cloudnative-pg \
      --version 0.29.2 \
      --namespace cnpg-system \
      --create-namespace \
      --set-string "nodeSelector.jj-server/pool=system" \
      --wait --timeout 5m

    if [[ "${ENABLE_GCS_BLOBSTORE}" != "1" ]]; then
      run_cmd helm repo add minio-operator https://operator.min.io --force-update
      run_cmd helm repo update minio-operator
      run_cmd helm upgrade --install minio-operator minio-operator/operator \
        --version 7.1.1 \
        --namespace minio-operator \
        --create-namespace \
        --set-string "operator.nodeSelector.jj-server/pool=system" \
        --wait --timeout 5m
    fi
  fi

  local agent_replicas=14
  local agent_cpu="2"
  local agent_mem="8Gi"
  if [[ "${PROFILE}" == "dev" ]]; then
    agent_replicas=1
    agent_cpu="1"
    agent_mem="4Gi"
  fi

  if (( DRY_RUN == 1 )); then
    log "[dry-run] Apply WorkerPool/agents (replicas=${agent_replicas}) in jj-server-agents"
  else
    kubectl apply -f - <<EOF
apiVersion: ate.dev/v1
kind: WorkerPool
metadata:
  name: agents
  namespace: jj-server-agents
  labels:
    jj-server/workload: agents
spec:
  replicas: ${agent_replicas}
  workerImage: ${ATEWORKER_GVISOR_IMAGE}
  sandboxClasses:
    - name: gvisor
  template:
    labels:
      jj-server/workload: agents
    nodeSelector:
      jj-server/pool: workers
    resources:
      requests:
        cpu: "${agent_cpu}"
        memory: ${agent_mem}
      limits:
        memory: ${agent_mem}
EOF
  fi

  if [[ "${PROFILE}" == "full" && "${ENABLE_BAZEL}" == "1" ]]; then
    if (( DRY_RUN == 1 )); then
      log "[dry-run] Apply WorkerPool/builders (replicas=10) in jj-server-agents"
    else
      kubectl apply -f - <<EOF
apiVersion: ate.dev/v1
kind: WorkerPool
metadata:
  name: builders
  namespace: jj-server-agents
  labels:
    jj-server/workload: builders
spec:
  replicas: 10
  workerImage: ${ATEWORKER_GVISOR_IMAGE}
  sandboxClasses:
    - name: gvisor
  template:
    labels:
      jj-server/workload: builders
    nodeSelector:
      jj-server/pool: builders
    resources:
      requests:
        cpu: "3"
        memory: 28Gi
      limits:
        memory: 28Gi
EOF
    fi
  fi

  local atespace
  for atespace in jj-server-agents jj-server-build jj-server-system default; do
    if (( DRY_RUN == 1 )) || ! "${KUBECTL_ATE_BIN}" get atespace "${atespace}" >/dev/null 2>&1; then
      run_cmd "${KUBECTL_ATE_BIN}" create atespace "${atespace}"
    fi
  done
}

step_maintenance_freeze() {
  if [[ -z "${MAINT_EXCL_START}" || -z "${MAINT_EXCL_END}" ]]; then
    log "Skipping GKE maintenance exclusion (set MAINT_EXCL_START and MAINT_EXCL_END in RFC3339 UTC to freeze)."
    return 0
  fi
  log "Configuring GKE maintenance exclusion ${MAINT_EXCL_NAME} (${MAINT_EXCL_START} -> ${MAINT_EXCL_END})..."
  run_cmd gcloud container clusters update "${CLUSTER_NAME}" \
    --project="${PROJECT_ID}" \
    --location="${ZONE}" \
    --add-maintenance-exclusion-name="${MAINT_EXCL_NAME}" \
    --add-maintenance-exclusion-start="${MAINT_EXCL_START}" \
    --add-maintenance-exclusion-end="${MAINT_EXCL_END}" \
    --add-maintenance-exclusion-scope=no_upgrades
}

step_verify() {
  log "Verifying GKE node pools, Substrate control plane, and OIDC trust bundle..."
  run_cmd gcloud container node-pools list \
    --project="${PROJECT_ID}" \
    --cluster="${CLUSTER_NAME}" \
    --location="${ZONE}" \
    --format='table(name,status,config.machineType,initialNodeCount)'

  local deploy_name
  for deploy_name in ate-api-server ate-idp-server atenet-router atenet-egress; do
    run_cmd kubectl -n ate-system rollout status "deployment/${deploy_name}" --timeout="${ROLLOUT_TIMEOUT}"
  done
  run_cmd kubectl -n ate-system rollout status daemonset/atelet --timeout="${ROLLOUT_TIMEOUT}"
  run_cmd kubectl get clustertrustbundle servicedns.podcert.ate.dev:identity:primary-bundle
  run_cmd "${KUBECTL_ATE_BIN}" get atespaces
}

main() {
  parse_args "$@"
  preflight

  case "${STEP}" in
    operator-iam) step_operator_iam ;;
    apis) step_enable_apis ;;
    network) step_network_and_registry ;;
    cluster) step_create_cluster ;;
    pools) step_create_node_pools ;;
    iam) step_buckets_and_workload_identity ;;
    substrate) step_install_substrate ;;
    addons) step_cluster_addons ;;
    freeze) step_maintenance_freeze ;;
    verify) step_verify ;;
    all)
      step_operator_iam
      step_enable_apis
      step_network_and_registry
      step_create_cluster
      step_create_node_pools
      step_buckets_and_workload_identity
      step_install_substrate
      step_cluster_addons
      step_maintenance_freeze
      step_verify
      ;;
    *)
      die "Unknown --step '${STEP}'. Run --help for valid stages."
      ;;
  esac

  log "Done (step=${STEP}, profile=${PROFILE}, dry_run=${DRY_RUN})."
}

main "$@"
