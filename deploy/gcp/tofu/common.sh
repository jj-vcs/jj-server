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

# Shared by up.sh, build-image.sh and down.sh: defaults, checks and the OpenTofu wrapper.
# shellcheck shell=bash disable=SC2034  # variables set here are used by the sourcing scripts

TOFU_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$TOFU_DIR/../../.." && pwd)"

PROJECT=""
REGION=""            # empty: the setup's region, or europe-west3 for a new setup
ZONE=""              # empty: the VM's zone, or the first zone of the region for a new VM
PLATFORM=""          # vm or gke; empty: the setup's platform, or vm for a new setup
PREFIX="jj-gcp"
ASSUME_YES=false
DEFAULT_REGION="europe-west3"

step() { echo "==> $*" >&2; }
die() { echo "error: $*" >&2; exit 1; }

# Empty arrays under `set -u` need bash 4.4 or later (macOS ships 3.2; `brew install bash`).
if [ "${BASH_VERSINFO[0]}" -lt 4 ] || { [ "${BASH_VERSINFO[0]}" -eq 4 ] && [ "${BASH_VERSINFO[1]}" -lt 4 ]; }; then
  die "needs bash 4.4 or later; this is bash $BASH_VERSION"
fi

# The value that follows an option: `value_of "$@"` while "$1" is the option.
value_of() {
  if [ $# -lt 2 ] || [ "${2#-}" != "$2" ]; then
    die "$1 needs a value"
  fi
  echo "$2"
}

# The OpenTofu binary; Terraform works too, since the code uses only features both support.
TOFU="$(command -v tofu || command -v terraform || true)"

tofu_run() { "$TOFU" -chdir="$TOFU_DIR" "$@"; }

check_tools() {
  [ -n "$TOFU" ] || die "needs OpenTofu (tofu) or Terraform (terraform) on PATH"
  command -v gcloud >/dev/null || die "needs the gcloud CLI on PATH"
  gcloud auth print-access-token >/dev/null 2>&1 \
    || die "gcloud is not signed in: run 'gcloud auth login'"
  gcloud auth application-default print-access-token >/dev/null 2>&1 \
    || die "OpenTofu needs Application Default Credentials: run 'gcloud auth application-default login'"
}

state_bucket() { echo "gs://${PROJECT}-${PREFIX}-tofu-state"; }

# Sets STATE_BUCKET_REGION to the state bucket's region, or to "" if the bucket does not exist.
# The bucket is created in the setup's region, so this is how later runs know the region.
# Bucket names are global: refuse a bucket that belongs to another project.
check_state_bucket() {
  local details project_number
  STATE_BUCKET_REGION=""
  if ! details="$(gcloud storage buckets describe "$(state_bucket)" --raw \
    --format='value(projectNumber,location)' 2>&1)"; then
    case "$details" in
      *"not found: 404"*) return 0 ;;
      *) die "cannot read $(state_bucket): $details" ;;
    esac
  fi
  project_number="$(gcloud projects describe "$PROJECT" --format='value(projectNumber)')"
  [ "${details%%$'\t'*}" = "$project_number" ] \
    || die "$(state_bucket) belongs to another project; choose another --prefix"
  STATE_BUCKET_REGION="$(echo "${details#*$'\t'}" | tr '[:upper:]' '[:lower:]')"
}

# Connects OpenTofu to this setup's state in the state bucket. Each setup gets its own OpenTofu
# working directory, so scripts running for two setups at once cannot use each other's state.
tofu_init() {
  export TF_DATA_DIR="$TOFU_DIR/.terraform/$PROJECT-$PREFIX"
  tofu_run init -input=false -reconfigure \
    -backend-config="bucket=${PROJECT}-${PREFIX}-tofu-state" \
    -backend-config="prefix=${PREFIX}" >/dev/null
}

# Sets STATE_RESOURCES to the resource addresses in the setup's state, one per line. Stops the
# script if OpenTofu fails, so a failed read never looks like an empty setup.
read_state() { STATE_RESOURCES="$(tofu_run state list)"; }

# Whether the address in $1 is in the state read by read_state.
in_state() { grep -qxF "$1" <<<"$STATE_RESOURCES"; }

# The members that may read the token, one per line. Their grants are in the state under
# addresses like google_secret_manager_secret_iam_member.token_readers["user:a@b.c"].
token_readers_in_state() {
  sed -n 's/^google_secret_manager_secret_iam_member\.token_readers\["\(.*\)"\]$/\1/p' \
    <<<"$STATE_RESOURCES"
}

# The number of client VMs in the state read by read_state (clients.tf), 0 if none.
clients_in_state() {
  grep -cE '^google_compute_instance\.client\[[0-9]+\]$' <<<"$STATE_RESOURCES" || true
}

# The value of the output $1 in the setup's state, or "" if the state does not have it: a run or
# a destroy that stopped partway can leave outputs out of the state. Stops the script on any
# other error. Reads -json because with no outputs at all, -raw prints a warning on stdout and
# succeeds, while -json reports the output as not found. Only for string outputs whose values
# need no JSON escaping, since it strips the quotes rather than decoding.
output_in_state() {
  local out errors
  errors="$(mktemp)"
  if out="$(tofu_run output -no-color -json "$1" 2>"$errors")"; then
    rm -f "$errors"
    echo "${out//\"/}"
  elif grep -q "Output \"$1\" not found" "$errors"; then
    rm -f "$errors"
  else
    out="$(<"$errors")"
    rm -f "$errors"
    die "cannot read the output $1 from the setup's state: $out"
  fi
}

# The platform of the setup in the state read by read_state: vm or gke, or "" for an empty state.
# Setups made before the platform switch have no platform output; they are all on a VM. A
# state without the output but with GKE resources is from a GKE run that stopped early. (One
# that stopped before creating any GKE resource reads as vm; OpenTofu normally writes the output
# even when an apply fails, so this needs an interrupted first run.)
platform_in_state() {
  [ -n "$STATE_RESOURCES" ] || return 0
  local platform
  platform="$(output_in_state platform)" || return
  if [ -n "$platform" ]; then
    echo "$platform"
  elif in_state 'google_container_cluster.cc[0]' || in_state 'google_service_account.node[0]'; then
    echo gke
  else
    echo vm
  fi
}

# Variables every plan, apply and destroy needs. Callers append to TOFU_VARS.
set_tofu_vars() {
  TOFU_VARS=(-var "project=$PROJECT" -var "region=$REGION" -var "name_prefix=$PREFIX"
    -var "platform=$PLATFORM" -var "zone=$ZONE")
}

# The gcloud account running this script, as an IAM member ("user:..." or "serviceAccount:...").
current_member() {
  local account
  account="$(gcloud config get-value account 2>/dev/null)"
  [ -n "$account" ] || die "no gcloud account is set: run 'gcloud auth login'"
  case "$account" in
    *.gserviceaccount.com) echo "serviceAccount:$account" ;;
    *) echo "user:$account" ;;
  esac
}

# Turns lines into an OpenTofu list of strings: a, b -> ["a","b"].
tofu_list() {
  local items=() line
  while IFS= read -r line; do
    [ -n "$line" ] && items+=("\"$line\"")
  done
  (IFS=,; echo "[${items[*]}]")
}

# tofu apply, asking for confirmation unless --yes was given.
tofu_apply() {
  local flags=(-input=false)
  if [ "$ASSUME_YES" = true ]; then
    flags+=(-auto-approve)
  fi
  tofu_run apply "${flags[@]}" "${TOFU_VARS[@]}" "$@"
}

# The line of k8s.yaml.tmpl from which on only setups with client VMs need the objects.
CLIENT_VMS_ONLY="# CLIENT VMS ONLY:"

# GKE: points kubectl at the setup's cluster, through a kubeconfig of this setup's own, so the
# user's kubectl settings are left alone.
connect_cluster() {
  [ "${KUBECONFIG:-}" != "$TF_DATA_DIR/kubeconfig" ] || return 0
  command -v kubectl >/dev/null \
    || die "GKE needs kubectl on PATH (e.g. 'gcloud components install kubectl')"
  export KUBECONFIG="$TF_DATA_DIR/kubeconfig"
  step "Connecting kubectl to the GKE cluster $(tofu_run output -raw cluster_name)"
  gcloud container clusters get-credentials "$(tofu_run output -raw cluster_name)" \
    --region="$REGION" --project="$PROJECT"
}

# Whether the state read by read_state has a reserved address of the client VMs' internal load
# balancers (GKE). A run that stopped partway can leave one of the two.
has_internal_lb() {
  in_state 'google_compute_address.server_internal[0]' \
    || in_state 'google_compute_address.otel_internal[0]'
}

# GKE: deletes the client VMs' internal load balancer Services (k8s.yaml.tmpl), the server's and
# the OpenTelemetry Collector's, if the state read by read_state has an address of theirs and the
# cluster. kubectl waits until GKE has deleted the load balancers, whose forwarding rules would
# otherwise keep the addresses in use.
delete_internal_lb() {
  has_internal_lb || return 0
  in_state 'google_container_cluster.cc[0]' || return 0
  connect_cluster
  step "Deleting the client VMs' internal load balancers; they lose the server from now on"
  kubectl --namespace="$(tofu_run output -raw k8s_namespace)" delete service jj-server-internal \
    otel-collector-internal --ignore-not-found --wait=true --timeout=10m
}
