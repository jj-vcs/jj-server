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

# Removes everything up.sh created, including the Spanner database, its backups and the blob
# bucket WITH their data, also after an up.sh run that failed partway. Keeps the enabled APIs
# and the OpenTofu state bucket. main() lists the steps; each step is a function below it.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

main() {
  read_options "$@"
  check_tools
  read_current_setup          # the setup's region, VM image and zone, from its state
  confirm                     # type the prefix, unless --yes
  remove_deletion_protection  # on the database, its backups and the blob bucket
  delete_internal_lb_or_warn  # GKE with client VMs: the load balancers, before their addresses go
  destroy_setup
  print_what_is_left
}

usage() {
  echo "Usage: deploy/gcp/tofu/down.sh --project ID [--prefix P] [-y]"
}

read_options() {
  while [ $# -gt 0 ]; do
    case "$1" in
      --project) PROJECT="$(value_of "$@")"; shift 2 ;;
      --prefix) PREFIX="$(value_of "$@")"; shift 2 ;;
      -y | --yes) ASSUME_YES=true; shift ;;
      -h | --help) usage; exit 0 ;;
      *) usage >&2; die "unknown option: $1" ;;
    esac
  done
  [ -n "$PROJECT" ] || { usage >&2; die "--project is required"; }
}

# Reads the setup's region from its state bucket, and its platform, the VM's image and zone, and
# the number of client VMs from its state.
# They are passed back unchanged, so destroying needs no flags beyond --project and --prefix.
read_current_setup() {
  check_state_bucket
  [ -n "$STATE_BUCKET_REGION" ] \
    || die "no state bucket $(state_bucket): there is no '$PREFIX' setup in $PROJECT"
  REGION="$STATE_BUCKET_REGION"
  tofu_init
  read_state
  PLATFORM="$(platform_in_state)"
  PLATFORM="${PLATFORM:-vm}"

  # Empty if a destroy that stopped partway left them out of the state: a destroy needs neither
  # (OpenTofu does not check the VMs' zone preconditions for VMs it deletes).
  local deployed_image=""
  if in_state 'google_compute_instance.server[0]'; then
    deployed_image="$(output_in_state server_image)"
  fi
  if in_state 'google_compute_instance.server[0]' || [ "$(clients_in_state)" -gt 0 ]; then
    ZONE="$(output_in_state zone)"
  fi
  set_tofu_vars
  TOFU_VARS+=(-var "image=$deployed_image" -var "protect_data=false"
    -var "client_count=$(clients_in_state)")
}

confirm() {
  [ "$ASSUME_YES" = true ] && return 0
  [ -t 0 ] || die "no terminal to confirm in; run with --yes to delete without asking"
  echo "This deletes the '$PREFIX' setup in $PROJECT, including every repository stored in it,"
  echo "the Spanner backups of its database, and its client VMs with their disks, if any."
  local answer
  read -r -p "Type the prefix ($PREFIX) to confirm: " answer
  [ "$answer" = "$PREFIX" ] || die "not confirmed; nothing was deleted"
}

# The database, the Spanner instance (which keeps the database's backups) and the blob bucket
# refuse deletion while protect_data is true, so switch it off on those first: only on the ones
# that exist, since -target would create a missing one.
remove_deletion_protection() {
  local targets=() address
  for address in google_spanner_database.cc google_spanner_instance.cc \
    google_storage_bucket.blobs; do
    if in_state "$address"; then
      targets+=(-target="$address")
    fi
  done
  [ ${#targets[@]} -gt 0 ] || return 0
  step "Removing deletion protection from the database, its backups and the blob bucket"
  tofu_run apply -input=false -auto-approve "${TOFU_VARS[@]}" "${targets[@]}"
}

# Best effort: a cluster that is gone or unreachable must not stop the removal. If a load
# balancer outlives this, OpenTofu cannot release its address, and the warning says what to do.
delete_internal_lb_or_warn() {
  has_internal_lb || return 0
  # A run or a destroy that stopped partway can leave these outputs out of the state, also with
  # the cluster in it (a failed create keeps it, tainted), so without them, still warn.
  local cluster="" name ip filter=""
  if in_state 'google_container_cluster.cc[0]'; then
    cluster="$(output_in_state cluster_name)"
  fi
  for name in server otel; do
    in_state "google_compute_address.${name}_internal[0]" || continue
    ip="$(output_in_state "${name}_internal_ip")"
    [ -n "$ip" ] || ip="\$(gcloud compute addresses describe $PREFIX-$name-internal \
--region=$REGION --project=$PROJECT --format='value(address)')"
    filter+="${filter:+ OR }IPAddress=$ip"
  done
  if [ -n "$cluster" ] \
    && gcloud container clusters describe "$cluster" --region="$REGION" --project="$PROJECT" \
      --format='value(name)' >/dev/null \
    && (delete_internal_lb); then
    return 0
  fi
  echo "warning: could not delete the client VMs' internal load balancers in the cluster" \
    "'${cluster:-$PREFIX}'. If releasing the address $PREFIX-server-internal or" \
    "$PREFIX-otel-internal fails below, delete the forwarding rule that uses it by hand (gcloud" \
    "compute forwarding-rules list --project=$PROJECT --filter=\"$filter\"), then run down.sh" \
    "again." >&2
}

destroy_setup() {
  step "Deleting the setup"
  tofu_run destroy -input=false -auto-approve "${TOFU_VARS[@]}"
}

print_what_is_left() {
  cat <<SUMMARY

Removed the '$PREFIX' setup from $PROJECT. Left in place:
  - the APIs it enabled (free on their own);
  - the OpenTofu state bucket. Delete it with: gcloud storage rm --recursive $(state_bucket)
SUMMARY
}

main "$@"
