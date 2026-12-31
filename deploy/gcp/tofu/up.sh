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

# Sets up jj-server on a Compute Engine VM or on GKE Autopilot (--platform), with Cloud Spanner
# and Cloud Storage. Safe to run again: it changes only what differs, finishes a run that failed
# partway, and restarts a server that is not running. main() lists the steps; each step is a
# function below it.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

main() {
  read_options "$@"
  check_tools
  prepare_state_bucket   # the APIs OpenTofu needs, the state bucket, the setup's region
  read_current_setup     # deployed image and zone, the VM's last start, the server's last report
  choose_platform        # as given, or as deployed, or vm
  choose_clients         # as given, or as deployed, or none
  choose_zone            # as given, as deployed, or the region's first zone
  check_image_option     # --image must be in the setup's own repository
  remove_internal_lb     # GKE, --clients 0: the load balancers, before their addresses go
  apply_setup            # everything except a new VM
  apply_schema           # VM only: server/sql/spanner_schema.sql (on GKE, a Job applies it)
  create_token_once      # openssl -> Secret Manager
  create_grafana_password_once # GKE only: openssl -> Secret Manager
  connect_kubectl        # GKE only: kubectl for the cluster, and the image it runs
  deploy_image           # given, deployed, newest built, or built now
  ensure_server_running  # VM only: wait for a new boot, or restart a VM left not running
  print_next_steps
}

usage() {
  cat <<'USAGE'
Usage: deploy/gcp/tofu/up.sh --project ID [options]

  --project ID          Google Cloud project (billing enabled)
  --prefix P            prefix of every resource name (default: jj-gcp)
  --region R            region of a new setup (default: europe-west3); later runs keep it
  --platform P          vm (one Compute Engine VM) or gke (GKE Autopilot), for a new setup
                        (default: vm); later runs keep it
  --zone Z              zone of the VM and the client VMs (default: as deployed, or the region's
                        first zone)
  --image URI           run this image from the setup's own repository instead of building one
  --rebuild             build a new image from this checkout
  --machine-type T      VM only: machine type (default: e2-standard-2)
  --token-reader M      also let M read the bearer token, e.g. user:alice@example.com (repeatable)
  --clients N           N client VMs in the server's VPC, PREFIX-client-a, -b, ... (default: as
                        deployed, else 0); 0 deletes them. On GKE they reach the server through
                        an internal load balancer
  --stop                stop the server, keeping everything else (start it again with up.sh):
                        on a VM, stop the VM; on GKE, scale the server, Grafana and the
                        OpenTelemetry Collector to 0 pods; and stop the client VMs
  -y, --yes             apply without asking

Needs gcloud (signed in, with Application Default Credentials) and OpenTofu or Terraform;
on GKE also kubectl and gke-gcloud-auth-plugin.
USAGE
}

image=""          # --image, then the image this run deploys
rebuild=false     # --rebuild
running=true      # false with --stop
machine_type=""   # --machine-type
new_readers=()    # --token-reader
clients=""        # --clients, then the number of client VMs this run keeps

read_options() {
  while [ $# -gt 0 ]; do
    case "$1" in
      --project) PROJECT="$(value_of "$@")"; shift 2 ;;
      --prefix) PREFIX="$(value_of "$@")"; shift 2 ;;
      --region) REGION="$(value_of "$@")"; shift 2 ;;
      --platform) PLATFORM="$(value_of "$@")"; shift 2 ;;
      --zone) ZONE="$(value_of "$@")"; shift 2 ;;
      --image) image="$(value_of "$@")"; shift 2 ;;
      --rebuild) rebuild=true; shift ;;
      --machine-type) machine_type="$(value_of "$@")"; shift 2 ;;
      --token-reader) new_readers+=("$(value_of "$@")"); shift 2 ;;
      --clients) clients="$(value_of "$@")"; shift 2 ;;
      --stop) running=false; shift ;;
      -y | --yes) ASSUME_YES=true; shift ;;
      -h | --help) usage; exit 0 ;;
      *) usage >&2; die "unknown option: $1" ;;
    esac
  done
  [ -n "$PROJECT" ] || { usage >&2; die "--project is required"; }
  if [ -n "$image" ] && [ "$rebuild" = true ]; then
    die "--image and --rebuild exclude each other"
  fi
  case "$PLATFORM" in
    "" | vm | gke) ;;
    *) die "--platform must be vm or gke, not '$PLATFORM'" ;;
  esac
  if [ -n "$clients" ] && ! [[ "$clients" =~ ^([0-9]|1[0-9]|2[0-6])$ ]]; then
    die "--clients must be a number from 0 to 26, not '$clients'"
  fi
}

# Enables the APIs OpenTofu needs before it can enable the others, and creates the state bucket.
# The bucket is created in the setup's region, which is how later runs know the region.
prepare_state_bucket() {
  step "Enabling the Service Usage, Resource Manager and Compute Engine APIs in $PROJECT"
  gcloud services enable serviceusage.googleapis.com cloudresourcemanager.googleapis.com \
    compute.googleapis.com --project="$PROJECT"

  check_state_bucket
  if [ -n "$STATE_BUCKET_REGION" ]; then
    if [ -n "$REGION" ] && [ "$REGION" != "$STATE_BUCKET_REGION" ]; then
      die "the '$PREFIX' setup is in $STATE_BUCKET_REGION; for another region, use another --prefix"
    fi
    REGION="$STATE_BUCKET_REGION"
  else
    REGION="${REGION:-$DEFAULT_REGION}"
    step "Creating the OpenTofu state bucket $(state_bucket) in $REGION"
    gcloud storage buckets create "$(state_bucket)" --project="$PROJECT" --location="$REGION" \
      --uniform-bucket-level-access --public-access-prevention
  fi
  gcloud storage buckets update "$(state_bucket)" --versioning
  tofu_init
}

deployed_image=""   # the image the VM runs, or "" if there is no VM
deployed_zone=""    # the zone of the VM and the client VMs, or "" if there are none
vm_before=""        # the VM's id and last start time before this run, or "" if there is no VM
report_before=""    # the startup script's last report before this run

read_current_setup() {
  read_state
  if in_state 'google_compute_instance.server[0]'; then
    deployed_image="$(tofu_run output -raw server_image)"
    deployed_zone="$(tofu_run output -raw zone)"
    vm_before="$(vm_start "$deployed_zone")"
    report_before="$(server_report "$deployed_zone")"
  elif [ "$(clients_in_state)" -gt 0 ]; then
    deployed_zone="$(tofu_run output -raw zone)"  # client VMs without a server VM yet
  fi
}

# A setup keeps its platform: switching would delete the server and build another one, so a
# different platform needs another --prefix.
choose_platform() {
  local deployed
  deployed="$(platform_in_state)"
  if [ -n "$deployed" ] && [ -n "$PLATFORM" ] && [ "$PLATFORM" != "$deployed" ]; then
    die "the '$PREFIX' setup runs on $deployed; for $PLATFORM, use another --prefix"
  fi
  PLATFORM="${PLATFORM:-${deployed:-vm}}"
  if [ "$PLATFORM" = gke ]; then
    command -v kubectl >/dev/null \
      || die "GKE needs kubectl on PATH (e.g. 'gcloud components install kubectl')"
    command -v gke-gcloud-auth-plugin >/dev/null \
      || die "GKE needs gke-gcloud-auth-plugin on PATH (e.g. 'gcloud components install gke-gcloud-auth-plugin')"
  fi
}

# The zone of the server VM and the client VMs. GKE without client VMs needs none.
choose_zone() {
  if [ "$PLATFORM" = gke ] && [ "$clients" -eq 0 ]; then
    return 0
  fi
  ZONE="${ZONE:-$deployed_zone}"
  if [ -z "$ZONE" ]; then
    ZONE="$(gcloud compute zones list --project="$PROJECT" --filter="region:$REGION AND status=UP" \
      --sort-by=name --limit=1 --format='value(name)')"
    [ -n "$ZONE" ] || die "found no zone in region $REGION"
  fi
}

# A setup keeps its client VMs unless --clients changes their number.
choose_clients() {
  clients="${clients:-$(clients_in_state)}"
}

# The server may pull only from the setup's own repository. Checked before anything is applied.
check_image_option() {
  local repository
  repository="$(image_repository)"
  if [ -n "$image" ] && [ "${image#"$repository/"}" = "$image" ]; then
    die "--image must be in this setup's repository, $repository (the only one the server may pull from)"
  fi
}

# GKE, --clients 0 on a setup that has client VMs: deletes the internal load balancers' Services
# before OpenTofu releases their reserved addresses, which they would keep in use. This
# happens before the OpenTofu plan, so it asks first unless --yes.
remove_internal_lb() {
  [ "$PLATFORM" = gke ] && [ "$clients" -eq 0 ] || return 0
  has_internal_lb || return 0
  if [ "$ASSUME_YES" != true ]; then
    [ -t 0 ] || die "no terminal to confirm in; run with --yes to delete the client VMs"
    echo "--clients 0 deletes the client VMs. First, it deletes their internal load balancers,"
    echo "so they lose the server from now on, also if you then decline the OpenTofu plan."
    local answer
    read -r -p "Delete the internal load balancers now? (yes/no): " answer
    [ "$answer" = yes ] || die "not confirmed; nothing was deleted"
  fi
  delete_internal_lb
}

# Applies everything as it should be, with the VM's current image. On the first run there is no
# image yet, so this creates everything except the VM.
apply_setup() {
  # Everyone who could read the token before, whoever runs this, and --token-reader.
  local readers
  readers="$( { token_readers_in_state; current_member; printf '%s\n' "${new_readers[@]}"; } \
    | sort -u | tofu_list)"

  set_tofu_vars
  TOFU_VARS+=(-var "server_running=$running" -var "token_readers=$readers"
    -var "client_count=$clients")
  if [ -n "$machine_type" ]; then
    TOFU_VARS+=(-var "machine_type=$machine_type")
  fi

  step "Applying the setup"
  tofu_apply -var "image=$deployed_image"
}

# Creates the tables. Every statement is CREATE ... IF NOT EXISTS, so this is safe to repeat.
apply_schema() {
  [ "$PLATFORM" = vm ] || return 0
  local instance database
  instance="$(tofu_run output -raw spanner_instance)"
  database="$(tofu_run output -raw spanner_database)"
  step "Applying server/sql/spanner_schema.sql to $instance/$database"
  gcloud spanner databases ddl update "$database" --instance="$instance" --project="$PROJECT" \
    --ddl-file="$REPO_ROOT/server/sql/spanner_schema.sql"
}

# Generates the bearer token if there is none. It goes straight from openssl to Secret Manager.
create_token_once() {
  create_secret_once "$(tofu_run output -raw auth_token_secret)" "the bearer token"
}

# GKE: generates the password of Grafana's admin user if there is none, the same way.
create_grafana_password_once() {
  [ "$PLATFORM" = gke ] || return 0
  create_secret_once "$(tofu_run output -raw grafana_admin_secret)" "Grafana's admin password"
}

# Adds a random value to the secret $1 if it has no enabled version; $2 names it for the user.
create_secret_once() {
  local versions
  versions="$(gcloud secrets versions list "$1" --project="$PROJECT" \
    --filter='state:ENABLED' --format='value(name)')"
  if [ -z "$versions" ]; then
    step "Generating $2 in Secret Manager ($1)"
    openssl rand -hex 32 | gcloud secrets versions add "$1" --project="$PROJECT" --data-file=-
  fi
}

# GKE: points kubectl at the cluster, through a kubeconfig of this setup's own, so the user's
# kubectl settings are left alone. Reads the image the cluster runs, if any.
connect_kubectl() {
  [ "$PLATFORM" = gke ] || return 0
  connect_cluster
  deployed_image="$(kubectl --namespace="$(tofu_run output -raw k8s_namespace)" \
    get deployment jj-server --ignore-not-found \
    -o jsonpath='{.spec.template.spec.containers[0].image}')"
}

# Picks the image (given, deployed, the newest built earlier, or built now) and deploys it: on a
# VM, creates or replaces the VM if the image differs; on GKE, applies the Kubernetes objects.
# Reusing an earlier build helps after a run that failed later.
deploy_image() {
  # --stop before there is any server: nothing to deploy.
  if [ "$running" = false ] && [ -z "$deployed_image" ]; then
    return 0
  fi

  if [ -z "$image" ] && [ "$rebuild" = false ]; then
    image="$deployed_image"
  fi
  if [ -z "$image" ] && [ "$rebuild" = false ]; then
    image="$(newest_image "$(image_repository)/jj-server")"
  fi
  if [ -z "$image" ]; then
    image="$("$TOFU_DIR/build-image.sh" --project "$PROJECT" --prefix "$PREFIX")"
  fi

  if [ "$PLATFORM" = gke ]; then
    deploy_to_gke
  elif [ "$image" != "$deployed_image" ]; then
    step "Deploying the server VM with $image"
    tofu_apply -var "image=$image"
  fi
}

# Applies the Kubernetes objects (k8s.yaml.tmpl): the namespace and its accounts, then the schema
# migration Job for the image, then the server, its PodDisruptionBudget and its PodMonitoring, and
# Grafana with the dashboard and the OpenTelemetry Collector (with client VMs, also the internal
# load balancers of the server and the collector), and waits for all of them to be ready. A failed
# migration stops here, before the server changes. Grafana, the collector or the collector's load
# balancer not getting ready only warns, since the server runs without them. kubectl apply changes
# only what differs, and a Job that already succeeded for this image stays done, so this is safe to
# repeat.
deploy_to_gke() {
  local namespace manifest replicas=2
  namespace="$(tofu_run output -raw k8s_namespace)"
  [ "$running" = true ] || replicas=0
  manifest="$(gke_manifest "$replicas")"
  step "Applying the namespace and its accounts"
  kubectl apply -f - --selector=jj-server/step=setup <<<"$manifest"
  if [ "$replicas" -gt 0 ]; then
    migrate_schema "$namespace" "$manifest"
  fi
  step "Applying the server: $replicas pods with $image"
  kubectl apply -f - --selector=jj-server/step=serve <<<"$manifest"
  wait_for_internal_lb "$namespace" jj-server-internal server_internal_ip \
    || die "the internal load balancer did not get its address; see:" \
      "kubectl --namespace=$namespace describe service jj-server-internal"
  [ "$replicas" -gt 0 ] || return 0
  step "Waiting for the server pods (up to 10 minutes; a new Autopilot cluster adds nodes first)"
  if ! kubectl --namespace="$namespace" rollout status deployment/jj-server --timeout=10m; then
    kubectl --namespace="$namespace" get pods -o wide >&2 || true
    die "the server pods are not ready; see: kubectl --namespace=$namespace describe pods"
  fi
  step "Waiting for Grafana (up to 5 minutes)"
  if ! kubectl --namespace="$namespace" rollout status deployment/grafana --timeout=5m; then
    kubectl --namespace="$namespace" get pods -l app=grafana -o wide >&2 || true
    echo "warning: Grafana is not ready; the server is. See:" \
      "kubectl --namespace=$namespace describe pods -l app=grafana" >&2
  fi
  step "Waiting for the OpenTelemetry Collector (up to 5 minutes)"
  if ! kubectl --namespace="$namespace" rollout status deployment/otel-collector --timeout=5m; then
    kubectl --namespace="$namespace" get pods -l app=otel-collector -o wide >&2 || true
    echo "warning: the OpenTelemetry Collector is not ready, so no spans reach Cloud Trace; the" \
      "server runs without it. With tracing turned on in a shell on a client VM, each jj" \
      "command there waits for it, up to half a second, and jj-daemon and jjfsd up to 5 seconds" \
      "when they stop. See:" \
      "kubectl --namespace=$namespace describe pods -l app=otel-collector" >&2
  fi
  if ! wait_for_internal_lb "$namespace" otel-collector-internal otel_internal_ip; then
    echo "warning: the OpenTelemetry Collector's internal load balancer did not get its address," \
      "so no spans of the client VMs reach Cloud Trace. With tracing turned on in a shell there," \
      "each jj command waits for it, up to half a second, and jj-daemon and jjfsd up to 5 seconds" \
      "when they stop. See:" \
      "kubectl --namespace=$namespace describe service otel-collector-internal" >&2
  fi
}

# Runs the migration Job for the image (a new one, or again after one that failed) and waits for
# it, then deletes the Jobs of earlier images. A Job that already succeeded for the image is left
# as it is, and one that an interrupted run left running is waited for, not cut short.
migrate_schema() {
  local namespace="$1" manifest="$2" job state
  job="$(migration_job)"
  state="$(job_state "$namespace" "$job")"
  if [ -z "$state" ] && kubectl --namespace="$namespace" get job "$job" -o name >/dev/null 2>&1; then
    step "Waiting for the migration Job $job, which an earlier run started"
    state="$(wait_for_job "$namespace" "$job")"
    [ -n "$state" ] || die "the migration Job $job is still running; see:" \
      "kubectl --namespace=$namespace describe job $job"
  fi
  # A failed Job starts over. It is deleted, not applied again: its pod template cannot change.
  if [ "$state" = Failed ]; then
    kubectl --namespace="$namespace" delete job "$job" --cascade=foreground --wait=true
  fi
  if [ -z "$state" ] || [ "$state" = Failed ]; then
    step "Migrating the schema with the Job $job (up to 15 minutes)"
    kubectl apply -f - --selector=jj-server/step=migrate <<<"$manifest"
    state="$(wait_for_job "$namespace" "$job")"
  fi
  if [ "$state" != Complete ]; then
    kubectl --namespace="$namespace" logs "job/$job" --all-containers --tail=50 >&2 || true
    die "the schema migration did not succeed (${state:-still running}); the server was not" \
      "changed. See: kubectl --namespace=$namespace describe job $job"
  fi
  kubectl --namespace="$namespace" delete job --selector=jj-server/step=migrate \
    --field-selector="metadata.name!=$job" --ignore-not-found
}

# With client VMs, waits until GKE has given the internal load balancer Service $2 its reserved
# address, the OpenTofu output $3. Fails if it doesn't get it in 10 minutes.
wait_for_internal_lb() {
  [ "$clients" -gt 0 ] || return 0
  local ip deadline=$((SECONDS + 600))
  ip="$(tofu_run output -raw "$3")" || die "could not read the OpenTofu output $3"
  step "Waiting for the client VMs' internal load balancer $2 on $ip (up to 10 minutes)"
  until [ "$(kubectl --namespace="$1" get service "$2" \
    -o jsonpath='{.status.loadBalancer.ingress[0].ip}')" = "$ip" ]; do
    [ "$SECONDS" -lt "$deadline" ] || return 1
    sleep 5
  done
}

# Waits until the Job is done and prints Complete or Failed, or "" if it is still running a
# minute past its activeDeadlineSeconds (by then Kubernetes has failed it, unless it is stuck).
wait_for_job() {
  local deadline=$((SECONDS + 960)) state
  while state="$(job_state "$1" "$2")"; [ -z "$state" ] && [ "$SECONDS" -lt "$deadline" ]; do
    sleep 5
  done
  echo "$state"
}

# If this run created, replaced, started or restarted the VM (any change to its id or last start
# time), wait for the new boot's report. If it left the VM alone and its server is not running,
# restart the VM so its startup script runs again.
ensure_server_running() {
  [ "$PLATFORM" = vm ] || return 0
  [ "$running" = true ] || return 0
  if [ "$(vm_start "$ZONE")" = "$vm_before" ]; then
    if [ "$(state_of "$report_before")" = running ]; then
      return 0
    fi
    step "jj-server is not running on $(vm_name); restarting the VM to start it again"
    gcloud compute instances reset "$(vm_name)" --zone="$ZONE" --project="$PROJECT"
  fi
  wait_for_new_report "$report_before"
}

print_next_steps() {
  if [ "$running" = false ]; then
    if [ "$PLATFORM" = gke ]; then
      echo "The server, Grafana and the OpenTelemetry Collector have 0 pods and any client VMs are"
      echo "stopped; Spanner, the buckets and the cluster stay (and keep billing)."
    else
      echo "The VM and any client VMs are stopped; Spanner and the buckets keep their data (and"
      echo "Spanner keeps billing)."
    fi
    echo "Start it again with: deploy/gcp/tofu/up.sh --project $PROJECT --prefix $PREFIX"
    return 0
  fi
  if [ "$PLATFORM" = gke ]; then
    print_next_steps_gke
    return 0
  fi
  local instance database bucket tunnel token
  instance="$(tofu_run output -raw spanner_instance)"
  database="$(tofu_run output -raw spanner_database)"
  bucket="$(tofu_run output -raw blob_bucket)"
  tunnel="$(tofu_run output -raw tunnel_command)"
  token="$(tofu_run output -raw token_command)"
  cat <<SUMMARY

jj-server runs on $(vm_name) ($ZONE), with Cloud Spanner $instance/$database and $bucket.

1. Open a tunnel to it, and leave it running:
     $tunnel
2. In another terminal, point the jj client at it and run the smoke test:
     export SERVER=http://127.0.0.1:8080 JJ_SERVER_USE_DAEMON=0
     export JJ_SERVER_CLIENT_AUTH_TOKEN="\$($token)" JJ_SERVER_CLIENT_AUTH_ORIGINS="\$SERVER"
     cargo xtask smoke --server "\$SERVER" --jj-bin target/release/jj

deploy/gcp/tofu/README.md has the scenarios to try next. Later runs remember the region and zone:
  Stop the VM:      deploy/gcp/tofu/up.sh --project $PROJECT --prefix $PREFIX --stop
  Remove the setup: deploy/gcp/tofu/down.sh --project $PROJECT --prefix $PREFIX
SUMMARY
  print_clients
}

# The client VMs, if any, with their internal IPs and SSH commands.
print_clients() {
  [ "$clients" -gt 0 ] || return 0
  local vms="client VMs run"
  [ "$clients" -gt 1 ] || vms="client VM runs"
  cat <<SUMMARY

$clients $vms in the server's VPC. About a minute after boot, each has the server address,
$(tofu_run output -raw client_server_url), in /etc/jj-demo/env and the jj-demo-token command,
and takes the jj binaries in /opt/jj-demo/bin (deploy/gcp/tofu/README.md, Client VMs). Names,
internal IPs and SSH commands:
$(tofu_run output clients)
SUMMARY
}

print_next_steps_gke() {
  local cluster instance database bucket credentials forward token grafana_forward password traces
  cluster="$(tofu_run output -raw cluster_name)"
  instance="$(tofu_run output -raw spanner_instance)"
  database="$(tofu_run output -raw spanner_database)"
  bucket="$(tofu_run output -raw blob_bucket)"
  credentials="$(tofu_run output -raw kube_credentials_command)"
  forward="$(tofu_run output -raw port_forward_command)"
  token="$(tofu_run output -raw token_command)"
  grafana_forward="$(tofu_run output -raw grafana_port_forward_command)"
  password="$(tofu_run output -raw grafana_password_command)"
  traces="$(tofu_run output -raw traces_url)"
  cat <<SUMMARY

jj-server runs on the GKE Autopilot cluster $cluster ($REGION), with Cloud Spanner
$instance/$database and $bucket.

1. Point kubectl at the cluster, then forward a local port to the server, and leave it running:
     $credentials
     $forward
2. In another terminal, point the jj client at it and run the smoke test:
     export SERVER=http://127.0.0.1:8080 JJ_SERVER_USE_DAEMON=0
     export JJ_SERVER_CLIENT_AUTH_TOKEN="\$($token)" JJ_SERVER_CLIENT_AUTH_ORIGINS="\$SERVER"
     cargo xtask smoke --server "\$SERVER" --jj-bin target/release/jj
3. For the dashboard, forward a local port to Grafana, open http://127.0.0.1:3000, and sign in
   as admin with the password from the second command:
     $grafana_forward
     $password
4. The server's spans are in Cloud Trace (through the OpenTelemetry Collector in the cluster):
     $traces

deploy/gcp/tofu/README.md has the scenarios to try next. Later runs remember the region and platform:
  Scale to 0 pods:  deploy/gcp/tofu/up.sh --project $PROJECT --prefix $PREFIX --stop
  Remove the setup: deploy/gcp/tofu/down.sh --project $PROJECT --prefix $PREFIX
SUMMARY
  print_clients
}

# --- Helpers for the steps above ---

vm_name() { echo "$PREFIX-server"; }

image_repository() { echo "$REGION-docker.pkg.dev/$PROJECT/$PREFIX"; }

# The VM's id and last start time in the zone in $1, or "" if there is no VM there. Both change
# when the VM is replaced, started or restarted.
vm_start() {
  gcloud compute instances describe "$(vm_name)" --zone="$1" --project="$PROJECT" \
    --format='value(id,lastStartTimestamp)' 2>/dev/null || true
}

# The newest image in an Artifact Registry package, pinned by digest, or "" if there is none.
newest_image() {
  gcloud artifacts docker images list "$1" --project="$PROJECT" \
    --sort-by=~UPDATE_TIME --limit=1 --format='value[separator="@"](package,version)'
}

# The startup script's latest report on the VM in the zone in $1, "<state> <boot id>"; "" before
# its first report.
server_report() {
  gcloud compute instances get-guest-attributes "$(vm_name)" --zone="$1" --project="$PROJECT" \
    --query-path=jj-server/status --format='value(value)' 2>/dev/null || true
}

# The state part of a report: "running" from "running 3f2a...".
state_of() { echo "${1%% *}"; }

# Waits until a boot other than the one reported in $1 reports "running" or "failed".
wait_for_new_report() {
  local report vm_log
  vm_log="gcloud compute instances get-serial-port-output $(vm_name) --zone=$ZONE --project=$PROJECT"
  step "Waiting for jj-server to start on $(vm_name) (up to 10 minutes)"
  for _ in $(seq 1 40); do
    report="$(server_report "$ZONE")"
    if [ "$report" != "$1" ]; then
      case "$(state_of "$report")" in
        running) return 0 ;;
        failed) die "jj-server failed to start; see the VM log: $vm_log" ;;
      esac
    fi
    sleep 15
  done
  die "jj-server did not start within 10 minutes; see the VM log: $vm_log"
}

# The migration Job's name: one per image reference. The images up.sh builds or finds are pinned
# by digest; an --image given by tag migrates again only under a new tag.
migration_job() {
  echo "jj-server-migrate-$(printf '%s' "$image" | openssl dgst -sha256 -r | cut -c1-12)"
}

# Complete or Failed once the Job is done, and empty while it runs or does not exist.
job_state() {
  kubectl --namespace="$1" get job "$2" --ignore-not-found \
    -o jsonpath='{range .status.conditions[?(@.status=="True")]}{.type}{"\n"}{end}' \
    | grep -m1 -x -E 'Complete|Failed' || true
}

# The Kubernetes objects for GKE, with $1 server pods (and Grafana's pod, unless $1 is 0):
# k8s.yaml.tmpl with its placeholders filled in from the OpenTofu outputs, and the ConfigMap with
# the dashboard. Plain string replacement, so no value is read as a pattern. Without client VMs,
# the part of the template that only they need is left out.
gke_manifest() {
  # Grafana and the OpenTelemetry Collector run one pod each, or none after --stop.
  local text singleton_replicas=1
  [ "$1" -gt 0 ] || singleton_replicas=0
  shopt -u patsub_replacement 2>/dev/null || true # bash 5.2: '&' in a value stays literal
  text="$(<"$TOFU_DIR/k8s.yaml.tmpl")"
  if [ "$clients" -gt 0 ]; then
    text="${text//__INTERNAL_IP__/$(tofu_run output -raw server_internal_ip)}"
    text="${text//__OTEL_INTERNAL_IP__/$(tofu_run output -raw otel_internal_ip)}"
    text="${text//__CLIENT_IP_RANGE__/$(tofu_run output -raw client_ip_range)}"
  else
    text="${text%%$'\n'"$CLIENT_VMS_ONLY"*}"
  fi
  text="${text//__NAMESPACE__/$(tofu_run output -raw k8s_namespace)}"
  text="${text//__K8S_SERVICE_ACCOUNT__/$(tofu_run output -raw k8s_service_account)}"
  text="${text//__GCP_SERVICE_ACCOUNT__/$(tofu_run output -raw server_service_account)}"
  text="${text//__PROJECT__/$PROJECT}"
  text="${text//__TOKEN_SECRET__/$(tofu_run output -raw auth_token_secret)}"
  text="${text//__SPANNER_DATABASE__/$(tofu_run output -raw spanner_database_uri)}"
  text="${text//__GCS_BUCKET__/$(tofu_run output -raw blob_bucket)}"
  text="${text//__REPLICAS__/$1}"
  text="${text//__IMAGE__/$image}"
  text="${text//__MIGRATION_JOB__/$(migration_job)}"
  text="${text//__GRAFANA_K8S_SERVICE_ACCOUNT__/grafana}"
  text="${text//__GRAFANA_SERVICE_ACCOUNT__/$(tofu_run output -raw grafana_service_account)}"
  text="${text//__GRAFANA_ADMIN_SECRET__/$(tofu_run output -raw grafana_admin_secret)}"
  text="${text//__GRAFANA_REPLICAS__/$singleton_replicas}"
  text="${text//__OTEL_K8S_SERVICE_ACCOUNT__/otel-collector}"
  text="${text//__OTEL_SERVICE_ACCOUNT__/$(tofu_run output -raw otel_collector_service_account)}"
  text="${text//__OTEL_REPLICAS__/$singleton_replicas}"
  text="${text//__DOCKER_HUB__/$(tofu_run output -raw docker_hub_repository)}"
  # Grafana and the collector read their configuration only at start, so a change to it restarts
  # the pod.
  text="${text//__GRAFANA_CONFIG_HASH__/$(config_map_hash "$text" grafana-provisioning)}"
  text="${text//__OTEL_CONFIG_HASH__/$(config_map_hash "$text" otel-collector-config)}"
  if [[ "$text" =~ __[A-Z0-9_]+__ ]]; then
    die "k8s.yaml.tmpl has a name up.sh does not fill in: ${BASH_REMATCH[0]}"
  fi
  printf '%s\n---\n' "$text"
  dashboards_config_map
}

# A hash of the ConfigMap $2 in the manifest text $1.
config_map_hash() {
  local config="${1#*$'\n'  name: "$2"$'\n'}"
  [ "$config" != "$1" ] || die "k8s.yaml.tmpl has no ConfigMap $2"
  printf '%s' "${config%%$'\n'---*}" | openssl dgst -sha256 -r | cut -c1-16
}

# The ConfigMap grafana-dashboards, with the dashboards in deploy/grafana. Their namespace
# variable starts on this setup's namespace (the placeholder __NAMESPACE__ in the JSON).
# kubectl apply keeps a copy of the ConfigMap in an annotation, which holds at most 256 KiB, so
# the dashboards together must stay below that.
dashboards_config_map() {
  local namespace file name json dir
  namespace="$(tofu_run output -raw k8s_namespace)"
  dir="$(mktemp -d)"
  for file in "$REPO_ROOT"/deploy/grafana/*.json; do
    name="$(basename "$file")"
    json="$(<"$file")"
    json="${json//__NAMESPACE__/$namespace}"
    if [[ "$json" =~ __[A-Z0-9_]+__ ]]; then
      rm -rf "$dir"
      die "$file has a name up.sh does not fill in: ${BASH_REMATCH[0]}"
    fi
    printf '%s\n' "$json" >"$dir/$name"
  done
  kubectl create configmap grafana-dashboards --namespace="$namespace" --dry-run=client \
    -o yaml --from-file="$dir" | kubectl label --local -f - jj-server/step=serve -o yaml
  rm -rf "$dir"
}

main "$@"
