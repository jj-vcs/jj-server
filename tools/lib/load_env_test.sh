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

set -euo pipefail

# Offline unit test suite for tools/lib/load_env.sh.
# Exercises precedence order, non-overwrite semantics, parsing edge cases,
# idempotency/deferral, derived variable bridging, and
# jj_server_require_live_env fail-fast behavior.

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
load_env_sh="${script_dir}/load_env.sh"

base_tmp="${TMPDIR:-/tmp}"
mkdir -p "${base_tmp}"
work_dir="$(mktemp -d "${base_tmp%/}/jj_server_load_env_test.XXXXXX")"
trap 'rm -rf "${work_dir}"' EXIT

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

pass() {
  echo "PASS: $*"
}

assert_eq() {
  local actual="$1" expected="$2" msg="$3"
  if [[ "${actual}" != "${expected}" ]]; then
    fail "${msg}: got '${actual}', expected '${expected}'"
  fi
}

# Helper to run a bash snippet in a clean environment (stripped of jj-server vars).
run_clean() {
  env -i \
    PATH="${PATH}" \
    HOME="${work_dir}/home" \
    TMPDIR="${work_dir}/tmp" \
    "$@"
}

mkdir -p "${work_dir}/home" "${work_dir}/tmp"

# Test 0: Executable bit on load_env.sh and load_env_test.sh.
[[ -x "${load_env_sh}" ]] || fail "load_env.sh must be executable"
[[ -x "${script_dir}/load_env_test.sh" ]] || fail "load_env_test.sh must be executable"
pass "load_env.sh and load_env_test.sh are executable"

# Test 1: Default values & derived variable bridging with no env files present.
out="$(run_clean bash -euo pipefail -c '
  JJ_SERVER_REPO_ROOT="'"${work_dir}"'/empty/repo"
  mkdir -p "${JJ_SERVER_REPO_ROOT}"
  source "'"${load_env_sh}"'"
  printf "%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s\n" \
    "${GCP_PROJECT_ID}" "${PROJECT_ID}" "${GCP_PROJECT}" \
    "${GCP_REGION}" "${REGION}" "${GCP_ZONE}" "${ZONE}" \
    "${GKE_CLUSTER_NAME}" "${GKE_KUBE_CONTEXT}" "${KUBE_CONTEXT}" \
    "${GKE_MASTER_CIDR}" "${MASTER_CIDR}" \
    "${IMAGE_REGISTRY}" "${GCS_BUCKET}"
  printf "%s|%s|%s\n" \
    "${BUILD_HOST}" "${WORK_ROOT}" "${GEMINI_API_KEY_CREDENTIAL_URI}"
')"
line1="$(printf '%s\n' "${out}" | sed -n '1p')"
line2="$(printf '%s\n' "${out}" | sed -n '2p')"
assert_eq "${line1}" \
  "my-gcp-project|my-gcp-project|my-gcp-project|us-central1|us-central1|us-central1-a|us-central1-a|jj-server|gke_my-gcp-project_us-central1-a_jj-server|gke_my-gcp-project_us-central1-a_jj-server|172.16.0.32/28|172.16.0.32/28|us-central1-docker.pkg.dev/my-gcp-project/jj-server|my-gcp-project-jj-server-blobs" \
  "defaults line 1"
assert_eq "${line2}" \
  "build.jj-server.example.com|${work_dir}/tmp/jj-server-work|secret://jj-server/gemini-api-key" \
  "defaults line 2"
pass "default values and derived bridging work with no env file"

# Test 2: Parsing (.env comments, blanks, export prefix, single/double quotes, ${VAR} expansion).
cat > "${work_dir}/parse.env" <<'EOF'
# Full line comment
   # Indented comment

GCP_PROJECT_ID=acme-prod   # inline comment
export GCP_REGION="us-east1"
GCP_ZONE='${GCP_REGION}-b'
GKE_CLUSTER_NAME="custom-jj"
IMAGE_REGISTRY="${GCP_REGION}-docker.pkg.dev/${GCP_PROJECT_ID}/${GKE_CLUSTER_NAME}"
BUILD_HOST=build.acme.example.com
WORK_ROOT="${TMPDIR:-/fallback}/custom-work"
EOF

out="$(run_clean bash -euo pipefail -c '
  export JJ_SERVER_ENV_FILE="'"${work_dir}"'/parse.env"
  source "'"${load_env_sh}"'"
  printf "%s|%s|%s|%s|%s|%s|%s\n" \
    "${GCP_PROJECT_ID}" "${GCP_REGION}" "${GCP_ZONE}" \
    "${IMAGE_REGISTRY}" "${AR_REPO}" \
    "${BUILD_HOST}" "${WORK_ROOT}"
')"
assert_eq "${out}" \
  "acme-prod|us-east1|\${GCP_REGION}-b|us-east1-docker.pkg.dev/acme-prod/custom-jj|us-east1-docker.pkg.dev/acme-prod/custom-jj|build.acme.example.com|${work_dir}/tmp/custom-work" \
  "env file parsing and quoting"
pass "parser handles comments, export prefix, single/double quotes, and \${VAR} expansion"

# Test 3: Caller environment variables ALWAYS win over env file.
out="$(run_clean bash -euo pipefail -c '
  export JJ_SERVER_ENV_FILE="'"${work_dir}"'/parse.env"
  export GCP_PROJECT_ID="caller-proj"
  export GCP_REGION="us-west2"
  export BUILD_HOST="caller-build.example.com"
  source "'"${load_env_sh}"'"
  printf "%s|%s|%s|%s|%s\n" \
    "${GCP_PROJECT_ID}" "${PROJECT_ID}" "${GCP_REGION}" "${BUILD_HOST}" "${IMAGE_REGISTRY}"
')"
assert_eq "${out}" \
  "caller-proj|caller-proj|us-west2|caller-build.example.com|us-west2-docker.pkg.dev/caller-proj/custom-jj" \
  "caller env precedence"
pass "caller env vars always win over .env file and drive derived vars"

# Test 4: Legacy alias bridging (PROJECT_ID / REGION / ZONE / MASTER_CIDR / KUBE_CONTEXT).
out="$(run_clean bash -euo pipefail -c '
  export JJ_SERVER_REPO_ROOT="'"${work_dir}"'/empty/repo"
  export PROJECT_ID="legacy-proj"
  export REGION="asia-northeast1"
  export ZONE="asia-northeast1-c"
  export MASTER_CIDR="172.16.9.0/28"
  source "'"${load_env_sh}"'"
  printf "%s|%s|%s|%s|%s|%s\n" \
    "${GCP_PROJECT_ID}" "${GCP_PROJECT}" "${GCP_REGION}" "${GCP_ZONE}" \
    "${GKE_MASTER_CIDR}" "${GKE_KUBE_CONTEXT}"
')"
assert_eq "${out}" \
  "legacy-proj|legacy-proj|asia-northeast1|asia-northeast1-c|172.16.9.0/28|gke_legacy-proj_asia-northeast1-c_jj-server" \
  "legacy variable bridging"
pass "legacy variable names bridge cleanly to canonical vars"

# Test 5: Precedence order: JJ_SERVER_ENV_FILE > ../.env > XDG config env.
mkdir -p "${work_dir}/prec/repo" "${work_dir}/xdg/jj-server"
printf 'GCP_PROJECT_ID=from-explicit\n' > "${work_dir}/explicit.env"
printf 'GCP_PROJECT_ID=from-parent\n' > "${work_dir}/prec/.env"
printf 'GCP_PROJECT_ID=from-xdg\n' > "${work_dir}/xdg/jj-server/env"

# 5a: Explicit JJ_SERVER_ENV_FILE wins over ../.env and XDG.
out="$(run_clean bash -euo pipefail -c '
  export JJ_SERVER_REPO_ROOT="'"${work_dir}"'/prec/repo"
  export XDG_CONFIG_HOME="'"${work_dir}"'/xdg"
  export JJ_SERVER_ENV_FILE="'"${work_dir}"'/explicit.env"
  source "'"${load_env_sh}"'"
  printf "%s|%s\n" "${GCP_PROJECT_ID}" "${JJ_SERVER_ENV_LOADED_FILE}"
')"
assert_eq "${out}" "from-explicit|${work_dir}/explicit.env" "precedence 1 (explicit)"

# 5b: ../.env wins over XDG.
out="$(run_clean bash -euo pipefail -c '
  export JJ_SERVER_REPO_ROOT="'"${work_dir}"'/prec/repo"
  export XDG_CONFIG_HOME="'"${work_dir}"'/xdg"
  source "'"${load_env_sh}"'"
  printf "%s|%s\n" "${GCP_PROJECT_ID}" "${JJ_SERVER_ENV_LOADED_FILE}"
')"
assert_eq "${out}" "from-parent|${work_dir}/prec/.env" "precedence 2 (parent .env)"

# 5c: XDG wins when ../.env is absent.
mkdir -p "${work_dir}/no-parent/repo"
out="$(run_clean bash -euo pipefail -c '
  export JJ_SERVER_REPO_ROOT="'"${work_dir}"'/no-parent/repo"
  export XDG_CONFIG_HOME="'"${work_dir}"'/xdg"
  source "'"${load_env_sh}"'"
  printf "%s|%s\n" "${GCP_PROJECT_ID}" "${JJ_SERVER_ENV_LOADED_FILE}"
')"
assert_eq "${out}" "from-xdg|${work_dir}/xdg/jj-server/env" "precedence 3 (XDG)"
pass "precedence order (JJ_SERVER_ENV_FILE > ../.env > XDG) verified"

# Test 6: Unreadable JJ_SERVER_ENV_FILE errors out.
set +e
err_out="$(run_clean bash -euo pipefail -c '
  export JJ_SERVER_ENV_FILE="'"${work_dir}"'/does-not-exist.env"
  source "'"${load_env_sh}"'"
' 2>&1)"
rc=$?
set -e
[[ "${rc}" -ne 0 ]] || fail "expected non-zero exit for missing JJ_SERVER_ENV_FILE"
[[ "${err_out}" == *"not readable"* ]] || fail "expected readable error message, got: ${err_out}"
pass "missing/unreadable JJ_SERVER_ENV_FILE fails fast"

# Test 7: JJ_SERVER_LOAD_ENV_DEFER=1 and idempotency via _JJ_SERVER_ENV_LOADED.
out="$(run_clean bash -euo pipefail -c '
  export JJ_SERVER_LOAD_ENV_DEFER=1
  export JJ_SERVER_ENV_FILE="'"${work_dir}"'/explicit.env"
  source "'"${load_env_sh}"'"
  before="${GCP_PROJECT_ID:-UNSET}"
  jj_server_load_env
  first="${GCP_PROJECT_ID}"
  export JJ_SERVER_ENV_FILE="'"${work_dir}"'/parse.env"
  # Second call without --force must be idempotent no-op.
  jj_server_load_env
  second="${GCP_PROJECT_ID}"
  printf "%s|%s|%s\n" "${before}" "${first}" "${second}"
')"
assert_eq "${out}" "UNSET|from-explicit|from-explicit" "defer and idempotency"
pass "JJ_SERVER_LOAD_ENV_DEFER=1 and idempotent load verified"

# Test 8: jj_server_require_live_env fails with exit 2 on empty/placeholder values and succeeds on real project.
for bad_proj in "" "my-gcp-project" "<YOUR_GCP_PROJECT>" "example-gcp-project"; do
  set +e
  run_clean bash -euo pipefail -c '
    export JJ_SERVER_REPO_ROOT="'"${work_dir}"'/empty/repo"
    source "'"${load_env_sh}"'"
    GCP_PROJECT_ID="'"${bad_proj}"'"
    jj_server_require_live_env
  ' >/dev/null 2>&1
  rc=$?
  set -e
  assert_eq "${rc}" "2" "jj_server_require_live_env for '${bad_proj}'"
done

run_clean bash -euo pipefail -c '
  export JJ_SERVER_REPO_ROOT="'"${work_dir}"'/empty/repo"
  export GCP_PROJECT_ID="real-demo-project-123"
  source "'"${load_env_sh}"'"
  jj_server_require_live_env
'
pass "jj_server_require_live_env rejects placeholders with exit 2 and accepts real project IDs"

# Test 9: infra/setup_gcp_demo.sh takes cluster and repository names from the env file.
setup_sh="${script_dir}/../../infra/setup_gcp_demo.sh"
setup_names() {
  run_clean env "$@" bash "${setup_sh}" --dry-run --step network 2>&1 \
    | sed -n 's/.*artifacts repositories create \([^ ]*\) .*/\1/p'
}
setup_cluster() {
  run_clean env "$@" bash "${setup_sh}" --dry-run --step cluster 2>&1 \
    | sed -n 's/.*container clusters create \([^ ]*\) .*/\1/p'
}
printf 'GCP_PROJECT_ID=acme-prod\nGKE_CLUSTER_NAME=file-cluster\nIMAGE_REGISTRY=us-east1-docker.pkg.dev/acme-prod/file-repo\n' \
  > "${work_dir}/setup.env"
printf 'GCP_PROJECT_ID=acme-prod\nIMAGE_REGISTRY=docker.io/Some_User\n' > "${work_dir}/setup-hub.env"
assert_eq "$(setup_cluster JJ_SERVER_ENV_FILE="${work_dir}/setup.env")" "file-cluster" "cluster name from env file"
assert_eq "$(setup_names JJ_SERVER_ENV_FILE="${work_dir}/setup.env")" "file-repo" "repository name from env file"
assert_eq "$(setup_names JJ_SERVER_ENV_FILE="${work_dir}/setup-hub.env")" "jj-server" "non-Artifact-Registry value keeps default repository"
assert_eq "$(setup_names JJ_SERVER_ENV_FILE="${work_dir}/setup.env" AR_REPO=caller-repo)" "caller-repo" "caller AR_REPO wins"
assert_eq "$(setup_cluster JJ_SERVER_ENV_FILE="${work_dir}/setup.env" CLUSTER_NAME=caller-cluster)" "caller-cluster" "caller CLUSTER_NAME wins"
assert_eq "$(setup_cluster PROJECT_ID=p1 JJ_SERVER_REPO_ROOT="${work_dir}/empty/repo")" "jj-server" "default cluster name"
pass "setup_gcp_demo.sh reads cluster and repository names from the env file"

echo "ALL LOAD_ENV TESTS PASSED"
