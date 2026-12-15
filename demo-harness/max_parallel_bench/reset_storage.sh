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

# Idempotent storage reset for jj-server max-parallelism benchmarks.
#
# Scales jj-server, jj-meta (and optionally jj-server-operator) to 0, wipes CNPG
# PostgreSQL 17 database `jjserver` (DROP SCHEMA public CASCADE; CREATE SCHEMA
# public; VACUUM FULL), runs jj-server-migrate (and jj-meta-migrate when
# jj-meta exists), wipes MinIO bucket(s) on jjserver-minio-pool-0-0, calls
# git-server POST /admin/repos/{repo}/reset, scales deployments back up, and
# asserts DB < 50 MB, 0 rows in cc_objects, and 0 MinIO objects.
#
# Usage:
#   reset_storage.sh [--kube-context CTX] [--system-ns NS]
#                    [--pg-cluster NAME] [--pg-db DB] [--pg-owner USER]
#                    [--minio-pod POD] [--minio-bucket BUCKET]
#                    [--meta-bucket BUCKET] [--minio-creds-secret NAME]
#                    [--git-server-url URL] [--git-server-svc NAME]
#                    [--git-repo REPO ...] [--skip-git-server]
#                    [--seed-git-dir PATH | --seed-git-pod-cache PATH]
#                    [--seed-window-end-oid SHA1] [--seed-window-commits N]
#                    [--seed-git-oid SHA1] [--seed-git-ref REF]
#                    [--seed-assert-absent-oid SHA1]
#                    [--jj-server-replicas N] [--jj-meta-replicas N]
#                    [--max-db-mb 50] [--dry-run]
set -euo pipefail
shopt -s inherit_errexit

export PATH="${HOME}/.local/bin:${PATH}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
_PRESET_KUBE_CONTEXT="${KUBE_CONTEXT:-}"
if [[ -f "${REPO_ROOT}/tools/lib/load_env.sh" ]]; then
  # shellcheck source=../../tools/lib/load_env.sh
  source "${REPO_ROOT}/tools/lib/load_env.sh"
fi

KUBECTL_BIN="${KUBECTL_BIN:-kubectl}"
if [[ -n "${KUBERNETES_SERVICE_HOST:-}" ]]; then
  KUBE_CONTEXT="${_PRESET_KUBE_CONTEXT}"
else
  KUBE_CONTEXT="${_PRESET_KUBE_CONTEXT:-${GKE_KUBE_CONTEXT:-${KUBE_CONTEXT:-}}}"
fi
SYSTEM_NS="${SYSTEM_NS:-jj-server-system}"
PG_CLUSTER="${PG_CLUSTER:-jjserver-pg}"
PG_DB="${PG_DB:-jjserver}"
PG_OWNER="${PG_OWNER:-jjserver}"
PG_SECRET="${PG_SECRET:-jjserver-pg-app}"
MINIO_POD="${MINIO_POD:-jjserver-minio-pool-0-0}"
MINIO_BUCKET="${MINIO_BUCKET:-jjserver-blobs}"
META_BUCKET="${META_BUCKET:-jjserver-meta-payloads}"
MINIO_CREDS_SECRET="${MINIO_CREDS_SECRET:-jjserver-minio-creds}"
GIT_SERVER_URL="${GIT_SERVER_URL:-}"
GIT_SERVER_SVC="${GIT_SERVER_SVC:-git-server}"
GIT_SERVER_PORT="${GIT_SERVER_PORT:-8080}"
SEED_GIT_DIR="${SEED_GIT_DIR:-}"
SEED_GIT_POD_CACHE="${SEED_GIT_POD_CACHE:-}"
SEED_WINDOW_END_OID="${SEED_WINDOW_END_OID:-d06ce6f1eb5eeffd4ebcfde345dc34a98131d106}"
SEED_WINDOW_COMMITS="${SEED_WINDOW_COMMITS:-501}"
SEED_GIT_OID="${SEED_GIT_OID:-8f89357faa07f99e1b5a9e5a0a92357e29c3e6f1}"
SEED_GIT_REF="${SEED_GIT_REF:-refs/heads/upstream-base}"
SEED_ASSERT_ABSENT_OID="${SEED_ASSERT_ABSENT_OID:-d06ce6f1eb5eeffd4ebcfde345dc34a98131d106}"
OPERATOR_DEPLOYMENT="${OPERATOR_DEPLOYMENT:-jj-server-operator}"
JJ_SERVER_REPLICAS=""
JJ_META_REPLICAS=""
MAX_DB_MB="${MAX_DB_MB:-50}"
SKIP_GIT_SERVER=0
DRY_RUN=0
GIT_REPOS=()

log() { printf '[reset-storage %s] %s\n' "$(date -u +%H:%M:%SZ)" "$*" >&2; }
die() { log "ERROR: $*"; exit 2; }

usage() {
  sed -n '2,27p' "$0" | sed 's/^# \{0,1\}//'
}

while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --kube-context) KUBE_CONTEXT="$2"; shift 2 ;;
    --system-ns) SYSTEM_NS="$2"; shift 2 ;;
    --pg-cluster) PG_CLUSTER="$2"; shift 2 ;;
    --pg-db) PG_DB="$2"; shift 2 ;;
    --pg-owner) PG_OWNER="$2"; shift 2 ;;
    --pg-secret) PG_SECRET="$2"; shift 2 ;;
    --minio-pod) MINIO_POD="$2"; shift 2 ;;
    --minio-bucket) MINIO_BUCKET="$2"; shift 2 ;;
    --meta-bucket) META_BUCKET="$2"; shift 2 ;;
    --minio-creds-secret) MINIO_CREDS_SECRET="$2"; shift 2 ;;
    --git-server-url) GIT_SERVER_URL="$2"; shift 2 ;;
    --git-server-svc) GIT_SERVER_SVC="$2"; shift 2 ;;
    --git-server-port) GIT_SERVER_PORT="$2"; shift 2 ;;
    --git-repo) GIT_REPOS+=("$2"); shift 2 ;;
    --skip-git-server) SKIP_GIT_SERVER=1; shift ;;
    --seed-git-dir) SEED_GIT_DIR="$2"; shift 2 ;;
    --seed-git-pod-cache) SEED_GIT_POD_CACHE="$2"; shift 2 ;;
    --seed-window-end-oid) SEED_WINDOW_END_OID="$2"; shift 2 ;;
    --seed-window-commits) SEED_WINDOW_COMMITS="$2"; shift 2 ;;
    --seed-git-oid) SEED_GIT_OID="$2"; shift 2 ;;
    --seed-git-ref) SEED_GIT_REF="$2"; shift 2 ;;
    --seed-assert-absent-oid) SEED_ASSERT_ABSENT_OID="$2"; shift 2 ;;
    --jj-server-replicas) JJ_SERVER_REPLICAS="$2"; shift 2 ;;
    --jj-meta-replicas) JJ_META_REPLICAS="$2"; shift 2 ;;
    --operator-deployment) OPERATOR_DEPLOYMENT="$2"; shift 2 ;;
    --max-db-mb) MAX_DB_MB="$2"; shift 2 ;;
    --dry-run) DRY_RUN=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) die "unknown argument: $1" ;;
  esac
done

if [[ "${#GIT_REPOS[@]}" -eq 0 ]]; then
  GIT_REPOS=("torvalds-linux")
fi

kctl() {
  local args=()
  if [[ -n "${KUBE_CONTEXT}" ]]; then
    args+=(--context="${KUBE_CONTEXT}")
  fi
  "${KUBECTL_BIN}" "${args[@]}" -n "${SYSTEM_NS}" "$@"
}

deployment_exists() {
  kctl get deployment "$1" >/dev/null 2>&1
}

deployment_replicas() {
  kctl get deployment "$1" -o jsonpath='{.spec.replicas}' 2>/dev/null || printf '0'
}

wait_zero_pods() {
  local selector="$1"
  local label="$2"
  local waited=0
  while (( waited < 180 )); do
    local count
    count="$(kctl get pods -l "${selector}" --no-headers 2>/dev/null | wc -l | tr -d '[:space:]')"
    if [[ "${count}" == "0" ]]; then
      return 0
    fi
    sleep 2
    waited=$((waited + 2))
  done
  die "timed out waiting for 0 pods matching ${selector} (${label})"
}

find_pg_primary() {
  local pod
  pod="$(kctl get pods -l "cnpg.io/cluster=${PG_CLUSTER},role=primary" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
  if [[ -z "${pod}" ]]; then
    pod="$(kctl get pods -l "cnpg.io/cluster=${PG_CLUSTER},cnpg.io/instanceRole=primary" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
  fi
  if [[ -z "${pod}" ]]; then
    pod="${PG_CLUSTER}-1"
  fi
  printf '%s' "${pod}"
}

run_migrate_job() {
  local job_name="$1"
  local image="$2"
  local sa="$3"
  shift 3
  local extra_args=("$@")

  kctl delete job "${job_name}" --ignore-not-found --wait=true >/dev/null 2>&1 || true

  local args_json
  args_json="$(python3 - "${extra_args[@]}" <<'PY'
import json, sys
print(json.dumps(sys.argv[1:]))
PY
)"

  local pod_json
  pod_json="$(python3 - "${job_name}" "${SYSTEM_NS}" "${image}" "${sa}" "${PG_SECRET}" "${args_json}" <<'PY'
import json, sys
job_name, ns, image, sa, pg_secret, args_json = sys.argv[1:7]
args = json.loads(args_json)
is_server = job_name == "jj-server-migrate"
container = {
    "name": "migrate",
    "image": image,
    "args": args,
    "env": [
        {
            "name": "DATABASE_URL",
            "valueFrom": {"secretKeyRef": {"name": pg_secret, "key": "uri"}},
        }
    ],
    "resources": {
        "requests": {"cpu": "250m", "memory": "256Mi"},
        "limits": {"memory": "512Mi"},
    },
    "securityContext": {
        "allowPrivilegeEscalation": False,
        "readOnlyRootFilesystem": True,
        "capabilities": {"drop": ["ALL"]},
    },
}
if is_server:
    container["envFrom"] = [{"configMapRef": {"name": "jj-server-config"}}]
else:
    container["env"].extend([
        {"name": "STORE_BACKEND", "value": "postgres"},
        {"name": "DB_DRIVER", "value": "postgres"},
    ])
manifest = {
    "apiVersion": "batch/v1",
    "kind": "Job",
    "metadata": {
        "name": job_name,
        "namespace": ns,
        "labels": {"app": job_name, "app.kubernetes.io/part-of": "jj-server"},
    },
    "spec": {
        "backoffLimit": 3,
        "template": {
            "metadata": {
                "labels": {"app": job_name, "app.kubernetes.io/part-of": "jj-server"},
            },
            "spec": {
                "serviceAccountName": sa,
                "enableServiceLinks": False,
                "restartPolicy": "OnFailure",
                "securityContext": {
                    "runAsNonRoot": True,
                    "runAsUser": 65532,
                    "runAsGroup": 65532,
                    "seccompProfile": {"type": "RuntimeDefault"},
                },
                "containers": [container],
            },
        },
    },
}
print(json.dumps(manifest))
PY
)"

  printf '%s\n' "${pod_json}" | kctl apply -f - >/dev/null
  if ! kctl wait --for=condition=complete "job/${job_name}" --timeout=180s >&2; then
    kctl logs "job/${job_name}" --tail=50 >&2 || true
    die "migration job ${job_name} failed"
  fi
}

wipe_minio_bucket() {
  local bucket="$1"
  local access_key="$2"
  local secret_key="$3"
  log "wiping MinIO bucket ${bucket} on pod ${MINIO_POD}"
  kctl exec "${MINIO_POD}" -- env \
    MINIO_RESET_USER="${access_key}" \
    MINIO_RESET_PASS="${secret_key}" \
    MINIO_RESET_BUCKET="${bucket}" \
    sh -ceu '
      if command -v mc >/dev/null 2>&1; then
        cfg="/tmp/mc-reset-$$"
        trap "rm -rf \"${cfg}\"" EXIT
        mc --config-dir "${cfg}" alias set local http://127.0.0.1:9000 "${MINIO_RESET_USER}" "${MINIO_RESET_PASS}" >/dev/null
        if ! mc --config-dir "${cfg}" stat "local/${MINIO_RESET_BUCKET}" >/dev/null 2>&1 \
           && ! mc --config-dir "${cfg}" ls "local/${MINIO_RESET_BUCKET}" >/dev/null 2>&1; then
          mc --config-dir "${cfg}" mb --ignore-existing "local/${MINIO_RESET_BUCKET}" >/dev/null
        fi
        if [ -n "$(mc --config-dir "${cfg}" ls "local/${MINIO_RESET_BUCKET}")" ]; then
          mc --config-dir "${cfg}" rm --recursive --force --dangerous "local/${MINIO_RESET_BUCKET}/" >/dev/null
        fi
      else
        for d in /export*; do
          if [ -d "${d}/${MINIO_RESET_BUCKET}" ]; then
            find "${d}/${MINIO_RESET_BUCKET}" -mindepth 1 -maxdepth 1 -exec rm -rf {} +
          fi
        done
      fi
    '
}

count_minio_objects() {
  local bucket="$1"
  local access_key="$2"
  local secret_key="$3"
  kctl exec "${MINIO_POD}" -- env \
    MINIO_RESET_USER="${access_key}" \
    MINIO_RESET_PASS="${secret_key}" \
    MINIO_RESET_BUCKET="${bucket}" \
    sh -ceu '
      if command -v mc >/dev/null 2>&1; then
        cfg="/tmp/mc-count-$$"
        trap "rm -rf \"${cfg}\"" EXIT
        mc --config-dir "${cfg}" alias set local http://127.0.0.1:9000 "${MINIO_RESET_USER}" "${MINIO_RESET_PASS}" >/dev/null
        out="$(mc --config-dir "${cfg}" ls --recursive "local/${MINIO_RESET_BUCKET}")"
        n=0
        if [ -n "${out}" ]; then
          while IFS= read -r line; do
            [ -n "${line}" ] && n=$((n + 1))
          done <<EOF
${out}
EOF
        fi
        printf "%s" "${n}"
      else
        total=0
        for d in /export*; do
          if [ -d "${d}/${MINIO_RESET_BUCKET}" ]; then
            out="$(find "${d}/${MINIO_RESET_BUCKET}" -mindepth 1 -type f 2>/dev/null || true)"
            if [ -n "${out}" ]; then
              while IFS= read -r line; do
                [ -n "${line}" ] && total=$((total + 1))
              done <<EOF
${out}
EOF
            fi
          fi
        done
        printf "%s" "${total}"
      fi
    '
}

reset_git_server_repos() {
  local base_url="${GIT_SERVER_URL}"
  local pf_pid=""
  local pf_log=""

  cleanup_pf() {
    if [[ -n "${pf_pid}" ]]; then
      kill "${pf_pid}" 2>/dev/null || true
      wait "${pf_pid}" 2>/dev/null || true
    fi
    if [[ -n "${pf_log}" && -f "${pf_log}" ]]; then
      rm -f "${pf_log}"
    fi
  }
  trap cleanup_pf RETURN

  if [[ -z "${base_url}" ]]; then
    if [[ -n "${KUBERNETES_SERVICE_HOST:-}" ]]; then
      base_url="http://${GIT_SERVER_SVC}.${SYSTEM_NS}.svc.cluster.local:${GIT_SERVER_PORT}"
    else
      if ! kctl get svc "${GIT_SERVER_SVC}" >/dev/null 2>&1; then
        die "git-server service ${SYSTEM_NS}/${GIT_SERVER_SVC} not found (pass --skip-git-server if not deployed)"
      fi
      local local_port
      local_port="$(python3 - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
)"
      pf_log="$(mktemp /tmp/git-server-pf-XXXXXX.log)"
      local pf_args=()
      if [[ -n "${KUBE_CONTEXT}" ]]; then
        pf_args+=(--context="${KUBE_CONTEXT}")
      fi
      "${KUBECTL_BIN}" "${pf_args[@]}" -n "${SYSTEM_NS}" \
        port-forward "svc/${GIT_SERVER_SVC}" "${local_port}:${GIT_SERVER_PORT}" >"${pf_log}" 2>&1 &
      pf_pid=$!
      base_url="http://127.0.0.1:${local_port}"
      local ready=0
      for _ in $(seq 1 60); do
        if curl -fsS -m 2 "${base_url}/healthz" >/dev/null 2>&1; then
          ready=1
          break
        fi
        sleep 0.5
      done
      if (( ready == 0 )); then
        cat "${pf_log}" >&2 || true
        die "timed out waiting for git-server port-forward (${GIT_SERVER_SVC}:${GIT_SERVER_PORT})"
      fi
    fi
  fi

  for repo in "${GIT_REPOS[@]}"; do
    local url="${base_url%/}/admin/repos/${repo}/reset"
    log "resetting git-server repo ${repo} via POST ${url}"
    curl -fsS -m 30 -X POST "${url}" >/dev/null \
      || die "git-server reset failed for repo ${repo} (${url})"

    if [[ -n "${SEED_GIT_DIR}" && -n "${SEED_GIT_POD_CACHE}" ]]; then
      die "specify at most one of --seed-git-dir or --seed-git-pod-cache"
    fi
    if [[ -n "${SEED_GIT_DIR}" || -n "${SEED_GIT_POD_CACHE}" ]]; then
      # Compute all topological pre-window boundary parents for --objects=window-closure
      # (e.g. all 21 pre-window boundary parents of the 501-commit tail ending at d06ce6f1)
      # so 100% of pre-window commits exist on git-server and 0 live-window commits leak.
      local seed_awk='
        {
          win[$1] = 1
          nlines++
          lines[nlines] = $0
        }
        END {
          idx = 0
          have_primary = 0
          for (i = 1; i <= nlines; i++) {
            nf = split(lines[i], f, " ")
            for (j = 2; j <= nf; j++) {
              p = f[j]
              if (!(p in win) && !(p in seen)) {
                seen[p] = 1
                order[++n] = p
                if (primary != "" && p == primary) {
                  have_primary = 1
                }
              }
            }
          }
          if (have_primary) {
            printf "%s:%s\n", primary, pref
            for (i = 1; i <= n; i++) {
              if (order[i] != primary) {
                idx++
                printf "%s:refs/upstream-parents/%02d\n", order[i], idx
              }
            }
          } else {
            for (i = 1; i <= n; i++) {
              if (i == 1) {
                printf "%s:%s\n", order[i], pref
              } else {
                idx++
                printf "%s:refs/upstream-parents/%02d\n", order[i], idx
              }
            }
          }
        }
      '
      local primary_pushed_oid="${SEED_GIT_OID}"
      if [[ -n "${SEED_GIT_DIR}" ]]; then
        local src_git_dir="${SEED_GIT_DIR}"
        if [[ -d "${SEED_GIT_DIR}/.git" ]]; then
          src_git_dir="${SEED_GIT_DIR}/.git"
        fi
        [[ -d "${src_git_dir}" ]] || die "--seed-git-dir ${SEED_GIT_DIR} does not exist"
        local refspecs=()
        if (( SEED_WINDOW_COMMITS > 0 )); then
          while IFS= read -r spec; do
            [[ -n "${spec}" ]] && refspecs+=("${spec}")
          done < <(
            git -c safe.directory='*' --git-dir "${src_git_dir}" \
              rev-list --topo-order --parents -n "${SEED_WINDOW_COMMITS}" "${SEED_WINDOW_END_OID}" \
              | awk -v primary="${SEED_GIT_OID}" -v pref="${SEED_GIT_REF}" "${seed_awk}"
          )
        else
          refspecs=("${SEED_GIT_OID}:${SEED_GIT_REF}")
        fi
        (( "${#refspecs[@]}" > 0 )) || die "no pre-window boundary refspecs computed from ${src_git_dir}"
        primary_pushed_oid="${refspecs[0]%%:*}"
        log "seeding git-server repo ${repo} via HTTP push (${#refspecs[@]} boundary ref(s), primary=${primary_pushed_oid} -> ${SEED_GIT_REF}) from ${src_git_dir}"
        git -c safe.directory='*' --git-dir "${src_git_dir}" push --no-follow-tags \
          "${base_url%/}/${repo}.git" "${refspecs[@]}" >&2 \
          || die "git push seed failed for repo ${repo}"
      else
        local git_pod
        git_pod="$(kctl get pods -l "app=${GIT_SERVER_SVC}" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
        [[ -n "${git_pod}" ]] || die "git-server pod (app=${GIT_SERVER_SVC}) not found for --seed-git-pod-cache"
        log "seeding git-server repo ${repo} inside pod ${git_pod} from ${SEED_GIT_POD_CACHE} (window=${SEED_WINDOW_COMMITS}, primary=${SEED_GIT_OID} -> ${SEED_GIT_REF})"
        primary_pushed_oid="$(
          kctl exec "${git_pod}" -- env \
            SEED_SRC="${SEED_GIT_POD_CACHE}" \
            SEED_DST="/var/lib/git/${repo}.git" \
            SEED_END="${SEED_WINDOW_END_OID}" \
            SEED_WIN="${SEED_WINDOW_COMMITS}" \
            SEED_OID="${SEED_GIT_OID}" \
            SEED_REF="${SEED_GIT_REF}" \
            SEED_AWK="${seed_awk}" \
            sh -ceu '
              if [ "${SEED_WIN}" -gt 0 ]; then
                specs="$(git -c safe.directory="*" --git-dir "${SEED_SRC}" rev-list --topo-order --parents -n "${SEED_WIN}" "${SEED_END}" \
                  | awk -v primary="${SEED_OID}" -v pref="${SEED_REF}" "${SEED_AWK}")"
              else
                specs="${SEED_OID}:${SEED_REF}"
              fi
              set -- ${specs}
              [ "$#" -gt 0 ] || { echo "no boundary refspecs computed" >&2; exit 1; }
              first="$1"
              git -c safe.directory="*" --git-dir "${SEED_SRC}" push --no-follow-tags "${SEED_DST}" "$@" >&2
              printf "%s\n" "${first%%:*}"
            '
        )" || die "in-pod git seed failed for repo ${repo}"
        primary_pushed_oid="$(printf '%s' "${primary_pushed_oid}" | tr -d '[:space:]')"
      fi

      local verify_url="${base_url%/}/admin/repos/${repo}/verify?ref=${SEED_GIT_REF}&expected_sha=${primary_pushed_oid}"
      log "verifying pre-window seed on ${repo} via GET ${verify_url}"
      local verify_json
      verify_json="$(curl -fsS -m 600 "${verify_url}")" || die "git-server seed verify failed for ${repo}"
      python3 - "${verify_json}" "${primary_pushed_oid}" <<'PY' || die "git-server seed verify assertions failed for ${repo}"
import json, sys
doc = json.loads(sys.argv[1])
want = sys.argv[2].lower()
if not (doc.get("ok") and doc.get("sha1_match") and doc.get("fsck_ok") and str(doc.get("sha1", "")).lower() == want):
    raise SystemExit(f"seed verify failed: {doc}")
PY

      if [[ -n "${SEED_ASSERT_ABSENT_OID}" ]]; then
        local has_url="${base_url%/}/admin/repos/${repo}/has-objects"
        local has_json
        has_json="$(curl -fsS -m 30 -H 'Content-Type: application/json' \
          -d "{\"oids\":[\"${SEED_ASSERT_ABSENT_OID}\"]}" "${has_url}")" \
          || die "git-server has-objects check failed for ${repo}"
        python3 - "${has_json}" "${SEED_ASSERT_ABSENT_OID}" <<'PY' || die "post-window commit leaked into git-server seed for ${repo}"
import json, sys
doc = json.loads(sys.argv[1])
absent = sys.argv[2].lower()
present = [x.lower() for x in (doc.get("present") or [])]
if not doc.get("ok") or absent in present:
    raise SystemExit(f"expected {absent} absent after pre-window seed, got: {doc}")
PY
      fi
    fi
  done
}

GIT_SEEDED="false"
if (( SKIP_GIT_SERVER == 0 )) && [[ -n "${SEED_GIT_DIR}" || -n "${SEED_GIT_POD_CACHE}" ]]; then
  GIT_SEEDED="true"
fi

if (( DRY_RUN == 1 )); then
  log "DRY-RUN: would reset CNPG ${PG_CLUSTER}/${PG_DB}, MinIO ${MINIO_POD}/${MINIO_BUCKET}, git-server repos=(${GIT_REPOS[*]}) seeded=${GIT_SEEDED} (${SEED_GIT_REF}=${SEED_GIT_OID}), scale jj-server/jj-meta down and back up, and assert DB < ${MAX_DB_MB} MB, cc_objects=0, minio_objects=0"
  printf '{"ok":true,"dry_run":true,"system_ns":"%s","pg_cluster":"%s","pg_db":"%s","minio_pod":"%s","minio_bucket":"%s","max_db_mb":%d,"git_server_seeded":%s,"git_seed_ref":"%s","git_seed_oid":"%s"}\n' \
    "${SYSTEM_NS}" "${PG_CLUSTER}" "${PG_DB}" "${MINIO_POD}" "${MINIO_BUCKET}" "${MAX_DB_MB}" \
    "${GIT_SEEDED}" "${SEED_GIT_REF}" "${SEED_GIT_OID}"
  exit 0
fi

# Capture live deployment images and replica counts before scaling down.
HAS_OPERATOR=0
OP_ORIG_REPLICAS=0
if deployment_exists "${OPERATOR_DEPLOYMENT}"; then
  HAS_OPERATOR=1
  OP_ORIG_REPLICAS="$(deployment_replicas "${OPERATOR_DEPLOYMENT}")"
fi

deployment_exists "jj-server" || die "deployment jj-server not found in ${SYSTEM_NS}"
JJ_SERVER_IMAGE="$(kctl get deployment jj-server -o jsonpath='{.spec.template.spec.containers[0].image}')"
if [[ -z "${JJ_SERVER_REPLICAS}" ]]; then
  JJ_SERVER_REPLICAS="$(deployment_replicas jj-server)"
  if [[ -z "${JJ_SERVER_REPLICAS}" || "${JJ_SERVER_REPLICAS}" == "0" ]]; then
    JJ_SERVER_REPLICAS=4
  fi
fi

HAS_META=0
JJ_META_IMAGE=""
if deployment_exists "jj-meta"; then
  HAS_META=1
  JJ_META_IMAGE="$(kctl get deployment jj-meta -o jsonpath='{.spec.template.spec.containers[0].image}')"
  if [[ -z "${JJ_META_REPLICAS}" ]]; then
    JJ_META_REPLICAS="$(deployment_replicas jj-meta)"
    if [[ -z "${JJ_META_REPLICAS}" || "${JJ_META_REPLICAS}" == "0" ]]; then
      JJ_META_REPLICAS=2
    fi
  fi
fi

log "1. Scaling workloads to 0 (jj-server=${JJ_SERVER_REPLICAS}, jj-meta=${JJ_META_REPLICAS:-0}, operator=${OP_ORIG_REPLICAS})"
if (( HAS_OPERATOR == 1 && OP_ORIG_REPLICAS > 0 )); then
  kctl scale deployment "${OPERATOR_DEPLOYMENT}" --replicas=0 >&2
  wait_zero_pods "app=${OPERATOR_DEPLOYMENT}" "${OPERATOR_DEPLOYMENT}"
fi
kctl scale deployment jj-server --replicas=0 >&2
if (( HAS_META == 1 )); then
  kctl scale deployment jj-meta --replicas=0 >&2
fi
wait_zero_pods "app=jj-server" "jj-server"
if (( HAS_META == 1 )); then
  wait_zero_pods "app=jj-meta" "jj-meta"
fi

PG_PRIMARY="$(find_pg_primary)"
log "2. Wiping CNPG PostgreSQL 17 database ${PG_DB} on primary pod ${PG_PRIMARY}"
kctl exec -i "${PG_PRIMARY}" -c postgres -- psql -v ON_ERROR_STOP=1 -U postgres -d "${PG_DB}" <<SQL >&2
SELECT pg_terminate_backend(pid)
  FROM pg_stat_activity
 WHERE datname = '${PG_DB}'
   AND pid <> pg_backend_pid();
DROP SCHEMA IF EXISTS public CASCADE;
CREATE SCHEMA public AUTHORIZATION "${PG_OWNER}";
GRANT ALL ON SCHEMA public TO "${PG_OWNER}";
GRANT ALL ON SCHEMA public TO public;
VACUUM FULL;
SQL

log "3. Running jj-server-migrate (image=${JJ_SERVER_IMAGE})"
run_migrate_job "jj-server-migrate" "${JJ_SERVER_IMAGE}" "jj-server" "--migrate-only"
if (( HAS_META == 1 )); then
  log "3b. Running jj-meta-migrate (image=${JJ_META_IMAGE})"
  run_migrate_job "jj-meta-migrate" "${JJ_META_IMAGE}" "jj-meta" "--migrate-only" "--table-prefix=meta_" "--max-conns=4"
fi

log "4. Reading MinIO credentials from secret ${MINIO_CREDS_SECRET} and wiping buckets"
MINIO_ACCESS_KEY="$(kctl get secret "${MINIO_CREDS_SECRET}" -o jsonpath='{.data.accessKey}' | base64 -d)"
MINIO_SECRET_KEY="$(kctl get secret "${MINIO_CREDS_SECRET}" -o jsonpath='{.data.secretKey}' | base64 -d)"
[[ -n "${MINIO_ACCESS_KEY}" && -n "${MINIO_SECRET_KEY}" ]] || die "missing accessKey/secretKey in secret ${MINIO_CREDS_SECRET}"
wipe_minio_bucket "${MINIO_BUCKET}" "${MINIO_ACCESS_KEY}" "${MINIO_SECRET_KEY}"
if [[ -n "${META_BUCKET}" && "${META_BUCKET}" != "${MINIO_BUCKET}" ]]; then
  wipe_minio_bucket "${META_BUCKET}" "${MINIO_ACCESS_KEY}" "${MINIO_SECRET_KEY}"
fi

if (( SKIP_GIT_SERVER == 0 )); then
  log "5. Resetting git-server repos: ${GIT_REPOS[*]}"
  reset_git_server_repos
else
  log "5. Skipping git-server reset (--skip-git-server)"
fi

log "6. Scaling jj-server (${JJ_SERVER_REPLICAS}) and jj-meta (${JJ_META_REPLICAS:-0}) back up"
kctl scale deployment jj-server --replicas="${JJ_SERVER_REPLICAS}" >&2
if (( HAS_META == 1 )); then
  kctl scale deployment jj-meta --replicas="${JJ_META_REPLICAS}" >&2
fi
kctl rollout status deployment/jj-server --timeout=300s >&2
if (( HAS_META == 1 )); then
  kctl rollout status deployment/jj-meta --timeout=300s >&2
fi
if (( HAS_OPERATOR == 1 && OP_ORIG_REPLICAS > 0 )); then
  kctl scale deployment "${OPERATOR_DEPLOYMENT}" --replicas="${OP_ORIG_REPLICAS}" >&2
  kctl rollout status "deployment/${OPERATOR_DEPLOYMENT}" --timeout=180s >&2
fi

log "7. Verifying post-wipe invariants (DB < ${MAX_DB_MB} MB, cc_objects == 0, MinIO == 0)"
DB_SIZE_BYTES="$(kctl exec "${PG_PRIMARY}" -c postgres -- psql -At -U postgres -d "${PG_DB}" -c "SELECT pg_database_size('${PG_DB}');" | tr -d '[:space:]')"
CC_OBJECTS_ROWS="$(kctl exec "${PG_PRIMARY}" -c postgres -- psql -At -U postgres -d "${PG_DB}" -c "SELECT count(*) FROM cc_objects;" | tr -d '[:space:]')"
CC_REPOS_ROWS="$(kctl exec "${PG_PRIMARY}" -c postgres -- psql -At -U postgres -d "${PG_DB}" -c "SELECT count(*) FROM cc_repos;" | tr -d '[:space:]')"
CC_OP_HEADS_ROWS="$(kctl exec "${PG_PRIMARY}" -c postgres -- psql -At -U postgres -d "${PG_DB}" -c "SELECT count(*) FROM cc_op_heads;" | tr -d '[:space:]')"
MINIO_OBJECTS="$(count_minio_objects "${MINIO_BUCKET}" "${MINIO_ACCESS_KEY}" "${MINIO_SECRET_KEY}")"
if [[ -n "${META_BUCKET}" && "${META_BUCKET}" != "${MINIO_BUCKET}" ]]; then
  META_MINIO_OBJECTS="$(count_minio_objects "${META_BUCKET}" "${MINIO_ACCESS_KEY}" "${MINIO_SECRET_KEY}")"
else
  META_MINIO_OBJECTS="0"
fi
READY_REPLICAS="$(kctl get deployment jj-server -o jsonpath='{.status.readyReplicas}' | tr -d '[:space:]')"

MAX_DB_BYTES=$(( MAX_DB_MB * 1024 * 1024 ))
(( DB_SIZE_BYTES < MAX_DB_BYTES )) || die "DB size ${DB_SIZE_BYTES} bytes >= ${MAX_DB_BYTES} bytes (${MAX_DB_MB} MB)"
[[ "${CC_OBJECTS_ROWS}" == "0" ]] || die "cc_objects has ${CC_OBJECTS_ROWS} rows (expected 0)"
[[ "${CC_REPOS_ROWS}" == "0" ]] || die "cc_repos has ${CC_REPOS_ROWS} rows (expected 0)"
[[ "${CC_OP_HEADS_ROWS}" == "0" ]] || die "cc_op_heads has ${CC_OP_HEADS_ROWS} rows (expected 0)"
[[ "${MINIO_OBJECTS}" == "0" ]] || die "MinIO bucket ${MINIO_BUCKET} has ${MINIO_OBJECTS} objects (expected 0)"
[[ "${META_MINIO_OBJECTS}" == "0" ]] || die "MinIO bucket ${META_BUCKET} has ${META_MINIO_OBJECTS} objects (expected 0)"
(( READY_REPLICAS >= JJ_SERVER_REPLICAS )) || die "jj-server readyReplicas=${READY_REPLICAS} < expected ${JJ_SERVER_REPLICAS}"

DB_SIZE_MB="$(python3 -c "print(round(${DB_SIZE_BYTES} / (1024 * 1024), 2))")"
REPOS_JSON="$(python3 - "${GIT_REPOS[@]}" <<'PY'
import json, sys
print(json.dumps(sys.argv[1:]))
PY
)"

printf '{"ok":true,"system_ns":"%s","pg_primary":"%s","pg_db":"%s","db_size_bytes":%s,"db_size_mb":%s,"max_db_mb":%d,"cc_objects_rows":%s,"cc_repos_rows":%s,"cc_op_heads_rows":%s,"minio_pod":"%s","minio_bucket":"%s","minio_objects":%s,"git_server_reset":%s,"git_server_seeded":%s,"git_seed_ref":"%s","git_seed_oid":"%s","git_server_repos":%s,"jj_server_ready_replicas":%s}\n' \
  "${SYSTEM_NS}" "${PG_PRIMARY}" "${PG_DB}" "${DB_SIZE_BYTES}" "${DB_SIZE_MB}" "${MAX_DB_MB}" \
  "${CC_OBJECTS_ROWS}" "${CC_REPOS_ROWS}" "${CC_OP_HEADS_ROWS}" "${MINIO_POD}" "${MINIO_BUCKET}" \
  "${MINIO_OBJECTS}" "$( (( SKIP_GIT_SERVER == 0 )) && printf 'true' || printf 'false' )" \
  "${GIT_SEEDED}" "${SEED_GIT_REF}" "${SEED_GIT_OID}" "${REPOS_JSON}" "${READY_REPLICAS}"
