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

# Stage or build-and-push the jj-server-builder container image (Section 5.4).
#
# Modes:
#   --stage-only     Validate Go build, Dockerfile, bazel.bazelrc, and stage
#                    the complete Docker build context into STAGE_DIR offline.
#   build-and-push   Stage context, then build and push to Artifact Registry on
#                    an authorized host and print JJ_SERVER_BUILDER_IMAGE=@sha256:...
set -euo pipefail

export PATH="$HOME/.cargo/bin:$HOME/.local/bin:$PATH"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BUILDD_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_ROOT="$(cd "${BUILDD_DIR}/../.." && pwd)"
# shellcheck source=../../../tools/lib/load_env.sh
source "${REPO_ROOT}/tools/lib/load_env.sh"

AR_REPO="${AR_REPO_URI:-${AR_REPO}}"
IMAGE_NAME="${IMAGE_NAME:-jj-server-builder}"
IMAGE_TAG="${IMAGE_TAG:-latest}"
STAGE_DIR="${STAGE_DIR:-/tmp/jj-server-builder-stage}"
SPEC_STATE_DIR="${SPEC_STATE_DIR:-${WORK_ROOT}/state}"
M3_RESULT_JSON="${M3_RESULT_JSON:-${SPEC_STATE_DIR}/m3_result.json}"
M3_BIN_DIR="${M3_BIN_DIR:-${JJ_SERVER_BIN_DIR:-${WORK_ROOT}/m3/bin}}"
M3_CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-${WORK_ROOT}/m3/cargo-target}"
PINNED_BAZEL_VERSION="9.3.3"
PINNED_BAZEL_SHA256="24f30faa845410547a4fdeaa8d083e2eb9e95438b996ca76a0102ff8ef171334"

log() {
  printf '[jj-server-builder %s] %s\n' "$(date -u +%H:%M:%SZ)" "$*" >&2
}

usage() {
  cat >&2 <<'EOF'
Usage: build_image.sh [--stage-only | build-and-push] [--stage-dir DIR]

Environment variables:
  STAGE_DIR          Directory for staged Docker context (default: /tmp/jj-server-builder-stage)
  JJ_CLI_BIN         Path to real M3 static x86_64-unknown-linux-musl jj binary (auto-discovered if unset)
  JJ_SYNC_BIN        Path to real M3 static x86_64-unknown-linux-musl jj-sync binary (auto-discovered if unset; JJ_SERVER_SYNC_BIN also supported)
  M3_RESULT_JSON     Path to state/m3_result.json for automatic M3 binary discovery
  PROJECT_ID         GCP project for Artifact Registry (default: my-gcp-project)
  REGION             Artifact Registry region (default: us-central1)
  AR_REPO            Full Artifact Registry repository prefix
  IMAGE_TAG          Mutable tag pushed before resolving @sha256 digest (default: latest)
  IMAGE_ENV_OUT      Optional file to write JJ_SERVER_BUILDER_IMAGE=<repo>@sha256:<hex>
EOF
}

resolve_jj_binary() {
  if [[ -n "${JJ_CLI_BIN:-}" ]]; then
    if [[ ! -f "${JJ_CLI_BIN}" || ! -x "${JJ_CLI_BIN}" ]]; then
      log "ERROR: JJ_CLI_BIN is set but is not an executable file: ${JJ_CLI_BIN}"
      exit 1
    fi
    JJ_RESOLVED_PATH="${JJ_CLI_BIN}"
    JJ_RESOLVED_SOURCE="env:JJ_CLI_BIN"
    return
  fi

  if [[ -f "${M3_RESULT_JSON}" ]]; then
    local from_m3=""
    from_m3="$(python3 - "${M3_RESULT_JSON}" <<'PY'
import json
import os
import sys

try:
    with open(sys.argv[1], "r", encoding="utf-8") as fh:
        data = json.load(fh)
except Exception:
    sys.exit(0)

candidates = [
    data.get("jj_lite_bin"),
    data.get("jj_cli_bin"),
    data.get("jj_bin"),
    data.get("jj_binary"),
    data.get("jj_musl_bin"),
    data.get("client_jj_bin"),
]
# M3 records its static musl binaries under "musl_binaries".
for nested_key in ("musl_binaries", "artifacts", "binaries", "outputs"):
    nested = data.get(nested_key)
    if isinstance(nested, dict):
        candidates.extend([nested.get("jj-lite"), nested.get("jj_lite"), nested.get("jj"), nested.get("jj_cli"), nested.get("jj_bin")])

for c in candidates:
    if isinstance(c, str) and c and os.path.isfile(c) and os.access(c, os.X_OK):
        print(c)
        break
PY
)"
    if [[ -n "${from_m3}" ]]; then
      JJ_RESOLVED_PATH="${from_m3}"
      JJ_RESOLVED_SOURCE="m3_result:${M3_RESULT_JSON}"
      return
    fi
  fi

  local cand
  for cand in \
    "${M3_BIN_DIR}/jj-lite" \
    "${M3_CARGO_TARGET_DIR}/x86_64-unknown-linux-musl/release/jj-lite" \
    "${REPO_ROOT}/client/target/x86_64-unknown-linux-musl/release/jj-lite" \
    "${M3_BIN_DIR}/jj" \
    "${M3_CARGO_TARGET_DIR}/x86_64-unknown-linux-musl/release/jj" \
    "${REPO_ROOT}/client/target/x86_64-unknown-linux-musl/release/jj"; do
    if [[ -f "${cand}" && -x "${cand}" ]]; then
      JJ_RESOLVED_PATH="${cand}"
      JJ_RESOLVED_SOURCE="musl:${cand}"
      return
    fi
  done

  log "ERROR: real M3 static jj binary not found (set JJ_CLI_BIN, populate ${M3_RESULT_JSON}, or stage ${M3_BIN_DIR}/jj)"
  exit 1
}

resolve_sync_binary() {
  local explicit_sync_bin="${JJ_SYNC_BIN:-${JJ_SERVER_SYNC_BIN:-}}"
  local explicit_sync_env="JJ_SYNC_BIN"
  if [[ -z "${JJ_SYNC_BIN:-}" && -n "${JJ_SERVER_SYNC_BIN:-}" ]]; then
    explicit_sync_env="JJ_SERVER_SYNC_BIN"
  fi
  if [[ -n "${explicit_sync_bin}" ]]; then
    if [[ ! -f "${explicit_sync_bin}" || ! -x "${explicit_sync_bin}" ]]; then
      log "ERROR: ${explicit_sync_env} is set but is not an executable file: ${explicit_sync_bin}"
      exit 1
    fi
    SYNC_RESOLVED_PATH="${explicit_sync_bin}"
    SYNC_RESOLVED_SOURCE="env:${explicit_sync_env}"
    return
  fi

  if [[ -f "${M3_RESULT_JSON}" ]]; then
    local from_m3=""
    from_m3="$(python3 - "${M3_RESULT_JSON}" <<'PY'
import json
import os
import sys

try:
    with open(sys.argv[1], "r", encoding="utf-8") as fh:
        data = json.load(fh)
except Exception:
    sys.exit(0)

candidates = [
    data.get("jj_sync_bin"),
    data.get("jj_server_sync_bin"),
    data.get("sync_bin"),
    data.get("sync_binary"),
]
for nested_key in ("musl_binaries", "artifacts", "binaries", "outputs"):
    nested = data.get(nested_key)
    if isinstance(nested, dict):
        candidates.extend([
            nested.get("jj-sync"),
            nested.get("jj_sync"),
            nested.get("jj-server-sync"),
            nested.get("jj_server_sync"),
            nested.get("sync"),
        ])

for c in candidates:
    if isinstance(c, str) and c and os.path.isfile(c) and os.access(c, os.X_OK):
        print(c)
        break
PY
)"
    if [[ -n "${from_m3}" ]]; then
      SYNC_RESOLVED_PATH="${from_m3}"
      SYNC_RESOLVED_SOURCE="m3_result:${M3_RESULT_JSON}"
      return
    fi
  fi

  local cand
  for cand in \
    "$(dirname "${JJ_RESOLVED_PATH}")/jj-sync" \
    "${M3_BIN_DIR}/jj-sync" \
    "${M3_CARGO_TARGET_DIR}/x86_64-unknown-linux-musl/release/jj-sync" \
    "${REPO_ROOT}/client/target/x86_64-unknown-linux-musl/release/jj-sync"; do
    if [[ -f "${cand}" && -x "${cand}" ]]; then
      SYNC_RESOLVED_PATH="${cand}"
      SYNC_RESOLVED_SOURCE="musl:${cand}"
      return
    fi
  done

  log "ERROR: real M3 static jj-sync binary not found (set JJ_SYNC_BIN, populate ${M3_RESULT_JSON}, or stage ${M3_BIN_DIR}/jj-sync)"
  exit 1
}

validate_static_files() {
  local bazelrc="${STAGE_DIR}/image/bazel.bazelrc"
  local dockerfile="${STAGE_DIR}/image/Dockerfile"

  grep -Fqx 'startup --max_idle_secs=0' "${bazelrc}" || {
    log "ERROR: ${bazelrc} missing 'startup --max_idle_secs=0'"
    exit 1
  }
  grep -Fqx 'startup --host_jvm_args=-Xmx2g' "${bazelrc}" || {
    log "ERROR: ${bazelrc} missing 'startup --host_jvm_args=-Xmx2g'"
    exit 1
  }

  grep -Fq "${PINNED_BAZEL_VERSION}" "${dockerfile}" || {
    log "ERROR: ${dockerfile} missing Bazel version ${PINNED_BAZEL_VERSION}"
    exit 1
  }
  grep -Fq "${PINNED_BAZEL_SHA256}" "${dockerfile}" || {
    log "ERROR: ${dockerfile} missing pinned Bazel SHA-256 ${PINNED_BAZEL_SHA256}"
    exit 1
  }
  grep -Fq '/etc/bazel.bazelrc' "${dockerfile}" || {
    log "ERROR: ${dockerfile} does not install /etc/bazel.bazelrc"
    exit 1
  }
  grep -Fq '/usr/local/bin/bazel-buildd' "${dockerfile}" || {
    log "ERROR: ${dockerfile} does not install /usr/local/bin/bazel-buildd"
    exit 1
  }
  grep -Fq '/usr/local/bin/jj-server-rbe-cred-helper' "${dockerfile}" || {
    log "ERROR: ${dockerfile} does not install /usr/local/bin/jj-server-rbe-cred-helper"
    exit 1
  }
  grep -Fq '/usr/local/bin/jj' "${dockerfile}" || {
    log "ERROR: ${dockerfile} does not install /usr/local/bin/jj"
    exit 1
  }
  grep -Fq '/usr/local/bin/jj-sync' "${dockerfile}" || {
    log "ERROR: ${dockerfile} does not install /usr/local/bin/jj-sync"
    exit 1
  }
  if grep -Fq 'jj-stub' "${dockerfile}"; then
    log "ERROR: ${dockerfile} must not reference jj-stub"
    exit 1
  fi
  grep -Fq 'EXPOSE 8080' "${dockerfile}" || {
    log "ERROR: ${dockerfile} missing EXPOSE 8080"
    exit 1
  }
}

stage_context() {
  local abs_stage
  mkdir -p "${STAGE_DIR}"
  abs_stage="$(cd "${STAGE_DIR}" && pwd)"

  if [[ "${abs_stage}" == "/" || "${abs_stage}" == "${BUILDD_DIR}" || "${abs_stage}" == "${REPO_ROOT}"* ]]; then
    log "ERROR: refusing unsafe STAGE_DIR='${abs_stage}' (must be outside the repository)"
    exit 1
  fi

  STAGE_DIR="${abs_stage}"
  rm -rf "${STAGE_DIR}/cmd" "${STAGE_DIR}/pkg" "${STAGE_DIR}/image" "${STAGE_DIR}/bin" "${STAGE_DIR}/out" \
    "${STAGE_DIR}/go.mod" "${STAGE_DIR}/go.sum" "${STAGE_DIR}/Dockerfile" "${STAGE_DIR}/manifest.json"

  mkdir -p "${STAGE_DIR}/bin" "${STAGE_DIR}/image" "${STAGE_DIR}/out"

  cp "${BUILDD_DIR}/go.mod" "${STAGE_DIR}/go.mod"
  if [[ -f "${BUILDD_DIR}/go.sum" ]]; then
    cp "${BUILDD_DIR}/go.sum" "${STAGE_DIR}/go.sum"
  fi
  cp -R "${BUILDD_DIR}/cmd" "${STAGE_DIR}/cmd"
  cp -R "${BUILDD_DIR}/pkg" "${STAGE_DIR}/pkg"
  cp "${SCRIPT_DIR}/bazel.bazelrc" "${STAGE_DIR}/image/bazel.bazelrc"
  python3 - "${REPO_ROOT}" "${STAGE_DIR}/image/bcr_urls.txt" << 'PY'
import json, os, sys
repo_root, out_path = sys.argv[1:]
urls = set()
for rel in ("demo/workload/bench_e7a/MODULE.bazel.lock", "demo/workload/MODULE.bazel.lock"):
    p = os.path.join(repo_root, rel)
    if os.path.isfile(p):
        for u in json.load(open(p, encoding="utf-8")).get("registryFileHashes", {}):
            if u.startswith("https://bcr.bazel.build/"):
                urls.add(u[len("https://bcr.bazel.build/"):])
with open(out_path, "w", encoding="utf-8") as fh:
    for u in sorted(urls):
        fh.write(u + "\n")
PY
  cp "${SCRIPT_DIR}/Dockerfile" "${STAGE_DIR}/image/Dockerfile"
  # Also place Dockerfile at the root of STAGE_DIR so both
  # `docker build -f image/Dockerfile .` and `gcloud builds submit "${STAGE_DIR}"` work.
  cp "${SCRIPT_DIR}/Dockerfile" "${STAGE_DIR}/Dockerfile"

  cat > "${STAGE_DIR}/.dockerignore" <<'EOF'
out/
manifest.json
image_digest.env
EOF

  resolve_jj_binary
  install -m 0755 "${JJ_RESOLVED_PATH}" "${STAGE_DIR}/bin/jj"
  log "Staged bin/jj from ${JJ_RESOLVED_SOURCE}"
  resolve_sync_binary
  install -m 0755 "${SYNC_RESOLVED_PATH}" "${STAGE_DIR}/bin/jj-sync"
  log "Staged bin/jj-sync from ${SYNC_RESOLVED_SOURCE}"

  validate_static_files

  log "Verifying static Go compilation of bazel-buildd and jj-server-rbe-cred-helper from staged context..."
  (
    cd "${STAGE_DIR}"
    CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
      go build -trimpath -ldflags="-s -w" -o "${STAGE_DIR}/out/bazel-buildd" ./cmd/bazel-buildd
    CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
      go build -trimpath -ldflags="-s -w" -o "${STAGE_DIR}/out/jj-server-rbe-cred-helper" ./cmd/jj-server-rbe-cred-helper
  )

  local buildd_sha256 jj_sha256 sync_sha256 dockerfile_sha256 bazelrc_sha256
  buildd_sha256="$(sha256sum "${STAGE_DIR}/out/bazel-buildd" | awk '{print $1}')"
  jj_sha256="$(sha256sum "${STAGE_DIR}/bin/jj" | awk '{print $1}')"
  sync_sha256="$(sha256sum "${STAGE_DIR}/bin/jj-sync" | awk '{print $1}')"
  dockerfile_sha256="$(sha256sum "${STAGE_DIR}/image/Dockerfile" | awk '{print $1}')"
  bazelrc_sha256="$(sha256sum "${STAGE_DIR}/image/bazel.bazelrc" | awk '{print $1}')"

  python3 - "${STAGE_DIR}" \
    "${AR_REPO}/${IMAGE_NAME}" \
    "${PINNED_BAZEL_VERSION}" \
    "${PINNED_BAZEL_SHA256}" \
    "${JJ_RESOLVED_SOURCE}" \
    "${jj_sha256}" \
    "${SYNC_RESOLVED_SOURCE}" \
    "${sync_sha256}" \
    "${buildd_sha256}" \
    "${dockerfile_sha256}" \
    "${bazelrc_sha256}" <<'PY'
import json
import os
import sys

(
    stage_dir,
    image_repo,
    bazel_version,
    bazel_sha256,
    jj_source,
    jj_sha256,
    sync_source,
    sync_sha256,
    buildd_sha256,
    dockerfile_sha256,
    bazelrc_sha256,
) = sys.argv[1:]

staged_files = []
for root, dirs, files in os.walk(stage_dir):
    dirs.sort()
    for f in sorted(files):
        rel = os.path.relpath(os.path.join(root, f), stage_dir)
        if rel == "manifest.json":
            continue
        staged_files.append(rel)

manifest = {
    "stage_dir": stage_dir,
    "image_repo": image_repo,
    "bazel_version": bazel_version,
    "bazel_sha256": bazel_sha256,
    "jj_source": jj_source,
    "jj_sha256": jj_sha256,
    "sync_source": sync_source,
    "sync_sha256": sync_sha256,
    "bazel_buildd_sha256": buildd_sha256,
    "dockerfile_sha256": dockerfile_sha256,
    "bazelrc_sha256": bazelrc_sha256,
    "staged_files": staged_files,
}

manifest_path = os.path.join(stage_dir, "manifest.json")
with open(manifest_path, "w", encoding="utf-8") as fh:
    json.dump(manifest, fh, indent=2)
    fh.write("\n")
PY
}

build_and_push() {
  jj_server_require_live_env
  stage_context

  local tag="${AR_REPO}/${IMAGE_NAME}:${IMAGE_TAG}"
  if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
    log "Configuring Docker auth for ${REGION}-docker.pkg.dev and building ${tag}..."
    gcloud auth configure-docker "${REGION}-docker.pkg.dev" --quiet
    docker build -f "${STAGE_DIR}/image/Dockerfile" -t "${tag}" "${STAGE_DIR}"
    docker push "${tag}"
  else
    log "Building ${tag} via in-cluster Kaniko + crane..."
    "${REPO_ROOT}/tests/lib/cluster_image_build.sh" "${STAGE_DIR}" "Dockerfile" "${tag}"
  fi

  local digest=""
  digest="$(gcloud artifacts docker images describe "${tag}" \
    --project="${PROJECT_ID}" \
    --format='value(image_summary.digest)')"
  if [[ -z "${digest}" || "${digest}" != sha256:* ]]; then
    log "ERROR: failed to resolve sha256 digest for ${tag} (got '${digest}')"
    exit 1
  fi

  local pinned_image="${AR_REPO}/${IMAGE_NAME}@${digest}"
  printf 'JJ_SERVER_BUILDER_IMAGE=%s\n' "${pinned_image}" > "${STAGE_DIR}/image_digest.env"
  if [[ -n "${IMAGE_ENV_OUT:-}" ]]; then
    mkdir -p "$(dirname "${IMAGE_ENV_OUT}")"
    printf 'JJ_SERVER_BUILDER_IMAGE=%s\n' "${pinned_image}" > "${IMAGE_ENV_OUT}"
  fi
  log "Published ${pinned_image}"
  printf 'JJ_SERVER_BUILDER_IMAGE=%s\n' "${pinned_image}"
}

main() {
  local mode=""
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --stage-only|stage-only)
        mode="stage-only"
        shift
        ;;
      --build-and-push|build-and-push)
        mode="build-and-push"
        shift
        ;;
      --stage-dir)
        [[ $# -ge 2 ]] || { usage; exit 1; }
        STAGE_DIR="$2"
        shift 2
        ;;
      --stage-dir=*)
        STAGE_DIR="${1#*=}"
        shift
        ;;
      -h|--help)
        usage
        exit 0
        ;;
      *)
        log "ERROR: unknown argument '$1'"
        usage
        exit 1
        ;;
    esac
  done

  if [[ -z "${mode}" ]]; then
    usage
    exit 1
  fi

  case "${mode}" in
    stage-only)
      stage_context
      cat "${STAGE_DIR}/manifest.json"
      ;;
    build-and-push)
      build_and_push
      ;;
  esac
}

main "$@"
