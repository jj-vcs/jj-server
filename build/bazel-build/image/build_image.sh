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

# Stage, or build and push, the bazel-build image (Section 5.4).
#
#   build_image.sh --stage-only      offline: go test, static build, stage context
#   build_image.sh build-and-push    authorized host only: docker or Cloud Build,
#                                    then print BAZEL_BUILD_IMAGE=<repo>@sha256:<hex>
set -euo pipefail
export PATH="$HOME/.cargo/bin:$HOME/.local/bin:$PATH"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BAZEL_BUILD_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_ROOT="$(cd "${BAZEL_BUILD_DIR}/../.." && pwd)"
# shellcheck source=../../../tools/lib/load_env.sh
source "${REPO_ROOT}/tools/lib/load_env.sh"

IMAGE_TAG="${IMAGE_TAG:-v0.1.0}"
WORK_DIR="${WORK_DIR:-${WORK_ROOT}/m6}"
STAGE_DIR="${STAGE_DIR:-${WORK_DIR}/bazel-build-stage}"
export GOCACHE="${GOCACHE:-${WORK_DIR}/go-cache}"

log() { printf '[bazel-build-image %s] %s\n' "$(date -u +%H:%M:%SZ)" "$*" >&2; }

stage() {
  if [[ "${STAGE_DIR}" == "/" || "${STAGE_DIR}" == "${REPO_ROOT}"* ]]; then
    log "ERROR: STAGE_DIR must be outside the repository (${STAGE_DIR})"
    exit 1
  fi
  log "go vet + go test -race in ${BAZEL_BUILD_DIR}"
  (cd "${BAZEL_BUILD_DIR}" && go vet ./... && go test -race -count=1 ./...)
  rm -rf "${STAGE_DIR}"
  mkdir -p "${STAGE_DIR}/build" "${STAGE_DIR}/bin"
  cp -a "${REPO_ROOT}/proto" "${STAGE_DIR}/proto"
  cp -a "${REPO_ROOT}/build/buildd" "${STAGE_DIR}/build/buildd"
  cp -a "${REPO_ROOT}/build/bazel-build" "${STAGE_DIR}/build/bazel-build"
  cp "${SCRIPT_DIR}/Dockerfile" "${STAGE_DIR}/Dockerfile"
  (cd "${BAZEL_BUILD_DIR}" && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o "${STAGE_DIR}/bin/bazel-build" ./cmd/bazel-build)
  if ldd "${STAGE_DIR}/bin/bazel-build" >/dev/null 2>&1; then
    log "ERROR: bazel-build is dynamically linked"; exit 1
  fi
  local sha
  sha="$(sha256sum "${STAGE_DIR}/bin/bazel-build" | cut -d' ' -f1)"
  printf '{"stage_dir":"%s","bazel_build_static_sha256":"%s","image_repo":"%s/bazel-build"}\n' "${STAGE_DIR}" "${sha}" "${AR_REPO}" | tee "${STAGE_DIR}/manifest.json"
}

build_and_push() {
  jj_server_require_live_env
  stage
  local tag="${AR_REPO}/bazel-build:${IMAGE_TAG}"
  if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
    gcloud auth configure-docker "${REGION}-docker.pkg.dev" --quiet
    docker build -f "${STAGE_DIR}/Dockerfile" -t "${tag}" "${STAGE_DIR}"
    docker push "${tag}"
  else
    "${REPO_ROOT}/tests/lib/cluster_image_build.sh" "${STAGE_DIR}" "Dockerfile" "${tag}"
  fi
  local digest
  digest="$(gcloud artifacts docker images describe "${tag}" --project="${PROJECT_ID}" --format='value(image_summary.digest)')"
  [[ "${digest}" == sha256:* ]] || { log "ERROR: no digest for ${tag}"; exit 1; }
  printf 'BAZEL_BUILD_IMAGE=%s/bazel-build@%s\n' "${AR_REPO}" "${digest}" | tee "${STAGE_DIR}/image_digest.env"
}

case "${1:-}" in
  --stage-only|stage-only) stage ;;
  --build-and-push|build-and-push) build_and_push ;;
  *) echo "usage: $0 --stage-only | build-and-push" >&2; exit 1 ;;
esac
