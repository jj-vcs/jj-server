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

# Parameterized container image builder for JJ Server core and optional services.
#
# Builds local Docker images (or pushes with --push) using the exact Dockerfile,
# build context, and staging workflow required by each service. Never writes
# temporary build contexts or artifacts inside the repository tree.
set -euo pipefail

export PATH="${HOME}/.cargo/bin:${HOME}/.local/bin:${PATH}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

REGISTRY="${IMAGE_REGISTRY:-localhost/jj-server}"
TAG="${IMAGE_TAG:-dev}"
PLATFORM="${DOCKER_PLATFORM:-linux/amd64}"
ONLY_RAW=""
INCLUDE_OPTIONAL=0
PUSH_IMAGES=0
DRY_RUN=0
LIST_ONLY=0
BUILD_MUSL=0
MUSL_BIN_DIR="${JJ_SERVER_BIN_DIR:-}"
USE_BUILDX=0

CORE_IMAGES=(
  jj-server
  jj-cache
  jj-meta
  jj-server-operator
  seed-source
  bazel-build
  bazel-build-runner
  bazel-build-admin
  git-server
  git-sync
  jj-server-builder
  # Demo and benchmark harness images (demo-harness/)
  demo-agent-jj
  demo-agent-jj-lite
  demo-subagent-broker
)

OPTIONAL_IMAGES=(
  max-parallel-bench
)

ALL_IMAGES=("${CORE_IMAGES[@]}" "${OPTIONAL_IMAGES[@]}")

usage() {
  cat <<'EOF'
Usage: build_all_images.sh [options]

Build (and optionally push) all project-owned JJ Server container images with
Docker or Buildx.

This project does not publish prebuilt container images. Point --registry at
any OCI registry you control (Docker Hub, GHCR, GCP Artifact Registry, AWS ECR,
Harbor) when using --push, or use the default localhost/jj-server for local
kind clusters without --push.

Third-party images (ghcr.io/buildbarn/*, PostgreSQL, Agent Substrate, etc.) are
pulled directly from public upstream registries and do not need to be built.
For a deterministic bazel-build-runner digest pinned in RBE worker configs, use
build/bazel-build-rbe/runner/build_and_push_runner.sh.

Options:
  --registry <prefix>   Image registry prefix (default: $IMAGE_REGISTRY or localhost/jj-server)
  --tag <tag>           Image tag (default: $IMAGE_TAG or dev)
  --only <csv>          Comma-separated image names to build (e.g. jj-server,jj-meta)
  --include-optional    Include optional/test images when --only is not set
  --platform <plat>     Target platform (default: linux/amd64)
  --build-musl          Run ./client/build_musl.sh (builds jj, jj-lite, jj-sync, jj-vfs) before staged musl builds
  --musl-bin-dir <dir>  Directory holding prebuilt static musl binaries (jj, jj-lite, jj-sync, jj-vfs)
  --buildx              Force docker buildx build (auto-used with --push if available)
  --push                Push built images to your target registry (fails fast on localhost/ or my-gcp-project)
  --dry-run             Print exact staging and build commands without executing them
  --list                List all supported image targets, Dockerfiles, and contexts
  -h, --help            Show this help message
EOF
}

log() {
  printf '[build-images %s] %s\n' "$(date -u +%H:%M:%SZ)" "$*" >&2
}

die() {
  printf '[build-images ERROR] %s\n' "$*" >&2
  exit 1
}

image_meta() {
  # Returns: tier|mode|dockerfile|context|notes
  case "$1" in
    jj-server)
      printf 'core|direct|jj-server/Dockerfile|.|Rust gRPC server (copies proto/ and jj-server/)\n'
      ;;
    jj-cache)
      printf 'core|direct|jj-cache/Dockerfile|.|Rust node cache DaemonSet (copies proto/, jj-server/, jj-cache/)\n'
      ;;
    jj-meta)
      printf 'core|direct|jj-meta/Dockerfile|.|Static musl Rust provenance server on gcr.io/distroless/static-debian12:nonroot (copies proto/ and jj-meta/)\n'
      ;;
    jj-server-operator)
      printf 'core|direct|operator/deploy/Dockerfile|.|Static musl Rust operator (manager + jjserver-seed) on gcr.io/distroless/static-debian12:nonroot (copies proto/ and operator/)\n'
      ;;
    seed-source)
      printf 'core|direct|operator/seed-source/Dockerfile|operator/seed-source|Distroless seed archive image (/seed/demo-workload.tar.gz) for JjRepository\n'
      ;;
    bazel-build)
      printf 'core|direct|build/bazel-build/image/Dockerfile|.|Go Bazel RBE build coordinator (copies proto/, build/buildd/, build/bazel-build/)\n'
      ;;
    bazel-build-runner)
      printf 'core|direct|build/bazel-build-rbe/runner/Dockerfile|build/bazel-build-rbe/runner|Hermetic RBE action runner base (use build_and_push_runner.sh for pinned crane digest)\n'
      ;;
    bazel-build-admin)
      printf 'core|direct|build/bazel-build-rbe/scheduler/bazel-build-admin/Dockerfile|build/bazel-build-rbe/scheduler/bazel-build-admin|Go RBE scheduler fleet-check and drain CLI\n'
      ;;
    git-server)
      printf 'core|direct|deploy/git-server/Dockerfile|deploy/git-server|Go smart-HTTP Git bridge server\n'
      ;;
    git-sync)
      printf 'core|direct|tools/git-sync/Dockerfile|tools/git-sync|Go Git-to-JJ-Server synchronization CLI\n'
      ;;
    jj-server-builder)
      printf 'core|staged-builder|build/buildd/image/Dockerfile|<staged>|Bazel 9 builder staged by build/buildd/image/build_image.sh (requires musl jj-lite + jj-sync)\n'
      ;;
    demo-agent-jj)
      printf 'core|staged-agent-jj|demo-harness/Dockerfile|<staged>|Demo/benchmark harness default agent image (jj + jj-lite + jj-vfs + jj-sync + demo-agentd) via demo-harness/stage_and_build.sh\n'
      ;;
    demo-agent-jj-lite)
      printf 'core|staged-agent-lite|demo-harness/Dockerfile|<staged>|Demo/benchmark harness lightweight FUSE agent image (jj-lite + jj-vfs + jj-sync + demo-agentd) via demo-harness/stage_and_build.sh\n'
      ;;
    demo-subagent-broker)
      printf 'core|direct|demo-harness/demo-subagent-broker/Dockerfile|demo-harness/demo-subagent-broker|Optional demo/benchmark harness subagent broker for Agent Substrate\n'
      ;;
    max-parallel-bench)
      printf 'optional|direct|demo-harness/max_parallel_bench/Dockerfile|.|Parallel benchmark harness (copies proto/, demo-harness/max_parallel_bench/, tools/git-sync/)\n'
      ;;
    *)
      return 1
      ;;
  esac
}

print_list() {
  printf '%-26s %-9s %-56s %-24s %s\n' "IMAGE" "TIER" "DOCKERFILE" "CONTEXT" "NOTES"
  printf '%-26s %-9s %-56s %-24s %s\n' "-----" "----" "----------" "-------" "-----"
  local img meta tier mode df ctx notes
  for img in "${ALL_IMAGES[@]}"; do
    meta="$(image_meta "${img}")"
    IFS='|' read -r tier mode df ctx notes <<<"${meta}"
    printf '%-26s %-9s %-56s %-24s %s\n' "${img}" "${tier}" "${df}" "${ctx}" "${notes}"
  done
}

is_known_image() {
  image_meta "$1" >/dev/null 2>&1
}

safe_scratch_root() {
  local base="${TMPDIR:-/tmp}"
  if [[ "${base}" == "${REPO_ROOT}" || "${base}" == "${REPO_ROOT}/"* ]]; then
    base="/tmp"
  fi
  printf '%s\n' "${base}"
}

run_cmd() {
  if (( DRY_RUN == 1 )); then
    printf '[dry-run]'
    printf ' %q' "$@"
    printf '\n'
  else
    "$@"
  fi
}

docker_build_and_maybe_push() {
  local dockerfile="$1"
  local context_dir="$2"
  local image_ref="$3"
  shift 3

  local build_args=()
  while [[ "$#" -gt 0 ]]; do
    build_args+=("$1")
    shift
  done

  if (( USE_BUILDX == 1 )); then
    local cmd=(docker buildx build --platform "${PLATFORM}" -f "${dockerfile}" -t "${image_ref}")
    if (( ${#build_args[@]} > 0 )); then
      cmd+=("${build_args[@]}")
    fi
    if (( PUSH_IMAGES == 1 )); then
      cmd+=(--push)
    else
      cmd+=(--load)
    fi
    cmd+=("${context_dir}")
    run_cmd "${cmd[@]}"
  else
    local cmd=(docker build --platform "${PLATFORM}" -f "${dockerfile}" -t "${image_ref}")
    if (( ${#build_args[@]} > 0 )); then
      cmd+=("${build_args[@]}")
    fi
    cmd+=("${context_dir}")
    run_cmd "${cmd[@]}"
    if (( PUSH_IMAGES == 1 )); then
      run_cmd docker push "${image_ref}"
    fi
  fi
}

MUSL_BUILT=0
ensure_musl_binaries() {
  local req=("$@")
  if (( ${#req[@]} == 0 )); then
    die "ensure_musl_binaries requires at least one binary name"
  fi

  local bin_name

  if (( DRY_RUN == 1 )); then
    if (( BUILD_MUSL == 1 && MUSL_BUILT == 0 )); then
      MUSL_BUILT=1
      run_cmd "${REPO_ROOT}/client/build_musl.sh"
    fi
    return 0
  fi

  local out_dir="${MUSL_BIN_DIR:-$(safe_scratch_root)/jj-server-work/m3/bin}"
  local missing=()
  for bin_name in "${req[@]}"; do
    if [[ ! -x "${out_dir}/${bin_name}" ]]; then
      missing+=("${bin_name}")
    fi
  done

  if (( ${#missing[@]} > 0 )); then
    if (( BUILD_MUSL == 1 && MUSL_BUILT == 0 )); then
      MUSL_BUILT=1
      log "Building static x86_64-unknown-linux-musl client binaries into ${out_dir}..."
      OUT_DIR="${out_dir}" \
      CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$(safe_scratch_root)/jj-server-ci-musl-target}" \
        "${REPO_ROOT}/client/build_musl.sh"
      missing=()
      for bin_name in "${req[@]}"; do
        if [[ ! -x "${out_dir}/${bin_name}" ]]; then
          missing+=("${bin_name}")
        fi
      done
    fi
    if (( ${#missing[@]} > 0 )); then
      die "missing static musl binaries in ${out_dir} (${missing[*]}); run ./client/build_musl.sh (or pass --build-musl / --musl-bin-dir)"
    fi
  fi
  MUSL_BIN_DIR="${out_dir}"
}

build_one_image() {
  local name="$1"
  local meta tier mode df ctx notes
  meta="$(image_meta "${name}")"
  IFS='|' read -r tier mode df ctx notes <<<"${meta}"

  local image_ref="${REGISTRY%/}/${name}:${TAG}"
  log "=== ${name} -> ${image_ref} (${mode}) ==="

  case "${mode}" in
    direct)
      local abs_df="${REPO_ROOT}/${df}"
      local abs_ctx="${REPO_ROOT}"
      if [[ "${ctx}" != "." ]]; then
        abs_ctx="${REPO_ROOT}/${ctx}"
      fi
      [[ -f "${abs_df}" ]] || die "missing Dockerfile: ${abs_df}"
      docker_build_and_maybe_push "${abs_df}" "${abs_ctx}" "${image_ref}"
      ;;

    staged-builder)
      ensure_musl_binaries jj-lite jj-sync
      local bin_dir="${MUSL_BIN_DIR:-$(safe_scratch_root)/jj-server-work/m3/bin}"
      local stage_dir
      if (( DRY_RUN == 1 )); then
        stage_dir="$(safe_scratch_root)/jj-server-builder-stage"
        printf '[dry-run] JJ_CLI_BIN=%q JJ_SERVER_SYNC_BIN=%q %q --stage-only --stage-dir %q\n' \
          "${bin_dir}/jj-lite" "${bin_dir}/jj-sync" \
          "${REPO_ROOT}/build/buildd/image/build_image.sh" "${stage_dir}"
      else
        stage_dir="$(mktemp -d "$(safe_scratch_root)/jj-server-builder-stage.XXXXXX")"
        TEMP_DIRS+=("${stage_dir}")
        JJ_CLI_BIN="${bin_dir}/jj-lite" \
        JJ_SERVER_SYNC_BIN="${bin_dir}/jj-sync" \
          "${REPO_ROOT}/build/buildd/image/build_image.sh" --stage-only --stage-dir "${stage_dir}" >/dev/null
      fi
      docker_build_and_maybe_push "${stage_dir}/image/Dockerfile" "${stage_dir}" "${image_ref}"
      ;;

    staged-agent-lite|staged-agent-jj)
      local need_jj=0
      local flavor="jj"
      case "${mode}" in
        staged-agent-lite)
          flavor="jj-lite"
          ;;
        staged-agent-jj)
          flavor="jj"
          need_jj=1
          ;;
      esac

      local req_bins=(jj-lite jj-sync jj-vfs)
      if (( need_jj == 1 )); then
        req_bins+=(jj)
      fi
      ensure_musl_binaries "${req_bins[@]}"
      local bin_dir="${MUSL_BIN_DIR:-$(safe_scratch_root)/jj-server-work/m3/bin}"
      local stage_cmd=(
        "${REPO_ROOT}/demo-harness/stage_and_build.sh"
        --flavor "${flavor}"
        --image "${image_ref}"
        --jj-lite-bin "${bin_dir}/jj-lite"
        --sync-bin "${bin_dir}/jj-sync"
        --vfs-bin "${bin_dir}/jj-vfs"
      )
      if (( need_jj == 1 )); then
        stage_cmd+=(--jj-bin "${bin_dir}/jj")
      fi

      local stage_dir
      if (( DRY_RUN == 1 )); then
        stage_dir="$(safe_scratch_root)/demo-agent-stage-${name}"
        run_cmd "${stage_cmd[@]}" --stage-only "${stage_dir}"
      else
        stage_dir="$(mktemp -d "$(safe_scratch_root)/demo-agent-stage.XXXXXX")"
        TEMP_DIRS+=("${stage_dir}")
        "${stage_cmd[@]}" --stage-only "${stage_dir}"
      fi
      docker_build_and_maybe_push "${stage_dir}/Dockerfile" "${stage_dir}" "${image_ref}"
      ;;

    *)
      die "unsupported build mode '${mode}' for ${name}"
      ;;
  esac
}

while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --registry)
      [[ "$#" -ge 2 ]] || die "--registry requires a value"
      REGISTRY="$2"
      shift 2
      ;;
    --registry=*)
      REGISTRY="${1#*=}"
      shift
      ;;
    --tag)
      [[ "$#" -ge 2 ]] || die "--tag requires a value"
      TAG="$2"
      shift 2
      ;;
    --tag=*)
      TAG="${1#*=}"
      shift
      ;;
    --only)
      [[ "$#" -ge 2 ]] || die "--only requires a comma-separated list"
      ONLY_RAW="$2"
      shift 2
      ;;
    --only=*)
      ONLY_RAW="${1#*=}"
      shift
      ;;
    --include-optional)
      INCLUDE_OPTIONAL=1
      shift
      ;;
    --platform)
      [[ "$#" -ge 2 ]] || die "--platform requires a value"
      PLATFORM="$2"
      shift 2
      ;;
    --platform=*)
      PLATFORM="${1#*=}"
      shift
      ;;
    --build-musl)
      BUILD_MUSL=1
      shift
      ;;
    --musl-bin-dir)
      [[ "$#" -ge 2 ]] || die "--musl-bin-dir requires a value"
      MUSL_BIN_DIR="$2"
      shift 2
      ;;
    --musl-bin-dir=*)
      MUSL_BIN_DIR="${1#*=}"
      shift
      ;;
    --buildx)
      USE_BUILDX=1
      shift
      ;;
    --push)
      PUSH_IMAGES=1
      shift
      ;;
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    --list)
      LIST_ONLY=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      die "unknown argument: $1 (see --help)"
      ;;
  esac
done

if (( LIST_ONLY == 1 )); then
  print_list
  exit 0
fi

SELECTED=()
if [[ -n "${ONLY_RAW}" ]]; then
  IFS=',' read -r -a requested <<<"${ONLY_RAW}"
  for item in "${requested[@]}"; do
    item="${item//[[:space:]]/}"
    [[ -n "${item}" ]] || continue
    if ! is_known_image "${item}"; then
      die "unknown image target '${item}' (run --list to see valid targets)"
    fi
    SELECTED+=("${item}")
  done
  (( ${#SELECTED[@]} > 0 )) || die "--only did not specify any valid image names"
elif (( INCLUDE_OPTIONAL == 1 )); then
  SELECTED=("${ALL_IMAGES[@]}")
else
  SELECTED=("${CORE_IMAGES[@]}")
fi

if (( PUSH_IMAGES == 1 && DRY_RUN == 0 )); then
  reg_trimmed="${REGISTRY%/}"
  if [[ -z "${reg_trimmed}" || "${reg_trimmed}" == "localhost/jj-server" || "${reg_trimmed}" == localhost/* || "${reg_trimmed}" == *my-gcp-project* ]]; then
    die "refusing to --push to local or placeholder registry '${REGISTRY}'. This project does not publish prebuilt images; pass --registry <YOUR_REGISTRY> (e.g. docker.io/<user>, ghcr.io/<org>/jj-server, <region>-docker.pkg.dev/<project>/jj-server, <account>.dkr.ecr.<region>.amazonaws.com/jj-server, or harbor.example.com/jj-server) or set IMAGE_REGISTRY."
  fi
fi

if (( DRY_RUN == 0 )); then
  command -v docker >/dev/null 2>&1 || die "docker not found on PATH"
  docker info >/dev/null 2>&1 || die "docker daemon is not reachable"
  if (( USE_BUILDX == 0 && PUSH_IMAGES == 1 )) && docker buildx version >/dev/null 2>&1; then
    USE_BUILDX=1
  fi
fi

TEMP_DIRS=()
cleanup() {
  local d
  for d in "${TEMP_DIRS[@]:-}"; do
    if [[ -n "${d}" && -d "${d}" ]]; then
      rm -rf "${d}"
    fi
  done
}
trap cleanup EXIT

log "Registry=${REGISTRY} Tag=${TAG} Platform=${PLATFORM} Push=${PUSH_IMAGES} DryRun=${DRY_RUN} Targets=${#SELECTED[@]}"
for img in "${SELECTED[@]}"; do
  build_one_image "${img}"
done
log "Completed ${#SELECTED[@]} image target(s)."
