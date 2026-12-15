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

# Demo harness image staging helper (demo and benchmark test harness; not core jj-server).
# Stages static x86_64-unknown-linux-musl `jj-lite` and `jj-sync` binaries,
# static `demo-subagent-mcp`, `demo-meta`, `demo-agentd` (plus `jj` client and `jj-vfs`) into an
# isolated build context and builds the `demo-agent-jj` / `demo-agent-jj-lite` /
# `demo-agent-linux` container image. Never writes build artifacts into the repository
# workspace; supports `--stage-only <dir>`.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
if [[ -f "${REPO_ROOT}/tools/lib/load_env.sh" ]]; then
  # shellcheck source=../tools/lib/load_env.sh
  source "${REPO_ROOT}/tools/lib/load_env.sh"
fi

IMAGE_REGISTRY="${IMAGE_REGISTRY:-${AR_REPO:-${GCP_REGION:-us-central1}-docker.pkg.dev/${GCP_PROJECT_ID:-my-gcp-project}/jj-server}}"
IMAGE_TAG="${IMAGE_TAG:-${IMAGE_REGISTRY}/demo-agent-jj:v0.1.0}"
EXPLICIT_IMAGE_TAG=0
WORK_ROOT="${WORK_ROOT:-${TMPDIR:-/tmp}/jj-server-work}"
M3_RESULT_JSON="${M3_RESULT_JSON:-${WORK_ROOT}/state/m3_result.json}"
M3_WORK_DIR="${M3_WORK_DIR:-${WORK_ROOT}/m3}"
M3_WORKSPACE_CLIENT="${M3_WORKSPACE_CLIENT:-${REPO_ROOT}/client}"

JJ_LITE_BIN="${JJ_LITE_MUSL_BIN:-}"
JJ_CLIENT_BIN="${JJ_CLIENT_MUSL_BIN:-${JJ_MUSL_BIN:-}}"
SYNC_BIN="${JJ_SYNC_MUSL_BIN:-${JJ_SERVER_SYNC_MUSL_BIN:-}}"
VFS_BIN="${JJ_VFS_MUSL_BIN:-}"
DEMO_META_BIN="${DEMO_META_BIN:-}"
DEMO_AGENTD_BIN="${DEMO_AGENTD_BIN:-}"
DEMO_SUBAGENT_MCP_BIN="${DEMO_SUBAGENT_MCP_BIN:-}"
ENABLE_LINUX_KBUILD=0
CLIENT_FLAVOR="${JJ_SERVER_CLIENT_MODE:-jj}"
INCLUDE_JJ=0
STAGE_ONLY_DIR=""
DRY_RUN=0
PUSH_IMAGE=0
BUILD_CLIENT=0

usage() {
  cat <<'EOF'
Usage: stage_and_build.sh [options]

Options:
  --image <ref>                Target container image tag (default: $IMAGE_TAG)
  --flavor <jj|jj-lite>        Default image client flavor (default: jj; jj requires jj client)
  --jj-lite-bin <path>         Explicit static x86_64-unknown-linux-musl jj-lite binary
  --jj-bin <path>              Static x86_64-unknown-linux-musl jj client binary (required for --flavor jj)
  --jj-client-bin <path>       Alias for --jj-bin
  --include-jj                 Stage jj client (as jj-client) alongside jj-lite for runtime JJ_SERVER_CLIENT_MODE switching
  --sync-bin <path>            Explicit static x86_64-unknown-linux-musl jj-sync binary
  --vfs-bin <path>             Static x86_64-unknown-linux-musl jj-vfs binary (required for jj-lite and jj)
  --demo-meta-bin <path>           Explicit static demo-meta binary (built from Go source if omitted)
  --demo-agentd-bin <path>         Explicit static demo-agentd binary (built from Go source if omitted)
  --demo-subagent-mcp-bin <path>   Explicit static demo-subagent-mcp binary (built from Go source if omitted)
  --linux-kbuild               Build optional Linux kbuild + ripgrep image flavor (ENABLE_LINUX_KBUILD=1)
  --build-client               Compile Rust client with cargo --target x86_64-unknown-linux-musl if needed
  --stage-only <dir>           Populate <dir> build context and exit without running docker build
  --dry-run                    Stage context and print docker build command without executing it
  --push                       Push image after docker build (live cluster deployment only)
  -h, --help                   Show this help text
EOF
}

while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --image)
      IMAGE_TAG="$2"
      EXPLICIT_IMAGE_TAG=1
      shift 2
      ;;
    --flavor)
      CLIENT_FLAVOR="$2"
      shift 2
      ;;
    --jj-lite-bin)
      JJ_LITE_BIN="$2"
      shift 2
      ;;
    --jj-bin|--jj-client-bin)
      JJ_CLIENT_BIN="$2"
      INCLUDE_JJ=1
      shift 2
      ;;
    --include-jj)
      INCLUDE_JJ=1
      shift
      ;;
    --sync-bin)
      SYNC_BIN="$2"
      shift 2
      ;;
    --vfs-bin)
      VFS_BIN="$2"
      shift 2
      ;;
    --demo-meta-bin)
      DEMO_META_BIN="$2"
      shift 2
      ;;
    --demo-agentd-bin)
      DEMO_AGENTD_BIN="$2"
      shift 2
      ;;
    --demo-subagent-mcp-bin)
      DEMO_SUBAGENT_MCP_BIN="$2"
      shift 2
      ;;
    --linux-kbuild)
      ENABLE_LINUX_KBUILD=1
      shift
      ;;
    --build-client)
      BUILD_CLIENT=1
      shift
      ;;
    --stage-only)
      STAGE_ONLY_DIR="$2"
      shift 2
      ;;
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    --push)
      PUSH_IMAGE=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      printf 'stage_and_build.sh: unknown argument: %s\n' "$1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

resolve_from_m3_json() {
  local binary_name="$1"
  if [[ ! -f "${M3_RESULT_JSON}" ]]; then
    return 0
  fi
  python3 - "${M3_RESULT_JSON}" "${binary_name}" <<'PY'
import json
import os
import sys

path, name = sys.argv[1], sys.argv[2]
try:
    with open(path, "r", encoding="utf-8") as fh:
        doc = json.load(fh)
except (OSError, ValueError):
    raise SystemExit(0)

candidates = []
if isinstance(doc, dict):
    for key in (name, f"{name}_bin", f"{name.replace('-', '_')}_bin", "binaries", "artifacts"):
        val = doc.get(key)
        if isinstance(val, str):
            candidates.append(val)
        elif isinstance(val, dict):
            for subk in (name, name.replace("-", "_")):
                if isinstance(val.get(subk), str):
                    candidates.append(val[subk])
        elif isinstance(val, list):
            for item in val:
                if isinstance(item, str) and os.path.basename(item) == name:
                    candidates.append(item)

for cand in candidates:
    if cand and os.path.isfile(cand) and os.access(cand, os.X_OK):
        print(cand)
        break
PY
}

locate_client_binary() {
  local name="$1"
  local explicit="$2"
  if [[ -n "${explicit}" ]]; then
    if [[ ! -x "${explicit}" ]]; then
      printf 'stage_and_build.sh: explicit %s binary is missing or not executable: %s\n' "${name}" "${explicit}" >&2
      exit 1
    fi
    printf '%s\n' "${explicit}"
    return 0
  fi

  local from_json
  from_json="$(resolve_from_m3_json "${name}")"
  if [[ -n "${from_json}" ]]; then
    printf '%s\n' "${from_json}"
    return 0
  fi

  local cand
  for cand in \
    "${REPO_ROOT}/client/target/x86_64-unknown-linux-musl/release/${name}" \
    "${M3_WORK_DIR}/bin/${name}" \
    "${M3_WORK_DIR}/cargo-target/x86_64-unknown-linux-musl/release/${name}" \
    "${M3_WORKSPACE_CLIENT}/target/x86_64-unknown-linux-musl/release/${name}"; do
    if [[ -x "${cand}" ]]; then
      printf '%s\n' "${cand}"
      return 0
    fi
  done

  if (( BUILD_CLIENT == 1 )); then
    local manifest=""
    if [[ -f "${REPO_ROOT}/client/Cargo.toml" ]]; then
      manifest="${REPO_ROOT}/client/Cargo.toml"
    elif [[ -f "${M3_WORKSPACE_CLIENT}/Cargo.toml" ]]; then
      manifest="${M3_WORKSPACE_CLIENT}/Cargo.toml"
    fi
    if [[ -n "${manifest}" ]]; then
      local target_dir="${TMPDIR:-/tmp}/jj-server-m3-musl-target"
      cargo build --manifest-path "${manifest}" --release --target x86_64-unknown-linux-musl --target-dir "${target_dir}" >&2
      if [[ -x "${target_dir}/x86_64-unknown-linux-musl/release/${name}" ]]; then
        printf '%s\n' "${target_dir}/x86_64-unknown-linux-musl/release/${name}"
        return 0
      fi
    fi
  fi

  local flag_name="${name}"
  if [[ "${name}" == "jj-sync" ]]; then
    flag_name="sync"
  fi
  printf 'stage_and_build.sh: could not locate %s static musl binary (pass --%s-bin or --build-client after M3 finishes)\n' \
    "${name}" "${flag_name}" >&2
  exit 1
}

locate_optional_client_binary() {
  local name="$1"
  local explicit="$2"
  if [[ -n "${explicit}" ]]; then
    if [[ ! -x "${explicit}" ]]; then
      printf 'stage_and_build.sh: explicit %s binary is missing or not executable: %s\n' "${name}" "${explicit}" >&2
      exit 1
    fi
    printf '%s\n' "${explicit}"
    return 0
  fi

  local from_json
  from_json="$(resolve_from_m3_json "${name}")"
  if [[ -n "${from_json}" ]]; then
    printf '%s\n' "${from_json}"
    return 0
  fi

  local cand
  for cand in \
    "${REPO_ROOT}/${name}/target/x86_64-unknown-linux-musl/release/${name}" \
    "${REPO_ROOT}/client/${name}/target/x86_64-unknown-linux-musl/release/${name}" \
    "${REPO_ROOT}/client/target/x86_64-unknown-linux-musl/release/${name}" \
    "${M3_WORK_DIR}/bin/${name}" \
    "${M3_WORK_DIR}/cargo-target/x86_64-unknown-linux-musl/release/${name}" \
    "${M3_WORKSPACE_CLIENT}/target/x86_64-unknown-linux-musl/release/${name}"; do
    if [[ -x "${cand}" ]]; then
      printf '%s\n' "${cand}"
      return 0
    fi
  done
  return 0
}

case "${CLIENT_FLAVOR}" in
  jj-lite)
    REQUIRE_JJ_CLIENT=0
    REQUIRE_JJ_VFS=1
    if (( EXPLICIT_IMAGE_TAG == 0 )); then
      if [[ "${IMAGE_TAG}" == */demo-agent-jj:* ]]; then
        IMAGE_TAG="${IMAGE_TAG/\/demo-agent-jj://demo-agent-jj-lite:}"
      elif [[ "${IMAGE_TAG}" == */demo-agent:* ]]; then
        IMAGE_TAG="${IMAGE_TAG/\/demo-agent://demo-agent-jj-lite:}"
      fi
    fi
    ;;
  jj)
    INCLUDE_JJ=1
    REQUIRE_JJ_CLIENT=1
    REQUIRE_JJ_VFS=1
    if (( EXPLICIT_IMAGE_TAG == 0 )); then
      if [[ "${IMAGE_TAG}" == */demo-agent-jj-lite:* ]]; then
        IMAGE_TAG="${IMAGE_TAG/\/demo-agent-jj-lite://demo-agent-jj:}"
      elif [[ "${IMAGE_TAG}" == */demo-agent:* ]]; then
        IMAGE_TAG="${IMAGE_TAG/\/demo-agent://demo-agent-jj:}"
      fi
    fi
    ;;
  *)
    printf 'stage_and_build.sh: unsupported --flavor %q (expected jj-lite or jj)\n' "${CLIENT_FLAVOR}" >&2
    exit 2
    ;;
esac

if (( ENABLE_LINUX_KBUILD == 1 )); then
  if (( EXPLICIT_IMAGE_TAG == 0 )); then
    if [[ "${IMAGE_TAG}" == */* ]]; then
      IMAGE_TAG="${IMAGE_TAG%/*}/demo-agent-linux:v0.1.0"
    else
      IMAGE_TAG="demo-agent-linux:v0.1.0"
    fi
  fi
fi

if (( PUSH_IMAGE == 1 && DRY_RUN == 0 )); then
  if [[ "${IMAGE_TAG}" == *my-gcp-project* || "${IMAGE_TAG}" == localhost/* ]]; then
    printf 'stage_and_build.sh: refusing to --push placeholder/local image %q\n' "${IMAGE_TAG}" >&2
    printf 'This project does not publish prebuilt images; pass --image <YOUR_REGISTRY>/... or set IMAGE_REGISTRY.\n' >&2
    exit 2
  fi
fi

RESOLVED_JJ_LITE="$(locate_client_binary "jj-lite" "${JJ_LITE_BIN}")"
RESOLVED_SYNC="$(locate_client_binary "jj-sync" "${SYNC_BIN}")"
RESOLVED_VFS="$(locate_optional_client_binary "jj-vfs" "${VFS_BIN}")"
if (( REQUIRE_JJ_VFS == 1 )) && [[ -z "${RESOLVED_VFS}" ]]; then
  printf 'stage_and_build.sh: jj-vfs static musl binary is required for %s (pass --vfs-bin <path>)\n' \
    "${IMAGE_TAG}" >&2
  exit 1
fi
RESOLVED_JJ_CLIENT=""
if (( INCLUDE_JJ == 1 )); then
  RESOLVED_JJ_CLIENT="$(locate_optional_client_binary "jj" "${JJ_CLIENT_BIN}")"
  if [[ -z "${RESOLVED_JJ_CLIENT}" ]] && (( BUILD_CLIENT == 1 )) && [[ -f "${REPO_ROOT}/client/jj/Cargo.toml" ]]; then
    client_target_dir="${TMPDIR:-/tmp}/jj-server-m3-musl-target"
    cargo build --manifest-path "${REPO_ROOT}/client/jj/Cargo.toml" \
      --release --target x86_64-unknown-linux-musl --target-dir "${client_target_dir}" --bin jj >&2
    if [[ -x "${client_target_dir}/x86_64-unknown-linux-musl/release/jj" ]]; then
      RESOLVED_JJ_CLIENT="${client_target_dir}/x86_64-unknown-linux-musl/release/jj"
    fi
  fi
  if [[ -z "${RESOLVED_JJ_CLIENT}" ]]; then
    printf 'stage_and_build.sh: could not locate jj client static musl binary (pass --jj-bin or --build-client)\n' >&2
    exit 1
  fi
fi

_is_protected_workspace_path() {
  local candidate="$1"
  [[ -n "${candidate}" ]] || return 1
  if [[ "${candidate}" != /* ]]; then
    candidate="${PWD}/${candidate}"
  fi
  candidate="${candidate%/}"
  if [[ "${candidate}" == "${REPO_ROOT}" || "${candidate}" == "${REPO_ROOT}/"* ]]; then
    return 0
  fi
  local cur="${candidate}"
  while [[ -n "${cur}" ]]; do
    if [[ -d "${cur}/.citc" ]]; then
      return 0
    fi
    local parent="${cur%/*}"
    if [[ "${parent}" == "${cur}" ]]; then
      break
    fi
    cur="${parent}"
  done
  return 1
}

SCRATCH_ROOT="${TMPDIR:-/tmp}"
if _is_protected_workspace_path "${SCRATCH_ROOT}"; then
  SCRATCH_ROOT="/tmp"
fi

CLEANUP_CTX=0
if [[ -n "${STAGE_ONLY_DIR}" ]]; then
  CTX_DIR="${STAGE_ONLY_DIR}"
  mkdir -p "${CTX_DIR}"
else
  mkdir -p "${SCRATCH_ROOT}"
  CTX_DIR="$(mktemp -d "${SCRATCH_ROOT}/demo-agent-ctx.XXXXXX")"
  CLEANUP_CTX=1
fi

cleanup() {
  if (( CLEANUP_CTX == 1 )) && [[ -n "${CTX_DIR:-}" && -d "${CTX_DIR}" ]]; then
    rm -rf "${CTX_DIR}"
  fi
}
trap cleanup EXIT

mkdir -p "${CTX_DIR}/bin" "${CTX_DIR}/staged/bin"
cp -f "${SCRIPT_DIR}/Dockerfile" "${CTX_DIR}/Dockerfile"
# Bake defaults into the staged Dockerfile copy so Kaniko (cluster_image_build.sh, which
# passes no --build-arg flags) matches `docker build --build-arg` behavior identically
# for both `--flavor jj` and `--flavor jj-lite`.
sed -E -i \
  -e "s/^ARG DEFAULT_CLIENT_MODE=(jj|jj-lite)$/ARG DEFAULT_CLIENT_MODE=${CLIENT_FLAVOR}/" \
  -e "s/^ARG REQUIRE_JJ_CLIENT=[01]$/ARG REQUIRE_JJ_CLIENT=${REQUIRE_JJ_CLIENT}/" \
  -e "s/^ARG REQUIRE_JJ_VFS=[01]$/ARG REQUIRE_JJ_VFS=${REQUIRE_JJ_VFS}/" \
  "${CTX_DIR}/Dockerfile"
if (( ENABLE_LINUX_KBUILD == 1 )); then
  sed -i \
    -e 's/^ARG ENABLE_LINUX_KBUILD=0$/ARG ENABLE_LINUX_KBUILD=1/' \
    "${CTX_DIR}/Dockerfile"
fi

cp -f "${SCRIPT_DIR}/entrypoint.sh" "${CTX_DIR}/entrypoint.sh"
cp -f "${SCRIPT_DIR}/bin/demo-init" "${CTX_DIR}/bin/demo-init"
cp -f "${SCRIPT_DIR}/bin/demo-load" "${CTX_DIR}/bin/demo-load"
cp -f "${SCRIPT_DIR}/bin/demo-feature" "${CTX_DIR}/bin/demo-feature"

cp -f "${RESOLVED_JJ_LITE}" "${CTX_DIR}/staged/bin/jj-lite"
cp -f "${RESOLVED_SYNC}" "${CTX_DIR}/staged/bin/jj-sync"

if [[ -n "${RESOLVED_VFS}" ]]; then
  cp -f "${RESOLVED_VFS}" "${CTX_DIR}/staged/bin/jj-vfs"
  chmod 0755 "${CTX_DIR}/staged/bin/jj-vfs"
fi

if [[ -n "${RESOLVED_JJ_CLIENT}" ]]; then
  cp -f "${RESOLVED_JJ_CLIENT}" "${CTX_DIR}/staged/bin/jj-client"
  chmod 0755 "${CTX_DIR}/staged/bin/jj-client"
fi

GO_BIN="${GO_BIN:-$(PATH="${HOME}/.local/bin:${PATH}" command -v go 2>/dev/null || true)}"
if [[ -z "${DEMO_META_BIN}" || -z "${DEMO_AGENTD_BIN}" || -z "${DEMO_SUBAGENT_MCP_BIN}" ]]; then
  if [[ -z "${GO_BIN}" ]] || ! command -v "${GO_BIN}" >/dev/null 2>&1; then
    printf 'stage_and_build.sh: go toolchain not found on PATH (set GO_BIN, install Go, or pass --demo-meta-bin, --demo-agentd-bin, and --demo-subagent-mcp-bin)\n' >&2
    exit 1
  fi
fi

SAFE_GOCACHE="${GOCACHE:-${SCRATCH_ROOT}/jj-server-go-cache}"
SAFE_GOTMPDIR="${GOTMPDIR:-${SCRATCH_ROOT}/jj-server-go-tmp}"
if _is_protected_workspace_path "${SAFE_GOCACHE}"; then
  SAFE_GOCACHE="/tmp/jj-server-go-cache"
fi
if _is_protected_workspace_path "${SAFE_GOTMPDIR}"; then
  SAFE_GOTMPDIR="/tmp/jj-server-go-tmp"
fi
mkdir -p "${SAFE_GOCACHE}" "${SAFE_GOTMPDIR}"

if [[ -n "${DEMO_META_BIN}" ]]; then
  if [[ ! -x "${DEMO_META_BIN}" ]]; then
    printf 'stage_and_build.sh: explicit demo-meta binary is missing or not executable: %s\n' "${DEMO_META_BIN}" >&2
    exit 1
  fi
  cp -f "${DEMO_META_BIN}" "${CTX_DIR}/staged/bin/demo-meta"
else
  (
    cd "${SCRIPT_DIR}"
    GOCACHE="${SAFE_GOCACHE}" GOTMPDIR="${SAFE_GOTMPDIR}" \
      CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
      "${GO_BIN:-go}" build -trimpath -ldflags="-s -w" -o "${CTX_DIR}/staged/bin/demo-meta" ./cmd/demo-meta
  )
fi

if [[ -n "${DEMO_AGENTD_BIN}" ]]; then
  if [[ ! -x "${DEMO_AGENTD_BIN}" ]]; then
    printf 'stage_and_build.sh: explicit demo-agentd binary is missing or not executable: %s\n' "${DEMO_AGENTD_BIN}" >&2
    exit 1
  fi
  cp -f "${DEMO_AGENTD_BIN}" "${CTX_DIR}/staged/bin/demo-agentd"
else
  (
    cd "${SCRIPT_DIR}/demo-agentd"
    GOCACHE="${SAFE_GOCACHE}" GOTMPDIR="${SAFE_GOTMPDIR}" \
      CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GOPROXY=off \
      "${GO_BIN:-go}" build -trimpath -ldflags="-s -w" -o "${CTX_DIR}/staged/bin/demo-agentd" .
  )
fi

if [[ -n "${DEMO_SUBAGENT_MCP_BIN}" ]]; then
  if [[ ! -x "${DEMO_SUBAGENT_MCP_BIN}" ]]; then
    printf 'stage_and_build.sh: explicit demo-subagent-mcp binary is missing or not executable: %s\n' "${DEMO_SUBAGENT_MCP_BIN}" >&2
    exit 1
  fi
  cp -f "${DEMO_SUBAGENT_MCP_BIN}" "${CTX_DIR}/staged/bin/demo-subagent-mcp"
else
  (
    cd "${SCRIPT_DIR}/demo-subagent-mcp"
    GOCACHE="${SAFE_GOCACHE}" GOTMPDIR="${SAFE_GOTMPDIR}" \
      CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GOPROXY=off \
      "${GO_BIN:-go}" build -trimpath -ldflags="-s -w" -o "${CTX_DIR}/staged/bin/demo-subagent-mcp" .
  )
fi

chmod 0755 \
  "${CTX_DIR}/entrypoint.sh" \
  "${CTX_DIR}/bin/demo-init" \
  "${CTX_DIR}/bin/demo-load" \
  "${CTX_DIR}/bin/demo-feature" \
  "${CTX_DIR}/staged/bin/jj-lite" \
  "${CTX_DIR}/staged/bin/jj-sync" \
  "${CTX_DIR}/staged/bin/demo-meta" \
  "${CTX_DIR}/staged/bin/demo-agentd" \
  "${CTX_DIR}/staged/bin/demo-subagent-mcp"

if [[ -n "${STAGE_ONLY_DIR}" ]]; then
  printf 'Staged %s build context in %s\n' "${IMAGE_TAG}" "${CTX_DIR}"
  exit 0
fi

if (( DRY_RUN == 1 )); then
  printf 'docker build --platform linux/amd64 --build-arg DEFAULT_CLIENT_MODE=%s --build-arg REQUIRE_JJ_CLIENT=%s --build-arg REQUIRE_JJ_VFS=%s --build-arg ENABLE_LINUX_KBUILD=%s -t %s %s\n' \
    "${CLIENT_FLAVOR}" "${REQUIRE_JJ_CLIENT}" "${REQUIRE_JJ_VFS}" "${ENABLE_LINUX_KBUILD}" "${IMAGE_TAG}" "${CTX_DIR}"
  exit 0
fi

if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
  docker build --platform linux/amd64 \
    --build-arg "DEFAULT_CLIENT_MODE=${CLIENT_FLAVOR}" \
    --build-arg "REQUIRE_JJ_CLIENT=${REQUIRE_JJ_CLIENT}" \
    --build-arg "REQUIRE_JJ_VFS=${REQUIRE_JJ_VFS}" \
    --build-arg "ENABLE_LINUX_KBUILD=${ENABLE_LINUX_KBUILD}" \
    -t "${IMAGE_TAG}" "${CTX_DIR}"
  if (( PUSH_IMAGE == 1 )); then
    docker push "${IMAGE_TAG}"
  fi
else
  "${REPO_ROOT}/tests/lib/cluster_image_build.sh" "${CTX_DIR}" "Dockerfile" "${IMAGE_TAG}"
fi
