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

# Build statically linked Linux x86_64 musl binaries for `jj`, `jj-lite`,
# `jj-sync`, and `jj-vfs` by default (`--lite-only` skips `jj`,
# `--jj-only` builds only `jj`, and `--with-jj` explicitly enables `jj`).
# `jj-lite` output stays completely free of `jj-lib`/`jj-cli`.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_ROOT="${PROJECT_ROOT}"
if [[ -f "${PROJECT_ROOT}/tools/lib/load_env.sh" ]]; then
  # shellcheck source=../tools/lib/load_env.sh
  source "${PROJECT_ROOT}/tools/lib/load_env.sh"
fi
M3_WORK_BASE="${WORK_ROOT:-${TMPDIR:-/tmp}/jj-server-work}/m3"

BUILD_LITE=1
BUILD_JJ_CLIENT="${BUILD_JJ_CLIENT:-1}"

while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --with-jj)
      BUILD_JJ_CLIENT=1
      shift
      ;;
    --lite-only)
      BUILD_LITE=1
      BUILD_JJ_CLIENT=0
      shift
      ;;
    --jj-only)
      BUILD_LITE=0
      BUILD_JJ_CLIENT=1
      shift
      ;;
    -h|--help)
      cat <<'EOF'
Usage: build_musl.sh [--with-jj | --lite-only | --jj-only]

Builds statically linked x86_64-unknown-linux-musl client binaries (`jj`,
`jj-lite`, `jj-sync`, and `jj-vfs`) into `$OUT_DIR` by default.

Options:
  --with-jj    Explicitly build standalone static musl `jj` alongside `jj-lite`, `jj-sync`, and `jj-vfs` (default; kept for compatibility).
  --lite-only  Build only `jj-lite`, `jj-sync`, and `jj-vfs` (omit standalone `jj`).
  --jj-only    Build only standalone static musl `jj` (leaves `jj-lite` untouched).
EOF
      exit 0
      ;;
    *)
      echo "ERROR: unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

export PATH="${HOME}/.cargo/bin:${HOME}/.local/bin:${PATH}"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-${M3_WORK_BASE}/cargo-target}"
export TMPDIR="${TMPDIR:-${M3_WORK_BASE}/tmp}"
export CC_x86_64_unknown_linux_musl="${CC_x86_64_unknown_linux_musl:-gcc}"

OUT_DIR="${OUT_DIR:-${JJ_SERVER_BIN_DIR:-${M3_WORK_BASE}/bin}}"

mkdir -p "${CARGO_TARGET_DIR}" "${TMPDIR}" "${OUT_DIR}"

BIN_NAMES=()

if (( BUILD_LITE == 1 )); then
  (
    cd "${SCRIPT_DIR}"
    cargo build --release --target x86_64-unknown-linux-musl --bins
  )

  (
    cd "${PROJECT_ROOT}/jj-vfs"
    cargo build --release --target x86_64-unknown-linux-musl --bin jj-vfs
  )

  BIN_NAMES+=(jj-lite jj-sync jj-vfs)
fi

if [[ "${BUILD_JJ_CLIENT}" == "1" ]]; then
  (
    cd "${SCRIPT_DIR}/jj"
    cargo build --release --target x86_64-unknown-linux-musl --bin jj
  )

  BIN_NAMES+=(jj)
fi

RELEASE_DIR="${CARGO_TARGET_DIR}/x86_64-unknown-linux-musl/release"

for bin_name in "${BIN_NAMES[@]}"; do
  src="${RELEASE_DIR}/${bin_name}"
  dst="${OUT_DIR}/${bin_name}"
  if [[ ! -f "${src}" ]]; then
    echo "ERROR: expected release binary missing: ${src}" >&2
    exit 1
  fi
  # Copy via atomic staging file inside OUT_DIR so running readers never hit ETXTBSY.
  tmp_dst="${dst}.tmp.$$"
  cp -f "${src}" "${tmp_dst}"
  chmod +x "${tmp_dst}"
  mv -f "${tmp_dst}" "${dst}"

  ldd_out="$(ldd "${dst}" 2>&1 || true)"
  if [[ "${ldd_out}" != *"not a dynamic executable"* && "${ldd_out}" != *"statically linked"* ]]; then
    echo "ERROR: ${dst} is not statically linked: ${ldd_out}" >&2
    exit 1
  fi
done
