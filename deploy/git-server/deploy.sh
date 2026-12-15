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

# Renders deploy/git-server/manifests.yaml with IMAGE_REGISTRY and IMAGE_TAG
# from tools/lib/load_env.sh and applies it via kubectl (or prints rendered YAML
# with --dry-run).
#
# Usage:
#   ./deploy/git-server/deploy.sh [--dry-run]
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
# shellcheck source=../../tools/lib/load_env.sh
source "${REPO_ROOT}/tools/lib/load_env.sh"

DRY_RUN=0

usage() {
  cat <<'EOF'
Usage: deploy.sh [--dry-run]

Renders deploy/git-server/manifests.yaml replacing the placeholder git-server
image with ${IMAGE_REGISTRY}/git-server:${IMAGE_TAG:-v0.1.0} and applies it via
kubectl apply -f -.

Options:
  --dry-run   Print rendered manifests to stdout without invoking kubectl.
  -h, --help  Show this help message.
EOF
}

while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      printf 'deploy.sh: unknown argument: %s\n' "$1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

jj_server_require_live_env IMAGE_REGISTRY

MANIFESTS_FILE="${SCRIPT_DIR}/manifests.yaml"
[[ -f "${MANIFESTS_FILE}" ]] || {
  printf 'deploy.sh: missing manifests file: %s\n' "${MANIFESTS_FILE}" >&2
  exit 1
}

PLACEHOLDER_IMAGE="us-central1-docker.pkg.dev/my-gcp-project/jj-server/git-server:v0.1.0"
TARGET_IMAGE="${IMAGE_REGISTRY%/}/git-server:${IMAGE_TAG:-v0.1.0}"

rendered="$(
  python3 - "${MANIFESTS_FILE}" "${PLACEHOLDER_IMAGE}" "${TARGET_IMAGE}" <<'PY'
import pathlib
import sys

manifests_path = pathlib.Path(sys.argv[1])
placeholder = sys.argv[2]
target = sys.argv[3]

text = manifests_path.read_text(encoding="utf-8")
if placeholder not in text:
    sys.stderr.write(f"deploy.sh: placeholder image {placeholder!r} not found in {manifests_path}\n")
    sys.exit(1)

out = text.replace(placeholder, target)
if "my-gcp-project" in out:
    sys.stderr.write("deploy.sh: rendered manifests still contain placeholder 'my-gcp-project'\n")
    sys.exit(1)

sys.stdout.write(out)
PY
)"

if (( DRY_RUN == 1 )); then
  printf '%s\n' "${rendered}"
  exit 0
fi

KUBECTL_BIN="${KUBECTL_BIN:-kubectl}"
command -v "${KUBECTL_BIN}" >/dev/null 2>&1 || {
  printf 'deploy.sh: %s not found on PATH\n' "${KUBECTL_BIN}" >&2
  exit 1
}

printf '%s\n' "${rendered}" | "${KUBECTL_BIN}" apply -f -
