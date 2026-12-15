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

# Deterministic offline builder & live Artifact Registry publisher for jj-server
# bazel-build hermetic action runner image (Spec Section 5.3 item 6 & Section 5.7).
#
# Modes:
#   ./build_and_push_runner.sh --build-tar-only <out.tar>
#   ./build_and_push_runner.sh push [target-repo:tag]
set -euo pipefail

export PATH="${HOME}/.cargo/bin:${HOME}/.local/bin:${PATH}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
# shellcheck source=../../../tools/lib/load_env.sh
source "${REPO_ROOT}/tools/lib/load_env.sh"

readonly BASE_INDEX_REF="docker.io/library/ubuntu:24.04@sha256:562111b88caa79c71391c0c4d3c2114a7d5c35915c20561fd893cb1e07929e6b"
readonly BASE_AMD64_REF="docker.io/library/ubuntu@sha256:9a04f13b3f80ef056361e30868593b1cfd2279fe19e4081cb93a90bf56819d6a"
readonly EXPECTED_DIGEST="sha256:76b8fd31c6cc3de3a409b1abc7188409f76931c0b9889bf90c28dd6e869f759c"
readonly DEFAULT_TARGET_REPO="${IMAGE_REGISTRY}/bazel-build-runner:ubuntu24.04"

usage() {
  cat <<'EOF' >&2
Usage:
  build_and_push_runner.sh --build-tar-only <out.tar>
  build_and_push_runner.sh push [target-image-ref]
EOF
  exit 2
}

build_and_verify_tarball() {
  local out_tar="$1"
  mkdir -p "$(dirname "${out_tar}")"

  echo "[bazel-build-runner] Building deterministic image tarball from ${BASE_AMD64_REF} (index ${BASE_INDEX_REF})..."
  crane mutate "${BASE_AMD64_REF}" \
    --user "65534:65534" \
    --workdir "/worker/build" \
    --env "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin" \
    --env "LANG=C.UTF-8" \
    --output "${out_tar}"

  echo "[bazel-build-runner] Inspecting image config and rootfs contents in ${out_tar}..."
  python3 - "${out_tar}" <<'PY'
import json
import os
import sys
import tarfile

tar_path = sys.argv[1]

with tarfile.open(tar_path, "r") as outer:
    manifest = json.load(outer.extractfile("manifest.json"))
    if len(manifest) != 1:
        raise SystemExit(f"expected 1 image in manifest.json, got {len(manifest)}")
    entry = manifest[0]
    cfg = json.load(outer.extractfile(entry["Config"]))
    c = cfg.get("config", {})

    if cfg.get("architecture") != "amd64" or cfg.get("os") != "linux":
        raise SystemExit(f"unexpected platform: {cfg.get('os')}/{cfg.get('architecture')}")
    if c.get("User") != "65534:65534":
        raise SystemExit(f"expected User == '65534:65534', got {c.get('User')!r}")
    if c.get("WorkingDir") != "/worker/build":
        raise SystemExit(f"expected WorkingDir == '/worker/build', got {c.get('WorkingDir')!r}")

    env = set(c.get("Env") or [])
    required_env = {
        "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
        "LANG=C.UTF-8",
    }
    missing_env = required_env - env
    if missing_env:
        raise SystemExit(f"missing expected Env entries: {sorted(missing_env)}")

    names = set()
    symlinks = {}
    passwd_text = ""
    for layer_name in entry["Layers"]:
        layer_fobj = outer.extractfile(layer_name)
        with tarfile.open(fileobj=layer_fobj, mode="r:*") as layer_tar:
            for member in layer_tar.getmembers():
                norm = member.name.lstrip("./")
                names.add(norm)
                if member.issym():
                    symlinks[norm] = member.linkname
                if norm == "etc/passwd" and member.isfile():
                    passwd_text = layer_tar.extractfile(member).read().decode("utf-8", "replace")

    required_paths = [
        "usr/bin/bash",
        "usr/bin/env",
        "usr/bin/cp",
        "usr/bin/mkdir",
        "usr/bin/rm",
        "usr/bin/sha256sum",
        "var/lib/dpkg/info/coreutils.list",
    ]
    missing_paths = [p for p in required_paths if p not in names]
    if missing_paths:
        raise SystemExit(f"missing required bash/coreutils files: {missing_paths}")
    if "bin" not in symlinks and "bin/bash" not in names:
        raise SystemExit("expected /bin -> usr/bin symlink or /bin/bash in rootfs")
    if "65534:65534" not in passwd_text:
        raise SystemExit("expected nobody UID/GID 65534:65534 in /etc/passwd")

    forbidden_compilers = [
        "usr/bin/gcc",
        "usr/bin/g++",
        "usr/bin/cc",
        "usr/bin/c++",
        "usr/bin/clang",
        "usr/bin/clang++",
        "bin/gcc",
        "bin/clang",
    ]
    present_compilers = [
        p for p in forbidden_compilers
        if p in names or any(os.path.basename(n).startswith(("gcc-", "clang-")) and n.startswith("usr/bin/") for n in names)
    ]
    if present_compilers:
        raise SystemExit(f"runner image must contain zero compilers, found: {present_compilers}")

print("[bazel-build-runner] Rootfs check OK: /usr/bin/bash + GNU coreutils present, zero compilers, User=65534:65534, Workdir=/worker/build")
PY

  local actual_digest
  actual_digest="$(crane digest --tarball "${out_tar}")"
  if [[ "${actual_digest}" != "${EXPECTED_DIGEST}" ]]; then
    echo "[bazel-build-runner] ERROR: digest mismatch! expected=${EXPECTED_DIGEST} actual=${actual_digest}" >&2
    exit 1
  fi
  echo "[bazel-build-runner] Verified deterministic digest: ${actual_digest}"
}

if [[ $# -lt 1 ]]; then
  usage
fi

case "$1" in
  --build-tar-only)
    [[ $# -eq 2 ]] || usage
    build_and_verify_tarball "$2"
    ;;
  push)
    [[ $# -le 2 ]] || usage
    if [[ $# -lt 2 ]]; then
      jj_server_require_live_env
    fi
    target_ref="${2:-${DEFAULT_TARGET_REPO}}"
    tmp_dir="$(mktemp -d)"
    trap 'rm -rf "${tmp_dir}"' EXIT
    tmp_tar="${tmp_dir}/bazel-build-runner.tar"
    build_and_verify_tarball "${tmp_tar}"
    echo "[bazel-build-runner] Pushing ${tmp_tar} to ${target_ref}..."
    crane push "${tmp_tar}" "${target_ref}"
    pushed_digest="$(crane digest "${target_ref}")"
    if [[ "${pushed_digest}" != "${EXPECTED_DIGEST}" ]]; then
      echo "[bazel-build-runner] ERROR: pushed digest mismatch! expected=${EXPECTED_DIGEST} actual=${pushed_digest}" >&2
      exit 1
    fi
    repo_no_tag="${target_ref%:*}"
    echo "[bazel-build-runner] Pushed and verified: ${repo_no_tag}@${pushed_digest}"
    ;;
  *)
    usage
    ;;
esac
