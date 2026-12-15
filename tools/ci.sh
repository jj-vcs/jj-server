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

# Local CI parity runner mirroring .github/workflows/ci.yml.
#
# Runs offline hygiene checks, Rust workspace checks, static musl builds,
# Go formatting and tests, and Helm v3 validation without writing build outputs
# into the repo.
set -euo pipefail

export PATH="${HOME}/.cargo/bin:${HOME}/.local/bin:${PATH}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

RUN_HYGIENE=0
RUN_RUST=0
RUN_RUST_MUSL=0
RUN_GO=0
RUN_HELM=0
ANY_STAGE_SELECTED=0
RUST_MANIFEST_FILTER=""
GO_TEST_RACE="${GO_TEST_RACE:-1}"

RUST_MANIFESTS=(
  jj-server/Cargo.toml
  jj-meta/Cargo.toml
  operator/Cargo.toml
  client/Cargo.toml
  jj-vfs/Cargo.toml
  client/jj/Cargo.toml
  jj-cache/Cargo.toml
)

GO_MODULES=(
  build/bazel-build
  build/bazel-build-rbe/scheduler/bazel-build-admin
  build/buildd
  demo-harness
  demo-harness/demo-agentd
  demo-harness/demo-subagent-broker
  demo-harness/demo-subagent-mcp
  demo-harness/linux_kernel_replay
  demo-harness/max_parallel_bench
  deploy/git-server
  fixtures
  proto
  tests/modality_matrix
  tests/spanner_graph_e2e
  tools/git-sync
)

usage() {
  cat <<'EOF'
Usage: ci.sh [options]

Local CI parity runner for JJ Server. Defaults to --all when no stage flag is passed.

Stage flags:
  --hygiene                Run repository hygiene checks, bash -n syntax audit, and shell unit tests
  --rust                   Run cargo fmt --check, clippy (-D warnings), and cargo test across Rust manifests
  --rust-musl              Build and verify static x86_64-unknown-linux-musl client binaries
  --go                     Run gofmt -l and go test -race across all Go modules
  --helm                   Run deploy/validate_helm.sh and deploy/validate_infra_helm.sh
  --all                    Run all stages (default)

Options:
  --rust-manifest <path>   Limit --rust to a single manifest path (relative to repo root)
  -h, --help               Show this help message

Environment:
  CARGO_TARGET_DIR                Cargo build output dir (default: ${TMPDIR:-/tmp}/jj-server-ci-target)
  GOCACHE / GOMODCACHE            Respected for Go builds and tests
  GO_TEST_RACE                    Set to 0 to omit -race on toolchains without race detector (default: 1)
  JJSERVER_ALLOW_MISSING_BACKENDS Set to 1 to skip Rust jj-meta pgadapter tests when local Spanner Emulator, PGAdapter, or PostgreSQL backends are absent
EOF
}

log() {
  printf '[ci %s] %s\n' "$(date -u +%H:%M:%SZ)" "$*"
}

safe_scratch_root() {
  local base="${TMPDIR:-/tmp}"
  if [[ "${base}" == "${REPO_ROOT}" || "${base}" == "${REPO_ROOT}/"* ]]; then
    base="/tmp"
  fi
  printf '%s\n' "${base}"
}

SCRATCH_ROOT="$(safe_scratch_root)"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-${SCRATCH_ROOT}/jj-server-ci-target}"
if [[ "${CARGO_TARGET_DIR}" == "${REPO_ROOT}" || "${CARGO_TARGET_DIR}" == "${REPO_ROOT}/"* ]]; then
  echo "ERROR: CARGO_TARGET_DIR (${CARGO_TARGET_DIR}) must reside outside the repository" >&2
  exit 1
fi
export GOCACHE="${GOCACHE:-${SCRATCH_ROOT}/jj-server-ci-gocache}"
export GOTMPDIR="${GOTMPDIR:-${SCRATCH_ROOT}/jj-server-ci-gotmp}"
export PYTHONDONTWRITEBYTECODE=1

while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --hygiene)
      RUN_HYGIENE=1
      ANY_STAGE_SELECTED=1
      shift
      ;;
    --rust)
      RUN_RUST=1
      ANY_STAGE_SELECTED=1
      shift
      ;;
    --rust-musl)
      RUN_RUST_MUSL=1
      ANY_STAGE_SELECTED=1
      shift
      ;;
    --go)
      RUN_GO=1
      ANY_STAGE_SELECTED=1
      shift
      ;;
    --helm)
      RUN_HELM=1
      ANY_STAGE_SELECTED=1
      shift
      ;;
    --all)
      RUN_HYGIENE=1
      RUN_RUST=1
      RUN_RUST_MUSL=1
      RUN_GO=1
      RUN_HELM=1
      ANY_STAGE_SELECTED=1
      shift
      ;;
    --rust-manifest)
      [[ "$#" -ge 2 ]] || { echo "ci.sh: --rust-manifest requires a path" >&2; exit 2; }
      RUST_MANIFEST_FILTER="$2"
      shift 2
      ;;
    --rust-manifest=*)
      RUST_MANIFEST_FILTER="${1#*=}"
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "ci.sh: unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if (( ANY_STAGE_SELECTED == 0 )); then
  RUN_HYGIENE=1
  RUN_RUST=1
  RUN_RUST_MUSL=1
  RUN_GO=1
  RUN_HELM=1
fi

stage_hygiene() {
  log "--- hygiene: root files and .gitignore verification ---"
  python3 -B - "${REPO_ROOT}" "${SCRATCH_ROOT}" <<'PY'
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile

repo_root = pathlib.Path(sys.argv[1])
scratch_root = pathlib.Path(sys.argv[2])
errors = []

for rel in ("project_config.json", ".env"):
    if os.path.lexists(repo_root / rel):
        errors.append(f"forbidden root file exists: {rel}")

for rel in (".env.example", ".gitignore", "LICENSE", ".github/workflows/license-headers.yml"):
    if not (repo_root / rel).is_file():
        errors.append(f"required root file missing: {rel}")

git_bin = shutil.which("git")
if not git_bin:
    errors.append("git binary not found on PATH")
elif (repo_root / ".gitignore").is_file():
    must_ignore = (
        ".env",
        "project_config.json",
        "BUILD",
        "OWNERS",
        "METADATA",
        "tests/modality_matrix/REPORT.md",
        "jj-server/PERF.md",
        ".dev-vm/bootstrap.sh",
        "dev-vm/bootstrap.sh",
        "local.dev-vm.sh",
    )
    must_not_ignore = (
        ".env.example",
        "Cargo.lock",
        "LICENSE",
        ".github/workflows/ci.yml",
        ".github/workflows/license-headers.yml",
    )
    scratch_root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="jj-server-gitignore-check.", dir=scratch_root) as tmp:
        tmp_path = pathlib.Path(tmp)
        repo_dir = tmp_path / "repo"
        home_dir = tmp_path / "home"
        xdg_dir = tmp_path / "xdg"
        repo_dir.mkdir()
        home_dir.mkdir()
        xdg_dir.mkdir()
        shutil.copyfile(repo_root / ".gitignore", repo_dir / ".gitignore")
        git_env = dict(os.environ)
        git_env["HOME"] = str(home_dir)
        git_env["XDG_CONFIG_HOME"] = str(xdg_dir)
        git_env["GIT_CONFIG_NOSYSTEM"] = "1"
        git_env["GIT_CONFIG_GLOBAL"] = "/dev/null"
        init_res = subprocess.run(
            [git_bin, "init", "-q"],
            cwd=repo_dir,
            env=git_env,
            capture_output=True,
            text=True,
        )
        if init_res.returncode != 0:
            errors.append(f"git init failed: {init_res.stderr.strip()}")
        else:
            for path in must_ignore:
                res = subprocess.run(
                    [git_bin, "check-ignore", "--no-index", "-q", "--", path],
                    cwd=repo_dir,
                    env=git_env,
                    capture_output=True,
                    text=True,
                )
                if res.returncode != 0:
                    detail = f" ({res.stderr.strip()})" if res.stderr.strip() else ""
                    errors.append(f".gitignore must ignore {path} (rc={res.returncode}){detail}")
            for path in must_not_ignore:
                res = subprocess.run(
                    [git_bin, "check-ignore", "--no-index", "-q", "--", path],
                    cwd=repo_dir,
                    env=git_env,
                    capture_output=True,
                    text=True,
                )
                if res.returncode == 0:
                    errors.append(f".gitignore must NOT ignore {path}")
                elif res.returncode != 1:
                    errors.append(
                        f"git check-ignore failed for {path} (rc={res.returncode}): {res.stderr.strip()}"
                    )

if errors:
    for err in errors:
        sys.stderr.write(f"FAIL: {err}\n")
    sys.exit(1)
print("PASS: root file and .gitignore hygiene checks verified.")
PY

  log "--- hygiene: bash -n syntax audit across repository shell scripts ---"
  python3 -B - "${REPO_ROOT}" <<'PY'
import os
import pathlib
import subprocess
import sys

repo_root = pathlib.Path(sys.argv[1])
skip_dirs = {
    ".git", ".jj", "target", "node_modules", "__pycache__",
    ".terraform", ".venv", "venv", ".pytest_cache", ".mypy_cache",
    ".dev-vm", "dev-vm",
}
checked = 0
failed = []
for dirpath, dirnames, filenames in os.walk(repo_root):
    dirnames[:] = sorted(d for d in dirnames if d not in skip_dirs)
    for fname in sorted(filenames):
        if not fname.endswith(".sh") or fname.endswith(".dev-vm.sh"):
            continue
        fpath = pathlib.Path(dirpath) / fname
        res = subprocess.run(["bash", "-n", str(fpath)], capture_output=True, text=True)
        checked += 1
        if res.returncode != 0:
            failed.append((fpath.relative_to(repo_root).as_posix(), res.stderr.strip()))

if failed:
    for rel, err in failed:
        sys.stderr.write(f"bash -n FAIL: {rel}: {err}\n")
    sys.exit(1)
print(f"PASS: bash -n verified {checked} shell script(s).")
PY

  log "--- hygiene: Apache-2.0 source license header audit ---"
  python3 -B - "${REPO_ROOT}" <<'PY'
import os
import pathlib
import re
import sys

repo_root = pathlib.Path(sys.argv[1])
skip_dirs = {
    ".git", ".jj", "target", "node_modules", "__pycache__",
    ".terraform", ".venv", "venv", ".pytest_cache", ".mypy_cache",
    ".dev-vm", "dev-vm", "google_internal", ".google3", "dist", ".eggs",
}
special_rel_paths = {
    "demo-harness/bin/demo-feature",
    "demo-harness/bin/demo-init",
    "demo-harness/bin/demo-load",
}
header_re = re.compile(r"^(//|--|#) Copyright 20[0-9]{2} Google LLC$", re.MULTILINE)
checked = 0
missing = []

for dirpath, dirnames, filenames in os.walk(repo_root):
    dirnames[:] = sorted(d for d in dirnames if d not in skip_dirs)
    for fname in sorted(filenames):
        fpath = pathlib.Path(dirpath) / fname
        rel = fpath.relative_to(repo_root).as_posix()
        if fname.endswith(".pb.go") or fname.endswith(".dev-vm.sh"):
            continue
        is_source = (
            fname.endswith((".rs", ".go", ".proto", ".sql", ".sh", ".py", ".jsonnet", ".libsonnet", ".bazel"))
            or fname in ("Dockerfile", "Makefile")
            or rel in special_rel_paths
        )
        if not is_source:
            continue
        with open(fpath, "r", encoding="utf-8", errors="replace") as fh:
            top_lines = [fh.readline() for _ in range(16)]
        top_5 = "".join(top_lines[:5])
        top_16 = "".join(top_lines)
        if "Code generated by" in top_16 or "DO NOT EDIT." in top_16:
            continue
        checked += 1
        if not header_re.search(top_5) or "Licensed under the Apache License, Version 2.0" not in top_16:
            missing.append(rel)

if missing:
    for rel in missing:
        sys.stderr.write(f"LICENSE HEADER FAIL: {rel}\n")
    sys.exit(1)
print(f"PASS: Apache-2.0 license headers verified on {checked} source file(s).")
PY

  log "--- hygiene: tools/lib/load_env_test.sh ---"
  "${REPO_ROOT}/tools/lib/load_env_test.sh"

  log "--- hygiene: tools/credential_helper_test.sh ---"
  "${REPO_ROOT}/tools/credential_helper_test.sh"
}

stage_rust() {
  command -v cargo >/dev/null 2>&1 || { echo "ERROR: cargo not found on PATH" >&2; return 1; }
  mkdir -p "${CARGO_TARGET_DIR}"

  local manifests=()
  if [[ -n "${RUST_MANIFEST_FILTER}" ]]; then
    manifests=("${RUST_MANIFEST_FILTER}")
  else
    manifests=("${RUST_MANIFESTS[@]}")
  fi

  local manifest abs_manifest
  for manifest in "${manifests[@]}"; do
    abs_manifest="${REPO_ROOT}/${manifest}"
    [[ -f "${abs_manifest}" ]] || { echo "ERROR: missing Cargo manifest: ${manifest}" >&2; return 1; }
    log "--- rust: ${manifest} (fmt + clippy + test) ---"
    cargo fmt --manifest-path "${abs_manifest}" --all -- --check
    cargo clippy --manifest-path "${abs_manifest}" --workspace --locked --all-targets -- -D warnings
    if ! cargo test --manifest-path "${abs_manifest}" --workspace --locked; then
      if [[ "${manifest}" == "jj-meta/Cargo.toml" ]] && [[ "${JJSERVER_ALLOW_MISSING_BACKENDS:-0}" != "1" ]]; then
        echo "HINT: Rust jj-meta pgadapter tests require Spanner Emulator, PGAdapter, and PostgreSQL binaries. Re-run with JJSERVER_ALLOW_MISSING_BACKENDS=1 to skip backend-dependent tests locally." >&2
      elif [[ "${manifest}" == "operator/Cargo.toml" ]] && [[ -z "${HELM_BIN:-}" ]] && ! command -v helm >/dev/null 2>&1; then
        echo "HINT: operator golden Helm parity tests require helm v3 on PATH (or HELM_BIN)." >&2
      fi
      return 1
    fi
  done
}

stage_rust_musl() {
  command -v cargo >/dev/null 2>&1 || { echo "ERROR: cargo not found on PATH" >&2; return 1; }
  local musl_out="${OUT_DIR:-${SCRATCH_ROOT}/jj-server-ci-musl-bin}"
  mkdir -p "${CARGO_TARGET_DIR}" "${musl_out}"
  log "--- rust-musl: ./client/build_musl.sh (OUT_DIR=${musl_out}) ---"
  OUT_DIR="${musl_out}" CARGO_TARGET_DIR="${CARGO_TARGET_DIR}" \
    "${REPO_ROOT}/client/build_musl.sh"
}

stage_go() {
  command -v go >/dev/null 2>&1 || { echo "ERROR: go not found on PATH" >&2; return 1; }
  command -v gofmt >/dev/null 2>&1 || { echo "ERROR: gofmt not found on PATH" >&2; return 1; }
  mkdir -p "${GOCACHE}" "${GOTMPDIR}"

  log "--- go: gofmt -l across ${#GO_MODULES[@]} modules ---"
  local unformatted=""
  local mod mod_out
  for mod in "${GO_MODULES[@]}"; do
    [[ -f "${REPO_ROOT}/${mod}/go.mod" ]] || { echo "ERROR: missing go.mod in ${mod}" >&2; return 1; }
    mod_out="$(gofmt -l "${REPO_ROOT}/${mod}")"
    if [[ -n "${mod_out}" ]]; then
      unformatted+="${mod_out}"$'\n'
    fi
  done
  if [[ -n "${unformatted}" ]]; then
    echo "ERROR: unformatted Go files detected (run gofmt -w):" >&2
    printf '%s' "${unformatted}" >&2
    return 1
  fi
  echo "PASS: gofmt clean across ${#GO_MODULES[@]} Go modules."

  local test_args=(-count=1)
  local cgo_flag="${CGO_ENABLED:-}"
  if [[ "${GO_TEST_RACE}" == "1" ]]; then
    test_args=(-race -count=1)
    cgo_flag="1"
  fi

  local failed_mods=()
  for mod in "${GO_MODULES[@]}"; do
    log "--- go test (${mod}) ---"
    if ! (
      cd "${REPO_ROOT}/${mod}"
      if [[ -n "${cgo_flag}" ]]; then
        CGO_ENABLED="${cgo_flag}" go test "${test_args[@]}" ./...
      else
        go test "${test_args[@]}" ./...
      fi
    ); then
      failed_mods+=("${mod}")
    fi
  done
  if (( ${#failed_mods[@]} > 0 )); then
    echo "ERROR: go test failed in ${#failed_mods[@]} module(s): ${failed_mods[*]}" >&2
    return 1
  fi
}

stage_helm() {
  log "--- helm: deploy/validate_helm.sh ---"
  "${REPO_ROOT}/deploy/validate_helm.sh"

  log "--- helm: deploy/validate_infra_helm.sh ---"
  "${REPO_ROOT}/deploy/validate_infra_helm.sh"
}

STAGE_NAMES=()
STAGE_RESULTS=()
FAILURES=0

run_stage() {
  local name="$1"
  local fn="$2"
  local start_s end_s elapsed_s rc
  start_s="$(date +%s)"
  log "=== START stage: ${name} ==="
  # Run the stage in a subshell outside an `if` condition so `set -euo pipefail`
  # stays active inside every helper function and fails fast on any error.
  set +e
  (
    set -euo pipefail
    "${fn}"
  )
  rc=$?
  set -e
  end_s="$(date +%s)"
  elapsed_s=$((end_s - start_s))
  if (( rc == 0 )); then
    STAGE_NAMES+=("${name}")
    STAGE_RESULTS+=("PASS (${elapsed_s}s)")
    log "=== PASS stage: ${name} (${elapsed_s}s) ==="
  else
    STAGE_NAMES+=("${name}")
    STAGE_RESULTS+=("FAIL (${elapsed_s}s)")
    FAILURES=$((FAILURES + 1))
    log "=== FAIL stage: ${name} (${elapsed_s}s) ==="
  fi
}

(( RUN_HYGIENE == 1 )) && run_stage "hygiene" stage_hygiene
(( RUN_RUST == 1 )) && run_stage "rust" stage_rust
(( RUN_RUST_MUSL == 1 )) && run_stage "rust-musl" stage_rust_musl
(( RUN_GO == 1 )) && run_stage "go" stage_go
(( RUN_HELM == 1 )) && run_stage "helm" stage_helm

echo ""
echo "================ CI SUMMARY ================"
for idx in "${!STAGE_NAMES[@]}"; do
  printf '  %-14s %s\n' "${STAGE_NAMES[${idx}]}" "${STAGE_RESULTS[${idx}]}"
done
echo "============================================"

if (( FAILURES > 0 )); then
  exit 1
fi
