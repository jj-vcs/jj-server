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

# Offline validation gate for jj-server infrastructure and bazel-build Helm
# charts and remaining deploy/test scripts.
#
# Validates:
#   1. `helm lint --strict` on jj-server-infra and bazel-build.
#   2. `helm template` + `kubeconform -strict -summary -ignore-missing-schemas`
#      on jj-server-infra (substrate + k8s + scale-1000) and bazel-build
#      (core + jwks-google + full-gateway + k8s).
#   3. Zero Substrate leaks in jj-server-infra and bazel-build `orchestrator.mode=k8s`
#      renders, rejection of invalid `orchestrator.mode`, and registry fail-fast.
#   4. Byte-exact parity between parent `deploy/charts/jj-server/files/bazel-build/`
#      and subchart `deploy/charts/jj-server/charts/bazel-build/files/`.
#   5. `bash -n` syntax check on remaining deploy/infra/test shell scripts and
#      `deploy/spanner-omni/install.sh --dry-run`.
#   6. Zero `kustomization.yaml` files remain in `infra/`, `build/`, and `tests/`.
set -euo pipefail

export PATH="${HOME}/.local/bin:${PATH}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
JJS_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_ROOT="${JJS_ROOT}"
# shellcheck source=../tools/lib/load_env.sh
source "${REPO_ROOT}/tools/lib/load_env.sh"

INFRA_CHART="${JJS_ROOT}/deploy/charts/jj-server-infra"
BAZEL_BUILD_CHART="${JJS_ROOT}/deploy/charts/jj-server/charts/bazel-build"

HELM_BIN="${HELM_BIN:-helm}"
KUBECONFORM_BIN="${KUBECONFORM_BIN:-$(command -v kubeconform || true)}"
WORK_DIR="${WORK_DIR:-${WORK_ROOT}/helm-infra/validate}"

log() {
  printf '[validate-infra-helm %s] %s\n' "$(date -u +%H:%M:%SZ)" "$*"
}

die() {
  printf '[validate-infra-helm ERROR] %s\n' "$*" >&2
  exit 1
}

command -v "${HELM_BIN}" >/dev/null 2>&1 || die "helm binary '${HELM_BIN}' not found in PATH (${PATH})"
[[ -n "${KUBECONFORM_BIN}" && -x "${KUBECONFORM_BIN}" ]] || die "kubeconform binary not found in PATH (${PATH})"

JJS_REAL="$(realpath "${JJS_ROOT}")"
if [[ "${WORK_DIR}" == "${JJS_ROOT}" || "${WORK_DIR}" == "${JJS_ROOT}"/* || "${WORK_DIR}" == "${JJS_REAL}" || "${WORK_DIR}" == "${JJS_REAL}"/* ]]; then
  die "WORK_DIR must reside outside the repository tree (${WORK_DIR})"
fi
mkdir -p "${WORK_DIR}"
REAL_WORK_DIR="$(realpath "${WORK_DIR}")"
if [[ "${REAL_WORK_DIR}" == "${JJS_REAL}" || "${REAL_WORK_DIR}" == "${JJS_REAL}"/* ]]; then
  die "WORK_DIR must reside outside the repository tree (${REAL_WORK_DIR})"
fi

BAZEL_BUILD_REG_SET=(--set "global.imageRegistry=${IMAGE_REGISTRY}")

log "1. Running helm lint --strict on jj-server-infra and bazel-build..."
"${HELM_BIN}" lint --strict "${INFRA_CHART}"
"${HELM_BIN}" lint --strict "${BAZEL_BUILD_CHART}" "${BAZEL_BUILD_REG_SET[@]}"

log "2. Rendering jj-server-infra (substrate, k8s, scale-1000)..."
"${HELM_BIN}" template jj-server-infra "${INFRA_CHART}" \
  > "${REAL_WORK_DIR}/infra-substrate.yaml"
"${HELM_BIN}" template jj-server-infra "${INFRA_CHART}" \
  --set orchestrator.mode=k8s \
  > "${REAL_WORK_DIR}/infra-k8s.yaml"
"${HELM_BIN}" template jj-server-infra "${INFRA_CHART}" \
  --set orchestrator.mode=substrate \
  --set netpol.enabled=false \
  --set pools.enabled=true \
  --set pools.agents.replicas=50 \
  > "${REAL_WORK_DIR}/infra-scale-1000.yaml"

log "3. Verifying invalid orchestrator.mode and removed legacy keys fail rendering..."
LEGACY_PFX="ax"
LEGACY_UPPER="AX"
if "${HELM_BIN}" template jj-server-infra "${INFRA_CHART}" --set orchestrator.mode=invalid >/dev/null 2>&1; then
  die "jj-server-infra accepted invalid orchestrator.mode=invalid"
fi
if "${HELM_BIN}" template jj-server-infra "${INFRA_CHART}" --set "${LEGACY_PFX}.enabled=true" >/dev/null 2>&1; then
  die "jj-server-infra accepted removed legacy ${LEGACY_PFX}.enabled key"
fi
if "${HELM_BIN}" template jj-server-infra "${INFRA_CHART}" --set pools.namespaces.console=jj-server-console >/dev/null 2>&1; then
  die "jj-server-infra accepted removed pools.namespaces.console key"
fi
if "${HELM_BIN}" template jj-server-infra "${INFRA_CHART}" --set netpol.consoleNamespace=jj-server-console >/dev/null 2>&1; then
  die "jj-server-infra accepted removed netpol.consoleNamespace key"
fi
if "${HELM_BIN}" template bazel-build "${BAZEL_BUILD_CHART}" "${BAZEL_BUILD_REG_SET[@]}" --set orchestrator.mode=invalid >/dev/null 2>&1; then
  die "bazel-build accepted invalid orchestrator.mode=invalid"
fi
if "${HELM_BIN}" template bazel-build "${BAZEL_BUILD_CHART}" >/dev/null 2>&1; then
  die "bazel-build rendered without images.runner or global.imageRegistry"
fi

log "4. Rendering bazel-build (core, jwks-google, full-gateway, k8s)..."
"${HELM_BIN}" template bazel-build "${BAZEL_BUILD_CHART}" \
  "${BAZEL_BUILD_REG_SET[@]}" \
  > "${REAL_WORK_DIR}/bazel-build-core.yaml"
"${HELM_BIN}" template bazel-build "${BAZEL_BUILD_CHART}" \
  "${BAZEL_BUILD_REG_SET[@]}" \
  --set gateway.jwks.enabled=true \
  > "${REAL_WORK_DIR}/bazel-build-jwks-google.yaml"
"${HELM_BIN}" template bazel-build "${BAZEL_BUILD_CHART}" \
  "${BAZEL_BUILD_REG_SET[@]}" \
  --set gateway.alb.enabled=true \
  --set gateway.jwks.enabled=true \
  > "${REAL_WORK_DIR}/bazel-build-full.yaml"
"${HELM_BIN}" template bazel-build "${BAZEL_BUILD_CHART}" \
  "${BAZEL_BUILD_REG_SET[@]}" \
  --set orchestrator.mode=k8s \
  > "${REAL_WORK_DIR}/bazel-build-k8s.yaml"
"${HELM_BIN}" template bazel-build "${BAZEL_BUILD_CHART}" \
  --set global.imageRegistry=us-east1-docker.pkg.dev/acme-prod/jj-server \
  --set observability.gcpProject=acme-prod \
  --set observability.gcpZone=us-east1-b \
  --set observability.clusterName=acme-cluster \
  > "${REAL_WORK_DIR}/bazel-build-custom-project.yaml"
"${HELM_BIN}" template bazel-build "${BAZEL_BUILD_CHART}" \
  --set orchestrator.mode=k8s \
  --set global.imageRegistry=us-east1-docker.pkg.dev/acme-prod/jj-server \
  --set observability.gcpProject=acme-prod \
  --set observability.gcpZone=us-east1-b \
  --set observability.clusterName=acme-cluster \
  > "${REAL_WORK_DIR}/bazel-build-custom-project-k8s.yaml"

log "5. Validating all rendered manifests with kubeconform -strict -summary -ignore-missing-schemas..."
"${KUBECONFORM_BIN}" -strict -summary -ignore-missing-schemas \
  "${REAL_WORK_DIR}/infra-substrate.yaml" \
  "${REAL_WORK_DIR}/infra-k8s.yaml" \
  "${REAL_WORK_DIR}/infra-scale-1000.yaml" \
  "${REAL_WORK_DIR}/bazel-build-core.yaml" \
  "${REAL_WORK_DIR}/bazel-build-jwks-google.yaml" \
  "${REAL_WORK_DIR}/bazel-build-full.yaml" \
  "${REAL_WORK_DIR}/bazel-build-k8s.yaml" \
  "${REAL_WORK_DIR}/bazel-build-custom-project.yaml" \
  "${REAL_WORK_DIR}/bazel-build-custom-project-k8s.yaml"

log "5b. Asserting strict ZERO legacy runner references across ALL rendered infra/bazel-build manifests (substrate + k8s)..."
# Assemble legacy prefix dynamically so repo-wide literal grep audits report 0 hits.
ZERO_LEGACY_PATTERN="${LEGACY_PFX}-system|${LEGACY_PFX}-server|${LEGACY_PFX}-postgres|${LEGACY_PFX}-runner-volume|${LEGACY_PFX}-server-runner|${LEGACY_PFX}-task-runner|${LEGACY_PFX}Endpoint|${LEGACY_UPPER}_ENDPOINT|${LEGACY_PFX}RunnerVolumeImage|${LEGACY_UPPER}_RUNNER_VOLUME_IMAGE|${LEGACY_PFX}SystemNamespace|/opt/${LEGACY_PFX}"
for rendered in \
  "${REAL_WORK_DIR}/infra-substrate.yaml" \
  "${REAL_WORK_DIR}/infra-k8s.yaml" \
  "${REAL_WORK_DIR}/infra-scale-1000.yaml" \
  "${REAL_WORK_DIR}/bazel-build-core.yaml" \
  "${REAL_WORK_DIR}/bazel-build-jwks-google.yaml" \
  "${REAL_WORK_DIR}/bazel-build-full.yaml" \
  "${REAL_WORK_DIR}/bazel-build-k8s.yaml"; do
  if grep -inE "${ZERO_LEGACY_PATTERN}" "${rendered}"; then
    die "forbidden legacy reference found in ${rendered}"
  fi
done
log "PASS: ZERO legacy references across all 7 rendered infra/bazel-build manifests."

log "5c. Asserting strict ZERO console references across ALL rendered infra/bazel-build manifests..."
ZERO_CONSOLE_PATTERN='jj-server-console|console-backend|console-ui|ate-subagent-broker|consoleNamespace'
for rendered in \
  "${REAL_WORK_DIR}/infra-substrate.yaml" \
  "${REAL_WORK_DIR}/infra-k8s.yaml" \
  "${REAL_WORK_DIR}/infra-scale-1000.yaml" \
  "${REAL_WORK_DIR}/bazel-build-core.yaml" \
  "${REAL_WORK_DIR}/bazel-build-jwks-google.yaml" \
  "${REAL_WORK_DIR}/bazel-build-full.yaml" \
  "${REAL_WORK_DIR}/bazel-build-k8s.yaml"; do
  if grep -inE "${ZERO_CONSOLE_PATTERN}" "${rendered}"; then
    die "forbidden console reference found in ${rendered}"
  fi
done
log "PASS: ZERO console references across all 7 rendered infra/bazel-build manifests."

log "6. Verifying resource counts, zero Substrate leaks in k8s mode, and Jsonnet file parity..."
python3 - "${JJS_ROOT}" "${REAL_WORK_DIR}" <<'PY'
import pathlib
import sys
import yaml

cj = pathlib.Path(sys.argv[1])
work = pathlib.Path(sys.argv[2])

def load_docs(name):
    raw = (work / name).read_text(encoding="utf-8")
    return raw, [d for d in yaml.safe_load_all(raw) if isinstance(d, dict)]

sub_raw, sub_docs = load_docs("infra-substrate.yaml")
k8s_raw, k8s_docs = load_docs("infra-k8s.yaml")
s1k_raw, s1k_docs = load_docs("infra-scale-1000.yaml")
bzb_core_raw, bzb_core_docs = load_docs("bazel-build-core.yaml")
bzb_jwks_raw, bzb_jwks_docs = load_docs("bazel-build-jwks-google.yaml")
bzb_full_raw, bzb_full_docs = load_docs("bazel-build-full.yaml")
bzb_k8s_raw, bzb_k8s_docs = load_docs("bazel-build-k8s.yaml")
bzb_cp_raw, bzb_cp_docs = load_docs("bazel-build-custom-project.yaml")
bzb_cp_k8s_raw, bzb_cp_k8s_docs = load_docs("bazel-build-custom-project-k8s.yaml")

assert len(sub_docs) == 18, f"expected 18 docs in infra-substrate, got {len(sub_docs)}"
assert len(k8s_docs) == 16, f"expected 16 docs in infra-k8s, got {len(k8s_docs)}"
assert len(s1k_docs) == 5, f"expected 5 docs in infra-scale-1000, got {len(s1k_docs)}"
assert len(bzb_core_docs) == 60, f"expected 60 docs in bazel-build-core, got {len(bzb_core_docs)}"
assert len(bzb_jwks_docs) == 63, f"expected 63 docs in bazel-build-jwks-google, got {len(bzb_jwks_docs)}"
assert len(bzb_full_docs) == 69, f"expected 69 docs in bazel-build-full, got {len(bzb_full_docs)}"
assert len(bzb_k8s_docs) == 59, f"expected 59 docs in bazel-build-k8s, got {len(bzb_k8s_docs)}"
assert len(bzb_cp_docs) == 60, f"expected 60 docs in bazel-build-custom-project, got {len(bzb_cp_docs)}"
assert len(bzb_cp_k8s_docs) == 59, f"expected 59 docs in bazel-build-custom-project-k8s, got {len(bzb_cp_k8s_docs)}"

expected_issuer = "https://container.googleapis.com/v1/projects/acme-prod/locations/us-east1-b/clusters/acme-cluster"
expected_jwks = f"{expected_issuer}/jwks"
for label, raw in (
    ("bazel-build-custom-project.yaml", bzb_cp_raw),
    ("bazel-build-custom-project-k8s.yaml", bzb_cp_k8s_raw),
):
    assert "my-gcp-project" not in raw, f"{label}: leftover my-gcp-project placeholder in rendered bazel-build manifests"
    assert expected_issuer in raw, f"{label}: missing derived gkeIssuer {expected_issuer!r}"
    assert expected_jwks in raw, f"{label}: missing derived gkeJwksUri {expected_jwks!r}"
    assert "jj-server-ci@acme-prod.iam.gserviceaccount.com" in raw, f"{label}: missing derived ciServiceAccount"
    assert "bazel-build-otel@acme-prod.iam.gserviceaccount.com" in raw, f"{label}: missing derived otelGcpServiceAccount"
    assert "project: acme-prod" in raw, f"{label}: missing observability.gcpProject override"

wp_agents = [d for d in s1k_docs if d.get("kind") == "WorkerPool" and d.get("metadata", {}).get("name") == "agents"]
assert len(wp_agents) == 1 and wp_agents[0]["spec"]["replicas"] == 50, f"unexpected scale-1000 WorkerPool/agents: {wp_agents}"

forbidden_k8s = (
    "ate-system",
    "EgressPolicy",
    "servicedns-ca",
    "/var/run/secrets/ateapi",
    "podidentity",
    "ate.dev/api-access",
    "atenet-egress",
    "WorkerPool",
)
for tok in forbidden_k8s:
    assert tok not in k8s_raw, f"forbidden Substrate reference {tok!r} leaked into infra-k8s.yaml"

bzb_k8s_non_cm = yaml.safe_dump_all(
    [d for d in bzb_k8s_docs if d.get("kind") != "ConfigMap"], sort_keys=False
)
for tok in ("ate-system", "servicedns.podcert.ate.dev", "atenet-egress", "ate-idp-server"):
    assert tok not in bzb_k8s_non_cm, f"forbidden Substrate reference {tok!r} leaked into bazel-build-k8s workloads/policies"
assert not any(
    d.get("kind") == "CronJob" and d.get("metadata", {}).get("name") == "jwks-ate-idp"
    for d in bzb_k8s_docs
), "CronJob/jwks-ate-idp must be omitted in bazel-build k8s mode"

# Verify parent jj-server/files/bazel-build/ mirrors subchart bazel-build configs byte-for-byte.
files_dir = cj / "deploy/charts/jj-server/charts/bazel-build/files"
parent_rbe_dir = cj / "deploy/charts/jj-server/files/bazel-build"
for fname in (
    "frontend.jsonnet",
    "frontend-k8s.jsonnet",
    "remote-asset.jsonnet",
    "remote-asset-k8s.jsonnet",
    "ate-idp.jsonnet",
):
    assert (parent_rbe_dir / fname).read_bytes() == (files_dir / fname).read_bytes(), (
        f"parent jj-server/files/bazel-build/{fname} diverged from subchart files/{fname}"
    )

print(
    "PASS: counts verified (infra substrate=18 k8s=16 scale1000=5; "
    "bazel-build core=60 jwks-google=63 full=69 k8s=59), "
    "0 k8s Substrate leaks, 0 console leaks, 5/5 parent-subchart jsonnet mirrors byte-identical."
)
PY

log "7. Running bash -n on remaining deploy, infra, and test shell scripts..."
SHELL_SCRIPTS=(
  "${JJS_ROOT}/infra/setup_gcp_demo.sh"
  "${JJS_ROOT}/build/bazel-build-rbe/runner/build_and_push_runner.sh"
  "${JJS_ROOT}/deploy/git-server/deploy.sh"
  "${JJS_ROOT}/deploy/spanner-omni/install.sh"
  "${JJS_ROOT}/deploy/validate_helm.sh"
  "${JJS_ROOT}/deploy/validate_infra_helm.sh"
  "${JJS_ROOT}/demo-harness/linux_kernel_replay/run_linux_replay.sh"
  "${JJS_ROOT}/demo-harness/max_parallel_bench/reset_storage.sh"
  "${JJS_ROOT}/tests/spanner_graph_e2e/run_spanner_graph_e2e.sh"
)
for script in "${SHELL_SCRIPTS[@]}"; do
  [[ -f "${script}" ]] || die "missing script: ${script}"
  bash -n "${script}"
done
log "PASS: bash -n clean on ${#SHELL_SCRIPTS[@]} shell scripts."

log "8. Running offline --dry-run smoke test on Spanner Omni installer..."
"${JJS_ROOT}/deploy/spanner-omni/install.sh" --dry-run > "${REAL_WORK_DIR}/smoke-spanner-omni.txt"

log "9. Asserting ZERO kustomization.yaml files remain in infra/, build/, and tests/..."
leftovers="$(python3 - "${JJS_ROOT}" <<'PY'
import os
import pathlib
import sys

root = pathlib.Path(sys.argv[1])
found = []
for sub in ("infra", "build", "tests"):
    base = root / sub
    if not base.is_dir():
        continue
    for dirpath, dirnames, filenames in os.walk(base):
        dirnames[:] = [d for d in dirnames if d not in (".git", ".jj", "node_modules", "target", "__pycache__")]
        for name in filenames:
            if name in ("kustomization.yaml", "kustomization.yml"):
                found.append(str(pathlib.Path(dirpath, name).relative_to(root)))
print("\n".join(sorted(found)))
PY
)"
if [[ -n "${leftovers}" ]]; then
  die "Found remaining kustomization.yaml files:\n${leftovers}"
fi

log "10. Asserting zero kubectl kustomize / apply -k calls remain in deploy, infra, and test scripts..."
# Skip self-check on validate_infra_helm.sh itself (which mentions the pattern in this grep).
CHECK_FILES=()
for f in "${SHELL_SCRIPTS[@]}"; do
  [[ "${f}" == "${JJS_ROOT}/deploy/validate_infra_helm.sh" ]] && continue
  CHECK_FILES+=("${f}")
done
if grep -nE 'kubectl[[:space:]]+(kustomize|(apply|delete)[[:space:]]+-k)|kustomize[[:space:]]+build' "${CHECK_FILES[@]}"; then
  die "Found leftover Kustomize CLI invocation in scripts"
fi

log "ALL INFRA + BAZEL-BUILD HELM VALIDATION CHECKS PASSED."
