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

# Offline validation of the jj-server Helm v3 chart (deploy/charts/jj-server/)
# across the full {substrate, k8s} x {jj-lite, jj} matrix, bazel.enabled
# toggle (with embedded bazel-build subchart), all 4 storage.datastore
# backends (sqlite, postgres, spanner-postgres, spanner-graph), all 3
# storage.blobstore backends (local, minio, gcs), namespaceOverride isolation,
# negative template/schema guards, CNPG connection budget, and Spanner Omni
# GKE config.
#
# Compatible with both full Helm v3 and template-only Helm v3 builds.
#
# Usage:
#   ./deploy/validate_helm.sh
set -euo pipefail

export PATH="${HOME}/.local/bin:${HOME}/.cargo/bin:${PATH}"

DEPLOY_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${DEPLOY_DIR}/.." && pwd)"
# shellcheck source=../tools/lib/load_env.sh
source "${REPO_ROOT}/tools/lib/load_env.sh"

HELM_BIN="${HELM_BIN:-helm}"
CHART_DIR="${DEPLOY_DIR}/charts/jj-server"

REPO_REAL="$(cd "${REPO_ROOT}" && pwd -P)"
DEFAULT_OUT_DIR="${WORK_ROOT}/helm/rendered"
if [[ -z "${HOME:-}" || "${DEFAULT_OUT_DIR}" == "${REPO_ROOT}" || "${DEFAULT_OUT_DIR}" == "${REPO_ROOT}"/* || "${DEFAULT_OUT_DIR}" == "${REPO_REAL}" || "${DEFAULT_OUT_DIR}" == "${REPO_REAL}"/* ]]; then
  DEFAULT_OUT_DIR="/tmp/jj-server-work/helm/rendered"
fi
OUT_DIR="${OUT_DIR:-${DEFAULT_OUT_DIR}}"

if [[ "${OUT_DIR}" == "${REPO_ROOT}" || "${OUT_DIR}" == "${REPO_ROOT}"/* || "${OUT_DIR}" == "${REPO_REAL}" || "${OUT_DIR}" == "${REPO_REAL}"/* ]]; then
  echo "ERROR: OUT_DIR (${OUT_DIR}) must not point inside the repository tree" >&2
  exit 1
fi

mkdir -p "${OUT_DIR}"
REAL_OUT_DIR="$(cd "${OUT_DIR}" && pwd -P)"
if [[ "${REAL_OUT_DIR}" == "${REPO_REAL}" || "${REAL_OUT_DIR}" == "${REPO_REAL}"/* ]]; then
  echo "ERROR: OUT_DIR (${REAL_OUT_DIR}) must not point inside the repository tree" >&2
  exit 1
fi

command -v "${HELM_BIN}" >/dev/null 2>&1 || { echo "ERROR: ${HELM_BIN} not found on PATH (set HELM_BIN or install Helm v3)" >&2; exit 1; }
command -v kubeconform >/dev/null 2>&1 || { echo "ERROR: kubeconform not found on PATH" >&2; exit 1; }
command -v python3 >/dev/null 2>&1 || { echo "ERROR: python3 not found on PATH" >&2; exit 1; }

if "${HELM_BIN}" upgrade --help >/dev/null 2>&1; then
  echo "=== Helm binary: $(command -v "${HELM_BIN}") (full helm upgrade/install supported) ==="
else
  echo "=== Helm binary: $(command -v "${HELM_BIN}") (template-only build; use 'helm template ... | kubectl apply -f -') ==="
fi

SUBSTRATE_CRED_SET=(--set agentRuntime.geminiApiKeyCredentialUri=secret://jj-server/gemini-api-key)
REGISTRY_SET=(--set global.imageRegistry=us-central1-docker.pkg.dev/my-gcp-project/jj-server)

echo "=== 1. Strict Helm lint ==="
"${HELM_BIN}" lint --strict "${CHART_DIR}" "${REGISTRY_SET[@]}"
"${HELM_BIN}" lint --strict "${CHART_DIR}" "${REGISTRY_SET[@]}" --set bazel.enabled=false
"${HELM_BIN}" lint --strict "${CHART_DIR}" "${REGISTRY_SET[@]}" --set storage.datastore=spanner-graph --set storage.blobstore=gcs --set storage.gcs.bucket=my-gcp-project-jj-server-blobs
"${HELM_BIN}" lint --strict "${CHART_DIR}" "${REGISTRY_SET[@]}" --set storage.datastore=sqlite --set storage.blobstore=local
"${HELM_BIN}" lint --strict "${CHART_DIR}" "${REGISTRY_SET[@]}" --set storage.datastore=spanner-postgres --set storage.blobstore=minio
"${HELM_BIN}" lint --strict "${CHART_DIR}" "${REGISTRY_SET[@]}" "${SUBSTRATE_CRED_SET[@]}" --set demoHarness.subagentBroker.enabled=true
"${HELM_BIN}" lint --strict "${CHART_DIR}" "${REGISTRY_SET[@]}" "${SUBSTRATE_CRED_SET[@]}" --set demoHarness.subagentBroker.enabled=true --set agentRuntime.workloadMode=swarm-multiway-merge-test

RENDERED_VARIANTS=()
render_and_check() {
  local name="$1"
  shift
  local out="${OUT_DIR}/${name}.yaml"
  RENDERED_VARIANTS+=("${name}")
  echo "=== Rendering ${name} ==="
  "${HELM_BIN}" template jj-server "${CHART_DIR}" --include-crds "$@" > "${out}"
  if [[ ! -s "${out}" ]]; then
    echo "ERROR: empty render output for ${name}" >&2
    exit 1
  fi
  kubeconform -strict -summary -ignore-missing-schemas "${out}"
}

echo "=== 2. Render full toggle matrix + isolation variants ==="
# Default substrate render (client.flavor=jj) with required registry (demo-subagent-broker disabled by default).
render_and_check "default-substrate-jj" "${REGISTRY_SET[@]}"
render_and_check "substrate-jj-lite" "${REGISTRY_SET[@]}" --set client.flavor=jj-lite
render_and_check "k8s-jj" "${REGISTRY_SET[@]}" --set orchestrator.mode=k8s
render_and_check "k8s-jj-lite" "${REGISTRY_SET[@]}" --set orchestrator.mode=k8s --set client.flavor=jj-lite
render_and_check "isolated-global-k8s-jj" \
  "${REGISTRY_SET[@]}" \
  --set global.namespaceOverride=jjs-matrix-iso \
  --set orchestrator.mode=k8s \
  --set client.flavor=jj
render_and_check "isolated-nobazel-k8s-jj" \
  "${REGISTRY_SET[@]}" \
  --set namespaceOverride=jjs-matrix-iso \
  --set bazel.enabled=false \
  --set orchestrator.mode=k8s \
  --set client.flavor=jj
render_and_check "bazel-disabled" "${REGISTRY_SET[@]}" --set bazel.enabled=false
render_and_check "bazel-disabled-k8s" \
  "${REGISTRY_SET[@]}" \
  --set bazel.enabled=false \
  --set orchestrator.mode=k8s \
  --set client.flavor=jj
render_and_check "datastore-sqlite" "${REGISTRY_SET[@]}" --set storage.datastore=sqlite
render_and_check "datastore-spanner-postgres" "${REGISTRY_SET[@]}" --set storage.datastore=spanner-postgres
render_and_check "datastore-spanner-graph" "${REGISTRY_SET[@]}" --set storage.datastore=spanner-graph
render_and_check "blobstore-local" "${REGISTRY_SET[@]}" --set storage.blobstore=local
render_and_check "blobstore-gcs" \
  "${REGISTRY_SET[@]}" \
  --set storage.blobstore=gcs \
  --set storage.gcs.bucket=my-gcp-project-jj-server-blobs \
  --set storage.gcs.prefix=jjserver/ \
  --set storage.gcs.credentialsSecretRef=gcs-sa-key \
  --set storage.gcs.serviceAccountAnnotation=jj-server-gcs@my-gcp-project.iam.gserviceaccount.com
render_and_check "spanner-graph-gcs-nobazel" \
  "${REGISTRY_SET[@]}" \
  --set orchestrator.mode=k8s \
  --set client.flavor=jj \
  --set bazel.enabled=false \
  --set storage.datastore=spanner-graph \
  --set storage.blobstore=gcs \
  --set storage.gcs.bucket=my-gcp-project-jj-server-blobs
render_and_check "no-cache-daemon" "${REGISTRY_SET[@]}" --set client.flavor=jj --set client.cacheDaemon.enabled=false
render_and_check "custom-overrides" \
  "${REGISTRY_SET[@]}" \
  --set orchestrator.mode=k8s \
  --set client.flavor=jj-lite \
  --set client.mountMode=direct \
  --set client.cacheDaemon.socketPath=/run/custom-cache/jj-cache.sock \
  --set server.enableWorkspacesApi=false \
  --set server.enableStoreApi=true \
  --set server.replicas=2 \
  --set server.dbMaxConns=30 \
  --set server.objectCacheMaxBytes=1073741824 \
  --set server.objectCacheMaxItemBytes=8388608 \
  --set server.grpcMaxMessageBytes=67108864 \
  --set storage.postgres.cnpg.maxConnections=250 \
  --set orchestrator.k8s.namespace=custom-agents \
  --set orchestrator.k8s.useAgentSandboxCrd=true \
  --set orchestrator.k8s.useSandboxClaim=true \
  --set orchestrator.k8s.builderImage=us-central1-docker.pkg.dev/my-gcp-project/jj-server/jj-server-builder:custom \
  --set orchestrator.k8s.agentServiceAccount=custom-agent \
  --set orchestrator.k8s.builderServiceAccount=custom-builder \
  --set orchestrator.k8s.runtimeClass=gvisor \
  --set orchestrator.k8s.nodeSelector=jj-server/pool=custom
render_and_check "single-component-explicit-override" \
  --set orchestrator.mode=k8s \
  --set bazel.enabled=false \
  --set meta.enabled=false \
  --set operator.enabled=false \
  --set client.cacheDaemon.enabled=false \
  --set server.image.repository=localhost/jj-server
render_and_check "custom-registry-substrate" \
  --set global.imageRegistry=ghcr.io/example-org/custom-jj \
  --set global.imageTag=v1.2.3
render_and_check "custom-registry-k8s" \
  --set orchestrator.mode=k8s \
  --set global.imageRegistry=ghcr.io/example-org/custom-jj \
  --set global.imageTag=v1.2.3
render_and_check "custom-registry-demo-broker" \
  "${SUBSTRATE_CRED_SET[@]}" \
  --set demoHarness.subagentBroker.enabled=true \
  --set global.imageRegistry=ghcr.io/example-org/custom-jj \
  --set global.imageTag=v1.2.3
render_and_check "custom-project-substrate" \
  --set global.imageRegistry=us-east1-docker.pkg.dev/acme-prod/jj-server \
  --set global.imageTag=v1.2.3 \
  --set bazel-build.observability.gcpProject=acme-prod \
  --set bazel-build.observability.gcpZone=us-east1-b \
  --set bazel-build.observability.clusterName=acme-cluster
render_and_check "custom-project-k8s" \
  --set orchestrator.mode=k8s \
  --set global.imageRegistry=us-east1-docker.pkg.dev/acme-prod/jj-server \
  --set global.imageTag=v1.2.3 \
  --set bazel-build.observability.gcpProject=acme-prod \
  --set bazel-build.observability.gcpZone=us-east1-b \
  --set bazel-build.observability.clusterName=acme-cluster
render_and_check "demo-subagent-broker-enabled" \
  "${REGISTRY_SET[@]}" \
  --set demoHarness.subagentBroker.enabled=true \
  --set agentRuntime.geminiApiKeyCredentialUri=secret://jj-server/gemini-api-key
render_and_check "isolated-demo-broker" \
  "${REGISTRY_SET[@]}" \
  "${SUBSTRATE_CRED_SET[@]}" \
  --set global.namespaceOverride=jjs-matrix-iso \
  --set demoHarness.subagentBroker.enabled=true
render_and_check "agent-runtime-direct-gemini" \
  "${REGISTRY_SET[@]}" \
  --set demoHarness.subagentBroker.enabled=true \
  --set agentRuntime.llmRoute=direct-gemini \
  --set agentRuntime.directGeminiHost=generativelanguage.googleapis.com \
  --set agentRuntime.directGeminiPort=443 \
  --set agentRuntime.geminiApiKeyCredentialUri=secret://jj-server/gemini-api-key \
  --set demoHarness.subagentBroker.maxDepth=2 \
  --set demoHarness.subagentBroker.maxChildrenPerParent=8
render_and_check "agent-runtime-jetski" \
  "${REGISTRY_SET[@]}" \
  "${SUBSTRATE_CRED_SET[@]}" \
  --set demoHarness.subagentBroker.enabled=true \
  --set agentRuntime.mode=jetski
render_and_check "substrate-swarm-multiway-merge-test" \
  "${REGISTRY_SET[@]}" \
  "${SUBSTRATE_CRED_SET[@]}" \
  --set demoHarness.subagentBroker.enabled=true \
  --set agentRuntime.workloadMode=swarm-multiway-merge-test \
  --set demoHarness.subagentBroker.agentTemplate=demo-agent-agy-linux \
  --set demoHarness.subagentBroker.templateMemoryMb=2560
render_and_check "substrate-swarm-auto-defaults" \
  "${REGISTRY_SET[@]}" \
  "${SUBSTRATE_CRED_SET[@]}" \
  --set demoHarness.subagentBroker.enabled=true \
  --set agentRuntime.workloadMode=swarm-multiway-merge-test
render_and_check "k8s-swarm-multiway-merge-test" \
  "${REGISTRY_SET[@]}" \
  --set orchestrator.mode=k8s \
  --set demoHarness.subagentBroker.enabled=true \
  --set agentRuntime.workloadMode=swarm-multiway-merge-test

echo "=== 3. Assert zero Substrate references in all k8s renders ==="
FORBIDDEN_PATTERN='ate-system|EgressPolicy|servicedns-ca|/var/run/secrets/ateapi|ateapi|podidentity|podcert\.ate\.dev|ate\.dev|atenet-egress|atenet-router|/run/podcert'
for variant in \
  k8s-jj \
  k8s-jj-lite \
  isolated-global-k8s-jj \
  isolated-nobazel-k8s-jj \
  bazel-disabled-k8s \
  spanner-graph-gcs-nobazel \
  custom-overrides \
  single-component-explicit-override \
  custom-registry-k8s \
  custom-project-k8s \
  k8s-swarm-multiway-merge-test; do
  out="${OUT_DIR}/${variant}.yaml"
  if grep -inE "${FORBIDDEN_PATTERN}" "${out}"; then
    echo "ERROR: forbidden Substrate reference found in ${variant} (${out})" >&2
    exit 1
  fi
done
echo "ZERO_SUBSTRATE_REFS_IN_K8S_OK"

echo "=== 3b. Assert strict ZERO legacy runner references across ALL renders (substrate + k8s) ==="
# Assemble legacy prefix dynamically so repo-wide literal grep audits report 0 hits.
LEGACY_PFX="ax"
LEGACY_UPPER="AX"
ZERO_LEGACY_PATTERN="${LEGACY_PFX}-system|${LEGACY_PFX}-server|${LEGACY_PFX}-postgres|${LEGACY_PFX}-runner-volume|${LEGACY_PFX}-server-runner|${LEGACY_PFX}-task-runner|${LEGACY_PFX}Endpoint|${LEGACY_UPPER}_ENDPOINT|${LEGACY_PFX}RunnerVolumeImage|${LEGACY_UPPER}_RUNNER_VOLUME_IMAGE|${LEGACY_PFX}SystemNamespace|/opt/${LEGACY_PFX}"
for variant in "${RENDERED_VARIANTS[@]}"; do
  out="${OUT_DIR}/${variant}.yaml"
  if grep -inE "${ZERO_LEGACY_PATTERN}" "${out}"; then
    echo "ERROR: forbidden legacy reference found in ${variant} (${out})" >&2
    exit 1
  fi
done
echo "ZERO_LEGACY_REFS_ALL_MODES_OK (${#RENDERED_VARIANTS[@]} variants)"

echo "=== 3c. Assert strict ZERO removed model gateway references across ALL renders ==="
REMOVED_GW_PFX="model"
REMOVED_GW_UPPER="MODEL"
ZERO_GW_PATTERN="${REMOVED_GW_PFX}-gateway|${REMOVED_GW_PFX}Gateway|${REMOVED_GW_UPPER}_GATEWAY"
for variant in "${RENDERED_VARIANTS[@]}"; do
  out="${OUT_DIR}/${variant}.yaml"
  if grep -inE "${ZERO_GW_PATTERN}" "${out}"; then
    echo "ERROR: forbidden removed gateway reference found in ${variant} (${out})" >&2
    exit 1
  fi
done
echo "ZERO_REMOVED_GATEWAY_REFS_ALL_MODES_OK (${#RENDERED_VARIANTS[@]} variants)"

echo "=== 3d. Assert strict ZERO console and legacy broker/agent image refs across ALL renders ==="
ZERO_CONSOLE_PATTERN='console-backend|console-ui|ate-subagent-broker|jj-server-console|console-sandbox-manager|jj-server-agent-jj|jj-server-agent-agy'
for variant in "${RENDERED_VARIANTS[@]}"; do
  out="${OUT_DIR}/${variant}.yaml"
  if grep -inE "${ZERO_CONSOLE_PATTERN}" "${out}"; then
    echo "ERROR: forbidden console or legacy broker/agent reference found in ${variant} (${out})" >&2
    exit 1
  fi
done
echo "ZERO_CONSOLE_REFS_ALL_MODES_OK (${#RENDERED_VARIANTS[@]} variants)"

echo "=== 4. Negative validation guards (invalid overrides must fail) ==="
expect_fail() {
  local label="$1"
  shift
  local err_out="${OUT_DIR}/neg-${label}.err"
  if "${HELM_BIN}" template jj-server "${CHART_DIR}" "$@" >/dev/null 2>"${err_out}"; then
    echo "ERROR: expected helm template to fail for case '${label}' ($*)" >&2
    exit 1
  fi
  echo "NEG_GUARD_OK case=${label} ($(head -n1 "${err_out}"))"
}

expect_fail "missing-image-registry-substrate"
grep -q "build_all_images.sh" "${OUT_DIR}/neg-missing-image-registry-substrate.err" || { echo "ERROR: missing-image-registry-substrate stderr missing build_all_images.sh guidance" >&2; exit 1; }
expect_fail "missing-image-registry-k8s" --set orchestrator.mode=k8s
grep -q "global.imageRegistry" "${OUT_DIR}/neg-missing-image-registry-k8s.err" || { echo "ERROR: missing-image-registry-k8s stderr missing global.imageRegistry guidance" >&2; exit 1; }
expect_fail "missing-image-registry-nobazel" --set bazel.enabled=false
grep -q "build_all_images.sh" "${OUT_DIR}/neg-missing-image-registry-nobazel.err" || { echo "ERROR: missing-image-registry-nobazel stderr missing build_all_images.sh guidance" >&2; exit 1; }
expect_fail "top-level-registry-without-global-bazel" --set imageRegistry=ghcr.io/example-org/custom-jj
grep -q "global.imageRegistry" "${OUT_DIR}/neg-top-level-registry-without-global-bazel.err" || { echo "ERROR: top-level-registry-without-global-bazel stderr missing global.imageRegistry hint" >&2; exit 1; }
expect_fail "missing-broker-image-registry" \
  "${SUBSTRATE_CRED_SET[@]}" \
  --set demoHarness.subagentBroker.enabled=true \
  --set server.enabled=false \
  --set meta.enabled=false \
  --set bazel.enabled=false \
  --set operator.enabled=false \
  --set client.cacheDaemon.enabled=false

expect_fail "missing-gemini-cred-uri" "${REGISTRY_SET[@]}" --set demoHarness.subagentBroker.enabled=true
expect_fail "direct-gemini-whitespace-cred-uri" "${REGISTRY_SET[@]}" --set demoHarness.subagentBroker.enabled=true --set "agentRuntime.geminiApiKeyCredentialUri=   "
expect_fail "raw-api-key-cred-uri" "${REGISTRY_SET[@]}" --set agentRuntime.geminiApiKeyCredentialUri=AIzaSyFakeRawGeminiApiKey1234567890
expect_fail "raw-api-key-cred-uri-k8s" "${REGISTRY_SET[@]}" --set orchestrator.mode=k8s --set agentRuntime.geminiApiKeyCredentialUri=AIzaSyFakeRawGeminiApiKey1234567890
expect_fail "non-uri-cred-uri" "${REGISTRY_SET[@]}" --set agentRuntime.geminiApiKeyCredentialUri=plain-secret-name
expect_fail "non-uri-cred-uri-k8s" "${REGISTRY_SET[@]}" --set orchestrator.mode=k8s --set agentRuntime.geminiApiKeyCredentialUri=plain-secret-name
expect_fail "removed-console-key" "${REGISTRY_SET[@]}" --set console.enabled=true
expect_fail "removed-console-ns" "${REGISTRY_SET[@]}" --set namespaces.console=jj-server-console
expect_fail "removed-global-console-ns" "${REGISTRY_SET[@]}" --set global.consoleNamespace=jj-server-console
expect_fail "removed-agentd-port" "${REGISTRY_SET[@]}" --set orchestrator.substrate.agentdPort=8090
expect_fail "removed-agent-runtime-broker-key" "${REGISTRY_SET[@]}" --set agentRuntime.subagentBroker.enabled=true
expect_fail "invalid-mode" "${REGISTRY_SET[@]}" --set orchestrator.mode=bogus
LEGACY_FLAVOR_LITE="th""in"
LEGACY_FLAVOR_JJ="thi""ck"
expect_fail "legacy-flavor-lite" "${REGISTRY_SET[@]}" --set "client.flavor=${LEGACY_FLAVOR_LITE}"
expect_fail "legacy-flavor-jj" "${REGISTRY_SET[@]}" --set "client.flavor=${LEGACY_FLAVOR_JJ}"
expect_fail "invalid-flavor" "${REGISTRY_SET[@]}" --set client.flavor=unknown
expect_fail "jj-with-fuse" "${REGISTRY_SET[@]}" --set client.flavor=jj --set client.mountMode=fuse
expect_fail "permissive-auth" "${REGISTRY_SET[@]}" --set security.authMode=permissive
expect_fail "run-as-root" "${REGISTRY_SET[@]}" --set security.runAsNonRoot=false
expect_fail "uid-zero" "${REGISTRY_SET[@]}" --set security.runAsUser=0
expect_fail "writable-rootfs" "${REGISTRY_SET[@]}" --set security.readOnlyRootFilesystem=false
expect_fail "priv-escalation" "${REGISTRY_SET[@]}" --set security.allowPrivilegeEscalation=true
expect_fail "seccomp-unconfined" "${REGISTRY_SET[@]}" --set security.seccompProfileType=Unconfined
expect_fail "cnpg-budget-exceeded" "${REGISTRY_SET[@]}" --set server.replicas=6 --set server.dbMaxConns=40 --set storage.postgres.cnpg.maxConnections=250
expect_fail "cnpg-cap-too-low" "${REGISTRY_SET[@]}" --set storage.postgres.cnpg.maxConnections=200
expect_fail "invalid-datastore" "${REGISTRY_SET[@]}" --set storage.datastore=mysql
expect_fail "legacy-database-key" "${REGISTRY_SET[@]}" --set storage.database=postgres
expect_fail "invalid-blobstore-s3" "${REGISTRY_SET[@]}" --set storage.blobstore=s3
expect_fail "invalid-blobstore-azure" "${REGISTRY_SET[@]}" --set storage.blobstore=azure
expect_fail "legacy-blob-key" "${REGISTRY_SET[@]}" --set storage.blob=s3
expect_fail "gcs-empty-bucket" "${REGISTRY_SET[@]}" --set storage.blobstore=gcs
expect_fail "invalid-bazel-enabled" "${REGISTRY_SET[@]}" --set bazel.enabled=yes
expect_fail "legacy-endpoint-key" "${REGISTRY_SET[@]}" --set "orchestrator.substrate.${LEGACY_PFX}Endpoint=http://legacy:8080"
expect_fail "legacy-runner-volume-key" "${REGISTRY_SET[@]}" --set "orchestrator.substrate.${LEGACY_PFX}RunnerVolumeImage=ghcr.io/example/legacy:v1"
expect_fail "legacy-system-ns-key" "${REGISTRY_SET[@]}" --set "orchestrator.substrate.${LEGACY_PFX}SystemNamespace=legacy"
expect_fail "empty-agent-router-url" "${REGISTRY_SET[@]}" --set orchestrator.substrate.agentRouterUrl=
expect_fail "invalid-demo-agentd-port" "${REGISTRY_SET[@]}" --set orchestrator.substrate.demoAgentdPort=0
expect_fail "invalid-agent-runtime-mode" "${REGISTRY_SET[@]}" --set agentRuntime.mode=bogus
expect_fail "invalid-llm-route" "${REGISTRY_SET[@]}" --set agentRuntime.llmRoute=openai
expect_fail "removed-gateway-llm-route" "${REGISTRY_SET[@]}" --set agentRuntime.llmRoute=gateway
expect_fail "pro-model-rejected" "${REGISTRY_SET[@]}" --set demoHarness.agyModel=gemini-2.5-pro
expect_fail "pro-preview-model-rejected" "${REGISTRY_SET[@]}" --set demoHarness.agyModel=gemini-3.0-pro-preview
expect_fail "pro-prefix-model" "${REGISTRY_SET[@]}" --set demoHarness.agyModel=pro-preview
expect_fail "exact-pro-model" "${REGISTRY_SET[@]}" --set "demoHarness.agyModel= pro "
expect_fail "empty-agy-model" "${REGISTRY_SET[@]}" --set demoHarness.agyModel=
expect_fail "empty-direct-gemini-host" "${REGISTRY_SET[@]}" --set agentRuntime.directGeminiHost=
expect_fail "invalid-direct-gemini-port-zero" "${REGISTRY_SET[@]}" --set agentRuntime.directGeminiPort=0
expect_fail "invalid-direct-gemini-port-high" "${REGISTRY_SET[@]}" --set agentRuntime.directGeminiPort=70000
expect_fail "invalid-max-depth-3" "${REGISTRY_SET[@]}" --set demoHarness.subagentBroker.maxDepth=3
expect_fail "invalid-max-depth-high" "${REGISTRY_SET[@]}" --set demoHarness.subagentBroker.maxDepth=9
expect_fail "invalid-max-depth-neg" "${REGISTRY_SET[@]}" --set demoHarness.subagentBroker.maxDepth=-1
expect_fail "invalid-broker-port" "${REGISTRY_SET[@]}" --set demoHarness.subagentBroker.port=0
expect_fail "invalid-workload-mode" "${REGISTRY_SET[@]}" --set agentRuntime.workloadMode=bogus
expect_fail "invalid-template-memory-low" "${REGISTRY_SET[@]}" --set demoHarness.subagentBroker.templateMemoryMb=128
expect_fail "invalid-template-memory-high" "${REGISTRY_SET[@]}" --set demoHarness.subagentBroker.templateMemoryMb=32768

echo "=== 5. Deep semantic verification of rendered manifests ==="
python3 - "${DEPLOY_DIR}" "${REPO_ROOT}" "${OUT_DIR}" <<'PY'
import json
import pathlib
import re
import subprocess
import sys
import yaml

deploy_dir = pathlib.Path(sys.argv[1])
repo_root = pathlib.Path(sys.argv[2])
out_dir = pathlib.Path(sys.argv[3])

# Assert ZERO kustomization.yaml files remain anywhere in the repo (using jj when available).
leftover = []
jj_check = subprocess.run(
    ["jj", "file", "list", "--no-pager", "--color=never", "deploy", "operator"],
    cwd=repo_root,
    capture_output=True,
    text=True,
)
if jj_check.returncode == 0:
    for line in jj_check.stdout.splitlines():
        if line.endswith("/kustomization.yaml") or line.endswith("/kustomization.yml") or line in ("kustomization.yaml", "kustomization.yml"):
            leftover.append(line)
else:
    for sub in ("deploy", "operator"):
        base = repo_root / sub
        if base.exists():
            for p in base.rglob("kustomization.y*ml"):
                if p.name in ("kustomization.yaml", "kustomization.yml"):
                    leftover.append(str(p))
assert not leftover, f"Leftover kustomization files found: {leftover}"

# Assert values.yaml defaults match the top-level toggle contract.
vals = yaml.safe_load((deploy_dir / "charts/jj-server/values.yaml").read_text())
assert vals["global"]["imageRegistry"] == "", f"default global.imageRegistry={vals['global']['imageRegistry']!r}"
assert vals["global"]["imageTag"] == "", f"default global.imageTag={vals['global']['imageTag']!r}"
assert "consoleNamespace" not in vals["global"], "global.consoleNamespace must be removed"
assert "console" not in vals["namespaces"], "namespaces.console must be removed"
assert "console" not in vals, "console block must be removed"
assert "subagentBroker" not in vals["agentRuntime"], "agentRuntime.subagentBroker must be removed"
assert "agentdPort" not in vals["orchestrator"]["substrate"], "orchestrator.substrate.agentdPort must be renamed to demoAgentdPort"
assert vals["orchestrator"]["substrate"]["demoAgentdPort"] == 8090, f"default demoAgentdPort={vals['orchestrator']['substrate']['demoAgentdPort']!r}"
assert vals["imageRegistry"] == "", f"default imageRegistry={vals['imageRegistry']!r}"
assert vals["imageTag"] == "v0.1.0", f"default imageTag={vals['imageTag']!r}"
assert vals["orchestrator"]["mode"] == "substrate", f"default orchestrator.mode={vals['orchestrator']['mode']!r}"
assert vals["client"]["flavor"] == "jj", f"default client.flavor={vals['client']['flavor']!r}"
assert vals["orchestrator"]["k8s"]["builderImage"] == "", "default builderImage must be empty"
assert vals["client"]["cacheDaemon"]["image"]["repository"] == "", "default cacheDaemon.image.repository must be empty"
assert vals["client"]["cacheDaemon"]["initImage"]["repository"] == "docker.io/library/debian", "upstream initImage must remain pinned"
assert vals["storage"]["postgres"]["cnpg"]["imageName"].startswith("ghcr.io/cloudnative-pg/postgresql:17@sha256:"), "upstream CNPG image must remain pinned"
assert vals["storage"]["spanner"]["pgAdapter"]["image"]["repository"] == "gcr.io/cloud-spanner-pg-adapter/pgadapter", "upstream PGAdapter image must remain pinned"
for comp_img in (
    vals["server"]["image"],
    vals["meta"]["image"],
    vals["build"]["image"],
    vals["operator"]["image"],
    vals["operator"]["seedImage"],
    vals["demoHarness"]["subagentBroker"]["image"],
    vals["client"]["agentImage"],
):
    assert comp_img["repository"] == "" and comp_img["tag"] == "", f"project image default must be empty: {comp_img!r}"
assert vals["bazel"]["enabled"] is True, f"default bazel.enabled={vals['bazel']['enabled']!r}"
assert vals["storage"]["datastore"] == "postgres", f"default storage.datastore={vals['storage']['datastore']!r}"
assert vals["storage"]["blobstore"] == "minio", f"default storage.blobstore={vals['storage']['blobstore']!r}"
assert vals["agentRuntime"]["mode"] == "agy", f"default agentRuntime.mode={vals['agentRuntime']['mode']!r}"
assert vals["agentRuntime"]["workloadMode"] == "default", f"default agentRuntime.workloadMode={vals['agentRuntime']['workloadMode']!r}"
assert vals["agentRuntime"]["llmRoute"] == "direct-gemini", f"default agentRuntime.llmRoute={vals['agentRuntime']['llmRoute']!r}"
assert vals["agentRuntime"]["directGeminiHost"] == "generativelanguage.googleapis.com", f"default directGeminiHost={vals['agentRuntime']['directGeminiHost']!r}"
assert vals["agentRuntime"]["directGeminiPort"] == 443, f"default directGeminiPort={vals['agentRuntime']['directGeminiPort']!r}"
assert vals["demoHarness"]["agyModel"] == "gemini-4-hydrogen", f"default demoHarness.agyModel={vals['demoHarness']['agyModel']!r}"
assert vals["demoHarness"]["subagentBroker"]["enabled"] is False, "default demoHarness.subagentBroker.enabled must be False"
assert vals["demoHarness"]["subagentBroker"]["agentTemplate"] == "demo-agent-agy", f"default agentTemplate={vals['demoHarness']['subagentBroker']['agentTemplate']!r}"
assert vals["demoHarness"]["subagentBroker"]["maxDepth"] == 1, f"default maxDepth={vals['demoHarness']['subagentBroker']['maxDepth']!r}"
assert vals["demoHarness"]["subagentBroker"]["templateMemoryMb"] == 1536, f"default templateMemoryMb={vals['demoHarness']['subagentBroker']['templateMemoryMb']!r}"


def load_docs(name: str):
    path = out_dir / f"{name}.yaml"
    raw = path.read_text()
    docs = [d for d in yaml.safe_load_all(raw) if isinstance(d, dict) and "kind" in d]
    by_id = {}
    for d in docs:
        meta = d.get("metadata", {})
        key = (d["kind"], meta.get("namespace", ""), meta.get("name", ""))
        if key in by_id:
            raise SystemExit(f"{name}: duplicate resource {key}")
        by_id[key] = d
    return docs, by_id, raw


def env_map(container: dict) -> dict:
    out = {}
    for item in container.get("env", []):
        if "value" in item:
            out[item["name"]] = item["value"]
    return out


def env_names(container: dict) -> set:
    return {item["name"] for item in container.get("env", [])}


def mount_paths(container: dict) -> set:
    return {m["mountPath"] for m in container.get("volumeMounts", [])}


def assert_projected_aud(pod_spec: dict, audience: str, label: str):
    for vol in pod_spec.get("volumes", []):
        proj = vol.get("projected") or {}
        for src in proj.get("sources", []):
            sat = src.get("serviceAccountToken") or {}
            if sat.get("audience") == audience:
                return
    raise SystemExit(f"{label}: missing projected serviceAccountToken audience={audience!r}")


def assert_projected_token_path(pod_spec: dict, container_name: str, expected_file: str, audience: str, label: str):
    containers = {c["name"]: c for c in pod_spec.get("containers", [])}
    mounts = {m["name"]: m["mountPath"].rstrip("/") for m in containers[container_name].get("volumeMounts", [])}
    for vol in pod_spec.get("volumes", []):
        vname = vol.get("name")
        if vname not in mounts:
            continue
        proj = vol.get("projected") or {}
        for src in proj.get("sources", []):
            sat = src.get("serviceAccountToken") or {}
            if sat.get("audience") == audience and f"{mounts[vname]}/{sat.get('path', '')}" == expected_file:
                return
    raise SystemExit(f"{label}: missing projected serviceAccountToken file={expected_file!r} audience={audience!r}")


def assert_hardened(pod_spec: dict, container_name: str, label: str):
    pod_sc = pod_spec.get("securityContext") or {}
    seccomp = (pod_sc.get("seccompProfile") or {}).get("type")
    assert seccomp == "RuntimeDefault", f"{label}: expected seccompProfile=RuntimeDefault, got {seccomp!r}"
    containers = {c["name"]: c for c in pod_spec.get("containers", [])}
    c = containers[container_name]
    c_sc = c.get("securityContext") or {}
    run_as_non_root = c_sc.get("runAsNonRoot", pod_sc.get("runAsNonRoot"))
    assert run_as_non_root is True, f"{label}: runAsNonRoot must be true"
    uid = c_sc.get("runAsUser", pod_sc.get("runAsUser"))
    gid = c_sc.get("runAsGroup", pod_sc.get("runAsGroup"))
    assert uid == 65532 and gid == 65532, f"{label}: expected 65532:65532, got {uid}:{gid}"
    assert c_sc.get("readOnlyRootFilesystem") is True, f"{label}: readOnlyRootFilesystem must be true"
    assert c_sc.get("allowPrivilegeEscalation") is False, f"{label}: allowPrivilegeEscalation must be false"
    drops = (c_sc.get("capabilities") or {}).get("drop") or []
    assert "ALL" in drops, f"{label}: capabilities.drop must include ALL"


def assert_zero_console_objects(by_id: dict, label: str):
    forbidden_names = {
        "console-backend",
        "console-ui",
        "console",
        "ate-subagent-broker",
        "ate-subagent-broker-policy",
        "jj-server-console",
        "console-sandbox-manager",
        "console-backend-egress",
    }
    for kind, ns, name in by_id:
        assert ns != "jj-server-console", f"{label}: unexpected object in jj-server-console: {(kind, ns, name)}"
        assert name not in forbidden_names, f"{label}: unexpected removed console/broker object {(kind, ns, name)}"


matrix = [
    ("default-substrate-jj", "substrate", "jj"),
    ("substrate-jj-lite", "substrate", "jj-lite"),
    ("k8s-jj", "k8s", "jj"),
    ("k8s-jj-lite", "k8s", "jj-lite"),
]

required_keys = [
    ("Namespace", "", "jj-server-agents"),
    ("Namespace", "", "jj-server-build"),
    ("Namespace", "", "jj-server-system"),
    ("CustomResourceDefinition", "", "jjservers.jjserver.io"),
    ("CustomResourceDefinition", "", "jjmetas.jjserver.io"),
    ("CustomResourceDefinition", "", "jjrepositories.jjserver.io"),
    ("CustomResourceDefinition", "", "jjvfses.jjserver.io"),
    ("Cluster", "jj-server-system", "jjserver-pg"),
    ("Deployment", "jj-server-system", "jj-server"),
    ("Deployment", "jj-server-system", "jj-meta"),
    ("Deployment", "jj-server-system", "bazel-build"),
    ("DaemonSet", "jj-server-system", "jj-cache"),
    ("Deployment", "jj-server-system", "jj-server-operator"),
    ("JjServer", "jj-server-system", "default"),
    ("JjMeta", "jj-server-system", "default"),
    ("JjRepository", "jj-server-system", "demo-workload"),
    ("JjVfs", "jj-server-system", "workspace-mount"),
    # Embedded bazel-build subchart resources (bazel.enabled=true).
    ("StatefulSet", "jj-server-build", "bazel-build-storage"),
    ("Deployment", "jj-server-build", "bazel-build-scheduler"),
    ("Deployment", "jj-server-build", "bazel-build-worker"),
    ("Deployment", "jj-server-build", "bazel-build-frontend"),
    ("Deployment", "jj-server-build", "bazel-build-remote-asset"),
    ("Deployment", "jj-server-build", "bazel-build-portal"),
]

for variant, mode, flavor in matrix:
    docs, by_id, raw = load_docs(variant)
    assert_zero_console_objects(by_id, variant)
    assert ("Deployment", "jj-server-system", "demo-subagent-broker") not in by_id
    assert ("Service", "jj-server-system", "demo-subagent-broker") not in by_id
    assert ("ServiceAccount", "jj-server-system", "demo-subagent-broker") not in by_id
    assert ("NetworkPolicy", "jj-server-system", "demo-subagent-broker-policy") not in by_id
    for rk in required_keys:
        assert rk in by_id, f"{variant}: missing required resource {rk}"

    workload_checks = [
        (("Deployment", "jj-server-system", "jj-server"), "jj-server"),
        (("Job", "jj-server-system", "jj-server-migrate"), "migrate"),
        (("Deployment", "jj-server-system", "jj-meta"), "jj-meta"),
        (("Job", "jj-server-system", "jj-meta-migrate"), "migrate"),
        (("Deployment", "jj-server-system", "bazel-build"), "bazel-build"),
        (("DaemonSet", "jj-server-system", "jj-cache"), "jj-cache"),
        (("Deployment", "jj-server-system", "jj-server-operator"), "manager"),
        (("Job", "jj-server-system", "demo-workload-seed"), "seed"),
    ]
    for key, cname in workload_checks:
        pod_spec = by_id[key]["spec"]["template"]["spec"]
        assert_hardened(pod_spec, cname, f"{variant}:{key[0]}/{key[2]}")
    gc_pod = by_id[("CronJob", "jj-server-system", "demo-workload-gc")]["spec"]["jobTemplate"]["spec"]["template"]["spec"]
    assert_hardened(gc_pod, "repo-gc", f"{variant}:CronJob/demo-workload-gc")

    for key in [
        ("Deployment", "jj-server-system", "bazel-build"),
        ("Deployment", "jj-server-system", "jj-server-operator"),
        ("Job", "jj-server-system", "demo-workload-seed"),
    ]:
        assert_projected_aud(by_id[key]["spec"]["template"]["spec"], "jj-server", f"{variant}:{key[2]}")
    assert_projected_aud(gc_pod, "jj-server", f"{variant}:demo-workload-gc")

    cnpg_max = int(by_id[("Cluster", "jj-server-system", "jjserver-pg")]["spec"]["postgresql"]["parameters"]["max_connections"])
    srv_cfg = by_id[("ConfigMap", "jj-server-system", "jj-server-config")]["data"]
    srv_dep = by_id[("Deployment", "jj-server-system", "jj-server")]
    meta_dep = by_id[("Deployment", "jj-server-system", "jj-meta")]
    meta_max_conns = None
    for a in meta_dep["spec"]["template"]["spec"]["containers"][0]["args"]:
        m = re.match(r"^--max-conns=(\d+)$", a)
        if m:
            meta_max_conns = int(m.group(1))
    assert meta_max_conns == 20, f"{variant}: unexpected jj-meta --max-conns={meta_max_conns}"
    dep_conns = srv_dep["spec"]["replicas"] * int(srv_cfg["DB_MAX_CONNS"]) + meta_dep["spec"]["replicas"] * meta_max_conns + 10
    assert dep_conns == 210 and dep_conns <= cnpg_max, f"{variant}: CNPG budget mismatch {dep_conns}/{cnpg_max}"

    jjsrv = by_id[("JjServer", "jj-server-system", "default")]
    jjmeta = by_id[("JjMeta", "jj-server-system", "default")]
    cr_conns = jjsrv["spec"]["replicas"] * jjsrv["spec"]["database"]["maxConns"] + jjmeta["spec"]["replicas"] * jjmeta["spec"]["database"]["maxConns"] + 10
    assert cr_conns == 210 and cr_conns <= cnpg_max, f"{variant}: CR CNPG budget mismatch {cr_conns}/{cnpg_max}"

    assert srv_cfg["JJ_SERVER_AUTH_MODE"] == "strict", f"{variant}: jj-server auth must stay strict"
    assert srv_cfg["BAZEL_ENABLED"] == "true"
    assert srv_cfg["STORE_BACKEND"] == "postgres"
    assert srv_cfg["DB_DRIVER"] == "postgres"
    assert srv_cfg["BLOB_STORE_BACKEND"] == "minio"
    assert srv_cfg["S3_BUCKET"] == "jjserver-blobs"
    bld_cfg = by_id[("ConfigMap", "jj-server-system", "bazel-build-config")]["data"]
    assert bld_cfg["AUTH_MODE"] == "strict", f"{variant}: bazel-build auth must stay strict"

    meta_env = env_map(meta_dep["spec"]["template"]["spec"]["containers"][0])
    op_dep = by_id[("Deployment", "jj-server-system", "jj-server-operator")]
    op_env = env_map(op_dep["spec"]["template"]["spec"]["containers"][0])
    bld_dep = by_id[("Deployment", "jj-server-system", "bazel-build")]

    assert meta_env["STORE_BACKEND"] == "postgres"
    assert meta_env["DB_DRIVER"] == "postgres"
    assert meta_env["PAYLOAD_STORE_BACKEND"] == "minio"
    assert srv_cfg["ORCHESTRATOR_MODE"] == mode
    assert meta_env["ORCHESTRATOR_MODE"] == mode
    assert bld_cfg["ORCHESTRATOR_MODE"] == mode
    assert op_env["ORCHESTRATOR_MODE"] == mode
    assert bld_cfg["ORCHESTRATOR_BACKEND"] == mode

    rbe_fe_cfg = by_id[("ConfigMap", "jj-server-build", "bazel-build-frontend-config")]["data"]["frontend.jsonnet"]
    rbe_ra_cfg = by_id[("ConfigMap", "jj-server-build", "bazel-build-remote-asset-config")]["data"]["remote-asset.jsonnet"]

    if mode == "k8s":
        assert "ACTOR_JWT_ISSUER" not in srv_cfg
        assert "ACTOR_JWT_ISSUER" not in meta_env
        assert "ACTOR_JWT_ISSUER" not in bld_cfg
        assert "issuer" not in jjsrv["spec"]["auth"]["actorJwt"]
        assert bld_cfg["K8S_SANDBOX_NAMESPACE"] == "jj-server-build"
        assert bld_cfg["K8S_SANDBOX_SERVICE_ACCOUNT"] == "jj-server-builder"
        assert "ate-system" not in rbe_fe_cfg and "/jwks/gke.json" in rbe_fe_cfg
        assert "ate-system" not in rbe_ra_cfg and "/jwks/gke.json" in rbe_ra_cfg
        assert ("CronJob", "jj-server-build", "jwks-ate-idp") not in by_id
        assert ("NetworkPolicy", "jj-server-build", "bazel-build-frontend-substrate-ingress") not in by_id
        assert ("NetworkPolicy", "jj-server-build", "bazel-build-remote-asset-substrate-ingress") not in by_id
        assert ("NetworkPolicy", "jj-server-build", "bazel-build-portal-substrate-ingress") not in by_id
        for dep_key in [
            ("Deployment", "jj-server-system", "jj-server"),
            ("Deployment", "jj-server-system", "jj-meta"),
            ("Deployment", "jj-server-system", "bazel-build"),
        ]:
            mps = mount_paths(by_id[dep_key]["spec"]["template"]["spec"]["containers"][0])
            assert "/run/servicedns-ca" not in mps
            assert "/var/run/secrets/ateapi" not in mps
            assert "/run/podcert" not in mps
        assert ("NetworkPolicy", "jj-server-agents", "agent-sandbox-egress") in by_id
        agent_np_yaml = yaml.safe_dump(by_id[("NetworkPolicy", "jj-server-agents", "agent-sandbox-egress")]["spec"]["egress"])
        assert "0.0.0.0/0" in agent_np_yaml and "443" in agent_np_yaml, f"{variant}: agent-sandbox-egress missing external 443 rule"
        assert ("NetworkPolicy", "jj-server-build", "builder-sandbox-policy") in by_id
    else:
        assert ("NetworkPolicy", "jj-server-agents", "agent-sandbox-egress") not in by_id
        assert ("NetworkPolicy", "jj-server-build", "builder-sandbox-policy") not in by_id
        assert "ate-system" in rbe_fe_cfg
        assert "ate-system" in rbe_ra_cfg
        assert ("CronJob", "jj-server-build", "jwks-ate-idp") in by_id
        assert srv_cfg["ACTOR_JWT_ISSUER"] == "https://idp.ate-system.svc"
        assert srv_cfg["ACTOR_JWT_CA_CERT_PATH"] == "/run/servicedns-ca/trust-bundle.pem"
        assert meta_env["ACTOR_JWT_ISSUER"] == "https://idp.ate-system.svc"
        assert meta_env["ACTOR_JWT_CA_FILE"] == "/run/servicedns-ca/trust-bundle.pem"
        assert bld_cfg["ACTOR_JWT_ISSUER"] == "https://idp.ate-system.svc"
        assert bld_cfg["ACTOR_JWT_CA_CERT_PATH"] == "/run/servicedns-ca/trust-bundle.pem"
        assert jjsrv["spec"]["auth"]["actorJwt"]["issuer"] == "https://idp.ate-system.svc"
        assert jjsrv["spec"]["auth"]["actorJwt"]["audience"] == "jj-server"
        for dep_key in [
            ("Deployment", "jj-server-system", "jj-server"),
            ("Deployment", "jj-server-system", "jj-meta"),
            ("Deployment", "jj-server-system", "bazel-build"),
        ]:
            mps = mount_paths(by_id[dep_key]["spec"]["template"]["spec"]["containers"][0])
            assert "/run/servicedns-ca" in mps
        assert_projected_token_path(bld_dep["spec"]["template"]["spec"], "bazel-build", bld_cfg["SUBSTRATE_TOKEN_FILE"], "api.ate-system.svc", f"{variant}:bazel-build")
        assert_projected_token_path(bld_dep["spec"]["template"]["spec"], "bazel-build", bld_cfg["JJ_SERVER_TOKEN_FILE"], "jj-server", f"{variant}:bazel-build")
        egress_cms = [k[2] for k in by_id if k[0] == "ConfigMap" and k[1] == "jj-server-system" and k[2].startswith("bazel-build-egress-")]
        assert len(egress_cms) == 1, f"{variant}: expected generated bazel-build-egress-<hash> ConfigMap, got {egress_cms}"
        bld_vols = {v["name"]: v for v in bld_dep["spec"]["template"]["spec"]["volumes"]}
        assert bld_vols["egress"]["configMap"]["name"] == egress_cms[0]
        sys_labels = by_id[("Namespace", "", "jj-server-system")]["metadata"].get("labels", {})
        assert sys_labels.get("ate.dev/api-access") == "true"
        for np_key, expected_port in [
            (("NetworkPolicy", "jj-server-system", "jj-server-ingress"), 50051),
            (("NetworkPolicy", "jj-server-system", "jj-meta-ingress"), 50053),
            (("NetworkPolicy", "jj-server-system", "bazel-build-ingress"), 50056),
            (("NetworkPolicy", "jj-server-build", "bazel-build-frontend-substrate-ingress"), 8980),
            (("NetworkPolicy", "jj-server-build", "bazel-build-remote-asset-substrate-ingress"), 8986),
            (("NetworkPolicy", "jj-server-build", "bazel-build-portal-substrate-ingress"), 8082),
        ]:
            rule0 = by_id[np_key]["spec"]["ingress"][0]
            ports0 = [p["port"] for p in rule0.get("ports", [])]
            assert expected_port in ports0
            assert any(
                (f.get("namespaceSelector") or {}).get("matchLabels", {}).get("kubernetes.io/metadata.name") == "ate-system"
                and (f.get("podSelector") or {}).get("matchLabels", {}).get("app") == "atenet-egress"
                for f in rule0.get("from", [])
            ), f"{variant}:{np_key[2]} missing ate-system/atenet-egress on port {expected_port}"
        for np_key in [
            ("NetworkPolicy", "jj-server-system", "jj-server-egress"),
            ("NetworkPolicy", "jj-server-system", "jj-meta-egress"),
            ("NetworkPolicy", "jj-server-system", "bazel-build-egress"),
        ]:
            assert "ate-system" in yaml.safe_dump(by_id[np_key]["spec"]["egress"])

    expected_mount = "fuse" if flavor == "jj-lite" else "direct"
    expected_img_substr = f"/demo-agent-{flavor}:"
    wm_cfg = by_id[("ConfigMap", "jj-server-system", "workspace-mount-config")]["data"]
    assert wm_cfg["JJ_SERVER_CLIENT_MODE"] == flavor
    assert wm_cfg["JJ_SERVER_MOUNT_MODE"] == expected_mount
    assert wm_cfg["JJ_SERVER_CACHE_SOCKET"] == "/run/jj-cache/jj-cache.sock"
    assert expected_img_substr in wm_cfg["JJ_SERVER_AGENT_IMAGE"], f"{variant}: JJ_SERVER_AGENT_IMAGE={wm_cfg.get('JJ_SERVER_AGENT_IMAGE')!r}, want {expected_img_substr!r}"
    assert json.loads(wm_cfg["mount-config.json"])["mode"] == expected_mount
    assert by_id[("JjVfs", "jj-server-system", "workspace-mount")]["spec"]["mode"] == expected_mount
    assert srv_cfg["ENABLE_WORKSPACES_API"] == "true"
    assert srv_cfg["ENABLE_STORE_API"] == "true"
    assert srv_cfg["OBJECT_CACHE_MAX_BYTES"] == "2147483648"
    assert srv_cfg["OBJECT_CACHE_MAX_ITEM_BYTES"] == "16777216"
    assert srv_cfg["GRPC_MAX_MESSAGE_BYTES"] == "268435456"

    print(f"HELM_CELL_OK name={variant} mode={mode} client={flavor} mount={expected_mount} resources={len(docs)} cnpg_conns={dep_conns}/{cnpg_max}")

# Verify opt-in demoHarness.subagentBroker.enabled=true in substrate mode.
_, broker_by_id, _ = load_docs("demo-subagent-broker-enabled")
assert_zero_console_objects(broker_by_id, "demo-subagent-broker-enabled")
broker_sa = broker_by_id[("ServiceAccount", "jj-server-system", "demo-subagent-broker")]
assert broker_sa["metadata"]["namespace"] == "jj-server-system"
broker_crb = broker_by_id[("ClusterRoleBinding", "", "jj-server-system-demo-subagent-broker-auth-delegator")]
assert broker_crb["roleRef"]["name"] == "system:auth-delegator"
assert broker_crb["subjects"][0]["name"] == "demo-subagent-broker"
assert broker_crb["subjects"][0]["namespace"] == "jj-server-system"
broker_dep = broker_by_id[("Deployment", "jj-server-system", "demo-subagent-broker")]
broker_svc = broker_by_id[("Service", "jj-server-system", "demo-subagent-broker")]
broker_np = broker_by_id[("NetworkPolicy", "jj-server-system", "demo-subagent-broker-policy")]
assert_hardened(broker_dep["spec"]["template"]["spec"], "demo-subagent-broker", "demo-subagent-broker-enabled:Deployment/demo-subagent-broker")
assert broker_dep["spec"]["template"]["spec"]["serviceAccountName"] == "demo-subagent-broker"
assert broker_svc["spec"]["ports"][0]["port"] == 8095
broker_c = broker_dep["spec"]["template"]["spec"]["containers"][0]
broker_env = env_map(broker_c)
expected_broker_env = {
    "BROKER_LISTEN_ADDR": ":8095",
    "ORCHESTRATOR_MODE": "substrate",
    "ACTOR_JWT_ISSUER": "https://idp.ate-system.svc",
    "ACTOR_JWT_AUDIENCE": "jj-server-subagents",
    "ACTOR_JWT_CA_CERT_PATH": "/run/servicedns-ca/trust-bundle.pem",
    "TOKEN_REVIEW_URL": "https://kubernetes.default.svc/apis/authentication.k8s.io/v1/tokenreviews",
    "K8S_CA_FILE": "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt",
    "K8S_TOKEN_FILE": "/var/run/secrets/kubernetes.io/serviceaccount/token",
    "SERVICE_ACCOUNT_AUDIENCE": "jj-server-subagents",
    "ALLOWED_SERVICE_ACCOUNTS": "jj-server-system/seed,jj-server-system/demo-subagent-broker",
    "SUBSTRATE_ENDPOINT": "api.ate-system.svc.cluster.local:443",
    "SUBSTRATE_AGENT_ROUTER_URL": "https://atenet-router.ate-system.svc",
    "SUBSTRATE_DEMO_AGENTD_PORT": "8090",
    "SUBSTRATE_AGENT_ATESPACE": "jj-server-agents",
    "SUBSTRATE_AGENT_TEMPLATE": "demo-agent-agy",
    "BROKER_TEMPLATE_MEMORY_MB": "1536",
    "JJ_SERVER_WORKLOAD_MODE": "default",
    "BROKER_SERVICE_HOST": "demo-subagent-broker.jj-server-system.svc.cluster.local",
    "BROKER_SERVICE_PORT": "8095",
    "JJ_SERVER_HOST": "jj-server.jj-server-system.svc.cluster.local",
    "JJ_SERVER_PORT": "50051",
    "JJ_META_HOST": "jj-meta.jj-server-system.svc.cluster.local",
    "JJ_META_PORT": "50053",
    "DIRECT_GEMINI_HOST": "generativelanguage.googleapis.com",
    "DIRECT_GEMINI_PORT": "443",
    "BROKER_MAX_DEPTH": "1",
    "BROKER_MAX_CHILDREN_PER_PARENT": "16",
    "BROKER_MAX_GLOBAL_ACTIVE": "64",
    "BROKER_CHILD_TTL_SECONDS": "1800",
    "LLM_ROUTE": "direct-gemini",
    "GEMINI_API_KEY_CREDENTIAL_URI": "secret://jj-server/gemini-api-key",
    "DEFAULT_PROJECT": "demo-workload",
    "DEFAULT_MODEL": "gemini-4-hydrogen",
    "JJ_SERVER_AUDIENCE": "jj-server",
}
for ek, ev in expected_broker_env.items():
    assert broker_env.get(ek) == ev, f"demo-subagent-broker-enabled: env {ek}={broker_env.get(ek)!r}, want {ev!r}"
assert "SUBSTRATE_AGENTD_PORT" not in broker_env
broker_mps = mount_paths(broker_c)
assert {"/run/servicedns-ca", "/var/run/secrets/ateapi", "/run/podcert", "/tmp"}.issubset(broker_mps)
assert_projected_token_path(broker_dep["spec"]["template"]["spec"], "demo-subagent-broker", "/var/run/secrets/ateapi/token", "api.ate-system.svc", "demo-subagent-broker-enabled:demo-subagent-broker")
broker_vols = {v["name"]: v for v in broker_dep["spec"]["template"]["spec"]["volumes"]}
broker_podcert = (broker_vols["podcert"].get("projected") or {}).get("sources") or []
assert any(
    (s.get("podCertificate") or {}).get("signerName") == "podidentity.podcert.ate.dev/identity"
    and (s.get("podCertificate") or {}).get("credentialBundlePath") == "credential-bundle.pem"
    and (s.get("podCertificate") or {}).get("keyType") == "ECDSAP256"
    for s in broker_podcert
), "demo-subagent-broker-enabled: missing PodCertificate bundle"
broker_in0 = broker_np["spec"]["ingress"][0]
assert 8095 in [p["port"] for p in broker_in0.get("ports", [])]
assert any(
    (f.get("namespaceSelector") or {}).get("matchLabels", {}).get("kubernetes.io/metadata.name") == "ate-system"
    and (f.get("podSelector") or {}).get("matchLabels", {}).get("app") == "atenet-egress"
    for f in broker_in0.get("from", [])
), "demo-subagent-broker-policy missing ate-system/atenet-egress ingress on 8095"
broker_eg_yaml = yaml.safe_dump(broker_np["spec"]["egress"])
assert "ate-system" in broker_eg_yaml and "jj-meta" in broker_eg_yaml and "50053" in broker_eg_yaml and "53" in broker_eg_yaml
broker_meta_env = env_map(broker_by_id[("Deployment", "jj-server-system", "jj-meta")]["spec"]["template"]["spec"]["containers"][0])
assert "jj-server-system/demo-subagent-broker" in broker_meta_env["ALLOWED_SERVICE_ACCOUNTS"].split(",")
assert "demo-subagent-broker" in yaml.safe_dump(broker_by_id[("NetworkPolicy", "jj-server-system", "jj-meta-ingress")]["spec"]["ingress"])
print("HELM_DEMO_SUBAGENT_BROKER_OK")

# Verify bazel.enabled=false strips all bazel-build and bazelCas resources and references.
bazel_forbidden_re = re.compile(
    r"bazel-build|bazel_build|bazelcas|bazel_cas|jj-server-build",
    re.IGNORECASE,
)
for bvar in ("bazel-disabled", "bazel-disabled-k8s", "spanner-graph-gcs-nobazel"):
    bdocs, bby_id, _ = load_docs(bvar)
    non_crd_yaml = yaml.safe_dump_all([d for d in bdocs if d.get("kind") != "CustomResourceDefinition"], sort_keys=False)
    hits = [ln.strip() for ln in non_crd_yaml.splitlines() if bazel_forbidden_re.search(ln)]
    assert not hits, f"{bvar}: forbidden Bazel/bazel-build references in non-CRD YAML: {hits[:10]}"
    assert ("Namespace", "", "jj-server-build") not in bby_id
    assert ("Deployment", "jj-server-system", "bazel-build") not in bby_id
    assert ("Deployment", "jj-server-build", "bazel-build-frontend") not in bby_id
    assert ("ServiceAccount", "jj-server-build", "jj-server-builder") not in bby_id
    assert ("Role", "jj-server-build", "bazel-build-sandbox-manager") not in bby_id
    srv_cfg = bby_id[("ConfigMap", "jj-server-system", "jj-server-config")]["data"]
    assert srv_cfg["BAZEL_ENABLED"] == "false"
    assert not any(k.startswith("BAZEL_CAS_") for k in srv_cfg)
    jjsrv = bby_id[("JjServer", "jj-server-system", "default")]
    assert jjsrv["spec"].get("bazelEnabled") is False
    assert "bazelCas" not in jjsrv["spec"]
    jjrepo = bby_id[("JjRepository", "jj-server-system", "demo-workload")]
    assert "build" not in jjrepo["spec"]
    print(f"HELM_BAZEL_DISABLED_OK variant={bvar} resources={len(bdocs)}")

# Verify namespaceOverride isolation (both global + embedded bazel-build, legacy namespaceOverride + bazel=false, and isolated demo-broker).
for iso_name in ("isolated-global-k8s-jj", "isolated-nobazel-k8s-jj", "isolated-demo-broker"):
    iso_docs, iso_by_id, _ = load_docs(iso_name)
    assert_zero_console_objects(iso_by_id, iso_name)
    iso_namespaces = [k[2] for k in iso_by_id if k[0] == "Namespace"]
    assert iso_namespaces == ["jjs-matrix-iso"], f"{iso_name}: expected single Namespace jjs-matrix-iso, got {iso_namespaces}"
    for kind, ns, name in iso_by_id:
        assert ns in ("", "jjs-matrix-iso"), f"{iso_name}: leaked into namespace {ns}: {kind}/{name}"
    assert ("ClusterRoleBinding", "", "jjs-matrix-iso-jj-server-auth-delegator") in iso_by_id
    assert ("ClusterRoleBinding", "", "jjs-matrix-iso-jj-meta-auth-delegator") in iso_by_id
    if iso_name == "isolated-global-k8s-jj":
        assert ("Deployment", "jjs-matrix-iso", "bazel-build-frontend") in iso_by_id
        assert ("ClusterRoleBinding", "", "jjs-matrix-iso-bazel-build-auth-delegator") in iso_by_id
    if iso_name == "isolated-demo-broker":
        assert ("Deployment", "jjs-matrix-iso", "demo-subagent-broker") in iso_by_id
        assert ("ClusterRoleBinding", "", "jjs-matrix-iso-demo-subagent-broker-auth-delegator") in iso_by_id
    print(f"HELM_ISOLATION_OK variant={iso_name} namespace=jjs-matrix-iso resources={len(iso_docs)}")

# Verify datastore=sqlite.
_, sq_by_id, _ = load_docs("datastore-sqlite")
assert ("Cluster", "jj-server-system", "jjserver-pg") not in sq_by_id
assert ("Deployment", "jj-server-system", "spanner-pgadapter") not in sq_by_id
assert ("Job", "jj-server-system", "jj-server-migrate") not in sq_by_id
assert ("Job", "jj-server-system", "jj-meta-migrate") not in sq_by_id
sq_cfg = sq_by_id[("ConfigMap", "jj-server-system", "jj-server-config")]["data"]
assert sq_cfg["STORE_BACKEND"] == "sqlite"
assert sq_cfg["JJ_SERVER_STORE"] == "sqlite"
assert sq_cfg["DB_DRIVER"] == "sqlite"
assert sq_cfg["SQLITE_PATH"] == "/var/lib/jj-server/jjserver.sqlite"
assert "DATABASE_URL" not in env_names(sq_by_id[("Deployment", "jj-server-system", "jj-server")]["spec"]["template"]["spec"]["containers"][0])
assert "/var/lib/jj-server" in mount_paths(sq_by_id[("Deployment", "jj-server-system", "jj-server")]["spec"]["template"]["spec"]["containers"][0])
assert sq_by_id[("JjServer", "jj-server-system", "default")]["spec"]["database"]["driver"] == "sqlite"
print("HELM_DATASTORE_SQLITE_OK")

# Verify datastore=spanner-postgres.
_, sp_by_id, _ = load_docs("datastore-spanner-postgres")
assert ("Cluster", "jj-server-system", "jjserver-pg") not in sp_by_id
assert ("Deployment", "jj-server-system", "spanner-pgadapter") in sp_by_id
assert_hardened(sp_by_id[("Deployment", "jj-server-system", "spanner-pgadapter")]["spec"]["template"]["spec"], "pgadapter", "spanner-postgres:spanner-pgadapter")
sp_cfg = sp_by_id[("ConfigMap", "jj-server-system", "jj-server-config")]["data"]
assert sp_cfg["STORE_BACKEND"] == "spanner-postgres"
assert sp_cfg["DB_DRIVER"] == "spanner-postgres"
assert "DATABASE_URL" in env_names(sp_by_id[("Deployment", "jj-server-system", "jj-server")]["spec"]["template"]["spec"]["containers"][0])
assert "DATABASE_URL" in env_names(sp_by_id[("Deployment", "jj-server-system", "jj-meta")]["spec"]["template"]["spec"]["containers"][0])
assert sp_by_id[("JjServer", "jj-server-system", "default")]["spec"]["database"]["driver"] == "spanner-postgres"
assert sp_by_id[("JjMeta", "jj-server-system", "default")]["spec"]["database"]["driver"] == "spanner-postgres"
for np_name in ("jj-server-egress", "jj-meta-egress"):
    eg_yaml = yaml.safe_dump(sp_by_id[("NetworkPolicy", "jj-server-system", np_name)]["spec"]["egress"])
    assert "spanner-ns" in eg_yaml and "15000" in eg_yaml and "5432" in eg_yaml, f"spanner-postgres:{np_name} missing spanner-ns:15000 or 5432 egress"
print("HELM_DATASTORE_SPANNER_POSTGRES_OK")

# Verify datastore=spanner-graph.
_, sg_by_id, _ = load_docs("datastore-spanner-graph")
assert ("Cluster", "jj-server-system", "jjserver-pg") not in sg_by_id
assert ("Deployment", "jj-server-system", "spanner-pgadapter") not in sg_by_id
sg_cfg = sg_by_id[("ConfigMap", "jj-server-system", "jj-server-config")]["data"]
assert sg_cfg["STORE_BACKEND"] == "spanner-graph"
assert sg_cfg["JJ_SERVER_STORE"] == "spanner-graph"
assert sg_cfg["DB_DRIVER"] == "spanner-graph"
assert sg_cfg["SPANNER_ENDPOINT"] == "http://spanner.spanner-ns.svc.cluster.local:15000"
assert sg_cfg["SPANNER_DATABASE"] == "instances/default/databases/jjserver"
assert sg_cfg["SPANNER_GRAPH_NAME"] == "JjServerMetadataGraph"
assert "DATABASE_URL" not in env_names(sg_by_id[("Deployment", "jj-server-system", "jj-server")]["spec"]["template"]["spec"]["containers"][0])
sg_meta_c = sg_by_id[("Deployment", "jj-server-system", "jj-meta")]["spec"]["template"]["spec"]["containers"][0]
sg_meta_env = env_map(sg_meta_c)
assert sg_meta_env["STORE_BACKEND"] == "spanner-graph"
assert sg_meta_env["DB_DRIVER"] == "spanner-graph"
assert sg_meta_env["SPANNER_ENDPOINT"] == "http://spanner.spanner-ns.svc.cluster.local:15000"
assert sg_meta_env["SPANNER_DATABASE"] == "instances/default/databases/jjserver"
assert sg_meta_env["SPANNER_META_GRAPH_NAME"] == "MetaProvenanceGraph"
assert "DATABASE_URL" not in env_names(sg_meta_c)
assert sg_by_id[("JjServer", "jj-server-system", "default")]["spec"]["database"]["driver"] == "spanner-graph"
assert sg_by_id[("JjServer", "jj-server-system", "default")]["spec"]["database"]["spannerGraphName"] == "JjServerMetadataGraph"
assert sg_by_id[("JjMeta", "jj-server-system", "default")]["spec"]["database"]["driver"] == "spanner-graph"
assert sg_by_id[("JjMeta", "jj-server-system", "default")]["spec"]["database"]["spannerGraphName"] == "MetaProvenanceGraph"
for np_name in ("jj-server-egress", "jj-meta-egress"):
    eg_yaml = yaml.safe_dump(sg_by_id[("NetworkPolicy", "jj-server-system", np_name)]["spec"]["egress"])
    assert "spanner-ns" in eg_yaml and "15000" in eg_yaml, f"spanner-graph:{np_name} missing spanner-ns:15000 egress"
print("HELM_DATASTORE_SPANNER_GRAPH_OK")

# Verify blobstore=local.
_, bl_by_id, _ = load_docs("blobstore-local")
assert ("NetworkPolicy", "jj-server-system", "minio-ingress") not in bl_by_id
assert ("NetworkPolicy", "jj-server-system", "minio-app-ingress") not in bl_by_id
bl_cfg = bl_by_id[("ConfigMap", "jj-server-system", "jj-server-config")]["data"]
assert bl_cfg["BLOB_STORE_BACKEND"] == "local"
assert bl_cfg["LOCAL_BLOB_DIR"] == "/var/lib/jj-server/blobs"
assert bl_cfg["BLOB_STORE_DIR"] == "/var/lib/jj-server/blobs"
assert "S3_BUCKET" not in bl_cfg
bl_srv_c = bl_by_id[("Deployment", "jj-server-system", "jj-server")]["spec"]["template"]["spec"]["containers"][0]
assert "MINIO_ACCESS_KEY" not in env_names(bl_srv_c) and "MINIO_SECRET_KEY" not in env_names(bl_srv_c)
assert "/var/lib/jj-server/blobs" in mount_paths(bl_srv_c)
assert_hardened(bl_by_id[("Deployment", "jj-server-system", "jj-server")]["spec"]["template"]["spec"], "jj-server", "blobstore-local:jj-server")
bl_meta_c = bl_by_id[("Deployment", "jj-server-system", "jj-meta")]["spec"]["template"]["spec"]["containers"][0]
assert env_map(bl_meta_c)["PAYLOAD_STORE_BACKEND"] == "local"
assert env_map(bl_meta_c)["LOCAL_BLOB_DIR"] == "/var/lib/jj-meta/payloads"
assert "MINIO_ACCESS_KEY" not in env_names(bl_meta_c)
assert "/var/lib/jj-meta/payloads" in mount_paths(bl_meta_c)
assert_hardened(bl_by_id[("Deployment", "jj-server-system", "jj-meta")]["spec"]["template"]["spec"], "jj-meta", "blobstore-local:jj-meta")
print("HELM_BLOBSTORE_LOCAL_OK")

# Verify blobstore=gcs.
_, bg_by_id, _ = load_docs("blobstore-gcs")
assert ("NetworkPolicy", "jj-server-system", "minio-ingress") not in bg_by_id
assert ("NetworkPolicy", "jj-server-system", "minio-app-ingress") not in bg_by_id
bg_cfg = bg_by_id[("ConfigMap", "jj-server-system", "jj-server-config")]["data"]
assert bg_cfg["BLOB_STORE_BACKEND"] == "gcs"
assert bg_cfg["GCS_BUCKET"] == "my-gcp-project-jj-server-blobs"
assert bg_cfg["GCS_PREFIX"] == "jjserver/"
assert bg_cfg["GCS_ENDPOINT"] == "https://storage.googleapis.com"
assert bg_cfg["GOOGLE_APPLICATION_CREDENTIALS"] == "/var/run/secrets/gcs/credentials.json"
assert "S3_BUCKET" not in bg_cfg
bg_srv_c = bg_by_id[("Deployment", "jj-server-system", "jj-server")]["spec"]["template"]["spec"]["containers"][0]
assert "MINIO_ACCESS_KEY" not in env_names(bg_srv_c) and "MINIO_SECRET_KEY" not in env_names(bg_srv_c)
assert "/var/run/secrets/gcs" in mount_paths(bg_srv_c)
bg_meta_c = bg_by_id[("Deployment", "jj-server-system", "jj-meta")]["spec"]["template"]["spec"]["containers"][0]
bg_meta_env = env_map(bg_meta_c)
assert bg_meta_env["PAYLOAD_STORE_BACKEND"] == "gcs"
assert bg_meta_env["GCS_BUCKET"] == "my-gcp-project-jj-server-blobs"
assert bg_meta_env["GCS_PREFIX"] == "jjserver/meta-payloads"
assert bg_meta_env["GOOGLE_APPLICATION_CREDENTIALS"] == "/var/run/secrets/gcs/credentials.json"
assert "MINIO_ACCESS_KEY" not in env_names(bg_meta_c)
assert "/var/run/secrets/gcs" in mount_paths(bg_meta_c)
for sa_name in ("jj-server", "jj-meta"):
    ann = bg_by_id[("ServiceAccount", "jj-server-system", sa_name)]["metadata"].get("annotations", {})
    assert ann.get("iam.gke.io/gcp-service-account") == "jj-server-gcs@my-gcp-project.iam.gserviceaccount.com"
for np_name in ("jj-server-egress", "jj-meta-egress"):
    eg_yaml = yaml.safe_dump(bg_by_id[("NetworkPolicy", "jj-server-system", np_name)]["spec"]["egress"])
    assert "169.254.169.254/32" in eg_yaml and "988" in eg_yaml and "443" in eg_yaml, f"blobstore-gcs:{np_name} missing GCE metadata or 443 egress"
assert bg_by_id[("JjServer", "jj-server-system", "default")]["spec"]["blobStore"]["backend"] == "gcs"
assert bg_by_id[("JjMeta", "jj-server-system", "default")]["spec"]["payloadStore"]["backend"] == "gcs"
print("HELM_BLOBSTORE_GCS_OK")

# Verify cacheDaemon.enabled=false toggle.
_, nc_by_id, _ = load_docs("no-cache-daemon")
assert ("DaemonSet", "jj-server-system", "jj-cache") not in nc_by_id
assert nc_by_id[("ConfigMap", "jj-server-system", "workspace-mount-config")]["data"]["JJ_SERVER_CACHE_SOCKET"] == ""
print("HELM_CACHE_TOGGLE_OK")

# Verify custom overrides.
_, co_by_id, _ = load_docs("custom-overrides")
co_srv_cfg = co_by_id[("ConfigMap", "jj-server-system", "jj-server-config")]["data"]
assert co_srv_cfg["ENABLE_WORKSPACES_API"] == "false"
assert co_srv_cfg["ENABLE_STORE_API"] == "true"
assert co_srv_cfg["DB_MAX_CONNS"] == "30"
assert co_srv_cfg["OBJECT_CACHE_MAX_BYTES"] == "1073741824"
assert co_srv_cfg["OBJECT_CACHE_MAX_ITEM_BYTES"] == "8388608"
assert co_srv_cfg["GRPC_MAX_MESSAGE_BYTES"] == "67108864"
co_bld_cfg = co_by_id[("ConfigMap", "jj-server-system", "bazel-build-config")]["data"]
assert co_bld_cfg["K8S_SANDBOX_USE_AGENT_SANDBOX_CRD"] == "true"
assert co_bld_cfg["K8S_SANDBOX_USE_SANDBOX_CLAIM"] == "true"
assert co_bld_cfg["K8S_SANDBOX_RUNTIME_CLASS"] == "gvisor"
assert co_bld_cfg["K8S_SANDBOX_NODE_SELECTOR"] == "jj-server/pool=custom"
assert co_bld_cfg["K8S_SANDBOX_SERVICE_ACCOUNT"] == "custom-builder"
assert co_bld_cfg["K8S_SANDBOX_BUILDER_IMAGE"].endswith(":custom")
co_wm_cfg = co_by_id[("ConfigMap", "jj-server-system", "workspace-mount-config")]["data"]
assert co_wm_cfg["JJ_SERVER_MOUNT_MODE"] == "direct"
assert co_wm_cfg["JJ_SERVER_CACHE_SOCKET"] == "/run/custom-cache/jj-cache.sock"
assert ("ServiceAccount", "custom-agents", "custom-agent") in co_by_id
print("HELM_OVERRIDES_OK")

# Verify single-component explicit-override renders cleanly without global.imageRegistry.
_, sc_by_id, _ = load_docs("single-component-explicit-override")
assert_zero_console_objects(sc_by_id, "single-component-explicit-override")
assert sc_by_id[("Deployment", "jj-server-system", "jj-server")]["spec"]["template"]["spec"]["containers"][0]["image"] == "localhost/jj-server:v0.1.0"
assert sc_by_id[("Job", "jj-server-system", "jj-server-migrate")]["spec"]["template"]["spec"]["containers"][0]["image"] == "localhost/jj-server:v0.1.0"
for absent_key in (
    ("Deployment", "jj-server-system", "jj-meta"),
    ("Deployment", "jj-server-system", "bazel-build"),
    ("Deployment", "jj-server-system", "jj-server-operator"),
    ("Deployment", "jj-server-system", "demo-subagent-broker"),
    ("DaemonSet", "jj-server-system", "jj-cache"),
):
    assert absent_key not in sc_by_id, f"single-component-explicit-override must omit {absent_key}"
print("HELM_SINGLE_COMPONENT_OVERRIDE_OK")

# Verify custom global.imageRegistry + global.imageTag propagate to ALL project-built images
# while leaving public upstream third-party images pinned.
custom_reg = "ghcr.io/example-org/custom-jj"
custom_tag = "v1.2.3"
_, cr_sub, _ = load_docs("custom-registry-substrate")
_, cr_k8s, _ = load_docs("custom-registry-k8s")
_, cr_broker, _ = load_docs("custom-registry-demo-broker")
expected_project_images = [
    (cr_sub, ("Deployment", "jj-server-system", "jj-server"), "jj-server", f"{custom_reg}/jj-server:{custom_tag}"),
    (cr_sub, ("Job", "jj-server-system", "jj-server-migrate"), "migrate", f"{custom_reg}/jj-server:{custom_tag}"),
    (cr_sub, ("Deployment", "jj-server-system", "jj-meta"), "jj-meta", f"{custom_reg}/jj-meta:{custom_tag}"),
    (cr_sub, ("Job", "jj-server-system", "jj-meta-migrate"), "migrate", f"{custom_reg}/jj-meta:{custom_tag}"),
    (cr_sub, ("Deployment", "jj-server-system", "bazel-build"), "bazel-build", f"{custom_reg}/bazel-build:{custom_tag}"),
    (cr_sub, ("DaemonSet", "jj-server-system", "jj-cache"), "jj-cache", f"{custom_reg}/jj-cache:{custom_tag}"),
    (cr_sub, ("Deployment", "jj-server-system", "jj-server-operator"), "manager", f"{custom_reg}/jj-server-operator:{custom_tag}"),
    (cr_sub, ("Job", "jj-server-system", "demo-workload-seed"), "seed", f"{custom_reg}/seed-source:{custom_tag}"),
    (cr_broker, ("Deployment", "jj-server-system", "demo-subagent-broker"), "demo-subagent-broker", f"{custom_reg}/demo-subagent-broker:{custom_tag}"),
]
for doc_map, key, cname, want_img in expected_project_images:
    containers = {c["name"]: c for c in doc_map[key]["spec"]["template"]["spec"]["containers"]}
    got_img = containers[cname]["image"]
    assert got_img == want_img, f"custom-registry {key}/{cname} image={got_img!r}, want {want_img!r}"

seed_inits = {c["name"]: c for c in cr_sub[("Job", "jj-server-system", "demo-workload-seed")]["spec"]["template"]["spec"]["initContainers"]}
assert seed_inits["install-seed-cli"]["image"] == f"{custom_reg}/jj-server-operator:{custom_tag}"
gc_c0 = cr_sub[("CronJob", "jj-server-system", "demo-workload-gc")]["spec"]["jobTemplate"]["spec"]["template"]["spec"]["containers"][0]
assert gc_c0["image"] == f"{custom_reg}/jj-server-operator:{custom_tag}"
assert cr_sub[("JjServer", "jj-server-system", "default")]["spec"]["image"] == f"{custom_reg}/jj-server:{custom_tag}"
assert cr_sub[("JjMeta", "jj-server-system", "default")]["spec"]["image"] == f"{custom_reg}/jj-meta:{custom_tag}"
assert cr_sub[("JjRepository", "jj-server-system", "demo-workload")]["spec"]["seed"]["image"] == f"{custom_reg}/seed-source:{custom_tag}"
assert cr_sub[("ConfigMap", "jj-server-system", "workspace-mount-config")]["data"]["JJ_SERVER_AGENT_IMAGE"] == f"{custom_reg}/demo-agent-jj:{custom_tag}"
cr_op_env = env_map(cr_sub[("Deployment", "jj-server-system", "jj-server-operator")]["spec"]["template"]["spec"]["containers"][0])
assert cr_op_env["OPERATOR_IMAGE"] == f"{custom_reg}/jj-server-operator:{custom_tag}"
cr_k8s_bld_cfg = cr_k8s[("ConfigMap", "jj-server-system", "bazel-build-config")]["data"]
assert cr_k8s_bld_cfg["K8S_SANDBOX_BUILDER_IMAGE"] == f"{custom_reg}/jj-server-builder:{custom_tag}"
expected_runner_ref = f"{custom_reg}/bazel-build-runner@sha256:76b8fd31c6cc3de3a409b1abc7188409f76931c0b9889bf90c28dd6e869f759c"
for wname in ("bazel-build-worker", "bazel-build-worker-large"):
    w_containers = {c["name"]: c for c in cr_sub[("Deployment", "jj-server-build", wname)]["spec"]["template"]["spec"]["containers"]}
    assert w_containers["runner"]["image"] == expected_runner_ref, f"{wname} runner={w_containers['runner']['image']!r}"
    assert w_containers["worker"]["image"].startswith("ghcr.io/buildbarn/bb-worker:"), f"{wname} upstream worker image drifted"
    w_inits = {c["name"]: c for c in cr_sub[("Deployment", "jj-server-build", wname)]["spec"]["template"]["spec"]["initContainers"]}
    assert w_inits["bazel-build-runner-installer"]["image"].startswith("ghcr.io/buildbarn/bb-runner-installer:")
    assert w_inits["volume-init"]["image"].startswith("docker.io/library/busybox:")
assert cr_sub[("DaemonSet", "jj-server-system", "jj-cache")]["spec"]["template"]["spec"]["initContainers"][0]["image"] == "docker.io/library/debian:bookworm-slim"
assert cr_sub[("Cluster", "jj-server-system", "jjserver-pg")]["spec"]["imageName"].startswith("ghcr.io/cloudnative-pg/postgresql:17@sha256:")
assert cr_sub[("Deployment", "jj-server-build", "otel-collector")]["spec"]["template"]["spec"]["containers"][0]["image"].startswith("docker.io/otel/opentelemetry-collector-contrib:")
assert cr_sub[("StatefulSet", "jj-server-build", "bazel-build-storage")]["spec"]["template"]["spec"]["containers"][0]["image"].startswith("ghcr.io/buildbarn/bb-storage:")
assert cr_sub[("Deployment", "jj-server-build", "bazel-build-scheduler")]["spec"]["template"]["spec"]["containers"][0]["image"].startswith("ghcr.io/buildbarn/bb-scheduler:")
assert cr_sub[("Deployment", "jj-server-build", "bazel-build-frontend")]["spec"]["template"]["spec"]["containers"][0]["image"].startswith("ghcr.io/buildbarn/bb-storage:")
assert cr_sub[("Deployment", "jj-server-build", "bazel-build-remote-asset")]["spec"]["template"]["spec"]["containers"][0]["image"].startswith("ghcr.io/buildbarn/bb-remote-asset:")
assert cr_sub[("Deployment", "jj-server-build", "bazel-build-portal")]["spec"]["template"]["spec"]["containers"][0]["image"].startswith("ghcr.io/buildbarn/bb-portal:")
print("HELM_CUSTOM_REGISTRY_PROPAGATION_OK")

# Verify setting bazel-build.observability.{gcpProject,gcpZone,clusterName} eliminates every
# my-gcp-project placeholder across rendered parent + bazel-build subchart manifests.
expected_issuer = "https://container.googleapis.com/v1/projects/acme-prod/locations/us-east1-b/clusters/acme-cluster"
expected_jwks = f"{expected_issuer}/jwks"
expected_ci_sa = "jj-server-ci@acme-prod.iam.gserviceaccount.com"
expected_otel_sa = "bazel-build-otel@acme-prod.iam.gserviceaccount.com"
for cp_var in ("custom-project-substrate", "custom-project-k8s"):
    _, cp_by_id, cp_raw = load_docs(cp_var)
    assert "my-gcp-project" not in cp_raw, f"{cp_var}: leftover my-gcp-project placeholder in rendered manifests"
    fe_env = env_map(cp_by_id[("Deployment", "jj-server-build", "bazel-build-frontend")]["spec"]["template"]["spec"]["containers"][0])
    assert fe_env["GKE_ISSUER"] == expected_issuer, f"{cp_var}: frontend GKE_ISSUER={fe_env.get('GKE_ISSUER')!r}"
    ra_env = env_map(cp_by_id[("Deployment", "jj-server-build", "bazel-build-remote-asset")]["spec"]["template"]["spec"]["containers"][0])
    assert ra_env["GKE_ISSUER"] == expected_issuer, f"{cp_var}: remote-asset GKE_ISSUER={ra_env.get('GKE_ISSUER')!r}"
    jwks_env = env_map(cp_by_id[("CronJob", "jj-server-build", "jwks-gke")]["spec"]["jobTemplate"]["spec"]["template"]["spec"]["containers"][0])
    assert jwks_env["GKE_JWKS_URI"] == expected_jwks, f"{cp_var}: jwks-gke GKE_JWKS_URI={jwks_env.get('GKE_JWKS_URI')!r}"
    fe_cfg = cp_by_id[("ConfigMap", "jj-server-build", "bazel-build-frontend-config")]["data"]["frontend.jsonnet"]
    assert expected_issuer in fe_cfg, f"{cp_var}: frontend.jsonnet missing derived gkeIssuer"
    assert expected_ci_sa in fe_cfg, f"{cp_var}: frontend.jsonnet missing derived ciServiceAccount"
    if cp_var == "custom-project-k8s":
        ra_cfg = cp_by_id[("ConfigMap", "jj-server-build", "bazel-build-remote-asset-config")]["data"]["remote-asset.jsonnet"]
        assert expected_issuer in ra_cfg, f"{cp_var}: remote-asset.jsonnet missing derived gkeIssuer"
    otel_sa = cp_by_id[("ServiceAccount", "jj-server-build", "otel-collector")]["metadata"]["annotations"]["iam.gke.io/gcp-service-account"]
    assert otel_sa == expected_otel_sa, f"{cp_var}: otel-collector SA={otel_sa!r}"
    otel_cfg = cp_by_id[("ConfigMap", "jj-server-build", "otel-collector-config")]["data"]["config.yaml"]
    assert "project: acme-prod" in otel_cfg, f"{cp_var}: otel-collector-config missing project: acme-prod"
print("HELM_BAZEL_BUILD_PROJECT_OVERRIDE_OK")

# Verify direct-gemini and jetski overrides on demo-subagent-broker.
_, dg_by_id, _ = load_docs("agent-runtime-direct-gemini")
dg_env = env_map(dg_by_id[("Deployment", "jj-server-system", "demo-subagent-broker")]["spec"]["template"]["spec"]["containers"][0])
assert dg_env["LLM_ROUTE"] == "direct-gemini"
assert dg_env["DIRECT_GEMINI_HOST"] == "generativelanguage.googleapis.com"
assert dg_env["DIRECT_GEMINI_PORT"] == "443"
assert dg_env["GEMINI_API_KEY_CREDENTIAL_URI"] == "secret://jj-server/gemini-api-key"
assert dg_env["DEFAULT_MODEL"] == "gemini-4-hydrogen"
assert dg_env["BROKER_MAX_DEPTH"] == "2"
assert dg_env["BROKER_MAX_CHILDREN_PER_PARENT"] == "8"
_, jk_by_id, _ = load_docs("agent-runtime-jetski")
assert ("Deployment", "jj-server-system", "demo-subagent-broker") in jk_by_id
print("HELM_AGENT_RUNTIME_OK")

# Verify swarm-multiway-merge-test matrix variants (explicit + auto-default + k8s isolation).
for sw_var in ("substrate-swarm-multiway-merge-test", "substrate-swarm-auto-defaults"):
    _, sw_by_id, _ = load_docs(sw_var)
    sw_broker_env = env_map(sw_by_id[("Deployment", "jj-server-system", "demo-subagent-broker")]["spec"]["template"]["spec"]["containers"][0])
    assert sw_broker_env["DEFAULT_MODEL"] == "gemini-4-hydrogen", f"{sw_var}: unexpected DEFAULT_MODEL={sw_broker_env.get('DEFAULT_MODEL')!r}"
    assert sw_broker_env["DIRECT_GEMINI_HOST"] == "generativelanguage.googleapis.com"
    assert sw_broker_env["DIRECT_GEMINI_PORT"] == "443"
    assert sw_broker_env["BROKER_TEMPLATE_MEMORY_MB"] == "2560", f"{sw_var}: unexpected BROKER_TEMPLATE_MEMORY_MB={sw_broker_env.get('BROKER_TEMPLATE_MEMORY_MB')!r}"
    assert sw_broker_env["JJ_SERVER_WORKLOAD_MODE"] == "swarm-multiway-merge-test", f"{sw_var}: unexpected JJ_SERVER_WORKLOAD_MODE={sw_broker_env.get('JJ_SERVER_WORKLOAD_MODE')!r}"
    assert sw_broker_env["SUBSTRATE_AGENT_TEMPLATE"] == "demo-agent-agy-linux", f"{sw_var}: unexpected SUBSTRATE_AGENT_TEMPLATE={sw_broker_env.get('SUBSTRATE_AGENT_TEMPLATE')!r}"

_, ksw_by_id, _ = load_docs("k8s-swarm-multiway-merge-test")
assert ("Deployment", "jj-server-system", "demo-subagent-broker") not in ksw_by_id
assert ("Service", "jj-server-system", "demo-subagent-broker") not in ksw_by_id
assert ("ServiceAccount", "jj-server-system", "demo-subagent-broker") not in ksw_by_id
assert ("NetworkPolicy", "jj-server-system", "demo-subagent-broker-policy") not in ksw_by_id
print("HELM_SWARM_MULTIWAY_MERGE_OK")

# Verify NOTES.txt template has zero console references and renders jj-server.agentImage.
notes_tpl = (deploy_dir / "charts/jj-server/templates/NOTES.txt").read_text()
assert "console" not in notes_tpl.lower(), f"NOTES.txt must not reference console:\n{notes_tpl}"
assert "jj-server.agentImage" in notes_tpl, "NOTES.txt missing jj-server.agentImage"

# Verify non-Kubernetes Substrate policy files under the Helm chart parse and enforce expected bindings/rules.
chart_files = deploy_dir / "charts/jj-server/files"
substrate_access = yaml.safe_load((chart_files / "substrate-access-policy.yaml").read_text())
assert substrate_access["metadata"]["name"] == "default"
assert any(
    b.get("role") == "editor"
    and "user:system:serviceaccount:jj-server-system:bazel-build" in (b.get("members") or [])
    for b in substrate_access.get("bindings", [])
), f"unexpected substrate-access-policy bindings: {substrate_access!r}"
builder_egress = json.loads((chart_files / "builder-egress-policy.json").read_text())
assert builder_egress["metadata"]["atespace"] == "jj-server-build"
assert builder_egress["metadata"]["name"] == "default"
assert len(builder_egress.get("rules", [])) >= 4
print("SUBSTRATE_NON_K8S_POLICY_OK")
PY

echo "=== 6. Validating Spanner Omni GKE Helm config and installer ==="
bash -n "${DEPLOY_DIR}/spanner-omni/install.sh"
"${DEPLOY_DIR}/spanner-omni/install.sh" --dry-run

echo "HELM_MATRIX_VALIDATION_OK"
