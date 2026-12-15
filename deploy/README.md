# JJ Server deployment manifests (`deploy/`)

JJ Server uses Helm v3 charts across all `{substrate, k8s} × {jj, jj-lite}`
modalities, Bazel toggles, datastore backends, and blobstore backends. Kustomize
manifests are retired.

## Container image policy

This project does not publish prebuilt container images. Build and push
project-built images to your own registry before you deploy:

```bash
./tools/build_all_images.sh --build-musl --registry <YOUR_REGISTRY> --tag v0.1.0 --push
./build/bazel-build-rbe/runner/build_and_push_runner.sh push <YOUR_REGISTRY>/bazel-build-runner:ubuntu24.04
```

Pass `--set global.imageRegistry=<YOUR_REGISTRY>` to Helm so both the parent
`jj-server` chart and the embedded `bazel-build` subchart resolve project images
from your registry. Public upstream images (`ghcr.io/buildbarn/*`,
CloudNativePG, Debian, BusyBox, OpenTelemetry Collector, and Spanner PGAdapter)
remain pinned as chart defaults and pull directly from their upstream
registries.

## Charts and deployment configs

| Directory | Purpose |
| :--- | :--- |
| `deploy/charts/jj-server/` | Main JJ Server control-plane Helm chart (`jj-server`, `jj-meta`, `bazel-build`, `jj-cache`, `jj-server-operator`, CNPG, Spanner PGAdapter, optional `demo-subagent-broker`, CRDs, NetworkPolicies) with embedded `bazel-build` subchart. |
| `deploy/charts/jj-server/charts/bazel-build/` | Embedded bazel-build RBE subchart (toggled by `bazel.enabled`, also usable standalone). |
| `deploy/charts/jj-server-infra/` | Cluster-level infrastructure chart (namespaces, Substrate WorkerPools, shared NetworkPolicies). |
| `deploy/git-server/` | HTTP server for Git (`manifests.yaml` rendered and applied via `./deploy/git-server/deploy.sh` using `.env` `IMAGE_REGISTRY` and `IMAGE_TAG`) to verify SHA-1 parity. |
| `deploy/spanner-omni/` | 3-node single-zone GKE Spanner Omni `2026.r5.2` Helm values (`values-gke-3node.yaml`) and installer (`install.sh`). |

## Helm chart (`deploy/charts/jj-server/`)

| Setting | Default | Alternatives and notes |
| :--- | :--- | :--- |
| `global.imageRegistry` | `""` (required) | Registry prefix for all project-built images across parent `jj-server` and embedded `bazel-build` (`bazel-build-runner`). Omit only when every enabled component sets an explicit repository or `builderImage` override. |
| `global.imageTag` | `""` (`imageTag`: `v0.1.0`) | Default tag applied to project-built images when component-level `tag` and `digest` are empty. |
| `orchestrator.mode` | `substrate` | `substrate` (direct Agent Substrate Control API plus `demo-agentd` on `:8090` over `atenet-router` mTLS) or `k8s` (Kubernetes Pods and NetworkPolicies; emits zero Substrate references across parent and subchart resources). |
| `client.flavor` | `jj` | `jj` (standard `jj-lib` client; auto-selects `mountMode=direct` and `demo-agent-jj`) or `jj-lite` (opt-in lightweight binary; auto-selects `mountMode=fuse` and `demo-agent-jj-lite`). |
| `client.mountMode` | `""` (auto) | `direct` (default for `jj`) or `fuse` (default for `jj-lite`). Combining `client.flavor=jj` with `client.mountMode=fuse` fails at render time. |
| `bazel.enabled` | `true` | `false` omits embedded `bazel-build` subchart, `bazel-build` coordinator, `jj-server-build` namespace, builder SA/RBAC/NetworkPolicies, and `server.bazelCas`, and sets `BAZEL_ENABLED=false` on `jj-server`. |
| `demoHarness.subagentBroker.enabled` | `false` | Opt-in demo harness subagent broker (`demo-subagent-broker`) in `jj-server-system` when `orchestrator.mode=substrate` (requires `agentRuntime.geminiApiKeyCredentialUri`). |
| `storage.datastore` | `postgres` | `sqlite`, `postgres` (CNPG), `spanner-postgres` (PGAdapter plus `spanner-ns:15000` and `5432` egress), or `spanner-graph` (direct Spanner Omni gRPC plus `JjServerMetadataGraph`/`MetaProvenanceGraph` and `spanner-ns:15000` egress). |
| `storage.blobstore` | `minio` | `local` (writable emptyDir mount, no MinIO credentials or NetworkPolicies), `minio`, or `gcs` (requires non-empty `storage.gcs.bucket`, adds HTTPS `443` plus GCE metadata `169.254.169.254` `80`/`988` egress and optional Workload Identity annotation). |
| `global.namespaceOverride` | `""` | Scopes all parent and embedded subchart namespaced resources and ClusterRole/ClusterRoleBinding names for isolated test releases (`namespaceOverride` also works for parent-only or `bazel.enabled=false` releases). |

### Deployment matrix commands

Standard Helm v3 (`helm upgrade --install`):

```bash
# Default: substrate + jj + bazel + postgres + minio
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry=<YOUR_REGISTRY>

# Substrate + jj-lite (opt-in FUSE mount)
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set client.flavor=jj-lite

# Substrate + optional demo harness subagent broker
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set demoHarness.subagentBroker.enabled=true \
  --set agentRuntime.geminiApiKeyCredentialUri=secret://jj-server/gemini-api-key

# Pure Kubernetes + jj (default client flavor)
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set orchestrator.mode=k8s

# Pure Kubernetes + jj-lite
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set orchestrator.mode=k8s \
  --set client.flavor=jj-lite

# Pure Kubernetes + Spanner Graph + GCS + no Bazel/bazel-build
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set orchestrator.mode=k8s \
  --set bazel.enabled=false \
  --set storage.datastore=spanner-graph \
  --set storage.blobstore=gcs \
  --set storage.gcs.bucket=my-gcp-project-jj-server-blobs
```

Template-only Helm v3 builds (which ship `lint`, `template`, and `package`
without `upgrade`/`install`):

```bash
helm template jj-server deploy/charts/jj-server --include-crds \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set orchestrator.mode=k8s \
  | kubectl apply -f -
```

### CNPG connection budget and security invariants

Both `values.schema.json` and `templates/_helpers.tpl` enforce these rules:

-   `server.replicas * server.dbMaxConns + meta.replicas * meta.maxConns + 10 <=
    storage.postgres.cnpg.maxConnections` (default
    `4*40 + 2*20 + 10 = 210 <= 250`) when `storage.datastore=postgres`.
-   Non-empty `storage.gcs.bucket` when `storage.blobstore=gcs`.
-   `security.authMode=strict`, non-root `65532:65532`,
    `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`,
    `capabilities.drop: [ALL]`, and `seccompProfile.type: RuntimeDefault`.
-   Non-empty `global.imageRegistry` (or explicit per-component overrides) for
    all enabled project-built images.

### Non-Kubernetes Substrate access policy

`deploy/charts/jj-server/files/substrate-access-policy.yaml` is a Substrate
Control API (`ateapi.v1`) policy without Kubernetes `apiVersion`/`kind`. It
lives outside `templates/`. Apply it with `kubectl ate` when you deploy in
`orchestrator.mode=substrate` with `bazel.enabled=true`:

```bash
kubectl ate create access-policy -a jj-server-build -f deploy/charts/jj-server/files/substrate-access-policy.yaml
```

## Validation

Run both scripts to check Helm charts, rendered manifests, security guards,
storage modes, registry rules, and Spanner Omni:

```bash
./deploy/validate_helm.sh
./deploy/validate_infra_helm.sh
```

Both scripts verify `kubeconform -strict`, Kubernetes isolation,
`bazel.enabled=false`, CNPG limits, and Jsonnet parity across charts.
Temporary renders write to `${HOME}/tmp/jj_server_work/` or
`/tmp/jj-server-work/`, never inside the repository.
