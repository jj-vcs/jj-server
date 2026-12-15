# JJ Server Helm chart (`deploy/charts/jj-server/`)

Helm v3 chart for the JJ Server control plane (`jj-server`, `jj-meta`,
`bazel-build`, `jj-cache`, `jj-server-operator`, CloudNativePG / Spanner
PGAdapter, optional `demo-subagent-broker`, CRDs, and NetworkPolicies) together
with the embedded `bazel-build` subchart (`charts/bazel-build/`).

## Build and push project images first

This project does not publish prebuilt container images. Build and push
project-built images to your own container registry before you render or install
this chart:

```bash
./tools/build_all_images.sh --build-musl --registry <YOUR_REGISTRY> --tag v0.1.0 --push
./build/bazel-build-rbe/runner/build_and_push_runner.sh push <YOUR_REGISTRY>/bazel-build-runner:ubuntu24.04
```

Pass `--set global.imageRegistry=<YOUR_REGISTRY>` (and optionally
`--set global.imageTag=<TAG>`) to propagate your registry to all project-built
components and to the embedded `bazel-build` subchart (`bazel-build-runner`).
Public upstream third-party images (`ghcr.io/buildbarn/*`,
`ghcr.io/cloudnative-pg/postgresql`, `docker.io/library/debian`,
`docker.io/library/busybox`, `docker.io/otel/opentelemetry-collector-contrib`,
and `gcr.io/cloud-spanner-pg-adapter/pgadapter`) remain pinned as defaults and
pull directly from their upstream registries.

Single-component installs that explicitly override every enabled component image
(for example `--set server.image.repository=localhost/jj-server` with other
components disabled and `bazel.enabled=false`) do not require
`global.imageRegistry`.

## Defaults

-   `global.imageRegistry: ""` (required unless every enabled project-built
    component sets an explicit repository or `builderImage`)
-   `imageTag: "v0.1.0"` (overridable via `global.imageTag` or component `tag`)
-   `orchestrator.mode: "substrate"` (`"substrate"` | `"k8s"`)
-   `client.flavor: "jj"` (`"jj"` | `"jj-lite"`)
-   `client.mountMode`: auto-derived (`"direct"` for `jj`, `"fuse"` for
    `jj-lite`)
-   `bazel.enabled: true` (`true` | `false`; conditions the embedded
    `bazel-build` subchart, `bazel-build` coordinator, `jj-server-build`
    namespace, builder RBAC/NetworkPolicies, and `server.bazelCas`)
-   `storage.datastore: "postgres"` (`"sqlite"` | `"postgres"` |
    `"spanner-postgres"` | `"spanner-graph"`)
-   `storage.blobstore: "minio"` (`"local"` | `"minio"` | `"gcs"`)
-   `security.authMode: "strict"`, non-root `65532:65532`,
    `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`,
    `capabilities.drop: [ALL]`, `seccompProfile.type: RuntimeDefault`
-   CNPG connection budget enforced at render time when
    `storage.datastore=postgres`: `server.replicas * server.dbMaxConns +
    meta.replicas * meta.maxConns + 10 <= storage.postgres.cnpg.maxConnections`
    (default `4*40 + 2*20 + 10 = 210 <= 250`)

## Deploy-time matrix

Standard Helm v3 (`helm upgrade --install`):

```bash
# 1. Defaults: Substrate + jj + Bazel/bazel-build + Postgres + MinIO
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry=<YOUR_REGISTRY>

# 2. Substrate + jj-lite (opt-in FUSE mount)
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set client.flavor=jj-lite

# 3. Pure Kubernetes + jj (zero Substrate references)
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set orchestrator.mode=k8s

# 4. Pure Kubernetes + jj-lite (zero Substrate references)
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set orchestrator.mode=k8s \
  --set client.flavor=jj-lite

# 5. Disable Bazel and embedded bazel-build completely
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set bazel.enabled=false

# 6. Spanner Omni (Spanner Graph) + GCS blobstore
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set storage.datastore=spanner-graph \
  --set storage.blobstore=gcs \
  --set storage.gcs.bucket=my-gcp-project-jj-server-blobs

# 7. Substrate + optional demo harness subagent broker
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set demoHarness.subagentBroker.enabled=true \
  --set agentRuntime.geminiApiKeyCredentialUri=secret://jj-server/gemini-api-key
```

Template-only Helm v3 builds (which provide `lint`/`template`/`package` without
`upgrade`/`install`):

```bash
helm template jj-server deploy/charts/jj-server --include-crds \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set orchestrator.mode=k8s \
  | kubectl apply -f -
```

## Storage datastores (`storage.datastore`)

-   `postgres` (default): deploys CloudNativePG `Cluster/jjserver-pg` (unless
    `storage.postgres.cnpg.enabled=false`), injects `DATABASE_URL` from
    `jjserver-pg-app`, and runs `jj-server-migrate` and `jj-meta-migrate`.
-   `sqlite`: omits CNPG, PGAdapter, `DATABASE_URL`, and migration Jobs; mounts
    a writable emptyDir at the directory of `storage.sqlite.path` with
    `readOnlyRootFilesystem: true`.
-   `spanner-postgres`: omits CNPG, deploys `spanner-pgadapter` (unless
    `storage.spanner.pgAdapter.enabled=false`), wires `DATABASE_URL` through
    PGAdapter, and adds `NetworkPolicy` egress from `jj-server` and `jj-meta` to
    PGAdapter (`5432`) and `storage.spanner.namespace` (`15000`).
-   `spanner-graph`: omits CNPG, PGAdapter, and `DATABASE_URL`; passes
    `SPANNER_ENDPOINT`, `SPANNER_DATABASE`, `SPANNER_GRAPH_NAME`
    (`JjServerMetadataGraph` on `jj-server`), and `SPANNER_META_GRAPH_NAME`
    (`MetaProvenanceGraph` on `jj-meta`); adds `NetworkPolicy` egress from
    `jj-server` and `jj-meta` to `storage.spanner.namespace` TCP
    `storage.spanner.port` (`15000`).

## Storage blobstores (`storage.blobstore`)

-   `minio` (default): passes `MINIO_*` and `S3_*` config and credentials from
    `storage.minio.credentialsSecretName`, plus MinIO ingress and egress
    NetworkPolicies.
-   `local`: omits MinIO credentials and NetworkPolicies; sets
    `BLOB_STORE_BACKEND=local`, `PAYLOAD_STORE_BACKEND=local`, and
    `LOCAL_BLOB_DIR`; mounts writable emptyDirs at `storage.local.path` and
    `storage.local.metaPath` with `readOnlyRootFilesystem: true`.
-   `gcs`: omits MinIO credentials and NetworkPolicies; requires non-empty
    `storage.gcs.bucket`; passes `GCS_BUCKET`, `GCS_ENDPOINT`, and optional
    `GCS_PREFIX`; supports GKE Workload Identity through
    `storage.gcs.serviceAccountAnnotation`, static SA key Secret mounting
    through `storage.gcs.credentialsSecretRef` (mounted read-only at
    `/var/run/secrets/gcs`), and optional short-lived token Secret injection
    through `storage.gcs.accessTokenSecretRef`; adds `NetworkPolicy` egress to
    HTTPS `443` and GCE metadata `169.254.169.254` (`80`, `988`).

## Isolated test releases

Set `global.namespaceOverride` to deploy both the parent chart and embedded
`bazel-build` subchart into one isolated namespace without colliding with
`jj-server-system`. ClusterRole and ClusterRoleBinding names are scoped by
namespace:

```bash
helm template jjs-test deploy/charts/jj-server \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set global.namespaceOverride=jjs-test \
  --set orchestrator.mode=k8s \
  --set bazel.enabled=false \
  --set client.cacheDaemon.deployDaemonSet=false \
  --set storage.postgres.cnpg.enabled=false \
  | kubectl apply -f -
```

## Non-Kubernetes Substrate access policy

`files/substrate-access-policy.yaml` is a Substrate Control API (`ateapi.v1`)
policy without Kubernetes `apiVersion`/`kind`, so it lives under `files/`
outside `templates/`. Apply it with `kubectl ate` when you deploy in
`orchestrator.mode=substrate` with `bazel.enabled=true`:

```bash
kubectl ate create access-policy -a jj-server-build -f deploy/charts/jj-server/files/substrate-access-policy.yaml
```

## Key overrides

| Value | Default | Description |
| :--- | :--- | :--- |
| `global.imageRegistry` | `""` | User container registry prefix for all project-built images across parent `jj-server` and embedded `bazel-build`. Required unless every enabled component sets an explicit repository or `builderImage`. |
| `global.imageTag` | `""` | Overrides `imageTag` (`v0.1.0`) for all project-built images whose component `tag` and `digest` are empty. |
| `orchestrator.mode` | `substrate` | `substrate` (direct Agent Substrate Control API plus `demo-agentd` on `:8090` over `atenet-router` mTLS) or `k8s` (`k8s` emits zero Substrate references). |
| `orchestrator.substrate.agentRouterUrl` | `https://atenet-router.ate-system.svc` | `atenet-router` endpoint dialed by optional `demo-subagent-broker` over mTLS (`PodCertificate` at `/run/podcert/credential-bundle.pem`) to reach `demo-agentd`. |
| `orchestrator.substrate.demoAgentdPort` | `8090` | Port exposed by in-sandbox `demo-agentd` HTTP runner inside agent actors. |
| `agentRuntime.mode` | `agy` | Agent runtime mode: `agy` (default, available to users) or `jetski` (works only for Google-internal testing). |
| `demoHarness.agyModel` | `gemini-4-hydrogen` | Default Gemini model available to users in `agy` mode for `demo-subagent-broker` (rejects empty values and `*-pro*` models). |
| `demoHarness.subagentBroker.enabled` | `false` | Deploy optional `demo-subagent-broker` into `jj-server-system` when `orchestrator.mode=substrate` (requires `agentRuntime.geminiApiKeyCredentialUri`). |
| `client.flavor` | `jj` | `jj` (default) or `jj-lite` (auto-selects `mountMode` and `demo-agent-*` image). |
| `client.mountMode` | `""` (auto) | `direct` (default for `jj`) or `fuse` (default for `jj-lite`). `jj` plus `fuse` fails render validation. |
| `bazel.enabled` | `true` | Toggle embedded `bazel-build` subchart, `bazel-build` coordinator, `jj-server-build` namespace, and `server.bazelCas`. |
| `storage.datastore` | `postgres` | `sqlite`, `postgres`, `spanner-postgres`, or `spanner-graph`. |
| `storage.postgres.cnpg.maxConnections` | `250` | CNPG `max_connections` ceiling. |
| `storage.spanner.endpoint` | `http://spanner.spanner-ns.svc.cluster.local:15000` | Spanner Omni plaintext gRPC endpoint. |
| `storage.spanner.database` | `instances/default/databases/jjserver` | Spanner Omni database URI. |
| `storage.spanner.graphName` | `JjServerMetadataGraph` | `jj-server` Spanner property graph name. |
| `storage.spanner.metaGraphName` | `MetaProvenanceGraph` | `jj-meta` Spanner property graph name. |
| `storage.blobstore` | `minio` | `local`, `minio`, or `gcs`. |
| `storage.gcs.bucket` | `""` | GCS bucket name (required when `storage.blobstore=gcs`). |
| `storage.gcs.prefix` | `""` | Optional GCS object key prefix. |
| `storage.gcs.endpoint` | `https://storage.googleapis.com` | GCS JSON/XML API endpoint. |
| `storage.gcs.credentialsSecretRef` | `""` | Optional Secret name mounted at `/var/run/secrets/gcs`. |
| `storage.gcs.serviceAccountAnnotation` | `""` | Optional `iam.gke.io/gcp-service-account` Workload Identity annotation. |
| `storage.local.path` / `metaPath` | `/var/lib/jj-server/blobs` / `/var/lib/jj-meta/payloads` | Writable local blob and payload mount paths when `storage.blobstore=local`. |
| `client.cacheDaemon.enabled` | `true` | Enable per-node `jj-cache` socket and DaemonSet. |
| `server.replicas` / `server.dbMaxConns` | `4` / `40` | Replicas and per-replica DB pool size (checked against CNPG budget). |
| `global.namespaceOverride` | `""` | Overrides all parent and subchart namespaces and scopes cluster RBAC names. |
