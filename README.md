# JJ Server

JJ Server is a server-backed platform for Jujutsu (`jj`) on Kubernetes and Agent
Substrate. The platform provides version control, provenance, remote builds, and
agent sandboxes.

-   [Architecture](docs/ARCHITECTURE.md): System topology, client flavors,
    storage backends, provenance graph, remote builds, and security boundaries.
-   [Quick start](QUICKSTART.md): Local steps for `jj-server` and `jj` (plus
    optional `jj-lite`), container image publishing, and Kubernetes deployment
    with Helm v3.
-   [Build, test, and CI](docs/BUILDING.md): Local builds for Rust, Go, and
    container images, GitHub Actions CI/CD, and local `make ci` parity.
-   [Contribute to JJ Server](CONTRIBUTING.md): Workflows for JJ crates on a
    workstation, `kind`, or a 1-node cluster on GKE with Agent Substrate.

[TOC]

## Architecture

Read the [Architecture guide](docs/ARCHITECTURE.md) for component diagrams,
request flows, storage schemas, and security boundaries.

| Component            | Path                   | Responsibility                                                                                                                                                                                                                                   |
| :------------------- | :--------------------- | :----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `jj-server`          | `jj-server/`           | gRPC server in Rust for JJ Server objects, commits, operations, and workspaces. Runs on `sqlite`, `postgres`, `spanner-postgres`, or `spanner-graph` with `local`, `minio`, or `gcs` blobs.                                                      |
| `jj-vfs`             | `jj-vfs/`              | Top-level pure-Rust FUSE 7.31 daemon for virtual workspaces on Linux and gVisor (`--attr-id-mode=auto`).                                                                                                                                         |
| `client`             | `client/`              | Client binaries in Rust: standard CLI (`jj`, default) with `jj-lib` store plugins, optional lightweight CLI (`jj-lite`, zero `jj-lib`), and `jj-sync` daemon.                                                                                    |
| `jj-cache`           | `jj-cache/`            | Top-level cache DaemonSet on each node that serves `/run/jj-cache/jj-cache.sock` to agent and builder sandboxes.                                                                                                                                  |
| `jj-meta`            | `jj-meta/`             | Provenance service in pure Rust (static musl binary on `gcr.io/distroless/static-debian12:nonroot`) for agent sessions, tool calls, and reviews. Uses PostgreSQL, Spanner PGAdapter, or `MetaProvenanceGraph` with `local`, `minio`, or `gcs` payloads. |
| `bazel-build`        | `build/`               | Optional Bazel Remote Build Execution coordinator and embedded Helm subchart (CAS, scheduler, gVisor workers, JWT frontend, remote-asset proxy, JWKS sync, and portal). Omitted when `bazel.enabled=false`.                                      |
| `jj-server-operator` | `operator/`            | Kubernetes operator in pure Rust (`manager` and `jjserver-seed` static musl binaries on `gcr.io/distroless/static-debian12:nonroot`) that reconciles `JjServer`, `JjMeta`, `JjRepository`, and `JjVfs` resources.                                |
| `demo-harness`       | `demo-harness/`        | Demo and benchmark harness (separate from core `jj-server`, `jj-vfs`, `jj-cache`, and `client/`): sandbox runner (`demo-agentd`, `:8090`), helper tools (`demo-init`, `demo-load`, `demo-feature`, `demo-meta`, `demo-subagent-mcp`), and optional subagent broker (`demo-subagent-broker`, `:8095`). Includes the `linux_kernel_replay/` and `max_parallel_bench/` benchmark suites. |
| `spanner-omni`       | `deploy/spanner-omni/` | Installer and Helm configuration for a 3-node cluster of Spanner Omni `2026.r5.2` on GKE (GoogleSQL and Spanner Graph with ISO GQL).                                                                                                             |

### Direct path to Agent Substrate

When `orchestrator.mode=substrate` is active, `bazel-build` and demo harness
callers manage sandboxes directly through Agent Substrate `v1.0.1`. Demo agent
sandboxes run `demo-agentd` on `orchestrator.substrate.demoAgentdPort` (default
`8090`), and optional `demo-subagent-broker` (`:8095`) deploys into
`jj-server-system` only when `demoHarness.subagentBroker.enabled=true`:

```text
bazel-build / demo harness caller (jj-server-system or benchmark driver)
  |-- gRPC + SA token (/var/run/secrets/ateapi/token) --> ate-api-server (api.ate-system.svc:443)
  |     CreateActor / ResumeActor / SuspendActor / DeleteActor / CreateTag / EgressPolicy
  |
  |-- TLS HTTP CONNECT + PodCertificate mTLS (/run/podcert/credential-bundle.pem)
  |     --> atenet-router (https://atenet-router.ate-system.svc, TCP 8444)
  |           --> bazel-buildd (:8080) in WorkerPool/builders actor
  |           --> demo-agentd (:8090 /healthz, /run, /status, /cancel) in WorkerPool/agents actor
  |                 --> atenet-egress (ES256 ActorJwtSource)
  |                       --> jj-server (:50051), jj-meta (:50053), bazel-build (:50056), generativelanguage.googleapis.com (:443)
```

## Environment configuration

Live deployment scripts and test harnesses load environment variables via
`tools/lib/load_env.sh` without overwriting caller-provided values. Start from
the tracked template [`.env.example`](.env.example):

```bash
# Option 1 (recommended): parent directory .env
cp .env.example ../.env

# Option 2 (XDG user config):
mkdir -p "${XDG_CONFIG_HOME:-$HOME/.config}/jj-server"
cp .env.example "${XDG_CONFIG_HOME:-$HOME/.config}/jj-server/env"

# Option 3 (explicit path):
export JJ_SERVER_ENV_FILE="/path/to/your.env"
```

Never commit `.env` (`.gitignore` ignores `.env`). Edit `GCP_PROJECT_ID`,
`GCP_REGION`, `GCP_ZONE`, and any optional override before you run live GCP
scripts. The kube context, image registry, and GCS bucket derive from those
values when unset. Live scripts fail fast if `GCP_PROJECT_ID` is unset or equals
the `my-gcp-project` placeholder.

## Deploy with Helm v3

JJ Server deploys through charts for Helm v3 (`deploy/charts/jj-server/` and
`deploy/charts/jj-server-infra/`). The repository does not use Kustomize.

### Top-level toggles in Helm

| Toggle | Default | Valid values | Behavior |
| :--- | :--- | :--- | :--- |
| `global.imageRegistry` | `""` (required) | Registry prefix | User-supplied Docker/OCI registry prefix for the 14 project-built images (11 core platform images and 3 `demo-*` harness images). This open-source project publishes no prebuilt project images. Helm pulls third-party images from public upstream registries. |
| `global.imageTag` | `""` | Image tag | Overrides the top-level `imageTag` value (default `v0.1.0`) for project-built container images under `global.imageRegistry`. |
| `orchestrator.mode` | `substrate` | `substrate`, `k8s` | Selects sandbox orchestration and the JWT issuer for actors. The `substrate` mode connects `bazel-build` and optional `demo-subagent-broker` to Agent Substrate (`ate-api-server` and `atenet-router` mTLS to `demo-agentd` on `orchestrator.substrate.demoAgentdPort`, default `8090`). The `k8s` mode omits all Substrate references across the parent and `bazel-build` charts. |
| `client.flavor` | `jj` | `jj`, `jj-lite` | Selects the demo harness agent image (`demo-agent-jj` or `demo-agent-jj-lite`) and default mount mode (`direct` for `jj`, optional `jj-lite` auto-derives `fuse`). |
| `demoHarness.subagentBroker.enabled` | `false` | `true`, `false` | Deploys optional `demo-subagent-broker` (`:8095`) into `jj-server-system` in `substrate` mode. Uses `demoHarness.agyModel` (default `gemini-4-hydrogen`), which is available to users, for child actors. |
| `agentRuntime.mode` | `agy` | `agy`, `jetski` | Selects the agent runtime for demo sandboxes. `agy` with `demoHarness.agyModel` (`gemini-4-hydrogen`) is available to users. Any `jetski` settings (`agentRuntime.mode=jetski` and Marina Jetski benchmarks in `demo-harness/`) work only for Google's internal testing. |
| `bazel.enabled` | `true` | `true`, `false` | Toggles `bazel-build`, the `jj-server-build` namespace, builder RBAC, and `server.bazelCas`. When `bazel.enabled=false`, the chart sets `BAZEL_ENABLED=false` on `jj-server`. |
| `storage.datastore` | `postgres` | `sqlite`, `postgres`, `spanner-postgres`, `spanner-graph` | Selects metadata storage for `jj-server` and `jj-meta`, and sets `STORE_BACKEND` and `DB_DRIVER`. The chart also toggles CNPG or PGAdapter and adds egress rules to `spanner-ns` for Spanner. |
| `storage.blobstore` | `minio` | `local`, `minio`, `gcs` | Selects object storage for `jj-server` blobs and `jj-meta` payloads. The chart toggles MinIO credentials, local mounts (`local`), or Workload Identity and HTTPS egress for GCS (`gcs`). |
| `global.namespaceOverride` | `""` | Namespace name | Routes all namespaced resources from parent and embedded charts into one namespace. The chart also adds prefixes to names for cluster RBAC. |

### Deployment commands

First build and push the 14 core and demo harness images to your Docker/OCI
registry (see [Quick start](QUICKSTART.md) or
[Build, test, and CI](docs/BUILDING.md)). Then run `helm upgrade --install` with
standard Helm v3 and pass `--set global.imageRegistry=<YOUR_REGISTRY>`.

Before the first install, create the namespaces and
`jjserver-commit-token-secret` with the commands in
[Quick start](QUICKSTART.md#create-namespaces-and-the-commit-token-secret).
Without that secret, the `jj-server` pod fails with
`CreateContainerConfigError`. Each `helm upgrade --install` command below
passes `--set namespaces.create=false` because those namespaces exist already:

```bash
# Default stack (substrate + jj direct + bazel + postgres + minio)
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set namespaces.create=false

# Enable the optional demo harness subagent broker in jj-server-system
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set namespaces.create=false \
  --set demoHarness.subagentBroker.enabled=true \
  --set agentRuntime.geminiApiKeyCredentialUri=secret://jj-server/gemini-api-key

# Optional lightweight jj-lite client with FUSE virtual workspaces
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set namespaces.create=false \
  --set client.flavor=jj-lite

# Pure Kubernetes with default jj client
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set namespaces.create=false \
  --set orchestrator.mode=k8s

# Without bazel-build
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set namespaces.create=false \
  --set bazel.enabled=false

# Spanner Graph on Spanner Omni + GCS blobstore + no Bazel (default jj client)
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set namespaces.create=false \
  --set orchestrator.mode=k8s \
  --set bazel.enabled=false \
  --set storage.datastore=spanner-graph \
  --set storage.blobstore=gcs \
  --set storage.gcs.bucket=<GCS_BUCKET>

# Lightweight local deployment (SQLite + local blob directory, no Bazel)
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set namespaces.create=false \
  --set orchestrator.mode=k8s \
  --set bazel.enabled=false \
  --set storage.datastore=sqlite \
  --set storage.blobstore=local
```

If your Helm binary supports templates only (for example, a template-only `helm`
build), pipe `helm template` to `kubectl apply`:

```bash
helm template jj-server deploy/charts/jj-server --include-crds \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set orchestrator.mode=k8s \
  --set storage.datastore=spanner-graph \
  --set storage.blobstore=gcs \
  --set storage.gcs.bucket=<GCS_BUCKET> \
  | kubectl apply -f -
```

### Spanner Omni on GKE

Before you deploy with `storage.datastore=spanner-graph`, run the installer for
Spanner Omni `2026.r5.2`. The script installs a 3-node cluster in `spanner-ns`
and creates the `jjserver` database in GoogleSQL:

```bash
./deploy/spanner-omni/install.sh --dry-run
SPANNER_OMNI_ALLOW_LIVE=1 ./deploy/spanner-omni/install.sh
```

Read the [Spanner Omni guide](deploy/spanner-omni/README.md) for topology
details, cluster size, and `/google/spanner/bin/spanner` commands (DDL and ISO
GQL).

## Security defaults

`deploy/charts/jj-server/values.schema.json` and the Helm templates enforce three
security defaults:

-   **Strict authentication**: `security.authMode` stays set to `"strict"`.
-   **Pod security**: Control-plane pods run with UID/GID `65532:65532`,
    `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`,
    `capabilities.drop: [ALL]`, and `seccompProfile.type: RuntimeDefault`.
-   **Connection guard for Postgres**: When `storage.datastore=postgres`, the
    chart enforces `server.replicas * server.dbMaxConns + meta.replicas *
    meta.maxConns + 10 <= storage.postgres.cnpg.maxConnections` (default
    `210 <= 250`).

## Verification

Run the offline scripts and tests that verify Helm charts, schemas, security,
and Rust control-plane services:

```bash
# Control-plane Helm matrix, negative guards, and Spanner Omni dry-run
./deploy/validate_helm.sh

# Infrastructure, optional bazel-build subchart, and config parity checks
./deploy/validate_infra_helm.sh

# Rust operator (manager + jjserver-seed) and Helm golden parity unit tests
cargo test --manifest-path operator/Cargo.toml --workspace --locked

# Rust jj-meta provenance tests (skip absent external Spanner/PGAdapter backends)
JJSERVER_ALLOW_MISSING_BACKENDS=1 cargo test --manifest-path jj-meta/Cargo.toml --workspace --locked
```

## CI/CD

GitHub Actions workflows under `.github/workflows/` verify every pull request
and push to `main`. Jobs cover hygiene, Rust crates, static musl builds, Go
modules, Helm v3 charts, and the 14 core and demo harness container images:

-   `.github/workflows/ci.yml`: parallel test and lint gates that run
    `./tools/ci.sh`.
-   `.github/workflows/license-headers.yml`: pull-request check for Apache 2.0
    license headers on changed source files.
-   `.github/workflows/containers.yml`: Buildx verification (and optional tag
    publish steps via `vars.CONTAINER_REGISTRY`) across core and demo harness
    images.
-   `.github/dependabot.yml`: weekly dependency updates for Actions, Cargo, Go
    modules, and Dockerfiles.

Run the same stages locally before you push:

```bash
# Full local CI parity run (or pass --hygiene, --rust, --rust-musl, --go, --helm)
make ci
./tools/ci.sh --hygiene --helm

# List or build all container images locally
./tools/build_all_images.sh --list
make build-images BUILD_IMAGES_ARGS="--dry-run"
```

Read [Build, test, and CI](docs/BUILDING.md) for full prerequisites, the image
build matrix, and the optional downstream build overlay.

## Guides and benchmark suites

-   [Architecture guide](docs/ARCHITECTURE.md): System topology, client flavors,
    storage backends, provenance graph, remote builds, and security boundaries.
-   [Quick start](QUICKSTART.md): Workstation demo and deployment with Helm v3.
-   [Build, test, and CI](docs/BUILDING.md): Full build instructions, container
    image matrix, GitHub Actions workflows, and `make ci` parity.
-   [Contribute to JJ Server](CONTRIBUTING.md): Component map for JJ, host loop,
    `kind` cluster, and 1-node cluster on GKE with Agent Substrate.
-   [Deploy guide](deploy/README.md) and
    [Helm chart reference](deploy/charts/jj-server/README.md): Reference for
    chart values and verification scripts.
-   [GCP and Substrate setup script](infra/setup_gcp_demo.sh): Turnkey script
    for GCP IAM roles, APIs, GKE 1.37+ node pools, and Agent Substrate `v1.0.1`.
-   [Demo and benchmark harness](demo-harness/README.md): Sandbox images,
    `demo-agentd`, optional `demo-subagent-broker`, and benchmark suites under
    `demo-harness/` (separate from core `jj-server` tests):
    -   [Max-parallelism benchmark](demo-harness/max_parallel_bench/README.md):
        Symmetric parallelism harness (`demo-harness/max_parallel_bench/`) for
        `substrate` actors and `k8s` gVisor pods.
    -   [Linux kernel replay suite](demo-harness/linux_kernel_replay/README.md):
        Side-by-side replay (`demo-harness/linux_kernel_replay/`) of
        `torvalds/linux` commits on Spanner Graph and PostgreSQL 17.
-   [Modality matrix benchmark](tests/modality_matrix/README.md): Live benchmark
    of 4 modalities across `substrate` and `k8s` with `jj` and `jj-lite`.
-   [Spanner Graph E2E suite](tests/spanner_graph_e2e/README.md): Live
    verification of `spanner-graph` and `MetaProvenanceGraph` on Spanner Omni.

## License

This project uses the [Apache License, Version 2.0](LICENSE). Read
[the license header rules](CONTRIBUTING.md#source-code-headers) for the
required copyright notice in source files.
