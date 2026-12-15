# Contribute to JJ Server

This guide explains how to edit, compile, test, and debug Rust services and
clients in JJ Server. This guide covers three loops: a workstation loop, a local
cluster in `kind`, and a 1-node cluster on GKE with Agent Substrate. Read
[Architecture](docs/ARCHITECTURE.md) for system design, or
[Build, test, and CI](docs/BUILDING.md) for full multi-language builds,
container images, and GitHub Actions CI parity.

[TOC]

## Component map for Rust services and clients

All core control-plane services and clients are Rust crates under `proto/`,
`jj-server/`, `jj-meta/`, `operator/`, `jj-vfs/`, `jj-cache/`, and `client/`.

| Component | Path | Manifest or image | Ports and sockets |
| :--- | :--- | :--- | :--- |
| `jjserver-proto` | `proto/jjserver-proto/` | `proto/jjserver-proto/Cargo.toml` | Shared crate for protobuf and tonic codegen. |
| `jj-server` | `jj-server/` | `jj-server/Cargo.toml`, `jj-server/Dockerfile` | `:50051` data gRPC, `:50052` admin gRPC and HTTP (`/healthz`, `/statz`, `/perfz`, `/graphz`). |
| `jj-meta` | `jj-meta/` | `jj-meta/Cargo.toml`, `jj-meta/Dockerfile` | `:50053` gRPC, `:8080` HTTP (`/healthz`, `/readyz`, `/graphz`). Pure-Rust provenance service (static musl binary on `gcr.io/distroless/static-debian12:nonroot`). |
| `jj-server-operator` | `operator/` | `operator/Cargo.toml`, `operator/deploy/Dockerfile` | `:8080` metrics, `:8081` HTTP (`/healthz`, `/readyz`). Pure-Rust operator (`manager` and `jjserver-seed` static musl binaries on `gcr.io/distroless/static-debian12:nonroot`). |
| `jj-vfs` (optional) | `jj-vfs/` | `jj-vfs/Cargo.toml` | Top-level FUSE 7.31 daemon in pure Rust for virtual workspaces, with a Unix control socket. |
| `jj` (default client) | `client/jj/` | `client/jj/Cargo.toml` | Default standalone binary with `jj-lib`, `jj-cli`, and store factories for `jjserver` (`direct` working copy). |
| `jj-lite` and `jj-sync` (optional) | `client/` | `client/Cargo.toml` | Optional lightweight CLI over gRPC (zero `jj-lib` dependency) and local sync daemon (`/run/jj-server/sync.sock`). |
| `jj-cache` | `jj-cache/` | `jj-cache/Cargo.toml`, `jj-cache/Dockerfile` | Top-level cache DaemonSet per node on `/run/jj-cache/jj-cache.sock` and `:50062`. |

> IMPORTANT: Keep `client/jj-lite` free of `jj-lib` and `jj-cli` dependencies.
> Place all `jj-lib` integration in `client/jj`.

## Edit and test on a workstation

Use the host loop first for sub-second compiles, unit tests, and debug logs.

### Keep build outputs outside the repository

Export `CARGO_TARGET_DIR` to a temporary directory before you run `cargo`:

```bash
export CARGO_TARGET_DIR="${TMPDIR:-/tmp}/jj-server-target"
```

### Run unit tests and Clippy per crate

Run tests and strict lint only for the crates that you edit:

```bash
# jj-server
cargo fmt --manifest-path jj-server/Cargo.toml --all -- --check
cargo clippy --manifest-path jj-server/Cargo.toml --workspace --locked --all-targets -- -D warnings
cargo test --manifest-path jj-server/Cargo.toml --workspace --locked

# jj-meta (set JJSERVER_ALLOW_MISSING_BACKENDS=1 when Spanner Emulator and PGAdapter are absent)
cargo fmt --manifest-path jj-meta/Cargo.toml --all -- --check
cargo clippy --manifest-path jj-meta/Cargo.toml --workspace --locked --all-targets -- -D warnings
JJSERVER_ALLOW_MISSING_BACKENDS=1 cargo test --manifest-path jj-meta/Cargo.toml --workspace --locked

# jj-server-operator (manager + jjserver-seed; requires helm v3 for golden Helm parity tests)
cargo fmt --manifest-path operator/Cargo.toml --all -- --check
cargo clippy --manifest-path operator/Cargo.toml --workspace --locked --all-targets -- -D warnings
cargo test --manifest-path operator/Cargo.toml --workspace --locked

# default standard jj client
cargo test --manifest-path client/jj/Cargo.toml
cargo clippy --manifest-path client/jj/Cargo.toml --locked --all-targets -- -D warnings

# optional jj-lite, jj-sync, and jj-client-common
cargo test --manifest-path client/Cargo.toml
cargo clippy --manifest-path client/Cargo.toml --locked --all-targets -- -D warnings

# optional jj-vfs (top-level crate)
cargo test --manifest-path jj-vfs/Cargo.toml

# jj-cache (top-level crate)
cargo test --manifest-path jj-cache/Cargo.toml
```

### Regenerate protobuf definitions

If you edit `.proto` files under `proto/`, run `./proto/generate.sh` to update
the Go stubs. Cargo regenerates the Rust stubs automatically through
`proto/jjserver-proto/build.rs`.

```bash
./proto/generate.sh
```

### Run `jj-server` locally with debug logs

1.  Start `jj-server` with SQLite, local blobs, and debug output from
    `RUST_LOG`:

    ```bash
    mkdir -p /tmp/jjserver-dev/blobs
    RUST_LOG=jj_server=debug,tower_http=info \
      cargo run --manifest-path jj-server/Cargo.toml -- \
      --store-backend=sqlite \
      --sqlite-path=/tmp/jjserver-dev/jjserver.sqlite \
      --blob-store-backend=local \
      --blob-store-dir=/tmp/jjserver-dev/blobs \
      --orchestrator-mode=k8s \
      --bazel-enabled=false \
      --auth-mode=permissive
    ```

    > NOTE: `AuthMode::Permissive` compiles only in debug builds or with
    > `--features permissive-auth`. In permissive mode, `jj-server` accepts
    > `JJ_SERVER_ACTOR_TOKEN=placeholder` for an anonymous caller and rejects any
    > other unverified token.

2.  Compile the client binary that you want to test, then point the binary at
    `127.0.0.1:50051`:

    ```bash
    export JJ_SERVER_ACTOR_TOKEN="placeholder"

    # Default standard jj client
    cargo run --manifest-path client/jj/Cargo.toml --bin jj -- \
      server init --endpoint http://127.0.0.1:50051 --project dev --repo app /tmp/dev-jj

    # Optional lightweight CLI (jj-lite; use a separate directory from jj)
    cargo run --manifest-path client/Cargo.toml --bin jj-lite -- \
      server init --server http://127.0.0.1:50051 --project dev --repo app /tmp/dev-lite

    # Optional local FUSE mount on Linux /dev/fuse
    mkdir -p /tmp/dev-vfs
    RUST_LOG=jj_vfs=debug cargo run --manifest-path jj-vfs/Cargo.toml --bin jj-vfs -- \
      run --server http://127.0.0.1:50051 --project dev --repo app \
      --mountpoint /tmp/dev-vfs -- bash -c 'echo ok > /tmp/dev-vfs/test.txt'
    ```

### Build static binaries with musl

Container images for the demo harness require static binaries for
`x86_64-unknown-linux-musl`. Run `./client/build_musl.sh` to compile standard
`jj` alongside `jj-lite`, `jj-sync`, and `jj-vfs` into `OUT_DIR` (default
`${TMPDIR:-/tmp}/jj-server-work/m3/bin`):

```bash
# Build standard jj, jj-lite, jj-sync, and jj-vfs (default)
./client/build_musl.sh

# Build only standard jj
./client/build_musl.sh --jj-only

# Skip standard jj and build only jj-lite, jj-sync, and jj-vfs
./client/build_musl.sh --lite-only
```

## Iterate locally on a `kind` cluster

Use `kind` to test release images of `jj-server`, `jj-meta`,
`jj-server-operator`, and `jj-cache` under strict `TokenReview` authentication
on Kubernetes. Start with the JJ-only profile below, or enable `jj-meta` and
`jj-server-operator` with PostgreSQL.

### Create the cluster and secret

1.  Create a local cluster in `kind`:

    ```bash
    kind create cluster --name jj-server-dev
    ```

2.  Create the JJ Server namespaces and `jjserver-commit-token-secret`:

    ```bash
    for ns in jj-server-system jj-server-agents; do
      kubectl create namespace "${ns}" --dry-run=client -o yaml | kubectl apply -f -
    done
    kubectl --namespace jj-server-system create secret generic \
      jjserver-commit-token-secret \
      --from-literal=secret="$(openssl rand -hex 32)" \
      --dry-run=client -o yaml | kubectl apply -f -
    ```

### Build and load `jj-server`

Build from the repository root because `jj-server/Dockerfile` copies both
`proto/` and `jj-server/`. Tag every local image as
`localhost/jj-server/<IMAGE>:dev` so `global.imageRegistry=localhost/jj-server`
and `global.imageTag=dev` resolve all images:

```bash
docker build -f jj-server/Dockerfile -t localhost/jj-server/jj-server:dev .
kind load docker-image localhost/jj-server/jj-server:dev --name jj-server-dev
```

If you edit `jj-cache/`, build the `jj-cache` image. Then load that image into
`kind`:

```bash
docker build -f jj-cache/Dockerfile -t localhost/jj-server/jj-cache:dev .
kind load docker-image localhost/jj-server/jj-cache:dev --name jj-server-dev
```

### Build, load, and verify `jj-meta` and `jj-server-operator` on `kind`

Both `jj-meta` and `jj-server-operator` (`manager` and `jjserver-seed`) compile
static musl Rust binaries packaged on `gcr.io/distroless/static-debian12:nonroot`.
The chart also creates `JjRepository/demo-workload`, which pulls
`localhost/jj-server/seed-source:dev` to run the seed Job. Build all four images
from the repository root. Then load those images into `kind`:

```bash
docker build -f jj-server/Dockerfile -t localhost/jj-server/jj-server:dev .
docker build -f jj-meta/Dockerfile -t localhost/jj-server/jj-meta:dev .
docker build -f operator/deploy/Dockerfile -t localhost/jj-server/jj-server-operator:dev .
docker build -f operator/seed-source/Dockerfile -t localhost/jj-server/seed-source:dev operator/seed-source
kind load docker-image \
  localhost/jj-server/jj-server:dev \
  localhost/jj-server/jj-meta:dev \
  localhost/jj-server/jj-server-operator:dev \
  localhost/jj-server/seed-source:dev \
  --name jj-server-dev
```

`jj-meta` requires PostgreSQL, Spanner PGAdapter, or Spanner Graph. To test all
three Rust services on `kind`, deploy a PostgreSQL 17 pod in `jj-server-system`.
Then create the `jjserver-pg-app` secret (key `uri`) that `jj-server`,
`jj-meta`, and the migration Jobs read:

```bash
PG_PASSWORD="$(openssl rand -hex 16)"
kubectl --namespace jj-server-system apply -f - <<EOF
apiVersion: apps/v1
kind: Deployment
metadata:
  name: dev-postgres
spec:
  replicas: 1
  selector:
    matchLabels:
      app: dev-postgres
  template:
    metadata:
      labels:
        app: dev-postgres
    spec:
      containers:
        - name: postgres
          image: postgres:17
          env:
            - name: POSTGRES_USER
              value: jjserver
            - name: POSTGRES_PASSWORD
              value: "${PG_PASSWORD}"
            - name: POSTGRES_DB
              value: jjserver
          ports:
            - containerPort: 5432
          readinessProbe:
            exec:
              command: ["pg_isready", "-U", "jjserver", "-d", "jjserver"]
            periodSeconds: 2
---
apiVersion: v1
kind: Service
metadata:
  name: dev-postgres
spec:
  selector:
    app: dev-postgres
  ports:
    - port: 5432
EOF
kubectl --namespace jj-server-system rollout status deployment/dev-postgres
kubectl --namespace jj-server-system create secret generic jjserver-pg-app \
  --from-literal=uri="postgres://jjserver:${PG_PASSWORD}@dev-postgres.jj-server-system.svc.cluster.local:5432/jjserver?sslmode=disable" \
  --dry-run=client -o yaml | kubectl apply -f -
```

This pod has no volume, so a pod restart deletes the database. Install the
chart with `storage.postgres.cnpg.enabled=false` so the chart reads that secret
and does not create a CloudNativePG cluster:

```bash
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry=localhost/jj-server \
  --set global.imageTag=dev \
  --set namespaces.create=false \
  --set orchestrator.mode=k8s \
  --set bazel.enabled=false \
  --set storage.datastore=postgres \
  --set storage.postgres.cnpg.enabled=false \
  --set storage.blobstore=local \
  --set server.replicas=1 \
  --set server.pdb.enabled=false \
  --set server.nodeSelector=null \
  --set server.resources.requests.cpu=250m \
  --set server.resources.requests.memory=256Mi \
  --set server.resources.limits.cpu=1 \
  --set server.resources.limits.memory=1Gi \
  --set server.objectCacheMaxBytes=134217728 \
  --set meta.enabled=true \
  --set meta.replicas=1 \
  --set meta.pdb.enabled=false \
  --set meta.nodeSelector=null \
  --set meta.resources.requests.cpu=100m \
  --set meta.resources.requests.memory=128Mi \
  --set meta.resources.limits.cpu=500m \
  --set meta.resources.limits.memory=512Mi \
  --set operator.enabled=true \
  --set operator.replicas=1 \
  --set operator.nodeSelector=null \
  --set operator.emitSeedAndGcJobs=false \
  --set client.cacheDaemon.enabled=false \
  --set networkPolicies.enabled=false

kubectl --namespace jj-server-system rollout status deployment/jj-server
kubectl --namespace jj-server-system rollout status deployment/jj-meta
kubectl --namespace jj-server-system rollout status deployment/jj-server-operator
```

### Install a Helm release for JJ only

Install only `jj-server` with SQLite and local blobs. Pass
`--set namespaces.create=false` because the namespaces already exist. The
`--set server.nodeSelector=null` flag clears the default node label
(`jj-server/pool=data`) so the pod schedules on the single node in `kind`:

```bash
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry=localhost/jj-server \
  --set global.imageTag=dev \
  --set namespaces.create=false \
  --set orchestrator.mode=k8s \
  --set bazel.enabled=false \
  --set storage.datastore=sqlite \
  --set storage.blobstore=local \
  --set server.replicas=1 \
  --set server.pdb.enabled=false \
  --set server.nodeSelector=null \
  --set server.resources.requests.cpu=250m \
  --set server.resources.requests.memory=256Mi \
  --set server.resources.limits.cpu=1 \
  --set server.resources.limits.memory=1Gi \
  --set server.objectCacheMaxBytes=134217728 \
  --set meta.enabled=false \
  --set operator.enabled=false \
  --set client.cacheDaemon.enabled=false \
  --set networkPolicies.enabled=false
```

If you test `jj-cache` on `kind`, set `--set client.cacheDaemon.enabled=true`.
The chart then pulls `localhost/jj-server/jj-cache:dev`.

### Authenticate and test from your workstation

Release `jj-server` enforces `AuthMode::Strict`. The Helm chart adds
`jj-server-system/seed` to `ALLOWED_SERVICE_ACCOUNTS` and
`JJ_SERVER_PROJECT_SA_ALLOWLIST`, and grants `jj-server` the
`system:auth-delegator` role for Kubernetes `TokenReview`.

1.  Wait for the pod to start. Then forward both ports:

    ```bash
    kubectl --namespace jj-server-system rollout status deployment/jj-server
    kubectl --namespace jj-server-system port-forward svc/jj-server 50051:50051 &
    kubectl --namespace jj-server-system port-forward svc/jj-server-admin 50052:50052 &
    ```

2.  Mint a ServiceAccount token for `seed` with audience `jj-server`:

    ```bash
    kubectl create token seed \
      --namespace jj-server-system \
      --audience jj-server > /tmp/jjserver-sa.token
    export JJ_SERVER_ACTOR_TOKEN="$(cat /tmp/jjserver-sa.token)"
    export JJ_SERVER_TOKEN_FILE="/tmp/jjserver-sa.token"
    ```

3.  Run standard `jj` (or optional `jj-lite` / `jj-vfs`) compiled on your host
    against `http://127.0.0.1:50051`:

    ```bash
    curl -fsS http://127.0.0.1:50052/healthz
    jj server init \
      --endpoint http://127.0.0.1:50051 \
      --project kind-dev \
      --repo test-repo \
      /tmp/kind-ws
    ```

### Fast rebuild loop on `kind`

-   **Client edits**: When you edit `jj`, `jj-lite`, `jj-vfs`, or `jj-sync`,
    recompile on your workstation with `cargo build`, then run the binary
    against the forwarded port. A cluster restart is not necessary.

-   **Server edits**: When you edit `jj-server/`, rebuild the image. Load the
    image into `kind`. Then restart the deployment:

    ```bash
    docker build -f jj-server/Dockerfile -t localhost/jj-server/jj-server:dev .
    kind load docker-image localhost/jj-server/jj-server:dev --name jj-server-dev
    kubectl --namespace jj-server-system rollout restart deployment/jj-server
    kubectl --namespace jj-server-system rollout status deployment/jj-server
    ```

When you finish, delete the local cluster:

```bash
kind delete cluster --name jj-server-dev
```

## Iterate on 1-node GKE with Agent Substrate

Use a 1-node cluster on GKE Rapid with Agent Substrate `v1.0.1` to test gVisor
sandboxes with standard `jj` (and optional `jj-lite` + `jj-vfs` FUSE). This
setup also tests replacement of Actor JWTs (ES256) in `atenet-egress` and
`demo-agentd` (`:8090`) over `atenet-router`.

### Provision 1-node GKE and Artifact Registry

Before you start, grant the IAM roles in
[GCP IAM requirements](QUICKSTART.md#gcp-iam-requirements).

1.  Set environment variables for your GCP project and dev cluster:

    ```bash
    export PROJECT_ID="<GCP_PROJECT_ID>"
    export REGION="us-central1"
    export ZONE="us-central1-a"
    export CLUSTER_NAME="jj-server-dev"
    export AR_REPO="jj-server"
    export SNAPSHOT_BUCKET="${PROJECT_ID}-${CLUSTER_NAME}-snapshots"
    export IMAGE_PREFIX="${REGION}-docker.pkg.dev/${PROJECT_ID}/${AR_REPO}"
    ```

2.  If the repository in Artifact Registry does not exist, create the
    repository. Then configure Docker:

    ```bash
    gcloud artifacts repositories create "${AR_REPO}" \
      --project="${PROJECT_ID}" \
      --location="${REGION}" \
      --repository-format=docker || true
    gcloud auth configure-docker "${REGION}-docker.pkg.dev" --quiet
    ```

3.  Create a 1-node cluster on GKE Rapid with Workload Identity and Dataplane
    V2. Do not pass `--sandbox=type=gvisor`. Agent Substrate does not support
    GKE Sandbox on worker nodes, and `infra/setup_gcp_demo.sh --profile dev`
    also omits that flag:

    ```bash
    gcloud container clusters create "${CLUSTER_NAME}" \
      --project="${PROJECT_ID}" \
      --location="${ZONE}" \
      --release-channel=rapid \
      --cluster-version=1.37.2-gke.1606000 \
      --num-nodes=1 \
      --machine-type=c3-standard-8 \
      --enable-ip-alias \
      --workload-pool="${PROJECT_ID}.svc.id.goog" \
      --enable-dataplane-v2 \
      --node-labels="jj-server/pool=workers"
    gcloud container clusters get-credentials "${CLUSTER_NAME}" \
      --project="${PROJECT_ID}" \
      --location="${ZONE}"
    ```

    > NOTE: `1.37.2-gke.1606000` is a pinned patch on the `rapid` channel. If
    > GKE retires that patch, you can substitute a current `rapid` version.

### Deploy Agent Substrate `v1.0.1`

Run `infra/setup_gcp_demo.sh` with `--profile dev` against your 1-node cluster.
The `iam` stage creates the snapshot buckets and Workload Identity bindings. The
`substrate` stage installs `kubectl-ate` `v1.0.1` and deploys `ate-system` with
`--sandbox-classes=gvisor`. The `verify` stage verifies `ate-system` rollouts
and the `servicedns` `ClusterTrustBundle`:

```bash
for step in iam substrate verify; do
  PROJECT_ID="${PROJECT_ID}" \
  REGION="${REGION}" \
  ZONE="${ZONE}" \
  CLUSTER_NAME="${CLUSTER_NAME}" \
  SNAPSHOT_BUCKET="${SNAPSHOT_BUCKET}" \
  AR_REPO="${AR_REPO}" \
  ./infra/setup_gcp_demo.sh --profile dev --step "${step}"
done
```

### Create the `jj-server-agents` atespace and 1-replica WorkerPool

1.  Create the `jj-server-agents` namespace. Then apply a 1-replica
    `WorkerPool/agents` for a single node:

    ```bash
    kubectl create namespace jj-server-agents --dry-run=client -o yaml \
      | kubectl apply -f -
    kubectl apply -f - <<'EOF'
    apiVersion: ate.dev/v1
    kind: WorkerPool
    metadata:
      name: agents
      namespace: jj-server-agents
      labels:
        jj-server/workload: agents
    spec:
      replicas: 1
      workerImage: ghcr.io/agent-substrate/substrate/ateworker-gvisor@sha256:fd0c6a46d6c69d485856171e632906e774594bea9d00011a4d7038be3e084a2a
      sandboxClasses:
        - name: gvisor
      template:
        labels:
          jj-server/workload: agents
        nodeSelector:
          jj-server/pool: workers
        resources:
          requests:
            cpu: "1"
            memory: 4Gi
          limits:
            memory: 4Gi
    EOF
    ```

2.  Create the `jj-server-agents` atespace. Then wait for the worker pod:

    ```bash
    kubectl-ate create atespace jj-server-agents || true
    kubectl --namespace jj-server-agents get workerpool agents -w
    ```

### Build, push, and deploy JJ-only `jj-server` in Substrate mode

1.  Build your `jj-server` image. Then push the image to Artifact Registry:

    ```bash
    docker build --platform linux/amd64 \
      -f jj-server/Dockerfile \
      -t "${IMAGE_PREFIX}/jj-server:dev" .
    docker push "${IMAGE_PREFIX}/jj-server:dev"
    ```

2.  Create `jjserver-commit-token-secret` in `jj-server-system`:

    ```bash
    kubectl --namespace jj-server-system create secret generic \
      jjserver-commit-token-secret \
      --from-literal=secret="$(openssl rand -hex 32)" \
      --dry-run=client -o yaml | kubectl apply -f -
    ```

3.  Install only `jj-server` with `orchestrator.mode=substrate`,
    `namespaces.create=false`, and cleared `server.nodeSelector`:

    ```bash
    helm upgrade --install jj-server deploy/charts/jj-server \
      --set global.imageRegistry="${IMAGE_PREFIX}" \
      --set global.imageTag=dev \
      --set namespaces.create=false \
      --set orchestrator.mode=substrate \
      --set bazel.enabled=false \
      --set storage.datastore=sqlite \
      --set storage.blobstore=local \
      --set server.replicas=1 \
      --set server.pdb.enabled=false \
      --set server.nodeSelector=null \
      --set server.resources.requests.cpu=250m \
      --set server.resources.requests.memory=256Mi \
      --set server.resources.limits.cpu=1 \
      --set server.resources.limits.memory=1Gi \
      --set server.objectCacheMaxBytes=134217728 \
      --set meta.enabled=false \
      --set operator.enabled=false \
      --set client.cacheDaemon.enabled=false
    kubectl --namespace jj-server-system rollout status deployment/jj-server
    ```

    This install mounts the `servicedns-ca` `ClusterTrustBundle` from Substrate
    and applies `NetworkPolicy/jj-server-ingress` for `ate-system`. `jj-server`
    verifies Actor JWTs (ES256) from `https://idp.ate-system.svc` for audience
    `jj-server`.

### Build and push the demo harness agent image

Compile static musl binaries for the clients, then run
`demo-harness/stage_and_build.sh` (defaults to `--flavor jj` and
`demo-agent-jj:v0.1.0`). The `demo-harness/` directory holds demo and benchmark
agent images separate from core `jj-server`, `jj-vfs`, `jj-cache`, and `client/`:

```bash
# Demo harness default agent image (standard jj + jj-lite + jj-vfs + jj-sync)
./client/build_musl.sh
./demo-harness/stage_and_build.sh \
  --flavor jj \
  --image "${IMAGE_PREFIX}/demo-agent-jj:dev" \
  --push
```

If you iterate on optional `jj-lite` + `jj-vfs`, run `./client/build_musl.sh
--lite-only`, then stage the demo image with `--flavor jj-lite`:

```bash
./client/build_musl.sh --lite-only
./demo-harness/stage_and_build.sh \
  --flavor jj-lite \
  --image "${IMAGE_PREFIX}/demo-agent-jj-lite:dev" \
  --push
```

### Run and debug inside a Substrate actor

1.  Register a dev `ActorTemplate` pinned to `WorkerPool/agents`:

    ```bash
    cat <<EOF > /tmp/dev-agent-template.yaml
    metadata:
      atespace: jj-server-agents
      name: dev-jj-agent
    workerSelector:
      matchLabels:
        jj-server/workload: agents
    containers:
      - name: guest
        image: ${IMAGE_PREFIX}/demo-agent-jj:dev
        command:
          - /usr/local/bin/entrypoint.sh
        wakeupProbe:
          httpGet:
            path: /healthz
            port: 8090
          timeoutSeconds: 30
        volumeMounts:
          - name: workspace
            mountPath: /workspace
          - name: egress-trust-bundle
            mountPath: /run/ate/egress-trust-bundle
    volumes:
      - name: workspace
        durableDir: {}
      - name: egress-trust-bundle
        systemInfo:
          dataSources:
            - trustBundle:
                names:
                  - egress-mitm.ate.dev
                  - system-roots.ate.dev
                path: trust-bundle.pem
    resources:
      limits:
        cpuMillicores: 1000
        memoryBytes: 536870912
    EOF
    kubectl-ate create actor-template -f /tmp/dev-agent-template.yaml
    ```

2.  Create the actor. Attach an `EgressPolicy` for `jj-server:50051` with
    `actorJwt` replacement. Then resume the actor:

    ```bash
    cat <<'EOF' > /tmp/dev-egress-policy.json
    {
      "metadata": {"atespace": "jj-server-agents", "name": "default"},
      "rules": [
        {
          "http": {
            "hostnames": ["jj-server.jj-server-system.svc.cluster.local"],
            "ports": {"numbers": [50051]},
            "effects": {
              "replaceHeaders": [
                {
                  "header": "authorization",
                  "prefix": "Bearer ",
                  "actorJwt": {
                    "audiences": ["jj-server"],
                    "expirationSeconds": 900
                  }
                }
              ]
            }
          }
        }
      ]
    }
    EOF
    kubectl-ate create actor dev-jj --template=dev-jj-agent -a jj-server-agents
    kubectl-ate create egress-policy dev-jj -a jj-server-agents -f /tmp/dev-egress-policy.json
    kubectl-ate resume actor dev-jj -a jj-server-agents
    ```

3.  Tunnel to `demo-agentd` on port `8090`, initialize a standard `jj` direct
    workspace, record a commit, and inspect the log:

    ```bash
    kubectl-ate proxy actor dev-jj 18090:8090 -a jj-server-agents &
    curl -fsS http://127.0.0.1:18090/healthz

    curl -fsS -X POST http://127.0.0.1:18090/run \
      -H 'Content-Type: application/json' \
      -d '{
        "task_id": "dev-smoke-1",
        "commands": [
          "/bin/bash",
          "-c",
          "jj server init --endpoint http://jj-server.jj-server-system.svc.cluster.local:50051 --project dev --repo app /workspace/direct && cd /workspace/direct && echo hi > a.txt && jj describe -m \"dev smoke\" && jj new && jj log"
        ],
        "workdir": "/workspace",
        "timeout_sec": 120,
        "sync": true
      }'
    ```

    Inside the actor, `jj` (and optional `jj-lite` or `jj-vfs`) detects
    `/run/ate/egress-trust-bundle/trust-bundle.pem` and sends
    `Authorization: Bearer ate-egress-replace`. `atenet-egress` replaces that
    header with a signed JWT (ES256) for the actor before the proxy forwards
    requests to `jj-server`.

### Fast iteration and cleanup on 1-node GKE

-   **Server edits**: When you edit `jj-server/`, build an immutable tag (for
    example, `dev-2`). Push the tag. Then update the deployment image:

    ```bash
    docker build --platform linux/amd64 \
      -f jj-server/Dockerfile \
      -t "${IMAGE_PREFIX}/jj-server:dev-2" .
    docker push "${IMAGE_PREFIX}/jj-server:dev-2"
    kubectl --namespace jj-server-system set image \
      deployment/jj-server jj-server="${IMAGE_PREFIX}/jj-server:dev-2"
    kubectl --namespace jj-server-system rollout status deployment/jj-server
    ```

-   **Client edits**: When you edit `jj`, `jj-lite`, `jj-vfs`, or `jj-sync`, run
    these steps:

    1.  Run `./client/build_musl.sh` (pass `--jj-only` for `jj` only, or
        `--lite-only` to skip `jj`).
    2.  Run `./demo-harness/stage_and_build.sh` (defaults to `--flavor jj`, or
        pass `--flavor jj-lite` for optional FUSE mode) with
        `--image "${IMAGE_PREFIX}/<IMAGE>:<TAG>"` and `--push`.
    3.  Delete `dev-jj-agent` and `dev-jj`, then recreate both resources with
        the new image tag.
    4.  Run `POST /run` again.

-   **Cleanup**: When you finish, delete the actor and the dev cluster:

    ```bash
    kubectl-ate delete actor dev-jj -a jj-server-agents
    gcloud container clusters delete "${CLUSTER_NAME}" \
      --project="${PROJECT_ID}" \
      --location="${ZONE}"
    ```

## Debug failures

### Commands for live inspection

-   **Health and stats for `jj-server`**: Query
    `http://127.0.0.1:50052/healthz`, `/statz`, `/perfz`, and `/graphz` through
    port-forward.
-   **Server logs**: Stream logs with
    `kubectl --namespace jj-server-system logs -f deployment/jj-server`,
    `deployment/jj-meta`, or `deployment/jj-server-operator`.
-   **Egress logs for Substrate**: Inspect replacement of Actor JWTs and egress
    denials with
    `kubectl --namespace ate-system logs -l app=atenet-egress --tail=100`.
-   **Status of `jj-vfs`**: Inspect write-journal depth, cache hits, and flush
    errors with `jj-vfs status --socket <VFS_SOCK>`.
-   **Verbosity flags**: Set `RUST_LOG=jj_server=debug`,
    `RUST_LOG=jj_vfs=debug`, or `RUST_LOG=jj_cache=debug` on local runs.

### Common errors and fixes

-   **`Unauthenticated` on local `jj-server` in debug mode**:
    -   **Cause**: The client failed closed with no token, or received a token
        value other than `placeholder`.
    -   **Fix**: For a debug build with `--auth-mode=permissive`, export
        `JJ_SERVER_ACTOR_TOKEN=placeholder`. On `kind`, mint a `seed` token.
-   **`PermissionDenied` on admin port `:50052`**:
    -   **Cause**: Admin gRPC rejects Actor JWTs and commit-scoped tokens.
    -   **Fix**: Authenticate Admin RPCs with a ServiceAccount token on the
        Kubernetes allowlist (for example, `jj-server-system/seed`).
-   **`CreateContainerConfigError` on `jj-server` pod**:
    -   **Cause**: `jjserver-commit-token-secret` does not exist in
        `jj-server-system`.
    -   **Fix**: Before you install the chart, create
        `jjserver-commit-token-secret` with a `secret` key.
-   **`jj-server` pod stays `Pending` on a 1-node cluster**:
    -   **Cause**: Default values in Helm pin `jj-server` to
        `jj-server/pool=data`.
    -   **Fix**: Pass `--set server.nodeSelector=null` to
        `helm upgrade --install`.
-   **`EPERM` inside a FUSE mount on gVisor**:
    -   **Cause**: A non-auto mode for UID/GID attributes conflicts with user
        namespaces in gVisor.
    -   **Fix**: Keep `--attr-id-mode=auto` (the default on `jj-vfs`) so gVisor
        uses outer KUID and KGID.
-   **Format error in a workspace between `jj-lite` and standard `jj`**:
    -   **Cause**: Standard `jj` rejects directories that contain
        `.jj/jj-server.json`.
    -   **Fix**: Keep checkouts for `jj-lite` and standard `jj` in separate
        directories.

## Pre-upload checklist

1.  Verify that no temporary files or `target/` directories exist inside the
    repository.

2.  Format all seven Rust manifests and all Go module trees before you commit
    (or run `./tools/ci.sh --go` to verify Go formatting across all 15 modules):

    ```bash
    cargo fmt --manifest-path jj-server/Cargo.toml --all
    cargo fmt --manifest-path jj-meta/Cargo.toml --all
    cargo fmt --manifest-path operator/Cargo.toml --all
    cargo fmt --manifest-path client/Cargo.toml --all
    cargo fmt --manifest-path jj-vfs/Cargo.toml --all
    cargo fmt --manifest-path client/jj/Cargo.toml --all
    cargo fmt --manifest-path jj-cache/Cargo.toml --all
    gofmt -w proto demo-harness build deploy tools fixtures tests
    ```

3.  Run `cargo clippy --locked --all-targets -- -D warnings` and `cargo test` on
    each Rust crate that you edited.

4.  If you edit Helm charts or values, run `./deploy/validate_helm.sh` and
    `./deploy/validate_infra_helm.sh`.

5.  Run the hygiene stage and local CI parity stages before you open a pull
    request:

    ```bash
    ./tools/ci.sh --hygiene
    make ci
    ```

## Contributor License Agreement

Contributions require a signed
[Google Contributor License Agreement](https://cla.developers.google.com/about)
(CLA). You or your employer retain copyright to each contribution. The CLA
grants permission to use and distribute your contribution in this project.
Check or sign an agreement at <https://cla.developers.google.com/>.

## Community guidelines

This project follows the
[Google Open Source Community Guidelines](https://opensource.google/conduct/).

## Source code headers

Add the Apache 2.0 notice below to every authored source file (`.rs`, `.go`,
`.proto`, `.sql`, `.sh`, `.py`, `.jsonnet`, `.libsonnet`, `.bazel`,
`Dockerfile`, and `Makefile`). Skip generated files (for example, `*.pb.go`).
Place the notice after any shebang, `# syntax=...`, or `-- SQLFORMAT:OFF`
line, and use the comment prefix for the file format (`//`, `--`, or `#`).

```text
Copyright 2026 Google LLC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
```
