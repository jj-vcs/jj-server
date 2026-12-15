# Quick start

This guide explains how to run `jj-server` and standard `jj` on a local
workstation. This guide also covers container image builds and deployment on
Kubernetes with Helm v3. Read [Architecture](docs/ARCHITECTURE.md) for system
design and component boundaries.

[TOC]

## Prerequisites

Install the tools that match your target environment:

-   **Local workstation**:
    -   **Rust**: `cargo` and `rustc` from the current stable toolchain. CI
        tests only the stable toolchain.
    -   **Protobuf**: `protoc` on `PATH` for `proto/jjserver-proto`.
    -   **FUSE (optional)**: If you mount optional `jj-vfs` workspaces, use
        Linux with `/dev/fuse`.
-   **Kubernetes cluster**:
    -   **CLI tools**: `kubectl`, `helm` v3, and `docker`.
    -   **Container registry**: A Docker/OCI registry that your cluster can pull
        from (for example, Docker Hub, GHCR, GCP Artifact Registry, AWS ECR,
        Harbor, or `localhost/jj-server` for `kind`).
    -   **Cluster provider**: `kind` for a local cluster, or `gcloud` for GKE.
    -   **GCP IAM roles**: For GKE, grant the roles in
        [GCP IAM requirements](#gcp-iam-requirements) first.

## Configure environment variables (GCP / GKE)

Skip this section and [GCP IAM requirements](#gcp-iam-requirements) for a local
workstation run or a `kind` cluster.

Before you run a GCP command or script, copy [`.env.example`](.env.example) to
`../.env` (outside the repository) or
`${XDG_CONFIG_HOME:-$HOME/.config}/jj-server/env`, or point
`JJ_SERVER_ENV_FILE` to your file:

```bash
cp .env.example ../.env
# Edit ../.env and set GCP_PROJECT_ID, GCP_REGION, and GCP_ZONE.
# The kube context, image registry, and GCS bucket derive from those values.
```

All live runbooks source `tools/lib/load_env.sh`, which resolves
`JJ_SERVER_ENV_FILE` -> `../.env` ->
`${XDG_CONFIG_HOME:-$HOME/.config}/jj-server/env`. Caller environment variables
always take precedence over file values. `infra/setup_gcp_demo.sh` also reads
`GKE_CLUSTER_NAME` and the repository name in an Artifact Registry value of
`IMAGE_REGISTRY` from that file.

## GCP IAM requirements

> IMPORTANT: Grant these IAM roles before you run a GCP step in this guide.
> Without these roles, `infra/setup_gcp_demo.sh`, image pushes, and
> `helm upgrade --install` fail with permission errors. A local workstation run
> and a `kind` cluster need no GCP IAM roles.

### Roles for the operator

The operator is the user or service account that runs `gcloud`, `docker push`,
`helm`, and [`infra/setup_gcp_demo.sh`](infra/setup_gcp_demo.sh). Grant these 9
roles on the GCP project to the operator:

-   **`roles/serviceusage.serviceUsageAdmin`**: Enables the required GCP APIs.
-   **`roles/container.admin`**: Creates the GKE cluster and node pools. Helm
    also uses this role to install CRDs, `ClusterRole` resources, and
    `ClusterRoleBinding` resources.
-   **`roles/compute.networkAdmin`**: Creates the Cloud Router and Cloud NAT for
    private GKE nodes.
-   **`roles/artifactregistry.admin`**: Creates the Artifact Registry
    repository, pushes images, and grants pull access to GKE nodes.
-   **`roles/storage.admin`**: Creates the GCS buckets and sets IAM policies on
    those buckets.
-   **`roles/iam.serviceAccountAdmin`**: Creates the GCP service accounts and
    sets Workload Identity policies on those accounts.
-   **`roles/iam.serviceAccountUser`**: Attaches the node service account to GKE
    nodes.
-   **`roles/resourcemanager.projectIamAdmin`**: Grants project roles to the
    service accounts that the script creates.
-   **`roles/monitoring.editor`**: Gives access to Cloud Monitoring. The cluster
    runs Managed Service for Prometheus.

Add `roles/spanner.admin` only when you set `ENABLE_SPANNER_API=1`.

### Grant the operator roles with `gcloud`

A project owner runs these steps in a `bash` shell. The commands read
`GCP_PROJECT_ID` from your env file:

1.  Load the env file into your shell. Then print the project ID. If the output
    is the placeholder `my-gcp-project`, set `GCP_PROJECT_ID` in the env file.
    Then repeat this step in a new shell, because the loader runs one time for
    each shell:

    ```bash
    source ./tools/lib/load_env.sh
    echo "${GCP_PROJECT_ID}"
    ```

2.  Sign in to `gcloud`. Then select the project:

    ```bash
    gcloud auth login
    gcloud config set project "${GCP_PROJECT_ID}"
    ```

3.  Grant the 9 roles to the operator. Replace `<OPERATOR_EMAIL>` with the
    email of the operator (use `serviceAccount:` in place of `user:` for a
    service account):

    ```bash
    OPERATOR_MEMBER="user:<OPERATOR_EMAIL>"
    for role in \
      roles/serviceusage.serviceUsageAdmin \
      roles/container.admin \
      roles/compute.networkAdmin \
      roles/artifactregistry.admin \
      roles/storage.admin \
      roles/iam.serviceAccountAdmin \
      roles/iam.serviceAccountUser \
      roles/resourcemanager.projectIamAdmin \
      roles/monitoring.editor; do
      gcloud projects add-iam-policy-binding "${GCP_PROJECT_ID}" \
        --member="${OPERATOR_MEMBER}" \
        --role="${role}" \
        --condition=None
    done
    ```

4.  Verify the grants:

    ```bash
    gcloud projects get-iam-policy "${GCP_PROJECT_ID}" \
      --flatten="bindings[].members" \
      --filter="bindings.members:${OPERATOR_MEMBER}" \
      --format="value(bindings.role)"
    ```

5.  As the operator, repeat step 1 in your own shell. Then sign in for `gcloud`
    and for Application Default Credentials:

    ```bash
    gcloud auth login
    gcloud auth application-default login
    gcloud config set project "${GCP_PROJECT_ID}"
    ```

`infra/setup_gcp_demo.sh` grants the same 9 roles in one command. The script
also reads the project ID from the env file. The script first looks for these
tools on `PATH`: `gcloud`, `kubectl`, `gke-gcloud-auth-plugin`, `helm`, `go`,
`openssl`, `curl`, `sha256sum`, and `git`:

```bash
./infra/setup_gcp_demo.sh --step operator-iam --operator user:<OPERATOR_EMAIL>
```

### Required GCP APIs

The `apis` step of `infra/setup_gcp_demo.sh` enables these 12 APIs:
`compute`, `container`, `artifactregistry`, `storage`, `iam`, `iamcredentials`,
`sts`, `cloudresourcemanager`, `serviceusage`, `monitoring`, `logging`, and
`cloudtrace` (each with the `.googleapis.com` suffix). The step also enables
`spanner.googleapis.com` when you set `ENABLE_SPANNER_API=1`.

### Runtime identities that the setup script configures

The `network` and `iam` steps of `infra/setup_gcp_demo.sh` create these runtime
identities and grants. You do not grant these roles by hand:

-   **`ate-gke-node`** (service account for GKE nodes):
    `roles/container.defaultNodeServiceAccount` on the project and
    `roles/artifactregistry.reader` on the repository.
-   **`ate-snapshot-transfer`** (snapshots for Agent Substrate):
    `roles/storage.objectAdmin` and `roles/storage.bucketViewer` on the snapshot
    bucket. The Kubernetes service account `ate-system/ate-api-server` gets the
    same bucket roles and `roles/iam.serviceAccountTokenCreator` on this
    account.
-   **`ate-system/atelet`** (Kubernetes service account):
    `roles/storage.objectViewer` on the `-assets` bucket and
    `roles/artifactregistry.reader` on the repository.
-   **`jj-server-gcs`** (only with `--enable-gcs`): `roles/storage.objectAdmin`
    on the blob bucket. The Kubernetes service accounts
    `jj-server-system/jj-server` and `jj-server-system/jj-meta` get
    `roles/iam.workloadIdentityUser` on this account. Pass the account email to
    Helm with `storage.gcs.serviceAccountAnnotation`.
-   **`bazel-build-otel`** (only with Bazel): `roles/cloudtrace.agent` on the
    project. The Kubernetes service account `jj-server-build/otel-collector`
    gets `roles/iam.workloadIdentityUser` on this account.

## Run locally on a workstation

Use this path to run `jj-server` and standard `jj` without a cluster, a database
server, or a MinIO instance.

1.  Set `CARGO_TARGET_DIR` outside the repository so build outputs stay out of
    version control:

    ```bash
    export CARGO_TARGET_DIR="${TMPDIR:-/tmp}/jj-server-target"
    ```

2.  Start `jj-server` in debug mode with SQLite and local storage for blobs:

    ```bash
    mkdir -p /tmp/jjserver-quick/blobs
    cargo run --manifest-path jj-server/Cargo.toml -- \
      --store-backend=sqlite \
      --sqlite-path=/tmp/jjserver-quick/jjserver.sqlite \
      --blob-store-backend=local \
      --blob-store-dir=/tmp/jjserver-quick/blobs \
      --orchestrator-mode=k8s \
      --bazel-enabled=false \
      --auth-mode=permissive
    ```

    > NOTE: Debug builds of `jj-server` include `--auth-mode=permissive` and
    > accept the bearer token `placeholder` for an anonymous caller. Release
    > images omit permissive authentication and require `strict` mode.

3.  In a second terminal, verify the admin endpoints for health and statistics
    on port `50052`:

    ```bash
    curl -fsS http://127.0.0.1:50052/healthz
    curl -fsS http://127.0.0.1:50052/statz
    ```

4.  Compile standard `jj` and add `${CARGO_TARGET_DIR}/debug` to `PATH`:

    ```bash
    export CARGO_TARGET_DIR="${TMPDIR:-/tmp}/jj-server-target"
    cargo build --manifest-path client/jj/Cargo.toml --bin jj
    export PATH="${CARGO_TARGET_DIR}/debug:${PATH}"
    ```

5.  Export the local token, then initialize a standard `jj` workspace against
    `127.0.0.1:50051`:

    ```bash
    export JJ_SERVER_ACTOR_TOKEN="placeholder"
    jj server init \
      --endpoint http://127.0.0.1:50051 \
      --project demo \
      --repo hello \
      /tmp/jjserver-ws
    ```

6.  Create a file inside `/tmp/jjserver-ws`, record a commit, and inspect the
    history:

    ```bash
    cd /tmp/jjserver-ws
    printf 'hello jj server\n' > hello.txt
    jj status
    jj describe -m "Add hello.txt"
    jj new
    jj log
    ```

### Try optional `jj-lite` or `jj-vfs` FUSE

You can also test the optional lightweight CLI (`jj-lite`, zero `jj-lib`) or the
pure-Rust FUSE daemon (`jj-vfs`) against the same local `jj-server`.

-   **Lightweight client (`jj-lite`)**: Compile `client/Cargo.toml`, then
    initialize a separate directory because standard `jj` and `jj-lite` use
    different workspace formats:

    ```bash
    cargo build --manifest-path client/Cargo.toml --bins
    "${CARGO_TARGET_DIR}/debug/jj-lite" server init \
      --server http://127.0.0.1:50051 \
      --project demo \
      --repo hello \
      /tmp/jjserver-lite
    cd /tmp/jjserver-lite && "${CARGO_TARGET_DIR}/debug/jj-lite" log
    ```

-   **FUSE workspace (`jj-vfs`)**: On Linux with `/dev/fuse`, compile top-level
    `jj-vfs/Cargo.toml`, then mount a temporary workspace:

    ```bash
    cargo build --manifest-path jj-vfs/Cargo.toml --bin jj-vfs
    mkdir -p /tmp/jjserver-vfs
    "${CARGO_TARGET_DIR}/debug/jj-vfs" run \
      --server http://127.0.0.1:50051 \
      --project demo \
      --repo hello \
      --mountpoint /tmp/jjserver-vfs \
      -- bash -c 'echo "via fuse" > /tmp/jjserver-vfs/fuse.txt && ls -la /tmp/jjserver-vfs'
    ```

## Provision a GKE cluster and platform add-ons

Skip this section for a local workstation run or a `kind` cluster.

> IMPORTANT: Verify two GKE limits before you run `infra/setup_gcp_demo.sh`:
>
> 1.  **GCP compute quota**: `--profile full` requests 41 nodes (~1,000 vCPUs
>     across `e2`, `n2`, `n2d`, and `c3` machines plus local SSDs). That size
>     exceeds default quotas on a new GCP project. Use `--profile dev` on a new
>     project. To run `--profile full`, request quota increases first.
> 2.  **Pinned GKE version**: `infra/setup_gcp_demo.sh` defaults to
>     `GKE_VERSION=1.37.2-gke.1606000` on the `rapid` channel. If GKE retires
>     that patch, pass a current `rapid` version through `GKE_VERSION=<version>`.

Run `infra/setup_gcp_demo.sh` with one of two profiles:

-   **Dev profile (`--profile dev`)**: Provisions a 1-node `c3-standard-8`
    cluster for development that fits default quotas on a new GCP project.
-   **Full profile (`--profile full`)**: Provisions a 41-node cluster with all
    7 node pools, CNPG, MinIO Operator, `cert-manager`, and Agent Substrate
    `v1.0.1`.

```bash
# 1-node c3-standard-8 dev cluster (fits default GCP project quotas)
./infra/setup_gcp_demo.sh --profile dev

# Full 41-node cluster with all 7 node pools and platform add-ons
./infra/setup_gcp_demo.sh --profile full
```

When you deploy the full stack, install cluster-level `NetworkPolicy` and
`WorkerPool` resources with `deploy/charts/jj-server-infra/`:

```bash
# Default Agent Substrate mode (WorkerPools and platform NetworkPolicies)
helm upgrade --install jj-server-infra deploy/charts/jj-server-infra

# Pure Kubernetes mode (platform NetworkPolicies without Substrate WorkerPools)
helm upgrade --install jj-server-infra deploy/charts/jj-server-infra \
  --set orchestrator.mode=k8s
```

## Deploy on Kubernetes with Helm v3

### Build and push project images to your registry

This open-source project does not publish prebuilt JJ Server container images.
Build and push the 14 project-built images (11 core platform images and 3
`demo-*` harness images) to your Docker/OCI registry. Supported registries
include Docker Hub, GHCR, GCP Artifact Registry, AWS ECR, Harbor, and
`localhost/jj-server` for `kind`. Then pass
`--set global.imageRegistry="${IMAGE_REGISTRY}"` to Helm.

Helm pulls all third-party images directly from public upstream registries
without user builds: `ghcr.io/buildbarn/*`, CloudNativePG, Agent Substrate,
Spanner Omni, PGAdapter, OpenTelemetry Collector, and Debian/Busybox.

Before you push images or run Helm, load `.env` in a `bash` shell. That loader
sets `${IMAGE_REGISTRY}`, `${GCP_PROJECT_ID}`, `${GCP_ZONE}`,
`${GKE_CLUSTER_NAME}`, and `${GCS_BUCKET}` from your env file. For a non-GCP
registry or `kind`, export `IMAGE_REGISTRY` directly instead:

```bash
source ./tools/lib/load_env.sh

# Build static musl client binaries and push all 14 core and demo harness images
./tools/build_all_images.sh \
  --build-musl \
  --registry "${IMAGE_REGISTRY}" \
  --tag v0.1.0 \
  --push

# Required only when bazel.enabled=true: push the pinned RBE action runner
./build/bazel-build-rbe/runner/build_and_push_runner.sh \
  push "${IMAGE_REGISTRY}/bazel-build-runner:ubuntu24.04"
```

`build_and_push_runner.sh push` prints `<RUNNER_DIGEST>` after the script
verifies the pushed image. Every install with `bazel.enabled=true` requires that
digest in `bazel-build.images.runner`. The three flags
`bazel-build.observability.gcpProject`, `bazel-build.observability.gcpZone`, and
`bazel-build.observability.clusterName` overwrite `gkeIssuer`, `gkeJwksUri`,
`ciServiceAccount`, and `otelGcpServiceAccount` automatically. Those flags
remove every `my-gcp-project` default from the rendered manifests.

`jj-server`, `jj-meta`, and `jj-server-operator` (`manager` and `jjserver-seed`)
are pure-Rust services. `jj-meta`, `jj-server-operator`, and `seed-source` use
`gcr.io/distroless/static-debian12:nonroot`. For a local `kind` cluster, build
and load the three control-plane images plus `seed-source` from the repository
root:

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

### Create namespaces and the commit-token secret

Before you deploy `jj-server` onto a fresh cluster, create the namespaces and
the commit-token secret that `Deployment/jj-server` mounts:

```bash
for ns in jj-server-system jj-server-agents jj-server-build; do
  kubectl create namespace "${ns}" --dry-run=client -o yaml | kubectl apply -f -
done
kubectl --namespace jj-server-system create secret generic \
  jjserver-commit-token-secret \
  --from-literal=secret="$(openssl rand -hex 32)" \
  --dry-run=client -o yaml | kubectl apply -f -

# Required only for orchestrator.mode=substrate (the default)
kubectl label namespace jj-server-system ate.dev/api-access=true --overwrite
```

Pass `--set namespaces.create=false` to `helm upgrade --install` because these
namespaces already exist. Select one of these deployment profiles:

### Default stack

Deploy the default configuration (`substrate`, standard `jj` with `direct`
working copy, `bazel.enabled=true`, `postgres`, `minio`):

```bash
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry="${IMAGE_REGISTRY}" \
  --set namespaces.create=false \
  --set bazel-build.observability.gcpProject="${GCP_PROJECT_ID}" \
  --set bazel-build.observability.gcpZone="${GCP_ZONE}" \
  --set bazel-build.observability.clusterName="${GKE_CLUSTER_NAME}" \
  --set bazel-build.images.runner="${IMAGE_REGISTRY}/bazel-build-runner@sha256:<RUNNER_DIGEST>"
```

To deploy the optional demo harness subagent broker (`demo-subagent-broker`) in
`jj-server-system`, add `--set demoHarness.subagentBroker.enabled=true` and
`--set agentRuntime.geminiApiKeyCredentialUri=secret://jj-server/gemini-api-key`.

### Optional `jj-lite` with FUSE virtual workspaces

Select the optional lightweight `jj-lite` client and `jj-vfs` FUSE mount mode:

```bash
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry="${IMAGE_REGISTRY}" \
  --set namespaces.create=false \
  --set client.flavor=jj-lite \
  --set bazel-build.observability.gcpProject="${GCP_PROJECT_ID}" \
  --set bazel-build.observability.gcpZone="${GCP_ZONE}" \
  --set bazel-build.observability.clusterName="${GKE_CLUSTER_NAME}" \
  --set bazel-build.images.runner="${IMAGE_REGISTRY}/bazel-build-runner@sha256:<RUNNER_DIGEST>"
```

### Pure Kubernetes with default `jj`

Deploy without Agent Substrate resources and with the default `jj` client image:

```bash
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry="${IMAGE_REGISTRY}" \
  --set namespaces.create=false \
  --set orchestrator.mode=k8s \
  --set bazel-build.observability.gcpProject="${GCP_PROJECT_ID}" \
  --set bazel-build.observability.gcpZone="${GCP_ZONE}" \
  --set bazel-build.observability.clusterName="${GKE_CLUSTER_NAME}" \
  --set bazel-build.images.runner="${IMAGE_REGISTRY}/bazel-build-runner@sha256:<RUNNER_DIGEST>"
```

### Lightweight stack without Bazel

Deploy without `bazel-build`, PostgreSQL, or MinIO for quick tests on a cluster:

```bash
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry="${IMAGE_REGISTRY}" \
  --set namespaces.create=false \
  --set orchestrator.mode=k8s \
  --set bazel.enabled=false \
  --set storage.datastore=sqlite \
  --set storage.blobstore=local
```

> NOTE: Default pods request `jj-server/pool=data` nodes and multiple replicas.
> [Contribute to JJ Server](CONTRIBUTING.md) documents single-node setups for
> `kind` and GKE.

### Spanner Graph on Spanner Omni and GCS

1.  Install Spanner Omni `2026.r5.2` in `spanner-ns`:

    ```bash
    ./deploy/spanner-omni/install.sh --dry-run
    SPANNER_OMNI_ALLOW_LIVE=1 ./deploy/spanner-omni/install.sh
    ```

2.  Install JJ Server with `spanner-graph` and a GCS bucket (default `jj`
    client):

    ```bash
    helm upgrade --install jj-server deploy/charts/jj-server \
      --set global.imageRegistry="${IMAGE_REGISTRY}" \
      --set namespaces.create=false \
      --set orchestrator.mode=k8s \
      --set bazel.enabled=false \
      --set storage.datastore=spanner-graph \
      --set storage.blobstore=gcs \
      --set storage.gcs.bucket="${GCS_BUCKET}" \
      --set storage.spanner.projectId="${GCP_PROJECT_ID}"
    ```

If your Helm binary supports only `template`, `lint`, and `package`, pipe
`helm template` into `kubectl apply`:

```bash
helm template jj-server deploy/charts/jj-server --include-crds \
  --set global.imageRegistry="${IMAGE_REGISTRY}" \
  --set orchestrator.mode=k8s \
  --set bazel.enabled=false \
  --set storage.datastore=sqlite \
  --set storage.blobstore=local \
  | kubectl apply -f -
```

### Optional in-cluster Git bridge

`./deploy/git-server/deploy.sh` loads `.env` and replaces `my-gcp-project`
before the script applies the Git bridge manifests.

If you deploy the optional in-cluster Git bridge, run that script:

```bash
./deploy/git-server/deploy.sh
```

## Verify the deployment

1.  Run the offline script that verifies the chart from the repository root:

    ```bash
    ./deploy/validate_helm.sh
    ```

2.  Wait for the Rust control-plane deployments to start. Then forward port
    `50052` to your workstation:

    ```bash
    kubectl --namespace jj-server-system rollout status deployment/jj-server
    kubectl --namespace jj-server-system rollout status deployment/jj-meta
    kubectl --namespace jj-server-system rollout status deployment/jj-server-operator
    kubectl --namespace jj-server-system port-forward svc/jj-server-admin 50052:50052
    ```

3.  Query the live health, metric, and Spanner Graph endpoints in a second
    terminal:

    ```bash
    curl -fsS http://127.0.0.1:50052/healthz
    curl -fsS http://127.0.0.1:50052/statz
    curl -fsS http://127.0.0.1:50052/graphz
    ```

## Next steps

-   Read [Architecture](docs/ARCHITECTURE.md) for system diagrams, client
    internals, storage schemas, and security boundaries.
-   Read [Contribute to JJ Server](CONTRIBUTING.md) to edit JJ crates and
    rebuild images. That guide covers `kind` and a 1-node cluster on GKE with
    Agent Substrate.
-   Read [JJ Server overview](README.md) for deployment toggles and benchmark
    suites.
