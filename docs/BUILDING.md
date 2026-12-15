# Build, test, and CI guide

This guide covers local builds, unit tests, container image builds, GitHub
Actions workflows, and the optional downstream build overlay for JJ Server. Read
[Architecture](ARCHITECTURE.md) for system components and data flows.

[TOC]

## Prerequisites

Install these toolchains before you run full local builds or CI parity checks:

| Tool | Minimum version | Required for |
| :--- | :--- | :--- |
| Rust (`rustc`, `cargo`, `rustfmt`, `clippy`) | Stable | `jj-server`, `jj-meta`, `operator`, `jj-vfs`, `client`, `jj`, and `jj-cache` crates |
| `x86_64-unknown-linux-musl` target + `musl-tools` | Linux x86_64 | Static client binaries via `./client/build_musl.sh` and host musl builds of `jj-meta` and `operator` (Dockerfiles install musl inside the builder stage) |
| `protoc` (`protobuf-compiler` + `libprotobuf-dev`) | 3.x | Rust `tonic-build` codegen and `./proto/generate.sh` |
| `protoc-gen-go` + `protoc-gen-go-grpc` | Latest | Go protobuf stub generation via `./proto/generate.sh` |
| Go (`go`, `gofmt`) | 1.27 | All 15 Go modules (`proto`, `demo-harness`, `build`, `deploy`, `tools`, `fixtures`, `tests`) |
| Python 3 + `PyYAML` | 3.11 | Helm manifest checks and shell script syntax audit |
| Docker Engine + Buildx (`crane` optional) | 24.0 | Local container builds (`./tools/build_all_images.sh`) |
| Helm v3 | 3.14 | Chart lint, template checks (`deploy/charts/`), and `operator` golden Helm parity tests |
| `kubeconform` + `jsonnet` | Latest | Strict Kubernetes schema checks and Jsonnet parity checks |
| PostgreSQL (`initdb`, `pg_ctl`) | 16 or 17 | Live PostgreSQL store tests in `jj-server` and `jj-meta` |
| `bazel-build-storage` + `/usr/bin/jj` (optional) | Latest | Host-binary CAS mirror and CLI parity tests in `jj-server` |

## Build and test components locally

Keep build artifacts outside the repository root so `git status` stays clean.
Export `CARGO_TARGET_DIR` to a temporary directory before you run `cargo`:

```bash
export CARGO_TARGET_DIR="${TMPDIR:-/tmp}/jj-server-target"
```

### Rust workspaces and static musl binaries

The repository organizes Rust code into seven independent Cargo workspaces plus
the shared `proto/jjserver-proto` crate:

-   `jj-server/Cargo.toml`: gRPC commit store, object store, and workspace
    execution server.
-   `jj-meta/Cargo.toml`: pure-Rust provenance gRPC and HTTP service (static
    musl binary on `gcr.io/distroless/static-debian12:nonroot`).
-   `operator/Cargo.toml`: pure-Rust Kubernetes operator (`manager` and
    `jjserver-seed` static musl binaries on
    `gcr.io/distroless/static-debian12:nonroot`).
-   `client/Cargo.toml`: optional lightweight workspace with `jj-client-common`,
    `jj-lite` (zero `jj-lib` dependency), and `jj-sync`.
-   `jj-vfs/Cargo.toml`: top-level standalone pure-Rust FUSE 7.31 daemon.
-   `client/jj/Cargo.toml`: default standalone `jj` CLI with `jj-lib` and
    `jj-cli`.
-   `jj-cache/Cargo.toml`: top-level per-node shared read-cache DaemonSet.

Run format checks, strict Clippy lints, and locked tests on any manifest:

```bash
for manifest in \
  jj-server/Cargo.toml \
  jj-meta/Cargo.toml \
  operator/Cargo.toml \
  client/Cargo.toml \
  jj-vfs/Cargo.toml \
  client/jj/Cargo.toml \
  jj-cache/Cargo.toml; do
  cargo fmt --manifest-path "${manifest}" --all -- --check
  cargo clippy --manifest-path "${manifest}" --workspace --locked --all-targets -- -D warnings
  JJSERVER_ALLOW_MISSING_BACKENDS=1 cargo test --manifest-path "${manifest}" --workspace --locked
done
```

> NOTE: `jj-server` and `jj-meta` store tests launch ephemeral PostgreSQL
> instances via `initdb` and `pg_ctl` (from `PG17_BIN_DIR`,
> `/usr/lib/postgresql/{17,16}/bin`, or `PATH`). Set `TEST_DATABASE_URL` to run
> the live `/healthz` drain test against an external PostgreSQL database.
>
> Export `JJSERVER_ALLOW_MISSING_BACKENDS=1` to skip Rust `jj-meta` pgadapter
> tests when local Spanner Emulator, PGAdapter, or PostgreSQL binaries are
> absent. Keep `helm` v3 on `PATH` (or set `HELM_BIN`) for `operator` golden
> Helm parity tests.
>
> Two `jj-server` tests require host binaries (`bazel-build-storage` with
> `local-cas/storage.jsonnet` and `/usr/bin/jj`). Skip those tests without those
> binaries with `--skip
> cas_mirror::tests::bazel_build_storage_live_enqueue_and_mirror_tree_roundtrip`
> and `--skip
> workspaces::tests::wp2_3_git_sha1_compatibility_vectors_and_jj_cli_parity`.

Compile static `x86_64-unknown-linux-musl` binaries for demo agent and builder
images (`./client/build_musl.sh` builds standard `jj` alongside `jj-lite`,
`jj-sync`, and `jj-vfs` by default):

```bash
# Build standard jj, jj-lite, jj-sync, and jj-vfs into $OUT_DIR
OUT_DIR="${TMPDIR:-/tmp}/jj-server-musl-bin" ./client/build_musl.sh

# Build only standard jj, or skip standard jj for lightweight binaries only
OUT_DIR="${TMPDIR:-/tmp}/jj-server-musl-bin" ./client/build_musl.sh --jj-only
OUT_DIR="${TMPDIR:-/tmp}/jj-server-musl-bin" ./client/build_musl.sh --lite-only
```

### Go modules

The repository contains 15 Go modules (`proto`, `demo-harness`,
`demo-harness/{demo-agentd,demo-subagent-broker,demo-subagent-mcp}`,
`demo-harness/{linux_kernel_replay,max_parallel_bench}`,
`build/{bazel-build,buildd}`,
`build/bazel-build-rbe/scheduler/bazel-build-admin`, `deploy/git-server`,
`tools/git-sync`, `fixtures`, and `tests/{modality_matrix,spanner_graph_e2e}`).

Run Go format checks and race-enabled tests across every module:

```bash
./tools/ci.sh --go
```

Install `protoc-gen-go` and `protoc-gen-go-grpc` on `PATH` before you regenerate
Go protobuf stubs. After you edit `.proto` files under `proto/`, run:

```bash
./proto/generate.sh
```

### Helm v3 charts

Check both the application chart (`deploy/charts/jj-server/`) and the
infrastructure and embedded RBE charts (`deploy/charts/jj-server-infra/` and
`deploy/charts/jj-server/charts/bazel-build/`):

```bash
./deploy/validate_helm.sh
./deploy/validate_infra_helm.sh
```

## Build container images locally

This open-source project does not publish prebuilt JJ Server container images.
Build and push the 14 core and demo harness images (11 core platform images and
3 `demo-*` harness images) to your Docker/OCI registry. Supported registries
include Docker Hub, GHCR, GCP Artifact Registry, AWS ECR, Harbor, and
`localhost/jj-server` for `kind`. Then pass
`--set global.imageRegistry=<YOUR_REGISTRY>` to Helm.

Helm pulls public upstream third-party images directly without user builds:
`ghcr.io/buildbarn/*`, CloudNativePG (`ghcr.io/cloudnative-pg/postgresql`),
Agent Substrate (`ghcr.io/agent-substrate/substrate/*`), Spanner Omni
(`us-docker.pkg.dev/spanner-omni/*`), PGAdapter
(`gcr.io/cloud-spanner-pg-adapter/pgadapter`), OpenTelemetry Collector
(`docker.io/otel/opentelemetry-collector-contrib`), and Debian/Busybox
(`docker.io/library/debian`, `docker.io/library/busybox`).

Use `./tools/build_all_images.sh` to build all 14 core and demo harness images
plus 1 optional benchmark image with exact Dockerfile paths, contexts, and
stage helpers. Temporary stage directories always live under `${TMPDIR:-/tmp}`
outside the repository.

Common invocations:

```bash
# Print every image target, Dockerfile, and build context
./tools/build_all_images.sh --list

# Preview exact staging and docker commands without executing them
./tools/build_all_images.sh --dry-run

# Build selected core Rust services locally
./tools/build_all_images.sh --only jj-server,jj-meta,jj-server-operator

# Build static musl distroless jj-meta, jj-server-operator, and seed-source images for kind
docker build -f jj-meta/Dockerfile -t localhost/jj-server/jj-meta:dev .
docker build -f operator/deploy/Dockerfile -t localhost/jj-server/jj-server-operator:dev .
docker build -f operator/seed-source/Dockerfile -t localhost/jj-server/seed-source:dev operator/seed-source
kind load docker-image \
  localhost/jj-server/jj-meta:dev \
  localhost/jj-server/jj-server-operator:dev \
  localhost/jj-server/seed-source:dev \
  --name jj-server-dev

# Build all 14 core and demo harness images locally for kind (compiles musl binaries if missing)
./tools/build_all_images.sh --build-musl --registry localhost/jj-server --tag dev

# Build and push all 14 core and demo harness images to your registry
./tools/build_all_images.sh --build-musl --registry <YOUR_REGISTRY> --tag v0.1.0 --push

# When bazel.enabled=true, push the pinned hermetic RBE action runner
./build/bazel-build-rbe/runner/build_and_push_runner.sh \
  push <YOUR_REGISTRY>/bazel-build-runner:ubuntu24.04

# Deploy with Helm pointing at your registry
helm upgrade --install jj-server deploy/charts/jj-server \
  --set global.imageRegistry=<YOUR_REGISTRY>

# Include the optional benchmark harness image (max-parallel-bench)
./tools/build_all_images.sh --include-optional --build-musl --tag dev
```

The table below lists all 15 supported image targets across the 14 repository
Dockerfiles:

| Image | Tier | Dockerfile | Build context or helper | Notes |
| :--- | :--- | :--- | :--- | :--- |
| `jj-server` | Core | `jj-server/Dockerfile` | `.` | Rust release build that copies `proto/` and `jj-server/`. |
| `jj-cache` | Core | `jj-cache/Dockerfile` | `.` | Rust release build that copies `proto/`, `jj-server/`, and `jj-cache/`. |
| `jj-meta` | Core | `jj-meta/Dockerfile` | `.` | Static musl Rust binary on `gcr.io/distroless/static-debian12:nonroot` that copies `proto/` and `jj-meta/`. |
| `jj-server-operator` | Core | `operator/deploy/Dockerfile` | `.` | Static musl Rust `manager` and `jjserver-seed` binaries on `gcr.io/distroless/static-debian12:nonroot` that copy `proto/` and `operator/`. |
| `seed-source` | Core | `operator/seed-source/Dockerfile` | `operator/seed-source` | Distroless seed archive image (`/seed/demo-workload.tar.gz`) on `gcr.io/distroless/static-debian12:nonroot` for `JjRepository`. |
| `bazel-build` | Core | `build/bazel-build/image/Dockerfile` | `.` | Static Go coordinator that copies `proto/`, `build/buildd/`, and `build/bazel-build/`. |
| `bazel-build-runner` | Core | `build/bazel-build-rbe/runner/Dockerfile` | `build/bazel-build-rbe/runner` | Hermetic Ubuntu 24.04 runner base. Run `build/bazel-build-rbe/runner/build_and_push_runner.sh` with `crane` for the pinned digest. |
| `bazel-build-admin` | Core | `build/bazel-build-rbe/scheduler/bazel-build-admin/Dockerfile` | `build/bazel-build-rbe/scheduler/bazel-build-admin` | Static Go RBE scheduler admin and drain CLI. |
| `git-server` | Core | `deploy/git-server/Dockerfile` | `deploy/git-server` | Go smart-HTTP Git bridge server. |
| `git-sync` | Core | `tools/git-sync/Dockerfile` | `tools/git-sync` | Go Git-to-JJ-Server synchronization CLI. |
| `jj-server-builder` | Core | `build/buildd/image/Dockerfile` | `build/buildd/image/build_image.sh --stage-only` | Stages musl `jj-lite` (installed at `/usr/local/bin/jj`) and `jj-sync` binaries plus Bazel 9.3.3, `bazel-buildd`, and `jj-server-rbe-cred-helper`. |
| `demo-agent-jj` | Core (demo harness, default agent) | `demo-harness/Dockerfile` | `demo-harness/stage_and_build.sh --flavor jj` | Demo harness default agent image (`client.flavor=jj`). Stages musl `jj`, `jj-lite`, `jj-sync`, and `jj-vfs` plus Go `demo-agentd`, `demo-meta`, and `demo-subagent-mcp`. |
| `demo-agent-jj-lite` | Core (demo harness, optional FUSE agent) | `demo-harness/Dockerfile` | `demo-harness/stage_and_build.sh --flavor jj-lite` | Demo harness lightweight FUSE agent image (`client.flavor=jj-lite`). Stages musl `jj-lite`, `jj-sync`, and `jj-vfs` plus Go `demo-agentd`, `demo-meta`, and `demo-subagent-mcp`. |
| `demo-subagent-broker` | Core (demo harness, optional) | `demo-harness/demo-subagent-broker/Dockerfile` | `demo-harness/demo-subagent-broker` | Optional static Go demo subagent broker for Agent Substrate (deployed in `jj-server-system` only when `demoHarness.subagentBroker.enabled=true`). |
| `max-parallel-bench` | Optional (demo harness) | `demo-harness/max_parallel_bench/Dockerfile` | `.` | Parallel benchmark harness that copies `proto/`, `demo-harness/max_parallel_bench/`, and `tools/git-sync/`. |

## CI/CD with GitHub Actions and local parity

Four workflow and automation files under `.github/` enforce continuous checks
on GitHub:

| File | Triggers | Responsibility |
| :--- | :--- | :--- |
| `.github/workflows/ci.yml` | `push` (`main`), `pull_request`, `workflow_dispatch` | Runs hygiene, `jj-server` (with `postgres:16`, without two host-binary tests), and six Rust workspaces (`jj-meta`, `operator` with Helm v3, `client`, `jj-vfs`, `jj`, `jj-cache`). Also runs static musl builds, 15 Go modules, and Helm v3 checks. |
| `.github/workflows/license-headers.yml` | `pull_request` | Checks changed authored source files for Apache 2.0 Google LLC license headers (skips generated files, for example `*.pb.go`). |
| `.github/workflows/containers.yml` | `pull_request`, `push` (`v*` tags), `workflow_dispatch` | Checks all 14 core and demo harness container builds with Buildx `mode=max` GHA layer caches (including Rust Cargo layers for `jj-meta` and `jj-server-operator`). Publish jobs push images on tag pushes or manual dispatch with `push=true` when you set `vars.CONTAINER_REGISTRY`. |
| `.github/dependabot.yml` | Weekly | Opens dependency update PRs for GitHub Actions, Cargo (8 manifests), Go modules (10 service and demo harness modules), and 13 Dockerfiles. |

### Run local CI parity checks

`tools/ci.sh` mirrors `.github/workflows/ci.yml` stage by stage and prints a
pass/fail summary at the end. Run the script directly or through `make`:

```bash
# Run every CI stage locally
make ci

# Run individual stages
make ci-hygiene
make ci-rust
make ci-rust-musl
make ci-go
make ci-helm

# Combine stage flags directly
./tools/ci.sh --hygiene --helm
```

## Optional downstream build overlay

Downstream contributors can keep optional overlay files for local builds and
temporary dev-VM scripts in a checkout. `.gitignore` excludes those overlay
files and local output directories so upstream Git commits and GitHub pull
requests stay clean.

Git tracks open-source files without interference, such as
`.github/workflows/ci.yml`, `.env.example`, and `Cargo.lock` manifests.

Run `./tools/ci.sh --hygiene` before you push commits or open a pull request.
The hygiene stage checks shell script syntax with `bash -n` and runs offline
shell unit tests.
