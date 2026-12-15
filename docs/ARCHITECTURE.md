# Architecture

<!-- disableFinding(LINK_RELATIVE_G3DOC) -->

JJ Server deploys version control, provenance, agent sandboxes, and optional
remote builds with Helm v3. For setup steps, read
[Quick start](../QUICKSTART.md), [Build, test, and CI](BUILDING.md), and
[Contribute to JJ Server](../CONTRIBUTING.md).

[TOC]

## Component reference

JJ Server separates version control, provenance, agent sandboxes, and optional
remote builds into distinct services. Each table below lists ports, namespaces,
node pools, and roles verified against `deploy/charts/jj-server/`.

### Control plane

Control-plane services run in `jj-server-system` and manage versioned data,
provenance, reconciliation, and Git interoperability.

| Component | Language | Ports and endpoints | Namespace and pool | Role |
| :--- | :--- | :--- | :--- | :--- |
| `jj-server` | Rust | `:50051` data gRPC, `:50052` admin gRPC and HTTP (`/healthz`, `/statz`, `/perfz`, `/graphz`) | `jj-server-system`, `data` | Serves commits, trees, objects, operations, and workspaces (`4` replicas default). |
| `jj-meta` | Rust | `:50053` gRPC, `:8080` HTTP (`/healthz`, `/readyz`, `/graphz`) | `jj-server-system`, `data` | Pure-Rust provenance service (static musl binary on `gcr.io/distroless/static-debian12:nonroot`) for agent sessions, tool calls, and reviews (`2` replicas default). |
| `jj-server-operator` | Rust | `:8080` metrics, `:8081` HTTP (`/healthz`, `/readyz`) | `jj-server-system`, `system` | Pure-Rust operator (`manager` and `jjserver-seed` static musl binaries on `gcr.io/distroless/static-debian12:nonroot`) that reconciles `JjServer`, `JjMeta`, `JjRepository`, and `JjVfs` CRDs, plus `<projectId>-seed` Job and `<projectId>-gc` CronJob. |
| `git-server` | Go | `:8080` HTTP | Optional standalone | Serves smart-HTTP Git repositories (`UID/GID 10001:10001`). |
| `git-sync` | Go | CLI | Batch or host | Synchronizes external Git repositories into `jj-server`. |

### Client and virtual filesystem layer

The core client stack consists of top-level `jj-vfs/` and `jj-cache/` beside
`jj-server/`, plus `client/` binaries (`jj`, `jj-lite`, and `jj-sync`). The
default profile uses standard `jj` with a `direct` working copy
(`client.flavor=jj`, `client.mountMode=direct`, `demo-agent-jj`). The chart also
supports an optional FUSE profile (`client.flavor=jj-lite`,
`client.mountMode=fuse`, `demo-agent-jj-lite`).

| Component | Path and language | Socket or port | Scope | Role |
| :--- | :--- | :--- | :--- | :--- |
| `jj-vfs` | `jj-vfs/`, Rust | Unix control socket | Top-level FUSE daemon (`demo-agent-jj-lite`) | Pure-Rust FUSE 7.31 daemon (`--attr-id-mode=auto` for gVisor user namespaces). |
| `jj` | `client/jj/`, Rust | Direct gRPC to `:50051` | Default client (`demo-agent-jj`) | Full CLI built with `jj-lib`, `jj-cli`, and store factories for `jjserver`. Uses a `direct` workspace on disk. |
| `jj-lite` | `client/`, Rust | Direct gRPC to `:50051` | Optional client (`demo-agent-jj-lite`) and `jj-server-builder` | Lightweight CLI with zero `jj-lib` dependency. Also installed at `/usr/local/bin/jj` in `jj-server-builder` because `bazel-buildd` runs `jj server materialize`. |
| `jj-sync` | `client/`, Rust | `/run/jj-server/sync.sock` | Inside demo agent and builder images | Local daemon that batches workspace snapshots and background synchronization. |
| `jj-cache` | `jj-cache/`, Rust | `/run/jj-cache/jj-cache.sock`, `:50062` HTTP metrics and `/healthz` | `jj-server-system` DaemonSet (`workers` and `builders` pools) | Top-level shared read cache per node (`512Mi` memory, `16Gi` disk, mode `0666`). |

### Demo and benchmark harness

The `demo-harness/` tree provides demo and benchmark components separate from
the core `jj-server`, `jj-vfs`, `jj-cache`, and `client/` platform. Demo agent sandboxes run
in `jj-server-agents`, and optional `demo-subagent-broker` deploys into
`jj-server-system` only when `demoHarness.subagentBroker.enabled=true` (default
`false`). The `demo-harness/` directory also holds the standalone
`linux_kernel_replay/` and `max_parallel_bench/` benchmark suites.

| Component | Language | Ports and transport | Namespace and pool | Role |
| :--- | :--- | :--- | :--- | :--- |
| `demo-agentd` | Go | `:8090` HTTP (`/healthz`, `/run`, `/status`, `/cancel`, `DEMO_AGENTD_PORT`) | Inside demo agent sandboxes (`UID/GID 1000:1000`) | Runs demo and benchmark tasks and streams status over `atenet-router` mTLS (`orchestrator.substrate.demoAgentdPort`) or pod networking. |
| `demo-init`, `demo-load`, `demo-feature` | Bash | CLI inside sandbox | Inside demo agent sandboxes | Helper scripts that initialize demo workspaces, load fixtures, and run feature workflows. |
| `demo-meta` | Go | gRPC client to `:50053` | Inside demo agent sandboxes | Records demo provenance metadata in `jj-meta`. |
| `demo-subagent-mcp` | Go | stdio MCP | Inside demo agent sandboxes | Exposes subagent tools over stdio and calls `demo-subagent-broker` on `:8095`. |
| `demo-subagent-broker` | Go | `:8095` HTTP (`/healthz`, API) | `jj-server-system`, `system` (optional, `demoHarness.subagentBroker.enabled=true`) | Spawns bounded child actors in `substrate` mode (`maxDepth=1`, `maxChildrenPerParent=16`, `maxGlobalActive=64`) with `demoHarness.agyModel` (default `gemini-4-hydrogen`). |
| `linux_kernel_replay` (`demo-harness/linux_kernel_replay/`) | Go + Bash | gRPC client to `:50051` | External benchmark driver | Replays `torvalds/linux` commit history against Spanner Graph and PostgreSQL 17. |
| `max_parallel_bench` (`demo-harness/max_parallel_bench/`) | Go + Bash | gRPC/HTTP to `ate-api-server`, Kubernetes API, and `:50051` | Optional Job or external driver (`max-parallel-bench` image) | Runs symmetric benchmarks for parallel writes and multi-way merges across `substrate` actors and `k8s` gVisor pods. |

### Remote build subsystem

When `bazel.enabled=true`, Helm deploys the optional `bazel-build` coordinator
in `jj-server-system`, warm builders (`jj-server-builder`), and the embedded
`bazel-build` RBE subchart in `jj-server-build`. When `bazel.enabled=false`,
Helm omits every component in this table.

| Component | Language or source | Ports and endpoints | Namespace and pool | Role |
| :--- | :--- | :--- | :--- | :--- |
| `bazel-build` | Go | `:50056` gRPC (`jjserver.build.v1.Builds`), `:8081` admin HTTP (`/healthz`) | `jj-server-system`, `system` | Coordinates warm builders (`2` replicas), mints commit tokens on `:50052`, and logs builds to `jj-meta`. |
| `bazel-buildd` (`jj-server-builder`) | Go + Bazel 9.3.3 | `:8080` HTTP | `substrate`: `jj-server-agents` `WorkerPool/builders` (atespace `jj-server-build`), `k8s`: `jj-server-build` Pods (`builders` pool) | Warm builder with `jj-server-rbe-cred-helper`, `jj-sync`, and `jj-lite` at `/usr/local/bin/jj` for `jj server materialize`. |
| `bazel-build-storage` | Upstream RBE storage | `:8981` gRPC, `:9980` diagnostics | `jj-server-build`, `cas` | StatefulSet (`4` replicas, `1050Gi` local SSD each) for CAS, AC, FSAC, and ISCC. |
| `bazel-build-scheduler` | Upstream RBE scheduler | `:8982` client gRPC, `:8983` worker gRPC, `:8984` queue state, `:9980` diagnostics | `jj-server-build`, `cas` | Routes remote build actions to worker pools (`1` replica). |
| `bazel-build-worker` and `bazel-build-worker-large` | Upstream RBE worker + `bazel-build-runner` | `:9980` diagnostics | `jj-server-build`, `build` and `build-large` | Executes gVisor actions (`240` small replicas, `8` large replicas) with `bazel-build-runner` (`UID/GID 65534:65534`, zero compilers). |
| `bazel-build-frontend` | Upstream RBE frontend | `:8980` builders, `:8990` CAS mirror, `:8970` external, `:9980` diagnostics | `jj-server-build`, `cas` | Verifies JWTs and fronts storage and scheduler (`3` replicas). |
| `bazel-build-remote-asset` | Upstream RBE asset proxy | `:8986` gRPC, `:9980` diagnostics | `jj-server-build`, `cas` | Fetches and caches external Bazel modules and archives (`1` replica). |
| `bazel-build-portal` and `bazel-build-portal-pg` | Upstream RBE portal + CNPG | `:8081` UI HTTP, `:8082` BES gRPC, `:5432` PostgreSQL | `jj-server-build`, `system` and `data` | Ingests Build Event Stream data and serves build history UI. |
| `otel-collector` | OpenTelemetry Contrib | `:4317` OTLP gRPC, `:8888` metrics, `:13133` health | `jj-server-build`, `system` | Collects traces (`2` replicas) and exports spans to Cloud Trace via Workload Identity. |
| `jwks-ate-idp`, `jwks-gke`, `jwks-google` | Upstream JWKS sync | CronJob (`*/5 * * * *`) | `jj-server-build`, `system` | Syncs OIDC JWKS into ConfigMaps for `bazel-build-frontend` and `bazel-build-remote-asset`. |
| `bazel-build-admin` | Go | gRPC client to `:8984` | Ad-hoc Job or CLI | Inspects health of the worker fleet and drains workers through `bazel-build-scheduler`. |

### Image ownership

This open-source project does not host prebuilt container images for JJ Server.
Users build all project images from source and push those images to a chosen
OCI registry. Supported registries include Docker Hub, GHCR, GCP Artifact
Registry, AWS ECR, Harbor, and `localhost/jj-server` for `kind`. At deploy
time, users pass `--set global.imageRegistry=<YOUR_REGISTRY>` to Helm.

Build and push all 14 core and demo harness images:

```bash
./tools/build_all_images.sh --build-musl --registry <YOUR_REGISTRY> --tag v0.1.0 --push
```

If you deploy with `bazel.enabled=true`, build and push the runner image for
RBE:

```bash
./build/bazel-build-rbe/runner/build_and_push_runner.sh push <YOUR_REGISTRY>/bazel-build-runner:ubuntu24.04
```

Helm pulls public third-party images directly from upstream registries. The
table below separates user-built images from public images on upstream
registries.

| Ownership | Registry or source | Images |
| :--- | :--- | :--- |
| User-built project images | `<YOUR_REGISTRY>` via `global.imageRegistry` | 11 core platform images: `jj-server`, `jj-cache`, `jj-meta`, `jj-server-operator`, `seed-source`, `bazel-build`, `bazel-build-runner`, `bazel-build-admin`, `git-server`, `git-sync`, `jj-server-builder`. 3 demo and benchmark harness images (`demo-harness/`): `demo-agent-jj` (default), `demo-agent-jj-lite` (optional FUSE), `demo-subagent-broker` (optional). 1 optional benchmark image (`demo-harness/max_parallel_bench/`): `max-parallel-bench`. |
| Public upstream RBE images | `ghcr.io` | `ghcr.io/buildbarn/bb-storage`, `ghcr.io/buildbarn/bb-scheduler`, `ghcr.io/buildbarn/bb-worker`, `ghcr.io/buildbarn/bb-runner-installer`, `ghcr.io/buildbarn/bb-remote-asset`, `ghcr.io/buildbarn/bb-portal`, `ghcr.io/buildbarn/sync-jwks-to-configmap`. |
| Public upstream Agent Substrate images | `ghcr.io` | `ghcr.io/agent-substrate/substrate/ateworker-gvisor`, `ghcr.io/agent-substrate/substrate/ateapi`, `ghcr.io/agent-substrate/substrate/ate-idp-server`, `ghcr.io/agent-substrate/substrate/atenet`, `ghcr.io/agent-substrate/substrate/envoy-dataplane`, `ghcr.io/agent-substrate/substrate/atelet`. |
| Public upstream storage and database images | `ghcr.io`, `gcr.io`, `us-docker.pkg.dev`, `quay.io`, `docker.io` | `ghcr.io/cloudnative-pg/postgresql`, `gcr.io/cloud-spanner-pg-adapter/pgadapter`, `us-docker.pkg.dev/spanner-omni/images/spanner-omni-server`, `quay.io/minio/operator`, `docker.io/chainguard/minio`, `docker.io/chainguard/minio-client`. |
| Public upstream utility and telemetry images | `docker.io` | `docker.io/otel/opentelemetry-collector-contrib`, `docker.io/library/debian`, `docker.io/library/busybox`. |

### Security and authentication model

`deploy/charts/jj-server/values.schema.json` and `_helpers.tpl` enforce these
invariants at render time in Helm:

-   **Strict authentication**:
    -   **Release images**: `security.authMode` stays locked to `"strict"`
        (`AuthMode::Strict`). `AuthMode::Permissive` compiles only in debug
        builds or with `--features permissive-auth`.
-   **Dual authentication**:
    -   **`substrate` mode**: `jj-server`, `jj-meta`, `bazel-build`, and
        optional `demo-subagent-broker` verify ES256 Actor JWTs from
        `https://idp.ate-system.svc` with the `servicedns-ca`
        `ClusterTrustBundle`. Inside actors, clients send
        `Authorization: Bearer ate-egress-replace` and `atenet-egress` replaces
        the header with a signed Actor JWT for audiences `jj-server`,
        `jj-server-build`, or `jj-server-subagents`.
    -   **`k8s` mode**: Services verify projected tokens for Kubernetes
        ServiceAccounts through `TokenReview` (`system:auth-delegator`
        ClusterRole) for allowlisted ServiceAccounts (`jj-server-agent`,
        `jj-server-builder`, `bazel-build`, `jj-server-operator`, and `seed`).
-   **Commit-scoped tokens**:
    -   **Mint and scope**: `bazel-build` mints short-lived HMAC tokens
        (`COMMIT_TOKEN_TTL=30m`) through `jj-server-admin` (`:50052`) backed by
        `jjserver-commit-token-secret`. Admin port `:50052` rejects both Actor
        JWTs and commit tokens.
-   **Pod security**:
    -   **Control-plane containers**: Pods run with `runAsNonRoot: true`,
        UID/GID/fsGroup `65532:65532`, `readOnlyRootFilesystem: true`,
        `allowPrivilegeEscalation: false`, `capabilities.drop: [ALL]`, and
        `seccompProfile.type: RuntimeDefault`. `jj-meta` and
        `jj-server-operator` (`manager` and `jjserver-seed`) ship as static musl
        Rust binaries on `gcr.io/distroless/static-debian12:nonroot`.
-   **NetworkPolicies**:
    -   **Service isolation**: Default policies restrict ingress and egress per
        workload (`jj-server`, `jj-meta`, `bazel-build`, optional
        `demo-subagent-broker`, `jj-cache`, PostgreSQL, MinIO, PGAdapter,
        sandboxes, and every RBE component).
-   **Connection budget for CNPG**:
    -   **Formula**: When `storage.datastore=postgres`, Helm verifies
        `server.replicas * server.dbMaxConns + meta.replicas * meta.maxConns +
        adminReservedConns <= storage.postgres.cnpg.maxConnections` with
        `adminReservedConns >= 10`. The default budget is
        `4 * 40 + 2 * 20 + 10 = 210 <= 250`.

## Deployment topologies

The six diagrams below map each supported Helm toggle and local workflow.

### Default GCP and GKE architecture

The default deployment combines `orchestrator.mode=substrate`,
`client.flavor=jj`, `client.mountMode=direct`, `bazel.enabled=true`,
`storage.datastore=postgres`, and `storage.blobstore=minio`. Diagram 1a shows
the four installation stages, and Diagram 1b shows the runtime topology across
namespaces and node pools on GKE.

#### Diagram 1a: Installation sequence on GCP and GKE

```mermaid
flowchart TB
    S1["Step 1: Build and push project images to YOUR_REGISTRY<br/>./tools/build_all_images.sh --build-musl --registry YOUR_REGISTRY --tag v0.1.0 --push<br/>./build/bazel-build-rbe/runner/build_and_push_runner.sh push YOUR_REGISTRY/bazel-build-runner:ubuntu24.04"]
    S2["Step 2: Provision GCP, GKE 1.37+, and node pools<br/>./infra/setup_gcp_demo.sh --profile full<br/>Pools: system, data, workers, builders, cas, build, build-large<br/>Helm chart: deploy/charts/jj-server-infra"]
    S3["Step 3: Install cluster add-ons and secrets<br/>cert-manager v1.21.3, CloudNativePG 0.29.2, MinIO Operator 7.1.1<br/>Agent Substrate v1.0.1 in ate-system, WorkerPool/agents, WorkerPool/builders<br/>Secret: jjserver-commit-token-secret"]
    S4["Step 4: Deploy jj-server chart and Substrate policy<br/>helm upgrade --install jj-server deploy/charts/jj-server<br/>--set global.imageRegistry=YOUR_REGISTRY<br/>Optional broker: --set demoHarness.subagentBroker.enabled=true<br/>kubectl ate create access-policy -a jj-server-build -f files/substrate-access-policy.yaml"]

    S1 --> S2 --> S3 --> S4
```

#### Diagram 1b: Runtime topology on GCP and GKE

```mermaid
flowchart TB
    DRIVER["External demo or benchmark driver<br/>(kubectl-ate or test harness)"]

    subgraph NS_ATE["Namespace: ate-system (Agent Substrate v1.0.1)"]
        ATEAPI["ate-api-server<br/>:443"]
        ATEIDP["ate-idp-server<br/>https://idp.ate-system.svc"]
        ATERTR["atenet-router<br/>:8444 mTLS"]
        ATEEGR["atenet-egress<br/>ES256 JWT + API key"]
    end

    subgraph NS_AGENTS["Namespace: jj-server-agents (gVisor WorkerPools)"]
        subgraph POOL_WRKR["Pool: workers (atespace: jj-server-agents)"]
            AGENT["WorkerPool/agents (14x)<br/>demo-agent-jj (demo-harness)<br/>demo-agentd :8090, jj direct, jj-sync<br/>demo-subagent-mcp, demo-meta"]
        end
        subgraph POOL_BLDR["Pool: builders (atespace: jj-server-build)"]
            BLDD["WorkerPool/builders (10x)<br/>jj-server-builder, bazel-buildd :8080<br/>Bazel 9 + jj-lite (/usr/local/bin/jj)"]
        end
    end

    subgraph NS_SYS["Namespace: jj-server-system"]
        subgraph POOL_SYS["Pool: system"]
            OP["jj-server-operator (Rust distroless)<br/>manager + jjserver-seed, :8080/:8081<br/>CRDs, seed, GC"]
            BBC["bazel-build coordinator<br/>:50056 gRPC / :8081 admin"]
            SBR["demo-subagent-broker (optional)<br/>:8095 (demoHarness.subagentBroker.enabled=true)"]
        end
        subgraph POOL_DATA["Pool: data"]
            JJS["jj-server (Rust, 4x)<br/>:50051 gRPC / :50052 admin"]
            JJM["jj-meta (Rust distroless, 2x)<br/>:50053 gRPC / :8080 HTTP"]
            PG["CNPG jjserver-pg (2x)<br/>:5432"]
            MINIO["MinIO Tenant<br/>:80 / :9000"]
        end
        subgraph POOL_CACHE["DaemonSet: workers and builders pools"]
            CACHE["jj-cache<br/>/run/jj-cache/jj-cache.sock<br/>:50062 metrics"]
        end
    end

    subgraph NS_BUILD["Namespace: jj-server-build"]
        subgraph POOL_CAS["Pool: cas"]
            RBEFE["bazel-build-frontend (3x)<br/>:8980 / :8990 / :8970"]
            RBEST["bazel-build-storage (4x)<br/>:8981"]
            RBESC["bazel-build-scheduler (1x)<br/>:8982 / :8983 / :8984"]
            RBERA["bazel-build-remote-asset (1x)<br/>:8986"]
        end
        subgraph POOL_WRK["Pools: build and build-large (gVisor)"]
            RBEW["bazel-build-worker (240x)<br/>bazel-build-worker-large (8x)<br/>bazel-build-runner"]
        end
        subgraph POOL_OBS["Pools: system and data"]
            PORTAL["bazel-build-portal :8081/:8082<br/>+ bazel-build-portal-pg :5432"]
            OTEL["otel-collector (2x)<br/>:4317 OTLP to Cloud Trace"]
            JWKS["jwks-ate-idp and jwks-gke<br/>CronJobs (*/5 * * * *)"]
        end
    end

    GEMINI["Gemini API<br/>generativelanguage.googleapis.com:443"]

    DRIVER -->|"gRPC :443"| ATEAPI
    DRIVER -->|"PodCertificate mTLS :8444"| ATERTR
    ATERTR -->|"HTTP :8090"| AGENT
    SBR -.->|"gRPC :443 / mTLS :8444"| ATEAPI
    SBR -.-> ATERTR
    AGENT -->|"Unix socket"| CACHE
    AGENT -->|"egress proxy"| ATEEGR
    ATEEGR -->|"ES256 Actor JWT :50051"| JJS
    ATEEGR -->|"ES256 Actor JWT :50053"| JJM
    ATEEGR -->|"ES256 Actor JWT :50056"| BBC
    ATEEGR -.->|"ES256 Actor JWT :8095"| SBR
    ATEEGR -->|"x-goog-api-key :443"| GEMINI
    CACHE -->|"gRPC :50051"| JJS
    JJS --> PG
    JJS --> MINIO
    JJM --> PG
    JJM --> MINIO
    JJS -->|"CAS mirror :8990"| RBEFE
    OP -->|"admin :50052"| JJS
    BBC -->|"mint token :50052"| JJS
    BBC -->|"provenance :50053"| JJM
    BBC -->|"gRPC :443 / mTLS :8444"| ATEAPI
    BBC --> ATERTR
    ATERTR -->|"HTTP :8080"| BLDD
    BLDD -->|"egress proxy"| ATEEGR
    ATEEGR -->|"Actor JWT :8980/:8986 / BES :8082"| RBEFE
    ATEEGR --> RBERA
    ATEEGR --> PORTAL
    RBEFE --> RBEST
    RBEFE --> RBESC
    RBEFE -->|"OTLP :4317"| OTEL
    RBERA --> RBEST
    RBEW -->|"worker :8983"| RBESC
    RBEW -->|"CAS :8981"| RBEST
    PORTAL --> RBEST
    PORTAL --> RBESC
    JWKS -->|"OIDC JWKS"| ATEIDP
    JWKS -->|"ConfigMaps"| RBEFE
    JWKS --> RBERA

    style SBR stroke-dasharray: 5 5
    style DRIVER stroke-dasharray: 5 5
```

`infra/setup_gcp_demo.sh --profile full` provisions seven node pools on GKE:

| Node pool | Default count | Machine type | Local SSD or sandbox | Workloads |
| :--- | :--- | :--- | :--- | :--- |
| `system` | `2` | `e2-standard-8` | Standard | `jj-server-operator`, `bazel-build`, optional `demo-subagent-broker`, `bazel-build-portal`, `otel-collector`, JWKS CronJobs, cluster operators. |
| `data` | `3` | `n2-standard-8` | `200GB` `pd-ssd` | `jj-server`, `jj-meta`, CNPG `jjserver-pg`, `bazel-build-portal-pg`, `spanner-pgadapter`. |
| `workers` | `7` | `c3-standard-8` | Standard (Agent Substrate runs gVisor) | `WorkerPool/agents` (`14` replicas) and `jj-cache` DaemonSet. |
| `builders` | `5` | `c3-highmem-8` | Standard (Agent Substrate runs gVisor) | `WorkerPool/builders` (`10` replicas) and `jj-cache` DaemonSet. |
| `cas` | `4` | `n2-standard-32` | `4` local SSDs | `bazel-build-storage`, `bazel-build-scheduler`, `bazel-build-frontend`, `bazel-build-remote-asset`. |
| `build` | `16` | `n2d-standard-32` | `4` local SSDs, `--sandbox=type=gvisor` | `bazel-build-worker` (`240` replicas). |
| `build-large` | `4` | `n2-standard-32` | `4` local SSDs, `--sandbox=type=gvisor` | `bazel-build-worker-large` (`8` replicas). |

### Pure Kubernetes configuration

With `orchestrator.mode=k8s`, Helm removes every Agent Substrate dependency.
Helm omits `ate-system` references, `WorkerPool` objects, `servicedns-ca`,
`jwks-ate-idp`, and `demo-subagent-broker`. `bazel-build` schedules direct Pods
or Jobs, and external benchmark harnesses start demo agent Pods or optional
`agents.x-k8s.io` `Sandbox` resources guarded by `NetworkPolicy` objects and
Kubernetes `TokenReview`.

#### Diagram 2: Topology on pure Kubernetes (`orchestrator.mode=k8s`)

```mermaid
flowchart TB
    K8SAPI["Kubernetes API Server<br/>TokenReview + Pod/Job CRUD"]
    DRIVER["External demo or benchmark driver"]

    subgraph NS_AG["Namespace: jj-server-agents"]
        AGPOD["Demo Agent Pods or Sandbox CRs<br/>SA: jj-server-agent (aud: jj-server)<br/>demo-agent-jj + demo-agentd :8090<br/>NetPol: agent-sandbox-egress"]
    end

    subgraph NS_SYS["Namespace: jj-server-system"]
        JJS["jj-server (Rust) :50051/:50052<br/>system:auth-delegator"]
        JJM["jj-meta (Rust distroless) :50053/:8080<br/>system:auth-delegator"]
        BBC["bazel-build :50056/:8081<br/>system:auth-delegator"]
        OP["jj-server-operator (Rust distroless)<br/>manager + jjserver-seed"]
        CACHE["jj-cache DaemonSet<br/>/run/jj-cache/jj-cache.sock"]
    end

    subgraph NS_BLD["Namespace: jj-server-build"]
        BLDPOD["Builder Pods or Jobs<br/>SA: jj-server-builder (aud: jj-server)<br/>jj-server-builder :8080<br/>NetPol: builder-sandbox-policy"]
        RBEFE["bazel-build-frontend<br/>frontend-k8s.jsonnet<br/>:8980 / :8990 / :8970"]
        RBERA["bazel-build-remote-asset<br/>remote-asset-k8s.jsonnet :8986"]
        JWKS["jwks-gke CronJob<br/>(zero jwks-ate-idp)"]
        RBECORE["bazel-build-storage :8981<br/>scheduler :8982/:8983/:8984<br/>workers + portal :8082"]
    end

    NOATE["Omitted in k8s mode:<br/>ate-system, ate-api-server, atenet-router,<br/>atenet-egress, WorkerPools, servicedns-ca,<br/>demo-subagent-broker"]

    DRIVER -->|"create Pods"| K8SAPI
    DRIVER -->|"HTTP :8090"| AGPOD
    BBC -->|"create Pods/Jobs"| K8SAPI
    BBC -->|"HTTP :8080"| BLDPOD
    AGPOD -->|"SA JWT :50051/:50053/:50056"| JJS
    AGPOD --> JJM
    AGPOD --> BBC
    AGPOD -->|"hostPath socket"| CACHE
    CACHE --> JJS
    JJS -.->|"TokenReview"| K8SAPI
    JJM -.->|"TokenReview"| K8SAPI
    BBC -.->|"TokenReview"| K8SAPI
    BLDPOD -->|"SA JWT :50051"| JJS
    BLDPOD -->|"GKE SA JWT :8980/:8986/:8082"| RBEFE
    BLDPOD --> RBERA
    BLDPOD --> RBECORE
    JJS -->|"GKE SA JWT :8990"| RBEFE
    JWKS -->|"gke.json ConfigMap"| RBEFE
    JWKS --> RBERA
    RBEFE --> RBECORE
    RBERA --> RBECORE

    style NOATE stroke-dasharray: 5 5
    style DRIVER stroke-dasharray: 5 5
```

### Optional `jj-lite` and `jj-vfs` FUSE configuration

By default, Helm selects `client.flavor=jj`, `client.mountMode=direct`, and
`demo-agent-jj`. With `client.flavor=jj-lite`, Helm derives
`client.mountMode=fuse` and deploys `demo-agent-jj-lite` with top-level `jj-vfs`
FUSE 7.31. Helm rejects the combination `client.flavor=jj` with
`client.mountMode=fuse`. Inside `jj-server-builder`, `bazel-buildd` still uses
`jj-lite` at `/usr/local/bin/jj` for `jj server materialize`.

#### Diagram 3: Standard `jj` versus `jj-lite` and `jj-vfs` FUSE

```mermaid
flowchart LR
    subgraph DEFAULT["Default: client.flavor=jj, client.mountMode=direct (demo-agent-jj)"]
        A1["Agent process or demo-agentd :8090"]
        JJ["standard jj CLI<br/>jj-lib + jj-cli + jjserver factories"]
        DISK["Direct working copy<br/>/workspace files on disk"]
        A1 --> JJ
        JJ <--> DISK
    end

    subgraph OPTIONAL["Optional: client.flavor=jj-lite, client.mountMode=fuse (demo-agent-jj-lite)"]
        A2["Agent process or demo-agentd :8090"]
        JJL["jj-lite CLI<br/>zero jj-lib dependency"]
        VFS["jj-vfs FUSE 7.31 daemon (jj-vfs/)<br/>pure Rust, --attr-id-mode=auto<br/>virtual /workspace mount"]
        SYNC["jj-sync daemon<br/>/run/jj-server/sync.sock"]
        A2 --> JJL
        A2 <-->|"POSIX reads/writes"| VFS
        JJL <--> SYNC
        VFS <--> SYNC
    end

    subgraph NODE["Per-node cache and control plane"]
        CACHE["jj-cache DaemonSet (optional)<br/>/run/jj-cache/jj-cache.sock"]
        JJS["jj-server<br/>:50051 gRPC"]
        CACHE -->|"cache miss :50051"| JJS
    end

    JJ -->|"direct gRPC :50051"| JJS
    JJ -.->|"optional read cache"| CACHE
    SYNC -->|"gRPC :50051"| JJS
    VFS -.->|"optional read cache"| CACHE
    JJL -.->|"optional read cache"| CACHE
```

### Control plane without Bazel RBE

With `bazel.enabled=false`, Helm deploys version control, provenance, and agent
sandboxes without remote builds. Helm sets `BAZEL_ENABLED=false` on `jj-server`,
limits `jj-cache` to the `workers` pool, and omits all build resources.

#### Diagram 4: Slimmed topology with `bazel.enabled=false`

```mermaid
flowchart TB
    subgraph ACTIVE["Deployed when bazel.enabled=false"]
        subgraph NS_AG["jj-server-agents"]
            AG["Demo agent sandboxes<br/>demo-agent-jj"]
        end
        subgraph NS_SYS["jj-server-system"]
            JJS["jj-server (Rust) :50051/:50052<br/>BAZEL_ENABLED=false"]
            JJM["jj-meta (Rust distroless) :50053/:8080"]
            OP["jj-server-operator (Rust distroless)<br/>(no warmTargets in JjRepository)"]
            CACHE["jj-cache DaemonSet<br/>nodeAffinity: workers only"]
            STORE["Configured datastore<br/>and blobstore"]
        end
        AG --> CACHE
        AG --> JJS
        AG --> JJM
        CACHE --> JJS
        OP --> JJS
        JJS --> STORE
        JJM --> STORE
    end

    subgraph OMITTED["Omitted when bazel.enabled=false"]
        X1["Namespace: jj-server-build"]
        X2["bazel-build coordinator :50056/:8081"]
        X3["Embedded bazel-build RBE subchart<br/>storage, scheduler, workers, frontend,<br/>remote-asset, portal, otel, JWKS"]
        X4["Builder SA, RBAC, NetworkPolicies,<br/>and WorkerPool/builders"]
        X5["server.bazelCas mirror :8990<br/>and cas-sa-token mount"]
    end

    style OMITTED stroke-dasharray: 5 5
```

### Storage topologies

Helm supports four metadata datastores (`storage.datastore`) and three object
blobstores (`storage.blobstore`). Both `jj-server` and `jj-meta` read the same
Helm flags to configure `STORE_BACKEND`, `DB_DRIVER`, `BLOB_STORE_BACKEND`,
`PAYLOAD_STORE_BACKEND`, credentials, and `NetworkPolicy` egress rules.

#### Diagram 5: Storage matrix (`storage.datastore` × `storage.blobstore`)

```mermaid
flowchart LR
    subgraph DATASTORES["storage.datastore options"]
        DS_PG["postgres (default)<br/>CNPG Cluster/jjserver-pg :5432<br/>Secret: jjserver-pg-app<br/>Jobs: jj-server-migrate, jj-meta-migrate"]
        DS_SG["spanner-graph<br/>Spanner Omni 2026.r5.2 in spanner-ns :15000<br/>ISO GQL property graphs:<br/>JjServerMetadataGraph, MetaProvenanceGraph"]
        DS_SP["spanner-postgres<br/>spanner-pgadapter :5432<br/>PG_DISABLE_PREPARED_CACHE=true<br/>Jobs: spanner-cc-migrate, spanner-meta-migrate"]
        DS_SQ["sqlite<br/>Pod emptyDir volume<br/>/var/lib/jj-server/jjserver.sqlite<br/>(no migration Jobs)"]
        SPANNER["Spanner :15000 or Cloud Spanner"]
        DS_SP -->|"gRPC"| SPANNER
    end

    subgraph SERVICES["Control-plane services (jj-server-system)"]
        JJS["jj-server (Rust)<br/>STORE_BACKEND + BLOB_STORE_BACKEND"]
        JJM["jj-meta (Rust distroless)<br/>STORE_BACKEND + PAYLOAD_STORE_BACKEND"]
    end

    subgraph BLOBSTORES["storage.blobstore options"]
        BS_MINIO["minio (default)<br/>S3 HTTP :80 / :9000<br/>Secret: jjserver-minio-creds<br/>Buckets: jjserver-blobs, jjserver-meta-payloads"]
        BS_GCS["gcs<br/>HTTPS :443 storage.googleapis.com<br/>Workload Identity: 169.254.169.254 :80/:988<br/>+ gke-metadata-server :988 (or Secret)<br/>Requires storage.gcs.bucket"]
        BS_LOC["local<br/>Pod emptyDir volumes<br/>/var/lib/jj-server/blobs<br/>/var/lib/jj-meta/payloads"]
    end

    JJS -->|"SQL :5432"| DS_PG
    JJM -->|"SQL :5432"| DS_PG
    JJS -->|"gRPC :15000"| DS_SG
    JJM -->|"gRPC :15000"| DS_SG
    JJS -->|"PG wire :5432"| DS_SP
    JJM -->|"PG wire :5432"| DS_SP
    JJS -->|"local file"| DS_SQ

    JJS -->|"S3 API"| BS_MINIO
    JJM -->|"S3 API"| BS_MINIO
    JJS -->|"HTTPS :443"| BS_GCS
    JJM -->|"HTTPS :443"| BS_GCS
    JJS -->|"local dir"| BS_LOC
    JJM -->|"local dir"| BS_LOC
```

### Local development on one machine

Developers can iterate on one workstation through two loops documented in
[Contribute to JJ Server](../CONTRIBUTING.md). The host loop runs `cargo run`
locally. The `kind` loop tests `TokenReview` authentication against release
images.

#### Diagram 6: Host loop and `kind` loop on one machine

```mermaid
flowchart TB
    subgraph HOST["Loop 1: Direct host development (cargo run)"]
        HCLI["Host standard jj CLI<br/>(or jj-lite / jj-vfs on /dev/fuse)<br/>JJ_SERVER_ACTOR_TOKEN=placeholder"]
        HSRV["cargo run jj-server<br/>--store-backend=sqlite --blob-store-backend=local<br/>--orchestrator-mode=k8s --bazel-enabled=false<br/>--auth-mode=permissive"]
        HFS["Local /tmp/jjserver-dev/<br/>jjserver.sqlite + blobs/"]
        HCURL["curl :50052<br/>/healthz /statz /perfz /graphz"]
        HCLI -->|"gRPC 127.0.0.1:50051"| HSRV
        HCURL -->|"HTTP 127.0.0.1:50052"| HSRV
        HSRV --> HFS
    end

    subgraph KIND["Loop 2: Single-node kind cluster (strict TokenReview auth)"]
        KBLD["docker build -f jj-server/Dockerfile, jj-meta/Dockerfile,<br/>operator/deploy/Dockerfile -t localhost/jj-server/*:dev .<br/>kind load docker-image ... --name jj-server-dev"]
        KHELM["helm upgrade --install jj-server deploy/charts/jj-server<br/>orchestrator.mode=k8s, bazel.enabled=false<br/>sqlite+local (JJ-only) or postgres+local (with jj-meta + operator)"]
        KPOD["kind Pods: jj-server (Rust), optional jj-meta & jj-server-operator (Rust distroless)<br/>UID 65532, AuthMode::Strict<br/>Secret: jjserver-commit-token-secret"]
        KAPI["kind API Server<br/>TokenReview + kubectl create token seed --audience jj-server"]
        KCLI["Host jj CLI + kubectl port-forward<br/>127.0.0.1:50051, :50052, :50053, :8080/:8081"]
        KBLD --> KHELM --> KPOD
        KCLI -->|"mint seed SA token"| KAPI
        KCLI -->|"port-forward + Bearer SA JWT"| KPOD
        KPOD -.->|"TokenReview"| KAPI
    end
```

## Related guides

-   [JJ Server overview](../README.md): Repository summary and benchmark
    suites.
-   [Quick start](../QUICKSTART.md): Local setup and Helm v3 deployment
    commands.
-   [Build, test, and CI](BUILDING.md): Toolchain versions, image targets, and
    local `make ci` runs.
-   [Contribute to JJ Server](../CONTRIBUTING.md): Crate workflows for a
    workstation, `kind`, and 1-node GKE with Agent Substrate.
-   [Deploy guide](../deploy/README.md) and
    [Helm chart reference](../deploy/charts/jj-server/README.md): Value
    reference and verification scripts.
-   [Spanner Omni guide](../deploy/spanner-omni/README.md): 3-node GKE install
    and ISO GQL commands.
-   [GCP setup script](../infra/setup_gcp_demo.sh): Automated provisioning for
    GCP IAM, APIs, node pools on GKE, and Agent Substrate `v1.0.1`.
