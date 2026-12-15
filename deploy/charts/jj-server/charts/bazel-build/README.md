# `bazel-build` Helm chart

Helm v3 chart embedded as a subchart of `deploy/charts/jj-server/` at
`deploy/charts/jj-server/charts/bazel-build/` (gated by `bazel.enabled` in the
parent chart). You can also render it standalone for bazel-build operations.

This chart holds all Kubernetes manifests and Jsonnet configs (`files/`) for
bazel-build. Components cover certs, storage, scheduler, workers, frontend,
remote-asset, JWKS, observability, an optional gateway (ALB), and JWKS sync for
Google.

## Container images

All upstream RBE (`ghcr.io/buildbarn/*`), BusyBox, OpenTelemetry Collector, and
CloudNativePG PostgreSQL images are public upstream images pinned by digest in
`values.yaml`.

Only `bazel-build-runner` is built by this project. Push it to your own registry
before you render or deploy workers or the scheduler:

```bash
./build/bazel-build-rbe/runner/build_and_push_runner.sh push <YOUR_REGISTRY>/bazel-build-runner:ubuntu24.04
```

Then pass `--set global.imageRegistry=<YOUR_REGISTRY>` (resolves
`<YOUR_REGISTRY>/bazel-build-runner@<images.runnerDigest>`) or an explicit
digest-pinned `--set images.runner=<YOUR_REGISTRY>/bazel-build-runner@sha256:<DIGEST>`.

## Component and mode toggles

| Value | Default | Description |
| :--- | :--- | :--- |
| `global.imageRegistry` | `""` | Registry prefix used to resolve `bazel-build-runner@<images.runnerDigest>` when `images.runner` is empty. Required when `workers.enabled` or `scheduler.enabled` is true and `images.runner` is unset. |
| `images.runner` | `""` | Explicit digest-pinned `bazel-build-runner` image reference (`<repo>@sha256:...`, optional `docker://` prefix). Overrides `global.imageRegistry`. |
| `images.runnerDigest` | `sha256:76b8fd31...` | Deterministic `crane mutate` digest produced by `build/bazel-build-rbe/runner/build_and_push_runner.sh`. |
| `orchestrator.mode` | `substrate` | `substrate` or `k8s` (`k8s` selects `frontend-k8s.jsonnet` and `remote-asset-k8s.jsonnet`, omits `CronJob/jwks-ate-idp`, and emits zero `ate-system` or `atenet-egress` references). |
| `parentManagedConfigs` | `false` | Set to `true` by parent `jj-server` so the parent chart renders mode-aware `bazel-build-frontend-config`, `bazel-build-remote-asset-config`, and Substrate-only ingress policies from top-level `orchestrator.mode`. |
| `global.namespaceOverride` | `""` | Overrides the bazel-build namespace when deployed under parent `jj-server`. |
| `certs.enabled` | `true` | Internal cert-manager CA Issuer and 6 component mTLS Certificates. |
| `storage.enabled` | `true` | 2x2 mirrored local-SSD `StatefulSet/bazel-build-storage`, `bazel-build-topology-libsonnet`, `bazel-build-storage-config`, PDB, and NetworkPolicy. |
| `scheduler.enabled` | `true` | `Deployment/bazel-build-scheduler`, `bazel-build-scheduler-config`, Service, PDB (`maxUnavailable: 0`), and NetworkPolicy. |
| `workers.enabled` | `true` | Guaranteed QoS gVisor `Deployment/bazel-build-worker` (`240`) and `Deployment/bazel-build-worker-large` (`8`), `bazel-build-worker-config`, PDBs, and NetworkPolicy. |
| `frontend.enabled` | `true` | 3-listener JWT `Deployment/bazel-build-frontend` (`:8980`, `:8990`, `:8970`), `bazel-build-frontend-config`, Service, PDB, and NetworkPolicy. |
| `remoteAsset.enabled` | `true` | `Deployment/bazel-build-remote-asset`, `bazel-build-remote-asset-config`, Service, and NetworkPolicy. |
| `jwks.enabled` | `true` | Placeholder JWKS and developer ConfigMaps, `jwks-sync` RBAC, `CronJob/jwks-ate-idp` (substrate mode), `CronJob/jwks-gke`, and NetworkPolicy. |
| `observability.enabled` | `true` | `bazel-build-common-libsonnet`, `Cluster/bazel-build-portal-pg`, `Deployment/bazel-build-portal`, GMP `PodMonitoring/bazel-build`, and `Deployment/otel-collector`. |
| `gateway.alb.enabled` | `false` | Opt-in M11 GKE External ALB Gateway, HTTPRoute, HealthCheckPolicy, GCPBackendPolicy, Service (`h2c`), and NetworkPolicy. |
| `gateway.jwks.enabled` | `false` | Opt-in M11 Google OAuth2 `CronJob/jwks-google`, `bazel-build-jwks-google-sync-config`, and NetworkPolicy. |

## Standalone usage

```bash
# Default M4 bazel-build core stack (60 resources):
helm template bazel-build deploy/charts/jj-server/charts/bazel-build \
  --set global.imageRegistry=<YOUR_REGISTRY>

# Pure Kubernetes mode (59 resources, zero ate-system / atenet-egress refs):
helm template bazel-build deploy/charts/jj-server/charts/bazel-build \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set orchestrator.mode=k8s

# Include Google JWKS sync (63 resources):
helm template bazel-build deploy/charts/jj-server/charts/bazel-build \
  --set global.imageRegistry=<YOUR_REGISTRY> \
  --set gateway.jwks.enabled=true

# M11 gateway stack only (9 resources; no runner image required):
helm template bazel-build-gateway deploy/charts/jj-server/charts/bazel-build \
  --set certs.enabled=false --set storage.enabled=false --set scheduler.enabled=false \
  --set workers.enabled=false --set frontend.enabled=false --set remoteAsset.enabled=false \
  --set jwks.enabled=false --set observability.enabled=false \
  --set gateway.alb.enabled=true --set gateway.jwks.enabled=true
```
