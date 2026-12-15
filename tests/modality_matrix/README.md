# JJ Server 4-Modality E2E & Performance Benchmark Matrix (`tests/modality_matrix/`)

Live benchmark and end-to-end verification harness that compares all four
orchestration and client-flavor combinations at **20 concurrent real sandboxes
per modality (80 total real launches)**.

## Modalities Tested

| Cell ID | Label | Helm `--set` Flags | Mount Mode | Agent Image |
| :--- | :--- | :--- | :--- | :--- |
| `substrate_jj_lite` | `substrate+jj-lite` | `--set orchestrator.mode=substrate --set client.flavor=jj-lite` | `fuse` (`jj-vfs`) | `demo-agent-jj-lite` |
| `substrate_jj` | `substrate+jj` | `--set orchestrator.mode=substrate --set client.flavor=jj` (chart defaults) | `direct` (`jj-lib 0.43`) | `demo-agent-jj` |
| `k8s_jj_lite` | `k8s+jj-lite` | `--set orchestrator.mode=k8s --set client.flavor=jj-lite` | `fuse` (`jj-vfs`) | `demo-agent-jj-lite` |
| `k8s_jj` | `k8s+jj` | `--set orchestrator.mode=k8s --set client.flavor=jj` | `direct` (`jj-lib 0.43`) | `demo-agent-jj` |

## Live Infrastructure Scope

Live measurements run against cluster infrastructure with real binaries,
real Linux large-blob fixtures, and synthetic 1-line commit workloads across 20
separate repositories:

-   Real Helm v3 (`deploy/charts/jj-server/`) lint, template (`--include-crds`),
    `kubeconform -strict`, and `helm upgrade --install` (with automatic
    `helm template ... | kubectl apply -f -` fallback on template-only Helm
    builds).
-   Real Kubernetes `Pod` + `networking.k8s.io/v1` `NetworkPolicy` (`k8s` cells)
    and real direct Agent Substrate `Actor` + `demo-agentd` (`:8090` over
    `atenet-router`) + `EgressPolicy` (`substrate` cells).
-   Real static `jj-lite` and `jj` (`jj-client`) binaries, real `jj-server` +
    CloudNativePG PG17 TLS + MinIO S3 + `jj-cache` + `bazel-build`.
-   Real `demo-workload` and Linux `7.4-rc5`
    (`fe6ff8d5d675c01793b9f051d16055dd4aa75244`) Git objects, including the real
    24,009,174-byte (`22.90 MiB`)
    `drivers/gpu/drm/amd/include/asic_reg/dcn/dcn_3_2_0_sh_mask.h` blob.

## Metrics Captured Per Cell

1.  **Helm render/install & startup logs:** Resource count, zero Substrate
    references in both `k8s` cells, CNPG connection budget (`<= 250`), strict
    auth verification, and live startup log checks confirming
    `orchestrator_mode` and `client_mode` across `jj-server`, `jj-meta`,
    `bazel-build`, and agent `entrypoint.sh`.
2.  **Cold sandbox boot & workspace init/mount:** Concurrent 20-sandbox wave
    measuring sandbox boot (`p50`/`p95` ms), workspace init/mount (`p50`/`p95`
    ms), and total cold-ready latency (`p50`/`p95` ms) on real base commits.
3.  **20-sandbox concurrent commit throughput:** Commits/sec, per-commit
    `p50`/`p95` ms, total commits persisted, and server-verified `0 lost`
    commits.
4.  **Lock-free multi-writer `ReconcileOpHeads`:** Concurrent writes to a shared
    repository followed by server-side CAS `StoreExt/ReconcileOpHeads` latency
    (`p50`/`p95` ms), merged head count, post-reconcile head count (`1`), and
    `0 lost` commits.
5.  **Large-blob cold read & RSS:** Cold read latency (ms) and exact `VmRSS`
    deltas (MiB) for both the agent process and `jj-server` pods on real Linux
    `7.4-rc5` `dcn_3_2_0_sh_mask.h`.
6.  **Full E2E workflow & OID parity:** Edit -> commit -> remote Bazel
    `jj server test` -> server-side merge wall time (s), plus byte-exact Git
    SHA-1 and SHA-256 OID parity between `jj-lite` and `jj`.
7.  **Security & isolation probes:** Cross-project `ReadTree`/`ReadBlob` deny,
    `jjscs1.` commit-scoped read-only token checks, unauthenticated and foreign
    ServiceAccount denials, `NetworkPolicy` (`k8s`) / `EgressPolicy`
    (`substrate`) verification, and zero `ate-system` calls in `k8s` mode.

## Offline Verification (No Cluster Required)

The Go module uses **Go standard library packages only** (`GOPROXY=off`):

```bash
cd tests/modality_matrix
GOPROXY=off go vet ./...
GOPROXY=off go build ./...
GOPROXY=off go test -race -count=1 ./...
bash -n ./run_matrix_live.sh
./run_matrix_live.sh --dry-run all
```

## Live Execution on GKE `jj-server`

Raw JSON artifacts are always written outside the repository under
`${WORK_ROOT:-${TMPDIR:-/tmp}/jj-server-work}/modality_matrix/` (attempts to
point `--out-dir` inside the repository tree fail fast):

```bash
export MATRIX_ALLOW_LIVE=1
export KUBE_CONTEXT="${GKE_KUBE_CONTEXT:-gke_my-gcp-project_us-central1-a_jj-server}"
./run_matrix_live.sh --keep-prod-safe --concurrency 20 --image-tag <TAG> all
```

To regenerate `tests/modality_matrix/REPORT.md` deterministically from existing
raw per-cell JSON files:

```bash
./run_matrix_live.sh --out-dir "${WORK_ROOT:-${TMPDIR:-/tmp}/jj-server-work}/modality_matrix" report
```
