# JJ Server max-parallelism harness (`demo-harness/max_parallel_bench`)

This zero-mock demo and benchmark harness compares two `bazel.enabled=false`
tracks against CNPG PostgreSQL 17, MinIO, and async 1:1 SHA-1 `git-server`
sync. Both tracks run **`jj` client + `jj-vfs --jj-client`
(`JjServerVfsWorkingCopy`)**:

- **Track 1 (`--track=k8s`):** Pure Kubernetes gVisor Pods
  (`runtimeClassName: gvisor`, `demo-agent-jj`, projected SA token
  `audience: jj-server`, zero `bazel-build`, zero `ate-system`).
- **Track 2 (`--track=substrate`):** Direct-gRPC Agent Substrate Actors
  (`api.ate-system.svc:443` + `atenet-router.ate-system.svc:8444`, zero
  `kubectl-ate`, zero `bazel-build`).

## Components

- `reset_storage.sh`: Idempotent wipe scaling `jj-server`/`jj-meta` to 0,
  resetting CNPG PG17 (`DROP SCHEMA public CASCADE; CREATE SCHEMA public;
  VACUUM FULL`), running `jj-server-migrate` and `jj-meta-migrate`, wiping
  MinIO buckets on `jjserver-minio-pool-0-0`, calling `git-server`
  `POST /admin/repos/{repo}/reset`, optionally pre-seeding `git-server` at
  `refs/heads/upstream-base` (`8f89357f`, asserting `d06ce6f1` absent) for
  `--objects=window-closure` ingests, scaling back up, and asserting DB
  `< 50 MB`, `cc_objects == 0`, and MinIO objects `== 0`.
- `cmd/max_parallel_bench`: CLI with subcommands `w1`, `w2`, `w3`, `all`, and
  `report`.
- `internal/bench/`:
  - `k8s_client.go`, `k8s_driver.go`: In-cluster Kubernetes REST API client
    (zero `kubectl` forks) and Track 1 gVisor Pod driver.
  - `substrate_driver.go`: Track 2 direct-gRPC Substrate Control +
    `atenet-router` TLS CONNECT driver (in-cluster direct TCP+TLS1.3 and
    off-cluster workstation fallback, zero `kubectl-ate`).
  - `w1_sweep.go`: Step 1 (1.51M Linux history ingest + `git-sync` verify) and
    Step 2 (concurrency sweep `--levels=50,100,250,500`, commit-only vs wave
    throughput, `/statz` filtered RPC p50/p95, multi-head `ReconcileOpHeads`
    gated on `pre_reconcile_max_heads > 1`, `0` lost commits, async `git-sync`
    1:1 SHA-1 + `git fsck`).
  - `w2_merge.go`: Complicated 16-way and 32-way octopus multi-way merges over
    real Linux kernel files (overlapping conflict hunks, rename+modify,
    delete+modify, uncontested delete, non-overlapping edits) verifying
    `<<<<<<< Conflict` markers via `jj-vfs`, deterministic resolution, exact
    `N` parent OIDs on `jj-server`, and 1:1 SHA-1 parity on `git-server`.
  - `w3_marina_jetski.go`: Marina Capsule Jetski multi-way merge resolution
    using `infra/marina/sidecar/launcher.py` with `--model gemini-4-hydrogen`
    (rejecting any `*-pro*` model) on real conflicted Linux merges in a `jj`
    + `jj-vfs --jj-client` workspace.
  - `report.go`: Side-by-side Track 1 vs Track 2 `summary.json` and `REPORT.md`
    generator.
- `Dockerfile`, `k8s_netpols.yaml`, `k8s_job_template.yaml`: In-cluster Job
  packaging (with both `max-parallel-bench` and `git-sync`) and least-privilege
  additive NetworkPolicies.

## Local Verification

```bash
export PATH="${HOME}/.local/bin:${PATH}"
cd demo-harness/max_parallel_bench
bash -n reset_storage.sh
gofmt -l .
GOPROXY=off GOCACHE="${TMPDIR:-/tmp}/jj-server-work/max_parallel_bench/go-cache" go vet ./...
GOPROXY=off GOCACHE="${TMPDIR:-/tmp}/jj-server-work/max_parallel_bench/go-cache" go test -race -count=1 ./...
```
