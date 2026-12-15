# Demo harness (`demo-agent-jj`, `demo-agent-jj-lite`, `demo-subagent-broker`)

The `demo-harness/` directory contains a harness for demos and benchmarks. These
images, scripts, Go services, and benchmark suites are not core `jj-server`
components.

## Image contents

-   **Base runtime**: `node:22-bookworm-slim` provides Node.js 22 LTS, Debian 12
    `python3.11`, `python3-pytest`, and `python3-yaml`.
-   **Binaries in `/usr/local/bin/`**:
    -   `jj-client`: Static `x86_64-unknown-linux-musl` `jj` CLI from
        `client/jj` (default in `demo-agent-jj`).
    -   `jj-lite` and `jj-sync`: Static `x86_64-unknown-linux-musl`
        binaries from `client/jj-lite` for the compact flavor.
    -   `jj`: Symlink to `jj-client` (default) or `jj-lite` (opt-in). Set
        `JJ_SERVER_CLIENT_MODE=jj` or `JJ_SERVER_CLIENT_MODE=jj-lite` at boot to
        switch flavors. Under `readOnlyRootFilesystem: true`, `entrypoint.sh`
        creates a `/run/jj-server/bin/jj` shim on `PATH`. The entrypoint exports
        `JJ_BIN` and logs `entrypoint.sh: client_mode=<mode> bin=<path>` to
        stderr.
    -   `jj-vfs`: Static `x86_64-unknown-linux-musl` binary for FUSE staged via
        `--vfs-bin`.
    -   `demo-meta`: Static gRPC helper in Go for `jjserver.v1.Provenance` on
        `jj-meta` port `50053`.
    -   `demo-agentd`: Static HTTP runner in Go on port `8090` (configured via
        `DEMO_AGENTD_ADDR` or `DEMO_AGENTD_PORT`). Exposes `GET /healthz`,
        `POST /run`, `GET /status`, and `POST /cancel`. Starts by default when
        `entrypoint.sh` receives no command arguments (override via
        `DEMO_AGENTD_BIN`).
    -   `demo-subagent-mcp`: Static MCP server over stdio that connects to
        `DEMO_SUBAGENT_BROKER_URL` (default
        `http://demo-subagent-broker.jj-server-system.svc.cluster.local:8095`).
-   **Task scripts in `/usr/local/bin/` (`chmod 0755`)**:
    -   `demo-init`: Checks required variables and `JJ_SERVER_CLIENT_MODE`
        (default `jj`). Initializes the workspace in `direct` or `fuse` mode
        with zero baked seeds and prints `{"event":"ready",...}`.
    -   `demo-load`: Runs `demo-init`, commits `COMMITS` batches under
        `load/<actor-name>/`, and prints commit and summary JSON (`commits`,
        `p50_ms`, `p95_ms`, `errors`).
    -   `demo-feature`: Runs `demo-init` and calls an agent CLI that you supply
        (`AGENT_CLI_BIN`, `300s` limit). Checks `jj diff --name-only` against
        `TASK_PATHS`, commits, runs `jj server test @-` (`120s` limit), writes
        provenance via `demo-meta`, and prints `{"event":"done",...}`.

## Subagent broker (`demo-subagent-broker`)

`demo-subagent-broker/` builds `/usr/local/bin/demo-subagent-broker` for the
`demo-subagent-broker` image. The broker verifies ES256 JWTs from Substrate and
allowlisted ServiceAccounts in Kubernetes (default `jj-server-system/seed`). The
broker dials `demo-agentd` on `SUBSTRATE_DEMO_AGENTD_PORT` (`8090`), and passes
`DEMO_SUBAGENT_BROKER_URL` to child actors below max depth.

## Benchmark suites (`linux_kernel_replay`, `max_parallel_bench`)

Two standalone benchmark suites are under `demo-harness/` alongside the agent
images, task scripts, `demo-agentd`, and `demo-subagent-broker`:

-   **Linux kernel replay (`demo-harness/linux_kernel_replay/`)**: Replays
    `torvalds/linux` commit history against Spanner Graph and PostgreSQL 17 via
    `run_linux_replay.sh`. Full instructions are in
    [`linux_kernel_replay/README.md`](linux_kernel_replay/README.md).
-   **Max-parallelism benchmark (`demo-harness/max_parallel_bench/`)**: Runs
    symmetric benchmarks for parallel writes and multi-way merges across
    `substrate` actors and `k8s` gVisor pods. This suite provides
    `reset_storage.sh` and the optional `max-parallel-bench` image
    (`demo-harness/max_parallel_bench/Dockerfile`). Full instructions are in
    [`max_parallel_bench/README.md`](max_parallel_bench/README.md).

## Offline smoke tests

```bash
export GOCACHE=/tmp/jj-dh-gocache GOPROXY=off
go test -count=1 ./...
(cd demo-agentd && go test -count=1 ./...)
(cd demo-subagent-mcp && go test -count=1 ./...)
(cd demo-subagent-broker && go test -count=1 ./...)
(cd linux_kernel_replay && go test -count=1 ./...)
(cd max_parallel_bench && go test -count=1 ./...)
python3 -B -m unittest ./image_smoke_test.py
```

## Stage binaries and build images

```bash
# Default jj image (DEFAULT_CLIENT_MODE=jj):
./stage_and_build.sh --flavor jj \
  --jj-lite-bin "${WORK_ROOT:-/tmp/jj-server-work}/m3/bin/jj-lite" \
  --jj-bin "${WORK_ROOT:-/tmp/jj-server-work}/m3/bin/jj" \
  --vfs-bin "${WORK_ROOT:-/tmp/jj-server-work}/m3/bin/jj-vfs" \
  --image <YOUR_REGISTRY>/demo-agent-jj:v0.1.0

# Opt-in lightweight jj-lite image (DEFAULT_CLIENT_MODE=jj-lite):
./stage_and_build.sh --flavor jj-lite \
  --jj-lite-bin "${WORK_ROOT:-/tmp/jj-server-work}/m3/bin/jj-lite" \
  --vfs-bin "${WORK_ROOT:-/tmp/jj-server-work}/m3/bin/jj-vfs" \
  --image <YOUR_REGISTRY>/demo-agent-jj-lite:v0.1.0
```

Pass `--linux-kbuild` to add `clang`, `lld`, `make`, and `ripgrep`
(`ENABLE_LINUX_KBUILD=1`, default tag `demo-agent-linux:v0.1.0`). Pass `--push`
only with a registry that you control. Placeholder `my-gcp-project` and
`localhost/` image refs fail fast on `--push`.

## Workspace isolation between `jj-lite` and `jj` flavors

Both `jj-lite` and `jj` share identical `cc_*` tables and Git SHA-1/SHA-256
hashes, and both keep working-copy ownership disjoint. The `jj-lite` binary owns
server `cc_wc_state` (`.jj/jj-server.json`), and the `jj` client owns a local
working copy (`.jj/repo/store/type = jjserver`). The `jj` client refuses to open
a directory that holds `.jj/jj-server.json` and requires `jj-vfs` for
`JJ_SERVER_MOUNT_MODE=fuse`. When you switch flavors on a repository, initialize
a fresh directory. If a local `jj` working copy falls behind, run
`jj workspace update-stale`.
