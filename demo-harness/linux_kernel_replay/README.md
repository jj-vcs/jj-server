# Full Linux Kernel History Replay & Spanner Graph vs PostgreSQL Benchmark

Pure Go standard library benchmark and scale verification harness that loads
upstream `torvalds/linux` Git history (`v2.6.12-rc2..HEAD`, ~1.51M commits) into
JJ Server on **3-node Spanner Omni (Spanner Graph)** and **CloudNativePG
PostgreSQL 17**, then runs concurrent direct-Substrate release-window replay and
Stage 3 scale verification.

## Architecture

-   **Pure Go stdlib (`GOPROXY=off`)**: Zero external Go modules. Binary
    protobuf encoding/decoding and pooled HTTP/2 gRPC transport (`pkg/grpcwire`)
    run over native Go 1.24+ H2C/TLS HTTP/2 with automatic JWT refresh and
    exponential backoff.
-   **Stage 1 (`pkg/gitwalk`, `pkg/ingest`)**: Streams
    `git rev-list --topo-order --reverse` and persistent `git cat-file --batch`
    workers over a live bare `torvalds/linux` checkout. Maintains a 256-way
    sharded 20-byte OID dedup set with crash-safe binary checkpoints
    (`uploaded_oids.bin` + `checkpoint.json`). Streams `> 4 MiB` blobs (such as
    the 24 MB `dcn_3_2_0_sh_mask.h` header) via `InitiateChunkedFileWrite` ->
    `WriteFileChunk` -> `FinalizeChunkedFileWrite`, and sends verbatim
    `raw_git_tree` and `raw_git_commit` payloads through `StoreExt.BatchWrite`.
    Records `/statz`, `/graphz`, pod CPU/RSS, and database PVC telemetry every
    25,000 commits.
    -   `--objects=window-closure` (default): Ingests 100% of all ~1.51M real
        commits (including all root commits, 66-parent octopus merges,
        `ISO-8859-1` / `ISO-8859-2` encodings, `mergetag`, and `gpgsig`) with
        byte-exact verbatim Git SHA-1 OIDs, plus complete recursive
        tree/blob/`CcTreeEntries` closure for the trailing
        `--live-window-commits` window + `HEAD` (~97k files) and key historical
        milestones so both backends fit safely inside 100 GiB PVCs.
    -   `--objects=all`: Walks complete recursive trees and blobs across every
        commit in history (intended for clusters with >= 500 GiB PVCs).
-   **Stage 2 (`pkg/livewindow`)**: Extracts the trailing
    `--live-window-commits` (default `500`) real Linux commits before `HEAD`,
    partitions independent subsystem lanes (`drivers/`, `mm/`, `fs/`, `net/`,
    `arch/`, `kernel/`, and related paths), and launches 8 concurrent
    **direct-Substrate** actors with `demo-agentd :8090` over `atenet-router`
    mTLS (or `kubectl-ate proxy actor`). All 8 lanes run `jj-lite` (`jj-vfs`
    FUSE) on separate repositories, apply `git diff --binary` patches (with
    separate counts for clean applies and `--reject` partial applies), fold lane
    tips via synthetic multi-parent lane-tip merges with planned merge subjects,
    and run multi-head concurrent `StoreExt.ReconcileOpHeads` divergence rounds
    on shared repositories (`pre_reconcile_max_heads > 1`).
-   **Stage 3 (`pkg/verify`)**:
    1.  **Server hash check and read-back Git SHA-1 OID parity**: Server
        `BatchWrite` verifies object hashes on ingest, and read-back checks
        verify tip commit, root commit, 66-parent octopus merge (`3 / 3`), root
        tree entry count, prefix resolution, and 24 MB `dcn_3_2_0_sh_mask.h`
        SHA-256 parity.
    2.  **Symmetric in-server HTTP `/graph/*` traversals**: Calls `jj-server`
        `GET /graph/ancestors` (64-hop), `GET /graph/commit-parents` (octopus
        fan-in), and `GET /graph/tree-objects` (16-hop over the ~97k-file tree)
        for `n=15` trials per backend, verifies deterministic sorted ID-set
        SHA-256 parity (`IDSetSHA256`), and records live `:50052/graphz` stats.
    3.  **Real Client UX at ~1.51M commits / ~97k files (`jj-lite` FUSE)**:
        Samples `jj-vfs` FUSE mount latency, `jj status`, `jj log -n 50`,
        `jj diff`, and 24 MB header cold read with agent and `jj-server`
        `VmRSS` deltas (`n=5` samples per metric; historical `lkr261203` used
        `n=1` at stale `DEFAULT_INDEX_MAX_COMMITS=1024`).
    4.  **Zero-AX Direct-Substrate Audit**: Confirms zero legacy `ax-system`
        namespaces, pods, or RBAC remain, verifies live `demo-agentd`
        `/healthz` plus exit 0 and non-zero exit-code capture, verifies strict
        `EgressPolicy` external blocking, and validates `CreateTag` warm
        snapshot clone preservation.
-   **Stage 4 (`pkg/report`)**: Deterministically renders `REPORT.md` strictly
    from raw live JSON summaries under `--out-dir` with crisp single-line GFM
    comparison tables and zero CitC paths.

## Offline Validation & Dry Run

All raw outputs, checkpoints, and compiled binaries stay outside any `.citc`
workspace under `${WORK_ROOT:-${TMPDIR:-/tmp}/jj-server-work}/linux_kernel_replay/`.

```bash
# Offline static checks and unit tests (zero external Go modules)
GOPROXY=off go vet ./...
GOPROXY=off go test -race -count=1 ./...

# Syntax check driver script and run offline --dry-run
bash -n ./run_linux_replay.sh
./run_linux_replay.sh --dry-run
```

## Live Execution

Live execution requires explicit `--allow-live` (or
`LINUX_REPLAY_ALLOW_LIVE=1`):

```bash
# Run A: 3-node Spanner Omni (Spanner Graph)
./run_linux_replay.sh --allow-live --mode=full --backend=spanner-graph \
  --objects=window-closure --repo-dir=/data/linux.git \
  --project=linux-replay-spanner --repo=torvalds-linux \
  --run-id=lkr261203

# Run B: CloudNativePG PostgreSQL 17
./run_linux_replay.sh --allow-live --mode=full --backend=postgres \
  --objects=window-closure --repo-dir=/data/linux.git \
  --project=linux-replay-pg --repo=torvalds-linux \
  --run-id=lkr261203

# Generate deterministic side-by-side REPORT.md from raw live JSONs
./run_linux_replay.sh --mode=report-only --run-id=lkr261203 \
  --report-out=./REPORT.md
```

### Ingest placement and reftable sources

-   **Run Stage 1 inside the cluster.** A single `kubectl port-forward` SPDY
    tunnel saturates under `--workers=48` `BatchWrite` traffic (reval
    `20261206` attempt 1: about 400 KB/s, `BatchWrite` p95 above the 180 s
    call timeout). Run `--mode=ingest` in a pod that dials
    `jj-server.<ns>.svc` directly. The chart admits `app=jjserver-seed` pods
    to `:50051` only, so the pod also needs an additive NetworkPolicy for the
    admin port `:50052` (`RegisterProject`, `/statz`, `/graphz`).
-   **Provenance.** Every summary records `harness_placement` (in-cluster pod,
    or external host plus endpoint, with loopback endpoints labeled as a
    tunnel). `ingest_summary.json` records `resource_telemetry`, and
    REPORT.md prints `not sampled` instead of zeros when no `kubectl` was
    available. `/graph/*` rows record `latency_source` (`server query_ms`).
-   **Reftable sources.** Git 2.45+ clones may use
    `extensions.refstorage=reftable`, which Git 2.39 in the agent images
    rejects. Stage a files-format bare mirror on a Git 2.45+ host and pass it
    as `--repo-dir`:

```bash
./run_linux_replay.sh --stage-only --repo-dir "${WORK_ROOT:-${TMPDIR:-/tmp}/jj-server-work}/linux.git" \
  --staged-repo-dir "${WORK_ROOT:-${TMPDIR:-/tmp}/jj-server-work}/linux-files.git"
```

Staging never modifies the source, refuses a target that overlaps it, and
accepts or reuses a mirror only when `HEAD` and the full ref set match.

## Swarm merge-window replay

`--mode=swarm-multiway-merge-test` (`pkg/swarmmerge`) replays the real pull
branches of one Linux merge window through `jj-server`, `jj-lite`, and `jj-vfs`.

-   **Window**: `--since-ref` and `--end-ref` bound the window. If `--since-ref`
    is empty, the end is the newest `v*-rc1` tag reachable from `--end-ref`, and
    the start is the release tag before that tag. `--since-ref` must be on the
    first-parent chain of `--end-ref`.
-   **Pulls**: Each commit with 2 or more parents on the first-parent chain is a
    pull. A pull is excluded if a tip contains a first-parent commit of the
    window, because that tip carries other pulls and their merge resolutions.
    Direct commits are counted and not replayed.
-   **Lanes**: The files of a pull select 1 of at most `--categories` lanes. The
    lane with the most files of the pull gets the pull. A file that matches no
    active category counts for `uapi-build`. Extraction fails if fewer than 2
    lanes hold pulls. `--swarm-max-pulls-per-lane=N` caps each lane for smoke
    runs.
-   **Plan**: `swarm_plan.json` records, for each pull, the tips, the merge
    bases, the commit count, the renames, and if the original merge conflicted.
    `--swarm-plan-only` writes the plan and exits. The plan-only path contacts
    no service and accepts a bare clone. Extraction creates no file in
    `--repo-dir`. `git` can update the modification time of objects and pack
    files that the repository already holds.
-   **Closure upload**: Before the lanes start, the run uploads the trees and
    blobs of `since`, of each tip, and of each common ancestor that a `jj` merge
    reads. The dedup store of the upload is the directory
    `swarm-closure-checkpoint-<hash>` in `--out-dir/<backend>`. The hash covers
    the server address, the project, and the repository. Before a run uses a
    store from an earlier run, the run reads the root tree of `since` from the
    server. If the server does not have that tree, the run discards the store
    and uploads all objects again. The probe reads 1 tree. Delete the directory
    if the server lost other objects. `--swarm-skip-closure-upload` skips the
    upload.
-   **Replay**: Each lane runs `jj-lite new <current> <tips...>` for each pull.
    `--rebase-turbulence-pct` of the lanes rebase onto another finished lane
    after half of their pulls. A value above 0 selects at least 1 lane. A K-ary
    tournament (`--merge-arity`) then merges the lane tips.
-   **Resolution**: At each lane end and each merge node, a driver mounts the
    conflicted commit through `jj-vfs`, counts conflict markers and
    `.jjconflict-*` entries, and starts agent sessions that edit the conflicted
    files. `--agent-mode=agy` runs the driver in a Substrate Actor, and `agy`
    works in the mount. `--agent-mode=jetski` runs the driver on the harness
    host. That host must have `jj-lite`, `jj-vfs`, and `python3` on `PATH` and
    must reach the Marina launcher. Jetski sessions see only the conflicted
    files, not the whole tree. The driver copies those files to an exchange
    directory under `/tmp` and copies the edits back into the mount. The driver
    copies back only the files that the prompt lists. A session can delete a
    conflicted file, and the report lists each such file as resolved by
    deletion. A symlink that a session adds in place of a listed path fails
    the unit. With `--bearer-token`, the harness writes the token to a file with
    mode 0600 in a directory of its own with mode 0700 under `/tmp`. The token
    is not in the environment or the arguments of the driver.
-   **Conflict list**: The driver reads the conflicted paths from
    `jj-lite status`. `jj-server` status lists paths only. The status does not
    report the number of sides or a deleted side. `jj-server` cuts a status at
    65536 bytes without notice, so a unit fails if the status is near that
    limit. A unit also fails if `jj-lite status` fails.
-   **Gates**: A run passes if all lanes complete, a final merge commit exists,
    and at least 1 conflicted file was created. No conflicted file, marker
    line, or `.jjconflict-*` entry can remain. The marker count includes the
    section lines inside a conflict block. A line of `%` or `\` characters
    counts as a section line. A line of `+` or `-` characters counts only with
    a `jj` label after the characters, because such a line is also a heading
    underline or a table rule in kernel documents.
-   **Conflict flag cross-check**: `jj-server` prints `(conflict)` on the
    `Working copy  (@)` line of the status if the commit has conflicts. The
    driver compares that flag with the conflict list. A mismatch fails the run.
    If the driver cannot read the flag, the report shows `not checked` and the
    run is not failed for that reason.
-   **Reconcile**: With a `jj-server` data client, the run calls
    `StoreExt.ReconcileOpHeads` on the repository of each lane and each merge
    node. Each repository must have 1 operation head after the call. Without a
    data client the report shows `not run`, and reconcile does not gate the
    run.
-   **Comparison with the end of the window**: The report compares each file
    that was conflicted with the tree at the end of the window. The comparison
    counts only files where each first-parent commit that touched the file is a
    replayed pull. The comparison does not gate the run. Resolver rule
    compliance (no outside sources) is not measured.
-   **Limits**: The run does not compile the kernel. `--conflict-verify` results
    are advisory. `--conflict-verify=structural` only reads the resolved files
    again for marker lines. The number and the kind of conflicts depend on the
    window. The harness guarantees no conflict class.

```bash
# Extract only the plan for one window
./run_linux_replay.sh --mode=swarm-multiway-merge-test --repo-dir=/data/linux.git \
  --since-ref=v7.3 --end-ref=v7.4-rc1 --swarm-plan-only

# Smoke run with 2 pulls per lane
./run_linux_replay.sh --allow-live --mode=swarm-multiway-merge-test \
  --repo-dir=/data/linux.git --swarm-max-pulls-per-lane=2
```
