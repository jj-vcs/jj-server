# Spanner Graph Live E2E & ISO GQL Verification Harness

Pure Go standard library live verification suite for JJ Server on 3-node Spanner
Omni (`spanner-ns`), GKE `jj-server`, live MinIO, live GCS
(`gs://my-gcp-project-jj-server-blobs`), local blobstore, and
`bazel.enabled=false`.

## Structure

-   `go.mod`: Go standard library only (zero `require` directives).
-   `cmd/spanner_graph_e2e/main.go`: CLI entrypoint supporting `--dry-run`,
    `--report-only`, and live execution (`--allow-live`).
-   `pkg/config/`: Typed run configuration, CLI flag binding, env defaults, and
    strict outside-repository output path guards.
-   `pkg/spanner_cli/`: Runs `ddl describe` and direct GoogleSQL / ISO GQL
    inspection commands via `kubectl exec -n spanner-ns spanner-a-rt-0 --
    /google/spanner/bin/spanner --suppress-license-warning ...` and parses
    borderless `CLITable`, bordered ASCII, TSV, DML, and JSON outputs.
-   `pkg/helm_checks/`: Runs `helm lint --strict`,
    `helm template --include-crds`, `kubeconform -strict`, semantic YAML
    auditing, negative schema guards, and live `bazel.enabled=false` deployment
    checks.
-   `pkg/e2e/`: Live probes 1 through 7 (Spanner Omni readiness & DDL, `/graphz`
    & `MetaProvenanceGraph`, `jj-lite` + `jj` chains & in-server `jj-server`
    HTTP `/graph/ancestors`, `/graph/tree-objects`, and `/graph/commit-parents`
    ISO GQL traversals, 20-sandbox concurrent commits & multi-head
    `ReconcileOpHeads`, 24 MB Linux `7.4-rc5` blob read & SHA-1/SHA-256 OID
    parity, live GCS/local/`bazel.enabled=false` checks, and live
    security/auth/NetworkPolicy audits). Probe 3 routes graph queries through
    `jj-server` `/graph/*` endpoints so latencies measure server execution
    instead of `kubectl exec` CLI startup.
-   `pkg/report/`: Deterministically renders `REPORT.md` from persisted raw live
    JSON artifacts and an optional parsed PostgreSQL baseline file
    (`matrix_summary.json`, baseline JSON, or `modality_matrix/REPORT.md`).
-   `run_spanner_graph_e2e.sh`: Executable driver that writes raw JSON artifacts
    outside the repository under `${WORK_ROOT:-${TMPDIR:-/tmp}/jj-server-work}/spanner_graph_e2e/<run_id>/`.

## Usage

Run offline unit tests (zero network):

```bash
GOPROXY=off go test -race ./...
```

Validate configuration and planned execution offline:

```bash
go run ./cmd/spanner_graph_e2e --dry-run
```

Run the live verification suite against GKE `jj-server` and Spanner Omni:

```bash
SPANNER_GRAPH_E2E_ALLOW_LIVE=1 ./run_spanner_graph_e2e.sh \
  --system-ns <spanner-graph-ns> \
  --bazel-disabled-ns <bazel-disabled-ns> \
  --local-blob-ns <local-blob-ns> \
  --gcs-blob-ns <gcs-blob-ns>
```

Regenerate `REPORT.md` deterministically from persisted live raw JSONs:

```bash
go run ./cmd/spanner_graph_e2e --report-only \
  --out-dir "${WORK_ROOT:-${TMPDIR:-/tmp}/jj-server-work}/spanner_graph_e2e/<run_id>" \
  --report-out REPORT.md
```
