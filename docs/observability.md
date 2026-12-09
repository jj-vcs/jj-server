# Observability

## Summary

jj-server exposes its telemetry on the optional `--metrics-listen` (`METRICS_LISTEN`) HTTP/h2c listener, implemented in [server/src/metrics.rs](../server/src/metrics.rs). [Prometheus](https://prometheus.io/) scrapes `/metrics`. `/statz` and `/perfz` are JSON views for people and scripts.

* **Per instance:** every replica keeps its own counters in memory, starting from zero at process start. Aggregate replicas in queries (`sum by`, `rate`, `increase`).
* **RPC latency:** one histogram covers every RPC on the five JJ Server services, successful or not, except `UNAUTHENTICATED` rejections. Health probes and requests to unknown paths outside these services stay out of it as well. It has no method or status label.
* **Not measured:** RPC error counts (failed RPCs land in the latency histogram), storage backend latency, connection pools, and process resources. The `/perfz` phase timings have no Prometheus counterpart.
* **jj-server-daemon:** exposes no metrics endpoint. It writes cache counters to `daemon.stats.json` for local debugging.

## Endpoints

| Path | Format | Access | Content |
|---|---|---|---|
| `/healthz` | text `ok` | Unauthenticated | Liveness: 200 while the process serves HTTP |
| `/readyz` | text `ok` or `not ready` | Unauthenticated | Readiness: 200 when a ping to the metadata store succeeds within 5 seconds, otherwise 503. Concurrent probes share one ping; a result is reused for 250 ms |
| `/metrics` | Prometheus text 0.0.4 | Unauthenticated | The counters, gauges, and histogram listed below |
| `/statz` | JSON (`StatzSnapshot`) | Unauthenticated | The counters and gauges from `/metrics` under JSON keys, plus a 10-second commit rate and RPC p50 and p95 |
| `/perfz` | JSON, phase name to `PhaseSummary` | Unauthenticated | Phase latency of the `RunActions` and `Query` RPCs. `GET` reads without clearing |
| `POST /perfz/reset` | JSON | Loopback binds only | Returns the phase summaries and clears them |
| `jj_server.v1.Admin` gRPC | gRPC | Same authentication as the main gRPC port, none under `--allow-unauthenticated` | Administration RPCs on the same listener |

Binding `--metrics-listen` to a non-loopback address requires server authentication or `--allow-unauthenticated`, because the listener also serves `jj_server.v1.Admin`. The observability paths stay open on every bind.

## Prometheus metrics

All names carry the `jj_server_` prefix. Blob metrics refer to the primary blob store, which is a local directory, a Cloud Storage bucket, or an S3 bucket.

| Metric | Type | Labels | Measures | Recorded in |
|---|---|---|---|---|
| `commits_total` | counter | | Commits written by `WriteCommit`, batch writes, and `RunActions`. Working-copy commits from `OpenWorkspace` and `Query` inline snapshots are not counted | [server/src/backend/mod.rs](../server/src/backend/mod.rs), [server/src/backend/batch.rs](../server/src/backend/batch.rs), [server/src/workspace_actions/mod.rs](../server/src/workspace_actions/mod.rs) |
| `active_workspaces` | gauge | | Distinct workspaces this instance has seen updated (`UpdateWorkspace`) or opened (`OpenWorkspace`) and not deleted or closed since start, capped at 100,000 | `UpdateWorkspace` and `DeleteWorkspace`, `OpenWorkspace` and `CloseWorkspace`, repository deletion |
| `rpc_duration_seconds` | histogram | `le` | Latency of RPCs on `BackendService`, `OpStoreService`, `WorkspaceService`, `jj_server.v1.Workspaces`, and `jj_server.v1.Admin`. Buckets from 1 ms to 10 s. Streaming RPCs record the time to response headers | `MetricsLayer` in [server/src/metrics.rs](../server/src/metrics.rs) |
| `sql_tx_retries_total` | counter | | Metadata transaction retries on [Cloud Spanner](https://cloud.google.com/spanner) and [PostgreSQL](https://www.postgresql.org/). SQLite reports 0 | The Cloud Spanner and PostgreSQL metadata stores |
| `reconcile_op_heads_total` | counter | `outcome` = `merged`, `client_fallback` | `ReconcileOpHeads` outcomes. `client_fallback` includes kill-switch bypasses | [server/src/reconcile_op_heads/mod.rs](../server/src/reconcile_op_heads/mod.rs) |
| `reconcile_kill_switch_bypass_total` | counter | | `ReconcileOpHeads` calls bypassed by the per-repository kill switch, a subset of `client_fallback` | [server/src/reconcile_op_heads/mod.rs](../server/src/reconcile_op_heads/mod.rs) |
| `reconcile_kill_switch_quarantine_total` | counter | | `FAILED_PRECONDITION` rejections by quarantine on op-head mutations: `ReconcileOpHeads`, `UpdateOpHeads`, `PublishOperation`, batch publishes, and `jj_server.v1.Workspaces` writes | Op store, backend, and workspace actions |
| `reconcile_kill_switch_active_repos` | gauge | `mode` = `bypass`, `quarantine` | Repositories under a kill-switch override | Read from `ReconcileKillSwitch` at scrape time |
| `blob_cache_requests_total` | counter | `result` = `hit`, `miss` | Lookups in the in-memory blob cache (`--blob-cache-mb`) | `ReplicatedBlobStore` |
| `blob_local_hits_total` | counter | | Replicated reads served from the primary blob store | `ReplicatedBlobStore` |
| `blob_local_corruption_total` | counter | | Corrupt or size-mismatched payloads found in the primary blob store on read | `ReplicatedBlobStore` |
| `blob_origin_fallbacks_total` | counter | | Replicated reads served from a peer or origin store | `ReplicatedBlobStore` |
| `blob_read_repairs_total` | counter | `outcome` = `completed`, `deduplicated` | Read repairs of the primary blob store | `ReplicatedBlobStore` |
| `blob_visibility_lag_retries_total` | counter | | Retry sleeps while a replicated write becomes visible | `ReplicatedBlobStore` |
| `blob_singleflight_coalesced_total` | counter | | Concurrent fetches of one blob merged into one | `ReplicatedBlobStore` |
| `panics_total` | counter | | Panics caught in request handlers and middleware | [server/src/resilience/mod.rs](../server/src/resilience/mod.rs) |
| `cas_mirror_dropped_total` | counter | | Reserved, always 0 | |

### Metrics that stay at zero

* **Blob metrics:** every `blob_*` metric comes from `ReplicatedBlobStore`. jj-server creates it only when one of these is set: peer stores (`--gcs-peer-buckets`, `--s3-peer-buckets`, or `--local-peer-blob-dirs`), `--blob-cache-mb` or `--blob-cache-bytes` above 0, or `--gcs-replication-retry-ms` above 0. A deployment with one blob store and default flags reports 0 for all of them.
* **Transaction retries:** SQLite and the in-memory store never increment `sql_tx_retries_total`.
* **Kill switch:** the reconcile kill-switch metrics move only when an operator configures a repository override.

## JSON endpoints

### /statz

`/statz` holds the counters and gauges from `/metrics` in one JSON object, without the histogram. Some keys differ from the Prometheus names:

| `/statz` key | Prometheus series |
|---|---|
| `total_commits` | `jj_server_commits_total` |
| `db_tx_retries_total` | `jj_server_sql_tx_retries_total` |
| `blob_local_hits` | `jj_server_blob_local_hits_total` |
| `blob_cache_hits`, `blob_cache_misses` | `jj_server_blob_cache_requests_total{result}` |
| `reconcile_op_heads_total`, `reconcile_client_fallback_total` | `jj_server_reconcile_op_heads_total{outcome}`, summed and `client_fallback` |
| `reconcile_kill_switch_bypass_repos`, `reconcile_kill_switch_quarantine_repos` | `jj_server_reconcile_kill_switch_active_repos{mode}` |
| `blob_read_repairs_completed_total`, `blob_read_repairs_deduplicated_total` | `jj_server_blob_read_repairs_total{outcome}` |

It adds two values that Prometheus computes from the raw series:

* **`commits_per_second`:** commits over the last 10 seconds on this instance, divided by 10. `rate(jj_server_commits_total[1m])` gives a smoother 1-minute equivalent.
* **`rpc_p50_ms` and `rpc_p95_ms`:** percentiles over the last 4,096 RPCs on this instance, across all methods. `histogram_quantile` over `jj_server_rpc_duration_seconds_bucket` gives comparable values.

`/statz` never resets. It fits a quick look at one replica, and Prometheus fits trends across replicas.

### /perfz

`/perfz` reports latency phases of the `jj_server.v1.Workspaces` `RunActions` and `Query` RPCs, recorded in [server/src/workspace_actions/mod.rs](../server/src/workspace_actions/mod.rs):

| Phase | Covers |
|---|---|
| `ra_total` | One successful `RunActions` RPC, including all actions and publish retries |
| `ra_load_repo` | Loading the repository at its single operation head |
| `ra_snapshot` | Applying the client's inline changes as a new working-copy commit |
| `ra_action` | Running the requested actions and recreating the working-copy commit |
| `ra_tx_commit` | Publishing the transaction's operation, recorded only when publishing succeeds |
| `q_total` | One successful `Query` RPC |

`ra_load_repo`, `ra_snapshot`, and `ra_action` are recorded once per publish attempt, including attempts that lose the race to publish, so their counts can exceed the `ra_total` count. Failed RPCs record no `ra_total` or `q_total` sample.

Each phase reports `count`, `total_ms`, `mean_ms`, and `max_ms` since the last reset, and `p50_ms`, `p95_ms`, and `p99_ms` over the latest 4,096 samples. Only `POST /perfz/reset` clears them. No Prometheus metric carries these phases.

## Request logs

Every RPC runs under a `grpc_rpc` tracing span with an `x-request-id`, which jj-server echoes on response headers and trailers ([server/src/resilience/mod.rs](../server/src/resilience/mod.rs)). Logs carry per-request detail that the metrics aggregate away.

## jj-server-daemon

jj-server-daemon serves one user's jj CLI over a local socket. It exposes no HTTP endpoint and writes its cache counters to `daemon.stats.json` in its state directory:

* **Hits and misses:** `l1_hits`, `l2_hits`, `misses`, and `singleflight_coalesced`.
* **Upstream traffic:** `upstream_rpcs` and `write_through_objects`.
* **Cache size and errors:** `l1_bytes`, `l1_entries`, `l2_write_errors`, `l2_evicted_objects`, and `l2_evicted_bytes`.

A daemon has no replicas to scale, and the operating system reports its memory and CPU, so Prometheus does not scrape it.
