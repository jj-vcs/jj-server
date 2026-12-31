# Observability

## Summary

jj-server exposes its telemetry on the optional `--metrics-listen` (`METRICS_LISTEN`) HTTP/h2c listener, implemented in [server/src/metrics.rs](../server/src/metrics.rs). [Prometheus](https://prometheus.io/) scrapes `/metrics`. `/statz` and `/perfz` are JSON views for people and scripts.

* **Per instance:** every replica keeps its own counters in memory, starting from zero at process start. Aggregate replicas in queries (`sum by`, `rate`, `increase`).
* **RPCs:** every call to the five JJ Server services is recorded by service and method: its latency in a histogram and its final gRPC status code in a counter. Only calls that pass authentication are recorded: no rejection by the authentication layer (`UNAUTHENTICATED`, or `DEADLINE_EXCEEDED` and `UNAVAILABLE` from a token verifier), and no call whose deadline expires or whose client goes away before authentication finishes. That includes requests that arrive with their deadline already expired, from authenticated callers too, so the absence of `DEADLINE_EXCEEDED` does not mean that no client ran out of time. A `PERMISSION_DENIED` for a valid credential whose scope does not cover the call (a commit-scoped token, or a worker acting for an actor on a write) is recorded. Health probes and requests to unknown paths outside these services are not recorded. A method missing from the protos is labelled `unknown`, so clients cannot create series.
* **Authentication:** every call to these services that does not pass authentication is counted by reason, such as a missing or invalid credential, an unreachable token verifier, or a deadline that expired during authentication. Calls that never reach authentication, such as those that arrive with their deadline already expired, are not counted, nor are calls whose client goes away or that panic before authentication finishes.
* **In flight:** a gauge per service counts the calls in progress, authenticated or not, from when the server receives a call until its response ends or the client goes away.
* **Storage:** every call to the `MetadataStore` and the `BlobStore` is timed by backend and trait method, failed ones too. Calls cut short by a deadline or by a client that went away count with the time they ran.
* **Workspace phases:** the phases of `RunActions` and `Query` that `/perfz` reports are also in a histogram by phase. `POST /perfz/reset` does not clear it.
* **Not measured:** connection pools and process resources.
* **jj-server-daemon:** exposes no metrics endpoint. It writes cache counters to `daemon.stats.json` for local debugging.
* **Traces:** off by default. With `OTEL_EXPORTER_OTLP_ENDPOINT` set, jj-server exports a span per sampled RPC over OTLP/HTTP, in the trace of the client that sent a W3C `traceparent`. See [Traces](#traces).

## Endpoints

| Path | Format | Access | Content |
|---|---|---|---|
| `/healthz` | text `ok` | Unauthenticated | Liveness: 200 while the process serves HTTP |
| `/readyz` | text `ok` or `not ready` | Unauthenticated | Readiness: 200 when a ping to the metadata store succeeds within 5 seconds and, with `--tls-cert`, a TLS handshake with the gRPC port presenting the configured certificate finishes within 2 seconds; otherwise 503. After a start it also stays 503 until every configured OIDC issuer, Google included, has delivered its signing keys once; a later issuer outage does not affect it. The gRPC health service does not wait for the keys, so point the readiness probe of a server with OIDC here. The handshake comes from this host, which has one handshake slot of its own beyond `--tls-max-pending-handshakes`, so outside clients holding every slot cannot make the replica unready. Readiness also stays green while outside clients hold every slot and new outside connections are refused: an unready replica would only move those connections to the next one. `tls_handshakes_pending` and `tls_handshakes_dropped_total` are the control. An expired certificate does not fail readiness: every replica would go unready at once while clients fail anyway, so `tls_certificate_expiry_days` and an alert below 14 days are the control. Concurrent probes share one ping; a result is reused for 250 ms |
| `/metrics` | Prometheus text 0.0.4 | Unauthenticated | The counters, gauges, and histograms listed below |
| `/statz` | JSON (`StatzSnapshot`) | Unauthenticated | Most counters and gauges from `/metrics` under JSON keys, plus a 10-second commit rate and RPC p50 and p95 |
| `/perfz` | JSON, phase name to `PhaseSummary` | Unauthenticated | Phase latency of the `RunActions` and `Query` RPCs. `GET` reads without clearing |
| `POST /perfz/reset` | JSON | Loopback binds only | Returns the phase summaries and clears them |

Binding `--metrics-listen` to a non-loopback address requires server authentication or `--allow-unauthenticated`, as for the main listener. `jj_server.v1.Admin` is served on the main listener only, never on `--metrics-listen`. The observability paths stay open on every bind.

`Admin.GetServerInfo` returns the source commit the binary was built from: the `JJ_SERVER_BUILD_COMMIT` environment variable at compile time, which the container image sets from its `BUILD_COMMIT` build argument, or `unknown` when the build did not set it. A deployment check compares it with the commit it deployed, for example `cargo run -p jj-server --example probe -- <url> --expect-commit <id>` ([server/examples/probe.rs](../server/examples/probe.rs)) with the token in `JJ_SERVER_CLIENT_AUTH_TOKEN`.

It also returns the server's name and crate version, the protocol version (`jj_server_common::PROTOCOL_VERSION`), the object formats it accepts (SHA-1 only), the limits it enforces (`--grpc-max-message-bytes`, the Admin cap of at most 4 MiB, the effective `--max-file-mb`, the `WriteFiles`/`BatchWrite` and path limits, and the `inline_changes` limits of `Workspaces`), and the metadata store with the SHA-256 of the schema DDL file the binary was built with (`expected_schema_digest`), so a check can tell whether two builds expect the same schema. The digest covers the file byte for byte and says nothing about the live database, which may still have an older schema.

## Prometheus metrics

All names carry the `jj_server_` prefix. The `blob_*` metrics refer to the primary blob store, which is a local directory, a Cloud Storage bucket, or an S3 bucket. `rpc_requests_total` has a series at 0 from startup for each known method and every code except `UNAUTHENTICATED`, 704 in all, and `auth_rejections_total` one at 0 for each reason, so that `rate()` and Managed Service for Prometheus count the first error of each kind after a restart: both take the first sample of a new series as its baseline. `rpc_duration_seconds` has no series for a method until its first call, `storage_duration_seconds` none for a backend and method until its first call, and `phase_duration_seconds` none for a phase until it is first recorded. The RPC labels carry the `grpc_` prefix, as in [go-grpc-prometheus](https://github.com/grpc-ecosystem/go-grpc-prometheus), so they do not collide with the `service` target label that a prometheus-operator `ServiceMonitor` adds. [deploy/grafana/jj-server.json](../deploy/grafana/jj-server.json) is a Grafana dashboard over these metrics; the GKE setup runs Grafana with it ([deploy/gcp/tofu/README.md](../deploy/gcp/tofu/README.md#see-the-dashboard)).

| Metric | Type | Labels | Measures | Recorded in |
|---|---|---|---|---|
| `commits_total` | counter | | Commits written by `WriteCommit`, batch writes, and `RunActions`. Working-copy commits from `OpenWorkspace` and `Query` inline snapshots are not counted | [server/src/backend/mod.rs](../server/src/backend/mod.rs), [server/src/backend/batch.rs](../server/src/backend/batch.rs), [server/src/workspace_actions/mod.rs](../server/src/workspace_actions/mod.rs) |
| `active_workspaces` | gauge | | Distinct workspaces this instance has seen updated (`UpdateWorkspace`) or opened (`OpenWorkspace`) and not deleted or closed since start, capped at 100,000 | `UpdateWorkspace` and `DeleteWorkspace`, `OpenWorkspace` and `CloseWorkspace`, repository deletion |
| `rpc_duration_seconds` | histogram | `grpc_service`, `grpc_method`, `le` | Latency of RPCs on `jj_server.backend.BackendService`, `jj_server.op_store.OpStoreService`, `jj_server.workspace.WorkspaceService`, `jj_server.v1.Workspaces`, and `jj_server.v1.Admin`, successful or not. Buckets from 1 ms to 10 s. Streaming RPCs record the time to response headers | `MetricsLayer` in [server/src/metrics.rs](../server/src/metrics.rs) |
| `storage_duration_seconds` | histogram | `backend`, `op`, `le` | Duration of `MetadataStore` and `BlobStore` calls. `backend` is the metadata store's name (`spanner`, `postgres`, `sqlite`, `memory`) or the blob store's kind (`gcs`, `s3`, `local`, `memory`, or `replicated` when the replication layer is on), and `op` is the trait method, such as `get_commit` or `put_blob`. Buckets from 1 ms to 10 s. A cancelled call counts until it is dropped; `get_blob_range_stream` counts until its stream is ready. With `backend="replicated"`, the blob calls include the replication layer's cache hits and peer fallbacks | `TimedMetadataStore` and `TimedBlobStore` in [server/src/store/timed.rs](../server/src/store/timed.rs) |
| `phase_duration_seconds` | histogram | `phase`, `le` | Duration of the `RunActions` and `Query` phases listed under [/perfz](#perfz), such as `ra_load_repo` or `q_total`. Buckets from 1 ms to 10 s. `POST /perfz/reset` does not clear it | The `record_phase` calls in [server/src/workspace_actions/mod.rs](../server/src/workspace_actions/mod.rs) |
| `rpc_requests_total` | counter | `grpc_service`, `grpc_method`, `grpc_code` | Finished RPCs on the same services, by final gRPC status code (`OK`, `NOT_FOUND`, ...). Streaming RPCs take the code from their trailers. `CANCELLED` also counts calls whose client went away first, and the `INTERNAL` and `DEADLINE_EXCEEDED` responses that `ResilienceLayer` makes for panics and deadlines are counted with their code. A client that sends its deadline usually gives up at about the moment the server's deadline fires, so many slow calls count as `CANCELLED` rather than `DEADLINE_EXCEEDED`: look at both codes for calls that took too long | `MetricsLayer` in [server/src/metrics.rs](../server/src/metrics.rs) |
| `auth_rejections_total` | counter | `reason` = `missing`, `malformed`, `invalid`, `commit_token`, `verifier_unavailable`, `deadline_exceeded`, `not_admitted` | Calls to the same services that did not pass authentication. `missing`: no credential. `malformed`: a credential header that cannot be parsed, such as one that is not `Bearer <token>`. `invalid`: a bearer token no verifier accepts, expired JWTs included. `commit_token`: a commit-scoped token that fails verification. `verifier_unavailable`: OIDC or Kubernetes `TokenReview` could not be reached (`UNAVAILABLE`). `deadline_exceeded`: the deadline expired while the credential was being verified. `not_admitted`: a valid credential whose principal no `--auth-config` admission rule admits (`PERMISSION_DENIED`). None of these calls is in the RPC metrics | `ServerAuthLayer` in [server/src/auth/mod.rs](../server/src/auth/mod.rs), counted by `MetricsLayer` in [server/src/metrics.rs](../server/src/metrics.rs) |
| `rpc_in_flight` | gauge | `grpc_service` | Calls to the same services in progress: from when the server receives a call until its response ends or the client goes away. Calls being authenticated and calls that fail authentication count too, so it shows load from any caller; health probes and unknown paths do not. A series at 0 for each service from startup | `MetricsLayer` in [server/src/metrics.rs](../server/src/metrics.rs) |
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
| `commit_graph_cache_requests_total` | counter | `result` = `hit`, `miss` | Lookups in the opt-in shared commit-graph cache (`--shared-commit-graph-cache-entries`). `result="miss"` counts leader misses initiating a fetch and excludes coalesced singleflight waiters counted in `commit_graph_cache_singleflight_coalesced_total` | [server/src/jj_lib_adapters/index/shared_cache.rs](../server/src/jj_lib_adapters/index/shared_cache.rs) |
| `commit_graph_cache_singleflight_coalesced_total` | counter | | Concurrent commit-graph lookups merged into one in-flight fetch | [server/src/jj_lib_adapters/index/shared_cache.rs](../server/src/jj_lib_adapters/index/shared_cache.rs) |
| `auth_jwks_stale_served_total` | counter | | Lookups of a token's signing key that expired OIDC or Google JWKS keys answered because a refresh had failed, whether or not a key matched. Lookups answered while a refresh is still running are not counted. Keys stay usable at most `jwks_max_stale_age` (1 hour) after their last successful fetch, 45 minutes past the 15-minute cache lifetime for Google; after that, verification fails with `UNAVAILABLE` until a fetch succeeds. Each failed refresh also logs a warning | `OidcValidator` in [server/src/auth/oidc.rs](../server/src/auth/oidc.rs) |
| `auth_jwks_refresh_failures_total` | counter | | Fetches of an OIDC or Google issuer's JWKS signing keys that failed: refused, timed out, or returned no usable key, at startup and later. Alert on any increase: Google users get `UNAVAILABLE` once the keys are 60 minutes old. It counts failures that no call waited for, too; a caller's own deadline never ends a fetch | `JwksSource` in [server/src/auth/oidc.rs](../server/src/auth/oidc.rs) |
| `panics_total` | counter | | Panics caught in request handlers and middleware | [server/src/resilience/mod.rs](../server/src/resilience/mod.rs) |
| `cas_mirror_dropped_total` | counter | | Reserved, always 0 | |
| `accept_errors_total` | counter | | Errors accepting a connection on the gRPC or the metrics port, such as too many open files (`EMFILE`). The listener logs a warning at most every 10 s, waits 100 ms and accepts again, so the server keeps running; alert on any increase. A connection the client aborted before it was accepted is skipped and not counted | `accept_stream` in [server/src/listener.rs](../server/src/listener.rs) |
| `tls_certificate_expiry_days` | gauge | | Days until the first certificate in the gRPC port's TLS chain expires (the server certificate or an intermediate), negative once it has. Only with `--tls-cert`. The certificate is read at startup, so rotation is a rolling restart | Read from the certificate's `notAfter` at scrape time, [server/src/metrics.rs](../server/src/metrics.rs) |
| `tls_handshakes_dropped_total` | counter | | Connections to the gRPC port closed without a handshake because `--tls-max-pending-handshakes` handshakes were in progress; alert on any increase. Only with `--tls-cert` | `HandshakeLimiter` in [server/src/tls.rs](../server/src/tls.rs) |
| `tls_handshakes_pending` | gauge | | TLS handshakes on the gRPC port holding a slot now, the one slot reserved for local peers included. When `tls_handshakes_pending - tls_handshakes_pending_reserved` reaches `tls_handshake_slots`, new outside connections are refused: alert on that. Only with `--tls-cert` | `HandshakeLimiter` in [server/src/tls.rs](../server/src/tls.rs) |
| `tls_handshakes_pending_reserved` | gauge | | 1 while a handshake holds the one slot reserved for local peers (the `/readyz` self-check, or clients relayed over loopback), else 0. Only with `--tls-cert` | `HandshakeLimiter` in [server/src/tls.rs](../server/src/tls.rs) |
| `tls_handshake_slots` | gauge | | The configured `--tls-max-pending-handshakes`. Only with `--tls-cert` | |
| `tls_handshake_timeouts_total` | counter | | TLS handshakes on the gRPC port closed because they did not finish within `--tls-handshake-timeout-secs`. Only with `--tls-cert` | `HandshakeDeadline` in [server/src/tls.rs](../server/src/tls.rs) |
| `tls_handshake_failures_total` | counter | | TLS handshakes on the gRPC port that failed after the client had sent data, other than by timing out: clients that refuse the certificate or do not speak TLS. A connection closed without sending anything, such as a TCP probe, is not counted. Only with `--tls-cert` | `HandshakeDeadline` in [server/src/tls.rs](../server/src/tls.rs) |

### Metrics that stay at zero

* **Blob metrics:** every `blob_*` metric comes from `ReplicatedBlobStore`. jj-server creates it only when one of these is set: peer stores (`--gcs-peer-buckets`, `--s3-peer-buckets`, or `--local-peer-blob-dirs`), `--blob-cache-mb` or `--blob-cache-bytes` above 0, or `--gcs-replication-retry-ms` above 0. A deployment with one blob store and default flags reports 0 for all of them.
* **Transaction retries:** SQLite and the in-memory store never increment `sql_tx_retries_total`.
* **Kill switch:** the reconcile kill-switch metrics move only when an operator configures a repository override.
* **Shared commit-graph cache:** `commit_graph_cache_requests_total` and `commit_graph_cache_singleflight_coalesced_total` stay at 0 unless `--shared-commit-graph-cache-entries` (`SHARED_COMMIT_GRAPH_CACHE_ENTRIES`) is set above 0.

## JSON endpoints

### /statz

`/statz` holds the counters and gauges from `/metrics` in one JSON object, without the RPC histograms, `rpc_requests_total`, `auth_rejections_total`, `auth_jwks_stale_served_total`, `auth_jwks_refresh_failures_total`, and `rpc_in_flight`. Some keys differ from the Prometheus names:

| `/statz` key | Prometheus series |
|---|---|
| `total_commits` | `jj_server_commits_total` |
| `db_tx_retries_total` | `jj_server_sql_tx_retries_total` |
| `blob_local_hits` | `jj_server_blob_local_hits_total` |
| `blob_cache_hits`, `blob_cache_misses` | `jj_server_blob_cache_requests_total{result}` |
| `reconcile_op_heads_total`, `reconcile_client_fallback_total` | `jj_server_reconcile_op_heads_total{outcome}`, summed and `client_fallback` |
| `reconcile_kill_switch_bypass_repos`, `reconcile_kill_switch_quarantine_repos` | `jj_server_reconcile_kill_switch_active_repos{mode}` |
| `blob_read_repairs_completed_total`, `blob_read_repairs_deduplicated_total` | `jj_server_blob_read_repairs_total{outcome}` |
| `commit_graph_cache_hits`, `commit_graph_cache_misses` | `jj_server_commit_graph_cache_requests_total{result}` |

It adds two values that Prometheus computes from the raw series:

* **`commits_per_second`:** commits over the last 10 seconds on this instance, divided by 10. `rate(jj_server_commits_total[1m])` gives a smoother 1-minute equivalent.
* **`rpc_p50_ms` and `rpc_p95_ms`:** percentiles over the last 4,096 RPCs on this instance, across all methods. `histogram_quantile(0.95, sum by (le) (rate(jj_server_rpc_duration_seconds_bucket[5m])))` gives comparable values; without `sum by (le)` it gives one quantile per method.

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

Each phase reports `count`, `total_ms`, `mean_ms`, and `max_ms` since the last reset, and `p50_ms`, `p95_ms`, and `p99_ms` over the latest 4,096 samples. Only `POST /perfz/reset` clears them. The `jj_server_phase_duration_seconds` histogram records the same phases and is not cleared.

## Request logs

Every RPC runs under a `grpc_rpc` tracing span with an `x-request-id`, which jj-server echoes on response headers and trailers ([server/src/resilience/mod.rs](../server/src/resilience/mod.rs)). Logs carry per-request detail that the metrics aggregate away.

## Audit logs

Lines on the `audit` tracing target are on by default (`audit=info`), also when `RUST_LOG` sets other levels without naming `audit`. They never contain a credential. A change, registration or deletion writes a line with `outcome="started"` before the server asks the store for it, and exactly one more with the same `audit_id` when the result is known. A started line without a second one means that the server was killed or crashed in between; treat it like `outcome="unknown"`. A call may still be running, so such a line is final only once the server that wrote it has stopped; the lines do not name the server, so take the pod from the log collector. The lines go to standard output, so a lost node or collector can lose both. Set `NO_COLOR=1` when the log is searched or parsed: by default the server writes color codes even to a file, and they sit between a field's name and its value, so a search for `outcome="unknown"` finds nothing.

* **Admission:** `event="admitted"` (INFO) records `caller_kind`, `caller_issuer`, `caller_subject` (the token's stable subject), `caller_email`, the `rule` that admitted the caller (such as `admit.subjects`, `admin_subjects`, `static_tokens.role`, or `legacy` for the `--auth-*` flags), `caller_role`, `create_projects`, and the `create_rule` that grants creation, which can be another rule than `rule`. Google users are admitted by `google.users.admin_emails`, `google.users.emails` or `google.users.domains`. Google service accounts are admitted by `google.service_accounts.admin_subjects`, `google.service_accounts.subjects` or `google.service_accounts.emails`. `event="not_admitted"` (WARN) records the principal, the token's hosted domain as `caller_hosted_domain`, and the reason the caller was given. Domain rules compare that hosted domain, not the domain of the email address, so a user with a listed address can still be refused; a validly signed Google token that fits no token class, such as one issued to another client (`azp`), has `caller_kind="unclassified"`. Each replica logs a given decision at most once every 5 minutes, so every admitted principal appears without a line per call, and a changed rule, role or email shows up as a new line. Use these lines to confirm who a caller is, and who was refused after a rule was removed.
* **Refused operations:** `event="not_authorized"` (INFO) records an admitted caller's kind, issuer, subject, verified email and role, the `permission` and `resource` it was refused, and the reason it was given, whether a role, a read-only credential, the actor repository suffix or the per-project ServiceAccount policy refused it. A read-only credential refused a whole RPC has the `rpc` instead, or `rpc="unknown"` for a path that is no RPC of this server. Each replica logs the same caller and permission, or the same caller and RPC, at most once every 5 minutes, so the line names the first resource refused in that time.
* **Registration and deletion:** `Namespace registered` (project and repository registration, with `created=false` for a repeat of an existing one, and `project_created=true` when registering a repository also created its project; both are looked up before the write, so of two simultaneous first registrations both can say `true`) and `delete_repository` / `delete_repository_rejected` record the caller's kind, issuer, principal, subject, verified email and role. `outcome` is `ok`, `failed` for a registration or deletion that was refused, or `unknown` when the server did not learn whether the store finished the registration or deletion, as for repository changes below; a deletion that fails once the store has it is `delete_repository_rejected` only if the call was refused, because a large repository is deleted in several transactions. A deletion whose caller hangs up while the server still checks its permission is logged as `unknown` too, although it never reached the store. A retry after an unknown outcome can say `created=false` or `existed=false`; the line with the unknown outcome then names who did it.
* **Repository changes:** `Repository change started` (INFO) is written before the store is asked for a change, and `Repository changed` after it, or `Repository not changed` when nothing was written. Each has the `rpc`, `repo_id` and the caller's kind, issuer, principal, subject, verified email and role. `event="op_heads_changed"` adds `replaced_heads` (the heads the call asked to replace), `new_head`, and, once it succeeded, `current_heads` (the heads after it); each list shows at most 32 IDs. `event="workspace_updated"` and `event="workspace_deleted"` add the `workspace`. An RPC that publishes and moves a workspace record writes these lines for each. Calls refused before they reach the store write none. Of the others, a call the store refused has `outcome="failed"`, and replays of an earlier request, a repeat of a publish or head update that changes no heads, a workspace update that names the expected operation and finds the record already as asked, and deletes that found no record have `outcome="unchanged"`; a delete in a repository that does not exist may write no line. Otherwise `outcome` is `ok`, or `unknown` when the server did not learn whether the store finished the change: the caller hung up, the deadline passed, the database connection broke, or the store failed without saying whether it had committed. During a database outage that includes calls that never reached the database. A mount that writes without pause adds about two lines every 2 seconds. There is no rate limit: a caller who repeats one write in a loop adds two lines per call, or four if it also moves a workspace record.

## Traces

jj-server exports [OpenTelemetry](https://opentelemetry.io/) spans when `OTEL_EXPORTER_OTLP_ENDPOINT` (or `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`) names an OTLP/HTTP collector, such as `http://otel-collector:4318`. The exporter reads the other standard `OTEL_EXPORTER_OTLP_*` variables, and the service name is `jj-server`. Without an endpoint, no span leaves the process and requests carry no trace context.

* **Server:** the `grpc_rpc` span of every RPC continues the caller's trace when the request carries a W3C `traceparent` header.
* **Sampling:** `OTEL_TRACES_SAMPLER` and `OTEL_TRACES_SAMPLER_ARG` choose the sampler. The default, `parentbased_always_on`, samples a call when its caller sampled it, and every call that arrives without a trace.
* **Filtering:** the `RUST_LOG` filter applies to exported spans too. A filter that drops `jj_server=info` also drops the `grpc_rpc` spans. Log events inside a span are exported with it as span events.
* **Client:** jj-server-lib sends the trace context of the caller's current span with its RPCs, so a process that exports spans (jj-daemon, for instance) shows its RPCs and jj-server's handling of them in one trace. Write batches that jj-server-lib flushes in the background carry no trace context.
* **Trust:** the context is read before authentication, and any caller can send any trace id, or a not-sampled flag that keeps jj-server's spans of its calls out of the export. The context only places spans in a trace: nothing depends on it for authorization or correctness.

The code is in [common/src/telemetry.rs](../common/src/telemetry.rs).

## jj-server-daemon

jj-server-daemon serves one user's jj CLI over a local socket. It exposes no HTTP endpoint and writes its cache counters to `daemon.stats.json` in its state directory:

* **Hits and misses:** `l1_hits`, `l2_hits`, `misses`, and `singleflight_coalesced`.
* **Upstream traffic:** `upstream_rpcs` and `write_through_objects`.
* **Cache size and errors:** `l1_bytes`, `l1_entries`, `l2_write_errors`, `l2_evicted_objects`, and `l2_evicted_bytes`.

A daemon has no replicas to scale, and the operating system reports its memory and CPU, so Prometheus does not scrape it.
