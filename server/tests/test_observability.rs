// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use jj_server::auth::ServerAuthLayer;
use jj_server::backend::JjServerBackendService;
use jj_server::metrics::{
    MetricsLayer, ReadinessProbe, ServerMetrics, StatzSnapshot, bind_and_serve_metrics,
    bind_and_serve_metrics_with_readiness,
};
use jj_server::op_store::JjServerOpStoreService;
use jj_server::store::{
    CompositeStore, MemoryBlobStore, MemoryMetadataStore, MetadataStore, ReplicatedBlobStore,
    ReplicatedBlobStoreConfig,
};
use jj_server::workspace::JjServerWorkspaceService;
use jj_server_common::backend::backend_service_client::BackendServiceClient;
use jj_server_common::backend::backend_service_server::BackendServiceServer;
use jj_server_common::backend::*;
use jj_server_common::op_store::op_store_service_client::OpStoreServiceClient;
use jj_server_common::op_store::op_store_service_server::OpStoreServiceServer;
use jj_server_common::op_store::*;
use jj_server_common::workspace::workspace_service_client::WorkspaceServiceClient;
use jj_server_common::workspace::workspace_service_server::WorkspaceServiceServer;
use jj_server_common::workspace::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tonic::{Code, Request};
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::health_client::HealthClient;

async fn http_get(addr: SocketAddr, path: &str) -> (u16, HashMap<String, String>, String) {
    let mut stream = TcpStream::connect(addr)
        .await
        .expect("connect to metrics HTTP server");
    let req = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8(raw).expect("HTTP response should be valid UTF-8");
    let (head, body) = text
        .split_once("\r\n\r\n")
        .expect("HTTP response must contain header/body separator");
    let mut lines = head.lines();
    let status_line = lines.next().expect("status line");
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .expect("status code")
        .parse()
        .expect("numeric status code");
    let mut headers = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    (status, headers, body.to_string())
}

fn sample_commit(desc: &str, change_byte: u8) -> Commit {
    Commit {
        commit_id: Vec::new(),
        change_id: vec![change_byte; jj_server_common::CHANGE_ID_LENGTH],
        parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
        description: desc.to_string(),
        author: Some(Signature {
            name: "Alice".to_string(),
            email: "alice@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_000_000,
                tz_offset: 0,
            }),
        }),
        committer: Some(Signature {
            name: "Alice".to_string(),
            email: "alice@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_000_000,
                tz_offset: 0,
            }),
        }),
        ..Default::default()
    }
}

/// Sums the samples of one series name over all its label sets whose labels end with
/// `labels_suffix` (pass `""` for all of them).
fn sum_series(samples: &HashMap<String, f64>, name: &str, labels_suffix: &str) -> f64 {
    samples
        .iter()
        .filter(|(key, _)| {
            key.strip_prefix(name).is_some_and(|labels| {
                (labels.is_empty() && labels_suffix.is_empty())
                    || (labels.starts_with('{') && labels.ends_with(&format!("{labels_suffix}}}")))
            })
        })
        .map(|(_, value)| value)
        .sum()
}

/// The pre-created `rpc_requests_total` series of successful `WriteCommit` calls.
const WRITE_COMMIT_OK: &str = "jj_server_rpc_requests_total{grpc_service=\"jj_server.backend.BackendService\",\
                               grpc_method=\"WriteCommit\",grpc_code=\"OK\"}";

fn parse_prometheus_samples(body: &str) -> HashMap<String, f64> {
    assert!(
        body.ends_with('\n'),
        "Prometheus exposition payload must end with a newline"
    );
    let mut samples = HashMap::new();
    for line in body.lines() {
        assert!(!line.is_empty(), "unexpected blank line in Prometheus body");
        if line.starts_with('#') {
            assert!(
                line.starts_with("# HELP ") || line.starts_with("# TYPE "),
                "unexpected comment line: {line}"
            );
            continue;
        }
        let (metric, value_str) = line
            .split_once(' ')
            .unwrap_or_else(|| panic!("malformed Prometheus sample line: {line}"));
        let val: f64 = value_str
            .parse()
            .unwrap_or_else(|e| panic!("non-numeric Prometheus value in {line:?}: {e}"));
        assert!(val.is_finite(), "non-finite metric value in {line:?}");
        samples.insert(metric.to_string(), val);
    }
    samples
}

#[tokio::test]
async fn test_observability_endpoints_live_metrics_and_prometheus_format() {
    let metrics = ServerMetrics::new();
    let meta: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    let local_blobs = Arc::new(MemoryBlobStore::new());
    let replicated = ReplicatedBlobStore::new(
        local_blobs,
        Vec::new(),
        meta.clone(),
        ReplicatedBlobStoreConfig {
            cache_capacity_bytes: 1024 * 1024,
            ..Default::default()
        },
    );
    metrics.attach_replication_stats(replicated.stats().clone());
    let store = Arc::new(CompositeStore::new(meta, Arc::new(replicated)));

    let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
    let (metrics_addr, metrics_task) = bind_and_serve_metrics(
        "127.0.0.1:0".parse().unwrap(),
        metrics.clone(),
        async move {
            let _ = shutdown_rx.wait_for(|&stopped| stopped).await;
        },
    )
    .await
    .unwrap();

    let (mut health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter
        .set_service_status("", tonic_health::ServingStatus::Serving)
        .await;
    let grpc_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = grpc_listener.local_addr().unwrap();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(grpc_listener);

    let backend_svc = JjServerBackendService::with_metrics(store.clone(), metrics.clone());
    let op_store_svc = JjServerOpStoreService::with_metrics(store.clone(), metrics.clone());
    let workspace_svc = JjServerWorkspaceService::with_metrics(store.clone(), metrics.clone());
    let mut grpc_shutdown = shutdown_tx.subscribe();
    let grpc_metrics = metrics.clone();
    tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .layer(MetricsLayer::new(grpc_metrics))
            // Lets every call through, as with no credentials configured, and opens the gate
            // `MetricsLayer` records behind.
            .layer(ServerAuthLayer::disabled())
            .add_service(health_service)
            .add_service(BackendServiceServer::new(backend_svc))
            .add_service(OpStoreServiceServer::new(op_store_svc))
            .add_service(WorkspaceServiceServer::new(workspace_svc))
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = grpc_shutdown.wait_for(|&stopped| stopped).await;
            })
            .await;
    });

    let (status, _, health_body) = http_get(metrics_addr, "/healthz").await;
    assert_eq!(status, 200);
    assert_eq!(health_body, "ok\n");

    // `bind_and_serve_metrics` leaves readiness unwired, so `/readyz` fails closed.
    let (ready_status, _, ready_body) = http_get(metrics_addr, "/readyz").await;
    assert_eq!(ready_status, 503);
    assert_eq!(ready_body, "not ready\n");

    // Health probes over gRPC must not count toward RPC duration histogram samples.
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{grpc_addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut health_client = HealthClient::new(channel.clone());
    health_client
        .check(HealthCheckRequest {
            service: String::new(),
        })
        .await
        .unwrap();
    let (_, _, prom_after_health) = http_get(metrics_addr, "/metrics").await;
    let samples_after_health = parse_prometheus_samples(&prom_after_health);
    assert_eq!(
        sum_series(
            &samples_after_health,
            "jj_server_rpc_duration_seconds_count",
            ""
        ),
        0.0,
        "gRPC health checks must be excluded from RPC latency metrics"
    );
    // The zero check above is only meaningful while the series exist: the pre-created counter
    // of a known method is exported at 0.
    assert_eq!(
        samples_after_health.get(WRITE_COMMIT_OK),
        Some(&0.0),
        "missing pre-created series in {samples_after_health:?}"
    );

    let mut backend = BackendServiceClient::new(channel.clone());
    let mut op_store = OpStoreServiceClient::new(channel.clone());
    let mut workspace = WorkspaceServiceClient::new(channel);

    backend
        .register_repository(Request::new(RegisterRepositoryRequest {
            project_id: "obs-proj".to_string(),
            repo_id: Some("obs-repo".to_string()),
            name: None,
            hash_algorithm: HashAlgorithm::Sha1 as i32,
        }))
        .await
        .unwrap();

    // Write + read a file twice so ReplicatedBlobStore records 1 cache miss + 1 cache hit.
    let file_id = backend
        .write_file(Request::new(WriteFileRequest {
            project_id: "obs-proj".to_string(),
            content: b"observability cached blob".to_vec(),
            path: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .file_id;
    for _ in 0..2 {
        let mut stream = backend
            .read_file(Request::new(ReadFileRequest {
                project_id: "obs-proj".to_string(),
                file_id: file_id.clone(),
                offset: 0,
                max_bytes: 0,
                path: String::new(),
            }))
            .await
            .unwrap()
            .into_inner();
        let mut data = Vec::new();
        while let Some(frame) = stream.message().await.unwrap() {
            data.extend_from_slice(&frame.chunk);
        }
        assert_eq!(data, b"observability cached blob");
    }

    let mut commit_ids = Vec::new();
    for idx in 1u8..=3u8 {
        let cid = backend
            .write_commit(Request::new(WriteCommitRequest {
                project_id: "obs-proj".to_string(),
                commit: Some(sample_commit(&format!("commit {idx}\n"), idx)),
            }))
            .await
            .unwrap()
            .into_inner()
            .commit_id;
        commit_ids.push(cid);
    }

    // Create 2 workspaces (and update ws-1 twice to verify idempotent tracking).
    #[allow(deprecated)]
    let make_ws = |name: &str| WorkspaceState {
        repo_id: "obs-repo".to_string(),
        user: "alice@example.com".to_string(),
        workspace_name: name.to_string(),
        commit_id: commit_ids[0].clone(),
        operation_id: jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec(),
        tree_id: jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
        tree_ids: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
        conflict_labels: Vec::new(),
        sparse_patterns: vec![String::new()],
        sparse_patterns_set: true,
    };
    workspace
        .update_workspace(Request::new(UpdateWorkspaceRequest {
            workspace: Some(make_ws("ws-1")),
            expected_operation_id: None,
            request_id: Vec::new(),
        }))
        .await
        .unwrap();
    workspace
        .update_workspace(Request::new(UpdateWorkspaceRequest {
            workspace: Some(make_ws("ws-1")),
            expected_operation_id: None,
            request_id: Vec::new(),
        }))
        .await
        .unwrap();
    workspace
        .update_workspace(Request::new(UpdateWorkspaceRequest {
            workspace: Some(make_ws("ws-2")),
            expected_operation_id: None,
            request_id: Vec::new(),
        }))
        .await
        .unwrap();

    // Verify active_workspaces == 2 before deleting ws-1 -> 1.
    let (statz_status, statz_headers, statz_body) = http_get(metrics_addr, "/statz").await;
    assert_eq!(statz_status, 200);
    assert!(
        statz_headers
            .get("content-type")
            .is_some_and(|v| v.contains("application/json")),
        "unexpected /statz content-type: {statz_headers:?}"
    );
    let mid_snap: StatzSnapshot = serde_json::from_str(&statz_body).unwrap();
    assert_eq!(mid_snap.active_workspaces, 2);

    workspace
        .delete_workspace(Request::new(DeleteWorkspaceRequest {
            repo_id: "obs-repo".to_string(),
            workspace_name: "ws-1".to_string(),
            request_id: Vec::new(),
        }))
        .await
        .unwrap();

    // Converged ReconcileOpHeads call (outcome="merged").
    let rec_ok = op_store
        .reconcile_op_heads(Request::new(ReconcileOpHeadsRequest {
            repo_id: "obs-repo".to_string(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(!rec_ok.client_resolution_required);

    // Divergent heads without commit_predecessors_set -> client_resolution_required = true.
    for (head_cid, desc) in [(&commit_ids[0], "branch-a"), (&commit_ids[1], "branch-b")] {
        op_store
            .publish_operation(Request::new(PublishOperationRequest {
                workspace: None,
                repo_id: "obs-repo".to_string(),
                view: Some(View {
                    head_ids: vec![head_cid.clone()],
                    ..Default::default()
                }),
                operation: Some(Operation {
                    view_id: Vec::new(),
                    parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                    metadata: Some(OperationMetadata {
                        description: desc.to_string(),
                        ..Default::default()
                    }),
                    commit_predecessors: Vec::new(),
                    commit_predecessors_set: false,
                }),
                old_op_head_ids: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
            }))
            .await
            .unwrap();
    }
    let rec_fallback = op_store
        .reconcile_op_heads(Request::new(ReconcileOpHeadsRequest {
            repo_id: "obs-repo".to_string(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(rec_fallback.client_resolution_required);

    metrics
        .db_tx_retries_counter()
        .fetch_add(2, Ordering::Relaxed);

    // Delete repository -> removes remaining ws-2 from active_workspaces -> 0.
    let del_resp = backend
        .delete_repository(Request::new(DeleteRepositoryRequest {
            repo_id: "obs-repo".to_string(),
            project_id: Some("obs-proj".to_string()),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(del_resp.existed);

    let (status, _, statz_body) = http_get(metrics_addr, "/statz").await;
    assert_eq!(status, 200);
    let snap: StatzSnapshot = serde_json::from_str(&statz_body).unwrap();
    assert_eq!(snap.total_commits, 3);
    assert!(
        snap.commits_per_second > 0.0,
        "got {}",
        snap.commits_per_second
    );
    assert_eq!(snap.active_workspaces, 0);
    assert!(snap.rpc_p50_ms >= 0.0);
    assert!(snap.rpc_p95_ms >= snap.rpc_p50_ms);
    assert_eq!(snap.cas_mirror_dropped_total, 0);
    assert_eq!(snap.db_tx_retries_total, 2);
    assert_eq!(snap.reconcile_op_heads_total, 2);
    assert_eq!(snap.reconcile_client_fallback_total, 1);
    assert_eq!(snap.reconcile_kill_switch_bypass_total, 0);
    assert_eq!(snap.reconcile_kill_switch_quarantine_total, 0);
    assert_eq!(snap.reconcile_kill_switch_bypass_repos, 0);
    assert_eq!(snap.reconcile_kill_switch_quarantine_repos, 0);
    assert_eq!(snap.blob_cache_hits, 1);
    assert_eq!(snap.blob_cache_misses, 1);
    assert_eq!(snap.blob_local_hits, 1);
    assert_eq!(snap.blob_local_corruption_total, 0);
    assert_eq!(snap.blob_origin_fallbacks_total, 0);
    assert_eq!(snap.blob_read_repairs_completed_total, 0);
    assert_eq!(snap.blob_read_repairs_deduplicated_total, 0);
    assert_eq!(snap.blob_visibility_lag_retries_total, 0);
    assert_eq!(snap.blob_singleflight_coalesced_total, 0);
    assert_eq!(snap.panics_total, 0);

    // Prometheus 0.0.4 /metrics output and parity with /statz.
    let (prom_status, prom_headers, prom_body) = http_get(metrics_addr, "/metrics").await;
    assert_eq!(prom_status, 200);
    assert_eq!(
        prom_headers.get("content-type").map(String::as_str),
        Some("text/plain; version=0.0.4; charset=utf-8")
    );
    let samples = parse_prometheus_samples(&prom_body);
    assert_eq!(samples.get("jj_server_commits_total"), Some(&3.0));
    assert_eq!(samples.get("jj_server_active_workspaces"), Some(&0.0));
    assert_eq!(
        samples.get("jj_server_cas_mirror_dropped_total"),
        Some(&0.0)
    );
    assert_eq!(samples.get("jj_server_sql_tx_retries_total"), Some(&2.0));
    assert_eq!(
        samples.get("jj_server_reconcile_op_heads_total{outcome=\"merged\"}"),
        Some(&1.0)
    );
    assert_eq!(
        samples.get("jj_server_reconcile_op_heads_total{outcome=\"client_fallback\"}"),
        Some(&1.0)
    );
    assert_eq!(
        samples.get("jj_server_reconcile_kill_switch_bypass_total"),
        Some(&0.0)
    );
    assert_eq!(
        samples.get("jj_server_reconcile_kill_switch_quarantine_total"),
        Some(&0.0)
    );
    assert_eq!(
        samples.get("jj_server_reconcile_kill_switch_active_repos{mode=\"bypass\"}"),
        Some(&0.0)
    );
    assert_eq!(
        samples.get("jj_server_reconcile_kill_switch_active_repos{mode=\"quarantine\"}"),
        Some(&0.0)
    );
    assert_eq!(
        samples.get("jj_server_blob_cache_requests_total{result=\"hit\"}"),
        Some(&1.0)
    );
    assert_eq!(
        samples.get("jj_server_blob_cache_requests_total{result=\"miss\"}"),
        Some(&1.0)
    );
    assert_eq!(samples.get("jj_server_blob_local_hits_total"), Some(&1.0));
    assert_eq!(
        samples.get("jj_server_blob_local_corruption_total"),
        Some(&0.0)
    );
    assert_eq!(
        samples.get("jj_server_blob_origin_fallbacks_total"),
        Some(&0.0)
    );
    assert_eq!(
        samples.get("jj_server_blob_read_repairs_total{outcome=\"completed\"}"),
        Some(&0.0)
    );
    assert_eq!(
        samples.get("jj_server_blob_read_repairs_total{outcome=\"deduplicated\"}"),
        Some(&0.0)
    );
    assert_eq!(
        samples.get("jj_server_blob_visibility_lag_retries_total"),
        Some(&0.0)
    );
    assert_eq!(
        samples.get("jj_server_blob_singleflight_coalesced_total"),
        Some(&0.0)
    );
    assert_eq!(samples.get("jj_server_panics_total"), Some(&0.0));

    let rpc_count = sum_series(&samples, "jj_server_rpc_duration_seconds_count", "");
    assert!(
        rpc_count >= 14.0,
        "expected >= 14 recorded RPCs, got {rpc_count}"
    );
    assert_eq!(
        sum_series(
            &samples,
            "jj_server_rpc_duration_seconds_bucket",
            "le=\"+Inf\""
        ),
        rpc_count
    );
    assert!(sum_series(&samples, "jj_server_rpc_duration_seconds_sum", "") >= 0.0);
    // Every recorded call has finished, so each one also has a status.
    assert_eq!(
        sum_series(&samples, "jj_server_rpc_requests_total", ""),
        rpc_count
    );
    assert!(
        samples
            .get(
                "jj_server_rpc_requests_total{grpc_service=\"jj_server.backend.BackendService\",\
                 grpc_method=\"WriteCommit\",grpc_code=\"OK\"}"
            )
            .is_some_and(|count| *count >= 1.0),
        "missing WriteCommit OK series in {samples:?}"
    );

    let mut prev_bucket = 0.0;
    for le in [
        "0.001", "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10",
        "+Inf",
    ] {
        let val = sum_series(
            &samples,
            "jj_server_rpc_duration_seconds_bucket",
            &format!("le=\"{le}\""),
        );
        assert!(val >= prev_bucket, "histogram bucket le={le} decreased");
        prev_bucket = val;
    }

    let _ = shutdown_tx.send(true);
    metrics_task.await.unwrap();
}

#[tokio::test]
async fn test_server_cli_metrics_listen_unauthenticated_and_fail_fast() {
    // Invalid --metrics-listen fails fast before creating SQLite DB.
    let dir = tempfile::tempdir().unwrap();
    let sqlite_path = dir.path().join("must_not_exist.db");
    let mut cmd = std::process::Command::new(testutils::server_binary_path());
    for var in testutils::SANITIZED_SERVER_ENV_VARS {
        cmd.env_remove(var);
    }
    let out = cmd
        .args([
            "--port=0",
            "--store-type=sqlite",
            &format!("--sqlite-path={}", sqlite_path.display()),
            "--metrics-listen=not-a-valid-addr",
        ])
        .output()
        .expect("spawn jj-server");
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("invalid --metrics-listen"),
        "unexpected stderr: {stderr}"
    );
    assert!(!sqlite_path.exists());

    // Blank METRICS_LISTEN disables the observability server.
    let blank_server = testutils::spawn_server_with_env(&[("METRICS_LISTEN", "   ")], &[]).await;
    let blank_channel = tonic::transport::Endpoint::from_shared(blank_server.url().to_string())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut blank_health = HealthClient::new(blank_channel);
    blank_health
        .check(HealthCheckRequest {
            service: String::new(),
        })
        .await
        .unwrap();

    // Subprocess with Bearer auth + --metrics-listen=127.0.0.1:0 serves /healthz, /statz, /metrics unauthenticated.
    let server = testutils::spawn_server_with_env(
        &[("JJ_SERVER_AUTH_TOKEN", "obs-secret-token")],
        &["--metrics-listen=127.0.0.1:0"],
    )
    .await;
    let metrics_addr = server
        .metrics_addr()
        .expect("metrics listener address should be logged on startup");

    let (h_status, _, h_body) = http_get(metrics_addr, "/healthz").await;
    assert_eq!(h_status, 200);
    assert_eq!(h_body, "ok\n");

    let (r_status, _, r_body) = http_get(metrics_addr, "/readyz").await;
    assert_eq!(r_status, 200);
    assert_eq!(r_body, "ok\n");

    let channel = tonic::transport::Endpoint::from_shared(server.url().to_string())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut backend = BackendServiceClient::new(channel.clone());

    // Unauthenticated gRPC still fails with UNAUTHENTICATED and must not skew RPC latency metrics.
    let err = backend
        .register_repository(Request::new(RegisterRepositoryRequest {
            project_id: "subproc-proj".to_string(),
            repo_id: None,
            name: None,
            hash_algorithm: HashAlgorithm::Sha1 as i32,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unauthenticated);

    // ServerAuthLayer rejects unauthenticated requests to unknown gRPC paths and trailing-slash
    // service roots before routing; authenticated requests to those unrouted paths return
    // UNIMPLEMENTED. MetricsLayer must ignore both so they cannot pollute latency samples.
    let mut raw_grpc = tonic::client::Grpc::new(channel);
    for unrouted_path in [
        "/unknown.Service/Probe",
        "/jj_server.backend.BackendService/",
    ] {
        raw_grpc.ready().await.unwrap();
        let codec = tonic::codec::ProstCodec::<
            HealthCheckRequest,
            tonic_health::pb::HealthCheckResponse,
        >::default();
        let unauth_err = raw_grpc
            .unary(
                Request::new(HealthCheckRequest {
                    service: String::new(),
                }),
                http::uri::PathAndQuery::from_static(unrouted_path),
                codec,
            )
            .await
            .unwrap_err();
        assert_eq!(
            unauth_err.code(),
            Code::Unauthenticated,
            "unauthenticated path={unrouted_path}"
        );

        raw_grpc.ready().await.unwrap();
        let mut authed_probe = Request::new(HealthCheckRequest {
            service: String::new(),
        });
        authed_probe
            .metadata_mut()
            .insert("authorization", "Bearer obs-secret-token".parse().unwrap());
        let codec = tonic::codec::ProstCodec::<
            HealthCheckRequest,
            tonic_health::pb::HealthCheckResponse,
        >::default();
        let unknown_err = raw_grpc
            .unary(
                authed_probe,
                http::uri::PathAndQuery::from_static(unrouted_path),
                codec,
            )
            .await
            .unwrap_err();
        assert_eq!(
            unknown_err.code(),
            Code::Unimplemented,
            "authenticated path={unrouted_path}"
        );
    }

    let (unauth_status, _, unauth_body) = http_get(metrics_addr, "/metrics").await;
    assert_eq!(unauth_status, 200);
    let unauth_samples = parse_prometheus_samples(&unauth_body);
    assert_eq!(
        sum_series(&unauth_samples, "jj_server_rpc_duration_seconds_count", "")
            + sum_series(&unauth_samples, "jj_server_rpc_requests_total", ""),
        0.0,
        "UNAUTHENTICATED rejections and unknown paths must not be recorded in RPC duration metrics"
    );
    assert_eq!(
        unauth_samples.get(WRITE_COMMIT_OK),
        Some(&0.0),
        "missing pre-created series in {unauth_samples:?}"
    );

    // Authenticated RegisterRepository + WriteCommit increments /statz and /metrics.
    let mut reg_req = Request::new(RegisterRepositoryRequest {
        project_id: "subproc-proj".to_string(),
        repo_id: Some("subproc-repo".to_string()),
        name: None,
        hash_algorithm: HashAlgorithm::Sha1 as i32,
    });
    reg_req
        .metadata_mut()
        .insert("authorization", "Bearer obs-secret-token".parse().unwrap());
    backend.register_repository(reg_req).await.unwrap();

    let mut commit_req = Request::new(WriteCommitRequest {
        project_id: "subproc-proj".to_string(),
        commit: Some(sample_commit("subprocess commit\n", 0x99)),
    });
    commit_req
        .metadata_mut()
        .insert("authorization", "Bearer obs-secret-token".parse().unwrap());
    backend.write_commit(commit_req).await.unwrap();

    // Poll briefly in case the final response future drops right after client decode.
    let mut snap = StatzSnapshot::default();
    for _ in 0..20 {
        let (st, _, body) = http_get(metrics_addr, "/statz").await;
        assert_eq!(st, 200);
        snap = serde_json::from_str(&body).unwrap();
        if snap.total_commits == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(snap.total_commits, 1);
    assert!(snap.commits_per_second > 0.0);
    assert_eq!(snap.cas_mirror_dropped_total, 0);

    let (m_status, _, m_body) = http_get(metrics_addr, "/metrics").await;
    assert_eq!(m_status, 200);
    let samples = parse_prometheus_samples(&m_body);
    assert_eq!(samples.get("jj_server_commits_total"), Some(&1.0));

    // The real binary, with a static token, records the authenticated calls (so its
    // `ServerAuthLayer` opens the gate `MetricsLayer` records behind) and nothing for the
    // rejected one.
    let register_ok = "jj_server_rpc_requests_total{grpc_service=\"jj_server.backend.BackendService\",\
                       grpc_method=\"RegisterRepository\",grpc_code=\"OK\"}";
    let register_unauth = "jj_server_rpc_requests_total{grpc_service=\"jj_server.backend.BackendService\",\
                           grpc_method=\"RegisterRepository\",grpc_code=\"UNAUTHENTICATED\"}";
    let mut samples = samples;
    for _ in 0..20 {
        if samples.get(WRITE_COMMIT_OK) == Some(&1.0) && samples.get(register_ok) == Some(&1.0) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
        let (_, _, body) = http_get(metrics_addr, "/metrics").await;
        samples = parse_prometheus_samples(&body);
    }
    assert_eq!(samples.get(WRITE_COMMIT_OK), Some(&1.0), "{samples:?}");
    assert_eq!(samples.get(register_ok), Some(&1.0), "{samples:?}");
    assert_eq!(samples.get(register_unauth), None, "{samples:?}");
    assert_eq!(
        sum_series(&samples, "jj_server_rpc_requests_total", ""),
        2.0,
        "{samples:?}"
    );

    // The binary times its in-memory metadata store: WriteCommit stored one commit.
    assert!(
        samples
            .get("jj_server_storage_duration_seconds_count{backend=\"memory\",op=\"put_commit\"}")
            .is_some_and(|count| *count >= 1.0),
        "no timed put_commit in {samples:?}"
    );
}

#[tokio::test]
async fn test_multi_replica_delete_and_reregister_immediately_isolates_projects_over_grpc() {
    let meta: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    let blobs = Arc::new(MemoryBlobStore::new());
    let store_a = Arc::new(CompositeStore::new(meta.clone(), blobs.clone()));
    let store_b = Arc::new(CompositeStore::new(meta, blobs));

    let (shutdown_tx, _) = tokio::sync::watch::channel(false);
    let mut channels = Vec::new();
    for store in [store_a, store_b] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        let mut rx = shutdown_tx.subscribe();
        tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(BackendServiceServer::new(JjServerBackendService::new(
                    store.clone(),
                )))
                .add_service(OpStoreServiceServer::new(JjServerOpStoreService::new(
                    store.clone(),
                )))
                .add_service(WorkspaceServiceServer::new(JjServerWorkspaceService::new(
                    store,
                )))
                .serve_with_incoming_shutdown(incoming, async move {
                    let _ = rx.wait_for(|&stopped| stopped).await;
                })
                .await;
        });
        let ch = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        channels.push(ch);
    }

    let mut backend_a = BackendServiceClient::new(channels[0].clone());
    let mut backend_b = BackendServiceClient::new(channels[1].clone());
    let mut op_store_b = OpStoreServiceClient::new(channels[1].clone());

    // Register repo-1 in proj-a via Replica A, write a file + commit, and warm Replica B.
    backend_a
        .register_repository(Request::new(RegisterRepositoryRequest {
            project_id: "proj-a".to_string(),
            repo_id: Some("repo-1".to_string()),
            name: None,
            hash_algorithm: HashAlgorithm::Sha1 as i32,
        }))
        .await
        .unwrap();
    let file_a = backend_a
        .write_file(Request::new(WriteFileRequest {
            project_id: "repo-1".to_string(),
            content: b"replica proj-a secret".to_vec(),
            path: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .file_id;
    let commit_a = backend_a
        .write_commit(Request::new(WriteCommitRequest {
            project_id: "repo-1".to_string(),
            commit: Some(sample_commit("proj-a commit\n", 0x31)),
        }))
        .await
        .unwrap()
        .into_inner()
        .commit_id;

    // Warm Replica B by reading the file through repo-1.
    let mut stream = backend_b
        .read_file(Request::new(ReadFileRequest {
            project_id: "repo-1".to_string(),
            file_id: file_a.clone(),
            offset: 0,
            max_bytes: 0,
            path: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    let mut buf = Vec::new();
    while let Some(frame) = stream.message().await.unwrap() {
        buf.extend_from_slice(&frame.chunk);
    }
    assert_eq!(buf, b"replica proj-a secret");

    // Replica A deletes repo-1 (proj-a) and immediately re-registers repo-1 in proj-b.
    let deleted = backend_a
        .delete_repository(Request::new(DeleteRepositoryRequest {
            repo_id: "repo-1".to_string(),
            project_id: Some("proj-a".to_string()),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(deleted.existed);
    backend_a
        .register_repository(Request::new(RegisterRepositoryRequest {
            project_id: "proj-b".to_string(),
            repo_id: Some("repo-1".to_string()),
            name: None,
            hash_algorithm: HashAlgorithm::Sha1 as i32,
        }))
        .await
        .unwrap();

    // Replica B must immediately reject reading proj-a's file via repo-1 (NOT_FOUND).
    let read_err = backend_b
        .read_file(Request::new(ReadFileRequest {
            project_id: "repo-1".to_string(),
            file_id: file_a,
            offset: 0,
            max_bytes: 0,
            path: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(read_err.code(), Code::NotFound);

    // Replica B must reject publishing a view referencing proj-a's commit into repo-1 (proj-b).
    let pub_err = op_store_b
        .publish_operation(Request::new(PublishOperationRequest {
            workspace: None,
            repo_id: "repo-1".to_string(),
            view: Some(View {
                head_ids: vec![commit_a],
                ..Default::default()
            }),
            operation: Some(Operation {
                view_id: Vec::new(),
                parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                ..Default::default()
            }),
            old_op_head_ids: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        }))
        .await
        .unwrap_err();
    assert_eq!(pub_err.code(), Code::FailedPrecondition);

    let _ = shutdown_tx.send(true);
}

#[tokio::test]
async fn test_observability_readyz_live_tcp_returns_503_on_backend_failure() {
    let metrics = ServerMetrics::new();
    let healthy = Arc::new(AtomicBool::new(true));
    let healthy_probe = Arc::clone(&healthy);
    let probe = ReadinessProbe::new(move || {
        let is_healthy = healthy_probe.load(Ordering::SeqCst);
        async move {
            if is_healthy {
                Ok(())
            } else {
                Err(
                    "postgres://admin:secret-pass@db.internal:5432/jj: connection refused"
                        .to_string(),
                )
            }
        }
    })
    .with_cache_ttl(Duration::ZERO);

    let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
    let (metrics_addr, metrics_task) = bind_and_serve_metrics_with_readiness(
        "127.0.0.1:0".parse().unwrap(),
        metrics,
        Some(probe),
        None,
        async move {
            let _ = shutdown_rx.wait_for(|&stopped| stopped).await;
        },
    )
    .await
    .unwrap();

    let (ok_status, ok_headers, ok_body) = http_get(metrics_addr, "/readyz").await;
    assert_eq!(ok_status, 200);
    assert_eq!(
        ok_headers.get("content-type").map(String::as_str),
        Some("text/plain; charset=utf-8")
    );
    assert_eq!(ok_body, "ok\n");

    healthy.store(false, Ordering::SeqCst);
    let (fail_status, fail_headers, fail_body) = http_get(metrics_addr, "/readyz").await;
    assert_eq!(fail_status, 503);
    assert_eq!(
        fail_headers.get("content-type").map(String::as_str),
        Some("text/plain; charset=utf-8")
    );
    assert_eq!(fail_body, "not ready\n");
    assert!(!fail_body.contains("secret-pass"));
    assert!(!fail_body.contains("postgres://"));

    // Liveness stays 200 ok\n while readiness fails.
    let (health_status, _, health_body) = http_get(metrics_addr, "/healthz").await;
    assert_eq!(health_status, 200);
    assert_eq!(health_body, "ok\n");

    healthy.store(true, Ordering::SeqCst);
    let (rec_status, _, rec_body) = http_get(metrics_addr, "/readyz").await;
    assert_eq!(rec_status, 200);
    assert_eq!(rec_body, "ok\n");

    let _ = shutdown_tx.send(true);
    metrics_task.await.unwrap();
}

/// A server started while its OIDC issuer is down serves, stays live and is not ready; it becomes
/// ready by itself once the issuer answers, with no token presented.
#[tokio::test]
async fn test_readyz_waits_for_the_oidc_issuers_keys_at_startup() {
    // A usable public key (RFC 7517, appendix A.1).
    let jwks = serde_json::json!({ "keys": [{
        "kty": "EC",
        "crv": "P-256",
        "x": "MKBCTNIcKUSDii11ySs3526iDZ8AiTo7Tu6KPAqv7D4",
        "y": "4Etl6SRW2YiLUrN5vfvVHuhp7x8PxltmWWlbbM4IFyM",
        "kid": "1"
    }]});
    let up = Arc::new(AtomicBool::new(false));
    let issuer_up = Arc::clone(&up);
    let app = axum::Router::new().route(
        "/jwks.json",
        axum::routing::get(move || {
            let answer = issuer_up.load(Ordering::SeqCst).then(|| jwks.clone());
            async move {
                answer
                    .map(axum::Json)
                    .ok_or(axum::http::StatusCode::SERVICE_UNAVAILABLE)
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let issuer = format!("http://{}", listener.local_addr().unwrap());
    let idp = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let server = testutils::spawn_server_with_args(&[
        &format!("--auth-oidc-issuer={issuer}"),
        "--auth-oidc-audience=jj-server",
        &format!("--auth-oidc-jwks-uri={issuer}/jwks.json"),
        "--metrics-listen=127.0.0.1:0",
    ])
    .await;
    let metrics = server.metrics_addr().expect("metrics listener");
    let (status, _, body) = http_get(metrics, "/readyz").await;
    assert_eq!((status, body.as_str()), (503, "not ready\n"));
    let (status, _, _) = http_get(metrics, "/healthz").await;
    assert_eq!(status, 200, "a key outage must not restart the server");

    up.store(true, Ordering::SeqCst);
    // The server retries every 10 s.
    let ready = tokio::time::timeout(Duration::from_secs(30), async {
        while http_get(metrics, "/readyz").await.0 != 200 {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    });
    ready.await.expect("ready once the issuer answers");
    idp.abort();
}
