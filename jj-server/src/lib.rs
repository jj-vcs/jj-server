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

#![allow(clippy::result_large_err)]

pub mod reapi_proto {
    pub mod google {
        pub mod rpc {
            tonic::include_proto!("google.rpc");
        }
        pub mod bytestream {
            tonic::include_proto!("google.bytestream");
        }
    }
    pub mod build {
        pub mod bazel {
            pub mod remote {
                pub mod execution {
                    pub mod v2 {
                        tonic::include_proto!("build.bazel.remote.execution.v2");
                    }
                }
            }
        }
    }
}

#[allow(clippy::all, dead_code)]
pub mod spanner_proto {
    pub mod google {
        pub mod rpc {
            tonic::include_proto!("google.rpc");
        }
        pub mod longrunning {
            tonic::include_proto!("google.longrunning");
        }
        pub mod spanner {
            pub mod v1 {
                tonic::include_proto!("google.spanner.v1");
            }
            pub mod admin {
                pub mod database {
                    pub mod v1 {
                        tonic::include_proto!("google.spanner.admin.database.v1");
                    }
                }
            }
        }
    }
}

pub mod actions;
pub mod admin;
pub mod auth;
pub mod cas_mirror;
pub mod config;
pub mod error_util;
pub mod hash_utils;
pub mod jj_engine;
pub mod limits;
pub mod metrics;
pub mod store;
pub mod store_ext;
pub mod traits;
pub mod workspaces;

use std::collections::HashSet;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::{Extension, Query, State};
use axum::http::StatusCode;
use axum::routing::get;
use axum::{Json, Router};
use dashmap::DashMap;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder as AutoConnBuilder;
use hyper_util::service::TowerToHyperService;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};
use tonic_health::server::HealthReporter;

use crate::auth::acl::ProjectAccessPolicy;
use crate::auth::commit_token::CommitTokenAuthority;
use crate::auth::GrpcAuthAndMetricsLayer;
use crate::config::ServerConfig;
use crate::error_util::{StoreError, StoreResult};
use crate::jj_engine::RepoCache;
use crate::metrics::MetricsRegistry;
use crate::traits::{
    Authenticator, CallerIdentity, CasMirrorService, CommitReachableObjects, ProjectFormat, Stores,
};

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<ServerConfig>,
    pub stores: Stores,
    pub auth: Arc<dyn Authenticator>,
    pub access_policy: Arc<ProjectAccessPolicy>,
    pub commit_tokens: Arc<CommitTokenAuthority>,
    pub cas_mirror: Arc<dyn CasMirrorService>,
    pub metrics: Arc<MetricsRegistry>,
    pub repo_cache: Arc<RepoCache>,
    pub project_formats: Arc<DashMap<String, ProjectFormat>>,
    pub ws_applied_seqs: Arc<DashMap<String, i64>>,
    pub wc_meta_cache: Arc<DashMap<String, (String, ProjectFormat)>>,
    pub actor_projects: Arc<DashMap<String, HashSet<String>>>,
    #[allow(clippy::type_complexity)]
    pub commit_reachability_cache: Arc<DashMap<(String, Vec<u8>), Arc<CommitReachableObjects>>>,
}

impl AppState {
    pub async fn from_config(config: ServerConfig) -> StoreResult<Self> {
        let metrics = MetricsRegistry::new();
        let access_policy = Arc::new(ProjectAccessPolicy::from_config(&config)?);
        let commit_tokens = Arc::new(CommitTokenAuthority::from_config(&config)?);
        let auth = auth::build_authenticator_with_commit_tokens(&config, commit_tokens.clone())?;
        let cas_mirror = cas_mirror::build_cas_mirror(&config, metrics.clone())?;
        let stores = store::build_stores(&config, cas_mirror.clone(), metrics.clone()).await?;
        Ok(Self {
            config: Arc::new(config),
            stores,
            auth,
            access_policy,
            commit_tokens,
            cas_mirror,
            metrics,
            repo_cache: Arc::new(RepoCache::default()),
            project_formats: Arc::new(DashMap::new()),
            ws_applied_seqs: Arc::new(DashMap::new()),
            wc_meta_cache: Arc::new(DashMap::new()),
            actor_projects: Arc::new(DashMap::new()),
            commit_reachability_cache: Arc::new(DashMap::new()),
        })
    }
}

/// Per-listener HTTP/1 and HTTP/2 transport settings applied by
/// [`serve_listener_with_graceful_shutdown`].
#[derive(Clone, Copy, Debug)]
pub struct ListenerServeOptions {
    pub name: &'static str,
    pub http2_keepalive_interval: Option<Duration>,
    pub http2_keepalive_timeout: Duration,
    pub http1_header_read_timeout: Option<Duration>,
    pub http2_only: bool,
}

impl ListenerServeOptions {
    /// Transport defaults for the data gRPC h2c listener (`:50051`).
    pub fn data_defaults() -> Self {
        Self {
            name: "data",
            http2_keepalive_interval: Some(limits::HTTP2_KEEPALIVE_INTERVAL),
            http2_keepalive_timeout: limits::HTTP2_KEEPALIVE_TIMEOUT,
            http1_header_read_timeout: None,
            http2_only: false,
        }
    }

    /// Transport defaults for the admin HTTP + gRPC h2c listener (`:50052`).
    pub fn admin_defaults() -> Self {
        Self {
            name: "admin",
            http2_keepalive_interval: Some(limits::HTTP2_KEEPALIVE_INTERVAL),
            http2_keepalive_timeout: limits::HTTP2_KEEPALIVE_TIMEOUT,
            http1_header_read_timeout: Some(limits::ADMIN_HEADER_READ_TIMEOUT),
            http2_only: false,
        }
    }
}

fn build_auto_conn_builder(opts: ListenerServeOptions) -> AutoConnBuilder<TokioExecutor> {
    let mut builder = AutoConnBuilder::new(TokioExecutor::new());
    if opts.http2_only {
        builder = builder.http2_only();
    }
    if let Some(header_timeout) = opts.http1_header_read_timeout {
        builder
            .http1()
            .timer(TokioTimer::new())
            .header_read_timeout(header_timeout);
    }
    // Scale HTTP/2 receive windows to the link bandwidth-delay product so multi-MiB BatchWrite
    // streams over high-RTT links (for example WAN port-forwards) do not stall at 64 KiB.
    builder.http2().adaptive_window(true);
    // `hyper`'s HTTP/2 server runs keepalive pings with `keep_alive_while_idle = true` (permitting
    // pings without active streams) and does not reject client pings sent on idle connections.
    if let Some(interval) = opts.http2_keepalive_interval {
        builder
            .http2()
            .timer(TokioTimer::new())
            .keep_alive_interval(interval)
            .keep_alive_timeout(opts.http2_keepalive_timeout);
    }
    builder
}

fn is_transient_accept_error(err: &io::Error) -> bool {
    #[cfg(target_os = "linux")]
    if matches!(err.raw_os_error(), Some(23 | 24)) {
        // ENFILE (23) / EMFILE (24): back off briefly instead of terminating the listener.
        return true;
    }
    matches!(
        err.kind(),
        io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::Interrupted
            | io::ErrorKind::WouldBlock
    )
}

async fn wait_for_shutdown(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
}

async fn serve_single_connection(
    tcp: TcpStream,
    builder: AutoConnBuilder<TokioExecutor>,
    svc: TowerToHyperService<Router>,
    shutdown_rx: &mut watch::Receiver<bool>,
    listener_name: &'static str,
    initial_header_timeout: Option<Duration>,
) {
    // Bound 0-byte stalled connections prior to hyper-util's HTTP/1 vs HTTP/2 preface peek.
    if let Some(timeout) = initial_header_timeout {
        let mut first_byte = [0u8; 1];
        tokio::select! {
            biased;
            _ = wait_for_shutdown(shutdown_rx) => return,
            res = tokio::time::timeout(timeout, tcp.peek(&mut first_byte)) => {
                match res {
                    Ok(Ok(n)) if n > 0 => {}
                    Ok(Ok(_)) => return,
                    Ok(Err(err)) => {
                        tracing::debug!(
                            listener = listener_name,
                            error = %err,
                            "connection closed during initial header peek"
                        );
                        return;
                    }
                    Err(_) => {
                        tracing::debug!(
                            listener = listener_name,
                            timeout_ms = timeout.as_millis() as u64,
                            "closing idle connection that sent no header bytes"
                        );
                        return;
                    }
                }
            }
        }
    }

    let io = TokioIo::new(tcp);
    let conn = builder.serve_connection(io, svc);
    tokio::pin!(conn);

    tokio::select! {
        biased;
        _ = wait_for_shutdown(shutdown_rx) => {
            conn.as_mut().graceful_shutdown();
            if let Err(err) = conn.await {
                tracing::debug!(
                    listener = listener_name,
                    error = %err,
                    "connection closed during graceful drain"
                );
            }
        }
        res = conn.as_mut() => {
            if let Err(err) = res {
                tracing::debug!(
                    listener = listener_name,
                    error = %err,
                    "connection ended with error"
                );
            }
        }
    }
}

/// Serves an axum HTTP/1 + h2c `Router` on `listener` with configured HTTP/2 keepalives, optional
/// HTTP/1 header read timeout, `TCP_NODELAY`, and bounded graceful connection drain.
pub async fn serve_listener_with_graceful_shutdown(
    listener: TcpListener,
    app: Router,
    opts: ListenerServeOptions,
    mut shutdown_rx: watch::Receiver<bool>,
    drain_timeout: Duration,
) -> io::Result<()> {
    let builder = build_auto_conn_builder(opts);
    let mut conns: JoinSet<()> = JoinSet::new();

    loop {
        tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown_rx) => break,
            Some(_) = conns.join_next(), if !conns.is_empty() => {}
            accepted = listener.accept() => {
                match accepted {
                    Ok((tcp, _peer)) => {
                        let _ = tcp.set_nodelay(true);
                        let conn_builder = builder.clone();
                        let svc = TowerToHyperService::new(app.clone());
                        let mut conn_shutdown = shutdown_rx.clone();
                        let listener_name = opts.name;
                        let initial_header_timeout = opts.http1_header_read_timeout;
                        conns.spawn(async move {
                            serve_single_connection(
                                tcp,
                                conn_builder,
                                svc,
                                &mut conn_shutdown,
                                listener_name,
                                initial_header_timeout,
                            )
                            .await;
                        });
                    }
                    Err(err) if is_transient_accept_error(&err) => {
                        tracing::warn!(
                            listener = opts.name,
                            error = %err,
                            "transient TCP accept error; backing off"
                        );
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    Err(err) => {
                        drop(listener);
                        conns.abort_all();
                        while conns.join_next().await.is_some() {}
                        return Err(err);
                    }
                }
            }
        }
    }

    drop(listener);
    let drain_all = async { while conns.join_next().await.is_some() {} };
    if tokio::time::timeout(drain_timeout, drain_all)
        .await
        .is_err()
    {
        let remaining = conns.len();
        tracing::warn!(
            listener = opts.name,
            remaining_connections = remaining,
            timeout_secs = drain_timeout.as_secs(),
            "graceful drain deadline elapsed; aborting remaining connections"
        );
        conns.abort_all();
        while conns.join_next().await.is_some() {}
    }
    Ok(())
}

/// Flips the root and named data-plane gRPC services to `NotServing` during shutdown drain.
pub async fn mark_data_not_serving(health_reporter: &mut HealthReporter) {
    use jjserver_proto::commit_store::backend::backend_service_server::BackendServiceServer;
    use jjserver_proto::commit_store::op_store::op_store_service_server::OpStoreServiceServer;
    use jjserver_proto::jjserver::v1::store_ext_server::StoreExtServer;
    use jjserver_proto::jjserver::v1::workspaces_server::WorkspacesServer;

    health_reporter
        .set_service_status("", tonic_health::ServingStatus::NotServing)
        .await;
    health_reporter
        .set_not_serving::<BackendServiceServer<workspaces::CommitStoreBackendService>>()
        .await;
    health_reporter
        .set_not_serving::<OpStoreServiceServer<workspaces::CommitStoreOpStoreService>>()
        .await;
    health_reporter
        .set_not_serving::<StoreExtServer<store_ext::StoreExtService>>()
        .await;
    health_reporter
        .set_not_serving::<WorkspacesServer<workspaces::WorkspacesServiceImpl>>()
        .await;
}

pub async fn build_data_app(state: AppState) -> Router {
    build_data_app_with_health(state).await.0
}

/// Builds the data-plane gRPC `Router` and retains the existing `tonic_health` `HealthReporter`.
///
/// `workspaces::build_data_router` already mounts `grpc.health.v1` (do not mount a duplicate
/// service). Once `workspaces::build_data_router` returns `(Router, HealthReporter)`, unpack
/// `(router, reporter)` here and return `(router.layer(layer), Some(reporter))`.
pub async fn build_data_app_with_health(state: AppState) -> (Router, Option<HealthReporter>) {
    let layer = GrpcAuthAndMetricsLayer::new(state.auth.clone(), state.metrics.clone(), false);
    let (router, health_reporter) = workspaces::build_data_router(state).await;
    (router.layer(layer), Some(health_reporter))
}

pub async fn build_admin_app(state: AppState) -> Router {
    build_admin_app_with_health(state).await.0
}

fn store_backend_label(kind: config::StoreBackendKind) -> &'static str {
    match kind {
        config::StoreBackendKind::Memory => "memory",
        config::StoreBackendKind::Postgres => "postgres",
        config::StoreBackendKind::Sqlite => "sqlite",
        config::StoreBackendKind::SpannerPostgres => "spanner-postgres",
        config::StoreBackendKind::SpannerGraph => "spanner-graph",
    }
}

#[derive(Debug, serde::Deserialize)]
struct GraphAncestorsQuery {
    project_id: String,
    commit_id: String,
    #[serde(default = "default_ancestors_max_depth")]
    max_depth: u32,
}

fn default_ancestors_max_depth() -> u32 {
    64
}

#[derive(Debug, serde::Deserialize)]
struct GraphTreeObjectsQuery {
    project_id: String,
    tree_id: String,
    #[serde(default = "default_tree_objects_max_depth")]
    max_depth: u32,
}

fn default_tree_objects_max_depth() -> u32 {
    16
}

#[derive(Debug, serde::Deserialize)]
struct GraphCommitParentsQuery {
    project_id: String,
    commit_id: String,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct GraphQueryResponse {
    pub backend: String,
    pub query: String,
    pub query_ms: f64,
    pub row_count: usize,
    pub ids: Vec<String>,
}

fn validate_graph_project_id(raw: &str) -> Result<&str, (StatusCode, String)> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "project_id must not be empty".to_string(),
        ));
    }
    limits::validate_identifier_len("project_id", trimmed)
        .map_err(|s| (StatusCode::BAD_REQUEST, s.message().to_string()))?;
    if trimmed.contains('/') || trimmed.chars().any(char::is_control) {
        return Err((
            StatusCode::BAD_REQUEST,
            "project_id must not contain '/' or control characters".to_string(),
        ));
    }
    Ok(trimmed)
}

fn decode_graph_hex_oid(raw: &str, field: &str) -> Result<Vec<u8>, (StatusCode, String)> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("{field} must not be empty"),
        ));
    }
    let bytes = hex::decode(trimmed).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            format!("{field} must be valid hex: {e}"),
        )
    })?;
    if bytes.len() != 20 && bytes.len() != 32 {
        return Err((
            StatusCode::BAD_REQUEST,
            format!(
                "{field} decoded byte length {} must be 20 (SHA-1) or 32 (SHA-256)",
                bytes.len()
            ),
        ));
    }
    Ok(bytes)
}

fn authorize_graph_query(
    state: &AppState,
    caller: &CallerIdentity,
    project_id: &str,
    endpoint: &str,
) -> Result<(), (StatusCode, String)> {
    match caller {
        CallerIdentity::Actor { sub, .. } => Err((
            StatusCode::FORBIDDEN,
            format!("actor {sub:?} is not allowed on admin graph endpoint {endpoint}"),
        )),
        CallerIdentity::CommitScoped { sub, .. } => Err((
            StatusCode::FORBIDDEN,
            format!(
                "commit-scoped credential {sub:?} is not allowed on admin graph endpoint {endpoint}"
            ),
        )),
        CallerIdentity::Anonymous => {
            if state.config.auth_mode == config::AuthMode::Strict {
                Err((
                    StatusCode::UNAUTHORIZED,
                    format!("missing authenticated caller for admin graph endpoint {endpoint}"),
                ))
            } else {
                Ok(())
            }
        }
        CallerIdentity::ServiceAccount { sub, .. } => state
            .access_policy
            .check_service_account(project_id, sub)
            .map_err(|s| (StatusCode::FORBIDDEN, s.message().to_string())),
    }
}

fn map_graph_store_err(err: StoreError) -> (StatusCode, String) {
    let status = tonic::Status::from(err);
    let code = match status.code() {
        tonic::Code::InvalidArgument => StatusCode::BAD_REQUEST,
        tonic::Code::Unauthenticated => StatusCode::UNAUTHORIZED,
        tonic::Code::PermissionDenied => StatusCode::FORBIDDEN,
        tonic::Code::NotFound => StatusCode::NOT_FOUND,
        tonic::Code::DeadlineExceeded => StatusCode::GATEWAY_TIMEOUT,
        tonic::Code::ResourceExhausted => StatusCode::TOO_MANY_REQUESTS,
        _ => StatusCode::SERVICE_UNAVAILABLE,
    };
    (code, status.message().to_string())
}

fn format_sorted_hex_ids(raw_ids: Vec<Vec<u8>>) -> Vec<String> {
    let mut ids: Vec<String> = raw_ids.into_iter().map(hex::encode).collect();
    ids.sort();
    ids.dedup();
    ids
}

async fn handle_graph_ancestors(
    State(state): State<AppState>,
    caller: Option<Extension<CallerIdentity>>,
    Query(query): Query<GraphAncestorsQuery>,
) -> Result<Json<GraphQueryResponse>, (StatusCode, String)> {
    let caller = caller
        .map(|Extension(c)| c)
        .unwrap_or(CallerIdentity::Anonymous);
    let project_id = validate_graph_project_id(&query.project_id)?;
    authorize_graph_query(&state, &caller, project_id, "/graph/ancestors")?;
    if !(1..=64).contains(&query.max_depth) {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("max_depth {} must be in 1..=64", query.max_depth),
        ));
    }
    let commit_id = decode_graph_hex_oid(&query.commit_id, "commit_id")?;
    let start = Instant::now();
    let raw_ids = state
        .stores
        .objects
        .graph_commit_ancestors(project_id, &commit_id, query.max_depth)
        .await
        .map_err(map_graph_store_err)?;
    let query_ms = start.elapsed().as_secs_f64() * 1000.0;
    let ids = format_sorted_hex_ids(raw_ids);
    Ok(Json(GraphQueryResponse {
        backend: store_backend_label(state.config.store_backend).to_string(),
        query: "ancestors".to_string(),
        query_ms,
        row_count: ids.len(),
        ids,
    }))
}

async fn handle_graph_tree_objects(
    State(state): State<AppState>,
    caller: Option<Extension<CallerIdentity>>,
    Query(query): Query<GraphTreeObjectsQuery>,
) -> Result<Json<GraphQueryResponse>, (StatusCode, String)> {
    let caller = caller
        .map(|Extension(c)| c)
        .unwrap_or(CallerIdentity::Anonymous);
    let project_id = validate_graph_project_id(&query.project_id)?;
    authorize_graph_query(&state, &caller, project_id, "/graph/tree-objects")?;
    if !(1..=16).contains(&query.max_depth) {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("max_depth {} must be in 1..=16", query.max_depth),
        ));
    }
    let tree_id = decode_graph_hex_oid(&query.tree_id, "tree_id")?;
    let start = Instant::now();
    let raw_ids = state
        .stores
        .objects
        .graph_tree_objects(project_id, &tree_id, query.max_depth)
        .await
        .map_err(map_graph_store_err)?;
    let query_ms = start.elapsed().as_secs_f64() * 1000.0;
    let ids = format_sorted_hex_ids(raw_ids);
    Ok(Json(GraphQueryResponse {
        backend: store_backend_label(state.config.store_backend).to_string(),
        query: "tree_objects".to_string(),
        query_ms,
        row_count: ids.len(),
        ids,
    }))
}

async fn handle_graph_commit_parents(
    State(state): State<AppState>,
    caller: Option<Extension<CallerIdentity>>,
    Query(query): Query<GraphCommitParentsQuery>,
) -> Result<Json<GraphQueryResponse>, (StatusCode, String)> {
    let caller = caller
        .map(|Extension(c)| c)
        .unwrap_or(CallerIdentity::Anonymous);
    let project_id = validate_graph_project_id(&query.project_id)?;
    authorize_graph_query(&state, &caller, project_id, "/graph/commit-parents")?;
    let commit_id = decode_graph_hex_oid(&query.commit_id, "commit_id")?;
    let start = Instant::now();
    let raw_ids = state
        .stores
        .objects
        .graph_commit_parents(project_id, &commit_id)
        .await
        .map_err(map_graph_store_err)?;
    let query_ms = start.elapsed().as_secs_f64() * 1000.0;
    let ids = format_sorted_hex_ids(raw_ids);
    Ok(Json(GraphQueryResponse {
        backend: store_backend_label(state.config.store_backend).to_string(),
        query: "commit_parents".to_string(),
        query_ms,
        row_count: ids.len(),
        ids,
    }))
}

async fn handle_graphz(
    State(state): State<AppState>,
) -> Result<Json<store::spanner_graph::GraphStatsSnapshot>, (StatusCode, String)> {
    let start = Instant::now();
    let res = match store::spanner_graph::lookup_graph_store(&state.stores.objects) {
        Some(sg) => sg.graph_stats().await.map(Json).map_err(|e| {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                format!("graphz query failed: {e}"),
            )
        }),
        None => {
            let backend = store_backend_label(state.config.store_backend);
            Ok(Json(store::spanner_graph::GraphStatsSnapshot::disabled(
                backend,
                &state.metrics,
            )))
        }
    };
    state
        .metrics
        .record_rpc_duration("/graphz", start.elapsed());
    res
}

/// Builds the admin-plane HTTP + gRPC `Router` together with its retained `tonic_health`
/// `HealthReporter` (reusing the single `grpc.health.v1` service mounted in
/// `admin::build_admin_router`), the live `:50052/graphz` ISO GQL stats endpoint, and the
/// authenticated `/graph/{ancestors,tree-objects,commit-parents}` query endpoints.
pub async fn build_admin_app_with_health(state: AppState) -> (Router, HealthReporter) {
    let layer = GrpcAuthAndMetricsLayer::new(state.auth.clone(), state.metrics.clone(), true);
    let (router, health_reporter) = admin::build_admin_router(state.clone()).await;
    let graph_query_router = Router::new()
        .route("/graph/ancestors", get(handle_graph_ancestors))
        .route("/graph/tree-objects", get(handle_graph_tree_objects))
        .route("/graph/commit-parents", get(handle_graph_commit_parents))
        .with_state(state.clone());
    let graphz_router = Router::new()
        .route("/graphz", get(handle_graphz))
        .with_state(state);
    (
        graphz_router.merge(router.merge(graph_query_router).layer(layer)),
        health_reporter,
    )
}

/// Ephemeral dual-listener test harness (`:50051` data gRPC + `:50052` Admin gRPC & HTTP `/statz`).
pub struct TestServerHarness {
    pub state: AppState,
    pub data_addr: SocketAddr,
    pub admin_addr: SocketAddr,
    data_health: Option<HealthReporter>,
    admin_health: HealthReporter,
    shutdown_tx: watch::Sender<bool>,
    data_task: JoinHandle<()>,
    admin_task: JoinHandle<()>,
}

impl TestServerHarness {
    pub async fn spawn(mut config: ServerConfig) -> StoreResult<Self> {
        config.host = "127.0.0.1".to_string();
        config.grpc_port = 0;
        config.admin_port = 0;
        let state = AppState::from_config(config).await?;
        Self::spawn_with_state(state).await
    }

    pub async fn spawn_with_state(state: AppState) -> StoreResult<Self> {
        let data_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|e| StoreError::Internal(format!("bind data port: {e}")))?;
        let admin_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|e| StoreError::Internal(format!("bind admin port: {e}")))?;
        let data_addr = data_listener
            .local_addr()
            .map_err(|e| StoreError::Internal(format!("data local_addr: {e}")))?;
        let admin_addr = admin_listener
            .local_addr()
            .map_err(|e| StoreError::Internal(format!("admin local_addr: {e}")))?;

        let (data_app, data_health) = build_data_app_with_health(state.clone()).await;
        let (admin_app, admin_health) = build_admin_app_with_health(state.clone()).await;
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let data_shutdown = shutdown_rx.clone();
        let data_task = tokio::spawn(async move {
            let _ = serve_listener_with_graceful_shutdown(
                data_listener,
                data_app,
                ListenerServeOptions::data_defaults(),
                data_shutdown,
                limits::GRACEFUL_DRAIN_TIMEOUT,
            )
            .await;
        });
        let admin_task = tokio::spawn(async move {
            let _ = serve_listener_with_graceful_shutdown(
                admin_listener,
                admin_app,
                ListenerServeOptions::admin_defaults(),
                shutdown_rx,
                limits::GRACEFUL_DRAIN_TIMEOUT,
            )
            .await;
        });

        Ok(Self {
            state,
            data_addr,
            admin_addr,
            data_health,
            admin_health,
            shutdown_tx,
            data_task,
            admin_task,
        })
    }

    pub fn admin_health_reporter(&self) -> HealthReporter {
        self.admin_health.clone()
    }

    pub fn data_health_reporter(&self) -> Option<HealthReporter> {
        self.data_health.clone()
    }

    pub async fn shutdown(mut self, timeout: Duration) {
        if let Some(ref mut reporter) = self.data_health {
            mark_data_not_serving(reporter).await;
        }
        admin::mark_admin_not_serving(&mut self.admin_health).await;
        tokio::task::yield_now().await;
        let _ = self.shutdown_tx.send(true);
        let _ = tokio::time::timeout(timeout, async {
            let _ = tokio::join!(&mut self.data_task, &mut self.admin_task);
        })
        .await;
    }

    pub fn data_endpoint(&self) -> String {
        format!("http://{}", self.data_addr)
    }

    pub fn admin_endpoint(&self) -> String {
        format!("http://{}", self.admin_addr)
    }
}

impl Drop for TestServerHarness {
    fn drop(&mut self) {
        self.data_task.abort();
        self.admin_task.abort();
    }
}

#[cfg(test)]
mod wp2_1_tests {
    use super::*;
    use jjserver_proto::commit_store::backend::backend_service_client::BackendServiceClient;
    use jjserver_proto::commit_store::backend::{RegisterRepositoryRequest, WriteFileRequest};
    use jjserver_proto::jjserver::v1::admin_client::AdminClient;
    use jjserver_proto::jjserver::v1::{ObjectFormat, RegisterProjectRequest};

    #[tokio::test]
    async fn wp2_1_dual_port_harness_and_jj_lib_linkage_smoke() {
        let tmp_idx = tempfile::Builder::new()
            .prefix("jj-srv-wp21-")
            .tempdir()
            .expect("create tempdir");
        let cfg = ServerConfig {
            index_cache_dir: Some(tmp_idx.path().to_path_buf()),
            ..ServerConfig::default()
        };
        let harness = TestServerHarness::spawn(cfg).await.expect("spawn harness");

        // 1. Admin gRPC on admin port
        let mut admin = AdminClient::connect(harness.admin_endpoint())
            .await
            .expect("connect admin");
        let reg = admin
            .register_project(RegisterProjectRequest {
                project_id: "demo-workload".to_string(),
                object_format: ObjectFormat::Sha1 as i32,
            })
            .await
            .expect("register_project")
            .into_inner();
        assert!(reg.created);

        // 2. HTTP /statz and /graphz on the SAME admin port
        let statz: serde_json::Value = reqwest::get(format!("{}/statz", harness.admin_endpoint()))
            .await
            .expect("GET /statz")
            .json()
            .await
            .expect("json /statz");
        assert_eq!(statz["total_commits"], 0);

        let graphz: serde_json::Value =
            reqwest::get(format!("{}/graphz", harness.admin_endpoint()))
                .await
                .expect("GET /graphz")
                .json()
                .await
                .expect("json /graphz");
        assert_eq!(graphz["enabled"], false);
        assert_eq!(graphz["backend"], "memory");

        // 3. Upstream BackendService on data port
        let mut backend = BackendServiceClient::connect(harness.data_endpoint())
            .await
            .expect("connect data");
        let repo_resp = backend
            .register_repository(RegisterRepositoryRequest {
                name: Some("demo-repo-1".to_string()),
            })
            .await
            .expect("register_repository")
            .into_inner();
        let wf = backend
            .write_file(WriteFileRequest {
                repo_id: repo_resp.repo_id.clone(),
                content: b"hello world\n".to_vec(),
            })
            .await
            .expect("write_file")
            .into_inner();
        assert_eq!(
            hex::encode(&wf.file_id),
            "3b18e512dba79e4c8300dd08aeb37f8e728b8dad"
        );

        // 4. Verify in-process jj-lib load_and_reconcile_repo_at_head works directly against Stores
        let settings =
            jj_engine::build_server_user_settings("Test Agent", "agent@jjserver.local").unwrap();
        let repo = jj_engine::load_and_reconcile_repo_at_head(
            &harness.state.stores,
            "default",
            &repo_resp.repo_id,
            traits::ProjectFormat::Sha1,
            jj_engine::CommitWriteAttribution {
                author_repo_id: repo_resp.repo_id.clone(),
                actor_sub: Some("actor/ns/a1".to_string()),
                actor_uid: Some("uid-1".to_string()),
            },
            &settings,
            tmp_idx.path(),
        )
        .await
        .expect("load_and_reconcile_repo_at_head");
        assert_eq!(repo.view().heads().len(), 1);
    }

    #[tokio::test]
    async fn graph_query_endpoints_and_jj_client_read_accounting() {
        use jjserver_proto::commit_store::backend::{
            self, tree_value, Commit, ReadFileRequest, ReadTreeRequest, Signature, Timestamp,
            TreeEntry, TreeValue, WriteCommitRequest, WriteTreeRequest,
        };

        let tmp_idx = tempfile::Builder::new()
            .prefix("jj-srv-graph-")
            .tempdir()
            .expect("create tempdir");
        let cfg = ServerConfig {
            index_cache_dir: Some(tmp_idx.path().to_path_buf()),
            ..ServerConfig::default()
        };
        let harness = TestServerHarness::spawn(cfg).await.expect("spawn harness");
        let mut backend = BackendServiceClient::connect(harness.data_endpoint())
            .await
            .expect("connect data");
        let repo_resp = backend
            .register_repository(RegisterRepositoryRequest {
                name: Some("graph-repo".to_string()),
            })
            .await
            .expect("register_repository")
            .into_inner();

        let blob_a = backend
            .write_file(WriteFileRequest {
                repo_id: repo_resp.repo_id.clone(),
                content: b"alpha payload\n".to_vec(),
            })
            .await
            .unwrap()
            .into_inner()
            .file_id;
        let blob_b = backend
            .write_file(WriteFileRequest {
                repo_id: repo_resp.repo_id.clone(),
                content: b"beta payload\n".to_vec(),
            })
            .await
            .unwrap()
            .into_inner()
            .file_id;

        let sub_tree = backend
            .write_tree(WriteTreeRequest {
                repo_id: repo_resp.repo_id.clone(),
                path: String::new(),
                entries: vec![TreeEntry {
                    name: "b.txt".to_string(),
                    value: Some(TreeValue {
                        value: Some(tree_value::Value::File(backend::File {
                            id: blob_b.clone(),
                            executable: false,
                            copy_id: Vec::new(),
                        })),
                    }),
                }],
            })
            .await
            .unwrap()
            .into_inner()
            .tree_id;

        let root_tree = backend
            .write_tree(WriteTreeRequest {
                repo_id: repo_resp.repo_id.clone(),
                path: String::new(),
                entries: vec![
                    TreeEntry {
                        name: "a.txt".to_string(),
                        value: Some(TreeValue {
                            value: Some(tree_value::Value::File(backend::File {
                                id: blob_a.clone(),
                                executable: false,
                                copy_id: Vec::new(),
                            })),
                        }),
                    },
                    TreeEntry {
                        name: "sub".to_string(),
                        value: Some(TreeValue {
                            value: Some(tree_value::Value::TreeId(sub_tree.clone())),
                        }),
                    },
                ],
            })
            .await
            .unwrap()
            .into_inner()
            .tree_id;

        let sig = || {
            Some(Signature {
                name: "Tester".to_string(),
                email: "tester@jjserver.local".to_string(),
                timestamp: Some(Timestamp {
                    millis_since_epoch: 1_700_000_000_000,
                    tz_offset: 0,
                }),
            })
        };
        let c1 = backend
            .write_commit(WriteCommitRequest {
                repo_id: repo_resp.repo_id.clone(),
                commit: Some(Commit {
                    change_id: vec![0x01; 16],
                    parent_commit_ids: vec![vec![0u8; 20]],
                    root_tree_id: vec![root_tree.clone()],
                    description: "c1".to_string(),
                    author: sig(),
                    committer: sig(),
                    ..Default::default()
                }),
            })
            .await
            .unwrap()
            .into_inner()
            .commit_id;
        let c2 = backend
            .write_commit(WriteCommitRequest {
                repo_id: repo_resp.repo_id.clone(),
                commit: Some(Commit {
                    change_id: vec![0x02; 16],
                    parent_commit_ids: vec![c1.clone()],
                    root_tree_id: vec![root_tree.clone()],
                    description: "c2".to_string(),
                    author: sig(),
                    committer: sig(),
                    ..Default::default()
                }),
            })
            .await
            .unwrap()
            .into_inner()
            .commit_id;
        let c3 = backend
            .write_commit(WriteCommitRequest {
                repo_id: repo_resp.repo_id.clone(),
                commit: Some(Commit {
                    change_id: vec![0x03; 16],
                    parent_commit_ids: vec![c2.clone()],
                    root_tree_id: vec![root_tree.clone()],
                    description: "c3".to_string(),
                    author: sig(),
                    committer: sig(),
                    ..Default::default()
                }),
            })
            .await
            .unwrap()
            .into_inner()
            .commit_id;

        // `jj` client ReadFile and ReadTree update /statz blob/tree read counters.
        let _ = backend
            .read_tree(ReadTreeRequest {
                repo_id: repo_resp.repo_id.clone(),
                path: String::new(),
                tree_id: root_tree.clone(),
            })
            .await
            .unwrap();
        let mut rf_stream = backend
            .read_file(ReadFileRequest {
                repo_id: repo_resp.repo_id.clone(),
                file_id: blob_a.clone(),
            })
            .await
            .unwrap()
            .into_inner();
        while rf_stream.message().await.unwrap().is_some() {}
        let statz: serde_json::Value = reqwest::get(format!("{}/statz", harness.admin_endpoint()))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(statz["tree_reads_total"], 1);
        assert_eq!(statz["blob_reads_total"], 1);
        assert_eq!(
            statz["blob_bytes_served_total"],
            b"alpha payload\n".len() as u64
        );

        // Verify symmetric HTTP graph endpoints return sorted deterministic hex IDs.
        let anc: GraphQueryResponse = reqwest::get(format!(
            "{}/graph/ancestors?project_id=default&commit_id={}&max_depth=64",
            harness.admin_endpoint(),
            hex::encode(&c3)
        ))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        assert_eq!(anc.backend, "memory");
        assert_eq!(anc.query, "ancestors");
        let mut expected_anc = vec![hex::encode(&c1), hex::encode(&c2)];
        expected_anc.sort();
        assert_eq!(anc.row_count, 2);
        assert_eq!(anc.ids, expected_anc);

        let parents: GraphQueryResponse = reqwest::get(format!(
            "{}/graph/commit-parents?project_id=default&commit_id={}",
            harness.admin_endpoint(),
            hex::encode(&c3)
        ))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        assert_eq!(parents.query, "commit_parents");
        assert_eq!(parents.ids, vec![hex::encode(&c2)]);

        let objs: GraphQueryResponse = reqwest::get(format!(
            "{}/graph/tree-objects?project_id=default&tree_id={}&max_depth=16",
            harness.admin_endpoint(),
            hex::encode(&root_tree)
        ))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        assert_eq!(objs.query, "tree_objects");
        let mut expected_objs = vec![
            hex::encode(&blob_a),
            hex::encode(&blob_b),
            hex::encode(&sub_tree),
        ];
        expected_objs.sort();
        assert_eq!(objs.row_count, 3);
        assert_eq!(objs.ids, expected_objs);

        // Depth bounds and bad hex return 400 Bad Request.
        let bad_depth = reqwest::get(format!(
            "{}/graph/ancestors?project_id=default&commit_id={}&max_depth=65",
            harness.admin_endpoint(),
            hex::encode(&c3)
        ))
        .await
        .unwrap();
        assert_eq!(bad_depth.status(), StatusCode::BAD_REQUEST);
        let bad_tree_depth = reqwest::get(format!(
            "{}/graph/tree-objects?project_id=default&tree_id={}&max_depth=17",
            harness.admin_endpoint(),
            hex::encode(&root_tree)
        ))
        .await
        .unwrap();
        assert_eq!(bad_tree_depth.status(), StatusCode::BAD_REQUEST);
        let bad_hex = reqwest::get(format!(
            "{}/graph/commit-parents?project_id=default&commit_id=zzzz",
            harness.admin_endpoint()
        ))
        .await
        .unwrap();
        assert_eq!(bad_hex.status(), StatusCode::BAD_REQUEST);

        // Strict auth rejects unauthenticated requests to /graph/* with 401 Unauthorized.
        let strict_cfg = ServerConfig {
            auth_mode: config::AuthMode::Strict,
            orchestrator_mode: Some(auth::OrchestratorMode::K8s),
            index_cache_dir: Some(tmp_idx.path().join("strict")),
            ..ServerConfig::default()
        };
        let strict_harness = TestServerHarness::spawn(strict_cfg)
            .await
            .expect("spawn strict");
        for path in [
            format!(
                "/graph/ancestors?project_id=default&commit_id={}",
                hex::encode(&c3)
            ),
            format!(
                "/graph/tree-objects?project_id=default&tree_id={}",
                hex::encode(&root_tree)
            ),
            format!(
                "/graph/commit-parents?project_id=default&commit_id={}",
                hex::encode(&c3)
            ),
        ] {
            let resp = reqwest::get(format!("{}{path}", strict_harness.admin_endpoint()))
                .await
                .unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::UNAUTHORIZED,
                "strict auth must reject {path}"
            );
        }
    }
}
