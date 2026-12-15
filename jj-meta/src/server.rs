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

//! gRPC (`jjserver.v1.Provenance` + `grpc.health.v1.Health`) and HTTP probe
//! (`/healthz`, `/readyz`, `/graphz`) servers and runtime bootstrap for `jj-meta`.

use std::future::Future;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
use axum::{Json, Router};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder as AutoConnBuilder;
use hyper_util::service::TowerToHyperService;
use jjserver_proto::jjserver::v1::provenance_server::{Provenance, ProvenanceServer};
use jjserver_proto::jjserver::v1::{
    CreateAssociationRequest, CreateAssociationResponse, GetCommitProvenanceRequest,
    GetCommitProvenanceResponse, RecordEntityContextRequest, RecordEntityContextResponse,
};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tonic::service::Routes;
use tonic_health::server::HealthReporter;

use crate::auth::{
    self, ensure_rustls_crypto_provider, Authenticator, CallerIdentity, GrpcAuthLayer,
};
use crate::config::{normalize_listen_addr, CliConfig, DbDriver};
use crate::migrations;
use crate::payload;
use crate::store::postgres::{create_pg_pool, ping_pool};
use crate::store::spanner_graph::{SpannerGraphConfig, SpannerGraphStats, SpannerGraphStore};
use crate::store::{Store, StoreConfig};

const GRPC_MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;
const GRACEFUL_DRAIN_TIMEOUT: Duration = Duration::from_secs(10);
const READYZ_TIMEOUT: Duration = Duration::from_secs(2);
const GRAPHZ_TIMEOUT: Duration = Duration::from_secs(5);
const HTTP2_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);
const HTTP2_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(10);
const HTTP_PROBE_HEADER_READ_TIMEOUT: Duration = Duration::from_secs(5);

/// Tonic implementation of `jjserver.v1.Provenance` backed by [`Store`].
#[derive(Clone)]
pub struct ProvenanceService {
    store: Arc<Store>,
}

impl ProvenanceService {
    pub fn new(store: Arc<Store>) -> Self {
        Self { store }
    }
}

#[tonic::async_trait]
impl Provenance for ProvenanceService {
    async fn record_entity_context(
        &self,
        request: tonic::Request<RecordEntityContextRequest>,
    ) -> Result<tonic::Response<RecordEntityContextResponse>, tonic::Status> {
        let caller = request.extensions().get::<CallerIdentity>().cloned();
        let stored = self
            .store
            .record_entity_context(caller.as_ref(), request.into_inner())
            .await?;
        Ok(tonic::Response::new(RecordEntityContextResponse {
            context: Some(stored),
        }))
    }

    async fn create_association(
        &self,
        request: tonic::Request<CreateAssociationRequest>,
    ) -> Result<tonic::Response<CreateAssociationResponse>, tonic::Status> {
        let stored = self.store.create_association(request.into_inner()).await?;
        Ok(tonic::Response::new(CreateAssociationResponse {
            association: Some(stored),
        }))
    }

    async fn get_commit_provenance(
        &self,
        request: tonic::Request<GetCommitProvenanceRequest>,
    ) -> Result<tonic::Response<GetCommitProvenanceResponse>, tonic::Status> {
        let resp = self
            .store
            .get_commit_provenance(request.into_inner())
            .await?;
        Ok(tonic::Response::new(resp))
    }
}

/// Builds the gRPC `Router` exposing `jjserver.v1.Provenance` and `grpc.health.v1.Health`
/// (serving `""` and `"jjserver.v1.Provenance"`), optionally wrapped with [`GrpcAuthLayer`].
pub async fn build_grpc_router(
    store: Arc<Store>,
    authenticator: Option<Arc<Authenticator>>,
) -> (Router, HealthReporter) {
    let (mut health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter
        .set_service_status("", tonic_health::ServingStatus::Serving)
        .await;
    health_reporter
        .set_serving::<ProvenanceServer<ProvenanceService>>()
        .await;

    let provenance_service = ProvenanceServer::new(ProvenanceService::new(store))
        .max_decoding_message_size(GRPC_MAX_MESSAGE_BYTES)
        .max_encoding_message_size(GRPC_MAX_MESSAGE_BYTES);

    let router = Routes::new(health_service)
        .add_service(provenance_service)
        .into_axum_router();

    let router = match authenticator {
        Some(auth) => router.layer(GrpcAuthLayer::new(auth)),
        None => router,
    };
    (router, health_reporter)
}

/// Marks both root (`""`) and `"jjserver.v1.Provenance"` gRPC health statuses as `NotServing`.
pub async fn mark_not_serving(health_reporter: &mut HealthReporter) {
    health_reporter
        .set_service_status("", tonic_health::ServingStatus::NotServing)
        .await;
    health_reporter
        .set_not_serving::<ProvenanceServer<ProvenanceService>>()
        .await;
}

/// Builds the HTTP probe `Router` serving `/healthz`, `/readyz`, and (when backed by
/// Spanner Graph) `/graphz`.
pub fn build_http_router(store: Arc<Store>) -> Router {
    let mut router = Router::new()
        .route("/healthz", get(handle_healthz))
        .route("/readyz", get(handle_readyz));
    if store.spanner_graph().is_some() {
        router = router.route("/graphz", get(handle_graphz));
    }
    router.with_state(store)
}

async fn handle_healthz() -> (StatusCode, &'static str) {
    (StatusCode::OK, "ok\n")
}

async fn handle_readyz(State(store): State<Arc<Store>>) -> (StatusCode, String) {
    match tokio::time::timeout(READYZ_TIMEOUT, store.ping()).await {
        Ok(Ok(())) => (StatusCode::OK, "ready\n".to_string()),
        Ok(Err(err)) => (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("database not ready: {err}\n"),
        ),
        Err(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            "database not ready: readiness ping timed out\n".to_string(),
        ),
    }
}

async fn handle_graphz(
    State(store): State<Arc<Store>>,
) -> Result<Json<SpannerGraphStats>, (StatusCode, String)> {
    let Some(sg) = store.spanner_graph() else {
        return Err((
            StatusCode::NOT_FOUND,
            "spanner-graph driver not active\n".to_string(),
        ));
    };
    match tokio::time::timeout(GRAPHZ_TIMEOUT, sg.graph_stats()).await {
        Ok(Ok(stats)) => Ok(Json(stats)),
        Ok(Err(err)) => Err((
            StatusCode::SERVICE_UNAVAILABLE,
            format!("graph stats unavailable: {err}\n"),
        )),
        Err(_) => Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "graph stats unavailable: query timed out\n".to_string(),
        )),
    }
}

#[derive(Copy, Clone, Debug)]
pub struct ListenerOptions {
    pub name: &'static str,
    pub http1_header_read_timeout: Option<Duration>,
    pub http2_keepalive_interval: Option<Duration>,
    pub http2_keepalive_timeout: Duration,
}

impl ListenerOptions {
    pub fn grpc_h2c() -> Self {
        Self {
            name: "grpc-h2c",
            http1_header_read_timeout: None,
            http2_keepalive_interval: Some(HTTP2_KEEPALIVE_INTERVAL),
            http2_keepalive_timeout: HTTP2_KEEPALIVE_TIMEOUT,
        }
    }

    pub fn http_probe() -> Self {
        Self {
            name: "http-probe",
            http1_header_read_timeout: Some(HTTP_PROBE_HEADER_READ_TIMEOUT),
            http2_keepalive_interval: None,
            http2_keepalive_timeout: HTTP2_KEEPALIVE_TIMEOUT,
        }
    }
}

fn build_auto_conn_builder(opts: ListenerOptions) -> AutoConnBuilder<TokioExecutor> {
    let mut builder = AutoConnBuilder::new(TokioExecutor::new());
    if let Some(header_timeout) = opts.http1_header_read_timeout {
        builder
            .http1()
            .timer(TokioTimer::new())
            .header_read_timeout(header_timeout);
    }
    builder.http2().adaptive_window(true);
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

/// Serves an axum HTTP/1 + h2c `Router` on `listener` with `TCP_NODELAY`,
/// optional HTTP/2 keepalives, and bounded graceful drain on shutdown.
pub async fn serve_listener_with_graceful_shutdown(
    listener: TcpListener,
    app: Router,
    opts: ListenerOptions,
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

/// Runs the `jj-meta` lifecycle: database migration/readiness bootstrap, payload store
/// initialization, authenticator setup, dual gRPC (h2c) + HTTP probe serving, and graceful drain.
pub async fn run<F, S>(cfg: CliConfig, getenv: F, shutdown: S) -> Result<(), String>
where
    F: Fn(&str) -> Option<String>,
    S: Future<Output = ()>,
{
    ensure_rustls_crypto_provider();

    let mut pg_pool = None;
    let mut sg_bootstrap_channel = None;
    let mut sg_cfg = None;

    if cfg.db_driver == DbDriver::SpannerGraph {
        let scfg = SpannerGraphConfig {
            endpoint: cfg.spanner_endpoint.clone(),
            database: cfg.spanner_database.clone(),
            graph_name: cfg.spanner_graph_name.clone(),
            retention_days: cfg.retention_days,
            inline_threshold_bytes: cfg.inline_threshold_bytes,
        };
        let bootstrap_sg = SpannerGraphStore::connect(scfg.clone(), None)
            .map_err(|e| format!("init spanner-graph bootstrap store: {e}"))?;

        if cfg.migrate_only {
            bootstrap_sg
                .apply_ddl()
                .await
                .map_err(|e| format!("apply Spanner Graph DDL: {e}"))?;
            tracing::info!(
                database = %cfg.spanner_database,
                graph = %cfg.spanner_graph_name,
                "jj-meta Spanner Graph DDL applied cleanly"
            );
            return Ok(());
        }

        if cfg.auto_migrate {
            bootstrap_sg
                .apply_ddl()
                .await
                .map_err(|e| format!("auto-migrate Spanner Graph DDL: {e}"))?;
        }

        bootstrap_sg
            .ping()
            .await
            .map_err(|e| format!("ping Spanner Graph database: {e}"))?;
        sg_bootstrap_channel = Some(bootstrap_sg.channel());
        sg_cfg = Some(scfg);
    } else {
        let pool = create_pg_pool(&cfg.database_url, cfg.max_conns, &getenv)
            .map_err(|e| format!("connect database pool: {e}"))?;
        ping_pool(&pool).await?;

        if cfg.migrate_only {
            migrations::apply(&pool, &cfg.table_prefix)
                .await
                .map_err(|e| format!("apply migrations: {e}"))?;
            tracing::info!(
                schema = %migrations::SCHEMA_VERSION,
                prefix = %cfg.table_prefix,
                "jj-meta schema migration applied cleanly"
            );
            return Ok(());
        }

        if cfg.auto_migrate {
            migrations::apply(&pool, &cfg.table_prefix)
                .await
                .map_err(|e| format!("auto-migrate schema: {e}"))?;
        }
        pg_pool = Some(pool);
    }

    let payload_store = payload::new_store_from_lookup_env(|key| {
        match key {
            "MINIO_ENDPOINT" if !cfg.minio_endpoint.trim().is_empty() => {
                return Some(cfg.minio_endpoint.clone());
            }
            "MINIO_BUCKET" if !cfg.minio_bucket.trim().is_empty() => {
                return Some(cfg.minio_bucket.clone());
            }
            "MINIO_ACCESS_KEY" if !cfg.minio_access_key.trim().is_empty() => {
                return Some(cfg.minio_access_key.clone());
            }
            "MINIO_SECRET_KEY" if !cfg.minio_secret_key.trim().is_empty() => {
                return Some(cfg.minio_secret_key.clone());
            }
            _ => {}
        }
        getenv(key)
    })
    .map_err(|e| format!("configure payload store: {e}"))?;

    let authenticator = auth::build_authenticator(&cfg, &getenv)?;

    let store = if cfg.db_driver == DbDriver::SpannerGraph {
        let ch = sg_bootstrap_channel
            .take()
            .ok_or_else(|| "missing spanner-graph channel".to_string())?;
        let scfg = sg_cfg
            .take()
            .ok_or_else(|| "missing spanner-graph config".to_string())?;
        let sg_store = SpannerGraphStore::from_channel(ch, payload_store, scfg)
            .map_err(|e| format!("configure spanner-graph store: {e}"))?;
        Arc::new(Store::new_spanner_graph(Arc::new(sg_store)))
    } else {
        let st = Store::new_postgres(
            pg_pool,
            payload_store,
            StoreConfig {
                table_prefix: cfg.table_prefix.clone(),
                retention_days: cfg.retention_days,
                inline_threshold_bytes: cfg.inline_threshold_bytes,
            },
        )
        .map_err(|e| format!("configure postgres store: {e}"))?;
        Arc::new(st)
    };

    let (grpc_router, mut health_reporter) = build_grpc_router(store.clone(), authenticator).await;
    let http_router = build_http_router(store);

    let grpc_bind = normalize_listen_addr(&cfg.listen_addr)?;
    let http_bind = normalize_listen_addr(&cfg.http_listen_addr)?;

    let grpc_listener = TcpListener::bind(grpc_bind)
        .await
        .map_err(|e| format!("listen gRPC on {}: {e}", cfg.listen_addr))?;
    let http_listener = TcpListener::bind(http_bind)
        .await
        .map_err(|e| format!("listen HTTP on {}: {e}", cfg.http_listen_addr))?;

    let grpc_local = grpc_listener
        .local_addr()
        .map_err(|e| format!("gRPC local_addr: {e}"))?;
    let http_local = http_listener
        .local_addr()
        .map_err(|e| format!("HTTP local_addr: {e}"))?;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let grpc_shutdown = shutdown_rx.clone();
    let http_shutdown = shutdown_rx;

    let mut grpc_task = tokio::spawn(async move {
        serve_listener_with_graceful_shutdown(
            grpc_listener,
            grpc_router,
            ListenerOptions::grpc_h2c(),
            grpc_shutdown,
            GRACEFUL_DRAIN_TIMEOUT,
        )
        .await
    });
    let mut http_task = tokio::spawn(async move {
        serve_listener_with_graceful_shutdown(
            http_listener,
            http_router,
            ListenerOptions::http_probe(),
            http_shutdown,
            GRACEFUL_DRAIN_TIMEOUT,
        )
        .await
    });

    // Startup log preserves exact `orchestrator_mode=<mode>` and `db_driver=<driver>`
    // tokens parsed by live Helm deployment and modality-matrix verifiers.
    tracing::info!(
        grpc_addr = %grpc_local,
        http_addr = %http_local,
        db_driver = %cfg.db_driver,
        schema = %migrations::SCHEMA_VERSION,
        orchestrator_mode = %cfg.orchestrator_mode,
        max_conns = cfg.max_conns,
        retention_days = cfg.retention_days,
        "jj-meta serving"
    );

    let mut serve_err: Option<String> = None;
    let mut grpc_finished = false;
    let mut http_finished = false;

    tokio::select! {
        _ = shutdown => {}
        res = &mut grpc_task => {
            grpc_finished = true;
            match res {
                Ok(Ok(())) => {}
                Ok(Err(e)) => serve_err = Some(format!("gRPC h2c server: {e}")),
                Err(e) => serve_err = Some(format!("gRPC h2c task panicked: {e}")),
            }
        }
        res = &mut http_task => {
            http_finished = true;
            match res {
                Ok(Ok(())) => {}
                Ok(Err(e)) => serve_err = Some(format!("HTTP probe server: {e}")),
                Err(e) => serve_err = Some(format!("HTTP probe task panicked: {e}")),
            }
        }
    }

    mark_not_serving(&mut health_reporter).await;
    tokio::task::yield_now().await;
    let _ = shutdown_tx.send(true);

    let drain = async {
        if !grpc_finished {
            let _ = grpc_task.await;
        }
        if !http_finished {
            let _ = http_task.await;
        }
    };
    let _ = tokio::time::timeout(GRACEFUL_DRAIN_TIMEOUT, drain).await;

    if let Some(err) = serve_err {
        return Err(err);
    }
    Ok(())
}
