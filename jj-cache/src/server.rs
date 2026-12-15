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

use std::fs;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::routing::get;
use axum::{Json, Router};
use bytes::Bytes;
use jjserver_proto::jjserver::v1::workspaces_client::WorkspacesClient;
use jjserver_proto::jjserver::v1::workspaces_server::{Workspaces, WorkspacesServer};
use jjserver_proto::jjserver::v1::{
    CheckoutRequest, CheckoutResponse, CloseWorkspaceRequest, CloseWorkspaceResponse,
    OpenWorkspaceRequest, OpenWorkspaceResponse, QueryRequest, QueryResponse, ReadBlobRequest,
    ReadBlobResponse, ReadTreeRequest, ReadTreeResponse, RunActionsRequest, RunActionsResponse,
    WriteChangesRequest, WriteChangesResponse,
};
use futures::StreamExt as _;
use prost::Message as _;
use tokio::net::{TcpListener, UnixListener};
use tokio::sync::broadcast;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream, UnixListenerStream};
use tonic::transport::{Channel, Endpoint, Server};
use tracing::{info, warn};

use crate::auth::{attach_authorization_header, extract_authorization_header, AccessVerifier};
use crate::cache::{CacheKey, CacheTier, TwoTierCache};
use crate::config::CacheConfig;
use crate::metrics::{CacheMetrics, CacheStatsSnapshot};
use crate::singleflight::SingleFlight;

const READ_BLOB_CHUNK_BYTES: usize = 64 * 1024;
const MAX_GRPC_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone)]
pub struct CacheProxyService {
    upstream: WorkspacesClient<Channel>,
    cache: Arc<TwoTierCache>,
    access: Arc<AccessVerifier>,
    blob_flights: Arc<SingleFlight<CacheKey, Bytes>>,
    tree_flights: Arc<SingleFlight<CacheKey, ReadTreeResponse>>,
    metrics: Arc<CacheMetrics>,
}

impl CacheProxyService {
    pub fn new(
        upstream: WorkspacesClient<Channel>,
        cache: Arc<TwoTierCache>,
        auth_cache_ttl: Duration,
    ) -> Self {
        let metrics = Arc::new(CacheMetrics::default());
        let access = Arc::new(AccessVerifier::new(auth_cache_ttl, metrics.clone()));
        Self {
            upstream,
            cache,
            access,
            blob_flights: Arc::new(SingleFlight::new()),
            tree_flights: Arc::new(SingleFlight::new()),
            metrics,
        }
    }

    pub fn stats_snapshot(&self) -> CacheStatsSnapshot {
        self.metrics.snapshot(
            self.cache.mem_used_bytes(),
            self.cache.mem_evictions(),
            self.cache.disk_used_bytes(),
            self.cache.disk_evictions(),
        )
    }

    pub fn cache(&self) -> &Arc<TwoTierCache> {
        &self.cache
    }

    fn record_hit(&self, tier: CacheTier) {
        match tier {
            CacheTier::Memory => {
                self.metrics.mem_hits.fetch_add(1, Ordering::Relaxed);
            }
            CacheTier::Disk => {
                self.metrics.disk_hits.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

fn validate_project_id(raw: &str) -> Result<String, tonic::Status> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(tonic::Status::invalid_argument("project_id must not be empty"));
    }
    if trimmed.contains('/') || trimmed.chars().any(char::is_control) {
        return Err(tonic::Status::invalid_argument(
            "project_id must not contain '/' or control characters",
        ));
    }
    Ok(trimmed.to_string())
}

fn canonicalize_hex_id(raw: &str, field: &str) -> Result<String, tonic::Status> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(tonic::Status::invalid_argument(format!("{field} must not be empty")));
    }
    let lower = trimmed.to_ascii_lowercase();
    if !(lower.len() == 40 || lower.len() == 64)
        || !lower.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(tonic::Status::invalid_argument(format!("invalid {field} hex {raw:?}")));
    }
    Ok(lower)
}

fn stream_blob_slice(
    content: Bytes,
    offset: u64,
    length: u64,
) -> ReceiverStream<Result<ReadBlobResponse, tonic::Status>> {
    let total_size = content.len() as u64;
    let start = offset.min(total_size) as usize;
    let end = if length == 0 {
        content.len()
    } else {
        offset.saturating_add(length).min(total_size) as usize
    };
    let slice = content.slice(start..end);

    let (tx, rx) = tokio::sync::mpsc::channel(4);
    tokio::spawn(async move {
        if slice.is_empty() {
            let _ =
                tx.send(Ok(ReadBlobResponse { chunk: Vec::new(), total_size, eof: true })).await;
            return;
        }
        let total_chunks = slice.len().div_ceil(READ_BLOB_CHUNK_BYTES);
        for (idx, chunk) in slice.chunks(READ_BLOB_CHUNK_BYTES).enumerate() {
            let eof = idx + 1 == total_chunks;
            if tx
                .send(Ok(ReadBlobResponse { chunk: chunk.to_vec(), total_size, eof }))
                .await
                .is_err()
            {
                break;
            }
        }
    });

    ReceiverStream::new(rx)
}

#[tonic::async_trait]
impl Workspaces for CacheProxyService {
    type ReadBlobStream = ReceiverStream<Result<ReadBlobResponse, tonic::Status>>;

    async fn read_tree(
        &self,
        request: tonic::Request<ReadTreeRequest>,
    ) -> Result<tonic::Response<ReadTreeResponse>, tonic::Status> {
        self.metrics.tree_requests_total.fetch_add(1, Ordering::Relaxed);

        let auth_header = extract_authorization_header(request.metadata())?;
        let req = request.into_inner();

        // Strict confidentiality check BEFORE input-shape leakage, cache lookup, or singleflight.
        self.access
            .verify_project_access(
                &self.upstream,
                auth_header.as_deref(),
                req.project_id.trim(),
                req.tree_id.trim().len(),
            )
            .await?;

        let project_id = validate_project_id(&req.project_id)?;
        let tree_id = canonicalize_hex_id(&req.tree_id, "tree_id")?;

        let cache_key = CacheKey::tree(&project_id, &tree_id);
        match self.cache.get(&cache_key).await {
            Ok(Some((raw, tier))) => {
                if let Ok(resp) = ReadTreeResponse::decode(raw.as_ref()) {
                    self.record_hit(tier);
                    return Ok(tonic::Response::new(resp));
                }
                warn!(project_id = %project_id, tree_id = %tree_id, "corrupt cached tree entry; refetching upstream");
            }
            Ok(None) => {}
            Err(e) => {
                warn!(error = %e, "disk cache read error for tree; falling back to upstream");
            }
        }

        self.metrics.cache_misses.fetch_add(1, Ordering::Relaxed);
        let upstream = self.upstream.clone();
        let cache = self.cache.clone();
        let metrics = self.metrics.clone();
        let key_for_flight = cache_key.clone();
        let pid_owned = project_id.clone();
        let tid_owned = tree_id.clone();

        let (resp, coalesced) = self
            .tree_flights
            .execute(cache_key, move || async move {
                metrics.upstream_tree_fetches.fetch_add(1, Ordering::Relaxed);
                let mut up_req = tonic::Request::new(ReadTreeRequest {
                    project_id: pid_owned,
                    tree_id: tid_owned,
                });
                attach_authorization_header(&mut up_req, auth_header.as_deref())?;
                let mut cli = upstream;
                let resp = cli.read_tree(up_req).await?.into_inner();
                let encoded = Bytes::from(resp.encode_to_vec());
                if let Err(e) = cache.put(key_for_flight, encoded).await {
                    warn!(error = %e, "failed to persist cached tree to local disk");
                }
                Ok(resp)
            })
            .await?;

        if coalesced {
            self.metrics.singleflight_coalesced.fetch_add(1, Ordering::Relaxed);
        }
        Ok(tonic::Response::new(resp))
    }

    async fn read_blob(
        &self,
        request: tonic::Request<ReadBlobRequest>,
    ) -> Result<tonic::Response<Self::ReadBlobStream>, tonic::Status> {
        self.metrics.blob_requests_total.fetch_add(1, Ordering::Relaxed);

        let auth_header = extract_authorization_header(request.metadata())?;
        let req = request.into_inner();

        // Strict confidentiality check BEFORE input-shape leakage, cache lookup, or singleflight.
        self.access
            .verify_project_access(
                &self.upstream,
                auth_header.as_deref(),
                req.project_id.trim(),
                req.object_id.trim().len(),
            )
            .await?;

        let project_id = validate_project_id(&req.project_id)?;
        let object_id = canonicalize_hex_id(&req.object_id, "object_id")?;

        let cache_key = CacheKey::blob(&project_id, &object_id);
        match self.cache.get(&cache_key).await {
            Ok(Some((bytes, tier))) => {
                self.record_hit(tier);
                return Ok(tonic::Response::new(stream_blob_slice(bytes, req.offset, req.length)));
            }
            Ok(None) => {}
            Err(e) => {
                warn!(error = %e, "disk cache read error for blob; falling back to upstream");
            }
        }

        self.metrics.cache_misses.fetch_add(1, Ordering::Relaxed);
        let upstream = self.upstream.clone();
        let cache = self.cache.clone();
        let metrics = self.metrics.clone();
        let key_for_flight = cache_key.clone();
        let pid_owned = project_id.clone();
        let oid_owned = object_id.clone();

        let (content, coalesced) = self
            .blob_flights
            .execute(cache_key, move || async move {
                metrics.upstream_blob_fetches.fetch_add(1, Ordering::Relaxed);
                let mut up_req = tonic::Request::new(ReadBlobRequest {
                    project_id: pid_owned,
                    object_id: oid_owned,
                    offset: 0,
                    length: 0,
                });
                attach_authorization_header(&mut up_req, auth_header.as_deref())?;
                let mut cli = upstream;
                let mut stream = cli.read_blob(up_req).await?.into_inner();
                let mut buf = Vec::new();
                let mut expected_total: Option<u64> = None;
                let mut saw_eof = false;
                while let Some(msg) = stream.next().await {
                    let msg = msg?;
                    if expected_total.is_none() {
                        expected_total = Some(msg.total_size);
                        if msg.total_size <= 64 * 1024 * 1024 {
                            buf.reserve(msg.total_size as usize);
                        }
                    }
                    buf.extend_from_slice(&msg.chunk);
                    if msg.eof {
                        saw_eof = true;
                        break;
                    }
                }
                if !saw_eof {
                    return Err(tonic::Status::unavailable(
                        "upstream ReadBlob stream ended before eof",
                    ));
                }
                if let Some(total) = expected_total {
                    if buf.len() as u64 != total {
                        return Err(tonic::Status::internal(format!(
                            "upstream ReadBlob length mismatch: got {} bytes, expected {total}",
                            buf.len()
                        )));
                    }
                }
                let bytes = Bytes::from(buf);
                if let Err(e) = cache.put(key_for_flight, bytes.clone()).await {
                    warn!(error = %e, "failed to persist cached blob to local disk");
                }
                Ok(bytes)
            })
            .await?;

        if coalesced {
            self.metrics.singleflight_coalesced.fetch_add(1, Ordering::Relaxed);
        }

        Ok(tonic::Response::new(stream_blob_slice(content, req.offset, req.length)))
    }

    async fn open_workspace(
        &self,
        _request: tonic::Request<OpenWorkspaceRequest>,
    ) -> Result<tonic::Response<OpenWorkspaceResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "jj-cache only proxies read-only ReadTree and ReadBlob RPCs",
        ))
    }

    async fn write_changes(
        &self,
        _request: tonic::Request<WriteChangesRequest>,
    ) -> Result<tonic::Response<WriteChangesResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "jj-cache only proxies read-only ReadTree and ReadBlob RPCs",
        ))
    }

    async fn run_actions(
        &self,
        _request: tonic::Request<RunActionsRequest>,
    ) -> Result<tonic::Response<RunActionsResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "jj-cache only proxies read-only ReadTree and ReadBlob RPCs",
        ))
    }

    async fn query(
        &self,
        _request: tonic::Request<QueryRequest>,
    ) -> Result<tonic::Response<QueryResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "jj-cache only proxies read-only ReadTree and ReadBlob RPCs",
        ))
    }

    async fn checkout(
        &self,
        _request: tonic::Request<CheckoutRequest>,
    ) -> Result<tonic::Response<CheckoutResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "jj-cache only proxies read-only ReadTree and ReadBlob RPCs",
        ))
    }

    async fn close_workspace(
        &self,
        _request: tonic::Request<CloseWorkspaceRequest>,
    ) -> Result<tonic::Response<CloseWorkspaceResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "jj-cache only proxies read-only ReadTree and ReadBlob RPCs",
        ))
    }
}

async fn handle_healthz() -> &'static str {
    "ok"
}

async fn handle_statz(State(svc): State<CacheProxyService>) -> Json<CacheStatsSnapshot> {
    Json(svc.stats_snapshot())
}

/// Running handle for a `jj-cache` daemon serving Unix socket (+ optional TCP & HTTP `/statz`).
pub struct CacheDaemonHandle {
    socket_path: PathBuf,
    tcp_addr: Option<SocketAddr>,
    metrics_addr: Option<SocketAddr>,
    service: CacheProxyService,
    shutdown_tx: broadcast::Sender<()>,
    tasks: Vec<JoinHandle<()>>,
}

impl CacheDaemonHandle {
    pub async fn spawn(
        config: CacheConfig,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let upstream_channel = Endpoint::from_shared(config.upstream.clone())?
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(60))
            .connect_lazy();
        let upstream_client = WorkspacesClient::new(upstream_channel)
            .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES);

        let cache = Arc::new(TwoTierCache::open(
            config.mem_cache_bytes,
            &config.disk_cache_dir,
            config.disk_cache_bytes,
        )?);
        let service = CacheProxyService::new(upstream_client, cache, config.auth_cache_ttl());

        if let Some(parent) = config.socket.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        if config.socket.exists() {
            let _ = fs::remove_file(&config.socket);
        }
        let uds_listener = UnixListener::bind(&config.socket)?;
        if let Some(mode) = config.parsed_socket_mode() {
            fs::set_permissions(&config.socket, fs::Permissions::from_mode(mode))?;
        }

        let (shutdown_tx, _) = broadcast::channel::<()>(4);
        let mut tasks = Vec::new();

        {
            let svc = service.clone();
            let mut rx = shutdown_tx.subscribe();
            let uds_stream = UnixListenerStream::new(uds_listener);
            tasks.push(tokio::spawn(async move {
                let res = Server::builder()
                    .add_service(
                        WorkspacesServer::new(svc)
                            .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
                            .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES),
                    )
                    .serve_with_incoming_shutdown(uds_stream, async move {
                        let _ = rx.recv().await;
                    })
                    .await;
                if let Err(e) = res {
                    warn!(error = %e, "jj-cache UDS server exited with error");
                }
            }));
        }

        let mut tcp_addr = None;
        if let Some(addr) = config.listen {
            let listener = TcpListener::bind(addr).await?;
            let bound = listener.local_addr()?;
            tcp_addr = Some(bound);
            let svc = service.clone();
            let mut rx = shutdown_tx.subscribe();
            tasks.push(tokio::spawn(async move {
                let res = Server::builder()
                    .add_service(
                        WorkspacesServer::new(svc)
                            .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
                            .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES),
                    )
                    .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                        let _ = rx.recv().await;
                    })
                    .await;
                if let Err(e) = res {
                    warn!(error = %e, "jj-cache TCP gRPC server exited with error");
                }
            }));
        }

        let mut metrics_addr = None;
        if let Some(addr) = config.metrics_listen {
            let listener = TcpListener::bind(addr).await?;
            let bound = listener.local_addr()?;
            metrics_addr = Some(bound);
            let app = Router::new()
                .route("/healthz", get(handle_healthz))
                .route("/statz", get(handle_statz))
                .with_state(service.clone());
            let mut rx = shutdown_tx.subscribe();
            tasks.push(tokio::spawn(async move {
                let res = axum::serve(listener, app)
                    .with_graceful_shutdown(async move {
                        let _ = rx.recv().await;
                    })
                    .await;
                if let Err(e) = res {
                    warn!(error = %e, "jj-cache metrics HTTP server exited with error");
                }
            }));
        }

        info!(
            socket = %config.socket.display(),
            tcp_addr = ?tcp_addr,
            metrics_addr = ?metrics_addr,
            upstream = %config.upstream,
            mem_cache_bytes = config.mem_cache_bytes,
            disk_cache_bytes = config.disk_cache_bytes,
            auth_cache_ttl_secs = config.auth_cache_ttl_secs,
            "jj-cache daemon listening"
        );

        Ok(Self { socket_path: config.socket, tcp_addr, metrics_addr, service, shutdown_tx, tasks })
    }

    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    pub fn tcp_addr(&self) -> Option<SocketAddr> {
        self.tcp_addr
    }

    pub fn metrics_addr(&self) -> Option<SocketAddr> {
        self.metrics_addr
    }

    pub fn stats_snapshot(&self) -> CacheStatsSnapshot {
        self.service.stats_snapshot()
    }

    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(());
        for handle in self.tasks.drain(..) {
            let _ = handle.await;
        }
        let _ = fs::remove_file(&self.socket_path);
    }
}

impl Drop for CacheDaemonHandle {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(());
        for handle in self.tasks.drain(..) {
            handle.abort();
        }
        let _ = fs::remove_file(&self.socket_path);
    }
}
