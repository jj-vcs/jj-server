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

//! Fail-closed Bearer token resolution and gRPC client for `Workspaces::{ReadTree, ReadBlob,
//! WriteChanges}` with optional per-node `jj-cache` UDS routing and automatic fallback to direct
//! `jj-server`.

use std::env;
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use bytes::{Bytes, BytesMut};
use futures::StreamExt;
use hyper_util::rt::TokioIo;
use jjserver_proto::commit_store::backend::backend_service_client::BackendServiceClient;
use jjserver_proto::commit_store::backend::{ReadCommitRequest, ReadCommitResponse};
use jjserver_proto::jjserver::v1::store_ext_client::StoreExtClient;
use jjserver_proto::jjserver::v1::workspaces_client::WorkspacesClient;
use jjserver_proto::jjserver::v1::{
    CheckoutRequest, CheckoutResponse, CloseWorkspaceRequest, CloseWorkspaceResponse,
    EnsureRepositoryRequest, EnsureRepositoryResponse, OpenWorkspaceRequest, OpenWorkspaceResponse,
    ReadBlobRequest, ReadTreeRequest, ReadTreeResponse, WriteChangesRequest, WriteChangesResponse,
};
use parking_lot::{Mutex, RwLock};
use tokio::net::UnixStream;
use tonic::metadata::{Ascii, MetadataValue};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint, Uri};
use tonic::{Code, Request, Status};
use tower::service_fn;
use tracing::debug;

pub const DEFAULT_ATE_TRUST_BUNDLE_PATH: &str = "/run/ate/egress-trust-bundle/trust-bundle.pem";
pub const MAX_GRPC_MESSAGE_BYTES: usize = 256 * 1024 * 1024;
const MAX_TRANSIENT_RETRIES: u32 = 6;
const BASE_RETRY_DELAY_MS: u64 = 50;
const MAX_RETRY_DELAY_MS: u64 = 1_600;

static RETRY_JITTER_SEQ: AtomicU64 = AtomicU64::new(1);

/// Returns `true` when `msg` matches a transient HTTP/2 or TCP transport error emitted by tonic /
/// hyper / h2 (e.g. `tcp connect error`, broken pipe, connection reset, or closed stream under
/// high-concurrency SYN bursts or gVisor netstack).
fn is_transient_transport_message(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    const PATTERNS: &[&str] = &[
        "transport error",
        "tcp connect error",
        "connection error",
        "broken pipe",
        "connection reset",
        "reset by peer",
        "connection refused",
        "connection closed",
        "stream closed",
        "unexpected eof",
        "h2 protocol error",
        "http2 error",
        "goaway",
        "channel closed",
    ];
    PATTERNS.iter().any(|pat| lower.contains(pat))
}

fn is_h2_calm_resource_exhausted_message(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    const H2_CALM_PATTERNS: &[&str] = &[
        "h2 protocol error",
        "http2 error",
        "too_many_data_frames",
        "enhance_your_calm",
    ];
    H2_CALM_PATTERNS.iter().any(|pat| lower.contains(pat))
}

/// Classifies whether a gRPC `Status` represents a transient transport/availability failure safe
/// to retry on idempotent RPCs.
///
/// Strictly scoped to:
/// - `Code::Unavailable`
/// - `Code::Unknown` whose message or `Error::source()` chain matches a TCP/HTTP2 transport error
/// - `Code::Cancelled` ONLY when `Error::source()` carries a tonic/hyper transport error (e.g.
///   `hyper::Error(Canceled, "connection closed")` on a dropped TCP/HTTP2 socket; bare caller or
///   server `Status::cancelled(...)` with no transport source returns `false`).
/// - `Code::ResourceExhausted` ONLY when message or `Error::source()` matches HTTP/2 protocol
///   calm errors (`h2 protocol error`, `http2 error`, `too_many_data_frames`, `enhance_your_calm`);
///   application/quota `ResourceExhausted` errors always return `false`.
///
/// Auth (`Unauthenticated`, `PermissionDenied`), `NotFound`, `InvalidArgument`,
/// `FailedPrecondition`, `Internal`, quota `ResourceExhausted`, and non-transport
/// `Unknown`/`Cancelled` errors always return `false`.
pub fn is_transient_transport_status(status: &Status) -> bool {
    let source_matches = |st: &Status, pred: fn(&str) -> bool| -> bool {
        let mut src = std::error::Error::source(st);
        while let Some(err) = src {
            if pred(&err.to_string()) {
                return true;
            }
            src = err.source();
        }
        false
    };
    match status.code() {
        Code::Unavailable => true,
        Code::Unknown => {
            is_transient_transport_message(status.message())
                || source_matches(status, is_transient_transport_message)
        }
        Code::Cancelled => source_matches(status, is_transient_transport_message),
        Code::ResourceExhausted => {
            is_h2_calm_resource_exhausted_message(status.message())
                || source_matches(status, is_h2_calm_resource_exhausted_message)
        }
        _ => false,
    }
}

/// Computes equal-jittered exponential backoff for retry `attempt` (`0..MAX_TRANSIENT_RETRIES`):
/// base delays `50, 100, 200, 400, 800, 1600 ms`, jittered into `[base/2, base]` (~1.6s..3.15s
/// cumulative across 6 retries) to prevent synchronized SYN thundering herds across 250-1000 pods.
fn jittered_retry_delay(attempt: u32) -> Duration {
    let shift = attempt.min(10);
    let cap_ms = BASE_RETRY_DELAY_MS
        .saturating_mul(1u64 << shift)
        .min(MAX_RETRY_DELAY_MS);
    let half = (cap_ms / 2).max(1);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.subsec_nanos() as u64)
        .unwrap_or(0);
    let seq = RETRY_JITTER_SEQ.fetch_add(1, Ordering::Relaxed);
    let mut z =
        nanos ^ ((std::process::id() as u64) << 32) ^ seq.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^= z >> 31;
    let delay_ms = half + (z % (cap_ms - half + 1));
    Duration::from_millis(delay_ms)
}

async fn retry_transient_with<F, Fut, T, R, S, SFut>(
    mut op: F,
    mut on_transient_failure: R,
    mut sleep_fn: S,
    max_retries: u32,
) -> Result<T, Status>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, Status>>,
    R: FnMut(&Status),
    S: FnMut(Duration) -> SFut,
    SFut: Future<Output = ()>,
{
    let mut attempt = 0u32;
    loop {
        match op().await {
            Ok(val) => return Ok(val),
            Err(status) if is_transient_transport_status(&status) && attempt < max_retries => {
                on_transient_failure(&status);
                let delay = jittered_retry_delay(attempt);
                attempt += 1;
                debug!(
                    attempt,
                    max_retries,
                    delay_ms = delay.as_millis() as u64,
                    code = ?status.code(),
                    error = %status.message(),
                    "transient jj-server transport error; resetting channel and retrying"
                );
                sleep_fn(delay).await;
            }
            Err(status) => {
                if is_transient_transport_status(&status) {
                    on_transient_failure(&status);
                }
                return Err(status);
            }
        }
    }
}

pub fn install_rustls_provider() {
    static INIT: OnceLock<()> = OnceLock::new();
    INIT.get_or_init(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

/// Fail-closed Bearer / commit-scoped credential source matching `jj-client-common::auth` plus
/// `--token-file` / `JJ_SERVER_TOKEN_FILE` support. Never falls back to `Bearer placeholder`.
#[derive(Clone, Debug)]
pub struct AuthCredentials {
    bearer_header: Option<MetadataValue<Ascii>>,
    commit_token: Option<MetadataValue<Ascii>>,
}

impl AuthCredentials {
    /// Resolves credentials from (in order):
    /// 1. Explicit `--token-file` or `JJ_SERVER_TOKEN_FILE` (fail-closed if missing/empty)
    /// 2. `JJ_SERVER_ACTOR_TOKEN` or `JJ_SERVER_TOKEN` environment variable
    /// 3. Non-empty ATE trust bundle file (`ATE_TRUST_BUNDLE` or default ATE mount path)
    /// Also forwards `JJ_SERVER_COMMIT_TOKEN` as `x-jj-server-commit-token` if set.
    pub fn resolve(token_file: Option<&Path>) -> Result<Self> {
        let commit_token = env::var("JJ_SERVER_COMMIT_TOKEN")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .map(|tok| {
                MetadataValue::try_from(tok)
                    .context("JJ_SERVER_COMMIT_TOKEN contains invalid gRPC metadata bytes")
            })
            .transpose()?;

        let bearer_res = resolve_bearer_header_with(
            token_file,
            |k| env::var(k).ok(),
            |p| fs::read_to_string(p).ok(),
            |p| {
                fs::metadata(p)
                    .map(|m| m.is_file() && m.len() > 0)
                    .unwrap_or(false)
            },
        );
        let bearer_header =
            match bearer_res {
                Ok(header) => Some(MetadataValue::try_from(header).context(
                    "resolved Authorization header contains invalid gRPC metadata bytes",
                )?),
                Err(_) if commit_token.is_some() => None,
                Err(err) => return Err(err),
            };
        Ok(Self {
            bearer_header,
            commit_token,
        })
    }

    pub fn from_raw_token(token: &str) -> Result<Self> {
        let trimmed = token.trim();
        if trimmed.is_empty() {
            bail!("bearer token must not be empty");
        }
        let header = format_bearer_value(trimmed);
        let bearer_header = MetadataValue::try_from(header)
            .context("bearer token contains invalid gRPC metadata bytes")?;
        Ok(Self {
            bearer_header: Some(bearer_header),
            commit_token: None,
        })
    }

    pub fn attach<T>(&self, mut req: Request<T>) -> Request<T> {
        if let Some(ref commit_tok) = self.commit_token {
            if !req.metadata().contains_key("x-jj-server-commit-token") {
                req.metadata_mut()
                    .insert("x-jj-server-commit-token", commit_tok.clone());
            }
        }
        if let Some(ref bearer) = self.bearer_header {
            if !req.metadata().contains_key("authorization") {
                req.metadata_mut().insert("authorization", bearer.clone());
            }
        }
        req
    }
}

fn format_bearer_value(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed
        .split_once(char::is_whitespace)
        .is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
    {
        trimmed.to_string()
    } else {
        format!("Bearer {trimmed}")
    }
}

pub fn resolve_bearer_header_with<FEnv, FRead, FNonEmpty>(
    explicit_token_file: Option<&Path>,
    get_env: FEnv,
    read_file: FRead,
    file_non_empty: FNonEmpty,
) -> Result<String>
where
    FEnv: Fn(&str) -> Option<String>,
    FRead: Fn(&Path) -> Option<String>,
    FNonEmpty: Fn(&Path) -> bool,
{
    let env_token_file = get_env("JJ_SERVER_TOKEN_FILE")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    let chosen_file = explicit_token_file
        .map(Path::to_path_buf)
        .or(env_token_file);
    if let Some(path) = chosen_file {
        let raw = read_file(&path)
            .with_context(|| format!("read bearer token file {}", path.display()))?;
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            bail!("bearer token file {} is empty", path.display());
        }
        return Ok(format_bearer_value(trimmed));
    }

    for key in ["JJ_SERVER_ACTOR_TOKEN", "JJ_SERVER_TOKEN"] {
        if let Some(tok) = get_env(key) {
            let trimmed = tok.trim();
            if !trimmed.is_empty() {
                return Ok(format_bearer_value(trimmed));
            }
        }
    }

    let env_bundle = get_env("ATE_TRUST_BUNDLE")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    for candidate in env_bundle
        .into_iter()
        .chain(std::iter::once(DEFAULT_ATE_TRUST_BUNDLE_PATH.to_string()))
    {
        if file_non_empty(Path::new(&candidate)) {
            return Ok("Bearer ate-egress-replace".to_string());
        }
    }

    bail!("JJ_SERVER_ACTOR_TOKEN (or --token-file / JJ_SERVER_TOKEN_FILE) is required outside an ATE actor sandbox")
}

#[derive(Debug, Default)]
pub struct RpcMetrics {
    pub tree_reads: AtomicU64,
    pub blob_reads: AtomicU64,
    pub blob_bytes: AtomicU64,
    pub cache_hits: AtomicU64,
    pub cache_fallbacks: AtomicU64,
    pub write_changes_calls: AtomicU64,
    pub write_changes_entries: AtomicU64,
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct RpcMetricsSnapshot {
    pub tree_reads: u64,
    pub blob_reads: u64,
    pub blob_bytes: u64,
    pub cache_hits: u64,
    pub cache_fallbacks: u64,
    pub write_changes_calls: u64,
    pub write_changes_entries: u64,
}

impl RpcMetrics {
    pub fn snapshot(&self) -> RpcMetricsSnapshot {
        RpcMetricsSnapshot {
            tree_reads: self.tree_reads.load(Ordering::Relaxed),
            blob_reads: self.blob_reads.load(Ordering::Relaxed),
            blob_bytes: self.blob_bytes.load(Ordering::Relaxed),
            cache_hits: self.cache_hits.load(Ordering::Relaxed),
            cache_fallbacks: self.cache_fallbacks.load(Ordering::Relaxed),
            write_changes_calls: self.write_changes_calls.load(Ordering::Relaxed),
            write_changes_entries: self.write_changes_entries.load(Ordering::Relaxed),
        }
    }
}

struct UpstreamChannelState {
    generation: u64,
    channel: Channel,
}

/// Remote gRPC client for `jj-vfs`.
///
/// Lazy read RPCs (`ReadTree` and `ReadBlob`) prefer the local per-node `jj-cache` Unix domain
/// socket when configured and reachable, transparently falling back to direct `jj-server` when
/// the socket is absent or returns a transient transport error. Upstream idempotent RPCs retry
/// transient `Code::Unavailable` / HTTP/2 transport errors with generation-guarded channel reset
/// and bounded jittered exponential backoff. Auth, permission, and not-found errors are never
/// masked or retried.
#[derive(Clone)]
pub struct VfsRemoteClient {
    server_url: String,
    cache_socket: Option<PathBuf>,
    auth: AuthCredentials,
    upstream_endpoint: Endpoint,
    upstream: Arc<RwLock<UpstreamChannelState>>,
    daemon_channel: Arc<Mutex<Option<Channel>>>,
    metrics: Arc<RpcMetrics>,
}

impl VfsRemoteClient {
    pub fn new(
        server_url: impl Into<String>,
        cache_socket: Option<PathBuf>,
        auth: AuthCredentials,
    ) -> Result<Self> {
        install_rustls_provider();
        let server_url = server_url.into().trim().to_string();
        if server_url.is_empty() {
            bail!("server URL must not be empty");
        }
        let mut endpoint = Endpoint::from_shared(server_url.clone())
            .with_context(|| format!("invalid gRPC server URL {server_url:?}"))?
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60))
            .tcp_nodelay(true)
            .tcp_keepalive(Some(Duration::from_secs(10)))
            .http2_keep_alive_interval(Duration::from_secs(10))
            .keep_alive_while_idle(true)
            .initial_stream_window_size(4 * 1024 * 1024)
            .initial_connection_window_size(16 * 1024 * 1024);

        if server_url.starts_with("https://") {
            endpoint = endpoint
                .tls_config(ClientTlsConfig::new().with_webpki_roots())
                .context("configure rustls webpki roots")?;
        }

        let initial_channel = endpoint.connect_lazy();
        Ok(Self {
            server_url,
            cache_socket,
            auth,
            upstream_endpoint: endpoint,
            upstream: Arc::new(RwLock::new(UpstreamChannelState {
                generation: 1,
                channel: initial_channel,
            })),
            daemon_channel: Arc::new(Mutex::new(None)),
            metrics: Arc::new(RpcMetrics::default()),
        })
    }

    pub fn server_url(&self) -> &str {
        &self.server_url
    }

    pub fn metrics(&self) -> RpcMetricsSnapshot {
        self.metrics.snapshot()
    }

    /// Returns the current upstream channel generation (incremented each time a broken channel is
    /// evicted and replaced).
    pub fn upstream_generation(&self) -> u64 {
        self.upstream.read().generation
    }

    fn current_upstream(&self) -> (u64, Channel) {
        let guard = self.upstream.read();
        (guard.generation, guard.channel.clone())
    }

    /// Evicts and lazily recreates the shared upstream `Channel` at most once per generation so
    /// concurrent RPCs that all fail on the same broken TCP/HTTP2 pipe share a single fresh dial.
    fn reset_upstream_if_gen(&self, failed_gen: u64) {
        let mut guard = self.upstream.write();
        if guard.generation == failed_gen {
            guard.generation += 1;
            guard.channel = self.upstream_endpoint.connect_lazy();
        }
    }

    fn workspaces_client_for(channel: Channel) -> WorkspacesClient<Channel> {
        WorkspacesClient::new(channel)
            .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES)
    }

    fn backend_client_for(channel: Channel) -> BackendServiceClient<Channel> {
        BackendServiceClient::new(channel)
            .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES)
    }

    fn store_ext_client_for(channel: Channel) -> StoreExtClient<Channel> {
        StoreExtClient::new(channel)
            .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES)
    }

    async fn retry_upstream<F, Fut, T>(&self, mut op: F) -> Result<T, Status>
    where
        F: FnMut(Channel) -> Fut,
        Fut: Future<Output = Result<T, Status>>,
    {
        let last_gen = AtomicU64::new(0);
        retry_transient_with(
            || {
                let (gen, ch) = self.current_upstream();
                last_gen.store(gen, Ordering::Relaxed);
                op(ch)
            },
            |_| {
                let failed_gen = last_gen.load(Ordering::Relaxed);
                if failed_gen > 0 {
                    self.reset_upstream_if_gen(failed_gen);
                }
            },
            tokio::time::sleep,
            MAX_TRANSIENT_RETRIES,
        )
        .await
    }

    async fn get_or_connect_cache_daemon(&self) -> Option<WorkspacesClient<Channel>> {
        let path = self.cache_socket.as_ref()?;
        if !path.exists() {
            *self.daemon_channel.lock() = None;
            return None;
        }
        if let Some(ch) = self.daemon_channel.lock().clone() {
            return Some(
                WorkspacesClient::new(ch)
                    .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
                    .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES),
            );
        }

        let path_owned = path.clone();
        let endpoint = Endpoint::try_from("http://[::]:50051").ok()?;
        match endpoint
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(60))
            .connect_with_connector(service_fn(move |_: Uri| {
                let p = path_owned.clone();
                async move {
                    let stream = UnixStream::connect(p).await?;
                    Ok::<_, std::io::Error>(TokioIo::new(stream))
                }
            }))
            .await
        {
            Ok(ch) => {
                *self.daemon_channel.lock() = Some(ch.clone());
                Some(
                    WorkspacesClient::new(ch)
                        .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
                        .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES),
                )
            }
            Err(e) => {
                debug!(
                    socket = %path.display(),
                    error = %e,
                    "jj-cache UDS unreachable; falling back to direct jj-server"
                );
                None
            }
        }
    }

    fn invalidate_cache_channel(&self) {
        *self.daemon_channel.lock() = None;
    }

    /// Lazily reads immediate entries of `tree_id` within `project_id` (zero blob bytes fetched).
    pub async fn read_tree(
        &self,
        project_id: &str,
        tree_id: &str,
    ) -> Result<ReadTreeResponse, Status> {
        let req_msg = ReadTreeRequest {
            project_id: project_id.to_string(),
            tree_id: tree_id.to_string(),
        };

        if let Some(mut cache_client) = self.get_or_connect_cache_daemon().await {
            let req = self.auth.attach(Request::new(req_msg.clone()));
            match cache_client.read_tree(req).await {
                Ok(resp) => {
                    self.metrics.tree_reads.fetch_add(1, Ordering::Relaxed);
                    self.metrics.cache_hits.fetch_add(1, Ordering::Relaxed);
                    return Ok(resp.into_inner());
                }
                Err(status) if is_transient_transport_status(&status) => {
                    debug!(
                        error = %status,
                        "jj-cache ReadTree unavailable; falling back to direct jj-server"
                    );
                    self.invalidate_cache_channel();
                    self.metrics.cache_fallbacks.fetch_add(1, Ordering::Relaxed);
                }
                Err(status) => return Err(status),
            }
        } else if self.cache_socket.is_some() {
            self.metrics.cache_fallbacks.fetch_add(1, Ordering::Relaxed);
        }

        let resp = self
            .retry_upstream(|ch| {
                let mut client = Self::workspaces_client_for(ch);
                let req = self.auth.attach(Request::new(req_msg.clone()));
                async move { client.read_tree(req).await.map(|r| r.into_inner()) }
            })
            .await?;
        self.metrics.tree_reads.fetch_add(1, Ordering::Relaxed);
        Ok(resp)
    }

    /// Lazily streams full blob bytes for `object_id` within `project_id`.
    pub async fn read_blob(&self, project_id: &str, object_id: &str) -> Result<Bytes, Status> {
        let req_msg = ReadBlobRequest {
            project_id: project_id.to_string(),
            object_id: object_id.to_string(),
            offset: 0,
            length: 0,
        };

        if let Some(mut cache_client) = self.get_or_connect_cache_daemon().await {
            let req = self.auth.attach(Request::new(req_msg.clone()));
            match collect_read_blob_stream(&mut cache_client, req).await {
                Ok(bytes) => {
                    self.metrics.blob_reads.fetch_add(1, Ordering::Relaxed);
                    self.metrics
                        .blob_bytes
                        .fetch_add(bytes.len() as u64, Ordering::Relaxed);
                    self.metrics.cache_hits.fetch_add(1, Ordering::Relaxed);
                    return Ok(bytes);
                }
                Err(status) if is_transient_transport_status(&status) => {
                    debug!(
                        error = %status,
                        "jj-cache ReadBlob unavailable; falling back to direct jj-server"
                    );
                    self.invalidate_cache_channel();
                    self.metrics.cache_fallbacks.fetch_add(1, Ordering::Relaxed);
                }
                Err(status) => return Err(status),
            }
        } else if self.cache_socket.is_some() {
            self.metrics.cache_fallbacks.fetch_add(1, Ordering::Relaxed);
        }

        let bytes = self
            .retry_upstream(|ch| {
                let mut client = Self::workspaces_client_for(ch);
                let req = self.auth.attach(Request::new(req_msg.clone()));
                async move { collect_read_blob_stream(&mut client, req).await }
            })
            .await?;
        self.metrics.blob_reads.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .blob_bytes
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        Ok(bytes)
    }

    /// Uploads a sequenced batch of mutated file entries directly to `jj-server`.
    /// (The background `uploader` owns outer backoff retry; evict the channel on transport error
    /// so the next uploader retry dials a fresh TCP connection.)
    pub async fn write_changes(
        &self,
        req_msg: WriteChangesRequest,
    ) -> Result<WriteChangesResponse, Status> {
        let count = req_msg.changes.len() as u64;
        let (gen, ch) = self.current_upstream();
        let mut client = Self::workspaces_client_for(ch);
        let req = self.auth.attach(Request::new(req_msg));
        let resp = match client.write_changes(req).await {
            Ok(r) => r.into_inner(),
            Err(status) => {
                if is_transient_transport_status(&status) {
                    self.reset_upstream_if_gen(gen);
                }
                return Err(status);
            }
        };
        self.metrics
            .write_changes_calls
            .fetch_add(1, Ordering::Relaxed);
        self.metrics
            .write_changes_entries
            .fetch_add(count, Ordering::Relaxed);
        Ok(resp)
    }

    pub async fn open_workspace(
        &self,
        req_msg: OpenWorkspaceRequest,
    ) -> Result<OpenWorkspaceResponse, Status> {
        let (resp, _) = self.open_workspace_with_conflict_base(req_msg).await?;
        Ok(resp)
    }

    /// Calls `Workspaces::OpenWorkspace` and captures the optional `x-jj-server-base-tree-id`
    /// metadata header emitted by `jj-server` when the opened working copy commit is conflicted.
    pub async fn open_workspace_with_conflict_base(
        &self,
        req_msg: OpenWorkspaceRequest,
    ) -> Result<(OpenWorkspaceResponse, Option<String>), Status> {
        self.retry_upstream(|ch| {
            let mut client = Self::workspaces_client_for(ch);
            let req = self.auth.attach(Request::new(req_msg.clone()));
            async move {
                let resp = client.open_workspace(req).await?;
                let conflict_base_tree = resp
                    .metadata()
                    .get("x-jj-server-base-tree-id")
                    .and_then(|v| v.to_str().ok())
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty());
                Ok((resp.into_inner(), conflict_base_tree))
            }
        })
        .await
    }

    /// Calls `Workspaces::Checkout` to materialize diff entries between `from_tree_id` and
    /// `to_commit_id` (used only when mounting directly onto an already-conflicted commit).
    pub async fn checkout(&self, req_msg: CheckoutRequest) -> Result<CheckoutResponse, Status> {
        self.retry_upstream(|ch| {
            let mut client = Self::workspaces_client_for(ch);
            let req = self.auth.attach(Request::new(req_msg.clone()));
            async move { client.checkout(req).await.map(|r| r.into_inner()) }
        })
        .await
    }

    pub async fn close_workspace(
        &self,
        req_msg: CloseWorkspaceRequest,
    ) -> Result<CloseWorkspaceResponse, Status> {
        let (gen, ch) = self.current_upstream();
        let mut client = Self::workspaces_client_for(ch);
        let req = self.auth.attach(Request::new(req_msg));
        match client.close_workspace(req).await {
            Ok(r) => Ok(r.into_inner()),
            Err(status) => {
                if is_transient_transport_status(&status) {
                    self.reset_upstream_if_gen(gen);
                }
                Err(status)
            }
        }
    }

    /// Reads a commit object via `commit_store.backend.BackendService/ReadCommit` (used in
    /// `--jj-client` mode to resolve `--base <commit_hex>` to its root tree ID without opening a
    /// server `cc_wc_state` workspace).
    pub async fn read_commit(
        &self,
        repo_id: &str,
        commit_id: &[u8],
    ) -> Result<ReadCommitResponse, Status> {
        let req_msg = ReadCommitRequest {
            repo_id: repo_id.to_string(),
            commit_id: commit_id.to_vec(),
        };
        self.retry_upstream(|ch| {
            let mut client = Self::backend_client_for(ch);
            let req = self.auth.attach(Request::new(req_msg.clone()));
            async move { client.read_commit(req).await.map(|r| r.into_inner()) }
        })
        .await
    }

    /// Idempotently ensures `repo_id` is registered under `project_id` via
    /// `jjserver.v1.StoreExt/EnsureRepository`.
    pub async fn ensure_repository(
        &self,
        project_id: &str,
        repo_id: &str,
    ) -> Result<EnsureRepositoryResponse, Status> {
        let req_msg = EnsureRepositoryRequest {
            project_id: project_id.to_string(),
            repo_id: repo_id.to_string(),
        };
        self.retry_upstream(|ch| {
            let mut client = Self::store_ext_client_for(ch);
            let req = self.auth.attach(Request::new(req_msg.clone()));
            async move { client.ensure_repository(req).await.map(|r| r.into_inner()) }
        })
        .await
    }
}

async fn collect_read_blob_stream(
    client: &mut WorkspacesClient<Channel>,
    req: Request<ReadBlobRequest>,
) -> Result<Bytes, Status> {
    let mut stream = client.read_blob(req).await?.into_inner();
    let mut buf = BytesMut::new();
    while let Some(msg) = stream.next().await {
        let chunk = msg?;
        if buf.is_empty() && chunk.total_size > 0 && chunk.total_size <= (64 * 1024 * 1024) {
            buf.reserve(chunk.total_size as usize);
        }
        buf.extend_from_slice(&chunk.chunk);
        if chunk.eof {
            break;
        }
    }
    Ok(buf.freeze())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bearer_resolution_fails_closed_and_supports_token_file_and_ate_bundle() {
        let err = resolve_bearer_header_with(None, |_| None, |_| None, |_| false).unwrap_err();
        assert!(err.to_string().contains("JJ_SERVER_ACTOR_TOKEN"));

        let hdr = resolve_bearer_header_with(
            Some(Path::new("/tok")),
            |_| None,
            |_| Some("  secret-jwt\n".into()),
            |_| false,
        )
        .unwrap();
        assert_eq!(hdr, "Bearer secret-jwt");

        let empty_err = resolve_bearer_header_with(
            Some(Path::new("/empty")),
            |_| Some("fallback-ignored".into()),
            |_| Some("   \n".into()),
            |_| true,
        )
        .unwrap_err();
        assert!(empty_err.to_string().contains("empty"));

        let env_hdr = resolve_bearer_header_with(
            None,
            |k| (k == "JJ_SERVER_ACTOR_TOKEN").then(|| "Bearer already-prefixed".into()),
            |_| None,
            |_| false,
        )
        .unwrap();
        assert_eq!(env_hdr, "Bearer already-prefixed");

        let ate_hdr = resolve_bearer_header_with(
            None,
            |k| (k == "ATE_TRUST_BUNDLE").then(|| "/bundle.pem".into()),
            |_| None,
            |p| p == Path::new("/bundle.pem"),
        )
        .unwrap();
        assert_eq!(ate_hdr, "Bearer ate-egress-replace");
    }

    #[test]
    fn transient_transport_classifier_distinguishes_transport_from_auth_and_app_errors() {
        assert!(is_transient_transport_status(&Status::unavailable(
            "tcp connect error"
        )));
        for msg in [
            "transport error",
            "tcp connect error: Connection refused",
            "connection error: broken pipe",
            "stream closed because of a broken pipe",
            "connection reset by peer",
            "unexpected EOF while reading h2 frame",
            "received GOAWAY from server",
            "h2 protocol error: http2 error",
        ] {
            assert!(
                is_transient_transport_status(&Status::unknown(msg)),
                "expected Unknown({msg:?}) to be classified as transient"
            );
        }

        for msg in [
            "h2 protocol error: http2 error: too_many_data_frames",
            "http2 error: enhance_your_calm",
            "detected excessive load generating behavior (too_many_data_frames)",
            "GOAWAY enhance_your_calm",
        ] {
            assert!(
                is_transient_transport_status(&Status::resource_exhausted(msg)),
                "expected ResourceExhausted({msg:?}) to be classified as transient"
            );
        }

        // Auth, semantic, bare Cancelled, app/quota ResourceExhausted, and non-transport
        // application errors must NEVER be retried.
        for status in [
            Status::permission_denied("forbidden"),
            Status::unauthenticated("missing bearer token"),
            Status::invalid_argument("bad oid"),
            Status::not_found("commit not found"),
            Status::failed_precondition("stale head"),
            Status::internal("db constraint violation"),
            Status::cancelled("caller canceled rpc"),
            Status::resource_exhausted("quota exceeded"),
            Status::resource_exhausted("rate limit reached"),
            Status::unknown("application logic error"),
        ] {
            assert!(
                !is_transient_transport_status(&status),
                "expected {status:?} NOT to be retried"
            );
        }
    }

    #[tokio::test]
    async fn retry_transient_with_recovers_with_bounded_jitter_and_fails_fast_on_non_transient() {
        let mut attempts = 0u32;
        let mut resets = 0u32;
        let mut delays = Vec::new();
        let recovered: Result<&str, Status> = retry_transient_with(
            || {
                attempts += 1;
                async move {
                    match attempts {
                        1 => Err(Status::unavailable("tcp connect error")),
                        2 => Err(Status::unknown(
                            "transport error: stream closed because of a broken pipe",
                        )),
                        3 => Err(Status::resource_exhausted(
                            "h2 protocol error: http2 error (too_many_data_frames)",
                        )),
                        _ => Ok("ok"),
                    }
                }
            },
            |_| resets += 1,
            |d| {
                delays.push(d);
                async {}
            },
            MAX_TRANSIENT_RETRIES,
        )
        .await;
        assert_eq!(recovered.unwrap(), "ok");
        assert_eq!(attempts, 4);
        assert_eq!(resets, 3);
        assert_eq!(delays.len(), 3);
        assert!(delays[0] >= Duration::from_millis(25) && delays[0] <= Duration::from_millis(50));
        assert!(delays[1] >= Duration::from_millis(50) && delays[1] <= Duration::from_millis(100));
        assert!(delays[2] >= Duration::from_millis(100) && delays[2] <= Duration::from_millis(200));

        // Exhausting all 6 retries bounds cumulative sleep <= 3.5s.
        let mut exhaust_attempts = 0u32;
        let mut exhaust_resets = 0u32;
        let mut exhaust_delays = Vec::new();
        let err: Status = retry_transient_with(
            || {
                exhaust_attempts += 1;
                async { Err::<(), Status>(Status::unavailable("tcp connect error")) }
            },
            |_| exhaust_resets += 1,
            |d| {
                exhaust_delays.push(d);
                async {}
            },
            MAX_TRANSIENT_RETRIES,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert_eq!(exhaust_attempts, MAX_TRANSIENT_RETRIES + 1);
        assert_eq!(exhaust_resets, MAX_TRANSIENT_RETRIES + 1);
        let total_ms: u128 = exhaust_delays.iter().map(Duration::as_millis).sum();
        assert!(
            total_ms <= 3_500,
            "cumulative retry sleep {total_ms}ms exceeded 3.5s cap"
        );

        // Auth, NotFound, bare Cancelled, and quota ResourceExhausted fail immediately on attempt
        // 1 with zero retries and zero resets.
        for non_retryable in [
            Status::permission_denied("denied"),
            Status::unauthenticated("expired"),
            Status::not_found("missing"),
            Status::invalid_argument("bad"),
            Status::cancelled("caller canceled"),
            Status::resource_exhausted("quota exceeded"),
        ] {
            let mut n = 0u32;
            let mut r = 0u32;
            let code = non_retryable.code();
            let got = retry_transient_with(
                || {
                    n += 1;
                    let st = non_retryable.clone();
                    async move { Err::<(), Status>(st) }
                },
                |_| r += 1,
                |_| async {},
                MAX_TRANSIENT_RETRIES,
            )
            .await
            .unwrap_err();
            assert_eq!(got.code(), code);
            assert_eq!(n, 1, "must not retry {code:?}");
            assert_eq!(r, 0, "must not reset channel on {code:?}");
        }
    }

    #[tokio::test]
    async fn generation_tagged_channel_reset_evicts_once_per_generation() {
        let client = VfsRemoteClient::new(
            "http://127.0.0.1:50051",
            None,
            AuthCredentials::from_raw_token("tok").unwrap(),
        )
        .unwrap();
        assert_eq!(client.upstream_generation(), 1);
        client.reset_upstream_if_gen(1);
        assert_eq!(client.upstream_generation(), 2);
        // Stale gen-1 callers must NOT trigger a second reconnect.
        client.reset_upstream_if_gen(1);
        assert_eq!(client.upstream_generation(), 2);
        client.reset_upstream_if_gen(2);
        assert_eq!(client.upstream_generation(), 3);
    }
}
