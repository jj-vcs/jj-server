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

//! Configuration, authentication, TLS channel setup, Tokio runtime bridge, and
//! `jj-lite` workspace isolation guards for `jj`.

use std::collections::HashMap;
use std::env;
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use jj_client_common::auth::{
    auth_interceptor, resolve_actor_bearer_header, resolve_commit_token, COMMIT_TOKEN_HEADER,
    DEFAULT_ATE_TRUST_BUNDLE_PATH,
};
use jj_client_common::workspace::METADATA_REL_PATH as JJ_LITE_WORKSPACE_MARKER_REL_PATH;
use jjserver_proto::commit_store::backend::backend_service_client::BackendServiceClient;
use jjserver_proto::commit_store::op_store::op_store_service_client::OpStoreServiceClient;
use jjserver_proto::jjserver::build::v1::builds_client::BuildsClient;
use jjserver_proto::jjserver::v1::store_ext_client::StoreExtClient;
use jjserver_proto::jjserver::v1::ObjectFormat as ProtoObjectFormat;
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use sha1::{Digest as _, Sha1};
use sha2::Sha256;
use tonic::metadata::{Ascii, MetadataValue};
use tonic::service::interceptor::{InterceptedService, Interceptor};
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};
use tonic::{Code, Request, Status};
use tracing::debug;

/// Store type identifier written to `.jj/repo/{store,op_store,op_heads}/type`.
pub const JJSERVER_STORE_TYPE: &str = "jjserver";

/// Repo-store configuration filename written inside `.jj/repo/store/`.
pub const STORE_CONFIG_FILE_NAME: &str = "jjserver.json";

/// Projected Kubernetes ServiceAccount token path (audience `jj-server`).
pub const DEFAULT_K8S_PROJECTED_TOKEN_PATH: &str = "/var/run/secrets/jjserver/token";

/// Default maximum gRPC frame size (`256 MiB`, matching `client/jj-lite` and `jj-server`).
pub const DEFAULT_MAX_GRPC_MESSAGE_BYTES: usize = 256 * 1024 * 1024;

/// Length of `OperationId` and `ViewId` in jj-server (`jj-server/src/hash_utils.rs`).
pub const OPERATION_ID_LENGTH: usize = 16;
pub const VIEW_ID_LENGTH: usize = 16;
pub const CHANGE_ID_LENGTH: usize = 16;

pub const ROOT_CHANGE_ID_BYTES: [u8; CHANGE_ID_LENGTH] = [0u8; CHANGE_ID_LENGTH];
pub const ROOT_OPERATION_ID_BYTES: [u8; OPERATION_ID_LENGTH] = [0u8; OPERATION_ID_LENGTH];
pub const ROOT_VIEW_ID_BYTES: [u8; VIEW_ID_LENGTH] = [0u8; VIEW_ID_LENGTH];

pub const EMPTY_TREE_SHA1_BYTES: [u8; 20] = [
    0x4b, 0x82, 0x5d, 0xc6, 0x42, 0xcb, 0x6e, 0xb9, 0xa0, 0x60, 0xe5, 0x4b, 0xf8, 0xd6, 0x92, 0x88,
    0xfb, 0xee, 0x49, 0x04,
];

pub const EMPTY_TREE_SHA256_BYTES: [u8; 32] = [
    0x6e, 0xf1, 0x9b, 0x41, 0x22, 0x5c, 0x53, 0x69, 0xf1, 0xc1, 0x04, 0xd4, 0x5d, 0x8d, 0x85, 0xef,
    0xa9, 0xb0, 0x57, 0xb5, 0x3b, 0x14, 0xb4, 0xb9, 0xb9, 0x39, 0xdd, 0x74, 0xde, 0xcc, 0x53, 0x21,
];

pub const EXPECTED_DIGEST_HEADER: &str = "x-expected-digest";

/// Recovery hint surfaced whenever a `jj-lite` workspace marker is detected.
pub const WORKSPACE_ISOLATION_HINT: &str =
    "jj-lite and jj client workspaces own disjoint working copies (jj-lite owns server \
     cc_wc_state; jj client owns a local working copy). Initialize a fresh directory with `jj init \
     --endpoint ... --project ... --repo ...`, or run `jj workspace update-stale` after switching \
     flavors on a repository.";

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ObjectHashFormat {
    #[default]
    Sha1,
    Sha256,
}

impl ObjectHashFormat {
    pub fn id_len(self) -> usize {
        match self {
            Self::Sha1 => 20,
            Self::Sha256 => 32,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Sha1 => "sha1",
            Self::Sha256 => "sha256",
        }
    }

    pub fn parse_str(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "sha1" | "sha-1" => Ok(Self::Sha1),
            "sha256" | "sha-256" => Ok(Self::Sha256),
            other => bail!("unsupported object format {other:?} (expected 'sha1' or 'sha256')"),
        }
    }

    pub fn from_proto(val: ProtoObjectFormat, default: Self) -> Self {
        match val {
            ProtoObjectFormat::Sha1 => Self::Sha1,
            ProtoObjectFormat::Sha256 => Self::Sha256,
            ProtoObjectFormat::Unspecified => default,
        }
    }

    pub fn root_commit_id_bytes(self) -> Vec<u8> {
        vec![0u8; self.id_len()]
    }

    pub fn empty_tree_id_bytes(self) -> Vec<u8> {
        match self {
            Self::Sha1 => EMPTY_TREE_SHA1_BYTES.to_vec(),
            Self::Sha256 => EMPTY_TREE_SHA256_BYTES.to_vec(),
        }
    }

    /// Computes canonical Git blob hash (`blob <len>\0<content>`).
    pub fn git_blob_hash(self, content: &[u8]) -> Vec<u8> {
        let header = format!("blob {}\0", content.len());
        match self {
            Self::Sha1 => {
                let mut h = Sha1::new();
                h.update(header.as_bytes());
                h.update(content);
                h.finalize().to_vec()
            }
            Self::Sha256 => {
                let mut h = Sha256::new();
                h.update(header.as_bytes());
                h.update(content);
                h.finalize().to_vec()
            }
        }
    }

    /// Computes canonical Git symlink hash (`blob <target.len()>\0<target>`).
    pub fn git_symlink_hash(self, target: &str) -> Vec<u8> {
        self.git_blob_hash(target.as_bytes())
    }
}

/// Persisted `jj` client store metadata saved at `.jj/repo/store/jjserver.json`.
///
/// Intentionally distinct from `jj-lite`'s `.jj/jj-server.json` marker so `jj-lite` and `jj`
/// workspaces never collide on workspace ownership.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JjRepoConfig {
    pub endpoint: String,
    pub project_id: String,
    pub repo_id: String,
    #[serde(default)]
    pub object_format: ObjectHashFormat,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_socket: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_cert: Option<String>,
}

impl JjRepoConfig {
    pub fn validate(&self) -> Result<()> {
        let ep = self.endpoint.trim();
        if ep.is_empty() {
            bail!("endpoint must not be empty");
        }
        if !ep.starts_with("http://") && !ep.starts_with("https://") {
            bail!("endpoint {ep:?} must start with http:// or https://");
        }
        if self.project_id.trim().is_empty() {
            bail!("project_id must not be empty");
        }
        if self.repo_id.trim().is_empty() {
            bail!("repo_id must not be empty");
        }
        Ok(())
    }

    pub fn effective_endpoint(&self) -> String {
        non_empty_env("JJ_SERVER_URL").unwrap_or_else(|| self.endpoint.trim().to_string())
    }

    pub fn effective_cache_socket(&self) -> Option<PathBuf> {
        non_empty_env("JJ_SERVER_CACHE_SOCKET")
            .or_else(|| {
                self.cache_socket
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned)
            })
            .map(PathBuf::from)
    }

    pub fn effective_token_file(&self) -> Option<PathBuf> {
        non_empty_env("JJ_SERVER_TOKEN_FILE")
            .or_else(|| {
                self.token_file
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned)
            })
            .map(PathBuf::from)
    }

    pub fn effective_ca_cert(&self) -> Option<PathBuf> {
        non_empty_env("JJ_SERVER_CA_CERT")
            .or_else(|| {
                self.ca_cert
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned)
            })
            .or_else(|| non_empty_env("ATE_TRUST_BUNDLE"))
            .or_else(|| non_empty_env("SSL_CERT_FILE"))
            .map(PathBuf::from)
            .filter(|p| is_non_empty_file(p))
            .or_else(|| {
                let default_ate = PathBuf::from(DEFAULT_ATE_TRUST_BUNDLE_PATH);
                is_non_empty_file(&default_ate).then_some(default_ate)
            })
    }

    /// Atomically persists `.jj/repo/store/jjserver.json`.
    pub fn save_to_store_dir(&self, store_path: &Path) -> Result<()> {
        self.validate()?;
        fs::create_dir_all(store_path)
            .with_context(|| format!("create store directory {}", store_path.display()))?;
        let final_path = store_path.join(STORE_CONFIG_FILE_NAME);
        let tmp_path = store_path.join(format!(
            "{STORE_CONFIG_FILE_NAME}.tmp.{}",
            std::process::id()
        ));
        let bytes = serde_json::to_vec_pretty(self).context("serialize JjRepoConfig")?;
        fs::write(&tmp_path, bytes).with_context(|| format!("write {}", tmp_path.display()))?;
        fs::rename(&tmp_path, &final_path).with_context(|| {
            format!("rename {} -> {}", tmp_path.display(), final_path.display())
        })?;
        Ok(())
    }

    /// Loads `jjserver.json` from `store_path` (for `.jj/repo/store`) or from sibling
    /// `../store/jjserver.json` (for `.jj/repo/op_store` and `.jj/repo/op_heads`).
    ///
    /// Also enforces workspace isolation: if the enclosing workspace carries a `jj-lite`
    /// `.jj/jj-server.json` marker, returns a clear error with the `jj workspace update-stale`
    /// recovery hint.
    pub fn load_for_store_dir(store_path: &Path) -> Result<Self> {
        if let Some(workspace_root) = workspace_root_from_store_dir(store_path) {
            reject_jj_lite_workspace_marker(&workspace_root)?;
        }

        let direct = store_path.join(STORE_CONFIG_FILE_NAME);
        let sibling = store_path
            .parent()
            .map(|repo_dir| repo_dir.join("store").join(STORE_CONFIG_FILE_NAME));
        let chosen = if direct.is_file() {
            direct
        } else if let Some(sib) = sibling.filter(|p| p.is_file()) {
            sib
        } else {
            bail!(
                "missing jj-server store config in {} (expected {}); initialize with \
                 `jj init --endpoint ... --project ... --repo ...`",
                store_path.display(),
                STORE_CONFIG_FILE_NAME
            );
        };
        let raw = fs::read(&chosen).with_context(|| format!("read {}", chosen.display()))?;
        let cfg: Self =
            serde_json::from_slice(&raw).with_context(|| format!("parse {}", chosen.display()))?;
        cfg.validate()?;
        Ok(cfg)
    }
}

fn workspace_root_from_store_dir(store_path: &Path) -> Option<PathBuf> {
    // Expected layout: `<workspace_root>/.jj/repo/<store|op_store|op_heads>`.
    let repo_dir = store_path.parent()?;
    let jj_dir = repo_dir.parent()?;
    if jj_dir.file_name().and_then(|n| n.to_str()) == Some(".jj") {
        jj_dir.parent().map(Path::to_path_buf)
    } else {
        None
    }
}

/// Rejects any workspace root carrying the `jj-lite` `.jj/jj-server.json` marker so `jj`
/// never shares a working copy with `jj-lite` `cc_wc_state`.
pub fn reject_jj_lite_workspace_marker(workspace_root: &Path) -> Result<()> {
    let marker = workspace_root.join(JJ_LITE_WORKSPACE_MARKER_REL_PATH);
    if marker.exists() {
        bail!(
            "workspace {} is managed by jj-lite ({}); refusing to open with jj client. {}",
            workspace_root.display(),
            marker.display(),
            WORKSPACE_ISOLATION_HINT
        );
    }
    Ok(())
}

/// Walks upward from `start_dir` and returns the workspace root if a `jj-lite`
/// `.jj/jj-server.json` marker is encountered before any `jj` `.jj/repo` directory.
pub fn find_jj_lite_workspace_marker(start_dir: &Path) -> Option<PathBuf> {
    for ancestor in start_dir.ancestors() {
        if ancestor.join(JJ_LITE_WORKSPACE_MARKER_REL_PATH).exists() {
            return Some(ancestor.to_path_buf());
        }
        if ancestor.join(".jj").join("repo").exists() {
            return None;
        }
    }
    None
}

pub fn max_grpc_message_bytes() -> usize {
    non_empty_env("JJ_SERVER_GRPC_MAX_MESSAGE_BYTES")
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|&n| n >= 4 * 1024 * 1024)
        .unwrap_or(DEFAULT_MAX_GRPC_MESSAGE_BYTES)
}

pub fn non_empty_env(key: &str) -> Option<String> {
    env::var(key)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn is_non_empty_file(path: &Path) -> bool {
    fs::metadata(path)
        .map(|m| m.is_file() && m.len() > 0)
        .unwrap_or(false)
}

fn format_bearer_header(raw: &str) -> String {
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

#[derive(Clone, Debug)]
struct CachedTokenFile {
    path: PathBuf,
    modified: Option<SystemTime>,
    len: u64,
    header: MetadataValue<Ascii>,
    raw_header: String,
}

/// Fail-closed credential interceptor reusing `jj-client-common::auth` with automatic mtime-aware
/// reload for rotated Kubernetes ServiceAccount token files.
#[derive(Clone, Debug)]
pub struct JjAuthInterceptor {
    token_file: Option<PathBuf>,
    cached: Arc<Mutex<Option<CachedTokenFile>>>,
}

impl JjAuthInterceptor {
    pub fn new(token_file: Option<PathBuf>) -> Self {
        Self {
            token_file,
            cached: Arc::new(Mutex::new(None)),
        }
    }

    /// Resolves the `Authorization` header string for requests that attach headers directly
    /// (such as `jj-cache` Unix-socket reads).
    pub fn resolve_bearer_header(&self) -> Result<Option<String>, Status> {
        let candidate_file = self
            .token_file
            .clone()
            .or_else(|| non_empty_env("JJ_SERVER_TOKEN_FILE").map(PathBuf::from));
        if let Some(path) = candidate_file {
            return self.load_token_file(&path).map(|(_, raw)| Some(raw));
        }
        if let Some(hdr) = resolve_actor_bearer_header() {
            return Ok(Some(hdr));
        }
        let projected = PathBuf::from(DEFAULT_K8S_PROJECTED_TOKEN_PATH);
        if is_non_empty_file(&projected) {
            return self.load_token_file(&projected).map(|(_, raw)| Some(raw));
        }
        Ok(None)
    }

    fn load_token_file(&self, path: &Path) -> Result<(MetadataValue<Ascii>, String), Status> {
        let meta = fs::metadata(path).map_err(|e| {
            Status::unauthenticated(format!("read bearer token file {}: {e}", path.display()))
        })?;
        let modified = meta.modified().ok();
        let len = meta.len();
        if let Some(cached) = self.cached.lock().as_ref() {
            if cached.path == path && cached.modified == modified && cached.len == len {
                return Ok((cached.header.clone(), cached.raw_header.clone()));
            }
        }
        let raw = fs::read_to_string(path).map_err(|e| {
            Status::unauthenticated(format!("read bearer token file {}: {e}", path.display()))
        })?;
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(Status::unauthenticated(format!(
                "bearer token file {} is empty",
                path.display()
            )));
        }
        let header_str = format_bearer_header(trimmed);
        let val = MetadataValue::try_from(header_str.as_str()).map_err(|_| {
            Status::invalid_argument(format!(
                "bearer token file {} contains invalid HTTP header bytes",
                path.display()
            ))
        })?;
        *self.cached.lock() = Some(CachedTokenFile {
            path: path.to_path_buf(),
            modified,
            len,
            header: val.clone(),
            raw_header: header_str.clone(),
        });
        Ok((val, header_str))
    }
}

impl Interceptor for JjAuthInterceptor {
    fn call(&mut self, mut req: Request<()>) -> Result<Request<()>, Status> {
        if !req.metadata().contains_key(COMMIT_TOKEN_HEADER) {
            if let Some(commit_tok) = resolve_commit_token() {
                let val = MetadataValue::try_from(commit_tok).map_err(|_| {
                    Status::invalid_argument(
                        "JJ_SERVER_COMMIT_TOKEN contains invalid metadata bytes",
                    )
                })?;
                req.metadata_mut().insert(COMMIT_TOKEN_HEADER, val);
            }
        }

        if !req.metadata().contains_key("authorization") {
            let explicit_file = self
                .token_file
                .clone()
                .or_else(|| non_empty_env("JJ_SERVER_TOKEN_FILE").map(PathBuf::from));
            if let Some(path) = explicit_file {
                let (val, _) = self.load_token_file(&path)?;
                req.metadata_mut().insert("authorization", val);
                return Ok(req);
            }
            if resolve_actor_bearer_header().is_some() {
                return auth_interceptor(req);
            }
            let projected = PathBuf::from(DEFAULT_K8S_PROJECTED_TOKEN_PATH);
            if is_non_empty_file(&projected) {
                let (val, _) = self.load_token_file(&projected)?;
                req.metadata_mut().insert("authorization", val);
                return Ok(req);
            }
        }

        // Delegates to shared jj-client-common fail-closed logic (accepts commit-scoped tokens
        // when present and returns UNAUTHENTICATED when no credentials are configured).
        auth_interceptor(req)
    }
}

pub type AuthedService = InterceptedService<Channel, JjAuthInterceptor>;

/// Shared background Tokio runtime used to execute tonic gRPC futures when `jj-cli`'s
/// `CliRunner::run()` polls futures on `pollster` (outside a Tokio reactor).
pub fn tokio_handle() -> &'static tokio::runtime::Handle {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .thread_name("jj-server-rpc")
            .build()
            .expect("initialize tokio runtime for jj gRPC")
    })
    .handle()
}

/// Runs a `Send + 'static` future inside a Tokio reactor, whether the caller is already inside
/// Tokio (e.g., `#[tokio::test]`) or inside `pollster::block_on` (`jj-cli`).
pub async fn run_on_tokio<F, T>(fut: F) -> T
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    if tokio::runtime::Handle::try_current().is_ok() {
        fut.await
    } else {
        tokio_handle()
            .spawn(fut)
            .await
            .expect("jj gRPC task panicked")
    }
}

pub fn install_rustls_provider() {
    static INIT: OnceLock<()> = OnceLock::new();
    INIT.get_or_init(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

/// Maximum retries on transient transport/availability failures (6 total attempts: 1 initial + 5
/// retries with `50ms..1600ms` jittered exponential backoff).
pub const TRANSIENT_MAX_RETRIES: u32 = 5;
pub(crate) const TRANSIENT_BACKOFF_BASE_MS: u64 = 50;
pub(crate) const TRANSIENT_BACKOFF_MAX_MS: u64 = 1600;

/// Computes bounded exponential backoff with jitter in `[exp, min(2 * exp, max_ms)]` for a
/// caller-supplied unit sample in `[0.0, 1.0]`.
pub(crate) fn jitter_backoff_with_sample(
    attempt: u32,
    base_ms: u64,
    max_ms: u64,
    unit_sample: f64,
) -> Duration {
    let sample = if unit_sample.is_nan() {
        0.0
    } else {
        unit_sample.clamp(0.0, 1.0)
    };
    let low = base_ms.saturating_mul(1u64 << attempt.min(10)).min(max_ms);
    let high = low.saturating_mul(2).min(max_ms);
    let span = high.saturating_sub(low);
    let delay_ms = low
        .saturating_add(((span as f64) * sample).round() as u64)
        .min(max_ms);
    Duration::from_millis(delay_ms)
}

pub(crate) fn next_jitter_sample() -> f64 {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);
    let pid = u64::from(std::process::id());
    // SplitMix64 mixing so concurrent pods/threads de-synchronize retries without extra deps.
    let mut z = nanos ^ pid.rotate_left(21) ^ seq.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^= z >> 31;
    ((z >> 11) as f64) / ((1u64 << 53) as f64)
}

#[derive(Debug)]
struct SharedChannelEntry {
    endpoint: Endpoint,
    state: RwLock<(u64, Channel)>,
}

impl SharedChannelEntry {
    fn new(endpoint: Endpoint) -> Self {
        // Always spawn the pooled channel's background driver onto the process-lifetime runtime so
        // dropping a caller's transient Tokio runtime cannot wedge entries in `CHANNELS`.
        let _guard = tokio_handle().enter();
        let channel = endpoint.connect_lazy();
        Self {
            endpoint,
            state: RwLock::new((0, channel)),
        }
    }

    fn current(&self) -> (u64, Channel) {
        let guard = self.state.read();
        (guard.0, guard.1.clone())
    }

    fn generation(&self) -> u64 {
        self.state.read().0
    }

    /// Single-flight generation CAS: evicts a broken cached HTTP/2 channel and creates a fresh
    /// TCP/HTTP2 `Channel` at most once per `failed_gen`.
    fn reconnect_if_stale(&self, failed_gen: u64) -> u64 {
        let mut guard = self.state.write();
        if guard.0 == failed_gen {
            let _guard = tokio_handle().enter();
            let fresh = self.endpoint.connect_lazy();
            let next_gen = failed_gen.wrapping_add(1);
            *guard = (next_gen, fresh);
            next_gen
        } else {
            guard.0
        }
    }
}

/// Fixed HTTP/2 per-stream and connection receive windows (4 MiB / 16 MiB) replacing tonic's
/// 64 KiB adaptive-window initial floor so 32-way merge `ReadTree`/`ReadFile` bursts do not
/// fragment responses into excessive DATA frames (`GOAWAY(ENHANCE_YOUR_CALM)`).
const HTTP2_INITIAL_STREAM_WINDOW_BYTES: u32 = 4 * 1024 * 1024;
const HTTP2_INITIAL_CONNECTION_WINDOW_BYTES: u32 = 16 * 1024 * 1024;

fn build_endpoint(endpoint_url: &str, ca_cert: Option<&Path>) -> Result<Endpoint> {
    install_rustls_provider();
    let normalized = endpoint_url.trim().to_string();
    let mut endpoint = Endpoint::from_shared(normalized.clone())
        .with_context(|| format!("invalid gRPC endpoint URL {normalized:?}"))?
        .connect_timeout(Duration::from_secs(5))
        .tcp_nodelay(true)
        .tcp_keepalive(Some(Duration::from_secs(10)))
        .http2_keep_alive_interval(Duration::from_secs(10))
        .keep_alive_timeout(Duration::from_secs(20))
        .keep_alive_while_idle(true)
        .initial_stream_window_size(Some(HTTP2_INITIAL_STREAM_WINDOW_BYTES))
        .initial_connection_window_size(Some(HTTP2_INITIAL_CONNECTION_WINDOW_BYTES));

    if normalized.starts_with("https://") {
        let mut tls = ClientTlsConfig::new().with_webpki_roots();
        if let Some(ca_path) = ca_cert {
            let pem = fs::read(ca_path)
                .with_context(|| format!("read TLS CA bundle {}", ca_path.display()))?;
            tls = tls.ca_certificate(Certificate::from_pem(pem));
        }
        endpoint = endpoint
            .tls_config(tls)
            .context("configure tonic rustls TLS")?;
    }
    Ok(endpoint)
}

fn shared_channel_entry(
    endpoint_url: &str,
    ca_cert: Option<&Path>,
) -> Result<Arc<SharedChannelEntry>> {
    type ChannelCache = Mutex<HashMap<(String, Option<PathBuf>), Arc<SharedChannelEntry>>>;
    static CHANNELS: OnceLock<ChannelCache> = OnceLock::new();
    let map_lock = CHANNELS.get_or_init(|| Mutex::new(HashMap::new()));

    let normalized = endpoint_url.trim().to_string();
    let key = (normalized.clone(), ca_cert.map(Path::to_path_buf));
    if let Some(entry) = map_lock.lock().get(&key).cloned() {
        return Ok(entry);
    }

    let endpoint = build_endpoint(&normalized, ca_cert)?;
    let entry = Arc::new(SharedChannelEntry::new(endpoint));
    let mut guard = map_lock.lock();
    Ok(guard.entry(key).or_insert(entry).clone())
}

/// Shared lazy HTTP/2 gRPC channel pool keyed by `(endpoint_url, ca_cert_path)`.
pub fn shared_channel(endpoint_url: &str, ca_cert: Option<&Path>) -> Result<Channel> {
    Ok(shared_channel_entry(endpoint_url, ca_cert)?.current().1)
}

/// Bundle of generation-tagged tonic channel pool + fail-closed auth interceptor for a single
/// jj-server repo.
#[derive(Clone, Debug)]
pub struct JjServerRpcClients {
    channel: Arc<SharedChannelEntry>,
    interceptor: JjAuthInterceptor,
    max_message_bytes: usize,
}

impl JjServerRpcClients {
    pub fn from_config(cfg: &JjRepoConfig) -> Result<Self> {
        let endpoint = cfg.effective_endpoint();
        Self::from_endpoint(&endpoint, cfg)
    }

    pub fn from_endpoint(endpoint_url: &str, cfg: &JjRepoConfig) -> Result<Self> {
        let ca_cert = cfg.effective_ca_cert();
        let channel = shared_channel_entry(endpoint_url, ca_cert.as_deref())?;
        let interceptor = JjAuthInterceptor::new(cfg.effective_token_file());
        Ok(Self {
            channel,
            interceptor,
            max_message_bytes: max_grpc_message_bytes(),
        })
    }

    pub fn raw_channel(&self) -> Channel {
        self.channel.current().1
    }

    pub fn channel_generation(&self) -> u64 {
        self.channel.generation()
    }

    /// Evicts the cached HTTP/2 channel and dials a fresh lazy channel once per `failed_gen`.
    pub fn reconnect_if_stale(&self, failed_gen: u64) -> u64 {
        self.channel.reconnect_if_stale(failed_gen)
    }

    pub fn interceptor(&self) -> &JjAuthInterceptor {
        &self.interceptor
    }

    pub fn max_message_bytes(&self) -> usize {
        self.max_message_bytes
    }

    fn authed(&self) -> AuthedService {
        InterceptedService::new(self.raw_channel(), self.interceptor.clone())
    }

    pub fn backend(&self) -> BackendServiceClient<AuthedService> {
        BackendServiceClient::new(self.authed())
            .max_decoding_message_size(self.max_message_bytes)
            .max_encoding_message_size(self.max_message_bytes)
    }

    pub fn op_store(&self) -> OpStoreServiceClient<AuthedService> {
        OpStoreServiceClient::new(self.authed())
            .max_decoding_message_size(self.max_message_bytes)
            .max_encoding_message_size(self.max_message_bytes)
    }

    pub fn store_ext(&self) -> StoreExtClient<AuthedService> {
        StoreExtClient::new(self.authed())
            .max_decoding_message_size(self.max_message_bytes)
            .max_encoding_message_size(self.max_message_bytes)
    }

    pub fn builds(&self) -> BuildsClient<AuthedService> {
        BuildsClient::new(self.authed())
            .max_decoding_message_size(self.max_message_bytes)
            .max_encoding_message_size(self.max_message_bytes)
    }

    pub fn builds_for_endpoint(
        endpoint_url: &str,
        cfg: &JjRepoConfig,
    ) -> Result<BuildsClient<AuthedService>> {
        Ok(Self::from_endpoint(endpoint_url, cfg)?.builds())
    }

    /// Retries idempotent gRPC calls on transient transport/availability errors up to 6 total
    /// attempts (`50ms..1600ms` jittered exponential backoff), evicting and replacing the cached
    /// HTTP/2 `Channel` once per generation so retries open a fresh TCP connection instead of
    /// slamming a dead gVisor pipe.
    pub async fn retry_transient<F, Fut, T>(&self, mut op: F) -> Result<T, Status>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, Status>>,
    {
        let mut attempt = 0u32;
        loop {
            let gen = self.channel_generation();
            match op().await {
                Ok(val) => return Ok(val),
                Err(status)
                    if is_transient_transport_status(&status)
                        && attempt < TRANSIENT_MAX_RETRIES =>
                {
                    let new_gen = self.reconnect_if_stale(gen);
                    let delay = jitter_backoff_with_sample(
                        attempt,
                        TRANSIENT_BACKOFF_BASE_MS,
                        TRANSIENT_BACKOFF_MAX_MS,
                        next_jitter_sample(),
                    );
                    debug!(
                        attempt = attempt + 1,
                        max_retries = TRANSIENT_MAX_RETRIES,
                        failed_gen = gen,
                        new_gen,
                        delay_ms = delay.as_millis() as u64,
                        code = ?status.code(),
                        reason = %status.message(),
                        "retrying gRPC call on refreshed HTTP/2 channel after transient transport error"
                    );
                    attempt += 1;
                    tokio::time::sleep(delay).await;
                }
                Err(status) => return Err(status),
            }
        }
    }
}

/// Returns `true` when `msg` matches a transient HTTP/2 or TCP transport error emitted by tonic /
/// hyper / h2 (such as broken pipe, connection reset, or closed stream under gVisor netstack).
fn is_transient_transport_message(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    const PATTERNS: &[&str] = &[
        "transport error",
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

/// Returns `true` when `msg` matches an HTTP/2 protocol-level flow-control / calm error
/// (`GOAWAY(ENHANCE_YOUR_CALM)` / `too_many_data_frames`) that tonic surfaces as
/// `Code::ResourceExhausted`, distinct from application quota or rate-limit errors.
fn is_http2_calm_message(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    const PATTERNS: &[&str] = &[
        "h2 protocol error",
        "http2 error",
        "too_many_data_frames",
        "enhance_your_calm",
    ];
    PATTERNS.iter().any(|pat| lower.contains(pat))
}

/// Classifies whether a gRPC `Status` represents a transient transport/availability error that is
/// safe to retry on idempotent calls.
///
/// Strictly scoped to:
/// - `Code::Unavailable`,
/// - `Code::Unknown` whose message or error-source chain indicates a tonic/hyper/h2 transport
///   failure (broken pipe, connection reset, closed stream),
/// - `Code::Cancelled` ONLY when `std::error::Error::source()` carries a tonic/hyper transport
///   error (e.g. `hyper::Error(Canceled, "connection closed")` on sibling HTTP/2 streams when a
///   shared pipe breaks mid-flight; explicit caller/server `Status::cancelled(...)` with no
///   transport source returns `false`), and
/// - `Code::ResourceExhausted` ONLY when the message or `std::error::Error::source()` chain
///   matches HTTP/2 protocol calm errors (`h2 protocol error`, `http2 error`,
///   `too_many_data_frames`, `enhance_your_calm`; application quota/rate-limit errors always
///   return `false`).
///
/// Application, semantic, quota, and auth errors (`PermissionDenied`, `Unauthenticated`,
/// `InvalidArgument`, `NotFound`, `Internal`, or non-transport
/// `Unknown`/`Cancelled`/`ResourceExhausted`) always return `false`.
pub fn is_transient_transport_status(status: &Status) -> bool {
    let has_source_matching = |pred: fn(&str) -> bool| {
        let mut src = std::error::Error::source(status);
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
                || has_source_matching(is_transient_transport_message)
        }
        Code::Cancelled => has_source_matching(is_transient_transport_message),
        Code::ResourceExhausted => {
            is_http2_calm_message(status.message()) || has_source_matching(is_http2_calm_message)
        }
        _ => false,
    }
}

async fn retry_unavailable_with<F, Fut, T, S, SFut>(mut op: F, mut sleep_fn: S) -> Result<T, Status>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, Status>>,
    S: FnMut(Duration) -> SFut,
    SFut: Future<Output = ()>,
{
    let mut attempt = 0u32;
    loop {
        match op().await {
            Ok(val) => return Ok(val),
            Err(status)
                if is_transient_transport_status(&status) && attempt < TRANSIENT_MAX_RETRIES =>
            {
                let delay = jitter_backoff_with_sample(
                    attempt,
                    TRANSIENT_BACKOFF_BASE_MS,
                    TRANSIENT_BACKOFF_MAX_MS,
                    next_jitter_sample(),
                );
                attempt += 1;
                sleep_fn(delay).await;
            }
            Err(status) => return Err(status),
        }
    }
}

/// Retries idempotent gRPC calls on transient `Code::Unavailable` and tonic HTTP/2 transport
/// `Code::Unknown` errors (broken pipe, connection reset, stream closed) up to 6 total attempts
/// with `50ms..1600ms` jittered exponential backoff.
pub async fn retry_unavailable<F, Fut, T>(op: F) -> Result<T, Status>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, Status>>,
{
    retry_unavailable_with(op, tokio::time::sleep).await
}

pub fn request_with_expected_digest<T>(
    payload: T,
    expected_digest: &[u8],
) -> Result<Request<T>, Status> {
    let mut req = Request::new(payload);
    let hex_str = hex::encode(expected_digest);
    let val = MetadataValue::try_from(hex_str.as_str()).map_err(|_| {
        Status::invalid_argument(format!("invalid expected digest header {hex_str:?}"))
    })?;
    req.metadata_mut().insert(EXPECTED_DIGEST_HEADER, val);
    Ok(req)
}

#[cfg(test)]
mod tests {
    use tempfile::Builder;

    use super::*;

    fn scratch_dir(prefix: &str) -> tempfile::TempDir {
        let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let candidate = env::temp_dir();
        let base = if candidate.is_absolute() && !candidate.starts_with(&manifest_dir) {
            candidate
        } else {
            PathBuf::from("/tmp")
        };
        fs::create_dir_all(&base).expect("create test scratch dir");
        Builder::new()
            .prefix(prefix)
            .tempdir_in(base)
            .expect("tempdir")
    }

    #[test]
    fn jj_lite_workspace_marker_is_rejected_with_recovery_hint() {
        let tmp = scratch_dir("jj-iso-");
        let jj_dir = tmp.path().join(".jj");
        fs::create_dir_all(jj_dir.join("repo/store")).unwrap();
        fs::write(jj_dir.join("jj-server.json"), b"{}").unwrap();

        let err = reject_jj_lite_workspace_marker(tmp.path()).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("jj-server.json"), "unexpected err: {msg}");
        assert!(
            msg.contains("jj workspace update-stale"),
            "missing hint: {msg}"
        );

        let nested = tmp.path().join("a/b/c");
        fs::create_dir_all(&nested).unwrap();
        assert_eq!(
            find_jj_lite_workspace_marker(&nested),
            Some(tmp.path().to_path_buf())
        );

        let load_err = JjRepoConfig::load_for_store_dir(&jj_dir.join("repo/store")).unwrap_err();
        assert!(load_err.to_string().contains("jj workspace update-stale"));
    }

    #[test]
    fn jj_repo_config_roundtrip_and_sibling_discovery() {
        let tmp = scratch_dir("jj-cfg-");
        let repo_dir = tmp.path().join(".jj/repo");
        let store_dir = repo_dir.join("store");
        let op_store_dir = repo_dir.join("op_store");
        let op_heads_dir = repo_dir.join("op_heads");
        fs::create_dir_all(&op_store_dir).unwrap();
        fs::create_dir_all(&op_heads_dir).unwrap();

        let cfg = JjRepoConfig {
            endpoint: "http://127.0.0.1:50051".into(),
            project_id: "demo-workload".into(),
            repo_id: "demo-workload-jj-1".into(),
            object_format: ObjectHashFormat::Sha1,
            cache_socket: Some("/run/jj-cache/cache.sock".into()),
            token_file: None,
            ca_cert: None,
        };
        cfg.save_to_store_dir(&store_dir).unwrap();

        assert_eq!(find_jj_lite_workspace_marker(tmp.path()), None);
        assert_eq!(JjRepoConfig::load_for_store_dir(&store_dir).unwrap(), cfg);
        assert_eq!(
            JjRepoConfig::load_for_store_dir(&op_store_dir).unwrap(),
            cfg
        );
        assert_eq!(
            JjRepoConfig::load_for_store_dir(&op_heads_dir).unwrap(),
            cfg
        );
    }

    #[test]
    fn git_blob_hash_matches_canonical_sha1_and_sha256() {
        assert_eq!(
            hex::encode(ObjectHashFormat::Sha1.git_blob_hash(b"hello world\n")),
            "3b18e512dba79e4c8300dd08aeb37f8e728b8dad"
        );
        assert_eq!(ObjectHashFormat::Sha256.git_blob_hash(b"").len(), 32);
        assert_eq!(
            hex::encode(ObjectHashFormat::Sha1.empty_tree_id_bytes()),
            "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
        );
        assert_eq!(
            hex::encode(ObjectHashFormat::Sha256.empty_tree_id_bytes()),
            "6ef19b41225c5369f1c104d45d8d85efa9b057b53b14b4b9b939dd74decc5321"
        );
    }

    #[test]
    fn token_file_reloads_and_normalizes_bearer_prefix() {
        let tmp = scratch_dir("jj-tok-");
        let tok_path = tmp.path().join("token");
        fs::write(&tok_path, "  jwt-first\n").unwrap();

        let mut interceptor = JjAuthInterceptor::new(Some(tok_path.clone()));
        let req1 = interceptor.call(Request::new(())).unwrap();
        assert_eq!(
            req1.metadata()
                .get("authorization")
                .and_then(|v| v.to_str().ok()),
            Some("Bearer jwt-first")
        );

        fs::write(&tok_path, "Bearer jwt-rotated-longer\n").unwrap();
        let req2 = interceptor.call(Request::new(())).unwrap();
        assert_eq!(
            req2.metadata()
                .get("authorization")
                .and_then(|v| v.to_str().ok()),
            Some("Bearer jwt-rotated-longer")
        );
    }

    #[test]
    fn is_transient_transport_status_matches_only_unavailable_and_unknown_transport_errors() {
        assert!(is_transient_transport_status(&Status::unavailable(
            "upstream unavailable"
        )));
        assert!(is_transient_transport_status(&Status::unknown(
            "transport error"
        )));
        assert!(is_transient_transport_status(&Status::unknown(
            "stream closed because of a broken pipe"
        )));
        assert!(is_transient_transport_status(&Status::unknown(
            "connection reset by peer"
        )));
        assert!(is_transient_transport_status(&Status::unknown(
            "h2 protocol error: GOAWAY"
        )));
        assert!(is_transient_transport_status(&Status::resource_exhausted(
            "h2 protocol error: http2 error: detected excessive load (too_many_data_frames)"
        )));
        assert!(is_transient_transport_status(&Status::resource_exhausted(
            "ENHANCE_YOUR_CALM"
        )));

        // Never retry opaque app/quota errors or auth/semantic errors even if message mentions transport.
        assert!(!is_transient_transport_status(&Status::resource_exhausted(
            "quota exceeded"
        )));
        assert!(!is_transient_transport_status(&Status::resource_exhausted(
            "rate limit exceeded"
        )));
        assert!(!is_transient_transport_status(&Status::resource_exhausted(
            "transport error"
        )));
        assert!(!is_transient_transport_status(&Status::unknown(
            "application failure"
        )));
        assert!(!is_transient_transport_status(&Status::cancelled(
            "caller canceled"
        )));
        assert!(!is_transient_transport_status(&Status::cancelled(
            "connection closed"
        )));
        assert!(!is_transient_transport_status(&Status::permission_denied(
            "transport error"
        )));
        assert!(!is_transient_transport_status(&Status::unauthenticated(
            "connection reset"
        )));
        assert!(!is_transient_transport_status(&Status::invalid_argument(
            "broken pipe"
        )));
        assert!(!is_transient_transport_status(&Status::not_found(
            "transport error"
        )));
        assert!(!is_transient_transport_status(&Status::internal(
            "transport error"
        )));
    }

    #[tokio::test]
    async fn retry_unavailable_retries_unknown_transport_and_rejects_app_and_auth_errors() {
        let mut transport_calls = 0u32;
        let mut sleeps = Vec::new();
        let recovered = retry_unavailable_with(
            || {
                transport_calls += 1;
                let n = transport_calls;
                async move {
                    if n <= 2 {
                        Err(Status::unknown("transport error"))
                    } else {
                        Ok("recovered")
                    }
                }
            },
            |d| {
                sleeps.push(d);
                async {}
            },
        )
        .await
        .expect("transient Unknown transport error must recover via retry");
        assert_eq!(recovered, "recovered");
        assert_eq!(transport_calls, 3);
        assert_eq!(sleeps.len(), 2);
        assert!(sleeps[0] >= Duration::from_millis(50) && sleeps[0] <= Duration::from_millis(100));
        assert!(sleeps[1] >= Duration::from_millis(100) && sleeps[1] <= Duration::from_millis(200));

        // Exhausting transient retries executes exactly 1 + TRANSIENT_MAX_RETRIES (6) attempts.
        let mut exhausted_calls = 0u32;
        let mut exhausted_sleeps = Vec::new();
        let exhausted: Result<(), Status> = retry_unavailable_with(
            || {
                exhausted_calls += 1;
                async { Err(Status::unavailable("tcp connect error")) }
            },
            |d| {
                exhausted_sleeps.push(d);
                async {}
            },
        )
        .await;
        assert_eq!(exhausted.unwrap_err().code(), Code::Unavailable);
        assert_eq!(exhausted_calls, 1 + TRANSIENT_MAX_RETRIES);
        assert_eq!(exhausted_sleeps.len(), TRANSIENT_MAX_RETRIES as usize);
        assert!(
            exhausted_sleeps.last().unwrap() <= &Duration::from_millis(TRANSIENT_BACKOFF_MAX_MS)
        );

        let mut app_calls = 0u32;
        let app_err: Result<(), Status> = retry_unavailable_with(
            || {
                app_calls += 1;
                async { Err(Status::unknown("opaque application panic")) }
            },
            |_| async {},
        )
        .await;
        assert_eq!(app_calls, 1);
        assert_eq!(app_err.unwrap_err().code(), Code::Unknown);

        let mut auth_calls = 0u32;
        let auth_err: Result<(), Status> = retry_unavailable_with(
            || {
                auth_calls += 1;
                async { Err(Status::permission_denied("transport error")) }
            },
            |_| async {},
        )
        .await;
        assert_eq!(auth_calls, 1);
        assert_eq!(auth_err.unwrap_err().code(), Code::PermissionDenied);

        let mut calm_calls = 0u32;
        let calm_recovered = retry_unavailable_with(
            || {
                calm_calls += 1;
                let n = calm_calls;
                async move {
                    if n == 1 {
                        Err(Status::resource_exhausted(
                            "h2 protocol error: http2 error: too_many_data_frames",
                        ))
                    } else {
                        Ok("reconnected")
                    }
                }
            },
            |_| async {},
        )
        .await
        .expect("HTTP/2 ENHANCE_YOUR_CALM ResourceExhausted must retry");
        assert_eq!(calm_recovered, "reconnected");
        assert_eq!(calm_calls, 2);

        let mut quota_calls = 0u32;
        let quota_err: Result<(), Status> = retry_unavailable_with(
            || {
                quota_calls += 1;
                async { Err(Status::resource_exhausted("quota exceeded")) }
            },
            |_| async {},
        )
        .await;
        assert_eq!(quota_calls, 1);
        assert_eq!(quota_err.unwrap_err().code(), Code::ResourceExhausted);
    }
}
