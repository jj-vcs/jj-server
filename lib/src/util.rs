// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Shared Tokio runtime bridge, pooled HTTP/2 gRPC channel cache, and client
//! configuration loader for `jj-server-lib`.
//!
//! # Authority and Crash-Safety Ordering
//! Repository connection configuration (`server_url` and `repo_id`) is persisted in
//! `.jj/repo/store/config.toml` only after remote registration or existence verification
//! succeeds.
//!
//! # Concurrency and Merge Invariants
//! [`SHARED_RUNTIME`] hosts a single process-wide multi-thread Tokio reactor, and
//! [`CHANNEL_POOL`] caches one multiplexed HTTP/2 [`Channel`] per target endpoint for
//! calls running inside [`SHARED_RUNTIME`] so concurrent `Backend`, `OpStore`, and
//! `OpHeadsStore` calls pipeline without spawning per-RPC OS threads, repeating TCP/TLS
//! handshakes, or leaking dead channels from short-lived caller runtimes.
//!
//! # Cross-Process and RPC Boundaries
//! Publish RPCs go through [`send_publish`], with a deadline: after `DEADLINE_EXCEEDED`,
//! whether the operation became a head is unknown, and callers read the heads again.
//! Uploads that change no head go through [`send_upload`], with a deadline that grows with
//! the request, or [`send_upload_stream`], which fails once the stream stops moving; both
//! tell the client's own timeout from the server's answer ([`UploadOutcome`]).
//! [`run_on_tokio`] bridges `jj_lib`'s executor-agnostic async traits onto
//! [`SHARED_RUNTIME`] via non-blocking `JoinHandle` awaits, while [`run_async`] bridges
//! synchronous initialization entry points safely from any thread context.
//! [`attach_bearer_token`] resolves `JJ_SERVER_CLIENT_AUTH_TOKEN_FILE` (fail-closed,
//! symlink-following, 5s TTL cache) ahead of `JJ_SERVER_CLIENT_AUTH_TOKEN`.

use std::collections::HashMap;
use std::ffi::{OsStr, OsString};
use std::fs;
use std::future::Future;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, Once, OnceLock};
use std::time::{Duration, Instant};

use futures::stream::Stream;
use jj_server_common::backend::backend_service_client::BackendServiceClient;
use jj_server_common::op_store::op_store_service_client::OpStoreServiceClient;
use jj_server_common::workspace::workspace_service_client::WorkspaceServiceClient;
use tonic::metadata::MetadataValue;
use tonic::service::Interceptor;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tonic::{Request, Status};
use tower::util::MapErr;
use tracing::Instrument as _;

use crate::daemon_client::{
    DAEMON_SECRET_HEADER, UPSTREAM_HEADER, connect_or_spawn_daemon, is_daemon_enabled,
    mark_daemon_unavailable,
};

#[derive(Clone, Debug, Default)]
pub struct ClientInterceptor {
    daemon_upstream: Option<MetadataValue<tonic::metadata::Ascii>>,
    daemon_secret: Option<MetadataValue<tonic::metadata::Ascii>>,
}

impl ClientInterceptor {
    pub fn direct() -> Self {
        Self {
            daemon_upstream: None,
            daemon_secret: None,
        }
    }

    pub fn via_daemon_with_secret(
        upstream_url: &str,
        secret: Option<&str>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let val = MetadataValue::try_from(upstream_url)?;
        let daemon_secret = match secret {
            Some(s) if !s.is_empty() => {
                let mut sv = MetadataValue::try_from(s)?;
                sv.set_sensitive(true);
                Some(sv)
            }
            _ => None,
        };
        Ok(Self {
            daemon_upstream: Some(val),
            daemon_secret,
        })
    }
}

impl Interceptor for ClientInterceptor {
    fn call(&mut self, mut req: Request<()>) -> Result<Request<()>, Status> {
        if let Some(up) = &self.daemon_upstream {
            req.metadata_mut().insert(UPSTREAM_HEADER, up.clone());
            req.metadata_mut().insert(
                jj_server_common::DAEMON_WIRE_VERSION_HEADER,
                MetadataValue::from_static(jj_server_common::DAEMON_WIRE_VERSION_STR),
            );
        }
        if let Some(secret) = &self.daemon_secret {
            req.metadata_mut()
                .insert(DAEMON_SECRET_HEADER, secret.clone());
        }
        jj_server_common::telemetry::inject_current_context(req.metadata_mut());
        attach_bearer_token(req)
    }
}

/// The channel under a client. A call on a jj-server-daemon route that fails before its response
/// arrives, other than by its own deadline, marks the daemon unavailable for this process, as
/// [`read_with_direct_retry`] does for a read: a failed write is not retried, but the RPCs after
/// it go directly instead of waiting on a daemon that stopped. A failure after the response
/// headers is not seen here.
pub type RoutedChannel = MapErr<Channel, fn(tonic::transport::Error) -> tonic::transport::Error>;

pub type AuthBackendClient =
    BackendServiceClient<InterceptedService<RoutedChannel, ClientInterceptor>>;
pub type AuthOpStoreClient =
    OpStoreServiceClient<InterceptedService<RoutedChannel, ClientInterceptor>>;
pub type AuthWorkspaceClient =
    WorkspaceServiceClient<InterceptedService<RoutedChannel, ClientInterceptor>>;

fn mark_daemon_unavailable_on_error(err: tonic::transport::Error) -> tonic::transport::Error {
    // The call's own request budget (`grpc-timeout`) elapsed, which says nothing about the
    // daemon.
    let deadline = std::iter::successors(std::error::Error::source(&err), |e| e.source())
        .any(|e| e.is::<tonic::TimeoutExpired>());
    // This client reset the stream itself, as when its request body fails to encode (a message
    // over the size limit), which says nothing about the daemon either.
    let local_reset = std::iter::successors(std::error::Error::source(&err), |e| e.source())
        .filter_map(|e| e.downcast_ref::<h2::Error>())
        .any(|e| e.is_reset() && !e.is_remote() && !e.is_library());
    if !deadline && !local_reset {
        tracing::debug!("RPC through jj-server-daemon failed ({err}); routing directly");
        mark_daemon_unavailable();
    }
    err
}

static SHARED_RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();

fn shared_runtime() -> &'static tokio::runtime::Runtime {
    SHARED_RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .thread_name("jj-server-client")
            .enable_all()
            .build()
            .expect("shared JJ Server Tokio runtime should initialize")
    })
}

pub(crate) fn is_on_shared_runtime() -> bool {
    let Some(shared) = SHARED_RUNTIME.get() else {
        return false;
    };
    tokio::runtime::Handle::try_current()
        .ok()
        .is_some_and(|handle| handle.id() == shared.handle().id())
}

pub(crate) fn spawn_on_shared_runtime<Fut>(fut: Fut) -> tokio::task::JoinHandle<Fut::Output>
where
    Fut: Future + Send + 'static,
    Fut::Output: Send + 'static,
{
    shared_runtime().spawn(fut)
}

static CHANNEL_POOL: LazyLock<Mutex<HashMap<String, Channel>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

static RUSTLS_PROVIDER_INIT: Once = Once::new();

fn ensure_rustls_crypto_provider() {
    RUSTLS_PROVIDER_INIT.call_once(|| {
        // Workspace feature unification can enable both `ring` and `aws_lc_rs` on rustls 0.23,
        // causing `ClientConfig::builder()` inside tonic to panic without an explicit default.
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

const MAX_TOKEN_FILE_BYTES: u64 = 64 * 1024;
const TOKEN_FILE_CACHE_TTL: Duration = Duration::from_secs(5);

struct CachedTokenFile {
    path: OsString,
    loaded_at: Instant,
    header_val: MetadataValue<tonic::metadata::Ascii>,
}

struct TokenFileCache {
    entry: Mutex<Option<CachedTokenFile>>,
}

impl TokenFileCache {
    fn new() -> Self {
        Self {
            entry: Mutex::new(None),
        }
    }

    fn get(
        &self,
        path: &OsStr,
        now: Instant,
        ttl: Duration,
    ) -> Option<MetadataValue<tonic::metadata::Ascii>> {
        let guard = self
            .entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = guard.as_ref()?;
        if entry.path.as_os_str() != path {
            return None;
        }
        let age = now.checked_duration_since(entry.loaded_at)?;
        (age < ttl).then(|| entry.header_val.clone())
    }

    fn put(
        &self,
        path: OsString,
        loaded_at: Instant,
        header_val: MetadataValue<tonic::metadata::Ascii>,
    ) {
        let mut guard = self
            .entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(existing) = guard.as_ref()
            && existing.path == path
            && existing.loaded_at > loaded_at
        {
            return;
        }
        *guard = Some(CachedTokenFile {
            path,
            loaded_at,
            header_val,
        });
    }

    fn evict_if_not_newer(&self, path: &OsStr, at: Instant) {
        let mut guard = self
            .entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(existing) = guard.as_ref()
            && existing.path.as_os_str() == path
            && existing.loaded_at <= at
        {
            *guard = None;
        }
    }
}

static TOKEN_FILE_CACHE: LazyLock<TokenFileCache> = LazyLock::new(TokenFileCache::new);

fn scrub_bytes(mut bytes: Vec<u8>) {
    bytes.fill(0);
    std::hint::black_box(bytes.as_slice());
}

fn read_bearer_token_file(path: &Path) -> Result<MetadataValue<tonic::metadata::Ascii>, Status> {
    let fail = |msg: String| Status::unauthenticated(msg);
    let mut open_opts = fs::OpenOptions::new();
    open_opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        // Follow symlinks for atomic K8s projected SA volume rotations (`token -> ..data/token`);
        // `O_NONBLOCK` ensures opening a FIFO fails fast at `is_file()` instead of hanging, and
        // `O_NOCTTY` prevents acquiring a controlling terminal if pointed at a tty device.
        open_opts.custom_flags(libc::O_NONBLOCK | libc::O_NOCTTY);
    }
    let file = open_opts.open(path).map_err(|e| {
        fail(format!(
            "failed to open JJ_SERVER_CLIENT_AUTH_TOKEN_FILE '{}': {e}",
            path.display()
        ))
    })?;
    let metadata = file.metadata().map_err(|e| {
        fail(format!(
            "failed to inspect JJ_SERVER_CLIENT_AUTH_TOKEN_FILE '{}': {e}",
            path.display()
        ))
    })?;
    if !metadata.is_file() {
        return Err(fail(format!(
            "JJ_SERVER_CLIENT_AUTH_TOKEN_FILE '{}' must be a regular file",
            path.display()
        )));
    }
    let cap = usize::try_from(metadata.len().min(MAX_TOKEN_FILE_BYTES))
        .unwrap_or(0)
        .saturating_add(32);
    let mut raw_bytes = Vec::with_capacity(cap);
    if let Err(e) = file
        .take(MAX_TOKEN_FILE_BYTES + 1)
        .read_to_end(&mut raw_bytes)
    {
        scrub_bytes(raw_bytes);
        return Err(fail(format!(
            "failed to read JJ_SERVER_CLIENT_AUTH_TOKEN_FILE '{}': {e}",
            path.display()
        )));
    }
    if raw_bytes.len() as u64 > MAX_TOKEN_FILE_BYTES {
        scrub_bytes(raw_bytes);
        return Err(fail(format!(
            "JJ_SERVER_CLIENT_AUTH_TOKEN_FILE '{}' exceeds maximum size of {MAX_TOKEN_FILE_BYTES} bytes",
            path.display()
        )));
    }
    let raw_string = match String::from_utf8(raw_bytes) {
        Ok(s) => s,
        Err(utf8_err) => {
            scrub_bytes(utf8_err.into_bytes());
            return Err(fail(format!(
                "JJ_SERVER_CLIENT_AUTH_TOKEN_FILE '{}' is not valid UTF-8",
                path.display()
            )));
        }
    };
    let result = {
        let trimmed = raw_string.trim();
        if trimmed.is_empty() {
            Err(fail(format!(
                "JJ_SERVER_CLIENT_AUTH_TOKEN_FILE '{}' is empty",
                path.display()
            )))
        } else if !trimmed.bytes().all(|b| b.is_ascii_graphic()) {
            Err(fail(format!(
                "JJ_SERVER_CLIENT_AUTH_TOKEN_FILE '{}' contains invalid Bearer token characters",
                path.display()
            )))
        } else {
            let mut header_str = String::with_capacity("Bearer ".len() + trimmed.len());
            header_str.push_str("Bearer ");
            header_str.push_str(trimmed);
            let parsed = MetadataValue::try_from(header_str.as_str()).map_err(|_| {
                fail(format!(
                    "JJ_SERVER_CLIENT_AUTH_TOKEN_FILE '{}' contains invalid HTTP header bytes",
                    path.display()
                ))
            });
            scrub_bytes(header_str.into_bytes());
            parsed.map(|mut val| {
                val.set_sensitive(true);
                val
            })
        }
    };
    scrub_bytes(raw_string.into_bytes());
    result
}

pub(crate) fn attach_bearer_token_from_opt(
    mut req: Request<()>,
    raw_token: Option<&str>,
) -> Result<Request<()>, Status> {
    if let Some(token) = raw_token {
        let trimmed = token.trim();
        if !trimmed.is_empty() {
            let mut header_val =
                MetadataValue::try_from(format!("Bearer {trimmed}")).map_err(|e| {
                    Status::invalid_argument(format!("invalid JJ_SERVER_CLIENT_AUTH_TOKEN: {e}"))
                })?;
            header_val.set_sensitive(true);
            req.metadata_mut().insert("authorization", header_val);
        }
    }
    Ok(req)
}

fn attach_bearer_token_with<F>(
    mut req: Request<()>,
    token_file_env: Option<&OsStr>,
    get_token_env: F,
    cache: &TokenFileCache,
    now: Instant,
    ttl: Duration,
) -> Result<Request<()>, Status>
where
    F: FnOnce() -> Option<String>,
{
    if let Some(raw_path) = token_file_env {
        if raw_path.is_empty() || raw_path.to_str().is_some_and(|s| s.trim().is_empty()) {
            return Err(Status::unauthenticated(
                "JJ_SERVER_CLIENT_AUTH_TOKEN_FILE is set but empty",
            ));
        }
        if let Some(cached) = cache.get(raw_path, now, ttl) {
            req.metadata_mut().insert("authorization", cached);
            return Ok(req);
        }
        match read_bearer_token_file(Path::new(raw_path)) {
            Ok(header_val) => {
                cache.put(raw_path.to_os_string(), now, header_val.clone());
                req.metadata_mut().insert("authorization", header_val);
                return Ok(req);
            }
            Err(err) => {
                cache.evict_if_not_newer(raw_path, now);
                return Err(err);
            }
        }
    }
    let env_val = get_token_env();
    attach_bearer_token_from_opt(req, env_val.as_deref())
}

pub fn attach_bearer_token(req: Request<()>) -> Result<Request<()>, Status> {
    let token_file = std::env::var_os("JJ_SERVER_CLIENT_AUTH_TOKEN_FILE");
    attach_bearer_token_with(
        req,
        token_file.as_deref(),
        || std::env::var("JJ_SERVER_CLIENT_AUTH_TOKEN").ok(),
        &TOKEN_FILE_CACHE,
        Instant::now(),
        TOKEN_FILE_CACHE_TTL,
    )
}

/// Returns whether `err` or any of its error sources is a gRPC `Code::NotFound` status.
pub fn is_grpc_not_found(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut current = Some(err);
    while let Some(e) = current {
        if let Some(status) = e.downcast_ref::<Status>() {
            return status.code() == tonic::Code::NotFound;
        }
        current = e.source();
    }
    false
}

/// The time a publish RPC that carries no objects (`UpdateOpHeads`) may take.
/// [`publish_timeout`] is for one that carries some.
pub const PUBLISH_TIMEOUT: Duration = Duration::from_secs(30);

/// The least time [`publish_timeout`] gives: jj-server's default deadline for an RPC, which is
/// all that bounds such a publish when the client sends none. A shorter one would fail an
/// upload over a slow link that jj-server would still have taken.
const PUBLISH_WITH_OBJECTS_TIMEOUT: Duration = Duration::from_secs(60);

/// The bytes per second [`publish_timeout`] allows for a publish's request, on top of
/// [`PUBLISH_WITH_OBJECTS_TIMEOUT`].
const PUBLISH_BYTES_PER_SECOND: u64 = 128 * 1024;

/// How long a publish RPC whose request is `request_bytes` long (`PublishOperation`, a
/// `BatchWrite` that publishes) may take: 60 s, plus a second for every 128 KiB of it.
/// jj-server's own deadline for an RPC (60 s by default) still applies, and it takes the
/// shorter: against a jj-server that answers, this never ends a publish that would have gone
/// through without it. It bounds the wait for one that doesn't answer.
pub fn publish_timeout(request_bytes: usize) -> Duration {
    let bytes = u64::try_from(request_bytes).unwrap_or(u64::MAX);
    PUBLISH_WITH_OBJECTS_TIMEOUT + Duration::from_secs(bytes / PUBLISH_BYTES_PER_SECOND)
}

/// Sends a publish RPC: `message`, by `call`, within `timeout`. The request carries `timeout`
/// as its `grpc-timeout`, so that the server bounds its own calls by it; the client gives up
/// at `timeout` too, for a server that never answers.
///
/// # Errors
///
/// The RPC's status; `DEADLINE_EXCEEDED` when `timeout` runs out first. After that, or after
/// any error that isn't the server's answer (a connection that broke mid-request), whether the
/// operation became a head is unknown: the server may still apply a request it has received.
/// For a publish without a workspace record (`UpdateOpHeads`, which isn't a compare-and-swap),
/// read the heads before publishing it again: a publish of an operation that another one
/// builds on by now would make it a head again. A publish with a workspace record is safe to
/// retry (see [`crate::workspace_publish::publish_operation_with_workspace`]).
pub async fn send_publish<M, T, Fut>(
    message: M,
    timeout: Duration,
    call: impl FnOnce(Request<M>) -> Fut,
) -> Result<T, Status>
where
    Fut: Future<Output = Result<T, Status>>,
{
    let mut request = Request::new(message);
    request.set_timeout(timeout);
    let started = Instant::now();
    let answer = tokio::time::timeout(timeout, call(request)).await.ok();
    publish_outcome(answer, started.elapsed(), timeout)
}

/// What [`send_publish`] returns for `answer` (`None`: the client gave up at `timeout`) that
/// came `elapsed` after the request was sent.
///
/// tonic's channel enforces `grpc-timeout` too, and reports it as `CANCELLED`; its timer and
/// the client's fire on the same tick, in either order. A `CANCELLED` from upstream that comes
/// at or after the deadline is taken for it too: the outcome is unknown either way.
fn publish_outcome<T>(
    answer: Option<Result<T, Status>>,
    elapsed: Duration,
    timeout: Duration,
) -> Result<T, Status> {
    match answer {
        Some(Err(status)) if status.code() == tonic::Code::Cancelled && elapsed >= timeout => {
            Err(publish_timed_out(timeout))
        }
        Some(result) => result,
        None => Err(publish_timed_out(timeout)),
    }
}

/// The error of a publish that didn't finish within `timeout`: `DEADLINE_EXCEEDED`, a typed
/// status that callers can tell from the server's other answers.
pub fn publish_timed_out(timeout: Duration) -> Status {
    Status::deadline_exceeded(format!("the publish didn't finish within {timeout:?}"))
}

/// How long a streamed upload (`WriteFileStream`) may go with the connection taking none of
/// its data and no answer from the server ([`send_upload_stream`]). It counts the transport
/// taking chunks (when the server returns flow-control credit), not bytes the server received,
/// so after the last chunk is taken the read-ahead (about 1.1 MiB direct, 2.8 MiB through
/// jj-server-daemon) must still cross the link in time: a connection needs about 105 kbit/s
/// direct and 262 kbit/s through the daemon. There is no total limit.
pub const UPLOAD_STALL_TIMEOUT: Duration = Duration::from_secs(120);

/// The result of an upload: the server's answer, or `Err` with the client's own timeout
/// ([`upload_timed_out`], [`upload_stalled`]), which callers tell from a `DEADLINE_EXCEEDED`
/// the server returned.
pub type UploadOutcome<T> = Result<Result<T, Status>, Status>;

/// Sends a unary upload RPC that changes no head (`WriteFiles`, a `BatchWrite` of objects
/// alone): `message`, by `call`, within `timeout` ([`publish_timeout`] of its size). It sends
/// no `grpc-timeout`: the server's own default deadline applies.
///
/// An upload that runs out of time isn't a permanent rejection: the write batcher puts the
/// segment back ahead of newer writes and sends all of it again. The server may have stored
/// what it received; objects are content-addressed, so sending them again is harmless.
pub async fn send_upload<M, T, Fut>(
    message: M,
    timeout: Duration,
    call: impl FnOnce(Request<M>) -> Fut,
) -> UploadOutcome<T>
where
    Fut: Future<Output = Result<T, Status>>,
{
    tokio::time::timeout(timeout, call(Request::new(message)))
        .await
        .map_err(|_| upload_timed_out(timeout))
}

/// The stall timeout of streamed uploads, and the streams that fail together: when one of
/// them stalls, the others in flight fail at once with its status, even one still moving.
/// Otherwise each reset stream returns its credit to the connection, another one takes data and
/// starts its timer over, and k streams to a server whose handlers stopped reading could take
/// k timeouts; a healthy server answers well within one.
#[derive(Debug)]
pub struct UploadStalls {
    stall: Duration,
    failed: tokio::sync::watch::Sender<Option<Status>>,
}

impl UploadStalls {
    pub fn new(stall: Duration) -> Self {
        Self {
            stall,
            failed: tokio::sync::watch::channel(None).0,
        }
    }
}

impl Default for UploadStalls {
    fn default() -> Self {
        Self::new(UPLOAD_STALL_TIMEOUT)
    }
}

/// Sends a streamed upload (`WriteFileStream`) of `chunks` by `call`. It fails once the
/// transport has taken no chunk and no answer has come for the stall timeout of `stalls`, or
/// once another stream of `stalls` fails that way while it runs.
pub async fn send_upload_stream<S, T, Fut>(
    chunks: S,
    stalls: &UploadStalls,
    call: impl FnOnce(Request<Pulled<S>>) -> Fut,
) -> UploadOutcome<T>
where
    S: Stream,
    Fut: Future<Output = Result<T, Status>>,
{
    let mut others = stalls.failed.subscribe();
    let started = tokio::time::Instant::now();
    let last_pull = Arc::new(AtomicU64::new(0));
    let chunks = Pulled {
        inner: Box::pin(chunks),
        started,
        last_pull: Arc::clone(&last_pull),
    };
    let call = call(Request::new(chunks));
    tokio::pin!(call);
    let timer = tokio::time::sleep(stalls.stall);
    tokio::pin!(timer);
    loop {
        tokio::select! {
            // An answer that is already here wins over the timer, as after a suspend.
            biased;
            answer = &mut call => return Ok(answer),
            Ok(()) = others.changed() => {
                if let Some(status) = others.borrow_and_update().clone() {
                    return Err(status);
                }
            }
            () = &mut timer => {
                // `now` before the read: a pull that lands in between counts.
                let now = tokio::time::Instant::now();
                let pulled = started + Duration::from_nanos(last_pull.load(Ordering::Relaxed));
                if pulled + stalls.stall > now {
                    timer.as_mut().reset(pulled + stalls.stall);
                } else {
                    let status = upload_stalled(stalls.stall);
                    stalls.failed.send_replace(Some(status.clone()));
                    return Err(status);
                }
            }
        }
    }
}

/// The chunks of a [`send_upload_stream`]: records when the transport last took one, in
/// nanoseconds after `started`.
pub struct Pulled<S> {
    inner: std::pin::Pin<Box<S>>,
    started: tokio::time::Instant,
    last_pull: Arc<AtomicU64>,
}

impl<S: Stream> Stream for Pulled<S> {
    type Item = S::Item;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<S::Item>> {
        let chunk = std::task::ready!(self.inner.as_mut().poll_next(cx));
        if chunk.is_some() {
            let nanos = u64::try_from(self.started.elapsed().as_nanos()).unwrap_or(u64::MAX);
            self.last_pull.store(nanos, Ordering::Relaxed);
        }
        std::task::Poll::Ready(chunk)
    }
}

/// The client's own error for a unary upload that didn't finish within `limit`:
/// `DEADLINE_EXCEEDED`, as for a publish ([`publish_timed_out`]).
pub fn upload_timed_out(limit: Duration) -> Status {
    Status::deadline_exceeded(format!(
        "the upload didn't finish within {limit:?}: the server stopped answering, or the link \
         is slower than about 1 Mbit/s"
    ))
}

/// The client's own error for a streamed upload that made no progress for `stall`:
/// `DEADLINE_EXCEEDED`.
pub fn upload_stalled(stall: Duration) -> Status {
    Status::deadline_exceeded(format!(
        "the connection took no upload data and the server sent no answer for {stall:?}: the \
         server stopped answering, or the link is too slow"
    ))
}

fn build_endpoint(url_str: &str) -> Result<Endpoint, Box<dyn std::error::Error + Send + Sync>> {
    // gRPC servers enforce a default 5-minute minimum ping interval and reject pings when no
    // streams are active (`too_many_pings`), so omit `keep_alive_while_idle`.
    let mut endpoint = Endpoint::from_shared(url_str.to_string())?
        .tcp_nodelay(true)
        .connect_timeout(Duration::from_secs(10))
        .http2_keep_alive_interval(Duration::from_secs(300))
        .keep_alive_timeout(Duration::from_secs(20));

    if url_str
        .get(..8)
        .is_some_and(|p| p.eq_ignore_ascii_case("https://"))
    {
        ensure_rustls_crypto_provider();
        let mut tls = ClientTlsConfig::new().with_enabled_roots();
        if let Some(host) = endpoint.uri().host()
            && let Some(unbracketed) = host.strip_prefix('[').and_then(|s| s.strip_suffix(']'))
        {
            // Tonic forwards `uri.host()` verbatim to `ServerName::try_from`, which rejects
            // bracketed IPv6 literals (`[::1]`) unless the brackets are stripped here.
            tls = tls.domain_name(unbracketed.to_string());
        }
        endpoint = endpoint.tls_config(tls)?;
    }

    Ok(endpoint)
}

/// Connects or reuses a pooled HTTP/2 gRPC [`Channel`] for `server_url`.
/// Uses [`CHANNEL_POOL`] only when awaited inside [`SHARED_RUNTIME`] (via
/// [`run_on_tokio`] or [`run_async`]); callers on other Tokio runtimes receive a
/// fresh unpooled [`Channel`] bound to their runtime so short-lived runtimes cannot
/// poison the process-wide pool with a dead connection after shutdown.
pub async fn connect_channel(
    server_url: impl Into<String>,
) -> Result<Channel, Box<dyn std::error::Error + Send + Sync>> {
    let raw_url = server_url.into();
    let url_str = raw_url.trim().trim_end_matches('/').to_string();
    let on_shared_runtime = is_on_shared_runtime();
    if on_shared_runtime && let Some(existing) = CHANNEL_POOL.lock().unwrap().get(&url_str).cloned()
    {
        return Ok(existing);
    }

    let endpoint = build_endpoint(&url_str)?;
    let channel = endpoint.connect().await?;
    if !on_shared_runtime {
        return Ok(channel);
    }
    let mut pool = CHANNEL_POOL.lock().unwrap();
    Ok(pool
        .entry(url_str)
        .or_insert_with(|| channel.clone())
        .clone())
}

/// Removes any cached HTTP/2 channel for `server_url` from the process-wide pool.
pub fn evict_cached_channel(server_url: &str) {
    let key = server_url.trim().trim_end_matches('/');
    CHANNEL_POOL.lock().unwrap().remove(key);
}

tokio::task_local! {
    /// Set by [`read_with_direct_retry`]: whether this attempt must skip the daemon, and a flag
    /// that records whether a client of this attempt was routed through it.
    static READ_ROUTE: (bool, Arc<AtomicBool>);
}

/// Runs an idempotent read. If it went through jj-server-daemon and the local connection failed
/// (the daemon died, stopped answering keepalives, or reset the stream), marks the daemon
/// unavailable for this process and runs `attempt` once more directly against jj-server.
/// Mutations must not use this: after a transport error their outcome is unknown, so they keep
/// returning the error.
pub async fn read_with_direct_retry<T, F, Fut>(
    mut attempt: F,
) -> Result<T, Box<dyn std::error::Error + Send + Sync>>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, Box<dyn std::error::Error + Send + Sync>>>,
{
    let via_daemon = Arc::new(AtomicBool::new(false));
    let first = READ_ROUTE
        .scope((false, Arc::clone(&via_daemon)), attempt())
        .await;
    match first {
        Err(err) if via_daemon.load(Ordering::Relaxed) && is_transport_failure(err.as_ref()) => {
            tracing::debug!("read through jj-server-daemon failed ({err}); retrying directly");
            mark_daemon_unavailable();
            READ_ROUTE
                .scope((true, Arc::new(AtomicBool::new(false))), attempt())
                .await
        }
        other => other,
    }
}

/// Whether a client connected in the current [`read_with_direct_retry`] attempt went through
/// jj-server-daemon.
pub(crate) fn read_attempt_via_daemon() -> bool {
    READ_ROUTE
        .try_with(|(_, via_daemon)| via_daemon.load(Ordering::Relaxed))
        .unwrap_or(false)
}

/// [`connect_backend_client`], always directly to jj-server: for resuming a read whose stream
/// through the daemon broke after it had delivered data.
pub(crate) async fn connect_backend_client_direct(
    server_url: impl Into<String>,
) -> Result<AuthBackendClient, Box<dyn std::error::Error + Send + Sync>> {
    READ_ROUTE
        .scope(
            (true, Arc::new(AtomicBool::new(false))),
            connect_backend_client(server_url),
        )
        .await
}

/// Whether `err` is a failure of the local hop: a connection or protocol error, or a `Status`
/// that tonic built from one (those carry a `source`). Statuses the daemon relays from jj-server
/// arrive in trailers with no `source` and are the server's answer, so they are not retried and
/// do not mark the daemon down.
pub(crate) fn is_transport_failure(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut cur = Some(err);
    while let Some(e) = cur {
        if let Some(status) = e.downcast_ref::<Status>() {
            return std::error::Error::source(status).is_some()
                && matches!(
                    status.code(),
                    tonic::Code::Unavailable
                        | tonic::Code::Unknown
                        | tonic::Code::Cancelled
                        | tonic::Code::DeadlineExceeded
                        | tonic::Code::Internal
                );
        }
        if e.is::<tonic::transport::Error>() {
            return true;
        }
        cur = e.source();
    }
    false
}

async fn connect_routed_channel(
    server_url: impl Into<String>,
) -> Result<(RoutedChannel, ClientInterceptor), Box<dyn std::error::Error + Send + Sync>> {
    let url_str = server_url.into();
    let (force_direct, via_daemon) = READ_ROUTE
        .try_with(|(force, flag)| (*force, Some(Arc::clone(flag))))
        .unwrap_or((false, None));
    if !force_direct
        && is_daemon_enabled()
        && let Ok((info, daemon_ch)) = connect_or_spawn_daemon(&url_str).await
        && let Ok(interceptor) =
            ClientInterceptor::via_daemon_with_secret(&url_str, info.secret.as_deref())
    {
        if let Some(flag) = via_daemon {
            flag.store(true, Ordering::Relaxed);
        }
        return Ok((
            MapErr::new(daemon_ch, mark_daemon_unavailable_on_error),
            interceptor,
        ));
    }

    let channel = connect_channel(url_str).await?;
    Ok((
        MapErr::new(channel, std::convert::identity),
        ClientInterceptor::direct(),
    ))
}

pub async fn connect_backend_client(
    server_url: impl Into<String>,
) -> Result<AuthBackendClient, Box<dyn std::error::Error + Send + Sync>> {
    let (channel, interceptor) = connect_routed_channel(server_url).await?;
    Ok(BackendServiceClient::with_interceptor(channel, interceptor)
        .max_decoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES)
        .max_encoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES))
}

pub async fn connect_op_store_client(
    server_url: impl Into<String>,
) -> Result<AuthOpStoreClient, Box<dyn std::error::Error + Send + Sync>> {
    let (channel, interceptor) = connect_routed_channel(server_url).await?;
    Ok(OpStoreServiceClient::with_interceptor(channel, interceptor)
        .max_decoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES)
        .max_encoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES))
}

pub async fn connect_workspace_client(
    server_url: impl Into<String>,
) -> Result<AuthWorkspaceClient, Box<dyn std::error::Error + Send + Sync>> {
    let (channel, interceptor) = connect_routed_channel(server_url).await?;
    Ok(
        WorkspaceServiceClient::with_interceptor(channel, interceptor)
            .max_decoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES)
            .max_encoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES),
    )
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct JjServerConfig {
    pub server_url: String,
    pub repo_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
}

impl JjServerConfig {
    pub fn effective_project_id(&self) -> &str {
        self.project_id.as_deref().unwrap_or(&self.repo_id)
    }

    pub fn save_to_store(
        &self,
        store_path: &Path,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let content = toml::to_string_pretty(self)?;
        let target = store_path.join("config.toml");
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(target, content)?;
        Ok(())
    }
    /// Resolves `.jj/repo/store/config.toml` from `store_path`, sibling `.jj/repo/*`
    /// directories, workspace roots, or secondary `jj workspace add` repo pointer files.
    pub fn resolve_config_path(store_path: &Path) -> Option<PathBuf> {
        let direct = store_path.join("config.toml");
        if direct.is_file() {
            return Some(direct);
        }
        if is_dot_jj_repo(store_path) {
            return resolve_dot_jj_repo_config(store_path);
        }
        if let Some(parent) = store_path.parent()
            && is_dot_jj_repo(parent)
        {
            return resolve_dot_jj_repo_config(parent);
        }

        let mut curr = store_path.to_path_buf();
        for _ in 0..5 {
            let dot_jj_repo = curr.join(".jj").join("repo");
            if dot_jj_repo.is_dir() || dot_jj_repo.is_file() {
                return resolve_dot_jj_repo_config(&dot_jj_repo);
            }
            if !curr.pop() {
                break;
            }
        }
        None
    }

    pub fn load_from_store(
        store_path: &Path,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let config_path = Self::resolve_config_path(store_path).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!(
                    "store path '{}' should have contained config.toml",
                    store_path.display()
                ),
            )
        })?;
        let content = fs::read_to_string(&config_path)?;
        Ok(toml::from_str(&content)?)
    }
}

fn is_dot_jj_repo(path: &Path) -> bool {
    path.file_name() == Some(std::ffi::OsStr::new("repo"))
        && path.parent().and_then(Path::file_name) == Some(std::ffi::OsStr::new(".jj"))
}

fn resolve_dot_jj_repo_config(dot_jj_repo: &Path) -> Option<PathBuf> {
    if dot_jj_repo.is_dir() {
        let candidate = dot_jj_repo.join("store").join("config.toml");
        return candidate.is_file().then_some(candidate);
    }
    if dot_jj_repo.is_file() {
        let ptr = fs::read_to_string(dot_jj_repo).ok()?;
        let trimmed = ptr.trim();
        let target_repo = PathBuf::from(trimmed);
        let resolved = if target_repo.is_absolute() {
            target_repo
        } else {
            dot_jj_repo.parent()?.join(trimmed)
        };
        let candidate = resolved.join("store").join("config.toml");
        return candidate.is_file().then_some(candidate);
    }
    None
}

/// Schedules `fut` on the process-wide shared multi-thread Tokio runtime and awaits
/// completion asynchronously without spawning OS threads or blocking `pollster`.
pub async fn run_on_tokio<Fut, T>(fut: Fut) -> Result<T, Box<dyn std::error::Error + Send + Sync>>
where
    Fut: Future<Output = Result<T, Box<dyn std::error::Error + Send + Sync>>> + Send + 'static,
    T: Send + 'static,
{
    // In the caller's span, so that the RPCs carry its trace context.
    shared_runtime()
        .spawn(fut.instrument(tracing::Span::current()))
        .await
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
            format!("Tokio client task join error: {e}").into()
        })?
}

/// Synchronous bridge for non-async initialization entry points.
pub fn run_async<F, Fut, T>(f: F) -> Result<T, Box<dyn std::error::Error + Send + Sync>>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = Result<T, Box<dyn std::error::Error + Send + Sync>>> + Send + 'static,
    T: Send + 'static,
{
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    // In the caller's span, so that the RPCs carry its trace context.
    shared_runtime().spawn(
        async move {
            let _ = tx.send(f().await);
        }
        .instrument(tracing::Span::current()),
    );
    let received = match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(|| rx.recv())
        }
        _ => rx.recv(),
    };
    received.map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
        format!("client task channel closed: {e}").into()
    })?
}

#[cfg(test)]
mod tests {
    use futures::StreamExt as _;

    use super::*;

    #[tokio::test]
    async fn test_a_publish_that_never_answers_is_deadline_exceeded() {
        let timeout = Duration::from_millis(50);
        // Bounded: without the client's own timeout this call would never end.
        let sent = send_publish((), timeout, |_| {
            std::future::pending::<Result<(), Status>>()
        });
        let status = tokio::time::timeout(Duration::from_secs(5), sent)
            .await
            .expect("send_publish didn't enforce its deadline")
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{status:?}");
        assert!(
            status.message().contains("didn't finish within 50ms"),
            "{status:?}"
        );
    }

    #[tokio::test]
    async fn test_a_publish_carries_its_deadline() {
        let timeout = Duration::from_secs(7);
        let header = send_publish((), timeout, |request| async move {
            Ok::<_, Status>(request.metadata().get("grpc-timeout").cloned())
        })
        .await
        .unwrap();
        assert_eq!(
            header.as_ref().map(|value| value.to_str().unwrap()),
            Some("7000000u"),
            "the request carries no grpc-timeout of 7 s"
        );
    }

    /// A jj-server that accepts the connection and never answers: the publish ends at its
    /// deadline with `DEADLINE_EXCEEDED`, through tonic's channel, which enforces the
    /// `grpc-timeout` too.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_a_publish_to_a_server_that_never_answers_is_deadline_exceeded() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let mut held = vec![];
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
            }
        });
        let timeout = Duration::from_millis(300);
        let status = tokio::time::timeout(Duration::from_secs(20), async {
            let mut client = connect_op_store_client(format!("http://{address}"))
                .await
                .unwrap();
            let request = jj_server_common::op_store::UpdateOpHeadsRequest::default();
            send_publish(request, timeout, |request| client.update_op_heads(request)).await
        })
        .await
        .expect("the publish didn't end")
        .unwrap_err();
        assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{status:?}");
    }

    #[tokio::test]
    async fn test_a_publish_passes_on_the_servers_answer() {
        let status = send_publish((), PUBLISH_TIMEOUT, |_| async {
            Err::<(), _>(Status::aborted("moved"))
        })
        .await
        .unwrap_err();
        assert_eq!(status.code(), tonic::Code::Aborted);
    }

    /// tonic's `CANCELLED` for a `grpc-timeout` that ran out is the deadline, whichever timer
    /// fired first; a `CANCELLED` before the deadline, and any other status after it, is the
    /// server's answer.
    #[test]
    fn test_a_cancelled_publish_at_the_deadline_is_deadline_exceeded() {
        let timeout = Duration::from_millis(300);
        let cancelled = || Some(Err::<(), _>(Status::cancelled("Timeout expired")));
        for elapsed in [timeout, timeout + Duration::from_millis(1)] {
            let status = publish_outcome(cancelled(), elapsed, timeout).unwrap_err();
            assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{elapsed:?}");
            assert!(status.message().contains("300ms"), "{status:?}");
        }
        let early = timeout - Duration::from_millis(1);
        let status = publish_outcome(cancelled(), early, timeout).unwrap_err();
        assert_eq!(status.code(), tonic::Code::Cancelled);
        let late = Some(Err::<(), _>(Status::aborted("moved")));
        let status = publish_outcome(late, timeout * 2, timeout).unwrap_err();
        assert_eq!(status.code(), tonic::Code::Aborted);
        assert_eq!(
            publish_outcome(Some(Ok(7)), timeout * 2, timeout).unwrap(),
            7
        );
        let status = publish_outcome::<()>(None, timeout, timeout).unwrap_err();
        assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
    }

    #[test]
    fn test_publish_timeout_grows_with_the_request() {
        assert_eq!(publish_timeout(0), Duration::from_secs(60));
        assert_eq!(publish_timeout(128 * 1024 - 1), Duration::from_secs(60));
        assert_eq!(publish_timeout(128 * 1024), Duration::from_secs(61));
        assert_eq!(
            publish_timeout(jj_server_common::MAX_BATCH_FILE_BYTES),
            Duration::from_secs(60 + 128)
        );
    }

    /// 6 MiB over a link of 128 KiB/s takes about 50 s, which jj-server's default deadline of
    /// 60 s allows: the client's must not be shorter.
    #[test]
    fn test_publish_timeout_is_never_shorter_than_jj_servers_default() {
        for request_bytes in [0, 1, 6 << 20, jj_server_common::MAX_GRPC_MESSAGE_BYTES] {
            assert!(
                publish_timeout(request_bytes) >= Duration::from_secs(60),
                "{request_bytes}"
            );
        }
    }

    /// An upload that never answers ends at its deadline, and sends no `grpc-timeout`.
    #[tokio::test(start_paused = true)]
    async fn test_an_upload_that_never_answers_is_deadline_exceeded() {
        let sent = send_upload((), Duration::from_millis(50), |request| {
            assert!(!request.metadata().contains_key("grpc-timeout"));
            std::future::pending::<Result<(), Status>>()
        });
        // Bounded: without the client's own timeout this call would never end.
        let status = tokio::time::timeout(Duration::from_secs(5), sent)
            .await
            .expect("send_upload didn't enforce its deadline")
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{status:?}");
        assert!(
            status
                .message()
                .starts_with("the upload didn't finish within 50ms: the server stopped answering"),
            "{status:?}"
        );
    }

    type TenChunks = Pulled<futures::stream::Iter<std::ops::Range<u32>>>;

    /// Runs `send_upload_stream` of ten chunks with `stall`, by `call`, within 5 s.
    async fn send_ten_chunks<Fut>(
        stall: Duration,
        call: impl FnOnce(Request<TenChunks>) -> Fut,
    ) -> UploadOutcome<u32>
    where
        Fut: Future<Output = Result<u32, Status>>,
    {
        let stalls = UploadStalls::new(stall);
        let sent = send_upload_stream(futures::stream::iter(0..10), &stalls, call);
        tokio::time::timeout(Duration::from_secs(5), sent)
            .await
            .expect("send_upload_stream didn't end")
    }

    fn assert_upload_stalled(status: &Status, stall: Duration) {
        assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{status:?}");
        assert_eq!(status.message(), upload_stalled(stall).message());
    }

    /// A stream whose chunks are never taken, and that gets no answer, fails at the stall
    /// timeout.
    #[tokio::test(start_paused = true)]
    async fn test_a_stream_that_takes_nothing_fails_at_the_stall_timeout() {
        let stall = Duration::from_millis(100);
        let started = tokio::time::Instant::now();
        let status = send_ten_chunks(stall, |_| std::future::pending())
            .await
            .unwrap_err();
        assert_upload_stalled(&status, stall);
        assert!(started.elapsed() >= stall, "{:?}", started.elapsed());
    }

    /// A stream whose chunks keep being taken lives past the stall timeout, until its answer.
    #[tokio::test(start_paused = true)]
    async fn test_a_stream_that_keeps_moving_outlives_the_stall_timeout() {
        let stall = Duration::from_millis(200);
        let started = tokio::time::Instant::now();
        let answer = send_ten_chunks(stall, |request| async move {
            let mut chunks = request.into_inner();
            let mut taken = 0;
            while chunks.next().await.is_some() {
                taken += 1;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Ok(taken)
        })
        .await;
        assert_eq!(answer.unwrap().unwrap(), 10);
        assert!(started.elapsed() >= 2 * stall, "{:?}", started.elapsed());
    }

    /// A stream whose chunks were all taken, 100 ms apart, and that gets no answer fails one
    /// stall timeout after the last one was taken: not after it started, not up to two stalls
    /// after (a timer re-armed from when it fires), and without polling in a loop meanwhile.
    #[tokio::test(start_paused = true)]
    async fn test_a_stream_that_is_never_answered_fails_a_stall_after_the_last_pull() {
        let stall = Duration::from_millis(400);
        let last_pull = Arc::new(Mutex::new(None));
        let polls = Arc::new(AtomicU64::new(0));
        let status = send_ten_chunks(stall, |request| {
            let (last_pull, polls) = (Arc::clone(&last_pull), Arc::clone(&polls));
            async move {
                let mut chunks = request.into_inner();
                while chunks.next().await.is_some() {
                    *last_pull.lock().unwrap() = Some(tokio::time::Instant::now());
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                std::future::poll_fn(|_| {
                    polls.fetch_add(1, Ordering::Relaxed);
                    std::task::Poll::Pending
                })
                .await
            }
        })
        .await
        .unwrap_err();
        let failed = tokio::time::Instant::now();
        assert_upload_stalled(&status, stall);
        let after = failed - last_pull.lock().unwrap().expect("no chunk was taken");
        assert!(
            after >= stall && after < stall + Duration::from_millis(150),
            "{after:?}"
        );
        let polls = polls.load(Ordering::Relaxed);
        assert!(polls < 10, "polled {polls} times while waiting");
    }

    /// When one stream of an [`UploadStalls`] stalls, a sibling that keeps moving fails at once
    /// with the same status.
    #[tokio::test(start_paused = true)]
    async fn test_a_moving_stream_fails_with_a_stalled_sibling() {
        let stall = Duration::from_millis(200);
        let stalls = UploadStalls::new(stall);
        let stalled = send_upload_stream(futures::stream::iter(0..10), &stalls, |_| {
            std::future::pending::<Result<(), Status>>()
        });
        let moving = send_upload_stream(
            futures::stream::iter(0..100),
            &stalls,
            |request| async move {
                let mut chunks = request.into_inner();
                while chunks.next().await.is_some() {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Ok(())
            },
        );
        let started = tokio::time::Instant::now();
        let (stalled, moving) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(stalled, moving)
        })
        .await
        .expect("the streams didn't end");
        assert_upload_stalled(&stalled.unwrap_err(), stall);
        assert_upload_stalled(&moving.unwrap_err(), stall);
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "{:?}",
            started.elapsed()
        );
    }

    /// Installs, once per test binary, a global subscriber with an OpenTelemetry layer: the
    /// shared runtime's threads see only the global one.
    fn install_global_opentelemetry_subscriber() {
        use opentelemetry::trace::TracerProvider as _;
        use tracing_subscriber::layer::SubscriberExt as _;
        static INSTALLED: Once = Once::new();
        INSTALLED.call_once(|| {
            let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
            let subscriber = tracing_subscriber::registry()
                .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
            // Another test of this binary may have installed one first; the tests then fail
            // on their assertions, not here.
            let _ = tracing::subscriber::set_global_default(subscriber);
        });
    }

    fn trace_id_of(span: &tracing::Span) -> opentelemetry::trace::TraceId {
        use opentelemetry::trace::TraceContextExt as _;
        use tracing_opentelemetry::OpenTelemetrySpanExt as _;
        span.context().span().span_context().trace_id()
    }

    #[test]
    fn interceptor_sends_the_trace_context_of_the_current_span() {
        install_global_opentelemetry_subscriber();
        let span = tracing::info_span!("client action");
        let req = span
            .in_scope(|| ClientInterceptor::direct().call(Request::new(())))
            .unwrap();
        let traceparent = req
            .metadata()
            .get("traceparent")
            .and_then(|v| v.to_str().ok())
            .expect("a traceparent");
        assert!(
            traceparent.contains(&trace_id_of(&span).to_string()),
            "{traceparent}"
        );
    }

    #[test]
    fn run_on_tokio_runs_in_the_callers_span() {
        install_global_opentelemetry_subscriber();
        let span = tracing::info_span!("client action");
        let inner = span
            .in_scope(|| {
                tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap()
                    .block_on(run_on_tokio(async {
                        Ok(trace_id_of(&tracing::Span::current()))
                    }))
            })
            .unwrap();
        assert_eq!(inner, trace_id_of(&span));
    }

    #[test]
    fn run_async_runs_in_the_callers_span() {
        install_global_opentelemetry_subscriber();
        let span = tracing::info_span!("client action");
        let inner = span
            .in_scope(|| run_async(|| async { Ok(trace_id_of(&tracing::Span::current())) }))
            .unwrap();
        assert_eq!(inner, trace_id_of(&span));
    }

    #[test]
    fn bearer_interceptor_passes_through_and_formats_token() {
        let req = attach_bearer_token_from_opt(Request::new(()), Some("  test-id-token  "))
            .expect("valid token");
        assert_eq!(
            req.metadata()
                .get("authorization")
                .and_then(|v| v.to_str().ok()),
            Some("Bearer test-id-token")
        );

        let passthrough = attach_bearer_token_from_opt(Request::new(()), None).expect("none");
        assert!(passthrough.metadata().get("authorization").is_none());
    }

    fn assert_sensitive_auth(req: &Request<()>, expected: &str) {
        let auth = req.metadata().get("authorization").expect("auth header");
        assert!(auth.is_sensitive());
        assert_eq!(auth.to_str().unwrap(), expected);
    }

    #[test]
    fn token_file_takes_precedence_over_env_token_and_marks_header_sensitive() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("sa.tok");
        fs::write(&file, "  file-secret-token \n").unwrap();
        let cache = TokenFileCache::new();
        let now = Instant::now();

        let req = attach_bearer_token_with(
            Request::new(()),
            Some(file.as_os_str()),
            || Some("env-fallback-token".to_string()),
            &cache,
            now,
            TOKEN_FILE_CACHE_TTL,
        )
        .unwrap();
        assert_sensitive_auth(&req, "Bearer file-secret-token");

        let fallback = attach_bearer_token_with(
            Request::new(()),
            None,
            || Some("env-fallback-token".to_string()),
            &cache,
            now,
            TOKEN_FILE_CACHE_TTL,
        )
        .unwrap();
        assert_sensitive_auth(&fallback, "Bearer env-fallback-token");
    }

    #[test]
    fn token_file_follows_symlink_rotation_and_respects_cache_ttl() {
        let dir = tempfile::tempdir().unwrap();
        let cache = TokenFileCache::new();
        let t0 = Instant::now();
        let load = |p: &Path, at: Instant| {
            attach_bearer_token_with(
                Request::new(()),
                Some(p.as_os_str()),
                || Some("env-fallback-must-not-be-used".to_string()),
                &cache,
                at,
                TOKEN_FILE_CACHE_TTL,
            )
        };

        #[cfg(unix)]
        let token_path = {
            use std::os::unix::fs::symlink;
            for (d, tok) in [("..v1", "token-v1\n"), ("..v2", "token-v2\n")] {
                fs::create_dir(dir.path().join(d)).unwrap();
                fs::write(dir.path().join(d).join("token"), tok).unwrap();
            }
            symlink("..v1", dir.path().join("..data")).unwrap();
            let link = dir.path().join("token");
            symlink("..data/token", &link).unwrap();
            link
        };
        #[cfg(not(unix))]
        let token_path = {
            let path = dir.path().join("token");
            fs::write(&path, "token-v1\n").unwrap();
            path
        };

        assert_sensitive_auth(&load(&token_path, t0).unwrap(), "Bearer token-v1");

        // Rotate target atomically (Kubernetes projected volume symlink swap on Unix).
        #[cfg(unix)]
        {
            let tmp = dir.path().join("..data_tmp");
            std::os::unix::fs::symlink("..v2", &tmp).unwrap();
            fs::rename(&tmp, dir.path().join("..data")).unwrap();
        }
        #[cfg(not(unix))]
        fs::write(&token_path, "token-v2\n").unwrap();

        // Within TTL, cached token is served without hitting disk; after TTL, rotation takes effect.
        assert_sensitive_auth(
            &load(&token_path, t0 + Duration::from_secs(4)).unwrap(),
            "Bearer token-v1",
        );
        assert_sensitive_auth(
            &load(&token_path, t0 + TOKEN_FILE_CACHE_TTL).unwrap(),
            "Bearer token-v2",
        );

        // Different path misses cache immediately; deleting it after TTL fails closed and evicts.
        let other = dir.path().join("other.tok");
        fs::write(&other, "other-token\n").unwrap();
        let t_other = t0 + TOKEN_FILE_CACHE_TTL + Duration::from_secs(1);
        assert_sensitive_auth(&load(&other, t_other).unwrap(), "Bearer other-token");

        fs::remove_file(&other).unwrap();
        let err = load(&other, t_other + TOKEN_FILE_CACHE_TTL).unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
        assert!(
            cache
                .get(other.as_os_str(), t_other, TOKEN_FILE_CACHE_TTL)
                .is_none()
        );
    }

    #[test]
    fn token_file_fails_closed_without_fallback_or_secret_leak() {
        let dir = tempfile::tempdir().unwrap();
        let now = Instant::now();
        let run = |path: &OsStr| {
            let cache = TokenFileCache::new();
            attach_bearer_token_with(
                Request::new(()),
                Some(path),
                || Some("fallback-env-secret".to_string()),
                &cache,
                now,
                TOKEN_FILE_CACHE_TTL,
            )
        };

        for empty_path in ["", "   \t "] {
            let err = run(OsStr::new(empty_path)).unwrap_err();
            assert_eq!(err.code(), tonic::Code::Unauthenticated);
            assert!(err.message().contains("empty"), "{}", err.message());
        }

        assert_eq!(
            run(dir.path().join("missing.tok").as_os_str())
                .unwrap_err()
                .code(),
            tonic::Code::Unauthenticated
        );

        let dir_err = run(dir.path().as_os_str()).unwrap_err();
        assert_eq!(dir_err.code(), tonic::Code::Unauthenticated);
        #[cfg(unix)]
        assert!(
            dir_err.message().contains("regular file"),
            "{}",
            dir_err.message()
        );

        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStrExt as _;
            let fifo = dir.path().join("token.fifo");
            let c_path = std::ffi::CString::new(fifo.as_os_str().as_bytes()).unwrap();
            // SAFETY: `c_path` is a valid NUL-terminated path for creating a temporary test FIFO.
            assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);
            let fifo_err = run(fifo.as_os_str()).unwrap_err();
            assert_eq!(fifo_err.code(), tonic::Code::Unauthenticated);
            assert!(
                fifo_err.message().contains("regular file"),
                "{}",
                fifo_err.message()
            );
        }

        let exact_max = dir.path().join("exact-max.tok");
        fs::write(&exact_max, "a".repeat(MAX_TOKEN_FILE_BYTES as usize)).unwrap();
        assert!(run(exact_max.as_os_str()).is_ok());

        let oversized = dir.path().join("oversized.tok");
        fs::write(&oversized, "s".repeat((MAX_TOKEN_FILE_BYTES as usize) + 1)).unwrap();
        let size_err = run(oversized.as_os_str()).unwrap_err();
        assert_eq!(size_err.code(), tonic::Code::Unauthenticated);
        assert!(
            size_err.message().contains("maximum size") && !size_err.message().contains("ssss")
        );

        for content in ["", "  \r\n\t "] {
            let f = dir.path().join("empty.tok");
            fs::write(&f, content).unwrap();
            let err = run(f.as_os_str()).unwrap_err();
            assert_eq!(err.code(), tonic::Code::Unauthenticated);
            assert!(err.message().contains("empty"), "{}", err.message());
        }

        let bad_utf8 = dir.path().join("bad-utf8.tok");
        fs::write(&bad_utf8, [b's', b'e', 0xff, 0xfe]).unwrap();
        let utf8_err = run(bad_utf8.as_os_str()).unwrap_err();
        assert_eq!(utf8_err.code(), tonic::Code::Unauthenticated);
        assert!(
            utf8_err.message().contains("UTF-8"),
            "{}",
            utf8_err.message()
        );

        for bad_tok in [
            "secret-leak\r\nX-Injected: 1",
            "secret-leak\nsecond-line",
            "secret-leak with-space",
            "secret-leak\twith-tab",
            "secret-leak\0nul",
            "secret-leak-é",
        ] {
            let f = dir.path().join("bad-chars.tok");
            fs::write(&f, bad_tok).unwrap();
            let err = run(f.as_os_str()).unwrap_err();
            assert_eq!(err.code(), tonic::Code::Unauthenticated);
            assert!(
                !err.message().contains("secret-leak") && !err.message().contains("X-Injected"),
                "error leaked token text: {}",
                err.message()
            );
        }

        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStrExt as _;
            let non_utf8_path = dir.path().join(OsStr::from_bytes(b"tok-\xff.txt"));
            fs::write(&non_utf8_path, "unix-non-utf8-path-tok\n").unwrap();
            assert_sensitive_auth(
                &run(non_utf8_path.as_os_str()).unwrap(),
                "Bearer unix-non-utf8-path-tok",
            );
        }

        // Poisoned cache mutex recovers cleanly without panicking.
        let poisoned = std::sync::Arc::new(TokenFileCache::new());
        let p_clone = std::sync::Arc::clone(&poisoned);
        let _ = std::thread::spawn(move || {
            let _guard = p_clone.entry.lock().unwrap();
            panic!("poison cache mutex");
        })
        .join();
        let valid = dir.path().join("valid.tok");
        fs::write(&valid, "after-poison\n").unwrap();
        let req = attach_bearer_token_with(
            Request::new(()),
            Some(valid.as_os_str()),
            || None,
            &poisoned,
            now,
            TOKEN_FILE_CACHE_TTL,
        )
        .unwrap();
        assert_sensitive_auth(&req, "Bearer after-poison");
    }

    #[tokio::test]
    async fn shared_runtime_executes_from_inside_tokio_and_sync_contexts() {
        let async_val =
            run_on_tokio(async { Ok::<_, Box<dyn std::error::Error + Send + Sync>>(42) })
                .await
                .expect("run_on_tokio should succeed inside #[tokio::test]");
        assert_eq!(async_val, 42);

        let sync_val = run_async(|| async { Ok(99) })
            .expect("run_async should not panic inside current_thread #[tokio::test]");
        assert_eq!(sync_val, 99);
    }

    #[test]
    fn client_interceptor_attaches_upstream_and_daemon_secret_headers() {
        let mut ic =
            ClientInterceptor::via_daemon_with_secret("http://127.0.0.1:8080", Some("s3cr3t"))
                .unwrap();
        let req = ic.call(Request::new(())).unwrap();
        assert_eq!(
            req.metadata()
                .get(UPSTREAM_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("http://127.0.0.1:8080")
        );
        assert_eq!(
            req.metadata()
                .get(DAEMON_SECRET_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("s3cr3t")
        );
        assert_eq!(
            req.metadata()
                .get(jj_server_common::DAEMON_WIRE_VERSION_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some(jj_server_common::DAEMON_WIRE_VERSION_STR)
        );
        assert!(
            !format!("{ic:?}").contains("s3cr3t"),
            "sensitive secret must be redacted in Debug"
        );

        let mut direct = ClientInterceptor::direct();
        let direct_req = direct.call(Request::new(())).unwrap();
        assert!(
            direct_req
                .metadata()
                .get(jj_server_common::DAEMON_WIRE_VERSION_HEADER)
                .is_none(),
            "direct server calls must not attach daemon wire-version metadata"
        );
    }

    #[tokio::test]
    async fn connect_channel_https_installs_crypto_provider_without_panicking() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);

        let err = connect_channel(format!("https://127.0.0.1:{port}"))
            .await
            .expect_err("connecting to closed local HTTPS port should fail cleanly without panic");
        assert!(
            !err.to_string().is_empty(),
            "expected transport error message"
        );
    }

    #[test]
    fn connect_channel_off_shared_runtime_does_not_populate_channel_pool() {
        use tonic_health::pb::HealthCheckRequest;
        use tonic_health::pb::health_check_response::ServingStatus;
        use tonic_health::pb::health_client::HealthClient;

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let url = run_async(move || async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?;
            let incoming =
                tonic::transport::server::TcpIncoming::from_listener(listener, true, None)
                    .map_err(|e| format!("incoming error: {e}"))?;
            let (mut reporter, health_service) = tonic_health::server::health_reporter();
            reporter
                .set_service_status("", tonic_health::ServingStatus::Serving)
                .await;
            tokio::spawn(async move {
                let _reporter = reporter;
                let _ = tonic::transport::Server::builder()
                    .add_service(health_service)
                    .serve_with_incoming_shutdown(incoming, async move {
                        let _ = shutdown_rx.await;
                    })
                    .await;
            });
            Ok(format!("http://{addr}"))
        })
        .unwrap();

        let ephemeral_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        ephemeral_rt.block_on(async {
            let ch = connect_channel(&url)
                .await
                .expect("connect_channel on ephemeral runtime should succeed");
            assert!(
                !CHANNEL_POOL.lock().unwrap().contains_key(&url),
                "connect_channel off SHARED_RUNTIME must not populate CHANNEL_POOL"
            );
            let resp = HealthClient::new(ch)
                .check(HealthCheckRequest {
                    service: String::new(),
                })
                .await
                .expect("unpooled channel on ephemeral runtime should serve RPCs");
            assert_eq!(resp.into_inner().status, ServingStatus::Serving as i32);
        });
        drop(ephemeral_rt);

        assert!(
            !CHANNEL_POOL.lock().unwrap().contains_key(&url),
            "CHANNEL_POOL must stay unpopulated after ephemeral runtime drops"
        );

        let url_shared = url.clone();
        run_async(move || async move {
            let ch = connect_channel(&url_shared).await?;
            assert!(
                CHANNEL_POOL.lock().unwrap().contains_key(&url_shared),
                "connect_channel on SHARED_RUNTIME should populate CHANNEL_POOL"
            );
            let resp = HealthClient::new(ch)
                .check(HealthCheckRequest {
                    service: String::new(),
                })
                .await?;
            assert_eq!(resp.into_inner().status, ServingStatus::Serving as i32);
            Ok(())
        })
        .expect("connect_channel on SHARED_RUNTIME should succeed after ephemeral runtime drops");

        evict_cached_channel(&url);
        let _ = shutdown_tx.send(());
    }

    #[tokio::test]
    async fn build_endpoint_https_ipv6_unbrackets_tls_server_name() {
        let endpoint = build_endpoint("https://[::1]:50051")
            .expect("https://[::1]:50051 should configure TLS cleanly");
        assert_eq!(endpoint.uri().host(), Some("[::1]"));
        let _channel = endpoint.connect_lazy();
    }

    #[test]
    fn config_resolution_stops_at_inner_jj_boundary_and_save_writes_directly() {
        let dir = tempfile::tempdir().unwrap();
        let outer_store = dir.path().join(".jj/repo/store");
        let outer_cfg = JjServerConfig {
            server_url: "http://127.0.0.1:8080".to_string(),
            repo_id: "outer-repo".to_string(),
            project_id: Some("outer-proj".to_string()),
        };
        outer_cfg.save_to_store(&outer_store).unwrap();

        // An inner non-JJ-Server `.jj/repo` directory must block parent traversal.
        let inner_ws = dir.path().join("inner");
        fs::create_dir_all(inner_ws.join(".jj/repo/store")).unwrap();
        assert_eq!(
            JjServerConfig::resolve_config_path(&inner_ws),
            None,
            "resolve_config_path must stop at an inner .jj/repo boundary"
        );
        assert_eq!(
            JjServerConfig::resolve_config_path(&inner_ws.join(".jj/working_copy")),
            None,
            "working_copy inside an inner non-JJ-Server repo must not inherit outer config"
        );

        // `save_to_store` must write directly into the target store path, leaving the outer
        // config intact.
        let nested_store = inner_ws.join(".jj/repo/store");
        let inner_cfg = JjServerConfig {
            server_url: "http://127.0.0.1:9090".to_string(),
            repo_id: "inner-repo".to_string(),
            project_id: None,
        };
        inner_cfg.save_to_store(&nested_store).unwrap();
        assert_eq!(
            JjServerConfig::load_from_store(&outer_store)
                .unwrap()
                .repo_id,
            "outer-repo"
        );
        assert_eq!(
            JjServerConfig::load_from_store(&nested_store)
                .unwrap()
                .repo_id,
            "inner-repo"
        );
    }

    #[test]
    fn config_resolution_ignores_unrelated_sibling_and_ancestor_store_configs() {
        let dir = tempfile::tempdir().unwrap();

        // Unrelated `store/config.toml` sitting alongside a valid JJ Server workspace.
        let bogus_store = dir.path().join("store");
        JjServerConfig {
            server_url: "http://127.0.0.1:1111".to_string(),
            repo_id: "bogus-unrelated".to_string(),
            project_id: None,
        }
        .save_to_store(&bogus_store)
        .unwrap();

        let ws = dir.path().join("ws");
        let real_store = ws.join(".jj/repo/store");
        let real_op_store = ws.join(".jj/repo/op_store");
        let real_wc = ws.join(".jj/working_copy");
        fs::create_dir_all(&real_op_store).unwrap();
        fs::create_dir_all(&real_wc).unwrap();
        JjServerConfig {
            server_url: "http://127.0.0.1:2222".to_string(),
            repo_id: "real-ws-repo".to_string(),
            project_id: Some("real-proj".to_string()),
        }
        .save_to_store(&real_store)
        .unwrap();

        for probe in [
            ws.as_path(),
            ws.join(".jj/repo").as_path(),
            real_op_store.as_path(),
            real_wc.as_path(),
        ] {
            let loaded = JjServerConfig::load_from_store(probe).unwrap();
            assert_eq!(
                loaded.repo_id,
                "real-ws-repo",
                "unrelated sibling store/config.toml must not shadow {}",
                probe.display()
            );
        }

        // Secondary workspace `.jj/repo` pointer file resolves to the real repo config.
        let secondary_ws = dir.path().join("ws2");
        fs::create_dir_all(secondary_ws.join(".jj/working_copy")).unwrap();
        fs::write(secondary_ws.join(".jj/repo"), "../../ws/.jj/repo").unwrap();
        assert_eq!(
            JjServerConfig::load_from_store(&secondary_ws)
                .unwrap()
                .repo_id,
            "real-ws-repo"
        );
        assert_eq!(
            JjServerConfig::load_from_store(&secondary_ws.join(".jj/working_copy"))
                .unwrap()
                .repo_id,
            "real-ws-repo"
        );

        // Non-JJ-Server directory nested within 5 levels of an unrelated `store/config.toml`
        // must return None instead of matching the ancestor `store/config.toml`.
        let unrelated_nested = dir.path().join("other/a/b");
        fs::create_dir_all(&unrelated_nested).unwrap();
        assert_eq!(
            JjServerConfig::resolve_config_path(&unrelated_nested),
            None,
            "unrelated ancestor store/config.toml must not match non-repo directories"
        );

        // Inner non-JJ-Server `.jj/repo/op_store` stops at its own `.jj/repo` boundary.
        let inner_non_server = ws.join("sub/.jj/repo/op_store");
        fs::create_dir_all(&inner_non_server).unwrap();
        assert_eq!(
            JjServerConfig::resolve_config_path(&inner_non_server),
            None,
            "inner non-JJ-Server .jj/repo/op_store must not inherit outer workspace config"
        );
    }
}
