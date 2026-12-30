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
//! [`run_on_tokio`] bridges `jj_lib`'s executor-agnostic async traits onto
//! [`SHARED_RUNTIME`] via non-blocking `JoinHandle` awaits, while [`run_async`] bridges
//! synchronous initialization entry points safely from any thread context.
//! Every channel is dialled and pooled by a canonical [`Origin`], and [`ClientInterceptor`]
//! attaches only that origin's credential decision from `jj-server-client-auth`; the raw
//! repository URL is never dialled. Credentials go to jj-server-daemon only over its Unix
//! socket, marked when the user allowed plaintext to the upstream.

use std::collections::HashMap;
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex, Once, OnceLock};
use std::time::{Duration, Instant};

pub use jj_server_client_auth::{
    AuthDiagnosis, AuthProblem, AuthStatus, diagnose_status, find_auth_diagnosis,
};
use jj_server_client_auth::{ClientAuth, Origin, OriginCredential, PLAINTEXT_MARKER_HEADER};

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

/// Attaches the per-origin credential decision, and the daemon routing headers when routed
/// through jj-server-daemon, to every request. There is no URL-less constructor: the
/// credential decision names the origin the channel dials.
#[derive(Clone, Debug)]
pub struct ClientInterceptor {
    credential: Arc<OriginCredential>,
    daemon_upstream: Option<MetadataValue<tonic::metadata::Ascii>>,
    daemon_secret: Option<MetadataValue<tonic::metadata::Ascii>>,
}

impl ClientInterceptor {
    /// For a channel that dials `credential.origin()` directly.
    pub fn direct(credential: Arc<OriginCredential>) -> Self {
        Self {
            credential,
            daemon_upstream: None,
            daemon_secret: None,
        }
    }

    /// For a channel to jj-server-daemon that forwards to `credential.origin()`.
    pub fn via_daemon_with_secret(
        credential: Arc<OriginCredential>,
        secret: Option<&str>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let val = MetadataValue::try_from(credential.origin().as_str())?;
        let daemon_secret = match secret {
            Some(s) if !s.is_empty() => {
                let mut sv = MetadataValue::try_from(s)?;
                sv.set_sensitive(true);
                Some(sv)
            }
            _ => None,
        };
        Ok(Self {
            credential,
            daemon_upstream: Some(val),
            daemon_secret,
        })
    }

    pub fn origin(&self) -> &Origin {
        self.credential.origin()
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
            if self.credential.sends_plaintext() {
                req.metadata_mut()
                    .insert(PLAINTEXT_MARKER_HEADER, MetadataValue::from_static("1"));
            }
        }
        if let Some(secret) = &self.daemon_secret {
            req.metadata_mut()
                .insert(DAEMON_SECRET_HEADER, secret.clone());
        }
        jj_server_common::telemetry::inject_current_context(req.metadata_mut());
        if let Some(value) = self.credential.authorization().map_err(|e| e.to_status())? {
            req.metadata_mut().insert("authorization", value);
        }
        Ok(req)
    }
}

/// The channel under a client. A call on a jj-server-daemon route that fails before its response
/// arrives, other than by its own deadline, marks the daemon unavailable for this process, as
/// [`read_with_direct_retry`] does for a read: a failed write is not retried, but the RPCs after
/// it go directly instead of waiting on a daemon that stopped. A failure after the response
/// headers is not seen here.
pub type RoutedChannel = MapErr<Channel, fn(tonic::transport::Error) -> tonic::transport::Error>;

/// A channel that reacts to the server's authentication statuses for its origin: it replaces
/// a rejected token and retries once, and replaces it on `not-admitted` (see [`AuthStatus`]).
pub type AuthChannel = AuthStatus<RoutedChannel>;
pub type AuthBackendClient =
    BackendServiceClient<InterceptedService<AuthChannel, ClientInterceptor>>;
pub type AuthOpStoreClient =
    OpStoreServiceClient<InterceptedService<AuthChannel, ClientInterceptor>>;
pub type AuthWorkspaceClient =
    WorkspaceServiceClient<InterceptedService<AuthChannel, ClientInterceptor>>;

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

/// Returns whether `err` says the repository is absent, or may be: the server answers a caller
/// confined to some projects with `not-authorized` both for an absent repository and for one it
/// may not read. Only for a caller about to register the repository, where the server decides
/// again and refuses one that exists elsewhere.
pub fn is_repo_absent_or_hidden(err: &(dyn std::error::Error + 'static)) -> bool {
    use jj_server_client_auth::{AuthProblem, find_auth_diagnosis};
    is_grpc_not_found(err)
        || find_auth_diagnosis(err).is_some_and(|d| d.problem == AuthProblem::NotAuthorized)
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

fn build_endpoint(origin: &Origin) -> Result<Endpoint, Box<dyn std::error::Error + Send + Sync>> {
    // gRPC servers enforce a default 5-minute minimum ping interval and reject pings when no
    // streams are active (`too_many_pings`), so omit `keep_alive_while_idle`.
    let mut endpoint = Endpoint::from_shared(origin.as_str().to_string())?
        .tcp_nodelay(true)
        .http2_keep_alive_interval(Duration::from_secs(300))
        .keep_alive_timeout(Duration::from_secs(20));

    if origin.is_https() {
        ensure_rustls_crypto_provider();
        let mut tls = ClientTlsConfig::new().with_native_roots();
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

/// Connects or reuses a pooled HTTP/2 gRPC [`Channel`] for `origin`.
/// Uses [`CHANNEL_POOL`] only when awaited inside [`SHARED_RUNTIME`] (via
/// [`run_on_tokio`] or [`run_async`]); callers on other Tokio runtimes receive a
/// fresh unpooled [`Channel`] bound to their runtime so short-lived runtimes cannot
/// poison the process-wide pool with a dead connection after shutdown.
pub async fn connect_channel(
    origin: &Origin,
) -> Result<Channel, Box<dyn std::error::Error + Send + Sync>> {
    let key = origin.as_str();
    let on_shared_runtime = is_on_shared_runtime();
    if on_shared_runtime && let Some(existing) = CHANNEL_POOL.lock().unwrap().get(key).cloned() {
        return Ok(existing);
    }

    let endpoint = build_endpoint(origin)?;
    // `localhost` is dialled at a literal loopback address, never through the resolver.
    let channel = jj_server_client_auth::dial::connect(&endpoint, Duration::from_secs(10)).await?;
    if !on_shared_runtime {
        return Ok(channel);
    }
    let mut pool = CHANNEL_POOL.lock().unwrap();
    Ok(pool
        .entry(key.to_string())
        .or_insert_with(|| channel.clone())
        .clone())
}

/// [`find_auth_diagnosis`], also looking inside jj's transparent error wrappers (such as
/// `RepoInitError::Backend`, `BackendInitError` or `OpStoreError::Other`), whose `source`
/// skips the error they wrap. Callers print the diagnosis instead of the error's `Debug` or a
/// status's `Display`, which show its metadata, the local-failure marker and its seal
/// included. Only the jj wrappers listed in `transparent_inner` are looked through.
pub fn find_auth_diagnosis_deep(err: &(dyn std::error::Error + 'static)) -> Option<AuthDiagnosis> {
    std::iter::successors(Some(err), |e| e.source()).find_map(|e| {
        find_auth_diagnosis(e).or_else(|| transparent_inner(e).and_then(find_auth_diagnosis_deep))
    })
}

/// Whether `err` says that talking to the server failed, looking inside jj's error wrappers like
/// [`find_auth_diagnosis_deep`]. `CANCELLED`, `INTERNAL` and `UNKNOWN` count, since a broken
/// connection gives them too, so this can also be an error the server answered with.
pub fn is_transport_failure_deep(err: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(err), |e| e.source()).any(|e| {
        e.is::<tonic::transport::Error>()
            || e.downcast_ref::<Status>().is_some_and(|status| {
                matches!(
                    status.code(),
                    tonic::Code::Unavailable
                        | tonic::Code::Cancelled
                        | tonic::Code::Internal
                        | tonic::Code::Unknown
                )
            })
            || transparent_inner(e).is_some_and(is_transport_failure_deep)
    })
}

/// The error a transparent jj wrapper holds, which its `source` does not return.
fn transparent_inner<'a>(
    e: &'a (dyn std::error::Error + 'static),
) -> Option<&'a (dyn std::error::Error + 'static)> {
    use jj_lib::backend::{BackendError, BackendInitError, BackendLoadError};
    use jj_lib::index::IndexError;
    use jj_lib::op_store::OpStoreError;
    use jj_lib::op_walk::OpsetEvaluationError;
    use jj_lib::repo::{EditCommitError, RepoLoaderError};
    use jj_lib::store_factories::{RepoInitError, StoreLoadError};
    use jj_lib::working_copy::SnapshotError;
    use jj_lib::workspace::WorkspaceInitError;
    use jj_lib::workspace_store::WorkspaceStoreError;

    type Dyn = dyn std::error::Error + 'static;
    fn boxed<'a>(b: &'a (dyn std::error::Error + Send + Sync + 'static)) -> &'a Dyn {
        b
    }
    if let Some(BackendInitError(b)) = e.downcast_ref() {
        return Some(boxed(b.as_ref()));
    }
    if let Some(BackendLoadError(b)) = e.downcast_ref() {
        return Some(boxed(b.as_ref()));
    }
    if let Some(BackendError::Other(b)) = e.downcast_ref() {
        return Some(boxed(b.as_ref()));
    }
    if let Some(OpStoreError::Other(b)) = e.downcast_ref() {
        return Some(boxed(b.as_ref()));
    }
    if let Some(IndexError::Other(b)) = e.downcast_ref() {
        return Some(boxed(b.as_ref()));
    }
    if let Some(WorkspaceStoreError::Other(b)) = e.downcast_ref() {
        return Some(boxed(b.as_ref()));
    }
    if let Some(SnapshotError::BackendError(inner)) = e.downcast_ref() {
        return Some(inner as &Dyn);
    }
    if let Some(err) = e.downcast_ref::<RepoInitError>() {
        return match err {
            RepoInitError::Backend(inner) => Some(inner as &Dyn),
            RepoInitError::OpHeadsStore(inner) => Some(inner as &Dyn),
            _ => None,
        };
    }
    if let Some(err) = e.downcast_ref::<RepoLoaderError>() {
        return match err {
            RepoLoaderError::Backend(inner) => Some(inner as &Dyn),
            RepoLoaderError::Index(inner) => Some(inner as &Dyn),
            RepoLoaderError::OpHeadsStoreError(inner) => Some(inner as &Dyn),
            RepoLoaderError::OpStore(inner) => Some(inner as &Dyn),
            RepoLoaderError::TransactionCommit(inner) => Some(inner as &Dyn),
            _ => None,
        };
    }
    if let Some(err) = e.downcast_ref::<EditCommitError>() {
        return match err {
            EditCommitError::BackendError(inner) => Some(inner as &Dyn),
            EditCommitError::IndexError(inner) => Some(inner as &Dyn),
            _ => None,
        };
    }
    if let Some(err) = e.downcast_ref::<OpsetEvaluationError>() {
        return match err {
            OpsetEvaluationError::OpHeadsStore(inner) => Some(inner as &Dyn),
            OpsetEvaluationError::OpStore(inner) => Some(inner as &Dyn),
            _ => None,
        };
    }
    if let Some(err) = e.downcast_ref::<WorkspaceInitError>() {
        return match err {
            WorkspaceInitError::CheckOutCommit(inner) => Some(inner as &Dyn),
            WorkspaceInitError::OpHeadsStore(inner) => Some(inner as &Dyn),
            WorkspaceInitError::WorkspaceStore(inner) => Some(inner as &Dyn),
            _ => None,
        };
    }
    if let Some(StoreLoadError::Backend(inner)) = e.downcast_ref() {
        return Some(inner as &Dyn);
    }
    None
}

/// Removes any cached HTTP/2 channel for `server_url` from the process-wide pool.
pub fn evict_cached_channel(server_url: &str) {
    if let Ok(origin) = Origin::parse(server_url) {
        CHANNEL_POOL.lock().unwrap().remove(origin.as_str());
    }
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

/// Parses `server_url` and makes the credential decision for its origin. A `gcloud` or
/// `gce_metadata` credential has no token until [`OriginCredential::prepare`] is awaited;
/// the `connect_*_client` functions do that, and direct users of [`ClientInterceptor`] must.
pub fn credential_for_url(
    server_url: &str,
) -> Result<Arc<OriginCredential>, Box<dyn std::error::Error + Send + Sync>> {
    ClientAuth::global()
        .for_url(server_url)
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e.to_status()) })
}

/// Whether a daemon connection is the per-user Unix socket. A credential is sent to the daemon
/// only over that socket; a loopback TCP hop is used for credential-free requests only.
fn daemon_hop_carries_credentials(info: &crate::daemon_client::DaemonRuntimeInfo) -> bool {
    if cfg!(unix) {
        info.socket_path.is_some()
    } else {
        // Windows has only the secret-authenticated loopback TCP transport.
        true
    }
}

/// Whether a request with `credential` may go through the daemon reached as `info`: always
/// without a credential, and with one only over a hop that may carry it.
fn may_use_daemon_hop(
    credential: &OriginCredential,
    info: &crate::daemon_client::DaemonRuntimeInfo,
) -> bool {
    !credential.has_credential() || daemon_hop_carries_credentials(info)
}

/// The interceptor for requests with `credential` through the daemon reached as `info`; `None`
/// when they must go directly to jj-server (see [`may_use_daemon_hop`]).
fn daemon_interceptor(
    credential: &Arc<OriginCredential>,
    info: &crate::daemon_client::DaemonRuntimeInfo,
) -> Option<ClientInterceptor> {
    if !may_use_daemon_hop(credential, info) {
        return None;
    }
    ClientInterceptor::via_daemon_with_secret(Arc::clone(credential), info.secret.as_deref()).ok()
}

pub(crate) async fn connect_routed_channel_for(
    credential: Arc<OriginCredential>,
) -> Result<(RoutedChannel, ClientInterceptor), Box<dyn std::error::Error + Send + Sync>> {
    // A `gcloud` or `gce_metadata` source fetches here, off the request path; the interceptor
    // then reads the warm token. The refresh task lives on the shared runtime, which outlives
    // any caller's runtime.
    credential
        .prepare()
        .await
        // Not boxed here: `?` would wrap a `Box<Status>` once more, and the lookups for a
        // `Status` in the error (`find_auth_diagnosis`) would miss it.
        .map_err(|e| e.to_status())?;
    if let Some(task) = credential.refresh_task() {
        spawn_on_shared_runtime(task);
    }
    let (force_direct, via_daemon) = READ_ROUTE
        .try_with(|(force, flag)| (*force, Some(Arc::clone(flag))))
        .unwrap_or((false, None));
    if !force_direct
        && is_daemon_enabled()
        && let Ok((info, daemon_ch)) = connect_or_spawn_daemon(credential.origin().as_str()).await
        && let Some(interceptor) = daemon_interceptor(&credential, &info)
    {
        if let Some(flag) = via_daemon {
            flag.store(true, Ordering::Relaxed);
        }
        return Ok((
            MapErr::new(daemon_ch, mark_daemon_unavailable_on_error),
            interceptor,
        ));
    }

    let channel = connect_channel(credential.origin()).await?;
    Ok((
        MapErr::new(channel, std::convert::identity),
        ClientInterceptor::direct(credential),
    ))
}

async fn connect_routed_channel(
    server_url: impl Into<String>,
) -> Result<(RoutedChannel, ClientInterceptor), Box<dyn std::error::Error + Send + Sync>> {
    let credential = credential_for_url(&server_url.into())?;
    connect_routed_channel_for(credential).await
}

pub async fn connect_backend_client(
    server_url: impl Into<String>,
) -> Result<AuthBackendClient, Box<dyn std::error::Error + Send + Sync>> {
    let (channel, interceptor) = connect_routed_channel(server_url).await?;
    let channel = AuthStatus::new(channel, Arc::clone(&interceptor.credential));
    Ok(BackendServiceClient::with_interceptor(channel, interceptor)
        .max_decoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES)
        .max_encoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES))
}

pub async fn connect_op_store_client(
    server_url: impl Into<String>,
) -> Result<AuthOpStoreClient, Box<dyn std::error::Error + Send + Sync>> {
    let (channel, interceptor) = connect_routed_channel(server_url).await?;
    let channel = AuthStatus::new(channel, Arc::clone(&interceptor.credential));
    Ok(OpStoreServiceClient::with_interceptor(channel, interceptor)
        .max_decoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES)
        .max_encoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES))
}

pub async fn connect_workspace_client(
    server_url: impl Into<String>,
) -> Result<AuthWorkspaceClient, Box<dyn std::error::Error + Send + Sync>> {
    let (channel, interceptor) = connect_routed_channel(server_url).await?;
    let channel = AuthStatus::new(channel, Arc::clone(&interceptor.credential));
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
    use super::*;

    /// Only `NOT_FOUND` and the server's `not-authorized` let `jj server init --create` go on to
    /// register the repository.
    #[test]
    fn only_not_found_and_not_authorized_can_mean_an_absent_repository() {
        use jj_server_client_auth::{AuthError, LOCAL_DAEMON_REASON, LocalFailure};
        use jj_server_common::{
            AUTH_REASON_HEADER, AUTH_REASON_NOT_ADMITTED, AUTH_REASON_NOT_AUTHORIZED,
        };
        let refused = |code, reason: Option<&str>| {
            let mut metadata = tonic::metadata::MetadataMap::new();
            if let Some(reason) = reason {
                metadata.insert(AUTH_REASON_HEADER, reason.parse().unwrap());
            }
            Status::with_metadata(code, "refused", metadata)
        };
        let denied = tonic::Code::PermissionDenied;
        let unauthenticated = tonic::Code::Unauthenticated;
        let local = Status::from(AuthError::new(LocalFailure::Unbound, "not bound"));
        for (status, goes_on, problem) in [
            (Status::not_found("no such repository"), true, None),
            (
                refused(denied, Some(AUTH_REASON_NOT_AUTHORIZED)),
                true,
                Some(AuthProblem::NotAuthorized),
            ),
            (
                refused(denied, Some(AUTH_REASON_NOT_ADMITTED)),
                false,
                Some(AuthProblem::NotAdmitted),
            ),
            (
                refused(denied, Some(LOCAL_DAEMON_REASON)),
                false,
                Some(AuthProblem::DaemonRefused),
            ),
            (
                refused(denied, Some("some-new-reason")),
                false,
                Some(AuthProblem::Denied),
            ),
            (refused(denied, None), false, Some(AuthProblem::Denied)),
            (
                refused(unauthenticated, None),
                false,
                Some(AuthProblem::CredentialRejected),
            ),
            (
                local,
                false,
                Some(AuthProblem::Local(LocalFailure::Unbound)),
            ),
            (Status::unavailable("down"), false, None),
        ] {
            assert_eq!(diagnose_status(&status).map(|d| d.problem), problem);
            assert_eq!(is_repo_absent_or_hidden(&status), goes_on, "{status:?}");
        }
    }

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

    fn unauthenticated(url: &str) -> Arc<OriginCredential> {
        OriginCredential::unauthenticated(Origin::parse(url).unwrap())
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
            .in_scope(|| {
                ClientInterceptor::direct(unauthenticated("http://127.0.0.1:1"))
                    .call(Request::new(()))
            })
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
        let mut ic = ClientInterceptor::via_daemon_with_secret(
            unauthenticated("http://127.0.0.1:8080"),
            Some("s3cr3t"),
        )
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

        let mut direct = ClientInterceptor::direct(unauthenticated("http://127.0.0.1:8080"));
        let direct_req = direct.call(Request::new(())).unwrap();
        assert!(
            direct_req
                .metadata()
                .get(jj_server_common::DAEMON_WIRE_VERSION_HEADER)
                .is_none(),
            "direct server calls must not attach daemon wire-version metadata"
        );
    }

    type SeenHeaders = Arc<Mutex<Vec<(Option<String>, Option<String>)>>>;

    /// A loopback health server recording each request's `authorization` and plaintext marker.
    fn capturing_server() -> (String, SeenHeaders, tokio::sync::oneshot::Sender<()>) {
        let seen: SeenHeaders = Arc::default();
        let seen_srv = Arc::clone(&seen);
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let url = run_async(move || async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?;
            let incoming =
                tonic::transport::server::TcpIncoming::from_listener(listener, true, None)
                    .map_err(|e| format!("incoming error: {e}"))?;
            let (reporter, health_service) = tonic_health::server::health_reporter();
            let record = move |req: Request<()>| {
                let get = |name: &str| {
                    req.metadata()
                        .get(name)
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_string)
                };
                seen_srv
                    .lock()
                    .unwrap()
                    .push((get("authorization"), get(PLAINTEXT_MARKER_HEADER)));
                Ok(req)
            };
            tokio::spawn(async move {
                let _reporter = reporter;
                let _ = tonic::transport::Server::builder()
                    .layer(tonic::service::interceptor(record))
                    .add_service(health_service)
                    .serve_with_incoming_shutdown(incoming, async move {
                        let _ = shutdown_rx.await;
                    })
                    .await;
            });
            Ok(format!("http://{addr}"))
        })
        .unwrap();
        (url, seen, shutdown_tx)
    }

    fn health_check(credential: Arc<OriginCredential>) {
        use tonic_health::pb::HealthCheckRequest;
        use tonic_health::pb::health_client::HealthClient;
        run_async(move || async move {
            let channel = connect_channel(credential.origin()).await?;
            HealthClient::with_interceptor(channel, ClientInterceptor::direct(credential))
                .check(HealthCheckRequest {
                    service: String::new(),
                })
                .await?;
            Ok(())
        })
        .unwrap();
    }

    /// One process, two repositories on two loopback origins: only the origin bound in the
    /// credentials file receives the credential, and the decision for the other fails. That
    /// the connect functions stop on that failure before dialling is covered end to end by the
    /// `elsewhere` probe in `server/tests/test_client_credentials.rs`, which goes through them.
    #[test]
    fn credentials_reach_only_the_bound_origin_per_repository() {
        use jj_server_client_auth::{CredentialsFile, LegacyEnv};

        let (bound_url, bound_seen, stop_bound) = capturing_server();
        let other_url = "http://127.0.0.1:9";
        let dir = tempfile::tempdir().unwrap();
        let tok = dir.path().join("tok");
        fs::write(&tok, "bound-token\n").unwrap();
        let file = CredentialsFile::parse(
            Path::new("/cfg/credentials.toml"),
            &format!(
                "[[origin]]\nurl = \"{bound_url}/\"\nsource = \"token_file\"\ntoken_file = \"{}\"\n",
                tok.display()
            ),
        )
        .map(Some);
        let auth = ClientAuth::new(file, LegacyEnv::default());
        health_check(auth.for_url(&bound_url).unwrap());
        let err = auth.for_url(other_url).unwrap_err();
        assert_eq!(err.kind(), jj_server_client_auth::LocalFailure::Unbound);
        assert!(err.message().contains(other_url), "{err}");
        assert_eq!(
            bound_seen.lock().unwrap().as_slice(),
            &[(Some("Bearer bound-token".to_string()), None)]
        );
        evict_cached_channel(&bound_url);
        let _ = stop_bound.send(());
    }

    /// A credentialed request goes through the daemon only over its Unix socket; the loopback
    /// TCP hop carries credential-free requests only (Windows has no other transport).
    #[test]
    fn credentials_use_the_daemon_only_over_its_unix_socket() {
        use jj_server_client_auth::{CredentialsFile, LegacyEnv};

        let dir = tempfile::tempdir().unwrap();
        let tok = dir.path().join("tok");
        fs::write(&tok, "t\n").unwrap();
        let file = CredentialsFile::parse(
            Path::new("/cfg/credentials.toml"),
            &format!(
                "[[origin]]\nurl = \"https://jj.example\"\nsource = \"token_file\"\n\
                 token_file = \"{}\"\n",
                tok.display()
            ),
        )
        .map(Some);
        let auth = ClientAuth::new(file, LegacyEnv::default());
        let credentialed = auth.for_url("https://jj.example").unwrap();
        assert!(credentialed.has_credential());
        let anonymous = unauthenticated("https://jj.example");
        let info = |socket: bool| crate::daemon_client::DaemonRuntimeInfo {
            pid: 1,
            socket_path: socket.then(|| "/run/user/1/jj-server/daemon.sock".to_string()),
            tcp_addr: Some("http://127.0.0.1:50051".to_string()),
            cache_dir: String::new(),
            stats_path: String::new(),
            default_upstream: None,
            started_unix_secs: 1,
            secret: Some("s".to_string()),
            wire_version: jj_server_common::DAEMON_WIRE_VERSION,
        };
        assert!(may_use_daemon_hop(&credentialed, &info(true)));
        assert!(may_use_daemon_hop(&anonymous, &info(true)));
        assert!(may_use_daemon_hop(&anonymous, &info(false)));
        assert_eq!(
            may_use_daemon_hop(&credentialed, &info(false)),
            !cfg!(unix),
            "a credential must not cross the loopback TCP hop on Unix"
        );
        // The router gets its daemon interceptor only through this check.
        assert!(daemon_interceptor(&credentialed, &info(true)).is_some());
        assert_eq!(
            daemon_interceptor(&credentialed, &info(false)).is_some(),
            !cfg!(unix)
        );
    }

    /// A `gcloud` source end to end: the lib fetches the token before the first request (the
    /// interceptor never runs gcloud) and the bound origin receives it; until then the
    /// interceptor fails closed with a local, marked status.
    #[cfg(unix)]
    #[test]
    fn a_gcloud_credential_is_fetched_before_requests_and_sent_to_its_origin() {
        use std::os::unix::fs::PermissionsExt as _;

        use jj_server_client_auth::{CredentialsFile, LegacyEnv, LocalFailure};

        const TOKEN: &str = "eyJhbGciOiJSUzI1NiJ9.\
            eyJleHAiOiA0MTAyNDQ0ODAwLCAiZW1haWwiOiAiYWxpY2VAZXhhbXBsZS5jb20ifQ.c2ln";
        let (url, seen, stop) = capturing_server();
        let dir = tempfile::tempdir().unwrap();
        let gcloud = dir.path().join("gcloud");
        fs::write(&gcloud, format!("#!/bin/sh\necho {TOKEN}\n")).unwrap();
        fs::set_permissions(&gcloud, fs::Permissions::from_mode(0o755)).unwrap();
        let file = CredentialsFile::parse(
            Path::new("/cfg/credentials.toml"),
            &format!(
                "[[origin]]\nurl = \"{url}\"\nsource = \"gcloud\"\naccount = \"alice@example.com\"\n\
                 gcloud_path = \"{}\"\n",
                gcloud.display()
            ),
        )
        .map(Some);
        let auth = ClientAuth::new(file, LegacyEnv::default());
        let credential = auth.for_url(&url).unwrap();
        let status = credential.authorization().unwrap_err().to_status();
        assert_eq!(
            LocalFailure::from_metadata(status.metadata()),
            Some(LocalFailure::TokenUnavailable)
        );
        let prepared = Arc::clone(&credential);
        run_async(move || async move {
            prepared.prepare().await?;
            Ok(())
        })
        .unwrap();
        health_check(credential);
        assert_eq!(
            seen.lock().unwrap().as_slice(),
            &[(Some(format!("Bearer {TOKEN}")), None)]
        );
        evict_cached_channel(&url);
        let _ = stop.send(());
    }

    type Verdict = Arc<dyn Fn(Option<&str>) -> Result<(), Status> + Send + Sync>;

    /// A health server that hands every request's `authorization` to `verdict` and records it.
    fn scripted_server(
        verdict: Verdict,
    ) -> (String, SeenHeaders, tokio::sync::oneshot::Sender<()>) {
        let seen: SeenHeaders = Arc::default();
        let seen_srv = Arc::clone(&seen);
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let url = run_async(move || async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?;
            let incoming =
                tonic::transport::server::TcpIncoming::from_listener(listener, true, None)
                    .map_err(|e| format!("incoming error: {e}"))?;
            let (reporter, health_service) = tonic_health::server::health_reporter();
            let check = move |req: Request<()>| {
                let auth = req
                    .metadata()
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                seen_srv.lock().unwrap().push((auth.clone(), None));
                verdict(auth.as_deref()).map(|()| req)
            };
            tokio::spawn(async move {
                let _reporter = reporter;
                let _ = tonic::transport::Server::builder()
                    .layer(tonic::service::interceptor(check))
                    .add_service(health_service)
                    .serve_with_incoming_shutdown(incoming, async {
                        let _ = shutdown_rx.await;
                    })
                    .await;
            });
            Ok(format!("http://{addr}"))
        })
        .unwrap();
        (url, seen, shutdown_tx)
    }

    fn refused(code: tonic::Code, reason: Option<&'static str>) -> Status {
        let mut md = tonic::metadata::MetadataMap::new();
        if let Some(reason) = reason {
            md.insert(
                jj_server_common::AUTH_REASON_HEADER,
                reason.parse().unwrap(),
            );
        }
        Status::with_metadata(code, "refused by the test server", md)
    }

    const T1: &str = "eyJhbGciOiJSUzI1NiJ9.\
        eyJleHAiOiA0MTAyNDQ0ODAwLCAiZW1haWwiOiAiYWxpY2VAZXhhbXBsZS5jb20iLCAibiI6IDF9.c2ln";
    const T2: &str = "eyJhbGciOiJSUzI1NiJ9.\
        eyJleHAiOiA0MTAyNDQ0ODAwLCAiZW1haWwiOiAiYWxpY2VAZXhhbXBsZS5jb20iLCAibiI6IDJ9.c2ln";

    /// A `gcloud` credential for `url` whose fake gcloud prints `T1` on its first run and
    /// `T2` afterwards; returns it and a counter of gcloud runs.
    #[cfg(unix)]
    fn gcloud_credential(
        url: &str,
        dir: &Path,
    ) -> (Arc<OriginCredential>, impl Fn() -> usize + use<>) {
        gcloud_credential_then(url, dir, T2, false)
    }

    /// Writes a fake gcloud into `dir` (see [`gcloud_credential_then`]) and returns its path.
    #[cfg(unix)]
    fn fake_gcloud(dir: &Path, later: &str, gated: bool) -> PathBuf {
        use std::os::unix::fs::PermissionsExt as _;

        let runs = dir.join("runs");
        let gcloud = dir.join("gcloud");
        fs::write(
            &gcloud,
            format!(
                "#!/bin/sh\necho run >> '{r}'\nif [ \"$(wc -l < '{r}')\" -le 1 ]; then echo {T1}; \
                 else {wait} echo {later}; fi\n",
                r = runs.display(),
                wait = if gated {
                    format!(
                        "while [ ! -e '{go}' ]; do sleep 0.01; done; rm -f '{go}';",
                        go = dir.join("go").display()
                    )
                } else {
                    String::new()
                }
            ),
        )
        .unwrap();
        fs::set_permissions(&gcloud, fs::Permissions::from_mode(0o755)).unwrap();
        gcloud
    }

    /// Like [`gcloud_credential`], printing `later` on every run after the first. With
    /// `gated`, a later run waits for a file `go` in `dir` first (and removes it), so a test
    /// can act while a fetch is running without depending on timing.
    #[cfg(unix)]
    fn gcloud_credential_then(
        url: &str,
        dir: &Path,
        later: &str,
        gated: bool,
    ) -> (Arc<OriginCredential>, impl Fn() -> usize + use<>) {
        use jj_server_client_auth::{CredentialsFile, LegacyEnv};

        let runs = dir.join("runs");
        let gcloud = fake_gcloud(dir, later, gated);
        let file = CredentialsFile::parse(
            Path::new("/cfg/credentials.toml"),
            &format!(
                "[[origin]]\nurl = \"{url}\"\nsource = \"gcloud\"\naccount = \"alice@example.com\"\n\
                 gcloud_path = \"{}\"\n",
                gcloud.display()
            ),
        )
        .map(Some);
        let credential = ClientAuth::new(file, LegacyEnv::default())
            .for_url(url)
            .unwrap();
        let count = move || {
            fs::read_to_string(&runs)
                .map(|s| s.lines().count())
                .unwrap_or(0)
        };
        (credential, count)
    }

    /// One health check through [`AuthStatus`] and the interceptor, as the lib's clients do.
    fn checked_call(credential: Arc<OriginCredential>) -> Result<(), Status> {
        use tonic_health::pb::HealthCheckRequest;
        use tonic_health::pb::health_client::HealthClient;
        run_async(move || async move {
            credential.prepare().await?;
            let channel = AuthStatus::new(
                connect_channel(credential.origin()).await?,
                Arc::clone(&credential),
            );
            let outcome =
                HealthClient::with_interceptor(channel, ClientInterceptor::direct(credential))
                    .check(HealthCheckRequest {
                        service: String::new(),
                    })
                    .await
                    .map(|_| ());
            Ok(outcome)
        })
        .unwrap()
    }

    /// Health checks on one client connected once, with the refresh task running, as a
    /// long-lived caller holds it; `between` runs after each call. Returns each outcome.
    fn calls_on_one_client(
        credential: Arc<OriginCredential>,
        calls: usize,
        between: impl Fn(usize) + Send + Sync + 'static,
    ) -> Vec<Result<(), Status>> {
        use tonic_health::pb::HealthCheckRequest;
        use tonic_health::pb::health_client::HealthClient;
        run_async(move || async move {
            credential.prepare().await?;
            let refresh = tokio::spawn(credential.refresh_task().unwrap());
            let channel = AuthStatus::new(
                connect_channel(credential.origin()).await?,
                Arc::clone(&credential),
            );
            let mut client =
                HealthClient::with_interceptor(channel, ClientInterceptor::direct(credential));
            let mut outcomes = Vec::new();
            for i in 0..calls {
                let request = HealthCheckRequest {
                    service: String::new(),
                };
                outcomes.push(client.check(request).await.map(|_| ()));
                tokio::task::block_in_place(|| between(i));
            }
            refresh.abort();
            Ok(outcomes)
        })
        .unwrap()
    }

    /// Polls `done` until it holds; fails the test after 10 s.
    async fn wait_until(done: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !done() {
            assert!(std::time::Instant::now() < deadline, "timed out waiting");
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    fn auth_of(seen: &SeenHeaders) -> Vec<String> {
        seen.lock()
            .unwrap()
            .iter()
            .map(|(a, _)| a.clone().unwrap_or_default())
            .collect()
    }

    /// Error table, `UNAUTHENTICATED`: the token is dropped and the call retried once with a
    /// fresh one; a second rejection is final and carries the source's login hint. An unknown
    /// reason on `UNAUTHENTICATED` is handled the same way.
    #[cfg(unix)]
    #[test]
    fn a_rejected_token_is_replaced_and_the_call_retried_once() {
        let (url, seen, stop) = scripted_server(Arc::new(|auth| match auth {
            Some(a) if a == format!("Bearer {T2}") => Ok(()),
            _ => Err(refused(tonic::Code::Unauthenticated, None)),
        }));
        let dir = tempfile::tempdir().unwrap();
        let (credential, runs) = gcloud_credential(&url, dir.path());
        checked_call(credential).unwrap();
        assert_eq!(
            auth_of(&seen),
            [format!("Bearer {T1}"), format!("Bearer {T2}")]
        );
        assert_eq!(runs(), 2);
        evict_cached_channel(&url);
        let _ = stop.send(());

        let (url, seen, stop) = scripted_server(Arc::new(|_| {
            Err(refused(
                tonic::Code::Unauthenticated,
                Some("some-future-reason"),
            ))
        }));
        let dir = tempfile::tempdir().unwrap();
        let (credential, _runs) = gcloud_credential(&url, dir.path());
        let status = checked_call(credential).unwrap_err();
        assert_eq!(seen.lock().unwrap().len(), 2, "exactly one retry");
        let diagnosis = diagnose_status(&status).unwrap();
        assert_eq!(diagnosis.problem, AuthProblem::CredentialRejected);
        assert_eq!(
            diagnosis.hint.as_deref(),
            Some("Run `gcloud auth login alice@example.com`.")
        );
        assert!(
            diagnosis
                .to_string()
                .starts_with("jj-server rejected the credential")
        );
        evict_cached_channel(&url);
        let _ = stop.send(());
    }

    /// Concurrent calls rejected together: each drops only the token it was sent with, so
    /// one fresh fetch serves them all and every call succeeds.
    #[cfg(unix)]
    #[test]
    fn concurrent_rejections_share_one_fresh_token() {
        let (url, seen, stop) = scripted_server(Arc::new(|auth| match auth {
            Some(a) if a == format!("Bearer {T2}") => Ok(()),
            _ => Err(refused(tonic::Code::Unauthenticated, None)),
        }));
        let dir = tempfile::tempdir().unwrap();
        let (credential, runs) = gcloud_credential(&url, dir.path());
        let calls: Vec<_> = (0..6)
            .map(|_| {
                let credential = Arc::clone(&credential);
                std::thread::spawn(move || checked_call(credential))
            })
            .collect();
        for call in calls {
            call.join().unwrap().unwrap();
        }
        assert_eq!(runs(), 2, "one fresh fetch for all rejected calls");
        assert!(seen.lock().unwrap().len() <= 12);
        evict_cached_channel(&url);
        let _ = stop.send(());
    }

    /// A server that rejects every token: after the fresh token is rejected too, later calls
    /// within the backoff report the hint at once and run gcloud no more.
    #[cfg(unix)]
    #[test]
    fn a_rejected_fresh_token_stops_refetching_for_a_while() {
        let (url, seen, stop) = scripted_server(Arc::new(|_| {
            Err(refused(tonic::Code::Unauthenticated, None))
        }));
        let dir = tempfile::tempdir().unwrap();
        let (credential, runs) = gcloud_credential(&url, dir.path());
        for _ in 0..5 {
            let status = checked_call(Arc::clone(&credential)).unwrap_err();
            let diagnosis = diagnose_status(&status).unwrap();
            assert_eq!(diagnosis.problem, AuthProblem::CredentialRejected);
            assert_eq!(
                diagnosis.hint.as_deref(),
                Some("Run `gcloud auth login alice@example.com`.")
            );
        }
        assert_eq!(runs(), 2, "the first token and one fresh token");
        assert_eq!(seen.lock().unwrap().len(), 6, "one retry, then no more");
        evict_cached_channel(&url);
        let _ = stop.send(());
    }

    /// gcloud hands back the rejected token (it reuses a token until near expiry): that
    /// counts as a rejected fresh token, so later calls do not run gcloud again.
    #[cfg(unix)]
    #[test]
    fn the_same_token_back_from_the_source_stops_refetching_too() {
        let (url, seen, stop) = scripted_server(Arc::new(|_| {
            Err(refused(tonic::Code::Unauthenticated, None))
        }));
        let dir = tempfile::tempdir().unwrap();
        let (credential, runs) = gcloud_credential_then(&url, dir.path(), T1, false);
        for _ in 0..5 {
            let status = checked_call(Arc::clone(&credential)).unwrap_err();
            let diagnosis = diagnose_status(&status).unwrap();
            assert_eq!(diagnosis.problem, AuthProblem::CredentialRejected);
            assert!(diagnosis.hint.is_some());
        }
        assert_eq!(
            runs(),
            2,
            "the first token and one fetch that returned it again"
        );
        assert_eq!(
            seen.lock().unwrap().len(),
            5,
            "no retry with the same token"
        );
        evict_cached_channel(&url);
        let _ = stop.send(());
    }

    /// A connected client keeps calling the server after `not-admitted`: the token is not
    /// cleared, so no call fails locally for want of one. The woken refresh task fetches a
    /// fresh token at once, and later calls carry it; their own `not-admitted` refusals within
    /// 30 s start no further fetch.
    #[cfg(unix)]
    #[test]
    fn a_connected_client_keeps_reaching_the_server_after_not_admitted() {
        let (url, seen, stop) = scripted_server(Arc::new(|_| {
            Err(refused(
                tonic::Code::PermissionDenied,
                Some(jj_server_common::AUTH_REASON_NOT_ADMITTED),
            ))
        }));
        let dir = tempfile::tempdir().unwrap();
        let (credential, runs) = gcloud_credential_then(&url, dir.path(), T2, false);
        let waiting = Arc::clone(&credential);
        let outcomes = calls_on_one_client(Arc::clone(&credential), 4, move |i| {
            if i == 0 {
                // The refresh task replaces the rejected token without waiting for the block.
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
                while !waiting
                    .authorization()
                    .ok()
                    .flatten()
                    .is_some_and(|v| v.to_str().is_ok_and(|v| v.ends_with(T2)))
                {
                    assert!(std::time::Instant::now() < deadline, "never replaced");
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
            }
        });
        for outcome in outcomes {
            let status = outcome.unwrap_err();
            assert_eq!(
                diagnose_status(&status).unwrap().problem,
                AuthProblem::NotAdmitted
            );
        }
        assert_eq!(
            seen.lock().unwrap().len(),
            4,
            "every call reached the server"
        );
        assert_eq!(runs(), 2, "one fresh token, fetched at once, per block");
        let auth = auth_of(&seen);
        assert!(auth[0].ends_with(T1), "{auth:?}");
        assert!(auth[1..].iter().all(|a| a.ends_with(T2)), "{auth:?}");
        evict_cached_channel(&url);
        let _ = stop.send(());
    }

    const CONSTRUCTORS_VAR: &str = "JJ_SERVER_LIB_CONSTRUCTORS_TEST_DIR";

    /// The three client constructors react to a rejected token and start the refresh task. They
    /// read the process's credential configuration, so this runs in a child process that has one
    /// of its own.
    #[cfg(unix)]
    #[test]
    fn the_client_constructors_replace_a_rejected_token_and_refresh_it() {
        let dir = tempfile::tempdir().unwrap();
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "util::tests::client_constructors_child",
                "--ignored",
                "--nocapture",
            ])
            .env(CONSTRUCTORS_VAR, dir.path())
            .env("XDG_CONFIG_HOME", dir.path())
            .env("XDG_RUNTIME_DIR", dir.path().join("absent"))
            .env("JJ_SERVER_USE_DAEMON", "0")
            .env_remove("JJ_SERVER_CLIENT_AUTH_TOKEN")
            .env_remove("JJ_SERVER_CLIENT_AUTH_TOKEN_FILE")
            .env_remove("JJ_SERVER_CLIENT_AUTH_ORIGINS")
            .output()
            .unwrap();
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(out.status.success(), "{text}");
        assert!(text.contains("1 passed"), "the child ran no test: {text}");
    }

    #[cfg(unix)]
    #[test]
    #[ignore = "run by the_client_constructors_replace_a_rejected_token_and_refresh_it"]
    fn client_constructors_child() {
        use std::os::unix::fs::PermissionsExt as _;

        use jj_server_common::backend::ReadCommitRequest;
        use jj_server_common::op_store::GetOpHeadsRequest;
        use jj_server_common::workspace::GetWorkspaceRequest;

        // Only the test above, which sets the variable, prepares the environment.
        let Some(dir) = std::env::var_os(CONSTRUCTORS_VAR).map(PathBuf::from) else {
            return;
        };
        let mut content = String::new();
        let servers: Vec<_> = ["backend", "op_store", "workspace"]
            .into_iter()
            .map(|name| {
                let (url, seen, stop) = scripted_server(Arc::new(|auth| match auth {
                    Some(a) if a == format!("Bearer {T2}") => Ok(()),
                    _ => Err(refused(tonic::Code::Unauthenticated, None)),
                }));
                let sub = dir.join(name);
                fs::create_dir(&sub).unwrap();
                let gcloud = fake_gcloud(&sub, T2, false);
                content.push_str(&format!(
                    "[[origin]]\nurl = \"{url}\"\nsource = \"gcloud\"\n\
                     account = \"alice@example.com\"\ngcloud_path = \"{}\"\n",
                    gcloud.display()
                ));
                (url, seen, stop, sub.join("runs"))
            })
            .collect();
        let config = dir.join("jj-server");
        fs::create_dir(&config).unwrap();
        fs::set_permissions(&config, fs::Permissions::from_mode(0o700)).unwrap();
        fs::write(config.join("credentials.toml"), content).unwrap();
        fs::set_permissions(
            config.join("credentials.toml"),
            fs::Permissions::from_mode(0o600),
        )
        .unwrap();

        let urls: Vec<String> = servers.iter().map(|s| s.0.clone()).collect();
        let codes = run_async(move || async move {
            let backend = connect_backend_client(&urls[0])
                .await?
                .read_commit(ReadCommitRequest::default())
                .await
                .map(|_| ());
            let op_store = connect_op_store_client(&urls[1])
                .await?
                .get_op_heads(GetOpHeadsRequest::default())
                .await
                .map(|_| ());
            let workspace = connect_workspace_client(&urls[2])
                .await?
                .get_workspace(GetWorkspaceRequest::default())
                .await
                .map(|_| ());
            Ok([backend, op_store, workspace].map(|r| r.unwrap_err().code()))
        })
        .unwrap();
        // The test server has none of the services: a call it admits ends in `UNIMPLEMENTED`.
        assert_eq!(codes, [tonic::Code::Unimplemented; 3]);
        for (url, seen, _stop, runs) in &servers {
            assert_eq!(
                auth_of(seen),
                [format!("Bearer {T1}"), format!("Bearer {T2}")],
                "{url}"
            );
            // No call is running, so only the refresh task can replace the token now.
            credential_for_url(url).unwrap().forget_token();
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            while fs::read_to_string(runs).unwrap().lines().count() < 3 {
                assert!(
                    std::time::Instant::now() < deadline,
                    "no refresh task for {url}"
                );
                std::thread::sleep(Duration::from_millis(5));
            }
        }
    }

    /// A refusal while jj snapshots the working copy is found inside jj's wrapper.
    #[test]
    fn a_refusal_during_a_snapshot_is_classified() {
        let err = jj_lib::working_copy::SnapshotError::BackendError(
            jj_lib::backend::BackendError::Other(Box::new(refused(
                tonic::Code::PermissionDenied,
                Some(jj_server_common::AUTH_REASON_NOT_ADMITTED),
            ))),
        );
        assert_eq!(
            find_auth_diagnosis_deep(&err).unwrap().problem,
            AuthProblem::NotAdmitted
        );
    }

    /// Calls made on one connected client while the fresh token is being fetched still go
    /// out (with the rejected token), then wait for that one fetch and succeed on retry.
    #[cfg(unix)]
    #[test]
    fn calls_during_the_fresh_fetch_join_it_and_succeed() {
        use tonic_health::pb::HealthCheckRequest;
        use tonic_health::pb::health_client::HealthClient;
        let (url, seen, stop) = scripted_server(Arc::new(|auth| {
            if auth == Some(&format!("Bearer {T2}")) {
                Ok(())
            } else {
                Err(refused(tonic::Code::Unauthenticated, None))
            }
        }));
        let dir = tempfile::tempdir().unwrap();
        let (credential, runs) = gcloud_credential_then(&url, dir.path(), T2, true);
        let runs = Arc::new(runs);
        let runs_in_call = Arc::clone(&runs);
        let go = dir.path().join("go");
        let seen_by_server = Arc::clone(&seen);
        let outcomes = run_async(move || async move {
            credential.prepare().await?;
            let refresh = tokio::spawn(credential.refresh_task().unwrap());
            let channel = AuthStatus::new(
                connect_channel(credential.origin()).await?,
                Arc::clone(&credential),
            );
            let client =
                HealthClient::with_interceptor(channel, ClientInterceptor::direct(credential));
            let mut calls = tokio::task::JoinSet::new();
            for wave in 0..2 {
                if wave == 1 {
                    // The fresh fetch is running and held: the second wave goes out now.
                    wait_until(|| runs_in_call() == 2).await;
                }
                for _ in 0..3 {
                    let mut client = client.clone();
                    calls.spawn(async move {
                        let request = HealthCheckRequest {
                            service: String::new(),
                        };
                        client.check(request).await.map(|_| ())
                    });
                }
            }
            // Both waves reached the server with the rejected token before the fetch ends.
            wait_until(|| seen_by_server.lock().unwrap().len() == 6).await;
            fs::write(&go, "")?;
            let outcomes = calls.join_all().await;
            refresh.abort();
            Ok(outcomes)
        })
        .unwrap();
        for outcome in outcomes {
            outcome.unwrap();
        }
        assert_eq!(runs(), 2, "one fresh fetch for every rejected call");
        let auth = auth_of(&seen);
        assert_eq!(auth.iter().filter(|a| a.ends_with(T1)).count(), 6);
        assert_eq!(auth.iter().filter(|a| a.ends_with(T2)).count(), 6);
        evict_cached_channel(&url);
        let _ = stop.send(());
    }

    /// The fetch after a rejection fails: gcloud's `ERROR:` line is the hint, and refetching
    /// is not blocked (the source's own backoff applies).
    #[cfg(unix)]
    #[test]
    fn a_failed_fresh_fetch_reports_the_sources_error() {
        let (url, seen, stop) = scripted_server(Arc::new(|_| {
            Err(refused(tonic::Code::Unauthenticated, None))
        }));
        let dir = tempfile::tempdir().unwrap();
        let (credential, runs) = gcloud_credential_then(
            &url,
            dir.path(),
            "x; echo 'ERROR: (gcloud.auth.print-identity-token) Reauthentication failed.' >&2; \
             exit 1",
            false,
        );
        let status = checked_call(Arc::clone(&credential)).unwrap_err();
        let diagnosis = diagnose_status(&status).unwrap();
        assert_eq!(diagnosis.problem, AuthProblem::CredentialRejected);
        assert!(
            diagnosis
                .hint
                .as_deref()
                .is_some_and(|h| h.contains("Reauthentication failed")),
            "{diagnosis:?}"
        );
        assert_eq!(runs(), 2);
        assert_eq!(
            seen.lock().unwrap().len(),
            1,
            "no retry without a fresh token"
        );
        assert!(!credential.refetch_blocked());
        evict_cached_channel(&url);
        let _ = stop.send(());
    }

    /// Error table, `not-admitted`: the server's message, no login hint, no retry, and the
    /// token is marked rejected (its cached copy deleted, so the next command fetches a fresh
    /// one). Within this process the next call fetches a fresh token at once.
    #[cfg(unix)]
    #[test]
    fn not_admitted_drops_the_token_without_a_retry_or_hint() {
        let (url, seen, stop) = scripted_server(Arc::new(|_| {
            Err(refused(
                tonic::Code::PermissionDenied,
                Some(jj_server_common::AUTH_REASON_NOT_ADMITTED),
            ))
        }));
        let dir = tempfile::tempdir().unwrap();
        let (credential, runs) = gcloud_credential(&url, dir.path());
        let status = checked_call(Arc::clone(&credential)).unwrap_err();
        assert_eq!(seen.lock().unwrap().len(), 1);
        let diagnosis = diagnose_status(&status).unwrap();
        assert_eq!(diagnosis.problem, AuthProblem::NotAdmitted);
        assert_eq!(diagnosis.hint, None);
        assert_eq!(diagnosis.message, "refused by the test server");
        assert_eq!(runs(), 1);
        assert!(credential.refetch_blocked());
        checked_call(credential).unwrap_err();
        assert_eq!(runs(), 2, "the next call fetched a fresh token");
        evict_cached_channel(&url);
        let _ = stop.send(());
    }

    /// Error table, `not-authorized` and unknown or missing `PERMISSION_DENIED` reasons: no
    /// hint, no retry, no eviction.
    #[cfg(unix)]
    #[test]
    fn not_authorized_and_unknown_denials_change_nothing() {
        for (reason, problem) in [
            (
                Some(jj_server_common::AUTH_REASON_NOT_AUTHORIZED),
                AuthProblem::NotAuthorized,
            ),
            (Some("brand-new-reason"), AuthProblem::Denied),
            (None, AuthProblem::Denied),
        ] {
            let (url, seen, stop) = scripted_server(Arc::new(move |_| {
                Err(refused(tonic::Code::PermissionDenied, reason))
            }));
            let dir = tempfile::tempdir().unwrap();
            let (credential, runs) = gcloud_credential(&url, dir.path());
            let status = checked_call(Arc::clone(&credential)).unwrap_err();
            assert_eq!(seen.lock().unwrap().len(), 1, "{reason:?}");
            let diagnosis = diagnose_status(&status).unwrap();
            assert_eq!(diagnosis.problem, problem);
            assert_eq!(diagnosis.hint, None);
            assert_eq!(
                credential
                    .authorization()
                    .unwrap()
                    .unwrap()
                    .to_str()
                    .unwrap(),
                format!("Bearer {T1}"),
                "{reason:?}: the token was kept"
            );
            assert_eq!(runs(), 1);
            evict_cached_channel(&url);
            let _ = stop.send(());
        }
    }

    /// A server cannot dress its status up as a local failure or supply the client's hint.
    #[cfg(unix)]
    #[test]
    fn a_server_cannot_forge_the_local_marker_or_the_hint() {
        let (url, _seen, stop) = scripted_server(Arc::new(|_| {
            let mut md = tonic::metadata::MetadataMap::new();
            md.insert(
                jj_server_client_auth::LOCAL_FAILURE_HEADER,
                "plaintext".parse().unwrap(),
            );
            md.insert(
                jj_server_client_auth::CLIENT_HINT_HEADER,
                "guess;Run evil".parse().unwrap(),
            );
            Err(Status::with_metadata(
                tonic::Code::Unauthenticated,
                "forged",
                md,
            ))
        }));
        let dir = tempfile::tempdir().unwrap();
        let (credential, _runs) = gcloud_credential(&url, dir.path());
        let status = checked_call(credential).unwrap_err();
        let diagnosis = diagnose_status(&status).unwrap();
        assert_eq!(diagnosis.problem, AuthProblem::CredentialRejected);
        assert_eq!(
            diagnosis.hint.as_deref(),
            Some("Run `gcloud auth login alice@example.com`.")
        );
        evict_cached_channel(&url);
        let _ = stop.send(());
    }

    /// Error table, local rows: a plaintext refusal is classified by its marker, also when
    /// wrapped in another error.
    #[test]
    fn local_failures_are_classified_by_marker_through_error_chains() {
        use jj_server_client_auth::{CredentialsFile, LegacyEnv, LocalFailure};

        let file = CredentialsFile::parse(
            Path::new("/cfg/credentials.toml"),
            "[[origin]]\nurl = \"http://jj.internal\"\nsource = \"token_file\"\ntoken_file = \"/t\"\n",
        )
        .map(Some);
        let status = ClientAuth::new(file, LegacyEnv::default())
            .for_url("http://jj.internal")
            .unwrap_err()
            .to_status();
        #[derive(Debug)]
        struct Wrapped(Status);
        impl std::fmt::Display for Wrapped {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("store failed")
            }
        }
        impl std::error::Error for Wrapped {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }
        let diagnosis = find_auth_diagnosis(&Wrapped(status)).unwrap();
        assert_eq!(
            diagnosis.problem,
            AuthProblem::Local(LocalFailure::Plaintext)
        );
        assert!(diagnosis.message.contains("allow_plaintext"), "{diagnosis}");
        assert_eq!(find_auth_diagnosis(&Wrapped(Status::internal("x"))), None);
    }

    /// Through the daemon: the lib marks a request only when the user allowed its
    /// credential to cross the network in clear, and never on a direct channel.
    #[test]
    fn interceptor_marks_daemon_requests_only_for_allowed_plaintext() {
        use jj_server_client_auth::{CredentialsFile, LegacyEnv};

        let dir = tempfile::tempdir().unwrap();
        let tok = dir.path().join("tok");
        fs::write(&tok, "t\n").unwrap();
        let entry = |url: &str, extra: &str| {
            format!(
                "[[origin]]\nurl = \"{url}\"\nsource = \"token_file\"\ntoken_file = \"{}\"\n{extra}\n",
                tok.display()
            )
        };
        let file = CredentialsFile::parse(
            Path::new("/cfg/credentials.toml"),
            &[
                entry("http://jj.internal:8080", "allow_plaintext = true"),
                entry("https://jj.example", ""),
                entry("http://127.0.0.1:9", ""),
            ]
            .concat(),
        )
        .map(Some);
        let auth = ClientAuth::new(file, LegacyEnv::default());
        let marker = |url: &str, via_daemon: bool| {
            let cred = auth.for_url(url).unwrap();
            let mut ic = if via_daemon {
                ClientInterceptor::via_daemon_with_secret(cred, None).unwrap()
            } else {
                ClientInterceptor::direct(cred)
            };
            let req = ic.call(Request::new(())).unwrap();
            assert!(req.metadata().get("authorization").is_some(), "{url}");
            if via_daemon {
                assert_eq!(
                    req.metadata()
                        .get(UPSTREAM_HEADER)
                        .unwrap()
                        .to_str()
                        .unwrap(),
                    Origin::parse(url).unwrap().as_str()
                );
            }
            req.metadata().get(PLAINTEXT_MARKER_HEADER).is_some()
        };
        assert!(marker("http://jj.internal:8080", true));
        assert!(!marker("http://jj.internal:8080", false));
        assert!(!marker("https://jj.example", true));
        assert!(!marker("http://127.0.0.1:9", true));
    }

    #[tokio::test]
    async fn connect_channel_https_installs_crypto_provider_without_panicking() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);

        let err = connect_channel(&Origin::parse(&format!("https://127.0.0.1:{port}")).unwrap())
            .await
            .expect_err("connecting to closed local HTTPS port should fail cleanly without panic");
        assert!(
            !err.to_string().is_empty(),
            "expected transport error message"
        );
    }

    /// `connect_channel` dials `localhost` at 127.0.0.1 first and never asks the resolver,
    /// which may answer `::1` or another host.
    #[tokio::test]
    async fn connect_channel_dials_localhost_without_the_resolver() {
        use std::net::{Ipv4Addr, Ipv6Addr};

        let v4 = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let port = v4.local_addr().unwrap().port();
        let Ok(v6) = tokio::net::TcpListener::bind((Ipv6Addr::LOCALHOST, port)).await else {
            // No IPv6 loopback, or the port is taken there: nothing to tell apart.
            return;
        };
        let origin = Origin::parse(&format!("http://localhost:{port}")).unwrap();
        let _channel = connect_channel(&origin).await.unwrap();
        let reached = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::select! {
                r = v4.accept() => r.map(|_| "127.0.0.1"),
                r = v6.accept() => r.map(|_| "::1"),
            }
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(reached, "127.0.0.1", "localhost went through the resolver");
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
            let ch = connect_channel(&Origin::parse(&url).unwrap())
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
            let ch = connect_channel(&Origin::parse(&url_shared)?).await?;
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
        let endpoint = build_endpoint(&Origin::parse("https://[::1]:50051").unwrap())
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

    /// A token file that cannot be read stops the request, with a marked local failure; the
    /// request never goes out without the credential.
    #[test]
    fn an_unreadable_token_file_stops_the_request() {
        use jj_server_client_auth::{CredentialsFile, LegacyEnv, LocalFailure};

        let dir = tempfile::tempdir().unwrap();
        let file = CredentialsFile::parse(
            Path::new("/cfg/credentials.toml"),
            &format!(
                "[[origin]]\nurl = \"https://jj.example\"\nsource = \"token_file\"\n\
                 token_file = \"{}\"\n",
                dir.path().join("absent").display()
            ),
        )
        .map(Some);
        let credential = ClientAuth::new(file, LegacyEnv::default())
            .for_url("https://jj.example")
            .unwrap();
        let status = ClientInterceptor::direct(credential)
            .call(Request::new(()))
            .unwrap_err();
        assert_eq!(
            LocalFailure::from_metadata(status.metadata()),
            Some(LocalFailure::TokenUnavailable)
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
