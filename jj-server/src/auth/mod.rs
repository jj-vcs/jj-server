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

pub mod acl;
pub mod commit_token;
pub mod k8s;
pub mod oidc;

use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;

use async_trait::async_trait;
use axum::body::Body;
use axum::response::IntoResponse;
use base64::engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD};
use base64::Engine as _;
use http::{Request, Response, StatusCode};
use tower::{Layer, Service};

use crate::auth::commit_token::{is_commit_scoped_token, CommitTokenAuthority};
use crate::auth::k8s::K8sTokenReviewVerifier;
use crate::auth::oidc::OidcActorVerifier;
use crate::config::{AuthMode, ServerConfig};
use crate::error_util::{StoreError, StoreResult};
use crate::metrics::MetricsRegistry;
use crate::traits::{Authenticator, CallerIdentity};

const DEFAULT_SUBSTRATE_CA_DIR: &str = "/run/servicedns-ca";
const DEFAULT_SUBSTRATE_CA_FILE: &str = "/run/servicedns-ca/trust-bundle.pem";

/// Orchestration auth mode selected via `ORCHESTRATOR_MODE` (`k8s` or `substrate`).
///
/// Defaults to [`OrchestratorMode::Substrate`] for backward compatibility until
/// `ServerConfig::orchestrator_mode` is wired directly into `config.rs`.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, clap::ValueEnum)]
pub enum OrchestratorMode {
    #[default]
    Substrate,
    K8s,
}

impl OrchestratorMode {
    pub fn parse(raw: &str) -> StoreResult<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "substrate" => Ok(Self::Substrate),
            "k8s" => Ok(Self::K8s),
            other => Err(StoreError::InvalidArgument(format!(
                "invalid ORCHESTRATOR_MODE {other:?}: expected \"k8s\" or \"substrate\""
            ))),
        }
    }

    pub fn from_env() -> StoreResult<(Self, bool)> {
        match std::env::var("ORCHESTRATOR_MODE") {
            Ok(raw) if !raw.trim().is_empty() => Ok((Self::parse(&raw)?, true)),
            Ok(_) | Err(std::env::VarError::NotPresent) => Ok((Self::Substrate, false)),
            Err(std::env::VarError::NotUnicode(_)) => Err(StoreError::InvalidArgument(
                "ORCHESTRATOR_MODE contains non-UTF-8 bytes".to_string(),
            )),
        }
    }
}

/// Returns true when `issuer` targets the Substrate IdP namespace (`*.ate-system.svc`).
pub fn is_substrate_actor_issuer(issuer: &str) -> bool {
    let trimmed = issuer.trim().trim_end_matches('/').to_ascii_lowercase();
    let without_scheme = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .unwrap_or(&trimmed);
    let authority = without_scheme.split('/').next().unwrap_or("");
    let host = if let Some(rest) = authority.strip_prefix('[') {
        rest.split(']').next().unwrap_or("")
    } else {
        authority.split(':').next().unwrap_or("")
    }
    .trim_end_matches('.');
    host == "ate-system.svc"
        || host.ends_with(".ate-system.svc")
        || host.ends_with(".ate-system.svc.cluster.local")
}

/// Returns true when `path` references the Substrate ServiceDNS trust bundle mount.
pub fn is_substrate_ca_path(path: &Path) -> bool {
    path == Path::new(DEFAULT_SUBSTRATE_CA_FILE) || path.starts_with(DEFAULT_SUBSTRATE_CA_DIR)
}

/// Returns whether a gRPC or HTTP path represents a mutating operation.
pub fn is_write_path(path: &str) -> bool {
    !matches!(
        path,
        "/statz"
            | "/healthz"
            | "/graph/ancestors"
            | "/graph/tree-objects"
            | "/graph/commit-parents"
            | "/grpc.health.v1.Health/Check"
            | "/grpc.health.v1.Health/Watch"
            | "/jjserver.v1.Workspaces/Query"
            | "/jjserver.v1.Workspaces/Checkout"
            | "/jjserver.v1.Workspaces/ReadTree"
            | "/jjserver.v1.Workspaces/ReadBlob"
            | "/jjserver.v1.Admin/GetStats"
            | "/commit_store.backend.BackendService/ReadCommit"
            | "/commit_store.backend.BackendService/ReadTree"
            | "/commit_store.backend.BackendService/ReadFile"
            | "/commit_store.backend.BackendService/ReadSymlink"
            | "/commit_store.op_store.OpStoreService/ReadOperation"
            | "/commit_store.op_store.OpStoreService/ReadView"
            | "/commit_store.op_store.OpStoreService/GetOpHeads"
            | "/jjserver.v1.StoreExt/ResolveCommitPrefix"
            | "/jjserver.v1.StoreExt/ResolveOperationPrefix"
    )
}

pub fn is_public_probe_path(path: &str) -> bool {
    matches!(
        path,
        "/statz"
            | "/perfz"
            | "/healthz"
            | "/grpc.health.v1.Health/Check"
            | "/grpc.health.v1.Health/Watch"
    )
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum TokenRoute {
    CommitScoped,
    ActorJwt,
    ServiceAccount,
}

pub struct ServerAuthenticator {
    mode: AuthMode,
    orchestrator_mode: OrchestratorMode,
    oidc: Option<OidcActorVerifier>,
    k8s: K8sTokenReviewVerifier,
    commit_tokens: Arc<CommitTokenAuthority>,
}

impl ServerAuthenticator {
    pub fn new(config: &ServerConfig) -> StoreResult<Self> {
        let commit_tokens = Arc::new(CommitTokenAuthority::from_config(config)?);
        Self::new_with_commit_tokens(config, commit_tokens)
    }

    pub fn new_with_commit_tokens(
        config: &ServerConfig,
        commit_tokens: Arc<CommitTokenAuthority>,
    ) -> StoreResult<Self> {
        let (orchestrator_mode, explicit) = match config.orchestrator_mode {
            Some(mode) => (mode, true),
            None => OrchestratorMode::from_env()?,
        };
        Self::new_with_commit_tokens_and_mode(config, commit_tokens, orchestrator_mode, explicit)
    }

    pub fn new_with_commit_tokens_and_mode(
        config: &ServerConfig,
        commit_tokens: Arc<CommitTokenAuthority>,
        orchestrator_mode: OrchestratorMode,
        strict_substrate_startup: bool,
    ) -> StoreResult<Self> {
        let oidc = match orchestrator_mode {
            OrchestratorMode::K8s => {
                let issuer = config.actor_jwt_issuer.trim();
                if issuer.is_empty() || is_substrate_actor_issuer(issuer) {
                    None
                } else {
                    let ca_path = config
                        .actor_jwt_ca_cert_path
                        .as_deref()
                        .filter(|p| !is_substrate_ca_path(p));
                    Some(OidcActorVerifier::new(
                        issuer,
                        &config.actor_jwt_audience,
                        ca_path,
                    )?)
                }
            }
            OrchestratorMode::Substrate => {
                if strict_substrate_startup
                    && config.auth_mode == AuthMode::Strict
                    && is_substrate_actor_issuer(&config.actor_jwt_issuer)
                    && config.actor_jwt_ca_cert_path.is_none()
                {
                    return Err(StoreError::InvalidArgument(
                        "ORCHESTRATOR_MODE=substrate in Strict auth mode requires ACTOR_JWT_CA_CERT_PATH"
                            .to_string(),
                    ));
                }
                Some(OidcActorVerifier::new(
                    &config.actor_jwt_issuer,
                    &config.actor_jwt_audience,
                    config.actor_jwt_ca_cert_path.as_deref(),
                )?)
            }
        };
        let k8s = K8sTokenReviewVerifier::from_config(config)?;
        if orchestrator_mode == OrchestratorMode::Substrate
            && strict_substrate_startup
            && config.auth_mode == AuthMode::Strict
            && k8s.is_configured()
        {
            let raw = std::fs::read_to_string(&config.k8s_sa_token_path).map_err(|e| {
                StoreError::InvalidArgument(format!(
                    "read K8S_SA_TOKEN_PATH {:?}: {e}",
                    config.k8s_sa_token_path
                ))
            })?;
            if raw.trim().is_empty() {
                return Err(StoreError::InvalidArgument(format!(
                    "K8S_SA_TOKEN_PATH {:?} is empty",
                    config.k8s_sa_token_path
                )));
            }
        }
        Ok(Self {
            mode: config.auth_mode,
            orchestrator_mode,
            oidc,
            k8s,
            commit_tokens,
        })
    }

    pub fn orchestrator_mode(&self) -> OrchestratorMode {
        self.orchestrator_mode
    }

    pub fn has_oidc_verifier(&self) -> bool {
        self.oidc.is_some()
    }

    pub fn with_components(
        mode: AuthMode,
        oidc: OidcActorVerifier,
        k8s: K8sTokenReviewVerifier,
    ) -> Self {
        Self {
            mode,
            orchestrator_mode: OrchestratorMode::Substrate,
            oidc: Some(oidc),
            k8s,
            commit_tokens: Arc::new(CommitTokenAuthority::disabled()),
        }
    }
}

#[async_trait]
impl Authenticator for ServerAuthenticator {
    async fn authenticate(
        &self,
        metadata: &tonic::metadata::MetadataMap,
        is_write: bool,
        is_admin_port: bool,
    ) -> Result<CallerIdentity, tonic::Status> {
        // If `x-jj-server-commit-token` metadata is explicitly supplied (e.g. forwarded by
        // `bazel-buildd` behind an egress proxy that replaces `authorization`), authenticate strictly
        // as a read-only single-commit credential.
        if let Some(raw_commit_tok) = metadata.get("x-jj-server-commit-token") {
            let commit_tok = raw_commit_tok
                .to_str()
                .map_err(|_| {
                    tonic::Status::unauthenticated(
                        "x-jj-server-commit-token header contains non-ASCII bytes",
                    )
                })?
                .trim();
            if commit_tok.is_empty() {
                return Err(tonic::Status::unauthenticated(
                    "x-jj-server-commit-token header must not be empty",
                ));
            }
            let identity = self.commit_tokens.verify(commit_tok)?;
            if is_admin_port {
                return Err(tonic::Status::permission_denied(
                    "Actor JWTs and commit-scoped credentials are not permitted on Admin port (:50052); Kubernetes ServiceAccount required",
                ));
            }
            if is_write {
                identity.check_write_allowed()?;
            }
            return Ok(identity);
        }

        let raw_auth = match metadata.get("authorization") {
            None => {
                return match self.mode {
                    #[cfg(any(test, debug_assertions, feature = "permissive-auth"))]
                    AuthMode::Permissive => Ok(CallerIdentity::Anonymous),
                    AuthMode::Strict => Err(tonic::Status::unauthenticated(
                        "missing Authorization Bearer token",
                    )),
                };
            }
            Some(val) => val.to_str().map_err(|_| {
                tonic::Status::unauthenticated("Authorization header contains non-ASCII bytes")
            })?,
        };

        let token = extract_bearer_token(raw_auth)?;
        #[cfg(any(test, debug_assertions, feature = "permissive-auth"))]
        if self.mode == AuthMode::Permissive && token == "placeholder" {
            return Ok(CallerIdentity::Anonymous);
        }
        let route = classify_bearer_token(
            token,
            self.oidc.as_ref().map(OidcActorVerifier::issuer),
            self.k8s.is_configured(),
        );

        let identity = match route {
            TokenRoute::CommitScoped => self.commit_tokens.verify(token)?,
            TokenRoute::ActorJwt => match self.oidc.as_ref() {
                Some(oidc) => oidc.verify_actor_jwt(token).await?,
                None => {
                    return Err(tonic::Status::unauthenticated(
                        "OIDC actor JWT authentication is disabled in orchestrator mode k8s",
                    ));
                }
            },
            TokenRoute::ServiceAccount => self.k8s.verify_service_account_token(token).await?,
        };

        if matches!(
            identity,
            CallerIdentity::Actor { .. } | CallerIdentity::CommitScoped { .. }
        ) && is_admin_port
        {
            return Err(tonic::Status::permission_denied(
                "Actor JWTs and commit-scoped credentials are not permitted on Admin port (:50052); Kubernetes ServiceAccount required",
            ));
        }

        if is_write {
            identity.check_write_allowed()?;
        }

        Ok(identity)
    }
}

fn extract_bearer_token(header_val: &str) -> Result<&str, tonic::Status> {
    let trimmed = header_val.trim();
    let (scheme, rest) = trimmed.split_once(char::is_whitespace).ok_or_else(|| {
        tonic::Status::unauthenticated("invalid Authorization header; expected 'Bearer <token>'")
    })?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return Err(tonic::Status::unauthenticated(format!(
            "unsupported Authorization scheme {scheme:?}; expected 'Bearer'"
        )));
    }
    let token = rest.trim();
    if token.is_empty() {
        return Err(tonic::Status::unauthenticated("empty Bearer token"));
    }
    Ok(token)
}

fn classify_bearer_token(
    token: &str,
    actor_jwt_issuer: Option<&str>,
    k8s_configured: bool,
) -> TokenRoute {
    if is_commit_scoped_token(token) {
        return TokenRoute::CommitScoped;
    }
    let mut parts = token.split('.');
    let (Some(hdr), Some(payload_b64), Some(sig), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return TokenRoute::ServiceAccount;
    };
    if hdr.is_empty() || payload_b64.is_empty() || sig.is_empty() {
        return TokenRoute::ServiceAccount;
    }

    let decoded = URL_SAFE_NO_PAD
        .decode(payload_b64)
        .or_else(|_| URL_SAFE.decode(payload_b64));
    let Ok(bytes) = decoded else {
        return TokenRoute::ServiceAccount;
    };
    let Ok(serde_json::Value::Object(claims)) = serde_json::from_slice::<serde_json::Value>(&bytes)
    else {
        return TokenRoute::ServiceAccount;
    };

    if claims
        .get("sub")
        .and_then(|v| v.as_str())
        .is_some_and(|s| s.starts_with("system:serviceaccount:"))
    {
        return TokenRoute::ServiceAccount;
    }

    let expected_iss = actor_jwt_issuer.map(|iss| iss.trim_end_matches('/'));
    let matches_issuer = expected_iss.is_some_and(|want| {
        claims
            .get("iss")
            .and_then(|v| v.as_str())
            .is_some_and(|iss| iss.trim_end_matches('/') == want)
    });
    let has_actor_markers = claims.contains_key("actor.ate.dev")
        || claims.contains_key("worker-for-actor")
        || claims
            .get("sub")
            .and_then(|v| v.as_str())
            .is_some_and(|s| s.starts_with("actor/"))
        || matches_issuer;

    if has_actor_markers || (actor_jwt_issuer.is_some() && !k8s_configured) {
        TokenRoute::ActorJwt
    } else {
        TokenRoute::ServiceAccount
    }
}

/// Builds the server's `Authenticator` supporting Substrate OIDC Actor JWTs (`RS256` / `ES256`,
/// JWKS caching & auto-refresh, custom root CA), Kubernetes `TokenReview` ServiceAccount auth,
/// and commit-scoped HMAC-SHA256 read-only tokens.
pub fn build_authenticator(config: &ServerConfig) -> StoreResult<Arc<dyn Authenticator>> {
    Ok(Arc::new(ServerAuthenticator::new(config)?))
}

pub fn build_authenticator_with_commit_tokens(
    config: &ServerConfig,
    commit_tokens: Arc<CommitTokenAuthority>,
) -> StoreResult<Arc<dyn Authenticator>> {
    Ok(Arc::new(ServerAuthenticator::new_with_commit_tokens(
        config,
        commit_tokens,
    )?))
}

#[derive(Clone)]
pub struct GrpcAuthAndMetricsLayer {
    auth: Arc<dyn Authenticator>,
    metrics: Arc<MetricsRegistry>,
    is_admin_port: bool,
}

impl GrpcAuthAndMetricsLayer {
    pub fn new(
        auth: Arc<dyn Authenticator>,
        metrics: Arc<MetricsRegistry>,
        is_admin_port: bool,
    ) -> Self {
        Self {
            auth,
            metrics,
            is_admin_port,
        }
    }
}

impl<S> Layer<S> for GrpcAuthAndMetricsLayer {
    type Service = GrpcAuthAndMetricsMiddleware<S>;

    fn layer(&self, inner: S) -> Self::Service {
        GrpcAuthAndMetricsMiddleware {
            inner,
            auth: self.auth.clone(),
            metrics: self.metrics.clone(),
            is_admin_port: self.is_admin_port,
        }
    }
}

#[derive(Clone)]
pub struct GrpcAuthAndMetricsMiddleware<S> {
    inner: S,
    auth: Arc<dyn Authenticator>,
    metrics: Arc<MetricsRegistry>,
    is_admin_port: bool,
}

impl<S> Service<Request<Body>> for GrpcAuthAndMetricsMiddleware<S>
where
    S: Service<Request<Body>, Response = Response<Body>> + Clone + Send + 'static,
    S::Future: Send + 'static,
{
    type Response = Response<Body>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut req: Request<Body>) -> Self::Future {
        let mut inner = self.inner.clone();
        std::mem::swap(&mut self.inner, &mut inner);
        let auth = self.auth.clone();
        let metrics = self.metrics.clone();
        let is_admin_port = self.is_admin_port;

        Box::pin(async move {
            let start = Instant::now();
            let path = req.uri().path().to_string();

            if !is_public_probe_path(&path) {
                let is_write = is_write_path(&path);
                let metadata = tonic::metadata::MetadataMap::from_headers(req.headers().clone());
                match auth.authenticate(&metadata, is_write, is_admin_port).await {
                    Ok(identity) => {
                        if let Err(status) = identity.check_write_allowed_if(is_write) {
                            metrics.record_auth_rejected_rpc_duration(&path, start.elapsed());
                            return Ok(status_to_http_response(status, req.headers()));
                        }
                        req.extensions_mut().insert(identity);
                    }
                    Err(status) => {
                        metrics.record_auth_rejected_rpc_duration(&path, start.elapsed());
                        return Ok(status_to_http_response(status, req.headers()));
                    }
                }
            } else {
                req.extensions_mut().insert(CallerIdentity::Anonymous);
            }

            let resp = inner.call(req).await;
            metrics.record_rpc_duration(&path, start.elapsed());
            resp
        })
    }
}

trait WriteCheckExt {
    fn check_write_allowed_if(&self, is_write: bool) -> Result<(), tonic::Status>;
}

impl WriteCheckExt for CallerIdentity {
    fn check_write_allowed_if(&self, is_write: bool) -> Result<(), tonic::Status> {
        if is_write {
            self.check_write_allowed()
        } else {
            Ok(())
        }
    }
}

fn status_to_http_response(status: tonic::Status, req_headers: &http::HeaderMap) -> Response<Body> {
    let is_grpc = req_headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.starts_with("application/grpc"));
    if is_grpc {
        status.into_http().map(Body::new)
    } else {
        let code = match status.code() {
            tonic::Code::Unauthenticated => StatusCode::UNAUTHORIZED,
            tonic::Code::PermissionDenied => StatusCode::FORBIDDEN,
            _ => StatusCode::BAD_REQUEST,
        };
        (code, status.message().to_string()).into_response()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::io::{self, Cursor, Read as _, Write as _};
    use std::net::SocketAddr;
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use axum::extract::State;
    use axum::http::HeaderMap;
    use axum::response::IntoResponse;
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use hyper_util::server::conn::auto::Builder as AutoConnBuilder;
    use hyper_util::service::TowerToHyperService;
    use jjserver_proto::commit_store::backend::backend_service_client::BackendServiceClient;
    use jjserver_proto::commit_store::backend::{
        ReadCommitRequest, RegisterRepositoryRequest, WriteFileRequest,
    };
    use jjserver_proto::jjserver::v1::admin_client::AdminClient;
    use jjserver_proto::jjserver::v1::workspaces_client::WorkspacesClient;
    use jjserver_proto::jjserver::v1::{
        GetStatsRequest, ObjectFormat, ReadBlobRequest, ReadTreeRequest, RegisterProjectRequest,
    };
    use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
    use parking_lot::RwLock;
    use serde_json::{json, Value};
    use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::task::JoinHandle;
    use tonic::metadata::MetadataValue;

    use super::*;
    use crate::TestServerHarness;

    fn make_isolated_tempdir(prefix: &str) -> tempfile::TempDir {
        let manifest_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let candidate = std::env::temp_dir();
        let base = if candidate.is_absolute() && !candidate.starts_with(&manifest_dir) {
            candidate
        } else {
            std::path::PathBuf::from("/tmp")
        };
        std::fs::create_dir_all(&base).expect("create temp base dir");
        tempfile::Builder::new()
            .prefix(prefix)
            .tempdir_in(base)
            .expect("create tempdir")
    }

    struct TlsPkiMaterial {
        ca_cert_path: PathBuf,
        server_tls_config: Arc<rustls::ServerConfig>,
    }

    impl TlsPkiMaterial {
        fn generate(dir: &Path) -> Self {
            crate::auth::oidc::ensure_rustls_crypto_provider();
            let ca_key = dir.join("ca.key");
            let ca_crt = dir.join("ca.crt");
            let srv_key = dir.join("server.key");
            let srv_csr = dir.join("server.csr");
            let srv_crt = dir.join("server.crt");
            let ext_cfg = dir.join("san.cnf");

            std::fs::write(
                &ext_cfg,
                "subjectAltName = IP:127.0.0.1,DNS:localhost\nextendedKeyUsage = serverAuth\n",
            )
            .expect("write san.cnf");

            let run_openssl = |args: &[&str]| {
                let out = Command::new("openssl")
                    .args(args)
                    .output()
                    .expect("invoke openssl");
                assert!(
                    out.status.success(),
                    "openssl {args:?} failed: {}",
                    String::from_utf8_lossy(&out.stderr)
                );
            };

            run_openssl(&[
                "req",
                "-x509",
                "-newkey",
                "ec",
                "-pkeyopt",
                "ec_paramgen_curve:prime256v1",
                "-days",
                "2",
                "-nodes",
                "-subj",
                "/CN=Substrate Test DNS Root CA",
                "-keyout",
                ca_key.to_str().unwrap(),
                "-out",
                ca_crt.to_str().unwrap(),
            ]);

            run_openssl(&[
                "req",
                "-newkey",
                "ec",
                "-pkeyopt",
                "ec_paramgen_curve:prime256v1",
                "-nodes",
                "-subj",
                "/CN=localhost",
                "-keyout",
                srv_key.to_str().unwrap(),
                "-out",
                srv_csr.to_str().unwrap(),
            ]);

            run_openssl(&[
                "x509",
                "-req",
                "-in",
                srv_csr.to_str().unwrap(),
                "-CA",
                ca_crt.to_str().unwrap(),
                "-CAkey",
                ca_key.to_str().unwrap(),
                "-CAcreateserial",
                "-days",
                "2",
                "-extfile",
                ext_cfg.to_str().unwrap(),
                "-out",
                srv_crt.to_str().unwrap(),
            ]);

            let cert_pem = std::fs::read(&srv_crt).expect("read server.crt");
            let key_pem = std::fs::read(&srv_key).expect("read server.key");
            let certs: Vec<_> = rustls_pemfile::certs(&mut Cursor::new(&cert_pem))
                .collect::<Result<Vec<_>, _>>()
                .expect("parse server certs");
            let priv_key = rustls_pemfile::private_key(&mut Cursor::new(&key_pem))
                .expect("parse server key")
                .expect("non-empty server key");

            let mut tls_cfg = rustls::ServerConfig::builder()
                .with_no_client_auth()
                .with_single_cert(certs, priv_key)
                .expect("rustls ServerConfig");
            tls_cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];

            Self {
                ca_cert_path: ca_crt,
                server_tls_config: Arc::new(tls_cfg),
            }
        }
    }

    struct AsyncRustlsServerStream {
        tcp: TcpStream,
        conn: rustls::ServerConnection,
        write_buf: VecDeque<u8>,
        sent_close_notify: bool,
    }

    impl AsyncRustlsServerStream {
        fn new(tcp: TcpStream, cfg: Arc<rustls::ServerConfig>) -> io::Result<Self> {
            let conn = rustls::ServerConnection::new(cfg)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            Ok(Self {
                tcp,
                conn,
                write_buf: VecDeque::with_capacity(8192),
                sent_close_notify: false,
            })
        }

        fn drain_conn_writes(&mut self) -> io::Result<()> {
            while self.conn.wants_write() {
                let mut chunk = Vec::with_capacity(4096);
                self.conn.write_tls(&mut chunk)?;
                if chunk.is_empty() {
                    break;
                }
                self.write_buf.extend(chunk);
            }
            Ok(())
        }

        fn poll_flush_write_buf(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.drain_conn_writes()?;
            while !self.write_buf.is_empty() {
                let (front, _) = self.write_buf.as_slices();
                match Pin::new(&mut self.tcp).poll_write(cx, front) {
                    Poll::Ready(Ok(0)) => {
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::WriteZero,
                            "TLS TCP write zero",
                        )));
                    }
                    Poll::Ready(Ok(n)) => {
                        self.write_buf.drain(..n);
                    }
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Pending => return Poll::Pending,
                }
            }
            Poll::Ready(Ok(()))
        }
    }

    impl AsyncRead for AsyncRustlsServerStream {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            loop {
                let mut temp = vec![0u8; buf.remaining().min(16384)];
                match self.conn.reader().read(&mut temp) {
                    Ok(n) => {
                        buf.put_slice(&temp[..n]);
                        return Poll::Ready(Ok(()));
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    Err(e) => return Poll::Ready(Err(e)),
                }

                if self.conn.wants_write() || !self.write_buf.is_empty() {
                    match self.poll_flush_write_buf(cx) {
                        Poll::Ready(Ok(())) => {
                            let _ = Pin::new(&mut self.tcp).poll_flush(cx);
                        }
                        Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                        Poll::Pending => return Poll::Pending,
                    }
                }

                let mut net_buf = [0u8; 8192];
                let mut net_rb = ReadBuf::new(&mut net_buf);
                match Pin::new(&mut self.tcp).poll_read(cx, &mut net_rb) {
                    Poll::Ready(Ok(())) => {
                        let filled = net_rb.filled();
                        if filled.is_empty() {
                            return Poll::Ready(Ok(()));
                        }
                        let mut cursor = Cursor::new(filled);
                        while (cursor.position() as usize) < filled.len() {
                            self.conn.read_tls(&mut cursor)?;
                            self.conn.process_new_packets().map_err(|e| {
                                io::Error::new(io::ErrorKind::InvalidData, format!("TLS err: {e}"))
                            })?;
                        }
                    }
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Pending => return Poll::Pending,
                }
            }
        }
    }

    impl AsyncWrite for AsyncRustlsServerStream {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            if self.write_buf.len() > 65536 {
                match self.poll_flush_write_buf(cx) {
                    Poll::Ready(Ok(())) => {}
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Pending => return Poll::Pending,
                }
            }
            let written = self.conn.writer().write(buf)?;
            self.drain_conn_writes()?;
            let _ = self.poll_flush_write_buf(cx);
            Poll::Ready(Ok(written))
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            match self.poll_flush_write_buf(cx) {
                Poll::Ready(Ok(())) => Pin::new(&mut self.tcp).poll_flush(cx),
                Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
                Poll::Pending => Poll::Pending,
            }
        }

        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            if !self.sent_close_notify {
                self.conn.send_close_notify();
                self.sent_close_notify = true;
            }
            match self.poll_flush_write_buf(cx) {
                Poll::Ready(Ok(())) => Pin::new(&mut self.tcp).poll_shutdown(cx),
                Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
                Poll::Pending => Poll::Pending,
            }
        }
    }

    async fn spawn_https_axum_server(
        tls_cfg: Arc<rustls::ServerConfig>,
        router: Router,
    ) -> (SocketAddr, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind https test listener");
        let addr = listener.local_addr().expect("local_addr");
        let handle = tokio::spawn(async move {
            loop {
                let Ok((tcp, _)) = listener.accept().await else {
                    break;
                };
                let cfg = tls_cfg.clone();
                let svc = TowerToHyperService::new(router.clone());
                tokio::spawn(async move {
                    if let Ok(tls_stream) = AsyncRustlsServerStream::new(tcp, cfg) {
                        let io = TokioIo::new(tls_stream);
                        let _ = AutoConnBuilder::new(TokioExecutor::new())
                            .serve_connection(io, svc)
                            .await;
                    }
                });
            }
        });
        (addr, handle)
    }

    struct SigningKeyPair {
        kid: String,
        alg: Algorithm,
        encoding_key: EncodingKey,
        jwk_json: Value,
    }

    impl SigningKeyPair {
        fn generate_rsa(dir: &Path, kid: &str) -> Self {
            let pem_path = dir.join(format!("{kid}_rsa.pem"));
            let out = Command::new("openssl")
                .args([
                    "genpkey",
                    "-algorithm",
                    "RSA",
                    "-pkeyopt",
                    "rsa_keygen_bits:2048",
                    "-out",
                    pem_path.to_str().unwrap(),
                ])
                .output()
                .expect("openssl genpkey RSA");
            assert!(out.status.success());

            let mod_out = Command::new("openssl")
                .args([
                    "rsa",
                    "-in",
                    pem_path.to_str().unwrap(),
                    "-noout",
                    "-modulus",
                ])
                .output()
                .expect("openssl rsa -modulus");
            assert!(mod_out.status.success());
            let mod_str = String::from_utf8(mod_out.stdout).unwrap();
            let mod_hex = mod_str
                .trim()
                .strip_prefix("Modulus=")
                .expect("Modulus= prefix");
            let n_bytes = hex::decode(mod_hex).expect("decode modulus hex");
            let n_b64 = URL_SAFE_NO_PAD.encode(&n_bytes);
            let e_b64 = URL_SAFE_NO_PAD.encode([0x01, 0x00, 0x01]);

            let pem_bytes = std::fs::read(&pem_path).expect("read rsa pem");
            let encoding_key = EncodingKey::from_rsa_pem(&pem_bytes).expect("EncodingKey RSA");

            Self {
                kid: kid.to_string(),
                alg: Algorithm::RS256,
                encoding_key,
                jwk_json: json!({
                    "kty": "RSA",
                    "alg": "RS256",
                    "use": "sig",
                    "kid": kid,
                    "n": n_b64,
                    "e": e_b64,
                }),
            }
        }

        fn generate_es256(_dir: &Path, kid: &str) -> Self {
            let ec_raw = Command::new("openssl")
                .args(["ecparam", "-genkey", "-noout", "-name", "prime256v1"])
                .output()
                .expect("openssl ecparam");
            assert!(ec_raw.status.success());

            let mut pkcs8_child = Command::new("openssl")
                .args(["pkcs8", "-topk8", "-nocrypt"])
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .spawn()
                .expect("spawn openssl pkcs8");
            pkcs8_child
                .stdin
                .as_mut()
                .unwrap()
                .write_all(&ec_raw.stdout)
                .unwrap();
            let pkcs8_out = pkcs8_child.wait_with_output().unwrap();
            assert!(pkcs8_out.status.success());
            let ec_pem = pkcs8_out.stdout;

            let mut spki_child = Command::new("openssl")
                .args(["pkey", "-pubout", "-outform", "DER"])
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .spawn()
                .expect("spawn openssl pkey pubout");
            spki_child
                .stdin
                .as_mut()
                .unwrap()
                .write_all(&ec_pem)
                .unwrap();
            let spki_out = spki_child.wait_with_output().unwrap();
            assert!(spki_out.status.success());
            let der = spki_out.stdout;
            assert!(der.len() >= 65 && der[der.len() - 65] == 0x04);
            let point = &der[der.len() - 64..];
            let x_b64 = URL_SAFE_NO_PAD.encode(&point[..32]);
            let y_b64 = URL_SAFE_NO_PAD.encode(&point[32..64]);

            let encoding_key = EncodingKey::from_ec_pem(&ec_pem).expect("EncodingKey ES256");

            Self {
                kid: kid.to_string(),
                alg: Algorithm::ES256,
                encoding_key,
                jwk_json: json!({
                    "kty": "EC",
                    "crv": "P-256",
                    "alg": "ES256",
                    "use": "sig",
                    "kid": kid,
                    "x": x_b64,
                    "y": y_b64,
                }),
            }
        }

        fn sign(&self, claims: &Value) -> String {
            let mut hdr = Header::new(self.alg);
            hdr.kid = Some(self.kid.clone());
            encode(&hdr, claims, &self.encoding_key).expect("encode JWT")
        }
    }

    #[derive(Clone)]
    struct MockIdpState {
        issuer: Arc<RwLock<String>>,
        jwks_keys: Arc<RwLock<Vec<Value>>>,
        max_age_secs: Arc<RwLock<u64>>,
        discovery_hits: Arc<AtomicUsize>,
        jwks_hits: Arc<AtomicUsize>,
        expected_reviewer_bearer: Option<String>,
        reviewer_auth_hits: Arc<AtomicUsize>,
    }

    async fn handle_openid_config(State(st): State<MockIdpState>) -> Json<Value> {
        st.discovery_hits.fetch_add(1, Ordering::SeqCst);
        let iss = st.issuer.read().clone();
        Json(json!({
            "issuer": iss,
            "jwks_uri": format!("{iss}/keys"),
            "id_token_signing_alg_values_supported": ["RS256", "ES256"],
        }))
    }

    async fn handle_jwks(State(st): State<MockIdpState>) -> impl IntoResponse {
        st.jwks_hits.fetch_add(1, Ordering::SeqCst);
        let keys = st.jwks_keys.read().clone();
        let max_age = *st.max_age_secs.read();
        (
            [(
                http::header::CACHE_CONTROL,
                format!("public, max-age={max_age}"),
            )],
            Json(json!({ "keys": keys })),
        )
    }

    async fn handle_token_review(
        State(st): State<MockIdpState>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> impl IntoResponse {
        if let Some(ref expected_reviewer) = st.expected_reviewer_bearer {
            let got = headers
                .get(http::header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            if got != format!("Bearer {expected_reviewer}") {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(json!({"error": "missing or invalid reviewer SA token"})),
                );
            }
            st.reviewer_auth_hits.fetch_add(1, Ordering::SeqCst);
        }

        let token = body["spec"]["token"].as_str().unwrap_or("");
        let requested_auds = body["spec"]["audiences"].clone();
        assert_eq!(requested_auds, json!(["jj-server"]));

        let response = match token {
            "sa-token-operator" => json!({
                "apiVersion": "authentication.k8s.io/v1",
                "kind": "TokenReview",
                "status": {
                    "authenticated": true,
                    "user": {
                        "username": "system:serviceaccount:jj-server-system:jj-server-operator",
                        "uid": "sa-uid-operator"
                    },
                    "audiences": ["jj-server"]
                }
            }),
            "sa-token-seed" => json!({
                "apiVersion": "authentication.k8s.io/v1",
                "kind": "TokenReview",
                "status": {
                    "authenticated": true,
                    "user": {
                        "username": "system:serviceaccount:jj-server-system:seed",
                        "uid": "sa-uid-seed"
                    },
                    "audiences": ["jj-server"]
                }
            }),
            "sa-token-wrong-aud" => json!({
                "apiVersion": "authentication.k8s.io/v1",
                "kind": "TokenReview",
                "status": {
                    "authenticated": true,
                    "user": {
                        "username": "system:serviceaccount:jj-server-system:jj-server-operator"
                    },
                    "audiences": ["some-other-service"]
                }
            }),
            "sa-token-disallowed-ns" => json!({
                "apiVersion": "authentication.k8s.io/v1",
                "kind": "TokenReview",
                "status": {
                    "authenticated": true,
                    "user": {
                        "username": "system:serviceaccount:default:untrusted-pod"
                    },
                    "audiences": ["jj-server"]
                }
            }),
            // Real Kubernetes rejection shape: HTTP 201, no `authenticated` key, and an empty
            // `user` object with no `username`.
            _ => json!({
                "apiVersion": "authentication.k8s.io/v1",
                "kind": "TokenReview",
                "status": {
                    "user": {},
                    "error": "invalid bearer token"
                }
            }),
        };

        (StatusCode::CREATED, Json(response))
    }

    fn now_unix_secs() -> u64 {
        chrono::Utc::now().timestamp() as u64
    }

    fn attach_bearer<T>(mut req: tonic::Request<T>, token: &str) -> tonic::Request<T> {
        let val = MetadataValue::try_from(format!("Bearer {token}")).unwrap();
        req.metadata_mut().insert("authorization", val);
        req
    }

    #[tokio::test]
    async fn actor_oidc_https_rs256_es256_jwks_caching_rotation_jti_reuse_and_claims() {
        let tmp = make_isolated_tempdir("jj-auth-oidc-");
        let pki = TlsPkiMaterial::generate(tmp.path());
        let rsa_k1 = SigningKeyPair::generate_rsa(tmp.path(), "rsa-kid-1");
        let ec_k2 = SigningKeyPair::generate_es256(tmp.path(), "ec-kid-2");

        let idp_state = MockIdpState {
            issuer: Arc::new(RwLock::new(String::new())),
            jwks_keys: Arc::new(RwLock::new(vec![rsa_k1.jwk_json.clone()])),
            max_age_secs: Arc::new(RwLock::new(300)),
            discovery_hits: Arc::new(AtomicUsize::new(0)),
            jwks_hits: Arc::new(AtomicUsize::new(0)),
            expected_reviewer_bearer: None,
            reviewer_auth_hits: Arc::new(AtomicUsize::new(0)),
        };

        let router = Router::new()
            .route(
                "/.well-known/openid-configuration",
                get(handle_openid_config),
            )
            .route("/keys", get(handle_jwks))
            .with_state(idp_state.clone());

        let (addr, https_task) =
            spawn_https_axum_server(pki.server_tls_config.clone(), router).await;
        let issuer_url = format!("https://localhost:{}", addr.port());
        *idp_state.issuer.write() = issuer_url.clone();

        let cfg = ServerConfig {
            auth_mode: AuthMode::Strict,
            actor_jwt_issuer: issuer_url.clone(),
            actor_jwt_audience: "jj-server".to_string(),
            actor_jwt_ca_cert_path: Some(pki.ca_cert_path.clone()),
            index_cache_dir: Some(tmp.path().join("idx")),
            ..ServerConfig::default()
        };
        let auth = build_authenticator(&cfg).expect("build_authenticator with custom CA");

        // 1. Valid RS256 Actor JWT with string `aud` + explicit `jti` reuse test
        let exp = now_unix_secs() + 600;
        let actor1_claims = json!({
            "iss": issuer_url,
            "sub": "actor/jj-server-agents/agent-t01",
            "aud": "jj-server",
            "exp": exp,
            "jti": "reused-atenet-egress-jti-42",
            "actor.ate.dev": {
                "atespace": "jj-server-agents",
                "actorName": "agent-t01",
                "actorUID": "uid-agent-t01"
            }
        });
        let jwt_rs256 = rsa_k1.sign(&actor1_claims);
        let mut md = tonic::metadata::MetadataMap::new();
        md.insert(
            "authorization",
            MetadataValue::try_from(format!("Bearer {jwt_rs256}")).unwrap(),
        );

        let id_first = auth
            .authenticate(&md, true, false)
            .await
            .expect("first call with jti succeeds");
        let id_second = auth
            .authenticate(&md, true, false)
            .await
            .expect("second call with identical jti MUST also succeed (cached gateway token)");
        assert_eq!(id_first, id_second);
        assert_eq!(
            id_first,
            CallerIdentity::Actor {
                sub: "actor/jj-server-agents/agent-t01".to_string(),
                atespace: "jj-server-agents".to_string(),
                actor_name: "agent-t01".to_string(),
                actor_uid: "uid-agent-t01".to_string(),
                is_worker_for_actor: false,
                bound_project: None,
            }
        );
        // Second call hit the in-memory JWKS cache (still 1 JWKS fetch!).
        assert_eq!(idp_state.jwks_hits.load(Ordering::SeqCst), 1);

        // 2. Key rotation (`ec-kid-2` ES256 + array `aud: ["other", "jj-server"]`):
        // Add `ec-kid-2` to IDP JWKS; authenticator sees unknown `kid` and auto-refreshes JWKS!
        idp_state.jwks_keys.write().push(ec_k2.jwk_json.clone());
        let actor2_claims = json!({
            "iss": issuer_url,
            "sub": "actor/jj-server-agents/agent-t02",
            "aud": ["other-aud", "jj-server"],
            "exp": exp,
            "jti": "ec-jti-99",
            "actor.ate.dev": {
                "atespace": "jj-server-agents",
                "actorName": "agent-t02",
                "actorUID": "uid-agent-t02"
            }
        });
        let jwt_es256 = ec_k2.sign(&actor2_claims);
        let mut md_ec = tonic::metadata::MetadataMap::new();
        md_ec.insert(
            "authorization",
            MetadataValue::try_from(format!("Bearer {jwt_es256}")).unwrap(),
        );
        let id_ec = auth
            .authenticate(&md_ec, true, false)
            .await
            .expect("ES256 key rotation refresh succeeds");
        assert_eq!(
            id_ec,
            CallerIdentity::Actor {
                sub: "actor/jj-server-agents/agent-t02".to_string(),
                atespace: "jj-server-agents".to_string(),
                actor_name: "agent-t02".to_string(),
                actor_uid: "uid-agent-t02".to_string(),
                is_worker_for_actor: false,
                bound_project: None,
            }
        );
        assert_eq!(idp_state.jwks_hits.load(Ordering::SeqCst), 2);

        // 3. TTL expiry automatic refresh test (Cache-Control: max-age=1)
        *idp_state.max_age_secs.write() = 1;
        let short_ttl_oidc = OidcActorVerifier::with_default_ttl(
            &issuer_url,
            "jj-server",
            Some(&pki.ca_cert_path),
            Duration::from_millis(50),
        )
        .unwrap();
        let hits_before = idp_state.jwks_hits.load(Ordering::SeqCst);
        *idp_state.max_age_secs.write() = 0; // force default_ttl (50ms)
        short_ttl_oidc
            .verify_actor_jwt(&jwt_es256)
            .await
            .expect("initial verify");
        assert_eq!(idp_state.jwks_hits.load(Ordering::SeqCst), hits_before + 1);
        tokio::time::sleep(Duration::from_millis(80)).await;
        short_ttl_oidc
            .verify_actor_jwt(&jwt_es256)
            .await
            .expect("post-TTL verify triggers refresh");
        assert_eq!(idp_state.jwks_hits.load(Ordering::SeqCst), hits_before + 2);

        // 4. Reject Actor JWT on Admin port (:50052) with PERMISSION_DENIED
        let admin_err = auth
            .authenticate(&md, false, true)
            .await
            .expect_err("Actor JWT on Admin port must fail");
        assert_eq!(admin_err.code(), tonic::Code::PermissionDenied);

        // 5. Reject sub != format!("actor/{atespace}/{actorName}") mismatch
        let bad_sub_jwt = rsa_k1.sign(&json!({
            "iss": issuer_url,
            "sub": "actor/jj-server-agents/spoofed-other-actor",
            "aud": "jj-server",
            "exp": exp,
            "actor.ate.dev": {
                "atespace": "jj-server-agents",
                "actorName": "agent-t01",
                "actorUID": "uid-agent-t01"
            }
        }));
        let mut md_bad_sub = tonic::metadata::MetadataMap::new();
        md_bad_sub.insert(
            "authorization",
            MetadataValue::try_from(format!("Bearer {bad_sub_jwt}")).unwrap(),
        );
        assert_eq!(
            auth.authenticate(&md_bad_sub, false, false)
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Unauthenticated
        );

        // 6. Reject wrong audience & wrong issuer & expired JWT
        for bad_claims in [
            json!({
                "iss": issuer_url,
                "sub": "actor/jj-server-agents/agent-t01",
                "aud": ["wrong-aud"],
                "exp": exp,
                "actor.ate.dev": { "atespace": "jj-server-agents", "actorName": "agent-t01", "actorUID": "u1" }
            }),
            json!({
                "iss": "https://evil.idp.svc",
                "sub": "actor/jj-server-agents/agent-t01",
                "aud": "jj-server",
                "exp": exp,
                "actor.ate.dev": { "atespace": "jj-server-agents", "actorName": "agent-t01", "actorUID": "u1" }
            }),
            json!({
                "iss": issuer_url,
                "sub": "actor/jj-server-agents/agent-t01",
                "aud": "jj-server",
                "exp": now_unix_secs().saturating_sub(30),
                "actor.ate.dev": { "atespace": "jj-server-agents", "actorName": "agent-t01", "actorUID": "u1" }
            }),
        ] {
            let bad_tok = rsa_k1.sign(&bad_claims);
            let mut m = tonic::metadata::MetadataMap::new();
            m.insert(
                "authorization",
                MetadataValue::try_from(format!("Bearer {bad_tok}")).unwrap(),
            );
            assert_eq!(
                auth.authenticate(&m, false, false)
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::Unauthenticated
            );
        }

        // 7. `worker-for-actor` claim (bool true, non-empty string, non-empty object) ->
        // allowed on read RPCs (`is_write == false`), rejected with PERMISSION_DENIED on write RPCs
        // (`is_write == true`)!
        for wfa_val in [
            json!(true),
            json!("worker-pool-agents-node-1"),
            json!({"workerName": "worker-1"}),
        ] {
            let wfa_jwt = ec_k2.sign(&json!({
                "iss": issuer_url,
                "sub": "actor/jj-server-agents/agent-t02",
                "aud": "jj-server",
                "exp": exp,
                "worker-for-actor": wfa_val,
                "actor.ate.dev": {
                    "atespace": "jj-server-agents",
                    "actorName": "agent-t02",
                    "actorUID": "uid-agent-t02"
                }
            }));
            let mut m = tonic::metadata::MetadataMap::new();
            m.insert(
                "authorization",
                MetadataValue::try_from(format!("Bearer {wfa_jwt}")).unwrap(),
            );
            let read_id = auth
                .authenticate(&m, false, false)
                .await
                .expect("worker-for-actor allowed on read RPCs");
            assert!(matches!(
                read_id,
                CallerIdentity::Actor {
                    is_worker_for_actor: true,
                    ..
                }
            ));
            let write_err = auth
                .authenticate(&m, true, false)
                .await
                .expect_err("worker-for-actor must be denied on write RPCs");
            assert_eq!(write_err.code(), tonic::Code::PermissionDenied);
        }

        https_task.abort();
    }

    #[test]
    fn actor_workspace_binding_repo_suffix_and_cross_actor_rejection() {
        let policy = acl::ProjectAccessPolicy::parse(
            "demo-workload=system:serviceaccount:jj-server-system:jj-server-operator",
        )
        .expect("parse policy");
        let actor_a = CallerIdentity::Actor {
            sub: "actor/jj-server-agents/agent-a".to_string(),
            atespace: "jj-server-agents".to_string(),
            actor_name: "agent-a".to_string(),
            actor_uid: "uid-a".to_string(),
            is_worker_for_actor: false,
            bound_project: None,
        };
        let actor_b = CallerIdentity::Actor {
            sub: "actor/jj-server-agents/agent-b".to_string(),
            atespace: "jj-server-agents".to_string(),
            actor_name: "agent-b".to_string(),
            actor_uid: "uid-b".to_string(),
            is_worker_for_actor: false,
            bound_project: None,
        };
        let worker_for_a = CallerIdentity::Actor {
            sub: "actor/jj-server-agents/agent-a".to_string(),
            atespace: "jj-server-agents".to_string(),
            actor_name: "agent-a".to_string(),
            actor_uid: "uid-a".to_string(),
            is_worker_for_actor: true,
            bound_project: None,
        };

        // Valid repo_id ending with `actorName` binds to `(sub, Some(actor_uid))`
        let (bound_sub, bound_uid) = actor_a
            .check_open_workspace("demo-workload", "demo-workload-agent-a", &policy)
            .expect("matching repo_id suffix");
        assert_eq!(bound_sub, "actor/jj-server-agents/agent-a");
        assert_eq!(bound_uid.as_deref(), Some("uid-a"));

        // Reject repo_id not ending with `actorName`
        let wrong_repo = actor_a
            .check_open_workspace("demo-workload", "demo-workload-agent-b", &policy)
            .expect_err("mismatched repo_id suffix must fail");
        assert_eq!(wrong_repo.code(), tonic::Code::PermissionDenied);

        // Reject `worker-for-actor` on OpenWorkspace and mutating workspace calls
        assert_eq!(
            worker_for_a
                .check_open_workspace("demo-workload", "demo-workload-agent-a", &policy)
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
        assert_eq!(
            worker_for_a
                .check_workspace_owner("demo-workload", &bound_sub, true, &policy)
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
        // Same-actor worker CAN perform read workspace calls (`Query`)
        worker_for_a
            .check_workspace_owner("demo-workload", &bound_sub, false, &policy)
            .expect("read check_workspace_owner allowed for same sub");

        // Cross-actor workspace rejection on both read and write
        assert_eq!(
            actor_b
                .check_workspace_owner("demo-workload", &bound_sub, false, &policy)
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
        assert_eq!(
            actor_b
                .check_workspace_owner("demo-workload", &bound_sub, true, &policy)
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );

        // ServiceAccount allowlist enforcement: listed SA allowed on demo-workload, denied on
        // other-proj; foreign SA denied everywhere.
        let operator_sa = CallerIdentity::ServiceAccount {
            sub: "system:serviceaccount:jj-server-system:jj-server-operator".to_string(),
            namespace: "jj-server-system".to_string(),
            name: "jj-server-operator".to_string(),
        };
        let foreign_sa = CallerIdentity::ServiceAccount {
            sub: "system:serviceaccount:other-ns:foreign-sa".to_string(),
            namespace: "other-ns".to_string(),
            name: "foreign-sa".to_string(),
        };
        operator_sa
            .check_workspace_owner("demo-workload", &bound_sub, true, &policy)
            .expect("allowlisted SA allowed on bound project");
        assert_eq!(
            operator_sa
                .check_workspace_owner("other-project", &bound_sub, true, &policy)
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
        assert_eq!(
            foreign_sa
                .check_workspace_owner("demo-workload", &bound_sub, true, &policy)
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
        assert_eq!(
            foreign_sa
                .check_open_workspace("demo-workload", "demo-workload-repo", &policy)
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
    }

    #[tokio::test]
    async fn e2e_strict_and_permissive_grpc_middleware_with_oidc_and_k8s_tokenreview() {
        let tmp = make_isolated_tempdir("jj-auth-e2e-");
        let pki = TlsPkiMaterial::generate(tmp.path());
        let rsa_key = SigningKeyPair::generate_rsa(tmp.path(), "e2e-rsa-1");

        let reviewer_sa_token_path = tmp.path().join("jj-server-reviewer-sa.token");
        std::fs::write(&reviewer_sa_token_path, "reviewer-kubelet-jwt-secret\n")
            .expect("write reviewer SA token");

        let idp_state = MockIdpState {
            issuer: Arc::new(RwLock::new(String::new())),
            jwks_keys: Arc::new(RwLock::new(vec![rsa_key.jwk_json.clone()])),
            max_age_secs: Arc::new(RwLock::new(300)),
            discovery_hits: Arc::new(AtomicUsize::new(0)),
            jwks_hits: Arc::new(AtomicUsize::new(0)),
            expected_reviewer_bearer: Some("reviewer-kubelet-jwt-secret".to_string()),
            reviewer_auth_hits: Arc::new(AtomicUsize::new(0)),
        };

        let mock_router = Router::new()
            .route(
                "/.well-known/openid-configuration",
                get(handle_openid_config),
            )
            .route("/keys", get(handle_jwks))
            .route(
                "/apis/authentication.k8s.io/v1/tokenreviews",
                post(handle_token_review),
            )
            .with_state(idp_state.clone());

        let (https_addr, https_task) =
            spawn_https_axum_server(pki.server_tls_config.clone(), mock_router).await;
        let base_https = format!("https://localhost:{}", https_addr.port());
        *idp_state.issuer.write() = base_https.clone();

        // Spawn live dual-port `TestServerHarness` in `AuthMode::Strict`
        let strict_cfg = ServerConfig {
            auth_mode: AuthMode::Strict,
            actor_jwt_issuer: base_https.clone(),
            actor_jwt_audience: "jj-server".to_string(),
            actor_jwt_ca_cert_path: Some(pki.ca_cert_path.clone()),
            k8s_token_review_url: Some(base_https.clone()),
            k8s_ca_cert_path: pki.ca_cert_path.clone(),
            k8s_sa_token_path: reviewer_sa_token_path.clone(),
            index_cache_dir: Some(tmp.path().join("idx-strict")),
            ..ServerConfig::default()
        };
        let strict_harness = TestServerHarness::spawn(strict_cfg)
            .await
            .expect("spawn strict harness");

        let mut admin_client = AdminClient::connect(strict_harness.admin_endpoint())
            .await
            .expect("connect admin");
        let mut backend_client = BackendServiceClient::connect(strict_harness.data_endpoint())
            .await
            .expect("connect data");

        // 1. Public probe `/statz` and `/healthz` work WITHOUT token even in Strict mode
        let statz_resp = reqwest::get(format!("{}/statz", strict_harness.admin_endpoint()))
            .await
            .expect("GET /statz");
        assert_eq!(statz_resp.status(), StatusCode::OK);
        let healthz_resp = reqwest::get(format!("{}/healthz", strict_harness.admin_endpoint()))
            .await
            .expect("GET /healthz");
        assert_eq!(healthz_resp.status(), StatusCode::OK);

        // 2. Unauthenticated gRPC calls on both ports fail with UNAUTHENTICATED in Strict mode
        assert_eq!(
            admin_client
                .get_stats(GetStatsRequest::default())
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Unauthenticated
        );
        assert_eq!(
            backend_client
                .register_repository(RegisterRepositoryRequest {
                    name: Some("r1".into())
                })
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Unauthenticated
        );

        // 3. Allowed Kubernetes ServiceAccounts (`jj-server-operator`, `seed`) succeed on Admin &
        //    Data ports
        let reg_proj = admin_client
            .register_project(attach_bearer(
                tonic::Request::new(RegisterProjectRequest {
                    project_id: "default".into(),
                    object_format: ObjectFormat::Sha1 as i32,
                }),
                "sa-token-operator",
            ))
            .await
            .expect("operator SA allowed on Admin")
            .into_inner();
        assert!(reg_proj.created);
        assert!(idp_state.reviewer_auth_hits.load(Ordering::SeqCst) >= 1);

        let repo_resp = backend_client
            .register_repository(attach_bearer(
                tonic::Request::new(RegisterRepositoryRequest {
                    name: Some("repo-agent-1".into()),
                }),
                "sa-token-seed",
            ))
            .await
            .expect("seed SA allowed on Data port")
            .into_inner();

        // 4. Disallowed ServiceAccount fails with PERMISSION_DENIED; wrong aud fails with
        //    UNAUTHENTICATED
        assert_eq!(
            admin_client
                .get_stats(attach_bearer(
                    tonic::Request::new(GetStatsRequest::default()),
                    "sa-token-disallowed-ns"
                ))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
        assert_eq!(
            admin_client
                .get_stats(attach_bearer(
                    tonic::Request::new(GetStatsRequest::default()),
                    "sa-token-wrong-aud"
                ))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Unauthenticated
        );

        // 5. Actor JWT succeeds on Data port (both read & write) and is REJECTED on Admin port
        //    (:50052)
        let exp = now_unix_secs() + 600;
        let actor_jwt = rsa_key.sign(&json!({
            "iss": base_https,
            "sub": "actor/jj-server-agents/agent-1",
            "aud": "jj-server",
            "exp": exp,
            "jti": "gateway-cached-jti",
            "actor.ate.dev": {
                "atespace": "jj-server-agents",
                "actorName": "agent-1",
                "actorUID": "uid-1"
            }
        }));
        let written_file = backend_client
            .write_file(attach_bearer(
                tonic::Request::new(WriteFileRequest {
                    repo_id: repo_resp.repo_id.clone(),
                    content: b"actor write\n".to_vec(),
                }),
                &actor_jwt,
            ))
            .await
            .expect("Actor write on data port succeeds")
            .into_inner();
        let written_blob_hex = hex::encode(&written_file.file_id);

        assert_eq!(
            admin_client
                .get_stats(attach_bearer(
                    tonic::Request::new(GetStatsRequest::default()),
                    &actor_jwt
                ))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );

        // 6. `worker-for-actor` JWT succeeds on read RPC (`ReadCommit`) and fails on write RPC
        //    (`WriteFile`)
        let worker_jwt = rsa_key.sign(&json!({
            "iss": base_https,
            "sub": "actor/jj-server-agents/agent-1",
            "aud": "jj-server",
            "exp": exp,
            "worker-for-actor": true,
            "actor.ate.dev": {
                "atespace": "jj-server-agents",
                "actorName": "agent-1",
                "actorUID": "uid-1"
            }
        }));
        backend_client
            .read_commit(attach_bearer(
                tonic::Request::new(ReadCommitRequest {
                    repo_id: repo_resp.repo_id.clone(),
                    commit_id: vec![0u8; 20],
                }),
                &worker_jwt,
            ))
            .await
            .expect("worker-for-actor allowed on ReadCommit");

        // Workspaces.ReadTree and Workspaces.ReadBlob enforce Strict auth and allow read-only
        // worker JWTs.
        let mut ws_client = WorkspacesClient::connect(strict_harness.data_endpoint())
            .await
            .expect("connect workspaces data");
        assert_eq!(
            ws_client
                .read_tree(ReadTreeRequest {
                    project_id: "default".into(),
                    tree_id: crate::hash_utils::EMPTY_TREE_SHA1_HEX.into(),
                })
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Unauthenticated
        );
        let rt_ok = ws_client
            .read_tree(attach_bearer(
                tonic::Request::new(ReadTreeRequest {
                    project_id: "default".into(),
                    tree_id: crate::hash_utils::EMPTY_TREE_SHA1_HEX.into(),
                }),
                &worker_jwt,
            ))
            .await
            .expect("worker-for-actor allowed on Workspaces.ReadTree")
            .into_inner();
        assert!(rt_ok.entries.is_empty());

        let mut rb_stream = ws_client
            .read_blob(attach_bearer(
                tonic::Request::new(ReadBlobRequest {
                    project_id: "default".into(),
                    object_id: written_blob_hex,
                    offset: 0,
                    length: 0,
                }),
                &worker_jwt,
            ))
            .await
            .expect("worker-for-actor allowed on Workspaces.ReadBlob")
            .into_inner();
        let rb_chunk = rb_stream
            .message()
            .await
            .expect("read stream")
            .expect("first chunk");
        assert_eq!(rb_chunk.chunk, b"actor write\n");
        assert!(rb_chunk.eof);

        assert_eq!(
            backend_client
                .write_file(attach_bearer(
                    tonic::Request::new(WriteFileRequest {
                        repo_id: repo_resp.repo_id.clone(),
                        content: b"forbidden\n".to_vec(),
                    }),
                    &worker_jwt,
                ))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );

        // 7. `AuthMode::Permissive` allows unauthenticated calls without header, while STILL
        //    validating presented Bearer tokens!
        let perm_cfg = ServerConfig {
            auth_mode: AuthMode::Permissive,
            actor_jwt_issuer: base_https.clone(),
            actor_jwt_audience: "jj-server".to_string(),
            actor_jwt_ca_cert_path: Some(pki.ca_cert_path.clone()),
            k8s_token_review_url: Some(base_https.clone()),
            k8s_ca_cert_path: pki.ca_cert_path.clone(),
            k8s_sa_token_path: reviewer_sa_token_path,
            index_cache_dir: Some(tmp.path().join("idx-perm")),
            ..ServerConfig::default()
        };
        let perm_harness = TestServerHarness::spawn(perm_cfg)
            .await
            .expect("spawn permissive harness");
        let mut perm_admin = AdminClient::connect(perm_harness.admin_endpoint())
            .await
            .unwrap();
        perm_admin
            .get_stats(GetStatsRequest::default())
            .await
            .expect("no Authorization header allowed in Permissive mode");
        perm_admin
            .get_stats(attach_bearer(
                tonic::Request::new(GetStatsRequest::default()),
                "placeholder",
            ))
            .await
            .expect("Bearer placeholder allowed as Anonymous in Permissive mode");
        let strict_placeholder_err = admin_client
            .get_stats(attach_bearer(
                tonic::Request::new(GetStatsRequest::default()),
                "placeholder",
            ))
            .await
            .unwrap_err();
        assert_eq!(strict_placeholder_err.code(), tonic::Code::Unauthenticated);
        assert!(
            strict_placeholder_err
                .message()
                .contains("TokenReview rejected token"),
            "unexpected rejection reason: {}",
            strict_placeholder_err.message()
        );
        let bogus_err = perm_admin
            .get_stats(attach_bearer(
                tonic::Request::new(GetStatsRequest::default()),
                "bogus-presented-token",
            ))
            .await
            .unwrap_err();
        assert_eq!(bogus_err.code(), tonic::Code::Unauthenticated);
        assert!(
            bogus_err.message().contains("TokenReview rejected token"),
            "unexpected rejection reason: {}",
            bogus_err.message()
        );

        https_task.abort();
    }
}
