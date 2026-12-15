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

//! Agent Substrate OIDC Actor JWT verification and Kubernetes ServiceAccount
//! TokenReview authentication for `jj-meta` gRPC RPCs.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::future::Future;
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::body::Body;
use base64::engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD};
use base64::Engine as _;
use http::{Request, Response};
use jsonwebtoken::jwk::Jwk;
use jsonwebtoken::{decode, decode_header, Algorithm, DecodingKey, Validation};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::{Mutex as AsyncMutex, RwLock as AsyncRwLock};
use tower::{Layer, Service};

use crate::config::{split_csv, CliConfig};

/// Default Substrate OIDC issuer URL in `ate-system`.
pub const DEFAULT_ACTOR_ISSUER: &str = "https://idp.ate-system.svc";

/// Default Substrate ServiceDNS trust bundle path.
pub const DEFAULT_SUBSTRATE_CA_FILE: &str = "/run/servicedns-ca/trust-bundle.pem";

/// Default required JWT / TokenReview audience for `jj-server` RPCs.
pub const DEFAULT_AUDIENCE: &str = "jj-server";

const DEFAULT_JWKS_CACHE_TTL: Duration = Duration::from_secs(300);
const DEFAULT_HTTP_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_IN_CLUSTER_CA: &str = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt";

/// Default write gRPC full method paths guarded against `worker-for-actor` claims.
pub const DEFAULT_WRITE_METHODS: &[&str] = &[
    "/jjserver.v1.Provenance/RecordEntityContext",
    "/jjserver.v1.Provenance/CreateAssociation",
];

/// Installs the pure-Rust `ring` CryptoProvider for `rustls` once per process.
#[allow(deprecated)]
pub fn ensure_rustls_crypto_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

/// Orchestration auth mode selected via `ORCHESTRATOR_MODE`.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum OrchestratorMode {
    #[default]
    Substrate,
    K8s,
}

impl OrchestratorMode {
    /// Parses `ORCHESTRATOR_MODE` (`"k8s"` or `"substrate"`; empty defaults to `"substrate"`).
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "" | "substrate" => Ok(Self::Substrate),
            "k8s" => Ok(Self::K8s),
            _ => Err(format!(
                "invalid orchestrator mode {raw:?}: expected \"k8s\" or \"substrate\""
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Substrate => "substrate",
            Self::K8s => "k8s",
        }
    }
}

impl fmt::Display for OrchestratorMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Reports whether `issuer` targets a Substrate IdP in `ate-system`.
pub fn is_substrate_actor_issuer(issuer: &str) -> bool {
    let trimmed = issuer.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return false;
    }
    let host = if let Ok(u) = url::Url::parse(trimmed) {
        u.host_str().unwrap_or("").to_ascii_lowercase()
    } else {
        let stripped = trimmed
            .strip_prefix("https://")
            .or_else(|| trimmed.strip_prefix("http://"))
            .unwrap_or(trimmed);
        let authority = stripped.split('/').next().unwrap_or("");
        let h = if let Some(rest) = authority.strip_prefix('[') {
            rest.split(']').next().unwrap_or("")
        } else {
            authority.split(':').next().unwrap_or("")
        };
        h.to_ascii_lowercase()
    };
    let host = host.trim_end_matches('.');
    host == "ate-system.svc"
        || host.ends_with(".ate-system.svc")
        || host.ends_with(".ate-system.svc.cluster.local")
}

/// Reports whether `path` points to the Substrate ServiceDNS trust bundle.
pub fn is_substrate_ca_file(path: &str) -> bool {
    let trimmed = path.trim();
    if trimmed.is_empty() {
        return false;
    }
    let cleaned = normalize_lexical_path(Path::new(trimmed));
    let default_file = Path::new(DEFAULT_SUBSTRATE_CA_FILE);
    let default_dir = Path::new("/run/servicedns-ca");
    cleaned == default_file || cleaned == default_dir || cleaned.starts_with(default_dir)
}

fn normalize_lexical_path(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

/// Ensures a configured reviewer token file exists and is non-empty.
pub fn validate_readable_token_file(path: &str) -> Result<(), String> {
    let raw =
        std::fs::read_to_string(path).map_err(|e| format!("read token file {path:?}: {e}"))?;
    if raw.trim().is_empty() {
        return Err(format!("token file {path:?} is empty"));
    }
    Ok(())
}

/// Authentication and authorization errors mapped to gRPC status codes.
#[derive(Debug, Error)]
pub enum AuthError {
    #[error("unauthenticated: {0}")]
    Unauthenticated(String),

    #[error("permission denied: {0}")]
    PermissionDenied(String),
}

impl AuthError {
    pub fn into_status(self) -> tonic::Status {
        match self {
            Self::Unauthenticated(msg) => tonic::Status::unauthenticated(msg),
            Self::PermissionDenied(msg) => tonic::Status::permission_denied(msg),
        }
    }
}

/// Distinguishes Substrate actors from Kubernetes ServiceAccounts.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum CallerKind {
    Actor,
    ServiceAccount,
}

/// Verified caller identity attached to incoming gRPC request extensions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CallerIdentity {
    pub kind: CallerKind,
    pub subject: String,
    pub atespace: String,
    pub actor_name: String,
    pub actor_uid: String,
    pub worker_for_actor: bool,
}

/// Configuration for [`ActorJwtVerifier`].
#[derive(Clone, Debug, Default)]
pub struct ActorJwtConfig {
    pub issuer: String,
    pub audience: String,
    pub ca_file: String,
    pub http_client: Option<reqwest::Client>,
    pub cache_ttl: Option<Duration>,
}

#[derive(Debug, Deserialize)]
struct OidcDiscoveryDoc {
    #[serde(default)]
    issuer: String,
    #[serde(default)]
    jwks_uri: String,
}

#[derive(Debug, Deserialize)]
struct JwksDoc {
    #[serde(default)]
    keys: Vec<serde_json::Value>,
}

#[derive(Default)]
struct CachedJwksState {
    jwks_uri: String,
    keys: HashMap<String, Jwk>,
    single_key: Option<Jwk>,
    fetched_at: Option<Instant>,
    checked_miss: HashSet<String>,
}

/// Verifies Substrate actor JWTs using OIDC discovery and JWKS caching.
pub struct ActorJwtVerifier {
    issuer: String,
    audience: String,
    http_client: reqwest::Client,
    cache_ttl: Duration,
    state: AsyncRwLock<CachedJwksState>,
    refresh_lock: AsyncMutex<()>,
}

impl ActorJwtVerifier {
    /// Creates an [`ActorJwtVerifier`] with optional custom PEM RootCA TLS configuration.
    pub fn new(cfg: ActorJwtConfig) -> Result<Self, String> {
        ensure_rustls_crypto_provider();
        let trimmed_issuer = cfg.issuer.trim().trim_end_matches('/');
        let issuer = if trimmed_issuer.is_empty() {
            DEFAULT_ACTOR_ISSUER.to_string()
        } else {
            trimmed_issuer.to_string()
        };
        let trimmed_aud = cfg.audience.trim();
        let audience = if trimmed_aud.is_empty() {
            DEFAULT_AUDIENCE.to_string()
        } else {
            trimmed_aud.to_string()
        };
        let cache_ttl = cfg
            .cache_ttl
            .filter(|d| !d.is_zero())
            .unwrap_or(DEFAULT_JWKS_CACHE_TTL);

        let http_client = build_http_client(cfg.http_client, &cfg.ca_file)
            .map_err(|e| format!("actor jwt http client: {e}"))?;

        Ok(Self {
            issuer,
            audience,
            http_client,
            cache_ttl,
            state: AsyncRwLock::new(CachedJwksState::default()),
            refresh_lock: AsyncMutex::new(()),
        })
    }

    pub fn issuer(&self) -> &str {
        &self.issuer
    }

    /// Validates `raw_token`, refreshing JWKS on cache miss/rotation, and extracts
    /// Substrate actor claims without treating `jti` as single-use.
    pub async fn verify(&self, raw_token: &str) -> Result<CallerIdentity, AuthError> {
        let header = decode_header(raw_token)
            .map_err(|e| AuthError::Unauthenticated(format!("invalid actor jwt: {e}")))?;

        match header.alg {
            Algorithm::RS256
            | Algorithm::RS384
            | Algorithm::RS512
            | Algorithm::ES256
            | Algorithm::ES384
            | Algorithm::EdDSA => {}
            other => {
                return Err(AuthError::Unauthenticated(format!(
                    "invalid actor jwt: unsupported algorithm {other:?}"
                )));
            }
        }

        let kid = header.kid.as_deref().unwrap_or("");
        let jwk = self.resolve_key(kid).await?;
        let decoding_key = DecodingKey::from_jwk(&jwk)
            .map_err(|e| AuthError::Unauthenticated(format!("invalid jwk key: {e}")))?;

        let mut validation = Validation::new(header.alg);
        validation.leeway = 0;
        validation.validate_exp = true;
        validation.validate_nbf = true;
        validation.validate_aud = true;
        validation.set_issuer(&[&self.issuer]);
        validation.set_audience(&[&self.audience]);
        validation.set_required_spec_claims(&["exp", "iss", "aud"]);

        let token_data = decode::<serde_json::Value>(raw_token, &decoding_key, &validation)
            .map_err(|e| AuthError::Unauthenticated(format!("invalid actor jwt: {e}")))?;
        let claims = token_data.claims.as_object().ok_or_else(|| {
            AuthError::Unauthenticated("actor jwt claims must be an object".into())
        })?;

        // Note: jti is intentionally NOT deduplicated because atenet-egress caches
        // and reuses actor JWTs across multiple RPCs.
        let sub = claims
            .get("sub")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("")
            .trim();
        if !sub.starts_with("actor/") {
            return Err(AuthError::Unauthenticated(format!(
                "actor jwt sub {sub:?} must start with actor/"
            )));
        }
        let sub_parts: Vec<&str> = sub.split('/').collect();
        if sub_parts.len() != 3 || sub_parts[1].is_empty() || sub_parts[2].is_empty() {
            return Err(AuthError::Unauthenticated(format!(
                "actor jwt sub {sub:?} must match actor/<atespace>/<name>"
            )));
        }
        let (sub_atespace, sub_actor_name) = (sub_parts[1], sub_parts[2]);

        let actor_map = claims
            .get("actor.ate.dev")
            .and_then(serde_json::Value::as_object)
            .ok_or_else(|| AuthError::Unauthenticated("missing actor.ate.dev claim map".into()))?;
        let atespace = actor_map
            .get("atespace")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        let actor_name = actor_map
            .get("actorName")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        let actor_uid = actor_map
            .get("actorUID")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        if atespace.is_empty() || actor_name.is_empty() || actor_uid.is_empty() {
            return Err(AuthError::Unauthenticated(
                "actor.ate.dev requires non-empty atespace, actorName, and actorUID".into(),
            ));
        }
        if atespace != sub_atespace || actor_name != sub_actor_name {
            return Err(AuthError::Unauthenticated(format!(
                "actor.ate.dev ({atespace}/{actor_name}) does not match sub {sub:?}"
            )));
        }

        let worker_for_actor = is_truthy_claim(claims.get("worker-for-actor"))
            || is_truthy_claim(actor_map.get("worker-for-actor"))
            || is_truthy_claim(actor_map.get("workerForActor"));

        Ok(CallerIdentity {
            kind: CallerKind::Actor,
            subject: sub.to_string(),
            atespace: atespace.to_string(),
            actor_name: actor_name.to_string(),
            actor_uid: actor_uid.to_string(),
            worker_for_actor,
        })
    }

    async fn resolve_key(&self, kid: &str) -> Result<Jwk, AuthError> {
        {
            let guard = self.state.read().await;
            let expired = guard
                .fetched_at
                .is_none_or(|t| t.elapsed() >= self.cache_ttl);
            if !expired {
                if !kid.is_empty() {
                    if let Some(k) = guard.keys.get(kid) {
                        return Ok(k.clone());
                    }
                    if guard.checked_miss.contains(kid) {
                        return Err(AuthError::Unauthenticated(format!(
                            "unknown jwks kid {kid:?}"
                        )));
                    }
                } else if let Some(ref k) = guard.single_key {
                    return Ok(k.clone());
                }
            }
        }

        self.refresh_jwks(kid).await?;

        let guard = self.state.read().await;
        if !kid.is_empty() {
            if let Some(k) = guard.keys.get(kid) {
                return Ok(k.clone());
            }
            return Err(AuthError::Unauthenticated(format!(
                "unknown jwks kid {kid:?} after refresh"
            )));
        }
        if let Some(ref k) = guard.single_key {
            return Ok(k.clone());
        }
        Err(AuthError::Unauthenticated(format!(
            "missing kid header and jwks contains {} keys",
            guard.keys.len()
        )))
    }

    async fn refresh_jwks(&self, missing_kid: &str) -> Result<(), AuthError> {
        let _refresh_guard = self.refresh_lock.lock().await;

        {
            let guard = self.state.read().await;
            if guard
                .fetched_at
                .is_some_and(|t| t.elapsed() < self.cache_ttl)
            {
                if !missing_kid.is_empty() {
                    if guard.keys.contains_key(missing_kid)
                        || guard.checked_miss.contains(missing_kid)
                    {
                        return Ok(());
                    }
                } else if guard.single_key.is_some() {
                    return Ok(());
                }
            }
        }

        let discovery_url = format!("{}/.well-known/openid-configuration", self.issuer);
        let disc: OidcDiscoveryDoc = fetch_json(&self.http_client, &discovery_url)
            .await
            .map_err(|e| {
                AuthError::Unauthenticated(format!("oidc discovery {discovery_url:?}: {e}"))
            })?;
        if !disc.issuer.is_empty() && disc.issuer.trim_end_matches('/') != self.issuer {
            return Err(AuthError::Unauthenticated(format!(
                "oidc discovery issuer mismatch: got {:?}, want {:?}",
                disc.issuer, self.issuer
            )));
        }
        let jwks_uri = disc.jwks_uri.trim().to_string();
        if jwks_uri.is_empty() {
            return Err(AuthError::Unauthenticated(format!(
                "oidc discovery {discovery_url:?} returned empty jwks_uri"
            )));
        }

        let doc: JwksDoc = fetch_json(&self.http_client, &jwks_uri)
            .await
            .map_err(|e| AuthError::Unauthenticated(format!("fetch jwks {jwks_uri:?}: {e}")))?;

        let mut parsed_keys = HashMap::new();
        let mut single: Option<Jwk> = None;
        let mut parsed_count = 0usize;

        for raw_entry in doc.keys {
            if let Some(use_str) = raw_entry.get("use").and_then(serde_json::Value::as_str) {
                if !use_str.is_empty() && use_str != "sig" {
                    continue;
                }
            }
            let kid = raw_entry
                .get("kid")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("")
                .to_string();
            let Ok(jwk) = serde_json::from_value::<Jwk>(raw_entry) else {
                continue;
            };
            if DecodingKey::from_jwk(&jwk).is_err() {
                continue;
            }
            parsed_count += 1;
            single = Some(jwk.clone());
            if !kid.is_empty() {
                parsed_keys.insert(kid, jwk);
            }
        }
        if parsed_count == 0 {
            return Err(AuthError::Unauthenticated(format!(
                "jwks {jwks_uri:?} contained zero usable signing keys"
            )));
        }

        let mut guard = self.state.write().await;
        guard.jwks_uri = jwks_uri;
        guard.single_key = if parsed_count == 1 { single } else { None };
        guard.checked_miss.clear();
        if !missing_kid.is_empty() && !parsed_keys.contains_key(missing_kid) {
            guard.checked_miss.insert(missing_kid.to_string());
        }
        guard.keys = parsed_keys;
        guard.fetched_at = Some(Instant::now());
        Ok(())
    }
}

/// Configuration for [`TokenReviewVerifier`].
#[derive(Clone, Debug, Default)]
pub struct TokenReviewConfig {
    pub api_server: String,
    pub audience: String,
    pub service_accounts: Vec<String>,
    pub reviewer_token: String,
    pub reviewer_token_file: String,
    pub ca_file: String,
    pub http_client: Option<reqwest::Client>,
}

#[derive(Serialize)]
struct TokenReviewRequest<'a> {
    #[serde(rename = "apiVersion")]
    api_version: &'static str,
    kind: &'static str,
    spec: TokenReviewSpec<'a>,
}

#[derive(Serialize)]
struct TokenReviewSpec<'a> {
    token: &'a str,
    audiences: &'a [String],
}

#[derive(Deserialize)]
struct TokenReviewResponse {
    #[serde(default)]
    status: TokenReviewStatus,
}

#[derive(Default, Deserialize)]
struct TokenReviewStatus {
    #[serde(default)]
    authenticated: bool,
    #[serde(default)]
    user: TokenReviewUser,
    #[serde(default)]
    audiences: Vec<String>,
    #[serde(default)]
    error: String,
}

#[derive(Default, Deserialize)]
struct TokenReviewUser {
    #[serde(default)]
    username: String,
}

/// Validates projected Kubernetes ServiceAccount tokens via
/// `POST <apiServer>/apis/authentication.k8s.io/v1/tokenreviews`.
pub struct TokenReviewVerifier {
    api_server: String,
    audience: String,
    allowed_usernames: HashSet<String>,
    reviewer_token: String,
    reviewer_token_file: String,
    http_client: reqwest::Client,
}

impl TokenReviewVerifier {
    pub fn new(cfg: TokenReviewConfig) -> Result<Self, String> {
        ensure_rustls_crypto_provider();
        let api_server = cfg.api_server.trim().trim_end_matches('/').to_string();
        if api_server.is_empty() {
            return Err("tokenreview apiServer is required".to_string());
        }
        let audience = {
            let trimmed = cfg.audience.trim();
            if trimmed.is_empty() {
                DEFAULT_AUDIENCE.to_string()
            } else {
                trimmed.to_string()
            }
        };

        let http_client = build_http_client(cfg.http_client, &cfg.ca_file)
            .map_err(|e| format!("tokenreview http client: {e}"))?;

        let mut allowed_usernames = HashSet::with_capacity(cfg.service_accounts.len());
        for sa in &cfg.service_accounts {
            let norm = normalize_service_account_username(sa)?;
            allowed_usernames.insert(norm);
        }

        Ok(Self {
            api_server,
            audience,
            allowed_usernames,
            reviewer_token: cfg.reviewer_token.trim().to_string(),
            reviewer_token_file: cfg.reviewer_token_file.trim().to_string(),
            http_client,
        })
    }

    pub async fn verify(&self, raw_token: &str) -> Result<CallerIdentity, AuthError> {
        let audiences = vec![self.audience.clone()];
        let req_payload = TokenReviewRequest {
            api_version: "authentication.k8s.io/v1",
            kind: "TokenReview",
            spec: TokenReviewSpec {
                token: raw_token,
                audiences: &audiences,
            },
        };

        let endpoint = format!(
            "{}/apis/authentication.k8s.io/v1/tokenreviews",
            self.api_server
        );
        let mut req = self
            .http_client
            .post(&endpoint)
            .header(http::header::CONTENT_TYPE, "application/json")
            .header(http::header::ACCEPT, "application/json")
            .json(&req_payload);

        let bearer = if !self.reviewer_token.is_empty() {
            self.reviewer_token.clone()
        } else if !self.reviewer_token_file.is_empty() {
            tokio::fs::read_to_string(&self.reviewer_token_file)
                .await
                .map(|s| s.trim().to_string())
                .unwrap_or_default()
        } else {
            String::new()
        };
        if !bearer.is_empty() {
            req = req.bearer_auth(bearer);
        }

        let resp = req
            .send()
            .await
            .map_err(|e| AuthError::Unauthenticated(format!("tokenreview request failed: {e}")))?;
        let status_code = resp.status();
        let body = resp
            .bytes()
            .await
            .map_err(|e| AuthError::Unauthenticated(format!("read tokenreview response: {e}")))?;
        if status_code != http::StatusCode::OK && status_code != http::StatusCode::CREATED {
            return Err(AuthError::Unauthenticated(format!(
                "tokenreview HTTP {}",
                status_code.as_u16()
            )));
        }

        let tr_resp: TokenReviewResponse = serde_json::from_slice(&body)
            .map_err(|e| AuthError::Unauthenticated(format!("decode tokenreview response: {e}")))?;
        if !tr_resp.status.authenticated {
            return Err(AuthError::Unauthenticated(format!(
                "serviceaccount token not authenticated ({})",
                tr_resp.status.error
            )));
        }
        if !tr_resp.status.audiences.is_empty()
            && !tr_resp.status.audiences.iter().any(|a| a == &self.audience)
        {
            return Err(AuthError::Unauthenticated(format!(
                "tokenreview audience {:?} missing {:?}",
                tr_resp.status.audiences, self.audience
            )));
        }

        let username = tr_resp.status.user.username.trim();
        if !username.starts_with("system:serviceaccount:") {
            return Err(AuthError::PermissionDenied(format!(
                "tokenreview user {username:?} is not a serviceaccount"
            )));
        }
        if !self.allowed_usernames.contains(username) {
            return Err(AuthError::PermissionDenied(format!(
                "serviceaccount {username:?} is not in allowed serviceAccounts"
            )));
        }

        Ok(CallerIdentity {
            kind: CallerKind::ServiceAccount,
            subject: username.to_string(),
            atespace: String::new(),
            actor_name: String::new(),
            actor_uid: String::new(),
            worker_for_actor: false,
        })
    }
}

pub fn normalize_service_account_username(raw: &str) -> Result<String, String> {
    let s = raw.trim();
    if let Some(rest) = s.strip_prefix("system:serviceaccount:") {
        let parts: Vec<&str> = rest.split(':').collect();
        if parts.len() != 2 || parts[0].is_empty() || parts[1].is_empty() {
            return Err(format!("invalid service account {raw:?}"));
        }
        return Ok(s.to_string());
    }
    let parts: Vec<&str> = s.split('/').collect();
    if parts.len() == 2 && !parts[0].is_empty() && !parts[1].is_empty() {
        return Ok(format!("system:serviceaccount:{}:{}", parts[0], parts[1]));
    }
    Err(format!(
        "invalid service account {raw:?}: expected <namespace>/<name> or system:serviceaccount:<namespace>:<name>"
    ))
}

/// Combined gRPC authenticator enforcing Actor JWT or K8s TokenReview verification
/// and rejecting `worker-for-actor` claims on write RPCs.
pub struct Authenticator {
    actor_jwt: Option<ActorJwtVerifier>,
    token_review: Option<TokenReviewVerifier>,
    write_methods: HashSet<String>,
}

impl Authenticator {
    pub fn new(
        actor_jwt: Option<ActorJwtVerifier>,
        token_review: Option<TokenReviewVerifier>,
        write_methods: Option<Vec<String>>,
    ) -> Self {
        let methods: HashSet<String> = match write_methods {
            Some(list) if !list.is_empty() => list.into_iter().collect(),
            _ => DEFAULT_WRITE_METHODS
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
        };
        Self {
            actor_jwt,
            token_review,
            write_methods: methods,
        }
    }

    pub fn has_actor_jwt(&self) -> bool {
        self.actor_jwt.is_some()
    }

    pub fn has_token_review(&self) -> bool {
        self.token_review.is_some()
    }

    /// Authenticates an incoming gRPC call's `authorization` header and enforces
    /// write-method `worker-for-actor` guards.
    pub async fn authenticate_request(
        &self,
        full_method: &str,
        headers: &http::HeaderMap,
    ) -> Result<Option<CallerIdentity>, tonic::Status> {
        if is_health_check_method(full_method) {
            return Ok(None);
        }

        let token = extract_bearer_token(headers).map_err(tonic::Status::unauthenticated)?;

        let caller = self
            .authenticate_token(&token)
            .await
            .map_err(AuthError::into_status)?;

        if caller.kind == CallerKind::Actor
            && caller.worker_for_actor
            && self.write_methods.contains(full_method)
        {
            return Err(tonic::Status::permission_denied(
                "worker-for-actor claim is forbidden on write RPCs",
            ));
        }

        Ok(Some(caller))
    }

    async fn authenticate_token(&self, token: &str) -> Result<CallerIdentity, AuthError> {
        let iss = peek_unverified_issuer(token);
        if let Some(ref actor_jwt) = self.actor_jwt {
            if iss == actor_jwt.issuer() || self.token_review.is_none() {
                return actor_jwt.verify(token).await;
            }
        }
        if let Some(ref token_review) = self.token_review {
            return token_review.verify(token).await;
        }
        Err(AuthError::Unauthenticated(
            "no verifier configured for token".to_string(),
        ))
    }
}

/// Builds the gRPC [`Authenticator`] from [`CliConfig`] and environment variables,
/// preserving exact `k8s` vs `substrate` vs `--disable-auth` behavior.
pub fn build_authenticator<F>(
    cfg: &CliConfig,
    getenv: F,
) -> Result<Option<Arc<Authenticator>>, String>
where
    F: Fn(&str) -> Option<String>,
{
    if cfg.disable_auth {
        return Ok(None);
    }

    let mode = cfg.orchestrator_mode;
    let mut issuer = cfg.actor_jwt_issuer.trim().to_string();
    let mut actor_ca_file = cfg.actor_jwt_ca_file.trim().to_string();

    match mode {
        OrchestratorMode::K8s => {
            if is_substrate_actor_issuer(&issuer) {
                issuer.clear();
            }
            if is_substrate_ca_file(&actor_ca_file) {
                actor_ca_file.clear();
            }
        }
        OrchestratorMode::Substrate => {
            if issuer.is_empty()
                && (!cfg.allowed_service_accounts.trim().is_empty()
                    || cfg.orchestrator_mode_explicit)
            {
                issuer = DEFAULT_ACTOR_ISSUER.to_string();
            }
            if cfg.orchestrator_mode_explicit
                && is_substrate_actor_issuer(&issuer)
                && actor_ca_file.is_empty()
            {
                return Err(format!(
                    "init actor jwt verifier: ORCHESTRATOR_MODE=substrate requires ACTOR_JWT_CA_FILE (or ACTOR_JWT_CA_CERT_PATH) for {issuer}"
                ));
            }
        }
    }

    let mut actor_verifier = None;
    if !issuer.is_empty() {
        let v = ActorJwtVerifier::new(ActorJwtConfig {
            issuer,
            audience: cfg.actor_jwt_audience.clone(),
            ca_file: actor_ca_file,
            http_client: None,
            cache_ttl: None,
        })
        .map_err(|e| format!("init actor jwt verifier: {e}"))?;
        actor_verifier = Some(v);
    }

    let mut tr_verifier = None;
    let sa_list = split_csv(&cfg.allowed_service_accounts);
    if !sa_list.is_empty() {
        let mut api_server = cfg.k8s_api_server.trim().to_string();
        if api_server.is_empty() {
            if let Some(host) = getenv("KUBERNETES_SERVICE_HOST") {
                let host = host.trim();
                if !host.is_empty() {
                    let port = getenv("KUBERNETES_SERVICE_PORT")
                        .map(|p| p.trim().to_string())
                        .filter(|p| !p.is_empty())
                        .unwrap_or_else(|| "443".to_string());
                    let formatted_host = if host.contains(':') && !host.starts_with('[') {
                        format!("[{host}]")
                    } else {
                        host.to_string()
                    };
                    api_server = format!("https://{formatted_host}:{port}");
                }
            }
        }
        let mut ca_file = cfg.k8s_ca_file.trim().to_string();
        if ca_file.is_empty() && Path::new(DEFAULT_IN_CLUSTER_CA).exists() {
            ca_file = DEFAULT_IN_CLUSTER_CA.to_string();
        }
        if !api_server.is_empty() {
            if cfg.orchestrator_mode_explicit
                && mode == OrchestratorMode::Substrate
                && cfg.k8s_reviewer_token.trim().is_empty()
                && !cfg.k8s_reviewer_token_file.trim().is_empty()
            {
                validate_readable_token_file(&cfg.k8s_reviewer_token_file)
                    .map_err(|e| format!("init tokenreview verifier: {e}"))?;
            }
            let v = TokenReviewVerifier::new(TokenReviewConfig {
                api_server,
                audience: cfg.actor_jwt_audience.clone(),
                service_accounts: sa_list,
                reviewer_token: cfg.k8s_reviewer_token.clone(),
                reviewer_token_file: cfg.k8s_reviewer_token_file.clone(),
                ca_file,
                http_client: None,
            })
            .map_err(|e| format!("init tokenreview verifier: {e}"))?;
            tr_verifier = Some(v);
        }
    }

    if actor_verifier.is_none() && tr_verifier.is_none() {
        if mode == OrchestratorMode::K8s && cfg.orchestrator_mode_explicit {
            return Err(
                "ORCHESTRATOR_MODE=k8s requires ALLOWED_SERVICE_ACCOUNTS with Kubernetes API server config (or an explicit non-ate-system ACTOR_JWT_ISSUER)"
                    .to_string(),
            );
        }
        return Ok(None);
    }

    Ok(Some(Arc::new(Authenticator::new(
        actor_verifier,
        tr_verifier,
        None,
    ))))
}

/// Async Tower `Layer` authenticating gRPC requests and attaching [`CallerIdentity`]
/// to request extensions.
#[derive(Clone)]
pub struct GrpcAuthLayer {
    auth: Arc<Authenticator>,
}

impl GrpcAuthLayer {
    pub fn new(auth: Arc<Authenticator>) -> Self {
        Self { auth }
    }
}

impl<S> Layer<S> for GrpcAuthLayer {
    type Service = GrpcAuthMiddleware<S>;

    fn layer(&self, inner: S) -> Self::Service {
        GrpcAuthMiddleware {
            inner,
            auth: self.auth.clone(),
        }
    }
}

#[derive(Clone)]
pub struct GrpcAuthMiddleware<S> {
    inner: S,
    auth: Arc<Authenticator>,
}

impl<S> Service<Request<Body>> for GrpcAuthMiddleware<S>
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

        Box::pin(async move {
            let path = req.uri().path().to_string();
            match auth.authenticate_request(&path, req.headers()).await {
                Ok(Some(caller)) => {
                    req.extensions_mut().insert(caller);
                }
                Ok(None) => {}
                Err(status) => {
                    return Ok(status.into_http().map(Body::new));
                }
            }
            inner.call(req).await
        })
    }
}

fn extract_bearer_token(headers: &http::HeaderMap) -> Result<String, String> {
    let val = headers
        .get(http::header::AUTHORIZATION)
        .ok_or_else(|| "missing authorization header".to_string())?;
    let hdr = val
        .to_str()
        .map_err(|_| "authorization header contains non-ASCII bytes".to_string())?
        .trim();
    if hdr.len() <= 7 || !hdr[..7].eq_ignore_ascii_case("Bearer ") {
        return Err("authorization header must use Bearer scheme".to_string());
    }
    let tok = hdr[7..].trim();
    if tok.is_empty() {
        return Err("empty bearer token".to_string());
    }
    Ok(tok.to_string())
}

fn peek_unverified_issuer(raw_token: &str) -> String {
    let mut parts = raw_token.split('.');
    let (Some(_), Some(payload_b64), Some(_), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return String::new();
    };
    let Ok(bytes) = URL_SAFE_NO_PAD
        .decode(payload_b64)
        .or_else(|_| URL_SAFE.decode(payload_b64))
    else {
        return String::new();
    };
    #[derive(Deserialize)]
    struct IssOnly {
        #[serde(default)]
        iss: String,
    }
    let Ok(parsed) = serde_json::from_slice::<IssOnly>(&bytes) else {
        return String::new();
    };
    parsed.iss.trim().trim_end_matches('/').to_string()
}

fn is_truthy_claim(val: Option<&serde_json::Value>) -> bool {
    match val {
        None | Some(serde_json::Value::Null) => false,
        Some(serde_json::Value::Bool(b)) => *b,
        Some(serde_json::Value::String(s)) => !s.trim().is_empty(),
        Some(serde_json::Value::Object(m)) => !m.is_empty(),
        Some(serde_json::Value::Array(a)) => !a.is_empty(),
        Some(serde_json::Value::Number(_)) => true,
    }
}

fn is_health_check_method(full_method: &str) -> bool {
    full_method == "/grpc.health.v1.Health/Check" || full_method == "/grpc.health.v1.Health/Watch"
}

fn build_http_client(
    base: Option<reqwest::Client>,
    ca_file: &str,
) -> Result<reqwest::Client, String> {
    let trimmed_ca = ca_file.trim();
    if let Some(client) = base {
        if trimmed_ca.is_empty() {
            return Ok(client);
        }
    }

    let mut builder = reqwest::Client::builder()
        .use_rustls_tls()
        .timeout(DEFAULT_HTTP_TIMEOUT);
    if !trimmed_ca.is_empty() {
        let pem_bytes =
            std::fs::read(trimmed_ca).map_err(|e| format!("read CA file {trimmed_ca:?}: {e}"))?;
        let bundle = reqwest::Certificate::from_pem_bundle(&pem_bytes)
            .map_err(|e| format!("parse PEM certificates in {trimmed_ca:?}: {e}"))?;
        if bundle.is_empty() {
            return Err(format!("no valid PEM certificates found in {trimmed_ca:?}"));
        }
        for cert in bundle {
            builder = builder.add_root_certificate(cert);
        }
    }
    builder
        .build()
        .map_err(|e| format!("build reqwest client: {e}"))
}

async fn fetch_json<T: serde::de::DeserializeOwned>(
    client: &reqwest::Client,
    target_url: &str,
) -> Result<T, String> {
    let resp = client
        .get(target_url)
        .header(http::header::ACCEPT, "application/json")
        .send()
        .await
        .map_err(|e| e.to_string())?;
    let status = resp.status();
    let body = resp.bytes().await.map_err(|e| e.to_string())?;
    if status != http::StatusCode::OK {
        return Err(format!(
            "unexpected HTTP {} from {target_url}",
            status.as_u16()
        ));
    }
    serde_json::from_slice(&body).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, VecDeque};
    use std::io::{self, Cursor, Read as _, Write as _};
    use std::net::SocketAddr;
    use std::process::Command;

    use axum::extract::State;
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use chrono::Utc;
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use hyper_util::server::conn::auto::Builder as AutoConnBuilder;
    use hyper_util::service::TowerToHyperService;
    use jjserver_proto::jjserver::v1::provenance_client::ProvenanceClient;
    use jjserver_proto::jjserver::v1::provenance_server::{Provenance, ProvenanceServer};
    use jjserver_proto::jjserver::v1::{
        AssociationType, CreateAssociationRequest, CreateAssociationResponse, EntityAssociation,
        EntityContext, GetCommitProvenanceRequest, GetCommitProvenanceResponse,
        RecordEntityContextRequest, RecordEntityContextResponse,
    };
    use jsonwebtoken::{encode, EncodingKey, Header};
    use serde_json::{json, Value};
    use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::RwLock;
    use tonic::metadata::MetadataValue;
    use tonic::service::Routes;
    use tonic_health::pb::health_client::HealthClient;
    use tonic_health::pb::HealthCheckRequest;

    use super::*;

    struct StubProvenanceServer;

    #[tonic::async_trait]
    impl Provenance for StubProvenanceServer {
        async fn record_entity_context(
            &self,
            request: tonic::Request<RecordEntityContextRequest>,
        ) -> Result<tonic::Response<RecordEntityContextResponse>, tonic::Status> {
            let caller = request.extensions().get::<CallerIdentity>().cloned();
            let req = request.into_inner();
            let entity_uri = req.context.map(|c| c.entity_uri).unwrap_or_default();
            let (actor_sub, actor_uid) =
                caller.map(|c| (c.subject, c.actor_uid)).unwrap_or_default();
            Ok(tonic::Response::new(RecordEntityContextResponse {
                context: Some(EntityContext {
                    entity_uri,
                    actor_sub,
                    actor_uid,
                    ..Default::default()
                }),
            }))
        }

        async fn create_association(
            &self,
            request: tonic::Request<CreateAssociationRequest>,
        ) -> Result<tonic::Response<CreateAssociationResponse>, tonic::Status> {
            let req = request.into_inner();
            Ok(tonic::Response::new(CreateAssociationResponse {
                association: req.association,
            }))
        }

        async fn get_commit_provenance(
            &self,
            request: tonic::Request<GetCommitProvenanceRequest>,
        ) -> Result<tonic::Response<GetCommitProvenanceResponse>, tonic::Status> {
            let req = request.into_inner();
            Ok(tonic::Response::new(GetCommitProvenanceResponse {
                entity_uri: format!("projects/{}/commits/{}", req.project_id, req.commit_id),
                ..Default::default()
            }))
        }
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
            let mod_hex = mod_str.trim().strip_prefix("Modulus=").expect("Modulus=");
            let n_bytes = hex::decode(mod_hex).expect("decode modulus");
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

        fn generate_es256(kid: &str) -> Self {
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
            let mut header = Header::new(self.alg);
            header.kid = Some(self.kid.clone());
            encode(&header, claims, &self.encoding_key).expect("sign JWT")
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
            let n = self.conn.writer().write(buf)?;
            self.drain_conn_writes()?;
            if let Poll::Ready(Err(e)) = self.poll_flush_write_buf(cx) {
                return Poll::Ready(Err(e));
            }
            Poll::Ready(Ok(n))
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            match self.poll_flush_write_buf(cx) {
                Poll::Ready(Ok(())) => Pin::new(&mut self.tcp).poll_flush(cx),
                other => other,
            }
        }

        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            if !self.sent_close_notify {
                self.conn.send_close_notify();
                self.sent_close_notify = true;
            }
            match self.poll_flush_write_buf(cx) {
                Poll::Ready(Ok(())) => Pin::new(&mut self.tcp).poll_shutdown(cx),
                other => other,
            }
        }
    }

    fn generate_tls_pki(dir: &Path, dns_host: &str) -> (PathBuf, Arc<rustls::ServerConfig>) {
        ensure_rustls_crypto_provider();
        let ca_key = dir.join("ca.key");
        let ca_crt = dir.join("ca.crt");
        let srv_key = dir.join("srv.key");
        let srv_csr = dir.join("srv.csr");
        let srv_crt = dir.join("srv.crt");
        let ext_cfg = dir.join("san.cnf");

        std::fs::write(
            &ext_cfg,
            format!(
                "subjectAltName = DNS:{dns_host},IP:127.0.0.1\nextendedKeyUsage = serverAuth\n"
            ),
        )
        .expect("write san.cnf");

        let run = |args: &[&str]| {
            let out = Command::new("openssl")
                .args(args)
                .output()
                .expect("openssl");
            assert!(
                out.status.success(),
                "openssl {args:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        };
        run(&[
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
            "/CN=Substrate Test Root CA",
            "-addext",
            "basicConstraints=critical,CA:TRUE",
            "-addext",
            "keyUsage=critical,keyCertSign,cRLSign",
            "-keyout",
            ca_key.to_str().unwrap(),
            "-out",
            ca_crt.to_str().unwrap(),
        ]);
        run(&[
            "req",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:prime256v1",
            "-nodes",
            "-subj",
            &format!("/CN={dns_host}"),
            "-keyout",
            srv_key.to_str().unwrap(),
            "-out",
            srv_csr.to_str().unwrap(),
        ]);
        run(&[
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

        let cert_pem = std::fs::read(&srv_crt).unwrap();
        let key_pem = std::fs::read(&srv_key).unwrap();
        let certs: Vec<_> = rustls_pemfile::certs(&mut Cursor::new(&cert_pem))
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let priv_key = rustls_pemfile::private_key(&mut Cursor::new(&key_pem))
            .unwrap()
            .unwrap();

        let mut tls_cfg = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(certs, priv_key)
            .unwrap();
        tls_cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
        (ca_crt, Arc::new(tls_cfg))
    }

    fn with_bearer<T>(msg: T, token: &str) -> tonic::Request<T> {
        let mut req = tonic::Request::new(msg);
        req.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(format!("Bearer {token}")).unwrap(),
        );
        req
    }

    #[tokio::test]
    async fn grpc_auth_layer_actor_jwt_rotation_and_token_review() {
        let tmp = tempfile::Builder::new()
            .prefix("jjmeta-auth-")
            .tempdir()
            .unwrap();
        let dns_host = "idp.ate-system.svc";
        let (ca_file, server_tls) = generate_tls_pki(tmp.path(), dns_host);

        let rsa_key1 = SigningKeyPair::generate_rsa(tmp.path(), "kid-1");
        let keys = Arc::new(RwLock::new(vec![rsa_key1.jwk_json.clone()]));

        let issuer = format!("https://{dns_host}");
        let oidc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let oidc_addr: SocketAddr = oidc_listener.local_addr().unwrap();
        let issuer_for_oidc = issuer.clone();
        let keys_for_oidc = keys.clone();
        let oidc_app = Router::new()
            .route(
                "/.well-known/openid-configuration",
                get({
                    let iss = issuer_for_oidc.clone();
                    move || {
                        let iss = iss.clone();
                        async move {
                            Json(json!({
                                "issuer": iss,
                                "jwks_uri": format!("{iss}/jwks.json"),
                            }))
                        }
                    }
                }),
            )
            .route(
                "/jwks.json",
                get(move |State(k): State<Arc<RwLock<Vec<Value>>>>| async move {
                    let ks = k.read().await.clone();
                    Json(json!({ "keys": ks }))
                }),
            )
            .with_state(keys_for_oidc);

        tokio::spawn(async move {
            let builder = AutoConnBuilder::new(TokioExecutor::new());
            while let Ok((tcp, _)) = oidc_listener.accept().await {
                let tls = server_tls.clone();
                let svc = TowerToHyperService::new(oidc_app.clone());
                let b = builder.clone();
                tokio::spawn(async move {
                    if let Ok(stream) = AsyncRustlsServerStream::new(tcp, tls) {
                        let _ = b.serve_connection(TokioIo::new(stream), svc).await;
                    }
                });
            }
        });

        // Verify CA file loading directly on ActorJwtVerifier.
        let ca_only = ActorJwtVerifier::new(ActorJwtConfig {
            issuer: DEFAULT_ACTOR_ISSUER.to_string(),
            audience: DEFAULT_AUDIENCE.to_string(),
            ca_file: ca_file.to_str().unwrap().to_string(),
            http_client: None,
            cache_ttl: None,
        });
        assert!(ca_only.is_ok(), "CAFile load failed: {:?}", ca_only.err());

        // Wire custom TLS client resolving idp.ate-system.svc -> local TLS listener.
        let ca_pem = std::fs::read(&ca_file).unwrap();
        let ca_cert = reqwest::Certificate::from_pem(&ca_pem).unwrap();
        let oidc_http = reqwest::Client::builder()
            .use_rustls_tls()
            .add_root_certificate(ca_cert)
            .resolve(dns_host, oidc_addr)
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let actor_verifier = ActorJwtVerifier::new(ActorJwtConfig {
            issuer: DEFAULT_ACTOR_ISSUER.to_string(),
            audience: DEFAULT_AUDIENCE.to_string(),
            ca_file: String::new(),
            http_client: Some(oidc_http),
            cache_ttl: None,
        })
        .unwrap();

        // Fake Kubernetes TokenReview endpoint.
        let tr_app = Router::new().route(
            "/apis/authentication.k8s.io/v1/tokenreviews",
            post(|Json(body): Json<Value>| async move {
                let tok = body["spec"]["token"].as_str().unwrap_or("");
                let status = match tok {
                    "sa-token-bazel-build" => json!({
                        "authenticated": true,
                        "user": {
                            "username": "system:serviceaccount:jj-server-system:bazel-build",
                            "uid": "sa-uid-1",
                        },
                        "audiences": ["jj-server"],
                    }),
                    "sa-token-unauthorized" => json!({
                        "authenticated": true,
                        "user": {
                            "username": "system:serviceaccount:default:untrusted",
                            "uid": "sa-uid-2",
                        },
                        "audiences": ["jj-server"],
                    }),
                    _ => json!({
                        "authenticated": false,
                        "error": "invalid bearer token",
                    }),
                };
                Json(json!({
                    "apiVersion": "authentication.k8s.io/v1",
                    "kind": "TokenReview",
                    "status": status,
                }))
            }),
        );
        let tr_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tr_addr = tr_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(tr_listener, tr_app).await;
        });

        let tr_verifier = TokenReviewVerifier::new(TokenReviewConfig {
            api_server: format!("http://{tr_addr}"),
            audience: DEFAULT_AUDIENCE.to_string(),
            service_accounts: vec![
                "jj-server-system/bazel-build".to_string(),
                "jj-server-system/jj-server-operator".to_string(),
            ],
            ..Default::default()
        })
        .unwrap();

        let authenticator = Arc::new(Authenticator::new(
            Some(actor_verifier),
            Some(tr_verifier),
            None,
        ));

        // Stand up live gRPC h2c server with GrpcAuthLayer.
        let (mut health_reporter, health_service) = tonic_health::server::health_reporter();
        health_reporter
            .set_service_status("", tonic_health::ServingStatus::Serving)
            .await;
        health_reporter
            .set_serving::<ProvenanceServer<StubProvenanceServer>>()
            .await;

        let grpc_app = Routes::new(health_service)
            .add_service(ProvenanceServer::new(StubProvenanceServer))
            .into_axum_router()
            .layer(GrpcAuthLayer::new(authenticator));

        let grpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let grpc_addr = grpc_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let builder = AutoConnBuilder::new(TokioExecutor::new());
            while let Ok((tcp, _)) = grpc_listener.accept().await {
                let svc = TowerToHyperService::new(grpc_app.clone());
                let b = builder.clone();
                tokio::spawn(async move {
                    let _ = b.serve_connection(TokioIo::new(tcp), svc).await;
                });
            }
        });

        let endpoint = format!("http://{grpc_addr}");
        let mut client = ProvenanceClient::connect(endpoint.clone()).await.unwrap();
        let health_channel = tonic::transport::Channel::from_shared(endpoint)
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut health_client = HealthClient::new(health_channel);

        // 1. Health check bypasses auth.
        health_client
            .check(HealthCheckRequest {
                service: String::new(),
            })
            .await
            .expect("unauthenticated Health.Check");

        // 2. Missing Authorization header -> Unauthenticated.
        let err = client
            .get_commit_provenance(GetCommitProvenanceRequest {
                project_id: "p".into(),
                commit_id: "c".into(),
                include_payloads: false,
            })
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);

        let future_exp = Utc::now().timestamp() + 600;
        let past_exp = Utc::now().timestamp() - 300;

        // 3. Valid RS256 Actor JWT + repeated jti reuse across 3 write RPCs.
        let valid_tok = rsa_key1.sign(&json!({
            "iss": DEFAULT_ACTOR_ISSUER,
            "sub": "actor/jj-server-agents/task-07",
            "aud": ["jj-server"],
            "exp": future_exp,
            "jti": "gateway-reused-jti-001",
            "actor.ate.dev": {
                "atespace": "jj-server-agents",
                "actorName": "task-07",
                "actorUID": "uid-task-07",
            }
        }));
        for _ in 0..3 {
            let resp = client
                .record_entity_context(with_bearer(
                    RecordEntityContextRequest {
                        context: Some(EntityContext {
                            entity_uri: "projects/demo/commits/c1".into(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                    &valid_tok,
                ))
                .await
                .expect("valid actor JWT call")
                .into_inner();
            let ctx = resp.context.unwrap();
            assert_eq!(ctx.actor_sub, "actor/jj-server-agents/task-07");
            assert_eq!(ctx.actor_uid, "uid-task-07");
        }

        // 4. Expired Actor JWT -> Unauthenticated.
        let expired_tok = rsa_key1.sign(&json!({
            "iss": DEFAULT_ACTOR_ISSUER,
            "sub": "actor/jj-server-agents/task-07",
            "aud": "jj-server",
            "exp": past_exp,
            "actor.ate.dev": {
                "atespace": "jj-server-agents",
                "actorName": "task-07",
                "actorUID": "uid-task-07",
            }
        }));
        let err = client
            .record_entity_context(with_bearer(
                RecordEntityContextRequest {
                    context: Some(EntityContext {
                        entity_uri: "projects/demo/commits/c1".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                &expired_tok,
            ))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);

        // 5. Wrong audience -> Unauthenticated.
        let wrong_aud_tok = rsa_key1.sign(&json!({
            "iss": DEFAULT_ACTOR_ISSUER,
            "sub": "actor/jj-server-agents/task-07",
            "aud": ["jj-server-build"],
            "exp": future_exp,
            "actor.ate.dev": {
                "atespace": "jj-server-agents",
                "actorName": "task-07",
                "actorUID": "uid-task-07",
            }
        }));
        let err = client
            .get_commit_provenance(with_bearer(
                GetCommitProvenanceRequest {
                    project_id: "demo".into(),
                    commit_id: "c1".into(),
                    include_payloads: false,
                },
                &wrong_aud_tok,
            ))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);

        // 6. worker-for-actor forbidden on writes, allowed on read.
        let wfa_tok = rsa_key1.sign(&json!({
            "iss": DEFAULT_ACTOR_ISSUER,
            "sub": "actor/jj-server-agents/task-07",
            "aud": "jj-server",
            "exp": future_exp,
            "worker-for-actor": true,
            "actor.ate.dev": {
                "atespace": "jj-server-agents",
                "actorName": "task-07",
                "actorUID": "uid-task-07",
            }
        }));
        let err = client
            .record_entity_context(with_bearer(
                RecordEntityContextRequest {
                    context: Some(EntityContext {
                        entity_uri: "projects/demo/commits/c1".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                &wfa_tok,
            ))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::PermissionDenied);

        let err = client
            .create_association(with_bearer(
                CreateAssociationRequest {
                    association: Some(EntityAssociation {
                        source_uri: "projects/demo/commits/c1".into(),
                        target_uri: "tasks/t1".into(),
                        association_type: AssociationType::AuthoredBy as i32,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                &wfa_tok,
            ))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::PermissionDenied);

        client
            .get_commit_provenance(with_bearer(
                GetCommitProvenanceRequest {
                    project_id: "demo".into(),
                    commit_id: "c1".into(),
                    include_payloads: false,
                },
                &wfa_tok,
            ))
            .await
            .expect("worker-for-actor allowed on read");

        // 7. JWKS rotation to ES256 kid-2 triggers automatic refresh on kid miss.
        let ec_key2 = SigningKeyPair::generate_es256("kid-2");
        {
            let mut guard = keys.write().await;
            *guard = vec![ec_key2.jwk_json.clone()];
        }
        let rotated_tok = ec_key2.sign(&json!({
            "iss": DEFAULT_ACTOR_ISSUER,
            "sub": "actor/jj-server-agents/task-99",
            "aud": "jj-server",
            "exp": future_exp,
            "actor.ate.dev": {
                "atespace": "jj-server-agents",
                "actorName": "task-99",
                "actorUID": "uid-task-99",
            }
        }));
        let rot_resp = client
            .record_entity_context(with_bearer(
                RecordEntityContextRequest {
                    context: Some(EntityContext {
                        entity_uri: "projects/demo/commits/c99".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                &rotated_tok,
            ))
            .await
            .expect("rotated ES256 token")
            .into_inner();
        assert_eq!(rot_resp.context.unwrap().actor_uid, "uid-task-99");

        // 8. TokenReview: allowed SA vs unauthorized SA vs invalid token.
        let sa_resp = client
            .record_entity_context(with_bearer(
                RecordEntityContextRequest {
                    context: Some(EntityContext {
                        entity_uri: "projects/demo/commits/c1".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                "sa-token-bazel-build",
            ))
            .await
            .expect("allowed SA")
            .into_inner();
        assert_eq!(
            sa_resp.context.unwrap().actor_sub,
            "system:serviceaccount:jj-server-system:bazel-build"
        );

        let err = client
            .record_entity_context(with_bearer(
                RecordEntityContextRequest {
                    context: Some(EntityContext {
                        entity_uri: "projects/demo/commits/c1".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                "sa-token-unauthorized",
            ))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::PermissionDenied);

        let err = client
            .record_entity_context(with_bearer(
                RecordEntityContextRequest {
                    context: Some(EntityContext {
                        entity_uri: "projects/demo/commits/c1".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                "sa-token-bogus",
            ))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
    }

    #[test]
    fn orchestrator_mode_and_substrate_helpers() {
        assert_eq!(
            OrchestratorMode::parse("").unwrap(),
            OrchestratorMode::Substrate
        );
        assert_eq!(
            OrchestratorMode::parse("substrate").unwrap(),
            OrchestratorMode::Substrate
        );
        assert_eq!(
            OrchestratorMode::parse("k8s").unwrap(),
            OrchestratorMode::K8s
        );
        assert!(OrchestratorMode::parse("swarm").is_err());

        assert!(is_substrate_actor_issuer("https://idp.ate-system.svc"));
        assert!(is_substrate_actor_issuer(
            "https://idp.ate-system.svc.cluster.local/"
        ));
        assert!(!is_substrate_actor_issuer("https://accounts.google.com"));

        assert!(is_substrate_ca_file("/run/servicedns-ca/trust-bundle.pem"));
        assert!(is_substrate_ca_file("/run/servicedns-ca"));
        assert!(!is_substrate_ca_file("/etc/ssl/certs/ca-certificates.crt"));

        let map_env = |pairs: &[(&str, &str)]| {
            let map: HashMap<String, String> = pairs
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect();
            move |k: &str| map.get(k).cloned()
        };

        const EMPTY_ARGS: [&str; 0] = [];

        // Explicit k8s mode with ate-system issuer & servicedns CA strips both and uses TokenReview only.
        let k8s_env = map_env(&[
            ("DATABASE_URL", "postgres://postgres@127.0.0.1:5432/db"),
            ("ORCHESTRATOR_MODE", "k8s"),
            ("ACTOR_JWT_ISSUER", "https://idp.ate-system.svc"),
            ("ACTOR_JWT_CA_FILE", "/run/servicedns-ca/trust-bundle.pem"),
            ("ALLOWED_SERVICE_ACCOUNTS", "jj-server-system/bazel-build"),
            ("K8S_API_SERVER", "http://127.0.0.1:6443"),
        ]);
        let cfg = CliConfig::parse_from_args_and_env(EMPTY_ARGS, &k8s_env).unwrap();
        let auth = build_authenticator(&cfg, &k8s_env).unwrap().unwrap();
        assert!(!auth.has_actor_jwt());
        assert!(auth.has_token_review());

        // Explicit k8s mode with no verifiers fails fast.
        let k8s_empty_env = map_env(&[
            ("DATABASE_URL", "postgres://postgres@127.0.0.1:5432/db"),
            ("ORCHESTRATOR_MODE", "k8s"),
        ]);
        let cfg = CliConfig::parse_from_args_and_env(EMPTY_ARGS, &k8s_empty_env).unwrap();
        assert!(build_authenticator(&cfg, &k8s_empty_env).is_err());

        // Explicit substrate mode without ACTOR_JWT_CA_FILE fails fast.
        let sub_missing_ca = map_env(&[
            ("DATABASE_URL", "postgres://postgres@127.0.0.1:5432/db"),
            ("ORCHESTRATOR_MODE", "substrate"),
        ]);
        let cfg = CliConfig::parse_from_args_and_env(EMPTY_ARGS, &sub_missing_ca).unwrap();
        assert!(build_authenticator(&cfg, &sub_missing_ca).is_err());
    }
}
