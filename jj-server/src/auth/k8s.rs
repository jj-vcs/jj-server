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

use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use dashmap::DashMap;
use lru::LruCache;
use parking_lot::Mutex;
use rand::Rng as _;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::auth::oidc::{add_pem_root_ca, ensure_rustls_crypto_provider};
use crate::config::ServerConfig;
use crate::error_util::{StoreError, StoreResult};
use crate::traits::CallerIdentity;

const DEFAULT_K8S_CA_PATH: &str = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt";
const HTTP_TIMEOUT: Duration = Duration::from_secs(10);

/// Upper bound on how long a successful TokenReview result is reused (kube-apiserver's own
/// webhook token authenticator caches authenticated results for 2 minutes).
const TOKEN_CACHE_MAX_TTL: Duration = Duration::from_secs(60);
/// Cached entries expire at least this long before the token's own `exp` claim.
const TOKEN_EXP_SAFETY_MARGIN: Duration = Duration::from_secs(5);
/// TTL used when the bearer token carries no parseable `exp` claim.
const TOKEN_CACHE_TTL_WITHOUT_EXP: Duration = Duration::from_secs(10);
/// Maximum number of distinct cached tokens (one per caller Pod/ServiceAccount token).
const TOKEN_CACHE_CAPACITY: usize = 16_384;
/// Total TokenReview attempts for retryable responses (HTTP 429/5xx or transport errors).
const TOKEN_REVIEW_MAX_ATTEMPTS: u32 = 5;
const TOKEN_REVIEW_BACKOFF_BASE: Duration = Duration::from_millis(100);
const TOKEN_REVIEW_BACKOFF_CAP: Duration = Duration::from_secs(2);
const TOKEN_REVIEW_RETRY_AFTER_CAP: Duration = Duration::from_secs(5);

type TokenKey = [u8; 32];

#[derive(Clone)]
struct CachedIdentity {
    identity: CallerIdentity,
    expires_at: Instant,
}

#[derive(Debug, Serialize)]
struct TokenReviewRequest<'a> {
    #[serde(rename = "apiVersion")]
    api_version: &'static str,
    kind: &'static str,
    spec: TokenReviewSpec<'a>,
}

#[derive(Debug, Serialize)]
struct TokenReviewSpec<'a> {
    token: &'a str,
    audiences: &'a [String],
}

#[derive(Debug, Deserialize)]
struct TokenReviewResponse {
    status: Option<TokenReviewStatus>,
}

#[derive(Debug, Deserialize)]
struct TokenReviewStatus {
    #[serde(default)]
    authenticated: bool,
    // Kubernetes sends `"user": {}` (no `username`) when it rejects a token, so neither the
    // object nor its fields may be required for the response to decode.
    #[serde(default)]
    user: Option<TokenReviewUser>,
    #[serde(default)]
    audiences: Vec<String>,
    #[serde(default)]
    error: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct TokenReviewUser {
    #[serde(default)]
    username: String,
}

pub struct K8sTokenReviewVerifier {
    endpoint_url: Option<String>,
    audience: String,
    audiences_vec: Vec<String>,
    sa_token_path: PathBuf,
    allowed_service_accounts: HashSet<String>,
    http_client: reqwest::Client,
    /// Successful (authenticated + allowlisted) identities keyed by SHA-256 of the bearer
    /// token. Rejections are never cached.
    cache: Mutex<LruCache<TokenKey, CachedIdentity>>,
    /// Per-token single-flight locks so concurrent RPCs carrying the same new token issue one
    /// TokenReview instead of one per RPC.
    inflight: DashMap<TokenKey, Arc<tokio::sync::Mutex<()>>>,
}

struct InflightCleanup<'a> {
    inflight: &'a DashMap<TokenKey, Arc<tokio::sync::Mutex<()>>>,
    key: TokenKey,
    flight: Arc<tokio::sync::Mutex<()>>,
}

impl Drop for InflightCleanup<'_> {
    fn drop(&mut self) {
        self.inflight
            .remove_if(&self.key, |_, v| Arc::ptr_eq(v, &self.flight));
    }
}

/// Outcome of a single TokenReview HTTP attempt.
enum ReviewAttempt {
    Body(bytes::Bytes),
    Retryable {
        reason: String,
        retry_after: Option<Duration>,
    },
    Fatal(tonic::Status),
}

impl K8sTokenReviewVerifier {
    pub fn from_config(config: &ServerConfig) -> StoreResult<Self> {
        ensure_rustls_crypto_provider();
        let endpoint_url = resolve_token_review_endpoint(config.k8s_token_review_url.as_deref());

        let mut builder = reqwest::Client::builder()
            .use_rustls_tls()
            .timeout(HTTP_TIMEOUT);
        if config.k8s_ca_cert_path.exists() {
            builder = add_pem_root_ca(builder, &config.k8s_ca_cert_path)?;
        } else if config.k8s_ca_cert_path != Path::new(DEFAULT_K8S_CA_PATH) {
            return Err(StoreError::InvalidArgument(format!(
                "configured k8s_ca_cert_path {:?} does not exist",
                config.k8s_ca_cert_path
            )));
        }

        let http_client = builder.build().map_err(|e| {
            StoreError::Internal(format!("build Kubernetes TokenReview client: {e}"))
        })?;

        let allowed_service_accounts: HashSet<String> = config
            .allowed_service_accounts
            .iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();

        let audience = config.actor_jwt_audience.trim().to_string();
        Ok(Self::new(
            endpoint_url,
            audience,
            config.k8s_sa_token_path.clone(),
            allowed_service_accounts,
            http_client,
        ))
    }

    fn new(
        endpoint_url: Option<String>,
        audience: String,
        sa_token_path: PathBuf,
        allowed_service_accounts: HashSet<String>,
        http_client: reqwest::Client,
    ) -> Self {
        Self {
            endpoint_url,
            audiences_vec: vec![audience.clone()],
            audience,
            sa_token_path,
            allowed_service_accounts,
            http_client,
            cache: Mutex::new(LruCache::new(
                NonZeroUsize::new(TOKEN_CACHE_CAPACITY).expect("non-zero cache capacity"),
            )),
            inflight: DashMap::new(),
        }
    }

    pub fn is_configured(&self) -> bool {
        self.endpoint_url.is_some()
    }

    pub async fn verify_service_account_token(
        &self,
        token: &str,
    ) -> Result<CallerIdentity, tonic::Status> {
        let url = self.endpoint_url.as_deref().ok_or_else(|| {
            tonic::Status::unauthenticated(
                "Kubernetes TokenReview endpoint is not configured for ServiceAccount authentication",
            )
        })?;

        let key: TokenKey = Sha256::digest(token.as_bytes()).into();
        if let Some(identity) = self.cached_identity(&key) {
            return Ok(identity);
        }

        let flight = self
            .inflight
            .entry(key)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        // Removes this flight's entry on every exit path, including RPC cancellation mid-review.
        let _cleanup = InflightCleanup {
            inflight: &self.inflight,
            key,
            flight: flight.clone(),
        };
        let result = {
            let _guard = flight.lock().await;
            // Another RPC with the same token may have completed the review while we waited.
            if let Some(identity) = self.cached_identity(&key) {
                Ok(identity)
            } else {
                let reviewed = self.review_with_retry(url, token).await;
                if let Ok(identity) = &reviewed {
                    let ttl = cache_ttl_for_token(token, SystemTime::now());
                    if !ttl.is_zero() {
                        self.cache.lock().put(
                            key,
                            CachedIdentity {
                                identity: identity.clone(),
                                expires_at: Instant::now() + ttl,
                            },
                        );
                    }
                }
                reviewed
            }
        };
        result
    }

    fn cached_identity(&self, key: &TokenKey) -> Option<CallerIdentity> {
        let mut cache = self.cache.lock();
        match cache.get(key) {
            Some(entry) if Instant::now() < entry.expires_at => Some(entry.identity.clone()),
            Some(_) => {
                cache.pop(key);
                None
            }
            None => None,
        }
    }

    /// Issues the TokenReview, retrying HTTP 429/5xx and transport failures with Retry-After
    /// aware jittered backoff. Exhausted retries surface as `Unavailable` (retryable by
    /// clients) rather than `Unauthenticated`.
    async fn review_with_retry(
        &self,
        url: &str,
        token: &str,
    ) -> Result<CallerIdentity, tonic::Status> {
        let mut last_reason = String::new();
        for attempt in 0..TOKEN_REVIEW_MAX_ATTEMPTS {
            match self.review_once(url, token).await {
                ReviewAttempt::Body(body) => {
                    return identity_from_token_review(
                        &body,
                        &self.audience,
                        &self.allowed_service_accounts,
                    );
                }
                ReviewAttempt::Fatal(status) => return Err(status),
                ReviewAttempt::Retryable {
                    reason,
                    retry_after,
                } => {
                    last_reason = reason;
                    if attempt + 1 < TOKEN_REVIEW_MAX_ATTEMPTS {
                        tokio::time::sleep(retry_delay(attempt, retry_after)).await;
                    }
                }
            }
        }
        Err(tonic::Status::unavailable(format!(
            "Kubernetes TokenReview unavailable after {TOKEN_REVIEW_MAX_ATTEMPTS} attempts: {last_reason}"
        )))
    }

    async fn review_once(&self, url: &str, token: &str) -> ReviewAttempt {
        let payload = TokenReviewRequest {
            api_version: "authentication.k8s.io/v1",
            kind: "TokenReview",
            spec: TokenReviewSpec {
                token,
                audiences: &self.audiences_vec,
            },
        };

        let mut req_builder = self.http_client.post(url).json(&payload);
        if self.sa_token_path.exists() {
            if let Ok(raw_sa_token) = tokio::fs::read_to_string(&self.sa_token_path).await {
                let reviewer_jwt = raw_sa_token.trim();
                if !reviewer_jwt.is_empty() {
                    req_builder = req_builder.bearer_auth(reviewer_jwt);
                }
            }
        }

        let resp = match req_builder.send().await {
            Ok(resp) => resp,
            Err(e) => {
                return ReviewAttempt::Retryable {
                    reason: format!("request to {url} failed: {e}"),
                    retry_after: None,
                };
            }
        };
        let status = resp.status();
        if !status.is_success() {
            if is_retryable_http_status(status) {
                return ReviewAttempt::Retryable {
                    reason: format!("Kubernetes TokenReview returned HTTP {status}"),
                    retry_after: parse_retry_after(resp.headers()),
                };
            }
            return ReviewAttempt::Fatal(tonic::Status::unauthenticated(format!(
                "Kubernetes TokenReview returned HTTP {status}"
            )));
        }

        match resp.bytes().await {
            Ok(body) => ReviewAttempt::Body(body),
            Err(e) => ReviewAttempt::Retryable {
                reason: format!("read TokenReview response body: {e}"),
                retry_after: None,
            },
        }
    }
}

fn is_retryable_http_status(status: reqwest::StatusCode) -> bool {
    status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error()
}

fn parse_retry_after(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map(|secs| Duration::from_secs(secs).min(TOKEN_REVIEW_RETRY_AFTER_CAP))
}

/// Equal-jitter exponential backoff (`base * 2^attempt`, capped), raised to any server-provided
/// `Retry-After`.
fn retry_delay(attempt: u32, retry_after: Option<Duration>) -> Duration {
    let exp = TOKEN_REVIEW_BACKOFF_BASE
        .saturating_mul(1u32 << attempt.min(16))
        .min(TOKEN_REVIEW_BACKOFF_CAP);
    let half = exp / 2;
    let jitter_ms = rand::thread_rng().gen_range(0..=half.as_millis() as u64);
    let backoff = half + Duration::from_millis(jitter_ms);
    match retry_after {
        Some(ra) if ra > backoff => ra,
        _ => backoff,
    }
}

/// Extracts the unverified `exp` claim (seconds since epoch) from a JWT. Only used to bound the
/// cache TTL of a token kube-apiserver has already authenticated.
fn jwt_exp_unverified(token: &str) -> Option<u64> {
    let payload_b64 = token.split('.').nth(1)?;
    let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload_b64.trim_end_matches('='))
        .ok()?;
    let value: serde_json::Value = serde_json::from_slice(&payload).ok()?;
    value.get("exp")?.as_u64()
}

/// Returns how long an authenticated token may be served from cache:
/// `min(TOKEN_CACHE_MAX_TTL, exp - now - TOKEN_EXP_SAFETY_MARGIN)`, or zero when the token is
/// expired or about to expire.
fn cache_ttl_for_token(token: &str, now: SystemTime) -> Duration {
    let Some(exp) = jwt_exp_unverified(token) else {
        return TOKEN_CACHE_TTL_WITHOUT_EXP;
    };
    let now_secs = now
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let remaining = Duration::from_secs(exp.saturating_sub(now_secs));
    remaining
        .saturating_sub(TOKEN_EXP_SAFETY_MARGIN)
        .min(TOKEN_CACHE_MAX_TTL)
}

/// Decodes a TokenReview response body and maps it to a caller identity.
///
/// A rejected token yields Unauthenticated "TokenReview rejected token: <server error>". An
/// authenticated status must carry a non-empty `user.username` naming an allowlisted
/// ServiceAccount, and its audiences (when present) must include `audience`.
fn identity_from_token_review(
    body: &[u8],
    audience: &str,
    allowed_service_accounts: &HashSet<String>,
) -> Result<CallerIdentity, tonic::Status> {
    let review: TokenReviewResponse = serde_json::from_slice(body).map_err(|e| {
        tonic::Status::unauthenticated(format!("invalid TokenReview response JSON: {e}"))
    })?;
    let status = review.status.ok_or_else(|| {
        tonic::Status::unauthenticated("TokenReview response missing status object")
    })?;

    if !status.authenticated {
        let reason = status
            .error
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "token is not authenticated".to_string());
        return Err(tonic::Status::unauthenticated(format!(
            "TokenReview rejected token: {reason}"
        )));
    }

    if !status.audiences.is_empty() && !status.audiences.iter().any(|a| a == audience) {
        return Err(tonic::Status::unauthenticated(format!(
            "TokenReview audiences {:?} do not intersect required audience {:?}",
            status.audiences, audience
        )));
    }

    let user = status.user.ok_or_else(|| {
        tonic::Status::unauthenticated("TokenReview authenticated status missing user field")
    })?;
    if user.username.is_empty() {
        return Err(tonic::Status::unauthenticated(
            "TokenReview authenticated status missing user.username",
        ));
    }

    let (namespace_ref, sa_name_ref) = parse_service_account_username(&user.username)?;
    let namespace = namespace_ref.to_string();
    let sa_name = sa_name_ref.to_string();
    let ns_sa = format!("{namespace}/{sa_name}");
    if !allowed_service_accounts.contains(&ns_sa) {
        return Err(tonic::Status::permission_denied(format!(
            "Kubernetes ServiceAccount {ns_sa:?} is not authorized in allowed_service_accounts"
        )));
    }

    Ok(CallerIdentity::ServiceAccount {
        sub: user.username,
        namespace,
        name: sa_name,
    })
}

pub(crate) fn resolve_token_review_endpoint(configured_url: Option<&str>) -> Option<String> {
    let base = if let Some(raw) = configured_url.map(str::trim).filter(|s| !s.is_empty()) {
        raw.trim_end_matches('/').to_string()
    } else {
        let host = std::env::var("KUBERNETES_SERVICE_HOST")
            .ok()
            .map(|h| h.trim().to_string())
            .filter(|h| !h.is_empty())?;
        let port = std::env::var("KUBERNETES_SERVICE_PORT")
            .ok()
            .map(|p| p.trim().to_string())
            .filter(|p| !p.is_empty())
            .unwrap_or_else(|| "443".to_string());
        let formatted_host = if host.contains(':') && !host.starts_with('[') {
            format!("[{host}]")
        } else {
            host
        };
        format!("https://{formatted_host}:{port}")
    };

    if base.ends_with("/apis/authentication.k8s.io/v1/tokenreviews") {
        Some(base)
    } else {
        Some(format!("{base}/apis/authentication.k8s.io/v1/tokenreviews"))
    }
}

pub(crate) fn parse_service_account_username(
    username: &str,
) -> Result<(&str, &str), tonic::Status> {
    let rest = username
        .strip_prefix("system:serviceaccount:")
        .ok_or_else(|| {
            tonic::Status::permission_denied(format!(
                "authenticated Kubernetes principal {username:?} is not a ServiceAccount"
            ))
        })?;
    let mut parts = rest.split(':');
    let ns = parts.next().unwrap_or("");
    let sa = parts.next().unwrap_or("");
    if ns.is_empty() || sa.is_empty() || parts.next().is_some() {
        return Err(tonic::Status::permission_denied(format!(
            "malformed Kubernetes ServiceAccount username {username:?}"
        )));
    }
    Ok((ns, sa))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn allowed() -> HashSet<String> {
        ["jj-server-system/jj-server-operator".to_string()]
            .into_iter()
            .collect()
    }

    #[test]
    fn rejected_token_with_empty_user_object_reports_server_error() {
        // Exact shape the Kubernetes API server returns (HTTP 201) for an invalid token.
        let body = br#"{
            "kind": "TokenReview",
            "apiVersion": "authentication.k8s.io/v1",
            "metadata": {"creationTimestamp": null},
            "spec": {"token": "not-a-real-token", "audiences": ["jj-server"]},
            "status": {"user": {}, "error": "invalid bearer token"}
        }"#;
        let err = identity_from_token_review(body, "jj-server", &allowed()).unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
        assert_eq!(
            err.message(),
            "TokenReview rejected token: invalid bearer token"
        );
    }

    #[test]
    fn rejected_token_without_error_string_uses_default_reason() {
        let body = br#"{"status": {"authenticated": false, "user": {}}}"#;
        let err = identity_from_token_review(body, "jj-server", &allowed()).unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
        assert_eq!(
            err.message(),
            "TokenReview rejected token: token is not authenticated"
        );
    }

    #[test]
    fn authenticated_with_empty_username_is_rejected() {
        for body in [
            &br#"{"status": {"authenticated": true, "user": {}, "audiences": ["jj-server"]}}"#[..],
            &br#"{"status": {"authenticated": true, "user": {"username": ""}}}"#[..],
        ] {
            let err = identity_from_token_review(body, "jj-server", &allowed()).unwrap_err();
            assert_eq!(err.code(), tonic::Code::Unauthenticated);
            assert_eq!(
                err.message(),
                "TokenReview authenticated status missing user.username"
            );
        }
    }

    #[test]
    fn authenticated_without_user_is_rejected() {
        let body = br#"{"status": {"authenticated": true, "audiences": ["jj-server"]}}"#;
        let err = identity_from_token_review(body, "jj-server", &allowed()).unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
        assert_eq!(
            err.message(),
            "TokenReview authenticated status missing user field"
        );
    }

    #[test]
    fn valid_allowlisted_service_account_is_accepted() {
        let body = br#"{
            "status": {
                "authenticated": true,
                "user": {
                    "username": "system:serviceaccount:jj-server-system:jj-server-operator",
                    "uid": "sa-uid-operator",
                    "groups": ["system:serviceaccounts"]
                },
                "audiences": ["jj-server"]
            }
        }"#;
        let identity = identity_from_token_review(body, "jj-server", &allowed()).unwrap();
        assert_eq!(
            identity,
            CallerIdentity::ServiceAccount {
                sub: "system:serviceaccount:jj-server-system:jj-server-operator".into(),
                namespace: "jj-server-system".into(),
                name: "jj-server-operator".into(),
            }
        );
    }

    #[test]
    fn authenticated_checks_still_enforce_audience_and_allowlist() {
        let wrong_aud = br#"{"status": {"authenticated": true,
            "user": {"username": "system:serviceaccount:jj-server-system:jj-server-operator"},
            "audiences": ["other"]}}"#;
        let err = identity_from_token_review(wrong_aud, "jj-server", &allowed()).unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);

        let not_allowed = br#"{"status": {"authenticated": true,
            "user": {"username": "system:serviceaccount:default:default"},
            "audiences": ["jj-server"]}}"#;
        let err = identity_from_token_review(not_allowed, "jj-server", &allowed()).unwrap_err();
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
    }

    #[test]
    fn malformed_json_is_unauthenticated() {
        let err = identity_from_token_review(b"not json", "jj-server", &allowed()).unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
        assert!(err
            .message()
            .starts_with("invalid TokenReview response JSON"));
    }

    fn jwt_with_exp(exp: u64, jti: &str) -> String {
        let enc = base64::engine::general_purpose::URL_SAFE_NO_PAD;
        let header = enc.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
        let payload = enc.encode(format!(r#"{{"exp":{exp},"jti":"{jti}"}}"#));
        format!("{header}.{payload}.c2ln")
    }

    fn unix_now() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
    }

    #[test]
    fn cache_ttl_is_bounded_by_max_ttl_and_token_exp() {
        let now = SystemTime::now();
        let now_secs = now.duration_since(UNIX_EPOCH).unwrap().as_secs();
        // Far-future exp: capped at TOKEN_CACHE_MAX_TTL.
        assert_eq!(
            cache_ttl_for_token(&jwt_with_exp(now_secs + 3600, "a"), now),
            TOKEN_CACHE_MAX_TTL
        );
        // exp in 20s: 20s - 5s safety margin.
        assert_eq!(
            cache_ttl_for_token(&jwt_with_exp(now_secs + 20, "b"), now),
            Duration::from_secs(15)
        );
        // Expiring within the safety margin or already expired: never cached.
        assert_eq!(
            cache_ttl_for_token(&jwt_with_exp(now_secs + 3, "c"), now),
            Duration::ZERO
        );
        assert_eq!(
            cache_ttl_for_token(&jwt_with_exp(now_secs - 60, "d"), now),
            Duration::ZERO
        );
        // Opaque token without exp: short fixed TTL.
        assert_eq!(
            cache_ttl_for_token("opaque-token", now),
            TOKEN_CACHE_TTL_WITHOUT_EXP
        );
    }

    #[test]
    fn retry_delay_honors_retry_after_and_cap() {
        for attempt in 0..8 {
            let d = retry_delay(attempt, None);
            assert!(d <= TOKEN_REVIEW_BACKOFF_CAP, "attempt {attempt}: {d:?}");
            assert!(
                d >= TOKEN_REVIEW_BACKOFF_BASE / 2,
                "attempt {attempt}: {d:?}"
            );
        }
        assert_eq!(
            retry_delay(0, Some(Duration::from_secs(3))),
            Duration::from_secs(3)
        );
        assert!(is_retryable_http_status(
            reqwest::StatusCode::TOO_MANY_REQUESTS
        ));
        assert!(is_retryable_http_status(
            reqwest::StatusCode::SERVICE_UNAVAILABLE
        ));
        assert!(!is_retryable_http_status(reqwest::StatusCode::UNAUTHORIZED));
        assert!(!is_retryable_http_status(reqwest::StatusCode::FORBIDDEN));
    }

    /// Mock kube-apiserver TokenReview endpoint. `plan` holds HTTP status codes returned for the
    /// first N calls; subsequent calls answer with `final_body` (HTTP 201).
    struct MockApiServer {
        url: String,
        calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    async fn start_mock(plan: Vec<u16>, final_body: &'static str) -> MockApiServer {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));
        let plan = Arc::new(plan);
        let calls_svc = calls.clone();
        let app = axum::Router::new().route(
            "/apis/authentication.k8s.io/v1/tokenreviews",
            axum::routing::post(move || {
                let calls = calls_svc.clone();
                let plan = plan.clone();
                async move {
                    let n = calls.fetch_add(1, Ordering::SeqCst);
                    // Widen the single-flight window so concurrent callers overlap.
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    match plan.get(n) {
                        Some(&code) => axum::response::Response::builder()
                            .status(code)
                            .header("Retry-After", "0")
                            .body(axum::body::Body::from("throttled"))
                            .unwrap(),
                        None => axum::response::Response::builder()
                            .status(201)
                            .header("Content-Type", "application/json")
                            .body(axum::body::Body::from(final_body))
                            .unwrap(),
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        MockApiServer {
            url: format!("http://{addr}/apis/authentication.k8s.io/v1/tokenreviews"),
            calls,
        }
    }

    fn verifier_for(url: &str) -> K8sTokenReviewVerifier {
        K8sTokenReviewVerifier::new(
            Some(url.to_string()),
            "jj-server".to_string(),
            PathBuf::from("/nonexistent/sa-token"),
            allowed(),
            reqwest::Client::builder()
                .timeout(HTTP_TIMEOUT)
                .build()
                .unwrap(),
        )
    }

    const OK_BODY: &str = r#"{"status":{"authenticated":true,
        "user":{"username":"system:serviceaccount:jj-server-system:jj-server-operator"},
        "audiences":["jj-server"]}}"#;
    const REJECT_BODY: &str = r#"{"status":{"user":{},"error":"invalid bearer token"}}"#;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_rpcs_with_same_token_issue_one_token_review() {
        use std::sync::atomic::Ordering;
        let mock = start_mock(vec![], OK_BODY).await;
        let verifier = Arc::new(verifier_for(&mock.url));
        let token = jwt_with_exp(unix_now() + 3600, "pod-a");

        let mut tasks = Vec::new();
        for _ in 0..64 {
            let v = verifier.clone();
            let t = token.clone();
            tasks.push(tokio::spawn(async move {
                v.verify_service_account_token(&t).await
            }));
        }
        for t in tasks {
            let id = t.await.unwrap().unwrap();
            assert_eq!(
                id.sub(),
                "system:serviceaccount:jj-server-system:jj-server-operator"
            );
        }
        // Subsequent RPCs are served from cache.
        for _ in 0..100 {
            verifier.verify_service_account_token(&token).await.unwrap();
        }
        assert_eq!(mock.calls.load(Ordering::SeqCst), 1);

        // A different Pod token is reviewed independently.
        let other = jwt_with_exp(unix_now() + 3600, "pod-b");
        verifier.verify_service_account_token(&other).await.unwrap();
        assert_eq!(mock.calls.load(Ordering::SeqCst), 2);
        assert!(verifier.inflight.is_empty());
    }

    #[tokio::test]
    async fn cancelled_review_does_not_leak_inflight_entry() {
        let mock = start_mock(vec![], OK_BODY).await;
        let verifier = verifier_for(&mock.url);
        let token = jwt_with_exp(unix_now() + 3600, "cancelled");
        // The mock sleeps 50ms per review, so a 5ms timeout cancels mid-review.
        let res = tokio::time::timeout(
            Duration::from_millis(5),
            verifier.verify_service_account_token(&token),
        )
        .await;
        assert!(res.is_err(), "expected the review to be cancelled");
        assert!(verifier.inflight.is_empty());
        assert!(verifier.cache.lock().is_empty());
    }

    #[tokio::test]
    async fn rejected_tokens_are_never_cached() {
        use std::sync::atomic::Ordering;
        let mock = start_mock(vec![], REJECT_BODY).await;
        let verifier = verifier_for(&mock.url);
        let token = jwt_with_exp(unix_now() + 3600, "bad");
        for i in 1..=3 {
            let err = verifier
                .verify_service_account_token(&token)
                .await
                .unwrap_err();
            assert_eq!(err.code(), tonic::Code::Unauthenticated);
            assert_eq!(
                err.message(),
                "TokenReview rejected token: invalid bearer token"
            );
            assert_eq!(mock.calls.load(Ordering::SeqCst), i);
        }
    }

    #[tokio::test]
    async fn near_expiry_tokens_are_not_cached() {
        use std::sync::atomic::Ordering;
        let mock = start_mock(vec![], OK_BODY).await;
        let verifier = verifier_for(&mock.url);
        let token = jwt_with_exp(unix_now() + 2, "expiring");
        verifier.verify_service_account_token(&token).await.unwrap();
        verifier.verify_service_account_token(&token).await.unwrap();
        assert_eq!(mock.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn throttled_token_review_is_retried_then_succeeds() {
        use std::sync::atomic::Ordering;
        let mock = start_mock(vec![429, 503, 429], OK_BODY).await;
        let verifier = verifier_for(&mock.url);
        let token = jwt_with_exp(unix_now() + 3600, "throttled");
        let id = verifier.verify_service_account_token(&token).await.unwrap();
        assert_eq!(
            id.sub(),
            "system:serviceaccount:jj-server-system:jj-server-operator"
        );
        assert_eq!(mock.calls.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn persistent_throttling_maps_to_unavailable_and_is_not_cached() {
        use std::sync::atomic::Ordering;
        let mock = start_mock(vec![429; 64], OK_BODY).await;
        let verifier = verifier_for(&mock.url);
        let token = jwt_with_exp(unix_now() + 3600, "always-throttled");
        let err = verifier
            .verify_service_account_token(&token)
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unavailable);
        assert!(err.message().contains("HTTP 429"), "{}", err.message());
        assert_eq!(
            mock.calls.load(Ordering::SeqCst),
            TOKEN_REVIEW_MAX_ATTEMPTS as usize
        );
        assert!(verifier.cache.lock().is_empty());
    }

    #[tokio::test]
    async fn non_retryable_http_error_stays_unauthenticated_without_retry() {
        use std::sync::atomic::Ordering;
        let mock = start_mock(vec![401; 8], OK_BODY).await;
        let verifier = verifier_for(&mock.url);
        let token = jwt_with_exp(unix_now() + 3600, "reviewer-unauthorized");
        let err = verifier
            .verify_service_account_token(&token)
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
        assert_eq!(mock.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn cached_identity_still_enforces_allowlist_on_first_review() {
        use std::sync::atomic::Ordering;
        const NOT_ALLOWED: &str = r#"{"status":{"authenticated":true,
            "user":{"username":"system:serviceaccount:default:default"},
            "audiences":["jj-server"]}}"#;
        let mock = start_mock(vec![], NOT_ALLOWED).await;
        let verifier = verifier_for(&mock.url);
        let token = jwt_with_exp(unix_now() + 3600, "not-allowlisted");
        for i in 1..=2 {
            let err = verifier
                .verify_service_account_token(&token)
                .await
                .unwrap_err();
            assert_eq!(err.code(), tonic::Code::PermissionDenied);
            assert_eq!(mock.calls.load(Ordering::SeqCst), i);
        }
    }
}
