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

//! OIDC and Agent Substrate actor JWT validation backed by cached JWKS discovery.
//!
//! # Authority and Crash-Safety Ordering
//! Discovery documents must match the configured issuer exactly and cannot downgrade an
//! HTTPS issuer to a plaintext `jwks_uri`. The authenticator registry routes every spelling of
//! the configured issuer here (see `issuer::normalize_issuer`), where decoding still requires
//! exact issuer equality, so variants never fall through to other authenticators.
//! Construction refuses known public multi-tenant issuers in every normalised spelling, because
//! the generic (actor) claims variant admits every verified token under the legacy flags. The
//! Google claims variant is built only by config mode, with Google's pinned JWKS, both Google
//! issuer spellings, RS256 only, and classification by audience (see `google`).
//!
//! # Concurrency and Merge Invariants
//! Initial JWKS loads and miss-triggered refreshes serialize behind a singleflight mutex with
//! cooldown backoff so unknown-`kid` bursts and identity-provider outages cannot flood remote
//! discovery or JWKS endpoints. After `jwks_ttl` expires, failed refreshes serve stale cached
//! keys for up to `jwks_max_stale_age` (default 1h) before failing closed with `UNAVAILABLE`.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use jsonwebtoken::jwk::{
    AlgorithmParameters, EllipticCurve, Jwk, JwkSet, KeyAlgorithm, KeyOperations, PublicKeyUse,
};
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use serde::Deserialize;

use super::google::{GOOGLE_ISSUERS, GOOGLE_JWKS_URI, GoogleClasses, classify_google};
use super::issuer::{normalize_issuer, public_issuer_host};
use super::{
    Authenticated, CallerKind, HTTP_REQUEST_TIMEOUT, MAX_HTTP_BODY_BYTES, VerifiedAuth,
    VerifyError, build_http_client, effective_http_timeout, read_bounded_json,
    validate_endpoint_url, validate_identity_text,
};

use super::admission::VerifiedCredential;

/// Clock skew tolerated on `exp` and `nbf`, in seconds: a token is accepted up to a minute after
/// it expires and a minute before it becomes valid. Set here rather than left to the library
/// default, so the window is a decision of this server.
pub(super) const JWT_CLOCK_LEEWAY_SECS: u64 = 60;

const DEFAULT_JWKS_CACHE_TTL: Duration = Duration::from_secs(15 * 60);
const DEFAULT_JWKS_MAX_STALE_AGE: Duration = Duration::from_secs(60 * 60);
const DEFAULT_JWKS_REFRESH_COOLDOWN: Duration = Duration::from_secs(10);
pub(super) const MAX_CANDIDATE_KEYS: usize = 8;

/// Configuration for validating OIDC / Agent Substrate Actor JWTs via JWKS.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OidcAuthConfig {
    pub issuer: String,
    pub audience: String,
    pub jwks_uri: Option<String>,
    pub ca_cert: Option<PathBuf>,
    /// Restricts OIDC actor JWT repository-scoped mutations to `<alnum>_<atespace>_<actorName>`
    /// repositories matching the actor's `atespace` and `actorName` claims. Only confines OIDC
    /// actor tokens; it does not protect an actor's repository from other authenticated identities
    /// (OIDC tokens without `actor.ate.dev`, Kubernetes ServiceAccount tokens, or static Bearer
    /// tokens can still modify or delete it).
    pub enforce_actor_repo_suffix: bool,
}

impl OidcAuthConfig {
    pub fn new(issuer: impl Into<String>, audience: impl Into<String>) -> Self {
        Self {
            issuer: issuer.into(),
            audience: audience.into(),
            jwks_uri: None,
            ca_cert: None,
            enforce_actor_repo_suffix: false,
        }
    }
}

fn parse_optional_claim_string(
    map: &serde_json::Map<String, serde_json::Value>,
    key: &str,
) -> Result<Option<String>, String> {
    match map.get(key) {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::String(s)) => {
            if s.bytes().any(|b| b.is_ascii_control()) {
                return Err(format!(
                    "invalid actor.ate.dev.{key} claim (contains ASCII control characters)"
                ));
            }
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                Ok(Some(validate_identity_text(trimmed, key)?))
            }
        }
        Some(_) => Err(format!("actor.ate.dev.{key} claim must be a JSON string")),
    }
}

pub(super) fn parse_worker_for_actor(val: Option<&serde_json::Value>) -> bool {
    match val {
        None | Some(serde_json::Value::Null) | Some(serde_json::Value::Bool(false)) => false,
        Some(serde_json::Value::String(s)) => !s.trim().is_empty(),
        // Fail safe (read-only) for `true` and any present object, array, or numeric claim
        // (including `{}` marker objects emitted by Go `*struct{}` presence claims).
        Some(
            serde_json::Value::Bool(true)
            | serde_json::Value::Object(_)
            | serde_json::Value::Array(_)
            | serde_json::Value::Number(_),
        ) => true,
    }
}

fn looks_like_jwt(token: &str) -> bool {
    let mut parts = token.split('.');
    let Some(p1) = parts.next() else {
        return false;
    };
    let Some(p2) = parts.next() else {
        return false;
    };
    let Some(p3) = parts.next() else {
        return false;
    };
    parts.next().is_none() && !p1.is_empty() && !p2.is_empty() && !p3.is_empty()
}

fn jwk_matches_algorithm(jwk: &Jwk, alg: Algorithm) -> bool {
    if let Some(use_val) = &jwk.common.public_key_use
        && *use_val != PublicKeyUse::Signature
    {
        return false;
    }
    if let Some(ops) = &jwk.common.key_operations
        && !ops.contains(&KeyOperations::Verify)
    {
        return false;
    }
    if let Some(key_alg) = jwk.common.key_algorithm {
        let expected = match alg {
            Algorithm::RS256 => KeyAlgorithm::RS256,
            Algorithm::ES256 => KeyAlgorithm::ES256,
            _ => return false,
        };
        if key_alg != expected {
            return false;
        }
    }
    match (alg, &jwk.algorithm) {
        (Algorithm::RS256, AlgorithmParameters::RSA(_)) => true,
        (Algorithm::ES256, AlgorithmParameters::EllipticCurve(ec)) => {
            ec.curve == EllipticCurve::P256
        }
        _ => false,
    }
}

#[derive(Deserialize)]
pub(super) struct OidcDiscoveryDocument {
    pub(super) issuer: String,
    pub(super) jwks_uri: String,
}

pub(super) fn validate_discovery_document(
    configured_issuer: &str,
    doc: &OidcDiscoveryDocument,
) -> Result<String, String> {
    if doc.issuer != configured_issuer {
        return Err("OIDC discovery issuer does not match configured issuer".to_string());
    }
    let (_, parsed_issuer) = validate_endpoint_url(configured_issuer, "OIDC issuer", false)?;
    let (validated_jwks_uri, parsed_jwks_uri) =
        validate_endpoint_url(&doc.jwks_uri, "discovered OIDC jwks_uri", true)?;
    if parsed_issuer.scheme() == "https" && parsed_jwks_uri.scheme() != "https" {
        return Err(
            "discovered OIDC jwks_uri must use https:// when configured issuer uses https://"
                .to_string(),
        );
    }
    Ok(validated_jwks_uri)
}

/// The single-string `aud` of a token whose signature has already verified.
fn extract_verified_payload_audience(token: &str) -> Option<String> {
    let payload = token.split('.').nth(1)?.trim_end_matches('=');
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .ok()?;
    let claims: serde_json::Value = serde_json::from_slice(&decoded).ok()?;
    claims.get("aud")?.as_str().map(str::to_string)
}

#[derive(Deserialize)]
struct UnverifiedIssuerClaim {
    #[serde(default)]
    iss: Option<String>,
}

pub(super) fn extract_unverified_issuer(token: &str) -> Option<String> {
    // Decode only the base64url payload segment (tolerating trailing `=` padding) without
    // parsing `Header.alg`, so tokens with unsupported/unrecognized algorithms (for example
    // `ES512` or `none`) or padded base64url payloads claiming our OIDC issuer are still
    // routed authoritatively to OIDC verification and fail closed instead of falling through
    // to Kubernetes TokenReview.
    let mut parts = token.split('.');
    let (Some(header), Some(payload), Some(_sig), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return None;
    };
    if header.is_empty() || payload.is_empty() {
        return None;
    }
    let unpadded_payload = payload.trim_end_matches('=');
    if unpadded_payload.is_empty() {
        return None;
    }
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(unpadded_payload)
        .ok()?;
    serde_json::from_slice::<UnverifiedIssuerClaim>(&decoded)
        .ok()
        .and_then(|claims| claims.iss)
}

#[derive(Deserialize)]
pub(super) struct OidcClaims {
    pub(super) sub: String,
    exp: u64,
    #[serde(rename = "actor.ate.dev", default)]
    actor: Option<serde_json::Value>,
    #[serde(rename = "worker-for-actor", default)]
    worker_for_actor: Option<serde_json::Value>,
    // Read only by the Google claims variant. Untyped, so a generic issuer's unusual values
    // never fail decoding that ignored them before.
    #[serde(default)]
    pub(super) aud: Option<serde_json::Value>,
    #[serde(default)]
    pub(super) azp: Option<serde_json::Value>,
    #[serde(default)]
    pub(super) email: Option<serde_json::Value>,
    #[serde(default)]
    pub(super) email_verified: Option<serde_json::Value>,
    #[serde(default)]
    pub(super) hd: Option<serde_json::Value>,
}

/// How a verified token's claims become an [`Authenticated`] credential.
#[derive(Clone, Debug)]
pub(super) enum ClaimsVariant {
    /// Agent Substrate actor claims: the legacy and generic behaviour.
    Actor,
    /// Google ID tokens, classified by the audience they matched.
    Google(GoogleClasses),
}

#[derive(Default)]
struct JwksCacheState {
    jwks: Option<JwkSet>,
    fetched_at: Option<Instant>,
    generation: u64,
    last_forced_refresh: Option<Instant>,
    last_forced_refresh_failed: bool,
    last_initial_fetch_failure: Option<Instant>,
}

struct InitialJwksLookup {
    keys: Vec<DecodingKey>,
    fetched_at: Instant,
    generation: u64,
    just_fetched: bool,
    stale_fallback_err: Option<String>,
}

enum DecodeFailure {
    KeyOrSignature(String),
    ClaimsOrFormat(String),
    /// The signature verified and the token has expired.
    Expired(String),
}

impl DecodeFailure {
    fn into_message(self) -> String {
        match self {
            Self::KeyOrSignature(msg) | Self::ClaimsOrFormat(msg) | Self::Expired(msg) => msg,
        }
    }
}

/// Async OIDC / Agent Substrate Actor JWT validator backed by cached JWKS discovery.
pub struct OidcValidator {
    issuer: String,
    /// Exact `iss` values accepted; the first is the canonical issuer the identity records.
    accepted_issuers: Vec<String>,
    /// Exact `aud` values accepted.
    audiences: Vec<String>,
    claims: ClaimsVariant,
    issuer_arc: Arc<str>,
    audience_arc: Arc<str>,
    normalized_issuer: String,
    audience: String,
    explicit_jwks_uri: Option<String>,
    enforce_actor_repo_suffix: bool,
    jwks_ttl: Duration,
    jwks_max_stale_age: Duration,
    refresh_cooldown: Duration,
    client: reqwest::Client,
    cache: tokio::sync::RwLock<JwksCacheState>,
    refresh_lock: tokio::sync::Mutex<()>,
}

impl std::fmt::Debug for OidcValidator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OidcValidator")
            .field("issuer", &self.issuer)
            .field("audience", &self.audience)
            .field("explicit_jwks_uri", &self.explicit_jwks_uri)
            .field("enforce_actor_repo_suffix", &self.enforce_actor_repo_suffix)
            .finish()
    }
}

impl OidcValidator {
    pub fn new(config: OidcAuthConfig) -> Result<Self, String> {
        Self::with_cache_timings(
            config,
            DEFAULT_JWKS_CACHE_TTL,
            DEFAULT_JWKS_REFRESH_COOLDOWN,
        )
    }

    pub fn with_cache_timings(
        config: OidcAuthConfig,
        jwks_ttl: Duration,
        refresh_cooldown: Duration,
    ) -> Result<Self, String> {
        // This validator has no admission rules: every token that passes signature, issuer,
        // audience and expiry is admitted. A public multi-tenant issuer would admit anyone who
        // holds an account there, so it is refused in every spelling.
        // The message names the normalised host only: the configured spelling may carry user
        // info (`https://user:secret@host`), which is refused below but must not be printed here.
        if let Some(host) = public_issuer_host(&config.issuer) {
            return Err(format!(
                "refusing public multi-tenant OIDC issuer on host {host:?}: anyone with an \
                 account there can obtain a token for a shared audience, and this validator \
                 admits every verified token; every issuer on this host is refused, tenant-scoped \
                 paths included; configure a deployment-private issuer"
            ));
        }
        let (issuer, _) = validate_endpoint_url(&config.issuer, "OIDC issuer", false)?;
        let normalized_issuer = normalize_issuer(&issuer)
            .ok_or_else(|| format!("OIDC issuer {issuer:?} has no host to route by"))?;
        let audience = config.audience.trim().to_string();
        if audience.is_empty() {
            return Err("OIDC audience must not be empty".to_string());
        }
        let explicit_jwks_uri = match config.jwks_uri {
            Some(uri) => {
                let (validated, _) = validate_endpoint_url(&uri, "OIDC jwks_uri", true)?;
                Some(validated)
            }
            None => None,
        };
        let client = build_http_client(config.ca_cert.as_deref())?;
        Ok(Self {
            issuer_arc: Arc::from(issuer.as_str()),
            audience_arc: Arc::from(audience.as_str()),
            accepted_issuers: vec![issuer.clone()],
            audiences: vec![audience.clone()],
            claims: ClaimsVariant::Actor,
            issuer,
            normalized_issuer,
            audience,
            explicit_jwks_uri,
            enforce_actor_repo_suffix: config.enforce_actor_repo_suffix,
            jwks_ttl,
            jwks_max_stale_age: DEFAULT_JWKS_MAX_STALE_AGE,
            refresh_cooldown,
            client,
            cache: tokio::sync::RwLock::new(JwksCacheState::default()),
            refresh_lock: tokio::sync::Mutex::new(()),
        })
    }

    /// The Google ID-token authenticator: both Google issuer spellings, Google's pinned JWKS
    /// endpoint with no discovery, RS256 only, and claims classified by audience.
    pub(super) fn google(classes: GoogleClasses) -> Result<Self, String> {
        Self::google_with_jwks_uri(classes, GOOGLE_JWKS_URI.to_string())
    }

    fn google_with_jwks_uri(classes: GoogleClasses, jwks_uri: String) -> Result<Self, String> {
        let audiences = classes.all_audiences();
        if audiences.is_empty() {
            return Err("Google authenticator needs at least one audience".to_string());
        }
        let joined_audiences = audiences.join(",");
        let issuer = GOOGLE_ISSUERS[0].to_string();
        let normalized_issuer =
            normalize_issuer(&issuer).ok_or("Google issuer has no host to route by")?;
        Ok(Self {
            issuer_arc: Arc::from(issuer.as_str()),
            // Every configured audience, for diagnostics; each identity records the one its
            // token matched.
            audience_arc: Arc::from(joined_audiences.as_str()),
            accepted_issuers: GOOGLE_ISSUERS.iter().map(|s| s.to_string()).collect(),
            audiences,
            claims: ClaimsVariant::Google(classes),
            issuer,
            normalized_issuer,
            audience: joined_audiences,
            explicit_jwks_uri: Some(jwks_uri),
            enforce_actor_repo_suffix: false,
            jwks_ttl: DEFAULT_JWKS_CACHE_TTL,
            jwks_max_stale_age: DEFAULT_JWKS_MAX_STALE_AGE,
            refresh_cooldown: DEFAULT_JWKS_REFRESH_COOLDOWN,
            client: build_http_client(None)?,
            cache: tokio::sync::RwLock::new(JwksCacheState::default()),
            refresh_lock: tokio::sync::Mutex::new(()),
        })
    }

    /// A Google authenticator whose JWKS comes from `jwks_uri`, for in-process tests that sign
    /// tokens with a test key. Not reachable from configuration: production pins Google's JWKS.
    #[cfg(test)]
    pub(super) fn google_for_test(classes: GoogleClasses, jwks_uri: String) -> Self {
        Self::google_with_jwks_uri(classes, jwks_uri).expect("test Google authenticator")
    }

    /// Shortens the JWKS cache lifetime and the refresh cooldown, so a test can pass them.
    #[cfg(test)]
    pub(super) fn with_jwks_timing_for_test(mut self, ttl: Duration, cooldown: Duration) -> Self {
        self.jwks_ttl = ttl;
        self.refresh_cooldown = cooldown;
        self
    }

    /// The JWKS cache lifetime and how long after the last successful fetch keys stay usable.
    #[cfg(test)]
    pub(super) fn jwks_bounds_for_test(&self) -> (Duration, Duration) {
        (self.jwks_ttl, self.jwks_max_stale_age)
    }

    /// Overrides the bounded stale-JWKS serving window used when a post-TTL refresh fails.
    pub fn with_jwks_max_stale_age(mut self, jwks_max_stale_age: Duration) -> Self {
        self.jwks_max_stale_age = jwks_max_stale_age;
        self
    }

    pub fn issuer(&self) -> &str {
        &self.issuer
    }

    /// The configured audience; for the Google variant, every configured audience joined by
    /// commas (each identity records the one its token matched).
    pub fn audience(&self) -> &str {
        &self.audience
    }

    pub fn enforce_actor_repo_suffix(&self) -> bool {
        self.enforce_actor_repo_suffix
    }

    async fn send_get_with_deadline(
        &self,
        url: &str,
        label: &'static str,
    ) -> Result<reqwest::Response, VerifyError> {
        let timeout = effective_http_timeout(HTTP_REQUEST_TIMEOUT)?;
        let req = self.client.get(url).timeout(timeout);
        let res = match tokio::time::timeout(timeout, req.send()).await {
            Ok(res) => res,
            Err(_) => {
                return if crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero()) {
                    Err(VerifyError::DeadlineExceeded(format!(
                        "gRPC deadline exceeded during {label} request"
                    )))
                } else {
                    Err(VerifyError::Backend(format!("{label} request timed out")))
                };
            }
        };
        res.map_err(|e| {
            if e.is_timeout()
                && crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero())
            {
                VerifyError::DeadlineExceeded(format!(
                    "gRPC deadline exceeded during {label} request"
                ))
            } else {
                VerifyError::Backend(format!("{label} request failed: {e}"))
            }
        })
    }

    async fn fetch_jwks_from_remote(&self) -> Result<JwkSet, VerifyError> {
        let jwks_uri = if let Some(explicit) = &self.explicit_jwks_uri {
            explicit.clone()
        } else {
            let discovery_url = format!(
                "{}/.well-known/openid-configuration",
                self.issuer.trim_end_matches('/')
            );
            let resp = self
                .send_get_with_deadline(&discovery_url, "OIDC discovery")
                .await?;
            if !resp.status().is_success() {
                return Err(VerifyError::Backend(format!(
                    "OIDC discovery returned HTTP {}",
                    resp.status().as_u16()
                )));
            }
            let doc: OidcDiscoveryDocument =
                read_bounded_json(resp, MAX_HTTP_BODY_BYTES, "OIDC discovery").await?;
            validate_discovery_document(&self.issuer, &doc).map_err(VerifyError::Backend)?
        };

        let resp = self.send_get_with_deadline(&jwks_uri, "JWKS").await?;
        if !resp.status().is_success() {
            return Err(VerifyError::Backend(format!(
                "JWKS endpoint returned HTTP {}",
                resp.status().as_u16()
            )));
        }
        read_bounded_json(resp, MAX_HTTP_BODY_BYTES, "JWKS").await
    }

    async fn lock_refresh_with_deadline(
        &self,
    ) -> Result<tokio::sync::MutexGuard<'_, ()>, VerifyError> {
        match crate::resilience::remaining_rpc_deadline() {
            Some(rem) if rem.is_zero() => Err(VerifyError::DeadlineExceeded(
                "gRPC deadline expired waiting for JWKS refresh lock".to_string(),
            )),
            Some(rem) => match tokio::time::timeout(rem, self.refresh_lock.lock()).await {
                Ok(guard) => Ok(guard),
                Err(_) => Err(VerifyError::DeadlineExceeded(
                    "gRPC deadline exceeded waiting for JWKS refresh lock".to_string(),
                )),
            },
            None => Ok(self.refresh_lock.lock().await),
        }
    }

    pub(super) fn find_candidate_keys(
        jwks: &JwkSet,
        kid: Option<&str>,
        alg: Algorithm,
    ) -> Vec<DecodingKey> {
        jwks.keys
            .iter()
            .filter(|jwk| {
                if !jwk_matches_algorithm(jwk, alg) {
                    return false;
                }
                match kid {
                    Some(expected_kid) => jwk.common.key_id.as_deref() == Some(expected_kid),
                    None => true,
                }
            })
            .filter_map(|jwk| DecodingKey::from_jwk(jwk).ok())
            .take(MAX_CANDIDATE_KEYS)
            .collect()
    }

    async fn get_candidate_keys_initial(
        &self,
        kid: Option<&str>,
        alg: Algorithm,
    ) -> Result<InitialJwksLookup, VerifyError> {
        let try_stale_during_cooldown =
            |guard: &JwksCacheState| -> Result<InitialJwksLookup, VerifyError> {
                let backoff_msg = "JWKS fetch backoff active after recent failure".to_string();
                if let (Some(jwks), Some(fetched_at)) = (&guard.jwks, guard.fetched_at)
                    && fetched_at.elapsed() < self.jwks_max_stale_age
                {
                    crate::metrics::JWKS_STALE_KEYS_SERVED.inc();
                    tracing::debug!(
                        issuer = %self.issuer,
                        age_secs = fetched_at.elapsed().as_secs(),
                        max_stale_secs = self.jwks_max_stale_age.as_secs(),
                        "serving stale cached JWKS during refresh failure backoff"
                    );
                    return Ok(InitialJwksLookup {
                        keys: Self::find_candidate_keys(jwks, kid, alg),
                        fetched_at,
                        generation: guard.generation,
                        just_fetched: true,
                        stale_fallback_err: Some(backoff_msg),
                    });
                }
                Err(VerifyError::Backend(backoff_msg))
            };
        {
            let guard = self.cache.read().await;
            if let (Some(jwks), Some(fetched_at)) = (&guard.jwks, guard.fetched_at)
                && fetched_at.elapsed() < self.jwks_ttl
            {
                return Ok(InitialJwksLookup {
                    keys: Self::find_candidate_keys(jwks, kid, alg),
                    fetched_at,
                    generation: guard.generation,
                    just_fetched: false,
                    stale_fallback_err: None,
                });
            }
            if let Some(failed_at) = guard.last_initial_fetch_failure
                && failed_at.elapsed() < self.refresh_cooldown
            {
                return try_stale_during_cooldown(&guard);
            }
        }

        let _refresh_guard = self.lock_refresh_with_deadline().await?;
        {
            let guard = self.cache.read().await;
            if let (Some(jwks), Some(fetched_at)) = (&guard.jwks, guard.fetched_at)
                && fetched_at.elapsed() < self.jwks_ttl
            {
                return Ok(InitialJwksLookup {
                    keys: Self::find_candidate_keys(jwks, kid, alg),
                    fetched_at,
                    generation: guard.generation,
                    just_fetched: true,
                    stale_fallback_err: None,
                });
            }
            if let Some(failed_at) = guard.last_initial_fetch_failure
                && failed_at.elapsed() < self.refresh_cooldown
            {
                return try_stale_during_cooldown(&guard);
            }
        }

        // Re-run OIDC discovery (unless explicit jwks_uri is pinned) on initial load and after
        // TTL expiry so IDP jwks_uri rotation recovers automatically. Record backend failures for
        // `refresh_cooldown` so an IDP outage fails fast instead of serially hammering the IDP
        // (without letting a single caller's tight local deadline poison the shared cooldown),
        // while serving stale cached keys for up to `jwks_max_stale_age` during transient outages.
        let jwks = match self.fetch_jwks_from_remote().await {
            Ok(jwks) => jwks,
            Err(err @ VerifyError::DeadlineExceeded(_)) => return Err(err),
            Err(err) => {
                let mut guard = self.cache.write().await;
                guard.last_initial_fetch_failure = Some(Instant::now());
                if let (Some(stale_jwks), Some(fetched_at)) = (&guard.jwks, guard.fetched_at)
                    && fetched_at.elapsed() < self.jwks_max_stale_age
                {
                    let err_msg = err.into_message();
                    crate::metrics::JWKS_STALE_KEYS_SERVED.inc();
                    tracing::warn!(
                        issuer = %self.issuer,
                        age_secs = fetched_at.elapsed().as_secs(),
                        max_stale_secs = self.jwks_max_stale_age.as_secs(),
                        "JWKS refresh failed ({err_msg}); serving stale cached JWKS within max stale window"
                    );
                    return Ok(InitialJwksLookup {
                        keys: Self::find_candidate_keys(stale_jwks, kid, alg),
                        fetched_at,
                        generation: guard.generation,
                        just_fetched: true,
                        stale_fallback_err: Some(err_msg),
                    });
                }
                return Err(err);
            }
        };
        let keys = Self::find_candidate_keys(&jwks, kid, alg);
        let fetched_at = Instant::now();
        let mut guard = self.cache.write().await;
        guard.jwks = Some(jwks);
        guard.fetched_at = Some(fetched_at);
        guard.last_initial_fetch_failure = None;
        guard.last_forced_refresh_failed = false;
        guard.generation = guard.generation.wrapping_add(1);
        let generation = guard.generation;
        Ok(InitialJwksLookup {
            keys,
            fetched_at,
            generation,
            just_fetched: true,
            stale_fallback_err: None,
        })
    }

    async fn refresh_jwks_on_miss(
        &self,
        kid: Option<&str>,
        alg: Algorithm,
        observed_fetched_at: Instant,
        observed_generation: u64,
    ) -> Result<Option<Vec<DecodingKey>>, VerifyError> {
        let _refresh_guard = self.lock_refresh_with_deadline().await?;
        {
            let guard = self.cache.read().await;
            // If another concurrent request refreshed the cache while we waited for
            // `refresh_lock`, reuse the newly cached JWKS (for both kid-bearing and kid-less
            // tokens) before consulting the forced-refresh cooldown.
            if let Some(jwks) = &guard.jwks
                && (guard.fetched_at != Some(observed_fetched_at)
                    || guard.generation != observed_generation)
            {
                return Ok(Some(Self::find_candidate_keys(jwks, kid, alg)));
            }
            if let Some(last_forced) = guard.last_forced_refresh
                && last_forced.elapsed() < self.refresh_cooldown
            {
                if guard.last_forced_refresh_failed {
                    return Err(VerifyError::Backend(
                        "JWKS forced-refresh backoff active after recent failure".to_string(),
                    ));
                }
                return Ok(None);
            }
        }

        let fetch_res = self.fetch_jwks_from_remote().await;
        if let Err(err @ VerifyError::DeadlineExceeded(_)) = fetch_res {
            return Err(err);
        }
        let completed_at = Instant::now();
        let mut guard = self.cache.write().await;
        // Record the forced-refresh timestamp after the network attempt finishes (including on
        // failure/timeout) so unknown-kid storms cannot repeatedly hammer an unreachable IDP.
        guard.last_forced_refresh = Some(completed_at);
        guard.last_forced_refresh_failed = fetch_res.is_err();
        let jwks = fetch_res?;
        let keys = Self::find_candidate_keys(&jwks, kid, alg);
        guard.jwks = Some(jwks);
        guard.fetched_at = Some(completed_at);
        guard.last_initial_fetch_failure = None;
        guard.generation = guard.generation.wrapping_add(1);
        Ok(Some(keys))
    }

    fn decode_with_keys(
        &self,
        token: &str,
        alg: Algorithm,
        keys: &[DecodingKey],
    ) -> Result<OidcClaims, DecodeFailure> {
        let mut validation = Validation::new(alg);
        validation.validate_exp = true;
        validation.validate_nbf = true;
        validation.leeway = JWT_CLOCK_LEEWAY_SECS;
        validation.validate_aud = true;
        validation.set_issuer(&self.accepted_issuers);
        validation.set_audience(&self.audiences);
        validation.set_required_spec_claims(&["exp", "iss", "aud", "sub"]);

        let mut last_err = None;
        for key in keys {
            match jsonwebtoken::decode::<OidcClaims>(token, key, &validation) {
                Ok(data) => return Ok(data.claims),
                Err(err) => match err.kind() {
                    jsonwebtoken::errors::ErrorKind::InvalidSignature
                    | jsonwebtoken::errors::ErrorKind::InvalidKeyFormat
                    | jsonwebtoken::errors::ErrorKind::InvalidEcdsaKey
                    | jsonwebtoken::errors::ErrorKind::InvalidRsaKey(_) => {
                        last_err = Some(err);
                    }
                    jsonwebtoken::errors::ErrorKind::ExpiredSignature => {
                        // `jsonwebtoken` checks claims only after the signature verifies.
                        return Err(DecodeFailure::Expired(format!(
                            "JWT verification failed: {err}"
                        )));
                    }
                    _ => {
                        // Cryptographic signature verified (or token format/claims failed);
                        // trying additional keys or refreshing JWKS cannot validate this token.
                        return Err(DecodeFailure::ClaimsOrFormat(format!(
                            "JWT verification failed: {err}"
                        )));
                    }
                },
            }
        }
        Err(DecodeFailure::KeyOrSignature(last_err.map_or_else(
            || "no matching JWK found".to_string(),
            |e| format!("JWT verification failed: {e}"),
        )))
    }

    /// Expired tokens are reported distinctly only by the Google variant, and only after the
    /// signature verified; the generic variant keeps its single invalid-credential result.
    /// `token`'s signature has verified when this runs, so its payload is authentic; "expired"
    /// is reported only for a token whose audience is configured, because the decoder checks
    /// `exp` before `aud`, and a token for another audience must not look merely stale.
    fn expired(&self, token: &str, message: String) -> VerifyError {
        match self.claims {
            ClaimsVariant::Actor => VerifyError::InvalidCredential(message),
            ClaimsVariant::Google(_)
                if !extract_verified_payload_audience(token)
                    .is_some_and(|aud| self.audiences.contains(&aud)) =>
            {
                VerifyError::InvalidCredential(message)
            }
            ClaimsVariant::Google(_) => VerifyError::Expired(message),
        }
    }

    fn decode_error(&self, token: &str, failure: DecodeFailure) -> VerifyError {
        match failure {
            DecodeFailure::Expired(message) => self.expired(token, message),
            other => VerifyError::InvalidCredential(other.into_message()),
        }
    }

    fn actor_authenticated(
        &self,
        claims: &OidcClaims,
        subject: String,
    ) -> Result<Authenticated, VerifyError> {
        let is_worker_for_actor = parse_worker_for_actor(claims.worker_for_actor.as_ref());
        let (kind, actor_uid, actor_name, atespace) = match &claims.actor {
            None | Some(serde_json::Value::Null) => (CallerKind::OidcUser, None, None, None),
            Some(serde_json::Value::Object(map)) => {
                let atespace = parse_optional_claim_string(map, "atespace")
                    .map_err(VerifyError::InvalidCredential)?;
                let actor_name = parse_optional_claim_string(map, "actorName")
                    .map_err(VerifyError::InvalidCredential)?;
                let actor_uid = parse_optional_claim_string(map, "actorUID")
                    .map_err(VerifyError::InvalidCredential)?;
                (CallerKind::OidcActor, actor_uid, actor_name, atespace)
            }
            Some(_) => {
                return Err(VerifyError::InvalidCredential(
                    "actor.ate.dev claim must be a JSON object when present".to_string(),
                ));
            }
        };

        Ok(Authenticated {
            kind,
            issuer: Some(Arc::clone(&self.issuer_arc)),
            subject,
            audience: Some(Arc::clone(&self.audience_arc)),
            email: None,
            hosted_domain: None,
            actor_uid,
            actor_name,
            atespace,
            is_worker_for_actor,
        })
    }

    pub(super) fn is_google(&self) -> bool {
        matches!(self.claims, ClaimsVariant::Google(_))
    }

    /// The issuer in [`normalize_issuer`] form, which the authenticator registry routes by.
    pub(super) fn normalized_issuer(&self) -> &str {
        &self.normalized_issuer
    }

    #[cfg(test)]
    pub(super) fn unverified_issuer_matches(&self, token: &str) -> bool {
        extract_unverified_issuer(token)
            .and_then(|iss| normalize_issuer(&iss))
            .is_some_and(|normalized| normalized == self.normalized_issuer)
    }

    pub(super) async fn verify_detailed(&self, token: &str) -> Result<VerifiedAuth, VerifyError> {
        if !looks_like_jwt(token) {
            return Err(VerifyError::InvalidCredential(
                "token is not a compact JWT".to_string(),
            ));
        }
        let header = jsonwebtoken::decode_header(token)
            .map_err(|e| VerifyError::InvalidCredential(format!("invalid JWT header: {e}")))?;
        if header.crit.is_some() {
            return Err(VerifyError::InvalidCredential(
                "unsupported JWT crit header".to_string(),
            ));
        }
        let alg = match header.alg {
            Algorithm::RS256 => Algorithm::RS256,
            Algorithm::ES256 if matches!(self.claims, ClaimsVariant::Actor) => Algorithm::ES256,
            other => {
                return Err(VerifyError::InvalidCredential(format!(
                    "unsupported JWT algorithm {other:?} (allowed: {})",
                    if self.is_google() {
                        "RS256"
                    } else {
                        "RS256 and ES256"
                    }
                )));
            }
        };

        // Pre-filter on exact unverified `iss` before fetching JWKS so tokens from other issuers
        // (such as Kubernetes ServiceAccount JWTs) and trailing-slash / host-case variants fail
        // closed immediately without triggering discovery/JWKS network I/O or burning cooldown.
        if !extract_unverified_issuer(token).is_some_and(|iss| self.accepted_issuers.contains(&iss))
        {
            return Err(VerifyError::InvalidCredential(
                "JWT issuer does not match configured OIDC issuer".to_string(),
            ));
        }

        let kid = header.kid.as_deref();
        let initial = self.get_candidate_keys_initial(kid, alg).await?;
        let claims = if !initial.keys.is_empty() {
            match self.decode_with_keys(token, alg, &initial.keys) {
                Ok(claims) => claims,
                Err(DecodeFailure::Expired(err)) => return Err(self.expired(token, err)),
                Err(DecodeFailure::ClaimsOrFormat(err)) => {
                    return Err(VerifyError::InvalidCredential(err));
                }
                Err(DecodeFailure::KeyOrSignature(err)) => {
                    // Only attempt a cooldown-gated forced refresh for kid-less tokens whose
                    // signature did not match a warm cached key set (key rotation without kid).
                    // Skip refreshing when this request already fetched fresh JWKS or served
                    // stale keys during an active refresh failure; on stale fallback, report a
                    // backend outage instead of misclassifying a rotated key as invalid.
                    if kid.is_none() {
                        if let Some(stale_err) = initial.stale_fallback_err {
                            return Err(VerifyError::Backend(stale_err));
                        }
                        if !initial.just_fetched {
                            if let Some(refreshed_keys) = self
                                .refresh_jwks_on_miss(
                                    kid,
                                    alg,
                                    initial.fetched_at,
                                    initial.generation,
                                )
                                .await?
                                && !refreshed_keys.is_empty()
                            {
                                self.decode_with_keys(token, alg, &refreshed_keys)
                                    .map_err(|e| self.decode_error(token, e))?
                            } else {
                                return Err(VerifyError::InvalidCredential(err));
                            }
                        } else {
                            return Err(VerifyError::InvalidCredential(err));
                        }
                    } else {
                        return Err(VerifyError::InvalidCredential(err));
                    }
                }
            }
        } else if initial.just_fetched {
            if let Some(stale_err) = initial.stale_fallback_err {
                return Err(VerifyError::Backend(stale_err));
            }
            return Err(VerifyError::InvalidCredential(
                "no matching JWK found".to_string(),
            ));
        } else {
            let Some(refreshed_keys) = self
                .refresh_jwks_on_miss(kid, alg, initial.fetched_at, initial.generation)
                .await?
            else {
                return Err(VerifyError::InvalidCredential(
                    "unknown JWT kid and JWKS refresh cooldown is active".to_string(),
                ));
            };
            if refreshed_keys.is_empty() {
                return Err(VerifyError::InvalidCredential(
                    "no matching JWK found after JWKS refresh".to_string(),
                ));
            }
            self.decode_with_keys(token, alg, &refreshed_keys)
                .map_err(|e| self.decode_error(token, e))?
        };

        let subject =
            validate_identity_text(&claims.sub, "sub").map_err(VerifyError::InvalidCredential)?;
        let authenticated = match &self.claims {
            ClaimsVariant::Actor => self.actor_authenticated(&claims, subject)?,
            ClaimsVariant::Google(classes) => {
                classify_google(&claims, classes, &self.issuer_arc, subject).inspect_err(|err| {
                    // A validly signed token that fits no class is an admission decision.
                    // The email is logged only when Google verified it, so the audit record never
                    // names an address nobody verified.
                    if let VerifyError::NotAdmissible(reason) = err {
                        let verified_email = claims
                            .email
                            .as_ref()
                            .and_then(serde_json::Value::as_str)
                            .filter(|_| {
                                super::google::email_verified(claims.email_verified.as_ref())
                            });
                        super::admission::log_not_admitted(
                            None,
                            Some(&self.issuer),
                            &claims.sub,
                            verified_email,
                            reason,
                        );
                    }
                })?
            }
        };
        // Bound the monotonic horizon to 24h so `Instant::checked_add` cannot overflow on distant
        // `exp` claims; `ServerAuthService` caps the emitted header TTL to
        // `MAX_CALLER_IDENTITY_TTL_SECS` after `inner.call(req)` completes.
        const MAX_MONOTONIC_AUTH_HORIZON: Duration = Duration::from_secs(86_400);
        let remaining = UNIX_EPOCH
            .checked_add(Duration::from_secs(claims.exp))
            .and_then(|exp_sys| exp_sys.duration_since(SystemTime::now()).ok())
            .unwrap_or(Duration::ZERO)
            .min(MAX_MONOTONIC_AUTH_HORIZON);
        let valid_until = if remaining.is_zero() {
            None
        } else {
            Instant::now().checked_add(remaining)
        };
        Ok(VerifiedAuth {
            authenticated,
            valid_until,
        })
    }

    /// Cryptographically verifies an OIDC JWT and parses actor claims. Returns what the token
    /// asserts, never a caller identity: only admission, on the request path, builds one.
    pub async fn verify(&self, token: &str) -> Result<VerifiedCredential, String> {
        self.verify_detailed(token)
            .await
            .map(|verified| VerifiedCredential::new(verified.authenticated))
            .map_err(VerifyError::into_message)
    }
}
