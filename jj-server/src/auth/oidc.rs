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

use std::path::Path;
use std::time::{Duration, Instant};

use jsonwebtoken::jwk::{Jwk, JwkSet};
use jsonwebtoken::{decode, decode_header, Algorithm, DecodingKey, Validation};
use serde::Deserialize;
use tokio::sync::{Mutex as AsyncMutex, RwLock as AsyncRwLock};

use crate::error_util::{StoreError, StoreResult};
use crate::traits::CallerIdentity;

const DEFAULT_JWKS_CACHE_TTL: Duration = Duration::from_secs(300);
const HTTP_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Deserialize)]
struct OpenIdConfiguration {
    #[serde(default)]
    issuer: Option<String>,
    jwks_uri: String,
}

#[derive(Debug, Clone)]
struct CachedJwks {
    jwk_set: JwkSet,
    fetched_at: Instant,
    expires_at: Instant,
}

#[derive(Debug, Deserialize)]
struct ActorAteDevClaim {
    atespace: String,
    #[serde(rename = "actorName")]
    actor_name: String,
    #[serde(rename = "actorUID")]
    actor_uid: String,
    #[serde(rename = "projectId", default)]
    project_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ActorJwtClaims {
    iss: String,
    sub: String,
    aud: serde_json::Value,
    #[serde(default)]
    jti: Option<String>,
    #[serde(default)]
    project_id: Option<String>,
    #[serde(rename = "actor.ate.dev")]
    actor_ate_dev: Option<ActorAteDevClaim>,
    #[serde(rename = "worker-for-actor", default)]
    worker_for_actor: Option<serde_json::Value>,
}

pub struct OidcActorVerifier {
    issuer: String,
    discovery_url: String,
    audience: String,
    http_client: reqwest::Client,
    default_ttl: Duration,
    cache: AsyncRwLock<Option<CachedJwks>>,
    refresh_lock: AsyncMutex<()>,
}

impl OidcActorVerifier {
    pub fn new(issuer: &str, audience: &str, ca_cert_path: Option<&Path>) -> StoreResult<Self> {
        Self::with_default_ttl(issuer, audience, ca_cert_path, DEFAULT_JWKS_CACHE_TTL)
    }

    pub fn with_default_ttl(
        issuer: &str,
        audience: &str,
        ca_cert_path: Option<&Path>,
        default_ttl: Duration,
    ) -> StoreResult<Self> {
        ensure_rustls_crypto_provider();
        let trimmed_issuer = issuer.trim();
        if trimmed_issuer.is_empty() {
            return Err(StoreError::InvalidArgument(
                "actor_jwt_issuer must not be empty".into(),
            ));
        }
        let trimmed_audience = audience.trim();
        if trimmed_audience.is_empty() {
            return Err(StoreError::InvalidArgument(
                "actor_jwt_audience must not be empty".into(),
            ));
        }

        let mut client_builder = reqwest::Client::builder()
            .use_rustls_tls()
            .timeout(HTTP_TIMEOUT);
        if let Some(path) = ca_cert_path {
            client_builder = add_pem_root_ca(client_builder, path)?;
        }
        let http_client = client_builder
            .build()
            .map_err(|e| StoreError::Internal(format!("build OIDC reqwest client: {e}")))?;

        let discovery_url = format!(
            "{}/.well-known/openid-configuration",
            trimmed_issuer.trim_end_matches('/')
        );

        Ok(Self {
            issuer: trimmed_issuer.to_string(),
            discovery_url,
            audience: trimmed_audience.to_string(),
            http_client,
            default_ttl,
            cache: AsyncRwLock::new(None),
            refresh_lock: AsyncMutex::new(()),
        })
    }

    pub fn issuer(&self) -> &str {
        &self.issuer
    }

    pub async fn verify_actor_jwt(&self, token: &str) -> Result<CallerIdentity, tonic::Status> {
        let verify_started = Instant::now();
        let header = decode_header(token).map_err(|e| {
            tonic::Status::unauthenticated(format!("invalid Actor JWT header: {e}"))
        })?;

        match header.alg {
            Algorithm::RS256 | Algorithm::ES256 => {}
            other => {
                return Err(tonic::Status::unauthenticated(format!(
                    "unsupported Actor JWT signing algorithm {other:?}; expected RS256 or ES256"
                )));
            }
        }

        let jwk = self
            .resolve_jwk(header.kid.as_deref(), header.alg, verify_started)
            .await?;
        let decoding_key = DecodingKey::from_jwk(&jwk)
            .map_err(|e| tonic::Status::unauthenticated(format!("invalid JWK parameters: {e}")))?;

        let mut validation = Validation::new(header.alg);
        validation.leeway = 0;
        validation.validate_exp = true;
        validation.validate_nbf = true;
        validation.validate_aud = true;
        validation.set_issuer(&[&self.issuer]);
        validation.set_audience(&[&self.audience]);
        validation.set_required_spec_claims(&["exp", "iss", "aud", "sub"]);

        let token_data =
            decode::<ActorJwtClaims>(token, &decoding_key, &validation).map_err(|e| {
                tonic::Status::unauthenticated(format!("Actor JWT verification failed: {e}"))
            })?;
        let claims = token_data.claims;

        // Explicitly ignore `jti`: `atenet-egress` caches and reuses Actor JWTs across RPCs.
        let _ = &claims.jti;

        if claims.iss != self.issuer {
            return Err(tonic::Status::unauthenticated(format!(
                "Actor JWT issuer {:?} does not match expected {:?}",
                claims.iss, self.issuer
            )));
        }

        if !audience_contains(&claims.aud, &self.audience) {
            return Err(tonic::Status::unauthenticated(format!(
                "Actor JWT aud claim does not contain required audience {:?}",
                self.audience
            )));
        }

        let actor_claim = claims.actor_ate_dev.ok_or_else(|| {
            tonic::Status::unauthenticated("Actor JWT missing required actor.ate.dev claim")
        })?;

        if actor_claim.atespace.is_empty()
            || actor_claim.actor_name.is_empty()
            || actor_claim.actor_uid.is_empty()
        {
            return Err(tonic::Status::unauthenticated(
                "Actor JWT actor.ate.dev fields (atespace, actorName, actorUID) must be non-empty",
            ));
        }

        let expected_sub = format!("actor/{}/{}", actor_claim.atespace, actor_claim.actor_name);
        if claims.sub != expected_sub {
            return Err(tonic::Status::unauthenticated(format!(
                "Actor JWT sub {:?} does not match actor.ate.dev identity {expected_sub:?}",
                claims.sub
            )));
        }

        let is_worker_for_actor = parse_worker_for_actor(claims.worker_for_actor.as_ref());
        let bound_project = claims
            .project_id
            .or(actor_claim.project_id)
            .map(|p| p.trim().to_string())
            .filter(|p| !p.is_empty());

        Ok(CallerIdentity::Actor {
            sub: claims.sub,
            atespace: actor_claim.atespace,
            actor_name: actor_claim.actor_name,
            actor_uid: actor_claim.actor_uid,
            is_worker_for_actor,
            bound_project,
        })
    }

    async fn resolve_jwk(
        &self,
        kid: Option<&str>,
        alg: Algorithm,
        verify_started: Instant,
    ) -> Result<Jwk, tonic::Status> {
        {
            let guard = self.cache.read().await;
            if let Some(ref cached) = *guard {
                if Instant::now() < cached.expires_at {
                    if let Some(found) = select_jwk(&cached.jwk_set, kid, alg) {
                        return Ok(found.clone());
                    }
                }
            }
        }

        // Cache miss, TTL expired, or unknown `kid` — serialize discovery + JWKS refresh.
        let _refresh_guard = self.refresh_lock.lock().await;
        {
            let guard = self.cache.read().await;
            if let Some(ref cached) = *guard {
                if Instant::now() < cached.expires_at {
                    if let Some(found) = select_jwk(&cached.jwk_set, kid, alg) {
                        return Ok(found.clone());
                    }
                    if cached.fetched_at >= verify_started {
                        return Err(tonic::Status::unauthenticated(format!(
                            "unknown JWK kid {:?} in refreshed JWKS",
                            kid
                        )));
                    }
                }
            }
        }

        let refreshed = self.fetch_discovery_and_jwks().await?;
        let found = select_jwk(&refreshed.jwk_set, kid, alg).cloned();
        {
            let mut guard = self.cache.write().await;
            *guard = Some(refreshed);
        }

        found.ok_or_else(|| {
            tonic::Status::unauthenticated(format!(
                "signing key kid {:?} not found in OIDC JWKS",
                kid
            ))
        })
    }

    async fn fetch_discovery_and_jwks(&self) -> Result<CachedJwks, tonic::Status> {
        let disc_resp = self
            .http_client
            .get(&self.discovery_url)
            .send()
            .await
            .map_err(|e| {
                tonic::Status::unauthenticated(format!(
                    "OIDC discovery fetch {} failed: {e}",
                    self.discovery_url
                ))
            })?;
        if !disc_resp.status().is_success() {
            return Err(tonic::Status::unauthenticated(format!(
                "OIDC discovery {} returned HTTP {}",
                self.discovery_url,
                disc_resp.status()
            )));
        }
        let disc: OpenIdConfiguration = disc_resp.json().await.map_err(|e| {
            tonic::Status::unauthenticated(format!("invalid OIDC discovery JSON: {e}"))
        })?;
        if let Some(ref disc_issuer) = disc.issuer {
            if !disc_issuer.is_empty()
                && disc_issuer.trim_end_matches('/') != self.issuer.trim_end_matches('/')
            {
                return Err(tonic::Status::unauthenticated(format!(
                    "OIDC discovery issuer {:?} does not match configured issuer {:?}",
                    disc_issuer, self.issuer
                )));
            }
        }
        if disc.jwks_uri.trim().is_empty() {
            return Err(tonic::Status::unauthenticated(
                "OIDC discovery document missing jwks_uri",
            ));
        }

        let jwks_resp = self
            .http_client
            .get(&disc.jwks_uri)
            .send()
            .await
            .map_err(|e| {
                tonic::Status::unauthenticated(format!(
                    "OIDC JWKS fetch {} failed: {e}",
                    disc.jwks_uri
                ))
            })?;
        if !jwks_resp.status().is_success() {
            return Err(tonic::Status::unauthenticated(format!(
                "OIDC JWKS {} returned HTTP {}",
                disc.jwks_uri,
                jwks_resp.status()
            )));
        }

        let ttl = parse_cache_control_max_age(jwks_resp.headers()).unwrap_or(self.default_ttl);
        let jwk_set: JwkSet = jwks_resp
            .json()
            .await
            .map_err(|e| tonic::Status::unauthenticated(format!("invalid OIDC JWKS JSON: {e}")))?;

        let now = Instant::now();
        Ok(CachedJwks {
            jwk_set,
            fetched_at: now,
            expires_at: now + ttl,
        })
    }
}

fn select_jwk<'a>(jwk_set: &'a JwkSet, kid: Option<&str>, alg: Algorithm) -> Option<&'a Jwk> {
    if let Some(kid_val) = kid {
        return jwk_set.find(kid_val);
    }
    if jwk_set.keys.len() == 1 {
        return jwk_set.keys.first();
    }
    jwk_set.keys.iter().find(|k| {
        matches!(
            (&k.algorithm, alg),
            (
                jsonwebtoken::jwk::AlgorithmParameters::RSA(_),
                Algorithm::RS256
            ) | (
                jsonwebtoken::jwk::AlgorithmParameters::EllipticCurve(_),
                Algorithm::ES256
            )
        )
    })
}

fn parse_cache_control_max_age(headers: &http::HeaderMap) -> Option<Duration> {
    let raw = headers.get(http::header::CACHE_CONTROL)?.to_str().ok()?;
    for directive in raw.split(',') {
        let trimmed = directive.trim();
        if let Some(val) = trimmed
            .strip_prefix("max-age=")
            .or_else(|| trimmed.strip_prefix("MAX-AGE="))
        {
            if let Ok(secs) = val.trim_matches('"').parse::<u64>() {
                if secs > 0 {
                    return Some(Duration::from_secs(secs.min(3600)));
                }
            }
        }
    }
    None
}

fn audience_contains(aud: &serde_json::Value, expected: &str) -> bool {
    match aud {
        serde_json::Value::String(s) => s == expected,
        serde_json::Value::Array(items) => items.iter().any(|v| v.as_str() == Some(expected)),
        _ => false,
    }
}

pub(crate) fn parse_worker_for_actor(val: Option<&serde_json::Value>) -> bool {
    match val {
        None | Some(serde_json::Value::Null) | Some(serde_json::Value::Bool(false)) => false,
        Some(serde_json::Value::Bool(true)) => true,
        Some(serde_json::Value::String(s)) => !s.is_empty(),
        Some(serde_json::Value::Object(map)) => !map.is_empty(),
        Some(serde_json::Value::Array(arr)) => !arr.is_empty(),
        Some(serde_json::Value::Number(_)) => true,
    }
}

pub(crate) fn ensure_rustls_crypto_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

pub(crate) fn add_pem_root_ca(
    mut builder: reqwest::ClientBuilder,
    ca_path: &Path,
) -> StoreResult<reqwest::ClientBuilder> {
    let pem_bytes = std::fs::read(ca_path).map_err(|e| {
        StoreError::InvalidArgument(format!("read CA certificate {:?}: {e}", ca_path))
    })?;
    let primary_cert = reqwest::Certificate::from_pem(&pem_bytes).map_err(|e| {
        StoreError::InvalidArgument(format!("parse PEM CA certificate {:?}: {e}", ca_path))
    })?;
    builder = builder.add_root_certificate(primary_cert);
    if let Ok(bundle) = reqwest::Certificate::from_pem_bundle(&pem_bytes) {
        for cert in bundle.into_iter().skip(1) {
            builder = builder.add_root_certificate(cert);
        }
    }
    Ok(builder)
}
