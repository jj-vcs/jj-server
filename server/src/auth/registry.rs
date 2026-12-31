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

//! Authenticator registry: routes each bearer credential to exactly one authenticator.
//!
//! # Authority and Crash-Safety Ordering
//! Routing is by shape, then issuer, and the first authenticator that claims a credential gives
//! the final verdict; nothing falls through. An exact static token goes to the static
//! authenticator. A compact JWT whose unverified `iss`, normalised by
//! [`super::issuer::normalize_issuer`], is in the issuer table goes to the authenticator that
//! registered it. While any JWT authenticator is configured, a JWT whose `iss` cannot be
//! normalised is refused, because it could be a spelling of a configured issuer. Any other
//! bearer goes to the one catch-all (Kubernetes `TokenReview`), if configured. The caller
//! chooses the route, but every route verifies fully: JWT authenticators still compare the
//! exact configured issuer.
//!
//! # Concurrency and Merge Invariants
//! Construction refuses two authenticators that claim the same normalised issuer. Every verdict
//! goes through one error mapping: an invalid credential is `UNAUTHENTICATED`, a backend outage
//! is `UNAVAILABLE` (never `UNAUTHENTICATED`, so daemons do not evict callers during an outage),
//! and an expired RPC deadline is `DEADLINE_EXCEEDED`. Outage warnings are rate-limited per
//! authenticator.

use std::time::{Duration, Instant};

use tonic::Status;
use tracing::debug;

use super::issuer::normalize_issuer;
use super::oidc::extract_unverified_issuer;
use super::{
    Admission, Authenticated, BACKEND_WARN_LOG_INTERVAL, BackendWarnRateLimiter,
    BearerAuthInterceptor, CallerKind, K8sTokenReviewValidator, OidcValidator, VerifiedAuth,
    VerifyError, log_backend_failure,
};

/// An authenticator that verifies compact JWTs from the issuers it registers.
#[derive(Debug)]
pub(in crate::auth) enum JwtAuthenticator {
    /// A generic OIDC issuer with Agent Substrate actor claims.
    Oidc(OidcValidator),
}

impl JwtAuthenticator {
    /// Normalised issuers this authenticator claims for routing.
    fn routed_issuers(&self) -> Vec<String> {
        match self {
            Self::Oidc(oidc) => vec![oidc.normalized_issuer().to_string()],
        }
    }

    fn label(&self) -> &'static str {
        match self {
            Self::Oidc(oidc) if oidc.is_google() => "Google ID-token verification",
            Self::Oidc(_) => "OIDC JWT verification",
        }
    }

    async fn verify(&self, token: &str) -> Result<VerifiedAuth, VerifyError> {
        match self {
            Self::Oidc(oidc) => oidc.verify_detailed(token).await,
        }
    }

    fn enforce_actor_repo_suffix(&self) -> bool {
        match self {
            Self::Oidc(oidc) => oidc.enforce_actor_repo_suffix(),
        }
    }
}

#[derive(Debug)]
struct RegisteredJwt {
    issuers: Vec<String>,
    authenticator: JwtAuthenticator,
    admission: Admission,
    warn_limiter: BackendWarnRateLimiter,
    /// Separate from `warn_limiter`, so startup retries never hide a request's failure.
    prefetch_warn_limiter: BackendWarnRateLimiter,
}

impl RegisteredJwt {
    /// Fetches the issuer's keys, retrying every `retry` until it has answered. Failures are
    /// logged at most once per warning interval.
    async fn fetch_first_keys(&self, retry: Duration) {
        let JwtAuthenticator::Oidc(oidc) = &self.authenticator;
        while !oidc.has_fetched_keys().await {
            let Err(err) = oidc.prefetch_keys().await else {
                break;
            };
            if self
                .prefetch_warn_limiter
                .record_at(Instant::now())
                .is_some()
            {
                tracing::warn!(
                    issuer = %oidc.issuer(),
                    "not ready: the issuer's signing keys could not be fetched yet: {err}"
                );
            }
            tokio::time::sleep(retry).await;
        }
    }
}

#[derive(Debug)]
struct RegisteredCatchAll {
    validator: K8sTokenReviewValidator,
    admission: Admission,
    warn_limiter: BackendWarnRateLimiter,
}

/// A verified credential and the admission rules of the authenticator that verified it.
#[derive(Debug)]
pub(in crate::auth) struct Verdict<'a> {
    pub(in crate::auth) verified: VerifiedAuth,
    pub(in crate::auth) admission: &'a Admission,
}

enum Route<'a> {
    Jwt(&'a RegisteredJwt),
    Unroutable,
}

/// Routes bearer credentials to exactly one authenticator (see the module docs).
#[derive(Debug)]
pub(in crate::auth) struct AuthenticatorRegistry {
    static_tokens: BearerAuthInterceptor,
    static_admission: Admission,
    jwt: Vec<RegisteredJwt>,
    catch_all: Option<RegisteredCatchAll>,
}

impl AuthenticatorRegistry {
    /// Builds a registry, refusing two authenticators that claim the same normalised issuer.
    pub(in crate::auth) fn new(
        static_tokens: (BearerAuthInterceptor, Admission),
        jwt: Vec<(JwtAuthenticator, Admission)>,
        catch_all: Option<(K8sTokenReviewValidator, Admission)>,
    ) -> Result<Self, String> {
        let (static_tokens, static_admission) = static_tokens;
        let mut registered: Vec<RegisteredJwt> = Vec::with_capacity(jwt.len());
        for (authenticator, admission) in jwt {
            let issuers = authenticator.routed_issuers();
            for issuer in &issuers {
                if registered
                    .iter()
                    .any(|other| other.issuers.contains(issuer))
                {
                    return Err(format!(
                        "two authenticators claim the issuer '{issuer}' (issuers are compared \
                         after normalisation); each issuer may be configured once"
                    ));
                }
            }
            registered.push(RegisteredJwt {
                issuers,
                authenticator,
                admission,
                warn_limiter: BackendWarnRateLimiter::new(BACKEND_WARN_LOG_INTERVAL),
                prefetch_warn_limiter: BackendWarnRateLimiter::new(BACKEND_WARN_LOG_INTERVAL),
            });
        }
        Ok(Self {
            static_tokens,
            static_admission,
            jwt: registered,
            catch_all: catch_all.map(|(validator, admission)| RegisteredCatchAll {
                validator,
                admission,
                warn_limiter: BackendWarnRateLimiter::new(BACKEND_WARN_LOG_INTERVAL),
            }),
        })
    }

    /// Returns `true` when any bearer authenticator is configured.
    pub(in crate::auth) fn is_enabled(&self) -> bool {
        self.static_tokens.is_enabled() || !self.jwt.is_empty() || self.catch_all.is_some()
    }

    /// The configured JWT issuers whose keys were never fetched, by configured issuer.
    pub(in crate::auth) async fn issuers_without_keys(&self) -> Vec<&str> {
        let mut missing = Vec::new();
        for entry in &self.jwt {
            let JwtAuthenticator::Oidc(oidc) = &entry.authenticator;
            if !oidc.has_fetched_keys().await {
                missing.push(oidc.issuer());
            }
        }
        missing
    }

    /// Keeps every issuer's keys fetched, all issuers at once: first retrying each every `retry`
    /// until it has answered, then on a timer. Ends only without issuers. Cancel-safe: a dropped
    /// call leaves only keys that were fetched whole.
    pub(in crate::auth) async fn keep_issuer_keys(&self, retry: Duration) {
        futures::future::join_all(self.jwt.iter().map(|entry| async move {
            entry.fetch_first_keys(retry).await;
            let JwtAuthenticator::Oidc(oidc) = &entry.authenticator;
            oidc.refresh_keys_on_timer(retry).await;
        }))
        .await;
    }

    /// The first part of [`Self::keep_issuer_keys`].
    #[cfg(test)]
    pub(in crate::auth) async fn fetch_issuer_keys(&self, retry: Duration) {
        futures::future::join_all(self.jwt.iter().map(|entry| entry.fetch_first_keys(retry))).await;
    }

    pub(in crate::auth) fn has_tokenreview(&self) -> bool {
        self.catch_all.is_some()
    }

    pub(in crate::auth) fn enforce_actor_repo_suffix(&self) -> bool {
        self.jwt
            .iter()
            .any(|entry| entry.authenticator.enforce_actor_repo_suffix())
    }

    /// Where a compact JWT goes: the authenticator that claims its normalised issuer, nowhere
    /// when its issuer cannot be normalised while an issuer table exists, or `None` (the
    /// catch-all) otherwise.
    fn route_jwt(&self, token: &str) -> Option<Route<'_>> {
        let raw = extract_unverified_issuer(token)?;
        let Some(issuer) = normalize_issuer(&raw) else {
            // With no JWT authenticator there is no issuer such a token could be a spelling of,
            // so it goes to the catch-all as it did before the registry: a Kubernetes cluster may
            // use any string, such as `urn:example:cluster-a`, as its ServiceAccount issuer.
            if self.jwt.is_empty() {
                return None;
            }
            return Some(Route::Unroutable);
        };
        self.jwt
            .iter()
            .find(|entry| entry.issuers.contains(&issuer))
            .map(Route::Jwt)
    }

    /// Authenticates `token`, returning the claiming authenticator's final verdict.
    pub(in crate::auth) async fn authenticate(&self, token: &str) -> Result<Verdict<'_>, Status> {
        if crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero()) {
            return Err(Status::deadline_exceeded("request deadline exceeded"));
        }
        if self.static_tokens.verify_token_str(token) {
            return Ok(Verdict {
                verified: VerifiedAuth {
                    authenticated: Authenticated::bare(
                        CallerKind::StaticToken,
                        "static-bearer-token",
                    ),
                    valid_until: None,
                },
                admission: &self.static_admission,
            });
        }
        let route = self.route_jwt(token);
        if let Some(Route::Unroutable) = route {
            // A JWT naming an issuer that cannot be normalised could be a spelling of a
            // configured issuer, so it fails closed instead of reaching the catch-all.
            debug!("rejected JWT whose issuer cannot be normalised");
            return Err(Status::unauthenticated("invalid bearer token"));
        }
        if let Some(Route::Jwt(entry)) = route {
            // A JWT claiming a registered issuer is authoritative for that authenticator and never
            // reaches the catch-all, which does not parse actor or worker-for-actor claims.
            let label = entry.authenticator.label();
            return map_verdict(
                entry.authenticator.verify(token).await,
                &entry.warn_limiter,
                label,
            )
            .map(|verified| Verdict {
                verified,
                admission: &entry.admission,
            });
        }
        if let Some(catch_all) = &self.catch_all {
            return map_verdict(
                catch_all.validator.verify_detailed(token).await,
                &catch_all.warn_limiter,
                "Kubernetes TokenReview",
            )
            .map(|verified| Verdict {
                verified,
                admission: &catch_all.admission,
            });
        }
        Err(Status::unauthenticated("invalid bearer token"))
    }

    #[cfg(test)]
    pub(in crate::auth) fn jwt_warn_limiter(&self, index: usize) -> &BackendWarnRateLimiter {
        &self.jwt[index].warn_limiter
    }

    #[cfg(test)]
    pub(in crate::auth) fn catch_all_warn_limiter(&self) -> Option<&BackendWarnRateLimiter> {
        self.catch_all.as_ref().map(|c| &c.warn_limiter)
    }
}

/// The one mapping from an authenticator's result to a gRPC status.
fn map_verdict(
    result: Result<VerifiedAuth, VerifyError>,
    warn_limiter: &BackendWarnRateLimiter,
    label: &str,
) -> Result<VerifiedAuth, Status> {
    match result {
        Ok(verified) => Ok(verified),
        Err(VerifyError::DeadlineExceeded(reason)) => {
            debug!("{label} exceeded RPC deadline: {reason}");
            Err(Status::deadline_exceeded("request deadline exceeded"))
        }
        Err(VerifyError::Backend(reason)) => {
            log_backend_failure(warn_limiter, label, &reason);
            Err(Status::unavailable(
                "authentication backend temporarily unavailable",
            ))
        }
        Err(VerifyError::InvalidCredential(reason)) => {
            debug!("{label} rejected credential: {reason}");
            Err(Status::unauthenticated("invalid bearer token"))
        }
        Err(VerifyError::Expired(reason)) => {
            debug!("{label} rejected expired credential: {reason}");
            Err(Status::unauthenticated("bearer token expired"))
        }
        Err(VerifyError::NotAdmissible(message)) => {
            debug!("{label}: validly signed token fits no identity class");
            Err(super::not_admitted_status(super::NotAdmitted { message }))
        }
    }
}
