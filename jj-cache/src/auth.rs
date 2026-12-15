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

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD};
use base64::Engine as _;
use jjserver_proto::jjserver::v1::workspaces_client::WorkspacesClient;
use jjserver_proto::jjserver::v1::ReadTreeRequest;
use lru::LruCache;
use parking_lot::Mutex;
use sha2::{Digest as _, Sha256};
use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::transport::Channel;

use crate::metrics::CacheMetrics;

pub const EMPTY_TREE_SHA1_HEX: &str = "4b825dc642cb6eb9a060e54bf8d69288fbee4904";
pub const EMPTY_TREE_SHA256_HEX: &str =
    "6ef19b41225c5369f1c104d45d8d85efa9b057b53b14b4b9b939dd74decc5321";

const AUTH_GRANT_CACHE_CAP: usize = 16_384;

/// Extracts the raw `Authorization` gRPC metadata value, preserving it verbatim for
/// upstream verification on `jj-server`.
pub fn extract_authorization_header(
    metadata: &MetadataMap,
) -> Result<Option<String>, tonic::Status> {
    match metadata.get("authorization") {
        None => Ok(None),
        Some(val) => {
            let s = val.to_str().map_err(|_| {
                tonic::Status::unauthenticated("Authorization header contains non-ASCII bytes")
            })?;
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Err(tonic::Status::unauthenticated(
                    "Authorization header must not be empty",
                ));
            }
            Ok(Some(trimmed.to_string()))
        }
    }
}

pub fn attach_authorization_header<T>(
    req: &mut tonic::Request<T>,
    auth_header: Option<&str>,
) -> Result<(), tonic::Status> {
    if let Some(raw) = auth_header {
        let val = MetadataValue::try_from(raw).map_err(|_| {
            tonic::Status::unauthenticated("invalid Authorization header characters")
        })?;
        req.metadata_mut().insert("authorization", val);
    }
    Ok(())
}

/// Parses an unverified JWT `exp` claim strictly as an upper-bound TTL cap so verified
/// grants are never cached past token expiration. Never used to grant access.
pub fn jwt_remaining_ttl(auth_header: &str) -> Option<Duration> {
    let token = auth_header
        .split_once(char::is_whitespace)
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        .map(|(_, rest)| rest.trim())
        .unwrap_or(auth_header.trim());

    let mut parts = token.split('.');
    let (Some(hdr), Some(payload_b64), Some(sig), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return None;
    };
    if hdr.is_empty() || payload_b64.is_empty() || sig.is_empty() {
        return None;
    }

    let payload =
        URL_SAFE_NO_PAD.decode(payload_b64).or_else(|_| URL_SAFE.decode(payload_b64)).ok()?;
    let json: serde_json::Value = serde_json::from_slice(&payload).ok()?;
    let exp = json.get("exp")?.as_i64()?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64;
    if exp <= now {
        Some(Duration::ZERO)
    } else {
        Some(Duration::from_secs((exp - now) as u64))
    }
}

fn hash_auth_header(auth_header: &str) -> [u8; 32] {
    let digest = Sha256::digest(auth_header.as_bytes());
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

/// Verifies caller read access to `project_id` against upstream `jj-server` before
/// serving any cached `ReadTree` or `ReadBlob` entry or joining a singleflight fetch.
///
/// Check path:
/// 1. Unauthenticated (`None`) requests are NEVER positively cached; they are always checked live
///    against `jj-server` so `AuthMode::Strict` rejects them immediately.
/// 2. Authenticated bearer tokens are hashed (`SHA-256`, raw token never stored) and checked per
///    `(token_hash, project_id)` against a short bounded LRU grant cache (`ttl`, capped downward by
///    JWT `exp`; `ttl == 0` forces a live check on every hit).
/// 3. Live verification issues `Workspaces.ReadTree(project_id, empty_tree_id)` to `jj-server` with
///    the caller's exact `Authorization` header. `jj-server` runs full OIDC/K8s authentication +
///    project existence/ACL checks with **zero `blob_reads_total`** and zero blob-store I/O.
pub struct AccessVerifier {
    ttl: Duration,
    grants: Mutex<LruCache<([u8; 32], String), Instant>>,
    metrics: Arc<CacheMetrics>,
}

impl AccessVerifier {
    pub fn new(ttl: Duration, metrics: Arc<CacheMetrics>) -> Self {
        Self {
            ttl,
            grants: Mutex::new(LruCache::new(
                NonZeroUsize::new(AUTH_GRANT_CACHE_CAP).expect("non-zero auth cache cap"),
            )),
            metrics,
        }
    }

    pub async fn verify_project_access(
        &self,
        upstream: &WorkspacesClient<Channel>,
        auth_header: Option<&str>,
        project_id: &str,
        oid_hex_len_hint: usize,
    ) -> Result<(), tonic::Status> {
        let token_hash_opt = auth_header.map(hash_auth_header);

        if let Some(token_hash) = token_hash_opt {
            if !self.ttl.is_zero() {
                let key = (token_hash, project_id.to_string());
                let mut guard = self.grants.lock();
                if let Some(&expires_at) = guard.get(&key) {
                    if Instant::now() < expires_at {
                        self.metrics
                            .auth_cache_hits
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        return Ok(());
                    }
                    guard.pop(&key);
                }
            }
        }

        self.metrics.auth_checks_upstream.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        let probe_tree_id =
            if oid_hex_len_hint == 64 { EMPTY_TREE_SHA256_HEX } else { EMPTY_TREE_SHA1_HEX };

        let mut req = tonic::Request::new(ReadTreeRequest {
            project_id: project_id.to_string(),
            tree_id: probe_tree_id.to_string(),
        });
        attach_authorization_header(&mut req, auth_header)?;

        let mut client = upstream.clone();
        if let Err(status) = client.read_tree(req).await {
            self.metrics.auth_denied.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Err(status);
        }

        if let (Some(raw_auth), Some(token_hash)) = (auth_header, token_hash_opt) {
            if !self.ttl.is_zero() {
                let effective_ttl = match jwt_remaining_ttl(raw_auth) {
                    Some(rem) => self.ttl.min(rem),
                    None => self.ttl,
                };
                if !effective_ttl.is_zero() {
                    let key = (token_hash, project_id.to_string());
                    self.grants.lock().put(key, Instant::now() + effective_ttl);
                }
            }
        }

        Ok(())
    }
}
