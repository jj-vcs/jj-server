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

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use chrono::Utc;
use futures::StreamExt as _;
use http::{HeaderValue, StatusCode};
use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
use rand::Rng as _;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use tokio::sync::Mutex;
use url::Url;

use crate::error_util::{StoreError, StoreResult};
use crate::store::blob_store::{
    slice_blob_range, validate_blob_key_path, validate_blob_prefix, BlobByteStream, BlobObjectMeta,
    BlobStore,
};
use crate::store::s3::{
    format_byte_range_header, is_retryable_reqwest_error, parse_content_range, s3_retry_base_delay,
    ByteRangeSpec, ContentRange,
};

/// Default Google Cloud Storage JSON/REST API base endpoint.
pub const DEFAULT_GCS_ENDPOINT: &str = "https://storage.googleapis.com";
/// Default Google OAuth2 token exchange endpoint for Service Account JWT assertions.
pub const DEFAULT_GCS_TOKEN_URI: &str = "https://oauth2.googleapis.com/token";
/// Default GCE / GKE Workload Identity metadata server token path.
pub const DEFAULT_METADATA_TOKEN_PATH: &str =
    "/computeMetadata/v1/instance/service-accounts/default/token";
/// Default GCE / GKE Workload Identity metadata host.
pub const DEFAULT_METADATA_HOST: &str = "metadata.google.internal";
/// OAuth2 scope requested for Service Account JWT token exchange.
pub const GCS_OAUTH_SCOPE: &str = "https://www.googleapis.com/auth/devstorage.read_write";
/// Default total attempts (initial request + 2 retries) for idempotent GCS requests.
pub const DEFAULT_GCS_MAX_ATTEMPTS: usize = 3;
/// Resumable upload chunk size (1 MiB = 4 * 256 KiB, obeying GCS's 256 KiB chunk granularity
/// while keeping streaming upload memory strictly O(1 MiB)).
pub const GCS_RESUMABLE_CHUNK_SIZE: usize = 1024 * 1024;

const TOKEN_REFRESH_MARGIN: Duration = Duration::from_secs(60);
const MAX_LIST_PAGES: usize = 1000;
const STATUS_RESUME_INCOMPLETE: u16 = 308;

/// Configuration for [`GcsBlobClient`].
#[derive(Clone, Debug)]
pub struct GcsConfig {
    pub bucket: String,
    pub prefix: Option<String>,
    pub endpoint: String,
    pub credentials_file: Option<String>,
    pub access_token: Option<String>,
}

impl Default for GcsConfig {
    fn default() -> Self {
        Self {
            bucket: String::new(),
            prefix: None,
            endpoint: DEFAULT_GCS_ENDPOINT.to_string(),
            credentials_file: None,
            access_token: None,
        }
    }
}

#[derive(Clone)]
struct CachedAccessToken {
    token: String,
    expires_at: Instant,
}

#[derive(Deserialize)]
struct ServiceAccountKeyFile {
    #[serde(rename = "type", default)]
    key_type: Option<String>,
    #[serde(default)]
    client_email: String,
    #[serde(default)]
    private_key: String,
    #[serde(default)]
    private_key_id: Option<String>,
    #[serde(default)]
    token_uri: Option<String>,
}

#[derive(Serialize)]
struct ServiceAccountJwtClaims<'a> {
    iss: &'a str,
    scope: &'a str,
    aud: &'a str,
    exp: i64,
    iat: i64,
}

#[derive(Deserialize)]
struct OAuthTokenResponse {
    access_token: String,
    #[serde(default)]
    expires_in: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GcsObjectMetadata {
    #[serde(default)]
    name: String,
    #[serde(default)]
    size: Option<String>,
    #[serde(default)]
    etag: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GcsListObjectsResponse {
    #[serde(default)]
    items: Vec<GcsObjectMetadata>,
    #[serde(default)]
    next_page_token: Option<String>,
}

enum GcsTokenSource {
    StaticToken(String),
    ServiceAccount {
        client_email: String,
        private_key_id: Option<String>,
        token_uri: String,
        encoding_key: EncodingKey,
        cache: Mutex<Option<CachedAccessToken>>,
    },
    MetadataServer {
        metadata_url: String,
        cache: Mutex<Option<CachedAccessToken>>,
    },
}

struct GcsTokenProvider {
    source: GcsTokenSource,
}

impl GcsTokenProvider {
    fn from_config(
        access_token: Option<&str>,
        credentials_file: Option<&str>,
    ) -> StoreResult<Self> {
        if let Some(tok) = access_token.map(str::trim).filter(|s| !s.is_empty()) {
            return Ok(Self {
                source: GcsTokenSource::StaticToken(tok.to_string()),
            });
        }

        if let Some(path) = credentials_file.map(str::trim).filter(|s| !s.is_empty()) {
            let raw = std::fs::read_to_string(path).map_err(|e| {
                StoreError::InvalidArgument(format!("read GCS credentials file {path:?}: {e}"))
            })?;
            return Self::from_service_account_json(&raw);
        }

        let metadata_host = std::env::var("GCE_METADATA_HOST")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| DEFAULT_METADATA_HOST.to_string());
        let metadata_url =
            if metadata_host.starts_with("http://") || metadata_host.starts_with("https://") {
                format!(
                    "{}{DEFAULT_METADATA_TOKEN_PATH}",
                    metadata_host.trim_end_matches('/')
                )
            } else {
                format!(
                    "http://{}{DEFAULT_METADATA_TOKEN_PATH}",
                    metadata_host.trim_end_matches('/')
                )
            };
        Ok(Self {
            source: GcsTokenSource::MetadataServer {
                metadata_url,
                cache: Mutex::new(None),
            },
        })
    }

    fn from_service_account_json(raw: &str) -> StoreResult<Self> {
        let key_file: ServiceAccountKeyFile = serde_json::from_str(raw).map_err(|e| {
            StoreError::InvalidArgument(format!("parse GCS service account JSON: {e}"))
        })?;
        if let Some(ref kt) = key_file.key_type {
            if !kt.is_empty() && kt != "service_account" {
                return Err(StoreError::InvalidArgument(format!(
                    "unsupported GCS credentials type {kt:?} (expected \"service_account\")"
                )));
            }
        }
        let client_email = key_file.client_email.trim().to_string();
        if client_email.is_empty() {
            return Err(StoreError::InvalidArgument(
                "GCS service account JSON missing client_email".into(),
            ));
        }
        let private_key = key_file.private_key.trim();
        if private_key.is_empty() {
            return Err(StoreError::InvalidArgument(
                "GCS service account JSON missing private_key".into(),
            ));
        }
        let encoding_key = EncodingKey::from_rsa_pem(private_key.as_bytes()).map_err(|e| {
            StoreError::InvalidArgument(format!(
                "invalid RSA private_key PEM in GCS service account JSON: {e}"
            ))
        })?;
        let token_uri = key_file
            .token_uri
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_GCS_TOKEN_URI)
            .to_string();
        let parsed_uri = Url::parse(&token_uri).map_err(|e| {
            StoreError::InvalidArgument(format!("invalid GCS token_uri {token_uri:?}: {e}"))
        })?;
        if !matches!(parsed_uri.scheme(), "http" | "https") {
            return Err(StoreError::InvalidArgument(format!(
                "unsupported GCS token_uri scheme {:?}",
                parsed_uri.scheme()
            )));
        }

        Ok(Self {
            source: GcsTokenSource::ServiceAccount {
                client_email,
                private_key_id: key_file
                    .private_key_id
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty()),
                token_uri,
                encoding_key,
                cache: Mutex::new(None),
            },
        })
    }

    async fn bearer_token(&self, http: &reqwest::Client) -> StoreResult<String> {
        match &self.source {
            GcsTokenSource::StaticToken(tok) => Ok(tok.clone()),
            GcsTokenSource::ServiceAccount {
                client_email,
                private_key_id,
                token_uri,
                encoding_key,
                cache,
            } => {
                let mut guard = cache.lock().await;
                let now = Instant::now();
                if let Some(ref cached) = *guard {
                    if now + TOKEN_REFRESH_MARGIN < cached.expires_at {
                        return Ok(cached.token.clone());
                    }
                }

                let mut header = Header::new(Algorithm::RS256);
                header.kid = private_key_id.clone();
                let issued_at = Utc::now().timestamp();
                let claims = ServiceAccountJwtClaims {
                    iss: client_email,
                    scope: GCS_OAUTH_SCOPE,
                    aud: token_uri,
                    iat: issued_at,
                    exp: issued_at + 3600,
                };
                let assertion = encode(&header, &claims, encoding_key).map_err(|e| {
                    StoreError::Internal(format!("sign GCS service account JWT: {e}"))
                })?;
                let form_body = format!(
                    "grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer&assertion={assertion}"
                );

                let resp = http
                    .post(token_uri.as_str())
                    .header(
                        http::header::CONTENT_TYPE,
                        "application/x-www-form-urlencoded",
                    )
                    .body(form_body)
                    .send()
                    .await
                    .map_err(|e| {
                        StoreError::Unauthenticated(format!(
                            "GCS OAuth2 token exchange transport error: {e}"
                        ))
                    })?;
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                if !status.is_success() {
                    return Err(StoreError::Unauthenticated(format!(
                        "GCS OAuth2 token exchange failed with HTTP {status}: {body}"
                    )));
                }
                let parsed: OAuthTokenResponse = serde_json::from_str(&body).map_err(|e| {
                    StoreError::Internal(format!("decode GCS OAuth2 token response: {e}"))
                })?;
                if parsed.access_token.trim().is_empty() {
                    return Err(StoreError::Unauthenticated(
                        "GCS OAuth2 token exchange returned empty access_token".into(),
                    ));
                }
                let ttl_secs = parsed.expires_in.unwrap_or(3600).max(60);
                let token = parsed.access_token;
                *guard = Some(CachedAccessToken {
                    token: token.clone(),
                    expires_at: Instant::now() + Duration::from_secs(ttl_secs),
                });
                Ok(token)
            }
            GcsTokenSource::MetadataServer {
                metadata_url,
                cache,
            } => {
                let mut guard = cache.lock().await;
                let now = Instant::now();
                if let Some(ref cached) = *guard {
                    if now + TOKEN_REFRESH_MARGIN < cached.expires_at {
                        return Ok(cached.token.clone());
                    }
                }

                let resp = http
                    .get(metadata_url.as_str())
                    .header("Metadata-Flavor", "Google")
                    .send()
                    .await
                    .map_err(|e| {
                        StoreError::Unauthenticated(format!(
                            "GCE metadata token fetch ({metadata_url}) failed: {e}"
                        ))
                    })?;
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                if !status.is_success() {
                    return Err(StoreError::Unauthenticated(format!(
                        "GCE metadata token fetch failed with HTTP {status}: {body}"
                    )));
                }
                let parsed: OAuthTokenResponse = serde_json::from_str(&body).map_err(|e| {
                    StoreError::Internal(format!("decode GCE metadata token response: {e}"))
                })?;
                if parsed.access_token.trim().is_empty() {
                    return Err(StoreError::Unauthenticated(
                        "GCE metadata server returned empty access_token".into(),
                    ));
                }
                let ttl_secs = parsed.expires_in.unwrap_or(1800).max(60);
                let token = parsed.access_token;
                *guard = Some(CachedAccessToken {
                    token: token.clone(),
                    expires_at: Instant::now() + Duration::from_secs(ttl_secs),
                });
                Ok(token)
            }
        }
    }

    async fn invalidate(&self) {
        match &self.source {
            GcsTokenSource::StaticToken(_) => {}
            GcsTokenSource::ServiceAccount { cache, .. }
            | GcsTokenSource::MetadataServer { cache, .. } => {
                let mut guard = cache.lock().await;
                *guard = None;
            }
        }
    }

    fn is_refreshable(&self) -> bool {
        !matches!(self.source, GcsTokenSource::StaticToken(_))
    }
}

/// Percent-encodes a single URI component per RFC 3986 (encoding `/` as `%2F` as required by the
/// GCS JSON/REST API `/storage/v1/b/{bucket}/o/{object}` object path segment and query parameters).
pub fn percent_encode_component(input: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(input.len() * 3 / 2);
    for &b in input.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
    }
    out
}

/// Returns `true` when a GCS HTTP status code is transiently retryable (408, 429, or 5xx).
pub fn is_retryable_gcs_status(status: StatusCode) -> bool {
    status == StatusCode::REQUEST_TIMEOUT
        || status == StatusCode::TOO_MANY_REQUESTS
        || status.is_server_error()
}

fn gcs_retry_delay(retry_index: usize) -> Duration {
    let max_ms = (s3_retry_base_delay(retry_index).as_millis() as u64).max(1);
    let min_ms = (max_ms / 2).max(1);
    let jitter_ms = {
        let mut rng = rand::thread_rng();
        rng.gen_range(min_ms..=max_ms)
    };
    Duration::from_millis(jitter_ms)
}

fn normalize_if_match_etag(raw: &str) -> StoreResult<Option<String>> {
    let trimmed = raw.trim().trim_matches('"');
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.contains('"')
        || trimmed.contains('\r')
        || trimmed.contains('\n')
        || trimmed.contains('\0')
    {
        return Err(StoreError::InvalidArgument(format!(
            "invalid ETag precondition {raw:?}"
        )));
    }
    // GCS JSON API returns unquoted base64 ETags (for example `COrHsJemtpgDEAE=`) and rejects
    // RFC 7232 double-quoted `If-Match` headers with HTTP 412 Precondition Failed.
    Ok(Some(trimmed.to_string()))
}

fn normalize_gcs_prefix(raw: Option<&str>) -> StoreResult<Option<String>> {
    let Some(val) = raw else {
        return Ok(None);
    };
    let trimmed = val.trim().trim_matches('/');
    if trimmed.is_empty() {
        return Ok(None);
    }
    validate_blob_key_path(trimmed).map_err(|_| {
        StoreError::InvalidArgument(format!("invalid gcs_prefix {val:?}: unsafe path sequence"))
    })?;
    Ok(Some(trimmed.to_string()))
}

fn validate_gcs_bucket(raw: &str) -> StoreResult<String> {
    let bucket = raw.trim();
    if bucket.is_empty()
        || bucket.contains('/')
        || bucket.contains('\\')
        || bucket.contains('\0')
        || bucket.contains("..")
        || bucket.bytes().any(|b| b.is_ascii_whitespace())
    {
        return Err(StoreError::InvalidArgument(format!(
            "invalid GCS bucket {raw:?}"
        )));
    }
    Ok(bucket.to_string())
}

fn validate_gcs_endpoint(raw: &str) -> StoreResult<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    let endpoint = if trimmed.is_empty() {
        DEFAULT_GCS_ENDPOINT
    } else {
        trimmed
    };
    let parsed = Url::parse(endpoint).map_err(|e| {
        StoreError::InvalidArgument(format!("invalid GCS endpoint {endpoint:?}: {e}"))
    })?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(StoreError::InvalidArgument(format!(
            "unsupported GCS endpoint scheme {:?} (expected http or https)",
            parsed.scheme()
        )));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(StoreError::InvalidArgument(
            "GCS endpoint must not embed credentials".into(),
        ));
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err(StoreError::InvalidArgument(
            "GCS endpoint must not contain query or fragment".into(),
        ));
    }
    if parsed.host_str().filter(|h| !h.is_empty()).is_none() {
        return Err(StoreError::InvalidArgument(format!(
            "missing host in GCS endpoint {endpoint:?}"
        )));
    }
    Ok(endpoint.to_string())
}

/// Google Cloud Storage JSON/REST API client implementing [`BlobStore`].
#[derive(Clone)]
pub struct GcsBlobClient {
    http: reqwest::Client,
    endpoint: String,
    bucket: String,
    prefix: Option<String>,
    token_provider: Arc<GcsTokenProvider>,
    max_attempts: usize,
}

impl GcsBlobClient {
    /// Constructs a [`GcsBlobClient`] from [`GcsConfig`], validating bucket/endpoint/prefix and
    /// initializing the OAuth2 credential chain (`GCS_ACCESS_TOKEN` -> Service Account JSON key
    /// -> GCE / GKE Workload Identity metadata server).
    pub fn new(config: GcsConfig) -> StoreResult<Self> {
        let bucket = validate_gcs_bucket(&config.bucket)?;
        let endpoint = validate_gcs_endpoint(&config.endpoint)?;
        let prefix = normalize_gcs_prefix(config.prefix.as_deref())?;
        let token_provider = Arc::new(GcsTokenProvider::from_config(
            config.access_token.as_deref(),
            config.credentials_file.as_deref(),
        )?);

        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(120))
            .pool_max_idle_per_host(64)
            .build()
            .map_err(|e| StoreError::Internal(format!("build GCS reqwest client: {e}")))?;

        Ok(Self {
            http,
            endpoint,
            bucket,
            prefix,
            token_provider,
            max_attempts: DEFAULT_GCS_MAX_ATTEMPTS,
        })
    }

    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn prefix(&self) -> Option<&str> {
        self.prefix.as_deref()
    }

    /// Overrides the total attempt budget (clamped to at least 1).
    pub fn with_max_attempts(mut self, max_attempts: usize) -> Self {
        self.max_attempts = max_attempts.max(1);
        self
    }

    fn full_object_name(&self, key: &str) -> StoreResult<String> {
        validate_blob_key_path(key)?;
        match self.prefix.as_deref() {
            Some(p) => Ok(format!("{p}/{key}")),
            None => Ok(key.to_string()),
        }
    }

    fn full_list_prefix(&self, prefix: &str) -> StoreResult<String> {
        validate_blob_prefix(prefix)?;
        match self.prefix.as_deref() {
            Some(p) => Ok(format!("{p}/{prefix}")),
            None => Ok(prefix.to_string()),
        }
    }

    fn strip_configured_prefix<'a>(&self, object_name: &'a str) -> Option<&'a str> {
        match self.prefix.as_deref() {
            Some(p) => {
                let rest = object_name.strip_prefix(p)?;
                rest.strip_prefix('/')
            }
            None => Some(object_name),
        }
    }

    fn media_upload_url(&self, object_name: &str) -> String {
        format!(
            "{}/upload/storage/v1/b/{}/o?uploadType=media&name={}",
            self.endpoint,
            percent_encode_component(&self.bucket),
            percent_encode_component(object_name),
        )
    }

    fn resumable_upload_init_url(&self, object_name: &str) -> String {
        format!(
            "{}/upload/storage/v1/b/{}/o?uploadType=resumable&name={}",
            self.endpoint,
            percent_encode_component(&self.bucket),
            percent_encode_component(object_name),
        )
    }

    fn object_media_url(&self, object_name: &str) -> String {
        format!(
            "{}/storage/v1/b/{}/o/{}?alt=media",
            self.endpoint,
            percent_encode_component(&self.bucket),
            percent_encode_component(object_name),
        )
    }

    fn object_metadata_url(&self, object_name: &str) -> String {
        format!(
            "{}/storage/v1/b/{}/o/{}?fields=name,size,etag",
            self.endpoint,
            percent_encode_component(&self.bucket),
            percent_encode_component(object_name),
        )
    }

    fn object_delete_url(&self, object_name: &str) -> String {
        format!(
            "{}/storage/v1/b/{}/o/{}",
            self.endpoint,
            percent_encode_component(&self.bucket),
            percent_encode_component(object_name),
        )
    }

    fn list_objects_url(
        &self,
        full_prefix: &str,
        page_token: Option<&str>,
        max_results: Option<usize>,
    ) -> String {
        let mut url = format!(
            "{}/storage/v1/b/{}/o?prefix={}&fields=nextPageToken,items(name,size,etag)",
            self.endpoint,
            percent_encode_component(&self.bucket),
            percent_encode_component(full_prefix),
        );
        if let Some(tok) = page_token {
            url.push_str("&pageToken=");
            url.push_str(&percent_encode_component(tok));
        }
        if let Some(max) = max_results {
            let clamped = max.clamp(1, 1000);
            url.push_str("&maxResults=");
            url.push_str(&clamped.to_string());
        }
        url
    }

    async fn bearer_header_value(&self) -> StoreResult<HeaderValue> {
        let token = self.token_provider.bearer_token(&self.http).await?;
        HeaderValue::from_str(&format!("Bearer {token}")).map_err(|e| {
            StoreError::Internal(format!("invalid GCS bearer Authorization header: {e}"))
        })
    }

    async fn initiate_resumable_upload(
        &self,
        object_name: &str,
        key: &str,
        content_len: u64,
    ) -> StoreResult<String> {
        let init_url = self.resumable_upload_init_url(object_name);
        let mut refreshed_auth = false;

        for attempt in 0..self.max_attempts {
            let auth = self.bearer_header_value().await?;
            let resp = match self
                .http
                .post(init_url.as_str())
                .header(http::header::AUTHORIZATION, auth)
                .header(
                    http::header::CONTENT_TYPE,
                    "application/json; charset=UTF-8",
                )
                .header("X-Upload-Content-Type", "application/octet-stream")
                .header("X-Upload-Content-Length", HeaderValue::from(content_len))
                .body("{}")
                .send()
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    if is_retryable_reqwest_error(&e) && attempt + 1 < self.max_attempts {
                        tokio::time::sleep(gcs_retry_delay(attempt)).await;
                        continue;
                    }
                    return Err(StoreError::Internal(format!(
                        "GCS resumable init {key} transport error: {e}"
                    )));
                }
            };

            let status = resp.status();
            if status.is_success() {
                let raw_loc = resp
                    .headers()
                    .get(http::header::LOCATION)
                    .ok_or_else(|| {
                        StoreError::Internal(format!(
                            "GCS resumable init {key} succeeded ({status}) without Location header"
                        ))
                    })?
                    .to_str()
                    .map_err(|e| {
                        StoreError::Internal(format!(
                            "GCS resumable init {key} invalid Location header: {e}"
                        ))
                    })?
                    .trim();
                if raw_loc.starts_with("http://") || raw_loc.starts_with("https://") {
                    return Ok(raw_loc.to_string());
                }
                let base = Url::parse(&self.endpoint).map_err(|e| {
                    StoreError::Internal(format!("parse GCS endpoint {}: {e}", self.endpoint))
                })?;
                let resolved = base.join(raw_loc).map_err(|e| {
                    StoreError::Internal(format!("resolve GCS resumable Location {raw_loc:?}: {e}"))
                })?;
                return Ok(resolved.to_string());
            }

            if status == StatusCode::UNAUTHORIZED
                && self.token_provider.is_refreshable()
                && !refreshed_auth
                && attempt + 1 < self.max_attempts
            {
                refreshed_auth = true;
                self.token_provider.invalidate().await;
                continue;
            }
            if is_retryable_gcs_status(status) && attempt + 1 < self.max_attempts {
                drop(resp);
                tokio::time::sleep(gcs_retry_delay(attempt)).await;
                continue;
            }
            let body = resp.text().await.unwrap_or_default();
            return Err(StoreError::Internal(format!(
                "GCS resumable init {key} failed with HTTP {status}: {body}"
            )));
        }

        Err(StoreError::Internal(format!(
            "GCS resumable init {key} exhausted retry attempts"
        )))
    }

    async fn upload_resumable_chunk(
        &self,
        session_uri: &str,
        key: &str,
        offset: u64,
        total_len: u64,
        chunk: Bytes,
        is_final: bool,
    ) -> StoreResult<()> {
        let chunk_len = chunk.len() as u64;
        let end = offset + chunk_len - 1;
        let content_range = format!("bytes {offset}-{end}/{total_len}");
        let mut refreshed_auth = false;

        for attempt in 0..self.max_attempts {
            let auth = self.bearer_header_value().await?;
            let resp = match self
                .http
                .put(session_uri)
                .header(http::header::AUTHORIZATION, auth)
                .header(http::header::CONTENT_TYPE, "application/octet-stream")
                .header(http::header::CONTENT_LENGTH, HeaderValue::from(chunk_len))
                .header(http::header::CONTENT_RANGE, content_range.as_str())
                .body(chunk.clone())
                .send()
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    if is_retryable_reqwest_error(&e) && attempt + 1 < self.max_attempts {
                        tokio::time::sleep(gcs_retry_delay(attempt)).await;
                        continue;
                    }
                    return Err(StoreError::Internal(format!(
                        "GCS resumable chunk PUT {key} ({content_range}) transport error: {e}"
                    )));
                }
            };

            let status = resp.status();
            if is_final {
                if status.is_success() {
                    return Ok(());
                }
            } else if status.as_u16() == STATUS_RESUME_INCOMPLETE || status.is_success() {
                return Ok(());
            }

            if status == StatusCode::UNAUTHORIZED
                && self.token_provider.is_refreshable()
                && !refreshed_auth
                && attempt + 1 < self.max_attempts
            {
                refreshed_auth = true;
                self.token_provider.invalidate().await;
                continue;
            }
            if is_retryable_gcs_status(status) && attempt + 1 < self.max_attempts {
                drop(resp);
                tokio::time::sleep(gcs_retry_delay(attempt)).await;
                continue;
            }
            let body = resp.text().await.unwrap_or_default();
            return Err(StoreError::Internal(format!(
                "GCS resumable chunk PUT {key} ({content_range}) failed with HTTP {status}: {body}"
            )));
        }

        Err(StoreError::Internal(format!(
            "GCS resumable chunk PUT {key} ({content_range}) exhausted retry attempts"
        )))
    }

    async fn abort_resumable_session(&self, session_uri: &str) {
        if let Ok(auth) = self.bearer_header_value().await {
            let _ = self
                .http
                .delete(session_uri)
                .header(http::header::AUTHORIZATION, auth)
                .send()
                .await;
        }
    }

    /// Uploads a blob via GCS simple media upload
    /// (`/upload/storage/v1/b/{bucket}/o?uploadType=media`), verifying `sha256` before
    /// transmission.
    pub async fn put_object(
        &self,
        key: &str,
        content: Bytes,
        sha256: &[u8; 32],
    ) -> StoreResult<()> {
        let object_name = self.full_object_name(key)?;
        let actual = Sha256::digest(&content);
        if actual.as_slice() != sha256 {
            return Err(StoreError::InvalidArgument(format!(
                "GCS PUT {key} SHA-256 mismatch: computed {} != expected {}",
                hex::encode(actual),
                hex::encode(sha256),
            )));
        }

        let url = self.media_upload_url(&object_name);
        let content_len = content.len() as u64;
        let mut refreshed_auth = false;

        for attempt in 0..self.max_attempts {
            let auth = self.bearer_header_value().await?;
            let resp = match self
                .http
                .post(url.as_str())
                .header(http::header::AUTHORIZATION, auth)
                .header(http::header::CONTENT_TYPE, "application/octet-stream")
                .header(http::header::CONTENT_LENGTH, HeaderValue::from(content_len))
                .body(content.clone())
                .send()
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    if is_retryable_reqwest_error(&e) && attempt + 1 < self.max_attempts {
                        tokio::time::sleep(gcs_retry_delay(attempt)).await;
                        continue;
                    }
                    return Err(StoreError::Internal(format!(
                        "GCS PUT {key} transport error: {e}"
                    )));
                }
            };

            let status = resp.status();
            if status.is_success() {
                return Ok(());
            }
            if status == StatusCode::UNAUTHORIZED
                && self.token_provider.is_refreshable()
                && !refreshed_auth
                && attempt + 1 < self.max_attempts
            {
                refreshed_auth = true;
                self.token_provider.invalidate().await;
                continue;
            }
            if is_retryable_gcs_status(status) && attempt + 1 < self.max_attempts {
                drop(resp);
                tokio::time::sleep(gcs_retry_delay(attempt)).await;
                continue;
            }
            let body = resp.text().await.unwrap_or_default();
            return Err(StoreError::Internal(format!(
                "GCS PUT {key} failed with HTTP {status}: {body}"
            )));
        }

        Err(StoreError::Internal(format!(
            "GCS PUT {key} exhausted retry attempts"
        )))
    }

    /// Streams an object of declared `content_len` and `sha256` into GCS using O(1 MiB) bounded
    /// memory via the GCS resumable upload protocol.
    ///
    /// Intermediate chunks are aligned to 1 MiB (4 × 256 KiB), and the final chunk is withheld
    /// until stream EOF and SHA-256 verification succeed so truncated or corrupted streams never
    /// finalize an object.
    pub async fn put_object_stream(
        &self,
        key: &str,
        content_len: u64,
        sha256: &[u8; 32],
        mut stream: BlobByteStream,
    ) -> StoreResult<()> {
        let object_name = self.full_object_name(key)?;
        if content_len == 0 {
            while let Some(chunk) = stream.next().await {
                let chunk = chunk?;
                if !chunk.is_empty() {
                    return Err(StoreError::InvalidArgument(format!(
                        "stream for {key:?} exceeded declared size 0"
                    )));
                }
            }
            return self.put_object(key, Bytes::new(), sha256).await;
        }

        let session_uri = self
            .initiate_resumable_upload(&object_name, key, content_len)
            .await?;
        let mut buf: Vec<u8> = Vec::with_capacity(GCS_RESUMABLE_CHUNK_SIZE);
        let mut hasher = Sha256::new();
        let mut sent_offset: u64 = 0;
        let mut received_total: u64 = 0;

        while let Some(chunk_res) = stream.next().await {
            let chunk = match chunk_res {
                Ok(c) => c,
                Err(err) => {
                    self.abort_resumable_session(&session_uri).await;
                    return Err(err);
                }
            };
            if chunk.is_empty() {
                continue;
            }
            let next_total = received_total.saturating_add(chunk.len() as u64);
            if next_total > content_len {
                self.abort_resumable_session(&session_uri).await;
                return Err(StoreError::InvalidArgument(format!(
                    "stream for {key:?} exceeded declared size {content_len}"
                )));
            }
            hasher.update(&chunk);
            received_total = next_total;

            let mut remaining = chunk.as_ref();
            while !remaining.is_empty() {
                let room = GCS_RESUMABLE_CHUNK_SIZE.saturating_sub(buf.len());
                let take = remaining.len().min(room.max(1));
                buf.extend_from_slice(&remaining[..take]);
                remaining = &remaining[take..];

                while buf.len() >= GCS_RESUMABLE_CHUNK_SIZE
                    && sent_offset.saturating_add(GCS_RESUMABLE_CHUNK_SIZE as u64) < content_len
                {
                    let to_send: Vec<u8> = buf.drain(..GCS_RESUMABLE_CHUNK_SIZE).collect();
                    if let Err(err) = self
                        .upload_resumable_chunk(
                            &session_uri,
                            key,
                            sent_offset,
                            content_len,
                            Bytes::from(to_send),
                            false,
                        )
                        .await
                    {
                        self.abort_resumable_session(&session_uri).await;
                        return Err(err);
                    }
                    sent_offset = sent_offset.saturating_add(GCS_RESUMABLE_CHUNK_SIZE as u64);
                }
            }
        }

        if received_total != content_len {
            self.abort_resumable_session(&session_uri).await;
            return Err(StoreError::InvalidArgument(format!(
                "stream for {key:?} ended at {received_total} != declared size {content_len}"
            )));
        }

        let actual = hasher.finalize();
        if actual.as_slice() != sha256 {
            self.abort_resumable_session(&session_uri).await;
            return Err(StoreError::InvalidArgument(format!(
                "GCS streaming PUT {key} SHA-256 mismatch: computed {} != expected {}",
                hex::encode(actual),
                hex::encode(sha256),
            )));
        }

        if buf.is_empty() || sent_offset.saturating_add(buf.len() as u64) != content_len {
            self.abort_resumable_session(&session_uri).await;
            return Err(StoreError::Internal(format!(
                "GCS streaming PUT {key} internal offset mismatch (sent={sent_offset}, buffered={}, total={content_len})",
                buf.len(),
            )));
        }

        if let Err(err) = self
            .upload_resumable_chunk(
                &session_uri,
                key,
                sent_offset,
                content_len,
                Bytes::from(buf),
                true,
            )
            .await
        {
            self.abort_resumable_session(&session_uri).await;
            return Err(err);
        }

        Ok(())
    }

    /// Downloads an object from GCS (`/storage/v1/b/{bucket}/o/{object}?alt=media`).
    pub async fn get_object(&self, key: &str) -> StoreResult<Option<Bytes>> {
        self.get_object_if_match(key, None).await
    }

    /// Downloads an object from GCS with optional HTTP `If-Match` ETag precondition.
    pub async fn get_object_if_match(
        &self,
        key: &str,
        expected_etag: Option<&str>,
    ) -> StoreResult<Option<Bytes>> {
        let object_name = self.full_object_name(key)?;
        let if_match_etag = match expected_etag {
            Some(raw) => normalize_if_match_etag(raw)?,
            None => None,
        };
        let url = self.object_media_url(&object_name);
        let mut refreshed_auth = false;

        for attempt in 0..self.max_attempts {
            let auth = self.bearer_header_value().await?;
            let mut req = self
                .http
                .get(url.as_str())
                .header(http::header::AUTHORIZATION, auth);
            if let Some(ref tag) = if_match_etag {
                req = req.header(http::header::IF_MATCH, tag.as_str());
            }
            let resp = match req.send().await {
                Ok(r) => r,
                Err(e) => {
                    if is_retryable_reqwest_error(&e) && attempt + 1 < self.max_attempts {
                        tokio::time::sleep(gcs_retry_delay(attempt)).await;
                        continue;
                    }
                    return Err(StoreError::Internal(format!(
                        "GCS GET {key} transport error: {e}"
                    )));
                }
            };

            match resp.status() {
                StatusCode::OK => match resp.bytes().await {
                    Ok(bytes) => return Ok(Some(bytes)),
                    Err(e) => {
                        if is_retryable_reqwest_error(&e) && attempt + 1 < self.max_attempts {
                            tokio::time::sleep(gcs_retry_delay(attempt)).await;
                            continue;
                        }
                        return Err(StoreError::Internal(format!(
                            "GCS GET {key} body error: {e}"
                        )));
                    }
                },
                StatusCode::NOT_FOUND => return Ok(None),
                StatusCode::PRECONDITION_FAILED => {
                    return Err(StoreError::InvalidArgument(format!(
                        "GCS GET {key} object modified concurrently (HTTP 412)"
                    )));
                }
                StatusCode::UNAUTHORIZED
                    if self.token_provider.is_refreshable()
                        && !refreshed_auth
                        && attempt + 1 < self.max_attempts =>
                {
                    refreshed_auth = true;
                    self.token_provider.invalidate().await;
                }
                other if is_retryable_gcs_status(other) && attempt + 1 < self.max_attempts => {
                    drop(resp);
                    tokio::time::sleep(gcs_retry_delay(attempt)).await;
                }
                other => {
                    let body = resp.text().await.unwrap_or_default();
                    return Err(StoreError::Internal(format!(
                        "GCS GET {key} failed with HTTP {other}: {body}"
                    )));
                }
            }
        }

        Err(StoreError::Internal(format!(
            "GCS GET {key} exhausted retry attempts"
        )))
    }

    /// Reads up to `length` bytes starting at `offset` (or through EOF when `length == 0`) via HTTP
    /// `Range` against the GCS media download endpoint.
    pub async fn get_object_range(
        &self,
        key: &str,
        offset: u64,
        length: u64,
    ) -> StoreResult<Option<(Bytes, u64)>> {
        let object_name = self.full_object_name(key)?;
        let range_header = match format_byte_range_header(offset, length) {
            ByteRangeSpec::PastMaxSignedOffset => {
                return Ok(self
                    .head_object_size(key)
                    .await?
                    .map(|total| (Bytes::new(), total)));
            }
            ByteRangeSpec::FullObject => {
                return Ok(self.get_object(key).await?.map(|b| {
                    let total = b.len() as u64;
                    (b, total)
                }));
            }
            ByteRangeSpec::Header(h) => h,
        };

        let url = self.object_media_url(&object_name);
        let mut refreshed_auth = false;

        for attempt in 0..self.max_attempts {
            let auth = self.bearer_header_value().await?;
            let resp = match self
                .http
                .get(url.as_str())
                .header(http::header::AUTHORIZATION, auth)
                .header(http::header::RANGE, range_header.as_str())
                .send()
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    if is_retryable_reqwest_error(&e) && attempt + 1 < self.max_attempts {
                        tokio::time::sleep(gcs_retry_delay(attempt)).await;
                        continue;
                    }
                    return Err(StoreError::Internal(format!(
                        "GCS range GET {key} transport error: {e}"
                    )));
                }
            };

            match resp.status() {
                StatusCode::PARTIAL_CONTENT => {
                    let raw_cr = resp
                        .headers()
                        .get(http::header::CONTENT_RANGE)
                        .ok_or_else(|| {
                            StoreError::Internal(format!(
                                "GCS range GET {key} returned 206 without Content-Range"
                            ))
                        })?
                        .to_str()
                        .map_err(|e| {
                            StoreError::Internal(format!(
                                "GCS range GET {key} non-ASCII Content-Range: {e}"
                            ))
                        })?;
                    let (start, end, total_opt) = match parse_content_range(raw_cr)? {
                        ContentRange::Bytes { start, end, total } => (start, end, total),
                        ContentRange::Unsatisfied { .. } => {
                            return Err(StoreError::Internal(format!(
                                "GCS range GET {key} returned unsatisfied Content-Range {raw_cr:?} on 206"
                            )));
                        }
                    };
                    if start != offset {
                        return Err(StoreError::Internal(format!(
                            "GCS range GET {key} returned start offset {start} != requested {offset}"
                        )));
                    }
                    let expected_len = (end - start).checked_add(1).ok_or_else(|| {
                        StoreError::Internal(format!(
                            "GCS range GET {key} Content-Range length overflow: {raw_cr:?}"
                        ))
                    })?;
                    if length > 0 && expected_len > length {
                        return Err(StoreError::Internal(format!(
                            "GCS range GET {key} returned {expected_len} bytes > requested {length}"
                        )));
                    }
                    let bytes = match resp.bytes().await {
                        Ok(b) => b,
                        Err(e) => {
                            if is_retryable_reqwest_error(&e) && attempt + 1 < self.max_attempts {
                                tokio::time::sleep(gcs_retry_delay(attempt)).await;
                                continue;
                            }
                            return Err(StoreError::Internal(format!(
                                "GCS range GET {key} body error: {e}"
                            )));
                        }
                    };
                    if bytes.len() as u64 != expected_len {
                        return Err(StoreError::Internal(format!(
                            "GCS range GET {key} body length {} != Content-Range length {expected_len}",
                            bytes.len()
                        )));
                    }
                    let total_size = match total_opt {
                        Some(t) => t,
                        None => match self.head_object_size(key).await? {
                            Some(t) => t,
                            None => return Ok(None),
                        },
                    };
                    return Ok(Some((bytes, total_size)));
                }
                StatusCode::OK => {
                    let bytes = match resp.bytes().await {
                        Ok(b) => b,
                        Err(e) => {
                            if is_retryable_reqwest_error(&e) && attempt + 1 < self.max_attempts {
                                tokio::time::sleep(gcs_retry_delay(attempt)).await;
                                continue;
                            }
                            return Err(StoreError::Internal(format!(
                                "GCS range GET {key} 200 body error: {e}"
                            )));
                        }
                    };
                    return Ok(Some(slice_blob_range(bytes, offset, length)));
                }
                StatusCode::RANGE_NOT_SATISFIABLE => {
                    let parsed_total = resp
                        .headers()
                        .get(http::header::CONTENT_RANGE)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| parse_content_range(s).ok())
                        .and_then(|cr| match cr {
                            ContentRange::Unsatisfied { total }
                            | ContentRange::Bytes { total, .. } => total,
                        });
                    drop(resp);
                    let total_size = match parsed_total {
                        Some(t) => t,
                        None => match self.head_object_size(key).await? {
                            Some(t) => t,
                            None => return Ok(None),
                        },
                    };
                    if total_size == 0 || offset >= total_size {
                        return Ok(Some((Bytes::new(), total_size)));
                    }
                    return Err(StoreError::Internal(format!(
                        "GCS range GET {key} returned 416 for offset {offset} < total_size {total_size}"
                    )));
                }
                StatusCode::NOT_FOUND => return Ok(None),
                StatusCode::UNAUTHORIZED
                    if self.token_provider.is_refreshable()
                        && !refreshed_auth
                        && attempt + 1 < self.max_attempts =>
                {
                    refreshed_auth = true;
                    self.token_provider.invalidate().await;
                }
                other if is_retryable_gcs_status(other) && attempt + 1 < self.max_attempts => {
                    drop(resp);
                    tokio::time::sleep(gcs_retry_delay(attempt)).await;
                }
                other => {
                    let body = resp.text().await.unwrap_or_default();
                    return Err(StoreError::Internal(format!(
                        "GCS range GET {key} failed with HTTP {other}: {body}"
                    )));
                }
            }
        }

        Err(StoreError::Internal(format!(
            "GCS range GET {key} exhausted retry attempts"
        )))
    }

    /// Probes existence and total byte length of a GCS object via metadata GET
    /// (`fields=name,size,etag`).
    pub async fn head_object_size(&self, key: &str) -> StoreResult<Option<u64>> {
        let object_name = self.full_object_name(key)?;
        let url = self.object_metadata_url(&object_name);
        let mut refreshed_auth = false;

        for attempt in 0..self.max_attempts {
            let auth = self.bearer_header_value().await?;
            let resp = match self
                .http
                .get(url.as_str())
                .header(http::header::AUTHORIZATION, auth)
                .send()
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    if is_retryable_reqwest_error(&e) && attempt + 1 < self.max_attempts {
                        tokio::time::sleep(gcs_retry_delay(attempt)).await;
                        continue;
                    }
                    return Err(StoreError::Internal(format!(
                        "GCS metadata GET {key} transport error: {e}"
                    )));
                }
            };

            match resp.status() {
                StatusCode::OK => {
                    let body = match resp.text().await {
                        Ok(t) => t,
                        Err(e) => {
                            if is_retryable_reqwest_error(&e) && attempt + 1 < self.max_attempts {
                                tokio::time::sleep(gcs_retry_delay(attempt)).await;
                                continue;
                            }
                            return Err(StoreError::Internal(format!(
                                "GCS metadata GET {key} body error: {e}"
                            )));
                        }
                    };
                    let meta: GcsObjectMetadata = serde_json::from_str(&body).map_err(|e| {
                        StoreError::Internal(format!(
                            "GCS metadata GET {key} decode JSON failed: {e}"
                        ))
                    })?;
                    let size_str = meta.size.as_deref().unwrap_or("0").trim();
                    let size = size_str.parse::<u64>().map_err(|e| {
                        StoreError::Internal(format!(
                            "GCS metadata GET {key} invalid size {size_str:?}: {e}"
                        ))
                    })?;
                    return Ok(Some(size));
                }
                StatusCode::NOT_FOUND => return Ok(None),
                StatusCode::UNAUTHORIZED
                    if self.token_provider.is_refreshable()
                        && !refreshed_auth
                        && attempt + 1 < self.max_attempts =>
                {
                    refreshed_auth = true;
                    self.token_provider.invalidate().await;
                }
                other if is_retryable_gcs_status(other) && attempt + 1 < self.max_attempts => {
                    drop(resp);
                    tokio::time::sleep(gcs_retry_delay(attempt)).await;
                }
                other => {
                    let body = resp.text().await.unwrap_or_default();
                    return Err(StoreError::Internal(format!(
                        "GCS metadata GET {key} failed with HTTP {other}: {body}"
                    )));
                }
            }
        }

        Err(StoreError::Internal(format!(
            "GCS metadata GET {key} exhausted retry attempts"
        )))
    }

    /// Probes existence of a GCS object without downloading payload bytes.
    pub async fn head_object(&self, key: &str) -> StoreResult<bool> {
        Ok(self.head_object_size(key).await?.is_some())
    }

    /// Deletes a GCS object idempotently (`200`/`204`/`404` all succeed).
    pub async fn delete_object(&self, key: &str) -> StoreResult<()> {
        let object_name = self.full_object_name(key)?;
        let url = self.object_delete_url(&object_name);
        let mut refreshed_auth = false;

        for attempt in 0..self.max_attempts {
            let auth = self.bearer_header_value().await?;
            let resp = match self
                .http
                .delete(url.as_str())
                .header(http::header::AUTHORIZATION, auth)
                .send()
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    if is_retryable_reqwest_error(&e) && attempt + 1 < self.max_attempts {
                        tokio::time::sleep(gcs_retry_delay(attempt)).await;
                        continue;
                    }
                    return Err(StoreError::Internal(format!(
                        "GCS DELETE {key} transport error: {e}"
                    )));
                }
            };

            match resp.status() {
                StatusCode::OK | StatusCode::NO_CONTENT | StatusCode::NOT_FOUND => return Ok(()),
                StatusCode::UNAUTHORIZED
                    if self.token_provider.is_refreshable()
                        && !refreshed_auth
                        && attempt + 1 < self.max_attempts =>
                {
                    refreshed_auth = true;
                    self.token_provider.invalidate().await;
                }
                other if is_retryable_gcs_status(other) && attempt + 1 < self.max_attempts => {
                    drop(resp);
                    tokio::time::sleep(gcs_retry_delay(attempt)).await;
                }
                other => {
                    let body = resp.text().await.unwrap_or_default();
                    return Err(StoreError::Internal(format!(
                        "GCS DELETE {key} failed with HTTP {other}: {body}"
                    )));
                }
            }
        }

        Err(StoreError::Internal(format!(
            "GCS DELETE {key} exhausted retry attempts"
        )))
    }

    async fn list_prefix_page(
        &self,
        full_prefix: &str,
        page_token: Option<&str>,
        max_results: Option<usize>,
    ) -> StoreResult<GcsListObjectsResponse> {
        let url = self.list_objects_url(full_prefix, page_token, max_results);
        let mut refreshed_auth = false;

        for attempt in 0..self.max_attempts {
            let auth = self.bearer_header_value().await?;
            let resp = match self
                .http
                .get(url.as_str())
                .header(http::header::AUTHORIZATION, auth)
                .send()
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    if is_retryable_reqwest_error(&e) && attempt + 1 < self.max_attempts {
                        tokio::time::sleep(gcs_retry_delay(attempt)).await;
                        continue;
                    }
                    return Err(StoreError::Internal(format!(
                        "GCS LIST {full_prefix} transport error: {e}"
                    )));
                }
            };

            match resp.status() {
                StatusCode::OK => {
                    let body = match resp.text().await {
                        Ok(t) => t,
                        Err(e) => {
                            if is_retryable_reqwest_error(&e) && attempt + 1 < self.max_attempts {
                                tokio::time::sleep(gcs_retry_delay(attempt)).await;
                                continue;
                            }
                            return Err(StoreError::Internal(format!(
                                "GCS LIST {full_prefix} body error: {e}"
                            )));
                        }
                    };
                    return serde_json::from_str(&body).map_err(|e| {
                        StoreError::Internal(format!(
                            "GCS LIST {full_prefix} decode JSON failed: {e}"
                        ))
                    });
                }
                StatusCode::UNAUTHORIZED
                    if self.token_provider.is_refreshable()
                        && !refreshed_auth
                        && attempt + 1 < self.max_attempts =>
                {
                    refreshed_auth = true;
                    self.token_provider.invalidate().await;
                }
                other if is_retryable_gcs_status(other) && attempt + 1 < self.max_attempts => {
                    drop(resp);
                    tokio::time::sleep(gcs_retry_delay(attempt)).await;
                }
                other => {
                    let body = resp.text().await.unwrap_or_default();
                    return Err(StoreError::Internal(format!(
                        "GCS LIST {full_prefix} failed with HTTP {other}: {body}"
                    )));
                }
            }
        }

        Err(StoreError::Internal(format!(
            "GCS LIST {full_prefix} exhausted retry attempts"
        )))
    }

    async fn list_prefix_bounded(
        &self,
        prefix: &str,
        limit: Option<usize>,
    ) -> StoreResult<Vec<BlobObjectMeta>> {
        let full_prefix = self.full_list_prefix(prefix)?;
        if limit == Some(0) {
            return Ok(Vec::new());
        }

        let mut out = Vec::new();
        let mut page_token: Option<String> = None;

        for _ in 0..MAX_LIST_PAGES {
            let remaining = limit.map(|max| max.saturating_sub(out.len()).max(1));
            let page = self
                .list_prefix_page(&full_prefix, page_token.as_deref(), remaining)
                .await?;
            for item in page.items {
                let Some(logical_key) = self.strip_configured_prefix(&item.name) else {
                    continue;
                };
                if logical_key.is_empty() {
                    continue;
                }
                let size = item
                    .size
                    .as_deref()
                    .unwrap_or("0")
                    .trim()
                    .parse::<u64>()
                    .map_err(|e| {
                        StoreError::Internal(format!(
                            "GCS LIST item {:?} invalid size {:?}: {e}",
                            item.name, item.size
                        ))
                    })?;
                out.push(BlobObjectMeta {
                    key: logical_key.to_string(),
                    size,
                    etag: item
                        .etag
                        .map(|e| e.trim_matches('"').to_string())
                        .filter(|e| !e.is_empty()),
                });
            }
            if let Some(max) = limit {
                if out.len() >= max {
                    out.sort_by(|a, b| a.key.cmp(&b.key));
                    out.truncate(max);
                    return Ok(out);
                }
            }
            match page.next_page_token.filter(|t| !t.is_empty()) {
                Some(next) => page_token = Some(next),
                None => {
                    out.sort_by(|a, b| a.key.cmp(&b.key));
                    return Ok(out);
                }
            }
        }

        Err(StoreError::Internal(format!(
            "GCS LIST {prefix} exceeded maximum {MAX_LIST_PAGES} pagination pages"
        )))
    }

    /// Lists all objects matching `prefix`, sorted lexicographically by logical key.
    pub async fn list_prefix(&self, prefix: &str) -> StoreResult<Vec<BlobObjectMeta>> {
        self.list_prefix_bounded(prefix, None).await
    }

    /// Lists up to `limit` objects matching `prefix`, sorted lexicographically by logical key.
    pub async fn list_prefix_with_limit(
        &self,
        prefix: &str,
        limit: usize,
    ) -> StoreResult<Vec<BlobObjectMeta>> {
        self.list_prefix_bounded(prefix, Some(limit)).await
    }
}

#[async_trait]
impl BlobStore for GcsBlobClient {
    async fn put_object(&self, key: &str, content: Bytes, sha256: &[u8; 32]) -> StoreResult<()> {
        GcsBlobClient::put_object(self, key, content, sha256).await
    }

    async fn put_object_stream(
        &self,
        key: &str,
        content_len: u64,
        sha256: &[u8; 32],
        stream: BlobByteStream,
    ) -> StoreResult<()> {
        GcsBlobClient::put_object_stream(self, key, content_len, sha256, stream).await
    }

    async fn get_object(&self, key: &str) -> StoreResult<Option<Bytes>> {
        GcsBlobClient::get_object(self, key).await
    }

    async fn get_object_if_match(
        &self,
        key: &str,
        expected_etag: Option<&str>,
    ) -> StoreResult<Option<Bytes>> {
        GcsBlobClient::get_object_if_match(self, key, expected_etag).await
    }

    async fn get_object_range(
        &self,
        key: &str,
        offset: u64,
        length: u64,
    ) -> StoreResult<Option<(Bytes, u64)>> {
        GcsBlobClient::get_object_range(self, key, offset, length).await
    }

    async fn head_object(&self, key: &str) -> StoreResult<bool> {
        GcsBlobClient::head_object(self, key).await
    }

    async fn delete_object(&self, key: &str) -> StoreResult<()> {
        GcsBlobClient::delete_object(self, key).await
    }

    async fn list_prefix(&self, prefix: &str) -> StoreResult<Vec<BlobObjectMeta>> {
        GcsBlobClient::list_prefix(self, prefix).await
    }

    async fn list_prefix_with_limit(
        &self,
        prefix: &str,
        limit: usize,
    ) -> StoreResult<Vec<BlobObjectMeta>> {
        GcsBlobClient::list_prefix_with_limit(self, prefix, limit).await
    }

    fn backend_name(&self) -> &'static str {
        "gcs"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resumable_chunk_size_is_aligned_to_gcs_granularity() {
        assert_eq!(GCS_RESUMABLE_CHUNK_SIZE, 1024 * 1024);
        assert_eq!(GCS_RESUMABLE_CHUNK_SIZE % (256 * 1024), 0);
    }

    #[test]
    fn percent_encode_component_encodes_slashes_and_reserved_chars() {
        assert_eq!(
            percent_encode_component("blobs/ab/cd/0123-45_67.89~"),
            "blobs%2Fab%2Fcd%2F0123-45_67.89~"
        );
        assert_eq!(
            percent_encode_component("a b+c?d&e=f"),
            "a%20b%2Bc%3Fd%26e%3Df"
        );
    }

    #[test]
    fn config_validation_rejects_bad_bucket_endpoint_and_prefix() {
        for bad_bucket in ["", "   ", "a/b", "a..b", "bad bucket"] {
            let err = GcsBlobClient::new(GcsConfig {
                bucket: bad_bucket.to_string(),
                ..GcsConfig::default()
            })
            .err()
            .expect("invalid bucket must fail");
            assert!(matches!(err, StoreError::InvalidArgument(_)));
        }

        for bad_ep in [
            "ftp://storage.googleapis.com",
            "https://user:pass@storage.googleapis.com",
            "https://storage.googleapis.com?foo=bar",
            "not-a-url",
        ] {
            let err = GcsBlobClient::new(GcsConfig {
                bucket: "valid-bucket".to_string(),
                endpoint: bad_ep.to_string(),
                ..GcsConfig::default()
            })
            .err()
            .expect("invalid endpoint must fail");
            assert!(matches!(err, StoreError::InvalidArgument(_)));
        }

        for bad_prefix in ["../escape", "a//b", "a\\b", "a/./b"] {
            let err = GcsBlobClient::new(GcsConfig {
                bucket: "valid-bucket".to_string(),
                prefix: Some(bad_prefix.to_string()),
                ..GcsConfig::default()
            })
            .err()
            .expect("invalid prefix must fail");
            assert!(matches!(err, StoreError::InvalidArgument(_)));
        }
    }

    #[test]
    fn url_builders_and_prefix_handling_follow_gcs_json_api() {
        let client = GcsBlobClient::new(GcsConfig {
            bucket: "my-gcp-project-jj-server-blobs".to_string(),
            prefix: Some("/env/prod/".to_string()),
            endpoint: "https://storage.googleapis.com/".to_string(),
            credentials_file: None,
            access_token: Some("tok-123".to_string()),
        })
        .expect("construct GcsBlobClient");

        assert_eq!(client.backend_name(), "gcs");
        assert_eq!(client.prefix(), Some("env/prod"));
        assert_eq!(client.endpoint(), "https://storage.googleapis.com");

        let obj_name = client.full_object_name("blobs/ab/cd/deadbeef").unwrap();
        assert_eq!(obj_name, "env/prod/blobs/ab/cd/deadbeef");
        assert_eq!(
            client.strip_configured_prefix(&obj_name),
            Some("blobs/ab/cd/deadbeef")
        );
        assert_eq!(client.strip_configured_prefix("other/blobs/ab"), None);

        assert_eq!(
            client.media_upload_url(&obj_name),
            "https://storage.googleapis.com/upload/storage/v1/b/my-gcp-project-jj-server-blobs/o?uploadType=media&name=env%2Fprod%2Fblobs%2Fab%2Fcd%2Fdeadbeef"
        );
        assert_eq!(
            client.resumable_upload_init_url(&obj_name),
            "https://storage.googleapis.com/upload/storage/v1/b/my-gcp-project-jj-server-blobs/o?uploadType=resumable&name=env%2Fprod%2Fblobs%2Fab%2Fcd%2Fdeadbeef"
        );
        assert_eq!(
            client.object_media_url(&obj_name),
            "https://storage.googleapis.com/storage/v1/b/my-gcp-project-jj-server-blobs/o/env%2Fprod%2Fblobs%2Fab%2Fcd%2Fdeadbeef?alt=media"
        );
        assert_eq!(
            client.list_objects_url("env/prod/uploads/p/", Some("tok+1"), Some(50)),
            "https://storage.googleapis.com/storage/v1/b/my-gcp-project-jj-server-blobs/o?prefix=env%2Fprod%2Fuploads%2Fp%2F&fields=nextPageToken,items(name,size,etag)&pageToken=tok%2B1&maxResults=50"
        );
    }

    #[test]
    fn service_account_json_validation_rejects_malformed_inputs() {
        assert!(GcsTokenProvider::from_service_account_json("not-json").is_err());
        assert!(GcsTokenProvider::from_service_account_json(
            r#"{"type":"authorized_user","client_email":"a@b","private_key":"k"}"#
        )
        .is_err());
        assert!(GcsTokenProvider::from_service_account_json(
            r#"{"type":"service_account","client_email":"","private_key":"k"}"#
        )
        .is_err());
        assert!(
            GcsTokenProvider::from_service_account_json(
                r#"{"type":"service_account","client_email":"sa@proj.iam.gserviceaccount.com","private_key":"not-a-pem"}"#
            )
            .is_err()
        );
    }

    #[test]
    fn retry_status_classification_matches_gcs_semantics() {
        assert!(is_retryable_gcs_status(StatusCode::REQUEST_TIMEOUT));
        assert!(is_retryable_gcs_status(StatusCode::TOO_MANY_REQUESTS));
        assert!(is_retryable_gcs_status(StatusCode::INTERNAL_SERVER_ERROR));
        assert!(is_retryable_gcs_status(StatusCode::BAD_GATEWAY));
        assert!(is_retryable_gcs_status(StatusCode::SERVICE_UNAVAILABLE));
        assert!(!is_retryable_gcs_status(StatusCode::BAD_REQUEST));
        assert!(!is_retryable_gcs_status(StatusCode::FORBIDDEN));
        assert!(!is_retryable_gcs_status(StatusCode::NOT_FOUND));
        assert!(!is_retryable_gcs_status(StatusCode::PRECONDITION_FAILED));
    }

    #[test]
    fn normalize_if_match_etag_keeps_unquoted_gcs_etags_and_rejects_invalid_values() {
        assert_eq!(
            normalize_if_match_etag("COrHsJemtpgDEAE=").unwrap(),
            Some("COrHsJemtpgDEAE=".to_string())
        );
        assert_eq!(
            normalize_if_match_etag(" \"COrHsJemtpgDEAE=\" ").unwrap(),
            Some("COrHsJemtpgDEAE=".to_string())
        );
        assert_eq!(normalize_if_match_etag("  \"\"  ").unwrap(), None);
        for bad in ["bad\"inner", "line\nbreak", "cr\rval", "nul\0byte"] {
            assert!(matches!(
                normalize_if_match_etag(bad),
                Err(StoreError::InvalidArgument(_))
            ));
        }
    }
}
