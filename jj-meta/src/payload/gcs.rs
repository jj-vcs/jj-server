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

//! Pure-Rust Google Cloud Storage JSON/REST API payload store.

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::Utc;
use http::StatusCode;
use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use url::Url;

use crate::auth::ensure_rustls_crypto_provider;
use crate::payload::{normalize_safe_object_key, PayloadError, PayloadStore};

/// Default Google Cloud Storage JSON/REST API base URL.
pub const DEFAULT_GCS_ENDPOINT: &str = "https://storage.googleapis.com";

const DEFAULT_GCS_TOKEN_URI: &str = "https://oauth2.googleapis.com/token";
const DEFAULT_GCS_SCOPE: &str = "https://www.googleapis.com/auth/devstorage.read_write";
const DEFAULT_METADATA_HOST: &str = "metadata.google.internal";
const DEFAULT_METADATA_TOKEN_PATH: &str =
    "/computeMetadata/v1/instance/service-accounts/default/token";
const GCS_TOKEN_REFRESH_MARGIN: Duration = Duration::from_secs(60);
const GCS_MAX_ATTEMPTS: usize = 3;

/// Configuration for [`GcsPayloadStore`].
#[derive(Clone, Debug, Default)]
pub struct GcsConfig {
    pub bucket: String,
    pub prefix: String,
    pub endpoint: String,
    pub credentials_file: String,
    pub access_token: String,
    pub metadata_host: String,
}

#[derive(Deserialize)]
struct ServiceAccountJson {
    #[serde(rename = "type", default)]
    sa_type: String,
    #[serde(default)]
    client_email: String,
    #[serde(default)]
    private_key: String,
    #[serde(default)]
    private_key_id: String,
    #[serde(default)]
    token_uri: String,
}

#[derive(Serialize)]
struct ServiceAccountJwtClaims<'a> {
    iss: &'a str,
    scope: &'a str,
    aud: &'a str,
    iat: i64,
    exp: i64,
}

#[derive(Deserialize)]
struct OAuthTokenResponse {
    #[serde(default)]
    access_token: String,
    #[serde(default)]
    expires_in: i64,
}

#[derive(Clone)]
struct CachedToken {
    token: String,
    expires_at: Instant,
}

enum TokenSource {
    Static(String),
    ServiceAccount {
        email: String,
        key_id: String,
        token_uri: String,
        encoding_key: EncodingKey,
        cache: Mutex<Option<CachedToken>>,
    },
    MetadataServer {
        metadata_url: String,
        cache: Mutex<Option<CachedToken>>,
    },
}

struct GcsTokenProvider {
    source: TokenSource,
}

impl GcsTokenProvider {
    fn new(
        access_token: &str,
        credentials_file: &str,
        metadata_host: &str,
    ) -> Result<Self, PayloadError> {
        let tok = access_token.trim();
        if !tok.is_empty() {
            return Ok(Self {
                source: TokenSource::Static(tok.to_string()),
            });
        }
        let creds_path = credentials_file.trim();
        if !creds_path.is_empty() {
            let raw = std::fs::read_to_string(creds_path).map_err(|e| {
                PayloadError::InvalidArgument(format!(
                    "read GCS credentials file {creds_path:?}: {e}"
                ))
            })?;
            return Self::from_service_account_json(&raw);
        }

        let host = {
            let trimmed = metadata_host.trim();
            if trimmed.is_empty() {
                DEFAULT_METADATA_HOST.to_string()
            } else {
                trimmed.to_string()
            }
        };
        let metadata_url = if host.starts_with("http://") || host.starts_with("https://") {
            format!(
                "{}{DEFAULT_METADATA_TOKEN_PATH}",
                host.trim_end_matches('/')
            )
        } else {
            format!(
                "http://{}{DEFAULT_METADATA_TOKEN_PATH}",
                host.trim_end_matches('/')
            )
        };
        Ok(Self {
            source: TokenSource::MetadataServer {
                metadata_url,
                cache: Mutex::new(None),
            },
        })
    }

    fn from_service_account_json(raw: &str) -> Result<Self, PayloadError> {
        let sa: ServiceAccountJson = serde_json::from_str(raw).map_err(|e| {
            PayloadError::InvalidArgument(format!("parse GCS service account JSON: {e}"))
        })?;
        if !sa.sa_type.is_empty() && sa.sa_type != "service_account" {
            return Err(PayloadError::InvalidArgument(format!(
                "unsupported GCS credentials type {:?} (expected service_account)",
                sa.sa_type
            )));
        }
        let email = sa.client_email.trim().to_string();
        if email.is_empty() {
            return Err(PayloadError::InvalidArgument(
                "GCS service account JSON missing client_email".to_string(),
            ));
        }
        let encoding_key = EncodingKey::from_rsa_pem(sa.private_key.as_bytes()).map_err(|e| {
            PayloadError::InvalidArgument(format!("parse GCS service account private_key: {e}"))
        })?;
        let token_uri = {
            let trimmed = sa.token_uri.trim();
            if trimmed.is_empty() {
                DEFAULT_GCS_TOKEN_URI.to_string()
            } else {
                trimmed.to_string()
            }
        };
        let parsed = Url::parse(&token_uri).map_err(|e| {
            PayloadError::InvalidArgument(format!("invalid GCS token_uri {token_uri:?}: {e}"))
        })?;
        if !matches!(parsed.scheme(), "http" | "https")
            || parsed.host_str().filter(|h| !h.is_empty()).is_none()
        {
            return Err(PayloadError::InvalidArgument(format!(
                "invalid GCS token_uri {token_uri:?}"
            )));
        }

        Ok(Self {
            source: TokenSource::ServiceAccount {
                email,
                key_id: sa.private_key_id.trim().to_string(),
                token_uri,
                encoding_key,
                cache: Mutex::new(None),
            },
        })
    }

    fn is_refreshable(&self) -> bool {
        !matches!(self.source, TokenSource::Static(_))
    }

    async fn invalidate(&self) {
        match &self.source {
            TokenSource::Static(_) => {}
            TokenSource::ServiceAccount { cache, .. }
            | TokenSource::MetadataServer { cache, .. } => {
                *cache.lock().await = None;
            }
        }
    }

    async fn bearer_token(&self, client: &reqwest::Client) -> Result<String, PayloadError> {
        match &self.source {
            TokenSource::Static(tok) => Ok(tok.clone()),
            TokenSource::ServiceAccount {
                email,
                key_id,
                token_uri,
                encoding_key,
                cache,
            } => {
                let mut guard = cache.lock().await;
                if let Some(ref cached) = *guard {
                    if Instant::now() + GCS_TOKEN_REFRESH_MARGIN < cached.expires_at {
                        return Ok(cached.token.clone());
                    }
                }
                let assertion = sign_service_account_jwt(
                    email,
                    key_id,
                    token_uri,
                    encoding_key,
                    Utc::now().timestamp(),
                )?;
                let form = format!(
                    "grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer&assertion={assertion}"
                );
                let resp = client
                    .post(token_uri)
                    .header(
                        http::header::CONTENT_TYPE,
                        "application/x-www-form-urlencoded",
                    )
                    .body(form)
                    .send()
                    .await
                    .map_err(|e| {
                        PayloadError::Other(format!("fetch GCS OAuth2 access token: {e}"))
                    })?;
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                if !status.is_success() {
                    return Err(PayloadError::Other(format!(
                        "GCS OAuth2 token fetch failed with HTTP {status}: {}",
                        body.trim()
                    )));
                }
                let parsed: OAuthTokenResponse = serde_json::from_str(&body).map_err(|e| {
                    PayloadError::Other(format!("decode GCS OAuth2 token response: {e}"))
                })?;
                if parsed.access_token.trim().is_empty() {
                    return Err(PayloadError::Other(
                        "GCS OAuth2 token response missing access_token".to_string(),
                    ));
                }
                let ttl_secs = if parsed.expires_in < 60 {
                    1800
                } else {
                    parsed.expires_in as u64
                };
                *guard = Some(CachedToken {
                    token: parsed.access_token.clone(),
                    expires_at: Instant::now() + Duration::from_secs(ttl_secs),
                });
                Ok(parsed.access_token)
            }
            TokenSource::MetadataServer {
                metadata_url,
                cache,
            } => {
                let mut guard = cache.lock().await;
                if let Some(ref cached) = *guard {
                    if Instant::now() + GCS_TOKEN_REFRESH_MARGIN < cached.expires_at {
                        return Ok(cached.token.clone());
                    }
                }
                let resp = client
                    .get(metadata_url)
                    .header("Metadata-Flavor", "Google")
                    .send()
                    .await
                    .map_err(|e| {
                        PayloadError::Other(format!("fetch GCS OAuth2 access token: {e}"))
                    })?;
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                if !status.is_success() {
                    return Err(PayloadError::Other(format!(
                        "GCS OAuth2 token fetch failed with HTTP {status}: {}",
                        body.trim()
                    )));
                }
                let parsed: OAuthTokenResponse = serde_json::from_str(&body).map_err(|e| {
                    PayloadError::Other(format!("decode GCS OAuth2 token response: {e}"))
                })?;
                if parsed.access_token.trim().is_empty() {
                    return Err(PayloadError::Other(
                        "GCS OAuth2 token response missing access_token".to_string(),
                    ));
                }
                let ttl_secs = if parsed.expires_in < 60 {
                    1800
                } else {
                    parsed.expires_in as u64
                };
                *guard = Some(CachedToken {
                    token: parsed.access_token.clone(),
                    expires_at: Instant::now() + Duration::from_secs(ttl_secs),
                });
                Ok(parsed.access_token)
            }
        }
    }
}

pub(crate) fn sign_service_account_jwt(
    email: &str,
    key_id: &str,
    token_uri: &str,
    encoding_key: &EncodingKey,
    iat: i64,
) -> Result<String, PayloadError> {
    let mut header = Header::new(Algorithm::RS256);
    if !key_id.is_empty() {
        header.kid = Some(key_id.to_string());
    }
    let claims = ServiceAccountJwtClaims {
        iss: email,
        scope: DEFAULT_GCS_SCOPE,
        aud: token_uri,
        iat,
        exp: iat + 3600,
    };
    encode(&header, &claims, encoding_key)
        .map_err(|e| PayloadError::Other(format!("sign RS256 JWT: {e}")))
}

/// Google Cloud Storage JSON/REST API [`PayloadStore`].
#[derive(Clone)]
pub struct GcsPayloadStore {
    bucket: String,
    prefix: String,
    endpoint: String,
    client: reqwest::Client,
    tokens: Arc<GcsTokenProvider>,
}

impl GcsPayloadStore {
    pub fn new(cfg: GcsConfig) -> Result<Self, PayloadError> {
        ensure_rustls_crypto_provider();
        let bucket = cfg.bucket.trim().to_string();
        if bucket.is_empty()
            || bucket.contains(['/', '\\', ' ', '\t', '\r', '\n', '\0'])
            || bucket.contains("..")
        {
            return Err(PayloadError::InvalidArgument(format!(
                "invalid GCS bucket {:?}",
                cfg.bucket
            )));
        }

        let endpoint = {
            let trimmed = cfg.endpoint.trim().trim_end_matches('/');
            if trimmed.is_empty() {
                DEFAULT_GCS_ENDPOINT.to_string()
            } else {
                trimmed.to_string()
            }
        };
        let parsed = Url::parse(&endpoint).map_err(|e| {
            PayloadError::InvalidArgument(format!("parse GCS endpoint {endpoint:?}: {e}"))
        })?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(PayloadError::InvalidArgument(format!(
                "unsupported GCS endpoint scheme {:?} (expected http or https)",
                parsed.scheme()
            )));
        }
        if parsed.host_str().filter(|h| !h.is_empty()).is_none() {
            return Err(PayloadError::InvalidArgument(format!(
                "GCS endpoint {endpoint:?} missing host"
            )));
        }
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err(PayloadError::InvalidArgument(
                "GCS endpoint must not embed credentials".to_string(),
            ));
        }
        if parsed.query().is_some() || parsed.fragment().is_some() {
            return Err(PayloadError::InvalidArgument(
                "GCS endpoint must not contain query or fragment".to_string(),
            ));
        }

        let prefix = cfg.prefix.trim().trim_matches('/').to_string();
        if !prefix.is_empty() {
            normalize_safe_object_key(&prefix).map_err(|e| {
                PayloadError::InvalidArgument(format!("invalid GCS prefix {:?}: {e}", cfg.prefix))
            })?;
        }

        let tokens = Arc::new(GcsTokenProvider::new(
            &cfg.access_token,
            &cfg.credentials_file,
            &cfg.metadata_host,
        )?);

        let client = reqwest::Client::builder()
            .use_rustls_tls()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60))
            .build()
            .map_err(|e| PayloadError::Other(format!("build GCS http client: {e}")))?;

        Ok(Self {
            bucket,
            prefix,
            endpoint,
            client,
            tokens,
        })
    }

    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub(crate) fn full_object_name(&self, raw_key: &str) -> Result<String, PayloadError> {
        let key = normalize_safe_object_key(raw_key.trim().trim_start_matches('/'))?;
        if self.prefix.is_empty() {
            Ok(key)
        } else {
            Ok(format!("{}/{key}", self.prefix))
        }
    }

    pub(crate) fn media_upload_url(&self, object_name: &str) -> String {
        format!(
            "{}/upload/storage/v1/b/{}/o?uploadType=media&name={}",
            self.endpoint,
            percent_encode_component(&self.bucket),
            percent_encode_component(object_name),
        )
    }

    pub(crate) fn object_media_url(&self, object_name: &str) -> String {
        format!(
            "{}/storage/v1/b/{}/o/{}?alt=media",
            self.endpoint,
            percent_encode_component(&self.bucket),
            percent_encode_component(object_name),
        )
    }

    pub(crate) fn bucket_metadata_url(&self) -> String {
        format!(
            "{}/storage/v1/b/{}?fields=name",
            self.endpoint,
            percent_encode_component(&self.bucket),
        )
    }

    async fn do_authenticated<F>(&self, build_req: F) -> Result<reqwest::Response, PayloadError>
    where
        F: Fn(&reqwest::Client, &str) -> reqwest::RequestBuilder,
    {
        let mut refreshed_auth = false;
        let mut last_err = String::new();

        for attempt in 0..GCS_MAX_ATTEMPTS {
            let token = self.tokens.bearer_token(&self.client).await?;
            let resp = match build_req(&self.client, &token).send().await {
                Ok(r) => r,
                Err(e) => {
                    last_err = e.to_string();
                    if attempt + 1 >= GCS_MAX_ATTEMPTS {
                        return Err(PayloadError::Other(last_err));
                    }
                    tokio::time::sleep(Duration::from_millis(150 * (attempt as u64 + 1))).await;
                    continue;
                }
            };

            let status = resp.status();
            if status == StatusCode::UNAUTHORIZED
                && self.tokens.is_refreshable()
                && !refreshed_auth
                && attempt + 1 < GCS_MAX_ATTEMPTS
            {
                refreshed_auth = true;
                self.tokens.invalidate().await;
                continue;
            }
            if is_retryable_gcs_status(status) && attempt + 1 < GCS_MAX_ATTEMPTS {
                drop(resp);
                tokio::time::sleep(Duration::from_millis(150 * (attempt as u64 + 1))).await;
                continue;
            }
            return Ok(resp);
        }
        Err(PayloadError::Other(last_err))
    }
}

#[async_trait]
impl PayloadStore for GcsPayloadStore {
    async fn ensure_bucket(&self) -> Result<(), PayloadError> {
        let target_url = self.bucket_metadata_url();
        let resp = self
            .do_authenticated(|client, tok| client.get(&target_url).bearer_auth(tok))
            .await
            .map_err(|e| PayloadError::Other(format!("check GCS bucket {:?}: {e}", self.bucket)))?;
        if resp.status().is_success() {
            return Ok(());
        }
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        Err(PayloadError::Other(format!(
            "check GCS bucket {:?} failed with HTTP {status}: {}",
            self.bucket,
            body.trim()
        )))
    }

    async fn put(&self, key: &str, data: &[u8]) -> Result<(), PayloadError> {
        let object_name = self.full_object_name(key)?;
        let target_url = self.media_upload_url(&object_name);
        let resp = self
            .do_authenticated(|client, tok| {
                client
                    .post(&target_url)
                    .bearer_auth(tok)
                    .header(http::header::CONTENT_TYPE, "application/octet-stream")
                    .body(data.to_vec())
            })
            .await
            .map_err(|e| {
                PayloadError::Other(format!("put GCS payload {key:?} in {:?}: {e}", self.bucket))
            })?;
        if resp.status().is_success() {
            return Ok(());
        }
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        Err(PayloadError::Other(format!(
            "put GCS payload {key:?} in {:?} failed with HTTP {status}: {}",
            self.bucket,
            body.trim()
        )))
    }

    async fn get(&self, key: &str) -> Result<Vec<u8>, PayloadError> {
        let object_name = self.full_object_name(key)?;
        let target_url = self.object_media_url(&object_name);
        let resp = self
            .do_authenticated(|client, tok| client.get(&target_url).bearer_auth(tok))
            .await
            .map_err(|e| {
                PayloadError::Other(format!(
                    "get GCS payload {key:?} from {:?}: {e}",
                    self.bucket
                ))
            })?;
        if resp.status() == StatusCode::NOT_FOUND {
            return Err(PayloadError::NotFound(key.to_string()));
        }
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(PayloadError::Other(format!(
                "get GCS payload {key:?} from {:?} failed with HTTP {status}: {}",
                self.bucket,
                body.trim()
            )));
        }
        resp.bytes().await.map(|b| b.to_vec()).map_err(|e| {
            PayloadError::Other(format!(
                "read GCS payload {key:?} from {:?}: {e}",
                self.bucket
            ))
        })
    }

    fn backend_name(&self) -> &'static str {
        "gcs"
    }
}

fn is_retryable_gcs_status(code: StatusCode) -> bool {
    code == StatusCode::REQUEST_TIMEOUT
        || code == StatusCode::TOO_MANY_REQUESTS
        || code.is_server_error()
}

fn percent_encode_component(input: &str) -> String {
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

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::process::Command;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use axum::body::Bytes;
    use axum::extract::{Path as AxumPath, Query, State};
    use axum::http::HeaderMap as AxumHeaders;
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use serde_json::json;
    use tokio::net::TcpListener;
    use tokio::sync::Mutex;

    use super::*;

    #[test]
    fn validation_and_urls() {
        for bad_bucket in ["", "   ", "a/b", "a..b", "bad bucket"] {
            assert!(GcsPayloadStore::new(GcsConfig {
                bucket: bad_bucket.into(),
                ..Default::default()
            })
            .is_err());
        }
        for bad_ep in [
            "ftp://storage.googleapis.com",
            "https://user:pass@storage.googleapis.com",
            "https://storage.googleapis.com?foo=bar",
        ] {
            assert!(GcsPayloadStore::new(GcsConfig {
                bucket: "valid-bucket".into(),
                endpoint: bad_ep.into(),
                ..Default::default()
            })
            .is_err());
        }
        for bad_prefix in ["../escape", "a//b", "a\\b", "a/./b"] {
            assert!(GcsPayloadStore::new(GcsConfig {
                bucket: "valid-bucket".into(),
                prefix: bad_prefix.into(),
                ..Default::default()
            })
            .is_err());
        }

        let st = GcsPayloadStore::new(GcsConfig {
            bucket: "my-gcp-project-jj-server-blobs".into(),
            prefix: "/meta/prod/".into(),
            endpoint: "https://storage.googleapis.com/".into(),
            access_token: "tok-static".into(),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(st.bucket(), "my-gcp-project-jj-server-blobs");
        assert_eq!(st.prefix(), "meta/prod");
        assert_eq!(st.endpoint(), DEFAULT_GCS_ENDPOINT);

        let obj_name = st.full_object_name("contexts/c1/blob.bin").unwrap();
        assert_eq!(obj_name, "meta/prod/contexts/c1/blob.bin");
        assert_eq!(
            st.object_media_url(&obj_name),
            "https://storage.googleapis.com/storage/v1/b/my-gcp-project-jj-server-blobs/o/meta%2Fprod%2Fcontexts%2Fc1%2Fblob.bin?alt=media"
        );
        assert_eq!(
            st.media_upload_url(&obj_name),
            "https://storage.googleapis.com/upload/storage/v1/b/my-gcp-project-jj-server-blobs/o?uploadType=media&name=meta%2Fprod%2Fcontexts%2Fc1%2Fblob.bin"
        );
    }

    #[derive(Default)]
    struct MockGcsState {
        objects: HashMap<String, Vec<u8>>,
        token_calls: AtomicUsize,
        unauthorized_once: AtomicUsize,
    }

    #[tokio::test]
    async fn mock_gcs_service_account_jwt_exchange_and_round_trip() {
        let tmp = tempfile::Builder::new()
            .prefix("jjmeta-gcs-")
            .tempdir()
            .unwrap();
        let pem_path = tmp.path().join("sa.pem");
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
            .expect("openssl genpkey");
        assert!(out.status.success());
        let pem_key = std::fs::read_to_string(&pem_path).unwrap();

        let state = Arc::new(Mutex::new(MockGcsState::default()));
        state
            .lock()
            .await
            .unauthorized_once
            .store(1, Ordering::SeqCst);

        let app = Router::new()
            .route(
                "/token",
                post(
                    |State(st): State<Arc<Mutex<MockGcsState>>>, body: String| async move {
                        assert!(body.contains(
                            "grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer"
                        ));
                        assert!(body.contains("assertion="));
                        let n = st.lock().await.token_calls.fetch_add(1, Ordering::SeqCst) + 1;
                        Json(json!({
                            "access_token": format!("gcs-tok-{n}"),
                            "expires_in": 3600,
                        }))
                    },
                ),
            )
            .route(
                "/storage/v1/b/:bucket",
                get(|headers: AxumHeaders| async move {
                    let auth = headers
                        .get(http::header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    if auth.starts_with("Bearer gcs-tok-") {
                        (StatusCode::OK, Json(json!({ "name": "test-bucket" })))
                    } else {
                        (StatusCode::UNAUTHORIZED, Json(json!({})))
                    }
                }),
            )
            .route(
                "/upload/storage/v1/b/:bucket/o",
                post(
                    |Query(q): Query<HashMap<String, String>>,
                     headers: AxumHeaders,
                     State(st): State<Arc<Mutex<MockGcsState>>>,
                     body: Bytes| async move {
                        let auth = headers
                            .get(http::header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("");
                        if !auth.starts_with("Bearer gcs-tok-") {
                            return StatusCode::UNAUTHORIZED;
                        }
                        let name = q.get("name").cloned().unwrap_or_default();
                        st.lock().await.objects.insert(name, body.to_vec());
                        StatusCode::OK
                    },
                ),
            )
            .route(
                "/storage/v1/b/:bucket/o/:object",
                get(
                    |AxumPath((_bucket, object)): AxumPath<(String, String)>,
                     headers: AxumHeaders,
                     State(st): State<Arc<Mutex<MockGcsState>>>| async move {
                        let auth = headers
                            .get(http::header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("");
                        if !auth.starts_with("Bearer gcs-tok-") {
                            return (StatusCode::UNAUTHORIZED, Vec::new());
                        }
                        let guard = st.lock().await;
                        if guard.unauthorized_once.load(Ordering::SeqCst) > 0 {
                            guard.unauthorized_once.fetch_sub(1, Ordering::SeqCst);
                            return (StatusCode::UNAUTHORIZED, b"expired".to_vec());
                        }
                        match guard.objects.get(&object) {
                            Some(data) => (StatusCode::OK, data.clone()),
                            None => (StatusCode::NOT_FOUND, Vec::new()),
                        }
                    },
                ),
            )
            .with_state(state.clone());

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let sa_doc = json!({
            "type": "service_account",
            "client_email": "jj-meta@my-gcp-project.iam.gserviceaccount.com",
            "private_key": pem_key,
            "private_key_id": "key-id-001",
            "token_uri": format!("http://{addr}/token"),
        });
        let creds_path = tmp.path().join("sa.json");
        std::fs::write(&creds_path, sa_doc.to_string()).unwrap();

        let store = GcsPayloadStore::new(GcsConfig {
            bucket: "test-bucket".into(),
            prefix: "meta".into(),
            endpoint: format!("http://{addr}"),
            credentials_file: creds_path.to_str().unwrap().into(),
            access_token: String::new(),
            metadata_host: String::new(),
        })
        .unwrap();

        store.ensure_bucket().await.unwrap();

        let payload = vec![0x42u8; 40_000];
        store.put("contexts/c1/blob.bin", &payload).await.unwrap();

        // First GET returns 401 -> invalidates cached token -> re-exchanges JWT -> succeeds!
        let got = store.get("contexts/c1/blob.bin").await.unwrap();
        assert_eq!(got, payload);
        assert_eq!(state.lock().await.token_calls.load(Ordering::SeqCst), 2);

        assert!(matches!(
            store.get("contexts/missing/none.bin").await,
            Err(PayloadError::NotFound(_))
        ));
    }
}
