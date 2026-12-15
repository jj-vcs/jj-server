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

//! Pure-Rust S3/MinIO path-style payload store signed with AWS SigV4.

use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use sha2::{Digest as _, Sha256};
use url::Url;

use crate::auth::ensure_rustls_crypto_provider;
use crate::payload::{PayloadError, PayloadStore, DEFAULT_BUCKET};

type HmacSha256 = Hmac<Sha256>;

const DEFAULT_S3_REGION: &str = "us-east-1";
const S3_SERVICE: &str = "s3";
const S3_MAX_ATTEMPTS: usize = 3;
const EMPTY_PAYLOAD_SHA256_HEX: &str =
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/// Configuration for [`S3PayloadStore`].
#[derive(Clone, Debug, Default)]
pub struct S3Config {
    pub endpoint: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub bucket: String,
    pub use_ssl: bool,
    pub region: String,
}

/// Path-style S3 / MinIO [`PayloadStore`] using `reqwest` + `rustls` and AWS SigV4.
#[derive(Clone)]
pub struct S3PayloadStore {
    http: reqwest::Client,
    origin: String,
    base_path: String,
    host_header: String,
    bucket: String,
    region: String,
    access_key: String,
    secret_key: String,
}

impl S3PayloadStore {
    /// Constructs an [`S3PayloadStore`], accepting `http://`, `https://`, or bare `host:port`.
    pub fn new(cfg: S3Config) -> Result<Self, PayloadError> {
        ensure_rustls_crypto_provider();
        let raw_endpoint = cfg.endpoint.trim();
        if raw_endpoint.is_empty() {
            return Err(PayloadError::InvalidArgument(
                "minio endpoint is required".to_string(),
            ));
        }

        let normalized_url = if raw_endpoint.contains("://") {
            raw_endpoint.trim_end_matches('/').to_string()
        } else {
            let scheme = if cfg.use_ssl { "https" } else { "http" };
            format!("{scheme}://{}", raw_endpoint.trim_end_matches('/'))
        };

        let parsed = Url::parse(&normalized_url).map_err(|e| {
            PayloadError::InvalidArgument(format!("parse minio endpoint {raw_endpoint:?}: {e}"))
        })?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(PayloadError::InvalidArgument(format!(
                "unsupported minio endpoint scheme {:?}",
                parsed.scheme()
            )));
        }
        let host = parsed.host_str().filter(|h| !h.is_empty()).ok_or_else(|| {
            PayloadError::InvalidArgument(format!("minio endpoint {raw_endpoint:?} missing host"))
        })?;
        let host_header = match parsed.port() {
            Some(port) => format!("{host}:{port}"),
            None => host.to_string(),
        };
        let origin = format!("{}://{host_header}", parsed.scheme());
        let base_path = parsed.path().trim_end_matches('/').to_string();

        let bucket = {
            let trimmed = cfg.bucket.trim();
            if trimmed.is_empty() {
                DEFAULT_BUCKET.to_string()
            } else {
                trimmed.to_string()
            }
        };
        let region = {
            let trimmed = cfg.region.trim();
            if trimmed.is_empty() {
                DEFAULT_S3_REGION.to_string()
            } else {
                trimmed.to_string()
            }
        };

        let http = reqwest::Client::builder()
            .use_rustls_tls()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(60))
            .build()
            .map_err(|e| PayloadError::Other(format!("build S3 http client: {e}")))?;

        Ok(Self {
            http,
            origin,
            base_path,
            host_header,
            bucket,
            region,
            access_key: cfg.access_key_id,
            secret_key: cfg.secret_access_key,
        })
    }

    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    fn bucket_target(&self) -> (String, String) {
        let raw_path = format!("{}/{}", self.base_path, self.bucket);
        let encoded = uri_encode_path(&raw_path);
        (format!("{}{encoded}", self.origin), raw_path)
    }

    fn object_target(&self, raw_key: &str) -> Result<(String, String), PayloadError> {
        let key = raw_key.trim().trim_start_matches('/');
        if key.is_empty() {
            return Err(PayloadError::InvalidArgument(
                "payload key is required".to_string(),
            ));
        }
        let raw_path = format!("{}/{}/{key}", self.base_path, self.bucket);
        let encoded = uri_encode_path(&raw_path);
        Ok((format!("{}{encoded}", self.origin), raw_path))
    }

    fn signed_headers(
        &self,
        method: &Method,
        raw_path: &str,
        payload_sha256_hex: &str,
    ) -> Result<HeaderMap, PayloadError> {
        let (authorization, amz_date) = sign_s3_request(
            method,
            raw_path,
            "",
            &self.host_header,
            payload_sha256_hex,
            &self.access_key,
            &self.secret_key,
            &self.region,
            Utc::now(),
        );
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::HOST,
            HeaderValue::from_str(&self.host_header)
                .map_err(|e| PayloadError::Other(format!("invalid host header: {e}")))?,
        );
        headers.insert(
            "x-amz-content-sha256",
            HeaderValue::from_str(payload_sha256_hex)
                .map_err(|e| PayloadError::Other(format!("invalid sha256 header: {e}")))?,
        );
        headers.insert(
            "x-amz-date",
            HeaderValue::from_str(&amz_date)
                .map_err(|e| PayloadError::Other(format!("invalid date header: {e}")))?,
        );
        headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_str(&authorization)
                .map_err(|e| PayloadError::Other(format!("invalid auth header: {e}")))?,
        );
        Ok(headers)
    }
}

#[async_trait]
impl PayloadStore for S3PayloadStore {
    async fn ensure_bucket(&self) -> Result<(), PayloadError> {
        let (url, raw_path) = self.bucket_target();
        let head_headers =
            self.signed_headers(&Method::HEAD, &raw_path, EMPTY_PAYLOAD_SHA256_HEX)?;
        let resp = self
            .http
            .head(&url)
            .headers(head_headers)
            .send()
            .await
            .map_err(|e| PayloadError::Other(format!("check bucket {:?}: {e}", self.bucket)))?;

        if resp.status().is_success() {
            return Ok(());
        }
        if resp.status() != StatusCode::NOT_FOUND {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(PayloadError::Other(format!(
                "check bucket {:?} failed with HTTP {status}: {}",
                self.bucket,
                body.trim()
            )));
        }

        let body_bytes = if self.region == DEFAULT_S3_REGION {
            Vec::new()
        } else {
            format!(
                "<CreateBucketConfiguration><LocationConstraint>{}</LocationConstraint></CreateBucketConfiguration>",
                self.region
            )
            .into_bytes()
        };
        let payload_sha = hex::encode(Sha256::digest(&body_bytes));
        let put_headers = self.signed_headers(&Method::PUT, &raw_path, &payload_sha)?;
        let create_resp = self
            .http
            .put(&url)
            .headers(put_headers)
            .body(body_bytes)
            .send()
            .await
            .map_err(|e| PayloadError::Other(format!("create bucket {:?}: {e}", self.bucket)))?;

        let status = create_resp.status();
        if status.is_success() {
            return Ok(());
        }
        let err_body = create_resp.text().await.unwrap_or_default();
        if status == StatusCode::CONFLICT
            && (err_body.contains("BucketAlreadyOwnedByYou")
                || err_body.contains("BucketAlreadyExists"))
        {
            return Ok(());
        }
        Err(PayloadError::Other(format!(
            "create bucket {:?} failed with HTTP {status}: {}",
            self.bucket,
            err_body.trim()
        )))
    }

    async fn put(&self, key: &str, data: &[u8]) -> Result<(), PayloadError> {
        let (url, raw_path) = self.object_target(key)?;
        let payload_sha = hex::encode(Sha256::digest(data));

        for attempt in 0..S3_MAX_ATTEMPTS {
            let headers = self.signed_headers(&Method::PUT, &raw_path, &payload_sha)?;
            let resp = match self
                .http
                .put(&url)
                .headers(headers)
                .header(http::header::CONTENT_TYPE, "application/octet-stream")
                .body(data.to_vec())
                .send()
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    if attempt + 1 < S3_MAX_ATTEMPTS {
                        tokio::time::sleep(Duration::from_millis(100 * (attempt as u64 + 1))).await;
                        continue;
                    }
                    return Err(PayloadError::Other(format!(
                        "put payload {key:?} in {:?}: {e}",
                        self.bucket
                    )));
                }
            };

            let status = resp.status();
            if status.is_success() {
                return Ok(());
            }
            if status.is_server_error() && attempt + 1 < S3_MAX_ATTEMPTS {
                tokio::time::sleep(Duration::from_millis(100 * (attempt as u64 + 1))).await;
                continue;
            }
            let body = resp.text().await.unwrap_or_default();
            return Err(PayloadError::Other(format!(
                "put payload {key:?} in {:?} failed with HTTP {status}: {}",
                self.bucket,
                body.trim()
            )));
        }
        Err(PayloadError::Other(format!(
            "put payload {key:?} in {:?}: exhausted retry attempts",
            self.bucket
        )))
    }

    async fn get(&self, key: &str) -> Result<Vec<u8>, PayloadError> {
        let (url, raw_path) = self.object_target(key)?;

        for attempt in 0..S3_MAX_ATTEMPTS {
            let headers = self.signed_headers(&Method::GET, &raw_path, EMPTY_PAYLOAD_SHA256_HEX)?;
            let resp = match self.http.get(&url).headers(headers).send().await {
                Ok(r) => r,
                Err(e) => {
                    if attempt + 1 < S3_MAX_ATTEMPTS {
                        tokio::time::sleep(Duration::from_millis(100 * (attempt as u64 + 1))).await;
                        continue;
                    }
                    return Err(PayloadError::Other(format!(
                        "get payload {key:?} from {:?}: {e}",
                        self.bucket
                    )));
                }
            };

            match resp.status() {
                StatusCode::OK => match resp.bytes().await {
                    Ok(bytes) => return Ok(bytes.to_vec()),
                    Err(e) => {
                        if attempt + 1 < S3_MAX_ATTEMPTS {
                            tokio::time::sleep(Duration::from_millis(100 * (attempt as u64 + 1)))
                                .await;
                            continue;
                        }
                        return Err(PayloadError::Other(format!(
                            "read payload {key:?} from {:?}: {e}",
                            self.bucket
                        )));
                    }
                },
                StatusCode::NOT_FOUND => {
                    return Err(PayloadError::NotFound(
                        key.trim().trim_start_matches('/').to_string(),
                    ));
                }
                status if status.is_server_error() && attempt + 1 < S3_MAX_ATTEMPTS => {
                    tokio::time::sleep(Duration::from_millis(100 * (attempt as u64 + 1))).await;
                }
                status => {
                    let body = resp.text().await.unwrap_or_default();
                    if body.contains("NoSuchKey") {
                        return Err(PayloadError::NotFound(
                            key.trim().trim_start_matches('/').to_string(),
                        ));
                    }
                    return Err(PayloadError::Other(format!(
                        "get payload {key:?} from {:?} failed with HTTP {status}: {}",
                        self.bucket,
                        body.trim()
                    )));
                }
            }
        }
        Err(PayloadError::Other(format!(
            "get payload {key:?} from {:?}: exhausted retry attempts",
            self.bucket
        )))
    }

    fn backend_name(&self) -> &'static str {
        "s3"
    }
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts keys of any length");
    mac.update(data);
    let result = mac.finalize().into_bytes();
    let mut out = [0u8; 32];
    out.copy_from_slice(&result);
    out
}

fn uri_encode_path(path: &str) -> String {
    let mut out = String::with_capacity(path.len());
    for &b in path.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~' | b'/') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    if out.is_empty() {
        "/".to_string()
    } else {
        out
    }
}

#[allow(clippy::too_many_arguments)]
fn sign_s3_request(
    method: &Method,
    canonical_uri: &str,
    canonical_query: &str,
    host_header: &str,
    payload_sha256_hex: &str,
    access_key: &str,
    secret_key: &str,
    region: &str,
    now: DateTime<Utc>,
) -> (String, String) {
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let date_stamp = now.format("%Y%m%d").to_string();
    let encoded_uri = uri_encode_path(canonical_uri);

    let signed_headers = "host;x-amz-content-sha256;x-amz-date";
    let canonical_headers = format!(
        "host:{}\nx-amz-content-sha256:{}\nx-amz-date:{}\n",
        host_header.trim(),
        payload_sha256_hex.trim(),
        amz_date
    );
    let canonical_request = format!(
        "{}\n{encoded_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_sha256_hex}",
        method.as_str()
    );
    let canonical_request_hash = hex::encode(Sha256::digest(canonical_request.as_bytes()));
    let credential_scope = format!("{date_stamp}/{region}/{S3_SERVICE}/aws4_request");
    let string_to_sign =
        format!("AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{canonical_request_hash}");

    let k_secret = format!("AWS4{secret_key}");
    let k_date = hmac_sha256(k_secret.as_bytes(), date_stamp.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, S3_SERVICE.as_bytes());
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));

    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}"
    );
    (authorization, amz_date)
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use axum::body::Bytes;
    use axum::extract::{Path as AxumPath, State};
    use axum::http::HeaderMap as AxumHeaders;
    use axum::routing::{get, head};
    use axum::Router;
    use tokio::net::TcpListener;
    use tokio::sync::Mutex;

    use super::*;

    #[test]
    fn endpoint_validation_and_defaults() {
        assert!(S3PayloadStore::new(S3Config::default()).is_err());
        assert!(S3PayloadStore::new(S3Config {
            endpoint: "ftp://example.com:21".into(),
            ..Default::default()
        })
        .is_err());

        let st = S3PayloadStore::new(S3Config {
            endpoint: "127.0.0.1:9000".into(),
            access_key_id: "k".into(),
            secret_access_key: "s".into(),
            ..Default::default()
        })
        .expect("bare host:port");
        assert_eq!(st.bucket(), DEFAULT_BUCKET);
    }

    #[derive(Default)]
    struct MockS3State {
        buckets: HashSet<String>,
        objects: HashMap<(String, String), Vec<u8>>,
        fail_next_get: AtomicUsize,
    }

    #[tokio::test]
    async fn mock_s3_round_trip_ensure_bucket_and_retry() {
        let state = Arc::new(Mutex::new(MockS3State::default()));
        state.lock().await.fail_next_get.store(1, Ordering::SeqCst);

        let app = Router::new()
            .route(
                "/:bucket",
                head(
                    |AxumPath(bucket): AxumPath<String>,
                     State(st): State<Arc<Mutex<MockS3State>>>| async move {
                        let guard = st.lock().await;
                        if guard.buckets.contains(&bucket) {
                            StatusCode::OK
                        } else {
                            StatusCode::NOT_FOUND
                        }
                    },
                )
                .put(
                    |AxumPath(bucket): AxumPath<String>,
                     State(st): State<Arc<Mutex<MockS3State>>>| async move {
                        let mut guard = st.lock().await;
                        guard.buckets.insert(bucket);
                        StatusCode::OK
                    },
                ),
            )
            .route(
                "/:bucket/*key",
                get(
                    |AxumPath((bucket, key)): AxumPath<(String, String)>,
                     headers: AxumHeaders,
                     State(st): State<Arc<Mutex<MockS3State>>>| async move {
                        let auth = headers
                            .get(http::header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("");
                        if !auth.starts_with("AWS4-HMAC-SHA256 ") {
                            return (StatusCode::FORBIDDEN, Vec::new());
                        }
                        let guard = st.lock().await;
                        if guard.fail_next_get.load(Ordering::SeqCst) > 0 {
                            guard.fail_next_get.fetch_sub(1, Ordering::SeqCst);
                            return (StatusCode::SERVICE_UNAVAILABLE, b"transient".to_vec());
                        }
                        match guard.objects.get(&(bucket, key)) {
                            Some(data) => (StatusCode::OK, data.clone()),
                            None => (StatusCode::NOT_FOUND, Vec::new()),
                        }
                    },
                )
                .put(
                    |AxumPath((bucket, key)): AxumPath<(String, String)>,
                     headers: AxumHeaders,
                     State(st): State<Arc<Mutex<MockS3State>>>,
                     body: Bytes| async move {
                        let auth = headers
                            .get(http::header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("");
                        if !auth.starts_with("AWS4-HMAC-SHA256 ") {
                            return StatusCode::FORBIDDEN;
                        }
                        let expected_sha = hex::encode(Sha256::digest(&body));
                        let got_sha = headers
                            .get("x-amz-content-sha256")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("");
                        if got_sha != expected_sha {
                            return StatusCode::BAD_REQUEST;
                        }
                        st.lock().await.objects.insert((bucket, key), body.to_vec());
                        StatusCode::OK
                    },
                ),
            )
            .with_state(state);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let store = S3PayloadStore::new(S3Config {
            endpoint: format!("http://{addr}"),
            access_key_id: "test-access-key".into(),
            secret_access_key: "test-secret-key".into(),
            bucket: DEFAULT_BUCKET.into(),
            use_ssl: false,
            region: String::new(),
        })
        .unwrap();

        // Create + idempotent second call.
        store.ensure_bucket().await.unwrap();
        store.ensure_bucket().await.unwrap();

        let large: Vec<u8> = (0..(64 * 1024 + 137))
            .map(|i| ((i * 31 + 7) & 0xff) as u8)
            .collect();
        let key = "contexts/ctx-test/abcdef0123456789.bin";
        store.put(key, &large).await.unwrap();

        // First GET returns 503 and transparently retries.
        let got = store.get(key).await.unwrap();
        assert_eq!(got, large);

        let missing = store.get("contexts/missing/none.bin").await;
        assert!(matches!(missing, Err(PayloadError::NotFound(_))));
    }
}
