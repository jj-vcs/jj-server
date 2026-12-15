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

//! Object and local filesystem storage for large provenance context payloads
//! exceeding `inlineThresholdBytes` (32 KiB).

pub mod gcs;
pub mod local;
pub mod s3;

use std::sync::Arc;

use async_trait::async_trait;
use thiserror::Error;

pub use gcs::{GcsConfig, GcsPayloadStore, DEFAULT_GCS_ENDPOINT};
pub use local::LocalPayloadStore;
pub use s3::{S3Config, S3PayloadStore};

/// Default MinIO/S3 bucket for offloaded provenance payloads.
pub const DEFAULT_BUCKET: &str = "jjserver-meta-payloads";

/// Default maximum payload size kept inline in SQL (32 KiB).
pub const DEFAULT_INLINE_THRESHOLD_BYTES: usize = 32768;

/// Backend identifier for S3/MinIO object storage.
pub const BACKEND_MINIO: &str = "minio";
/// Legacy alias for S3/MinIO object storage.
pub const BACKEND_S3: &str = "s3";
/// Backend identifier for Google Cloud Storage JSON/REST API storage.
pub const BACKEND_GCS: &str = "gcs";
/// Backend identifier for local filesystem payload storage.
pub const BACKEND_LOCAL: &str = "local";

/// Errors returned by [`PayloadStore`] implementations.
#[derive(Debug, Error)]
pub enum PayloadError {
    #[error("payload object not found: {0}")]
    NotFound(String),

    #[error("invalid payload argument: {0}")]
    InvalidArgument(String),

    #[error("{0}")]
    Other(String),
}

/// Object storage abstraction for offloaded provenance context payloads.
#[async_trait]
pub trait PayloadStore: Send + Sync {
    async fn put(&self, key: &str, data: &[u8]) -> Result<(), PayloadError>;
    async fn get(&self, key: &str) -> Result<Vec<u8>, PayloadError>;
    async fn ensure_bucket(&self) -> Result<(), PayloadError>;
    fn backend_name(&self) -> &'static str;
}

/// Validates and normalizes a safe relative object key without traversal sequences.
pub fn normalize_safe_object_key(raw: &str) -> Result<String, PayloadError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(PayloadError::InvalidArgument(
            "payload key is required".to_string(),
        ));
    }
    if trimmed.starts_with('/') || trimmed.ends_with('/') {
        return Err(PayloadError::InvalidArgument(format!(
            "payload key {raw:?} must not start or end with '/'"
        )));
    }
    if trimmed.contains("..")
        || trimmed.contains("//")
        || trimmed.contains('\\')
        || trimmed.contains(['\0', '\r', '\n'])
    {
        return Err(PayloadError::InvalidArgument(format!(
            "payload key {raw:?} contains illegal path sequence"
        )));
    }
    for seg in trimmed.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." {
            return Err(PayloadError::InvalidArgument(format!(
                "payload key {raw:?} contains illegal segment {seg:?}"
            )));
        }
    }
    Ok(trimmed.to_string())
}

/// Initializes the configured [`PayloadStore`] from process environment variables.
pub fn new_store_from_env() -> Result<Option<Arc<dyn PayloadStore>>, PayloadError> {
    new_store_from_lookup_env(|k| std::env::var(k).ok())
}

/// Initializes the configured [`PayloadStore`] using `getenv`.
///
/// Reads `PAYLOAD_STORE_BACKEND` (falling back to `BLOB_STORE_BACKEND`; values
/// `minio`, `s3`, `gcs`, or `local`, default `minio`). When both backend env vars
/// are unset and no S3/MinIO endpoint is configured, returns `Ok(None)`.
pub fn new_store_from_lookup_env<F>(
    getenv: F,
) -> Result<Option<Arc<dyn PayloadStore>>, PayloadError>
where
    F: Fn(&str) -> Option<String>,
{
    let raw_backend = first_non_empty(&getenv, &["PAYLOAD_STORE_BACKEND", "BLOB_STORE_BACKEND"]);
    let backend = if raw_backend.is_empty() {
        BACKEND_MINIO.to_string()
    } else {
        raw_backend.to_ascii_lowercase()
    };

    match backend.as_str() {
        BACKEND_MINIO | BACKEND_S3 => {
            let endpoint = first_non_empty(
                &getenv,
                &["MINIO_ENDPOINT", "S3_ENDPOINT", "BLOB_STORE_ENDPOINT"],
            );
            if endpoint.is_empty() {
                if raw_backend.is_empty() {
                    return Ok(None);
                }
                return Err(PayloadError::InvalidArgument(format!(
                    "MINIO_ENDPOINT is required when PAYLOAD_STORE_BACKEND={raw_backend}"
                )));
            }
            let bucket =
                first_non_empty(&getenv, &["MINIO_BUCKET", "S3_BUCKET", "BLOB_STORE_BUCKET"]);
            let store = S3PayloadStore::new(S3Config {
                endpoint,
                access_key_id: first_non_empty(&getenv, &["MINIO_ACCESS_KEY", "AWS_ACCESS_KEY_ID"]),
                secret_access_key: first_non_empty(
                    &getenv,
                    &["MINIO_SECRET_KEY", "AWS_SECRET_ACCESS_KEY"],
                ),
                bucket: if bucket.is_empty() {
                    DEFAULT_BUCKET.to_string()
                } else {
                    bucket
                },
                use_ssl: false,
                region: first_non_empty(&getenv, &["BLOB_STORE_REGION", "S3_REGION"]),
            })?;
            Ok(Some(Arc::new(store)))
        }
        BACKEND_GCS => {
            let store = GcsPayloadStore::new(GcsConfig {
                bucket: first_non_empty(&getenv, &["GCS_BUCKET", "S3_BUCKET"]),
                prefix: getenv("GCS_PREFIX").unwrap_or_default().trim().to_string(),
                endpoint: first_non_empty(&getenv, &["GCS_ENDPOINT"]),
                credentials_file: first_non_empty(
                    &getenv,
                    &["GOOGLE_APPLICATION_CREDENTIALS", "GCS_CREDENTIALS_FILE"],
                ),
                access_token: getenv("GCS_ACCESS_TOKEN")
                    .unwrap_or_default()
                    .trim()
                    .to_string(),
                metadata_host: getenv("GCE_METADATA_HOST")
                    .unwrap_or_default()
                    .trim()
                    .to_string(),
            })?;
            Ok(Some(Arc::new(store)))
        }
        BACKEND_LOCAL => {
            let root_dir = first_non_empty(
                &getenv,
                &["LOCAL_BLOB_DIR", "PAYLOAD_STORE_DIR", "BLOB_STORE_DIR"],
            );
            let store = LocalPayloadStore::new(&root_dir)?;
            Ok(Some(Arc::new(store)))
        }
        _ => Err(PayloadError::InvalidArgument(format!(
            "unsupported PAYLOAD_STORE_BACKEND {raw_backend:?} (expected minio, s3, gcs, or local)"
        ))),
    }
}

fn first_non_empty<F>(getenv: &F, keys: &[&str]) -> String
where
    F: Fn(&str) -> Option<String>,
{
    for key in keys {
        if let Some(val) = getenv(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
    }
    String::new()
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn map_env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        move |k: &str| map.get(k).cloned()
    }

    #[test]
    fn new_store_from_lookup_env_matrix() {
        // Unset env returns Ok(None) preserving optional payload offload behavior.
        let empty = new_store_from_lookup_env(map_env(&[])).unwrap();
        assert!(empty.is_none());

        // Explicit minio without endpoint fails fast.
        assert!(new_store_from_lookup_env(map_env(&[("PAYLOAD_STORE_BACKEND", "minio")])).is_err());

        // Legacy s3 alias works.
        let s3 = new_store_from_lookup_env(map_env(&[
            ("PAYLOAD_STORE_BACKEND", "s3"),
            ("MINIO_ENDPOINT", "http://127.0.0.1:9000"),
            ("MINIO_BUCKET", "meta-s3"),
            ("MINIO_ACCESS_KEY", "k"),
            ("MINIO_SECRET_KEY", "s"),
        ]))
        .unwrap()
        .unwrap();
        assert_eq!(s3.backend_name(), "s3");

        // GCS backend with S3_BUCKET fallback and BLOB_STORE_BACKEND alias.
        let gcs = new_store_from_lookup_env(map_env(&[
            ("BLOB_STORE_BACKEND", "gcs"),
            ("S3_BUCKET", "my-gcp-project-jj-server-blobs"),
            ("GCS_PREFIX", "jj-meta"),
            ("GCS_ACCESS_TOKEN", "tok"),
        ]))
        .unwrap()
        .unwrap();
        assert_eq!(gcs.backend_name(), "gcs");

        // Local backend with LOCAL_BLOB_DIR.
        let tmp = tempfile::Builder::new()
            .prefix("jjmeta-env-local-")
            .tempdir()
            .unwrap();
        let local_dir = tmp.path().join("local-payloads");
        let local = new_store_from_lookup_env(map_env(&[
            ("PAYLOAD_STORE_BACKEND", "local"),
            ("LOCAL_BLOB_DIR", local_dir.to_str().unwrap()),
        ]))
        .unwrap()
        .unwrap();
        assert_eq!(local.backend_name(), "local");

        // Unsupported backend fails fast.
        assert!(new_store_from_lookup_env(map_env(&[("PAYLOAD_STORE_BACKEND", "azure")])).is_err());
    }
}
