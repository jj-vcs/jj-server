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

use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::{Stream, StreamExt as _};

use crate::config::{BlobStoreBackendKind, ServerConfig};
use crate::error_util::{StoreError, StoreResult};
use crate::store::gcs::{GcsBlobClient, GcsConfig};
use crate::store::local_blob::LocalDiskBlobStore;
use crate::store::s3::{resolve_s3_credentials, resolve_s3_region, S3BlobClient};

/// Boxed asynchronous stream of byte chunks used for O(1 MiB) streaming blob uploads.
pub type BlobByteStream = Pin<Box<dyn Stream<Item = StoreResult<Bytes>> + Send + 'static>>;

/// Object listing entry returned by [`BlobStore::list_prefix`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlobObjectMeta {
    pub key: String,
    pub size: u64,
    pub etag: Option<String>,
}

/// Validates that `key` is a safe, relative, traversal-free blob object path.
///
/// Rejects empty keys, leading or trailing `/`, `..`, `//`, `\`, NUL (`\0`), CR/LF, and bare `.`
/// path segments.
pub fn validate_blob_key_path(key: &str) -> StoreResult<()> {
    if key.is_empty() {
        return Err(StoreError::InvalidArgument("empty blob key".into()));
    }
    if key.starts_with('/') || key.ends_with('/') {
        return Err(StoreError::InvalidArgument(format!(
            "blob key {key:?} must not start or end with '/'"
        )));
    }
    if key.contains("..")
        || key.contains("//")
        || key.contains('\\')
        || key.contains('\0')
        || key.contains('\r')
        || key.contains('\n')
    {
        return Err(StoreError::InvalidArgument(format!(
            "blob key {key:?} contains illegal path sequence"
        )));
    }
    if key.split('/').any(|seg| seg == ".") {
        return Err(StoreError::InvalidArgument(format!(
            "blob key {key:?} contains illegal '.' segment"
        )));
    }
    Ok(())
}

/// Validates a relative prefix passed to [`BlobStore::list_prefix`].
///
/// Allows a single trailing `/` (for example `"uploads/proj/<upload_key>/"`) and enforces the same
/// traversal and control-character constraints as [`validate_blob_key_path`].
pub fn validate_blob_prefix(prefix: &str) -> StoreResult<()> {
    if prefix.is_empty() || prefix == "/" {
        return Err(StoreError::InvalidArgument("empty blob prefix".into()));
    }
    let core = prefix.strip_suffix('/').unwrap_or(prefix);
    validate_blob_key_path(core).map_err(|_| {
        StoreError::InvalidArgument(format!(
            "blob prefix {prefix:?} contains illegal path sequence"
        ))
    })
}

/// Slices `content` according to `ReadBlob` / [`BlobStore::get_object_range`] semantics.
///
/// - `length == 0` reads from `offset` through EOF.
/// - `offset >= total_size` (including empty `0`-byte objects) returns `(Bytes::new(),
///   total_size)`.
pub fn slice_blob_range(content: Bytes, offset: u64, length: u64) -> (Bytes, u64) {
    let total_size = content.len() as u64;
    if offset >= total_size {
        return (Bytes::new(), total_size);
    }
    let start = offset as usize;
    let end = if length == 0 {
        content.len()
    } else {
        offset.saturating_add(length).min(total_size) as usize
    };
    (content.slice(start..end), total_size)
}

/// Content-addressed blob storage abstraction compiled into the single `jj-server` binary.
///
/// Supports:
/// - `minio` / `s3` (default): MinIO / S3 HTTP API client (`S3BlobClient`).
/// - `local`: Local filesystem sharded store (`LocalDiskBlobStore`) with atomic temp+fsync+rename
///   writes.
/// - `gcs`: Google Cloud Storage JSON/REST API client (`GcsBlobClient`) with O(1 MiB) streaming
///   resumable uploads.
#[async_trait]
pub trait BlobStore: Send + Sync {
    /// Stores `content` under `key` with its expected 32-byte content SHA-256 digest.
    ///
    /// Implementations must be idempotent for content-addressed keys and must never expose
    /// partially written objects to concurrent readers.
    async fn put_object(&self, key: &str, content: Bytes, sha256: &[u8; 32]) -> StoreResult<()>;

    /// Streams an object of exact declared `content_len` and content `sha256` into `key` without
    /// buffering the entire payload in memory.
    ///
    /// Both `S3BlobClient` and `LocalDiskBlobStore` override this method with O(1 MiB) streaming
    /// writes.
    async fn put_object_stream(
        &self,
        key: &str,
        content_len: u64,
        sha256: &[u8; 32],
        mut stream: BlobByteStream,
    ) -> StoreResult<()> {
        validate_blob_key_path(key)?;
        let cap = usize::try_from(content_len).map_err(|_| {
            StoreError::InvalidArgument(format!(
                "stream length {content_len} exceeds addressable memory"
            ))
        })?;
        let mut buf = Vec::with_capacity(cap);
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            let next_len = (buf.len() as u64).saturating_add(chunk.len() as u64);
            if next_len > content_len {
                return Err(StoreError::InvalidArgument(format!(
                    "stream for {key:?} exceeded declared size {content_len}"
                )));
            }
            buf.extend_from_slice(&chunk);
        }
        if buf.len() as u64 != content_len {
            return Err(StoreError::InvalidArgument(format!(
                "stream for {key:?} ended at {} != declared size {content_len}",
                buf.len()
            )));
        }
        self.put_object(key, Bytes::from(buf), sha256).await
    }

    /// Downloads the blob stored at `key`, returning `Ok(None)` if absent.
    async fn get_object(&self, key: &str) -> StoreResult<Option<Bytes>>;

    /// Downloads the blob stored at `key`, optionally enforcing an `If-Match` ETag precondition.
    ///
    /// Backends supporting ETags return `Err(StoreError::InvalidArgument)` on concurrent mismatch
    /// (HTTP 412).
    async fn get_object_if_match(
        &self,
        key: &str,
        expected_etag: Option<&str>,
    ) -> StoreResult<Option<Bytes>> {
        let _ = expected_etag;
        self.get_object(key).await
    }

    /// Reads up to `length` bytes starting at `offset` (or through EOF when `length == 0`),
    /// returning `Ok(Some((bytes, total_size)))` when `key` exists or `Ok(None)` when absent.
    ///
    /// - Empty `0`-byte objects return `Ok(Some((Bytes::new(), 0)))`.
    /// - `offset >= total_size` returns `Ok(Some((Bytes::new(), total_size)))`.
    async fn get_object_range(
        &self,
        key: &str,
        offset: u64,
        length: u64,
    ) -> StoreResult<Option<(Bytes, u64)>>;

    /// Probes existence of `key` without fetching its payload bytes.
    async fn head_object(&self, key: &str) -> StoreResult<bool>;

    /// Deletes the object at `key` idempotently (succeeds when `key` is already absent).
    async fn delete_object(&self, key: &str) -> StoreResult<()>;

    /// Lists all objects whose keys begin with `prefix`, sorted lexicographically by key.
    async fn list_prefix(&self, prefix: &str) -> StoreResult<Vec<BlobObjectMeta>>;

    /// Lists up to `limit` objects whose keys begin with `prefix`, sorted lexicographically by
    /// key.
    async fn list_prefix_with_limit(
        &self,
        prefix: &str,
        limit: usize,
    ) -> StoreResult<Vec<BlobObjectMeta>> {
        validate_blob_prefix(prefix)?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut items = self.list_prefix(prefix).await?;
        items.truncate(limit);
        Ok(items)
    }

    /// Returns the backend driver identifier (`"s3"` or `"local"`).
    fn backend_name(&self) -> &'static str;
}

/// Builds the configured `BlobStore` driver from `ServerConfig`.
///
/// Defaults to `BlobStoreBackendKind::S3` (`S3BlobClient`) so MinIO S3 remains unchanged for
/// demo and GKE deployments unless `--blob-store-backend=local` / `BLOB_STORE_BACKEND=local`
/// is explicitly configured.
pub fn build_blob_store(config: &ServerConfig) -> StoreResult<Arc<dyn BlobStore>> {
    match config.blob_store_backend {
        BlobStoreBackendKind::S3 => {
            let region = resolve_s3_region(Some(&config.blob_store_region))?;
            let (access_key, secret_key) =
                resolve_s3_credentials(&config.minio_access_key, &config.minio_secret_key);
            if access_key.trim().is_empty() || secret_key.trim().is_empty() {
                return Err(StoreError::InvalidArgument(
                    "MINIO_ACCESS_KEY/MINIO_SECRET_KEY (or --minio-access-key/--minio-secret-key or AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY) must be non-empty when blob_store_backend=minio"
                        .into(),
                ));
            }
            let client = S3BlobClient::with_region(
                &config.blob_store_endpoint,
                &config.blob_store_bucket,
                access_key,
                secret_key,
                region,
            )?;
            Ok(Arc::new(client))
        }
        BlobStoreBackendKind::Local => {
            let dir = config.effective_local_blob_dir().ok_or_else(|| {
                StoreError::InvalidArgument(
                    "BLOB_STORE_DIR (--blob-store-dir or LOCAL_BLOB_DIR) is required when blob_store_backend=local"
                        .into(),
                )
            })?;
            let local = LocalDiskBlobStore::new(dir)?;
            Ok(Arc::new(local))
        }
        BlobStoreBackendKind::Gcs => {
            let bucket = config.effective_gcs_bucket().ok_or_else(|| {
                StoreError::InvalidArgument(
                    "GCS_BUCKET (--gcs-bucket or S3_BUCKET) is required when blob_store_backend=gcs"
                        .into(),
                )
            })?;
            let client = GcsBlobClient::new(GcsConfig {
                bucket,
                prefix: config.gcs_prefix.clone(),
                endpoint: config.gcs_endpoint.clone(),
                credentials_file: config.gcs_credentials_file.clone(),
                access_token: config.gcs_access_token.clone(),
            })?;
            Ok(Arc::new(client))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_blob_key_path_accepts_canonical_keys() {
        for valid in [
            "blobs/ab/cd/abcdef0123456789",
            "uploads/demo-workload/0123456789abcdef0123456789abcdef/_meta",
            "uploads/demo.proj_1/0123456789abcdef0123456789abcdef/00000000000000000000",
            "uploads/_keys/0123456789abcdef0123456789abcdef",
            "single",
            "a.b/c_d/e-f",
        ] {
            assert!(
                validate_blob_key_path(valid).is_ok(),
                "expected valid blob key {valid:?}"
            );
        }
    }

    #[test]
    fn validate_blob_key_path_rejects_unsafe_paths() {
        for invalid in [
            "",
            "/",
            "/blobs/ab/cd",
            "blobs/ab/cd/",
            "..",
            "../escape",
            "blobs/../escape",
            "blobs/..",
            "blobs/a..b/cd",
            "blobs//ab",
            "blobs/ab//cd",
            "blobs\\ab\\cd",
            "blobs/ab\0cd",
            "blobs/ab\rcd",
            "blobs/ab\ncd",
            ".",
            "./blobs",
            "blobs/./ab",
            "blobs/.",
        ] {
            assert!(
                matches!(
                    validate_blob_key_path(invalid),
                    Err(StoreError::InvalidArgument(_))
                ),
                "expected InvalidArgument for {invalid:?}"
            );
        }
    }

    #[test]
    fn validate_blob_prefix_handles_trailing_slash_and_rejects_traversal() {
        assert!(validate_blob_prefix("uploads/proj/0123456789abcdef0123456789abcdef/").is_ok());
        assert!(validate_blob_prefix("uploads/proj/0123").is_ok());
        for invalid in [
            "",
            "/",
            "//",
            "/uploads/",
            "uploads//",
            "uploads/../x/",
            "uploads/a\\b/",
            "uploads/a\0b/",
            "uploads/./",
        ] {
            assert!(
                matches!(
                    validate_blob_prefix(invalid),
                    Err(StoreError::InvalidArgument(_))
                ),
                "expected InvalidArgument for prefix {invalid:?}"
            );
        }
    }

    #[test]
    fn slice_blob_range_covers_full_partial_eof_and_empty() {
        let data = Bytes::from_static(b"0123456789");
        assert_eq!(slice_blob_range(data.clone(), 0, 0), (data.clone(), 10));
        assert_eq!(
            slice_blob_range(data.clone(), 4, 0),
            (Bytes::from_static(b"456789"), 10)
        );
        assert_eq!(
            slice_blob_range(data.clone(), 2, 5),
            (Bytes::from_static(b"23456"), 10)
        );
        assert_eq!(
            slice_blob_range(data.clone(), 8, 50),
            (Bytes::from_static(b"89"), 10)
        );
        assert_eq!(slice_blob_range(data.clone(), 10, 5), (Bytes::new(), 10));
        assert_eq!(
            slice_blob_range(data.clone(), u64::MAX, u64::MAX),
            (Bytes::new(), 10)
        );
        assert_eq!(slice_blob_range(Bytes::new(), 0, 0), (Bytes::new(), 0));
        assert_eq!(slice_blob_range(Bytes::new(), 0, 1024), (Bytes::new(), 0));
    }

    #[test]
    fn build_blob_store_validates_gcs_config_and_constructs_client() {
        let missing_bucket = ServerConfig {
            blob_store_backend: BlobStoreBackendKind::Gcs,
            gcs_bucket: None,
            ..ServerConfig::default()
        };
        if std::env::var("S3_BUCKET")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .is_none()
        {
            assert!(matches!(
                build_blob_store(&missing_bucket).err(),
                Some(StoreError::InvalidArgument(_))
            ));
        }

        let valid_gcs = ServerConfig {
            blob_store_backend: BlobStoreBackendKind::Gcs,
            gcs_bucket: Some("my-gcp-project-jj-server-blobs".to_string()),
            gcs_prefix: Some("blobs-test".to_string()),
            gcs_access_token: Some("test-token".to_string()),
            ..ServerConfig::default()
        };
        let store = build_blob_store(&valid_gcs).expect("construct GCS blob store");
        assert_eq!(store.backend_name(), "gcs");
    }

    #[test]
    fn build_blob_store_requires_non_empty_minio_credentials() {
        let env_has_s3_creds = [
            "MINIO_ACCESS_KEY",
            "MINIO_SECRET_KEY",
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
        ]
        .iter()
        .any(|k| std::env::var(k).ok().is_some_and(|v| !v.trim().is_empty()));

        if !env_has_s3_creds {
            let missing_both = ServerConfig {
                blob_store_backend: BlobStoreBackendKind::S3,
                minio_access_key: String::new(),
                minio_secret_key: String::new(),
                ..ServerConfig::default()
            };
            assert!(matches!(
                build_blob_store(&missing_both).err(),
                Some(StoreError::InvalidArgument(_))
            ));
        }

        let missing_secret = ServerConfig {
            blob_store_backend: BlobStoreBackendKind::S3,
            minio_access_key: "test-access-key".to_string(),
            minio_secret_key: String::new(),
            ..ServerConfig::default()
        };
        assert!(matches!(
            build_blob_store(&missing_secret).err(),
            Some(StoreError::InvalidArgument(_))
        ));

        let valid_s3 = ServerConfig {
            blob_store_backend: BlobStoreBackendKind::S3,
            minio_access_key: "test-access-key".to_string(),
            minio_secret_key: "test-secret-key".to_string(),
            ..ServerConfig::default()
        };
        let store = build_blob_store(&valid_s3).expect("construct MinIO/S3 blob store");
        assert_eq!(store.backend_name(), "s3");
    }
}
