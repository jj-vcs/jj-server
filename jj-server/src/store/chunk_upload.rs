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
use std::time::Duration;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::stream::{self, StreamExt as _};
use parking_lot::Mutex;
use rand::rngs::OsRng;
use rand::RngCore as _;
use serde::{Deserialize, Serialize};
use sha1::Sha1;
use sha2::{Digest as _, Sha256};

use crate::error_util::{StoreError, StoreResult};
use crate::hash_utils::compute_content_sha256;
use crate::store::blob_store::{BlobByteStream, BlobStore};
use crate::store::s3::blob_object_key;
use crate::traits::ProjectFormat;

/// Maximum payload bytes accepted by a single chunk write (1 MiB).
pub const MAX_UPLOAD_CHUNK_BYTES: usize = 1 << 20;
/// Maximum number of staged chunks allowed per upload session (matches S3's 10,000-part limit).
pub const MAX_UPLOAD_CHUNKS: usize = 10_000;
/// Maximum `_meta` JSON payload size read from object storage (64 KiB).
pub const MAX_UPLOAD_META_BYTES: usize = 64 * 1024;
/// Fixed zero-padded decimal width of staged chunk keys (`%020d`).
pub const CHUNK_OFFSET_DIGITS: usize = 20;
/// Exact character length of a 128-bit lowercase hex `upload_key`.
pub const UPLOAD_KEY_HEX_LEN: usize = 32;
/// Maximum allowed `project_id` length.
pub const MAX_PROJECT_ID_LEN: usize = 128;
/// Best-effort timeout bounding post-`finalize` and `abort` staging cleanup.
pub const CLEANUP_TIMEOUT: Duration = Duration::from_secs(15);

const CLEANUP_CONCURRENCY: usize = 16;

/// Validates `project_id` as safe for staging object keys and authorization checks.
///
/// Requires a leading ASCII alphanumeric character so valid project IDs are strictly disjoint from
/// the `uploads/_keys/` ownership marker namespace.
pub fn validate_project_id(project_id: &str) -> StoreResult<()> {
    if project_id.is_empty() {
        return Err(StoreError::InvalidArgument("empty project_id".into()));
    }
    if project_id.len() > MAX_PROJECT_ID_LEN {
        return Err(StoreError::InvalidArgument(format!(
            "project_id exceeds {MAX_PROJECT_ID_LEN} characters"
        )));
    }
    if project_id.contains("..") {
        return Err(StoreError::InvalidArgument(format!(
            "project_id {project_id:?} contains path traversal sequence"
        )));
    }
    for (idx, b) in project_id.bytes().enumerate() {
        let is_alnum = b.is_ascii_alphanumeric();
        let is_punct = matches!(b, b'-' | b'_' | b'.');
        if idx == 0 && !is_alnum {
            return Err(StoreError::InvalidArgument(format!(
                "project_id {project_id:?} must start with an ASCII alphanumeric character"
            )));
        }
        if !is_alnum && !is_punct {
            return Err(StoreError::InvalidArgument(format!(
                "project_id {project_id:?} contains illegal character {:?}",
                b as char
            )));
        }
    }
    Ok(())
}

/// Validates that `upload_key` is a 128-bit lowercase hex string (`[0-9a-f]{32}`).
pub fn validate_upload_key(upload_key: &str) -> StoreResult<()> {
    if upload_key.len() != UPLOAD_KEY_HEX_LEN {
        return Err(StoreError::InvalidArgument(format!(
            "upload_key must be {UPLOAD_KEY_HEX_LEN} lowercase hex characters"
        )));
    }
    if !upload_key
        .bytes()
        .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(StoreError::InvalidArgument(
            "upload_key must contain only lowercase hexadecimal characters".into(),
        ));
    }
    Ok(())
}

/// Formats the staging prefix `uploads/<project_id>/<upload_key>/`.
pub fn upload_prefix(project_id: &str, upload_key: &str) -> String {
    format!("uploads/{project_id}/{upload_key}/")
}

/// Formats the session metadata key `uploads/<project_id>/<upload_key>/_meta`.
pub fn upload_meta_key(project_id: &str, upload_key: &str) -> String {
    format!("uploads/{project_id}/{upload_key}/_meta")
}

/// Formats the cross-project ownership marker key `uploads/_keys/<upload_key>`.
///
/// Disjoint from all valid `project_id`s (which must start with `[a-zA-Z0-9]`), allowing any
/// stateless replica to distinguish cross-project access (`PermissionDenied`) from a nonexistent
/// upload session (`NotFound`) while sharing the `uploads/` bucket lifecycle prefix.
pub fn upload_owner_index_key(upload_key: &str) -> String {
    format!("uploads/_keys/{upload_key}")
}

/// Formats a zero-padded 20-digit decimal chunk offset (`%020d`).
pub fn format_chunk_offset(offset: u64) -> String {
    format!("{offset:020}")
}

/// Formats the staged chunk object key `uploads/<project_id>/<upload_key>/%020d`.
pub fn upload_chunk_key(project_id: &str, upload_key: &str, offset: u64) -> String {
    format!("uploads/{project_id}/{upload_key}/{offset:020}")
}

/// Parses a fixed 20-digit zero-padded decimal chunk name (`%020d`) into its `u64` byte offset.
pub fn parse_chunk_offset(name: &str) -> StoreResult<u64> {
    if name.len() != CHUNK_OFFSET_DIGITS {
        return Err(StoreError::InvalidArgument(format!(
            "invalid chunk object name {name:?}"
        )));
    }
    if !name.bytes().all(|b| b.is_ascii_digit()) {
        return Err(StoreError::InvalidArgument(format!(
            "non-digit in chunk object name {name:?}"
        )));
    }
    name.parse::<u64>()
        .map_err(|e| StoreError::InvalidArgument(format!("parse chunk offset {name:?}: {e}")))
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct UploadMeta {
    project_id: String,
    actor_sub: String,
    created_at: DateTime<Utc>,
}

/// Descriptor for a single staged chunk object discovered during finalization.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StagedChunk {
    pub key: String,
    pub offset: u64,
    pub size: u64,
    pub etag: Option<String>,
}

/// Validates that `chunks` (sorted ascending by `offset`) cover `[0, total_size)` contiguously
/// with zero gaps, zero overlaps, per-chunk size `<= MAX_UPLOAD_CHUNK_BYTES`, and total size
/// `<= i64::MAX`.
pub fn validate_contiguous_chunks(chunks: &[StagedChunk]) -> StoreResult<u64> {
    if chunks.len() > MAX_UPLOAD_CHUNKS {
        return Err(StoreError::InvalidArgument(format!(
            "staged chunk count {} exceeds maximum {MAX_UPLOAD_CHUNKS}",
            chunks.len()
        )));
    }
    let max_total = i64::MAX as u64;
    let mut total_size: u64 = 0;
    for ch in chunks {
        if ch.size > MAX_UPLOAD_CHUNK_BYTES as u64 {
            return Err(StoreError::InvalidArgument(format!(
                "staged chunk {:?} size {} exceeds maximum {MAX_UPLOAD_CHUNK_BYTES} bytes",
                ch.key, ch.size
            )));
        }
        if ch.offset != total_size {
            return Err(StoreError::InvalidArgument(format!(
                "non-contiguous chunk at offset {} (expected {total_size})",
                ch.offset
            )));
        }
        let next = ch
            .size
            .checked_add(total_size)
            .filter(|&sum| sum <= max_total)
            .ok_or_else(|| StoreError::InvalidArgument("upload exceeds max blob size".into()))?;
        total_size = next;
    }
    Ok(total_size)
}

/// Completed chunked file upload returned by [`ChunkUploadStore::finalize`].
///
/// - When `size_bytes <= inline_threshold`, `inline_bytes` holds the verified payload and
///   `blob_key` is `None`.
/// - When `size_bytes > inline_threshold`, `blob_key` holds `Some("blobs/{aa}/{bb}/{sha256_hex}")`
///   already committed to `BlobStore`, and `inline_bytes` is `None`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FinalizedUpload {
    pub object_id: Vec<u8>,
    pub sha256: [u8; 32],
    pub blob_key: Option<String>,
    pub size_bytes: u64,
    pub inline_bytes: Option<Bytes>,
}

enum GitBlobHasher {
    Sha1(Sha1),
    Sha256(Sha256),
}

impl GitBlobHasher {
    fn new(format: ProjectFormat, total_size: u64) -> Self {
        let header = format!("blob {total_size}\0");
        match format {
            ProjectFormat::Sha1 => {
                let mut h = Sha1::new();
                h.update(header.as_bytes());
                Self::Sha1(h)
            }
            ProjectFormat::Sha256 => {
                let mut h = Sha256::new();
                h.update(header.as_bytes());
                Self::Sha256(h)
            }
        }
    }

    fn update(&mut self, data: &[u8]) {
        match self {
            Self::Sha1(h) => h.update(data),
            Self::Sha256(h) => h.update(data),
        }
    }

    fn finalize(self) -> Vec<u8> {
        match self {
            Self::Sha1(h) => h.finalize().to_vec(),
            Self::Sha256(h) => h.finalize().to_vec(),
        }
    }
}

fn finalize_sha256(hasher: Sha256) -> [u8; 32] {
    let digest = hasher.finalize();
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

fn clone_store_error(err: &StoreError) -> StoreError {
    match err {
        StoreError::NotFound(m) => StoreError::NotFound(m.clone()),
        StoreError::InvalidArgument(m) => StoreError::InvalidArgument(m.clone()),
        StoreError::FailedPrecondition(m) => StoreError::FailedPrecondition(m.clone()),
        StoreError::AlreadyExists(m) => StoreError::AlreadyExists(m.clone()),
        StoreError::ResourceExhausted(m) => StoreError::ResourceExhausted(m.clone()),
        StoreError::PermissionDenied(m) => StoreError::PermissionDenied(m.clone()),
        StoreError::Unauthenticated(m) => StoreError::Unauthenticated(m.clone()),
        StoreError::DeadlineExceeded(m) => StoreError::DeadlineExceeded(m.clone()),
        StoreError::SerializationConflict(m) => StoreError::SerializationConflict(m.clone()),
        StoreError::Internal(m) => StoreError::Internal(m.clone()),
    }
}

struct Pass2StreamState {
    blobs: Arc<dyn BlobStore>,
    chunks: Vec<StagedChunk>,
    next_idx: usize,
    total_size: u64,
    hashed_bytes: u64,
    git_hasher: Option<GitBlobHasher>,
    sha256_hasher: Option<Sha256>,
    expected_oid: Vec<u8>,
    expected_sha256: [u8; 32],
    err_slot: Arc<Mutex<Option<StoreError>>>,
    done: bool,
}

impl Pass2StreamState {
    fn fail(&mut self, err: StoreError) -> StoreError {
        self.done = true;
        *self.err_slot.lock() = Some(clone_store_error(&err));
        err
    }
}

/// Builds a strictly O(1 MiB) streaming Pass-2 reader over `chunks` that fetches one chunk at a
/// time (with ETag `If-Match` where supported) and holds back the final non-empty chunk until both
/// the Git OID and content SHA-256 match Pass 1. Any concurrent mutation, truncation, or ETag
/// mismatch aborts the upload before all `total_size` bytes are transmitted.
fn make_pass2_verifying_stream(
    blobs: Arc<dyn BlobStore>,
    chunks: Vec<StagedChunk>,
    format: ProjectFormat,
    total_size: u64,
    expected_oid: Vec<u8>,
    expected_sha256: [u8; 32],
    err_slot: Arc<Mutex<Option<StoreError>>>,
) -> BlobByteStream {
    let initial = Pass2StreamState {
        blobs,
        chunks,
        next_idx: 0,
        total_size,
        hashed_bytes: 0,
        git_hasher: Some(GitBlobHasher::new(format, total_size)),
        sha256_hasher: Some(Sha256::new()),
        expected_oid,
        expected_sha256,
        err_slot,
        done: false,
    };

    Box::pin(stream::unfold(initial, |mut state| async move {
        if state.done {
            return None;
        }
        while state.next_idx < state.chunks.len() {
            let ch = state.chunks[state.next_idx].clone();
            state.next_idx += 1;

            let bytes = match state
                .blobs
                .get_object_if_match(&ch.key, ch.etag.as_deref())
                .await
            {
                Ok(Some(b)) => b,
                Ok(None) => {
                    let err = state.fail(StoreError::NotFound(format!(
                        "staged chunk {:?} disappeared during finalize",
                        ch.key
                    )));
                    return Some((Err(err), state));
                }
                Err(e) => {
                    let err = state.fail(e);
                    return Some((Err(err), state));
                }
            };

            if bytes.len() as u64 != ch.size {
                let err = state.fail(StoreError::InvalidArgument(format!(
                    "staged chunk {:?} size changed during finalize: got {}, expected {}",
                    ch.key,
                    bytes.len(),
                    ch.size
                )));
                return Some((Err(err), state));
            }

            let next_hashed = match state.hashed_bytes.checked_add(bytes.len() as u64) {
                Some(n) if n <= state.total_size => n,
                _ => {
                    let err = state.fail(StoreError::InvalidArgument(format!(
                        "pass-2 stream exceeded declared size {}",
                        state.total_size
                    )));
                    return Some((Err(err), state));
                }
            };
            state.hashed_bytes = next_hashed;

            if let Some(ref mut gh) = state.git_hasher {
                gh.update(&bytes);
            }
            if let Some(ref mut sh) = state.sha256_hasher {
                sh.update(&bytes);
            }

            if bytes.is_empty() {
                continue;
            }

            if state.hashed_bytes < state.total_size {
                return Some((Ok(bytes), state));
            }

            // Final non-empty chunk reached: confirm any trailing 0-byte chunk did not grow, then
            // verify both cryptographic digests BEFORE yielding the final chunk.
            while state.next_idx < state.chunks.len() {
                let tail_ch = state.chunks[state.next_idx].clone();
                state.next_idx += 1;
                match state
                    .blobs
                    .get_object_if_match(&tail_ch.key, tail_ch.etag.as_deref())
                    .await
                {
                    Ok(Some(extra)) if extra.is_empty() => {}
                    Ok(Some(_)) => {
                        let err = state.fail(StoreError::InvalidArgument(format!(
                            "pass-2 trailing chunk {:?} grew beyond declared size {}",
                            tail_ch.key, state.total_size
                        )));
                        return Some((Err(err), state));
                    }
                    Ok(None) => {
                        let err = state.fail(StoreError::NotFound(format!(
                            "staged chunk {:?} disappeared during finalize",
                            tail_ch.key
                        )));
                        return Some((Err(err), state));
                    }
                    Err(e) => {
                        let err = state.fail(e);
                        return Some((Err(err), state));
                    }
                }
            }

            let Some(gh) = state.git_hasher.take() else {
                let err = state.fail(StoreError::Internal("missing pass-2 git hasher".into()));
                return Some((Err(err), state));
            };
            let Some(sh) = state.sha256_hasher.take() else {
                let err = state.fail(StoreError::Internal("missing pass-2 sha256 hasher".into()));
                return Some((Err(err), state));
            };
            let actual_oid = gh.finalize();
            let actual_sha256 = finalize_sha256(sh);
            if actual_oid != state.expected_oid || actual_sha256 != state.expected_sha256 {
                let err = state.fail(StoreError::InvalidArgument(
                    "pass-2 content modified during finalize: hash mismatch".into(),
                ));
                return Some((Err(err), state));
            }

            state.done = true;
            return Some((Ok(bytes), state));
        }

        if state.hashed_bytes != state.total_size {
            let err = state.fail(StoreError::InvalidArgument(format!(
                "pass-2 stream ended early at {}/{} bytes",
                state.hashed_bytes, state.total_size
            )));
            return Some((Err(err), state));
        }
        None
    }))
}

/// Stateless 2-pass chunked upload store backed by any [`BlobStore`] (`S3BlobClient` or
/// `LocalDiskBlobStore`).
///
/// Stages uploads under `uploads/<project_id>/<upload_key>/%020d` with `_meta` JSON
/// (`project_id`, `actor_sub`, `created_at`) and an ownership marker at
/// `uploads/_keys/<upload_key>` so any `jj-server` replica can initiate, accept out-of-order
/// idempotent chunks, finalize via O(1 MiB) 2-pass streaming into `blobs/{aa}/{bb}/{sha256_hex}`,
/// or abort sessions while distinguishing wrong-project access (`PermissionDenied`) from missing
/// sessions (`NotFound`).
#[derive(Clone)]
pub struct ChunkUploadStore {
    blobs: Arc<dyn BlobStore>,
}

impl ChunkUploadStore {
    pub fn new(blobs: Arc<dyn BlobStore>) -> Self {
        Self { blobs }
    }

    pub fn blobs(&self) -> &Arc<dyn BlobStore> {
        &self.blobs
    }

    /// Mints a 128-bit lowercase hex `upload_key` and persists `uploads/_keys/<upload_key>` and
    /// `uploads/<project_id>/<upload_key>/_meta` JSON binding the session to `(project_id,
    /// actor_sub)`.
    pub async fn initiate(&self, project_id: &str, actor_sub: &str) -> StoreResult<String> {
        validate_project_id(project_id)?;

        let mut raw = [0u8; 16];
        OsRng.fill_bytes(&mut raw);
        let upload_key = hex::encode(raw);

        let meta = UploadMeta {
            project_id: project_id.to_string(),
            actor_sub: actor_sub.to_string(),
            created_at: Utc::now(),
        };
        let meta_vec = serde_json::to_vec(&meta)
            .map_err(|e| StoreError::Internal(format!("serialize chunk upload metadata: {e}")))?;
        let meta_sha = compute_content_sha256(&meta_vec);
        let meta_bytes = Bytes::from(meta_vec);

        let idx_key = upload_owner_index_key(&upload_key);
        self.blobs
            .put_object(&idx_key, meta_bytes.clone(), &meta_sha)
            .await?;

        let meta_key = upload_meta_key(project_id, &upload_key);
        if let Err(err) = self
            .blobs
            .put_object(&meta_key, meta_bytes, &meta_sha)
            .await
        {
            let _ = tokio::time::timeout(CLEANUP_TIMEOUT, self.blobs.delete_object(&idx_key)).await;
            return Err(err);
        }

        Ok(upload_key)
    }

    async fn verify_ownership(
        &self,
        project_id: &str,
        actor_sub: &str,
        upload_key: &str,
    ) -> StoreResult<UploadMeta> {
        let meta_key = upload_meta_key(project_id, upload_key);
        let bounded_read = (MAX_UPLOAD_META_BYTES + 1) as u64;
        let Some((data, total_size)) = self
            .blobs
            .get_object_range(&meta_key, 0, bounded_read)
            .await?
        else {
            // `_meta` was absent under `project_id`; probe `uploads/_keys/<upload_key>` so
            // cross-project requests return `PermissionDenied` rather than `NotFound`.
            let idx_key = upload_owner_index_key(upload_key);
            if self.blobs.head_object(&idx_key).await? {
                return Err(StoreError::PermissionDenied(format!(
                    "upload key {upload_key:?} is not owned by project {project_id:?}"
                )));
            }
            return Err(StoreError::NotFound(format!(
                "upload session {upload_key:?} not found"
            )));
        };

        if data.len() > MAX_UPLOAD_META_BYTES || total_size > MAX_UPLOAD_META_BYTES as u64 {
            return Err(StoreError::InvalidArgument(format!(
                "upload metadata exceeds {MAX_UPLOAD_META_BYTES} bytes"
            )));
        }

        let meta: UploadMeta = serde_json::from_slice(&data).map_err(|e| {
            StoreError::Internal(format!("corrupt upload metadata at {meta_key:?}: {e}"))
        })?;
        if meta.project_id != project_id || meta.actor_sub != actor_sub {
            return Err(StoreError::PermissionDenied(format!(
                "upload session {upload_key:?} is not owned by caller in project {project_id:?}"
            )));
        }
        Ok(meta)
    }

    /// Verifies session ownership and idempotently writes `data` (`<= 1 MiB`) at
    /// `uploads/<project_id>/<upload_key>/%020d`.
    pub async fn write_chunk(
        &self,
        project_id: &str,
        actor_sub: &str,
        upload_key: &str,
        offset: u64,
        data: Bytes,
    ) -> StoreResult<()> {
        validate_project_id(project_id)?;
        validate_upload_key(upload_key)?;

        if data.len() > MAX_UPLOAD_CHUNK_BYTES {
            return Err(StoreError::InvalidArgument(format!(
                "chunk size {} exceeds maximum {MAX_UPLOAD_CHUNK_BYTES} bytes",
                data.len()
            )));
        }
        if data.is_empty() && offset != 0 {
            return Err(StoreError::InvalidArgument(
                "empty chunk is only allowed at offset 0".into(),
            ));
        }
        let max_size = i64::MAX as u64;
        if offset > max_size {
            return Err(StoreError::InvalidArgument(format!(
                "chunk offset {offset} exceeds max blob size"
            )));
        }
        let chunk_len = data.len() as u64;
        match offset.checked_add(chunk_len) {
            Some(end) if end <= max_size => {}
            _ => {
                return Err(StoreError::InvalidArgument(format!(
                    "chunk offset {offset} + length {chunk_len} overflows max blob size"
                )));
            }
        }

        self.verify_ownership(project_id, actor_sub, upload_key)
            .await?;

        let chunk_key = upload_chunk_key(project_id, upload_key, offset);
        let sha256 = compute_content_sha256(&data);
        self.blobs.put_object(&chunk_key, data, &sha256).await
    }

    async fn list_staged_chunks(
        &self,
        project_id: &str,
        upload_key: &str,
    ) -> StoreResult<(Vec<StagedChunk>, bool)> {
        let prefix = upload_prefix(project_id, upload_key);
        // Fetch at most MAX_UPLOAD_CHUNKS + _meta + 1 sentinel so oversized sessions fail fast.
        let entries = self
            .blobs
            .list_prefix_with_limit(&prefix, MAX_UPLOAD_CHUNKS + 2)
            .await?;

        let mut chunks = Vec::new();
        let mut saw_meta = false;
        for entry in entries {
            let Some(rel) = entry.key.strip_prefix(&prefix) else {
                return Err(StoreError::Internal(format!(
                    "listed key {:?} does not match expected prefix {prefix:?}",
                    entry.key
                )));
            };
            if rel == "_meta" {
                saw_meta = true;
                continue;
            }
            let offset = parse_chunk_offset(rel)?;
            if chunks.len() >= MAX_UPLOAD_CHUNKS {
                return Err(StoreError::InvalidArgument(format!(
                    "staged chunk count exceeds maximum {MAX_UPLOAD_CHUNKS}"
                )));
            }
            chunks.push(StagedChunk {
                key: entry.key,
                offset,
                size: entry.size,
                etag: entry.etag,
            });
        }

        chunks.sort_by_key(|c| c.offset);
        Ok((chunks, saw_meta))
    }

    async fn delete_chunks_best_effort(&self, chunks: &[StagedChunk]) {
        if chunks.is_empty() {
            return;
        }
        let blobs = self.blobs.clone();
        let keys: Vec<String> = chunks.iter().map(|c| c.key.clone()).collect();
        stream::iter(keys)
            .for_each_concurrent(CLEANUP_CONCURRENCY, move |key| {
                let blobs = blobs.clone();
                async move {
                    if let Err(err) = blobs.delete_object(&key).await {
                        tracing::warn!(%key, %err, "best-effort staged chunk cleanup failed");
                    }
                }
            })
            .await;
    }

    async fn cleanup_session_best_effort(
        &self,
        project_id: &str,
        upload_key: &str,
        chunks: &[StagedChunk],
    ) {
        let idx_key = upload_owner_index_key(upload_key);
        let meta_key = upload_meta_key(project_id, upload_key);
        let res = tokio::time::timeout(CLEANUP_TIMEOUT, async {
            // Delete `uploads/_keys/<upload_key>` before `_meta` so concurrent cross-project
            // probes immediately stop resolving the upload key as owned by another project.
            if let Err(err) = self.blobs.delete_object(&idx_key).await {
                tracing::warn!(key = %idx_key, %err, "best-effort upload key marker cleanup failed");
            }
            if let Err(err) = self.blobs.delete_object(&meta_key).await {
                tracing::warn!(key = %meta_key, %err, "best-effort upload _meta cleanup failed");
            }
            self.delete_chunks_best_effort(chunks).await;
        })
        .await;
        if res.is_err() {
            tracing::warn!(
                %project_id,
                %upload_key,
                timeout_secs = CLEANUP_TIMEOUT.as_secs(),
                "best-effort chunk upload cleanup timed out"
            );
        }
    }

    /// Verifies session ownership and contiguous zero-gap chunks, executes a streaming O(1 MiB)
    /// 2-pass Git SHA-1/SHA-256 + content SHA-256 verification and placement into either
    /// `inline_bytes` (`size_bytes <= inline_threshold`) or `blobs/{aa}/{bb}/{sha256_hex}`, and
    /// cleans up staging objects best-effort within [`CLEANUP_TIMEOUT`] (15s).
    pub async fn finalize(
        &self,
        project_id: &str,
        actor_sub: &str,
        upload_key: &str,
        format: ProjectFormat,
        inline_threshold: u64,
        expected_id: Option<&[u8]>,
    ) -> StoreResult<FinalizedUpload> {
        validate_project_id(project_id)?;
        validate_upload_key(upload_key)?;

        let expected_non_empty = expected_id.filter(|id| !id.is_empty());
        if let Some(exp) = expected_non_empty {
            let expected_len = format.id_len();
            if exp.len() != expected_len {
                return Err(StoreError::InvalidArgument(format!(
                    "expected_id length {} != {expected_len}",
                    exp.len()
                )));
            }
            if exp.iter().all(|&b| b == 0) {
                return Err(StoreError::InvalidArgument(
                    "expected_id must not be all-zero".into(),
                ));
            }
        }

        self.verify_ownership(project_id, actor_sub, upload_key)
            .await?;

        let (chunks, saw_meta) = self.list_staged_chunks(project_id, upload_key).await?;
        if !saw_meta {
            return Err(StoreError::NotFound(format!(
                "upload session {upload_key:?} not found"
            )));
        }

        let total_size = validate_contiguous_chunks(&chunks)?;

        // Pass 1: stream chunks one at a time (O(1 MiB) RAM) to compute both the Git blob OID and
        // raw content SHA-256 digest.
        let mut git_hasher = GitBlobHasher::new(format, total_size);
        let mut sha256_hasher = Sha256::new();
        let mut hashed: u64 = 0;
        for ch in &chunks {
            let bytes = self
                .blobs
                .get_object_if_match(&ch.key, ch.etag.as_deref())
                .await?
                .ok_or_else(|| {
                    StoreError::NotFound(format!(
                        "staged chunk {:?} disappeared during finalize pass 1",
                        ch.key
                    ))
                })?;
            if bytes.len() as u64 != ch.size {
                return Err(StoreError::InvalidArgument(format!(
                    "staged chunk {:?} size mismatch during pass 1: got {}, expected {}",
                    ch.key,
                    bytes.len(),
                    ch.size
                )));
            }
            git_hasher.update(&bytes);
            sha256_hasher.update(&bytes);
            hashed = hashed.checked_add(bytes.len() as u64).ok_or_else(|| {
                StoreError::InvalidArgument("upload byte count overflow during pass 1".into())
            })?;
        }
        if hashed != total_size {
            return Err(StoreError::InvalidArgument(format!(
                "pass-1 byte count {hashed} != expected {total_size}"
            )));
        }

        let object_id = git_hasher.finalize();
        let sha256 = finalize_sha256(sha256_hasher);

        if let Some(exp) = expected_non_empty {
            if object_id.as_slice() != exp {
                return Err(StoreError::InvalidArgument(format!(
                    "blob hash mismatch: expected {}, computed {}",
                    hex::encode(exp),
                    hex::encode(&object_id)
                )));
            }
        }

        // Pass 2: materialize inline payload when <= inline_threshold, otherwise stream O(1 MiB)
        // chunks into canonical `blobs/{aa}/{bb}/{sha256_hex}` while re-verifying both digests
        // before releasing the final chunk.
        let result = if total_size <= inline_threshold {
            let cap = usize::try_from(total_size).map_err(|_| {
                StoreError::InvalidArgument(format!(
                    "inline upload size {total_size} exceeds addressable memory"
                ))
            })?;
            let mut inline = Vec::with_capacity(cap);
            if total_size > 0 {
                let mut gh2 = GitBlobHasher::new(format, total_size);
                let mut sh2 = Sha256::new();
                for ch in &chunks {
                    let bytes = self
                        .blobs
                        .get_object_if_match(&ch.key, ch.etag.as_deref())
                        .await?
                        .ok_or_else(|| {
                            StoreError::NotFound(format!(
                                "staged chunk {:?} disappeared during finalize pass 2",
                                ch.key
                            ))
                        })?;
                    if bytes.len() as u64 != ch.size {
                        return Err(StoreError::InvalidArgument(format!(
                            "staged chunk {:?} size changed during pass 2: got {}, expected {}",
                            ch.key,
                            bytes.len(),
                            ch.size
                        )));
                    }
                    gh2.update(&bytes);
                    sh2.update(&bytes);
                    inline.extend_from_slice(&bytes);
                }
                if gh2.finalize() != object_id || finalize_sha256(sh2) != sha256 {
                    return Err(StoreError::InvalidArgument(
                        "pass-2 content modified during finalize: hash mismatch".into(),
                    ));
                }
            }
            FinalizedUpload {
                object_id,
                sha256,
                blob_key: None,
                size_bytes: total_size,
                inline_bytes: Some(Bytes::from(inline)),
            }
        } else {
            let blob_key = blob_object_key(&sha256);
            if !self.blobs.head_object(&blob_key).await? {
                let err_slot = Arc::new(Mutex::new(None));
                let pass2_stream = make_pass2_verifying_stream(
                    self.blobs.clone(),
                    chunks.clone(),
                    format,
                    total_size,
                    object_id.clone(),
                    sha256,
                    err_slot.clone(),
                );
                if let Err(put_err) = self
                    .blobs
                    .put_object_stream(&blob_key, total_size, &sha256, pass2_stream)
                    .await
                {
                    let captured = err_slot.lock().take();
                    if let Some(stream_err) = captured {
                        return Err(stream_err);
                    }
                    return Err(put_err);
                }
                let captured = err_slot.lock().take();
                if let Some(stream_err) = captured {
                    return Err(stream_err);
                }
            }
            FinalizedUpload {
                object_id,
                sha256,
                blob_key: Some(blob_key),
                size_bytes: total_size,
                inline_bytes: None,
            }
        };

        self.cleanup_session_best_effort(project_id, upload_key, &chunks)
            .await;
        Ok(result)
    }

    /// Verifies session ownership and deletes the marker, metadata, and staged chunks (with a
    /// best-effort 15s cleanup timeout for chunk removal).
    pub async fn abort(
        &self,
        project_id: &str,
        actor_sub: &str,
        upload_key: &str,
    ) -> StoreResult<()> {
        validate_project_id(project_id)?;
        validate_upload_key(upload_key)?;

        self.verify_ownership(project_id, actor_sub, upload_key)
            .await?;

        let chunks = match self.list_staged_chunks(project_id, upload_key).await {
            Ok((c, _)) => c,
            Err(err) => {
                tracing::warn!(
                    %project_id,
                    %upload_key,
                    %err,
                    "listing staged chunks during abort failed; removing session metadata"
                );
                Vec::new()
            }
        };

        let idx_key = upload_owner_index_key(upload_key);
        self.blobs.delete_object(&idx_key).await?;
        let meta_key = upload_meta_key(project_id, upload_key);
        self.blobs.delete_object(&meta_key).await?;

        if !chunks.is_empty() {
            let res =
                tokio::time::timeout(CLEANUP_TIMEOUT, self.delete_chunks_best_effort(&chunks))
                    .await;
            if res.is_err() {
                tracing::warn!(
                    %project_id,
                    %upload_key,
                    timeout_secs = CLEANUP_TIMEOUT.as_secs(),
                    "best-effort abort chunk cleanup timed out"
                );
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::{Path, PathBuf};

    use crate::hash_utils::compute_git_blob_hash_with_format;
    use crate::store::local_blob::LocalDiskBlobStore;

    #[test]
    fn chunk_offset_format_and_parse_round_trip() {
        for off in [0u64, 1, 1024, 1 << 20, i64::MAX as u64, u64::MAX] {
            let formatted = format_chunk_offset(off);
            assert_eq!(formatted.len(), CHUNK_OFFSET_DIGITS);
            assert_eq!(parse_chunk_offset(&formatted).unwrap(), off);
        }
        assert_eq!(format_chunk_offset(0), "00000000000000000000");
        assert_eq!(format_chunk_offset(42), "00000000000000000042");
        assert_eq!(format_chunk_offset(u64::MAX), "18446744073709551615");

        for bad in [
            "",
            "0",
            "0000000000000000000",   // 19 digits
            "000000000000000000000", // 21 digits
            "+0000000000000000001",
            "-0000000000000000001",
            "0000000000000000000a",
            " 0000000000000000000",
            "18446744073709551616", // u64::MAX + 1
            "99999999999999999999",
            "_meta",
        ] {
            assert!(
                matches!(parse_chunk_offset(bad), Err(StoreError::InvalidArgument(_))),
                "expected InvalidArgument for chunk offset {bad:?}"
            );
        }
    }

    #[test]
    fn project_id_upload_key_and_staging_paths() {
        for ok in ["default", "demo-workload", "A1_b.c-2", "0proj"] {
            assert!(
                validate_project_id(ok).is_ok(),
                "expected valid project_id {ok:?}"
            );
        }
        let too_long = "a".repeat(MAX_PROJECT_ID_LEN + 1);
        for bad in [
            "",
            "_keys", // must remain disjoint from uploads/_keys/ marker namespace
            "-proj",
            ".proj",
            "proj..bad",
            "proj/sub",
            "proj\\sub",
            "proj space",
            "proj\0nul",
            too_long.as_str(),
        ] {
            assert!(
                matches!(
                    validate_project_id(bad),
                    Err(StoreError::InvalidArgument(_))
                ),
                "expected InvalidArgument for project_id {bad:?}"
            );
        }

        let valid_key = "0123456789abcdef0123456789abcdef";
        assert!(validate_upload_key(valid_key).is_ok());
        for bad in [
            "",
            "0123456789abcdef",
            "0123456789ABCDEF0123456789ABCDEF", // uppercase disallowed
            "0123456789abcdef0123456789abcdeg", // non-hex
            "0123456789abcdef0123456789abcdef0",
            "../3456789abcdef0123456789abcdef",
        ] {
            assert!(
                matches!(
                    validate_upload_key(bad),
                    Err(StoreError::InvalidArgument(_))
                ),
                "expected InvalidArgument for upload_key {bad:?}"
            );
        }

        assert_eq!(
            upload_prefix("proj", valid_key),
            format!("uploads/proj/{valid_key}/")
        );
        assert_eq!(
            upload_meta_key("proj", valid_key),
            format!("uploads/proj/{valid_key}/_meta")
        );
        assert_eq!(
            upload_owner_index_key(valid_key),
            format!("uploads/_keys/{valid_key}")
        );
        assert_eq!(
            upload_chunk_key("proj", valid_key, 1048576),
            format!("uploads/proj/{valid_key}/00000000000001048576")
        );
    }

    #[test]
    fn validate_contiguous_chunks_detects_gaps_overlaps_and_oversized() {
        assert_eq!(validate_contiguous_chunks(&[]).unwrap(), 0);
        let ok = vec![
            StagedChunk {
                key: "k0".into(),
                offset: 0,
                size: 100,
                etag: None,
            },
            StagedChunk {
                key: "k1".into(),
                offset: 100,
                size: 50,
                etag: None,
            },
        ];
        assert_eq!(validate_contiguous_chunks(&ok).unwrap(), 150);

        // Missing offset 0.
        let bad_start = vec![StagedChunk {
            key: "k1".into(),
            offset: 1,
            size: 10,
            etag: None,
        }];
        assert!(matches!(
            validate_contiguous_chunks(&bad_start),
            Err(StoreError::InvalidArgument(_))
        ));

        // Gap between chunks.
        let gap = vec![
            StagedChunk {
                key: "k0".into(),
                offset: 0,
                size: 100,
                etag: None,
            },
            StagedChunk {
                key: "k1".into(),
                offset: 101,
                size: 50,
                etag: None,
            },
        ];
        assert!(matches!(
            validate_contiguous_chunks(&gap),
            Err(StoreError::InvalidArgument(_))
        ));

        // Overlap between chunks.
        let overlap = vec![
            StagedChunk {
                key: "k0".into(),
                offset: 0,
                size: 100,
                etag: None,
            },
            StagedChunk {
                key: "k1".into(),
                offset: 99,
                size: 50,
                etag: None,
            },
        ];
        assert!(matches!(
            validate_contiguous_chunks(&overlap),
            Err(StoreError::InvalidArgument(_))
        ));

        // Chunk exceeding 1 MiB ceiling.
        let huge = vec![StagedChunk {
            key: "k0".into(),
            offset: 0,
            size: (MAX_UPLOAD_CHUNK_BYTES + 1) as u64,
            etag: None,
        }];
        assert!(matches!(
            validate_contiguous_chunks(&huge),
            Err(StoreError::InvalidArgument(_))
        ));
    }

    #[test]
    fn git_blob_hasher_matches_git_sha1_and_sha256() {
        let empty = GitBlobHasher::new(ProjectFormat::Sha1, 0).finalize();
        assert_eq!(
            hex::encode(empty),
            "e69de29bb2d1d6434b8b29ae775ad8c2e48c5391"
        );

        let mut h1 = GitBlobHasher::new(ProjectFormat::Sha1, 12);
        h1.update(b"hello ");
        h1.update(b"world\n");
        assert_eq!(
            hex::encode(h1.finalize()),
            "3b18e512dba79e4c8300dd08aeb37f8e728b8dad"
        );

        let mut h256 = GitBlobHasher::new(ProjectFormat::Sha256, 12);
        h256.update(b"hello ");
        h256.update(b"world\n");
        assert_eq!(
            h256.finalize(),
            compute_git_blob_hash_with_format(ProjectFormat::Sha256, b"hello world\n")
        );
    }

    fn isolated_tempdir() -> tempfile::TempDir {
        let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let candidate = std::env::temp_dir();
        let base = if candidate.is_absolute() && !candidate.starts_with(&manifest_dir) {
            candidate.join("jj-server-blob-range-tests")
        } else {
            PathBuf::from("/tmp/jj-server-blob-range-tests")
        };
        std::fs::create_dir_all(&base).expect("create test scratch dir");
        tempfile::Builder::new()
            .prefix("chunk-upload-")
            .tempdir_in(&base)
            .expect("create tempdir")
    }

    fn real_repo_payload() -> Bytes {
        let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut raw = Vec::new();
        for rel in [
            "src/store/chunk_upload.rs",
            "src/store/s3.rs",
            "src/store/local_blob.rs",
            "Cargo.toml",
        ] {
            raw.extend_from_slice(&std::fs::read(manifest_dir.join(rel)).expect("read repo file"));
        }
        assert!(raw.len() > 20_000);
        Bytes::from(raw)
    }

    #[tokio::test]
    async fn chunk_upload_stateless_lifecycle_on_real_local_disk_store() {
        let tmp = isolated_tempdir();
        let blobs_a: Arc<dyn BlobStore> =
            Arc::new(LocalDiskBlobStore::new(tmp.path()).expect("local store a"));
        let blobs_b: Arc<dyn BlobStore> =
            Arc::new(LocalDiskBlobStore::new(tmp.path()).expect("local store b"));
        let replica_a = ChunkUploadStore::new(blobs_a.clone());
        let replica_b = ChunkUploadStore::new(blobs_b);

        let payload = real_repo_payload();
        let expected_sha1 = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &payload);
        let expected_sha256_content = compute_content_sha256(&payload);

        // Initiate on replica A.
        let key = replica_a
            .initiate("proj-alpha", "actor/a")
            .await
            .expect("initiate");
        assert!(validate_upload_key(&key).is_ok());

        // Cross-project returns PermissionDenied; unknown key returns NotFound.
        let unknown = "ffffffffffffffffffffffffffffffff";
        assert!(matches!(
            replica_b
                .write_chunk("proj-beta", "actor/a", &key, 0, Bytes::from_static(b"x"))
                .await,
            Err(StoreError::PermissionDenied(_))
        ));
        assert!(matches!(
            replica_b
                .write_chunk(
                    "proj-alpha",
                    "actor/other",
                    &key,
                    0,
                    Bytes::from_static(b"x")
                )
                .await,
            Err(StoreError::PermissionDenied(_))
        ));
        assert!(matches!(
            replica_b
                .write_chunk(
                    "proj-alpha",
                    "actor/a",
                    unknown,
                    0,
                    Bytes::from_static(b"x")
                )
                .await,
            Err(StoreError::NotFound(_))
        ));

        // Validation guards on chunk size and non-zero empty chunk.
        assert!(matches!(
            replica_a
                .write_chunk("proj-alpha", "actor/a", &key, 10, Bytes::new())
                .await,
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(matches!(
            replica_a
                .write_chunk(
                    "proj-alpha",
                    "actor/a",
                    &key,
                    0,
                    Bytes::from(vec![0u8; MAX_UPLOAD_CHUNK_BYTES + 1]),
                )
                .await,
            Err(StoreError::InvalidArgument(_))
        ));

        // Write 3 chunks out of order across replica A and B, leaving a gap first.
        let c1 = payload.len() / 3;
        let c2 = (payload.len() * 2) / 3;
        replica_b
            .write_chunk(
                "proj-alpha",
                "actor/a",
                &key,
                c2 as u64,
                payload.slice(c2..),
            )
            .await
            .expect("chunk 2");
        replica_a
            .write_chunk("proj-alpha", "actor/a", &key, 0, payload.slice(..c1))
            .await
            .expect("chunk 0");

        // Gap prevents finalize without deleting already-staged chunks.
        assert!(matches!(
            replica_b
                .finalize(
                    "proj-alpha",
                    "actor/a",
                    &key,
                    ProjectFormat::Sha1,
                    4096,
                    None
                )
                .await,
            Err(StoreError::InvalidArgument(_))
        ));

        // Fill middle chunk + idempotent re-write of chunk 0.
        replica_b
            .write_chunk(
                "proj-alpha",
                "actor/a",
                &key,
                c1 as u64,
                payload.slice(c1..c2),
            )
            .await
            .expect("chunk 1");
        replica_b
            .write_chunk("proj-alpha", "actor/a", &key, 0, payload.slice(..c1))
            .await
            .expect("idempotent rewrite chunk 0");

        // Reject wrong expected_id and all-zero expected_id before mutating final/staging state.
        let mut wrong_oid = expected_sha1.clone();
        wrong_oid[0] ^= 0xff;
        assert!(matches!(
            replica_a
                .finalize(
                    "proj-alpha",
                    "actor/a",
                    &key,
                    ProjectFormat::Sha1,
                    4096,
                    Some(&wrong_oid),
                )
                .await,
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(matches!(
            replica_a
                .finalize(
                    "proj-alpha",
                    "actor/a",
                    &key,
                    ProjectFormat::Sha1,
                    4096,
                    Some(&[0u8; 20]),
                )
                .await,
            Err(StoreError::InvalidArgument(_))
        ));

        // Finalize on replica B into canonical blobs/{aa}/{bb}/{sha256_hex}.
        let fin = replica_b
            .finalize(
                "proj-alpha",
                "actor/a",
                &key,
                ProjectFormat::Sha1,
                4096,
                Some(&expected_sha1),
            )
            .await
            .expect("finalize spilled");
        assert_eq!(fin.object_id, expected_sha1);
        assert_eq!(fin.sha256, expected_sha256_content);
        assert_eq!(fin.size_bytes, payload.len() as u64);
        assert_eq!(fin.inline_bytes, None);
        let expected_blob_key = blob_object_key(&expected_sha256_content);
        assert_eq!(fin.blob_key.as_deref(), Some(expected_blob_key.as_str()));
        assert_eq!(
            blobs_a.get_object(&expected_blob_key).await.unwrap(),
            Some(payload.clone())
        );

        // Staging objects and _keys marker are cleaned up; both projects now observe NotFound.
        assert!(blobs_a
            .list_prefix(&upload_prefix("proj-alpha", &key))
            .await
            .unwrap()
            .is_empty());
        assert!(!blobs_a
            .head_object(&upload_owner_index_key(&key))
            .await
            .unwrap());
        assert!(matches!(
            replica_a
                .finalize(
                    "proj-beta",
                    "actor/a",
                    &key,
                    ProjectFormat::Sha1,
                    4096,
                    None
                )
                .await,
            Err(StoreError::NotFound(_))
        ));

        // Inline finalize (<= inline_threshold) with SHA-256 project format.
        let small = payload.slice(..512);
        let small_key = replica_a
            .initiate("proj-sha256", "actor/b")
            .await
            .expect("init inline");
        replica_a
            .write_chunk("proj-sha256", "actor/b", &small_key, 0, small.clone())
            .await
            .expect("write inline");
        let inline_fin = replica_b
            .finalize(
                "proj-sha256",
                "actor/b",
                &small_key,
                ProjectFormat::Sha256,
                4096,
                None,
            )
            .await
            .expect("finalize inline");
        assert_eq!(
            inline_fin.object_id,
            compute_git_blob_hash_with_format(ProjectFormat::Sha256, &small)
        );
        assert_eq!(inline_fin.sha256, compute_content_sha256(&small));
        assert_eq!(inline_fin.blob_key, None);
        assert_eq!(inline_fin.inline_bytes, Some(small));

        // Empty 0-byte finalize.
        let empty_key = replica_a
            .initiate("proj-alpha", "actor/a")
            .await
            .expect("init empty");
        let empty_fin = replica_a
            .finalize(
                "proj-alpha",
                "actor/a",
                &empty_key,
                ProjectFormat::Sha1,
                4096,
                None,
            )
            .await
            .expect("finalize empty");
        assert_eq!(
            hex::encode(&empty_fin.object_id),
            "e69de29bb2d1d6434b8b29ae775ad8c2e48c5391"
        );
        assert_eq!(empty_fin.size_bytes, 0);
        assert_eq!(empty_fin.inline_bytes, Some(Bytes::new()));
        assert_eq!(empty_fin.blob_key, None);

        // Abort removes marker, _meta, and staged chunks.
        let abort_key = replica_a
            .initiate("proj-alpha", "actor/a")
            .await
            .expect("init abort");
        replica_a
            .write_chunk(
                "proj-alpha",
                "actor/a",
                &abort_key,
                0,
                payload.slice(..1024),
            )
            .await
            .expect("write abort chunk");
        assert!(matches!(
            replica_b.abort("proj-beta", "actor/a", &abort_key).await,
            Err(StoreError::PermissionDenied(_))
        ));
        replica_b
            .abort("proj-alpha", "actor/a", &abort_key)
            .await
            .expect("abort");
        assert!(matches!(
            replica_a.abort("proj-alpha", "actor/a", &abort_key).await,
            Err(StoreError::NotFound(_))
        ));
        assert!(blobs_a
            .list_prefix(&upload_prefix("proj-alpha", &abort_key))
            .await
            .unwrap()
            .is_empty());

        // Pass-2 hash verification aborts before committing when digest mismatches.
        let tam_key = "uploads/proj-alpha/0123456789abcdef0123456789abcdef/00000000000000000000";
        let tam_chunk = payload.slice(..256);
        let tam_sha = compute_content_sha256(&tam_chunk);
        blobs_a
            .put_object(tam_key, tam_chunk.clone(), &tam_sha)
            .await
            .unwrap();
        let mut wrong_sha = tam_sha;
        wrong_sha[0] ^= 0x01;
        let err_slot = Arc::new(Mutex::new(None));
        let bad_stream = make_pass2_verifying_stream(
            blobs_a.clone(),
            vec![StagedChunk {
                key: tam_key.into(),
                offset: 0,
                size: 256,
                etag: None,
            }],
            ProjectFormat::Sha1,
            256,
            compute_git_blob_hash_with_format(ProjectFormat::Sha1, &tam_chunk),
            wrong_sha,
            err_slot.clone(),
        );
        let tam_dest = blob_object_key(&wrong_sha);
        assert!(matches!(
            blobs_a
                .put_object_stream(&tam_dest, 256, &wrong_sha, bad_stream)
                .await,
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(matches!(
            err_slot.lock().take(),
            Some(StoreError::InvalidArgument(_))
        ));
        assert!(!blobs_a.head_object(&tam_dest).await.unwrap());
        blobs_a.delete_object(tam_key).await.unwrap();
    }
}

/// Real MinIO / S3 stateless `ChunkUploadStore` tests gated behind `TEST_MINIO_ENDPOINT`,
/// `TEST_MINIO_BUCKET`, `TEST_MINIO_ACCESS_KEY`, and `TEST_MINIO_SECRET_KEY`.
#[cfg(test)]
mod live_minio_chunk_tests {
    use super::*;
    use std::path::Path;

    use crate::hash_utils::compute_git_blob_hash_with_format;
    use crate::store::s3::{S3BlobClient, DEFAULT_S3_REGION};

    fn live_minio_blob_store() -> Option<Arc<dyn BlobStore>> {
        let endpoint = std::env::var("TEST_MINIO_ENDPOINT")
            .ok()
            .filter(|s| !s.trim().is_empty())?;
        let bucket = std::env::var("TEST_MINIO_BUCKET")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .expect("TEST_MINIO_BUCKET must be set when TEST_MINIO_ENDPOINT is set");
        let access_key = std::env::var("TEST_MINIO_ACCESS_KEY").unwrap_or_default();
        let secret_key = std::env::var("TEST_MINIO_SECRET_KEY").unwrap_or_default();
        let region = std::env::var("TEST_MINIO_REGION")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_S3_REGION.to_string());
        let client = S3BlobClient::with_region(endpoint, bucket, access_key, secret_key, region)
            .expect("build live MinIO S3BlobClient");
        Some(Arc::new(client))
    }

    fn real_repo_payload() -> Bytes {
        if let Ok(path) = std::env::var("TEST_BLOB_FILE") {
            if !path.trim().is_empty() {
                return Bytes::from(std::fs::read(&path).expect("read TEST_BLOB_FILE"));
            }
        }
        let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut raw = Vec::new();
        for rel in [
            "src/store/chunk_upload.rs",
            "src/store/s3.rs",
            "src/store/local_blob.rs",
            "src/store/blob_store.rs",
        ] {
            raw.extend_from_slice(&std::fs::read(manifest_dir.join(rel)).expect("read repo file"));
        }
        Bytes::from(raw)
    }

    #[tokio::test]
    async fn live_minio_stateless_out_of_order_chunk_finalize_and_isolation() {
        let Some(blobs_a) = live_minio_blob_store() else {
            return;
        };
        let blobs_b = live_minio_blob_store().expect("second replica client");
        let replica_a = ChunkUploadStore::new(blobs_a.clone());
        let replica_b = ChunkUploadStore::new(blobs_b);

        let payload = real_repo_payload();
        let expected_sha1 = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &payload);
        let expected_sha256 = compute_content_sha256(&payload);
        let target_blob_key = blob_object_key(&expected_sha256);
        let existed_before = blobs_a
            .head_object(&target_blob_key)
            .await
            .expect("head before");

        let upload_key = replica_a
            .initiate("live-proj-a", "actor/live-1")
            .await
            .expect("initiate");

        // Cross-project rejection (PermissionDenied) vs nonexistent session (NotFound).
        assert!(matches!(
            replica_b
                .write_chunk(
                    "live-proj-b",
                    "actor/live-1",
                    &upload_key,
                    0,
                    Bytes::from_static(b"x")
                )
                .await,
            Err(StoreError::PermissionDenied(_))
        ));
        assert!(matches!(
            replica_b
                .write_chunk(
                    "live-proj-a",
                    "actor/live-1",
                    "00000000000000000000000000000000",
                    0,
                    Bytes::from_static(b"x"),
                )
                .await,
            Err(StoreError::NotFound(_))
        ));

        // Slice into <= 1 MiB chunks and upload in reverse (out-of-order) across both replicas.
        let step = (payload.len() / 3).clamp(1, MAX_UPLOAD_CHUNK_BYTES);
        let mut ranges = Vec::new();
        let mut off = 0usize;
        while off < payload.len() {
            let end = (off + step).min(payload.len());
            ranges.push((off, end));
            off = end;
        }
        for (idx, &(start, end)) in ranges.iter().enumerate().rev() {
            let target = if idx % 2 == 0 { &replica_a } else { &replica_b };
            target
                .write_chunk(
                    "live-proj-a",
                    "actor/live-1",
                    &upload_key,
                    start as u64,
                    payload.slice(start..end),
                )
                .await
                .expect("write chunk to live MinIO");
        }

        // Finalize via 2-pass streaming into canonical blobs/{aa}/{bb}/{sha256_hex}.
        let finalized = replica_b
            .finalize(
                "live-proj-a",
                "actor/live-1",
                &upload_key,
                ProjectFormat::Sha1,
                0,
                Some(&expected_sha1),
            )
            .await
            .expect("finalize live MinIO chunk upload");
        assert_eq!(finalized.object_id, expected_sha1);
        assert_eq!(finalized.sha256, expected_sha256);
        assert_eq!(finalized.size_bytes, payload.len() as u64);
        let blob_key = finalized.blob_key.expect("expected spilled blob_key");
        assert_eq!(blob_key, blob_object_key(&expected_sha256));

        // Read back full + byte-range slice from live MinIO, verify cleanup, then remove test blob.
        let (got_full, got_total) = blobs_a
            .get_object_range(&blob_key, 0, 0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got_total, payload.len() as u64);
        assert_eq!(got_full, payload);

        let mid_len = (payload.len() / 2).min(4096) as u64;
        let (got_mid, _) = blobs_a
            .get_object_range(&blob_key, 17, mid_len)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got_mid.as_ref(), &payload[17..17 + mid_len as usize]);

        assert!(blobs_a
            .list_prefix(&upload_prefix("live-proj-a", &upload_key))
            .await
            .unwrap()
            .is_empty());
        assert!(!blobs_a
            .head_object(&upload_owner_index_key(&upload_key))
            .await
            .unwrap());

        // Exercise abort against live MinIO.
        let abort_key = replica_a
            .initiate("live-proj-a", "actor/live-1")
            .await
            .expect("initiate abort");
        replica_a
            .write_chunk(
                "live-proj-a",
                "actor/live-1",
                &abort_key,
                0,
                payload.slice(..64),
            )
            .await
            .expect("write abort chunk");
        replica_b
            .abort("live-proj-a", "actor/live-1", &abort_key)
            .await
            .expect("abort");
        assert!(matches!(
            replica_a
                .abort("live-proj-a", "actor/live-1", &abort_key)
                .await,
            Err(StoreError::NotFound(_))
        ));

        if !existed_before {
            blobs_a
                .delete_object(&blob_key)
                .await
                .expect("cleanup finalized test blob");
        }
    }
}
