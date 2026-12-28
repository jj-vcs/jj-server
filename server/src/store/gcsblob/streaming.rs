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

//! Cloud Storage `BlobStore` data-plane operations, streaming reads, and EOF verification.
//!
//! # Authority and Crash-Safety Ordering
//! Full-object reads avoid `Range` headers so Cloud Storage returns HTTP 200 OK and validates
//! end-to-end CRC32C checksums. Ranged reads reaching EOF probe one extra byte so oversized
//! objects fail closed with `StoreError::Corruption` rather than silent truncation. Record-checked
//! full, ranged, and streaming reads validate reported object size, bail early on oversized chunks
//! before buffering past expected length, and validate the first non-empty streaming chunk
//! synchronously before returning so `ReplicatedBlobStore` can fail over on local corruption
//! before gRPC response headers are committed.
//!
//! # Concurrency and Merge Invariants
//! Uploads set `if_generation_match(0)` and treat HTTP 412 (`FailedPrecondition`) as
//! idempotent success so concurrent uploads of identical digests avoid overwrite contention.
//! File uploads pass a precomputed CRC32C (`with_known_crc32c`), so it travels in the upload
//! metadata and Cloud Storage refuses a mismatching payload before the object exists; the store
//! reports that refusal as `StoreError::Corruption`, as for the client's own `ChecksumMismatch`.

use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use google_cloud_storage::model_ext::ReadRange;
use google_cloud_storage::stub::Storage as StorageStub;
use tokio::sync::mpsc;

use super::{
    GcsBlobStore, IMMUTABLE_CACHE_CONTROL, is_not_found, is_out_of_range, is_precondition_failed,
    map_gcs_err, parse_content_range_total,
};
use crate::store::{
    BlobRecord, BlobStore, StoreError, StoreResult, expected_range_len, stream_inline_blob,
};

/// Returns `file` rewound, with the CRC32C of all its contents, which must be `size` bytes: a file
/// whose length changed since it was checked fails, rather than upload a shorter or longer payload
/// under the blob's id. The read and hash run in one task on the blocking pool, which stops at its next read once
/// this future is dropped.
pub(super) async fn file_crc32c(
    file: tokio::fs::File,
    path: &Path,
    size: u64,
) -> StoreResult<(tokio::fs::File, u32)> {
    use std::io::{Read, Seek};
    use std::sync::atomic::{AtomicBool, Ordering};

    struct CancelOnDrop(Arc<AtomicBool>);
    impl Drop for CancelOnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    let read_err = |e: std::io::Error| {
        StoreError::Backend(format!(
            "failed to read staged blob {}: {e}",
            path.display()
        ))
    };
    let mut file = file.into_std().await;
    let cancel = CancelOnDrop(Arc::new(AtomicBool::new(false)));
    let cancelled = Arc::clone(&cancel.0);
    let hashed = tokio::task::spawn_blocking(move || -> std::io::Result<_> {
        file.rewind()?;
        let mut crc = 0;
        let mut total = 0u64;
        let mut buf = vec![0; 1 << 20];
        loop {
            if cancelled.load(Ordering::Relaxed) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Interrupted,
                    "the upload was cancelled",
                ));
            }
            let n = match file.read(&mut buf) {
                Ok(n) => n,
                // A signal interrupted the read before it read anything: read again.
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            };
            if n == 0 {
                break;
            }
            crc = crc32c::crc32c_append(crc, &buf[..n]);
            total += n as u64;
            // Grown: no need to read the rest.
            if total > size {
                break;
            }
        }
        file.rewind()?;
        Ok((file, crc, total))
    })
    .await
    .map_err(|e| StoreError::Backend(format!("CRC32C task of {} failed: {e}", path.display())))?;
    let (file, crc, total) = hashed.map_err(read_err)?;
    if total != size {
        return Err(StoreError::Backend(format!(
            "staged blob {} changed while hashing: read {total} bytes, expected {size}",
            path.display()
        )));
    }
    Ok((tokio::fs::File::from_std(file), crc))
}

/// Opens the staged file at `path` for its upload, with the CRC32C of its contents: its length
/// must be `size`, when it is opened and still when it has been hashed (see [`file_crc32c`]).
pub(super) async fn open_staged_file(
    path: &Path,
    size: u64,
) -> StoreResult<(tokio::fs::File, u32)> {
    let file = tokio::fs::File::open(path).await.map_err(|e| {
        StoreError::Backend(format!(
            "failed to open staged blob {}: {e}",
            path.display()
        ))
    })?;
    let actual_size = file
        .metadata()
        .await
        .map_err(|e| {
            StoreError::Backend(format!(
                "failed to stat staged blob {}: {e}",
                path.display()
            ))
        })?
        .len();
    if actual_size != size {
        return Err(StoreError::Backend(format!(
            "staged blob {} has {actual_size} bytes, expected {size}",
            path.display()
        )));
    }
    #[cfg(test)]
    if let Ok(len) = RESIZE_AFTER_SIZE_CHECK.try_with(|len| *len) {
        std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .and_then(|file| file.set_len(len))
            .unwrap();
    }
    file_crc32c(file, path, size).await
}

#[cfg(test)]
tokio::task_local! {
    /// XORed into the CRC32C a file upload sends, so a test can make Cloud Storage refuse it.
    pub(super) static CRC32C_FLIP: u32;
    /// The length a staged file is truncated or grown to right after its size was checked, so a
    /// test can change it before it is hashed.
    pub(super) static RESIZE_AFTER_SIZE_CHECK: u64;
}

/// Whether `err` is Cloud Storage refusing an upload whose payload does not match the CRC32C sent
/// with it: an HTTP 400 that says so ("Provided CRC32C ... doesn't match calculated CRC32C ...").
/// Other 400s, such as a requester-pays bucket without a user project or a malformed CRC32C, are
/// not.
pub(super) fn is_crc32c_refusal(err: &google_cloud_gax::error::Error) -> bool {
    const PHRASE: &str = "doesn't match calculated CRC32C";
    const NEEDLE: &[u8] = PHRASE.as_bytes();
    err.http_status_code() == Some(400)
        && (err
            .status()
            .is_some_and(|status| status.message.contains(PHRASE))
            || err
                .http_payload()
                .is_some_and(|payload| payload.windows(NEEDLE.len()).any(|w| w == NEEDLE)))
}

/// The CRC32C to send with a file upload: `crc32c`, or in a test the one `CRC32C_FLIP` makes.
fn sent_crc32c(crc32c: u32) -> u32 {
    #[cfg(test)]
    if let Ok(flip) = CRC32C_FLIP.try_with(|flip| *flip) {
        return crc32c ^ flip;
    }
    crc32c
}

fn check_reported_object_size(
    blob_id: &[u8],
    reported_size: i64,
    expected_total_size: u64,
) -> StoreResult<()> {
    // `google-cloud-storage` defaults `ObjectHighlights.size` to 0 when
    // `x-goog-stored-content-length` is omitted, so only negative or non-zero mismatches fail
    // here; 0-byte truncated objects are caught by body length / first-chunk checks.
    if reported_size < 0 || (reported_size > 0 && reported_size as u64 != expected_total_size) {
        return Err(StoreError::Corruption(format!(
            "blob {} has reported size {reported_size} in Cloud Storage, expected {expected_total_size} bytes",
            hex::encode(blob_id)
        )));
    }
    Ok(())
}

async fn send_stream_chunk(tx: &mpsc::Sender<StoreResult<Bytes>>, chunk: Bytes) -> bool {
    let mut pos = 0usize;
    while pos < chunk.len() {
        let end = (pos + jj_server_common::FILE_STREAM_CHUNK_SIZE).min(chunk.len());
        if tx.send(Ok(chunk.slice(pos..end))).await.is_err() {
            return false;
        }
        pos = end;
    }
    true
}

impl<S> GcsBlobStore<S>
where
    S: StorageStub + 'static,
{
    async fn has_byte_at(&self, key: &str, byte_index: u64) -> StoreResult<Option<bool>> {
        let mut reader = match self
            .probe_object_request(key)
            .set_read_range(ReadRange::segment(byte_index, 1))
            .send()
            .await
        {
            Ok(r) => r,
            Err(err) if is_not_found(&err) => return Ok(None),
            Err(err) if is_out_of_range(&err) => return Ok(Some(false)),
            Err(err) => return Err(map_gcs_err(err)),
        };
        let mut found = false;
        while let Some(chunk) = reader.next().await.transpose().map_err(map_gcs_err)? {
            if !chunk.is_empty() {
                found = true;
            }
        }
        Ok(Some(found))
    }

    async fn read_full_checked(
        &self,
        blob_id: &[u8],
        expected_total_size: Option<u64>,
    ) -> StoreResult<Option<Bytes>> {
        let key = Self::object_key(blob_id)?;
        let mut reader = match self.read_object_request(key).send().await {
            Ok(r) => r,
            Err(err) if is_not_found(&err) => return Ok(None),
            Err(err) => return Err(map_gcs_err(err)),
        };
        if let Some(expected_total) = expected_total_size {
            check_reported_object_size(blob_id, reader.object().size, expected_total)?;
        }

        let mut buf = BytesMut::new();
        while let Some(chunk) = reader.next().await.transpose().map_err(map_gcs_err)? {
            if chunk.is_empty() {
                continue;
            }
            if let Some(expected_total) = expected_total_size
                && chunk.len() as u64 > expected_total - buf.len() as u64
            {
                let received = (buf.len() as u64).saturating_add(chunk.len() as u64);
                return Err(StoreError::Corruption(format!(
                    "blob {} oversized in Cloud Storage: expected {expected_total} bytes, received at least {received} bytes",
                    hex::encode(blob_id)
                )));
            }
            buf.extend_from_slice(&chunk);
        }
        if let Some(expected_total) = expected_total_size
            && buf.len() as u64 != expected_total
        {
            return Err(StoreError::Corruption(format!(
                "blob {} has {} bytes in Cloud Storage, expected {expected_total} bytes",
                hex::encode(blob_id),
                buf.len()
            )));
        }
        Ok(Some(buf.freeze()))
    }

    async fn read_range_checked(
        &self,
        blob_id: &[u8],
        offset: u64,
        length: Option<u64>,
        expected_total_size: Option<u64>,
    ) -> StoreResult<Option<Bytes>> {
        if offset == 0 && matches!(length, None | Some(0)) {
            return self.read_full_checked(blob_id, expected_total_size).await;
        }

        let key = Self::object_key(blob_id)?;
        if offset > i64::MAX as u64 {
            return if self.has_blob(blob_id).await? {
                Err(StoreError::OutOfRange(format!(
                    "requested read at offset {offset} exceeds maximum Cloud Storage object offset"
                )))
            } else {
                Ok(None)
            };
        }
        // The client builds the inclusive header `bytes=offset-(offset+length-1)` in i64
        // arithmetic, so read to the end when the requested span reaches past i64::MAX.
        let range = match length {
            Some(max_len) if max_len > 0 && offset.saturating_add(max_len) <= i64::MAX as u64 => {
                ReadRange::segment(offset, max_len)
            }
            _ => ReadRange::offset(offset),
        };

        let mut reader = match self
            .read_object_request(&key)
            .set_read_range(range)
            .send()
            .await
        {
            Ok(r) => r,
            Err(err) if is_not_found(&err) => return Ok(None),
            // HTTP Range requests return 416 / OutOfRange whenever `offset >= total_len`,
            // including `offset == total_len` (which backend.proto defines as an empty read)
            // and 0-byte objects at `offset == 0`.
            Err(err) if is_out_of_range(&err) => {
                if let Some(expected_total) = expected_total_size
                    && offset < expected_total
                {
                    return Err(StoreError::Corruption(format!(
                        "blob {} truncated in Cloud Storage at offset {offset} (expected {expected_total} bytes): {err}",
                        hex::encode(blob_id)
                    )));
                }
                if offset == 0 {
                    return Ok(Some(Bytes::new()));
                }
                if let Some(total_len) = parse_content_range_total(&err) {
                    return if offset == total_len {
                        Ok(Some(Bytes::new()))
                    } else {
                        Err(StoreError::OutOfRange(format!(
                            "requested read at offset {offset}, file size is {total_len}"
                        )))
                    };
                }
                return match self.has_byte_at(&key, offset - 1).await? {
                    Some(true) => Ok(Some(Bytes::new())),
                    Some(false) => Err(map_gcs_err(err)),
                    None => Ok(None),
                };
            }
            Err(err) => return Err(map_gcs_err(err)),
        };

        if let Some(expected_total) = expected_total_size {
            check_reported_object_size(blob_id, reader.object().size, expected_total)?;
        }

        let max_expected =
            expected_total_size.map(|total| expected_range_len(total, offset, length));
        let mut buf = BytesMut::new();
        while let Some(chunk) = reader.next().await.transpose().map_err(map_gcs_err)? {
            if chunk.is_empty() {
                continue;
            }
            if let Some(expected_len) = max_expected
                && chunk.len() as u64 > expected_len - buf.len() as u64
            {
                let received = (buf.len() as u64).saturating_add(chunk.len() as u64);
                return Err(StoreError::Corruption(format!(
                    "blob {} oversized in Cloud Storage at offset {offset}: expected {expected_len} bytes, received at least {received} bytes",
                    hex::encode(blob_id)
                )));
            }
            buf.extend_from_slice(&chunk);
        }
        Ok(Some(buf.freeze()))
    }

    /// Verifies that the backing object exists and has exact length `content_size`.
    ///
    /// Returns `Ok(None)` when the object is missing, `Ok(Some(()))` when the object ends
    /// exactly at `content_size`, and `Err(StoreError::Corruption(_))` when the object is
    /// truncated or has extra trailing bytes.
    pub(super) async fn verify_exact_eof(
        &self,
        blob_id: &[u8],
        key: &str,
        content_size: u64,
    ) -> StoreResult<Option<()>> {
        if content_size == 0 {
            let mut reader = match self
                .probe_object_request(key)
                .set_read_range(ReadRange::segment(0, 1))
                .send()
                .await
            {
                Ok(r) => r,
                Err(err) if is_not_found(&err) => return Ok(None),
                // A 0-byte object exists but has no byte at offset 0.
                Err(err) if is_out_of_range(&err) => return Ok(Some(())),
                Err(err) => return Err(map_gcs_err(err)),
            };
            check_reported_object_size(blob_id, reader.object().size, 0)?;
            while let Some(chunk) = reader.next().await.transpose().map_err(map_gcs_err)? {
                if !chunk.is_empty() {
                    return Err(StoreError::Corruption(format!(
                        "blob {} oversized in Cloud Storage: expected 0 bytes, found trailing bytes past EOF",
                        hex::encode(blob_id)
                    )));
                }
            }
            return Ok(Some(()));
        }

        // Probe the 2-byte window `[content_size - 1, content_size]`:
        // - 404 => missing (`Ok(None)`)
        // - 416 / 0 bytes => truncated (`Corruption`)
        // - 1 byte => exact EOF (`Ok(Some(()))`)
        // - 2+ bytes => oversized (`Corruption`)
        let probe_start = content_size - 1;
        let bounded = probe_start.saturating_add(2) <= i64::MAX as u64;
        let range = if bounded {
            ReadRange::segment(probe_start, 2)
        } else {
            ReadRange::offset(probe_start)
        };
        let mut reader = match self
            .probe_object_request(key)
            .set_read_range(range)
            .send()
            .await
        {
            Ok(r) => r,
            Err(err) if is_not_found(&err) => return Ok(None),
            Err(err) if is_out_of_range(&err) => {
                return Err(StoreError::Corruption(format!(
                    "blob {} truncated in Cloud Storage before expected EOF {content_size}: {err}",
                    hex::encode(blob_id)
                )));
            }
            Err(err) => return Err(map_gcs_err(err)),
        };
        check_reported_object_size(blob_id, reader.object().size, content_size)?;

        let mut probed = 0usize;
        while let Some(chunk) = reader.next().await.transpose().map_err(map_gcs_err)? {
            probed = probed.saturating_add(chunk.len());
            if probed > 1 {
                break;
            }
        }
        match probed {
            1 => Ok(Some(())),
            0 => Err(StoreError::Corruption(format!(
                "blob {} truncated in Cloud Storage before expected EOF {content_size}",
                hex::encode(blob_id)
            ))),
            _ => Err(StoreError::Corruption(format!(
                "blob {} oversized in Cloud Storage: expected {content_size} bytes, found trailing bytes past EOF",
                hex::encode(blob_id)
            ))),
        }
    }
}

#[async_trait]
impl<S> BlobStore for GcsBlobStore<S>
where
    S: StorageStub + 'static,
{
    fn location_id(&self) -> &str {
        &self.location_uri
    }

    fn max_blob_size_bytes(&self) -> Option<u64> {
        // `put_blob_from_file` streams directly from disk via `send_unbuffered()`, avoiding
        // the default in-memory 256 MiB fallback cap.
        None
    }

    async fn put_blob(&self, blob_id: &[u8], data: Bytes) -> StoreResult<()> {
        let key = Self::object_key(blob_id)?;
        crate::resilience::run_with_rpc_deadline("Cloud Storage write", async {
            let res = self
                .client
                .write_object(&self.bucket_resource, key, data)
                .set_if_generation_match(0)
                .set_cache_control(IMMUTABLE_CACHE_CONTROL)
                .set_content_type("application/octet-stream")
                .send_buffered()
                .await;

            match res {
                Ok(_) => Ok(()),
                // Object already exists with identical content-addressed digest.
                Err(err) if is_precondition_failed(&err) => Ok(()),
                Err(err) => Err(map_gcs_err(err)),
            }
        })
        .await
    }

    async fn put_blob_from_file(
        &self,
        blob_id: &[u8],
        temp_path: &Path,
        size: u64,
    ) -> StoreResult<()> {
        let key = Self::object_key(blob_id)?;
        crate::resilience::run_with_rpc_deadline("Cloud Storage file write", async {
            // Sent with the upload, so Cloud Storage refuses a payload that does not match it
            // before the object exists. Without it, an upload under the client's resumable
            // threshold sends the CRC32C as a trailing multipart part, which fake-gcs-server
            // stores as object data (jj-vcs/jj-server#110). Larger uploads read the file
            // twice either way: the client precomputes their CRC32C itself.
            let (file, crc32c) = open_staged_file(temp_path, size).await?;
            let res = self
                .client
                .write_object(&self.bucket_resource, key, file)
                .with_known_crc32c(sent_crc32c(crc32c))
                .set_if_generation_match(0)
                .set_cache_control(IMMUTABLE_CACHE_CONTROL)
                .set_content_type("application/octet-stream")
                .send_unbuffered()
                .await;

            match res {
                Ok(_) => Ok(()),
                // Object already exists with identical content-addressed digest.
                Err(err) if is_precondition_failed(&err) => Ok(()),
                // With the CRC32C in the upload, Cloud Storage refuses a payload that does not
                // match it with HTTP 400. Without it, the client found the mismatch itself
                // (`ChecksumMismatch`), which is `Corruption` too.
                Err(err) if is_crc32c_refusal(&err) => {
                    Err(StoreError::Corruption(format!(
                        "Cloud Storage refused blob {}: its CRC32C 0x{crc32c:08x} does not match the uploaded bytes: {err}",
                        hex::encode(blob_id)
                    )))
                }
                Err(err) => Err(map_gcs_err(err)),
            }
        })
        .await
    }

    async fn get_blob(&self, blob_id: &[u8]) -> StoreResult<Option<Bytes>> {
        crate::resilience::run_with_rpc_deadline(
            "Cloud Storage read",
            self.read_full_checked(blob_id, None),
        )
        .await
    }

    async fn get_blob_range(
        &self,
        blob_id: &[u8],
        offset: u64,
        length: Option<u64>,
    ) -> StoreResult<Option<Bytes>> {
        crate::resilience::run_with_rpc_deadline(
            "Cloud Storage range read",
            self.read_range_checked(blob_id, offset, length, None),
        )
        .await
    }

    async fn get_blob_range_with_record(
        &self,
        record: &BlobRecord,
        offset: u64,
        length: Option<u64>,
    ) -> StoreResult<Option<Bytes>> {
        if offset > record.content_size {
            return Err(StoreError::OutOfRange(format!(
                "requested read at offset {offset}, file size is {}",
                record.content_size
            )));
        }
        crate::resilience::run_with_rpc_deadline("Cloud Storage range read", async {
            let key = Self::object_key(&record.blob_id)?;
            if offset == record.content_size {
                return match self
                    .verify_exact_eof(&record.blob_id, &key, record.content_size)
                    .await?
                {
                    Some(()) => Ok(Some(Bytes::new())),
                    None => Ok(None),
                };
            }

            let remaining = record.content_size - offset;
            let expected_len = expected_range_len(record.content_size, offset, length);
            // Full-object reads avoid Range requests so Cloud Storage returns HTTP 200 OK and the
            // client validates the object's CRC32C checksum automatically.
            if offset == 0 && expected_len == record.content_size {
                return self
                    .read_full_checked(&record.blob_id, Some(record.content_size))
                    .await;
            }

            // Probe +1 byte whenever reading through EOF so oversized objects are detected rather
            // than silently truncated to `remaining`, adding zero extra wire bytes on healthy objects.
            let probe_eof = expected_len == remaining;
            let req_len = if probe_eof {
                if offset.saturating_add(remaining) < i64::MAX as u64 {
                    Some(remaining + 1)
                } else {
                    None
                }
            } else {
                Some(expected_len)
            };
            let bytes = match self
                .read_range_checked(&record.blob_id, offset, req_len, Some(record.content_size))
                .await
            {
                Ok(Some(bytes)) => bytes,
                Ok(None) => return Ok(None),
                Err(StoreError::OutOfRange(msg)) => {
                    return Err(StoreError::Corruption(format!(
                        "blob {} truncated in Cloud Storage at offset {offset} (expected {} bytes): {msg}",
                        hex::encode(&record.blob_id),
                        record.content_size
                    )));
                }
                Err(err) => return Err(err),
            };
            if bytes.len() as u64 != expected_len {
                return Err(StoreError::Corruption(format!(
                    "blob {} length mismatch in Cloud Storage at offset {offset}: expected {expected_len} bytes, got {} bytes",
                    hex::encode(&record.blob_id),
                    bytes.len()
                )));
            }
            Ok(Some(bytes))
        })
        .await
    }

    async fn get_blob_range_stream(
        self: Arc<Self>,
        record: BlobRecord,
        offset: u64,
        length: Option<u64>,
    ) -> StoreResult<Option<mpsc::Receiver<StoreResult<Bytes>>>> {
        if offset > record.content_size {
            return Err(StoreError::OutOfRange(format!(
                "requested read at offset {offset}, file size is {}",
                record.content_size
            )));
        }
        if let Some(inline) = record.inline_content {
            return stream_inline_blob(
                &record.blob_id,
                record.content_size,
                inline,
                offset,
                length,
            );
        }

        let key = Self::object_key(&record.blob_id)?;
        if offset == record.content_size {
            return crate::resilience::run_with_rpc_deadline("Cloud Storage EOF check", async {
                match self
                    .verify_exact_eof(&record.blob_id, &key, record.content_size)
                    .await?
                {
                    Some(()) => {
                        let (_tx, rx) = mpsc::channel(1);
                        Ok(Some(rx))
                    }
                    None => Ok(None),
                }
            })
            .await;
        }

        let remaining = record.content_size - offset;
        let expected_len = expected_range_len(record.content_size, offset, length);
        debug_assert!(expected_len > 0);
        let is_full_read = offset == 0 && expected_len == record.content_size;
        let blob_id_hex = hex::encode(&record.blob_id);

        let initial = crate::resilience::run_with_rpc_deadline(
            "Cloud Storage stream open",
            async {
                let mut req = self.read_object_request(&key);
                if !is_full_read {
                    // Probe +1 byte whenever streaming through EOF so oversized objects surface as
                    // Corruption without adding extra wire bytes on healthy objects.
                    let probe_eof = offset.saturating_add(expected_len) == record.content_size;
                    let range = if probe_eof {
                        if offset.saturating_add(remaining) < i64::MAX as u64 {
                            ReadRange::segment(offset, remaining + 1)
                        } else {
                            ReadRange::offset(offset)
                        }
                    } else if offset.saturating_add(expected_len) <= i64::MAX as u64 {
                        ReadRange::segment(offset, expected_len)
                    } else {
                        ReadRange::offset(offset)
                    };
                    req = req.set_read_range(range);
                }

                let mut reader = match req.send().await {
                    Ok(r) => r,
                    Err(err) if is_not_found(&err) => return Ok(None),
                    Err(err) if is_out_of_range(&err) => {
                        return Err(StoreError::Corruption(format!(
                            "blob {} truncated in Cloud Storage at offset {offset} (expected {} bytes): {err}",
                            hex::encode(&record.blob_id),
                            record.content_size
                        )));
                    }
                    Err(err) => return Err(map_gcs_err(err)),
                };

                check_reported_object_size(
                    &record.blob_id,
                    reader.object().size,
                    record.content_size,
                )?;

                // Validate the first non-empty chunk before returning `Ok(Some(rx))` so 0-byte
                // truncated objects, immediate stream errors, and single-chunk overflows fail
                // synchronously and allow `ReplicatedBlobStore` to fail over to peers before
                // response headers are committed.
                let first_chunk = loop {
                    match reader.next().await {
                        Some(Ok(chunk)) if chunk.is_empty() => continue,
                        Some(Ok(chunk)) => break chunk,
                        Some(Err(err)) => return Err(map_gcs_err(err)),
                        None => {
                            return Err(StoreError::Corruption(format!(
                                "blob {blob_id_hex} truncated in Cloud Storage at offset {offset}: expected {expected_len} bytes, got 0 bytes"
                            )));
                        }
                    }
                };
                let first_len = first_chunk.len() as u64;
                if first_len > expected_len {
                    return Err(StoreError::Corruption(format!(
                        "blob {blob_id_hex} oversized in Cloud Storage at offset {offset}: expected {expected_len} bytes, received at least {first_len} bytes"
                    )));
                }
                Ok(Some((reader, first_chunk, first_len)))
            },
        )
        .await?;

        let Some((mut reader, first_chunk, first_len)) = initial else {
            return Ok(None);
        };

        let (tx, rx) = mpsc::channel(8);
        crate::resilience::spawn_blob_stream_producer(
            "Cloud Storage blob stream",
            tx,
            move |tx| async move {
                if !send_stream_chunk(&tx, first_chunk).await {
                    return;
                }
                let mut received = first_len;
                // Always drain until `reader.next()` returns `None` so full HTTP 200 streams execute
                // end-of-stream CRC32C verification and trailing bytes past `expected_len` are caught.
                while let Some(item) = reader.next().await {
                    let chunk = match item {
                        Ok(c) => c,
                        Err(err) => {
                            let _ = tx.send(Err(map_gcs_err(err))).await;
                            return;
                        }
                    };
                    if chunk.is_empty() {
                        continue;
                    }
                    let next_received = received.saturating_add(chunk.len() as u64);
                    if next_received > expected_len {
                        let _ = tx
                            .send(Err(StoreError::Corruption(format!(
                                "blob {blob_id_hex} oversized in Cloud Storage at offset {offset}: expected {expected_len} bytes, received at least {next_received} bytes"
                            ))))
                            .await;
                        return;
                    }
                    if !send_stream_chunk(&tx, chunk).await {
                        return;
                    }
                    received = next_received;
                }
                if received != expected_len {
                    let _ = tx
                        .send(Err(StoreError::Corruption(format!(
                            "blob {blob_id_hex} truncated in Cloud Storage at offset {offset}: expected {expected_len} bytes, got {received} bytes"
                        ))))
                        .await;
                }
            },
        );

        Ok(Some(rx))
    }

    async fn has_blob(&self, blob_id: &[u8]) -> StoreResult<bool> {
        let key = Self::object_key(blob_id)?;
        crate::resilience::run_with_rpc_deadline("Cloud Storage stat", async {
            match self
                .probe_object_request(key)
                .set_read_range(ReadRange::segment(0, 1))
                .send()
                .await
            {
                Ok(mut reader) => {
                    // Drain the 1-byte body so HTTP/1.1 keep-alive connections return cleanly to the
                    // pool instead of being dropped mid-stream.
                    while let Some(Ok(_)) = reader.next().await {}
                    Ok(true)
                }
                Err(err) if is_not_found(&err) => Ok(false),
                // A 0-byte object exists but has no byte at offset 0.
                Err(err) if is_out_of_range(&err) => Ok(true),
                Err(err) => Err(map_gcs_err(err)),
            }
        })
        .await
    }
}
