// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Range-read contract for any `BlobStore`, run by `run_blob_store_contract_tests`, so
//! every backend in that suite gets it. Each case goes through `get_blob_range`,
//! `get_blob_range_with_record` and `get_blob_range_stream`, on an empty blob, a small
//! one, one that spans more than one stream frame, and one that spans more than one read
//! window of the default `get_blob_range_stream`:
//!
//! Blobs of up to 10,000 bytes are read again through records with `inline_content`.
//!
//! - `offset == len` returns empty bytes;
//! - `offset > len` fails with `OutOfRange`, whatever the length;
//! - `length == None` and `length == Some(0)` both read to the end;
//! - a range running past the end returns the shorter remainder, also when
//!   `offset + length` overflows `u64`;
//! - a stream sends frames of 1 to 64 KiB, so an empty range sends none and the larger
//!   blobs take more than one, and a read that fails with `OutOfRange` sends no data first;
//! - a missing blob returns `None` for every range that would succeed on a present one,
//!   which `CompositeStore` reports as data loss. Past the end it may return `None` or
//!   `OutOfRange`: `CompositeStore` rejects those offsets before it calls the store.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use jj_server_common::{FILE_ID_LENGTH, FILE_STREAM_CHUNK_SIZE};

use super::super::{
    BLOB_READ_WINDOW_BYTES, BlobRecord, BlobStore, MetadataStore, StoreError, StoreResult,
};

const WINDOW: usize = BLOB_READ_WINDOW_BYTES as usize;

/// Blob sizes to check: empty, smaller than a frame, a bit over one frame, and a bit over
/// one read window.
const BLOB_LENS: [usize; 4] = [0, 10_000, FILE_STREAM_CHUNK_SIZE + 1_000, WINDOW + 1_000];

/// Blobs up to this size are also read through records that carry their content inline.
const MAX_INLINE_LEN: usize = 10_000;

const MISSING_ID: [u8; FILE_ID_LENGTH] = [0xcd; FILE_ID_LENGTH];

/// The three ways to read a range of a blob.
#[derive(Clone, Copy, Debug)]
enum Read {
    Range,
    RangeWithRecord,
    Stream,
}

const READS: [Read; 3] = [Read::Range, Read::RangeWithRecord, Read::Stream];

fn content(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

/// A record for `blob_id` that names `blobs` as its location, as the shared suite's records
/// do, so location-aware backends take their production path.
fn record(blobs: &dyn BlobStore, blob_id: &[u8], len: usize) -> BlobRecord {
    BlobRecord {
        blob_id: blob_id.to_vec(),
        content_size: len as u64,
        inline_content: None,
        primary_location: Some(blobs.location_id().to_string()),
        replicated_locations: vec![blobs.location_id().to_string()],
    }
}

/// Reads `offset` and `length` of `record`'s blob through `read`, collecting a stream
/// into one buffer.
async fn read_range(
    blobs: &Arc<dyn BlobStore>,
    read: Read,
    record: &BlobRecord,
    offset: u64,
    length: Option<u64>,
) -> StoreResult<Option<Vec<u8>>> {
    let bytes = match read {
        Read::Range => {
            blobs
                .get_blob_range(&record.blob_id, offset, length)
                .await?
        }
        Read::RangeWithRecord => {
            blobs
                .get_blob_range_with_record(record, offset, length)
                .await?
        }
        Read::Stream => {
            let Some(mut rx) = blobs
                .clone()
                .get_blob_range_stream(record.clone(), offset, length)
                .await?
            else {
                return Ok(None);
            };
            let mut streamed = Vec::new();
            while let Some(frame) = rx.recv().await {
                // A read that fails with `OutOfRange` must send no data first, or a
                // past-the-end read could send bytes and still pass. Other errors, such as
                // `Corruption` on truncation, may come after data.
                let frame = frame.inspect_err(|err| {
                    assert!(
                        !matches!(err, StoreError::OutOfRange(_)) || streamed.is_empty(),
                        "stream of {} bytes sent {} bytes before {err:?} at offset {offset} \
                         length {length:?}",
                        record.content_size,
                        streamed.len()
                    );
                })?;
                assert!(
                    (1..=FILE_STREAM_CHUNK_SIZE).contains(&frame.len()),
                    "stream sent a {}-byte frame at offset {offset} length {length:?}",
                    frame.len()
                );
                streamed.extend_from_slice(&frame);
            }
            return Ok(Some(streamed));
        }
    };
    Ok(bytes.map(|bytes| bytes.to_vec()))
}

/// A range read that succeeds, and the slice of the blob it returns.
struct OkCase {
    offset: u64,
    length: Option<u64>,
    expected: Range<usize>,
}

/// Offsets past the end, each with every kind of length, since S3 and Cloud Storage build
/// a different `Range` header for `Some`.
fn out_of_range_cases(len: usize) -> Vec<(u64, Option<u64>)> {
    let mut cases = Vec::new();
    for offset in [len as u64 + 1, u64::MAX] {
        for length in [None, Some(0), Some(1), Some(u64::MAX)] {
            cases.push((offset, length));
        }
    }
    cases
}

fn ok_cases(len: usize) -> Vec<OkCase> {
    let case = |offset: usize, length, expected| OkCase {
        offset: offset as u64,
        length,
        expected,
    };
    // For an empty blob every case collapses to `offset == len == 0`.
    let mid = len / 3;
    let last = len.saturating_sub(1);
    let near_end = len.saturating_sub(10);
    // On the larger blobs this read takes more than one frame from a non-zero start.
    let inner = len.min(500);
    // On the largest blob these reads take exactly one window, or one window and one byte.
    let one_window = len.saturating_sub(WINDOW);
    let window_and_byte = len.saturating_sub(WINDOW + 1);
    vec![
        case(0, None, 0..len),
        case(inner, None, inner..len),
        case(0, Some(0), 0..len),
        case(0, Some(1), 0..len.min(1)),
        case(mid, Some(mid as u64), mid..2 * mid),
        case(mid, Some(0), mid..len),
        case(last, None, last..len),
        case(near_end, Some(5_000), near_end..len),
        case(mid, Some(u64::MAX), mid..len),
        case(len, None, len..len),
        case(len, Some(10), len..len),
        case(len, Some(0), len..len),
        case(0, Some(WINDOW as u64), 0..len.min(WINDOW)),
        case(0, Some(WINDOW as u64 + 1), 0..len.min(WINDOW + 1)),
        case(one_window, None, one_window..len),
        case(window_and_byte, None, window_and_byte..len),
    ]
}

/// Checks the range-read contract on `blobs`, which must not already hold any of the
/// blob ids this uses with different content.
pub(crate) async fn run_blob_range_contract_tests(blobs: Arc<dyn BlobStore>) {
    for (i, len) in BLOB_LENS.into_iter().enumerate() {
        let blob_id = [0xa0 + i as u8; FILE_ID_LENGTH];
        let data = content(len);
        blobs
            .put_blob(&blob_id, Bytes::from(data.clone()))
            .await
            .unwrap_or_else(|err| panic!("put_blob of {len} bytes: {err:?}"));
        let present = record(blobs.as_ref(), &blob_id, len);
        check_blob(&blobs, &present, &data).await;
        check_missing_blob(&blobs, &record(blobs.as_ref(), &MISSING_ID, len)).await;
        if len <= MAX_INLINE_LEN {
            let inline = BlobRecord {
                inline_content: Some(Bytes::from(data.clone())),
                ..present
            };
            check_blob(&blobs, &inline, &data).await;
        }
    }
}

/// Checks the range-read contract on blobs that only `peer` holds, through `replicated`,
/// which must list `peer` as a peer of a local store that misses every read. Records go
/// into `metadata` under `project_id`, so reads by blob id find them too.
pub(crate) async fn run_peer_only_blob_range_tests(
    replicated: Arc<dyn BlobStore>,
    peer: &dyn BlobStore,
    metadata: &dyn MetadataStore,
    project_id: &str,
) {
    for (i, len) in BLOB_LENS.into_iter().enumerate() {
        let blob_id = [0xb0 + i as u8; FILE_ID_LENGTH];
        let data = content(len);
        peer.put_blob(&blob_id, Bytes::from(data.clone()))
            .await
            .unwrap_or_else(|err| panic!("put_blob of {len} bytes on the peer: {err:?}"));
        let peer_only = record(peer, &blob_id, len);
        metadata
            .put_blob_record(project_id, &peer_only)
            .await
            .unwrap_or_else(|err| panic!("put_blob_record of {len} bytes: {err:?}"));
        check_blob(&replicated, &peer_only, &data).await;
    }
}

/// Checks every range of `record`'s blob, whose content is `data`.
async fn check_blob(blobs: &Arc<dyn BlobStore>, record: &BlobRecord, data: &[u8]) {
    let len = data.len();
    let inline = record.inline_content.is_some();
    for read in READS {
        for OkCase {
            offset,
            length,
            expected,
        } in ok_cases(len)
        {
            let at = format!(
                "{read:?} of {len} bytes (inline {inline}) at offset {offset} length {length:?}"
            );
            let got = read_range(blobs, read, record, offset, length)
                .await
                .unwrap_or_else(|err| panic!("{at}: {err:?}"))
                .unwrap_or_else(|| panic!("{at}: blob was just written"));
            assert_eq!(got[..], data[expected], "{at}");
        }

        for (offset, length) in out_of_range_cases(len) {
            let at = format!(
                "{read:?} of {len} bytes (inline {inline}) at offset {offset} length {length:?}"
            );
            let result = read_range(blobs, read, record, offset, length).await;
            assert!(
                matches!(result, Err(StoreError::OutOfRange(_))),
                "{at}: {result:?}"
            );
        }
    }
}

/// Checks every range of `record`'s blob, which `blobs` does not hold.
async fn check_missing_blob(blobs: &Arc<dyn BlobStore>, record: &BlobRecord) {
    let len = record.content_size as usize;
    for read in READS {
        for OkCase { offset, length, .. } in ok_cases(len) {
            let at = format!(
                "{read:?} of a missing {len}-byte blob at offset {offset} length {length:?}"
            );
            let result = read_range(blobs, read, record, offset, length).await;
            assert!(matches!(result, Ok(None)), "{at}: {result:?}");
        }
        for (offset, length) in out_of_range_cases(len) {
            let at = format!(
                "{read:?} of a missing {len}-byte blob at offset {offset} length {length:?}"
            );
            let result = read_range(blobs, read, record, offset, length).await;
            assert!(
                matches!(result, Ok(None) | Err(StoreError::OutOfRange(_))),
                "{at}: {result:?}"
            );
        }
    }
}
