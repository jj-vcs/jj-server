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

//! Request receipts: idempotency records for mutating workspace RPCs.
//!
//! A client that lost the answer to a mutating call retries it with the same `request_id`. The
//! call that succeeded stored a receipt for `(repo_id, request_id)` in its own transaction, so
//! the retry finds it and replays the stored answer instead of acting a second time. Without
//! it, a retry whose precondition holds again would undo another client's change made in
//! between (a workspace deleted meanwhile recreated, a record moved back moved again, a
//! workspace recreated meanwhile deleted).
//!
//! # Concurrency and Merge Invariants
//! The receipt is read (or claimed, on PostgreSQL) at the start of the mutation's transaction
//! and written in it, so a call and its retry serialize: the second one replays the first. A
//! receipt names the method and a fingerprint of what the call writes; reusing a request id for
//! another call is `INVALID_ARGUMENT`. Preconditions are left out of the fingerprint, as a
//! client may re-read the record before retrying and send another one. A replay says so
//! ([`Receipted::replayed`]), and the RPC passes that on to the client.
//!
//! # Receipt Keys
//! Receipts of client request ids and receipts of ids the server derives from a call
//! ([`RequestReceipt::derived`], for a `PublishOperation` sent without one) share one key space,
//! `(repo_id, request_id)`. Stored raw, a client could send an id equal to a derived one and
//! claim it first with another call, so that the real call would be refused as
//! `INVALID_ARGUMENT` until the receipt expires. So every key is one SHA-256 over inputs that
//! never coincide (see [`RequestReceipt::key`]): a derived key is the call's fingerprint, whose
//! input starts with a zero byte, and a client key hashes the request id behind
//! [`CLIENT_KEY_PREFIX`], which no fingerprint input starts with. Equal keys of the two kinds
//! would take a SHA-256 collision. Keys are 32 bytes, whatever the request id's length.
//!
//! # Retention
//! Receipts expire after [`REQUEST_RECEIPT_MAX_AGE`]: an older receipt is ignored (the call runs
//! again). Spanner deletes it by its row deletion policy, whose interval must stay equal to
//! [`REQUEST_RECEIPT_MAX_AGE`]. The other stores delete a few expired receipts in each later
//! receipt-writing transaction of the same repository, so a repository that is no longer
//! written keeps its expired receipts until it is deleted; a sweep across repositories would be
//! the fix if that ever matters. Receipts are deleted with their repository.

use std::time::Duration;

use sha2::{Digest as _, Sha256};

use crate::store::{StoreError, StoreResult};

/// How long a receipt replays its call. Retries come within seconds or minutes; this is far
/// longer. The `RequestReceipts` row deletion policy in `server/sql/spanner_schema.sql` uses the
/// same interval: change both together (a test checks that they match).
pub const REQUEST_RECEIPT_MAX_AGE: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// The longest `request_id` a client may send.
pub const MAX_REQUEST_ID_LEN: usize = 64;

/// The byte in front of a client's request id in the input of its receipt key. A fingerprint's
/// input starts with the method name's length as a big-endian `u64`, whose first byte is zero
/// for any name shorter than 2^56 bytes, so no client key input equals a fingerprint input.
const CLIENT_KEY_PREFIX: u8 = 0xff;

/// How many expired receipts a receipt-writing transaction deletes on stores without a row
/// deletion policy: more than one, so expired receipts shrink while the repository is written.
pub(crate) const EXPIRED_RECEIPTS_PRUNED_PER_WRITE: i64 = 16;

/// What a write with a receipt answers: its `answer`, and whether that is a replay of an earlier
/// call's answer (the write changed nothing).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Receipted<T> {
    /// The call's answer, or on a replay the earlier call's.
    pub answer: T,
    /// Whether the answer is replayed from a receipt.
    pub replayed: bool,
    /// Whether a call that ran found the workspace record already as asked, and so did not write
    /// it. Always `false` for a replay, and for a delete, whose answer says what it found.
    pub record_unchanged: bool,
}

impl<T> Receipted<T> {
    /// The answer of a call that ran.
    pub fn fresh(answer: T) -> Self {
        Self {
            answer,
            replayed: false,
            record_unchanged: false,
        }
    }

    /// The answer of a replay.
    pub fn replay(answer: T) -> Self {
        Self {
            answer,
            replayed: true,
            record_unchanged: false,
        }
    }

    /// The answer of a call that ran, and whether it wrote the workspace record.
    pub(crate) fn ran(answer: T, record_written: bool) -> Self {
        Self {
            record_unchanged: !record_written,
            ..Self::fresh(answer)
        }
    }
}

/// The receipt that a mutating call leaves, and that its retry finds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestReceipt {
    /// The key the receipt is stored under (the `request_id` column), 32 bytes: SHA-256 over
    /// [`CLIENT_KEY_PREFIX`] and the client's request id, or for a derived receipt its
    /// fingerprint. A client sends the same request id on every retry of one call, so every
    /// retry finds the same key. See the module docs for why the two kinds never meet.
    pub key: Vec<u8>,
    /// The RPC method, such as `"UpdateWorkspace"`.
    pub method: &'static str,
    /// SHA-256 of what the call writes, without its preconditions.
    pub fingerprint: Vec<u8>,
    /// How long the receipt replays the call: [`REQUEST_RECEIPT_MAX_AGE`], shorter in tests.
    pub max_age: Duration,
}

impl RequestReceipt {
    /// A receipt for `method` with `request_id`, fingerprinting `parts` (what the call writes).
    pub fn new(request_id: Vec<u8>, method: &'static str, parts: &[&[u8]]) -> Self {
        Self {
            key: client_key(&request_id),
            method,
            fingerprint: fingerprint(method, parts),
            max_age: REQUEST_RECEIPT_MAX_AGE,
        }
    }

    /// A receipt keyed by what the call writes (its fingerprint), for a call that only the
    /// client that made it sends, such as publishing an operation the client created. No client
    /// request id gives the same key: see the module docs.
    pub fn derived(method: &'static str, parts: &[&[u8]]) -> Self {
        let fingerprint = fingerprint(method, parts);
        Self {
            key: fingerprint.clone(),
            method,
            fingerprint,
            max_age: REQUEST_RECEIPT_MAX_AGE,
        }
    }

    /// The receipt for a client-supplied `request_id`: `None` when it is empty (the client sent
    /// none). Validates the id's length.
    pub fn from_client(
        request_id: &[u8],
        method: &'static str,
        parts: &[&[u8]],
    ) -> StoreResult<Option<Self>> {
        if request_id.is_empty() {
            return Ok(None);
        }
        if request_id.len() > MAX_REQUEST_ID_LEN {
            return Err(StoreError::InvalidArgument(format!(
                "request_id must be at most {MAX_REQUEST_ID_LEN} bytes (got {} bytes)",
                request_id.len()
            )));
        }
        Ok(Some(Self::new(request_id.to_vec(), method, parts)))
    }

    /// The receipt's age limit in milliseconds, for SQL.
    pub(crate) fn max_age_millis(&self) -> i64 {
        i64::try_from(self.max_age.as_millis()).unwrap_or(i64::MAX)
    }

    /// Checks a stored receipt with this receipt's id against this call: `Ok` when it is a
    /// replay of the same call, `INVALID_ARGUMENT` when the id was used for another call.
    pub(crate) fn check_replay(&self, method: &str, fingerprint: &[u8]) -> StoreResult<()> {
        if method == self.method && fingerprint == self.fingerprint.as_slice() {
            Ok(())
        } else {
            Err(StoreError::InvalidArgument(format!(
                "request_id was already used for another {method} call"
            )))
        }
    }
}

/// The receipt key of a client's request id: SHA-256 over [`CLIENT_KEY_PREFIX`] and the id.
fn client_key(request_id: &[u8]) -> Vec<u8> {
    let mut hasher = Sha256::new();
    hasher.update([CLIENT_KEY_PREFIX]);
    hasher.update(request_id);
    hasher.finalize().to_vec()
}

/// SHA-256 over `method` and `parts`, each length-prefixed so that different splits never
/// collide. The input starts with the method's length, so its first byte is zero: derived
/// receipt keys rely on that (see [`CLIENT_KEY_PREFIX`]).
///
/// Stored receipts hold this value, so it must not change for the same call while receipts
/// written before the change can still be replayed (up to [`REQUEST_RECEIPT_MAX_AGE`]): a retry
/// across a server upgrade would otherwise be refused as `INVALID_ARGUMENT`. The parts include
/// encoded, normalized records (`UpdateWorkspace`, `PublishOperation`), so the same holds for
/// their protobuf encoding and for `normalize_workspace_fields`. A test pins one value.
fn fingerprint(method: &str, parts: &[&[u8]]) -> Vec<u8> {
    let mut hasher = Sha256::new();
    for part in std::iter::once(method.as_bytes()).chain(parts.iter().copied()) {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part);
    }
    hasher.finalize().to_vec()
}

/// The stored answer of `DeleteWorkspace`: whether a record was deleted.
pub(crate) fn encode_deleted(existed: bool) -> Vec<u8> {
    vec![u8::from(existed)]
}

/// Decodes [`encode_deleted`].
pub(crate) fn decode_deleted(response: &[u8]) -> StoreResult<bool> {
    match response {
        [0] => Ok(false),
        [1] => Ok(true),
        _ => Err(StoreError::Corruption(format!(
            "DeleteWorkspace receipt holds {} bytes, not one boolean",
            response.len()
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fingerprint_separates_parts_and_methods() {
        let ab = RequestReceipt::new(vec![1], "M", &[b"ab", b""]);
        let a_b = RequestReceipt::new(vec![1], "M", &[b"a", b"b"]);
        let other_method = RequestReceipt::new(vec![1], "N", &[b"ab", b""]);
        assert_ne!(ab.fingerprint, a_b.fingerprint);
        assert_ne!(ab.fingerprint, other_method.fingerprint);
        assert!(ab.check_replay("M", &ab.fingerprint).is_ok());
        assert!(matches!(
            ab.check_replay("M", &a_b.fingerprint),
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(matches!(
            ab.check_replay("N", &ab.fingerprint),
            Err(StoreError::InvalidArgument(_))
        ));
    }

    #[test]
    fn client_request_id_length_is_checked() {
        assert_eq!(RequestReceipt::from_client(&[], "M", &[]).unwrap(), None);
        assert!(matches!(
            RequestReceipt::from_client(&[0; MAX_REQUEST_ID_LEN + 1], "M", &[]),
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(
            RequestReceipt::from_client(&[0; MAX_REQUEST_ID_LEN], "M", &[])
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn fingerprint_and_keys_are_pinned() {
        // A stored receipt must keep matching its retry after a server upgrade: see
        // `fingerprint`. Change these values only together with a plan for stored receipts.
        assert_eq!(
            hex::encode(fingerprint("DeleteWorkspace", &[b"default"])),
            "ad4350d2c0ed4f1ae62096f18f4839b9780f0026464c691bc27efc9ccaec3cbe"
        );
        assert_eq!(
            hex::encode(RequestReceipt::new(vec![1, 2, 3], "DeleteWorkspace", &[]).key),
            "aa47ddc54df323933dabee42b0b3cdd2272f67464dc818b2a1a9068b23f6c48b"
        );
    }

    #[test]
    fn client_keys_never_equal_derived_keys() {
        let parts: &[&[u8]] = &[b"op", b"record"];
        let derived = RequestReceipt::derived("PublishOperation", parts);
        assert_eq!(derived.key, derived.fingerprint);
        // A client that sends the derived key as its request id gets another key.
        let client = RequestReceipt::from_client(&derived.key, "PublishOperation", parts)
            .unwrap()
            .unwrap();
        assert_ne!(client.key, derived.key);
        assert_eq!(client.key.len(), derived.key.len());
        // Nor can a client make its key's input equal a fingerprint's: that would take a request
        // id that, behind `CLIENT_KEY_PREFIX`, spells the fingerprint input, but every
        // fingerprint input starts with a zero byte.
        assert_ne!(CLIENT_KEY_PREFIX, 0);
        assert_eq!(("PublishOperation".len() as u64).to_be_bytes()[0], 0);
    }

    #[test]
    fn spanner_receipt_ttl_matches_max_age() {
        const DAY_SECS: u64 = 24 * 60 * 60;
        assert_eq!(REQUEST_RECEIPT_MAX_AGE.as_secs() % DAY_SECS, 0);
        let days = REQUEST_RECEIPT_MAX_AGE.as_secs() / DAY_SECS;
        let schema = include_str!("../../sql/spanner_schema.sql");
        let table = schema
            .split("CREATE TABLE IF NOT EXISTS RequestReceipts(")
            .nth(1)
            .and_then(|rest| rest.split(';').next())
            .expect("spanner_schema.sql defines RequestReceipts");
        let policy = format!("ROW DELETION POLICY (OLDER_THAN(CreatedAt, INTERVAL {days} DAY))");
        assert!(
            table.contains(&policy),
            "RequestReceipts must expire after REQUEST_RECEIPT_MAX_AGE ({days} days): {table}"
        );
    }

    #[test]
    fn deleted_round_trips() {
        for existed in [false, true] {
            assert_eq!(decode_deleted(&encode_deleted(existed)).unwrap(), existed);
        }
        assert!(decode_deleted(&[]).is_err());
    }
}
