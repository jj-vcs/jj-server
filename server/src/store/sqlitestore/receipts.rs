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

//! [`RequestReceipt`] rows in `request_receipts`, read and written inside the caller's
//! `IMMEDIATE` transaction, which serializes a call with its retry.

use rusqlite::{OptionalExtension as _, params};

use crate::store::receipts::EXPIRED_RECEIPTS_PRUNED_PER_WRITE;
use crate::store::{RequestReceipt, StoreError, StoreResult};

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// The oldest `created_at_ms` of a fresh receipt is above this.
fn expiry_cutoff(receipt: &RequestReceipt) -> i64 {
    now_millis().saturating_sub(receipt.max_age_millis())
}

/// The answer stored by a fresh receipt with `receipt`'s request id: `Some` for a replay,
/// `INVALID_ARGUMENT` if the id was used for another call.
pub(super) fn find_receipt(
    tx: &rusqlite::Transaction<'_>,
    repo_id: &str,
    receipt: &RequestReceipt,
) -> StoreResult<Option<Vec<u8>>> {
    let row: Option<(String, Vec<u8>, Vec<u8>)> = tx
        .query_row(
            "SELECT method, fingerprint, response FROM request_receipts
             WHERE repo_id = ?1 AND request_id = ?2 AND created_at_ms > ?3",
            params![repo_id, receipt.key, expiry_cutoff(receipt)],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(|e| StoreError::Backend(format!("SQLite select request receipt failed: {e}")))?;
    let Some((method, fingerprint, response)) = row else {
        return Ok(None);
    };
    receipt.check_replay(&method, &fingerprint)?;
    Ok(Some(response))
}

/// Stores `receipt` with the call's `response` (replacing an expired receipt with the same
/// id), and deletes a few of the repository's expired receipts.
pub(super) fn store_receipt(
    tx: &rusqlite::Transaction<'_>,
    repo_id: &str,
    receipt: &RequestReceipt,
    response: &[u8],
) -> StoreResult<()> {
    let cutoff = expiry_cutoff(receipt);
    tx.execute(
        "DELETE FROM request_receipts WHERE rowid IN (
           SELECT rowid FROM request_receipts
           WHERE repo_id = ?1 AND created_at_ms <= ?2
           ORDER BY created_at_ms
           LIMIT ?3)",
        params![repo_id, cutoff, EXPIRED_RECEIPTS_PRUNED_PER_WRITE],
    )
    .map_err(|e| StoreError::Backend(format!("SQLite prune request receipts failed: {e}")))?;
    tx.execute(
        "INSERT OR REPLACE INTO request_receipts
           (repo_id, request_id, method, fingerprint, response, created_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            repo_id,
            receipt.key,
            receipt.method,
            receipt.fingerprint,
            response,
            now_millis()
        ],
    )
    .map_err(|e| StoreError::Backend(format!("SQLite insert request receipt failed: {e}")))?;
    Ok(())
}
