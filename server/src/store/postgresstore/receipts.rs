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

//! [`RequestReceipt`] rows in `request_receipts`, inside the caller's `READ COMMITTED`
//! transaction.
//!
//! # Concurrency and Merge Invariants
//! A call claims its receipt first, by inserting the row: a concurrent retry's insert waits on
//! the uncommitted row, then finds it committed and replays it (or, if the first call rolled
//! back, claims it itself). So a call and its retry never both act.
//!
//! Pruning expired receipts never waits: it skips rows locked by another transaction, which is
//! pruning them or claiming an expired id again.

use tokio_postgres::error::SqlState;

use crate::store::receipts::EXPIRED_RECEIPTS_PRUNED_PER_WRITE;
use crate::store::{RequestReceipt, StoreError, StoreResult};

fn max_age_secs(receipt: &RequestReceipt) -> f64 {
    receipt.max_age.as_secs_f64()
}

/// Claims `receipt` for this transaction: `None` when the call is new (the row is inserted, or
/// an expired one with the same id replaced, with an empty answer that [`finish_receipt`]
/// fills in), `Some(answer)` for a replay, and `INVALID_ARGUMENT` if the id was used for
/// another call. An unregistered repository is [`StoreError::RepoNotFound`].
pub(super) async fn claim_receipt(
    tx: &tokio_postgres::Transaction<'_>,
    repo_id: &str,
    receipt: &RequestReceipt,
    action: &str,
) -> Result<StoreResult<Option<Vec<u8>>>, tokio_postgres::Error> {
    let claimed = tx
        .query_opt(
            "INSERT INTO request_receipts
               (repo_id, request_id, method, fingerprint, response, created_at)
             VALUES ($1, $2, $3, $4, ''::bytea, clock_timestamp())
             ON CONFLICT (repo_id, request_id) DO UPDATE SET
               method = EXCLUDED.method,
               fingerprint = EXCLUDED.fingerprint,
               response = EXCLUDED.response,
               created_at = EXCLUDED.created_at
             WHERE request_receipts.created_at
               <= clock_timestamp() - make_interval(secs => $5)
             RETURNING 1",
            &[
                &repo_id,
                &receipt.key,
                &receipt.method,
                &receipt.fingerprint,
                &max_age_secs(receipt),
            ],
        )
        .await;
    match claimed {
        Ok(Some(_)) => return Ok(Ok(None)),
        Ok(None) => {}
        Err(err) if err.code() == Some(&SqlState::FOREIGN_KEY_VIOLATION) => {
            return Ok(Err(StoreError::RepoNotFound {
                repo_id: repo_id.to_string(),
                action: action.to_string(),
            }));
        }
        Err(err) => return Err(err),
    }
    // A fresh receipt, committed by an earlier call.
    let row = tx
        .query_one(
            "SELECT method, fingerprint, response FROM request_receipts
             WHERE repo_id = $1 AND request_id = $2",
            &[&repo_id, &receipt.key],
        )
        .await?;
    let method: String = row.get(0);
    let fingerprint: Vec<u8> = row.get(1);
    if let Err(err) = receipt.check_replay(&method, &fingerprint) {
        return Ok(Err(err));
    }
    Ok(Ok(Some(row.get(2))))
}

/// Stores the call's `response` in the receipt claimed by [`claim_receipt`], and deletes a few
/// of the repository's expired receipts.
pub(super) async fn finish_receipt(
    tx: &tokio_postgres::Transaction<'_>,
    repo_id: &str,
    receipt: &RequestReceipt,
    response: &[u8],
) -> Result<(), tokio_postgres::Error> {
    if !response.is_empty() {
        tx.execute(
            "UPDATE request_receipts SET response = $3 WHERE repo_id = $1 AND request_id = $2",
            &[&repo_id, &receipt.key, &response],
        )
        .await?;
    }
    // `statement_timestamp()`, not the volatile `clock_timestamp()`, so the `created_at` bound
    // is an `idx_request_receipts_age` index condition instead of a filter over every receipt of
    // the repository. `SKIP LOCKED` leaves expired receipts that a concurrent transaction is
    // pruning or claiming again (an expired id reused): waiting on them would serialize the
    // repository's writers, or deadlock with one that holds the workspace row this one locked.
    tx.execute(
        "WITH expired AS (
           SELECT ctid FROM request_receipts
           WHERE repo_id = $1 AND created_at <= statement_timestamp() - make_interval(secs => $2)
             AND request_id <> $3
           ORDER BY created_at
           LIMIT $4
           FOR UPDATE SKIP LOCKED)
         DELETE FROM request_receipts r USING expired WHERE r.ctid = expired.ctid",
        &[
            &repo_id,
            &max_age_secs(receipt),
            &receipt.key,
            &EXPIRED_RECEIPTS_PRUNED_PER_WRITE,
        ],
    )
    .await?;
    Ok(())
}
