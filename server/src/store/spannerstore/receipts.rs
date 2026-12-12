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

//! [`RequestReceipt`] rows in `RequestReceipts`, read and buffered inside the caller's
//! `Serializable` read-write transaction. The read locks the receipt's key even when it is
//! absent, so a call and its concurrent retry conflict, and the one that commits second
//! retries and replays the first. Expired rows are deleted by the table's row deletion policy.

use google_cloud_spanner::mutation::Mutation;
use google_cloud_spanner::statement::Statement;

use super::codec::drain_first_row;
use crate::store::{RequestReceipt, StoreResult};

/// The answer stored by a fresh receipt with `receipt`'s request id: `Some` for a replay,
/// `INVALID_ARGUMENT` if the id was used for another call.
pub(super) async fn find_receipt(
    tx: &google_cloud_spanner::transaction::ReadWriteTransaction,
    repo_id: &str,
    receipt: &RequestReceipt,
) -> google_cloud_spanner::Result<StoreResult<Option<Vec<u8>>>> {
    let stmt = Statement::builder(
        "SELECT Method, Fingerprint, Response,
                CreatedAt > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @max_age_ms MILLISECOND)
                  AS Fresh
         FROM RequestReceipts
         WHERE RepoId = @repo_id AND RequestId = @request_id",
    )
    .add_param("repo_id", repo_id)
    .add_param("request_id", &receipt.key)
    .add_param("max_age_ms", receipt.max_age_millis())
    .build();
    let rs = tx.execute_query(stmt).await?;
    let Some(row) = drain_first_row(rs).await? else {
        return Ok(Ok(None));
    };
    let fresh: bool = row.get("Fresh")?;
    if !fresh {
        return Ok(Ok(None));
    }
    let method: String = row.get("Method")?;
    let fingerprint: Vec<u8> = row.get("Fingerprint")?;
    if let Err(err) = receipt.check_replay(&method, &fingerprint) {
        return Ok(Err(err));
    }
    Ok(Ok(Some(row.get("Response")?)))
}

/// The mutation that stores `receipt` with the call's `response`, replacing an expired receipt
/// with the same id.
pub(super) fn receipt_mutation(
    repo_id: &str,
    receipt: &RequestReceipt,
    response: &[u8],
) -> Mutation {
    Mutation::new_insert_or_update_builder("RequestReceipts")
        .set("RepoId")
        .to(repo_id)
        .set("RequestId")
        .to(&receipt.key)
        .set("Method")
        .to(receipt.method)
        .set("Fingerprint")
        .to(&receipt.fingerprint)
        .set("Response")
        .to(response.to_vec())
        .set("CreatedAt")
        .to("spanner.commit_timestamp()")
        .build()
}
