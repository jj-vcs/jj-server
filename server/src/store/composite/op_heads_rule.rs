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

//! The rule deciding which operation heads a client may remove when it publishes a new one.
//!
//! # Ordering and Concurrency
//! Operations are immutable once stored, so the check reads them once in `CompositeStore`,
//! before the metadata backend call. It needs no lock and covers every metadata backend.
//! A rejected request changes nothing: the head set stays as it was.
//!
//! # RPC Boundaries
//! Applies to `UpdateOpHeads`, `PublishOperation` and `BatchWrite` with a publish part. It does
//! not apply to `compare_and_swap_op_heads` (server-internal, used only by `ReconcileOpHeads`)
//! nor to the `jj_server.v1.Workspaces` service. Violations map to `INVALID_ARGUMENT`.

use std::collections::{HashSet, VecDeque};

use jj_server_common::op_store::Operation;

use super::CompositeStore;
use crate::store::{StoreError, StoreResult};

/// Maximum number of operations the ancestor walk visits per request. A walk that reaches it
/// is refused rather than guessed at. Each visit is one metadata read, so this also bounds
/// the cost of a request; normal transactions never walk (their old ids are the op's parents).
pub(crate) const MAX_OP_HEADS_ANCESTOR_WALK: usize = 4096;

/// The operation being installed as a head, as far as the rule needs to know it.
pub(crate) struct NewOpRef<'a> {
    pub id: &'a [u8],
    pub view_id: &'a [u8],
    pub parents: &'a [Vec<u8>],
}

impl<'a> NewOpRef<'a> {
    pub(crate) fn of(id: &'a [u8], op: &'a Operation) -> Self {
        Self {
            id,
            view_id: &op.view_id,
            parents: &op.parents,
        }
    }
}

impl CompositeStore {
    /// Checks every id in `old_ids` against `new_op`. Accepts an old id only if:
    /// 1. it is the root operation (a fresh repository's head set is `[root]`); or
    /// 2. it is `new_op` itself or an ancestor of it (direct parents first, then a bounded
    ///    walk). Dropping an ancestor loses no history. jj-lib's `resolve_op_heads` sends
    ///    ancestors several hops back when it prunes heads; or
    /// 3. it names an operation with the same view id as `new_op` (see below).
    ///
    /// Anything else (including an unknown id) is rejected with `InvalidArgument`.
    pub(crate) async fn check_old_op_heads(
        &self,
        repo_id: &str,
        old_ids: &[Vec<u8>],
        new_op: &NewOpRef<'_>,
    ) -> StoreResult<()> {
        let mut pending: Vec<&[u8]> = Vec::new();
        for old in old_ids {
            let old = old.as_slice();
            if old == jj_server_common::ROOT_OPERATION_ID_BYTES
                || old == new_op.id
                || new_op.parents.iter().any(|p| p.as_slice() == old)
            {
                continue; // clauses 1 and 2 (the free part of 2)
            }
            if !pending.contains(&old) {
                pending.push(old);
            }
        }
        if pending.is_empty() {
            return Ok(());
        }

        // Clause 3 (OPEN DESIGN QUESTION; delete this block to make the op log append-only
        // through the server): an old head whose operation has the same view as `new_op` may be
        // swapped out. `jj op abandon` does exactly this: it replaces a head with a rewritten
        // copy that is not its child but keeps its view. It also rejects ids naming unknown
        // operations, which can be neither same-view nor ancestors.
        let mut unrelated: Vec<&[u8]> = Vec::new();
        for old in pending {
            match self.metadata.get_operation(repo_id, old).await? {
                Some(op) if op.view_id.as_slice() == new_op.view_id => {}
                Some(_) => unrelated.push(old),
                None => return Err(reject_unknown(old)),
            }
        }
        if unrelated.is_empty() {
            return Ok(());
        }

        // Clause 2, slow part: a bounded breadth-first walk over `new_op`'s ancestors.
        let mut remaining: HashSet<&[u8]> = unrelated.into_iter().collect();
        let mut seen: HashSet<Vec<u8>> = HashSet::new();
        let mut queue: VecDeque<Vec<u8>> = VecDeque::new();
        for parent in new_op.parents {
            if parent.as_slice() != jj_server_common::ROOT_OPERATION_ID_BYTES
                && seen.insert(parent.clone())
            {
                queue.push_back(parent.clone());
            }
        }
        let mut visited = 0usize;
        while let Some(id) = queue.pop_front() {
            if remaining.is_empty() {
                break;
            }
            if visited >= MAX_OP_HEADS_ANCESTOR_WALK {
                return Err(StoreError::InvalidArgument(format!(
                    "cannot confirm that old op head {} is an ancestor of the new operation {}: \
                     searched {MAX_OP_HEADS_ANCESTOR_WALK} ancestor operations without finding it",
                    hex::encode(remaining.iter().next().unwrap()),
                    hex::encode(new_op.id),
                )));
            }
            visited += 1;
            remaining.remove(id.as_slice());
            if remaining.is_empty() {
                break;
            }
            let Some(op) = self.metadata.get_operation(repo_id, &id).await? else {
                continue;
            };
            for parent in &op.parents {
                if parent.as_slice() != jj_server_common::ROOT_OPERATION_ID_BYTES
                    && seen.insert(parent.clone())
                {
                    queue.push_back(parent.clone());
                }
            }
        }
        if let Some(bad) = remaining.iter().next() {
            return Err(StoreError::InvalidArgument(format!(
                "old op head {} is neither a parent or ancestor of the new operation {} nor an \
                 operation with the same view; removing it would hide operations from `jj op log`",
                hex::encode(bad),
                hex::encode(new_op.id),
            )));
        }
        Ok(())
    }

    /// Loads the stored operation `new_id` and checks `old_ids` against it. Rejects an unknown
    /// `new_id` whether or not dependency validation is enabled.
    pub(crate) async fn check_old_op_heads_for_stored_op(
        &self,
        repo_id: &str,
        old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> StoreResult<()> {
        let Some(op) = self.metadata.get_operation(repo_id, new_id).await? else {
            return Err(StoreError::InvalidArgument(format!(
                "new op head {} does not exist in this repository; write the operation first",
                hex::encode(new_id)
            )));
        };
        self.check_old_op_heads(repo_id, old_ids, &NewOpRef::of(new_id, &op))
            .await
    }
}

fn reject_unknown(old: &[u8]) -> StoreError {
    StoreError::InvalidArgument(format!(
        "old op head {} is not an operation of this repository",
        hex::encode(old)
    ))
}
