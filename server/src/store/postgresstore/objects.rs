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

//! PostgreSQL tree, symlink, and blob metadata persistence.
//!
//! # Authority and Crash-Safety Ordering
//! Stages wide trees as `trees(ready = FALSE)`, batch-inserts `tree_entries` via `UNNEST`, and
//! flips `ready = TRUE` atomically before readers observe the tree. Multi-tree batches split at
//! subtree boundaries and recover any conflicted `ready = FALSE` trees before advancing to parent
//! chunks. Merges global `blobs` rows with `project_blobs` links in canonical `blob_id` order
//! inside a retryable transaction without dropping concurrent replica locations.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use jj_server_common::backend::TreeEntry;
use prost::Message as _;
use tokio_postgres::error::SqlState;

use super::codec::{decode_blob_row, map_pg_err};
use super::pool::run_pg_bounded;
use super::{
    MAX_BATCH_PAYLOAD_BYTES, PostgresMetadataStore, TREE_ENTRY_BATCH_SIZE, UNNEST_BATCH_SIZE,
};
use crate::store::{
    BlobRecord, StoreError, StoreResult, merge_blob_records_by_id, tree_references_any_id,
};

impl PostgresMetadataStore {
    pub(super) async fn get_tree_impl(
        &self,
        project_id: &str,
        tree_id: &[u8],
    ) -> StoreResult<Option<Vec<TreeEntry>>> {
        let mut conn = self.checkout_guarded_client().await?;
        conn.arm_for_query("PostgreSQL read")?;
        let exists_res = run_pg_bounded(
            "PostgreSQL read",
            conn.client().query_opt(
                "SELECT 1 FROM trees WHERE project_id = $1 AND tree_id = $2 AND ready = TRUE",
                &[&project_id, &tree_id],
            ),
        )
        .await?;
        let exists = match exists_res {
            Ok(row) => {
                conn.disarm_cancel_on_drop();
                row
            }
            Err(err) => {
                conn.mark_clean_if_db_error(&err);
                return Err(map_pg_err(err));
            }
        };
        if exists.is_none() {
            conn.mark_clean();
            return Ok(None);
        }
        conn.arm_for_query("PostgreSQL read")?;
        let res = run_pg_bounded(
            "PostgreSQL read",
            conn.client().query(
                "SELECT proto_bytes FROM tree_entries
                 WHERE project_id = $1 AND tree_id = $2
                 ORDER BY name COLLATE \"C\" ASC",
                &[&project_id, &tree_id],
            ),
        )
        .await?;
        conn.mark_clean_if_healthy(&res);
        let rows = res.map_err(map_pg_err)?;
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            let bytes: Vec<u8> = row.get(0);
            let entry = TreeEntry::decode(bytes.as_slice()).map_err(|e| {
                StoreError::Corruption(format!(
                    "failed to decode PostgreSQL TreeEntry protobuf: {e}"
                ))
            })?;
            entries.push(entry);
        }
        Ok(Some(entries))
    }

    pub(super) async fn get_tree_page_impl(
        &self,
        project_id: &str,
        tree_id: &[u8],
        after_name: Option<&str>,
        limit: usize,
    ) -> StoreResult<Option<Vec<TreeEntry>>> {
        let mut conn = self.checkout_guarded_client().await?;
        conn.arm_for_query("PostgreSQL read")?;
        let exists_res = run_pg_bounded(
            "PostgreSQL read",
            conn.client().query_opt(
                "SELECT 1 FROM trees WHERE project_id = $1 AND tree_id = $2 AND ready = TRUE",
                &[&project_id, &tree_id],
            ),
        )
        .await?;
        let exists = match exists_res {
            Ok(row) => {
                conn.disarm_cancel_on_drop();
                row
            }
            Err(err) => {
                conn.mark_clean_if_db_error(&err);
                return Err(map_pg_err(err));
            }
        };
        if exists.is_none() {
            conn.mark_clean();
            return Ok(None);
        }

        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        conn.arm_for_query("PostgreSQL read")?;
        let res = match after_name.filter(|s| !s.is_empty()) {
            Some(after) => {
                run_pg_bounded(
                    "PostgreSQL read",
                    conn.client().query(
                        "SELECT proto_bytes FROM tree_entries
                         WHERE project_id = $1 AND tree_id = $2 AND name COLLATE \"C\" > $3 COLLATE \"C\"
                         ORDER BY name COLLATE \"C\" ASC
                         LIMIT $4",
                        &[&project_id, &tree_id, &after, &limit_i64],
                    ),
                )
                .await?
            }
            None => {
                run_pg_bounded(
                    "PostgreSQL read",
                    conn.client().query(
                        "SELECT proto_bytes FROM tree_entries
                         WHERE project_id = $1 AND tree_id = $2
                         ORDER BY name COLLATE \"C\" ASC
                         LIMIT $3",
                        &[&project_id, &tree_id, &limit_i64],
                    ),
                )
                .await?
            }
        };
        conn.mark_clean_if_healthy(&res);
        let rows = res.map_err(map_pg_err)?;
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            let bytes: Vec<u8> = row.get(0);
            let entry = TreeEntry::decode(bytes.as_slice()).map_err(|e| {
                StoreError::Corruption(format!(
                    "failed to decode PostgreSQL TreeEntry protobuf: {e}"
                ))
            })?;
            entries.push(entry);
        }
        Ok(Some(entries))
    }

    pub(super) async fn put_tree_impl(
        &self,
        project_id: &str,
        tree_id: &[u8],
        entries: &[TreeEntry],
    ) -> StoreResult<()> {
        // Fast path: for trees fitting in a single UNNEST batch (almost all trees), atomically
        // insert trees(ready=TRUE) + tree_entries in one prepared CTE round trip.
        if entries.len() <= TREE_ENTRY_BATCH_SIZE {
            let names: Vec<&str> = entries.iter().map(|e| e.name.as_str()).collect();
            let protos_owned: Vec<Vec<u8>> = entries.iter().map(|e| e.encode_to_vec()).collect();
            let protos: Vec<&[u8]> = protos_owned.iter().map(|p| p.as_slice()).collect();
            let mut conn = self.checkout_guarded_client().await?;
            let stmt = conn
                .prepare_cached(
                    "WITH ins_tree AS (
                       INSERT INTO trees (project_id, tree_id, ready)
                       VALUES ($1, $2, TRUE)
                       ON CONFLICT (project_id, tree_id) DO NOTHING
                       RETURNING 1
                     ),
                     ins_entries AS (
                       INSERT INTO tree_entries (project_id, tree_id, name, proto_bytes)
                       SELECT $1, $2, n, p
                       FROM UNNEST($3::TEXT[], $4::BYTEA[]) AS t(n, p)
                       WHERE EXISTS (SELECT 1 FROM ins_tree)
                       ON CONFLICT (project_id, tree_id, name) DO NOTHING
                     )
                     SELECT
                       EXISTS(SELECT 1 FROM ins_tree)
                       OR COALESCE(
                         (SELECT ready FROM trees WHERE project_id = $1 AND tree_id = $2),
                         FALSE
                       )",
                )
                .await?;
            conn.arm_for_query("PostgreSQL write")?;
            let res = run_pg_bounded(
                "PostgreSQL write",
                conn.client()
                    .query_one(&stmt, &[&project_id, &tree_id, &names, &protos]),
            )
            .await?;
            conn.mark_clean_if_healthy(&res);
            match res {
                Ok(row) => {
                    if row.get::<_, bool>(0) {
                        return Ok(());
                    }
                }
                Err(err) => {
                    if err.code() == Some(&SqlState::FOREIGN_KEY_VIOLATION) {
                        return Err(StoreError::RepoNotFound {
                            repo_id: project_id.to_string(),
                            action: "writing tree".to_string(),
                        });
                    }
                    return Err(map_pg_err(err));
                }
            }
        }

        // Fallback: tree already existed (check ready) or wide tree (> TREE_ENTRY_BATCH_SIZE).
        let already_ready = {
            let mut conn = self.checkout_guarded_client().await?;
            conn.arm_for_query("PostgreSQL read")?;
            let res = run_pg_bounded(
                "PostgreSQL read",
                conn.client().query_opt(
                    "SELECT ready FROM trees WHERE project_id = $1 AND tree_id = $2",
                    &[&project_id, &tree_id],
                ),
            )
            .await?;
            conn.mark_clean_if_healthy(&res);
            let ready_row = res.map_err(map_pg_err)?;
            ready_row.is_some_and(|r| r.get::<_, bool>(0))
        };
        if already_ready {
            return Ok(());
        }

        let project_id = project_id.to_string();
        let tree_id = tree_id.to_vec();
        let encoded_entries: Arc<Vec<(String, Vec<u8>)>> = Arc::new(
            entries
                .iter()
                .map(|e| (e.name.clone(), e.encode_to_vec()))
                .collect(),
        );

        self.run_tx_with_retry(|tx| {
            let project_id = project_id.clone();
            let tree_id = tree_id.clone();
            let encoded_entries = Arc::clone(&encoded_entries);
            Box::pin(async move {
                if let Err(err) = tx
                    .execute(
                        "INSERT INTO trees (project_id, tree_id, ready)
                         VALUES ($1, $2, FALSE)
                         ON CONFLICT (project_id, tree_id) DO NOTHING",
                        &[&project_id, &tree_id],
                    )
                    .await
                {
                    if err.code() == Some(&SqlState::FOREIGN_KEY_VIOLATION) {
                        return Ok(Err(StoreError::RepoNotFound {
                            repo_id: project_id,
                            action: "writing tree".to_string(),
                        }));
                    }
                    return Err(err);
                }

                let row = tx
                    .query_one(
                        "SELECT ready FROM trees
                         WHERE project_id = $1 AND tree_id = $2 FOR UPDATE",
                        &[&project_id, &tree_id],
                    )
                    .await?;
                if row.get::<_, bool>(0) {
                    return Ok(Ok(()));
                }

                for chunk in encoded_entries.chunks(TREE_ENTRY_BATCH_SIZE) {
                    let names: Vec<&str> = chunk.iter().map(|(n, _)| n.as_str()).collect();
                    let protos: Vec<&[u8]> = chunk.iter().map(|(_, p)| p.as_slice()).collect();
                    tx.execute(
                        "INSERT INTO tree_entries (project_id, tree_id, name, proto_bytes)
                         SELECT $1, $2, n, p
                         FROM UNNEST($3::TEXT[], $4::BYTEA[]) AS t(n, p)
                         ON CONFLICT (project_id, tree_id, name) DO NOTHING",
                        &[&project_id, &tree_id, &names, &protos],
                    )
                    .await?;
                }

                tx.execute(
                    "UPDATE trees SET ready = TRUE WHERE project_id = $1 AND tree_id = $2",
                    &[&project_id, &tree_id],
                )
                .await?;
                Ok(Ok(()))
            })
        })
        .await
    }

    async fn flush_pg_tree_chunk(
        &self,
        project_id: &str,
        chunk: &mut Vec<(&[u8], &[TreeEntry])>,
    ) -> StoreResult<()> {
        if chunk.is_empty() {
            return Ok(());
        }
        // All trees in `chunk` are mutually independent (no parent-child edges inside the chunk),
        // so sorting by `tree_id` enforces a canonical lock order across concurrent writers.
        chunk.sort_by(|a, b| a.0.cmp(b.0));

        let tree_ids: Vec<&[u8]> = chunk.iter().map(|(tid, _)| *tid).collect();
        let total_entries: usize = chunk.iter().map(|(_, entries)| entries.len()).sum();
        let mut entry_tree_ids: Vec<&[u8]> = Vec::with_capacity(total_entries);
        let mut entry_names: Vec<&str> = Vec::with_capacity(total_entries);
        let mut entry_protos_owned: Vec<Vec<u8>> = Vec::with_capacity(total_entries);
        for &(tid, entries) in chunk.iter() {
            let mut seen_names = HashSet::with_capacity(entries.len());
            for entry in entries {
                if seen_names.insert(entry.name.as_str()) {
                    entry_tree_ids.push(tid);
                    entry_names.push(entry.name.as_str());
                    entry_protos_owned.push(entry.encode_to_vec());
                }
            }
        }
        let entry_protos: Vec<&[u8]> = entry_protos_owned.iter().map(|p| p.as_slice()).collect();

        let unready_ids: HashSet<Vec<u8>> = {
            let mut conn = self.checkout_guarded_client().await?;
            let stmt = conn
                .prepare_cached(
                    "WITH ins_trees AS (
                       INSERT INTO trees (project_id, tree_id, ready)
                       SELECT $1, tid, TRUE
                       FROM UNNEST($2::BYTEA[]) AS t(tid)
                       ON CONFLICT (project_id, tree_id) DO NOTHING
                       RETURNING tree_id
                     ),
                     ins_entries AS (
                       INSERT INTO tree_entries (project_id, tree_id, name, proto_bytes)
                       SELECT $1, e.tid, e.n, e.p
                       FROM UNNEST($3::BYTEA[], $4::TEXT[], $5::BYTEA[]) AS e(tid, n, p)
                       INNER JOIN ins_trees it ON it.tree_id = e.tid
                       ON CONFLICT (project_id, tree_id, name) DO NOTHING
                     )
                     SELECT t.tid
                     FROM UNNEST($2::BYTEA[]) AS t(tid)
                     LEFT JOIN ins_trees it ON it.tree_id = t.tid
                     LEFT JOIN trees tr ON tr.project_id = $1 AND tr.tree_id = t.tid
                     WHERE it.tree_id IS NULL AND COALESCE(tr.ready, FALSE) = FALSE",
                )
                .await?;
            conn.arm_for_query("PostgreSQL write")?;
            let res = run_pg_bounded(
                "PostgreSQL write",
                conn.client().query(
                    &stmt,
                    &[
                        &project_id,
                        &tree_ids,
                        &entry_tree_ids,
                        &entry_names,
                        &entry_protos,
                    ],
                ),
            )
            .await?;
            conn.mark_clean_if_healthy(&res);
            match res {
                Ok(rows) => rows.into_iter().map(|r| r.get::<_, Vec<u8>>(0)).collect(),
                Err(err) => {
                    if err.code() == Some(&SqlState::FOREIGN_KEY_VIOLATION) {
                        return Err(StoreError::RepoNotFound {
                            repo_id: project_id.to_string(),
                            action: "writing tree".to_string(),
                        });
                    }
                    return Err(map_pg_err(err));
                }
            }
        };

        // Recover any pre-existing `ready = FALSE` (or concurrently racing) tree BEFORE returning,
        // so no later chunk containing a parent tree can commit `ready = TRUE` ahead of its child.
        if !unready_ids.is_empty() {
            for &(tid, entries) in chunk.iter() {
                if unready_ids.contains(tid) {
                    Box::pin(self.put_tree_impl(project_id, tid, entries)).await?;
                }
            }
        }
        chunk.clear();
        Ok(())
    }

    pub(super) async fn put_trees_batch_impl(
        &self,
        project_id: &str,
        trees: &[(&[u8], &[TreeEntry])],
    ) -> StoreResult<()> {
        if trees.is_empty() {
            return Ok(());
        }
        let mut seen = HashSet::with_capacity(trees.len());
        let mut pending: Vec<(&[u8], &[TreeEntry])> = Vec::new();
        let mut pending_ids: HashSet<&[u8]> = HashSet::new();
        let mut pending_entries = 0usize;
        let mut pending_bytes = 0usize;

        for &(tree_id, entries) in trees {
            if !seen.insert(tree_id) {
                continue;
            }
            if entries.len() > TREE_ENTRY_BATCH_SIZE {
                self.flush_pg_tree_chunk(project_id, &mut pending).await?;
                pending_ids.clear();
                pending_entries = 0;
                pending_bytes = 0;
                Box::pin(self.put_tree_impl(project_id, tree_id, entries)).await?;
                continue;
            }
            let tree_bytes: usize = entries
                .iter()
                .map(|e| e.name.len().saturating_add(e.encoded_len()))
                .sum();
            let depends_on_pending = tree_references_any_id(entries, &pending_ids);
            if !pending.is_empty()
                && (depends_on_pending
                    || pending.len() >= UNNEST_BATCH_SIZE
                    || pending_entries.saturating_add(entries.len()) > UNNEST_BATCH_SIZE
                    || pending_bytes.saturating_add(tree_bytes) > MAX_BATCH_PAYLOAD_BYTES)
            {
                self.flush_pg_tree_chunk(project_id, &mut pending).await?;
                pending_ids.clear();
                pending_entries = 0;
                pending_bytes = 0;
            }
            pending.push((tree_id, entries));
            pending_ids.insert(tree_id);
            pending_entries = pending_entries.saturating_add(entries.len());
            pending_bytes = pending_bytes.saturating_add(tree_bytes);
        }

        self.flush_pg_tree_chunk(project_id, &mut pending).await
    }

    pub(super) async fn find_existing_trees_impl(
        &self,
        project_id: &str,
        tree_ids: &[Vec<u8>],
    ) -> StoreResult<HashSet<Vec<u8>>> {
        if tree_ids.is_empty() {
            return Ok(HashSet::new());
        }
        let mut conn = self.checkout_guarded_client().await?;
        let stmt = conn
            .prepare_cached(
                "SELECT tree_id FROM trees
                 WHERE project_id = $1 AND ready = TRUE AND tree_id = ANY($2)",
            )
            .await?;
        let mut found = HashSet::with_capacity(tree_ids.len());
        for chunk in tree_ids.chunks(UNNEST_BATCH_SIZE) {
            conn.arm_for_query("PostgreSQL read")?;
            let res = run_pg_bounded(
                "PostgreSQL read",
                conn.client().query(&stmt, &[&project_id, &chunk]),
            )
            .await?;
            let rows = match res {
                Ok(rows) => {
                    conn.disarm_cancel_on_drop();
                    rows
                }
                Err(err) => {
                    conn.mark_clean_if_db_error(&err);
                    return Err(map_pg_err(err));
                }
            };
            for row in rows {
                found.insert(row.get::<_, Vec<u8>>(0));
            }
        }
        conn.mark_clean();
        Ok(found)
    }

    pub(super) async fn get_symlink_impl(
        &self,
        project_id: &str,
        symlink_id: &[u8],
    ) -> StoreResult<Option<String>> {
        let mut conn = self.checkout_guarded_client().await?;
        conn.arm_for_query("PostgreSQL read")?;
        let res = run_pg_bounded(
            "PostgreSQL read",
            conn.client().query_opt(
                "SELECT target FROM symlinks WHERE project_id = $1 AND symlink_id = $2",
                &[&project_id, &symlink_id],
            ),
        )
        .await?;
        conn.mark_clean_if_healthy(&res);
        let row = res.map_err(map_pg_err)?;
        Ok(row.map(|r| r.get(0)))
    }

    pub(super) async fn put_symlink_impl(
        &self,
        project_id: &str,
        symlink_id: &[u8],
        target: &str,
    ) -> StoreResult<()> {
        if target.contains('\0') {
            return Err(StoreError::InvalidArgument(
                "symlink target must not contain NUL bytes".to_string(),
            ));
        }
        let mut conn = self.checkout_guarded_client().await?;
        conn.arm_for_query("PostgreSQL write")?;
        let res = run_pg_bounded(
            "PostgreSQL write",
            conn.client().execute(
                "INSERT INTO symlinks (project_id, symlink_id, target)
                 VALUES ($1, $2, $3)
                 ON CONFLICT (project_id, symlink_id) DO NOTHING",
                &[&project_id, &symlink_id, &target],
            ),
        )
        .await?;
        conn.mark_clean_if_healthy(&res);
        if let Err(err) = res {
            if err.code() == Some(&SqlState::FOREIGN_KEY_VIOLATION) {
                return Err(StoreError::RepoNotFound {
                    repo_id: project_id.to_string(),
                    action: "writing symlink".to_string(),
                });
            }
            return Err(map_pg_err(err));
        }
        Ok(())
    }

    pub(super) async fn put_symlinks_batch_impl(
        &self,
        project_id: &str,
        symlinks: &[(&[u8], &str)],
    ) -> StoreResult<()> {
        if symlinks.is_empty() {
            return Ok(());
        }
        let mut seen = HashSet::with_capacity(symlinks.len());
        let mut deduped: Vec<(&[u8], &str)> = Vec::with_capacity(symlinks.len());
        for &(symlink_id, target) in symlinks {
            if target.contains('\0') {
                return Err(StoreError::InvalidArgument(
                    "symlink target must not contain NUL bytes".to_string(),
                ));
            }
            if seen.insert(symlink_id) {
                deduped.push((symlink_id, target));
            }
        }
        deduped.sort_by(|a, b| a.0.cmp(b.0));

        let mut conn = self.checkout_guarded_client().await?;
        let stmt = conn
            .prepare_cached(
                "INSERT INTO symlinks (project_id, symlink_id, target)
                 SELECT $1, sid, tgt
                 FROM UNNEST($2::BYTEA[], $3::TEXT[]) AS t(sid, tgt)
                 ON CONFLICT (project_id, symlink_id) DO NOTHING",
            )
            .await?;

        let mut start = 0usize;
        while start < deduped.len() {
            let mut end = start;
            let mut chunk_bytes = 0usize;
            while end < deduped.len() && end - start < UNNEST_BATCH_SIZE {
                let row_bytes = deduped[end].1.len();
                if end > start && chunk_bytes.saturating_add(row_bytes) > MAX_BATCH_PAYLOAD_BYTES {
                    break;
                }
                chunk_bytes = chunk_bytes.saturating_add(row_bytes);
                end += 1;
            }
            let slice = &deduped[start..end];
            let ids: Vec<&[u8]> = slice.iter().map(|(sid, _)| *sid).collect();
            let targets: Vec<&str> = slice.iter().map(|(_, tgt)| *tgt).collect();
            conn.arm_for_query("PostgreSQL write")?;
            let res = run_pg_bounded(
                "PostgreSQL write",
                conn.client().execute(&stmt, &[&project_id, &ids, &targets]),
            )
            .await?;
            match res {
                Ok(_) => conn.disarm_cancel_on_drop(),
                Err(err) => {
                    conn.mark_clean_if_db_error(&err);
                    if err.code() == Some(&SqlState::FOREIGN_KEY_VIOLATION) {
                        return Err(StoreError::RepoNotFound {
                            repo_id: project_id.to_string(),
                            action: "writing symlink".to_string(),
                        });
                    }
                    return Err(map_pg_err(err));
                }
            }
            start = end;
        }
        conn.mark_clean();
        Ok(())
    }

    pub(super) async fn find_existing_symlinks_impl(
        &self,
        project_id: &str,
        symlink_ids: &[Vec<u8>],
    ) -> StoreResult<HashSet<Vec<u8>>> {
        if symlink_ids.is_empty() {
            return Ok(HashSet::new());
        }
        let mut conn = self.checkout_guarded_client().await?;
        let stmt = conn
            .prepare_cached(
                "SELECT symlink_id FROM symlinks
                 WHERE project_id = $1 AND symlink_id = ANY($2)",
            )
            .await?;
        let mut found = HashSet::with_capacity(symlink_ids.len());
        for chunk in symlink_ids.chunks(UNNEST_BATCH_SIZE) {
            conn.arm_for_query("PostgreSQL read")?;
            let res = run_pg_bounded(
                "PostgreSQL read",
                conn.client().query(&stmt, &[&project_id, &chunk]),
            )
            .await?;
            let rows = match res {
                Ok(rows) => {
                    conn.disarm_cancel_on_drop();
                    rows
                }
                Err(err) => {
                    conn.mark_clean_if_db_error(&err);
                    return Err(map_pg_err(err));
                }
            };
            for row in rows {
                found.insert(row.get::<_, Vec<u8>>(0));
            }
        }
        conn.mark_clean();
        Ok(found)
    }

    pub(super) async fn get_blob_record_impl(
        &self,
        project_id: &str,
        blob_id: &[u8],
    ) -> StoreResult<Option<BlobRecord>> {
        let mut conn = self.checkout_guarded_client().await?;
        conn.arm_for_query("PostgreSQL read")?;
        let res = run_pg_bounded(
            "PostgreSQL read",
            conn.client().query_opt(
                "SELECT b.blob_id, b.content_size, b.inline_content, b.primary_location, b.replicated_locations
                 FROM blobs b
                 INNER JOIN project_blobs pb ON pb.blob_id = b.blob_id
                 WHERE pb.project_id = $1 AND b.blob_id = $2",
                &[&project_id, &blob_id],
            ),
        )
        .await?;
        conn.mark_clean_if_healthy(&res);
        let row = res.map_err(map_pg_err)?;
        row.as_ref().map(decode_blob_row).transpose()
    }

    pub(super) async fn get_blob_sizes_batch_impl(
        &self,
        project_id: &str,
        blob_ids: &[Vec<u8>],
    ) -> StoreResult<HashMap<Vec<u8>, u64>> {
        if blob_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let mut conn = self.checkout_guarded_client().await?;
        let stmt = conn
            .prepare_cached(
                "SELECT b.blob_id, b.content_size
                 FROM blobs b
                 INNER JOIN project_blobs pb ON pb.blob_id = b.blob_id
                 WHERE pb.project_id = $1 AND pb.blob_id = ANY($2)",
            )
            .await?;
        let mut sizes = HashMap::with_capacity(blob_ids.len());
        for chunk in blob_ids.chunks(UNNEST_BATCH_SIZE) {
            conn.arm_for_query("PostgreSQL read")?;
            let res = run_pg_bounded(
                "PostgreSQL read",
                conn.client().query(&stmt, &[&project_id, &chunk]),
            )
            .await?;
            let rows = match res {
                Ok(rows) => {
                    conn.disarm_cancel_on_drop();
                    rows
                }
                Err(err) => {
                    conn.mark_clean_if_db_error(&err);
                    return Err(map_pg_err(err));
                }
            };
            for row in rows {
                let bid: Vec<u8> = row.get(0);
                let sz: i64 = row.get(1);
                let Ok(size_u64) = u64::try_from(sz) else {
                    conn.mark_clean();
                    return Err(StoreError::Corruption(format!(
                        "negative PostgreSQL blob content_size {sz}"
                    )));
                };
                sizes.insert(bid, size_u64);
            }
        }
        conn.mark_clean();
        Ok(sizes)
    }

    pub(super) async fn get_global_blob_record_impl(
        &self,
        blob_id: &[u8],
    ) -> StoreResult<Option<BlobRecord>> {
        let mut conn = self.checkout_guarded_client().await?;
        conn.arm_for_query("PostgreSQL read")?;
        let res = run_pg_bounded(
            "PostgreSQL read",
            conn.client().query_opt(
                "SELECT blob_id, content_size, inline_content, primary_location, replicated_locations
                 FROM blobs WHERE blob_id = $1",
                &[&blob_id],
            ),
        )
        .await?;
        conn.mark_clean_if_healthy(&res);
        let row = res.map_err(map_pg_err)?;
        row.as_ref().map(decode_blob_row).transpose()
    }

    pub(super) async fn put_blob_record_impl(
        &self,
        project_id: &str,
        record: &BlobRecord,
    ) -> StoreResult<()> {
        let content_size_i64 = i64::try_from(record.content_size).map_err(|_| {
            StoreError::InvalidArgument(format!(
                "blob content_size {} exceeds i64::MAX",
                record.content_size
            ))
        })?;
        let project_id = project_id.to_string();
        let blob_id = record.blob_id.clone();
        let incoming_inline: Option<Vec<u8>> = record.inline_content.as_ref().map(|b| b.to_vec());
        let incoming_primary = record.primary_location.clone();
        let mut deduped_incoming = Vec::with_capacity(record.replicated_locations.len());
        for loc in &record.replicated_locations {
            if !deduped_incoming.iter().any(|l| l == loc) {
                deduped_incoming.push(loc.clone());
            }
        }

        // Fast path: insert a new blob and its project_blobs ownership link in one prepared CTE
        // round trip. Falls back to the transactional merge path if the blob already exists.
        {
            let mut conn = self.checkout_guarded_client().await?;
            let stmt = conn
                .prepare_cached(
                    "WITH ins_blob AS (
                       INSERT INTO blobs
                         (blob_id, content_size, inline_content, primary_location, replicated_locations)
                       VALUES ($1, $2, $3, $4, $5)
                       ON CONFLICT (blob_id) DO NOTHING
                       RETURNING 1
                     ),
                     ins_link AS (
                       INSERT INTO project_blobs (project_id, blob_id)
                       SELECT $6, $1 FROM ins_blob
                       ON CONFLICT (project_id, blob_id) DO NOTHING
                     )
                     SELECT EXISTS(SELECT 1 FROM ins_blob)",
                )
                .await?;
            conn.arm_for_query("PostgreSQL write")?;
            let res = run_pg_bounded(
                "PostgreSQL write",
                conn.client().query_one(
                    &stmt,
                    &[
                        &blob_id,
                        &content_size_i64,
                        &incoming_inline,
                        &incoming_primary,
                        &deduped_incoming,
                        &project_id,
                    ],
                ),
            )
            .await?;
            conn.mark_clean_if_healthy(&res);
            match res {
                Ok(row) => {
                    if row.get::<_, bool>(0) {
                        return Ok(());
                    }
                }
                Err(err) => {
                    if err.code() == Some(&SqlState::FOREIGN_KEY_VIOLATION) {
                        return Err(StoreError::RepoNotFound {
                            repo_id: project_id,
                            action: "writing blob record".to_string(),
                        });
                    }
                    return Err(map_pg_err(err));
                }
            }
        }

        self.run_tx_with_retry(|tx| {
            let project_id = project_id.clone();
            let blob_id = blob_id.clone();
            let incoming_inline = incoming_inline.clone();
            let incoming_primary = incoming_primary.clone();
            let deduped_incoming = deduped_incoming.clone();
            Box::pin(async move {
                let inserted = tx
                    .execute(
                        "INSERT INTO blobs
                         (blob_id, content_size, inline_content, primary_location, replicated_locations)
                         VALUES ($1, $2, $3, $4, $5)
                         ON CONFLICT (blob_id) DO NOTHING",
                        &[
                            &blob_id,
                            &content_size_i64,
                            &incoming_inline,
                            &incoming_primary,
                            &deduped_incoming,
                        ],
                    )
                    .await?;

                if inserted == 0 {
                    let row = tx
                        .query_one(
                            "SELECT inline_content, primary_location, replicated_locations
                             FROM blobs WHERE blob_id = $1 FOR NO KEY UPDATE",
                            &[&blob_id],
                        )
                        .await?;
                    let prev_inline: Option<Vec<u8>> = row.get(0);
                    let prev_primary: Option<String> = row.get(1);
                    let mut locs: Vec<String> = row.get(2);
                    let prev_locs_len = locs.len();
                    for loc in &deduped_incoming {
                        if !locs.iter().any(|existing| existing == loc) {
                            locs.push(loc.clone());
                        }
                    }
                    let inline_changed = prev_inline.is_none() && incoming_inline.is_some();
                    let primary_changed = prev_primary.is_none() && incoming_primary.is_some();
                    if inline_changed || primary_changed || locs.len() != prev_locs_len {
                        let merged_inline = prev_inline.or(incoming_inline);
                        let merged_primary = prev_primary.or(incoming_primary);
                        tx.execute(
                            "UPDATE blobs
                             SET inline_content = $1, primary_location = $2, replicated_locations = $3
                             WHERE blob_id = $4",
                            &[&merged_inline, &merged_primary, &locs, &blob_id],
                        )
                        .await?;
                    }
                }

                if let Err(err) = tx
                    .execute(
                        "INSERT INTO project_blobs (project_id, blob_id) VALUES ($1, $2)
                         ON CONFLICT (project_id, blob_id) DO NOTHING",
                        &[&project_id, &blob_id],
                    )
                    .await
                {
                    if err.code() == Some(&SqlState::FOREIGN_KEY_VIOLATION) {
                        return Ok(Err(StoreError::RepoNotFound {
                            repo_id: project_id,
                            action: "writing blob record".to_string(),
                        }));
                    }
                    return Err(err);
                }
                Ok(Ok(()))
            })
        })
        .await
    }

    pub(super) async fn put_blob_records_batch_impl(
        &self,
        project_id: &str,
        records: &[BlobRecord],
    ) -> StoreResult<()> {
        if records.is_empty() {
            return Ok(());
        }
        for record in records {
            i64::try_from(record.content_size).map_err(|_| {
                StoreError::InvalidArgument(format!(
                    "blob content_size {} exceeds i64::MAX",
                    record.content_size
                ))
            })?;
        }

        // Deduplicate & merge duplicates in memory and sort by blob_id so concurrent batch
        // writers never trigger SQLSTATE 21000 or 40P01 lock-order deadlocks.
        let merged = merge_blob_records_by_id(records, true);

        let mut start = 0usize;
        while start < merged.len() {
            let mut end = start;
            let mut chunk_bytes = 0usize;
            while end < merged.len() && end - start < UNNEST_BATCH_SIZE {
                let rec = &merged[end];
                let row_bytes = rec
                    .inline_content
                    .as_ref()
                    .map_or(0, |b| b.len())
                    .saturating_add(rec.primary_location.as_ref().map_or(0, String::len))
                    .saturating_add(
                        rec.replicated_locations
                            .iter()
                            .map(String::len)
                            .sum::<usize>(),
                    );
                if end > start && chunk_bytes.saturating_add(row_bytes) > MAX_BATCH_PAYLOAD_BYTES {
                    break;
                }
                chunk_bytes = chunk_bytes.saturating_add(row_bytes);
                end += 1;
            }
            let chunk = &merged[start..end];
            start = end;

            let locs_json: Vec<String> = chunk
                .iter()
                .map(|r| {
                    serde_json::to_string(&r.replicated_locations).map_err(|e| {
                        StoreError::Corruption(format!(
                            "failed to serialize replicated_locations: {e}"
                        ))
                    })
                })
                .collect::<StoreResult<Vec<_>>>()?;

            // Fast path: insert new blobs and their project_blobs links in one prepared CTE.
            let inserted_ids: HashSet<Vec<u8>> = {
                let blob_ids: Vec<&[u8]> = chunk.iter().map(|r| r.blob_id.as_slice()).collect();
                let sizes: Vec<i64> = chunk.iter().map(|r| r.content_size as i64).collect();
                let inlines: Vec<Option<&[u8]>> =
                    chunk.iter().map(|r| r.inline_content.as_deref()).collect();
                let primaries: Vec<Option<&str>> = chunk
                    .iter()
                    .map(|r| r.primary_location.as_deref())
                    .collect();
                let mut conn = self.checkout_guarded_client().await?;
                let stmt = conn
                    .prepare_cached(
                        "WITH ins_blobs AS (
                           INSERT INTO blobs
                             (blob_id, content_size, inline_content, primary_location, replicated_locations)
                           SELECT
                             b.bid,
                             b.sz,
                             b.inl,
                             b.prim,
                             ARRAY(SELECT jsonb_array_elements_text(b.locs_json::jsonb))
                           FROM UNNEST($2::BYTEA[], $3::BIGINT[], $4::BYTEA[], $5::TEXT[], $6::TEXT[])
                             AS b(bid, sz, inl, prim, locs_json)
                           ON CONFLICT (blob_id) DO NOTHING
                           RETURNING blob_id
                         ),
                         ins_links AS (
                           INSERT INTO project_blobs (project_id, blob_id)
                           SELECT $1, blob_id FROM ins_blobs
                           ON CONFLICT (project_id, blob_id) DO NOTHING
                         )
                         SELECT blob_id FROM ins_blobs",
                    )
                    .await?;
                conn.arm_for_query("PostgreSQL write")?;
                let res = run_pg_bounded(
                    "PostgreSQL write",
                    conn.client().query(
                        &stmt,
                        &[
                            &project_id,
                            &blob_ids,
                            &sizes,
                            &inlines,
                            &primaries,
                            &locs_json,
                        ],
                    ),
                )
                .await?;
                conn.mark_clean_if_healthy(&res);
                match res {
                    Ok(rows) => rows.into_iter().map(|r| r.get::<_, Vec<u8>>(0)).collect(),
                    Err(err) => {
                        if err.code() == Some(&SqlState::FOREIGN_KEY_VIOLATION) {
                            return Err(StoreError::RepoNotFound {
                                repo_id: project_id.to_string(),
                                action: "writing blob record".to_string(),
                            });
                        }
                        return Err(map_pg_err(err));
                    }
                }
            };

            if inserted_ids.len() == chunk.len() {
                continue;
            }

            let remaining: Arc<Vec<(BlobRecord, String)>> = Arc::new(
                chunk
                    .iter()
                    .zip(locs_json)
                    .filter(|(rec, _)| !inserted_ids.contains(&rec.blob_id))
                    .map(|(rec, json)| (rec.clone(), json))
                    .collect(),
            );
            let project_id_owned = project_id.to_string();

            self.run_tx_with_retry(|tx| {
                let project_id = project_id_owned.clone();
                let remaining = Arc::clone(&remaining);
                Box::pin(async move {
                    let rem_ids: Vec<&[u8]> =
                        remaining.iter().map(|(r, _)| r.blob_id.as_slice()).collect();
                    let rem_sizes: Vec<i64> =
                        remaining.iter().map(|(r, _)| r.content_size as i64).collect();
                    let rem_inlines: Vec<Option<&[u8]>> = remaining
                        .iter()
                        .map(|(r, _)| r.inline_content.as_deref())
                        .collect();
                    let rem_primaries: Vec<Option<&str>> = remaining
                        .iter()
                        .map(|(r, _)| r.primary_location.as_deref())
                        .collect();
                    let rem_locs_json: Vec<&str> =
                        remaining.iter().map(|(_, j)| j.as_str()).collect();

                    tx.execute(
                        "INSERT INTO blobs
                           (blob_id, content_size, inline_content, primary_location, replicated_locations)
                         SELECT
                           b.bid,
                           b.sz,
                           b.inl,
                           b.prim,
                           ARRAY(SELECT jsonb_array_elements_text(b.locs_json::jsonb))
                         FROM UNNEST($1::BYTEA[], $2::BIGINT[], $3::BYTEA[], $4::TEXT[], $5::TEXT[])
                           AS b(bid, sz, inl, prim, locs_json)
                         ON CONFLICT (blob_id) DO UPDATE SET
                           inline_content = COALESCE(blobs.inline_content, EXCLUDED.inline_content),
                           primary_location = COALESCE(blobs.primary_location, EXCLUDED.primary_location),
                           replicated_locations = ARRAY(
                             SELECT DISTINCT loc COLLATE \"C\"
                             FROM unnest(blobs.replicated_locations || EXCLUDED.replicated_locations) AS u(loc)
                             ORDER BY loc COLLATE \"C\"
                           )
                         WHERE (blobs.inline_content IS NULL AND EXCLUDED.inline_content IS NOT NULL)
                            OR (blobs.primary_location IS NULL AND EXCLUDED.primary_location IS NOT NULL)
                            OR NOT (blobs.replicated_locations @> EXCLUDED.replicated_locations)",
                        &[
                            &rem_ids,
                            &rem_sizes,
                            &rem_inlines,
                            &rem_primaries,
                            &rem_locs_json,
                        ],
                    )
                    .await?;

                    if let Err(err) = tx
                        .execute(
                            "INSERT INTO project_blobs (project_id, blob_id)
                             SELECT $1, bid
                             FROM UNNEST($2::BYTEA[]) AS t(bid)
                             ON CONFLICT (project_id, blob_id) DO NOTHING",
                            &[&project_id, &rem_ids],
                        )
                        .await
                    {
                        if err.code() == Some(&SqlState::FOREIGN_KEY_VIOLATION)
                            && err.as_db_error().and_then(|d| d.constraint())
                                != Some("project_blobs_blob_id_fkey")
                        {
                            return Ok(Err(StoreError::RepoNotFound {
                                repo_id: project_id,
                                action: "writing blob record".to_string(),
                            }));
                        }
                        return Err(err);
                    }
                    Ok(Ok(()))
                })
            })
            .await?;
        }

        Ok(())
    }

    pub(super) async fn add_blob_replica_location_impl(
        &self,
        blob_id: &[u8],
        location: &str,
    ) -> StoreResult<()> {
        let blob_id = blob_id.to_vec();
        let location = location.to_string();
        self.run_tx_with_retry(|tx| {
            let blob_id = blob_id.clone();
            let location = location.clone();
            Box::pin(async move {
                let row = tx
                    .query_opt(
                        "SELECT replicated_locations FROM blobs WHERE blob_id = $1 FOR NO KEY UPDATE",
                        &[&blob_id],
                    )
                    .await?;
                if let Some(row) = row {
                    let mut locations: Vec<String> = row.get(0);
                    if !locations.iter().any(|l| l == &location) {
                        locations.push(location);
                        tx.execute(
                            "UPDATE blobs SET replicated_locations = $1 WHERE blob_id = $2",
                            &[&locations, &blob_id],
                        )
                        .await?;
                    }
                }
                Ok(Ok(()))
            })
        })
        .await
    }
}
