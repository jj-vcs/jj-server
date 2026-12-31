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

//! PostgreSQL workspace state persistence, compare-and-swap updates, and keyset pagination.
//!
//! # Concurrency and Merge Invariants
//! Serializes compare-and-swap updates with `FOR UPDATE` row locks and uses `ON CONFLICT DO
//! NOTHING` create-only races to distinguish idempotent retries from conflicting creations
//! without requiring `SERIALIZABLE` isolation. Keyset pagination orders by `COLLATE "C"`.

use jj_server_common::workspace::WorkspaceState;
use tokio_postgres::error::SqlState;

use super::PostgresMetadataStore;
use super::codec::{current_unix_millis, decode_workspace_row, map_pg_err};
use super::pool::run_pg_bounded;
use crate::store::{Receipted, RequestReceipt, StoreError, StoreResult};

/// The body of `put_workspace_cas_inner`, in the caller's transaction: checks the repository's
/// project binding, that `required_op_id` exists, and the compare-and-swap precondition, then
/// writes the record (`ws`, normalized) unless it already equals it. Returns whether it wrote it.
#[allow(deprecated)]
pub(super) async fn put_workspace_cas_in_tx(
    tx: &tokio_postgres::Transaction<'_>,
    expected_project_id: Option<&str>,
    ws: &WorkspaceState,
    expected_op: Option<&[u8]>,
    required_op_id: Option<&[u8]>,
    updated_at: i64,
) -> Result<StoreResult<bool>, tokio_postgres::Error> {
    if let Err(err) = verify_workspace_repo_in_tx(tx, &ws.repo_id, expected_project_id).await? {
        return Ok(Err(err));
    }
    put_checked_workspace_cas_in_tx(
        tx,
        ws,
        expected_project_id.is_some(),
        expected_op,
        required_op_id,
        updated_at,
    )
    .await
}

/// The project check of [`put_workspace_cas_in_tx`]: with `expected_project_id`, the
/// repository exists and belongs to it. Without one, there is nothing to check.
async fn verify_workspace_repo_in_tx(
    tx: &tokio_postgres::Transaction<'_>,
    repo_id: &str,
    expected_project_id: Option<&str>,
) -> Result<StoreResult<()>, tokio_postgres::Error> {
    let Some(exp_proj) = expected_project_id else {
        return Ok(Ok(()));
    };
    let row = tx
        .query_opt(
            "SELECT project_id FROM repositories WHERE repo_id = $1 FOR KEY SHARE",
            &[&repo_id],
        )
        .await?;
    let actual: Option<String> = row.map(|r| r.get(0));
    Ok(crate::store::verify_optional_repo_project(
        repo_id,
        actual.as_deref(),
        Some(exp_proj),
        "updating workspaces",
    ))
}

/// The rest of [`put_workspace_cas_in_tx`], after [`verify_workspace_repo_in_tx`] passed. `repo_checked`
/// says that it found the repository (it does only with a project to check).
async fn put_checked_workspace_cas_in_tx(
    tx: &tokio_postgres::Transaction<'_>,
    ws: &WorkspaceState,
    repo_checked: bool,
    expected_op: Option<&[u8]>,
    required_op_id: Option<&[u8]>,
    updated_at: i64,
) -> Result<StoreResult<bool>, tokio_postgres::Error> {
    if let Some(op_id) = required_op_id {
        let exists = tx
            .query_opt(
                "SELECT 1 FROM operations WHERE repo_id = $1 AND op_id = $2",
                &[&ws.repo_id, &op_id],
            )
            .await?;
        if exists.is_none() {
            return Ok(Err(StoreError::MissingDependency {
                parent_kind: "workspace",
                missing_kind: "operation",
                id_hex: hex::encode(op_id),
            }));
        }
    }

    let Some(exp) = expected_op else {
        match tx
            .execute(
                "INSERT INTO workspaces
                 (repo_id, workspace_name, \"user\", operation_id, commit_id,
                  tree_ids, conflict_labels, sparse_patterns, sparse_patterns_set, updated_at)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                 ON CONFLICT (repo_id, workspace_name) DO UPDATE SET
                   \"user\" = EXCLUDED.\"user\",
                   operation_id = EXCLUDED.operation_id,
                   commit_id = EXCLUDED.commit_id,
                   tree_ids = EXCLUDED.tree_ids,
                   conflict_labels = EXCLUDED.conflict_labels,
                   sparse_patterns = EXCLUDED.sparse_patterns,
                   sparse_patterns_set = EXCLUDED.sparse_patterns_set,
                   updated_at = EXCLUDED.updated_at",
                &[
                    &ws.repo_id,
                    &ws.workspace_name,
                    &ws.user,
                    &ws.operation_id,
                    &ws.commit_id,
                    &ws.tree_ids,
                    &ws.conflict_labels,
                    &ws.sparse_patterns,
                    &ws.sparse_patterns_set,
                    &updated_at,
                ],
            )
            .await
        {
            Ok(_) => return Ok(Ok(true)),
            Err(err) if err.code() == Some(&SqlState::FOREIGN_KEY_VIOLATION) => {
                return Ok(Err(StoreError::RepoNotFound {
                    repo_id: ws.repo_id.clone(),
                    action: "updating workspaces".to_string(),
                }));
            }
            Err(err) => return Err(err),
        }
    };

    let row = tx
        .query_opt(
            "SELECT \"user\", operation_id, commit_id, tree_ids, conflict_labels, sparse_patterns, sparse_patterns_set
             FROM workspaces
             WHERE repo_id = $1 AND workspace_name = $2
             FOR UPDATE",
            &[&ws.repo_id, &ws.workspace_name],
        )
        .await?;

    let existing = row.map(|r| {
        decode_workspace_row(
            ws.repo_id.clone(),
            r.get(0),
            ws.workspace_name.clone(),
            &r,
            1,
        )
    });

    if existing.is_none() && !repo_checked {
        let repo_exists = tx
            .query_opt(
                "SELECT 1 FROM repositories WHERE repo_id = $1",
                &[&ws.repo_id],
            )
            .await?;
        if repo_exists.is_none() {
            return Ok(Err(StoreError::RepoNotFound {
                repo_id: ws.repo_id.clone(),
                action: "updating workspaces".to_string(),
            }));
        }
    }

    match crate::store::check_workspace_cas_precondition(existing.as_ref(), ws, Some(exp)) {
        Ok(true) => return Ok(Ok(false)),
        Ok(false) => {}
        Err(err) => return Ok(Err(err)),
    }

    if existing.is_some() {
        tx.execute(
            "UPDATE workspaces
             SET \"user\" = $3, operation_id = $4, commit_id = $5, tree_ids = $6,
                 conflict_labels = $7, sparse_patterns = $8,
                 sparse_patterns_set = $9, updated_at = $10
             WHERE repo_id = $1 AND workspace_name = $2",
            &[
                &ws.repo_id,
                &ws.workspace_name,
                &ws.user,
                &ws.operation_id,
                &ws.commit_id,
                &ws.tree_ids,
                &ws.conflict_labels,
                &ws.sparse_patterns,
                &ws.sparse_patterns_set,
                &updated_at,
            ],
        )
        .await?;
        return Ok(Ok(true));
    }

    // Create-only CAS: DO NOTHING lets us distinguish concurrent identical retry
    // from a conflicting create without requiring SERIALIZABLE isolation.
    let inserted = match tx
        .execute(
            "INSERT INTO workspaces
             (repo_id, workspace_name, \"user\", operation_id, commit_id,
              tree_ids, conflict_labels, sparse_patterns, sparse_patterns_set, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
             ON CONFLICT (repo_id, workspace_name) DO NOTHING",
            &[
                &ws.repo_id,
                &ws.workspace_name,
                &ws.user,
                &ws.operation_id,
                &ws.commit_id,
                &ws.tree_ids,
                &ws.conflict_labels,
                &ws.sparse_patterns,
                &ws.sparse_patterns_set,
                &updated_at,
            ],
        )
        .await
    {
        Ok(n) => n,
        Err(err) if err.code() == Some(&SqlState::FOREIGN_KEY_VIOLATION) => {
            return Ok(Err(StoreError::RepoNotFound {
                repo_id: ws.repo_id.clone(),
                action: "updating workspaces".to_string(),
            }));
        }
        Err(err) => return Err(err),
    };

    if inserted == 0 {
        let raced_row = tx
            .query_opt(
                "SELECT \"user\", operation_id, commit_id, tree_ids, conflict_labels, sparse_patterns, sparse_patterns_set
                 FROM workspaces
                 WHERE repo_id = $1 AND workspace_name = $2
                 FOR UPDATE",
                &[&ws.repo_id, &ws.workspace_name],
            )
            .await?;
        let raced = raced_row.map(|r| {
            decode_workspace_row(
                ws.repo_id.clone(),
                r.get(0),
                ws.workspace_name.clone(),
                &r,
                1,
            )
        });
        match crate::store::check_workspace_cas_precondition(raced.as_ref(), ws, Some(exp)) {
            Ok(true) => return Ok(Ok(false)),
            Ok(false) => {
                return Ok(Err(StoreError::CasConflict(format!(
                    "workspace '{}' creation raced in repo '{}'",
                    ws.workspace_name, ws.repo_id
                ))));
            }
            Err(err) => return Ok(Err(err)),
        }
    }
    Ok(Ok(true))
}

impl PostgresMetadataStore {
    #[allow(deprecated)]
    pub(super) async fn put_workspace_cas_inner(
        &self,
        expected_project_id: Option<&str>,
        workspace: &WorkspaceState,
        expected_operation_id: Option<&[u8]>,
        require_operation_exists: bool,
        receipt: Option<&RequestReceipt>,
    ) -> StoreResult<Receipted<()>> {
        let receipt = receipt.cloned();
        let mut normalized = workspace.clone();
        if normalized.tree_ids.is_empty() && !normalized.tree_id.is_empty() {
            normalized.tree_ids = vec![normalized.tree_id.clone()];
        } else if normalized.tree_id.is_empty()
            && let Some(first) = normalized.tree_ids.first()
        {
            normalized.tree_id = first.clone();
        }
        let expected_project_id = expected_project_id.map(str::to_string);
        let expected_op = expected_operation_id.map(|b| b.to_vec());
        let required_op_id = (require_operation_exists
            && !normalized.operation_id.is_empty()
            && normalized.operation_id.as_slice() != jj_server_common::ROOT_OPERATION_ID_BYTES)
            .then(|| normalized.operation_id.clone());
        let updated_at = current_unix_millis();

        self.run_tx_with_retry(|tx| {
            let ws = normalized.clone();
            let expected_project_id = expected_project_id.clone();
            let expected_op = expected_op.clone();
            let receipt = receipt.clone();
            let required_op_id = required_op_id.clone();
            Box::pin(async move {
                // The project check comes before the receipt, so a replay fails like the call
                // would on a repository of another project.
                if let Err(err) =
                    verify_workspace_repo_in_tx(tx, &ws.repo_id, expected_project_id.as_deref())
                        .await?
                {
                    return Ok(Err(err));
                }
                if let Some(receipt) = &receipt {
                    match super::receipts::claim_receipt(
                        tx,
                        &ws.repo_id,
                        receipt,
                        "updating workspaces",
                    )
                    .await?
                    {
                        Ok(None) => {}
                        Ok(Some(_)) => return Ok(Ok(Receipted::replay(()))),
                        Err(err) => return Ok(Err(err)),
                    }
                }
                let written = match put_checked_workspace_cas_in_tx(
                    tx,
                    &ws,
                    expected_project_id.is_some(),
                    expected_op.as_deref(),
                    required_op_id.as_deref(),
                    updated_at,
                )
                .await?
                {
                    Ok(written) => written,
                    Err(err) => return Ok(Err(err)),
                };
                if let Some(receipt) = &receipt {
                    super::receipts::finish_receipt(tx, &ws.repo_id, receipt, &[]).await?;
                }
                Ok(Ok(Receipted::ran((), written)))
            })
        })
        .await
    }

    pub(super) async fn get_workspace_impl(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<Option<WorkspaceState>> {
        let mut conn = self.checkout_guarded_client().await?;
        conn.arm_for_query("PostgreSQL read")?;
        let res = run_pg_bounded(
            "PostgreSQL read",
            conn.client().query_opt(
                "SELECT \"user\", operation_id, commit_id, tree_ids, conflict_labels, sparse_patterns, sparse_patterns_set
                 FROM workspaces
                 WHERE repo_id = $1 AND workspace_name = $2",
                &[&repo_id, &workspace_name],
            ),
        )
        .await?;
        conn.mark_clean_if_healthy(&res);
        let row = res.map_err(map_pg_err)?;
        Ok(row.map(|r| {
            decode_workspace_row(
                repo_id.to_string(),
                r.get(0),
                workspace_name.to_string(),
                &r,
                1,
            )
        }))
    }

    pub(super) async fn get_repo_project_and_workspace_impl(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<Option<(String, Option<WorkspaceState>)>> {
        let mut conn = self.checkout_guarded_client().await?;
        let stmt = conn
            .prepare_cached(
                "SELECT r.project_id,
                        w.\"user\", w.operation_id, w.commit_id, w.tree_ids,
                        w.conflict_labels, w.sparse_patterns, w.sparse_patterns_set
                 FROM repositories r
                 LEFT JOIN workspaces w
                   ON w.repo_id = r.repo_id AND w.workspace_name = $2
                 WHERE r.repo_id = $1",
            )
            .await?;
        conn.arm_for_query("PostgreSQL read")?;
        let res = run_pg_bounded(
            "PostgreSQL read",
            conn.client().query_opt(&stmt, &[&repo_id, &workspace_name]),
        )
        .await?;
        conn.mark_clean_if_healthy(&res);
        let row = res.map_err(map_pg_err)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let project_id: String = row.get(0);
        let user: Option<String> = row.get(1);
        let ws = user.map(|user| {
            decode_workspace_row(
                repo_id.to_string(),
                user,
                workspace_name.to_string(),
                &row,
                2,
            )
        });
        Ok(Some((project_id, ws)))
    }

    pub(super) async fn list_workspaces_impl(
        &self,
        repo_id: &str,
    ) -> StoreResult<Vec<WorkspaceState>> {
        let mut conn = self.checkout_guarded_client().await?;
        conn.arm_for_query("PostgreSQL read")?;
        let res = run_pg_bounded(
            "PostgreSQL read",
            conn.client().query(
                "SELECT \"user\", workspace_name, operation_id, commit_id, tree_ids,
                        conflict_labels, sparse_patterns, sparse_patterns_set
                 FROM workspaces
                 WHERE repo_id = $1
                 ORDER BY workspace_name COLLATE \"C\" ASC",
                &[&repo_id],
            ),
        )
        .await?;
        conn.mark_clean_if_healthy(&res);
        let rows = res.map_err(map_pg_err)?;
        Ok(rows
            .into_iter()
            .map(|r| decode_workspace_row(repo_id.to_string(), r.get(0), r.get(1), &r, 2))
            .collect())
    }

    pub(super) async fn list_workspaces_page_impl(
        &self,
        repo_id: &str,
        after_workspace_name: Option<&str>,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> StoreResult<(Vec<WorkspaceState>, bool)> {
        if limit == 0 {
            return Ok((Vec::new(), false));
        }
        let fetch_limit = i64::try_from(limit.saturating_add(1)).unwrap_or(i64::MAX);
        let mut conn = self.checkout_guarded_client().await?;
        conn.arm_for_query("PostgreSQL read")?;
        let res = match after_workspace_name {
            Some(after_ws) => {
                run_pg_bounded(
                    "PostgreSQL read",
                    conn.client().query(
                        "SELECT \"user\", workspace_name, operation_id, commit_id, tree_ids,
                                conflict_labels, sparse_patterns, sparse_patterns_set
                         FROM workspaces
                         WHERE repo_id = $1
                           AND workspace_name COLLATE \"C\" > $2::TEXT COLLATE \"C\"
                         ORDER BY workspace_name COLLATE \"C\" ASC
                         LIMIT $3",
                        &[&repo_id, &after_ws, &fetch_limit],
                    ),
                )
                .await?
            }
            None => {
                run_pg_bounded(
                    "PostgreSQL read",
                    conn.client().query(
                        "SELECT \"user\", workspace_name, operation_id, commit_id, tree_ids,
                                conflict_labels, sparse_patterns, sparse_patterns_set
                         FROM workspaces
                         WHERE repo_id = $1
                         ORDER BY workspace_name COLLATE \"C\" ASC
                         LIMIT $2",
                        &[&repo_id, &fetch_limit],
                    ),
                )
                .await?
            }
        };
        conn.mark_clean_if_healthy(&res);
        let rows = res.map_err(map_pg_err)?;
        let mut out = Vec::new();
        let mut response_bytes = 0usize;
        let mut has_more = false;
        for row in rows {
            let ws = decode_workspace_row(repo_id.to_string(), row.get(0), row.get(1), &row, 2);
            let entry_bytes = crate::store::workspace_list_entry_bytes(&ws);
            if out.len() >= limit
                || max_bytes.is_some_and(|cap| {
                    !out.is_empty() && response_bytes.saturating_add(entry_bytes) > cap
                })
            {
                has_more = true;
                break;
            }
            response_bytes = response_bytes.saturating_add(entry_bytes);
            out.push(ws);
        }
        Ok((out, has_more))
    }

    pub(super) async fn list_workspaces_page_for_project_impl(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        after_workspace_name: Option<&str>,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> StoreResult<(Vec<WorkspaceState>, bool)> {
        let fetch_limit = if limit == 0 {
            0i64
        } else {
            i64::try_from(limit.saturating_add(1)).unwrap_or(i64::MAX)
        };
        let mut conn = self.checkout_guarded_client().await?;
        conn.arm_for_query("PostgreSQL read")?;
        let res = match after_workspace_name {
            Some(after_ws) => {
                run_pg_bounded(
                    "PostgreSQL read",
                    conn.client().query(
                        "SELECT r.project_id, w.\"user\", w.workspace_name, w.operation_id,
                                w.commit_id, w.tree_ids, w.conflict_labels,
                                w.sparse_patterns, w.sparse_patterns_set
                         FROM repositories r
                         LEFT JOIN LATERAL (
                           SELECT \"user\", workspace_name, operation_id, commit_id, tree_ids,
                                  conflict_labels, sparse_patterns, sparse_patterns_set
                           FROM workspaces
                           WHERE repo_id = r.repo_id
                             AND r.project_id = $2
                             AND workspace_name COLLATE \"C\" > $3::TEXT COLLATE \"C\"
                           ORDER BY workspace_name COLLATE \"C\" ASC
                           LIMIT $4
                         ) w ON TRUE
                         WHERE r.repo_id = $1
                         ORDER BY w.workspace_name COLLATE \"C\" ASC",
                        &[&repo_id, &expected_project_id, &after_ws, &fetch_limit],
                    ),
                )
                .await?
            }
            None => {
                run_pg_bounded(
                    "PostgreSQL read",
                    conn.client().query(
                        "SELECT r.project_id, w.\"user\", w.workspace_name, w.operation_id,
                                w.commit_id, w.tree_ids, w.conflict_labels,
                                w.sparse_patterns, w.sparse_patterns_set
                         FROM repositories r
                         LEFT JOIN LATERAL (
                           SELECT \"user\", workspace_name, operation_id, commit_id, tree_ids,
                                  conflict_labels, sparse_patterns, sparse_patterns_set
                           FROM workspaces
                           WHERE repo_id = r.repo_id
                             AND r.project_id = $2
                           ORDER BY workspace_name COLLATE \"C\" ASC
                           LIMIT $3
                         ) w ON TRUE
                         WHERE r.repo_id = $1
                         ORDER BY w.workspace_name COLLATE \"C\" ASC",
                        &[&repo_id, &expected_project_id, &fetch_limit],
                    ),
                )
                .await?
            }
        };
        conn.mark_clean_if_healthy(&res);
        let rows = res.map_err(map_pg_err)?;
        let actual_project: Option<String> = rows.first().map(|r| r.get(0));
        crate::store::verify_optional_repo_project(
            repo_id,
            actual_project.as_deref(),
            Some(expected_project_id),
            "listing workspaces",
        )?;
        if limit == 0 {
            return Ok((Vec::new(), false));
        }
        let mut out = Vec::new();
        let mut response_bytes = 0usize;
        let mut has_more = false;
        for row in rows {
            let Some(ws_name): Option<String> = row.get(2) else {
                continue;
            };
            let ws = decode_workspace_row(repo_id.to_string(), row.get(1), ws_name, &row, 3);
            let entry_bytes = crate::store::workspace_list_entry_bytes(&ws);
            if out.len() >= limit
                || max_bytes.is_some_and(|cap| {
                    !out.is_empty() && response_bytes.saturating_add(entry_bytes) > cap
                })
            {
                has_more = true;
                break;
            }
            response_bytes = response_bytes.saturating_add(entry_bytes);
            out.push(ws);
        }
        Ok((out, has_more))
    }

    pub(super) async fn delete_workspace_impl(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<bool> {
        let mut conn = self.checkout_guarded_client().await?;
        conn.arm_for_query("PostgreSQL write")?;
        let res = run_pg_bounded(
            "PostgreSQL write",
            conn.client().execute(
                "DELETE FROM workspaces
                 WHERE repo_id = $1 AND workspace_name = $2",
                &[&repo_id, &workspace_name],
            ),
        )
        .await?;
        conn.mark_clean_if_healthy(&res);
        let removed = res.map_err(map_pg_err)?;
        Ok(removed > 0)
    }

    pub(super) async fn delete_workspace_for_project_impl(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        workspace_name: &str,
        receipt: Option<&RequestReceipt>,
    ) -> StoreResult<Receipted<bool>> {
        if let Some(receipt) = receipt {
            return self
                .delete_workspace_with_receipt(
                    repo_id,
                    expected_project_id,
                    workspace_name,
                    receipt,
                )
                .await;
        }
        let mut conn = self.checkout_guarded_client().await?;
        let stmt = conn
            .prepare_cached(
                "WITH repo AS (
                   SELECT project_id FROM repositories WHERE repo_id = $1 FOR KEY SHARE
                 ),
                 del AS (
                   DELETE FROM workspaces w
                   USING repo
                   WHERE w.repo_id = $1
                     AND w.workspace_name = $2
                     AND repo.project_id = $3
                   RETURNING 1
                 )
                 SELECT
                   (SELECT project_id FROM repo),
                   EXISTS(SELECT 1 FROM del)",
            )
            .await?;
        conn.arm_for_query("PostgreSQL write")?;
        let res = run_pg_bounded(
            "PostgreSQL write",
            conn.client()
                .query_one(&stmt, &[&repo_id, &workspace_name, &expected_project_id]),
        )
        .await?;
        conn.mark_clean_if_healthy(&res);
        let row = res.map_err(map_pg_err)?;
        let actual_project: Option<String> = row.get(0);
        let deleted: bool = row.get(1);
        crate::store::verify_optional_repo_project(
            repo_id,
            actual_project.as_deref(),
            Some(expected_project_id),
            "deleting workspaces",
        )?;
        Ok(Receipted::fresh(deleted))
    }

    /// [`Self::delete_workspace_for_project_impl`] with a receipt, in one transaction: a retry
    /// replays the stored answer and deletes nothing.
    async fn delete_workspace_with_receipt(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        workspace_name: &str,
        receipt: &RequestReceipt,
    ) -> StoreResult<Receipted<bool>> {
        let repo_id = repo_id.to_string();
        let expected_project_id = expected_project_id.to_string();
        let workspace_name = workspace_name.to_string();
        let receipt = receipt.clone();
        self.run_tx_with_retry(|tx| {
            let repo_id = repo_id.clone();
            let expected_project_id = expected_project_id.clone();
            let workspace_name = workspace_name.clone();
            let receipt = receipt.clone();
            Box::pin(async move {
                let actual_project: Option<String> = tx
                    .query_opt(
                        "SELECT project_id FROM repositories WHERE repo_id = $1 FOR KEY SHARE",
                        &[&repo_id],
                    )
                    .await?
                    .map(|row| row.get(0));
                if let Err(err) = crate::store::verify_optional_repo_project(
                    &repo_id,
                    actual_project.as_deref(),
                    Some(&expected_project_id),
                    "deleting workspaces",
                ) {
                    return Ok(Err(err));
                }
                match super::receipts::claim_receipt(tx, &repo_id, &receipt, "deleting workspaces")
                    .await?
                {
                    Ok(None) => {}
                    Ok(Some(response)) => {
                        return Ok(crate::store::receipts::decode_deleted(&response)
                            .map(Receipted::replay));
                    }
                    Err(err) => return Ok(Err(err)),
                }
                let removed = tx
                    .execute(
                        "DELETE FROM workspaces WHERE repo_id = $1 AND workspace_name = $2",
                        &[&repo_id, &workspace_name],
                    )
                    .await?;
                super::receipts::finish_receipt(
                    tx,
                    &repo_id,
                    &receipt,
                    &crate::store::receipts::encode_deleted(removed > 0),
                )
                .await?;
                Ok(Ok(Receipted::fresh(removed > 0)))
            })
        })
        .await
    }
}
