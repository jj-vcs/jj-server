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

//! PostgreSQL 17 project default-bookmark and global bookmark persistence with CAS history.
//!
//! # Authority and Crash-Safety Ordering
//! Runs mutable transitions under `READ COMMITTED` via `run_tx_with_retry` (retrying
//! `40001`/`40P01` with jitter), checking project and commit existence before atomically
//! mutating `global_bookmarks` and appending a UUIDv4-keyed `global_bookmark_history` row.
//!
//! # Concurrency and Merge Invariants
//! Acquires locks in strict `projects` -> `global_bookmarks` -> `global_bookmark_history`
//! order (`FOR KEY SHARE` on `projects` during policy updates, `FOR SHARE` on `projects`
//! during `set_global_bookmark_cas` and `delete_global_bookmark_cas`, `FOR NO KEY UPDATE` on
//! `projects` during `set_project_default_bookmark`, `FOR UPDATE` on `global_bookmarks`).
//! Constrained create races map `ON CONFLICT DO NOTHING` and history unique violations to
//! [`StoreError::CasConflict`], while unconstrained creates retry bounded loops to re-lock
//! the created row `FOR UPDATE` without blanket `SERIALIZABLE`. Listings order by `COLLATE "C"`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio_postgres::error::SqlState;
use tokio_postgres::types::ToSql;
use tokio_postgres::{Row, Transaction};

use super::PostgresMetadataStore;
use super::codec::map_pg_err;
use super::pool::{run_pg_bounded, sleep_tx_retry_backoff};
use crate::store::{
    DeleteGlobalBookmarkInput, GlobalBookmarkEventKind, GlobalBookmarkHistoryRecord,
    GlobalBookmarkPolicy, GlobalBookmarkRecord, SetGlobalBookmarkInput, SetGlobalBookmarkOutcome,
    StoreError, StoreResult, UpdateGlobalBookmarkPolicyInput, check_expected_is_default,
    check_global_bookmark_cas, decode_history_entry_id, decode_sql_u64_version,
    effective_default_bookmark, encode_sql_u64_version, is_global_bookmark_set_noop,
    new_history_entry_id, next_bookmark_version, resolve_create_policy, utf8_prefix_upper_bound,
    validate_bookmark_commit_id, validate_bookmark_name, validate_global_bookmark_cas,
};

const MAX_UNCONSTRAINED_CREATE_RACE_ATTEMPTS: usize = 4;

fn decode_pg_bookmark_row_at(
    project_id: &str,
    row: &Row,
    offset: usize,
) -> StoreResult<GlobalBookmarkRecord> {
    let name: String = row.get(offset);
    let commit_id: Vec<u8> = row.get(offset + 1);
    let raw_version: i64 = row.get(offset + 2);
    let fast_forward_only: bool = row.get(offset + 3);
    let disallow_delete: bool = row.get(offset + 4);
    let reject_conflicted_commits: bool = row.get(offset + 5);
    let require_linear_history: bool = row.get(offset + 6);
    let description: String = row.get(offset + 7);
    let updated_by: String = row.get(offset + 8);
    let updated_at_ms: i64 = row.get(offset + 9);
    Ok(GlobalBookmarkRecord {
        project_id: project_id.to_string(),
        name,
        commit_id,
        version: decode_sql_u64_version(raw_version, "global_bookmarks")?,
        policy: GlobalBookmarkPolicy {
            fast_forward_only,
            disallow_delete,
            reject_conflicted_commits,
            require_linear_history,
        },
        description,
        updated_by,
        updated_at_ms,
    })
}

fn decode_pg_bookmark_row(project_id: &str, row: &Row) -> StoreResult<GlobalBookmarkRecord> {
    decode_pg_bookmark_row_at(project_id, row, 0)
}

async fn pg_max_history_version(
    tx: &Transaction<'_>,
    project_id: &str,
    name: &str,
) -> Result<StoreResult<Option<u64>>, tokio_postgres::Error> {
    let row = tx
        .query_opt(
            "SELECT version FROM global_bookmark_history
             WHERE project_id = $1 AND name = $2
             ORDER BY version DESC
             LIMIT 1",
            &[&project_id, &name],
        )
        .await?;
    Ok(match row {
        Some(r) => {
            let raw: i64 = r.get(0);
            decode_sql_u64_version(raw, "global_bookmark_history").map(Some)
        }
        None => Ok(None),
    })
}

enum PgInsertHistoryOutcome {
    Inserted,
    UniqueViolation(StoreError),
    Err(StoreError),
}

impl PgInsertHistoryOutcome {
    fn into_store_result(self) -> StoreResult<()> {
        match self {
            Self::Inserted => Ok(()),
            Self::UniqueViolation(err) | Self::Err(err) => Err(err),
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn pg_insert_history_raw(
    tx: &Transaction<'_>,
    project_id: &str,
    name: &str,
    version: u64,
    event_kind: GlobalBookmarkEventKind,
    old_commit_id: Option<&[u8]>,
    new_commit_id: Option<&[u8]>,
    updated_by: &str,
    updated_at_ms: i64,
    reason: &str,
) -> Result<PgInsertHistoryOutcome, tokio_postgres::Error> {
    let entry_id = new_history_entry_id();
    let entry_slice: &[u8] = entry_id.as_slice();
    let ver_i64 = match encode_sql_u64_version(version) {
        Ok(v) => v,
        Err(e) => return Ok(PgInsertHistoryOutcome::Err(e)),
    };
    let kind_i16 = event_kind.as_i16();
    match tx
        .execute(
            "INSERT INTO global_bookmark_history
             (project_id, name, entry_id, version, event_kind, old_commit_id, new_commit_id,
              updated_by, updated_at_ms, reason)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
            &[
                &project_id,
                &name,
                &entry_slice,
                &ver_i64,
                &kind_i16,
                &old_commit_id,
                &new_commit_id,
                &updated_by,
                &updated_at_ms,
                &reason,
            ],
        )
        .await
    {
        Ok(_) => Ok(PgInsertHistoryOutcome::Inserted),
        Err(err) if err.code() == Some(&SqlState::UNIQUE_VIOLATION) => Ok(
            PgInsertHistoryOutcome::UniqueViolation(StoreError::CasConflict(format!(
                "concurrent history version conflict for global bookmark '{name}' in project '{project_id}'"
            ))),
        ),
        Err(err) => Err(err),
    }
}

#[allow(clippy::too_many_arguments)]
async fn pg_insert_history(
    tx: &Transaction<'_>,
    project_id: &str,
    name: &str,
    version: u64,
    event_kind: GlobalBookmarkEventKind,
    old_commit_id: Option<&[u8]>,
    new_commit_id: Option<&[u8]>,
    updated_by: &str,
    updated_at_ms: i64,
    reason: &str,
) -> Result<StoreResult<()>, tokio_postgres::Error> {
    pg_insert_history_raw(
        tx,
        project_id,
        name,
        version,
        event_kind,
        old_commit_id,
        new_commit_id,
        updated_by,
        updated_at_ms,
        reason,
    )
    .await
    .map(PgInsertHistoryOutcome::into_store_result)
}

impl PostgresMetadataStore {
    pub(super) async fn get_project_default_bookmark_impl(
        &self,
        project_id: &str,
    ) -> StoreResult<Option<String>> {
        let mut conn = self.checkout_guarded_client().await?;
        let stmt = conn
            .prepare_cached("SELECT default_bookmark FROM projects WHERE project_id = $1")
            .await?;
        conn.arm_for_query("PostgreSQL read")?;
        let res = run_pg_bounded(
            "PostgreSQL read",
            conn.client().query_opt(&stmt, &[&project_id]),
        )
        .await?;
        conn.mark_clean_if_healthy(&res);
        let row = res.map_err(map_pg_err)?;
        let row = row.ok_or_else(|| StoreError::ObjectNotFound {
            message: format!("project '{project_id}' not found"),
        })?;
        Ok(row.get(0))
    }

    pub(super) async fn get_project_default_bookmark_record_impl(
        &self,
        project_id: &str,
    ) -> StoreResult<(String, Option<GlobalBookmarkRecord>)> {
        let mut conn = self.checkout_guarded_client().await?;
        let stmt = conn
            .prepare_cached(
                "SELECT p.default_bookmark,
                        gb.name, gb.commit_id, gb.version, gb.fast_forward_only,
                        gb.disallow_delete, gb.reject_conflicted_commits,
                        gb.require_linear_history, gb.description,
                        gb.updated_by, gb.updated_at_ms
                 FROM projects p
                 LEFT JOIN global_bookmarks gb
                   ON gb.project_id = p.project_id
                  AND gb.name = (COALESCE(NULLIF(p.default_bookmark, ''), 'main') COLLATE \"C\")
                 WHERE p.project_id = $1",
            )
            .await?;
        conn.arm_for_query("PostgreSQL read")?;
        let res = run_pg_bounded(
            "PostgreSQL read",
            conn.client().query_opt(&stmt, &[&project_id]),
        )
        .await?;
        conn.mark_clean_if_healthy(&res);
        let row = res.map_err(map_pg_err)?;
        let row = row.ok_or_else(|| StoreError::ObjectNotFound {
            message: format!("project '{project_id}' not found"),
        })?;
        let raw_default: Option<String> = row.get(0);
        let effective = effective_default_bookmark(raw_default.as_deref()).to_string();
        let bm_name: Option<String> = row.get(1);
        let record = match bm_name {
            Some(_) => Some(decode_pg_bookmark_row_at(project_id, &row, 1)?),
            None => None,
        };
        Ok((effective, record))
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn set_project_default_bookmark_impl(
        &self,
        project_id: &str,
        default_bookmark: &str,
        expected: Option<&str>,
        apply_mainline_policy: bool,
        updated_by: &str,
        updated_at_ms: i64,
    ) -> StoreResult<(String, Option<GlobalBookmarkRecord>)> {
        validate_bookmark_name(default_bookmark, "default_bookmark")?;
        if let Some(exp) = expected {
            validate_bookmark_name(exp, "expected default_bookmark")?;
        }
        let project_id = project_id.to_string();
        let default_bookmark = default_bookmark.to_string();
        let expected = expected.map(ToOwned::to_owned);
        let updated_by = updated_by.to_string();

        self.run_tx_with_retry(|tx| {
            let project_id = project_id.clone();
            let default_bookmark = default_bookmark.clone();
            let expected = expected.clone();
            let updated_by = updated_by.clone();
            Box::pin(async move {
                let row = tx
                    .query_opt(
                        "SELECT default_bookmark FROM projects WHERE project_id = $1 FOR NO KEY UPDATE",
                        &[&project_id],
                    )
                    .await?;
                let Some(row) = row else {
                    return Ok(Err(StoreError::ObjectNotFound {
                        message: format!("project '{project_id}' not found"),
                    }));
                };
                let current_raw: Option<String> = row.get(0);
                let previous = effective_default_bookmark(current_raw.as_deref()).to_string();
                if let Some(exp) = expected.as_deref()
                    && previous != exp
                {
                    return Ok(Err(StoreError::CasConflict(format!(
                        "project '{project_id}' default bookmark is '{previous}', expected '{exp}'"
                    ))));
                }

                tx.execute(
                    "UPDATE projects SET default_bookmark = $2 WHERE project_id = $1",
                    &[&project_id, &default_bookmark],
                )
                .await?;

                let bm_row = tx
                    .query_opt(
                        "SELECT name, commit_id, version, fast_forward_only, disallow_delete,
                                reject_conflicted_commits, require_linear_history, description,
                                updated_by, updated_at_ms
                         FROM global_bookmarks
                         WHERE project_id = $1 AND name = $2
                         FOR UPDATE",
                        &[&project_id, &default_bookmark],
                    )
                    .await?;
                let mut record = match bm_row {
                    Some(r) => match decode_pg_bookmark_row(&project_id, &r) {
                        Ok(rec) => Some(rec),
                        Err(e) => return Ok(Err(e)),
                    },
                    None => None,
                };

                if apply_mainline_policy && let Some(ref mut cur) = record {
                    let hardened = cur.policy.with_mainline_defaults();
                    if hardened != cur.policy {
                        let max_hist =
                            match pg_max_history_version(tx, &project_id, &default_bookmark).await?
                            {
                                Ok(v) => v,
                                Err(e) => return Ok(Err(e)),
                            };
                        let next_ver = match next_bookmark_version(Some(cur.version), max_hist) {
                            Ok(v) => v,
                            Err(e) => return Ok(Err(e)),
                        };
                        let ver_i64 = match encode_sql_u64_version(next_ver) {
                            Ok(v) => v,
                            Err(e) => return Ok(Err(e)),
                        };
                        tx.execute(
                            "UPDATE global_bookmarks
                             SET version = $3, fast_forward_only = $4, disallow_delete = $5,
                                 reject_conflicted_commits = $6, require_linear_history = $7,
                                 updated_by = $8, updated_at_ms = $9
                             WHERE project_id = $1 AND name = $2",
                            &[
                                &project_id,
                                &default_bookmark,
                                &ver_i64,
                                &hardened.fast_forward_only,
                                &hardened.disallow_delete,
                                &hardened.reject_conflicted_commits,
                                &hardened.require_linear_history,
                                &updated_by,
                                &updated_at_ms,
                            ],
                        )
                        .await?;
                        if let Err(e) = pg_insert_history(
                            tx,
                            &project_id,
                            &default_bookmark,
                            next_ver,
                            GlobalBookmarkEventKind::PolicyUpdate,
                            Some(&cur.commit_id),
                            Some(&cur.commit_id),
                            &updated_by,
                            updated_at_ms,
                            "applied mainline policy on default bookmark change",
                        )
                        .await?
                        {
                            return Ok(Err(e));
                        }
                        cur.policy = hardened;
                        cur.version = next_ver;
                        cur.updated_by = updated_by.clone();
                        cur.updated_at_ms = updated_at_ms;
                    }
                }

                Ok(Ok((previous, record)))
            })
        })
        .await
    }

    pub(super) async fn get_global_bookmark_impl(
        &self,
        project_id: &str,
        name: &str,
    ) -> StoreResult<Option<GlobalBookmarkRecord>> {
        let mut conn = self.checkout_guarded_client().await?;
        let stmt = conn
            .prepare_cached(
                "SELECT name, commit_id, version, fast_forward_only, disallow_delete,
                        reject_conflicted_commits, require_linear_history, description,
                        updated_by, updated_at_ms
                 FROM global_bookmarks
                 WHERE project_id = $1 AND name = $2",
            )
            .await?;
        conn.arm_for_query("PostgreSQL read")?;
        let res = run_pg_bounded(
            "PostgreSQL read",
            conn.client().query_opt(&stmt, &[&project_id, &name]),
        )
        .await?;
        conn.mark_clean_if_healthy(&res);
        let row = res.map_err(map_pg_err)?;
        row.map(|r| decode_pg_bookmark_row(project_id, &r))
            .transpose()
    }

    pub(super) async fn list_global_bookmarks_impl(
        &self,
        project_id: &str,
        prefix: Option<&str>,
        after_name: Option<&str>,
        limit: usize,
    ) -> StoreResult<Vec<GlobalBookmarkRecord>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let prefix = prefix.filter(|p| !p.is_empty());
        let upper = prefix.and_then(utf8_prefix_upper_bound);
        let after = after_name.filter(|a| !a.is_empty());
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);

        let (sql, params): (&'static str, Vec<&(dyn ToSql + Sync)>) =
            match (&prefix, &upper, &after) {
                (None, _, None) => (
                    "SELECT name, commit_id, version, fast_forward_only, disallow_delete,
                        reject_conflicted_commits, require_linear_history, description,
                        updated_by, updated_at_ms
                 FROM global_bookmarks
                 WHERE project_id = $1
                 ORDER BY name ASC LIMIT $2",
                    vec![&project_id, &limit_i64],
                ),
                (None, _, Some(after_val)) => (
                    "SELECT name, commit_id, version, fast_forward_only, disallow_delete,
                        reject_conflicted_commits, require_linear_history, description,
                        updated_by, updated_at_ms
                 FROM global_bookmarks
                 WHERE project_id = $1 AND name > $2
                 ORDER BY name ASC LIMIT $3",
                    vec![&project_id, after_val, &limit_i64],
                ),
                (Some(pref), None, None) => (
                    "SELECT name, commit_id, version, fast_forward_only, disallow_delete,
                        reject_conflicted_commits, require_linear_history, description,
                        updated_by, updated_at_ms
                 FROM global_bookmarks
                 WHERE project_id = $1 AND name >= $2
                 ORDER BY name ASC LIMIT $3",
                    vec![&project_id, pref, &limit_i64],
                ),
                (Some(pref), None, Some(after_val)) => (
                    "SELECT name, commit_id, version, fast_forward_only, disallow_delete,
                        reject_conflicted_commits, require_linear_history, description,
                        updated_by, updated_at_ms
                 FROM global_bookmarks
                 WHERE project_id = $1 AND name >= $2 AND name > $3
                 ORDER BY name ASC LIMIT $4",
                    vec![&project_id, pref, after_val, &limit_i64],
                ),
                (Some(pref), Some(up), None) => (
                    "SELECT name, commit_id, version, fast_forward_only, disallow_delete,
                        reject_conflicted_commits, require_linear_history, description,
                        updated_by, updated_at_ms
                 FROM global_bookmarks
                 WHERE project_id = $1 AND name >= $2 AND name < $3
                 ORDER BY name ASC LIMIT $4",
                    vec![&project_id, pref, up, &limit_i64],
                ),
                (Some(pref), Some(up), Some(after_val)) => (
                    "SELECT name, commit_id, version, fast_forward_only, disallow_delete,
                        reject_conflicted_commits, require_linear_history, description,
                        updated_by, updated_at_ms
                 FROM global_bookmarks
                 WHERE project_id = $1 AND name >= $2 AND name < $3 AND name > $4
                 ORDER BY name ASC LIMIT $5",
                    vec![&project_id, pref, up, after_val, &limit_i64],
                ),
            };

        let mut conn = self.checkout_guarded_client().await?;
        let stmt = conn.prepare_cached(sql).await?;
        conn.arm_for_query("PostgreSQL read")?;
        let res = run_pg_bounded("PostgreSQL read", conn.client().query(&stmt, &params)).await?;
        conn.mark_clean_if_healthy(&res);
        let rows = res.map_err(map_pg_err)?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(decode_pg_bookmark_row(project_id, &row)?);
        }
        Ok(out)
    }

    pub(super) async fn set_global_bookmark_cas_impl(
        &self,
        input: &SetGlobalBookmarkInput,
    ) -> StoreResult<SetGlobalBookmarkOutcome> {
        validate_bookmark_name(&input.name, "global bookmark name")?;
        validate_bookmark_commit_id(&input.commit_id)?;
        validate_global_bookmark_cas(&input.cas)?;
        let input = input.clone();
        let unconstrained = !input.cas.is_constrained();
        let max_tx_attempts = if unconstrained {
            MAX_UNCONSTRAINED_CREATE_RACE_ATTEMPTS
        } else {
            1
        };
        let mut tx_attempt = 0usize;
        loop {
            let retry_history_unique_violation = Arc::new(AtomicBool::new(false));
            let attempt_res = self
                .run_tx_with_retry(|tx| {
                    let input = input.clone();
                    let retry_history_unique_violation =
                        Arc::clone(&retry_history_unique_violation);
                    Box::pin(async move {
                        retry_history_unique_violation.store(false, Ordering::Relaxed);
                        // Lock `projects` `FOR SHARE` unconditionally so `outcome.is_default` and
                        // default-bookmark policy resolution serialize against
                        // `set_project_default_bookmark`'s `FOR NO KEY UPDATE` while staying
                        // compatible with concurrent bookmark writes, deletes, and FK checks.
                        let proj = tx
                            .query_opt(
                                "SELECT default_bookmark FROM projects WHERE project_id = $1 FOR SHARE",
                                &[&input.project_id],
                            )
                            .await?;
                        let Some(proj_row) = proj else {
                            return Ok(Err(StoreError::ObjectNotFound {
                                message: format!("project '{}' not found", input.project_id),
                            }));
                        };
                        let raw_default: Option<String> = proj_row.get(0);
                        let is_default =
                            input.name == effective_default_bookmark(raw_default.as_deref());

                        let commit = tx
                            .query_opt(
                                "SELECT 1 FROM commits WHERE project_id = $1 AND commit_id = $2",
                                &[&input.project_id, &input.commit_id],
                            )
                            .await?;
                        if commit.is_none() {
                            return Ok(Err(StoreError::MissingDependency {
                                parent_kind: "global_bookmark",
                                missing_kind: "commit",
                                id_hex: hex::encode(&input.commit_id),
                            }));
                        }

                        let max_inner_attempts = if unconstrained {
                            MAX_UNCONSTRAINED_CREATE_RACE_ATTEMPTS
                        } else {
                            1
                        };
                        let (next_ver, event_kind, old_commit_id, policy, description) = {
                            let mut inner_attempt = 0usize;
                            loop {
                                let existing_row = tx
                                    .query_opt(
                                        "SELECT name, commit_id, version, fast_forward_only, disallow_delete,
                                                reject_conflicted_commits, require_linear_history, description,
                                                updated_by, updated_at_ms
                                         FROM global_bookmarks
                                         WHERE project_id = $1 AND name = $2
                                         FOR UPDATE",
                                        &[&input.project_id, &input.name],
                                    )
                                    .await?;
                                let existing = match existing_row {
                                    Some(r) => match decode_pg_bookmark_row(&input.project_id, &r)
                                    {
                                        Ok(rec) => Some(rec),
                                        Err(e) => return Ok(Err(e)),
                                    },
                                    None => None,
                                };

                                if let Err(e) = check_global_bookmark_cas(
                                    existing.as_ref(),
                                    &input.cas,
                                    &input.project_id,
                                    &input.name,
                                ) {
                                    return Ok(Err(e));
                                }
                                if let Err(e) = check_expected_is_default(
                                    is_default,
                                    input.expected_is_default,
                                    &input.project_id,
                                    &input.name,
                                ) {
                                    return Ok(Err(e));
                                }

                                if let Some(cur) = existing.as_ref()
                                    && is_global_bookmark_set_noop(cur, &input)
                                {
                                    return Ok(Ok(SetGlobalBookmarkOutcome {
                                        bookmark: cur.clone(),
                                        changed: false,
                                        is_default,
                                    }));
                                }

                                let max_hist = match pg_max_history_version(
                                    tx,
                                    &input.project_id,
                                    &input.name,
                                )
                                .await?
                                {
                                    Ok(v) => v,
                                    Err(e) => return Ok(Err(e)),
                                };
                                let next_ver = match next_bookmark_version(
                                    existing.as_ref().map(|e| e.version),
                                    max_hist,
                                ) {
                                    Ok(v) => v,
                                    Err(e) => return Ok(Err(e)),
                                };
                                let ver_i64 = match encode_sql_u64_version(next_ver) {
                                    Ok(v) => v,
                                    Err(e) => return Ok(Err(e)),
                                };

                                match existing {
                                    Some(cur) => {
                                        let desc =
                                            input.description.clone().unwrap_or(cur.description);
                                        tx.execute(
                                            "UPDATE global_bookmarks
                                             SET commit_id = $3, version = $4, description = $5,
                                                 updated_by = $6, updated_at_ms = $7
                                             WHERE project_id = $1 AND name = $2",
                                            &[
                                                &input.project_id,
                                                &input.name,
                                                &input.commit_id,
                                                &ver_i64,
                                                &desc,
                                                &input.updated_by,
                                                &input.updated_at_ms,
                                            ],
                                        )
                                        .await?;
                                        break (
                                            next_ver,
                                            GlobalBookmarkEventKind::Update,
                                            Some(cur.commit_id),
                                            cur.policy,
                                            desc,
                                        );
                                    }
                                    None => {
                                        let desc = input.description.clone().unwrap_or_default();
                                        let create_policy =
                                            resolve_create_policy(input.create_policy, is_default);
                                        let inserted = tx
                                            .execute(
                                                "INSERT INTO global_bookmarks
                                                 (project_id, name, commit_id, version, fast_forward_only,
                                                  disallow_delete, reject_conflicted_commits, require_linear_history,
                                                  description, updated_by, updated_at_ms)
                                                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
                                                 ON CONFLICT (project_id, name) DO NOTHING",
                                                &[
                                                    &input.project_id,
                                                    &input.name,
                                                    &input.commit_id,
                                                    &ver_i64,
                                                    &create_policy.fast_forward_only,
                                                    &create_policy.disallow_delete,
                                                    &create_policy.reject_conflicted_commits,
                                                    &create_policy.require_linear_history,
                                                    &desc,
                                                    &input.updated_by,
                                                    &input.updated_at_ms,
                                                ],
                                            )
                                            .await?;
                                        if inserted == 0 {
                                            inner_attempt += 1;
                                            if unconstrained && inner_attempt < max_inner_attempts {
                                                continue;
                                            }
                                            return Ok(Err(StoreError::CasConflict(format!(
                                                "global bookmark '{}' creation raced in project '{}'",
                                                input.name, input.project_id
                                            ))));
                                        }
                                        break (
                                            next_ver,
                                            GlobalBookmarkEventKind::Create,
                                            None,
                                            create_policy,
                                            desc,
                                        );
                                    }
                                }
                            }
                        };

                        match pg_insert_history_raw(
                            tx,
                            &input.project_id,
                            &input.name,
                            next_ver,
                            event_kind,
                            old_commit_id.as_deref(),
                            Some(&input.commit_id),
                            &input.updated_by,
                            input.updated_at_ms,
                            &input.reason,
                        )
                        .await?
                        {
                            PgInsertHistoryOutcome::Inserted => {}
                            PgInsertHistoryOutcome::UniqueViolation(err) => {
                                if unconstrained {
                                    retry_history_unique_violation.store(true, Ordering::Relaxed);
                                }
                                return Ok(Err(err));
                            }
                            PgInsertHistoryOutcome::Err(err) => return Ok(Err(err)),
                        }

                        Ok(Ok(SetGlobalBookmarkOutcome {
                            bookmark: GlobalBookmarkRecord {
                                project_id: input.project_id,
                                name: input.name,
                                commit_id: input.commit_id,
                                version: next_ver,
                                policy,
                                description,
                                updated_by: input.updated_by,
                                updated_at_ms: input.updated_at_ms,
                            },
                            changed: true,
                            is_default,
                        }))
                    })
                })
                .await;

            match attempt_res {
                Ok(outcome) => return Ok(outcome),
                Err(_)
                    if unconstrained
                        && retry_history_unique_violation.load(Ordering::Relaxed)
                        && tx_attempt + 1 < max_tx_attempts =>
                {
                    sleep_tx_retry_backoff(self.tx_retries.as_deref(), tx_attempt).await?;
                    tx_attempt += 1;
                }
                Err(err) => return Err(err),
            }
        }
    }

    pub(super) async fn update_global_bookmark_policy_cas_impl(
        &self,
        input: &UpdateGlobalBookmarkPolicyInput,
    ) -> StoreResult<GlobalBookmarkRecord> {
        validate_bookmark_name(&input.name, "global bookmark name")?;
        let input = input.clone();
        self.run_tx_with_retry(|tx| {
            let input = input.clone();
            Box::pin(async move {
                let proj = tx
                    .query_opt(
                        "SELECT 1 FROM projects WHERE project_id = $1 FOR KEY SHARE",
                        &[&input.project_id],
                    )
                    .await?;
                if proj.is_none() {
                    return Ok(Err(StoreError::ObjectNotFound {
                        message: format!("project '{}' not found", input.project_id),
                    }));
                }

                let existing_row = tx
                    .query_opt(
                        "SELECT name, commit_id, version, fast_forward_only, disallow_delete,
                                reject_conflicted_commits, require_linear_history, description,
                                updated_by, updated_at_ms
                         FROM global_bookmarks
                         WHERE project_id = $1 AND name = $2
                         FOR UPDATE",
                        &[&input.project_id, &input.name],
                    )
                    .await?;
                let Some(row) = existing_row else {
                    return Ok(Err(StoreError::ObjectNotFound {
                        message: format!(
                            "global bookmark '{}' not found in project '{}'",
                            input.name, input.project_id
                        ),
                    }));
                };
                let cur = match decode_pg_bookmark_row(&input.project_id, &row) {
                    Ok(rec) => rec,
                    Err(e) => return Ok(Err(e)),
                };
                if let Some(exp_ver) = input.expected_version
                    && cur.version != exp_ver
                {
                    return Ok(Err(StoreError::CasConflict(format!(
                        "global bookmark '{}' in project '{}' is at version {}, expected {exp_ver}",
                        input.name, input.project_id, cur.version
                    ))));
                }

                let max_hist =
                    match pg_max_history_version(tx, &input.project_id, &input.name).await? {
                        Ok(v) => v,
                        Err(e) => return Ok(Err(e)),
                    };
                let next_ver = match next_bookmark_version(Some(cur.version), max_hist) {
                    Ok(v) => v,
                    Err(e) => return Ok(Err(e)),
                };
                let ver_i64 = match encode_sql_u64_version(next_ver) {
                    Ok(v) => v,
                    Err(e) => return Ok(Err(e)),
                };
                let description = input.description.unwrap_or(cur.description);

                tx.execute(
                    "UPDATE global_bookmarks
                     SET version = $3, fast_forward_only = $4, disallow_delete = $5,
                         reject_conflicted_commits = $6, require_linear_history = $7,
                         description = $8, updated_by = $9, updated_at_ms = $10
                     WHERE project_id = $1 AND name = $2",
                    &[
                        &input.project_id,
                        &input.name,
                        &ver_i64,
                        &input.policy.fast_forward_only,
                        &input.policy.disallow_delete,
                        &input.policy.reject_conflicted_commits,
                        &input.policy.require_linear_history,
                        &description,
                        &input.updated_by,
                        &input.updated_at_ms,
                    ],
                )
                .await?;

                if let Err(e) = pg_insert_history(
                    tx,
                    &input.project_id,
                    &input.name,
                    next_ver,
                    GlobalBookmarkEventKind::PolicyUpdate,
                    Some(&cur.commit_id),
                    Some(&cur.commit_id),
                    &input.updated_by,
                    input.updated_at_ms,
                    &input.reason,
                )
                .await?
                {
                    return Ok(Err(e));
                }

                Ok(Ok(GlobalBookmarkRecord {
                    project_id: input.project_id,
                    name: input.name,
                    commit_id: cur.commit_id,
                    version: next_ver,
                    policy: input.policy,
                    description,
                    updated_by: input.updated_by,
                    updated_at_ms: input.updated_at_ms,
                }))
            })
        })
        .await
    }

    pub(super) async fn delete_global_bookmark_cas_impl(
        &self,
        input: &DeleteGlobalBookmarkInput,
    ) -> StoreResult<Option<u64>> {
        validate_bookmark_name(&input.name, "global bookmark name")?;
        validate_global_bookmark_cas(&input.cas)?;
        let input = input.clone();
        self.run_tx_with_retry(|tx| {
            let input = input.clone();
            Box::pin(async move {
                // `FOR SHARE` permits concurrent bookmark mutations and deletes while serializing
                // against `set_project_default_bookmark`'s `FOR NO KEY UPDATE` on `projects`.
                let proj_row = tx
                    .query_opt(
                        "SELECT default_bookmark FROM projects WHERE project_id = $1 FOR SHARE",
                        &[&input.project_id],
                    )
                    .await?;
                let Some(proj_row) = proj_row else {
                    return Ok(Err(StoreError::ObjectNotFound {
                        message: format!("project '{}' not found", input.project_id),
                    }));
                };
                let raw_default: Option<String> = proj_row.get(0);
                if input.name == effective_default_bookmark(raw_default.as_deref()) {
                    return Ok(Err(StoreError::FailedPrecondition(format!(
                        "cannot delete project default bookmark '{}' in project '{}'",
                        input.name, input.project_id
                    ))));
                }

                let existing_row = tx
                    .query_opt(
                        "SELECT name, commit_id, version, fast_forward_only, disallow_delete,
                                reject_conflicted_commits, require_linear_history, description,
                                updated_by, updated_at_ms
                         FROM global_bookmarks
                         WHERE project_id = $1 AND name = $2
                         FOR UPDATE",
                        &[&input.project_id, &input.name],
                    )
                    .await?;
                let existing = match existing_row {
                    Some(r) => match decode_pg_bookmark_row(&input.project_id, &r) {
                        Ok(rec) => Some(rec),
                        Err(e) => return Ok(Err(e)),
                    },
                    None => None,
                };

                if let Err(e) = check_global_bookmark_cas(
                    existing.as_ref(),
                    &input.cas,
                    &input.project_id,
                    &input.name,
                ) {
                    return Ok(Err(e));
                }
                let Some(cur) = existing else {
                    return Ok(Ok(None));
                };
                if cur.policy.disallow_delete {
                    return Ok(Err(StoreError::FailedPrecondition(format!(
                        "global bookmark '{}' in project '{}' has disallow_delete policy enabled",
                        input.name, input.project_id
                    ))));
                }

                let max_hist =
                    match pg_max_history_version(tx, &input.project_id, &input.name).await? {
                        Ok(v) => v,
                        Err(e) => return Ok(Err(e)),
                    };
                let tombstone_ver = match next_bookmark_version(Some(cur.version), max_hist) {
                    Ok(v) => v,
                    Err(e) => return Ok(Err(e)),
                };

                tx.execute(
                    "DELETE FROM global_bookmarks WHERE project_id = $1 AND name = $2",
                    &[&input.project_id, &input.name],
                )
                .await?;

                if let Err(e) = pg_insert_history(
                    tx,
                    &input.project_id,
                    &input.name,
                    tombstone_ver,
                    GlobalBookmarkEventKind::Delete,
                    Some(&cur.commit_id),
                    None,
                    &input.updated_by,
                    input.updated_at_ms,
                    &input.reason,
                )
                .await?
                {
                    return Ok(Err(e));
                }

                Ok(Ok(Some(tombstone_ver)))
            })
        })
        .await
    }

    pub(super) async fn list_global_bookmark_history_impl(
        &self,
        project_id: &str,
        name: &str,
        before_version: Option<u64>,
        limit: usize,
    ) -> StoreResult<Vec<GlobalBookmarkHistoryRecord>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let before_i64 = before_version.map(encode_sql_u64_version).transpose()?;
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        let mut conn = self.checkout_guarded_client().await?;
        let res = match before_i64 {
            Some(bv) => {
                let stmt = conn
                    .prepare_cached(
                        "SELECT entry_id, version, event_kind, old_commit_id, new_commit_id,
                                updated_by, updated_at_ms, reason
                         FROM global_bookmark_history
                         WHERE project_id = $1 AND name = $2 AND version < $3
                         ORDER BY version DESC
                         LIMIT $4",
                    )
                    .await?;
                conn.arm_for_query("PostgreSQL read")?;
                run_pg_bounded(
                    "PostgreSQL read",
                    conn.client()
                        .query(&stmt, &[&project_id, &name, &bv, &limit_i64]),
                )
                .await?
            }
            None => {
                let stmt = conn
                    .prepare_cached(
                        "SELECT entry_id, version, event_kind, old_commit_id, new_commit_id,
                                updated_by, updated_at_ms, reason
                         FROM global_bookmark_history
                         WHERE project_id = $1 AND name = $2
                         ORDER BY version DESC
                         LIMIT $3",
                    )
                    .await?;
                conn.arm_for_query("PostgreSQL read")?;
                run_pg_bounded(
                    "PostgreSQL read",
                    conn.client()
                        .query(&stmt, &[&project_id, &name, &limit_i64]),
                )
                .await?
            }
        };
        conn.mark_clean_if_healthy(&res);
        let rows = res.map_err(map_pg_err)?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let entry_bytes: Vec<u8> = row.get(0);
            let raw_ver: i64 = row.get(1);
            let raw_kind: i16 = row.get(2);
            let old_commit_id: Option<Vec<u8>> = row.get(3);
            let new_commit_id: Option<Vec<u8>> = row.get(4);
            let updated_by: String = row.get(5);
            let updated_at_ms: i64 = row.get(6);
            let reason: String = row.get(7);
            out.push(GlobalBookmarkHistoryRecord {
                entry_id: decode_history_entry_id(&entry_bytes)?,
                version: decode_sql_u64_version(raw_ver, "global_bookmark_history")?,
                event_kind: GlobalBookmarkEventKind::from_i64(i64::from(raw_kind))?,
                old_commit_id,
                new_commit_id,
                updated_by,
                updated_at_ms,
                reason,
            });
        }
        Ok(out)
    }
}
