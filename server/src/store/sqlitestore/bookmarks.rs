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

//! SQLite project default-bookmark and global bookmark persistence with CAS history.
//!
//! # Authority and Crash-Safety Ordering
//! All global bookmark and default-bookmark writes execute inside `IMMEDIATE` transactions
//! after verifying project and commit existence, updating `global_bookmarks` and inserting
//! UUIDv4-keyed `global_bookmark_history` rows atomically.
//!
//! # Concurrency and Merge Invariants
//! Serialized writer transactions enforce exact compare-and-swap preconditions, reject
//! default-bookmark or `disallow_delete` deletions, and keep `version` strictly monotonic
//! across delete-and-recreate cycles using the `global_bookmark_history_by_version` index.

use rusqlite::{OptionalExtension, Row, Transaction, TransactionBehavior, params};

use super::SqliteMetadataStore;
use crate::store::{
    DeleteGlobalBookmarkInput, GlobalBookmarkEventKind, GlobalBookmarkHistoryRecord,
    GlobalBookmarkPolicy, GlobalBookmarkRecord, SetGlobalBookmarkInput, SetGlobalBookmarkOutcome,
    StoreError, StoreResult, UpdateGlobalBookmarkPolicyInput, check_expected_is_default,
    check_global_bookmark_cas, decode_history_entry_id, decode_sql_u64_version,
    effective_default_bookmark, encode_sql_u64_version, is_global_bookmark_set_noop,
    new_history_entry_id, next_bookmark_version, resolve_create_policy, utf8_prefix_upper_bound,
    validate_bookmark_commit_id, validate_bookmark_name, validate_global_bookmark_cas,
};

fn decode_bookmark_row_at(
    project_id: &str,
    row: &Row<'_>,
    offset: usize,
) -> StoreResult<GlobalBookmarkRecord> {
    let name: String = row
        .get(offset)
        .map_err(|e| StoreError::Backend(format!("SQLite read bookmark name failed: {e}")))?;
    let commit_id: Vec<u8> = row
        .get(offset + 1)
        .map_err(|e| StoreError::Backend(format!("SQLite read bookmark commit_id failed: {e}")))?;
    let raw_version: i64 = row
        .get(offset + 2)
        .map_err(|e| StoreError::Backend(format!("SQLite read bookmark version failed: {e}")))?;
    let fast_forward_only: i64 = row
        .get(offset + 3)
        .map_err(|e| StoreError::Backend(format!("SQLite read bookmark policy failed: {e}")))?;
    let disallow_delete: i64 = row
        .get(offset + 4)
        .map_err(|e| StoreError::Backend(format!("SQLite read bookmark policy failed: {e}")))?;
    let reject_conflicted_commits: i64 = row
        .get(offset + 5)
        .map_err(|e| StoreError::Backend(format!("SQLite read bookmark policy failed: {e}")))?;
    let require_linear_history: i64 = row
        .get(offset + 6)
        .map_err(|e| StoreError::Backend(format!("SQLite read bookmark policy failed: {e}")))?;
    let description: String = row.get(offset + 7).map_err(|e| {
        StoreError::Backend(format!("SQLite read bookmark description failed: {e}"))
    })?;
    let updated_by: String = row
        .get(offset + 8)
        .map_err(|e| StoreError::Backend(format!("SQLite read bookmark updated_by failed: {e}")))?;
    let updated_at_ms: i64 = row.get(offset + 9).map_err(|e| {
        StoreError::Backend(format!("SQLite read bookmark updated_at_ms failed: {e}"))
    })?;
    Ok(GlobalBookmarkRecord {
        project_id: project_id.to_string(),
        name,
        commit_id,
        version: decode_sql_u64_version(raw_version, "global_bookmarks")?,
        policy: GlobalBookmarkPolicy {
            fast_forward_only: fast_forward_only != 0,
            disallow_delete: disallow_delete != 0,
            reject_conflicted_commits: reject_conflicted_commits != 0,
            require_linear_history: require_linear_history != 0,
        },
        description,
        updated_by,
        updated_at_ms,
    })
}

fn decode_bookmark_row(project_id: &str, row: &Row<'_>) -> StoreResult<GlobalBookmarkRecord> {
    decode_bookmark_row_at(project_id, row, 0)
}

fn select_bookmark_tx(
    tx: &Transaction<'_>,
    project_id: &str,
    name: &str,
) -> StoreResult<Option<GlobalBookmarkRecord>> {
    let mut stmt = tx
        .prepare(
            "SELECT name, commit_id, version, fast_forward_only, disallow_delete,
                    reject_conflicted_commits, require_linear_history, description,
                    updated_by, updated_at_ms
             FROM global_bookmarks
             WHERE project_id = ?1 AND name = ?2",
        )
        .map_err(|e| StoreError::Backend(format!("SQLite prepare bookmark read failed: {e}")))?;
    let mut rows = stmt
        .query(params![project_id, name])
        .map_err(|e| StoreError::Backend(format!("SQLite query bookmark failed: {e}")))?;
    match rows
        .next()
        .map_err(|e| StoreError::Backend(format!("SQLite fetch bookmark row failed: {e}")))?
    {
        Some(row) => Ok(Some(decode_bookmark_row(project_id, row)?)),
        None => Ok(None),
    }
}

fn max_history_version_tx(
    tx: &Transaction<'_>,
    project_id: &str,
    name: &str,
) -> StoreResult<Option<u64>> {
    let raw: Option<i64> = tx
        .query_row(
            "SELECT version FROM global_bookmark_history
             WHERE project_id = ?1 AND name = ?2
             ORDER BY version DESC
             LIMIT 1",
            params![project_id, name],
            |row| row.get(0),
        )
        .optional()
        .map_err(|e| {
            StoreError::Backend(format!("SQLite max bookmark history query failed: {e}"))
        })?;
    raw.map(|v| decode_sql_u64_version(v, "global_bookmark_history"))
        .transpose()
}

#[allow(clippy::too_many_arguments)]
fn insert_history_tx(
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
) -> StoreResult<()> {
    let entry_id = new_history_entry_id();
    let ver_i64 = encode_sql_u64_version(version)?;
    tx.execute(
        "INSERT INTO global_bookmark_history
         (project_id, name, entry_id, version, event_kind, old_commit_id, new_commit_id,
          updated_by, updated_at_ms, reason)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            project_id,
            name,
            entry_id.as_slice(),
            ver_i64,
            event_kind.as_i64(),
            old_commit_id,
            new_commit_id,
            updated_by,
            updated_at_ms,
            reason,
        ],
    )
    .map_err(|e| StoreError::Backend(format!("SQLite insert bookmark history failed: {e}")))?;
    Ok(())
}

impl SqliteMetadataStore {
    pub(super) async fn get_project_default_bookmark_impl(
        &self,
        project_id: &str,
    ) -> StoreResult<Option<String>> {
        let project_id = project_id.to_string();
        self.with_read_conn(move |conn| {
            let row: Option<Option<String>> = conn
                .query_row(
                    "SELECT default_bookmark FROM projects WHERE project_id = ?1",
                    params![project_id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|e| {
                    StoreError::Backend(format!("SQLite get_project_default_bookmark failed: {e}"))
                })?;
            row.ok_or_else(|| StoreError::ObjectNotFound {
                message: format!("project '{project_id}' not found"),
            })
        })
        .await
    }

    pub(super) async fn get_project_default_bookmark_record_impl(
        &self,
        project_id: &str,
    ) -> StoreResult<(String, Option<GlobalBookmarkRecord>)> {
        let project_id = project_id.to_string();
        self.with_read_conn(move |conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT p.default_bookmark,
                            gb.name, gb.commit_id, gb.version, gb.fast_forward_only,
                            gb.disallow_delete, gb.reject_conflicted_commits,
                            gb.require_linear_history, gb.description,
                            gb.updated_by, gb.updated_at_ms
                     FROM projects p
                     LEFT JOIN global_bookmarks gb
                       ON gb.project_id = p.project_id
                      AND gb.name = COALESCE(NULLIF(p.default_bookmark, ''), 'main')
                     WHERE p.project_id = ?1",
                )
                .map_err(|e| {
                    StoreError::Backend(format!(
                        "SQLite prepare get_project_default_bookmark_record failed: {e}"
                    ))
                })?;
            let mut rows = stmt.query(params![project_id]).map_err(|e| {
                StoreError::Backend(format!(
                    "SQLite query get_project_default_bookmark_record failed: {e}"
                ))
            })?;
            let Some(row) = rows.next().map_err(|e| {
                StoreError::Backend(format!(
                    "SQLite fetch get_project_default_bookmark_record row failed: {e}"
                ))
            })?
            else {
                return Err(StoreError::ObjectNotFound {
                    message: format!("project '{project_id}' not found"),
                });
            };
            let raw_default: Option<String> = row.get(0).map_err(|e| {
                StoreError::Backend(format!("SQLite read project default_bookmark failed: {e}"))
            })?;
            let effective = effective_default_bookmark(raw_default.as_deref()).to_string();
            let bm_name: Option<String> = row.get(1).map_err(|e| {
                StoreError::Backend(format!("SQLite read default bookmark name failed: {e}"))
            })?;
            let record = match bm_name {
                Some(_) => Some(decode_bookmark_row_at(&project_id, row, 1)?),
                None => None,
            };
            Ok((effective, record))
        })
        .await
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
        self.with_write_conn(move |conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|e| {
                    StoreError::Backend(format!("SQLite begin default bookmark tx failed: {e}"))
                })?;

            let row: Option<Option<String>> = tx
                .query_row(
                    "SELECT default_bookmark FROM projects WHERE project_id = ?1",
                    params![project_id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|e| {
                    StoreError::Backend(format!(
                        "SQLite lookup project default bookmark failed: {e}"
                    ))
                })?;
            let current_raw = row.ok_or_else(|| StoreError::ObjectNotFound {
                message: format!("project '{project_id}' not found"),
            })?;
            let previous = effective_default_bookmark(current_raw.as_deref()).to_string();
            if let Some(exp) = expected.as_deref()
                && previous != exp
            {
                return Err(StoreError::CasConflict(format!(
                    "project '{project_id}' default bookmark is '{previous}', expected '{exp}'"
                )));
            }

            tx.execute(
                "UPDATE projects SET default_bookmark = ?2 WHERE project_id = ?1",
                params![project_id, default_bookmark],
            )
            .map_err(|e| {
                StoreError::Backend(format!(
                    "SQLite update project default bookmark failed: {e}"
                ))
            })?;

            let mut record = select_bookmark_tx(&tx, &project_id, &default_bookmark)?;
            if apply_mainline_policy && let Some(ref mut cur) = record {
                let hardened = cur.policy.with_mainline_defaults();
                if hardened != cur.policy {
                    let max_hist = max_history_version_tx(&tx, &project_id, &default_bookmark)?;
                    let next_ver = next_bookmark_version(Some(cur.version), max_hist)?;
                    let ver_i64 = encode_sql_u64_version(next_ver)?;
                    tx.execute(
                        "UPDATE global_bookmarks
                         SET version = ?3, fast_forward_only = ?4, disallow_delete = ?5,
                             reject_conflicted_commits = ?6, require_linear_history = ?7,
                             updated_by = ?8, updated_at_ms = ?9
                         WHERE project_id = ?1 AND name = ?2",
                        params![
                            project_id,
                            default_bookmark,
                            ver_i64,
                            i64::from(hardened.fast_forward_only),
                            i64::from(hardened.disallow_delete),
                            i64::from(hardened.reject_conflicted_commits),
                            i64::from(hardened.require_linear_history),
                            updated_by,
                            updated_at_ms,
                        ],
                    )
                    .map_err(|e| {
                        StoreError::Backend(format!("SQLite harden bookmark policy failed: {e}"))
                    })?;
                    insert_history_tx(
                        &tx,
                        &project_id,
                        &default_bookmark,
                        next_ver,
                        GlobalBookmarkEventKind::PolicyUpdate,
                        Some(&cur.commit_id),
                        Some(&cur.commit_id),
                        &updated_by,
                        updated_at_ms,
                        "applied mainline policy on default bookmark change",
                    )?;
                    cur.policy = hardened;
                    cur.version = next_ver;
                    cur.updated_by = updated_by.clone();
                    cur.updated_at_ms = updated_at_ms;
                }
            }

            tx.commit().map_err(|e| {
                StoreError::Backend(format!("SQLite commit default bookmark tx failed: {e}"))
            })?;
            Ok((previous, record))
        })
        .await
    }

    pub(super) async fn get_global_bookmark_impl(
        &self,
        project_id: &str,
        name: &str,
    ) -> StoreResult<Option<GlobalBookmarkRecord>> {
        let project_id = project_id.to_string();
        let name = name.to_string();
        self.with_read_conn(move |conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT name, commit_id, version, fast_forward_only, disallow_delete,
                            reject_conflicted_commits, require_linear_history, description,
                            updated_by, updated_at_ms
                     FROM global_bookmarks
                     WHERE project_id = ?1 AND name = ?2",
                )
                .map_err(|e| {
                    StoreError::Backend(format!("SQLite prepare get_global_bookmark failed: {e}"))
                })?;
            let mut rows = stmt.query(params![project_id, name]).map_err(|e| {
                StoreError::Backend(format!("SQLite query get_global_bookmark failed: {e}"))
            })?;
            match rows.next().map_err(|e| {
                StoreError::Backend(format!("SQLite fetch get_global_bookmark row failed: {e}"))
            })? {
                Some(row) => Ok(Some(decode_bookmark_row(&project_id, row)?)),
                None => Ok(None),
            }
        })
        .await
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
        let project_id = project_id.to_string();
        let prefix = prefix.filter(|p| !p.is_empty()).map(ToOwned::to_owned);
        let after_name = after_name.filter(|a| !a.is_empty()).map(ToOwned::to_owned);
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        self.with_read_conn(move |conn| {
            let upper = prefix.as_deref().and_then(utf8_prefix_upper_bound);
            let mut sql = String::from(
                "SELECT name, commit_id, version, fast_forward_only, disallow_delete,
                        reject_conflicted_commits, require_linear_history, description,
                        updated_by, updated_at_ms
                 FROM global_bookmarks
                 WHERE project_id = ?1",
            );
            let mut values: Vec<rusqlite::types::Value> = vec![project_id.clone().into()];
            if let Some(pref) = prefix {
                values.push(pref.into());
                sql.push_str(&format!(" AND name >= ?{}", values.len()));
            }
            if let Some(up) = upper {
                values.push(up.into());
                sql.push_str(&format!(" AND name < ?{}", values.len()));
            }
            if let Some(after) = after_name {
                values.push(after.into());
                sql.push_str(&format!(" AND name > ?{}", values.len()));
            }
            values.push(limit_i64.into());
            sql.push_str(&format!(" ORDER BY name ASC LIMIT ?{}", values.len()));

            let mut stmt = conn.prepare(&sql).map_err(|e| {
                StoreError::Backend(format!("SQLite prepare list_global_bookmarks failed: {e}"))
            })?;
            let mut rows = stmt
                .query(rusqlite::params_from_iter(values.iter()))
                .map_err(|e| {
                    StoreError::Backend(format!("SQLite query list_global_bookmarks failed: {e}"))
                })?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().map_err(|e| {
                StoreError::Backend(format!(
                    "SQLite fetch list_global_bookmarks row failed: {e}"
                ))
            })? {
                out.push(decode_bookmark_row(&project_id, row)?);
            }
            Ok(out)
        })
        .await
    }

    pub(super) async fn set_global_bookmark_cas_impl(
        &self,
        input: &SetGlobalBookmarkInput,
    ) -> StoreResult<SetGlobalBookmarkOutcome> {
        validate_bookmark_name(&input.name, "global bookmark name")?;
        validate_bookmark_commit_id(&input.commit_id)?;
        validate_global_bookmark_cas(&input.cas)?;
        let input = input.clone();
        self.with_write_conn(move |conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|e| {
                    StoreError::Backend(format!("SQLite begin set_global_bookmark tx failed: {e}"))
                })?;

            let proj_row: Option<Option<String>> = tx
                .query_row(
                    "SELECT default_bookmark FROM projects WHERE project_id = ?1",
                    params![input.project_id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|e| {
                    StoreError::Backend(format!("SQLite lookup project default failed: {e}"))
                })?;
            let raw_default = proj_row.ok_or_else(|| StoreError::ObjectNotFound {
                message: format!("project '{}' not found", input.project_id),
            })?;
            let is_default = input.name == effective_default_bookmark(raw_default.as_deref());

            let commit_exists: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM commits WHERE project_id = ?1 AND commit_id = ?2)",
                    params![input.project_id, input.commit_id],
                    |row| row.get(0),
                )
                .map_err(|e| {
                    StoreError::Backend(format!("SQLite check commit existence failed: {e}"))
                })?;
            if !commit_exists {
                return Err(StoreError::MissingDependency {
                    parent_kind: "global_bookmark",
                    missing_kind: "commit",
                    id_hex: hex::encode(&input.commit_id),
                });
            }

            let existing = select_bookmark_tx(&tx, &input.project_id, &input.name)?;
            check_global_bookmark_cas(
                existing.as_ref(),
                &input.cas,
                &input.project_id,
                &input.name,
            )?;
            check_expected_is_default(
                is_default,
                input.expected_is_default,
                &input.project_id,
                &input.name,
            )?;

            if let Some(cur) = existing.as_ref()
                && is_global_bookmark_set_noop(cur, &input)
            {
                return Ok(SetGlobalBookmarkOutcome {
                    bookmark: cur.clone(),
                    changed: false,
                    is_default,
                });
            }

            let max_hist = max_history_version_tx(&tx, &input.project_id, &input.name)?;
            let next_ver = next_bookmark_version(existing.as_ref().map(|e| e.version), max_hist)?;
            let ver_i64 = encode_sql_u64_version(next_ver)?;
            let (event_kind, old_commit_id, policy, description) = match existing {
                Some(cur) => (
                    GlobalBookmarkEventKind::Update,
                    Some(cur.commit_id),
                    cur.policy,
                    input.description.clone().unwrap_or(cur.description),
                ),
                None => (
                    GlobalBookmarkEventKind::Create,
                    None,
                    resolve_create_policy(input.create_policy, is_default),
                    input.description.clone().unwrap_or_default(),
                ),
            };

            tx.execute(
                "INSERT INTO global_bookmarks
                 (project_id, name, commit_id, version, fast_forward_only, disallow_delete,
                  reject_conflicted_commits, require_linear_history, description,
                  updated_by, updated_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
                 ON CONFLICT(project_id, name) DO UPDATE SET
                   commit_id = excluded.commit_id,
                   version = excluded.version,
                   fast_forward_only = excluded.fast_forward_only,
                   disallow_delete = excluded.disallow_delete,
                   reject_conflicted_commits = excluded.reject_conflicted_commits,
                   require_linear_history = excluded.require_linear_history,
                   description = excluded.description,
                   updated_by = excluded.updated_by,
                   updated_at_ms = excluded.updated_at_ms",
                params![
                    input.project_id,
                    input.name,
                    input.commit_id,
                    ver_i64,
                    i64::from(policy.fast_forward_only),
                    i64::from(policy.disallow_delete),
                    i64::from(policy.reject_conflicted_commits),
                    i64::from(policy.require_linear_history),
                    description,
                    input.updated_by,
                    input.updated_at_ms,
                ],
            )
            .map_err(|e| {
                StoreError::Backend(format!("SQLite upsert global_bookmark failed: {e}"))
            })?;

            insert_history_tx(
                &tx,
                &input.project_id,
                &input.name,
                next_ver,
                event_kind,
                old_commit_id.as_deref(),
                Some(&input.commit_id),
                &input.updated_by,
                input.updated_at_ms,
                &input.reason,
            )?;

            tx.commit().map_err(|e| {
                StoreError::Backend(format!("SQLite commit set_global_bookmark tx failed: {e}"))
            })?;

            Ok(SetGlobalBookmarkOutcome {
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
            })
        })
        .await
    }

    pub(super) async fn update_global_bookmark_policy_cas_impl(
        &self,
        input: &UpdateGlobalBookmarkPolicyInput,
    ) -> StoreResult<GlobalBookmarkRecord> {
        validate_bookmark_name(&input.name, "global bookmark name")?;
        let input = input.clone();
        self.with_write_conn(move |conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|e| {
                    StoreError::Backend(format!("SQLite begin update_policy tx failed: {e}"))
                })?;

            let project_exists: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM projects WHERE project_id = ?1)",
                    params![input.project_id],
                    |row| row.get(0),
                )
                .map_err(|e| {
                    StoreError::Backend(format!("SQLite check project existence failed: {e}"))
                })?;
            if !project_exists {
                return Err(StoreError::ObjectNotFound {
                    message: format!("project '{}' not found", input.project_id),
                });
            }

            let cur =
                select_bookmark_tx(&tx, &input.project_id, &input.name)?.ok_or_else(|| {
                    StoreError::ObjectNotFound {
                        message: format!(
                            "global bookmark '{}' not found in project '{}'",
                            input.name, input.project_id
                        ),
                    }
                })?;
            if let Some(exp_ver) = input.expected_version
                && cur.version != exp_ver
            {
                return Err(StoreError::CasConflict(format!(
                    "global bookmark '{}' in project '{}' is at version {}, expected {exp_ver}",
                    input.name, input.project_id, cur.version
                )));
            }

            let max_hist = max_history_version_tx(&tx, &input.project_id, &input.name)?;
            let next_ver = next_bookmark_version(Some(cur.version), max_hist)?;
            let ver_i64 = encode_sql_u64_version(next_ver)?;
            let description = input.description.unwrap_or(cur.description);

            tx.execute(
                "UPDATE global_bookmarks
                 SET version = ?3, fast_forward_only = ?4, disallow_delete = ?5,
                     reject_conflicted_commits = ?6, require_linear_history = ?7,
                     description = ?8, updated_by = ?9, updated_at_ms = ?10
                 WHERE project_id = ?1 AND name = ?2",
                params![
                    input.project_id,
                    input.name,
                    ver_i64,
                    i64::from(input.policy.fast_forward_only),
                    i64::from(input.policy.disallow_delete),
                    i64::from(input.policy.reject_conflicted_commits),
                    i64::from(input.policy.require_linear_history),
                    description,
                    input.updated_by,
                    input.updated_at_ms,
                ],
            )
            .map_err(|e| StoreError::Backend(format!("SQLite update policy failed: {e}")))?;

            insert_history_tx(
                &tx,
                &input.project_id,
                &input.name,
                next_ver,
                GlobalBookmarkEventKind::PolicyUpdate,
                Some(&cur.commit_id),
                Some(&cur.commit_id),
                &input.updated_by,
                input.updated_at_ms,
                &input.reason,
            )?;

            tx.commit().map_err(|e| {
                StoreError::Backend(format!("SQLite commit update_policy tx failed: {e}"))
            })?;

            Ok(GlobalBookmarkRecord {
                project_id: input.project_id,
                name: input.name,
                commit_id: cur.commit_id,
                version: next_ver,
                policy: input.policy,
                description,
                updated_by: input.updated_by,
                updated_at_ms: input.updated_at_ms,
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
        self.with_write_conn(move |conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|e| {
                    StoreError::Backend(format!("SQLite begin delete_bookmark tx failed: {e}"))
                })?;

            let proj_row: Option<Option<String>> = tx
                .query_row(
                    "SELECT default_bookmark FROM projects WHERE project_id = ?1",
                    params![input.project_id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|e| {
                    StoreError::Backend(format!("SQLite lookup project default failed: {e}"))
                })?;
            let raw_default = proj_row.ok_or_else(|| StoreError::ObjectNotFound {
                message: format!("project '{}' not found", input.project_id),
            })?;
            if input.name == effective_default_bookmark(raw_default.as_deref()) {
                return Err(StoreError::FailedPrecondition(format!(
                    "cannot delete project default bookmark '{}' in project '{}'",
                    input.name, input.project_id
                )));
            }

            let existing = select_bookmark_tx(&tx, &input.project_id, &input.name)?;
            check_global_bookmark_cas(
                existing.as_ref(),
                &input.cas,
                &input.project_id,
                &input.name,
            )?;
            let Some(cur) = existing else {
                return Ok(None);
            };
            if cur.policy.disallow_delete {
                return Err(StoreError::FailedPrecondition(format!(
                    "global bookmark '{}' in project '{}' has disallow_delete policy enabled",
                    input.name, input.project_id
                )));
            }

            let max_hist = max_history_version_tx(&tx, &input.project_id, &input.name)?;
            let tombstone_ver = next_bookmark_version(Some(cur.version), max_hist)?;
            tx.execute(
                "DELETE FROM global_bookmarks WHERE project_id = ?1 AND name = ?2",
                params![input.project_id, input.name],
            )
            .map_err(|e| {
                StoreError::Backend(format!("SQLite delete global_bookmark failed: {e}"))
            })?;

            insert_history_tx(
                &tx,
                &input.project_id,
                &input.name,
                tombstone_ver,
                GlobalBookmarkEventKind::Delete,
                Some(&cur.commit_id),
                None,
                &input.updated_by,
                input.updated_at_ms,
                &input.reason,
            )?;

            tx.commit().map_err(|e| {
                StoreError::Backend(format!("SQLite commit delete_bookmark tx failed: {e}"))
            })?;
            Ok(Some(tombstone_ver))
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
        let project_id = project_id.to_string();
        let name = name.to_string();
        let before_i64 = before_version.map(encode_sql_u64_version).transpose()?;
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        self.with_read_conn(move |conn| {
            let (sql, values): (&str, Vec<rusqlite::types::Value>) = match before_i64 {
                Some(bv) => (
                    "SELECT entry_id, version, event_kind, old_commit_id, new_commit_id,
                            updated_by, updated_at_ms, reason
                     FROM global_bookmark_history
                     WHERE project_id = ?1 AND name = ?2 AND version < ?3
                     ORDER BY version DESC
                     LIMIT ?4",
                    vec![project_id.into(), name.into(), bv.into(), limit_i64.into()],
                ),
                None => (
                    "SELECT entry_id, version, event_kind, old_commit_id, new_commit_id,
                            updated_by, updated_at_ms, reason
                     FROM global_bookmark_history
                     WHERE project_id = ?1 AND name = ?2
                     ORDER BY version DESC
                     LIMIT ?3",
                    vec![project_id.into(), name.into(), limit_i64.into()],
                ),
            };
            let mut stmt = conn.prepare(sql).map_err(|e| {
                StoreError::Backend(format!(
                    "SQLite prepare list_global_bookmark_history failed: {e}"
                ))
            })?;
            let mut rows = stmt
                .query(rusqlite::params_from_iter(values.iter()))
                .map_err(|e| {
                    StoreError::Backend(format!(
                        "SQLite query list_global_bookmark_history failed: {e}"
                    ))
                })?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().map_err(|e| {
                StoreError::Backend(format!("SQLite fetch bookmark history row failed: {e}"))
            })? {
                let entry_bytes: Vec<u8> = row.get(0).map_err(|e| {
                    StoreError::Backend(format!("SQLite read history entry_id failed: {e}"))
                })?;
                let raw_ver: i64 = row.get(1).map_err(|e| {
                    StoreError::Backend(format!("SQLite read history version failed: {e}"))
                })?;
                let raw_kind: i64 = row.get(2).map_err(|e| {
                    StoreError::Backend(format!("SQLite read history event_kind failed: {e}"))
                })?;
                let old_commit_id: Option<Vec<u8>> = row.get(3).map_err(|e| {
                    StoreError::Backend(format!("SQLite read history old_commit_id failed: {e}"))
                })?;
                let new_commit_id: Option<Vec<u8>> = row.get(4).map_err(|e| {
                    StoreError::Backend(format!("SQLite read history new_commit_id failed: {e}"))
                })?;
                let updated_by: String = row.get(5).map_err(|e| {
                    StoreError::Backend(format!("SQLite read history updated_by failed: {e}"))
                })?;
                let updated_at_ms: i64 = row.get(6).map_err(|e| {
                    StoreError::Backend(format!("SQLite read history updated_at_ms failed: {e}"))
                })?;
                let reason: String = row.get(7).map_err(|e| {
                    StoreError::Backend(format!("SQLite read history reason failed: {e}"))
                })?;
                out.push(GlobalBookmarkHistoryRecord {
                    entry_id: decode_history_entry_id(&entry_bytes)?,
                    version: decode_sql_u64_version(raw_ver, "global_bookmark_history")?,
                    event_kind: GlobalBookmarkEventKind::from_i64(raw_kind)?,
                    old_commit_id,
                    new_commit_id,
                    updated_by,
                    updated_at_ms,
                    reason,
                });
            }
            Ok(out)
        })
        .await
    }
}
