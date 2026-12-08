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

//! Cloud Spanner and Spanner Omni project default-bookmark and global bookmark persistence.
//!
//! # Authority and Crash-Safety Ordering
//! Point reads and paginated listings execute via lock-free `single_use()` queries. Mutable
//! transitions (`set_project_default_bookmark`, `set_global_bookmark_cas`,
//! `update_global_bookmark_policy_cas`, `delete_global_bookmark_cas`) run inside
//! `Serializable` `ReadWriteTransaction`s verifying project and commit existence before
//! mutating `GlobalBookmarks` and appending UUIDv4-keyed `GlobalBookmarkHistory` rows.
//!
//! # Concurrency and Merge Invariants
//! Insert-only mutations for new rows and buffered key deletes surface concurrent races
//! as [`StoreError::CasConflict`]. UUIDv4 `EntryId` keys avoid base-table primary-key
//! hotspotting, while `GlobalBookmarkHistoryByVersion` provides ordered descending scans and
//! enforces strictly monotonic versions across delete-and-recreate cycles.

use google_cloud_gax::error::rpc::Code as RpcCode;
use google_cloud_spanner::key;
use google_cloud_spanner::key::KeySet;
use google_cloud_spanner::mutation::Mutation;
use google_cloud_spanner::result::Row;
use google_cloud_spanner::statement::Statement;
use google_cloud_spanner::transaction::ReadWriteTransaction;

use super::codec::{drain_first_row, is_already_exists, map_spanner_err};
use super::{SpannerMetadataStore, TxAction};
use crate::store::{
    DeleteGlobalBookmarkInput, GlobalBookmarkEventKind, GlobalBookmarkHistoryRecord,
    GlobalBookmarkPolicy, GlobalBookmarkRecord, SetGlobalBookmarkInput, SetGlobalBookmarkOutcome,
    StoreError, StoreResult, UpdateGlobalBookmarkPolicyInput, check_expected_is_default,
    check_global_bookmark_cas, decode_history_entry_id, decode_sql_u64_version,
    effective_default_bookmark, encode_sql_u64_version, is_global_bookmark_set_noop,
    new_history_entry_id, next_bookmark_version, resolve_create_policy, utf8_prefix_upper_bound,
    validate_bookmark_commit_id, validate_bookmark_name, validate_global_bookmark_cas,
};

fn decode_spanner_bookmark_row(
    project_id: &str,
    row: &Row,
) -> Result<StoreResult<GlobalBookmarkRecord>, google_cloud_spanner::Error> {
    let name: String = row.get("Name")?;
    let commit_id: Vec<u8> = row.get("CommitId")?;
    let raw_version: i64 = row.get("Version")?;
    let fast_forward_only: bool = row.get("FastForwardOnly")?;
    let disallow_delete: bool = row.get("DisallowDelete")?;
    let reject_conflicted_commits: bool = row.get("RejectConflictedCommits")?;
    let require_linear_history: bool = row.get("RequireLinearHistory")?;
    let description: String = row.get("Description")?;
    let updated_by: String = row.get("UpdatedBy")?;
    let updated_at_ms: i64 = row.get("UpdatedAtMs")?;
    Ok(
        decode_sql_u64_version(raw_version, "GlobalBookmarks").map(|version| {
            GlobalBookmarkRecord {
                project_id: project_id.to_string(),
                name,
                commit_id,
                version,
                policy: GlobalBookmarkPolicy {
                    fast_forward_only,
                    disallow_delete,
                    reject_conflicted_commits,
                    require_linear_history,
                },
                description,
                updated_by,
                updated_at_ms,
            }
        }),
    )
}

async fn spanner_select_bookmark_tx(
    tx: &ReadWriteTransaction,
    project_id: &str,
    name: &str,
) -> Result<StoreResult<Option<GlobalBookmarkRecord>>, google_cloud_spanner::Error> {
    let stmt = Statement::builder(
        "SELECT Name, CommitId, Version, FastForwardOnly, DisallowDelete,
                RejectConflictedCommits, RequireLinearHistory, Description,
                UpdatedBy, UpdatedAtMs
         FROM GlobalBookmarks
         WHERE ProjectId = @project_id AND Name = @name",
    )
    .add_param("project_id", project_id)
    .add_param("name", name)
    .build();
    let rs = tx.execute_query(stmt).await?;
    match drain_first_row(rs).await? {
        Some(row) => Ok(decode_spanner_bookmark_row(project_id, &row)?.map(Some)),
        None => Ok(Ok(None)),
    }
}

async fn spanner_max_history_version_tx(
    tx: &ReadWriteTransaction,
    project_id: &str,
    name: &str,
) -> Result<StoreResult<Option<u64>>, google_cloud_spanner::Error> {
    let stmt = Statement::builder(
        "SELECT Version FROM GlobalBookmarkHistory@{FORCE_INDEX=GlobalBookmarkHistoryByVersion}
         WHERE ProjectId = @project_id AND Name = @name
         ORDER BY Version DESC
         LIMIT 1",
    )
    .add_param("project_id", project_id)
    .add_param("name", name)
    .build();
    let rs = tx.execute_query(stmt).await?;
    match drain_first_row(rs).await? {
        Some(row) => {
            let raw: i64 = row.get("Version")?;
            Ok(decode_sql_u64_version(raw, "GlobalBookmarkHistory").map(Some))
        }
        None => Ok(Ok(None)),
    }
}

#[allow(clippy::too_many_arguments)]
fn build_history_insert_mutation(
    project_id: &str,
    name: &str,
    version: u64,
    event_kind: GlobalBookmarkEventKind,
    old_commit_id: Option<Vec<u8>>,
    new_commit_id: Option<Vec<u8>>,
    updated_by: &str,
    updated_at_ms: i64,
    reason: &str,
) -> StoreResult<Mutation> {
    let entry_id = new_history_entry_id().to_vec();
    let ver_i64 = encode_sql_u64_version(version)?;
    let kind_i64 = event_kind.as_i64();
    Ok(Mutation::new_insert_builder("GlobalBookmarkHistory")
        .set("ProjectId")
        .to(project_id)
        .set("Name")
        .to(name)
        .set("EntryId")
        .to(&entry_id)
        .set("Version")
        .to(ver_i64)
        .set("EventKind")
        .to(kind_i64)
        .set("OldCommitId")
        .to(&old_commit_id)
        .set("NewCommitId")
        .to(&new_commit_id)
        .set("UpdatedBy")
        .to(updated_by)
        .set("UpdatedAtMs")
        .to(updated_at_ms)
        .set("Reason")
        .to(reason)
        .build())
}

impl SpannerMetadataStore {
    pub(super) async fn get_project_default_bookmark_impl(
        &self,
        project_id: &str,
    ) -> StoreResult<Option<String>> {
        crate::resilience::run_with_rpc_deadline("Spanner read", async {
            let stmt = Statement::builder(
                "SELECT DefaultBookmark FROM Projects WHERE ProjectId = @project_id",
            )
            .add_param("project_id", project_id);
            let rs = self.single_use_query(stmt).await?;
            let Some(row) = drain_first_row(rs).await.map_err(map_spanner_err)? else {
                return Err(StoreError::ObjectNotFound {
                    message: format!("project '{project_id}' not found"),
                });
            };
            let default_bm: Option<String> = row.get("DefaultBookmark").map_err(map_spanner_err)?;
            Ok(default_bm)
        })
        .await
    }

    pub(super) async fn get_project_default_bookmark_record_impl(
        &self,
        project_id: &str,
    ) -> StoreResult<(String, Option<GlobalBookmarkRecord>)> {
        crate::resilience::run_with_rpc_deadline("Spanner read", async {
            let stmt = Statement::builder(
                "SELECT p.DefaultBookmark,
                        gb.Name, gb.CommitId, gb.Version, gb.FastForwardOnly,
                        gb.DisallowDelete, gb.RejectConflictedCommits,
                        gb.RequireLinearHistory, gb.Description,
                        gb.UpdatedBy, gb.UpdatedAtMs
                 FROM Projects p
                 LEFT JOIN GlobalBookmarks gb
                   ON gb.ProjectId = p.ProjectId
                  AND gb.Name = COALESCE(NULLIF(p.DefaultBookmark, ''), 'main')
                 WHERE p.ProjectId = @project_id",
            )
            .add_param("project_id", project_id);
            let rs = self.single_use_query(stmt).await?;
            let Some(row) = drain_first_row(rs).await.map_err(map_spanner_err)? else {
                return Err(StoreError::ObjectNotFound {
                    message: format!("project '{project_id}' not found"),
                });
            };
            let raw_default: Option<String> =
                row.get("DefaultBookmark").map_err(map_spanner_err)?;
            let effective = effective_default_bookmark(raw_default.as_deref()).to_string();
            let bm_name: Option<String> = row.get("Name").map_err(map_spanner_err)?;
            let record = match bm_name {
                Some(_) => Some(
                    decode_spanner_bookmark_row(project_id, &row).map_err(map_spanner_err)??,
                ),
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
        let is_cas = expected.is_some();

        self.run_rw_tx(async move |tx| {
            let proj_stmt = Statement::builder(
                "SELECT DefaultBookmark FROM Projects WHERE ProjectId = @project_id",
            )
            .add_param("project_id", &project_id)
            .build();
            let proj_rs = tx.execute_query(proj_stmt).await?;
            let Some(proj_row) = drain_first_row(proj_rs).await? else {
                return Ok(TxAction::Rollback(Err(StoreError::ObjectNotFound {
                    message: format!("project '{project_id}' not found"),
                })));
            };
            let current_raw: Option<String> = proj_row.get("DefaultBookmark")?;
            let previous = effective_default_bookmark(current_raw.as_deref()).to_string();
            if let Some(exp) = expected.as_deref()
                && previous != exp
            {
                return Ok(TxAction::Rollback(Err(StoreError::CasConflict(format!(
                    "project '{project_id}' default bookmark is '{previous}', expected '{exp}'"
                )))));
            }

            let mut mutations = vec![
                Mutation::new_update_builder("Projects")
                    .set("ProjectId")
                    .to(&project_id)
                    .set("DefaultBookmark")
                    .to(&default_bookmark)
                    .build(),
            ];

            let mut record =
                match spanner_select_bookmark_tx(&tx, &project_id, &default_bookmark).await? {
                    Ok(r) => r,
                    Err(e) => return Ok(TxAction::Rollback(Err(e))),
                };

            if apply_mainline_policy && let Some(ref mut cur) = record {
                let hardened = cur.policy.with_mainline_defaults();
                if hardened != cur.policy {
                    let max_hist =
                        match spanner_max_history_version_tx(&tx, &project_id, &default_bookmark)
                            .await?
                        {
                            Ok(v) => v,
                            Err(e) => return Ok(TxAction::Rollback(Err(e))),
                        };
                    let next_ver = match next_bookmark_version(Some(cur.version), max_hist) {
                        Ok(v) => v,
                        Err(e) => return Ok(TxAction::Rollback(Err(e))),
                    };
                    let ver_i64 = match encode_sql_u64_version(next_ver) {
                        Ok(v) => v,
                        Err(e) => return Ok(TxAction::Rollback(Err(e))),
                    };
                    mutations.push(
                        Mutation::new_update_builder("GlobalBookmarks")
                            .set("ProjectId")
                            .to(&project_id)
                            .set("Name")
                            .to(&default_bookmark)
                            .set("Version")
                            .to(ver_i64)
                            .set("FastForwardOnly")
                            .to(hardened.fast_forward_only)
                            .set("DisallowDelete")
                            .to(hardened.disallow_delete)
                            .set("RejectConflictedCommits")
                            .to(hardened.reject_conflicted_commits)
                            .set("RequireLinearHistory")
                            .to(hardened.require_linear_history)
                            .set("UpdatedBy")
                            .to(&updated_by)
                            .set("UpdatedAtMs")
                            .to(updated_at_ms)
                            .build(),
                    );
                    let hist_mut = match build_history_insert_mutation(
                        &project_id,
                        &default_bookmark,
                        next_ver,
                        GlobalBookmarkEventKind::PolicyUpdate,
                        Some(cur.commit_id.clone()),
                        Some(cur.commit_id.clone()),
                        &updated_by,
                        updated_at_ms,
                        "applied mainline policy on default bookmark change",
                    ) {
                        Ok(m) => m,
                        Err(e) => return Ok(TxAction::Rollback(Err(e))),
                    };
                    mutations.push(hist_mut);
                    cur.policy = hardened;
                    cur.version = next_ver;
                    cur.updated_by = updated_by.clone();
                    cur.updated_at_ms = updated_at_ms;
                }
            }

            tx.buffer(mutations)?;
            Ok(TxAction::Commit((previous, record)))
        })
        .await
        .map_err(|err| {
            if is_already_exists(&err)
                || (is_cas && err.status().is_some_and(|s| s.code == RpcCode::Aborted))
            {
                StoreError::CasConflict("project default bookmark updated concurrently".to_string())
            } else {
                map_spanner_err(err)
            }
        })?
    }

    pub(super) async fn get_global_bookmark_impl(
        &self,
        project_id: &str,
        name: &str,
    ) -> StoreResult<Option<GlobalBookmarkRecord>> {
        crate::resilience::run_with_rpc_deadline("Spanner read", async {
            let stmt = Statement::builder(
                "SELECT Name, CommitId, Version, FastForwardOnly, DisallowDelete,
                        RejectConflictedCommits, RequireLinearHistory, Description,
                        UpdatedBy, UpdatedAtMs
                 FROM GlobalBookmarks
                 WHERE ProjectId = @project_id AND Name = @name",
            )
            .add_param("project_id", project_id)
            .add_param("name", name);
            let rs = self.single_use_query(stmt).await?;
            let Some(row) = drain_first_row(rs).await.map_err(map_spanner_err)? else {
                return Ok(None);
            };
            decode_spanner_bookmark_row(project_id, &row)
                .map_err(map_spanner_err)?
                .map(Some)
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
        let prefix = prefix.filter(|p| !p.is_empty());
        let upper = prefix.and_then(utf8_prefix_upper_bound);
        let after = after_name.filter(|a| !a.is_empty());
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);

        crate::resilience::run_with_rpc_deadline("Spanner read", async {
            let mut sql = String::from(
                "SELECT Name, CommitId, Version, FastForwardOnly, DisallowDelete,
                        RejectConflictedCommits, RequireLinearHistory, Description,
                        UpdatedBy, UpdatedAtMs
                 FROM GlobalBookmarks
                 WHERE ProjectId = @project_id",
            );
            if prefix.is_some() {
                sql.push_str(" AND Name >= @prefix");
            }
            if upper.is_some() {
                sql.push_str(" AND Name < @upper");
            }
            if after.is_some() {
                sql.push_str(" AND Name > @after");
            }
            sql.push_str(" ORDER BY Name ASC LIMIT @limit");

            let mut builder = Statement::builder(sql)
                .add_param("project_id", project_id)
                .add_param("limit", limit_i64);
            if let Some(p) = prefix {
                builder = builder.add_param("prefix", p);
            }
            if let Some(ref u) = upper {
                builder = builder.add_param("upper", u);
            }
            if let Some(a) = after {
                builder = builder.add_param("after", a);
            }

            let mut rs = self.single_use_query(builder).await?;
            let mut out = Vec::new();
            while let Some(row) = rs.next().await.transpose().map_err(map_spanner_err)? {
                let rec =
                    decode_spanner_bookmark_row(project_id, &row).map_err(map_spanner_err)??;
                out.push(rec);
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
        let is_cas = input.cas.is_constrained() || input.expected_is_default.is_some();
        let proj_for_err = input.project_id.clone();
        let name_for_err = input.name.clone();

        self.run_rw_tx(async move |tx| {
            let proj_stmt = Statement::builder(
                "SELECT DefaultBookmark FROM Projects WHERE ProjectId = @project_id",
            )
            .add_param("project_id", &input.project_id)
            .build();
            let proj_rs = tx.execute_query(proj_stmt).await?;
            let Some(proj_row) = drain_first_row(proj_rs).await? else {
                return Ok(TxAction::Rollback(Err(StoreError::ObjectNotFound {
                    message: format!("project '{}' not found", input.project_id),
                })));
            };
            let raw_default: Option<String> = proj_row.get("DefaultBookmark")?;
            let is_default =
                input.name == effective_default_bookmark(raw_default.as_deref());

            let commit_stmt = Statement::builder(
                "SELECT 1 FROM Commits WHERE ProjectId = @project_id AND CommitId = @commit_id",
            )
            .add_param("project_id", &input.project_id)
            .add_param("commit_id", &input.commit_id)
            .build();
            let commit_rs = tx.execute_query(commit_stmt).await?;
            if drain_first_row(commit_rs).await?.is_none() {
                return Ok(TxAction::Rollback(Err(StoreError::MissingDependency {
                    parent_kind: "global_bookmark",
                    missing_kind: "commit",
                    id_hex: hex::encode(&input.commit_id),
                })));
            }

            let existing =
                match spanner_select_bookmark_tx(&tx, &input.project_id, &input.name).await? {
                    Ok(r) => r,
                    Err(e) => return Ok(TxAction::Rollback(Err(e))),
                };
            if let Err(e) = check_global_bookmark_cas(
                existing.as_ref(),
                &input.cas,
                &input.project_id,
                &input.name,
            ) {
                return Ok(TxAction::Rollback(Err(e)));
            }
            if let Err(e) = check_expected_is_default(
                is_default,
                input.expected_is_default,
                &input.project_id,
                &input.name,
            ) {
                return Ok(TxAction::Rollback(Err(e)));
            }
            if let Some(cur) = existing.as_ref()
                && is_global_bookmark_set_noop(cur, &input)
            {
                return Ok(TxAction::Rollback(Ok(SetGlobalBookmarkOutcome {
                    bookmark: cur.clone(),
                    changed: false,
                    is_default,
                })));
            }

            let max_hist =
                match spanner_max_history_version_tx(&tx, &input.project_id, &input.name).await? {
                    Ok(v) => v,
                    Err(e) => return Ok(TxAction::Rollback(Err(e))),
                };
            let next_ver = match next_bookmark_version(existing.as_ref().map(|e| e.version), max_hist) {
                Ok(v) => v,
                Err(e) => return Ok(TxAction::Rollback(Err(e))),
            };
            let ver_i64 = match encode_sql_u64_version(next_ver) {
                Ok(v) => v,
                Err(e) => return Ok(TxAction::Rollback(Err(e))),
            };

            let (event_kind, old_commit_id, policy, description, bm_mut) = match existing {
                Some(cur) => {
                    let desc = input.description.clone().unwrap_or(cur.description);
                    let m = Mutation::new_update_builder("GlobalBookmarks")
                        .set("ProjectId")
                        .to(&input.project_id)
                        .set("Name")
                        .to(&input.name)
                        .set("CommitId")
                        .to(&input.commit_id)
                        .set("Version")
                        .to(ver_i64)
                        .set("Description")
                        .to(&desc)
                        .set("UpdatedBy")
                        .to(&input.updated_by)
                        .set("UpdatedAtMs")
                        .to(input.updated_at_ms)
                        .build();
                    (
                        GlobalBookmarkEventKind::Update,
                        Some(cur.commit_id),
                        cur.policy,
                        desc,
                        m,
                    )
                }
                None => {
                    let desc = input.description.clone().unwrap_or_default();
                    let create_policy = resolve_create_policy(input.create_policy, is_default);
                    let m = Mutation::new_insert_builder("GlobalBookmarks")
                        .set("ProjectId")
                        .to(&input.project_id)
                        .set("Name")
                        .to(&input.name)
                        .set("CommitId")
                        .to(&input.commit_id)
                        .set("Version")
                        .to(ver_i64)
                        .set("FastForwardOnly")
                        .to(create_policy.fast_forward_only)
                        .set("DisallowDelete")
                        .to(create_policy.disallow_delete)
                        .set("RejectConflictedCommits")
                        .to(create_policy.reject_conflicted_commits)
                        .set("RequireLinearHistory")
                        .to(create_policy.require_linear_history)
                        .set("Description")
                        .to(&desc)
                        .set("UpdatedBy")
                        .to(&input.updated_by)
                        .set("UpdatedAtMs")
                        .to(input.updated_at_ms)
                        .build();
                    (
                        GlobalBookmarkEventKind::Create,
                        None,
                        create_policy,
                        desc,
                        m,
                    )
                }
            };

            let hist_mut = match build_history_insert_mutation(
                &input.project_id,
                &input.name,
                next_ver,
                event_kind,
                old_commit_id,
                Some(input.commit_id.clone()),
                &input.updated_by,
                input.updated_at_ms,
                &input.reason,
            ) {
                Ok(m) => m,
                Err(e) => return Ok(TxAction::Rollback(Err(e))),
            };

            tx.buffer([bm_mut, hist_mut])?;
            Ok(TxAction::Commit(SetGlobalBookmarkOutcome {
                bookmark: GlobalBookmarkRecord {
                    project_id: input.project_id.clone(),
                    name: input.name.clone(),
                    commit_id: input.commit_id.clone(),
                    version: next_ver,
                    policy,
                    description,
                    updated_by: input.updated_by.clone(),
                    updated_at_ms: input.updated_at_ms,
                },
                changed: true,
                is_default,
            }))
        })
        .await
        .map_err(|err| {
            if is_already_exists(&err)
                || (is_cas && err.status().is_some_and(|s| s.code == RpcCode::Aborted))
            {
                StoreError::CasConflict(format!(
                    "global bookmark '{name_for_err}' updated concurrently in project '{proj_for_err}'"
                ))
            } else {
                map_spanner_err(err)
            }
        })?
    }

    pub(super) async fn update_global_bookmark_policy_cas_impl(
        &self,
        input: &UpdateGlobalBookmarkPolicyInput,
    ) -> StoreResult<GlobalBookmarkRecord> {
        validate_bookmark_name(&input.name, "global bookmark name")?;
        let input = input.clone();
        let is_cas = input.expected_version.is_some();
        let proj_for_err = input.project_id.clone();
        let name_for_err = input.name.clone();

        self.run_rw_tx(async move |tx| {
            let proj_stmt =
                Statement::builder("SELECT 1 FROM Projects WHERE ProjectId = @project_id")
                    .add_param("project_id", &input.project_id)
                    .build();
            let proj_rs = tx.execute_query(proj_stmt).await?;
            if drain_first_row(proj_rs).await?.is_none() {
                return Ok(TxAction::Rollback(Err(StoreError::ObjectNotFound {
                    message: format!("project '{}' not found", input.project_id),
                })));
            }

            let existing =
                match spanner_select_bookmark_tx(&tx, &input.project_id, &input.name).await? {
                    Ok(r) => r,
                    Err(e) => return Ok(TxAction::Rollback(Err(e))),
                };
            let Some(cur) = existing else {
                return Ok(TxAction::Rollback(Err(StoreError::ObjectNotFound {
                    message: format!(
                        "global bookmark '{}' not found in project '{}'",
                        input.name, input.project_id
                    ),
                })));
            };
            if let Some(exp_ver) = input.expected_version
                && cur.version != exp_ver
            {
                return Ok(TxAction::Rollback(Err(StoreError::CasConflict(format!(
                    "global bookmark '{}' in project '{}' is at version {}, expected {exp_ver}",
                    input.name, input.project_id, cur.version
                )))));
            }

            let max_hist =
                match spanner_max_history_version_tx(&tx, &input.project_id, &input.name).await? {
                    Ok(v) => v,
                    Err(e) => return Ok(TxAction::Rollback(Err(e))),
                };
            let next_ver = match next_bookmark_version(Some(cur.version), max_hist) {
                Ok(v) => v,
                Err(e) => return Ok(TxAction::Rollback(Err(e))),
            };
            let ver_i64 = match encode_sql_u64_version(next_ver) {
                Ok(v) => v,
                Err(e) => return Ok(TxAction::Rollback(Err(e))),
            };
            let description = input.description.clone().unwrap_or(cur.description);

            let bm_mut = Mutation::new_update_builder("GlobalBookmarks")
                .set("ProjectId")
                .to(&input.project_id)
                .set("Name")
                .to(&input.name)
                .set("Version")
                .to(ver_i64)
                .set("FastForwardOnly")
                .to(input.policy.fast_forward_only)
                .set("DisallowDelete")
                .to(input.policy.disallow_delete)
                .set("RejectConflictedCommits")
                .to(input.policy.reject_conflicted_commits)
                .set("RequireLinearHistory")
                .to(input.policy.require_linear_history)
                .set("Description")
                .to(&description)
                .set("UpdatedBy")
                .to(&input.updated_by)
                .set("UpdatedAtMs")
                .to(input.updated_at_ms)
                .build();
            let hist_mut = match build_history_insert_mutation(
                &input.project_id,
                &input.name,
                next_ver,
                GlobalBookmarkEventKind::PolicyUpdate,
                Some(cur.commit_id.clone()),
                Some(cur.commit_id.clone()),
                &input.updated_by,
                input.updated_at_ms,
                &input.reason,
            ) {
                Ok(m) => m,
                Err(e) => return Ok(TxAction::Rollback(Err(e))),
            };
            tx.buffer([bm_mut, hist_mut])?;
            Ok(TxAction::Commit(GlobalBookmarkRecord {
                project_id: input.project_id.clone(),
                name: input.name.clone(),
                commit_id: cur.commit_id,
                version: next_ver,
                policy: input.policy,
                description,
                updated_by: input.updated_by.clone(),
                updated_at_ms: input.updated_at_ms,
            }))
        })
        .await
        .map_err(|err| {
            if is_already_exists(&err)
                || (is_cas && err.status().is_some_and(|s| s.code == RpcCode::Aborted))
            {
                StoreError::CasConflict(format!(
                    "global bookmark '{name_for_err}' policy updated concurrently in project '{proj_for_err}'"
                ))
            } else {
                map_spanner_err(err)
            }
        })?
    }

    pub(super) async fn delete_global_bookmark_cas_impl(
        &self,
        input: &DeleteGlobalBookmarkInput,
    ) -> StoreResult<Option<u64>> {
        validate_bookmark_name(&input.name, "global bookmark name")?;
        validate_global_bookmark_cas(&input.cas)?;
        let input = input.clone();
        let is_cas = input.cas.is_constrained();
        let proj_for_err = input.project_id.clone();
        let name_for_err = input.name.clone();

        self.run_rw_tx(async move |tx| {
            let proj_stmt = Statement::builder(
                "SELECT DefaultBookmark FROM Projects WHERE ProjectId = @project_id",
            )
            .add_param("project_id", &input.project_id)
            .build();
            let proj_rs = tx.execute_query(proj_stmt).await?;
            let Some(proj_row) = drain_first_row(proj_rs).await? else {
                return Ok(TxAction::Rollback(Err(StoreError::ObjectNotFound {
                    message: format!("project '{}' not found", input.project_id),
                })));
            };
            let raw_default: Option<String> = proj_row.get("DefaultBookmark")?;
            if input.name == effective_default_bookmark(raw_default.as_deref()) {
                return Ok(TxAction::Rollback(Err(StoreError::FailedPrecondition(
                    format!(
                        "cannot delete project default bookmark '{}' in project '{}'",
                        input.name, input.project_id
                    ),
                ))));
            }

            let existing =
                match spanner_select_bookmark_tx(&tx, &input.project_id, &input.name).await? {
                    Ok(r) => r,
                    Err(e) => return Ok(TxAction::Rollback(Err(e))),
                };
            if let Err(e) = check_global_bookmark_cas(
                existing.as_ref(),
                &input.cas,
                &input.project_id,
                &input.name,
            ) {
                return Ok(TxAction::Rollback(Err(e)));
            }
            let Some(cur) = existing else {
                return Ok(TxAction::Rollback(Ok(None)));
            };
            if cur.policy.disallow_delete {
                return Ok(TxAction::Rollback(Err(StoreError::FailedPrecondition(
                    format!(
                        "global bookmark '{}' in project '{}' has disallow_delete policy enabled",
                        input.name, input.project_id
                    ),
                ))));
            }

            let max_hist =
                match spanner_max_history_version_tx(&tx, &input.project_id, &input.name).await? {
                    Ok(v) => v,
                    Err(e) => return Ok(TxAction::Rollback(Err(e))),
                };
            let tombstone_ver = match next_bookmark_version(Some(cur.version), max_hist) {
                Ok(v) => v,
                Err(e) => return Ok(TxAction::Rollback(Err(e))),
            };

            let del_mut = Mutation::delete(
                "GlobalBookmarks",
                KeySet::builder()
                    .add_key(key![input.project_id.as_str(), input.name.as_str()])
                    .build(),
            );

            let hist_mut = match build_history_insert_mutation(
                &input.project_id,
                &input.name,
                tombstone_ver,
                GlobalBookmarkEventKind::Delete,
                Some(cur.commit_id),
                None,
                &input.updated_by,
                input.updated_at_ms,
                &input.reason,
            ) {
                Ok(m) => m,
                Err(e) => return Ok(TxAction::Rollback(Err(e))),
            };
            tx.buffer([del_mut, hist_mut])?;
            Ok(TxAction::Commit(Some(tombstone_ver)))
        })
        .await
        .map_err(|err| {
            if is_already_exists(&err)
                || (is_cas && err.status().is_some_and(|s| s.code == RpcCode::Aborted))
            {
                StoreError::CasConflict(format!(
                    "global bookmark '{name_for_err}' deleted concurrently in project '{proj_for_err}'"
                ))
            } else {
                map_spanner_err(err)
            }
        })?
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

        crate::resilience::run_with_rpc_deadline("Spanner read", async {
            let builder = match before_i64 {
                Some(bv) => Statement::builder(
                    "SELECT EntryId, Version, EventKind, OldCommitId, NewCommitId,
                            UpdatedBy, UpdatedAtMs, Reason
                     FROM GlobalBookmarkHistory@{FORCE_INDEX=GlobalBookmarkHistoryByVersion}
                     WHERE ProjectId = @project_id AND Name = @name AND Version < @before_ver
                     ORDER BY Version DESC
                     LIMIT @limit",
                )
                .add_param("project_id", project_id)
                .add_param("name", name)
                .add_param("before_ver", bv)
                .add_param("limit", limit_i64),
                None => Statement::builder(
                    "SELECT EntryId, Version, EventKind, OldCommitId, NewCommitId,
                            UpdatedBy, UpdatedAtMs, Reason
                     FROM GlobalBookmarkHistory@{FORCE_INDEX=GlobalBookmarkHistoryByVersion}
                     WHERE ProjectId = @project_id AND Name = @name
                     ORDER BY Version DESC
                     LIMIT @limit",
                )
                .add_param("project_id", project_id)
                .add_param("name", name)
                .add_param("limit", limit_i64),
            };
            let mut rs = self.single_use_query(builder).await?;
            let mut out = Vec::new();
            while let Some(row) = rs.next().await.transpose().map_err(map_spanner_err)? {
                let entry_bytes: Vec<u8> = row.get("EntryId").map_err(map_spanner_err)?;
                let raw_ver: i64 = row.get("Version").map_err(map_spanner_err)?;
                let raw_kind: i64 = row.get("EventKind").map_err(map_spanner_err)?;
                let old_commit_id: Option<Vec<u8>> =
                    row.get("OldCommitId").map_err(map_spanner_err)?;
                let new_commit_id: Option<Vec<u8>> =
                    row.get("NewCommitId").map_err(map_spanner_err)?;
                let updated_by: String = row.get("UpdatedBy").map_err(map_spanner_err)?;
                let updated_at_ms: i64 = row.get("UpdatedAtMs").map_err(map_spanner_err)?;
                let reason: String = row.get("Reason").map_err(map_spanner_err)?;
                out.push(GlobalBookmarkHistoryRecord {
                    entry_id: decode_history_entry_id(&entry_bytes)?,
                    version: decode_sql_u64_version(raw_ver, "GlobalBookmarkHistory")?,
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
