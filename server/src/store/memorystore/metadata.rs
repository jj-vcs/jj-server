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

//! `MetadataStore` trait implementation for `MemoryMetadataStore`.
//!
//! # Authority and Crash-Safety Ordering
//! Project-scoped objects and repository-scoped operations mirror persistent backend
//! schemas in `Mutex`-guarded maps while rejecting cross-project namespace collisions.
//!
//! # Concurrency and Merge Invariants
//! Lock acquisition follows a fixed hierarchy (`projects` -> `repos` -> `project_names`,
//! `project_blobs` -> `blobs`, and `projects` -> `repos` -> `views` -> `ops` -> `workspaces`)
//! so concurrent reads and writes never deadlock.

use std::collections::{HashMap, HashSet};
use std::ops::Bound;
use std::sync::atomic::Ordering;

use async_trait::async_trait;
use jj_server_common::backend::*;
use jj_server_common::op_store::*;
use jj_server_common::workspace::WorkspaceState;

use super::{CommitId, MemoryMetadataStore, OpId, RepoMeta, StoredCommit};
use crate::store::{
    BlobRecord, DeleteGlobalBookmarkInput, GlobalBookmarkEventKind, GlobalBookmarkHistoryRecord,
    GlobalBookmarkRecord, MetadataStore, Receipted, RequestReceipt, SetGlobalBookmarkInput,
    SetGlobalBookmarkOutcome, StoreError, StoreResult, UpdateGlobalBookmarkPolicyInput,
    check_expected_is_default, check_global_bookmark_cas, effective_default_bookmark,
    encode_sql_u64_version, is_global_bookmark_set_noop, merge_blob_records_by_id,
    merge_replicated_locations, new_history_entry_id, next_bookmark_version, resolve_create_policy,
    validate_bookmark_commit_id, validate_bookmark_name, validate_global_bookmark_cas,
    verify_optional_repo_project,
};

#[cfg(test)]
impl MemoryMetadataStore {
    /// Test helper that inserts a commit with an arbitrary raw `u64` generation (such as
    /// `u64::MAX`) without enforcing the SQL-compatible `i64::MAX` upper bound.
    pub(crate) fn insert_commit_raw_generation_for_test(
        &self,
        project_id: &str,
        commit_id: &[u8],
        commit: &Commit,
        generation: u64,
    ) {
        let mut commits = self.commits.lock().unwrap();
        commits
            .entry(project_id.to_string())
            .or_default()
            .entry(commit_id.to_vec())
            .or_insert_with(|| {
                let seq = self.next_commit_seq.fetch_add(1, Ordering::Relaxed) + 1;
                StoredCommit {
                    commit: commit.clone(),
                    generation,
                    seq,
                }
            });
    }
}

#[async_trait]
impl MetadataStore for MemoryMetadataStore {
    fn backend_name(&self) -> &'static str {
        "memory"
    }

    async fn ping(&self) -> StoreResult<()> {
        Ok(())
    }

    async fn register_project(&self, project_id: &str, name: Option<&str>) -> StoreResult<()> {
        let clean_name = name.map(str::trim).filter(|s| !s.is_empty());
        let mut projects = self.projects.lock().unwrap();
        let repos = self.repos.lock().unwrap();
        let mut project_names = self.project_names.lock().unwrap();
        if let Some(existing_meta) = repos.get(project_id)
            && existing_meta.project_id != project_id
        {
            return Err(StoreError::ProjectAlreadyExists(format!(
                "project_id '{project_id}' conflicts with existing repository '{project_id}' bound to project '{}'",
                existing_meta.project_id
            )));
        }
        if let Some(alias) = clean_name {
            if let Some(existing) = project_names.get(alias)
                && existing != project_id
            {
                return Err(StoreError::ProjectAlreadyExists(alias.to_string()));
            }
            if let Some(prev_alias) = projects
                .get(project_id)
                .and_then(|meta| meta.name.as_deref())
                && prev_alias != alias
            {
                project_names.remove(prev_alias);
            }
            project_names.insert(alias.to_string(), project_id.to_string());
        }
        let entry = projects.entry(project_id.to_string()).or_default();
        if clean_name.is_some() {
            entry.name = clean_name.map(ToOwned::to_owned);
        }
        Ok(())
    }

    async fn is_project_registered(&self, project_id: &str) -> StoreResult<bool> {
        Ok(self.projects.lock().unwrap().contains_key(project_id))
    }

    async fn get_repo_project_id(&self, repo_id: &str) -> StoreResult<Option<String>> {
        Ok(self
            .repos
            .lock()
            .unwrap()
            .get(repo_id)
            .map(|m| m.project_id.clone()))
    }

    async fn get_repo_project_and_op_heads(
        &self,
        repo_id: &str,
    ) -> StoreResult<(String, Vec<OpId>)> {
        let repos = self.repos.lock().unwrap();
        let meta = repos.get(repo_id).ok_or_else(|| StoreError::RepoNotFound {
            repo_id: repo_id.to_string(),
            action: "reading repository op heads".to_string(),
        })?;
        Ok((meta.project_id.clone(), meta.op_heads.clone()))
    }

    async fn register_repo_in_project(
        &self,
        repo_id: &str,
        project_id: &str,
        name: Option<&str>,
    ) -> StoreResult<String> {
        let mut projects = self.projects.lock().unwrap();
        let mut repos = self.repos.lock().unwrap();

        if let Some(existing_meta) = repos.get(repo_id)
            && existing_meta.project_id != project_id
        {
            return Err(StoreError::RepoAlreadyExists(format!(
                "repository '{repo_id}' is already bound to project '{}', cannot rebind to '{project_id}'",
                existing_meta.project_id
            )));
        }
        if let Some(shadowed_repo) = repos.get(project_id)
            && shadowed_repo.project_id != project_id
        {
            return Err(StoreError::RepoAlreadyExists(format!(
                "project_id '{project_id}' conflicts with existing repository '{project_id}' bound to project '{}'",
                shadowed_repo.project_id
            )));
        }
        if repo_id != project_id && projects.contains_key(repo_id) {
            return Err(StoreError::RepoAlreadyExists(format!(
                "repository '{repo_id}' conflicts with existing project '{repo_id}'"
            )));
        }

        projects.entry(project_id.to_string()).or_default();
        let clean_name = name.map(str::trim).filter(|s| !s.is_empty());
        let existing = repos.get(repo_id);
        let effective_name = clean_name
            .map(ToOwned::to_owned)
            .or_else(|| existing.and_then(|m| m.name.clone()));
        let op_heads = existing
            .map(|m| m.op_heads.clone())
            .unwrap_or_else(|| vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()]);
        repos.insert(
            repo_id.to_string(),
            RepoMeta {
                project_id: project_id.to_string(),
                name: effective_name,
                op_heads,
            },
        );
        Ok(project_id.to_string())
    }

    async fn delete_repository(
        &self,
        repo_id: &str,
        expected_project_id: Option<&str>,
    ) -> StoreResult<bool> {
        // Acquire `repos` first, then child repo-scoped maps (`views`, `ops`, `workspaces`, `receipts`)
        // in lock-order so concurrent registrations or head updates cannot deadlock or
        // resurrect child rows across deletion.
        let mut repos = self.repos.lock().unwrap();
        let Some(meta) = repos.get(repo_id) else {
            return Ok(false);
        };
        if let Some(expected) = expected_project_id
            && meta.project_id != expected
        {
            return Err(StoreError::FailedPrecondition(format!(
                "repository '{repo_id}' belongs to project '{}', not '{expected}'",
                meta.project_id
            )));
        }
        let mut views = self.views.lock().unwrap();
        let mut ops = self.ops.lock().unwrap();
        let mut workspaces = self.workspaces.lock().unwrap();
        let mut receipts = self.receipts.lock().unwrap();
        repos.remove(repo_id);
        views.remove(repo_id);
        ops.remove(repo_id);
        workspaces.remove(repo_id);
        receipts.remove(repo_id);
        Ok(true)
    }

    async fn get_commit(&self, project_id: &str, commit_id: &[u8]) -> StoreResult<Option<Commit>> {
        let commits = self.commits.lock().unwrap();
        Ok(commits
            .get(project_id)
            .and_then(|m| m.get(commit_id))
            .map(|sc| sc.commit.clone()))
    }

    async fn has_commit(&self, project_id: &str, commit_id: &[u8]) -> StoreResult<bool> {
        let commits = self.commits.lock().unwrap();
        Ok(commits
            .get(project_id)
            .is_some_and(|m| m.contains_key(commit_id)))
    }

    async fn get_commit_generation(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> StoreResult<Option<u64>> {
        let commits = self.commits.lock().unwrap();
        Ok(commits
            .get(project_id)
            .and_then(|m| m.get(commit_id))
            .map(|sc| sc.generation))
    }

    async fn get_commit_with_generation(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> StoreResult<Option<(Commit, u64)>> {
        let commits = self.commits.lock().unwrap();
        Ok(commits
            .get(project_id)
            .and_then(|m| m.get(commit_id))
            .map(|sc| (sc.commit.clone(), sc.generation)))
    }

    async fn get_commit_generations(
        &self,
        project_id: &str,
        commit_ids: &[Vec<u8>],
    ) -> StoreResult<HashMap<Vec<u8>, u64>> {
        let commits = self.commits.lock().unwrap();
        let Some(proj_commits) = commits.get(project_id) else {
            return Ok(HashMap::new());
        };
        Ok(commit_ids
            .iter()
            .filter_map(|id| proj_commits.get(id).map(|sc| (id.clone(), sc.generation)))
            .collect())
    }

    async fn get_commits_with_generations_batch(
        &self,
        project_id: &str,
        commit_ids: &[Vec<u8>],
    ) -> StoreResult<HashMap<Vec<u8>, (Commit, u64)>> {
        if commit_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let commits = self.commits.lock().unwrap();
        let Some(proj_commits) = commits.get(project_id) else {
            return Ok(HashMap::new());
        };
        Ok(commit_ids
            .iter()
            .filter_map(|id| {
                proj_commits
                    .get(id)
                    .map(|sc| (id.clone(), (sc.commit.clone(), sc.generation)))
            })
            .collect())
    }

    async fn put_commit(
        &self,
        project_id: &str,
        commit_id: &[u8],
        commit: &Commit,
        generation: u64,
    ) -> StoreResult<()> {
        i64::try_from(generation).map_err(|_| {
            StoreError::InvalidArgument(format!("commit generation {generation} exceeds i64::MAX"))
        })?;
        let mut commits = self.commits.lock().unwrap();
        commits
            .entry(project_id.to_string())
            .or_default()
            .entry(commit_id.to_vec())
            .or_insert_with(|| {
                let seq = self.next_commit_seq.fetch_add(1, Ordering::Relaxed) + 1;
                StoredCommit {
                    commit: commit.clone(),
                    generation,
                    seq,
                }
            });
        Ok(())
    }

    async fn put_commits_batch(
        &self,
        project_id: &str,
        commits: &[(&[u8], &Commit, u64)],
    ) -> StoreResult<()> {
        if commits.is_empty() {
            return Ok(());
        }
        for &(_, _, generation) in commits {
            i64::try_from(generation).map_err(|_| {
                StoreError::InvalidArgument(format!(
                    "commit generation {generation} exceeds i64::MAX"
                ))
            })?;
        }
        let mut stored = self.commits.lock().unwrap();
        let proj = stored.entry(project_id.to_string()).or_default();
        for &(commit_id, commit, generation) in commits {
            proj.entry(commit_id.to_vec()).or_insert_with(|| {
                let seq = self.next_commit_seq.fetch_add(1, Ordering::Relaxed) + 1;
                StoredCommit {
                    commit: commit.clone(),
                    generation,
                    seq,
                }
            });
        }
        Ok(())
    }

    async fn list_commit_ids(
        &self,
        project_id: &str,
        after_commit_id: Option<&[u8]>,
        limit: usize,
    ) -> StoreResult<Vec<CommitId>> {
        let commits = self.commits.lock().unwrap();
        let Some(proj_commits) = commits.get(project_id) else {
            return Ok(Vec::new());
        };
        match after_commit_id {
            Some(cursor) if !cursor.is_empty() => Ok(proj_commits
                .range((Bound::Excluded(cursor.to_vec()), Bound::Unbounded))
                .take(limit)
                .map(|(k, _)| k.clone())
                .collect()),
            _ => Ok(proj_commits.keys().take(limit).cloned().collect()),
        }
    }

    async fn current_commit_watermark(&self, project_id: &str) -> StoreResult<Vec<u8>> {
        let commits = self.commits.lock().unwrap();
        let max_seq = commits
            .get(project_id)
            .and_then(|m| m.values().map(|sc| sc.seq).max())
            .unwrap_or(0);
        Ok(max_seq.to_be_bytes().to_vec())
    }

    async fn list_commit_ids_since(
        &self,
        project_id: &str,
        since_token: &[u8],
        limit: usize,
    ) -> StoreResult<(Vec<CommitId>, Vec<u8>, bool)> {
        let since_seq = if since_token.len() == 8 {
            u64::from_be_bytes(since_token.try_into().unwrap())
        } else {
            return Err(StoreError::InvalidArgument(
                "invalid memory commit sync token".to_string(),
            ));
        };
        let commits = self.commits.lock().unwrap();
        let Some(proj_commits) = commits.get(project_id) else {
            return Ok((Vec::new(), since_token.to_vec(), false));
        };
        let mut ordered: Vec<(u64, CommitId)> = proj_commits
            .iter()
            .filter(|(_, sc)| sc.seq > since_seq)
            .map(|(cid, sc)| (sc.seq, cid.clone()))
            .collect();
        ordered.sort_by_key(|(seq, _)| *seq);
        let has_more = ordered.len() > limit;
        if has_more {
            ordered.truncate(limit);
        }
        let Some(&(last_seq, _)) = ordered.last() else {
            return Ok((Vec::new(), since_token.to_vec(), false));
        };
        let ids = ordered.into_iter().map(|(_, cid)| cid).collect();
        Ok((ids, last_seq.to_be_bytes().to_vec(), has_more))
    }

    async fn resolve_commit_id_prefix(
        &self,
        project_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> StoreResult<Vec<CommitId>> {
        let commits = self.commits.lock().unwrap();
        let Some(proj_commits) = commits.get(project_id) else {
            return Ok(Vec::new());
        };
        Ok(proj_commits
            .range(min_id.to_vec()..=max_id.to_vec())
            .take(2)
            .map(|(k, _)| k.clone())
            .collect())
    }

    async fn get_tree(
        &self,
        project_id: &str,
        tree_id: &[u8],
    ) -> StoreResult<Option<Vec<TreeEntry>>> {
        let trees = self.trees.lock().unwrap();
        Ok(trees.get(project_id).and_then(|m| m.get(tree_id)).cloned())
    }

    async fn get_tree_page(
        &self,
        project_id: &str,
        tree_id: &[u8],
        after_name: Option<&str>,
        limit: usize,
    ) -> StoreResult<Option<Vec<TreeEntry>>> {
        let trees = self.trees.lock().unwrap();
        let Some(entries) = trees.get(project_id).and_then(|m| m.get(tree_id)) else {
            return Ok(None);
        };
        let iter = entries.iter().filter(|e| {
            after_name
                .filter(|a| !a.is_empty())
                .is_none_or(|after| e.name.as_bytes() > after.as_bytes())
        });
        Ok(Some(iter.take(limit).cloned().collect()))
    }

    async fn put_tree(
        &self,
        project_id: &str,
        tree_id: &[u8],
        entries: &[TreeEntry],
    ) -> StoreResult<()> {
        let mut sorted = entries.to_vec();
        sorted.sort_by(|a, b| a.name.as_bytes().cmp(b.name.as_bytes()));
        let mut trees = self.trees.lock().unwrap();
        trees
            .entry(project_id.to_string())
            .or_default()
            .entry(tree_id.to_vec())
            .or_insert(sorted);
        Ok(())
    }

    async fn put_trees_batch(
        &self,
        project_id: &str,
        trees: &[(&[u8], &[TreeEntry])],
    ) -> StoreResult<()> {
        if trees.is_empty() {
            return Ok(());
        }
        let mut seen_trees = HashSet::with_capacity(trees.len());
        let mut prepared: Vec<(Vec<u8>, Vec<TreeEntry>)> = Vec::with_capacity(trees.len());
        for &(tree_id, entries) in trees {
            if !seen_trees.insert(tree_id) {
                continue;
            }
            let mut seen_names = HashSet::with_capacity(entries.len());
            let mut sorted: Vec<TreeEntry> = entries
                .iter()
                .filter(|e| seen_names.insert(e.name.as_str()))
                .cloned()
                .collect();
            sorted.sort_by(|a, b| a.name.as_bytes().cmp(b.name.as_bytes()));
            prepared.push((tree_id.to_vec(), sorted));
        }
        let mut stored = self.trees.lock().unwrap();
        let proj = stored.entry(project_id.to_string()).or_default();
        for (tree_id, sorted) in prepared {
            proj.entry(tree_id).or_insert(sorted);
        }
        Ok(())
    }

    async fn find_existing_trees(
        &self,
        project_id: &str,
        tree_ids: &[Vec<u8>],
    ) -> StoreResult<HashSet<Vec<u8>>> {
        let trees = self.trees.lock().unwrap();
        let Some(proj_trees) = trees.get(project_id) else {
            return Ok(HashSet::new());
        };
        Ok(tree_ids
            .iter()
            .filter(|id| proj_trees.contains_key(id.as_slice()))
            .cloned()
            .collect())
    }

    async fn get_symlink(
        &self,
        project_id: &str,
        symlink_id: &[u8],
    ) -> StoreResult<Option<String>> {
        let symlinks = self.symlinks.lock().unwrap();
        Ok(symlinks
            .get(project_id)
            .and_then(|m| m.get(symlink_id))
            .cloned())
    }

    async fn put_symlink(
        &self,
        project_id: &str,
        symlink_id: &[u8],
        target: &str,
    ) -> StoreResult<()> {
        let mut symlinks = self.symlinks.lock().unwrap();
        symlinks
            .entry(project_id.to_string())
            .or_default()
            .entry(symlink_id.to_vec())
            .or_insert_with(|| target.to_string());
        Ok(())
    }

    async fn put_symlinks_batch(
        &self,
        project_id: &str,
        symlinks: &[(&[u8], &str)],
    ) -> StoreResult<()> {
        if symlinks.is_empty() {
            return Ok(());
        }
        let mut stored = self.symlinks.lock().unwrap();
        let proj = stored.entry(project_id.to_string()).or_default();
        for &(symlink_id, target) in symlinks {
            proj.entry(symlink_id.to_vec())
                .or_insert_with(|| target.to_string());
        }
        Ok(())
    }

    async fn find_existing_symlinks(
        &self,
        project_id: &str,
        symlink_ids: &[Vec<u8>],
    ) -> StoreResult<HashSet<Vec<u8>>> {
        let symlinks = self.symlinks.lock().unwrap();
        let Some(proj_symlinks) = symlinks.get(project_id) else {
            return Ok(HashSet::new());
        };
        Ok(symlink_ids
            .iter()
            .filter(|id| proj_symlinks.contains_key(id.as_slice()))
            .cloned()
            .collect())
    }

    async fn get_blob_record(
        &self,
        project_id: &str,
        blob_id: &[u8],
    ) -> StoreResult<Option<BlobRecord>> {
        let project_blobs = self.project_blobs.lock().unwrap();
        let authorized = project_blobs
            .get(project_id)
            .is_some_and(|set| set.contains(blob_id));
        if !authorized {
            return Ok(None);
        }
        let blobs = self.blobs.lock().unwrap();
        Ok(blobs.get(blob_id).cloned())
    }

    async fn get_blob_sizes_batch(
        &self,
        project_id: &str,
        blob_ids: &[Vec<u8>],
    ) -> StoreResult<HashMap<Vec<u8>, u64>> {
        let project_blobs = self.project_blobs.lock().unwrap();
        let Some(proj_set) = project_blobs.get(project_id) else {
            return Ok(HashMap::new());
        };
        let blobs = self.blobs.lock().unwrap();
        let mut out = HashMap::with_capacity(blob_ids.len());
        for id in blob_ids {
            if proj_set.contains(id.as_slice())
                && let Some(rec) = blobs.get(id.as_slice())
            {
                out.insert(id.clone(), rec.content_size);
            }
        }
        Ok(out)
    }

    async fn get_global_blob_record(&self, blob_id: &[u8]) -> StoreResult<Option<BlobRecord>> {
        let blobs = self.blobs.lock().unwrap();
        Ok(blobs.get(blob_id).cloned())
    }

    async fn put_blob_record(&self, project_id: &str, record: &BlobRecord) -> StoreResult<()> {
        i64::try_from(record.content_size).map_err(|_| {
            StoreError::InvalidArgument(format!(
                "blob content_size {} exceeds i64::MAX",
                record.content_size
            ))
        })?;
        let mut project_blobs = self.project_blobs.lock().unwrap();
        let mut blobs = self.blobs.lock().unwrap();
        blobs
            .entry(record.blob_id.clone())
            .and_modify(|existing| {
                if existing.primary_location.is_none() {
                    existing.primary_location = record.primary_location.clone();
                }
                if existing.inline_content.is_none() {
                    existing.inline_content = record.inline_content.clone();
                }
                for loc in &record.replicated_locations {
                    if !existing.replicated_locations.iter().any(|l| l == loc) {
                        existing.replicated_locations.push(loc.clone());
                    }
                }
            })
            .or_insert_with(|| record.clone());
        project_blobs
            .entry(project_id.to_string())
            .or_default()
            .insert(record.blob_id.clone());
        Ok(())
    }

    async fn put_blob_records_batch(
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
        let merged = merge_blob_records_by_id(records, false);
        // Preserve lock order `project_blobs` -> `blobs`.
        let mut project_blobs = self.project_blobs.lock().unwrap();
        let mut blobs = self.blobs.lock().unwrap();
        let proj_set = project_blobs.entry(project_id.to_string()).or_default();
        for record in merged {
            let blob_id = record.blob_id.clone();
            blobs
                .entry(blob_id.clone())
                .and_modify(|existing| {
                    if existing.primary_location.is_none() {
                        existing.primary_location = record.primary_location.clone();
                    }
                    if existing.inline_content.is_none() {
                        existing.inline_content = record.inline_content.clone();
                    }
                    merge_replicated_locations(
                        &mut existing.replicated_locations,
                        &record.replicated_locations,
                    );
                })
                .or_insert(record);
            proj_set.insert(blob_id);
        }
        Ok(())
    }

    async fn add_blob_replica_location(&self, blob_id: &[u8], location: &str) -> StoreResult<()> {
        let mut blobs = self.blobs.lock().unwrap();
        if let Some(rec) = blobs.get_mut(blob_id)
            && !rec.replicated_locations.iter().any(|l| l == location)
        {
            rec.replicated_locations.push(location.to_string());
        }
        Ok(())
    }

    async fn get_operation(&self, repo_id: &str, op_id: &[u8]) -> StoreResult<Option<Operation>> {
        let ops = self.ops.lock().unwrap();
        Ok(ops
            .get(repo_id)
            .and_then(|m| m.get(op_id))
            .map(|stored| stored.op.clone()))
    }

    async fn get_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        op_id: &[u8],
    ) -> StoreResult<Option<Operation>> {
        let repos = self.repos.lock().unwrap();
        verify_optional_repo_project(
            repo_id,
            repos.get(repo_id).map(|m| m.project_id.as_str()),
            Some(expected_project_id),
            "reading operations",
        )?;
        let ops = self.ops.lock().unwrap();
        Ok(ops
            .get(repo_id)
            .and_then(|m| m.get(op_id))
            .map(|stored| stored.op.clone()))
    }

    async fn put_operation(&self, repo_id: &str, op_id: &[u8], op: &Operation) -> StoreResult<()> {
        self.put_operation_inner(repo_id, None, op_id, op, false)
    }

    async fn put_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        op_id: &[u8],
        op: &Operation,
        require_dependencies_exist: bool,
    ) -> StoreResult<()> {
        self.put_operation_inner(
            repo_id,
            Some(expected_project_id),
            op_id,
            op,
            require_dependencies_exist,
        )
    }

    async fn resolve_operation_id_prefix(
        &self,
        repo_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> StoreResult<Vec<OpId>> {
        let ops = self.ops.lock().unwrap();
        let Some(repo_ops) = ops.get(repo_id) else {
            return Ok(Vec::new());
        };
        Ok(repo_ops
            .range(min_id.to_vec()..=max_id.to_vec())
            .take(2)
            .map(|(k, _)| k.clone())
            .collect())
    }

    async fn resolve_operation_id_prefix_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> StoreResult<Vec<OpId>> {
        let repos = self.repos.lock().unwrap();
        verify_optional_repo_project(
            repo_id,
            repos.get(repo_id).map(|m| m.project_id.as_str()),
            Some(expected_project_id),
            "resolving operation prefixes",
        )?;
        let ops = self.ops.lock().unwrap();
        let Some(repo_ops) = ops.get(repo_id) else {
            return Ok(Vec::new());
        };
        Ok(repo_ops
            .range(min_id.to_vec()..=max_id.to_vec())
            .take(2)
            .map(|(k, _)| k.clone())
            .collect())
    }

    async fn get_view(&self, repo_id: &str, view_id: &[u8]) -> StoreResult<Option<View>> {
        let views = self.views.lock().unwrap();
        Ok(views.get(repo_id).and_then(|m| m.get(view_id)).cloned())
    }

    async fn get_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
    ) -> StoreResult<Option<View>> {
        let repos = self.repos.lock().unwrap();
        verify_optional_repo_project(
            repo_id,
            repos.get(repo_id).map(|m| m.project_id.as_str()),
            Some(expected_project_id),
            "reading views",
        )?;
        let views = self.views.lock().unwrap();
        Ok(views.get(repo_id).and_then(|m| m.get(view_id)).cloned())
    }

    async fn has_view(&self, repo_id: &str, view_id: &[u8]) -> StoreResult<bool> {
        let views = self.views.lock().unwrap();
        Ok(views.get(repo_id).is_some_and(|m| m.contains_key(view_id)))
    }

    async fn has_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
    ) -> StoreResult<bool> {
        let repos = self.repos.lock().unwrap();
        verify_optional_repo_project(
            repo_id,
            repos.get(repo_id).map(|m| m.project_id.as_str()),
            Some(expected_project_id),
            "checking views",
        )?;
        let views = self.views.lock().unwrap();
        Ok(views.get(repo_id).is_some_and(|m| m.contains_key(view_id)))
    }

    async fn put_view(&self, repo_id: &str, view_id: &[u8], view: &View) -> StoreResult<()> {
        self.put_view_inner(repo_id, None, view_id, view)
    }

    async fn put_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
        view: &View,
    ) -> StoreResult<()> {
        self.put_view_inner(repo_id, Some(expected_project_id), view_id, view)
    }

    async fn get_op_heads(&self, repo_id: &str) -> StoreResult<Option<Vec<OpId>>> {
        let repos = self.repos.lock().unwrap();
        Ok(repos.get(repo_id).map(|m| m.op_heads.clone()))
    }

    async fn update_op_heads(
        &self,
        repo_id: &str,
        old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> StoreResult<Vec<OpId>> {
        self.update_op_heads_inner(repo_id, None, old_ids, new_id, false)
    }

    async fn update_op_heads_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        old_head_ids: &[Vec<u8>],
        new_head_id: &[u8],
        require_op_exists: bool,
    ) -> StoreResult<Vec<OpId>> {
        self.update_op_heads_inner(
            repo_id,
            Some(expected_project_id),
            old_head_ids,
            new_head_id,
            require_op_exists,
        )
    }

    async fn publish_operation_atomic(
        &self,
        repo_id: &str,
        view_id: &[u8],
        view: &View,
        op_id: &[u8],
        op: &Operation,
        old_ids: &[Vec<u8>],
    ) -> StoreResult<Vec<OpId>> {
        self.publish_operation_inner(repo_id, None, view_id, view, op_id, op, old_ids, false)
    }

    #[allow(clippy::too_many_arguments)]
    async fn publish_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
        view: &View,
        op_id: &[u8],
        op: &Operation,
        old_op_head_ids: &[Vec<u8>],
        require_dependencies_exist: bool,
    ) -> StoreResult<Vec<OpId>> {
        self.publish_operation_inner(
            repo_id,
            Some(expected_project_id),
            view_id,
            view,
            op_id,
            op,
            old_op_head_ids,
            require_dependencies_exist,
        )
    }

    async fn compare_and_swap_op_heads(
        &self,
        repo_id: &str,
        expected_old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> StoreResult<()> {
        self.compare_and_swap_op_heads_inner(repo_id, None, expected_old_ids, new_id, false)
    }

    async fn update_op_heads_cas_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        expected_exact_heads: &[Vec<u8>],
        new_head_id: &[u8],
        require_op_exists: bool,
    ) -> StoreResult<()> {
        self.compare_and_swap_op_heads_inner(
            repo_id,
            Some(expected_project_id),
            expected_exact_heads,
            new_head_id,
            require_op_exists,
        )
    }

    async fn get_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<Option<WorkspaceState>> {
        let workspaces = self.workspaces.lock().unwrap();
        Ok(workspaces
            .get(repo_id)
            .and_then(|m| m.get(workspace_name))
            .cloned())
    }

    async fn get_repo_project_and_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<Option<(String, Option<WorkspaceState>)>> {
        let repos = self.repos.lock().unwrap();
        let Some(meta) = repos.get(repo_id) else {
            return Ok(None);
        };
        let workspaces = self.workspaces.lock().unwrap();
        let ws = workspaces
            .get(repo_id)
            .and_then(|m| m.get(workspace_name))
            .cloned();
        Ok(Some((meta.project_id.clone(), ws)))
    }

    #[allow(clippy::too_many_arguments)]
    async fn publish_operation_with_workspace_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
        view: &View,
        op_id: &[u8],
        op: &Operation,
        old_op_head_ids: &[Vec<u8>],
        require_dependencies_exist: bool,
        workspace: &WorkspaceState,
        expected_operation_id: &[u8],
    ) -> StoreResult<Vec<OpId>> {
        self.publish_operation_with_workspace_inner(
            repo_id,
            Some(expected_project_id),
            view_id,
            view,
            op_id,
            op,
            old_op_head_ids,
            require_dependencies_exist,
            workspace,
            expected_operation_id,
        )
    }

    async fn put_workspace_cas(
        &self,
        workspace: &WorkspaceState,
        expected_operation_id: Option<&[u8]>,
    ) -> StoreResult<()> {
        self.put_workspace_cas_inner(None, workspace, expected_operation_id, false)
    }

    async fn put_workspace_cas_for_project(
        &self,
        expected_project_id: &str,
        workspace: &WorkspaceState,
        expected_operation_id: Option<&[u8]>,
        require_operation_exists: bool,
    ) -> StoreResult<()> {
        self.put_workspace_cas_inner(
            Some(expected_project_id),
            workspace,
            expected_operation_id,
            require_operation_exists,
        )
    }

    async fn list_workspaces(&self, repo_id: &str) -> StoreResult<Vec<WorkspaceState>> {
        let workspaces = self.workspaces.lock().unwrap();
        Ok(workspaces
            .get(repo_id)
            .map(|m| m.values().cloned().collect())
            .unwrap_or_default())
    }

    async fn list_workspaces_page(
        &self,
        repo_id: &str,
        after_workspace_name: Option<&str>,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> StoreResult<(Vec<WorkspaceState>, bool)> {
        if limit == 0 {
            return Ok((Vec::new(), false));
        }
        let workspaces = self.workspaces.lock().unwrap();
        let Some(repo_map) = workspaces.get(repo_id) else {
            return Ok((Vec::new(), false));
        };
        let mut page = Vec::new();
        let mut response_bytes = 0usize;
        let mut has_more = false;
        let iter: Box<dyn Iterator<Item = &WorkspaceState> + '_> = match after_workspace_name {
            Some(after_ws) => Box::new(
                repo_map
                    .range::<str, _>((Bound::Excluded(after_ws), Bound::Unbounded))
                    .map(|(_, ws)| ws),
            ),
            None => Box::new(repo_map.values()),
        };
        for ws in iter {
            let entry_bytes = crate::store::workspace_list_entry_bytes(ws);
            if page.len() >= limit
                || max_bytes.is_some_and(|cap| {
                    !page.is_empty() && response_bytes.saturating_add(entry_bytes) > cap
                })
            {
                has_more = true;
                break;
            }
            response_bytes = response_bytes.saturating_add(entry_bytes);
            page.push(ws.clone());
        }
        Ok((page, has_more))
    }

    async fn list_workspaces_page_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        after_workspace_name: Option<&str>,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> StoreResult<(Vec<WorkspaceState>, bool)> {
        let repos = self.repos.lock().unwrap();
        verify_optional_repo_project(
            repo_id,
            repos.get(repo_id).map(|m| m.project_id.as_str()),
            Some(expected_project_id),
            "listing workspaces",
        )?;
        if limit == 0 {
            return Ok((Vec::new(), false));
        }
        let workspaces = self.workspaces.lock().unwrap();
        let Some(repo_map) = workspaces.get(repo_id) else {
            return Ok((Vec::new(), false));
        };
        let mut page = Vec::new();
        let mut response_bytes = 0usize;
        let mut has_more = false;
        let iter: Box<dyn Iterator<Item = &WorkspaceState> + '_> = match after_workspace_name {
            Some(after_ws) => Box::new(
                repo_map
                    .range::<str, _>((Bound::Excluded(after_ws), Bound::Unbounded))
                    .map(|(_, ws)| ws),
            ),
            None => Box::new(repo_map.values()),
        };
        for ws in iter {
            let entry_bytes = crate::store::workspace_list_entry_bytes(ws);
            if page.len() >= limit
                || max_bytes.is_some_and(|cap| {
                    !page.is_empty() && response_bytes.saturating_add(entry_bytes) > cap
                })
            {
                has_more = true;
                break;
            }
            response_bytes = response_bytes.saturating_add(entry_bytes);
            page.push(ws.clone());
        }
        Ok((page, has_more))
    }

    async fn delete_workspace(&self, repo_id: &str, workspace_name: &str) -> StoreResult<bool> {
        let mut workspaces = self.workspaces.lock().unwrap();
        Ok(workspaces
            .get_mut(repo_id)
            .and_then(|m| m.remove(workspace_name))
            .is_some())
    }

    async fn delete_workspace_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        workspace_name: &str,
        receipt: Option<&RequestReceipt>,
    ) -> StoreResult<Receipted<bool>> {
        let repos = self.repos.lock().unwrap();
        verify_optional_repo_project(
            repo_id,
            repos.get(repo_id).map(|m| m.project_id.as_str()),
            Some(expected_project_id),
            "deleting workspaces",
        )?;
        // Lock order `repos -> workspaces -> receipts`.
        let mut workspaces = self.workspaces.lock().unwrap();
        let mut receipts = self.receipts.lock().unwrap();
        if let Some(receipt) = receipt
            && let Some(response) = super::find_receipt(&receipts, repo_id, receipt)?
        {
            return crate::store::receipts::decode_deleted(&response).map(Receipted::replay);
        }
        let existed = workspaces
            .get_mut(repo_id)
            .and_then(|m| m.remove(workspace_name))
            .is_some();
        if let Some(receipt) = receipt {
            super::store_receipt(
                &mut receipts,
                repo_id,
                receipt,
                crate::store::receipts::encode_deleted(existed),
            );
        }
        Ok(Receipted::fresh(existed))
    }

    async fn get_project_default_bookmark(&self, project_id: &str) -> StoreResult<Option<String>> {
        let projects = self.projects.lock().unwrap();
        let meta = projects
            .get(project_id)
            .ok_or_else(|| StoreError::ObjectNotFound {
                message: format!("project '{project_id}' not found"),
            })?;
        Ok(meta.default_bookmark.clone())
    }

    async fn get_project_default_bookmark_record(
        &self,
        project_id: &str,
    ) -> StoreResult<(String, Option<GlobalBookmarkRecord>)> {
        let projects = self.projects.lock().unwrap();
        let meta = projects
            .get(project_id)
            .ok_or_else(|| StoreError::ObjectNotFound {
                message: format!("project '{project_id}' not found"),
            })?;
        let effective = effective_default_bookmark(meta.default_bookmark.as_deref()).to_string();
        let bookmarks = self.global_bookmarks.lock().unwrap();
        let record = bookmarks
            .get(project_id)
            .and_then(|m| m.get(&effective))
            .cloned();
        Ok((effective, record))
    }

    async fn set_project_default_bookmark(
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
        let mut projects = self.projects.lock().unwrap();
        let meta = projects
            .get_mut(project_id)
            .ok_or_else(|| StoreError::ObjectNotFound {
                message: format!("project '{project_id}' not found"),
            })?;
        let previous = effective_default_bookmark(meta.default_bookmark.as_deref()).to_string();
        if let Some(exp) = expected
            && previous != exp
        {
            return Err(StoreError::CasConflict(format!(
                "project '{project_id}' default bookmark is '{previous}', expected '{exp}'"
            )));
        }

        let mut bookmarks = self.global_bookmarks.lock().unwrap();
        let mut history = self.global_bookmark_history.lock().unwrap();
        let record = if let Some(existing) = bookmarks
            .get_mut(project_id)
            .and_then(|m| m.get_mut(default_bookmark))
        {
            if apply_mainline_policy {
                let hardened = existing.policy.with_mainline_defaults();
                if hardened != existing.policy {
                    let hist_key = (project_id.to_string(), default_bookmark.to_string());
                    let max_hist = history
                        .get(&hist_key)
                        .and_then(|m| m.keys().next_back().copied());
                    let next_ver = next_bookmark_version(Some(existing.version), max_hist)?;
                    existing.policy = hardened;
                    existing.version = next_ver;
                    existing.updated_by = updated_by.to_string();
                    existing.updated_at_ms = updated_at_ms;
                    history.entry(hist_key).or_default().insert(
                        next_ver,
                        GlobalBookmarkHistoryRecord {
                            entry_id: new_history_entry_id(),
                            version: next_ver,
                            event_kind: GlobalBookmarkEventKind::PolicyUpdate,
                            old_commit_id: Some(existing.commit_id.clone()),
                            new_commit_id: Some(existing.commit_id.clone()),
                            updated_by: updated_by.to_string(),
                            updated_at_ms,
                            reason: "applied mainline policy on default bookmark change"
                                .to_string(),
                        },
                    );
                }
            }
            Some(existing.clone())
        } else {
            None
        };
        meta.default_bookmark = Some(default_bookmark.to_string());
        Ok((previous, record))
    }

    async fn get_global_bookmark(
        &self,
        project_id: &str,
        name: &str,
    ) -> StoreResult<Option<GlobalBookmarkRecord>> {
        let bookmarks = self.global_bookmarks.lock().unwrap();
        Ok(bookmarks.get(project_id).and_then(|m| m.get(name)).cloned())
    }

    async fn list_global_bookmarks(
        &self,
        project_id: &str,
        prefix: Option<&str>,
        after_name: Option<&str>,
        limit: usize,
    ) -> StoreResult<Vec<GlobalBookmarkRecord>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let bookmarks = self.global_bookmarks.lock().unwrap();
        let Some(proj_map) = bookmarks.get(project_id) else {
            return Ok(Vec::new());
        };
        let prefix = prefix.filter(|p| !p.is_empty());
        let after = after_name.filter(|a| !a.is_empty());
        let out = proj_map
            .iter()
            .filter(|(name, _)| prefix.is_none_or(|p| name.starts_with(p)))
            .filter(|(name, _)| after.is_none_or(|a| name.as_str() > a))
            .take(limit)
            .map(|(_, rec)| rec.clone())
            .collect();
        Ok(out)
    }

    async fn set_global_bookmark_cas(
        &self,
        input: &SetGlobalBookmarkInput,
    ) -> StoreResult<SetGlobalBookmarkOutcome> {
        validate_bookmark_name(&input.name, "global bookmark name")?;
        validate_bookmark_commit_id(&input.commit_id)?;
        validate_global_bookmark_cas(&input.cas)?;
        let projects = self.projects.lock().unwrap();
        let proj_meta =
            projects
                .get(&input.project_id)
                .ok_or_else(|| StoreError::ObjectNotFound {
                    message: format!("project '{}' not found", input.project_id),
                })?;
        let is_default =
            input.name == effective_default_bookmark(proj_meta.default_bookmark.as_deref());
        let commits = self.commits.lock().unwrap();
        let commit_exists = commits
            .get(&input.project_id)
            .is_some_and(|m| m.contains_key(&input.commit_id));
        if !commit_exists {
            return Err(StoreError::MissingDependency {
                parent_kind: "global_bookmark",
                missing_kind: "commit",
                id_hex: hex::encode(&input.commit_id),
            });
        }
        let mut bookmarks = self.global_bookmarks.lock().unwrap();
        let mut history = self.global_bookmark_history.lock().unwrap();
        let existing = bookmarks
            .get(&input.project_id)
            .and_then(|m| m.get(&input.name));
        check_global_bookmark_cas(existing, &input.cas, &input.project_id, &input.name)?;
        check_expected_is_default(
            is_default,
            input.expected_is_default,
            &input.project_id,
            &input.name,
        )?;

        if let Some(cur) = existing
            && is_global_bookmark_set_noop(cur, input)
        {
            return Ok(SetGlobalBookmarkOutcome {
                bookmark: cur.clone(),
                changed: false,
                is_default,
            });
        }

        let hist_map = history
            .entry((input.project_id.clone(), input.name.clone()))
            .or_default();
        let max_hist = hist_map.keys().next_back().copied();
        let next_ver = next_bookmark_version(existing.map(|e| e.version), max_hist)?;
        let (event_kind, old_commit_id, policy, description) = match existing {
            Some(cur) => (
                GlobalBookmarkEventKind::Update,
                Some(cur.commit_id.clone()),
                cur.policy,
                input
                    .description
                    .clone()
                    .unwrap_or_else(|| cur.description.clone()),
            ),
            None => (
                GlobalBookmarkEventKind::Create,
                None,
                resolve_create_policy(input.create_policy, is_default),
                input.description.clone().unwrap_or_default(),
            ),
        };
        let record = GlobalBookmarkRecord {
            project_id: input.project_id.clone(),
            name: input.name.clone(),
            commit_id: input.commit_id.clone(),
            version: next_ver,
            policy,
            description,
            updated_by: input.updated_by.clone(),
            updated_at_ms: input.updated_at_ms,
        };
        bookmarks
            .entry(input.project_id.clone())
            .or_default()
            .insert(input.name.clone(), record.clone());
        hist_map.insert(
            next_ver,
            GlobalBookmarkHistoryRecord {
                entry_id: new_history_entry_id(),
                version: next_ver,
                event_kind,
                old_commit_id,
                new_commit_id: Some(input.commit_id.clone()),
                updated_by: input.updated_by.clone(),
                updated_at_ms: input.updated_at_ms,
                reason: input.reason.clone(),
            },
        );
        Ok(SetGlobalBookmarkOutcome {
            bookmark: record,
            changed: true,
            is_default,
        })
    }

    async fn update_global_bookmark_policy_cas(
        &self,
        input: &UpdateGlobalBookmarkPolicyInput,
    ) -> StoreResult<GlobalBookmarkRecord> {
        validate_bookmark_name(&input.name, "global bookmark name")?;
        let projects = self.projects.lock().unwrap();
        if !projects.contains_key(&input.project_id) {
            return Err(StoreError::ObjectNotFound {
                message: format!("project '{}' not found", input.project_id),
            });
        }
        let mut bookmarks = self.global_bookmarks.lock().unwrap();
        let mut history = self.global_bookmark_history.lock().unwrap();
        let existing = bookmarks
            .get_mut(&input.project_id)
            .and_then(|m| m.get_mut(&input.name))
            .ok_or_else(|| StoreError::ObjectNotFound {
                message: format!(
                    "global bookmark '{}' not found in project '{}'",
                    input.name, input.project_id
                ),
            })?;
        if let Some(exp_ver) = input.expected_version
            && existing.version != exp_ver
        {
            return Err(StoreError::CasConflict(format!(
                "global bookmark '{}' in project '{}' is at version {}, expected {exp_ver}",
                input.name, input.project_id, existing.version
            )));
        }
        let hist_map = history
            .entry((input.project_id.clone(), input.name.clone()))
            .or_default();
        let max_hist = hist_map.keys().next_back().copied();
        let next_ver = next_bookmark_version(Some(existing.version), max_hist)?;
        existing.policy = input.policy;
        if let Some(desc) = &input.description {
            existing.description = desc.clone();
        }
        existing.version = next_ver;
        existing.updated_by = input.updated_by.clone();
        existing.updated_at_ms = input.updated_at_ms;
        hist_map.insert(
            next_ver,
            GlobalBookmarkHistoryRecord {
                entry_id: new_history_entry_id(),
                version: next_ver,
                event_kind: GlobalBookmarkEventKind::PolicyUpdate,
                old_commit_id: Some(existing.commit_id.clone()),
                new_commit_id: Some(existing.commit_id.clone()),
                updated_by: input.updated_by.clone(),
                updated_at_ms: input.updated_at_ms,
                reason: input.reason.clone(),
            },
        );
        Ok(existing.clone())
    }

    async fn delete_global_bookmark_cas(
        &self,
        input: &DeleteGlobalBookmarkInput,
    ) -> StoreResult<Option<u64>> {
        validate_bookmark_name(&input.name, "global bookmark name")?;
        validate_global_bookmark_cas(&input.cas)?;
        let projects = self.projects.lock().unwrap();
        let proj_meta =
            projects
                .get(&input.project_id)
                .ok_or_else(|| StoreError::ObjectNotFound {
                    message: format!("project '{}' not found", input.project_id),
                })?;
        let default_bm = effective_default_bookmark(proj_meta.default_bookmark.as_deref());
        if input.name == default_bm {
            return Err(StoreError::FailedPrecondition(format!(
                "cannot delete project default bookmark '{}' in project '{}'",
                input.name, input.project_id
            )));
        }
        let mut bookmarks = self.global_bookmarks.lock().unwrap();
        let mut history = self.global_bookmark_history.lock().unwrap();
        let existing = bookmarks
            .get(&input.project_id)
            .and_then(|m| m.get(&input.name));
        check_global_bookmark_cas(existing, &input.cas, &input.project_id, &input.name)?;
        let Some(cur) = existing else {
            return Ok(None);
        };
        if cur.policy.disallow_delete {
            return Err(StoreError::FailedPrecondition(format!(
                "global bookmark '{}' in project '{}' has disallow_delete policy enabled",
                input.name, input.project_id
            )));
        }
        let old_commit_id = cur.commit_id.clone();
        let old_ver = cur.version;
        let hist_map = history
            .entry((input.project_id.clone(), input.name.clone()))
            .or_default();
        let max_hist = hist_map.keys().next_back().copied();
        let tombstone_ver = next_bookmark_version(Some(old_ver), max_hist)?;
        if let Some(proj_map) = bookmarks.get_mut(&input.project_id) {
            proj_map.remove(&input.name);
        }
        hist_map.insert(
            tombstone_ver,
            GlobalBookmarkHistoryRecord {
                entry_id: new_history_entry_id(),
                version: tombstone_ver,
                event_kind: GlobalBookmarkEventKind::Delete,
                old_commit_id: Some(old_commit_id),
                new_commit_id: None,
                updated_by: input.updated_by.clone(),
                updated_at_ms: input.updated_at_ms,
                reason: input.reason.clone(),
            },
        );
        Ok(Some(tombstone_ver))
    }

    async fn list_global_bookmark_history(
        &self,
        project_id: &str,
        name: &str,
        before_version: Option<u64>,
        limit: usize,
    ) -> StoreResult<Vec<GlobalBookmarkHistoryRecord>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let _ = before_version.map(encode_sql_u64_version).transpose()?;
        let history = self.global_bookmark_history.lock().unwrap();
        let Some(entries) = history.get(&(project_id.to_string(), name.to_string())) else {
            return Ok(Vec::new());
        };
        let out = entries
            .iter()
            .rev()
            .filter(|(ver, _)| before_version.is_none_or(|bv| **ver < bv))
            .take(limit)
            .map(|(_, rec)| rec.clone())
            .collect();
        Ok(out)
    }
}
