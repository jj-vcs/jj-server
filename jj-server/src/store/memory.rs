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

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use dashmap::DashMap;
use jjserver_proto::commit_store::backend::{Commit, TreeEntry};
use jjserver_proto::commit_store::op_store::{Operation, View};
use parking_lot::RwLock;
use prost::Message as _;
use tokio::sync::{Mutex as AsyncMutex, Notify, OwnedMutexGuard};

use crate::error_util::{StoreError, StoreResult};
use crate::hash_utils::{compute_repo_key, parse_git_tree_bytes, ROOT_OPERATION_ID_BYTES};
use crate::metrics::MetricsRegistry;
use crate::store::postgres::{fold_op_head_delta, validate_cas_op_heads_args};
use crate::traits::{
    CasMirrorService, CommitExtras, ObjectStore, OpHeadsStore, OpStore, PendingWcChange,
    ProjectFormat, ProjectRecord, RepoRecord, Stores, WcStateRecord, WorkspaceLockGuard,
    WorkspaceStore, WriteChangesOutcome,
};

#[derive(Clone)]
struct StoredBlob {
    bytes: Bytes,
    sha256: [u8; 32],
}

type ProjectObjectKey = (String, Vec<u8>);

pub struct MemoryStore {
    default_format: ProjectFormat,
    cas_mirror: Arc<dyn CasMirrorService>,
    metrics: Arc<MetricsRegistry>,
    projects: RwLock<HashMap<String, ProjectRecord>>,
    repos: RwLock<HashMap<String, RepoRecord>>,
    blobs: RwLock<HashMap<ProjectObjectKey, StoredBlob>>,
    symlinks: RwLock<HashMap<ProjectObjectKey, String>>,
    trees: RwLock<HashMap<ProjectObjectKey, Vec<u8>>>,
    commits: RwLock<HashMap<ProjectObjectKey, CommitExtras>>,
    operations: RwLock<HashMap<ProjectObjectKey, Operation>>,
    views: RwLock<HashMap<Vec<u8>, View>>,
    op_heads: RwLock<HashMap<String, Vec<Vec<u8>>>>,
    repo_workspaces: RwLock<HashMap<(String, String), Vec<u8>>>,
    wc_states: RwLock<HashMap<String, WcStateRecord>>,
    wc_changes: RwLock<HashMap<String, BTreeMap<String, PendingWcChange>>>,
    wc_locks: DashMap<String, Arc<AsyncMutex<()>>>,
    wc_notifiers: DashMap<String, Arc<Notify>>,
}

struct MemoryWorkspaceLockGuard {
    _guard: OwnedMutexGuard<()>,
}

impl WorkspaceLockGuard for MemoryWorkspaceLockGuard {}

impl MemoryStore {
    pub fn new(
        default_format: ProjectFormat,
        cas_mirror: Arc<dyn CasMirrorService>,
        metrics: Arc<MetricsRegistry>,
    ) -> Arc<Self> {
        Arc::new(Self {
            default_format,
            cas_mirror,
            metrics,
            projects: RwLock::new(HashMap::new()),
            repos: RwLock::new(HashMap::new()),
            blobs: RwLock::new(HashMap::new()),
            symlinks: RwLock::new(HashMap::new()),
            trees: RwLock::new(HashMap::new()),
            commits: RwLock::new(HashMap::new()),
            operations: RwLock::new(HashMap::new()),
            views: RwLock::new(HashMap::new()),
            op_heads: RwLock::new(HashMap::new()),
            repo_workspaces: RwLock::new(HashMap::new()),
            wc_states: RwLock::new(HashMap::new()),
            wc_changes: RwLock::new(HashMap::new()),
            wc_locks: DashMap::new(),
            wc_notifiers: DashMap::new(),
        })
    }

    pub fn into_stores(self: Arc<Self>) -> Stores {
        Stores {
            objects: self.clone(),
            ops: self.clone(),
            op_heads: self.clone(),
            workspaces: self,
        }
    }

    fn notifier_for(&self, workspace_id: &str) -> Arc<Notify> {
        self.wc_notifiers
            .entry(workspace_id.to_string())
            .or_insert_with(|| Arc::new(Notify::new()))
            .clone()
    }
}

#[async_trait]
impl ObjectStore for MemoryStore {
    async fn register_project(
        &self,
        project_id: &str,
        format: ProjectFormat,
    ) -> StoreResult<(ProjectRecord, bool)> {
        if project_id.is_empty() {
            return Err(StoreError::InvalidArgument(
                "project_id must not be empty".into(),
            ));
        }
        let mut projects = self.projects.write();
        if let Some(existing) = projects.get(project_id) {
            if existing.object_format != format {
                return Err(StoreError::AlreadyExists(format!(
                    "project {project_id:?} already registered with format {:?}, requested {:?}",
                    existing.object_format, format
                )));
            }
            return Ok((existing.clone(), false));
        }
        let rec = ProjectRecord {
            project_id: project_id.to_string(),
            object_format: format,
            created_at_unix_ms: chrono::Utc::now().timestamp_millis(),
        };
        projects.insert(project_id.to_string(), rec.clone());
        Ok((rec, true))
    }

    async fn get_project(&self, project_id: &str) -> StoreResult<Option<ProjectRecord>> {
        Ok(self.projects.read().get(project_id).cloned())
    }

    async fn ensure_project(&self, project_id: &str) -> StoreResult<ProjectRecord> {
        if let Some(existing) = self.get_project(project_id).await? {
            return Ok(existing);
        }
        match self.register_project(project_id, self.default_format).await {
            Ok((rec, _)) => Ok(rec),
            Err(StoreError::AlreadyExists(_)) => self
                .get_project(project_id)
                .await?
                .ok_or_else(|| StoreError::Internal(format!("project {project_id:?} not found"))),
            Err(e) => Err(e),
        }
    }

    async fn register_repo(&self, project_id: &str, repo_id: &str) -> StoreResult<RepoRecord> {
        self.ensure_project(project_id).await?;
        let mut repos = self.repos.write();
        if let Some(existing) = repos.get(repo_id) {
            if existing.project_id != project_id {
                return Err(StoreError::AlreadyExists(format!(
                    "repo {repo_id:?} belongs to project {:?}, not {project_id:?}",
                    existing.project_id
                )));
            }
            return Ok(existing.clone());
        }
        let rec = RepoRecord {
            repo_key: compute_repo_key(repo_id),
            repo_id: repo_id.to_string(),
            project_id: project_id.to_string(),
            created_at_unix_ms: chrono::Utc::now().timestamp_millis(),
        };
        repos.insert(repo_id.to_string(), rec.clone());
        Ok(rec)
    }

    async fn get_repo(&self, repo_id: &str) -> StoreResult<Option<RepoRecord>> {
        Ok(self.repos.read().get(repo_id).cloned())
    }

    async fn delete_repo(&self, project_id: &str, repo_id: &str) -> StoreResult<bool> {
        let existed = {
            let mut repos = self.repos.write();
            match repos.get(repo_id) {
                Some(r) if r.project_id == project_id || project_id.is_empty() => {
                    repos.remove(repo_id).is_some()
                }
                _ => false,
            }
        };
        if !existed {
            return Ok(false);
        }
        self.op_heads.write().remove(repo_id);
        self.operations.write().retain(|(r, _), _| r != repo_id);
        self.repo_workspaces
            .write()
            .retain(|(r, _), _| r != repo_id);
        let ws_ids: Vec<String> = self
            .wc_states
            .read()
            .values()
            .filter(|s| s.repo_id == repo_id)
            .map(|s| s.workspace_id.clone())
            .collect();
        for ws_id in ws_ids {
            self.wc_states.write().remove(&ws_id);
            self.wc_changes.write().remove(&ws_id);
        }
        Ok(true)
    }

    async fn put_blob(
        &self,
        project_id: &str,
        object_id: &[u8],
        content: &[u8],
        sha256: [u8; 32],
    ) -> StoreResult<()> {
        let bytes = Bytes::copy_from_slice(content);
        {
            let mut blobs = self.blobs.write();
            blobs
                .entry((project_id.to_string(), object_id.to_vec()))
                .or_insert_with(|| StoredBlob {
                    bytes: bytes.clone(),
                    sha256,
                });
        }
        self.cas_mirror.enqueue_blob(sha256, bytes);
        Ok(())
    }

    async fn get_blob(&self, project_id: &str, object_id: &[u8]) -> StoreResult<Option<Bytes>> {
        Ok(self
            .blobs
            .read()
            .get(&(project_id.to_string(), object_id.to_vec()))
            .map(|b| b.bytes.clone()))
    }

    async fn get_blob_digest(
        &self,
        project_id: &str,
        object_id: &[u8],
    ) -> StoreResult<Option<([u8; 32], i64)>> {
        Ok(self
            .blobs
            .read()
            .get(&(project_id.to_string(), object_id.to_vec()))
            .map(|b| (b.sha256, b.bytes.len() as i64)))
    }

    async fn put_symlink(
        &self,
        project_id: &str,
        object_id: &[u8],
        target: &str,
    ) -> StoreResult<()> {
        self.symlinks
            .write()
            .entry((project_id.to_string(), object_id.to_vec()))
            .or_insert_with(|| target.to_string());
        Ok(())
    }

    async fn get_symlink(&self, project_id: &str, object_id: &[u8]) -> StoreResult<Option<String>> {
        Ok(self
            .symlinks
            .read()
            .get(&(project_id.to_string(), object_id.to_vec()))
            .cloned())
    }

    async fn put_tree(
        &self,
        project_id: &str,
        object_id: &[u8],
        git_tree_bytes: &[u8],
        _entries: &[TreeEntry],
    ) -> StoreResult<()> {
        self.trees
            .write()
            .entry((project_id.to_string(), object_id.to_vec()))
            .or_insert_with(|| git_tree_bytes.to_vec());
        Ok(())
    }

    async fn get_tree(
        &self,
        project_id: &str,
        object_id: &[u8],
    ) -> StoreResult<Option<Vec<TreeEntry>>> {
        let format = self
            .get_project(project_id)
            .await?
            .map(|p| p.object_format)
            .unwrap_or(self.default_format);
        let raw = self
            .trees
            .read()
            .get(&(project_id.to_string(), object_id.to_vec()))
            .cloned();
        match raw {
            Some(bytes) => Ok(Some(parse_git_tree_bytes(format, &bytes)?)),
            None => Ok(None),
        }
    }

    async fn put_commit(
        &self,
        project_id: &str,
        object_id: &[u8],
        _git_commit_bytes: &[u8],
        extras: &CommitExtras,
    ) -> StoreResult<()> {
        let proto_data = extras.commit_proto.encode_to_vec();
        let inserted = {
            let mut commits = self.commits.write();
            let key = (project_id.to_string(), object_id.to_vec());
            if let Some(existing) = commits.get(&key) {
                if existing.change_id != extras.change_id
                    || existing.commit_proto.encode_to_vec() != proto_data
                {
                    return Err(StoreError::AlreadyExists(format!(
                        "commit extras mismatch for commit {}",
                        hex::encode(object_id)
                    )));
                }
                false
            } else {
                commits.insert(key, extras.clone());
                true
            }
        };
        if inserted {
            self.metrics.record_commit(project_id);
        }
        Ok(())
    }

    async fn get_commit(&self, project_id: &str, object_id: &[u8]) -> StoreResult<Option<Commit>> {
        Ok(self
            .commits
            .read()
            .get(&(project_id.to_string(), object_id.to_vec()))
            .map(|c| c.commit_proto.clone()))
    }

    async fn get_commit_extras(
        &self,
        project_id: &str,
        object_id: &[u8],
    ) -> StoreResult<Option<CommitExtras>> {
        Ok(self
            .commits
            .read()
            .get(&(project_id.to_string(), object_id.to_vec()))
            .cloned())
    }

    async fn count_commits(&self, project_id: Option<&str>) -> StoreResult<i64> {
        let commits = self.commits.read();
        match project_id {
            Some(pid) if !pid.is_empty() => {
                Ok(commits.keys().filter(|(p, _)| p == pid).count() as i64)
            }
            _ => Ok(commits.len() as i64),
        }
    }

    async fn ping(&self) -> StoreResult<()> {
        Ok(())
    }

    async fn list_commit_ids_in_range(
        &self,
        project_id: &str,
        low: &[u8],
        high: Option<&[u8]>,
        limit: usize,
    ) -> StoreResult<Vec<Vec<u8>>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut ids: Vec<Vec<u8>> = self
            .commits
            .read()
            .keys()
            .filter(|(p, id)| {
                p == project_id && id.as_slice() >= low && high.is_none_or(|hi| id.as_slice() < hi)
            })
            .map(|(_, id)| id.clone())
            .collect();
        ids.sort();
        ids.truncate(limit);
        Ok(ids)
    }

    async fn graph_commit_ancestors(
        &self,
        project_id: &str,
        commit_id: &[u8],
        max_depth: u32,
    ) -> StoreResult<Vec<Vec<u8>>> {
        crate::store::bfs_commit_ancestors(self, project_id, commit_id, max_depth).await
    }

    async fn graph_tree_objects(
        &self,
        project_id: &str,
        root_tree_id: &[u8],
        max_depth: u32,
    ) -> StoreResult<Vec<Vec<u8>>> {
        crate::store::bfs_tree_objects(self, project_id, root_tree_id, max_depth).await
    }

    async fn graph_commit_parents(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> StoreResult<Vec<Vec<u8>>> {
        crate::store::direct_commit_parents(self, project_id, commit_id).await
    }
}

#[async_trait]
impl OpStore for MemoryStore {
    async fn get_operation(&self, repo_id: &str, op_id: &[u8]) -> StoreResult<Option<Operation>> {
        Ok(self
            .operations
            .read()
            .get(&(repo_id.to_string(), op_id.to_vec()))
            .cloned())
    }

    async fn put_operation(&self, repo_id: &str, op_id: &[u8], op: &Operation) -> StoreResult<()> {
        self.operations
            .write()
            .entry((repo_id.to_string(), op_id.to_vec()))
            .or_insert_with(|| op.clone());
        Ok(())
    }

    async fn get_view(&self, _repo_id: &str, view_id: &[u8]) -> StoreResult<Option<View>> {
        Ok(self.views.read().get(view_id).cloned())
    }

    async fn put_view(&self, _repo_id: &str, view_id: &[u8], view: &View) -> StoreResult<()> {
        self.views
            .write()
            .entry(view_id.to_vec())
            .or_insert_with(|| view.clone());
        Ok(())
    }

    async fn list_operation_ids_in_range(
        &self,
        repo_id: &str,
        low: &[u8],
        high: Option<&[u8]>,
        limit: usize,
    ) -> StoreResult<Vec<Vec<u8>>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut ids: Vec<Vec<u8>> = self
            .operations
            .read()
            .keys()
            .filter(|(r, id)| {
                r == repo_id && id.as_slice() >= low && high.is_none_or(|hi| id.as_slice() < hi)
            })
            .map(|(_, id)| id.clone())
            .collect();
        ids.sort();
        ids.truncate(limit);
        Ok(ids)
    }
}

#[async_trait]
impl OpHeadsStore for MemoryStore {
    async fn get_op_heads(&self, repo_id: &str) -> StoreResult<Vec<Vec<u8>>> {
        let map = self.op_heads.read();
        match map.get(repo_id) {
            Some(heads) if !heads.is_empty() => {
                let mut sorted = heads.clone();
                sorted.sort();
                Ok(sorted)
            }
            _ => Ok(vec![ROOT_OPERATION_ID_BYTES.to_vec()]),
        }
    }

    async fn update_op_heads(
        &self,
        repo_id: &str,
        old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> StoreResult<Vec<Vec<u8>>> {
        if repo_id.is_empty() {
            return Err(StoreError::InvalidArgument(
                "repo_id must not be empty".into(),
            ));
        }
        let sorted_removes = fold_op_head_delta(old_ids, new_id)?;
        let mut map = self.op_heads.write();
        let heads = map.entry(repo_id.to_string()).or_default();
        heads.retain(|h| sorted_removes.binary_search(h).is_err());
        if !heads.iter().any(|h| h.as_slice() == new_id) {
            heads.push(new_id.to_vec());
        }
        heads.sort();
        Ok(heads.clone())
    }

    async fn compare_and_swap_op_heads(
        &self,
        repo_id: &str,
        expected_heads: &[Vec<u8>],
        new_head: &[u8],
    ) -> StoreResult<()> {
        let _deletes = validate_cas_op_heads_args(repo_id, expected_heads, new_head)?;
        let mut map = self.op_heads.write();
        let live: &[Vec<u8>] = map.get(repo_id).map(Vec::as_slice).unwrap_or(&[]);
        if live != expected_heads {
            return Err(StoreError::SerializationConflict(format!(
                "op heads CAS mismatch on repo {repo_id:?}: expected {} head(s), found {} live head(s)",
                expected_heads.len(),
                live.len()
            )));
        }
        map.insert(repo_id.to_string(), vec![new_head.to_vec()]);
        Ok(())
    }
}

#[async_trait]
impl WorkspaceStore for MemoryStore {
    async fn get_workspace_state(&self, workspace_id: &str) -> StoreResult<Option<WcStateRecord>> {
        Ok(self.wc_states.read().get(workspace_id).cloned())
    }

    async fn upsert_workspace_state(&self, state: &WcStateRecord) -> StoreResult<()> {
        self.wc_states
            .write()
            .insert(state.workspace_id.clone(), state.clone());
        Ok(())
    }

    async fn delete_workspace(&self, workspace_id: &str) -> StoreResult<bool> {
        let existed = self.wc_states.write().remove(workspace_id).is_some();
        self.wc_changes.write().remove(workspace_id);
        Ok(existed)
    }

    async fn count_active_workspaces(&self, project_id: Option<&str>) -> StoreResult<i64> {
        let states = self.wc_states.read();
        match project_id {
            Some(pid) if !pid.is_empty() => {
                Ok(states.values().filter(|s| s.project_id == pid).count() as i64)
            }
            _ => Ok(states.len() as i64),
        }
    }

    async fn list_projects_for_owner(&self, owner_sub: &str) -> StoreResult<Vec<String>> {
        if owner_sub.is_empty() {
            return Ok(Vec::new());
        }
        let states = self.wc_states.read();
        let projects: std::collections::BTreeSet<String> = states
            .values()
            .filter(|s| s.owner_sub == owner_sub && !s.project_id.is_empty())
            .map(|s| s.project_id.clone())
            .collect();
        Ok(projects.into_iter().collect())
    }

    async fn write_wc_changes(
        &self,
        workspace_id: &str,
        first_seq: i64,
        entries: &[PendingWcChange],
        max_pending_bytes: i64,
    ) -> StoreResult<WriteChangesOutcome> {
        let outcome = {
            let mut states = self.wc_states.write();
            let state = states.get_mut(workspace_id).ok_or_else(|| {
                StoreError::NotFound(format!("workspace {workspace_id:?} not found"))
            })?;
            let expected_first = state.applied_seq + 1;
            if first_seq != expected_first {
                return Err(StoreError::FailedPrecondition(format!(
                    "sequence gap or out-of-order WriteChanges on {workspace_id:?}: first_seq={first_seq}, expected {expected_first}"
                )));
            }
            for (idx, e) in entries.iter().enumerate() {
                let expected = first_seq + idx as i64;
                if e.seq != expected {
                    return Err(StoreError::InvalidArgument(format!(
                        "non-consecutive ChangeEntry.seq={}, expected {expected}",
                        e.seq
                    )));
                }
            }

            let mut changes_map = self.wc_changes.write();
            let ws_map = changes_map.entry(workspace_id.to_string()).or_default();

            let mut candidate = ws_map.clone();
            for e in entries {
                candidate.insert(e.path.clone(), e.clone());
            }
            let pending_bytes: i64 = candidate.values().map(|c| c.size_bytes).sum();
            if pending_bytes > max_pending_bytes {
                return Err(StoreError::ResourceExhausted(format!(
                    "workspace {workspace_id:?} pending change list ({pending_bytes} bytes) exceeds maxPendingBytes ({max_pending_bytes})"
                )));
            }

            *ws_map = candidate;
            if !entries.is_empty() {
                state.applied_seq = first_seq + entries.len() as i64 - 1;
            }
            state.updated_at_unix_ms = chrono::Utc::now().timestamp_millis();
            self.metrics.record_wc_pending_bytes(pending_bytes);
            WriteChangesOutcome {
                applied_seq: state.applied_seq,
                pending_bytes,
            }
        };
        self.notifier_for(workspace_id).notify_waiters();
        Ok(outcome)
    }

    async fn wait_for_seq(
        &self,
        workspace_id: &str,
        min_seq: i64,
        timeout: Duration,
    ) -> StoreResult<WcStateRecord> {
        let deadline = tokio::time::Instant::now() + timeout;
        let notifier = self.notifier_for(workspace_id);
        loop {
            let notified = notifier.notified();
            {
                let states = self.wc_states.read();
                let state = states.get(workspace_id).ok_or_else(|| {
                    StoreError::NotFound(format!("workspace {workspace_id:?} not found"))
                })?;
                if state.applied_seq >= min_seq {
                    return Ok(state.clone());
                }
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(StoreError::DeadlineExceeded(format!(
                    "timed out waiting for min_seq={min_seq} on workspace {workspace_id:?}"
                )));
            }
            let remaining = deadline - now;
            let _ = tokio::time::timeout(remaining.min(Duration::from_millis(25)), notified).await;
        }
    }

    async fn lock_workspace(&self, workspace_id: &str) -> StoreResult<Box<dyn WorkspaceLockGuard>> {
        let mutex = self
            .wc_locks
            .entry(workspace_id.to_string())
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone();
        let guard = mutex.lock_owned().await;
        Ok(Box::new(MemoryWorkspaceLockGuard { _guard: guard }))
    }

    async fn list_pending_changes(&self, workspace_id: &str) -> StoreResult<Vec<PendingWcChange>> {
        let changes_map = self.wc_changes.read();
        Ok(changes_map
            .get(workspace_id)
            .map(|m| m.values().cloned().collect())
            .unwrap_or_default())
    }

    async fn commit_workspace_snapshot_and_state(
        &self,
        workspace_id: &str,
        state: &WcStateRecord,
        snapshotted_max_seq: Option<i64>,
    ) -> StoreResult<()> {
        let mut states = self.wc_states.write();
        states.insert(workspace_id.to_string(), state.clone());
        if let Some(max_seq) = snapshotted_max_seq {
            if let Some(ws_map) = self.wc_changes.write().get_mut(workspace_id) {
                ws_map.retain(|_, c| c.seq > max_seq);
            }
        }
        Ok(())
    }

    async fn put_repo_workspace_data(
        &self,
        repo_id: &str,
        workspace_name: &str,
        data: &[u8],
    ) -> StoreResult<()> {
        self.repo_workspaces.write().insert(
            (repo_id.to_string(), workspace_name.to_string()),
            data.to_vec(),
        );
        Ok(())
    }

    async fn get_repo_workspace_data(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<Option<Vec<u8>>> {
        Ok(self
            .repo_workspaces
            .read()
            .get(&(repo_id.to_string(), workspace_name.to_string()))
            .cloned())
    }
}
