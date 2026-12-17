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

//! Storage latency for `jj_server_storage_duration_seconds{backend,op}`.
//!
//! [`TimedMetadataStore`] and [`TimedBlobStore`] wrap the stores `CompositeStore` uses and
//! record how long each trait call takes, labelled by the backend name and the trait method.
//! Both labels come from fixed lists in the code, so they cannot grow with traffic.
//!
//! Every trait method is forwarded to the wrapped store, including the ones with a default
//! implementation, so a backend's own implementation always runs; a test keeps the wrappers
//! in step with the traits. The wrappers add no state between calls and do not change
//! ordering, transactions, or errors.
//!
//! A call is recorded when its future completes or is dropped, so calls cut short by a deadline
//! or a client that went away count with the time they ran, and failed calls count too. Calls a store makes on itself (a default method
//! calling another one) are not recorded again. For `get_blob_range_stream`, the duration ends
//! when the stream is ready, before its frames are sent.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use bytes::Bytes;
use jj_server_common::backend::*;
use jj_server_common::op_store::*;
use jj_server_common::workspace::WorkspaceState;
use tokio::sync::mpsc;

use super::{
    BlobRecord, BlobStore, CommitId, DeleteGlobalBookmarkInput, GlobalBookmarkHistoryRecord,
    GlobalBookmarkRecord, MetadataStore, OpId, Receipted, RequestReceipt, SetGlobalBookmarkInput,
    SetGlobalBookmarkOutcome, StoreResult, TreeEntry, UpdateGlobalBookmarkPolicyInput,
};
use crate::metrics::ServerMetrics;

/// Records the duration of one store call when dropped. It borrows the wrapper's metrics, so a
/// call adds no reference-count traffic.
struct StorageTimer<'a> {
    metrics: &'a ServerMetrics,
    backend: &'static str,
    op: &'static str,
    started: Instant,
}

impl<'a> StorageTimer<'a> {
    fn start(metrics: &'a ServerMetrics, backend: &'static str, op: &'static str) -> Self {
        Self {
            metrics,
            backend,
            op,
            started: Instant::now(),
        }
    }
}

impl Drop for StorageTimer<'_> {
    fn drop(&mut self) {
        self.metrics
            .record_storage_duration(self.backend, self.op, self.started.elapsed());
    }
}

/// A [`MetadataStore`] that records the duration of each call to the store it wraps, labelled
/// with that store's [`MetadataStore::backend_name`].
pub struct TimedMetadataStore {
    inner: Arc<dyn MetadataStore>,
    backend: &'static str,
    metrics: ServerMetrics,
}

impl TimedMetadataStore {
    pub fn new(inner: Arc<dyn MetadataStore>, metrics: ServerMetrics) -> Self {
        let backend = inner.backend_name();
        Self {
            inner,
            backend,
            metrics,
        }
    }

    fn time(&self, op: &'static str) -> StorageTimer<'_> {
        StorageTimer::start(&self.metrics, self.backend, op)
    }
}

/// A [`BlobStore`] that records the duration of each call to the store it wraps. `backend`
/// names the kind of store (`gcs`, `s3`, `local`, `memory`, or `replicated`): unlike
/// [`MetadataStore::backend_name`], [`BlobStore::location_id`] names a bucket or directory.
pub struct TimedBlobStore {
    inner: Arc<dyn BlobStore>,
    backend: &'static str,
    metrics: ServerMetrics,
}

impl TimedBlobStore {
    pub fn new(inner: Arc<dyn BlobStore>, backend: &'static str, metrics: ServerMetrics) -> Self {
        Self {
            inner,
            backend,
            metrics,
        }
    }

    fn time(&self, op: &'static str) -> StorageTimer<'_> {
        StorageTimer::start(&self.metrics, self.backend, op)
    }
}

#[async_trait]
impl MetadataStore for TimedMetadataStore {
    fn backend_name(&self) -> &'static str {
        self.inner.backend_name()
    }

    async fn ping(&self) -> StoreResult<()> {
        let _timer = self.time("ping");
        self.inner.ping().await
    }

    async fn register_project(&self, project_id: &str, name: Option<&str>) -> StoreResult<()> {
        let _timer = self.time("register_project");
        self.inner.register_project(project_id, name).await
    }

    async fn is_project_registered(&self, project_id: &str) -> StoreResult<bool> {
        let _timer = self.time("is_project_registered");
        self.inner.is_project_registered(project_id).await
    }

    async fn get_repo_project_id(&self, repo_id: &str) -> StoreResult<Option<String>> {
        let _timer = self.time("get_repo_project_id");
        self.inner.get_repo_project_id(repo_id).await
    }

    async fn get_repo_project_and_op_heads(
        &self,
        repo_id: &str,
    ) -> StoreResult<(String, Vec<OpId>)> {
        let _timer = self.time("get_repo_project_and_op_heads");
        self.inner.get_repo_project_and_op_heads(repo_id).await
    }

    async fn register_repo_in_project(
        &self,
        repo_id: &str,
        project_id: &str,
        name: Option<&str>,
    ) -> StoreResult<String> {
        let _timer = self.time("register_repo_in_project");
        self.inner
            .register_repo_in_project(repo_id, project_id, name)
            .await
    }

    async fn delete_repository(
        &self,
        repo_id: &str,
        expected_project_id: Option<&str>,
    ) -> StoreResult<bool> {
        let _timer = self.time("delete_repository");
        self.inner
            .delete_repository(repo_id, expected_project_id)
            .await
    }

    async fn is_repo_registered(&self, repo_id: &str) -> StoreResult<bool> {
        let _timer = self.time("is_repo_registered");
        self.inner.is_repo_registered(repo_id).await
    }

    async fn register_repo(&self, repo_id: &str, name: Option<&str>) -> StoreResult<()> {
        let _timer = self.time("register_repo");
        self.inner.register_repo(repo_id, name).await
    }

    async fn get_commit(&self, project_id: &str, commit_id: &[u8]) -> StoreResult<Option<Commit>> {
        let _timer = self.time("get_commit");
        self.inner.get_commit(project_id, commit_id).await
    }

    async fn has_commit(&self, project_id: &str, commit_id: &[u8]) -> StoreResult<bool> {
        let _timer = self.time("has_commit");
        self.inner.has_commit(project_id, commit_id).await
    }

    async fn get_commit_generation(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> StoreResult<Option<u64>> {
        let _timer = self.time("get_commit_generation");
        self.inner
            .get_commit_generation(project_id, commit_id)
            .await
    }

    async fn get_commit_with_generation(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> StoreResult<Option<(Commit, u64)>> {
        let _timer = self.time("get_commit_with_generation");
        self.inner
            .get_commit_with_generation(project_id, commit_id)
            .await
    }

    async fn get_commit_generations(
        &self,
        project_id: &str,
        commit_ids: &[Vec<u8>],
    ) -> StoreResult<HashMap<Vec<u8>, u64>> {
        let _timer = self.time("get_commit_generations");
        self.inner
            .get_commit_generations(project_id, commit_ids)
            .await
    }

    async fn get_commits_with_generations_batch(
        &self,
        project_id: &str,
        commit_ids: &[Vec<u8>],
    ) -> StoreResult<HashMap<Vec<u8>, (Commit, u64)>> {
        let _timer = self.time("get_commits_with_generations_batch");
        self.inner
            .get_commits_with_generations_batch(project_id, commit_ids)
            .await
    }

    async fn put_commit(
        &self,
        project_id: &str,
        commit_id: &[u8],
        commit: &Commit,
        generation: u64,
    ) -> StoreResult<()> {
        let _timer = self.time("put_commit");
        self.inner
            .put_commit(project_id, commit_id, commit, generation)
            .await
    }

    async fn put_commits_batch(
        &self,
        project_id: &str,
        commits: &[(&[u8], &Commit, u64)],
    ) -> StoreResult<()> {
        let _timer = self.time("put_commits_batch");
        self.inner.put_commits_batch(project_id, commits).await
    }

    async fn list_commit_ids(
        &self,
        project_id: &str,
        after_commit_id: Option<&[u8]>,
        limit: usize,
    ) -> StoreResult<Vec<CommitId>> {
        let _timer = self.time("list_commit_ids");
        self.inner
            .list_commit_ids(project_id, after_commit_id, limit)
            .await
    }

    async fn current_commit_watermark(&self, project_id: &str) -> StoreResult<Vec<u8>> {
        let _timer = self.time("current_commit_watermark");
        self.inner.current_commit_watermark(project_id).await
    }

    async fn list_commit_ids_since(
        &self,
        project_id: &str,
        since_token: &[u8],
        limit: usize,
    ) -> StoreResult<(Vec<CommitId>, Vec<u8>, bool)> {
        let _timer = self.time("list_commit_ids_since");
        self.inner
            .list_commit_ids_since(project_id, since_token, limit)
            .await
    }

    async fn resolve_commit_id_prefix(
        &self,
        project_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> StoreResult<Vec<CommitId>> {
        let _timer = self.time("resolve_commit_id_prefix");
        self.inner
            .resolve_commit_id_prefix(project_id, min_id, max_id)
            .await
    }

    async fn get_tree(
        &self,
        project_id: &str,
        tree_id: &[u8],
    ) -> StoreResult<Option<Vec<TreeEntry>>> {
        let _timer = self.time("get_tree");
        self.inner.get_tree(project_id, tree_id).await
    }

    async fn get_tree_page(
        &self,
        project_id: &str,
        tree_id: &[u8],
        after_name: Option<&str>,
        limit: usize,
    ) -> StoreResult<Option<Vec<TreeEntry>>> {
        let _timer = self.time("get_tree_page");
        self.inner
            .get_tree_page(project_id, tree_id, after_name, limit)
            .await
    }

    async fn put_tree(
        &self,
        project_id: &str,
        tree_id: &[u8],
        entries: &[TreeEntry],
    ) -> StoreResult<()> {
        let _timer = self.time("put_tree");
        self.inner.put_tree(project_id, tree_id, entries).await
    }

    async fn put_trees_batch(
        &self,
        project_id: &str,
        trees: &[(&[u8], &[TreeEntry])],
    ) -> StoreResult<()> {
        let _timer = self.time("put_trees_batch");
        self.inner.put_trees_batch(project_id, trees).await
    }

    async fn find_existing_trees(
        &self,
        project_id: &str,
        tree_ids: &[Vec<u8>],
    ) -> StoreResult<HashSet<Vec<u8>>> {
        let _timer = self.time("find_existing_trees");
        self.inner.find_existing_trees(project_id, tree_ids).await
    }

    async fn get_symlink(
        &self,
        project_id: &str,
        symlink_id: &[u8],
    ) -> StoreResult<Option<String>> {
        let _timer = self.time("get_symlink");
        self.inner.get_symlink(project_id, symlink_id).await
    }

    async fn put_symlink(
        &self,
        project_id: &str,
        symlink_id: &[u8],
        target: &str,
    ) -> StoreResult<()> {
        let _timer = self.time("put_symlink");
        self.inner.put_symlink(project_id, symlink_id, target).await
    }

    async fn put_symlinks_batch(
        &self,
        project_id: &str,
        symlinks: &[(&[u8], &str)],
    ) -> StoreResult<()> {
        let _timer = self.time("put_symlinks_batch");
        self.inner.put_symlinks_batch(project_id, symlinks).await
    }

    async fn find_existing_symlinks(
        &self,
        project_id: &str,
        symlink_ids: &[Vec<u8>],
    ) -> StoreResult<HashSet<Vec<u8>>> {
        let _timer = self.time("find_existing_symlinks");
        self.inner
            .find_existing_symlinks(project_id, symlink_ids)
            .await
    }

    async fn get_blob_record(
        &self,
        project_id: &str,
        blob_id: &[u8],
    ) -> StoreResult<Option<BlobRecord>> {
        let _timer = self.time("get_blob_record");
        self.inner.get_blob_record(project_id, blob_id).await
    }

    async fn get_blob_sizes_batch(
        &self,
        project_id: &str,
        blob_ids: &[Vec<u8>],
    ) -> StoreResult<HashMap<Vec<u8>, u64>> {
        let _timer = self.time("get_blob_sizes_batch");
        self.inner.get_blob_sizes_batch(project_id, blob_ids).await
    }

    async fn get_global_blob_record(&self, blob_id: &[u8]) -> StoreResult<Option<BlobRecord>> {
        let _timer = self.time("get_global_blob_record");
        self.inner.get_global_blob_record(blob_id).await
    }

    async fn put_blob_record(&self, project_id: &str, record: &BlobRecord) -> StoreResult<()> {
        let _timer = self.time("put_blob_record");
        self.inner.put_blob_record(project_id, record).await
    }

    async fn put_blob_records_batch(
        &self,
        project_id: &str,
        records: &[BlobRecord],
    ) -> StoreResult<()> {
        let _timer = self.time("put_blob_records_batch");
        self.inner.put_blob_records_batch(project_id, records).await
    }

    async fn add_blob_replica_location(&self, blob_id: &[u8], location: &str) -> StoreResult<()> {
        let _timer = self.time("add_blob_replica_location");
        self.inner
            .add_blob_replica_location(blob_id, location)
            .await
    }

    async fn get_operation(&self, repo_id: &str, op_id: &[u8]) -> StoreResult<Option<Operation>> {
        let _timer = self.time("get_operation");
        self.inner.get_operation(repo_id, op_id).await
    }

    async fn get_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        op_id: &[u8],
    ) -> StoreResult<Option<Operation>> {
        let _timer = self.time("get_operation_for_project");
        self.inner
            .get_operation_for_project(repo_id, expected_project_id, op_id)
            .await
    }

    async fn put_operation(&self, repo_id: &str, op_id: &[u8], op: &Operation) -> StoreResult<()> {
        let _timer = self.time("put_operation");
        self.inner.put_operation(repo_id, op_id, op).await
    }

    async fn put_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        op_id: &[u8],
        op: &Operation,
        require_dependencies_exist: bool,
    ) -> StoreResult<()> {
        let _timer = self.time("put_operation_for_project");
        self.inner
            .put_operation_for_project(
                repo_id,
                expected_project_id,
                op_id,
                op,
                require_dependencies_exist,
            )
            .await
    }

    async fn resolve_operation_id_prefix(
        &self,
        repo_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> StoreResult<Vec<OpId>> {
        let _timer = self.time("resolve_operation_id_prefix");
        self.inner
            .resolve_operation_id_prefix(repo_id, min_id, max_id)
            .await
    }

    async fn resolve_operation_id_prefix_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> StoreResult<Vec<OpId>> {
        let _timer = self.time("resolve_operation_id_prefix_for_project");
        self.inner
            .resolve_operation_id_prefix_for_project(repo_id, expected_project_id, min_id, max_id)
            .await
    }

    async fn get_view(&self, repo_id: &str, view_id: &[u8]) -> StoreResult<Option<View>> {
        let _timer = self.time("get_view");
        self.inner.get_view(repo_id, view_id).await
    }

    async fn get_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
    ) -> StoreResult<Option<View>> {
        let _timer = self.time("get_view_for_project");
        self.inner
            .get_view_for_project(repo_id, expected_project_id, view_id)
            .await
    }

    async fn has_view(&self, repo_id: &str, view_id: &[u8]) -> StoreResult<bool> {
        let _timer = self.time("has_view");
        self.inner.has_view(repo_id, view_id).await
    }

    async fn has_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
    ) -> StoreResult<bool> {
        let _timer = self.time("has_view_for_project");
        self.inner
            .has_view_for_project(repo_id, expected_project_id, view_id)
            .await
    }

    async fn put_view(&self, repo_id: &str, view_id: &[u8], view: &View) -> StoreResult<()> {
        let _timer = self.time("put_view");
        self.inner.put_view(repo_id, view_id, view).await
    }

    async fn put_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
        view: &View,
    ) -> StoreResult<()> {
        let _timer = self.time("put_view_for_project");
        self.inner
            .put_view_for_project(repo_id, expected_project_id, view_id, view)
            .await
    }

    async fn get_op_heads(&self, repo_id: &str) -> StoreResult<Option<Vec<OpId>>> {
        let _timer = self.time("get_op_heads");
        self.inner.get_op_heads(repo_id).await
    }

    async fn update_op_heads(
        &self,
        repo_id: &str,
        old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> StoreResult<Vec<OpId>> {
        let _timer = self.time("update_op_heads");
        self.inner.update_op_heads(repo_id, old_ids, new_id).await
    }

    async fn update_op_heads_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        old_head_ids: &[Vec<u8>],
        new_head_id: &[u8],
        require_op_exists: bool,
    ) -> StoreResult<Vec<OpId>> {
        let _timer = self.time("update_op_heads_for_project");
        self.inner
            .update_op_heads_for_project(
                repo_id,
                expected_project_id,
                old_head_ids,
                new_head_id,
                require_op_exists,
            )
            .await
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
        let _timer = self.time("publish_operation_atomic");
        self.inner
            .publish_operation_atomic(repo_id, view_id, view, op_id, op, old_ids)
            .await
    }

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
        let _timer = self.time("publish_operation_for_project");
        self.inner
            .publish_operation_for_project(
                repo_id,
                expected_project_id,
                view_id,
                view,
                op_id,
                op,
                old_op_head_ids,
                require_dependencies_exist,
            )
            .await
    }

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
        let _timer = self.time("publish_operation_with_workspace_for_project");
        self.inner
            .publish_operation_with_workspace_for_project(
                repo_id,
                expected_project_id,
                view_id,
                view,
                op_id,
                op,
                old_op_head_ids,
                require_dependencies_exist,
                workspace,
                expected_operation_id,
            )
            .await
    }

    async fn compare_and_swap_op_heads(
        &self,
        repo_id: &str,
        expected_old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> StoreResult<()> {
        let _timer = self.time("compare_and_swap_op_heads");
        self.inner
            .compare_and_swap_op_heads(repo_id, expected_old_ids, new_id)
            .await
    }

    async fn update_op_heads_cas_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        expected_exact_heads: &[Vec<u8>],
        new_head_id: &[u8],
        require_op_exists: bool,
    ) -> StoreResult<()> {
        let _timer = self.time("update_op_heads_cas_for_project");
        self.inner
            .update_op_heads_cas_for_project(
                repo_id,
                expected_project_id,
                expected_exact_heads,
                new_head_id,
                require_op_exists,
            )
            .await
    }

    async fn get_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<Option<WorkspaceState>> {
        let _timer = self.time("get_workspace");
        self.inner.get_workspace(repo_id, workspace_name).await
    }

    async fn get_repo_project_and_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<Option<(String, Option<WorkspaceState>)>> {
        let _timer = self.time("get_repo_project_and_workspace");
        self.inner
            .get_repo_project_and_workspace(repo_id, workspace_name)
            .await
    }

    async fn put_workspace(&self, workspace: &WorkspaceState) -> StoreResult<()> {
        let _timer = self.time("put_workspace");
        self.inner.put_workspace(workspace).await
    }

    async fn put_workspace_cas(
        &self,
        workspace: &WorkspaceState,
        expected_operation_id: Option<&[u8]>,
    ) -> StoreResult<()> {
        let _timer = self.time("put_workspace_cas");
        self.inner
            .put_workspace_cas(workspace, expected_operation_id)
            .await
    }

    async fn put_workspace_cas_for_project(
        &self,
        expected_project_id: &str,
        workspace: &WorkspaceState,
        expected_operation_id: Option<&[u8]>,
        require_operation_exists: bool,
    ) -> StoreResult<()> {
        let _timer = self.time("put_workspace_cas_for_project");
        self.inner
            .put_workspace_cas_for_project(
                expected_project_id,
                workspace,
                expected_operation_id,
                require_operation_exists,
            )
            .await
    }

    async fn list_workspaces(&self, repo_id: &str) -> StoreResult<Vec<WorkspaceState>> {
        let _timer = self.time("list_workspaces");
        self.inner.list_workspaces(repo_id).await
    }

    async fn list_workspaces_page(
        &self,
        repo_id: &str,
        after_workspace_name: Option<&str>,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> StoreResult<(Vec<WorkspaceState>, bool)> {
        let _timer = self.time("list_workspaces_page");
        self.inner
            .list_workspaces_page(repo_id, after_workspace_name, limit, max_bytes)
            .await
    }

    async fn list_workspaces_page_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        after_workspace_name: Option<&str>,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> StoreResult<(Vec<WorkspaceState>, bool)> {
        let _timer = self.time("list_workspaces_page_for_project");
        self.inner
            .list_workspaces_page_for_project(
                repo_id,
                expected_project_id,
                after_workspace_name,
                limit,
                max_bytes,
            )
            .await
    }

    async fn delete_workspace(&self, repo_id: &str, workspace_name: &str) -> StoreResult<bool> {
        let _timer = self.time("delete_workspace");
        self.inner.delete_workspace(repo_id, workspace_name).await
    }

    async fn delete_workspace_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        workspace_name: &str,
        receipt: Option<&RequestReceipt>,
    ) -> StoreResult<Receipted<bool>> {
        let _timer = self.time("delete_workspace_for_project");
        self.inner
            .delete_workspace_for_project(repo_id, expected_project_id, workspace_name, receipt)
            .await
    }

    async fn get_project_default_bookmark(&self, project_id: &str) -> StoreResult<Option<String>> {
        let _timer = self.time("get_project_default_bookmark");
        self.inner.get_project_default_bookmark(project_id).await
    }

    async fn get_project_default_bookmark_record(
        &self,
        project_id: &str,
    ) -> StoreResult<(String, Option<GlobalBookmarkRecord>)> {
        let _timer = self.time("get_project_default_bookmark_record");
        self.inner
            .get_project_default_bookmark_record(project_id)
            .await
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
        let _timer = self.time("set_project_default_bookmark");
        self.inner
            .set_project_default_bookmark(
                project_id,
                default_bookmark,
                expected,
                apply_mainline_policy,
                updated_by,
                updated_at_ms,
            )
            .await
    }

    async fn get_global_bookmark(
        &self,
        project_id: &str,
        name: &str,
    ) -> StoreResult<Option<GlobalBookmarkRecord>> {
        let _timer = self.time("get_global_bookmark");
        self.inner.get_global_bookmark(project_id, name).await
    }

    async fn list_global_bookmarks(
        &self,
        project_id: &str,
        prefix: Option<&str>,
        after_name: Option<&str>,
        limit: usize,
    ) -> StoreResult<Vec<GlobalBookmarkRecord>> {
        let _timer = self.time("list_global_bookmarks");
        self.inner
            .list_global_bookmarks(project_id, prefix, after_name, limit)
            .await
    }

    async fn set_global_bookmark_cas(
        &self,
        input: &SetGlobalBookmarkInput,
    ) -> StoreResult<SetGlobalBookmarkOutcome> {
        let _timer = self.time("set_global_bookmark_cas");
        self.inner.set_global_bookmark_cas(input).await
    }

    async fn update_global_bookmark_policy_cas(
        &self,
        input: &UpdateGlobalBookmarkPolicyInput,
    ) -> StoreResult<GlobalBookmarkRecord> {
        let _timer = self.time("update_global_bookmark_policy_cas");
        self.inner.update_global_bookmark_policy_cas(input).await
    }

    async fn delete_global_bookmark_cas(
        &self,
        input: &DeleteGlobalBookmarkInput,
    ) -> StoreResult<Option<u64>> {
        let _timer = self.time("delete_global_bookmark_cas");
        self.inner.delete_global_bookmark_cas(input).await
    }

    async fn list_global_bookmark_history(
        &self,
        project_id: &str,
        name: &str,
        before_version: Option<u64>,
        limit: usize,
    ) -> StoreResult<Vec<GlobalBookmarkHistoryRecord>> {
        let _timer = self.time("list_global_bookmark_history");
        self.inner
            .list_global_bookmark_history(project_id, name, before_version, limit)
            .await
    }
}

#[async_trait]
impl BlobStore for TimedBlobStore {
    fn location_id(&self) -> &str {
        self.inner.location_id()
    }

    fn max_blob_size_bytes(&self) -> Option<u64> {
        self.inner.max_blob_size_bytes()
    }

    async fn put_blob(&self, blob_id: &[u8], data: Bytes) -> StoreResult<()> {
        let _timer = self.time("put_blob");
        self.inner.put_blob(blob_id, data).await
    }

    async fn put_blob_from_file(
        &self,
        blob_id: &[u8],
        temp_path: &Path,
        size: u64,
    ) -> StoreResult<()> {
        let _timer = self.time("put_blob_from_file");
        self.inner
            .put_blob_from_file(blob_id, temp_path, size)
            .await
    }

    async fn notify_blob_published(&self, blob_id: &[u8], data: Bytes) {
        let _timer = self.time("notify_blob_published");
        self.inner.notify_blob_published(blob_id, data).await
    }

    async fn notify_blob_file_published(&self, blob_id: &[u8], size: u64) {
        let _timer = self.time("notify_blob_file_published");
        self.inner.notify_blob_file_published(blob_id, size).await
    }

    async fn get_blob(&self, blob_id: &[u8]) -> StoreResult<Option<Bytes>> {
        let _timer = self.time("get_blob");
        self.inner.get_blob(blob_id).await
    }

    async fn get_blob_range(
        &self,
        blob_id: &[u8],
        offset: u64,
        length: Option<u64>,
    ) -> StoreResult<Option<Bytes>> {
        let _timer = self.time("get_blob_range");
        self.inner.get_blob_range(blob_id, offset, length).await
    }

    async fn get_blob_range_with_record(
        &self,
        record: &BlobRecord,
        offset: u64,
        length: Option<u64>,
    ) -> StoreResult<Option<Bytes>> {
        let _timer = self.time("get_blob_range_with_record");
        self.inner
            .get_blob_range_with_record(record, offset, length)
            .await
    }

    async fn get_blob_range_stream(
        self: Arc<Self>,
        record: BlobRecord,
        offset: u64,
        length: Option<u64>,
    ) -> StoreResult<Option<mpsc::Receiver<StoreResult<Bytes>>>> {
        let _timer = self.time("get_blob_range_stream");
        Arc::clone(&self.inner)
            .get_blob_range_stream(record, offset, length)
            .await
    }

    async fn has_blob(&self, blob_id: &[u8]) -> StoreResult<bool> {
        let _timer = self.time("has_blob");
        self.inner.has_blob(blob_id).await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::time::Duration;

    use super::*;
    use crate::store::{MemoryBlobStore, MemoryMetadataStore};

    /// The names of the methods declared in `trait_name`'s or `impl_name`'s block of `source`.
    fn fn_names(source: &str, block_start: &str) -> BTreeSet<String> {
        let start = source.find(block_start).expect(block_start);
        let body = &source[start..];
        let end = body.find("\n}\n").expect("end of block");
        body[..end]
            .lines()
            .filter_map(|line| {
                let line = line.trim_start();
                let line = line.strip_prefix("async ").unwrap_or(line);
                let rest = line.strip_prefix("fn ")?;
                Some(rest.split(['(', '<']).next()?.to_string())
            })
            .collect()
    }

    /// Each wrapper overrides every method of its trait: a method left to its default
    /// implementation would run that default instead of the wrapped backend's own, and every
    /// call is timed under the name of the method it is in.
    #[test]
    fn timed_stores_forward_every_trait_method() {
        let traits = include_str!("mod.rs");
        let timed = include_str!("timed.rs");
        for (trait_block, impl_block) in [
            (
                "pub trait MetadataStore",
                "impl MetadataStore for TimedMetadataStore",
            ),
            ("pub trait BlobStore", "impl BlobStore for TimedBlobStore"),
        ] {
            let declared = fn_names(traits, trait_block);
            assert!(declared.len() > 5, "{trait_block}: {declared:?}");
            assert_eq!(declared, fn_names(timed, impl_block), "{impl_block}");
        }

        // The two traits share no method name, so their series cannot merge under one
        // backend name such as `memory`.
        let metadata = fn_names(traits, "pub trait MetadataStore");
        let blob = fn_names(traits, "pub trait BlobStore");
        assert!(
            metadata.is_disjoint(&blob),
            "{:?}",
            metadata.intersection(&blob)
        );

        // Each async method starts exactly one timer, labelled with its own name, and calls the
        // wrapped store's method of that name; sync methods only forward.
        for impl_block in [
            "impl MetadataStore for TimedMetadataStore",
            "impl BlobStore for TimedBlobStore",
        ] {
            let start = timed.find(impl_block).unwrap();
            let block = &timed[start..start + timed[start..].find("\n}\n").unwrap()];
            let mut methods: Vec<String> = Vec::new();
            for line in block.lines() {
                if line.starts_with("    fn ") || line.starts_with("    async fn ") {
                    methods.push(String::new());
                }
                if let Some(method) = methods.last_mut() {
                    method.push_str(line.trim_start());
                    method.push('\n');
                }
            }
            for method in &methods {
                let is_async = method.starts_with("async ");
                let name = method
                    .trim_start_matches("async ")
                    .trim_start_matches("fn ")
                    .split(['(', '<'])
                    .next()
                    .unwrap();
                let body = &method[method.find('{').unwrap()..];
                let timers: Vec<&str> = body
                    .split("self.time(\"")
                    .skip(1)
                    .map(|rest| rest.split('"').next().unwrap())
                    .collect();
                let expected: &[&str] = if is_async { &[name] } else { &[] };
                assert_eq!(timers, expected, "timers in {impl_block}::{name}");
                assert!(
                    body.contains(&format!(".{name}(")),
                    "{impl_block}::{name} does not call the wrapped {name}"
                );
            }
        }
    }

    fn storage_count(prom: &str, backend: &str, op: &str) -> Option<u64> {
        let series = format!(
            "jj_server_storage_duration_seconds_count{{backend=\"{backend}\",op=\"{op}\"}} "
        );
        prom.lines()
            .find_map(|line| line.strip_prefix(series.as_str())?.parse().ok())
    }

    #[tokio::test]
    async fn timed_stores_record_each_call_by_backend_and_method() {
        let metrics = ServerMetrics::new();
        let meta = TimedMetadataStore::new(Arc::new(MemoryMetadataStore::new()), metrics.clone());
        let blobs = Arc::new(TimedBlobStore::new(
            Arc::new(MemoryBlobStore::new()),
            "memory",
            metrics.clone(),
        ));
        assert_eq!(meta.backend_name(), "memory");

        meta.register_project("p", None).await.unwrap();
        assert!(meta.is_project_registered("p").await.unwrap());
        assert!(!meta.is_project_registered("q").await.unwrap());
        blobs
            .put_blob(b"blob", Bytes::from_static(b"data"))
            .await
            .unwrap();
        assert_eq!(
            blobs.get_blob(b"blob").await.unwrap(),
            Some(Bytes::from_static(b"data"))
        );

        let prom = metrics.render_prometheus();
        for (backend, op, count) in [
            ("memory", "register_project", 1),
            ("memory", "is_project_registered", 2),
            ("memory", "put_blob", 1),
            ("memory", "get_blob", 1),
        ] {
            assert_eq!(
                storage_count(&prom, backend, op),
                Some(count),
                "{op} in:\n{prom}"
            );
        }
        assert_eq!(storage_count(&prom, "memory", "has_blob"), None);
    }

    #[tokio::test]
    async fn timed_blob_store_streams_through_the_wrapped_store() {
        let metrics = ServerMetrics::new();
        let inner = Arc::new(MemoryBlobStore::new());
        let data = Bytes::from(vec![7u8; 100_000]);
        inner.put_blob(b"big", data.clone()).await.unwrap();
        let blobs = Arc::new(TimedBlobStore::new(inner, "memory", metrics.clone()));
        let record = BlobRecord {
            blob_id: b"big".to_vec(),
            content_size: data.len() as u64,
            inline_content: None,
            primary_location: None,
            replicated_locations: Vec::new(),
        };
        let mut rx = blobs
            .get_blob_range_stream(record, 10, None)
            .await
            .unwrap()
            .expect("blob exists");
        let mut streamed = Vec::new();
        while let Some(frame) = rx.recv().await {
            streamed.extend_from_slice(&frame.unwrap());
        }
        assert_eq!(streamed, data[10..]);
        let prom = metrics.render_prometheus();
        assert_eq!(
            storage_count(&prom, "memory", "get_blob_range_stream"),
            Some(1),
            "{prom}"
        );
    }

    /// A blob store that overrides `put_blob_from_file`, a method with a default implementation.
    struct OwnFileUploadBlobStore {
        file_uploads: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl BlobStore for OwnFileUploadBlobStore {
        fn location_id(&self) -> &str {
            "own-upload"
        }

        async fn put_blob(&self, _blob_id: &[u8], _data: Bytes) -> StoreResult<()> {
            panic!("the default put_blob_from_file must not run");
        }

        async fn put_blob_from_file(
            &self,
            _blob_id: &[u8],
            _temp_path: &Path,
            _size: u64,
        ) -> StoreResult<()> {
            self.file_uploads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(())
        }

        async fn get_blob(&self, _blob_id: &[u8]) -> StoreResult<Option<Bytes>> {
            Ok(None)
        }
    }

    /// The wrapper runs a backend's own implementation of a default method, not the default.
    #[tokio::test]
    async fn timed_blob_store_keeps_the_backends_own_methods() {
        let metrics = ServerMetrics::new();
        let inner = Arc::new(OwnFileUploadBlobStore {
            file_uploads: Default::default(),
        });
        let blobs = TimedBlobStore::new(inner.clone(), "own", metrics.clone());
        blobs
            .put_blob_from_file(b"blob", Path::new("/nonexistent"), 4)
            .await
            .unwrap();
        assert_eq!(
            inner
                .file_uploads
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        let prom = metrics.render_prometheus();
        assert_eq!(
            storage_count(&prom, "own", "put_blob_from_file"),
            Some(1),
            "{prom}"
        );
    }

    /// A blob store whose reads never finish, standing in for a call a client deadline cuts.
    struct StalledBlobStore;

    #[async_trait]
    impl BlobStore for StalledBlobStore {
        fn location_id(&self) -> &str {
            "stalled"
        }

        async fn put_blob(&self, _blob_id: &[u8], _data: Bytes) -> StoreResult<()> {
            Ok(())
        }

        async fn get_blob(&self, _blob_id: &[u8]) -> StoreResult<Option<Bytes>> {
            std::future::pending().await
        }
    }

    #[tokio::test]
    async fn timed_stores_record_cancelled_calls() {
        let metrics = ServerMetrics::new();
        let blobs = TimedBlobStore::new(Arc::new(StalledBlobStore), "stalled", metrics.clone());
        let cut = tokio::time::timeout(Duration::from_millis(20), blobs.get_blob(b"blob")).await;
        assert!(cut.is_err());
        let prom = metrics.render_prometheus();
        assert_eq!(
            storage_count(&prom, "stalled", "get_blob"),
            Some(1),
            "{prom}"
        );
        assert_eq!(
            prom.lines().find_map(|line| line
                .strip_prefix(r#"jj_server_storage_duration_seconds_bucket{backend="stalled",op="get_blob",le="0.005"} "#)),
            Some("0"),
            "the cancelled call ran at least 20 ms:\n{prom}"
        );
    }
}
