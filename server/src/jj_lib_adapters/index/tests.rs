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

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use jj_lib::backend::{ChangeId, CommitId, MillisSinceEpoch, Signature, Timestamp};
use jj_lib::commit::Commit as JjCommit;
use jj_lib::config::{ConfigLayer, ConfigSource, StackedConfig};
use jj_lib::index::{ChangeIdIndex as _, Index as _};
use jj_lib::index_store::IndexStore as _;
use jj_lib::merge::Merge;
use jj_lib::merged_tree::MergedTree;
use jj_lib::object_id::{HexPrefix, ObjectId as _, PrefixResolution};
use jj_lib::repo::{Repo as _, RepoLoader};
use jj_lib::revset::ResolvedExpression;
use jj_lib::settings::UserSettings;
use jj_lib::signing_factory::signer_from_settings;
use jj_server_common::backend::Commit as ProtoCommit;

use super::change_id::ServerChangeIdIndex;
use super::*;
use crate::jj_lib_adapters::{
    ServerBackend, ServerOpHeadsStore, ServerOpStore, ServerSubmoduleStore, ServerWorkspaceStore,
};
use crate::store::{
    CompositeStore, CompositeStoreConfig, MemoryBlobStore, MemoryMetadataStore, MetadataStore,
    StoreResult,
};

fn test_user_settings() -> UserSettings {
    let mut config = StackedConfig::with_defaults();
    let toml_text = r#"
[user]
name = "Test User"
email = "test@example.com"
"#;
    config.add_layer(ConfigLayer::parse(ConfigSource::User, toml_text).unwrap());
    UserSettings::from_config_and_home_dir(config, None).unwrap()
}

fn make_jj_store(composite: &Arc<CompositeStore>, repo_id: &str, project_id: &str) -> Arc<JjStore> {
    let settings = test_user_settings();
    let signer = signer_from_settings(&settings).unwrap();
    let merge_options = settings.merge_options().unwrap();
    let backend = ServerBackend::with_project(
        Arc::clone(composite),
        repo_id.to_string(),
        project_id.to_string(),
    );
    JjStore::new(Box::new(backend), signer, merge_options)
}

fn make_sig(name: &str, email: &str, ts_millis: i64) -> Signature {
    Signature {
        name: name.to_string(),
        email: email.to_string(),
        timestamp: Timestamp {
            timestamp: MillisSinceEpoch(ts_millis),
            tz_offset: 0,
        },
    }
}

fn synthetic_proto_commit(
    id_bytes: &[u8],
    change_bytes: &[u8],
    parents: Vec<Vec<u8>>,
) -> ProtoCommit {
    ProtoCommit {
        commit_id: id_bytes.to_vec(),
        change_id: change_bytes.to_vec(),
        parent_commit_ids: parents,
        root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
        description: "synthetic\n".to_string(),
        author: None,
        committer: None,
        predecessors: vec![],
        conflict_labels: vec![],
        secure_sig: None,
        raw_git_commit: vec![],
        external_ids: Default::default(),
    }
}

fn make_commit_id_u32(n: u32) -> Vec<u8> {
    let mut bytes = vec![0u8; jj_server_common::COMMIT_ID_LENGTH];
    bytes[0] = 0x10;
    bytes[16..20].copy_from_slice(&n.to_be_bytes());
    bytes
}

fn make_change_id_u32(n: u32) -> Vec<u8> {
    let mut bytes = vec![0u8; jj_server_common::CHANGE_ID_LENGTH];
    bytes[0..4].copy_from_slice(&n.wrapping_mul(0x9e37_79b9).to_be_bytes());
    bytes[12..16].copy_from_slice(&n.to_be_bytes());
    bytes
}

fn make_fake_commit(
    store: &Arc<JjStore>,
    commit_id: CommitId,
    change_id: ChangeId,
    parents: Vec<CommitId>,
    description: String,
) -> JjCommit {
    JjCommit::new(
        Arc::clone(store),
        commit_id,
        Arc::new(jj_lib::backend::Commit {
            parents,
            predecessors: vec![],
            root_tree: Merge::resolved(store.empty_tree_id().clone()),
            conflict_labels: Merge::resolved(String::new()),
            change_id,
            description,
            author: make_sig("Test", "test@example.com", 0),
            committer: make_sig("Test", "test@example.com", 0),
            secure_sig: None,
        }),
    )
}

struct CountingMetadataStore {
    inner: MemoryMetadataStore,
    commit_reads: AtomicUsize,
    max_batch_size: AtomicUsize,
}

impl CountingMetadataStore {
    fn new() -> Self {
        Self {
            inner: MemoryMetadataStore::new(),
            commit_reads: AtomicUsize::new(0),
            max_batch_size: AtomicUsize::new(0),
        }
    }

    fn reset_commit_reads(&self) {
        self.commit_reads.store(0, Ordering::SeqCst);
        self.max_batch_size.store(0, Ordering::SeqCst);
    }

    fn commit_reads(&self) -> usize {
        self.commit_reads.load(Ordering::SeqCst)
    }

    fn max_batch_size(&self) -> usize {
        self.max_batch_size.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl MetadataStore for CountingMetadataStore {
    fn backend_name(&self) -> &'static str {
        "counting_memory"
    }
    async fn register_project(&self, project_id: &str, name: Option<&str>) -> StoreResult<()> {
        self.inner.register_project(project_id, name).await
    }
    async fn is_project_registered(&self, project_id: &str) -> StoreResult<bool> {
        self.inner.is_project_registered(project_id).await
    }
    async fn get_repo_project_id(&self, repo_id: &str) -> StoreResult<Option<String>> {
        self.inner.get_repo_project_id(repo_id).await
    }
    async fn get_repo_project_and_op_heads(
        &self,
        repo_id: &str,
    ) -> StoreResult<(String, Vec<crate::store::OpId>)> {
        self.inner.get_repo_project_and_op_heads(repo_id).await
    }
    async fn register_repo_in_project(
        &self,
        repo_id: &str,
        project_id: &str,
        name: Option<&str>,
    ) -> StoreResult<String> {
        self.inner
            .register_repo_in_project(repo_id, project_id, name)
            .await
    }
    async fn delete_repository(
        &self,
        repo_id: &str,
        expected_project_id: Option<&str>,
    ) -> StoreResult<bool> {
        self.inner
            .delete_repository(repo_id, expected_project_id)
            .await
    }
    async fn get_commit(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> StoreResult<Option<ProtoCommit>> {
        self.commit_reads.fetch_add(1, Ordering::SeqCst);
        self.inner.get_commit(project_id, commit_id).await
    }
    async fn get_commit_generation(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> StoreResult<Option<u64>> {
        self.commit_reads.fetch_add(1, Ordering::SeqCst);
        self.inner
            .get_commit_generation(project_id, commit_id)
            .await
    }
    async fn get_commit_with_generation(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> StoreResult<Option<(ProtoCommit, u64)>> {
        self.commit_reads.fetch_add(1, Ordering::SeqCst);
        self.inner
            .get_commit_with_generation(project_id, commit_id)
            .await
    }
    async fn get_commits_with_generations_batch(
        &self,
        project_id: &str,
        commit_ids: &[Vec<u8>],
    ) -> StoreResult<HashMap<Vec<u8>, (ProtoCommit, u64)>> {
        self.commit_reads.fetch_add(1, Ordering::SeqCst);
        self.max_batch_size
            .fetch_max(commit_ids.len(), Ordering::SeqCst);
        self.inner
            .get_commits_with_generations_batch(project_id, commit_ids)
            .await
    }
    async fn put_commit(
        &self,
        project_id: &str,
        commit_id: &[u8],
        commit: &ProtoCommit,
        generation: u64,
    ) -> StoreResult<()> {
        self.inner
            .put_commit(project_id, commit_id, commit, generation)
            .await
    }
    async fn list_commit_ids(
        &self,
        project_id: &str,
        after_commit_id: Option<&[u8]>,
        limit: usize,
    ) -> StoreResult<Vec<crate::store::CommitId>> {
        self.inner
            .list_commit_ids(project_id, after_commit_id, limit)
            .await
    }
    async fn current_commit_watermark(&self, project_id: &str) -> StoreResult<Vec<u8>> {
        self.inner.current_commit_watermark(project_id).await
    }
    async fn list_commit_ids_since(
        &self,
        project_id: &str,
        since_token: &[u8],
        limit: usize,
    ) -> StoreResult<(Vec<crate::store::CommitId>, Vec<u8>, bool)> {
        self.inner
            .list_commit_ids_since(project_id, since_token, limit)
            .await
    }
    async fn resolve_commit_id_prefix(
        &self,
        project_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> StoreResult<Vec<crate::store::CommitId>> {
        self.inner
            .resolve_commit_id_prefix(project_id, min_id, max_id)
            .await
    }
    async fn get_tree(
        &self,
        project_id: &str,
        tree_id: &[u8],
    ) -> StoreResult<Option<Vec<jj_server_common::backend::TreeEntry>>> {
        self.inner.get_tree(project_id, tree_id).await
    }
    async fn put_tree(
        &self,
        project_id: &str,
        tree_id: &[u8],
        entries: &[jj_server_common::backend::TreeEntry],
    ) -> StoreResult<()> {
        self.inner.put_tree(project_id, tree_id, entries).await
    }
    async fn find_existing_trees(
        &self,
        project_id: &str,
        tree_ids: &[Vec<u8>],
    ) -> StoreResult<HashSet<Vec<u8>>> {
        self.inner.find_existing_trees(project_id, tree_ids).await
    }
    async fn get_symlink(
        &self,
        project_id: &str,
        symlink_id: &[u8],
    ) -> StoreResult<Option<String>> {
        self.inner.get_symlink(project_id, symlink_id).await
    }
    async fn put_symlink(
        &self,
        project_id: &str,
        symlink_id: &[u8],
        target: &str,
    ) -> StoreResult<()> {
        self.inner.put_symlink(project_id, symlink_id, target).await
    }
    async fn find_existing_symlinks(
        &self,
        project_id: &str,
        symlink_ids: &[Vec<u8>],
    ) -> StoreResult<HashSet<Vec<u8>>> {
        self.inner
            .find_existing_symlinks(project_id, symlink_ids)
            .await
    }
    async fn get_blob_record(
        &self,
        project_id: &str,
        blob_id: &[u8],
    ) -> StoreResult<Option<crate::store::BlobRecord>> {
        self.inner.get_blob_record(project_id, blob_id).await
    }
    async fn get_blob_sizes_batch(
        &self,
        project_id: &str,
        blob_ids: &[Vec<u8>],
    ) -> StoreResult<HashMap<Vec<u8>, u64>> {
        self.inner.get_blob_sizes_batch(project_id, blob_ids).await
    }
    async fn get_global_blob_record(
        &self,
        blob_id: &[u8],
    ) -> StoreResult<Option<crate::store::BlobRecord>> {
        self.inner.get_global_blob_record(blob_id).await
    }
    async fn put_blob_record(
        &self,
        project_id: &str,
        record: &crate::store::BlobRecord,
    ) -> StoreResult<()> {
        self.inner.put_blob_record(project_id, record).await
    }
    async fn add_blob_replica_location(&self, blob_id: &[u8], location: &str) -> StoreResult<()> {
        self.inner
            .add_blob_replica_location(blob_id, location)
            .await
    }
    async fn get_operation(
        &self,
        repo_id: &str,
        op_id: &[u8],
    ) -> StoreResult<Option<jj_server_common::op_store::Operation>> {
        self.inner.get_operation(repo_id, op_id).await
    }
    async fn get_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        op_id: &[u8],
    ) -> StoreResult<Option<jj_server_common::op_store::Operation>> {
        self.inner
            .get_operation_for_project(repo_id, expected_project_id, op_id)
            .await
    }
    async fn put_operation(
        &self,
        repo_id: &str,
        op_id: &[u8],
        op: &jj_server_common::op_store::Operation,
    ) -> StoreResult<()> {
        self.inner.put_operation(repo_id, op_id, op).await
    }
    async fn put_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        op_id: &[u8],
        op: &jj_server_common::op_store::Operation,
        require_dependencies_exist: bool,
    ) -> StoreResult<()> {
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
    ) -> StoreResult<Vec<crate::store::OpId>> {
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
    ) -> StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .resolve_operation_id_prefix_for_project(repo_id, expected_project_id, min_id, max_id)
            .await
    }
    async fn get_view(
        &self,
        repo_id: &str,
        view_id: &[u8],
    ) -> StoreResult<Option<jj_server_common::op_store::View>> {
        self.inner.get_view(repo_id, view_id).await
    }
    async fn get_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
    ) -> StoreResult<Option<jj_server_common::op_store::View>> {
        self.inner
            .get_view_for_project(repo_id, expected_project_id, view_id)
            .await
    }
    async fn has_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
    ) -> StoreResult<bool> {
        self.inner
            .has_view_for_project(repo_id, expected_project_id, view_id)
            .await
    }
    async fn put_view(
        &self,
        repo_id: &str,
        view_id: &[u8],
        view: &jj_server_common::op_store::View,
    ) -> StoreResult<()> {
        self.inner.put_view(repo_id, view_id, view).await
    }
    async fn put_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
        view: &jj_server_common::op_store::View,
    ) -> StoreResult<()> {
        self.inner
            .put_view_for_project(repo_id, expected_project_id, view_id, view)
            .await
    }
    async fn get_op_heads(&self, repo_id: &str) -> StoreResult<Option<Vec<crate::store::OpId>>> {
        self.inner.get_op_heads(repo_id).await
    }
    async fn update_op_heads(
        &self,
        repo_id: &str,
        old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> StoreResult<Vec<crate::store::OpId>> {
        self.inner.update_op_heads(repo_id, old_ids, new_id).await
    }
    async fn update_op_heads_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        old_head_ids: &[Vec<u8>],
        new_head_id: &[u8],
        require_op_exists: bool,
    ) -> StoreResult<Vec<crate::store::OpId>> {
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
        view: &jj_server_common::op_store::View,
        op_id: &[u8],
        op: &jj_server_common::op_store::Operation,
        old_ids: &[Vec<u8>],
    ) -> StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .publish_operation_atomic(repo_id, view_id, view, op_id, op, old_ids)
            .await
    }
    async fn publish_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
        view: &jj_server_common::op_store::View,
        op_id: &[u8],
        op: &jj_server_common::op_store::Operation,
        old_op_head_ids: &[Vec<u8>],
        require_dependencies_exist: bool,
    ) -> StoreResult<Vec<crate::store::OpId>> {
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
    async fn compare_and_swap_op_heads(
        &self,
        repo_id: &str,
        expected_old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> StoreResult<()> {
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
    ) -> StoreResult<Option<jj_server_common::workspace::WorkspaceState>> {
        self.inner.get_workspace(repo_id, workspace_name).await
    }
    async fn get_repo_project_and_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<Option<(String, Option<jj_server_common::workspace::WorkspaceState>)>> {
        self.inner
            .get_repo_project_and_workspace(repo_id, workspace_name)
            .await
    }
    async fn put_workspace_cas(
        &self,
        workspace: &jj_server_common::workspace::WorkspaceState,
        expected_operation_id: Option<&[u8]>,
    ) -> StoreResult<()> {
        self.inner
            .put_workspace_cas(workspace, expected_operation_id)
            .await
    }
    async fn put_workspace_cas_for_project(
        &self,
        expected_project_id: &str,
        workspace: &jj_server_common::workspace::WorkspaceState,
        expected_operation_id: Option<&[u8]>,
        require_operation_exists: bool,
    ) -> StoreResult<()> {
        self.inner
            .put_workspace_cas_for_project(
                expected_project_id,
                workspace,
                expected_operation_id,
                require_operation_exists,
            )
            .await
    }
    async fn list_workspaces(
        &self,
        repo_id: &str,
    ) -> StoreResult<Vec<jj_server_common::workspace::WorkspaceState>> {
        self.inner.list_workspaces(repo_id).await
    }
    async fn list_workspaces_page_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        after_workspace_name: Option<&str>,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> StoreResult<(Vec<jj_server_common::workspace::WorkspaceState>, bool)> {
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
        self.inner.delete_workspace(repo_id, workspace_name).await
    }
    async fn delete_workspace_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        workspace_name: &str,
    ) -> StoreResult<bool> {
        self.inner
            .delete_workspace_for_project(repo_id, expected_project_id, workspace_name)
            .await
    }
}

#[tokio::test]
async fn test_with_index_walk_budget_scopes_per_rpc_without_exhausting_shared_index() {
    let meta = Arc::new(MemoryMetadataStore::new());
    let store = Arc::new(CompositeStore::with_config(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            validate_dependencies: false,
            ..Default::default()
        },
    ));
    store
        .register_repo_in_project("tl-repo", Some("tl-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut parent = root_b.clone();
    let mut ids = Vec::new();
    for i in 1..=20u32 {
        let cid = make_commit_id_u32(i);
        let chid = make_change_id_u32(i);
        meta.put_commit(
            "tl-proj",
            &cid,
            &synthetic_proto_commit(&cid, &chid, vec![parent]),
            u64::from(i),
        )
        .await
        .unwrap();
        ids.push(CommitId::from_bytes(&cid));
        parent = cid;
    }
    let side_b = make_commit_id_u32(99);
    meta.put_commit(
        "tl-proj",
        &side_b,
        &synthetic_proto_commit(&side_b, &make_change_id_u32(99), vec![root_b]),
        1,
    )
    .await
    .unwrap();
    let side = CommitId::from_bytes(&side_b);
    let head = ids.last().unwrap().clone();

    // Deliberately tiny embedded budget (5 visits) to prove task-local overrides it cleanly.
    let shared_index = Arc::new(ServerIndex::with_budget_and_project(
        store,
        "tl-repo".to_string(),
        "tl-proj".to_string(),
        IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 5,
            max_total_walk_visits: 5,
        }),
    ));

    // 5 sequential RPC scopes, each walking all 20 commits (100 total > 25 per-RPC limit
    // and > 5 embedded).
    for rpc in 0..5 {
        let rpc_budget = IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 25,
            max_total_walk_visits: 25,
        });
        let idx = Arc::clone(&shared_index);
        let head = head.clone();
        let side = side.clone();
        let is_anc = with_index_walk_budget(rpc_budget.clone(), async move {
            idx.is_ancestor(&side, &head).await.unwrap()
        })
        .await;
        assert!(!is_anc, "rpc {rpc} returned wrong ancestry result");
        assert_eq!(rpc_budget.total_visits(), 20);
    }
    assert_eq!(
        shared_index.walk_budget().total_visits(),
        0,
        "task-local budget must not charge embedded fallback budget"
    );

    // A single RPC whose combined walks exceed its task-local aggregate limit fails closed.
    let tight_rpc = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 20,
        max_total_walk_visits: 10,
    });
    let mid = ids[6].clone(); // gen 7 -> 7 visits down to gen 1
    let err = with_index_walk_budget(tight_rpc, async {
        assert!(!shared_index.is_ancestor(&side, &mid).await.unwrap());
        shared_index.is_ancestor(&side, &mid).await.unwrap_err()
    })
    .await;
    match err {
        IndexError::Other(source) => {
            let exceeded = source
                .downcast_ref::<IndexWalkBudgetExceeded>()
                .expect("expected IndexWalkBudgetExceeded");
            assert_eq!(exceeded.limit, 10);
        }
        other => panic!("expected IndexError::Other, got {other:?}"),
    }
}

/// Verifies `ServerMutableIndex` (`add_commit`, `resolve_commit_id_prefix`, `change_id_index`
/// caching + invalidation, `merge_in`), `ServerIndexStore::write_index` zero-DB-read cache
/// promotion, configurable cache capacity, and `ServerChangeIdIndex` truncation behavior.
#[tokio::test]
async fn test_server_mutable_index_write_index_merge_in_and_change_id_truncation() {
    let counting_meta = Arc::new(CountingMetadataStore::new());
    let composite = Arc::new(CompositeStore::new(
        counting_meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    ));
    composite
        .register_repo_in_project("mut-repo", Some("mut-proj"), None)
        .await
        .unwrap();

    let index_store = Arc::new(ServerIndexStore::with_project_id_and_cache_capacity(
        composite.clone(),
        "mut-repo".to_string(),
        "mut-proj".to_string(),
        128,
    ));
    let settings = test_user_settings();
    let loader = RepoLoader::new(
        settings,
        make_jj_store(&composite, "mut-repo", "mut-proj"),
        Arc::new(ServerWorkspaceStore),
        Arc::new(ServerOpStore::with_project_id(
            composite.clone(),
            "mut-repo".to_string(),
            "mut-proj".to_string(),
        )),
        Arc::new(ServerOpHeadsStore::new(
            composite.clone(),
            "mut-repo".to_string(),
        )),
        index_store.clone(),
        Arc::new(ServerSubmoduleStore),
    );
    let repo0 = loader.load_at_head(None).await.unwrap();
    let base_ro = repo0
        .readonly_index()
        .downcast_ref::<ServerIndex>()
        .unwrap();
    assert_eq!(base_ro.commit_graph_cache_capacity(), 128);

    // 1. In-transaction mutation: write commits C1 -> C2 and commit via Transaction::commit()
    //    (exercising `ServerMutableIndex::add_commit` + `ServerIndexStore::write_index`).
    let mut tx1 = repo0.start_transaction();
    let root_id = tx1.repo().store().root_commit_id().clone();
    let empty_tree = MergedTree::resolved(
        tx1.repo().store().clone(),
        tx1.repo().store().empty_tree_id().clone(),
    );
    let c1 = tx1
        .repo_mut()
        .new_commit(vec![root_id.clone()], empty_tree.clone())
        .set_description("commit 1\n")
        .write()
        .await
        .unwrap();
    let c2 = tx1
        .repo_mut()
        .new_commit(vec![c1.id().clone()], empty_tree.clone())
        .set_description("commit 2\n")
        .write()
        .await
        .unwrap();
    let c1_hex = c1.id().hex();
    let c1_prefix = HexPrefix::try_from_hex(&c1_hex[..10]).unwrap();
    assert_eq!(
        tx1.repo()
            .index()
            .resolve_commit_id_prefix(&c1_prefix)
            .await
            .unwrap(),
        PrefixResolution::SingleMatch(c1.id().clone())
    );
    // Odd-length hex prefix against a store-backed commit.
    let c1_odd_prefix = HexPrefix::try_from_hex(&c1_hex[..11]).unwrap();
    assert_eq!(
        tx1.repo()
            .index()
            .resolve_commit_id_prefix(&c1_odd_prefix)
            .await
            .unwrap(),
        PrefixResolution::SingleMatch(c1.id().clone())
    );
    assert!(
        tx1.repo()
            .index()
            .is_ancestor(c1.id(), c2.id())
            .await
            .unwrap()
    );
    assert_eq!(
        tx1.repo()
            .index()
            .heads(&mut [c1.id(), c2.id()].into_iter())
            .await
            .unwrap(),
        vec![c2.id().clone()]
    );

    // Verify `change_id_index` on MutableIndex resolves C2/C1 and caches across calls
    // (checked via walk_budget visits, which increase on a build even when commit_graph_cache
    // is warm, and stay unchanged on a `change_id_cache` hit).
    let visits_before = base_ro.walk_budget().total_visits();
    let mut_heads = [c2.id().clone()];
    let cid_idx1 = tx1
        .repo()
        .mutable_index()
        .change_id_index(&mut mut_heads.iter())
        .unwrap();
    let resolved1 = cid_idx1
        .resolve_prefix(&HexPrefix::from_id(c1.change_id()))
        .await
        .unwrap();
    assert!(matches!(resolved1, PrefixResolution::SingleMatch(_)));
    let visits_after_first = base_ro.walk_budget().total_visits();
    assert!(
        visits_after_first > visits_before,
        "first change_id_index build must charge walk budget visits"
    );
    let cid_idx2 = tx1
        .repo()
        .mutable_index()
        .change_id_index(&mut mut_heads.iter())
        .unwrap();
    let resolved2 = cid_idx2
        .resolve_prefix(&HexPrefix::from_id(c1.change_id()))
        .await
        .unwrap();
    assert_eq!(resolved1, resolved2);
    assert_eq!(
        base_ro.walk_budget().total_visits(),
        visits_after_first,
        "repeated change_id_index lookups for identical (heads, overlay_version) must hit cache"
    );
    drop(cid_idx1);
    drop(cid_idx2);

    // Also verify `change_id_cache` suppresses MetadataStore reads when commit_graph_cache is 0.
    let uncached_cid_base = ServerIndex::with_project_id_and_cache_capacity(
        composite.clone(),
        "mut-repo".to_string(),
        "mut-proj".to_string(),
        0,
    );
    counting_meta.reset_commit_reads();
    let uc1 = uncached_cid_base
        .change_id_index(&mut mut_heads.iter())
        .unwrap();
    assert!(matches!(
        uc1.resolve_prefix(&HexPrefix::from_id(c1.change_id()))
            .await
            .unwrap(),
        PrefixResolution::SingleMatch(_)
    ));
    let uc_reads_after_first = counting_meta.commit_reads();
    assert!(
        uc_reads_after_first > 0,
        "uncached first change_id_index build must query MetadataStore"
    );
    let uc2 = uncached_cid_base
        .change_id_index(&mut mut_heads.iter())
        .unwrap();
    assert!(matches!(
        uc2.resolve_prefix(&HexPrefix::from_id(c1.change_id()))
            .await
            .unwrap(),
        PrefixResolution::SingleMatch(_)
    ));
    assert_eq!(
        counting_meta.commit_reads(),
        uc_reads_after_first,
        "second change_id_index lookup must hit change_id_cache with 0 extra MetadataStore reads"
    );

    let repo1 = tx1.commit("add c1 and c2").await.unwrap();

    // 2. `write_index` promoted C1 & C2 into `repo1`'s ReadonlyIndex (via bounded cache, empty
    //    overlay) -> ZERO DB reads for non-trivial `has_id`, `is_ancestor`, and `heads`!
    let ro1 = repo1
        .readonly_index()
        .downcast_ref::<ServerIndex>()
        .unwrap();
    assert_eq!(
        ro1.overlay_len(),
        0,
        "persisted commits C1/C2 must not accumulate in in-memory overlay"
    );
    counting_meta.reset_commit_reads();
    assert!(repo1.index().has_id(c1.id()).await.unwrap());
    assert!(repo1.index().has_id(c2.id()).await.unwrap());
    assert!(repo1.index().is_ancestor(c1.id(), c2.id()).await.unwrap());
    assert_eq!(
        repo1
            .index()
            .heads(&mut [c1.id(), c2.id()].into_iter())
            .await
            .unwrap(),
        vec![c2.id().clone()]
    );
    assert_eq!(
        counting_meta.commit_reads(),
        0,
        "promoted ReadonlyIndex after write_index must read newly written commits with 0 DB reads"
    );

    // Verify `ServerMutableIndex` invalidates `change_id_cache` when `add_commit` bumps
    // `overlay_version`.
    let mut mut_inv = ServerMutableIndex::from_readonly(ro1);
    let inv_heads = [c1.id().clone()];
    let inv_before = ro1.walk_budget().total_visits();
    let inv_res1 = mut_inv
        .change_id_index(&mut inv_heads.iter())
        .unwrap()
        .resolve_prefix(&HexPrefix::from_id(c1.change_id()))
        .await
        .unwrap();
    assert!(matches!(inv_res1, PrefixResolution::SingleMatch(_)));
    let inv_after_warm = ro1.walk_budget().total_visits();
    assert!(inv_after_warm > inv_before);
    // Warm cache hit does not charge visits.
    let _ = mut_inv
        .change_id_index(&mut inv_heads.iter())
        .unwrap()
        .resolve_prefix(&HexPrefix::from_id(c1.change_id()))
        .await
        .unwrap();
    assert_eq!(ro1.walk_budget().total_visits(), inv_after_warm);
    // Mutate overlay via `add_commit` (bumps `overlay_version`) -> same `inv_heads` must miss
    // old cache key and rebuild, and the new commit's change ID must resolve.
    let inv_child_id = CommitId::from_bytes(&make_commit_id_u32(888));
    let inv_child_ch = ChangeId::from_bytes(&make_change_id_u32(888));
    let inv_child = make_fake_commit(
        repo1.store(),
        inv_child_id.clone(),
        inv_child_ch.clone(),
        vec![c1.id().clone()],
        "overlay invalidation\n".to_string(),
    );
    mut_inv.add_commit(&inv_child).await.unwrap();
    let _ = mut_inv
        .change_id_index(&mut inv_heads.iter())
        .unwrap()
        .resolve_prefix(&HexPrefix::from_id(c1.change_id()))
        .await
        .unwrap();
    assert!(
        ro1.walk_budget().total_visits() > inv_after_warm,
        "bumping overlay_version via add_commit must invalidate cached change_id_index"
    );
    assert!(matches!(
        mut_inv
            .change_id_index(&mut std::iter::once(&inv_child_id))
            .unwrap()
            .resolve_prefix(&HexPrefix::from_id(&inv_child_ch))
            .await
            .unwrap(),
        PrefixResolution::SingleMatch(_)
    ));

    // 3. Test overlay-only commit isolation, prefix ambiguity across overlay + store, and `merge_in`.
    let colliding_bytes = {
        let mut b = c1.id().as_bytes().to_vec();
        b[19] ^= 0xff; // shares first 38 hex chars with c1, differs on last byte
        b
    };
    let colliding_id = CommitId::from_bytes(&colliding_bytes);
    let colliding_change = ChangeId::from_bytes(&[0x99; jj_server_common::CHANGE_ID_LENGTH]);
    let fake_commit = make_fake_commit(
        repo1.store(),
        colliding_id.clone(),
        colliding_change,
        vec![c1.id().clone()],
        "overlay only\n".to_string(),
    );

    let mut mut_a = repo1.readonly_index().start_modification();
    mut_a.add_commit(&fake_commit).await.unwrap();
    // Parent `repo1` is untouched (does NOT see unpersisted overlay commit).
    assert!(!repo1.index().has_id(&colliding_id).await.unwrap());
    assert!(mut_a.as_index().has_id(&colliding_id).await.unwrap());

    // Shared prefix collides between store (c1) and overlay (colliding_id) -> AmbiguousMatch!
    let shared_prefix = HexPrefix::try_from_hex(&c1_hex[..12]).unwrap();
    assert_eq!(
        mut_a
            .as_index()
            .resolve_commit_id_prefix(&shared_prefix)
            .await
            .unwrap(),
        PrefixResolution::AmbiguousMatch
    );
    // Full ID of colliding_id resolves uniquely from overlay.
    let exact_colliding = HexPrefix::from_id(&colliding_id);
    assert_eq!(
        mut_a
            .as_index()
            .resolve_commit_id_prefix(&exact_colliding)
            .await
            .unwrap(),
        PrefixResolution::SingleMatch(colliding_id.clone())
    );

    // Promote `mut_a` via `write_index`, then `merge_in` into a fresh `mut_b`.
    let promoted_a = index_store.write_index(mut_a, repo1.operation()).unwrap();
    let mut mut_b = repo1.readonly_index().start_modification();
    mut_b.merge_in(promoted_a.as_ref()).unwrap();
    assert!(mut_b.as_index().has_id(&colliding_id).await.unwrap());

    // 4. `ServerChangeIdIndex` truncation: cap at 10 commits on a 25-commit chain.
    let mut parent = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut chain = Vec::new();
    for i in 1..=25u32 {
        let mut cid = make_commit_id_u32(1000 + i);
        // Put the counter in the leading bytes too so 12-char hex prefixes are unique.
        cid[1..5].copy_from_slice(&(1000 + i).to_be_bytes());
        let chid = make_change_id_u32(1000 + i);
        counting_meta
            .put_commit(
                "mut-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![parent]),
                u64::from(i),
            )
            .await
            .unwrap();
        chain.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        parent = cid;
    }

    let trunc_base =
        ServerIndex::with_project_id(composite, "mut-repo".to_string(), "mut-proj".to_string());
    let newest_id = chain.last().unwrap().0.clone();
    let newest_ch = chain.last().unwrap().1.clone();
    let oldest_id = chain[0].0.clone();
    let oldest_ch = chain[0].1.clone();

    let untrunc_idx = ServerChangeIdIndex::with_max_commits(
        trunc_base.clone(),
        std::slice::from_ref(&newest_id),
        100,
    );
    let untrunc_prefix_len = untrunc_idx
        .shortest_unique_prefix_len(&newest_ch)
        .await
        .unwrap();
    assert!(
        untrunc_prefix_len < 12,
        "untruncated change-ID prefixes must have unique length < 12 so clamp check is non-vacuous, got {untrunc_prefix_len}"
    );
    let trunc_idx = ServerChangeIdIndex::with_max_commits(trunc_base.clone(), &[newest_id], 10);
    // Newest commit's change ID resolves cleanly.
    assert!(matches!(
        trunc_idx
            .resolve_prefix(&HexPrefix::from_id(&newest_ch))
            .await
            .unwrap(),
        PrefixResolution::SingleMatch(_)
    ));
    // Oldest (truncated beyond cap) returns `Ok(NoMatch)` — never errors.
    assert_eq!(
        trunc_idx
            .resolve_prefix(&HexPrefix::from_id(&oldest_ch))
            .await
            .unwrap(),
        PrefixResolution::NoMatch
    );
    // `shortest_unique_prefix_len` is clamped to 12 when truncated.
    assert_eq!(
        trunc_idx
            .shortest_unique_prefix_len(&newest_ch)
            .await
            .unwrap(),
        12
    );
    // Ancient commit's hex commit ID still resolves via `resolve_commit_id_prefix`.
    let oldest_hex = HexPrefix::try_from_hex(&oldest_id.hex()[..12]).unwrap();
    assert_eq!(
        trunc_base
            .resolve_commit_id_prefix(&oldest_hex)
            .await
            .unwrap(),
        PrefixResolution::SingleMatch(oldest_id)
    );
}

/// Regression test for large (`> 256`) unpersisted mutable overlays with tiny/zero
/// `commit_graph_cache_capacity`: `write_index` must preserve overlay commits without mutating
/// or leaking into the parent `ReadonlyIndex`, keep `has_id` / `resolve_commit_id_prefix` /
/// `merge_in` working, and isolate cloned `ServerMutableIndex` change-ID caches.
#[tokio::test]
async fn test_large_overlay_write_index_preserves_isolation_and_prefix_resolution() {
    for cache_cap in [0usize, 128] {
        let meta = Arc::new(MemoryMetadataStore::new());
        let composite = Arc::new(CompositeStore::new(meta, Arc::new(MemoryBlobStore::new())));
        composite
            .register_repo_in_project("ov-repo", Some("ov-proj"), None)
            .await
            .unwrap();

        let index_store = Arc::new(ServerIndexStore::with_project_id_and_cache_capacity(
            composite.clone(),
            "ov-repo".to_string(),
            "ov-proj".to_string(),
            cache_cap,
        ));
        let loader = RepoLoader::new(
            test_user_settings(),
            make_jj_store(&composite, "ov-repo", "ov-proj"),
            Arc::new(ServerWorkspaceStore),
            Arc::new(ServerOpStore::with_project_id(
                composite.clone(),
                "ov-repo".to_string(),
                "ov-proj".to_string(),
            )),
            Arc::new(ServerOpHeadsStore::new(
                composite.clone(),
                "ov-repo".to_string(),
            )),
            index_store.clone(),
            Arc::new(ServerSubmoduleStore),
        );
        let repo0 = loader.load_at_head(None).await.unwrap();
        let store = repo0.store().clone();
        let root_id = store.root_commit_id().clone();

        let mut mut_idx = repo0.readonly_index().start_modification();
        let mut parent_id = root_id.clone();
        let mut overlay_ids = Vec::with_capacity(260);
        for i in 1..=260u32 {
            let mut raw_id = make_commit_id_u32(i);
            raw_id[1..5].copy_from_slice(&i.to_be_bytes());
            let cid = CommitId::from_bytes(&raw_id);
            let chid = ChangeId::from_bytes(&make_change_id_u32(i));
            let fake = make_fake_commit(
                &store,
                cid.clone(),
                chid,
                vec![parent_id.clone()],
                format!("overlay commit {i}\n"),
            );
            mut_idx.add_commit(&fake).await.unwrap();
            overlay_ids.push(cid.clone());
            parent_id = cid;
        }

        let promoted = index_store.write_index(mut_idx, repo0.operation()).unwrap();

        let first_id = &overlay_ids[0];
        let mid_id = &overlay_ids[130];
        let last_id = &overlay_ids[259];

        // Parent `repo0` must NEVER see any unpersisted overlay commit.
        for cid in [first_id, mid_id, last_id] {
            assert!(
                !repo0.index().has_id(cid).await.unwrap(),
                "cache_cap={cache_cap}: overlay commit leaked into parent ReadonlyIndex"
            );
            assert!(
                promoted.as_index().has_id(cid).await.unwrap(),
                "cache_cap={cache_cap}: promoted ReadonlyIndex lost overlay commit"
            );
            let prefix = HexPrefix::try_from_hex(&cid.hex()[..12]).unwrap();
            assert_eq!(
                promoted
                    .as_index()
                    .resolve_commit_id_prefix(&prefix)
                    .await
                    .unwrap(),
                PrefixResolution::SingleMatch(cid.clone()),
                "cache_cap={cache_cap}: resolve_commit_id_prefix failed for promoted overlay commit"
            );
        }

        // `merge_in` transfers all 260 overlay commits into a fresh mutable index.
        let mut merged = repo0.readonly_index().start_modification();
        merged.merge_in(promoted.as_ref()).unwrap();
        for cid in [first_id, mid_id, last_id] {
            assert!(
                merged.as_index().has_id(cid).await.unwrap(),
                "cache_cap={cache_cap}: merge_in lost promoted overlay commit"
            );
        }
    }

    // Cloned `ServerMutableIndex` instances must not collide in `change_id_cache` on the same
    // `(heads, overlay_version)`.
    let meta = Arc::new(MemoryMetadataStore::new());
    let composite = Arc::new(CompositeStore::new(meta, Arc::new(MemoryBlobStore::new())));
    composite
        .register_repo_in_project("clone-repo", Some("clone-proj"), None)
        .await
        .unwrap();
    let store = make_jj_store(&composite, "clone-repo", "clone-proj");
    let base = ServerIndex::with_project_id(
        composite,
        "clone-repo".to_string(),
        "clone-proj".to_string(),
    );
    let mut m1 = ServerMutableIndex::from_readonly(&base);
    let mut m2 = m1.clone();
    let shared_cid = CommitId::from_bytes(&make_commit_id_u32(77));
    let ch1 = ChangeId::from_bytes(&make_change_id_u32(101));
    let ch2 = ChangeId::from_bytes(&make_change_id_u32(202));
    m1.add_commit(&make_fake_commit(
        &store,
        shared_cid.clone(),
        ch1.clone(),
        vec![store.root_commit_id().clone()],
        "clone isolation 1\n".to_string(),
    ))
    .await
    .unwrap();
    m2.add_commit(&make_fake_commit(
        &store,
        shared_cid.clone(),
        ch2.clone(),
        vec![store.root_commit_id().clone()],
        "clone isolation 2\n".to_string(),
    ))
    .await
    .unwrap();
    let heads = [shared_cid];
    let res1 = m1
        .change_id_index(&mut heads.iter())
        .unwrap()
        .resolve_prefix(&HexPrefix::from_id(&ch1))
        .await
        .unwrap();
    let res2 = m2
        .change_id_index(&mut heads.iter())
        .unwrap()
        .resolve_prefix(&HexPrefix::from_id(&ch2))
        .await
        .unwrap();
    assert!(matches!(res1, PrefixResolution::SingleMatch(_)));
    assert!(matches!(res2, PrefixResolution::SingleMatch(_)));
}

/// Regression tests for `ServerMutableIndex`:
/// - `add_commit` assigns `generation = 1` (not `0`) to non-root 0-parent commits.
/// - `add_commit` and `merge_in` enforce the overlay cap BEFORE inserting (atomically).
/// - Chained persisted `tx.commit()` transactions keep `overlay_len == 0` and never hit the cap.
/// - Chained unpersisted overlays compact logarithmically and resolve prefixes via `BTreeMap`.
#[tokio::test]
async fn test_server_mutable_index_caps_generation_and_chained_transactions() {
    let meta = Arc::new(MemoryMetadataStore::new());
    let composite = Arc::new(CompositeStore::new(meta, Arc::new(MemoryBlobStore::new())));
    composite
        .register_repo_in_project("cap-repo", Some("cap-proj"), None)
        .await
        .unwrap();

    let jj_store = make_jj_store(&composite, "cap-repo", "cap-proj");
    let root_id = jj_store.root_commit_id().clone();

    // 1. Non-root 0-parent commit gets `generation == 1` (not legacy `0`).
    let base = ServerIndex::with_project_id(
        composite.clone(),
        "cap-repo".to_string(),
        "cap-proj".to_string(),
    )
    .with_max_overlay_commits(4);
    let mut mut_orphan = ServerMutableIndex::from_readonly(&base);
    let orphan_id = CommitId::from_bytes(&make_commit_id_u32(500));
    let orphan_ch = ChangeId::from_bytes(&make_change_id_u32(500));
    let orphan = make_fake_commit(
        &jj_store,
        orphan_id.clone(),
        orphan_ch,
        vec![], // non-root commit with empty parents
        "orphan\n".to_string(),
    );
    mut_orphan.add_commit(&orphan).await.unwrap();
    let orphan_node = mut_orphan.snapshot().commit_node(&orphan_id).await.unwrap();
    assert_eq!(
        orphan_node.generation, 1,
        "non-root 0-parent commit must get generation 1 instead of legacy 0"
    );
    let child_id = CommitId::from_bytes(&make_commit_id_u32(501));
    let child = make_fake_commit(
        &jj_store,
        child_id.clone(),
        ChangeId::from_bytes(&make_change_id_u32(501)),
        vec![orphan_id.clone()],
        "orphan child\n".to_string(),
    );
    mut_orphan.add_commit(&child).await.unwrap();
    let (heads, monotonic) = mut_orphan
        .snapshot()
        .heads_with_monotonicity(&mut [&orphan_id, &child_id].into_iter())
        .await
        .unwrap();
    assert_eq!(heads, vec![child_id]);
    assert!(
        monotonic,
        "non-root 0-parent commit must not trigger non-monotonic fallback"
    );

    // 2. `add_commit` enforces overlay cap BEFORE inserting.
    let mut mut_cap = ServerMutableIndex::from_readonly(&base);
    for i in 1..=4u32 {
        let mut raw = make_commit_id_u32(i);
        raw[1..5].copy_from_slice(&i.to_be_bytes());
        let cid = CommitId::from_bytes(&raw);
        let commit = make_fake_commit(
            &jj_store,
            cid,
            ChangeId::from_bytes(&make_change_id_u32(i)),
            vec![root_id.clone()],
            format!("c{i}\n"),
        );
        mut_cap.add_commit(&commit).await.unwrap();
    }
    assert_eq!(mut_cap.overlay_len(), 4);
    let fifth_id = CommitId::from_bytes(&make_commit_id_u32(5));
    let fifth = make_fake_commit(
        &jj_store,
        fifth_id.clone(),
        ChangeId::from_bytes(&make_change_id_u32(5)),
        vec![root_id.clone()],
        "c5\n".to_string(),
    );
    let err = mut_cap.add_commit(&fifth).await.unwrap_err();
    assert!(
        err.to_string().contains("exceeded safety limit"),
        "expected overlay cap error, got {err}"
    );
    assert_eq!(mut_cap.overlay_len(), 4);
    assert!(!mut_cap.has_id(&fifth_id).await.unwrap());

    // 3. `merge_in` enforces overlay cap atomically BEFORE inserting.
    let mut mut_src = ServerMutableIndex::from_readonly(&base);
    let mut src_ids = Vec::new();
    for i in 10..13u32 {
        let cid = CommitId::from_bytes(&make_commit_id_u32(i));
        let commit = make_fake_commit(
            &jj_store,
            cid.clone(),
            ChangeId::from_bytes(&make_change_id_u32(i)),
            vec![root_id.clone()],
            format!("src{i}\n"),
        );
        mut_src.add_commit(&commit).await.unwrap();
        src_ids.push(cid);
    }
    let ro_src = mut_src.into_readonly().unwrap();

    let mut mut_dst = ServerMutableIndex::from_readonly(&base);
    for i in 20..22u32 {
        let cid = CommitId::from_bytes(&make_commit_id_u32(i));
        let commit = make_fake_commit(
            &jj_store,
            cid,
            ChangeId::from_bytes(&make_change_id_u32(i)),
            vec![root_id.clone()],
            format!("dst{i}\n"),
        );
        mut_dst.add_commit(&commit).await.unwrap();
    }
    assert_eq!(mut_dst.overlay_len(), 2);
    // 2 + 3 = 5 > 4 -> must fail without partially inserting any of `src_ids`.
    let merge_err = mut_dst.merge_in(&ro_src).unwrap_err();
    assert!(
        merge_err.to_string().contains("exceeded safety limit"),
        "expected merge_in overlay cap error, got {merge_err}"
    );
    assert_eq!(mut_dst.overlay_len(), 2);
    for sid in &src_ids {
        assert!(
            !mut_dst.has_id(sid).await.unwrap(),
            "failed merge_in must not partially insert commits"
        );
    }

    // 4. Chained persisted `tx.commit()` transactions keep `overlay_len == 0` and never hit
    //    `max_overlay_commits` even when chaining more transactions than the overlay cap (3).
    let capped_index = ServerIndex::with_project_id(
        composite.clone(),
        "cap-repo".to_string(),
        "cap-proj".to_string(),
    )
    .with_max_overlay_commits(3);
    let index_store = Arc::new(ServerIndexStore::from_index(capped_index));
    let loader = RepoLoader::new(
        test_user_settings(),
        jj_store.clone(),
        Arc::new(ServerWorkspaceStore),
        Arc::new(ServerOpStore::with_project_id(
            composite.clone(),
            "cap-repo".to_string(),
            "cap-proj".to_string(),
        )),
        Arc::new(ServerOpHeadsStore::new(
            composite.clone(),
            "cap-repo".to_string(),
        )),
        index_store.clone(),
        Arc::new(ServerSubmoduleStore),
    );
    let mut repo = loader.load_at_head(None).await.unwrap();
    let empty_tree = MergedTree::resolved(jj_store.clone(), jj_store.empty_tree_id().clone());
    let mut parent = root_id.clone();
    let mut committed_ids = Vec::new();
    for i in 1..=10u32 {
        let mut tx = repo.start_transaction();
        let c = tx
            .repo_mut()
            .new_commit(vec![parent.clone()], empty_tree.clone())
            .set_description(format!("chained commit {i}\n"))
            .write()
            .await
            .unwrap();
        parent = c.id().clone();
        committed_ids.push(c.id().clone());
        repo = tx.commit(format!("chain {i}")).await.unwrap();
        let ro = repo.readonly_index().downcast_ref::<ServerIndex>().unwrap();
        assert_eq!(
            ro.overlay_len(),
            0,
            "persisted tx {i} must not accumulate overlay entries"
        );
    }
    assert!(
        repo.index()
            .is_ancestor(&committed_ids[0], committed_ids.last().unwrap())
            .await
            .unwrap()
    );
    for cid in &committed_ids {
        assert!(repo.index().has_id(cid).await.unwrap());
        let prefix = HexPrefix::try_from_hex(&cid.hex()[..12]).unwrap();
        assert_eq!(
            repo.index()
                .resolve_commit_id_prefix(&prefix)
                .await
                .unwrap(),
            PrefixResolution::SingleMatch(cid.clone())
        );
    }

    // 5. Chained unpersisted overlays use geometric layer compaction (even on decreasing
    //    promotion sizes) and O(log N) BTreeMap prefix scanning (even, odd, exact, and ambiguous).
    let mut ro_chain = ServerIndex::with_project_id(
        composite.clone(),
        "cap-repo".to_string(),
        "cap-proj".to_string(),
    );
    let mut unpersisted_ids = Vec::new();
    let mut prev_parent = root_id.clone();
    for i in 1..=40u32 {
        let mut raw = vec![0u8; jj_server_common::COMMIT_ID_LENGTH];
        raw[0] = 0xab;
        raw[1] = (i & 0xff) as u8;
        raw[2] = 0x5c;
        raw[19] = (i & 0xff) as u8;
        let cid = CommitId::from_bytes(&raw);
        let commit = make_fake_commit(
            &jj_store,
            cid.clone(),
            ChangeId::from_bytes(&make_change_id_u32(700 + i)),
            vec![prev_parent.clone()],
            format!("unpersisted {i}\n"),
        );
        let mut m = ServerMutableIndex::from_readonly(&ro_chain);
        m.add_commit(&commit).await.unwrap();
        ro_chain = m.into_readonly().unwrap();
        unpersisted_ids.push(cid.clone());
        prev_parent = cid;
    }
    // Add a sibling differing from `unpersisted_ids[0]` (`ab015c...`) ONLY at the odd 5th hex
    // nibble (`ab016c...`) to exercise odd-nibble range bounds precisely.
    let mut sibling_raw = vec![0u8; jj_server_common::COMMIT_ID_LENGTH];
    sibling_raw[0] = 0xab;
    sibling_raw[1] = 0x01;
    sibling_raw[2] = 0x6c;
    sibling_raw[19] = 0xfe;
    let sibling_id = CommitId::from_bytes(&sibling_raw);
    let mut m_sib = ServerMutableIndex::from_readonly(&ro_chain);
    m_sib
        .add_commit(&make_fake_commit(
            &jj_store,
            sibling_id.clone(),
            ChangeId::from_bytes(&make_change_id_u32(799)),
            vec![root_id.clone()],
            "odd nibble sibling\n".to_string(),
        ))
        .await
        .unwrap();
    ro_chain = m_sib.into_readonly().unwrap();

    assert_eq!(ro_chain.overlay_len(), 41);
    assert!(
        ro_chain.overlay_layer_count() <= 5,
        "expected geometric layer compaction (<= floor(log2(42)) = 5 layers), got {}",
        ro_chain.overlay_layer_count()
    );
    // Shared 4-char even prefix "ab01" matches both `ab015c...` and `ab016c...` -> AmbiguousMatch.
    let shared_even = HexPrefix::try_from_hex("ab01").unwrap();
    assert_eq!(
        ro_chain
            .resolve_commit_id_prefix(&shared_even)
            .await
            .unwrap(),
        PrefixResolution::AmbiguousMatch
    );
    // Odd-length hex prefix (5 hex chars = "ab015") disambiguates `unpersisted_ids[0]`.
    let odd_prefix = HexPrefix::try_from_hex("ab015").unwrap();
    assert_eq!(
        ro_chain
            .resolve_commit_id_prefix(&odd_prefix)
            .await
            .unwrap(),
        PrefixResolution::SingleMatch(unpersisted_ids[0].clone())
    );
    // Odd-length hex prefix ("ab016") selects sibling, and ("ab014") returns NoMatch.
    let odd_sibling = HexPrefix::try_from_hex("ab016").unwrap();
    assert_eq!(
        ro_chain
            .resolve_commit_id_prefix(&odd_sibling)
            .await
            .unwrap(),
        PrefixResolution::SingleMatch(sibling_id)
    );
    let odd_absent = HexPrefix::try_from_hex("ab014").unwrap();
    assert_eq!(
        ro_chain
            .resolve_commit_id_prefix(&odd_absent)
            .await
            .unwrap(),
        PrefixResolution::NoMatch
    );
    // Even-length unique prefix (4 hex chars = "ab28" matching i=40 = 0x28)
    let even_prefix = HexPrefix::try_from_hex("ab28").unwrap();
    assert_eq!(
        ro_chain
            .resolve_commit_id_prefix(&even_prefix)
            .await
            .unwrap(),
        PrefixResolution::SingleMatch(unpersisted_ids[39].clone())
    );
    // Shared prefix "ab" across all 41 overlay commits -> AmbiguousMatch
    let shared = HexPrefix::try_from_hex("ab").unwrap();
    assert_eq!(
        ro_chain.resolve_commit_id_prefix(&shared).await.unwrap(),
        PrefixResolution::AmbiguousMatch
    );

    // Decreasing promotion sizes (10, 9, 8, ..., 1 = 55 commits) must stay within
    // `floor(log2(55 + 1)) == 5` layers instead of degrading to 10 linear layers.
    let mut ro_dec =
        ServerIndex::with_project_id(composite, "cap-repo".to_string(), "cap-proj".to_string());
    let mut seq = 1_000u32;
    for batch_len in (1..=10u32).rev() {
        let mut m = ServerMutableIndex::from_readonly(&ro_dec);
        for _ in 0..batch_len {
            seq += 1;
            let cid = CommitId::from_bytes(&make_commit_id_u32(seq));
            let commit = make_fake_commit(
                &jj_store,
                cid,
                ChangeId::from_bytes(&make_change_id_u32(seq)),
                vec![root_id.clone()],
                format!("dec {seq}\n"),
            );
            m.add_commit(&commit).await.unwrap();
        }
        ro_dec = m.into_readonly().unwrap();
    }
    assert_eq!(ro_dec.overlay_len(), 55);
    assert!(
        ro_dec.overlay_layer_count() <= 5,
        "decreasing promotion sizes (10..=1) must compact to <= floor(log2(56)) = 5 layers, got {}",
        ro_dec.overlay_layer_count()
    );
}

/// Regression test for `ServerIndex::heads`, `ServerIndex::is_ancestor`, and
/// `ServerIndex::common_ancestors` on legacy `generation == 0` and inverted/non-monotonic
/// parent edges, including 1-hop anomalies at `min_gen` / `desc_gen <= target_gen` and
/// mid-walk anomalies after earlier branches were pruned.
#[tokio::test]
async fn test_heads_is_ancestor_and_common_ancestors_handle_legacy_zero_and_inverted_edges() {
    let counting_meta = Arc::new(CountingMetadataStore::new());
    let store = Arc::new(CompositeStore::with_config(
        counting_meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            validate_dependencies: false,
            ..Default::default()
        },
    ));
    store
        .register_repo_in_project("heads-repo", Some("heads-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();

    // Graph 1: C(5) -> L(0) -> Y(2) -> A(2) -> root(0)
    let a_b = make_commit_id_u32(1);
    let y_b = make_commit_id_u32(2);
    let l_b = make_commit_id_u32(3);
    let c_b = make_commit_id_u32(4);
    for (cid, ch_n, parents, g) in [
        (&a_b, 1u32, vec![root_b.clone()], 2u64),
        (&y_b, 2, vec![a_b.clone()], 2),
        (&l_b, 3, vec![y_b.clone()], 0),
        (&c_b, 4, vec![l_b.clone()], 5),
    ] {
        counting_meta
            .put_commit(
                "heads-proj",
                cid,
                &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
                g,
            )
            .await
            .unwrap();
    }

    // Graph 2: M(50) -> D(20) -> B(30) -> X(1) -> root(0)
    let x_b = make_commit_id_u32(10);
    let b_b = make_commit_id_u32(11);
    let d_b = make_commit_id_u32(12);
    let m_b = make_commit_id_u32(13);
    for (cid, ch_n, parents, g) in [
        (&x_b, 10u32, vec![root_b.clone()], 1u64),
        (&b_b, 11, vec![x_b.clone()], 30),
        (&d_b, 12, vec![b_b.clone()], 20),
        (&m_b, 13, vec![d_b.clone()], 50),
    ] {
        counting_meta
            .put_commit(
                "heads-proj",
                cid,
                &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
                g,
            )
            .await
            .unwrap();
    }

    // Graph 3: root(0) <- B3(5) <- L3(0) <- D3(0), where D3 is written through
    // `CompositeStore::put_commit` so legacy `generation == 0` propagates to descendants.
    let b3_b = make_commit_id_u32(20);
    let l3_b = make_commit_id_u32(21);
    let d3_b = make_commit_id_u32(22);
    let m_leg_b = make_commit_id_u32(23);
    for (cid, ch_n, parents, g) in [
        (&b3_b, 20u32, vec![root_b.clone()], 5u64),
        (&l3_b, 21, vec![b3_b.clone()], 0),
    ] {
        counting_meta
            .put_commit(
                "heads-proj",
                cid,
                &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
                g,
            )
            .await
            .unwrap();
    }
    store
        .put_commit(
            "heads-repo",
            &d3_b,
            &synthetic_proto_commit(&d3_b, &make_change_id_u32(22), vec![l3_b.clone()]),
        )
        .await
        .unwrap();
    assert_eq!(
        counting_meta
            .get_commit_generation("heads-proj", &d3_b)
            .await
            .unwrap(),
        Some(0),
        "CompositeStore::put_commit must propagate generation == 0 from legacy parent"
    );
    // Merging a finite parent B3(5) with legacy L3(0) must also propagate generation == 0.
    store
        .put_commit(
            "heads-repo",
            &m_leg_b,
            &synthetic_proto_commit(
                &m_leg_b,
                &make_change_id_u32(23),
                vec![b3_b.clone(), l3_b.clone()],
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        counting_meta
            .get_commit_generation("heads-proj", &m_leg_b)
            .await
            .unwrap(),
        Some(0),
        "CompositeStore::put_commit must propagate generation == 0 across merge parents"
    );

    // Graph 4: root(0) <- Z4(5) <- L4(0) <- X4(0) <- Y4(0) via `CompositeStore::put_commit`.
    let z4_b = make_commit_id_u32(30);
    let l4_b = make_commit_id_u32(31);
    let x4_b = make_commit_id_u32(32);
    let y4_b = make_commit_id_u32(33);
    for (cid, ch_n, parents, g) in [
        (&z4_b, 30u32, vec![root_b.clone()], 5u64),
        (&l4_b, 31, vec![z4_b.clone()], 0),
    ] {
        counting_meta
            .put_commit(
                "heads-proj",
                cid,
                &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
                g,
            )
            .await
            .unwrap();
    }
    store
        .put_commit(
            "heads-repo",
            &x4_b,
            &synthetic_proto_commit(&x4_b, &make_change_id_u32(32), vec![l4_b.clone()]),
        )
        .await
        .unwrap();
    store
        .put_commit(
            "heads-repo",
            &y4_b,
            &synthetic_proto_commit(&y4_b, &make_change_id_u32(33), vec![x4_b.clone()]),
        )
        .await
        .unwrap();
    assert_eq!(
        counting_meta
            .get_commit_generation("heads-proj", &x4_b)
            .await
            .unwrap(),
        Some(0)
    );
    assert_eq!(
        counting_meta
            .get_commit_generation("heads-proj", &y4_b)
            .await
            .unwrap(),
        Some(0)
    );

    // Graph 5 (diamond with pruned branch recovered on mid-walk anomaly):
    // M5(10) -> [P1(3), P2(8)], P1(3) -> L5(0) -> A5(5) -> root(0), P2(8) -> Q5(9) -> root(0)
    let a5_b = make_commit_id_u32(40);
    let l5_b = make_commit_id_u32(41);
    let p1_b = make_commit_id_u32(42);
    let q5_b = make_commit_id_u32(43);
    let p2_b = make_commit_id_u32(44);
    let m5_b = make_commit_id_u32(45);
    for (cid, ch_n, parents, g) in [
        (&a5_b, 40u32, vec![root_b.clone()], 5u64),
        (&l5_b, 41, vec![a5_b.clone()], 0),
        (&p1_b, 42, vec![l5_b.clone()], 3),
        (&q5_b, 43, vec![root_b.clone()], 9),
        (&p2_b, 44, vec![q5_b.clone()], 8),
        (&m5_b, 45, vec![p1_b.clone(), p2_b.clone()], 10),
    ] {
        counting_meta
            .put_commit(
                "heads-proj",
                cid,
                &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
                g,
            )
            .await
            .unwrap();
    }

    // Graph 6 (already-visited inverted parent edge):
    // M6(50) -> [D6(20), B6(30)], D6(20) -> B6(30), B6(30) -> X6(10) -> L6(0) -> A6(15) -> root(0)
    let a6_b = make_commit_id_u32(50);
    let l6_b = make_commit_id_u32(51);
    let x6_b = make_commit_id_u32(52);
    let b6_b = make_commit_id_u32(53);
    let d6_b = make_commit_id_u32(54);
    let m6_b = make_commit_id_u32(55);
    for (cid, ch_n, parents, g) in [
        (&a6_b, 50u32, vec![root_b.clone()], 15u64),
        (&l6_b, 51, vec![a6_b.clone()], 0),
        (&x6_b, 52, vec![l6_b.clone()], 10),
        (&b6_b, 53, vec![x6_b.clone()], 30),
        (&d6_b, 54, vec![b6_b.clone()], 20),
        (&m6_b, 55, vec![d6_b.clone(), b6_b.clone()], 50),
    ] {
        counting_meta
            .put_commit(
                "heads-proj",
                cid,
                &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
                g,
            )
            .await
            .unwrap();
    }

    let a = CommitId::from_bytes(&a_b);
    let c = CommitId::from_bytes(&c_b);
    let x = CommitId::from_bytes(&x_b);
    let b = CommitId::from_bytes(&b_b);
    let d = CommitId::from_bytes(&d_b);
    let m = CommitId::from_bytes(&m_b);
    let b3 = CommitId::from_bytes(&b3_b);
    let d3 = CommitId::from_bytes(&d3_b);
    let z4 = CommitId::from_bytes(&z4_b);
    let x4 = CommitId::from_bytes(&x4_b);
    let y4 = CommitId::from_bytes(&y4_b);
    let a5 = CommitId::from_bytes(&a5_b);
    let m5 = CommitId::from_bytes(&m5_b);
    let a6 = CommitId::from_bytes(&a6_b);
    let m6 = CommitId::from_bytes(&m6_b);

    let idx = ServerIndex::with_project_id(
        store.clone(),
        "heads-repo".to_string(),
        "heads-proj".to_string(),
    );

    // Graph 1: C(5) -> L(0) -> Y(2) -> A(2)
    assert!(
        idx.is_ancestor(&a, &c).await.unwrap(),
        "is_ancestor(&A, &C) must disable pruning after L(0) and not prune Y(2)"
    );
    assert!(!idx.is_ancestor(&c, &a).await.unwrap());
    assert_eq!(
        idx.heads(&mut [&c, &a].into_iter()).await.unwrap(),
        vec![c.clone()]
    );
    assert_eq!(
        idx.common_ancestors(std::slice::from_ref(&c), std::slice::from_ref(&a))
            .await
            .unwrap(),
        vec![a]
    );

    // Graph 2: M(50) -> D(20) -> B(30) -> X(1)
    assert!(
        idx.is_ancestor(&b, &d).await.unwrap(),
        "is_ancestor(&B, &D) must detect direct inverted parent D(20) -> B(30)"
    );
    assert!(!idx.is_ancestor(&d, &b).await.unwrap());
    assert!(idx.is_ancestor(&x, &m).await.unwrap());
    assert_eq!(
        idx.heads(&mut [&b, &d].into_iter()).await.unwrap(),
        vec![d.clone()]
    );
    assert_eq!(
        idx.heads(&mut [&m, &b, &d].into_iter()).await.unwrap(),
        vec![m.clone()]
    );
    assert_eq!(
        idx.common_ancestors(&[d], std::slice::from_ref(&b))
            .await
            .unwrap(),
        vec![b]
    );

    // Graph 3: root(0) <- B3(5) <- L3(0) <- D3(0)
    assert!(
        idx.is_ancestor(&b3, &d3).await.unwrap(),
        "is_ancestor(&B3, &D3) must treat propagated legacy generation 0 as unknown and walk unpruned"
    );
    assert!(!idx.is_ancestor(&d3, &b3).await.unwrap());
    assert_eq!(
        idx.heads_with_monotonicity(&mut [&b3, &d3].into_iter())
            .await
            .unwrap(),
        (vec![d3.clone()], false)
    );
    assert_eq!(
        idx.common_ancestors(std::slice::from_ref(&b3), &[d3])
            .await
            .unwrap(),
        vec![b3]
    );

    // Graph 4: root(0) <- Z4(5) <- L4(0) <- X4(0) <- Y4(0)
    assert_eq!(
        idx.heads_with_monotonicity(&mut [&z4, &x4, &y4].into_iter())
            .await
            .unwrap(),
        (vec![y4.clone()], false)
    );

    // Graph 5: diamond where P1(3) is pruned before P2(8) -> Q5(9) disables pruning.
    assert!(
        idx.is_ancestor(&a5, &m5).await.unwrap(),
        "is_ancestor must recover previously pruned branches when a later branch hits an anomaly"
    );

    // Graph 6: already-visited inverted edge D6(20) -> B6(30) recovers pruned X6(10).
    assert!(
        idx.is_ancestor(&a6, &m6).await.unwrap(),
        "is_ancestor must detect already-visited inverted edges and drain pruned branches"
    );

    // Verify with cache disabled (`capacity == 0`) that `heads_unpruned` reuses the already
    // fetched initial candidate nodes instead of issuing a second batch read for `unique`.
    let uncached_idx = ServerIndex::with_project_id_and_cache_capacity(
        store,
        "heads-repo".to_string(),
        "heads-proj".to_string(),
        0,
    );
    let b_b_id = CommitId::from_bytes(&b_b);
    let d_b_id = CommitId::from_bytes(&d_b);
    counting_meta.reset_commit_reads();
    let (uncached_heads, mono) = uncached_idx
        .heads_with_monotonicity(&mut [&b_b_id, &d_b_id].into_iter())
        .await
        .unwrap();
    assert_eq!(uncached_heads, vec![d_b_id]);
    assert!(!mono);
    // 1 batch read for `[B, D]`; wave 1 eliminates `B` from `D`'s parents without fetching `X`.
    assert_eq!(
        counting_meta.commit_reads(),
        1,
        "heads_unpruned must reuse already-fetched start nodes and terminate once 1 head remains"
    );
}

#[tokio::test]
async fn test_heads_and_change_id_enforce_walk_budget_before_store_reads() {
    let counting_meta = Arc::new(CountingMetadataStore::new());
    let store = Arc::new(CompositeStore::with_config(
        counting_meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            validate_dependencies: false,
            ..Default::default()
        },
    ));
    store
        .register_repo_in_project("budget-repo", Some("budget-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut many_ids = Vec::with_capacity(140);
    let mut many_raw = Vec::with_capacity(80);
    let mut first_change_id = None;
    for i in 1..=140u32 {
        let cid = make_commit_id_u32(i);
        let chid = make_change_id_u32(i);
        counting_meta
            .put_commit(
                "budget-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![root_b.clone()]),
                1,
            )
            .await
            .unwrap();
        if i == 1 {
            first_change_id = Some(ChangeId::from_bytes(&chid));
        }
        if i <= 80 {
            many_raw.push(cid.clone());
        }
        many_ids.push(CommitId::from_bytes(&cid));
    }

    // Octopus merge with 80 distinct parents to test `ServerChangeIdIndex` `next_parents` guard.
    let octopus_b = make_commit_id_u32(999);
    let octopus_ch = make_change_id_u32(999);
    counting_meta
        .put_commit(
            "budget-proj",
            &octopus_b,
            &synthetic_proto_commit(&octopus_b, &octopus_ch, many_raw),
            2,
        )
        .await
        .unwrap();
    let octopus = CommitId::from_bytes(&octopus_b);

    // 1. `heads` rejects `unique.len() > max_total_walk_visits` with 0 MetadataStore reads.
    let tight_idx = ServerIndex::with_budget_and_project(
        store.clone(),
        "budget-repo".to_string(),
        "budget-proj".to_string(),
        IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 20,
            max_total_walk_visits: 20,
        }),
    );
    counting_meta.reset_commit_reads();
    let err = tight_idx
        .heads(&mut many_ids[..50].iter())
        .await
        .unwrap_err();
    match err {
        IndexError::Other(source) => {
            let exceeded = source
                .downcast_ref::<IndexWalkBudgetExceeded>()
                .unwrap_or_else(|| panic!("expected IndexWalkBudgetExceeded, got {source:?}"));
            assert_eq!(exceeded.limit, 20);
        }
        other => panic!("expected IndexError::Other, got {other:?}"),
    }
    assert_eq!(
        counting_meta.commit_reads(),
        0,
        "heads() exceeding aggregate budget must fail with 0 MetadataStore reads"
    );

    // 1b. `heads` allows > `max_walk_commits` monotonic unchanged heads (needed by
    //     `reconcile_op_heads` on views with >4,096 heads) while chunking reads to <= 64,
    //     and still enforces `max_walk_commits` if unpruned fallback is triggered.
    let mut legacy_ids = Vec::with_capacity(25);
    for i in 500..525u32 {
        let cid = make_commit_id_u32(i);
        let chid = make_change_id_u32(i);
        counting_meta
            .put_commit(
                "budget-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![root_b.clone()]),
                0, // legacy unknown generation -> triggers heads_unpruned
            )
            .await
            .unwrap();
        legacy_ids.push(CommitId::from_bytes(&cid));
    }
    let unpruned_tight_idx = ServerIndex::with_budget_and_project(
        store.clone(),
        "budget-repo".to_string(),
        "budget-proj".to_string(),
        IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 20,
            max_total_walk_visits: 1000,
        }),
    );
    assert_eq!(
        unpruned_tight_idx
            .heads(&mut many_ids[..25].iter())
            .await
            .unwrap()
            .len(),
        25,
        "monotonic heads() with > max_walk_commits unchanged heads must succeed within aggregate budget"
    );
    let legacy_err = unpruned_tight_idx
        .heads(&mut legacy_ids.iter())
        .await
        .unwrap_err();
    match legacy_err {
        IndexError::Other(source) => {
            let exceeded = source
                .downcast_ref::<IndexWalkBudgetExceeded>()
                .unwrap_or_else(|| panic!("expected IndexWalkBudgetExceeded, got {source:?}"));
            assert_eq!(exceeded.limit, 20);
        }
        other => panic!("expected IndexError::Other, got {other:?}"),
    }

    // 2. `heads` chunks > GRAPH_FETCH_BATCH_SIZE (64) into bounded batch reads.
    let ample_idx = ServerIndex::with_project_id(
        store.clone(),
        "budget-repo".to_string(),
        "budget-proj".to_string(),
    );
    counting_meta.reset_commit_reads();
    let all_heads = ample_idx.heads(&mut many_ids.iter()).await.unwrap();
    assert_eq!(all_heads.len(), 140);
    assert!(
        counting_meta.max_batch_size() <= GRAPH_FETCH_BATCH_SIZE,
        "heads() must chunk batch reads to <= {GRAPH_FETCH_BATCH_SIZE}, got {}",
        counting_meta.max_batch_size()
    );
    assert!(
        counting_meta.commit_reads() >= 3,
        "140 candidates should span 3 chunks of <= 64, got {} reads",
        counting_meta.commit_reads()
    );

    // 3. `ServerChangeIdIndex::build_index` rejects heads exceeding budget with 0 store reads.
    let head_budget_idx = ServerIndex::with_budget_and_project(
        store.clone(),
        "budget-repo".to_string(),
        "budget-proj".to_string(),
        IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 50,
            max_total_walk_visits: 50,
        }),
    );
    counting_meta.reset_commit_reads();
    let cid_idx = head_budget_idx
        .change_id_index(&mut many_ids.iter())
        .unwrap();
    let err = cid_idx
        .resolve_prefix(&HexPrefix::from_id(&first_change_id.unwrap()))
        .await
        .unwrap_err();
    match err {
        IndexError::Other(source) => {
            let exceeded = source
                .downcast_ref::<IndexWalkBudgetExceeded>()
                .expect("expected IndexWalkBudgetExceeded from change_id head fetch");
            assert_eq!(exceeded.limit, 50);
        }
        other => panic!("expected IndexError::Other, got {other:?}"),
    }
    assert_eq!(
        counting_meta.commit_reads(),
        0,
        "change_id head fetch exceeding budget must fail BEFORE querying MetadataStore"
    );

    // 4. `ServerChangeIdIndex` expanding an 80-parent head under a 50-commit budget must fetch
    //    only the head (1 store read) and fail BEFORE fetching `next_parents`.
    let cid_parent_budget_idx = ServerIndex::with_budget_and_project(
        store,
        "budget-repo".to_string(),
        "budget-proj".to_string(),
        IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 50,
            max_total_walk_visits: 50,
        }),
    );
    counting_meta.reset_commit_reads();
    let cid_idx = cid_parent_budget_idx
        .change_id_index(&mut std::iter::once(&octopus))
        .unwrap();
    let cid_err = cid_idx
        .resolve_prefix(&HexPrefix::from_id(&ChangeId::from_bytes(&octopus_ch)))
        .await
        .unwrap_err();
    match cid_err {
        IndexError::Other(source) => {
            let exceeded = source
                .downcast_ref::<IndexWalkBudgetExceeded>()
                .unwrap_or_else(|| panic!("expected IndexWalkBudgetExceeded, got {source:?}"));
            assert_eq!(exceeded.limit, 50);
        }
        other => panic!("expected IndexError::Other, got {other:?}"),
    }
    assert_eq!(
        counting_meta.commit_reads(),
        1,
        "next_parents exceeding budget must fail BEFORE issuing MetadataStore reads for parents"
    );
}

#[tokio::test]
async fn test_change_id_index_truncates_cleanly_on_branched_4101_commit_dag() {
    let meta = Arc::new(MemoryMetadataStore::new());
    let store = Arc::new(CompositeStore::with_config(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            validate_dependencies: false,
            ..Default::default()
        },
    ));
    store
        .register_repo_in_project("branched-repo", Some("branched-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut left_parent = root_b.clone();
    let mut right_parent = root_b;
    let mut left_oldest_ch = None;
    let mut right_oldest_ch = None;

    for i in 1..=2_050u32 {
        let l_cid = make_commit_id_u32(i);
        let l_chid = make_change_id_u32(i);
        meta.put_commit(
            "branched-proj",
            &l_cid,
            &synthetic_proto_commit(&l_cid, &l_chid, vec![left_parent]),
            u64::from(i),
        )
        .await
        .unwrap();
        if i == 1 {
            left_oldest_ch = Some(ChangeId::from_bytes(&l_chid));
        }
        left_parent = l_cid;

        let r_n = 10_000 + i;
        let r_cid = make_commit_id_u32(r_n);
        let r_chid = make_change_id_u32(r_n);
        meta.put_commit(
            "branched-proj",
            &r_cid,
            &synthetic_proto_commit(&r_cid, &r_chid, vec![right_parent]),
            u64::from(i),
        )
        .await
        .unwrap();
        if i == 1 {
            right_oldest_ch = Some(ChangeId::from_bytes(&r_chid));
        }
        right_parent = r_cid;
    }

    let merge_b = make_commit_id_u32(20_000);
    let merge_ch_b = make_change_id_u32(20_000);
    meta.put_commit(
        "branched-proj",
        &merge_b,
        &synthetic_proto_commit(&merge_b, &merge_ch_b, vec![left_parent, right_parent]),
        2_051,
    )
    .await
    .unwrap();
    let merge_id = CommitId::from_bytes(&merge_b);
    let merge_ch = ChangeId::from_bytes(&merge_ch_b);

    let untrunc_budget = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 5_000,
        max_total_walk_visits: 5_000,
    });
    let untrunc_base = ServerIndex::with_budget_and_project(
        store.clone(),
        "branched-repo".to_string(),
        "branched-proj".to_string(),
        untrunc_budget,
    );
    let untrunc_cid_idx =
        ServerChangeIdIndex::with_max_commits(untrunc_base, std::slice::from_ref(&merge_id), 5_000);
    let untrunc_len = untrunc_cid_idx
        .shortest_unique_prefix_len(&merge_ch)
        .await
        .unwrap();
    assert!(
        untrunc_len < 12,
        "untruncated 4,101-commit DAG must have unique prefix len < 12 so clamp check is non-vacuous, got {untrunc_len}"
    );

    let idx = ServerIndex::new(store, "branched-repo".to_string());
    let cid_idx = idx
        .change_id_index(&mut std::iter::once(&merge_id))
        .unwrap();

    match cid_idx
        .resolve_prefix(&HexPrefix::from_id(&merge_ch))
        .await
        .expect("branched >4096-commit change-ID walk must truncate cleanly")
    {
        PrefixResolution::SingleMatch(targets) => {
            assert!(
                targets
                    .visible_with_offsets()
                    .any(|(_, id)| id == &merge_id)
            );
        }
        other => panic!("expected SingleMatch for merge head, got {other:?}"),
    }
    assert_eq!(
        cid_idx.shortest_unique_prefix_len(&merge_ch).await.unwrap(),
        12,
        "truncated change-ID index must clamp shortest_unique_prefix_len to 12"
    );
    assert_eq!(
        cid_idx
            .resolve_prefix(&HexPrefix::from_id(&left_oldest_ch.unwrap()))
            .await
            .unwrap(),
        PrefixResolution::NoMatch
    );
    assert_eq!(
        cid_idx
            .resolve_prefix(&HexPrefix::from_id(&right_oldest_ch.unwrap()))
            .await
            .unwrap(),
        PrefixResolution::NoMatch
    );
}

#[tokio::test]
async fn test_shortest_unique_commit_id_prefix_len_and_root_prefix_resolution() {
    let store = Arc::new(CompositeStore::in_memory());
    store
        .register_repo_in_project("pfx-repo", Some("pfx-proj"), None)
        .await
        .unwrap();
    let jj_store = make_jj_store(&store, "pfx-repo", "pfx-proj");
    let idx = ServerIndex::with_project_id(store, "pfx-repo".to_string(), "pfx-proj".to_string());

    let root = root_commit_id();
    assert_eq!(
        idx.shortest_unique_commit_id_prefix_len(&root)
            .await
            .unwrap(),
        12
    );
    let root_prefix = HexPrefix::try_from_hex("000000000000").unwrap();
    assert_eq!(
        idx.resolve_commit_id_prefix(&root_prefix).await.unwrap(),
        PrefixResolution::SingleMatch(root.clone())
    );
    let absent_prefix = HexPrefix::try_from_hex("deadbeefcafe").unwrap();
    assert_eq!(
        idx.resolve_commit_id_prefix(&absent_prefix).await.unwrap(),
        PrefixResolution::NoMatch
    );

    // Revset engine is deferred to a follow-up PR; stub returns `EmptyRevset`.
    let rs = idx
        .evaluate_revset(&ResolvedExpression::Commits(vec![root]), &jj_store)
        .unwrap();
    assert!(rs.is_empty().await.unwrap());
    assert_eq!(rs.count_estimate().await.unwrap(), (0, Some(0)));
}

/// Regression test proving generation pruning does not perform unconditional 1-hop parent
/// expansion at `min_gen` or `desc_gen <= target_gen`:
/// 1. `heads()` over `max_walk_commits + 64` unchanged monotonic heads at depth >= 2
///    (`root <- P_i(1) <- H_i(2)`) succeeds with 0 parent reads (only chunked reads of `H_i`).
/// 2. `is_ancestor(&c200(201), &c198(199))` and `heads(&[c198(199), other(205)])` prune cleanly
///    without touching `c198`'s missing ancestor.
#[tokio::test]
async fn test_pruning_skips_parent_reads_at_min_gen_and_desc_le_target() {
    let counting_meta = Arc::new(CountingMetadataStore::new());
    let store = Arc::new(CompositeStore::with_config(
        counting_meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            validate_dependencies: false,
            ..Default::default()
        },
    ));
    store
        .register_repo_in_project("prune-depth2-repo", Some("prune-depth2-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let max_walk = 100usize;
    let num_heads = max_walk + 64; // 164 > max_walk (100) and > GRAPH_FETCH_BATCH_SIZE (64)
    let mut depth2_heads = Vec::with_capacity(num_heads);
    for i in 1..=(num_heads as u32) {
        let p_b = make_commit_id_u32(10_000 + i);
        let h_b = make_commit_id_u32(20_000 + i);
        counting_meta
            .put_commit(
                "prune-depth2-proj",
                &p_b,
                &synthetic_proto_commit(
                    &p_b,
                    &make_change_id_u32(10_000 + i),
                    vec![root_b.clone()],
                ),
                1,
            )
            .await
            .unwrap();
        counting_meta
            .put_commit(
                "prune-depth2-proj",
                &h_b,
                &synthetic_proto_commit(&h_b, &make_change_id_u32(20_000 + i), vec![p_b]),
                2,
            )
            .await
            .unwrap();
        depth2_heads.push(CommitId::from_bytes(&h_b));
    }

    let idx = ServerIndex::with_budget_and_project(
        store.clone(),
        "prune-depth2-repo".to_string(),
        "prune-depth2-proj".to_string(),
        IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: max_walk,
            max_total_walk_visits: 1_000,
        }),
    );
    counting_meta.reset_commit_reads();
    let (heads, monotonic) = idx
        .heads_with_monotonicity(&mut depth2_heads.iter())
        .await
        .unwrap();
    assert!(monotonic);
    assert_eq!(heads.len(), num_heads);
    let expected_chunks = num_heads.div_ceil(GRAPH_FETCH_BATCH_SIZE);
    assert_eq!(
        counting_meta.commit_reads(),
        expected_chunks,
        "heads() at min_gen must issue ONLY chunked reads of the heads ({expected_chunks}) with 0 parent reads"
    );
    assert!(counting_meta.max_batch_size() <= GRAPH_FETCH_BATCH_SIZE);

    // 2. `is_ancestor(&c200(201), &c198(199))` and `heads(&[c198(199), other(205)])` must
    //    prune cleanly without fetching `c198`'s absent `missing_anc`.
    let missing_anc = make_commit_id_u32(90_000);
    let c198_b = make_commit_id_u32(90_198);
    let c199_b = make_commit_id_u32(90_199);
    let c200_b = make_commit_id_u32(90_200);
    let other_base_b = make_commit_id_u32(90_204);
    let other_b = make_commit_id_u32(90_205);
    for (cid, ch_n, parents, g) in [
        (&c198_b, 90_198u32, vec![missing_anc], 199u64),
        (&c199_b, 90_199, vec![c198_b.clone()], 200),
        (&c200_b, 90_200, vec![c199_b.clone()], 201),
        (&other_base_b, 90_204, vec![root_b], 198),
        (&other_b, 90_205, vec![other_base_b.clone()], 205),
    ] {
        counting_meta
            .put_commit(
                "prune-depth2-proj",
                cid,
                &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
                g,
            )
            .await
            .unwrap();
    }
    let c198 = CommitId::from_bytes(&c198_b);
    let c200 = CommitId::from_bytes(&c200_b);
    let other = CommitId::from_bytes(&other_b);

    assert!(
        !idx.is_ancestor(&c200, &c198).await.unwrap(),
        "is_ancestor(&c200(201), &c198(199)) must short-circuit without touching missing_anc"
    );
    let mut expected_pair = vec![c198.clone(), other.clone()];
    expected_pair.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    assert_eq!(
        idx.heads(&mut [&c198, &other].into_iter()).await.unwrap(),
        expected_pair,
        "heads(&[c198(199), other(205)]) must prune at min_gen without touching missing_anc"
    );
}

/// Regression tests for `ServerChangeIdIndex`:
/// 1. Generation-band batching ensures 1 active high-generation `main` branch (gen 500) is
///    indexed ahead of 64 stale low-generation branches (gen 10, depth 10) instead of being
///    evicted in lockstep BFS.
/// 2. Expired RPC deadlines fail closed on `resolve_prefix` and `shortest_unique_prefix_len`
///    even after `ServerChangeIdIndex` has been built and cached.
/// 3. Multi-chunk aggregate budget exhaustion fails with 0 MetadataStore reads.
#[tokio::test]
async fn test_change_id_index_generation_band_deadline_and_multi_chunk_budget() {
    use std::time::{Duration, Instant};

    let counting_meta = Arc::new(CountingMetadataStore::new());
    let store = Arc::new(CompositeStore::with_config(
        counting_meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            validate_dependencies: false,
            ..Default::default()
        },
    ));
    store
        .register_repo_in_project("band-repo", Some("band-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();

    // 1 active `main` chain of 500 commits (gen 1..=500).
    let mut main_parent = root_b.clone();
    let mut main_commits = Vec::with_capacity(500);
    for g in 1..=500u32 {
        let cid = make_commit_id_u32(g);
        let chid = make_change_id_u32(g);
        counting_meta
            .put_commit(
                "band-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![main_parent]),
                u64::from(g),
            )
            .await
            .unwrap();
        main_commits.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        main_parent = cid;
    }

    // 64 stale branches, each of depth 10 (gen 1..=10).
    let mut all_heads = vec![main_commits.last().unwrap().0.clone()];
    let mut stale_head_changes = Vec::with_capacity(64);
    for branch in 0..64u32 {
        let mut prev = root_b.clone();
        for step in 1..=10u32 {
            let seq = 10_000 + branch * 100 + step;
            let cid = make_commit_id_u32(seq);
            let chid = make_change_id_u32(seq);
            counting_meta
                .put_commit(
                    "band-proj",
                    &cid,
                    &synthetic_proto_commit(&cid, &chid, vec![prev]),
                    u64::from(step),
                )
                .await
                .unwrap();
            if step == 10 {
                all_heads.push(CommitId::from_bytes(&cid));
                stale_head_changes.push(ChangeId::from_bytes(&chid));
            }
            prev = cid;
        }
    }

    let idx = ServerIndex::with_project_id(
        store.clone(),
        "band-repo".to_string(),
        "band-proj".to_string(),
    );
    let band_cid_idx = ServerChangeIdIndex::with_max_commits(idx.clone(), &all_heads, 80);

    // The 80 newest commits on `main` (gen 500 down to gen 421) must all be indexed.
    for &(idx_pos, expected_gen) in &[(499usize, 500u32), (459, 460), (420, 421)] {
        let (expected_cid, ch) = &main_commits[idx_pos];
        match band_cid_idx
            .resolve_prefix(&HexPrefix::from_id(ch))
            .await
            .unwrap()
        {
            PrefixResolution::SingleMatch(targets) => {
                assert!(
                    targets
                        .visible_with_offsets()
                        .any(|(_, id)| id == expected_cid),
                    "main commit at gen {expected_gen} must resolve in top-80 window"
                );
            }
            other => {
                panic!("expected SingleMatch for main gen {expected_gen}, got {other:?}")
            }
        }
    }
    // Stale gen-10 branches must NOT have displaced `main`'s top 80 commits.
    for stale_ch in [&stale_head_changes[0], &stale_head_changes[63]] {
        assert_eq!(
            band_cid_idx
                .resolve_prefix(&HexPrefix::from_id(stale_ch))
                .await
                .unwrap(),
            PrefixResolution::NoMatch,
            "stale gen-10 branch head must not displace main's recent history"
        );
    }

    // 2. Expired RPC deadline must fail closed even on cached `ServerChangeIdIndex` hits.
    let expired = Instant::now() - Duration::from_secs(1);
    let main_tip_ch = &main_commits[499].1;
    let resolve_err = crate::resilience::with_rpc_deadline(
        Some(expired),
        band_cid_idx.resolve_prefix(&HexPrefix::from_id(main_tip_ch)),
    )
    .await
    .unwrap_err();
    match resolve_err {
        IndexError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::DeadlineExceeded(_))
                ),
                "expected DeadlineExceeded on cached resolve_prefix, got {source:?}"
            );
        }
        other => panic!("expected IndexError::Other(DeadlineExceeded), got {other:?}"),
    }
    let shortest_err = crate::resilience::with_rpc_deadline(
        Some(expired),
        band_cid_idx.shortest_unique_prefix_len(main_tip_ch),
    )
    .await
    .unwrap_err();
    match shortest_err {
        IndexError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::DeadlineExceeded(_))
                ),
                "expected DeadlineExceeded on cached shortest_unique_prefix_len, got {source:?}"
            );
        }
        other => panic!("expected IndexError::Other(DeadlineExceeded), got {other:?}"),
    }

    // 3. Multi-chunk aggregate budget exhaustion (140 heads > 64 chunk size,
    //    max_walk_commits = 200, max_total_walk_visits = 100) must fail with 0 store reads.
    let multi_chunk_heads: Vec<CommitId> = main_commits[..140]
        .iter()
        .map(|(cid, _)| cid.clone())
        .collect();
    let agg_tight_idx = ServerIndex::with_budget_and_project(
        store,
        "band-repo".to_string(),
        "band-proj".to_string(),
        IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 200,
            max_total_walk_visits: 100,
        }),
    );
    counting_meta.reset_commit_reads();
    let agg_cid_idx = agg_tight_idx
        .change_id_index(&mut multi_chunk_heads.iter())
        .unwrap();
    let agg_err = agg_cid_idx
        .resolve_prefix(&HexPrefix::from_id(&main_commits[0].1))
        .await
        .unwrap_err();
    match agg_err {
        IndexError::Other(source) => {
            let exceeded = source
                .downcast_ref::<IndexWalkBudgetExceeded>()
                .expect("expected IndexWalkBudgetExceeded");
            assert_eq!(exceeded.limit, 100);
        }
        other => panic!("expected IndexError::Other(IndexWalkBudgetExceeded), got {other:?}"),
    }
    assert_eq!(
        counting_meta.commit_reads(),
        0,
        "multi-chunk aggregate budget exhaustion must fail BEFORE querying MetadataStore"
    );
}

#[tokio::test]
async fn test_heads_unpruned_early_termination_on_deep_legacy_chain() {
    let counting_meta = Arc::new(CountingMetadataStore::new());
    let store = Arc::new(CompositeStore::with_config(
        counting_meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            validate_dependencies: false,
            ..Default::default()
        },
    ));
    store
        .register_repo_in_project("legacy-deep-repo", Some("legacy-deep-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut prev = root_b.clone();
    let mut chain = Vec::with_capacity(30);
    for i in 1..=30u32 {
        let cid = make_commit_id_u32(i);
        let chid = make_change_id_u32(i);
        counting_meta
            .put_commit(
                "legacy-deep-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![prev]),
                0, // legacy unknown generation
            )
            .await
            .unwrap();
        chain.push(CommitId::from_bytes(&cid));
        prev = cid;
    }

    // Sibling branches forked 1 hop above `chain[28]` (depth 29) and an asymmetric 2-hop tip.
    let fork_base = make_commit_id_u32(29);
    let branch_a_b = make_commit_id_u32(101);
    let branch_b_b = make_commit_id_u32(102);
    let branch_a2_b = make_commit_id_u32(103);
    for (cid, ch_n, parents) in [
        (&branch_a_b, 101u32, vec![fork_base.clone()]),
        (&branch_b_b, 102, vec![fork_base]),
        (&branch_a2_b, 103, vec![branch_a_b.clone()]),
    ] {
        counting_meta
            .put_commit(
                "legacy-deep-proj",
                cid,
                &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
                0,
            )
            .await
            .unwrap();
    }
    let branch_a = CommitId::from_bytes(&branch_a_b);
    let branch_b = CommitId::from_bytes(&branch_b_b);
    let branch_a2 = CommitId::from_bytes(&branch_a2_b);

    // Near-root chain `root <- near_a <- near_mid <- near_b` (gen 0): on wave 1 `near_a` hits
    // `root` (`root_reached = true`) while the remaining wave shrinks to `[near_mid]` (len 1);
    // `heads_unpruned` must keep walking to eliminate `near_a`.
    let near_a_b = make_commit_id_u32(201);
    let near_mid_b = make_commit_id_u32(202);
    let near_b_b = make_commit_id_u32(203);
    for (cid, ch_n, parents) in [
        (&near_a_b, 201u32, vec![root_b]),
        (&near_mid_b, 202, vec![near_a_b.clone()]),
        (&near_b_b, 203, vec![near_mid_b.clone()]),
    ] {
        counting_meta
            .put_commit(
                "legacy-deep-proj",
                cid,
                &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
                0,
            )
            .await
            .unwrap();
    }
    let near_a = CommitId::from_bytes(&near_a_b);
    let near_b = CommitId::from_bytes(&near_b_b);

    let idx = ServerIndex::with_budget_and_project(
        store,
        "legacy-deep-repo".to_string(),
        "legacy-deep-proj".to_string(),
        IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 10,
            max_total_walk_visits: 200,
        }),
    );

    // 1. Fast-forward `heads(&[parent, child])` on a 30-deep legacy chain terminates in 1 wave.
    let (ff_heads, mono) = idx
        .heads_with_monotonicity(&mut [&chain[28], &chain[29]].into_iter())
        .await
        .unwrap();
    assert_eq!(ff_heads, vec![chain[29].clone()]);
    assert!(!mono);

    // 2. 1-hop fork `heads(&[branch_a, branch_b])` converges on `chain[28]` without walking tail.
    let mut expected_ab = vec![branch_a.clone(), branch_b.clone()];
    expected_ab.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    let (fork_heads, mono) = idx
        .heads_with_monotonicity(&mut [&branch_a, &branch_b].into_iter())
        .await
        .unwrap();
    assert_eq!(fork_heads, expected_ab);
    assert!(!mono);

    // 3. Asymmetric 2-hop vs 1-hop fork `heads(&[branch_a2, branch_b])` also terminates early.
    let mut expected_a2b = vec![branch_a2.clone(), branch_b.clone()];
    expected_a2b.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    let (asym_heads, mono) = idx
        .heads_with_monotonicity(&mut [&branch_a2, &branch_b].into_iter())
        .await
        .unwrap();
    assert_eq!(asym_heads, expected_a2b);
    assert!(!mono);

    // 4. `root_reached` keeps walking a single-node wave to eliminate `near_a`.
    let (near_heads, mono) = idx
        .heads_with_monotonicity(&mut [&near_a, &near_b].into_iter())
        .await
        .unwrap();
    assert_eq!(near_heads, vec![near_b]);
    assert!(!mono);

    // 5. Truly distant ancestor/descendant pair (29 hops > budget 10) still fails closed.
    let err = idx
        .heads(&mut [&chain[0], &chain[29]].into_iter())
        .await
        .unwrap_err();
    match err {
        IndexError::Other(source) => {
            let exceeded = source
                .downcast_ref::<IndexWalkBudgetExceeded>()
                .unwrap_or_else(|| panic!("expected IndexWalkBudgetExceeded, got {source:?}"));
            assert_eq!(exceeded.limit, 10);
        }
        other => panic!("expected IndexError::Other(IndexWalkBudgetExceeded), got {other:?}"),
    }
}

#[tokio::test]
async fn test_change_id_index_divergent_ordering_prefixes_and_budget_prefetch_ceiling() {
    let meta = Arc::new(MemoryMetadataStore::new());
    let store = Arc::new(CompositeStore::with_config(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            validate_dependencies: false,
            ..Default::default()
        },
    ));
    store
        .register_repo_in_project("div-repo", Some("div-proj"), None)
        .await
        .unwrap();

    let jj_store = make_jj_store(&store, "div-repo", "div-proj");
    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();

    // 1. Divergent `ChangeId`s ordered descending by `(generation, commit_id)`.
    let shared_ch_b = make_change_id_u32(77);
    let shared_ch = ChangeId::from_bytes(&shared_ch_b);
    let c_low_b = make_commit_id_u32(1);
    let c_high_small_b = make_commit_id_u32(2);
    let c_high_big_b = make_commit_id_u32(3);
    for (cid, gen_num) in [(&c_low_b, 5u64), (&c_high_small_b, 10), (&c_high_big_b, 10)] {
        meta.put_commit(
            "div-proj",
            cid,
            &synthetic_proto_commit(cid, &shared_ch_b, vec![root_b.clone()]),
            gen_num,
        )
        .await
        .unwrap();
    }
    let c_low = CommitId::from_bytes(&c_low_b);
    let c_high_small = CommitId::from_bytes(&c_high_small_b);
    let c_high_big = CommitId::from_bytes(&c_high_big_b);

    // Unknown-generation normalization: persisted (`CompositeStore::put_commit`) and unpersisted
    // overlay (`ServerMutableIndex::add_commit`) descendants of a legacy `generation == 0` parent
    // both normalize to `generation == 0`, so finite commits sort first (offset 0) in both cases.
    let legacy_parent_b = make_commit_id_u32(20);
    meta.put_commit(
        "div-proj",
        &legacy_parent_b,
        &synthetic_proto_commit(
            &legacy_parent_b,
            &make_change_id_u32(20),
            vec![root_b.clone()],
        ),
        0,
    )
    .await
    .unwrap();
    let legacy_parent = CommitId::from_bytes(&legacy_parent_b);

    let div_legacy_ch_b = make_change_id_u32(88);
    let div_legacy_ch = ChangeId::from_bytes(&div_legacy_ch_b);
    let c_finite_b = make_commit_id_u32(21);
    meta.put_commit(
        "div-proj",
        &c_finite_b,
        &synthetic_proto_commit(&c_finite_b, &div_legacy_ch_b, vec![root_b.clone()]),
        3,
    )
    .await
    .unwrap();
    let c_finite = CommitId::from_bytes(&c_finite_b);

    let c_persisted_unk_b = make_commit_id_u32(22);
    store
        .put_commit(
            "div-repo",
            &c_persisted_unk_b,
            &synthetic_proto_commit(&c_persisted_unk_b, &div_legacy_ch_b, vec![legacy_parent_b]),
        )
        .await
        .unwrap();
    let c_persisted_unk = CommitId::from_bytes(&c_persisted_unk_b);

    // Unpersisted overlay commit with larger commit_id bytes than `c_persisted_unk`, parented on
    // `legacy_parent` (gen 0): must get `generation == 0` (NOT `u64::MAX`), sorting after
    // `c_finite` (gen 3) and before `c_persisted_unk` (gen 0, smaller commit_id).
    let base_idx = ServerIndex::with_project_id(
        store.clone(),
        "div-repo".to_string(),
        "div-proj".to_string(),
    );
    let mut mut_idx = ServerMutableIndex::from_readonly(&base_idx);
    let c_overlay_unk_b = make_commit_id_u32(23);
    let c_overlay_unk = CommitId::from_bytes(&c_overlay_unk_b);
    mut_idx
        .add_commit(&make_fake_commit(
            &jj_store,
            c_overlay_unk.clone(),
            div_legacy_ch.clone(),
            vec![legacy_parent],
            "overlay unknown gen\n".to_string(),
        ))
        .await
        .unwrap();
    let overlay_node = mut_idx
        .snapshot()
        .commit_node(&c_overlay_unk)
        .await
        .unwrap();
    assert_eq!(
        overlay_node.generation, 0,
        "ServerMutableIndex::add_commit must normalize unknown generation to 0"
    );

    let ro_with_overlay = mut_idx.into_readonly().unwrap();
    let div_heads = [
        c_low.clone(),
        c_high_small.clone(),
        c_high_big.clone(),
        c_finite.clone(),
        c_persisted_unk.clone(),
        c_overlay_unk.clone(),
    ];
    let cid_idx = ro_with_overlay
        .change_id_index(&mut div_heads.iter())
        .unwrap();

    match cid_idx
        .resolve_prefix(&HexPrefix::from_id(&shared_ch))
        .await
        .unwrap()
    {
        PrefixResolution::SingleMatch(targets) => {
            let ordered: Vec<(usize, CommitId)> = targets
                .visible_with_offsets()
                .map(|(off, cid)| (off, cid.clone()))
                .collect();
            assert_eq!(
                ordered,
                vec![(0, c_high_big), (1, c_high_small), (2, c_low),],
                "divergent change targets must be ordered descending by (generation, commit_id)"
            );
        }
        other => panic!("expected SingleMatch for divergent change_id, got {other:?}"),
    }

    match cid_idx
        .resolve_prefix(&HexPrefix::from_id(&div_legacy_ch))
        .await
        .unwrap()
    {
        PrefixResolution::SingleMatch(targets) => {
            let ordered: Vec<(usize, CommitId)> = targets
                .visible_with_offsets()
                .map(|(off, cid)| (off, cid.clone()))
                .collect();
            assert_eq!(
                ordered,
                vec![(0, c_finite), (1, c_overlay_unk), (2, c_persisted_unk),],
                "finite-generation commit must precede both overlay and persisted unknown-gen commits"
            );
        }
        other => panic!("expected SingleMatch for legacy divergent change_id, got {other:?}"),
    }

    // 2. Ambiguous / odd-length change-ID prefixes and `shortest_unique_prefix_len > 12` when a
    //    truncated index contains two change IDs sharing 14 hex chars.
    let ch_pair_a_b: [u8; 16] = [
        0xca, 0xfe, 0x01, 0x23, 0x45, 0x67, 0x89, 0xa0, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77,
        0x88,
    ];
    let ch_pair_b_b: [u8; 16] = [
        0xca, 0xfe, 0x01, 0x23, 0x45, 0x67, 0x89, 0xb0, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77,
        0x88,
    ];
    let ch_other_b: [u8; 16] = [
        0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
        0x08,
    ];
    let ch_pair_a = ChangeId::from_bytes(&ch_pair_a_b);
    let ch_other = ChangeId::from_bytes(&ch_other_b);

    let p_anc_b = make_commit_id_u32(300);
    let p_a_b = make_commit_id_u32(301);
    let p_b_b = make_commit_id_u32(302);
    let p_other_b = make_commit_id_u32(303);
    for (cid, chid, parents, gen_num) in [
        (
            &p_anc_b,
            make_change_id_u32(300),
            vec![root_b.clone()],
            1u64,
        ),
        (&p_a_b, ch_pair_a_b.to_vec(), vec![p_anc_b.clone()], 10),
        (&p_b_b, ch_pair_b_b.to_vec(), vec![p_anc_b.clone()], 10),
        (&p_other_b, ch_other_b.to_vec(), vec![p_anc_b.clone()], 10),
    ] {
        meta.put_commit(
            "div-proj",
            cid,
            &synthetic_proto_commit(cid, &chid, parents),
            gen_num,
        )
        .await
        .unwrap();
    }
    let p_a = CommitId::from_bytes(&p_a_b);
    let p_b = CommitId::from_bytes(&p_b_b);
    let p_other = CommitId::from_bytes(&p_other_b);

    // `max_commits = 3` indexes the 3 gen-10 heads and truncates `p_anc`.
    let trunc_cid_idx = ServerChangeIdIndex::with_max_commits(
        base_idx.clone(),
        &[p_a.clone(), p_b.clone(), p_other],
        3,
    );
    assert_eq!(
        trunc_cid_idx
            .resolve_prefix(&HexPrefix::try_from_hex("cafe").unwrap())
            .await
            .unwrap(),
        PrefixResolution::AmbiguousMatch
    );
    assert_eq!(
        trunc_cid_idx
            .resolve_prefix(&HexPrefix::try_from_hex("cafe0123456789").unwrap())
            .await
            .unwrap(),
        PrefixResolution::AmbiguousMatch
    );
    match trunc_cid_idx
        .resolve_prefix(&HexPrefix::try_from_hex("cafe0123456789a").unwrap())
        .await
        .unwrap()
    {
        PrefixResolution::SingleMatch(targets) => {
            assert_eq!(
                targets
                    .visible_with_offsets()
                    .map(|(_, cid)| cid.clone())
                    .collect::<Vec<_>>(),
                vec![p_a]
            );
        }
        other => panic!("expected SingleMatch for odd-length prefix a, got {other:?}"),
    }
    match trunc_cid_idx
        .resolve_prefix(&HexPrefix::try_from_hex("cafe0123456789b").unwrap())
        .await
        .unwrap()
    {
        PrefixResolution::SingleMatch(targets) => {
            assert_eq!(
                targets
                    .visible_with_offsets()
                    .map(|(_, cid)| cid.clone())
                    .collect::<Vec<_>>(),
                vec![p_b]
            );
        }
        other => panic!("expected SingleMatch for odd-length prefix b, got {other:?}"),
    }
    assert_eq!(
        trunc_cid_idx
            .resolve_prefix(&HexPrefix::try_from_hex("cafe0123456789c").unwrap())
            .await
            .unwrap(),
        PrefixResolution::NoMatch
    );
    assert_eq!(
        trunc_cid_idx
            .shortest_unique_prefix_len(&ch_pair_a)
            .await
            .unwrap(),
        15,
        "truncated index with 14-char shared prefix must preserve shortest_unique_prefix_len > 12"
    );
    assert_eq!(
        trunc_cid_idx
            .shortest_unique_prefix_len(&ch_other)
            .await
            .unwrap(),
        12,
        "truncated index must still clamp unique shorter prefixes up to 12"
    );

    // 3. Raising `max_walk_commits` via `with_index_walk_budget` raises the prefetch ceiling so
    //    4,050 stale gen-1 heads do not truncate an active gen-120 `main` branch after 45 hops.
    let mut main_parent = root_b.clone();
    let mut main_tip = None;
    let mut main_gen_20_ch = None;
    let mut main_gen_20_cid = None;
    for g in 1..=120u32 {
        let seq = 50_000 + g;
        let cid = make_commit_id_u32(seq);
        let chid = make_change_id_u32(seq);
        meta.put_commit(
            "div-proj",
            &cid,
            &synthetic_proto_commit(&cid, &chid, vec![main_parent]),
            u64::from(g),
        )
        .await
        .unwrap();
        if g == 20 {
            main_gen_20_cid = Some(CommitId::from_bytes(&cid));
            main_gen_20_ch = Some(ChangeId::from_bytes(&chid));
        }
        if g == 120 {
            main_tip = Some(CommitId::from_bytes(&cid));
        }
        main_parent = cid;
    }
    let mut many_heads = Vec::with_capacity(4_051);
    many_heads.push(main_tip.unwrap());
    for i in 0..4_050u32 {
        let seq = 60_000 + i;
        let cid = make_commit_id_u32(seq);
        let chid = make_change_id_u32(seq);
        meta.put_commit(
            "div-proj",
            &cid,
            &synthetic_proto_commit(&cid, &chid, vec![root_b.clone()]),
            1,
        )
        .await
        .unwrap();
        many_heads.push(CommitId::from_bytes(&cid));
    }

    let raised_budget = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 5_000,
        max_total_walk_visits: 10_000,
    });
    let expected_cid = main_gen_20_cid.unwrap();
    let expected_ch = main_gen_20_ch.unwrap();
    with_index_walk_budget(raised_budget, async {
        let big_cid_idx = base_idx.change_id_index(&mut many_heads.iter()).unwrap();
        match big_cid_idx
            .resolve_prefix(&HexPrefix::from_id(&expected_ch))
            .await
            .unwrap()
        {
            PrefixResolution::SingleMatch(targets) => {
                assert!(
                    targets
                        .visible_with_offsets()
                        .any(|(_, id)| id == &expected_cid),
                    "active main commit 100 hops back must be indexed when max_walk_commits is raised"
                );
            }
            other => panic!("expected SingleMatch for main gen 20, got {other:?}"),
        }
    })
    .await;
}

#[tokio::test]
async fn test_composite_put_commit_generation_merge_in_isolation_and_sparse_batching() {
    let counting_meta = Arc::new(CountingMetadataStore::new());
    let store = Arc::new(CompositeStore::with_config(
        counting_meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            validate_dependencies: false,
            ..Default::default()
        },
    ));
    store
        .register_repo_in_project("iso-repo-a", Some("iso-proj-a"), None)
        .await
        .unwrap();
    store
        .register_repo_in_project("iso-repo-b", Some("iso-proj-a"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();

    // 1. `CompositeStore::put_commit` generation assignment across root, finite, missing, and
    //    sentinel/overflow-edge parents (`validate_dependencies == false`).
    let root_child_b = make_commit_id_u32(1);
    store
        .put_commit(
            "iso-repo-a",
            &root_child_b,
            &synthetic_proto_commit(&root_child_b, &make_change_id_u32(1), vec![root_b.clone()]),
        )
        .await
        .unwrap();
    assert_eq!(
        counting_meta
            .get_commit_generation("iso-proj-a", &root_child_b)
            .await
            .unwrap(),
        Some(1)
    );

    let finite5_b = make_commit_id_u32(2);
    counting_meta
        .put_commit(
            "iso-proj-a",
            &finite5_b,
            &synthetic_proto_commit(&finite5_b, &make_change_id_u32(2), vec![root_b.clone()]),
            5,
        )
        .await
        .unwrap();
    let child6_b = make_commit_id_u32(3);
    store
        .put_commit(
            "iso-repo-a",
            &child6_b,
            &synthetic_proto_commit(&child6_b, &make_change_id_u32(3), vec![finite5_b]),
        )
        .await
        .unwrap();
    assert_eq!(
        counting_meta
            .get_commit_generation("iso-proj-a", &child6_b)
            .await
            .unwrap(),
        Some(6)
    );

    let missing_parent_b = make_commit_id_u32(999);
    let orphan_parent_child_b = make_commit_id_u32(4);
    store
        .put_commit(
            "iso-repo-a",
            &orphan_parent_child_b,
            &synthetic_proto_commit(
                &orphan_parent_child_b,
                &make_change_id_u32(4),
                vec![missing_parent_b],
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        counting_meta
            .get_commit_generation("iso-proj-a", &orphan_parent_child_b)
            .await
            .unwrap(),
        Some(0),
        "put_commit with missing parent (validate_dependencies=false) must store generation 0"
    );

    let sentinel_max_b = make_commit_id_u32(5);
    counting_meta
        .put_commit(
            "iso-proj-a",
            &sentinel_max_b,
            &synthetic_proto_commit(
                &sentinel_max_b,
                &make_change_id_u32(5),
                vec![root_b.clone()],
            ),
            i64::MAX as u64,
        )
        .await
        .unwrap();
    let child_of_max_b = make_commit_id_u32(6);
    store
        .put_commit(
            "iso-repo-a",
            &child_of_max_b,
            &synthetic_proto_commit(
                &child_of_max_b,
                &make_change_id_u32(6),
                vec![sentinel_max_b],
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        counting_meta
            .get_commit_generation("iso-proj-a", &child_of_max_b)
            .await
            .unwrap(),
        Some(0),
        "put_commit with i64::MAX parent must normalize child generation to 0"
    );

    // 2. `ServerMutableIndex::merge_in` rejects mismatched `repo_id` and mismatched `project_id`.
    let jj_store_b = make_jj_store(&store, "iso-repo-b", "iso-proj-a");
    let idx_a = ServerIndex::with_project_id(
        store.clone(),
        "iso-repo-a".to_string(),
        "iso-proj-a".to_string(),
    );
    let idx_b = ServerIndex::with_project_id(
        store.clone(),
        "iso-repo-b".to_string(),
        "iso-proj-a".to_string(),
    );
    let mut mut_b = ServerMutableIndex::from_readonly(&idx_b);
    let foreign_cid = CommitId::from_bytes(&make_commit_id_u32(70));
    mut_b
        .add_commit(&make_fake_commit(
            &jj_store_b,
            foreign_cid.clone(),
            ChangeId::from_bytes(&make_change_id_u32(70)),
            vec![root_commit_id()],
            "foreign repo commit\n".to_string(),
        ))
        .await
        .unwrap();
    let ro_b_with_overlay = mut_b.into_readonly().unwrap();

    let mut mut_a = ServerMutableIndex::from_readonly(&idx_a);
    let repo_err = mut_a.merge_in(&idx_b).unwrap_err();
    assert!(
        repo_err
            .to_string()
            .contains("cannot merge ServerIndex for repo"),
        "expected repo mismatch error even on empty overlay, got {repo_err}"
    );
    let repo_overlay_err = mut_a.merge_in(&ro_b_with_overlay).unwrap_err();
    assert!(
        repo_overlay_err
            .to_string()
            .contains("cannot merge ServerIndex for repo"),
        "expected repo mismatch error, got {repo_overlay_err}"
    );
    assert!(!mut_a.has_id(&foreign_cid).await.unwrap());

    let idx_a_other_proj = ServerIndex::with_project_id(
        store.clone(),
        "iso-repo-a".to_string(),
        "iso-proj-other".to_string(),
    );
    let proj_err = mut_a.merge_in(&idx_a_other_proj).unwrap_err();
    assert!(
        proj_err
            .to_string()
            .contains("cannot merge ServerIndex for project"),
        "expected project mismatch error, got {proj_err}"
    );

    // 3. `commit_nodes_batch_chunked` filters cache hits before chunking misses so 10 sparse
    //    misses across 100 IDs issue a single store batch read.
    let mut hundred_ids = Vec::with_capacity(100);
    for i in 1_000..1_100u32 {
        let cid = make_commit_id_u32(i);
        counting_meta
            .put_commit(
                "iso-proj-a",
                &cid,
                &synthetic_proto_commit(&cid, &make_change_id_u32(i), vec![root_b.clone()]),
                1,
            )
            .await
            .unwrap();
        hundred_ids.push(CommitId::from_bytes(&cid));
    }
    let cached_subset: Vec<CommitId> = hundred_ids
        .iter()
        .enumerate()
        .filter(|(idx, _)| idx % 10 != 0)
        .map(|(_, cid)| cid.clone())
        .collect();
    idx_a
        .commit_nodes_batch_chunked(&cached_subset)
        .await
        .unwrap();
    counting_meta.reset_commit_reads();
    let all_nodes = idx_a
        .commit_nodes_batch_chunked(&hundred_ids)
        .await
        .unwrap();
    assert_eq!(all_nodes.len(), 100);
    assert_eq!(
        counting_meta.commit_reads(),
        1,
        "10 sparse cache misses across 100 IDs must be coalesced into 1 batch store read"
    );
    assert_eq!(counting_meta.max_batch_size(), 10);

    // 4. `CommitOverlay::push_compacted_layer` compacts when `top.len() > pending.len()`.
    let jj_store_a = make_jj_store(&store, "iso-repo-a", "iso-proj-a");
    let mut mut_top = ServerMutableIndex::from_readonly(&idx_a);
    for i in 2_000..2_003u32 {
        mut_top
            .add_commit(&make_fake_commit(
                &jj_store_a,
                CommitId::from_bytes(&make_commit_id_u32(i)),
                ChangeId::from_bytes(&make_change_id_u32(i)),
                vec![root_commit_id()],
                format!("top {i}\n"),
            ))
            .await
            .unwrap();
    }
    let ro_top = mut_top.into_readonly().unwrap();
    assert_eq!(ro_top.overlay_len(), 3);
    assert_eq!(ro_top.overlay_layer_count(), 1);
    let mut mut_pending = ServerMutableIndex::from_readonly(&ro_top);
    for i in 2_003..2_005u32 {
        mut_pending
            .add_commit(&make_fake_commit(
                &jj_store_a,
                CommitId::from_bytes(&make_commit_id_u32(i)),
                ChangeId::from_bytes(&make_change_id_u32(i)),
                vec![root_commit_id()],
                format!("pending {i}\n"),
            ))
            .await
            .unwrap();
    }
    let ro_merged = mut_pending.into_readonly().unwrap();
    assert_eq!(ro_merged.overlay_len(), 5);
    assert_eq!(
        ro_merged.overlay_layer_count(),
        1,
        "top(3) + pending(2) has 3 < 2*2 and must compact into 1 layer"
    );
    for i in 2_000..2_005u32 {
        assert!(
            ro_merged
                .has_id(&CommitId::from_bytes(&make_commit_id_u32(i)))
                .await
                .unwrap()
        );
    }
}
