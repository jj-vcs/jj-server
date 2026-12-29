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
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use futures::{StreamExt as _, TryStreamExt as _};
use jj_lib::backend::{ChangeId, CommitId, MillisSinceEpoch, Signature, Timestamp, TreeValue};
use jj_lib::commit::Commit as JjCommit;
use jj_lib::config::{ConfigLayer, ConfigSource, StackedConfig};
use jj_lib::default_index::DefaultIndexStore;
use jj_lib::fileset::FilesetExpression;
use jj_lib::graph::{GraphEdge, GraphNode};
use jj_lib::index::{ChangeIdIndex as _, Index as _};
use jj_lib::index_store::IndexStore as _;
use jj_lib::merge::Merge;
use jj_lib::merged_tree::MergedTree;
use jj_lib::merged_tree_builder::MergedTreeBuilder;
use jj_lib::object_id::{HexPrefix, ObjectId as _, PrefixResolution};
use jj_lib::repo::{ReadonlyRepo, Repo as _, RepoLoader};
use jj_lib::revset::{
    DiffMatchSide, GENERATION_RANGE_FULL, PARENTS_RANGE_FULL, ResolvedExpression,
    ResolvedPredicateExpression, RevsetAliasesMap, RevsetDiagnostics, RevsetEvaluationError,
    RevsetExtensions, RevsetFilterExtension, RevsetFilterPredicate, RevsetParseContext,
    RevsetWorkspaceContext, SymbolResolver, SymbolResolverExtension, parse,
};
use jj_lib::settings::UserSettings;
use jj_lib::signing_factory::signer_from_settings;
use jj_lib::str_util::{StringExpression, StringPattern};
use jj_lib::ui_path::RepoPathUiConverter;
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

#[derive(Debug)]
struct SuffixDescriptionExtension(String);

impl RevsetFilterExtension for SuffixDescriptionExtension {
    fn matches_commit(&self, commit: &JjCommit) -> bool {
        commit.description().trim_end().ends_with(&self.0)
    }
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

pub(super) type BatchGate = (
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);

pub(crate) struct CountingMetadataStore {
    inner: MemoryMetadataStore,
    commit_reads: AtomicUsize,
    single_commit_reads: AtomicUsize,
    batch_commit_reads: AtomicUsize,
    max_batch_size: AtomicUsize,
    fail_batch_with_deadline: AtomicBool,
    fail_next_batches: AtomicUsize,
    panic_next_batch: AtomicBool,
    batch_delay: Mutex<Option<Duration>>,
    generation_overrides: Mutex<HashMap<Vec<u8>, u64>>,
    commit_fetch_counts: Mutex<HashMap<Vec<u8>, usize>>,
    batch_gate: Mutex<Option<BatchGate>>,
}

impl CountingMetadataStore {
    pub(crate) fn new() -> Self {
        Self {
            inner: MemoryMetadataStore::new(),
            commit_reads: AtomicUsize::new(0),
            single_commit_reads: AtomicUsize::new(0),
            batch_commit_reads: AtomicUsize::new(0),
            max_batch_size: AtomicUsize::new(0),
            fail_batch_with_deadline: AtomicBool::new(false),
            fail_next_batches: AtomicUsize::new(0),
            panic_next_batch: AtomicBool::new(false),
            batch_delay: Mutex::new(None),
            generation_overrides: Mutex::new(HashMap::new()),
            commit_fetch_counts: Mutex::new(HashMap::new()),
            batch_gate: Mutex::new(None),
        }
    }

    fn set_generation_override(&self, commit_id: Vec<u8>, generation: u64) {
        self.generation_overrides
            .lock()
            .unwrap()
            .insert(commit_id, generation);
    }

    pub(super) fn set_batch_gate(&self, gate: BatchGate) {
        *self.batch_gate.lock().unwrap() = Some(gate);
    }

    pub(crate) fn reset_commit_reads(&self) {
        self.commit_reads.store(0, Ordering::SeqCst);
        self.single_commit_reads.store(0, Ordering::SeqCst);
        self.batch_commit_reads.store(0, Ordering::SeqCst);
        self.max_batch_size.store(0, Ordering::SeqCst);
        self.commit_fetch_counts.lock().unwrap().clear();
    }

    fn commit_fetch_count(&self, commit_id: &[u8]) -> usize {
        self.commit_fetch_counts
            .lock()
            .unwrap()
            .get(commit_id)
            .copied()
            .unwrap_or(0)
    }

    pub(crate) fn commit_reads(&self) -> usize {
        self.commit_reads.load(Ordering::SeqCst)
    }

    pub(crate) fn single_commit_reads(&self) -> usize {
        self.single_commit_reads.load(Ordering::SeqCst)
    }

    pub(crate) fn batch_commit_reads(&self) -> usize {
        self.batch_commit_reads.load(Ordering::SeqCst)
    }

    pub(crate) fn max_batch_size(&self) -> usize {
        self.max_batch_size.load(Ordering::SeqCst)
    }

    pub(super) fn set_fail_batch_with_deadline(&self, fail: bool) {
        self.fail_batch_with_deadline.store(fail, Ordering::SeqCst);
    }

    pub(super) fn set_fail_next_batches(&self, count: usize) {
        self.fail_next_batches.store(count, Ordering::SeqCst);
    }

    pub(super) fn set_panic_next_batch(&self, should_panic: bool) {
        self.panic_next_batch.store(should_panic, Ordering::SeqCst);
    }

    pub(super) fn set_batch_delay(&self, delay: Option<Duration>) {
        *self.batch_delay.lock().unwrap() = delay;
    }
}

#[async_trait]
impl MetadataStore for CountingMetadataStore {
    fn backend_name(&self) -> &'static str {
        "counting_memory"
    }
    async fn ping(&self) -> StoreResult<()> {
        self.inner.ping().await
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
        self.single_commit_reads.fetch_add(1, Ordering::SeqCst);
        *self
            .commit_fetch_counts
            .lock()
            .unwrap()
            .entry(commit_id.to_vec())
            .or_insert(0) += 1;
        self.inner.get_commit(project_id, commit_id).await
    }
    async fn get_commit_generation(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> StoreResult<Option<u64>> {
        self.commit_reads.fetch_add(1, Ordering::SeqCst);
        self.single_commit_reads.fetch_add(1, Ordering::SeqCst);
        *self
            .commit_fetch_counts
            .lock()
            .unwrap()
            .entry(commit_id.to_vec())
            .or_insert(0) += 1;
        let generation = self
            .inner
            .get_commit_generation(project_id, commit_id)
            .await?;
        let override_gen = self
            .generation_overrides
            .lock()
            .unwrap()
            .get(commit_id)
            .copied();
        Ok(generation.map(|g| override_gen.unwrap_or(g)))
    }
    async fn get_commit_with_generation(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> StoreResult<Option<(ProtoCommit, u64)>> {
        self.commit_reads.fetch_add(1, Ordering::SeqCst);
        self.single_commit_reads.fetch_add(1, Ordering::SeqCst);
        *self
            .commit_fetch_counts
            .lock()
            .unwrap()
            .entry(commit_id.to_vec())
            .or_insert(0) += 1;
        let row = self
            .inner
            .get_commit_with_generation(project_id, commit_id)
            .await?;
        let override_gen = self
            .generation_overrides
            .lock()
            .unwrap()
            .get(commit_id)
            .copied();
        Ok(row.map(|(c, g)| (c, override_gen.unwrap_or(g))))
    }
    async fn get_commits_with_generations_batch(
        &self,
        project_id: &str,
        commit_ids: &[Vec<u8>],
    ) -> StoreResult<HashMap<Vec<u8>, (ProtoCommit, u64)>> {
        self.commit_reads.fetch_add(1, Ordering::SeqCst);
        self.batch_commit_reads.fetch_add(1, Ordering::SeqCst);
        self.max_batch_size
            .fetch_max(commit_ids.len(), Ordering::SeqCst);
        {
            let mut counts = self.commit_fetch_counts.lock().unwrap();
            for cid in commit_ids {
                *counts.entry(cid.clone()).or_insert(0) += 1;
            }
        }
        if self.fail_batch_with_deadline.load(Ordering::SeqCst) {
            return Err(StoreError::DeadlineExceeded(
                "injected deadline exceeded in batch read".to_string(),
            ));
        }
        let gate = self.batch_gate.lock().unwrap().take();
        if let Some((entered_tx, release_rx)) = gate {
            let _ = entered_tx.send(());
            let _ = release_rx.await;
        }
        let delay = *self.batch_delay.lock().unwrap();
        if let Some(d) = delay {
            tokio::time::sleep(d).await;
        }
        if self.panic_next_batch.swap(false, Ordering::SeqCst) {
            panic!("injected metadata store batch panic");
        }
        let mut remaining_fails = self.fail_next_batches.load(Ordering::SeqCst);
        while remaining_fails > 0 {
            match self.fail_next_batches.compare_exchange(
                remaining_fails,
                remaining_fails - 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => {
                    return Err(StoreError::Unavailable(
                        "injected transient batch error".to_string(),
                    ));
                }
                Err(actual) => remaining_fails = actual,
            }
        }
        let mut rows = self
            .inner
            .get_commits_with_generations_batch(project_id, commit_ids)
            .await?;
        let overrides = self.generation_overrides.lock().unwrap();
        if !overrides.is_empty() {
            for (cid, (_, g)) in &mut rows {
                if let Some(&override_gen) = overrides.get(cid) {
                    *g = override_gen;
                }
            }
        }
        Ok(rows)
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
    ) -> StoreResult<crate::store::HeadsUpdate> {
        self.inner.update_op_heads(repo_id, old_ids, new_id).await
    }
    async fn update_op_heads_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        old_head_ids: &[Vec<u8>],
        new_head_id: &[u8],
        require_op_exists: bool,
    ) -> StoreResult<crate::store::HeadsUpdate> {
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
    ) -> StoreResult<crate::store::HeadsUpdate> {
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
    ) -> StoreResult<crate::store::HeadsUpdate> {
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
        receipt: Option<&crate::store::RequestReceipt>,
    ) -> StoreResult<crate::store::Receipted<()>> {
        self.inner
            .put_workspace_cas_for_project(
                expected_project_id,
                workspace,
                expected_operation_id,
                require_operation_exists,
                receipt,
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
        receipt: Option<&crate::store::RequestReceipt>,
    ) -> StoreResult<crate::store::Receipted<bool>> {
        self.inner
            .delete_workspace_for_project(repo_id, expected_project_id, workspace_name, receipt)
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
            ..IndexWalkLimits::default()
        }),
    ));

    // 5 sequential RPC scopes, each walking all 20 commits (100 total > 25 per-RPC limit
    // and > 5 embedded).
    for rpc in 0..5 {
        let rpc_budget = IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 25,
            max_total_walk_visits: 25,
            ..IndexWalkLimits::default()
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
        ..IndexWalkLimits::default()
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
    let snap = mut_orphan.snapshot();
    let (heads, monotonic) = snap
        .heads_with_monotonicity(
            &snap.active_budget(),
            &mut [&orphan_id, &child_id].into_iter(),
        )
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
        idx.heads_with_monotonicity(&idx.active_budget(), &mut [&b3, &d3].into_iter())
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
        idx.heads_with_monotonicity(&idx.active_budget(), &mut [&z4, &x4, &y4].into_iter())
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
        .heads_with_monotonicity(
            &uncached_idx.active_budget(),
            &mut [&b_b_id, &d_b_id].into_iter(),
        )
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
            ..IndexWalkLimits::default()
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
            ..IndexWalkLimits::default()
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
            ..IndexWalkLimits::default()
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
            ..IndexWalkLimits::default()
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
        ..IndexWalkLimits::default()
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

    let rs = idx
        .evaluate_revset(&ResolvedExpression::Commits(vec![root.clone()]), &jj_store)
        .unwrap();
    assert!(!rs.is_empty().await.unwrap());
    assert_eq!(rs.count_estimate().await.unwrap(), (1, Some(1)));
    assert_eq!(collect_revset_ids(rs.as_ref()).await.unwrap(), vec![root]);

    assert!(EmptyRevset.is_empty().await.unwrap());
    assert_eq!(EmptyRevset.count_estimate().await.unwrap(), (0, Some(0)));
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
            ..IndexWalkLimits::default()
        }),
    );
    counting_meta.reset_commit_reads();
    let (heads, monotonic) = idx
        .heads_with_monotonicity(&idx.active_budget(), &mut depth2_heads.iter())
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
    let mut stale_heads = Vec::with_capacity(64);
    let mut stale_head_changes = Vec::with_capacity(64);
    let mut stale_depth9_changes = Vec::with_capacity(64);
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
            if step == 9 {
                stale_depth9_changes.push(ChangeId::from_bytes(&chid));
            }
            if step == 10 {
                let head_id = CommitId::from_bytes(&cid);
                all_heads.push(head_id.clone());
                stale_heads.push(head_id);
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

    // Phase A reserves 25% (20 commits: `main@500` + 19 heads) for head-first draft priority,
    // while Phase B protects the remaining 75% (60 commits: `main` gen 499 down to gen 440)
    // via generation-band batching so stale gen-10 branches cannot displace `main` in lockstep.
    for &(idx_pos, expected_gen) in &[(499usize, 500u32), (459, 460), (439, 440)] {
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
                    "main commit at gen {expected_gen} must resolve in stratified 80-commit window"
                );
            }
            other => {
                panic!("expected SingleMatch for main gen {expected_gen}, got {other:?}")
            }
        }
    }
    // None of the 64 stale branches' gen-9 ancestors may displace `main`'s Phase B band,
    // and stale heads beyond the 25% Phase A reserve remain unindexed.
    for stale_anc in [&stale_depth9_changes[0], &stale_depth9_changes[63]] {
        assert_eq!(
            band_cid_idx
                .resolve_prefix(&HexPrefix::from_id(stale_anc))
                .await
                .unwrap(),
            PrefixResolution::NoMatch,
            "stale gen-9 branch ancestors must not displace main's Phase B generation band"
        );
    }
    let mut indexed_stale_heads = 0usize;
    for stale_ch in &stale_head_changes {
        if matches!(
            band_cid_idx
                .resolve_prefix(&HexPrefix::from_id(stale_ch))
                .await
                .unwrap(),
            PrefixResolution::SingleMatch(_)
        ) {
            indexed_stale_heads += 1;
        }
    }
    assert_eq!(
        indexed_stale_heads, 19,
        "Phase A reserve (20) must index main tip + 19 stale heads, leaving 60 slots for main"
    );

    // When `immutable_heads` marks the 64 stale heads as immutable, Phase A skips them and
    // Phase B indexes all 80 newest commits on `main` (gen 500 down to gen 421).
    let imm_band_idx = ServerChangeIdIndex::with_max_commits_and_immutable_heads(
        idx.clone(),
        &all_heads,
        &stale_heads,
        80,
    );
    for &(idx_pos, expected_gen) in &[(499usize, 500u32), (459, 460), (420, 421)] {
        let (expected_cid, ch) = &main_commits[idx_pos];
        match imm_band_idx
            .resolve_prefix(&HexPrefix::from_id(ch))
            .await
            .unwrap()
        {
            PrefixResolution::SingleMatch(targets) => {
                assert!(
                    targets
                        .visible_with_offsets()
                        .any(|(_, id)| id == expected_cid),
                    "main commit at gen {expected_gen} must resolve when stale heads are immutable"
                );
            }
            other => {
                panic!("expected SingleMatch for main gen {expected_gen}, got {other:?}")
            }
        }
    }
    for stale_ch in [&stale_head_changes[0], &stale_head_changes[63]] {
        assert_eq!(
            imm_band_idx
                .resolve_prefix(&HexPrefix::from_id(stale_ch))
                .await
                .unwrap(),
            PrefixResolution::NoMatch,
            "immutable stale gen-10 head must not displace main's top 80 commits"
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
            ..IndexWalkLimits::default()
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
            ..IndexWalkLimits::default()
        }),
    );

    // 1. Fast-forward `heads(&[parent, child])` on a 30-deep legacy chain terminates in 1 wave.
    let (ff_heads, mono) = idx
        .heads_with_monotonicity(
            &idx.active_budget(),
            &mut [&chain[28], &chain[29]].into_iter(),
        )
        .await
        .unwrap();
    assert_eq!(ff_heads, vec![chain[29].clone()]);
    assert!(!mono);

    // 2. 1-hop fork `heads(&[branch_a, branch_b])` converges on `chain[28]` without walking tail.
    let mut expected_ab = vec![branch_a.clone(), branch_b.clone()];
    expected_ab.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    let (fork_heads, mono) = idx
        .heads_with_monotonicity(
            &idx.active_budget(),
            &mut [&branch_a, &branch_b].into_iter(),
        )
        .await
        .unwrap();
    assert_eq!(fork_heads, expected_ab);
    assert!(!mono);

    // 3. Asymmetric 2-hop vs 1-hop fork `heads(&[branch_a2, branch_b])` also terminates early.
    let mut expected_a2b = vec![branch_a2.clone(), branch_b.clone()];
    expected_a2b.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    let (asym_heads, mono) = idx
        .heads_with_monotonicity(
            &idx.active_budget(),
            &mut [&branch_a2, &branch_b].into_iter(),
        )
        .await
        .unwrap();
    assert_eq!(asym_heads, expected_a2b);
    assert!(!mono);

    // 4. `root_reached` keeps walking a single-node wave to eliminate `near_a`.
    let (near_heads, mono) = idx
        .heads_with_monotonicity(&idx.active_budget(), &mut [&near_a, &near_b].into_iter())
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

    let expected_cid = main_gen_20_cid.unwrap();
    let expected_ch = main_gen_20_ch.unwrap();

    // First populate `change_id_cache` under default `max_walk_commits` (4,096), where queued
    // stale heads truncate the walk before reaching gen 20. Raising `max_walk_commits` afterward
    // on the same cached `ServerIndex` must bypass that truncated entry and index gen 20.
    let default_cid_idx = base_idx.change_id_index(&mut many_heads.iter()).unwrap();
    assert_eq!(
        default_cid_idx
            .resolve_prefix(&HexPrefix::from_id(&expected_ch))
            .await
            .unwrap(),
        PrefixResolution::NoMatch,
        "default 4,096 prefetch ceiling truncates gen 20 behind 4,050 stale heads"
    );

    let raised_budget = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 5_000,
        max_total_walk_visits: 10_000,
        ..IndexWalkLimits::default()
    });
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

async fn write_tree(store: &Arc<JjStore>, files: &[(&str, &str)]) -> jj_lib::backend::TreeId {
    let mut builder = MergedTreeBuilder::new(MergedTree::resolved(
        store.clone(),
        store.empty_tree_id().clone(),
    ));
    for &(path_str, content) in files {
        let path = RepoPathBuf::from_internal_string(path_str).unwrap();
        let file_id = store
            .write_file(&path, &mut content.as_bytes())
            .await
            .unwrap();
        builder.set_or_remove(
            path,
            Some(TreeValue::File {
                id: file_id,
                executable: false,
                copy_id: jj_lib::backend::CopyId::placeholder(),
            }),
        );
    }
    builder
        .write_tree()
        .await
        .unwrap()
        .tree_ids()
        .as_resolved()
        .unwrap()
        .clone()
}

async fn eval_revset_str(repo: &ReadonlyRepo, revset_str: &str) -> Result<Box<dyn Revset>, String> {
    eval_revset_str_with_email(repo, revset_str, "test@example.com").await
}

async fn eval_revset_str_with_email(
    repo: &ReadonlyRepo,
    revset_str: &str,
    user_email: &str,
) -> Result<Box<dyn Revset>, String> {
    eval_revset_in_repo_with_email(repo, revset_str, user_email).await
}

async fn eval_revset_in_repo(
    repo: &dyn jj_lib::repo::Repo,
    revset_str: &str,
) -> Result<Box<dyn Revset>, String> {
    eval_revset_in_repo_with_email(repo, revset_str, "test@example.com").await
}

async fn eval_revset_in_repo_with_email(
    repo: &dyn jj_lib::repo::Repo,
    revset_str: &str,
    user_email: &str,
) -> Result<Box<dyn Revset>, String> {
    let aliases_map = RevsetAliasesMap::new();
    let path_converter = RepoPathUiConverter::Fs {
        cwd: std::path::PathBuf::from("/"),
        base: std::path::PathBuf::from("/"),
    };
    let ws_ctx = RevsetWorkspaceContext {
        path_converter: &path_converter,
        workspace_name: jj_lib::ref_name::WorkspaceName::DEFAULT,
    };
    let fileset_aliases_map = jj_lib::fileset::FilesetAliasesMap::new();
    let extensions = RevsetExtensions::new();
    let current_time = jiff::Timestamp::from_millisecond(1_704_500_000_000)
        .unwrap()
        .to_zoned_datetime(jiff::tz::TimeZone::UTC);
    let context = RevsetParseContext {
        aliases_map: &aliases_map,
        local_variables: HashMap::new(),
        user_email,
        current_time,
        default_ignored_remote: None,
        fileset_aliases_map: &fileset_aliases_map,
        extensions: &extensions,
        workspace: Some(ws_ctx),
    };
    let mut diagnostics = RevsetDiagnostics::new();
    let user_expr =
        parse(&mut diagnostics, revset_str, &context).map_err(|e| format!("parse error: {e}"))?;
    let symbol_resolver = SymbolResolver::new(repo, &[] as &[Box<dyn SymbolResolverExtension>]);
    let resolved = user_expr
        .resolve_user_expression(repo, &symbol_resolver)
        .await
        .map_err(|e| format!("resolve error: {e}"))?;
    resolved.evaluate().map_err(|e| format!("eval error: {e}"))
}

async fn assert_valid_reverse_topo(index: &dyn Index, order: &[CommitId], label: &str) {
    let pos: HashMap<CommitId, usize> = order
        .iter()
        .enumerate()
        .map(|(i, id)| (id.clone(), i))
        .collect();
    assert_eq!(pos.len(), order.len(), "{label}: duplicate commits emitted");
    for (i, a) in order.iter().enumerate() {
        for (j, b) in order.iter().enumerate() {
            if i < j {
                assert!(
                    !index.is_ancestor(a, b).await.unwrap(),
                    "{label}: ancestor {} emitted at {i} before descendant {} at {j}",
                    a.hex(),
                    b.hex()
                );
            }
        }
    }
}

async fn collect_revset_ids(revset: &dyn Revset) -> Result<Vec<CommitId>, RevsetEvaluationError> {
    revset.stream().try_collect().await
}

/// Evaluates a `DefaultIndexStore` oracle revset without Tokio's cooperative scheduling budget:
/// `jj-default-index` wraps async `Backend::read_file` streams inside synchronous
/// `pollster::block_on`, which livelocks if Tokio's 128-poll coop budget exhausts inside
/// `mpsc::Receiver::poll_recv`. `ServerIndex` is purely async and always runs constrained.
async fn collect_default_revset_ids(
    revset: &dyn Revset,
) -> Result<Vec<CommitId>, RevsetEvaluationError> {
    tokio::task::unconstrained(collect_revset_ids(revset)).await
}

/// Spends the rest of the current task's Tokio coop budget without yielding, so the next
/// budgeted Tokio operation in the same poll returns `Pending`. Calling the
/// `DefaultIndexStore` oracle right after this makes a constrained `pollster::block_on` spin
/// forever, so an oracle call that is not fully inside `unconstrained` hangs on every run
/// instead of only when the budget happens to run out. Must not be called inside
/// `unconstrained`, where the budget never runs out.
async fn exhaust_coop_budget() {
    // A task starts each poll with a budget of 128; the bound only guards against a loop that
    // never ends.
    for _ in 0..1024 {
        if !tokio::task::coop::has_budget_remaining() {
            break;
        }
        tokio::task::coop::consume_budget().await;
    }
    assert!(!tokio::task::coop::has_budget_remaining());
}

/// Builds a rich DAG with linear chains, diamonds, 3-parent octopus merges, forks,
/// conflicted trees, divergent change IDs, varied authors/timestamps/files/diffs, and
/// signed commits, then verifies 100% differential parity between `ServerIndex` and
/// `DefaultIndexStore` over the exact same `CompositeStore` and `Operation`.
///
/// Uses `multi_thread` because `DefaultIndexStore` calls `pollster::block_on` around async
/// `ServerBackend::read_file` streams (which spawn a Tokio producer task); `ServerIndex` itself
/// is purely async and does not block worker threads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_differential_parity_against_default_index_store() {
    let meta = Arc::new(MemoryMetadataStore::new());
    let blobs = Arc::new(MemoryBlobStore::new());
    let composite = Arc::new(CompositeStore::new(meta, blobs));
    composite
        .register_repo_in_project("diff-repo", Some("diff-proj"), None)
        .await
        .unwrap();

    let tmp = tempfile::tempdir().unwrap();
    let settings = test_user_settings();
    let index_path = tmp.path().join("default-index");
    std::fs::create_dir_all(&index_path).unwrap();

    let default_loader = RepoLoader::new(
        settings.clone(),
        make_jj_store(&composite, "diff-repo", "diff-proj"),
        Arc::new(ServerWorkspaceStore),
        Arc::new(ServerOpStore::with_project_id(
            composite.clone(),
            "diff-repo".to_string(),
            "diff-proj".to_string(),
        )),
        Arc::new(ServerOpHeadsStore::new(
            composite.clone(),
            "diff-repo".to_string(),
        )),
        Arc::new(DefaultIndexStore::init(&index_path).unwrap()),
        Arc::new(ServerSubmoduleStore),
    );
    let default_repo = default_loader.load_at_head(None).await.unwrap();

    let mut tx = default_repo.start_transaction();
    let store = tx.repo().store().clone();
    let root_id = store.root_commit_id().clone();

    // Base commit A: adds a.txt & dir/x.txt (2024-01-01)
    let tree_a = write_tree(
        &store,
        &[("a.txt", "line1\nline2\n"), ("dir/x.txt", "base-x\n")],
    )
    .await;
    let c_a = tx
        .repo_mut()
        .new_commit(
            vec![root_id.clone()],
            MergedTree::resolved(store.clone(), tree_a.clone()),
        )
        .set_description("feat: initial base\n\nbody details\n")
        .set_author(make_sig("Alice", "alice@example.com", 1_704_067_200_000))
        .set_committer(make_sig("Alice", "alice@example.com", 1_704_067_200_000))
        .write()
        .await
        .unwrap();

    // Branch B off A: modifies a.txt (removes line2, adds beta-added) (2024-01-02)
    let tree_b = write_tree(
        &store,
        &[("a.txt", "line1\nbeta-added\n"), ("dir/x.txt", "base-x\n")],
    )
    .await;
    let c_b = tx
        .repo_mut()
        .new_commit(
            vec![c_a.id().clone()],
            MergedTree::resolved(store.clone(), tree_b.clone()),
        )
        .set_description("fix: branch b\n")
        .set_author(make_sig("Bob", "bob@example.com", 1_704_153_600_000))
        .set_committer(make_sig("Bob", "bob@example.com", 1_704_153_600_000))
        .write()
        .await
        .unwrap();

    // Branch C off A: modifies dir/x.txt (2024-01-03)
    let tree_c = write_tree(
        &store,
        &[("a.txt", "line1\nline2\n"), ("dir/x.txt", "carol-x\n")],
    )
    .await;
    let c_c = tx
        .repo_mut()
        .new_commit(
            vec![c_a.id().clone()],
            MergedTree::resolved(store.clone(), tree_c.clone()),
        )
        .set_description("docs: branch c\n")
        .set_author(make_sig("Carol", "carol@example.com", 1_704_240_000_000))
        .set_committer(make_sig("Carol", "carol@example.com", 1_704_240_000_000))
        .write()
        .await
        .unwrap();

    // Empty commit D off B (same tree as B) (2024-01-03T12:00)
    let c_d = tx
        .repo_mut()
        .new_commit(
            vec![c_b.id().clone()],
            MergedTree::resolved(store.clone(), tree_b.clone()),
        )
        .set_description("chore: empty marker\n")
        .set_author(make_sig("Alice", "alice@example.com", 1_704_283_200_000))
        .set_committer(make_sig("Alice", "alice@example.com", 1_704_283_200_000))
        .write()
        .await
        .unwrap();

    // Branch E off A: 3rd branch for octopus merge + conflict source (2024-01-04)
    let tree_e = write_tree(
        &store,
        &[
            ("a.txt", "line1\necho-conflict\n"),
            ("dir/x.txt", "base-x\n"),
        ],
    )
    .await;
    let c_e = tx
        .repo_mut()
        .new_commit(
            vec![c_a.id().clone()],
            MergedTree::resolved(store.clone(), tree_e.clone()),
        )
        .set_description("feat: branch e\n")
        .set_author(make_sig("Dave", "dave@example.com", 1_704_326_400_000))
        .set_committer(make_sig("Dave", "dave@example.com", 1_704_326_400_000))
        .write()
        .await
        .unwrap();

    // Diamond merge M1 combining D and C (2024-01-05)
    let tree_m1 = write_tree(
        &store,
        &[("a.txt", "line1\nbeta-added\n"), ("dir/x.txt", "carol-x\n")],
    )
    .await;
    let c_m1 = tx
        .repo_mut()
        .new_commit(
            vec![c_d.id().clone(), c_c.id().clone()],
            MergedTree::resolved(store.clone(), tree_m1.clone()),
        )
        .set_description("merge diamond\n")
        .set_author(make_sig("Alice", "alice@example.com", 1_704_412_800_000))
        .set_committer(make_sig("Alice", "alice@example.com", 1_704_412_800_000))
        .write()
        .await
        .unwrap();

    // 3-parent octopus merge M2 combining M1, E, and A (shortcut M2 -> A exercises any-path
    // DagRange and transitive-edge removal in stream_graph). (2024-01-06)
    let tree_m2 = write_tree(
        &store,
        &[
            ("a.txt", "line1\nbeta-added\necho-conflict\n"),
            ("dir/x.txt", "carol-x\n"),
        ],
    )
    .await;
    let c_m2 = tx
        .repo_mut()
        .new_commit(
            vec![c_m1.id().clone(), c_e.id().clone(), c_a.id().clone()],
            MergedTree::resolved(store.clone(), tree_m2.clone()),
        )
        .set_description("merge octopus\n\nwith three parents\n")
        .set_author(make_sig("Bob", "bob@example.com", 1_704_499_200_000))
        .set_committer(make_sig("Bob", "bob@example.com", 1_704_499_200_000))
        .write()
        .await
        .unwrap();

    // Conflicted commit F (3-way unresolved merge tree_b - tree_a + tree_e) off M2 (2024-01-07)
    let conflict_tree = MergedTree::new(
        store.clone(),
        Merge::from_vec(vec![tree_b.clone(), tree_a.clone(), tree_e.clone()]),
        jj_lib::conflict_labels::ConflictLabels::unlabeled(),
    );
    let c_conflict = tx
        .repo_mut()
        .new_commit(vec![c_m2.id().clone()], conflict_tree)
        .set_description("wip: conflicted change\n")
        .set_author(make_sig("Carol", "carol@example.com", 1_704_585_600_000))
        .set_committer(make_sig("Carol", "carol@example.com", 1_704_585_600_000))
        .write()
        .await
        .unwrap();

    // Divergent commits G1 and G2 sharing the exact same ChangeId off C and E (2024-01-08)
    let shared_change_id = ChangeId::from_bytes(&[0x5a; jj_server_common::CHANGE_ID_LENGTH]);
    let c_div1 = tx
        .repo_mut()
        .new_commit(
            vec![c_c.id().clone()],
            MergedTree::resolved(store.clone(), tree_c.clone()),
        )
        .set_change_id(shared_change_id.clone())
        .set_description("divergent copy one\n")
        .set_author(make_sig("Alice", "alice@example.com", 1_704_672_000_000))
        .set_committer(make_sig("Alice", "alice@example.com", 1_704_672_000_000))
        .write()
        .await
        .unwrap();
    let c_div2 = tx
        .repo_mut()
        .new_commit(
            vec![c_e.id().clone()],
            MergedTree::resolved(store.clone(), tree_e.clone()),
        )
        .set_change_id(shared_change_id.clone())
        .set_description("divergent copy two\n")
        .set_author(make_sig("Dave", "dave@example.com", 1_704_672_000_000))
        .set_committer(make_sig("Dave", "dave@example.com", 1_704_672_000_000))
        .write()
        .await
        .unwrap();

    // Signed commit S off M2 (2024-01-09)
    let signed_backend_commit = jj_lib::backend::Commit {
        parents: vec![c_m2.id().clone()],
        predecessors: vec![],
        root_tree: Merge::resolved(tree_m2.clone()),
        conflict_labels: Merge::resolved(String::new()),
        change_id: ChangeId::from_bytes(&[0x77; jj_server_common::CHANGE_ID_LENGTH]),
        description: "signed release tag-end\n".to_string(),
        author: make_sig("Alice", "alice@example.com", 1_704_758_400_000),
        committer: make_sig("Alice", "alice@example.com", 1_704_758_400_000),
        secure_sig: None,
    };
    let mut fake_signer = |_data: &[u8]| Ok(b"signature-bytes".to_vec());
    let c_signed = store
        .write_commit(signed_backend_commit, Some(&mut fake_signer))
        .await
        .unwrap();
    assert!(c_signed.is_signed());
    tx.repo_mut().add_head(&c_signed).await.unwrap();

    let mut set_bm = |name: &str, id: &CommitId| {
        tx.repo_mut().set_local_bookmark_target(
            jj_lib::ref_name::RefName::new(name),
            jj_lib::op_store::RefTarget::normal(id.clone()),
        );
    };
    set_bm("a", c_a.id());
    set_bm("b", c_b.id());
    set_bm("c", c_c.id());
    set_bm("d", c_d.id());
    set_bm("e", c_e.id());
    set_bm("m1", c_m1.id());
    set_bm("m2", c_m2.id());
    set_bm("conflict", c_conflict.id());
    set_bm("div1", c_div1.id());
    set_bm("div2", c_div2.id());
    set_bm("signed", c_signed.id());
    tx.repo_mut()
        .set_wc_commit(
            jj_lib::ref_name::WorkspaceName::DEFAULT.to_owned(),
            c_m2.id().clone(),
        )
        .unwrap();

    let default_repo = tx.commit("build differential DAG").await.unwrap();

    // Load the EXACT same operation with `ServerIndexStore` over the same `Store` so the ONLY
    // difference between the two repos is `DefaultIndexStore` vs `ServerIndexStore`.
    let server_loader = RepoLoader::new(
        settings,
        default_repo.store().clone(),
        Arc::new(ServerWorkspaceStore),
        Arc::new(ServerOpStore::with_project_id(
            composite.clone(),
            "diff-repo".to_string(),
            "diff-proj".to_string(),
        )),
        Arc::new(ServerOpHeadsStore::new(
            composite.clone(),
            "diff-repo".to_string(),
        )),
        Arc::new(ServerIndexStore::with_project_id(
            composite.clone(),
            "diff-repo".to_string(),
            "diff-proj".to_string(),
        )),
        Arc::new(ServerSubmoduleStore),
    );
    let server_repo = server_loader
        .load_at(default_repo.operation())
        .await
        .unwrap();

    let revset_queries = [
        "root()",
        "none()",
        "all()",
        "@",
        "::m2",
        "::conflict",
        "a::",
        "a::m2",
        "b::m2",
        "c::m2",
        "b..m2",
        "c..conflict",
        "m1..signed",
        "m2-",
        "m2--",
        "::(m2-)",
        "a+",
        "a++",
        "parents(m2)",
        "children(a)",
        "ancestors(m2, 2)",
        "ancestors(m2, 3)",
        "descendants(a, 2)",
        "descendants(a, 3)",
        "first_parent(m2)",
        "first_ancestors(m2)",
        "heads(all())",
        "heads(a::m1)",
        "heads(a..m2)",
        "heads(b..conflict)",
        "heads(a..m2 & author(\"Alice\"))",
        "heads(b..conflict & author(\"Bob\"))",
        "roots(all())",
        "roots(a | d | m2)",
        "roots(b | c | m1)",
        "fork_point(d | c)",
        "fork_point(d | c | e)",
        "fork_point(conflict | div1)",
        "reachable(d, a..m2)",
        "reachable(div1, b..div1 | b..div2)",
        "latest(all(), 0)",
        "latest(all(), 1)",
        "latest(all(), 3)",
        "coalesce(none(), m2)",
        "coalesce(b, c)",
        "coalesce(none(), none())",
        "merges()",
        "empty()",
        "~empty()",
        "conflicts()",
        "divergent()",
        "signed()",
        "mine()",
        "description(substring:\"feat\")",
        "description(substring:\"three parents\")",
        "subject(exact:\"merge octopus\")",
        "subject(substring:\"initial\")",
        "author(\"Alice\")",
        "author_name(\"Bob\")",
        "author_email(\"carol@example.com\")",
        "author_date(after:\"2024-01-04T00:00:00Z\")",
        "committer(\"Dave\")",
        "committer_date(before:\"2024-01-03T00:00:00Z\")",
        "files(\"a.txt\")",
        "files(\"dir/\")",
        "diff_lines(\"beta-added\")",
        "diff_lines(\"line2\")",
        "diff_lines(\"carol-x\", \"dir/x.txt\")",
        "diff_lines_added(\"beta-added\")",
        "diff_lines_removed(\"line2\")",
        "bisect(a::d)",
        "bisect(::d)",
        "exactly(m2, 1)",
        "exactly(none(), 0)",
        "::d | ::c",
        "::m1 & ::div1",
        "::m2 ~ ::m1",
        "(::m2 & author(\"Alice\")) | conflicts()",
        "(a..m2) & ~merges()",
    ];

    let all_commit_ids = [
        root_id.clone(),
        c_a.id().clone(),
        c_b.id().clone(),
        c_c.id().clone(),
        c_d.id().clone(),
        c_e.id().clone(),
        c_m1.id().clone(),
        c_m2.id().clone(),
        c_conflict.id().clone(),
        c_div1.id().clone(),
        c_div2.id().clone(),
        c_signed.id().clone(),
    ];
    let unknown_id = CommitId::from_bytes(&[0xfe; jj_server_common::COMMIT_ID_LENGTH]);

    for query in revset_queries {
        let def_rs = eval_revset_str(&default_repo, query)
            .await
            .unwrap_or_else(|e| panic!("default eval failed on `{query}`: {e}"));
        let srv_rs = eval_revset_str(&server_repo, query)
            .await
            .unwrap_or_else(|e| panic!("server eval failed on `{query}`: {e}"));

        let def_ids = collect_default_revset_ids(def_rs.as_ref()).await.unwrap();
        let srv_ids = collect_revset_ids(srv_rs.as_ref()).await.unwrap();

        let def_set: HashSet<CommitId> = def_ids.iter().cloned().collect();
        let srv_set: HashSet<CommitId> = srv_ids.iter().cloned().collect();
        assert_eq!(
            srv_set, def_set,
            "commit set mismatch on `{query}`:\nserver={srv_ids:?}\ndefault={def_ids:?}"
        );
        assert_valid_reverse_topo(server_repo.index(), &srv_ids, query).await;

        assert_eq!(
            srv_rs.is_empty().await.unwrap(),
            tokio::task::unconstrained(def_rs.is_empty()).await.unwrap(),
            "is_empty mismatch on `{query}`"
        );
        let (srv_lo, srv_hi) = srv_rs.count_estimate().await.unwrap();
        assert_eq!(srv_lo, def_ids.len(), "count_estimate lower on `{query}`");
        assert_eq!(
            srv_hi,
            Some(def_ids.len()),
            "count_estimate upper on `{query}`"
        );

        let def_pairs: HashMap<CommitId, ChangeId> =
            tokio::task::unconstrained(def_rs.commit_change_ids().try_collect())
                .await
                .unwrap();
        let srv_pairs: HashMap<CommitId, ChangeId> =
            srv_rs.commit_change_ids().try_collect().await.unwrap();
        assert_eq!(
            srv_pairs, def_pairs,
            "commit_change_ids mismatch on `{query}`"
        );

        let def_contains = def_rs.containing_fn();
        let srv_contains = srv_rs.containing_fn();
        for cid in all_commit_ids.iter().chain(std::iter::once(&unknown_id)) {
            let srv_contained = srv_contains(cid).await.unwrap();
            // The default engine's `containing_fn` does all its work when called and returns a
            // ready future, so the call itself must run inside `unconstrained`.
            exhaust_coop_budget().await;
            let def_contained = tokio::task::unconstrained(async { def_contains(cid).await })
                .await
                .unwrap();
            assert_eq!(
                srv_contained,
                def_contained,
                "containing_fn mismatch on `{query}` for {}",
                cid.hex()
            );
        }
    }

    // Explicit AST parity for `1..u64::MAX` (`::(m2-)`) and `Range` combining restricted
    // `generation` with restricted `parents_range`.
    for (label, expr) in [
        (
            "ancestors_1_to_u64_max",
            ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![c_m2.id().clone()])),
                generation: 1..u64::MAX,
                parents_range: PARENTS_RANGE_FULL,
            },
        ),
        (
            "range_restricted_gen_and_parents_a_m2",
            ResolvedExpression::Range {
                roots: Box::new(ResolvedExpression::Commits(vec![c_a.id().clone()])),
                heads: Box::new(ResolvedExpression::Commits(vec![c_m2.id().clone()])),
                generation: 1..3,
                parents_range: 0..1,
            },
        ),
        (
            "range_restricted_gen_and_parents_b_m2",
            ResolvedExpression::Range {
                roots: Box::new(ResolvedExpression::Commits(vec![c_b.id().clone()])),
                heads: Box::new(ResolvedExpression::Commits(vec![c_m2.id().clone()])),
                generation: 0..2,
                parents_range: 0..1,
            },
        ),
    ] {
        let def_rs = default_repo
            .index()
            .evaluate_revset(&expr, default_repo.store())
            .unwrap();
        let srv_rs = server_repo
            .index()
            .evaluate_revset(&expr, server_repo.store())
            .unwrap();
        let def_ids = collect_revset_ids(def_rs.as_ref()).await.unwrap();
        let srv_ids = collect_revset_ids(srv_rs.as_ref()).await.unwrap();
        assert_eq!(
            srv_ids.iter().cloned().collect::<HashSet<_>>(),
            def_ids.iter().cloned().collect::<HashSet<_>>(),
            "explicit AST parity mismatch on {label}: server={srv_ids:?} default={def_ids:?}"
        );
        assert_valid_reverse_topo(server_repo.index(), &srv_ids, label).await;
    }

    // Non-empty `mine()` parity when `user_email` matches commits in the DAG.
    {
        let def_mine = eval_revset_str_with_email(&default_repo, "mine()", "alice@example.com")
            .await
            .unwrap();
        let srv_mine = eval_revset_str_with_email(&server_repo, "mine()", "alice@example.com")
            .await
            .unwrap();
        let def_ids = collect_default_revset_ids(def_mine.as_ref()).await.unwrap();
        let srv_ids = collect_revset_ids(srv_mine.as_ref()).await.unwrap();
        assert!(!def_ids.is_empty(), "alice@example.com must match commits");
        assert_eq!(
            srv_ids.iter().cloned().collect::<HashSet<_>>(),
            def_ids.iter().cloned().collect::<HashSet<_>>(),
            "mine() mismatch for alice@example.com"
        );
        assert_valid_reverse_topo(server_repo.index(), &srv_ids, "mine() [alice]").await;
    }

    // `exactly` error parity (too many and too few).
    for bad_exact in ["exactly(all(), 1)", "exactly(none(), 2)"] {
        let def_res = match eval_revset_str(&default_repo, bad_exact).await {
            Ok(rs) => collect_revset_ids(rs.as_ref())
                .await
                .map(|_| ())
                .map_err(|e| e.to_string()),
            Err(e) => Err(e),
        };
        let srv_res = match eval_revset_str(&server_repo, bad_exact).await {
            Ok(rs) => collect_revset_ids(rs.as_ref())
                .await
                .map(|_| ())
                .map_err(|e| e.to_string()),
            Err(e) => Err(e),
        };
        assert!(def_res.is_err(), "expected default error on `{bad_exact}`");
        assert!(srv_res.is_err(), "expected server error on `{bad_exact}`");
    }

    // `stream_graph` parity (direct, indirect, missing, and transitive-edge removal).
    for graph_query in [
        "all()",
        "::m2",
        "b..m2",
        "author(\"Alice\")",
        "a | m2",
        "a | d | c | m2",
        "conflict | a",
        "a | b | c | e | m2",
    ] {
        let def_rs = eval_revset_str(&default_repo, graph_query).await.unwrap();
        let srv_rs = eval_revset_str(&server_repo, graph_query).await.unwrap();
        let def_graph: Vec<GraphNode<CommitId>> =
            def_rs.stream_graph().try_collect().await.unwrap();
        let srv_graph: Vec<GraphNode<CommitId>> =
            srv_rs.stream_graph().try_collect().await.unwrap();
        let def_map: HashMap<CommitId, Vec<_>> = def_graph.into_iter().collect();
        let srv_map: HashMap<CommitId, Vec<_>> = srv_graph.into_iter().collect();
        assert_eq!(
            srv_map.len(),
            def_map.len(),
            "graph node count mismatch on `{graph_query}`"
        );
        for (cid, def_edges) in &def_map {
            let srv_edges = &srv_map[cid];
            let def_edge_set: HashSet<_> = def_edges.iter().collect();
            let srv_edge_set: HashSet<_> = srv_edges.iter().collect();
            assert_eq!(
                srv_edge_set,
                def_edge_set,
                "graph edges mismatch on `{graph_query}` for commit {}:\nserver={srv_edges:?}\ndefault={def_edges:?}",
                cid.hex()
            );
        }
    }

    // Direct `ResolvedExpression` parity for `Forks`, `MergePoint`, and any-path `DagRange`
    // generations.
    let visible_heads: Vec<CommitId> = default_repo.view().heads().iter().cloned().collect();
    let direct_exprs: Vec<(&str, ResolvedExpression)> = vec![
        (
            "forks(::m2)",
            ResolvedExpression::Forks {
                heads: Box::new(ResolvedExpression::Commits(vec![c_m2.id().clone()])),
            },
        ),
        (
            "merge_point(b, c)",
            ResolvedExpression::MergePoint {
                roots: Box::new(ResolvedExpression::Commits(vec![
                    c_b.id().clone(),
                    c_c.id().clone(),
                ])),
                visible_heads: Box::new(ResolvedExpression::Commits(visible_heads.clone())),
            },
        ),
        (
            "merge_point(b, e)",
            ResolvedExpression::MergePoint {
                roots: Box::new(ResolvedExpression::Commits(vec![
                    c_b.id().clone(),
                    c_e.id().clone(),
                ])),
                visible_heads: Box::new(ResolvedExpression::Commits(visible_heads.clone())),
            },
        ),
        (
            "dag_range_any_path_1..2(a..m2)",
            ResolvedExpression::DagRange {
                roots: Box::new(ResolvedExpression::Commits(vec![c_a.id().clone()])),
                heads: Box::new(ResolvedExpression::Commits(vec![c_m2.id().clone()])),
                generation_from_roots: 1..2,
            },
        ),
        (
            "dag_range_any_path_2..3(a..m2)",
            ResolvedExpression::DagRange {
                roots: Box::new(ResolvedExpression::Commits(vec![c_a.id().clone()])),
                heads: Box::new(ResolvedExpression::Commits(vec![c_m2.id().clone()])),
                generation_from_roots: 2..3,
            },
        ),
        (
            "dag_range_any_path_4..5(a..m2)",
            ResolvedExpression::DagRange {
                roots: Box::new(ResolvedExpression::Commits(vec![c_a.id().clone()])),
                heads: Box::new(ResolvedExpression::Commits(vec![c_m2.id().clone()])),
                generation_from_roots: 4..5,
            },
        ),
        (
            "diff_lines_left(line2)",
            ResolvedExpression::FilterWithin {
                candidates: Box::new(ResolvedExpression::Ancestors {
                    heads: Box::new(ResolvedExpression::Commits(visible_heads.clone())),
                    generation: GENERATION_RANGE_FULL,
                    parents_range: PARENTS_RANGE_FULL,
                }),
                predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::DiffLines {
                    text: StringExpression::pattern(StringPattern::substring("line2")),
                    files: FilesetExpression::all(),
                    side: DiffMatchSide::Left,
                }),
            },
        ),
        (
            "diff_lines_right(line2)",
            ResolvedExpression::FilterWithin {
                candidates: Box::new(ResolvedExpression::Ancestors {
                    heads: Box::new(ResolvedExpression::Commits(visible_heads.clone())),
                    generation: GENERATION_RANGE_FULL,
                    parents_range: PARENTS_RANGE_FULL,
                }),
                predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::DiffLines {
                    text: StringExpression::pattern(StringPattern::substring("line2")),
                    files: FilesetExpression::all(),
                    side: DiffMatchSide::Right,
                }),
            },
        ),
        (
            "extension_predicate",
            ResolvedExpression::FilterWithin {
                candidates: Box::new(ResolvedExpression::Ancestors {
                    heads: Box::new(ResolvedExpression::Commits(visible_heads.clone())),
                    generation: GENERATION_RANGE_FULL,
                    parents_range: PARENTS_RANGE_FULL,
                }),
                predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::Extension(
                    Arc::new(SuffixDescriptionExtension("tag-end".to_string())),
                )),
            },
        ),
    ];

    for (label, expr) in direct_exprs {
        let def_rs = default_repo
            .index()
            .evaluate_revset(&expr, default_repo.store())
            .unwrap();
        let srv_rs = server_repo
            .index()
            .evaluate_revset(&expr, server_repo.store())
            .unwrap();
        let def_set: HashSet<CommitId> = collect_default_revset_ids(def_rs.as_ref())
            .await
            .unwrap()
            .into_iter()
            .collect();
        let srv_vec = collect_revset_ids(srv_rs.as_ref()).await.unwrap();
        let srv_set: HashSet<CommitId> = srv_vec.iter().cloned().collect();
        assert_eq!(srv_set, def_set, "direct expr mismatch on `{label}`");
        assert_valid_reverse_topo(server_repo.index(), &srv_vec, label).await;
    }

    // Prefix resolution parity (`resolve_commit_id_prefix` and `change_id_index`).
    let m2_prefix = HexPrefix::try_from_hex(&c_m2.id().hex()[..8]).unwrap();
    assert_eq!(
        server_repo
            .index()
            .resolve_commit_id_prefix(&m2_prefix)
            .await
            .unwrap(),
        PrefixResolution::SingleMatch(c_m2.id().clone())
    );
    let root_prefix = HexPrefix::try_from_hex("00000000").unwrap();
    assert_eq!(
        server_repo
            .index()
            .resolve_commit_id_prefix(&root_prefix)
            .await
            .unwrap(),
        PrefixResolution::SingleMatch(root_id.clone())
    );

    let srv_cid_idx = server_repo
        .readonly_index()
        .change_id_index(&mut visible_heads.iter())
        .unwrap();
    let div_prefix = HexPrefix::from_id(&shared_change_id);
    match srv_cid_idx.resolve_prefix(&div_prefix).await.unwrap() {
        PrefixResolution::SingleMatch(targets) => {
            assert!(targets.is_divergent());
            let vis: HashSet<CommitId> = targets.into_visible().unwrap().into_iter().collect();
            assert_eq!(
                vis,
                HashSet::from([c_div1.id().clone(), c_div2.id().clone()])
            );
        }
        other => panic!("expected divergent SingleMatch, got {other:?}"),
    }
    let a_change_prefix = HexPrefix::try_from_hex(&c_a.change_id().hex()[..8]).unwrap();
    match srv_cid_idx.resolve_prefix(&a_change_prefix).await.unwrap() {
        PrefixResolution::SingleMatch(targets) => {
            assert_eq!(targets.into_visible(), Some(vec![c_a.id().clone()]));
        }
        other => panic!("expected SingleMatch for c_a change_id, got {other:?}"),
    }
}

/// Verifies O(k) lazy streaming and generation-based pruning on a 2,000-commit synthetic
/// chain under a strict 200-commit walk budget.
#[tokio::test]
async fn test_scale_2000_commit_chain_lazy_streaming_and_pruning() {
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
        .register_repo_in_project("scale-repo", Some("scale-proj"), None)
        .await
        .unwrap();

    const CHAIN_LEN: usize = 2_000;
    let mut chain_ids = Vec::with_capacity(CHAIN_LEN);
    let mut parent = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    for i in 1..=CHAIN_LEN {
        let cid = make_commit_id_u32(i as u32);
        let chid = make_change_id_u32(i as u32);
        meta.put_commit(
            "scale-proj",
            &cid,
            &synthetic_proto_commit(&cid, &chid, vec![parent]),
            i as u64,
        )
        .await
        .unwrap();
        chain_ids.push(CommitId::from_bytes(&cid));
        parent = cid;
    }

    let head = chain_ids[CHAIN_LEN - 1].clone();
    let head_minus_5 = chain_ids[CHAIN_LEN - 6].clone();
    let head_minus_10 = chain_ids[CHAIN_LEN - 11].clone();

    let jj_store = make_jj_store(&store, "scale-repo", "scale-proj");
    let strict_limits = IndexWalkLimits {
        max_walk_commits: 200,
        max_total_walk_visits: 200,
        ..IndexWalkLimits::default()
    };
    let idx = ServerIndex::with_budget_and_project(
        store,
        "scale-repo".to_string(),
        "scale-proj".to_string(),
        IndexWalkBudget::new(strict_limits),
    );

    // 1. `Ancestors(head).take(20)` visits <= 50 commits.
    let budget1 = IndexWalkBudget::new(strict_limits);
    let taken: Vec<CommitId> = with_index_walk_budget(budget1.clone(), async {
        let rs = idx
            .evaluate_revset(
                &ResolvedExpression::Ancestors {
                    heads: Box::new(ResolvedExpression::Commits(vec![head.clone()])),
                    generation: GENERATION_RANGE_FULL,
                    parents_range: PARENTS_RANGE_FULL,
                },
                &jj_store,
            )
            .unwrap();
        rs.stream().take(20).try_collect().await.unwrap()
    })
    .await;
    assert_eq!(taken.len(), 20);
    assert_eq!(taken[0], head);
    assert_eq!(taken[19], chain_ids[CHAIN_LEN - 20]);
    assert!(
        budget1.total_visits() <= 50,
        "Ancestors.take(20) visited {} commits (expected <= 50)",
        budget1.total_visits()
    );

    // 2. `DagRange { roots: [head - 5], heads: [head] }` visits <= 15 commits.
    let budget2 = IndexWalkBudget::new(strict_limits);
    let dag_ids: Vec<CommitId> = with_index_walk_budget(budget2.clone(), async {
        let rs = idx
            .evaluate_revset(
                &ResolvedExpression::DagRange {
                    roots: Box::new(ResolvedExpression::Commits(vec![head_minus_5.clone()])),
                    heads: Box::new(ResolvedExpression::Commits(vec![head.clone()])),
                    generation_from_roots: GENERATION_RANGE_FULL,
                },
                &jj_store,
            )
            .unwrap();
        collect_revset_ids(rs.as_ref()).await.unwrap()
    })
    .await;
    assert_eq!(dag_ids.len(), 6);
    assert_eq!(dag_ids[0], head);
    assert_eq!(dag_ids[5], head_minus_5);
    assert!(
        budget2.total_visits() <= 15,
        "DagRange(head-5..head) visited {} commits (expected <= 15)",
        budget2.total_visits()
    );

    // 3. `Range { roots: [head - 10], heads: [head] }` visits <= 25 commits.
    let budget3 = IndexWalkBudget::new(strict_limits);
    let range_ids: Vec<CommitId> = with_index_walk_budget(budget3.clone(), async {
        let rs = idx
            .evaluate_revset(
                &ResolvedExpression::Range {
                    roots: Box::new(ResolvedExpression::Commits(vec![head_minus_10.clone()])),
                    heads: Box::new(ResolvedExpression::Commits(vec![head.clone()])),
                    generation: GENERATION_RANGE_FULL,
                    parents_range: PARENTS_RANGE_FULL,
                },
                &jj_store,
            )
            .unwrap();
        collect_revset_ids(rs.as_ref()).await.unwrap()
    })
    .await;
    assert_eq!(range_ids.len(), 10);
    assert_eq!(range_ids[0], head);
    assert_eq!(range_ids[9], chain_ids[CHAIN_LEN - 10]);
    assert!(
        budget3.total_visits() <= 25,
        "Range(head-10..head) visited {} commits (expected <= 25)",
        budget3.total_visits()
    );

    // 4. Unbounded `::head` consuming all 2,000 commits returns `IndexWalkBudgetExceeded`.
    let budget4 = IndexWalkBudget::new(strict_limits);
    let err = with_index_walk_budget(budget4, async {
        let rs = idx
            .evaluate_revset(
                &ResolvedExpression::Ancestors {
                    heads: Box::new(ResolvedExpression::Commits(vec![head.clone()])),
                    generation: GENERATION_RANGE_FULL,
                    parents_range: PARENTS_RANGE_FULL,
                },
                &jj_store,
            )
            .unwrap();
        collect_revset_ids(rs.as_ref()).await.unwrap_err()
    })
    .await;
    match err {
        RevsetEvaluationError::Other(source) => {
            let exceeded = source
                .downcast_ref::<IndexWalkBudgetExceeded>()
                .unwrap_or_else(|| panic!("expected IndexWalkBudgetExceeded, got {source:?}"));
            assert_eq!(exceeded.limit, 200);
        }
        other => panic!("expected RevsetEvaluationError::Other, got {other:?}"),
    }
}

fn assert_is_corruption_err(err: &RevsetEvaluationError, label: &str) {
    match err {
        RevsetEvaluationError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::Corruption(_))
                ),
                "{label}: expected StoreError::Corruption, got {source:?}"
            );
        }
        other => panic!("{label}: expected RevsetEvaluationError::Other, got {other:?}"),
    }
}

/// Verifies reverse-topological ordering and exact set results when commits have legacy
/// `generation == 0`, unknown `generation == u64::MAX`, mixed legacy + monotonic generations,
/// or non-monotonic parent edges encountered mid-walk.
#[tokio::test]
async fn test_legacy_zero_unknown_and_inverted_generations_preserve_reverse_topo_order() {
    struct GenCase {
        label: &'static str,
        gens: [u64; 5],
        anc_m_fails_post_yield: bool,
        range_bm_fails_post_yield: bool,
    }
    let cases = [
        GenCase {
            label: "all_zero",
            gens: [0u64, 0, 0, 0, 0],
            anc_m_fails_post_yield: false,
            range_bm_fails_post_yield: false,
        },
        GenCase {
            label: "all_u64_max",
            gens: [u64::MAX, u64::MAX, u64::MAX, u64::MAX, u64::MAX],
            anc_m_fails_post_yield: false,
            range_bm_fails_post_yield: false,
        },
        // 1-hop legacy `D(0)` from `M(3)`: detected before first yield -> Kahn fallback succeeds.
        GenCase {
            label: "mixed_legacy_1hop",
            gens: [0, 0, 1, 0, 3],
            anc_m_fails_post_yield: false,
            range_bm_fails_post_yield: false,
        },
        // Deep legacy `B(0)` 2 hops below `M(3)`: `b..m` detects `B(0)` in Init and succeeds,
        // while `::m` discovers `B(0)` after yielding `Ordered(M)` and fails closed.
        GenCase {
            label: "mixed_legacy_and_monotonic",
            gens: [0, 0, 1, 2, 3],
            anc_m_fails_post_yield: true,
            range_bm_fails_post_yield: false,
        },
        // Non-monotonic edge mid-walk: D(20) -> B(30), while endpoints satisfy A(1) < M(50).
        // `::m` and `b..m` discover the inversion after yielding `Ordered(M)` and fail closed;
        // `heads`, `HeadsRange`, `DagRange`, and `Union` fall back transparently.
        GenCase {
            label: "mid_walk_inverted_edge",
            gens: [1, 30, 2, 20, 50],
            anc_m_fails_post_yield: true,
            range_bm_fails_post_yield: true,
        },
    ];

    for GenCase {
        label,
        gens,
        anc_m_fails_post_yield,
        range_bm_fails_post_yield,
    } in cases
    {
        let meta = Arc::new(CountingMetadataStore::new());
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
            .register_repo_in_project("legacy-repo", Some("legacy-proj"), None)
            .await
            .unwrap();

        let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
        // Deliberately pick commit IDs where parent bytes sort HIGHER than child bytes so
        // naive sorting by `(gen, commit_id)` would emit parents before children!
        let a_b = make_commit_id_u32(500);
        let b_b = make_commit_id_u32(400);
        let c_b = make_commit_id_u32(300);
        let d_b = make_commit_id_u32(200);
        let m_b = make_commit_id_u32(100);

        // DAG: M -> [D, C], D -> [B], B -> [A], C -> [A], A -> [root]
        for (cid, ch_n, parents, g) in [
            (&a_b, 1u32, vec![root_b.clone()], gens[0]),
            (&b_b, 2, vec![a_b.clone()], gens[1]),
            (&c_b, 3, vec![a_b.clone()], gens[2]),
            (&d_b, 4, vec![b_b.clone()], gens[3]),
            (&m_b, 5, vec![d_b.clone(), c_b.clone()], gens[4]),
        ] {
            let stored_gen = if i64::try_from(g).is_ok() {
                g
            } else {
                meta.set_generation_override(cid.clone(), g);
                0
            };
            meta.put_commit(
                "legacy-proj",
                cid,
                &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
                stored_gen,
            )
            .await
            .unwrap();
        }

        let root = CommitId::from_bytes(&root_b);
        let a = CommitId::from_bytes(&a_b);
        let b = CommitId::from_bytes(&b_b);
        let c = CommitId::from_bytes(&c_b);
        let d = CommitId::from_bytes(&d_b);
        let m = CommitId::from_bytes(&m_b);

        // Ground-truth parent edges for reverse-topological verification independent of stored
        // generation numbers.
        let true_parents: HashMap<CommitId, Vec<CommitId>> = HashMap::from([
            (root.clone(), vec![]),
            (a.clone(), vec![root.clone()]),
            (b.clone(), vec![a.clone()]),
            (c.clone(), vec![a.clone()]),
            (d.clone(), vec![b.clone()]),
            (m.clone(), vec![d.clone(), c.clone()]),
        ]);
        let assert_reverse_topo = |order: &[CommitId], sublabel: &str| {
            let pos: HashMap<CommitId, usize> = order
                .iter()
                .enumerate()
                .map(|(i, id)| (id.clone(), i))
                .collect();
            assert_eq!(pos.len(), order.len(), "{sublabel}: duplicate commits");
            for (child, parents) in &true_parents {
                if let Some(&child_pos) = pos.get(child) {
                    for p in parents {
                        if let Some(&parent_pos) = pos.get(p) {
                            assert!(
                                child_pos < parent_pos,
                                "{sublabel}: parent {} at {parent_pos} before child {} at {child_pos}",
                                p.hex(),
                                child.hex()
                            );
                        }
                    }
                }
            }
        };

        let jj_store = make_jj_store(&store, "legacy-repo", "legacy-proj");
        let idx = ServerIndex::with_project_id(
            store,
            "legacy-repo".to_string(),
            "legacy-proj".to_string(),
        );

        // `is_ancestor`, `heads`, and `HeadsRange` work across all cases including inverted edges.
        assert!(idx.is_ancestor(&a, &m).await.unwrap(), "{label}: a anc m");
        assert!(!idx.is_ancestor(&m, &a).await.unwrap(), "{label}: !m anc a");
        assert_eq!(
            idx.heads(&mut [&a, &b, &d, &m].into_iter()).await.unwrap(),
            vec![m.clone()],
            "{label}: heads([a, b, d, m])"
        );
        assert_eq!(
            idx.heads(&mut [&b, &d].into_iter()).await.unwrap(),
            vec![d.clone()],
            "{label}: heads([b, d])"
        );
        let heads_range_ids = collect_revset_ids(
            idx.evaluate_revset(
                &ResolvedExpression::HeadsRange {
                    roots: Box::new(ResolvedExpression::Commits(vec![a.clone()])),
                    heads: Box::new(ResolvedExpression::Commits(vec![m.clone()])),
                    parents_range: PARENTS_RANGE_FULL,
                    filter: None,
                },
                &jj_store,
            )
            .unwrap()
            .as_ref(),
        )
        .await
        .unwrap();
        assert_eq!(heads_range_ids, vec![m.clone()], "{label}: HeadsRange a..m");

        // 1. `::m`
        let anc_rs = idx
            .evaluate_revset(
                &ResolvedExpression::Ancestors {
                    heads: Box::new(ResolvedExpression::Commits(vec![m.clone()])),
                    generation: GENERATION_RANGE_FULL,
                    parents_range: PARENTS_RANGE_FULL,
                },
                &jj_store,
            )
            .unwrap();
        if anc_m_fails_post_yield {
            let err = collect_revset_ids(anc_rs.as_ref()).await.unwrap_err();
            assert_is_corruption_err(&err, &format!("{label} ::m"));
        } else {
            let anc = collect_revset_ids(anc_rs.as_ref()).await.unwrap();
            assert_eq!(
                anc.iter().cloned().collect::<HashSet<_>>(),
                HashSet::from([
                    m.clone(),
                    d.clone(),
                    c.clone(),
                    b.clone(),
                    a.clone(),
                    root.clone()
                ]),
                "{label}: ::m set"
            );
            assert_reverse_topo(&anc, &format!("{label} ::m"));

            let contains = anc_rs.containing_fn();
            assert!(contains(&m).await.unwrap(), "{label}: contains m");
            assert!(contains(&a).await.unwrap(), "{label}: contains a");
            assert!(contains(&root).await.unwrap(), "{label}: contains root");
        }

        // 2. `b..m` -> {m, d, c} (or fail closed if inversion discovered after Ordered yield)
        let rng_rs = idx
            .evaluate_revset(
                &ResolvedExpression::Range {
                    roots: Box::new(ResolvedExpression::Commits(vec![b.clone()])),
                    heads: Box::new(ResolvedExpression::Commits(vec![m.clone()])),
                    generation: GENERATION_RANGE_FULL,
                    parents_range: PARENTS_RANGE_FULL,
                },
                &jj_store,
            )
            .unwrap();
        if range_bm_fails_post_yield {
            let err = collect_revset_ids(rng_rs.as_ref()).await.unwrap_err();
            assert_is_corruption_err(&err, &format!("{label} b..m"));
        } else {
            let rng = collect_revset_ids(rng_rs.as_ref()).await.unwrap();
            assert_eq!(
                rng.iter().cloned().collect::<HashSet<_>>(),
                HashSet::from([m.clone(), d.clone(), c.clone()]),
                "{label}: b..m set"
            );
            assert_reverse_topo(&rng, &format!("{label} b..m"));

            let graph_nodes: Vec<GraphNode<CommitId>> =
                rng_rs.stream_graph().try_collect().await.unwrap();
            assert_eq!(graph_nodes.len(), 3, "{label}: b..m graph nodes");
            let graph_order: Vec<CommitId> = graph_nodes.iter().map(|(id, _)| id.clone()).collect();
            assert_reverse_topo(&graph_order, &format!("{label} graph"));
        }

        // 3. `a::m` (full), `a::m` (1..2 = children of a = {b, c}), `a::m` (2..3 = {d, m})
        let dag_full = collect_revset_ids(
            idx.evaluate_revset(
                &ResolvedExpression::DagRange {
                    roots: Box::new(ResolvedExpression::Commits(vec![a.clone()])),
                    heads: Box::new(ResolvedExpression::Commits(vec![m.clone()])),
                    generation_from_roots: GENERATION_RANGE_FULL,
                },
                &jj_store,
            )
            .unwrap()
            .as_ref(),
        )
        .await
        .unwrap();
        assert_eq!(
            dag_full.iter().cloned().collect::<HashSet<_>>(),
            HashSet::from([m.clone(), d.clone(), c.clone(), b.clone(), a.clone()]),
            "{label}: a::m set"
        );
        assert_reverse_topo(&dag_full, &format!("{label} a::m"));

        let dag_children = collect_revset_ids(
            idx.evaluate_revset(
                &ResolvedExpression::DagRange {
                    roots: Box::new(ResolvedExpression::Commits(vec![a.clone()])),
                    heads: Box::new(ResolvedExpression::Commits(vec![m.clone()])),
                    generation_from_roots: 1..2,
                },
                &jj_store,
            )
            .unwrap()
            .as_ref(),
        )
        .await
        .unwrap();
        assert_eq!(
            dag_children.iter().cloned().collect::<HashSet<_>>(),
            HashSet::from([b.clone(), c.clone()]),
            "{label}: a+ set"
        );

        let dag_dist2 = collect_revset_ids(
            idx.evaluate_revset(
                &ResolvedExpression::DagRange {
                    roots: Box::new(ResolvedExpression::Commits(vec![a.clone()])),
                    heads: Box::new(ResolvedExpression::Commits(vec![m.clone()])),
                    generation_from_roots: 2..3,
                },
                &jj_store,
            )
            .unwrap()
            .as_ref(),
        )
        .await
        .unwrap();
        assert_eq!(
            dag_dist2.iter().cloned().collect::<HashSet<_>>(),
            HashSet::from([d.clone(), m.clone()]),
            "{label}: a++ set"
        );
        assert_reverse_topo(&dag_dist2, &format!("{label} a++"));

        // 4. `Union`
        let union_ids = collect_revset_ids(
            idx.evaluate_revset(
                &ResolvedExpression::Union(
                    Box::new(ResolvedExpression::Commits(vec![a.clone(), d.clone()])),
                    Box::new(ResolvedExpression::Commits(vec![c.clone(), m.clone()])),
                ),
                &jj_store,
            )
            .unwrap()
            .as_ref(),
        )
        .await
        .unwrap();
        assert_eq!(
            union_ids.iter().cloned().collect::<HashSet<_>>(),
            HashSet::from([m.clone(), d.clone(), c.clone(), a.clone()]),
            "{label}: union set"
        );
        assert_reverse_topo(&union_ids, &format!("{label} union"));
    }
}

#[tokio::test]
async fn test_heads_and_heads_range_handle_mid_walk_zero_and_inverted_edges() {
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
        .register_repo_in_project("heads-repo", Some("heads-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    // Chain 1: C(5) -> L(0) -> Y(2) -> A(2) -> root(0)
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
        meta.put_commit(
            "heads-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }

    // Chain 2: M(50) -> D(20) -> B(30) -> X(1) -> root(0)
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
        meta.put_commit(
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

    let jj_store = make_jj_store(&store, "heads-repo", "heads-proj");
    let idx =
        ServerIndex::with_project_id(store, "heads-repo".to_string(), "heads-proj".to_string());

    // Mid-walk `generation == 0` must not prune `Y(2)` at stale `min_gen = 2`.
    assert_eq!(
        idx.heads(&mut [&c, &a].into_iter()).await.unwrap(),
        vec![c.clone()]
    );

    // Non-monotonic `D(20) -> B(30)` must drop `B` when computing `heads([B, D])` and `heads([M, B, D])`.
    assert_eq!(
        idx.heads(&mut [&b, &d].into_iter()).await.unwrap(),
        vec![d.clone()]
    );
    assert_eq!(
        idx.heads(&mut [&m, &b, &d].into_iter()).await.unwrap(),
        vec![m.clone()]
    );

    // `ResolvedExpression::Heads` over both graphs.
    let rs_heads_legacy = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::Heads(Box::new(ResolvedExpression::Commits(vec![
                a.clone(),
                c.clone(),
            ]))),
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(rs_heads_legacy, vec![c.clone()]);

    let rs_heads_inv = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::Heads(Box::new(ResolvedExpression::Commits(vec![
                b.clone(),
                d.clone(),
            ]))),
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(rs_heads_inv, vec![d.clone()]);

    // Unfiltered `ResolvedExpression::HeadsRange` over `X..[B, D]` must return `[D]`
    // (dropping `B` via unpruned closure).
    let rs_heads_range = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::HeadsRange {
                roots: Box::new(ResolvedExpression::Commits(vec![x.clone()])),
                heads: Box::new(ResolvedExpression::Commits(vec![b.clone(), d.clone()])),
                parents_range: PARENTS_RANGE_FULL,
                filter: None,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(rs_heads_range, vec![d.clone()]);

    // `ResolvedExpression::HeadsRange` with filter selecting only `{B, D}` in `X..M` must
    // return `[D]` (dropping `B` via unpruned closure) as `StreamEvent::Unordered`.
    let filtered_heads_range_expr = ResolvedExpression::HeadsRange {
        roots: Box::new(ResolvedExpression::Commits(vec![x])),
        heads: Box::new(ResolvedExpression::Commits(vec![m])),
        parents_range: PARENTS_RANGE_FULL,
        filter: Some(ResolvedPredicateExpression::Set(Box::new(
            ResolvedExpression::Commits(vec![b, d.clone()]),
        ))),
    };
    let rs_heads_range_filtered = collect_revset_ids(
        idx.evaluate_revset(&filtered_heads_range_expr, &jj_store)
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(rs_heads_range_filtered, vec![d.clone()]);
    let filtered_events = revset::collect_stream_events_for_test(
        idx.clone(),
        jj_store.clone(),
        filtered_heads_range_expr,
    )
    .await
    .unwrap();
    assert_eq!(filtered_events, vec![(d, false)]);
}

/// Regression test for:
/// 1. `Range { roots: [R(1)], heads: [H(3)] }` over `root(0) <- H(3) <- L(0) <- R(1)` returning `[]`.
/// 2. Already-seen inverted parent `M(50) -> [D(20), B(30)]`, `D(20) -> B(30)` failing closed
///    instead of silently emitting parent `B` before child `D`.
/// 3. Mid-walk finite corruption after ordered emission failing closed in `Intersection`,
///    `Difference`, and `containing_fn` instead of returning false negatives.
#[tokio::test]
async fn test_range_root_first_hop_already_seen_inversion_and_post_yield_fail_closed() {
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
        .register_repo_in_project("rng-repo", Some("rng-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();

    // Graph 1: root(0) <- H(3) <- L(0) <- R(1)
    let h_b = make_commit_id_u32(1);
    let l_b = make_commit_id_u32(2);
    let r_b = make_commit_id_u32(3);
    for (cid, ch_n, parents, g) in [
        (&h_b, 1u32, vec![root_b.clone()], 3u64),
        (&l_b, 2, vec![h_b.clone()], 0),
        (&r_b, 3, vec![l_b.clone()], 1),
    ] {
        meta.put_commit(
            "rng-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }

    // Graph 2: M(50) -> [D(20), B(30)], D(20) -> B(30), B(30) -> A(1) -> root(0)
    let a_b = make_commit_id_u32(20);
    let b_b = make_commit_id_u32(21);
    let d_b = make_commit_id_u32(22);
    let m_b = make_commit_id_u32(23);
    for (cid, ch_n, parents, g) in [
        (&a_b, 20u32, vec![root_b.clone()], 1u64),
        (&b_b, 21, vec![a_b.clone()], 30),
        (&d_b, 22, vec![b_b.clone()], 20),
        (&m_b, 23, vec![d_b.clone(), b_b.clone()], 50),
    ] {
        meta.put_commit(
            "rng-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }

    // Graph 3: M2(50) -> D2(19) -> B2(30) -> A2(1) -> root(0)
    // Used to verify `Intersection`, `Difference`, and `containing_fn` fail closed instead of
    // returning false negatives for `B2(30)`.
    let a2_b = make_commit_id_u32(30);
    let b2_b = make_commit_id_u32(31);
    let d2_b = make_commit_id_u32(32);
    let m2_b = make_commit_id_u32(33);
    for (cid, ch_n, parents, g) in [
        (&a2_b, 30u32, vec![root_b.clone()], 1u64),
        (&b2_b, 31, vec![a2_b.clone()], 30),
        (&d2_b, 32, vec![b2_b.clone()], 19),
        (&m2_b, 33, vec![d2_b.clone()], 50),
    ] {
        meta.put_commit(
            "rng-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }

    let h = CommitId::from_bytes(&h_b);
    let r = CommitId::from_bytes(&r_b);
    let m = CommitId::from_bytes(&m_b);
    let b2 = CommitId::from_bytes(&b2_b);
    let m2 = CommitId::from_bytes(&m2_b);

    let jj_store = make_jj_store(&store, "rng-repo", "rng-proj");
    let idx = ServerIndex::with_project_id(store, "rng-repo".to_string(), "rng-proj".to_string());

    // 1. `Range { roots: [R(1)], heads: [H(3)] }` must detect `R(1) -> L(0)` before yielding `H`.
    let range_res = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::Range {
                roots: Box::new(ResolvedExpression::Commits(vec![r.clone()])),
                heads: Box::new(ResolvedExpression::Commits(vec![h.clone()])),
                generation: GENERATION_RANGE_FULL,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap();
    assert!(
        range_res.is_empty(),
        "expected empty Range R..H when H is ancestor of R via L(0), got {range_res:?}"
    );

    // Same for `HeadsRange { roots: [R(1)], heads: [H(3)] }`.
    let hr_res = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::HeadsRange {
                roots: Box::new(ResolvedExpression::Commits(vec![r])),
                heads: Box::new(ResolvedExpression::Commits(vec![h])),
                parents_range: PARENTS_RANGE_FULL,
                filter: None,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap();
    assert!(
        hr_res.is_empty(),
        "expected empty HeadsRange R..H, got {hr_res:?}"
    );

    // 2. Already-seen inverted parent `M(50) -> [D(20), B(30)]`, `D(20) -> B(30)` MUST fail
    //    closed with `StoreError::Corruption` when `D` visits already-seen parent `B`.
    let anc_m_err = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![m])),
                generation: GENERATION_RANGE_FULL,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap_err();
    assert_is_corruption_err(&anc_m_err, "already-seen inverted parent ::M");

    // 3. Post-yield corruption on `M2(50) -> D2(19) -> B2(30)` fails closed in
    //    `Intersection`, `Difference`, and `containing_fn` (never returns false negative).
    let anc_m2_expr = ResolvedExpression::Ancestors {
        heads: Box::new(ResolvedExpression::Commits(vec![m2.clone()])),
        generation: GENERATION_RANGE_FULL,
        parents_range: PARENTS_RANGE_FULL,
    };
    let inter_err = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::Intersection(
                Box::new(ResolvedExpression::Commits(vec![b2.clone()])),
                Box::new(anc_m2_expr.clone()),
            ),
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap_err();
    assert_is_corruption_err(&inter_err, "Intersection(B2, ::M2)");

    let diff_err = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::Difference(
                Box::new(ResolvedExpression::Commits(vec![b2.clone()])),
                Box::new(anc_m2_expr.clone()),
            ),
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap_err();
    assert_is_corruption_err(&diff_err, "Difference(B2, ::M2)");

    let anc_m2_rs = idx.evaluate_revset(&anc_m2_expr, &jj_store).unwrap();
    let contains = anc_m2_rs.containing_fn();
    let contains_err = contains(&b2).await.unwrap_err();
    assert_is_corruption_err(&contains_err, "containing_fn(::M2)(B2)");
}

/// Regression test for `order_commit_ids`: `Commits([d, b])` and `stream_graph` on
/// `Commits([M, B, D])` with `D(20) -> B(30)` must route through Kahn reverse-topological
/// sorting (`Unordered`) so `D` precedes `B` and `stream_graph` emits `GraphEdge::direct(B)`.
#[tokio::test]
async fn test_commits_and_stream_graph_preserve_reverse_topo_on_inverted_generations() {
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
        .register_repo_in_project("ord-repo", Some("ord-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let a_b = make_commit_id_u32(400);
    let b_b = make_commit_id_u32(300);
    let d_b = make_commit_id_u32(200);
    let m_b = make_commit_id_u32(100);
    // M(50) -> D(20) -> B(30) -> A(1) -> root(0)
    for (cid, ch_n, parents, g) in [
        (&a_b, 1u32, vec![root_b.clone()], 1u64),
        (&b_b, 2, vec![a_b.clone()], 30),
        (&d_b, 3, vec![b_b.clone()], 20),
        (&m_b, 4, vec![d_b.clone()], 50),
    ] {
        meta.put_commit(
            "ord-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }

    let a = CommitId::from_bytes(&a_b);
    let b = CommitId::from_bytes(&b_b);
    let d = CommitId::from_bytes(&d_b);
    let m = CommitId::from_bytes(&m_b);

    let jj_store = make_jj_store(&store, "ord-repo", "ord-proj");
    let idx = ServerIndex::with_project_id(store, "ord-repo".to_string(), "ord-proj".to_string());

    let db_ids = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::Commits(vec![d.clone(), b.clone()]),
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(db_ids, vec![d.clone(), b.clone()]);

    let graph_rs = idx
        .evaluate_revset(
            &ResolvedExpression::Commits(vec![m.clone(), b.clone(), d.clone()]),
            &jj_store,
        )
        .unwrap();
    let graph_nodes: Vec<GraphNode<CommitId>> =
        graph_rs.stream_graph().try_collect().await.unwrap();
    let order: Vec<CommitId> = graph_nodes.iter().map(|(id, _)| id.clone()).collect();
    assert_eq!(order, vec![m.clone(), d.clone(), b.clone()]);
    assert_eq!(graph_nodes[0].1, vec![GraphEdge::direct(d.clone())]);
    assert_eq!(graph_nodes[1].1, vec![GraphEdge::direct(b.clone())]);
    assert_eq!(graph_nodes[2].1, vec![GraphEdge::missing(a)]);
}

/// Regression test for sticky error handling in `ContainingHandle::contains` (second call
/// after budget exhaustion must keep returning `Err`, never `Ok(false)`) and chunked
/// head-fetch budget enforcement in `ServerChangeIdIndex::build_index`.
#[tokio::test]
async fn test_containing_fn_sticky_error_and_change_id_head_fetch_budget() {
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
        .register_repo_in_project("sticky-repo", Some("sticky-proj"), None)
        .await
        .unwrap();

    let mut parent = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut chain = Vec::new();
    for i in 1..=30u32 {
        let cid = make_commit_id_u32(i);
        let chid = make_change_id_u32(i);
        counting_meta
            .put_commit(
                "sticky-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![parent]),
                u64::from(i),
            )
            .await
            .unwrap();
        chain.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        parent = cid;
    }

    let head = chain.last().unwrap().0.clone();
    let oldest = chain[0].0.clone();
    let second_oldest = chain[1].0.clone();
    let jj_store = make_jj_store(&store, "sticky-repo", "sticky-proj");
    let tight_budget = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 5,
        max_total_walk_visits: 5,
        ..IndexWalkLimits::default()
    });
    let idx = ServerIndex::with_budget_and_project(
        store.clone(),
        "sticky-repo".to_string(),
        "sticky-proj".to_string(),
        tight_budget,
    );

    let rs = idx
        .evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![head])),
                generation: GENERATION_RANGE_FULL,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap();
    let contains = rs.containing_fn();

    // First call hits budget limit -> Err(IndexWalkBudgetExceeded).
    let err1 = contains(&oldest).await.unwrap_err();
    match err1 {
        RevsetEvaluationError::Other(source) => {
            assert!(
                source.downcast_ref::<IndexWalkBudgetExceeded>().is_some(),
                "expected IndexWalkBudgetExceeded on first call, got {source:?}"
            );
        }
        other => panic!("expected RevsetEvaluationError::Other, got {other:?}"),
    }

    // Second call must STILL return Err (never silently return Ok(false)).
    let err2 = contains(&second_oldest).await.unwrap_err();
    match err2 {
        RevsetEvaluationError::Other(source) => {
            assert!(
                source.downcast_ref::<IndexWalkBudgetExceeded>().is_some(),
                "expected sticky IndexWalkBudgetExceeded on second call, got {source:?}"
            );
        }
        other => panic!("expected RevsetEvaluationError::Other on second call, got {other:?}"),
    }

    // `ServerChangeIdIndex::build_index` must charge `IndexWalkBudget` across 64-head chunks
    // BEFORE fetching all heads.
    let mut many_heads = Vec::with_capacity(200);
    for i in 100..300u32 {
        let cid = make_commit_id_u32(i);
        let chid = make_change_id_u32(i);
        counting_meta
            .put_commit(
                "sticky-proj",
                &cid,
                &synthetic_proto_commit(
                    &cid,
                    &chid,
                    vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                ),
                1,
            )
            .await
            .unwrap();
        many_heads.push(CommitId::from_bytes(&cid));
    }
    let head_budget_idx = ServerIndex::with_budget_and_project(
        store,
        "sticky-repo".to_string(),
        "sticky-proj".to_string(),
        IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 50,
            max_total_walk_visits: 50,
            ..IndexWalkLimits::default()
        }),
    );
    counting_meta.reset_commit_reads();
    let cid_idx = head_budget_idx
        .change_id_index(&mut many_heads.iter())
        .unwrap();
    let err = cid_idx
        .resolve_prefix(&HexPrefix::from_id(&chain[0].1))
        .await
        .unwrap_err();
    match err {
        IndexError::Other(source) => {
            assert!(
                source.downcast_ref::<IndexWalkBudgetExceeded>().is_some(),
                "expected IndexWalkBudgetExceeded from change_id head fetch, got {source:?}"
            );
        }
        other => panic!("expected IndexError::Other, got {other:?}"),
    }
    assert_eq!(
        counting_meta.commit_reads(),
        0,
        "head chunk exceeding budget must fail BEFORE querying MetadataStore"
    );
}

/// Regression test for `DagRange` (`B::D`, `B+`), `MergePoint`, and `Roots` over
/// non-monotonic graphs where `gen(D) <= gen(B)` (`root(0) <- B(5) <- L(0) <- D(1)`,
/// `B(5) <- D(1)`, and `B(5) <- D(5)`). Must preserve `StreamEvent::Unordered` and check
/// 1-hop parent monotonicity before pruning at `min_root_gen`, never dropping `D`.
#[tokio::test]
async fn test_dag_range_children_and_merge_point_preserve_unordered_and_check_first_hop() {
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
        .register_repo_in_project("dag-inv-repo", Some("dag-inv-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();

    // Graph 1: root(0) <- B1(5) <- L1(0) <- D1(1), plus side branch root(0) <- C1(2) <- D1(1)
    let b1_b = make_commit_id_u32(101);
    let c1_b = make_commit_id_u32(102);
    let l1_b = make_commit_id_u32(103);
    let d1_b = make_commit_id_u32(104);
    for (cid, ch_n, parents, g) in [
        (&b1_b, 101u32, vec![root_b.clone()], 5u64),
        (&c1_b, 102, vec![root_b.clone()], 2),
        (&l1_b, 103, vec![b1_b.clone()], 0),
        (&d1_b, 104, vec![l1_b.clone(), c1_b.clone()], 1),
    ] {
        meta.put_commit(
            "dag-inv-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }

    // Graph 2: root(0) <- B2(5) <- D2(1)
    let b2_b = make_commit_id_u32(201);
    let d2_b = make_commit_id_u32(202);
    for (cid, ch_n, parents, g) in [
        (&b2_b, 201u32, vec![root_b.clone()], 5u64),
        (&d2_b, 202, vec![b2_b.clone()], 1),
    ] {
        meta.put_commit(
            "dag-inv-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }

    // Graph 3: root(0) <- B3(5) <- D3(5)
    let b3_b = make_commit_id_u32(301);
    let d3_b = make_commit_id_u32(302);
    for (cid, ch_n, parents, g) in [
        (&b3_b, 301u32, vec![root_b.clone()], 5u64),
        (&d3_b, 302, vec![b3_b.clone()], 5),
    ] {
        meta.put_commit(
            "dag-inv-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }

    let b1 = CommitId::from_bytes(&b1_b);
    let c1 = CommitId::from_bytes(&c1_b);
    let l1 = CommitId::from_bytes(&l1_b);
    let d1 = CommitId::from_bytes(&d1_b);
    let b2 = CommitId::from_bytes(&b2_b);
    let d2 = CommitId::from_bytes(&d2_b);
    let b3 = CommitId::from_bytes(&b3_b);
    let d3 = CommitId::from_bytes(&d3_b);

    let jj_store = make_jj_store(&store, "dag-inv-repo", "dag-inv-proj");
    let idx = ServerIndex::with_project_id(
        store,
        "dag-inv-repo".to_string(),
        "dag-inv-proj".to_string(),
    );

    let eval_ids = |expr: ResolvedExpression| {
        let idx = idx.clone();
        let jj_store = Arc::clone(&jj_store);
        async move {
            collect_revset_ids(idx.evaluate_revset(&expr, &jj_store).unwrap().as_ref())
                .await
                .unwrap()
        }
    };

    // Graph 1: B1(5) <- L1(0) <- D1(1)
    assert_eq!(
        eval_ids(ResolvedExpression::DagRange {
            roots: Box::new(ResolvedExpression::Commits(vec![b1.clone()])),
            heads: Box::new(ResolvedExpression::Commits(vec![d1.clone()])),
            generation_from_roots: GENERATION_RANGE_FULL,
        })
        .await,
        vec![d1.clone(), l1.clone(), b1.clone()]
    );
    assert_eq!(
        eval_ids(ResolvedExpression::DagRange {
            roots: Box::new(ResolvedExpression::Commits(vec![b1.clone()])),
            heads: Box::new(ResolvedExpression::Commits(vec![d1.clone()])),
            generation_from_roots: 1..2,
        })
        .await,
        vec![l1.clone()]
    );
    assert_eq!(
        eval_ids(ResolvedExpression::MergePoint {
            roots: Box::new(ResolvedExpression::Commits(vec![b1.clone(), d1.clone()])),
            visible_heads: Box::new(ResolvedExpression::Commits(vec![d1.clone()])),
        })
        .await,
        vec![d1.clone()]
    );
    // Ordered roots `[B1, C1]` with unordered visible head `[D1]` -> MergePoint is `[D1]`.
    assert_eq!(
        eval_ids(ResolvedExpression::MergePoint {
            roots: Box::new(ResolvedExpression::Commits(vec![b1.clone(), c1])),
            visible_heads: Box::new(ResolvedExpression::Commits(vec![d1.clone()])),
        })
        .await,
        vec![d1.clone()]
    );
    assert_eq!(
        eval_ids(ResolvedExpression::Roots(Box::new(
            ResolvedExpression::Commits(vec![b1.clone(), d1.clone()]),
        )))
        .await,
        vec![b1]
    );

    // Graph 2: B2(5) <- D2(1) and Graph 3: B3(5) <- D3(5)
    for (label, b, d) in [("B(5)<-D(1)", b2, d2), ("B(5)<-D(5)", b3, d3)] {
        assert_eq!(
            eval_ids(ResolvedExpression::DagRange {
                roots: Box::new(ResolvedExpression::Commits(vec![b.clone()])),
                heads: Box::new(ResolvedExpression::Commits(vec![d.clone()])),
                generation_from_roots: GENERATION_RANGE_FULL,
            })
            .await,
            vec![d.clone(), b.clone()],
            "{label}: B::D"
        );
        assert_eq!(
            eval_ids(ResolvedExpression::DagRange {
                roots: Box::new(ResolvedExpression::Commits(vec![b.clone()])),
                heads: Box::new(ResolvedExpression::Commits(vec![d.clone()])),
                generation_from_roots: 1..2,
            })
            .await,
            vec![d.clone()],
            "{label}: B+"
        );
        assert_eq!(
            eval_ids(ResolvedExpression::MergePoint {
                roots: Box::new(ResolvedExpression::Commits(vec![b.clone(), d.clone()])),
                visible_heads: Box::new(ResolvedExpression::Commits(vec![d.clone()])),
            })
            .await,
            vec![d.clone()],
            "{label}: MergePoint(B, D)"
        );
        assert_eq!(
            eval_ids(ResolvedExpression::Roots(Box::new(
                ResolvedExpression::Commits(vec![b.clone(), d]),
            )))
            .await,
            vec![b],
            "{label}: Roots(B, D)"
        );
    }
}

/// Regression test for `eval_ancestors_or_range_stream` and `eval_heads_range_stream`:
/// 1. `Ancestors { heads: Commits([A, B]), generation: 0..1 }` on `B(5) <- A(4)` must return
///    `[A, B]` (never `[B, A]`).
/// 2. `Ancestors { heads: Commits([M, B]), parents_range: 0..1 }` on `M(4) -> [P0(2), B(5)]`
///    must return `[M, B, P0, root]` and `stream_graph()` must emit `GraphEdge::direct(B)`.
#[tokio::test]
async fn test_ancestors_gen0_1_and_first_ancestors_preserve_dag_order_and_graph_edges() {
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
        .register_repo_in_project("anc-ord-repo", Some("anc-ord-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let root = CommitId::from_bytes(&root_b);

    // Graph 1: root(0) <- B(5) <- A(4) (parent bytes > child bytes to catch naive sorting)
    let b_b = make_commit_id_u32(500);
    let a_b = make_commit_id_u32(100);
    for (cid, ch_n, parents, g) in [
        (&b_b, 1u32, vec![root_b.clone()], 5u64),
        (&a_b, 2, vec![b_b.clone()], 4),
    ] {
        meta.put_commit(
            "anc-ord-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }

    // Graph 2: M(4) -> [P0(2), B2(5)], P0(2) -> root(0), B2(5) -> root(0)
    let b2_b = make_commit_id_u32(600);
    let p0_b = make_commit_id_u32(400);
    let m_b = make_commit_id_u32(200);
    for (cid, ch_n, parents, g) in [
        (&b2_b, 10u32, vec![root_b.clone()], 5u64),
        (&p0_b, 11, vec![root_b.clone()], 2),
        (&m_b, 12, vec![p0_b.clone(), b2_b.clone()], 4),
    ] {
        meta.put_commit(
            "anc-ord-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }

    let a = CommitId::from_bytes(&a_b);
    let b = CommitId::from_bytes(&b_b);
    let b2 = CommitId::from_bytes(&b2_b);
    let p0 = CommitId::from_bytes(&p0_b);
    let m = CommitId::from_bytes(&m_b);

    let jj_store = make_jj_store(&store, "anc-ord-repo", "anc-ord-proj");
    let idx = ServerIndex::with_project_id(
        store,
        "anc-ord-repo".to_string(),
        "anc-ord-proj".to_string(),
    );

    // 1. `Ancestors { heads: Commits([A, B]), generation: 0..1 }` -> `[A, B]`
    let gen01 = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![a.clone(), b.clone()])),
                generation: 0..1,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(gen01, vec![a.clone(), b.clone()]);

    // `HeadsRange` over the same inverted pair must return `[A]`.
    let hr_ab = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::HeadsRange {
                roots: Box::new(ResolvedExpression::Commits(vec![root.clone()])),
                heads: Box::new(ResolvedExpression::Commits(vec![a.clone(), b])),
                parents_range: PARENTS_RANGE_FULL,
                filter: None,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(hr_ab, vec![a]);

    // 2. `Ancestors { heads: Commits([M, B2]), parents_range: 0..1 }` -> `[M, B2, P0, root]`
    //    with `stream_graph()` emitting `GraphEdge::direct(B2)` on `M`.
    let first_anc_rs = idx
        .evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![m.clone(), b2.clone()])),
                generation: GENERATION_RANGE_FULL,
                parents_range: 0..1,
            },
            &jj_store,
        )
        .unwrap();
    let first_anc_ids = collect_revset_ids(first_anc_rs.as_ref()).await.unwrap();
    assert_eq!(
        first_anc_ids,
        vec![m.clone(), b2.clone(), p0.clone(), root.clone()]
    );

    let graph_nodes: Vec<GraphNode<CommitId>> =
        first_anc_rs.stream_graph().try_collect().await.unwrap();
    let graph_order: Vec<CommitId> = graph_nodes.iter().map(|(id, _)| id.clone()).collect();
    assert_eq!(
        graph_order,
        vec![m.clone(), b2.clone(), p0.clone(), root.clone()]
    );
    assert_eq!(
        graph_nodes[0].1,
        vec![GraphEdge::direct(p0.clone()), GraphEdge::direct(b2.clone())]
    );

    let hr_first_anc = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::HeadsRange {
                roots: Box::new(ResolvedExpression::Commits(vec![root])),
                heads: Box::new(ResolvedExpression::Commits(vec![m.clone(), b2])),
                parents_range: 0..1,
                filter: None,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(hr_first_anc, vec![m]);
}

/// Regression test asserting 0 `MetadataStore` reads when `Commits(many_ids)` exceeds
/// `max_walk_commits`, plus budgeted `next_parents` expansion in `ServerChangeIdIndex`.
#[tokio::test]
async fn test_commits_and_change_id_parents_enforce_budget_before_store_reads() {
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
    let mut many_ids = Vec::with_capacity(100);
    let mut many_raw = Vec::with_capacity(80);
    for i in 1..=100u32 {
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

    let jj_store = make_jj_store(&store, "budget-repo", "budget-proj");
    let tight_idx = ServerIndex::with_budget_and_project(
        store.clone(),
        "budget-repo".to_string(),
        "budget-proj".to_string(),
        IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 20,
            max_total_walk_visits: 20,
            ..IndexWalkLimits::default()
        }),
    );

    counting_meta.reset_commit_reads();
    let err = collect_revset_ids(
        tight_idx
            .evaluate_revset(&ResolvedExpression::Commits(many_ids), &jj_store)
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap_err();
    match err {
        RevsetEvaluationError::Other(source) => {
            let exceeded = source
                .downcast_ref::<IndexWalkBudgetExceeded>()
                .unwrap_or_else(|| panic!("expected IndexWalkBudgetExceeded, got {source:?}"));
            assert_eq!(exceeded.limit, 20);
        }
        other => panic!("expected RevsetEvaluationError::Other, got {other:?}"),
    }
    assert_eq!(
        counting_meta.commit_reads(),
        0,
        "Commits(many_ids) exceeding max_walk_commits must issue 0 MetadataStore reads"
    );

    // `ServerChangeIdIndex` expanding an 80-parent head under a 50-commit budget must fetch
    // only the head (1 store read) and fail BEFORE fetching `next_parents`.
    let cid_budget_idx = ServerIndex::with_budget_and_project(
        store,
        "budget-repo".to_string(),
        "budget-proj".to_string(),
        IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 50,
            max_total_walk_visits: 50,
            ..IndexWalkLimits::default()
        }),
    );
    counting_meta.reset_commit_reads();
    let cid_idx = cid_budget_idx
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

/// Regression test for:
/// 1. `edges_from_external_commit` single-charge accounting (no double-charge on unwind).
/// 2. `edges_from_external_commit` immediate cycle detection returning `StoreError::Corruption`.
/// 3. `ContainingHandle` sticky `StoreError::DeadlineExceeded` replay preserving downcast.
#[tokio::test]
async fn test_external_graph_cycle_single_charge_and_containing_sticky_deadline() {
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
        .register_repo_in_project("ext-repo", Some("ext-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let root = CommitId::from_bytes(&root_b);

    // 1. Linear chain: root(0) <- A(1) <- E1(2) <- ... <- E10(11) <- H(12)
    let mut parent = root_b.clone();
    let mut chain = Vec::new();
    for i in 1..=12u32 {
        let cid = make_commit_id_u32(i);
        let chid = make_change_id_u32(i);
        counting_meta
            .put_commit(
                "ext-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![parent]),
                u64::from(i),
            )
            .await
            .unwrap();
        chain.push(CommitId::from_bytes(&cid));
        parent = cid;
    }
    let a = chain[0].clone();
    let h = chain[11].clone();

    let jj_store = make_jj_store(&store, "ext-repo", "ext-proj");
    let single_charge_budget = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 11,
        max_total_walk_visits: 15,
        ..IndexWalkLimits::default()
    });
    let idx = ServerIndex::with_budget_and_project(
        store.clone(),
        "ext-repo".to_string(),
        "ext-proj".to_string(),
        single_charge_budget.clone(),
    );

    // 10 external commits between H and A plus `root` below A: `order_commit_ids([H, A])`
    // charges 3 (`H, A, E10`) and `edges_from_external_commit` charges 11 (1 per external
    // commit, not 20 with double-charging on unwind).
    let graph_nodes: Vec<GraphNode<CommitId>> = idx
        .evaluate_revset(
            &ResolvedExpression::Commits(vec![h.clone(), a.clone()]),
            &jj_store,
        )
        .unwrap()
        .stream_graph()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(
        graph_nodes,
        vec![
            (h.clone(), vec![GraphEdge::indirect(a.clone())]),
            (a.clone(), vec![GraphEdge::missing(root)]),
        ]
    );
    assert_eq!(single_charge_budget.total_visits(), 14);

    // 2. Cycle among external commits: HC(10) -> E0(8) -> E1(0) -> E2(0) -> E1(0), with A(1)
    //    in the revset so `Commits([HC, A])` emits `Ordered` and `stream_graph` walks into
    //    `edges_from_external_commit(E0)`.
    let e1_b = make_commit_id_u32(501);
    let e2_b = make_commit_id_u32(502);
    let e0_b = make_commit_id_u32(503);
    let hc_b = make_commit_id_u32(504);
    for (cid, ch_n, parents, g) in [
        (&e1_b, 501u32, vec![e2_b.clone()], 0u64),
        (&e2_b, 502, vec![e1_b.clone()], 0),
        (&e0_b, 503, vec![e1_b.clone()], 8),
        (&hc_b, 504, vec![e0_b.clone()], 10),
    ] {
        counting_meta
            .put_commit(
                "ext-proj",
                cid,
                &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
                g,
            )
            .await
            .unwrap();
    }
    let hc = CommitId::from_bytes(&hc_b);
    let cycle_budget = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 100,
        max_total_walk_visits: 100,
        ..IndexWalkLimits::default()
    });
    let cycle_idx = ServerIndex::with_budget_and_project(
        store.clone(),
        "ext-repo".to_string(),
        "ext-proj".to_string(),
        cycle_budget.clone(),
    );
    let cycle_err = cycle_idx
        .evaluate_revset(&ResolvedExpression::Commits(vec![hc, a.clone()]), &jj_store)
        .unwrap()
        .stream_graph()
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    assert_is_corruption_err(&cycle_err, "edges_from_external_commit cycle");
    assert!(
        cycle_budget.total_visits() <= 10,
        "cycle must fast-fail immediately, got {} visits",
        cycle_budget.total_visits()
    );

    // 3. `ContainingHandle` sticky `StoreError::DeadlineExceeded` replay.
    let deadline_idx =
        ServerIndex::with_project_id(store, "ext-repo".to_string(), "ext-proj".to_string());
    let rs = deadline_idx
        .evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![h])),
                generation: GENERATION_RANGE_FULL,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap();
    let contains = rs.containing_fn();

    counting_meta.set_fail_batch_with_deadline(true);
    let err1 = contains(&a).await.unwrap_err();
    match err1 {
        RevsetEvaluationError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::DeadlineExceeded(_))
                ),
                "expected StoreError::DeadlineExceeded on first call, got {source:?}"
            );
        }
        other => panic!("expected RevsetEvaluationError::Other, got {other:?}"),
    }

    counting_meta.set_fail_batch_with_deadline(false);
    counting_meta.reset_commit_reads();
    let err2 = contains(&chain[1]).await.unwrap_err();
    match err2 {
        RevsetEvaluationError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::DeadlineExceeded(_))
                ),
                "expected sticky StoreError::DeadlineExceeded on replay, got {source:?}"
            );
        }
        other => panic!("expected RevsetEvaluationError::Other on replay, got {other:?}"),
    }
    assert_eq!(
        counting_meta.commit_reads(),
        0,
        "sticky DeadlineExceeded replay must not re-query MetadataStore"
    );
}

/// Regression test verifying `stream_graph` enforces `max_walk_commits` before issuing parent
/// `MetadataStore` reads for both external and `first_ancestors` internal octopus merges.
#[tokio::test]
async fn test_stream_graph_octopus_parents_enforce_budget_before_store_reads() {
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
        .register_repo_in_project("graph-budget-repo", Some("graph-budget-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut parent_bytes = Vec::with_capacity(80);
    for i in 1..=80u32 {
        let cid = make_commit_id_u32(i);
        let chid = make_change_id_u32(i);
        counting_meta
            .put_commit(
                "graph-budget-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![root_b.clone()]),
                1,
            )
            .await
            .unwrap();
        parent_bytes.push(cid);
    }
    let p1 = CommitId::from_bytes(&parent_bytes[0]);

    let octopus_b = make_commit_id_u32(900);
    counting_meta
        .put_commit(
            "graph-budget-proj",
            &octopus_b,
            &synthetic_proto_commit(&octopus_b, &make_change_id_u32(900), parent_bytes),
            2,
        )
        .await
        .unwrap();

    let head_b = make_commit_id_u32(901);
    counting_meta
        .put_commit(
            "graph-budget-proj",
            &head_b,
            &synthetic_proto_commit(&head_b, &make_change_id_u32(901), vec![octopus_b]),
            3,
        )
        .await
        .unwrap();
    let head = CommitId::from_bytes(&head_b);
    let jj_store = make_jj_store(&store, "graph-budget-repo", "graph-budget-proj");

    // 1. External octopus merge (`edges_from_external_commit` parent batch fetch).
    let ext_idx = ServerIndex::with_budget_and_project(
        store.clone(),
        "graph-budget-repo".to_string(),
        "graph-budget-proj".to_string(),
        IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 20,
            max_total_walk_visits: 30,
            ..IndexWalkLimits::default()
        }),
    );
    counting_meta.reset_commit_reads();
    let ext_err = ext_idx
        .evaluate_revset(
            &ResolvedExpression::Commits(vec![head.clone(), p1]),
            &jj_store,
        )
        .unwrap()
        .stream_graph()
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    match ext_err {
        RevsetEvaluationError::Other(source) => {
            let exceeded = source
                .downcast_ref::<IndexWalkBudgetExceeded>()
                .unwrap_or_else(|| panic!("expected IndexWalkBudgetExceeded, got {source:?}"));
            assert_eq!(exceeded.limit, 20);
        }
        other => panic!("expected RevsetEvaluationError::Other, got {other:?}"),
    }
    assert_eq!(
        counting_meta.commit_reads(),
        2,
        "external octopus merge parents exceeding max_walk_commits must only read [H, P1] and [O] batches before failing"
    );

    // 2. Internal octopus merge reached via `first_ancestors` (`new_edges_from_internal_commit`).
    let first_anc_idx = ServerIndex::with_budget_and_project(
        store,
        "graph-budget-repo".to_string(),
        "graph-budget-proj".to_string(),
        IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 20,
            max_total_walk_visits: 30,
            ..IndexWalkLimits::default()
        }),
    );
    counting_meta.reset_commit_reads();
    let first_anc_err = first_anc_idx
        .evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![head])),
                generation: GENERATION_RANGE_FULL,
                parents_range: 0..1,
            },
            &jj_store,
        )
        .unwrap()
        .stream_graph()
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    match first_anc_err {
        RevsetEvaluationError::Other(source) => {
            let exceeded = source
                .downcast_ref::<IndexWalkBudgetExceeded>()
                .unwrap_or_else(|| panic!("expected IndexWalkBudgetExceeded, got {source:?}"));
            assert_eq!(exceeded.limit, 20);
        }
        other => panic!("expected RevsetEvaluationError::Other, got {other:?}"),
    }
    assert_eq!(
        counting_meta.commit_reads(),
        3,
        "first_ancestors octopus parents exceeding max_walk_commits must fail before reading P2..P80"
    );
}

/// Regression tests for `MonotonicGenRange` detecting parent generation inversions even at leaf
/// depth (`next_ranges.is_empty()`) and on parent edges excluded by `parents_range`.
#[tokio::test]
async fn test_monotonic_gen_range_inversions_at_leaf_depth_and_outside_parents_range() {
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
        .register_repo_in_project("genrange-repo", Some("genrange-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();

    // Case 1: root(0) <- A(1) <- B(30) <- P0(20) <- H(50), heads = [H, B], generation = 0..2.
    // First-hop checks pass (`H(50)->P0(20)` and `B(30)->A(1)`). After emitting `H(50)` and
    // `B(30)`, `P0(20)` pops at leaf depth (`next_ranges` empty) and MUST check its parent
    // `B(30)` against `wanted_seen`, failing closed instead of emitting `[H, B, P0, A]`.
    let a1_b = make_commit_id_u32(101);
    let b1_b = make_commit_id_u32(102);
    let p0_1_b = make_commit_id_u32(103);
    let h1_b = make_commit_id_u32(104);
    for (cid, ch_n, parents, g) in [
        (&a1_b, 101u32, vec![root_b.clone()], 1u64),
        (&b1_b, 102, vec![a1_b.clone()], 30),
        (&p0_1_b, 103, vec![b1_b.clone()], 20),
        (&h1_b, 104, vec![p0_1_b.clone()], 50),
    ] {
        meta.put_commit(
            "genrange-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }
    let a1 = CommitId::from_bytes(&a1_b);
    let b1 = CommitId::from_bytes(&b1_b);
    let p0_1 = CommitId::from_bytes(&p0_1_b);
    let h1 = CommitId::from_bytes(&h1_b);

    let jj_store = make_jj_store(&store, "genrange-repo", "genrange-proj");
    let idx = ServerIndex::with_project_id(
        store.clone(),
        "genrange-repo".to_string(),
        "genrange-proj".to_string(),
    );

    let err_leaf = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![h1.clone(), b1.clone()])),
                generation: 0..2,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap_err();
    assert_is_corruption_err(
        &err_leaf,
        "MonotonicGenRange leaf-depth parent inversion must fail closed post-yield",
    );

    // Same graph with `generation: 1..2`: `H` and `B` are skipped at depth 0, so the inversion at
    // `P0` is discovered before any item is yielded and routes cleanly to Kahn fallback `[P0, A]`.
    let fallback_leaf = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![h1, b1])),
                generation: 1..2,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(fallback_leaf, vec![p0_1, a1]);

    // Case 2: generation = 0..3, parents_range = 0..1 on:
    //   A(1) -> [root(0)], Q0(10) -> [A(1)], B(30) -> [A(1)],
    //   P0(20) -> [Q0(10), B(30)], H(50) -> [P0(20), B(30)], heads = [H, B].
    // `P0`'s inverted parent `B(30)` is parent index 1 (outside `parents_range: 0..1`), so
    // checking every `p in &node.parents` against `wanted_seen` catches it and fails closed
    // instead of emitting `[H, B, P0, Q0, A]`.
    let a2_b = make_commit_id_u32(201);
    let q0_2_b = make_commit_id_u32(202);
    let b2_b = make_commit_id_u32(203);
    let p0_2_b = make_commit_id_u32(204);
    let h2_b = make_commit_id_u32(205);
    let root_id = CommitId::from_bytes(&root_b);
    for (cid, ch_n, parents, g) in [
        (&a2_b, 201u32, vec![root_b], 1u64),
        (&q0_2_b, 202, vec![a2_b.clone()], 10),
        (&b2_b, 203, vec![a2_b.clone()], 30),
        (&p0_2_b, 204, vec![q0_2_b.clone(), b2_b.clone()], 20),
        (&h2_b, 205, vec![p0_2_b.clone(), b2_b.clone()], 50),
    ] {
        meta.put_commit(
            "genrange-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }
    let a2 = CommitId::from_bytes(&a2_b);
    let q0_2 = CommitId::from_bytes(&q0_2_b);
    let b2 = CommitId::from_bytes(&b2_b);
    let p0_2 = CommitId::from_bytes(&p0_2_b);
    let h2 = CommitId::from_bytes(&h2_b);

    let err_outside = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![h2.clone(), b2.clone()])),
                generation: 0..3,
                parents_range: 0..1,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap_err();
    assert_is_corruption_err(
        &err_outside,
        "MonotonicGenRange parent inversion outside parents_range must fail closed post-yield",
    );

    // Pre-yield (`generation: 1..3`, `parents_range: 0..1`) falls back cleanly in valid
    // reverse-topological order (`P0` before `Q0`, `A`, and `root` at depth 2 from `B`).
    let fallback_outside = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![h2, b2])),
                generation: 1..3,
                parents_range: 0..1,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap();
    let expected_set: HashSet<CommitId> = [p0_2, q0_2, a2, root_id].into_iter().collect();
    assert_eq!(
        fallback_outside.iter().cloned().collect::<HashSet<_>>(),
        expected_set
    );
    assert_valid_reverse_topo(&idx, &fallback_outside, "MonotonicGenRange fallback case 2").await;
}

/// Regression test verifying that all three generation-range walkers (`MonotonicGenRange`,
/// `materialize_range_fallback`, and `eval_dag_range_ids`) bound `GenRangeItem` interval
/// propagations and fail closed with `StoreError::ResourceExhausted` on an odd-jump multi-parent
/// DAG well below `DEFAULT_MAX_WALK_COMMITS`, while returning exact results below the cap.
#[tokio::test]
async fn test_gen_range_propagation_cap_bounds_all_three_walkers_on_odd_jump_dag() {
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
        .register_repo_in_project("oddjump-repo", Some("oddjump-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let root_id = CommitId::from_bytes(&root_b);

    // Build a 220-commit monotonic DAG where commit `i` has odd-offset parents
    // `i - 1, i - 3, i - 5, ...` so every path from `head` to `c[k]` shares the same parity
    // and single-width `GenRangeItem` intervals cannot merge. Total propagations (~437k) exceed
    // `MAX_REVSET_GEN_RANGE_PROPAGATIONS` (262,144) while distinct commits (220) stay far below
    // `MAX_ANCESTRY_WALK_COMMITS` (4,096).
    const N: usize = 220;
    let mut raw_ids: Vec<Vec<u8>> = Vec::with_capacity(N);
    let mut commit_ids: Vec<CommitId> = Vec::with_capacity(N);
    for i in 0..N {
        let cid_b = make_commit_id_u32((i + 1) as u32);
        let chid_b = make_change_id_u32((i + 1) as u32);
        let parents = if i == 0 {
            vec![root_b.clone()]
        } else {
            let mut ps = Vec::with_capacity(i.div_ceil(2));
            let mut step = 1usize;
            while step <= i {
                ps.push(raw_ids[i - step].clone());
                step += 2;
            }
            ps
        };
        meta.put_commit(
            "oddjump-proj",
            &cid_b,
            &synthetic_proto_commit(&cid_b, &chid_b, parents),
            (i + 1) as u64,
        )
        .await
        .unwrap();
        commit_ids.push(CommitId::from_bytes(&cid_b));
        raw_ids.push(cid_b);
    }

    // Legacy `generation == 0` heads routed directly to `materialize_range_fallback` without
    // polluting the monotonic DAG beneath `commit_ids[10]` or `commit_ids[N - 1]`.
    let legacy_small_b = make_commit_id_u32(10_001);
    meta.put_commit(
        "oddjump-proj",
        &legacy_small_b,
        &synthetic_proto_commit(
            &legacy_small_b,
            &make_change_id_u32(10_001),
            vec![raw_ids[10].clone()],
        ),
        0,
    )
    .await
    .unwrap();
    let legacy_small = CommitId::from_bytes(&legacy_small_b);

    let legacy_big_b = make_commit_id_u32(10_002);
    meta.put_commit(
        "oddjump-proj",
        &legacy_big_b,
        &synthetic_proto_commit(
            &legacy_big_b,
            &make_change_id_u32(10_002),
            vec![raw_ids[N - 1].clone()],
        ),
        0,
    )
    .await
    .unwrap();
    let legacy_big = CommitId::from_bytes(&legacy_big_b);

    let jj_store = make_jj_store(&store, "oddjump-repo", "oddjump-proj");
    let idx = ServerIndex::with_project_id(
        store,
        "oddjump-repo".to_string(),
        "oddjump-proj".to_string(),
    );

    // Sanity check below the cap: deduplicated `MonotonicGenRange`, `materialize_range_fallback`,
    // and `eval_dag_range_ids` all agree on the exact multi-path parity results on `c[0..=10]`.
    let expected_anc = vec![
        commit_ids[5].clone(),
        commit_ids[3].clone(),
        commit_ids[1].clone(),
        root_id,
    ];
    let mono_small = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![commit_ids[10].clone()])),
                generation: 5..6,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(mono_small, expected_anc);

    let fallback_small = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![legacy_small])),
                generation: 6..7,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(fallback_small, expected_anc);

    let dag_small = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::DagRange {
                roots: Box::new(ResolvedExpression::Commits(vec![commit_ids[0].clone()])),
                heads: Box::new(ResolvedExpression::Commits(vec![commit_ids[10].clone()])),
                generation_from_roots: 5..6,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(
        dag_small,
        vec![
            commit_ids[9].clone(),
            commit_ids[7].clone(),
            commit_ids[5].clone(),
        ]
    );

    let assert_propagation_exhausted = |err: RevsetEvaluationError, label: &str| match err {
        RevsetEvaluationError::Other(source) => match source.downcast_ref::<StoreError>() {
            Some(StoreError::ResourceExhausted(msg)) => {
                assert!(
                    msg.contains(&revset::MAX_REVSET_GEN_RANGE_PROPAGATIONS.to_string()),
                    "{label}: expected propagation cap in message, got: {msg}"
                );
            }
            other => panic!(
                "{label}: expected StoreError::ResourceExhausted, got {other:?} (raw: {source:?})"
            ),
        },
        other => panic!("{label}: expected RevsetEvaluationError::Other, got {other:?}"),
    };

    // 1. `MonotonicGenRange` (`parents(head, 200)` on monotonic commits).
    let mono_err = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![commit_ids[N - 1].clone()])),
                generation: 200..201,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap_err();
    assert_propagation_exhausted(mono_err, "MonotonicGenRange odd-jump DAG");

    // 2. `materialize_range_fallback` (`parents(legacy_head, 201)` via Kahn fallback).
    let fallback_err = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![legacy_big])),
                generation: 201..202,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap_err();
    assert_propagation_exhausted(fallback_err, "materialize_range_fallback odd-jump DAG");

    // 3. `eval_dag_range_ids` (`children(root, 200)`).
    let dag_err = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::DagRange {
                roots: Box::new(ResolvedExpression::Commits(vec![commit_ids[0].clone()])),
                heads: Box::new(ResolvedExpression::Commits(vec![commit_ids[N - 1].clone()])),
                generation_from_roots: 200..201,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap_err();
    assert_propagation_exhausted(dag_err, "eval_dag_range_ids odd-jump DAG");
}

/// Regression test verifying `ContainingError::from_revset_err` preserves both `StoreError` and
/// `IndexWalkBudgetExceeded` wrapped inside
/// `RevsetEvaluationError::Backend(BackendError::Other(IndexError::Other(...).into()))`.
#[test]
fn test_containing_error_preserves_typed_errors_through_backend_index_other() {
    for err in [
        StoreError::Unavailable("backend down".into()),
        StoreError::PermissionDenied("denied".into()),
        StoreError::DeadlineExceeded("timeout".into()),
        StoreError::Corruption("corrupt".into()),
        StoreError::ResourceExhausted("quota".into()),
    ] {
        let expected_discriminant = std::mem::discriminant(&err);
        let wrapped = RevsetEvaluationError::Backend(jj_lib::backend::BackendError::Other(
            jj_lib::index::IndexError::Other(Box::new(err)).into(),
        ));
        let replayed = revset::ContainingError::from_revset_err(&wrapped).to_revset_err();
        match replayed {
            RevsetEvaluationError::Other(source) => {
                let store_err = source
                    .downcast_ref::<StoreError>()
                    .expect("expected preserved StoreError through BackendError->IndexError");
                assert_eq!(std::mem::discriminant(store_err), expected_discriminant);
            }
            other => panic!("expected RevsetEvaluationError::Other, got {other:?}"),
        }
    }

    for wrapped in [
        RevsetEvaluationError::Backend(jj_lib::backend::BackendError::Other(
            jj_lib::index::IndexError::Other(Box::new(IndexWalkBudgetExceeded::commit_visits(77)))
                .into(),
        )),
        RevsetEvaluationError::Other(Box::new(jj_lib::index::IndexError::Other(Box::new(
            IndexWalkBudgetExceeded::commit_visits(77),
        )))),
    ] {
        let replayed = revset::ContainingError::from_revset_err(&wrapped).to_revset_err();
        match replayed {
            RevsetEvaluationError::Other(source) => {
                let exceeded = source
                    .downcast_ref::<IndexWalkBudgetExceeded>()
                    .expect("expected preserved IndexWalkBudgetExceeded");
                assert_eq!(exceeded.limit, 77);
            }
            other => panic!("expected RevsetEvaluationError::Other, got {other:?}"),
        }
    }
}

/// `AsyncRead` wrapper that caps per-poll reads and counts every byte pulled from the stream.
struct CountingAsyncRead {
    inner: std::pin::Pin<Box<dyn futures::AsyncRead + Send>>,
    bytes_read: Arc<AtomicUsize>,
    max_chunk: usize,
}

impl futures::AsyncRead for CountingAsyncRead {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut [u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let cap = buf.len().min(self.max_chunk);
        match self.inner.as_mut().poll_read(cx, &mut buf[..cap]) {
            std::task::Poll::Ready(Ok(n)) => {
                self.bytes_read.fetch_add(n, Ordering::SeqCst);
                std::task::Poll::Ready(Ok(n))
            }
            other => other,
        }
    }
}

#[derive(Clone, Debug)]
enum InjectedReadFileError {
    None,
    IoDeadlineExceeded,
    Unsupported,
}

/// `jj_lib::backend::Backend` wrapper around [`ServerBackend`] that counts `write_file`,
/// `read_file`, `read_symlink`, and `read_tree` calls, optionally forbids all writes, tracks
/// streamed read bytes, and can inject `read_file` errors.
#[derive(Debug)]
struct GuardedTestBackend {
    inner: ServerBackend,
    forbid_writes: Arc<AtomicBool>,
    stall_tree_reads: Arc<AtomicBool>,
    write_file_calls: Arc<AtomicUsize>,
    file_read_calls: Arc<AtomicUsize>,
    symlink_read_calls: Arc<AtomicUsize>,
    tree_read_calls: Arc<AtomicUsize>,
    file_bytes_read: Arc<AtomicUsize>,
    read_chunk_cap: usize,
    injected_read_error: Arc<std::sync::Mutex<InjectedReadFileError>>,
    sync_symlink_sleep_ms: Arc<AtomicUsize>,
}

impl GuardedTestBackend {
    fn new(inner: ServerBackend) -> Self {
        Self {
            inner,
            forbid_writes: Arc::new(AtomicBool::new(false)),
            stall_tree_reads: Arc::new(AtomicBool::new(false)),
            write_file_calls: Arc::new(AtomicUsize::new(0)),
            file_read_calls: Arc::new(AtomicUsize::new(0)),
            symlink_read_calls: Arc::new(AtomicUsize::new(0)),
            tree_read_calls: Arc::new(AtomicUsize::new(0)),
            file_bytes_read: Arc::new(AtomicUsize::new(0)),
            read_chunk_cap: 64 * 1024,
            injected_read_error: Arc::new(std::sync::Mutex::new(InjectedReadFileError::None)),
            sync_symlink_sleep_ms: Arc::new(AtomicUsize::new(0)),
        }
    }
}

#[async_trait]
impl jj_lib::backend::Backend for GuardedTestBackend {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn commit_id_length(&self) -> usize {
        self.inner.commit_id_length()
    }
    fn change_id_length(&self) -> usize {
        self.inner.change_id_length()
    }
    fn root_commit_id(&self) -> &CommitId {
        self.inner.root_commit_id()
    }
    fn root_change_id(&self) -> &ChangeId {
        self.inner.root_change_id()
    }
    fn empty_tree_id(&self) -> &jj_lib::backend::TreeId {
        self.inner.empty_tree_id()
    }
    fn concurrency(&self) -> usize {
        self.inner.concurrency()
    }
    async fn read_file(
        &self,
        path: &jj_lib::repo_path::RepoPath,
        id: &jj_lib::backend::FileId,
    ) -> jj_lib::backend::BackendResult<std::pin::Pin<Box<dyn futures::AsyncRead + Send>>> {
        self.file_read_calls.fetch_add(1, Ordering::SeqCst);
        let injected = self.injected_read_error.lock().unwrap().clone();
        match injected {
            InjectedReadFileError::None => {}
            InjectedReadFileError::IoDeadlineExceeded => {
                let io_err = std::io::Error::other(StoreError::DeadlineExceeded(
                    "injected stream deadline".to_string(),
                ));
                return Err(jj_lib::backend::BackendError::ReadFile {
                    path: path.to_owned(),
                    id: id.clone(),
                    source: io_err.into(),
                });
            }
            InjectedReadFileError::Unsupported => {
                return Err(jj_lib::backend::BackendError::Unsupported(
                    "injected unsupported read".to_string(),
                ));
            }
        }
        let inner = self.inner.read_file(path, id).await?;
        Ok(Box::pin(CountingAsyncRead {
            inner,
            bytes_read: Arc::clone(&self.file_bytes_read),
            max_chunk: self.read_chunk_cap,
        }))
    }
    async fn write_file(
        &self,
        path: &jj_lib::repo_path::RepoPath,
        contents: &mut (dyn futures::AsyncRead + Send + Unpin),
    ) -> jj_lib::backend::BackendResult<jj_lib::backend::FileId> {
        self.write_file_calls.fetch_add(1, Ordering::SeqCst);
        if self.forbid_writes.load(Ordering::SeqCst) {
            return Err(jj_lib::backend::BackendError::Other(
                StoreError::PermissionDenied(
                    "read-only revset evaluation forbade write_file".into(),
                )
                .into(),
            ));
        }
        self.inner.write_file(path, contents).await
    }
    async fn read_symlink(
        &self,
        path: &jj_lib::repo_path::RepoPath,
        id: &jj_lib::backend::SymlinkId,
    ) -> jj_lib::backend::BackendResult<String> {
        self.symlink_read_calls.fetch_add(1, Ordering::SeqCst);
        let sleep_ms = self.sync_symlink_sleep_ms.load(Ordering::SeqCst);
        if sleep_ms > 0 {
            std::thread::sleep(std::time::Duration::from_millis(sleep_ms as u64));
        }
        self.inner.read_symlink(path, id).await
    }
    async fn write_symlink(
        &self,
        path: &jj_lib::repo_path::RepoPath,
        target: &str,
    ) -> jj_lib::backend::BackendResult<jj_lib::backend::SymlinkId> {
        if self.forbid_writes.load(Ordering::SeqCst) {
            return Err(jj_lib::backend::BackendError::Other(
                StoreError::PermissionDenied("read-only backend forbade write_symlink".into())
                    .into(),
            ));
        }
        self.inner.write_symlink(path, target).await
    }
    async fn read_copy(
        &self,
        id: &jj_lib::backend::CopyId,
    ) -> jj_lib::backend::BackendResult<jj_lib::backend::CopyHistory> {
        self.inner.read_copy(id).await
    }
    async fn write_copy(
        &self,
        copy: &jj_lib::backend::CopyHistory,
    ) -> jj_lib::backend::BackendResult<jj_lib::backend::CopyId> {
        if self.forbid_writes.load(Ordering::SeqCst) {
            return Err(jj_lib::backend::BackendError::Other(
                StoreError::PermissionDenied("read-only backend forbade write_copy".into()).into(),
            ));
        }
        self.inner.write_copy(copy).await
    }
    async fn get_related_copies(
        &self,
        copy_id: &jj_lib::backend::CopyId,
    ) -> jj_lib::backend::BackendResult<Vec<jj_lib::backend::RelatedCopy>> {
        self.inner.get_related_copies(copy_id).await
    }
    async fn read_tree(
        &self,
        path: &jj_lib::repo_path::RepoPath,
        id: &jj_lib::backend::TreeId,
    ) -> jj_lib::backend::BackendResult<jj_lib::backend::Tree> {
        self.tree_read_calls.fetch_add(1, Ordering::SeqCst);
        if self.stall_tree_reads.load(Ordering::SeqCst) {
            futures::future::pending::<()>().await;
        }
        self.inner.read_tree(path, id).await
    }
    async fn write_tree(
        &self,
        path: &jj_lib::repo_path::RepoPath,
        contents: &jj_lib::backend::Tree,
    ) -> jj_lib::backend::BackendResult<jj_lib::backend::TreeId> {
        if self.forbid_writes.load(Ordering::SeqCst) {
            return Err(jj_lib::backend::BackendError::Other(
                StoreError::PermissionDenied("read-only backend forbade write_tree".into()).into(),
            ));
        }
        self.inner.write_tree(path, contents).await
    }
    async fn read_commit(
        &self,
        id: &CommitId,
    ) -> jj_lib::backend::BackendResult<jj_lib::backend::Commit> {
        self.inner.read_commit(id).await
    }
    async fn write_commit(
        &self,
        contents: jj_lib::backend::Commit,
        sign_with: Option<&mut jj_lib::backend::SigningFn>,
    ) -> jj_lib::backend::BackendResult<(CommitId, jj_lib::backend::Commit)> {
        if self.forbid_writes.load(Ordering::SeqCst) {
            return Err(jj_lib::backend::BackendError::Other(
                StoreError::PermissionDenied("read-only backend forbade write_commit".into())
                    .into(),
            ));
        }
        self.inner.write_commit(contents, sign_with).await
    }
    fn get_copy_records(
        &self,
        paths: Option<&[RepoPathBuf]>,
        root: &CommitId,
        head: &CommitId,
    ) -> jj_lib::backend::BackendResult<
        futures::stream::BoxStream<'_, jj_lib::backend::BackendResult<jj_lib::backend::CopyRecord>>,
    > {
        self.inner.get_copy_records(paths, root, head)
    }
    async fn gc(
        &self,
        heads: &[CommitId],
        keep_newer: std::time::SystemTime,
    ) -> jj_lib::backend::BackendResult<()> {
        self.inner.gc(heads, keep_newer).await
    }
}

/// Regression tests for:
/// 1. `eval_latest_stream` honoring an expired RPC deadline inside its candidate loop.
/// 2. `ContainingError::from_revset_err` extracting `StoreError` through
///    `RevsetEvaluationError::Backend(BackendError::ReadFile { source: io::Error(StoreError) })`
///    and preserving the inner `BackendError` display text for non-`StoreError` backend failures.
#[tokio::test]
async fn test_latest_deadline_check_and_containing_backend_error_preservation() {
    let meta = Arc::new(MemoryMetadataStore::new());
    let blobs = Arc::new(MemoryBlobStore::new());
    let composite = Arc::new(CompositeStore::new(meta, blobs));
    composite
        .register_repo_in_project("latest-dl-repo", Some("latest-dl-proj"), None)
        .await
        .unwrap();

    let settings = test_user_settings();
    let backend = GuardedTestBackend::new(ServerBackend::with_project(
        Arc::clone(&composite),
        "latest-dl-repo".to_string(),
        "latest-dl-proj".to_string(),
    ));
    let injected = Arc::clone(&backend.injected_read_error);
    let jj_store = JjStore::new(
        Box::new(backend),
        signer_from_settings(&settings).unwrap(),
        settings.merge_options().unwrap(),
    );
    let loader = RepoLoader::new(
        settings,
        jj_store.clone(),
        Arc::new(ServerWorkspaceStore),
        Arc::new(ServerOpStore::with_project_id(
            composite.clone(),
            "latest-dl-repo".to_string(),
            "latest-dl-proj".to_string(),
        )),
        Arc::new(ServerOpHeadsStore::new(
            composite.clone(),
            "latest-dl-repo".to_string(),
        )),
        Arc::new(ServerIndexStore::with_project_id(
            composite.clone(),
            "latest-dl-repo".to_string(),
            "latest-dl-proj".to_string(),
        )),
        Arc::new(ServerSubmoduleStore),
    );
    let repo = loader.load_at_head(None).await.unwrap();
    let mut tx = repo.start_transaction();
    let root_id = jj_store.root_commit_id().clone();
    let t1 = write_tree(&jj_store, &[("f.txt", "hello\n")]).await;
    let c1 = tx
        .repo_mut()
        .new_commit(vec![root_id], MergedTree::resolved(jj_store.clone(), t1))
        .set_description("c1")
        .write()
        .await
        .unwrap();
    let _repo = tx.commit("setup latest deadline test").await.unwrap();

    let idx = ServerIndex::with_project_id(
        composite,
        "latest-dl-repo".to_string(),
        "latest-dl-proj".to_string(),
    );
    let latest_expr = ResolvedExpression::Latest {
        candidates: Box::new(ResolvedExpression::Commits(vec![c1.id().clone()])),
        count: 1,
    };
    let expired = std::time::Instant::now()
        .checked_sub(std::time::Duration::from_secs(1))
        .unwrap_or_else(std::time::Instant::now);
    let latest_err = crate::resilience::with_rpc_deadline(Some(expired), async {
        collect_revset_ids(
            idx.evaluate_revset(&latest_expr, &jj_store)
                .unwrap()
                .as_ref(),
        )
        .await
    })
    .await
    .unwrap_err();
    match latest_err {
        RevsetEvaluationError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::DeadlineExceeded(_))
                ),
                "expected StoreError::DeadlineExceeded in Latest, got {source:?}"
            );
        }
        other => panic!("expected RevsetEvaluationError::Other in Latest, got {other:?}"),
    }

    // 2a. `ContainingHandle` extracts `StoreError::DeadlineExceeded` from
    //     `RevsetEvaluationError::Backend(BackendError::ReadFile { source: io::Error(StoreError) })`
    //     and replays it as a typed `StoreError` on subsequent calls.
    let diff_expr = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Commits(vec![c1.id().clone()])),
        predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::DiffLines {
            text: StringExpression::pattern(StringPattern::substring("hello")),
            files: FilesetExpression::all(),
            side: DiffMatchSide::Either,
        }),
    };
    *injected.lock().unwrap() = InjectedReadFileError::IoDeadlineExceeded;
    let rs_deadline = idx.evaluate_revset(&diff_expr, &jj_store).unwrap();
    let contains_deadline = rs_deadline.containing_fn();
    let _first = contains_deadline(c1.id()).await.unwrap_err();
    *injected.lock().unwrap() = InjectedReadFileError::None;
    let replayed = contains_deadline(c1.id()).await.unwrap_err();
    match replayed {
        RevsetEvaluationError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::DeadlineExceeded(_))
                ),
                "expected sticky StoreError::DeadlineExceeded from BackendError::ReadFile->io::Error, got {source:?}"
            );
        }
        other => panic!("expected RevsetEvaluationError::Other on sticky replay, got {other:?}"),
    }

    // 2b. Non-`StoreError` backend error preserves `{err}: {be}` text on sticky replay.
    *injected.lock().unwrap() = InjectedReadFileError::Unsupported;
    let rs_unsup = idx.evaluate_revset(&diff_expr, &jj_store).unwrap();
    let contains_unsup = rs_unsup.containing_fn();
    let _first_unsup = contains_unsup(c1.id()).await.unwrap_err();
    *injected.lock().unwrap() = InjectedReadFileError::None;
    let replayed_unsup = contains_unsup(c1.id()).await.unwrap_err();
    let msg = replayed_unsup.to_string();
    assert!(
        msg.contains("injected unsupported read"),
        "sticky replay must preserve inner BackendError message, got: {msg}"
    );
}

/// Verifies `ServerMutableIndex::evaluate_revset` sees uncommitted overlay commits before
/// `tx.commit()` and promoted commits after, and `with_index_walk_budget` scopes revset walks
/// per RPC without exhausting a shared `ServerIndex`.
#[tokio::test]
async fn test_server_mutable_index_and_task_local_budget_revset_evaluation() {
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
        .register_repo_in_project("mut-rs-repo", Some("mut-rs-proj"), None)
        .await
        .unwrap();

    let settings = test_user_settings();
    let jj_store = make_jj_store(&store, "mut-rs-repo", "mut-rs-proj");
    let loader = RepoLoader::new(
        settings,
        jj_store.clone(),
        Arc::new(ServerWorkspaceStore),
        Arc::new(ServerOpStore::with_project_id(
            store.clone(),
            "mut-rs-repo".to_string(),
            "mut-rs-proj".to_string(),
        )),
        Arc::new(ServerOpHeadsStore::new(
            store.clone(),
            "mut-rs-repo".to_string(),
        )),
        Arc::new(ServerIndexStore::with_project_id(
            store.clone(),
            "mut-rs-repo".to_string(),
            "mut-rs-proj".to_string(),
        )),
        Arc::new(ServerSubmoduleStore),
    );
    let repo0 = loader.load_at_head(None).await.unwrap();
    let root_id = jj_store.root_commit_id().clone();

    let mut tx1 = repo0.start_transaction();
    let c1 = tx1
        .repo_mut()
        .new_commit(
            vec![root_id.clone()],
            MergedTree::resolved(jj_store.clone(), jj_store.empty_tree_id().clone()),
        )
        .set_description("mutable c1\n")
        .write()
        .await
        .unwrap();
    let tx_anc = collect_revset_ids(
        tx1.repo()
            .index()
            .evaluate_revset(
                &ResolvedExpression::Ancestors {
                    heads: Box::new(ResolvedExpression::Commits(vec![c1.id().clone()])),
                    generation: GENERATION_RANGE_FULL,
                    parents_range: PARENTS_RANGE_FULL,
                },
                &jj_store,
            )
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(tx_anc, vec![c1.id().clone(), root_id.clone()]);

    let repo1 = tx1.commit("commit c1").await.unwrap();
    let ro_anc = collect_revset_ids(
        repo1
            .index()
            .evaluate_revset(
                &ResolvedExpression::Ancestors {
                    heads: Box::new(ResolvedExpression::Commits(vec![c1.id().clone()])),
                    generation: GENERATION_RANGE_FULL,
                    parents_range: PARENTS_RANGE_FULL,
                },
                &jj_store,
            )
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(ro_anc, vec![c1.id().clone(), root_id]);

    // Task-local `with_index_walk_budget` scopes revset walks per RPC on one shared index.
    let mut parent = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut chain = Vec::new();
    for i in 1..=25u32 {
        let cid = make_commit_id_u32(500 + i);
        let chid = make_change_id_u32(500 + i);
        meta.put_commit(
            "mut-rs-proj",
            &cid,
            &synthetic_proto_commit(&cid, &chid, vec![parent]),
            u64::from(i),
        )
        .await
        .unwrap();
        chain.push(CommitId::from_bytes(&cid));
        parent = cid;
    }
    let head = chain.last().unwrap().clone();
    let shared_index = ServerIndex::with_budget_and_project(
        store,
        "mut-rs-repo".to_string(),
        "mut-rs-proj".to_string(),
        IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 1,
            max_total_walk_visits: 1,
            ..IndexWalkLimits::default()
        }),
    );

    for _ in 0..5 {
        let rpc_budget = IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 10,
            max_total_walk_visits: 20,
            ..IndexWalkLimits::default()
        });
        let taken: Vec<CommitId> = with_index_walk_budget(rpc_budget, async {
            let rs = shared_index
                .evaluate_revset(
                    &ResolvedExpression::Ancestors {
                        heads: Box::new(ResolvedExpression::Commits(vec![head.clone()])),
                        generation: GENERATION_RANGE_FULL,
                        parents_range: PARENTS_RANGE_FULL,
                    },
                    &jj_store,
                )
                .unwrap();
            rs.stream().take(5).try_collect().await.unwrap()
        })
        .await;
        assert_eq!(taken.len(), 5);
    }
    assert_eq!(shared_index.walk_budget().total_visits(), 0);
}

/// Regression test for Fix 1 (`eval_dag_range_ids`): checks 1-hop parent monotonicity of
/// `root_ids` as well as `head_ids`:
/// 1. On `root(0) <- R2(5) <- L(0) <- R1(5) <- H(10)`, `MonotonicGenRange` now checks 1-hop parent
///    monotonicity at leaf depth so `H-` itself emits `Unordered(R1)` and `DagRange` emits `[H, L]`.
/// 2. On a restricted-`parents_range` merge (`R1_m(5) -> [P_ok(2), L_m(0)]`), `first_ancestors`
///    genuinely emits `Ordered(R1_m)` (since `L_m` is parent 1, outside `0..1`), exercising
///    `eval_dag_range_ids`'s own 1-hop `root_ids` monotonicity check directly.
#[tokio::test]
async fn test_dag_range_checks_root_first_hop_monotonicity() {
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
        .register_repo_in_project("fix1-repo", Some("fix1-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let r2_b = make_commit_id_u32(1);
    let l_b = make_commit_id_u32(2);
    let r1_b = make_commit_id_u32(3);
    let h_b = make_commit_id_u32(4);
    // Part 1: root(0) <- R2(5) <- L(0) <- R1(5) <- H(10)
    for (cid, ch_n, parents, g) in [
        (&r2_b, 1u32, vec![root_b.clone()], 5u64),
        (&l_b, 2, vec![r2_b.clone()], 0),
        (&r1_b, 3, vec![l_b.clone()], 5),
        (&h_b, 4, vec![r1_b.clone()], 10),
    ] {
        meta.put_commit(
            "fix1-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }

    let r2 = CommitId::from_bytes(&r2_b);
    let l = CommitId::from_bytes(&l_b);
    let r1 = CommitId::from_bytes(&r1_b);
    let h = CommitId::from_bytes(&h_b);

    let jj_store = make_jj_store(&store, "fix1-repo", "fix1-proj");
    let idx = ServerIndex::with_project_id(
        store.clone(),
        "fix1-repo".to_string(),
        "fix1-proj".to_string(),
    );

    // `H-` (`Ancestors(H, 1..2)`) now verifies 1-hop parent monotonicity at leaf depth,
    // detects `R1(5) -> L(0)` pre-yield, and falls back to `Unordered(R1)`.
    let h_parents_expr = ResolvedExpression::Ancestors {
        heads: Box::new(ResolvedExpression::Commits(vec![h.clone()])),
        generation: 1..2,
        parents_range: PARENTS_RANGE_FULL,
    };
    let h_parent_events = revset::collect_stream_events_for_test(
        idx.clone(),
        jj_store.clone(),
        h_parents_expr.clone(),
    )
    .await
    .unwrap();
    assert_eq!(h_parent_events, vec![(r1, false)]);

    let dag_expr = ResolvedExpression::DagRange {
        roots: Box::new(ResolvedExpression::Union(
            Box::new(h_parents_expr),
            Box::new(ResolvedExpression::Commits(vec![r2])),
        )),
        heads: Box::new(ResolvedExpression::Commits(vec![h.clone()])),
        generation_from_roots: 1..2,
    };
    let events =
        revset::collect_stream_events_for_test(idx.clone(), jj_store.clone(), dag_expr.clone())
            .await
            .unwrap();
    assert_eq!(
        events,
        vec![(h.clone(), false), (l.clone(), false)],
        "DagRange must detect legacy edge R1(5)->L(0) and include L as Unordered"
    );
    let ids = collect_revset_ids(idx.evaluate_revset(&dag_expr, &jj_store).unwrap().as_ref())
        .await
        .unwrap();
    assert_eq!(ids, vec![h, l]);

    // Part 2: restricted `parents_range: 0..1` merge shape where `roots` genuinely arrives
    // `Ordered`, independently exercising `eval_dag_range_ids`'s 1-hop `root_ids` check:
    //   P_ok(2) -> root(0), R2_m(5) -> root(0), L_m(0) -> R2_m(5),
    //   R1_m(5) -> [P_ok(2), L_m(0)], H_m(10) -> R1_m(5).
    let p_ok_b = make_commit_id_u32(11);
    let r2_m_b = make_commit_id_u32(12);
    let l_m_b = make_commit_id_u32(13);
    let r1_m_b = make_commit_id_u32(14);
    let h_m_b = make_commit_id_u32(15);
    for (cid, ch_n, parents, g) in [
        (&p_ok_b, 11u32, vec![root_b.clone()], 2u64),
        (&r2_m_b, 12, vec![root_b], 5),
        (&l_m_b, 13, vec![r2_m_b.clone()], 0),
        (&r1_m_b, 14, vec![p_ok_b.clone(), l_m_b.clone()], 5),
        (&h_m_b, 15, vec![r1_m_b.clone()], 10),
    ] {
        meta.put_commit(
            "fix1-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }
    let p_ok = CommitId::from_bytes(&p_ok_b);
    let r2_m = CommitId::from_bytes(&r2_m_b);
    let l_m = CommitId::from_bytes(&l_m_b);
    let r1_m = CommitId::from_bytes(&r1_m_b);
    let h_m = CommitId::from_bytes(&h_m_b);

    let r1_ordered_expr = ResolvedExpression::Difference(
        Box::new(ResolvedExpression::Range {
            roots: Box::new(ResolvedExpression::Commits(vec![p_ok])),
            heads: Box::new(ResolvedExpression::Commits(vec![h_m.clone()])),
            generation: GENERATION_RANGE_FULL,
            parents_range: 0..1,
        }),
        Box::new(ResolvedExpression::Commits(vec![h_m.clone()])),
    );
    let roots_union_expr = ResolvedExpression::Union(
        Box::new(r1_ordered_expr),
        Box::new(ResolvedExpression::Commits(vec![r2_m])),
    );
    let roots_union_events = revset::collect_stream_events_for_test(
        idx.clone(),
        jj_store.clone(),
        roots_union_expr.clone(),
    )
    .await
    .unwrap();
    assert_eq!(roots_union_events.len(), 2);
    assert!(
        roots_union_events.iter().all(|(_, ordered)| *ordered),
        "first_ancestors merge roots union must arrive Ordered to exercise eval_dag_range_ids 1-hop root check: {roots_union_events:?}"
    );
    assert!(roots_union_events.iter().any(|(id, _)| id == &r1_m));

    let dag_ordered_roots = ResolvedExpression::DagRange {
        roots: Box::new(roots_union_expr),
        heads: Box::new(ResolvedExpression::Commits(vec![h_m.clone()])),
        generation_from_roots: 1..2,
    };
    let events_m = revset::collect_stream_events_for_test(idx, jj_store, dag_ordered_roots)
        .await
        .unwrap();
    assert_eq!(
        events_m,
        vec![(h_m, false), (l_m, false)],
        "eval_dag_range_ids must check 1-hop parents of Ordered root_ids and include L_m as Unordered"
    );
}

/// Regression test for Fix 2 (`eval_roots_stream`): when `cand_events` arrive `Ordered` but
/// `eval_dag_range_ids` discovers a mid-walk non-monotonic edge and returns `Unordered`,
/// `eval_roots_stream` must emit `StreamEvent::Unordered` so downstream combinators/walkers do
/// not enter monotonic pruning and fail post-yield.
#[tokio::test]
async fn test_roots_propagates_unordered_on_mid_walk_non_monotonic_edge() {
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
        .register_repo_in_project("fix2-repo", Some("fix2-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let p_b = make_commit_id_u32(1);
    let l2_b = make_commit_id_u32(2);
    let m_b = make_commit_id_u32(3);
    let a_b = make_commit_id_u32(4);
    let l_b = make_commit_id_u32(5);
    let y_b = make_commit_id_u32(6);
    let b_b = make_commit_id_u32(7);
    // root(0) <- P(8) <- L2(0) <- M(1) <- A(2) <- L(0) <- Y(5) <- B(10)
    // Both `A(2) -> M(1)` and `B(10) -> Y(5)` are 1-hop monotonic, so `Commits([A, B])` emits
    // `Ordered`, while `eval_dag_range_ids` inside `eval_roots_stream` hits `Y(5) -> L(0)`
    // mid-walk and falls back to `Unordered`.
    for (cid, ch_n, parents, g) in [
        (&p_b, 1u32, vec![root_b.clone()], 8u64),
        (&l2_b, 2, vec![p_b.clone()], 0),
        (&m_b, 3, vec![l2_b.clone()], 1),
        (&a_b, 4, vec![m_b.clone()], 2),
        (&l_b, 5, vec![a_b.clone()], 0),
        (&y_b, 6, vec![l_b.clone()], 5),
        (&b_b, 7, vec![y_b.clone()], 10),
    ] {
        meta.put_commit(
            "fix2-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }

    let root = CommitId::from_bytes(&root_b);
    let p = CommitId::from_bytes(&p_b);
    let l2 = CommitId::from_bytes(&l2_b);
    let m = CommitId::from_bytes(&m_b);
    let a = CommitId::from_bytes(&a_b);
    let b = CommitId::from_bytes(&b_b);

    let jj_store = make_jj_store(&store, "fix2-repo", "fix2-proj");
    let idx = ServerIndex::with_project_id(store, "fix2-repo".to_string(), "fix2-proj".to_string());

    let cands_expr = ResolvedExpression::Commits(vec![a.clone(), b.clone()]);
    let cand_events =
        revset::collect_stream_events_for_test(idx.clone(), jj_store.clone(), cands_expr.clone())
            .await
            .unwrap();
    assert_eq!(
        cand_events,
        vec![(b, true), (a.clone(), true)],
        "Commits([A, B]) should arrive Ordered since both 1-hop edges are monotonic"
    );

    let roots_expr = ResolvedExpression::Roots(Box::new(cands_expr));
    let root_events =
        revset::collect_stream_events_for_test(idx.clone(), jj_store.clone(), roots_expr.clone())
            .await
            .unwrap();
    assert_eq!(
        root_events,
        vec![(a.clone(), false)],
        "eval_roots_stream must emit Unordered after eval_dag_range_ids mid-walk fallback"
    );

    // Downstream `Ancestors(Roots(Commits([A, B])))` must see `heads_unordered == true` and
    // succeed via Kahn fallback instead of yielding `Ordered(A)` and failing post-yield at `L2(0)`.
    let anc_roots = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(roots_expr),
                generation: GENERATION_RANGE_FULL,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(anc_roots, vec![a, m, l2, p, root]);
}

/// Regression test for Fix 3 (`materialize_range_fallback`): `ancestors(head, 1)` on a legacy
/// `generation == 0` chain deeper than `max_walk_commits` succeeds via the `reachable.len() <= 1`
/// fast path without walking the full ancestor closure.
#[tokio::test]
async fn test_ancestors_depth1_on_deep_legacy_zero_chain_avoids_closure_walk() {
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
        .register_repo_in_project("fix3-repo", Some("fix3-proj"), None)
        .await
        .unwrap();

    const CHAIN_LEN: u32 = 30;
    let mut parent = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut head_bytes = Vec::new();
    for i in 1..=CHAIN_LEN {
        let cid = make_commit_id_u32(i);
        let chid = make_change_id_u32(i);
        counting_meta
            .put_commit(
                "fix3-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![parent]),
                0,
            )
            .await
            .unwrap();
        head_bytes = cid.clone();
        parent = cid;
    }
    let head = CommitId::from_bytes(&head_bytes);

    let jj_store = make_jj_store(&store, "fix3-repo", "fix3-proj");
    let budget = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 5,
        max_total_walk_visits: 5,
        ..IndexWalkLimits::default()
    });
    let idx = ServerIndex::with_budget_and_project(
        store,
        "fix3-repo".to_string(),
        "fix3-proj".to_string(),
        budget.clone(),
    );

    counting_meta.reset_commit_reads();
    let ids = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![head.clone()])),
                generation: 0..1,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(ids, vec![head]);
    assert!(
        budget.total_visits() <= 2,
        "ancestors(head, 1) on legacy gen=0 chain must not walk ancestor closure (got {} visits)",
        budget.total_visits()
    );
    assert_eq!(
        counting_meta.commit_reads(),
        1,
        "expected only 1 MetadataStore read for head"
    );
}

/// Regression test for Fix 4 (`remove_transitive_edges`): encountering a legacy `generation == 0`
/// node or an inverted parent edge mid-walk must disable generation pruning (and re-enable any
/// already-pruned work) so valid-generation nodes below `min_generation` are still traversed,
/// removing redundant transitive edges from `M` while preserving `T1 -> T2` indirect edges.
#[tokio::test]
async fn test_stream_graph_remove_transitive_edges_disables_pruning_on_legacy_and_inverted_nodes() {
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
        .register_repo_in_project("fix4-repo", Some("fix4-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let root = CommitId::from_bytes(&root_b);
    let jj_store = make_jj_store(&store, "fix4-repo", "fix4-proj");
    let idx = ServerIndex::with_project_id(store, "fix4-repo".to_string(), "fix4-proj".to_string());

    // Case A: Monotonic 1-hop inputs entering `remove_transitive_edges` with `use_gen_pruning = true`
    // and `min_generation = 3`:
    //   M(6) -> [T1(5), E(4)], E(4) -> T2(3) -> root(0),
    //   T1(5) -> X(4) -> L(0) -> Y(2) -> T2(3).
    // Visiting `L(0)` must set `use_gen_pruning = false` so `Y(2)` is NOT pruned, removing
    // transitive `Indirect(T2)` from `M` while preserving `T1 -> Indirect(T2)`.
    let t2_a = make_commit_id_u32(101);
    let y_a = make_commit_id_u32(102);
    let l_a = make_commit_id_u32(103);
    let x_a = make_commit_id_u32(104);
    let t1_a = make_commit_id_u32(105);
    let e_a = make_commit_id_u32(106);
    let m_a = make_commit_id_u32(107);
    for (cid, ch_n, parents, g) in [
        (&t2_a, 101u32, vec![root_b.clone()], 3u64),
        (&y_a, 102, vec![t2_a.clone()], 2),
        (&l_a, 103, vec![y_a.clone()], 0),
        (&x_a, 104, vec![l_a.clone()], 4),
        (&t1_a, 105, vec![x_a.clone()], 5),
        (&e_a, 106, vec![t2_a.clone()], 4),
        (&m_a, 107, vec![t1_a.clone(), e_a.clone()], 6),
    ] {
        meta.put_commit(
            "fix4-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }
    let t2 = CommitId::from_bytes(&t2_a);
    let t1 = CommitId::from_bytes(&t1_a);
    let m = CommitId::from_bytes(&m_a);

    let expr_a = ResolvedExpression::Commits(vec![m.clone(), t1.clone(), t2.clone()]);
    let ev_a =
        revset::collect_stream_events_for_test(idx.clone(), jj_store.clone(), expr_a.clone())
            .await
            .unwrap();
    assert!(
        ev_a.iter().all(|(_, ordered)| *ordered),
        "Case A Commits([M, T1, T2]) must enter stream_graph in monotonic mode"
    );
    let graph_a: Vec<GraphNode<CommitId>> = idx
        .evaluate_revset(&expr_a, &jj_store)
        .unwrap()
        .stream_graph()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(
        graph_a,
        vec![
            (m, vec![GraphEdge::direct(t1.clone())]),
            (t1, vec![GraphEdge::indirect(t2.clone())]),
            (t2, vec![GraphEdge::missing(root.clone())]),
        ],
        "Case A: L(0) must disable gen pruning so Y(2)->T2(3) removes M->T2 and keeps T1->T2"
    );

    // Case B: Direct `T1(5) -> L(0) -> Y(2) -> T2(3)` with `M(6) -> [T1(5), E(4)]`, `E(4) -> T2(3)`.
    let t2_b = make_commit_id_u32(201);
    let y_b = make_commit_id_u32(202);
    let l_b = make_commit_id_u32(203);
    let t1_b = make_commit_id_u32(204);
    let e_b = make_commit_id_u32(205);
    let m_b = make_commit_id_u32(206);
    for (cid, ch_n, parents, g) in [
        (&t2_b, 201u32, vec![root_b.clone()], 3u64),
        (&y_b, 202, vec![t2_b.clone()], 2),
        (&l_b, 203, vec![y_b.clone()], 0),
        (&t1_b, 204, vec![l_b.clone()], 5),
        (&e_b, 205, vec![t2_b.clone()], 4),
        (&m_b, 206, vec![t1_b.clone(), e_b.clone()], 6),
    ] {
        meta.put_commit(
            "fix4-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }
    let t2 = CommitId::from_bytes(&t2_b);
    let t1 = CommitId::from_bytes(&t1_b);
    let m = CommitId::from_bytes(&m_b);
    let graph_b: Vec<GraphNode<CommitId>> = idx
        .evaluate_revset(
            &ResolvedExpression::Commits(vec![m.clone(), t1.clone(), t2.clone()]),
            &jj_store,
        )
        .unwrap()
        .stream_graph()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(
        graph_b,
        vec![
            (m, vec![GraphEdge::direct(t1.clone())]),
            (t1, vec![GraphEdge::indirect(t2.clone())]),
            (t2, vec![GraphEdge::missing(root.clone())]),
        ],
        "Case B: T1(5)->L(0)->Y(2)->T2(3) must remove transitive M->T2 and preserve T1->T2"
    );

    // Case C: Inverted valid-generation edge `X(4) -> Z(6) -> Y(2) -> T2(3)` in monotonic mode.
    let t2_c = make_commit_id_u32(301);
    let y_c = make_commit_id_u32(302);
    let z_c = make_commit_id_u32(303);
    let x_c = make_commit_id_u32(304);
    let t1_c = make_commit_id_u32(305);
    let e_c = make_commit_id_u32(306);
    let m_c = make_commit_id_u32(307);
    for (cid, ch_n, parents, g) in [
        (&t2_c, 301u32, vec![root_b.clone()], 3u64),
        (&y_c, 302, vec![t2_c.clone()], 2),
        (&z_c, 303, vec![y_c.clone()], 6),
        (&x_c, 304, vec![z_c.clone()], 4),
        (&t1_c, 305, vec![x_c.clone()], 5),
        (&e_c, 306, vec![t2_c.clone()], 4),
        (&m_c, 307, vec![t1_c.clone(), e_c.clone()], 6),
    ] {
        meta.put_commit(
            "fix4-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }
    let t2 = CommitId::from_bytes(&t2_c);
    let t1 = CommitId::from_bytes(&t1_c);
    let m = CommitId::from_bytes(&m_c);
    let graph_c: Vec<GraphNode<CommitId>> = idx
        .evaluate_revset(
            &ResolvedExpression::Commits(vec![m.clone(), t1.clone(), t2.clone()]),
            &jj_store,
        )
        .unwrap()
        .stream_graph()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(
        graph_c,
        vec![
            (m, vec![GraphEdge::direct(t1.clone())]),
            (t1, vec![GraphEdge::indirect(t2.clone())]),
            (t2, vec![GraphEdge::missing(root.clone())]),
        ],
        "Case C: inverted X(4)->Z(6) must disable gen pruning so Y(2)->T2(3) is traversed"
    );

    // Case D: Previously-pruned sibling `P_low(2) -> T2(3)` must be re-traversed once `X(4)->L(0)`
    // disables generation pruning.
    let t2_d = make_commit_id_u32(401);
    let p_low_d = make_commit_id_u32(402);
    let l_d = make_commit_id_u32(403);
    let x_d = make_commit_id_u32(404);
    let t1_d = make_commit_id_u32(405);
    let e_d = make_commit_id_u32(406);
    let m_d = make_commit_id_u32(407);
    for (cid, ch_n, parents, g) in [
        (&t2_d, 401u32, vec![root_b.clone()], 3u64),
        (&p_low_d, 402, vec![t2_d.clone()], 2),
        (&l_d, 403, vec![root_b], 0),
        (&x_d, 404, vec![l_d.clone()], 4),
        (&t1_d, 405, vec![x_d.clone(), p_low_d.clone()], 5),
        (&e_d, 406, vec![t2_d.clone()], 4),
        (&m_d, 407, vec![t1_d.clone(), e_d.clone()], 6),
    ] {
        meta.put_commit(
            "fix4-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }
    let t2 = CommitId::from_bytes(&t2_d);
    let x = CommitId::from_bytes(&x_d);
    let t1 = CommitId::from_bytes(&t1_d);
    let m = CommitId::from_bytes(&m_d);
    let graph_d: Vec<GraphNode<CommitId>> = idx
        .evaluate_revset(
            &ResolvedExpression::Commits(vec![m.clone(), t1.clone(), t2.clone()]),
            &jj_store,
        )
        .unwrap()
        .stream_graph()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(
        graph_d,
        vec![
            (m, vec![GraphEdge::direct(t1.clone())]),
            (
                t1,
                vec![GraphEdge::missing(x), GraphEdge::indirect(t2.clone())]
            ),
            (t2, vec![GraphEdge::missing(root)]),
        ],
        "Case D: draining pruned_work when X(4)->L(0) disables pruning must reach P_low(2)->T2(3)"
    );
}

/// Regression test for Fix 5 (`ContainingHandle::contains` + `ServerIndex::try_commit_node`):
/// with `commit_graph_cache_capacity == 0`, querying a commit issues at most 1 `MetadataStore`
/// read (not 2 from `has_id` + `commit_node`).
#[tokio::test]
async fn test_containing_fn_zero_cache_single_store_read() {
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
        .register_repo_in_project("fix5-repo", Some("fix5-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let c1_b = make_commit_id_u32(1);
    let c2_b = make_commit_id_u32(2);
    let c3_b = make_commit_id_u32(3);
    let other_b = make_commit_id_u32(99);
    for (cid, ch_n, parents, g) in [
        (&c1_b, 1u32, vec![root_b.clone()], 1u64),
        (&c2_b, 2, vec![c1_b.clone()], 2),
        (&c3_b, 3, vec![c2_b.clone()], 3),
        (&other_b, 99, vec![root_b], 10),
    ] {
        counting_meta
            .put_commit(
                "fix5-proj",
                cid,
                &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
                g,
            )
            .await
            .unwrap();
    }
    let c3 = CommitId::from_bytes(&c3_b);
    let other = CommitId::from_bytes(&other_b);
    let missing = CommitId::from_bytes(&make_commit_id_u32(999));

    let jj_store = make_jj_store(&store, "fix5-repo", "fix5-proj");
    let idx = ServerIndex::with_project_id_and_cache_capacity(
        store,
        "fix5-repo".to_string(),
        "fix5-proj".to_string(),
        0,
    );
    assert_eq!(idx.commit_graph_cache_capacity(), 0);

    let rs = idx
        .evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![c3.clone()])),
                generation: GENERATION_RANGE_FULL,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap();
    let contains = rs.containing_fn();

    // Prime `min_ordered = Some((3, c3))` while keeping the stream unexhausted.
    assert!(contains(&c3).await.unwrap());

    // Querying an existing commit with higher generation (`other(10)`) short-circuits via
    // `min_ordered <= target_key` after a SINGLE `try_commit_node` MetadataStore read.
    counting_meta.reset_commit_reads();
    assert!(!contains(&other).await.unwrap());
    assert_eq!(
        counting_meta.commit_reads(),
        1,
        "ContainingHandle::contains with cache_capacity=0 must issue at most 1 store read for an existing commit"
    );

    // Querying an absent commit ID also issues at most 1 MetadataStore read.
    counting_meta.reset_commit_reads();
    assert!(!contains(&missing).await.unwrap());
    assert_eq!(
        counting_meta.commit_reads(),
        1,
        "ContainingHandle::contains with cache_capacity=0 must issue at most 1 store read for a missing commit"
    );
}

/// Regression test for Bug 1A (`remove_transitive_edges`): inverted edges targeting either an
/// `initial_targets` member (`X(4) -> T2(4)`) or an already-visited node (`X(4) -> Q(4)`) must
/// still disable generation pruning and drain `pruned_work` so valid-generation nodes below
/// `min_generation` (`Y(2) -> T3(3)`) are traversed and redundant transitive edges (`M -> T3`)
/// are removed.
#[tokio::test]
async fn test_stream_graph_remove_transitive_edges_checks_initial_targets_and_visited_inversions() {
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
        .register_repo_in_project("bug1a-repo", Some("bug1a-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let root = CommitId::from_bytes(&root_b);
    let jj_store = make_jj_store(&store, "bug1a-repo", "bug1a-proj");
    let idx =
        ServerIndex::with_project_id(store, "bug1a-repo".to_string(), "bug1a-proj".to_string());

    // Case 1: Inversion directly into `initial_targets` (`X(4) -> T2(4)`):
    //   M(6) -> [T1(5), E2(5), E3(5)], E2(5) -> T2(4), E3(5) -> T3(3),
    //   T1(5) -> X(4) -> T2(4) -> Y(2) -> T3(3) -> root(0).
    let t3_1 = make_commit_id_u32(101);
    let y_1 = make_commit_id_u32(102);
    let t2_1 = make_commit_id_u32(103);
    let x_1 = make_commit_id_u32(104);
    let t1_1 = make_commit_id_u32(105);
    let e2_1 = make_commit_id_u32(106);
    let e3_1 = make_commit_id_u32(107);
    let m_1 = make_commit_id_u32(108);
    for (cid, ch_n, parents, g) in [
        (&t3_1, 101u32, vec![root_b.clone()], 3u64),
        (&y_1, 102, vec![t3_1.clone()], 2),
        (&t2_1, 103, vec![y_1.clone()], 4),
        (&x_1, 104, vec![t2_1.clone()], 4),
        (&t1_1, 105, vec![x_1.clone()], 5),
        (&e2_1, 106, vec![t2_1.clone()], 5),
        (&e3_1, 107, vec![t3_1.clone()], 5),
        (&m_1, 108, vec![t1_1.clone(), e2_1.clone(), e3_1.clone()], 6),
    ] {
        meta.put_commit(
            "bug1a-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }
    let t3 = CommitId::from_bytes(&t3_1);
    let t2 = CommitId::from_bytes(&t2_1);
    let t1 = CommitId::from_bytes(&t1_1);
    let m = CommitId::from_bytes(&m_1);

    let expr1 = ResolvedExpression::Commits(vec![m.clone(), t1.clone(), t2.clone(), t3.clone()]);
    let ev1 = revset::collect_stream_events_for_test(idx.clone(), jj_store.clone(), expr1.clone())
        .await
        .unwrap();
    assert!(
        ev1.iter().all(|(_, ordered)| *ordered),
        "Case 1 Commits([M, T1, T2, T3]) must enter stream_graph in monotonic mode"
    );
    let graph1: Vec<GraphNode<CommitId>> = idx
        .evaluate_revset(&expr1, &jj_store)
        .unwrap()
        .stream_graph()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(
        graph1,
        vec![
            (m, vec![GraphEdge::direct(t1.clone())]),
            (t1, vec![GraphEdge::indirect(t2.clone())]),
            (t2, vec![GraphEdge::indirect(t3.clone())]),
            (t3, vec![GraphEdge::missing(root.clone())]),
        ],
        "Case 1: inverted edge X(4)->T2(4) into initial_targets must disable pruning and remove transitive M->T3"
    );

    // Case 2: Inversion into an already-visited non-target node (`X(4) -> Q(4)` after `T1(5) -> Q(4)`):
    //   M(6) -> [T1(5), E3(5)], E3(5) -> T3(3) -> root(0),
    //   T1(5) -> [X(4), Y(2), Q(4)], Q(4) -> root(0), X(4) -> Q(4), Y(2) -> T3(3).
    // LIFO stack visits Q(4) first (valid `4 < 5`), then prunes Y(2) (`2 < min_gen 3`), then
    // pops X(4) -> Q(4) (`4 >= 4` on already-visited Q), which must drain pruned Y(2)->T3(3).
    let t3_2 = make_commit_id_u32(201);
    let y_2 = make_commit_id_u32(202);
    let q_2 = make_commit_id_u32(203);
    let x_2 = make_commit_id_u32(204);
    let t1_2 = make_commit_id_u32(205);
    let e3_2 = make_commit_id_u32(206);
    let m_2 = make_commit_id_u32(207);
    for (cid, ch_n, parents, g) in [
        (&t3_2, 201u32, vec![root_b.clone()], 3u64),
        (&y_2, 202, vec![t3_2.clone()], 2),
        (&q_2, 203, vec![root_b], 4),
        (&x_2, 204, vec![q_2.clone()], 4),
        (&t1_2, 205, vec![x_2.clone(), y_2.clone(), q_2.clone()], 5),
        (&e3_2, 206, vec![t3_2.clone()], 5),
        (&m_2, 207, vec![t1_2.clone(), e3_2.clone()], 6),
    ] {
        meta.put_commit(
            "bug1a-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }
    let t3 = CommitId::from_bytes(&t3_2);
    let x = CommitId::from_bytes(&x_2);
    let q = CommitId::from_bytes(&q_2);
    let t1 = CommitId::from_bytes(&t1_2);
    let m = CommitId::from_bytes(&m_2);

    let expr2 = ResolvedExpression::Commits(vec![m.clone(), t1.clone(), t3.clone()]);
    let ev2 = revset::collect_stream_events_for_test(idx.clone(), jj_store.clone(), expr2.clone())
        .await
        .unwrap();
    assert!(
        ev2.iter().all(|(_, ordered)| *ordered),
        "Case 2 Commits([M, T1, T3]) must enter stream_graph in monotonic mode"
    );
    let graph2: Vec<GraphNode<CommitId>> = idx
        .evaluate_revset(&expr2, &jj_store)
        .unwrap()
        .stream_graph()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(
        graph2,
        vec![
            (m, vec![GraphEdge::direct(t1.clone())]),
            (
                t1,
                vec![
                    GraphEdge::missing(x),
                    GraphEdge::indirect(t3.clone()),
                    GraphEdge::missing(q),
                ],
            ),
            (t3, vec![GraphEdge::missing(root)]),
        ],
        "Case 2: inverted edge X(4)->Q(4) into already-visited node must disable pruning and remove transitive M->T3"
    );
}

/// Regression test for Bug 1B (`GraphState::disable_monotonic_pruning` + parent-loop retry):
/// when parent 0 (`E1(4) -> Y(2) -> T2(3)`) caches `Missing(Y)` while `monotonic == true` and
/// parent 1 (`X(4) -> L(0) -> T1(3)`) flips `monotonic = false`, clearing `self.edges` and
/// retrying the parent loop once must emit `[Indirect(T2), Indirect(T1)]` instead of dropping
/// `T2` behind `[Missing(E1), Indirect(T1)]`.
#[tokio::test]
async fn test_stream_graph_retries_parent_loop_and_clears_stale_edges_on_monotonic_flip() {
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
        .register_repo_in_project("bug1b-repo", Some("bug1b-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let root = CommitId::from_bytes(&root_b);
    let jj_store = make_jj_store(&store, "bug1b-repo", "bug1b-proj");
    let idx =
        ServerIndex::with_project_id(store, "bug1b-repo".to_string(), "bug1b-proj".to_string());

    // Graph:
    //   T1(3) -> root(0), T2(3) -> root(0),
    //   Y(2) -> T2(3), E1(4) -> Y(2),
    //   L(0) -> T1(3), X(4) -> L(0),
    //   M(6) -> [E1(4), X(4)].
    // `Commits([M, T1, T2])` emits Ordered; while walking `M`, parent 0 (`E1`) sees `Y(2)` below
    // `min_key (3, _)` and caches `Missing(Y)`. Then parent 1 (`X`) hits `L(0)`, disabling
    // monotonic pruning and clearing `self.edges`, so retrying `M`'s parent loop discovers
    // `E1 -> Y -> T2` (`Indirect(T2)`).
    let t2_b = make_commit_id_u32(101);
    let t1_b = make_commit_id_u32(102);
    let y_b = make_commit_id_u32(103);
    let e1_b = make_commit_id_u32(104);
    let l_b = make_commit_id_u32(105);
    let x_b = make_commit_id_u32(106);
    let m_b = make_commit_id_u32(107);
    for (cid, ch_n, parents, g) in [
        (&t2_b, 101u32, vec![root_b.clone()], 3u64),
        (&t1_b, 102, vec![root_b], 3),
        (&y_b, 103, vec![t2_b.clone()], 2),
        (&e1_b, 104, vec![y_b.clone()], 4),
        (&l_b, 105, vec![t1_b.clone()], 0),
        (&x_b, 106, vec![l_b.clone()], 4),
        (&m_b, 107, vec![e1_b.clone(), x_b.clone()], 6),
    ] {
        meta.put_commit(
            "bug1b-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }
    let t2 = CommitId::from_bytes(&t2_b);
    let t1 = CommitId::from_bytes(&t1_b);
    let m = CommitId::from_bytes(&m_b);

    let expr = ResolvedExpression::Commits(vec![m.clone(), t1.clone(), t2.clone()]);
    let ev = revset::collect_stream_events_for_test(idx.clone(), jj_store.clone(), expr.clone())
        .await
        .unwrap();
    assert!(
        ev.iter().all(|(_, ordered)| *ordered),
        "Commits([M, T1, T2]) must start stream_graph in monotonic mode"
    );

    let graph: Vec<GraphNode<CommitId>> = idx
        .evaluate_revset(&expr, &jj_store)
        .unwrap()
        .stream_graph()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(
        graph,
        vec![
            (
                m,
                vec![
                    GraphEdge::indirect(t2.clone()),
                    GraphEdge::indirect(t1.clone()),
                ],
            ),
            (t1, vec![GraphEdge::missing(root.clone())]),
            (t2, vec![GraphEdge::missing(root)]),
        ],
        "M must retry parent loop with cleared edges after X->L(0) flips monotonic=false"
    );
}

/// Regression test for Fix 2 (`eval_heads_stream`): checks 1-hop parent monotonicity of all
/// candidates before calling `heads_with_monotonicity`, so on
/// `root(0) <- R2(5) <- L(0) <- R1(5) <- H(10)`, `Heads(Union(H-, R2))` returns `[R1]` and
/// `Heads(Union(Commits([H, R2]), H-))` returns `[H]` (dropping ancestor `R2`).
#[tokio::test]
async fn test_heads_stream_checks_first_hop_monotonicity_before_pruning() {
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
        .register_repo_in_project("fix-heads-repo", Some("fix-heads-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let r2_b = make_commit_id_u32(1);
    let l_b = make_commit_id_u32(2);
    let r1_b = make_commit_id_u32(3);
    let h_b = make_commit_id_u32(4);
    // root(0) <- R2(5) <- L(0) <- R1(5) <- H(10)
    for (cid, ch_n, parents, g) in [
        (&r2_b, 1u32, vec![root_b], 5u64),
        (&l_b, 2, vec![r2_b.clone()], 0),
        (&r1_b, 3, vec![l_b.clone()], 5),
        (&h_b, 4, vec![r1_b.clone()], 10),
    ] {
        meta.put_commit(
            "fix-heads-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }
    let r2 = CommitId::from_bytes(&r2_b);
    let r1 = CommitId::from_bytes(&r1_b);
    let h = CommitId::from_bytes(&h_b);

    let jj_store = make_jj_store(&store, "fix-heads-repo", "fix-heads-proj");
    let idx = ServerIndex::with_project_id(
        store,
        "fix-heads-repo".to_string(),
        "fix-heads-proj".to_string(),
    );

    let h_parents_expr = ResolvedExpression::Ancestors {
        heads: Box::new(ResolvedExpression::Commits(vec![h.clone()])),
        generation: 1..2,
        parents_range: PARENTS_RANGE_FULL,
    };

    // `Heads(Union(H-, R2))` -> `[R1]` (Unordered).
    let heads_r1_r2 = ResolvedExpression::Heads(Box::new(ResolvedExpression::Union(
        Box::new(h_parents_expr.clone()),
        Box::new(ResolvedExpression::Commits(vec![r2.clone()])),
    )));
    let events1 =
        revset::collect_stream_events_for_test(idx.clone(), jj_store.clone(), heads_r1_r2)
            .await
            .unwrap();
    assert_eq!(
        events1,
        vec![(r1, false)],
        "Heads(Union(H-, R2)) must detect R1(5)->L(0) and drop ancestor R2"
    );

    // `Heads(Union(Commits([H, R2]), H-))` -> `[H]` (Unordered).
    let heads_h_r1_r2 = ResolvedExpression::Heads(Box::new(ResolvedExpression::Union(
        Box::new(ResolvedExpression::Commits(vec![h.clone(), r2])),
        Box::new(h_parents_expr),
    )));
    let events2 =
        revset::collect_stream_events_for_test(idx.clone(), jj_store.clone(), heads_h_r1_r2)
            .await
            .unwrap();
    assert_eq!(
        events2,
        vec![(h, false)],
        "Heads(Union(Commits([H, R2]), H-)) must detect R1(5)->L(0) and drop ancestor R2"
    );

    // Independently exercise `eval_heads_stream`'s own 1-hop check when the candidate union
    // genuinely arrives `Ordered` via a restricted `parents_range: 0..1` merge:
    //   P_ok(2) -> root(0), R2_m(5) -> root(0), L_m(0) -> R2_m(5),
    //   R1_m(5) -> [P_ok(2), L_m(0)], H_m(10) -> R1_m(5).
    let root_b2 = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let p_ok_b = make_commit_id_u32(11);
    let r2_m_b = make_commit_id_u32(12);
    let l_m_b = make_commit_id_u32(13);
    let r1_m_b = make_commit_id_u32(14);
    let h_m_b = make_commit_id_u32(15);
    for (cid, ch_n, parents, g) in [
        (&p_ok_b, 11u32, vec![root_b2.clone()], 2u64),
        (&r2_m_b, 12, vec![root_b2], 5),
        (&l_m_b, 13, vec![r2_m_b.clone()], 0),
        (&r1_m_b, 14, vec![p_ok_b.clone(), l_m_b.clone()], 5),
        (&h_m_b, 15, vec![r1_m_b.clone()], 10),
    ] {
        meta.put_commit(
            "fix-heads-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }
    let p_ok = CommitId::from_bytes(&p_ok_b);
    let r2_m = CommitId::from_bytes(&r2_m_b);
    let r1_m = CommitId::from_bytes(&r1_m_b);
    let h_m = CommitId::from_bytes(&h_m_b);

    let r1_ordered_expr = ResolvedExpression::Difference(
        Box::new(ResolvedExpression::Range {
            roots: Box::new(ResolvedExpression::Commits(vec![p_ok])),
            heads: Box::new(ResolvedExpression::Commits(vec![h_m.clone()])),
            generation: GENERATION_RANGE_FULL,
            parents_range: 0..1,
        }),
        Box::new(ResolvedExpression::Commits(vec![h_m])),
    );
    let cand_union = ResolvedExpression::Union(
        Box::new(r1_ordered_expr),
        Box::new(ResolvedExpression::Commits(vec![r2_m])),
    );
    let cand_events =
        revset::collect_stream_events_for_test(idx.clone(), jj_store.clone(), cand_union.clone())
            .await
            .unwrap();
    assert_eq!(cand_events.len(), 2);
    assert!(
        cand_events.iter().all(|(_, ordered)| *ordered),
        "candidates union must arrive Ordered to exercise eval_heads_stream 1-hop check: {cand_events:?}"
    );
    let events3 = revset::collect_stream_events_for_test(
        idx,
        jj_store,
        ResolvedExpression::Heads(Box::new(cand_union)),
    )
    .await
    .unwrap();
    assert_eq!(
        events3,
        vec![(r1_m, false)],
        "eval_heads_stream must detect Ordered candidate 1-hop edge R1_m(5)->L_m(0) and drop R2_m"
    );
}

/// Regression test for Fix 3 (`eval_fork_point_stream`): when the inner expression emits
/// `StreamEvent::Unordered`, `eval_fork_point_stream` must preserve `StreamEvent::Unordered` so
/// downstream `Ancestors(ForkPoint(...))` routes through Kahn fallback instead of failing
/// post-yield on a deeper non-monotonic edge.
#[tokio::test]
async fn test_fork_point_propagates_unordered_from_inner_stream() {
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
        .register_repo_in_project("fix-fp-repo", Some("fix-fp-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let p_b = make_commit_id_u32(1);
    let l2_b = make_commit_id_u32(2);
    let m_b = make_commit_id_u32(3);
    let a_b = make_commit_id_u32(4);
    let l_b = make_commit_id_u32(5);
    let y_b = make_commit_id_u32(6);
    let b_b = make_commit_id_u32(7);
    // root(0) <- P(8) <- L2(0) <- M(1) <- A(2) <- L(0) <- Y(5) <- B(10)
    for (cid, ch_n, parents, g) in [
        (&p_b, 1u32, vec![root_b.clone()], 8u64),
        (&l2_b, 2, vec![p_b.clone()], 0),
        (&m_b, 3, vec![l2_b.clone()], 1),
        (&a_b, 4, vec![m_b.clone()], 2),
        (&l_b, 5, vec![a_b.clone()], 0),
        (&y_b, 6, vec![l_b.clone()], 5),
        (&b_b, 7, vec![y_b.clone()], 10),
    ] {
        meta.put_commit(
            "fix-fp-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }

    let root = CommitId::from_bytes(&root_b);
    let p = CommitId::from_bytes(&p_b);
    let l2 = CommitId::from_bytes(&l2_b);
    let m = CommitId::from_bytes(&m_b);
    let a = CommitId::from_bytes(&a_b);
    let b = CommitId::from_bytes(&b_b);

    let jj_store = make_jj_store(&store, "fix-fp-repo", "fix-fp-proj");
    let idx =
        ServerIndex::with_project_id(store, "fix-fp-repo".to_string(), "fix-fp-proj".to_string());

    let fp_expr = ResolvedExpression::ForkPoint(Box::new(ResolvedExpression::Roots(Box::new(
        ResolvedExpression::Commits(vec![a.clone(), b]),
    ))));
    let fp_events =
        revset::collect_stream_events_for_test(idx.clone(), jj_store.clone(), fp_expr.clone())
            .await
            .unwrap();
    assert_eq!(
        fp_events,
        vec![(a.clone(), false)],
        "ForkPoint(Roots(Commits([A, B]))) must propagate Unordered from inner Roots stream"
    );

    let anc_fp = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(fp_expr),
                generation: GENERATION_RANGE_FULL,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(anc_fp, vec![a, m, l2, p, root]);
}

/// Regression test for leaf-depth 1-hop parent monotonicity in `MonotonicGenRange`:
/// 1. Direct inversion `root(0) <- A(1) <- R2(30) <- R1(20) <- H(50)`: `Union(H-, Commits([R2]))`
///    emits `[R1, R2]` (child before parent) and `.stream_graph()` emits `Direct(R2)`.
/// 2. Legacy `generation == 0` `root(0) <- R2(5) <- L(0) <- R1(5) <- H(10)` + `H2(10) -> R2(5)`:
///    - With `id(R2) > id(R1)`: `Union(H-, Commits([R2]))` emits `[R1, R2]` and `.stream_graph()`
///      emits `Indirect(R2)`; multi-head `Ancestors([H, H2], 1..2)` pops `R2(5)` first and fails
///      closed post-yield with `StoreError::Corruption` instead of silently emitting `[R2, R1]`.
///    - With `id(R1) > id(R2)`: `Ancestors([H, H2], 1..2)` detects `R1(5) -> L(0)` pre-yield,
///      falls back to Kahn, emits `[R1, R2]`, and `.stream_graph()` emits `Indirect(R2)`.
#[tokio::test]
async fn test_monotonic_gen_range_leaf_depth_1hop_monotonicity_for_union_and_multi_head() {
    use jj_lib::graph::GraphEdge;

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
        .register_repo_in_project("leaf-1hop-repo", Some("leaf-1hop-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let root = CommitId::from_bytes(&root_b);
    let jj_store = make_jj_store(&store, "leaf-1hop-repo", "leaf-1hop-proj");
    let idx = ServerIndex::with_project_id(
        store,
        "leaf-1hop-repo".to_string(),
        "leaf-1hop-proj".to_string(),
    );

    // Case 1: Direct inversion `root(0) <- A(1) <- R2(30) <- R1(20) <- H(50)`
    let a_b = make_commit_id_u32(1);
    let r2_b = make_commit_id_u32(2);
    let r1_b = make_commit_id_u32(3);
    let h_b = make_commit_id_u32(4);
    for (cid, ch_n, parents, g) in [
        (&a_b, 1u32, vec![root_b.clone()], 1u64),
        (&r2_b, 2, vec![a_b.clone()], 30),
        (&r1_b, 3, vec![r2_b.clone()], 20),
        (&h_b, 4, vec![r1_b.clone()], 50),
    ] {
        meta.put_commit(
            "leaf-1hop-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }
    let a = CommitId::from_bytes(&a_b);
    let r2 = CommitId::from_bytes(&r2_b);
    let r1 = CommitId::from_bytes(&r1_b);
    let h = CommitId::from_bytes(&h_b);

    let union_direct = ResolvedExpression::Union(
        Box::new(ResolvedExpression::Ancestors {
            heads: Box::new(ResolvedExpression::Commits(vec![h])),
            generation: 1..2,
            parents_range: PARENTS_RANGE_FULL,
        }),
        Box::new(ResolvedExpression::Commits(vec![r2.clone()])),
    );
    let rs_direct = idx.evaluate_revset(&union_direct, &jj_store).unwrap();
    let ids_direct = collect_revset_ids(rs_direct.as_ref()).await.unwrap();
    assert_eq!(
        ids_direct,
        vec![r1.clone(), r2.clone()],
        "Union(H-, R2) with direct inversion R1(20)->R2(30) must emit child R1 before parent R2"
    );
    let graph_direct: Vec<GraphNode<CommitId>> =
        rs_direct.stream_graph().try_collect().await.unwrap();
    assert_eq!(
        graph_direct,
        vec![
            (r1, vec![GraphEdge::direct(r2.clone())]),
            (r2, vec![GraphEdge::missing(a)]),
        ]
    );

    // Case 2a: Legacy `generation == 0` with `id(R2) > id(R1)`:
    //   root(0) <- R2(5) <- L(0) <- R1(5) <- H(10) and R2(5) <- H2(10).
    let r1_2a_b = make_commit_id_u32(10);
    let l_2a_b = make_commit_id_u32(11);
    let r2_2a_b = make_commit_id_u32(20); // id(R2) > id(R1)
    let h_2a_b = make_commit_id_u32(21);
    let h2_2a_b = make_commit_id_u32(22);
    for (cid, ch_n, parents, g) in [
        (&r2_2a_b, 20u32, vec![root_b.clone()], 5u64),
        (&l_2a_b, 11, vec![r2_2a_b.clone()], 0),
        (&r1_2a_b, 10, vec![l_2a_b.clone()], 5),
        (&h_2a_b, 21, vec![r1_2a_b.clone()], 10),
        (&h2_2a_b, 22, vec![r2_2a_b.clone()], 10),
    ] {
        meta.put_commit(
            "leaf-1hop-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }
    let r1_2a = CommitId::from_bytes(&r1_2a_b);
    let r2_2a = CommitId::from_bytes(&r2_2a_b);
    let h_2a = CommitId::from_bytes(&h_2a_b);
    let h2_2a = CommitId::from_bytes(&h2_2a_b);
    assert!(r2_2a > r1_2a);

    let union_legacy = ResolvedExpression::Union(
        Box::new(ResolvedExpression::Ancestors {
            heads: Box::new(ResolvedExpression::Commits(vec![h_2a.clone()])),
            generation: 1..2,
            parents_range: PARENTS_RANGE_FULL,
        }),
        Box::new(ResolvedExpression::Commits(vec![r2_2a.clone()])),
    );
    let rs_union_legacy = idx.evaluate_revset(&union_legacy, &jj_store).unwrap();
    assert_eq!(
        collect_revset_ids(rs_union_legacy.as_ref()).await.unwrap(),
        vec![r1_2a.clone(), r2_2a.clone()],
        "Union(H-, R2) with legacy L(0) and id(R2) > id(R1) must emit child R1 before ancestor R2"
    );
    let graph_union_legacy: Vec<GraphNode<CommitId>> =
        rs_union_legacy.stream_graph().try_collect().await.unwrap();
    assert_eq!(
        graph_union_legacy,
        vec![
            (r1_2a, vec![GraphEdge::indirect(r2_2a.clone())]),
            (r2_2a, vec![GraphEdge::missing(root.clone())]),
        ]
    );

    // Multi-head `Ancestors([H, H2], 1..2)` with `id(R2) > id(R1)`: `R2(5)` pops before `R1(5)`
    // and is yielded Ordered, then `R1(5) -> L(0)` is caught post-yield and fails closed with
    // `StoreError::Corruption` rather than silently emitting `[R2, R1]` or `Missing(L)`.
    let multi_head_2a = ResolvedExpression::Ancestors {
        heads: Box::new(ResolvedExpression::Commits(vec![h_2a, h2_2a])),
        generation: 1..2,
        parents_range: PARENTS_RANGE_FULL,
    };
    let rs_multi_2a = idx.evaluate_revset(&multi_head_2a, &jj_store).unwrap();
    let err_stream = collect_revset_ids(rs_multi_2a.as_ref()).await.unwrap_err();
    assert_is_corruption_err(
        &err_stream,
        "Ancestors([H, H2], 1..2) with id(R2) > id(R1) must fail closed post-yield",
    );
    let err_graph = rs_multi_2a
        .stream_graph()
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    assert_is_corruption_err(
        &err_graph,
        "Ancestors([H, H2], 1..2) stream_graph with id(R2) > id(R1) must fail closed post-yield",
    );

    // Case 2b: Same legacy topology with `id(R1) > id(R2)`: `R1(5)` pops first, catches
    // `R1(5) -> L(0)` pre-yield, falls back to Kahn, and emits `[R1, R2]` + `Indirect(R2)`.
    let r2_2b_b = make_commit_id_u32(30);
    let l_2b_b = make_commit_id_u32(31);
    let r1_2b_b = make_commit_id_u32(40); // id(R1) > id(R2)
    let h_2b_b = make_commit_id_u32(41);
    let h2_2b_b = make_commit_id_u32(42);
    for (cid, ch_n, parents, g) in [
        (&r2_2b_b, 30u32, vec![root_b], 5u64),
        (&l_2b_b, 31, vec![r2_2b_b.clone()], 0),
        (&r1_2b_b, 40, vec![l_2b_b.clone()], 5),
        (&h_2b_b, 41, vec![r1_2b_b.clone()], 10),
        (&h2_2b_b, 42, vec![r2_2b_b.clone()], 10),
    ] {
        meta.put_commit(
            "leaf-1hop-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }
    let r1_2b = CommitId::from_bytes(&r1_2b_b);
    let r2_2b = CommitId::from_bytes(&r2_2b_b);
    let h_2b = CommitId::from_bytes(&h_2b_b);
    let h2_2b = CommitId::from_bytes(&h2_2b_b);
    assert!(r1_2b > r2_2b);

    let multi_head_2b = ResolvedExpression::Ancestors {
        heads: Box::new(ResolvedExpression::Commits(vec![h_2b, h2_2b])),
        generation: 1..2,
        parents_range: PARENTS_RANGE_FULL,
    };
    let rs_multi_2b = idx.evaluate_revset(&multi_head_2b, &jj_store).unwrap();
    assert_eq!(
        collect_revset_ids(rs_multi_2b.as_ref()).await.unwrap(),
        vec![r1_2b.clone(), r2_2b.clone()]
    );
    let graph_multi_2b: Vec<GraphNode<CommitId>> =
        rs_multi_2b.stream_graph().try_collect().await.unwrap();
    assert_eq!(
        graph_multi_2b,
        vec![
            (r1_2b, vec![GraphEdge::indirect(r2_2b.clone())]),
            (r2_2b, vec![GraphEdge::missing(root)]),
        ]
    );
}

/// Regression tests for `eval_set_combinator_stream` (no O(N^2) AST cloning, mixed Ordered +
/// Unordered inputs in both orderings) and `MAX_REVSET_EXPR_DEPTH` enforcement.
#[tokio::test]
async fn test_set_combinators_mixed_ordered_unordered_and_expr_depth_cap() {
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
        .register_repo_in_project("comb-repo", Some("comb-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    // Monotonic branch: root(0) <- M1(1) <- M2(2) <- M3(3)
    // Legacy branch:    root(0) <- L1(0) <- L2(0)
    // Shared merge:     M2(2) + L1(0) -> U(0) (legacy child)
    let m1_b = make_commit_id_u32(1);
    let m2_b = make_commit_id_u32(2);
    let m3_b = make_commit_id_u32(3);
    let l1_b = make_commit_id_u32(4);
    let l2_b = make_commit_id_u32(5);
    let u_b = make_commit_id_u32(6);
    for (cid, ch_n, parents, g) in [
        (&m1_b, 1u32, vec![root_b.clone()], 1u64),
        (&m2_b, 2, vec![m1_b.clone()], 2),
        (&m3_b, 3, vec![m2_b.clone()], 3),
        (&l1_b, 4, vec![root_b], 0),
        (&l2_b, 5, vec![l1_b.clone()], 0),
        (&u_b, 6, vec![m2_b.clone(), l1_b.clone()], 0),
    ] {
        meta.put_commit(
            "comb-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }
    let m1 = CommitId::from_bytes(&m1_b);
    let m2 = CommitId::from_bytes(&m2_b);
    let m3 = CommitId::from_bytes(&m3_b);
    let l1 = CommitId::from_bytes(&l1_b);
    let u = CommitId::from_bytes(&u_b);

    let jj_store = make_jj_store(&store, "comb-repo", "comb-proj");
    let idx = ServerIndex::with_project_id(store, "comb-repo".to_string(), "comb-proj".to_string());

    let ordered_expr = ResolvedExpression::Commits(vec![m3.clone(), m2.clone(), m1.clone()]);
    let unordered_expr = ResolvedExpression::Commits(vec![u.clone(), m2.clone(), l1.clone()]);

    assert!(
        revset::collect_stream_events_for_test(idx.clone(), jj_store.clone(), ordered_expr.clone())
            .await
            .unwrap()
            .iter()
            .all(|(_, ordered)| *ordered)
    );
    assert!(
        revset::collect_stream_events_for_test(
            idx.clone(),
            jj_store.clone(),
            unordered_expr.clone()
        )
        .await
        .unwrap()
        .iter()
        .all(|(_, ordered)| !*ordered)
    );

    // 1. Intersection: (Ordered, Unordered) and (Unordered, Ordered)
    for (label, lhs, rhs) in [
        (
            "inter(ordered, unordered)",
            ordered_expr.clone(),
            unordered_expr.clone(),
        ),
        (
            "inter(unordered, ordered)",
            unordered_expr.clone(),
            ordered_expr.clone(),
        ),
    ] {
        let events = revset::collect_stream_events_for_test(
            idx.clone(),
            jj_store.clone(),
            ResolvedExpression::Intersection(Box::new(lhs), Box::new(rhs)),
        )
        .await
        .unwrap();
        assert_eq!(events, vec![(m2.clone(), false)], "{label}");
    }

    // 2. Difference: (Ordered, Unordered) -> [M3, M1] and (Unordered, Ordered) -> [U, L1]
    let diff_ou = revset::collect_stream_events_for_test(
        idx.clone(),
        jj_store.clone(),
        ResolvedExpression::Difference(
            Box::new(ordered_expr.clone()),
            Box::new(unordered_expr.clone()),
        ),
    )
    .await
    .unwrap();
    assert_eq!(diff_ou, vec![(m3.clone(), false), (m1.clone(), false)]);

    let diff_uo = revset::collect_stream_events_for_test(
        idx.clone(),
        jj_store.clone(),
        ResolvedExpression::Difference(Box::new(unordered_expr), Box::new(ordered_expr)),
    )
    .await
    .unwrap();
    assert_eq!(diff_uo, vec![(u, false), (l1, false)]);

    // 3. Deeply nested combinator chain within `MAX_REVSET_EXPR_DEPTH` (exact depth 256):
    //    `(((M3 | M2) ~ M1) ~ M1) ...` (255 nested combinators -> depth 256).
    let mut deep_ok = ResolvedExpression::Union(
        Box::new(ResolvedExpression::Commits(vec![m3.clone()])),
        Box::new(ResolvedExpression::Commits(vec![m2.clone()])),
    );
    // Current depth is 2 (Union -> Commits). Add 254 Difference wrappers -> depth 256.
    for _ in 0..(revset::MAX_REVSET_EXPR_DEPTH - 2) {
        deep_ok = ResolvedExpression::Difference(
            Box::new(deep_ok),
            Box::new(ResolvedExpression::Commits(vec![m1.clone()])),
        );
    }
    let deep_ids = collect_revset_ids(idx.evaluate_revset(&deep_ok, &jj_store).unwrap().as_ref())
        .await
        .unwrap();
    assert_eq!(deep_ids, vec![m3, m2]);

    // 4. Depth `MAX_REVSET_EXPR_DEPTH + 1` (257) fails closed synchronously with
    //    `StoreError::InvalidArgument` on both `ServerIndex` and `ServerMutableIndex`.
    let too_deep = ResolvedExpression::Difference(
        Box::new(deep_ok),
        Box::new(ResolvedExpression::Commits(vec![m1])),
    );
    for (label, err) in [
        (
            "ServerIndex",
            idx.evaluate_revset(&too_deep, &jj_store).unwrap_err(),
        ),
        (
            "ServerMutableIndex",
            idx.start_modification()
                .as_index()
                .evaluate_revset(&too_deep, &jj_store)
                .unwrap_err(),
        ),
    ] {
        match err {
            RevsetEvaluationError::Other(source) => {
                assert!(
                    matches!(
                        source.downcast_ref::<StoreError>(),
                        Some(StoreError::InvalidArgument(_))
                    ),
                    "{label}: expected StoreError::InvalidArgument for over-deep revset, got {source:?}"
                );
            }
            other => panic!("{label}: expected RevsetEvaluationError::Other, got {other:?}"),
        }
    }
}

/// Regression test verifying that `fetch_commit_nodes_budgeted` in `revset` charges aggregate
/// visit budget for all uncharged commits BEFORE fetching any chunk, so multi-chunk requests
/// that exceed `max_total_walk_visits` perform 0 `MetadataStore` reads.
#[tokio::test]
async fn test_revset_fetch_budget_multi_chunk_aggregate_exhaustion_zero_store_reads() {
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
        .register_repo_in_project("revset-agg-repo", Some("revset-agg-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut ids = Vec::with_capacity(100);
    for i in 1..=100u32 {
        let cid = make_commit_id_u32(i);
        counting_meta
            .put_commit(
                "revset-agg-proj",
                &cid,
                &synthetic_proto_commit(&cid, &make_change_id_u32(i), vec![root_b.clone()]),
                1,
            )
            .await
            .unwrap();
        ids.push(CommitId::from_bytes(&cid));
    }

    let jj_store = make_jj_store(&store, "revset-agg-repo", "revset-agg-proj");
    let idx = ServerIndex::with_budget_and_project(
        store,
        "revset-agg-repo".to_string(),
        "revset-agg-proj".to_string(),
        IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 200,
            max_total_walk_visits: 80,
            ..IndexWalkLimits::default()
        }),
    );

    counting_meta.reset_commit_reads();
    let err = collect_revset_ids(
        idx.evaluate_revset(&ResolvedExpression::Commits(ids), &jj_store)
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap_err();
    match err {
        RevsetEvaluationError::Other(source) => {
            let exceeded = source
                .downcast_ref::<IndexWalkBudgetExceeded>()
                .unwrap_or_else(|| panic!("expected IndexWalkBudgetExceeded, got {source:?}"));
            assert_eq!(exceeded.limit, 80);
        }
        other => panic!("expected RevsetEvaluationError::Other, got {other:?}"),
    }
    assert_eq!(
        counting_meta.commit_reads(),
        0,
        "multi-chunk aggregate budget exhaustion in revset::fetch_commit_nodes_budgeted must perform 0 store reads"
    );
}

/// Regression test for `ContainingHandle` and `eval_reachable_stream`:
/// 1. `ContainingHandle::contains` charges `record_aggregate_visit()` on probes (zero-cache
///    absent/high-gen probes fail closed with `IndexWalkBudgetExceeded` and 0 store reads once
///    exhausted).
/// 2. Querying a non-root `generation == 0` commit against an `Ordered` stream does not
///    short-circuit prematurely via `min_ordered <= target_key`.
/// 3. Concurrent `futures::join!` calls sharing one `containing_fn` return exact answers.
/// 4. `eval_reachable_stream` downgrades `Ordered` domain events to `Unordered` when `sources`
///    was unordered so downstream `Ancestors(...)` routes through Kahn fallback cleanly.
#[tokio::test]
async fn test_containing_handle_budget_legacy_zero_concurrent_and_reachable_unordered() {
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
        .register_repo_in_project("ch-repo", Some("ch-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let root = CommitId::from_bytes(&root_b);
    let c1_b = make_commit_id_u32(1);
    let c2_b = make_commit_id_u32(2);
    let c3_b = make_commit_id_u32(3);
    let legacy_other_b = make_commit_id_u32(4);
    let high_other_b = make_commit_id_u32(5);
    for (cid, ch_n, parents, g) in [
        (&c1_b, 1u32, vec![root_b.clone()], 1u64),
        (&c2_b, 2, vec![c1_b.clone()], 2),
        (&c3_b, 3, vec![c2_b.clone()], 3),
        (&legacy_other_b, 4, vec![root_b.clone()], 0),
        (&high_other_b, 5, vec![root_b.clone()], 10),
    ] {
        counting_meta
            .put_commit(
                "ch-proj",
                cid,
                &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
                g,
            )
            .await
            .unwrap();
    }
    let c1 = CommitId::from_bytes(&c1_b);
    let c2 = CommitId::from_bytes(&c2_b);
    let c3 = CommitId::from_bytes(&c3_b);
    let legacy_other = CommitId::from_bytes(&legacy_other_b);
    let high_other = CommitId::from_bytes(&high_other_b);
    let missing = CommitId::from_bytes(&make_commit_id_u32(999));

    let jj_store = make_jj_store(&store, "ch-repo", "ch-proj");

    // 1. Repeated absent/high-gen probes honor `max_total_walk_visits` and stop issuing store reads.
    let tight_idx = ServerIndex::with_project_id_budget_and_cache_capacity(
        store.clone(),
        "ch-repo".to_string(),
        "ch-proj".to_string(),
        IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 20,
            max_total_walk_visits: 5,
            ..IndexWalkLimits::default()
        }),
        0,
    );
    let tight_rs = tight_idx
        .evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![c3.clone()])),
                generation: GENERATION_RANGE_FULL,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap();
    let tight_contains = tight_rs.containing_fn();
    // Prime `min_ordered` (uses 1 probe visit + 2 prechecked Ancestors visits [c3 + 1-hop c2] = 3).
    assert!(tight_contains(&c3).await.unwrap());
    assert_eq!(tight_idx.walk_budget().total_visits(), 3);
    // Remaining 2 aggregate visits cover 2 probes, then the next fails BEFORE hitting MetadataStore.
    assert!(!tight_contains(&high_other).await.unwrap());
    assert!(!tight_contains(&missing).await.unwrap());
    counting_meta.reset_commit_reads();
    let budget_err = tight_contains(&missing).await.unwrap_err();
    match budget_err {
        RevsetEvaluationError::Other(source) => {
            assert!(
                source.downcast_ref::<IndexWalkBudgetExceeded>().is_some(),
                "expected IndexWalkBudgetExceeded on repeated contains probes, got {source:?}"
            );
        }
        other => panic!("expected RevsetEvaluationError::Other, got {other:?}"),
    }
    assert_eq!(
        counting_meta.commit_reads(),
        0,
        "budget-exhausted ContainingHandle::contains must fail before querying MetadataStore"
    );

    // 2. Querying a non-root `generation == 0` commit against an `Ordered` stream drains the
    //    stream (no premature `min_ordered <= (0, id)` short-circuit) and returns `Ok(false)`.
    let idx =
        ServerIndex::with_project_id(store.clone(), "ch-repo".to_string(), "ch-proj".to_string());
    let anc_rs = idx
        .evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![c3.clone()])),
                generation: GENERATION_RANGE_FULL,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap();
    let legacy_contains = anc_rs.containing_fn();
    assert!(legacy_contains(&c3).await.unwrap());
    assert!(!legacy_contains(&legacy_other).await.unwrap());
    // After draining `::c3`, all ancestors are in `st.seen` so `c1` still returns `true`.
    assert!(legacy_contains(&c1).await.unwrap());

    // 3. Concurrent `futures::join!` calls sharing one `containing_fn`.
    let conc_rs = idx
        .evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![c3.clone()])),
                generation: GENERATION_RANGE_FULL,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap();
    let conc_contains = conc_rs.containing_fn();
    let (r_c1, r_c2, r_c3, r_high, r_miss, r_root) = futures::join!(
        conc_contains(&c1),
        conc_contains(&c2),
        conc_contains(&c3),
        conc_contains(&high_other),
        conc_contains(&missing),
        conc_contains(&root),
    );
    assert!(r_c1.unwrap());
    assert!(r_c2.unwrap());
    assert!(r_c3.unwrap());
    assert!(!r_high.unwrap());
    assert!(!r_miss.unwrap());
    assert!(r_root.unwrap());

    // 4. `eval_reachable_stream` propagates `Unordered` from `sources` even when `domain` is `Ordered`:
    //    root(0) <- P(8) <- L2(0) <- M(1) <- A(2) <- L(0) <- Y(5) <- B(10)
    let p_b = make_commit_id_u32(51);
    let l2_b = make_commit_id_u32(52);
    let m_b = make_commit_id_u32(53);
    let a_b = make_commit_id_u32(54);
    let l_b = make_commit_id_u32(55);
    let y_b = make_commit_id_u32(56);
    let b_b = make_commit_id_u32(57);
    for (cid, ch_n, parents, g) in [
        (&p_b, 51u32, vec![root_b], 8u64),
        (&l2_b, 52, vec![p_b.clone()], 0),
        (&m_b, 53, vec![l2_b.clone()], 1),
        (&a_b, 54, vec![m_b.clone()], 2),
        (&l_b, 55, vec![a_b.clone()], 0),
        (&y_b, 56, vec![l_b.clone()], 5),
        (&b_b, 57, vec![y_b.clone()], 10),
    ] {
        counting_meta
            .put_commit(
                "ch-proj",
                cid,
                &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
                g,
            )
            .await
            .unwrap();
    }
    let p = CommitId::from_bytes(&p_b);
    let l2 = CommitId::from_bytes(&l2_b);
    let m = CommitId::from_bytes(&m_b);
    let a = CommitId::from_bytes(&a_b);
    let b = CommitId::from_bytes(&b_b);

    let reachable_expr = ResolvedExpression::Reachable {
        sources: Box::new(ResolvedExpression::Roots(Box::new(
            ResolvedExpression::Commits(vec![a.clone(), b]),
        ))),
        domain: Box::new(ResolvedExpression::Commits(vec![a.clone()])),
    };
    let reach_events = revset::collect_stream_events_for_test(
        idx.clone(),
        jj_store.clone(),
        reachable_expr.clone(),
    )
    .await
    .unwrap();
    assert_eq!(
        reach_events,
        vec![(a.clone(), false)],
        "eval_reachable_stream must downgrade Ordered domain to Unordered when sources is Unordered"
    );
    let anc_reach = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(reachable_expr),
                generation: GENERATION_RANGE_FULL,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(anc_reach, vec![a, m, l2, p, root]);
}

/// Regression test for simplified unfiltered `HeadsRange` fallback on legacy/non-monotonic graphs
/// with both empty and non-empty roots and restricted `parents_range`.
#[tokio::test]
async fn test_heads_range_unfiltered_non_monotonic_fallback_with_restricted_parents_range() {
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
        .register_repo_in_project("hr-fb-repo", Some("hr-fb-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    // Legacy `generation == 0` diamond + side branch:
    //   root <- A <- B <- M([B, C]), root <- A <- C, root <- A <- D
    let a_b = make_commit_id_u32(1);
    let b_b = make_commit_id_u32(2);
    let c_b = make_commit_id_u32(3);
    let d_b = make_commit_id_u32(4);
    let m_b = make_commit_id_u32(5);
    for (cid, ch_n, parents) in [
        (&a_b, 1u32, vec![root_b]),
        (&b_b, 2, vec![a_b.clone()]),
        (&c_b, 3, vec![a_b.clone()]),
        (&d_b, 4, vec![a_b.clone()]),
        (&m_b, 5, vec![b_b.clone(), c_b.clone()]),
    ] {
        meta.put_commit(
            "hr-fb-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            0,
        )
        .await
        .unwrap();
    }
    let a = CommitId::from_bytes(&a_b);
    let b = CommitId::from_bytes(&b_b);
    let c = CommitId::from_bytes(&c_b);
    let d = CommitId::from_bytes(&d_b);
    let m = CommitId::from_bytes(&m_b);

    let jj_store = make_jj_store(&store, "hr-fb-repo", "hr-fb-proj");
    let idx =
        ServerIndex::with_project_id(store, "hr-fb-repo".to_string(), "hr-fb-proj".to_string());

    // `heads(B..[M, C, D, A])` with `parents_range: 0..1`:
    // `A` and `B` are excluded by `::B`; `C` is a DAG ancestor of `M` (via parent 1) so
    // surviving heads are `{M, D}` as `Unordered`.
    let hr_expr = ResolvedExpression::HeadsRange {
        roots: Box::new(ResolvedExpression::Commits(vec![b])),
        heads: Box::new(ResolvedExpression::Commits(vec![
            m.clone(),
            c.clone(),
            d.clone(),
            a,
        ])),
        parents_range: 0..1,
        filter: None,
    };
    let events = revset::collect_stream_events_for_test(idx.clone(), jj_store.clone(), hr_expr)
        .await
        .unwrap();
    assert!(events.iter().all(|(_, ordered)| !*ordered));
    assert_eq!(
        events.into_iter().map(|(id, _)| id).collect::<HashSet<_>>(),
        HashSet::from([m.clone(), d.clone()])
    );

    // Empty roots with legacy heads `[M, C]` -> `[M]` (Unordered).
    let hr_empty_roots = ResolvedExpression::HeadsRange {
        roots: Box::new(ResolvedExpression::Commits(Vec::new())),
        heads: Box::new(ResolvedExpression::Commits(vec![m.clone(), c])),
        parents_range: 0..1,
        filter: None,
    };
    let events_empty = revset::collect_stream_events_for_test(idx, jj_store, hr_empty_roots)
        .await
        .unwrap();
    assert_eq!(events_empty, vec![(m, false)]);
}

/// Verifies `Revset::count_estimate()` returns `(256, None)` when a revset has `> 256` commits
/// and exact `(N, Some(N))` below the sampling cap.
#[tokio::test]
async fn test_count_estimate_caps_at_256_for_large_revset() {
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
        .register_repo_in_project("cnt-repo", Some("cnt-proj"), None)
        .await
        .unwrap();

    let mut parent = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut tip = root_commit_id();
    for i in 1..=260u32 {
        let cid = make_commit_id_u32(i);
        meta.put_commit(
            "cnt-proj",
            &cid,
            &synthetic_proto_commit(&cid, &make_change_id_u32(i), vec![parent]),
            u64::from(i),
        )
        .await
        .unwrap();
        tip = CommitId::from_bytes(&cid);
        parent = cid;
    }

    let jj_store = make_jj_store(&store, "cnt-repo", "cnt-proj");
    let idx = ServerIndex::with_project_id(store, "cnt-repo".to_string(), "cnt-proj".to_string());

    let large_rs = idx
        .evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![tip.clone()])),
                generation: GENERATION_RANGE_FULL,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap();
    assert_eq!(large_rs.count_estimate().await.unwrap(), (256, None));

    let under_cap_rs = idx
        .evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![tip])),
                generation: 0..255,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap();
    assert_eq!(
        under_cap_rs.count_estimate().await.unwrap(),
        (255, Some(255))
    );
}

/// Regression test verifying `check_expr_depth` exhaustively walks embedded
/// `ResolvedPredicateExpression` (`NotIn`, `Union`, `Set`), `StringExpression`, and
/// `FilesetExpression` trees inside `FilterWithin` and `HeadsRange`, rejecting trees deeper than
/// `MAX_REVSET_EXPR_DEPTH` synchronously with `StoreError::InvalidArgument` before cloning while
/// accepting predicate trees at exact `MAX_REVSET_EXPR_DEPTH`.
#[tokio::test]
async fn test_check_expr_depth_enforces_limit_across_predicates_strings_and_filesets() {
    use jj_lib::fileset::FilesetExpression;
    use jj_lib::revset::{ResolvedPredicateExpression, RevsetFilterPredicate};
    use jj_lib::str_util::StringExpression;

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
        .register_repo_in_project("pred-depth-repo", Some("pred-depth-proj"), None)
        .await
        .unwrap();

    let jj_store = make_jj_store(&store, "pred-depth-repo", "pred-depth-proj");
    let idx = ServerIndex::with_project_id(
        store,
        "pred-depth-repo".to_string(),
        "pred-depth-proj".to_string(),
    );
    let root = root_commit_id();

    let assert_depth_rejected = |label: &str, expr: &ResolvedExpression| {
        for (idx_label, err) in [
            (
                "ServerIndex",
                idx.evaluate_revset(expr, &jj_store).unwrap_err(),
            ),
            (
                "ServerMutableIndex",
                idx.start_modification()
                    .as_index()
                    .evaluate_revset(expr, &jj_store)
                    .unwrap_err(),
            ),
            (
                "evaluate_with_diff_limits",
                revset::evaluate_with_diff_limits(
                    idx.clone(),
                    jj_store.clone(),
                    expr.clone(),
                    revset::RevsetDiffLimits::default(),
                )
                .unwrap_err(),
            ),
        ] {
            match err {
                RevsetEvaluationError::Other(source) => {
                    assert!(
                        matches!(
                            source.downcast_ref::<StoreError>(),
                            Some(StoreError::InvalidArgument(_))
                        ),
                        "{label} ({idx_label}): expected StoreError::InvalidArgument, got {source:?}"
                    );
                }
                other => {
                    panic!(
                        "{label} ({idx_label}): expected RevsetEvaluationError::Other, got {other:?}"
                    )
                }
            }
        }
    };

    // 1. Nested `ResolvedPredicateExpression` (`NotIn` / `Union`) inside `FilterWithin` and `HeadsRange`.
    let mut pred_ok = ResolvedPredicateExpression::Filter(RevsetFilterPredicate::Signed);
    // FilterWithin/HeadsRange (1) -> pred (2); adding `MAX - 2` layers yields exact depth `MAX`.
    for i in 0..(revset::MAX_REVSET_EXPR_DEPTH - 2) {
        pred_ok = if i % 2 == 0 {
            ResolvedPredicateExpression::NotIn(Box::new(pred_ok))
        } else {
            ResolvedPredicateExpression::Union(
                Box::new(pred_ok),
                Box::new(ResolvedPredicateExpression::Filter(
                    RevsetFilterPredicate::HasConflict,
                )),
            )
        };
    }
    let fw_pred_ok = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Commits(vec![root.clone()])),
        predicate: pred_ok.clone(),
    };
    let fw_rs = idx
        .evaluate_revset(&fw_pred_ok, &jj_store)
        .expect("FilterWithin at exact MAX_REVSET_EXPR_DEPTH must pass depth check");
    let fw_ids = collect_revset_ids(fw_rs.as_ref()).await.unwrap();
    assert_eq!(fw_ids, vec![root.clone()]);

    let hr_pred_ok = ResolvedExpression::HeadsRange {
        roots: Box::new(ResolvedExpression::Commits(Vec::new())),
        heads: Box::new(ResolvedExpression::Commits(vec![root.clone()])),
        parents_range: PARENTS_RANGE_FULL,
        filter: Some(pred_ok.clone()),
    };
    let hr_rs = idx
        .evaluate_revset(&hr_pred_ok, &jj_store)
        .expect("HeadsRange filter at exact MAX_REVSET_EXPR_DEPTH must pass depth check");
    let hr_ids = collect_revset_ids(hr_rs.as_ref()).await.unwrap();
    assert_eq!(hr_ids, vec![root.clone()]);

    let pred_too_deep = ResolvedPredicateExpression::NotIn(Box::new(pred_ok));
    assert_depth_rejected(
        "FilterWithin deep predicate",
        &ResolvedExpression::FilterWithin {
            candidates: Box::new(ResolvedExpression::Commits(vec![root.clone()])),
            predicate: pred_too_deep.clone(),
        },
    );
    assert_depth_rejected(
        "HeadsRange deep predicate",
        &ResolvedExpression::HeadsRange {
            roots: Box::new(ResolvedExpression::Commits(Vec::new())),
            heads: Box::new(ResolvedExpression::Commits(vec![root.clone()])),
            parents_range: PARENTS_RANGE_FULL,
            filter: Some(pred_too_deep),
        },
    );

    // 2. Nested `ResolvedPredicateExpression::Set(expr)` exceeding depth.
    let mut set_expr_ok = ResolvedExpression::Commits(vec![root.clone()]);
    // FilterWithin (1) -> Set (2) -> Commits (3); adding `MAX - 3` wrappers yields exact depth `MAX`.
    for _ in 0..(revset::MAX_REVSET_EXPR_DEPTH - 3) {
        set_expr_ok = ResolvedExpression::Heads(Box::new(set_expr_ok));
    }
    assert!(
        idx.evaluate_revset(
            &ResolvedExpression::FilterWithin {
                candidates: Box::new(ResolvedExpression::Commits(vec![root.clone()])),
                predicate: ResolvedPredicateExpression::Set(Box::new(set_expr_ok.clone())),
            },
            &jj_store,
        )
        .is_ok(),
        "FilterWithin::Set at exact MAX_REVSET_EXPR_DEPTH must pass depth check"
    );
    let set_expr_too_deep = ResolvedExpression::Heads(Box::new(set_expr_ok));
    assert_depth_rejected(
        "FilterWithin deep Set",
        &ResolvedExpression::FilterWithin {
            candidates: Box::new(ResolvedExpression::Commits(vec![root.clone()])),
            predicate: ResolvedPredicateExpression::Set(Box::new(set_expr_too_deep)),
        },
    );

    // 3. Nested `StringExpression` inside `RevsetFilterPredicate::Description`.
    let mut str_ok = StringExpression::exact("needle");
    // FilterWithin (1) -> Filter(Description) (2) -> Pattern (3); `MAX - 3` wrappers => exact depth `MAX`.
    for i in 0..(revset::MAX_REVSET_EXPR_DEPTH - 3) {
        str_ok = if i % 2 == 0 {
            StringExpression::NotIn(Box::new(str_ok))
        } else {
            StringExpression::Union(Box::new(str_ok), Box::new(StringExpression::exact("x")))
        };
    }
    assert!(
        idx.evaluate_revset(
            &ResolvedExpression::FilterWithin {
                candidates: Box::new(ResolvedExpression::Commits(vec![root.clone()])),
                predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::Description(
                    str_ok.clone()
                )),
            },
            &jj_store,
        )
        .is_ok(),
        "FilterWithin Description StringExpression at exact MAX_REVSET_EXPR_DEPTH must pass depth check"
    );
    let str_too_deep = StringExpression::NotIn(Box::new(str_ok));
    assert_depth_rejected(
        "FilterWithin deep StringExpression",
        &ResolvedExpression::FilterWithin {
            candidates: Box::new(ResolvedExpression::Commits(vec![root.clone()])),
            predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::Description(
                str_too_deep,
            )),
        },
    );

    // 4. Nested `FilesetExpression` (`UnionAll` / `Difference`) inside `HeadsRange` filter.
    let mut fs_ok = FilesetExpression::all();
    // HeadsRange (1) -> Filter(File) (2) -> All (3); `MAX - 3` wrappers => exact depth `MAX`.
    for i in 0..(revset::MAX_REVSET_EXPR_DEPTH - 3) {
        fs_ok = if i % 2 == 0 {
            FilesetExpression::UnionAll(vec![fs_ok, FilesetExpression::none()])
        } else {
            FilesetExpression::Difference(Box::new(fs_ok), Box::new(FilesetExpression::none()))
        };
    }
    assert!(
        idx.evaluate_revset(
            &ResolvedExpression::HeadsRange {
                roots: Box::new(ResolvedExpression::Commits(Vec::new())),
                heads: Box::new(ResolvedExpression::Commits(vec![root.clone()])),
                parents_range: PARENTS_RANGE_FULL,
                filter: Some(ResolvedPredicateExpression::Filter(
                    RevsetFilterPredicate::File(fs_ok.clone()),
                )),
            },
            &jj_store,
        )
        .is_ok(),
        "HeadsRange File FilesetExpression at exact MAX_REVSET_EXPR_DEPTH must pass depth check"
    );
    let fs_too_deep =
        FilesetExpression::Intersection(Box::new(fs_ok), Box::new(FilesetExpression::all()));
    assert_depth_rejected(
        "HeadsRange deep FilesetExpression",
        &ResolvedExpression::HeadsRange {
            roots: Box::new(ResolvedExpression::Commits(Vec::new())),
            heads: Box::new(ResolvedExpression::Commits(vec![root])),
            parents_range: PARENTS_RANGE_FULL,
            filter: Some(ResolvedPredicateExpression::Filter(
                RevsetFilterPredicate::File(fs_too_deep),
            )),
        },
    );
}

/// Regression test verifying `ServerRevset` lazy streams (`stream().commits(&jj_store)`,
/// `commit_change_ids()`, `stream_graph()`, and `containing_fn()`) neither self-deadlock on a
/// 1-connection pool when interleaved with tree/diff reads nor drop in-flight DB queries on
/// early `.take(3)` cancellation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_server_revset_commits_interleaved_diffs_and_early_drop_avoid_pool_deadlock() {
    use jj_lib::backend::{Commit as JjBackendCommit, CopyId};
    use jj_lib::matchers::EverythingMatcher;
    use jj_lib::repo_path::RepoPath;
    use jj_lib::revset::RevsetStreamExt as _;

    use crate::jj_lib_adapters::tests::PooledMetadataStore;

    const CHAIN_LEN: usize = 14;

    let meta = Arc::new(PooledMetadataStore::new(
        1,
        std::time::Duration::from_millis(2),
    ));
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
        .register_repo_in_project("revset-pool-repo", Some("revset-pool-proj"), None)
        .await
        .unwrap();

    // Seed a 14-commit linear chain with real multi-directory trees so `diff_for_file_system`
    // performs real `read_tree` DB lookups per yielded commit.
    let seed_store = make_jj_store(&store, "revset-pool-repo", "revset-pool-proj");
    let empty_tree = MergedTree::resolved(seed_store.clone(), seed_store.empty_tree_id().clone());
    let mut parent_id = seed_store.root_commit_id().clone();
    let mut expected_chain = Vec::with_capacity(CHAIN_LEN);
    for i in 0..CHAIN_LEN {
        let mut builder = MergedTreeBuilder::new(empty_tree.clone());
        for s in 0..2usize {
            let path_str = format!("dir_{i:02}/sub_{s:02}/file.txt");
            let path = RepoPath::from_internal_string(&path_str).unwrap();
            let payload = format!("commit {i:02} subdir {s:02}\n");
            let fid = seed_store
                .write_file(path, &mut payload.as_bytes())
                .await
                .unwrap();
            builder.set_or_remove(
                path.to_owned(),
                Some(TreeValue::File {
                    id: fid,
                    executable: false,
                    copy_id: CopyId::placeholder(),
                }),
            );
        }
        let tree = builder.write_tree().await.unwrap();
        let commit = JjBackendCommit {
            parents: vec![parent_id.clone()],
            predecessors: Vec::new(),
            root_tree: tree.tree_ids().clone(),
            conflict_labels: Merge::resolved(String::new()),
            change_id: ChangeId::from_bytes(&make_change_id_u32((i + 1) as u32)),
            description: format!("pool chain commit {i:02}\n"),
            author: make_sig("Test", "test@example.com", 1_700_000_000_000 + i as i64),
            committer: make_sig("Test", "test@example.com", 1_700_000_000_000 + i as i64),
            secure_sig: None,
        };
        let written = seed_store.write_commit(commit, None).await.unwrap();
        parent_id = written.id().clone();
        expected_chain.push(parent_id.clone());
    }
    let tip = parent_id;
    let ancestors_expr = ResolvedExpression::Ancestors {
        heads: Box::new(ResolvedExpression::Commits(vec![tip.clone()])),
        generation: GENERATION_RANGE_FULL,
        parents_range: PARENTS_RANGE_FULL,
    };

    // 1) Full `ServerRevset::stream().commits(&jj_store)` with interleaved `parent_tree` +
    // `diff_for_file_system` on a 1-permit pool, both with pre-warmed `tip` (guarantees
    // `Buffered(8)` yields `tip` while `ServerRevset::stream()` is mid-fetch on the next ancestor)
    // and with a completely cold `JjStore`.
    for prewarm_tip in [true, false] {
        let jj_store = make_jj_store(&store, "revset-pool-repo", "revset-pool-proj");
        if prewarm_tip {
            let _ = jj_store.get_commit_async(&tip).await.unwrap();
        }
        let idx = ServerIndex::with_project_id(
            store.clone(),
            "revset-pool-repo".to_string(),
            "revset-pool-proj".to_string(),
        );
        let rs = idx.evaluate_revset(&ancestors_expr, &jj_store).unwrap();

        meta.reset_counters();
        let mut stream = rs.stream().commits(&jj_store);
        let mut yielded = Vec::new();
        let mut total_diff_entries = 0usize;
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while let Some(commit_res) = stream.next().await {
                let commit = commit_res.unwrap();
                let parent_tree = commit.parent_tree(&idx).await.unwrap();
                let tree = commit.tree();
                let mut diffs = parent_tree.diff_for_file_system(&tree, &EverythingMatcher);
                while let Some(entry) = diffs.next().await {
                    let _ = entry.values.unwrap();
                    total_diff_entries += 1;
                }
                yielded.push(commit.id().clone());
            }
        })
        .await
        .expect(
            "1-permit ServerRevset::stream().commits() with interleaved diffs must not deadlock",
        );
        drop(stream);

        let mut expected_rev = expected_chain.clone();
        expected_rev.reverse();
        expected_rev.push(root_commit_id());
        assert_eq!(yielded, expected_rev);
        assert!(total_diff_entries >= CHAIN_LEN * 2);
        assert!(
            meta.started_index_reads() >= CHAIN_LEN,
            "expected at least {CHAIN_LEN} index reads, got {}",
            meta.started_index_reads()
        );
        assert!(meta.started_tree_reads() > 0);
        meta.wait_for_reads_settled().await;
        assert_eq!(meta.dropped_in_flight_commit_reads(), 0);
        assert_eq!(meta.dropped_in_flight_tree_reads(), 0);
        assert_eq!(meta.completed_commit_reads(), meta.started_commit_reads());
        assert_eq!(meta.completed_tree_reads(), meta.started_tree_reads());
        assert_eq!(meta.pool_available_permits(), 1);
    }

    // 2) Early `.take(3)` drop on `ServerRevset::stream().commits(&jj_store)` with interleaved
    // tree diffs (both pre-warmed `tip` and cold `JjStore`) must finish all in-flight index and
    // commit DB reads cleanly with zero drops and zero pool deadlock.
    for prewarm_tip in [true, false] {
        let jj_store = make_jj_store(&store, "revset-pool-repo", "revset-pool-proj");
        if prewarm_tip {
            let _ = jj_store.get_commit_async(&tip).await.unwrap();
        }
        let idx = ServerIndex::with_project_id(
            store.clone(),
            "revset-pool-repo".to_string(),
            "revset-pool-proj".to_string(),
        );
        let rs = idx.evaluate_revset(&ancestors_expr, &jj_store).unwrap();

        meta.reset_counters();
        let mut taken = Vec::new();
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let mut stream = rs.stream().commits(&jj_store).take(3);
            while let Some(commit_res) = stream.next().await {
                let commit = commit_res.unwrap();
                let parent_tree = commit.parent_tree(&idx).await.unwrap();
                let tree = commit.tree();
                let mut diffs = parent_tree.diff_for_file_system(&tree, &EverythingMatcher);
                while let Some(entry) = diffs.next().await {
                    let _ = entry.values.unwrap();
                }
                taken.push(commit.id().clone());
            }
        })
        .await
        .expect("1-permit ServerRevset::stream().commits().take(3) must not deadlock");

        assert_eq!(taken.len(), 3);
        assert_eq!(taken[0], expected_chain[CHAIN_LEN - 1]);
        assert_eq!(taken[1], expected_chain[CHAIN_LEN - 2]);
        assert_eq!(taken[2], expected_chain[CHAIN_LEN - 3]);
        assert!(meta.started_index_reads() >= 3);
        meta.wait_for_reads_settled().await;
        assert_eq!(meta.dropped_in_flight_commit_reads(), 0);
        assert_eq!(meta.dropped_in_flight_tree_reads(), 0);
        assert_eq!(meta.completed_commit_reads(), meta.started_commit_reads());
        assert_eq!(meta.completed_tree_reads(), meta.started_tree_reads());
        assert_eq!(meta.pool_available_permits(), 1);
    }

    // 3) Early `.take(3)` on `commit_change_ids()` (with zero cache capacity so `try_commit_node`
    // hits storage directly) and `stream_graph()`, plus `containing_fn()` probe dropped early.
    let jj_store = make_jj_store(&store, "revset-pool-repo", "revset-pool-proj");
    let uncached_idx = ServerIndex::with_project_id_and_cache_capacity(
        store.clone(),
        "revset-pool-repo".to_string(),
        "revset-pool-proj".to_string(),
        0,
    );
    let rs = uncached_idx
        .evaluate_revset(&ancestors_expr, &jj_store)
        .unwrap();

    meta.reset_counters();
    let change_pairs: Vec<_> = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        rs.commit_change_ids().take(3).try_collect(),
    )
    .await
    .expect("commit_change_ids().take(3) must not deadlock")
    .unwrap();
    assert_eq!(change_pairs.len(), 3);
    assert!(meta.started_index_reads() >= 3);
    meta.wait_for_reads_settled().await;
    assert_eq!(meta.dropped_in_flight_commit_reads(), 0);
    assert_eq!(meta.completed_commit_reads(), meta.started_commit_reads());
    assert_eq!(meta.pool_available_permits(), 1);

    meta.reset_counters();
    let graph_nodes: Vec<_> = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        rs.stream_graph().take(3).try_collect(),
    )
    .await
    .expect("stream_graph().take(3) must not deadlock")
    .unwrap();
    assert_eq!(graph_nodes.len(), 3);
    assert!(meta.started_index_reads() >= 3);
    meta.wait_for_reads_settled().await;
    assert_eq!(meta.dropped_in_flight_commit_reads(), 0);
    assert_eq!(meta.completed_commit_reads(), meta.started_commit_reads());
    assert_eq!(meta.pool_available_permits(), 1);

    meta.reset_counters();
    let contains = rs.containing_fn();
    assert!(contains(&expected_chain[CHAIN_LEN - 2]).await.unwrap());
    drop(contains);
    meta.wait_for_reads_settled().await;
    assert_eq!(meta.dropped_in_flight_commit_reads(), 0);
    assert_eq!(meta.completed_commit_reads(), meta.started_commit_reads());
    assert_eq!(meta.pool_available_permits(), 1);
}

/// Verifies `ServerIndex` spawn isolation invariants: RPC deadline/metrics propagation, caller-task
/// `ACTIVE_INDEX_WALK_BUDGET` accounting, clean completion on early drop for both `try_commit_node`
/// and `commit_nodes_batch_chunked`, cold-init cancellation during `resolve_repo_project`,
/// separate-semaphore non-starvation against `ServerBackend`, timeout caps, panic capture, and
/// non-Tokio inline fallback.
#[tokio::test]
async fn test_server_index_spawn_isolation_slots_cancellation_timeouts_and_panics() {
    use jj_lib::backend::{Backend as _, Commit as JjBackendCommit, CopyId, Tree, TreeValue};
    use jj_lib::repo_path::{RepoPath, RepoPathComponentBuf};

    use crate::jj_lib_adapters::tests::PooledMetadataStore;

    let meta = Arc::new(PooledMetadataStore::new(2, std::time::Duration::ZERO));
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
        .register_repo_in_project("idx-iso-repo", Some("idx-iso-proj"), None)
        .await
        .unwrap();

    let backend = ServerBackend::with_project(
        store.clone(),
        "idx-iso-repo".to_string(),
        "idx-iso-proj".to_string(),
    );
    let fid = backend
        .write_file(
            RepoPath::from_internal_string("f.txt").unwrap(),
            &mut b"index iso".as_slice(),
        )
        .await
        .unwrap();
    let tree = Tree::from_sorted_entries(vec![(
        RepoPathComponentBuf::new("f.txt".to_string()).unwrap(),
        TreeValue::File {
            id: fid,
            executable: false,
            copy_id: CopyId::placeholder(),
        },
    )]);
    let tree_id = backend.write_tree(RepoPath::root(), &tree).await.unwrap();
    let mut commit_ids = Vec::new();
    let mut parent = root_commit_id();
    for i in 1..=3u32 {
        let (cid, _) = backend
            .write_commit(
                JjBackendCommit {
                    parents: vec![parent],
                    predecessors: Vec::new(),
                    root_tree: Merge::resolved(tree_id.clone()),
                    conflict_labels: Merge::resolved(String::new()),
                    change_id: ChangeId::from_bytes(&make_change_id_u32(i)),
                    description: format!("idx iso {i}\n"),
                    author: make_sig("Alice", "alice@example.com", 1_700_000_000_000 + i as i64),
                    committer: make_sig("Alice", "alice@example.com", 1_700_000_000_000 + i as i64),
                    secure_sig: None,
                },
                None,
            )
            .await
            .unwrap();
        parent = cid.clone();
        commit_ids.push(cid);
    }
    let (c1, c2, c3) = (&commit_ids[0], &commit_ids[1], &commit_ids[2]);

    // 1) RPC deadline and metrics propagate into spawned `try_commit_node` and
    // `commit_nodes_batch_chunked`, while `ACTIVE_INDEX_WALK_BUDGET` stays accounted on the caller.
    let metrics = crate::metrics::ServerMetrics::new();
    let dl = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let task_budget = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 16,
        max_total_walk_visits: 32,
        ..IndexWalkLimits::default()
    });
    let idx = ServerIndex::with_project_id_and_cache_capacity(
        store.clone(),
        "idx-iso-repo".to_string(),
        "idx-iso-proj".to_string(),
        0,
    );
    meta.reset_counters();
    let is_anc = crate::resilience::with_rpc_context(
        Some(dl),
        Some(metrics.clone()),
        with_index_walk_budget(task_budget.clone(), idx.is_ancestor(c1, c3)),
    )
    .await
    .unwrap();
    assert!(is_anc);
    assert!(
        task_budget.total_visits() >= 2,
        "caller task-local budget must record visits, got {}",
        task_budget.total_visits()
    );
    assert_eq!(idx.walk_budget().total_visits(), 0);
    assert!(meta.started_index_reads() >= 2);
    assert!(
        meta.observed_deadlines
            .lock()
            .unwrap()
            .iter()
            .all(|d| *d == Some(dl))
    );
    assert!(
        meta.observed_metrics_present
            .lock()
            .unwrap()
            .iter()
            .all(|present| *present)
    );

    // 2) Dropping a started `try_commit_node` and `commit_nodes_batch_chunked` while paused at
    // `index_gate` lets both DB queries complete cleanly with zero mid-flight drops.
    meta.reset_counters();
    meta.index_gate.arm();
    {
        let entered = meta.index_gate.entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let mut fut = Box::pin(idx.try_commit_node(c1));
        tokio::select! {
            biased;
            () = &mut entered => {}
            res = &mut fut => panic!("gated try_commit_node must pause at index_gate, got {res:?}"),
        }
        assert_eq!(meta.started_index_reads(), 1);
    }
    meta.index_gate.release();
    meta.wait_for_reads_settled().await;
    assert_eq!(meta.completed_commit_reads(), 1);
    assert_eq!(meta.dropped_in_flight_commit_reads(), 0);

    meta.reset_counters();
    meta.index_gate.arm();
    {
        let entered = meta.index_gate.entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let batch_ids = [c1.clone(), c2.clone()];
        let mut fut = Box::pin(idx.commit_nodes_batch_chunked(&batch_ids));
        tokio::select! {
            biased;
            () = &mut entered => {}
            res = &mut fut => panic!("gated batch read must pause at index_gate, got {res:?}"),
        }
        assert_eq!(meta.started_index_reads(), 1);
    }
    meta.index_gate.release();
    meta.wait_for_reads_settled().await;
    assert_eq!(meta.completed_commit_reads(), 1);
    assert_eq!(meta.dropped_in_flight_commit_reads(), 0);

    // 3) Cold unpinned `ServerIndex::new` cancelled during `resolve_repo_project` lets repo lookup
    // finish cleanly and skips the commit / batch DB query.
    for is_batch in [false, true] {
        let cold_slots = Arc::new(tokio::sync::Semaphore::new(1));
        let cold_idx = ServerIndex::new(store.clone(), "idx-iso-repo".to_string())
            .with_index_read_slots(cold_slots.clone());
        meta.reset_counters();
        meta.repo_lookup_gate.arm();
        {
            let entered = meta.repo_lookup_gate.entered.notified();
            tokio::pin!(entered);
            entered.as_mut().enable();
            let batch_ids = [c1.clone(), c2.clone()];
            if is_batch {
                let mut fut = Box::pin(cold_idx.commit_nodes_batch_chunked(&batch_ids));
                tokio::select! {
                    biased;
                    () = &mut entered => {}
                    res = &mut fut => panic!("cold batch read must pause at repo_lookup_gate, got {res:?}"),
                }
            } else {
                let mut fut = Box::pin(cold_idx.try_commit_node(c1));
                tokio::select! {
                    biased;
                    () = &mut entered => {}
                    res = &mut fut => panic!("cold try_commit_node must pause at repo_lookup_gate, got {res:?}"),
                }
            }
            assert_eq!(cold_slots.available_permits(), 0);
        }
        meta.repo_lookup_gate.release();
        let permit = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            cold_slots.clone().acquire_owned(),
        )
        .await
        .expect("cold cancelled index read must release semaphore slot")
        .unwrap();
        drop(permit);
        assert_eq!(meta.started_index_reads(), 0);
        assert_eq!(meta.dropped_in_flight_commit_reads(), 0);
    }

    // 4) Separate semaphore non-starvation and queued-slot cancellation on `index_read_slots`.
    let idx_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let gated_idx = ServerIndex::with_project_id_and_cache_capacity(
        store.clone(),
        "idx-iso-repo".to_string(),
        "idx-iso-proj".to_string(),
        0,
    )
    .with_index_read_slots(idx_slots.clone());

    meta.reset_counters();
    meta.index_gate.arm();
    let entered = meta.index_gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    let mut r1 = Box::pin(gated_idx.try_commit_node(c1));
    tokio::select! {
        biased;
        () = &mut entered => {}
        res = &mut r1 => panic!("first index read must pause at index_gate, got {res:?}"),
    }
    assert_eq!(idx_slots.available_permits(), 0);

    // Saturating `index_read_slots` must never starve `ServerBackend::read_commit` or `read_tree`.
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        backend.read_tree(RepoPath::root(), &tree_id).await.unwrap();
        backend.read_commit(c1).await.unwrap();
    })
    .await
    .expect("saturating index_read_slots must not starve read_tree or read_commit");

    // Queue and drop `r2` behind `r1`, then release `r1` and run `r3`.
    {
        let mut r2 = Box::pin(gated_idx.try_commit_node(c2));
        tokio::select! {
            biased;
            res = &mut r2 => panic!("queued index read must wait on index_read_slots, got {res:?}"),
            () = tokio::task::yield_now() => {}
        }
    }
    meta.index_gate.release();
    assert!(r1.await.unwrap().is_some());
    assert!(gated_idx.try_commit_node(c3).await.unwrap().is_some());
    meta.wait_for_reads_settled().await;
    assert_eq!(meta.started_index_reads(), 2);
    assert_eq!(meta.dropped_in_flight_commit_reads(), 0);
    assert_eq!(idx_slots.available_permits(), 1);

    // 5) Stalled index reads time out cleanly under both `detached_read_timeout` (attached and
    // caller-dropped -> `Unavailable`) and active `RPC_DEADLINE` (`DeadlineExceeded`), releasing
    // semaphore permits in every case.
    let timeout_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let timeout_idx = ServerIndex::with_project_id_and_cache_capacity(
        store.clone(),
        "idx-iso-repo".to_string(),
        "idx-iso-proj".to_string(),
        0,
    )
    .with_index_read_slots(timeout_slots.clone())
    .with_detached_read_timeout(std::time::Duration::from_millis(50));

    meta.index_gate.arm();
    let detached_err = timeout_idx.try_commit_node(c1).await.unwrap_err();
    match detached_err {
        IndexError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::Unavailable(_))
                ),
                "expected StoreError::Unavailable on detached index timeout, got {source:?}"
            );
        }
        other => panic!("expected IndexError::Other on detached index timeout, got {other:?}"),
    }
    assert_eq!(timeout_slots.available_permits(), 1);
    meta.wait_for_reads_settled().await;

    {
        let entered = meta.index_gate.entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let mut fut = Box::pin(timeout_idx.try_commit_node(c1));
        tokio::select! {
            biased;
            () = &mut entered => {}
            res = &mut fut => panic!("expected index read to stall at index_gate, got {res:?}"),
        }
        assert_eq!(timeout_slots.available_permits(), 0);
    }
    let freed = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        timeout_slots.clone().acquire_owned(),
    )
    .await
    .expect("orphaned stalled index read must time out and release its semaphore permit")
    .unwrap();
    drop(freed);
    meta.wait_for_reads_settled().await;

    let short_dl = std::time::Instant::now() + std::time::Duration::from_millis(50);
    let dl_err = crate::resilience::with_rpc_deadline(
        Some(short_dl),
        timeout_idx.commit_nodes_batch_chunked(std::slice::from_ref(c1)),
    )
    .await
    .unwrap_err();
    match dl_err {
        IndexError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::DeadlineExceeded(_))
                ),
                "expected StoreError::DeadlineExceeded on index RPC deadline, got {source:?}"
            );
        }
        other => panic!("expected IndexError::Other on index RPC deadline, got {other:?}"),
    }
    assert_eq!(timeout_slots.available_permits(), 1);
    meta.wait_for_reads_settled().await;
    meta.index_gate.release();

    // 6) Attached AND detached panics in index reads are caught in-task, increment `panics_total`,
    // and release the semaphore permit.
    let panic_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let panic_idx = ServerIndex::with_project_id_and_cache_capacity(
        store.clone(),
        "idx-iso-repo".to_string(),
        "idx-iso-proj".to_string(),
        0,
    )
    .with_index_read_slots(panic_slots.clone());

    *meta.panic_on_commit_id.lock().unwrap() = Some(c1.as_bytes().to_vec());
    let panic_err = crate::resilience::with_rpc_context(
        None,
        Some(metrics.clone()),
        panic_idx.try_commit_node(c1),
    )
    .await
    .unwrap_err();
    *meta.panic_on_commit_id.lock().unwrap() = None;
    match panic_err {
        IndexError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::Backend(_))
                ),
                "expected StoreError::Backend on spawned index panic, got {source:?}"
            );
        }
        other => panic!("expected IndexError::Other on spawned index panic, got {other:?}"),
    }
    assert_eq!(metrics.snapshot().panics_total, 1);
    assert_eq!(panic_slots.available_permits(), 1);

    meta.index_gate.arm();
    {
        let entered = meta.index_gate.entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let batch_ids = [c2.clone()];
        let mut fut = Box::pin(crate::resilience::with_rpc_context(
            None,
            Some(metrics.clone()),
            panic_idx.commit_nodes_batch_chunked(&batch_ids),
        ));
        tokio::select! {
            biased;
            () = &mut entered => {}
            res = &mut fut => panic!("expected index batch read to pause at index_gate, got {res:?}"),
        }
        assert_eq!(panic_slots.available_permits(), 0);
    }
    *meta.panic_on_commit_id.lock().unwrap() = Some(c2.as_bytes().to_vec());
    meta.index_gate.release();
    let permit = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        panic_slots.clone().acquire_owned(),
    )
    .await
    .expect("detached panicking index read must release its semaphore permit")
    .unwrap();
    drop(permit);
    *meta.panic_on_commit_id.lock().unwrap() = None;
    meta.wait_for_reads_settled().await;
    assert_eq!(metrics.snapshot().panics_total, 2);

    // 7) Non-Tokio fallback executes `try_commit_node` and `commit_nodes_batch_chunked` inline.
    let sync_idx = ServerIndex::with_project_id_and_cache_capacity(
        store,
        "idx-iso-repo".to_string(),
        "idx-iso-proj".to_string(),
        0,
    );
    let sync_c1 = c1.clone();
    let sync_c2 = c2.clone();
    let (single_gen, batch_gen) = std::thread::spawn(move || {
        let single = futures::executor::block_on(sync_idx.try_commit_node(&sync_c1))
            .unwrap()
            .unwrap()
            .generation;
        let batch = futures::executor::block_on(
            sync_idx.commit_nodes_batch_chunked(std::slice::from_ref(&sync_c2)),
        )
        .unwrap()[&sync_c2]
            .generation;
        (single, batch)
    })
    .join()
    .unwrap();
    assert_eq!(single_gen, 1);
    assert_eq!(batch_gen, 2);
}

/// Regression test verifying that revset `empty()`, `files(...)`, and `diff_lines(...)` on merge
/// commits whose parent trees have a trivially-resolvable file conflict perform ZERO `write_file`
/// calls on a read-only backend and match `DefaultIndexStore` identically.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_revset_diff_merge_conflict_resolution_is_strictly_read_only_and_matches_default() {
    let meta = Arc::new(MemoryMetadataStore::new());
    let blobs = Arc::new(MemoryBlobStore::new());
    let composite = Arc::new(CompositeStore::new(meta, blobs));
    composite
        .register_repo_in_project("ro-diff-repo", Some("ro-diff-proj"), None)
        .await
        .unwrap();

    let tmp = tempfile::tempdir().unwrap();
    let settings = test_user_settings();
    let index_path = tmp.path().join("default-index");
    std::fs::create_dir_all(&index_path).unwrap();

    let default_backend = GuardedTestBackend::new(ServerBackend::with_project(
        Arc::clone(&composite),
        "ro-diff-repo".to_string(),
        "ro-diff-proj".to_string(),
    ));
    let default_write_calls = Arc::clone(&default_backend.write_file_calls);
    let default_store = JjStore::new(
        Box::new(default_backend),
        signer_from_settings(&settings).unwrap(),
        settings.merge_options().unwrap(),
    );

    let default_loader = RepoLoader::new(
        settings.clone(),
        default_store,
        Arc::new(ServerWorkspaceStore),
        Arc::new(ServerOpStore::with_project_id(
            composite.clone(),
            "ro-diff-repo".to_string(),
            "ro-diff-proj".to_string(),
        )),
        Arc::new(ServerOpHeadsStore::new(
            composite.clone(),
            "ro-diff-repo".to_string(),
        )),
        Arc::new(DefaultIndexStore::init(&index_path).unwrap()),
        Arc::new(ServerSubmoduleStore),
    );
    let default_repo = default_loader.load_at_head(None).await.unwrap();
    let mut tx = default_repo.start_transaction();
    let store = tx.repo().store().clone();
    let root_id = store.root_commit_id().clone();

    // Base A, branch B (edits top), branch C (edits bottom), branch D (conflicts with B on top).
    let tree_a = write_tree(
        &store,
        &[("shared.txt", "line1\nline2\nline3\nline4\nline5\n")],
    )
    .await;
    let c_a = tx
        .repo_mut()
        .new_commit(vec![root_id], MergedTree::resolved(store.clone(), tree_a))
        .set_description("base")
        .write()
        .await
        .unwrap();

    let tree_b = write_tree(
        &store,
        &[("shared.txt", "line1-from-B\nline2\nline3\nline4\nline5\n")],
    )
    .await;
    let c_b = tx
        .repo_mut()
        .new_commit(
            vec![c_a.id().clone()],
            MergedTree::resolved(store.clone(), tree_b),
        )
        .set_description("branch B")
        .write()
        .await
        .unwrap();

    let tree_c = write_tree(
        &store,
        &[("shared.txt", "line1\nline2\nline3\nline4\nline5-from-C\n")],
    )
    .await;
    let c_c = tx
        .repo_mut()
        .new_commit(
            vec![c_a.id().clone()],
            MergedTree::resolved(store.clone(), tree_c),
        )
        .set_description("branch C")
        .write()
        .await
        .unwrap();

    let tree_d = write_tree(
        &store,
        &[("shared.txt", "line1-from-D\nline2\nline3\nline4\nline5\n")],
    )
    .await;
    let c_d = tx
        .repo_mut()
        .new_commit(
            vec![c_a.id().clone()],
            MergedTree::resolved(store.clone(), tree_d),
        )
        .set_description("branch D")
        .write()
        .await
        .unwrap();

    // M_empty: clean auto-merge of B + C with no extra edits.
    let tree_m_empty = write_tree(
        &store,
        &[(
            "shared.txt",
            "line1-from-B\nline2\nline3\nline4\nline5-from-C\n",
        )],
    )
    .await;
    let c_m_empty = tx
        .repo_mut()
        .new_commit(
            vec![c_b.id().clone(), c_c.id().clone()],
            MergedTree::resolved(store.clone(), tree_m_empty),
        )
        .set_description("clean empty merge")
        .write()
        .await
        .unwrap();

    // M_edit: clean auto-merge of B + C plus an extra edit on line3.
    let tree_m_edit = write_tree(
        &store,
        &[(
            "shared.txt",
            "line1-from-B\nline2\nline3-merge-edit\nline4\nline5-from-C\n",
        )],
    )
    .await;
    let c_m_edit = tx
        .repo_mut()
        .new_commit(
            vec![c_b.id().clone(), c_c.id().clone()],
            MergedTree::resolved(store.clone(), tree_m_edit),
        )
        .set_description("merge with extra edit")
        .write()
        .await
        .unwrap();

    // M_unresolved: conflicting parents B + D manually resolved to `line1-resolved`.
    let tree_m_resolved = write_tree(
        &store,
        &[("shared.txt", "line1-resolved\nline2\nline3\nline4\nline5\n")],
    )
    .await;
    let c_m_resolved = tx
        .repo_mut()
        .new_commit(
            vec![c_b.id().clone(), c_d.id().clone()],
            MergedTree::resolved(store.clone(), tree_m_resolved),
        )
        .set_description("manual conflict resolution")
        .write()
        .await
        .unwrap();

    let default_repo = tx.commit("setup merge conflicts").await.unwrap();

    // Build ServerIndex repo backed by a STRICTLY READ-ONLY backend that fails on any write_file.
    let ro_backend = GuardedTestBackend::new(ServerBackend::with_project(
        Arc::clone(&composite),
        "ro-diff-repo".to_string(),
        "ro-diff-proj".to_string(),
    ));
    ro_backend.forbid_writes.store(true, Ordering::SeqCst);
    let ro_write_calls = Arc::clone(&ro_backend.write_file_calls);
    let ro_store = JjStore::new(
        Box::new(ro_backend),
        signer_from_settings(&settings).unwrap(),
        settings.merge_options().unwrap(),
    );
    let server_loader = RepoLoader::new(
        settings,
        ro_store,
        Arc::new(ServerWorkspaceStore),
        Arc::new(ServerOpStore::with_project_id(
            composite.clone(),
            "ro-diff-repo".to_string(),
            "ro-diff-proj".to_string(),
        )),
        Arc::new(ServerOpHeadsStore::new(
            composite.clone(),
            "ro-diff-repo".to_string(),
        )),
        Arc::new(ServerIndexStore::with_project_id(
            composite,
            "ro-diff-repo".to_string(),
            "ro-diff-proj".to_string(),
        )),
        Arc::new(ServerSubmoduleStore),
    );
    let server_repo = server_loader
        .load_at(default_repo.operation())
        .await
        .unwrap();

    default_write_calls.store(0, Ordering::SeqCst);
    ro_write_calls.store(0, Ordering::SeqCst);

    let queries = [
        "empty()",
        "files(\"shared.txt\")",
        "diff_lines(\"line3-merge-edit\", \"shared.txt\")",
        "diff_lines(\"line1-from-B\", \"shared.txt\")",
        "diff_lines(\"line5-from-C\", \"shared.txt\")",
        "diff_lines(\"line1-resolved\", \"shared.txt\")",
    ];

    for q in queries {
        let def_ids =
            collect_default_revset_ids(eval_revset_str(&default_repo, q).await.unwrap().as_ref())
                .await
                .unwrap();
        let srv_ids = collect_revset_ids(eval_revset_str(&server_repo, q).await.unwrap().as_ref())
            .await
            .unwrap();
        assert_eq!(
            srv_ids.len(),
            def_ids.len(),
            "ServerIndex length must match DefaultIndexStore for query {q:?}"
        );
        assert_eq!(
            srv_ids.iter().cloned().collect::<HashSet<_>>(),
            def_ids.iter().cloned().collect::<HashSet<_>>(),
            "ServerIndex commit set must match DefaultIndexStore for query {q:?}"
        );
        assert_valid_reverse_topo(server_repo.index(), &srv_ids, q).await;
    }

    // Spot-check key semantic assertions.
    let empty_ids = collect_revset_ids(
        eval_revset_str(&server_repo, "empty()")
            .await
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap();
    assert!(empty_ids.contains(c_m_empty.id()));
    assert!(!empty_ids.contains(c_m_edit.id()));
    assert!(!empty_ids.contains(c_m_resolved.id()));

    let merge_edit_ids = collect_revset_ids(
        eval_revset_str(
            &server_repo,
            "diff_lines(\"line3-merge-edit\", \"shared.txt\")",
        )
        .await
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(merge_edit_ids, vec![c_m_edit.id().clone()]);

    assert_eq!(
        ro_write_calls.load(Ordering::SeqCst),
        0,
        "ServerIndex revset evaluation must perform ZERO store.write_file calls"
    );
    assert!(
        default_write_calls.load(Ordering::SeqCst) > 0,
        "sanity check: DefaultIndexStore's resolve_file_values exercises write_file on these merges"
    );
}

/// Regression test verifying bounded revset diff reads:
/// 1. Oversized file (`> MAX_REVSET_DIFF_SIDE_BYTES`) on `diff_lines(...)` fails closed with
///    `StoreError::ResourceExhausted` before reading the full blob.
/// 2. Cumulative total byte budget fails closed with `StoreError::ResourceExhausted`.
/// 3. High-arity conflict exceeding `max_conflict_terms` fails closed with zero blob reads.
#[tokio::test]
async fn test_revset_diff_bounds_enforce_side_total_and_conflict_term_caps() {
    let meta = Arc::new(MemoryMetadataStore::new());
    let blobs = Arc::new(MemoryBlobStore::new());
    let composite = Arc::new(CompositeStore::with_config(
        meta,
        blobs,
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            ..Default::default()
        },
    ));
    composite
        .register_repo_in_project("bounds-repo", Some("bounds-proj"), None)
        .await
        .unwrap();

    let settings = test_user_settings();
    let backend = GuardedTestBackend::new(ServerBackend::with_project(
        Arc::clone(&composite),
        "bounds-repo".to_string(),
        "bounds-proj".to_string(),
    ));
    let file_read_calls = Arc::clone(&backend.file_read_calls);
    let file_bytes_read = Arc::clone(&backend.file_bytes_read);
    let jj_store = JjStore::new(
        Box::new(backend),
        signer_from_settings(&settings).unwrap(),
        settings.merge_options().unwrap(),
    );

    let loader = RepoLoader::new(
        settings,
        jj_store.clone(),
        Arc::new(ServerWorkspaceStore),
        Arc::new(ServerOpStore::with_project_id(
            composite.clone(),
            "bounds-repo".to_string(),
            "bounds-proj".to_string(),
        )),
        Arc::new(ServerOpHeadsStore::new(
            composite.clone(),
            "bounds-repo".to_string(),
        )),
        Arc::new(ServerIndexStore::with_project_id(
            composite.clone(),
            "bounds-repo".to_string(),
            "bounds-proj".to_string(),
        )),
        Arc::new(ServerSubmoduleStore),
    );
    let repo = loader.load_at_head(None).await.unwrap();
    let mut tx = repo.start_transaction();
    let root_id = jj_store.root_commit_id().clone();

    // 1. Oversized blob: MAX_REVSET_DIFF_SIDE_BYTES + 256 KiB.
    let big_size = revset::MAX_REVSET_DIFF_SIDE_BYTES + 256 * 1024;
    let big_payload = "a".repeat(big_size);
    let big_tree = write_tree(&jj_store, &[("big.txt", &big_payload)]).await;
    let c_big = tx
        .repo_mut()
        .new_commit(
            vec![root_id.clone()],
            MergedTree::resolved(jj_store.clone(), big_tree),
        )
        .set_description("oversized blob")
        .write()
        .await
        .unwrap();

    // 2. Two small commits (900 bytes each) for cumulative total-budget exhaustion.
    let small_payload_1 = "x".repeat(900);
    let small_payload_2 = "y".repeat(900);
    let t_s1 = write_tree(&jj_store, &[("s1.txt", &small_payload_1)]).await;
    let c_s1 = tx
        .repo_mut()
        .new_commit(
            vec![root_id.clone()],
            MergedTree::resolved(jj_store.clone(), t_s1),
        )
        .set_description("small 1")
        .write()
        .await
        .unwrap();
    let t_s2 = write_tree(&jj_store, &[("s2.txt", &small_payload_2)]).await;
    let c_s2 = tx
        .repo_mut()
        .new_commit(
            vec![root_id.clone()],
            MergedTree::resolved(jj_store.clone(), t_s2),
        )
        .set_description("small 2")
        .write()
        .await
        .unwrap();

    // 3. Merge commit with a 3-term file conflict for conflict-term-limit testing.
    let t_base = write_tree(&jj_store, &[("c.txt", "base\n")]).await;
    let c_base = tx
        .repo_mut()
        .new_commit(
            vec![root_id],
            MergedTree::resolved(jj_store.clone(), t_base),
        )
        .set_description("conflict base")
        .write()
        .await
        .unwrap();
    let t_l = write_tree(&jj_store, &[("c.txt", "left\n")]).await;
    let c_l = tx
        .repo_mut()
        .new_commit(
            vec![c_base.id().clone()],
            MergedTree::resolved(jj_store.clone(), t_l),
        )
        .set_description("conflict left")
        .write()
        .await
        .unwrap();
    let t_r = write_tree(&jj_store, &[("c.txt", "right\n")]).await;
    let c_r = tx
        .repo_mut()
        .new_commit(
            vec![c_base.id().clone()],
            MergedTree::resolved(jj_store.clone(), t_r),
        )
        .set_description("conflict right")
        .write()
        .await
        .unwrap();
    let t_m = write_tree(&jj_store, &[("c.txt", "merged\n")]).await;
    let c_merge = tx
        .repo_mut()
        .new_commit(
            vec![c_l.id().clone(), c_r.id().clone()],
            MergedTree::resolved(jj_store.clone(), t_m),
        )
        .set_description("conflict merge")
        .write()
        .await
        .unwrap();

    let _repo = tx.commit("setup bounded diff tests").await.unwrap();
    let idx = ServerIndex::with_project_id(
        composite,
        "bounds-repo".to_string(),
        "bounds-proj".to_string(),
    );

    let assert_resource_exhausted =
        |err: RevsetEvaluationError, label: &str, expected_substr: &str| match err {
            RevsetEvaluationError::Other(source) => {
                let Some(StoreError::ResourceExhausted(msg)) = source.downcast_ref::<StoreError>()
                else {
                    panic!("{label}: expected StoreError::ResourceExhausted, got {source:?}");
                };
                assert!(
                    msg.contains(expected_substr),
                    "{label}: expected message containing {expected_substr:?}, got {msg:?}"
                );
            }
            other => panic!("{label}: expected RevsetEvaluationError::Other, got {other:?}"),
        };

    // Case 1: Oversized file fails closed with ResourceExhausted before reading the full blob.
    file_bytes_read.store(0, Ordering::SeqCst);
    let oversized_expr = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Commits(vec![c_big.id().clone()])),
        predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::DiffLines {
            text: StringExpression::pattern(StringPattern::substring("needle")),
            files: FilesetExpression::all(),
            side: DiffMatchSide::Either,
        }),
    };
    let err = collect_revset_ids(
        idx.evaluate_revset(&oversized_expr, &jj_store)
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap_err();
    assert_resource_exhausted(err, "oversized diff_lines blob", "per-side limit");
    let streamed = file_bytes_read.load(Ordering::SeqCst);
    assert!(
        streamed > 0,
        "oversized blob check must have actually streamed bytes"
    );
    assert!(
        streamed <= revset::MAX_REVSET_DIFF_SIDE_BYTES + 1,
        "bounded read must stop at side_cap + 1 ({}), read {streamed} of {big_size} bytes",
        revset::MAX_REVSET_DIFF_SIDE_BYTES + 1
    );

    // Case 2: Cumulative total budget across two 900-byte commits exceeds total_cap = 1500.
    let total_expr = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Commits(vec![
            c_s1.id().clone(),
            c_s2.id().clone(),
        ])),
        predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::DiffLines {
            text: StringExpression::pattern(StringPattern::substring("never-matches")),
            files: FilesetExpression::all(),
            side: DiffMatchSide::Either,
        }),
    };
    let total_rs = revset::evaluate_with_diff_limits(
        idx.clone(),
        jj_store.clone(),
        total_expr,
        revset::RevsetDiffLimits {
            side_cap: 1024,
            total_cap: 1500,
            max_file_reads: revset::MAX_REVSET_DIFF_FILE_READS,
            max_conflict_terms: revset::MAX_REVSET_CONFLICT_TERMS,
            ..Default::default()
        },
    )
    .unwrap();
    let total_err = collect_revset_ids(total_rs.as_ref()).await.unwrap_err();
    assert_resource_exhausted(
        total_err,
        "cumulative revset diff total budget",
        "total input budget",
    );

    // Case 3: Conflict with 3 simplified terms exceeds max_conflict_terms = 1 with 0 blob reads.
    file_read_calls.store(0, Ordering::SeqCst);
    let conflict_files_expr = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Commits(vec![c_merge.id().clone()])),
        predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::File(
            FilesetExpression::all(),
        )),
    };
    let conflict_rs = revset::evaluate_with_diff_limits(
        idx,
        jj_store,
        conflict_files_expr,
        revset::RevsetDiffLimits {
            side_cap: revset::MAX_REVSET_DIFF_SIDE_BYTES,
            total_cap: revset::MAX_REVSET_DIFF_TOTAL_BYTES,
            max_file_reads: revset::MAX_REVSET_DIFF_FILE_READS,
            max_conflict_terms: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let conflict_err = collect_revset_ids(conflict_rs.as_ref()).await.unwrap_err();
    assert_resource_exhausted(conflict_err, "conflict term limit", "simplified terms");
    assert_eq!(
        file_read_calls.load(Ordering::SeqCst),
        0,
        "conflict exceeding max_conflict_terms must fail closed before reading any blobs"
    );
}

/// Regression test verifying `RevsetDiffLimits::max_file_reads` caps store blob/symlink reads
/// before issuing them so commits with many 0-byte files or symlinks fail closed without doing
/// unbounded reads, and succeed once the cap covers the file count.
#[tokio::test]
async fn test_revset_diff_max_file_reads_bounds_empty_files_and_symlinks() {
    let meta = Arc::new(MemoryMetadataStore::new());
    let blobs = Arc::new(MemoryBlobStore::new());
    let composite = Arc::new(CompositeStore::with_config(
        meta,
        blobs,
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            ..Default::default()
        },
    ));
    composite
        .register_repo_in_project("reads-cap-repo", Some("reads-cap-proj"), None)
        .await
        .unwrap();

    let settings = test_user_settings();
    let backend = GuardedTestBackend::new(ServerBackend::with_project(
        Arc::clone(&composite),
        "reads-cap-repo".to_string(),
        "reads-cap-proj".to_string(),
    ));
    let file_read_calls = Arc::clone(&backend.file_read_calls);
    let symlink_read_calls = Arc::clone(&backend.symlink_read_calls);
    let jj_store = JjStore::new(
        Box::new(backend),
        signer_from_settings(&settings).unwrap(),
        settings.merge_options().unwrap(),
    );

    let loader = RepoLoader::new(
        settings,
        jj_store.clone(),
        Arc::new(ServerWorkspaceStore),
        Arc::new(ServerOpStore::with_project_id(
            composite.clone(),
            "reads-cap-repo".to_string(),
            "reads-cap-proj".to_string(),
        )),
        Arc::new(ServerOpHeadsStore::new(
            composite.clone(),
            "reads-cap-repo".to_string(),
        )),
        Arc::new(ServerIndexStore::with_project_id(
            composite.clone(),
            "reads-cap-repo".to_string(),
            "reads-cap-proj".to_string(),
        )),
        Arc::new(ServerSubmoduleStore),
    );
    let repo = loader.load_at_head(None).await.unwrap();
    let mut tx = repo.start_transaction();
    let root_id = jj_store.root_commit_id().clone();

    // Commit adding 12 empty (0-byte) files.
    const NUM_EMPTY_FILES: usize = 12;
    let empty_paths: Vec<String> = (0..NUM_EMPTY_FILES)
        .map(|i| format!("empty_{i:02}.txt"))
        .collect();
    let empty_entries: Vec<(&str, &str)> = empty_paths.iter().map(|p| (p.as_str(), "")).collect();
    let empty_tree = write_tree(&jj_store, &empty_entries).await;
    let c_empty_files = tx
        .repo_mut()
        .new_commit(
            vec![root_id.clone()],
            MergedTree::resolved(jj_store.clone(), empty_tree),
        )
        .set_description("many empty files")
        .write()
        .await
        .unwrap();

    // Commit adding 6 symlinks.
    const NUM_SYMLINKS: usize = 6;
    let mut sym_builder = MergedTreeBuilder::new(jj_store.empty_merged_tree());
    for i in 0..NUM_SYMLINKS {
        let path =
            jj_lib::repo_path::RepoPathBuf::from_internal_string(format!("link_{i:02}")).unwrap();
        let sym_id = jj_store
            .write_symlink(&path, &format!("target_{i}"))
            .await
            .unwrap();
        sym_builder.set_or_remove(path, Some(TreeValue::Symlink(sym_id)));
    }
    let sym_tree = sym_builder.write_tree().await.unwrap();
    let c_symlinks = tx
        .repo_mut()
        .new_commit(vec![root_id], sym_tree)
        .set_description("many symlinks")
        .write()
        .await
        .unwrap();

    let _repo = tx.commit("setup file read cap tests").await.unwrap();
    let idx = ServerIndex::with_project_id(
        composite,
        "reads-cap-repo".to_string(),
        "reads-cap-proj".to_string(),
    );

    let empty_files_expr = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Commits(vec![
            c_empty_files.id().clone(),
        ])),
        predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::DiffLines {
            text: StringExpression::pattern(StringPattern::substring("needle")),
            files: FilesetExpression::all(),
            side: DiffMatchSide::Either,
        }),
    };

    // Tight cap K = 4 < 12: fails closed before the 5th read with ResourceExhausted.
    file_read_calls.store(0, Ordering::SeqCst);
    let tight_rs = revset::evaluate_with_diff_limits(
        idx.clone(),
        jj_store.clone(),
        empty_files_expr.clone(),
        revset::RevsetDiffLimits {
            max_file_reads: 4,
            ..Default::default()
        },
    )
    .unwrap();
    let tight_err = collect_revset_ids(tight_rs.as_ref()).await.unwrap_err();
    match tight_err {
        RevsetEvaluationError::Other(source) => {
            let Some(StoreError::ResourceExhausted(msg)) = source.downcast_ref::<StoreError>()
            else {
                panic!("expected StoreError::ResourceExhausted, got {source:?}");
            };
            assert!(
                msg.contains("file read budget of 4"),
                "expected file read budget message, got: {msg}"
            );
        }
        other => panic!("expected RevsetEvaluationError::Other, got {other:?}"),
    }
    assert_eq!(
        file_read_calls.load(Ordering::SeqCst),
        4,
        "must fail closed before issuing the (K+1)th store.read_file call"
    );

    // Zero cap K = 0: fails closed with zero store.read_file calls.
    file_read_calls.store(0, Ordering::SeqCst);
    let zero_rs = revset::evaluate_with_diff_limits(
        idx.clone(),
        jj_store.clone(),
        empty_files_expr.clone(),
        revset::RevsetDiffLimits {
            max_file_reads: 0,
            ..Default::default()
        },
    )
    .unwrap();
    let zero_err = collect_revset_ids(zero_rs.as_ref()).await.unwrap_err();
    assert!(
        matches!(
            zero_err,
            RevsetEvaluationError::Other(ref s)
                if matches!(s.downcast_ref::<StoreError>(), Some(StoreError::ResourceExhausted(_)))
        ),
        "expected ResourceExhausted for max_file_reads=0, got {zero_err:?}"
    );
    assert_eq!(
        file_read_calls.load(Ordering::SeqCst),
        0,
        "max_file_reads=0 must issue zero store.read_file calls"
    );

    // Sufficient cap K = 12 == N: succeeds cleanly after reading all 12 empty files.
    file_read_calls.store(0, Ordering::SeqCst);
    let ok_rs = revset::evaluate_with_diff_limits(
        idx.clone(),
        jj_store.clone(),
        empty_files_expr,
        revset::RevsetDiffLimits {
            max_file_reads: NUM_EMPTY_FILES,
            ..Default::default()
        },
    )
    .unwrap();
    let ok_ids = collect_revset_ids(ok_rs.as_ref()).await.unwrap();
    assert!(ok_ids.is_empty());
    assert_eq!(file_read_calls.load(Ordering::SeqCst), NUM_EMPTY_FILES);

    // Symlink reads are also bounded by max_file_reads before hitting store.read_symlink.
    let symlinks_expr = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Commits(vec![c_symlinks.id().clone()])),
        predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::DiffLines {
            text: StringExpression::pattern(StringPattern::substring("never-matches")),
            files: FilesetExpression::all(),
            side: DiffMatchSide::Either,
        }),
    };
    symlink_read_calls.store(0, Ordering::SeqCst);
    let sym_tight_rs = revset::evaluate_with_diff_limits(
        idx.clone(),
        jj_store.clone(),
        symlinks_expr.clone(),
        revset::RevsetDiffLimits {
            max_file_reads: 2,
            ..Default::default()
        },
    )
    .unwrap();
    let sym_err = collect_revset_ids(sym_tight_rs.as_ref()).await.unwrap_err();
    assert!(
        matches!(
            sym_err,
            RevsetEvaluationError::Other(ref s)
                if matches!(s.downcast_ref::<StoreError>(), Some(StoreError::ResourceExhausted(_)))
        ),
        "expected ResourceExhausted for symlink max_file_reads=2, got {sym_err:?}"
    );
    assert_eq!(
        symlink_read_calls.load(Ordering::SeqCst),
        2,
        "must fail closed before issuing the 3rd store.read_symlink call"
    );

    symlink_read_calls.store(0, Ordering::SeqCst);
    let sym_ok_rs = revset::evaluate_with_diff_limits(
        idx,
        jj_store,
        symlinks_expr,
        revset::RevsetDiffLimits {
            max_file_reads: NUM_SYMLINKS,
            ..Default::default()
        },
    )
    .unwrap();
    let sym_ok_ids = collect_revset_ids(sym_ok_rs.as_ref()).await.unwrap();
    assert!(sym_ok_ids.is_empty());
    assert_eq!(symlink_read_calls.load(Ordering::SeqCst), NUM_SYMLINKS);
}

/// Verifies `FilterWithin` and filtered `HeadsRange` preserve `StreamEvent::Ordered` on monotonic
/// DAGs, propagate `StreamEvent::Unordered` on non-monotonic DAGs, and propagate fail-closed
/// `StoreError::Corruption` through `FilterWithin` on mid-walk post-yield inversions.
#[tokio::test]
async fn test_filter_within_and_heads_range_preserve_ordered_and_unordered_events() {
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
        .register_repo_in_project("flt-ord-repo", Some("flt-ord-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    // Monotonic chain: root(0) <- M1(1) <- M2(2) <- M3(3)
    let m1_b = make_commit_id_u32(1);
    let m2_b = make_commit_id_u32(2);
    let m3_b = make_commit_id_u32(3);
    // First-hop inverted chain (pre-yield Unordered fallback): root(0) <- U1(1) <- U2(10) <- U3(5)
    let u1_b = make_commit_id_u32(11);
    let u2_b = make_commit_id_u32(12);
    let u3_b = make_commit_id_u32(13);
    // Mid-walk inverted chain (valid 1-hop, inverted 2nd hop): root(0) <- I1(10) <- I2(5) <- I3(12)
    let i1_b = make_commit_id_u32(21);
    let i2_b = make_commit_id_u32(22);
    let i3_b = make_commit_id_u32(23);
    for (cid, ch_n, parents, g) in [
        (&m1_b, 1u32, vec![root_b.clone()], 1u64),
        (&m2_b, 2, vec![m1_b.clone()], 2),
        (&m3_b, 3, vec![m2_b.clone()], 3),
        (&u1_b, 11, vec![root_b.clone()], 1),
        (&u2_b, 12, vec![u1_b.clone()], 10),
        (&u3_b, 13, vec![u2_b.clone()], 5),
        (&i1_b, 21, vec![root_b.clone()], 10),
        (&i2_b, 22, vec![i1_b.clone()], 5),
        (&i3_b, 23, vec![i2_b.clone()], 12),
    ] {
        meta.put_commit(
            "flt-ord-proj",
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            g,
        )
        .await
        .unwrap();
    }

    let m1 = CommitId::from_bytes(&m1_b);
    let m2 = CommitId::from_bytes(&m2_b);
    let m3 = CommitId::from_bytes(&m3_b);
    let u1 = CommitId::from_bytes(&u1_b);
    let u2 = CommitId::from_bytes(&u2_b);
    let u3 = CommitId::from_bytes(&u3_b);
    let i1 = CommitId::from_bytes(&i1_b);
    let i2 = CommitId::from_bytes(&i2_b);
    let i3 = CommitId::from_bytes(&i3_b);

    let jj_store = make_jj_store(&store, "flt-ord-repo", "flt-ord-proj");
    let idx = ServerIndex::with_project_id(
        store,
        "flt-ord-repo".to_string(),
        "flt-ord-proj".to_string(),
    );

    // Monotonic FilterWithin preserves Ordered(true).
    let mono_filter = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Range {
            roots: Box::new(ResolvedExpression::Commits(vec![m1.clone()])),
            heads: Box::new(ResolvedExpression::Commits(vec![m3.clone()])),
            generation: GENERATION_RANGE_FULL,
            parents_range: PARENTS_RANGE_FULL,
        }),
        predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::ParentCount(1..2)),
    };
    let mono_filter_events =
        revset::collect_stream_events_for_test(idx.clone(), jj_store.clone(), mono_filter)
            .await
            .unwrap();
    assert_eq!(
        mono_filter_events,
        vec![(m3.clone(), true), (m2.clone(), true)]
    );

    // Monotonic filtered HeadsRange preserves Ordered(true).
    let mono_hr = ResolvedExpression::HeadsRange {
        roots: Box::new(ResolvedExpression::Commits(vec![m1])),
        heads: Box::new(ResolvedExpression::Commits(vec![m3])),
        parents_range: PARENTS_RANGE_FULL,
        filter: Some(ResolvedPredicateExpression::Set(Box::new(
            ResolvedExpression::Commits(vec![m2.clone()]),
        ))),
    };
    let mono_hr_events =
        revset::collect_stream_events_for_test(idx.clone(), jj_store.clone(), mono_hr)
            .await
            .unwrap();
    assert_eq!(mono_hr_events, vec![(m2, true)]);

    // Pre-yield non-monotonic FilterWithin propagates Unordered(false).
    let unord_filter = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Range {
            roots: Box::new(ResolvedExpression::Commits(vec![u1])),
            heads: Box::new(ResolvedExpression::Commits(vec![u3.clone()])),
            generation: GENERATION_RANGE_FULL,
            parents_range: PARENTS_RANGE_FULL,
        }),
        predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::ParentCount(1..2)),
    };
    let unord_filter_events =
        revset::collect_stream_events_for_test(idx.clone(), jj_store.clone(), unord_filter)
            .await
            .unwrap();
    assert_eq!(unord_filter_events, vec![(u3, false), (u2, false)]);

    // Mid-walk inverted FilterWithin over lazy Range fails closed with StoreError::Corruption.
    let mid_inv_filter = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Range {
            roots: Box::new(ResolvedExpression::Commits(vec![i1.clone()])),
            heads: Box::new(ResolvedExpression::Commits(vec![i3.clone()])),
            generation: GENERATION_RANGE_FULL,
            parents_range: PARENTS_RANGE_FULL,
        }),
        predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::ParentCount(1..2)),
    };
    let mid_inv_err =
        revset::collect_stream_events_for_test(idx.clone(), jj_store.clone(), mid_inv_filter)
            .await
            .unwrap_err();
    assert!(
        matches!(
            mid_inv_err,
            RevsetEvaluationError::Other(ref s)
                if matches!(s.downcast_ref::<StoreError>(), Some(StoreError::Corruption(_)))
        ),
        "expected fail-closed StoreError::Corruption through FilterWithin, got {mid_inv_err:?}"
    );

    // Mid-walk inverted filtered HeadsRange falls back cleanly and emits Unordered(false).
    let inv_hr = ResolvedExpression::HeadsRange {
        roots: Box::new(ResolvedExpression::Commits(vec![i1])),
        heads: Box::new(ResolvedExpression::Commits(vec![i3])),
        parents_range: PARENTS_RANGE_FULL,
        filter: Some(ResolvedPredicateExpression::Set(Box::new(
            ResolvedExpression::Commits(vec![i2.clone()]),
        ))),
    };
    let inv_hr_events = revset::collect_stream_events_for_test(idx, jj_store, inv_hr)
        .await
        .unwrap();
    assert_eq!(inv_hr_events, vec![(i2, false)]);
}

/// Regression test verifying:
/// 1. `max_tree_reads` bounds `store.get_tree` calls on deep/wide subtrees with a non-matching
///    glob matcher for both `files(...)` and `diff_lines(...)`, and an expired RPC deadline
///    aborts even when `ServerBackend::with_detached_cached_read_deadline(true)` is enabled.
/// 2. `max_diff_entries` bounds non-blob entries (`GitSubmodule`) with zero blob reads.
/// 3. File-vs-directory replacements and conflicts match `DefaultIndexStore` identically.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_revset_diff_tree_reads_diff_entries_deadline_and_file_dir_parity() {
    let meta = Arc::new(MemoryMetadataStore::new());
    let blobs = Arc::new(MemoryBlobStore::new());
    let composite = Arc::new(CompositeStore::with_config(
        meta,
        blobs,
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            ..Default::default()
        },
    ));
    composite
        .register_repo_in_project("td-repo", Some("td-proj"), None)
        .await
        .unwrap();

    let tmp = tempfile::tempdir().unwrap();
    let settings = test_user_settings();
    let index_path = tmp.path().join("default-index");
    std::fs::create_dir_all(&index_path).unwrap();

    let write_store = make_jj_store(&composite, "td-repo", "td-proj");
    let default_loader = RepoLoader::new(
        settings.clone(),
        write_store.clone(),
        Arc::new(ServerWorkspaceStore),
        Arc::new(ServerOpStore::with_project_id(
            composite.clone(),
            "td-repo".to_string(),
            "td-proj".to_string(),
        )),
        Arc::new(ServerOpHeadsStore::new(
            composite.clone(),
            "td-repo".to_string(),
        )),
        Arc::new(DefaultIndexStore::init(&index_path).unwrap()),
        Arc::new(ServerSubmoduleStore),
    );
    let default_repo = default_loader.load_at_head(None).await.unwrap();
    let mut tx = default_repo.start_transaction();
    let root_id = write_store.root_commit_id().clone();

    // 1. Wide/deep subtree commit: root + 4 outer dirs + 8 inner dirs = 13 unique non-empty trees.
    let mut wide_files: Vec<(String, String)> = Vec::new();
    for d in 0..4 {
        for s in 0..2 {
            wide_files.push((format!("dir_{d}/sub_{s}/leaf.txt"), format!("v-{d}-{s}\n")));
        }
    }
    let wide_refs: Vec<(&str, &str)> = wide_files
        .iter()
        .map(|(p, c)| (p.as_str(), c.as_str()))
        .collect();
    let wide_tree = write_tree(&write_store, &wide_refs).await;
    let c_wide = tx
        .repo_mut()
        .new_commit(
            vec![root_id.clone()],
            MergedTree::resolved(write_store.clone(), wide_tree),
        )
        .set_description("wide subtrees")
        .write()
        .await
        .unwrap();

    // 2. Non-blob commit: 10 GitSubmodule entries (0 blob reads).
    const NUM_SUBMODULES: usize = 10;
    let mut sub_builder = MergedTreeBuilder::new(write_store.empty_merged_tree());
    for i in 0..NUM_SUBMODULES {
        let path = RepoPathBuf::from_internal_string(format!("submod_{i:02}")).unwrap();
        let sub_id = CommitId::from_bytes(&make_commit_id_u32(100 + i as u32));
        sub_builder.set_or_remove(path, Some(TreeValue::GitSubmodule(sub_id)));
    }
    let sub_tree = sub_builder.write_tree().await.unwrap();
    let c_submods = tx
        .repo_mut()
        .new_commit(vec![root_id.clone()], sub_tree)
        .set_description("submodules")
        .write()
        .await
        .unwrap();

    // 3. File-vs-directory replacement and conflict commits for DefaultIndexStore parity.
    let t_fd_base = write_tree(
        &write_store,
        &[("item", "file-body\n"), ("swap/inner.txt", "dir-body\n")],
    )
    .await;
    let c_fd_base = tx
        .repo_mut()
        .new_commit(
            vec![root_id],
            MergedTree::resolved(write_store.clone(), t_fd_base),
        )
        .set_description("file-dir base")
        .write()
        .await
        .unwrap();

    let t_fd_replace = write_tree(
        &write_store,
        &[("item/child.txt", "new-child\n"), ("swap", "now-file\n")],
    )
    .await;
    let _c_fd_replace = tx
        .repo_mut()
        .new_commit(
            vec![c_fd_base.id().clone()],
            MergedTree::resolved(write_store.clone(), t_fd_replace),
        )
        .set_description("file-dir replace")
        .write()
        .await
        .unwrap();

    let t_fd_side_a = write_tree(
        &write_store,
        &[("item", "file-body-a\n"), ("swap/inner.txt", "dir-body\n")],
    )
    .await;
    let c_fd_side_a = tx
        .repo_mut()
        .new_commit(
            vec![c_fd_base.id().clone()],
            MergedTree::resolved(write_store.clone(), t_fd_side_a),
        )
        .set_description("file-dir side a")
        .write()
        .await
        .unwrap();

    let t_fd_side_b = write_tree(
        &write_store,
        &[("item/b.txt", "from-b\n"), ("swap/inner.txt", "dir-body\n")],
    )
    .await;
    let c_fd_side_b = tx
        .repo_mut()
        .new_commit(
            vec![c_fd_base.id().clone()],
            MergedTree::resolved(write_store.clone(), t_fd_side_b),
        )
        .set_description("file-dir side b")
        .write()
        .await
        .unwrap();

    let t_fd_resolved = write_tree(
        &write_store,
        &[
            ("item", "resolved-item\n"),
            ("swap/inner.txt", "dir-body\n"),
        ],
    )
    .await;
    let _c_fd_merge = tx
        .repo_mut()
        .new_commit(
            vec![c_fd_side_a.id().clone(), c_fd_side_b.id().clone()],
            MergedTree::resolved(write_store.clone(), t_fd_resolved),
        )
        .set_description("file-dir conflict merge")
        .write()
        .await
        .unwrap();

    let default_repo = tx.commit("setup tree/entry/file-dir tests").await.unwrap();

    // Fresh cold-cache read-only backend with detached cached read deadlines.
    let make_cold_store = || {
        let backend = GuardedTestBackend::new(
            ServerBackend::with_project(
                Arc::clone(&composite),
                "td-repo".to_string(),
                "td-proj".to_string(),
            )
            .with_detached_cached_read_deadline(true),
        );
        backend.forbid_writes.store(true, Ordering::SeqCst);
        let tree_reads = Arc::clone(&backend.tree_read_calls);
        let file_reads = Arc::clone(&backend.file_read_calls);
        let store = JjStore::new(
            Box::new(backend),
            signer_from_settings(&settings).unwrap(),
            settings.merge_options().unwrap(),
        );
        (store, tree_reads, file_reads)
    };

    let idx = ServerIndex::with_project_id(
        composite.clone(),
        "td-repo".to_string(),
        "td-proj".to_string(),
    );

    let defaults = revset::RevsetDiffLimits::default();
    assert_eq!(defaults.max_tree_reads, revset::MAX_REVSET_DIFF_TREE_READS);
    assert_eq!(defaults.max_diff_entries, revset::MAX_REVSET_DIFF_ENTRIES);

    // Non-matching recursive glob forces traversal of all 13 subtrees without matching any leaf.
    let non_matching_glob = FilesetExpression::pattern(jj_lib::fileset::FilePattern::FileGlob {
        dir: RepoPathBuf::root(),
        pattern: Box::new(jj_lib::matchers::PathGlobPattern::parse("**/nonexistent.txt").unwrap()),
    });
    let wide_files_expr = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Commits(vec![c_wide.id().clone()])),
        predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::File(
            non_matching_glob.clone(),
        )),
    };
    let wide_diff_expr = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Commits(vec![c_wide.id().clone()])),
        predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::DiffLines {
            text: StringExpression::pattern(StringPattern::substring("needle")),
            files: non_matching_glob,
            side: DiffMatchSide::Either,
        }),
    };

    for (label, expr) in [
        ("files(glob)", wide_files_expr.clone()),
        ("diff_lines(glob)", wide_diff_expr),
    ] {
        let (cold_store, tree_reads, _) = make_cold_store();
        let rs = revset::evaluate_with_diff_limits(
            idx.clone(),
            cold_store,
            expr.clone(),
            revset::RevsetDiffLimits {
                max_tree_reads: 3,
                ..Default::default()
            },
        )
        .unwrap();
        let err = collect_revset_ids(rs.as_ref()).await.unwrap_err();
        match err {
            RevsetEvaluationError::Other(source) => {
                let Some(StoreError::ResourceExhausted(msg)) = source.downcast_ref::<StoreError>()
                else {
                    panic!("{label}: expected ResourceExhausted, got {source:?}");
                };
                assert!(
                    msg.contains("tree read budget of 3"),
                    "{label}: expected tree read budget error, got {msg:?}"
                );
            }
            other => panic!("{label}: expected RevsetEvaluationError::Other, got {other:?}"),
        }
        assert_eq!(
            tree_reads.load(Ordering::SeqCst),
            3,
            "{label}: must fail closed before issuing the 4th store.read_tree call"
        );

        // Zero cap fails with 0 tree reads.
        let (cold_store_zero, tree_reads_zero, _) = make_cold_store();
        let rs_zero = revset::evaluate_with_diff_limits(
            idx.clone(),
            cold_store_zero,
            expr.clone(),
            revset::RevsetDiffLimits {
                max_tree_reads: 0,
                ..Default::default()
            },
        )
        .unwrap();
        let err_zero = collect_revset_ids(rs_zero.as_ref()).await.unwrap_err();
        assert!(
            matches!(
                err_zero,
                RevsetEvaluationError::Other(ref s)
                    if matches!(s.downcast_ref::<StoreError>(), Some(StoreError::ResourceExhausted(_)))
            ),
            "{label}: expected ResourceExhausted for max_tree_reads=0, got {err_zero:?}"
        );
        assert_eq!(tree_reads_zero.load(Ordering::SeqCst), 0);

        // Sufficient cap (13 trees) succeeds.
        let (cold_store_ok, tree_reads_ok, _) = make_cold_store();
        let rs_ok = revset::evaluate_with_diff_limits(
            idx.clone(),
            cold_store_ok,
            expr,
            revset::RevsetDiffLimits {
                max_tree_reads: 13,
                ..Default::default()
            },
        )
        .unwrap();
        let ids_ok = collect_revset_ids(rs_ok.as_ref()).await.unwrap();
        assert!(ids_ok.is_empty());
        assert_eq!(tree_reads_ok.load(Ordering::SeqCst), 13);
    }

    // Detached cached read deadline still aborts promptly when RPC deadline is expired.
    {
        let (cold_store, tree_reads, _) = make_cold_store();
        let expired = std::time::Instant::now()
            .checked_sub(std::time::Duration::from_secs(1))
            .unwrap_or_else(std::time::Instant::now);
        let err = crate::resilience::with_rpc_deadline(Some(expired), async {
            collect_revset_ids(
                idx.evaluate_revset(&wide_files_expr, &cold_store)
                    .unwrap()
                    .as_ref(),
            )
            .await
        })
        .await
        .unwrap_err();
        assert!(
            matches!(
                err,
                RevsetEvaluationError::Other(ref s)
                    if matches!(s.downcast_ref::<StoreError>(), Some(StoreError::DeadlineExceeded(_)))
            ),
            "expected DeadlineExceeded even with detached_cached_read_deadline=true, got {err:?}"
        );
        assert_eq!(tree_reads.load(Ordering::SeqCst), 0);
    }

    // In-flight `tokio::time::timeout` path of `await_with_rpc_deadline`: a short non-zero RPC
    // deadline aborts a stalled `read_tree` promptly even with detached cached read deadlines.
    {
        let backend = GuardedTestBackend::new(
            ServerBackend::with_project(
                Arc::clone(&composite),
                "td-repo".to_string(),
                "td-proj".to_string(),
            )
            .with_detached_cached_read_deadline(true),
        );
        backend.forbid_writes.store(true, Ordering::SeqCst);
        backend.stall_tree_reads.store(true, Ordering::SeqCst);
        let tree_reads = Arc::clone(&backend.tree_read_calls);
        let stalled_store = JjStore::new(
            Box::new(backend),
            signer_from_settings(&settings).unwrap(),
            settings.merge_options().unwrap(),
        );
        let started = std::time::Instant::now();
        let deadline = started + std::time::Duration::from_millis(50);
        let err = crate::resilience::with_rpc_deadline(Some(deadline), async {
            collect_revset_ids(
                idx.evaluate_revset(&wide_files_expr, &stalled_store)
                    .unwrap()
                    .as_ref(),
            )
            .await
        })
        .await
        .unwrap_err();
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_secs(2),
            "in-flight read_tree deadline must abort promptly, took {elapsed:?}"
        );
        assert!(
            tree_reads.load(Ordering::SeqCst) >= 1,
            "expected read_tree to start before the in-flight deadline fired"
        );
        match err {
            RevsetEvaluationError::Other(source) => {
                let Some(StoreError::DeadlineExceeded(msg)) = source.downcast_ref::<StoreError>()
                else {
                    panic!("expected DeadlineExceeded during in-flight read_tree, got {source:?}");
                };
                assert!(
                    msg.contains("during revset diff read_tree"),
                    "expected in-flight timeout message, got {msg:?}"
                );
            }
            other => panic!("expected RevsetEvaluationError::Other, got {other:?}"),
        }
    }

    // `max_diff_entries` bounds non-blob GitSubmodule entries with 0 blob reads.
    {
        let (cold_store, _, file_reads) = make_cold_store();
        let sub_expr = ResolvedExpression::FilterWithin {
            candidates: Box::new(ResolvedExpression::Commits(vec![c_submods.id().clone()])),
            predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::DiffLines {
                text: StringExpression::pattern(StringPattern::substring("needle")),
                files: FilesetExpression::all(),
                side: DiffMatchSide::Either,
            }),
        };
        let rs_tight = revset::evaluate_with_diff_limits(
            idx.clone(),
            cold_store.clone(),
            sub_expr.clone(),
            revset::RevsetDiffLimits {
                max_diff_entries: 4,
                ..Default::default()
            },
        )
        .unwrap();
        let err = collect_revset_ids(rs_tight.as_ref()).await.unwrap_err();
        match err {
            RevsetEvaluationError::Other(source) => {
                let Some(StoreError::ResourceExhausted(msg)) = source.downcast_ref::<StoreError>()
                else {
                    panic!("expected ResourceExhausted for max_diff_entries, got {source:?}");
                };
                assert!(
                    msg.contains("diff entry budget of 4"),
                    "expected diff entry budget error, got {msg:?}"
                );
            }
            other => panic!("expected RevsetEvaluationError::Other, got {other:?}"),
        }
        assert_eq!(file_reads.load(Ordering::SeqCst), 0);

        let rs_ok = revset::evaluate_with_diff_limits(
            idx,
            cold_store,
            sub_expr,
            revset::RevsetDiffLimits {
                max_diff_entries: NUM_SUBMODULES,
                ..Default::default()
            },
        )
        .unwrap();
        let ids_ok = collect_revset_ids(rs_ok.as_ref()).await.unwrap();
        assert!(ids_ok.is_empty());
        assert_eq!(file_reads.load(Ordering::SeqCst), 0);
    }

    // File-vs-directory replacement & conflict parity against DefaultIndexStore (strictly read-only).
    {
        let (ro_store, _, _) = make_cold_store();
        let server_loader = RepoLoader::new(
            settings,
            ro_store,
            Arc::new(ServerWorkspaceStore),
            Arc::new(ServerOpStore::with_project_id(
                composite.clone(),
                "td-repo".to_string(),
                "td-proj".to_string(),
            )),
            Arc::new(ServerOpHeadsStore::new(
                composite.clone(),
                "td-repo".to_string(),
            )),
            Arc::new(ServerIndexStore::with_project_id(
                composite,
                "td-repo".to_string(),
                "td-proj".to_string(),
            )),
            Arc::new(ServerSubmoduleStore),
        );
        let server_repo = server_loader
            .load_at(default_repo.operation())
            .await
            .unwrap();

        for q in [
            "empty()",
            "files(\"item\")",
            "files(\"item/child.txt\")",
            "files(\"item/b.txt\")",
            "files(\"swap\")",
            "files(\"swap/inner.txt\")",
            "diff_lines(\"new-child\")",
            "diff_lines(\"now-file\")",
            "diff_lines(\"dir-body\")",
            "diff_lines(\"file-body\")",
            "diff_lines(\"resolved-item\")",
        ] {
            let def_ids = collect_default_revset_ids(
                eval_revset_str(&default_repo, q).await.unwrap().as_ref(),
            )
            .await
            .unwrap();
            let srv_ids =
                collect_revset_ids(eval_revset_str(&server_repo, q).await.unwrap().as_ref())
                    .await
                    .unwrap();
            assert_eq!(
                srv_ids.iter().cloned().collect::<HashSet<_>>(),
                def_ids.iter().cloned().collect::<HashSet<_>>(),
                "file-vs-directory parity mismatch on `{q}`:\nserver={srv_ids:?}\ndefault={def_ids:?}"
            );
            assert_valid_reverse_topo(server_repo.index(), &srv_ids, q).await;
        }
    }
}

/// Regression test verifying:
/// 1. `has_diff_from_parent` streams equality against clean auto-merged parent content so a merge
///    replacing a small file with a `> MAX_REVSET_DIFF_SIDE_BYTES` file matches `files(...)` and
///    is non-empty without tripping `side_cap`.
/// 2. `matches_diff_from_parent` short-circuits mode-only (`chmod +x`) changes when `FileId` is
///    identical, performing zero blob reads even on `> MAX_REVSET_DIFF_SIDE_BYTES` files.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_has_diff_from_parent_streaming_equality_and_mode_only_short_circuit() {
    let meta = Arc::new(MemoryMetadataStore::new());
    let blobs = Arc::new(MemoryBlobStore::new());
    let composite = Arc::new(CompositeStore::with_config(
        meta,
        blobs,
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            ..Default::default()
        },
    ));
    composite
        .register_repo_in_project("seq-repo", Some("seq-proj"), None)
        .await
        .unwrap();

    let tmp = tempfile::tempdir().unwrap();
    let settings = test_user_settings();
    let index_path = tmp.path().join("default-index");
    std::fs::create_dir_all(&index_path).unwrap();

    let write_store = make_jj_store(&composite, "seq-repo", "seq-proj");
    let default_loader = RepoLoader::new(
        settings.clone(),
        write_store.clone(),
        Arc::new(ServerWorkspaceStore),
        Arc::new(ServerOpStore::with_project_id(
            composite.clone(),
            "seq-repo".to_string(),
            "seq-proj".to_string(),
        )),
        Arc::new(ServerOpHeadsStore::new(
            composite.clone(),
            "seq-repo".to_string(),
        )),
        Arc::new(DefaultIndexStore::init(&index_path).unwrap()),
        Arc::new(ServerSubmoduleStore),
    );
    let default_repo = default_loader.load_at_head(None).await.unwrap();
    let mut tx = default_repo.start_transaction();
    let root_id = write_store.root_commit_id().clone();

    // Base A, clean branches B and C (disjoint edits -> clean ~50-byte auto-merge).
    let t_a = write_tree(&write_store, &[("shared.txt", "l1\nl2\nl3\nl4\nl5\n")]).await;
    let c_a = tx
        .repo_mut()
        .new_commit(
            vec![root_id.clone()],
            MergedTree::resolved(write_store.clone(), t_a),
        )
        .set_description("base")
        .write()
        .await
        .unwrap();
    let t_b = write_tree(&write_store, &[("shared.txt", "l1-B\nl2\nl3\nl4\nl5\n")]).await;
    let c_b = tx
        .repo_mut()
        .new_commit(
            vec![c_a.id().clone()],
            MergedTree::resolved(write_store.clone(), t_b),
        )
        .set_description("branch B")
        .write()
        .await
        .unwrap();
    let t_c = write_tree(&write_store, &[("shared.txt", "l1\nl2\nl3\nl4\nl5-C\n")]).await;
    let c_c = tx
        .repo_mut()
        .new_commit(
            vec![c_a.id().clone()],
            MergedTree::resolved(write_store.clone(), t_c),
        )
        .set_description("branch C")
        .write()
        .await
        .unwrap();

    // Merge commit M replaces shared.txt with a > MAX_REVSET_DIFF_SIDE_BYTES file sharing the
    // exact auto-merged prefix so streaming equality must detect the length mismatch.
    let mut oversized = String::from("l1-B\nl2\nl3\nl4\nl5-C\n");
    oversized.push_str(&"z".repeat(revset::MAX_REVSET_DIFF_SIDE_BYTES + 64 * 1024));
    let t_m_big = write_tree(&write_store, &[("shared.txt", &oversized)]).await;
    let c_m_big = tx
        .repo_mut()
        .new_commit(
            vec![c_b.id().clone(), c_c.id().clone()],
            MergedTree::resolved(write_store.clone(), t_m_big),
        )
        .set_description("merge replaced with oversized file")
        .write()
        .await
        .unwrap();

    // Oversized file commit + mode-only (`chmod +x`) child commit.
    let big_path = RepoPathBuf::from_internal_string("big_exec.txt").unwrap();
    let big_bytes = "q".repeat(revset::MAX_REVSET_DIFF_SIDE_BYTES + 64 * 1024);
    let big_fid = write_store
        .write_file(&big_path, &mut big_bytes.as_bytes())
        .await
        .unwrap();
    let mut b_nonexec = MergedTreeBuilder::new(write_store.empty_merged_tree());
    b_nonexec.set_or_remove(
        big_path.clone(),
        Some(TreeValue::File {
            id: big_fid.clone(),
            executable: false,
            copy_id: jj_lib::backend::CopyId::placeholder(),
        }),
    );
    let t_nonexec = b_nonexec.write_tree().await.unwrap();
    let c_big_base = tx
        .repo_mut()
        .new_commit(vec![root_id], t_nonexec)
        .set_description("big non-exec")
        .write()
        .await
        .unwrap();

    let mut b_exec = MergedTreeBuilder::new(write_store.empty_merged_tree());
    b_exec.set_or_remove(
        big_path,
        Some(TreeValue::File {
            id: big_fid,
            executable: true,
            copy_id: jj_lib::backend::CopyId::placeholder(),
        }),
    );
    let t_exec = b_exec.write_tree().await.unwrap();
    let c_chmod = tx
        .repo_mut()
        .new_commit(vec![c_big_base.id().clone()], t_exec)
        .set_description("chmod +x on oversized file")
        .write()
        .await
        .unwrap();

    let default_repo = tx
        .commit("setup streaming eq and chmod tests")
        .await
        .unwrap();

    let ro_backend = GuardedTestBackend::new(ServerBackend::with_project(
        Arc::clone(&composite),
        "seq-repo".to_string(),
        "seq-proj".to_string(),
    ));
    ro_backend.forbid_writes.store(true, Ordering::SeqCst);
    let file_reads = Arc::clone(&ro_backend.file_read_calls);
    let bytes_read = Arc::clone(&ro_backend.file_bytes_read);
    let ro_store = JjStore::new(
        Box::new(ro_backend),
        signer_from_settings(&settings).unwrap(),
        settings.merge_options().unwrap(),
    );
    let server_loader = RepoLoader::new(
        settings,
        ro_store.clone(),
        Arc::new(ServerWorkspaceStore),
        Arc::new(ServerOpStore::with_project_id(
            composite.clone(),
            "seq-repo".to_string(),
            "seq-proj".to_string(),
        )),
        Arc::new(ServerOpHeadsStore::new(
            composite.clone(),
            "seq-repo".to_string(),
        )),
        Arc::new(ServerIndexStore::with_project_id(
            composite.clone(),
            "seq-repo".to_string(),
            "seq-proj".to_string(),
        )),
        Arc::new(ServerSubmoduleStore),
    );
    let server_repo = server_loader
        .load_at(default_repo.operation())
        .await
        .unwrap();

    // 1. Streaming equality: `files("shared.txt")` matches `c_m_big` and `empty()` excludes it,
    //    matching DefaultIndexStore and reading far fewer bytes than MAX_REVSET_DIFF_SIDE_BYTES.
    bytes_read.store(0, Ordering::SeqCst);
    for q in ["files(\"shared.txt\")", "empty()"] {
        let def_ids =
            collect_default_revset_ids(eval_revset_str(&default_repo, q).await.unwrap().as_ref())
                .await
                .unwrap();
        let srv_ids = collect_revset_ids(eval_revset_str(&server_repo, q).await.unwrap().as_ref())
            .await
            .unwrap();
        assert_eq!(
            srv_ids.iter().cloned().collect::<HashSet<_>>(),
            def_ids.iter().cloned().collect::<HashSet<_>>(),
            "streaming equality parity mismatch on `{q}`"
        );
    }
    let files_ids = collect_revset_ids(
        eval_revset_str(&server_repo, "files(\"shared.txt\")")
            .await
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap();
    assert!(files_ids.contains(c_m_big.id()));
    let empty_ids = collect_revset_ids(
        eval_revset_str(&server_repo, "empty()")
            .await
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap();
    assert!(!empty_ids.contains(c_m_big.id()));
    let total_streamed = bytes_read.load(Ordering::SeqCst);
    assert!(
        total_streamed > 0 && total_streamed < 8192,
        "streaming equality should stop at expected.len() + 1, read {total_streamed} bytes"
    );

    // 2. Mode-only (`chmod +x`) on oversized file: `diff_lines` reads 0 blobs and returns empty,
    //    while `files("big_exec.txt")` matches `c_chmod` with 0 blob reads.
    let idx =
        ServerIndex::with_project_id(composite, "seq-repo".to_string(), "seq-proj".to_string());
    file_reads.store(0, Ordering::SeqCst);
    let chmod_diff_expr = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Commits(vec![c_chmod.id().clone()])),
        predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::DiffLines {
            text: StringExpression::pattern(StringPattern::substring("q")),
            files: FilesetExpression::all(),
            side: DiffMatchSide::Either,
        }),
    };
    let chmod_diff_ids = collect_revset_ids(
        idx.evaluate_revset(&chmod_diff_expr, &ro_store)
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap();
    assert!(chmod_diff_ids.is_empty());
    assert_eq!(
        file_reads.load(Ordering::SeqCst),
        0,
        "mode-only FileId-identical diff must skip reading both blobs"
    );

    let chmod_files_expr = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Commits(vec![c_chmod.id().clone()])),
        predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::File(
            FilesetExpression::all(),
        )),
    };
    let chmod_files_ids = collect_revset_ids(
        idx.evaluate_revset(&chmod_files_expr, &ro_store)
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(chmod_files_ids, vec![c_chmod.id().clone()]);
    assert_eq!(file_reads.load(Ordering::SeqCst), 0);
}

/// Regression test verifying filtered `HeadsRange` non-monotonic fallback:
/// 1. Reuses cached predicate decisions from `heads_range_monotonic` on a mid-walk inverted graph
///    so commits are not re-evaluated or double-charged against `RevsetDiffBudget`.
/// 2. Skips evaluating ancestors shadowed by a matched head on a legacy `generation == 0` chain
///    even when the shadowed ancestor contains an oversized `> MAX_REVSET_DIFF_SIDE_BYTES` file.
#[tokio::test]
async fn test_heads_range_fallback_caches_predicates_and_skips_shadowed_ancestors() {
    let meta = Arc::new(MemoryMetadataStore::new());
    let blobs = Arc::new(MemoryBlobStore::new());
    let composite = Arc::new(CompositeStore::with_config(
        meta.clone(),
        blobs,
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            validate_dependencies: false,
            ..Default::default()
        },
    ));
    composite
        .register_repo_in_project("hr-fb-repo", Some("hr-fb-proj"), None)
        .await
        .unwrap();

    let settings = test_user_settings();
    let backend = GuardedTestBackend::new(ServerBackend::with_project(
        Arc::clone(&composite),
        "hr-fb-repo".to_string(),
        "hr-fb-proj".to_string(),
    ));
    let file_reads = Arc::clone(&backend.file_read_calls);
    let jj_store = JjStore::new(
        Box::new(backend),
        signer_from_settings(&settings).unwrap(),
        settings.merge_options().unwrap(),
    );

    let put_commit_with_tree = |cid_b: &[u8],
                                ch_n: u32,
                                parents: Vec<Vec<u8>>,
                                tree_id: &jj_lib::backend::TreeId,
                                generation: u64| {
        let meta = Arc::clone(&meta);
        let mut proto = synthetic_proto_commit(cid_b, &make_change_id_u32(ch_n), parents);
        proto.root_tree_id = vec![tree_id.as_bytes().to_vec()];
        let cid_vec = cid_b.to_vec();
        async move {
            meta.put_commit("hr-fb-proj", &cid_vec, &proto, generation)
                .await
                .unwrap();
        }
    };

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let root_id = CommitId::from_bytes(&root_b);

    // Case 1: Mid-walk inverted chain `root(0) <- I1(10) <- I2(5) <- I3(12)`.
    // - I1 has an oversized blob (> side_cap) that must NEVER be evaluated because I2 shadows it.
    // - I2 adds a 200-byte file containing "match-on-i2".
    // - I3 adds a 900-byte file that does NOT contain "match-on-i2".
    // Under total_cap=1500 and max_file_reads=2, re-evaluating I3/I2 on fallback would fail.
    let big_body = "B".repeat(revset::MAX_REVSET_DIFF_SIDE_BYTES + 64 * 1024);
    let t_i1 = write_tree(&jj_store, &[("old.txt", &big_body)]).await;
    let i2_body = format!("match-on-i2\n{}", "m".repeat(188));
    let t_i2 = write_tree(&jj_store, &[("old.txt", &big_body), ("i2.txt", &i2_body)]).await;
    let i3_body = "x".repeat(900);
    let t_i3 = write_tree(
        &jj_store,
        &[
            ("old.txt", &big_body),
            ("i2.txt", &i2_body),
            ("i3.txt", &i3_body),
        ],
    )
    .await;

    let i1_b = make_commit_id_u32(1);
    let i2_b = make_commit_id_u32(2);
    let i3_b = make_commit_id_u32(3);
    put_commit_with_tree(&i1_b, 1, vec![root_b.clone()], &t_i1, 10).await;
    put_commit_with_tree(&i2_b, 2, vec![i1_b.clone()], &t_i2, 5).await;
    put_commit_with_tree(&i3_b, 3, vec![i2_b.clone()], &t_i3, 12).await;

    let i2_id = CommitId::from_bytes(&i2_b);
    let i3_id = CommitId::from_bytes(&i3_b);

    let idx = ServerIndex::with_project_id(
        composite,
        "hr-fb-repo".to_string(),
        "hr-fb-proj".to_string(),
    );

    file_reads.store(0, Ordering::SeqCst);
    let inv_hr_expr = ResolvedExpression::HeadsRange {
        roots: Box::new(ResolvedExpression::Commits(vec![root_id.clone()])),
        heads: Box::new(ResolvedExpression::Commits(vec![i3_id])),
        parents_range: PARENTS_RANGE_FULL,
        filter: Some(ResolvedPredicateExpression::Filter(
            RevsetFilterPredicate::DiffLines {
                text: StringExpression::pattern(StringPattern::substring("match-on-i2")),
                files: FilesetExpression::all(),
                side: DiffMatchSide::Either,
            },
        )),
    };
    let inv_rs = revset::evaluate_with_diff_limits(
        idx.clone(),
        jj_store.clone(),
        inv_hr_expr,
        revset::RevsetDiffLimits {
            side_cap: 1024,
            total_cap: 1500,
            max_file_reads: 2,
            ..Default::default()
        },
    )
    .unwrap();
    let inv_heads = collect_revset_ids(inv_rs.as_ref()).await.unwrap();
    assert_eq!(inv_heads, vec![i2_id]);
    assert_eq!(
        file_reads.load(Ordering::SeqCst),
        2,
        "I3 and I2 must each be evaluated once (cached across fallback), and I1 skipped"
    );

    // Case 2: Legacy generation == 0 chain `root(0) <- OLD(0, oversized) <- HEAD(0, matches)`.
    let t_old = write_tree(&jj_store, &[("huge.txt", &big_body)]).await;
    let t_head = write_tree(
        &jj_store,
        &[("huge.txt", &big_body), ("head.txt", "hit-line\n")],
    )
    .await;
    let old_b = make_commit_id_u32(11);
    let head_b = make_commit_id_u32(12);
    put_commit_with_tree(&old_b, 11, vec![root_b.clone()], &t_old, 0).await;
    put_commit_with_tree(&head_b, 12, vec![old_b], &t_head, 0).await;
    let head_id = CommitId::from_bytes(&head_b);

    file_reads.store(0, Ordering::SeqCst);
    let legacy_hr_expr = ResolvedExpression::HeadsRange {
        roots: Box::new(ResolvedExpression::Commits(vec![root_id.clone()])),
        heads: Box::new(ResolvedExpression::Commits(vec![head_id.clone()])),
        parents_range: PARENTS_RANGE_FULL,
        filter: Some(ResolvedPredicateExpression::Filter(
            RevsetFilterPredicate::DiffLines {
                text: StringExpression::pattern(StringPattern::substring("hit-line")),
                files: FilesetExpression::all(),
                side: DiffMatchSide::Either,
            },
        )),
    };
    let legacy_heads = collect_revset_ids(
        idx.evaluate_revset(&legacy_hr_expr, &jj_store)
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(legacy_heads, vec![head_id]);
    assert_eq!(
        file_reads.load(Ordering::SeqCst),
        1,
        "legacy HeadsRange fallback must skip evaluating shadowed ancestor OLD"
    );

    // Case 3: Legacy generation == 0 graph with restricted `parents_range: 0..1` where matched
    // head M shadows oversized ancestors Y1 (directly via secondary parent P1 outside 0..1) and
    // Y2 (transitively via first parent P0 -> secondary parent P2 outside 0..1).
    let t_empty = jj_store.empty_tree_id().clone();
    let t_y1 = write_tree(&jj_store, &[("y1_huge.txt", &big_body)]).await;
    let t_y2 = write_tree(&jj_store, &[("y2_huge.txt", &big_body)]).await;
    let t_m = write_tree(&jj_store, &[("m_hit.txt", "hit-line\n")]).await;

    let y1_b = make_commit_id_u32(21);
    let p1_b = make_commit_id_u32(22);
    let y2_b = make_commit_id_u32(23);
    let p2_b = make_commit_id_u32(24);
    let q0_b = make_commit_id_u32(25);
    let p0_b = make_commit_id_u32(26);
    let m_b = make_commit_id_u32(27);

    put_commit_with_tree(&y1_b, 21, vec![root_b.clone()], &t_y1, 0).await;
    put_commit_with_tree(&p1_b, 22, vec![y1_b.clone()], &t_empty, 0).await;
    put_commit_with_tree(&y2_b, 23, vec![root_b.clone()], &t_y2, 0).await;
    put_commit_with_tree(&p2_b, 24, vec![y2_b.clone()], &t_empty, 0).await;
    put_commit_with_tree(&q0_b, 25, vec![root_b], &t_empty, 0).await;
    put_commit_with_tree(&p0_b, 26, vec![q0_b, p2_b], &t_empty, 0).await;
    put_commit_with_tree(&m_b, 27, vec![p0_b, p1_b], &t_m, 0).await;

    let y1_id = CommitId::from_bytes(&y1_b);
    let y2_id = CommitId::from_bytes(&y2_b);
    let m_id = CommitId::from_bytes(&m_b);

    file_reads.store(0, Ordering::SeqCst);
    let restricted_hr_expr = ResolvedExpression::HeadsRange {
        roots: Box::new(ResolvedExpression::Commits(vec![root_id])),
        heads: Box::new(ResolvedExpression::Commits(vec![
            m_id.clone(),
            y1_id,
            y2_id,
        ])),
        parents_range: 0..1,
        filter: Some(ResolvedPredicateExpression::Filter(
            RevsetFilterPredicate::DiffLines {
                text: StringExpression::pattern(StringPattern::substring("hit-line")),
                files: FilesetExpression::all(),
                side: DiffMatchSide::Either,
            },
        )),
    };
    let restricted_heads = collect_revset_ids(
        idx.evaluate_revset(&restricted_hr_expr, &jj_store)
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(restricted_heads, vec![m_id]);
    assert_eq!(
        file_reads.load(Ordering::SeqCst),
        1,
        "restricted parents_range HeadsRange fallback must skip oversized ancestors Y1/Y2 shadowed via out-of-range parents"
    );
}

/// Differential parity test against `DefaultIndexStore` for a 5-term subtree conflict containing
/// canceled file terms (`adds = [Tree(T1), File(F1), Tree(T2)], removes = [File(F1), None]`),
/// covering both absent-vs-conflict and resolved-tree-vs-conflict diffs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_revset_diff_five_term_tree_conflict_with_canceled_file_terms_parity() {
    use jj_lib::conflict_labels::ConflictLabels;

    let meta = Arc::new(MemoryMetadataStore::new());
    let blobs = Arc::new(MemoryBlobStore::new());
    let composite = Arc::new(CompositeStore::new(meta, blobs));
    composite
        .register_repo_in_project("five-term-repo", Some("five-term-proj"), None)
        .await
        .unwrap();

    let tmp = tempfile::tempdir().unwrap();
    let settings = test_user_settings();
    let index_path = tmp.path().join("default-index");
    std::fs::create_dir_all(&index_path).unwrap();

    let write_store = JjStore::new(
        Box::new(ServerBackend::with_project(
            Arc::clone(&composite),
            "five-term-repo".to_string(),
            "five-term-proj".to_string(),
        )),
        signer_from_settings(&settings).unwrap(),
        settings.merge_options().unwrap(),
    );
    let default_loader = RepoLoader::new(
        settings.clone(),
        write_store.clone(),
        Arc::new(ServerWorkspaceStore),
        Arc::new(ServerOpStore::with_project_id(
            composite.clone(),
            "five-term-repo".to_string(),
            "five-term-proj".to_string(),
        )),
        Arc::new(ServerOpHeadsStore::new(
            composite.clone(),
            "five-term-repo".to_string(),
        )),
        Arc::new(DefaultIndexStore::init(&index_path).unwrap()),
        Arc::new(ServerSubmoduleStore),
    );
    let base_repo = default_loader
        .load_at_head(None)
        .await
        .expect("load empty repo");
    let mut tx = base_repo.start_transaction();
    let root_id = base_repo.store().root_commit_id().clone();

    // Build root trees for the 5-term merge at `dir`:
    // adds = [Tree(T1), File(F1), Tree(T2)], removes = [File(F1), None].
    let root_t1 = write_tree(&write_store, &[("dir/a.txt", "alpha-from-t1\n")]).await;
    let root_f1 = write_tree(&write_store, &[("dir", "canceled-file-f1\n")]).await;
    let root_t2 = write_tree(&write_store, &[("dir/b.txt", "beta-from-t2\n")]).await;
    let root_t3 = write_tree(&write_store, &[("dir/c.txt", "gamma-from-t3\n")]).await;
    let root_empty = write_store.empty_tree_id().clone();

    let five_term_root = MergedTree::new(
        write_store.clone(),
        Merge::from_vec(vec![root_t1, root_f1.clone(), root_f1, root_empty, root_t2]),
        ConflictLabels::unlabeled(),
    );

    // Case A: absent -> 5-term conflict.
    let _c_from_empty = tx
        .repo_mut()
        .new_commit(vec![root_id.clone()], five_term_root.clone())
        .set_description("five-term conflict from root")
        .write()
        .await
        .unwrap();

    // Case B: resolved Tree(T3) -> 5-term conflict (directly exercises `load_trees_bounded`).
    let c_tree_parent = tx
        .repo_mut()
        .new_commit(
            vec![root_id],
            MergedTree::resolved(write_store.clone(), root_t3),
        )
        .set_description("resolved dir tree parent")
        .write()
        .await
        .unwrap();
    let _c_from_tree = tx
        .repo_mut()
        .new_commit(vec![c_tree_parent.id().clone()], five_term_root)
        .set_description("five-term conflict over resolved tree")
        .write()
        .await
        .unwrap();

    let default_repo = tx.commit("setup five-term conflict parity").await.unwrap();

    let ro_backend = GuardedTestBackend::new(ServerBackend::with_project(
        Arc::clone(&composite),
        "five-term-repo".to_string(),
        "five-term-proj".to_string(),
    ));
    ro_backend.forbid_writes.store(true, Ordering::SeqCst);
    let ro_store = JjStore::new(
        Box::new(ro_backend),
        signer_from_settings(&settings).unwrap(),
        settings.merge_options().unwrap(),
    );
    let server_loader = RepoLoader::new(
        settings,
        ro_store,
        Arc::new(ServerWorkspaceStore),
        Arc::new(ServerOpStore::with_project_id(
            composite.clone(),
            "five-term-repo".to_string(),
            "five-term-proj".to_string(),
        )),
        Arc::new(ServerOpHeadsStore::new(
            composite.clone(),
            "five-term-repo".to_string(),
        )),
        Arc::new(ServerIndexStore::with_project_id(
            composite,
            "five-term-repo".to_string(),
            "five-term-proj".to_string(),
        )),
        Arc::new(ServerSubmoduleStore),
    );
    let server_repo = server_loader
        .load_at(default_repo.operation())
        .await
        .unwrap();

    for q in [
        "empty()",
        "files(\"dir\")",
        "files(\"dir/a.txt\")",
        "files(\"dir/b.txt\")",
        "files(\"dir/c.txt\")",
        "diff_lines(\"alpha-from-t1\")",
        "diff_lines(\"beta-from-t2\")",
        "diff_lines(\"gamma-from-t3\")",
        "diff_lines(\"canceled-file-f1\")",
    ] {
        let def_ids =
            collect_default_revset_ids(eval_revset_str(&default_repo, q).await.unwrap().as_ref())
                .await
                .unwrap();
        let srv_ids = collect_revset_ids(eval_revset_str(&server_repo, q).await.unwrap().as_ref())
            .await
            .unwrap();
        assert_eq!(
            srv_ids.iter().cloned().collect::<HashSet<_>>(),
            def_ids.iter().cloned().collect::<HashSet<_>>(),
            "five-term conflict parity mismatch on `{q}`:\nserver={srv_ids:?}\ndefault={def_ids:?}"
        );
        assert_valid_reverse_topo(server_repo.index(), &srv_ids, q).await;
    }
}

/// Anti-cheat 1-permit `PooledMetadataStore::new(1, 2ms)` regression test proving that lazy
/// `ServerRevset` predicate evaluation (`diff_lines(...)` on inline blobs, external blobs, and
/// symlinks, plus `files(...)` / `empty()` on cleanly-mergeable 3-way file conflicts) driven
/// through `ServerRevset::stream().commits(&jj_store)` (`Buffered(8)`) with interleaved tree
/// diffs AND early `.take(3)` cancellation never deadlocks a 1-connection DB pool or drops
/// in-flight blob, symlink, commit, or tree DB queries.
#[tokio::test]
async fn test_server_revset_filter_diff_and_conflict_reads_avoid_pool_deadlock() {
    use jj_lib::backend::{Commit as JjBackendCommit, CopyId};
    use jj_lib::fileset::FilePattern;
    use jj_lib::matchers::EverythingMatcher;
    use jj_lib::repo_path::RepoPath;
    use jj_lib::revset::RevsetStreamExt as _;

    use crate::jj_lib_adapters::tests::PooledMetadataStore;

    const CHAIN_LEN: usize = 10;
    const MERGE_ROUNDS: usize = 10;

    let meta = Arc::new(PooledMetadataStore::new(
        1,
        std::time::Duration::from_millis(2),
    ));
    let store = Arc::new(CompositeStore::with_config(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            inline_blob_threshold: 64,
            validate_dependencies: false,
            ..Default::default()
        },
    ));
    store
        .register_repo_in_project("filter-pool-repo", Some("filter-pool-proj"), None)
        .await
        .unwrap();

    let seed_store = make_jj_store(&store, "filter-pool-repo", "filter-pool-proj");
    let empty_tree = MergedTree::resolved(seed_store.clone(), seed_store.empty_tree_id().clone());

    // (a) Seed a 10-commit linear chain where each commit modifies:
    //   - an inline file (<= 64 bytes) under `inline/d_XX/small.txt`
    //   - an external blob (> 64 bytes) under `ext/d_XX/large.txt`
    //   - a symlink under `sym/d_XX/link`
    let mut parent_id = seed_store.root_commit_id().clone();
    let mut diff_chain = Vec::with_capacity(CHAIN_LEN);
    let mut sample_inline_fid = None;
    let mut sample_external_fid = None;
    for i in 0..CHAIN_LEN {
        let mut builder = MergedTreeBuilder::new(empty_tree.clone());

        let inline_path_str = format!("inline/d_{i:02}/small.txt");
        let inline_path = RepoPath::from_internal_string(&inline_path_str).unwrap();
        let inline_body = format!("inline-hit-{i:02}\n");
        assert!(inline_body.len() <= 64);
        let inline_fid = seed_store
            .write_file(inline_path, &mut inline_body.as_bytes())
            .await
            .unwrap();
        sample_inline_fid.get_or_insert_with(|| inline_fid.clone());
        builder.set_or_remove(
            inline_path.to_owned(),
            Some(TreeValue::File {
                id: inline_fid,
                executable: false,
                copy_id: CopyId::placeholder(),
            }),
        );

        let ext_path_str = format!("ext/d_{i:02}/large.txt");
        let ext_path = RepoPath::from_internal_string(&ext_path_str).unwrap();
        let ext_body = format!("ext-hit-{i:02}\n{}\n", "e".repeat(96));
        assert!(ext_body.len() > 64);
        let ext_fid = seed_store
            .write_file(ext_path, &mut ext_body.as_bytes())
            .await
            .unwrap();
        sample_external_fid.get_or_insert_with(|| ext_fid.clone());
        builder.set_or_remove(
            ext_path.to_owned(),
            Some(TreeValue::File {
                id: ext_fid,
                executable: false,
                copy_id: CopyId::placeholder(),
            }),
        );

        let sym_path_str = format!("sym/d_{i:02}/link");
        let sym_path = RepoPath::from_internal_string(&sym_path_str).unwrap();
        let sym_target = format!("targets/sym-hit-{i:02}");
        let sym_id = seed_store
            .write_symlink(sym_path, &sym_target)
            .await
            .unwrap();
        builder.set_or_remove(sym_path.to_owned(), Some(TreeValue::Symlink(sym_id)));

        let tree = builder.write_tree().await.unwrap();
        let written = seed_store
            .write_commit(
                JjBackendCommit {
                    parents: vec![parent_id.clone()],
                    predecessors: Vec::new(),
                    root_tree: tree.tree_ids().clone(),
                    conflict_labels: Merge::resolved(String::new()),
                    change_id: ChangeId::from_bytes(&make_change_id_u32((i + 1) as u32)),
                    description: format!("filter pool diff commit {i:02}\n"),
                    author: make_sig("Test", "test@example.com", 1_700_000_000_000 + i as i64),
                    committer: make_sig("Test", "test@example.com", 1_700_000_000_000 + i as i64),
                    secure_sig: None,
                },
                None,
            )
            .await
            .unwrap();
        parent_id = written.id().clone();
        diff_chain.push(parent_id.clone());
    }
    let diff_tip = parent_id;

    // Anti-cheat sanity check: inline fixture is truly stored inline, external fixture out-of-line.
    let inline_rec = meta
        .get_blob_record("filter-pool-proj", sample_inline_fid.unwrap().as_bytes())
        .await
        .unwrap()
        .unwrap();
    assert!(
        inline_rec.inline_content.is_some(),
        "inline fixture must be stored inline"
    );
    let ext_rec = meta
        .get_blob_record("filter-pool-proj", sample_external_fid.unwrap().as_bytes())
        .await
        .unwrap()
        .unwrap();
    assert!(
        ext_rec.inline_content.is_none(),
        "external fixture must be stored out-of-line"
    );

    let mut expected_diff_rev = diff_chain.clone();
    expected_diff_rev.reverse();

    let assert_clean_pool = |meta: &PooledMetadataStore, label: &str| {
        assert_eq!(
            meta.dropped_in_flight_blob_reads(),
            0,
            "{label}: dropped in-flight blob reads"
        );
        assert_eq!(
            meta.dropped_in_flight_symlink_reads(),
            0,
            "{label}: dropped in-flight symlink reads"
        );
        assert_eq!(
            meta.dropped_in_flight_commit_reads(),
            0,
            "{label}: dropped in-flight commit reads"
        );
        assert_eq!(
            meta.dropped_in_flight_tree_reads(),
            0,
            "{label}: dropped in-flight tree reads"
        );
        assert_eq!(
            meta.completed_blob_reads(),
            meta.started_blob_reads(),
            "{label}: completed vs started blob reads"
        );
        assert_eq!(
            meta.completed_symlink_reads(),
            meta.started_symlink_reads(),
            "{label}: completed vs started symlink reads"
        );
        assert_eq!(
            meta.completed_commit_reads(),
            meta.started_commit_reads(),
            "{label}: completed vs started commit reads"
        );
        assert_eq!(
            meta.completed_tree_reads(),
            meta.started_tree_reads(),
            "{label}: completed vs started tree reads"
        );
        assert_eq!(
            meta.pool_available_permits(),
            1,
            "{label}: pool permit leaked"
        );
    };

    let diff_cases = [
        (
            "diff_lines inline blob",
            "inline-hit-",
            "inline",
            true,
            false,
        ),
        ("diff_lines external blob", "ext-hit-", "ext", true, false),
        ("diff_lines symlink", "sym-hit-", "sym", false, true),
    ];

    for (label, needle, dir_prefix, expect_blobs, expect_symlinks) in diff_cases {
        let expr = ResolvedExpression::FilterWithin {
            candidates: Box::new(ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![diff_tip.clone()])),
                generation: GENERATION_RANGE_FULL,
                parents_range: PARENTS_RANGE_FULL,
            }),
            predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::DiffLines {
                text: StringExpression::pattern(StringPattern::substring(needle)),
                files: FilesetExpression::pattern(FilePattern::PrefixPath(
                    RepoPathBuf::from_internal_string(dir_prefix).unwrap(),
                )),
                side: DiffMatchSide::Either,
            }),
        };

        // Full stream + interleaved diffs, and early `.take(3)` + interleaved diffs.
        for take_cap in [None, Some(3usize)] {
            let jj_store = make_jj_store(&store, "filter-pool-repo", "filter-pool-proj");
            let idx = ServerIndex::with_project_id(
                store.clone(),
                "filter-pool-repo".to_string(),
                "filter-pool-proj".to_string(),
            );
            let rs = idx.evaluate_revset(&expr, &jj_store).unwrap();

            meta.reset_counters();
            let mut yielded = Vec::new();
            tokio::time::timeout(std::time::Duration::from_secs(15), async {
                let base_stream = rs.stream().commits(&jj_store);
                if let Some(cap) = take_cap {
                    let mut stream = base_stream.take(cap);
                    while let Some(commit_res) = stream.next().await {
                        let commit = commit_res.unwrap();
                        let parent_tree = commit.parent_tree(&idx).await.unwrap();
                        let tree = commit.tree();
                        let mut diffs = parent_tree.diff_for_file_system(&tree, &EverythingMatcher);
                        while let Some(entry) = diffs.next().await {
                            let _ = entry.values.unwrap();
                        }
                        yielded.push(commit.id().clone());
                    }
                } else {
                    let mut stream = base_stream;
                    while let Some(commit_res) = stream.next().await {
                        let commit = commit_res.unwrap();
                        let parent_tree = commit.parent_tree(&idx).await.unwrap();
                        let tree = commit.tree();
                        let mut diffs = parent_tree.diff_for_file_system(&tree, &EverythingMatcher);
                        while let Some(entry) = diffs.next().await {
                            let _ = entry.values.unwrap();
                        }
                        yielded.push(commit.id().clone());
                    }
                }
            })
            .await
            .unwrap_or_else(|_| {
                panic!("{label} (take={take_cap:?}) deadlocked 1-permit metadata pool")
            });

            match take_cap {
                Some(cap) => assert_eq!(yielded, expected_diff_rev[..cap], "{label} take({cap})"),
                None => assert_eq!(yielded, expected_diff_rev, "{label} full"),
            }
            if expect_blobs {
                assert!(
                    meta.started_blob_reads() >= yielded.len(),
                    "{label} (take={take_cap:?}): expected blob reads >= {}, got {}",
                    yielded.len(),
                    meta.started_blob_reads()
                );
            }
            if expect_symlinks {
                assert!(
                    meta.started_symlink_reads() >= yielded.len(),
                    "{label} (take={take_cap:?}): expected symlink reads >= {}, got {}",
                    yielded.len(),
                    meta.started_symlink_reads()
                );
            }
            assert!(meta.started_tree_reads() > 0);
            meta.wait_for_reads_settled().await;
            assert_clean_pool(&meta, &format!("{label} take={take_cap:?}"));
        }
    }

    // (b) Seed a 10-round chain of cleanly-mergeable 3-way file conflicts (both inline and
    // external blobs). Even rounds have clean empty merges (`empty()` matches); odd rounds add
    // an extra edit on top of the clean merge (`files("conflict")` matches the merge itself).
    let mut prev_merge = seed_store.root_commit_id().clone();
    let mut expected_empty_merges = Vec::new();
    let mut expected_modified_merges = Vec::new();
    let mut next_change_n = 100u32;
    let write_single_file_tree = |seed_store: Arc<JjStore>,
                                  ext_path: String,
                                  ext_body: String,
                                  inline_path: String,
                                  inline_body: String| async move {
        let empty = MergedTree::resolved(seed_store.clone(), seed_store.empty_tree_id().clone());
        let mut builder = MergedTreeBuilder::new(empty);
        let ep = RepoPath::from_internal_string(&ext_path).unwrap();
        let efid = seed_store
            .write_file(ep, &mut ext_body.as_bytes())
            .await
            .unwrap();
        builder.set_or_remove(
            ep.to_owned(),
            Some(TreeValue::File {
                id: efid,
                executable: false,
                copy_id: CopyId::placeholder(),
            }),
        );
        let ip = RepoPath::from_internal_string(&inline_path).unwrap();
        let ifid = seed_store
            .write_file(ip, &mut inline_body.as_bytes())
            .await
            .unwrap();
        builder.set_or_remove(
            ip.to_owned(),
            Some(TreeValue::File {
                id: ifid,
                executable: false,
                copy_id: CopyId::placeholder(),
            }),
        );
        builder.write_tree().await.unwrap()
    };

    for i in 0..MERGE_ROUNDS {
        let ext_path = format!("conflict/d_{i:02}/shared.txt");
        let inline_path = format!("conflict/d_{i:02}/tiny.txt");
        let pad = "p".repeat(64);
        let base_ext = format!("top-{i:02}\n{pad}\nmid-a\nmid-b\nbot-{i:02}\n");
        let a_ext = format!("top-{i:02}-A\n{pad}\nmid-a\nmid-b\nbot-{i:02}\n");
        let b_ext = format!("top-{i:02}\n{pad}\nmid-a\nmid-b\nbot-{i:02}-B\n");
        let merged_ext = if i % 2 == 0 {
            format!("top-{i:02}-A\n{pad}\nmid-a\nmid-b\nbot-{i:02}-B\n")
        } else {
            format!("top-{i:02}-A\n{pad}\nmid-a-edited\nmid-b\nbot-{i:02}-B\n")
        };

        let base_inline = format!("a{i}\nb\nc\nd\ne{i}\n");
        let a_inline = format!("a{i}A\nb\nc\nd\ne{i}\n");
        let b_inline = format!("a{i}\nb\nc\nd\ne{i}B\n");
        let merged_inline = format!("a{i}A\nb\nc\nd\ne{i}B\n");

        let t_base = write_single_file_tree(
            seed_store.clone(),
            ext_path.clone(),
            base_ext,
            inline_path.clone(),
            base_inline,
        )
        .await;
        let t_a = write_single_file_tree(
            seed_store.clone(),
            ext_path.clone(),
            a_ext,
            inline_path.clone(),
            a_inline,
        )
        .await;
        let t_b = write_single_file_tree(
            seed_store.clone(),
            ext_path.clone(),
            b_ext,
            inline_path.clone(),
            b_inline,
        )
        .await;
        let t_m = write_single_file_tree(
            seed_store.clone(),
            ext_path,
            merged_ext,
            inline_path,
            merged_inline,
        )
        .await;

        let make_commit = |parents: Vec<CommitId>, tree: MergedTree, desc: String, n: u32| {
            let seed = seed_store.clone();
            async move {
                seed.write_commit(
                    JjBackendCommit {
                        parents,
                        predecessors: Vec::new(),
                        root_tree: tree.tree_ids().clone(),
                        conflict_labels: Merge::resolved(String::new()),
                        change_id: ChangeId::from_bytes(&make_change_id_u32(n)),
                        description: desc,
                        author: make_sig("Test", "test@example.com", 1_700_000_000_000 + n as i64),
                        committer: make_sig(
                            "Test",
                            "test@example.com",
                            1_700_000_000_000 + n as i64,
                        ),
                        secure_sig: None,
                    },
                    None,
                )
                .await
                .unwrap()
                .id()
                .clone()
            }
        };

        let c_base = make_commit(
            vec![prev_merge],
            t_base,
            format!("base {i}\n"),
            next_change_n,
        )
        .await;
        next_change_n += 1;
        let c_a = make_commit(
            vec![c_base.clone()],
            t_a,
            format!("side-a {i}\n"),
            next_change_n,
        )
        .await;
        next_change_n += 1;
        let c_b = make_commit(vec![c_base], t_b, format!("side-b {i}\n"), next_change_n).await;
        next_change_n += 1;
        let c_m = make_commit(vec![c_a, c_b], t_m, format!("merge {i}\n"), next_change_n).await;
        next_change_n += 1;

        if i % 2 == 0 {
            expected_empty_merges.push(c_m.clone());
        } else {
            expected_modified_merges.push(c_m.clone());
        }
        prev_merge = c_m;
    }
    let merge_tip = prev_merge;

    let conflict_cases = [
        (
            "empty() on clean 3-way file conflicts",
            ResolvedExpression::FilterWithin {
                candidates: Box::new(ResolvedExpression::Ancestors {
                    heads: Box::new(ResolvedExpression::Commits(vec![merge_tip.clone()])),
                    generation: GENERATION_RANGE_FULL,
                    parents_range: PARENTS_RANGE_FULL,
                }),
                predicate: ResolvedPredicateExpression::NotIn(Box::new(
                    ResolvedPredicateExpression::Filter(RevsetFilterPredicate::File(
                        FilesetExpression::all(),
                    )),
                )),
            },
            true,
        ),
        (
            "files(conflict) on clean 3-way file conflicts",
            ResolvedExpression::FilterWithin {
                candidates: Box::new(ResolvedExpression::Ancestors {
                    heads: Box::new(ResolvedExpression::Commits(vec![merge_tip])),
                    generation: GENERATION_RANGE_FULL,
                    parents_range: PARENTS_RANGE_FULL,
                }),
                predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::File(
                    FilesetExpression::pattern(FilePattern::PrefixPath(
                        RepoPathBuf::from_internal_string("conflict").unwrap(),
                    )),
                )),
            },
            false,
        ),
    ];

    for (label, expr, is_empty_query) in conflict_cases {
        for take_cap in [None, Some(3usize)] {
            let jj_store = make_jj_store(&store, "filter-pool-repo", "filter-pool-proj");
            let idx = ServerIndex::with_project_id(
                store.clone(),
                "filter-pool-repo".to_string(),
                "filter-pool-proj".to_string(),
            );
            let rs = idx.evaluate_revset(&expr, &jj_store).unwrap();

            meta.reset_counters();
            let mut yielded = Vec::new();
            tokio::time::timeout(std::time::Duration::from_secs(15), async {
                let base_stream = rs.stream().commits(&jj_store);
                if let Some(cap) = take_cap {
                    let mut stream = base_stream.take(cap);
                    while let Some(commit_res) = stream.next().await {
                        let commit = commit_res.unwrap();
                        let parent_tree = commit.parent_tree(&idx).await.unwrap();
                        let tree = commit.tree();
                        let mut diffs = parent_tree.diff_for_file_system(&tree, &EverythingMatcher);
                        while let Some(entry) = diffs.next().await {
                            let _ = entry.values.unwrap();
                        }
                        yielded.push(commit.id().clone());
                    }
                } else {
                    let mut stream = base_stream;
                    while let Some(commit_res) = stream.next().await {
                        let commit = commit_res.unwrap();
                        let parent_tree = commit.parent_tree(&idx).await.unwrap();
                        let tree = commit.tree();
                        let mut diffs = parent_tree.diff_for_file_system(&tree, &EverythingMatcher);
                        while let Some(entry) = diffs.next().await {
                            let _ = entry.values.unwrap();
                        }
                        yielded.push(commit.id().clone());
                    }
                }
            })
            .await
            .unwrap_or_else(|_| {
                panic!("{label} (take={take_cap:?}) deadlocked 1-permit metadata pool")
            });

            if let Some(cap) = take_cap {
                assert_eq!(yielded.len(), cap, "{label} take({cap})");
            } else if is_empty_query {
                let mut expected_empty = expected_empty_merges.clone();
                expected_empty.reverse();
                expected_empty.push(root_commit_id());
                assert_eq!(yielded, expected_empty, "{label} full");
            } else {
                for m in &expected_modified_merges {
                    assert!(
                        yielded.contains(m),
                        "{label}: modified merge commit must match files(conflict)"
                    );
                }
                for m in &expected_empty_merges {
                    assert!(
                        !yielded.contains(m),
                        "{label}: clean empty merge commit must not match files(conflict)"
                    );
                }
            }
            assert!(
                meta.started_blob_reads() >= 4,
                "{label} (take={take_cap:?}): expected 3-way merge blob reads, got {}",
                meta.started_blob_reads()
            );
            assert!(meta.started_tree_reads() > 0);
            meta.wait_for_reads_settled().await;
            assert_clean_pool(&meta, &format!("{label} take={take_cap:?}"));
        }
    }
}

/// Verifies `await_with_rpc_deadline` runs safely on a non-Tokio executor (`futures::executor`)
/// when an active RPC deadline is scoped: active deadlines succeed without panicking in
/// `tokio::time::timeout`, already-expired deadlines fail closed before storage reads, and
/// deadlines expiring during inline polling fail closed via the post-poll deadline check.
#[test]
fn test_revset_await_with_rpc_deadline_non_tokio_executor_safety() {
    use jj_lib::backend::Commit as JjBackendCommit;
    use jj_lib::repo_path::RepoPath;

    let store = Arc::new(CompositeStore::in_memory());
    futures::executor::block_on(async {
        store
            .register_repo_in_project("nontokio-dl-repo", Some("nontokio-dl-proj"), None)
            .await
            .unwrap();
    });

    let seed_store = make_jj_store(&store, "nontokio-dl-repo", "nontokio-dl-proj");
    let sym_commit_id = futures::executor::block_on(async {
        let empty = MergedTree::resolved(seed_store.clone(), seed_store.empty_tree_id().clone());
        let mut builder = MergedTreeBuilder::new(empty);
        let sym_path = RepoPath::from_internal_string("dir/link").unwrap();
        let sym_id = seed_store
            .write_symlink(sym_path, "target/non-tokio-hit")
            .await
            .unwrap();
        builder.set_or_remove(sym_path.to_owned(), Some(TreeValue::Symlink(sym_id)));
        let tree = builder.write_tree().await.unwrap();
        seed_store
            .write_commit(
                JjBackendCommit {
                    parents: vec![seed_store.root_commit_id().clone()],
                    predecessors: Vec::new(),
                    root_tree: tree.tree_ids().clone(),
                    conflict_labels: Merge::resolved(String::new()),
                    change_id: ChangeId::from_bytes(&make_change_id_u32(77)),
                    description: "non-tokio deadline commit\n".to_string(),
                    author: make_sig("Alice", "alice@example.com", 1_700_000_000_000),
                    committer: make_sig("Alice", "alice@example.com", 1_700_000_000_000),
                    secure_sig: None,
                },
                None,
            )
            .await
            .unwrap()
            .id()
            .clone()
    });

    assert!(
        tokio::runtime::Handle::try_current().is_err(),
        "test must run outside any Tokio runtime"
    );

    let settings = test_user_settings();
    let idx = ServerIndex::with_project_id(
        store.clone(),
        "nontokio-dl-repo".to_string(),
        "nontokio-dl-proj".to_string(),
    );

    let desc_expr = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Commits(vec![sym_commit_id.clone()])),
        predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::Description(
            StringExpression::pattern(StringPattern::substring("non-tokio deadline")),
        )),
    };
    let sym_diff_expr = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Commits(vec![sym_commit_id.clone()])),
        predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::DiffLines {
            text: StringExpression::pattern(StringPattern::substring("non-tokio-hit")),
            files: FilesetExpression::all(),
            side: DiffMatchSide::Either,
        }),
    };

    // 1) Active future deadline on non-Tokio executor succeeds without panicking.
    let future_dl = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let (desc_ids, sym_ids) = futures::executor::block_on(crate::resilience::with_rpc_deadline(
        Some(future_dl),
        async {
            let jj_store = make_jj_store(&store, "nontokio-dl-repo", "nontokio-dl-proj");
            let d =
                collect_revset_ids(idx.evaluate_revset(&desc_expr, &jj_store).unwrap().as_ref())
                    .await
                    .unwrap();
            let s = collect_revset_ids(
                idx.evaluate_revset(&sym_diff_expr, &jj_store)
                    .unwrap()
                    .as_ref(),
            )
            .await
            .unwrap();
            (d, s)
        },
    ));
    assert_eq!(desc_ids, vec![sym_commit_id.clone()]);
    assert_eq!(sym_ids, vec![sym_commit_id.clone()]);

    // 2) Already-expired deadline fails closed before storage reads.
    let expired_dl = std::time::Instant::now()
        .checked_sub(std::time::Duration::from_secs(1))
        .unwrap_or_else(std::time::Instant::now);
    let backend_expired = GuardedTestBackend::new(ServerBackend::with_project(
        store.clone(),
        "nontokio-dl-repo".to_string(),
        "nontokio-dl-proj".to_string(),
    ));
    let sym_calls_expired = Arc::clone(&backend_expired.symlink_read_calls);
    let store_expired = JjStore::new(
        Box::new(backend_expired),
        signer_from_settings(&settings).unwrap(),
        settings.merge_options().unwrap(),
    );
    let expired_err = futures::executor::block_on(crate::resilience::with_rpc_deadline(
        Some(expired_dl),
        async {
            collect_revset_ids(
                idx.evaluate_revset(&sym_diff_expr, &store_expired)
                    .unwrap()
                    .as_ref(),
            )
            .await
        },
    ))
    .unwrap_err();
    assert!(
        matches!(
            expired_err,
            RevsetEvaluationError::Other(ref s)
                if matches!(s.downcast_ref::<StoreError>(), Some(StoreError::DeadlineExceeded(_)))
        ),
        "expected DeadlineExceeded for expired non-Tokio deadline, got {expired_err:?}"
    );
    assert_eq!(sym_calls_expired.load(Ordering::SeqCst), 0);

    // 3) Deadline that expires during inline `fut.await` fails closed via post-poll check.
    let backend_slow = GuardedTestBackend::new(ServerBackend::with_project(
        store,
        "nontokio-dl-repo".to_string(),
        "nontokio-dl-proj".to_string(),
    ));
    backend_slow
        .sync_symlink_sleep_ms
        .store(50, Ordering::SeqCst);
    let sym_calls_slow = Arc::clone(&backend_slow.symlink_read_calls);
    let store_slow = JjStore::new(
        Box::new(backend_slow),
        signer_from_settings(&settings).unwrap(),
        settings.merge_options().unwrap(),
    );
    let short_dl = std::time::Instant::now() + std::time::Duration::from_millis(15);
    let mid_err = futures::executor::block_on(crate::resilience::with_rpc_deadline(
        Some(short_dl),
        async {
            collect_revset_ids(
                idx.evaluate_revset(&sym_diff_expr, &store_slow)
                    .unwrap()
                    .as_ref(),
            )
            .await
        },
    ))
    .unwrap_err();
    assert!(
        matches!(
            mid_err,
            RevsetEvaluationError::Other(ref s)
                if matches!(s.downcast_ref::<StoreError>(), Some(StoreError::DeadlineExceeded(_)))
        ),
        "expected post-poll DeadlineExceeded on non-Tokio executor, got {mid_err:?}"
    );
    assert_eq!(sym_calls_slow.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_change_id_index_once_cell_waiter_respects_own_rpc_deadline() {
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
        .register_project("cid-waiter-proj", None)
        .await
        .unwrap();
    store
        .register_repo_in_project("cid-waiter-repo", Some("cid-waiter-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let c1_b = make_commit_id_u32(701);
    let ch1_b = make_change_id_u32(701);
    counting_meta
        .put_commit(
            "cid-waiter-proj",
            &c1_b,
            &synthetic_proto_commit(&c1_b, &ch1_b, vec![root_b]),
            1,
        )
        .await
        .unwrap();
    let c1 = CommitId::from_bytes(&c1_b);
    let ch1 = ChangeId::from_bytes(&ch1_b);
    let prefix = HexPrefix::from_id(&ch1);

    let idx = ServerIndex::with_project_id(
        store,
        "cid-waiter-repo".to_string(),
        "cid-waiter-proj".to_string(),
    );
    let shared_cid_idx = Arc::new(ServerChangeIdIndex::from_head_slice(
        idx,
        std::slice::from_ref(&c1),
    ));

    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    counting_meta.set_batch_gate((entered_tx, release_rx));

    // Task A starts building the shared ServerChangeIdIndex and pauses mid-build on `batch_gate`.
    let cid_idx_a = Arc::clone(&shared_cid_idx);
    let prefix_a = prefix.clone();
    let task_a = tokio::spawn(async move { cid_idx_a.resolve_prefix(&prefix_a).await });

    entered_rx
        .await
        .expect("Task A should enter build_index batch read");

    // Task B waits on the same OnceCell with a short RPC deadline and must abort promptly without
    // poisoning the OnceCell for Task A.
    let started_b = Instant::now();
    let err_b = crate::resilience::with_rpc_deadline(
        Some(Instant::now() + Duration::from_millis(40)),
        shared_cid_idx.resolve_prefix(&prefix),
    )
    .await
    .expect_err("short-deadline waiter blocked on OnceCell must time out at its own deadline");
    assert!(
        started_b.elapsed() < Duration::from_secs(1),
        "short-deadline waiter took too long: {:?}",
        started_b.elapsed()
    );
    match err_b {
        jj_lib::index::IndexError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::DeadlineExceeded(_))
                ),
                "expected StoreError::DeadlineExceeded, got {source:?}"
            );
        }
        other => panic!("expected IndexError::Other(DeadlineExceeded), got {other:?}"),
    }
    assert!(
        !task_a.is_finished(),
        "Task A must still be waiting on batch_gate when Task B times out"
    );

    // Unblock Task A; it must finish cleanly and populate the OnceCell.
    release_tx.send(()).unwrap();
    let res_a = task_a
        .await
        .unwrap()
        .expect("Task A must succeed after Task B timed out");
    match res_a {
        PrefixResolution::SingleMatch(targets) => {
            assert_eq!(targets.visible_with_offsets().count(), 1);
            assert_eq!(
                targets.visible_with_offsets().next().unwrap().1,
                &c1,
                "Task A must resolve c1 cleanly"
            );
        }
        other => panic!("expected SingleMatch from Task A, got {other:?}"),
    }

    // Subsequent lookups hit the populated OnceCell directly with zero additional DB reads.
    counting_meta.reset_commit_reads();
    let res_after = shared_cid_idx.resolve_prefix(&prefix).await.unwrap();
    assert!(matches!(res_after, PrefixResolution::SingleMatch(_)));
    assert_eq!(counting_meta.commit_reads(), 0);
}

#[tokio::test]
async fn test_flush_persisted_overlay_into_cache_promotes_multilayer_overlay() {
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
        .register_project("flush-overlay-proj", None)
        .await
        .unwrap();
    store
        .register_repo_in_project("flush-overlay-repo", Some("flush-overlay-proj"), None)
        .await
        .unwrap();

    let jj_store = make_jj_store(&store, "flush-overlay-repo", "flush-overlay-proj");

    let root_id = root_commit_id();
    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let c1_b = make_commit_id_u32(801);
    let c2_b = make_commit_id_u32(802);
    let c3_b = make_commit_id_u32(803);
    let ch1_b = make_change_id_u32(801);
    let ch2_b = make_change_id_u32(802);
    let ch3_b = make_change_id_u32(803);

    let c1 = CommitId::from_bytes(&c1_b);
    let c2 = CommitId::from_bytes(&c2_b);
    let c3 = CommitId::from_bytes(&c3_b);
    let ch1 = ChangeId::from_bytes(&ch1_b);
    let ch2 = ChangeId::from_bytes(&ch2_b);
    let ch3 = ChangeId::from_bytes(&ch3_b);

    let fake1 = make_fake_commit(
        &jj_store,
        c1.clone(),
        ch1.clone(),
        vec![root_id],
        "c1\n".into(),
    );
    let fake2 = make_fake_commit(
        &jj_store,
        c2.clone(),
        ch2.clone(),
        vec![c1.clone()],
        "c2\n".into(),
    );
    let fake3 = make_fake_commit(
        &jj_store,
        c3.clone(),
        ch3.clone(),
        vec![c2.clone()],
        "c3\n".into(),
    );

    let custom_slots = Arc::new(tokio::sync::Semaphore::new(7));
    let custom_timeout = std::time::Duration::from_secs(42);
    let base_idx = ServerIndex::with_project_id(
        store.clone(),
        "flush-overlay-repo".to_string(),
        "flush-overlay-proj".to_string(),
    )
    .with_index_read_slots(Arc::clone(&custom_slots))
    .with_detached_read_timeout(custom_timeout)
    .with_max_overlay_commits(123);

    // Layer 1: 2 unpersisted commits (not in store yet, so `add_commit` stages them in overlay).
    let mut mut1 = ServerMutableIndex::from_readonly(&base_idx);
    mut1.add_commit(&fake1).await.unwrap();
    mut1.add_commit(&fake2).await.unwrap();
    let idx1 = mut1.into_readonly().unwrap();
    assert_eq!(idx1.overlay_layer_count(), 1);
    assert_eq!(idx1.overlay_len(), 2);

    // Layer 2: 1 unpersisted commit (top.len()=2 >= 2*1, so geometric compaction keeps 2 layers).
    let mut mut2 = ServerMutableIndex::from_readonly(&idx1);
    mut2.add_commit(&fake3).await.unwrap();
    let idx2 = mut2.into_readonly().unwrap();
    assert!(idx2.has_overlay());
    assert_eq!(idx2.overlay_layer_count(), 2);
    assert_eq!(idx2.overlay_len(), 3);
    assert!(idx2.overlay_version() > 0);

    // Warm `idx2`'s `change_id_cache` so we can verify flushing resets it.
    let cid_idx = idx2.change_id_index(&mut [c3.clone()].iter()).unwrap();
    assert!(matches!(
        cid_idx
            .resolve_prefix(&HexPrefix::from_id(&ch3))
            .await
            .unwrap(),
        PrefixResolution::SingleMatch(_)
    ));
    assert_eq!(idx2.change_id_cache().lock().unwrap().len(), 1);

    // Simulate durable persistence to `CompositeStore`, then flush overlay into `commit_graph_cache`.
    for (cid, ch, parents, g) in [
        (&c1_b, &ch1_b, vec![root_b], 1u64),
        (&c2_b, &ch2_b, vec![c1_b.clone()], 2),
        (&c3_b, &ch3_b, vec![c2_b.clone()], 3),
    ] {
        counting_meta
            .put_commit(
                "flush-overlay-proj",
                cid,
                &synthetic_proto_commit(cid, ch, parents),
                g,
            )
            .await
            .unwrap();
    }

    let flushed = idx2.flush_persisted_overlay_into_cache();
    assert!(!flushed.has_overlay());
    assert_eq!(flushed.overlay_len(), 0);
    assert_eq!(flushed.overlay_layer_count(), 0);
    assert_eq!(flushed.overlay_version(), 0);
    assert_eq!(flushed.max_overlay_commits, 123);
    assert!(Arc::ptr_eq(&flushed.index_read_slots, &custom_slots));
    assert_eq!(flushed.detached_read_timeout, custom_timeout);
    assert_eq!(flushed.change_id_cache().lock().unwrap().len(), 0);

    // Every commit from all overlay layers must now resolve from `commit_graph_cache` with 0 DB reads.
    counting_meta.reset_commit_reads();
    for (cid, expected_ch, expected_gen) in [(&c1, &ch1, 1u64), (&c2, &ch2, 2), (&c3, &ch3, 3)] {
        assert!(flushed.has_id(cid).await.unwrap());
        let node = flushed.try_commit_node(cid).await.unwrap().unwrap();
        assert_eq!(&node.change_id, expected_ch);
        assert_eq!(node.generation, expected_gen);
        assert_eq!(
            flushed
                .resolve_commit_id_prefix(&HexPrefix::from_id(cid))
                .await
                .unwrap(),
            PrefixResolution::SingleMatch(cid.clone())
        );
    }
    assert_eq!(
        counting_meta.commit_reads(),
        0,
        "all flushed multi-layer overlay commits must resolve from commit_graph_cache with 0 DB reads"
    );
}

/// jj-lib 0.48 resolves every symbol in a revset concurrently, and `MutableRepo` asks the index
/// for a fresh `ServerChangeIdIndex` per change-ID symbol. Concurrent cold lookups for the same
/// `(heads, overlay_version)` must share one build (and its walk-budget charge) instead of each
/// walking the commit graph.
#[tokio::test]
async fn test_mutable_repo_revset_with_many_change_ids_builds_change_id_index_once() {
    const COMMITS: usize = 8;

    let composite = Arc::new(CompositeStore::new(
        Arc::new(MemoryMetadataStore::new()),
        Arc::new(MemoryBlobStore::new()),
    ));
    composite
        .register_repo_in_project("cid-repo", Some("cid-proj"), None)
        .await
        .unwrap();
    let loader = RepoLoader::new(
        test_user_settings(),
        make_jj_store(&composite, "cid-repo", "cid-proj"),
        Arc::new(ServerWorkspaceStore),
        Arc::new(ServerOpStore::with_project_id(
            composite.clone(),
            "cid-repo".to_string(),
            "cid-proj".to_string(),
        )),
        Arc::new(ServerOpHeadsStore::new(
            composite.clone(),
            "cid-repo".to_string(),
        )),
        // No commit-graph cache, so every build reads the store and yields, like a cold index.
        Arc::new(ServerIndexStore::with_project_id_and_cache_capacity(
            composite.clone(),
            "cid-repo".to_string(),
            "cid-proj".to_string(),
            0,
        )),
        Arc::new(ServerSubmoduleStore),
    );
    let repo0 = loader.load_at_head(None).await.unwrap();

    let mut tx = repo0.start_transaction();
    let empty_tree = MergedTree::resolved(
        tx.repo().store().clone(),
        tx.repo().store().empty_tree_id().clone(),
    );
    let mut parent = tx.repo().store().root_commit_id().clone();
    let mut change_ids = Vec::with_capacity(COMMITS);
    for i in 0..COMMITS {
        let commit = tx
            .repo_mut()
            .new_commit(vec![parent], empty_tree.clone())
            .set_description(format!("commit {i}\n"))
            .write()
            .await
            .unwrap();
        change_ids.push(commit.change_id().reverse_hex());
        parent = commit.id().clone();
    }
    let repo1 = tx.commit("seed").await.unwrap();

    // Each evaluation runs on a fresh transaction, so its `change_id_cache` starts cold.
    async fn visits_for(repo: &Arc<ReadonlyRepo>, revset: &str) -> usize {
        let tx = repo.start_transaction();
        let budget = IndexWalkBudget::new(IndexWalkLimits::default());
        with_index_walk_budget(budget.clone(), eval_revset_in_repo(tx.repo(), revset))
            .await
            .unwrap();
        budget.total_visits()
    }

    let one_symbol = visits_for(&repo1, &change_ids[0]).await;
    assert!(
        one_symbol > 0,
        "a cold change-ID lookup must walk the graph"
    );
    let all_symbols = visits_for(&repo1, &change_ids.join(" | ")).await;
    assert_eq!(
        all_symbols, one_symbol,
        "{COMMITS} change-ID symbols on a cold cache must share one change-ID index build"
    );
}

/// jj-lib 0.48 resolves every distinct `at_operation()` target in a scope concurrently, and each
/// one starts with `ServerOpStore::resolve_operation_id_prefix`. Those prefix lookups must be
/// charged to the per-request operation budget and run behind the operation read slots, like
/// `read_operation`, so one revset can't fan out unbounded concurrent store queries.
#[tokio::test]
async fn test_many_at_operation_targets_are_budgeted_and_gated_by_op_read_slots() {
    use crate::jj_lib_adapters::tests::PooledMetadataStore;
    use crate::jj_lib_adapters::{OpWalkBudget, with_op_walk_budget};

    const TARGETS: usize = 16;
    const OP_BUDGET: usize = 8;
    const OP_SLOTS: usize = 2;

    let meta = Arc::new(PooledMetadataStore::new(
        TARGETS,
        std::time::Duration::from_millis(5),
    ));
    let composite = Arc::new(CompositeStore::new(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    ));
    composite
        .register_repo_in_project("atop-repo", Some("atop-proj"), None)
        .await
        .unwrap();
    let op_store = ServerOpStore::with_project_id(
        composite.clone(),
        "atop-repo".to_string(),
        "atop-proj".to_string(),
    )
    .with_op_read_slots(Arc::new(tokio::sync::Semaphore::new(OP_SLOTS)));
    let loader = RepoLoader::new(
        test_user_settings(),
        make_jj_store(&composite, "atop-repo", "atop-proj"),
        Arc::new(ServerWorkspaceStore),
        Arc::new(op_store),
        Arc::new(ServerOpHeadsStore::new(
            composite.clone(),
            "atop-repo".to_string(),
        )),
        Arc::new(ServerIndexStore::with_project_id(
            composite.clone(),
            "atop-repo".to_string(),
            "atop-proj".to_string(),
        )),
        Arc::new(ServerSubmoduleStore),
    );
    let repo = loader.load_at_head(None).await.unwrap();

    let revset = (0..TARGETS)
        .map(|i| {
            format!(
                "present(at_operation({:08x}, root()))",
                0xdead_0000_u32 + i as u32
            )
        })
        .collect::<Vec<_>>()
        .join(" | ");
    let budget = OpWalkBudget::new(OP_BUDGET);
    let _ = with_op_walk_budget(budget.clone(), eval_revset_str(&repo, &revset)).await;

    let (lookups, max_active) = (
        meta.op_prefix_lookups(),
        meta.max_active_op_prefix_lookups(),
    );
    // Equality, not just an upper bound: the lookups must actually run and contend for the
    // slots, or a jj-lib change that stops reaching the prefix lookup would pass unnoticed.
    assert!(
        lookups == OP_BUDGET && max_active == OP_SLOTS,
        "{lookups} operation prefix lookups ran (budget {OP_BUDGET}), {max_active} at once \
         ({OP_SLOTS} operation read slots)"
    );
}

/// Regression test for draft-head starvation in `ServerChangeIdIndex`:
/// With `main` at gen 500 and an un-rebased draft branch `D` (4 commits) rooted at `main` gen 5,
/// a small `max_commits = 32` window must still index and resolve `D` and its draft commits via
/// Phase A's head-first round-robin reserve (instead of starving `D` behind `main` gen 500..469),
/// while Phase B fills the remaining 75% with newest `main` history and flags truncation on the
/// active per-request `IndexWalkBudget`.
#[tokio::test]
async fn test_change_id_index_draft_head_starvation_and_stratified_phase_a_b() {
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
        .register_repo_in_project("draft-repo", Some("draft-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut main_parent = root_b;
    let mut main_commits = Vec::with_capacity(500);
    for g in 1..=500u32 {
        let cid = make_commit_id_u32(g);
        let chid = make_change_id_u32(g);
        meta.put_commit(
            "draft-proj",
            &cid,
            &synthetic_proto_commit(&cid, &chid, vec![main_parent]),
            u64::from(g),
        )
        .await
        .unwrap();
        main_commits.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        main_parent = cid;
    }

    // Un-rebased 4-commit draft branch D rooted at `main` gen 5 (gens 6..=9).
    let mut draft_parent = main_commits[4].0.as_bytes().to_vec();
    let mut draft_commits = Vec::with_capacity(4);
    for step in 1..=4u32 {
        let seq = 20_000 + step;
        let cid = make_commit_id_u32(seq);
        let chid = make_change_id_u32(seq);
        meta.put_commit(
            "draft-proj",
            &cid,
            &synthetic_proto_commit(&cid, &chid, vec![draft_parent]),
            u64::from(5 + step),
        )
        .await
        .unwrap();
        draft_commits.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        draft_parent = cid;
    }

    let idx =
        ServerIndex::with_project_id(store, "draft-repo".to_string(), "draft-proj".to_string());
    let heads = [
        main_commits.last().unwrap().0.clone(),
        draft_commits.last().unwrap().0.clone(),
    ];
    let budget = IndexWalkBudget::default();
    assert!(!budget.change_id_truncated());

    with_index_walk_budget(budget.clone(), async {
        let cid_idx = ServerChangeIdIndex::with_max_commits(idx.clone(), &heads, 32);
        assert_eq!(
            cid_idx.was_truncated(),
            None,
            "was_truncated must be None before first lazy build"
        );

        // Every commit on the un-rebased draft branch D (gen 9..=6) must resolve!
        for (expected_cid, draft_ch) in &draft_commits {
            match cid_idx
                .resolve_prefix(&HexPrefix::from_id(draft_ch))
                .await
                .unwrap()
            {
                PrefixResolution::SingleMatch(targets) => {
                    assert!(
                        targets
                            .visible_with_offsets()
                            .any(|(_, id)| id == expected_cid),
                        "draft commit {expected_cid:?} must not be starved behind main@500"
                    );
                }
                other => panic!(
                    "expected SingleMatch for un-rebased draft commit {expected_cid:?}, got {other:?}"
                ),
            }
        }
        assert_eq!(cid_idx.was_truncated(), Some(true));
        assert!(
            budget.change_id_truncated(),
            "active per-request IndexWalkBudget must record change-ID truncation"
        );

        // Phase B must still fill the remaining 28 slots with `main` gen 500..=473.
        for &(pos, gen_num) in &[(499usize, 500u32), (472, 473)] {
            let (expected_cid, ch) = &main_commits[pos];
            match cid_idx
                .resolve_prefix(&HexPrefix::from_id(ch))
                .await
                .unwrap()
            {
                PrefixResolution::SingleMatch(targets) => {
                    assert!(
                        targets
                            .visible_with_offsets()
                            .any(|(_, id)| id == expected_cid),
                        "main gen {gen_num} must be indexed in Phase B"
                    );
                }
                other => panic!("expected SingleMatch for main gen {gen_num}, got {other:?}"),
            }
        }
        // Ancient `main` commit (gen 1) remains outside the 32-commit window.
        assert_eq!(
            cid_idx
                .resolve_prefix(&HexPrefix::from_id(&main_commits[0].1))
                .await
                .unwrap(),
            PrefixResolution::NoMatch
        );
    })
    .await;

    // A separate request budget must NOT have been mutated.
    assert!(!idx.walk_budget().change_id_truncated());
}

/// Verifies `ServerChangeIdIndex::with_immutable_heads`:
/// 1. Uses an exact dual-frontier stop walk over `::immutable_heads` (NOT a generation floor),
///    so a 12-commit mutable draft branch rooted at `main` gen 5 (well below `immutable_heads`
///    `main@500`) has ALL 12 mutable commits indexed in Phase A, stops precisely at `main@5`
///    (without walking `main@4..1`), and fills the remaining 20 slots of a 32-commit window with
///    `main@500..=481`.
/// 2. Falls back cleanly to bounded Phase A reserve on legacy `generation == 0` commits and tight
///    walk budgets without returning `IndexWalkBudgetExceeded`.
/// 3. Separates `ChangeIdIndexCache` entries by sorted `Option<Vec<CommitId>>` `immutable_heads`
///    so distinct `immutable_heads` never collide, while recording `change_id_truncated()` on
///    each caller's own `IndexWalkBudget` even on cache hits.
#[tokio::test]
async fn test_change_id_index_with_immutable_heads_exact_stop_and_cache_separation() {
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
        .register_repo_in_project("imm-repo", Some("imm-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut main_parent = root_b.clone();
    let mut main_commits = Vec::with_capacity(500);
    for g in 1..=500u32 {
        let cid = make_commit_id_u32(g);
        let chid = make_change_id_u32(g);
        counting_meta
            .put_commit(
                "imm-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![main_parent]),
                u64::from(g),
            )
            .await
            .unwrap();
        main_commits.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        main_parent = cid;
    }

    // 12-commit draft branch D rooted at `main` gen 5 (gens 6..=17), strictly larger than the
    // default 25% reserve (8) of a 32-commit window and far below `main@500`.
    let mut draft_parent = main_commits[4].0.as_bytes().to_vec();
    let mut draft_commits = Vec::with_capacity(12);
    for step in 1..=12u32 {
        let seq = 30_000 + step;
        let cid = make_commit_id_u32(seq);
        let chid = make_change_id_u32(seq);
        counting_meta
            .put_commit(
                "imm-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![draft_parent]),
                u64::from(5 + step),
            )
            .await
            .unwrap();
        draft_commits.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        draft_parent = cid;
    }

    let idx = ServerIndex::with_project_id_and_cache_capacity(
        store.clone(),
        "imm-repo".to_string(),
        "imm-proj".to_string(),
        0,
    );
    let main_tip = main_commits[499].0.clone();
    let draft_tip = draft_commits[11].0.clone();
    let heads = [main_tip.clone(), draft_tip.clone()];

    // 1. Exact stop-set: all 12 mutable draft commits (exceeding 25% reserve of 8!) are indexed,
    //    `main@5` (immutable base of D) is NOT pulled into Phase A, and Phase B indexes `main@500..=481`.
    let exact_idx = ServerChangeIdIndex::with_max_commits_and_immutable_heads(
        idx.clone(),
        &heads,
        std::slice::from_ref(&main_tip),
        32,
    );
    for (i, (expected_cid, ch)) in draft_commits.iter().enumerate() {
        match exact_idx
            .resolve_prefix(&HexPrefix::from_id(ch))
            .await
            .unwrap()
        {
            PrefixResolution::SingleMatch(targets) => {
                assert!(
                    targets
                        .visible_with_offsets()
                        .any(|(_, id)| id == expected_cid),
                    "mutable draft commit #{i} below immutable_heads generation floor must be indexed"
                );
            }
            other => panic!("expected SingleMatch for mutable draft commit #{i}, got {other:?}"),
        }
    }
    assert_eq!(
        exact_idx
            .resolve_prefix(&HexPrefix::from_id(&main_commits[4].1))
            .await
            .unwrap(),
        PrefixResolution::NoMatch,
        "immutable base main@5 must stop Phase A rather than displacing main@500..=481"
    );
    for &(pos, gen_num) in &[(499usize, 500u32), (480, 481)] {
        let (expected_cid, ch) = &main_commits[pos];
        assert!(
            matches!(
                exact_idx
                    .resolve_prefix(&HexPrefix::from_id(ch))
                    .await
                    .unwrap(),
                PrefixResolution::SingleMatch(ref t)
                    if t.visible_with_offsets().any(|(_, id)| id == expected_cid)
            ),
            "main gen {gen_num} must be indexed in Phase B's 20 remaining slots"
        );
    }
    assert_eq!(exact_idx.was_truncated(), Some(true));

    // 2. Tight walk budget (`max_walk_commits = 100` << 495-commit gap) must gracefully fall back
    //    from exact stop-walk to bounded Phase A reserve instead of failing with BudgetExceeded.
    let tight_budget = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 100,
        max_total_walk_visits: 100,
        ..IndexWalkLimits::default()
    });
    with_index_walk_budget(tight_budget.clone(), async {
        let tight_idx = ServerChangeIdIndex::with_max_commits_and_immutable_heads(
            idx.clone(),
            &heads,
            std::slice::from_ref(&main_tip),
            32,
        );
        assert!(matches!(
            tight_idx
                .resolve_prefix(&HexPrefix::from_id(&draft_commits[11].1))
                .await
                .expect("tight imm_heap headroom must fall back gracefully without budget error"),
            PrefixResolution::SingleMatch(_)
        ));
        assert!(tight_budget.change_id_truncated());
    })
    .await;

    // 3. Legacy `generation == 0` draft commit must also gracefully fall back without false skips.
    let legacy_cid_b = make_commit_id_u32(40_001);
    let legacy_ch_b = make_change_id_u32(40_001);
    counting_meta
        .put_commit(
            "imm-proj",
            &legacy_cid_b,
            &synthetic_proto_commit(&legacy_cid_b, &legacy_ch_b, vec![root_b]),
            0,
        )
        .await
        .unwrap();
    let legacy_cid = CommitId::from_bytes(&legacy_cid_b);
    let legacy_ch = ChangeId::from_bytes(&legacy_ch_b);
    let legacy_idx = ServerChangeIdIndex::with_max_commits_and_immutable_heads(
        idx.clone(),
        &[main_tip.clone(), legacy_cid],
        std::slice::from_ref(&main_tip),
        32,
    );
    assert!(matches!(
        legacy_idx
            .resolve_prefix(&HexPrefix::from_id(&legacy_ch))
            .await
            .unwrap(),
        PrefixResolution::SingleMatch(_)
    ));

    // 4. `ChangeIdIndexCache` key separation:
    //    - `immutable_heads = None` (indexes top 4 of D + top 28 of main -> `draft_commits[0]` is NoMatch)
    //    - `immutable_heads = Some([main_tip])` (indexes all 12 of D -> `draft_commits[0]` is SingleMatch)
    //    - `immutable_heads = Some([draft_tip, main_tip])` (skips D in Phase A -> `draft_commits[0]` is NoMatch)
    //    Each distinct key must be cached independently, identical unsorted keys must hit cache
    //    with 0 DB reads, and a fresh per-request `IndexWalkBudget` hitting a truncated cache entry
    //    must still observe `change_id_truncated() == true`.
    let cache_none =
        ServerChangeIdIndex::with_max_commits(idx.clone(), &heads, 32).with_cache_enabled(true);
    assert_eq!(
        cache_none
            .resolve_prefix(&HexPrefix::from_id(&draft_commits[0].1))
            .await
            .unwrap(),
        PrefixResolution::NoMatch,
        "without immutable_heads, draft commit 12 hops deep is beyond the 25% reserve (8)"
    );

    let cache_imm_main = ServerChangeIdIndex::with_max_commits_and_immutable_heads(
        idx.clone(),
        &heads,
        std::slice::from_ref(&main_tip),
        32,
    )
    .with_cache_enabled(true);
    assert!(
        matches!(
            cache_imm_main
                .resolve_prefix(&HexPrefix::from_id(&draft_commits[0].1))
                .await
                .unwrap(),
            PrefixResolution::SingleMatch(_)
        ),
        "immutable_heads=Some([main_tip]) must NOT collide with cached immutable_heads=None entry"
    );

    let cache_imm_both = ServerChangeIdIndex::with_max_commits_and_immutable_heads(
        idx.clone(),
        &heads,
        &[draft_tip.clone(), main_tip.clone()],
        32,
    )
    .with_cache_enabled(true);
    assert_eq!(
        cache_imm_both
            .resolve_prefix(&HexPrefix::from_id(&draft_commits[0].1))
            .await
            .unwrap(),
        PrefixResolution::NoMatch,
        "immutable_heads=Some([draft_tip, main_tip]) must NOT collide with Some([main_tip])"
    );

    // Identical `immutable_heads` in reversed order must hit `ChangeIdIndexCache` with 0 DB reads
    // AND still mark the fresh per-request `IndexWalkBudget` as truncated.
    counting_meta.reset_commit_reads();
    let req2_budget = IndexWalkBudget::default();
    assert!(!req2_budget.change_id_truncated());
    with_index_walk_budget(req2_budget.clone(), async {
        let cache_hit = ServerChangeIdIndex::with_max_commits_and_immutable_heads(
            idx.clone(),
            &[draft_tip.clone(), main_tip.clone()],
            &[main_tip.clone(), draft_tip.clone()],
            32,
        )
        .with_cache_enabled(true);
        assert_eq!(
            cache_hit
                .resolve_prefix(&HexPrefix::from_id(&draft_commits[0].1))
                .await
                .unwrap(),
            PrefixResolution::NoMatch
        );
        assert_eq!(cache_hit.was_truncated(), Some(true));
    })
    .await;
    assert_eq!(
        counting_meta.commit_reads(),
        0,
        "identical sorted (heads, immutable_heads) must hit ChangeIdIndexCache with 0 DB reads"
    );
    assert!(
        req2_budget.change_id_truncated(),
        "truncated ChangeIdIndexCache hit must record truncation on the caller's own IndexWalkBudget"
    );
}

/// Verifies race-free per-request truncation observability and fail-closed `divergent()` safety:
/// 1. True positive: a divergent change inside a truncated >4,096-commit window returns `Ok(true)`.
/// 2. Indexed non-divergent commit (`mutable() & divergent()`-style narrowed revset): returns
///    `Ok(false)` cleanly while marking `IndexWalkBudget::change_id_truncated()`.
/// 3. Unindexed commit beyond the 4,096-commit cutoff: fails closed with
///    `StoreError::ResourceExhausted` mentioning the 4,096-commit change-ID index window so
///    `divergent()` (and `~divergent()`) never silently misclassify unindexed commits.
#[tokio::test]
async fn test_divergent_predicate_truncation_safety_and_fail_closed() {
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
        .register_repo_in_project("div-trunc-repo", Some("div-trunc-proj"), None)
        .await
        .unwrap();

    let jj_store = make_jj_store(&store, "div-trunc-repo", "div-trunc-proj");
    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();

    // Build a 4,120-commit linear chain so `ServerChangeIdIndex` (cap 4,096) truncates the oldest
    // 24 commits (`chain[0..24]`).
    let mut parent = root_b;
    let mut chain = Vec::with_capacity(4_120);
    for g in 1..=4_120u32 {
        let cid = make_commit_id_u32(g);
        let chid = make_change_id_u32(g);
        meta.put_commit(
            "div-trunc-proj",
            &cid,
            &synthetic_proto_commit(&cid, &chid, vec![parent]),
            u64::from(g),
        )
        .await
        .unwrap();
        chain.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        parent = cid;
    }

    // Add two divergent draft heads sharing `div_ch` on top of `chain[4119]`.
    let div_ch_b = make_change_id_u32(99_999);
    let div_a_b = make_commit_id_u32(99_991);
    let div_b_b = make_commit_id_u32(99_992);
    let tip_b = chain.last().unwrap().0.as_bytes().to_vec();
    for cid in [&div_a_b, &div_b_b] {
        meta.put_commit(
            "div-trunc-proj",
            cid,
            &synthetic_proto_commit(cid, &div_ch_b, vec![tip_b.clone()]),
            4_121,
        )
        .await
        .unwrap();
    }
    let div_a = CommitId::from_bytes(&div_a_b);
    let div_b = CommitId::from_bytes(&div_b_b);
    let recent_non_div = chain[4_119].0.clone();
    let ancient_unindexed = chain[0].0.clone();

    let visible_heads = vec![div_a.clone(), div_b.clone()];
    let idx = ServerIndex::with_project_id(
        store,
        "div-trunc-repo".to_string(),
        "div-trunc-proj".to_string(),
    );

    let eval_divergent_on = |candidates: Vec<CommitId>, budget: IndexWalkBudget| {
        let idx = idx.clone();
        let jj_store = jj_store.clone();
        let visible_heads = visible_heads.clone();
        async move {
            with_index_walk_budget(budget, async move {
                let expr = ResolvedExpression::FilterWithin {
                    candidates: Box::new(ResolvedExpression::Commits(candidates)),
                    predicate: ResolvedPredicateExpression::Divergent { visible_heads },
                };
                let revset = idx.evaluate_revset(&expr, &jj_store)?;
                revset.stream().try_collect::<Vec<CommitId>>().await
            })
            .await
        }
    };

    // 1. Narrowed revset over recent/indexed commits (`mutable() & divergent()`):
    //    `div_a` and `div_b` return true, `recent_non_div` returns false cleanly, and the
    //    per-request budget records truncation.
    let budget1 = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 8_192,
        max_total_walk_visits: 16_384,
        ..IndexWalkLimits::default()
    });
    let matched = eval_divergent_on(
        vec![div_a.clone(), div_b.clone(), recent_non_div.clone()],
        budget1.clone(),
    )
    .await
    .expect("divergent() on indexed commits inside truncated window must succeed");
    assert_eq!(
        matched.into_iter().collect::<HashSet<_>>(),
        HashSet::from([div_a.clone(), div_b.clone()])
    );
    assert!(
        budget1.change_id_truncated(),
        "divergent() over truncated window must record truncation on active budget"
    );

    // 2. Evaluating `divergent()` on an indexed non-divergent commit alone succeeds with empty
    //    result and still sets `change_id_truncated()` on this request's fresh budget.
    let budget2 = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 8_192,
        max_total_walk_visits: 16_384,
        ..IndexWalkLimits::default()
    });
    let matched_recent = eval_divergent_on(vec![recent_non_div], budget2.clone())
        .await
        .expect("indexed non-divergent commit must return Ok(false)");
    assert!(matched_recent.is_empty());
    assert!(budget2.change_id_truncated());

    // 3. Evaluating `divergent()` on an unindexed commit beyond the 4,096-commit cutoff MUST
    //    fail closed with `IndexWalkBudgetExceeded` (`ChangeIdWindow`) (never silently false).
    let budget3 = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 8_192,
        max_total_walk_visits: 16_384,
        ..IndexWalkLimits::default()
    });
    let err = eval_divergent_on(vec![ancient_unindexed.clone()], budget3.clone())
        .await
        .expect_err("unindexed commit beyond 4,096-commit cutoff must fail closed");
    let budget_err = match &err {
        RevsetEvaluationError::Other(source) => source
            .downcast_ref::<IndexWalkBudgetExceeded>()
            .unwrap_or_else(|| {
                panic!("expected IndexWalkBudgetExceeded::change_id_window, got {source:?}")
            }),
        other => panic!("expected RevsetEvaluationError::Other, got {other:?}"),
    };
    assert_eq!(budget_err.kind, IndexWalkBudgetKind::ChangeIdWindow);
    assert_eq!(budget_err.limit, MAX_CHANGE_ID_INDEX_COMMITS);
    let err_msg = budget_err.to_string();
    assert!(
        err_msg.contains("4096-commit change-ID index window")
            && err_msg.contains("narrow the revset"),
        "unexpected fail-closed message: {err_msg}"
    );
    assert!(budget3.change_id_truncated());
    assert_eq!(
        budget3.change_id_prefix_truncations(),
        0,
        "divergent() must not increment change_id_prefix_truncations"
    );

    // 4. `~divergent()` (`NotIn(Divergent)`) on an unindexed commit must also fail closed rather
    //    than flipping a silent false negative into a false positive!
    let budget4 = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 8_192,
        max_total_walk_visits: 16_384,
        ..IndexWalkLimits::default()
    });
    let neg_err = with_index_walk_budget(budget4.clone(), async {
        let expr = ResolvedExpression::FilterWithin {
            candidates: Box::new(ResolvedExpression::Commits(vec![ancient_unindexed])),
            predicate: ResolvedPredicateExpression::NotIn(Box::new(
                ResolvedPredicateExpression::Divergent {
                    visible_heads: visible_heads.clone(),
                },
            )),
        };
        let revset = idx.evaluate_revset(&expr, &jj_store)?;
        revset.stream().try_collect::<Vec<CommitId>>().await
    })
    .await
    .expect_err("~divergent() on unindexed commit must fail closed");
    assert!(matches!(
        neg_err,
        RevsetEvaluationError::Other(ref s)
            if matches!(
                s.downcast_ref::<IndexWalkBudgetExceeded>(),
                Some(IndexWalkBudgetExceeded {
                    limit: MAX_CHANGE_ID_INDEX_COMMITS,
                    kind: IndexWalkBudgetKind::ChangeIdWindow,
                })
            )
    ));
    assert!(budget4.change_id_truncated());
    assert_eq!(budget4.change_id_prefix_truncations(), 0);
}

/// Verifies that dynamic `ImmStopState::advance` headroom checking stays within budget without
/// returning `IndexWalkBudgetExceeded`:
/// 1. A small-budget DAG (`max_walk_commits = 100, max_commits = 32`) with both a
///    high-generation draft branch (consuming visits in Phase A) and a low-generation draft
///    branch (forcing deep `::immutable_heads` expansion) stays within budget.
/// 2. Tight budgets where remaining visits <= `max_commits` (`32/32`) report 0 expansion headroom
///    and fall back to the 25% Phase A reserve without exceeding the walk budget.
/// 3. The default `4,096 / 65,536` budget on a >4,096-commit repo grants `ImmStopState`
///    independent per-walk headroom, hits the `MAX_CHANGE_ID_INDEX_COMMITS` cap cleanly, and
///    populates `change_id_cache`.
#[tokio::test]
async fn test_change_id_index_imm_stop_dynamic_headroom_no_budget_crash() {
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
        .register_repo_in_project("dyn-imm-repo", Some("dyn-imm-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut main_parent = root_b.clone();
    let mut main_commits = Vec::with_capacity(500);
    for g in 1..=500u32 {
        let cid = make_commit_id_u32(g);
        let chid = make_change_id_u32(g);
        meta.put_commit(
            "dyn-imm-proj",
            &cid,
            &synthetic_proto_commit(&cid, &chid, vec![main_parent]),
            u64::from(g),
        )
        .await
        .unwrap();
        main_commits.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        main_parent = cid;
    }

    // High-generation draft branch rooted at `main@465` (20 commits at gens 466..=485): Phase A
    // walks this first, spending visits on both `advance` (500..485) and the draft commits.
    let mut high_parent = main_commits[464].0.as_bytes().to_vec();
    let mut high_draft = Vec::with_capacity(20);
    for step in 1..=20u32 {
        let seq = 50_000 + step;
        let cid = make_commit_id_u32(seq);
        let chid = make_change_id_u32(seq);
        meta.put_commit(
            "dyn-imm-proj",
            &cid,
            &synthetic_proto_commit(&cid, &chid, vec![high_parent]),
            u64::from(465 + step),
        )
        .await
        .unwrap();
        high_draft.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        high_parent = cid;
    }

    // Low-generation draft branch rooted at `main@5` (10 commits at gens 6..=15): triggers a
    // second deep `advance` after `walk_visits` has already grown during Phase A.
    let mut low_parent = main_commits[4].0.as_bytes().to_vec();
    let mut low_draft = Vec::with_capacity(10);
    for step in 1..=10u32 {
        let seq = 60_000 + step;
        let cid = make_commit_id_u32(seq);
        let chid = make_change_id_u32(seq);
        meta.put_commit(
            "dyn-imm-proj",
            &cid,
            &synthetic_proto_commit(&cid, &chid, vec![low_parent]),
            u64::from(5 + step),
        )
        .await
        .unwrap();
        low_draft.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        low_parent = cid;
    }

    let idx = ServerIndex::with_project_id(
        store.clone(),
        "dyn-imm-repo".to_string(),
        "dyn-imm-proj".to_string(),
    );
    let main_tip = main_commits[499].0.clone();
    let high_tip = high_draft.last().unwrap().0.clone();
    let low_tip = low_draft.last().unwrap().0.clone();
    let heads = [main_tip.clone(), high_tip.clone(), low_tip.clone()];

    // 1a. Multi-step small-budget (`max_walk_commits = 100, max_commits = 32`): previously crashed
    //     with `IndexWalkBudgetExceeded` because static `imm_expand_limit` ignored live
    //     `walk_visits` spent by `high_draft`.
    let small_budget = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 100,
        max_total_walk_visits: 100,
        ..IndexWalkLimits::default()
    });
    with_index_walk_budget(small_budget.clone(), async {
        let cid_idx = ServerChangeIdIndex::with_max_commits_and_immutable_heads(
            idx.clone(),
            &heads,
            std::slice::from_ref(&main_tip),
            32,
        );
        assert!(matches!(
            cid_idx
                .resolve_prefix(&HexPrefix::from_id(&high_draft.last().unwrap().1))
                .await
                .expect("live headroom check must prevent IndexWalkBudgetExceeded"),
            PrefixResolution::SingleMatch(_)
        ));
        assert!(matches!(
            cid_idx
                .resolve_prefix(&HexPrefix::from_id(&low_draft.last().unwrap().1))
                .await
                .unwrap(),
            PrefixResolution::SingleMatch(_)
        ));
        assert_eq!(cid_idx.was_truncated(), Some(true));
    })
    .await;

    // 1b. `rem <= max_commits` tight ratio (`32/32`) with disjoint `immutable_heads` must return
    //     0 expansion headroom immediately and succeed cleanly via the 25% reserve.
    let disjoint_tip_b = make_commit_id_u32(70_001);
    meta.put_commit(
        "dyn-imm-proj",
        &disjoint_tip_b,
        &synthetic_proto_commit(&disjoint_tip_b, &make_change_id_u32(70_001), vec![root_b]),
        500,
    )
    .await
    .unwrap();
    let disjoint_tip = CommitId::from_bytes(&disjoint_tip_b);

    for imm_heads in [vec![main_tip.clone()], vec![disjoint_tip.clone()]] {
        let ratio_budget = IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 32,
            max_total_walk_visits: 32,
            ..IndexWalkLimits::default()
        });
        with_index_walk_budget(ratio_budget, async {
            let cid_idx = ServerChangeIdIndex::with_max_commits_and_immutable_heads(
                idx.clone(),
                &[main_tip.clone(), low_tip.clone()],
                &imm_heads,
                32,
            );
            assert!(matches!(
                cid_idx
                    .resolve_prefix(&HexPrefix::from_id(&low_draft.last().unwrap().1))
                    .await
                    .expect("rem <= max_commits must fall back immediately without budget crash"),
                PrefixResolution::SingleMatch(_)
            ));
            assert_eq!(cid_idx.was_truncated(), Some(true));
        })
        .await;
    }

    // 1c. Production default budget (`max_walk_commits = 4,096`, `max_total_walk_visits = 65,536`,
    //     `max_commits = 4,096`) on a 4,120-commit chain + un-rebased draft branch: `ImmStopState`
    //     uses its own per-walk `max_walk_commits` budget, hits the 4,096-commit
    //     `MAX_CHANGE_ID_INDEX_COMMITS` cap cleanly without `IndexWalkBudgetExceeded` or
    //     `budget_degraded`, and populates `change_id_cache`.
    let mut big_parent = main_commits[499].0.as_bytes().to_vec();
    for g in 501..=4_120u32 {
        let cid = make_commit_id_u32(g);
        let chid = make_change_id_u32(g);
        meta.put_commit(
            "dyn-imm-proj",
            &cid,
            &synthetic_proto_commit(&cid, &chid, vec![big_parent]),
            u64::from(g),
        )
        .await
        .unwrap();
        big_parent = cid;
    }
    let big_main_tip = CommitId::from_bytes(&big_parent);
    let default_budget = IndexWalkBudget::default();
    with_index_walk_budget(default_budget.clone(), async {
        let cid_idx = ServerChangeIdIndex::with_immutable_heads(
            idx.clone(),
            &[big_main_tip.clone(), low_tip.clone()],
            std::slice::from_ref(&big_main_tip),
        );
        assert!(matches!(
            cid_idx
                .resolve_prefix(&HexPrefix::from_id(&low_draft.last().unwrap().1))
                .await
                .expect("default 4,096/65,536 with_immutable_heads must not exceed walk budget"),
            PrefixResolution::SingleMatch(_)
        ));
        assert_eq!(cid_idx.was_truncated(), Some(true));
        assert!(default_budget.change_id_prefix_truncations() >= 1);
    })
    .await;
    assert_eq!(
        idx.change_id_cache().lock().unwrap().len(),
        1,
        "hitting MAX_CHANGE_ID_INDEX_COMMITS under IndexWalkBudget::default() must not mark budget_degraded or evict from change_id_cache"
    );
}

/// Verifies that `::immutable_heads`-only nodes stay outside `node_map` and never consume
/// `prefetch_ceiling` slots belonging to heads-reachable commits:
/// - Disjoint `immutable_heads` (500 commits) with a 20-commit reachable graph under
///   `prefetch_ceiling = 64` still indexes all 20 reachable commits with `truncated == false`.
/// - Multiple draft branches under `immutable_heads = [main@500]` with `prefetch_ceiling = 64`
///   index every mutable draft commit without starving drafts or re-fetching promoted `main`
///   nodes from storage during Phase B.
#[tokio::test]
async fn test_change_id_index_imm_only_nodes_do_not_consume_prefetch_ceiling() {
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
        .register_repo_in_project("imm-ceil-repo", Some("imm-ceil-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut main_parent = root_b.clone();
    let mut main_commits = Vec::with_capacity(500);
    for g in 1..=500u32 {
        let cid = make_commit_id_u32(g);
        let chid = make_change_id_u32(g);
        counting_meta
            .put_commit(
                "imm-ceil-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![main_parent]),
                u64::from(g),
            )
            .await
            .unwrap();
        main_commits.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        main_parent = cid;
    }

    // Disjoint 20-commit reachable branch off root (Case A: total reachable = 21 incl. root).
    let mut disjoint_parent = root_b.clone();
    let mut disjoint_branch = Vec::with_capacity(20);
    for step in 1..=20u32 {
        let seq = 80_000 + step;
        let cid = make_commit_id_u32(seq);
        let chid = make_change_id_u32(seq);
        counting_meta
            .put_commit(
                "imm-ceil-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![disjoint_parent]),
                u64::from(step),
            )
            .await
            .unwrap();
        disjoint_branch.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        disjoint_parent = cid;
    }

    // Two 15-commit mutable draft branches rooted at `main@5` (Case B).
    let build_draft = |base_seq: u32| {
        let counting_meta = counting_meta.clone();
        let base_parent = main_commits[4].0.as_bytes().to_vec();
        async move {
            let mut parent = base_parent;
            let mut out = Vec::with_capacity(15);
            for step in 1..=15u32 {
                let seq = base_seq + step;
                let cid = make_commit_id_u32(seq);
                let chid = make_change_id_u32(seq);
                counting_meta
                    .put_commit(
                        "imm-ceil-proj",
                        &cid,
                        &synthetic_proto_commit(&cid, &chid, vec![parent]),
                        u64::from(5 + step),
                    )
                    .await
                    .unwrap();
                out.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
                parent = cid;
            }
            out
        }
    };
    let draft_a = build_draft(81_000).await;
    let draft_b = build_draft(82_000).await;

    let idx = ServerIndex::with_project_id_and_cache_capacity(
        store,
        "imm-ceil-repo".to_string(),
        "imm-ceil-proj".to_string(),
        0,
    );
    let main_tip = main_commits[499].0.clone();

    // Case A: disjoint `immutable_heads = [main@500]` expands ~480 imm-only commits (exceeding
    // `prefetch_ceiling = 64`), yet all 20 commits on `disjoint_branch` (plus root) are indexed
    // with `was_truncated() == Some(false)`.
    let spacious_budget = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 2_000,
        max_total_walk_visits: 4_000,
        ..IndexWalkLimits::default()
    });
    with_index_walk_budget(spacious_budget, async {
        let disjoint_idx = ServerChangeIdIndex::with_max_commits_and_immutable_heads(
            idx.clone(),
            std::slice::from_ref(&disjoint_branch.last().unwrap().0),
            std::slice::from_ref(&main_tip),
            64,
        )
        .with_prefetch_ceiling(64);
        for (i, (expected_cid, ch)) in disjoint_branch.iter().enumerate() {
            assert!(
                matches!(
                    disjoint_idx
                        .resolve_prefix(&HexPrefix::from_id(ch))
                        .await
                        .unwrap(),
                    PrefixResolution::SingleMatch(ref t)
                        if t.visible_with_offsets().any(|(_, id)| id == expected_cid)
                ),
                "disjoint immutable_heads dropped reachable commit #{i}"
            );
        }
        assert_eq!(
            disjoint_idx.was_truncated(),
            Some(false),
            "21-commit reachable graph under max_commits=64 must not falsely truncate"
        );
    })
    .await;

    // Case B: two 15-commit draft branches under `immutable_heads = [main@500]` with
    // `max_commits = 64` and `prefetch_ceiling = 64`: all 30 mutable draft commits and the newest
    // 34 commits of `main` (`main@500..=467`) are indexed, and promoted `main` nodes are never
    // re-fetched from storage during Phase B (even with `commit_graph_cache_capacity = 0`).
    counting_meta.reset_commit_reads();
    let budget_b = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 2_000,
        max_total_walk_visits: 4_000,
        ..IndexWalkLimits::default()
    });
    with_index_walk_budget(budget_b, async {
        let drafts_idx = ServerChangeIdIndex::with_max_commits_and_immutable_heads(
            idx.clone(),
            &[
                main_tip.clone(),
                draft_a.last().unwrap().0.clone(),
                draft_b.last().unwrap().0.clone(),
            ],
            std::slice::from_ref(&main_tip),
            64,
        )
        .with_prefetch_ceiling(64);
        for (branch_name, commits) in [("draft_a", &draft_a), ("draft_b", &draft_b)] {
            for (i, (expected_cid, ch)) in commits.iter().enumerate() {
                assert!(
                    matches!(
                        drafts_idx
                            .resolve_prefix(&HexPrefix::from_id(ch))
                            .await
                            .unwrap(),
                        PrefixResolution::SingleMatch(ref t)
                            if t.visible_with_offsets().any(|(_, id)| id == expected_cid)
                    ),
                    "mutable commit {branch_name}[{i}] was starved by imm_only_nodes"
                );
            }
        }
        for &(pos, gen_num) in &[(499usize, 500u32), (466, 467)] {
            let (expected_cid, ch) = &main_commits[pos];
            assert!(
                matches!(
                    drafts_idx
                        .resolve_prefix(&HexPrefix::from_id(ch))
                        .await
                        .unwrap(),
                    PrefixResolution::SingleMatch(ref t)
                        if t.visible_with_offsets().any(|(_, id)| id == expected_cid)
                ),
                "main@{gen_num} must fill remaining 34 slots in Phase B"
            );
        }
        assert_eq!(drafts_idx.was_truncated(), Some(true));
    })
    .await;
    for (pos, (cid, _)) in main_commits.iter().enumerate().skip(466) {
        let gen_num = pos + 1;
        assert_eq!(
            counting_meta.commit_fetch_count(cid.as_bytes()),
            1,
            "promoted main@{gen_num} must be fetched once during immutable expansion and reused in Phase B"
        );
    }
}

/// Verifies that a tight-budget `with_immutable_heads` walk that degrades to the 25% reserve does
/// not populate `ServerIndex::change_id_cache` for a subsequent fresh-budget caller sharing the
/// same `ServerIndex`.
#[tokio::test]
async fn test_change_id_index_budget_degraded_imm_does_not_poison_cache() {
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
        .register_repo_in_project("cache-poison-repo", Some("cache-poison-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut main_parent = root_b;
    let mut main_commits = Vec::with_capacity(500);
    for g in 1..=500u32 {
        let cid = make_commit_id_u32(g);
        let chid = make_change_id_u32(g);
        counting_meta
            .put_commit(
                "cache-poison-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![main_parent]),
                u64::from(g),
            )
            .await
            .unwrap();
        main_commits.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        main_parent = cid;
    }

    // 12-commit draft branch rooted at `main@5`: deeper than 25% reserve (8) of `max_commits = 32`,
    // so `draft_commits[0]` only resolves when the exact `with_immutable_heads` stop-walk succeeds.
    let mut draft_parent = main_commits[4].0.as_bytes().to_vec();
    let mut draft_commits = Vec::with_capacity(12);
    for step in 1..=12u32 {
        let seq = 85_000 + step;
        let cid = make_commit_id_u32(seq);
        let chid = make_change_id_u32(seq);
        counting_meta
            .put_commit(
                "cache-poison-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![draft_parent]),
                u64::from(5 + step),
            )
            .await
            .unwrap();
        draft_commits.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        draft_parent = cid;
    }

    let idx = ServerIndex::with_project_id_and_cache_capacity(
        store,
        "cache-poison-repo".to_string(),
        "cache-poison-proj".to_string(),
        0,
    );
    let main_tip = main_commits[499].0.clone();
    let draft_tip = draft_commits[11].0.clone();
    let heads = [main_tip.clone(), draft_tip];

    // 1. Tight-budget call degrades to 25% reserve -> `draft_commits[0]` is NoMatch, and
    //    `change_id_cache` MUST remain empty.
    let tight_budget = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 100,
        max_total_walk_visits: 100,
        ..IndexWalkLimits::default()
    });
    with_index_walk_budget(tight_budget, async {
        let degraded = ServerChangeIdIndex::with_max_commits_and_immutable_heads(
            idx.clone(),
            &heads,
            std::slice::from_ref(&main_tip),
            32,
        )
        .with_cache_enabled(true);
        assert_eq!(
            degraded
                .resolve_prefix(&HexPrefix::from_id(&draft_commits[0].1))
                .await
                .unwrap(),
            PrefixResolution::NoMatch,
            "tight-budget fallback only indexes 25% reserve (8) of the 12-commit draft"
        );
    })
    .await;
    assert_eq!(
        idx.change_id_cache().lock().unwrap().len(),
        0,
        "budget-degraded with_immutable_heads build must NOT be inserted into change_id_cache"
    );

    // 2. Subsequent fresh-budget call sharing the same `ServerIndex` builds the exact stop-walk,
    //    resolves `draft_commits[0]` as SingleMatch, and populates `change_id_cache`.
    let fresh_budget = IndexWalkBudget::default();
    with_index_walk_budget(fresh_budget, async {
        let exact = ServerChangeIdIndex::with_max_commits_and_immutable_heads(
            idx.clone(),
            &heads,
            std::slice::from_ref(&main_tip),
            32,
        )
        .with_cache_enabled(true);
        assert!(
            matches!(
                exact
                    .resolve_prefix(&HexPrefix::from_id(&draft_commits[0].1))
                    .await
                    .unwrap(),
                PrefixResolution::SingleMatch(_)
            ),
            "fresh-budget caller must not be poisoned by prior tight-budget fallback"
        );
    })
    .await;
    assert_eq!(
        idx.change_id_cache().lock().unwrap().len(),
        1,
        "non-degraded exact build must populate change_id_cache"
    );

    // 3. Third call hits cache with 0 DB reads.
    counting_meta.reset_commit_reads();
    let hit_budget = IndexWalkBudget::default();
    with_index_walk_budget(hit_budget.clone(), async {
        let cached = ServerChangeIdIndex::with_max_commits_and_immutable_heads(
            idx.clone(),
            &heads,
            std::slice::from_ref(&main_tip),
            32,
        )
        .with_cache_enabled(true);
        assert!(matches!(
            cached
                .resolve_prefix(&HexPrefix::from_id(&draft_commits[0].1))
                .await
                .unwrap(),
            PrefixResolution::SingleMatch(_)
        ));
    })
    .await;
    assert_eq!(counting_meta.commit_reads(), 0);
    assert_eq!(hit_budget.change_id_prefix_truncations(), 1);
}

/// Verifies that when a tight-budget leader degrades `ImmStopState` mid-build on a shared
/// `ServerIndex`, concurrent fresh-budget waiters attached to the same `SharedBuild` cell (with
/// equal `prefetch_ceiling`) reject the degraded result and singleflight on a clean rebuild, while
/// a concurrent waiter sharing the leader's own tight budget reuses the degraded build without
/// walking the graph a second time.
#[tokio::test]
async fn test_change_id_index_concurrent_fresh_waiter_does_not_inherit_degraded_shared_build() {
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
        .register_repo_in_project("race-degrade-repo", Some("race-degrade-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut main_parent = root_b;
    let mut main_commits = Vec::with_capacity(500);
    for g in 1..=500u32 {
        let cid = make_commit_id_u32(g);
        let chid = make_change_id_u32(g);
        counting_meta
            .put_commit(
                "race-degrade-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![main_parent]),
                u64::from(g),
            )
            .await
            .unwrap();
        main_commits.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        main_parent = cid;
    }

    // 12-commit draft branch rooted at `main@5`: deeper than the 25% reserve (8) of
    // `max_commits = 32`, so `draft_commits[0]` only resolves when the exact `immutable_heads`
    // stop-walk succeeds without budget degradation.
    let mut draft_parent = main_commits[4].0.as_bytes().to_vec();
    let mut draft_commits = Vec::with_capacity(12);
    for step in 1..=12u32 {
        let seq = 86_000 + step;
        let cid = make_commit_id_u32(seq);
        let chid = make_change_id_u32(seq);
        counting_meta
            .put_commit(
                "race-degrade-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![draft_parent]),
                u64::from(5 + step),
            )
            .await
            .unwrap();
        draft_commits.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        draft_parent = cid;
    }

    let idx = ServerIndex::with_project_id_and_cache_capacity(
        store,
        "race-degrade-repo".to_string(),
        "race-degrade-proj".to_string(),
        0,
    );
    let main_tip = main_commits[499].0.clone();
    let draft_tip = draft_commits[11].0.clone();
    let heads = [main_tip.clone(), draft_tip];
    let mut sorted_heads = heads.to_vec();
    sorted_heads.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    let cache_key = (sorted_heads, Some(vec![main_tip.clone()]), 0u64);
    let draft_0_prefix = HexPrefix::from_id(&draft_commits[0].1);

    // All three budgets share identical `IndexWalkLimits` (same `prefetch_ceiling = 4_096`), but
    // `tight_budget` has already spent 900 of its 1,000 aggregate visits (100 remaining, enough
    // for one degraded walk of ~76 visits but not two).
    let shared_limits = IndexWalkLimits {
        max_walk_commits: MAX_CHANGE_ID_INDEX_COMMITS,
        max_total_walk_visits: 1_000,
        ..IndexWalkLimits::default()
    };
    let tight_budget = IndexWalkBudget::new(shared_limits);
    tight_budget.charge_total_visits(900).unwrap();
    let fresh_budget_1 = IndexWalkBudget::new(shared_limits);
    let fresh_budget_2 = IndexWalkBudget::new(shared_limits);

    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    counting_meta.set_batch_gate((entered_tx, release_rx));
    let (start_waiters_tx, _) = tokio::sync::watch::channel(false);

    let make_cid_idx = || {
        ServerChangeIdIndex::with_max_commits_and_immutable_heads(
            idx.clone(),
            &heads,
            std::slice::from_ref(&main_tip),
            32,
        )
        .with_cache_enabled(true)
    };

    let mut tight_sibling_rx = start_waiters_tx.subscribe();
    let mut fresh_1_rx = start_waiters_tx.subscribe();
    let mut fresh_2_rx = start_waiters_tx.subscribe();

    let leader_fut = with_index_walk_budget(tight_budget.clone(), async {
        let leader_idx = make_cid_idx();
        leader_idx.resolve_prefix(&draft_0_prefix).await
    });
    let tight_sibling_fut = async {
        tight_sibling_rx.wait_for(|&started| started).await.unwrap();
        with_index_walk_budget(tight_budget.clone(), async {
            let tight_sibling_idx = make_cid_idx();
            tight_sibling_idx.resolve_prefix(&draft_0_prefix).await
        })
        .await
    };
    let fresh_1_fut = async {
        fresh_1_rx.wait_for(|&started| started).await.unwrap();
        with_index_walk_budget(fresh_budget_1.clone(), async {
            let fresh_1_idx = make_cid_idx();
            fresh_1_idx.resolve_prefix(&draft_0_prefix).await
        })
        .await
    };
    let fresh_2_fut = async {
        fresh_2_rx.wait_for(|&started| started).await.unwrap();
        with_index_walk_budget(fresh_budget_2.clone(), async {
            let fresh_2_idx = make_cid_idx();
            fresh_2_idx.resolve_prefix(&draft_0_prefix).await
        })
        .await
    };
    let coordinator_fut = async {
        entered_rx.await.unwrap();
        start_waiters_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                // 1 ref in `change_id_cache` + 1 in `leader` + 3 in waiters = 5 strong refs.
                let count = idx
                    .change_id_cache()
                    .lock()
                    .unwrap()
                    .get(&cache_key)
                    .map(Arc::strong_count)
                    .unwrap_or(0);
                if count >= 5 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("all concurrent waiters must attach to the leader's in-flight SharedBuild");
        release_tx.send(()).unwrap();
    };

    let (leader_res, tight_sibling_res, fresh_1_res, fresh_2_res, ()) = tokio::join!(
        leader_fut,
        tight_sibling_fut,
        fresh_1_fut,
        fresh_2_fut,
        coordinator_fut,
    );

    assert_eq!(
        leader_res.unwrap(),
        PrefixResolution::NoMatch,
        "tight-budget leader should degrade to 25% reserve"
    );
    assert_eq!(
        tight_sibling_res.unwrap(),
        PrefixResolution::NoMatch,
        "same-budget concurrent waiter should reuse the leader's degraded build"
    );
    assert!(
        tight_budget.total_visits() <= 1_000,
        "same-budget sibling must not trigger a second walk under tight_budget (got {} visits)",
        tight_budget.total_visits()
    );

    let expected_cid = &draft_commits[0].0;
    for (label, res) in [("fresh_1", fresh_1_res), ("fresh_2", fresh_2_res)] {
        assert!(
            matches!(
                res.unwrap(),
                PrefixResolution::SingleMatch(ref t)
                    if t.visible_with_offsets().any(|(_, id)| id == expected_cid)
            ),
            "{label} must reject the leader's degraded build and resolve deep draft_commits[0]"
        );
    }
    assert_eq!(
        fresh_budget_1
            .total_visits()
            .min(fresh_budget_2.total_visits()),
        0,
        "concurrent fresh-budget waiters must singleflight onto one clean SharedBuild (visits: {}, {})",
        fresh_budget_1.total_visits(),
        fresh_budget_2.total_visits()
    );
    assert!(
        fresh_budget_1
            .total_visits()
            .max(fresh_budget_2.total_visits())
            > 0,
        "one fresh-budget waiter must perform the clean rebuild"
    );
    assert_eq!(
        idx.change_id_cache().lock().unwrap().len(),
        1,
        "clean rebuild by fresh-budget waiters must populate change_id_cache"
    );

    // Follow-up caller hits the cached clean build with 0 DB reads.
    counting_meta.reset_commit_reads();
    let followup_budget = IndexWalkBudget::new(shared_limits);
    with_index_walk_budget(followup_budget, async {
        let cached = make_cid_idx();
        assert!(matches!(
            cached.resolve_prefix(&draft_0_prefix).await.unwrap(),
            PrefixResolution::SingleMatch(ref t)
                if t.visible_with_offsets().any(|(_, id)| id == expected_cid)
        ));
    })
    .await;
    assert_eq!(counting_meta.commit_reads(), 0);
}

/// Verifies `IndexWalkBudget::change_id_prefix_truncations` increments ONLY on truncated
/// `ChangeIdIndex::resolve_prefix` (not `shortest_unique_prefix_len` or `divergent()`) and
/// propagates through `IndexWalkBudget::charge_from`.
#[tokio::test]
async fn test_index_walk_budget_change_id_prefix_truncations_counter_and_charge_from() {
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
        .register_repo_in_project("pfx-cnt-repo", Some("pfx-cnt-proj"), None)
        .await
        .unwrap();

    let mut parent = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut commits = Vec::with_capacity(40);
    for g in 1..=40u32 {
        let cid = make_commit_id_u32(g);
        let chid = make_change_id_u32(g);
        meta.put_commit(
            "pfx-cnt-proj",
            &cid,
            &synthetic_proto_commit(&cid, &chid, vec![parent]),
            u64::from(g),
        )
        .await
        .unwrap();
        commits.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        parent = cid;
    }

    let idx = ServerIndex::with_project_id(
        store,
        "pfx-cnt-repo".to_string(),
        "pfx-cnt-proj".to_string(),
    );
    let tip = commits.last().unwrap().0.clone();
    let tip_ch = commits.last().unwrap().1.clone();

    let child = IndexWalkBudget::default();
    with_index_walk_budget(child.clone(), async {
        let cid_idx =
            ServerChangeIdIndex::with_max_commits(idx.clone(), std::slice::from_ref(&tip), 16);

        // `shortest_unique_prefix_len` flags `change_id_truncated()` but NOT prefix truncations.
        let len = cid_idx.shortest_unique_prefix_len(&tip_ch).await.unwrap();
        assert!(len >= 12);
        assert!(child.change_id_truncated());
        assert_eq!(child.change_id_prefix_truncations(), 0);

        // `is_commit_divergent` also must NOT increment `change_id_prefix_truncations()`.
        assert!(
            !cid_idx
                .is_commit_divergent(&child, &tip, &tip_ch)
                .await
                .unwrap()
        );
        assert_eq!(child.change_id_prefix_truncations(), 0);

        // `resolve_prefix` on a truncated index increments `change_id_prefix_truncations()`.
        assert!(matches!(
            cid_idx
                .resolve_prefix(&HexPrefix::from_id(&tip_ch))
                .await
                .unwrap(),
            PrefixResolution::SingleMatch(_)
        ));
        assert_eq!(child.change_id_prefix_truncations(), 1);
    })
    .await;

    // `charge_from` propagates both `change_id_truncated` and `change_id_prefix_truncations`.
    let outer = IndexWalkBudget::default();
    assert!(!outer.change_id_truncated());
    assert_eq!(outer.change_id_prefix_truncations(), 0);
    outer.charge_from(&child).unwrap();
    assert!(outer.change_id_truncated());
    assert_eq!(outer.change_id_prefix_truncations(), 1);
}

/// Verifies that 2-parent merge fanout after `ImmStopState` expansion clamps main-walk fetches to
/// `remaining_total_headroom` under a tight aggregate budget (`max_total_walk_visits = 100,
/// max_commits = 32`), completing without `IndexWalkBudgetExceeded`, marking `truncated = true`,
/// and keeping budget-degraded builds out of `ServerIndex::change_id_cache`.
#[tokio::test]
async fn test_change_id_index_merge_fanout_after_imm_expansion_clamps_to_live_headroom() {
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
        .register_repo_in_project("merge-fanout-repo", Some("merge-fanout-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut main_parent = root_b.clone();
    let mut main_commits = Vec::with_capacity(500);
    for g in 1..=500u32 {
        let cid = make_commit_id_u32(g);
        let chid = make_change_id_u32(g);
        counting_meta
            .put_commit(
                "merge-fanout-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![main_parent]),
                u64::from(g),
            )
            .await
            .unwrap();
        main_commits.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        main_parent = cid;
    }

    // 30 two-parent merge commits stacked above `main@500` (gens 601..=630, strictly more than
    // one 64-generation Phase B band above `main@500`). Each merge introduces a unique
    // lower-generation side parent (gen 445) off root so Phase B pops one merge commit per band
    // and fetches 2 parents per visited commit before reaching `main@500`, while `side_k` stays
    // above `shallow_draft` (gen 441) so `ImmStopState::advance` in Case 2 never degrades.
    let mut merge_parent = main_commits[499].0.as_bytes().to_vec();
    let mut merges = Vec::with_capacity(30);
    for step in 1..=30u32 {
        let side_seq = 90_000 + step;
        let side_cid = make_commit_id_u32(side_seq);
        let side_chid = make_change_id_u32(side_seq);
        counting_meta
            .put_commit(
                "merge-fanout-proj",
                &side_cid,
                &synthetic_proto_commit(&side_cid, &side_chid, vec![root_b.clone()]),
                445,
            )
            .await
            .unwrap();

        let merge_seq = 91_000 + step;
        let merge_cid = make_commit_id_u32(merge_seq);
        let merge_chid = make_change_id_u32(merge_seq);
        counting_meta
            .put_commit(
                "merge-fanout-proj",
                &merge_cid,
                &synthetic_proto_commit(&merge_cid, &merge_chid, vec![merge_parent, side_cid]),
                u64::from(600 + step),
            )
            .await
            .unwrap();
        merges.push((
            CommitId::from_bytes(&merge_cid),
            ChangeId::from_bytes(&merge_chid),
        ));
        merge_parent = merge_cid;
    }

    // Deep draft commit off `main@420` forces `ImmStopState::advance` to spend its full 66-commit
    // expansion headroom before Phase B walks the 2-parent merge chain.
    let deep_draft_cid = make_commit_id_u32(92_001);
    let deep_draft_chid = make_change_id_u32(92_001);
    counting_meta
        .put_commit(
            "merge-fanout-proj",
            &deep_draft_cid,
            &synthetic_proto_commit(
                &deep_draft_cid,
                &deep_draft_chid,
                vec![main_commits[419].0.as_bytes().to_vec()],
            ),
            421,
        )
        .await
        .unwrap();

    // Shallower draft commit off `main@440` lets `ImmStopState::advance` finish within headroom
    // (leaving `budget_degraded == false`), while a legacy gen-0 marker commit switches Phase A to
    // the 25% reserve so Phase B's merge fanout is the sole trigger of live-headroom clamping.
    let legacy_parent_cid = make_commit_id_u32(92_002);
    let legacy_parent_chid = make_change_id_u32(92_002);
    counting_meta
        .put_commit(
            "merge-fanout-proj",
            &legacy_parent_cid,
            &synthetic_proto_commit(
                &legacy_parent_cid,
                &legacy_parent_chid,
                vec![main_commits[439].0.as_bytes().to_vec()],
            ),
            440,
        )
        .await
        .unwrap();
    counting_meta.set_generation_override(legacy_parent_cid.clone(), 0);

    let shallow_draft_cid = make_commit_id_u32(92_003);
    let shallow_draft_chid = make_change_id_u32(92_003);
    counting_meta
        .put_commit(
            "merge-fanout-proj",
            &shallow_draft_cid,
            &synthetic_proto_commit(
                &shallow_draft_cid,
                &shallow_draft_chid,
                vec![legacy_parent_cid],
            ),
            441,
        )
        .await
        .unwrap();

    let idx = ServerIndex::with_project_id_and_cache_capacity(
        store,
        "merge-fanout-repo".to_string(),
        "merge-fanout-proj".to_string(),
        0,
    );
    let main_tip = main_commits[499].0.clone();
    let merge_tip = merges.last().unwrap().0.clone();
    let merge_tip_ch = merges.last().unwrap().1.clone();

    // Case 1: tight budget where `ImmStopState::advance` consumes expansion headroom and Phase B's
    // 2-parent merge fanout then hits `remaining_total_headroom`.
    let tight_budget = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 100,
        max_total_walk_visits: 100,
        ..IndexWalkLimits::default()
    });
    with_index_walk_budget(tight_budget.clone(), async {
        let cid_idx = ServerChangeIdIndex::with_max_commits_and_immutable_heads(
            idx.clone(),
            &[
                main_tip.clone(),
                merge_tip.clone(),
                CommitId::from_bytes(&deep_draft_cid),
            ],
            std::slice::from_ref(&main_tip),
            32,
        )
        .with_cache_enabled(true);
        assert!(matches!(
            cid_idx
                .resolve_prefix(&HexPrefix::from_id(&merge_tip_ch))
                .await
                .expect("2-parent merge fanout after imm expansion must clamp to live headroom"),
            PrefixResolution::SingleMatch(_)
        ));
        assert_eq!(cid_idx.was_truncated(), Some(true));
    })
    .await;
    assert_eq!(tight_budget.total_visits(), 100);
    assert_eq!(
        idx.change_id_cache().lock().unwrap().len(),
        0,
        "live-headroom-clamped build must not enter change_id_cache"
    );

    // Case 2: `ImmStopState::advance` succeeds within headroom, then a legacy gen-0 commit drops
    // `stop_exact` without budget degradation; Phase B's 2-parent merge fanout is the sole live
    // headroom clamp and must still mark the build budget-degraded and truncated.
    let clamp_only_budget = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 100,
        max_total_walk_visits: 100,
        ..IndexWalkLimits::default()
    });
    with_index_walk_budget(clamp_only_budget.clone(), async {
        let cid_idx = ServerChangeIdIndex::with_max_commits_and_immutable_heads(
            idx.clone(),
            &[
                main_tip.clone(),
                merge_tip.clone(),
                CommitId::from_bytes(&shallow_draft_cid),
            ],
            std::slice::from_ref(&main_tip),
            32,
        )
        .with_cache_enabled(true);
        assert!(matches!(
            cid_idx
                .resolve_prefix(&HexPrefix::from_id(&merge_tip_ch))
                .await
                .expect("Phase B merge fanout must clamp cleanly without IndexWalkBudgetExceeded"),
            PrefixResolution::SingleMatch(_)
        ));
        assert_eq!(cid_idx.was_truncated(), Some(true));
    })
    .await;
    assert_eq!(clamp_only_budget.total_visits(), 100);
    assert_eq!(
        idx.change_id_cache().lock().unwrap().len(),
        0,
        "main-walk live-headroom clamp alone must keep budget-degraded build out of change_id_cache"
    );

    // Control for Case 2: the exact same heads with sufficient walk budget drop `stop_exact` on
    // the legacy gen-0 commit without budget degradation and populate `change_id_cache`.
    let spacious_budget = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 500,
        max_total_walk_visits: 500,
        ..IndexWalkLimits::default()
    });
    with_index_walk_budget(spacious_budget.clone(), async {
        let cid_idx = ServerChangeIdIndex::with_max_commits_and_immutable_heads(
            idx.clone(),
            &[
                main_tip.clone(),
                merge_tip.clone(),
                CommitId::from_bytes(&shallow_draft_cid),
            ],
            std::slice::from_ref(&main_tip),
            32,
        )
        .with_cache_enabled(true);
        assert!(matches!(
            cid_idx
                .resolve_prefix(&HexPrefix::from_id(&merge_tip_ch))
                .await
                .unwrap(),
            PrefixResolution::SingleMatch(_)
        ));
        assert_eq!(cid_idx.was_truncated(), Some(true));
    })
    .await;
    assert!(
        spacious_budget.total_visits() > 100,
        "unclamped merge fanout must require > 100 visits so the 100-visit tight cases genuinely exercise live-headroom clamping (got {})",
        spacious_budget.total_visits()
    );
    assert_eq!(
        idx.change_id_cache().lock().unwrap().len(),
        1,
        "non-budget-degraded build with legacy gen-0 fallback should populate change_id_cache"
    );
}

/// Regression test for default-budget `ServerChangeIdIndex::with_immutable_heads`:
/// With `IndexWalkBudget::default()` (`max_walk_commits = 4,096`, `max_total_walk_visits = 65,536`)
/// and an immutable head absent from `heads` at higher generation than a deep mutable draft branch
/// (1,100 commits > 25% reserve of 1,024), `ImmStopState` must get usable per-walk headroom, fetch
/// immutable parents, resolve the deepest draft commit, populate `ChangeIdIndexCache`, and serve
/// concurrent default-budget waiters from a single shared build without stampeding.
#[tokio::test]
async fn test_change_id_index_with_immutable_heads_default_budget_exact_stop_caches_and_singleflights()
 {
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
        .register_repo_in_project("def-imm-repo", Some("def-imm-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut main_parent = root_b;
    let mut main_commits = Vec::with_capacity(4_120);
    for g in 1..=4_120u32 {
        let cid = make_commit_id_u32(g);
        let chid = make_change_id_u32(g);
        counting_meta
            .put_commit(
                "def-imm-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![main_parent]),
                u64::from(g),
            )
            .await
            .unwrap();
        main_commits.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        main_parent = cid;
    }

    // 1,100-commit mutable draft branch rooted at `main@500` (gens 501..=1,600): deeper than the
    // 25% Phase A reserve (1,024) of `MAX_CHANGE_ID_INDEX_COMMITS = 4,096`, and far enough below
    // `main@4,115` that Phase B alone cannot reach `draft[0]` if `ImmStopState` falls back.
    let mut draft_parent = main_commits[499].0.as_bytes().to_vec();
    let mut draft_commits = Vec::with_capacity(1_100);
    for step in 1..=1_100u32 {
        let seq = 95_000 + step;
        let cid = make_commit_id_u32(seq);
        let chid = make_change_id_u32(seq);
        counting_meta
            .put_commit(
                "def-imm-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![draft_parent]),
                u64::from(500 + step),
            )
            .await
            .unwrap();
        draft_commits.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        draft_parent = cid;
    }

    let idx = ServerIndex::with_project_id_and_cache_capacity(
        store,
        "def-imm-repo".to_string(),
        "def-imm-proj".to_string(),
        0,
    );
    // `imm_tip` (`main@4,120`) is absent from `heads` (`main@4,115`, `draft_tip`) and sits above
    // both heads, forcing `ImmStopState::init` to fetch it and `ImmStopState::advance` to walk
    // immutable parents down to `main@500`.
    let main_head = main_commits[4_114].0.clone();
    let imm_tip = main_commits[4_119].0.clone();
    let draft_tip = draft_commits.last().unwrap().0.clone();
    let heads = [main_head.clone(), draft_tip];
    let mut sorted_heads = heads.to_vec();
    sorted_heads.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    let cache_key = (sorted_heads, Some(vec![imm_tip.clone()]), 0u64);
    let draft_0_prefix = HexPrefix::from_id(&draft_commits[0].1);

    let budget_1 = IndexWalkBudget::default();
    let budget_2 = IndexWalkBudget::default();
    let budget_3 = IndexWalkBudget::default();

    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    counting_meta.set_batch_gate((entered_tx, release_rx));
    let (start_waiters_tx, _) = tokio::sync::watch::channel(false);

    let make_cid_idx = || {
        ServerChangeIdIndex::with_immutable_heads(
            idx.clone(),
            &heads,
            std::slice::from_ref(&imm_tip),
        )
    };
    let mut waiter_2_rx = start_waiters_tx.subscribe();
    let mut waiter_3_rx = start_waiters_tx.subscribe();

    let fut_1 = with_index_walk_budget(budget_1.clone(), async {
        let cid_idx_1 = make_cid_idx();
        let res = cid_idx_1.resolve_prefix(&draft_0_prefix).await;
        (cid_idx_1, res)
    });
    let fut_2 = async {
        waiter_2_rx.wait_for(|&started| started).await.unwrap();
        with_index_walk_budget(budget_2.clone(), async {
            let cid_idx_2 = make_cid_idx();
            cid_idx_2.resolve_prefix(&draft_0_prefix).await
        })
        .await
    };
    let fut_3 = async {
        waiter_3_rx.wait_for(|&started| started).await.unwrap();
        with_index_walk_budget(budget_3.clone(), async {
            let cid_idx_3 = make_cid_idx();
            cid_idx_3.resolve_prefix(&draft_0_prefix).await
        })
        .await
    };
    let coordinator = async {
        entered_rx.await.unwrap();
        start_waiters_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                // 1 ref in `change_id_cache` + 3 concurrent callers = 4 strong refs.
                let count = idx
                    .change_id_cache()
                    .lock()
                    .unwrap()
                    .get(&cache_key)
                    .map(Arc::strong_count)
                    .unwrap_or(0);
                if count >= 4 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("concurrent default-budget callers must attach to one SharedBuild");
        release_tx.send(()).unwrap();
    };

    let ((cid_idx_1, res_1), res_2, res_3, ()) = tokio::join!(fut_1, fut_2, fut_3, coordinator);

    let expected_draft_0 = &draft_commits[0].0;
    for (label, res) in [
        ("caller_1", res_1),
        ("caller_2", res_2),
        ("caller_3", res_3),
    ] {
        assert!(
            matches!(
                res.unwrap(),
                PrefixResolution::SingleMatch(ref t)
                    if t.visible_with_offsets().any(|(_, id)| id == expected_draft_0)
            ),
            "{label} must resolve deep draft_commits[0] via exact stop-walk under default budget"
        );
    }
    assert_eq!(cid_idx_1.was_truncated(), Some(true));
    assert_eq!(
        cid_idx_1
            .resolve_prefix(&HexPrefix::from_id(&main_commits[499].1))
            .await
            .unwrap(),
        PrefixResolution::NoMatch,
        "immutable base main@500 must stop Phase A rather than displacing main@4115"
    );
    assert!(
        matches!(
            cid_idx_1
                .resolve_prefix(&HexPrefix::from_id(&main_commits[4_114].1))
                .await
                .unwrap(),
            PrefixResolution::SingleMatch(ref t)
                if t.visible_with_offsets().any(|(_, id)| id == &main_head)
        ),
        "main@4115 must be indexed in Phase B"
    );
    assert!(
        counting_meta.commit_fetch_count(imm_tip.as_bytes()) == 1
            && counting_meta.commit_fetch_count(main_commits[4_118].0.as_bytes()) == 1,
        "exact stop-walk must fetch extra immutable head and its immutable parents once"
    );

    let visit_counts = [
        budget_1.total_visits(),
        budget_2.total_visits(),
        budget_3.total_visits(),
    ];
    assert_eq!(
        visit_counts.iter().filter(|&&v| v > 0).count(),
        1,
        "concurrent default-budget callers must singleflight on one shared build without stampeding (visits: {visit_counts:?})"
    );
    assert_eq!(
        idx.change_id_cache().lock().unwrap().len(),
        1,
        "default-budget with_immutable_heads build must populate change_id_cache"
    );

    // Follow-up caller with a fresh default budget hits cache with 0 DB reads.
    counting_meta.reset_commit_reads();
    let followup_budget = IndexWalkBudget::default();
    with_index_walk_budget(followup_budget.clone(), async {
        let cached = make_cid_idx();
        assert!(matches!(
            cached.resolve_prefix(&draft_0_prefix).await.unwrap(),
            PrefixResolution::SingleMatch(ref t)
                if t.visible_with_offsets().any(|(_, id)| id == expected_draft_0)
        ));
    })
    .await;
    assert_eq!(counting_meta.commit_reads(), 0);
    assert_eq!(followup_budget.change_id_prefix_truncations(), 1);
}

/// Regression test verifying that a non-truncated build where `ImmStopState` degrades under a
/// tight walk budget still populates `ChangeIdIndexCache` (because all reachable commits were
/// indexed, so the resulting map is complete and identical to a full-budget build).
#[tokio::test]
async fn test_change_id_index_non_truncated_budget_degraded_imm_populates_cache() {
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
        .register_repo_in_project("nontrunc-deg-repo", Some("nontrunc-deg-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut main_parent = root_b;
    let mut main_commits = Vec::with_capacity(40);
    for g in 1..=40u32 {
        let cid = make_commit_id_u32(g);
        let chid = make_change_id_u32(g);
        counting_meta
            .put_commit(
                "nontrunc-deg-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![main_parent]),
                u64::from(g),
            )
            .await
            .unwrap();
        main_commits.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        main_parent = cid;
    }

    // 5-commit draft branch rooted at `main@5` (total reachable = 46 commits including root).
    let mut draft_parent = main_commits[4].0.as_bytes().to_vec();
    let mut draft_commits = Vec::with_capacity(5);
    for step in 1..=5u32 {
        let seq = 97_000 + step;
        let cid = make_commit_id_u32(seq);
        let chid = make_change_id_u32(seq);
        counting_meta
            .put_commit(
                "nontrunc-deg-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![draft_parent]),
                u64::from(5 + step),
            )
            .await
            .unwrap();
        draft_commits.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        draft_parent = cid;
    }

    let main_tip = main_commits[39].0.clone();
    let draft_tip = draft_commits[4].0.clone();
    let heads = [main_tip.clone(), draft_tip];

    // Case 1: production `with_immutable_heads` (`max_commits = 4,096`) under a tight budget
    // (`max_walk_commits = 60, max_total_walk_visits = 60`) degrades `ImmStopState::advance`
    // immediately (`agg == 0`), yet walks all 46 reachable commits (`truncated == false`) and
    // must populate `ChangeIdIndexCache`.
    let idx_1 = ServerIndex::with_project_id_and_cache_capacity(
        store.clone(),
        "nontrunc-deg-repo".to_string(),
        "nontrunc-deg-proj".to_string(),
        0,
    );
    let tight_budget_1 = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 60,
        max_total_walk_visits: 60,
        ..IndexWalkLimits::default()
    });
    with_index_walk_budget(tight_budget_1, async {
        let cid_idx = ServerChangeIdIndex::with_immutable_heads(
            idx_1.clone(),
            &heads,
            std::slice::from_ref(&main_tip),
        );
        for (expected_cid, ch) in [&draft_commits[0], &main_commits[0], &main_commits[39]] {
            assert!(matches!(
                cid_idx
                    .resolve_prefix(&HexPrefix::from_id(ch))
                    .await
                    .unwrap(),
                PrefixResolution::SingleMatch(ref t)
                    if t.visible_with_offsets().any(|(_, id)| id == expected_cid)
            ));
        }
        assert_eq!(cid_idx.was_truncated(), Some(false));
    })
    .await;
    assert_eq!(
        idx_1.change_id_cache().lock().unwrap().len(),
        1,
        "non-truncated build must populate change_id_cache even when ImmStopState degraded"
    );

    counting_meta.reset_commit_reads();
    with_index_walk_budget(IndexWalkBudget::default(), async {
        let cached = ServerChangeIdIndex::with_immutable_heads(
            idx_1.clone(),
            &heads,
            std::slice::from_ref(&main_tip),
        );
        assert!(matches!(
            cached
                .resolve_prefix(&HexPrefix::from_id(&draft_commits[0].1))
                .await
                .unwrap(),
            PrefixResolution::SingleMatch(_)
        ));
    })
    .await;
    assert_eq!(
        counting_meta.commit_reads(),
        0,
        "fresh-budget caller must hit cached complete build with 0 DB reads"
    );

    // Case 2: `ImmStopState::advance` expands part of `main` (6 commits) before hitting aggregate
    // headroom under `max_commits = 64, max_total_walk_visits = 70`, yet all 46 reachable commits
    // are indexed (`truncated == false`) and the complete build must populate `ChangeIdIndexCache`.
    let idx_2 = ServerIndex::with_project_id_and_cache_capacity(
        store,
        "nontrunc-deg-repo".to_string(),
        "nontrunc-deg-proj".to_string(),
        0,
    );
    let tight_budget_2 = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 70,
        max_total_walk_visits: 70,
        ..IndexWalkLimits::default()
    });
    with_index_walk_budget(tight_budget_2, async {
        let cid_idx = ServerChangeIdIndex::with_max_commits_and_immutable_heads(
            idx_2.clone(),
            &heads,
            std::slice::from_ref(&main_tip),
            64,
        )
        .with_cache_enabled(true);
        assert!(matches!(
            cid_idx
                .resolve_prefix(&HexPrefix::from_id(&draft_commits[0].1))
                .await
                .unwrap(),
            PrefixResolution::SingleMatch(_)
        ));
        assert_eq!(cid_idx.was_truncated(), Some(false));
    })
    .await;
    assert_eq!(
        idx_2.change_id_cache().lock().unwrap().len(),
        1,
        "non-truncated build after mid-walk ImmStopState degradation must populate change_id_cache"
    );
}

/// Regression test verifying that empty (`&[]`) and root-only (`&[ROOT_COMMIT_ID]`)
/// `immutable_heads` leave `stop_exact == false` so Phase A stays bounded by the 25% reserve and
/// Phase B indexes `main` in descending generation order instead of starving `main` via flat FIFO
/// BFS across 64 stale branches.
#[tokio::test]
async fn test_change_id_index_empty_or_root_only_immutable_heads_runs_phase_b() {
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
        .register_repo_in_project("empty-imm-repo", Some("empty-imm-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut main_parent = root_b.clone();
    let mut main_commits = Vec::with_capacity(500);
    for g in 1..=500u32 {
        let cid = make_commit_id_u32(g);
        let chid = make_change_id_u32(g);
        meta.put_commit(
            "empty-imm-proj",
            &cid,
            &synthetic_proto_commit(&cid, &chid, vec![main_parent]),
            u64::from(g),
        )
        .await
        .unwrap();
        main_commits.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        main_parent = cid;
    }

    let mut all_heads = vec![main_commits.last().unwrap().0.clone()];
    let mut stale_head_changes = Vec::with_capacity(64);
    let mut stale_depth9_changes = Vec::with_capacity(64);
    for branch in 0..64u32 {
        let mut prev = root_b.clone();
        for step in 1..=10u32 {
            let seq = 10_000 + branch * 100 + step;
            let cid = make_commit_id_u32(seq);
            let chid = make_change_id_u32(seq);
            meta.put_commit(
                "empty-imm-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![prev]),
                u64::from(step),
            )
            .await
            .unwrap();
            if step == 9 {
                stale_depth9_changes.push(ChangeId::from_bytes(&chid));
            }
            if step == 10 {
                all_heads.push(CommitId::from_bytes(&cid));
                stale_head_changes.push(ChangeId::from_bytes(&chid));
            }
            prev = cid;
        }
    }

    let idx = ServerIndex::with_project_id(
        store,
        "empty-imm-repo".to_string(),
        "empty-imm-proj".to_string(),
    );

    for (label, imm_heads) in [("empty", Vec::new()), ("root-only", vec![root_commit_id()])] {
        let cid_idx = ServerChangeIdIndex::with_max_commits_and_immutable_heads(
            idx.clone(),
            &all_heads,
            &imm_heads,
            80,
        );
        for &(idx_pos, expected_gen) in &[(499usize, 500u32), (459, 460), (439, 440)] {
            let (expected_cid, ch) = &main_commits[idx_pos];
            assert!(
                matches!(
                    cid_idx
                        .resolve_prefix(&HexPrefix::from_id(ch))
                        .await
                        .unwrap(),
                    PrefixResolution::SingleMatch(ref t)
                        if t.visible_with_offsets().any(|(_, id)| id == expected_cid)
                ),
                "{label} immutable_heads must run Phase B and index main@{expected_gen}"
            );
        }
        for stale_anc in [&stale_depth9_changes[0], &stale_depth9_changes[63]] {
            assert_eq!(
                cid_idx
                    .resolve_prefix(&HexPrefix::from_id(stale_anc))
                    .await
                    .unwrap(),
                PrefixResolution::NoMatch,
                "{label} immutable_heads must not starve main via flat FIFO BFS into stale gen-9 ancestors"
            );
        }
        let mut indexed_stale_heads = 0usize;
        for stale_ch in &stale_head_changes {
            if matches!(
                cid_idx
                    .resolve_prefix(&HexPrefix::from_id(stale_ch))
                    .await
                    .unwrap(),
                PrefixResolution::SingleMatch(_)
            ) {
                indexed_stale_heads += 1;
            }
        }
        assert_eq!(
            indexed_stale_heads, 19,
            "{label} immutable_heads must keep Phase A bounded to 25% reserve (main@500 + 19 stale heads)"
        );
        assert_eq!(cid_idx.was_truncated(), Some(true));
    }
}

/// Regression test verifying that under a tight per-walk budget (`max_walk_commits < max_commits`)
/// with spare aggregate headroom (`max_total_walk_visits = 10_000`), `with_immutable_heads` fails
/// closed with `IndexWalkBudgetExceeded::commit_visits(max_walk_commits)` even after
/// `ImmStopState` expands immutable ancestors (`imm.expanded > 0`), rather than clamping the main
/// walk to `max_walk_commits` and silently returning `truncated = true`:
/// 1. A 185-commit repo (`main@1..=100`, `draft@11..=95` off `main@10`) fails closed with
///    `IndexWalkBudgetExceeded::commit_visits(50)` once the main walk exceeds 50 commits.
/// 2. An 80-parent octopus merge draft commit fails closed with
///    `IndexWalkBudgetExceeded::commit_visits(50)` before reading any of its 80 parents from
///    storage.
#[tokio::test]
async fn test_change_id_index_with_immutable_heads_tight_per_walk_budget_fails_closed() {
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
        .register_repo_in_project("tight-per-walk-repo", Some("tight-per-walk-proj"), None)
        .await
        .unwrap();

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut main_parent = root_b.clone();
    let mut main_commits = Vec::with_capacity(100);
    for g in 1..=100u32 {
        let cid = make_commit_id_u32(g);
        let chid = make_change_id_u32(g);
        counting_meta
            .put_commit(
                "tight-per-walk-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![main_parent]),
                u64::from(g),
            )
            .await
            .unwrap();
        main_commits.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        main_parent = cid;
    }

    // 85-commit linear draft branch off `main@10` (gens 11..=95): total reachable = 185 commits.
    let mut draft_parent = main_commits[9].0.as_bytes().to_vec();
    let mut draft_commits = Vec::with_capacity(85);
    for step in 1..=85u32 {
        let seq = 20_000 + step;
        let cid = make_commit_id_u32(seq);
        let chid = make_change_id_u32(seq);
        counting_meta
            .put_commit(
                "tight-per-walk-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![draft_parent]),
                u64::from(10 + step),
            )
            .await
            .unwrap();
        draft_commits.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        draft_parent = cid;
    }

    // 80-parent octopus merge draft commit at gen 95 so `ImmStopState::advance` expands
    // `main@99..=95` (`imm.expanded > 0`) before Phase A attempts to fetch the 64-parent batch.
    let mut octopus_parents = Vec::with_capacity(80);
    for step in 1..=80u32 {
        let seq = 30_000 + step;
        let cid = make_commit_id_u32(seq);
        let chid = make_change_id_u32(seq);
        counting_meta
            .put_commit(
                "tight-per-walk-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![root_b.clone()]),
                1,
            )
            .await
            .unwrap();
        octopus_parents.push(cid);
    }
    let octopus_cid_b = make_commit_id_u32(31_000);
    let octopus_chid_b = make_change_id_u32(31_000);
    counting_meta
        .put_commit(
            "tight-per-walk-proj",
            &octopus_cid_b,
            &synthetic_proto_commit(&octopus_cid_b, &octopus_chid_b, octopus_parents.clone()),
            95,
        )
        .await
        .unwrap();
    let octopus_cid = CommitId::from_bytes(&octopus_cid_b);
    let octopus_chid = ChangeId::from_bytes(&octopus_chid_b);

    let main_tip = main_commits[99].0.clone();
    let draft_tip = draft_commits.last().unwrap().0.clone();

    // Case 1: linear draft branch (185 reachable commits) under `50 / 10_000` with default
    // `max_commits = 4_096`.
    let idx_1 = ServerIndex::with_project_id_and_cache_capacity(
        store.clone(),
        "tight-per-walk-repo".to_string(),
        "tight-per-walk-proj".to_string(),
        0,
    );
    let tight_budget_1 = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 50,
        max_total_walk_visits: 10_000,
        ..IndexWalkLimits::default()
    });
    counting_meta.reset_commit_reads();
    let err_1 = with_index_walk_budget(tight_budget_1.clone(), async {
        let cid_idx = ServerChangeIdIndex::with_immutable_heads(
            idx_1.clone(),
            &[main_tip.clone(), draft_tip.clone()],
            std::slice::from_ref(&main_tip),
        );
        let res = cid_idx
            .resolve_prefix(&HexPrefix::from_id(&draft_commits[0].1))
            .await;
        assert_eq!(cid_idx.was_truncated(), None);
        res
    })
    .await
    .expect_err("tight max_walk_commits with spare aggregate budget must fail closed");
    match err_1 {
        IndexError::Other(source) => {
            let exceeded = source
                .downcast_ref::<IndexWalkBudgetExceeded>()
                .unwrap_or_else(|| panic!("expected IndexWalkBudgetExceeded, got {source:?}"));
            assert_eq!(exceeded, &IndexWalkBudgetExceeded::commit_visits(50));
        }
        other => panic!("expected IndexError::Other, got {other:?}"),
    }
    assert!(
        counting_meta.commit_fetch_count(main_commits[98].0.as_bytes()) >= 1,
        "ImmStopState must have expanded main@99 (imm.expanded > 0) before the main walk hit max_walk_commits"
    );
    assert!(tight_budget_1.total_visits() < 10_000);
    assert!(!tight_budget_1.change_id_truncated());
    let mut sorted_heads_1 = vec![main_tip.clone(), draft_tip];
    sorted_heads_1.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    let cache_key_1 = (sorted_heads_1, Some(vec![main_tip.clone()]), 0u64);
    assert!(
        idx_1
            .change_id_cache()
            .lock()
            .unwrap()
            .get(&cache_key_1)
            .and_then(|cell| cell.get())
            .is_none(),
        "failed build must leave the shared OnceCell uninitialized"
    );

    // Case 2: 80-parent octopus merge draft commit under `50 / 10_000` fails closed with 0 parent
    // storage reads even after `ImmStopState` expands `main@99..=95`.
    let idx_2 = ServerIndex::with_project_id_and_cache_capacity(
        store,
        "tight-per-walk-repo".to_string(),
        "tight-per-walk-proj".to_string(),
        0,
    );
    let tight_budget_2 = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 50,
        max_total_walk_visits: 10_000,
        ..IndexWalkLimits::default()
    });
    counting_meta.reset_commit_reads();
    let err_2 = with_index_walk_budget(tight_budget_2.clone(), async {
        let cid_idx = ServerChangeIdIndex::with_immutable_heads(
            idx_2.clone(),
            &[main_tip.clone(), octopus_cid.clone()],
            std::slice::from_ref(&main_tip),
        );
        let res = cid_idx
            .resolve_prefix(&HexPrefix::from_id(&octopus_chid))
            .await;
        assert_eq!(cid_idx.was_truncated(), None);
        res
    })
    .await
    .expect_err("80-parent octopus merge under max_walk_commits=50 must fail closed");
    match err_2 {
        IndexError::Other(source) => {
            let exceeded = source
                .downcast_ref::<IndexWalkBudgetExceeded>()
                .unwrap_or_else(|| panic!("expected IndexWalkBudgetExceeded, got {source:?}"));
            assert_eq!(exceeded, &IndexWalkBudgetExceeded::commit_visits(50));
        }
        other => panic!("expected IndexError::Other, got {other:?}"),
    }
    assert!(
        counting_meta.commit_fetch_count(main_commits[98].0.as_bytes()) >= 1,
        "ImmStopState must have expanded main@99 (imm.expanded > 0) before the parent batch failed closed"
    );
    for (i, parent_cid) in octopus_parents.iter().enumerate() {
        assert_eq!(
            counting_meta.commit_fetch_count(parent_cid),
            0,
            "octopus parent #{i} must not be fetched from storage when batch exceeds max_walk_commits"
        );
    }
    assert!(tight_budget_2.total_visits() < 10_000);
    assert!(!tight_budget_2.change_id_truncated());
    let mut sorted_heads_2 = vec![main_tip.clone(), octopus_cid];
    sorted_heads_2.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    let cache_key_2 = (sorted_heads_2, Some(vec![main_tip]), 0u64);
    assert!(
        idx_2
            .change_id_cache()
            .lock()
            .unwrap()
            .get(&cache_key_2)
            .and_then(|cell| cell.get())
            .is_none(),
        "failed octopus build must leave the shared OnceCell uninitialized"
    );
}

/// Verifies `eval_latest_stream` reads cached `CommitGraphNode.committer_timestamp_millis` with
/// ZERO extra `get_commit` reads, matches `DefaultIndexStore` parity across ties, missing
/// committer/timestamp (`0i64`), and virtual `ROOT_COMMIT_ID`, and ranks uncommitted
/// `ServerMutableIndex::add_commit` overlay commits using their committer timestamp.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_latest_uses_cached_committer_timestamp_zero_extra_reads_and_parity() {
    use jj_server_common::backend::{Signature as ProtoSignature, Timestamp as ProtoTimestamp};

    let counting_meta = Arc::new(CountingMetadataStore::new());
    let store = Arc::new(CompositeStore::with_config(
        counting_meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            validate_dependencies: false,
            ..CompositeStoreConfig::default()
        },
    ));
    let proj = "latest-ts-proj";
    let repo = "latest-ts-repo";
    store.register_project(proj, None).await.unwrap();
    store
        .register_repo_in_project(repo, Some(proj), None)
        .await
        .unwrap();
    let jj_store = make_jj_store(&store, repo, proj);

    let root_id = root_commit_id();
    let mut chain_ids: Vec<CommitId> = Vec::with_capacity(105);
    let mut parent = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();

    // Build a 105-commit chain with varied timestamps, intentional ties, missing committer,
    // and missing timestamp (both canonicalized to 0).
    for i in 1u32..=105 {
        let cid_bytes = make_commit_id_u32(i);
        let ch_bytes = make_change_id_u32(i);
        let mut proto = synthetic_proto_commit(&cid_bytes, &ch_bytes, vec![parent.clone()]);
        proto.description = format!("commit {i}\n");
        proto.committer = match i {
            // Missing committer -> canonical 0.
            50 => None,
            // Present committer with missing timestamp -> canonical 0.
            51 => Some(ProtoSignature {
                name: "MissingTs".into(),
                email: "missing@example.com".into(),
                timestamp: None,
            }),
            // Tie timestamps on commits 20, 40, 60, 80, 100.
            20 | 40 | 60 | 80 | 100 => Some(ProtoSignature {
                name: "Tie".into(),
                email: "tie@example.com".into(),
                timestamp: Some(ProtoTimestamp {
                    millis_since_epoch: 500_000,
                    tz_offset: 0,
                }),
            }),
            // High timestamps scattered through the range.
            15 => Some(ProtoSignature {
                name: "High".into(),
                email: "high@example.com".into(),
                timestamp: Some(ProtoTimestamp {
                    millis_since_epoch: 900_000,
                    tz_offset: 0,
                }),
            }),
            77 => Some(ProtoSignature {
                name: "Higher".into(),
                email: "higher@example.com".into(),
                timestamp: Some(ProtoTimestamp {
                    millis_since_epoch: 950_000,
                    tz_offset: 0,
                }),
            }),
            // Negative timestamp so missing/root (0) sorts above it.
            10 => Some(ProtoSignature {
                name: "Negative".into(),
                email: "neg@example.com".into(),
                timestamp: Some(ProtoTimestamp {
                    millis_since_epoch: -1_000,
                    tz_offset: 0,
                }),
            }),
            _ => Some(ProtoSignature {
                name: "Normal".into(),
                email: "norm@example.com".into(),
                timestamp: Some(ProtoTimestamp {
                    millis_since_epoch: i64::from(i) * 1_000,
                    tz_offset: 0,
                }),
            }),
        };
        counting_meta
            .put_commit(proj, &cid_bytes, &proto, u64::from(i))
            .await
            .unwrap();
        chain_ids.push(CommitId::from_bytes(&cid_bytes));
        parent = cid_bytes;
    }

    let main_tip = chain_ids[104].clone();
    let main_minus_100 = chain_ids[4].clone();
    let range_expr = ResolvedExpression::Range {
        roots: Box::new(ResolvedExpression::Commits(vec![main_minus_100.clone()])),
        heads: Box::new(ResolvedExpression::Commits(vec![main_tip.clone()])),
        generation: GENERATION_RANGE_FULL,
        parents_range: PARENTS_RANGE_FULL,
    };
    let latest_10_expr = ResolvedExpression::Latest {
        candidates: Box::new(range_expr.clone()),
        count: 10,
    };

    // 1) Cold `latest(main~100..main, 10)` must perform ZERO single `get_commit` reads.
    let idx = ServerIndex::with_project_id(store.clone(), repo.to_string(), proj.to_string());
    counting_meta.reset_commit_reads();
    let got_cold = collect_revset_ids(
        idx.evaluate_revset(&latest_10_expr, &jj_store)
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(got_cold.len(), 10);
    assert_eq!(
        counting_meta.single_commit_reads(),
        0,
        "latest() must never issue serial get_commit reads"
    );

    // 2) Warm `latest(main~100..main, 10)` (graph nodes already cached) must perform ZERO DB reads!
    counting_meta.reset_commit_reads();
    let got_warm = collect_revset_ids(
        idx.evaluate_revset(&latest_10_expr, &jj_store)
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(got_warm, got_cold);
    assert_eq!(
        counting_meta.commit_reads(),
        0,
        "warm latest() must do 0 commit DB reads (got {})",
        counting_meta.commit_reads()
    );
    assert_eq!(counting_meta.batch_commit_reads(), 0);
    assert_eq!(counting_meta.single_commit_reads(), 0);

    // 3) Differential parity against DefaultIndexStore on main~100..main AND on root/missing/negative timestamps.
    let tmp = tempfile::tempdir().unwrap();
    let index_path = tmp.path().join("default-index");
    std::fs::create_dir_all(&index_path).unwrap();
    let default_loader = RepoLoader::new(
        test_user_settings(),
        Arc::clone(&jj_store),
        Arc::new(ServerWorkspaceStore),
        Arc::new(ServerOpStore::with_project_id(
            store.clone(),
            repo.to_string(),
            proj.to_string(),
        )),
        Arc::new(ServerOpHeadsStore::new(store.clone(), repo.to_string())),
        Arc::new(DefaultIndexStore::init(&index_path).unwrap()),
        Arc::new(ServerSubmoduleStore),
    );
    let default_repo = default_loader.load_at_head(None).await.unwrap();
    let mut default_mut = default_repo.readonly_index().start_modification();
    for cid in &chain_ids {
        let c = jj_store.get_commit_async(cid).await.unwrap();
        default_mut.add_commit(&c).await.unwrap();
    }
    let default_idx = default_mut.as_index();

    let expected_10 = collect_default_revset_ids(
        default_idx
            .evaluate_revset(&latest_10_expr, &jj_store)
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(
        got_warm, expected_10,
        "latest(main~100..main, 10) must match DefaultIndexStore exactly (including ties)"
    );

    // Missing committer (50), missing timestamp (51), root (0), and negative timestamp (10):
    // top-3 must select 51, 50, root (all timestamp 0) over commit 10 (-1000) in exact order.
    let edge_candidates = ResolvedExpression::Commits(vec![
        chain_ids[49].clone(), // 50: committer None -> 0
        chain_ids[50].clone(), // 51: timestamp None -> 0
        chain_ids[9].clone(),  // 10: -1000
        root_id.clone(),       // root: 0
    ]);
    let edge_latest = ResolvedExpression::Latest {
        candidates: Box::new(edge_candidates),
        count: 3,
    };
    let got_edge = collect_revset_ids(
        idx.evaluate_revset(&edge_latest, &jj_store)
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap();
    let expected_edge = collect_default_revset_ids(
        default_idx
            .evaluate_revset(&edge_latest, &jj_store)
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(got_edge, expected_edge);
    assert!(!got_edge.contains(&chain_ids[9]));
    assert!(got_edge.contains(&root_id));

    // 4) Uncommitted overlay commit added via ServerMutableIndex::add_commit caches its timestamp.
    let mut mut_idx = idx.start_modification();
    let overlay_id = CommitId::from_bytes(&make_commit_id_u32(999));
    let overlay_ch = ChangeId::from_bytes(&make_change_id_u32(999));
    let overlay_commit = JjCommit::new(
        Arc::clone(&jj_store),
        overlay_id.clone(),
        Arc::new(jj_lib::backend::Commit {
            parents: vec![main_tip.clone()],
            predecessors: vec![],
            root_tree: Merge::resolved(jj_store.empty_tree_id().clone()),
            conflict_labels: Merge::resolved(String::new()),
            change_id: overlay_ch,
            description: "overlay newest\n".into(),
            author: make_sig("Overlay", "overlay@example.com", 2_000_000),
            committer: make_sig("Overlay", "overlay@example.com", 2_000_000),
            secure_sig: None,
        }),
    );
    mut_idx.add_commit(&overlay_commit).await.unwrap();

    counting_meta.reset_commit_reads();
    let overlay_latest = ResolvedExpression::Latest {
        candidates: Box::new(ResolvedExpression::Ancestors {
            heads: Box::new(ResolvedExpression::Commits(vec![overlay_id.clone()])),
            generation: 0..5,
            parents_range: PARENTS_RANGE_FULL,
        }),
        count: 2,
    };
    let got_overlay = collect_revset_ids(
        mut_idx
            .as_index()
            .evaluate_revset(&overlay_latest, &jj_store)
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(got_overlay.len(), 2);
    assert_eq!(
        got_overlay[0], overlay_id,
        "overlay commit with newest committer_timestamp_millis must rank #1"
    );
    assert_eq!(counting_meta.commit_reads(), 0);
}

/// Verifies explicit upfront operator ceilings on `latest()`, `exactly()` (`HasSize`),
/// `fork_point()`, and `merge_point()` fail closed with typed `IndexWalkBudgetExceeded`
/// (with 0 DB reads on upfront checks) while permitting inputs at the exact ceiling.
#[tokio::test]
async fn test_revset_operator_ceilings_fail_closed_with_typed_budget_errors() {
    let counting_meta = Arc::new(CountingMetadataStore::new());
    let store = Arc::new(CompositeStore::with_config(
        counting_meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            validate_dependencies: false,
            ..CompositeStoreConfig::default()
        },
    ));
    let proj = "ceilings-proj";
    let repo = "ceilings-repo";
    store.register_project(proj, None).await.unwrap();
    store
        .register_repo_in_project(repo, Some(proj), None)
        .await
        .unwrap();
    let jj_store = make_jj_store(&store, repo, proj);

    let mut ids = Vec::new();
    let mut parent = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    for i in 1u32..=12 {
        let cid = make_commit_id_u32(i);
        let ch = make_change_id_u32(i);
        let proto = synthetic_proto_commit(&cid, &ch, vec![parent.clone()]);
        counting_meta
            .put_commit(proj, &cid, &proto, u64::from(i))
            .await
            .unwrap();
        ids.push(CommitId::from_bytes(&cid));
        parent = cid;
    }

    let limits = IndexWalkLimits {
        max_latest_count: 5,
        max_has_size_count: 5,
        max_fork_merge_point_inputs: 5,
        ..IndexWalkLimits::default()
    };
    let idx = ServerIndex::with_budget_and_project(
        store.clone(),
        repo.to_string(),
        proj.to_string(),
        IndexWalkBudget::new(limits),
    );
    let tip = ids.last().unwrap().clone();

    let assert_budget_kind = |err: RevsetEvaluationError,
                              expected_kind: IndexWalkBudgetKind,
                              expected_limit: usize| {
        match err {
            RevsetEvaluationError::Other(source) => {
                let exceeded = source
                    .downcast_ref::<IndexWalkBudgetExceeded>()
                    .unwrap_or_else(|| panic!("expected IndexWalkBudgetExceeded, got: {source}"));
                assert_eq!(exceeded.kind, expected_kind);
                assert_eq!(exceeded.limit, expected_limit);
            }
            other => panic!("expected RevsetEvaluationError::Other, got {other:?}"),
        }
    };

    // 1) `latest` count > max_latest_count fails upfront with 0 DB reads.
    counting_meta.reset_commit_reads();
    let err = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::Latest {
                candidates: Box::new(ResolvedExpression::Commits(vec![tip.clone()])),
                count: 6,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap_err();
    assert_budget_kind(err, IndexWalkBudgetKind::LatestCount, 5);
    assert_eq!(counting_meta.commit_reads(), 0);

    // 2) `exactly` (`HasSize`) count > max_has_size_count fails upfront with 0 DB reads.
    counting_meta.reset_commit_reads();
    let err = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::HasSize {
                candidates: Box::new(ResolvedExpression::Commits(vec![tip.clone()])),
                count: 6,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap_err();
    assert_budget_kind(err, IndexWalkBudgetKind::HasSizeCount, 5);
    assert_eq!(counting_meta.commit_reads(), 0);

    // 3) `fork_point` with Commits(6) fails upfront with 0 DB reads; Ancestors(12) fails with ForkPointInputs.
    counting_meta.reset_commit_reads();
    let err = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::ForkPoint(Box::new(ResolvedExpression::Commits(
                ids[..6].to_vec(),
            ))),
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap_err();
    assert_budget_kind(err, IndexWalkBudgetKind::ForkPointInputs, 5);
    assert_eq!(counting_meta.commit_reads(), 0);

    let err = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::ForkPoint(Box::new(ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![tip.clone()])),
                generation: GENERATION_RANGE_FULL,
                parents_range: PARENTS_RANGE_FULL,
            })),
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap_err();
    assert_budget_kind(err, IndexWalkBudgetKind::ForkPointInputs, 5);

    // 4) `merge_point` with Commits(6) fails upfront with 0 DB reads; Ancestors(12) fails with MergePointInputs.
    counting_meta.reset_commit_reads();
    let err = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::MergePoint {
                roots: Box::new(ResolvedExpression::Commits(ids[..6].to_vec())),
                visible_heads: Box::new(ResolvedExpression::Commits(vec![tip.clone()])),
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap_err();
    assert_budget_kind(err, IndexWalkBudgetKind::MergePointInputs, 5);
    assert_eq!(counting_meta.commit_reads(), 0);

    let err = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::MergePoint {
                roots: Box::new(ResolvedExpression::Ancestors {
                    heads: Box::new(ResolvedExpression::Commits(vec![tip.clone()])),
                    generation: GENERATION_RANGE_FULL,
                    parents_range: PARENTS_RANGE_FULL,
                }),
                visible_heads: Box::new(ResolvedExpression::Commits(vec![tip.clone()])),
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap_err();
    assert_budget_kind(err, IndexWalkBudgetKind::MergePointInputs, 5);

    // 5) Exact boundary `== 5` succeeds for every operator.
    let ok_latest = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::Latest {
                candidates: Box::new(ResolvedExpression::Commits(ids[..5].to_vec())),
                count: 5,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(ok_latest.len(), 5);

    let ok_size = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::HasSize {
                candidates: Box::new(ResolvedExpression::Commits(ids[..5].to_vec())),
                count: 5,
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(ok_size.len(), 5);

    let ok_fp = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::ForkPoint(Box::new(ResolvedExpression::Commits(
                ids[..5].to_vec(),
            ))),
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(ok_fp, vec![ids[0].clone()]);

    let ok_mp = collect_revset_ids(
        idx.evaluate_revset(
            &ResolvedExpression::MergePoint {
                roots: Box::new(ResolvedExpression::Commits(ids[..5].to_vec())),
                visible_heads: Box::new(ResolvedExpression::Commits(vec![tip])),
            },
            &jj_store,
        )
        .unwrap()
        .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(ok_mp, vec![ids[4].clone()]);
}

/// Verifies explicit budget passing across `tokio::spawn` and `LocalSet::spawn_local` boundaries:
/// `ServerChangeIdIndex`, `ServerRevset` (stream, `containing_fn`, `stream_graph`, `divergent()`),
/// and `ServerIndex::with_pinned_budget` all retain and charge the parent request's
/// `IndexWalkBudget` even after crossing a spawn boundary where `ACTIVE_INDEX_WALK_BUDGET` is unset.
#[tokio::test]
async fn test_explicit_budget_passing_across_tokio_spawn_and_local_set() {
    let meta = Arc::new(MemoryMetadataStore::new());
    let store = Arc::new(CompositeStore::with_config(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            validate_dependencies: false,
            ..CompositeStoreConfig::default()
        },
    ));
    let proj = "spawn-budget-proj";
    let repo = "spawn-budget-repo";
    store.register_project(proj, None).await.unwrap();
    store
        .register_repo_in_project(repo, Some(proj), None)
        .await
        .unwrap();
    let jj_store = make_jj_store(&store, repo, proj);

    let mut ids = Vec::new();
    let mut parent = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    for i in 1u32..=25 {
        let cid = make_commit_id_u32(i);
        let ch = make_change_id_u32(i);
        let proto = synthetic_proto_commit(&cid, &ch, vec![parent.clone()]);
        meta.put_commit(proj, &cid, &proto, u64::from(i))
            .await
            .unwrap();
        ids.push(CommitId::from_bytes(&cid));
        parent = cid;
    }

    // Shared cached index with generous embedded budget.
    let shared_idx =
        ServerIndex::with_project_id(store.clone(), repo.to_string(), proj.to_string());
    let tip = ids.last().unwrap().clone();
    let first_ch = ChangeId::from_bytes(&make_change_id_u32(1));

    // 1) Request-scoped `ServerChangeIdIndex` (created from `ServerIndex::with_pinned_budget` or
    //    `ServerChangeIdIndex::from_head_slice_with_budget`) moved into `tokio::spawn` (where
    //    `active_index_walk_budget()` is `None`) still charges `req_budget_a` and fails closed.
    let req_budget_a = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 5,
        max_total_walk_visits: 5,
        ..IndexWalkLimits::default()
    });
    let cid_idx = shared_idx
        .with_pinned_budget(req_budget_a.clone())
        .change_id_index(&mut std::iter::once(&tip))
        .unwrap();
    let first_ch_clone = first_ch.clone();
    let spawn_err = tokio::spawn(async move {
        assert!(
            active_index_walk_budget().is_none(),
            "spawned task must not inherit tokio::task_local!"
        );
        cid_idx
            .resolve_prefix(&HexPrefix::from_id(&first_ch_clone))
            .await
    })
    .await
    .unwrap()
    .unwrap_err();
    assert!(
        matches!(
            spawn_err,
            IndexError::Other(ref s)
                if matches!(
                    s.downcast_ref::<IndexWalkBudgetExceeded>(),
                    Some(IndexWalkBudgetExceeded {
                        kind: IndexWalkBudgetKind::CommitVisits,
                        limit: 5
                    })
                )
        ),
        "expected req_budget_a exhaustion across tokio::spawn, got {spawn_err:?}"
    );
    assert!(req_budget_a.total_visits() > 0);
    assert_eq!(
        shared_idx.walk_budget().total_visits(),
        0,
        "shared index embedded budget must remain untouched"
    );

    let req_budget_div = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 5,
        max_total_walk_visits: 5,
        ..IndexWalkLimits::default()
    });
    let div_cid_idx = ServerChangeIdIndex::from_head_slice_with_budget(
        shared_idx.clone(),
        std::slice::from_ref(&tip),
        req_budget_div.clone(),
    );
    let tip_for_div = tip.clone();
    let first_ch_for_div = first_ch.clone();
    let req_budget_div_spawn = req_budget_div.clone();
    let div_spawn_err = tokio::spawn(async move {
        assert!(active_index_walk_budget().is_none());
        div_cid_idx
            .is_commit_divergent(&req_budget_div_spawn, &tip_for_div, &first_ch_for_div)
            .await
    })
    .await
    .unwrap()
    .unwrap_err();
    assert!(
        matches!(
            div_spawn_err,
            IndexError::Other(ref s)
                if matches!(
                    s.downcast_ref::<IndexWalkBudgetExceeded>(),
                    Some(IndexWalkBudgetExceeded {
                        kind: IndexWalkBudgetKind::CommitVisits,
                        limit: 5
                    })
                )
        ),
        "expected from_head_slice_with_budget exhaustion across tokio::spawn, got {div_spawn_err:?}"
    );
    assert!(req_budget_div.total_visits() > 0);
    assert_eq!(shared_idx.walk_budget().total_visits(), 0);

    // 2) `ServerIndex::with_pinned_budget` preserves `req_budget_b` across `tokio::spawn` for `is_ancestor`.
    let req_budget_b = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 4,
        max_total_walk_visits: 4,
        ..IndexWalkLimits::default()
    });
    let pinned = shared_idx.with_pinned_budget(req_budget_b.clone());
    let first_id = ids[0].clone();
    let tip_clone = tip.clone();
    let anc_err = tokio::spawn(async move {
        assert!(active_index_walk_budget().is_none());
        pinned.is_ancestor(&first_id, &tip_clone).await
    })
    .await
    .unwrap()
    .unwrap_err();
    assert!(
        matches!(
            anc_err,
            IndexError::Other(ref s) if s.downcast_ref::<IndexWalkBudgetExceeded>().is_some()
        ),
        "expected pinned budget exhaustion across tokio::spawn, got {anc_err:?}"
    );
    assert!(req_budget_b.total_visits() > 0);
    assert_eq!(shared_idx.walk_budget().total_visits(), 0);

    // 3) `ServerRevset` created inside `with_index_walk_budget` and evaluated on a spawned local task
    //    (where `active_index_walk_budget()` is `None`) still charges `req_budget_c` on stream,
    //    `containing_fn`, `stream_graph`, and `latest` ceilings!
    let req_budget_c = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 50,
        max_total_walk_visits: 50,
        max_latest_count: 2,
        ..IndexWalkLimits::default()
    });
    let anc_expr = ResolvedExpression::Ancestors {
        heads: Box::new(ResolvedExpression::Commits(vec![tip.clone()])),
        generation: 0..6,
        parents_range: PARENTS_RANGE_FULL,
    };
    let latest_over_expr = ResolvedExpression::Latest {
        candidates: Box::new(anc_expr.clone()),
        count: 3,
    };
    let (rs_anc, rs_latest) = with_index_walk_budget(req_budget_c.clone(), async {
        (
            shared_idx.evaluate_revset(&anc_expr, &jj_store).unwrap(),
            shared_idx
                .evaluate_revset(&latest_over_expr, &jj_store)
                .unwrap(),
        )
    })
    .await;

    let local = tokio::task::LocalSet::new();
    let req_budget_c_check = req_budget_c.clone();
    let tip_for_local = tip.clone();
    local
        .run_until(async move {
            tokio::task::spawn_local(async move {
                assert!(active_index_walk_budget().is_none());
                let got = collect_revset_ids(rs_anc.as_ref()).await.unwrap();
                assert_eq!(got.len(), 6);
                let after_stream = req_budget_c_check.total_visits();
                assert!(after_stream >= 6);

                let contains_fn = rs_anc.containing_fn();
                assert!(contains_fn(&tip_for_local).await.unwrap());
                assert!(req_budget_c_check.total_visits() > after_stream);

                let graph_nodes: Vec<GraphNode<CommitId>> =
                    rs_anc.stream_graph().try_collect().await.unwrap();
                assert_eq!(graph_nodes.len(), 6);

                let ceiling_err = collect_revset_ids(rs_latest.as_ref()).await.unwrap_err();
                assert!(matches!(
                    ceiling_err,
                    RevsetEvaluationError::Other(ref s)
                        if matches!(
                            s.downcast_ref::<IndexWalkBudgetExceeded>(),
                            Some(IndexWalkBudgetExceeded {
                                kind: IndexWalkBudgetKind::LatestCount,
                                limit: 2
                            })
                        )
                ));
            })
            .await
            .unwrap();
        })
        .await;
    assert_eq!(
        shared_idx.walk_budget().total_visits(),
        0,
        "shared index embedded budget must never be charged by scoped ServerRevset"
    );
}

/// Verifies `ContainingHandle` O(1) fast paths for `ResolvedExpression::Commits(ids)` and
/// `ResolvedExpression::Ancestors { heads: Commits(head_ids), .. }`, including empty short-circuit,
/// generation fast-reject with zero ancestor walk DB reads, `ROOT_COMMIT_ID` gen 0, lazy prechecked
/// stream fallback without double-charging, and 1-hop inverted-parent regression safety.
#[tokio::test]
async fn test_containing_handle_fast_paths_commits_and_ancestors() {
    let counting_meta = Arc::new(CountingMetadataStore::new());
    let store = Arc::new(CompositeStore::with_config(
        counting_meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            validate_dependencies: false,
            ..CompositeStoreConfig::default()
        },
    ));
    let proj = "contain-fast-proj";
    let repo = "contain-fast-repo";
    store.register_project(proj, None).await.unwrap();
    store
        .register_repo_in_project(repo, Some(proj), None)
        .await
        .unwrap();
    let jj_store = make_jj_store(&store, repo, proj);

    let mut ids = Vec::new();
    let mut parent = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    for i in 1u32..=50 {
        let cid = make_commit_id_u32(i);
        let ch = make_change_id_u32(i);
        let proto = synthetic_proto_commit(&cid, &ch, vec![parent.clone()]);
        counting_meta
            .put_commit(proj, &cid, &proto, u64::from(i))
            .await
            .unwrap();
        ids.push(CommitId::from_bytes(&cid));
        parent = cid;
    }

    // 1) `Commits(ids)` O(1) fast path: validates once, serves hits/misses with 0 extra DB reads,
    //    still charges 1 aggregate visit per call, and caps oversized sets before querying DB.
    let budget = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 10,
        max_total_walk_visits: 100,
        ..IndexWalkLimits::default()
    });
    let idx = ServerIndex::with_budget_and_project(
        store.clone(),
        repo.to_string(),
        proj.to_string(),
        budget.clone(),
    );
    let commits_rs = idx
        .evaluate_revset(
            &ResolvedExpression::Commits(vec![ids[4].clone(), ids[9].clone(), ids[9].clone()]),
            &jj_store,
        )
        .unwrap();
    let contains = commits_rs.containing_fn();
    assert!(contains(&ids[4]).await.unwrap());
    let visits_after_first = budget.total_visits();
    counting_meta.reset_commit_reads();
    assert!(contains(&ids[9]).await.unwrap());
    assert!(!contains(&ids[49]).await.unwrap());
    assert!(
        !contains(&CommitId::from_bytes(&make_commit_id_u32(9999)))
            .await
            .unwrap()
    );
    assert_eq!(
        counting_meta.commit_reads(),
        0,
        "Commits(ids) containing_fn must serve subsequent lookups in O(1) with 0 DB reads"
    );
    assert_eq!(
        budget.total_visits(),
        visits_after_first + 3,
        "each O(1) contains() call must charge 1 aggregate visit"
    );

    // Oversized Commits(15) > max_walk_commits(10) fails closed with 0 DB reads.
    counting_meta.reset_commit_reads();
    let big_rs = idx
        .evaluate_revset(&ResolvedExpression::Commits(ids[..15].to_vec()), &jj_store)
        .unwrap();
    let big_err = big_rs.containing_fn()(&ids[0]).await.unwrap_err();
    assert!(matches!(
        big_err,
        RevsetEvaluationError::Other(ref s)
            if matches!(
                s.downcast_ref::<IndexWalkBudgetExceeded>(),
                Some(IndexWalkBudgetExceeded {
                    kind: IndexWalkBudgetKind::CommitVisits,
                    limit: 10
                })
            )
    ));
    assert_eq!(counting_meta.commit_reads(), 0);

    // Missing commit in Commits([missing]) surfaces corruption consistently with order_commit_ids.
    let missing_id = CommitId::from_bytes(&make_commit_id_u32(8888));
    let missing_rs = idx
        .evaluate_revset(&ResolvedExpression::Commits(vec![missing_id]), &jj_store)
        .unwrap();
    let missing_err = missing_rs.containing_fn()(&ids[0]).await.unwrap_err();
    assert!(
        matches!(
            missing_err,
            RevsetEvaluationError::Other(ref s)
                if matches!(s.downcast_ref::<StoreError>(), Some(StoreError::Corruption(_)))
        ),
        "expected missing commit Corruption, got {missing_err:?}"
    );

    // 2) `Ancestors { heads: Commits([]), .. }` and empty generation return Ok(false) with 0 DB reads.
    let fresh_idx = ServerIndex::with_project_id(store.clone(), repo.to_string(), proj.to_string());
    counting_meta.reset_commit_reads();
    let empty_heads_rs = fresh_idx
        .evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![])),
                generation: GENERATION_RANGE_FULL,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap();
    assert!(!empty_heads_rs.containing_fn()(&ids[0]).await.unwrap());
    let empty_gen_rs = fresh_idx
        .evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![ids[9].clone()])),
                generation: 2..2,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap();
    assert!(!empty_gen_rs.containing_fn()(&ids[9]).await.unwrap());
    assert_eq!(counting_meta.commit_reads(), 0);

    // 3) `Ancestors { heads: Commits([c10]), .. }`: fast-rejects c50 (gen 50 > 10) without walking c8..c1!
    let anc_idx = ServerIndex::with_project_id(store.clone(), repo.to_string(), proj.to_string());
    let c10 = ids[9].clone(); // gen 10
    let c9 = ids[8].clone(); // gen 9 (1-hop parent)
    let c8 = ids[7].clone(); // gen 8
    let c5 = ids[4].clone(); // gen 5
    let c50 = ids[49].clone(); // gen 50
    // Pre-warm only c10, c9, c8, c50 in L1 so any ancestor walk into c7..c1 shows up immediately.
    let _ = anc_idx
        .commit_nodes_batch_chunked(&[c10.clone(), c9.clone(), c8.clone(), c50.clone()])
        .await
        .unwrap();
    counting_meta.reset_commit_reads();
    let anc_rs = anc_idx
        .evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![c10.clone()])),
                generation: GENERATION_RANGE_FULL,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap();
    let anc_contains = anc_rs.containing_fn();
    assert!(!anc_contains(&c50).await.unwrap());
    assert_eq!(
        counting_meta.commit_reads(),
        0,
        "fast-rejecting gen 50 against head gen 10 must never step ancestor stream"
    );

    // `generation: 3..u64::MAX` on c10 (gen 10) fast-rejects c8 (8 + 3 = 11 > 10) with 0 DB reads!
    let anc_gen3_rs = anc_idx
        .evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![c10.clone()])),
                generation: 3..u64::MAX,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap();
    assert!(!anc_gen3_rs.containing_fn()(&c8).await.unwrap());
    assert_eq!(counting_meta.commit_reads(), 0);

    // Now querying c5 (gen 5 <= 10) lazily spins up the prechecked stream and finds c5!
    assert!(anc_contains(&c5).await.unwrap());
    assert!(counting_meta.commit_reads() > 0);

    // 4) `Ancestors { heads: Commits([ROOT_COMMIT_ID]), .. }`: fast-rejects c1 (gen 1 > 0), matches root!
    let root_id = root_commit_id();
    let root_anc_rs = anc_idx
        .evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![root_id.clone()])),
                generation: GENERATION_RANGE_FULL,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap();
    let root_contains = root_anc_rs.containing_fn();
    assert!(!root_contains(&ids[0]).await.unwrap());
    assert!(root_contains(&root_id).await.unwrap());

    // 5) 1-hop inverted-parent regression: `c_high(gen 20)` is parent of `c_low(gen 10)` ->
    //    `check_initial_first_hop_monotonic` disables fast-reject so `contains(c_high)` returns true!
    let inv_proj = "contain-inv-proj";
    let inv_repo = "contain-inv-repo";
    store.register_project(inv_proj, None).await.unwrap();
    store
        .register_repo_in_project(inv_repo, Some(inv_proj), None)
        .await
        .unwrap();
    let inv_jj_store = make_jj_store(&store, inv_repo, inv_proj);
    let c_high_b = make_commit_id_u32(701);
    let c_low_b = make_commit_id_u32(702);
    counting_meta
        .put_commit(
            inv_proj,
            &c_high_b,
            &synthetic_proto_commit(
                &c_high_b,
                &make_change_id_u32(701),
                vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            ),
            20,
        )
        .await
        .unwrap();
    counting_meta
        .put_commit(
            inv_proj,
            &c_low_b,
            &synthetic_proto_commit(&c_low_b, &make_change_id_u32(702), vec![c_high_b.clone()]),
            10,
        )
        .await
        .unwrap();
    let c_high = CommitId::from_bytes(&c_high_b);
    let c_low = CommitId::from_bytes(&c_low_b);
    let inv_idx =
        ServerIndex::with_project_id(store.clone(), inv_repo.to_string(), inv_proj.to_string());
    let inv_rs = inv_idx
        .evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![c_low])),
                generation: GENERATION_RANGE_FULL,
                parents_range: PARENTS_RANGE_FULL,
            },
            &inv_jj_store,
        )
        .unwrap();
    assert!(
        inv_rs.containing_fn()(&c_high).await.unwrap(),
        "1-hop inverted parent must disable fast-reject and still match ancestor"
    );
}

/// Verifies `ContainingHandle` (`::head`) and `AncestorsReady.upper_bound` in a repo containing
/// legacy `generation == 0` commits, persisted descendants (`CompositeStore::put_commit`),
/// finite-generation heads above a 1-hop legacy parent, and unpersisted mutable commits added on
/// top of legacy parents via `ServerMutableIndex::add_commit` (single-parent chains and merges):
/// none may falsely return `Ok(false)` via `upper_bound` for high-generation or legacy ancestors.
#[tokio::test]
async fn test_containing_handle_legacy_generation_zero_and_mutable_descendants() {
    let meta = Arc::new(MemoryMetadataStore::new());
    let store = Arc::new(CompositeStore::with_config(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            validate_dependencies: false,
            ..CompositeStoreConfig::default()
        },
    ));
    let proj = "contain-legacy-proj";
    let repo = "contain-legacy-repo";
    store.register_project(proj, None).await.unwrap();
    store
        .register_repo_in_project(repo, Some(proj), None)
        .await
        .unwrap();
    let jj_store = make_jj_store(&store, repo, proj);

    let root_b = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let root = root_commit_id();

    // Persisted graph:
    //   root(0) <- high_anc(20) <- legacy_base(0) <- legacy_mid(0)
    //                                             <- finite_over_legacy(5)
    //   root(0) <- finite_base(1) <- finite_head(2)
    //   root(0) <- unrelated_high(50)
    //   root(0) <- unrelated_legacy(0)
    let high_anc_b = make_commit_id_u32(1);
    let legacy_base_b = make_commit_id_u32(2);
    let legacy_mid_b = make_commit_id_u32(3);
    let finite_over_legacy_b = make_commit_id_u32(4);
    let finite_base_b = make_commit_id_u32(5);
    let finite_head_b = make_commit_id_u32(6);
    let unrelated_high_b = make_commit_id_u32(7);
    let unrelated_legacy_b = make_commit_id_u32(8);
    for (cid, ch_n, parents, generation) in [
        (&high_anc_b, 1u32, vec![root_b.clone()], 20u64),
        (&legacy_base_b, 2, vec![high_anc_b.clone()], 0),
        (&legacy_mid_b, 3, vec![legacy_base_b.clone()], 0),
        (&finite_over_legacy_b, 4, vec![legacy_base_b.clone()], 5),
        (&finite_base_b, 5, vec![root_b.clone()], 1),
        (&finite_head_b, 6, vec![finite_base_b.clone()], 2),
        (&unrelated_high_b, 7, vec![root_b.clone()], 50),
        (&unrelated_legacy_b, 8, vec![root_b], 0),
    ] {
        meta.put_commit(
            proj,
            cid,
            &synthetic_proto_commit(cid, &make_change_id_u32(ch_n), parents),
            generation,
        )
        .await
        .unwrap();
    }

    // Persisted commits written through `CompositeStore::put_commit` on top of legacy parents
    // must propagate `generation == 0` (both single-parent and merge with a finite parent).
    let persisted_legacy_desc_b = make_commit_id_u32(9);
    store
        .put_commit(
            repo,
            &persisted_legacy_desc_b,
            &synthetic_proto_commit(
                &persisted_legacy_desc_b,
                &make_change_id_u32(9),
                vec![legacy_mid_b.clone()],
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        meta.get_commit_generation(proj, &persisted_legacy_desc_b)
            .await
            .unwrap(),
        Some(0),
        "CompositeStore::put_commit must propagate generation == 0 from legacy parent"
    );

    let persisted_legacy_merge_b = make_commit_id_u32(10);
    store
        .put_commit(
            repo,
            &persisted_legacy_merge_b,
            &synthetic_proto_commit(
                &persisted_legacy_merge_b,
                &make_change_id_u32(10),
                vec![finite_head_b.clone(), legacy_mid_b.clone()],
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        meta.get_commit_generation(proj, &persisted_legacy_merge_b)
            .await
            .unwrap(),
        Some(0),
        "CompositeStore::put_commit must propagate generation == 0 across merge parents"
    );

    let high_anc = CommitId::from_bytes(&high_anc_b);
    let legacy_base = CommitId::from_bytes(&legacy_base_b);
    let legacy_mid = CommitId::from_bytes(&legacy_mid_b);
    let finite_over_legacy = CommitId::from_bytes(&finite_over_legacy_b);
    let finite_base = CommitId::from_bytes(&finite_base_b);
    let finite_head = CommitId::from_bytes(&finite_head_b);
    let unrelated_high = CommitId::from_bytes(&unrelated_high_b);
    let unrelated_legacy = CommitId::from_bytes(&unrelated_legacy_b);
    let persisted_legacy_desc = CommitId::from_bytes(&persisted_legacy_desc_b);
    let persisted_legacy_merge = CommitId::from_bytes(&persisted_legacy_merge_b);

    // Add unpersisted mutable commits on top of legacy and finite parents via
    // `ServerMutableIndex::add_commit`.
    let base_idx = ServerIndex::with_project_id(store.clone(), repo.to_string(), proj.to_string());
    let mut mut_idx = ServerMutableIndex::from_readonly(&base_idx);

    let mut_on_legacy = CommitId::from_bytes(&make_commit_id_u32(11));
    let mut_chained = CommitId::from_bytes(&make_commit_id_u32(12));
    let mut_merge = CommitId::from_bytes(&make_commit_id_u32(13));
    let mut_finite = CommitId::from_bytes(&make_commit_id_u32(14));
    for (cid, ch_n, parents, desc) in [
        (
            &mut_on_legacy,
            11u32,
            vec![legacy_mid.clone()],
            "mutable on legacy\n",
        ),
        (
            &mut_chained,
            12,
            vec![mut_on_legacy.clone()],
            "chained mutable on legacy\n",
        ),
        (
            &mut_merge,
            13,
            vec![finite_head.clone(), legacy_mid.clone()],
            "mutable merge with legacy\n",
        ),
        (
            &mut_finite,
            14,
            vec![finite_head.clone()],
            "mutable on finite\n",
        ),
    ] {
        mut_idx
            .add_commit(&make_fake_commit(
                &jj_store,
                cid.clone(),
                ChangeId::from_bytes(&make_change_id_u32(ch_n)),
                parents,
                desc.to_string(),
            ))
            .await
            .unwrap();
    }
    let snap = mut_idx.snapshot();
    assert_eq!(
        snap.commit_node(&mut_on_legacy).await.unwrap().generation,
        0
    );
    assert_eq!(snap.commit_node(&mut_chained).await.unwrap().generation, 0);
    assert_eq!(snap.commit_node(&mut_merge).await.unwrap().generation, 0);
    assert_eq!(snap.commit_node(&mut_finite).await.unwrap().generation, 3);

    let anc_expr =
        |heads: Vec<CommitId>, generation: std::ops::Range<u64>| ResolvedExpression::Ancestors {
            heads: Box::new(ResolvedExpression::Commits(heads)),
            generation,
            parents_range: PARENTS_RANGE_FULL,
        };

    // 1) Legacy `generation == 0` head and persisted descendants: `upper_bound` must be disabled
    //    so `high_anc` (gen 20) is never falsely rejected.
    for (label, head) in [
        ("::legacy_mid", legacy_mid.clone()),
        ("::persisted_legacy_desc", persisted_legacy_desc.clone()),
        ("::persisted_legacy_merge", persisted_legacy_merge.clone()),
    ] {
        let rs = base_idx
            .evaluate_revset(
                &anc_expr(vec![head.clone()], GENERATION_RANGE_FULL),
                &jj_store,
            )
            .unwrap();
        let contains = rs.containing_fn();
        assert!(
            contains(&high_anc).await.unwrap(),
            "{label} must contain high-generation ancestor behind legacy gen-0 commits"
        );
        assert!(
            contains(&legacy_base).await.unwrap(),
            "{label} -> legacy_base"
        );
        assert!(
            contains(&legacy_mid).await.unwrap(),
            "{label} -> legacy_mid"
        );
        assert!(contains(&head).await.unwrap(), "{label} -> self");
        assert!(contains(&root).await.unwrap(), "{label} -> root");
        assert!(
            !contains(&unrelated_high).await.unwrap(),
            "{label} must not contain unrelated high-gen commit"
        );
        assert!(
            !contains(&unrelated_legacy).await.unwrap(),
            "{label} must not contain unrelated legacy gen-0 commit"
        );
    }

    // 2) Finite head (gen 5) whose 1-hop parent is legacy `generation == 0`: 1-hop monotonicity
    //    check disables `upper_bound` for both full and non-zero `generation.start` ranges.
    let fol_rs = base_idx
        .evaluate_revset(
            &anc_expr(vec![finite_over_legacy.clone()], GENERATION_RANGE_FULL),
            &jj_store,
        )
        .unwrap();
    let fol_contains = fol_rs.containing_fn();
    assert!(
        fol_contains(&high_anc).await.unwrap(),
        "::finite_over_legacy (gen 5) must contain high_anc (gen 20) via 1-hop legacy parent"
    );
    assert!(fol_contains(&legacy_base).await.unwrap());
    assert!(fol_contains(&finite_over_legacy).await.unwrap());
    assert!(!fol_contains(&unrelated_high).await.unwrap());

    let fol_parents_rs = base_idx
        .evaluate_revset(
            &anc_expr(vec![finite_over_legacy.clone()], 1..u64::MAX),
            &jj_store,
        )
        .unwrap();
    let fol_parents_contains = fol_parents_rs.containing_fn();
    assert!(!fol_parents_contains(&finite_over_legacy).await.unwrap());
    assert!(fol_parents_contains(&legacy_base).await.unwrap());
    assert!(fol_parents_contains(&high_anc).await.unwrap());

    // 3) Mutable commits added via `ServerMutableIndex::add_commit` on top of legacy parents
    //    (both single-parent chains and merges with finite parents), evaluated through
    //    `ServerMutableIndex` and its frozen `ReadonlyIndex`.
    let mut_chained_rs = mut_idx
        .evaluate_revset(
            &anc_expr(vec![mut_chained.clone()], GENERATION_RANGE_FULL),
            &jj_store,
        )
        .unwrap();
    let mut_chained_contains = mut_chained_rs.containing_fn();
    assert!(
        mut_chained_contains(&high_anc).await.unwrap(),
        "::mut_chained must not falsely reject high_anc (gen 20) via upper_bound"
    );
    assert!(mut_chained_contains(&legacy_base).await.unwrap());
    assert!(mut_chained_contains(&legacy_mid).await.unwrap());
    assert!(mut_chained_contains(&mut_on_legacy).await.unwrap());
    assert!(mut_chained_contains(&mut_chained).await.unwrap());
    assert!(mut_chained_contains(&root).await.unwrap());
    assert!(!mut_chained_contains(&unrelated_high).await.unwrap());
    assert!(!mut_chained_contains(&unrelated_legacy).await.unwrap());
    assert!(!mut_chained_contains(&mut_finite).await.unwrap());

    let mut_chained_parents_rs = mut_idx
        .evaluate_revset(&anc_expr(vec![mut_chained.clone()], 1..u64::MAX), &jj_store)
        .unwrap();
    let mut_chained_parents_contains = mut_chained_parents_rs.containing_fn();
    assert!(!mut_chained_parents_contains(&mut_chained).await.unwrap());
    assert!(mut_chained_parents_contains(&mut_on_legacy).await.unwrap());
    assert!(mut_chained_parents_contains(&legacy_mid).await.unwrap());
    assert!(mut_chained_parents_contains(&high_anc).await.unwrap());

    let ro_with_overlay = mut_idx.into_readonly().unwrap();

    let mut_merge_rs = ro_with_overlay
        .evaluate_revset(
            &anc_expr(vec![mut_merge.clone()], GENERATION_RANGE_FULL),
            &jj_store,
        )
        .unwrap();
    let mut_merge_contains = mut_merge_rs.containing_fn();
    assert!(
        mut_merge_contains(&high_anc).await.unwrap(),
        "::mut_merge must not falsely reject high_anc (gen 20) behind legacy merge parent"
    );
    assert!(mut_merge_contains(&finite_head).await.unwrap());
    assert!(mut_merge_contains(&finite_base).await.unwrap());
    assert!(mut_merge_contains(&legacy_mid).await.unwrap());
    assert!(mut_merge_contains(&mut_merge).await.unwrap());
    assert!(!mut_merge_contains(&unrelated_high).await.unwrap());
    assert!(!mut_merge_contains(&mut_finite).await.unwrap());

    // 4) Mixed heads `::(mut_finite | mut_on_legacy)`: one legacy-descended head disables
    //    `upper_bound` for the entire ancestor set so `high_anc` (gen 20 > gen 3) still matches.
    let mixed_rs = ro_with_overlay
        .evaluate_revset(
            &anc_expr(
                vec![mut_finite.clone(), mut_on_legacy.clone()],
                GENERATION_RANGE_FULL,
            ),
            &jj_store,
        )
        .unwrap();
    let mixed_contains = mixed_rs.containing_fn();
    assert!(
        mixed_contains(&high_anc).await.unwrap(),
        "::(mut_finite | mut_on_legacy) must disable upper_bound and match high_anc (gen 20)"
    );
    assert!(mixed_contains(&mut_finite).await.unwrap());
    assert!(mixed_contains(&finite_head).await.unwrap());
    assert!(mixed_contains(&legacy_base).await.unwrap());
    assert!(!mixed_contains(&unrelated_high).await.unwrap());
    assert!(!mixed_contains(&unrelated_legacy).await.unwrap());

    // 5) Purely finite mutable head `::mut_finite` (gen 3) still rejects high-gen and legacy
    //    non-ancestors cleanly while matching its own finite ancestors.
    let finite_rs = ro_with_overlay
        .evaluate_revset(
            &anc_expr(vec![mut_finite.clone()], GENERATION_RANGE_FULL),
            &jj_store,
        )
        .unwrap();
    let finite_contains = finite_rs.containing_fn();
    assert!(!finite_contains(&unrelated_high).await.unwrap());
    assert!(!finite_contains(&legacy_base).await.unwrap());
    assert!(!finite_contains(&mut_on_legacy).await.unwrap());
    assert!(finite_contains(&finite_base).await.unwrap());
    assert!(finite_contains(&mut_finite).await.unwrap());
}

/// Verifies adaptive batched commit-proto prefetch (`1 -> 4 -> 16 -> 64`, reset to `1` on match)
/// and per-commit reuse in `eval_filter_within_stream`, lazy candidate & batch error surfacing,
/// overlay commit isolation (never leaking to L2 `SharedCommitGraphCache`), and `signed()`
/// preserving `JjStore` cached `secure_sig` even inside compound predicates.
#[tokio::test]
async fn test_filter_within_adaptive_batch_prefetch_reuse_lazy_errors_and_signed() {
    use jj_server_common::backend::Signature as ProtoSignature;

    let counting_meta = Arc::new(CountingMetadataStore::new());
    let store = Arc::new(CompositeStore::with_config(
        counting_meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            validate_dependencies: false,
            ..CompositeStoreConfig::default()
        },
    ));
    let proj = "filter-batch-proj";
    let repo = "filter-batch-repo";
    store.register_project(proj, None).await.unwrap();
    store
        .register_repo_in_project(repo, Some(proj), None)
        .await
        .unwrap();

    let mut ids = Vec::with_capacity(192);
    let mut parent = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    for i in 1u32..=192 {
        let cid = make_commit_id_u32(i);
        let ch = make_change_id_u32(i);
        let mut proto = synthetic_proto_commit(&cid, &ch, vec![parent.clone()]);
        if i == 1 {
            proto.description = "fix: oldest matching commit\n".into();
            proto.author = Some(ProtoSignature {
                name: "alice".into(),
                email: "alice@example.com".into(),
                timestamp: None,
            });
        } else {
            proto.description = format!("chore: commit {i}\n");
            proto.author = Some(ProtoSignature {
                name: "bob".into(),
                email: "bob@example.com".into(),
                timestamp: None,
            });
        }
        counting_meta
            .put_commit(proj, &cid, &proto, u64::from(i))
            .await
            .unwrap();
        ids.push(CommitId::from_bytes(&cid));
        parent = cid;
    }

    let tip = ids[191].clone();
    let oldest = ids[0].clone();
    let compound_pred = ResolvedPredicateExpression::Intersection(
        Box::new(ResolvedPredicateExpression::Filter(
            RevsetFilterPredicate::AuthorName(StringExpression::pattern(StringPattern::substring(
                "alice",
            ))),
        )),
        Box::new(ResolvedPredicateExpression::Filter(
            RevsetFilterPredicate::Description(StringExpression::pattern(
                StringPattern::substring("fix"),
            )),
        )),
    );

    // 1) 192-commit scan where only oldest matches `author("alice") & description("fix")`:
    //    warm L1 graph nodes first so we measure ONLY predicate commit-proto reads!
    let idx = ServerIndex::with_project_id(store.clone(), repo.to_string(), proj.to_string());
    let _ = idx.commit_nodes_batch_chunked(&ids).await.unwrap();
    let jj_store_cold = make_jj_store(&store, repo, proj);
    counting_meta.reset_commit_reads();

    let scan_expr = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Range {
            roots: Box::new(ResolvedExpression::Commits(vec![root_commit_id()])),
            heads: Box::new(ResolvedExpression::Commits(vec![tip.clone()])),
            generation: GENERATION_RANGE_FULL,
            parents_range: PARENTS_RANGE_FULL,
        }),
        predicate: compound_pred.clone(),
    };
    let matches = collect_revset_ids(
        idx.evaluate_revset(&scan_expr, &jj_store_cold)
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(matches, vec![oldest.clone()]);
    let total_rpcs = counting_meta.single_commit_reads() + counting_meta.batch_commit_reads();
    assert!(
        total_rpcs <= 10,
        "adaptive batching (1->4->16->64) over 192 commits should issue <= 10 DB RPCs, got {total_rpcs} (single={}, batch={})",
        counting_meta.single_commit_reads(),
        counting_meta.batch_commit_reads()
    );
    assert_eq!(
        counting_meta.max_batch_size(),
        64,
        "adaptive batching must ramp up to 64-commit batches"
    );

    // 2) `take(1)` when candidate #1 matches must fetch ONLY 1 commit (0 over-fetch, reused across compound pred).
    let jj_store_take1 = make_jj_store(&store, repo, proj);
    let take1_expr = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Range {
            roots: Box::new(ResolvedExpression::Commits(vec![root_commit_id()])),
            heads: Box::new(ResolvedExpression::Commits(vec![tip.clone()])),
            generation: GENERATION_RANGE_FULL,
            parents_range: PARENTS_RANGE_FULL,
        }),
        predicate: ResolvedPredicateExpression::Intersection(
            Box::new(ResolvedPredicateExpression::Filter(
                RevsetFilterPredicate::AuthorName(StringExpression::pattern(
                    StringPattern::substring("bob"),
                )),
            )),
            Box::new(ResolvedPredicateExpression::Filter(
                RevsetFilterPredicate::Description(StringExpression::pattern(
                    StringPattern::substring("chore"),
                )),
            )),
        ),
    };
    counting_meta.reset_commit_reads();
    let first_only: Vec<CommitId> = idx
        .evaluate_revset(&take1_expr, &jj_store_take1)
        .unwrap()
        .stream()
        .take(1)
        .try_collect()
        .await
        .unwrap();
    assert_eq!(first_only, vec![tip.clone()]);
    assert_eq!(
        counting_meta.commit_reads(),
        1,
        "take(1) matching candidate #1 must fetch exactly 1 commit with zero over-fetch (got {})",
        counting_meta.commit_reads()
    );

    // 3) Lazy candidate stream error buffering: candidate #1 (gen 192) misses, then batch #2
    //    (size 4) pulls candidate #2 (gen 191, MATCHES) followed by a candidate stream error
    //    (tight walk budget on gen 190). `take(1)` must yield candidate #2 without failing!
    let match_191_pred = ResolvedPredicateExpression::Filter(RevsetFilterPredicate::Description(
        StringExpression::pattern(StringPattern::substring("commit 191")),
    ));
    let tight_budget = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 3, // head(192), 1-hop(191), next(190) -> gen 189 fails!
        max_total_walk_visits: 10,
        ..IndexWalkLimits::default()
    });
    let tight_idx = ServerIndex::with_budget_and_project(
        store.clone(),
        repo.to_string(),
        proj.to_string(),
        tight_budget,
    );
    let lazy_err_expr = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Ancestors {
            heads: Box::new(ResolvedExpression::Commits(vec![tip.clone()])),
            generation: GENERATION_RANGE_FULL,
            parents_range: PARENTS_RANGE_FULL,
        }),
        predicate: match_191_pred,
    };
    let got_before_err: Vec<CommitId> = tight_idx
        .evaluate_revset(&lazy_err_expr, &make_jj_store(&store, repo, proj))
        .unwrap()
        .stream()
        .take(1)
        .try_collect()
        .await
        .expect("trailing candidate error in batch must not fail take(1) before match is yielded");
    assert_eq!(got_before_err, vec![ids[190].clone()]);

    // Draining past the match must surface the buffered candidate stream error.
    let tight_idx_2 = ServerIndex::with_budget_and_project(
        store.clone(),
        repo.to_string(),
        proj.to_string(),
        IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 3,
            max_total_walk_visits: 10,
            ..IndexWalkLimits::default()
        }),
    );
    let err_after = collect_revset_ids(
        tight_idx_2
            .evaluate_revset(&lazy_err_expr, &make_jj_store(&store, repo, proj))
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err_after,
        RevsetEvaluationError::Other(ref s) if s.downcast_ref::<IndexWalkBudgetExceeded>().is_some()
    ));

    // 4) Lazy corrupt commit error inside a prefetched batch: candidate #1 misses, candidate #2
    //    matches, candidate #3 has invalid `root_tree_id` (fails `validate_stored_commit`).
    //    `take(1)` succeeds; full drain surfaces corruption lazily!
    let corrupt_proj = "filter-corrupt-proj";
    let corrupt_repo = "filter-corrupt-repo";
    store.register_project(corrupt_proj, None).await.unwrap();
    store
        .register_repo_in_project(corrupt_repo, Some(corrupt_proj), None)
        .await
        .unwrap();
    let c1_b = make_commit_id_u32(801);
    let c2_b = make_commit_id_u32(802);
    let c3_b = make_commit_id_u32(803);
    let mut p1 = synthetic_proto_commit(
        &c1_b,
        &make_change_id_u32(801),
        vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
    );
    p1.root_tree_id = vec![]; // Corrupt for validate_stored_commit, valid for graph node!
    let mut p2 = synthetic_proto_commit(&c2_b, &make_change_id_u32(802), vec![c1_b.clone()]);
    p2.description = "match-c2\n".into();
    let mut p3 = synthetic_proto_commit(&c3_b, &make_change_id_u32(803), vec![c2_b.clone()]);
    p3.description = "miss-c3\n".into();
    counting_meta
        .put_commit(corrupt_proj, &c1_b, &p1, 1)
        .await
        .unwrap();
    counting_meta
        .put_commit(corrupt_proj, &c2_b, &p2, 2)
        .await
        .unwrap();
    counting_meta
        .put_commit(corrupt_proj, &c3_b, &p3, 3)
        .await
        .unwrap();
    let c2_id = CommitId::from_bytes(&c2_b);
    let c3_id = CommitId::from_bytes(&c3_b);
    let corrupt_idx = ServerIndex::with_project_id(
        store.clone(),
        corrupt_repo.to_string(),
        corrupt_proj.to_string(),
    );
    let corrupt_jj = make_jj_store(&store, corrupt_repo, corrupt_proj);
    let corrupt_expr = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Range {
            roots: Box::new(ResolvedExpression::Commits(vec![root_commit_id()])),
            heads: Box::new(ResolvedExpression::Commits(vec![c3_id])),
            generation: GENERATION_RANGE_FULL,
            parents_range: PARENTS_RANGE_FULL,
        }),
        predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::Description(
            StringExpression::pattern(StringPattern::substring("match-c2")),
        )),
    };
    let take1_corrupt: Vec<CommitId> = corrupt_idx
        .evaluate_revset(&corrupt_expr, &corrupt_jj)
        .unwrap()
        .stream()
        .take(1)
        .try_collect()
        .await
        .expect("corrupt commit later in same prefetched batch must not fail take(1)");
    assert_eq!(take1_corrupt, vec![c2_id]);
    let drain_corrupt_err = collect_revset_ids(
        corrupt_idx
            .evaluate_revset(&corrupt_expr, &corrupt_jj)
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            drain_corrupt_err,
            RevsetEvaluationError::Backend(jj_lib::backend::BackendError::Other(ref s))
                if matches!(
                    s.downcast_ref::<StoreError>(),
                    Some(StoreError::Corruption(msg)) if msg.contains("root_tree_id")
                )
        ),
        "expected typed validate_stored_commit Corruption(root_tree_id) on drain, got {drain_corrupt_err:?}"
    );

    // 5) Overlay commit in `FilterWithin` works and NEVER leaks into L2 `SharedCommitGraphCache`;
    //    compound `author("alice") & signed()` preserves `JjStore` cached `secure_sig`!
    let shared_l2 = Arc::new(SharedCommitGraphCache::new(1024));
    let authorizer = crate::auth::AuthorizedStoreFactory::new(
        store.clone(),
        crate::auth::AuthLayerMode::Disabled,
    );
    let scoped_l2 = authorizer
        .authorize_read_identity(None)
        .authorized_commit_graph_cache(proj, Some(&shared_l2))
        .unwrap()
        .unwrap();
    let l2_idx = ServerIndex::with_project_id(store.clone(), repo.to_string(), proj.to_string())
        .with_shared_commit_graph_cache(scoped_l2.clone());
    let signed_jj_store = make_jj_store(&store, repo, proj);
    let signed_backend_commit = jj_lib::backend::Commit {
        parents: vec![tip.clone()],
        predecessors: vec![],
        root_tree: Merge::resolved(signed_jj_store.empty_tree_id().clone()),
        conflict_labels: Merge::resolved(String::new()),
        change_id: ChangeId::from_bytes(&make_change_id_u32(990)),
        description: "signed alice commit\n".into(),
        author: make_sig("alice", "alice@example.com", 10_000),
        committer: make_sig("alice", "alice@example.com", 10_000),
        secure_sig: None,
    };
    let mut sign_fn = |_data: &[u8]| Ok(b"fake-sig".to_vec());
    let signed_commit = signed_jj_store
        .write_commit(signed_backend_commit, Some(&mut sign_fn))
        .await
        .unwrap();
    assert!(signed_commit.is_signed());

    // Create a second uncommitted overlay commit (added via mutable index while absent from
    // MetadataStore so it enters `mut_l2`'s in-memory overlay, then made readable to `JjStore`
    // for fallback predicate reads) and ensure `FilterWithin` skips it in batch prefetch and
    // NEVER leaks it into L2!
    let mut mut_l2 = l2_idx.start_modification();
    let overlay_cid_bytes = make_commit_id_u32(991);
    let overlay_ch_bytes = make_change_id_u32(991);
    let overlay_cid = CommitId::from_bytes(&overlay_cid_bytes);
    let overlay_commit = JjCommit::new(
        Arc::clone(&signed_jj_store),
        overlay_cid.clone(),
        Arc::new(jj_lib::backend::Commit {
            parents: vec![signed_commit.id().clone()],
            predecessors: vec![],
            root_tree: Merge::resolved(signed_jj_store.empty_tree_id().clone()),
            conflict_labels: Merge::resolved(String::new()),
            change_id: ChangeId::from_bytes(&overlay_ch_bytes),
            description: "overlay miss\n".into(),
            author: make_sig("bob", "bob@example.com", 11_000),
            committer: make_sig("bob", "bob@example.com", 11_000),
            secure_sig: None,
        }),
    );
    mut_l2.add_commit(&overlay_commit).await.unwrap();
    let mut overlay_proto = synthetic_proto_commit(
        &overlay_cid_bytes,
        &overlay_ch_bytes,
        vec![signed_commit.id().as_bytes().to_vec()],
    );
    overlay_proto.description = "overlay miss\n".into();
    overlay_proto.author = Some(ProtoSignature {
        name: "bob".into(),
        email: "bob@example.com".into(),
        timestamp: None,
    });
    counting_meta
        .put_commit(proj, &overlay_cid_bytes, &overlay_proto, 194)
        .await
        .unwrap();

    // Compound `author("alice") & signed()` over `[overlay_cid, tip, signed_commit]`:
    // batch prefetch runs for `author("alice")` (skipping overlay_cid) while `signed()` STILL
    // reads `JjStore` cache!
    let author_and_signed = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Commits(vec![
            overlay_cid.clone(),
            tip.clone(),
            signed_commit.id().clone(),
        ])),
        predicate: ResolvedPredicateExpression::Intersection(
            Box::new(ResolvedPredicateExpression::Filter(
                RevsetFilterPredicate::AuthorName(StringExpression::pattern(
                    StringPattern::substring("alice"),
                )),
            )),
            Box::new(ResolvedPredicateExpression::Filter(
                RevsetFilterPredicate::Signed,
            )),
        ),
    };
    let signed_hits = collect_revset_ids(
        mut_l2
            .as_index()
            .evaluate_revset(&author_and_signed, &signed_jj_store)
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(
        signed_hits,
        vec![signed_commit.id().clone()],
        "compound author() & signed() must not bypass JjStore cached secure_sig"
    );
    let mut l2_probe = HashMap::new();
    let misses = scoped_l2
        .lookup_lru_hits(std::slice::from_ref(&overlay_cid), &mut l2_probe)
        .unwrap();
    assert!(
        l2_probe.is_empty() && misses == vec![overlay_cid],
        "uncommitted overlay commit must never leak into L2 SharedCommitGraphCache"
    );
}

/// Verifies `ContainingHandle::contains` is cancel-safe across `.await` points in both
/// `CommitsPending` and `AncestorsPending` (initial head fetch and 1-hop monotonicity check):
/// dropping an in-flight `contains(&cid)` future mid-fetch must leave pending state intact so a
/// subsequent `contains(&cid).await` still returns `Ok(true)` instead of silently flipping to
/// `ContainingMode::Empty` (`Ok(false)`).
#[tokio::test]
async fn test_containing_fn_cancel_safe_across_pending_fetches() {
    let counting_meta = Arc::new(CountingMetadataStore::new());
    let store = Arc::new(CompositeStore::with_config(
        counting_meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            validate_dependencies: false,
            ..CompositeStoreConfig::default()
        },
    ));
    let proj = "contain-cancel-proj";
    let repo = "contain-cancel-repo";
    store.register_project(proj, None).await.unwrap();
    store
        .register_repo_in_project(repo, Some(proj), None)
        .await
        .unwrap();
    let jj_store = make_jj_store(&store, repo, proj);

    let c1_b = make_commit_id_u32(901);
    let c2_b = make_commit_id_u32(902);
    let c3_b = make_commit_id_u32(903);
    counting_meta
        .put_commit(
            proj,
            &c1_b,
            &synthetic_proto_commit(
                &c1_b,
                &make_change_id_u32(901),
                vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            ),
            1,
        )
        .await
        .unwrap();
    counting_meta
        .put_commit(
            proj,
            &c2_b,
            &synthetic_proto_commit(&c2_b, &make_change_id_u32(902), vec![c1_b.clone()]),
            2,
        )
        .await
        .unwrap();
    counting_meta
        .put_commit(
            proj,
            &c3_b,
            &synthetic_proto_commit(&c3_b, &make_change_id_u32(903), vec![c2_b.clone()]),
            3,
        )
        .await
        .unwrap();
    let c1 = CommitId::from_bytes(&c1_b);
    let c2 = CommitId::from_bytes(&c2_b);
    let c3 = CommitId::from_bytes(&c3_b);

    // 1) `CommitsPending`: drop `contains(&c2)` mid-fetch during `fetch_commit_nodes_budgeted`.
    let commits_idx =
        ServerIndex::with_project_id(store.clone(), repo.to_string(), proj.to_string());
    let commits_rs = commits_idx
        .evaluate_revset(
            &ResolvedExpression::Commits(vec![c1.clone(), c2.clone()]),
            &jj_store,
        )
        .unwrap();
    let commits_contains = commits_rs.containing_fn();
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    counting_meta.set_batch_gate((entered_tx, release_rx));
    tokio::select! {
        res = commits_contains(&c2) => {
            panic!("CommitsPending contains completed before gate released: {res:?}");
        }
        _ = entered_rx => {
            // Drop `commits_contains(&c2)` while awaiting metadata fetch.
        }
    }
    let _ = release_tx.send(());
    assert!(
        commits_contains(&c2).await.unwrap(),
        "subsequent contains(&c2) after dropped CommitsPending fetch must still return Ok(true)"
    );
    assert!(commits_contains(&c1).await.unwrap());
    assert!(!commits_contains(&c3).await.unwrap());

    // 2) `AncestorsPending` (head fetch): drop `contains(&c1)` mid-fetch during
    //    `fetch_commit_nodes_budgeted`.
    let anc_head_idx =
        ServerIndex::with_project_id(store.clone(), repo.to_string(), proj.to_string());
    let anc_head_rs = anc_head_idx
        .evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![c3.clone()])),
                generation: GENERATION_RANGE_FULL,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap();
    let anc_head_contains = anc_head_rs.containing_fn();
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    counting_meta.set_batch_gate((entered_tx, release_rx));
    tokio::select! {
        res = anc_head_contains(&c1) => {
            panic!("AncestorsPending head fetch completed before gate released: {res:?}");
        }
        _ = entered_rx => {
            // Drop `anc_head_contains(&c1)` while awaiting head node fetch.
        }
    }
    let _ = release_tx.send(());
    assert!(
        anc_head_contains(&c1).await.unwrap(),
        "subsequent contains(&c1) after dropped AncestorsPending head fetch must still return Ok(true)"
    );
    assert!(anc_head_contains(&c3).await.unwrap());

    // 3) `AncestorsPending` (1-hop monotonicity check): pre-warm head `c3` in L1 so
    //    `fetch_commit_nodes_budgeted` hits cache and `check_initial_first_hop_monotonic` blocks
    //    on `batch_gate` fetching parent `c2`, then drop and retry.
    let anc_hop_idx =
        ServerIndex::with_project_id(store.clone(), repo.to_string(), proj.to_string());
    let _ = anc_hop_idx
        .commit_nodes_batch_chunked(std::slice::from_ref(&c3))
        .await
        .unwrap();
    let anc_hop_rs = anc_hop_idx
        .evaluate_revset(
            &ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![c3.clone()])),
                generation: GENERATION_RANGE_FULL,
                parents_range: PARENTS_RANGE_FULL,
            },
            &jj_store,
        )
        .unwrap();
    let anc_hop_contains = anc_hop_rs.containing_fn();
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    counting_meta.set_batch_gate((entered_tx, release_rx));
    tokio::select! {
        res = anc_hop_contains(&c2) => {
            panic!("AncestorsPending 1-hop fetch completed before gate released: {res:?}");
        }
        _ = entered_rx => {
            // Drop `anc_hop_contains(&c2)` while awaiting 1-hop parent monotonicity check.
        }
    }
    let _ = release_tx.send(());
    assert!(
        anc_hop_contains(&c2).await.unwrap(),
        "subsequent contains(&c2) after dropped 1-hop monotonicity check must still return Ok(true)"
    );
    assert!(anc_hop_contains(&c1).await.unwrap());
}

/// Regression test verifying per-request `IndexWalkBudget` isolation when a single `ReadonlyRepo`
/// (which memoizes `Box<dyn ChangeIdIndex>` in a `OnceCell` across `RepoCache` hits) or a single
/// `ServerChangeIdIndex` is shared across multiple `with_index_walk_budget` scopes:
/// 1. Request B charges `budget_b` and does not charge `budget_a` or fail on `budget_a` exhaustion.
/// 2. Request B does not inherit a degraded build from Request A's tight budget.
/// 3. Truncation flags (`change_id_truncated` and `change_id_prefix_truncations`) are recorded on
///    Request B's active budget rather than Request A's budget.
#[tokio::test]
async fn test_shared_readonly_repo_and_change_id_index_budget_isolation() {
    // 1) Shared `Arc<ReadonlyRepo>` across Request A (exhausted tight budget), Request B (fresh
    //    budget), and Request C (unscoped): `ReadonlyRepo`'s cached `OnceCell<Box<dyn ChangeIdIndex>>`
    //    must never pin Request A's budget onto subsequent callers.
    let meta = Arc::new(MemoryMetadataStore::new());
    let composite = Arc::new(CompositeStore::with_config(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            validate_dependencies: false,
            ..CompositeStoreConfig::default()
        },
    ));
    composite
        .register_repo_in_project("shared-repo", Some("shared-proj"), None)
        .await
        .unwrap();
    let loader = RepoLoader::new(
        test_user_settings(),
        make_jj_store(&composite, "shared-repo", "shared-proj"),
        Arc::new(ServerWorkspaceStore),
        Arc::new(ServerOpStore::with_project_id(
            composite.clone(),
            "shared-repo".to_string(),
            "shared-proj".to_string(),
        )),
        Arc::new(ServerOpHeadsStore::new(
            composite.clone(),
            "shared-repo".to_string(),
        )),
        Arc::new(ServerIndexStore::with_project_id_and_cache_capacity(
            composite.clone(),
            "shared-repo".to_string(),
            "shared-proj".to_string(),
            0,
        )),
        Arc::new(ServerSubmoduleStore),
    );
    let repo0 = loader.load_at_head(None).await.unwrap();
    let mut tx = repo0.start_transaction();
    let empty_tree = MergedTree::resolved(
        tx.repo().store().clone(),
        tx.repo().store().empty_tree_id().clone(),
    );
    let mut parent = tx.repo().store().root_commit_id().clone();
    let mut first_commit_id = None;
    let mut first_change_id = None;
    for i in 0..25 {
        let commit = tx
            .repo_mut()
            .new_commit(vec![parent], empty_tree.clone())
            .set_description(format!("shared commit {i}\n"))
            .write()
            .await
            .unwrap();
        if first_commit_id.is_none() {
            first_commit_id = Some(commit.id().clone());
            first_change_id = Some(commit.change_id().clone());
        }
        parent = commit.id().clone();
    }
    let shared_repo = tx.commit("seed shared readonly repo").await.unwrap();
    let first_cid = first_commit_id.unwrap();
    let first_ch = first_change_id.unwrap();
    let first_prefix = HexPrefix::from_id(&first_ch);

    // Request A initializes `ReadonlyRepo`'s `OnceCell<Box<dyn ChangeIdIndex>>` under a tight
    // budget and exhausts it.
    let budget_a = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 5,
        max_total_walk_visits: 5,
        ..IndexWalkLimits::default()
    });
    let err_a = with_index_walk_budget(budget_a.clone(), async {
        shared_repo.resolve_change_id_prefix(&first_prefix).await
    })
    .await
    .unwrap_err();
    assert!(
        matches!(
            err_a,
            IndexError::Other(ref s)
                if matches!(
                    s.downcast_ref::<IndexWalkBudgetExceeded>(),
                    Some(IndexWalkBudgetExceeded {
                        kind: IndexWalkBudgetKind::CommitVisits,
                        limit: 5
                    })
                )
        ),
        "expected tight budget_a exhaustion on Request A, got {err_a:?}"
    );
    let budget_a_visits_after = budget_a.total_visits();
    assert!(budget_a_visits_after >= 5);
    assert_eq!(budget_a.remaining_total_visits(), 0);

    // Request B reuses the exact same `Arc<ReadonlyRepo>` under a fresh budget: must succeed,
    // charge `budget_b`, and leave exhausted `budget_a` untouched.
    let budget_b = IndexWalkBudget::default();
    let (res_b, prefix_len_b) = with_index_walk_budget(budget_b.clone(), async {
        let res = shared_repo
            .resolve_change_id_prefix(&first_prefix)
            .await
            .expect(
                "Request B on shared ReadonlyRepo must not fail on Request A's exhausted budget",
            );
        let len = shared_repo
            .shortest_unique_change_id_prefix_len(&first_ch)
            .await
            .unwrap();
        (res, len)
    })
    .await;
    assert!(matches!(
        res_b,
        PrefixResolution::SingleMatch(ref targets)
            if targets.visible_with_offsets().any(|(_, id)| id == &first_cid)
    ));
    assert!(prefix_len_b > 0);
    assert!(
        budget_b.total_visits() > 0,
        "Request B must charge its own budget_b"
    );
    assert_eq!(
        budget_a.total_visits(),
        budget_a_visits_after,
        "Request B must never charge Request A's budget_a"
    );

    // Request C outside any `with_index_walk_budget` scope also must not inherit `budget_a`.
    let res_c = shared_repo
        .resolve_change_id_prefix(&first_prefix)
        .await
        .expect("unscoped caller on shared ReadonlyRepo must not inherit Request A's budget");
    assert!(matches!(res_c, PrefixResolution::SingleMatch(_)));
    assert_eq!(budget_a.total_visits(), budget_a_visits_after);

    // 2) Truncated shared `Arc<ReadonlyRepo>` (> MAX_CHANGE_ID_INDEX_COMMITS): Request B hitting
    //    `ReadonlyRepo`'s memoized `ChangeIdIndex` must record truncation flags on `budget_b`,
    //    not on `budget_a`.
    composite
        .register_repo_in_project("trunc-repo", Some("trunc-proj"), None)
        .await
        .unwrap();
    let mut chain_parent = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    for g in 1..=(MAX_CHANGE_ID_INDEX_COMMITS as u32 + 10) {
        let cid = make_commit_id_u32(50_000 + g);
        let chid = make_change_id_u32(50_000 + g);
        meta.put_commit(
            "trunc-proj",
            &cid,
            &synthetic_proto_commit(&cid, &chid, vec![chain_parent]),
            u64::from(g),
        )
        .await
        .unwrap();
        chain_parent = cid;
    }
    let chain_tip = CommitId::from_bytes(&chain_parent);
    let trunc_loader = RepoLoader::new(
        test_user_settings(),
        make_jj_store(&composite, "trunc-repo", "trunc-proj"),
        Arc::new(ServerWorkspaceStore),
        Arc::new(ServerOpStore::with_project_id(
            composite.clone(),
            "trunc-repo".to_string(),
            "trunc-proj".to_string(),
        )),
        Arc::new(ServerOpHeadsStore::new(
            composite.clone(),
            "trunc-repo".to_string(),
        )),
        Arc::new(ServerIndexStore::with_project_id(
            composite.clone(),
            "trunc-repo".to_string(),
            "trunc-proj".to_string(),
        )),
        Arc::new(ServerSubmoduleStore),
    );
    let trunc_repo0 = trunc_loader.load_at_head(None).await.unwrap();
    let mut trunc_tx = trunc_repo0.start_transaction();
    let trunc_empty_tree = MergedTree::resolved(
        trunc_tx.repo().store().clone(),
        trunc_tx.repo().store().empty_tree_id().clone(),
    );
    let trunc_head = trunc_tx
        .repo_mut()
        .new_commit(vec![chain_tip], trunc_empty_tree)
        .set_description("truncated head\n")
        .write()
        .await
        .unwrap();
    let trunc_repo = trunc_tx.commit("seed truncated repo").await.unwrap();
    let trunc_head_prefix = HexPrefix::from_id(trunc_head.change_id());

    let trunc_budget_a = IndexWalkBudget::default();
    with_index_walk_budget(trunc_budget_a.clone(), async {
        assert!(matches!(
            trunc_repo
                .resolve_change_id_prefix(&trunc_head_prefix)
                .await
                .unwrap(),
            PrefixResolution::SingleMatch(_)
        ));
    })
    .await;
    assert!(trunc_budget_a.change_id_truncated());
    assert_eq!(trunc_budget_a.change_id_prefix_truncations(), 1);
    let trunc_a_visits = trunc_budget_a.total_visits();
    assert!(trunc_a_visits > 0);

    let trunc_budget_b = IndexWalkBudget::default();
    let trunc_len_b = with_index_walk_budget(trunc_budget_b.clone(), async {
        assert!(matches!(
            trunc_repo
                .resolve_change_id_prefix(&trunc_head_prefix)
                .await
                .unwrap(),
            PrefixResolution::SingleMatch(_)
        ));
        trunc_repo
            .shortest_unique_change_id_prefix_len(trunc_head.change_id())
            .await
            .unwrap()
    })
    .await;
    assert!(trunc_len_b >= 12);
    assert!(
        trunc_budget_b.change_id_truncated(),
        "Request B must observe change_id_truncated on its own budget"
    );
    assert_eq!(
        trunc_budget_b.change_id_prefix_truncations(),
        1,
        "Request B must record prefix truncation on budget_b"
    );
    assert_eq!(
        trunc_budget_a.change_id_prefix_truncations(),
        1,
        "Request B must not increment Request A's prefix truncation counter"
    );
    assert_eq!(trunc_budget_a.total_visits(), trunc_a_visits);

    // 3) Single shared `ServerChangeIdIndex` (with `immutable_heads`, constructed inside Request A's
    //    tight budget scope): Request A degrades on a truncated walk; Request B on the exact same
    //    `ServerChangeIdIndex` must NOT inherit Request A's degraded build, must charge `budget_b`
    //    (not `budget_a`), and must record truncation flags on `budget_b` (and Request C on cache
    //    hit must record truncation flags on `budget_c` with 0 visits).
    let counting_meta = Arc::new(CountingMetadataStore::new());
    let degraded_store = Arc::new(CompositeStore::with_config(
        counting_meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            validate_dependencies: false,
            ..Default::default()
        },
    ));
    degraded_store
        .register_repo_in_project("shared-cid-repo", Some("shared-cid-proj"), None)
        .await
        .unwrap();

    let mut main_parent = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut main_commits = Vec::with_capacity(500);
    for g in 1..=500u32 {
        let cid = make_commit_id_u32(g);
        let chid = make_change_id_u32(g);
        counting_meta
            .put_commit(
                "shared-cid-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![main_parent]),
                u64::from(g),
            )
            .await
            .unwrap();
        main_commits.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        main_parent = cid;
    }
    let mut draft_parent = main_commits[4].0.as_bytes().to_vec();
    let mut draft_commits = Vec::with_capacity(12);
    for step in 1..=12u32 {
        let seq = 88_000 + step;
        let cid = make_commit_id_u32(seq);
        let chid = make_change_id_u32(seq);
        counting_meta
            .put_commit(
                "shared-cid-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![draft_parent]),
                u64::from(5 + step),
            )
            .await
            .unwrap();
        draft_commits.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        draft_parent = cid;
    }

    let idx = ServerIndex::with_project_id_and_cache_capacity(
        degraded_store,
        "shared-cid-repo".to_string(),
        "shared-cid-proj".to_string(),
        0,
    );
    let main_tip = main_commits[499].0.clone();
    let draft_tip = draft_commits[11].0.clone();
    let heads = [main_tip.clone(), draft_tip];
    let draft_0_cid = &draft_commits[0].0;
    let draft_0_ch = &draft_commits[0].1;
    let draft_0_prefix = HexPrefix::from_id(draft_0_ch);

    let shared_limits = IndexWalkLimits {
        max_walk_commits: MAX_CHANGE_ID_INDEX_COMMITS,
        max_total_walk_visits: 1_000,
        ..IndexWalkLimits::default()
    };
    let tight_budget_a = IndexWalkBudget::new(shared_limits);
    tight_budget_a.charge_total_visits(900).unwrap();

    // Construct the shared `ServerChangeIdIndex` inside Request A's scope and run Request A.
    let shared_cid_idx = with_index_walk_budget(tight_budget_a.clone(), async {
        let cid_idx = ServerChangeIdIndex::with_max_commits_and_immutable_heads(
            idx.clone(),
            &heads,
            std::slice::from_ref(&main_tip),
            32,
        )
        .with_cache_enabled(true);
        assert_eq!(
            cid_idx.resolve_prefix(&draft_0_prefix).await.unwrap(),
            PrefixResolution::NoMatch,
            "tight Request A must degrade to the 25% reserve"
        );
        cid_idx
    })
    .await;
    assert_eq!(shared_cid_idx.was_truncated(), Some(true));
    assert!(tight_budget_a.change_id_truncated());
    assert_eq!(tight_budget_a.change_id_prefix_truncations(), 1);
    let tight_a_visits_after = tight_budget_a.total_visits();
    assert!(tight_a_visits_after > 900);

    // Request B shares the exact same `shared_cid_idx`: must rebuild cleanly under `fresh_budget_b`,
    // resolve deep `draft_commits[0]`, charge only `fresh_budget_b`, and record truncation flags on
    // `fresh_budget_b`.
    let fresh_budget_b = IndexWalkBudget::new(shared_limits);
    let (res_b, len_b) = with_index_walk_budget(fresh_budget_b.clone(), async {
        let res = shared_cid_idx
            .resolve_prefix(&draft_0_prefix)
            .await
            .unwrap();
        let len = shared_cid_idx
            .shortest_unique_prefix_len(draft_0_ch)
            .await
            .unwrap();
        (res, len)
    })
    .await;
    assert!(
        matches!(
            res_b,
            PrefixResolution::SingleMatch(ref targets)
                if targets.visible_with_offsets().any(|(_, id)| id == draft_0_cid)
        ),
        "Request B sharing ServerChangeIdIndex must reject Request A's degraded build and resolve draft_commits[0]"
    );
    assert!(len_b >= 12);
    assert!(fresh_budget_b.total_visits() > 0);
    assert!(fresh_budget_b.change_id_truncated());
    assert_eq!(fresh_budget_b.change_id_prefix_truncations(), 1);
    assert_eq!(
        tight_budget_a.total_visits(),
        tight_a_visits_after,
        "Request B must not charge Request A's tight budget"
    );
    assert_eq!(
        tight_budget_a.change_id_prefix_truncations(),
        1,
        "Request B must not write prefix truncations to Request A's budget"
    );

    // Request C on the same `shared_cid_idx` hits the upgraded clean build with 0 DB reads and
    // records truncation flags on `fresh_budget_c` only.
    counting_meta.reset_commit_reads();
    let fresh_budget_c = IndexWalkBudget::new(shared_limits);
    with_index_walk_budget(fresh_budget_c.clone(), async {
        assert!(matches!(
            shared_cid_idx
                .resolve_prefix(&draft_0_prefix)
                .await
                .unwrap(),
            PrefixResolution::SingleMatch(ref targets)
                if targets.visible_with_offsets().any(|(_, id)| id == draft_0_cid)
        ));
    })
    .await;
    assert_eq!(counting_meta.commit_reads(), 0);
    assert_eq!(fresh_budget_c.total_visits(), 0);
    assert!(fresh_budget_c.change_id_truncated());
    assert_eq!(fresh_budget_c.change_id_prefix_truncations(), 1);
    assert_eq!(fresh_budget_b.change_id_prefix_truncations(), 1);
    assert_eq!(tight_budget_a.change_id_prefix_truncations(), 1);
}

#[tokio::test]
async fn test_filter_within_speculative_prefetch_preserves_visit_reserve() {
    let meta = Arc::new(MemoryMetadataStore::new());
    let store = Arc::new(CompositeStore::with_config(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            validate_dependencies: false,
            ..CompositeStoreConfig::default()
        },
    ));
    let proj = "filter-reserve-proj";
    let repo = "filter-reserve-repo";
    store.register_project(proj, None).await.unwrap();
    store
        .register_repo_in_project(repo, Some(proj), None)
        .await
        .unwrap();

    // 20-commit linear chain C1..C20 where C15 (`ids[14]`) matches `description("needle")`
    // and every commit matches `description("prefix")`.
    let mut ids = Vec::with_capacity(20);
    let mut parent = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    for i in 1u32..=20 {
        let cid = make_commit_id_u32(i);
        let ch = make_change_id_u32(i);
        let mut proto = synthetic_proto_commit(&cid, &ch, vec![parent.clone()]);
        proto.description = if i == 15 {
            "prefix needle\n".into()
        } else {
            format!("prefix chore {i}\n")
        };
        meta.put_commit(proj, &cid, &proto, u64::from(i))
            .await
            .unwrap();
        ids.push(CommitId::from_bytes(&cid));
        parent = cid;
    }
    let c5 = ids[4].clone();
    let c14 = ids[13].clone();
    let c15 = ids[14].clone();
    let c20 = ids[19].clone();
    let jj_store = make_jj_store(&store, repo, proj);

    let ancestors_of = |head: CommitId| ResolvedExpression::Ancestors {
        heads: Box::new(ResolvedExpression::Commits(vec![head])),
        generation: GENERATION_RANGE_FULL,
        parents_range: PARENTS_RANGE_FULL,
    };

    // 1a) Compound predicate `::C20 & (::C5 | description("needle"))` with `max_total_walk_visits = 20`:
    //     must yield `C15` via `take(1)` without starving `Set(::C5).contains(C15)`.
    let compound_union_budget = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 100,
        max_total_walk_visits: 20,
        ..IndexWalkLimits::default()
    });
    let compound_union_idx = ServerIndex::with_budget_and_project(
        store.clone(),
        repo.to_string(),
        proj.to_string(),
        compound_union_budget.clone(),
    );
    let compound_union_expr = ResolvedExpression::FilterWithin {
        candidates: Box::new(ancestors_of(c20.clone())),
        predicate: ResolvedPredicateExpression::Union(
            Box::new(ResolvedPredicateExpression::Set(Box::new(ancestors_of(
                c5.clone(),
            )))),
            Box::new(ResolvedPredicateExpression::Filter(
                RevsetFilterPredicate::Description(StringExpression::pattern(
                    StringPattern::substring("needle"),
                )),
            )),
        ),
    };
    let union_hits: Vec<CommitId> = compound_union_idx
        .evaluate_revset(&compound_union_expr, &jj_store)
        .unwrap()
        .stream()
        .take(1)
        .try_collect()
        .await
        .expect("::C20 & (::C5 | description(\"needle\")) must not self-starve under tight budget");
    assert_eq!(union_hits, vec![c15.clone()]);

    // 1b) Compound predicate with proto LHS and budget-charging RHS (`::C20 & (description("prefix") & ::C15)`):
    //     enters batched filter path, disables speculative lookahead under tight headroom, and
    //     yields `C15` without exhausting `max_total_walk_visits = 20`.
    let compound_inter_budget = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 100,
        max_total_walk_visits: 20,
        ..IndexWalkLimits::default()
    });
    let compound_inter_idx = ServerIndex::with_budget_and_project(
        store.clone(),
        repo.to_string(),
        proj.to_string(),
        compound_inter_budget.clone(),
    );
    let compound_inter_expr = ResolvedExpression::FilterWithin {
        candidates: Box::new(ancestors_of(c20.clone())),
        predicate: ResolvedPredicateExpression::Intersection(
            Box::new(ResolvedPredicateExpression::Filter(
                RevsetFilterPredicate::Description(StringExpression::pattern(
                    StringPattern::substring("prefix"),
                )),
            )),
            Box::new(ResolvedPredicateExpression::Set(Box::new(ancestors_of(
                c15.clone(),
            )))),
        ),
    };
    let inter_hits: Vec<CommitId> = compound_inter_idx
        .evaluate_revset(&compound_inter_expr, &jj_store)
        .unwrap()
        .stream()
        .take(1)
        .try_collect()
        .await
        .expect("::C20 & (description(\"prefix\") & ::C15) must not starve RHS Set predicate");
    assert_eq!(inter_hits, vec![c15.clone()]);
    assert!(
        compound_inter_budget.remaining_total_visits() > 0,
        "budget-charging RHS under tight headroom must preserve remaining visits"
    );

    // 2a) Shared-budget downstream starvation (`max_total_walk_visits = 12`): pure
    //     `description("needle")` with `take(1)` must keep a visit reserve (not drain to 0) so a
    //     follow-up `is_ancestor` check on the same budget succeeds.
    let shared_budget = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 100,
        max_total_walk_visits: 12,
        ..IndexWalkLimits::default()
    });
    let shared_idx = ServerIndex::with_budget_and_project(
        store.clone(),
        repo.to_string(),
        proj.to_string(),
        shared_budget.clone(),
    );
    let pure_desc_expr = ResolvedExpression::FilterWithin {
        candidates: Box::new(ancestors_of(c20.clone())),
        predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::Description(
            StringExpression::pattern(StringPattern::substring("needle")),
        )),
    };
    let desc_hits: Vec<CommitId> = shared_idx
        .evaluate_revset(&pure_desc_expr, &jj_store)
        .unwrap()
        .stream()
        .take(1)
        .try_collect()
        .await
        .unwrap();
    assert_eq!(desc_hits, vec![c15.clone()]);
    assert!(
        shared_budget.remaining_total_visits() >= 2,
        "speculative prefetch must preserve visit reserve for downstream ops, remaining={}",
        shared_budget.remaining_total_visits()
    );
    assert!(
        shared_idx.is_ancestor(&c14, &c15).await.unwrap(),
        "ancestry check sharing the same budget must succeed"
    );

    // 2b) Second revset on shared budget (`max_total_walk_visits = 16`): Batch 3 (`batch_size = 16`,
    //     `remaining = 8`) previously drained all 8 remaining visits before evaluating `C15`,
    //     starving a follow-up `::C15` revset (which needs 4 visits for head + 1-hop checks).
    let shared_budget_revset = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 100,
        max_total_walk_visits: 16,
        ..IndexWalkLimits::default()
    });
    let shared_idx_revset = ServerIndex::with_budget_and_project(
        store.clone(),
        repo.to_string(),
        proj.to_string(),
        shared_budget_revset.clone(),
    );
    let desc_hits_2: Vec<CommitId> = shared_idx_revset
        .evaluate_revset(&pure_desc_expr, &jj_store)
        .unwrap()
        .stream()
        .take(1)
        .try_collect()
        .await
        .unwrap();
    assert_eq!(desc_hits_2, vec![c15.clone()]);
    assert!(
        shared_budget_revset.remaining_total_visits() >= 4,
        "speculative prefetch must keep half-headroom reserve for follow-up revsets, remaining={}",
        shared_budget_revset.remaining_total_visits()
    );
    let downstream: Vec<CommitId> = shared_idx_revset
        .evaluate_revset(&ancestors_of(c15.clone()), &jj_store)
        .unwrap()
        .stream()
        .take(1)
        .try_collect()
        .await
        .expect("downstream revset sharing the same budget must not be starved");
    assert_eq!(downstream, vec![c15.clone()]);

    // 3) Merge DAG fanout: each popped merge queues 2 unseen parents, so checking
    //    `remaining_total_visits()` inside the pull loop stops mid-batch before draining to 0.
    let merge_proj = "filter-merge-reserve-proj";
    let merge_repo = "filter-merge-reserve-repo";
    store.register_project(merge_proj, None).await.unwrap();
    store
        .register_repo_in_project(merge_repo, Some(merge_proj), None)
        .await
        .unwrap();
    let mut main_p = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut merge_ids = Vec::with_capacity(8);
    for i in 1u32..=8 {
        let side_cid = make_commit_id_u32(100 + i);
        let side_ch = make_change_id_u32(100 + i);
        let mut side_proto = synthetic_proto_commit(
            &side_cid,
            &side_ch,
            vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        );
        side_proto.description = format!("side {i}\n");
        meta.put_commit(merge_proj, &side_cid, &side_proto, 1)
            .await
            .unwrap();

        let m_cid = make_commit_id_u32(200 + i);
        let m_ch = make_change_id_u32(200 + i);
        let mut m_proto = synthetic_proto_commit(&m_cid, &m_ch, vec![main_p.clone(), side_cid]);
        m_proto.description = if i == 5 {
            "merge-needle\n".into()
        } else {
            format!("merge {i}\n")
        };
        meta.put_commit(merge_proj, &m_cid, &m_proto, u64::from(i + 1))
            .await
            .unwrap();
        merge_ids.push(CommitId::from_bytes(&m_cid));
        main_p = m_cid;
    }
    let merge_tip = merge_ids[7].clone();
    let merge_target = merge_ids[4].clone();
    let merge_budget = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 100,
        max_total_walk_visits: 16,
        ..IndexWalkLimits::default()
    });
    let merge_idx = ServerIndex::with_budget_and_project(
        store.clone(),
        merge_repo.to_string(),
        merge_proj.to_string(),
        merge_budget.clone(),
    );
    let merge_jj = make_jj_store(&store, merge_repo, merge_proj);
    let merge_expr = ResolvedExpression::FilterWithin {
        candidates: Box::new(ancestors_of(merge_tip)),
        predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::Description(
            StringExpression::pattern(StringPattern::substring("merge-needle")),
        )),
    };
    let merge_hits: Vec<CommitId> = merge_idx
        .evaluate_revset(&merge_expr, &merge_jj)
        .unwrap()
        .stream()
        .take(1)
        .try_collect()
        .await
        .unwrap();
    assert_eq!(merge_hits, vec![merge_target]);
    assert!(
        merge_budget.remaining_total_visits() > 0,
        "merge-DAG mid-batch reserve check must prevent draining remaining_total_visits() to 0"
    );
}

#[tokio::test]
async fn test_filter_within_speculative_prefetch_stops_before_range_gap_octopus_and_unbounded_streams()
 {
    let meta = Arc::new(MemoryMetadataStore::new());
    let store = Arc::new(CompositeStore::with_config(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            validate_dependencies: false,
            ..CompositeStoreConfig::default()
        },
    ));

    let ancestors_of = |heads: Vec<CommitId>| ResolvedExpression::Ancestors {
        heads: Box::new(ResolvedExpression::Commits(heads)),
        generation: GENERATION_RANGE_FULL,
        parents_range: PARENTS_RANGE_FULL,
    };
    let desc_hit = ResolvedPredicateExpression::Filter(RevsetFilterPredicate::Description(
        StringExpression::pattern(StringPattern::substring("hit")),
    ));

    // 1) Trigger 1: `Range` (`roots..heads`, like `mutable()`) with a generation gap between
    //    `m_500` (gen 500) and `old_draft` (gen 100), and recent commits `d1` ("miss") -> `d2`
    //    ("hit") -> `m_500`. Speculative lookahead after buffering `d2` must stop before flushing
    //    `m_500..m_100` across the gap.
    {
        let proj = "filter-range-gap-proj";
        let repo = "filter-range-gap-repo";
        store.register_project(proj, None).await.unwrap();
        store
            .register_repo_in_project(repo, Some(proj), None)
            .await
            .unwrap();
        let jj_store = make_jj_store(&store, repo, proj);

        let mut main_ids = Vec::with_capacity(500);
        let mut parent = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
        for i in 1u32..=500 {
            let cid = make_commit_id_u32(i);
            let ch = make_change_id_u32(i);
            let mut proto = synthetic_proto_commit(&cid, &ch, vec![parent.clone()]);
            proto.description = format!("main {i}\n");
            meta.put_commit(proj, &cid, &proto, u64::from(i))
                .await
                .unwrap();
            main_ids.push(CommitId::from_bytes(&cid));
            parent = cid;
        }
        let m99 = main_ids[98].as_bytes().to_vec();
        let m500 = main_ids[499].clone();

        let old_draft_bytes = make_commit_id_u32(1001);
        let mut old_draft_proto =
            synthetic_proto_commit(&old_draft_bytes, &make_change_id_u32(1001), vec![m99]);
        old_draft_proto.description = "old draft\n".into();
        meta.put_commit(proj, &old_draft_bytes, &old_draft_proto, 100)
            .await
            .unwrap();
        let old_draft = CommitId::from_bytes(&old_draft_bytes);

        let d2_bytes = make_commit_id_u32(1002);
        let mut d2_proto = synthetic_proto_commit(
            &d2_bytes,
            &make_change_id_u32(1002),
            vec![m500.as_bytes().to_vec()],
        );
        d2_proto.description = "hit\n".into();
        meta.put_commit(proj, &d2_bytes, &d2_proto, 501)
            .await
            .unwrap();
        let d2 = CommitId::from_bytes(&d2_bytes);

        let d1_bytes = make_commit_id_u32(1003);
        let mut d1_proto =
            synthetic_proto_commit(&d1_bytes, &make_change_id_u32(1003), vec![d2_bytes]);
        d1_proto.description = "miss\n".into();
        meta.put_commit(proj, &d1_bytes, &d1_proto, 502)
            .await
            .unwrap();
        let d1 = CommitId::from_bytes(&d1_bytes);

        let range_candidates = ResolvedExpression::Range {
            roots: Box::new(ResolvedExpression::Commits(vec![m500.clone()])),
            heads: Box::new(ResolvedExpression::Commits(vec![d1.clone(), old_draft])),
            generation: GENERATION_RANGE_FULL,
            parents_range: PARENTS_RANGE_FULL,
        };

        // 1a) Compound budget-charging predicate `(m_500..[d1, old_draft]) & (description("hit") & ::d2)`
        //     with headroom >= FILTER_PREFETCH_BUDGET_PRED_MIN_HEADROOM (256) but smaller than the
        //     400-commit gap.
        let compound_budget = IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 1000,
            max_total_walk_visits: 350,
            ..IndexWalkLimits::default()
        });
        let compound_idx = ServerIndex::with_budget_and_project(
            store.clone(),
            repo.to_string(),
            proj.to_string(),
            compound_budget.clone(),
        );
        let compound_expr = ResolvedExpression::FilterWithin {
            candidates: Box::new(range_candidates.clone()),
            predicate: ResolvedPredicateExpression::Intersection(
                Box::new(desc_hit.clone()),
                Box::new(ResolvedPredicateExpression::Set(Box::new(ancestors_of(
                    vec![d2.clone()],
                )))),
            ),
        };
        let hits: Vec<CommitId> = compound_idx
            .evaluate_revset(&compound_expr, &jj_store)
            .unwrap()
            .stream()
            .take(1)
            .try_collect()
            .await
            .expect("Range gap must not blow visit reserve before RHS predicate runs");
        assert_eq!(hits, vec![d2.clone()]);
        assert!(
            compound_budget.remaining_total_visits() >= 330,
            "expected no speculative flush across Range gap, remaining={}",
            compound_budget.remaining_total_visits()
        );

        // 1b) Pure `description("hit")` with `.take(1)`, sibling `Union` (`| m_500`), and follow-up
        //     `is_ancestor` sharing the same budget.
        let pure_budget = IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 1000,
            max_total_walk_visits: 350,
            ..IndexWalkLimits::default()
        });
        let pure_idx = ServerIndex::with_budget_and_project(
            store.clone(),
            repo.to_string(),
            proj.to_string(),
            pure_budget.clone(),
        );
        let pure_expr = ResolvedExpression::FilterWithin {
            candidates: Box::new(range_candidates.clone()),
            predicate: desc_hit.clone(),
        };
        let union_expr = ResolvedExpression::Union(
            Box::new(pure_expr.clone()),
            Box::new(ResolvedExpression::Commits(vec![m500.clone()])),
        );
        let union_hits: Vec<CommitId> = pure_idx
            .evaluate_revset(&union_expr, &jj_store)
            .unwrap()
            .stream()
            .take(1)
            .try_collect()
            .await
            .expect("sibling Union on shared budget must not be starved by Range gap lookahead");
        assert_eq!(union_hits, vec![d2.clone()]);
        assert!(pure_idx.is_ancestor(&m500, &d2).await.unwrap());
        assert!(
            pure_budget.remaining_total_visits() >= 330,
            "expected no speculative flush across Range gap, remaining={}",
            pure_budget.remaining_total_visits()
        );

        // 1c) Production-scale headroom: even with 262_144 total visits, `.take(1)` must NOT
        //     speculatively walk `m_500..m_100` before testing `d2`.
        let prod_budget = IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 65_536,
            max_total_walk_visits: 262_144,
            ..IndexWalkLimits::default()
        });
        let prod_idx = ServerIndex::with_budget_and_project(
            store.clone(),
            repo.to_string(),
            proj.to_string(),
            prod_budget.clone(),
        );
        let prod_hits: Vec<CommitId> = prod_idx
            .evaluate_revset(&pure_expr, &jj_store)
            .unwrap()
            .stream()
            .take(1)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(prod_hits, vec![d2.clone()]);
        assert!(
            prod_budget.total_visits() <= 16,
            "Range gap under large headroom must not speculatively walk unwanted roots, visits={}",
            prod_budget.total_visits()
        );
    }

    // 2) Trigger 2: Wide/octopus merge commit in `::tip`: `tip` ("miss") -> `c3` ("hit") ->
    //    `octopus` (300 parents). Speculative lookahead after buffering `c3` must check the
    //    octopus merge's unseen-parent fanout before fetching and stop cleanly.
    {
        let proj = "filter-octopus-proj";
        let repo = "filter-octopus-repo";
        store.register_project(proj, None).await.unwrap();
        store
            .register_repo_in_project(repo, Some(proj), None)
            .await
            .unwrap();
        let jj_store = make_jj_store(&store, repo, proj);

        let mut octo_parents = Vec::with_capacity(300);
        for i in 1u32..=300 {
            let cid = make_commit_id_u32(2000 + i);
            let ch = make_change_id_u32(2000 + i);
            let proto = synthetic_proto_commit(
                &cid,
                &ch,
                vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            );
            meta.put_commit(proj, &cid, &proto, 1).await.unwrap();
            octo_parents.push(cid);
        }

        let octo_bytes = make_commit_id_u32(3000);
        let octo_proto =
            synthetic_proto_commit(&octo_bytes, &make_change_id_u32(3000), octo_parents);
        meta.put_commit(proj, &octo_bytes, &octo_proto, 2)
            .await
            .unwrap();

        let c3_bytes = make_commit_id_u32(3001);
        let mut c3_proto =
            synthetic_proto_commit(&c3_bytes, &make_change_id_u32(3001), vec![octo_bytes]);
        c3_proto.description = "hit\n".into();
        meta.put_commit(proj, &c3_bytes, &c3_proto, 3)
            .await
            .unwrap();
        let c3 = CommitId::from_bytes(&c3_bytes);

        let tip_bytes = make_commit_id_u32(3002);
        let mut tip_proto =
            synthetic_proto_commit(&tip_bytes, &make_change_id_u32(3002), vec![c3_bytes]);
        tip_proto.description = "miss\n".into();
        meta.put_commit(proj, &tip_bytes, &tip_proto, 4)
            .await
            .unwrap();
        let tip = CommitId::from_bytes(&tip_bytes);

        let octo_expr = ResolvedExpression::FilterWithin {
            candidates: Box::new(ancestors_of(vec![tip])),
            predicate: desc_hit.clone(),
        };

        // 2a) Tight budget (280 < 300 octopus parents): must not drain to 0.
        let tight_budget = IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 1000,
            max_total_walk_visits: 280,
            ..IndexWalkLimits::default()
        });
        let tight_idx = ServerIndex::with_budget_and_project(
            store.clone(),
            repo.to_string(),
            proj.to_string(),
            tight_budget.clone(),
        );
        let hits: Vec<CommitId> = tight_idx
            .evaluate_revset(&octo_expr, &jj_store)
            .unwrap()
            .stream()
            .take(1)
            .try_collect()
            .await
            .expect("octopus merge lookahead must not blow visit reserve");
        assert_eq!(hits, vec![c3.clone()]);
        assert!(
            tight_budget.remaining_total_visits() >= 270,
            "octopus parents must not be fetched speculatively, remaining={}",
            tight_budget.remaining_total_visits()
        );

        // 2b) Large headroom (262_144): batch floor still prevents fetching 300 parents for a
        //     4-commit speculative batch.
        let prod_budget = IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 65_536,
            max_total_walk_visits: 262_144,
            ..IndexWalkLimits::default()
        });
        let prod_idx = ServerIndex::with_budget_and_project(
            store.clone(),
            repo.to_string(),
            proj.to_string(),
            prod_budget.clone(),
        );
        let prod_hits: Vec<CommitId> = prod_idx
            .evaluate_revset(&octo_expr, &jj_store)
            .unwrap()
            .stream()
            .take(1)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(prod_hits, vec![c3]);
        assert!(
            prod_budget.total_visits() <= 10,
            "octopus parents must not be fetched speculatively under large headroom, visits={}",
            prod_budget.total_visits()
        );
    }

    // 3) Trigger 3: Unbounded-per-step upstream candidate streams (`Intersection`, gen-ranged
    //    `Ancestors`, and `Forks`) must disable speculative multi-candidate lookahead.
    {
        // 3a) `Intersection`: `(::tip_a & ::tip_b) & description("hit")` with a 250-commit
        //     disjoint diamond below `shared_hit`.
        let proj = "filter-inter-gap-proj";
        let repo = "filter-inter-gap-repo";
        store.register_project(proj, None).await.unwrap();
        store
            .register_repo_in_project(repo, Some(proj), None)
            .await
            .unwrap();
        let jj_store = make_jj_store(&store, repo, proj);

        let base_bytes = make_commit_id_u32(4000);
        meta.put_commit(
            proj,
            &base_bytes,
            &synthetic_proto_commit(
                &base_bytes,
                &make_change_id_u32(4000),
                vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            ),
            1,
        )
        .await
        .unwrap();

        let mut pa = base_bytes.clone();
        let mut pb = base_bytes;
        for i in 1u32..=250 {
            let ca = make_commit_id_u32(4100 + i);
            meta.put_commit(
                proj,
                &ca,
                &synthetic_proto_commit(&ca, &make_change_id_u32(4100 + i), vec![pa]),
                u64::from(i + 1),
            )
            .await
            .unwrap();
            pa = ca;

            let cb = make_commit_id_u32(4500 + i);
            meta.put_commit(
                proj,
                &cb,
                &synthetic_proto_commit(&cb, &make_change_id_u32(4500 + i), vec![pb]),
                u64::from(i + 1),
            )
            .await
            .unwrap();
            pb = cb;
        }

        let shared_hit_bytes = make_commit_id_u32(5001);
        let mut shared_hit_proto =
            synthetic_proto_commit(&shared_hit_bytes, &make_change_id_u32(5001), vec![pa, pb]);
        shared_hit_proto.description = "hit\n".into();
        meta.put_commit(proj, &shared_hit_bytes, &shared_hit_proto, 252)
            .await
            .unwrap();
        let shared_hit = CommitId::from_bytes(&shared_hit_bytes);

        let shared_miss_bytes = make_commit_id_u32(5002);
        let mut shared_miss_proto = synthetic_proto_commit(
            &shared_miss_bytes,
            &make_change_id_u32(5002),
            vec![shared_hit_bytes],
        );
        shared_miss_proto.description = "miss\n".into();
        meta.put_commit(proj, &shared_miss_bytes, &shared_miss_proto, 253)
            .await
            .unwrap();

        let tip_a_bytes = make_commit_id_u32(5003);
        meta.put_commit(
            proj,
            &tip_a_bytes,
            &synthetic_proto_commit(
                &tip_a_bytes,
                &make_change_id_u32(5003),
                vec![shared_miss_bytes.clone()],
            ),
            254,
        )
        .await
        .unwrap();
        let tip_b_bytes = make_commit_id_u32(5004);
        meta.put_commit(
            proj,
            &tip_b_bytes,
            &synthetic_proto_commit(
                &tip_b_bytes,
                &make_change_id_u32(5004),
                vec![shared_miss_bytes],
            ),
            254,
        )
        .await
        .unwrap();

        let inter_budget = IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 1000,
            max_total_walk_visits: 320,
            ..IndexWalkLimits::default()
        });
        let inter_idx = ServerIndex::with_budget_and_project(
            store.clone(),
            repo.to_string(),
            proj.to_string(),
            inter_budget.clone(),
        );
        let inter_expr = ResolvedExpression::FilterWithin {
            candidates: Box::new(ResolvedExpression::Intersection(
                Box::new(ancestors_of(vec![CommitId::from_bytes(&tip_a_bytes)])),
                Box::new(ancestors_of(vec![CommitId::from_bytes(&tip_b_bytes)])),
            )),
            predicate: desc_hit.clone(),
        };
        let inter_hits: Vec<CommitId> = inter_idx
            .evaluate_revset(&inter_expr, &jj_store)
            .unwrap()
            .stream()
            .take(1)
            .try_collect()
            .await
            .expect("Intersection candidate stream must not speculatively walk disjoint gap");
        assert_eq!(inter_hits, vec![shared_hit]);
        assert!(
            inter_budget.remaining_total_visits() >= 290,
            "Intersection candidate must stay unbatched, remaining={}",
            inter_budget.remaining_total_visits()
        );
    }

    {
        // 3b) Gen-ranged `Ancestors` (`generation: 150..152`): `head_a` reaches `a_miss` (dist
        //     150) and `a_hit` (dist 151); pulling a 3rd candidate would skip 150 commits down
        //     `head_b` in one `next()` call.
        let proj = "filter-gen-range-proj";
        let repo = "filter-gen-range-repo";
        store.register_project(proj, None).await.unwrap();
        store
            .register_repo_in_project(repo, Some(proj), None)
            .await
            .unwrap();
        let jj_store = make_jj_store(&store, repo, proj);

        let a_hit_bytes = make_commit_id_u32(6001);
        let mut a_hit_proto = synthetic_proto_commit(
            &a_hit_bytes,
            &make_change_id_u32(6001),
            vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        );
        a_hit_proto.description = "hit\n".into();
        meta.put_commit(proj, &a_hit_bytes, &a_hit_proto, 201)
            .await
            .unwrap();
        let a_hit = CommitId::from_bytes(&a_hit_bytes);

        let a_miss_bytes = make_commit_id_u32(6002);
        let mut a_miss_proto =
            synthetic_proto_commit(&a_miss_bytes, &make_change_id_u32(6002), vec![a_hit_bytes]);
        a_miss_proto.description = "miss\n".into();
        meta.put_commit(proj, &a_miss_bytes, &a_miss_proto, 202)
            .await
            .unwrap();

        let mut pa = a_miss_bytes;
        for i in 1u32..=150 {
            let cid = make_commit_id_u32(6100 + i);
            meta.put_commit(
                proj,
                &cid,
                &synthetic_proto_commit(&cid, &make_change_id_u32(6100 + i), vec![pa]),
                u64::from(202 + i),
            )
            .await
            .unwrap();
            pa = cid;
        }
        let head_a = CommitId::from_bytes(&pa);

        let mut pb = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
        for i in 1u32..=200 {
            let cid = make_commit_id_u32(6500 + i);
            meta.put_commit(
                proj,
                &cid,
                &synthetic_proto_commit(&cid, &make_change_id_u32(6500 + i), vec![pb]),
                u64::from(i),
            )
            .await
            .unwrap();
            pb = cid;
        }
        let head_b = CommitId::from_bytes(&pb);

        let gen_budget = IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 1000,
            max_total_walk_visits: 220,
            ..IndexWalkLimits::default()
        });
        let gen_idx = ServerIndex::with_budget_and_project(
            store.clone(),
            repo.to_string(),
            proj.to_string(),
            gen_budget.clone(),
        );
        let gen_expr = ResolvedExpression::FilterWithin {
            candidates: Box::new(ResolvedExpression::Ancestors {
                heads: Box::new(ResolvedExpression::Commits(vec![head_a, head_b])),
                generation: 150..152,
                parents_range: PARENTS_RANGE_FULL,
            }),
            predicate: desc_hit.clone(),
        };
        let gen_hits: Vec<CommitId> = gen_idx
            .evaluate_revset(&gen_expr, &jj_store)
            .unwrap()
            .stream()
            .take(1)
            .try_collect()
            .await
            .expect("gen-ranged Ancestors must not speculatively walk head_b");
        assert_eq!(gen_hits, vec![a_hit]);
        assert!(
            gen_budget.remaining_total_visits() >= 50,
            "gen-ranged Ancestors must stay unbatched, remaining={}",
            gen_budget.remaining_total_visits()
        );
    }

    {
        // 3c) `Forks`: two forks near the tips (`f_miss`, `f_hit`) above a 300-commit forkless
        //     tail. Pulling a 3rd fork would walk all 300 tail commits in one `next()` call.
        let proj = "filter-forks-gap-proj";
        let repo = "filter-forks-gap-repo";
        store.register_project(proj, None).await.unwrap();
        store
            .register_repo_in_project(repo, Some(proj), None)
            .await
            .unwrap();
        let jj_store = make_jj_store(&store, repo, proj);

        let mut parent = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
        for i in 1u32..=300 {
            let cid = make_commit_id_u32(7000 + i);
            meta.put_commit(
                proj,
                &cid,
                &synthetic_proto_commit(&cid, &make_change_id_u32(7000 + i), vec![parent]),
                u64::from(i),
            )
            .await
            .unwrap();
            parent = cid;
        }

        let f_hit_bytes = make_commit_id_u32(7501);
        let mut f_hit_proto =
            synthetic_proto_commit(&f_hit_bytes, &make_change_id_u32(7501), vec![parent]);
        f_hit_proto.description = "hit\n".into();
        meta.put_commit(proj, &f_hit_bytes, &f_hit_proto, 301)
            .await
            .unwrap();
        let f_hit = CommitId::from_bytes(&f_hit_bytes);

        let tip_3_bytes = make_commit_id_u32(7502);
        meta.put_commit(
            proj,
            &tip_3_bytes,
            &synthetic_proto_commit(
                &tip_3_bytes,
                &make_change_id_u32(7502),
                vec![f_hit_bytes.clone()],
            ),
            302,
        )
        .await
        .unwrap();

        let f_miss_bytes = make_commit_id_u32(7503);
        let mut f_miss_proto =
            synthetic_proto_commit(&f_miss_bytes, &make_change_id_u32(7503), vec![f_hit_bytes]);
        f_miss_proto.description = "miss\n".into();
        meta.put_commit(proj, &f_miss_bytes, &f_miss_proto, 302)
            .await
            .unwrap();

        let tip_1_bytes = make_commit_id_u32(7504);
        meta.put_commit(
            proj,
            &tip_1_bytes,
            &synthetic_proto_commit(
                &tip_1_bytes,
                &make_change_id_u32(7504),
                vec![f_miss_bytes.clone()],
            ),
            303,
        )
        .await
        .unwrap();

        let tip_2_bytes = make_commit_id_u32(7505);
        meta.put_commit(
            proj,
            &tip_2_bytes,
            &synthetic_proto_commit(&tip_2_bytes, &make_change_id_u32(7505), vec![f_miss_bytes]),
            303,
        )
        .await
        .unwrap();

        let forks_budget = IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 1000,
            max_total_walk_visits: 200,
            ..IndexWalkLimits::default()
        });
        let forks_idx = ServerIndex::with_budget_and_project(
            store.clone(),
            repo.to_string(),
            proj.to_string(),
            forks_budget.clone(),
        );
        let forks_expr = ResolvedExpression::FilterWithin {
            candidates: Box::new(ResolvedExpression::Forks {
                heads: Box::new(ResolvedExpression::Commits(vec![
                    CommitId::from_bytes(&tip_1_bytes),
                    CommitId::from_bytes(&tip_2_bytes),
                    CommitId::from_bytes(&tip_3_bytes),
                ])),
            }),
            predicate: desc_hit,
        };
        let forks_hits: Vec<CommitId> = forks_idx
            .evaluate_revset(&forks_expr, &jj_store)
            .unwrap()
            .stream()
            .take(1)
            .try_collect()
            .await
            .expect("Forks candidate stream must not speculatively walk forkless tail");
        assert_eq!(forks_hits, vec![f_hit]);
        assert!(
            forks_budget.remaining_total_visits() >= 180,
            "Forks candidate must stay unbatched, remaining={}",
            forks_budget.remaining_total_visits()
        );
    }
}

#[tokio::test]
async fn test_file_and_diff_lines_merge_commit_uses_explicit_revset_budget_over_task_local() {
    let meta = Arc::new(MemoryMetadataStore::new());
    let store = Arc::new(CompositeStore::with_config(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            validate_dependencies: false,
            ..CompositeStoreConfig::default()
        },
    ));
    let proj = "diff-merge-explicit-proj";
    let repo = "diff-merge-explicit-repo";
    store.register_project(proj, None).await.unwrap();
    store
        .register_repo_in_project(repo, Some(proj), None)
        .await
        .unwrap();
    let jj_store = make_jj_store(&store, repo, proj);

    // Base A, branches B and C, and merge commit M with an extra line edit so both `File` and
    // `DiffLines` invoke `merge_commit_trees_no_resolve` -> `ServerIndex::common_ancestors`.
    let tree_a = write_tree(&jj_store, &[("shared.txt", "line1\nline2\nline3\n")]).await;
    let tree_b = write_tree(&jj_store, &[("shared.txt", "line1-B\nline2\nline3\n")]).await;
    let tree_c = write_tree(&jj_store, &[("shared.txt", "line1\nline2\nline3-C\n")]).await;
    let tree_m = write_tree(
        &jj_store,
        &[("shared.txt", "line1-B\nline2-merge-needle\nline3-C\n")],
    )
    .await;

    let a_bytes = make_commit_id_u32(1);
    let mut a_proto = synthetic_proto_commit(
        &a_bytes,
        &make_change_id_u32(1),
        vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
    );
    a_proto.root_tree_id = vec![tree_a.to_bytes()];
    meta.put_commit(proj, &a_bytes, &a_proto, 1).await.unwrap();

    let b_bytes = make_commit_id_u32(2);
    let mut b_proto =
        synthetic_proto_commit(&b_bytes, &make_change_id_u32(2), vec![a_bytes.clone()]);
    b_proto.root_tree_id = vec![tree_b.to_bytes()];
    meta.put_commit(proj, &b_bytes, &b_proto, 2).await.unwrap();

    let c_bytes = make_commit_id_u32(3);
    let mut c_proto = synthetic_proto_commit(&c_bytes, &make_change_id_u32(3), vec![a_bytes]);
    c_proto.root_tree_id = vec![tree_c.to_bytes()];
    meta.put_commit(proj, &c_bytes, &c_proto, 2).await.unwrap();

    let m_bytes = make_commit_id_u32(4);
    let mut m_proto =
        synthetic_proto_commit(&m_bytes, &make_change_id_u32(4), vec![b_bytes, c_bytes]);
    m_proto.root_tree_id = vec![tree_m.to_bytes()];
    meta.put_commit(proj, &m_bytes, &m_proto, 3).await.unwrap();
    let merge_id = CommitId::from_bytes(&m_bytes);

    let shared_idx = ServerIndex::with_project_id_and_cache_capacity(
        store.clone(),
        repo.to_string(),
        proj.to_string(),
        0,
    );

    let file_expr = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Commits(vec![merge_id.clone()])),
        predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::File(
            FilesetExpression::all(),
        )),
    };
    let diff_lines_expr = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Commits(vec![merge_id.clone()])),
        predicate: ResolvedPredicateExpression::Filter(RevsetFilterPredicate::DiffLines {
            text: StringExpression::pattern(StringPattern::substring("merge-needle")),
            files: FilesetExpression::all(),
            side: DiffMatchSide::Right,
        }),
    };

    for (label, expr) in [("File", &file_expr), ("DiffLines", &diff_lines_expr)] {
        // 1) Revset constructed under `budget_b1` and polled under an unrelated, exhausted
        //    task-local `budget_b2` must charge `budget_b1` and succeed without touching `budget_b2`.
        let budget_b1 = IndexWalkBudget::default();
        let revset = with_index_walk_budget(budget_b1.clone(), async {
            shared_idx.evaluate_revset(expr, &jj_store).unwrap()
        })
        .await;

        let exhausted_b2 = IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 10,
            max_total_walk_visits: 0,
            ..IndexWalkLimits::default()
        });
        let hits = with_index_walk_budget(exhausted_b2.clone(), async {
            collect_revset_ids(revset.as_ref()).await.unwrap()
        })
        .await;
        assert_eq!(
            hits,
            vec![merge_id.clone()],
            "{label} predicate over merge commit must use its snapshotted budget_b1"
        );
        assert!(
            budget_b1.total_visits() > 0,
            "{label} merge-commit ancestry walk must charge budget_b1"
        );
        assert_eq!(
            exhausted_b2.total_visits(),
            0,
            "{label} merge-commit ancestry walk must not charge outer task-local budget_b2"
        );

        // 2) Tight `budget_b1` (cannot cover the common-ancestor walk for B+C->A) must still be
        //    enforced when polled inside a large task-local `budget_b2`.
        let tight_b1 = IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 1,
            max_total_walk_visits: 1,
            ..IndexWalkLimits::default()
        });
        let tight_revset = with_index_walk_budget(tight_b1.clone(), async {
            shared_idx.evaluate_revset(expr, &jj_store).unwrap()
        })
        .await;
        let large_b2 = IndexWalkBudget::default();
        let err = with_index_walk_budget(large_b2.clone(), async {
            collect_revset_ids(tight_revset.as_ref()).await
        })
        .await
        .expect_err("tight snapshotted budget_b1 must not be bypassed by large outer budget_b2");
        let err_msg = err.to_string();
        assert!(
            err_msg.contains("exceeded budget"),
            "{label} tight budget_b1 should fail with budget exceeded, got: {err_msg}"
        );
        assert_eq!(
            large_b2.total_visits(),
            0,
            "{label} tight-budget check must not charge large outer task-local budget_b2"
        );
    }
}

#[tokio::test]
async fn test_filter_within_non_proto_lhs_guard_avoids_batch_prefetch() {
    let counting_meta = Arc::new(CountingMetadataStore::new());
    let store = Arc::new(CompositeStore::with_config(
        counting_meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            validate_dependencies: false,
            ..CompositeStoreConfig::default()
        },
    ));
    let proj = "filter-lhs-proj";
    let repo = "filter-lhs-repo";
    store.register_project(proj, None).await.unwrap();
    store
        .register_repo_in_project(repo, Some(proj), None)
        .await
        .unwrap();

    let mut ids = Vec::with_capacity(96);
    let mut parent = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    for i in 1u32..=96 {
        let cid = make_commit_id_u32(i);
        let ch = make_change_id_u32(i);
        let mut proto = synthetic_proto_commit(&cid, &ch, vec![parent.clone()]);
        proto.description = format!("chore: commit {i}\n");
        counting_meta
            .put_commit(proj, &cid, &proto, u64::from(i))
            .await
            .unwrap();
        ids.push(CommitId::from_bytes(&cid));
        parent = cid;
    }
    let tip = ids[95].clone();
    let idx = ServerIndex::with_project_id(store.clone(), repo.to_string(), proj.to_string());
    // Warm L1 graph nodes so `counting_meta` measures ONLY predicate commit reads.
    let _ = idx.commit_nodes_batch_chunked(&ids).await.unwrap();

    let all_non_root = ResolvedExpression::Range {
        roots: Box::new(ResolvedExpression::Commits(vec![root_commit_id()])),
        heads: Box::new(ResolvedExpression::Commits(vec![tip.clone()])),
        generation: GENERATION_RANGE_FULL,
        parents_range: PARENTS_RANGE_FULL,
    };
    let desc_fix = ResolvedPredicateExpression::Filter(RevsetFilterPredicate::Description(
        StringExpression::pattern(StringPattern::substring("fix")),
    ));

    // 1) `merges() & description("fix")` on linear history: `ParentCount(2..)` short-circuits
    //    every commit from cached graph nodes with ZERO `MetadataStore` commit reads.
    counting_meta.reset_commit_reads();
    let merges_and_desc = ResolvedExpression::FilterWithin {
        candidates: Box::new(all_non_root.clone()),
        predicate: ResolvedPredicateExpression::Intersection(
            Box::new(ResolvedPredicateExpression::Filter(
                RevsetFilterPredicate::ParentCount(2..u32::MAX),
            )),
            Box::new(desc_fix.clone()),
        ),
    };
    let hits = collect_revset_ids(
        idx.evaluate_revset(&merges_and_desc, &make_jj_store(&store, repo, proj))
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap();
    assert!(hits.is_empty());
    assert_eq!(
        counting_meta.commit_reads(),
        0,
        "merges() & description(\"fix\") on linear history must perform 0 MetadataStore commit reads"
    );
    assert_eq!(counting_meta.batch_commit_reads(), 0);

    // 2) `signed() & description("fix")` over 32 unsigned commits: `Signed` reads via `JjStore`
    //    only, with ZERO batch prefetch and exactly 1 `MetadataStore` read per commit (no double read).
    let subset: Vec<CommitId> = ids[64..96].to_vec();
    counting_meta.reset_commit_reads();
    let signed_and_desc = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Commits(subset.clone())),
        predicate: ResolvedPredicateExpression::Intersection(
            Box::new(ResolvedPredicateExpression::Filter(
                RevsetFilterPredicate::Signed,
            )),
            Box::new(desc_fix.clone()),
        ),
    };
    let hits = collect_revset_ids(
        idx.evaluate_revset(&signed_and_desc, &make_jj_store(&store, repo, proj))
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap();
    assert!(hits.is_empty());
    assert_eq!(
        counting_meta.batch_commit_reads(),
        0,
        "signed() & description(\"fix\") must not issue MetadataStore batch prefetches"
    );
    for cid in &subset {
        assert_eq!(
            counting_meta.commit_fetch_count(cid.as_bytes()),
            1,
            "commit {} must be fetched at most once (no double read from prefetch + JjStore)",
            cid.hex()
        );
    }

    // 3) `~(::tip | description("fix"))`: `Set(::tip)` short-circuits `Description("fix")` on
    //    every commit with ZERO `MetadataStore` commit reads.
    counting_meta.reset_commit_reads();
    let not_union_set_desc = ResolvedExpression::FilterWithin {
        candidates: Box::new(all_non_root),
        predicate: ResolvedPredicateExpression::NotIn(Box::new(
            ResolvedPredicateExpression::Union(
                Box::new(ResolvedPredicateExpression::Set(Box::new(
                    ResolvedExpression::Ancestors {
                        heads: Box::new(ResolvedExpression::Commits(vec![tip])),
                        generation: GENERATION_RANGE_FULL,
                        parents_range: PARENTS_RANGE_FULL,
                    },
                ))),
                Box::new(desc_fix),
            ),
        )),
    };
    let hits = collect_revset_ids(
        idx.evaluate_revset(&not_union_set_desc, &make_jj_store(&store, repo, proj))
            .unwrap()
            .as_ref(),
    )
    .await
    .unwrap();
    assert!(hits.is_empty());
    assert_eq!(
        counting_meta.commit_reads(),
        0,
        "~(::tip | description(\"fix\")) must perform 0 MetadataStore commit reads"
    );
    assert_eq!(counting_meta.batch_commit_reads(), 0);
}

#[tokio::test]
async fn test_change_id_index_store_built_replaces_other_or_dropped_degraded_build() {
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
        .register_repo_in_project("degraded-store-repo", Some("degraded-store-proj"), None)
        .await
        .unwrap();

    let mut main_parent = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut main_commits = Vec::with_capacity(500);
    for g in 1..=500u32 {
        let cid = make_commit_id_u32(g);
        let chid = make_change_id_u32(g);
        counting_meta
            .put_commit(
                "degraded-store-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![main_parent]),
                u64::from(g),
            )
            .await
            .unwrap();
        main_commits.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        main_parent = cid;
    }
    let mut draft_parent = main_commits[4].0.as_bytes().to_vec();
    let mut draft_commits = Vec::with_capacity(12);
    for step in 1..=12u32 {
        let seq = 89_000 + step;
        let cid = make_commit_id_u32(seq);
        let chid = make_change_id_u32(seq);
        counting_meta
            .put_commit(
                "degraded-store-proj",
                &cid,
                &synthetic_proto_commit(&cid, &chid, vec![draft_parent]),
                u64::from(5 + step),
            )
            .await
            .unwrap();
        draft_commits.push((CommitId::from_bytes(&cid), ChangeId::from_bytes(&chid)));
        draft_parent = cid;
    }

    let idx = ServerIndex::with_project_id_and_cache_capacity(
        store,
        "degraded-store-repo".to_string(),
        "degraded-store-proj".to_string(),
        0,
    );
    let main_tip = main_commits[499].0.clone();
    let draft_tip = draft_commits[11].0.clone();
    let heads = [main_tip.clone(), draft_tip];
    let draft_0_prefix = HexPrefix::from_id(&draft_commits[0].1);

    let shared_cid_idx = ServerChangeIdIndex::with_max_commits_and_immutable_heads(
        idx,
        &heads,
        std::slice::from_ref(&main_tip),
        32,
    )
    .with_cache_enabled(true);

    let tight_limits = IndexWalkLimits {
        max_walk_commits: MAX_CHANGE_ID_INDEX_COMMITS,
        max_total_walk_visits: 1_000,
        ..IndexWalkLimits::default()
    };

    // Request 1 degrades at `prefetch_ceiling = MAX_CHANGE_ID_INDEX_COMMITS`, then drops its budget.
    {
        let budget_1 = IndexWalkBudget::new(tight_limits);
        budget_1.charge_total_visits(900).unwrap();
        with_index_walk_budget(budget_1, async {
            assert_eq!(
                shared_cid_idx
                    .resolve_prefix(&draft_0_prefix)
                    .await
                    .unwrap(),
                PrefixResolution::NoMatch
            );
        })
        .await;
    }

    // Request 2 degrades at the exact same `prefetch_ceiling`; `store_built` must replace Request 1's
    // dropped-budget entry so Request 2's second lookup hits `self.built` with 0 DB reads and 0 visits.
    let budget_2 = IndexWalkBudget::new(tight_limits);
    budget_2.charge_total_visits(900).unwrap();
    with_index_walk_budget(budget_2.clone(), async {
        assert_eq!(
            shared_cid_idx
                .resolve_prefix(&draft_0_prefix)
                .await
                .unwrap(),
            PrefixResolution::NoMatch
        );
        counting_meta.reset_commit_reads();
        let visits_after_first = budget_2.total_visits();
        assert_eq!(
            shared_cid_idx
                .resolve_prefix(&draft_0_prefix)
                .await
                .unwrap(),
            PrefixResolution::NoMatch
        );
        assert_eq!(
            counting_meta.commit_reads(),
            0,
            "Request 2's second lookup must hit its own replaced degraded build"
        );
        assert_eq!(budget_2.total_visits(), visits_after_first);
    })
    .await;

    // Request 3 degrades at the same `prefetch_ceiling` while `budget_2` is still live:
    // `store_built` must replace Request 2's other-budget entry as well.
    let budget_3 = IndexWalkBudget::new(tight_limits);
    budget_3.charge_total_visits(900).unwrap();
    with_index_walk_budget(budget_3.clone(), async {
        assert_eq!(
            shared_cid_idx.resolve_prefix(&draft_0_prefix).await.unwrap(),
            PrefixResolution::NoMatch
        );
        counting_meta.reset_commit_reads();
        let visits_after_first = budget_3.total_visits();
        assert_eq!(
            shared_cid_idx.resolve_prefix(&draft_0_prefix).await.unwrap(),
            PrefixResolution::NoMatch
        );
        assert_eq!(
            counting_meta.commit_reads(),
            0,
            "Request 3's second lookup must hit its own replaced degraded build while budget_2 is live"
        );
        assert_eq!(budget_3.total_visits(), visits_after_first);
    })
    .await;
    drop(budget_2);
}

#[tokio::test]
async fn test_divergent_predicate_uses_explicit_revset_budget_over_task_local() {
    let meta = Arc::new(MemoryMetadataStore::new());
    let store = Arc::new(CompositeStore::with_config(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            validate_dependencies: false,
            ..CompositeStoreConfig::default()
        },
    ));
    let proj = "div-explicit-proj";
    let repo = "div-explicit-repo";
    store.register_project(proj, None).await.unwrap();
    store
        .register_repo_in_project(repo, Some(proj), None)
        .await
        .unwrap();

    let mut parent = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut ids = Vec::with_capacity(10);
    for i in 1u32..=10 {
        let cid = make_commit_id_u32(i);
        let ch = make_change_id_u32(i);
        meta.put_commit(
            proj,
            &cid,
            &synthetic_proto_commit(&cid, &ch, vec![parent]),
            u64::from(i),
        )
        .await
        .unwrap();
        ids.push(CommitId::from_bytes(&cid));
        parent = cid;
    }
    let tip = ids[9].clone();
    let shared_idx = ServerIndex::with_project_id_and_cache_capacity(
        store.clone(),
        repo.to_string(),
        proj.to_string(),
        0,
    );
    let jj_store = make_jj_store(&store, repo, proj);

    let expr = ResolvedExpression::FilterWithin {
        candidates: Box::new(ResolvedExpression::Commits(vec![tip.clone()])),
        predicate: ResolvedPredicateExpression::Divergent {
            visible_heads: vec![tip],
        },
    };

    // Construct the revset under task-local `budget_b1`, then poll it under a different
    // task-local `budget_b2`: `divergent()` must charge `budget_b1` and leave `budget_b2` untouched.
    let budget_b1 = IndexWalkBudget::default();
    let revset = with_index_walk_budget(budget_b1.clone(), async {
        shared_idx.evaluate_revset(&expr, &jj_store).unwrap()
    })
    .await;

    let budget_b2 = IndexWalkBudget::default();
    let hits = with_index_walk_budget(budget_b2.clone(), async {
        collect_revset_ids(revset.as_ref()).await.unwrap()
    })
    .await;
    assert!(hits.is_empty());
    assert!(
        budget_b1.total_visits() > 0,
        "divergent() must charge its revset context budget_b1"
    );
    assert_eq!(
        budget_b2.total_visits(),
        0,
        "divergent() must not charge unrelated task-local budget_b2"
    );
}
