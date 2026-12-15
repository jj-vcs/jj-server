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

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt::{Debug, Formatter};
use std::num::NonZeroUsize;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use async_trait::async_trait;
use futures::stream::{self, BoxStream};
use futures::StreamExt as _;
use jj_lib::backend::{
    make_root_commit, Backend, BackendError, BackendInitError, BackendLoadError, BackendResult,
    ChangeId, Commit as JjCommit, CommitId, CopyHistory, CopyId, CopyRecord, FileId,
    MillisSinceEpoch, RelatedCopy, Signature as JjSignature, SigningFn, SymlinkId, Timestamp, Tree,
    TreeId, TreeValue,
};
use jj_lib::config::{ConfigLayer, ConfigSource, StackedConfig};
use jj_lib::conflict_labels::ConflictLabels;
use jj_lib::default_index::DefaultIndexStore;
use jj_lib::default_submodule_store::DefaultSubmoduleStore;
use jj_lib::index::{Index, IndexStore};
use jj_lib::merge::MergeBuilder;
use jj_lib::object_id::{HexPrefix, ObjectId as _, PrefixResolution};
use jj_lib::op_heads_store::{OpHeadsStore as JjOpHeadsStore, OpHeadsStoreError, OpHeadsStoreLock};
use jj_lib::op_store::{
    OpStore as JjOpStore, OpStoreError, OpStoreResult, Operation as JjOperation, OperationId,
    OperationMetadata as JjOperationMetadata, RefTarget as JjRefTarget, RemoteRef as JjRemoteRef,
    RemoteRefState, RemoteView, RootOperationData, TimestampRange, View as JjView, ViewId,
};
use jj_lib::ref_name::{RefNameBuf, RemoteNameBuf, WorkspaceName, WorkspaceNameBuf};
use jj_lib::repo::{ReadonlyRepo, RepoLoader, StoreFactories};
use jj_lib::repo_path::{RepoPath, RepoPathBuf, RepoPathComponentBuf};
use jj_lib::settings::UserSettings;
use jj_lib::signing::Signer;
use jj_lib::store::Store as JjStore;
use rand::Rng as _;

use jjserver_proto::commit_store::backend::{
    self as pb_backend, tree_value, Commit as ProtoCommit, Signature as ProtoSignature,
    Timestamp as ProtoTimestamp, TreeEntry as ProtoTreeEntry, TreeValue as ProtoTreeValue,
};
use jjserver_proto::commit_store::op_store::{
    CommitPredecessors, Operation as ProtoOperation, OperationMetadata as ProtoOperationMetadata,
    RefTarget as ProtoRefTarget, RefTargetTerm, RemoteRef as ProtoRemoteRef, View as ProtoView,
};

use crate::error_util::{StoreError, StoreResult};
use crate::hash_utils::{
    compute_content_sha256, compute_git_blob_hash_with_format, compute_git_symlink_hash,
    compute_repo_key, empty_tree_id_bytes, hash_operation, hash_view, root_commit_id_bytes,
    serialize_and_hash_git_tree, CHANGE_ID_LENGTH, ROOT_CHANGE_ID_BYTES, ROOT_OPERATION_ID_BYTES,
    ROOT_VIEW_ID_BYTES,
};
use crate::metrics::MetricsRegistry;
use crate::traits::{CommitExtras, OpStore, ProjectFormat, Stores};

/// Maximum distinct live operation heads accepted by server-side `ReconcileOpHeads`.
pub const MAX_RECONCILE_OP_HEADS: usize = 256;
/// Maximum operation-graph parent edges traversed during server-side `ReconcileOpHeads`.
pub const MAX_RECONCILE_OP_EDGES: usize = 100_000;
/// Maximum ancestor reachability propagation steps during server-side `ReconcileOpHeads`.
pub const MAX_RECONCILE_PROP_STEPS: usize = 200_000;
/// Maximum distinct operations visited during server-side `ReconcileOpHeads`.
pub const MAX_RECONCILE_OP_ANCESTRY_VISITED: usize = 50_000;
/// Total CAS-guarded reconciliation attempts before surfacing `ABORTED` (`SerializationConflict`).
pub const RECONCILE_MAX_ATTEMPTS: usize = 3;
/// Minimum randomized exponential backoff delay after a CAS race.
pub const RECONCILE_BACKOFF_MIN: Duration = Duration::from_millis(50);
/// Maximum randomized exponential backoff delay after a CAS race.
pub const RECONCILE_BACKOFF_MAX: Duration = Duration::from_secs(30);

/// Result returned by server-side `reconcile_op_heads` (matches
/// `jjserver.v1.ReconcileOpHeadsResponse`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReconcileOpHeadsOutcome {
    pub op_head_id: Vec<u8>,
    pub reconciled: bool,
    pub merged_head_count: u32,
}

/// Outcome of bounded ancestor/dominator analysis across live operation heads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AncestryAnalysis {
    /// One head strictly dominates all remaining heads (ancestor-only multi-head state).
    SingleDominator(Vec<u8>),
    /// Two or more heads are true concurrent siblings, verified within server-side graph caps.
    Divergent,
}

/// Computes randomized exponential backoff bounded strictly within `[50ms, 30s]` using a caller-
/// supplied unit sample in `[0.0, 1.0]`.
pub fn reconcile_retry_backoff_with_sample(retry_index: usize, unit_sample: f64) -> Duration {
    let sample = if unit_sample.is_nan() {
        0.0
    } else {
        unit_sample.clamp(0.0, 1.0)
    };
    let min_ms = RECONCILE_BACKOFF_MIN.as_millis() as u64;
    let max_ms = RECONCILE_BACKOFF_MAX.as_millis() as u64;
    let shift = retry_index.saturating_add(1).min(10);
    let ceil_ms = min_ms.saturating_mul(1u64 << shift).min(max_ms);
    let span = ceil_ms.saturating_sub(min_ms);
    let jitter_ms = min_ms.saturating_add(((span as f64) * sample).round() as u64);
    Duration::from_millis(jitter_ms.clamp(min_ms, max_ms))
}

fn reconcile_retry_backoff(retry_index: usize) -> Duration {
    let sample: f64 = {
        let mut rng = rand::thread_rng();
        rng.gen_range(0.0..=1.0)
    };
    reconcile_retry_backoff_with_sample(retry_index, sample)
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct HeadBitSet([u64; 4]);

impl HeadBitSet {
    fn set(&mut self, idx: usize) {
        self.0[idx / 64] |= 1u64 << (idx % 64);
    }

    fn clear(&mut self, idx: usize) {
        self.0[idx / 64] &= !(1u64 << (idx % 64));
    }

    fn has(&self, idx: usize) -> bool {
        (self.0[idx / 64] & (1u64 << (idx % 64))) != 0
    }

    fn merge_new(&mut self, other: &Self) -> bool {
        let mut changed = false;
        for (dst, &src) in self.0.iter_mut().zip(other.0.iter()) {
            let after = *dst | src;
            if after != *dst {
                *dst = after;
                changed = true;
            }
        }
        changed
    }

    fn contains_all(&self, subset: &Self) -> bool {
        self.0
            .iter()
            .zip(subset.0.iter())
            .all(|(&a, &b)| (a & b) == b)
    }
}

struct AncestryWalkState<'a> {
    head_idx: &'a HashMap<Vec<u8>, usize>,
    unpruned_mask: HeadBitSet,
    unpruned_count: usize,
    visited_mask: HashMap<Vec<u8>, HeadBitSet>,
    queue: VecDeque<Vec<u8>>,
    prop_steps: usize,
    max_prop_steps: usize,
    max_visited: usize,
}

fn cap_exceeded_err(reason: &str) -> StoreError {
    StoreError::FailedPrecondition(format!(
        "{reason}; divergent op heads require client-side jj-lib reconciliation via GetOpHeads"
    ))
}

impl<'a> AncestryWalkState<'a> {
    async fn record_parent_reach(
        &mut self,
        pk: &[u8],
        src_mask: HeadBitSet,
        loaded_parents: &HashMap<Vec<u8>, Vec<Vec<u8>>>,
    ) -> StoreResult<()> {
        let seen = self.visited_mask.contains_key(pk);
        if !seen {
            if self.visited_mask.len() >= self.max_visited {
                return Err(cap_exceeded_err(
                    "operation ancestry visited-node cap exceeded",
                ));
            }
            self.visited_mask.insert(pk.to_vec(), HeadBitSet::default());
        }
        if let Some(&idx) = self.head_idx.get(pk) {
            if self.unpruned_mask.has(idx) {
                self.unpruned_mask.clear(idx);
                self.unpruned_count -= 1;
            }
        }
        let changed = self
            .visited_mask
            .get_mut(pk)
            .is_some_and(|mask| mask.merge_new(&src_mask));
        if !changed {
            return Ok(());
        }
        if !seen && !self.head_idx.contains_key(pk) {
            self.queue.push_back(pk.to_vec());
        }
        if loaded_parents.contains_key(pk) {
            let mut prop_queue = VecDeque::new();
            prop_queue.push_back(pk.to_vec());
            while let Some(cur_key) = prop_queue.pop_front() {
                let cur_mask = self.visited_mask.get(&cur_key).copied().unwrap_or_default();
                let Some(grandparents) = loaded_parents.get(&cur_key) else {
                    continue;
                };
                for gpk in grandparents {
                    if self.prop_steps >= self.max_prop_steps {
                        return Err(cap_exceeded_err(
                            "reconciliation propagation step cap exceeded",
                        ));
                    }
                    self.prop_steps += 1;
                    if (self.prop_steps & 0xfff) == 0 {
                        tokio::task::yield_now().await;
                    }
                    let gp_seen = self.visited_mask.contains_key(gpk);
                    if !gp_seen {
                        if self.visited_mask.len() >= self.max_visited {
                            return Err(cap_exceeded_err(
                                "operation ancestry visited-node cap exceeded",
                            ));
                        }
                        self.visited_mask.insert(gpk.clone(), HeadBitSet::default());
                    }
                    if let Some(&idx) = self.head_idx.get(gpk) {
                        if self.unpruned_mask.has(idx) {
                            self.unpruned_mask.clear(idx);
                            self.unpruned_count -= 1;
                        }
                    }
                    let gp_changed = self
                        .visited_mask
                        .get_mut(gpk)
                        .is_some_and(|mask| mask.merge_new(&cur_mask));
                    if gp_changed {
                        if !gp_seen && !self.head_idx.contains_key(gpk) {
                            self.queue.push_back(gpk.clone());
                        }
                        if loaded_parents.contains_key(gpk) {
                            prop_queue.push_back(gpk.clone());
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

async fn load_non_root_op_parents(
    ops: &dyn OpStore,
    repo_id: &str,
    op_id: &[u8],
    loaded_edges: &mut usize,
    max_edges: usize,
) -> StoreResult<Vec<Vec<u8>>> {
    if op_id == ROOT_OPERATION_ID_BYTES {
        return Ok(Vec::new());
    }
    let op = ops.get_operation(repo_id, op_id).await?.ok_or_else(|| {
        StoreError::FailedPrecondition(format!(
            "op head or ancestor {} missing from store",
            hex::encode(op_id)
        ))
    })?;
    let mut parents = Vec::with_capacity(op.parents.len());
    for pid in op.parents {
        if pid.is_empty() || pid.as_slice() == ROOT_OPERATION_ID_BYTES {
            continue;
        }
        if *loaded_edges >= max_edges {
            return Err(cap_exceeded_err("reconciliation parent edge cap exceeded"));
        }
        *loaded_edges += 1;
        parents.push(pid);
    }
    Ok(parents)
}

/// Analyzes live operation heads under the default server-side caps (`256` heads, `100_000`
/// edges, `200_000` propagation steps, `50_000` visited nodes), returning `FailedPrecondition`
/// when any cap is exceeded so `jj` clients can fall back to local `jj-lib` reconciliation.
pub async fn analyze_op_heads_ancestry(
    ops: &dyn OpStore,
    repo_id: &str,
    heads: &[Vec<u8>],
) -> StoreResult<AncestryAnalysis> {
    analyze_op_heads_ancestry_with_caps(
        ops,
        repo_id,
        heads,
        MAX_RECONCILE_OP_HEADS,
        MAX_RECONCILE_OP_EDGES,
        MAX_RECONCILE_PROP_STEPS,
        MAX_RECONCILE_OP_ANCESTRY_VISITED,
    )
    .await
}

pub async fn analyze_op_heads_ancestry_with_caps(
    ops: &dyn OpStore,
    repo_id: &str,
    heads: &[Vec<u8>],
    max_heads: usize,
    max_edges: usize,
    max_prop_steps: usize,
    max_visited: usize,
) -> StoreResult<AncestryAnalysis> {
    if heads.is_empty() {
        return Err(StoreError::FailedPrecondition(
            "repository has no persisted op heads to reconcile".into(),
        ));
    }
    let head_cap = max_heads.min(MAX_RECONCILE_OP_HEADS);
    let mut unique_heads = Vec::with_capacity(heads.len().min(head_cap));
    let mut head_idx = HashMap::with_capacity(heads.len().min(head_cap));
    for h in heads {
        if head_idx.contains_key(h) {
            continue;
        }
        if unique_heads.len() >= head_cap {
            return Err(cap_exceeded_err(&format!(
                "op head count exceeds server cap ({head_cap})"
            )));
        }
        head_idx.insert(h.clone(), unique_heads.len());
        unique_heads.push(h.clone());
    }
    if let [only] = unique_heads.as_slice() {
        return Ok(AncestryAnalysis::SingleDominator(only.clone()));
    }

    let num_heads = unique_heads.len();
    let mut unpruned_mask = HeadBitSet::default();
    for i in 0..num_heads {
        unpruned_mask.set(i);
    }

    let mut state = AncestryWalkState {
        head_idx: &head_idx,
        unpruned_mask,
        unpruned_count: num_heads,
        visited_mask: HashMap::new(),
        queue: VecDeque::new(),
        prop_steps: 0,
        max_prop_steps,
        max_visited,
    };
    let mut loaded_parents: HashMap<Vec<u8>, Vec<Vec<u8>>> = HashMap::with_capacity(num_heads);
    let mut loaded_edges = 0usize;
    let mut visited_count = 0usize;

    // Phase 1: Inspect direct parents of every live head first (preserving 2-cycle detection).
    for (i, h) in unique_heads.iter().enumerate() {
        if visited_count >= max_visited {
            return Err(cap_exceeded_err(
                "operation ancestry visited-node cap exceeded",
            ));
        }
        visited_count += 1;
        let parents =
            load_non_root_op_parents(ops, repo_id, h, &mut loaded_edges, max_edges).await?;
        loaded_parents.insert(h.clone(), parents.clone());

        let mut src_mask = HeadBitSet::default();
        src_mask.set(i);
        if let Some(prev) = state.visited_mask.get(h) {
            src_mask.merge_new(prev);
        }
        for pk in &parents {
            state
                .record_parent_reach(pk, src_mask, &loaded_parents)
                .await?;
        }
    }

    // Phase 2: Expand non-head ancestors until <= 1 unpruned head remains or every remaining
    // frontier node is already reachable from all unpruned heads (common ancestor shortcut).
    while state.unpruned_count > 1 {
        let Some(ck) = state.queue.pop_front() else {
            break;
        };
        let cur_mask = state.visited_mask.get(&ck).copied().unwrap_or_default();
        if cur_mask.contains_all(&state.unpruned_mask) {
            continue;
        }
        if visited_count >= max_visited {
            return Err(cap_exceeded_err(
                "operation ancestry visited-node cap exceeded",
            ));
        }
        visited_count += 1;
        let parents =
            load_non_root_op_parents(ops, repo_id, &ck, &mut loaded_edges, max_edges).await?;
        loaded_parents.insert(ck, parents.clone());
        for pk in &parents {
            state
                .record_parent_reach(pk, cur_mask, &loaded_parents)
                .await?;
        }
    }

    if state.unpruned_count == 0 {
        return Err(StoreError::Internal(
            "cycle detected in repository operation graph".into(),
        ));
    }
    if state.unpruned_count > 1 {
        return Ok(AncestryAnalysis::Divergent);
    }

    let winner = unique_heads
        .into_iter()
        .enumerate()
        .find_map(|(i, h)| state.unpruned_mask.has(i).then_some(h))
        .ok_or_else(|| StoreError::Internal("unpruned dominator head missing".into()))?;
    Ok(AncestryAnalysis::SingleDominator(winner))
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CommitWriteAttribution {
    pub author_repo_id: String,
    pub actor_sub: Option<String>,
    pub actor_uid: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct RepoCacheKey {
    repo_id: String,
    op_id: Vec<u8>,
    author_name: String,
    author_email: String,
    attribution: CommitWriteAttribution,
}

/// Bounded in-process cache of `Arc<ReadonlyRepo>` keyed by `(repo_id, single_op_head, caller)`.
/// Safe across multi-replica deployments because every load checks `get_op_heads` in PostgreSQL
/// first and only hits when there is a single head matching the cached `op_id`.
pub struct RepoCache {
    inner: parking_lot::Mutex<lru::LruCache<RepoCacheKey, Arc<ReadonlyRepo>>>,
}

impl Default for RepoCache {
    fn default() -> Self {
        Self::new(512)
    }
}

impl RepoCache {
    pub fn new(capacity: usize) -> Self {
        let cap = NonZeroUsize::new(capacity.max(1)).expect("non-zero cache capacity");
        Self {
            inner: parking_lot::Mutex::new(lru::LruCache::new(cap)),
        }
    }

    pub fn get(
        &self,
        repo_id: &str,
        op_id: &[u8],
        author_name: &str,
        author_email: &str,
        attribution: &CommitWriteAttribution,
    ) -> Option<Arc<ReadonlyRepo>> {
        let key = RepoCacheKey {
            repo_id: repo_id.to_string(),
            op_id: op_id.to_vec(),
            author_name: author_name.to_string(),
            author_email: author_email.to_string(),
            attribution: attribution.clone(),
        };
        self.inner.lock().get(&key).cloned()
    }

    pub fn insert(
        &self,
        repo_id: &str,
        op_id: &[u8],
        author_name: &str,
        author_email: &str,
        attribution: &CommitWriteAttribution,
        repo: Arc<ReadonlyRepo>,
    ) {
        let key = RepoCacheKey {
            repo_id: repo_id.to_string(),
            op_id: op_id.to_vec(),
            author_name: author_name.to_string(),
            author_email: author_email.to_string(),
            attribution: attribution.clone(),
        };
        self.inner.lock().put(key, repo);
    }
}

/// Default maximum number of historical ancestor commits traversed per cold `jj-lib` index walk
/// (`JJ_SERVER_INDEX_MAX_COMMITS`, `0` = unbounded). Covers multi-month Linux merge windows
/// (for example `v7.3..v7.4-rc1` at ~41k connecting commits) while still bounding `OpenWorkspace`
/// and cold-replica `DefaultIndexStore` construction to O(1) on multi-million-commit repositories
/// such as `torvalds/linux` (1.51M commits), leaving `ObjectStore` commits 100% verbatim and
/// giving each fresh walk root (such as foreign merge branch tips) its own walk budget.
pub const DEFAULT_INDEX_MAX_COMMITS: usize = 65536;

fn configured_index_max_commits() -> usize {
    std::env::var("JJ_SERVER_INDEX_MAX_COMMITS")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(DEFAULT_INDEX_MAX_COMMITS)
}

#[derive(Default)]
struct IndexWalkState {
    known_commits: HashSet<CommitId>,
    shallow_boundary: HashSet<CommitId>,
    parent_depth: HashMap<CommitId, usize>,
    walk_visited: usize,
}

pub struct InProcessJjBackend {
    project_id: String,
    format: ProjectFormat,
    attribution: CommitWriteAttribution,
    stores: Stores,
    metrics: Option<Arc<MetricsRegistry>>,
    root_commit_id: CommitId,
    root_change_id: ChangeId,
    empty_tree_id: TreeId,
    max_index_commits: usize,
    walk_state: parking_lot::Mutex<IndexWalkState>,
}

impl Debug for InProcessJjBackend {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InProcessJjBackend")
            .field("project_id", &self.project_id)
            .field("format", &self.format)
            .field("max_index_commits", &self.max_index_commits)
            .finish()
    }
}

impl InProcessJjBackend {
    pub fn new(
        project_id: String,
        format: ProjectFormat,
        attribution: CommitWriteAttribution,
        stores: Stores,
    ) -> Self {
        Self::with_metrics(project_id, format, attribution, stores, None)
    }

    pub fn with_metrics(
        project_id: String,
        format: ProjectFormat,
        attribution: CommitWriteAttribution,
        stores: Stores,
        metrics: Option<Arc<MetricsRegistry>>,
    ) -> Self {
        Self::with_metrics_and_max_index_commits(
            project_id,
            format,
            attribution,
            stores,
            metrics,
            configured_index_max_commits(),
        )
    }

    pub fn with_metrics_and_max_index_commits(
        project_id: String,
        format: ProjectFormat,
        attribution: CommitWriteAttribution,
        stores: Stores,
        metrics: Option<Arc<MetricsRegistry>>,
        max_index_commits: usize,
    ) -> Self {
        let root_commit_id = CommitId::from_bytes(&root_commit_id_bytes(format));
        let root_change_id = ChangeId::from_bytes(&ROOT_CHANGE_ID_BYTES);
        let empty_tree_id = TreeId::from_bytes(&empty_tree_id_bytes(format));
        Self {
            project_id,
            format,
            attribution,
            stores,
            metrics,
            root_commit_id,
            root_change_id,
            empty_tree_id,
            max_index_commits,
            walk_state: parking_lot::Mutex::new(IndexWalkState::default()),
        }
    }
}

pub fn signature_to_proto(sig: &JjSignature) -> ProtoSignature {
    ProtoSignature {
        name: sig.name.clone(),
        email: sig.email.clone(),
        timestamp: Some(ProtoTimestamp {
            millis_since_epoch: sig.timestamp.timestamp.0,
            tz_offset: sig.timestamp.tz_offset,
        }),
    }
}

pub fn signature_from_proto(proto: ProtoSignature) -> JjSignature {
    let ts = proto.timestamp.unwrap_or_default();
    JjSignature {
        name: proto.name,
        email: proto.email,
        timestamp: Timestamp {
            timestamp: MillisSinceEpoch(ts.millis_since_epoch),
            tz_offset: ts.tz_offset,
        },
    }
}

pub fn jj_commit_to_proto(commit: &JjCommit) -> ProtoCommit {
    ProtoCommit {
        commit_id: Vec::new(),
        change_id: commit.change_id.as_bytes().to_vec(),
        parent_commit_ids: commit
            .parents
            .iter()
            .map(|id| id.as_bytes().to_vec())
            .collect(),
        root_tree_id: commit
            .root_tree
            .iter()
            .map(|id| id.as_bytes().to_vec())
            .collect(),
        description: commit.description.clone(),
        author: Some(signature_to_proto(&commit.author)),
        committer: Some(signature_to_proto(&commit.committer)),
        predecessors: commit
            .predecessors
            .iter()
            .map(|id| id.as_bytes().to_vec())
            .collect(),
        conflict_labels: commit.conflict_labels.as_slice().to_owned(),
        secure_sig: commit.secure_sig.as_ref().map(|s| s.sig.clone()),
    }
}

pub fn jj_commit_from_proto(proto_commit: ProtoCommit) -> JjCommit {
    let author = signature_from_proto(proto_commit.author.unwrap_or_default());
    let committer = signature_from_proto(proto_commit.committer.unwrap_or_default());
    let merge_builder: MergeBuilder<TreeId> = proto_commit
        .root_tree_id
        .into_iter()
        .map(|b| TreeId::from_bytes(&b))
        .collect();
    let root_tree = merge_builder.build();
    let conflict_labels = ConflictLabels::from_vec(proto_commit.conflict_labels).into_merge();

    // Plain Git commits imported with 1:1 SHA-1 parity carry no `change-id` header
    // (`proto_commit.change_id` is empty). Derive upstream jj-lib's deterministic 16-byte
    // synthetic ChangeId from the commit ID so DefaultIndexStore invariants hold without
    // mutating the raw commit proto returned by BackendService::ReadCommit.
    let change_id = if proto_commit.change_id.len() == CHANGE_ID_LENGTH {
        ChangeId::from_bytes(&proto_commit.change_id)
    } else if proto_commit.commit_id.len() >= 20 {
        jj_lib::git_backend::synthetic_change_id_from_git_commit_id(&CommitId::from_bytes(
            &proto_commit.commit_id,
        ))
    } else {
        ChangeId::from_bytes(&ROOT_CHANGE_ID_BYTES)
    };

    JjCommit {
        parents: proto_commit
            .parent_commit_ids
            .iter()
            .map(|b| CommitId::from_bytes(b))
            .collect(),
        predecessors: proto_commit
            .predecessors
            .iter()
            .map(|b| CommitId::from_bytes(b))
            .collect(),
        root_tree,
        change_id,
        description: proto_commit.description,
        author,
        committer,
        conflict_labels,
        secure_sig: None,
    }
}

fn tree_entry_to_proto(entry: jj_lib::backend::TreeEntry<'_>) -> BackendResult<ProtoTreeEntry> {
    let value = match entry.value() {
        TreeValue::File {
            id,
            executable,
            copy_id,
        } => ProtoTreeValue {
            value: Some(tree_value::Value::File(pb_backend::File {
                id: id.as_bytes().to_vec(),
                executable: *executable,
                copy_id: copy_id.as_bytes().to_vec(),
            })),
        },
        TreeValue::Symlink(id) => ProtoTreeValue {
            value: Some(tree_value::Value::SymlinkId(id.as_bytes().to_vec())),
        },
        TreeValue::Tree(id) => ProtoTreeValue {
            value: Some(tree_value::Value::TreeId(id.as_bytes().to_vec())),
        },
        TreeValue::GitSubmodule(_) => {
            return Err(BackendError::Unsupported(
                "Git submodules are not supported".into(),
            ));
        }
    };
    Ok(ProtoTreeEntry {
        name: entry.name().as_internal_str().to_string(),
        value: Some(value),
    })
}

fn tree_entry_from_proto(
    proto_entry: ProtoTreeEntry,
) -> Result<(RepoPathComponentBuf, TreeValue), BackendError> {
    let comp = RepoPathComponentBuf::new(proto_entry.name)
        .map_err(|e| BackendError::Other(Box::new(e)))?;
    let inner = proto_entry
        .value
        .and_then(|v| v.value)
        .ok_or_else(|| BackendError::Other("missing TreeValue".into()))?;
    let val = match inner {
        tree_value::Value::File(f) => TreeValue::File {
            id: FileId::from_bytes(&f.id),
            executable: f.executable,
            copy_id: if f.copy_id.is_empty() {
                CopyId::placeholder()
            } else {
                CopyId::from_bytes(&f.copy_id)
            },
        },
        tree_value::Value::SymlinkId(id) => TreeValue::Symlink(SymlinkId::from_bytes(&id)),
        tree_value::Value::TreeId(id) => TreeValue::Tree(TreeId::from_bytes(&id)),
        tree_value::Value::ConflictId(_) => {
            return Err(BackendError::Other(
                "unexpected ConflictId in tree entry".into(),
            ));
        }
    };
    Ok((comp, val))
}

#[async_trait]
impl Backend for InProcessJjBackend {
    fn name(&self) -> &str {
        "commit_store"
    }

    fn commit_id_length(&self) -> usize {
        self.format.id_len()
    }

    fn change_id_length(&self) -> usize {
        CHANGE_ID_LENGTH
    }

    fn root_commit_id(&self) -> &CommitId {
        &self.root_commit_id
    }

    fn root_change_id(&self) -> &ChangeId {
        &self.root_change_id
    }

    fn empty_tree_id(&self) -> &TreeId {
        &self.empty_tree_id
    }

    fn concurrency(&self) -> usize {
        16
    }

    async fn read_file(
        &self,
        _path: &RepoPath,
        id: &FileId,
    ) -> BackendResult<Pin<Box<dyn futures::AsyncRead + Send>>> {
        let bytes = self
            .stores
            .objects
            .get_blob(&self.project_id, id.as_bytes())
            .await
            .map_err(|e| BackendError::Other(Box::new(e)))?
            .ok_or_else(|| BackendError::ObjectNotFound {
                object_type: "file".to_string(),
                hash: id.hex(),
                source: "blob not found".into(),
            })?;
        Ok(Box::pin(futures::io::Cursor::new(bytes.to_vec())))
    }

    async fn write_file(
        &self,
        _path: &RepoPath,
        contents: &mut (dyn futures::AsyncRead + Send + Unpin),
    ) -> BackendResult<FileId> {
        let mut buf = Vec::new();
        futures::AsyncReadExt::read_to_end(contents, &mut buf)
            .await
            .map_err(|e| BackendError::Other(Box::new(e)))?;
        let file_id = compute_git_blob_hash_with_format(self.format, &buf);
        let sha256 = compute_content_sha256(&buf);
        self.stores
            .objects
            .put_blob(&self.project_id, &file_id, &buf, sha256)
            .await
            .map_err(|e| BackendError::Other(Box::new(e)))?;
        Ok(FileId::from_bytes(&file_id))
    }

    async fn read_symlink(&self, _path: &RepoPath, id: &SymlinkId) -> BackendResult<String> {
        self.stores
            .objects
            .get_symlink(&self.project_id, id.as_bytes())
            .await
            .map_err(|e| BackendError::Other(Box::new(e)))?
            .ok_or_else(|| BackendError::ObjectNotFound {
                object_type: "symlink".to_string(),
                hash: id.hex(),
                source: "symlink not found".into(),
            })
    }

    async fn write_symlink(&self, _path: &RepoPath, target: &str) -> BackendResult<SymlinkId> {
        let symlink_id = compute_git_symlink_hash(self.format, target);
        self.stores
            .objects
            .put_symlink(&self.project_id, &symlink_id, target)
            .await
            .map_err(|e| BackendError::Other(Box::new(e)))?;
        Ok(SymlinkId::from_bytes(&symlink_id))
    }

    async fn read_copy(&self, _id: &CopyId) -> BackendResult<CopyHistory> {
        Err(BackendError::Unsupported("copies not supported".into()))
    }

    async fn write_copy(&self, _contents: &CopyHistory) -> BackendResult<CopyId> {
        Err(BackendError::Unsupported("copies not supported".into()))
    }

    async fn get_related_copies(&self, _copy_id: &CopyId) -> BackendResult<Vec<RelatedCopy>> {
        Err(BackendError::Unsupported("copies not supported".into()))
    }

    async fn read_tree(&self, _path: &RepoPath, id: &TreeId) -> BackendResult<Tree> {
        if *id == self.empty_tree_id {
            return Ok(Tree::from_sorted_entries(Vec::new()));
        }
        let entries = self
            .stores
            .objects
            .get_tree(&self.project_id, id.as_bytes())
            .await
            .map_err(|e| BackendError::Other(Box::new(e)))?
            .ok_or_else(|| BackendError::ObjectNotFound {
                object_type: "tree".to_string(),
                hash: id.hex(),
                source: "tree not found".into(),
            })?;
        let mut jj_entries = Vec::with_capacity(entries.len());
        for entry in entries {
            jj_entries.push(tree_entry_from_proto(entry)?);
        }
        jj_entries.sort_by(|(a, _), (b, _)| a.cmp(b));
        Ok(Tree::from_sorted_entries(jj_entries))
    }

    async fn write_tree(&self, _path: &RepoPath, tree: &Tree) -> BackendResult<TreeId> {
        if tree.entries().next().is_none() {
            return Ok(self.empty_tree_id.clone());
        }
        let t0 = Instant::now();
        let proto_entries: BackendResult<Vec<_>> =
            tree.entries().map(tree_entry_to_proto).collect();
        let proto_entries = proto_entries?;
        let (git_bytes, tree_id) = serialize_and_hash_git_tree(self.format, &proto_entries)
            .map_err(|e| BackendError::Other(Box::new(e)))?;
        self.stores
            .objects
            .put_tree(&self.project_id, &tree_id, &git_bytes, &proto_entries)
            .await
            .map_err(|e| BackendError::Other(Box::new(e)))?;
        if let Some(m) = &self.metrics {
            m.record_phase("obj_write_tree", t0.elapsed());
        }
        Ok(TreeId::from_bytes(&tree_id))
    }

    async fn read_commit(&self, id: &CommitId) -> BackendResult<JjCommit> {
        if *id == self.root_commit_id {
            return Ok(make_root_commit(
                self.root_change_id.clone(),
                self.empty_tree_id.clone(),
            ));
        }
        let mut proto_commit = self
            .stores
            .objects
            .get_commit(&self.project_id, id.as_bytes())
            .await
            .map_err(|e| BackendError::Other(Box::new(e)))?
            .ok_or_else(|| BackendError::ObjectNotFound {
                object_type: "commit".to_string(),
                hash: id.hex(),
                source: "commit not found".into(),
            })?;
        if proto_commit.commit_id.is_empty() {
            proto_commit.commit_id = id.as_bytes().to_vec();
        }
        let (truncate_to_root, next_depth) = if self.max_index_commits > 0 {
            let mut st = self.walk_state.lock();
            if st.shallow_boundary.contains(id) {
                (true, 0)
            } else if st.known_commits.contains(id) {
                let d = st.parent_depth.get(id).copied().unwrap_or(0);
                (false, d.saturating_add(1))
            } else if let Some(&d) = st.parent_depth.get(id) {
                if st.walk_visited >= self.max_index_commits {
                    st.shallow_boundary.insert(id.clone());
                    (true, 0)
                } else {
                    st.walk_visited += 1;
                    st.known_commits.insert(id.clone());
                    (false, d.saturating_add(1))
                }
            } else {
                // Fresh walk root (for example OpenWorkspace base_commit or a foreign merge tip).
                st.walk_visited = 1;
                st.known_commits.insert(id.clone());
                (false, 1)
            }
        } else {
            (false, 0)
        };
        // Shallow imports (e.g. `git-import --max-commits N` or `git clone --depth 1`) and
        // bounded cold-index horizons on multi-million-commit repositories preserve exact Git
        // `parent_commit_ids` in `ObjectStore` for 1:1 Git SHA-1 parity. When handing the commit
        // to `jj-lib` (whose `DefaultIndexStore` walks all parents), map any absent or horizon
        // boundary parent to `root_commit_id` (deduplicated) without mutating stored bytes.
        let mut resolved_parents: Vec<CommitId> =
            Vec::with_capacity(proto_commit.parent_commit_ids.len().max(1));
        if truncate_to_root {
            resolved_parents.push(self.root_commit_id.clone());
        } else {
            for parent_bytes in &proto_commit.parent_commit_ids {
                let mapped = if parent_bytes.as_slice() == self.root_commit_id.as_bytes() {
                    self.root_commit_id.clone()
                } else if self
                    .stores
                    .objects
                    .get_commit(&self.project_id, parent_bytes)
                    .await
                    .map_err(|e| BackendError::Other(Box::new(e)))?
                    .is_some()
                {
                    CommitId::from_bytes(parent_bytes)
                } else {
                    self.root_commit_id.clone()
                };
                if !resolved_parents.contains(&mapped) {
                    resolved_parents.push(mapped);
                }
            }
            if resolved_parents.is_empty() {
                resolved_parents.push(self.root_commit_id.clone());
            }
            if self.max_index_commits > 0 {
                let mut st = self.walk_state.lock();
                for parent in &resolved_parents {
                    if *parent != self.root_commit_id
                        && !st.known_commits.contains(parent)
                        && !st.shallow_boundary.contains(parent)
                    {
                        st.parent_depth
                            .entry(parent.clone())
                            .and_modify(|cur| *cur = (*cur).min(next_depth))
                            .or_insert(next_depth);
                    }
                }
            }
        }
        let mut jj_commit = jj_commit_from_proto(proto_commit);
        jj_commit.parents = resolved_parents;
        Ok(jj_commit)
    }

    async fn write_commit(
        &self,
        mut commit: JjCommit,
        _sign_with: Option<&mut SigningFn>,
    ) -> BackendResult<(CommitId, JjCommit)> {
        let t0 = Instant::now();
        // Align timestamps to whole seconds to match Git commit wire representation 1:1.
        commit.author.timestamp.timestamp.0 =
            commit.author.timestamp.timestamp.0.div_euclid(1000) * 1000;
        commit.committer.timestamp.timestamp.0 =
            commit.committer.timestamp.timestamp.0.div_euclid(1000) * 1000;

        let mut proto_commit = jj_commit_to_proto(&commit);
        // Conflicted commits get upstream jj's synthetic `.jjconflict-*` tree as their Git `tree`
        // header; the README blob and that tree are persisted so the Git object graph is complete.
        let (git_bytes, commit_id_bytes) =
            crate::hash_utils::serialize_and_hash_git_commit_in_store(
                &*self.stores.objects,
                &self.project_id,
                self.format,
                &proto_commit,
                true,
            )
            .await
            .map_err(|e| BackendError::Other(Box::new(e)))?;
        proto_commit.commit_id = commit_id_bytes.clone();

        let now_ms = chrono::Utc::now().timestamp_millis();
        let extras = CommitExtras {
            project_id: self.project_id.clone(),
            commit_id: commit_id_bytes.clone(),
            change_id: commit.change_id.as_bytes().to_vec(),
            commit_proto: proto_commit,
            author_repo_id: self.attribution.author_repo_id.clone(),
            actor_sub: self.attribution.actor_sub.clone(),
            actor_uid: self.attribution.actor_uid.clone(),
            created_at_unix_ms: now_ms,
        };
        self.stores
            .objects
            .put_commit(&self.project_id, &commit_id_bytes, &git_bytes, &extras)
            .await
            .map_err(|e| BackendError::Other(Box::new(e)))?;

        if self.max_index_commits > 0 {
            let mut st = self.walk_state.lock();
            st.known_commits
                .insert(CommitId::from_bytes(&commit_id_bytes));
        }

        if let Some(m) = &self.metrics {
            m.record_phase("obj_write_commit", t0.elapsed());
        }
        Ok((CommitId::from_bytes(&commit_id_bytes), commit))
    }

    fn get_copy_records(
        &self,
        _paths: Option<&[RepoPathBuf]>,
        _root: &CommitId,
        _head: &CommitId,
    ) -> BackendResult<BoxStream<'_, BackendResult<CopyRecord>>> {
        Ok(stream::empty().boxed())
    }

    fn gc(&self, _index: &dyn Index, _keep_newer: SystemTime) -> BackendResult<()> {
        Ok(())
    }
}

pub struct InProcessJjOpStore {
    repo_id: String,
    format: ProjectFormat,
    stores: Stores,
    metrics: Option<Arc<MetricsRegistry>>,
    root_op_id: OperationId,
}

impl Debug for InProcessJjOpStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InProcessJjOpStore")
            .field("repo_id", &self.repo_id)
            .finish()
    }
}

impl InProcessJjOpStore {
    pub fn new(repo_id: String, format: ProjectFormat, stores: Stores) -> Self {
        Self::with_metrics(repo_id, format, stores, None)
    }

    pub fn with_metrics(
        repo_id: String,
        format: ProjectFormat,
        stores: Stores,
        metrics: Option<Arc<MetricsRegistry>>,
    ) -> Self {
        Self {
            repo_id,
            format,
            stores,
            metrics,
            root_op_id: OperationId::from_bytes(&ROOT_OPERATION_ID_BYTES),
        }
    }
}

pub fn ref_target_to_proto(target: &JjRefTarget) -> ProtoRefTarget {
    let removes = target
        .removed_ids()
        .map(|id| RefTargetTerm {
            commit_id: id.as_bytes().to_vec(),
        })
        .collect();
    let adds = target
        .added_ids()
        .map(|id| RefTargetTerm {
            commit_id: id.as_bytes().to_vec(),
        })
        .collect();
    ProtoRefTarget { removes, adds }
}

pub fn ref_target_from_proto(target: &ProtoRefTarget) -> JjRefTarget {
    let removed = target
        .removes
        .iter()
        .map(|t| CommitId::from_bytes(&t.commit_id));
    let added = target
        .adds
        .iter()
        .map(|t| CommitId::from_bytes(&t.commit_id));
    JjRefTarget::from_legacy_form(removed, added)
}

pub fn jj_operation_to_proto(op: &JjOperation) -> ProtoOperation {
    let metadata = ProtoOperationMetadata {
        start_time_millis: op.metadata.time.start.timestamp.0,
        end_time_millis: op.metadata.time.end.timestamp.0,
        description: op.metadata.description.clone(),
        hostname: op.metadata.hostname.clone(),
        username: op.metadata.username.clone(),
        is_snapshot: op.metadata.is_snapshot,
        workspace_name: op
            .metadata
            .workspace_name
            .as_ref()
            .map(|w| w.as_str().to_string()),
        attributes: op
            .metadata
            .attributes
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
    };
    let commit_predecessors = match &op.commit_predecessors {
        Some(map) => map
            .iter()
            .map(|(k, v)| CommitPredecessors {
                commit_id: k.as_bytes().to_vec(),
                predecessor_ids: v.iter().map(|id| id.as_bytes().to_vec()).collect(),
            })
            .collect(),
        None => Vec::new(),
    };
    ProtoOperation {
        view_id: op.view_id.as_bytes().to_vec(),
        parents: op.parents.iter().map(|p| p.as_bytes().to_vec()).collect(),
        metadata: Some(metadata),
        commit_predecessors,
        commit_predecessors_set: op.commit_predecessors.is_some(),
    }
}

pub fn jj_operation_from_proto(mut op: ProtoOperation) -> JjOperation {
    let meta = op.metadata.take().unwrap_or_default();
    let start = Timestamp {
        timestamp: MillisSinceEpoch(meta.start_time_millis),
        tz_offset: 0,
    };
    let end = Timestamp {
        timestamp: MillisSinceEpoch(meta.end_time_millis),
        tz_offset: 0,
    };
    let metadata = JjOperationMetadata {
        time: TimestampRange { start, end },
        description: meta.description,
        hostname: meta.hostname,
        username: meta.username,
        is_snapshot: meta.is_snapshot,
        workspace_name: meta.workspace_name.map(WorkspaceNameBuf::from),
        attributes: meta.attributes.into_iter().collect(),
    };
    let commit_predecessors = if op.commit_predecessors_set {
        let mut map = BTreeMap::new();
        for p in op.commit_predecessors {
            let k = CommitId::from_bytes(&p.commit_id);
            let v = p
                .predecessor_ids
                .iter()
                .map(|id| CommitId::from_bytes(id))
                .collect();
            map.insert(k, v);
        }
        Some(map)
    } else {
        None
    };
    JjOperation {
        view_id: ViewId::from_bytes(&op.view_id),
        parents: op
            .parents
            .iter()
            .map(|p| OperationId::from_bytes(p))
            .collect(),
        metadata,
        commit_predecessors,
    }
}

pub fn jj_view_to_proto(view: &JjView) -> ProtoView {
    let head_ids = view
        .head_ids
        .iter()
        .map(|id| id.as_bytes().to_vec())
        .collect();
    let wc_commit_ids = view
        .wc_commit_ids
        .iter()
        .map(|(k, v)| (k.as_str().to_string(), v.as_bytes().to_vec()))
        .collect();
    let local_bookmarks = view
        .local_bookmarks
        .iter()
        .map(|(k, v)| (k.as_str().to_string(), ref_target_to_proto(v)))
        .collect();
    let mut remote_bookmarks = HashMap::new();
    for (remote_name, remote_view) in &view.remote_views {
        for (bookmark_name, remote_ref) in &remote_view.bookmarks {
            let key = format!("{}@{}", bookmark_name.as_str(), remote_name.as_str());
            remote_bookmarks.insert(
                key,
                ProtoRemoteRef {
                    target: Some(ref_target_to_proto(&remote_ref.target)),
                    is_tracked: remote_ref.state == RemoteRefState::Tracked,
                },
            );
        }
    }
    ProtoView {
        head_ids,
        wc_commit_ids,
        local_bookmarks,
        remote_bookmarks,
    }
}

pub fn jj_view_from_proto(view: ProtoView) -> JjView {
    let head_ids = view
        .head_ids
        .iter()
        .map(|id| CommitId::from_bytes(id))
        .collect::<HashSet<_>>();
    let wc_commit_ids = view
        .wc_commit_ids
        .into_iter()
        .map(|(k, v)| (WorkspaceNameBuf::from(k), CommitId::from_bytes(&v)))
        .collect();
    let local_bookmarks = view
        .local_bookmarks
        .iter()
        .map(|(k, v)| (RefNameBuf::from(k.as_str()), ref_target_from_proto(v)))
        .collect();
    let mut remote_views: BTreeMap<RemoteNameBuf, RemoteView> = BTreeMap::new();
    for (key, remote_ref_proto) in &view.remote_bookmarks {
        let remote_ref = JjRemoteRef {
            target: remote_ref_proto
                .target
                .as_ref()
                .map(ref_target_from_proto)
                .unwrap_or_else(JjRefTarget::absent),
            state: if remote_ref_proto.is_tracked {
                RemoteRefState::Tracked
            } else {
                RemoteRefState::New
            },
        };
        if let Some((b_str, r_str)) = key.rsplit_once('@') {
            remote_views
                .entry(RemoteNameBuf::from(r_str))
                .or_default()
                .bookmarks
                .insert(RefNameBuf::from(b_str), remote_ref);
        }
    }
    JjView {
        head_ids,
        wc_commit_ids,
        local_bookmarks,
        local_tags: BTreeMap::new(),
        remote_views,
        git_refs: BTreeMap::new(),
        git_head: JjRefTarget::absent(),
    }
}

#[async_trait]
impl JjOpStore for InProcessJjOpStore {
    fn name(&self) -> &str {
        "commit_store"
    }

    fn root_operation_id(&self) -> &OperationId {
        &self.root_op_id
    }

    async fn read_view(&self, id: &ViewId) -> OpStoreResult<JjView> {
        let t0 = Instant::now();
        if let Some(proto_view) = self
            .stores
            .ops
            .get_view(&self.repo_id, id.as_bytes())
            .await
            .map_err(|e| OpStoreError::Other(Box::new(e)))?
        {
            if let Some(m) = &self.metrics {
                m.record_phase("op_read_view", t0.elapsed());
            }
            return Ok(jj_view_from_proto(proto_view));
        }
        if id.as_bytes() == ROOT_VIEW_ID_BYTES {
            let root_commit = CommitId::from_bytes(&root_commit_id_bytes(self.format));
            let mut head_ids = HashSet::new();
            head_ids.insert(root_commit);
            if let Some(m) = &self.metrics {
                m.record_phase("op_read_view", t0.elapsed());
            }
            return Ok(JjView {
                head_ids,
                wc_commit_ids: BTreeMap::new(),
                local_bookmarks: BTreeMap::new(),
                local_tags: BTreeMap::new(),
                remote_views: BTreeMap::new(),
                git_refs: BTreeMap::new(),
                git_head: JjRefTarget::absent(),
            });
        }
        Err(OpStoreError::ObjectNotFound {
            object_type: "view".to_string(),
            hash: id.hex(),
            source: "view not found".into(),
        })
    }

    async fn write_view(&self, contents: &JjView) -> OpStoreResult<ViewId> {
        let t0 = Instant::now();
        let proto = jj_view_to_proto(contents);
        let view_id = hash_view(&proto);
        self.stores
            .ops
            .put_view(&self.repo_id, &view_id, &proto)
            .await
            .map_err(|e| OpStoreError::Other(Box::new(e)))?;
        if let Some(m) = &self.metrics {
            m.record_phase("op_write_view", t0.elapsed());
        }
        Ok(ViewId::from_bytes(&view_id))
    }

    async fn read_operation(&self, id: &OperationId) -> OpStoreResult<JjOperation> {
        let t0 = Instant::now();
        if let Some(proto_op) = self
            .stores
            .ops
            .get_operation(&self.repo_id, id.as_bytes())
            .await
            .map_err(|e| OpStoreError::Other(Box::new(e)))?
        {
            if let Some(m) = &self.metrics {
                m.record_phase("op_read_op", t0.elapsed());
            }
            return Ok(jj_operation_from_proto(proto_op));
        }
        if id.as_bytes() == ROOT_OPERATION_ID_BYTES {
            let root_op = ProtoOperation {
                view_id: ROOT_VIEW_ID_BYTES.to_vec(),
                parents: Vec::new(),
                metadata: Some(ProtoOperationMetadata {
                    start_time_millis: 0,
                    end_time_millis: 0,
                    description: "root()".to_string(),
                    is_snapshot: false,
                    workspace_name: None,
                    hostname: String::new(),
                    username: String::new(),
                    attributes: HashMap::new(),
                }),
                commit_predecessors: Vec::new(),
                commit_predecessors_set: true,
            };
            if let Some(m) = &self.metrics {
                m.record_phase("op_read_op", t0.elapsed());
            }
            return Ok(jj_operation_from_proto(root_op));
        }
        Err(OpStoreError::ObjectNotFound {
            object_type: "operation".to_string(),
            hash: id.hex(),
            source: "operation not found".into(),
        })
    }

    async fn write_operation(&self, contents: &JjOperation) -> OpStoreResult<OperationId> {
        let t0 = Instant::now();
        let proto = jj_operation_to_proto(contents);
        let op_id = hash_operation(&proto);
        self.stores
            .ops
            .put_operation(&self.repo_id, &op_id, &proto)
            .await
            .map_err(|e| OpStoreError::Other(Box::new(e)))?;
        if let Some(m) = &self.metrics {
            m.record_phase("op_write_op", t0.elapsed());
        }
        Ok(OperationId::from_bytes(&op_id))
    }

    async fn resolve_operation_id_prefix(
        &self,
        prefix: &HexPrefix,
    ) -> OpStoreResult<PrefixResolution<OperationId>> {
        if prefix.matches(&self.root_op_id) {
            Ok(PrefixResolution::SingleMatch(self.root_op_id.clone()))
        } else {
            Ok(PrefixResolution::NoMatch)
        }
    }

    async fn gc(&self, _head_ids: &[OperationId], _keep_newer: SystemTime) -> OpStoreResult<()> {
        Ok(())
    }
}

struct NoOpHeadsLock;
impl OpHeadsStoreLock for NoOpHeadsLock {}

pub struct InProcessJjOpHeadsStore {
    repo_id: String,
    stores: Stores,
    metrics: Option<Arc<MetricsRegistry>>,
}

impl Debug for InProcessJjOpHeadsStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InProcessJjOpHeadsStore")
            .field("repo_id", &self.repo_id)
            .finish()
    }
}

impl InProcessJjOpHeadsStore {
    pub fn new(repo_id: String, stores: Stores) -> Self {
        Self::with_metrics(repo_id, stores, None)
    }

    pub fn with_metrics(
        repo_id: String,
        stores: Stores,
        metrics: Option<Arc<MetricsRegistry>>,
    ) -> Self {
        Self {
            repo_id,
            stores,
            metrics,
        }
    }
}

#[async_trait]
impl JjOpHeadsStore for InProcessJjOpHeadsStore {
    fn name(&self) -> &str {
        "commit_store"
    }

    async fn update_op_heads(
        &self,
        old_ids: &[OperationId],
        new_id: &OperationId,
    ) -> Result<(), OpHeadsStoreError> {
        let t0 = Instant::now();
        let old_vec: Vec<Vec<u8>> = old_ids.iter().map(|id| id.as_bytes().to_vec()).collect();
        self.stores
            .op_heads
            .update_op_heads(&self.repo_id, &old_vec, new_id.as_bytes())
            .await
            .map_err(|e| OpHeadsStoreError::Write {
                new_op_id: new_id.clone(),
                source: Box::new(e),
            })?;
        if let Some(m) = &self.metrics {
            m.record_phase("op_update_heads", t0.elapsed());
        }
        Ok(())
    }

    async fn get_op_heads(&self) -> Result<Vec<OperationId>, OpHeadsStoreError> {
        let t0 = Instant::now();
        let raw = self
            .stores
            .op_heads
            .get_op_heads(&self.repo_id)
            .await
            .map_err(|e| OpHeadsStoreError::Read(Box::new(e)))?;
        if let Some(m) = &self.metrics {
            m.record_phase("op_get_heads", t0.elapsed());
        }
        if raw.is_empty() {
            Ok(vec![OperationId::from_bytes(&ROOT_OPERATION_ID_BYTES)])
        } else {
            Ok(raw
                .into_iter()
                .map(|b| OperationId::from_bytes(&b))
                .collect())
        }
    }

    async fn lock(&self) -> Result<Box<dyn OpHeadsStoreLock + '_>, OpHeadsStoreError> {
        Ok(Box::new(NoOpHeadsLock))
    }
}

/// Scoped `jj-lib` `OpHeadsStore` wrapper used strictly during server-side reconciliation so
/// `RepoLoader::load_at_head()` merges the exact cap-validated sorted `expected_heads` snapshot
/// and commits via exact-order `compare_and_swap_op_heads` instead of unconditional
/// `update_op_heads` (preventing competing reconcilers from amplifying forks).
struct CasJjOpHeadsStore {
    repo_id: String,
    expected_heads: Vec<Vec<u8>>,
    stores: Stores,
    metrics: Option<Arc<MetricsRegistry>>,
    cas_conflict: Arc<AtomicBool>,
}

impl Debug for CasJjOpHeadsStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CasJjOpHeadsStore")
            .field("repo_id", &self.repo_id)
            .field("expected_heads", &self.expected_heads.len())
            .finish()
    }
}

#[async_trait]
impl JjOpHeadsStore for CasJjOpHeadsStore {
    fn name(&self) -> &str {
        "commit_store_cas"
    }

    async fn update_op_heads(
        &self,
        _old_ids: &[OperationId],
        new_id: &OperationId,
    ) -> Result<(), OpHeadsStoreError> {
        let t0 = Instant::now();
        let res = self
            .stores
            .op_heads
            .compare_and_swap_op_heads(&self.repo_id, &self.expected_heads, new_id.as_bytes())
            .await;
        if let Some(m) = &self.metrics {
            m.record_phase("op_cas_heads", t0.elapsed());
        }
        match res {
            Ok(()) => Ok(()),
            Err(err @ StoreError::SerializationConflict(_)) => {
                self.cas_conflict.store(true, Ordering::SeqCst);
                Err(OpHeadsStoreError::Write {
                    new_op_id: new_id.clone(),
                    source: Box::new(err),
                })
            }
            Err(err) => Err(OpHeadsStoreError::Write {
                new_op_id: new_id.clone(),
                source: Box::new(err),
            }),
        }
    }

    async fn get_op_heads(&self) -> Result<Vec<OperationId>, OpHeadsStoreError> {
        Ok(self
            .expected_heads
            .iter()
            .map(|b| OperationId::from_bytes(b))
            .collect())
    }

    async fn lock(&self) -> Result<Box<dyn OpHeadsStoreLock + '_>, OpHeadsStoreError> {
        Ok(Box::new(NoOpHeadsLock))
    }
}

pub fn build_server_user_settings(
    author_name: &str,
    author_email: &str,
) -> StoreResult<UserSettings> {
    static BASE_CONFIG: OnceLock<StackedConfig> = OnceLock::new();
    let mut config = BASE_CONFIG
        .get_or_init(StackedConfig::with_defaults)
        .clone();
    let escaped_name = author_name.replace('\'', "");
    let escaped_email = author_email.replace('\'', "");
    let mut layer = ConfigLayer::empty(ConfigSource::User);
    layer
        .set_value("user.name", escaped_name.as_str())
        .map_err(|e| StoreError::Internal(format!("config set user.name error: {e}")))?;
    layer
        .set_value("user.email", escaped_email.as_str())
        .map_err(|e| StoreError::Internal(format!("config set user.email error: {e}")))?;
    layer
        .set_value("operation.hostname", "jj-server")
        .map_err(|e| StoreError::Internal(format!("config set operation.hostname error: {e}")))?;
    layer
        .set_value("operation.username", escaped_name.as_str())
        .map_err(|e| StoreError::Internal(format!("config set operation.username error: {e}")))?;
    config.add_layer(layer);
    UserSettings::from_config(config)
        .map_err(|e| StoreError::Internal(format!("user settings error: {e}")))
}

pub fn create_repo_loader(
    stores: &Stores,
    project_id: &str,
    repo_id: &str,
    format: ProjectFormat,
    attribution: CommitWriteAttribution,
    user_settings: &UserSettings,
    index_base_dir: &Path,
) -> StoreResult<RepoLoader> {
    create_repo_loader_with_metrics(
        stores,
        project_id,
        repo_id,
        format,
        attribution,
        user_settings,
        index_base_dir,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn create_repo_loader_with_metrics(
    stores: &Stores,
    project_id: &str,
    repo_id: &str,
    format: ProjectFormat,
    attribution: CommitWriteAttribution,
    user_settings: &UserSettings,
    index_base_dir: &Path,
    metrics: Option<Arc<MetricsRegistry>>,
) -> StoreResult<RepoLoader> {
    let op_heads_store: Arc<dyn JjOpHeadsStore> = Arc::new(InProcessJjOpHeadsStore::with_metrics(
        repo_id.to_string(),
        stores.clone(),
        metrics.clone(),
    ));
    create_repo_loader_with_op_heads_store(
        stores,
        project_id,
        repo_id,
        format,
        attribution,
        user_settings,
        index_base_dir,
        metrics,
        op_heads_store,
    )
}

#[allow(clippy::too_many_arguments)]
fn create_repo_loader_with_op_heads_store(
    stores: &Stores,
    project_id: &str,
    repo_id: &str,
    format: ProjectFormat,
    attribution: CommitWriteAttribution,
    user_settings: &UserSettings,
    index_base_dir: &Path,
    metrics: Option<Arc<MetricsRegistry>>,
    op_heads_store: Arc<dyn JjOpHeadsStore>,
) -> StoreResult<RepoLoader> {
    let t_idx = Instant::now();
    let signer = Signer::from_settings(user_settings)
        .map_err(|e| StoreError::Internal(format!("signer init error: {e}")))?;
    let merge_options = jj_lib::tree_merge::MergeOptions::from_settings(user_settings)
        .map_err(|e| StoreError::Internal(format!("merge options error: {e}")))?;
    let backend = Box::new(InProcessJjBackend::with_metrics(
        project_id.to_string(),
        format,
        attribution,
        stores.clone(),
        metrics.clone(),
    ));
    let store = JjStore::new(backend, signer, merge_options);
    let op_store: Arc<dyn JjOpStore> = Arc::new(InProcessJjOpStore::with_metrics(
        repo_id.to_string(),
        format,
        stores.clone(),
        metrics.clone(),
    ));

    let repo_index_dir = index_base_dir.join(hex::encode(compute_repo_key(repo_id)));
    std::fs::create_dir_all(&repo_index_dir)
        .map_err(|e| StoreError::Internal(format!("mkdir index dir: {e}")))?;
    let index_store: Arc<dyn IndexStore> = if repo_index_dir.join("segments").exists() {
        Arc::new(DefaultIndexStore::load(&repo_index_dir))
    } else {
        let idx = DefaultIndexStore::init(&repo_index_dir)
            .map_err(|e| StoreError::Internal(format!("init index store: {e}")))?;
        Arc::new(idx)
    };

    let submodule_dir = index_base_dir.join("submodules");
    std::fs::create_dir_all(&submodule_dir)
        .map_err(|e| StoreError::Internal(format!("mkdir submodule dir: {e}")))?;
    let submodule_store = Arc::new(DefaultSubmoduleStore::load(&submodule_dir));
    if let Some(m) = &metrics {
        m.record_phase("repo_index_init", t_idx.elapsed());
    }

    Ok(RepoLoader::new(
        user_settings.clone(),
        store,
        op_store,
        op_heads_store,
        index_store,
        submodule_store,
    ))
}

async fn load_repo_at_exact_op_id(
    loader: &RepoLoader,
    repo_id: &str,
    op_id_bytes: &[u8],
) -> StoreResult<Arc<ReadonlyRepo>> {
    let op_id = OperationId::from_bytes(op_id_bytes);
    if op_id_bytes == ROOT_OPERATION_ID_BYTES {
        if let Ok(op) = loader.load_operation(&op_id).await {
            if let Ok(repo) = loader.load_at(&op).await {
                return Ok(repo);
            }
        }
        return loader
            .load_at_head()
            .await
            .map_err(|e| StoreError::Internal(format!("failed to load root repo {repo_id}: {e}")));
    }
    let op = loader.load_operation(&op_id).await.map_err(|e| {
        StoreError::Internal(format!(
            "failed to load operation {} for repo {repo_id}: {e}",
            hex::encode(op_id_bytes)
        ))
    })?;
    loader.load_at(&op).await.map_err(|e| {
        StoreError::Internal(format!(
            "failed to load repo {repo_id} at operation {}: {e}",
            hex::encode(op_id_bytes)
        ))
    })
}

/// Explicitly reconciles live operation heads for `repo_id` using bounded ancestry analysis and
/// exact-order CAS (`compare_and_swap_op_heads`):
/// - Single-head fast path returns immediately with zero `jj-lib` work and zero write transaction.
/// - Enforces caps of `256` heads, `100_000` parent edges, and `200_000` propagation steps
///   (returning `StoreError::FailedPrecondition` above cap for client-side fallback).
/// - Ancestor-only multi-head states prune superseded ancestors directly via CAS without creating a
///   merge operation.
/// - True divergent siblings run `jj-lib`'s 3-way view merge and publish via CAS.
/// - Retries CAS race (`SerializationConflict` / gRPC `ABORTED`) up to 3 total attempts with
///   randomized exponential backoff (`50ms..=30s`); fails immediately on non-race errors.
#[allow(clippy::too_many_arguments)]
pub async fn reconcile_op_heads(
    stores: &Stores,
    project_id: &str,
    repo_id: &str,
    format: ProjectFormat,
    attribution: CommitWriteAttribution,
    user_settings: &UserSettings,
    index_base_dir: &Path,
    metrics: Option<Arc<MetricsRegistry>>,
) -> StoreResult<ReconcileOpHeadsOutcome> {
    for attempt in 0..RECONCILE_MAX_ATTEMPTS {
        let t_heads = Instant::now();
        let raw_heads = stores.op_heads.get_op_heads(repo_id).await?;
        if let Some(m) = &metrics {
            m.record_phase("op_get_heads", t_heads.elapsed());
        }
        if raw_heads.is_empty() {
            return Err(StoreError::FailedPrecondition(
                "repository has no persisted op heads to reconcile".into(),
            ));
        }
        // Single-head fast path: zero jj-lib work and zero write transaction.
        if let [single] = raw_heads.as_slice() {
            return Ok(ReconcileOpHeadsOutcome {
                op_head_id: single.clone(),
                reconciled: false,
                merged_head_count: 1,
            });
        }
        if raw_heads.len() > MAX_RECONCILE_OP_HEADS {
            return Err(cap_exceeded_err(&format!(
                "op head count {} exceeds server cap ({MAX_RECONCILE_OP_HEADS})",
                raw_heads.len()
            )));
        }

        let head_count = raw_heads.len() as u32;
        match analyze_op_heads_ancestry(&*stores.ops, repo_id, &raw_heads).await? {
            AncestryAnalysis::SingleDominator(winner) => {
                match stores
                    .op_heads
                    .compare_and_swap_op_heads(repo_id, &raw_heads, &winner)
                    .await
                {
                    Ok(()) => {
                        return Ok(ReconcileOpHeadsOutcome {
                            op_head_id: winner,
                            reconciled: true,
                            merged_head_count: head_count,
                        });
                    }
                    Err(StoreError::SerializationConflict(msg)) => {
                        if attempt + 1 < RECONCILE_MAX_ATTEMPTS {
                            tracing::debug!(
                                repo_id,
                                attempt,
                                error = %msg,
                                "retrying ancestor-prune CAS reconciliation"
                            );
                            tokio::time::sleep(reconcile_retry_backoff(attempt)).await;
                            continue;
                        }
                        return Err(StoreError::SerializationConflict(msg));
                    }
                    Err(err) => return Err(err),
                }
            }
            AncestryAnalysis::Divergent => {
                let cas_conflict = Arc::new(AtomicBool::new(false));
                let cas_op_heads: Arc<dyn JjOpHeadsStore> = Arc::new(CasJjOpHeadsStore {
                    repo_id: repo_id.to_string(),
                    expected_heads: raw_heads,
                    stores: stores.clone(),
                    metrics: metrics.clone(),
                    cas_conflict: cas_conflict.clone(),
                });
                let cas_loader = create_repo_loader_with_op_heads_store(
                    stores,
                    project_id,
                    repo_id,
                    format,
                    attribution.clone(),
                    user_settings,
                    index_base_dir,
                    metrics.clone(),
                    cas_op_heads,
                )?;
                match cas_loader.load_at_head().await {
                    Ok(merged_repo) => {
                        return Ok(ReconcileOpHeadsOutcome {
                            op_head_id: merged_repo.op_id().as_bytes().to_vec(),
                            reconciled: true,
                            merged_head_count: head_count,
                        });
                    }
                    Err(err) if cas_conflict.load(Ordering::SeqCst) => {
                        if attempt + 1 < RECONCILE_MAX_ATTEMPTS {
                            tracing::debug!(
                                repo_id,
                                attempt,
                                error = %err,
                                "retrying divergent CAS reconciliation after ABORTED"
                            );
                            tokio::time::sleep(reconcile_retry_backoff(attempt)).await;
                            continue;
                        }
                        return Err(StoreError::SerializationConflict(format!(
                            "reconcile_op_heads lost CAS race after {RECONCILE_MAX_ATTEMPTS} attempts on repo {repo_id:?}: {err}"
                        )));
                    }
                    Err(err) => {
                        return Err(StoreError::Internal(format!(
                            "failed to load and reconcile repo {repo_id} at head: {err}"
                        )));
                    }
                }
            }
        }
    }
    unreachable!()
}

/// Loads `repo_id` at head, using the zero-write fast path for a single head and bounded
/// CAS-guarded reconciliation when multiple divergent operation heads are present.
pub async fn load_and_reconcile_repo_at_head(
    stores: &Stores,
    project_id: &str,
    repo_id: &str,
    format: ProjectFormat,
    attribution: CommitWriteAttribution,
    user_settings: &UserSettings,
    index_base_dir: &Path,
) -> StoreResult<Arc<ReadonlyRepo>> {
    load_and_reconcile_repo_at_head_with_metrics(
        stores,
        project_id,
        repo_id,
        format,
        attribution,
        user_settings,
        index_base_dir,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn load_and_reconcile_repo_at_head_with_cache(
    stores: &Stores,
    project_id: &str,
    repo_id: &str,
    format: ProjectFormat,
    attribution: CommitWriteAttribution,
    author_name: &str,
    author_email: &str,
    index_base_dir: &Path,
    metrics: Option<Arc<MetricsRegistry>>,
    repo_cache: Option<&RepoCache>,
) -> StoreResult<Arc<ReadonlyRepo>> {
    let t_heads = Instant::now();
    let heads = stores.op_heads.get_op_heads(repo_id).await?;
    if let Some(m) = &metrics {
        m.record_phase("op_get_heads", t_heads.elapsed());
    }
    if let (Some(cache), [single_head]) = (repo_cache, heads.as_slice()) {
        if let Some(cached) = cache.get(
            repo_id,
            single_head,
            author_name,
            author_email,
            &attribution,
        ) {
            return Ok(cached);
        }
    }

    let user_settings = build_server_user_settings(author_name, author_email)?;
    let target_op_id = if let [single_head] = heads.as_slice() {
        single_head.clone()
    } else {
        reconcile_op_heads(
            stores,
            project_id,
            repo_id,
            format,
            attribution.clone(),
            &user_settings,
            index_base_dir,
            metrics.clone(),
        )
        .await?
        .op_head_id
    };

    load_repo_at_op_id_with_cache(
        stores,
        project_id,
        repo_id,
        format,
        attribution,
        author_name,
        author_email,
        index_base_dir,
        &target_op_id,
        metrics,
        repo_cache,
    )
    .await
}

/// Loads `repo_id` at an explicit persisted operation ID using the lock-free additive
/// `OpHeadsStore`, bypassing CAS reconciliation so concurrent writers that lose a CAS race
/// during a multi-writer burst can still publish additive sibling ops without fork amplification.
#[allow(clippy::too_many_arguments)]
pub async fn load_repo_at_op_id_with_cache(
    stores: &Stores,
    project_id: &str,
    repo_id: &str,
    format: ProjectFormat,
    attribution: CommitWriteAttribution,
    author_name: &str,
    author_email: &str,
    index_base_dir: &Path,
    target_op_id: &[u8],
    metrics: Option<Arc<MetricsRegistry>>,
    repo_cache: Option<&RepoCache>,
) -> StoreResult<Arc<ReadonlyRepo>> {
    if let Some(cache) = repo_cache {
        if let Some(cached) = cache.get(
            repo_id,
            target_op_id,
            author_name,
            author_email,
            &attribution,
        ) {
            return Ok(cached);
        }
    }
    let user_settings = build_server_user_settings(author_name, author_email)?;
    let t_load = Instant::now();
    // Always construct the returned ReadonlyRepo with the lock-free additive OpHeadsStore so
    // subsequent caller transactions commit via additive update_op_heads, never CAS.
    let loader = create_repo_loader_with_metrics(
        stores,
        project_id,
        repo_id,
        format,
        attribution.clone(),
        &user_settings,
        index_base_dir,
        metrics.clone(),
    )?;
    let repo = load_repo_at_exact_op_id(&loader, repo_id, target_op_id).await?;
    if let Some(m) = &metrics {
        m.record_phase("repo_load_at_head", t_load.elapsed());
    }
    if let Some(cache) = repo_cache {
        cache.insert(
            repo_id,
            repo.op_id().as_bytes(),
            author_name,
            author_email,
            &attribution,
            repo.clone(),
        );
    }
    Ok(repo)
}

#[allow(clippy::too_many_arguments)]
pub async fn load_and_reconcile_repo_at_head_with_metrics(
    stores: &Stores,
    project_id: &str,
    repo_id: &str,
    format: ProjectFormat,
    attribution: CommitWriteAttribution,
    user_settings: &UserSettings,
    index_base_dir: &Path,
    metrics: Option<Arc<MetricsRegistry>>,
) -> StoreResult<Arc<ReadonlyRepo>> {
    let t_load = Instant::now();
    let outcome = reconcile_op_heads(
        stores,
        project_id,
        repo_id,
        format,
        attribution.clone(),
        user_settings,
        index_base_dir,
        metrics.clone(),
    )
    .await?;
    let loader = create_repo_loader_with_metrics(
        stores,
        project_id,
        repo_id,
        format,
        attribution,
        user_settings,
        index_base_dir,
        metrics.clone(),
    )?;
    let repo = load_repo_at_exact_op_id(&loader, repo_id, &outcome.op_head_id).await?;
    if let Some(m) = &metrics {
        m.record_phase("repo_load_at_head", t_load.elapsed());
    }
    let _ = (
        BackendInitError,
        BackendLoadError,
        RootOperationData {
            root_commit_id: CommitId::from_bytes(&root_commit_id_bytes(format)),
        },
        StoreFactories::empty,
        WorkspaceName::DEFAULT,
    );
    Ok(repo)
}

#[cfg(test)]
mod plain_git_commit_tests {
    use super::*;

    #[test]
    fn jj_commit_from_proto_derives_synthetic_change_id_for_plain_git_commits() {
        let git_commit_id = hex::decode("0123456789abcdef0123456789abcdef01234567").unwrap();
        let proto = ProtoCommit {
            commit_id: git_commit_id.clone(),
            change_id: Vec::new(),
            parent_commit_ids: vec![root_commit_id_bytes(ProjectFormat::Sha1)],
            root_tree_id: vec![empty_tree_id_bytes(ProjectFormat::Sha1)],
            description: "plain git commit\n".to_string(),
            ..Default::default()
        };
        let converted = jj_commit_from_proto(proto);
        assert_eq!(converted.change_id.as_bytes().len(), CHANGE_ID_LENGTH);
        assert_eq!(
            converted.change_id,
            jj_lib::git_backend::synthetic_change_id_from_git_commit_id(&CommitId::from_bytes(
                &git_commit_id
            ))
        );

        let explicit_change_id = vec![0x42u8; CHANGE_ID_LENGTH];
        let proto_with_change_id = ProtoCommit {
            commit_id: git_commit_id,
            change_id: explicit_change_id.clone(),
            parent_commit_ids: vec![root_commit_id_bytes(ProjectFormat::Sha1)],
            root_tree_id: vec![empty_tree_id_bytes(ProjectFormat::Sha1)],
            description: "jj commit\n".to_string(),
            ..Default::default()
        };
        let converted_explicit = jj_commit_from_proto(proto_with_change_id);
        assert_eq!(
            converted_explicit.change_id.as_bytes(),
            explicit_change_id.as_slice()
        );
    }

    #[tokio::test]
    async fn read_commit_maps_missing_shallow_boundary_parents_to_root_preserving_raw_store() {
        use crate::cas_mirror::build_cas_mirror;
        use crate::config::ServerConfig;
        use crate::metrics::MetricsRegistry;
        use crate::store::memory::MemoryStore;
        use crate::traits::ObjectStore;

        let metrics = MetricsRegistry::new();
        let cas_mirror = build_cas_mirror(&ServerConfig::default(), metrics.clone()).unwrap();
        let mem = MemoryStore::new(ProjectFormat::Sha1, cas_mirror, metrics);
        let stores = mem.clone().into_stores();
        let project_id = "shallow-test-proj";
        let backend = InProcessJjBackend::new(
            project_id.to_string(),
            ProjectFormat::Sha1,
            CommitWriteAttribution {
                author_repo_id: String::new(),
                actor_sub: None,
                actor_uid: None,
            },
            stores,
        );
        let root_id = CommitId::from_bytes(&root_commit_id_bytes(ProjectFormat::Sha1));

        let missing_p1 = hex::decode("1111111111111111111111111111111111111111").unwrap();
        let missing_p2 = hex::decode("2222222222222222222222222222222222222222").unwrap();
        let present_p = hex::decode("3333333333333333333333333333333333333333").unwrap();
        let shallow_single_id = hex::decode("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa").unwrap();
        let shallow_merge_both_missing_id =
            hex::decode("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb").unwrap();
        let shallow_merge_mixed_id =
            hex::decode("cccccccccccccccccccccccccccccccccccccccc").unwrap();

        let store_raw = |cid: &[u8], parents: Vec<Vec<u8>>| {
            let mem = mem.clone();
            let cid = cid.to_vec();
            async move {
                let proto = ProtoCommit {
                    commit_id: cid.clone(),
                    change_id: Vec::new(),
                    parent_commit_ids: parents,
                    root_tree_id: vec![empty_tree_id_bytes(ProjectFormat::Sha1)],
                    description: "shallow\n".to_string(),
                    ..Default::default()
                };
                let extras = CommitExtras {
                    project_id: project_id.to_string(),
                    commit_id: cid.clone(),
                    change_id: Vec::new(),
                    commit_proto: proto,
                    author_repo_id: String::new(),
                    actor_sub: None,
                    actor_uid: None,
                    created_at_unix_ms: 0,
                };
                mem.put_commit(project_id, &cid, b"raw-git-bytes", &extras)
                    .await
                    .unwrap();
            }
        };

        store_raw(&present_p, vec![root_commit_id_bytes(ProjectFormat::Sha1)]).await;
        store_raw(&shallow_single_id, vec![missing_p1.clone()]).await;
        store_raw(
            &shallow_merge_both_missing_id,
            vec![missing_p1.clone(), missing_p2.clone()],
        )
        .await;
        store_raw(
            &shallow_merge_mixed_id,
            vec![present_p.clone(), missing_p2.clone()],
        )
        .await;

        // 1. Single missing boundary parent maps to [root_commit_id], raw ObjectStore untouched.
        let single = backend
            .read_commit(&CommitId::from_bytes(&shallow_single_id))
            .await
            .unwrap();
        assert_eq!(single.parents, vec![root_id.clone()]);
        let raw_single = mem
            .get_commit(project_id, &shallow_single_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(raw_single.parent_commit_ids, vec![missing_p1.clone()]);

        // 2. Two missing boundary parents deduplicate to [root_commit_id].
        let both_missing = backend
            .read_commit(&CommitId::from_bytes(&shallow_merge_both_missing_id))
            .await
            .unwrap();
        assert_eq!(both_missing.parents, vec![root_id.clone()]);

        // 3. Present + missing boundary parent preserves present parent and maps missing to root.
        let mixed = backend
            .read_commit(&CommitId::from_bytes(&shallow_merge_mixed_id))
            .await
            .unwrap();
        assert_eq!(
            mixed.parents,
            vec![CommitId::from_bytes(&present_p), root_id]
        );
    }

    #[tokio::test]
    async fn bounded_index_walk_truncates_deep_history_and_allows_fresh_roots() {
        use crate::cas_mirror::build_cas_mirror;
        use crate::config::ServerConfig;
        use crate::store::MemoryStore;
        use crate::traits::ObjectStore as _;

        let metrics = MetricsRegistry::new();
        let cas_mirror = build_cas_mirror(&ServerConfig::default(), metrics.clone()).unwrap();
        let mem = MemoryStore::new(ProjectFormat::Sha1, cas_mirror, metrics);
        let stores = mem.clone().into_stores();
        let project_id = "deep-linux-proj";
        let empty_tree = empty_tree_id_bytes(ProjectFormat::Sha1);

        // Build a 10-commit linear historical chain c0 <- c1 <- ... <- c9.
        let mut chain: Vec<Vec<u8>> = Vec::new();
        for i in 0u8..10 {
            let mut oid = vec![0x10; 20];
            oid[19] = i;
            let parents = if i == 0 {
                Vec::new()
            } else {
                vec![chain[(i - 1) as usize].clone()]
            };
            let proto = ProtoCommit {
                commit_id: oid.clone(),
                change_id: Vec::new(),
                parent_commit_ids: parents,
                root_tree_id: vec![empty_tree.clone()],
                description: format!("commit {i}"),
                author: None,
                committer: None,
                predecessors: Vec::new(),
                conflict_labels: Vec::new(),
                secure_sig: None,
            };
            let extras = CommitExtras {
                project_id: project_id.to_string(),
                commit_id: oid.clone(),
                change_id: Vec::new(),
                commit_proto: proto,
                author_repo_id: "repo".to_string(),
                actor_sub: None,
                actor_uid: None,
                created_at_unix_ms: 0,
            };
            mem.put_commit(project_id, &oid, format!("raw-{i}").as_bytes(), &extras)
                .await
                .unwrap();
            chain.push(oid);
        }

        // Build a separate 2-commit foreign branch tip branching off c9 (c9 <- b0 <- b1).
        let mut b0 = vec![0x20; 20];
        b0[19] = 0;
        let mut b1 = vec![0x20; 20];
        b1[19] = 1;
        for (oid, parent) in [(&b0, &chain[9]), (&b1, &b0)] {
            let proto = ProtoCommit {
                commit_id: oid.clone(),
                change_id: Vec::new(),
                parent_commit_ids: vec![parent.clone()],
                root_tree_id: vec![empty_tree.clone()],
                description: "branch".to_string(),
                author: None,
                committer: None,
                predecessors: Vec::new(),
                conflict_labels: Vec::new(),
                secure_sig: None,
            };
            let extras = CommitExtras {
                project_id: project_id.to_string(),
                commit_id: oid.clone(),
                change_id: Vec::new(),
                commit_proto: proto,
                author_repo_id: "repo".to_string(),
                actor_sub: None,
                actor_uid: None,
                created_at_unix_ms: 0,
            };
            mem.put_commit(project_id, oid, b"raw-b", &extras)
                .await
                .unwrap();
        }

        let backend = InProcessJjBackend::with_metrics_and_max_index_commits(
            project_id.to_string(),
            ProjectFormat::Sha1,
            CommitWriteAttribution {
                author_repo_id: "repo".to_string(),
                actor_sub: None,
                actor_uid: None,
            },
            stores,
            None,
            3,
        );
        let root_id = CommitId::from_bytes(&root_commit_id_bytes(ProjectFormat::Sha1));

        // Walk from c9: c9 (1), c8 (2), c7 (3) preserve real parents; c6 hits horizon -> [root].
        let c9 = backend
            .read_commit(&CommitId::from_bytes(&chain[9]))
            .await
            .unwrap();
        assert_eq!(c9.parents, vec![CommitId::from_bytes(&chain[8])]);
        let c8 = backend
            .read_commit(&CommitId::from_bytes(&chain[8]))
            .await
            .unwrap();
        assert_eq!(c8.parents, vec![CommitId::from_bytes(&chain[7])]);
        let c7 = backend
            .read_commit(&CommitId::from_bytes(&chain[7]))
            .await
            .unwrap();
        assert_eq!(c7.parents, vec![CommitId::from_bytes(&chain[6])]);
        let c6 = backend
            .read_commit(&CommitId::from_bytes(&chain[6]))
            .await
            .unwrap();
        assert_eq!(c6.parents, vec![root_id.clone()]);

        // Raw ObjectStore commit c6 still preserves its verbatim parent c5 untouched.
        let raw_c6 = mem
            .get_commit(project_id, &chain[6])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(raw_c6.parent_commit_ids, vec![chain[5].clone()]);

        // Re-reading already-known c8 still returns its real parent c7 (idempotent).
        let c8_again = backend
            .read_commit(&CommitId::from_bytes(&chain[8]))
            .await
            .unwrap();
        assert_eq!(c8_again.parents, vec![CommitId::from_bytes(&chain[7])]);

        // Reading fresh foreign branch tip b1 starts a new walk budget and reaches c9 cleanly.
        let b1_c = backend
            .read_commit(&CommitId::from_bytes(&b1))
            .await
            .unwrap();
        assert_eq!(b1_c.parents, vec![CommitId::from_bytes(&b0)]);
        let b0_c = backend
            .read_commit(&CommitId::from_bytes(&b0))
            .await
            .unwrap();
        assert_eq!(b0_c.parents, vec![CommitId::from_bytes(&chain[9])]);
    }

    #[test]
    fn reconcile_retry_backoff_is_bounded_between_50ms_and_30s() {
        for retry_idx in 0..20 {
            let low = reconcile_retry_backoff_with_sample(retry_idx, 0.0);
            let mid = reconcile_retry_backoff_with_sample(retry_idx, 0.5);
            let high = reconcile_retry_backoff_with_sample(retry_idx, 1.0);
            assert!(low >= RECONCILE_BACKOFF_MIN && low <= RECONCILE_BACKOFF_MAX);
            assert!(mid >= low && mid <= high);
            assert!(high <= RECONCILE_BACKOFF_MAX);
        }
        assert_eq!(
            reconcile_retry_backoff_with_sample(0, 0.0),
            Duration::from_millis(50)
        );
        assert_eq!(
            reconcile_retry_backoff_with_sample(0, 1.0),
            Duration::from_millis(100)
        );
        assert_eq!(
            reconcile_retry_backoff_with_sample(1, 1.0),
            Duration::from_millis(200)
        );
        assert_eq!(
            reconcile_retry_backoff_with_sample(12, 1.0),
            Duration::from_secs(30)
        );
        assert_eq!(
            reconcile_retry_backoff_with_sample(0, f64::NAN),
            Duration::from_millis(50)
        );
    }

    #[test]
    fn head_bit_set_tracks_full_256_head_range() {
        let mut a = HeadBitSet::default();
        let mut b = HeadBitSet::default();
        for idx in [0usize, 63, 64, 127, 128, 191, 192, 255] {
            a.set(idx);
            assert!(a.has(idx));
        }
        assert!(b.merge_new(&a));
        assert!(!b.merge_new(&a));
        assert!(b.contains_all(&a));
        b.clear(192);
        assert!(!b.has(192));
        assert!(!b.contains_all(&a));
        assert!(a.contains_all(&b));
    }

    #[test]
    fn config_reconcile_kill_switch_and_api_toggle_defaults() {
        let mut cfg = crate::config::ServerConfig::default();
        assert!(cfg.enable_workspaces_api);
        assert!(cfg.enable_store_api);
        assert!(!cfg.is_reconcile_op_heads_blocked("repo-a"));
        assert!(!cfg.is_reconcile_op_heads_blocked(""));

        cfg.reconcile_op_heads_blocked_repos = vec![" repo-a ".to_string(), "repo-b".to_string()];
        assert!(cfg.is_reconcile_op_heads_blocked("repo-a"));
        assert!(cfg.is_reconcile_op_heads_blocked("repo-b"));
        assert!(!cfg.is_reconcile_op_heads_blocked("repo-c"));

        cfg.reconcile_op_heads_blocked_repos = vec!["*".to_string()];
        assert!(cfg.is_reconcile_op_heads_blocked("any-repo"));
    }
}
