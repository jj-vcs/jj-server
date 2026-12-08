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

//! Server-side `jj_lib::index::{Index, ReadonlyIndex, MutableIndex}` and `IndexStore`
//! adapters backed by [`CompositeStore`].
//!
//! # Concurrency and Merge Invariants
//! Prunes ancestry and head walks using commit generation numbers, falling back to unpruned
//! traversal whenever any walked node has unknown generation (`0` / `u64::MAX`) or an
//! observed parent edge violates monotonicity (`p_gen >= curr_gen`). Snapshots the active
//! [`IndexWalkBudget`] once at each `jj_lib` trait entry (`with_index_walk_budget` shim or
//! embedded budget) and threads it explicitly across revsets, change-ID walks, and operator
//! ceilings (`latest`, `exactly`, `fork_point`, `merge_point`), failing closed with
//! [`IndexWalkBudgetExceeded`]. Keeps repo-scoped change-ID indexes bounded to
//! [`MAX_CHANGE_ID_INDEX_COMMITS`] with budget-free cached maps, isolates unpersisted
//! mutations in bounded [`ServerMutableIndex`] overlays while caching `committer_timestamp_millis`
//! per node, layers an optional `AuthorizedStore`-minted [`ScopedCommitGraphCache`] behind the
//! per-request LRU cache, spawn-isolates storage reads behind dedicated semaphores, and
//! surfaces missing or malformed rows as [`StoreError::Corruption`].

mod change_id;
mod revset;
mod shared_cache;
#[cfg(test)]
pub(crate) mod tests;

use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
use std::fmt::{self, Debug};
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, LazyLock, Mutex, OnceLock, Weak};
use std::time::Duration;

use async_trait::async_trait;
use futures::stream::LocalBoxStream;
use jj_lib::backend::{ChangeId, CommitId};
use jj_lib::commit::Commit as JjCommit;
use jj_lib::graph::GraphNode;
use jj_lib::index::{ChangeIdIndex, Index, IndexError, IndexResult, MutableIndex, ReadonlyIndex};
use jj_lib::index_store::{IndexStore, IndexStoreError, IndexStoreResult};
use jj_lib::object_id::{HexPrefix, ObjectId, PrefixResolution};
use jj_lib::operation::Operation as JjOperation;
use jj_lib::repo_path::RepoPathBuf;
use jj_lib::revset::{ResolvedExpression, Revset, RevsetContainingFn, RevsetEvaluationError};
use jj_lib::store::Store as JjStore;

use super::BoundedCache;
use super::backend::{
    BACKEND_COMMIT_READ_SLOTS, IsolatedReadKind, ReadCancelToken, run_isolated_metadata_read,
    validate_stored_commit,
};
use crate::store::{CompositeStore, IdPrefixResolution, StoreError};
use change_id::{
    ChangeIdIndexCache, MissingCommitPolicy, decode_fetched_commit_batch, new_change_id_index_cache,
};

pub(crate) use change_id::resolve_change_prefix_batched;
pub use change_id::{MAX_CHANGE_ID_INDEX_COMMITS, ServerChangeIdIndex};
pub use shared_cache::{
    CallerCacheKey, ScopedCommitGraphCache, SharedCommitGraphCache, SharedCommitGraphCacheStats,
};

const COMMIT_GRAPH_CACHE_CAPACITY: usize = 65_536;
const GRAPH_FETCH_BATCH_SIZE: usize = 64;

/// Server-wide bound on concurrently executing detached [`ServerIndex`] commit-graph read tasks,
/// kept separate from `BACKEND_TREE_READ_SLOTS`, `BACKEND_COMMIT_READ_SLOTS`, and
/// `BACKEND_OP_READ_SLOTS` so revset/index graph walks can never starve or deadlock tree, commit,
/// or operation reads.
const MAX_INFLIGHT_BACKEND_INDEX_READS: usize = 128;

static BACKEND_INDEX_READ_SLOTS: LazyLock<Arc<tokio::sync::Semaphore>> = LazyLock::new(|| {
    Arc::new(tokio::sync::Semaphore::new(
        MAX_INFLIGHT_BACKEND_INDEX_READS,
    ))
});

/// Hard upper bound on unpersisted in-memory overlay entries held by [`ServerMutableIndex`]
/// or promoted through [`ServerIndexStore::write_index`].
const MAX_PROMOTED_OVERLAY_COMMITS: usize = 65_536;

/// Maximum number of commits visited during a single server-side commit-graph traversal
/// before failing closed.
pub const MAX_ANCESTRY_WALK_COMMITS: usize = 4_096;

/// Aggregate upper bound on commit visits across all traversals within a single
/// reconciliation attempt or RPC (prevents quadratic CPU blowup over already-cached commits).
pub const MAX_RECONCILE_TOTAL_COMMIT_VISITS: usize = 65_536;

/// Maximum number of `MetadataStore` commit-ID prefix lookups permitted within a single
/// reconciliation attempt or RPC before failing closed with [`IndexWalkBudgetExceeded`].
pub const MAX_COMMIT_PREFIX_LOOKUPS: usize = 256;

/// Upfront ceiling on `latest(candidates, count)` before failing closed with
/// [`IndexWalkBudgetExceeded`].
pub const MAX_REVSET_LATEST_COUNT: usize = 1_000;

/// Upfront ceiling on `exactly(candidates, count)` before failing closed with
/// [`IndexWalkBudgetExceeded`].
pub const MAX_REVSET_HAS_SIZE_COUNT: usize = 1_000;

/// Upfront ceiling on the input commit set passed to `fork_point()` or `merge_point()` before
/// failing closed with [`IndexWalkBudgetExceeded`].
pub const MAX_REVSET_FORK_MERGE_POINT_INPUTS: usize = 1_000;

tokio::task_local! {
    static ACTIVE_INDEX_WALK_BUDGET: IndexWalkBudget;
}

/// Runs `fut` with `budget` overriding [`ServerIndex`]'s embedded [`IndexWalkBudget`] for
/// the current Tokio task, so a `ServerIndex` cached across requests enforces a fresh
/// per-request traversal cap without accumulating visits across requests.
///
/// # Task-Local Propagation
/// Backed by [`tokio::task_local!`], which does **not** propagate across [`tokio::spawn`]
/// or [`tokio::task::spawn_local`] boundaries. Any spawned subtask that queries a shared
/// [`ServerIndex`] must explicitly re-enter `with_index_walk_budget` with a clone of the
/// request's [`IndexWalkBudget`], otherwise it will fall back to (and potentially exhaust)
/// the index's embedded budget.
pub async fn with_index_walk_budget<Fut: std::future::Future>(
    budget: IndexWalkBudget,
    fut: Fut,
) -> Fut::Output {
    ACTIVE_INDEX_WALK_BUDGET.scope(budget, fut).await
}

/// Returns a clone of the active task-local [`IndexWalkBudget`], if one is set on the current task.
pub fn active_index_walk_budget() -> Option<IndexWalkBudget> {
    ACTIVE_INDEX_WALK_BUDGET.try_with(Clone::clone).ok()
}

/// Which per-RPC or per-reconciliation budget counter triggered [`IndexWalkBudgetExceeded`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexWalkBudgetKind {
    CommitVisits,
    PrefixLookups,
    ChangeIdWindow,
    LatestCount,
    HasSizeCount,
    ForkPointInputs,
    MergePointInputs,
}

/// Typed error returned inside `IndexError::Other` or `RevsetEvaluationError::Other` when a
/// `ServerIndex` commit-graph walk, commit-ID prefix lookup, change-ID index window, or revset
/// operator ceiling exceeds its budget.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexWalkBudgetExceeded {
    pub limit: usize,
    pub kind: IndexWalkBudgetKind,
}

impl IndexWalkBudgetExceeded {
    pub const fn commit_visits(limit: usize) -> Self {
        Self {
            limit,
            kind: IndexWalkBudgetKind::CommitVisits,
        }
    }

    pub const fn prefix_lookups(limit: usize) -> Self {
        Self {
            limit,
            kind: IndexWalkBudgetKind::PrefixLookups,
        }
    }

    pub const fn change_id_window(limit: usize) -> Self {
        Self {
            limit,
            kind: IndexWalkBudgetKind::ChangeIdWindow,
        }
    }

    pub const fn latest_count(limit: usize) -> Self {
        Self {
            limit,
            kind: IndexWalkBudgetKind::LatestCount,
        }
    }

    pub const fn has_size_count(limit: usize) -> Self {
        Self {
            limit,
            kind: IndexWalkBudgetKind::HasSizeCount,
        }
    }

    pub const fn fork_point_inputs(limit: usize) -> Self {
        Self {
            limit,
            kind: IndexWalkBudgetKind::ForkPointInputs,
        }
    }

    pub const fn merge_point_inputs(limit: usize) -> Self {
        Self {
            limit,
            kind: IndexWalkBudgetKind::MergePointInputs,
        }
    }
}

impl fmt::Display for IndexWalkBudgetExceeded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            IndexWalkBudgetKind::CommitVisits => write!(
                f,
                "commit ancestry walk exceeded budget of {} commits",
                self.limit
            ),
            IndexWalkBudgetKind::PrefixLookups => write!(
                f,
                "commit prefix lookup exceeded budget of {} lookups",
                self.limit
            ),
            IndexWalkBudgetKind::ChangeIdWindow => write!(
                f,
                "divergent() could not verify commit outside the {}-commit change-ID index window; narrow the revset",
                self.limit
            ),
            IndexWalkBudgetKind::LatestCount => write!(
                f,
                "latest() count exceeded budget of {} commits; request fewer items or narrow the revset",
                self.limit
            ),
            IndexWalkBudgetKind::HasSizeCount => write!(
                f,
                "exactly() count exceeded budget of {} commits; request fewer items or narrow the revset",
                self.limit
            ),
            IndexWalkBudgetKind::ForkPointInputs => write!(
                f,
                "fork_point() input set exceeded budget of {} commits; narrow the input revset",
                self.limit
            ),
            IndexWalkBudgetKind::MergePointInputs => write!(
                f,
                "merge_point() input set exceeded budget of {} commits; narrow the input revset",
                self.limit
            ),
        }
    }
}

impl std::error::Error for IndexWalkBudgetExceeded {}

/// Per-walk, aggregate commit-graph visit, prefix-lookup, and revset operator limits enforced by
/// [`ServerIndex`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexWalkLimits {
    pub max_walk_commits: usize,
    pub max_total_walk_visits: usize,
    pub max_prefix_lookups: usize,
    pub max_latest_count: usize,
    pub max_has_size_count: usize,
    pub max_fork_merge_point_inputs: usize,
}

impl Default for IndexWalkLimits {
    fn default() -> Self {
        Self {
            max_walk_commits: MAX_ANCESTRY_WALK_COMMITS,
            max_total_walk_visits: MAX_RECONCILE_TOTAL_COMMIT_VISITS,
            max_prefix_lookups: MAX_COMMIT_PREFIX_LOOKUPS,
            max_latest_count: MAX_REVSET_LATEST_COUNT,
            max_has_size_count: MAX_REVSET_HAS_SIZE_COUNT,
            max_fork_merge_point_inputs: MAX_REVSET_FORK_MERGE_POINT_INPUTS,
        }
    }
}

/// Shared per-reconciliation or per-RPC visit budget tracking aggregate commit-graph visits,
/// commit-ID prefix lookups, and change-ID index truncation state across precheck walks,
/// revsets, change-ID lookups, and `RepoLoader::load_at_head`.
#[derive(Debug, Clone)]
pub struct IndexWalkBudget {
    limits: IndexWalkLimits,
    total_visits: Arc<AtomicUsize>,
    prefix_lookups: Arc<AtomicUsize>,
    change_id_index_truncated: Arc<AtomicBool>,
    change_id_prefix_truncations: Arc<AtomicUsize>,
}

impl Default for IndexWalkBudget {
    fn default() -> Self {
        Self::new(IndexWalkLimits::default())
    }
}

impl IndexWalkBudget {
    pub fn new(limits: IndexWalkLimits) -> Self {
        Self {
            limits,
            total_visits: Arc::new(AtomicUsize::new(0)),
            prefix_lookups: Arc::new(AtomicUsize::new(0)),
            change_id_index_truncated: Arc::new(AtomicBool::new(false)),
            change_id_prefix_truncations: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn record_change_id_truncated(&self) {
        self.change_id_index_truncated
            .store(true, AtomicOrdering::Relaxed);
    }

    pub fn change_id_truncated(&self) -> bool {
        self.change_id_index_truncated.load(AtomicOrdering::Relaxed)
    }

    pub fn record_change_id_prefix_truncation(&self) {
        self.change_id_index_truncated
            .store(true, AtomicOrdering::Relaxed);
        self.change_id_prefix_truncations
            .fetch_add(1, AtomicOrdering::Relaxed);
    }

    pub fn change_id_prefix_truncations(&self) -> usize {
        self.change_id_prefix_truncations
            .load(AtomicOrdering::Relaxed)
    }

    pub fn limits(&self) -> IndexWalkLimits {
        self.limits
    }

    /// Returns a weak handle identifying this shared budget instance without keeping its strong
    /// reference count alive or suffering pointer-reuse ABA while the handle exists.
    pub(super) fn identity(&self) -> Weak<AtomicUsize> {
        Arc::downgrade(&self.total_visits)
    }

    /// Returns whether `identity` refers to this exact shared budget instance.
    pub(super) fn matches_identity(&self, identity: &Weak<AtomicUsize>) -> bool {
        identity
            .upgrade()
            .is_some_and(|strong| Arc::ptr_eq(&strong, &self.total_visits))
    }

    pub fn max_walk_commits(&self) -> usize {
        self.limits.max_walk_commits
    }

    pub fn total_visits(&self) -> usize {
        self.total_visits.load(AtomicOrdering::Relaxed)
    }

    pub fn prefix_lookups(&self) -> usize {
        self.prefix_lookups.load(AtomicOrdering::Relaxed)
    }

    pub fn remaining_total_visits(&self) -> usize {
        self.limits
            .max_total_walk_visits
            .saturating_sub(self.total_visits())
    }

    pub fn remaining_prefix_lookups(&self) -> usize {
        self.limits
            .max_prefix_lookups
            .saturating_sub(self.prefix_lookups())
    }

    /// Clamps `ceiling` to the remaining headroom of this outer budget so a scoped sub-budget
    /// enforces both `ceiling` and this budget's remaining limits.
    pub fn clamp_child_limits(&self, ceiling: IndexWalkLimits) -> IndexWalkLimits {
        IndexWalkLimits {
            max_walk_commits: ceiling.max_walk_commits.min(self.limits.max_walk_commits),
            max_total_walk_visits: ceiling
                .max_total_walk_visits
                .min(self.remaining_total_visits()),
            max_prefix_lookups: ceiling
                .max_prefix_lookups
                .min(self.remaining_prefix_lookups()),
            max_latest_count: ceiling.max_latest_count.min(self.limits.max_latest_count),
            max_has_size_count: ceiling
                .max_has_size_count
                .min(self.limits.max_has_size_count),
            max_fork_merge_point_inputs: ceiling
                .max_fork_merge_point_inputs
                .min(self.limits.max_fork_merge_point_inputs),
        }
    }

    pub fn check_walk_count(&self, walk_visits: usize) -> Result<(), IndexWalkBudgetExceeded> {
        if walk_visits > self.limits.max_walk_commits {
            return Err(IndexWalkBudgetExceeded::commit_visits(
                self.limits.max_walk_commits,
            ));
        }
        Ok(())
    }

    pub fn record_aggregate_visit(&self) -> Result<(), IndexWalkBudgetExceeded> {
        let prev = self.total_visits.fetch_add(1, AtomicOrdering::Relaxed);
        if prev >= self.limits.max_total_walk_visits {
            return Err(IndexWalkBudgetExceeded::commit_visits(
                self.limits.max_total_walk_visits,
            ));
        }
        Ok(())
    }

    pub fn record_prefix_lookup(&self) -> Result<(), IndexWalkBudgetExceeded> {
        let prev = self.prefix_lookups.fetch_add(1, AtomicOrdering::Relaxed);
        if prev >= self.limits.max_prefix_lookups {
            return Err(IndexWalkBudgetExceeded::prefix_lookups(
                self.limits.max_prefix_lookups,
            ));
        }
        Ok(())
    }

    fn charge_counter(
        counter: &AtomicUsize,
        limit: usize,
        kind: IndexWalkBudgetKind,
        count: usize,
    ) -> Result<(), IndexWalkBudgetExceeded> {
        if count == 0 {
            return Ok(());
        }
        let mut prev = counter.load(AtomicOrdering::Relaxed);
        loop {
            let next = prev.saturating_add(count);
            match counter.compare_exchange_weak(
                prev,
                next,
                AtomicOrdering::Relaxed,
                AtomicOrdering::Relaxed,
            ) {
                Ok(_) => {
                    if next > limit {
                        return Err(IndexWalkBudgetExceeded { limit, kind });
                    }
                    return Ok(());
                }
                Err(actual) => prev = actual,
            }
        }
    }

    /// Charges `count` aggregate commit visits consumed by a scoped sub-budget back to this budget.
    pub fn charge_total_visits(&self, count: usize) -> Result<(), IndexWalkBudgetExceeded> {
        Self::charge_counter(
            &self.total_visits,
            self.limits.max_total_walk_visits,
            IndexWalkBudgetKind::CommitVisits,
            count,
        )
    }

    /// Charges `count` prefix lookups consumed by a scoped sub-budget back to this budget.
    pub fn charge_prefix_lookups(&self, count: usize) -> Result<(), IndexWalkBudgetExceeded> {
        Self::charge_counter(
            &self.prefix_lookups,
            self.limits.max_prefix_lookups,
            IndexWalkBudgetKind::PrefixLookups,
            count,
        )
    }

    /// Charges both aggregate commit visits and prefix lookups consumed by `child` back to this
    /// budget without short-circuiting, returning the first exceeded limit if either overflows,
    /// and propagates any recorded change-ID index truncation state and prefix-truncation count.
    pub fn charge_from(&self, child: &IndexWalkBudget) -> Result<(), IndexWalkBudgetExceeded> {
        if child.change_id_truncated() {
            self.record_change_id_truncated();
        }
        let child_prefix_truncations = child.change_id_prefix_truncations();
        if child_prefix_truncations > 0 {
            self.change_id_prefix_truncations
                .fetch_add(child_prefix_truncations, AtomicOrdering::Relaxed);
        }
        let visits_res = self.charge_total_visits(child.total_visits());
        let prefix_res = self.charge_prefix_lookups(child.prefix_lookups());
        visits_res?;
        prefix_res
    }

    pub fn record_walk_visit(
        &self,
        walk_visits: &mut usize,
    ) -> Result<(), IndexWalkBudgetExceeded> {
        *walk_visits = walk_visits.saturating_add(1);
        self.check_walk_count(*walk_visits)?;
        self.record_aggregate_visit()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct CommitGraphNode {
    pub(super) generation: u64,
    pub(super) committer_timestamp_millis: i64,
    pub(super) change_id: ChangeId,
    pub(super) parents: Vec<CommitId>,
}

/// Per-commit graph metadata used by bounded-revset validation (`min_generation` lower bound on
/// shortest-path distance to `root()`, plus cached `committer_timestamp_millis`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CommitValidationInfo {
    pub(crate) min_generation: Option<u64>,
    pub(crate) committer_timestamp_millis: i64,
}

type CommitGraphCache = Arc<Mutex<BoundedCache<CommitId, CommitGraphNode>>>;

/// Immutable, size-tiered `BTreeMap` overlay for unpersisted commits.
///
/// Layers are strictly disjoint by `CommitId` and compacted geometrically on promotion
/// (`layers[i].len() >= 2 * layers[i + 1].len()`), keeping layer depth at most
/// `floor(log2(max_overlay_commits + 1))` (<= 16) and prefix scans `O(log N)` per layer while
/// avoiding O(N^2) copying across chained overlays.
#[derive(Clone, Default)]
struct CommitOverlay {
    layers: Vec<Arc<BTreeMap<CommitId, CommitGraphNode>>>,
}

impl CommitOverlay {
    fn is_empty(&self) -> bool {
        self.layers.is_empty()
    }

    fn len(&self) -> usize {
        self.layers.iter().map(|layer| layer.len()).sum()
    }

    #[cfg(test)]
    fn layer_count(&self) -> usize {
        self.layers.len()
    }

    fn contains_key(&self, id: &CommitId) -> bool {
        self.layers.iter().any(|layer| layer.contains_key(id))
    }

    fn get(&self, id: &CommitId) -> Option<&CommitGraphNode> {
        self.layers.iter().find_map(|layer| layer.get(id))
    }

    fn iter(&self) -> impl Iterator<Item = (&CommitId, &CommitGraphNode)> {
        self.layers.iter().flat_map(|layer| layer.iter())
    }

    fn resolve_prefix(&self, prefix: &HexPrefix) -> PrefixResolution<CommitId> {
        if self.layers.is_empty() {
            return PrefixResolution::NoMatch;
        }
        let min_bytes = CommitId::from_bytes(prefix.lower_bound_bytes());
        let mut res = PrefixResolution::NoMatch;
        for layer in &self.layers {
            for (cid, _) in layer
                .range((Bound::Included(&min_bytes), Bound::Unbounded))
                .take_while(|(cid, _)| prefix.matches(*cid))
            {
                res = merge_commit_prefix_resolutions(
                    res,
                    PrefixResolution::SingleMatch(cid.clone()),
                );
                if res == PrefixResolution::AmbiguousMatch {
                    return PrefixResolution::AmbiguousMatch;
                }
            }
        }
        res
    }

    /// Appends a live transaction delta in O(1) for transient `ServerMutableIndex::snapshot`
    /// views without compacting.
    fn push_snapshot_layer(&mut self, delta: Arc<BTreeMap<CommitId, CommitGraphNode>>) {
        if !delta.is_empty() {
            self.layers.push(delta);
        }
    }

    /// Pushes a promoted layer and compacts adjacent layers while `top.len() < 2 * pending.len()`
    /// so `layers[i].len() >= 2 * layers[i + 1].len()`, keeping chained promotions O(N log N)
    /// amortized with strictly logarithmic layer depth (`<= floor(log2(N + 1))`).
    fn push_compacted_layer(&mut self, delta: Arc<BTreeMap<CommitId, CommitGraphNode>>) {
        if delta.is_empty() {
            return;
        }
        let mut pending = delta;
        while self
            .layers
            .last()
            .is_some_and(|top| top.len() < pending.len().saturating_mul(2))
        {
            let Some(top) = self.layers.pop() else {
                break;
            };
            let merged = if top.len() > pending.len() {
                let mut merged = Arc::unwrap_or_clone(top);
                match Arc::try_unwrap(pending) {
                    Ok(pending_map) => merged.extend(pending_map),
                    Err(pending_arc) => {
                        for (k, v) in pending_arc.iter() {
                            merged.insert(k.clone(), v.clone());
                        }
                    }
                }
                merged
            } else {
                let mut merged = Arc::unwrap_or_clone(pending);
                match Arc::try_unwrap(top) {
                    Ok(top_map) => {
                        for (k, v) in top_map {
                            merged.entry(k).or_insert(v);
                        }
                    }
                    Err(top_arc) => {
                        for (k, v) in top_arc.iter() {
                            merged.entry(k.clone()).or_insert_with(|| v.clone());
                        }
                    }
                }
                merged
            };
            pending = Arc::new(merged);
        }
        self.layers.push(pending);
    }
}

pub(super) fn root_commit_id() -> CommitId {
    CommitId::from_bytes(&jj_server_common::ROOT_COMMIT_ID_BYTES)
}

pub(super) fn root_commit_node() -> CommitGraphNode {
    CommitGraphNode {
        generation: 0,
        committer_timestamp_millis: 0,
        change_id: ChangeId::from_bytes(&jj_server_common::ROOT_CHANGE_ID_BYTES),
        parents: Vec::new(),
    }
}

pub(super) fn is_root_commit_id(commit_id: &CommitId) -> bool {
    commit_id.as_bytes() == jj_server_common::ROOT_COMMIT_ID_BYTES
}

/// Returns whether `generation` is a valid strictly-monotonic generation number for
/// `commit_id` (`0` only for the virtual root commit, `1..u64::MAX` for non-root commits).
pub(super) fn is_valid_generation(commit_id: &CommitId, generation: u64) -> bool {
    if is_root_commit_id(commit_id) {
        generation == 0
    } else {
        generation > 0 && generation < u64::MAX
    }
}

/// Effective generation for ancestry pruning: non-root legacy `generation == 0` rows are
/// treated as unknown (`u64::MAX`) so pruning never skips valid ancestors.
pub(super) fn effective_generation(commit_id: &CommitId, generation: u64) -> u64 {
    if is_root_commit_id(commit_id) {
        0
    } else if generation == 0 {
        u64::MAX
    } else {
        generation
    }
}

fn validate_stored_parent_ids(
    commit_id: &CommitId,
    parents: &[Vec<u8>],
) -> Result<Vec<CommitId>, StoreError> {
    let mut out = Vec::with_capacity(parents.len());
    for p in parents {
        if p.len() != jj_server_common::COMMIT_ID_LENGTH {
            return Err(StoreError::Corruption(format!(
                "corrupt commit graph: stored commit {} parent_commit_ids entry must be {} bytes (got {} bytes)",
                commit_id.hex(),
                jj_server_common::COMMIT_ID_LENGTH,
                p.len()
            )));
        }
        out.push(CommitId::from_bytes(p));
    }
    Ok(out)
}

fn validate_stored_commit_node(
    commit_id: &CommitId,
    proto_commit: &jj_server_common::backend::Commit,
    generation: u64,
) -> Result<CommitGraphNode, StoreError> {
    if proto_commit.change_id.len() != jj_server_common::CHANGE_ID_LENGTH {
        return Err(StoreError::Corruption(format!(
            "corrupt commit graph: stored commit {} change_id must be {} bytes (got {} bytes)",
            commit_id.hex(),
            jj_server_common::CHANGE_ID_LENGTH,
            proto_commit.change_id.len()
        )));
    }
    let parents = validate_stored_parent_ids(commit_id, &proto_commit.parent_commit_ids)?;
    let committer_timestamp_millis = proto_commit
        .committer
        .as_ref()
        .and_then(|sig| sig.timestamp.as_ref())
        .map_or(0, |ts| ts.millis_since_epoch);
    Ok(CommitGraphNode {
        generation,
        committer_timestamp_millis,
        change_id: ChangeId::from_bytes(&proto_commit.change_id),
        parents,
    })
}

fn merge_commit_prefix_resolutions(
    a: PrefixResolution<CommitId>,
    b: PrefixResolution<CommitId>,
) -> PrefixResolution<CommitId> {
    match (a, b) {
        (PrefixResolution::NoMatch, other) | (other, PrefixResolution::NoMatch) => other,
        (PrefixResolution::AmbiguousMatch, _) | (_, PrefixResolution::AmbiguousMatch) => {
            PrefixResolution::AmbiguousMatch
        }
        (PrefixResolution::SingleMatch(id1), PrefixResolution::SingleMatch(id2)) => {
            if id1 == id2 {
                PrefixResolution::SingleMatch(id1)
            } else {
                PrefixResolution::AmbiguousMatch
            }
        }
    }
}

#[derive(Debug)]
pub struct EmptyRevset;

#[async_trait(?Send)]
impl Revset for EmptyRevset {
    fn stream<'a>(&self) -> LocalBoxStream<'a, Result<CommitId, RevsetEvaluationError>>
    where
        Self: 'a,
    {
        Box::pin(futures::stream::empty())
    }

    fn commit_change_ids<'a>(
        &self,
    ) -> LocalBoxStream<'a, Result<(CommitId, ChangeId), RevsetEvaluationError>>
    where
        Self: 'a,
    {
        Box::pin(futures::stream::empty())
    }

    fn stream_graph<'a>(
        &self,
    ) -> LocalBoxStream<'a, Result<GraphNode<CommitId>, RevsetEvaluationError>>
    where
        Self: 'a,
    {
        Box::pin(futures::stream::empty())
    }

    async fn is_empty(&self) -> Result<bool, RevsetEvaluationError> {
        Ok(true)
    }

    async fn count_estimate(&self) -> Result<(usize, Option<usize>), RevsetEvaluationError> {
        Ok((0, Some(0)))
    }

    fn containing_fn<'a>(&self) -> Box<RevsetContainingFn<'a>>
    where
        Self: 'a,
    {
        Box::new(|_id| Box::pin(async { Ok(false) }))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct GenCommitNode(pub(super) u64, pub(super) CommitId);

impl Ord for GenCommitNode {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0
            .cmp(&other.0)
            .then_with(|| self.1.as_bytes().cmp(other.1.as_bytes()))
    }
}

impl PartialOrd for GenCommitNode {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

async fn resolve_project_id_cell<'a>(
    store: &CompositeStore,
    repo_id: &str,
    project_id_cell: &'a OnceLock<String>,
) -> IndexResult<&'a str> {
    if let Some(pid) = project_id_cell.get() {
        return Ok(pid.as_str());
    }
    let resolved = store
        .resolve_repo_project(repo_id, "indexing server commits")
        .await
        .map_err(|e| IndexError::Other(e.into()))?;
    Ok(project_id_cell.get_or_init(|| resolved).as_str())
}

async fn fetch_commit_node(
    store: &CompositeStore,
    repo_id: &str,
    project_id_cell: &OnceLock<String>,
    commit_id: &CommitId,
    mut cancel: ReadCancelToken,
) -> IndexResult<Option<(jj_server_common::backend::Commit, u64)>> {
    let project_id = resolve_project_id_cell(store, repo_id, project_id_cell).await?;
    if cancel.is_cancelled() {
        return Err(IndexError::Other(
            StoreError::Unavailable("index read cancelled before fetching commit".to_string())
                .into(),
        ));
    }
    store
        .get_commit_with_generation_in_project(project_id, commit_id.as_bytes())
        .await
        .map_err(|e| IndexError::Other(e.into()))
}

async fn fetch_commit_nodes_batch(
    store: &CompositeStore,
    repo_id: &str,
    project_id_cell: &OnceLock<String>,
    miss_bytes: &[Vec<u8>],
    mut cancel: ReadCancelToken,
) -> IndexResult<HashMap<Vec<u8>, (jj_server_common::backend::Commit, u64)>> {
    let project_id = resolve_project_id_cell(store, repo_id, project_id_cell).await?;
    if cancel.is_cancelled() {
        return Err(IndexError::Other(
            StoreError::Unavailable(
                "index read cancelled before fetching commit batch".to_string(),
            )
            .into(),
        ));
    }
    store
        .get_commits_with_generations_batch_in_project(project_id, miss_bytes)
        .await
        .map_err(|e| IndexError::Other(e.into()))
}

/// Graph-aware [`Index`] backed by [`CompositeStore`] commit headers and generation
/// numbers, supporting commit/change prefix resolution, batched frontier prefetching,
/// mutable transaction overlays, and task-local per-RPC visit budgets.
#[derive(Clone)]
pub struct ServerIndex {
    store: Arc<CompositeStore>,
    repo_id: Arc<String>,
    project_id: Arc<OnceLock<String>>,
    budget: IndexWalkBudget,
    index_read_slots: Arc<tokio::sync::Semaphore>,
    detached_read_timeout: Duration,
    commit_graph_cache: CommitGraphCache,
    shared_commit_graph_cache: Option<ScopedCommitGraphCache>,
    change_id_cache: ChangeIdIndexCache,
    overlay: CommitOverlay,
    overlay_version: u64,
    max_overlay_commits: usize,
}

impl Debug for ServerIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerIndex")
            .field("repo_id", &self.repo_id)
            .field("limits", &self.budget.limits())
            .field("overlay_len", &self.overlay.len())
            .finish()
    }
}

impl ServerIndex {
    pub fn new(store: Arc<CompositeStore>, repo_id: String) -> Self {
        Self::with_budget(store, repo_id, IndexWalkBudget::default())
    }

    pub fn with_walk_limits(
        store: Arc<CompositeStore>,
        repo_id: String,
        limits: IndexWalkLimits,
    ) -> Self {
        Self::with_budget(store, repo_id, IndexWalkBudget::new(limits))
    }

    pub fn with_budget(
        store: Arc<CompositeStore>,
        repo_id: String,
        budget: IndexWalkBudget,
    ) -> Self {
        Self {
            store,
            repo_id: Arc::new(repo_id),
            project_id: Arc::new(OnceLock::new()),
            budget,
            index_read_slots: Arc::clone(&BACKEND_INDEX_READ_SLOTS),
            detached_read_timeout: Duration::from_secs(crate::resilience::DEFAULT_RPC_TIMEOUT_SECS),
            commit_graph_cache: Arc::new(Mutex::new(BoundedCache::with_capacity(
                COMMIT_GRAPH_CACHE_CAPACITY,
            ))),
            shared_commit_graph_cache: None,
            change_id_cache: new_change_id_index_cache(),
            overlay: CommitOverlay::default(),
            overlay_version: 0,
            max_overlay_commits: MAX_PROMOTED_OVERLAY_COMMITS,
        }
    }

    pub fn with_budget_and_project(
        store: Arc<CompositeStore>,
        repo_id: String,
        project_id: String,
        budget: IndexWalkBudget,
    ) -> Self {
        Self::with_project_id_budget_and_cache_capacity(
            store,
            repo_id,
            project_id,
            budget,
            COMMIT_GRAPH_CACHE_CAPACITY,
        )
    }

    pub fn with_project_id(
        store: Arc<CompositeStore>,
        repo_id: String,
        project_id: String,
    ) -> Self {
        Self::with_budget_and_project(store, repo_id, project_id, IndexWalkBudget::default())
    }

    pub fn with_project_id_and_cache_capacity(
        store: Arc<CompositeStore>,
        repo_id: String,
        project_id: String,
        commit_graph_cache_capacity: usize,
    ) -> Self {
        Self::with_project_id_budget_and_cache_capacity(
            store,
            repo_id,
            project_id,
            IndexWalkBudget::default(),
            commit_graph_cache_capacity,
        )
    }

    pub fn with_project_id_budget_and_cache_capacity(
        store: Arc<CompositeStore>,
        repo_id: String,
        project_id: String,
        budget: IndexWalkBudget,
        commit_graph_cache_capacity: usize,
    ) -> Self {
        let cell = OnceLock::new();
        let _ = cell.set(project_id);
        Self {
            store,
            repo_id: Arc::new(repo_id),
            project_id: Arc::new(cell),
            budget,
            index_read_slots: Arc::clone(&BACKEND_INDEX_READ_SLOTS),
            detached_read_timeout: Duration::from_secs(crate::resilience::DEFAULT_RPC_TIMEOUT_SECS),
            commit_graph_cache: Arc::new(Mutex::new(BoundedCache::with_capacity(
                commit_graph_cache_capacity,
            ))),
            shared_commit_graph_cache: None,
            change_id_cache: new_change_id_index_cache(),
            overlay: CommitOverlay::default(),
            overlay_version: 0,
            max_overlay_commits: MAX_PROMOTED_OVERLAY_COMMITS,
        }
    }

    /// Attaches an opt-in, `AuthorizedStore`-minted [`ScopedCommitGraphCache`] as the L2
    /// read-through commit-graph cache behind this index's per-request L1 LRU cache.
    pub fn with_shared_commit_graph_cache(mut self, shared_cache: ScopedCommitGraphCache) -> Self {
        self.shared_commit_graph_cache = Some(shared_cache);
        self
    }

    #[cfg(test)]
    pub(crate) fn commit_graph_cache_capacity(&self) -> usize {
        self.commit_graph_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .capacity()
    }

    #[cfg(test)]
    pub(super) fn with_max_overlay_commits(mut self, max_overlay_commits: usize) -> Self {
        self.max_overlay_commits = max_overlay_commits;
        self
    }

    pub(crate) fn has_overlay(&self) -> bool {
        !self.overlay.is_empty()
    }

    #[cfg(test)]
    pub(crate) fn with_index_read_slots(mut self, slots: Arc<tokio::sync::Semaphore>) -> Self {
        self.index_read_slots = slots;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_detached_read_timeout(mut self, timeout: Duration) -> Self {
        self.detached_read_timeout = timeout;
        self
    }

    #[cfg(test)]
    pub(crate) fn overlay_len(&self) -> usize {
        self.overlay.len()
    }

    #[cfg(test)]
    pub(super) fn overlay_layer_count(&self) -> usize {
        self.overlay.layer_count()
    }

    /// Promotes commits already persisted to `CompositeStore` from this index's transaction
    /// overlay into the bounded `commit_graph_cache` and returns a clean `ServerIndex` with an
    /// empty overlay and fresh change-ID cache. Callers must only invoke this on a `ReadonlyRepo`
    /// after its transaction commits have been durably written (for example, before inserting a
    /// committed repo into `RepoCache`).
    pub(crate) fn flush_persisted_overlay_into_cache(&self) -> Self {
        if !self.overlay.is_empty() {
            let mut cache = self
                .commit_graph_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            for (cid, node) in self.overlay.iter() {
                cache.insert(cid.clone(), node.clone());
            }
        }
        Self {
            store: Arc::clone(&self.store),
            repo_id: Arc::clone(&self.repo_id),
            project_id: Arc::clone(&self.project_id),
            budget: self.budget.clone(),
            index_read_slots: Arc::clone(&self.index_read_slots),
            detached_read_timeout: self.detached_read_timeout,
            commit_graph_cache: Arc::clone(&self.commit_graph_cache),
            shared_commit_graph_cache: self.shared_commit_graph_cache.clone(),
            change_id_cache: new_change_id_index_cache(),
            overlay: CommitOverlay::default(),
            overlay_version: 0,
            max_overlay_commits: self.max_overlay_commits,
        }
    }

    pub fn walk_budget(&self) -> &IndexWalkBudget {
        &self.budget
    }

    /// Snapshots the active [`IndexWalkBudget`] at a `jj_lib` trait entry point: prefers the
    /// per-request task-local override from [`with_index_walk_budget`] when present, otherwise
    /// falls back to the index's embedded budget.
    pub(crate) fn active_budget(&self) -> IndexWalkBudget {
        ACTIVE_INDEX_WALK_BUDGET
            .try_with(Clone::clone)
            .unwrap_or_else(|_| self.budget.clone())
    }

    /// Returns a shallow clone sharing all caches and overlays with `budget` pinned as its
    /// embedded budget so trait callbacks executed after a `tokio::spawn` retain request-scoped
    /// accounting.
    pub(super) fn with_pinned_budget(&self, budget: IndexWalkBudget) -> Self {
        let mut cloned = self.clone();
        cloned.budget = budget;
        cloned
    }

    fn change_id_cache(&self) -> &ChangeIdIndexCache {
        &self.change_id_cache
    }

    pub(super) fn overlay_version(&self) -> u64 {
        self.overlay_version
    }

    pub(super) fn check_rpc_deadline() -> IndexResult<()> {
        if crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero()) {
            return Err(IndexError::Other(
                StoreError::DeadlineExceeded(
                    "gRPC deadline expired during server index traversal".to_string(),
                )
                .into(),
            ));
        }
        Ok(())
    }

    pub(super) fn record_walk_visit_with_budget(
        budget: &IndexWalkBudget,
        walk_visits: &mut usize,
    ) -> IndexResult<()> {
        Self::check_rpc_deadline()?;
        budget
            .record_walk_visit(walk_visits)
            .map_err(|e| IndexError::Other(Box::new(e)))
    }

    pub(super) fn record_aggregate_visit_with_budget(budget: &IndexWalkBudget) -> IndexResult<()> {
        Self::check_rpc_deadline()?;
        budget
            .record_aggregate_visit()
            .map_err(|e| IndexError::Other(Box::new(e)))
    }

    pub(super) fn check_walk_count_with_budget(
        budget: &IndexWalkBudget,
        walk_visits: usize,
    ) -> IndexResult<()> {
        Self::check_rpc_deadline()?;
        budget
            .check_walk_count(walk_visits)
            .map_err(|e| IndexError::Other(Box::new(e)))
    }

    pub(super) fn record_prefix_lookup_with_budget(budget: &IndexWalkBudget) -> IndexResult<()> {
        Self::check_rpc_deadline()?;
        budget
            .record_prefix_lookup()
            .map_err(|e| IndexError::Other(Box::new(e)))
    }

    async fn resolve_project_id(&self) -> IndexResult<&str> {
        resolve_project_id_cell(&self.store, &self.repo_id, &self.project_id).await
    }

    async fn matching_shared_cache(&self) -> IndexResult<Option<&ScopedCommitGraphCache>> {
        let Some(scoped) = self.shared_commit_graph_cache.as_ref() else {
            return Ok(None);
        };
        let resolved;
        let project_id = if let Some(pid) = self.project_id.get() {
            pid.as_str()
        } else {
            let store = Arc::clone(&self.store);
            let repo_id = Arc::clone(&self.repo_id);
            let project_id_cell = Arc::clone(&self.project_id);
            resolved = self
                .run_isolated_index_read(move |_cancel| async move {
                    resolve_project_id_cell(&store, &repo_id, &project_id_cell)
                        .await
                        .map(str::to_owned)
                })
                .await?;
            resolved.as_str()
        };
        if scoped.project_id() == project_id {
            Ok(Some(scoped))
        } else {
            tracing::warn!(
                repo_id = %self.repo_id,
                resolved_project_id = %project_id,
                scoped_project_id = %scoped.project_id(),
                "Bypassing shared commit-graph cache due to project_id mismatch"
            );
            Ok(None)
        }
    }

    async fn run_isolated_index_read<T, MakeFetch, Fut>(
        &self,
        make_fetch: MakeFetch,
    ) -> IndexResult<T>
    where
        T: Send + 'static,
        MakeFetch: FnOnce(ReadCancelToken) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = IndexResult<T>> + Send + 'static,
    {
        run_isolated_metadata_read(
            IsolatedReadKind::Index,
            &self.index_read_slots,
            false,
            self.detached_read_timeout,
            |e| IndexError::Other(e.into()),
            make_fetch,
        )
        .await
    }

    pub(super) async fn try_commit_node(
        &self,
        commit_id: &CommitId,
    ) -> IndexResult<Option<CommitGraphNode>> {
        Self::check_rpc_deadline()?;
        if is_root_commit_id(commit_id) {
            return Ok(Some(root_commit_node()));
        }
        if let Some(node) = self.overlay.get(commit_id) {
            return Ok(Some(node.clone()));
        }
        if let Some(entry) = self
            .commit_graph_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(commit_id)
            .cloned()
        {
            return Ok(Some(entry));
        }

        if let Some(scoped) = self.matching_shared_cache().await? {
            let mut found = scoped
                .get_or_fetch_batch(
                    std::slice::from_ref(commit_id),
                    &self.store,
                    &self.index_read_slots,
                    self.detached_read_timeout,
                )
                .await
                .map_err(|e| IndexError::Other(e.into()))?;
            let Some(node) = found.remove(commit_id) else {
                return Ok(None);
            };
            self.commit_graph_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(commit_id.clone(), node.clone());
            return Ok(Some(node));
        }

        let store = Arc::clone(&self.store);
        let repo_id = Arc::clone(&self.repo_id);
        let project_id_cell = Arc::clone(&self.project_id);
        let cid = commit_id.clone();
        let Some((proto_commit, generation)) = self
            .run_isolated_index_read(move |cancel| async move {
                fetch_commit_node(&store, &repo_id, &project_id_cell, &cid, cancel).await
            })
            .await?
        else {
            return Ok(None);
        };
        let node = validate_stored_commit_node(commit_id, &proto_commit, generation)
            .map_err(|e| IndexError::Other(e.into()))?;

        self.commit_graph_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(commit_id.clone(), node.clone());
        Ok(Some(node))
    }

    pub(super) async fn commit_node(&self, commit_id: &CommitId) -> IndexResult<CommitGraphNode> {
        if let Some(node) = self.try_commit_node(commit_id).await? {
            return Ok(node);
        }
        let project_id = self.resolve_project_id().await?;
        Err(IndexError::Other(
            StoreError::Corruption(format!(
                "corrupt commit graph: missing commit {} in project {project_id}",
                commit_id.hex()
            ))
            .into(),
        ))
    }

    /// Resolves commit graph nodes for `ids`, deduplicating and serving hits from the virtual
    /// root, in-memory overlay, and commit-graph cache before fetching only true cache misses in
    /// bounded chunks of `GRAPH_FETCH_BATCH_SIZE` (checking the RPC deadline before each chunk).
    pub(super) async fn commit_nodes_batch_chunked(
        &self,
        ids: &[CommitId],
    ) -> IndexResult<HashMap<CommitId, CommitGraphNode>> {
        Self::check_rpc_deadline()?;
        if ids.is_empty() {
            return Ok(HashMap::new());
        }

        let mut out = HashMap::with_capacity(ids.len());
        let mut cache_check: Vec<CommitId> = Vec::new();
        let mut seen_check: HashSet<&[u8]> = HashSet::new();

        for cid in ids {
            if out.contains_key(cid) {
                continue;
            }
            if is_root_commit_id(cid) {
                out.insert(cid.clone(), root_commit_node());
                continue;
            }
            if let Some(node) = self.overlay.get(cid) {
                out.insert(cid.clone(), node.clone());
                continue;
            }
            if seen_check.insert(cid.as_bytes()) {
                cache_check.push(cid.clone());
            }
        }

        if cache_check.is_empty() {
            return Ok(out);
        }

        let mut misses: Vec<CommitId> = Vec::new();
        {
            let mut cache = self
                .commit_graph_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            for cid in cache_check {
                if let Some(node) = cache.get(&cid) {
                    out.insert(cid, node.clone());
                } else {
                    misses.push(cid);
                }
            }
        }

        if misses.is_empty() {
            return Ok(out);
        }

        if let Some(scoped) = self.matching_shared_cache().await? {
            let to_fetch = if misses.len() > GRAPH_FETCH_BATCH_SIZE {
                let mut l2_hits = HashMap::new();
                let l2_misses = scoped
                    .lookup_lru_hits(&misses, &mut l2_hits)
                    .map_err(|e| IndexError::Other(e.into()))?;
                if !l2_hits.is_empty() {
                    {
                        let mut cache = self
                            .commit_graph_cache
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        for (cid, node) in &l2_hits {
                            cache.insert(cid.clone(), node.clone());
                        }
                    }
                    out.extend(l2_hits);
                }
                l2_misses
            } else {
                misses
            };

            let project_id = scoped.project_id();
            for chunk in to_fetch.chunks(GRAPH_FETCH_BATCH_SIZE) {
                Self::check_rpc_deadline()?;
                let mut fetched = scoped
                    .get_or_fetch_batch(
                        chunk,
                        &self.store,
                        &self.index_read_slots,
                        self.detached_read_timeout,
                    )
                    .await
                    .map_err(|e| IndexError::Other(e.into()))?;
                let mut validated = Vec::with_capacity(chunk.len());
                for cid in chunk {
                    let Some(node) = fetched.remove(cid) else {
                        return Err(IndexError::Other(
                            StoreError::Corruption(format!(
                                "corrupt commit graph: missing commit {} in project {project_id}",
                                cid.hex()
                            ))
                            .into(),
                        ));
                    };
                    validated.push((cid.clone(), node));
                }
                {
                    let mut cache = self
                        .commit_graph_cache
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    for (cid, node) in &validated {
                        cache.insert(cid.clone(), node.clone());
                    }
                }
                for (cid, node) in validated {
                    out.insert(cid, node);
                }
            }
            return Ok(out);
        }

        for chunk in misses.chunks(GRAPH_FETCH_BATCH_SIZE) {
            Self::check_rpc_deadline()?;
            let miss_bytes: Vec<Vec<u8>> = chunk.iter().map(|c| c.as_bytes().to_vec()).collect();
            let store = Arc::clone(&self.store);
            let repo_id = Arc::clone(&self.repo_id);
            let project_id_cell = Arc::clone(&self.project_id);
            let fetched = self
                .run_isolated_index_read(move |cancel| async move {
                    fetch_commit_nodes_batch(
                        &store,
                        &repo_id,
                        &project_id_cell,
                        &miss_bytes,
                        cancel,
                    )
                    .await
                })
                .await?;

            let project_id = self.resolve_project_id().await?;
            let validated = decode_fetched_commit_batch(
                project_id,
                chunk,
                &fetched,
                MissingCommitPolicy::Corruption,
            )
            .map_err(|e| IndexError::Other(e.into()))?;

            {
                let mut cache = self
                    .commit_graph_cache
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                for (cid, node) in &validated {
                    cache.insert(cid.clone(), node.clone());
                }
            }
            for (cid, node) in validated {
                out.insert(cid, node);
            }
        }
        Ok(out)
    }

    /// Fetches a batch of commit protos for revset predicate filtering behind
    /// `BACKEND_COMMIT_READ_SLOTS` and `run_isolated_metadata_read(IsolatedReadKind::Commit, ...)`.
    ///
    /// Skips `ROOT_COMMIT_ID` and uncommitted overlay commits (callers fall back to `JjStore`),
    /// validates every fetched proto via `validate_stored_commit`, opportunistically warms only
    /// this index's L1 `commit_graph_cache` (never L2), and returns per-commit results so missing
    /// or corrupt commits surface lazily only when that candidate is evaluated.
    async fn fetch_commits_batch_for_filter(
        &self,
        store: &Arc<JjStore>,
        ids: &[CommitId],
    ) -> Result<HashMap<CommitId, revset::PrefetchedCommit>, RevsetEvaluationError> {
        Self::check_rpc_deadline().map_err(|e| match e {
            IndexError::Other(source) => RevsetEvaluationError::Other(source),
            other => RevsetEvaluationError::Other(Box::new(other)),
        })?;
        if ids.is_empty() {
            return Ok(HashMap::new());
        }

        let mut to_fetch = Vec::with_capacity(ids.len());
        let mut seen = HashSet::with_capacity(ids.len());
        for cid in ids {
            if is_root_commit_id(cid) || self.overlay.contains_key(cid) {
                continue;
            }
            if seen.insert(cid.as_bytes()) {
                to_fetch.push(cid.clone());
            }
        }
        if to_fetch.is_empty() {
            return Ok(HashMap::new());
        }

        let mut out = HashMap::with_capacity(to_fetch.len());
        for chunk in to_fetch.chunks(GRAPH_FETCH_BATCH_SIZE) {
            Self::check_rpc_deadline().map_err(|e| match e {
                IndexError::Other(source) => RevsetEvaluationError::Other(source),
                other => RevsetEvaluationError::Other(Box::new(other)),
            })?;
            let miss_bytes: Vec<Vec<u8>> = chunk.iter().map(|c| c.as_bytes().to_vec()).collect();
            let composite = Arc::clone(&self.store);
            let repo_id = Arc::clone(&self.repo_id);
            let project_id_cell = Arc::clone(&self.project_id);
            let mut fetched = run_isolated_metadata_read(
                IsolatedReadKind::Commit,
                &BACKEND_COMMIT_READ_SLOTS,
                false,
                self.detached_read_timeout,
                |e| RevsetEvaluationError::Other(e.into()),
                move |mut cancel| async move {
                    let project_id =
                        resolve_project_id_cell(&composite, &repo_id, &project_id_cell)
                            .await
                            .map_err(|e| match e {
                                IndexError::Other(source) => RevsetEvaluationError::Other(source),
                                other => RevsetEvaluationError::Other(Box::new(other)),
                            })?;
                    if cancel.is_cancelled() {
                        return Err(RevsetEvaluationError::Other(
                            StoreError::Unavailable(
                                "commit batch read cancelled before fetching commits".to_string(),
                            )
                            .into(),
                        ));
                    }
                    composite
                        .get_commits_with_generations_batch_in_project(project_id, &miss_bytes)
                        .await
                        .map_err(|e| RevsetEvaluationError::Other(e.into()))
                },
            )
            .await?;

            let project_id = self
                .resolve_project_id()
                .await
                .map_err(|e| match e {
                    IndexError::Other(source) => RevsetEvaluationError::Other(source),
                    other => RevsetEvaluationError::Other(Box::new(other)),
                })?
                .to_string();

            let mut l1_warm: Vec<(CommitId, CommitGraphNode)> = Vec::with_capacity(chunk.len());
            for cid in chunk {
                let Some((mut proto_commit, generation)) = fetched.remove(cid.as_bytes()) else {
                    out.insert(
                        cid.clone(),
                        revset::PrefetchedCommit::Missing {
                            hash: cid.hex(),
                            project_id: project_id.clone(),
                        },
                    );
                    continue;
                };
                if let Err(err) = validate_stored_commit(cid, &mut proto_commit) {
                    out.insert(cid.clone(), revset::PrefetchedCommit::Store(err));
                    continue;
                }
                if let Ok(graph_node) = validate_stored_commit_node(cid, &proto_commit, generation)
                {
                    l1_warm.push((cid.clone(), graph_node));
                }
                match jj_server_lib::backend::commit_from_proto(proto_commit) {
                    Ok(backend_commit) => {
                        let jj_commit =
                            JjCommit::new(Arc::clone(store), cid.clone(), Arc::new(backend_commit));
                        out.insert(cid.clone(), revset::PrefetchedCommit::Ready(jj_commit));
                    }
                    Err(err) => {
                        out.insert(
                            cid.clone(),
                            revset::PrefetchedCommit::DecodeError(err.to_string()),
                        );
                    }
                }
            }
            if !l1_warm.is_empty() {
                let mut cache = self
                    .commit_graph_cache
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                for (cid, node) in l1_warm {
                    cache.insert(cid, node);
                }
            }
        }
        Ok(out)
    }

    /// Enforces per-walk and aggregate visit budgets for `ids` BEFORE issuing any metadata
    /// store queries, then fetches all nodes in bounded chunks of `GRAPH_FETCH_BATCH_SIZE`.
    pub(super) async fn fetch_commit_nodes_budgeted(
        &self,
        budget: &IndexWalkBudget,
        ids: &[CommitId],
        walk_visits: &mut usize,
    ) -> IndexResult<HashMap<CommitId, CommitGraphNode>> {
        Self::check_rpc_deadline()?;
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        Self::check_walk_count_with_budget(budget, walk_visits.saturating_add(ids.len()))?;
        for _ in ids {
            Self::record_walk_visit_with_budget(budget, walk_visits)?;
        }
        self.commit_nodes_batch_chunked(ids).await
    }

    /// Resolves per-commit graph metadata needed for bounded-revset validation: a lower bound on
    /// the shortest-path distance to `root()` (`Some(0)` for the virtual root commit, `Some(1)`
    /// for valid non-root commits with a direct root parent or `generation == 1`, `Some(2)` for
    /// valid non-root commits with `generation >= 2` and no direct root parent because
    /// `node.generation` tracks the longest rather than shortest path to `root()`, and `None` for
    /// legacy `generation == 0` / `u64::MAX` commits), together with cached
    /// `committer_timestamp_millis`, honoring the active `IndexWalkBudget` and RPC deadline.
    pub(crate) async fn commit_validation_info(
        &self,
        ids: &[CommitId],
    ) -> IndexResult<HashMap<CommitId, CommitValidationInfo>> {
        let budget = self.active_budget();
        let mut walk_visits = 0usize;
        let nodes = self
            .fetch_commit_nodes_budgeted(&budget, ids, &mut walk_visits)
            .await?;
        let mut out = HashMap::with_capacity(nodes.len());
        for (cid, node) in nodes {
            let min_generation = if is_root_commit_id(&cid) {
                Some(0)
            } else if !is_valid_generation(&cid, node.generation) {
                None
            } else if node.parents.iter().any(is_root_commit_id) {
                Some(1)
            } else {
                Some(node.generation.min(2))
            };
            out.insert(
                cid,
                CommitValidationInfo {
                    min_generation,
                    committer_timestamp_millis: node.committer_timestamp_millis,
                },
            );
        }
        Ok(out)
    }

    #[allow(clippy::too_many_arguments)]
    async fn enqueue_parents(
        &self,
        budget: &IndexWalkBudget,
        commit_id: &CommitId,
        curr_gen: u64,
        min_gen: u64,
        known_nodes: &mut HashMap<CommitId, CommitGraphNode>,
        proper_ancestors: &mut HashMap<CommitId, u64>,
        frontier: &mut BinaryHeap<GenCommitNode>,
        walk_visits: &mut usize,
    ) -> IndexResult<bool> {
        let parents = if let Some(node) = known_nodes.get(commit_id) {
            node.parents.clone()
        } else {
            let node = self.commit_node(commit_id).await?;
            let parents = node.parents.clone();
            known_nodes.insert(commit_id.clone(), node);
            parents
        };
        let mut to_fetch = Vec::new();
        let mut seen_fetch = HashSet::new();
        for p in parents {
            if is_root_commit_id(&p) {
                proper_ancestors.entry(p).or_insert(0);
                continue;
            }
            if let Some(&p_gen) = proper_ancestors.get(&p) {
                if p_gen == u64::MAX || p_gen >= curr_gen {
                    return Ok(true);
                }
                continue;
            }
            if let Some(p_node) = known_nodes.get(&p) {
                let p_gen = effective_generation(&p, p_node.generation);
                proper_ancestors.insert(p.clone(), p_gen);
                if p_gen == u64::MAX || p_gen >= curr_gen {
                    return Ok(true);
                }
                if p_gen > min_gen {
                    frontier.push(GenCommitNode(p_gen, p));
                }
                continue;
            }
            if seen_fetch.insert(p.clone()) {
                to_fetch.push(p);
            }
        }
        if to_fetch.is_empty() {
            return Ok(false);
        }
        let fetched = self
            .fetch_commit_nodes_budgeted(budget, &to_fetch, walk_visits)
            .await?;
        let mut anomaly = false;
        for p in to_fetch {
            let p_gen = effective_generation(&p, fetched[&p].generation);
            proper_ancestors.insert(p.clone(), p_gen);
            if p_gen == u64::MAX || p_gen >= curr_gen {
                anomaly = true;
            } else if p_gen > min_gen {
                frontier.push(GenCommitNode(p_gen, p));
            }
        }
        known_nodes.extend(fetched);
        Ok(anomaly)
    }

    async fn heads_unpruned(
        &self,
        budget: &IndexWalkBudget,
        unique: &[CommitId],
        known_nodes: &mut HashMap<CommitId, CommitGraphNode>,
        walk_visits: &mut usize,
    ) -> IndexResult<Vec<CommitId>> {
        *walk_visits = walk_visits.saturating_add(unique.len());
        Self::check_walk_count_with_budget(budget, *walk_visits)?;
        let mut remaining: HashSet<CommitId> = unique.iter().cloned().collect();
        let mut visited: HashSet<CommitId> = unique.iter().cloned().collect();
        let mut wave: Vec<CommitId> = unique.to_vec();
        let mut root_reached = false;
        while remaining.len() > 1 && (wave.len() > 1 || (!wave.is_empty() && root_reached)) {
            Self::check_rpc_deadline()?;
            let to_fetch: Vec<CommitId> = wave
                .iter()
                .filter(|cid| !known_nodes.contains_key(*cid))
                .cloned()
                .collect();
            if !to_fetch.is_empty() {
                let fetched = self
                    .fetch_commit_nodes_budgeted(budget, &to_fetch, walk_visits)
                    .await?;
                known_nodes.extend(fetched);
            }
            let mut next_wave = Vec::new();
            for cid in wave {
                let mut has_non_root_parent = false;
                for p in &known_nodes[&cid].parents {
                    if !is_root_commit_id(p) {
                        has_non_root_parent = true;
                        remaining.remove(p);
                        if visited.insert(p.clone()) {
                            next_wave.push(p.clone());
                        }
                    }
                }
                root_reached |= !has_non_root_parent;
            }
            wave = next_wave;
        }
        let mut heads: Vec<CommitId> = remaining.into_iter().collect();
        heads.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        Ok(heads)
    }

    pub(super) async fn heads_with_monotonicity(
        &self,
        budget: &IndexWalkBudget,
        candidates: &mut (dyn Iterator<Item = &CommitId> + Send),
    ) -> IndexResult<(Vec<CommitId>, bool)> {
        Self::check_rpc_deadline()?;
        let mut unique = Vec::new();
        let mut seen = HashSet::new();
        for c in candidates {
            if seen.insert(c.clone()) {
                unique.push(c.clone());
            }
        }
        if unique.len() <= 1 {
            return Ok((unique, true));
        }
        unique.retain(|c| !is_root_commit_id(c));
        if unique.len() <= 1 {
            return Ok((unique, true));
        }

        // Charge aggregate visit budget upfront before querying storage (so views with >
        // `max_walk_commits` unchanged heads still reconcile within `max_total_walk_visits`,
        // while oversized inputs fail with 0 store reads), and fetch in bounded chunks.
        for _ in &unique {
            Self::record_aggregate_visit_with_budget(budget)?;
        }
        let mut known_nodes = self.commit_nodes_batch_chunked(&unique).await?;
        let mut walk_visits = 0usize;

        let mut cand_nodes = Vec::with_capacity(unique.len());
        let mut has_anomaly = false;
        for c in &unique {
            let eff_gen = effective_generation(c, known_nodes[c].generation);
            if eff_gen == u64::MAX {
                has_anomaly = true;
            } else {
                for p in &known_nodes[c].parents {
                    if let Some(p_node) = known_nodes.get(p) {
                        let p_gen = effective_generation(p, p_node.generation);
                        if p_gen == u64::MAX || p_gen >= eff_gen {
                            has_anomaly = true;
                        }
                    }
                }
            }
            cand_nodes.push(GenCommitNode(eff_gen, c.clone()));
        }

        if has_anomaly {
            let heads = self
                .heads_unpruned(budget, &unique, &mut known_nodes, &mut walk_visits)
                .await?;
            return Ok((heads, false));
        }

        let min_gen = cand_nodes.iter().map(|n| n.0).min().unwrap_or(0);
        cand_nodes.sort_by(|a, b| b.cmp(a));

        let mut proper_ancestors: HashMap<CommitId, u64> = HashMap::new();
        let mut frontier: BinaryHeap<GenCommitNode> = BinaryHeap::new();
        let mut heads = Vec::new();

        for GenCommitNode(cand_gen, cand_id) in cand_nodes {
            Self::check_rpc_deadline()?;
            while frontier.peek().is_some_and(|top| top.0 > cand_gen) {
                Self::check_rpc_deadline()?;
                let Some(GenCommitNode(curr_gen, curr_id)) = frontier.pop() else {
                    break;
                };
                if curr_gen > min_gen
                    && self
                        .enqueue_parents(
                            budget,
                            &curr_id,
                            curr_gen,
                            min_gen,
                            &mut known_nodes,
                            &mut proper_ancestors,
                            &mut frontier,
                            &mut walk_visits,
                        )
                        .await?
                {
                    let unpruned = self
                        .heads_unpruned(budget, &unique, &mut known_nodes, &mut walk_visits)
                        .await?;
                    return Ok((unpruned, false));
                }
            }
            if proper_ancestors.contains_key(&cand_id) {
                continue;
            }
            if cand_gen > min_gen
                && self
                    .enqueue_parents(
                        budget,
                        &cand_id,
                        cand_gen,
                        min_gen,
                        &mut known_nodes,
                        &mut proper_ancestors,
                        &mut frontier,
                        &mut walk_visits,
                    )
                    .await?
            {
                let unpruned = self
                    .heads_unpruned(budget, &unique, &mut known_nodes, &mut walk_visits)
                    .await?;
                return Ok((unpruned, false));
            }
            heads.push(cand_id);
        }

        heads.retain(|h| !proper_ancestors.contains_key(h));
        heads.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        Ok((heads, true))
    }

    pub(super) async fn common_ancestors_with_budget(
        &self,
        budget: &IndexWalkBudget,
        set1: &[CommitId],
        set2: &[CommitId],
    ) -> IndexResult<Vec<CommitId>> {
        if set1.is_empty() || set2.is_empty() {
            return Ok(Vec::new());
        }
        let walk_visits = Arc::new(AtomicUsize::new(0));
        let record_ca_visit =
            |walk_budget: &IndexWalkBudget, counter: &AtomicUsize| -> IndexResult<()> {
                Self::check_rpc_deadline()?;
                let prev = counter.fetch_add(1, AtomicOrdering::Relaxed);
                Self::check_walk_count_with_budget(walk_budget, prev.saturating_add(1))?;
                Self::record_aggregate_visit_with_budget(walk_budget)?;
                Ok(())
            };

        let mut all_starts = Vec::with_capacity(set1.len() + set2.len());
        for c in set1.iter().chain(set2.iter()) {
            if !is_root_commit_id(c) {
                record_ca_visit(budget, &walk_visits)?;
            }
            all_starts.push(c.clone());
        }
        let fetched_starts = self.commit_nodes_batch_chunked(&all_starts).await?;
        let start1: Vec<GenCommitNode> = set1
            .iter()
            .map(|c| {
                GenCommitNode(
                    effective_generation(c, fetched_starts[c].generation),
                    c.clone(),
                )
            })
            .collect();
        let start2: Vec<GenCommitNode> = set2
            .iter()
            .map(|c| {
                GenCommitNode(
                    effective_generation(c, fetched_starts[c].generation),
                    c.clone(),
                )
            })
            .collect();

        let root_id = root_commit_id();
        let this = self.clone();
        let budget_for_closure = budget.clone();
        let walk_visits_for_closure = Arc::clone(&walk_visits);
        let common_nodes = jj_lib::dag_walk_async::closest_common_nodes(
            start1,
            start2,
            |n: &GenCommitNode| n.1.clone(),
            move |n: &GenCommitNode| {
                let this = this.clone();
                let cid = n.1.clone();
                let root_id = root_id.clone();
                let walk_budget = budget_for_closure.clone();
                let walk_visits = Arc::clone(&walk_visits_for_closure);
                async move {
                    if cid == root_id {
                        return Ok::<Vec<GenCommitNode>, IndexError>(Vec::new());
                    }
                    let mut parents = this.commit_node(&cid).await?.parents;
                    if parents.is_empty() {
                        parents.push(root_id.clone());
                    }
                    for p in &parents {
                        Self::check_rpc_deadline()?;
                        if p != &root_id {
                            let prev = walk_visits.fetch_add(1, AtomicOrdering::Relaxed);
                            Self::check_walk_count_with_budget(
                                &walk_budget,
                                prev.saturating_add(1),
                            )?;
                            Self::record_aggregate_visit_with_budget(&walk_budget)?;
                        }
                    }
                    let fetched = this.commit_nodes_batch_chunked(&parents).await?;
                    let mut out = Vec::with_capacity(parents.len());
                    for p in parents {
                        let eff = effective_generation(&p, fetched[&p].generation);
                        out.push(GenCommitNode(eff, p));
                    }
                    Ok(out)
                }
            },
        )
        .await?;
        let common_ids: Vec<CommitId> = common_nodes.into_iter().map(|n| n.1).collect();
        self.heads_with_monotonicity(budget, &mut common_ids.iter())
            .await
            .map(|(heads, _)| heads)
    }
}

#[async_trait]
impl Index for ServerIndex {
    async fn shortest_unique_commit_id_prefix_len(
        &self,
        _commit_id: &CommitId,
    ) -> IndexResult<usize> {
        Ok(12)
    }

    /// Resolves a commit-ID hex prefix against the transaction overlay and the project's
    /// `Commits` table (matching the project-level read boundary). Because the `Commits` table is
    /// project-scoped, short prefixes can resolve to or collide (`AmbiguousMatch`) with commits in
    /// sibling repositories of the same project. Each uncached store lookup (exact point read or
    /// prefix scan) is bounded per RPC by `max_prefix_lookups`.
    async fn resolve_commit_id_prefix(
        &self,
        prefix: &HexPrefix,
    ) -> IndexResult<PrefixResolution<CommitId>> {
        Self::check_rpc_deadline()?;
        let budget = self.active_budget();
        if prefix.lower_bound_bytes().len() > jj_server_common::COMMIT_ID_LENGTH {
            return Ok(PrefixResolution::NoMatch);
        }
        if let Some(full_bytes) = prefix.as_full_bytes()
            && full_bytes.len() == jj_server_common::COMMIT_ID_LENGTH
        {
            let exact_id = CommitId::from_bytes(full_bytes);
            if is_root_commit_id(&exact_id)
                || self.overlay.contains_key(&exact_id)
                || self
                    .commit_graph_cache
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(&exact_id)
                    .is_some()
            {
                return Ok(PrefixResolution::SingleMatch(exact_id));
            }
            Self::record_prefix_lookup_with_budget(&budget)?;
            return if self.has_id(&exact_id).await? {
                Ok(PrefixResolution::SingleMatch(exact_id))
            } else {
                Ok(PrefixResolution::NoMatch)
            };
        }

        let overlay_match = self.overlay.resolve_prefix(prefix);
        if overlay_match == PrefixResolution::AmbiguousMatch {
            return Ok(PrefixResolution::AmbiguousMatch);
        }

        Self::record_prefix_lookup_with_budget(&budget)?;
        let project_id = self.resolve_project_id().await?;
        let store_res = self
            .store
            .resolve_commit_prefix_in_project(project_id, &prefix.hex())
            .await
            .map_err(|e| IndexError::Other(e.into()))?;
        let store_match = match store_res {
            IdPrefixResolution::NoMatch => PrefixResolution::NoMatch,
            IdPrefixResolution::SingleMatch(bytes) => {
                if bytes.len() != jj_server_common::COMMIT_ID_LENGTH {
                    return Err(IndexError::Other(
                        StoreError::Corruption(format!(
                            "stored commit prefix match has invalid length {} (expected {})",
                            bytes.len(),
                            jj_server_common::COMMIT_ID_LENGTH
                        ))
                        .into(),
                    ));
                }
                PrefixResolution::SingleMatch(CommitId::from_bytes(&bytes))
            }
            IdPrefixResolution::AmbiguousMatch => PrefixResolution::AmbiguousMatch,
        };
        Ok(merge_commit_prefix_resolutions(overlay_match, store_match))
    }

    async fn has_id(&self, commit_id: &CommitId) -> IndexResult<bool> {
        Ok(self.try_commit_node(commit_id).await?.is_some())
    }

    async fn is_ancestor(
        &self,
        ancestor_id: &CommitId,
        descendant_id: &CommitId,
    ) -> IndexResult<bool> {
        Self::check_rpc_deadline()?;
        let budget = self.active_budget();
        if ancestor_id == descendant_id || is_root_commit_id(ancestor_id) {
            return Ok(true);
        }
        if is_root_commit_id(descendant_id) {
            return Ok(false);
        }
        let mut walk_visits = 0usize;
        Self::record_walk_visit_with_budget(&budget, &mut walk_visits)?;
        let mut node_map = self
            .commit_nodes_batch_chunked(&[ancestor_id.clone(), descendant_id.clone()])
            .await?;
        let Some(desc_node) = node_map.remove(descendant_id) else {
            return Err(IndexError::Other(
                StoreError::Corruption(format!(
                    "corrupt commit graph: missing descendant commit {}",
                    descendant_id.hex()
                ))
                .into(),
            ));
        };
        let Some(anc_node) = node_map.remove(ancestor_id) else {
            return Err(IndexError::Other(
                StoreError::Corruption(format!(
                    "corrupt commit graph: missing ancestor commit {}",
                    ancestor_id.hex()
                ))
                .into(),
            ));
        };

        if desc_node.parents.contains(ancestor_id) {
            return Ok(true);
        }
        if anc_node.parents.contains(descendant_id) {
            return Ok(false);
        }

        let target_gen = effective_generation(ancestor_id, anc_node.generation);
        let desc_gen = effective_generation(descendant_id, desc_node.generation);
        let mut prune = target_gen < u64::MAX && desc_gen < u64::MAX;
        if prune && desc_gen <= target_gen {
            return Ok(false);
        }

        let mut visited: HashMap<CommitId, u64> =
            HashMap::from([(descendant_id.clone(), desc_gen)]);
        node_map.insert(descendant_id.clone(), desc_node);
        let mut heap: BinaryHeap<GenCommitNode> =
            BinaryHeap::from([GenCommitNode(desc_gen, descendant_id.clone())]);
        let mut pruned_nodes: Vec<GenCommitNode> = Vec::new();

        while let Some(GenCommitNode(curr_gen, curr_id)) = heap.pop() {
            Self::check_rpc_deadline()?;
            let node = match node_map.remove(&curr_id) {
                Some(n) => n,
                None => self.commit_node(&curr_id).await?,
            };
            let mut to_fetch = Vec::new();
            let mut seen_fetch = HashSet::new();
            for p in node.parents {
                if &p == ancestor_id {
                    return Ok(true);
                }
                if is_root_commit_id(&p) {
                    continue;
                }
                if let Some(&p_gen) = visited.get(&p) {
                    if prune && (p_gen == u64::MAX || p_gen >= curr_gen) {
                        prune = false;
                        heap.extend(pruned_nodes.drain(..));
                    }
                    continue;
                }
                if seen_fetch.insert(p.clone()) {
                    to_fetch.push(p);
                }
            }
            if to_fetch.is_empty() {
                continue;
            }
            let fetched = self
                .fetch_commit_nodes_budgeted(&budget, &to_fetch, &mut walk_visits)
                .await?;
            for p in to_fetch {
                let p_gen = effective_generation(&p, fetched[&p].generation);
                visited.insert(p.clone(), p_gen);
                if prune && (p_gen == u64::MAX || p_gen >= curr_gen) {
                    prune = false;
                    heap.extend(pruned_nodes.drain(..));
                }
                if !prune || p_gen > target_gen || p_gen == u64::MAX {
                    heap.push(GenCommitNode(p_gen, p));
                } else {
                    pruned_nodes.push(GenCommitNode(p_gen, p));
                }
            }
            node_map.extend(fetched);
        }
        Ok(false)
    }

    async fn common_ancestors(
        &self,
        set1: &[CommitId],
        set2: &[CommitId],
    ) -> IndexResult<Vec<CommitId>> {
        let budget = self.active_budget();
        self.common_ancestors_with_budget(&budget, set1, set2).await
    }

    fn all_heads_for_gc(&self) -> IndexResult<Box<dyn Iterator<Item = CommitId> + '_>> {
        Err(IndexError::AllHeadsForGcUnsupported)
    }

    async fn heads(
        &self,
        candidates: &mut (dyn Iterator<Item = &CommitId> + Send),
    ) -> IndexResult<Vec<CommitId>> {
        let budget = self.active_budget();
        self.heads_with_monotonicity(&budget, candidates)
            .await
            .map(|(heads, _)| heads)
    }

    async fn changed_paths_in_commit(
        &self,
        _commit_id: &CommitId,
    ) -> IndexResult<Option<Box<dyn Iterator<Item = RepoPathBuf> + '_>>> {
        Ok(None)
    }

    fn evaluate_revset(
        &self,
        expression: &ResolvedExpression,
        store: &Arc<JjStore>,
    ) -> Result<Box<dyn Revset>, RevsetEvaluationError> {
        let budget = self.active_budget();
        revset::evaluate(
            self.with_pinned_budget(budget.clone()),
            budget,
            Arc::clone(store),
            expression,
        )
    }
}

impl ReadonlyIndex for ServerIndex {
    fn as_index(&self) -> &dyn Index {
        self
    }

    fn change_id_index(
        &self,
        heads: &mut dyn Iterator<Item = &CommitId>,
    ) -> IndexResult<Box<dyn ChangeIdIndex>> {
        Ok(Box::new(ServerChangeIdIndex::new(self.clone(), heads)))
    }

    fn start_modification(&self) -> Box<dyn MutableIndex> {
        Box::new(ServerMutableIndex::from_readonly(self))
    }
}

/// Copy-on-write mutable transaction overlay over an immutable [`ServerIndex`].
///
/// Already-persisted commits (written via `ServerBackend::write_commit`) are promoted
/// directly into the bounded `commit_graph_cache` so chained transactions keep the overlay
/// empty with O(1) cost and never hit the overlay cap. Unpersisted commits live strictly
/// inside the transaction-local `delta` `BTreeMap` (capped at `max_overlay_commits`),
/// without cloning or mutating the parent [`ServerIndex`].
pub struct ServerMutableIndex {
    parent: Arc<ServerIndex>,
    delta: Arc<BTreeMap<CommitId, CommitGraphNode>>,
    overlay_version: u64,
    change_id_cache: ChangeIdIndexCache,
}

impl Clone for ServerMutableIndex {
    fn clone(&self) -> Self {
        Self {
            parent: Arc::clone(&self.parent),
            delta: Arc::clone(&self.delta),
            overlay_version: self.overlay_version,
            change_id_cache: new_change_id_index_cache(),
        }
    }
}

impl Debug for ServerMutableIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerMutableIndex")
            .field("parent", &self.parent)
            .field("delta_len", &self.delta.len())
            .field("overlay_version", &self.overlay_version)
            .finish()
    }
}

impl ServerMutableIndex {
    fn from_readonly(parent: &ServerIndex) -> Self {
        Self {
            parent: Arc::new(parent.clone()),
            delta: Arc::new(BTreeMap::new()),
            overlay_version: parent.overlay_version,
            change_id_cache: new_change_id_index_cache(),
        }
    }

    fn overlay_len(&self) -> usize {
        self.parent.overlay.len().saturating_add(self.delta.len())
    }

    fn contains_overlay_key(&self, commit_id: &CommitId) -> bool {
        self.delta.contains_key(commit_id) || self.parent.overlay.contains_key(commit_id)
    }

    fn snapshot(&self) -> ServerIndex {
        let mut overlay = self.parent.overlay.clone();
        if !self.delta.is_empty() {
            overlay.push_snapshot_layer(Arc::clone(&self.delta));
        }
        ServerIndex {
            store: Arc::clone(&self.parent.store),
            repo_id: Arc::clone(&self.parent.repo_id),
            project_id: Arc::clone(&self.parent.project_id),
            budget: self.parent.budget.clone(),
            index_read_slots: Arc::clone(&self.parent.index_read_slots),
            detached_read_timeout: self.parent.detached_read_timeout,
            commit_graph_cache: Arc::clone(&self.parent.commit_graph_cache),
            shared_commit_graph_cache: self.parent.shared_commit_graph_cache.clone(),
            change_id_cache: Arc::clone(&self.change_id_cache),
            overlay,
            overlay_version: self.overlay_version,
            max_overlay_commits: self.parent.max_overlay_commits,
        }
    }

    fn into_readonly(self) -> IndexStoreResult<ServerIndex> {
        let total = self.overlay_len();
        if total > self.parent.max_overlay_commits {
            return Err(IndexStoreError::Write(
                format!(
                    "in-memory mutable index overlay exceeded safety limit of {} commits (got {total})",
                    self.parent.max_overlay_commits
                )
                .into(),
            ));
        }
        let mut overlay = self.parent.overlay.clone();
        overlay.push_compacted_layer(self.delta);
        Ok(ServerIndex {
            store: Arc::clone(&self.parent.store),
            repo_id: Arc::clone(&self.parent.repo_id),
            project_id: Arc::clone(&self.parent.project_id),
            budget: self.parent.budget.clone(),
            index_read_slots: Arc::clone(&self.parent.index_read_slots),
            detached_read_timeout: self.parent.detached_read_timeout,
            commit_graph_cache: Arc::clone(&self.parent.commit_graph_cache),
            shared_commit_graph_cache: self.parent.shared_commit_graph_cache.clone(),
            change_id_cache: new_change_id_index_cache(),
            overlay,
            overlay_version: self.overlay_version,
            max_overlay_commits: self.parent.max_overlay_commits,
        })
    }
}

#[async_trait]
impl Index for ServerMutableIndex {
    async fn shortest_unique_commit_id_prefix_len(
        &self,
        commit_id: &CommitId,
    ) -> IndexResult<usize> {
        self.snapshot()
            .shortest_unique_commit_id_prefix_len(commit_id)
            .await
    }

    async fn resolve_commit_id_prefix(
        &self,
        prefix: &HexPrefix,
    ) -> IndexResult<PrefixResolution<CommitId>> {
        self.snapshot().resolve_commit_id_prefix(prefix).await
    }

    async fn has_id(&self, commit_id: &CommitId) -> IndexResult<bool> {
        self.snapshot().has_id(commit_id).await
    }

    async fn is_ancestor(
        &self,
        ancestor_id: &CommitId,
        descendant_id: &CommitId,
    ) -> IndexResult<bool> {
        self.snapshot()
            .is_ancestor(ancestor_id, descendant_id)
            .await
    }

    async fn common_ancestors(
        &self,
        set1: &[CommitId],
        set2: &[CommitId],
    ) -> IndexResult<Vec<CommitId>> {
        self.snapshot().common_ancestors(set1, set2).await
    }

    fn all_heads_for_gc(&self) -> IndexResult<Box<dyn Iterator<Item = CommitId> + '_>> {
        Err(IndexError::AllHeadsForGcUnsupported)
    }

    async fn heads(
        &self,
        candidates: &mut (dyn Iterator<Item = &CommitId> + Send),
    ) -> IndexResult<Vec<CommitId>> {
        self.snapshot().heads(candidates).await
    }

    async fn changed_paths_in_commit(
        &self,
        _commit_id: &CommitId,
    ) -> IndexResult<Option<Box<dyn Iterator<Item = RepoPathBuf> + '_>>> {
        Ok(None)
    }

    fn evaluate_revset(
        &self,
        expression: &ResolvedExpression,
        store: &Arc<JjStore>,
    ) -> Result<Box<dyn Revset>, RevsetEvaluationError> {
        self.snapshot().evaluate_revset(expression, store)
    }
}

#[async_trait]
impl MutableIndex for ServerMutableIndex {
    fn as_index(&self) -> &dyn Index {
        self
    }

    fn change_id_index(
        &self,
        heads: &mut dyn Iterator<Item = &CommitId>,
    ) -> IndexResult<Box<dyn ChangeIdIndex + '_>> {
        Ok(Box::new(ServerChangeIdIndex::new(self.snapshot(), heads)))
    }

    async fn add_commit(&mut self, commit: &JjCommit) -> IndexResult<()> {
        ServerIndex::check_rpc_deadline()?;
        if is_root_commit_id(commit.id()) || self.contains_overlay_key(commit.id()) {
            return Ok(());
        }
        if self
            .parent
            .commit_graph_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(commit.id())
            .is_some()
        {
            return Ok(());
        }

        // In normal jj-lib transactions, `ServerBackend::write_commit` persists the commit
        // into `CompositeStore` before `MutableIndex::add_commit` runs. Cache persisted
        // commits in the bounded `commit_graph_cache` instead of accumulating them in the
        // in-memory overlay across chained transactions.
        if self.parent.try_commit_node(commit.id()).await?.is_some() {
            return Ok(());
        }

        let max_overlay = self.parent.max_overlay_commits;
        if self.overlay_len() >= max_overlay {
            return Err(IndexError::Other(
                format!(
                    "in-memory mutable index overlay exceeded safety limit of {max_overlay} commits"
                )
                .into(),
            ));
        }

        let parents = commit.parent_ids();
        let generation = if parents.is_empty() {
            1
        } else {
            let parent_nodes = self.snapshot().commit_nodes_batch_chunked(parents).await?;
            let mut max_parent_gen = 0u64;
            for p in parents {
                let eff = effective_generation(p, parent_nodes[p].generation);
                max_parent_gen = max_parent_gen.max(eff);
            }
            if max_parent_gen >= u64::MAX - 1 {
                0
            } else {
                max_parent_gen + 1
            }
        };
        let node = CommitGraphNode {
            generation,
            committer_timestamp_millis: commit.committer().timestamp.timestamp.0,
            change_id: commit.change_id().clone(),
            parents: parents.to_vec(),
        };
        Arc::make_mut(&mut self.delta).insert(commit.id().clone(), node);
        self.overlay_version = self.overlay_version.saturating_add(1);
        Ok(())
    }

    fn merge_in(&mut self, other: &dyn ReadonlyIndex) -> IndexResult<()> {
        let Some(other_idx) = other.downcast_ref::<ServerIndex>() else {
            return Err(IndexError::Other(
                "index to merge into ServerMutableIndex must be a ServerIndex".into(),
            ));
        };
        if other_idx.repo_id != self.parent.repo_id {
            return Err(IndexError::Other(
                format!(
                    "cannot merge ServerIndex for repo '{}' into repo '{}'",
                    other_idx.repo_id, self.parent.repo_id
                )
                .into(),
            ));
        }
        if let (Some(other_project), Some(self_project)) =
            (other_idx.project_id.get(), self.parent.project_id.get())
            && other_project != self_project
        {
            return Err(IndexError::Other(
                format!(
                    "cannot merge ServerIndex for project '{other_project}' into project '{self_project}'"
                )
                .into(),
            ));
        }
        if other_idx.overlay.is_empty() {
            return Ok(());
        }
        let mut new_entries = 0usize;
        for (cid, _) in other_idx.overlay.iter() {
            if !self.contains_overlay_key(cid) {
                new_entries = new_entries.saturating_add(1);
            }
        }
        if new_entries == 0 {
            return Ok(());
        }
        let max_overlay = self.parent.max_overlay_commits;
        let projected = self.overlay_len().saturating_add(new_entries);
        if projected > max_overlay {
            return Err(IndexError::Other(
                format!(
                    "in-memory mutable index overlay exceeded safety limit of {max_overlay} commits (projected {projected})"
                )
                .into(),
            ));
        }
        let delta = Arc::make_mut(&mut self.delta);
        for (cid, node) in other_idx.overlay.iter() {
            if !self.parent.overlay.contains_key(cid) && !delta.contains_key(cid) {
                delta.insert(cid.clone(), node.clone());
            }
        }
        self.overlay_version = self.overlay_version.saturating_add(1);
        Ok(())
    }
}

pub struct ServerIndexStore {
    index: ServerIndex,
}

impl Debug for ServerIndexStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerIndexStore")
            .field("repo_id", &self.index.repo_id)
            .field("limits", &self.index.budget.limits())
            .field("pinned_project_id", &self.index.project_id.get())
            .finish()
    }
}

impl ServerIndexStore {
    pub fn new(store: Arc<CompositeStore>, repo_id: String) -> Self {
        Self::with_budget(store, repo_id, IndexWalkBudget::default())
    }

    pub fn with_budget(
        store: Arc<CompositeStore>,
        repo_id: String,
        budget: IndexWalkBudget,
    ) -> Self {
        Self {
            index: ServerIndex::with_budget(store, repo_id, budget),
        }
    }

    pub fn with_project_id(
        store: Arc<CompositeStore>,
        repo_id: String,
        project_id: String,
    ) -> Self {
        Self::with_project_id_and_budget(store, repo_id, project_id, IndexWalkBudget::default())
    }

    pub fn with_project_id_and_budget(
        store: Arc<CompositeStore>,
        repo_id: String,
        project_id: String,
        budget: IndexWalkBudget,
    ) -> Self {
        Self {
            index: ServerIndex::with_budget_and_project(store, repo_id, project_id, budget),
        }
    }

    pub fn with_project_id_and_cache_capacity(
        store: Arc<CompositeStore>,
        repo_id: String,
        project_id: String,
        commit_graph_cache_capacity: usize,
    ) -> Self {
        Self {
            index: ServerIndex::with_project_id_and_cache_capacity(
                store,
                repo_id,
                project_id,
                commit_graph_cache_capacity,
            ),
        }
    }

    pub fn with_project_id_budget_and_cache_capacity(
        store: Arc<CompositeStore>,
        repo_id: String,
        project_id: String,
        budget: IndexWalkBudget,
        commit_graph_cache_capacity: usize,
    ) -> Self {
        Self {
            index: ServerIndex::with_project_id_budget_and_cache_capacity(
                store,
                repo_id,
                project_id,
                budget,
                commit_graph_cache_capacity,
            ),
        }
    }

    pub(crate) fn from_index(index: ServerIndex) -> Self {
        Self { index }
    }

    /// Attaches an opt-in, `AuthorizedStore`-minted [`ScopedCommitGraphCache`] to the underlying
    /// [`ServerIndex`].
    pub fn with_shared_commit_graph_cache(mut self, shared_cache: ScopedCommitGraphCache) -> Self {
        self.index = self.index.with_shared_commit_graph_cache(shared_cache);
        self
    }
}

#[async_trait(?Send)]
impl IndexStore for ServerIndexStore {
    fn name(&self) -> &str {
        "server"
    }

    async fn get_index_at_op(
        &self,
        _op: &JjOperation,
        _store: &Arc<JjStore>,
    ) -> IndexStoreResult<Box<dyn ReadonlyIndex>> {
        Ok(Box::new(self.index.clone()))
    }

    fn write_index(
        &self,
        index: Box<dyn MutableIndex>,
        _op: &JjOperation,
    ) -> IndexStoreResult<Box<dyn ReadonlyIndex>> {
        let Some(mut_index) = index.downcast::<ServerMutableIndex>() else {
            return Err(IndexStoreError::Write(
                "ServerIndexStore::write_index requires a ServerMutableIndex".into(),
            ));
        };
        Ok(Box::new(mut_index.into_readonly()?))
    }
}
