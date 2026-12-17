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

//! Repo-scoped, bounded change-ID walker powering [`ServerChangeIdIndex`] and
//! `BackendService::ResolveChangePrefix`.
//!
//! # Storage, Ordering, and Truncation Invariants
//! Never queries or maintains a project-wide change-ID index (`docs/decisions/storage.md`).
//! Walks at most `max_commits` commits reachable from the caller's repository `heads` in
//! 64-commit metadata batches using a two-phase stratified priority walk: Phase A prioritizes
//! heads and mutable draft branches (via an exact dual-frontier stop walk when `immutable_heads`
//! is supplied, or a bounded 25% round-robin reserve otherwise), and Phase B fills the remaining
//! window in descending generation order while lazily materializing deferred Phase A parents.
//! Caches non-degraded built maps per `(sorted_heads, sorted_immutable_heads, overlay_version)`,
//! records truncation on the active per-request [`IndexWalkBudget`] (never on shared
//! [`ServerIndex`]), clamps `shortest_unique_prefix_len` to >= 12 when truncated, and fails
//! `divergent()` closed with [`IndexWalkBudgetExceeded`] for unindexed commits beyond the cutoff.

use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet, VecDeque};
use std::ops::Bound;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use async_trait::async_trait;
use jj_lib::backend::{ChangeId, CommitId};
use jj_lib::hex_util;
use jj_lib::index::{
    ChangeIdIndex, IndexError, IndexResult, ResolvedChangeState, ResolvedChangeTargets,
};
use jj_lib::object_id::{HexPrefix, ObjectId, PrefixResolution};
use jj_server_common::backend::ObjectPrefixStatus;
use tokio::sync::OnceCell;

use super::super::BoundedCache;
use super::{
    BACKEND_INDEX_READ_SLOTS, CommitGraphNode, GRAPH_FETCH_BATCH_SIZE, GenCommitNode,
    IndexWalkBudget, IndexWalkBudgetExceeded, ScopedCommitGraphCache, ServerIndex,
    effective_generation, is_root_commit_id, is_valid_generation, root_commit_node,
    validate_stored_commit_node,
};
use crate::auth::{AuthorizedStore, ReadAccess};
use crate::store::StoreError;

/// Maximum number of commits indexed per repo-scoped [`ServerChangeIdIndex`] walk.
pub const MAX_CHANGE_ID_INDEX_COMMITS: usize = 4_096;

const CHANGE_ID_INDEX_CACHE_CAPACITY: usize = 16;
const CHANGE_ID_FRONTIER_BATCH_SIZE: usize = 64;

/// Builds keyed by `(sorted_heads, sorted_immutable_heads, overlay_version)`. Each entry is a
/// shared cell, so concurrent lookups for the same key wait for one build instead of each walking
/// the commit graph (jj-lib resolves the symbols of a revset concurrently, and `MutableRepo`
/// creates a fresh [`ServerChangeIdIndex`] per change-ID symbol).
pub(super) type ChangeIdIndexCache = Arc<Mutex<BoundedCache<ChangeIdIndexCacheKey, SharedBuild>>>;

pub(super) type ChangeIdIndexCacheKey = (Vec<CommitId>, Option<Vec<CommitId>>, u64);
type SharedBuild = Arc<OnceCell<Arc<BuiltChangeIdIndex>>>;

pub(super) fn new_change_id_index_cache() -> ChangeIdIndexCache {
    Arc::new(Mutex::new(BoundedCache::with_capacity(
        CHANGE_ID_INDEX_CACHE_CAPACITY,
    )))
}

/// How the shared change-ID graph walker maps a commit ID absent from `MetadataStore`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MissingCommitPolicy {
    /// Return [`StoreError::ObjectNotFound`] (`NOT_FOUND`), used by `ResolveChangePrefix`.
    NotFound,
    /// Return [`StoreError::Corruption`] (`DATA_LOSS`), used by [`ServerIndex`].
    Corruption,
}

/// How the shared change-ID graph walker handles walk-cap / budget boundaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WalkCapPolicy {
    /// Cap initial head fetches and traversal at `max_commits` and report `truncated = true`,
    /// used by `ResolveChangePrefix`.
    Truncate,
    /// Enforce the active [`IndexWalkBudget`] before fetching batches (failing closed with
    /// `IndexWalkBudgetExceeded`) while bounding indexing at `max_commits` with `truncated = true`,
    /// used by [`ServerIndex`].
    BudgetError,
}

fn missing_commit_error(
    project_id: &str,
    cid: &CommitId,
    missing_policy: MissingCommitPolicy,
) -> StoreError {
    match missing_policy {
        MissingCommitPolicy::NotFound => StoreError::ObjectNotFound {
            message: format!("commit {} not found in project '{project_id}'", cid.hex()),
        },
        MissingCommitPolicy::Corruption => StoreError::Corruption(format!(
            "corrupt commit graph: missing commit {} in project {project_id}",
            cid.hex()
        )),
    }
}

pub(super) fn decode_fetched_commit_batch(
    project_id: &str,
    chunk: &[CommitId],
    fetched: &HashMap<Vec<u8>, (jj_server_common::backend::Commit, u64)>,
    missing_policy: MissingCommitPolicy,
) -> Result<Vec<(CommitId, CommitGraphNode)>, StoreError> {
    let mut validated = Vec::with_capacity(chunk.len());
    for cid in chunk {
        let Some((proto_commit, generation)) = fetched.get(cid.as_bytes()) else {
            return Err(missing_commit_error(project_id, cid, missing_policy));
        };
        let node = validate_stored_commit_node(cid, proto_commit, *generation)?;
        validated.push((cid.clone(), node));
    }
    Ok(validated)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WalkControl {
    Continue,
    StopEarly,
}

struct WalkOutcome {
    visited: HashSet<CommitId>,
    truncated: bool,
    stopped_early: bool,
    imm_budget_degraded: bool,
}

#[async_trait]
trait CommitGraphFetcher {
    type Error;

    fn check_deadline(&self) -> Result<(), Self::Error>;

    /// Remaining aggregate visit-budget headroom (in commit fetches) shared across the main walk
    /// and any optional `immutable_heads` stop-walk.
    fn remaining_total_headroom(&self) -> usize;

    /// Maximum additional commits that may be fetched while advancing the optional
    /// `immutable_heads` stop-walk without risking budget exhaustion while keeping
    /// `remaining_main_fetches` available for the main walk.
    fn imm_expand_headroom(&self, imm_walk_visits: usize, remaining_main_fetches: usize) -> usize;

    async fn fetch_nodes(
        &self,
        ids: &[CommitId],
        walk_visits: &mut usize,
    ) -> Result<HashMap<CommitId, CommitGraphNode>, Self::Error>;
}

struct ServerIndexFetcher<'a> {
    index: &'a ServerIndex,
    budget: &'a IndexWalkBudget,
}

#[async_trait]
impl CommitGraphFetcher for ServerIndexFetcher<'_> {
    type Error = IndexError;

    fn check_deadline(&self) -> Result<(), Self::Error> {
        ServerIndex::check_rpc_deadline()
    }

    fn remaining_total_headroom(&self) -> usize {
        self.budget.remaining_total_visits()
    }

    fn imm_expand_headroom(&self, imm_walk_visits: usize, remaining_main_fetches: usize) -> usize {
        let max_walk = self.budget.max_walk_commits();
        let rem_total = self.budget.remaining_total_visits();
        let per_walk = max_walk.saturating_sub(imm_walk_visits);
        let agg = rem_total.saturating_sub(remaining_main_fetches);
        per_walk.min(agg).min(MAX_CHANGE_ID_INDEX_COMMITS)
    }

    async fn fetch_nodes(
        &self,
        ids: &[CommitId],
        walk_visits: &mut usize,
    ) -> Result<HashMap<CommitId, CommitGraphNode>, Self::Error> {
        self.index
            .fetch_commit_nodes_budgeted(self.budget, ids, walk_visits)
            .await
    }
}

struct AuthorizedStoreFetcher<'a> {
    store: &'a AuthorizedStore<'a, ReadAccess>,
    project_id: &'a str,
    missing_policy: MissingCommitPolicy,
    shared_cache: Option<&'a ScopedCommitGraphCache>,
}

#[async_trait]
impl CommitGraphFetcher for AuthorizedStoreFetcher<'_> {
    type Error = StoreError;

    fn check_deadline(&self) -> Result<(), Self::Error> {
        if crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero()) {
            return Err(StoreError::DeadlineExceeded(
                "gRPC deadline expired during change-ID prefix resolution".to_string(),
            ));
        }
        Ok(())
    }

    fn remaining_total_headroom(&self) -> usize {
        usize::MAX
    }

    fn imm_expand_headroom(
        &self,
        _imm_walk_visits: usize,
        _remaining_main_fetches: usize,
    ) -> usize {
        0
    }

    async fn fetch_nodes(
        &self,
        ids: &[CommitId],
        walk_visits: &mut usize,
    ) -> Result<HashMap<CommitId, CommitGraphNode>, Self::Error> {
        self.check_deadline()?;
        if ids.is_empty() {
            return Ok(HashMap::new());
        }

        let mut out = HashMap::with_capacity(ids.len());
        let mut misses: Vec<CommitId> = Vec::new();
        let mut seen_misses: HashSet<&[u8]> = HashSet::new();

        for cid in ids {
            if out.contains_key(cid) {
                continue;
            }
            if is_root_commit_id(cid) {
                out.insert(cid.clone(), root_commit_node());
                continue;
            }
            if seen_misses.insert(cid.as_bytes()) {
                misses.push(cid.clone());
            }
        }

        if let Some(scoped) = self
            .shared_cache
            .filter(|cache| cache.project_id() == self.project_id)
        {
            if !misses.is_empty() {
                let to_fetch = if misses.len() > GRAPH_FETCH_BATCH_SIZE {
                    scoped.lookup_lru_hits(&misses, &mut out)?
                } else {
                    misses
                };
                if !to_fetch.is_empty() {
                    let composite = self.store.composite_store();
                    for chunk in to_fetch.chunks(GRAPH_FETCH_BATCH_SIZE) {
                        self.check_deadline()?;
                        let mut fetched = scoped
                            .get_or_fetch_batch(
                                chunk,
                                &composite,
                                &BACKEND_INDEX_READ_SLOTS,
                                Duration::from_secs(crate::resilience::DEFAULT_RPC_TIMEOUT_SECS),
                            )
                            .await?;
                        for cid in chunk {
                            let Some(node) = fetched.remove(cid) else {
                                return Err(missing_commit_error(
                                    self.project_id,
                                    cid,
                                    self.missing_policy,
                                ));
                            };
                            out.insert(cid.clone(), node);
                        }
                    }
                }
            }
        } else {
            for chunk in misses.chunks(CHANGE_ID_FRONTIER_BATCH_SIZE) {
                self.check_deadline()?;
                let miss_bytes: Vec<Vec<u8>> =
                    chunk.iter().map(|c| c.as_bytes().to_vec()).collect();
                let fetched = self
                    .store
                    .get_commits_with_generations_batch_in_project(self.project_id, &miss_bytes)
                    .await?;
                let validated = decode_fetched_commit_batch(
                    self.project_id,
                    chunk,
                    &fetched,
                    self.missing_policy,
                )?;
                for (cid, node) in validated {
                    out.insert(cid, node);
                }
            }
        }
        *walk_visits = walk_visits.saturating_add(ids.len());
        Ok(out)
    }
}

/// Deduplicated descending `(effective_generation, commit_id)` priority queue for Phase B.
struct PhaseBQueue {
    heap: BinaryHeap<GenCommitNode>,
    queued: HashSet<CommitId>,
}

impl PhaseBQueue {
    fn new() -> Self {
        Self {
            heap: BinaryHeap::new(),
            queued: HashSet::new(),
        }
    }

    fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }

    fn is_queued(&self, cid: &CommitId) -> bool {
        self.queued.contains(cid)
    }

    fn peek(&self) -> Option<&GenCommitNode> {
        self.heap.peek()
    }

    fn pop(&mut self) -> Option<GenCommitNode> {
        self.heap.pop()
    }

    fn enqueue(&mut self, cid: CommitId, raw_gen: u64) {
        if self.queued.insert(cid.clone()) {
            let eff = effective_generation(&cid, raw_gen);
            self.heap.push(GenCommitNode(eff, cid));
        }
    }

    fn prune_visited(&mut self, visited: &HashSet<CommitId>) {
        while self.heap.peek().is_some_and(|top| visited.contains(&top.1)) {
            self.heap.pop();
        }
    }
}

/// Dual-frontier stop-walk state over `::immutable_heads`.
///
/// Nodes fetched strictly while expanding `::immutable_heads` are stored in `imm_only_nodes`
/// (separate from the main `node_map`) until the main `heads` walk reaches them, so disjoint or
/// unreached immutable commits never consume `prefetch_ceiling` slots belonging to heads-reachable
/// commits.
struct ImmStopState {
    seen: HashSet<CommitId>,
    heap: BinaryHeap<GenCommitNode>,
    imm_only_nodes: HashMap<CommitId, CommitGraphNode>,
    stop_exact: bool,
    walk_visits: usize,
    expanded: usize,
    budget_degraded: bool,
}

impl ImmStopState {
    fn new() -> Self {
        Self {
            seen: HashSet::new(),
            heap: BinaryHeap::new(),
            imm_only_nodes: HashMap::new(),
            stop_exact: false,
            walk_visits: 0,
            expanded: 0,
            budget_degraded: false,
        }
    }

    fn get_node<'a>(
        &'a self,
        node_map: &'a HashMap<CommitId, CommitGraphNode>,
        cid: &CommitId,
    ) -> Option<&'a CommitGraphNode> {
        node_map.get(cid).or_else(|| self.imm_only_nodes.get(cid))
    }

    /// Promotes `cid` from `imm_only_nodes` into `node_map` once the main `heads` walk reaches it,
    /// avoiding a redundant storage read while counting only heads-reachable commits in `node_map`.
    fn promote_into_node_map(
        &mut self,
        node_map: &mut HashMap<CommitId, CommitGraphNode>,
        cid: &CommitId,
    ) {
        if !node_map.contains_key(cid)
            && let Some(node) = self.imm_only_nodes.remove(cid)
        {
            node_map.insert(cid.clone(), node);
        }
    }

    async fn init<F: CommitGraphFetcher>(
        &mut self,
        fetcher: &F,
        imm_heads: &[CommitId],
        max_commits: usize,
        node_map: &HashMap<CommitId, CommitGraphNode>,
    ) -> Result<(), F::Error> {
        let mut extra_imm: Vec<CommitId> = Vec::new();
        let mut seen_extra: HashSet<CommitId> = HashSet::new();
        for ih in imm_heads {
            if is_root_commit_id(ih) {
                if !node_map.contains_key(ih) {
                    self.imm_only_nodes
                        .entry(ih.clone())
                        .or_insert_with(root_commit_node);
                }
            } else if !node_map.contains_key(ih) && seen_extra.insert(ih.clone()) {
                extra_imm.push(ih.clone());
            }
        }
        let remaining_main_fetches = max_commits.saturating_sub(node_map.len());
        let init_headroom = fetcher.imm_expand_headroom(self.walk_visits, remaining_main_fetches);
        if extra_imm.len() <= init_headroom && extra_imm.len() <= MAX_CHANGE_ID_INDEX_COMMITS {
            if !extra_imm.is_empty() {
                let fetched_imm = fetcher
                    .fetch_nodes(&extra_imm, &mut self.walk_visits)
                    .await?;
                self.expanded = self.expanded.saturating_add(extra_imm.len());
                self.imm_only_nodes.extend(fetched_imm);
            }
            let mut all_valid = true;
            for ih in imm_heads {
                let Some(raw_gen) = self.get_node(node_map, ih).map(|node| node.generation) else {
                    all_valid = false;
                    continue;
                };
                if !self.seen.insert(ih.clone()) {
                    continue;
                }
                if !is_valid_generation(ih, raw_gen) {
                    all_valid = false;
                } else if !is_root_commit_id(ih) {
                    let eff = effective_generation(ih, raw_gen);
                    self.heap.push(GenCommitNode(eff, ih.clone()));
                }
            }
            self.stop_exact = all_valid && !self.heap.is_empty();
        } else {
            if extra_imm.len() > init_headroom && extra_imm.len() <= MAX_CHANGE_ID_INDEX_COMMITS {
                self.budget_degraded = true;
            }
            for ih in imm_heads {
                if node_map.contains_key(ih) || self.imm_only_nodes.contains_key(ih) {
                    self.seen.insert(ih.clone());
                }
            }
        }
        Ok(())
    }

    /// Advances the monotonic `immutable_heads` max-heap until no unexpanded immutable ancestor has
    /// `generation > target_gen`. When generations are strictly monotonic, every commit in
    /// `::immutable_heads` at or above `target_gen` is then present in `self.seen`. Checks live
    /// walk budget before every batch fetch and falls back cleanly by setting `stop_exact = false`
    /// (and `budget_degraded = true` when constrained by budget/headroom) instead of triggering
    /// `IndexWalkBudgetExceeded`.
    async fn advance<F: CommitGraphFetcher>(
        &mut self,
        fetcher: &F,
        target_gen: u64,
        remaining_main_fetches: usize,
        node_map: &HashMap<CommitId, CommitGraphNode>,
    ) -> Result<(), F::Error> {
        while self.stop_exact && self.heap.peek().is_some_and(|top| top.0 > target_gen) {
            fetcher.check_deadline()?;
            let mut to_fetch_order: Vec<CommitId> = Vec::new();
            let mut to_fetch_min_child_gen: HashMap<CommitId, u64> = HashMap::new();
            let mut popped_count = 0usize;
            let mut batch_max_gen: Option<u64> = None;

            while popped_count < CHANGE_ID_FRONTIER_BATCH_SIZE {
                let Some(top) = self.heap.peek() else {
                    break;
                };
                if top.0 <= target_gen {
                    break;
                }
                if let Some(max_gen) = batch_max_gen
                    && top.0 < max_gen.saturating_sub(CHANGE_ID_FRONTIER_BATCH_SIZE as u64)
                {
                    break;
                }
                let Some(GenCommitNode(curr_gen, cid)) = self.heap.pop() else {
                    break;
                };
                batch_max_gen.get_or_insert(curr_gen);
                popped_count += 1;

                let Some((raw_gen, parents)) = self
                    .get_node(node_map, &cid)
                    .map(|node| (node.generation, node.parents.clone()))
                else {
                    self.stop_exact = false;
                    break;
                };
                if !is_valid_generation(&cid, raw_gen) {
                    self.stop_exact = false;
                    break;
                }

                for p in parents {
                    if is_root_commit_id(&p) {
                        if !node_map.contains_key(&p) {
                            self.imm_only_nodes
                                .entry(p.clone())
                                .or_insert_with(root_commit_node);
                        }
                        self.seen.insert(p);
                        continue;
                    }
                    if self.seen.contains(&p) {
                        if let Some(p_node) = self.get_node(node_map, &p) {
                            let p_gen = effective_generation(&p, p_node.generation);
                            if !is_valid_generation(&p, p_node.generation) || p_gen >= curr_gen {
                                self.stop_exact = false;
                                break;
                            }
                        }
                        continue;
                    }
                    if let Some(p_raw_gen) = self.get_node(node_map, &p).map(|n| n.generation) {
                        let p_gen = effective_generation(&p, p_raw_gen);
                        self.seen.insert(p.clone());
                        if !is_valid_generation(&p, p_raw_gen) || p_gen >= curr_gen {
                            self.stop_exact = false;
                            break;
                        }
                        self.heap.push(GenCommitNode(p_gen, p));
                    } else {
                        to_fetch_min_child_gen
                            .entry(p.clone())
                            .and_modify(|g| *g = (*g).min(curr_gen))
                            .or_insert_with(|| {
                                to_fetch_order.push(p);
                                curr_gen
                            });
                    }
                }
                if !self.stop_exact {
                    break;
                }
            }

            if !self.stop_exact {
                break;
            }
            if to_fetch_order.is_empty() {
                continue;
            }
            let live_headroom =
                fetcher.imm_expand_headroom(self.walk_visits, remaining_main_fetches);
            if to_fetch_order.len() > live_headroom
                || self.expanded.saturating_add(to_fetch_order.len()) > MAX_CHANGE_ID_INDEX_COMMITS
            {
                self.stop_exact = false;
                if to_fetch_order.len() > live_headroom
                    && self.expanded.saturating_add(to_fetch_order.len())
                        <= MAX_CHANGE_ID_INDEX_COMMITS
                {
                    self.budget_degraded = true;
                }
                break;
            }
            let fetched = fetcher
                .fetch_nodes(&to_fetch_order, &mut self.walk_visits)
                .await?;
            self.expanded = self.expanded.saturating_add(to_fetch_order.len());
            for p in &to_fetch_order {
                let p_node = &fetched[p];
                let p_gen = effective_generation(p, p_node.generation);
                let min_child_gen = to_fetch_min_child_gen[p];
                self.seen.insert(p.clone());
                if !is_valid_generation(p, p_node.generation) || p_gen >= min_child_gen {
                    self.stop_exact = false;
                } else if !is_root_commit_id(p) {
                    self.heap.push(GenCommitNode(p_gen, p.clone()));
                }
            }
            self.imm_only_nodes.extend(fetched);
        }
        Ok(())
    }
}

/// Clamps a pending main-walk fetch batch to `base_max_new_queued` and, once `imm.expanded > 0`,
/// to `fetcher.remaining_total_headroom()` so optional immutable-head expansion cannot push
/// subsequent main-walk fetches (for example from merge fanout) past the shared aggregate visit
/// budget while still allowing per-walk `max_walk_commits` enforcement to fail closed.
fn clamp_main_fetch_batch<F: CommitGraphFetcher>(
    batch: &mut Vec<CommitId>,
    base_max_new_queued: usize,
    fetcher: &F,
    imm: &mut ImmStopState,
    prefetch_truncated: &mut bool,
) {
    let batch_before_clamp = batch.len().min(base_max_new_queued);
    let max_new_queued = if imm.expanded > 0 {
        base_max_new_queued.min(fetcher.remaining_total_headroom())
    } else {
        base_max_new_queued
    };
    let clamped = batch.len().min(max_new_queued);
    if batch_before_clamp > clamped {
        imm.budget_degraded = true;
        *prefetch_truncated = true;
    }
    if batch.len() > clamped {
        batch.truncate(clamped);
        *prefetch_truncated = true;
    }
}

/// Shared two-phase stratified 64-commit batched change-ID graph walker.
///
/// - **Phase A (Head-First / Mutable Draft Priority):**
///   - When `immutable_heads` is supplied, advances an exact dual-frontier stop walk over
///     `::immutable_heads` (never a generation floor!) so mutable commits outside
///     `::immutable_heads` are visited first up to `max_commits`, falling back cleanly to the
///     bounded 25% round-robin reserve if a non-monotonic edge or live headroom cap is reached.
///   - When `immutable_heads` is absent, visits heads and their parents in fair round-robin FIFO
///     order in batches capped by `min(64, reserve - visited_phase_a)` where
///     `reserve = (max_commits / 4).max(1)`.
/// - **Phase B (Newest-Generation Priority Fill):**
///   - Moves unvisited Phase A frontier nodes into a descending `(effective_generation, commit_id)`
///     max-heap and records unfetched Phase A pending parents lazily in a `(child_eff_gen,
///     parent_id)` max-heap (`deferred_parents`), materializing deferred parents in bounded
///     generation-band batches only when they outrank or tie `phase_b` (or `phase_b` is empty).
async fn walk_change_id_graph<F, V>(
    fetcher: &F,
    heads: &[CommitId],
    immutable_heads: Option<&[CommitId]>,
    max_commits: usize,
    prefetch_ceiling: usize,
    walk_cap_policy: WalkCapPolicy,
    mut on_visit: V,
) -> Result<WalkOutcome, F::Error>
where
    F: CommitGraphFetcher,
    V: FnMut(&CommitId, &CommitGraphNode) -> WalkControl,
{
    fetcher.check_deadline()?;
    if heads.is_empty() {
        return Ok(WalkOutcome {
            visited: HashSet::new(),
            truncated: false,
            stopped_early: false,
            imm_budget_degraded: false,
        });
    }
    if max_commits == 0 {
        return Ok(WalkOutcome {
            visited: HashSet::new(),
            truncated: true,
            stopped_early: false,
            imm_budget_degraded: false,
        });
    }

    let mut prefetch_truncated = false;
    let initial_heads: &[CommitId] = match walk_cap_policy {
        WalkCapPolicy::Truncate if heads.len() > max_commits => {
            prefetch_truncated = true;
            &heads[..max_commits]
        }
        WalkCapPolicy::Truncate | WalkCapPolicy::BudgetError => heads,
    };

    let mut walk_visits = 0usize;
    let mut node_map = fetcher.fetch_nodes(initial_heads, &mut walk_visits).await?;

    let reserve = (max_commits / 4).max(1).min(max_commits);
    let mut imm = ImmStopState::new();
    if let Some(imm_heads) = immutable_heads {
        imm.init(fetcher, imm_heads, max_commits, &node_map).await?;
    }

    // Order initial heads descending by `(effective_generation, commit_id)` so when
    // `initial_heads.len() > reserve`, active/high-generation heads are guaranteed to lead
    // Phase A while remaining heads flow into Phase B without starving active branches.
    let mut sorted_initial: Vec<GenCommitNode> = initial_heads
        .iter()
        .map(|h| GenCommitNode(effective_generation(h, node_map[h].generation), h.clone()))
        .collect();
    sorted_initial.sort_by(|a, b| b.cmp(a));

    let mut phase_a_queue: VecDeque<CommitId> = VecDeque::new();
    let mut phase_a_queued_set: HashSet<CommitId> = HashSet::new();
    let mut phase_a_pending_parents: VecDeque<CommitId> = VecDeque::new();
    let mut phase_a_parent_child_gen: HashMap<CommitId, u64> = HashMap::new();
    let mut phase_b = PhaseBQueue::new();

    for GenCommitNode(_, h) in sorted_initial {
        if imm.seen.contains(&h) {
            let raw_gen = node_map[&h].generation;
            phase_b.enqueue(h, raw_gen);
        } else if phase_a_queued_set.insert(h.clone()) {
            phase_a_queue.push_back(h);
        }
    }

    let mut visited: HashSet<CommitId> =
        HashSet::with_capacity(max_commits.min(initial_heads.len().saturating_mul(2).max(16)));
    let mut visited_phase_a = 0usize;
    let mut stopped_early = false;

    // Phase A: Head-first / mutable draft priority walk.
    loop {
        fetcher.check_deadline()?;
        let phase_a_limit = if imm.stop_exact { max_commits } else { reserve };
        if visited.len() >= max_commits || visited_phase_a >= phase_a_limit {
            break;
        }

        if phase_a_queue.is_empty() {
            if phase_a_pending_parents.is_empty() {
                break;
            }
            let phase_a_remaining = phase_a_limit.saturating_sub(visited_phase_a);
            let total_remaining = max_commits.saturating_sub(visited.len());
            let batch_cap = CHANGE_ID_FRONTIER_BATCH_SIZE
                .min(phase_a_remaining)
                .min(total_remaining);
            if batch_cap == 0 {
                break;
            }

            let mut batch: Vec<CommitId> =
                Vec::with_capacity(batch_cap.min(phase_a_pending_parents.len()));
            while batch.len() < batch_cap {
                let Some(p) = phase_a_pending_parents.pop_front() else {
                    break;
                };
                phase_a_parent_child_gen.remove(&p);
                if visited.contains(&p) {
                    continue;
                }
                if imm.seen.contains(&p) {
                    imm.promote_into_node_map(&mut node_map, &p);
                    let raw_gen = node_map[&p].generation;
                    phase_b.enqueue(p, raw_gen);
                    continue;
                }
                batch.push(p);
            }
            if batch.is_empty() {
                continue;
            }

            for cid in &batch {
                imm.promote_into_node_map(&mut node_map, cid);
            }
            let mut to_fetch: Vec<CommitId> = batch
                .iter()
                .filter(|cid| !node_map.contains_key(*cid))
                .cloned()
                .collect();
            if !to_fetch.is_empty() {
                let base_max_new_queued = prefetch_ceiling
                    .saturating_sub(node_map.len())
                    .min(total_remaining);
                clamp_main_fetch_batch(
                    &mut to_fetch,
                    base_max_new_queued,
                    fetcher,
                    &mut imm,
                    &mut prefetch_truncated,
                );
                if !to_fetch.is_empty() {
                    let fetched = fetcher.fetch_nodes(&to_fetch, &mut walk_visits).await?;
                    node_map.extend(fetched);
                }
            }

            for cid in batch {
                if node_map.contains_key(&cid) {
                    phase_a_queue.push_back(cid);
                }
            }
            if phase_a_queue.is_empty() {
                break;
            }
        }

        let Some(cid) = phase_a_queue.pop_front() else {
            break;
        };
        if visited.contains(&cid) {
            continue;
        }
        if imm.seen.contains(&cid) {
            let raw_gen = node_map[&cid].generation;
            phase_b.enqueue(cid, raw_gen);
            continue;
        }

        if imm.stop_exact {
            let raw_gen = node_map[&cid].generation;
            if !is_valid_generation(&cid, raw_gen) {
                imm.stop_exact = false;
                if visited_phase_a >= reserve {
                    phase_b.enqueue(cid, raw_gen);
                    break;
                }
            } else {
                let remaining_main_fetches = max_commits.saturating_sub(node_map.len());
                imm.advance(fetcher, raw_gen, remaining_main_fetches, &node_map)
                    .await?;
                if imm.seen.contains(&cid) {
                    phase_b.enqueue(cid, raw_gen);
                    continue;
                }
                if !imm.stop_exact && visited_phase_a >= reserve {
                    phase_b.enqueue(cid, raw_gen);
                    break;
                }
            }
        }

        visited.insert(cid.clone());
        visited_phase_a += 1;
        let (child_eff_gen, parents) = {
            let node = &node_map[&cid];
            if matches!(on_visit(&cid, node), WalkControl::StopEarly) {
                stopped_early = true;
                break;
            }
            (
                effective_generation(&cid, node.generation),
                node.parents.clone(),
            )
        };

        for p in parents {
            if visited.contains(&p) {
                continue;
            }
            if imm.seen.contains(&p) {
                imm.promote_into_node_map(&mut node_map, &p);
                let raw_gen = node_map[&p].generation;
                phase_b.enqueue(p, raw_gen);
            } else {
                if !node_map.contains_key(&p) {
                    phase_a_parent_child_gen
                        .entry(p.clone())
                        .and_modify(|g| *g = (*g).max(child_eff_gen))
                        .or_insert(child_eff_gen);
                }
                if phase_a_queued_set.insert(p.clone()) {
                    phase_a_pending_parents.push_back(p);
                }
            }
        }
    }

    if stopped_early {
        return Ok(WalkOutcome {
            visited,
            truncated: false,
            stopped_early: true,
            imm_budget_degraded: imm.budget_degraded,
        });
    }

    // Handoff: move already-fetched Phase A frontier nodes into `phase_b` and record unfetched
    // Phase A pending parents lazily in `deferred_parents` ordered by `(child_eff_gen, parent_id)`.
    while let Some(cid) = phase_a_queue.pop_front() {
        if !visited.contains(&cid) {
            let raw_gen = node_map[&cid].generation;
            phase_b.enqueue(cid, raw_gen);
        }
    }

    let mut deferred_parents: BinaryHeap<GenCommitNode> = BinaryHeap::new();
    let mut deferred_seen: HashSet<CommitId> = HashSet::new();
    while let Some(cid) = phase_a_pending_parents.pop_front() {
        let child_eff_gen = phase_a_parent_child_gen.remove(&cid).unwrap_or(u64::MAX);
        if visited.contains(&cid) || phase_b.is_queued(&cid) {
            continue;
        }
        imm.promote_into_node_map(&mut node_map, &cid);
        if let Some(node) = node_map.get(&cid) {
            phase_b.enqueue(cid, node.generation);
        } else if deferred_seen.insert(cid.clone()) {
            deferred_parents.push(GenCommitNode(child_eff_gen, cid));
        }
    }

    if visited.len() >= max_commits {
        phase_b.prune_visited(&visited);
        while deferred_parents
            .peek()
            .is_some_and(|top| visited.contains(&top.1))
        {
            deferred_parents.pop();
        }
        let truncated = !phase_b.is_empty() || !deferred_parents.is_empty() || prefetch_truncated;
        return Ok(WalkOutcome {
            visited,
            truncated,
            stopped_early: false,
            imm_budget_degraded: imm.budget_degraded,
        });
    }

    // Phase B: Newest-generation priority fill in 64-commit batches, materializing deferred
    // Phase A parents lazily only when they outrank or tie `phase_b` (or `phase_b` is empty).
    let mut next_parents: Vec<CommitId> = Vec::new();
    loop {
        fetcher.check_deadline()?;
        if visited.len() >= max_commits {
            break;
        }

        phase_b.prune_visited(&visited);
        while let Some(top) = deferred_parents.peek() {
            if visited.contains(&top.1) || phase_b.is_queued(&top.1) {
                deferred_parents.pop();
                continue;
            }
            imm.promote_into_node_map(&mut node_map, &top.1);
            if let Some(raw_gen) = node_map.get(&top.1).map(|node| node.generation)
                && let Some(GenCommitNode(_, cid)) = deferred_parents.pop()
            {
                phase_b.enqueue(cid, raw_gen);
                continue;
            }
            break;
        }
        if phase_b.is_empty() && deferred_parents.is_empty() {
            break;
        }

        let remaining = max_commits - visited.len();
        let should_materialize_deferred = match (deferred_parents.peek(), phase_b.peek()) {
            (Some(_), None) => true,
            (Some(def_top), Some(pb_top)) => def_top.0 >= pb_top.0,
            (None, _) => false,
        };
        if should_materialize_deferred {
            let base_max_new_queued = prefetch_ceiling
                .saturating_sub(node_map.len())
                .min(remaining);
            if base_max_new_queued == 0 {
                prefetch_truncated = true;
                if phase_b.is_empty() {
                    break;
                }
            } else {
                let fetch_cap = CHANGE_ID_FRONTIER_BATCH_SIZE.min(base_max_new_queued);
                let pb_top_gen = phase_b.peek().map(|n| n.0);
                let mut deferred_batch: Vec<CommitId> = Vec::with_capacity(fetch_cap);
                let mut deferred_max_gen: Option<u64> = None;

                while deferred_batch.len() < fetch_cap {
                    let Some(top) = deferred_parents.peek() else {
                        break;
                    };
                    if visited.contains(&top.1) || phase_b.is_queued(&top.1) {
                        deferred_parents.pop();
                        continue;
                    }
                    if let Some(pb_gen) = pb_top_gen
                        && top.0 < pb_gen
                    {
                        break;
                    }
                    if let Some(max_gen) = deferred_max_gen {
                        let outside_band = if max_gen == u64::MAX {
                            top.0 != u64::MAX
                        } else {
                            top.0 < max_gen.saturating_sub(CHANGE_ID_FRONTIER_BATCH_SIZE as u64)
                        };
                        if outside_band {
                            break;
                        }
                    }
                    let Some(GenCommitNode(child_gen, cid)) = deferred_parents.pop() else {
                        break;
                    };
                    imm.promote_into_node_map(&mut node_map, &cid);
                    if let Some(node) = node_map.get(&cid) {
                        phase_b.enqueue(cid, node.generation);
                        continue;
                    }
                    deferred_max_gen.get_or_insert(child_gen);
                    deferred_batch.push(cid);
                }

                if !deferred_batch.is_empty() {
                    clamp_main_fetch_batch(
                        &mut deferred_batch,
                        base_max_new_queued,
                        fetcher,
                        &mut imm,
                        &mut prefetch_truncated,
                    );
                    if !deferred_batch.is_empty() {
                        let fetched = fetcher
                            .fetch_nodes(&deferred_batch, &mut walk_visits)
                            .await?;
                        node_map.extend(fetched);
                        for cid in deferred_batch {
                            if !visited.contains(&cid) {
                                let raw_gen = node_map[&cid].generation;
                                phase_b.enqueue(cid, raw_gen);
                            }
                        }
                        continue;
                    }
                    if phase_b.is_empty() {
                        break;
                    }
                } else if phase_b.is_empty() {
                    continue;
                }
            }
        }

        let batch_cap = remaining.min(CHANGE_ID_FRONTIER_BATCH_SIZE);
        next_parents.clear();
        let mut seen_next: HashSet<CommitId> = HashSet::new();
        let mut popped_count = 0usize;
        let mut batch_max_gen: Option<u64> = None;

        while popped_count < batch_cap {
            if let Some(max_gen) = batch_max_gen {
                let Some(top) = phase_b.peek() else {
                    break;
                };
                let outside_band = if max_gen == u64::MAX {
                    top.0 != u64::MAX
                } else {
                    top.0 < max_gen.saturating_sub(CHANGE_ID_FRONTIER_BATCH_SIZE as u64)
                };
                if outside_band {
                    break;
                }
            }
            let Some(GenCommitNode(eff_gen, cid)) = phase_b.pop() else {
                break;
            };
            if !visited.insert(cid.clone()) {
                continue;
            }
            fetcher.check_deadline()?;
            batch_max_gen.get_or_insert(eff_gen);
            popped_count += 1;

            let parents = {
                let node = &node_map[&cid];
                if matches!(on_visit(&cid, node), WalkControl::StopEarly) {
                    stopped_early = true;
                    break;
                }
                node.parents.clone()
            };

            for p in parents {
                if visited.contains(&p) || phase_b.is_queued(&p) {
                    continue;
                }
                imm.promote_into_node_map(&mut node_map, &p);
                if let Some(p_node) = node_map.get(&p) {
                    phase_b.enqueue(p, p_node.generation);
                } else if seen_next.insert(p.clone()) {
                    next_parents.push(p);
                }
            }
        }

        if stopped_early || visited.len() >= max_commits {
            break;
        }

        if !next_parents.is_empty() {
            let remaining_to_visit = max_commits.saturating_sub(visited.len());
            let base_max_new_queued = prefetch_ceiling
                .saturating_sub(node_map.len())
                .min(remaining_to_visit);
            clamp_main_fetch_batch(
                &mut next_parents,
                base_max_new_queued,
                fetcher,
                &mut imm,
                &mut prefetch_truncated,
            );
            if next_parents.is_empty() {
                continue;
            }
            let fetched = fetcher.fetch_nodes(&next_parents, &mut walk_visits).await?;
            node_map.extend(fetched);
            for p in next_parents.drain(..) {
                if !visited.contains(&p) {
                    let raw_gen = node_map[&p].generation;
                    phase_b.enqueue(p, raw_gen);
                }
            }
        }
    }

    if stopped_early {
        return Ok(WalkOutcome {
            visited,
            truncated: false,
            stopped_early: true,
            imm_budget_degraded: imm.budget_degraded,
        });
    }

    phase_b.prune_visited(&visited);
    while deferred_parents
        .peek()
        .is_some_and(|top| visited.contains(&top.1))
    {
        deferred_parents.pop();
    }
    next_parents.retain(|p| !visited.contains(p));
    let truncated = !phase_b.is_empty()
        || !deferred_parents.is_empty()
        || !next_parents.is_empty()
        || prefetch_truncated;

    Ok(WalkOutcome {
        visited,
        truncated,
        stopped_early: false,
        imm_budget_degraded: imm.budget_degraded,
    })
}

/// Result returned by [`resolve_change_prefix_batched`] for `BackendService::ResolveChangePrefix`.
pub(crate) struct ResolvedChangePrefix {
    pub(crate) status: ObjectPrefixStatus,
    pub(crate) matched_change_id: Vec<u8>,
    pub(crate) commit_ids: Vec<Vec<u8>>,
    pub(crate) truncated: bool,
}

/// Resolves a byte-bounded `change_id` prefix across commits reachable from `start_roots` using
/// the shared 64-commit batched stratified walker.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn resolve_change_prefix_batched(
    store: &AuthorizedStore<'_, ReadAccess>,
    project_id: &str,
    start_roots: &[Vec<u8>],
    min_change_id: &[u8],
    max_change_id: &[u8],
    max_results: usize,
    max_walk_commits: usize,
    shared_cache: Option<&ScopedCommitGraphCache>,
) -> Result<ResolvedChangePrefix, StoreError> {
    let mut unique_heads: Vec<CommitId> = Vec::with_capacity(start_roots.len());
    let mut seen: HashSet<&[u8]> = HashSet::with_capacity(start_roots.len());
    for root in start_roots {
        if seen.insert(root.as_slice()) {
            unique_heads.push(CommitId::from_bytes(root));
        }
    }

    let fetcher = AuthorizedStoreFetcher {
        store,
        project_id,
        missing_policy: MissingCommitPolicy::NotFound,
        shared_cache,
    };

    let mut matched_change_id: Option<ChangeId> = None;
    let mut matched_commits: Vec<(u64, CommitId)> = Vec::new();
    let mut ambiguous = false;

    let outcome = walk_change_id_graph(
        &fetcher,
        &unique_heads,
        None,
        max_walk_commits,
        max_walk_commits,
        WalkCapPolicy::Truncate,
        |cid, node| {
            let ch_bytes = node.change_id.as_bytes();
            if ch_bytes < min_change_id || ch_bytes > max_change_id {
                return WalkControl::Continue;
            }
            match &matched_change_id {
                None => {
                    matched_change_id = Some(node.change_id.clone());
                    matched_commits.push((node.generation, cid.clone()));
                    WalkControl::Continue
                }
                Some(existing) if existing == &node.change_id => {
                    matched_commits.push((node.generation, cid.clone()));
                    WalkControl::Continue
                }
                Some(_) => {
                    ambiguous = true;
                    WalkControl::StopEarly
                }
            }
        },
    )
    .await?;

    if ambiguous || outcome.stopped_early {
        return Ok(ResolvedChangePrefix {
            status: ObjectPrefixStatus::ObjectPrefixAmbiguousMatch,
            matched_change_id: Vec::new(),
            commit_ids: Vec::new(),
            truncated: false,
        });
    }

    let Some(change_id) = matched_change_id else {
        return Ok(ResolvedChangePrefix {
            status: ObjectPrefixStatus::ObjectPrefixNoMatch,
            matched_change_id: Vec::new(),
            commit_ids: Vec::new(),
            truncated: outcome.truncated,
        });
    };

    // Deterministically select the top `max_results` commits by descending
    // `(generation, commit_id)` (preferring finite generations over legacy `0`) before
    // byte-sorting for wire stability.
    matched_commits.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.as_bytes().cmp(a.1.as_bytes()))
    });
    let results_truncated = matched_commits.len() > max_results;
    matched_commits.truncate(max_results);

    let mut commit_ids: Vec<Vec<u8>> = matched_commits
        .into_iter()
        .map(|(_, cid)| cid.as_bytes().to_vec())
        .collect();
    commit_ids.sort();

    Ok(ResolvedChangePrefix {
        status: ObjectPrefixStatus::ObjectPrefixSingleMatch,
        matched_change_id: change_id.as_bytes().to_vec(),
        commit_ids,
        truncated: outcome.truncated || results_truncated,
    })
}

#[derive(Debug)]
pub(super) struct BuiltChangeIdIndex {
    /// Visible commits grouped by `ChangeId`, with each commit vector ordered descending by
    /// `(generation, commit_id)` so newer commits have lower change offsets.
    by_change_id: BTreeMap<ChangeId, Vec<CommitId>>,
    /// Exact set of commits indexed in this bounded window.
    indexed_commits: HashSet<CommitId>,
    truncated: bool,
    prefetch_ceiling: usize,
    /// Originating [`IndexWalkBudget`] identity when `ImmStopState` degraded under a tight
    /// budget on a truncated walk, so concurrent callers with the same budget reuse it while
    /// callers with a distinct budget rebuild cleanly.
    degraded_by_budget: Option<Weak<AtomicUsize>>,
}

impl BuiltChangeIdIndex {
    pub(super) fn contains_commit(&self, commit_id: &CommitId) -> bool {
        self.indexed_commits.contains(commit_id)
    }

    fn is_imm_budget_degraded(&self) -> bool {
        self.degraded_by_budget.is_some()
    }

    fn is_degraded_for_other_budget(&self, budget: &IndexWalkBudget) -> bool {
        self.degraded_by_budget
            .as_ref()
            .is_some_and(|origin| !budget.matches_identity(origin))
    }

    fn has_same_live_degraded_budget(&self, other: &Self) -> bool {
        let (Some(a), Some(b)) = (&self.degraded_by_budget, &other.degraded_by_budget) else {
            return false;
        };
        a.upgrade()
            .zip(b.upgrade())
            .is_some_and(|(sa, sb)| Arc::ptr_eq(&sa, &sb))
    }
}

/// Lazily populated, repo-scoped [`ChangeIdIndex`] over commits reachable from `heads`.
///
/// To preserve `docs/decisions/storage.md` (no project-wide change-ID table) and bound
/// per-request latency, indexing is capped at [`MAX_CHANGE_ID_INDEX_COMMITS`] (4,096)
/// reachable commits using a two-phase stratified priority walk: Phase A prioritizes heads and
/// mutable draft branches (via an exact dual-frontier stop walk over `::immutable_heads` when
/// supplied, or a bounded 25% round-robin reserve otherwise), and Phase B fills the remaining
/// window in descending generation order.
///
/// # Truncation Semantics
/// When a repository has more than [`MAX_CHANGE_ID_INDEX_COMMITS`] reachable commits:
/// - [`ChangeIdIndex::resolve_prefix`] searches the indexed window and records prefix truncation
///   on the active per-request [`IndexWalkBudget`]. Change IDs whose commits all lie beyond the
///   cutoff return [`PrefixResolution::NoMatch`] (allowing callers to fall back to commit-ID
///   prefix resolution or surface a truncation hint).
/// - A short prefix matching a single indexed change ID still returns
///   [`PrefixResolution::SingleMatch`] even if an unindexed older commit beyond the cutoff
///   shares that prefix.
/// - `divergent()` returns `Ok(true)` immediately for any divergent change ID in the indexed
///   window, returns `Ok(false)` for indexed commits with a single copy in the indexed window (a
///   second divergent copy beyond the cutoff is not detected) while flagging truncation on the
///   active budget, and fails closed with [`IndexWalkBudgetExceeded`]
///   (`IndexWalkBudgetKind::ChangeIdWindow`) for unindexed commits beyond the cutoff.
/// - [`ChangeIdIndex::shortest_unique_prefix_len`] clamps its result to at least 12 hex
///   characters when truncated so callers emit collision-resistant prefixes.
/// - If `heads.len()` exceeds the active `IndexWalkBudget`'s `max_walk_commits` (default
///   4,096), building the index fails closed with [`IndexWalkBudgetExceeded`] before issuing
///   metadata store reads rather than truncating the head set.
pub struct ServerChangeIdIndex {
    index: ServerIndex,
    heads: Vec<CommitId>,
    immutable_heads: Option<Vec<CommitId>>,
    max_commits: usize,
    #[cfg(test)]
    prefetch_ceiling_override: Option<usize>,
    use_cache: bool,
    built: Mutex<Option<Arc<BuiltChangeIdIndex>>>,
}

impl ServerChangeIdIndex {
    pub(super) fn new(index: ServerIndex, heads: &mut dyn Iterator<Item = &CommitId>) -> Self {
        let mut head_vec: Vec<CommitId> = heads.cloned().collect();
        head_vec.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        head_vec.dedup();
        Self {
            index,
            heads: head_vec,
            immutable_heads: None,
            max_commits: MAX_CHANGE_ID_INDEX_COMMITS,
            #[cfg(test)]
            prefetch_ceiling_override: None,
            use_cache: true,
            built: Mutex::new(None),
        }
    }

    #[cfg(test)]
    pub(super) fn from_head_slice(index: ServerIndex, heads: &[CommitId]) -> Self {
        Self::new(index, &mut heads.iter())
    }

    pub(super) fn from_head_slice_with_budget(
        index: ServerIndex,
        heads: &[CommitId],
        budget: IndexWalkBudget,
    ) -> Self {
        Self::new(index.with_pinned_budget(budget), &mut heads.iter())
    }

    /// Creates a repo-scoped [`ServerChangeIdIndex`] over `heads` that prioritizes mutable
    /// commits outside `::immutable_heads` in Phase A via an exact dual-frontier stop walk
    /// before filling the remaining window in descending generation order.
    pub fn with_immutable_heads(
        index: ServerIndex,
        heads: &[CommitId],
        immutable_heads: &[CommitId],
    ) -> Self {
        let mut head_vec = heads.to_vec();
        head_vec.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        head_vec.dedup();
        let mut imm_vec = immutable_heads.to_vec();
        imm_vec.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        imm_vec.dedup();
        Self {
            index,
            heads: head_vec,
            immutable_heads: Some(imm_vec),
            max_commits: MAX_CHANGE_ID_INDEX_COMMITS,
            #[cfg(test)]
            prefetch_ceiling_override: None,
            use_cache: true,
            built: Mutex::new(None),
        }
    }

    /// Returns whether this change-ID index was truncated at its commit cap, or `None` if it has
    /// not yet been built.
    pub fn was_truncated(&self) -> Option<bool> {
        self.built
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|built| built.truncated)
    }

    #[cfg(test)]
    pub(super) fn with_max_commits(
        index: ServerIndex,
        heads: &[CommitId],
        max_commits: usize,
    ) -> Self {
        let mut s = Self::from_head_slice(index, heads);
        s.max_commits = max_commits;
        s.use_cache = false;
        s
    }

    #[cfg(test)]
    pub(super) fn with_max_commits_and_immutable_heads(
        index: ServerIndex,
        heads: &[CommitId],
        immutable_heads: &[CommitId],
        max_commits: usize,
    ) -> Self {
        let mut s = Self::with_immutable_heads(index, heads, immutable_heads);
        s.max_commits = max_commits;
        s.use_cache = false;
        s
    }

    #[cfg(test)]
    pub(super) fn with_cache_enabled(mut self, use_cache: bool) -> Self {
        self.use_cache = use_cache;
        self
    }

    #[cfg(test)]
    pub(super) fn with_prefetch_ceiling(mut self, prefetch_ceiling: usize) -> Self {
        self.prefetch_ceiling_override = Some(prefetch_ceiling);
        self
    }

    fn prefetch_ceiling(&self, budget: &IndexWalkBudget) -> usize {
        #[cfg(test)]
        if let Some(ceiling) = self.prefetch_ceiling_override {
            return ceiling;
        }
        let active_max_walk_commits = budget.max_walk_commits();
        active_max_walk_commits
            .max(MAX_CHANGE_ID_INDEX_COMMITS)
            .max(self.max_commits)
    }

    fn cached_built(
        &self,
        budget: &IndexWalkBudget,
        prefetch_ceiling: usize,
    ) -> Option<Arc<BuiltChangeIdIndex>> {
        let guard = self.built.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .as_ref()
            .filter(|built| {
                !built.is_degraded_for_other_budget(budget)
                    && !(built.truncated && built.prefetch_ceiling < prefetch_ceiling)
            })
            .map(Arc::clone)
    }

    fn store_built(&self, candidate: &Arc<BuiltChangeIdIndex>) {
        let mut guard = self.built.lock().unwrap_or_else(|e| e.into_inner());
        let keep_existing = guard.as_ref().is_some_and(|existing| {
            if existing.is_imm_budget_degraded() {
                candidate.is_imm_budget_degraded()
                    && existing.has_same_live_degraded_budget(candidate)
                    && existing.prefetch_ceiling >= candidate.prefetch_ceiling
            } else {
                candidate.is_imm_budget_degraded()
                    || !existing.truncated
                    || (candidate.truncated
                        && existing.prefetch_ceiling >= candidate.prefetch_ceiling)
            }
        });
        if !keep_existing {
            *guard = Some(Arc::clone(candidate));
        }
    }

    async fn ensure_built(&self, budget: &IndexWalkBudget) -> IndexResult<Arc<BuiltChangeIdIndex>> {
        ServerIndex::check_rpc_deadline()?;
        let prefetch_ceiling = self.prefetch_ceiling(budget);
        let built = if let Some(built) = self.cached_built(budget, prefetch_ceiling) {
            built
        } else {
            let init_fut = async {
                if !self.use_cache {
                    return Ok::<Arc<BuiltChangeIdIndex>, IndexError>(Arc::new(
                        self.build_index(budget, prefetch_ceiling).await?,
                    ));
                }
                let cache_key = (
                    self.heads.clone(),
                    self.immutable_heads.clone(),
                    self.index.overlay_version(),
                );
                // Re-enter `shared_build` at most once if a concurrent leader under a different
                // tight budget degraded and evicted its slot: concurrent fresh-budget waiters then
                // singleflight on one clean `SharedBuild`, while a second consecutive tight-budget
                // race falls through to a direct build instead of looping indefinitely.
                for _attempt in 0..2 {
                    ServerIndex::check_rpc_deadline()?;
                    let shared = self.shared_build(&cache_key);
                    let built = shared
                        .get_or_try_init(|| async {
                            let built = Arc::new(self.build_index(budget, prefetch_ceiling).await?);
                            if built.is_imm_budget_degraded() {
                                // Never leave a budget-degraded build in the shared cache where a
                                // subsequent fresh-budget caller would reuse it. Remove only if
                                // this slot still points to our cell, before waking concurrent
                                // waiters.
                                let mut cache = self
                                    .index
                                    .change_id_cache()
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner());
                                if cache
                                    .get(&cache_key)
                                    .is_some_and(|entry| Arc::ptr_eq(entry, &shared))
                                {
                                    cache.remove(&cache_key);
                                }
                            }
                            Ok::<_, IndexError>(built)
                        })
                        .await
                        .map(Arc::clone)?;
                    if built.is_degraded_for_other_budget(budget) {
                        continue;
                    }
                    if !(built.truncated && built.prefetch_ceiling < prefetch_ceiling) {
                        return Ok(built);
                    }
                    break;
                }
                // Either truncated under a lower prefetch ceiling than ours, or two consecutive
                // shared builds degraded under other tight budgets: build directly under our own
                // budget and cache the result if it is not budget-degraded (without replacing a
                // strictly better completed entry).
                ServerIndex::check_rpc_deadline()?;
                let rebuilt = Arc::new(self.build_index(budget, prefetch_ceiling).await?);
                if !rebuilt.is_imm_budget_degraded() {
                    let mut cache = self
                        .index
                        .change_id_cache()
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    let keep_existing = cache.get(&cache_key).is_some_and(|existing| {
                        existing.get().is_some_and(|b| {
                            !b.is_imm_budget_degraded()
                                && (!b.truncated
                                    || (rebuilt.truncated
                                        && b.prefetch_ceiling >= rebuilt.prefetch_ceiling))
                        })
                    });
                    if !keep_existing {
                        cache.insert(
                            cache_key,
                            Arc::new(OnceCell::new_with(Some(Arc::clone(&rebuilt)))),
                        );
                    }
                }
                Ok(rebuilt)
            };
            // Synchronous `jj_lib` callers may invoke `ChangeIdIndex` methods via
            // `pollster::block_on` while already inside `tokio::runtime::Handle::block_on`.
            // Running unconstrained prevents Tokio's 128-poll cooperative budget from deferring
            // `pollster`'s waker onto Tokio's thread-local queue (which cannot drain while the
            // same thread is blocked inside `pollster::block_on`).
            let built = tokio::task::coop::unconstrained(async {
                match crate::resilience::remaining_rpc_deadline() {
                    Some(remaining) => {
                        if remaining.is_zero() {
                            return Err(IndexError::Other(
                                StoreError::DeadlineExceeded(
                                    "gRPC deadline expired while waiting for change-ID index build"
                                        .to_string(),
                                )
                                .into(),
                            ));
                        }
                        if tokio::runtime::Handle::try_current().is_ok() {
                            match tokio::time::timeout(remaining, init_fut).await {
                                Ok(res) => res,
                                Err(_) => Err(IndexError::Other(
                                    StoreError::DeadlineExceeded(
                                        "gRPC deadline expired while waiting for change-ID index build"
                                            .to_string(),
                                    )
                                    .into(),
                                )),
                            }
                        } else {
                            let res = init_fut.await?;
                            ServerIndex::check_rpc_deadline()?;
                            Ok(res)
                        }
                    }
                    None => init_fut.await,
                }
            })
            .await?;
            self.store_built(&built);
            built
        };
        if built.truncated {
            budget.record_change_id_truncated();
        }
        Ok(built)
    }

    /// Returns the shared build cell for `key`, inserting an empty one if there is none yet.
    fn shared_build(&self, key: &ChangeIdIndexCacheKey) -> SharedBuild {
        let mut cache = self
            .index
            .change_id_cache()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(shared) = cache.get(key) {
            return Arc::clone(shared);
        }
        let shared = SharedBuild::default();
        cache.insert(key.clone(), Arc::clone(&shared));
        shared
    }

    async fn build_index(
        &self,
        budget: &IndexWalkBudget,
        prefetch_ceiling: usize,
    ) -> IndexResult<BuiltChangeIdIndex> {
        let fetcher = ServerIndexFetcher {
            index: &self.index,
            budget,
        };
        let mut by_change_unsorted: HashMap<ChangeId, Vec<(u64, CommitId)>> = HashMap::new();

        let outcome = walk_change_id_graph(
            &fetcher,
            &self.heads,
            self.immutable_heads.as_deref(),
            self.max_commits,
            prefetch_ceiling,
            WalkCapPolicy::BudgetError,
            |cid, node| {
                by_change_unsorted
                    .entry(node.change_id.clone())
                    .or_default()
                    .push((node.generation, cid.clone()));
                WalkControl::Continue
            },
        )
        .await?;

        let mut by_change_id = BTreeMap::new();
        for (change_id, mut entries) in by_change_unsorted {
            entries.sort_by(|a, b| {
                b.0.cmp(&a.0)
                    .then_with(|| b.1.as_bytes().cmp(a.1.as_bytes()))
            });
            by_change_id.insert(change_id, entries.into_iter().map(|(_, cid)| cid).collect());
        }

        let degraded_by_budget =
            (outcome.truncated && outcome.imm_budget_degraded).then(|| budget.identity());

        Ok(BuiltChangeIdIndex {
            by_change_id,
            indexed_commits: outcome.visited,
            truncated: outcome.truncated,
            prefetch_ceiling,
            degraded_by_budget,
        })
    }

    /// Evaluates `divergent()` for `commit_id` (whose change ID is `change_id`) safely under
    /// truncation using `budget`.
    ///
    /// Returns `Ok(true)` immediately if `change_id` has multiple visible commits in the indexed
    /// window. When truncated, records truncation on `budget`, returns `Ok(false)` for indexed
    /// commits with a single copy in the indexed window (a second divergent copy beyond the cutoff
    /// is not detected), and fails closed with [`IndexWalkBudgetExceeded`]
    /// (`IndexWalkBudgetKind::ChangeIdWindow`) for unindexed commits beyond the cutoff.
    pub(super) async fn is_commit_divergent(
        &self,
        budget: &IndexWalkBudget,
        commit_id: &CommitId,
        change_id: &ChangeId,
    ) -> IndexResult<bool> {
        let built = self.ensure_built(budget).await?;
        if built
            .by_change_id
            .get(change_id)
            .is_some_and(|commit_ids| commit_ids.len() > 1)
        {
            return Ok(true);
        }
        if built.truncated {
            if built.contains_commit(commit_id) {
                return Ok(false);
            }
            return Err(IndexError::Other(Box::new(
                IndexWalkBudgetExceeded::change_id_window(self.max_commits),
            )));
        }
        Ok(false)
    }
}

#[async_trait]
impl ChangeIdIndex for ServerChangeIdIndex {
    /// Resolves `prefix` against the up to [`MAX_CHANGE_ID_INDEX_COMMITS`] (4,096) prioritized
    /// commits reachable from `heads`. When truncated, records a change-ID prefix truncation on
    /// the active [`IndexWalkBudget`], searches only the indexed window, and returns `NoMatch` for
    /// older unindexed change IDs. See [`ServerChangeIdIndex`] for full truncation semantics.
    async fn resolve_prefix(
        &self,
        prefix: &HexPrefix,
    ) -> IndexResult<PrefixResolution<ResolvedChangeTargets>> {
        ServerIndex::check_rpc_deadline()?;
        let budget = self.index.active_budget();
        let built = self.ensure_built(&budget).await?;
        if built.truncated {
            budget.record_change_id_prefix_truncation();
        }
        let min_bytes_prefix = ChangeId::from_bytes(prefix.lower_bound_bytes());
        let mut matches = built
            .by_change_id
            .range((Bound::Included(&min_bytes_prefix), Bound::Unbounded))
            .take_while(|&(id, _)| prefix.matches(id))
            .fuse();
        match (matches.next(), matches.next()) {
            (Some((_change_id, commit_ids)), None) => {
                let targets = commit_ids
                    .iter()
                    .map(|cid| (cid.clone(), ResolvedChangeState::Visible))
                    .collect();
                Ok(PrefixResolution::SingleMatch(ResolvedChangeTargets {
                    targets,
                }))
            }
            (Some(_), Some(_)) => Ok(PrefixResolution::AmbiguousMatch),
            (None, _) => Ok(PrefixResolution::NoMatch),
        }
    }

    async fn shortest_unique_prefix_len(&self, change_id: &ChangeId) -> IndexResult<usize> {
        ServerIndex::check_rpc_deadline()?;
        let budget = self.index.active_budget();
        let built = self.ensure_built(&budget).await?;
        let prev_id = built
            .by_change_id
            .range((Bound::Unbounded, Bound::Excluded(change_id)))
            .next_back()
            .map(|(id, _)| id);
        let next_id = built
            .by_change_id
            .range((Bound::Excluded(change_id), Bound::Unbounded))
            .next()
            .map(|(id, _)| id);
        let mut len = prev_id
            .into_iter()
            .chain(next_id)
            .map(|id| hex_util::common_hex_len(change_id.as_bytes(), id.as_bytes()) + 1)
            .max()
            .unwrap_or(0);
        if built.truncated {
            len = len.max(12);
        }
        Ok(len)
    }
}
