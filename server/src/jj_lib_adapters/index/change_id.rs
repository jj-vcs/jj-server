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

//! Repo-scoped, bounded [`ChangeIdIndex`] implementation for [`ServerIndex`].
//!
//! # Storage and Scale Invariants
//! Never queries or maintains a project-wide change-ID index (`docs/decisions/storage.md`).
//! Lazily walks at most [`MAX_CHANGE_ID_INDEX_COMMITS`] commits reachable from the caller's
//! repository `heads` (prioritizing newest generations with batched frontier fetches), caches
//! the built map per `(sorted_heads, overlay_version)`, and charges the active
//! `IndexWalkBudget`. When truncated, only the most recent [`MAX_CHANGE_ID_INDEX_COMMITS`]
//! commits are indexed: older change IDs return `NoMatch`, short prefixes match only the
//! indexed window, and `shortest_unique_prefix_len` is clamped to at least 12.

use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
use std::ops::Bound;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use jj_lib::backend::{ChangeId, CommitId};
use jj_lib::hex_util;
use jj_lib::index::{
    ChangeIdIndex, IndexError, IndexResult, ResolvedChangeState, ResolvedChangeTargets,
};
use jj_lib::object_id::{HexPrefix, ObjectId, PrefixResolution};
use tokio::sync::OnceCell;

use super::super::BoundedCache;
use super::{CommitGraphNode, GenCommitNode, IndexWalkBudget, ServerIndex, effective_generation};
use crate::store::StoreError;

/// Maximum number of commits indexed per repo-scoped [`ServerChangeIdIndex`] walk.
pub const MAX_CHANGE_ID_INDEX_COMMITS: usize = 4_096;

const CHANGE_ID_INDEX_CACHE_CAPACITY: usize = 16;
const CHANGE_ID_FRONTIER_BATCH_SIZE: usize = 64;

/// Builds keyed by `(sorted_heads, overlay_version)`. Each entry is a shared cell, so concurrent
/// lookups for the same key wait for one build instead of each walking the commit graph
/// (jj-lib resolves the symbols of a revset concurrently, and `MutableRepo` creates a fresh
/// [`ServerChangeIdIndex`] per change-ID symbol).
pub(super) type ChangeIdIndexCache = Arc<Mutex<BoundedCache<ChangeIdCacheKey, SharedBuild>>>;

type ChangeIdCacheKey = (Vec<CommitId>, u64);
type SharedBuild = Arc<OnceCell<Arc<BuiltChangeIdIndex>>>;

pub(super) fn new_change_id_index_cache() -> ChangeIdIndexCache {
    Arc::new(Mutex::new(BoundedCache::with_capacity(
        CHANGE_ID_INDEX_CACHE_CAPACITY,
    )))
}

#[derive(Debug)]
pub(super) struct BuiltChangeIdIndex {
    /// Visible commits grouped by `ChangeId`, with each commit vector ordered descending by
    /// `(generation, commit_id)` so newer commits have lower change offsets.
    by_change_id: BTreeMap<ChangeId, Vec<CommitId>>,
    truncated: bool,
    prefetch_ceiling: usize,
}

/// Lazily populated, repo-scoped [`ChangeIdIndex`] over commits reachable from `heads`.
///
/// To preserve `docs/decisions/storage.md` (no project-wide change-ID table) and bound
/// per-request latency, indexing is capped at [`MAX_CHANGE_ID_INDEX_COMMITS`] (4,096)
/// reachable commits prioritized in descending generation order.
///
/// # Truncation Semantics
/// When a repository has more than [`MAX_CHANGE_ID_INDEX_COMMITS`] reachable commits, the
/// built index covers only the 4,096 most recent reachable commits:
/// - [`ChangeIdIndex::resolve_prefix`] searches only the indexed window. Change IDs whose
///   commits all lie beyond the 4,096-commit cutoff return [`PrefixResolution::NoMatch`]
///   (allowing callers to fall back to commit-ID prefix resolution).
/// - A short prefix matching a single indexed change ID still returns
///   [`PrefixResolution::SingleMatch`] even if an unindexed older commit beyond the cutoff
///   shares that prefix.
/// - A divergent change with one commit inside the 4,096-commit window and another beyond it
///   returns only the indexed visible target(s), so the `divergent()` revset predicate only
///   detects divergence within this 4,096-commit window.
/// - [`ChangeIdIndex::shortest_unique_prefix_len`] clamps its result to at least 12 hex
///   characters when truncated so callers emit collision-resistant prefixes.
/// - If `heads.len()` exceeds the active `IndexWalkBudget`'s `max_walk_commits` (default
///   4,096), building the index fails closed with [`super::IndexWalkBudgetExceeded`] before
///   issuing metadata store reads rather than truncating the head set. Queued prefetching is
///   bounded by `max(max_walk_commits, MAX_CHANGE_ID_INDEX_COMMITS)`, so repositories with
///   thousands of stale heads can raise `max_walk_commits` via
///   [`super::with_index_walk_budget`] to avoid queued stale heads truncating active branches.
pub struct ServerChangeIdIndex {
    index: ServerIndex,
    heads: Vec<CommitId>,
    max_commits: usize,
    use_cache: bool,
    built: OnceCell<Arc<BuiltChangeIdIndex>>,
}

impl ServerChangeIdIndex {
    pub(super) fn new(index: ServerIndex, heads: &mut dyn Iterator<Item = &CommitId>) -> Self {
        let mut head_vec: Vec<CommitId> = heads.cloned().collect();
        head_vec.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        head_vec.dedup();
        Self {
            index,
            heads: head_vec,
            max_commits: MAX_CHANGE_ID_INDEX_COMMITS,
            use_cache: true,
            built: OnceCell::new(),
        }
    }

    pub(super) fn from_head_slice(index: ServerIndex, heads: &[CommitId]) -> Self {
        Self::new(index, &mut heads.iter())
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

    fn prefetch_ceiling(&self) -> usize {
        let active_max_walk_commits = self
            .index
            .with_active_budget(IndexWalkBudget::max_walk_commits);
        active_max_walk_commits
            .max(MAX_CHANGE_ID_INDEX_COMMITS)
            .max(self.max_commits)
    }

    async fn ensure_built(&self) -> IndexResult<Arc<BuiltChangeIdIndex>> {
        ServerIndex::check_rpc_deadline()?;
        if let Some(built) = self.built.get() {
            return Ok(Arc::clone(built));
        }
        let prefetch_ceiling = self.prefetch_ceiling();
        let init_fut = self.built.get_or_try_init(|| async {
            if !self.use_cache {
                return Ok::<Arc<BuiltChangeIdIndex>, IndexError>(Arc::new(
                    self.build_index(prefetch_ceiling).await?,
                ));
            }
            let cache_key = (self.heads.clone(), self.index.overlay_version());
            let built = self
                .shared_build(&cache_key)
                .get_or_try_init(|| async {
                    Ok::<_, IndexError>(Arc::new(self.build_index(prefetch_ceiling).await?))
                })
                .await
                .map(Arc::clone)?;
            if !(built.truncated && built.prefetch_ceiling < prefetch_ceiling) {
                return Ok(built);
            }
            // Truncated under a lower prefetch ceiling than ours: rebuild and replace the entry.
            // This rebuild is not single-flighted. The ceiling comes from the active walk
            // budget, and callers sharing an entry run under one request's budget, so their
            // ceilings match and they never reach this branch together.
            let rebuilt = Arc::new(self.build_index(prefetch_ceiling).await?);
            self.index
                .change_id_cache()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(
                    cache_key,
                    Arc::new(OnceCell::new_with(Some(Arc::clone(&rebuilt)))),
                );
            Ok(rebuilt)
        });
        let built = match crate::resilience::remaining_rpc_deadline() {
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
                        Ok(res) => res?,
                        Err(_) => {
                            return Err(IndexError::Other(
                                StoreError::DeadlineExceeded(
                                    "gRPC deadline expired while waiting for change-ID index build"
                                        .to_string(),
                                )
                                .into(),
                            ));
                        }
                    }
                } else {
                    let res = init_fut.await?;
                    ServerIndex::check_rpc_deadline()?;
                    res
                }
            }
            None => init_fut.await?,
        };
        Ok(Arc::clone(built))
    }

    /// Returns the shared build cell for `key`, inserting an empty one if there is none yet.
    fn shared_build(&self, key: &ChangeIdCacheKey) -> SharedBuild {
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

    async fn build_index(&self, prefetch_ceiling: usize) -> IndexResult<BuiltChangeIdIndex> {
        ServerIndex::check_rpc_deadline()?;
        if self.heads.is_empty() {
            return Ok(BuiltChangeIdIndex {
                by_change_id: BTreeMap::new(),
                truncated: false,
                prefetch_ceiling,
            });
        }
        if self.max_commits == 0 {
            return Ok(BuiltChangeIdIndex {
                by_change_id: BTreeMap::new(),
                truncated: true,
                prefetch_ceiling,
            });
        }

        let mut node_map: HashMap<CommitId, CommitGraphNode> =
            HashMap::with_capacity(self.heads.len().min(self.max_commits));
        let mut frontier: BinaryHeap<GenCommitNode> = BinaryHeap::new();
        let mut queued: HashSet<CommitId> = HashSet::new();
        let mut walk_visits = 0usize;

        let head_nodes = self
            .index
            .fetch_commit_nodes_budgeted(&self.heads, &mut walk_visits)
            .await?;
        for h in &self.heads {
            if queued.insert(h.clone()) {
                let node = head_nodes[h].clone();
                let eff_gen = effective_generation(h, node.generation);
                node_map.insert(h.clone(), node);
                frontier.push(GenCommitNode(eff_gen, h.clone()));
            }
        }

        let mut visited: HashSet<CommitId> = HashSet::new();
        let mut by_change_unsorted: HashMap<ChangeId, Vec<(u64, CommitId)>> = HashMap::new();
        let mut truncated = false;

        while !frontier.is_empty() {
            ServerIndex::check_rpc_deadline()?;
            if visited.len() >= self.max_commits {
                truncated = true;
                break;
            }
            let remaining = self.max_commits - visited.len();
            let batch_cap = remaining.min(CHANGE_ID_FRONTIER_BATCH_SIZE);

            let mut next_parents: Vec<CommitId> = Vec::new();
            let mut seen_next: HashSet<CommitId> = HashSet::new();
            let mut popped_count = 0usize;
            let mut batch_max_gen: Option<u64> = None;

            while popped_count < batch_cap {
                if let Some(max_gen) = batch_max_gen {
                    let Some(top) = frontier.peek() else {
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
                let Some(GenCommitNode(eff_gen, cid)) = frontier.pop() else {
                    break;
                };
                if !visited.insert(cid.clone()) {
                    continue;
                }
                ServerIndex::check_rpc_deadline()?;
                batch_max_gen.get_or_insert(eff_gen);
                popped_count += 1;

                let node = &node_map[&cid];
                by_change_unsorted
                    .entry(node.change_id.clone())
                    .or_default()
                    .push((node.generation, cid));

                for p in &node.parents {
                    if !queued.contains(p) && seen_next.insert(p.clone()) {
                        next_parents.push(p.clone());
                    }
                }
            }

            if visited.len() >= self.max_commits {
                if !frontier.is_empty() || !next_parents.is_empty() {
                    truncated = true;
                }
                break;
            }

            if !next_parents.is_empty() {
                let remaining_to_visit = self.max_commits.saturating_sub(visited.len());
                let max_new_queued = prefetch_ceiling
                    .saturating_sub(queued.len())
                    .min(remaining_to_visit);
                if next_parents.len() > max_new_queued {
                    next_parents.truncate(max_new_queued);
                    truncated = true;
                }
                if next_parents.is_empty() {
                    continue;
                }
                let fetched = self
                    .index
                    .fetch_commit_nodes_budgeted(&next_parents, &mut walk_visits)
                    .await?;
                for p in &next_parents {
                    if queued.insert(p.clone()) {
                        let pnode = fetched[p].clone();
                        let eff_gen = effective_generation(p, pnode.generation);
                        node_map.insert(p.clone(), pnode);
                        frontier.push(GenCommitNode(eff_gen, p.clone()));
                    }
                }
            }
        }

        let mut by_change_id = BTreeMap::new();
        for (change_id, mut entries) in by_change_unsorted {
            entries.sort_by(|a, b| {
                b.0.cmp(&a.0)
                    .then_with(|| b.1.as_bytes().cmp(a.1.as_bytes()))
            });
            by_change_id.insert(change_id, entries.into_iter().map(|(_, cid)| cid).collect());
        }

        Ok(BuiltChangeIdIndex {
            by_change_id,
            truncated,
            prefetch_ceiling,
        })
    }
}

#[async_trait]
impl ChangeIdIndex for ServerChangeIdIndex {
    /// Resolves `prefix` against the up to [`MAX_CHANGE_ID_INDEX_COMMITS`] (4,096) most recent
    /// commits reachable from `heads`. When truncated, short change-ID prefixes do not inspect
    /// older unindexed commits and `divergent()` only sees divergence within this 4,096-commit
    /// window. See [`ServerChangeIdIndex`] for full truncation semantics.
    async fn resolve_prefix(
        &self,
        prefix: &HexPrefix,
    ) -> IndexResult<PrefixResolution<ResolvedChangeTargets>> {
        ServerIndex::check_rpc_deadline()?;
        let built = self.ensure_built().await?;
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
        let built = self.ensure_built().await?;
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
