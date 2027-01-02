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

//! Opt-in, ADR-compliant shared L2 commit-graph LRU cache with deadlock-free single-flight.
//!
//! # Access Control and Isolation
//! Disabled by default (`capacity == 0`). Partitioned in both LRU storage and in-flight
//! single-flight coalescing by `(project_id, CallerCacheKey, commit_id)`. Scoped views
//! ([`ScopedCommitGraphCache`]) are minted solely by `AuthorizedStore` after project ACL checks
//! succeed, always bypass `CallerKind::CommitScoped`, emit `audit` info logs, and never store
//! uncommitted overlays, `NotFound`, or errors. Callers still charge `IndexWalkBudget` and
//! enforce `remaining_rpc_deadline()` on every L2 hit.
//!
//! # Concurrency and Single-Flight Ordering
//! Uses up to 16 shards locked strictly one at a time. Misses are chunked by at most
//! `GRAPH_FETCH_BATCH_SIZE` (64) commits, claim per-key leadership, and run at most one 64-commit
//! batch query on a detached Tokio task bounded by its own `detached_read_timeout` (never the
//! leader's short RPC deadline) behind `BACKEND_INDEX_READ_SLOTS`, cancelling queued fetches
//! before slot acquisition if all callers drop and publishing only owned keys without awaiting
//! other leaders so the wait-for graph is acyclic and deadlock-free. An RAII drop guard cleans up
//! `inflight` before waking waiters on error, cancellation, or panic.

use std::collections::hash_map::RandomState;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::hash::BuildHasher as _;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::FutureExt as _;
use jj_lib::backend::CommitId;
use jj_lib::object_id::ObjectId as _;
use lru::LruCache;
use tokio::sync::{oneshot, watch};
use tracing::Instrument as _;

use super::{
    CommitGraphNode, GRAPH_FETCH_BATCH_SIZE, is_root_commit_id, root_commit_node,
    validate_stored_commit_node,
};
use crate::auth::{CallerIdentity, CallerKind, CommitGraphCacheAuthProof};
use crate::store::{CompositeStore, StoreError, StoreResult};

const NUM_SHARDS: usize = 16;
const MAX_SINGLEFLIGHT_RETRIES: usize = 2;

/// Verified principal partition key for [`SharedCommitGraphCache`].
///
/// Captures the full verified `Option<CallerIdentity>` (`kind`, `subject`, `actor_uid`,
/// `actor_name`, `atespace`, `is_worker_for_actor`), matching `RepoCacheKey`. `None` occurs only
/// when authentication is disabled. [`CallerKind::CommitScoped`] identities are never accepted
/// into shared cache partitions.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CallerCacheKey(Option<Arc<CallerIdentity>>);

impl CallerCacheKey {
    pub(crate) fn from_identity(identity: Option<&CallerIdentity>) -> Self {
        debug_assert!(
            identity.is_none_or(|c| c.kind() != CallerKind::CommitScoped),
            "CommitScoped callers must bypass SharedCommitGraphCache"
        );
        Self(identity.map(|id| Arc::new(id.clone())))
    }

    fn kind_label(&self) -> &'static str {
        self.0
            .as_deref()
            .map_or("unauthenticated", |c| c.kind().as_str())
    }

    fn subject(&self) -> Option<&str> {
        self.0.as_deref().map(|c| c.subject())
    }
}

/// Lock-free telemetry counters for [`SharedCommitGraphCache`].
#[derive(Debug, Default)]
pub struct SharedCommitGraphCacheStats {
    pub hits: AtomicU64,
    pub misses: AtomicU64,
    pub singleflight_coalesced: AtomicU64,
}

impl SharedCommitGraphCacheStats {
    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    pub fn misses(&self) -> u64 {
        self.misses.load(Ordering::Relaxed)
    }

    pub fn singleflight_coalesced(&self) -> u64 {
        self.singleflight_coalesced.load(Ordering::Relaxed)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct SharedCacheKey {
    project_id: Arc<str>,
    caller_key: CallerCacheKey,
    commit_id: CommitId,
}

#[derive(Clone, Debug)]
enum FlightState {
    Pending,
    Found(CommitGraphNode),
    NotFound,
    Corrupt(String),
    Retry,
}

struct InflightEntry {
    id: u64,
    tx: Arc<watch::Sender<FlightState>>,
}

struct ShardState {
    lru: LruCache<SharedCacheKey, CommitGraphNode>,
    inflight: HashMap<SharedCacheKey, InflightEntry>,
}

impl ShardState {
    fn new(capacity: NonZeroUsize) -> Self {
        Self {
            lru: super::super::new_lazy_lru(capacity),
            inflight: HashMap::new(),
        }
    }
}

struct OwnedFlight {
    shard_idx: usize,
    key: SharedCacheKey,
    flight_id: u64,
    tx: Arc<watch::Sender<FlightState>>,
}

/// RAII cleanup guard for every `inflight` entry claimed by a single-flight leader.
///
/// Guarantees that even if the detached fetch task fails, times out, is cancelled, or panics,
/// every unclaimed flight is removed from its shard (matching `flight_id`) BEFORE waking waiters
/// with [`FlightState::Retry`] (and reporting the concrete error to `leader_err_tx` first).
struct InflightGuard {
    cache: Arc<SharedCommitGraphCache>,
    flights: Vec<OwnedFlight>,
    leader_err_tx: Option<oneshot::Sender<StoreError>>,
}

impl InflightGuard {
    fn new(cache: Arc<SharedCommitGraphCache>) -> Self {
        Self {
            cache,
            flights: Vec::new(),
            leader_err_tx: None,
        }
    }

    fn set_leader_err_tx(&mut self, tx: oneshot::Sender<StoreError>) {
        self.leader_err_tx = Some(tx);
    }

    fn push(&mut self, flight: OwnedFlight) {
        self.flights.push(flight);
    }

    fn is_empty(&self) -> bool {
        self.flights.is_empty()
    }

    fn len(&self) -> usize {
        self.flights.len()
    }

    fn all_flights_closed(&self) -> bool {
        self.flights.iter().all(|f| f.tx.is_closed())
    }

    /// Commits validated outcomes for all flights owned by this guard: inserts `Found` nodes into
    /// L2, removes matching `inflight` entries locking one shard at a time, drops the shard lock,
    /// and publishes each outcome to its `watch::Sender`.
    fn complete_all(&mut self, outcomes: Vec<FlightState>) {
        let completed = std::mem::take(&mut self.flights);
        debug_assert_eq!(completed.len(), outcomes.len());

        let mut by_shard: HashMap<usize, Vec<(OwnedFlight, FlightState)>> = HashMap::new();
        for (flight, outcome) in completed.into_iter().zip(outcomes) {
            by_shard
                .entry(flight.shard_idx)
                .or_default()
                .push((flight, outcome));
        }

        let mut shard_indices: Vec<usize> = by_shard.keys().copied().collect();
        shard_indices.sort_unstable();

        for shard_idx in shard_indices {
            let entries = by_shard.remove(&shard_idx).unwrap_or_default();
            let mut to_notify: Vec<(Arc<watch::Sender<FlightState>>, FlightState)> =
                Vec::with_capacity(entries.len());
            {
                let mut shard = self.cache.shards[shard_idx]
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                for (flight, outcome) in entries {
                    if let FlightState::Found(ref node) = outcome {
                        shard.lru.put(flight.key.clone(), node.clone());
                    }
                    if shard
                        .inflight
                        .get(&flight.key)
                        .is_some_and(|entry| entry.id == flight.flight_id)
                    {
                        shard.inflight.remove(&flight.key);
                    }
                    to_notify.push((flight.tx, outcome));
                }
            }
            for (tx, outcome) in to_notify {
                let _ = tx.send(outcome);
            }
        }
    }

    /// Removes all remaining flights from `inflight` (one shard at a time), sends `err` to the
    /// leader channel first (if still present), and wakes every remaining waiter with `Retry`.
    fn fail_all_with_error(&mut self, err: StoreError) {
        if let Some(tx) = self.leader_err_tx.take() {
            let _ = tx.send(err);
        }
        self.clear_remaining_with_retry();
    }

    fn clear_remaining_with_retry(&mut self) {
        if self.flights.is_empty() {
            return;
        }
        let remaining = std::mem::take(&mut self.flights);
        let mut by_shard: HashMap<usize, Vec<OwnedFlight>> = HashMap::new();
        for flight in remaining {
            by_shard.entry(flight.shard_idx).or_default().push(flight);
        }
        let mut shard_indices: Vec<usize> = by_shard.keys().copied().collect();
        shard_indices.sort_unstable();

        for shard_idx in shard_indices {
            let entries = by_shard.remove(&shard_idx).unwrap_or_default();
            let mut to_notify: Vec<Arc<watch::Sender<FlightState>>> =
                Vec::with_capacity(entries.len());
            {
                let mut shard = self.cache.shards[shard_idx]
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                for flight in entries {
                    if shard
                        .inflight
                        .get(&flight.key)
                        .is_some_and(|entry| entry.id == flight.flight_id)
                    {
                        shard.inflight.remove(&flight.key);
                    }
                    to_notify.push(flight.tx);
                }
            }
            for tx in to_notify {
                let _ = tx.send(FlightState::Retry);
            }
        }
    }
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        if !self.flights.is_empty() {
            if let Some(tx) = self.leader_err_tx.take() {
                let err = if std::thread::panicking() {
                    StoreError::Backend("shared commit-graph read worker task panicked".to_string())
                } else {
                    StoreError::Unavailable(
                        "shared commit-graph read worker task cancelled".to_string(),
                    )
                };
                let _ = tx.send(err);
            }
            self.clear_remaining_with_retry();
        }
    }
}

/// Opt-in, process-wide L2 commit-graph LRU cache shared across requests behind `AuthorizedStore`.
///
/// Capacity `0` disables the cache (the default). Non-zero capacities partition entries and
/// in-flight single-flight state across up to 16 shards keyed by
/// `(project_id, CallerCacheKey, commit_id)`.
pub struct SharedCommitGraphCache {
    capacity: usize,
    hasher: RandomState,
    shards: Vec<Mutex<ShardState>>,
    next_flight_id: AtomicU64,
    stats: Arc<SharedCommitGraphCacheStats>,
}

impl fmt::Debug for SharedCommitGraphCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedCommitGraphCache")
            .field("capacity", &self.capacity)
            .field("shards", &self.shards.len())
            .field("hits", &self.stats.hits())
            .field("misses", &self.stats.misses())
            .field(
                "singleflight_coalesced",
                &self.stats.singleflight_coalesced(),
            )
            .finish()
    }
}

impl SharedCommitGraphCache {
    /// Creates a shared commit-graph cache with total entry capacity `capacity`.
    /// Passing `0` creates a disabled cache that allocates no shards.
    pub fn new(capacity: usize) -> Self {
        let shards = match NonZeroUsize::new(capacity) {
            None => Vec::new(),
            Some(cap) if capacity < NUM_SHARDS => vec![Mutex::new(ShardState::new(cap))],
            Some(_) => {
                let base = capacity / NUM_SHARDS;
                let rem = capacity % NUM_SHARDS;
                (0..NUM_SHARDS)
                    .map(|i| {
                        let shard_cap = NonZeroUsize::new(base + usize::from(i < rem))
                            .unwrap_or(NonZeroUsize::MIN);
                        Mutex::new(ShardState::new(shard_cap))
                    })
                    .collect()
            }
        };
        Self {
            capacity,
            hasher: RandomState::new(),
            shards,
            next_flight_id: AtomicU64::new(1),
            stats: Arc::new(SharedCommitGraphCacheStats::default()),
        }
    }

    pub fn is_enabled(&self) -> bool {
        !self.shards.is_empty()
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn stats(&self) -> &Arc<SharedCommitGraphCacheStats> {
        &self.stats
    }

    /// Mints a project- and caller-scoped view into this cache.
    ///
    /// Requiring [`CommitGraphCacheAuthProof`] restricts construction to `AuthorizedStore`,
    /// guaranteeing project ACL checks, `CommitScoped` bypass, and audit logging run first.
    pub(crate) fn bind_authorized(
        self: &Arc<Self>,
        project_id: Arc<str>,
        caller_key: CallerCacheKey,
        _proof: CommitGraphCacheAuthProof,
    ) -> ScopedCommitGraphCache {
        ScopedCommitGraphCache {
            cache: Arc::clone(self),
            project_id,
            caller_key,
        }
    }

    fn shard_index(&self, key: &SharedCacheKey) -> usize {
        if self.shards.len() == 1 {
            0
        } else {
            (self.hasher.hash_one(key) as usize) % self.shards.len()
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.shards
            .iter()
            .map(|s| s.lock().unwrap_or_else(|e| e.into_inner()).lru.len())
            .sum()
    }

    #[cfg(test)]
    pub(crate) fn inflight_len(&self) -> usize {
        self.shards
            .iter()
            .map(|s| s.lock().unwrap_or_else(|e| e.into_inner()).inflight.len())
            .sum()
    }

    #[cfg(test)]
    pub(crate) fn shard_count(&self) -> usize {
        self.shards.len()
    }
}

/// Authorized, `(project_id, caller_key)`-bound view over [`SharedCommitGraphCache`].
#[derive(Clone)]
pub struct ScopedCommitGraphCache {
    cache: Arc<SharedCommitGraphCache>,
    project_id: Arc<str>,
    caller_key: CallerCacheKey,
}

impl fmt::Debug for ScopedCommitGraphCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScopedCommitGraphCache")
            .field("project_id", &self.project_id)
            .field("caller_kind", &self.caller_key.kind_label())
            .field("capacity", &self.cache.capacity)
            .finish()
    }
}

fn check_caller_rpc_deadline() -> StoreResult<()> {
    if crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero()) {
        return Err(StoreError::DeadlineExceeded(
            "gRPC deadline expired during shared commit-graph cache lookup".to_string(),
        ));
    }
    Ok(())
}

async fn acquire_detached_slot(
    slots: &Arc<tokio::sync::Semaphore>,
    detached_deadline: Option<tokio::time::Instant>,
) -> StoreResult<tokio::sync::OwnedSemaphorePermit> {
    match detached_deadline {
        Some(d) => {
            if d <= tokio::time::Instant::now() {
                return Err(StoreError::Unavailable(
                    "detached shared commit-graph read timed out waiting for slot".to_string(),
                ));
            }
            match tokio::time::timeout_at(d, Arc::clone(slots).acquire_owned()).await {
                Ok(Ok(permit)) => Ok(permit),
                Ok(Err(_)) => Err(StoreError::Unavailable(
                    "index read concurrency limiter closed".to_string(),
                )),
                Err(_) => Err(StoreError::Unavailable(
                    "detached shared commit-graph read timed out waiting for slot".to_string(),
                )),
            }
        }
        None => Arc::clone(slots).acquire_owned().await.map_err(|_| {
            StoreError::Unavailable("index read concurrency limiter closed".to_string())
        }),
    }
}

async fn await_flight_state(rx: &mut watch::Receiver<FlightState>) -> StoreResult<FlightState> {
    loop {
        let state = rx.borrow_and_update().clone();
        if !matches!(state, FlightState::Pending) {
            return Ok(state);
        }
        let changed = match crate::resilience::remaining_rpc_deadline() {
            Some(rem) if rem.is_zero() => {
                return Err(StoreError::DeadlineExceeded(
                    "gRPC deadline expired waiting for shared commit-graph fetch".to_string(),
                ));
            }
            Some(rem) => match tokio::time::timeout(rem, rx.changed()).await {
                Ok(res) => res,
                Err(_) => {
                    return Err(StoreError::DeadlineExceeded(
                        "gRPC deadline exceeded waiting for shared commit-graph fetch".to_string(),
                    ));
                }
            },
            None => rx.changed().await,
        };
        if changed.is_err() {
            let final_state = rx.borrow_and_update().clone();
            return Ok(if matches!(final_state, FlightState::Pending) {
                FlightState::Retry
            } else {
                final_state
            });
        }
    }
}

impl ScopedCommitGraphCache {
    pub fn project_id(&self) -> &str {
        &self.project_id
    }

    pub fn stats(&self) -> &Arc<SharedCommitGraphCacheStats> {
        &self.cache.stats
    }

    fn make_key(&self, commit_id: CommitId) -> SharedCacheKey {
        SharedCacheKey {
            project_id: Arc::clone(&self.project_id),
            caller_key: self.caller_key.clone(),
            commit_id,
        }
    }

    /// Resolves already-cached L2 LRU hits for `ids` into `out` (checking the caller's RPC
    /// deadline first and locking at most one shard at a time) and returns remaining misses in
    /// original input order.
    ///
    /// Does not claim single-flight leadership or increment `misses` stats; callers pass the
    /// returned misses in `GRAPH_FETCH_BATCH_SIZE` chunks to [`Self::get_or_fetch_batch`].
    pub(super) fn lookup_lru_hits(
        &self,
        ids: &[CommitId],
        out: &mut HashMap<CommitId, CommitGraphNode>,
    ) -> StoreResult<Vec<CommitId>> {
        check_caller_rpc_deadline()?;
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        let mut unique: Vec<CommitId> = Vec::with_capacity(ids.len());
        let mut seen: HashSet<&[u8]> = HashSet::with_capacity(ids.len());
        for cid in ids {
            if is_root_commit_id(cid) {
                out.insert(cid.clone(), root_commit_node());
                continue;
            }
            if seen.insert(cid.as_bytes()) {
                unique.push(cid.clone());
            }
        }
        if unique.is_empty() {
            return Ok(Vec::new());
        }

        let (misses, hits, _) = self.partition_lru_hits(&unique, out);
        if hits > 0 {
            self.cache.stats.hits.fetch_add(hits, Ordering::Relaxed);
            self.log_audit_access(hits as usize, hits, 0, 0);
        }
        Ok(misses)
    }

    /// Resolves `ids` from the shared L2 LRU cache (coalescing concurrent misses for the same
    /// `(project_id, caller_key, commit_id)` via deadlock-free single-flight).
    ///
    /// Misses are chunked strictly by `GRAPH_FETCH_BATCH_SIZE` (64) so each detached single-flight
    /// task executes at most one 64-commit `MetadataStore` batch query under its own
    /// `detached_read_timeout`. Returns only commits that exist and pass validation in
    /// `MetadataStore`; missing commits are omitted from the returned map and never cached in L2.
    /// Transient errors and corrupt rows are never cached in L2.
    pub(super) async fn get_or_fetch_batch(
        &self,
        ids: &[CommitId],
        store: &Arc<CompositeStore>,
        index_read_slots: &Arc<tokio::sync::Semaphore>,
        detached_read_timeout: Duration,
    ) -> StoreResult<HashMap<CommitId, CommitGraphNode>> {
        check_caller_rpc_deadline()?;
        if ids.is_empty() {
            return Ok(HashMap::new());
        }

        let mut out = HashMap::with_capacity(ids.len());
        let mut pending: Vec<CommitId> = Vec::with_capacity(ids.len());
        let mut seen: HashSet<&[u8]> = HashSet::with_capacity(ids.len());

        for cid in ids {
            if is_root_commit_id(cid) {
                out.insert(cid.clone(), root_commit_node());
                continue;
            }
            if seen.insert(cid.as_bytes()) {
                pending.push(cid.clone());
            }
        }
        if pending.is_empty() {
            return Ok(out);
        }

        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            let requested_total = pending.len();
            let (hits, misses) = self
                .fetch_direct_no_tokio(&pending, store, &mut out)
                .await?;
            self.log_audit_access(requested_total, hits, 0, misses);
            return Ok(out);
        };

        if pending.len() <= GRAPH_FETCH_BATCH_SIZE {
            self.get_or_fetch_chunk(
                &handle,
                pending,
                store,
                index_read_slots,
                detached_read_timeout,
                &mut out,
            )
            .await?;
            return Ok(out);
        }

        let (remaining, hits, _) = self.partition_lru_hits(&pending, &mut out);
        if hits > 0 {
            self.cache.stats.hits.fetch_add(hits, Ordering::Relaxed);
            self.log_audit_access(hits as usize, hits, 0, 0);
        }
        for chunk in remaining.chunks(GRAPH_FETCH_BATCH_SIZE) {
            check_caller_rpc_deadline()?;
            self.get_or_fetch_chunk(
                &handle,
                chunk.to_vec(),
                store,
                index_read_slots,
                detached_read_timeout,
                &mut out,
            )
            .await?;
        }
        Ok(out)
    }

    async fn get_or_fetch_chunk(
        &self,
        handle: &tokio::runtime::Handle,
        mut pending: Vec<CommitId>,
        store: &Arc<CompositeStore>,
        index_read_slots: &Arc<tokio::sync::Semaphore>,
        detached_read_timeout: Duration,
        out: &mut HashMap<CommitId, CommitGraphNode>,
    ) -> StoreResult<()> {
        debug_assert!(
            pending.len() <= GRAPH_FETCH_BATCH_SIZE,
            "single-flight chunk must not exceed GRAPH_FETCH_BATCH_SIZE"
        );
        let requested_total = pending.len();
        let mut total_hits = 0u64;
        let mut total_coalesced = 0u64;
        let mut total_misses = 0u64;

        let result: StoreResult<()> = async {
            for attempt in 0..=MAX_SINGLEFLIGHT_RETRIES {
                check_caller_rpc_deadline()?;
                if pending.is_empty() {
                    break;
                }

                if attempt == MAX_SINGLEFLIGHT_RETRIES {
                    // Fail closed instead of bypassing single-flight with uncoalesced reads so
                    // sustained backend errors or slot saturation cannot fan out into a thundering
                    // herd. Still satisfy any keys that landed in L2 in the meantime.
                    let (still_missing, hits, _) = self.partition_lru_hits(&pending, out);
                    if hits > 0 {
                        self.cache.stats.hits.fetch_add(hits, Ordering::Relaxed);
                        total_hits += hits;
                    }
                    if still_missing.is_empty() {
                        break;
                    }
                    return Err(StoreError::Unavailable(format!(
                        "shared commit-graph single-flight retries exhausted ({} commit(s) unresolved)",
                        still_missing.len()
                    )));
                }

                // Group pending keys by shard so each shard mutex is acquired at most once per round
                // and never simultaneously with any other shard mutex.
                let mut by_shard: HashMap<usize, Vec<(CommitId, SharedCacheKey)>> = HashMap::new();
                for cid in std::mem::take(&mut pending) {
                    let key = self.make_key(cid.clone());
                    let shard_idx = self.cache.shard_index(&key);
                    by_shard.entry(shard_idx).or_default().push((cid, key));
                }
                let mut shard_indices: Vec<usize> = by_shard.keys().copied().collect();
                shard_indices.sort_unstable();

                let mut guard = InflightGuard::new(Arc::clone(&self.cache));
                let mut owned_rxs: Vec<(CommitId, watch::Receiver<FlightState>)> = Vec::new();
                let mut awaited_rxs: Vec<(CommitId, watch::Receiver<FlightState>)> = Vec::new();
                let mut round_hits = 0u64;
                let mut round_coalesced = 0u64;
                let mut round_misses = 0u64;

                for shard_idx in shard_indices {
                    let keys = by_shard.remove(&shard_idx).unwrap_or_default();
                    let mut shard = self.cache.shards[shard_idx]
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    for (cid, key) in keys {
                        if let Some(node) = shard.lru.get(&key) {
                            round_hits += 1;
                            out.insert(cid, node.clone());
                        } else if let Some(entry) = shard.inflight.get(&key) {
                            round_coalesced += 1;
                            awaited_rxs.push((cid, entry.tx.subscribe()));
                        } else {
                            round_misses += 1;
                            let flight_id =
                                self.cache.next_flight_id.fetch_add(1, Ordering::Relaxed);
                            let (tx, rx) = watch::channel(FlightState::Pending);
                            let tx = Arc::new(tx);
                            shard.inflight.insert(
                                key.clone(),
                                InflightEntry {
                                    id: flight_id,
                                    tx: Arc::clone(&tx),
                                },
                            );
                            guard.push(OwnedFlight {
                                shard_idx,
                                key,
                                flight_id,
                                tx,
                            });
                            owned_rxs.push((cid, rx));
                        }
                    }
                }

                if round_hits > 0 {
                    self.cache
                        .stats
                        .hits
                        .fetch_add(round_hits, Ordering::Relaxed);
                    total_hits += round_hits;
                }
                if round_coalesced > 0 {
                    self.cache
                        .stats
                        .singleflight_coalesced
                        .fetch_add(round_coalesced, Ordering::Relaxed);
                    total_coalesced += round_coalesced;
                }
                if round_misses > 0 {
                    self.cache
                        .stats
                        .misses
                        .fetch_add(round_misses, Ordering::Relaxed);
                    total_misses += round_misses;
                }

                // Spawn a detached task for `owned_flights` (<= 64 commits) bounded strictly by its
                // own `detached_read_timeout` (never the leader's potentially short RPC deadline).
                // Publishing owned keys never waits on `awaited_rxs`, so the wait-for graph is
                // strictly acyclic.
                let mut leader_err_rx = if !guard.is_empty() {
                    let (err_tx, err_rx) = oneshot::channel();
                    guard.set_leader_err_tx(err_tx);
                    spawn_detached_fetch(
                        handle,
                        guard,
                        Arc::clone(store),
                        Arc::clone(&self.project_id),
                        Arc::clone(index_read_slots),
                        detached_read_timeout,
                    );
                    Some(err_rx)
                } else {
                    None
                };

                if owned_rxs.is_empty() && awaited_rxs.is_empty() {
                    break;
                }

                // Run unconstrained so awaiting many watch channels inside `pollster::block_on`
                // (invoked by `jj_lib::SymbolResolver` inside `Handle::block_on`) cannot trip
                // Tokio's 128-poll cooperative budget and stall on Tokio's thread-local defer queue.
                let mut retry_ids: Vec<CommitId> = Vec::new();
                tokio::task::coop::unconstrained(async {
                    for (cid, mut rx) in owned_rxs {
                        match await_flight_state(&mut rx).await? {
                            FlightState::Found(node) => {
                                out.insert(cid, node);
                            }
                            FlightState::NotFound => {}
                            FlightState::Corrupt(msg) => {
                                return Err(StoreError::Corruption(msg));
                            }
                            FlightState::Retry | FlightState::Pending => {
                                if let Some(err_rx) = leader_err_rx.as_mut()
                                    && let Ok(err) = err_rx.try_recv()
                                {
                                    return Err(err);
                                }
                                retry_ids.push(cid);
                            }
                        }
                    }
                    for (cid, mut rx) in awaited_rxs {
                        match await_flight_state(&mut rx).await? {
                            FlightState::Found(node) => {
                                out.insert(cid, node);
                            }
                            FlightState::NotFound => {}
                            FlightState::Corrupt(msg) => {
                                return Err(StoreError::Corruption(msg));
                            }
                            FlightState::Retry | FlightState::Pending => {
                                retry_ids.push(cid);
                            }
                        }
                    }
                    Ok::<(), StoreError>(())
                })
                .await?;

                if retry_ids.is_empty() {
                    break;
                }
                pending = retry_ids;
            }
            Ok(())
        }
        .await;

        if result.is_ok() || total_hits > 0 || total_coalesced > 0 || total_misses > 0 {
            self.log_audit_access(requested_total, total_hits, total_coalesced, total_misses);
        }
        result
    }

    fn log_audit_access(&self, requested: usize, hits: u64, coalesced: u64, misses: u64) {
        tracing::debug!(
            target: "audit",
            event = "shared_commit_graph_cache_access",
            project_id = %self.project_id,
            caller_kind = self.caller_key.kind_label(),
            caller_subject = ?self.caller_key.subject(),
            requested,
            hits,
            coalesced,
            misses,
            "Shared commit-graph cache lookup"
        );
    }

    fn partition_lru_hits(
        &self,
        unique: &[CommitId],
        out: &mut HashMap<CommitId, CommitGraphNode>,
    ) -> (Vec<CommitId>, u64, u64) {
        let mut by_shard: HashMap<usize, Vec<(usize, SharedCacheKey)>> = HashMap::new();
        for (idx, cid) in unique.iter().enumerate() {
            let key = self.make_key(cid.clone());
            let shard_idx = self.cache.shard_index(&key);
            by_shard.entry(shard_idx).or_default().push((idx, key));
        }
        let mut shard_indices: Vec<usize> = by_shard.keys().copied().collect();
        shard_indices.sort_unstable();

        let mut is_hit = vec![false; unique.len()];
        let mut hits = 0u64;

        for shard_idx in shard_indices {
            let keys = by_shard.remove(&shard_idx).unwrap_or_default();
            let mut shard = self.cache.shards[shard_idx]
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            for (idx, key) in keys {
                if let Some(node) = shard.lru.get(&key) {
                    is_hit[idx] = true;
                    hits += 1;
                    out.insert(unique[idx].clone(), node.clone());
                }
            }
        }

        let mut misses = Vec::with_capacity(unique.len() - hits as usize);
        for (idx, cid) in unique.iter().enumerate() {
            if !is_hit[idx] {
                misses.push(cid.clone());
            }
        }
        let miss_count = misses.len() as u64;
        (misses, hits, miss_count)
    }

    fn lookup_lru_only(
        &self,
        ids: &[CommitId],
        out: &mut HashMap<CommitId, CommitGraphNode>,
    ) -> (Vec<CommitId>, u64, u64) {
        let (misses, hits, miss_count) = self.partition_lru_hits(ids, out);
        if hits > 0 {
            self.cache.stats.hits.fetch_add(hits, Ordering::Relaxed);
        }
        if miss_count > 0 {
            self.cache
                .stats
                .misses
                .fetch_add(miss_count, Ordering::Relaxed);
        }
        (misses, hits, miss_count)
    }

    fn insert_validated_into_lru(&self, validated: &[(CommitId, CommitGraphNode)]) {
        if validated.is_empty() {
            return;
        }
        let mut by_shard: HashMap<usize, Vec<(SharedCacheKey, CommitGraphNode)>> = HashMap::new();
        for (cid, node) in validated {
            let key = self.make_key(cid.clone());
            let shard_idx = self.cache.shard_index(&key);
            by_shard
                .entry(shard_idx)
                .or_default()
                .push((key, node.clone()));
        }
        let mut shard_indices: Vec<usize> = by_shard.keys().copied().collect();
        shard_indices.sort_unstable();
        for shard_idx in shard_indices {
            let entries = by_shard.remove(&shard_idx).unwrap_or_default();
            let mut shard = self.cache.shards[shard_idx]
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            for (key, node) in entries {
                shard.lru.put(key, node);
            }
        }
    }

    async fn fetch_direct_no_tokio(
        &self,
        ids: &[CommitId],
        store: &Arc<CompositeStore>,
        out: &mut HashMap<CommitId, CommitGraphNode>,
    ) -> StoreResult<(u64, u64)> {
        let (misses, hits, miss_count) = self.lookup_lru_only(ids, out);
        for chunk in misses.chunks(GRAPH_FETCH_BATCH_SIZE) {
            check_caller_rpc_deadline()?;
            let miss_bytes: Vec<Vec<u8>> = chunk.iter().map(|c| c.as_bytes().to_vec()).collect();
            let fetched = store
                .get_commits_with_generations_batch_in_project(&self.project_id, &miss_bytes)
                .await?;
            check_caller_rpc_deadline()?;
            let mut validated = Vec::with_capacity(fetched.len());
            for cid in chunk {
                if let Some((proto_commit, generation)) = fetched.get(cid.as_bytes()) {
                    let node = validate_stored_commit_node(cid, proto_commit, *generation)?;
                    validated.push((cid.clone(), node));
                }
            }
            self.insert_validated_into_lru(&validated);
            for (cid, node) in validated {
                out.insert(cid, node);
            }
        }
        Ok((hits, miss_count))
    }
}

/// Resolves once every flight owned by a queued detached fetch has zero remaining subscribers.
///
/// Re-checks all flights after the pass so a waiter that subscribes to an earlier key while
/// waiting on a later key keeps the fetch alive rather than cancelling spuriously.
async fn wait_all_flights_closed(flights: &[OwnedFlight]) {
    loop {
        for flight in flights {
            flight.tx.closed().await;
        }
        if flights.iter().all(|f| f.tx.is_closed()) {
            return;
        }
    }
}

fn spawn_detached_fetch(
    handle: &tokio::runtime::Handle,
    mut guard: InflightGuard,
    store: Arc<CompositeStore>,
    project_id: Arc<str>,
    index_read_slots: Arc<tokio::sync::Semaphore>,
    detached_read_timeout: Duration,
) {
    let metrics = crate::resilience::current_rpc_metrics();
    let panic_metrics = metrics.clone();
    let span = tracing::Span::current();

    handle.spawn(
        async move {
            let detached_std_deadline = Instant::now().checked_add(detached_read_timeout);
            let detached_tokio_deadline =
                tokio::time::Instant::now().checked_add(detached_read_timeout);

            let outcome = std::panic::AssertUnwindSafe(crate::resilience::with_rpc_context(
                detached_std_deadline,
                metrics,
                async move {
                    let permit = tokio::select! {
                        biased;
                        _ = wait_all_flights_closed(&guard.flights) => {
                            guard.clear_remaining_with_retry();
                            return;
                        }
                        permit_res = acquire_detached_slot(&index_read_slots, detached_tokio_deadline) => {
                            match permit_res {
                                Ok(permit) => permit,
                                Err(err) => {
                                    guard.fail_all_with_error(err);
                                    return;
                                }
                            }
                        }
                    };
                    if guard.all_flights_closed() {
                        drop(permit);
                        guard.clear_remaining_with_retry();
                        return;
                    }

                    debug_assert!(
                        guard.len() <= GRAPH_FETCH_BATCH_SIZE,
                        "detached shared commit-graph fetch must execute at most one GRAPH_FETCH_BATCH_SIZE batch"
                    );
                    let miss_bytes: Vec<Vec<u8>> = guard
                        .flights
                        .iter()
                        .map(|f| f.key.commit_id.as_bytes().to_vec())
                        .collect();

                    let fetch_fut = store.get_commits_with_generations_batch_in_project(
                        &project_id,
                        &miss_bytes,
                    );
                    let fetch_res = match detached_tokio_deadline {
                        Some(d) => {
                            if d <= tokio::time::Instant::now() {
                                Err(StoreError::Unavailable(
                                    "detached shared commit-graph read timed out".to_string(),
                                ))
                            } else {
                                match tokio::time::timeout_at(d, fetch_fut).await {
                                    Ok(res) => res,
                                    Err(_) => Err(StoreError::Unavailable(
                                        "detached shared commit-graph read timed out".to_string(),
                                    )),
                                }
                            }
                        }
                        None => fetch_fut.await,
                    };

                    let fetched = match fetch_res {
                        Ok(rows) => rows,
                        Err(err) => {
                            drop(permit);
                            guard.fail_all_with_error(err);
                            return;
                        }
                    };

                    let mut outcomes = Vec::with_capacity(guard.flights.len());
                    for flight in &guard.flights {
                        let state = match fetched.get(flight.key.commit_id.as_bytes()) {
                            Some((proto_commit, generation)) => {
                                match validate_stored_commit_node(
                                    &flight.key.commit_id,
                                    proto_commit,
                                    *generation,
                                ) {
                                    Ok(node) => FlightState::Found(node),
                                    Err(StoreError::Corruption(msg)) => FlightState::Corrupt(msg),
                                    Err(_) => FlightState::Retry,
                                }
                            }
                            None => FlightState::NotFound,
                        };
                        outcomes.push(state);
                    }
                    guard.complete_all(outcomes);
                    drop(permit);
                },
            ))
            .catch_unwind()
            .await;

            if let Err(payload) = outcome {
                crate::resilience::record_panic_with_fallback(panic_metrics.as_ref());
                let summary = crate::resilience::extract_panic_summary(&*payload);
                tracing::error!(
                    context = "shared commit-graph read worker",
                    panic_summary = %summary,
                    "Caught panic in shared commit-graph read worker task"
                );
            }
        }
        .instrument(span),
    );
}

#[cfg(test)]
mod tests {
    use jj_lib::backend::{ChangeId, CommitId, MillisSinceEpoch, Signature, Timestamp};
    use jj_lib::commit::Commit as JjCommit;
    use jj_lib::index::{Index as _, ReadonlyIndex as _};
    use jj_lib::merge::Merge;
    use jj_server_common::backend::Commit as ProtoCommit;

    use super::*;
    use crate::auth::{AuthorizedStoreFactory, ProjectAccessPolicy, TestIdentity};
    use crate::jj_lib_adapters::index::tests::CountingMetadataStore;
    use crate::jj_lib_adapters::{
        IndexWalkBudget, IndexWalkBudgetExceeded, IndexWalkLimits, ServerBackend, ServerIndex,
        ServerIndexStore,
    };
    use crate::store::{CompositeStore, CompositeStoreConfig, MemoryBlobStore, MetadataStore};

    fn make_cid(n: u32) -> CommitId {
        let mut bytes = [0u8; jj_server_common::COMMIT_ID_LENGTH];
        bytes[0] = 0x42;
        bytes[16..20].copy_from_slice(&n.to_be_bytes());
        CommitId::from_bytes(&bytes)
    }

    fn make_change_id(n: u32) -> Vec<u8> {
        let mut bytes = [0u8; jj_server_common::CHANGE_ID_LENGTH];
        bytes[0] = 0x99;
        bytes[12..16].copy_from_slice(&n.to_be_bytes());
        bytes.to_vec()
    }

    fn proto_commit(cid: &CommitId, change_id: Vec<u8>, parents: Vec<CommitId>) -> ProtoCommit {
        ProtoCommit {
            commit_id: cid.as_bytes().to_vec(),
            change_id,
            parent_commit_ids: parents.into_iter().map(|p| p.as_bytes().to_vec()).collect(),
            root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
            description: "shared cache test commit\n".to_string(),
            author: None,
            committer: None,
            predecessors: vec![],
            conflict_labels: vec![],
            secure_sig: None,
            raw_git_commit: vec![],
            external_ids: Default::default(),
        }
    }

    fn test_identity(subject: &str, kind: CallerKind) -> CallerIdentity {
        TestIdentity {
            subject: subject.to_string(),
            actor_uid: Some(format!("uid-{subject}")),
            actor_name: None,
            atespace: None,
            is_worker_for_actor: false,
            kind,
            ..TestIdentity::default()
        }
        .build()
    }

    fn make_store(meta: Arc<dyn MetadataStore>) -> Arc<CompositeStore> {
        Arc::new(CompositeStore::with_config(
            meta,
            Arc::new(MemoryBlobStore::new()),
            CompositeStoreConfig {
                inline_blob_threshold: 0,
                validate_dependencies: false,
                ..Default::default()
            },
        ))
    }

    async fn seed_linear_chain(
        store: &CompositeStore,
        project_id: &str,
        repo_id: &str,
        start: u32,
        count: u32,
    ) -> Vec<CommitId> {
        let _ = store.register_project(project_id, None).await;
        let _ = store
            .register_repo_in_project(repo_id, Some(project_id), None)
            .await;
        let mut ids = Vec::with_capacity(count as usize);
        let mut prev = super::super::root_commit_id();
        for i in 0..count {
            let cid = make_cid(start + i);
            let commit = proto_commit(&cid, make_change_id(start + i), vec![prev]);
            store
                .put_commit(project_id, cid.as_bytes(), &commit)
                .await
                .unwrap();
            prev = cid.clone();
            ids.push(cid);
        }
        ids
    }

    #[test]
    fn shared_cache_disabled_by_default_and_shard_distribution() {
        let disabled = SharedCommitGraphCache::new(0);
        assert!(!disabled.is_enabled());
        assert_eq!(disabled.capacity(), 0);
        assert_eq!(disabled.shard_count(), 0);

        let small = SharedCommitGraphCache::new(5);
        assert!(small.is_enabled());
        assert_eq!(small.capacity(), 5);
        assert_eq!(small.shard_count(), 1);

        let sharded = SharedCommitGraphCache::new(100);
        assert!(sharded.is_enabled());
        assert_eq!(sharded.capacity(), 100);
        assert_eq!(sharded.shard_count(), NUM_SHARDS);
        let sum_caps: usize = sharded
            .shards
            .iter()
            .map(|s| s.lock().unwrap().lru.cap().get())
            .sum();
        assert_eq!(sum_caps, 100);
    }

    #[tokio::test]
    async fn shared_cache_cross_principal_isolation_and_singleflight_isolation() {
        let counting = Arc::new(CountingMetadataStore::new());
        let store = make_store(counting.clone());
        let ids = seed_linear_chain(&store, "proj-iso", "repo-iso", 1, 4).await;

        let shared = Arc::new(SharedCommitGraphCache::new(1024));
        let authorizer = AuthorizedStoreFactory::new(store.clone());

        let alice = test_identity("alice", CallerKind::OidcUser);
        let bob = test_identity("bob", CallerKind::OidcUser);
        let alice_worker = TestIdentity {
            is_worker_for_actor: true,
            ..alice.to_test()
        }
        .build();

        let scoped_alice = authorizer
            .authorize_read_identity(Some(&alice))
            .authorized_commit_graph_cache("proj-iso", Some(&shared))
            .unwrap()
            .unwrap();
        let scoped_bob = authorizer
            .authorize_read_identity(Some(&bob))
            .authorized_commit_graph_cache("proj-iso", Some(&shared))
            .unwrap()
            .unwrap();
        let scoped_alice_worker = authorizer
            .authorize_read_identity(Some(&alice_worker))
            .authorized_commit_graph_cache("proj-iso", Some(&shared))
            .unwrap()
            .unwrap();

        // 1) Alice warms L2 (L1 capacity = 0 so every read hits L2 or DB).
        counting.reset_commit_reads();
        let idx_alice_1 = ServerIndex::with_project_id_and_cache_capacity(
            store.clone(),
            "repo-iso".into(),
            "proj-iso".into(),
            0,
        )
        .with_shared_commit_graph_cache(scoped_alice.clone());
        assert!(idx_alice_1.is_ancestor(&ids[0], &ids[3]).await.unwrap());
        let reads_alice_cold = counting.batch_commit_reads();
        assert!(reads_alice_cold >= 1);

        // 2) Second request via ServerIndexStore::with_shared_commit_graph_cache as Alice hits L2
        //    with 0 DB reads.
        counting.reset_commit_reads();
        let idx_store_alice = ServerIndexStore::with_project_id_and_cache_capacity(
            store.clone(),
            "repo-iso".into(),
            "proj-iso".into(),
            0,
        )
        .with_shared_commit_graph_cache(scoped_alice.clone());
        let idx_alice_2 = idx_store_alice.index.clone();
        assert!(idx_alice_2.is_ancestor(&ids[0], &ids[3]).await.unwrap());
        assert_eq!(counting.batch_commit_reads(), 0);

        // 3) Bob must NOT be served from Alice's L2 entries.
        counting.reset_commit_reads();
        let idx_bob = ServerIndex::with_project_id_and_cache_capacity(
            store.clone(),
            "repo-iso".into(),
            "proj-iso".into(),
            0,
        )
        .with_shared_commit_graph_cache(scoped_bob.clone());
        assert!(idx_bob.is_ancestor(&ids[0], &ids[3]).await.unwrap());
        assert!(
            counting.batch_commit_reads() >= 1,
            "Bob must miss Alice's L2 partition"
        );

        // 4) `is_worker_for_actor: true` is a distinct CallerCacheKey partition from Alice.
        counting.reset_commit_reads();
        let idx_worker = ServerIndex::with_project_id_and_cache_capacity(
            store.clone(),
            "repo-iso".into(),
            "proj-iso".into(),
            0,
        )
        .with_shared_commit_graph_cache(scoped_alice_worker);
        assert!(idx_worker.is_ancestor(&ids[0], &ids[3]).await.unwrap());
        assert!(
            counting.batch_commit_reads() >= 1,
            "worker-for-actor identity must have its own L2 partition"
        );

        // 5) Cross-principal single-flight isolation: Alice pauses inside DB fetch for a fresh
        //    commit; Bob concurrently requests the same commit and MUST NOT coalesce with Alice.
        let fresh_cid = make_cid(99);
        store
            .put_commit(
                "proj-iso",
                fresh_cid.as_bytes(),
                &proto_commit(&fresh_cid, make_change_id(99), vec![ids[3].clone()]),
            )
            .await
            .unwrap();

        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        counting.set_batch_gate((entered_tx, release_rx));
        counting.reset_commit_reads();
        let coalesced_before = shared.stats().singleflight_coalesced();

        let alice_task = {
            let store = store.clone();
            let scoped = scoped_alice.clone();
            let cid = fresh_cid.clone();
            tokio::spawn(async move {
                let idx = ServerIndex::with_project_id_and_cache_capacity(
                    store,
                    "repo-iso".into(),
                    "proj-iso".into(),
                    0,
                )
                .with_shared_commit_graph_cache(scoped);
                idx.try_commit_node(&cid).await.unwrap().unwrap()
            })
        };

        // Wait until Alice is inside `MetadataStore::get_commits_with_generations_batch`.
        entered_rx.await.unwrap();
        assert_eq!(shared.inflight_len(), 1);

        // Bob requests `fresh_cid` while Alice is still blocked in flight: Bob must NOT block on
        // Alice and must NOT increment `singleflight_coalesced`!
        let idx_bob_sf = ServerIndex::with_project_id_and_cache_capacity(
            store.clone(),
            "repo-iso".into(),
            "proj-iso".into(),
            0,
        )
        .with_shared_commit_graph_cache(scoped_bob);
        let bob_node = tokio::time::timeout(
            Duration::from_secs(2),
            idx_bob_sf.try_commit_node(&fresh_cid),
        )
        .await
        .expect("Bob must not block on Alice's in-flight fetch")
        .unwrap()
        .unwrap();
        assert_eq!(
            bob_node.change_id,
            ChangeId::from_bytes(&make_change_id(99))
        );
        assert_eq!(
            shared.stats().singleflight_coalesced(),
            coalesced_before,
            "Bob must never coalesce with Alice's single-flight entry"
        );

        let _ = release_tx.send(());
        let alice_node = alice_task.await.unwrap();
        assert_eq!(alice_node, bob_node);
        assert_eq!(counting.batch_commit_reads(), 2);
        assert_eq!(shared.inflight_len(), 0);
    }

    #[tokio::test]
    async fn shared_cache_cross_project_isolation_and_mismatch_bypass() {
        let meta = Arc::new(CountingMetadataStore::new());
        let store = make_store(meta.clone());
        let shared_cid = make_cid(500);
        // Same CommitId bytes in two projects with distinct change_ids!
        store.register_project("proj-p1", None).await.unwrap();
        store
            .register_repo_in_project("repo-p1", Some("proj-p1"), None)
            .await
            .unwrap();
        store
            .put_commit(
                "proj-p1",
                shared_cid.as_bytes(),
                &proto_commit(
                    &shared_cid,
                    make_change_id(1001),
                    vec![super::super::root_commit_id()],
                ),
            )
            .await
            .unwrap();

        store.register_project("proj-p2", None).await.unwrap();
        store
            .register_repo_in_project("repo-p2", Some("proj-p2"), None)
            .await
            .unwrap();
        store
            .put_commit(
                "proj-p2",
                shared_cid.as_bytes(),
                &proto_commit(
                    &shared_cid,
                    make_change_id(2002),
                    vec![super::super::root_commit_id()],
                ),
            )
            .await
            .unwrap();

        let shared = Arc::new(SharedCommitGraphCache::new(1024));
        let authorizer = AuthorizedStoreFactory::new(store.clone());
        let alice = test_identity("alice", CallerKind::OidcUser);

        let scoped_p1 = authorizer
            .authorize_read_identity(Some(&alice))
            .authorized_commit_graph_cache("proj-p1", Some(&shared))
            .unwrap()
            .unwrap();
        let scoped_p2 = authorizer
            .authorize_read_identity(Some(&alice))
            .authorized_commit_graph_cache("proj-p2", Some(&shared))
            .unwrap()
            .unwrap();

        let idx_p1 = ServerIndex::with_project_id_and_cache_capacity(
            store.clone(),
            "repo-p1".into(),
            "proj-p1".into(),
            0,
        )
        .with_shared_commit_graph_cache(scoped_p1.clone());
        let node_p1 = idx_p1.commit_node(&shared_cid).await.unwrap();
        assert_eq!(
            node_p1.change_id,
            ChangeId::from_bytes(&make_change_id(1001))
        );

        meta.reset_commit_reads();
        let idx_p2 = ServerIndex::with_project_id_and_cache_capacity(
            store.clone(),
            "repo-p2".into(),
            "proj-p2".into(),
            0,
        )
        .with_shared_commit_graph_cache(scoped_p2);
        let node_p2 = idx_p2.commit_node(&shared_cid).await.unwrap();
        assert_eq!(
            node_p2.change_id,
            ChangeId::from_bytes(&make_change_id(2002))
        );
        assert_eq!(
            meta.batch_commit_reads(),
            1,
            "proj-p2 must miss proj-p1 L2 entry"
        );

        // Defense-in-depth: attaching a proj-p1 ScopedCommitGraphCache to a proj-p2 ServerIndex
        // must bypass L2 rather than serving proj-p1's cached node.
        meta.reset_commit_reads();
        let mismatched = ServerIndex::with_project_id_and_cache_capacity(
            store.clone(),
            "repo-p2".into(),
            "proj-p2".into(),
            0,
        )
        .with_shared_commit_graph_cache(scoped_p1);
        let node_mismatched = mismatched.commit_node(&shared_cid).await.unwrap();
        assert_eq!(
            node_mismatched.change_id,
            ChangeId::from_bytes(&make_change_id(2002))
        );
        assert_eq!(meta.single_commit_reads(), 1);
    }

    #[tokio::test]
    async fn shared_cache_commit_scoped_bypass_and_project_acl_denial() {
        let meta = Arc::new(CountingMetadataStore::new());
        let store = make_store(meta.clone());
        let policy = Arc::new(ProjectAccessPolicy::parse("proj-allowed=ns/sa-ok").unwrap());
        let authorizer =
            AuthorizedStoreFactory::new(store.clone()).with_project_access_policy(Some(policy));
        let shared = Arc::new(SharedCommitGraphCache::new(1024));

        // 1) CommitScoped caller always bypasses L2 (returns Ok(None)).
        let commit_scoped = TestIdentity {
            subject: "commit-scoped-token".to_string(),
            actor_uid: None,
            actor_name: None,
            atespace: None,
            is_worker_for_actor: true,
            kind: CallerKind::CommitScoped,
            ..TestIdentity::default()
        }
        .build();
        let auth_cs = authorizer.authorize_read_identity(Some(&commit_scoped));
        assert!(
            auth_cs
                .authorized_commit_graph_cache("proj-allowed", Some(&shared))
                .unwrap()
                .is_none(),
            "CommitScoped callers must always bypass SharedCommitGraphCache"
        );

        // 2) K8sServiceAccount denied by ProjectAccessPolicy fails closed with AccessDenied.
        let denied_sa = TestIdentity {
            subject: "system:serviceaccount:ns:sa-denied".to_string(),
            actor_uid: Some("sa-uid".to_string()),
            actor_name: None,
            atespace: None,
            is_worker_for_actor: false,
            kind: CallerKind::K8sServiceAccount,
            ..TestIdentity::default()
        }
        .build();
        let auth_denied = authorizer.authorize_read_identity(Some(&denied_sa));
        let err = auth_denied
            .authorized_commit_graph_cache("proj-allowed", Some(&shared))
            .unwrap_err();
        assert!(matches!(err, StoreError::AccessDenied(_)));

        // 3) Allowed K8sServiceAccount receives a scoped view when enabled, or None when disabled.
        let allowed_sa = TestIdentity {
            subject: "system:serviceaccount:ns:sa-ok".to_string(),
            actor_uid: Some("sa-uid-ok".to_string()),
            actor_name: None,
            atespace: None,
            is_worker_for_actor: false,
            kind: CallerKind::K8sServiceAccount,
            ..TestIdentity::default()
        }
        .build();
        let auth_ok = authorizer.authorize_read_identity(Some(&allowed_sa));
        assert!(
            auth_ok
                .authorized_commit_graph_cache("proj-allowed", Some(&shared))
                .unwrap()
                .is_some()
        );
        let disabled = Arc::new(SharedCommitGraphCache::new(0));
        assert!(
            auth_ok
                .authorized_commit_graph_cache("proj-allowed", Some(&disabled))
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn shared_cache_never_caches_not_found_corruption_or_transient_errors() {
        let meta = Arc::new(CountingMetadataStore::new());
        let store = make_store(meta.clone());
        store.register_project("proj-neg", None).await.unwrap();
        store
            .register_repo_in_project("repo-neg", Some("proj-neg"), None)
            .await
            .unwrap();

        let shared = Arc::new(SharedCommitGraphCache::new(1024));
        let authorizer = AuthorizedStoreFactory::new(store.clone());
        let scoped = authorizer
            .authorize_read_identity(None)
            .authorized_commit_graph_cache("proj-neg", Some(&shared))
            .unwrap()
            .unwrap();
        let idx = ServerIndex::with_project_id_and_cache_capacity(
            store.clone(),
            "repo-neg".into(),
            "proj-neg".into(),
            0,
        )
        .with_shared_commit_graph_cache(scoped);

        // 1) Missing commit returns Ok(None) and is NOT cached; retry after write succeeds.
        let missing_cid = make_cid(700);
        assert_eq!(idx.try_commit_node(&missing_cid).await.unwrap(), None);
        assert_eq!(shared.len(), 0);
        assert_eq!(shared.inflight_len(), 0);

        store
            .put_commit(
                "proj-neg",
                missing_cid.as_bytes(),
                &proto_commit(
                    &missing_cid,
                    make_change_id(700),
                    vec![super::super::root_commit_id()],
                ),
            )
            .await
            .unwrap();
        let found = idx
            .try_commit_node(&missing_cid)
            .await
            .unwrap()
            .expect("commit written after NotFound must be found on retry");
        assert_eq!(found.change_id, ChangeId::from_bytes(&make_change_id(700)));
        assert_eq!(shared.len(), 1);

        // 2) Transient MetadataStore error is NOT cached; retry succeeds once store recovers.
        let retry_cid = make_cid(701);
        store
            .put_commit(
                "proj-neg",
                retry_cid.as_bytes(),
                &proto_commit(&retry_cid, make_change_id(701), vec![missing_cid.clone()]),
            )
            .await
            .unwrap();
        meta.set_fail_batch_with_deadline(true);
        let err = idx.try_commit_node(&retry_cid).await.unwrap_err();
        assert!(err.to_string().contains("deadline") || format!("{err:?}").contains("Deadline"));
        assert_eq!(shared.len(), 1, "transient error must not populate L2");
        assert_eq!(shared.inflight_len(), 0);

        meta.set_fail_batch_with_deadline(false);
        let recovered = idx.try_commit_node(&retry_cid).await.unwrap().unwrap();
        assert_eq!(
            recovered.change_id,
            ChangeId::from_bytes(&make_change_id(701))
        );
        assert_eq!(shared.len(), 2);

        // 3) Corrupt stored commit is NOT cached.
        let corrupt_cid = make_cid(702);
        let bad_commit = proto_commit(&corrupt_cid, vec![0xaa; 3], vec![]);
        store
            .put_commit("proj-neg", corrupt_cid.as_bytes(), &bad_commit)
            .await
            .unwrap();
        let corrupt_err = idx.try_commit_node(&corrupt_cid).await.unwrap_err();
        assert!(format!("{corrupt_err:?}").contains("Corruption"));
        assert_eq!(shared.len(), 2, "corrupt commit must not populate L2");
        assert_eq!(shared.inflight_len(), 0);
    }

    #[tokio::test]
    async fn shared_cache_overlay_isolation_never_leaks_uncommitted_or_flushed_overlay() {
        let meta = Arc::new(CountingMetadataStore::new());
        let store = make_store(meta.clone());
        let ids = seed_linear_chain(&store, "proj-ovl", "repo-ovl", 1, 2).await;

        let shared = Arc::new(SharedCommitGraphCache::new(1024));
        let authorizer = AuthorizedStoreFactory::new(store.clone());
        let scoped = authorizer
            .authorize_read_identity(None)
            .authorized_commit_graph_cache("proj-ovl", Some(&shared))
            .unwrap()
            .unwrap();

        let base_idx = ServerIndex::with_project_id_and_cache_capacity(
            store.clone(),
            "repo-ovl".into(),
            "proj-ovl".into(),
            128,
        )
        .with_shared_commit_graph_cache(scoped.clone());

        let mut mut_idx = base_idx.start_modification();
        let settings = jj_lib::settings::UserSettings::from_config_and_home_dir(
            jj_lib::config::StackedConfig::with_defaults(),
            None,
        )
        .unwrap();
        let signer = jj_lib::signing_factory::signer_from_settings(&settings).unwrap();
        let merge_opts = settings.merge_options().unwrap();
        let jj_store = jj_lib::store::Store::new(
            Box::new(ServerBackend::with_project(
                store.clone(),
                "repo-ovl".into(),
                "proj-ovl".into(),
            )),
            signer,
            merge_opts,
        );
        let uncommitted_cid = make_cid(999);
        let sig = Signature {
            name: "Test".into(),
            email: "test@example.com".into(),
            timestamp: Timestamp {
                timestamp: MillisSinceEpoch(0),
                tz_offset: 0,
            },
        };
        let fake_commit = JjCommit::new(
            jj_store.clone(),
            uncommitted_cid.clone(),
            Arc::new(jj_lib::backend::Commit {
                parents: vec![ids[1].clone()],
                predecessors: vec![],
                root_tree: Merge::resolved(jj_store.empty_tree_id().clone()),
                conflict_labels: Merge::resolved(String::new()),
                change_id: ChangeId::from_bytes(&make_change_id(999)),
                description: "uncommitted overlay commit".into(),
                author: sig.clone(),
                committer: sig,
                secure_sig: None,
            }),
        );
        mut_idx.add_commit(&fake_commit).await.unwrap();

        // Visible inside the mutable overlay, but NEVER in SharedCommitGraphCache!
        assert!(mut_idx.as_index().has_id(&uncommitted_cid).await.unwrap());
        let other_idx = ServerIndex::with_project_id_and_cache_capacity(
            store.clone(),
            "repo-ovl".into(),
            "proj-ovl".into(),
            0,
        )
        .with_shared_commit_graph_cache(scoped.clone());
        assert!(
            !other_idx.has_id(&uncommitted_cid).await.unwrap(),
            "uncommitted overlay commit must never leak into SharedCommitGraphCache"
        );

        // Even after converting via ServerIndexStore::write_index and calling
        // `flush_persisted_overlay_into_cache`, overlay commits go ONLY to L1, NEVER to L2!
        let index_store = ServerIndexStore::from_index(base_idx);
        let ro_with_overlay = mut_idx
            .downcast::<crate::jj_lib_adapters::ServerMutableIndex>()
            .unwrap()
            .into_readonly()
            .unwrap();
        let _flushed = ro_with_overlay.flush_persisted_overlay_into_cache();
        drop(index_store);
        assert!(
            !other_idx.has_id(&uncommitted_cid).await.unwrap(),
            "flush_persisted_overlay_into_cache must never populate SharedCommitGraphCache"
        );
    }

    #[tokio::test]
    async fn shared_cache_warm_hits_enforce_walk_budget_and_rpc_deadline() {
        let meta = Arc::new(CountingMetadataStore::new());
        let store = make_store(meta.clone());
        let ids = seed_linear_chain(&store, "proj-bud", "repo-bud", 1, 15).await;

        let shared = Arc::new(SharedCommitGraphCache::new(1024));
        let authorizer = AuthorizedStoreFactory::new(store.clone());
        let scoped = authorizer
            .authorize_read_identity(None)
            .authorized_commit_graph_cache("proj-bud", Some(&shared))
            .unwrap()
            .unwrap();

        // Warm all 15 commits in L2.
        let warmer = ServerIndex::with_project_id_and_cache_capacity(
            store.clone(),
            "repo-bud".into(),
            "proj-bud".into(),
            0,
        )
        .with_shared_commit_graph_cache(scoped.clone());
        assert!(warmer.is_ancestor(&ids[0], &ids[14]).await.unwrap());
        assert_eq!(shared.len(), 15);

        // 1) Warm L2 hits MUST still enforce IndexWalkBudget!
        meta.reset_commit_reads();
        let tight_budget = IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 4,
            max_total_walk_visits: 100,
            max_prefix_lookups: 10,
            ..IndexWalkLimits::default()
        });
        let budgeted_idx = ServerIndex::with_project_id_budget_and_cache_capacity(
            store.clone(),
            "repo-bud".into(),
            "proj-bud".into(),
            tight_budget,
            0,
        )
        .with_shared_commit_graph_cache(scoped.clone());
        let err = budgeted_idx
            .is_ancestor(&ids[0], &ids[14])
            .await
            .unwrap_err();
        let err_str = err.to_string();
        assert!(
            err_str.contains("exceeded budget of 4 commits")
                || format!("{err:?}")
                    .contains(&format!("{:?}", IndexWalkBudgetExceeded::commit_visits(4))),
            "expected IndexWalkBudgetExceeded on warm L2 hits, got: {err:?}"
        );
        assert_eq!(meta.commit_reads(), 0);

        // 2) Warm L2 hits MUST still fail fast with DeadlineExceeded when RPC deadline expired!
        let expired = Instant::now().checked_sub(Duration::from_secs(1));
        let deadline_err = crate::resilience::with_rpc_deadline(
            expired,
            warmer.commit_nodes_batch_chunked(&ids[0..4]),
        )
        .await
        .unwrap_err();
        assert!(
            format!("{deadline_err:?}").contains("DeadlineExceeded"),
            "expected DeadlineExceeded on warm L2 hits, got: {deadline_err:?}"
        );
        assert_eq!(meta.commit_reads(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn shared_cache_concurrent_singleflight_coalesces_16_callers_to_one_db_batch() {
        let meta = Arc::new(CountingMetadataStore::new());
        let store = make_store(meta.clone());
        let ids = seed_linear_chain(&store, "proj-sf", "repo-sf", 1, 32).await;

        let shared = Arc::new(SharedCommitGraphCache::new(4096));
        let authorizer = AuthorizedStoreFactory::new(store.clone());
        let alice = test_identity("alice-sf", CallerKind::OidcUser);
        let scoped = authorizer
            .authorize_read_identity(Some(&alice))
            .authorized_commit_graph_cache("proj-sf", Some(&shared))
            .unwrap()
            .unwrap();

        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        meta.set_batch_gate((entered_tx, release_rx));
        meta.reset_commit_reads();

        // Spawn leader task first so it enters the single DB batch gate.
        let leader = {
            let store = store.clone();
            let scoped = scoped.clone();
            let batch = ids.clone();
            tokio::spawn(async move {
                let idx = ServerIndex::with_project_id_and_cache_capacity(
                    store,
                    "repo-sf".into(),
                    "proj-sf".into(),
                    0,
                )
                .with_shared_commit_graph_cache(scoped);
                idx.commit_nodes_batch_chunked(&batch).await.unwrap()
            })
        };

        entered_rx.await.unwrap();
        assert_eq!(shared.inflight_len(), 32);

        // Spawn 15 concurrent waiters requesting the exact same 32-commit batch.
        let mut waiters = Vec::with_capacity(15);
        for _ in 0..15 {
            let store = store.clone();
            let scoped = scoped.clone();
            let batch = ids.clone();
            waiters.push(tokio::spawn(async move {
                let idx = ServerIndex::with_project_id_and_cache_capacity(
                    store,
                    "repo-sf".into(),
                    "proj-sf".into(),
                    0,
                )
                .with_shared_commit_graph_cache(scoped);
                idx.commit_nodes_batch_chunked(&batch).await.unwrap()
            }));
        }

        // Wait briefly until all 15 waiters have subscribed to the 32 inflight entries
        // (15 * 32 = 480 coalesced lookups).
        let deadline = Instant::now() + Duration::from_secs(5);
        while shared.stats().singleflight_coalesced() < 15 * 32 {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for 15 waiters to coalesce (got {})",
                shared.stats().singleflight_coalesced()
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let _ = release_tx.send(());

        let leader_res = leader.await.unwrap();
        assert_eq!(leader_res.len(), 32);
        for w in waiters {
            let res = w.await.unwrap();
            assert_eq!(res, leader_res);
        }

        assert_eq!(
            meta.batch_commit_reads(),
            1,
            "16 concurrent callers missing the same 32-commit batch must trigger ONLY 1 DB batch fetch"
        );
        assert_eq!(meta.single_commit_reads(), 0);
        assert_eq!(shared.stats().misses(), 32);
        assert_eq!(shared.stats().singleflight_coalesced(), 15 * 32);
        assert_eq!(shared.len(), 32);
        assert_eq!(shared.inflight_len(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn shared_cache_overlapping_ab_ba_batches_never_deadlock() {
        let counting = Arc::new(CountingMetadataStore::new());
        counting.set_batch_delay(Some(Duration::from_millis(5)));
        let store = make_store(counting);
        let ids = seed_linear_chain(&store, "proj-dl", "repo-dl", 1, 64).await;

        let shared = Arc::new(SharedCommitGraphCache::new(4096));
        let authorizer = AuthorizedStoreFactory::new(store.clone());
        let scoped = authorizer
            .authorize_read_identity(None)
            .authorized_commit_graph_cache("proj-dl", Some(&shared))
            .unwrap()
            .unwrap();

        // Run multiple rounds of overlapping forward [A, B, ...] vs reverse [..., B, A] batches
        // across distinct fresh commit pairs to exercise cross-shard overlap under concurrency.
        let mut handles = Vec::new();
        for round in 0..8usize {
            let slice = ids[round * 8..(round + 1) * 8].to_vec();
            let mut rev = slice.clone();
            rev.reverse();
            for batch in [slice, rev] {
                let store = store.clone();
                let scoped = scoped.clone();
                handles.push(tokio::spawn(async move {
                    let idx = ServerIndex::with_project_id_and_cache_capacity(
                        store,
                        "repo-dl".into(),
                        "proj-dl".into(),
                        0,
                    )
                    .with_shared_commit_graph_cache(scoped);
                    idx.commit_nodes_batch_chunked(&batch).await.unwrap()
                }));
            }
        }

        let results = tokio::time::timeout(Duration::from_secs(5), async {
            let mut out = Vec::with_capacity(handles.len());
            for h in handles {
                out.push(h.await.unwrap());
            }
            out
        })
        .await
        .expect("overlapping [A, B] vs [B, A] batches must never deadlock");

        for map in results {
            assert_eq!(map.len(), 8);
        }
        assert_eq!(shared.len(), 64);
        assert_eq!(shared.inflight_len(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shared_cache_short_deadline_leader_does_not_poison_waiter() {
        let meta = Arc::new(CountingMetadataStore::new());
        let store = make_store(meta.clone());
        let ids = seed_linear_chain(&store, "proj-sd", "repo-sd", 1, 4).await;

        let shared = Arc::new(SharedCommitGraphCache::new(1024));
        let authorizer = AuthorizedStoreFactory::new(store.clone());
        let scoped = authorizer
            .authorize_read_identity(None)
            .authorized_commit_graph_cache("proj-sd", Some(&shared))
            .unwrap()
            .unwrap();

        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        meta.set_batch_gate((entered_tx, release_rx));
        meta.reset_commit_reads();

        // Leader has a very short 30ms RPC deadline.
        let leader = {
            let store = store.clone();
            let scoped = scoped.clone();
            let batch = ids.clone();
            tokio::spawn(async move {
                let idx = ServerIndex::with_project_id_and_cache_capacity(
                    store,
                    "repo-sd".into(),
                    "proj-sd".into(),
                    0,
                )
                .with_shared_commit_graph_cache(scoped);
                crate::resilience::with_rpc_deadline(
                    Some(Instant::now() + Duration::from_millis(30)),
                    idx.commit_nodes_batch_chunked(&batch),
                )
                .await
            })
        };

        // Wait until detached task is inside MetadataStore.
        entered_rx.await.unwrap();

        // Waiter joins with a generous 5s RPC deadline.
        let waiter = {
            let store = store.clone();
            let scoped = scoped.clone();
            let batch = ids.clone();
            tokio::spawn(async move {
                let idx = ServerIndex::with_project_id_and_cache_capacity(
                    store,
                    "repo-sd".into(),
                    "proj-sd".into(),
                    0,
                )
                .with_shared_commit_graph_cache(scoped);
                crate::resilience::with_rpc_deadline(
                    Some(Instant::now() + Duration::from_secs(5)),
                    idx.commit_nodes_batch_chunked(&batch),
                )
                .await
            })
        };

        // Wait for waiter to coalesce AND leader to time out at 30ms!
        let leader_err = leader.await.unwrap().unwrap_err();
        assert!(
            format!("{leader_err:?}").contains("DeadlineExceeded"),
            "short-deadline leader must time out with DeadlineExceeded, got: {leader_err:?}"
        );
        let deadline = Instant::now() + Duration::from_secs(2);
        while shared.stats().singleflight_coalesced() < 4 {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // Release the MetadataStore gate AFTER leader already timed out: detached task completes,
        // populates L2, and wakes waiter cleanly with zero second DB fetch!
        let _ = release_tx.send(());
        let waiter_nodes = waiter.await.unwrap().expect("waiter must succeed");
        assert_eq!(waiter_nodes.len(), 4);
        assert_eq!(
            meta.batch_commit_reads(),
            1,
            "detached fetch must complete for waiter with only 1 DB batch fetch"
        );
        assert_eq!(shared.len(), 4);
        assert_eq!(shared.inflight_len(), 0);
    }

    #[test]
    fn shared_cache_non_tokio_pollster_fallback_without_runtime() {
        let meta = Arc::new(CountingMetadataStore::new());
        let store = make_store(meta.clone());
        let ids = pollster::block_on(seed_linear_chain(&store, "proj-nt", "repo-nt", 1, 5));

        let shared = Arc::new(SharedCommitGraphCache::new(1024));
        let authorizer = AuthorizedStoreFactory::new(store.clone());
        let scoped = authorizer
            .authorize_read_identity(None)
            .authorized_commit_graph_cache("proj-nt", Some(&shared))
            .unwrap()
            .unwrap();

        // Runs outside any Tokio runtime: must fall back cleanly without panicking on tokio::spawn!
        assert!(tokio::runtime::Handle::try_current().is_err());
        meta.reset_commit_reads();
        let idx1 = ServerIndex::with_project_id_and_cache_capacity(
            store.clone(),
            "repo-nt".into(),
            "proj-nt".into(),
            0,
        )
        .with_shared_commit_graph_cache(scoped.clone());
        assert!(pollster::block_on(idx1.is_ancestor(&ids[0], &ids[4])).unwrap());
        assert!(meta.batch_commit_reads() >= 1);
        assert_eq!(shared.len(), 5);

        // Second non-Tokio call hits L2 with 0 DB reads!
        meta.reset_commit_reads();
        let idx2 = ServerIndex::with_project_id_and_cache_capacity(
            store,
            "repo-nt".into(),
            "proj-nt".into(),
            0,
        )
        .with_shared_commit_graph_cache(scoped);
        assert!(pollster::block_on(idx2.is_ancestor(&ids[0], &ids[4])).unwrap());
        assert_eq!(meta.commit_reads(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shared_cache_waiter_retries_on_leader_error_and_recovers_on_panic() {
        let counting = Arc::new(CountingMetadataStore::new());
        let store = make_store(counting.clone());
        let ids = seed_linear_chain(&store, "proj-rec", "repo-rec", 1, 4).await;

        let shared = Arc::new(SharedCommitGraphCache::new(1024));
        let authorizer = AuthorizedStoreFactory::new(store.clone());
        let scoped = authorizer
            .authorize_read_identity(None)
            .authorized_commit_graph_cache("proj-rec", Some(&shared))
            .unwrap()
            .unwrap();

        // 1) Leader hits a 1-shot transient error while waiter is coalesced: leader returns error,
        //    waiter receives `Retry`, re-fetches cleanly, populates L2, and succeeds!
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        counting.set_batch_gate((entered_tx, release_rx));
        counting.set_fail_next_batches(1);

        let batch1 = ids[0..2].to_vec();
        let leader = {
            let store = store.clone();
            let scoped = scoped.clone();
            let batch = batch1.clone();
            tokio::spawn(async move {
                let idx = ServerIndex::with_project_id_and_cache_capacity(
                    store,
                    "repo-rec".into(),
                    "proj-rec".into(),
                    0,
                )
                .with_shared_commit_graph_cache(scoped);
                idx.commit_nodes_batch_chunked(&batch).await
            })
        };
        entered_rx.await.unwrap();

        let waiter = {
            let store = store.clone();
            let scoped = scoped.clone();
            let batch = batch1.clone();
            tokio::spawn(async move {
                let idx = ServerIndex::with_project_id_and_cache_capacity(
                    store,
                    "repo-rec".into(),
                    "proj-rec".into(),
                    0,
                )
                .with_shared_commit_graph_cache(scoped);
                idx.commit_nodes_batch_chunked(&batch).await
            })
        };
        let deadline = Instant::now() + Duration::from_secs(2);
        while shared.stats().singleflight_coalesced() < 2 {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let _ = release_tx.send(());

        let leader_err = leader.await.unwrap().unwrap_err();
        assert!(format!("{leader_err:?}").contains("Unavailable"));
        let waiter_ok = waiter
            .await
            .unwrap()
            .expect("waiter must retry after leader transient error and succeed");
        assert_eq!(waiter_ok.len(), 2);
        assert_eq!(shared.inflight_len(), 0);

        // 2) Panic inside detached MetadataStore read: InflightGuard cleans up inflight, leader
        //    receives Backend error, and coalesced waiter recovers on retry without hanging!
        let (p_entered_tx, p_entered_rx) = oneshot::channel();
        let (p_release_tx, p_release_rx) = oneshot::channel();
        counting.set_batch_gate((p_entered_tx, p_release_rx));
        counting.set_panic_next_batch(true);

        let batch2 = ids[2..4].to_vec();
        let panic_leader = {
            let store = store.clone();
            let scoped = scoped.clone();
            let batch = batch2.clone();
            tokio::spawn(async move {
                let idx = ServerIndex::with_project_id_and_cache_capacity(
                    store,
                    "repo-rec".into(),
                    "proj-rec".into(),
                    0,
                )
                .with_shared_commit_graph_cache(scoped);
                idx.commit_nodes_batch_chunked(&batch).await
            })
        };
        p_entered_rx.await.unwrap();

        let panic_waiter = {
            let store = store.clone();
            let scoped = scoped.clone();
            let batch = batch2.clone();
            tokio::spawn(async move {
                let idx = ServerIndex::with_project_id_and_cache_capacity(
                    store,
                    "repo-rec".into(),
                    "proj-rec".into(),
                    0,
                )
                .with_shared_commit_graph_cache(scoped);
                idx.commit_nodes_batch_chunked(&batch).await
            })
        };
        let deadline = Instant::now() + Duration::from_secs(2);
        while shared.stats().singleflight_coalesced() < 4 {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let _ = p_release_tx.send(());

        let panic_err = panic_leader.await.unwrap().unwrap_err();
        assert!(
            format!("{panic_err:?}").contains("panicked"),
            "leader must surface worker panic error, got: {panic_err:?}"
        );
        let recovered = tokio::time::timeout(Duration::from_secs(2), panic_waiter)
            .await
            .expect("waiter must not hang when leader task panics")
            .unwrap()
            .expect("waiter must recover on retry after panic cleanup");
        assert_eq!(recovered.len(), 2);
        assert_eq!(shared.inflight_len(), 0);
        assert_eq!(shared.len(), 4);
    }

    #[test]
    fn shared_cache_large_capacity_constructs_lazily_without_eager_preallocation() {
        let million = SharedCommitGraphCache::new(1_000_000);
        assert!(million.is_enabled());
        assert_eq!(million.capacity(), 1_000_000);
        assert_eq!(million.shard_count(), NUM_SHARDS);
        let sum_caps: usize = million
            .shards
            .iter()
            .map(|s| s.lock().unwrap().lru.cap().get())
            .sum();
        assert_eq!(sum_caps, 1_000_000);
        assert_eq!(million.len(), 0);

        // Constructing a `usize::MAX` cache would immediately panic with capacity overflow if
        // shards called `LruCache::new(cap)` instead of lazy `LruCache::unbounded()` + `resize`.
        let max_cap = SharedCommitGraphCache::new(usize::MAX);
        assert!(max_cap.is_enabled());
        assert_eq!(max_cap.capacity(), usize::MAX);
        assert_eq!(max_cap.shard_count(), NUM_SHARDS);
        assert_eq!(max_cap.len(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shared_cache_missing_commits_over_batch_size_aborts_after_first_chunk() {
        let meta = Arc::new(CountingMetadataStore::new());
        let store = make_store(meta.clone());
        store.register_project("proj-chunk", None).await.unwrap();
        store
            .register_repo_in_project("repo-chunk", Some("proj-chunk"), None)
            .await
            .unwrap();

        let shared = Arc::new(SharedCommitGraphCache::new(4096));
        let authorizer = AuthorizedStoreFactory::new(store.clone());
        let scoped = authorizer
            .authorize_read_identity(None)
            .authorized_commit_graph_cache("proj-chunk", Some(&shared))
            .unwrap()
            .unwrap();

        let idx = ServerIndex::with_project_id_and_cache_capacity(
            store.clone(),
            "repo-chunk".into(),
            "proj-chunk".into(),
            0,
        )
        .with_shared_commit_graph_cache(scoped);

        // 1) Passing 192 (3 x 64) nonexistent commits must abort immediately after chunk 1
        //    (1 MetadataStore batch read of 64 commits, NOT 3 batch reads!).
        let missing_ids: Vec<CommitId> = (10_000..10_192).map(make_cid).collect();
        meta.reset_commit_reads();
        let err = idx
            .commit_nodes_batch_chunked(&missing_ids)
            .await
            .expect_err("nonexistent commits must fail with Corruption");
        assert!(format!("{err:?}").contains("Corruption"));
        assert_eq!(
            meta.batch_commit_reads(),
            1,
            "192 nonexistent commits must abort after chunk 1 (1 batch read, not 3)"
        );
        assert_eq!(meta.max_batch_size(), GRAPH_FETCH_BATCH_SIZE);
        assert_eq!(shared.len(), 0);
        assert_eq!(shared.inflight_len(), 0);

        // 2) A legitimate 192-commit cold batch executes 3 64-commit chunks, and a mixed batch
        //    with 180 warm L2 hits + 12 cold misses resolves L2 hits first and issues 1 DB batch
        //    of 12 commits.
        let valid_ids = seed_linear_chain(&store, "proj-chunk", "repo-chunk", 1, 192).await;
        meta.reset_commit_reads();
        let fetched_all = idx.commit_nodes_batch_chunked(&valid_ids).await.unwrap();
        assert_eq!(fetched_all.len(), 192);
        assert_eq!(meta.batch_commit_reads(), 3);
        assert_eq!(meta.max_batch_size(), GRAPH_FETCH_BATCH_SIZE);
        assert_eq!(shared.len(), 192);
        assert_eq!(shared.inflight_len(), 0);

        let extra_cold = seed_linear_chain(&store, "proj-chunk", "repo-chunk", 500, 12).await;
        let mut mixed = valid_ids[..180].to_vec();
        mixed.extend(extra_cold);
        meta.reset_commit_reads();
        let fetched_mixed = idx.commit_nodes_batch_chunked(&mixed).await.unwrap();
        assert_eq!(fetched_mixed.len(), 192);
        assert_eq!(
            meta.batch_commit_reads(),
            1,
            "L2 hits must be resolved before chunking so 12 cold misses issue 1 DB batch"
        );
        assert_eq!(meta.max_batch_size(), 12);
        assert_eq!(shared.inflight_len(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shared_cache_queued_detached_fetch_cancels_when_abandoned_and_completes_for_waiter() {
        let meta = Arc::new(CountingMetadataStore::new());
        let store = make_store(meta.clone());
        let ids = seed_linear_chain(&store, "proj-qcancel", "repo-qcancel", 1, 4).await;

        let shared = Arc::new(SharedCommitGraphCache::new(1024));
        let authorizer = AuthorizedStoreFactory::new(store.clone());
        let scoped = authorizer
            .authorize_read_identity(None)
            .authorized_commit_graph_cache("proj-qcancel", Some(&shared))
            .unwrap()
            .unwrap();

        let slots = Arc::new(tokio::sync::Semaphore::new(1));

        // 1) Leader queues on an exhausted read-slot semaphore and times out before acquiring a
        //    slot with no other waiters: detached task must cancel promptly, clear `inflight`
        //    while the slot is still held, and never consume a slot or issue a DB query once
        //    permits free up.
        let held = slots.clone().acquire_owned().await.unwrap();
        meta.reset_commit_reads();

        let abandoned_leader = {
            let scoped = scoped.clone();
            let store = store.clone();
            let slots = slots.clone();
            let batch = ids[0..2].to_vec();
            tokio::spawn(async move {
                crate::resilience::with_rpc_deadline(
                    Some(Instant::now() + Duration::from_millis(50)),
                    scoped.get_or_fetch_batch(&batch, &store, &slots, Duration::from_secs(60)),
                )
                .await
            })
        };

        let deadline = Instant::now() + Duration::from_secs(2);
        while shared.inflight_len() < 2 {
            assert!(
                Instant::now() < deadline,
                "leader never inserted inflight entries"
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }

        let err = abandoned_leader.await.unwrap().unwrap_err();
        assert!(
            matches!(err, StoreError::DeadlineExceeded(_)),
            "expected DeadlineExceeded for abandoned leader, got: {err:?}"
        );

        let cleanup_deadline = Instant::now() + Duration::from_secs(2);
        while shared.inflight_len() > 0 {
            assert!(
                Instant::now() < cleanup_deadline,
                "abandoned queued detached fetch failed to cancel and clean up inflight while slot was held"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(meta.commit_reads(), 0);

        // Release the held slot and confirm the cancelled task neither grabs it nor queries DB.
        drop(held);
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert_eq!(slots.available_permits(), 1);
        assert_eq!(meta.commit_reads(), 0);
        assert_eq!(shared.len(), 0);
        assert_eq!(shared.inflight_len(), 0);

        // 2) Leader queues on exhausted slots for `[ids[0], ids[1]]`, a waiter coalesces on
        //    `ids[1]`, and the leader times out while still queued: the detached task must stay
        //    alive for the remaining waiter and complete with 1 DB batch read once the slot frees.
        let held = slots.clone().acquire_owned().await.unwrap();
        let coalesced_before = shared.stats().singleflight_coalesced();
        let short_leader = {
            let scoped = scoped.clone();
            let store = store.clone();
            let slots = slots.clone();
            let batch = ids[0..2].to_vec();
            tokio::spawn(async move {
                crate::resilience::with_rpc_deadline(
                    Some(Instant::now() + Duration::from_millis(60)),
                    scoped.get_or_fetch_batch(&batch, &store, &slots, Duration::from_secs(60)),
                )
                .await
            })
        };

        let deadline = Instant::now() + Duration::from_secs(2);
        while shared.inflight_len() < 2 {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(2)).await;
        }

        let surviving_waiter = {
            let scoped = scoped.clone();
            let store = store.clone();
            let slots = slots.clone();
            let batch = vec![ids[1].clone()];
            tokio::spawn(async move {
                crate::resilience::with_rpc_deadline(
                    Some(Instant::now() + Duration::from_secs(5)),
                    scoped.get_or_fetch_batch(&batch, &store, &slots, Duration::from_secs(60)),
                )
                .await
            })
        };

        let deadline = Instant::now() + Duration::from_secs(2);
        while shared.stats().singleflight_coalesced() < coalesced_before + 1 {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(2)).await;
        }

        let err = short_leader.await.unwrap().unwrap_err();
        assert!(matches!(err, StoreError::DeadlineExceeded(_)));
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(
            shared.inflight_len(),
            2,
            "queued detached fetch must not cancel while a coalesced waiter remains subscribed"
        );

        drop(held);
        let waiter_map = tokio::time::timeout(Duration::from_secs(2), surviving_waiter)
            .await
            .expect("surviving waiter must complete promptly after slot release")
            .unwrap()
            .expect("surviving waiter must succeed");
        assert!(waiter_map.contains_key(&ids[1]));
        assert_eq!(meta.batch_commit_reads(), 1);
        assert_eq!(shared.len(), 2);
        assert_eq!(shared.inflight_len(), 0);

        // 3) Re-subscribe race on a multi-key batch (`[ids[2], ids[3]]`): waiter 1 coalesces on
        //    `ids[2]`, leader drops (closing `ids[3]`), waiter 2 subscribes to `ids[3]` before
        //    waiter 1 drops: waiter 2 must still receive `ids[3]` cleanly once the slot releases.
        let held = slots.clone().acquire_owned().await.unwrap();
        meta.reset_commit_reads();
        let coalesced_before = shared.stats().singleflight_coalesced();

        let leader3 = {
            let scoped = scoped.clone();
            let store = store.clone();
            let slots = slots.clone();
            let batch = ids[2..4].to_vec();
            tokio::spawn(async move {
                scoped
                    .get_or_fetch_batch(&batch, &store, &slots, Duration::from_secs(60))
                    .await
            })
        };
        let deadline = Instant::now() + Duration::from_secs(2);
        while shared.inflight_len() < 2 {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(2)).await;
        }

        let waiter1 = {
            let scoped = scoped.clone();
            let store = store.clone();
            let slots = slots.clone();
            let batch = vec![ids[2].clone()];
            tokio::spawn(async move {
                scoped
                    .get_or_fetch_batch(&batch, &store, &slots, Duration::from_secs(60))
                    .await
            })
        };
        let deadline = Instant::now() + Duration::from_secs(2);
        while shared.stats().singleflight_coalesced() < coalesced_before + 1 {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(2)).await;
        }

        // Abort leader3 so `ids[3]` drops to 0 receivers while `ids[2]` still has waiter1.
        leader3.abort();
        let _ = leader3.await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(shared.inflight_len(), 2);

        // Waiter 2 re-subscribes to `ids[3]`, then waiter 1 aborts so `ids[2]` drops to 0.
        let waiter2 = {
            let scoped = scoped.clone();
            let store = store.clone();
            let slots = slots.clone();
            let batch = vec![ids[3].clone()];
            tokio::spawn(async move {
                scoped
                    .get_or_fetch_batch(&batch, &store, &slots, Duration::from_secs(60))
                    .await
            })
        };
        let deadline = Instant::now() + Duration::from_secs(2);
        while shared.stats().singleflight_coalesced() < coalesced_before + 2 {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(2)).await;
        }

        waiter1.abort();
        let _ = waiter1.await;
        tokio::time::sleep(Duration::from_millis(15)).await;
        assert_eq!(
            shared.inflight_len(),
            2,
            "detached fetch must stay alive after waiter2 re-subscribed to ids[3]"
        );

        drop(held);
        let waiter2_map = tokio::time::timeout(Duration::from_secs(2), waiter2)
            .await
            .expect("waiter2 must complete promptly after slot release")
            .unwrap()
            .expect("waiter2 must succeed");
        assert!(waiter2_map.contains_key(&ids[3]));
        assert_eq!(meta.batch_commit_reads(), 1);
        assert_eq!(shared.inflight_len(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn shared_cache_retry_exhaustion_fails_closed_without_thundering_herd() {
        const NUM_CALLERS: usize = 8;

        let counting = Arc::new(CountingMetadataStore::new());
        let store = make_store(counting.clone());
        store.register_project("proj-exhaust", None).await.unwrap();
        store
            .register_repo_in_project("repo-exhaust", Some("proj-exhaust"), None)
            .await
            .unwrap();

        let shared = Arc::new(SharedCommitGraphCache::new(1024));
        let authorizer = AuthorizedStoreFactory::new(store.clone());
        let scoped = authorizer
            .authorize_read_identity(None)
            .authorized_commit_graph_cache("proj-exhaust", Some(&shared))
            .unwrap()
            .unwrap();

        // Pick two hot commits that hash to the same shard so all waiters contend on one shard
        // lock during the coalesced retry round without cross-shard leader splitting.
        let mut by_shard: HashMap<usize, Vec<(u32, CommitId)>> = HashMap::new();
        let mut chosen = Vec::new();
        for n in 1..=64u32 {
            let cid = make_cid(n);
            let shard_idx = shared.shard_index(&scoped.make_key(cid.clone()));
            let entry = by_shard.entry(shard_idx).or_default();
            entry.push((n, cid));
            if entry.len() == 2 {
                chosen = entry.clone();
                break;
            }
        }
        assert_eq!(chosen.len(), 2);

        let mut prev = super::super::root_commit_id();
        let mut batch = Vec::with_capacity(chosen.len());
        for (n, cid) in chosen {
            let commit = proto_commit(&cid, make_change_id(n), vec![prev]);
            store
                .put_commit("proj-exhaust", cid.as_bytes(), &commit)
                .await
                .unwrap();
            prev = cid.clone();
            batch.push(cid);
        }

        // Inject enough consecutive backend failures so every caller would fail even if retries
        // fanned out to all N callers.
        counting.set_fail_next_batches(NUM_CALLERS);
        counting.reset_commit_reads();

        let (entered1_tx, entered1_rx) = oneshot::channel();
        let (release1_tx, release1_rx) = oneshot::channel();
        counting.set_batch_gate((entered1_tx, release1_rx));

        let spawn_caller = || {
            let store = store.clone();
            let scoped = scoped.clone();
            let batch = batch.clone();
            tokio::spawn(async move {
                let idx = ServerIndex::with_project_id_and_cache_capacity(
                    store,
                    "repo-exhaust".into(),
                    "proj-exhaust".into(),
                    0,
                )
                .with_shared_commit_graph_cache(scoped);
                idx.commit_nodes_batch_chunked(&batch).await
            })
        };

        // Attempt 0: initial leader enters the first gated DB batch read.
        let mut handles = Vec::with_capacity(NUM_CALLERS);
        handles.push(spawn_caller());
        entered1_rx.await.unwrap();
        assert_eq!(shared.inflight_len(), batch.len());

        // Spawn remaining N - 1 waiters and wait until all of them coalesce onto attempt 0.
        for _ in 1..NUM_CALLERS {
            handles.push(spawn_caller());
        }
        let round0_coalesced = ((NUM_CALLERS - 1) * batch.len()) as u64;
        let deadline = Instant::now() + Duration::from_secs(5);
        while shared.stats().singleflight_coalesced() < round0_coalesced {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for round 0 waiters to coalesce (got {})",
                shared.stats().singleflight_coalesced()
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // Arm the second gate before releasing attempt 0 so the attempt-1 retry leader pauses
        // inside MetadataStore while the remaining N - 2 waiters coalesce onto it.
        let (entered2_tx, entered2_rx) = oneshot::channel();
        let (release2_tx, release2_rx) = oneshot::channel();
        counting.set_batch_gate((entered2_tx, release2_rx));
        let _ = release1_tx.send(());

        tokio::time::timeout(Duration::from_secs(5), entered2_rx)
            .await
            .expect("attempt 1 retry leader never reached MetadataStore")
            .unwrap();
        let round1_coalesced = round0_coalesced + ((NUM_CALLERS - 2) * batch.len()) as u64;
        let deadline = Instant::now() + Duration::from_secs(5);
        while shared.stats().singleflight_coalesced() < round1_coalesced {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for round 1 waiters to coalesce (got {})",
                shared.stats().singleflight_coalesced()
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // Release attempt 1: leader fails with backend Unavailable and the remaining N - 2 waiters
        // exhaust MAX_SINGLEFLIGHT_RETRIES and must fail closed without issuing extra DB reads.
        let _ = release2_tx.send(());

        let mut exhausted_count = 0usize;
        let mut backend_err_count = 0usize;
        for h in handles {
            let err = tokio::time::timeout(Duration::from_secs(5), h)
                .await
                .expect("caller hung during single-flight retry exhaustion")
                .unwrap()
                .expect_err("all callers must return an error under sustained backend failure");
            let dbg = format!("{err:?}");
            assert!(
                dbg.contains("Unavailable"),
                "expected Unavailable error on retry exhaustion, got: {dbg}"
            );
            if dbg.contains("single-flight retries exhausted") {
                exhausted_count += 1;
            } else if dbg.contains("injected transient batch error") {
                backend_err_count += 1;
            }
        }

        assert_eq!(backend_err_count, MAX_SINGLEFLIGHT_RETRIES);
        assert_eq!(exhausted_count, NUM_CALLERS - MAX_SINGLEFLIGHT_RETRIES);
        assert_eq!(
            counting.batch_commit_reads(),
            MAX_SINGLEFLIGHT_RETRIES,
            "backend batch reads must stay bounded to MAX_SINGLEFLIGHT_RETRIES instead of fanning out to {NUM_CALLERS}"
        );
        assert_eq!(counting.single_commit_reads(), 0);
        assert_eq!(shared.len(), 0, "failed reads must never populate L2");
        assert_eq!(shared.inflight_len(), 0);

        // Once the backend recovers, a fresh lookup succeeds cleanly (no error poisoning).
        counting.set_fail_next_batches(0);
        let idx = ServerIndex::with_project_id_and_cache_capacity(
            store,
            "repo-exhaust".into(),
            "proj-exhaust".into(),
            0,
        )
        .with_shared_commit_graph_cache(scoped);
        let recovered = idx.commit_nodes_batch_chunked(&batch).await.unwrap();
        assert_eq!(recovered.len(), batch.len());
        assert_eq!(shared.len(), batch.len());
        assert_eq!(shared.inflight_len(), 0);
    }

    /// Counts `audit` events at INFO or above (the level `DEFAULT_LOG_FILTER` always keeps).
    struct InfoAuditCounter(Arc<std::sync::atomic::AtomicUsize>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for InfoAuditCounter {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            let meta = event.metadata();
            if meta.target() == "audit" && *meta.level() <= tracing::Level::INFO {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    #[tokio::test]
    async fn shared_cache_logs_one_info_audit_line_per_request_not_per_commit() {
        use tracing_subscriber::layer::SubscriberExt as _;

        let counting = Arc::new(CountingMetadataStore::new());
        let store = make_store(counting.clone());
        let ids = seed_linear_chain(&store, "proj-audit", "repo-audit", 1, 32).await;
        let shared = Arc::new(SharedCommitGraphCache::new(1024));
        let authorizer = AuthorizedStoreFactory::new(store.clone());
        let alice = test_identity("alice", CallerKind::OidcUser);

        let info_audit = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let subscriber = tracing_subscriber::registry().with(InfoAuditCounter(info_audit.clone()));
        let _guard = tracing::subscriber::set_default(subscriber);

        // One request: bind the scoped cache (the audit trail), then walk 32 commits through it,
        // cold and then warm. A walk looks commits up one at a time, so a per-lookup INFO line
        // would log once per commit.
        for _ in 0..2 {
            info_audit.store(0, Ordering::SeqCst);
            let scoped = authorizer
                .authorize_read_identity(Some(&alice))
                .authorized_commit_graph_cache("proj-audit", Some(&shared))
                .unwrap()
                .unwrap();
            let index = ServerIndex::with_project_id_and_cache_capacity(
                store.clone(),
                "repo-audit".into(),
                "proj-audit".into(),
                0,
            )
            .with_shared_commit_graph_cache(scoped);
            assert!(index.is_ancestor(&ids[0], &ids[31]).await.unwrap());
            assert_eq!(
                info_audit.load(Ordering::SeqCst),
                1,
                "only the bind line is INFO"
            );
        }
    }
}
