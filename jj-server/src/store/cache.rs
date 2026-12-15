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

use std::cmp::Ordering as CmpOrdering;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use jjserver_proto::commit_store::op_store::{Operation as ProtoOperation, View as ProtoView};
use lru::LruCache;
use parking_lot::Mutex;
use prost::Message as _;

use crate::traits::CommitExtras;

/// Number of independent LRU shards in [`ObjectCache`].
pub const NUM_CACHE_SHARDS: usize = 64;

/// Default maximum capacity (2 GiB) for the in-process immutable object cache.
pub const DEFAULT_OBJECT_CACHE_MAX_BYTES: usize = 2 * 1024 * 1024 * 1024;

/// Default maximum charged size (16 MiB) for a single cached item so one large
/// object cannot flush hot entries from its shard.
pub const DEFAULT_MAX_CACHE_ITEM_BYTES: usize = 16 * 1024 * 1024;

/// Fixed per-entry heap metadata overhead charged alongside key and payload lengths.
pub const ENTRY_OVERHEAD_BYTES: usize = 256;

const FNV_OFFSET_BASIS_64: u64 = 14_695_981_039_346_656_037;
const FNV_PRIME_64: u64 = 1_099_511_628_211;

const _: () = assert!(NUM_CACHE_SHARDS.is_power_of_two());

#[inline]
fn fnv1a_byte(h: u64, b: u8) -> u64 {
    (h ^ u64::from(b)).wrapping_mul(FNV_PRIME_64)
}

#[inline]
fn fnv1a_bytes(mut h: u64, bytes: &[u8]) -> u64 {
    for &b in bytes {
        h = fnv1a_byte(h, b);
    }
    h
}

#[inline]
fn checked_charged_bytes(scope_len: usize, id_len: usize, payload_bytes: usize) -> Option<usize> {
    ENTRY_OVERHEAD_BYTES
        .checked_add(scope_len)
        .and_then(|n| n.checked_add(id_len))
        .and_then(|n| n.checked_add(payload_bytes))
}

#[inline]
fn apply_usize_delta(counter: &AtomicUsize, before: usize, after: usize) {
    match after.cmp(&before) {
        CmpOrdering::Greater => {
            counter.fetch_add(after - before, Ordering::Relaxed);
        }
        CmpOrdering::Less => {
            counter.fetch_sub(before - after, Ordering::Relaxed);
        }
        CmpOrdering::Equal => {}
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum CacheKey {
    Blob {
        project_id: String,
        object_id: Vec<u8>,
    },
    Symlink {
        project_id: String,
        object_id: Vec<u8>,
    },
    Tree {
        project_id: String,
        object_id: Vec<u8>,
    },
    Commit {
        project_id: String,
        object_id: Vec<u8>,
    },
    Operation {
        repo_id: String,
        op_id: Vec<u8>,
    },
    View {
        view_id: Vec<u8>,
    },
}

impl CacheKey {
    fn key_parts(&self) -> (u8, &[u8], &[u8]) {
        match self {
            Self::Blob {
                project_id,
                object_id,
            } => (1, project_id.as_bytes(), object_id.as_slice()),
            Self::Symlink {
                project_id,
                object_id,
            } => (2, project_id.as_bytes(), object_id.as_slice()),
            Self::Tree {
                project_id,
                object_id,
            } => (3, project_id.as_bytes(), object_id.as_slice()),
            Self::Commit {
                project_id,
                object_id,
            } => (4, project_id.as_bytes(), object_id.as_slice()),
            Self::Operation { repo_id, op_id } => (5, repo_id.as_bytes(), op_id.as_slice()),
            Self::View { view_id } => (6, &[], view_id.as_slice()),
        }
    }

    fn fnv1a_hash(&self) -> u64 {
        let (tag, scope, id) = self.key_parts();
        let mut h = FNV_OFFSET_BASIS_64;
        h = fnv1a_byte(h, tag);
        h = fnv1a_bytes(h, scope);
        h = fnv1a_byte(h, 0);
        fnv1a_bytes(h, id)
    }

    fn shard_index(&self) -> usize {
        (self.fnv1a_hash() & (NUM_CACHE_SHARDS as u64 - 1)) as usize
    }
}

#[derive(Clone, Debug)]
pub enum CachedObject {
    Blob { bytes: Bytes, sha256: [u8; 32] },
    Symlink(String),
    Tree(Bytes),
    Commit(Arc<CommitExtras>),
    Operation(ProtoOperation),
    View(ProtoView),
}

struct CacheEntry {
    value: CachedObject,
    charged_bytes: usize,
}

struct ShardInner {
    lru: LruCache<CacheKey, CacheEntry>,
    used_bytes: usize,
}

struct CacheShard {
    budget: usize,
    inner: Mutex<ShardInner>,
}

impl CacheShard {
    fn new(budget: usize) -> Self {
        Self {
            budget,
            inner: Mutex::new(ShardInner {
                lru: LruCache::unbounded(),
                used_bytes: 0,
            }),
        }
    }
}

/// 64-sharded, byte-weighted in-process LRU cache for content-addressed, immutable Git/JJ objects
/// (blobs, symlinks, trees, commits, operations, and views). Every entry charges
/// [`ENTRY_OVERHEAD_BYTES`] plus key and payload byte lengths; entries exceeding `max_item_bytes`
/// or their target shard budget are skipped without evicting existing items. Stored [`Bytes`] and
/// [`Arc`] payloads are returned via zero-copy reference-counted clones, and stats are lock-free.
pub struct ObjectCache {
    shards: [CacheShard; NUM_CACHE_SHARDS],
    max_bytes: usize,
    max_item_bytes: usize,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
    entries: AtomicUsize,
    used_bytes: AtomicUsize,
}

impl Default for ObjectCache {
    fn default() -> Self {
        Self::new(DEFAULT_OBJECT_CACHE_MAX_BYTES)
    }
}

impl ObjectCache {
    /// Creates a 64-sharded cache bounded to `max_bytes` total memory using
    /// [`DEFAULT_MAX_CACHE_ITEM_BYTES`] as the per-item charged cap. When `max_bytes == 0`,
    /// caching is disabled (all gets miss and increment `misses`; all puts are no-ops).
    pub fn new(max_bytes: usize) -> Self {
        Self::with_max_item_bytes(max_bytes, DEFAULT_MAX_CACHE_ITEM_BYTES)
    }

    /// Creates a 64-sharded cache bounded to `max_bytes` total memory and `max_item_bytes`
    /// maximum charged size per entry. If `max_item_bytes == 0`, [`DEFAULT_MAX_CACHE_ITEM_BYTES`]
    /// is used; set `max_bytes == 0` to disable caching.
    pub fn with_max_item_bytes(max_bytes: usize, max_item_bytes: usize) -> Self {
        let effective_max_item_bytes = if max_item_bytes == 0 {
            DEFAULT_MAX_CACHE_ITEM_BYTES
        } else {
            max_item_bytes
        };
        let base_budget = max_bytes / NUM_CACHE_SHARDS;
        let remainder = max_bytes % NUM_CACHE_SHARDS;
        let shards = std::array::from_fn(|i| {
            let budget = base_budget + usize::from(i < remainder);
            CacheShard::new(budget)
        });
        Self {
            shards,
            max_bytes,
            max_item_bytes: effective_max_item_bytes,
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            entries: AtomicUsize::new(0),
            used_bytes: AtomicUsize::new(0),
        }
    }

    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    pub fn max_item_bytes(&self) -> usize {
        self.max_item_bytes
    }

    pub fn used_bytes(&self) -> usize {
        self.used_bytes.load(Ordering::Relaxed)
    }

    pub fn len(&self) -> usize {
        self.entries.load(Ordering::Relaxed)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    pub fn misses(&self) -> u64 {
        self.misses.load(Ordering::Relaxed)
    }

    pub fn evictions(&self) -> u64 {
        self.evictions.load(Ordering::Relaxed)
    }

    #[inline]
    fn exceeds_fast_limits(&self, scope_len: usize, id_len: usize, weight_bytes: usize) -> bool {
        if self.max_bytes == 0 {
            return true;
        }
        match checked_charged_bytes(scope_len, id_len, weight_bytes) {
            Some(charged) => charged > self.max_item_bytes,
            None => true,
        }
    }

    pub fn get(&self, key: &CacheKey) -> Option<CachedObject> {
        if self.max_bytes == 0 {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let shard = &self.shards[key.shard_index()];
        if shard.budget < ENTRY_OVERHEAD_BYTES {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let hit = {
            let mut guard = shard.inner.lock();
            guard.lru.get(key).map(|entry| entry.value.clone())
        };
        if hit.is_some() {
            self.hits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.misses.fetch_add(1, Ordering::Relaxed);
        }
        hit
    }

    pub fn insert(&self, key: CacheKey, value: CachedObject, weight_bytes: usize) {
        if self.max_bytes == 0 {
            return;
        }
        let (_, scope, id) = key.key_parts();
        let Some(charged_bytes) = checked_charged_bytes(scope.len(), id.len(), weight_bytes) else {
            return;
        };
        if charged_bytes > self.max_item_bytes {
            return;
        }
        let shard = &self.shards[key.shard_index()];
        if charged_bytes > shard.budget {
            return;
        }

        let mut guard = shard.inner.lock();
        let prev_used = guard.used_bytes;
        let prev_len = guard.lru.len();

        if let Some(prev) = guard.lru.pop(&key) {
            guard.used_bytes -= prev.charged_bytes;
        }

        let mut evicted_count: u64 = 0;
        while guard.used_bytes.saturating_add(charged_bytes) > shard.budget {
            let Some((_, evicted)) = guard.lru.pop_lru() else {
                break;
            };
            guard.used_bytes -= evicted.charged_bytes;
            evicted_count += 1;
        }

        guard.used_bytes += charged_bytes;
        guard.lru.put(
            key,
            CacheEntry {
                value,
                charged_bytes,
            },
        );

        // Commit net deltas while holding the shard mutex so concurrent mutations
        // on the same shard cannot reorder a subtraction ahead of an addition.
        apply_usize_delta(&self.used_bytes, prev_used, guard.used_bytes);
        apply_usize_delta(&self.entries, prev_len, guard.lru.len());
        if evicted_count > 0 {
            self.evictions.fetch_add(evicted_count, Ordering::Relaxed);
        }
    }

    pub fn get_blob(&self, project_id: &str, object_id: &[u8]) -> Option<(Bytes, [u8; 32])> {
        if self.max_bytes == 0 {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let key = CacheKey::Blob {
            project_id: project_id.to_string(),
            object_id: object_id.to_vec(),
        };
        match self.get(&key) {
            Some(CachedObject::Blob { bytes, sha256 }) => Some((bytes, sha256)),
            _ => None,
        }
    }

    pub fn put_blob(&self, project_id: &str, object_id: &[u8], bytes: Bytes, sha256: [u8; 32]) {
        let weight = bytes.len();
        if self.exceeds_fast_limits(project_id.len(), object_id.len(), weight) {
            return;
        }
        self.insert(
            CacheKey::Blob {
                project_id: project_id.to_string(),
                object_id: object_id.to_vec(),
            },
            CachedObject::Blob { bytes, sha256 },
            weight,
        );
    }

    pub fn get_symlink(&self, project_id: &str, object_id: &[u8]) -> Option<String> {
        if self.max_bytes == 0 {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let key = CacheKey::Symlink {
            project_id: project_id.to_string(),
            object_id: object_id.to_vec(),
        };
        match self.get(&key) {
            Some(CachedObject::Symlink(target)) => Some(target),
            _ => None,
        }
    }

    pub fn put_symlink(&self, project_id: &str, object_id: &[u8], target: String) {
        let weight = target.len();
        if self.exceeds_fast_limits(project_id.len(), object_id.len(), weight) {
            return;
        }
        self.insert(
            CacheKey::Symlink {
                project_id: project_id.to_string(),
                object_id: object_id.to_vec(),
            },
            CachedObject::Symlink(target),
            weight,
        );
    }

    pub fn get_tree_bytes(&self, project_id: &str, object_id: &[u8]) -> Option<Bytes> {
        if self.max_bytes == 0 {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let key = CacheKey::Tree {
            project_id: project_id.to_string(),
            object_id: object_id.to_vec(),
        };
        match self.get(&key) {
            Some(CachedObject::Tree(bytes)) => Some(bytes),
            _ => None,
        }
    }

    pub fn put_tree_bytes(&self, project_id: &str, object_id: &[u8], bytes: Bytes) {
        let weight = bytes.len();
        if self.exceeds_fast_limits(project_id.len(), object_id.len(), weight) {
            return;
        }
        self.insert(
            CacheKey::Tree {
                project_id: project_id.to_string(),
                object_id: object_id.to_vec(),
            },
            CachedObject::Tree(bytes),
            weight,
        );
    }

    pub fn get_commit_extras(
        &self,
        project_id: &str,
        object_id: &[u8],
    ) -> Option<Arc<CommitExtras>> {
        if self.max_bytes == 0 {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let key = CacheKey::Commit {
            project_id: project_id.to_string(),
            object_id: object_id.to_vec(),
        };
        match self.get(&key) {
            Some(CachedObject::Commit(extras)) => Some(extras),
            _ => None,
        }
    }

    pub fn put_commit_extras(
        &self,
        project_id: &str,
        object_id: &[u8],
        extras: Arc<CommitExtras>,
        weight_bytes: usize,
    ) {
        if self.exceeds_fast_limits(project_id.len(), object_id.len(), weight_bytes) {
            return;
        }
        self.insert(
            CacheKey::Commit {
                project_id: project_id.to_string(),
                object_id: object_id.to_vec(),
            },
            CachedObject::Commit(extras),
            weight_bytes,
        );
    }

    pub fn get_operation(&self, repo_id: &str, op_id: &[u8]) -> Option<ProtoOperation> {
        if self.max_bytes == 0 {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let key = CacheKey::Operation {
            repo_id: repo_id.to_string(),
            op_id: op_id.to_vec(),
        };
        match self.get(&key) {
            Some(CachedObject::Operation(op)) => Some(op),
            _ => None,
        }
    }

    pub fn put_operation(&self, repo_id: &str, op_id: &[u8], op: ProtoOperation) {
        if self.max_bytes == 0 {
            return;
        }
        let weight = op.encoded_len();
        if self.exceeds_fast_limits(repo_id.len(), op_id.len(), weight) {
            return;
        }
        self.insert(
            CacheKey::Operation {
                repo_id: repo_id.to_string(),
                op_id: op_id.to_vec(),
            },
            CachedObject::Operation(op),
            weight,
        );
    }

    pub fn get_view(&self, view_id: &[u8]) -> Option<ProtoView> {
        if self.max_bytes == 0 {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let key = CacheKey::View {
            view_id: view_id.to_vec(),
        };
        match self.get(&key) {
            Some(CachedObject::View(view)) => Some(view),
            _ => None,
        }
    }

    pub fn put_view(&self, view_id: &[u8], view: ProtoView) {
        if self.max_bytes == 0 {
            return;
        }
        let weight = view.encoded_len();
        if self.exceeds_fast_limits(0, view_id.len(), weight) {
            return;
        }
        self.insert(
            CacheKey::View {
                view_id: view_id.to_vec(),
            },
            CachedObject::View(view),
            weight,
        );
    }
}

#[cfg(test)]
mod tests {
    use jjserver_proto::commit_store::backend::Commit as ProtoCommit;

    use super::*;

    fn blob_ids_in_shard(project_id: &str, target_shard: usize, count: usize) -> Vec<Vec<u8>> {
        let mut out = Vec::with_capacity(count);
        for n in 0u32.. {
            let id = n.to_be_bytes().to_vec();
            let key = CacheKey::Blob {
                project_id: project_id.to_string(),
                object_id: id.clone(),
            };
            if key.shard_index() == target_shard {
                out.push(id);
                if out.len() == count {
                    return out;
                }
            }
        }
        unreachable!("u32 key space exhausted")
    }

    fn sum_shard_state(cache: &ObjectCache) -> (usize, usize) {
        let mut total_entries = 0usize;
        let mut total_used = 0usize;
        for shard in &cache.shards {
            let guard = shard.inner.lock();
            assert!(
                guard.used_bytes <= shard.budget,
                "shard used_bytes {} exceeded budget {}",
                guard.used_bytes,
                shard.budget
            );
            total_entries += guard.lru.len();
            total_used += guard.used_bytes;
        }
        (total_entries, total_used)
    }

    #[test]
    fn zero_budget_disables_caching() {
        let cache = ObjectCache::new(0);
        assert_eq!(cache.max_bytes(), 0);
        assert_eq!(cache.max_item_bytes(), DEFAULT_MAX_CACHE_ITEM_BYTES);
        assert!(cache.is_empty());
        assert_eq!(cache.used_bytes(), 0);

        let explicit = ObjectCache::with_max_item_bytes(0, 4096);
        assert_eq!(explicit.max_bytes(), 0);
        assert_eq!(explicit.max_item_bytes(), 4096);

        let fallback = ObjectCache::with_max_item_bytes(NUM_CACHE_SHARDS * 1024, 0);
        assert_eq!(fallback.max_item_bytes(), DEFAULT_MAX_CACHE_ITEM_BYTES);

        cache.put_blob("proj", b"b1", Bytes::from_static(b"data"), [1u8; 32]);
        cache.put_symlink("proj", b"s1", "/bin/sh".to_string());
        cache.put_tree_bytes("proj", b"t1", Bytes::from_static(b"tree"));
        cache.put_operation("repo", b"o1", ProtoOperation::default());
        cache.put_view(b"v1", ProtoView::default());
        cache.insert(
            CacheKey::View {
                view_id: b"v2".to_vec(),
            },
            CachedObject::View(ProtoView::default()),
            0,
        );

        assert_eq!(cache.len(), 0);
        assert!(cache.is_empty());
        assert_eq!(cache.used_bytes(), 0);
        assert_eq!(cache.evictions(), 0);

        assert!(cache.get_blob("proj", b"b1").is_none());
        assert!(cache.get_symlink("proj", b"s1").is_none());
        assert!(cache.get_tree_bytes("proj", b"t1").is_none());
        assert!(cache.get_commit_extras("proj", b"c1").is_none());
        assert!(cache.get_operation("repo", b"o1").is_none());
        assert!(cache.get_view(b"v1").is_none());
        assert!(cache
            .get(&CacheKey::View {
                view_id: b"v2".to_vec()
            })
            .is_none());

        assert_eq!(cache.hits(), 0);
        assert_eq!(cache.misses(), 7);
    }

    #[test]
    fn shard_budget_split_assigns_remainder_to_first_shards() {
        let total = NUM_CACHE_SHARDS * 1000 + 17;
        let cache = ObjectCache::new(total);
        for (i, shard) in cache.shards.iter().enumerate() {
            let expected = if i < 17 { 1001 } else { 1000 };
            assert_eq!(shard.budget, expected, "unexpected budget on shard {i}");
        }
        assert_eq!(cache.shards.iter().map(|s| s.budget).sum::<usize>(), total);

        let default_cache = ObjectCache::default();
        assert_eq!(default_cache.max_bytes(), DEFAULT_OBJECT_CACHE_MAX_BYTES);
        assert_eq!(default_cache.max_item_bytes(), DEFAULT_MAX_CACHE_ITEM_BYTES);
        assert!(default_cache
            .shards
            .iter()
            .all(|s| s.budget == DEFAULT_OBJECT_CACHE_MAX_BYTES / NUM_CACHE_SHARDS));

        let tiny = ObjectCache::new(17);
        assert_eq!(tiny.shards.iter().map(|s| s.budget).sum::<usize>(), 17);
        tiny.put_blob("p", b"id", Bytes::from_static(b"x"), [0u8; 32]);
        assert!(tiny.get_blob("p", b"id").is_none());
        assert_eq!(tiny.len(), 0);
        assert_eq!(tiny.misses(), 1);
    }

    #[test]
    fn fnv1a_shard_spread_and_framing() {
        let mut counts = [0usize; NUM_CACHE_SHARDS];
        for i in 0u32..2048 {
            let key = CacheKey::Blob {
                project_id: "proj-spread".to_string(),
                object_id: format!("oid-{i:04}").into_bytes(),
            };
            let idx = key.shard_index();
            assert_eq!(idx, key.shard_index(), "shard_index must be deterministic");
            counts[idx] += 1;
        }
        assert!(
            counts.iter().all(|&c| c > 0),
            "every shard must receive keys across 2048 sequential ids: {counts:?}"
        );

        // Separator byte distinguishes boundary shifts between scope and id.
        let k_ab_c = CacheKey::Blob {
            project_id: "ab".to_string(),
            object_id: b"c".to_vec(),
        };
        let k_a_bc = CacheKey::Blob {
            project_id: "a".to_string(),
            object_id: b"bc".to_vec(),
        };
        assert_ne!(k_ab_c.fnv1a_hash(), k_a_bc.fnv1a_hash());

        // Variant tag distinguishes different CacheKey kinds with identical scope/id.
        let blob = CacheKey::Blob {
            project_id: "p".to_string(),
            object_id: b"same".to_vec(),
        };
        let sym = CacheKey::Symlink {
            project_id: "p".to_string(),
            object_id: b"same".to_vec(),
        };
        let tree = CacheKey::Tree {
            project_id: "p".to_string(),
            object_id: b"same".to_vec(),
        };
        let commit = CacheKey::Commit {
            project_id: "p".to_string(),
            object_id: b"same".to_vec(),
        };
        let op = CacheKey::Operation {
            repo_id: "p".to_string(),
            op_id: b"same".to_vec(),
        };
        let view = CacheKey::View {
            view_id: b"same".to_vec(),
        };
        let hashes = [
            blob.fnv1a_hash(),
            sym.fnv1a_hash(),
            tree.fnv1a_hash(),
            commit.fnv1a_hash(),
            op.fnv1a_hash(),
            view.fnv1a_hash(),
        ];
        for (i, &hi) in hashes.iter().enumerate() {
            for (j, &hj) in hashes.iter().enumerate().skip(i + 1) {
                assert_ne!(hi, hj, "variant hashes must differ ({i} vs {j})");
            }
        }

        // Verify exact FNV-1a byte sequence: tag + scope + 0x00 + id.
        let mut expected = FNV_OFFSET_BASIS_64;
        for &b in b"\x01proj\x00id" {
            expected = (expected ^ u64::from(b)).wrapping_mul(FNV_PRIME_64);
        }
        let sample = CacheKey::Blob {
            project_id: "proj".to_string(),
            object_id: b"id".to_vec(),
        };
        assert_eq!(sample.fnv1a_hash(), expected);
    }

    #[test]
    fn oversized_items_bypass_without_evicting_existing_entries() {
        // Default 2 GiB cache: 32 MiB per shard, 16 MiB per-item cap.
        let cache = ObjectCache::new(DEFAULT_OBJECT_CACHE_MAX_BYTES);
        let ids = blob_ids_in_shard("proj", 5, 3);
        let hot = Bytes::from(vec![0x11u8; 1024]);
        cache.put_blob("proj", &ids[0], hot.clone(), [0x11u8; 32]);
        let hot_charged = ENTRY_OVERHEAD_BYTES + "proj".len() + ids[0].len() + hot.len();
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.used_bytes(), hot_charged);

        // Exact 16 MiB payload exceeds DEFAULT_MAX_CACHE_ITEM_BYTES once 256 B + key are added,
        // and >16 MiB payload exceeds directly; neither may evict `hot` in the same shard.
        let exact_16m = Bytes::from(vec![0x22u8; DEFAULT_MAX_CACHE_ITEM_BYTES]);
        cache.put_blob("proj", &ids[1], exact_16m, [0x22u8; 32]);
        let over_16m = Bytes::from(vec![0x33u8; DEFAULT_MAX_CACHE_ITEM_BYTES + 1]);
        cache.put_blob("proj", &ids[2], over_16m, [0x33u8; 32]);

        // Overflowing weight_bytes is also silently skipped.
        cache.insert(
            CacheKey::Blob {
                project_id: "proj".to_string(),
                object_id: ids[2].clone(),
            },
            CachedObject::Tree(Bytes::from_static(b"x")),
            usize::MAX,
        );

        assert_eq!(cache.len(), 1);
        assert_eq!(cache.used_bytes(), hot_charged);
        assert_eq!(cache.evictions(), 0);
        assert!(cache.get_blob("proj", &ids[1]).is_none());
        assert!(cache.get_blob("proj", &ids[2]).is_none());
        let (got, sha) = cache.get_blob("proj", &ids[0]).expect("hot blob preserved");
        assert_eq!(got.as_ptr(), hot.as_ptr());
        assert_eq!(sha, [0x11u8; 32]);

        // Under shard-budget limit (1024 B/shard, 16 MiB item cap), an entry exceeding
        // only shard.budget is skipped without evicting existing entries in that shard.
        let small =
            ObjectCache::with_max_item_bytes(NUM_CACHE_SHARDS * 1024, DEFAULT_MAX_CACHE_ITEM_BYTES);
        small.put_blob(
            "proj",
            &ids[0],
            Bytes::from(vec![0x44u8; 400]),
            [0x44u8; 32],
        );
        let expected_small = ENTRY_OVERHEAD_BYTES + 4 + 4 + 400;
        small.put_blob(
            "proj",
            &ids[1],
            Bytes::from(vec![0x55u8; 900]),
            [0x55u8; 32],
        );
        assert_eq!(small.len(), 1);
        assert_eq!(small.used_bytes(), expected_small);
        assert_eq!(small.evictions(), 0);
        assert!(small.get_blob("proj", &ids[0]).is_some());
        assert!(small.get_blob("proj", &ids[1]).is_none());

        // Exact max_item_bytes boundary: charged == max_item_bytes succeeds, +1 skips.
        let capped = ObjectCache::with_max_item_bytes(NUM_CACHE_SHARDS * 4096, 512);
        let exact_payload = 512 - ENTRY_OVERHEAD_BYTES - "proj".len() - ids[0].len();
        capped.put_blob(
            "proj",
            &ids[0],
            Bytes::from(vec![1u8; exact_payload]),
            [1u8; 32],
        );
        assert_eq!(capped.len(), 1);
        assert_eq!(capped.used_bytes(), 512);
        capped.put_blob(
            "proj",
            &ids[1],
            Bytes::from(vec![2u8; exact_payload + 1]),
            [2u8; 32],
        );
        assert_eq!(capped.len(), 1);
        assert_eq!(capped.used_bytes(), 512);
        assert_eq!(capped.evictions(), 0);
    }

    #[test]
    fn overhead_and_key_length_accounting_with_zero_copy_clones() {
        let cache = ObjectCache::new(NUM_CACHE_SHARDS * 4096);
        let mut expected_used = 0usize;

        let blob_bytes = Bytes::from(vec![0xAAu8; 5]);
        let blob_ptr = blob_bytes.as_ptr();
        cache.put_blob("proj-a", b"blob-id-1", blob_bytes, [7u8; 32]);
        expected_used += ENTRY_OVERHEAD_BYTES + 6 + 9 + 5;
        assert_eq!(cache.used_bytes(), expected_used);

        cache.put_symlink("proj-a", b"sym-1", "/usr/bin/env".to_string());
        expected_used += ENTRY_OVERHEAD_BYTES + 6 + 5 + 12;
        assert_eq!(cache.used_bytes(), expected_used);

        let tree_bytes = Bytes::from(vec![0xBBu8; 12]);
        let tree_ptr = tree_bytes.as_ptr();
        cache.put_tree_bytes("proj-b", b"tree-01", tree_bytes);
        expected_used += ENTRY_OVERHEAD_BYTES + 6 + 7 + 12;
        assert_eq!(cache.used_bytes(), expected_used);

        let extras = Arc::new(CommitExtras {
            project_id: "proj-c".to_string(),
            commit_id: b"commit-1".to_vec(),
            change_id: vec![0x01; 16],
            commit_proto: ProtoCommit::default(),
            author_repo_id: "repo-1".to_string(),
            actor_sub: None,
            actor_uid: None,
            created_at_unix_ms: 0,
        });
        cache.put_commit_extras("proj-c", b"commit-1", Arc::clone(&extras), 128);
        expected_used += ENTRY_OVERHEAD_BYTES + 6 + 8 + 128;
        assert_eq!(cache.used_bytes(), expected_used);

        let op = ProtoOperation {
            view_id: vec![0x42; 16],
            ..Default::default()
        };
        let op_len = op.encoded_len();
        assert!(op_len > 0);
        cache.put_operation("repo-xyz", b"op-1", op);
        expected_used += ENTRY_OVERHEAD_BYTES + 8 + 4 + op_len;
        assert_eq!(cache.used_bytes(), expected_used);

        let view = ProtoView {
            head_ids: vec![vec![0x99; 20]],
            ..Default::default()
        };
        let view_len = view.encoded_len();
        assert!(view_len > 0);
        cache.put_view(b"view-1234", view);
        expected_used += ENTRY_OVERHEAD_BYTES + 9 + view_len;
        assert_eq!(cache.used_bytes(), expected_used);
        assert_eq!(cache.len(), 6);

        // Zero-copy reference-counted returns for Bytes and Arc<CommitExtras>.
        let (got_blob, got_sha) = cache.get_blob("proj-a", b"blob-id-1").expect("blob hit");
        assert_eq!(got_blob.as_ptr(), blob_ptr);
        assert_eq!(got_sha, [7u8; 32]);
        let got_tree = cache
            .get_tree_bytes("proj-b", b"tree-01")
            .expect("tree hit");
        assert_eq!(got_tree.as_ptr(), tree_ptr);
        let got_commit = cache
            .get_commit_extras("proj-c", b"commit-1")
            .expect("commit hit");
        assert!(Arc::ptr_eq(&got_commit, &extras));
        assert_eq!(cache.hits(), 3);
        assert_eq!(cache.misses(), 0);
    }

    #[test]
    fn atomic_counters_on_replace_and_evict() {
        // Key overhead = 256 + "p".len() (1) + id.len() (4) = 261 bytes.
        const KEY_OVERHEAD: usize = ENTRY_OVERHEAD_BYTES + 1 + 4;
        const SHARD_BUDGET: usize = 900;

        let cache = ObjectCache::new(NUM_CACHE_SHARDS * SHARD_BUDGET);
        let ids = blob_ids_in_shard("p", 0, 5);

        // Fill shard 0 with 3 entries of 300 charged bytes each (payload 39 B).
        for id in &ids[0..3] {
            cache.put_blob(
                "p",
                id,
                Bytes::from(vec![1u8; 300 - KEY_OVERHEAD]),
                [1u8; 32],
            );
        }
        assert_eq!(cache.len(), 3);
        assert_eq!(cache.used_bytes(), 900);
        assert_eq!(cache.evictions(), 0);

        // Replace ids[1] with a smaller payload (280 charged): used_bytes shrinks, no eviction.
        cache.put_blob(
            "p",
            &ids[1],
            Bytes::from(vec![2u8; 280 - KEY_OVERHEAD]),
            [2u8; 32],
        );
        assert_eq!(cache.len(), 3);
        assert_eq!(cache.used_bytes(), 880);
        assert_eq!(cache.evictions(), 0);

        // Replace ids[1] with same charged size (280): all counters unchanged.
        cache.put_blob(
            "p",
            &ids[1],
            Bytes::from(vec![3u8; 280 - KEY_OVERHEAD]),
            [3u8; 32],
        );
        assert_eq!(cache.len(), 3);
        assert_eq!(cache.used_bytes(), 880);
        assert_eq!(cache.evictions(), 0);

        // LRU order is now [ids[0], ids[2], ids[1]]. Replace ids[1] with 500 charged bytes:
        // 300 + 300 + 500 = 1100 > 900 -> evicts LRU ids[0] (300), leaving ids[2] (300) + ids[1]
        // (500).
        cache.put_blob(
            "p",
            &ids[1],
            Bytes::from(vec![4u8; 500 - KEY_OVERHEAD]),
            [4u8; 32],
        );
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.used_bytes(), 800);
        assert_eq!(cache.evictions(), 1);
        assert!(cache.get_blob("p", &ids[0]).is_none());
        assert_eq!(cache.misses(), 1);

        // Promote ids[2] via hit so ids[1] becomes LRU.
        assert!(cache.get_blob("p", &ids[2]).is_some());
        assert_eq!(cache.hits(), 1);

        // Insert ids[3] (500 charged) -> evicts ids[1] (500), net byte delta 0, len stays 2.
        cache.put_blob(
            "p",
            &ids[3],
            Bytes::from(vec![5u8; 500 - KEY_OVERHEAD]),
            [5u8; 32],
        );
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.used_bytes(), 800);
        assert_eq!(cache.evictions(), 2);
        assert!(cache.get_blob("p", &ids[1]).is_none());
        assert!(cache.get_blob("p", &ids[2]).is_some());
        assert!(cache.get_blob("p", &ids[3]).is_some());
        assert_eq!(cache.misses(), 2);
        assert_eq!(cache.hits(), 3);

        // Insert ids[4] equal to full shard budget (900 charged) -> evicts both ids[2] and ids[3].
        cache.put_blob(
            "p",
            &ids[4],
            Bytes::from(vec![6u8; 900 - KEY_OVERHEAD]),
            [6u8; 32],
        );
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.used_bytes(), 900);
        assert_eq!(cache.evictions(), 4);

        assert_eq!(sum_shard_state(&cache), (cache.len(), cache.used_bytes()));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn concurrent_64_task_read_write_contention() {
        const TASKS: usize = 64;
        const ITERS: usize = 250;
        const SHARD_BUDGET: usize = 4096;

        let cache = Arc::new(ObjectCache::new(NUM_CACHE_SHARDS * SHARD_BUDGET));
        let barrier = Arc::new(tokio::sync::Barrier::new(TASKS));
        let mut handles = Vec::with_capacity(TASKS);

        for task_id in 0..TASKS {
            let cache = Arc::clone(&cache);
            let barrier = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                let mut local_gets = 0u64;
                for step in 0..ITERS {
                    // Shared key pool of 256 keys forces both cross-shard parallelism and
                    // same-key replacement/eviction contention under the 4 KiB/shard cap.
                    let key_num = ((task_id * 13 + step * 7) % 256) as u32;
                    let oid = key_num.to_be_bytes();
                    let payload_len = match (task_id + step) % 5 {
                        0 => 128,
                        1 => 512,
                        2 => 1024,
                        3 => 1536,
                        // Periodically attempt an item larger than SHARD_BUDGET (skipped).
                        _ => SHARD_BUDGET + 64,
                    };
                    let fill = ((task_id + step) & 0xff) as u8;
                    cache.put_blob(
                        "proj-conc",
                        &oid,
                        Bytes::from(vec![fill; payload_len]),
                        [fill; 32],
                    );

                    let _ = cache.get_blob("proj-conc", &oid);
                    local_gets += 1;
                    let read_num = ((task_id * 17 + step * 3) % 256) as u32;
                    let _ = cache.get_blob("proj-conc", &read_num.to_be_bytes());
                    local_gets += 1;

                    let used = cache.used_bytes();
                    assert!(
                        used <= cache.max_bytes(),
                        "lock-free used_bytes {used} exceeded max_bytes {}",
                        cache.max_bytes()
                    );
                    let _ = (cache.len(), cache.hits(), cache.misses(), cache.evictions());
                }
                local_gets
            }));
        }

        let mut total_gets = 0u64;
        for handle in handles {
            total_gets += handle.await.expect("cache contention task must not panic");
        }

        let (sum_entries, sum_used) = sum_shard_state(&cache);
        assert_eq!(cache.len(), sum_entries);
        assert_eq!(cache.used_bytes(), sum_used);
        assert!(cache.used_bytes() <= cache.max_bytes());
        assert_eq!(cache.hits() + cache.misses(), total_gets);
        assert!(
            cache.hits() > 0,
            "expected cache hits during concurrent workload"
        );
        assert!(
            cache.evictions() > 0,
            "expected evictions during 4 KiB/shard workload"
        );
    }
}
