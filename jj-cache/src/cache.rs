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

use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Write as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::SystemTime;

use bytes::Bytes;
use lru::LruCache;
use parking_lot::Mutex;
use sha2::{Digest as _, Sha256};

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum CacheKind {
    Blob,
    Tree,
}

impl CacheKind {
    fn dir_name(self) -> &'static str {
        match self {
            Self::Blob => "blobs",
            Self::Tree => "trees",
        }
    }
}

/// Strictly project-scoped content-addressed cache key.
///
/// Keying every entry by `(kind, project_id, object_id)` guarantees by construction that
/// knowing an object hash from Project A can never match a cached object under Project B.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CacheKey {
    pub kind: CacheKind,
    pub project_id: String,
    pub object_id: String,
}

impl CacheKey {
    pub fn blob(project_id: impl Into<String>, object_id: impl Into<String>) -> Self {
        Self { kind: CacheKind::Blob, project_id: project_id.into(), object_id: object_id.into() }
    }

    pub fn tree(project_id: impl Into<String>, tree_id: impl Into<String>) -> Self {
        Self { kind: CacheKind::Tree, project_id: project_id.into(), object_id: tree_id.into() }
    }

    fn disk_key(&self) -> DiskKey {
        DiskKey {
            kind: self.kind,
            project_hash: project_id_hash_hex(&self.project_id),
            object_id: self.object_id.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct DiskKey {
    kind: CacheKind,
    project_hash: String,
    object_id: String,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum CacheTier {
    Memory,
    Disk,
}

fn project_id_hash_hex(project_id: &str) -> String {
    hex::encode(Sha256::digest(project_id.as_bytes()))
}

fn is_valid_hex_oid(oid: &str) -> bool {
    (oid.len() == 40 || oid.len() == 64)
        && oid.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

struct MemEntry {
    bytes: Bytes,
    weight_bytes: usize,
}

struct MemCacheInner {
    lru: LruCache<CacheKey, MemEntry>,
    used_bytes: usize,
    evictions: u64,
}

struct DiskEntry {
    path: PathBuf,
    size_bytes: u64,
}

struct DiskCacheInner {
    lru: LruCache<DiskKey, DiskEntry>,
    used_bytes: u64,
    evictions: u64,
}

/// Bounded two-tier immutable object cache:
/// - Tier 1: Byte-weighted in-memory LRU (`mem_max_bytes`).
/// - Tier 2: Bounded local-disk content-addressed sharded cache (`disk_max_bytes`) under
///   `<disk_dir>/{blobs,trees}/{sha256(project_id)}/{aa}/{bb}/{object_id}` using atomic temp-file +
///   `sync_all` + `rename` writes and LRU eviction.
pub struct TwoTierCache {
    mem_max_bytes: usize,
    mem: Mutex<MemCacheInner>,
    disk_dir: PathBuf,
    disk_max_bytes: u64,
    disk: Arc<Mutex<DiskCacheInner>>,
}

impl TwoTierCache {
    pub fn open(
        mem_max_bytes: usize,
        disk_dir: impl Into<PathBuf>,
        disk_max_bytes: u64,
    ) -> std::io::Result<Self> {
        let disk_dir = disk_dir.into();
        fs::create_dir_all(disk_dir.join("blobs"))?;
        fs::create_dir_all(disk_dir.join("trees"))?;

        let mut disk_inner =
            DiskCacheInner { lru: LruCache::unbounded(), used_bytes: 0, evictions: 0 };

        // Scan existing disk cache files (oldest mtime first) so restarts retain warm Tier-2 state
        // while enforcing `disk_max_bytes` immediately.
        let mut discovered: Vec<(SystemTime, DiskKey, DiskEntry)> = Vec::new();
        for kind in [CacheKind::Blob, CacheKind::Tree] {
            let kind_root = disk_dir.join(kind.dir_name());
            collect_existing_disk_entries(kind, &kind_root, &mut discovered);
        }
        discovered.sort_by_key(|(mtime, _, _)| *mtime);

        for (_, key, entry) in discovered {
            disk_inner.used_bytes = disk_inner.used_bytes.saturating_add(entry.size_bytes);
            disk_inner.lru.put(key, entry);
        }
        evict_disk_to_cap(&mut disk_inner, disk_max_bytes);

        Ok(Self {
            mem_max_bytes,
            mem: Mutex::new(MemCacheInner {
                lru: LruCache::unbounded(),
                used_bytes: 0,
                evictions: 0,
            }),
            disk_dir,
            disk_max_bytes,
            disk: Arc::new(Mutex::new(disk_inner)),
        })
    }

    pub fn disk_dir(&self) -> &Path {
        &self.disk_dir
    }

    pub fn mem_used_bytes(&self) -> u64 {
        self.mem.lock().used_bytes as u64
    }

    pub fn mem_evictions(&self) -> u64 {
        self.mem.lock().evictions
    }

    pub fn disk_used_bytes(&self) -> u64 {
        self.disk.lock().used_bytes
    }

    pub fn disk_evictions(&self) -> u64 {
        self.disk.lock().evictions
    }

    pub fn object_disk_path(&self, key: &CacheKey) -> Option<PathBuf> {
        if !is_valid_hex_oid(&key.object_id) {
            return None;
        }
        let dk = key.disk_key();
        Some(self.disk_path_for_disk_key(&dk))
    }

    fn disk_path_for_disk_key(&self, dk: &DiskKey) -> PathBuf {
        let aa = &dk.object_id[0..2];
        let bb = &dk.object_id[2..4];
        self.disk_dir
            .join(dk.kind.dir_name())
            .join(&dk.project_hash)
            .join(aa)
            .join(bb)
            .join(&dk.object_id)
    }

    fn mem_get(&self, key: &CacheKey) -> Option<Bytes> {
        let mut guard = self.mem.lock();
        guard.lru.get(key).map(|e| e.bytes.clone())
    }

    fn mem_put(&self, key: CacheKey, bytes: Bytes) {
        let weight = bytes.len();
        if self.mem_max_bytes == 0 || weight > self.mem_max_bytes {
            return;
        }
        let mut guard = self.mem.lock();
        if let Some(prev) = guard.lru.pop(&key) {
            guard.used_bytes = guard.used_bytes.saturating_sub(prev.weight_bytes);
        }
        while !guard.lru.is_empty() && guard.used_bytes.saturating_add(weight) > self.mem_max_bytes
        {
            if let Some((_, evicted)) = guard.lru.pop_lru() {
                guard.used_bytes = guard.used_bytes.saturating_sub(evicted.weight_bytes);
                guard.evictions += 1;
            } else {
                break;
            }
        }
        guard.used_bytes = guard.used_bytes.saturating_add(weight);
        guard.lru.put(key, MemEntry { bytes, weight_bytes: weight });
    }

    /// Looks up `key` in Tier 1 (memory LRU) and falls back to Tier 2 (local disk),
    /// promoting disk hits back into Tier 1.
    pub async fn get(&self, key: &CacheKey) -> std::io::Result<Option<(Bytes, CacheTier)>> {
        if let Some(bytes) = self.mem_get(key) {
            return Ok(Some((bytes, CacheTier::Memory)));
        }

        if self.disk_max_bytes == 0 || !is_valid_hex_oid(&key.object_id) {
            return Ok(None);
        }

        let dk = key.disk_key();
        let disk_path = {
            let mut guard = self.disk.lock();
            guard.lru.get(&dk).map(|e| e.path.clone())
        };
        let Some(path) = disk_path else {
            return Ok(None);
        };

        let read_res = tokio::task::spawn_blocking(move || fs::read(&path))
            .await
            .map_err(|e| std::io::Error::other(format!("disk cache read join error: {e}")))?;

        match read_res {
            Ok(raw) => {
                let bytes = Bytes::from(raw);
                self.mem_put(key.clone(), bytes.clone());
                Ok(Some((bytes, CacheTier::Disk)))
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {
                // File vanished externally; prune stale index entry.
                let mut guard = self.disk.lock();
                if let Some(removed) = guard.lru.pop(&dk) {
                    guard.used_bytes = guard.used_bytes.saturating_sub(removed.size_bytes);
                }
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    /// Inserts `bytes` into Tier 1 (if within `mem_max_bytes`) and atomically persists
    /// into Tier 2 (if within `disk_max_bytes`), evicting LRU entries as needed.
    pub async fn put(&self, key: CacheKey, bytes: Bytes) -> std::io::Result<()> {
        self.mem_put(key.clone(), bytes.clone());

        let size_bytes = bytes.len() as u64;
        if self.disk_max_bytes == 0
            || size_bytes > self.disk_max_bytes
            || !is_valid_hex_oid(&key.object_id)
        {
            return Ok(());
        }

        let dk = key.disk_key();
        let final_path = self.disk_path_for_disk_key(&dk);
        let path_for_write = final_path.clone();
        let bytes_for_write = bytes.clone();

        tokio::task::spawn_blocking(move || write_atomic_file(&path_for_write, &bytes_for_write))
            .await
            .map_err(|e| std::io::Error::other(format!("disk cache write join error: {e}")))??;

        let to_remove = {
            let mut guard = self.disk.lock();
            if let Some(prev) = guard.lru.pop(&dk) {
                guard.used_bytes = guard.used_bytes.saturating_sub(prev.size_bytes);
            }
            guard.used_bytes = guard.used_bytes.saturating_add(size_bytes);
            guard.lru.put(dk, DiskEntry { path: final_path, size_bytes });
            collect_evicted_paths(&mut guard, self.disk_max_bytes)
        };

        if !to_remove.is_empty() {
            let _ = tokio::task::spawn_blocking(move || {
                for path in to_remove {
                    let _ = fs::remove_file(path);
                }
            })
            .await;
        }
        Ok(())
    }
}

fn write_atomic_file(final_path: &Path, content: &[u8]) -> std::io::Result<()> {
    if let Ok(meta) = fs::metadata(final_path) {
        if meta.is_file() && meta.len() == content.len() as u64 {
            return Ok(());
        }
    }

    let parent = final_path.parent().ok_or_else(|| {
        std::io::Error::new(ErrorKind::InvalidInput, "disk cache path has no parent")
    })?;
    fs::create_dir_all(parent)?;

    let file_name = final_path.file_name().and_then(|n| n.to_str()).unwrap_or("obj");
    let pid = std::process::id();

    let (mut tmp_file, tmp_path) = loop {
        let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let nonce: u64 = rand::random();
        let candidate = parent.join(format!(".{file_name}.tmp.{pid}.{seq}.{nonce:016x}"));
        match OpenOptions::new().write(true).create_new(true).open(&candidate) {
            Ok(f) => break (f, candidate),
            Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    };

    let write_res = (|| -> std::io::Result<()> {
        tmp_file.write_all(content)?;
        tmp_file.sync_all()?;
        Ok(())
    })();
    drop(tmp_file);

    if let Err(e) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(e);
    }
    if let Err(e) = fs::rename(&tmp_path, final_path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(e);
    }
    if let Ok(dir) = File::open(parent) {
        let _ = dir.sync_all();
    }
    Ok(())
}

fn collect_evicted_paths(guard: &mut DiskCacheInner, max_bytes: u64) -> Vec<PathBuf> {
    let mut evicted = Vec::new();
    while !guard.lru.is_empty() && guard.used_bytes > max_bytes {
        if let Some((_, entry)) = guard.lru.pop_lru() {
            guard.used_bytes = guard.used_bytes.saturating_sub(entry.size_bytes);
            guard.evictions += 1;
            evicted.push(entry.path);
        } else {
            break;
        }
    }
    evicted
}

fn evict_disk_to_cap(guard: &mut DiskCacheInner, max_bytes: u64) {
    for path in collect_evicted_paths(guard, max_bytes) {
        let _ = fs::remove_file(path);
    }
}

fn collect_existing_disk_entries(
    kind: CacheKind,
    kind_root: &Path,
    out: &mut Vec<(SystemTime, DiskKey, DiskEntry)>,
) {
    let Ok(proj_dirs) = fs::read_dir(kind_root) else {
        return;
    };
    for proj_entry in proj_dirs.flatten() {
        let proj_path = proj_entry.path();
        if !proj_path.is_dir() {
            continue;
        }
        let Some(proj_hash) = proj_entry.file_name().to_str().map(ToString::to_string) else {
            continue;
        };
        let Ok(aa_dirs) = fs::read_dir(&proj_path) else {
            continue;
        };
        for aa_entry in aa_dirs.flatten() {
            let aa_path = aa_entry.path();
            if !aa_path.is_dir() {
                continue;
            }
            let Ok(bb_dirs) = fs::read_dir(&aa_path) else {
                continue;
            };
            for bb_entry in bb_dirs.flatten() {
                let bb_path = bb_entry.path();
                if !bb_path.is_dir() {
                    continue;
                }
                let Ok(files) = fs::read_dir(&bb_path) else {
                    continue;
                };
                for file_entry in files.flatten() {
                    let path = file_entry.path();
                    let name = file_entry.file_name();
                    let Some(name_str) = name.to_str() else {
                        continue;
                    };
                    if name_str.contains(".tmp.") {
                        let _ = fs::remove_file(&path);
                        continue;
                    }
                    if !is_valid_hex_oid(name_str) {
                        continue;
                    }
                    let Ok(meta) = file_entry.metadata() else {
                        continue;
                    };
                    if !meta.is_file() {
                        continue;
                    }
                    let mtime = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
                    out.push((
                        mtime,
                        DiskKey {
                            kind,
                            project_hash: proj_hash.clone(),
                            object_id: name_str.to_string(),
                        },
                        DiskEntry { path, size_bytes: meta.len() },
                    ));
                }
            }
        }
    }
}
