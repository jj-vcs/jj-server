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

//! Zero-copy lazy read-only base tree/blob cache + local writable upper overlay with
//! copy-on-write, whiteouts, opaque directories, and atomic `swap-base`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ffi::CString;
use std::fs::{self, File, OpenOptions};
use std::io;
use std::num::NonZeroUsize;
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use jjserver_proto::jjserver::v1::{ChangeEntry, ChangeKind, TreeEntry, TreeEntryKind};
use lru::LruCache;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::fuse_proto::{
    encode_notify_inval_entry, encode_notify_inval_inode, mode_to_dtype, FuseAttr, FATTR_SIZE,
    FUSE_ROOT_ID, RENAME_NOREPLACE,
};
use crate::ignore::IgnoreFilter;
use crate::journal::WriteJournal;
use crate::rpc::VfsRemoteClient;
use crate::userns::UserNsIdentity;

pub const EMPTY_TREE_SHA1_HEX: &str = "4b825dc642cb6eb9a060e54bf8d69288fbee4904";
pub const EMPTY_TREE_SHA256_HEX: &str =
    "6ef19b41225c5369f1c104d45d8d85efa9b057b53b14b4b9b939dd74decc5321";

#[inline]
pub(crate) fn is_empty_tree_hex(norm: &str) -> bool {
    norm == EMPTY_TREE_SHA1_HEX || norm == EMPTY_TREE_SHA256_HEX
}

/// Entry kind returned by `{"op":"snapshot_dirty"}` for `jj` client working copy snapshots.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DirtyEntryKind {
    File,
    Executable,
    Symlink,
    Delete,
}

/// Wire-level dirty entry returned by `ControlRequest::SnapshotDirty`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WireDirtyEntry {
    pub path: String,
    pub kind: DirtyEntryKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upper_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executable: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_b64: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub symlink_target: Option<String>,
}

/// Consistent snapshot of base tree identity and non-`.jj` dirty overlay entries.
#[derive(Debug, Clone)]
pub struct DirtySnapshot {
    pub base_tree_id: String,
    pub base_commit_id: String,
    pub base_generation: u64,
    pub dirty_entries: Vec<WireDirtyEntry>,
}

/// Checks whether `path` exists in `upper_dir` WITHOUT following symlinks (so dangling or
/// base-target symlinks in `upper_dir` are properly detected).
#[inline]
pub(crate) fn path_exists_nofollow(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok()
}

/// Checks whether `path` is a directory WITHOUT following symlinks.
#[inline]
pub(crate) fn path_is_dir_nofollow(path: &Path) -> bool {
    fs::symlink_metadata(path).map(|m| m.is_dir()).unwrap_or(false)
}

#[derive(Debug, Clone)]
pub struct BaseEntry {
    pub name: String,
    pub kind: TreeEntryKind,
    pub object_id: String,
    pub size_bytes: u64,
    pub executable: bool,
    pub symlink_target: String,
}

impl From<TreeEntry> for BaseEntry {
    fn from(e: TreeEntry) -> Self {
        let kind = TreeEntryKind::try_from(e.kind).unwrap_or(TreeEntryKind::Unspecified);
        Self {
            name: e.name,
            kind,
            object_id: e.object_id,
            size_bytes: e.size_bytes,
            executable: e.executable || kind == TreeEntryKind::Executable,
            symlink_target: e.symlink_target,
        }
    }
}

pub(crate) fn normalize_overlay_rel_path(raw: &str) -> Result<String> {
    let trimmed = raw.trim().trim_matches('/');
    if trimmed.is_empty() || trimmed.contains('\0') {
        anyhow::bail!("invalid conflict overlay path {raw:?}");
    }
    for seg in trimmed.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." {
            anyhow::bail!("invalid conflict overlay path segment in {raw:?}");
        }
    }
    Ok(trimmed.to_string())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConflictOverlayKind {
    File { data: Arc<Vec<u8>>, executable: bool },
    Symlink { target: String },
    Delete,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConflictOverlayEntry {
    pub path: String,
    pub kind: ConflictOverlayKind,
}

impl ConflictOverlayEntry {
    /// Converts a server `ChangeEntry` (for example from `Workspaces::Checkout`) into a read-only
    /// conflict overlay entry.
    pub fn from_change_entry(entry: &ChangeEntry) -> Result<Self> {
        let path = normalize_overlay_rel_path(&entry.path)?;
        let kind_enum = ChangeKind::try_from(entry.kind).unwrap_or(ChangeKind::Unspecified);
        let kind = match kind_enum {
            ChangeKind::Delete => ConflictOverlayKind::Delete,
            ChangeKind::Symlink => {
                ConflictOverlayKind::Symlink { target: entry.symlink_target.clone() }
            }
            ChangeKind::Executable => ConflictOverlayKind::File {
                data: Arc::new(entry.content.clone()),
                executable: true,
            },
            ChangeKind::File | ChangeKind::Unspecified => ConflictOverlayKind::File {
                data: Arc::new(entry.content.clone()),
                executable: entry.executable,
            },
        };
        Ok(Self { path, kind })
    }
}

#[derive(Debug, Clone)]
enum ConflictLookup {
    Entry(ConflictOverlayKind),
    VirtualDir,
    HiddenByAncestor,
    PassThrough,
}

#[derive(Debug, Default)]
struct ConflictOverlayState {
    entries: BTreeMap<String, ConflictOverlayKind>,
    dir_children: HashMap<String, BTreeMap<String, u32>>,
    virtual_dirs: HashSet<String>,
}

impl ConflictOverlayState {
    fn from_entries(entries: Vec<ConflictOverlayEntry>) -> Self {
        if entries.is_empty() {
            return Self::default();
        }
        let mut map: BTreeMap<String, ConflictOverlayKind> = BTreeMap::new();
        for entry in entries {
            let norm = entry.path.trim().trim_matches('/');
            if norm.is_empty() {
                continue;
            }
            let desc_prefix = format!("{norm}/");
            map.retain(|k, _| !k.starts_with(&desc_prefix));
            if !matches!(entry.kind, ConflictOverlayKind::Delete) {
                let mut cur = norm;
                while let Some((anc, _)) = cur.rsplit_once('/') {
                    map.remove(anc);
                    cur = anc;
                }
            }
            map.insert(norm.to_string(), entry.kind);
        }

        let mut dir_children: HashMap<String, BTreeMap<String, u32>> = HashMap::new();
        let mut virtual_dirs: HashSet<String> = HashSet::new();
        for (rel, kind) in &map {
            let dtype = match kind {
                ConflictOverlayKind::File { .. } => libc::DT_REG as u32,
                ConflictOverlayKind::Symlink { .. } => libc::DT_LNK as u32,
                ConflictOverlayKind::Delete => continue,
            };
            let (parent, name) = match rel.rsplit_once('/') {
                Some((p, n)) => (p, n),
                None => ("", rel.as_str()),
            };
            dir_children.entry(parent.to_string()).or_default().insert(name.to_string(), dtype);
            let mut cur = parent;
            while !cur.is_empty() {
                virtual_dirs.insert(cur.to_string());
                let (anc_parent, anc_name) = match cur.rsplit_once('/') {
                    Some((p, n)) => (p, n),
                    None => ("", cur),
                };
                dir_children
                    .entry(anc_parent.to_string())
                    .or_default()
                    .insert(anc_name.to_string(), libc::DT_DIR as u32);
                cur = anc_parent;
            }
        }
        Self { entries: map, dir_children, virtual_dirs }
    }

    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    fn lookup(&self, norm: &str) -> ConflictLookup {
        if self.entries.is_empty() || norm.is_empty() {
            return ConflictLookup::PassThrough;
        }
        let mut cur = norm;
        while let Some((parent, _)) = cur.rsplit_once('/') {
            if self.entries.contains_key(parent) {
                return ConflictLookup::HiddenByAncestor;
            }
            cur = parent;
        }
        if let Some(kind) = self.entries.get(norm) {
            return ConflictLookup::Entry(kind.clone());
        }
        if self.virtual_dirs.contains(norm) {
            return ConflictLookup::VirtualDir;
        }
        ConflictLookup::PassThrough
    }
}

#[derive(Debug, Clone)]
pub enum ResolvedNode {
    Upper { full_path: PathBuf, meta: fs::Metadata },
    ConflictFile { size_bytes: u64, executable: bool },
    ConflictSymlink { target: String },
    ConflictDir,
    BaseRoot,
    Base(BaseEntry),
}

#[derive(Debug, Clone)]
pub struct DirItem {
    pub ino: u64,
    pub dtype: u32,
    pub name: String,
    pub attr: Option<FuseAttr>,
    pub base_tree_id: Option<String>,
}

pub enum OpenFileHandle {
    Upper { file: File, rel_path: String, writable: bool, mutated: AtomicBool },
    BaseReadOnly { data: Arc<Vec<u8>>, rel_path: String, base_generation: u64 },
}

#[derive(Debug, Serialize, Deserialize, Default)]
struct OverlayPersistedMeta {
    whiteouts: Vec<String>,
    opaque_dirs: Vec<String>,
    #[serde(default)]
    deleted_leaves: Vec<String>,
}

struct BlobCacheInner {
    lru: LruCache<String, Arc<Vec<u8>>>,
    cur_bytes: usize,
    max_bytes: usize,
    in_flight: HashMap<String, Arc<Notify>>,
    hits: u64,
    misses: u64,
}

struct TreeCacheInner {
    /// Content-addressed map: `tree_id_hex -> sorted children by name`.
    trees: HashMap<String, Arc<BTreeMap<String, BaseEntry>>>,
    in_flight: HashMap<String, Arc<Notify>>,
    hits: u64,
    misses: u64,
}

const MAX_TRACKED_NEGATIVE_ENTRIES: usize = 4096;
const MAX_KEEP_CACHE_INODES: usize = 65_536;
const MAX_OPENDIR_PREFETCH_TREES: usize = 16;

struct NegativeCache {
    generation: u64,
    entries: HashMap<(u64, String), Instant>,
}

struct KeepCacheState {
    generation: u64,
    inodes: HashSet<u64>,
}

struct InodeTable {
    next_id: u64,
    base_generation: u64,
    id_to_path: HashMap<u64, String>,
    path_to_id: HashMap<String, u64>,
    id_to_base_tree: HashMap<u64, String>,
}

impl InodeTable {
    fn new(root_tree_id: String) -> Self {
        let mut id_to_path = HashMap::new();
        let mut path_to_id = HashMap::new();
        let mut id_to_base_tree = HashMap::new();
        id_to_path.insert(FUSE_ROOT_ID, String::new());
        path_to_id.insert(String::new(), FUSE_ROOT_ID);
        id_to_base_tree.insert(FUSE_ROOT_ID, root_tree_id);
        Self {
            next_id: FUSE_ROOT_ID + 1,
            base_generation: 1,
            id_to_path,
            path_to_id,
            id_to_base_tree,
        }
    }

    fn set_base_tree(&mut self, id: u64, expected_gen: u64, tree_id: String) {
        if self.base_generation == expected_gen {
            self.id_to_base_tree.insert(id, tree_id);
        }
    }

    fn get_base_tree(&self, id: u64, expected_gen: u64) -> Option<String> {
        if self.base_generation != expected_gen {
            return None;
        }
        self.id_to_base_tree.get(&id).cloned()
    }

    fn clear_base_trees(&mut self, new_gen: u64, root_tree_id: String) {
        self.base_generation = new_gen;
        self.id_to_base_tree.clear();
        self.id_to_base_tree.insert(FUSE_ROOT_ID, root_tree_id);
    }

    fn intern(&mut self, rel_path: &str) -> u64 {
        let norm = rel_path.trim_matches('/');
        if let Some(&id) = self.path_to_id.get(norm) {
            return id;
        }
        let id = self.next_id;
        self.next_id += 1;
        let owned = norm.to_string();
        self.id_to_path.insert(id, owned.clone());
        self.path_to_id.insert(owned, id);
        id
    }

    fn get_path(&self, nodeid: u64) -> Option<String> {
        self.id_to_path.get(&nodeid).cloned()
    }

    fn get_id(&self, rel_path: &str) -> Option<u64> {
        self.path_to_id.get(rel_path.trim_matches('/')).copied()
    }

    fn rename_prefix(&mut self, old_rel: &str, new_rel: &str) {
        let old_norm = old_rel.trim_matches('/').to_string();
        let new_norm = new_rel.trim_matches('/').to_string();
        let prefix = format!("{old_norm}/");

        // Remove any displaced destination path from path_to_id so old_rel takes over cleanly.
        if let Some(existing_dest) = self.path_to_id.remove(&new_norm) {
            self.id_to_path.remove(&existing_dest);
            self.id_to_base_tree.remove(&existing_dest);
        }

        let updates: Vec<(u64, String, String)> = self
            .id_to_path
            .iter()
            .filter_map(|(&id, p)| {
                if id == FUSE_ROOT_ID {
                    return None;
                }
                if p == &old_norm {
                    Some((id, p.clone(), new_norm.clone()))
                } else if let Some(rest) = p.strip_prefix(&prefix) {
                    Some((id, p.clone(), format!("{new_norm}/{rest}")))
                } else {
                    None
                }
            })
            .collect();

        for (id, old_p, new_p) in updates {
            self.path_to_id.remove(&old_p);
            self.id_to_base_tree.remove(&id);
            self.id_to_path.insert(id, new_p.clone());
            if let Some(displaced) = self.path_to_id.insert(new_p, id) {
                if displaced != id {
                    self.id_to_path.remove(&displaced);
                    self.id_to_base_tree.remove(&displaced);
                }
            }
        }
    }

    fn snapshot_invalidation_targets(&self) -> Vec<(u64, String)> {
        self.id_to_path
            .iter()
            .filter(|(&id, _)| id != FUSE_ROOT_ID)
            .map(|(&id, p)| (id, p.clone()))
            .collect()
    }
}

struct OverlayBase {
    tree_id: String,
    commit_id: String,
    generation: u64,
    conflicts: ConflictOverlayState,
}

struct OverlayMutationState {
    whiteouts: HashSet<String>,
    opaque_dirs: HashSet<String>,
    deleted_leaves: HashSet<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct OverlayStatsSnapshot {
    pub base_tree_id: String,
    pub base_commit_id: String,
    pub base_generation: u64,
    pub tree_cache_hits: u64,
    pub tree_cache_misses: u64,
    pub blob_cache_hits: u64,
    pub blob_cache_misses: u64,
    pub blob_cache_bytes: usize,
    pub upper_writes: u64,
    pub whiteout_count: usize,
    pub opaque_dir_count: usize,
    pub conflict_overlay_count: usize,
}

pub struct VfsOverlay {
    project_id: String,
    upper_dir: PathBuf,
    blob_disk_dir: PathBuf,
    meta_path: PathBuf,
    identity: UserNsIdentity,
    mount_time_sec: u64,
    ttl_sec: u64,
    remote: VfsRemoteClient,
    journal: Arc<WriteJournal>,
    ignore: Arc<IgnoreFilter>,
    base: Mutex<OverlayBase>,
    muts: Mutex<OverlayMutationState>,
    inodes: Mutex<InodeTable>,
    upper_paths: Mutex<HashSet<String>>,
    negative_entries: Mutex<NegativeCache>,
    keep_cache_inodes: Mutex<KeepCacheState>,
    tree_cache: Mutex<TreeCacheInner>,
    blob_cache: Mutex<BlobCacheInner>,
    next_fh: AtomicU64,
    fhs: Mutex<HashMap<u64, Arc<OpenFileHandle>>>,
    next_dh: AtomicU64,
    dhs: Mutex<HashMap<u64, Vec<DirItem>>>,
    upper_writes: AtomicU64,
    jj_client: AtomicBool,
}

impl VfsOverlay {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        project_id: String,
        base_tree_id: String,
        base_commit_id: String,
        upper_dir: PathBuf,
        state_dir: PathBuf,
        identity: UserNsIdentity,
        ttl_sec: u64,
        mem_cache_bytes: usize,
        remote: VfsRemoteClient,
        journal: Arc<WriteJournal>,
        ignore: Arc<IgnoreFilter>,
    ) -> Result<Arc<Self>> {
        fs::create_dir_all(&upper_dir)
            .with_context(|| format!("create upper dir {}", upper_dir.display()))?;
        let upper_dir = if upper_dir.is_absolute() {
            upper_dir
        } else {
            std::env::current_dir()
                .context("resolve current dir for relative upper_dir")?
                .join(upper_dir)
        };
        let blob_disk_dir = state_dir.join("blob_cache");
        fs::create_dir_all(&blob_disk_dir)
            .with_context(|| format!("create blob cache dir {}", blob_disk_dir.display()))?;
        let meta_path = state_dir.join("overlay_meta.json");

        let persisted = fs::read_to_string(&meta_path)
            .ok()
            .and_then(|s| serde_json::from_str::<OverlayPersistedMeta>(&s).ok())
            .unwrap_or_default();
        let whiteouts: HashSet<String> =
            persisted.whiteouts.into_iter().filter(|p| !is_jj_meta_path(p)).collect();
        let opaque_dirs: HashSet<String> =
            persisted.opaque_dirs.into_iter().filter(|p| !is_jj_meta_path(p)).collect();
        let deleted_leaves: HashSet<String> =
            if persisted.deleted_leaves.is_empty() && !whiteouts.is_empty() {
                whiteouts.iter().filter(|p| !opaque_dirs.contains(*p)).cloned().collect()
            } else {
                persisted.deleted_leaves.into_iter().filter(|p| !is_jj_meta_path(p)).collect()
            };

        let mount_time_sec = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(1_700_000_000);

        let normalized_tree = normalize_tree_id(&base_tree_id);
        let lru_cap = NonZeroUsize::new(4096).unwrap();
        let mut initial_upper = HashSet::new();
        collect_all_upper_paths(&upper_dir, "", &mut initial_upper);

        Ok(Arc::new(Self {
            project_id,
            upper_dir,
            blob_disk_dir,
            meta_path,
            identity,
            mount_time_sec,
            ttl_sec,
            remote,
            journal,
            ignore,
            base: Mutex::new(OverlayBase {
                tree_id: normalized_tree.clone(),
                commit_id: base_commit_id,
                generation: 1,
                conflicts: ConflictOverlayState::default(),
            }),
            muts: Mutex::new(OverlayMutationState { whiteouts, opaque_dirs, deleted_leaves }),
            inodes: Mutex::new(InodeTable::new(normalized_tree)),
            upper_paths: Mutex::new(initial_upper),
            negative_entries: Mutex::new(NegativeCache { generation: 1, entries: HashMap::new() }),
            keep_cache_inodes: Mutex::new(KeepCacheState { generation: 1, inodes: HashSet::new() }),
            tree_cache: Mutex::new(TreeCacheInner {
                trees: HashMap::new(),
                in_flight: HashMap::new(),
                hits: 0,
                misses: 0,
            }),
            blob_cache: Mutex::new(BlobCacheInner {
                lru: LruCache::new(lru_cap),
                cur_bytes: 0,
                max_bytes: mem_cache_bytes.max(1024 * 1024),
                in_flight: HashMap::new(),
                hits: 0,
                misses: 0,
            }),
            next_fh: AtomicU64::new(1),
            fhs: Mutex::new(HashMap::new()),
            next_dh: AtomicU64::new(1),
            dhs: Mutex::new(HashMap::new()),
            upper_writes: AtomicU64::new(0),
            jj_client: AtomicBool::new(false),
        }))
    }

    pub fn ttl_sec(&self) -> u64 {
        self.ttl_sec
    }

    pub fn negative_ttl_sec(&self) -> u64 {
        // gVisor does not implement FUSE_NOTIFY_INVAL_ENTRY, so disable negative dentry TTL there.
        if self.identity.is_gvisor {
            0
        } else {
            self.ttl_sec.min(5)
        }
    }

    /// Records a cached negative dentry for invalidation on `swap_base`. Returns `true` only when
    /// the entry is tracked in the current generation and safe to reply with `negative_ttl_sec()`.
    pub fn record_negative_entry(&self, parent_ino: u64, name: &str, expected_gen: u64) -> bool {
        let ttl = self.negative_ttl_sec();
        if ttl == 0 || name.is_empty() {
            return false;
        }
        let mut neg = self.negative_entries.lock();
        if neg.generation != expected_gen {
            return false;
        }
        let key = (parent_ino, name.to_string());
        let now = Instant::now();
        if neg.entries.contains_key(&key) {
            neg.entries.insert(key, now);
            return true;
        }
        if neg.entries.len() >= MAX_TRACKED_NEGATIVE_ENTRIES {
            let max_age = Duration::from_secs(ttl);
            neg.entries.retain(|_, ts| now.saturating_duration_since(*ts) < max_age);
        }
        if neg.entries.len() >= MAX_TRACKED_NEGATIVE_ENTRIES {
            return false;
        }
        neg.entries.insert(key, now);
        true
    }

    pub fn clear_negative_entry(&self, parent_ino: u64, name: &str) {
        if name.is_empty() {
            return;
        }
        self.negative_entries.lock().entries.remove(&(parent_ino, name.to_string()));
    }

    pub fn record_upper_path(&self, rel_path: &str) {
        let norm = rel_path.trim_matches('/');
        if norm.is_empty() {
            return;
        }
        {
            let mut up = self.upper_paths.lock();
            up.insert(norm.to_string());
            let mut cur = norm;
            while let Some((parent, _)) = cur.rsplit_once('/') {
                if !up.insert(parent.to_string()) {
                    break;
                }
                cur = parent;
            }
        }
        let id = self.inodes.lock().get_id(norm);
        if let Some(id) = id {
            self.keep_cache_inodes.lock().inodes.remove(&id);
        }
    }

    fn remove_upper_path(&self, rel_path: &str) {
        let norm = rel_path.trim_matches('/');
        if !norm.is_empty() {
            self.upper_paths.lock().remove(norm);
            let id = self.inodes.lock().get_id(norm);
            if let Some(id) = id {
                self.keep_cache_inodes.lock().inodes.remove(&id);
            }
        }
    }

    fn remove_upper_subtree(&self, rel_path: &str) {
        let norm = rel_path.trim_matches('/');
        if norm.is_empty() {
            return;
        }
        let prefix = format!("{norm}/");
        self.upper_paths.lock().retain(|p| p != norm && !p.starts_with(&prefix));
        self.keep_cache_inodes.lock().inodes.clear();
    }

    fn refresh_upper_paths(&self) {
        let mut up = self.upper_paths.lock();
        up.clear();
        collect_all_upper_paths(&self.upper_dir, "", &mut up);
    }

    fn has_upper_path(&self, norm: &str) -> bool {
        if norm.is_empty() || is_jj_meta_path(norm) {
            return true;
        }
        self.upper_paths.lock().contains(norm)
    }

    /// Returns true when the kernel may keep its page cache for `nodeid` across repeat opens of an
    /// immutable read-only base file in the same base generation (first open after mount, mutation,
    /// or `swap_base` returns false until its read handle closes in the same generation).
    pub fn should_keep_cache_on_open(&self, nodeid: u64, fh: u64) -> bool {
        let handle_gen = self.get_fh(fh).and_then(|handle| match handle.as_ref() {
            OpenFileHandle::BaseReadOnly { base_generation, .. } => Some(*base_generation),
            OpenFileHandle::Upper { .. } => None,
        });
        let mut kc = self.keep_cache_inodes.lock();
        match handle_gen {
            Some(base_gen) => base_gen == kc.generation && kc.inodes.contains(&nodeid),
            None => {
                kc.inodes.remove(&nodeid);
                false
            }
        }
    }

    /// Spawns a bounded background prefetch of uncached depth-1 child base trees discovered
    /// during `FUSE_OPENDIR` so recursive walks hit warm `tree_cache`.
    pub fn prefetch_child_trees(self: &Arc<Self>, items: &[DirItem], rt: &tokio::runtime::Handle) {
        let mut to_fetch: Vec<String> = Vec::new();
        {
            let tc = self.tree_cache.lock();
            for item in items {
                let Some(ref raw_tid) = item.base_tree_id else {
                    continue;
                };
                let tid = normalize_tree_id(raw_tid);
                if is_empty_tree_hex(&tid)
                    || tc.trees.contains_key(&tid)
                    || tc.in_flight.contains_key(&tid)
                {
                    continue;
                }
                if !to_fetch.contains(&tid) {
                    to_fetch.push(tid);
                    if to_fetch.len() >= MAX_OPENDIR_PREFETCH_TREES {
                        break;
                    }
                }
            }
        }
        if to_fetch.is_empty() {
            return;
        }
        let ov = Arc::clone(self);
        rt.spawn(async move {
            use futures::StreamExt;
            futures::stream::iter(to_fetch)
                .for_each_concurrent(4, |tid| {
                    let ov_c = Arc::clone(&ov);
                    async move {
                        let _ = ov_c.fetch_base_tree(&tid).await;
                    }
                })
                .await;
        });
    }

    pub fn upper_dir(&self) -> &Path {
        &self.upper_dir
    }

    pub fn journal(&self) -> &Arc<WriteJournal> {
        &self.journal
    }

    pub fn ignore(&self) -> &Arc<IgnoreFilter> {
        &self.ignore
    }

    pub fn remote(&self) -> &VfsRemoteClient {
        &self.remote
    }

    pub fn generation(&self) -> u64 {
        self.base.lock().generation
    }

    /// Enables or disables `jj` client (`JjServerVfsWorkingCopy`) mode on this overlay.
    pub fn set_jj_client(&self, enabled: bool) {
        self.jj_client.store(enabled, Ordering::Relaxed);
    }

    pub fn is_jj_client(&self) -> bool {
        self.jj_client.load(Ordering::Relaxed)
    }

    /// Installs initial read-only conflict overlay entries before `FUSE_INIT` (used when mounting
    /// directly onto an already-conflicted commit via `OpenWorkspace` + `Checkout`).
    pub fn set_initial_conflict_overlays(&self, conflict_overlays: Vec<ConflictOverlayEntry>) {
        if conflict_overlays.is_empty() {
            return;
        }
        let mut base = self.base.lock();
        base.conflicts = ConflictOverlayState::from_entries(conflict_overlays);
    }

    pub fn stats(&self) -> OverlayStatsSnapshot {
        let base = self.base.lock();
        let tc = self.tree_cache.lock();
        let bc = self.blob_cache.lock();
        let m = self.muts.lock();
        OverlayStatsSnapshot {
            base_tree_id: base.tree_id.clone(),
            base_commit_id: base.commit_id.clone(),
            base_generation: base.generation,
            tree_cache_hits: tc.hits,
            tree_cache_misses: tc.misses,
            blob_cache_hits: bc.hits,
            blob_cache_misses: bc.misses,
            blob_cache_bytes: bc.cur_bytes,
            upper_writes: self.upper_writes.load(Ordering::Relaxed),
            whiteout_count: m.whiteouts.len(),
            opaque_dir_count: m.opaque_dirs.len(),
            conflict_overlay_count: base.conflicts.len(),
        }
    }

    pub fn upper_path(&self, rel_path: &str) -> PathBuf {
        let trimmed = rel_path.trim_matches('/');
        if trimmed.is_empty() {
            self.upper_dir.clone()
        } else {
            self.upper_dir.join(trimmed)
        }
    }

    pub fn intern_node(&self, rel_path: &str) -> u64 {
        self.inodes.lock().intern(rel_path)
    }

    pub fn node_path(&self, nodeid: u64) -> Option<String> {
        self.inodes.lock().get_path(nodeid)
    }

    pub fn join_child_rel(&self, parent_nodeid: u64, name: &str) -> Option<String> {
        if name.is_empty() || name.contains('/') || name == "." || name == ".." {
            return None;
        }
        let parent = self.node_path(parent_nodeid)?;
        if parent.is_empty() {
            Some(name.to_string())
        } else {
            Some(format!("{parent}/{name}"))
        }
    }

    fn snapshot_persisted_meta(m: &OverlayMutationState) -> OverlayPersistedMeta {
        OverlayPersistedMeta {
            whiteouts: m.whiteouts.iter().cloned().collect(),
            opaque_dirs: m.opaque_dirs.iter().cloned().collect(),
            deleted_leaves: m.deleted_leaves.iter().cloned().collect(),
        }
    }

    fn write_persisted_meta(&self, payload: &OverlayPersistedMeta) {
        let tmp = self.meta_path.with_extension("json.tmp");
        if let Ok(bytes) = serde_json::to_vec(payload) {
            if fs::write(&tmp, bytes).is_ok() {
                let _ = fs::rename(&tmp, &self.meta_path);
            }
        }
    }

    fn persist_meta(&self) {
        let payload = {
            let m = self.muts.lock();
            Self::snapshot_persisted_meta(&m)
        };
        self.write_persisted_meta(&payload);
    }

    fn is_hidden_from_base(&self, rel_path: &str) -> bool {
        let norm = rel_path.trim_matches('/');
        if norm.is_empty() {
            return false;
        }
        let m = self.muts.lock();
        if m.whiteouts.contains(norm) {
            return true;
        }
        let mut cur = norm;
        while let Some((parent, _)) = cur.rsplit_once('/') {
            if m.whiteouts.contains(parent) || m.opaque_dirs.contains(parent) {
                return true;
            }
            cur = parent;
        }
        false
    }

    fn is_dir_opaque(&self, rel_dir: &str) -> bool {
        let norm = rel_dir.trim_matches('/');
        if norm.is_empty() {
            return false;
        }
        let m = self.muts.lock();
        if m.opaque_dirs.contains(norm) || m.whiteouts.contains(norm) {
            return true;
        }
        let mut cur = norm;
        while let Some((parent, _)) = cur.rsplit_once('/') {
            if m.opaque_dirs.contains(parent) || m.whiteouts.contains(parent) {
                return true;
            }
            cur = parent;
        }
        false
    }

    /// Lazily fetches a tree object's immediate entries (with singleflight coalescing and
    /// zero blob reads).
    pub async fn fetch_base_tree(
        &self,
        tree_id: &str,
    ) -> Result<Arc<BTreeMap<String, BaseEntry>>, i32> {
        let norm = normalize_tree_id(tree_id);
        if is_empty_tree_hex(&norm) {
            return Ok(Arc::new(BTreeMap::new()));
        }

        loop {
            let waiter = {
                let mut tc = self.tree_cache.lock();
                if let Some(cached) = tc.trees.get(&norm).cloned() {
                    tc.hits += 1;
                    return Ok(cached);
                }
                if let Some(notify) = tc.in_flight.get(&norm) {
                    Some(notify.clone())
                } else {
                    let notify = Arc::new(Notify::new());
                    tc.in_flight.insert(norm.clone(), notify);
                    tc.misses += 1;
                    None
                }
            };

            if let Some(notify) = waiter {
                notify.notified().await;
                continue;
            }

            let rpc_res = self.remote.read_tree(&self.project_id, &norm).await;
            let notify = {
                let mut tc = self.tree_cache.lock();
                let notify = tc.in_flight.remove(&norm);
                if let Ok(ref resp) = rpc_res {
                    let mut map = BTreeMap::new();
                    for entry in &resp.entries {
                        let be = BaseEntry::from(entry.clone());
                        map.insert(be.name.clone(), be);
                    }
                    tc.trees.insert(norm.clone(), Arc::new(map));
                }
                notify
            };
            if let Some(n) = notify {
                n.notify_waiters();
            }

            match rpc_res {
                Ok(_) => {
                    let tc = self.tree_cache.lock();
                    return tc.trees.get(&norm).cloned().ok_or(libc::EIO);
                }
                Err(status) => {
                    return Err(grpc_status_to_errno(&status));
                }
            }
        }
    }

    /// Lazily fetches a read-only base blob with bounded in-memory LRU + local disk cache
    /// and singleflight coalescing.
    pub async fn fetch_base_blob(&self, object_id: &str) -> Result<Arc<Vec<u8>>, i32> {
        let oid = object_id.trim().to_ascii_lowercase();
        loop {
            let waiter = {
                let mut bc = self.blob_cache.lock();
                if let Some(cached) = bc.lru.get(&oid).cloned() {
                    bc.hits += 1;
                    return Ok(cached);
                }
                if let Some(notify) = bc.in_flight.get(&oid) {
                    Some(notify.clone())
                } else {
                    let notify = Arc::new(Notify::new());
                    bc.in_flight.insert(oid.clone(), notify);
                    bc.misses += 1;
                    None
                }
            };

            if let Some(notify) = waiter {
                notify.notified().await;
                continue;
            }

            // Check local disk blob cache before hitting network; persist network misses
            // asynchronously so `FUSE_OPEN` returns as soon as bytes land in memory.
            let disk_path = self.blob_disk_path(&oid);
            let fetched: Result<(Arc<Vec<u8>>, bool), i32> =
                if let Ok(disk_bytes) = fs::read(&disk_path) {
                    Ok((Arc::new(disk_bytes), false))
                } else {
                    match self.remote.read_blob(&self.project_id, &oid).await {
                        Ok(bytes) => Ok((Arc::new(bytes.to_vec()), true)),
                        Err(status) => Err(grpc_status_to_errno(&status)),
                    }
                };

            let notify = {
                let mut bc = self.blob_cache.lock();
                let notify = bc.in_flight.remove(&oid);
                if let Ok((ref arc, _)) = fetched {
                    let sz = arc.len();
                    if sz <= bc.max_bytes {
                        while bc.cur_bytes + sz > bc.max_bytes {
                            if let Some((_, evicted)) = bc.lru.pop_lru() {
                                bc.cur_bytes = bc.cur_bytes.saturating_sub(evicted.len());
                            } else {
                                break;
                            }
                        }
                        if let Some(prev) = bc.lru.put(oid.clone(), Arc::clone(arc)) {
                            bc.cur_bytes = bc.cur_bytes.saturating_sub(prev.len());
                        }
                        bc.cur_bytes += sz;
                    }
                }
                notify
            };
            if let Some(n) = notify {
                n.notify_waiters();
            }

            match fetched {
                Ok((arc, from_network)) => {
                    if from_network {
                        let write_data = Arc::clone(&arc);
                        let write_path = disk_path;
                        let tmp_seq = self.next_fh.fetch_add(1, Ordering::Relaxed);
                        tokio::task::spawn_blocking(move || {
                            if let Some(parent) = write_path.parent() {
                                let _ = fs::create_dir_all(parent);
                            }
                            let tmp = write_path.with_extension(format!("tmp.{tmp_seq}"));
                            if fs::write(&tmp, write_data.as_slice()).is_ok() {
                                let _ = fs::rename(&tmp, &write_path);
                            }
                        });
                    }
                    return Ok(arc);
                }
                Err(errno) => return Err(errno),
            }
        }
    }

    fn blob_disk_path(&self, oid: &str) -> PathBuf {
        if oid.len() >= 4 {
            self.blob_disk_dir.join(&oid[0..2]).join(&oid[2..4]).join(oid)
        } else {
            self.blob_disk_dir.join(oid)
        }
    }

    /// Resolves a path exclusively against the base tree (ignoring upper dir/whiteouts) while
    /// caching resolved directory tree IDs on interned inodes for O(1) subsequent child lookups.
    pub async fn lookup_base_only(&self, rel_path: &str) -> Result<Option<BaseEntry>, i32> {
        self.lookup_base_only_with_gen(rel_path).await.map(|(_, entry)| entry)
    }

    async fn lookup_base_only_with_gen(
        &self,
        rel_path: &str,
    ) -> Result<(u64, Option<BaseEntry>), i32> {
        let norm = rel_path.trim_matches('/');
        let (base_gen, mut cur_tree_id) = {
            let b = self.base.lock();
            (b.generation, b.tree_id.clone())
        };
        if norm.is_empty() {
            return Ok((base_gen, None));
        }
        let parts: Vec<&str> = norm.split('/').collect();
        let mut cur_rel = String::with_capacity(norm.len());
        for (idx, part) in parts.iter().enumerate() {
            let tree = self.fetch_base_tree(&cur_tree_id).await?;
            let Some(entry) = tree.get(*part) else {
                return Ok((base_gen, None));
            };
            if !cur_rel.is_empty() {
                cur_rel.push('/');
            }
            cur_rel.push_str(part);
            if entry.kind == TreeEntryKind::Tree {
                let mut inodes = self.inodes.lock();
                if let Some(id) = inodes.get_id(&cur_rel) {
                    inodes.set_base_tree(id, base_gen, entry.object_id.clone());
                }
            }
            if idx + 1 == parts.len() {
                return Ok((base_gen, Some(entry.clone())));
            }
            if entry.kind != TreeEntryKind::Tree {
                return Ok((base_gen, None));
            }
            cur_tree_id = entry.object_id.clone();
        }
        Ok((base_gen, None))
    }

    /// Resolves a direct child `name` under `parent_nodeid` through the merged overlay using the
    /// cached parent `base_tree_id` in O(1) when available, avoiding root-to-leaf re-walks.
    pub async fn resolve_child(
        &self,
        parent_nodeid: u64,
        name: &str,
        rel_path: &str,
    ) -> Result<(u64, ResolvedNode), i32> {
        if let Some(res) = self.try_resolve_local(rel_path) {
            let node = res?;
            let id = self.intern_node(rel_path);
            return Ok((id, node));
        }
        let norm = rel_path.trim_matches('/');
        let base_gen = self.generation();
        let cached_parent_tid = self.inodes.lock().get_base_tree(parent_nodeid, base_gen);
        let (entry_gen, entry_opt) = if let Some(parent_tid) = cached_parent_tid {
            let tree = self.fetch_base_tree(&parent_tid).await?;
            (base_gen, tree.get(name).cloned())
        } else {
            self.lookup_base_only_with_gen(norm).await?
        };
        let Some(entry) = entry_opt else {
            return Err(libc::ENOENT);
        };
        let mut inodes = self.inodes.lock();
        let id = inodes.intern(norm);
        if entry.kind == TreeEntryKind::Tree {
            inodes.set_base_tree(id, entry_gen, entry.object_id.clone());
        }
        Ok((id, ResolvedNode::Base(entry)))
    }

    fn lookup_conflict(&self, norm: &str) -> ConflictLookup {
        self.base.lock().conflicts.lookup(norm)
    }

    /// Resolves `rel_path` through the merged overlay (Upper -> Whiteout/Opaque -> Conflict
    /// Overlay -> Base).
    pub async fn resolve_node(&self, rel_path: &str) -> Result<ResolvedNode, i32> {
        if let Some(res) = self.try_resolve_local(rel_path) {
            return res;
        }
        let norm = rel_path.trim_matches('/');
        match self.lookup_base_only(norm).await? {
            Some(entry) => Ok(ResolvedNode::Base(entry)),
            None => Err(libc::ENOENT),
        }
    }

    /// Fast synchronous check for whether `rel_path` exists in `upper_dir`, is hidden by a
    /// whiteout/opaque dir, or is served from the in-memory read-only conflict overlay
    /// (avoiding async dispatch and network RPCs!).
    pub fn try_resolve_local(&self, rel_path: &str) -> Option<Result<ResolvedNode, i32>> {
        let norm = rel_path.trim_matches('/');
        if norm.is_empty() {
            let full = self.upper_dir.clone();
            if let Ok(meta) = fs::symlink_metadata(&full) {
                return Some(Ok(ResolvedNode::Upper { full_path: full, meta }));
            }
            return Some(Ok(ResolvedNode::BaseRoot));
        }
        // `.jj` and everything underneath it pass straight through to local `upper_dir/.jj/`
        // (zero network RPCs, never shadowed by base trees, conflict overlays, or whiteouts).
        if is_jj_meta_path(norm) {
            let upper_full = self.upper_path(norm);
            return match fs::symlink_metadata(&upper_full) {
                Ok(meta) => Some(Ok(ResolvedNode::Upper { full_path: upper_full, meta })),
                Err(e) => Some(Err(io_to_errno(e))),
            };
        }
        if self.has_upper_path(norm) {
            let upper_full = self.upper_path(norm);
            if let Ok(meta) = fs::symlink_metadata(&upper_full) {
                return Some(Ok(ResolvedNode::Upper { full_path: upper_full, meta }));
            }
        }
        if self.is_hidden_from_base(norm) {
            return Some(Err(libc::ENOENT));
        }
        match self.lookup_conflict(norm) {
            ConflictLookup::Entry(ConflictOverlayKind::File { data, executable }) => {
                Some(Ok(ResolvedNode::ConflictFile { size_bytes: data.len() as u64, executable }))
            }
            ConflictLookup::Entry(ConflictOverlayKind::Symlink { target }) => {
                Some(Ok(ResolvedNode::ConflictSymlink { target }))
            }
            ConflictLookup::Entry(ConflictOverlayKind::Delete)
            | ConflictLookup::HiddenByAncestor => Some(Err(libc::ENOENT)),
            ConflictLookup::VirtualDir => Some(Ok(ResolvedNode::ConflictDir)),
            ConflictLookup::PassThrough => None,
        }
    }

    pub fn build_attr(&self, nodeid: u64, node: &ResolvedNode) -> FuseAttr {
        match node {
            ResolvedNode::Upper { meta, .. } => FuseAttr {
                ino: nodeid,
                size: meta.size(),
                blocks: meta.blocks(),
                atime: meta.atime().max(0) as u64,
                mtime: meta.mtime().max(0) as u64,
                ctime: meta.ctime().max(0) as u64,
                atimensec: meta.atime_nsec().max(0) as u32,
                mtimensec: meta.mtime_nsec().max(0) as u32,
                ctimensec: meta.ctime_nsec().max(0) as u32,
                mode: meta.mode(),
                nlink: meta.nlink() as u32,
                // Report outer KUID/KGID on gVisor (inode.go:454 quirk) and inner UID/GID on
                // native Linux (fc->user_ns translates to outer KUID).
                uid: self.identity.attr_uid,
                gid: self.identity.attr_gid,
                rdev: meta.rdev() as u32,
                blksize: 4096,
                padding: 0,
            },
            ResolvedNode::BaseRoot | ResolvedNode::ConflictDir => {
                let base_ts =
                    self.mount_time_sec.saturating_add(self.generation().saturating_sub(1));
                FuseAttr {
                    ino: nodeid,
                    size: 4096,
                    blocks: 8,
                    atime: self.mount_time_sec,
                    mtime: base_ts,
                    ctime: base_ts,
                    atimensec: 0,
                    mtimensec: 0,
                    ctimensec: 0,
                    mode: libc::S_IFDIR | 0o755,
                    nlink: 2,
                    uid: self.identity.attr_uid,
                    gid: self.identity.attr_gid,
                    rdev: 0,
                    blksize: 4096,
                    padding: 0,
                }
            }
            ResolvedNode::ConflictFile { size_bytes, executable } => {
                let base_ts =
                    self.mount_time_sec.saturating_add(self.generation().saturating_sub(1));
                let mode = if *executable { libc::S_IFREG | 0o755 } else { libc::S_IFREG | 0o644 };
                FuseAttr {
                    ino: nodeid,
                    size: *size_bytes,
                    blocks: size_bytes.div_ceil(512),
                    atime: self.mount_time_sec,
                    mtime: base_ts,
                    ctime: base_ts,
                    atimensec: 0,
                    mtimensec: 0,
                    ctimensec: 0,
                    mode,
                    nlink: 1,
                    uid: self.identity.attr_uid,
                    gid: self.identity.attr_gid,
                    rdev: 0,
                    blksize: 4096,
                    padding: 0,
                }
            }
            ResolvedNode::ConflictSymlink { target } => {
                let base_ts =
                    self.mount_time_sec.saturating_add(self.generation().saturating_sub(1));
                let size = target.len() as u64;
                FuseAttr {
                    ino: nodeid,
                    size,
                    blocks: size.div_ceil(512),
                    atime: self.mount_time_sec,
                    mtime: base_ts,
                    ctime: base_ts,
                    atimensec: 0,
                    mtimensec: 0,
                    ctimensec: 0,
                    mode: libc::S_IFLNK | 0o777,
                    nlink: 1,
                    uid: self.identity.attr_uid,
                    gid: self.identity.attr_gid,
                    rdev: 0,
                    blksize: 4096,
                    padding: 0,
                }
            }
            ResolvedNode::Base(entry) => {
                let base_ts =
                    self.mount_time_sec.saturating_add(self.generation().saturating_sub(1));
                let (mode, nlink, size) = match entry.kind {
                    TreeEntryKind::Tree => (libc::S_IFDIR | 0o755, 2, 4096),
                    TreeEntryKind::Executable => (libc::S_IFREG | 0o755, 1, entry.size_bytes),
                    TreeEntryKind::Symlink => {
                        (libc::S_IFLNK | 0o777, 1, entry.symlink_target.len() as u64)
                    }
                    _ => (libc::S_IFREG | 0o644, 1, entry.size_bytes),
                };
                FuseAttr {
                    ino: nodeid,
                    size,
                    blocks: size.div_ceil(512),
                    atime: self.mount_time_sec,
                    mtime: base_ts,
                    ctime: base_ts,
                    atimensec: 0,
                    mtimensec: 0,
                    ctimensec: 0,
                    mode,
                    nlink,
                    uid: self.identity.attr_uid,
                    gid: self.identity.attr_gid,
                    rdev: 0,
                    blksize: 4096,
                    padding: 0,
                }
            }
        }
    }

    /// Lists merged children of directory `rel_dir` (Upper shadows Conflict Overlay shadows Base;
    /// whiteouts/opaque hide Conflict Overlay and Base), including pre-built `FuseAttr` records
    /// for `FUSE_READDIRPLUS`.
    pub async fn read_dir_entries(
        &self,
        dir_nodeid: u64,
        rel_dir: &str,
    ) -> Result<Vec<DirItem>, i32> {
        let norm = rel_dir.trim_matches('/');
        // Direct local passthrough for `.jj` and all subdirectories (zero RPCs / lock contention).
        if is_jj_meta_path(norm) {
            let upper_dir_path = self.upper_path(norm);
            let rd = fs::read_dir(&upper_dir_path).map_err(io_to_errno)?;
            let mut local_entries: BTreeMap<String, (u64, u32, FuseAttr)> = BTreeMap::new();
            for ent in rd.flatten() {
                let name = ent.file_name().to_string_lossy().into_owned();
                if name == "." || name == ".." {
                    continue;
                }
                let child_rel = format!("{norm}/{name}");
                if let Ok(meta) = fs::symlink_metadata(ent.path()) {
                    let ino = self.intern_node(&child_rel);
                    let dtype = mode_to_dtype(meta.mode());
                    let attr = self
                        .build_attr(ino, &ResolvedNode::Upper { full_path: ent.path(), meta });
                    local_entries.insert(name, (ino, dtype, attr));
                }
            }
            let mut items = Vec::with_capacity(local_entries.len() + 2);
            items.push(DirItem {
                ino: dir_nodeid,
                dtype: libc::DT_DIR as u32,
                name: ".".to_string(),
                attr: None,
                base_tree_id: None,
            });
            items.push(DirItem {
                ino: dir_nodeid,
                dtype: libc::DT_DIR as u32,
                name: "..".to_string(),
                attr: None,
                base_tree_id: None,
            });
            for (name, (ino, dtype, attr)) in local_entries {
                items.push(DirItem { ino, dtype, name, attr: Some(attr), base_tree_id: None });
            }
            return Ok(items);
        }
        let mut merged: BTreeMap<String, (u64, u32, FuseAttr, Option<String>)> = BTreeMap::new();

        let (
            base_gen,
            base_tree_id,
            conflict_hidden_dir,
            conflict_children,
            conflict_deleted_names,
        ) = {
            let base = self.base.lock();
            let hidden = if norm.is_empty() {
                false
            } else {
                matches!(
                    base.conflicts.lookup(norm),
                    ConflictLookup::Entry(_) | ConflictLookup::HiddenByAncestor
                )
            };
            let children: Vec<(String, u32, ResolvedNode)> = if hidden {
                Vec::new()
            } else {
                base.conflicts
                    .dir_children
                    .get(norm)
                    .map(|m| {
                        m.iter()
                            .map(|(k, &dtype)| {
                                let child_rel =
                                    if norm.is_empty() { k.clone() } else { format!("{norm}/{k}") };
                                let resolved = match base.conflicts.lookup(&child_rel) {
                                    ConflictLookup::Entry(ConflictOverlayKind::File {
                                        data,
                                        executable,
                                    }) => ResolvedNode::ConflictFile {
                                        size_bytes: data.len() as u64,
                                        executable,
                                    },
                                    ConflictLookup::Entry(ConflictOverlayKind::Symlink {
                                        target,
                                    }) => ResolvedNode::ConflictSymlink { target },
                                    _ => ResolvedNode::ConflictDir,
                                };
                                (k.clone(), dtype, resolved)
                            })
                            .collect()
                    })
                    .unwrap_or_default()
            };
            let mut deleted_names = HashSet::new();
            if !hidden && !base.conflicts.is_empty() {
                for (path, kind) in &base.conflicts.entries {
                    if matches!(kind, ConflictOverlayKind::Delete) {
                        let (parent, name) = match path.rsplit_once('/') {
                            Some((p, n)) => (p, n),
                            None => ("", path.as_str()),
                        };
                        if parent == norm {
                            deleted_names.insert(name.to_string());
                        }
                    }
                }
            }
            (base.generation, base.tree_id.clone(), hidden, children, deleted_names)
        };

        // 1. Add non-whited-out base children unless this directory is opaque or replaced by a
        //    non-directory conflict entry.
        let dir_opaque = self.is_dir_opaque(norm);
        if !dir_opaque && !conflict_hidden_dir {
            // Drop `inodes` lock before awaiting `lookup_base_only_with_gen` so this future stays
            // `Send` and never self-deadlocks under Rust 2021 temporary drop rules.
            let cached_tid = if norm.is_empty() {
                Some(base_tree_id)
            } else {
                self.inodes.lock().get_base_tree(dir_nodeid, base_gen)
            };
            let (resolved_gen, tree_id_opt) = match cached_tid {
                Some(tid) => (base_gen, Some(tid)),
                None => match self.lookup_base_only_with_gen(norm).await? {
                    (entry_gen, Some(e)) if e.kind == TreeEntryKind::Tree => {
                        self.inodes.lock().set_base_tree(
                            dir_nodeid,
                            entry_gen,
                            e.object_id.clone(),
                        );
                        (entry_gen, Some(e.object_id))
                    }
                    (entry_gen, _) => (entry_gen, None),
                },
            };
            if let Some(tid) = tree_id_opt {
                let base_entries = self.fetch_base_tree(&tid).await?;
                for (name, entry) in base_entries.iter() {
                    if conflict_deleted_names.contains(name) {
                        continue;
                    }
                    let child_rel =
                        if norm.is_empty() { name.clone() } else { format!("{norm}/{name}") };
                    if is_jj_meta_path(&child_rel) || self.is_hidden_from_base(&child_rel) {
                        continue;
                    }
                    let ino = {
                        let mut inodes = self.inodes.lock();
                        let id = inodes.intern(&child_rel);
                        if entry.kind == TreeEntryKind::Tree {
                            inodes.set_base_tree(id, resolved_gen, entry.object_id.clone());
                        }
                        id
                    };
                    let dtype = match entry.kind {
                        TreeEntryKind::Tree => libc::DT_DIR as u32,
                        TreeEntryKind::Symlink => libc::DT_LNK as u32,
                        _ => libc::DT_REG as u32,
                    };
                    let attr = self.build_attr(ino, &ResolvedNode::Base(entry.clone()));
                    let child_tid = if entry.kind == TreeEntryKind::Tree {
                        Some(entry.object_id.clone())
                    } else {
                        None
                    };
                    merged.insert(name.clone(), (ino, dtype, attr, child_tid));
                }
            }
        }

        // 2. Overlay read-only conflict entries (wins over base; hidden by whiteouts/opaque).
        if !dir_opaque && !conflict_hidden_dir {
            for (name, dtype, resolved) in conflict_children {
                let child_rel =
                    if norm.is_empty() { name.clone() } else { format!("{norm}/{name}") };
                if is_jj_meta_path(&child_rel) || self.is_hidden_from_base(&child_rel) {
                    continue;
                }
                let ino = self.intern_node(&child_rel);
                let attr = self.build_attr(ino, &resolved);
                merged.insert(name, (ino, dtype, attr, None));
            }
        }

        // 3. Overlay local upper_dir children (always wins over conflict overlay and base).
        if self.has_upper_path(norm) {
            let upper_dir_path = self.upper_path(norm);
            if let Ok(rd) = fs::read_dir(&upper_dir_path) {
                for ent in rd.flatten() {
                    let name = ent.file_name().to_string_lossy().into_owned();
                    if name == "." || name == ".." {
                        continue;
                    }
                    let child_rel =
                        if norm.is_empty() { name.clone() } else { format!("{norm}/{name}") };
                    if let Ok(meta) = fs::symlink_metadata(ent.path()) {
                        let ino = self.intern_node(&child_rel);
                        let dtype = mode_to_dtype(meta.mode());
                        let attr = self
                            .build_attr(ino, &ResolvedNode::Upper { full_path: ent.path(), meta });
                        merged.insert(name, (ino, dtype, attr, None));
                    }
                }
            }
        }

        let mut items = Vec::with_capacity(merged.len() + 2);
        items.push(DirItem {
            ino: dir_nodeid,
            dtype: libc::DT_DIR as u32,
            name: ".".to_string(),
            attr: None,
            base_tree_id: None,
        });
        items.push(DirItem {
            ino: dir_nodeid,
            dtype: libc::DT_DIR as u32,
            name: "..".to_string(),
            attr: None,
            base_tree_id: None,
        });
        for (name, (ino, dtype, attr, child_tid)) in merged {
            items.push(DirItem { ino, dtype, name, attr: Some(attr), base_tree_id: child_tid });
        }
        Ok(items)
    }

    pub fn alloc_dh(&self, items: Vec<DirItem>) -> u64 {
        let dh = self.next_dh.fetch_add(1, Ordering::Relaxed);
        self.dhs.lock().insert(dh, items);
        dh
    }

    pub fn get_dh(&self, dh: u64) -> Option<Vec<DirItem>> {
        self.dhs.lock().get(&dh).cloned()
    }

    pub fn free_dh(&self, dh: u64) {
        self.dhs.lock().remove(&dh);
    }

    pub fn alloc_fh(&self, handle: OpenFileHandle) -> u64 {
        let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
        self.fhs.lock().insert(fh, Arc::new(handle));
        fh
    }

    pub fn get_fh(&self, fh: u64) -> Option<Arc<OpenFileHandle>> {
        self.fhs.lock().get(&fh).cloned()
    }

    pub fn free_fh(&self, fh: u64) -> Option<Arc<OpenFileHandle>> {
        self.fhs.lock().remove(&fh)
    }

    fn ensure_upper_parent(&self, rel_path: &str) -> Result<PathBuf, i32> {
        let full = self.upper_path(rel_path);
        if let Some(parent) = full.parent() {
            fs::create_dir_all(parent).map_err(io_to_errno)?;
        }
        if let Some((parent_rel, _)) = rel_path.trim_matches('/').rsplit_once('/') {
            if !is_jj_meta_path(parent_rel) {
                self.record_upper_path(parent_rel);
            }
        }
        Ok(full)
    }

    pub(crate) fn clear_whiteout(&self, rel_path: &str) {
        let norm = rel_path.trim_matches('/');
        if norm.is_empty() || is_jj_meta_path(norm) {
            return;
        }
        let changed = {
            let mut m = self.muts.lock();
            let w = m.whiteouts.remove(norm);
            let d = m.deleted_leaves.remove(norm);
            w || d
        };
        if changed {
            self.persist_meta();
        }
    }

    fn add_whiteout(&self, rel_path: &str, also_opaque: bool, record_deleted_leaf: bool) {
        let norm = rel_path.trim_matches('/').to_string();
        if norm.is_empty() || is_jj_meta_path(&norm) {
            return;
        }
        {
            let mut m = self.muts.lock();
            m.whiteouts.insert(norm.clone());
            if also_opaque {
                m.opaque_dirs.insert(norm.clone());
            }
            if record_deleted_leaf {
                m.deleted_leaves.insert(norm);
            }
        }
        self.persist_meta();
    }

    pub fn record_mutation_if_tracked(&self, rel_path: &str, is_dir: bool) {
        let norm = rel_path.trim_matches('/');
        if norm.is_empty() || is_dir || is_jj_meta_path(norm) || self.is_jj_client() {
            return;
        }
        if !self.ignore.is_ignored(norm, false) {
            self.journal.record_path(norm);
        }
    }

    /// Materializes a conflict-overlay or base-only regular file or symlink into `upper_dir` for
    /// copy-on-write mutation. If `truncate_zero` is `true`, creates an empty upper file directly
    /// with ZERO network I/O!
    pub async fn copy_up_file(&self, rel_path: &str, truncate_zero: bool) -> Result<PathBuf, i32> {
        let norm = rel_path.trim_matches('/');
        let upper_full = self.upper_path(norm);
        if path_exists_nofollow(&upper_full) {
            return Ok(upper_full);
        }
        if is_jj_meta_path(norm) || self.is_hidden_from_base(norm) {
            return Err(libc::ENOENT);
        }
        match self.lookup_conflict(norm) {
            ConflictLookup::Entry(ConflictOverlayKind::File { data, executable }) => {
                let mode = if executable { 0o755 } else { 0o644 };
                let full = self.ensure_upper_parent(norm)?;
                if truncate_zero {
                    let mut opts = OpenOptions::new();
                    opts.create(true).write(true).truncate(true).mode(mode);
                    opts.open(&full).map_err(io_to_errno)?;
                    let _ = fs::set_permissions(&full, fs::Permissions::from_mode(mode));
                } else {
                    let tmp = full.with_extension(format!(
                        "cow.tmp.{}",
                        self.next_fh.fetch_add(1, Ordering::Relaxed)
                    ));
                    fs::write(&tmp, data.as_slice()).map_err(io_to_errno)?;
                    let _ = fs::set_permissions(&tmp, fs::Permissions::from_mode(mode));
                    if let Err(e) = fs::rename(&tmp, &full) {
                        let _ = fs::remove_file(&tmp);
                        return Err(io_to_errno(e));
                    }
                }
                self.record_upper_path(norm);
                self.clear_whiteout(norm);
                return Ok(full);
            }
            ConflictLookup::Entry(ConflictOverlayKind::Symlink { target }) => {
                let full = self.ensure_upper_parent(norm)?;
                std::os::unix::fs::symlink(&target, &full).map_err(io_to_errno)?;
                self.record_upper_path(norm);
                self.clear_whiteout(norm);
                return Ok(full);
            }
            ConflictLookup::Entry(ConflictOverlayKind::Delete)
            | ConflictLookup::HiddenByAncestor => {
                return Err(libc::ENOENT);
            }
            ConflictLookup::VirtualDir => {
                return Err(libc::EISDIR);
            }
            ConflictLookup::PassThrough => {}
        }
        let Some(entry) = self.lookup_base_only(norm).await? else {
            return Err(libc::ENOENT);
        };
        if entry.kind == TreeEntryKind::Tree {
            return Err(libc::EISDIR);
        }
        if entry.kind == TreeEntryKind::Symlink {
            let full = self.ensure_upper_parent(norm)?;
            std::os::unix::fs::symlink(&entry.symlink_target, &full).map_err(io_to_errno)?;
            self.record_upper_path(norm);
            self.clear_whiteout(norm);
            return Ok(full);
        }

        let mode = if entry.executable { 0o755 } else { 0o644 };
        let full = self.ensure_upper_parent(norm)?;
        if truncate_zero {
            let mut opts = OpenOptions::new();
            opts.create(true).write(true).truncate(true).mode(mode);
            opts.open(&full).map_err(io_to_errno)?;
            let _ = fs::set_permissions(&full, fs::Permissions::from_mode(mode));
        } else {
            let data = self.fetch_base_blob(&entry.object_id).await?;
            let tmp = full.with_extension(format!(
                "cow.tmp.{}",
                self.next_fh.fetch_add(1, Ordering::Relaxed)
            ));
            fs::write(&tmp, data.as_slice()).map_err(io_to_errno)?;
            let _ = fs::set_permissions(&tmp, fs::Permissions::from_mode(mode));
            if let Err(e) = fs::rename(&tmp, &full) {
                let _ = fs::remove_file(&tmp);
                return Err(io_to_errno(e));
            }
        }
        self.record_upper_path(norm);
        self.clear_whiteout(norm);
        Ok(full)
    }

    /// Materializes a conflict-overlay or base-only file, symlink, or directory for `FUSE_SETATTR`.
    /// For base-only or virtual conflict directories, rejects `FATTR_SIZE` with `EISDIR`, and
    /// creates the directory in `upper_dir` WITHOUT marking it opaque so lower children remain
    /// visible.
    pub async fn copy_up_for_setattr(
        &self,
        rel_path: &str,
        valid: u32,
        size: u64,
    ) -> Result<PathBuf, i32> {
        let norm = rel_path.trim_matches('/');
        if norm.is_empty() {
            if (valid & FATTR_SIZE) != 0 {
                return Err(libc::EISDIR);
            }
            fs::create_dir_all(&self.upper_dir).map_err(io_to_errno)?;
            return Ok(self.upper_dir.clone());
        }
        let upper_full = self.upper_path(norm);
        if path_exists_nofollow(&upper_full) {
            return Ok(upper_full);
        }
        if is_jj_meta_path(norm) || self.is_hidden_from_base(norm) {
            return Err(libc::ENOENT);
        }
        match self.lookup_conflict(norm) {
            ConflictLookup::VirtualDir => {
                if (valid & FATTR_SIZE) != 0 {
                    return Err(libc::EISDIR);
                }
                fs::create_dir_all(&upper_full).map_err(io_to_errno)?;
                self.record_upper_path(norm);
                self.clear_whiteout(norm);
                return Ok(upper_full);
            }
            ConflictLookup::Entry(ConflictOverlayKind::Delete)
            | ConflictLookup::HiddenByAncestor => {
                return Err(libc::ENOENT);
            }
            ConflictLookup::Entry(ConflictOverlayKind::File { .. })
            | ConflictLookup::Entry(ConflictOverlayKind::Symlink { .. }) => {
                let trunc_zero = (valid & FATTR_SIZE) != 0 && size == 0;
                return self.copy_up_file(norm, trunc_zero).await;
            }
            ConflictLookup::PassThrough => {}
        }
        let Some(entry) = self.lookup_base_only(norm).await? else {
            return Err(libc::ENOENT);
        };
        if entry.kind == TreeEntryKind::Tree {
            if (valid & FATTR_SIZE) != 0 {
                return Err(libc::EISDIR);
            }
            fs::create_dir_all(&upper_full).map_err(io_to_errno)?;
            self.record_upper_path(norm);
            self.clear_whiteout(norm);
            return Ok(upper_full);
        }
        let trunc_zero = (valid & FATTR_SIZE) != 0 && size == 0;
        self.copy_up_file(norm, trunc_zero).await
    }

    /// Opens an existing file (read-only base or local upper / COW).
    pub async fn open_file(&self, rel_path: &str, flags: u32) -> Result<u64, i32> {
        let norm = rel_path.trim_matches('/');
        let accmode = (flags as i32) & libc::O_ACCMODE;
        let is_write = accmode == libc::O_WRONLY
            || accmode == libc::O_RDWR
            || (flags as i32 & libc::O_TRUNC) != 0
            || (flags as i32 & libc::O_APPEND) != 0;

        if is_jj_meta_path(norm) {
            let upper_full = self.upper_path(norm);
            return self.open_upper_file(norm, &upper_full, flags, is_write);
        }

        if self.has_upper_path(norm) {
            let upper_full = self.upper_path(norm);
            if path_exists_nofollow(&upper_full) {
                return self.open_upper_file(norm, &upper_full, flags, is_write);
            }
        }

        if self.is_hidden_from_base(norm) {
            return Err(libc::ENOENT);
        }

        if is_write {
            let trunc_zero = (flags as i32 & libc::O_TRUNC) != 0;
            let full = self.copy_up_file(norm, trunc_zero).await?;
            if trunc_zero {
                self.record_mutation_if_tracked(norm, false);
            }
            return self.open_upper_file(norm, &full, flags, true);
        }

        // Pure read-only open: serve materialized conflict overlay entries directly from memory
        // (ZERO network RPCs and ZERO write-journal mutations!).
        let (conflict_gen, conflict_lookup) = {
            let b = self.base.lock();
            (b.generation, b.conflicts.lookup(norm))
        };
        match conflict_lookup {
            ConflictLookup::Entry(ConflictOverlayKind::File { data, .. }) => {
                if norm == ".gitignore" || norm == ".jjignore" {
                    if let Ok(text) = std::str::from_utf8(data.as_slice()) {
                        self.ignore.update_cached_base_rules(text);
                    }
                }
                let fh = self.alloc_fh(OpenFileHandle::BaseReadOnly {
                    data,
                    rel_path: norm.to_string(),
                    base_generation: conflict_gen,
                });
                return Ok(fh);
            }
            ConflictLookup::Entry(ConflictOverlayKind::Symlink { .. }) => {
                return Err(libc::ELOOP);
            }
            ConflictLookup::Entry(ConflictOverlayKind::Delete)
            | ConflictLookup::HiddenByAncestor => {
                return Err(libc::ENOENT);
            }
            ConflictLookup::VirtualDir => {
                return Err(libc::EISDIR);
            }
            ConflictLookup::PassThrough => {}
        }

        // Pure read-only open of a base file: lazily fetch blob bytes via ReadBlob / jj-cache!
        let (entry_gen, entry_opt) = self.lookup_base_only_with_gen(norm).await?;
        let Some(entry) = entry_opt else {
            return Err(libc::ENOENT);
        };
        if entry.kind == TreeEntryKind::Tree {
            return Err(libc::EISDIR);
        }
        let data = self.fetch_base_blob(&entry.object_id).await?;
        // Opportunistically feed cached base .gitignore / .jjignore into IgnoreFilter (zero extra
        // RPCs).
        if norm == ".gitignore" || norm == ".jjignore" {
            if let Ok(text) = std::str::from_utf8(data.as_slice()) {
                self.ignore.update_cached_base_rules(text);
            }
        }
        let fh = self.alloc_fh(OpenFileHandle::BaseReadOnly {
            data,
            rel_path: norm.to_string(),
            base_generation: entry_gen,
        });
        Ok(fh)
    }

    fn open_upper_file(
        &self,
        rel_path: &str,
        full: &Path,
        flags: u32,
        writable: bool,
    ) -> Result<u64, i32> {
        let clean_flags = (flags as i32) & !(libc::O_CREAT | libc::O_EXCL | libc::O_NOCTTY);
        let acc = clean_flags & libc::O_ACCMODE;
        let mut opts = OpenOptions::new();
        opts.read(acc == libc::O_RDONLY || acc == libc::O_RDWR)
            .write(acc == libc::O_WRONLY || acc == libc::O_RDWR)
            .append((clean_flags & libc::O_APPEND) != 0)
            .truncate((clean_flags & libc::O_TRUNC) != 0);
        let file = opts.open(full).map_err(io_to_errno)?;
        let truncated = (clean_flags & libc::O_TRUNC) != 0;
        if truncated && !is_jj_meta_path(rel_path) {
            self.upper_writes.fetch_add(1, Ordering::Relaxed);
            self.record_mutation_if_tracked(rel_path, false);
        }
        let fh = self.alloc_fh(OpenFileHandle::Upper {
            file,
            rel_path: rel_path.to_string(),
            writable,
            mutated: AtomicBool::new(truncated),
        });
        Ok(fh)
    }

    /// Creates and opens a new file strictly locally in `upper_dir` (ZERO network calls!).
    pub fn create_file(
        &self,
        parent_nodeid: u64,
        name: &str,
        flags: u32,
        mode: u32,
    ) -> Result<(u64, FuseAttr, u64), i32> {
        let rel = self.join_child_rel(parent_nodeid, name).ok_or(libc::EINVAL)?;
        let full = self.ensure_upper_parent(&rel)?;
        let clean_flags = (flags as i32) & !(libc::O_NOCTTY);
        let acc = clean_flags & libc::O_ACCMODE;
        let mut opts = OpenOptions::new();
        opts.create(true)
            .read(acc == libc::O_RDONLY || acc == libc::O_RDWR)
            .write(true)
            .truncate((clean_flags & libc::O_TRUNC) != 0)
            .append((clean_flags & libc::O_APPEND) != 0)
            .create_new((clean_flags & libc::O_EXCL) != 0)
            .mode(mode & 0o7777);
        let file = opts.open(&full).map_err(io_to_errno)?;
        self.clear_negative_entry(parent_nodeid, name);
        if !is_jj_meta_path(&rel) {
            self.record_upper_path(&rel);
            self.clear_whiteout(&rel);
            self.upper_writes.fetch_add(1, Ordering::Relaxed);
            self.record_mutation_if_tracked(&rel, false);
        }

        let meta = fs::symlink_metadata(&full).map_err(io_to_errno)?;
        let nodeid = self.intern_node(&rel);
        let attr = self.build_attr(nodeid, &ResolvedNode::Upper { full_path: full, meta });
        let fh = self.alloc_fh(OpenFileHandle::Upper {
            file,
            rel_path: rel,
            writable: true,
            mutated: AtomicBool::new(true),
        });
        Ok((nodeid, attr, fh))
    }

    /// Creates a regular file via `FUSE_MKNOD` strictly locally (ZERO network calls!).
    pub fn mknod_file(
        &self,
        parent_nodeid: u64,
        name: &str,
        mode: u32,
    ) -> Result<(u64, FuseAttr), i32> {
        if (mode & libc::S_IFMT) != 0 && (mode & libc::S_IFMT) != libc::S_IFREG {
            return Err(libc::EPERM);
        }
        let rel = self.join_child_rel(parent_nodeid, name).ok_or(libc::EINVAL)?;
        let full = self.ensure_upper_parent(&rel)?;
        let mut opts = OpenOptions::new();
        opts.create_new(true).write(true).mode(mode & 0o7777);
        opts.open(&full).map_err(io_to_errno)?;
        self.clear_negative_entry(parent_nodeid, name);
        if !is_jj_meta_path(&rel) {
            self.record_upper_path(&rel);
            self.clear_whiteout(&rel);
            self.upper_writes.fetch_add(1, Ordering::Relaxed);
            self.record_mutation_if_tracked(&rel, false);
        }

        let meta = fs::symlink_metadata(&full).map_err(io_to_errno)?;
        let nodeid = self.intern_node(&rel);
        let attr = self.build_attr(nodeid, &ResolvedNode::Upper { full_path: full, meta });
        Ok((nodeid, attr))
    }

    /// Creates a directory strictly locally in `upper_dir` (ZERO network calls!).
    pub fn mkdir(&self, parent_nodeid: u64, name: &str, mode: u32) -> Result<(u64, FuseAttr), i32> {
        let rel = self.join_child_rel(parent_nodeid, name).ok_or(libc::EINVAL)?;
        if is_jj_meta_path(&rel) {
            let full = self.upper_path(&rel);
            if path_exists_nofollow(&full) {
                return Err(libc::EEXIST);
            }
            fs::create_dir(&full).map_err(io_to_errno)?;
            let _ = fs::set_permissions(&full, fs::Permissions::from_mode(mode & 0o7777));
            self.clear_negative_entry(parent_nodeid, name);
            let meta = fs::symlink_metadata(&full).map_err(io_to_errno)?;
            let nodeid = self.intern_node(&rel);
            let attr = self.build_attr(nodeid, &ResolvedNode::Upper { full_path: full, meta });
            return Ok((nodeid, attr));
        }
        let full = self.ensure_upper_parent(&rel)?;
        if path_exists_nofollow(&full) {
            return Err(libc::EEXIST);
        }
        fs::create_dir(&full).map_err(io_to_errno)?;
        let _ = fs::set_permissions(&full, fs::Permissions::from_mode(mode & 0o7777));
        self.record_upper_path(&rel);
        self.clear_negative_entry(parent_nodeid, name);

        // Any newly created directory cannot have pre-existing base children (POSIX mkdir
        // rejects EEXIST if it existed in base), so mark it opaque to keep lookups inside it
        // 100% local (zero ReadTree RPCs, even when jj-server is offline).
        // Preserve any `deleted_leaves` entry at `rel` so file-replaced-by-directory still emits
        // the old file deletion in `snapshot_dirty`.
        {
            let mut m = self.muts.lock();
            m.whiteouts.remove(&rel);
            m.opaque_dirs.insert(rel.clone());
        }
        self.persist_meta();

        let meta = fs::symlink_metadata(&full).map_err(io_to_errno)?;
        let nodeid = self.intern_node(&rel);
        let attr = self.build_attr(nodeid, &ResolvedNode::Upper { full_path: full, meta });
        Ok((nodeid, attr))
    }

    /// Creates a symlink strictly locally in `upper_dir` (ZERO network calls!).
    pub fn symlink(
        &self,
        parent_nodeid: u64,
        name: &str,
        target: &str,
    ) -> Result<(u64, FuseAttr), i32> {
        let rel = self.join_child_rel(parent_nodeid, name).ok_or(libc::EINVAL)?;
        let full = self.ensure_upper_parent(&rel)?;
        std::os::unix::fs::symlink(target, &full).map_err(io_to_errno)?;
        self.clear_negative_entry(parent_nodeid, name);
        if !is_jj_meta_path(&rel) {
            self.record_upper_path(&rel);
            self.clear_whiteout(&rel);
            self.upper_writes.fetch_add(1, Ordering::Relaxed);
            self.record_mutation_if_tracked(&rel, false);
        }

        let meta = fs::symlink_metadata(&full).map_err(io_to_errno)?;
        let nodeid = self.intern_node(&rel);
        let attr = self.build_attr(nodeid, &ResolvedNode::Upper { full_path: full, meta });
        Ok((nodeid, attr))
    }

    /// Unlinks a file or symlink strictly locally with whiteout recording (ZERO network calls!).
    pub fn unlink(&self, parent_nodeid: u64, name: &str) -> Result<(), i32> {
        let rel = self.join_child_rel(parent_nodeid, name).ok_or(libc::EINVAL)?;
        let full = self.upper_path(&rel);
        if is_jj_meta_path(&rel) {
            let meta = fs::symlink_metadata(&full).map_err(io_to_errno)?;
            if meta.is_dir() {
                return Err(libc::EISDIR);
            }
            fs::remove_file(&full).map_err(io_to_errno)?;
            return Ok(());
        }
        if let Ok(meta) = fs::symlink_metadata(&full) {
            if meta.is_dir() {
                return Err(libc::EISDIR);
            }
            fs::remove_file(&full).map_err(io_to_errno)?;
        }
        self.remove_upper_path(&rel);
        self.add_whiteout(&rel, false, true);
        self.upper_writes.fetch_add(1, Ordering::Relaxed);
        self.record_mutation_if_tracked(&rel, false);
        Ok(())
    }

    /// Removes an empty directory (checking merged upper+base emptiness).
    pub async fn rmdir(&self, parent_nodeid: u64, name: &str) -> Result<(), i32> {
        let rel = self.join_child_rel(parent_nodeid, name).ok_or(libc::EINVAL)?;
        if is_jj_meta_path(&rel) {
            let full = self.upper_path(&rel);
            fs::remove_dir(&full).map_err(io_to_errno)?;
            return Ok(());
        }
        let dir_nodeid = self.intern_node(&rel);
        let entries = self.read_dir_entries(dir_nodeid, &rel).await?;
        if entries.iter().any(|e| e.name != "." && e.name != "..") {
            return Err(libc::ENOTEMPTY);
        }
        let full = self.upper_path(&rel);
        if let Ok(meta) = fs::symlink_metadata(&full) {
            if !meta.is_dir() {
                return Err(libc::ENOTDIR);
            }
            fs::remove_dir(&full).map_err(io_to_errno)?;
        }
        self.remove_upper_subtree(&rel);
        self.add_whiteout(&rel, true, false);
        Ok(())
    }

    /// Collects all non-whited-out base leaf file/symlink paths recursively under `rel_dir`.
    async fn collect_base_leaf_paths(
        &self,
        rel_dir: &str,
    ) -> Result<Vec<(String, BaseEntry)>, i32> {
        let norm = rel_dir.trim_matches('/');
        if self.is_dir_opaque(norm) {
            return Ok(Vec::new());
        }
        let Some(root_entry) = self.lookup_base_only(norm).await? else {
            return Ok(Vec::new());
        };
        if root_entry.kind != TreeEntryKind::Tree {
            return Ok(Vec::new());
        }
        let mut stack = vec![(norm.to_string(), root_entry.object_id)];
        let mut leaves = Vec::new();
        while let Some((dir_path, tid)) = stack.pop() {
            let entries = self.fetch_base_tree(&tid).await?;
            for (name, ent) in entries.iter() {
                let child = format!("{dir_path}/{name}");
                if self.is_hidden_from_base(&child) {
                    continue;
                }
                if matches!(
                    self.lookup_conflict(&child),
                    ConflictLookup::Entry(_) | ConflictLookup::HiddenByAncestor
                ) {
                    continue;
                }
                if ent.kind == TreeEntryKind::Tree {
                    if !self.is_dir_opaque(&child) {
                        stack.push((child, ent.object_id.clone()));
                    }
                } else {
                    leaves.push((child, ent.clone()));
                }
            }
        }
        Ok(leaves)
    }

    /// Collects all non-whited-out read-only conflict overlay leaf paths under `rel_dir`.
    fn collect_conflict_leaf_paths(&self, rel_dir: &str) -> Vec<String> {
        let norm = rel_dir.trim_matches('/');
        if self.is_dir_opaque(norm) {
            return Vec::new();
        }
        let prefix = format!("{norm}/");
        let candidates: Vec<String> = {
            let base = self.base.lock();
            base.conflicts
                .entries
                .iter()
                .filter_map(|(p, kind)| {
                    (!matches!(kind, ConflictOverlayKind::Delete) && p.starts_with(&prefix))
                        .then(|| p.clone())
                })
                .collect()
        };
        candidates.into_iter().filter(|p| !self.is_hidden_from_base(p)).collect()
    }

    /// Renames a file, symlink, or directory within the overlay, preserving content and
    /// journaling all affected source/destination paths.
    pub async fn rename(
        &self,
        old_parent: u64,
        old_name: &str,
        new_parent: u64,
        new_name: &str,
        noreplace: bool,
    ) -> Result<(), i32> {
        let old_rel = self.join_child_rel(old_parent, old_name).ok_or(libc::EINVAL)?;
        let new_rel = self.join_child_rel(new_parent, new_name).ok_or(libc::EINVAL)?;
        if old_rel == new_rel {
            return Ok(());
        }

        // Fast direct passthrough for atomic renames inside `.jj/` (lock files, metadata
        // state updates, temp-file persists): zero RPCs, zero whiteouts, zero journal entries.
        if is_jj_meta_path(&old_rel) && is_jj_meta_path(&new_rel) {
            let old_upper = self.upper_path(&old_rel);
            let new_upper = self.upper_path(&new_rel);
            if !path_exists_nofollow(&old_upper) {
                return Err(libc::ENOENT);
            }
            rename_upper_file_or_dir(&old_upper, &new_upper, noreplace)?;
            self.clear_negative_entry(new_parent, new_name);
            self.inodes.lock().rename_prefix(&old_rel, &new_rel);
            return Ok(());
        }

        if noreplace && self.resolve_node(&new_rel).await.is_ok() {
            return Err(libc::EEXIST);
        }

        let src_node = self.resolve_node(&old_rel).await?;
        let is_dir = match &src_node {
            ResolvedNode::Upper { meta, .. } => meta.is_dir(),
            ResolvedNode::BaseRoot | ResolvedNode::ConflictDir => true,
            ResolvedNode::ConflictFile { .. } | ResolvedNode::ConflictSymlink { .. } => false,
            ResolvedNode::Base(e) => e.kind == TreeEntryKind::Tree,
        };

        if !is_dir {
            // Ensure source exists in upper_dir (copy-up if base-only) before moving locally.
            // Use `symlink_metadata` (nofollow) so dangling / base-target symlinks in upper_dir
            // are recognized without falling through to `copy_up_file`.
            let old_upper = self.upper_path(&old_rel);
            if !path_exists_nofollow(&old_upper) {
                self.copy_up_file(&old_rel, false).await?;
            }
            let new_upper = self.ensure_upper_parent(&new_rel)?;
            if path_is_dir_nofollow(&new_upper) {
                return Err(libc::EISDIR);
            }
            rename_upper_file_or_dir(&old_upper, &new_upper, noreplace)?;
            self.remove_upper_path(&old_rel);
            if !is_jj_meta_path(&new_rel) {
                self.record_upper_path(&new_rel);
            }
            self.clear_negative_entry(new_parent, new_name);
            self.add_whiteout(&old_rel, false, true);
            self.clear_whiteout(&new_rel);
            self.inodes.lock().rename_prefix(&old_rel, &new_rel);
            self.upper_writes.fetch_add(1, Ordering::Relaxed);
            self.record_mutation_if_tracked(&old_rel, false);
            self.record_mutation_if_tracked(&new_rel, false);
            return Ok(());
        }

        // Directory rename: copy up any remaining base leaves under old_rel into upper_dir first,
        // then move the merged directory to new_rel and whiteout old_rel + all old leaf paths.
        let base_leaves = self.collect_base_leaf_paths(&old_rel).await?;
        let conflict_leaves = self.collect_conflict_leaf_paths(&old_rel);
        let mut old_leaf_paths: Vec<String> = Vec::new();
        for (leaf_rel, _) in &base_leaves {
            old_leaf_paths.push(leaf_rel.clone());
            if !path_exists_nofollow(&self.upper_path(leaf_rel)) {
                self.copy_up_file(leaf_rel, false).await?;
            }
        }
        for leaf_rel in &conflict_leaves {
            old_leaf_paths.push(leaf_rel.clone());
            if !path_exists_nofollow(&self.upper_path(leaf_rel)) {
                self.copy_up_file(leaf_rel, false).await?;
            }
        }
        // Also collect any upper-only leaf paths under old_rel.
        let old_upper = self.upper_path(&old_rel);
        if path_exists_nofollow(&old_upper) {
            collect_upper_leaves(&old_upper, &old_rel, &mut old_leaf_paths);
        } else {
            fs::create_dir_all(&old_upper).map_err(io_to_errno)?;
            self.record_upper_path(&old_rel);
        }

        let new_upper = self.ensure_upper_parent(&new_rel)?;
        if path_exists_nofollow(&new_upper) {
            if !path_is_dir_nofollow(&new_upper) {
                return Err(libc::ENOTDIR);
            }
            let _ = fs::remove_dir(&new_upper);
        }
        rename_upper_file_or_dir(&old_upper, &new_upper, noreplace)?;
        self.refresh_upper_paths();
        self.clear_negative_entry(new_parent, new_name);
        self.add_whiteout(&old_rel, true, false);
        self.clear_whiteout(&new_rel);

        let prefix = format!("{old_rel}/");
        let mut seen = HashSet::new();
        let mut unique_leaves = Vec::new();
        for leaf in old_leaf_paths {
            if seen.insert(leaf.clone()) {
                unique_leaves.push(leaf);
            }
        }
        {
            let mut m = self.muts.lock();
            if !is_jj_meta_path(&new_rel) {
                m.opaque_dirs.insert(new_rel.clone());
            }
            for leaf in &unique_leaves {
                if !is_jj_meta_path(leaf) {
                    m.deleted_leaves.insert(leaf.clone());
                }
                if let Some(rest) = leaf.strip_prefix(&prefix) {
                    let moved = format!("{new_rel}/{rest}");
                    if !is_jj_meta_path(&moved) {
                        m.whiteouts.remove(&moved);
                        m.deleted_leaves.remove(&moved);
                    }
                }
            }
        }
        self.persist_meta();
        self.inodes.lock().rename_prefix(&old_rel, &new_rel);

        for leaf in &unique_leaves {
            self.record_mutation_if_tracked(leaf, false);
            if let Some(rest) = leaf.strip_prefix(&prefix) {
                let moved = format!("{new_rel}/{rest}");
                self.record_mutation_if_tracked(&moved, false);
            }
        }
        self.upper_writes.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Creates a hard link (`FUSE_LINK`), supporting fast direct `.jj/` passthrough (used by
    /// `tempfile::NamedTempFile::persist_noclobber`) as well as overlay copy-up links.
    pub async fn hard_link(
        &self,
        old_nodeid: u64,
        new_parent: u64,
        new_name: &str,
    ) -> Result<(u64, FuseAttr), i32> {
        let old_rel = self.node_path(old_nodeid).ok_or(libc::ENOENT)?;
        let new_rel = self.join_child_rel(new_parent, new_name).ok_or(libc::EINVAL)?;
        if is_jj_meta_path(&old_rel) && is_jj_meta_path(&new_rel) {
            let old_full = self.upper_path(&old_rel);
            let new_full = self.upper_path(&new_rel);
            fs::hard_link(&old_full, &new_full).map_err(io_to_errno)?;
            self.clear_negative_entry(new_parent, new_name);
            let meta = fs::symlink_metadata(&new_full).map_err(io_to_errno)?;
            let id = self.intern_node(&new_rel);
            let attr = self.build_attr(id, &ResolvedNode::Upper { full_path: new_full, meta });
            return Ok((id, attr));
        }

        let old_full = self.copy_up_file(&old_rel, false).await?;
        let new_full = self.ensure_upper_parent(&new_rel)?;
        fs::hard_link(&old_full, &new_full).map_err(io_to_errno)?;
        self.clear_negative_entry(new_parent, new_name);
        if !is_jj_meta_path(&new_rel) {
            self.record_upper_path(&new_rel);
            self.clear_whiteout(&new_rel);
            self.upper_writes.fetch_add(1, Ordering::Relaxed);
            self.record_mutation_if_tracked(&new_rel, false);
        }
        let meta = fs::symlink_metadata(&new_full).map_err(io_to_errno)?;
        let id = self.intern_node(&new_rel);
        let attr = self.build_attr(id, &ResolvedNode::Upper { full_path: new_full, meta });
        Ok((id, attr))
    }

    /// Performs synchronous local `pwrite` on an open upper file handle (ZERO network I/O!).
    pub fn write_fh(&self, fh: u64, offset: u64, data: &[u8]) -> Result<u32, i32> {
        let handle = self.get_fh(fh).ok_or(libc::EBADF)?;
        match handle.as_ref() {
            OpenFileHandle::Upper { file, rel_path, mutated, .. } => {
                let fd = file.as_raw_fd();
                let rc = unsafe {
                    libc::pwrite(
                        fd,
                        data.as_ptr() as *const libc::c_void,
                        data.len(),
                        offset as libc::off_t,
                    )
                };
                if rc < 0 {
                    return Err(io::Error::last_os_error().raw_os_error().unwrap_or(libc::EIO));
                }
                mutated.store(true, Ordering::Relaxed);
                if !is_jj_meta_path(rel_path) {
                    self.upper_writes.fetch_add(1, Ordering::Relaxed);
                    self.record_mutation_if_tracked(rel_path, false);
                }
                Ok(rc as u32)
            }
            OpenFileHandle::BaseReadOnly { .. } => Err(libc::EBADF),
        }
    }

    /// Performs synchronous `pread` on either an open upper file handle or an in-memory base blob.
    pub fn read_fh(&self, fh: u64, offset: u64, size: u32) -> Result<Vec<u8>, i32> {
        let handle = self.get_fh(fh).ok_or(libc::EBADF)?;
        match handle.as_ref() {
            OpenFileHandle::Upper { file, .. } => {
                let mut buf = vec![0u8; size as usize];
                let fd = file.as_raw_fd();
                let rc = unsafe {
                    libc::pread(
                        fd,
                        buf.as_mut_ptr() as *mut libc::c_void,
                        buf.len(),
                        offset as libc::off_t,
                    )
                };
                if rc < 0 {
                    return Err(io::Error::last_os_error().raw_os_error().unwrap_or(libc::EIO));
                }
                buf.truncate(rc as usize);
                Ok(buf)
            }
            OpenFileHandle::BaseReadOnly { data, .. } => {
                let start = (offset as usize).min(data.len());
                let end = start.saturating_add(size as usize).min(data.len());
                Ok(data[start..end].to_vec())
            }
        }
    }

    pub fn fsync_fh(&self, fh: u64, datasync: bool) -> Result<(), i32> {
        let handle = self.get_fh(fh).ok_or(libc::EBADF)?;
        if let OpenFileHandle::Upper { file, rel_path, mutated, .. } = handle.as_ref() {
            let res = if datasync { file.sync_data() } else { file.sync_all() };
            res.map_err(io_to_errno)?;
            if mutated.load(Ordering::Relaxed) {
                self.record_mutation_if_tracked(rel_path, false);
            }
        }
        Ok(())
    }

    pub fn fallocate_fh(&self, fh: u64, mode: i32, offset: u64, length: u64) -> Result<(), i32> {
        let handle = self.get_fh(fh).ok_or(libc::EBADF)?;
        match handle.as_ref() {
            OpenFileHandle::Upper { file, rel_path, mutated, .. } => {
                let rc = unsafe {
                    libc::fallocate(
                        file.as_raw_fd(),
                        mode,
                        offset as libc::off_t,
                        length as libc::off_t,
                    )
                };
                if rc != 0 {
                    return Err(io::Error::last_os_error()
                        .raw_os_error()
                        .unwrap_or(libc::EOPNOTSUPP));
                }
                mutated.store(true, Ordering::Relaxed);
                self.upper_writes.fetch_add(1, Ordering::Relaxed);
                self.record_mutation_if_tracked(rel_path, false);
                Ok(())
            }
            OpenFileHandle::BaseReadOnly { .. } => Err(libc::EBADF),
        }
    }

    pub fn release_fh(&self, fh: u64) {
        if let Some(handle) = self.free_fh(fh) {
            match handle.as_ref() {
                OpenFileHandle::Upper { rel_path, writable, mutated, .. } => {
                    if *writable && mutated.load(Ordering::Relaxed) {
                        self.record_mutation_if_tracked(rel_path, false);
                    }
                }
                OpenFileHandle::BaseReadOnly { rel_path, base_generation, .. } => {
                    let id = self.inodes.lock().get_id(rel_path);
                    if let Some(id) = id {
                        if !self.has_upper_path(rel_path) {
                            let mut kc = self.keep_cache_inodes.lock();
                            if *base_generation == kc.generation
                                && kc.inodes.len() < MAX_KEEP_CACHE_INODES
                            {
                                kc.inodes.insert(id);
                            }
                        }
                    }
                }
            }
        }
    }

    /// Builds a `ChangeEntry` for the background uploader directly from local `upper_dir` /
    /// whiteout state (NEVER re-enters FUSE, NEVER reads mountpoint!).
    pub fn build_change_entry_for_path(
        &self,
        rel_path: &str,
        seq: i64,
    ) -> Result<Option<ChangeEntry>> {
        let norm = rel_path.trim_matches('/');
        if norm.is_empty() || self.ignore.is_ignored(norm, false) {
            return Ok(None);
        }
        let full = self.upper_path(norm);
        match fs::symlink_metadata(&full) {
            Ok(meta) => {
                if meta.is_dir() {
                    return Ok(None);
                }
                if meta.file_type().is_symlink() {
                    let target = fs::read_link(&full)
                        .with_context(|| format!("readlink upper {}", full.display()))?;
                    return Ok(Some(ChangeEntry {
                        path: norm.to_string(),
                        kind: ChangeKind::Symlink as i32,
                        content: Vec::new(),
                        symlink_target: target.to_string_lossy().into_owned(),
                        executable: false,
                        seq,
                    }));
                }
                let content =
                    fs::read(&full).with_context(|| format!("read upper {}", full.display()))?;
                let executable = (meta.mode() & 0o111) != 0;
                let kind = if executable {
                    ChangeKind::Executable as i32
                } else {
                    ChangeKind::File as i32
                };
                Ok(Some(ChangeEntry {
                    path: norm.to_string(),
                    kind,
                    content,
                    symlink_target: String::new(),
                    executable,
                    seq,
                }))
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Some(ChangeEntry {
                path: norm.to_string(),
                kind: ChangeKind::Delete as i32,
                content: Vec::new(),
                symlink_target: String::new(),
                executable: false,
                seq,
            })),
            Err(e) => Err(e).with_context(|| format!("stat upper {}", full.display())),
        }
    }

    /// Captures a consistent, O(dirty entries) snapshot of all non-`.jj` dirty overlay files,
    /// executables, symlinks, and leaf deletions, sorted lexicographically by repo-relative path.
    pub fn snapshot_dirty(&self) -> Result<DirtySnapshot> {
        let (base_tree_id, base_commit_id, base_generation, deleted_leaves, upper_entries) = {
            let base = self.base.lock();
            let muts = self.muts.lock();
            let _up = self.upper_paths.lock();

            let mut upper_entries = Vec::new();
            collect_dirty_upper_entries(&self.upper_dir, "", &mut upper_entries);
            let deleted: Vec<String> = muts.deleted_leaves.iter().cloned().collect();
            (
                base.tree_id.clone(),
                base.commit_id.clone(),
                base.generation,
                deleted,
                upper_entries,
            )
        };

        let mut by_path: BTreeMap<String, WireDirtyEntry> = BTreeMap::new();
        for rel in deleted_leaves {
            let norm = rel.trim_matches('/');
            if norm.is_empty() || is_jj_meta_path(norm) || is_git_meta_path(norm) {
                continue;
            }
            by_path.insert(
                norm.to_string(),
                WireDirtyEntry {
                    path: norm.to_string(),
                    kind: DirtyEntryKind::Delete,
                    upper_path: None,
                    size_bytes: None,
                    executable: None,
                    content_b64: None,
                    symlink_target: None,
                },
            );
        }

        for (rel, full_path, meta) in upper_entries {
            if meta.file_type().is_symlink() {
                let target = fs::read_link(&full_path)
                    .with_context(|| format!("readlink dirty upper entry {}", full_path.display()))?;
                by_path.insert(
                    rel.clone(),
                    WireDirtyEntry {
                        path: rel,
                        kind: DirtyEntryKind::Symlink,
                        upper_path: None,
                        size_bytes: None,
                        executable: None,
                        content_b64: None,
                        symlink_target: Some(target.to_string_lossy().into_owned()),
                    },
                );
            } else if meta.is_file() {
                let executable = (meta.mode() & 0o111) != 0;
                let kind =
                    if executable { DirtyEntryKind::Executable } else { DirtyEntryKind::File };
                by_path.insert(
                    rel.clone(),
                    WireDirtyEntry {
                        path: rel,
                        kind,
                        upper_path: Some(full_path.to_string_lossy().into_owned()),
                        size_bytes: Some(meta.len()),
                        executable: Some(executable),
                        content_b64: None,
                        symlink_target: None,
                    },
                );
            }
        }

        Ok(DirtySnapshot {
            base_tree_id,
            base_commit_id,
            base_generation,
            dirty_entries: by_path.into_values().collect(),
        })
    }

    /// Atomically clears all non-`.jj` dirty overlay files, directories, whiteouts, opaque dirs,
    /// deleted leaves, and pending write-journal paths (PRESERVING `upper_dir/.jj/**`) without
    /// changing `base_tree_id`. Returns `(base_generation, fuse_notify_inval_packets)`.
    pub fn clear_dirty(&self) -> (u64, Vec<Vec<u8>>) {
        let (base_gen, extra_inval_paths, persisted_payload) = {
            let base = self.base.lock();
            let mut m = self.muts.lock();
            let mut up = self.upper_paths.lock();

            let mut paths: HashSet<String> = HashSet::new();
            paths.extend(m.whiteouts.iter().filter(|p| !is_jj_meta_path(p)).cloned());
            paths.extend(m.opaque_dirs.iter().filter(|p| !is_jj_meta_path(p)).cloned());
            paths.extend(m.deleted_leaves.iter().filter(|p| !is_jj_meta_path(p)).cloned());
            paths.extend(up.iter().filter(|p| !is_jj_meta_path(p)).cloned());

            m.whiteouts.retain(|p| is_jj_meta_path(p));
            m.opaque_dirs.retain(|p| is_jj_meta_path(p));
            m.deleted_leaves.retain(|p| is_jj_meta_path(p));
            let payload = Self::snapshot_persisted_meta(&m);

            clear_non_jj_upper_dir(&self.upper_dir);
            up.clear();
            collect_all_upper_paths(&self.upper_dir, "", &mut up);
            self.journal.clear_dirty();

            (base.generation, paths, payload)
        };

        self.write_persisted_meta(&persisted_payload);
        self.keep_cache_inodes.lock().inodes.clear();

        let neg_entries: Vec<(u64, String)> = {
            let mut neg = self.negative_entries.lock();
            neg.entries.drain().map(|(k, _)| k).collect()
        };

        let packets = self.build_invalidation_packets(neg_entries, extra_inval_paths, true);
        (base_gen, packets)
    }

    /// Atomically swaps the read-only base tree & commit WITHOUT fetching any tree or blob bytes,
    /// clearing any previous read-only conflict overlay entries.
    pub fn swap_base(
        &self,
        new_tree_id: String,
        new_commit_id: Option<String>,
    ) -> (u64, Vec<Vec<u8>>) {
        self.swap_base_with_options(new_tree_id, new_commit_id, Vec::new(), false)
    }

    /// Atomically swaps the read-only base tree, commit, and read-only conflict overlay layer
    /// WITHOUT fetching any tree or blob bytes and WITHOUT dirtying the write journal!
    ///
    /// Clean, non-ignored upper entries and whiteouts (already flushed to the server) are pruned
    /// so the new base tree and conflict overlay become immediately visible, while ignored build
    /// artifacts and any still-dirty un-flushed edits are preserved intact. Returns kernel
    /// invalidation packets to send over `/dev/fuse`.
    pub fn swap_base_with_conflicts(
        &self,
        new_tree_id: String,
        new_commit_id: Option<String>,
        conflict_overlays: Vec<ConflictOverlayEntry>,
    ) -> (u64, Vec<Vec<u8>>) {
        self.swap_base_with_options(new_tree_id, new_commit_id, conflict_overlays, false)
    }

    /// Atomically swaps the read-only base tree, commit, and conflict overlays, optionally clearing
    /// ALL non-`.jj` dirty upper files, directories, whiteouts, opaque dirs, and journal entries
    /// (preserving `upper_dir/.jj/**`) when `clear_dirty` is `true`.
    pub fn swap_base_with_options(
        &self,
        new_tree_id: String,
        new_commit_id: Option<String>,
        conflict_overlays: Vec<ConflictOverlayEntry>,
        clear_dirty: bool,
    ) -> (u64, Vec<Vec<u8>>) {
        let norm_tree = normalize_tree_id(&new_tree_id);
        let new_conflicts = ConflictOverlayState::from_entries(conflict_overlays);
        let (new_gen, extra_inval_paths, persisted_payload) = {
            let mut base = self.base.lock();
            let mut m = self.muts.lock();
            let mut up = self.upper_paths.lock();

            let mut paths: HashSet<String> = base.conflicts.entries.keys().cloned().collect();
            paths.extend(base.conflicts.virtual_dirs.iter().cloned());
            paths.extend(new_conflicts.entries.keys().cloned());
            paths.extend(new_conflicts.virtual_dirs.iter().cloned());

            if clear_dirty {
                paths.extend(m.whiteouts.iter().filter(|p| !is_jj_meta_path(p)).cloned());
                paths.extend(m.opaque_dirs.iter().filter(|p| !is_jj_meta_path(p)).cloned());
                paths.extend(m.deleted_leaves.iter().filter(|p| !is_jj_meta_path(p)).cloned());
                paths.extend(up.iter().filter(|p| !is_jj_meta_path(p)).cloned());

                m.whiteouts.retain(|p| is_jj_meta_path(p));
                m.opaque_dirs.retain(|p| is_jj_meta_path(p));
                m.deleted_leaves.retain(|p| is_jj_meta_path(p));
                clear_non_jj_upper_dir(&self.upper_dir);
                up.clear();
                collect_all_upper_paths(&self.upper_dir, "", &mut up);
                self.journal.clear_dirty();
            } else {
                m.whiteouts
                    .retain(|p| self.journal.is_dirty(p) || self.ignore.is_ignored(p, false));
                m.opaque_dirs
                    .retain(|p| self.journal.is_dirty(p) || self.ignore.is_ignored(p, true));
                m.deleted_leaves
                    .retain(|p| self.journal.is_dirty(p) || self.ignore.is_ignored(p, false));
                prune_clean_upper_files(&self.upper_dir, "", &self.journal, &self.ignore);
                up.clear();
                collect_all_upper_paths(&self.upper_dir, "", &mut up);
            }
            let payload = Self::snapshot_persisted_meta(&m);

            base.tree_id = norm_tree.clone();
            if let Some(cid) = new_commit_id {
                if !cid.trim().is_empty() {
                    base.commit_id = cid.trim().to_string();
                }
            }
            base.conflicts = new_conflicts;
            base.generation += 1;
            (base.generation, paths, payload)
        };

        self.inodes.lock().clear_base_trees(new_gen, norm_tree);
        {
            let mut kc = self.keep_cache_inodes.lock();
            kc.generation = new_gen;
            kc.inodes.clear();
        }
        self.write_persisted_meta(&persisted_payload);

        let neg_entries: Vec<(u64, String)> = {
            let mut neg = self.negative_entries.lock();
            neg.generation = new_gen;
            neg.entries.drain().map(|(k, _)| k).collect()
        };

        let packets = self.build_invalidation_packets(neg_entries, extra_inval_paths, clear_dirty);
        (new_gen, packets)
    }

    fn build_invalidation_packets(
        &self,
        neg_entries: Vec<(u64, String)>,
        extra_inval_paths: HashSet<String>,
        cleared_all_non_jj: bool,
    ) -> Vec<Vec<u8>> {
        let should_skip = |rel: &str| -> bool {
            if is_jj_meta_path(rel) {
                return true;
            }
            if cleared_all_non_jj {
                false
            } else {
                self.ignore.is_ignored(rel, false) || self.ignore.is_ignored(rel, true)
            }
        };

        let targets = self.inodes.lock().snapshot_invalidation_targets();
        let mut invalidated_rels: HashSet<String> = HashSet::with_capacity(targets.len());
        let mut packets =
            Vec::with_capacity(targets.len() * 2 + extra_inval_paths.len() + neg_entries.len() + 1);
        packets.push(encode_notify_inval_inode(FUSE_ROOT_ID, 0, 0));
        for (parent_ino, child_name) in neg_entries {
            packets.push(encode_notify_inval_entry(parent_ino, &child_name));
        }
        for (ino, rel) in targets {
            if should_skip(&rel) {
                continue;
            }
            let (parent_ino, child_name) = match rel.rsplit_once('/') {
                Some((parent_rel, name)) => (self.intern_node(parent_rel), name),
                None => (FUSE_ROOT_ID, rel.as_str()),
            };
            packets.push(encode_notify_inval_entry(parent_ino, child_name));
            packets.push(encode_notify_inval_inode(ino, 0, 0));
            invalidated_rels.insert(rel);
        }
        for rel in extra_inval_paths {
            if invalidated_rels.contains(&rel) || should_skip(&rel) {
                continue;
            }
            let (parent_ino_opt, child_name) = match rel.rsplit_once('/') {
                Some((parent_rel, name)) => (self.inodes.lock().get_id(parent_rel), name),
                None => (Some(FUSE_ROOT_ID), rel.as_str()),
            };
            if let Some(parent_ino) = parent_ino_opt {
                packets.push(encode_notify_inval_entry(parent_ino, child_name));
            }
        }
        packets
    }
}

fn normalize_tree_id(raw: &str) -> String {
    let trimmed = raw.trim().to_ascii_lowercase();
    if trimmed.is_empty() {
        EMPTY_TREE_SHA1_HEX.to_string()
    } else {
        trimmed
    }
}

pub(crate) fn is_jj_meta_path(norm: &str) -> bool {
    norm == ".jj" || norm.starts_with(".jj/")
}

fn is_git_meta_path(norm: &str) -> bool {
    norm == ".git" || norm.starts_with(".git/")
}

fn rename_upper_file_or_dir(old_upper: &Path, new_upper: &Path, noreplace: bool) -> Result<(), i32> {
    if noreplace {
        if let (Ok(old_c), Ok(new_c)) = (
            CString::new(old_upper.as_os_str().as_bytes()),
            CString::new(new_upper.as_os_str().as_bytes()),
        ) {
            let rc = unsafe {
                libc::syscall(
                    libc::SYS_renameat2,
                    libc::AT_FDCWD,
                    old_c.as_ptr(),
                    libc::AT_FDCWD,
                    new_c.as_ptr(),
                    RENAME_NOREPLACE as libc::c_uint,
                )
            };
            if rc == 0 {
                return Ok(());
            }
            let err = io::Error::last_os_error();
            if err.raw_os_error() != Some(libc::ENOSYS)
                && err.raw_os_error() != Some(libc::EINVAL)
            {
                return Err(io_to_errno(err));
            }
        }
        if path_exists_nofollow(new_upper) {
            return Err(libc::EEXIST);
        }
    }
    fs::rename(old_upper, new_upper).map_err(io_to_errno)
}

fn collect_dirty_upper_entries(
    dir: &Path,
    rel_prefix: &str,
    out: &mut Vec<(String, PathBuf, fs::Metadata)>,
) {
    let Ok(rd) = fs::read_dir(dir) else {
        return;
    };
    for ent in rd.flatten() {
        let name = ent.file_name().to_string_lossy().into_owned();
        let child_rel = if rel_prefix.is_empty() { name } else { format!("{rel_prefix}/{name}") };
        if is_jj_meta_path(&child_rel) || is_git_meta_path(&child_rel) {
            continue;
        }
        let path = ent.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.is_dir() {
            collect_dirty_upper_entries(&path, &child_rel, out);
        } else {
            out.push((child_rel, path, meta));
        }
    }
}

fn make_tree_writable(dir: &Path) {
    let _ = fs::set_permissions(dir, fs::Permissions::from_mode(0o700));
    let Ok(rd) = fs::read_dir(dir) else {
        return;
    };
    for ent in rd.flatten() {
        let path = ent.path();
        if let Ok(meta) = fs::symlink_metadata(&path) {
            if meta.is_dir() {
                make_tree_writable(&path);
            }
        }
    }
}

fn remove_path_force(path: &Path) {
    let Ok(meta) = fs::symlink_metadata(path) else {
        return;
    };
    if meta.is_dir() {
        if fs::remove_dir_all(path).is_err() {
            make_tree_writable(path);
            let _ = fs::remove_dir_all(path);
        }
    } else {
        let _ = fs::remove_file(path);
    }
}

fn clear_non_jj_upper_dir(upper_dir: &Path) {
    let Ok(rd) = fs::read_dir(upper_dir) else {
        return;
    };
    for ent in rd.flatten() {
        if ent.file_name().to_string_lossy() == ".jj" {
            continue;
        }
        remove_path_force(&ent.path());
    }
}

fn collect_all_upper_paths(dir: &Path, rel_prefix: &str, out: &mut HashSet<String>) {
    let Ok(rd) = fs::read_dir(dir) else {
        return;
    };
    for ent in rd.flatten() {
        let name = ent.file_name().to_string_lossy().into_owned();
        let child_rel = if rel_prefix.is_empty() { name } else { format!("{rel_prefix}/{name}") };
        out.insert(child_rel.clone());
        if let Ok(meta) = fs::symlink_metadata(ent.path()) {
            if meta.is_dir() {
                collect_all_upper_paths(&ent.path(), &child_rel, out);
            }
        }
    }
}

fn collect_upper_leaves(dir: &Path, rel_prefix: &str, out: &mut Vec<String>) {
    let Ok(rd) = fs::read_dir(dir) else {
        return;
    };
    for ent in rd.flatten() {
        let name = ent.file_name().to_string_lossy().into_owned();
        let child_rel = if rel_prefix.is_empty() { name } else { format!("{rel_prefix}/{name}") };
        if let Ok(meta) = fs::symlink_metadata(ent.path()) {
            if meta.is_dir() {
                collect_upper_leaves(&ent.path(), &child_rel, out);
            } else {
                out.push(child_rel);
            }
        }
    }
}

fn prune_clean_upper_files(
    dir: &Path,
    rel_prefix: &str,
    journal: &WriteJournal,
    ignore: &IgnoreFilter,
) -> bool {
    let Ok(rd) = fs::read_dir(dir) else {
        return true;
    };
    let mut is_empty = true;
    for ent in rd.flatten() {
        let name = ent.file_name().to_string_lossy().into_owned();
        let child_rel = if rel_prefix.is_empty() { name } else { format!("{rel_prefix}/{name}") };
        let path = ent.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.is_dir() {
            if ignore.is_ignored(&child_rel, true) {
                is_empty = false;
                continue;
            }
            let sub_empty = prune_clean_upper_files(&path, &child_rel, journal, ignore);
            if sub_empty {
                let _ = fs::remove_dir(&path);
            } else {
                is_empty = false;
            }
        } else if journal.is_dirty(&child_rel) || ignore.is_ignored(&child_rel, false) {
            is_empty = false;
        } else {
            let _ = fs::remove_file(&path);
        }
    }
    is_empty
}

pub fn io_to_errno(e: io::Error) -> i32 {
    e.raw_os_error().unwrap_or(libc::EIO)
}

pub fn grpc_status_to_errno(status: &tonic::Status) -> i32 {
    match status.code() {
        tonic::Code::NotFound => libc::ENOENT,
        tonic::Code::PermissionDenied | tonic::Code::Unauthenticated => libc::EACCES,
        tonic::Code::InvalidArgument => libc::EINVAL,
        tonic::Code::DeadlineExceeded | tonic::Code::Unavailable => libc::EIO,
        _ => libc::EIO,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conflict_overlay_state_handles_files_virtual_dirs_deletes_and_ancestor_shadowing() {
        let state = ConflictOverlayState::from_entries(vec![
            ConflictOverlayEntry {
                path: "nested/dir/conflict.txt".into(),
                kind: ConflictOverlayKind::File {
                    data: Arc::new(b"<<<<<<< Conflict 1 of 1\n".to_vec()),
                    executable: false,
                },
            },
            ConflictOverlayEntry {
                path: "dir_to_file".into(),
                kind: ConflictOverlayKind::File {
                    data: Arc::new(b"conflict description\n".to_vec()),
                    executable: false,
                },
            },
            ConflictOverlayEntry { path: "deleted.txt".into(), kind: ConflictOverlayKind::Delete },
            ConflictOverlayEntry {
                path: "link.txt".into(),
                kind: ConflictOverlayKind::Symlink { target: "../target".into() },
            },
        ]);

        assert_eq!(state.len(), 4);
        assert!(matches!(state.lookup("nested"), ConflictLookup::VirtualDir));
        assert!(matches!(state.lookup("nested/dir"), ConflictLookup::VirtualDir));
        assert!(matches!(
            state.lookup("nested/dir/conflict.txt"),
            ConflictLookup::Entry(ConflictOverlayKind::File { executable: false, .. })
        ));
        assert!(matches!(state.lookup("dir_to_file/old_child"), ConflictLookup::HiddenByAncestor));
        assert!(matches!(
            state.lookup("deleted.txt"),
            ConflictLookup::Entry(ConflictOverlayKind::Delete)
        ));
        assert!(matches!(
            state.lookup("link.txt"),
            ConflictLookup::Entry(ConflictOverlayKind::Symlink { ref target }) if target == "../target"
        ));
        assert!(matches!(state.lookup("untouched.txt"), ConflictLookup::PassThrough));
        assert_eq!(
            state.dir_children.get("").and_then(|m| m.get("nested")).copied(),
            Some(libc::DT_DIR as u32)
        );
        assert_eq!(
            state.dir_children.get("nested/dir").and_then(|m| m.get("conflict.txt")).copied(),
            Some(libc::DT_REG as u32)
        );
        assert!(state.dir_children.get("").and_then(|m| m.get("deleted.txt")).is_none());

        // Later File entry supersedes an earlier Delete on the same path, and adding a nested
        // file supersedes an ancestor Delete cleanly.
        let sequential = ConflictOverlayState::from_entries(vec![
            ConflictOverlayEntry { path: "reborn".into(), kind: ConflictOverlayKind::Delete },
            ConflictOverlayEntry {
                path: "reborn/child.txt".into(),
                kind: ConflictOverlayKind::File {
                    data: Arc::new(b"hi".to_vec()),
                    executable: true,
                },
            },
        ]);
        assert!(matches!(sequential.lookup("reborn"), ConflictLookup::VirtualDir));
        assert!(matches!(
            sequential.lookup("reborn/child.txt"),
            ConflictLookup::Entry(ConflictOverlayKind::File { executable: true, .. })
        ));
    }

    #[test]
    fn inode_table_tracks_and_invalidates_base_tree_ids() {
        let mut tbl = InodeTable::new("tree_root_v1".into());
        assert_eq!(tbl.get_base_tree(FUSE_ROOT_ID, 1).as_deref(), Some("tree_root_v1"));
        assert_eq!(tbl.get_base_tree(FUSE_ROOT_ID, 2), None);

        let dir_id = tbl.intern("drivers/gpu");
        tbl.set_base_tree(dir_id, 1, "tree_gpu_v1".into());
        assert_eq!(tbl.get_base_tree(dir_id, 1).as_deref(), Some("tree_gpu_v1"));

        tbl.rename_prefix("drivers/gpu", "drivers/gpu_old");
        assert_eq!(tbl.get_base_tree(dir_id, 1), None);
        assert_eq!(tbl.get_path(dir_id).as_deref(), Some("drivers/gpu_old"));

        tbl.clear_base_trees(2, "tree_root_v2".into());
        // Stale gen-1 writes must be ignored after generation advances to 2.
        tbl.set_base_tree(dir_id, 1, "stale_gpu_v1".into());
        assert_eq!(tbl.get_base_tree(FUSE_ROOT_ID, 2).as_deref(), Some("tree_root_v2"));
        assert_eq!(tbl.get_base_tree(dir_id, 2), None);
    }

    #[test]
    fn jj_meta_path_matches_dot_jj_root_and_children_only() {
        assert!(is_jj_meta_path(".jj"));
        assert!(is_jj_meta_path(".jj/jj-server.json"));
        assert!(!is_jj_meta_path(".jjignore"));
        assert!(!is_jj_meta_path("src/.jj"));
    }

    fn make_local_jj_client_overlay(tmp: &Path) -> Arc<VfsOverlay> {
        let state_dir = tmp.join("state");
        let upper_dir = tmp.join("upper");
        let journal = WriteJournal::open(&state_dir, 0).unwrap();
        let ignore = Arc::new(IgnoreFilter::new(upper_dir.clone(), vec![], true));
        // Dummy unreachable endpoint proves local `.jj/` and dirty ops perform ZERO network RPCs.
        let remote = VfsRemoteClient::new(
            "http://127.0.0.1:1",
            None,
            crate::rpc::AuthCredentials::from_raw_token("test-token").unwrap(),
        )
        .unwrap();
        let ov = VfsOverlay::new(
            "proj-unit".into(),
            EMPTY_TREE_SHA1_HEX.into(),
            String::new(),
            upper_dir,
            state_dir,
            crate::userns::detect_identity(),
            60,
            4 * 1024 * 1024,
            remote,
            journal,
            ignore,
        )
        .unwrap();
        ov.set_jj_client(true);
        ov
    }

    #[tokio::test]
    async fn jj_client_dot_jj_passthrough_works_locally_without_dirtying_or_rpc() {
        let tmp = tempfile::Builder::new().prefix("jj-vfs-dotjj-").tempdir().unwrap();
        let ov = make_local_jj_client_overlay(tmp.path());

        // Looking up `.jj` before creation returns ENOENT locally without touching jj-server.
        assert_eq!(ov.try_resolve_local(".jj").unwrap().unwrap_err(), libc::ENOENT);
        assert_eq!(ov.resolve_node(".jj/working_copy/jjserver_vfs.json").await.unwrap_err(), libc::ENOENT);
        assert_eq!(ov.remote().metrics().tree_reads, 0);

        // Create `.jj/working_copy/` and `.jj/repo/store/`.
        let (jj_ino, _) = ov.mkdir(FUSE_ROOT_ID, ".jj", 0o755).unwrap();
        let (wc_ino, _) = ov.mkdir(jj_ino, "working_copy", 0o755).unwrap();
        let (repo_ino, _) = ov.mkdir(jj_ino, "repo", 0o755).unwrap();
        let (store_ino, _) = ov.mkdir(repo_ino, "store", 0o755).unwrap();

        // Lockfile O_CREAT|O_EXCL create, duplicate EEXIST, and unlink.
        let (_, _, lock_fh) = ov
            .create_file(wc_ino, "checkout.lock", (libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL) as u32, 0o600)
            .unwrap();
        ov.write_fh(lock_fh, 0, b"pid=1234\n").unwrap();
        ov.release_fh(lock_fh);
        assert_eq!(
            ov.create_file(wc_ino, "checkout.lock", (libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL) as u32, 0o600)
                .unwrap_err(),
            libc::EEXIST
        );
        ov.unlink(wc_ino, "checkout.lock").unwrap();
        assert_eq!(ov.unlink(wc_ino, "checkout.lock").unwrap_err(), libc::ENOENT);

        // Atomic write + rename inside `.jj/working_copy/`.
        let (_, _, tmp_fh) = ov
            .create_file(wc_ino, ".jjserver_vfs.tmp", (libc::O_WRONLY | libc::O_CREAT | libc::O_TRUNC) as u32, 0o644)
            .unwrap();
        ov.write_fh(tmp_fh, 0, br#"{"workspace_name":"default"}"#).unwrap();
        ov.fsync_fh(tmp_fh, false).unwrap();
        ov.release_fh(tmp_fh);
        ov.rename(wc_ino, ".jjserver_vfs.tmp", wc_ino, "jjserver_vfs.json", false).await.unwrap();

        // Overwrite via second atomic rename + verify noreplace rejects overwrite.
        let (_, _, tmp2_fh) = ov
            .create_file(wc_ino, ".jjserver_vfs.tmp2", (libc::O_WRONLY | libc::O_CREAT | libc::O_TRUNC) as u32, 0o644)
            .unwrap();
        ov.write_fh(tmp2_fh, 0, br#"{"workspace_name":"default","rev":2}"#).unwrap();
        ov.release_fh(tmp2_fh);
        assert_eq!(
            ov.rename(wc_ino, ".jjserver_vfs.tmp2", wc_ino, "jjserver_vfs.json", true).await.unwrap_err(),
            libc::EEXIST
        );
        ov.rename(wc_ino, ".jjserver_vfs.tmp2", wc_ino, "jjserver_vfs.json", false).await.unwrap();

        let rd_fh = ov.open_file(".jj/working_copy/jjserver_vfs.json", libc::O_RDONLY as u32).await.unwrap();
        assert_eq!(ov.read_fh(rd_fh, 0, 1024).unwrap(), br#"{"workspace_name":"default","rev":2}"#);
        ov.release_fh(rd_fh);

        // Hard-link + unlink (`NamedTempFile::persist_noclobber` pattern) inside `.jj/repo/store/`.
        let (tmp_store_ino, _, sfh) = ov
            .create_file(store_ino, ".tmp_cfg", (libc::O_WRONLY | libc::O_CREAT) as u32, 0o644)
            .unwrap();
        ov.write_fh(sfh, 0, br#"{"project_id":"demo"}"#).unwrap();
        ov.release_fh(sfh);
        ov.hard_link(tmp_store_ino, store_ino, "jjserver.json").await.unwrap();
        ov.unlink(store_ino, ".tmp_cfg").unwrap();

        // Directory listing inside `.jj/working_copy` sees only `jjserver_vfs.json`.
        let wc_items = ov.read_dir_entries(wc_ino, ".jj/working_copy").await.unwrap();
        let wc_names: Vec<&str> = wc_items.iter().map(|i| i.name.as_str()).collect();
        assert_eq!(wc_names, vec![".", "..", "jjserver_vfs.json"]);

        // Subdir rmdir inside `.jj`.
        let _ = ov.mkdir(wc_ino, "empty_tmp", 0o755).unwrap();
        ov.rmdir(wc_ino, "empty_tmp").await.unwrap();

        // Zero whiteouts, zero opaque dirs, zero journal mutations, zero dirty entries, zero RPCs!
        let st = ov.stats();
        assert_eq!(st.whiteout_count, 0);
        assert_eq!(st.opaque_dir_count, 0);
        assert_eq!(ov.journal().snapshot().pending_paths, 0);
        assert!(ov.snapshot_dirty().unwrap().dirty_entries.is_empty());
        assert_eq!(ov.remote().metrics().tree_reads, 0);
        assert_eq!(ov.remote().metrics().blob_reads, 0);
    }

    #[tokio::test]
    async fn snapshot_dirty_clear_dirty_and_swap_base_clear_dirty_preserve_dot_jj() {
        let tmp = tempfile::Builder::new().prefix("jj-vfs-dirty-").tempdir().unwrap();
        let ov = make_local_jj_client_overlay(tmp.path());

        // Populate `.jj/working_copy/jjserver_vfs.json` which MUST never be snapshotted or cleared.
        let (jj_ino, _) = ov.mkdir(FUSE_ROOT_ID, ".jj", 0o755).unwrap();
        let (wc_ino, _) = ov.mkdir(jj_ino, "working_copy", 0o755).unwrap();
        let (_, _, jj_fh) = ov
            .create_file(wc_ino, "jjserver_vfs.json", (libc::O_WRONLY | libc::O_CREAT) as u32, 0o644)
            .unwrap();
        ov.write_fh(jj_fh, 0, b"keep-me").unwrap();
        ov.release_fh(jj_fh);

        // `.git/` metadata must also never leak into `dirty_entries`.
        let (git_ino, _) = ov.mkdir(FUSE_ROOT_ID, ".git", 0o755).unwrap();
        let (_, _, git_fh) = ov
            .create_file(git_ino, "HEAD", (libc::O_WRONLY | libc::O_CREAT) as u32, 0o644)
            .unwrap();
        ov.write_fh(git_fh, 0, b"ref: refs/heads/main\n").unwrap();
        ov.release_fh(git_fh);

        // `.gitignore`-matched files MUST still surface in `snapshot_dirty` so `jj` client
        // (`JjServerVfsWorkingCopy`) can apply tracked-vs-untracked `.gitignore` and `jj file track`
        // rules accurately without losing untracked files on `SwapBase(clear_dirty: true)`.
        let (_, _, gi_fh) = ov
            .create_file(FUSE_ROOT_ID, ".gitignore", (libc::O_WRONLY | libc::O_CREAT) as u32, 0o644)
            .unwrap();
        ov.write_fh(gi_fh, 0, b"*.tmp\n").unwrap();
        ov.release_fh(gi_fh);
        let (_, _, ign_fh) = ov
            .create_file(FUSE_ROOT_ID, "local.tmp", (libc::O_WRONLY | libc::O_CREAT) as u32, 0o644)
            .unwrap();
        ov.write_fh(ign_fh, 0, b"untracked").unwrap();
        ov.release_fh(ign_fh);

        // Create regular file, executable, symlink, deleted file, renamed file, and delete+recreate.
        let (a_ino, _) = ov.mkdir(FUSE_ROOT_ID, "a", 0o755).unwrap();
        let (_, _, f_fh) = ov
            .create_file(a_ino, "b.txt", (libc::O_WRONLY | libc::O_CREAT) as u32, 0o644)
            .unwrap();
        ov.write_fh(f_fh, 0, b"hello world").unwrap();
        ov.release_fh(f_fh);

        let (bin_ino, _) = ov.mkdir(FUSE_ROOT_ID, "bin", 0o755).unwrap();
        let (_, _, x_fh) = ov
            .create_file(bin_ino, "x.sh", (libc::O_WRONLY | libc::O_CREAT) as u32, 0o755)
            .unwrap();
        ov.write_fh(x_fh, 0, b"#!/bin/sh\necho ok\n").unwrap();
        ov.release_fh(x_fh);

        ov.symlink(FUSE_ROOT_ID, "sym", "target/path").unwrap();
        ov.unlink(FUSE_ROOT_ID, "removed.txt").unwrap();

        // Delete then re-create must appear only as a file, not a delete.
        ov.unlink(FUSE_ROOT_ID, "reborn.txt").unwrap();
        let (_, _, r_fh) = ov
            .create_file(FUSE_ROOT_ID, "reborn.txt", (libc::O_WRONLY | libc::O_CREAT) as u32, 0o644)
            .unwrap();
        ov.write_fh(r_fh, 0, b"back").unwrap();
        ov.release_fh(r_fh);

        // File rename: old emitted as delete, new emitted as file.
        let (_, _, mv_fh) = ov
            .create_file(FUSE_ROOT_ID, "old_name.txt", (libc::O_WRONLY | libc::O_CREAT) as u32, 0o644)
            .unwrap();
        ov.write_fh(mv_fh, 0, b"moved").unwrap();
        ov.release_fh(mv_fh);
        ov.rename(FUSE_ROOT_ID, "old_name.txt", FUSE_ROOT_ID, "new_name.txt", false).await.unwrap();

        let snap = ov.snapshot_dirty().unwrap();
        assert_eq!(snap.base_tree_id, EMPTY_TREE_SHA1_HEX);
        let paths: Vec<&str> = snap.dirty_entries.iter().map(|e| e.path.as_str()).collect();
        assert_eq!(
            paths,
            vec![
                ".gitignore",
                "a/b.txt",
                "bin/x.sh",
                "local.tmp",
                "new_name.txt",
                "old_name.txt",
                "reborn.txt",
                "removed.txt",
                "sym",
            ]
        );
        assert!(snap
            .dirty_entries
            .iter()
            .all(|e| !is_jj_meta_path(&e.path) && !is_git_meta_path(&e.path)));

        let by_path: BTreeMap<&str, &WireDirtyEntry> =
            snap.dirty_entries.iter().map(|e| (e.path.as_str(), e)).collect();
        let ab = by_path["a/b.txt"];
        assert_eq!(ab.kind, DirtyEntryKind::File);
        assert_eq!(ab.executable, Some(false));
        assert_eq!(ab.size_bytes, Some(11));
        assert!(Path::new(ab.upper_path.as_deref().unwrap()).is_absolute());
        assert_eq!(fs::read(ab.upper_path.as_deref().unwrap()).unwrap(), b"hello world");

        let xsh = by_path["bin/x.sh"];
        assert_eq!(xsh.kind, DirtyEntryKind::Executable);
        assert_eq!(xsh.executable, Some(true));
        assert_eq!(xsh.size_bytes, Some(18));

        assert_eq!(by_path["local.tmp"].kind, DirtyEntryKind::File);
        assert_eq!(by_path["new_name.txt"].kind, DirtyEntryKind::File);
        assert_eq!(by_path["old_name.txt"].kind, DirtyEntryKind::Delete);
        assert_eq!(by_path["reborn.txt"].kind, DirtyEntryKind::File);
        assert_eq!(by_path["removed.txt"].kind, DirtyEntryKind::Delete);
        assert_eq!(by_path["sym"].kind, DirtyEntryKind::Symlink);
        assert_eq!(by_path["sym"].symlink_target.as_deref(), Some("target/path"));

        // `clear_dirty` clears all non-`.jj` dirty files/dirs/whiteouts without changing base_tree_id.
        let (gen_after_clear, _) = ov.clear_dirty();
        assert_eq!(gen_after_clear, 1);
        assert_eq!(ov.stats().base_tree_id, EMPTY_TREE_SHA1_HEX);
        assert_eq!(ov.stats().whiteout_count, 0);
        assert_eq!(ov.stats().opaque_dir_count, 0);
        assert!(ov.snapshot_dirty().unwrap().dirty_entries.is_empty());
        assert!(!ov.upper_dir().join("a").exists());
        assert_eq!(fs::read(ov.upper_dir().join(".jj/working_copy/jjserver_vfs.json")).unwrap(), b"keep-me");

        // Write dirty file again, then `swap_base_with_options(..., clear_dirty: true)` with a
        // conflict overlay: dirty file cleared, `.jj/` intact, new base + conflict overlay active.
        let (_, _, d_fh) = ov
            .create_file(FUSE_ROOT_ID, "dirty_before_swap.txt", (libc::O_WRONLY | libc::O_CREAT) as u32, 0o644)
            .unwrap();
        ov.write_fh(d_fh, 0, b"stale").unwrap();
        ov.release_fh(d_fh);

        let new_tree = "1111111111111111111111111111111111111111".to_string();
        let (gen2, _) = ov.swap_base_with_options(
            new_tree.clone(),
            Some("2222222222222222222222222222222222222222".into()),
            vec![ConflictOverlayEntry {
                path: "conflict.txt".into(),
                kind: ConflictOverlayKind::File {
                    data: Arc::new(b"<<<<<<< Conflict 1 of 1\n".to_vec()),
                    executable: false,
                },
            }],
            true,
        );
        assert_eq!(gen2, 2);
        assert_eq!(ov.stats().base_tree_id, new_tree);
        assert!(ov.snapshot_dirty().unwrap().dirty_entries.is_empty());
        assert!(!ov.upper_dir().join("dirty_before_swap.txt").exists());
        assert_eq!(fs::read(ov.upper_dir().join(".jj/working_copy/jjserver_vfs.json")).unwrap(), b"keep-me");

        let cfh = ov.open_file("conflict.txt", libc::O_RDONLY as u32).await.unwrap();
        assert_eq!(ov.read_fh(cfh, 0, 1024).unwrap(), b"<<<<<<< Conflict 1 of 1\n");
        ov.release_fh(cfh);
    }
}
