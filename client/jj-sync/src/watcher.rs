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

use std::collections::HashMap;
use std::fs;
use std::io::ErrorKind;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use inotify::{WatchDescriptor, WatchMask, Watches};
use jj_client_common::tree::LeafEntry;

/// Cached `lstat` metadata fingerprint used for fast overflow and actor-resume rescans.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatStamp {
    pub dev: u64,
    pub ino: u64,
    pub mode: u32,
    pub size: u64,
    pub mtime_sec: i64,
    pub mtime_nsec: i64,
}

impl StatStamp {
    pub fn from_metadata(meta: &fs::Metadata) -> Self {
        Self {
            dev: meta.dev(),
            ino: meta.ino(),
            mode: meta.mode(),
            size: meta.size(),
            mtime_sec: meta.mtime(),
            mtime_nsec: meta.mtime_nsec(),
        }
    }
}

/// Last workspace path state known to match `jj-server`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SentEntry {
    pub leaf: LeafEntry,
    pub stat: StatStamp,
}

/// Watch mask registered on `workspace_dir` and all non-ignored subdirectories.
pub fn dir_watch_mask() -> WatchMask {
    WatchMask::CREATE
        | WatchMask::MODIFY
        | WatchMask::CLOSE_WRITE
        | WatchMask::ATTRIB
        | WatchMask::DELETE
        | WatchMask::DELETE_SELF
        | WatchMask::MOVED_FROM
        | WatchMask::MOVED_TO
        | WatchMask::MOVE_SELF
        | WatchMask::DONT_FOLLOW
        | WatchMask::ONLYDIR
}

#[derive(Debug, Clone)]
struct WatchedDirInfo {
    path: PathBuf,
    dev: u64,
    ino: u64,
}

/// Bijective table mapping active `inotify` `WatchDescriptor`s to directory paths and inodes.
#[derive(Debug, Default)]
pub struct WatchTable {
    wd_to_dir: HashMap<WatchDescriptor, WatchedDirInfo>,
    dir_to_wd: HashMap<PathBuf, WatchDescriptor>,
}

impl WatchTable {
    /// Registers or refreshes a directory watch on `abs_dir`, maintaining strict bijection.
    /// Returns `Ok(true)` if `abs_dir` is an active watched directory, or `Ok(false)` if it
    /// disappeared or is not a directory on disk.
    pub fn add_dir_watch(&mut self, watches: &mut Watches, abs_dir: &Path) -> Result<bool> {
        let meta = match fs::symlink_metadata(abs_dir) {
            Ok(m) => m,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(e).with_context(|| format!("lstat dir {}", abs_dir.display())),
        };
        if !meta.file_type().is_dir() {
            return Ok(false);
        }

        let wd = match watches.add(abs_dir, dir_watch_mask()) {
            Ok(wd) => wd,
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::NotFound | ErrorKind::NotADirectory | ErrorKind::InvalidInput
                ) =>
            {
                return Ok(false);
            }
            Err(e) => {
                return Err(e).with_context(|| format!("inotify_add_watch {}", abs_dir.display()));
            }
        };

        let owned_path = abs_dir.to_path_buf();
        let info = WatchedDirInfo {
            path: owned_path.clone(),
            dev: meta.dev(),
            ino: meta.ino(),
        };

        if let Some(prev_info) = self.wd_to_dir.insert(wd.clone(), info) {
            if prev_info.path != owned_path && self.dir_to_wd.get(&prev_info.path) == Some(&wd) {
                self.dir_to_wd.remove(&prev_info.path);
            }
        }
        if let Some(prev_wd) = self.dir_to_wd.insert(owned_path, wd.clone()) {
            if prev_wd != wd {
                self.wd_to_dir.remove(&prev_wd);
                let _ = watches.remove(prev_wd);
            }
        }
        Ok(true)
    }

    pub fn dir_for_wd(&self, wd: &WatchDescriptor) -> Option<&PathBuf> {
        self.wd_to_dir.get(wd).map(|info| &info.path)
    }

    /// Handles `EventMask::IGNORED` when the kernel removes a watch descriptor.
    pub fn remove_by_wd(&mut self, wd: &WatchDescriptor) {
        if let Some(info) = self.wd_to_dir.remove(wd) {
            if self.dir_to_wd.get(&info.path) == Some(wd) {
                self.dir_to_wd.remove(&info.path);
            }
        }
    }

    /// Removes watches for `root_dir` and any subdirectories whose directory inode no longer
    /// exists at that path on disk.
    pub fn remove_subtree_if_missing(&mut self, watches: &mut Watches, root_dir: &Path) {
        let candidates: Vec<(PathBuf, WatchDescriptor)> = self
            .dir_to_wd
            .iter()
            .filter(|(dir, _)| *dir == root_dir || dir.starts_with(root_dir))
            .map(|(dir, wd)| (dir.clone(), wd.clone()))
            .collect();

        for (dir, wd) in candidates {
            let expected = self.wd_to_dir.get(&wd).map(|i| (i.dev, i.ino));
            let still_same_dir = fs::symlink_metadata(&dir)
                .ok()
                .filter(|m| m.file_type().is_dir())
                .map(|m| Some((m.dev(), m.ino())) == expected)
                .unwrap_or(false);

            if !still_same_dir {
                if self.dir_to_wd.get(&dir) == Some(&wd) {
                    self.dir_to_wd.remove(&dir);
                }
                self.wd_to_dir.remove(&wd);
                let _ = watches.remove(wd);
            }
        }
    }

    /// Prunes all stale watches across the workspace whose directory inodes no longer match disk.
    pub fn prune_all_missing(&mut self, watches: &mut Watches, workspace_root: &Path) {
        self.remove_subtree_if_missing(watches, workspace_root);
    }

    /// Detaches all registered `inotify` watches (used by tests to simulate offline / CRIU edits).
    pub fn detach_all(&mut self, watches: &mut Watches) {
        let wds: Vec<WatchDescriptor> = self.wd_to_dir.keys().cloned().collect();
        self.wd_to_dir.clear();
        self.dir_to_wd.clear();
        for wd in wds {
            let _ = watches.remove(wd);
        }
    }
}

/// Reads a regular file or symlink at `abs_path` without following symlinks, returning `None`
/// if the path does not exist or is currently a directory.
/// Retries up to 3 times if concurrent mutation changes `StatStamp` mid-read.
pub fn read_leaf_with_stat(abs_path: &Path) -> Result<Option<(LeafEntry, StatStamp)>> {
    for attempt in 0..3 {
        let meta1 = match fs::symlink_metadata(abs_path) {
            Ok(m) => m,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e).with_context(|| format!("lstat {}", abs_path.display())),
        };
        let ft = meta1.file_type();
        if ft.is_dir() {
            return Ok(None);
        }
        let stat1 = StatStamp::from_metadata(&meta1);

        let leaf = if ft.is_symlink() {
            let target_os = match fs::read_link(abs_path) {
                Ok(t) => t,
                Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
                Err(e) => {
                    return Err(e).with_context(|| format!("readlink {}", abs_path.display()))
                }
            };
            let target = target_os
                .to_str()
                .with_context(|| format!("non-UTF8 symlink target at {}", abs_path.display()))?
                .to_string();
            LeafEntry::Symlink { target }
        } else if ft.is_file() {
            let content = match fs::read(abs_path) {
                Ok(c) => c,
                Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(e).with_context(|| format!("read {}", abs_path.display())),
            };
            let executable = (meta1.permissions().mode() & 0o111) != 0;
            LeafEntry::File {
                content,
                executable,
            }
        } else {
            // Skip sockets, FIFOs, or device nodes inside workspace.
            return Ok(None);
        };

        let meta2 = match fs::symlink_metadata(abs_path) {
            Ok(m) => m,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e).with_context(|| format!("lstat post {}", abs_path.display())),
        };
        if !meta2.file_type().is_file() && !meta2.file_type().is_symlink() {
            return Ok(None);
        }
        let stat2 = StatStamp::from_metadata(&meta2);
        if stat1 == stat2 || attempt == 2 {
            let final_leaf = match leaf {
                LeafEntry::File { content, .. } => LeafEntry::File {
                    content,
                    executable: (meta2.permissions().mode() & 0o111) != 0,
                },
                other => other,
            };
            return Ok(Some((final_leaf, stat2)));
        }
    }
    Ok(None)
}
