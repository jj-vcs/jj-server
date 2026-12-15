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

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ffi::OsString;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result};
use ignore::gitignore::Gitignore;
use inotify::{EventMask, Inotify, WatchDescriptor};
use jj_client_common::ipc::{SyncRequest, SyncResponse, WireChangeEntry};
use jj_client_common::tree::{
    apply_changes_to_dir, build_gitignore, is_ignored_path, to_rel_posix_path, validate_rel_path,
    LeafEntry,
};
use jjserver_proto::jjserver::v1::{ChangeEntry, ChangeKind, WriteChangesRequest};
use tokio::io::unix::AsyncFd;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;
use tonic::Code;

use crate::cli::DaemonConfig;
use crate::rpc;
use crate::watcher::{read_leaf_with_stat, SentEntry, StatStamp, WatchTable};

const INOTIFY_BUF_BYTES: usize = 65_536;
const RESUME_JUMP_THRESHOLD: Duration = Duration::from_millis(500);

#[derive(Debug, Default)]
struct DirtyQueue {
    paths: BTreeSet<String>,
    sizes: HashMap<String, usize>,
    total_bytes: usize,
}

impl DirtyQueue {
    fn insert(&mut self, path: String, est_bytes: usize) {
        if let Some(prev) = self.sizes.insert(path.clone(), est_bytes) {
            self.total_bytes = self.total_bytes.saturating_sub(prev);
        }
        self.total_bytes = self.total_bytes.saturating_add(est_bytes);
        self.paths.insert(path);
    }

    fn remove(&mut self, path: &str) {
        self.paths.remove(path);
        if let Some(prev) = self.sizes.remove(path) {
            self.total_bytes = self.total_bytes.saturating_sub(prev);
        }
    }

    #[cfg(test)]
    fn clear(&mut self) {
        self.paths.clear();
        self.sizes.clear();
        self.total_bytes = 0;
    }

    fn is_empty(&self) -> bool {
        self.paths.is_empty()
    }

    fn total_bytes(&self) -> usize {
        self.total_bytes
    }

    fn snapshot_paths(&self) -> Vec<String> {
        self.paths.iter().cloned().collect()
    }
}

#[derive(Debug)]
struct RawInotifyEvent {
    wd: WatchDescriptor,
    mask: EventMask,
    name: Option<OsString>,
}

#[derive(Debug)]
struct PendingMutation {
    rel_path: String,
    entry: ChangeEntry,
    new_state: Option<SentEntry>,
}

enum ControlMsg {
    Ipc {
        req: SyncRequest,
        reply: oneshot::Sender<(SyncResponse, Option<oneshot::Sender<()>>)>,
    },
    DetachWatchesForTest {
        reply: oneshot::Sender<()>,
    },
}

/// Handle to an in-process spawned `jj-sync` daemon (used by integration tests).
#[derive(Debug)]
pub struct DaemonHandle {
    socket: PathBuf,
    ctrl_tx: mpsc::UnboundedSender<ControlMsg>,
    join: JoinHandle<Result<()>>,
}

impl DaemonHandle {
    pub fn socket_path(&self) -> &Path {
        &self.socket
    }

    /// Detaches all active kernel `inotify` watches while leaving the daemon running,
    /// enabling deterministic tests of missed-edit recovery via `Rescan` or `SIGUSR1`.
    pub async fn detach_watches_for_test(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.ctrl_tx
            .send(ControlMsg::DetachWatchesForTest { reply: tx })
            .map_err(|_| anyhow::anyhow!("daemon loop already exited"))?;
        rx.await.context("await detach_watches_for_test")?;
        Ok(())
    }

    pub async fn join(self) -> Result<()> {
        self.join.await.context("join daemon task")?
    }
}

fn entry_payload_bytes(entry: &ChangeEntry) -> usize {
    entry.path.len() + entry.content.len() + entry.symlink_target.len()
}

fn estimate_path_bytes(rel_path: &str, meta: Option<&fs::Metadata>) -> usize {
    let content_est = meta
        .filter(|m| !m.file_type().is_dir())
        .map(|m| m.len() as usize)
        .unwrap_or(0);
    rel_path.len().saturating_add(content_est)
}

fn bind_unix_socket(sock_path: &Path) -> Result<UnixListener> {
    if let Some(parent) = sock_path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)
                .with_context(|| format!("create socket parent dir {}", parent.display()))?;
        }
    }
    if fs::symlink_metadata(sock_path).is_ok() {
        let _ = fs::remove_file(sock_path);
    }
    UnixListener::bind(sock_path)
        .with_context(|| format!("bind Unix socket {}", sock_path.display()))
}

struct SocketGuard {
    path: PathBuf,
}

impl Drop for SocketGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

struct DaemonState {
    config: DaemonConfig,
    inotify: AsyncFd<Inotify>,
    inotify_buf: Vec<u8>,
    watches: WatchTable,
    gitignore: Gitignore,
    last_sent_state: BTreeMap<String, SentEntry>,
    dirty: DirtyQueue,
    applied_seq: i64,
    overflowed: bool,
    rescan_needed: bool,
}

impl DaemonState {
    async fn initialize(config: DaemonConfig) -> Result<Self> {
        rpc::install_rustls_provider();
        fs::create_dir_all(&config.workspace_dir).with_context(|| {
            format!(
                "ensure workspace directory {}",
                config.workspace_dir.display()
            )
        })?;

        let inotify = Inotify::init().context("initialize inotify instance")?;
        #[allow(deprecated)]
        let async_inotify = AsyncFd::with_interest(inotify, tokio::io::Interest::READABLE)
            .context("wrap inotify fd in AsyncFd")?;
        let gitignore = build_gitignore(&config.workspace_dir);

        let mut state = Self {
            config,
            inotify: async_inotify,
            inotify_buf: vec![0u8; INOTIFY_BUF_BYTES],
            watches: WatchTable::default(),
            gitignore,
            last_sent_state: BTreeMap::new(),
            dirty: DirtyQueue::default(),
            applied_seq: 0,
            overflowed: false,
            rescan_needed: false,
        };

        let root = state.config.workspace_dir.clone();
        state.register_initial_watches_and_baseline(&root, "")?;
        if state.config.rescan_on_start && !state.dirty.is_empty() {
            if let Err(err) = state.flush_pending().await {
                eprintln!("jj-sync initial rescan flush deferred: {err:#}");
            }
        }
        Ok(state)
    }

    /// Registers recursive `inotify` watches BEFORE reading directory entries so zero concurrent
    /// writes are missed, populating `last_sent_state` (default) or `dirty` (`--rescan-on-start`).
    fn register_initial_watches_and_baseline(
        &mut self,
        abs_dir: &Path,
        rel_prefix: &str,
    ) -> Result<()> {
        let mut watches_handle = self.inotify.get_ref().watches();
        if !self.watches.add_dir_watch(&mut watches_handle, abs_dir)? {
            return Ok(());
        }

        let entries = match fs::read_dir(abs_dir) {
            Ok(rd) => rd,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e).with_context(|| format!("read_dir {}", abs_dir.display())),
        };

        for ent in entries {
            let ent = match ent {
                Ok(e) => e,
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            let os_name = ent.file_name();
            let Some(name) = os_name.to_str() else {
                continue;
            };
            if name == ".jj" || name == ".git" {
                continue;
            }
            let abs_path = abs_dir.join(name);
            let meta = match fs::symlink_metadata(&abs_path) {
                Ok(m) => m,
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(e).with_context(|| format!("lstat {}", abs_path.display())),
            };
            let ft = meta.file_type();
            let is_dir = ft.is_dir();

            if is_ignored_path(
                &self.config.workspace_dir,
                &self.gitignore,
                &abs_path,
                is_dir,
            ) {
                continue;
            }

            let rel_path = if rel_prefix.is_empty() {
                name.to_string()
            } else {
                format!("{rel_prefix}/{name}")
            };

            if is_dir {
                self.register_initial_watches_and_baseline(&abs_path, &rel_path)?;
            } else if ft.is_file() || ft.is_symlink() {
                if self.config.rescan_on_start {
                    self.mark_dirty(rel_path, Some(&meta));
                } else if let Some((leaf, stat)) = read_leaf_with_stat(&abs_path)? {
                    self.last_sent_state
                        .insert(rel_path, SentEntry { leaf, stat });
                }
            }
        }
        Ok(())
    }

    fn mark_dirty(&mut self, rel_path: String, meta: Option<&fs::Metadata>) {
        let est = estimate_path_bytes(&rel_path, meta);
        self.dirty.insert(rel_path, est);
    }

    fn mark_tracked_subtree_dirty(&mut self, rel_prefix: &str, gitignore_changed: &mut bool) {
        if self.last_sent_state.contains_key(rel_prefix) {
            if rel_prefix == ".gitignore" || rel_prefix.ends_with("/.gitignore") {
                *gitignore_changed = true;
            }
            let est = rel_prefix.len();
            self.dirty.insert(rel_prefix.to_string(), est);
        }
        let prefix_slash = format!("{rel_prefix}/");
        let to_mark: Vec<String> = self
            .last_sent_state
            .range(prefix_slash.clone()..)
            .take_while(|(k, _)| k.starts_with(&prefix_slash))
            .map(|(k, _)| k.clone())
            .collect();

        for path in to_mark {
            if path == ".gitignore" || path.ends_with("/.gitignore") {
                *gitignore_changed = true;
            }
            let est = path.len();
            self.dirty.insert(path, est);
        }
    }

    /// Recursively registers `inotify` watches on a newly created or moved-in directory AND
    /// scans any files/symlinks already written inside it (`mkdir -p` race prevention).
    fn watch_and_scan_dir_recursive(
        &mut self,
        abs_dir: &Path,
        gitignore_changed: &mut bool,
    ) -> Result<()> {
        if is_ignored_path(&self.config.workspace_dir, &self.gitignore, abs_dir, true) {
            return Ok(());
        }

        // If a regular file or symlink previously existed at `abs_dir`, mark it dirty so Delete is emitted.
        if let Some(rel_dir) = to_rel_posix_path(&self.config.workspace_dir, abs_dir) {
            if self.last_sent_state.contains_key(&rel_dir) {
                self.mark_dirty(rel_dir, None);
            }
        }

        let mut watches_handle = self.inotify.get_ref().watches();
        if !self.watches.add_dir_watch(&mut watches_handle, abs_dir)? {
            return Ok(());
        }

        if abs_dir.join(".gitignore").exists() {
            *gitignore_changed = true;
            self.gitignore = build_gitignore(&self.config.workspace_dir);
        }

        let entries = match fs::read_dir(abs_dir) {
            Ok(rd) => rd,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e).with_context(|| format!("read_dir {}", abs_dir.display())),
        };

        for ent in entries {
            let ent = match ent {
                Ok(e) => e,
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            let os_name = ent.file_name();
            let Some(name) = os_name.to_str() else {
                continue;
            };
            if name == ".jj" || name == ".git" {
                continue;
            }
            if name == ".gitignore" {
                *gitignore_changed = true;
            }
            let child_abs = abs_dir.join(name);
            let meta = match fs::symlink_metadata(&child_abs) {
                Ok(m) => m,
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(e).with_context(|| format!("lstat {}", child_abs.display())),
            };
            let ft = meta.file_type();
            let is_dir = ft.is_dir();

            if is_ignored_path(
                &self.config.workspace_dir,
                &self.gitignore,
                &child_abs,
                is_dir,
            ) {
                continue;
            }

            if is_dir {
                self.watch_and_scan_dir_recursive(&child_abs, gitignore_changed)?;
            } else if ft.is_file() || ft.is_symlink() {
                if let Some(rel_path) = to_rel_posix_path(&self.config.workspace_dir, &child_abs) {
                    self.mark_dirty(rel_path, Some(&meta));
                }
            }
        }
        Ok(())
    }

    fn ensure_ancestor_watches(&mut self, abs_leaf: &Path) -> Result<()> {
        let Ok(rel) = abs_leaf.strip_prefix(&self.config.workspace_dir) else {
            return Ok(());
        };
        let mut cur = self.config.workspace_dir.clone();
        let mut watches_handle = self.inotify.get_ref().watches();
        let _ = self.watches.add_dir_watch(&mut watches_handle, &cur)?;

        let comps: Vec<_> = rel.components().collect();
        if comps.len() <= 1 {
            return Ok(());
        }
        for comp in &comps[..comps.len() - 1] {
            cur.push(comp);
            if !is_ignored_path(&self.config.workspace_dir, &self.gitignore, &cur, true) {
                let _ = self.watches.add_dir_watch(&mut watches_handle, &cur)?;
            }
        }
        Ok(())
    }

    /// Drains all currently readable `inotify` events without blocking.
    fn drain_inotify_events(&mut self) -> Result<()> {
        let mut raw_events: Vec<RawInotifyEvent> = Vec::new();
        loop {
            match self.inotify.get_mut().read_events(&mut self.inotify_buf) {
                Ok(events) => {
                    for ev in events {
                        raw_events.push(RawInotifyEvent {
                            wd: ev.wd,
                            mask: ev.mask,
                            name: ev.name.map(|s| s.to_os_string()),
                        });
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) => return Err(e).context("read inotify events"),
            }
        }

        if raw_events.is_empty() {
            return Ok(());
        }

        let mut gitignore_changed = false;
        let mut saw_kernel_overflow = false;

        for ev in raw_events {
            if ev.mask.contains(EventMask::Q_OVERFLOW) {
                self.overflowed = true;
                saw_kernel_overflow = true;
                continue;
            }
            if ev.mask.contains(EventMask::IGNORED) {
                self.watches.remove_by_wd(&ev.wd);
                continue;
            }

            let Some(watched_dir) = self.watches.dir_for_wd(&ev.wd).cloned() else {
                continue;
            };

            let abs_path = match ev.name {
                Some(ref os_name) => {
                    if os_name == ".jj" || os_name == ".git" {
                        continue;
                    }
                    watched_dir.join(os_name)
                }
                None => {
                    if watched_dir == self.config.workspace_dir {
                        continue;
                    }
                    watched_dir
                }
            };

            if abs_path.file_name().is_some_and(|n| n == ".gitignore") {
                gitignore_changed = true;
            }

            let Some(rel_path) = to_rel_posix_path(&self.config.workspace_dir, &abs_path) else {
                continue;
            };

            let lstat_opt = fs::symlink_metadata(&abs_path).ok();
            let is_dir_now = lstat_opt.as_ref().is_some_and(|m| m.file_type().is_dir());

            if ev.mask.intersects(
                EventMask::DELETE
                    | EventMask::MOVED_FROM
                    | EventMask::DELETE_SELF
                    | EventMask::MOVE_SELF,
            ) {
                self.mark_tracked_subtree_dirty(&rel_path, &mut gitignore_changed);
                let mut watches_handle = self.inotify.get_ref().watches();
                self.watches
                    .remove_subtree_if_missing(&mut watches_handle, &abs_path);
            }

            if is_dir_now {
                if !is_ignored_path(&self.config.workspace_dir, &self.gitignore, &abs_path, true) {
                    self.watch_and_scan_dir_recursive(&abs_path, &mut gitignore_changed)?;
                }
            } else if let Some(ref meta) = lstat_opt {
                // If a directory previously existed at `abs_path` and was replaced by a leaf,
                // mark any tracked children dirty and clean up old directory watches.
                self.mark_tracked_subtree_dirty(&rel_path, &mut gitignore_changed);
                let mut watches_handle = self.inotify.get_ref().watches();
                self.watches
                    .remove_subtree_if_missing(&mut watches_handle, &abs_path);

                if self.last_sent_state.contains_key(&rel_path)
                    || !is_ignored_path(
                        &self.config.workspace_dir,
                        &self.gitignore,
                        &abs_path,
                        false,
                    )
                {
                    self.mark_dirty(rel_path, Some(meta));
                }
            } else if self.last_sent_state.contains_key(&rel_path) {
                self.mark_dirty(rel_path, None);
            }
        }

        if gitignore_changed {
            self.gitignore = build_gitignore(&self.config.workspace_dir);
            self.stat_rescan()?;
        } else if saw_kernel_overflow {
            self.stat_rescan()?;
        }

        Ok(())
    }

    /// Runs a full `symlink_metadata` (`stat`) rescan of `workspace_dir` against `last_sent_state`,
    /// re-establishing recursive `inotify` watches, queuing any path whose `(dev, ino, mode, size,
    /// mtime_sec, mtime_nsec)` differs from `last_sent_state`, and queuing `Delete` for missing paths.
    fn stat_rescan(&mut self) -> Result<()> {
        self.gitignore = build_gitignore(&self.config.workspace_dir);
        let root = self.config.workspace_dir.clone();
        {
            let mut watches_handle = self.inotify.get_ref().watches();
            self.watches.prune_all_missing(&mut watches_handle, &root);
        }

        let mut seen_paths = BTreeSet::new();
        if root.exists() {
            self.walk_stat_rescan(&root, "", &mut seen_paths)?;
        }

        let missing_tracked: Vec<String> = self
            .last_sent_state
            .keys()
            .filter(|k| !seen_paths.contains(*k))
            .cloned()
            .collect();
        for missing in missing_tracked {
            let est = missing.len();
            self.dirty.insert(missing, est);
        }

        self.overflowed = false;
        self.rescan_needed = false;
        Ok(())
    }

    fn walk_stat_rescan(
        &mut self,
        abs_dir: &Path,
        rel_prefix: &str,
        seen_paths: &mut BTreeSet<String>,
    ) -> Result<()> {
        let mut watches_handle = self.inotify.get_ref().watches();
        if !self.watches.add_dir_watch(&mut watches_handle, abs_dir)? {
            return Ok(());
        }

        let entries = match fs::read_dir(abs_dir) {
            Ok(rd) => rd,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e).with_context(|| format!("read_dir {}", abs_dir.display())),
        };

        for ent in entries {
            let ent = match ent {
                Ok(e) => e,
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            let os_name = ent.file_name();
            let Some(name) = os_name.to_str() else {
                continue;
            };
            if name == ".jj" || name == ".git" {
                continue;
            }

            let abs_path = abs_dir.join(name);
            let meta = match fs::symlink_metadata(&abs_path) {
                Ok(m) => m,
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(e).with_context(|| format!("lstat {}", abs_path.display())),
            };
            let ft = meta.file_type();
            let is_dir = ft.is_dir();

            if !is_dir
                && !self
                    .last_sent_state
                    .contains_key(&join_rel(rel_prefix, name))
                && is_ignored_path(
                    &self.config.workspace_dir,
                    &self.gitignore,
                    &abs_path,
                    false,
                )
            {
                continue;
            }
            if is_dir
                && is_ignored_path(&self.config.workspace_dir, &self.gitignore, &abs_path, true)
            {
                continue;
            }

            let rel_path = join_rel(rel_prefix, name);
            if is_dir {
                self.walk_stat_rescan(&abs_path, &rel_path, seen_paths)?;
            } else if ft.is_file() || ft.is_symlink() {
                seen_paths.insert(rel_path.clone());
                let cur_stat = StatStamp::from_metadata(&meta);
                let needs_read = match self.last_sent_state.get(&rel_path) {
                    Some(sent) => sent.stat != cur_stat,
                    None => true,
                };
                if needs_read {
                    self.mark_dirty(rel_path, Some(&meta));
                }
            }
        }
        Ok(())
    }

    /// Reads all queued `dirty` paths, filters out unchanged paths against `last_sent_state`,
    /// splits mutations into `<= batch_bytes` RPC chunks, assigns consecutive `seq` numbers,
    /// and sends `WriteChanges` to `jj-server`.
    async fn flush_pending(&mut self) -> Result<()> {
        if self.dirty.is_empty() {
            return Ok(());
        }

        let candidate_paths = self.dirty.snapshot_paths();
        let mut deletions: Vec<PendingMutation> = Vec::new();
        let mut upserts: Vec<PendingMutation> = Vec::new();

        for rel_path in candidate_paths {
            let abs_path = self.config.workspace_dir.join(&rel_path);
            match read_leaf_with_stat(&abs_path)? {
                Some((leaf, stat)) => {
                    if !self.last_sent_state.contains_key(&rel_path)
                        && is_ignored_path(
                            &self.config.workspace_dir,
                            &self.gitignore,
                            &abs_path,
                            false,
                        )
                    {
                        self.dirty.remove(&rel_path);
                        continue;
                    }

                    if let Some(sent) = self.last_sent_state.get_mut(&rel_path) {
                        if sent.leaf == leaf {
                            sent.stat = stat;
                            self.dirty.remove(&rel_path);
                            continue;
                        }
                    }

                    let entry = match &leaf {
                        LeafEntry::File {
                            content,
                            executable,
                        } => ChangeEntry {
                            path: rel_path.clone(),
                            kind: if *executable {
                                ChangeKind::Executable as i32
                            } else {
                                ChangeKind::File as i32
                            },
                            content: content.clone(),
                            symlink_target: String::new(),
                            executable: *executable,
                            seq: 0,
                        },
                        LeafEntry::Symlink { target } => ChangeEntry {
                            path: rel_path.clone(),
                            kind: ChangeKind::Symlink as i32,
                            content: Vec::new(),
                            symlink_target: target.clone(),
                            executable: false,
                            seq: 0,
                        },
                    };

                    upserts.push(PendingMutation {
                        rel_path,
                        entry,
                        new_state: Some(SentEntry { leaf, stat }),
                    });
                }
                None => {
                    if !self.last_sent_state.contains_key(&rel_path) {
                        self.dirty.remove(&rel_path);
                        continue;
                    }
                    let entry = ChangeEntry {
                        path: rel_path.clone(),
                        kind: ChangeKind::Delete as i32,
                        content: Vec::new(),
                        symlink_target: String::new(),
                        executable: false,
                        seq: 0,
                    };
                    deletions.push(PendingMutation {
                        rel_path,
                        entry,
                        new_state: None,
                    });
                }
            }
        }

        deletions.extend(upserts);
        let mutations = deletions;
        if mutations.is_empty() {
            return Ok(());
        }

        let max_batch = self.config.batch_bytes;
        let mut idx = 0usize;
        while idx < mutations.len() {
            let start = idx;
            let mut batch_bytes = 0usize;
            while idx < mutations.len() {
                let item_bytes = entry_payload_bytes(&mutations[idx].entry);
                if idx > start && batch_bytes.saturating_add(item_bytes) > max_batch {
                    break;
                }
                batch_bytes = batch_bytes.saturating_add(item_bytes);
                idx += 1;
            }

            let slice = &mutations[start..idx];
            let first_seq = self.applied_seq + 1;
            let mut wire_entries = Vec::with_capacity(slice.len());
            for (offset, m) in slice.iter().enumerate() {
                let mut e = m.entry.clone();
                e.seq = first_seq + offset as i64;
                wire_entries.push(e);
            }

            let req = WriteChangesRequest {
                workspace_id: self.config.workspace_id.clone(),
                first_seq,
                changes: wire_entries,
            };

            match rpc::write_changes(&self.config.server_url, req).await {
                Ok(resp) => {
                    self.applied_seq = resp.applied_seq;
                    for m in slice {
                        self.dirty.remove(&m.rel_path);
                        match &m.new_state {
                            Some(sent) => {
                                self.last_sent_state
                                    .insert(m.rel_path.clone(), sent.clone());
                            }
                            None => {
                                self.last_sent_state.remove(&m.rel_path);
                            }
                        }
                    }
                }
                Err(status) if status.code() == Code::ResourceExhausted => {
                    // Server pending buffer reached maxPendingBytes; keep unsent paths queued
                    // in `self.dirty` for the next tick or flush after snapshot.
                    return Ok(());
                }
                Err(status) => {
                    return Err(anyhow::anyhow!(
                        "WriteChanges RPC failed ({}): {}",
                        status.code(),
                        status.message()
                    ));
                }
            }
        }

        Ok(())
    }

    fn remove_conflicting_hierarchy_state(&mut self, rel_path: &str) {
        // Remove any file ancestor (e.g. `a` when `a/b.txt` is written).
        for (i, ch) in rel_path.char_indices() {
            if ch == '/' {
                let ancestor = &rel_path[..i];
                self.last_sent_state.remove(ancestor);
                self.dirty.remove(ancestor);
            }
        }
        // Remove any descendant leaves (e.g. `a/b.txt` when `a` is deleted or replaced by a file).
        let prefix = format!("{rel_path}/");
        let descendants: Vec<String> = self
            .last_sent_state
            .range(prefix.clone()..)
            .take_while(|(k, _)| k.starts_with(&prefix))
            .map(|(k, _)| k.clone())
            .collect();
        for d in descendants {
            self.last_sent_state.remove(&d);
            self.dirty.remove(&d);
        }
        let dirty_desc: Vec<String> = self
            .dirty
            .paths
            .range(prefix.clone()..)
            .take_while(|k| k.starts_with(&prefix))
            .cloned()
            .collect();
        for d in dirty_desc {
            self.dirty.remove(&d);
        }
    }

    fn handle_apply(&mut self, wire_changes: Vec<WireChangeEntry>) -> Result<SyncResponse> {
        let mut entries = Vec::with_capacity(wire_changes.len());
        for wc in wire_changes {
            let entry = ChangeEntry::try_from(wc)?;
            validate_rel_path(&entry.path)?;
            entries.push(entry);
        }

        apply_changes_to_dir(&self.config.workspace_dir, &entries)?;
        self.gitignore = build_gitignore(&self.config.workspace_dir);

        for entry in &entries {
            if entry.kind() == ChangeKind::Delete {
                self.last_sent_state.remove(&entry.path);
                self.dirty.remove(&entry.path);
                self.remove_conflicting_hierarchy_state(&entry.path);
            }
        }
        {
            let mut watches_handle = self.inotify.get_ref().watches();
            self.watches
                .prune_all_missing(&mut watches_handle, &self.config.workspace_dir);
        }

        for entry in &entries {
            if entry.kind() == ChangeKind::Delete {
                continue;
            }
            self.remove_conflicting_hierarchy_state(&entry.path);
            let abs_dst = self.config.workspace_dir.join(&entry.path);
            self.ensure_ancestor_watches(&abs_dst)?;
            if let Some((leaf, stat)) = read_leaf_with_stat(&abs_dst)? {
                self.last_sent_state
                    .insert(entry.path.clone(), SentEntry { leaf, stat });
            }
            self.dirty.remove(&entry.path);
        }

        // Drain immediate self-triggered inotify events and clear dirty flags for applied paths
        // whose disk state matches `last_sent_state`.
        self.drain_inotify_events()?;
        for entry in &entries {
            let abs_dst = self.config.workspace_dir.join(&entry.path);
            match (
                read_leaf_with_stat(&abs_dst)?,
                self.last_sent_state.get(&entry.path),
            ) {
                (None, None) => self.dirty.remove(&entry.path),
                (Some((leaf, _)), Some(sent)) if leaf == sent.leaf => {
                    self.dirty.remove(&entry.path);
                }
                _ => {}
            }
        }

        Ok(SyncResponse::ok(self.applied_seq))
    }

    #[cfg(test)]
    fn handle_simulate_overflow(&mut self) -> SyncResponse {
        while self
            .inotify
            .get_mut()
            .read_events(&mut self.inotify_buf)
            .is_ok()
        {}
        self.dirty.clear();
        self.overflowed = true;
        SyncResponse::ok(self.applied_seq)
    }

    async fn handle_ipc(&mut self, req: SyncRequest) -> (SyncResponse, bool) {
        match req {
            SyncRequest::Ping => (SyncResponse::ok(self.applied_seq), false),
            SyncRequest::Flush => {
                let perf = std::env::var_os("JJ_SERVER_PERF_LOG").is_some_and(|v| v == "1");
                let t0 = std::time::Instant::now();
                let res = async {
                    let t_drain = std::time::Instant::now();
                    self.drain_inotify_events()?;
                    if self.overflowed || self.rescan_needed {
                        self.stat_rescan()?;
                    }
                    let drain_ms = t_drain.elapsed().as_secs_f64() * 1000.0;
                    let dirty_n = self.dirty.paths.len();
                    let t_flush = std::time::Instant::now();
                    self.flush_pending().await?;
                    let flush_ms = t_flush.elapsed().as_secs_f64() * 1000.0;
                    if perf {
                        eprintln!(
                            "{{\"side\":\"sync_flush\",\"dirty\":{},\"drain_ms\":{:.3},\"flush_pending_ms\":{:.3},\"total_ms\":{:.3}}}",
                            dirty_n,
                            drain_ms,
                            flush_ms,
                            t0.elapsed().as_secs_f64() * 1000.0
                        );
                    }
                    Ok::<SyncResponse, anyhow::Error>(SyncResponse::ok(self.applied_seq))
                }
                .await;
                match res {
                    Ok(resp) => (resp, false),
                    Err(err) => (SyncResponse::err(format!("{err:#}")), false),
                }
            }
            SyncRequest::Apply { changes } => match self.handle_apply(changes) {
                Ok(resp) => (resp, false),
                Err(err) => (SyncResponse::err(format!("{err:#}")), false),
            },
            SyncRequest::Rescan => {
                let res = async {
                    self.drain_inotify_events()?;
                    self.stat_rescan()?;
                    self.flush_pending().await?;
                    Ok::<SyncResponse, anyhow::Error>(SyncResponse::ok(self.applied_seq))
                }
                .await;
                match res {
                    Ok(resp) => (resp, false),
                    Err(err) => (SyncResponse::err(format!("{err:#}")), false),
                }
            }
            SyncRequest::Shutdown => {
                let _ = self.drain_inotify_events();
                if self.overflowed || self.rescan_needed {
                    let _ = self.stat_rescan();
                }
                let _ = self.flush_pending().await;
                let _ = fs::remove_file(&self.config.socket);
                (SyncResponse::ok(self.applied_seq), true)
            }
        }
    }
}

fn join_rel(prefix: &str, name: &str) -> String {
    if prefix.is_empty() {
        name.to_string()
    } else {
        format!("{prefix}/{name}")
    }
}

fn spawn_client_connection(stream: UnixStream, ctrl_tx: mpsc::UnboundedSender<ControlMsg>) {
    tokio::spawn(async move {
        let (rd, mut wr) = stream.into_split();
        let mut reader = BufReader::new(rd);
        let mut line = String::new();

        loop {
            line.clear();
            let n = match reader.read_line(&mut line).await {
                Ok(n) => n,
                Err(_) => return,
            };
            if n == 0 {
                return;
            }
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }

            let (resp, done_ack) = match serde_json::from_str::<SyncRequest>(trimmed) {
                Ok(req) => {
                    let (reply_tx, reply_rx) = oneshot::channel();
                    if ctrl_tx
                        .send(ControlMsg::Ipc {
                            req,
                            reply: reply_tx,
                        })
                        .is_err()
                    {
                        return;
                    }
                    match reply_rx.await {
                        Ok(pair) => pair,
                        Err(_) => return,
                    }
                }
                Err(err) => (
                    SyncResponse::err(format!("invalid SyncRequest: {err}")),
                    None,
                ),
            };

            if let Ok(mut out) = serde_json::to_vec(&resp) {
                out.push(b'\n');
                let _ = wr.write_all(&out).await;
                let _ = wr.flush().await;
            }
            if let Some(ack_tx) = done_ack {
                let _ = wr.shutdown().await;
                let _ = ack_tx.send(());
                return;
            }
        }
    });
}

async fn run_event_loop(
    mut state: DaemonState,
    listener: UnixListener,
    mut ctrl_rx: mpsc::UnboundedReceiver<ControlMsg>,
    ctrl_tx: mpsc::UnboundedSender<ControlMsg>,
) -> Result<()> {
    let _sock_guard = SocketGuard {
        path: state.config.socket.clone(),
    };

    let mut sigusr1 = signal(SignalKind::user_defined1()).context("register SIGUSR1 handler")?;
    let mut sigcont =
        signal(SignalKind::from_raw(libc::SIGCONT)).context("register SIGCONT handler")?;
    let mut sigterm = signal(SignalKind::terminate()).context("register SIGTERM handler")?;
    let mut sigint = signal(SignalKind::interrupt()).context("register SIGINT handler")?;

    let tick_dur = Duration::from_millis(state.config.batch_ms);
    let jump_limit = RESUME_JUMP_THRESHOLD.max(tick_dur.saturating_mul(2));
    let mut ticker = tokio::time::interval(tick_dur);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    // Consume the immediate initial tick.
    ticker.tick().await;

    let mut last_tick_wall = SystemTime::now();

    loop {
        tokio::select! {
            accept_res = listener.accept() => {
                if let Ok((stream, _)) = accept_res {
                    spawn_client_connection(stream, ctrl_tx.clone());
                }
            }

            maybe_msg = ctrl_rx.recv() => {
                let Some(msg) = maybe_msg else {
                    break;
                };
                match msg {
                    ControlMsg::Ipc { req, reply } => {
                        let (resp, should_exit) = state.handle_ipc(req).await;
                        if should_exit {
                            let (ack_tx, ack_rx) = oneshot::channel();
                            let _ = reply.send((resp, Some(ack_tx)));
                            let _ = tokio::time::timeout(Duration::from_millis(500), ack_rx).await;
                            break;
                        } else {
                            let _ = reply.send((resp, None));
                        }
                        last_tick_wall = SystemTime::now();
                    }
                    ControlMsg::DetachWatchesForTest { reply } => {
                        let mut watches_handle = state.inotify.get_ref().watches();
                        state.watches.detach_all(&mut watches_handle);
                        while state.inotify.get_mut().read_events(&mut state.inotify_buf).is_ok() {}
                        let _ = reply.send(());
                    }
                }
            }

            ready_res = state.inotify.readable() => {
                if let Ok(mut guard) = ready_res {
                    guard.clear_ready();
                    if let Err(err) = state.drain_inotify_events() {
                        eprintln!("jj-sync inotify drain warning: {err:#}");
                    }
                    if state.dirty.total_bytes() >= state.config.batch_bytes {
                        if let Err(err) = state.flush_pending().await {
                            eprintln!("jj-sync immediate batch flush warning: {err:#}");
                        }
                        last_tick_wall = SystemTime::now();
                    }
                }
            }

            _ = ticker.tick() => {
                let now_wall = SystemTime::now();
                let wall_jumped = match now_wall.duration_since(last_tick_wall) {
                    Ok(elapsed) => elapsed > jump_limit,
                    Err(_) => true,
                };
                if wall_jumped {
                    state.rescan_needed = true;
                }

                if let Err(err) = state.drain_inotify_events() {
                    eprintln!("jj-sync tick drain warning: {err:#}");
                }
                if state.overflowed || state.rescan_needed {
                    if let Err(err) = state.stat_rescan() {
                        eprintln!("jj-sync stat rescan warning: {err:#}");
                    }
                }
                if !state.dirty.is_empty() {
                    if let Err(err) = state.flush_pending().await {
                        eprintln!("jj-sync tick flush warning: {err:#}");
                    }
                }
                last_tick_wall = SystemTime::now();
            }

            _ = sigusr1.recv() => {
                state.rescan_needed = true;
                let _ = state.drain_inotify_events();
                if let Err(err) = state.stat_rescan() {
                    eprintln!("jj-sync SIGUSR1 rescan warning: {err:#}");
                }
                if let Err(err) = state.flush_pending().await {
                    eprintln!("jj-sync SIGUSR1 flush warning: {err:#}");
                }
                last_tick_wall = SystemTime::now();
            }

            _ = sigcont.recv() => {
                state.rescan_needed = true;
                let _ = state.drain_inotify_events();
                if let Err(err) = state.stat_rescan() {
                    eprintln!("jj-sync SIGCONT rescan warning: {err:#}");
                }
                if let Err(err) = state.flush_pending().await {
                    eprintln!("jj-sync SIGCONT flush warning: {err:#}");
                }
                last_tick_wall = SystemTime::now();
            }

            _ = sigterm.recv() => {
                let _ = state.drain_inotify_events();
                let _ = state.flush_pending().await;
                let _ = fs::remove_file(&state.config.socket);
                break;
            }

            _ = sigint.recv() => {
                let _ = state.drain_inotify_events();
                let _ = state.flush_pending().await;
                let _ = fs::remove_file(&state.config.socket);
                break;
            }
        }
    }

    let _ = fs::remove_file(&state.config.socket);
    Ok(())
}

/// Starts `jj-sync` asynchronously in the current Tokio runtime and returns a `DaemonHandle`
/// once the `inotify` baseline and Unix socket listener are bound and ready.
pub async fn spawn_daemon(config: DaemonConfig) -> Result<DaemonHandle> {
    let socket = config.socket.clone();
    let state = DaemonState::initialize(config).await?;
    let listener = bind_unix_socket(&socket)?;
    let (ctrl_tx, ctrl_rx) = mpsc::unbounded_channel();
    let loop_tx = ctrl_tx.clone();
    let join = tokio::spawn(async move { run_event_loop(state, listener, ctrl_rx, loop_tx).await });
    Ok(DaemonHandle {
        socket,
        ctrl_tx,
        join,
    })
}

/// Runs the `jj-sync` daemon until `Shutdown`, `SIGTERM`, or `SIGINT`.
pub async fn run_daemon(config: DaemonConfig) -> Result<()> {
    let socket = config.socket.clone();
    let state = DaemonState::initialize(config).await?;
    let listener = bind_unix_socket(&socket)?;
    let (ctrl_tx, ctrl_rx) = mpsc::unbounded_channel();
    run_event_loop(state, listener, ctrl_rx, ctrl_tx).await
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::{symlink, PermissionsExt};

    use jj_client_common::test_support::isolated_temp_root;
    use tempfile::Builder;

    use super::*;
    use crate::cli::{DEFAULT_BATCH_BYTES, DEFAULT_BATCH_MS};

    #[test]
    fn ipc_protocol_rejects_simulate_overflow_in_daemon() {
        let err = serde_json::from_str::<SyncRequest>(r#"{"op":"simulate_overflow"}"#);
        assert!(
            err.is_err(),
            "production SyncRequest must reject simulate_overflow"
        );
    }

    #[tokio::test]
    async fn simulate_overflow_and_stat_rescan_recover_all_mutation_kinds() {
        let tmp = Builder::new()
            .prefix("daemon-overflow-")
            .tempdir_in(isolated_temp_root())
            .unwrap();
        let ws_dir = tmp.path().join("ws");
        fs::create_dir_all(ws_dir.join("manual/keep_or_move")).unwrap();
        fs::write(ws_dir.join("manual/to_delete.txt"), b"bye\n").unwrap();
        fs::write(ws_dir.join("manual/to_modify.txt"), b"before\n").unwrap();
        let chmod_file = ws_dir.join("manual/toggle.sh");
        fs::write(&chmod_file, b"#!/bin/sh\necho 1\n").unwrap();
        fs::set_permissions(&chmod_file, fs::Permissions::from_mode(0o644)).unwrap();
        fs::write(ws_dir.join("manual/keep_or_move/inside.txt"), b"inside\n").unwrap();
        symlink("to_modify.txt", ws_dir.join("manual/sym")).unwrap();

        let mut state = DaemonState::initialize(DaemonConfig {
            workspace_dir: ws_dir.clone(),
            server_url: "http://127.0.0.1:1".into(),
            workspace_id: "unit/default".into(),
            socket: tmp.path().join("sync.sock"),
            batch_ms: DEFAULT_BATCH_MS,
            batch_bytes: DEFAULT_BATCH_BYTES,
            rescan_on_start: false,
        })
        .await
        .unwrap();

        fs::write(ws_dir.join("manual/created_before_overflow.txt"), b"new\n").unwrap();
        fs::write(
            ws_dir.join("manual/to_modify.txt"),
            b"after-modify-longer\n",
        )
        .unwrap();
        fs::remove_file(ws_dir.join("manual/to_delete.txt")).unwrap();
        fs::rename(
            ws_dir.join("manual/keep_or_move"),
            ws_dir.join("manual/renamed_dir"),
        )
        .unwrap();
        fs::set_permissions(&chmod_file, fs::Permissions::from_mode(0o755)).unwrap();
        fs::remove_file(ws_dir.join("manual/sym")).unwrap();
        symlink("../created_before_overflow.txt", ws_dir.join("manual/sym")).unwrap();

        let resp = state.handle_simulate_overflow();
        assert!(resp.ok);
        assert!(state.overflowed);
        assert!(state.dirty.is_empty());

        state.stat_rescan().unwrap();
        assert!(!state.overflowed);
        for expected in [
            "manual/created_before_overflow.txt",
            "manual/to_modify.txt",
            "manual/to_delete.txt",
            "manual/keep_or_move/inside.txt",
            "manual/renamed_dir/inside.txt",
            "manual/toggle.sh",
            "manual/sym",
        ] {
            assert!(
                state.dirty.paths.contains(expected),
                "stat_rescan missed dirty path {expected:?}; dirty={:?}",
                state.dirty.paths
            );
        }
    }
}
