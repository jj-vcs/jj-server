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

//! Synchronous in-process write buffer coalescing `jj_lib` transaction writes into
//! `WriteFiles` and `BatchWrite` RPCs.
//!
//! # Authority and Crash-Safety Ordering
//! Stages small files, symlinks, trees, commits, views, and operations in memory with
//! locally computed canonical digests and flushes them synchronously at publish barriers
//! (`update_op_heads`), query barriers (`get_op_heads`, prefix resolution), batch thresholds,
//! or CLI exit (`flush_all_write_batches`). Never defers writes asynchronously in the
//! background, preserving Milestone 1 write-before-publish durability.
//!
//! # Concurrency and Merge Invariants
//! Deduplicates repeated writes within a batch, serves read-your-writes lookups for staged
//! objects, serializes flushes off the short-lived state mutex, and falls back transparently
//! to legacy per-object RPCs when an older server returns `UNIMPLEMENTED`.
//!
//! A staged operation may already have been shown to the user (`--no-integrate-operation`), so
//! what is staged after it never shares a request with it: the operation and everything staged
//! before it become a segment of their own, and segments are sent oldest first. A rejection then
//! drops the rejected segment and what depends on it, never an operation in another segment that
//! doesn't. A segment may hold writes of several threads, and those share its fate.
//! A flush sends what was staged when it started; what other threads stage meanwhile waits for
//! a flush of its own.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures::stream::{self, StreamExt as _, TryStreamExt as _};
use jj_server_common::backend::{
    BatchCommitItem, BatchPublishOperation, BatchSymlinkItem, BatchTreeItem, BatchWriteRequest,
    Commit, TreeEntry, WriteCommitRequest, WriteFileChunk, WriteFileItem, WriteFileRequest,
    WriteFilesRequest, WriteSymlinkRequest, WriteTreeRequest, tree_value,
};
use jj_server_common::op_store::{
    Operation, PublishOperationRequest, UpdateOpHeadsRequest, View, WriteOperationRequest,
    WriteViewRequest,
};
use prost::Message as _;

use crate::util::{
    PUBLISH_TIMEOUT, UploadOutcome, UploadStalls, connect_backend_client, connect_op_store_client,
    publish_timeout, run_async, send_publish, send_upload, send_upload_stream,
};

/// Maximum single-file size staged inline in `WriteBatcher` (1 MiB). Larger files bypass
/// batching and stream immediately through `WriteFileStream`.
pub const INLINE_BATCH_FILE_MAX_BYTES: usize = 1024 * 1024;

/// Proactive client-side file count flush threshold (below server's 1,000-file cap).
const CLIENT_MAX_BATCH_FILES: usize = 500;
/// Proactive client-side combined inline file byte flush threshold (below server's 16 MiB cap).
const CLIENT_MAX_BATCH_FILE_BYTES: usize = 8 * 1024 * 1024;
/// Proactive client-side total serialized batch byte cap across all staged object types
/// (files, symlinks, trees, and commits), well below the 64 MiB gRPC message cap.
const CLIENT_MAX_BATCH_TOTAL_BYTES: usize = 16 * 1024 * 1024;
/// Conservative upper bound on a single encoded `BatchWriteRequest` or `WriteFilesRequest`
/// (below 64 MiB gRPC cap); batches exceeding this fall back to per-object RPCs rather than
/// failing tonic encoding.
pub(crate) const MAX_BATCH_REQUEST_ENCODED_BYTES: usize = 56 * 1024 * 1024;
// jj-server never accepts less than this (the lower bound of `--grpc-max-message-bytes`).
const _: () = assert!(MAX_BATCH_REQUEST_ENCODED_BYTES <= jj_server_common::MAX_GRPC_MESSAGE_BYTES);
/// Proactive client-side total object flush threshold (below server's 2,000-object cap).
const CLIENT_MAX_BATCH_OBJECTS: usize = 1_000;
/// How many permanent rejections the batcher remembers, to explain later reads of what it dropped.
const MAX_REJECTIONS: usize = 16;
/// How many operations sent without being published the batcher remembers. In a long-lived process
/// that sends more, the oldest are forgotten. Publishing such an operation first sends everything
/// staged, other threads' writes included, and fails if those are rejected.
const MAX_SENT_OPERATIONS: usize = 1_024;
/// How long the flush at exit waits for the server's next answer. It is twice the server's default
/// deadline for unary RPCs, so such a server gets to answer first even if it is slow. Every answer
/// starts it anew, so it limits a stall and not how much can be flushed. A `WriteFileStream` counts
/// as silence until it is done, though the server gives it longer. It is only used for servers
/// without `WriteFiles`.
const EXIT_FLUSH_STALL_TIMEOUT: Duration = Duration::from_secs(120);
/// Bounded concurrency for legacy per-object fallback uploads.
const FALLBACK_CONCURRENCY: usize = 16;

fn estimate_file_bytes(path: &str, content: &[u8]) -> usize {
    content
        .len()
        .saturating_add(path.len())
        .saturating_add(jj_server_common::FILE_ID_LENGTH)
        .saturating_add(16)
}

fn estimate_symlink_bytes(path: &str, target: &str) -> usize {
    target
        .len()
        .saturating_add(path.len())
        .saturating_add(jj_server_common::SYMLINK_ID_LENGTH)
        .saturating_add(16)
}

fn estimate_tree_bytes(path: &str, entries: &[TreeEntry]) -> usize {
    entries.iter().fold(
        path.len()
            .saturating_add(jj_server_common::TREE_ID_LENGTH)
            .saturating_add(16),
        |acc, e| acc.saturating_add(e.encoded_len()).saturating_add(4),
    )
}

fn estimate_commit_bytes(commit: &Commit) -> usize {
    commit.encoded_len().saturating_add(16)
}

type BatcherKey = (String, String, String);

static WRITE_BATCHERS: LazyLock<Mutex<HashMap<BatcherKey, Arc<WriteBatcher>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Returns whether synchronous client-side write batching is enabled (default `true`,
/// disabled when `JJ_SERVER_BATCH_WRITES` is `0`, `false`, `no`, or `off`).
pub fn is_batch_writes_enabled() -> bool {
    match std::env::var("JJ_SERVER_BATCH_WRITES") {
        Ok(val) => !matches!(
            val.trim().to_ascii_lowercase().as_str(),
            "0" | "false" | "no" | "off"
        ),
        Err(_) => true,
    }
}

/// Returns the shared [`WriteBatcher`] for `(server_url, project_id, repo_id)` so
/// `JjServerBackend`, `JjServerOpStore`, and `JjServerOpHeadsStore` loaded together
/// coalesce writes within each `jj_lib` transaction.
pub fn shared_write_batcher(
    server_url: &str,
    project_id: &str,
    repo_id: &str,
) -> Arc<WriteBatcher> {
    let normalized_url = server_url.trim().trim_end_matches('/').to_string();
    let key = (
        normalized_url.clone(),
        project_id.to_string(),
        repo_id.to_string(),
    );
    let mut map = WRITE_BATCHERS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Arc::clone(
        map.entry(key)
            .or_insert_with(|| Arc::new(WriteBatcher::new(normalized_url, project_id, repo_id))),
    )
}

/// Looks up an already-registered shared [`WriteBatcher`] without inserting a new entry.
pub fn get_shared_write_batcher(
    server_url: &str,
    project_id: &str,
    repo_id: &str,
) -> Option<Arc<WriteBatcher>> {
    let normalized_url = server_url.trim().trim_end_matches('/').to_string();
    let key = (normalized_url, project_id.to_string(), repo_id.to_string());
    let map = WRITE_BATCHERS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    map.get(&key).cloned()
}

#[cfg(test)]
pub(crate) fn remove_shared_write_batcher(server_url: &str, project_id: &str, repo_id: &str) {
    let normalized_url = server_url.trim().trim_end_matches('/').to_string();
    let key = (normalized_url, project_id.to_string(), repo_id.to_string());
    let mut map = WRITE_BATCHERS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    map.remove(&key);
}

fn flush_matching_write_batches(
    predicate: impl Fn(&WriteBatcher) -> bool,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let batchers: Vec<Arc<WriteBatcher>> = {
        let map = WRITE_BATCHERS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.values().cloned().collect()
    };
    let pending: Vec<Arc<WriteBatcher>> = batchers.into_iter().filter(|b| predicate(b)).collect();
    if pending.is_empty() {
        return Ok(());
    }
    run_async(move || async move {
        let several = pending.len() > 1;
        let mut errors = Vec::new();
        for batcher in pending {
            if let Err(err) = batcher.flush_at_exit(EXIT_FLUSH_STALL_TIMEOUT).await {
                errors.push(if several {
                    format!("repository {}: {err}", batcher.repo_id)
                } else {
                    err.to_string()
                });
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; ").into())
        }
    })
}

/// Synchronously flushes any remaining staged writes across all registered batchers (for
/// example, unpublished operations created under `--no-integrate-operation`). Gives up on a
/// server that stops answering. The error names the operations that may not be on the server.
pub fn flush_all_write_batches() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    flush_matching_write_batches(|b| b.has_pending_writes())
}

/// Synchronously flushes registered batchers that hold staged operations, other than ones whose
/// publish failed (for example, an already-announced `--no-integrate-operation` snapshot when a
/// subsequent CLI step exits non-zero). Gives up and reports errors like
/// [`flush_all_write_batches`].
pub fn flush_all_staged_operations() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    flush_matching_write_batches(|b| b.has_staged_operations_to_flush())
}

#[derive(Clone)]
struct StagedFile {
    file_id: Vec<u8>,
    path: String,
    content: Bytes,
}

#[derive(Clone)]
struct StagedSymlink {
    symlink_id: Vec<u8>,
    path: String,
    target: String,
}

#[derive(Clone)]
struct StagedTree {
    tree_id: Vec<u8>,
    path: String,
    entries: Vec<TreeEntry>,
}

/// Staged writes taken out of [`BatchState`]'s current layers: being sent, or waiting as an
/// earlier segment.
#[derive(Default)]
struct InFlightBatch {
    files: Vec<StagedFile>,
    files_by_id: HashMap<Vec<u8>, Bytes>,
    symlinks: Vec<StagedSymlink>,
    symlinks_by_id: HashMap<Vec<u8>, String>,
    trees: Vec<StagedTree>,
    trees_by_id: HashMap<Vec<u8>, Vec<TreeEntry>>,
    commits: Vec<Commit>,
    commits_by_id: HashMap<Vec<u8>, Commit>,
    views: Vec<(Vec<u8>, View)>,
    views_by_id: HashMap<Vec<u8>, View>,
    operations: Vec<(Vec<u8>, Operation)>,
    operations_by_id: HashMap<Vec<u8>, Operation>,
    /// [`Self::estimate_total_bytes`] while this is an earlier segment, which counts towards the
    /// flush thresholds.
    segment_bytes: usize,
    /// Position among the earlier segments, in the order they were sealed. Kept when the segment
    /// goes back after a failed flush.
    seq: u64,
}

impl InFlightBatch {
    fn total_objects(&self) -> usize {
        self.files.len() + self.symlinks.len() + self.trees.len() + self.commits.len()
    }

    fn estimate_total_bytes(&self) -> usize {
        let files = self
            .files
            .iter()
            .map(|f| estimate_file_bytes(&f.path, &f.content));
        let symlinks = self
            .symlinks
            .iter()
            .map(|s| estimate_symlink_bytes(&s.path, &s.target));
        let trees = self
            .trees
            .iter()
            .map(|t| estimate_tree_bytes(&t.path, &t.entries));
        let commits = self.commits.iter().map(estimate_commit_bytes);
        files
            .chain(symlinks)
            .chain(trees)
            .chain(commits)
            .fold(0, usize::saturating_add)
    }

    fn is_empty(&self) -> bool {
        self.files.is_empty()
            && self.symlinks.is_empty()
            && self.trees.is_empty()
            && self.commits.is_empty()
            && self.views.is_empty()
            && self.operations.is_empty()
    }

    /// The payloads to send; the batch itself stays readable meanwhile.
    fn to_send(&self) -> DrainedBatch {
        (
            DrainedObjects {
                files: self.files.clone(),
                symlinks: self.symlinks.clone(),
                trees: self.trees.clone(),
                commits: self.commits.clone(),
            },
            self.views.clone(),
            self.operations.clone(),
        )
    }

    /// Removes the objects that are also in `sent`. Returns whether there were any.
    fn remove_objects_of(&mut self, sent: &Self) -> bool {
        let before = self.total_objects();
        self.files
            .retain(|f| !sent.files_by_id.contains_key(&f.file_id));
        self.files_by_id
            .retain(|id, _| !sent.files_by_id.contains_key(id));
        self.symlinks
            .retain(|s| !sent.symlinks_by_id.contains_key(&s.symlink_id));
        self.symlinks_by_id
            .retain(|id, _| !sent.symlinks_by_id.contains_key(id));
        self.trees
            .retain(|t| !sent.trees_by_id.contains_key(&t.tree_id));
        self.trees_by_id
            .retain(|id, _| !sent.trees_by_id.contains_key(id));
        self.commits
            .retain(|c| !sent.commits_by_id.contains_key(&c.commit_id));
        self.commits_by_id
            .retain(|id, _| !sent.commits_by_id.contains_key(id));
        self.total_objects() != before
    }

    /// Drops everything that depends on `rejected`, directly or through other dropped items,
    /// and adds it to `rejected`. Batches must come in the order they were staged. It is a single
    /// pass, so it relies on items being staged after what they refer to, as jj writes them
    /// (subtrees before their parent tree). An item of this batch that was staged again after the
    /// rejected copy is here to be sent, so what depends on it stays.
    fn drop_dependents(&mut self, rejected: &mut RejectedIds) {
        for file_id in self.files_by_id.keys() {
            rejected.files.remove(file_id);
        }
        for symlink_id in self.symlinks_by_id.keys() {
            rejected.symlinks.remove(symlink_id);
        }
        self.trees.retain(|tree| {
            let keep = !rejected.has_dependency_of_tree(&tree.entries);
            if !keep {
                self.trees_by_id.remove(&tree.tree_id);
            }
            rejected.trees.set(&tree.tree_id, !keep);
            keep
        });
        self.commits.retain(|commit| {
            let keep = !rejected.has_dependency_of_commit(commit);
            if !keep {
                self.commits_by_id.remove(&commit.commit_id);
            }
            rejected.commits.set(&commit.commit_id, !keep);
            keep
        });
        self.views.retain(|(view_id, view)| {
            let keep = !rejected.has_dependency_of_view(view);
            if !keep {
                self.views_by_id.remove(view_id);
            }
            rejected.views.set(view_id, !keep);
            keep
        });
        self.operations.retain(|(op_id, op)| {
            let keep = !rejected.has_dependency_of_operation(op);
            if !keep {
                self.operations_by_id.remove(op_id);
            }
            rejected.operations.set(op_id, !keep);
            keep
        });
    }
}

#[derive(Default)]
struct IdSet(HashSet<Vec<u8>>);

impl IdSet {
    fn set(&mut self, id: &[u8], present: bool) {
        if present {
            self.0.insert(id.to_vec());
        } else {
            self.0.remove(id);
        }
    }

    fn remove(&mut self, id: &[u8]) {
        self.0.remove(id);
    }

    fn contains(&self, id: &[u8]) -> bool {
        self.0.contains(id)
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum ObjectKind {
    File,
    Symlink,
    Tree,
    Commit,
    View,
    Operation,
}

/// A permanent rejection by the server.
struct Rejection {
    reason: String,
    dropped: RejectedIds,
}

/// Why the server doesn't have an object: this batcher dropped it. The `source` is the server's
/// answer to the read.
#[derive(Debug)]
struct NotSaved {
    reason: String,
    source: Option<Box<dyn std::error::Error + Send + Sync>>,
}

impl std::fmt::Display for NotSaved {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "it wasn't saved, because the server rejected earlier writes: {}",
            self.reason
        )
    }
}

impl std::error::Error for NotSaved {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source.as_deref().map(|err| err as _)
    }
}

/// The ids of a permanently rejected batch and of what was dropped because of it.
#[derive(Default)]
struct RejectedIds {
    files: IdSet,
    symlinks: IdSet,
    trees: IdSet,
    commits: IdSet,
    views: IdSet,
    operations: IdSet,
}

impl RejectedIds {
    fn new(batch: InFlightBatch) -> Self {
        Self {
            files: IdSet(batch.files_by_id.into_keys().collect()),
            symlinks: IdSet(batch.symlinks_by_id.into_keys().collect()),
            trees: IdSet(batch.trees_by_id.into_keys().collect()),
            commits: IdSet(batch.commits_by_id.into_keys().collect()),
            views: IdSet(batch.views_by_id.into_keys().collect()),
            operations: IdSet(batch.operations_by_id.into_keys().collect()),
        }
    }

    fn is_empty(&self) -> bool {
        [
            &self.files,
            &self.symlinks,
            &self.trees,
            &self.commits,
            &self.views,
            &self.operations,
        ]
        .iter()
        .all(|ids| ids.0.is_empty())
    }

    fn contains(&self, kind: ObjectKind, id: &[u8]) -> bool {
        match kind {
            ObjectKind::File => &self.files,
            ObjectKind::Symlink => &self.symlinks,
            ObjectKind::Tree => &self.trees,
            ObjectKind::Commit => &self.commits,
            ObjectKind::View => &self.views,
            ObjectKind::Operation => &self.operations,
        }
        .contains(id)
    }

    fn has_dependency_of_tree(&self, entries: &[TreeEntry]) -> bool {
        entries.iter().any(|entry| {
            match entry.value.as_ref().and_then(|value| value.value.as_ref()) {
                Some(tree_value::Value::File(file)) => self.files.contains(&file.id),
                Some(tree_value::Value::SymlinkId(id)) => self.symlinks.contains(id),
                Some(tree_value::Value::TreeId(id)) => self.trees.contains(id),
                _ => false,
            }
        })
    }

    fn has_dependency_of_commit(&self, commit: &Commit) -> bool {
        commit.root_tree_id.iter().any(|id| self.trees.contains(id))
            || commit
                .parent_commit_ids
                .iter()
                .any(|id| self.commits.contains(id))
    }

    fn has_dependency_of_view(&self, view: &View) -> bool {
        let remote_targets = view
            .remote_bookmarks
            .values()
            .filter_map(|remote_ref| remote_ref.target.as_ref());
        let targets = view.local_bookmarks.values().chain(remote_targets);
        view.head_ids
            .iter()
            .chain(view.wc_commit_ids.values())
            .chain(
                targets.flat_map(|t| t.removes.iter().chain(&t.adds).map(|term| &term.commit_id)),
            )
            .any(|id| self.commits.contains(id))
    }

    fn has_dependency_of_operation(&self, op: &Operation) -> bool {
        self.views.contains(&op.view_id)
            || op.parents.iter().any(|id| self.operations.contains(id))
            || op.commit_predecessors.iter().any(|p| {
                self.commits.contains(&p.commit_id)
                    || p.predecessor_ids.iter().any(|id| self.commits.contains(id))
            })
    }
}

type DrainedBatch = (
    DrainedObjects,
    Vec<(Vec<u8>, View)>,
    Vec<(Vec<u8>, Operation)>,
);

/// How long a flush may take, and what it does with writes that fail for good.
#[derive(Clone, Copy)]
enum FlushLimit {
    /// No limit. Permanently rejected writes are dropped.
    None,
    /// Until the server hasn't answered any request for this long. Permanently rejected writes
    /// are dropped.
    Stall(Duration),
    /// Until `deadline`, `timeout` after the flush was asked for. Every write that fails stays
    /// staged.
    BestEffort {
        timeout: Duration,
        deadline: tokio::time::Instant,
    },
}

#[derive(Default)]
struct BatchState {
    files: Vec<StagedFile>,
    files_by_id: HashMap<Vec<u8>, Bytes>,
    staged_file_bytes: usize,
    staged_total_bytes: usize,

    symlinks: Vec<StagedSymlink>,
    symlinks_by_id: HashMap<Vec<u8>, String>,

    trees: Vec<StagedTree>,
    trees_by_id: HashMap<Vec<u8>, Vec<TreeEntry>>,

    commits: Vec<Commit>,
    commits_by_id: HashMap<Vec<u8>, Commit>,

    views: Vec<(Vec<u8>, View)>,
    views_by_id: HashMap<Vec<u8>, View>,

    operations: Vec<(Vec<u8>, Operation)>,
    operations_by_id: HashMap<Vec<u8>, Operation>,

    in_flight: InFlightBatch,
    /// Segments sealed by [`Self::seal_operations`], oldest first. Everything here was staged
    /// after `in_flight` and before the layers above.
    earlier: VecDeque<InFlightBatch>,
    /// The `seq` of the segment sealed last; the first one gets 1.
    last_seq: u64,
    /// Operations whose publish failed and that are still staged. The command that made them
    /// reported the failure, so they are no reason to flush on a non-zero exit. If another
    /// operation is, the flush sends them too: the server then has them, unpublished.
    failed_publishes: HashSet<Vec<u8>>,
    /// The last [`MAX_SENT_OPERATIONS`] operations that are on the server, with all they depend
    /// on, but that this batcher hasn't published.
    sent_operations: VecDeque<Vec<u8>>,
    /// The last [`MAX_REJECTIONS`] permanent rejections, oldest first.
    rejections: VecDeque<Rejection>,
}

impl BatchState {
    fn total_objects(&self) -> usize {
        self.files.len() + self.symlinks.len() + self.trees.len() + self.commits.len()
    }

    fn is_empty(&self) -> bool {
        self.files.is_empty()
            && self.symlinks.is_empty()
            && self.trees.is_empty()
            && self.commits.is_empty()
            && self.views.is_empty()
            && self.operations.is_empty()
            && self.earlier.is_empty()
            && self.in_flight.is_empty()
    }

    /// Finds an object in the earlier segments or the batch being sent.
    fn find_taken<T>(&self, find: impl Fn(&InFlightBatch) -> Option<&T>) -> Option<&T> {
        self.earlier
            .iter()
            .chain(std::iter::once(&self.in_flight))
            .find_map(find)
    }

    fn is_operation_pending(&self, op_id: &[u8]) -> bool {
        self.operations_by_id.contains_key(op_id)
            || self.find_taken(|b| b.operations_by_id.get(op_id)).is_some()
    }

    /// The ids of the operations that aren't known to be on the server, oldest first.
    fn pending_operation_ids(&self) -> Vec<Vec<u8>> {
        std::iter::once(&self.in_flight)
            .chain(&self.earlier)
            .flat_map(|batch| &batch.operations)
            .chain(&self.operations)
            .map(|(op_id, _)| op_id.clone())
            .collect()
    }

    /// Moves every staged layer out, leaving nothing staged.
    fn take_staged(&mut self) -> InFlightBatch {
        self.staged_file_bytes = 0;
        self.staged_total_bytes = 0;
        InFlightBatch {
            files: std::mem::take(&mut self.files),
            files_by_id: std::mem::take(&mut self.files_by_id),
            symlinks: std::mem::take(&mut self.symlinks),
            symlinks_by_id: std::mem::take(&mut self.symlinks_by_id),
            trees: std::mem::take(&mut self.trees),
            trees_by_id: std::mem::take(&mut self.trees_by_id),
            commits: std::mem::take(&mut self.commits),
            commits_by_id: std::mem::take(&mut self.commits_by_id),
            views: std::mem::take(&mut self.views),
            views_by_id: std::mem::take(&mut self.views_by_id),
            operations: std::mem::take(&mut self.operations),
            operations_by_id: std::mem::take(&mut self.operations_by_id),
            segment_bytes: 0,
            seq: 0,
        }
    }

    /// Makes `batch` what is staged. Nothing else may be.
    fn set_staged(&mut self, batch: InFlightBatch) {
        self.files = batch.files;
        self.files_by_id = batch.files_by_id;
        self.symlinks = batch.symlinks;
        self.symlinks_by_id = batch.symlinks_by_id;
        self.trees = batch.trees;
        self.trees_by_id = batch.trees_by_id;
        self.commits = batch.commits;
        self.commits_by_id = batch.commits_by_id;
        self.views = batch.views;
        self.views_by_id = batch.views_by_id;
        self.operations = batch.operations;
        self.operations_by_id = batch.operations_by_id;
        self.recompute_bytes();
    }

    /// Objects staged now or waiting in earlier segments.
    fn unsent_objects(&self) -> usize {
        self.earlier
            .iter()
            .fold(self.total_objects(), |n, b| n + b.total_objects())
    }

    /// Estimated bytes of the objects that [`Self::unsent_objects`] counts.
    fn unsent_bytes(&self) -> usize {
        self.earlier.iter().fold(self.staged_total_bytes, |n, b| {
            n.saturating_add(b.segment_bytes)
        })
    }

    /// Call before staging an object or a view: if an operation is staged, it and everything
    /// staged before it become a segment of their own, so that a rejection of what follows can't
    /// take the operation with it. An operation staged right after another one needs no new
    /// segment: operations are written one by one, in order.
    fn seal_operations(&mut self) {
        if !self.operations.is_empty() {
            self.seal_all();
        }
    }

    /// Makes `segment` the last earlier segment, unless it is empty. Returns the `seq` of the
    /// last one: a flush that starts now sends the segments up to it.
    fn push_segment(&mut self, mut segment: InFlightBatch) -> u64 {
        if !segment.is_empty() {
            self.last_seq += 1;
            segment.seq = self.last_seq;
            segment.segment_bytes = segment.estimate_total_bytes();
            self.earlier.push_back(segment);
        }
        self.last_seq
    }

    /// Seals everything staged. Like the other `seal_*` methods, returns the `seq` up to which
    /// the caller's flush has to send.
    fn seal_all(&mut self) -> u64 {
        let segment = self.take_staged();
        self.push_segment(segment)
    }

    /// Seals the staged files. Returns `None` if there are none.
    fn seal_files(&mut self) -> Option<u64> {
        if self.files.is_empty() {
            return None;
        }
        let segment = InFlightBatch {
            files: std::mem::take(&mut self.files),
            files_by_id: std::mem::take(&mut self.files_by_id),
            ..Default::default()
        };
        self.recompute_bytes();
        Some(self.push_segment(segment))
    }

    /// Seals the staged files, symlinks, trees and commits.
    fn seal_objects(&mut self) -> u64 {
        let mut segment = self.take_staged();
        let rest = InFlightBatch {
            views: std::mem::take(&mut segment.views),
            views_by_id: std::mem::take(&mut segment.views_by_id),
            operations: std::mem::take(&mut segment.operations),
            operations_by_id: std::mem::take(&mut segment.operations_by_id),
            ..Default::default()
        };
        self.set_staged(rest);
        self.push_segment(segment)
    }

    /// Seals what has to be on the server before the operation `op_id` can be published: up to
    /// the segment that holds it, nothing if it was sent already, and everything staged if this
    /// batcher doesn't know it.
    fn seal_for_publish(&mut self, op_id: &[u8]) -> u64 {
        let segment = self
            .earlier
            .iter()
            .find(|b| b.operations_by_id.contains_key(op_id));
        if let Some(segment) = segment {
            segment.seq
        } else if !self.operations_by_id.contains_key(op_id)
            && self.sent_operations.iter().any(|id| id == op_id)
        {
            0
        } else {
            self.seal_all()
        }
    }

    /// Starts sending the oldest earlier segment if its `seq` is at most `last`.
    fn begin_flush_segment(&mut self, last: u64) -> Option<DrainedBatch> {
        debug_assert!(self.in_flight.is_empty());
        self.in_flight = self.earlier.pop_front_if(|segment| segment.seq <= last)?;
        Some(self.in_flight.to_send())
    }

    fn recompute_bytes(&mut self) {
        let mut file_bytes = 0usize;
        let mut total = 0usize;
        for f in &self.files {
            file_bytes = file_bytes.saturating_add(f.content.len());
            total = total.saturating_add(estimate_file_bytes(&f.path, &f.content));
        }
        for s in &self.symlinks {
            total = total.saturating_add(estimate_symlink_bytes(&s.path, &s.target));
        }
        for t in &self.trees {
            total = total.saturating_add(estimate_tree_bytes(&t.path, &t.entries));
        }
        for c in &self.commits {
            total = total.saturating_add(estimate_commit_bytes(c));
        }
        self.staged_file_bytes = file_bytes;
        self.staged_total_bytes = total;
    }

    fn clear_in_flight(&mut self) {
        let sent = std::mem::take(&mut self.in_flight);
        self.unstage_sent_objects(&sent);
        for (op_id, _) in sent.operations {
            self.remember_sent_operation(op_id);
        }
    }

    /// Unstages objects that were staged again while `sent`, which the server now has, was being
    /// sent. They aren't left out when they are staged: had the server rejected `sent`, they and
    /// what depends on them would still have to be sent.
    fn unstage_sent_objects(&mut self, sent: &InFlightBatch) {
        if sent.total_objects() == 0 {
            return;
        }
        self.earlier.retain_mut(|segment| {
            if segment.remove_objects_of(sent) {
                segment.segment_bytes = segment.estimate_total_bytes();
            }
            !segment.is_empty()
        });
        let mut staged = self.take_staged();
        staged.remove_objects_of(sent);
        self.set_staged(staged);
    }

    fn remember_sent_operation(&mut self, op_id: Vec<u8>) {
        self.failed_publishes.remove(&op_id);
        if self.sent_operations.len() == MAX_SENT_OPERATIONS {
            self.sent_operations.pop_front();
        }
        self.sent_operations.push_back(op_id);
    }

    /// The server has the in-flight objects, so a later failure of this flush no longer concerns
    /// them or what depends on them.
    fn in_flight_objects_sent(&mut self) {
        let batch = std::mem::take(&mut self.in_flight);
        self.unstage_sent_objects(&batch);
        self.in_flight = InFlightBatch {
            views: batch.views,
            views_by_id: batch.views_by_id,
            operations: batch.operations,
            operations_by_id: batch.operations_by_id,
            seq: batch.seq,
            ..Default::default()
        };
    }

    /// Like [`Self::in_flight_objects_sent`], for one view.
    fn in_flight_view_sent(&mut self, view_id: &[u8]) {
        self.in_flight.views.retain(|(id, _)| id != view_id);
        self.in_flight.views_by_id.remove(view_id);
    }

    /// Like [`Self::in_flight_objects_sent`], for one operation.
    fn in_flight_operation_sent(&mut self, op_id: &[u8]) {
        self.in_flight.operations.retain(|(id, _)| id != op_id);
        self.in_flight.operations_by_id.remove(op_id);
        self.remember_sent_operation(op_id.to_vec());
    }

    /// Drops permanently rejected in-flight payloads along with everything staged that depends on
    /// them, so that nothing is sent whose dependencies the server lacks. What doesn't depend on
    /// them stays: another thread may have staged it, and already announced its operation.
    /// Operations staged before the rejected payloads are not here any more: their segment was
    /// sent first. `reason` is kept for later reads of what was dropped.
    fn drop_in_flight_and_dependents(&mut self, reason: String) {
        let mut rejected = RejectedIds::new(std::mem::take(&mut self.in_flight));
        self.earlier.retain_mut(|segment| {
            segment.drop_dependents(&mut rejected);
            segment.segment_bytes = segment.estimate_total_bytes();
            !segment.is_empty()
        });
        let mut staged = self.take_staged();
        staged.drop_dependents(&mut rejected);
        self.set_staged(staged);
        let mut failed_publishes = std::mem::take(&mut self.failed_publishes);
        failed_publishes.retain(|op_id| self.is_operation_pending(op_id));
        self.failed_publishes = failed_publishes;
        if rejected.is_empty() {
            // As when an operation that isn't staged is published.
            return;
        }
        if self.rejections.len() == MAX_REJECTIONS {
            self.rejections.pop_front();
        }
        self.rejections.push_back(Rejection {
            reason,
            dropped: rejected,
        });
    }

    /// Puts failed in-flight items back ahead of everything staged since, in their original
    /// order. They stay a segment of their own if anything was: were they rejected later, they
    /// would otherwise take an operation staged since with them.
    fn restore_in_flight(&mut self) {
        let mut in_flight = std::mem::take(&mut self.in_flight);
        if in_flight.is_empty() {
            return;
        }
        if self.is_empty() {
            self.set_staged(in_flight);
        } else {
            in_flight.segment_bytes = in_flight.estimate_total_bytes();
            self.earlier.push_front(in_flight);
        }
    }
}

#[derive(Default)]
struct DrainedObjects {
    files: Vec<StagedFile>,
    symlinks: Vec<StagedSymlink>,
    trees: Vec<StagedTree>,
    commits: Vec<Commit>,
}

impl DrainedObjects {
    fn is_empty(&self) -> bool {
        self.files.is_empty()
            && self.symlinks.is_empty()
            && self.trees.is_empty()
            && self.commits.is_empty()
    }
}

/// Flush action triggered after staging a file.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FlushKind {
    None,
    Files,
    Objects,
}

struct InFlightGuard<'a> {
    batcher: &'a WriteBatcher,
    armed: bool,
}

impl<'a> InFlightGuard<'a> {
    fn new(batcher: &'a WriteBatcher) -> Self {
        Self {
            batcher,
            armed: true,
        }
    }

    fn finish<T>(
        mut self,
        res: Result<T, Box<dyn std::error::Error + Send + Sync>>,
        best_effort: bool,
    ) -> Result<T, Box<dyn std::error::Error + Send + Sync>> {
        let res = self.batcher.finish_flush_result(res, best_effort);
        self.armed = false;
        res
    }
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let mut state = self
                .batcher
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !state.in_flight.is_empty() {
                state.restore_in_flight();
            }
        }
    }
}

struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn run_on_shared_runtime<Fut, T>(
    fut: Fut,
) -> Result<T, Box<dyn std::error::Error + Send + Sync>>
where
    Fut: std::future::Future<Output = Result<T, Box<dyn std::error::Error + Send + Sync>>>
        + Send
        + 'static,
    T: Send + 'static,
{
    if crate::util::is_on_shared_runtime() {
        fut.await
    } else {
        let mut handle = AbortOnDrop(crate::util::spawn_on_shared_runtime(fut));
        (&mut handle.0)
            .await
            .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
                format!("Tokio client task join error: {e}").into()
            })?
    }
}

#[derive(Debug)]
pub struct WriteBatcher {
    server_url: String,
    project_id: String,
    repo_id: String,
    /// Notified whenever a request of a flush ends: the server answered, or an upload or a
    /// publish ran out of its deadline.
    server_answered: tokio::sync::Notify,
    /// The deadline of a unary upload of this many bytes.
    upload_timeout: fn(usize) -> Duration,
    /// The stall timeout of streamed uploads ([`UploadStalls`]). A flush's streams already
    /// stop together: the first error drops the others.
    upload_stalls: UploadStalls,
    /// The client's last own upload timeout ([`Self::lock_flush`]).
    upload_timed_out: tokio::sync::watch::Sender<Option<tonic::Status>>,
    max_batch_total_bytes: usize,
    max_request_encoded_bytes: usize,
    state: Mutex<BatchState>,
    flush_lock: tokio::sync::Mutex<()>,
    batch_write_supported: AtomicBool,
    write_files_supported: AtomicBool,
    publish_op_supported: AtomicBool,
    prefer_unary_write_file: AtomicBool,
}

impl std::fmt::Debug for BatchState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BatchState")
            .field("files", &self.files.len())
            .field("symlinks", &self.symlinks.len())
            .field("trees", &self.trees.len())
            .field("commits", &self.commits.len())
            .field("views", &self.views.len())
            .field("operations", &self.operations.len())
            .field("earlier", &self.earlier.len())
            .finish()
    }
}

impl WriteBatcher {
    pub fn new(
        server_url: impl Into<String>,
        project_id: impl Into<String>,
        repo_id: impl Into<String>,
    ) -> Self {
        Self {
            server_url: server_url.into(),
            project_id: project_id.into(),
            repo_id: repo_id.into(),
            server_answered: tokio::sync::Notify::new(),
            upload_timeout: publish_timeout,
            upload_stalls: UploadStalls::default(),
            upload_timed_out: tokio::sync::watch::channel(None).0,
            max_batch_total_bytes: CLIENT_MAX_BATCH_TOTAL_BYTES,
            max_request_encoded_bytes: MAX_BATCH_REQUEST_ENCODED_BYTES,
            state: Mutex::new(BatchState::default()),
            flush_lock: tokio::sync::Mutex::new(()),
            batch_write_supported: AtomicBool::new(true),
            write_files_supported: AtomicBool::new(true),
            publish_op_supported: AtomicBool::new(true),
            prefer_unary_write_file: AtomicBool::new(false),
        }
    }

    #[cfg(test)]
    fn with_max_batch_total_bytes(mut self, bytes: usize) -> Self {
        self.max_batch_total_bytes = bytes;
        self
    }

    #[cfg(test)]
    fn with_upload_deadlines(mut self, timeout: fn(usize) -> Duration, stall: Duration) -> Self {
        self.upload_timeout = timeout;
        self.upload_stalls = UploadStalls::new(stall);
        self
    }

    #[cfg(test)]
    fn with_max_request_encoded_bytes(mut self, bytes: usize) -> Self {
        self.max_request_encoded_bytes = bytes;
        self
    }

    #[cfg(test)]
    pub(crate) fn has_in_flight_writes(&self) -> bool {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        !state.in_flight.is_empty()
    }

    #[cfg(test)]
    pub(crate) fn staged_file_count(&self) -> usize {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.files.len()
    }

    #[cfg(test)]
    pub(crate) fn is_flush_lock_free(&self) -> bool {
        self.flush_lock.try_lock().is_ok()
    }

    /// Whether a flush is in `lock_flush`, which holds a receiver of `upload_timed_out` while
    /// it waits for the lock.
    #[cfg(test)]
    pub(crate) fn has_flush_waiter(&self) -> bool {
        self.upload_timed_out.receiver_count() > 0
    }

    fn would_exceed_total_bytes(&self, additional_bytes: usize) -> bool {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.unsent_objects() > 0
            && state.unsent_bytes().saturating_add(additional_bytes) > self.max_batch_total_bytes
    }

    pub fn has_pending_writes(&self) -> bool {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        !state.is_empty()
    }

    /// Whether any operation is staged other than ones whose publish failed.
    pub fn has_staged_operations_to_flush(&self) -> bool {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let is_flushable = |op_id: &Vec<u8>| !state.failed_publishes.contains(op_id);
        state.operations_by_id.keys().any(is_flushable)
            || state
                .earlier
                .iter()
                .chain(std::iter::once(&state.in_flight))
                .any(|b| b.operations_by_id.keys().any(is_flushable))
    }

    pub fn stage_file(&self, file_id: Vec<u8>, path: String, content: Bytes) -> FlushKind {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !state.files_by_id.contains_key(&file_id)
            && !state
                .earlier
                .iter()
                .any(|b| b.files_by_id.contains_key(&file_id))
        {
            state.seal_operations();
            let est = estimate_file_bytes(&path, &content);
            state.staged_file_bytes = state.staged_file_bytes.saturating_add(content.len());
            state.staged_total_bytes = state.staged_total_bytes.saturating_add(est);
            state.files_by_id.insert(file_id.clone(), content.clone());
            state.files.push(StagedFile {
                file_id,
                path,
                content,
            });
        }
        if state.unsent_objects() >= CLIENT_MAX_BATCH_OBJECTS
            || state.unsent_bytes() >= self.max_batch_total_bytes
        {
            FlushKind::Objects
        } else if state.files.len() >= CLIENT_MAX_BATCH_FILES
            || state.staged_file_bytes >= CLIENT_MAX_BATCH_FILE_BYTES
        {
            FlushKind::Files
        } else {
            FlushKind::None
        }
    }

    pub async fn stage_file_or_flush(
        self: &Arc<Self>,
        file_id: Vec<u8>,
        path: String,
        content: Bytes,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let est = estimate_file_bytes(&path, &content);
        if self.would_exceed_total_bytes(est) {
            self.flush_objects().await?;
        }
        match self.stage_file(file_id, path, content) {
            FlushKind::None => {}
            FlushKind::Files => self.flush_files().await?,
            FlushKind::Objects => self.flush_objects().await?,
        }
        Ok(())
    }

    pub fn stage_symlink(&self, symlink_id: Vec<u8>, path: String, target: String) -> bool {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !state.symlinks_by_id.contains_key(&symlink_id)
            && !state
                .earlier
                .iter()
                .any(|b| b.symlinks_by_id.contains_key(&symlink_id))
        {
            state.seal_operations();
            let est = estimate_symlink_bytes(&path, &target);
            state.staged_total_bytes = state.staged_total_bytes.saturating_add(est);
            state
                .symlinks_by_id
                .insert(symlink_id.clone(), target.clone());
            state.symlinks.push(StagedSymlink {
                symlink_id,
                path,
                target,
            });
        }
        state.unsent_objects() >= CLIENT_MAX_BATCH_OBJECTS
            || state.unsent_bytes() >= self.max_batch_total_bytes
    }

    pub async fn stage_symlink_or_flush(
        self: &Arc<Self>,
        symlink_id: Vec<u8>,
        path: String,
        target: String,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let est = estimate_symlink_bytes(&path, &target);
        if self.would_exceed_total_bytes(est) {
            self.flush_objects().await?;
        }
        if self.stage_symlink(symlink_id, path, target) {
            self.flush_objects().await?;
        }
        Ok(())
    }

    pub fn stage_tree(&self, tree_id: Vec<u8>, path: String, entries: Vec<TreeEntry>) -> bool {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !state.trees_by_id.contains_key(&tree_id)
            && !state
                .earlier
                .iter()
                .any(|b| b.trees_by_id.contains_key(&tree_id))
        {
            state.seal_operations();
            let est = estimate_tree_bytes(&path, &entries);
            state.staged_total_bytes = state.staged_total_bytes.saturating_add(est);
            state.trees_by_id.insert(tree_id.clone(), entries.clone());
            state.trees.push(StagedTree {
                tree_id,
                path,
                entries,
            });
        }
        state.unsent_objects() >= CLIENT_MAX_BATCH_OBJECTS
            || state.unsent_bytes() >= self.max_batch_total_bytes
    }

    pub async fn stage_tree_or_flush(
        self: &Arc<Self>,
        tree_id: Vec<u8>,
        path: String,
        entries: Vec<TreeEntry>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let est = estimate_tree_bytes(&path, &entries);
        if self.would_exceed_total_bytes(est) {
            self.flush_objects().await?;
        }
        if self.stage_tree(tree_id, path, entries) {
            self.flush_objects().await?;
        }
        Ok(())
    }

    pub fn stage_commit(&self, commit_id: Vec<u8>, mut commit: Commit) -> bool {
        commit.commit_id = commit_id.clone();
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !state.commits_by_id.contains_key(&commit_id)
            && !state
                .earlier
                .iter()
                .any(|b| b.commits_by_id.contains_key(&commit_id))
        {
            state.seal_operations();
            let est = estimate_commit_bytes(&commit);
            state.commits_by_id.insert(commit_id, commit.clone());
            state.staged_total_bytes = state.staged_total_bytes.saturating_add(est);
            state.commits.push(commit);
        }
        state.unsent_objects() >= CLIENT_MAX_BATCH_OBJECTS
            || state.unsent_bytes() >= self.max_batch_total_bytes
    }

    pub async fn stage_commit_or_flush(
        self: &Arc<Self>,
        commit_id: Vec<u8>,
        mut commit: Commit,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        commit.commit_id = commit_id.clone();
        let est = estimate_commit_bytes(&commit);
        if self.would_exceed_total_bytes(est) {
            self.flush_objects().await?;
        }
        if self.stage_commit(commit_id, commit) {
            self.flush_objects().await?;
        }
        Ok(())
    }

    pub fn stage_view(&self, view_id: Vec<u8>, view: View) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !state.views_by_id.contains_key(&view_id)
            && !state
                .earlier
                .iter()
                .any(|b| b.views_by_id.contains_key(&view_id))
        {
            state.seal_operations();
            state.views_by_id.insert(view_id.clone(), view.clone());
            state.views.push((view_id, view));
        }
    }

    pub fn stage_operation(&self, op_id: Vec<u8>, op: Operation) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !state.operations_by_id.contains_key(&op_id)
            && !state
                .earlier
                .iter()
                .any(|b| b.operations_by_id.contains_key(&op_id))
        {
            state.operations_by_id.insert(op_id.clone(), op.clone());
            state.operations.push((op_id, op));
        }
    }

    pub fn get_staged_file(&self, file_id: &[u8]) -> Option<Bytes> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .files_by_id
            .get(file_id)
            .or_else(|| state.find_taken(|b| b.files_by_id.get(file_id)))
            .cloned()
    }

    pub fn get_staged_symlink(&self, symlink_id: &[u8]) -> Option<String> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .symlinks_by_id
            .get(symlink_id)
            .or_else(|| state.find_taken(|b| b.symlinks_by_id.get(symlink_id)))
            .cloned()
    }

    pub fn get_staged_tree(&self, tree_id: &[u8]) -> Option<Vec<TreeEntry>> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .trees_by_id
            .get(tree_id)
            .or_else(|| state.find_taken(|b| b.trees_by_id.get(tree_id)))
            .cloned()
    }

    pub fn get_staged_commit(&self, commit_id: &[u8]) -> Option<Commit> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .commits_by_id
            .get(commit_id)
            .or_else(|| state.find_taken(|b| b.commits_by_id.get(commit_id)))
            .cloned()
    }

    pub fn get_staged_view(&self, view_id: &[u8]) -> Option<View> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .views_by_id
            .get(view_id)
            .or_else(|| state.find_taken(|b| b.views_by_id.get(view_id)))
            .cloned()
    }

    pub fn get_staged_operation(&self, op_id: &[u8]) -> Option<Operation> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .operations_by_id
            .get(op_id)
            .or_else(|| state.find_taken(|b| b.operations_by_id.get(op_id)))
            .cloned()
    }

    /// Call when the server doesn't have an object: if this batcher dropped it because of a
    /// rejection, puts that in front of `source`, the cause of the error. Only then, since the
    /// server may have the object after all, as when it was written again.
    pub(crate) fn explain_not_found(
        &self,
        kind: ObjectKind,
        id: &[u8],
        source: &mut Option<Box<dyn std::error::Error + Send + Sync>>,
    ) {
        let reason = self.with_state(|state| {
            let mut latest_first = state.rejections.iter().rev();
            let rejection = latest_first.find(|r| r.dropped.contains(kind, id))?;
            Some(rejection.reason.clone())
        });
        if let Some(reason) = reason {
            let status = source.take();
            *source = Some(Box::new(NotSaved {
                reason,
                source: status,
            }));
        }
    }

    fn finish_flush_result<T>(
        &self,
        res: Result<T, Box<dyn std::error::Error + Send + Sync>>,
        best_effort: bool,
    ) -> Result<T, Box<dyn std::error::Error + Send + Sync>> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &res {
            Ok(_) => state.clear_in_flight(),
            Err(_) if best_effort => {
                // Best-effort flushes (such as workspace sync before `UpdateWorkspace`) restore
                // staged writes even if they were rejected for good, so an authoritative flush
                // (`update_op_heads`, `flush_all_write_batches`, or `flush_all_staged_operations`)
                // still surfaces errors or persists announced operations.
                state.restore_in_flight();
            }
            Err(err) if is_permanent_rejection(err.as_ref()) => {
                // Drop permanently rejected payloads and what depends on them so they never
                // poison subsequent operations in long-lived callers.
                state.drop_in_flight_and_dependents(describe_error(err.as_ref()));
            }
            Err(_) => state.restore_in_flight(),
        }
        res
    }

    /// Takes the state lock for a moment.
    fn with_state<T>(&self, f: impl FnOnce(&mut BatchState) -> T) -> T {
        f(&mut self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner))
    }

    /// Takes `flush_lock`, or fails before sending anything with the client's own upload
    /// timeout that came while this waited: the flush would send the same segment to the same
    /// server and wait again. A flush that starts after the timeout sends again. A
    /// `flush_and_publish` that fails here is a failed publish; no head moved. A waiter dropped
    /// here holds nothing.
    async fn lock_flush(
        &self,
    ) -> Result<tokio::sync::MutexGuard<'_, ()>, Box<dyn std::error::Error + Send + Sync>> {
        let timed_out = self.upload_timed_out.subscribe();
        let guard = self.flush_lock.lock().await;
        if timed_out.has_changed().unwrap_or(false)
            && let Some(status) = timed_out.borrow().clone()
        {
            return Err(Box::new(status));
        }
        Ok(guard)
    }

    /// Ends a request of a flush, whose caller holds `flush_lock`: records the client's own
    /// upload timeout (`Err`) for [`Self::lock_flush`], before the segment goes back, and wakes
    /// the exit flush's stall timer. A `DEADLINE_EXCEEDED` from the server isn't recorded: it
    /// may come in seconds from a healthy server.
    fn request_ended<T>(&self, outcome: &UploadOutcome<T>) {
        if let Err(status) = outcome {
            self.upload_timed_out.send_replace(Some(status.clone()));
        }
        self.server_answered.notify_one();
    }

    /// Sends the earlier segments with a `seq` of at most `last` one by one, oldest first. `last`
    /// is fixed when the flush starts, so what other threads stage during it can't keep it going.
    /// The caller must hold `flush_lock`.
    ///
    /// A rejection of a segment's content doesn't stop the flush, since what is left doesn't
    /// depend on what was rejected, and at exit there is no other flush to send it. The first
    /// error is returned at the end, and later ones are logged (at exit, all are returned). Any
    /// other error stops the flush and leaves the rest for another one.
    async fn flush_segments(
        &self,
        last: u64,
        limit: FlushLimit,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let best_effort = matches!(limit, FlushLimit::BestEffort { .. });
        let mut errors = Vec::new();
        while let Some(segment) = self.with_state(|state| state.begin_flush_segment(last)) {
            let in_flight_guard = InFlightGuard::new(self);
            let res = self.send_unpublished(segment, limit).await;
            if let Err(err) = in_flight_guard.finish(res, best_effort) {
                let go_on = !best_effort && is_content_rejection(err.as_ref());
                errors.push(err);
                if !go_on {
                    break;
                }
            }
        }
        if errors.len() > 1 && matches!(limit, FlushLimit::Stall(_)) {
            // The user sees only this error, and the reasons may differ.
            let errors: Vec<String> = errors.iter().map(|e| describe_error(e.as_ref())).collect();
            return Err(errors.join("; ").into());
        }
        let mut errors = errors.into_iter();
        let first = errors.next();
        for err in errors {
            tracing::warn!(%err, "another batch of staged writes failed in the same flush");
        }
        first.map_or(Ok(()), Err)
    }

    /// Sends objects, then views, then operations, without publishing any operation.
    async fn send_unpublished(
        &self,
        (objects, views, operations): DrainedBatch,
        limit: FlushLimit,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let send = async {
            if !objects.is_empty() {
                self.send_objects_and_optional_publish(objects, None, None)
                    .await?;
                self.with_state(BatchState::in_flight_objects_sent);
            }
            if !views.is_empty() || !operations.is_empty() {
                let mut op_client = connect_op_store_client(self.server_url.clone()).await?;
                for (expected_view_id, view) in views {
                    let returned = op_client
                        .write_view(WriteViewRequest {
                            repo_id: self.repo_id.clone(),
                            view: Some(view),
                        })
                        .await?
                        .into_inner()
                        .view_id;
                    verify_object_id("WriteView", &returned, &expected_view_id)?;
                    self.with_state(|state| state.in_flight_view_sent(&expected_view_id));
                    self.server_answered.notify_one();
                }
                for (expected_op_id, op) in operations {
                    let returned = op_client
                        .write_operation(WriteOperationRequest {
                            repo_id: self.repo_id.clone(),
                            operation: Some(op),
                        })
                        .await?
                        .into_inner()
                        .operation_id;
                    verify_object_id("WriteOperation", &returned, &expected_op_id)?;
                    self.with_state(|state| state.in_flight_operation_sent(&expected_op_id));
                    self.server_answered.notify_one();
                }
            }
            Ok(())
        };
        match limit {
            FlushLimit::None => send.await,
            FlushLimit::Stall(timeout) => {
                tokio::pin!(send);
                loop {
                    tokio::select! {
                        // An answer that is already here wins over the timer, as after a suspend.
                        biased;
                        res = &mut send => return res,
                        () = self.server_answered.notified() => {}
                        () = tokio::time::sleep(timeout) => return Err(stalled(timeout).into()),
                    }
                }
            }
            FlushLimit::BestEffort { timeout, deadline } => tokio::time::timeout_at(deadline, send)
                .await
                .map_err(|_| timed_out(timeout))?,
        }
    }

    /// Synchronously flushes staged files via `WriteFiles` (falling back to per-file RPCs on
    /// `UNIMPLEMENTED`), after any earlier segments.
    pub async fn flush_files(
        self: &Arc<Self>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let this = Arc::clone(self);
        run_on_shared_runtime(async move {
            let _guard = this.lock_flush().await?;
            let Some(last) = this.with_state(BatchState::seal_files) else {
                let last = this.with_state(|state| state.last_seq);
                return this.flush_segments(last, FlushLimit::None).await;
            };
            this.flush_segments(last - 1, FlushLimit::None).await?;
            let (DrainedObjects { files, .. }, ..) = this
                .with_state(|state| state.begin_flush_segment(last))
                .unwrap_or_default();
            let in_flight_guard = InFlightGuard::new(&this);
            let res = this.send_files_chunked(files).await;
            in_flight_guard.finish(res, false)
        })
        .await
    }

    /// Synchronously flushes staged backend objects (files, symlinks, trees, commits) without
    /// publishing views or operation heads. Earlier segments go first, with their views and
    /// operations.
    pub async fn flush_objects(
        self: &Arc<Self>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let this = Arc::clone(self);
        run_on_shared_runtime(async move {
            let _guard = this.lock_flush().await?;
            let last = this.with_state(BatchState::seal_objects);
            this.flush_segments(last, FlushLimit::None).await
        })
        .await
    }

    /// Synchronously flushes all staged objects, views, and unpublished operations.
    pub async fn flush_all(
        self: &Arc<Self>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.flush_all_inner(FlushLimit::None).await
    }

    /// Best-effort synchronous flush of all staged objects, views, and unpublished operations
    /// within `timeout`, restoring staged items on any error (including permanent rejections)
    /// and releasing `flush_lock` when done.
    pub async fn flush_all_with_timeout(
        self: &Arc<Self>,
        timeout: Duration,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.flush_all_with_deadline(tokio::time::Instant::now() + timeout, timeout)
            .await
    }

    /// Best-effort synchronous flush bounded by an existing `deadline` (using `timeout` in
    /// timeout error messages).
    pub(crate) async fn flush_all_with_deadline(
        self: &Arc<Self>,
        deadline: tokio::time::Instant,
        timeout: Duration,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.flush_all_inner(FlushLimit::BestEffort { timeout, deadline })
            .await
    }

    /// The last flush of a command. Like [`Self::flush_all`], but gives up once the
    /// server hasn't answered for `stall_timeout`, and its error names the operations that may not
    /// be on the server. It doesn't name those that an earlier flush dropped: that one reported
    /// its own error.
    async fn flush_at_exit(
        self: &Arc<Self>,
        stall_timeout: Duration,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let pending = self.with_state(|state| state.pending_operation_ids());
        let Err(err) = self.flush_all_inner(FlushLimit::Stall(stall_timeout)).await else {
            return Ok(());
        };
        // If this flush sent more than `MAX_SENT_OPERATIONS`, the list also names the first of
        // them, although they are saved. One command doesn't make that many.
        let unsaved: Vec<String> = self.with_state(|state| {
            pending
                .iter()
                .filter(|op_id| !state.sent_operations.contains(op_id))
                .map(hex::encode)
                .collect()
        });
        let err = describe_error(err.as_ref());
        if unsaved.is_empty() {
            return Err(err.into());
        }
        Err(format!(
            "{err}; these operations may not be on the server: {}",
            unsaved.join(", ")
        )
        .into())
    }

    async fn flush_all_inner(
        self: &Arc<Self>,
        limit: FlushLimit,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let this = Arc::clone(self);
        run_on_shared_runtime(async move {
            let lock = this.lock_flush();
            let _guard = match limit {
                FlushLimit::None => lock.await,
                FlushLimit::Stall(timeout) => tokio::time::timeout(timeout, lock)
                    .await
                    .unwrap_or_else(|_| {
                        Err(format!("another flush didn't finish within {timeout:?}").into())
                    }),
                FlushLimit::BestEffort { timeout, deadline } => {
                    tokio::time::timeout_at(deadline, lock)
                        .await
                        .unwrap_or_else(|_| Err(timed_out(timeout).into()))
                }
            }?;
            let last = this.with_state(BatchState::seal_all);
            this.flush_segments(last, limit).await
        })
        .await
    }

    /// Synchronously flushes what has to be on the server before the operation `op_id` can be
    /// published, the operation included. What was staged after it stays staged.
    pub(crate) async fn flush_operation(
        self: &Arc<Self>,
        op_id: Vec<u8>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let this = Arc::clone(self);
        run_on_shared_runtime(async move {
            let _guard = this.lock_flush().await?;
            let last = this.with_state(|state| state.seal_for_publish(&op_id));
            this.flush_segments(last, FlushLimit::None).await
        })
        .await
    }

    /// Synchronously flushes all staged objects, views, and operations and publishes
    /// `new_op_head_id` in one `BatchWrite` RPC when possible, falling back to `PublishOperation`
    /// and legacy per-object RPCs when older servers return `UNIMPLEMENTED`. Operations staged
    /// before other writes of this transaction go first, in segments of their own.
    ///
    /// The RPC that publishes has a deadline ([`crate::util::publish_timeout`]), and so do the
    /// `WriteFiles` and object-only `BatchWrite` uploads before it
    /// ([`crate::util::send_upload`]); a `WriteFileStream` fails once it stops moving
    /// ([`crate::util::UPLOAD_STALL_TIMEOUT`]), and a unary `WriteFile` gets the unary deadline.
    /// The legacy per-object fallbacks of symlinks, trees and commits and the writes of views
    /// and operations have no deadline. A publish that runs out of its deadline fails with
    /// `DEADLINE_EXCEEDED`, and whether the operation became a head is unknown: read the heads
    /// before publishing it again.
    pub async fn flush_and_publish(
        self: &Arc<Self>,
        old_op_head_ids: Vec<Vec<u8>>,
        new_op_head_id: Vec<u8>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let res = self
            .flush_and_publish_inner(old_op_head_ids, new_op_head_id.clone())
            .await;
        self.with_state(|state| {
            if res.is_ok() {
                state.sent_operations.retain(|id| *id != new_op_head_id);
            } else if state.is_operation_pending(&new_op_head_id) {
                state.failed_publishes.insert(new_op_head_id);
            }
        });
        res
    }

    async fn flush_and_publish_inner(
        self: &Arc<Self>,
        old_op_head_ids: Vec<Vec<u8>>,
        new_op_head_id: Vec<u8>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let this = Arc::clone(self);
        run_on_shared_runtime(async move {
            let _guard = this.lock_flush().await?;
            let last = this.with_state(|state| state.seal_for_publish(&new_op_head_id));
            this.flush_segments(last.saturating_sub(1), FlushLimit::None)
                .await?;
            let (objects, mut views, mut operations) = this
                .with_state(|state| state.begin_flush_segment(last))
                .unwrap_or_default();
            let in_flight_guard = InFlightGuard::new(&this);

            let res = async {
                // Check if the published operation and its view are both staged with no later ops.
                let target_op_pos = operations.iter().position(|(id, _)| *id == new_op_head_id);
                if let Some(op_idx) = target_op_pos
                    && op_idx + 1 == operations.len()
                {
                    let (expected_op_id, target_op) = operations.remove(op_idx);
                    if let Some(view_idx) =
                        views.iter().position(|(vid, _)| *vid == target_op.view_id)
                    {
                        let shared_with_earlier_op = operations
                            .iter()
                            .any(|(_, o)| o.view_id == target_op.view_id);
                        let (expected_view_id, target_view) = if shared_with_earlier_op {
                            views[view_idx].clone()
                        } else {
                            views.remove(view_idx)
                        };
                        // Flush any earlier unpublished views/ops before the published op.
                        if !views.is_empty() || !operations.is_empty() {
                            this.send_unpublished((objects, views, operations), FlushLimit::None)
                                .await?;
                            return this
                                .publish_op_with_fallback(
                                    target_view,
                                    target_op,
                                    old_op_head_ids,
                                    (&expected_view_id, &expected_op_id),
                                )
                                .await;
                        }

                        let publish = BatchPublishOperation {
                            repo_id: this.repo_id.clone(),
                            view: Some(target_view),
                            operation: Some(target_op),
                            old_op_head_ids,
                        };
                        return this
                            .send_objects_and_optional_publish(
                                objects,
                                Some(publish),
                                Some((expected_view_id, expected_op_id)),
                            )
                            .await;
                    }
                    operations.push((expected_op_id, target_op));
                }

                // General fallback: flush staged objects, views, and operations, then UpdateOpHeads.
                this.send_unpublished((objects, views, operations), FlushLimit::None)
                    .await?;
                let mut op_client = connect_op_store_client(this.server_url.clone()).await?;
                let request = UpdateOpHeadsRequest {
                    repo_id: this.repo_id.clone(),
                    old_op_head_ids,
                    new_op_head_id,
                };
                send_publish(request, PUBLISH_TIMEOUT, |request| {
                    op_client.update_op_heads(request)
                })
                .await?;
                Ok(())
            }
            .await;
            in_flight_guard.finish(res, false)
        })
        .await
    }

    async fn send_objects_and_optional_publish(
        &self,
        mut objects: DrainedObjects,
        publish: Option<BatchPublishOperation>,
        expected_publish_ids: Option<(Vec<u8>, Vec<u8>)>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Keep inline files and symlinks within server's per-RPC byte and count caps; overflow
        // files flush first via WriteFiles.
        let mut overflow_files = Vec::new();
        let mut inline_files = Vec::new();
        let mut inline_bytes = objects
            .symlinks
            .iter()
            .fold(0usize, |acc, s| acc.saturating_add(s.target.len()));
        for f in std::mem::take(&mut objects.files) {
            if inline_files.len() < jj_server_common::MAX_WRITE_FILES_COUNT
                && inline_bytes.saturating_add(f.content.len())
                    <= jj_server_common::MAX_BATCH_FILE_BYTES
                && inline_files.len()
                    + objects.symlinks.len()
                    + objects.trees.len()
                    + objects.commits.len()
                    < jj_server_common::MAX_BATCH_OBJECTS
            {
                inline_bytes = inline_bytes.saturating_add(f.content.len());
                inline_files.push(f);
            } else {
                overflow_files.push(f);
            }
        }
        if !overflow_files.is_empty() {
            self.send_files_chunked(overflow_files).await?;
        }
        objects.files = inline_files;

        let total_objects = objects.files.len()
            + objects.symlinks.len()
            + objects.trees.len()
            + objects.commits.len();

        if total_objects == 0 && publish.is_none() {
            return Ok(());
        }

        // Fast path: if no backend objects are staged and only publish is present, call
        // PublishOperation directly (works on older servers that lack BatchWrite too).
        if total_objects == 0
            && let (Some(pub_req), Some((exp_view_id, exp_op_id))) =
                (publish.as_ref(), expected_publish_ids.as_ref())
        {
            return self
                .publish_op_with_fallback(
                    pub_req.view.clone().unwrap_or_default(),
                    pub_req.operation.clone().unwrap_or_default(),
                    pub_req.old_op_head_ids.clone(),
                    (exp_view_id, exp_op_id),
                )
                .await;
        }

        if self.batch_write_supported.load(Ordering::Relaxed)
            && total_objects <= jj_server_common::MAX_BATCH_OBJECTS
            && inline_bytes <= jj_server_common::MAX_BATCH_FILE_BYTES
        {
            let req = BatchWriteRequest {
                project_id: self.project_id.clone(),
                files: objects
                    .files
                    .iter()
                    .map(|f| WriteFileItem {
                        content: f.content.to_vec(),
                        path: f.path.clone(),
                        expected_file_id: Some(f.file_id.clone()),
                    })
                    .collect(),
                symlinks: objects
                    .symlinks
                    .iter()
                    .map(|s| BatchSymlinkItem {
                        target: s.target.clone(),
                        path: s.path.clone(),
                        expected_symlink_id: Some(s.symlink_id.clone()),
                    })
                    .collect(),
                trees: objects
                    .trees
                    .iter()
                    .map(|t| BatchTreeItem {
                        path: t.path.clone(),
                        entries: t.entries.clone(),
                        expected_tree_id: Some(t.tree_id.clone()),
                    })
                    .collect(),
                commits: objects
                    .commits
                    .iter()
                    .map(|c| BatchCommitItem {
                        commit: Some(c.clone()),
                    })
                    .collect(),
                publish: publish.clone(),
            };
            let encoded_len = req.encoded_len();
            if encoded_len <= self.max_request_encoded_bytes {
                let mut client = connect_backend_client(self.server_url.clone()).await?;
                // A `BatchWrite` of objects alone changes no head: it gets the deadline of an
                // upload, and one that publishes that of a publish.
                let outcome = if publish.is_some() {
                    let timeout = publish_timeout(encoded_len);
                    Ok(send_publish(req, timeout, |request| client.batch_write(request)).await)
                } else {
                    let timeout = (self.upload_timeout)(encoded_len);
                    send_upload(req, timeout, |request| client.batch_write(request)).await
                };
                self.request_ended(&outcome);
                match outcome.unwrap_or_else(Err) {
                    Ok(resp) => {
                        let inner = resp.into_inner();
                        verify_object_id_list(
                            "BatchWrite",
                            "file_ids",
                            &inner.file_ids,
                            objects.files.iter().map(|f| f.file_id.as_slice()),
                        )?;
                        verify_object_id_list(
                            "BatchWrite",
                            "symlink_ids",
                            &inner.symlink_ids,
                            objects.symlinks.iter().map(|s| s.symlink_id.as_slice()),
                        )?;
                        verify_object_id_list(
                            "BatchWrite",
                            "tree_ids",
                            &inner.tree_ids,
                            objects.trees.iter().map(|t| t.tree_id.as_slice()),
                        )?;
                        verify_object_id_list(
                            "BatchWrite",
                            "commit_ids",
                            &inner.commit_ids,
                            objects.commits.iter().map(|c| c.commit_id.as_slice()),
                        )?;
                        if let Some((exp_view_id, exp_op_id)) = expected_publish_ids {
                            let pub_resp = inner.publish.ok_or_else(|| {
                                "BatchWrite response missing expected publish payload".to_string()
                            })?;
                            verify_publish_ids(
                                "BatchWrite",
                                &pub_resp.view_id,
                                &pub_resp.operation_id,
                                &exp_view_id,
                                &exp_op_id,
                            )?;
                        }
                        return Ok(());
                    }
                    Err(status) if status.code() == tonic::Code::Unimplemented => {
                        tracing::debug!(
                            "server returned UNIMPLEMENTED for BatchWrite; falling back to per-object RPCs"
                        );
                        self.batch_write_supported.store(false, Ordering::Relaxed);
                    }
                    Err(status) => return Err(Box::new(status)),
                }
            }
        }

        self.send_objects_legacy_fallback(objects, publish, expected_publish_ids)
            .await
    }

    async fn send_objects_legacy_fallback(
        &self,
        objects: DrainedObjects,
        publish: Option<BatchPublishOperation>,
        expected_publish_ids: Option<(Vec<u8>, Vec<u8>)>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if !objects.files.is_empty() {
            self.send_files_chunked(objects.files).await?;
        }

        if !objects.symlinks.is_empty() {
            stream::iter(objects.symlinks)
                .map(|s| {
                    let server_url = self.server_url.clone();
                    let project_id = self.project_id.clone();
                    async move {
                        let mut client = connect_backend_client(server_url).await?;
                        let returned = client
                            .write_symlink(WriteSymlinkRequest {
                                project_id,
                                target: s.target,
                                path: s.path,
                            })
                            .await?
                            .into_inner()
                            .symlink_id;
                        verify_object_id("WriteSymlink", &returned, &s.symlink_id)?;
                        self.server_answered.notify_one();
                        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
                    }
                })
                .buffer_unordered(FALLBACK_CONCURRENCY)
                .try_collect::<Vec<()>>()
                .await?;
        }

        // Trees are staged in jj_lib's bottom-up order; persist sequentially to preserve
        // child-before-parent dependencies on fallback.
        if !objects.trees.is_empty() {
            let mut client = connect_backend_client(self.server_url.clone()).await?;
            for t in objects.trees {
                let returned = client
                    .write_tree(WriteTreeRequest {
                        project_id: self.project_id.clone(),
                        path: t.path,
                        entries: t.entries,
                    })
                    .await?
                    .into_inner()
                    .tree_id;
                verify_object_id("WriteTree", &returned, &t.tree_id)?;
                self.server_answered.notify_one();
            }
        }

        // Commits are staged in parent-before-child order.
        if !objects.commits.is_empty() {
            let mut client = connect_backend_client(self.server_url.clone()).await?;
            for c in objects.commits {
                let expected_cid = c.commit_id.clone();
                let returned = client
                    .write_commit(WriteCommitRequest {
                        project_id: self.project_id.clone(),
                        commit: Some(c),
                    })
                    .await?
                    .into_inner()
                    .commit_id;
                verify_object_id("WriteCommit", &returned, &expected_cid)?;
                self.server_answered.notify_one();
            }
        }

        if let (Some(pub_req), Some((exp_view_id, exp_op_id))) = (publish, expected_publish_ids) {
            self.publish_op_with_fallback(
                pub_req.view.unwrap_or_default(),
                pub_req.operation.unwrap_or_default(),
                pub_req.old_op_head_ids,
                (&exp_view_id, &exp_op_id),
            )
            .await?;
        }
        Ok(())
    }

    async fn publish_op_with_fallback(
        &self,
        view: View,
        mut operation: Operation,
        old_op_head_ids: Vec<Vec<u8>>,
        expected_ids: (&[u8], &[u8]),
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let (exp_view_id, exp_op_id) = expected_ids;
        let mut op_client = connect_op_store_client(self.server_url.clone()).await?;
        if self.publish_op_supported.load(Ordering::Relaxed) {
            let request = PublishOperationRequest {
                workspace: None,
                repo_id: self.repo_id.clone(),
                view: Some(view.clone()),
                operation: Some(operation.clone()),
                old_op_head_ids: old_op_head_ids.clone(),
            };
            let timeout = publish_timeout(request.encoded_len());
            match send_publish(request, timeout, |request| {
                op_client.publish_operation(request)
            })
            .await
            {
                Ok(resp) => {
                    let inner = resp.into_inner();
                    verify_publish_ids(
                        "PublishOperation",
                        &inner.view_id,
                        &inner.operation_id,
                        exp_view_id,
                        exp_op_id,
                    )?;
                    return Ok(());
                }
                Err(status) if status.code() == tonic::Code::Unimplemented => {
                    tracing::debug!(
                        "server returned UNIMPLEMENTED for PublishOperation; falling back to WriteView + WriteOperation + UpdateOpHeads"
                    );
                    self.publish_op_supported.store(false, Ordering::Relaxed);
                }
                Err(status) => return Err(Box::new(status)),
            }
        }

        let view_id = op_client
            .write_view(WriteViewRequest {
                repo_id: self.repo_id.clone(),
                view: Some(view),
            })
            .await?
            .into_inner()
            .view_id;
        if view_id.as_slice() != exp_view_id {
            return Err(format!(
                "WriteView returned view_id {} that did not match locally computed {}",
                hex::encode(&view_id),
                hex::encode(exp_view_id),
            )
            .into());
        }
        operation.view_id = view_id;
        let op_id = op_client
            .write_operation(WriteOperationRequest {
                repo_id: self.repo_id.clone(),
                operation: Some(operation),
            })
            .await?
            .into_inner()
            .operation_id;
        if op_id.as_slice() != exp_op_id {
            return Err(format!(
                "WriteOperation returned operation_id {} that did not match locally computed {}",
                hex::encode(&op_id),
                hex::encode(exp_op_id),
            )
            .into());
        }
        let request = UpdateOpHeadsRequest {
            repo_id: self.repo_id.clone(),
            old_op_head_ids,
            new_op_head_id: op_id,
        };
        send_publish(request, PUBLISH_TIMEOUT, |request| {
            op_client.update_op_heads(request)
        })
        .await?;
        Ok(())
    }

    async fn send_files_chunked(
        &self,
        files: Vec<StagedFile>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mut chunks: Vec<Vec<StagedFile>> = Vec::new();
        let mut cur = Vec::new();
        let mut cur_bytes = 0usize;
        for f in files {
            if !cur.is_empty()
                && (cur.len() >= jj_server_common::MAX_WRITE_FILES_COUNT
                    || cur_bytes.saturating_add(f.content.len())
                        > jj_server_common::MAX_BATCH_FILE_BYTES)
            {
                chunks.push(std::mem::take(&mut cur));
                cur_bytes = 0;
            }
            cur_bytes = cur_bytes.saturating_add(f.content.len());
            cur.push(f);
        }
        if !cur.is_empty() {
            chunks.push(cur);
        }

        for chunk in chunks {
            let chunk_bytes = chunk
                .iter()
                .fold(0usize, |acc, f| acc.saturating_add(f.content.len()));
            if self.write_files_supported.load(Ordering::Relaxed)
                && chunk_bytes <= jj_server_common::MAX_BATCH_FILE_BYTES
            {
                let req = WriteFilesRequest {
                    project_id: self.project_id.clone(),
                    files: chunk
                        .iter()
                        .map(|f| WriteFileItem {
                            content: f.content.to_vec(),
                            path: f.path.clone(),
                            expected_file_id: Some(f.file_id.clone()),
                        })
                        .collect(),
                };
                let encoded_len = req.encoded_len();
                if encoded_len <= self.max_request_encoded_bytes {
                    let mut client = connect_backend_client(self.server_url.clone()).await?;
                    let timeout = (self.upload_timeout)(encoded_len);
                    let outcome =
                        send_upload(req, timeout, |request| client.write_files(request)).await;
                    self.request_ended(&outcome);
                    match outcome.unwrap_or_else(Err) {
                        Ok(resp) => {
                            let returned = resp.into_inner().file_ids;
                            verify_object_id_list(
                                "WriteFiles",
                                "file_ids",
                                &returned,
                                chunk.iter().map(|f| f.file_id.as_slice()),
                            )?;
                            continue;
                        }
                        Err(status) if status.code() == tonic::Code::Unimplemented => {
                            tracing::debug!(
                                "server returned UNIMPLEMENTED for WriteFiles; falling back to per-file RPCs"
                            );
                            self.write_files_supported.store(false, Ordering::Relaxed);
                        }
                        Err(status) => return Err(Box::new(status)),
                    }
                }
            }

            // Fallback: upload each file individually via WriteFileStream / WriteFile.
            let mut seen: HashSet<Vec<u8>> = HashSet::with_capacity(chunk.len());
            let unique: Vec<StagedFile> = chunk
                .into_iter()
                .filter(|f| seen.insert(f.file_id.clone()))
                .collect();
            stream::iter(unique)
                .map(|f| {
                    let server_url = self.server_url.clone();
                    let project_id = self.project_id.clone();
                    async move {
                        let mut client = connect_backend_client(server_url).await?;
                        if !self.prefer_unary_write_file.load(Ordering::Relaxed) {
                            let total_len = f.content.len() as u64;
                            let chunks_iter = if f.content.is_empty() {
                                vec![WriteFileChunk {
                                    project_id: project_id.clone(),
                                    chunk: Vec::new(),
                                    total_size: Some(0),
                                    expected_file_id: Some(f.file_id.clone()),
                                    path: f.path.clone(),
                                }]
                            } else {
                                f.content
                                    .chunks(jj_server_common::FILE_STREAM_CHUNK_SIZE)
                                    .enumerate()
                                    .map(|(i, c)| WriteFileChunk {
                                        project_id: if i == 0 {
                                            project_id.clone()
                                        } else {
                                            String::new()
                                        },
                                        chunk: c.to_vec(),
                                        total_size: (i == 0).then_some(total_len),
                                        expected_file_id: (i == 0).then(|| f.file_id.clone()),
                                        path: if i == 0 {
                                            f.path.clone()
                                        } else {
                                            String::new()
                                        },
                                    })
                                    .collect()
                            };
                            let outcome = send_upload_stream(
                                stream::iter(chunks_iter),
                                &self.upload_stalls,
                                |request| client.write_file_stream(request),
                            )
                            .await;
                            self.request_ended(&outcome);
                            match outcome.unwrap_or_else(Err) {
                                Ok(resp) => {
                                    let returned = resp.into_inner().file_id;
                                    verify_object_id("WriteFileStream", &returned, &f.file_id)?;
                                    return Ok(());
                                }
                                Err(status) if status.code() == tonic::Code::Unimplemented => {
                                    self.prefer_unary_write_file.store(true, Ordering::Relaxed);
                                }
                                Err(status) => {
                                    return Err(Box::new(status)
                                        as Box<dyn std::error::Error + Send + Sync>);
                                }
                            }
                        }
                        let req = WriteFileRequest {
                            project_id,
                            content: f.content.to_vec(),
                            path: f.path,
                        };
                        let timeout = (self.upload_timeout)(req.encoded_len());
                        let outcome =
                            send_upload(req, timeout, |request| client.write_file(request)).await;
                        self.request_ended(&outcome);
                        let returned = outcome.unwrap_or_else(Err)?.into_inner().file_id;
                        verify_object_id("WriteFile", &returned, &f.file_id)?;
                        Ok(())
                    }
                })
                .buffer_unordered(FALLBACK_CONCURRENCY)
                .try_collect::<Vec<()>>()
                .await?;
        }
        Ok(())
    }
}

/// The gRPC code of `err` or of the first of its sources that has one.
fn grpc_code(err: &(dyn std::error::Error + 'static)) -> Option<tonic::Code> {
    std::iter::successors(Some(err), |err| err.source())
        .find_map(|err| err.downcast_ref::<tonic::Status>())
        .map(tonic::Status::code)
}

fn timed_out(timeout: Duration) -> String {
    format!("WriteBatcher flush timed out after {timeout:?}")
}

fn stalled(timeout: Duration) -> String {
    format!("the server didn't answer for {timeout:?}")
}

/// `err` for the user: with its causes, but a gRPC status without its details and metadata.
fn describe_error(err: &(dyn std::error::Error + 'static)) -> String {
    let mut text = match err.downcast_ref::<tonic::Status>() {
        Some(status) => format!("{} ({:?})", status.message(), status.code()),
        None => err.to_string(),
    };
    for cause in std::iter::successors(err.source(), |err| err.source()) {
        let cause = cause.to_string();
        if !text.contains(&cause) {
            text = format!("{text}: {cause}");
        }
    }
    text
}

fn is_permanent_rejection(err: &(dyn std::error::Error + 'static)) -> bool {
    is_content_rejection(err)
        || matches!(
            grpc_code(err),
            Some(tonic::Code::PermissionDenied | tonic::Code::NotFound | tonic::Code::DataLoss)
        )
}

/// Whether the server probably refused what was sent, rather than the client's access or the
/// repository, which would fail any other batch too. `FAILED_PRECONDITION` can mean either: a
/// missing dependency, but also a repository that is being deleted or belongs to another project.
/// It counts as content, so in those cases a flush tries, and drops, every segment.
fn is_content_rejection(err: &(dyn std::error::Error + 'static)) -> bool {
    matches!(
        grpc_code(err),
        Some(
            tonic::Code::InvalidArgument
                | tonic::Code::FailedPrecondition
                | tonic::Code::OutOfRange
        )
    )
}

fn verify_object_id_list<'a>(
    rpc_name: &str,
    field_name: &str,
    returned: &[Vec<u8>],
    expected: impl ExactSizeIterator<Item = &'a [u8]>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if returned.len() != expected.len() {
        return Err(format!(
            "{rpc_name} returned {} {field_name} for {} items",
            returned.len(),
            expected.len()
        )
        .into());
    }
    for (got, exp) in returned.iter().zip(expected) {
        verify_object_id(rpc_name, got, exp)?;
    }
    Ok(())
}

fn verify_object_id(
    rpc_name: &str,
    returned_id: &[u8],
    expected_id: &[u8],
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if returned_id != expected_id {
        return Err(format!(
            "{rpc_name} returned digest {} that did not match locally computed {}",
            hex::encode(returned_id),
            hex::encode(expected_id),
        )
        .into());
    }
    Ok(())
}

fn verify_publish_ids(
    rpc_name: &str,
    returned_view_id: &[u8],
    returned_op_id: &[u8],
    expected_view_id: &[u8],
    expected_op_id: &[u8],
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if returned_view_id != expected_view_id {
        return Err(format!(
            "{rpc_name} returned view_id {} that did not match locally computed {}",
            hex::encode(returned_view_id),
            hex::encode(expected_view_id),
        )
        .into());
    }
    if returned_op_id != expected_op_id {
        return Err(format!(
            "{rpc_name} returned operation_id {} that did not match locally computed {}",
            hex::encode(returned_op_id),
            hex::encode(expected_op_id),
        )
        .into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;
    use std::pin::Pin;
    use std::sync::atomic::AtomicUsize;

    use futures::Stream;
    use jj_lib::backend::{
        Backend as _, CommitId, FileId, MillisSinceEpoch, Signature, SymlinkId, Timestamp, Tree,
        TreeId,
    };
    use jj_lib::merge::Merge;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::op_heads_store::OpHeadsStore as _;
    use jj_lib::op_store::{
        OpStore as _, Operation as JjOperation, OperationId, OperationMetadata as JjOpMeta,
        TimestampRange, View as JjView, ViewId,
    };
    use jj_lib::repo_path::{RepoPath, RepoPathComponentBuf};
    use jj_server_common::backend::backend_service_server::{BackendService, BackendServiceServer};
    use jj_server_common::backend::*;
    use jj_server_common::op_store::op_store_service_server::{
        OpStoreService, OpStoreServiceServer,
    };
    use jj_server_common::op_store::*;
    use tonic::{Request, Response, Status, Streaming};

    use super::*;
    use crate::backend::JjServerBackend;
    use crate::op_heads_store::JjServerOpHeadsStore;
    use crate::op_store::JjServerOpStore;
    use crate::util::{JjServerConfig, run_on_tokio};

    #[derive(Clone, Default)]
    struct CountingMockServer {
        support_batch_write: bool,
        support_write_files: bool,
        support_publish_op: bool,
        enforce_dependencies: bool,
        fail_next_batch_write: Arc<AtomicBool>,
        stall_next_batch_write: Arc<AtomicBool>,
        batch_write_stalled: Arc<tokio::sync::Notify>,
        resume_stalled: Arc<tokio::sync::Notify>,
        /// `ReadFile` answers with a stream that fails with `NotFound`, not with the status.
        read_file_fails_in_stream: bool,
        /// How long `WriteCommit` takes.
        write_commit_delay: Duration,
        next_batch_write_error_code: Arc<Mutex<Option<tonic::Code>>>,
        reject_batch_write_permanently: Arc<AtomicBool>,
        /// Permanently rejects every `BatchWrite` that carries this file.
        reject_batch_write_with_file: Arc<Mutex<Option<Vec<u8>>>>,
        reject_write_files_permanently: Arc<AtomicBool>,
        corrupt_batch_write_file_id: Arc<AtomicBool>,
        corrupt_batch_write_commit_id: Arc<AtomicBool>,
        truncate_batch_write_tree_ids: Arc<AtomicBool>,
        corrupt_legacy_tree_id: Arc<AtomicBool>,
        stored_files: Arc<Mutex<HashSet<Vec<u8>>>>,
        stored_symlinks: Arc<Mutex<HashSet<Vec<u8>>>>,
        stored_trees: Arc<Mutex<HashSet<Vec<u8>>>>,
        stored_commits: Arc<Mutex<HashSet<Vec<u8>>>>,
        stored_views: Arc<Mutex<HashSet<Vec<u8>>>>,
        written_ops: Arc<Mutex<Vec<Vec<u8>>>>,
        batch_write_calls: Arc<AtomicUsize>,
        write_files_calls: Arc<AtomicUsize>,
        write_file_stream_calls: Arc<AtomicUsize>,
        write_file_calls: Arc<AtomicUsize>,
        write_symlink_calls: Arc<AtomicUsize>,
        write_tree_calls: Arc<AtomicUsize>,
        write_commit_calls: Arc<AtomicUsize>,
        write_view_calls: Arc<AtomicUsize>,
        write_op_calls: Arc<AtomicUsize>,
        update_op_heads_calls: Arc<AtomicUsize>,
        publish_op_calls: Arc<AtomicUsize>,
        /// Publishes (`UpdateOpHeads`, `PublishOperation`, a `BatchWrite` that publishes) that
        /// came without a `grpc-timeout`.
        publishes_without_deadline: Arc<AtomicUsize>,
        /// The `WriteFiles` call with this number (from 1) notifies `write_files_stalled` and
        /// waits for `resume_stalled`.
        stall_write_files_call: usize,
        write_files_stalled: Arc<tokio::sync::Notify>,
        /// The file ids of each `WriteFiles` and `BatchWrite` call, in order.
        upload_log: Arc<Mutex<Vec<Vec<Vec<u8>>>>>,
        /// As `stall_next_batch_write`, for `WriteFileStream` once it has read the whole stream.
        stall_next_write_file_stream: Arc<AtomicBool>,
        write_file_stream_stalled: Arc<tokio::sync::Notify>,
        /// Answers `WriteFileStream` with `UNIMPLEMENTED`, as a server without streaming does.
        write_file_stream_unimplemented: bool,
        /// As `stall_next_batch_write`, for the unary `WriteFile`.
        stall_next_write_file: Arc<AtomicBool>,
        write_file_stalled: Arc<tokio::sync::Notify>,
        /// How long `WriteFiles` takes.
        write_files_delay: Duration,
        /// When not 0, every `WriteFileStream` reads its chunks through one shared link of this
        /// many bytes per second, and stops reading while `freeze_streams` is set.
        stream_link_bytes_per_second: u64,
        stream_link: Arc<tokio::sync::Mutex<()>>,
        freeze_streams: Arc<AtomicBool>,
    }

    impl CountingMockServer {
        fn count_deadline<T>(&self, req: &Request<T>) {
            if !req.metadata().contains_key("grpc-timeout") {
                self.publishes_without_deadline
                    .fetch_add(1, Ordering::SeqCst);
            }
        }

        /// Appends the file ids of a `WriteFiles` or `BatchWrite` to `upload_log`.
        fn log_upload<'a>(&self, ids: impl Iterator<Item = &'a Option<Vec<u8>>>) {
            let ids = ids.map(|id| id.clone().unwrap_or_default()).collect();
            self.upload_log.lock().unwrap().push(ids);
        }

        /// If `flag` is set, clears it, notifies `stalled` and waits for `resume_stalled`.
        async fn stall_if(&self, flag: &AtomicBool, stalled: &tokio::sync::Notify) {
            if flag.swap(false, Ordering::SeqCst) {
                stalled.notify_one();
                self.resume_stalled.notified().await;
            }
        }
    }

    #[tonic::async_trait]
    impl BackendService for CountingMockServer {
        type ReadFileStream =
            Pin<Box<dyn Stream<Item = Result<ReadFileResponse, Status>> + Send + 'static>>;

        async fn register_project(
            &self,
            _: Request<RegisterProjectRequest>,
        ) -> Result<Response<RegisterProjectResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn register_repository(
            &self,
            _: Request<RegisterRepositoryRequest>,
        ) -> Result<Response<RegisterRepositoryResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn delete_repository(
            &self,
            _: Request<DeleteRepositoryRequest>,
        ) -> Result<Response<DeleteRepositoryResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn read_commit(
            &self,
            _: Request<ReadCommitRequest>,
        ) -> Result<Response<ReadCommitResponse>, Status> {
            Err(Status::not_found("unused"))
        }
        async fn write_commit(
            &self,
            req: Request<WriteCommitRequest>,
        ) -> Result<Response<WriteCommitResponse>, Status> {
            self.write_commit_calls.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(self.write_commit_delay).await;
            let cid = req
                .into_inner()
                .commit
                .map(|c| c.commit_id)
                .unwrap_or_else(|| vec![0x11; 20]);
            Ok(Response::new(WriteCommitResponse { commit_id: cid }))
        }
        async fn list_commits(
            &self,
            _: Request<ListCommitsRequest>,
        ) -> Result<Response<ListCommitsResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn resolve_commit_prefix(
            &self,
            _: Request<ResolveCommitPrefixRequest>,
        ) -> Result<Response<ResolveCommitPrefixResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn resolve_change_prefix(
            &self,
            _: Request<ResolveChangePrefixRequest>,
        ) -> Result<Response<ResolveChangePrefixResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn read_tree(
            &self,
            _: Request<ReadTreeRequest>,
        ) -> Result<Response<ReadTreeResponse>, Status> {
            Err(Status::not_found("unused"))
        }
        async fn write_tree(
            &self,
            req: Request<WriteTreeRequest>,
        ) -> Result<Response<WriteTreeResponse>, Status> {
            self.write_tree_calls.fetch_add(1, Ordering::SeqCst);
            if self.corrupt_legacy_tree_id.load(Ordering::SeqCst) {
                return Ok(Response::new(WriteTreeResponse {
                    tree_id: vec![0xee; 20],
                }));
            }
            let entries = req.into_inner().entries;
            let mut jj_entries = Vec::with_capacity(entries.len());
            for entry in entries {
                jj_entries.push(
                    crate::backend::tree_entry_from_proto(entry)
                        .map_err(|e| Status::invalid_argument(e.to_string()))?,
                );
            }
            jj_entries.sort_by(|(a, _), (b, _)| a.cmp(b));
            let tree = Tree::from_sorted_entries(jj_entries);
            let mut gix_entries = Vec::new();
            for entry in tree.entries() {
                let (kind, id_bytes) = match entry.value() {
                    jj_lib::backend::TreeValue::File { id, executable, .. } => (
                        if *executable {
                            gix::objs::tree::EntryKind::BlobExecutable
                        } else {
                            gix::objs::tree::EntryKind::Blob
                        },
                        id.as_bytes(),
                    ),
                    jj_lib::backend::TreeValue::Tree(id) => {
                        (gix::objs::tree::EntryKind::Tree, id.as_bytes())
                    }
                    jj_lib::backend::TreeValue::Symlink(id) => {
                        (gix::objs::tree::EntryKind::Link, id.as_bytes())
                    }
                    jj_lib::backend::TreeValue::GitSubmodule(id) => {
                        (gix::objs::tree::EntryKind::Commit, id.as_bytes())
                    }
                };
                gix_entries.push(gix::objs::tree::Entry {
                    mode: kind.into(),
                    filename: entry.name().as_internal_str().as_bytes().into(),
                    oid: gix::hash::ObjectId::try_from(id_bytes).unwrap(),
                });
            }
            gix_entries.sort_unstable();
            let mut buf = Vec::new();
            gix::objs::WriteTo::write_to(
                &gix::objs::Tree {
                    entries: gix_entries,
                },
                &mut buf,
            )
            .unwrap();
            let hash = gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Tree, &buf)
                .unwrap();
            Ok(Response::new(WriteTreeResponse {
                tree_id: hash.as_bytes().to_vec(),
            }))
        }
        async fn read_file(
            &self,
            _: Request<ReadFileRequest>,
        ) -> Result<Response<Self::ReadFileStream>, Status> {
            if self.read_file_fails_in_stream {
                let missing = async { Err(Status::not_found("missing file")) };
                return Ok(Response::new(Box::pin(futures::stream::once(missing))));
            }
            Err(Status::not_found("unused"))
        }
        async fn write_file(
            &self,
            req: Request<WriteFileRequest>,
        ) -> Result<Response<WriteFileResponse>, Status> {
            self.write_file_calls.fetch_add(1, Ordering::SeqCst);
            self.stall_if(&self.stall_next_write_file, &self.write_file_stalled)
                .await;
            let content = req.into_inner().content;
            let hash =
                gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &content)
                    .unwrap();
            Ok(Response::new(WriteFileResponse {
                file_id: hash.as_bytes().to_vec(),
            }))
        }
        async fn write_file_stream(
            &self,
            mut req: Request<Streaming<WriteFileChunk>>,
        ) -> Result<Response<WriteFileResponse>, Status> {
            self.write_file_stream_calls.fetch_add(1, Ordering::SeqCst);
            if self.write_file_stream_unimplemented {
                return Err(Status::unimplemented("old server"));
            }
            let mut buf = Vec::new();
            while let Some(chunk) = req.get_mut().message().await? {
                let rate = self.stream_link_bytes_per_second;
                if rate > 0 {
                    if self.freeze_streams.load(Ordering::SeqCst) {
                        std::future::pending::<()>().await;
                    }
                    let _link = self.stream_link.lock().await;
                    let secs = chunk.chunk.len() as f64 / rate as f64;
                    tokio::time::sleep(Duration::from_secs_f64(secs)).await;
                }
                buf.extend_from_slice(&chunk.chunk);
            }
            self.stall_if(
                &self.stall_next_write_file_stream,
                &self.write_file_stream_stalled,
            )
            .await;
            let hash = gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &buf)
                .unwrap();
            let file_id = hash.as_bytes().to_vec();
            self.stored_files.lock().unwrap().insert(file_id.clone());
            Ok(Response::new(WriteFileResponse { file_id }))
        }
        async fn read_symlink(
            &self,
            _: Request<ReadSymlinkRequest>,
        ) -> Result<Response<ReadSymlinkResponse>, Status> {
            Err(Status::not_found("unused"))
        }
        async fn write_symlink(
            &self,
            req: Request<WriteSymlinkRequest>,
        ) -> Result<Response<WriteSymlinkResponse>, Status> {
            self.write_symlink_calls.fetch_add(1, Ordering::SeqCst);
            let target = req.into_inner().target;
            let hash = gix::objs::compute_hash(
                gix::hash::Kind::Sha1,
                gix::objs::Kind::Blob,
                target.as_bytes(),
            )
            .unwrap();
            let symlink_id = hash.as_bytes().to_vec();
            self.stored_symlinks
                .lock()
                .unwrap()
                .insert(symlink_id.clone());
            Ok(Response::new(WriteSymlinkResponse { symlink_id }))
        }
        async fn write_files(
            &self,
            req: Request<WriteFilesRequest>,
        ) -> Result<Response<WriteFilesResponse>, Status> {
            let call = self.write_files_calls.fetch_add(1, Ordering::SeqCst) + 1;
            self.log_upload(req.get_ref().files.iter().map(|f| &f.expected_file_id));
            if call == self.stall_write_files_call {
                self.write_files_stalled.notify_one();
                self.resume_stalled.notified().await;
            }
            tokio::time::sleep(self.write_files_delay).await;
            if self.reject_write_files_permanently.load(Ordering::SeqCst) {
                return Err(Status::invalid_argument(
                    "injected permanent WriteFiles rejection",
                ));
            }
            if !self.support_write_files {
                return Err(Status::unimplemented("old server"));
            }
            let r = req.into_inner();
            let total_bytes = r
                .files
                .iter()
                .fold(0usize, |acc, f| acc.saturating_add(f.content.len()));
            if total_bytes > jj_server_common::MAX_BATCH_FILE_BYTES {
                return Err(Status::resource_exhausted(format!(
                    "batch inline file payload exceeds maximum of {} bytes",
                    jj_server_common::MAX_BATCH_FILE_BYTES
                )));
            }
            let ids: Vec<Vec<u8>> = r
                .files
                .into_iter()
                .map(|f| f.expected_file_id.unwrap_or_else(|| vec![0x33; 20]))
                .collect();
            self.stored_files
                .lock()
                .unwrap()
                .extend(ids.iter().cloned());
            Ok(Response::new(WriteFilesResponse { file_ids: ids }))
        }
        async fn batch_write(
            &self,
            req: Request<BatchWriteRequest>,
        ) -> Result<Response<BatchWriteResponse>, Status> {
            self.batch_write_calls.fetch_add(1, Ordering::SeqCst);
            if req.get_ref().publish.is_some() {
                self.count_deadline(&req);
            }
            self.log_upload(req.get_ref().files.iter().map(|f| &f.expected_file_id));
            self.stall_if(&self.stall_next_batch_write, &self.batch_write_stalled)
                .await;
            if self.fail_next_batch_write.swap(false, Ordering::SeqCst) {
                return Err(Status::unavailable("injected transient failure"));
            }
            if let Some(code) = self.next_batch_write_error_code.lock().unwrap().take() {
                return Err(Status::new(code, format!("injected {code:?} error")));
            }
            if self.reject_batch_write_permanently.load(Ordering::SeqCst) {
                return Err(Status::invalid_argument("injected permanent rejection"));
            }
            if !self.support_batch_write {
                return Err(Status::unimplemented("old server"));
            }
            let r = req.into_inner();
            let rejected_file = self.reject_batch_write_with_file.lock().unwrap().clone();
            if rejected_file.is_some()
                && r.files.iter().any(|f| f.expected_file_id == rejected_file)
            {
                return Err(Status::invalid_argument("injected rejection of one file"));
            }
            let total_inline_bytes = r
                .files
                .iter()
                .fold(0usize, |acc, f| acc.saturating_add(f.content.len()))
                .saturating_add(
                    r.symlinks
                        .iter()
                        .fold(0usize, |acc, s| acc.saturating_add(s.target.len())),
                );
            if total_inline_bytes > jj_server_common::MAX_BATCH_FILE_BYTES {
                return Err(Status::resource_exhausted(format!(
                    "batch inline file and symlink payload exceeds maximum of {} bytes",
                    jj_server_common::MAX_BATCH_FILE_BYTES
                )));
            }
            let mut file_ids: Vec<Vec<u8>> = r
                .files
                .iter()
                .map(|f| f.expected_file_id.clone().unwrap_or_else(|| vec![0x33; 20]))
                .collect();
            let symlink_ids: Vec<Vec<u8>> = r
                .symlinks
                .iter()
                .map(|s| {
                    s.expected_symlink_id
                        .clone()
                        .unwrap_or_else(|| vec![0x44; 20])
                })
                .collect();
            let mut tree_ids: Vec<Vec<u8>> = r
                .trees
                .iter()
                .map(|t| t.expected_tree_id.clone().unwrap_or_else(|| vec![0x22; 20]))
                .collect();
            let mut commit_ids: Vec<Vec<u8>> = r
                .commits
                .iter()
                .map(|c| {
                    c.commit
                        .as_ref()
                        .map(|cm| cm.commit_id.clone())
                        .unwrap_or_default()
                })
                .collect();

            if self.enforce_dependencies {
                self.stored_files
                    .lock()
                    .unwrap()
                    .extend(file_ids.iter().cloned());
                self.stored_symlinks
                    .lock()
                    .unwrap()
                    .extend(symlink_ids.iter().cloned());
                for (t, tid) in r.trees.iter().zip(tree_ids.iter()) {
                    for entry in &t.entries {
                        match entry.value.as_ref().and_then(|v| v.value.as_ref()) {
                            Some(tree_value::Value::File(f))
                                if !self.stored_files.lock().unwrap().contains(&f.id) =>
                            {
                                return Err(Status::failed_precondition(
                                    "missing file dependency for tree",
                                ));
                            }
                            Some(tree_value::Value::SymlinkId(sid))
                                if !self.stored_symlinks.lock().unwrap().contains(sid) =>
                            {
                                return Err(Status::failed_precondition(
                                    "missing symlink dependency for tree",
                                ));
                            }
                            Some(tree_value::Value::TreeId(child_id))
                                if !self.stored_trees.lock().unwrap().contains(child_id) =>
                            {
                                return Err(Status::failed_precondition(
                                    "missing child tree dependency",
                                ));
                            }
                            _ => {}
                        }
                    }
                    self.stored_trees.lock().unwrap().insert(tid.clone());
                }
                for (c, cid) in r.commits.iter().zip(commit_ids.iter()) {
                    if let Some(cm) = &c.commit {
                        for tid in &cm.root_tree_id {
                            if !self.stored_trees.lock().unwrap().contains(tid) {
                                return Err(Status::failed_precondition(
                                    "missing root_tree dependency for commit",
                                ));
                            }
                        }
                        for pid in &cm.parent_commit_ids {
                            if pid.as_slice() != jj_server_common::ROOT_COMMIT_ID_BYTES
                                && !self.stored_commits.lock().unwrap().contains(pid)
                            {
                                return Err(Status::failed_precondition(
                                    "missing parent commit dependency",
                                ));
                            }
                        }
                    }
                    self.stored_commits.lock().unwrap().insert(cid.clone());
                }
            }

            let publish = match r.publish {
                Some(p) => {
                    let v = p.view.unwrap_or_default();
                    if self.enforce_dependencies {
                        for hid in &v.head_ids {
                            if hid.as_slice() != jj_server_common::ROOT_COMMIT_ID_BYTES
                                && !self.stored_commits.lock().unwrap().contains(hid)
                            {
                                return Err(Status::failed_precondition(
                                    "missing commit dependency for view",
                                ));
                            }
                        }
                    }
                    let view_id = crate::op_store::hash_view(&v).unwrap();
                    self.stored_views.lock().unwrap().insert(view_id.clone());
                    let mut op = p.operation.unwrap_or_default();
                    op.view_id = view_id.clone();
                    let op_id = crate::op_store::hash_operation(&op).unwrap();
                    Some(PublishOperationResponse {
                        replayed: false,
                        workspace: None,
                        view_id,
                        operation_id: op_id.clone(),
                        current_op_head_ids: vec![op_id],
                    })
                }
                None => None,
            };

            if self.corrupt_batch_write_file_id.load(Ordering::SeqCst)
                && let Some(first) = file_ids.first_mut()
            {
                *first = vec![0xee; 20];
            }
            if self.truncate_batch_write_tree_ids.load(Ordering::SeqCst) {
                tree_ids.clear();
            }
            if self.corrupt_batch_write_commit_id.load(Ordering::SeqCst)
                && let Some(first) = commit_ids.first_mut()
            {
                *first = vec![0xdd; 20];
            }

            Ok(Response::new(BatchWriteResponse {
                file_ids,
                symlink_ids,
                tree_ids,
                commit_ids,
                publish,
            }))
        }
    }

    #[tonic::async_trait]
    impl OpStoreService for CountingMockServer {
        async fn read_operation(
            &self,
            _: Request<ReadOperationRequest>,
        ) -> Result<Response<ReadOperationResponse>, Status> {
            Err(Status::not_found("unused"))
        }
        async fn write_operation(
            &self,
            req: Request<WriteOperationRequest>,
        ) -> Result<Response<WriteOperationResponse>, Status> {
            self.write_op_calls.fetch_add(1, Ordering::SeqCst);
            let op = req.into_inner().operation.unwrap_or_default();
            if self.enforce_dependencies && !self.stored_views.lock().unwrap().contains(&op.view_id)
            {
                return Err(Status::failed_precondition(
                    "missing view dependency for operation",
                ));
            }
            let op_id = crate::op_store::hash_operation(&op).unwrap();
            self.written_ops.lock().unwrap().push(op_id.clone());
            Ok(Response::new(WriteOperationResponse {
                operation_id: op_id,
            }))
        }
        async fn resolve_operation_prefix(
            &self,
            _: Request<ResolveOperationPrefixRequest>,
        ) -> Result<Response<ResolveOperationPrefixResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn read_view(
            &self,
            _: Request<ReadViewRequest>,
        ) -> Result<Response<ReadViewResponse>, Status> {
            Err(Status::not_found("unused"))
        }
        async fn write_view(
            &self,
            req: Request<WriteViewRequest>,
        ) -> Result<Response<WriteViewResponse>, Status> {
            self.write_view_calls.fetch_add(1, Ordering::SeqCst);
            let view = req.into_inner().view.unwrap_or_default();
            if self.enforce_dependencies {
                for hid in &view.head_ids {
                    if hid.as_slice() != jj_server_common::ROOT_COMMIT_ID_BYTES
                        && !self.stored_commits.lock().unwrap().contains(hid)
                    {
                        return Err(Status::failed_precondition(
                            "missing commit dependency for view",
                        ));
                    }
                }
            }
            let view_id = crate::op_store::hash_view(&view).unwrap();
            self.stored_views.lock().unwrap().insert(view_id.clone());
            Ok(Response::new(WriteViewResponse { view_id }))
        }
        async fn get_op_heads(
            &self,
            _: Request<GetOpHeadsRequest>,
        ) -> Result<Response<GetOpHeadsResponse>, Status> {
            Ok(Response::new(GetOpHeadsResponse {
                op_head_ids: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
            }))
        }
        async fn update_op_heads(
            &self,
            req: Request<UpdateOpHeadsRequest>,
        ) -> Result<Response<UpdateOpHeadsResponse>, Status> {
            self.update_op_heads_calls.fetch_add(1, Ordering::SeqCst);
            self.count_deadline(&req);
            Ok(Response::new(UpdateOpHeadsResponse {
                current_op_head_ids: vec![req.into_inner().new_op_head_id],
            }))
        }
        async fn reconcile_op_heads(
            &self,
            _: Request<ReconcileOpHeadsRequest>,
        ) -> Result<Response<ReconcileOpHeadsResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn publish_operation(
            &self,
            req: Request<PublishOperationRequest>,
        ) -> Result<Response<PublishOperationResponse>, Status> {
            self.publish_op_calls.fetch_add(1, Ordering::SeqCst);
            self.count_deadline(&req);
            if !self.support_publish_op {
                return Err(Status::unimplemented("old server"));
            }
            let p = req.into_inner();
            let v = p.view.unwrap_or_default();
            let view_id = crate::op_store::hash_view(&v).unwrap();
            let mut op = p.operation.unwrap_or_default();
            op.view_id = view_id.clone();
            let op_id = crate::op_store::hash_operation(&op).unwrap();
            Ok(Response::new(PublishOperationResponse {
                replayed: false,
                workspace: None,
                view_id,
                operation_id: op_id.clone(),
                current_op_head_ids: vec![op_id],
            }))
        }
    }

    async fn spawn_counting_server(svc: CountingMockServer) -> String {
        run_async(|| async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?;
            let incoming =
                tonic::transport::server::TcpIncoming::from_listener(listener, true, None)
                    .map_err(|e| format!("incoming error: {e}"))?;
            tokio::spawn(
                tonic::transport::Server::builder()
                    .add_service(
                        BackendServiceServer::new(svc.clone())
                            .max_decoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES)
                            .max_encoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES),
                    )
                    .add_service(
                        OpStoreServiceServer::new(svc)
                            .max_decoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES)
                            .max_encoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES),
                    )
                    .serve_with_incoming(incoming),
            );
            Ok(format!("http://{addr}"))
        })
        .unwrap()
    }

    async fn run_one_transaction(url: &str, batcher: Arc<WriteBatcher>) {
        let backend = JjServerBackend::from_config(JjServerConfig {
            server_url: url.to_string(),
            repo_id: "repo-1".to_string(),
            project_id: Some("proj-1".to_string()),
        })
        .with_write_batcher(Arc::clone(&batcher));
        let op_store = JjServerOpStore::new("repo-1".to_string(), url.to_string())
            .with_write_batcher(Arc::clone(&batcher));
        let op_heads = JjServerOpHeadsStore::new("repo-1".to_string(), url.to_string())
            .with_write_batcher(Arc::clone(&batcher));

        let mut f1 = futures::io::Cursor::new(b"hello world".to_vec());
        let file_id = backend
            .write_file(RepoPath::from_internal_string("a.txt").unwrap(), &mut f1)
            .await
            .unwrap();
        // Read-your-writes before flush hits staged buffer with 0 RPCs.
        let mut reader = backend
            .read_file(RepoPath::from_internal_string("a.txt").unwrap(), &file_id)
            .await
            .unwrap();
        let mut read_back = Vec::new();
        futures::AsyncReadExt::read_to_end(&mut reader, &mut read_back)
            .await
            .unwrap();
        assert_eq!(read_back, b"hello world");

        let sym_id = backend
            .write_symlink(RepoPath::from_internal_string("lnk").unwrap(), "a.txt")
            .await
            .unwrap();
        assert_eq!(
            backend
                .read_symlink(RepoPath::from_internal_string("lnk").unwrap(), &sym_id)
                .await
                .unwrap(),
            "a.txt"
        );

        let tree = Tree::from_sorted_entries(vec![
            (
                RepoPathComponentBuf::new("a.txt").unwrap(),
                jj_lib::backend::TreeValue::File {
                    id: file_id,
                    executable: false,
                    copy_id: jj_lib::backend::CopyId::placeholder(),
                },
            ),
            (
                RepoPathComponentBuf::new("lnk").unwrap(),
                jj_lib::backend::TreeValue::Symlink(sym_id),
            ),
        ]);
        let tree_id = backend.write_tree(RepoPath::root(), &tree).await.unwrap();
        assert_eq!(
            backend.read_tree(RepoPath::root(), &tree_id).await.unwrap(),
            tree
        );

        let sig = Signature {
            name: "Alice".to_string(),
            email: "alice@example.com".to_string(),
            timestamp: Timestamp {
                timestamp: MillisSinceEpoch(1_700_000_000_000),
                tz_offset: 0,
            },
        };
        let commit = jj_lib::backend::Commit {
            parents: vec![CommitId::from_bytes(
                &jj_server_common::ROOT_COMMIT_ID_BYTES,
            )],
            predecessors: Vec::new(),
            root_tree: Merge::resolved(tree_id),
            conflict_labels: Merge::resolved(String::new()),
            change_id: jj_lib::backend::ChangeId::from_bytes(&[0x11; 16]),
            description: "batched commit".to_string(),
            author: sig.clone(),
            committer: sig,
            secure_sig: None,
        };
        let (commit_id, _) = backend.write_commit(commit, None).await.unwrap();
        let read_commit = backend.read_commit(&commit_id).await.unwrap();
        assert_eq!(read_commit.description, "batched commit");

        let mut head_ids = HashSet::new();
        head_ids.insert(commit_id.clone());
        let view = JjView {
            head_ids,
            wc_commit_ids: Default::default(),
            local_bookmarks: Default::default(),
            local_tags: Default::default(),
            remote_views: Default::default(),
            git_refs: Default::default(),
            git_heads: Default::default(),
        };
        let view_id = op_store.write_view(&view).await.unwrap();
        let read_view = op_store.read_view(&view_id).await.unwrap();
        assert!(read_view.head_ids.contains(&commit_id));

        let op = JjOperation {
            view_id,
            parents: vec![OperationId::from_bytes(
                &jj_server_common::ROOT_OPERATION_ID_BYTES,
            )],
            metadata: JjOpMeta {
                time: TimestampRange {
                    start: Timestamp {
                        timestamp: MillisSinceEpoch(1_700_000_000_000),
                        tz_offset: 0,
                    },
                    end: Timestamp {
                        timestamp: MillisSinceEpoch(1_700_000_000_100),
                        tz_offset: 0,
                    },
                },
                description: "tx".to_string(),
                hostname: "h".to_string(),
                username: "u".to_string(),
                is_snapshot: false,
                workspace_name: None,
                attributes: Default::default(),
            },
            commit_predecessors: Some(Default::default()),
        };
        let op_id = op_store.write_operation(&op).await.unwrap();
        let _ = op_store.read_operation(&op_id).await.unwrap();

        op_heads
            .update_op_heads(
                &[OperationId::from_bytes(
                    &jj_server_common::ROOT_OPERATION_ID_BYTES,
                )],
                &op_id,
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn write_batcher_coalesces_full_transaction_into_one_batch_write_rpc() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        run_one_transaction(&url, batcher).await;

        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.write_files_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.write_file_stream_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.write_symlink_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.write_tree_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.write_commit_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.write_view_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.write_op_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.update_op_heads_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.publish_op_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.publishes_without_deadline.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn write_batcher_falls_back_cleanly_on_unimplemented_server() {
        let server = CountingMockServer {
            support_batch_write: false,
            support_write_files: false,
            support_publish_op: false,
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        run_one_transaction(&url, Arc::clone(&batcher)).await;

        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.write_files_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.write_file_stream_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.write_symlink_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.write_tree_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.write_commit_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.publish_op_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.write_view_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.write_op_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.update_op_heads_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.publishes_without_deadline.load(Ordering::SeqCst), 0);
        assert!(!batcher.batch_write_supported.load(Ordering::Relaxed));
        assert!(!batcher.write_files_supported.load(Ordering::Relaxed));
        assert!(!batcher.publish_op_supported.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn write_batcher_restores_staged_state_on_transient_flush_error() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            fail_next_batch_write: Arc::new(AtomicBool::new(true)),
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let file_id = vec![0xaa; 20];
        batcher.stage_file(
            file_id.clone(),
            "a.txt".to_string(),
            Bytes::from_static(b"data"),
        );
        let err = batcher
            .flush_objects()
            .await
            .expect_err("injected transient error must surface");
        assert!(err.to_string().contains("injected transient failure"));
        assert!(batcher.has_pending_writes());
        assert_eq!(
            batcher.get_staged_file(&file_id),
            Some(Bytes::from_static(b"data"))
        );

        // Retry succeeds and clears staged state.
        batcher.flush_objects().await.unwrap();
        assert!(!batcher.has_pending_writes());
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn write_batcher_preserves_shared_view_for_earlier_staged_operation() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let view = View {
            head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            wc_commit_ids: Default::default(),
            local_bookmarks: Default::default(),
            remote_bookmarks: Default::default(),
        };
        let view_id = crate::op_store::hash_view(&view).unwrap();
        let op1 = Operation {
            view_id: view_id.clone(),
            parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
            metadata: Some(OperationMetadata {
                description: "op1".to_string(),
                ..Default::default()
            }),
            commit_predecessors: Vec::new(),
            commit_predecessors_set: true,
        };
        let op1_id = crate::op_store::hash_operation(&op1).unwrap();
        let op2 = Operation {
            view_id: view_id.clone(),
            parents: vec![op1_id.clone()],
            metadata: Some(OperationMetadata {
                description: "op2".to_string(),
                ..Default::default()
            }),
            commit_predecessors: Vec::new(),
            commit_predecessors_set: true,
        };
        let op2_id = crate::op_store::hash_operation(&op2).unwrap();

        batcher.stage_view(view_id, view);
        batcher.stage_operation(op1_id.clone(), op1);
        batcher.stage_operation(op2_id.clone(), op2);

        batcher
            .flush_and_publish(vec![op1_id], op2_id)
            .await
            .unwrap();
        assert_eq!(
            server.write_view_calls.load(Ordering::SeqCst),
            1,
            "shared view must be persisted before earlier staged op1"
        );
        assert_eq!(server.write_op_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.publish_op_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.publishes_without_deadline.load(Ordering::SeqCst), 0);
    }

    /// An operation staged after the published one keeps the publish out of `BatchWrite` and
    /// `PublishOperation`: the staged writes are flushed, and `UpdateOpHeads` publishes.
    #[tokio::test]
    async fn write_batcher_general_fallback_update_op_heads_carries_a_deadline() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let view = View {
            head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            wc_commit_ids: Default::default(),
            local_bookmarks: Default::default(),
            remote_bookmarks: Default::default(),
        };
        let view_id = crate::op_store::hash_view(&view).unwrap();
        let operation = |description: &str, parent: Vec<u8>| Operation {
            view_id: view_id.clone(),
            parents: vec![parent],
            metadata: Some(OperationMetadata {
                description: description.to_string(),
                ..Default::default()
            }),
            commit_predecessors: Vec::new(),
            commit_predecessors_set: true,
        };
        let root = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
        let op1 = operation("op1", root.clone());
        let op1_id = crate::op_store::hash_operation(&op1).unwrap();
        let op2 = operation("op2", op1_id.clone());
        let op2_id = crate::op_store::hash_operation(&op2).unwrap();

        batcher.stage_view(view_id.clone(), view);
        batcher.stage_operation(op1_id.clone(), op1);
        batcher.stage_operation(op2_id, op2);

        batcher.flush_and_publish(vec![root], op1_id).await.unwrap();
        assert_eq!(server.update_op_heads_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.publish_op_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.publishes_without_deadline.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn restore_in_flight_preserves_bottom_up_tree_order_with_concurrent_duplicate() {
        let mut state = BatchState::default();
        let child_id = vec![0x01; 20];
        let parent_id = vec![0x02; 20];
        state.trees_by_id.insert(child_id.clone(), Vec::new());
        state.trees.push(StagedTree {
            tree_id: child_id.clone(),
            path: "sub".to_string(),
            entries: Vec::new(),
        });
        state.trees_by_id.insert(parent_id.clone(), Vec::new());
        state.trees.push(StagedTree {
            tree_id: parent_id.clone(),
            path: String::new(),
            entries: Vec::new(),
        });

        let last = state.seal_objects();
        let _drained = state.begin_flush_segment(last).unwrap();
        // Simulate a concurrent write staging a duplicate child_id while the flush is in flight.
        state.trees_by_id.insert(child_id.clone(), Vec::new());
        state.trees.push(StagedTree {
            tree_id: child_id.clone(),
            path: "sub2".to_string(),
            entries: Vec::new(),
        });

        state.restore_in_flight();
        let ids = |trees: &[StagedTree]| -> Vec<Vec<u8>> {
            trees.iter().map(|t| t.tree_id.clone()).collect()
        };
        assert_eq!(state.earlier.len(), 1);
        assert_eq!(
            ids(&state.earlier[0].trees),
            vec![child_id.clone(), parent_id],
            "child tree must remain ahead of parent tree after restore"
        );
        assert_eq!(ids(&state.trees), vec![child_id]);
    }

    #[tokio::test]
    async fn write_batcher_flushes_before_exceeding_total_batch_bytes_on_wide_trees() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        // Set a small byte cap (1 KiB) so two ~700-byte trees must split across two BatchWrite RPCs.
        let batcher =
            Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1").with_max_batch_total_bytes(1024));
        let make_entries = |prefix: &str| -> Vec<TreeEntry> {
            (0..20)
                .map(|i| TreeEntry {
                    name: format!("{prefix}_{i:02}.rs"),
                    value: Some(TreeValue {
                        value: Some(tree_value::Value::File(File {
                            id: vec![0x11; 20],
                            executable: false,
                            copy_id: Vec::new(),
                            size_bytes: None,
                        })),
                    }),
                    ..Default::default()
                })
                .collect()
        };

        batcher
            .stage_tree_or_flush(vec![0x01; 20], "a".to_string(), make_entries("a"))
            .await
            .unwrap();
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 0);

        // Second tree would push total bytes past 1 KiB, so first tree flushes proactively.
        batcher
            .stage_tree_or_flush(vec![0x02; 20], "b".to_string(), make_entries("b"))
            .await
            .unwrap();
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 1);

        batcher.flush_objects().await.unwrap();
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn write_batcher_rejects_mismatched_ids_on_legacy_fallback() {
        let server = CountingMockServer {
            support_batch_write: false,
            support_write_files: false,
            support_publish_op: false,
            corrupt_legacy_tree_id: Arc::new(AtomicBool::new(true)),
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        batcher.stage_tree(vec![0x01; 20], String::new(), Vec::new());
        let err = batcher
            .flush_objects()
            .await
            .expect_err("mismatched WriteTree digest from legacy server must fail");
        assert!(err.to_string().contains("did not match locally computed"));
    }

    #[tokio::test]
    async fn write_batcher_drops_in_flight_on_permanent_rejection() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            reject_batch_write_permanently: Arc::new(AtomicBool::new(true)),
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        batcher.stage_file(
            vec![0xaa; 20],
            "bad.txt".to_string(),
            Bytes::from_static(b"x"),
        );
        let err = batcher
            .flush_objects()
            .await
            .expect_err("permanent InvalidArgument rejection must surface");
        assert!(err.to_string().contains("injected permanent rejection"));
        assert!(
            !batcher.has_pending_writes(),
            "permanent rejection must drop in-flight state instead of poisoning later operations"
        );
    }

    fn make_test_commit(commit_id: Vec<u8>, tree_id: Vec<u8>) -> Commit {
        Commit {
            commit_id,
            change_id: vec![0x11; 16],
            parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            root_tree_id: vec![tree_id],
            description: "test".to_string(),
            ..Default::default()
        }
    }

    fn make_test_view_and_op(head_id: Vec<u8>, desc: &str) -> (Vec<u8>, View, Vec<u8>, Operation) {
        let view = View {
            head_ids: vec![head_id],
            wc_commit_ids: Default::default(),
            local_bookmarks: Default::default(),
            remote_bookmarks: Default::default(),
        };
        let view_id = crate::op_store::hash_view(&view).unwrap();
        let op = Operation {
            view_id: view_id.clone(),
            parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
            metadata: Some(OperationMetadata {
                description: desc.to_string(),
                ..Default::default()
            }),
            commit_predecessors: Vec::new(),
            commit_predecessors_set: true,
        };
        let op_id = crate::op_store::hash_operation(&op).unwrap();
        (view_id, view, op_id, op)
    }

    #[tokio::test]
    async fn write_batcher_clears_dependent_layers_on_permanent_flush_files_rejection() {
        let reject_files = Arc::new(AtomicBool::new(true));
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            enforce_dependencies: true,
            reject_write_files_permanently: Arc::clone(&reject_files),
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let file_id = vec![0xaa; 20];
        let sym_id = vec![0xab; 20];
        let tree_id = vec![0xbb; 20];
        let commit_id = vec![0xcc; 20];
        let tree_entries = vec![TreeEntry {
            name: "bad.txt".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: file_id.clone(),
                    executable: false,
                    copy_id: Vec::new(),
                    size_bytes: None,
                })),
            }),
            ..Default::default()
        }];
        let (view_id, view, op_id, op) = make_test_view_and_op(commit_id.clone(), "bad op");

        batcher.stage_file(
            file_id.clone(),
            "bad.txt".to_string(),
            Bytes::from_static(b"bad"),
        );
        batcher.stage_symlink(sym_id.clone(), "indep".to_string(), "target".to_string());
        batcher.stage_tree(tree_id.clone(), String::new(), tree_entries);
        batcher.stage_commit(
            commit_id.clone(),
            make_test_commit(commit_id.clone(), tree_id.clone()),
        );
        batcher.stage_view(view_id.clone(), view);
        batcher.stage_operation(op_id.clone(), op);

        let err = batcher
            .flush_files()
            .await
            .expect_err("permanent WriteFiles rejection must surface");
        assert!(err.to_string().contains("injected permanent WriteFiles"));

        assert!(batcher.get_staged_file(&file_id).is_none());
        assert!(batcher.get_staged_tree(&tree_id).is_none());
        assert!(batcher.get_staged_commit(&commit_id).is_none());
        assert!(batcher.get_staged_view(&view_id).is_none());
        assert!(batcher.get_staged_operation(&op_id).is_none());
        assert!(
            batcher.get_staged_symlink(&sym_id).is_some(),
            "independent symlink should remain staged"
        );
        {
            let state = batcher.state.lock().unwrap();
            assert_eq!(state.staged_file_bytes, 0);
            assert_eq!(
                state.staged_total_bytes,
                estimate_symlink_bytes("indep", "target")
            );
        }

        // Subsequent operations succeed against dependency-enforcing server with no orphans.
        reject_files.store(false, Ordering::SeqCst);
        run_one_transaction(&url, Arc::clone(&batcher)).await;
        assert!(!batcher.has_pending_writes());
        assert_eq!(server.write_view_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.write_op_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn write_batcher_clears_dependent_layers_on_permanent_flush_objects_rejection() {
        let reject_batch = Arc::new(AtomicBool::new(true));
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            enforce_dependencies: true,
            reject_batch_write_permanently: Arc::clone(&reject_batch),
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let file_id = vec![0xaa; 20];
        let tree_id = vec![0xbb; 20];
        let commit_id = vec![0xcc; 20];
        let tree_entries = vec![TreeEntry {
            name: "bad.txt".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: file_id.clone(),
                    executable: false,
                    copy_id: Vec::new(),
                    size_bytes: None,
                })),
            }),
            ..Default::default()
        }];
        let (view_id, view, op_id, op) = make_test_view_and_op(commit_id.clone(), "bad op");

        batcher.stage_file(
            file_id.clone(),
            "bad.txt".to_string(),
            Bytes::from_static(b"bad"),
        );
        batcher.stage_tree(tree_id.clone(), String::new(), tree_entries);
        batcher.stage_commit(
            commit_id.clone(),
            make_test_commit(commit_id.clone(), tree_id.clone()),
        );
        batcher.stage_view(view_id.clone(), view);
        batcher.stage_operation(op_id.clone(), op);

        let err = batcher
            .flush_objects()
            .await
            .expect_err("permanent BatchWrite rejection must surface");
        assert!(err.to_string().contains("injected permanent rejection"));

        assert!(!batcher.has_pending_writes());
        assert!(batcher.get_staged_view(&view_id).is_none());
        assert!(batcher.get_staged_operation(&op_id).is_none());
        {
            let state = batcher.state.lock().unwrap();
            assert_eq!(state.staged_file_bytes, 0);
            assert_eq!(state.staged_total_bytes, 0);
        }

        // Subsequent operations succeed against dependency-enforcing server with no orphans.
        reject_batch.store(false, Ordering::SeqCst);
        run_one_transaction(&url, Arc::clone(&batcher)).await;
        assert!(!batcher.has_pending_writes());
        assert_eq!(server.write_view_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.write_op_calls.load(Ordering::SeqCst), 0);
    }

    const BAD_FILE_ID: [u8; 20] = [0xee; 20];

    /// A server that checks dependencies and rejects every batch with [`BAD_FILE_ID`].
    fn server_rejecting_bad_file() -> CountingMockServer {
        CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            enforce_dependencies: true,
            reject_batch_write_with_file: Arc::new(Mutex::new(Some(BAD_FILE_ID.to_vec()))),
            ..Default::default()
        }
    }

    fn stage_bad_file(batcher: &WriteBatcher) {
        batcher.stage_file(
            BAD_FILE_ID.to_vec(),
            "bad.txt".to_string(),
            Bytes::from_static(b"bad"),
        );
    }

    /// Stages an operation with a file, tree, commit and view of its own, as a
    /// `--no-integrate-operation` snapshot does, and returns its id. `tag` fills the object ids.
    fn stage_operation_with_objects(batcher: &WriteBatcher, tag: u8) -> Vec<u8> {
        let file_id = vec![tag; 20];
        let tree_id = vec![tag + 1; 20];
        let commit_id = vec![tag + 2; 20];
        let entry = TreeEntry {
            name: "good.txt".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: file_id.clone(),
                    executable: false,
                    copy_id: Vec::new(),
                    size_bytes: None,
                })),
            }),
            ..Default::default()
        };
        let (view_id, view, op_id, op) =
            make_test_view_and_op(commit_id.clone(), &format!("op {tag}"));
        batcher.stage_file(file_id, "good.txt".to_string(), Bytes::from_static(b"good"));
        batcher.stage_tree(tree_id.clone(), String::new(), vec![entry]);
        batcher.stage_commit(commit_id.clone(), make_test_commit(commit_id, tree_id));
        batcher.stage_view(view_id, view);
        batcher.stage_operation(op_id.clone(), op);
        op_id
    }

    /// What `jj` does with an operation it has printed when a later step fails: flush it at exit
    /// if the batcher says there is something to flush.
    async fn flush_at_failed_exit(batcher: &Arc<WriteBatcher>) {
        if batcher.has_staged_operations_to_flush() {
            batcher
                .flush_at_exit(EXIT_FLUSH_STALL_TIMEOUT)
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn announced_operation_survives_rejection_of_a_later_batch() {
        let server = server_rejecting_bad_file();
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let op_id = stage_operation_with_objects(&batcher, 0x10);
        // The operation's objects reach the server; only its view and itself stay staged.
        batcher.flush_objects().await.unwrap();

        stage_bad_file(&batcher);
        let err = batcher.flush_objects().await.unwrap_err();
        assert!(err.to_string().contains("injected rejection of one file"));
        flush_at_failed_exit(&batcher).await;
        assert_eq!(*server.written_ops.lock().unwrap(), vec![op_id]);
        assert!(!batcher.has_pending_writes());
    }

    #[tokio::test]
    async fn announced_operation_survives_rejection_of_objects_staged_with_its_own() {
        for flush in ["files", "objects", "all"] {
            let server = server_rejecting_bad_file();
            server
                .reject_write_files_permanently
                .store(flush == "files", Ordering::SeqCst);
            let url = spawn_counting_server(server.clone()).await;
            let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

            let op_id = stage_operation_with_objects(&batcher, 0x10);
            stage_bad_file(&batcher);
            let res = match flush {
                "files" => batcher.flush_files().await,
                "objects" => batcher.flush_objects().await,
                _ => batcher.flush_all().await,
            };
            res.expect_err("the later file must be rejected");
            flush_at_failed_exit(&batcher).await;
            assert_eq!(*server.written_ops.lock().unwrap(), vec![op_id], "{flush}");
            assert!(!batcher.has_pending_writes(), "{flush}");
        }
    }

    #[tokio::test]
    async fn announced_operation_survives_rejection_of_a_later_publish() {
        let server = server_rejecting_bad_file();
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let announced = stage_operation_with_objects(&batcher, 0x10);
        stage_bad_file(&batcher);
        let published = stage_operation_with_objects(&batcher, 0x20);
        let root = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
        batcher
            .flush_and_publish(vec![root], published)
            .await
            .expect_err("the later transaction must be rejected");
        flush_at_failed_exit(&batcher).await;
        assert_eq!(*server.written_ops.lock().unwrap(), vec![announced]);
        assert!(!batcher.has_pending_writes());
    }

    #[tokio::test]
    async fn announced_operation_is_flushed_at_exit_after_a_transient_failure() {
        for flush in ["objects", "all", "publish"] {
            let server = CountingMockServer {
                support_batch_write: true,
                support_write_files: true,
                support_publish_op: true,
                enforce_dependencies: true,
                fail_next_batch_write: Arc::new(AtomicBool::new(true)),
                ..Default::default()
            };
            let url = spawn_counting_server(server.clone()).await;
            let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

            let announced = stage_operation_with_objects(&batcher, 0x10);
            let res = match flush {
                "objects" => batcher.flush_objects().await,
                "all" => batcher.flush_all().await,
                _ => {
                    let published = stage_operation_with_objects(&batcher, 0x20);
                    let root = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
                    batcher.flush_and_publish(vec![root], published).await
                }
            };
            res.expect_err("the injected failure must surface");
            assert!(batcher.has_staged_operations_to_flush(), "{flush}");
            flush_at_failed_exit(&batcher).await;
            assert_eq!(
                server.written_ops.lock().unwrap().first(),
                Some(&announced),
                "{flush}"
            );
        }
    }

    /// Writes staged after the published operation (by another thread) stay staged for their own
    /// flush, and reads find objects in an earlier segment.
    #[tokio::test]
    async fn publish_leaves_writes_staged_after_its_operation() {
        let server = server_rejecting_bad_file();
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let op_id = stage_operation_with_objects(&batcher, 0x10);
        stage_bad_file(&batcher);
        assert!(batcher.get_staged_file(&[0x10; 20]).is_some());
        assert!(batcher.get_staged_operation(&op_id).is_some());
        // Already waiting in the earlier segment, so not staged twice.
        batcher.stage_file(
            vec![0x10; 20],
            "good.txt".to_string(),
            Bytes::from_static(b"good"),
        );
        assert_eq!(batcher.staged_file_count(), 1);

        let root = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
        batcher.flush_and_publish(vec![root], op_id).await.unwrap();
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.write_op_calls.load(Ordering::SeqCst), 0);
        assert!(batcher.get_staged_file(&BAD_FILE_ID).is_some());
        assert!(batcher.get_staged_file(&[0x10; 20]).is_none());
        assert!(!batcher.has_staged_operations_to_flush());
    }

    /// A failed segment goes back in front of what was staged after it, still on its own.
    #[tokio::test]
    async fn failed_segment_keeps_its_place_and_its_operation_apart() {
        let server = server_rejecting_bad_file();
        server.fail_next_batch_write.store(true, Ordering::SeqCst);
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let first = stage_operation_with_objects(&batcher, 0x10);
        let second = stage_operation_with_objects(&batcher, 0x20);
        stage_bad_file(&batcher);
        batcher
            .flush_objects()
            .await
            .expect_err("the injected failure must surface");
        assert_eq!(batcher.state.lock().unwrap().earlier.len(), 3);

        let err = batcher.flush_objects().await.unwrap_err();
        assert!(err.to_string().contains("injected rejection of one file"));
        assert_eq!(*server.written_ops.lock().unwrap(), vec![first, second]);
        assert!(!batcher.has_pending_writes());
    }

    /// A flush that is cancelled or runs out of time while an earlier segment is being sent
    /// loses nothing and keeps the segments apart.
    #[tokio::test]
    async fn interrupted_flush_of_an_earlier_segment_restores_it() {
        for best_effort in [true, false] {
            let server = server_rejecting_bad_file();
            server.stall_next_batch_write.store(true, Ordering::SeqCst);
            let url = spawn_counting_server(server.clone()).await;
            let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

            let first = stage_operation_with_objects(&batcher, 0x10);
            let second = stage_operation_with_objects(&batcher, 0x20);
            stage_bad_file(&batcher);
            let timeout = Duration::from_millis(200);
            if best_effort {
                let err = batcher.flush_all_with_timeout(timeout).await.unwrap_err();
                assert!(err.to_string().contains("timed out"));
            } else {
                let stalled = Arc::clone(&server.batch_write_stalled);
                let task = tokio::spawn({
                    let batcher = Arc::clone(&batcher);
                    async move { batcher.flush_all().await }
                });
                stalled.notified().await;
                task.abort();
                task.await.unwrap_err();
                // The flush runs on the shared runtime and stops shortly after its caller.
                tokio::time::timeout(Duration::from_secs(5), async {
                    while batcher.has_in_flight_writes() || !batcher.is_flush_lock_free() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .unwrap();
            }
            assert!(!batcher.has_in_flight_writes());
            assert_eq!(batcher.state.lock().unwrap().earlier.len(), 3);
            assert!(batcher.get_staged_file(&BAD_FILE_ID).is_some());

            batcher.flush_all().await.unwrap_err();
            assert_eq!(*server.written_ops.lock().unwrap(), vec![first, second]);
            assert!(!batcher.has_pending_writes());
        }
    }

    /// Objects waiting in earlier segments count towards the flush thresholds.
    #[tokio::test]
    async fn earlier_segments_count_towards_the_flush_thresholds() {
        let batcher = WriteBatcher::new("http://127.0.0.1:1", "proj-1", "repo-1");
        stage_operation_with_objects(&batcher, 0x10);
        let segment_bytes = batcher.state.lock().unwrap().staged_total_bytes;
        let batcher = batcher.with_max_batch_total_bytes(segment_bytes + 1);
        assert!(!batcher.would_exceed_total_bytes(1));
        assert_eq!(
            batcher.stage_file(vec![0x50; 20], "a".to_string(), Bytes::from_static(b"a")),
            FlushKind::Objects
        );
        let mut state = batcher.state.lock().unwrap();
        assert_eq!(state.earlier.len(), 1);
        assert_eq!(state.earlier[0].segment_bytes, segment_bytes);
        assert_eq!(state.earlier[0].estimate_total_bytes(), segment_bytes);
        assert_eq!(state.unsent_objects(), 4);
        // A segment that goes back after a failed flush counts again.
        let last = state.last_seq;
        state.begin_flush_segment(last).unwrap();
        assert_eq!(state.unsent_objects(), 1);
        state.restore_in_flight();
        assert_eq!(state.earlier[0].segment_bytes, segment_bytes);
    }

    /// A rejected segment takes what depends on it along, so the batcher isn't stuck with it.
    /// Unrelated operations staged later, as by another thread, still reach the server.
    #[tokio::test]
    async fn rejected_segment_drops_only_what_depends_on_it() {
        let server = server_rejecting_bad_file();
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        stage_bad_file(&batcher);
        let rejected = stage_operation_with_objects(&batcher, 0x10);
        let unrelated = stage_operation_with_objects(&batcher, 0x20);
        // On top of the rejected commit, with a tree that isn't rejected.
        let mut child = make_test_commit(vec![0x42; 20], vec![0x21; 20]);
        child.parent_commit_ids = vec![vec![0x12; 20]];
        batcher.stage_commit(vec![0x42; 20], child);
        let (view_id, view, child_op_id, child_op) = make_test_view_and_op(vec![0x42; 20], "child");
        batcher.stage_view(view_id, view);
        batcher.stage_operation(child_op_id.clone(), child_op);
        // On top of the rejected operation, with a view that isn't rejected.
        let (view_id, view, _, mut op) = make_test_view_and_op(vec![0x22; 20], "on rejected");
        op.parents = vec![rejected.clone()];
        let on_rejected = crate::op_store::hash_operation(&op).unwrap();
        batcher.stage_view(view_id, view);
        batcher.stage_operation(on_rejected.clone(), op);
        // With the rejected commit only among its predecessors.
        let (view_id, view, _, mut op) = make_test_view_and_op(vec![0x22; 20], "rewrite");
        op.commit_predecessors = vec![CommitPredecessors {
            commit_id: vec![0x22; 20],
            predecessor_ids: vec![vec![0x12; 20]],
        }];
        let rewrite = crate::op_store::hash_operation(&op).unwrap();
        batcher.stage_view(view_id, view);
        batcher.stage_operation(rewrite.clone(), op);
        let last = stage_operation_with_objects(&batcher, 0x30);

        // One flush sends the rest too: at exit there is no second one.
        let err = batcher.flush_all().await.unwrap_err();
        assert!(err.to_string().contains("injected rejection of one file"));
        for dropped in [&rejected, &child_op_id, &on_rejected, &rewrite] {
            assert!(batcher.get_staged_operation(dropped).is_none());
        }
        assert!(batcher.get_staged_commit(&[0x42; 20]).is_none());
        assert_eq!(*server.written_ops.lock().unwrap(), vec![unrelated, last]);
        assert!(!batcher.has_pending_writes());
    }

    /// Publishing an operation that another flush already sent doesn't send, or fail on, what
    /// other threads have staged since.
    #[tokio::test]
    async fn publish_of_a_sent_operation_sends_nothing_else() {
        let server = server_rejecting_bad_file();
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let op_id = stage_operation_with_objects(&batcher, 0x10);
        batcher.flush_all().await.unwrap();
        stage_bad_file(&batcher);
        let other = stage_operation_with_objects(&batcher, 0x20);
        stage_operation_with_objects(&batcher, 0x30);

        let root = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
        batcher
            .flush_and_publish(vec![root], op_id.clone())
            .await
            .unwrap();
        assert_eq!(server.update_op_heads_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 1);
        assert_eq!(*server.written_ops.lock().unwrap(), vec![op_id]);
        assert!(batcher.get_staged_file(&BAD_FILE_ID).is_some());
        assert!(batcher.get_staged_operation(&other).is_some());
        assert!(batcher.state.lock().unwrap().sent_operations.is_empty());
    }

    /// A server that stops answering doesn't keep `jj` from exiting, and the error names what may
    /// be lost.
    #[tokio::test]
    async fn exit_flush_gives_up_on_a_stalled_server_and_names_the_operations() {
        let server = server_rejecting_bad_file();
        server.stall_next_batch_write.store(true, Ordering::SeqCst);
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let first = stage_operation_with_objects(&batcher, 0x10);
        let second = stage_operation_with_objects(&batcher, 0x20);
        let flush = batcher.flush_at_exit(Duration::from_millis(200));
        let err = tokio::time::timeout(Duration::from_secs(30), flush)
            .await
            .expect("the flush must give up by itself")
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            format!(
                "the server didn't answer for 200ms; these operations may not be on the \
                 server: {}, {}",
                hex::encode(first),
                hex::encode(second)
            )
        );
    }

    /// The limit is on a stall: a slow server that keeps answering gets all the time it needs,
    /// also within one segment.
    #[tokio::test]
    async fn exit_flush_waits_for_a_slow_server_that_keeps_answering() {
        let server = CountingMockServer {
            support_publish_op: true,
            write_commit_delay: Duration::from_millis(1200),
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        for tag in [0x10, 0x20] {
            let commit = make_test_commit(vec![tag; 20], vec![0x01; 20]);
            batcher.stage_commit(vec![tag; 20], commit);
        }
        let (view_id, view, op_id, op) = make_test_view_and_op(vec![0x20; 20], "slow");
        batcher.stage_view(view_id, view);
        batcher.stage_operation(op_id.clone(), op);
        let start = std::time::Instant::now();
        let limit = Duration::from_secs(2);
        batcher.flush_at_exit(limit).await.unwrap();
        assert!(start.elapsed() > limit);
        assert_eq!(*server.written_ops.lock().unwrap(), vec![op_id]);
    }

    /// Waiting for another flush isn't reported as a silent server.
    #[tokio::test]
    async fn exit_flush_gives_up_waiting_for_another_flush() {
        let batcher = Arc::new(WriteBatcher::new("http://127.0.0.1:1", "proj-1", "repo-1"));
        let op_id = stage_operation_with_objects(&batcher, 0x10);
        let _other_flush = batcher.flush_lock.lock().await;
        let err = batcher
            .flush_at_exit(Duration::from_millis(50))
            .await
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            format!(
                "another flush didn't finish within 50ms; these operations may not be on the \
                 server: {}",
                hex::encode(op_id)
            )
        );
    }

    /// Every reason is reported, not only the first.
    #[tokio::test]
    async fn exit_flush_reports_each_segments_error() {
        let server = server_rejecting_bad_file();
        server.stall_next_batch_write.store(true, Ordering::SeqCst);
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        stage_bad_file(&batcher);
        let rejected = stage_operation_with_objects(&batcher, 0x10);
        let stalled = stage_operation_with_objects(&batcher, 0x20);
        let flush = tokio::spawn({
            let batcher = Arc::clone(&batcher);
            async move {
                batcher
                    .flush_at_exit(Duration::from_secs(1))
                    .await
                    .map_err(|e| e.to_string())
            }
        });
        // Let the first request through to its rejection, and hang on the second.
        server.batch_write_stalled.notified().await;
        server.stall_next_batch_write.store(true, Ordering::SeqCst);
        server.resume_stalled.notify_one();
        assert_eq!(
            flush.await.unwrap().unwrap_err(),
            format!(
                "injected rejection of one file (InvalidArgument); the server didn't answer for \
                 1s; these operations may not be on the server: {}, {}",
                hex::encode(rejected),
                hex::encode(stalled)
            )
        );
    }

    /// Trees staged later are dropped too if they refer to a rejected file or symlink, directly or
    /// through a subtree.
    #[test]
    fn rejected_file_or_symlink_drops_later_trees_that_refer_to_it() {
        let tree = |id: u8, value: tree_value::Value| StagedTree {
            tree_id: vec![id; 20],
            path: String::new(),
            entries: vec![TreeEntry {
                name: "entry".to_string(),
                value: Some(TreeValue { value: Some(value) }),
                ..Default::default()
            }],
        };
        let file = |id: u8| {
            tree_value::Value::File(File {
                id: vec![id; 20],
                ..Default::default()
            })
        };
        let trees = [
            tree(0x10, file(0x01)),
            tree(0x11, tree_value::Value::TreeId(vec![0x10; 20])),
            tree(0x12, tree_value::Value::TreeId(vec![0x11; 20])),
            tree(0x13, tree_value::Value::SymlinkId(vec![0x02; 20])),
            tree(0x14, file(0x03)),
        ];
        let mut batch = InFlightBatch::default();
        for tree in trees {
            batch
                .trees_by_id
                .insert(tree.tree_id.clone(), tree.entries.clone());
            batch.trees.push(tree);
        }
        let mut rejected = RejectedIds::default();
        rejected.files.set(&[0x01; 20], true);
        rejected.symlinks.set(&[0x02; 20], true);

        batch.drop_dependents(&mut rejected);
        let kept: Vec<&[u8]> = batch.trees.iter().map(|t| t.tree_id.as_slice()).collect();
        assert_eq!(kept, [[0x14; 20].as_slice()]);
        assert_eq!(batch.trees_by_id.len(), 1);
    }

    /// A lost connection is reported with its cause, whether it is new or from the pool.
    #[test]
    fn describe_error_includes_the_causes_of_a_status() {
        let cause = std::io::Error::other("connection refused");
        let mut status = Status::unavailable("tcp connect error");
        status.set_source(Arc::new(cause));
        assert_eq!(
            describe_error(&status),
            "tcp connect error (Unavailable): connection refused"
        );
        assert_eq!(
            describe_error(&Status::invalid_argument("bad")),
            "bad (InvalidArgument)"
        );
    }

    /// The error names only what didn't reach the server.
    #[tokio::test]
    async fn exit_flush_error_names_only_unsaved_operations() {
        let server = server_rejecting_bad_file();
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let saved_before = stage_operation_with_objects(&batcher, 0x10);
        stage_bad_file(&batcher);
        let lost = stage_operation_with_objects(&batcher, 0x20);
        let saved_after = stage_operation_with_objects(&batcher, 0x30);
        let err = batcher
            .flush_at_exit(Duration::from_secs(30))
            .await
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            format!(
                "injected rejection of one file (InvalidArgument); these operations may not be \
                 on the server: {}",
                hex::encode(lost)
            )
        );
        assert_eq!(
            *server.written_ops.lock().unwrap(),
            vec![saved_before, saved_after]
        );

        // Objects that no operation needs have nothing to name.
        stage_bad_file(&batcher);
        let err = batcher
            .flush_at_exit(Duration::from_secs(30))
            .await
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "injected rejection of one file (InvalidArgument)"
        );
    }

    /// A refusal that isn't about the content, such as of access, doesn't cost the segments that
    /// weren't sent yet.
    #[tokio::test]
    async fn denied_access_leaves_later_segments_staged() {
        let server = server_rejecting_bad_file();
        *server.next_batch_write_error_code.lock().unwrap() = Some(tonic::Code::PermissionDenied);
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        stage_operation_with_objects(&batcher, 0x10);
        let second = stage_operation_with_objects(&batcher, 0x20);
        let third = stage_operation_with_objects(&batcher, 0x30);
        batcher.flush_all().await.unwrap_err();
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 1);
        assert!(batcher.has_staged_operations_to_flush());
        batcher.flush_all().await.unwrap();
        assert_eq!(*server.written_ops.lock().unwrap(), vec![second, third]);
    }

    /// Objects that reached the server don't count as rejected when a later step of the same
    /// flush is.
    #[test]
    fn rejected_view_or_operation_keeps_dependents_of_sent_objects() {
        for view_sent in [false, true] {
            let batcher = WriteBatcher::new("http://127.0.0.1:1", "proj-1", "repo-1");
            let rejected = stage_operation_with_objects(&batcher, 0x10);
            let mut state = batcher.state.lock().unwrap();
            let last = state.seal_all();
            let (_, views, _) = state.begin_flush_segment(last).unwrap();
            state.in_flight_objects_sent();
            if view_sent {
                state.in_flight_view_sent(&views[0].0);
            }
            // Another thread builds on the commit that was just sent.
            drop(state);
            let mut child = make_test_commit(vec![0x42; 20], vec![0x11; 20]);
            child.parent_commit_ids = vec![vec![0x12; 20]];
            batcher.stage_commit(vec![0x42; 20], child);
            let (view_id, view, op_id, op) = make_test_view_and_op(vec![0x42; 20], "child");
            batcher.stage_view(view_id, view);
            batcher.stage_operation(op_id.clone(), op);

            batcher
                .state
                .lock()
                .unwrap()
                .drop_in_flight_and_dependents("rejected".to_string());
            assert!(batcher.get_staged_operation(&rejected).is_none());
            assert!(batcher.get_staged_operation(&op_id).is_some());
            assert!(batcher.get_staged_commit(&[0x42; 20]).is_some());
        }
    }

    /// A batch that goes back after a failed flush stays apart from an operation staged
    /// meanwhile, so its later rejection can't take the operation with it.
    #[tokio::test]
    async fn restored_batch_stays_apart_from_an_operation_staged_meanwhile() {
        let server = server_rejecting_bad_file();
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        stage_bad_file(&batcher);
        {
            let mut state = batcher.state.lock().unwrap();
            let last = state.seal_all();
            state.begin_flush_segment(last).unwrap();
        }
        let op_id = stage_operation_with_objects(&batcher, 0x10);
        batcher.state.lock().unwrap().restore_in_flight();

        batcher.flush_all().await.unwrap_err();
        assert_eq!(*server.written_ops.lock().unwrap(), vec![op_id]);
        assert!(!batcher.has_pending_writes());
    }

    /// Objects staged again while they are being sent aren't uploaded a second time.
    #[tokio::test]
    async fn objects_staged_again_during_a_flush_are_sent_once() {
        let server = server_rejecting_bad_file();
        server.stall_next_batch_write.store(true, Ordering::SeqCst);
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        stage_operation_with_objects(&batcher, 0x10);
        let task = tokio::spawn({
            let batcher = Arc::clone(&batcher);
            async move { batcher.flush_all().await }
        });
        server.batch_write_stalled.notified().await;
        stage_operation_with_objects(&batcher, 0x10);
        // A later operation on the same commit.
        let (view_id, view, op_id, op) = make_test_view_and_op(vec![0x12; 20], "later");
        batcher.stage_view(view_id, view);
        batcher.stage_operation(op_id.clone(), op);
        server.resume_stalled.notify_one();
        task.await.unwrap().unwrap();

        let unsent = batcher.with_state(|state| (state.unsent_objects(), state.unsent_bytes()));
        assert_eq!(unsent, (0, 0));
        batcher.flush_all().await.unwrap();
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 1);
        assert!(server.written_ops.lock().unwrap().contains(&op_id));
    }

    /// The same for copies in an earlier segment.
    #[tokio::test]
    async fn objects_staged_again_in_a_segment_during_a_flush_are_sent_once() {
        let server = server_rejecting_bad_file();
        server.stall_next_batch_write.store(true, Ordering::SeqCst);
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        stage_operation_with_objects(&batcher, 0x10);
        let task = tokio::spawn({
            let batcher = Arc::clone(&batcher);
            async move { batcher.flush_all().await }
        });
        server.batch_write_stalled.notified().await;
        stage_operation_with_objects(&batcher, 0x10);
        batcher.with_state(BatchState::seal_all);
        let sealed: Vec<usize> = batcher.with_state(|state| {
            let segments = state.earlier.iter();
            segments.map(InFlightBatch::total_objects).collect()
        });
        assert_eq!(sealed, [3]);
        server.resume_stalled.notify_one();
        task.await.unwrap().unwrap();

        let unsent = batcher.with_state(|state| (state.unsent_objects(), state.unsent_bytes()));
        assert_eq!(unsent, (0, 0));
        batcher.flush_all().await.unwrap();
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 1);
    }

    /// The same for a copy that isn't in a segment yet, when the flush publishes an operation.
    #[tokio::test]
    async fn file_staged_again_during_a_publish_is_sent_once() {
        let server = server_rejecting_bad_file();
        server.stall_next_batch_write.store(true, Ordering::SeqCst);
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let op_id = stage_operation_with_objects(&batcher, 0x10);
        let task = tokio::spawn({
            let batcher = Arc::clone(&batcher);
            async move {
                let root = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
                batcher.flush_and_publish(vec![root], op_id).await
            }
        });
        server.batch_write_stalled.notified().await;
        let content = Bytes::from_static(b"good");
        batcher.stage_file(vec![0x10; 20], "good.txt".to_string(), content);
        assert_eq!(batcher.staged_file_count(), 1);
        server.resume_stalled.notify_one();
        task.await.unwrap().unwrap();

        assert!(!batcher.has_pending_writes());
        let unsent = batcher.with_state(|state| (state.unsent_objects(), state.unsent_bytes()));
        assert_eq!(unsent, (0, 0));
    }

    /// The second copy is still sent if the server rejects the batch that has the first one.
    #[tokio::test]
    async fn object_staged_again_during_a_rejected_flush_is_sent() {
        let server = server_rejecting_bad_file();
        server.stall_next_batch_write.store(true, Ordering::SeqCst);
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        stage_bad_file(&batcher);
        stage_operation_with_objects(&batcher, 0x10);
        let task = tokio::spawn({
            let batcher = Arc::clone(&batcher);
            async move { batcher.flush_all().await }
        });
        server.batch_write_stalled.notified().await;
        let op_id = stage_operation_with_objects(&batcher, 0x10);
        server.resume_stalled.notify_one();
        task.await.unwrap().unwrap_err();

        batcher.flush_all().await.unwrap();
        assert!(
            server
                .stored_files
                .lock()
                .unwrap()
                .contains(&vec![0x10; 20])
        );
        assert!(server.written_ops.lock().unwrap().contains(&op_id));
    }

    /// What other threads stage while a flush runs waits for a flush of its own.
    #[tokio::test]
    async fn flush_sends_only_what_was_staged_when_it_started() {
        for flush in ["files", "objects", "all", "operation", "publish"] {
            let server = server_rejecting_bad_file();
            server.stall_next_batch_write.store(true, Ordering::SeqCst);
            let url = spawn_counting_server(server.clone()).await;
            let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

            stage_operation_with_objects(&batcher, 0x10);
            let last = stage_operation_with_objects(&batcher, 0x20);
            let sends_everything = !["operation", "publish"].contains(&flush);
            if sends_everything {
                let own_file = Bytes::from_static(b"own");
                batcher.stage_file(vec![0x50; 20], "own.txt".to_string(), own_file);
            }
            let task = tokio::spawn({
                let batcher = Arc::clone(&batcher);
                async move {
                    match flush {
                        "files" => batcher.flush_files().await,
                        "objects" => batcher.flush_objects().await,
                        "all" => batcher.flush_all().await,
                        "operation" => batcher.flush_operation(last).await,
                        _ => {
                            let root = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
                            batcher.flush_and_publish(vec![root], last).await
                        }
                    }
                }
            });
            server.batch_write_stalled.notified().await;
            let later = stage_operation_with_objects(&batcher, 0x30);
            stage_bad_file(&batcher);
            let latest = stage_operation_with_objects(&batcher, 0x40);
            server.resume_stalled.notify_one();
            task.await
                .unwrap()
                .unwrap_or_else(|err| panic!("{flush}: {err}"));

            let stored_files = server.stored_files.lock().unwrap().clone();
            assert_eq!(
                stored_files.contains(&vec![0x50; 20]),
                sends_everything,
                "{flush}"
            );
            for later_file in [0x30, 0x40, 0xee] {
                assert!(!stored_files.contains(&vec![later_file; 20]), "{flush}");
            }
            for op_id in [&later, &latest] {
                assert!(batcher.get_staged_operation(op_id).is_some(), "{flush}");
            }
        }
    }

    /// Only the last `MAX_REJECTIONS` rejections are remembered.
    #[test]
    fn the_oldest_rejection_is_forgotten() {
        let batcher = WriteBatcher::new("http://127.0.0.1:1", "proj-1", "repo-1");
        let last = u8::try_from(MAX_REJECTIONS).unwrap();
        for i in 0..=last {
            batcher.with_state(|state| {
                let commit = make_test_commit(vec![i; 20], vec![0x03; 20]);
                state.in_flight.commits_by_id.insert(vec![i; 20], commit);
                state.drop_in_flight_and_dependents(format!("rejection {i}"));
            });
        }
        let explain = |id: u8| {
            let mut source = None;
            batcher.explain_not_found(ObjectKind::Commit, &[id; 20], &mut source);
            source.map(|err| err.to_string())
        };
        assert_eq!(explain(0), None);
        assert!(explain(1).unwrap().ends_with("rejection 1"));
        assert!(
            explain(last)
                .unwrap()
                .ends_with(&format!("rejection {last}"))
        );
    }

    /// A `ReadFile` that finds out only while it streams that the file is missing says why, too.
    #[tokio::test]
    async fn file_read_that_fails_in_its_stream_reports_the_rejection() {
        use futures::AsyncReadExt as _;

        let server = CountingMockServer {
            read_file_fails_in_stream: true,
            ..server_rejecting_bad_file()
        };
        let url = spawn_counting_server(server).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));
        let backend = JjServerBackend::from_config(JjServerConfig {
            server_url: url,
            repo_id: "repo-1".to_string(),
            project_id: Some("proj-1".to_string()),
        })
        .with_write_batcher(Arc::clone(&batcher));
        stage_bad_file(&batcher);
        batcher.flush_all().await.unwrap_err();

        let path = RepoPath::from_internal_string("bad.txt").unwrap();
        let file_id = FileId::new(BAD_FILE_ID.to_vec());
        let err: Box<dyn std::error::Error> = match backend.read_file(path, &file_id).await {
            Ok(mut reader) => {
                let mut content = Vec::new();
                reader.read_to_end(&mut content).await.unwrap_err().into()
            }
            Err(err) => err.into(),
        };
        let mut text = err.to_string();
        let mut current = err.source();
        while let Some(err) = current {
            text.push_str(&format!(": {err}"));
            current = err.source();
        }
        assert!(text.contains("injected rejection of one file"), "{text}");
    }

    /// Reading what the server rejected, or what was dropped with it, says why it is missing.
    #[tokio::test]
    async fn reads_of_rejected_writes_report_the_rejection() {
        let server = server_rejecting_bad_file();
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));
        let backend = JjServerBackend::from_config(JjServerConfig {
            server_url: url.clone(),
            repo_id: "repo-1".to_string(),
            project_id: Some("proj-1".to_string()),
        })
        .with_write_batcher(Arc::clone(&batcher));
        let op_store = JjServerOpStore::new("repo-1".to_string(), url.clone())
            .with_write_batcher(Arc::clone(&batcher));

        stage_bad_file(&batcher);
        batcher.stage_symlink(vec![0x15; 20], "link".to_string(), "target".to_string());
        let op_id = stage_operation_with_objects(&batcher, 0x10);
        let view_id = batcher.get_staged_operation(&op_id).unwrap().view_id;
        // In a segment of its own, so it is dropped because it depends on the rejected batch.
        let mut child = make_test_commit(vec![0x42; 20], vec![0x21; 20]);
        child.parent_commit_ids = vec![vec![0x12; 20]];
        batcher.stage_commit(vec![0x42; 20], child);
        batcher.flush_all().await.unwrap_err();

        let path = RepoPath::from_internal_string("path").unwrap();
        let read_commit = async |id: u8| {
            backend
                .read_commit(&CommitId::new(vec![id; 20]))
                .await
                .unwrap_err()
        };
        let errors: Vec<(&str, Box<dyn std::error::Error>)> = vec![
            ("commit", read_commit(0x12).await.into()),
            ("child commit", read_commit(0x42).await.into()),
            (
                "tree",
                backend
                    .read_tree(path, &TreeId::new(vec![0x11; 20]))
                    .await
                    .unwrap_err()
                    .into(),
            ),
            (
                "file",
                backend
                    .read_file(path, &FileId::new(vec![0x10; 20]))
                    .await
                    .err()
                    .unwrap()
                    .into(),
            ),
            (
                "symlink",
                backend
                    .read_symlink(path, &SymlinkId::new(vec![0x15; 20]))
                    .await
                    .unwrap_err()
                    .into(),
            ),
            (
                "view",
                op_store
                    .read_view(&ViewId::new(view_id))
                    .await
                    .unwrap_err()
                    .into(),
            ),
            (
                "operation",
                op_store
                    .read_operation(&OperationId::new(op_id))
                    .await
                    .unwrap_err()
                    .into(),
            ),
        ];
        for (kind, err) in errors {
            assert!(err.to_string().contains("not found"), "{kind}: {err}");
            let cause = err.source().unwrap().to_string();
            assert!(
                cause.contains("injected rejection of one file"),
                "{kind}: {cause}"
            );
            assert!(crate::util::is_grpc_not_found(err.as_ref()), "{kind}");
        }

        // A rejection that drops nothing doesn't push this one out.
        for _ in 0..MAX_REJECTIONS {
            batcher.with_state(|state| state.drop_in_flight_and_dependents("other".to_string()));
        }
        let cause = read_commit(0x12).await.source().unwrap().to_string();
        assert!(cause.contains("injected rejection of one file"), "{cause}");

        // Anything else that is missing is only missing.
        let cause = read_commit(0x77).await.source().unwrap().to_string();
        assert!(!cause.contains("rejected"), "{cause}");
    }

    #[test]
    fn drop_in_flight_and_dependents_clears_only_dependent_layers_and_recomputes_bytes() {
        let populate_all = |state: &mut BatchState| {
            let file_content = Bytes::from_static(b"hello");
            state
                .files_by_id
                .insert(vec![0x01; 20], file_content.clone());
            state.files.push(StagedFile {
                file_id: vec![0x01; 20],
                path: "f.txt".to_string(),
                content: file_content,
            });
            state
                .symlinks_by_id
                .insert(vec![0x02; 20], "tgt".to_string());
            state.symlinks.push(StagedSymlink {
                symlink_id: vec![0x02; 20],
                path: "s".to_string(),
                target: "tgt".to_string(),
            });
            state.trees_by_id.insert(vec![0x03; 20], Vec::new());
            state.trees.push(StagedTree {
                tree_id: vec![0x03; 20],
                path: "sub".to_string(),
                entries: Vec::new(),
            });
            let c = make_test_commit(vec![0x04; 20], vec![0x03; 20]);
            state.commits_by_id.insert(vec![0x04; 20], c.clone());
            state.commits.push(c);
            let (vid, view, oid, op) = make_test_view_and_op(vec![0x04; 20], "op");
            state.views_by_id.insert(vid.clone(), view.clone());
            state.views.push((vid, view));
            state.operations_by_id.insert(oid.clone(), op.clone());
            state.operations.push((oid, op));
            state.recompute_bytes();
        };

        // Case 1: in-flight file dropped -> clears the tree with it and all above; keeps files + symlinks.
        let mut state = BatchState::default();
        populate_all(&mut state);
        state.trees[0].entries = vec![TreeEntry {
            name: "bad.txt".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: vec![0x10; 20],
                    ..Default::default()
                })),
            }),
            ..Default::default()
        }];
        state
            .in_flight
            .files_by_id
            .insert(vec![0x10; 20], Bytes::from_static(b"bad"));
        state.drop_in_flight_and_dependents("rejected".to_string());
        assert_eq!(state.files.len(), 1);
        assert_eq!(state.symlinks.len(), 1);
        assert!(state.trees.is_empty());
        assert!(state.commits.is_empty());
        assert!(state.views.is_empty());
        assert!(state.operations.is_empty());
        assert_eq!(state.staged_file_bytes, 5);
        assert_eq!(
            state.staged_total_bytes,
            estimate_file_bytes("f.txt", b"hello") + estimate_symlink_bytes("s", "tgt")
        );

        // Case 2: in-flight parent commit dropped -> clears commits, views, operations; keeps files, symlinks, trees.
        let mut state = BatchState::default();
        populate_all(&mut state);
        state.commits[0].parent_commit_ids = vec![vec![0x20; 20]];
        state.in_flight.commits_by_id.insert(
            vec![0x20; 20],
            make_test_commit(vec![0x20; 20], vec![0x03; 20]),
        );
        state.drop_in_flight_and_dependents("rejected".to_string());
        assert_eq!(state.files.len(), 1);
        assert_eq!(state.symlinks.len(), 1);
        assert_eq!(state.trees.len(), 1);
        assert!(state.commits.is_empty());
        assert!(state.views.is_empty());
        assert!(state.operations.is_empty());
        assert_eq!(state.staged_file_bytes, 5);
        assert_eq!(
            state.staged_total_bytes,
            estimate_file_bytes("f.txt", b"hello")
                + estimate_symlink_bytes("s", "tgt")
                + estimate_tree_bytes("sub", &[])
        );

        // Case 3: in-flight parent operation dropped -> clears operations; keeps all else.
        let mut state = BatchState::default();
        populate_all(&mut state);
        let (_, _, parent_id, parent) = make_test_view_and_op(vec![0x05; 20], "parent");
        state.operations[0].1.parents = vec![parent_id.clone()];
        state.in_flight.operations_by_id.insert(parent_id, parent);
        state.drop_in_flight_and_dependents("rejected".to_string());
        assert_eq!(state.files.len(), 1);
        assert_eq!(state.symlinks.len(), 1);
        assert_eq!(state.trees.len(), 1);
        assert_eq!(state.commits.len(), 1);
        assert_eq!(state.views.len(), 1);
        assert!(state.operations.is_empty());

        // Case 4: nothing depends on what was dropped -> keeps everything.
        let mut state = BatchState::default();
        populate_all(&mut state);
        state.in_flight = {
            let mut other = BatchState::default();
            other.files_by_id.insert(vec![0x10; 20], Bytes::new());
            other.trees_by_id.insert(vec![0x11; 20], Vec::new());
            other.take_staged()
        };
        state.drop_in_flight_and_dependents("rejected".to_string());
        assert_eq!(state.total_objects(), 4);
        assert_eq!(state.views.len(), 1);
        assert_eq!(state.operations.len(), 1);
        assert_eq!(state.operations_by_id.len(), 1);
    }

    #[tokio::test]
    async fn write_batcher_rejects_mismatched_or_truncated_batch_write_response_ids() {
        let corrupt_file = Arc::new(AtomicBool::new(true));
        let truncate_trees = Arc::new(AtomicBool::new(false));
        let corrupt_commit = Arc::new(AtomicBool::new(false));
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            corrupt_batch_write_file_id: Arc::clone(&corrupt_file),
            truncate_batch_write_tree_ids: Arc::clone(&truncate_trees),
            corrupt_batch_write_commit_id: Arc::clone(&corrupt_commit),
            ..Default::default()
        };
        let url = spawn_counting_server(server).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        batcher.stage_file(
            vec![0xaa; 20],
            "a.txt".to_string(),
            Bytes::from_static(b"data"),
        );
        batcher.stage_tree(vec![0xbb; 20], String::new(), Vec::new());
        batcher.stage_commit(
            vec![0xcc; 20],
            make_test_commit(vec![0xcc; 20], vec![0xbb; 20]),
        );

        let err = batcher
            .flush_objects()
            .await
            .expect_err("corrupted BatchWrite file_id must fail");
        assert!(err.to_string().contains("did not match locally computed"));

        corrupt_file.store(false, Ordering::SeqCst);
        truncate_trees.store(true, Ordering::SeqCst);
        let err = batcher
            .flush_objects()
            .await
            .expect_err("truncated BatchWrite tree_ids must fail");
        assert!(err.to_string().contains("returned 0 tree_ids for 1 items"));

        truncate_trees.store(false, Ordering::SeqCst);
        corrupt_commit.store(true, Ordering::SeqCst);
        let err = batcher
            .flush_objects()
            .await
            .expect_err("corrupted BatchWrite commit_id must fail");
        assert!(err.to_string().contains("did not match locally computed"));

        corrupt_commit.store(false, Ordering::SeqCst);
        batcher
            .flush_objects()
            .await
            .expect("matching BatchWrite IDs must succeed");
        assert!(!batcher.has_pending_writes());
    }

    #[tokio::test]
    async fn write_batcher_does_not_flush_an_operation_at_exit_after_its_publish_failed() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            fail_next_batch_write: Arc::new(AtomicBool::new(true)),
            ..Default::default()
        };
        let url = spawn_counting_server(server).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        batcher.stage_file(
            vec![0xaa; 20],
            "a.txt".to_string(),
            Bytes::from_static(b"data"),
        );
        assert!(
            !batcher.has_staged_operations_to_flush(),
            "staged files alone without an operation should not trigger non-zero exit flush"
        );

        let (view_id, view, op_id, op) =
            make_test_view_and_op(jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(), "unpub op");
        batcher.stage_view(view_id, view);
        batcher.stage_operation(op_id.clone(), op);
        assert!(batcher.has_staged_operations_to_flush());

        let root = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
        let err = batcher
            .flush_and_publish(vec![root], op_id)
            .await
            .expect_err("injected transient failure must surface");
        assert!(err.to_string().contains("injected transient failure"));
        assert!(batcher.has_pending_writes());
        assert!(
            !batcher.has_staged_operations_to_flush(),
            "an operation whose publish was reported as failed must not be flushed on non-zero exit"
        );

        // An explicit retry drains pending writes and forgets the failure.
        batcher.flush_all().await.unwrap();
        assert!(batcher.state.lock().unwrap().failed_publishes.is_empty());
        assert!(!batcher.has_pending_writes());
        assert!(!batcher.has_staged_operations_to_flush());

        // Staging a fresh operation makes it eligible again.
        let (v2_id, v2, op2_id, op2) = make_test_view_and_op(
            jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
            "unpub op 2",
        );
        batcher.stage_view(v2_id, v2);
        batcher.stage_operation(op2_id, op2);
        assert!(batcher.has_staged_operations_to_flush());
    }

    #[tokio::test]
    async fn write_batcher_best_effort_timeout_flush_restores_on_permanent_rejection_and_timeout() {
        let reject_batch = Arc::new(AtomicBool::new(true));
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            reject_batch_write_permanently: Arc::clone(&reject_batch),
            ..Default::default()
        };
        let url = spawn_counting_server(server).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let file_id = vec![0xaa; 20];
        let (view_id, view, op_id, op) =
            make_test_view_and_op(jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(), "unpub op");
        batcher.stage_file(
            file_id.clone(),
            "bad.txt".to_string(),
            Bytes::from_static(b"data"),
        );
        batcher.stage_view(view_id, view);
        batcher.stage_operation(op_id.clone(), op);

        // Best-effort `flush_all_with_timeout` must NOT drop staged writes or suppress
        // `has_staged_operations_to_flush()` even on permanent rejection, so an authoritative
        // flush at publish or CLI exit still surfaces the error.
        let err = batcher
            .flush_all_with_timeout(Duration::from_secs(5))
            .await
            .expect_err("permanent rejection must surface from best-effort flush");
        assert!(err.to_string().contains("injected permanent rejection"));
        assert!(batcher.has_pending_writes());
        assert!(!batcher.has_in_flight_writes());
        assert_eq!(batcher.staged_file_count(), 1);
        assert!(batcher.get_staged_file(&file_id).is_some());
        assert!(batcher.get_staged_operation(&op_id).is_some());
        assert!(batcher.has_staged_operations_to_flush());

        // Authoritative `flush_all()` surfaces the same rejection and then drops the poisoned
        // batch so a long-lived caller is not stuck retrying it.
        let err = batcher
            .flush_all()
            .await
            .expect_err("authoritative flush must surface the restored rejection");
        assert!(err.to_string().contains("injected permanent rejection"));
        assert!(!batcher.has_pending_writes());
        assert!(!batcher.has_staged_operations_to_flush());

        // Best-effort timeout against a stalled endpoint must restore staged ops and keep
        // `has_staged_operations_to_flush()` true so CLI exit still attempts to persist them.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stalled_url = format!("http://{addr}");
        let stall_task = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
                std::future::pending::<()>().await;
            }
        });
        let stalled_batcher = Arc::new(WriteBatcher::new(&stalled_url, "proj-1", "repo-1"));
        let (v2_id, v2, op2_id, op2) = make_test_view_and_op(
            jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
            "timeout op",
        );
        stalled_batcher.stage_file(
            vec![0xab; 20],
            "slow.txt".to_string(),
            Bytes::from_static(b"slow"),
        );
        stalled_batcher.stage_view(v2_id, v2);
        stalled_batcher.stage_operation(op2_id.clone(), op2);

        let err = stalled_batcher
            .flush_all_with_timeout(Duration::from_millis(80))
            .await
            .expect_err("stalled endpoint must time out");
        assert!(err.to_string().contains("timed out"));
        assert!(stalled_batcher.has_pending_writes());
        assert!(!stalled_batcher.has_in_flight_writes());
        assert_eq!(stalled_batcher.staged_file_count(), 1);
        assert!(stalled_batcher.get_staged_operation(&op2_id).is_some());
        assert!(stalled_batcher.is_flush_lock_free());
        assert!(
            stalled_batcher.has_staged_operations_to_flush(),
            "best-effort timeout must not suppress non-zero exit flush of announced operations"
        );

        stall_task.abort();
        crate::util::evict_cached_channel(&stalled_url);
    }

    #[tokio::test]
    async fn write_batcher_treats_resource_exhausted_and_unauthenticated_as_recoverable() {
        for recoverable in [
            tonic::Code::ResourceExhausted,
            tonic::Code::Unauthenticated,
            tonic::Code::Unavailable,
            tonic::Code::DeadlineExceeded,
            tonic::Code::Aborted,
        ] {
            let status = Status::new(recoverable, "recoverable");
            assert!(
                !is_permanent_rejection(&status),
                "{recoverable:?} must not be treated as a permanent rejection"
            );
        }
        for permanent in [
            tonic::Code::InvalidArgument,
            tonic::Code::FailedPrecondition,
            tonic::Code::PermissionDenied,
            tonic::Code::NotFound,
            tonic::Code::OutOfRange,
            tonic::Code::DataLoss,
        ] {
            let status = Status::new(permanent, "permanent");
            assert!(
                is_permanent_rejection(&status),
                "{permanent:?} should be treated as a permanent rejection"
            );
        }

        let next_code = Arc::new(Mutex::new(None));
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            next_batch_write_error_code: Arc::clone(&next_code),
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let file_id = vec![0xac; 20];
        batcher.stage_file(
            file_id.clone(),
            "retry.txt".to_string(),
            Bytes::from_static(b"retryable"),
        );

        for code in [tonic::Code::ResourceExhausted, tonic::Code::Unauthenticated] {
            *next_code.lock().unwrap() = Some(code);
            let err = batcher
                .flush_objects()
                .await
                .expect_err("injected recoverable error must surface");
            assert!(err.to_string().contains(&format!("{code:?}")));
            assert!(
                batcher.has_pending_writes(),
                "{code:?} must restore staged writes instead of dropping them"
            );
            assert!(!batcher.has_in_flight_writes());
            assert_eq!(
                batcher.get_staged_file(&file_id),
                Some(Bytes::from_static(b"retryable"))
            );
        }

        // Subsequent retry succeeds with the restored payload intact.
        batcher.flush_objects().await.unwrap();
        assert!(!batcher.has_pending_writes());
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn write_batcher_in_flight_guard_restores_on_cancellation_and_panic() {
        // Cancellation path: run flush_objects on SHARED_RUNTIME and cancel it via outer timeout.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stalled_url = format!("http://{addr}");
        let stall_task = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
                std::future::pending::<()>().await;
            }
        });

        let batcher = Arc::new(WriteBatcher::new(&stalled_url, "proj-1", "repo-1"));
        let file_id = vec![0xad; 20];
        batcher.stage_file(
            file_id.clone(),
            "cancel.txt".to_string(),
            Bytes::from_static(b"cancel-me"),
        );

        let batcher_for_cancel = Arc::clone(&batcher);
        run_on_tokio(async move {
            let timed_out = tokio::time::timeout(
                Duration::from_millis(80),
                batcher_for_cancel.flush_objects(),
            )
            .await;
            assert!(
                timed_out.is_err(),
                "outer timeout should cancel hung flush_objects future"
            );
            Ok(())
        })
        .await
        .unwrap();

        assert!(batcher.has_pending_writes());
        assert!(
            !batcher.has_in_flight_writes(),
            "dropping a cancelled flush future must restore in_flight back to staged queues"
        );
        assert_eq!(batcher.staged_file_count(), 1);
        assert_eq!(
            batcher.get_staged_file(&file_id),
            Some(Bytes::from_static(b"cancel-me"))
        );
        assert!(
            batcher.is_flush_lock_free(),
            "dropping a cancelled flush future must release flush_lock"
        );

        stall_task.abort();
        crate::util::evict_cached_channel(&stalled_url);

        // Panic unwind path: verify InFlightGuard restores in_flight so subsequent begin_flush_*
        // observes empty in_flight and does not overwrite or lose writes.
        let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _drained = {
                let mut state = batcher.state.lock().unwrap();
                let last = state.seal_objects();
                state.begin_flush_segment(last).unwrap()
            };
            let _guard = InFlightGuard::new(&batcher);
            assert!(batcher.has_in_flight_writes());
            panic!("simulated panic during flush");
        }));
        assert!(panic_res.is_err());
        assert!(!batcher.has_in_flight_writes());
        assert_eq!(batcher.staged_file_count(), 1);
        assert_eq!(
            batcher.get_staged_file(&file_id),
            Some(Bytes::from_static(b"cancel-me"))
        );
        // Next begin_flush_segment must pass debug_assert!(self.in_flight.is_empty()).
        let drained = {
            let mut state = batcher.state.lock().unwrap();
            let last = state.seal_objects();
            let (d, ..) = state.begin_flush_segment(last).unwrap();
            state.restore_in_flight();
            d
        };
        assert_eq!(drained.files.len(), 1);
    }

    #[tokio::test]
    async fn write_batcher_stage_file_flushes_all_objects_on_total_bytes_or_object_count() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;

        let tree_entries: Vec<TreeEntry> = (0..10)
            .map(|i| TreeEntry {
                name: format!("entry_{i:02}.rs"),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::File(File {
                        id: vec![0x11; 20],
                        executable: false,
                        copy_id: Vec::new(),
                        size_bytes: None,
                    })),
                }),
                ..Default::default()
            })
            .collect();
        let tree_est = estimate_tree_bytes("dir", &tree_entries);
        let file_content = Bytes::from_static(b"exact-cap-payload");
        let file_est = estimate_file_bytes("f.txt", &file_content);

        // Set cap to exact sum `tree_est + file_est` so `would_exceed_total_bytes` (`>`) is false
        // and `stage_file` hits `staged_total_bytes >= max_batch_total_bytes`.
        let batcher = Arc::new(
            WriteBatcher::new(&url, "proj-1", "repo-1")
                .with_max_batch_total_bytes(tree_est + file_est),
        );
        batcher.stage_tree(vec![0x22; 20], "dir".to_string(), tree_entries);
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 0);

        batcher
            .stage_file_or_flush(vec![0x33; 20], "f.txt".to_string(), file_content)
            .await
            .unwrap();
        assert_eq!(
            server.batch_write_calls.load(Ordering::SeqCst),
            1,
            "hitting staged_total_bytes in stage_file_or_flush must trigger flush_objects()"
        );
        assert_eq!(
            server.write_files_calls.load(Ordering::SeqCst),
            0,
            "hitting staged_total_bytes must not call flush_files() leaving trees behind"
        );
        assert!(!batcher.has_pending_writes());

        // Hitting CLIENT_MAX_BATCH_OBJECTS via stage_file returns FlushKind::Objects.
        let obj_cap_batcher = WriteBatcher::new(&url, "proj-1", "repo-1");
        for i in 0..(CLIENT_MAX_BATCH_OBJECTS - 1) {
            let mut tid = vec![0u8; 20];
            tid[..8].copy_from_slice(&(i as u64).to_be_bytes());
            assert!(!obj_cap_batcher.stage_tree(tid, String::new(), Vec::new()));
        }
        assert_eq!(
            obj_cap_batcher.stage_file(
                vec![0xff; 20],
                "last.txt".to_string(),
                Bytes::from_static(b"x")
            ),
            FlushKind::Objects
        );

        // Hitting only CLIENT_MAX_BATCH_FILES returns FlushKind::Files.
        let file_cap_batcher = WriteBatcher::new(&url, "proj-1", "repo-1");
        for i in 0..(CLIENT_MAX_BATCH_FILES - 1) {
            let mut fid = vec![0u8; 20];
            fid[..8].copy_from_slice(&(i as u64).to_be_bytes());
            assert_eq!(
                file_cap_batcher.stage_file(fid, format!("f{i}"), Bytes::from_static(b"a")),
                FlushKind::None
            );
        }
        let mut last_fid = vec![0u8; 20];
        last_fid[..8].copy_from_slice(&(CLIENT_MAX_BATCH_FILES as u64).to_be_bytes());
        assert_eq!(
            file_cap_batcher.stage_file(last_fid, "last".to_string(), Bytes::from_static(b"a")),
            FlushKind::Files
        );
    }

    #[tokio::test]
    async fn write_batcher_oversize_write_files_request_falls_back_to_stream() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(
            WriteBatcher::new(&url, "proj-1", "repo-1").with_max_request_encoded_bytes(32),
        );

        let content = Bytes::from(vec![b'x'; 128]);
        let file_id =
            gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &content)
                .unwrap()
                .as_bytes()
                .to_vec();
        batcher.stage_file(file_id, "oversize.txt".to_string(), content);

        batcher.flush_files().await.unwrap();
        assert_eq!(
            server.write_files_calls.load(Ordering::SeqCst),
            0,
            "oversize WriteFilesRequest must skip WriteFiles RPC"
        );
        assert_eq!(
            server.write_file_stream_calls.load(Ordering::SeqCst),
            1,
            "oversize WriteFilesRequest must fall back to per-file WriteFileStream"
        );
        assert!(
            batcher.write_files_supported.load(Ordering::Relaxed),
            "size-cap fallback must not mark WriteFiles as UNIMPLEMENTED"
        );
        assert!(!batcher.has_pending_writes());
    }

    #[tokio::test]
    async fn write_batcher_stage_commit_sets_commit_id_consistently() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            fail_next_batch_write: Arc::new(AtomicBool::new(true)),
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let expected_cid = vec![0x5a; 20];
        let mut commit =
            make_test_commit(Vec::new(), jj_server_common::EMPTY_TREE_ID_BYTES.to_vec());
        commit.commit_id.clear();
        batcher.stage_commit(expected_cid.clone(), commit);

        let staged = batcher
            .get_staged_commit(&expected_cid)
            .expect("staged commit must be indexed by commit_id");
        assert_eq!(
            staged.commit_id, expected_cid,
            "stage_commit must populate commit.commit_id to match the staged key"
        );

        // Trigger restore_in_flight (which re-keys by c.commit_id) and confirm retry succeeds.
        let _ = batcher
            .flush_objects()
            .await
            .expect_err("first flush fails transiently");
        assert_eq!(
            batcher
                .get_staged_commit(&expected_cid)
                .expect("restored commit must remain indexed by commit_id")
                .commit_id,
            expected_cid
        );
        batcher.flush_objects().await.unwrap();
        assert!(!batcher.has_pending_writes());
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn write_batcher_spills_files_when_files_plus_symlinks_exceed_max_batch_file_bytes() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            enforce_dependencies: true,
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let mut file_ids = Vec::new();
        for i in 0u8..16 {
            let mut content = vec![b'a'; INLINE_BATCH_FILE_MAX_BYTES];
            content[0] = i;
            let file_id =
                gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &content)
                    .unwrap()
                    .as_bytes()
                    .to_vec();
            batcher.stage_file(
                file_id.clone(),
                format!("f{i:02}.bin"),
                Bytes::from(content),
            );
            file_ids.push(file_id);
        }

        let sym_target = "target.txt".to_string();
        let sym_id = gix::objs::compute_hash(
            gix::hash::Kind::Sha1,
            gix::objs::Kind::Blob,
            sym_target.as_bytes(),
        )
        .unwrap()
        .as_bytes()
        .to_vec();
        batcher.stage_symlink(sym_id.clone(), "lnk".to_string(), sym_target);

        // Reference the 16th (spilled) file and the symlink to verify bottom-up ordering.
        let tree_id = vec![0x77; 20];
        batcher.stage_tree(
            tree_id.clone(),
            String::new(),
            vec![
                TreeEntry {
                    name: "f15.bin".to_string(),
                    value: Some(TreeValue {
                        value: Some(tree_value::Value::File(File {
                            id: file_ids[15].clone(),
                            executable: false,
                            copy_id: Vec::new(),
                            size_bytes: None,
                        })),
                    }),
                    ..Default::default()
                },
                TreeEntry {
                    name: "lnk".to_string(),
                    value: Some(TreeValue {
                        value: Some(tree_value::Value::SymlinkId(sym_id.clone())),
                    }),
                    ..Default::default()
                },
            ],
        );

        batcher.flush_objects().await.unwrap();
        assert_eq!(
            server.write_files_calls.load(Ordering::SeqCst),
            1,
            "16th 1 MiB file must spill into overflow WriteFiles when a symlink is staged"
        );
        assert_eq!(
            server.batch_write_calls.load(Ordering::SeqCst),
            1,
            "remaining 15 files, symlink, and tree must flush via BatchWrite"
        );
        assert_eq!(server.write_file_stream_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.write_symlink_calls.load(Ordering::SeqCst), 0);
        assert!(batcher.batch_write_supported.load(Ordering::Relaxed));
        assert!(!batcher.has_pending_writes());
        let stored_files = server.stored_files.lock().unwrap();
        for fid in &file_ids {
            assert!(stored_files.contains(fid));
        }
        assert!(server.stored_symlinks.lock().unwrap().contains(&sym_id));
        assert!(server.stored_trees.lock().unwrap().contains(&tree_id));
    }

    #[tokio::test]
    async fn write_batcher_oversize_symlink_payload_falls_back_without_disabling_batch_write() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let small_content = Bytes::from_static(b"small-file");
        let small_file_id =
            gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &small_content)
                .unwrap()
                .as_bytes()
                .to_vec();
        batcher.stage_file(
            small_file_id.clone(),
            "small.txt".to_string(),
            small_content,
        );

        // Two symlinks whose combined target length exceeds MAX_BATCH_FILE_BYTES (16 MiB).
        let half_plus_one = (jj_server_common::MAX_BATCH_FILE_BYTES / 2) + 1;
        let mut sym_ids = Vec::new();
        for (idx, ch) in ['a', 'b'].into_iter().enumerate() {
            let target = ch.to_string().repeat(half_plus_one);
            let sym_id = gix::objs::compute_hash(
                gix::hash::Kind::Sha1,
                gix::objs::Kind::Blob,
                target.as_bytes(),
            )
            .unwrap()
            .as_bytes()
            .to_vec();
            batcher.stage_symlink(sym_id.clone(), format!("big_link_{idx}"), target);
            sym_ids.push(sym_id);
        }

        batcher.flush_objects().await.unwrap();
        assert_eq!(
            server.batch_write_calls.load(Ordering::SeqCst),
            0,
            "oversize symlink payload must skip BatchWrite"
        );
        assert_eq!(
            server.write_files_calls.load(Ordering::SeqCst),
            1,
            "staged file should still spill cleanly to WriteFiles"
        );
        assert_eq!(
            server.write_symlink_calls.load(Ordering::SeqCst),
            2,
            "oversize symlinks must fall back to per-symlink WriteSymlink RPCs"
        );
        assert!(
            batcher.batch_write_supported.load(Ordering::Relaxed),
            "size-cap fallback must not clear batch_write_supported"
        );
        assert!(!batcher.has_pending_writes());
        assert!(server.stored_files.lock().unwrap().contains(&small_file_id));
        for sid in &sym_ids {
            assert!(server.stored_symlinks.lock().unwrap().contains(sid));
        }

        // Subsequent normal batch still uses BatchWrite.
        let next_content = Bytes::from_static(b"after-fallback");
        let next_file_id =
            gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &next_content)
                .unwrap()
                .as_bytes()
                .to_vec();
        batcher.stage_file(next_file_id, "next.txt".to_string(), next_content);
        batcher.flush_objects().await.unwrap();
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn write_batcher_single_file_over_max_batch_file_bytes_falls_back_to_stream() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let huge_content = Bytes::from(vec![b'z'; jj_server_common::MAX_BATCH_FILE_BYTES + 1]);
        let huge_file_id =
            gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &huge_content)
                .unwrap()
                .as_bytes()
                .to_vec();
        let small_content = Bytes::from_static(b"small");
        let small_file_id =
            gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &small_content)
                .unwrap()
                .as_bytes()
                .to_vec();

        // Direct stage_file bypasses JjServerBackend's 1 MiB threshold; flush_files must
        // stream the >16 MiB file via WriteFileStream while still batching normal files.
        batcher.stage_file(
            huge_file_id.clone(),
            "huge.bin".to_string(),
            huge_content.clone(),
        );
        batcher.stage_file(
            small_file_id.clone(),
            "small.txt".to_string(),
            small_content,
        );
        batcher.flush_files().await.unwrap();

        assert_eq!(
            server.write_file_stream_calls.load(Ordering::SeqCst),
            1,
            "single >16 MiB file must fall back directly to WriteFileStream"
        );
        assert_eq!(
            server.write_files_calls.load(Ordering::SeqCst),
            1,
            "small file chunk must still use WriteFiles"
        );
        assert!(
            batcher.write_files_supported.load(Ordering::Relaxed),
            "size-cap fallback must not clear write_files_supported"
        );
        assert!(!batcher.has_pending_writes());
        assert!(server.stored_files.lock().unwrap().contains(&huge_file_id));
        assert!(server.stored_files.lock().unwrap().contains(&small_file_id));

        // Same >16 MiB file flushed via flush_objects alongside a symlink spills to
        // WriteFileStream while the symlink uses BatchWrite.
        let sym_target = "ref.txt".to_string();
        let sym_id = gix::objs::compute_hash(
            gix::hash::Kind::Sha1,
            gix::objs::Kind::Blob,
            sym_target.as_bytes(),
        )
        .unwrap()
        .as_bytes()
        .to_vec();
        batcher.stage_file(huge_file_id, "huge2.bin".to_string(), huge_content);
        batcher.stage_symlink(sym_id, "ref".to_string(), sym_target);
        batcher.flush_objects().await.unwrap();

        assert_eq!(server.write_file_stream_calls.load(Ordering::SeqCst), 2);
        assert_eq!(server.write_files_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 1);
        assert!(batcher.write_files_supported.load(Ordering::Relaxed));
        assert!(batcher.batch_write_supported.load(Ordering::Relaxed));
        assert!(!batcher.has_pending_writes());
    }

    #[tokio::test]
    async fn write_batcher_external_runtime_cancellation_aborts_flush_and_restores_in_flight() {
        assert!(
            !crate::util::is_on_shared_runtime(),
            "test must run on an external Tokio runtime, not SHARED_RUNTIME"
        );

        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            enforce_dependencies: true,
            stall_next_batch_write: Arc::new(AtomicBool::new(true)),
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let file_id = vec![0x91; 20];
        let sym_id = vec![0x92; 20];
        let tree_id = vec![0x93; 20];
        let commit_id = vec![0x94; 20];
        batcher.stage_file(
            file_id.clone(),
            "a.txt".to_string(),
            Bytes::from_static(b"restore-me"),
        );
        batcher.stage_symlink(sym_id.clone(), "lnk".to_string(), "a.txt".to_string());
        batcher.stage_tree(
            tree_id.clone(),
            String::new(),
            vec![
                TreeEntry {
                    name: "a.txt".to_string(),
                    value: Some(TreeValue {
                        value: Some(tree_value::Value::File(File {
                            id: file_id.clone(),
                            executable: false,
                            copy_id: Vec::new(),
                            size_bytes: None,
                        })),
                    }),
                    ..Default::default()
                },
                TreeEntry {
                    name: "lnk".to_string(),
                    value: Some(TreeValue {
                        value: Some(tree_value::Value::SymlinkId(sym_id.clone())),
                    }),
                    ..Default::default()
                },
            ],
        );
        batcher.stage_commit(
            commit_id.clone(),
            make_test_commit(commit_id.clone(), tree_id.clone()),
        );

        // Drive flush_objects until the first BatchWrite RPC is stalled in flight on
        // SHARED_RUNTIME, then cancel the owned future via tokio::time::timeout.
        let mut flush_fut = Box::pin(batcher.flush_objects());
        let stalled = server.batch_write_stalled.notified();
        tokio::pin!(stalled);
        tokio::select! {
            res = &mut flush_fut => panic!("first flush should stall in BatchWrite, got {res:?}"),
            () = &mut stalled => {}
        }
        assert!(batcher.has_in_flight_writes());
        assert!(!batcher.is_flush_lock_free());

        let timed_out = tokio::time::timeout(Duration::from_millis(20), flush_fut).await;
        assert!(
            timed_out.is_err(),
            "outer timeout on external runtime must cancel the stalled flush"
        );

        // The aborted task must unwind, restore in_flight before releasing flush_lock, and
        // allow the next flush to succeed with all restored objects.
        tokio::time::timeout(Duration::from_secs(5), batcher.flush_objects())
            .await
            .expect("subsequent flush must not wedge waiting on a detached task's flush_lock")
            .expect("subsequent flush must succeed with all restored objects");

        assert!(!batcher.has_pending_writes());
        assert!(!batcher.has_in_flight_writes());
        assert!(batcher.is_flush_lock_free());
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 2);
        assert!(server.stored_files.lock().unwrap().contains(&file_id));
        assert!(server.stored_symlinks.lock().unwrap().contains(&sym_id));
        assert!(server.stored_trees.lock().unwrap().contains(&tree_id));
        assert!(server.stored_commits.lock().unwrap().contains(&commit_id));
    }

    /// The deadline and stall timeout of the uploads in the tests below that a server never
    /// answers: long enough for a loaded machine, short next to [`within_watchdog`].
    const SHORT_DEADLINE: Duration = Duration::from_secs(2);

    /// [`SHORT_DEADLINE`] plus a nanosecond per encoded byte: the timeout's message then shows
    /// the size the deadline was computed from.
    fn short_deadline(encoded_len: usize) -> Duration {
        SHORT_DEADLINE + Duration::from_nanos(encoded_len as u64)
    }

    /// The size of the file in the unary upload tests.
    const UNARY_TEST_FILE: usize = 64 << 10;

    /// Asserts that the deadline in the timeout `message` ("... within {deadline:?}: ...") was
    /// computed for a request carrying at least [`UNARY_TEST_FILE`] bytes.
    fn assert_deadline_got_the_request_size(message: &str) {
        let deadline = message
            .split_once("within ")
            .and_then(|(_, rest)| rest.split_once("s:"))
            .and_then(|(secs, _)| secs.parse::<f64>().ok())
            .unwrap_or_else(|| panic!("no deadline in {message:?}"));
        let least = short_deadline(UNARY_TEST_FILE).as_secs_f64();
        assert!(deadline >= least, "{message}");
    }

    /// A batcher on `url` whose uploads get [`SHORT_DEADLINE`].
    fn batcher_with_short_deadline(url: &str) -> Arc<WriteBatcher> {
        let batcher = WriteBatcher::new(url, "proj-1", "repo-1");
        Arc::new(batcher.with_upload_deadlines(short_deadline, SHORT_DEADLINE))
    }

    /// Waits for `notify`, which the server notifies once it got the upload.
    async fn server_got_the_upload(notify: &tokio::sync::Notify) {
        tokio::time::timeout(Duration::from_secs(10), notify.notified())
            .await
            .expect("the server never got the upload");
    }

    /// Spawns `batcher.flush_files()`.
    fn spawn_flush_files(
        batcher: &Arc<WriteBatcher>,
    ) -> tokio::task::JoinHandle<Result<(), Box<dyn std::error::Error + Send + Sync>>> {
        let batcher = Arc::clone(batcher);
        tokio::spawn(async move { batcher.flush_files().await })
    }

    /// Spawns a publish of `op_id` on top of the root operation.
    fn spawn_publish(
        batcher: &Arc<WriteBatcher>,
        op_id: &[u8],
    ) -> tokio::task::JoinHandle<Result<(), Box<dyn std::error::Error + Send + Sync>>> {
        let (batcher, op_id) = (Arc::clone(batcher), op_id.to_vec());
        tokio::spawn(async move {
            let root = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
            batcher.flush_and_publish(vec![root], op_id).await
        })
    }

    /// A backend on `server` whose streams fail after `stall` without progress.
    async fn backend_with_upload_stall(
        server: &CountingMockServer,
        stall: Duration,
    ) -> JjServerBackend {
        let url = spawn_counting_server(server.clone()).await;
        JjServerBackend::from_config(JjServerConfig {
            server_url: url,
            repo_id: "repo-1".to_string(),
            project_id: Some("proj-1".to_string()),
        })
        .with_upload_deadlines(short_deadline, stall)
    }

    /// Waits for `task`, which must end long before the connection's keep-alive would.
    async fn within_watchdog<T>(task: impl std::future::Future<Output = T>) -> T {
        tokio::time::timeout(Duration::from_secs(30), task)
            .await
            .expect("the upload didn't end at its deadline")
    }

    fn assert_upload_timed_out(err: &(dyn std::error::Error + 'static)) {
        assert_eq!(grpc_code(err), Some(tonic::Code::DeadlineExceeded), "{err}");
    }

    /// Calls `stage`, runs `flush` against `server`, which stalls when it notifies `stalled`,
    /// and checks that the flush fails at its deadline with nothing left in flight. Calls
    /// `meanwhile` while the server stalls.
    async fn flush_to_a_server_that_stops_answering<Fut>(
        server: &CountingMockServer,
        stalled: &tokio::sync::Notify,
        stage: impl FnOnce(&WriteBatcher),
        flush: impl FnOnce(Arc<WriteBatcher>) -> Fut,
        meanwhile: impl FnOnce(&WriteBatcher),
    ) -> (Arc<WriteBatcher>, Box<dyn std::error::Error + Send + Sync>)
    where
        Fut: std::future::Future<Output = Result<(), Box<dyn std::error::Error + Send + Sync>>>
            + Send
            + 'static,
    {
        let url = spawn_counting_server(server.clone()).await;
        let batcher = batcher_with_short_deadline(&url);
        stage(&batcher);
        let task = tokio::spawn(flush(Arc::clone(&batcher)));
        server_got_the_upload(stalled).await;
        meanwhile(&batcher);

        let err = within_watchdog(task).await.unwrap().unwrap_err();
        assert_upload_timed_out(err.as_ref());
        assert!(!batcher.has_in_flight_writes());
        assert!(batcher.is_flush_lock_free());
        (batcher, err)
    }

    /// A `WriteFiles` that the server never answers ends at its deadline, after an earlier one
    /// of the same flush went through. The whole segment goes back ahead of what was staged
    /// meanwhile, and the next flush sends all of it again first, what went through included.
    #[tokio::test]
    async fn write_files_to_a_server_that_stops_answering_ends_at_its_deadline() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            stall_write_files_call: 2,
            ..Default::default()
        };
        // One more than fits in one `WriteFiles` request: the second request carries one file.
        let old: Vec<Vec<u8>> = (0..=jj_server_common::MAX_WRITE_FILES_COUNT as u32)
            .map(|i| [i.to_be_bytes().as_slice(), &[0x51; 16]].concat())
            .collect();
        let newer = vec![0x52; 20];
        let (batcher, _) = flush_to_a_server_that_stops_answering(
            &server,
            &server.write_files_stalled,
            |batcher| {
                for id in &old {
                    batcher.stage_file(id.clone(), "a".to_string(), Bytes::from_static(b"a"));
                }
            },
            |batcher| async move { batcher.flush_files().await },
            |batcher| {
                batcher.stage_file(newer.clone(), "b".to_string(), Bytes::from_static(b"b"));
            },
        )
        .await;

        batcher.flush_files().await.unwrap();
        assert!(!batcher.has_pending_writes());
        let log = server.upload_log.lock().unwrap().clone();
        assert_eq!(log[0], old[..1000]);
        assert_eq!(log[1], old[1000..]);
        // The retry sends the restored segment as an earlier segment: the file over the
        // `BatchWrite` count limit by `WriteFiles`, the other 1000 by `BatchWrite`. Then the
        // newer file.
        let (newest, retry) = log[2..].split_last().unwrap();
        let mut resent = retry.concat();
        resent.sort();
        assert_eq!(resent, old);
        assert_eq!(newest, &vec![newer]);
    }

    /// The same for a `BatchWrite` of objects alone.
    #[tokio::test]
    async fn batch_write_of_objects_to_a_server_that_stops_answering_ends_at_its_deadline() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            enforce_dependencies: true,
            stall_next_batch_write: Arc::new(AtomicBool::new(true)),
            ..Default::default()
        };
        let file_id = vec![0x61; 20];
        let (batcher, _) = flush_to_a_server_that_stops_answering(
            &server,
            &server.batch_write_stalled,
            |batcher| {
                batcher.stage_file(file_id.clone(), "a".to_string(), Bytes::from_static(b"a"));
            },
            |batcher| async move { batcher.flush_objects().await },
            |_| {},
        )
        .await;
        assert!(batcher.has_pending_writes());

        batcher.flush_objects().await.unwrap();
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 2);
        assert!(server.stored_files.lock().unwrap().contains(&file_id));
    }

    /// The same for the batcher's per-object fallback: `WriteFileStream`, which the server reads
    /// to the end without answering, or the unary `WriteFile` when the server lacks streaming.
    #[tokio::test]
    async fn write_file_stream_fallback_to_a_server_that_stops_answering_ends_at_its_deadline() {
        for unary in [false, true] {
            let server = CountingMockServer {
                write_file_stream_unimplemented: unary,
                ..Default::default()
            };
            let (flag, stalled) = if unary {
                (&server.stall_next_write_file, &server.write_file_stalled)
            } else {
                (
                    &server.stall_next_write_file_stream,
                    &server.write_file_stream_stalled,
                )
            };
            flag.store(true, Ordering::SeqCst);
            let content = Bytes::from(vec![0x5a; UNARY_TEST_FILE]);
            let file_id =
                gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &content)
                    .unwrap()
                    .as_bytes()
                    .to_vec();
            let (batcher, err) = flush_to_a_server_that_stops_answering(
                &server,
                stalled,
                |batcher| {
                    batcher.stage_file(file_id.clone(), "a".to_string(), content);
                },
                |batcher| async move { batcher.flush_files().await },
                |_| {},
            )
            .await;
            assert!(batcher.has_pending_writes());
            if unary {
                assert_deadline_got_the_request_size(&err.to_string());
            }

            batcher.flush_files().await.unwrap();
            assert!(!batcher.has_pending_writes());
            if !unary {
                assert_eq!(server.write_file_stream_calls.load(Ordering::SeqCst), 2);
                assert!(server.stored_files.lock().unwrap().contains(&file_id));
            }
        }
    }

    /// A backend without a write batcher writes a file straight to the server: by a stream, or
    /// by a unary `WriteFile` when the server lacks streaming. A server that takes either and
    /// never answers fails it at its deadline.
    #[tokio::test]
    async fn direct_write_file_to_a_server_that_stops_answering_ends_at_its_deadline() {
        for unary in [false, true] {
            let server = CountingMockServer {
                write_file_stream_unimplemented: unary,
                ..Default::default()
            };
            let (flag, stalled) = if unary {
                (&server.stall_next_write_file, &server.write_file_stalled)
            } else {
                (
                    &server.stall_next_write_file_stream,
                    &server.write_file_stream_stalled,
                )
            };
            flag.store(true, Ordering::SeqCst);
            let backend = backend_with_upload_stall(&server, SHORT_DEADLINE).await;
            let mut reader = futures::io::Cursor::new(vec![0x5a; UNARY_TEST_FILE]);

            let written = within_watchdog(backend.write_file(RepoPath::root(), &mut reader));
            let (written, ()) = tokio::join!(written, server_got_the_upload(stalled));
            let message = assert_write_file_timed_out(written);
            assert_eq!(server.write_file_stream_calls.load(Ordering::SeqCst), 1);
            if unary {
                assert_deadline_got_the_request_size(&message);
            }
        }
    }

    /// A flush waiting behind the batcher's per-object fallback (a stream, or a unary
    /// `WriteFile` when the server lacks streaming) that times out fails with its status and
    /// sends nothing.
    #[tokio::test]
    async fn a_flush_waiting_behind_a_fallback_timeout_gets_the_timeout() {
        for unary in [false, true] {
            let server = CountingMockServer {
                write_file_stream_unimplemented: unary,
                ..Default::default()
            };
            let (flag, stalled) = if unary {
                (&server.stall_next_write_file, &server.write_file_stalled)
            } else {
                (
                    &server.stall_next_write_file_stream,
                    &server.write_file_stream_stalled,
                )
            };
            flag.store(true, Ordering::SeqCst);
            let url = spawn_counting_server(server.clone()).await;
            let batcher = batcher_with_short_deadline(&url);
            let (a, b) = (Bytes::from_static(b"a"), Bytes::from_static(b"b"));
            let id = |content: &Bytes| {
                gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, content)
                    .unwrap()
                    .as_bytes()
                    .to_vec()
            };
            batcher.stage_file(id(&a), "a".to_string(), a);
            let first = spawn_flush_files(&batcher);
            server_got_the_upload(stalled).await;
            batcher.stage_file(id(&b), "b".to_string(), b);
            let second = spawn_flush_files(&batcher);
            flush_is_waiting(&batcher).await;
            let (first, second) = within_watchdog(async { tokio::join!(first, second) }).await;

            let (first, second) = (first.unwrap().unwrap_err(), second.unwrap().unwrap_err());
            assert_upload_timed_out(first.as_ref());
            assert_eq!(second.to_string(), first.to_string(), "unary: {unary}");
            assert_eq!(server.write_file_stream_calls.load(Ordering::SeqCst), 1);
            let unary_calls = server.write_file_calls.load(Ordering::SeqCst);
            assert_eq!(unary_calls, usize::from(unary));
        }
    }

    /// The deadline grows with the upload: the same slow `WriteFiles` fails a small file and
    /// not a large one.
    #[tokio::test]
    async fn write_files_gets_a_deadline_by_its_size() {
        fn by_size(bytes: usize) -> Duration {
            if bytes >= 1 << 20 {
                Duration::from_secs(20)
            } else {
                Duration::from_millis(100)
            }
        }
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            write_files_delay: Duration::from_millis(500),
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let flush = |id: u8, size: usize| {
            let batcher = WriteBatcher::new(&url, "proj-1", "repo-1");
            let batcher = Arc::new(batcher.with_upload_deadlines(by_size, SHORT_DEADLINE));
            batcher.stage_file(vec![id; 20], "a".to_string(), Bytes::from(vec![0; size]));
            async move { within_watchdog(batcher.flush_files()).await }
        };

        assert_upload_timed_out(flush(0x71, 10).await.unwrap_err().as_ref());
        flush(0x72, 2 << 20).await.unwrap();
        assert!(
            server
                .stored_files
                .lock()
                .unwrap()
                .contains(&vec![0x72; 20])
        );
    }

    /// The upload error of a direct `write_file`.
    fn assert_write_file_timed_out(written: jj_lib::backend::BackendResult<FileId>) -> String {
        match written {
            Err(jj_lib::backend::BackendError::Other(err)) => {
                assert_upload_timed_out(err.as_ref());
                err.to_string()
            }
            other => panic!("not BackendError::Other: {other:?}"),
        }
    }

    /// Waits until a flush waits for the flush lock (10 s at most).
    async fn flush_is_waiting(batcher: &WriteBatcher) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !batcher.has_flush_waiter() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("no flush waited for the flush lock");
    }

    /// A direct stream over a slow link lives as long as the link keeps taking its data: 14 MiB
    /// at 8 MiB/s take 1.75 s, and it is still running at twice the 700 ms stall timeout (the
    /// read-ahead drains in about 140 ms). Frozen then, it fails within a stall timeout of the
    /// last chunk the link took.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_slow_stream_that_keeps_moving_outlives_the_stall_timeout() {
        let content = vec![0x5a; 14 << 20];
        let stall = Duration::from_millis(700);
        for freeze in [false, true] {
            let server = CountingMockServer {
                stream_link_bytes_per_second: 8 << 20,
                ..Default::default()
            };
            let backend = backend_with_upload_stall(&server, stall).await;
            let mut reader = futures::io::Cursor::new(content.clone());
            let written = within_watchdog(backend.write_file(RepoPath::root(), &mut reader));
            tokio::pin!(written);
            tokio::select! {
                written = &mut written => panic!("ended within two stalls: {written:?}"),
                () = tokio::time::sleep(2 * stall) => {}
            }
            if !freeze {
                written.await.unwrap();
                continue;
            }
            server.freeze_streams.store(true, Ordering::SeqCst);
            let frozen = std::time::Instant::now();
            assert_write_file_timed_out(written.await);
            let elapsed = frozen.elapsed();
            assert!(elapsed < stall + Duration::from_secs(2), "{elapsed:?}");
        }
    }

    /// Snapshot workers flush files in parallel. Against a server that stopped answering, the
    /// flushes waiting behind the one whose upload times out fail with its status without
    /// sending anything: the command waits one deadline, not one per flush in line. What they
    /// would have sent stays staged, and the next flush sends it.
    #[tokio::test]
    async fn parallel_flush_files_to_a_frozen_server_wait_one_deadline() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            enforce_dependencies: true,
            stall_write_files_call: 1,
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = batcher_with_short_deadline(&url);
        let (a, b) = (vec![0x61; 20], vec![0x62; 20]);
        batcher.stage_file(a.clone(), "a".to_string(), Bytes::from_static(b"a"));
        let first = spawn_flush_files(&batcher);
        server_got_the_upload(&server.write_files_stalled).await;
        // From when the server got the upload: connecting comes before the deadline's start.
        let started = std::time::Instant::now();
        batcher.stage_file(b.clone(), "b".to_string(), Bytes::from_static(b"b"));
        let second = spawn_flush_files(&batcher);
        let (first, second) = within_watchdog(async { tokio::join!(first, second) }).await;
        let elapsed = started.elapsed();

        let (first, second) = (first.unwrap().unwrap_err(), second.unwrap().unwrap_err());
        assert_upload_timed_out(first.as_ref());
        assert_upload_timed_out(second.as_ref());
        assert_eq!(second.to_string(), first.to_string());
        // Under two deadlines: a second flush that sent again would wait one of its own.
        assert!(
            elapsed < 2 * SHORT_DEADLINE - Duration::from_millis(100),
            "waited {elapsed:?} for a 2 s deadline"
        );
        assert_eq!(server.write_files_calls.load(Ordering::SeqCst), 1);
        assert!(batcher.with_state(|state| state.files_by_id.contains_key(&b)));
        assert!(!batcher.has_in_flight_writes());
        assert!(batcher.is_flush_lock_free());

        batcher.flush_files().await.unwrap();
        assert!(!batcher.has_pending_writes());
        let stored = server.stored_files.lock().unwrap();
        assert!(stored.contains(&a) && stored.contains(&b));
    }

    /// A flush whose first segment is rejected and whose second times out returns the
    /// rejection, which belongs to its own data; a flush waiting behind it gets the timeout.
    #[tokio::test]
    async fn a_flush_waiting_behind_a_rejection_and_a_timeout_gets_the_timeout() {
        let server = server_rejecting_bad_file();
        server.stall_next_batch_write.store(true, Ordering::SeqCst);
        let url = spawn_counting_server(server.clone()).await;
        let batcher = batcher_with_short_deadline(&url);
        stage_bad_file(&batcher);
        stage_operation_with_objects(&batcher, 0x10);
        stage_operation_with_objects(&batcher, 0x20);
        let holder = tokio::spawn({
            let batcher = Arc::clone(&batcher);
            async move { batcher.flush_all().await }
        });
        // Queue a flush while the first request is held, then let that one through to its
        // rejection, and hang on the second.
        server_got_the_upload(&server.batch_write_stalled).await;
        let waiter = tokio::spawn({
            let batcher = Arc::clone(&batcher);
            async move { batcher.flush_objects().await }
        });
        flush_is_waiting(&batcher).await;
        server.stall_next_batch_write.store(true, Ordering::SeqCst);
        server.resume_stalled.notify_one();
        let (holder, waiter) = within_watchdog(async { tokio::join!(holder, waiter) }).await;

        let holder = holder.unwrap().unwrap_err();
        assert_eq!(
            grpc_code(holder.as_ref()),
            Some(tonic::Code::InvalidArgument),
            "{holder}"
        );
        assert_upload_timed_out(waiter.unwrap().unwrap_err().as_ref());
    }

    /// A publish waiting behind an upload that times out fails with its status, sends nothing,
    /// and is a failed publish.
    #[tokio::test]
    async fn a_publish_waiting_behind_an_upload_that_times_out_fails_with_it() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            stall_write_files_call: 1,
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = batcher_with_short_deadline(&url);
        batcher.stage_file(vec![0x61; 20], "a".to_string(), Bytes::from_static(b"a"));
        let holder = spawn_flush_files(&batcher);
        server_got_the_upload(&server.write_files_stalled).await;
        let op_id = stage_operation_with_objects(&batcher, 0x30);
        let publish = spawn_publish(&batcher, &op_id);
        flush_is_waiting(&batcher).await;
        let (holder, publish) = within_watchdog(async { tokio::join!(holder, publish) }).await;

        assert_upload_timed_out(holder.unwrap().unwrap_err().as_ref());
        assert_upload_timed_out(publish.unwrap().unwrap_err().as_ref());
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 0);
        assert!(batcher.with_state(|state| state.failed_publishes.contains(&op_id)));
    }

    /// Eight direct streams of 1.5 MiB that share one slow link (8 MiB/s, 1 MiB/s each) all go
    /// through, in about 1.5 s, with a 3 s stall timeout. With the server's handlers frozen and
    /// its transport alive, all end within one 1.5 s stall timeout: when the first stalls, the
    /// others fail with it. Otherwise each reset would return credit to the connection, another
    /// stream would take data again and start its timer over, and the last would end after two
    /// or more.
    #[tokio::test(flavor = "multi_thread")]
    async fn parallel_slow_streams_pass_and_end_after_a_freeze() {
        const STALL: Duration = Duration::from_millis(1500);
        let server = CountingMockServer {
            stream_link_bytes_per_second: 8 << 20,
            ..Default::default()
        };
        async fn upload_eight(
            backend: &JjServerBackend,
            tag: u8,
        ) -> Vec<jj_lib::backend::BackendResult<FileId>> {
            futures::future::join_all((0..8).map(|i| async move {
                let mut reader = futures::io::Cursor::new(vec![tag + i; 3 << 19]);
                backend.write_file(RepoPath::root(), &mut reader).await
            }))
            .await
        }

        let backend = backend_with_upload_stall(&server, 2 * STALL).await;
        for written in within_watchdog(upload_eight(&backend, 0)).await {
            written.unwrap();
        }

        server.freeze_streams.store(true, Ordering::SeqCst);
        let backend = backend_with_upload_stall(&server, STALL).await;
        let started = std::time::Instant::now();
        for written in within_watchdog(upload_eight(&backend, 8)).await {
            assert_write_file_timed_out(written);
        }
        let elapsed = started.elapsed();
        assert!(elapsed < STALL + Duration::from_secs(1), "{elapsed:?}");
    }

    /// A `DEADLINE_EXCEEDED` that the server returns (from its storage, say) is no reason for
    /// the flushes waiting behind it to fail: a publish queued behind it sends and succeeds.
    #[tokio::test]
    async fn a_publish_waiting_behind_a_servers_deadline_exceeded_sends() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            stall_next_batch_write: Arc::new(AtomicBool::new(true)),
            next_batch_write_error_code: Arc::new(Mutex::new(Some(tonic::Code::DeadlineExceeded))),
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        // The default deadlines: a short client one could fire while the test waits.
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));
        batcher.stage_file(vec![0x61; 20], "a".to_string(), Bytes::from_static(b"a"));
        let holder = tokio::spawn({
            let batcher = Arc::clone(&batcher);
            async move { batcher.flush_objects().await }
        });
        server_got_the_upload(&server.batch_write_stalled).await;
        let op_id = stage_operation_with_objects(&batcher, 0x30);
        let publish = spawn_publish(&batcher, &op_id);
        flush_is_waiting(&batcher).await;
        server.resume_stalled.notify_one();
        let (holder, publish) = within_watchdog(async { tokio::join!(holder, publish) }).await;

        let holder = holder.unwrap().unwrap_err();
        assert_eq!(
            grpc_code(holder.as_ref()),
            Some(tonic::Code::DeadlineExceeded),
            "{holder}"
        );
        assert!(
            holder
                .to_string()
                .contains("injected DeadlineExceeded error"),
            "{holder}"
        );
        publish.unwrap().unwrap();
        assert!(server.batch_write_calls.load(Ordering::SeqCst) >= 2);
        assert!(!batcher.has_pending_writes());
    }
}
