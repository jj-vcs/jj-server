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

//! Server-side `jj_lib::backend::Backend` adapter backed by [`CompositeStore`].
//!
//! # Authority and Crash-Safety Ordering
//! Writes file, symlink, tree, and commit payloads directly through [`CompositeStore`]
//! before exposing dependent parents, and validates stored commit digests, tree entry
//! uniqueness, and metadata invariants on read. Backends built with
//! [`ServerBackend::with_actor_identity`] stamp verified actor attribution into
//! `Commit.external_ids` on write, outside the Git SHA-1 commit hash.
//!
//! # Concurrency and Merge Invariants
//! Caps `Backend::concurrency()` at `8` and spawn-isolates `read_tree`, `read_commit`,
//! `read_file` metadata, and `read_symlink` lookups onto independent Tokio tasks behind
//! separate bounded global semaphores and outer timeouts so paused or early-dropped
//! `MergedTree::diff`, `walk_predecessors`, or revset streams cannot pin, starve, or evict
//! pooled database connections (and external blob streaming never holds a metadata slot).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::{self, Debug};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant, SystemTime};

use async_trait::async_trait;
use bytes::{Buf as _, Bytes};
use futures::stream::{self, BoxStream};
use futures::{FutureExt as _, StreamExt as _};
use jj_lib::backend::*;
use jj_lib::object_id::ObjectId;
use jj_lib::repo_path::{RepoPath, RepoPathBuf};
use jj_server_lib::backend::{
    apply_commit_signing, commit_from_proto, commit_to_proto, tree_entry_from_proto,
    tree_entry_to_proto,
};
use tracing::Instrument as _;

use crate::auth::{CallerIdentity, apply_commit_actor_attribution};
use crate::hash_utils::{
    compute_git_tree_hash, try_compute_git_blob_hash, verify_or_compute_git_commit_hash,
};
use crate::store::{BlobRecord, CompositeStore, StoreError, StoreResult};

/// Per-diff backend concurrency reported to `jj_lib`. `MergedTree::diff` drives up to
/// `2 * concurrency()` concurrent `read_tree` calls (and `2 * sides * concurrency()` on
/// conflicted trees), so `8` caps normal diffs at 16 concurrent tree fetches.
const SERVER_BACKEND_CONCURRENCY: usize = 8;

/// Server-wide bound on concurrently executing detached `ServerBackend::read_tree` tasks so
/// backend slowdowns or early stream cancellation cannot accumulate unbounded detached fetches.
const MAX_INFLIGHT_BACKEND_TREE_READS: usize = 128;

/// Server-wide bound on concurrently executing detached `ServerBackend::read_commit` tasks,
/// kept separate from [`BACKEND_TREE_READ_SLOTS`] so paused commit streams (`evolog -p`,
/// revset commit fetches) and tree diffs can never starve or deadlock each other.
const MAX_INFLIGHT_BACKEND_COMMIT_READS: usize = 128;

/// Server-wide bound on concurrently executing detached `ServerBackend::read_file` metadata
/// lookup tasks, kept separate from tree, commit, symlink, op, and index read slots so file
/// metadata reads never starve or deadlock other reads (object-store streaming runs outside).
const MAX_INFLIGHT_BACKEND_FILE_READS: usize = 128;

/// Server-wide bound on concurrently executing detached `ServerBackend::read_symlink` tasks,
/// kept separate from tree, commit, file, op, and index read slots so symlink metadata reads
/// never starve or deadlock other reads.
const MAX_INFLIGHT_BACKEND_SYMLINK_READS: usize = 128;

static BACKEND_TREE_READ_SLOTS: LazyLock<Arc<tokio::sync::Semaphore>> =
    LazyLock::new(|| Arc::new(tokio::sync::Semaphore::new(MAX_INFLIGHT_BACKEND_TREE_READS)));

pub(super) static BACKEND_COMMIT_READ_SLOTS: LazyLock<Arc<tokio::sync::Semaphore>> =
    LazyLock::new(|| {
        Arc::new(tokio::sync::Semaphore::new(
            MAX_INFLIGHT_BACKEND_COMMIT_READS,
        ))
    });

static BACKEND_FILE_READ_SLOTS: LazyLock<Arc<tokio::sync::Semaphore>> =
    LazyLock::new(|| Arc::new(tokio::sync::Semaphore::new(MAX_INFLIGHT_BACKEND_FILE_READS)));

static BACKEND_SYMLINK_READ_SLOTS: LazyLock<Arc<tokio::sync::Semaphore>> = LazyLock::new(|| {
    Arc::new(tokio::sync::Semaphore::new(
        MAX_INFLIGHT_BACKEND_SYMLINK_READS,
    ))
});

#[derive(Clone, Copy)]
enum BackendReadKind {
    Tree,
    Commit,
    File,
    Symlink,
}

#[derive(Clone, Copy)]
pub(super) enum IsolatedReadKind {
    Tree,
    Commit,
    File,
    Symlink,
    Operation,
    OperationPrefix,
    Index,
}

impl IsolatedReadKind {
    fn label(self) -> &'static str {
        match self {
            Self::Tree => "tree",
            Self::Commit => "commit",
            Self::File => "file",
            Self::Symlink => "symlink",
            Self::Operation => "operation",
            Self::OperationPrefix => "operation prefix",
            Self::Index => "index",
        }
    }

    fn context(self) -> &'static str {
        match self {
            Self::Tree => "server backend read_tree",
            Self::Commit => "server backend read_commit",
            Self::File => "server backend read_file",
            Self::Symlink => "server backend read_symlink",
            Self::Operation => "server op_store read_operation",
            Self::OperationPrefix => "server op_store resolve_operation_id_prefix",
            Self::Index => "server index read_commit_node",
        }
    }
}

/// Non-blocking cancellation probe passed into isolated metadata fetch closures so multi-step
/// cold-init lookups can skip the second DB query if the caller already dropped the outer future.
pub(super) struct ReadCancelToken {
    rx: Option<tokio::sync::oneshot::Receiver<()>>,
    cancelled: bool,
}

impl ReadCancelToken {
    fn never() -> Self {
        Self {
            rx: None,
            cancelled: false,
        }
    }

    fn from_rx(rx: tokio::sync::oneshot::Receiver<()>) -> Self {
        Self {
            rx: Some(rx),
            cancelled: false,
        }
    }

    pub(super) fn is_cancelled(&mut self) -> bool {
        if self.cancelled {
            return true;
        }
        let Some(rx) = self.rx.as_mut() else {
            return false;
        };
        match rx.try_recv() {
            Err(tokio::sync::oneshot::error::TryRecvError::Empty) => false,
            Ok(()) | Err(tokio::sync::oneshot::error::TryRecvError::Closed) => {
                self.rx = None;
                self.cancelled = true;
                true
            }
        }
    }
}

#[derive(Clone, Copy)]
enum ReadTimeout {
    RpcDeadline(Instant),
    DetachedCap(Option<tokio::time::Instant>),
}

async fn acquire_read_slot<E, MapErr>(
    kind: IsolatedReadKind,
    slots: &Arc<tokio::sync::Semaphore>,
    timeout: ReadTimeout,
    map_store_err: MapErr,
) -> Result<tokio::sync::OwnedSemaphorePermit, E>
where
    MapErr: Fn(StoreError) -> E + Copy,
{
    let label = kind.label();
    match timeout {
        ReadTimeout::RpcDeadline(d) => {
            if d <= Instant::now() {
                return Err(map_store_err(StoreError::DeadlineExceeded(format!(
                    "gRPC deadline expired waiting for {label} read slot"
                ))));
            }
            match tokio::time::timeout_at(
                tokio::time::Instant::from_std(d),
                Arc::clone(slots).acquire_owned(),
            )
            .await
            {
                Ok(Ok(permit)) => Ok(permit),
                Ok(Err(_)) => Err(map_store_err(StoreError::Unavailable(format!(
                    "{label} read concurrency limiter closed"
                )))),
                Err(_) => Err(map_store_err(StoreError::DeadlineExceeded(format!(
                    "gRPC deadline exceeded waiting for {label} read slot"
                )))),
            }
        }
        ReadTimeout::DetachedCap(Some(d)) => {
            if d <= tokio::time::Instant::now() {
                return Err(map_store_err(StoreError::Unavailable(format!(
                    "detached backend {label} read timed out waiting for slot"
                ))));
            }
            match tokio::time::timeout_at(d, Arc::clone(slots).acquire_owned()).await {
                Ok(Ok(permit)) => Ok(permit),
                Ok(Err(_)) => Err(map_store_err(StoreError::Unavailable(format!(
                    "{label} read concurrency limiter closed"
                )))),
                Err(_) => Err(map_store_err(StoreError::Unavailable(format!(
                    "detached backend {label} read timed out waiting for slot"
                )))),
            }
        }
        ReadTimeout::DetachedCap(None) => Arc::clone(slots).acquire_owned().await.map_err(|_| {
            map_store_err(StoreError::Unavailable(format!(
                "{label} read concurrency limiter closed"
            )))
        }),
    }
}

/// Runs a metadata storage lookup (`read_tree`, `read_commit`, `read_file` metadata,
/// `read_symlink`, `read_operation`, or [`ServerIndex`](super::ServerIndex) commit-graph reads)
/// on an isolated Tokio task behind `slots` so paused or early-dropped `jj_lib` streams cannot
/// pin or evict pooled DB connections. Falls back to inline execution when no Tokio runtime is
/// active.
pub(super) async fn run_isolated_metadata_read<T, E, MakeFetch, Fut, MapErr>(
    kind: IsolatedReadKind,
    slots: &Arc<tokio::sync::Semaphore>,
    detached_cached_read_deadline: bool,
    detached_read_timeout: Duration,
    map_store_err: MapErr,
    make_fetch: MakeFetch,
) -> Result<T, E>
where
    T: Send + 'static,
    E: Send + 'static,
    MakeFetch: FnOnce(ReadCancelToken) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<T, E>> + Send + 'static,
    MapErr: Fn(StoreError) -> E + Copy + Send + Sync + 'static,
{
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        let fetch = make_fetch(ReadCancelToken::never());
        return if detached_cached_read_deadline {
            crate::resilience::with_rpc_deadline(None, fetch).await
        } else {
            fetch.await
        };
    };

    let label = kind.label();
    let context = kind.context();
    let rpc_deadline = if detached_cached_read_deadline {
        None
    } else {
        crate::resilience::current_rpc_deadline()
    };
    if rpc_deadline.is_some_and(|d| d <= Instant::now()) {
        return Err(map_store_err(StoreError::DeadlineExceeded(format!(
            "gRPC deadline expired before reading {label}"
        ))));
    }

    let timeout = match rpc_deadline {
        Some(d) => ReadTimeout::RpcDeadline(d),
        None => {
            ReadTimeout::DetachedCap(tokio::time::Instant::now().checked_add(detached_read_timeout))
        }
    };
    let metrics = crate::resilience::current_rpc_metrics();
    let panic_metrics = metrics.clone();
    let join_metrics = metrics.clone();
    let span = tracing::Span::current();
    let slots = Arc::clone(slots);

    // Dropping `cancel_tx` cancels the task if it is still queued on `slots` (or between cold-init
    // DB steps), while an already-started metadata fetch runs to completion (bounded by `timeout`)
    // so pooled DB connections finish cleanly instead of tripping `EvictOnIncomplete` when a
    // stream pauses or breaks early.
    let (cancel_tx, mut cancel_rx) = tokio::sync::oneshot::channel::<()>();
    let join = handle.spawn(
        async move {
            let permit = tokio::select! {
                biased;
                _ = &mut cancel_rx => {
                    return Err(map_store_err(StoreError::Unavailable(format!(
                        "{label} read cancelled before starting"
                    ))));
                }
                permit_res = acquire_read_slot(kind, &slots, timeout, map_store_err) => permit_res?,
            };
            let mut cancel = ReadCancelToken::from_rx(cancel_rx);
            if cancel.is_cancelled() {
                drop(permit);
                return Err(map_store_err(StoreError::Unavailable(format!(
                    "{label} read cancelled before starting"
                ))));
            }
            let outcome = std::panic::AssertUnwindSafe(crate::resilience::with_rpc_context(
                rpc_deadline,
                metrics,
                async move {
                    match timeout {
                        ReadTimeout::RpcDeadline(d) => {
                            if d <= Instant::now() {
                                return Err(map_store_err(StoreError::DeadlineExceeded(format!(
                                    "gRPC deadline expired before reading {label}"
                                ))));
                            }
                            let fetch = make_fetch(cancel);
                            match tokio::time::timeout_at(tokio::time::Instant::from_std(d), fetch)
                                .await
                            {
                                Ok(res) => res,
                                Err(_) => Err(map_store_err(StoreError::DeadlineExceeded(
                                    format!("gRPC deadline exceeded reading {label}"),
                                ))),
                            }
                        }
                        ReadTimeout::DetachedCap(Some(d)) => {
                            if d <= tokio::time::Instant::now() {
                                return Err(map_store_err(StoreError::Unavailable(format!(
                                    "detached backend {label} read timed out"
                                ))));
                            }
                            let fetch = make_fetch(cancel);
                            match tokio::time::timeout_at(d, fetch).await {
                                Ok(res) => res,
                                Err(_) => Err(map_store_err(StoreError::Unavailable(format!(
                                    "detached backend {label} read timed out"
                                )))),
                            }
                        }
                        ReadTimeout::DetachedCap(None) => make_fetch(cancel).await,
                    }
                },
            ))
            .catch_unwind()
            .await;
            match outcome {
                Ok(res) => {
                    drop(permit);
                    res
                }
                Err(payload) => {
                    crate::resilience::record_panic_with_fallback(panic_metrics.as_ref());
                    drop(permit);
                    let summary = crate::resilience::extract_panic_summary(&*payload);
                    tracing::error!(
                        context,
                        panic_summary = %summary,
                        "Caught panic in server metadata read worker task"
                    );
                    Err(map_store_err(StoreError::Backend(format!(
                        "{label} read worker task panicked"
                    ))))
                }
            }
        }
        .instrument(span),
    );
    let join_res = join.await;
    drop(cancel_tx);
    match join_res {
        Ok(res) => res,
        Err(join_err) => {
            let panicked =
                crate::resilience::handle_join_error(context, join_err, join_metrics.as_ref());
            let store_err = if panicked {
                StoreError::Backend(format!("{label} read worker task panicked"))
            } else {
                StoreError::Unavailable(format!("{label} read worker task cancelled"))
            };
            Err(map_store_err(store_err))
        }
    }
}

async fn resolve_project_id_cell<'a>(
    store: &CompositeStore,
    repo_id: &str,
    project_id_cell: &'a OnceLock<String>,
    action: &str,
) -> BackendResult<&'a str> {
    if let Some(pid) = project_id_cell.get() {
        return Ok(pid.as_str());
    }
    let resolved = store
        .resolve_repo_project(repo_id, action)
        .await
        .map_err(|e| BackendError::Other(e.into()))?;
    Ok(project_id_cell.get_or_init(|| resolved).as_str())
}

fn map_file_store_err(id: &FileId, err: StoreError) -> BackendError {
    match err {
        StoreError::ObjectNotFound { .. } => BackendError::ObjectNotFound {
            object_type: "file".into(),
            hash: id.hex(),
            source: Some(err.into()),
        },
        other => BackendError::Other(other.into()),
    }
}

async fn fetch_blob_record(
    store: &CompositeStore,
    repo_id: &str,
    project_id_cell: &OnceLock<String>,
    id: &FileId,
    mut cancel: ReadCancelToken,
) -> BackendResult<BlobRecord> {
    let project_id =
        resolve_project_id_cell(store, repo_id, project_id_cell, "reading files").await?;
    if cancel.is_cancelled() {
        return Err(BackendError::Other(
            StoreError::Unavailable(
                "file read cancelled before fetching blob metadata".to_string(),
            )
            .into(),
        ));
    }
    store
        .get_blob_record_in_project(project_id, id.as_bytes())
        .await
        .map_err(|e| map_file_store_err(id, e))
}

async fn fetch_symlink(
    store: &CompositeStore,
    repo_id: &str,
    project_id_cell: &OnceLock<String>,
    id: &SymlinkId,
    mut cancel: ReadCancelToken,
) -> BackendResult<String> {
    let project_id =
        resolve_project_id_cell(store, repo_id, project_id_cell, "reading symlinks").await?;
    if cancel.is_cancelled() {
        return Err(BackendError::Other(
            StoreError::Unavailable("symlink read cancelled before fetching symlink".to_string())
                .into(),
        ));
    }
    store
        .get_symlink_in_project(project_id, id.as_bytes())
        .await
        .map_err(|e| match e {
            StoreError::ObjectNotFound { .. } => BackendError::ObjectNotFound {
                object_type: "symlink".into(),
                hash: id.hex(),
                source: Some(e.into()),
            },
            other => BackendError::Other(other.into()),
        })
}

async fn fetch_tree(
    store: &CompositeStore,
    repo_id: &str,
    project_id_cell: &OnceLock<String>,
    id: &TreeId,
    mut cancel: ReadCancelToken,
) -> BackendResult<Vec<jj_server_common::backend::TreeEntry>> {
    let project_id =
        resolve_project_id_cell(store, repo_id, project_id_cell, "reading trees").await?;
    if cancel.is_cancelled() {
        return Err(BackendError::Other(
            StoreError::Unavailable("tree read cancelled before fetching tree".to_string()).into(),
        ));
    }
    store
        .get_tree(project_id, id.as_bytes())
        .await
        .map_err(|e| match e {
            StoreError::ObjectNotFound { .. } => BackendError::ObjectNotFound {
                object_type: "tree".into(),
                hash: id.hex(),
                source: Some(e.into()),
            },
            other => BackendError::Other(other.into()),
        })
}

async fn fetch_commit(
    store: &CompositeStore,
    repo_id: &str,
    project_id_cell: &OnceLock<String>,
    id: &CommitId,
    mut cancel: ReadCancelToken,
) -> BackendResult<jj_server_common::backend::Commit> {
    let project_id =
        resolve_project_id_cell(store, repo_id, project_id_cell, "reading commits").await?;
    if cancel.is_cancelled() {
        return Err(BackendError::Other(
            StoreError::Unavailable("commit read cancelled before fetching commit".to_string())
                .into(),
        ));
    }
    store
        .get_commit(project_id, id.as_bytes())
        .await
        .map_err(|e| match e {
            StoreError::ObjectNotFound { .. } => BackendError::ObjectNotFound {
                object_type: "commit".into(),
                hash: id.hex(),
                source: Some(e.into()),
            },
            other => BackendError::Other(other.into()),
        })
}

pub(super) fn validate_stored_commit(
    id: &CommitId,
    proto_commit: &mut jj_server_common::backend::Commit,
) -> Result<(), StoreError> {
    if !proto_commit.commit_id.is_empty() && proto_commit.commit_id.as_slice() != id.as_bytes() {
        return Err(StoreError::Corruption(format!(
            "stored commit {} has mismatched commit_id {}",
            id.hex(),
            hex::encode(&proto_commit.commit_id)
        )));
    }
    if proto_commit.change_id.len() != jj_server_common::CHANGE_ID_LENGTH {
        return Err(StoreError::Corruption(format!(
            "stored commit {} change_id must be {} bytes (got {} bytes)",
            id.hex(),
            jj_server_common::CHANGE_ID_LENGTH,
            proto_commit.change_id.len()
        )));
    }
    if proto_commit.parent_commit_ids.is_empty() {
        return Err(StoreError::Corruption(format!(
            "stored commit {} parent_commit_ids must not be empty",
            id.hex()
        )));
    }
    for pid in &proto_commit.parent_commit_ids {
        if pid.len() != jj_server_common::COMMIT_ID_LENGTH {
            return Err(StoreError::Corruption(format!(
                "stored commit {} parent_commit_ids entry must be {} bytes (got {} bytes)",
                id.hex(),
                jj_server_common::COMMIT_ID_LENGTH,
                pid.len()
            )));
        }
    }
    if proto_commit.parent_commit_ids.len() > 1
        && proto_commit
            .parent_commit_ids
            .iter()
            .any(|p| p.as_slice() == jj_server_common::ROOT_COMMIT_ID_BYTES)
    {
        return Err(StoreError::Corruption(format!(
            "stored merge commit {} must not reference root commit as a parent",
            id.hex()
        )));
    }
    for pred in &proto_commit.predecessors {
        if pred.len() != jj_server_common::COMMIT_ID_LENGTH {
            return Err(StoreError::Corruption(format!(
                "stored commit {} predecessors entry must be {} bytes (got {} bytes)",
                id.hex(),
                jj_server_common::COMMIT_ID_LENGTH,
                pred.len()
            )));
        }
    }
    let num_trees = proto_commit.root_tree_id.len();
    if num_trees == 0 || num_trees.is_multiple_of(2) {
        return Err(StoreError::Corruption(format!(
            "stored commit {} root_tree_id must have odd non-zero length (got {num_trees})",
            id.hex()
        )));
    }
    for tid in &proto_commit.root_tree_id {
        if tid.len() != jj_server_common::TREE_ID_LENGTH {
            return Err(StoreError::Corruption(format!(
                "stored commit {} root_tree_id entry must be {} bytes (got {} bytes)",
                id.hex(),
                jj_server_common::TREE_ID_LENGTH,
                tid.len()
            )));
        }
    }
    let labels = &proto_commit.conflict_labels;
    let has_non_empty_label = labels.iter().any(|l| !l.is_empty());
    let unlabeled = labels.is_empty()
        || (labels.len() == 1 && labels[0].is_empty())
        || (labels.len() == num_trees && !has_non_empty_label);
    if !unlabeled && (num_trees == 1 || labels.len() != num_trees || !has_non_empty_label) {
        return Err(StoreError::Corruption(format!(
            "stored commit {} conflict_labels must be empty or match root_tree_id length (got {} labels for {num_trees} trees)",
            id.hex(),
            labels.len()
        )));
    }
    if labels.iter().any(|l| l.contains('\n')) {
        return Err(StoreError::Corruption(format!(
            "stored commit {} conflict_labels must not contain newlines",
            id.hex()
        )));
    }
    if unlabeled {
        proto_commit.conflict_labels.clear();
    }
    Ok(())
}

/// Largest total size of the objects one read-only backend keeps in memory ([`ReadOverlay`]).
const READ_OVERLAY_MAX_BYTES: usize = 64 * 1024 * 1024;

/// Largest total size of the objects all read-only backends of the process keep in memory. Up to
/// 128 requests read at once, so the bound of each alone would allow 8 GiB.
const READ_OVERLAYS_MAX_TOTAL_BYTES: usize = 512 * 1024 * 1024;

static READ_OVERLAYS_BUDGET: LazyLock<Arc<OverlayBudget>> =
    LazyLock::new(|| Arc::new(OverlayBudget::new(READ_OVERLAYS_MAX_TOTAL_BYTES)));

/// Counted size of a tree entry beside its name: the entry itself (80 bytes) and the separate
/// allocations of its name and ID.
const TREE_ENTRY_BYTES: usize = 160;

/// Most dropped object IDs one [`ReadOverlay`] remembers.
const READ_OVERLAY_MAX_DROPPED: usize = 65_536;

/// Trees, files and symlinks that `jj_lib` writes while only reading, kept in memory instead of
/// the store.
///
/// Reading can write: `Commit::parent_tree` merges the trees of a merge commit's parents and
/// writes the merged trees, and file contents merged on the way, before `show`, `diff` or
/// `log -p` can diff against them. A read grant must not change the store, so a read-only
/// backend computes the same content-addressed ID the store would give each object, keeps the
/// object here, and serves it to the reads that follow. Nothing here is persisted or seen by
/// another backend; commits are still refused. The overlay lives as long as the backend, which is
/// one request: a request that reuses a cached repository gets its own backend. When adding an object would pass
/// [`READ_OVERLAY_MAX_BYTES`], the oldest objects are dropped first: every entry is derived from
/// stored objects, and the next merge that needs it computes it again. A read that still wanted
/// a dropped object, because one merge is larger than the bound, fails with `ReadTooLarge`
/// (see [`ReadOverlay::explain_missing`]). So does adding an object that does not fit, unless the
/// store holds it already: the merged files and trees of a clean merge are stored with the merge
/// commit, so its reads need no room here.
///
/// All overlays share one [`OverlayBudget`]. When it is used up, an overlay drops its own oldest
/// objects, and an object that still does not fit fails like one over the bound.
struct ReadOverlay {
    // A std mutex: held only for map lookups and inserts, never across an await.
    inner: std::sync::Mutex<ReadOverlayInner>,
    budget: Arc<OverlayBudget>,
}

/// How many bytes the overlays that share it hold together.
pub(crate) struct OverlayBudget {
    used: AtomicUsize,
    max: usize,
}

impl OverlayBudget {
    pub(crate) fn new(max: usize) -> Self {
        Self {
            used: AtomicUsize::new(0),
            max,
        }
    }

    fn try_take(&self, size: usize) -> bool {
        self.used
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(size).filter(|sum| *sum <= self.max)
            })
            .is_ok()
    }

    /// Returns bytes taken with [`Self::try_take`].
    fn give_back(&self, size: usize) {
        self.used.fetch_sub(size, Ordering::Relaxed);
    }
}

#[derive(Default)]
struct ReadOverlayInner {
    trees: HashMap<TreeId, Tree>,
    files: HashMap<FileId, Bytes>,
    symlinks: HashMap<SymlinkId, String>,
    bytes: usize,
    /// Every object held, oldest first by the number of its last write, with the size it was
    /// counted at.
    order: BTreeMap<u64, (OverlayKey, usize)>,
    /// The number each object in `order` is held under.
    last_write: HashMap<OverlayKey, u64>,
    next_write: u64,
    /// IDs of dropped objects, to explain a later read that misses them. Cleared at
    /// [`READ_OVERLAY_MAX_DROPPED`]; the read then reports a missing object instead.
    dropped: HashSet<Vec<u8>>,
    /// An object was dropped because the shared budget was used up, not this overlay's bound.
    dropped_for_others: bool,
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum OverlayKey {
    Tree(TreeId),
    File(FileId),
    Symlink(SymlinkId),
}

impl ReadOverlayInner {
    /// Makes an object that was written again the newest, so the merge that wrote it does not lose
    /// it while older objects are still held.
    fn touch(&mut self, key: &OverlayKey) {
        if let Some(entry) = self
            .last_write
            .get(key)
            .and_then(|write| self.order.remove(write))
        {
            self.push_newest(entry);
        }
    }

    fn push_newest(&mut self, entry: (OverlayKey, usize)) {
        self.last_write.insert(entry.0.clone(), self.next_write);
        self.order.insert(self.next_write, entry);
        self.next_write += 1;
    }

    /// Makes room for `size` bytes, dropping the oldest objects if needed, and records `key` as
    /// the newest. The caller inserts the object under the same lock.
    fn reserve(
        &mut self,
        budget: &OverlayBudget,
        key: OverlayKey,
        size: usize,
        what: &str,
    ) -> BackendResult<()> {
        if size > READ_OVERLAY_MAX_BYTES {
            return Err(BackendError::Other(Box::new(StoreError::ReadTooLarge(
                format!(
                    "{what} computed while reading is larger than {READ_OVERLAY_MAX_BYTES} bytes"
                ),
            ))));
        }
        while self.bytes.saturating_add(size) > READ_OVERLAY_MAX_BYTES {
            if !self.drop_oldest(budget) {
                break;
            }
        }
        while !budget.try_take(size) {
            if !self.drop_oldest(budget) {
                return Err(BackendError::Other(Box::new(StoreError::ReadTooLarge(
                    READS_USE_ALL_MEMORY.to_string(),
                ))));
            }
            self.dropped_for_others = true;
        }
        self.bytes += size;
        self.push_newest((key, size));
        Ok(())
    }

    /// Drops the object written longest ago; `false` if there is none.
    fn drop_oldest(&mut self, budget: &OverlayBudget) -> bool {
        let Some((_, (oldest, size))) = self.order.pop_first() else {
            return false;
        };
        self.last_write.remove(&oldest);
        let id = match oldest {
            OverlayKey::Tree(id) => {
                self.trees.remove(&id);
                id.to_bytes()
            }
            OverlayKey::File(id) => {
                self.files.remove(&id);
                id.to_bytes()
            }
            OverlayKey::Symlink(id) => {
                self.symlinks.remove(&id);
                id.to_bytes()
            }
        };
        self.bytes = self.bytes.saturating_sub(size);
        budget.give_back(size);
        if self.dropped.len() >= READ_OVERLAY_MAX_DROPPED {
            self.dropped.clear();
        }
        self.dropped.insert(id);
        true
    }
}

const READS_USE_ALL_MEMORY: &str =
    "other reads use all the memory the server has for merged trees and files; try again later";

impl Drop for ReadOverlay {
    fn drop(&mut self) {
        let inner = self
            .inner
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.budget.give_back(inner.bytes);
    }
}

impl ReadOverlay {
    fn new(budget: Arc<OverlayBudget>) -> Self {
        Self {
            inner: std::sync::Mutex::default(),
            budget,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, ReadOverlayInner> {
        // Every update below leaves the maps consistent, so a poisoned lock is still usable.
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Replaces the store's "not found" for an object this overlay dropped, which the store
    /// never had, with an error that names the cause. Other errors pass through.
    fn explain_missing(&self, id: &[u8], err: BackendError) -> BackendError {
        let inner = self.lock();
        if !matches!(err, BackendError::ObjectNotFound { .. }) || !inner.dropped.contains(id) {
            return err;
        }
        if inner.dropped_for_others {
            return BackendError::Other(Box::new(StoreError::ReadTooLarge(
                READS_USE_ALL_MEMORY.to_string(),
            )));
        }
        BackendError::Other(Box::new(StoreError::ReadTooLarge(format!(
            "this merge is too large to compute with a read grant: its merged trees and files \
             pass {READ_OVERLAY_MAX_BYTES} bytes"
        ))))
    }

    fn put_tree(&self, id: &TreeId, tree: &Tree) -> BackendResult<()> {
        let size = tree
            .entries()
            .map(|e| {
                e.name()
                    .as_internal_str()
                    .len()
                    .saturating_add(TREE_ENTRY_BYTES)
            })
            .fold(64usize, usize::saturating_add);
        let mut inner = self.lock();
        if inner.trees.contains_key(id) {
            inner.touch(&OverlayKey::Tree(id.clone()));
            return Ok(());
        }
        inner.reserve(
            &self.budget,
            OverlayKey::Tree(id.clone()),
            size,
            "a merged tree",
        )?;
        inner.trees.insert(id.clone(), tree.clone());
        Ok(())
    }

    fn put_file(&self, id: &FileId, contents: Bytes) -> BackendResult<()> {
        let mut inner = self.lock();
        if inner.files.contains_key(id) {
            inner.touch(&OverlayKey::File(id.clone()));
            return Ok(());
        }
        inner.reserve(
            &self.budget,
            OverlayKey::File(id.clone()),
            contents.len(),
            "a merged file",
        )?;
        inner.files.insert(id.clone(), contents);
        Ok(())
    }

    fn put_symlink(&self, id: &SymlinkId, target: &str) -> BackendResult<()> {
        let mut inner = self.lock();
        if inner.symlinks.contains_key(id) {
            inner.touch(&OverlayKey::Symlink(id.clone()));
            return Ok(());
        }
        inner.reserve(
            &self.budget,
            OverlayKey::Symlink(id.clone()),
            target.len(),
            "a merged symlink",
        )?;
        inner.symlinks.insert(id.clone(), target.to_owned());
        Ok(())
    }

    fn tree(&self, id: &TreeId) -> Option<Tree> {
        self.lock().trees.get(id).cloned()
    }

    fn file(&self, id: &FileId) -> Option<Bytes> {
        self.lock().files.get(id).cloned()
    }

    fn symlink(&self, id: &SymlinkId) -> Option<String> {
        self.lock().symlinks.get(id).cloned()
    }
}

pub struct ServerBackend {
    store: Arc<CompositeStore>,
    repo_id: String,
    project_id: Arc<OnceLock<String>>,
    tree_read_slots: Arc<tokio::sync::Semaphore>,
    commit_read_slots: Arc<tokio::sync::Semaphore>,
    file_read_slots: Arc<tokio::sync::Semaphore>,
    symlink_read_slots: Arc<tokio::sync::Semaphore>,
    detached_read_timeout: Duration,
    actor_identity: Option<CallerIdentity>,
    detached_cached_read_deadline: bool,
    root_commit_id: CommitId,
    root_change_id: ChangeId,
    empty_tree_id: TreeId,
    /// Set for a context authorized for reads only: commits are refused, and the trees, files
    /// and symlinks `jj_lib` writes while reading go to `read_overlay`, never to the store.
    writes_refused: bool,
    read_overlay: Arc<ReadOverlay>,
}

impl Debug for ServerBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerBackend")
            .field("repo_id", &self.repo_id)
            .field("project_id", &self.project_id.get())
            .finish()
    }
}

impl ServerBackend {
    pub fn new(store: Arc<CompositeStore>, repo_id: String) -> Self {
        Self {
            store,
            repo_id,
            project_id: Arc::new(OnceLock::new()),
            tree_read_slots: Arc::clone(&BACKEND_TREE_READ_SLOTS),
            commit_read_slots: Arc::clone(&BACKEND_COMMIT_READ_SLOTS),
            file_read_slots: Arc::clone(&BACKEND_FILE_READ_SLOTS),
            symlink_read_slots: Arc::clone(&BACKEND_SYMLINK_READ_SLOTS),
            detached_read_timeout: Duration::from_secs(crate::resilience::DEFAULT_RPC_TIMEOUT_SECS),
            actor_identity: None,
            detached_cached_read_deadline: false,
            root_commit_id: CommitId::from_bytes(&jj_server_common::ROOT_COMMIT_ID_BYTES),
            root_change_id: ChangeId::from_bytes(&jj_server_common::ROOT_CHANGE_ID_BYTES),
            empty_tree_id: TreeId::from_hex(jj_server_common::EMPTY_TREE_ID_HEX),
            writes_refused: false,
            read_overlay: Arc::new(ReadOverlay::new(Arc::clone(&READ_OVERLAYS_BUDGET))),
        }
    }

    pub fn with_project(store: Arc<CompositeStore>, repo_id: String, project_id: String) -> Self {
        let cell = OnceLock::new();
        let _ = cell.set(project_id);
        Self {
            store,
            repo_id,
            project_id: Arc::new(cell),
            tree_read_slots: Arc::clone(&BACKEND_TREE_READ_SLOTS),
            commit_read_slots: Arc::clone(&BACKEND_COMMIT_READ_SLOTS),
            file_read_slots: Arc::clone(&BACKEND_FILE_READ_SLOTS),
            symlink_read_slots: Arc::clone(&BACKEND_SYMLINK_READ_SLOTS),
            detached_read_timeout: Duration::from_secs(crate::resilience::DEFAULT_RPC_TIMEOUT_SECS),
            actor_identity: None,
            detached_cached_read_deadline: false,
            root_commit_id: CommitId::from_bytes(&jj_server_common::ROOT_COMMIT_ID_BYTES),
            root_change_id: ChangeId::from_bytes(&jj_server_common::ROOT_CHANGE_ID_BYTES),
            empty_tree_id: TreeId::from_hex(jj_server_common::EMPTY_TREE_ID_HEX),
            writes_refused: false,
            read_overlay: Arc::new(ReadOverlay::new(Arc::clone(&READ_OVERLAYS_BUDGET))),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_tree_read_slots(mut self, slots: Arc<tokio::sync::Semaphore>) -> Self {
        self.tree_read_slots = slots;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_commit_read_slots(mut self, slots: Arc<tokio::sync::Semaphore>) -> Self {
        self.commit_read_slots = slots;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_file_read_slots(mut self, slots: Arc<tokio::sync::Semaphore>) -> Self {
        self.file_read_slots = slots;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_symlink_read_slots(mut self, slots: Arc<tokio::sync::Semaphore>) -> Self {
        self.symlink_read_slots = slots;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_detached_read_timeout(mut self, timeout: Duration) -> Self {
        self.detached_read_timeout = timeout;
        self
    }

    /// Stamps `identity`'s verified actor attribution into `Commit.external_ids` on every
    /// commit this backend writes, matching `WriteCommit` (attribution never enters the Git
    /// SHA-1 commit hash).
    pub fn with_actor_identity(mut self, identity: Option<CallerIdentity>) -> Self {
        self.actor_identity = identity;
        self
    }

    /// For a context whose grant covers reads only: refuses commit writes with an access
    /// denial, and keeps the trees, files and symlinks `jj_lib` writes while reading (merging a
    /// merge commit's parent trees) in memory instead of the store (see [`ReadOverlay`]).
    pub fn refusing_writes(mut self, refuse: bool) -> Self {
        self.writes_refused = refuse;
        self
    }

    /// Counts this backend's merged objects against `budget` instead of the process's.
    #[cfg(test)]
    pub(crate) fn with_overlay_budget(mut self, budget: Arc<OverlayBudget>) -> Self {
        self.read_overlay = Arc::new(ReadOverlay::new(budget));
        self
    }

    async fn stored_blob_record(&self, id: &FileId) -> BackendResult<BlobRecord> {
        let store = Arc::clone(&self.store);
        let repo_id = self.repo_id.clone();
        let project_id_cell = Arc::clone(&self.project_id);
        let file_id = id.clone();
        self.run_isolated_backend_read(BackendReadKind::File, move |cancel| async move {
            fetch_blob_record(&store, &repo_id, &project_id_cell, &file_id, cancel).await
        })
        .await
    }

    async fn stored_symlink(&self, id: &SymlinkId) -> BackendResult<String> {
        let store = Arc::clone(&self.store);
        let repo_id = self.repo_id.clone();
        let project_id_cell = Arc::clone(&self.project_id);
        let symlink_id = id.clone();
        self.run_isolated_backend_read(BackendReadKind::Symlink, move |cancel| async move {
            fetch_symlink(&store, &repo_id, &project_id_cell, &symlink_id, cancel).await
        })
        .await
    }

    async fn stored_tree(
        &self,
        id: &TreeId,
    ) -> BackendResult<Vec<jj_server_common::backend::TreeEntry>> {
        let store = Arc::clone(&self.store);
        let repo_id = self.repo_id.clone();
        let project_id_cell = Arc::clone(&self.project_id);
        let tree_id = id.clone();
        self.run_isolated_backend_read(BackendReadKind::Tree, move |cancel| async move {
            fetch_tree(&store, &repo_id, &project_id_cell, &tree_id, cancel).await
        })
        .await
    }

    fn check_writable(&self, what: &str) -> BackendResult<()> {
        if self.writes_refused {
            return Err(BackendError::Other(Box::new(StoreError::AccessDenied(
                format!("{what} needs a write grant"),
            ))));
        }
        Ok(())
    }

    /// Detaches `RPC_DEADLINE` from `CachedLoader`-backed reads (`read_commit` and `read_tree`)
    /// so a `jj_lib::store::Store` shared across cached `ReadonlyRepo` handles cannot fail one
    /// caller with a concurrent waiter's shorter deadline.
    pub fn with_detached_cached_read_deadline(mut self, detached: bool) -> Self {
        self.detached_cached_read_deadline = detached;
        self
    }

    async fn run_isolated_backend_read<T, MakeFetch, Fut>(
        &self,
        kind: BackendReadKind,
        make_fetch: MakeFetch,
    ) -> BackendResult<T>
    where
        T: Send + 'static,
        MakeFetch: FnOnce(ReadCancelToken) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = BackendResult<T>> + Send + 'static,
    {
        let (isolated_kind, slots, detached_deadline) = match kind {
            BackendReadKind::Tree => (
                IsolatedReadKind::Tree,
                &self.tree_read_slots,
                self.detached_cached_read_deadline,
            ),
            BackendReadKind::Commit => (
                IsolatedReadKind::Commit,
                &self.commit_read_slots,
                self.detached_cached_read_deadline,
            ),
            BackendReadKind::File => (IsolatedReadKind::File, &self.file_read_slots, false),
            BackendReadKind::Symlink => {
                (IsolatedReadKind::Symlink, &self.symlink_read_slots, false)
            }
        };
        run_isolated_metadata_read(
            isolated_kind,
            slots,
            detached_deadline,
            self.detached_read_timeout,
            |e| BackendError::Other(e.into()),
            make_fetch,
        )
        .await
    }

    async fn resolve_project_id(&self, action: &str) -> BackendResult<&str> {
        resolve_project_id_cell(&self.store, &self.repo_id, &self.project_id, action).await
    }

    /// Returns metadata-recorded uncompressed byte lengths for the requested file IDs that exist
    /// in this backend's project, without reading any blob payloads.
    pub async fn get_file_sizes(&self, ids: &[FileId]) -> BackendResult<HashMap<FileId, u64>> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        let project_id = self.resolve_project_id("reading file sizes").await?;
        let raw_ids: Vec<Vec<u8>> = ids.iter().map(|id| id.as_bytes().to_vec()).collect();
        let raw_sizes = self
            .store
            .get_blob_sizes_in_project(project_id, &raw_ids)
            .await
            .map_err(|e| BackendError::Other(e.into()))?;
        Ok(raw_sizes
            .into_iter()
            .map(|(k, v)| (FileId::from_bytes(&k), v))
            .collect())
    }
}

/// `Ok` if the store holds an object that did not fit in the overlay, and `too_large` if not.
fn found_in_store<T>(stored: BackendResult<T>, too_large: BackendError) -> BackendResult<()> {
    match stored {
        Ok(_) => Ok(()),
        Err(BackendError::ObjectNotFound { .. }) => Err(too_large),
        Err(err) => Err(err),
    }
}

/// Adapts a bounded [`CompositeStore::get_file_range_stream`] channel into a streaming
/// `futures::AsyncRead` without buffering the whole blob in memory. Dropping the reader closes
/// the channel so the background producer stops immediately.
struct ChannelBytesReader {
    rx: tokio::sync::mpsc::Receiver<StoreResult<Bytes>>,
    buf: Bytes,
    eof: bool,
}

impl ChannelBytesReader {
    fn new(rx: tokio::sync::mpsc::Receiver<StoreResult<Bytes>>) -> Self {
        Self {
            rx,
            buf: Bytes::new(),
            eof: false,
        }
    }
}

impl futures::AsyncRead for ChannelBytesReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        dst: &mut [u8],
    ) -> Poll<std::io::Result<usize>> {
        if dst.is_empty() {
            return Poll::Ready(Ok(0));
        }
        loop {
            if !self.buf.is_empty() {
                let n = self.buf.len().min(dst.len());
                dst[..n].copy_from_slice(&self.buf[..n]);
                self.buf.advance(n);
                return Poll::Ready(Ok(n));
            }
            if self.eof {
                return Poll::Ready(Ok(0));
            }
            match self.rx.poll_recv(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    self.eof = true;
                    return Poll::Ready(Ok(0));
                }
                Poll::Ready(Some(Ok(chunk))) => {
                    if chunk.is_empty() {
                        continue;
                    }
                    self.buf = chunk;
                }
                Poll::Ready(Some(Err(err))) => {
                    self.eof = true;
                    return Poll::Ready(Err(std::io::Error::other(err)));
                }
            }
        }
    }
}

#[async_trait]
impl Backend for ServerBackend {
    fn name(&self) -> &str {
        "server_backend"
    }

    fn commit_id_length(&self) -> usize {
        jj_server_common::COMMIT_ID_LENGTH
    }

    fn change_id_length(&self) -> usize {
        jj_server_common::CHANGE_ID_LENGTH
    }

    fn root_commit_id(&self) -> &CommitId {
        &self.root_commit_id
    }

    fn root_change_id(&self) -> &ChangeId {
        &self.root_change_id
    }

    fn empty_tree_id(&self) -> &TreeId {
        &self.empty_tree_id
    }

    fn concurrency(&self) -> usize {
        SERVER_BACKEND_CONCURRENCY
    }

    async fn read_file(
        &self,
        _path: &RepoPath,
        id: &FileId,
    ) -> BackendResult<Pin<Box<dyn futures::AsyncRead + Send>>> {
        if self.writes_refused
            && let Some(contents) = self.read_overlay.file(id)
        {
            return Ok(Box::pin(futures::io::Cursor::new(contents)));
        }
        let record = self
            .stored_blob_record(id)
            .await
            .map_err(|e| self.read_overlay.explain_missing(id.as_bytes(), e))?;
        let rx = self
            .store
            .open_blob_record_range_stream(id.as_bytes(), record, 0, None)
            .await
            .map_err(|e| map_file_store_err(id, e))?;
        Ok(Box::pin(ChannelBytesReader::new(rx)))
    }

    async fn write_file(
        &self,
        _path: &RepoPath,
        contents: &mut (dyn futures::AsyncRead + Send + Unpin),
    ) -> BackendResult<FileId> {
        if self.writes_refused {
            let mut buffer = Vec::new();
            // `jj_lib` holds the merged file in memory already, so reading all of it at most
            // doubles that for a moment.
            futures::AsyncReadExt::read_to_end(contents, &mut buffer)
                .await
                .map_err(|e| BackendError::Other(e.into()))?;
            let id = FileId::from_bytes(
                &try_compute_git_blob_hash(&buffer).map_err(|e| BackendError::Other(e.into()))?,
            );
            if let Err(err) = self.read_overlay.put_file(&id, Bytes::from(buffer)) {
                found_in_store(self.stored_blob_record(&id).await, err)?;
            }
            return Ok(id);
        }
        let project_id = self.resolve_project_id("writing files").await?;
        let mut buffer = Vec::new();
        futures::AsyncReadExt::read_to_end(contents, &mut buffer)
            .await
            .map_err(|e| BackendError::Other(e.into()))?;
        let file_id_bytes =
            try_compute_git_blob_hash(&buffer).map_err(|e| BackendError::Other(e.into()))?;
        self.store
            .put_file(project_id, &file_id_bytes, Bytes::from(buffer))
            .await
            .map_err(|e| BackendError::Other(e.into()))?;
        Ok(FileId::from_bytes(&file_id_bytes))
    }

    async fn read_symlink(&self, _path: &RepoPath, id: &SymlinkId) -> BackendResult<String> {
        if self.writes_refused
            && let Some(target) = self.read_overlay.symlink(id)
        {
            return Ok(target);
        }
        self.stored_symlink(id)
            .await
            .map_err(|e| self.read_overlay.explain_missing(id.as_bytes(), e))
    }

    async fn write_symlink(&self, _path: &RepoPath, target: &str) -> BackendResult<SymlinkId> {
        let symlink_id_bytes = try_compute_git_blob_hash(target.as_bytes())
            .map_err(|e| BackendError::Other(e.into()))?;
        if self.writes_refused {
            let id = SymlinkId::from_bytes(&symlink_id_bytes);
            if let Err(err) = self.read_overlay.put_symlink(&id, target) {
                found_in_store(self.stored_symlink(&id).await, err)?;
            }
            return Ok(id);
        }
        let project_id = self.resolve_project_id("writing symlinks").await?;
        self.store
            .put_symlink(project_id, &symlink_id_bytes, target)
            .await
            .map_err(|e| BackendError::Other(e.into()))?;
        Ok(SymlinkId::from_bytes(&symlink_id_bytes))
    }

    async fn read_copy(&self, _id: &CopyId) -> BackendResult<CopyHistory> {
        Err(BackendError::Unsupported("copies not supported".into()))
    }

    async fn write_copy(&self, _contents: &CopyHistory) -> BackendResult<CopyId> {
        self.check_writable("writing copies")?;
        Err(BackendError::Unsupported("copies not supported".into()))
    }

    async fn get_related_copies(&self, _copy_id: &CopyId) -> BackendResult<Vec<RelatedCopy>> {
        Err(BackendError::Unsupported("copies not supported".into()))
    }

    async fn read_tree(&self, _path: &RepoPath, id: &TreeId) -> BackendResult<Tree> {
        if *id == self.empty_tree_id {
            return Ok(Tree::from_sorted_entries(vec![]));
        }
        if self.writes_refused
            && let Some(tree) = self.read_overlay.tree(id)
        {
            return Ok(tree);
        }

        let proto_entries = self
            .stored_tree(id)
            .await
            .map_err(|e| self.read_overlay.explain_missing(id.as_bytes(), e))?;

        let mut jj_entries = Vec::with_capacity(proto_entries.len());
        for entry in proto_entries {
            let (comp, val) = tree_entry_from_proto(entry).map_err(BackendError::Other)?;
            jj_entries.push((comp, val));
        }
        jj_entries.sort_by(|(a, _), (b, _)| a.cmp(b));
        if let Some(dup) = jj_entries.windows(2).find(|w| w[0].0 == w[1].0) {
            return Err(BackendError::Other(
                StoreError::Corruption(format!(
                    "stored tree {} contains duplicate entry {:?}",
                    id.hex(),
                    dup[0].0.as_internal_str()
                ))
                .into(),
            ));
        }
        Ok(Tree::from_sorted_entries(jj_entries))
    }

    async fn write_tree(&self, _path: &RepoPath, tree: &Tree) -> BackendResult<TreeId> {
        if tree.entries().next().is_none() {
            return Ok(self.empty_tree_id.clone());
        }

        let proto_entries: Result<Vec<_>, _> =
            tree.entries().map(|e| tree_entry_to_proto(&e)).collect();
        let proto_entries = proto_entries?;
        let tree_id_bytes =
            compute_git_tree_hash(&proto_entries).map_err(|e| BackendError::Other(e.into()))?;
        if self.writes_refused {
            let id = TreeId::from_bytes(&tree_id_bytes);
            if let Err(err) = self.read_overlay.put_tree(&id, tree) {
                found_in_store(self.stored_tree(&id).await, err)?;
            }
            return Ok(id);
        }
        let project_id = self.resolve_project_id("writing trees").await?;
        self.store
            .put_tree(project_id, &tree_id_bytes, &proto_entries)
            .await
            .map_err(|e| BackendError::Other(e.into()))?;
        Ok(TreeId::from_bytes(&tree_id_bytes))
    }

    async fn read_commit(&self, id: &CommitId) -> BackendResult<Commit> {
        if *id == self.root_commit_id {
            return Ok(make_root_commit(
                self.root_change_id.clone(),
                self.empty_tree_id.clone(),
            ));
        }

        let store = Arc::clone(&self.store);
        let repo_id = self.repo_id.clone();
        let project_id_cell = Arc::clone(&self.project_id);
        let commit_id = id.clone();
        let mut proto_commit = self
            .run_isolated_backend_read(BackendReadKind::Commit, move |cancel| async move {
                fetch_commit(&store, &repo_id, &project_id_cell, &commit_id, cancel).await
            })
            .await?;
        validate_stored_commit(id, &mut proto_commit).map_err(|e| BackendError::Other(e.into()))?;
        commit_from_proto(proto_commit)
    }

    async fn write_commit(
        &self,
        mut commit: Commit,
        sign_with: Option<&mut SigningFn>,
    ) -> BackendResult<(CommitId, Commit)> {
        self.check_writable("writing commits")?;
        if commit.parents.len() > 1
            && commit
                .parents
                .iter()
                .any(|p| p.as_bytes() == jj_server_common::ROOT_COMMIT_ID_BYTES)
        {
            return Err(BackendError::Unsupported(
                "The root commit cannot be a parent of a merge commit".to_string(),
            ));
        }
        let project_id = self.resolve_project_id("writing commits").await?;
        apply_commit_signing(&mut commit, sign_with)?;
        let mut proto_commit = commit_to_proto(&commit);
        apply_commit_actor_attribution(self.actor_identity.as_ref(), &mut proto_commit);
        let commit_id_bytes = verify_or_compute_git_commit_hash(&mut proto_commit)
            .map_err(|e| BackendError::Other(e.into()))?;
        proto_commit.commit_id = commit_id_bytes.clone();
        self.store
            .put_commit(project_id, &commit_id_bytes, &proto_commit)
            .await
            .map_err(|e| BackendError::Other(e.into()))?;
        Ok((CommitId::from_bytes(&commit_id_bytes), commit))
    }

    fn get_copy_records(
        &self,
        _paths: Option<&[RepoPathBuf]>,
        _root: &CommitId,
        _head: &CommitId,
    ) -> BackendResult<BoxStream<'_, BackendResult<CopyRecord>>> {
        Ok(stream::empty().boxed())
    }

    async fn gc(&self, _heads: &[CommitId], _keep_newer: SystemTime) -> BackendResult<()> {
        Ok(())
    }
}
