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

//! Virtual-filesystem-backed `jj-lib` [`WorkingCopy`] implementation (`"jjserver-vfs"`)
//! communicating with `jj-vfs` over its newline-delimited JSON Unix control socket.
//!
//! Enables all upstream `jj` commands (`status`, `diff`, `log`, `new`, `commit`, `rebase`,
//! `resolve`, and multi-way octopus merges `jj new p1 p2 ... pN`) to run lazily on top of a
//! `jj-vfs` FUSE mount with O(dirty files) snapshots and O(1) resolved checkouts.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context as _, Result};
use async_trait::async_trait;
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use futures::io::{AllowStdIo, Cursor};
use futures::StreamExt as _;
use jj_lib::backend::{BackendError, CopyId, TreeId, TreeValue};
use jj_lib::commit::Commit;
use jj_lib::conflict_labels::ConflictLabels;
use jj_lib::conflicts::{
    self, choose_materialized_conflict_marker_len, materialize_merge_result_to_bytes,
    materialize_tree_value, ConflictMarkerStyle, ConflictMaterializeOptions, MaterializedTreeValue,
    MIN_CONFLICT_MARKER_LEN,
};
use jj_lib::lock::FileLock;
use jj_lib::matchers::{EverythingMatcher, Matcher, PrefixMatcher};
use jj_lib::merge::{Merge, SameChange};
use jj_lib::merged_tree::{MergedTree, TreeDiffEntry};
use jj_lib::merged_tree_builder::MergedTreeBuilder;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::OperationId;
use jj_lib::ref_name::{WorkspaceName, WorkspaceNameBuf};
use jj_lib::repo_path::{RepoPath, RepoPathBuf};
use jj_lib::settings::UserSettings;
use jj_lib::store::Store;
use jj_lib::working_copy::{
    CheckoutError, CheckoutStats, LockedWorkingCopy, ResetError, SnapshotError, SnapshotOptions,
    SnapshotStats, UntrackedReason, WorkingCopy, WorkingCopyFactory, WorkingCopyStateError,
};
use jjserver_proto::jjserver::v1::ChangeKind;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::UnixStream;

use crate::config::{non_empty_env, run_on_tokio};

/// Working copy type identifier written to `.jj/working_copy/type`.
pub const JJSERVER_VFS_WC_TYPE: &str = "jjserver-vfs";

/// Persisted working copy state filename inside `.jj/working_copy/`.
pub const VFS_STATE_FILE_NAME: &str = "jjserver_vfs.json";

/// Environment variable overriding the `jj-vfs` Unix control socket path.
pub const VFS_CONTROL_SOCKET_ENV: &str = "JJ_SERVER_VFS_SOCKET";

const LOCK_FILE_NAME: &str = "working_copy.lock";
const VFS_RPC_TIMEOUT: Duration = Duration::from_secs(60);

static TMP_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

fn is_false(v: &bool) -> bool {
    !*v
}

fn default_sparse_patterns() -> Vec<String> {
    vec![String::new()]
}

fn default_overlay_kind() -> i32 {
    ChangeKind::File as i32
}

fn state_err(
    message: impl Into<String>,
    err: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> WorkingCopyStateError {
    WorkingCopyStateError {
        message: message.into(),
        err: err.into(),
    }
}

fn snapshot_other(
    message: impl Into<String>,
    err: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> SnapshotError {
    SnapshotError::Other {
        message: message.into(),
        err: err.into(),
    }
}

fn checkout_other(
    message: impl Into<String>,
    err: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> CheckoutError {
    CheckoutError::Other {
        message: message.into(),
        err: err.into(),
    }
}

fn conflict_marker_style_from_settings(settings: &UserSettings) -> ConflictMarkerStyle {
    settings
        .get("ui.conflict-marker-style")
        .unwrap_or(ConflictMarkerStyle::Diff)
}

/// Wire-level representation of a read-only materialized conflict overlay entry sent in
/// `VfsControlRequest::SwapBase.conflict_overlays`. Matches `jj-vfs/src/control.rs` byte-for-byte.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WireConflictOverlay {
    pub path: String,
    #[serde(default = "default_overlay_kind")]
    pub kind: i32,
    #[serde(default)]
    pub content_b64: String,
    #[serde(default)]
    pub symlink_target: String,
    #[serde(default)]
    pub executable: bool,
    #[serde(default)]
    pub seq: i64,
}

fn deserialize_null_default<'de, D, T>(deserializer: D) -> std::result::Result<T, D::Error>
where
    T: Default + Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

/// Wire-level representation of a dirty overlay entry returned by `jj-vfs` for `snapshot_dirty`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct VfsDirtyEntry {
    pub path: String,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upper_path: Option<String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub size_bytes: u64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub executable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_b64: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub symlink_target: Option<String>,
}

/// Newline-delimited JSON request sent to `jj-vfs` over its Unix control socket.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum VfsControlRequest {
    SnapshotDirty,
    SwapBase {
        tree_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        commit_id: Option<String>,
        #[serde(default)]
        clear_dirty: bool,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        conflict_overlays: Vec<WireConflictOverlay>,
    },
    ClearDirty,
    Status,
    Ping,
}

/// Newline-delimited JSON response returned by `jj-vfs` over its Unix control socket.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct VfsControlResponse {
    pub ok: bool,
    #[serde(default)]
    pub applied_seq: i64,
    #[serde(default)]
    pub pending_paths: usize,
    #[serde(default)]
    pub base_tree_id: Option<String>,
    #[serde(default)]
    pub base_commit_id: Option<String>,
    #[serde(default)]
    pub base_generation: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub dirty_entries: Vec<VfsDirtyEntry>,
    #[serde(default)]
    pub status: Option<serde_json::Value>,
    #[serde(default)]
    pub error: Option<String>,
}

/// Sends one control request to `socket_path` over a Unix stream socket using the shared Tokio
/// reactor (so it works identically under `jj-cli`'s `pollster` executor and inside Tokio tests).
pub async fn send_vfs_control_request(
    socket_path: &Path,
    req: &VfsControlRequest,
) -> Result<VfsControlResponse> {
    let socket = socket_path.to_path_buf();
    let payload = serde_json::to_vec(req).context("encode VfsControlRequest")?;
    run_on_tokio(async move {
        tokio::time::timeout(VFS_RPC_TIMEOUT, async move {
            let stream = UnixStream::connect(&socket)
                .await
                .with_context(|| format!("connect jj-vfs control socket {}", socket.display()))?;
            let (rd, mut wr) = stream.into_split();
            let mut line = payload;
            line.push(b'\n');
            wr.write_all(&line)
                .await
                .context("write VfsControlRequest")?;
            wr.flush().await.context("flush VfsControlRequest")?;

            let mut reader = BufReader::new(rd);
            let mut resp_line = String::new();
            let n = reader
                .read_line(&mut resp_line)
                .await
                .context("read VfsControlResponse")?;
            if n == 0 {
                bail!(
                    "jj-vfs control socket {} closed without replying",
                    socket.display()
                );
            }
            let resp: VfsControlResponse =
                serde_json::from_str(resp_line.trim()).context("decode VfsControlResponse JSON")?;
            Ok(resp)
        })
        .await
        .context("jj-vfs control socket RPC timed out")?
    })
    .await
}

/// On-disk state persisted atomically in `.jj/working_copy/jjserver_vfs.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VfsWorkingCopyState {
    pub workspace_name: String,
    pub operation_id_hex: String,
    /// Ordered list of hex `TreeId` terms representing `Merge<TreeId>` (1 entry for a resolved
    /// tree, or odd length `2k + 1` alternating positive/negative sides for a conflicted tree).
    pub tree_ids: Vec<String>,
    /// Conflict side labels matching `tree_ids` when conflicted; empty when unlabeled.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conflict_labels: Vec<String>,
    /// Recorded conflict marker lengths for currently materialized conflicted paths.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub conflict_marker_lens: BTreeMap<String, usize>,
    pub control_socket: String,
    pub mountpoint: String,
    #[serde(default = "default_sparse_patterns")]
    pub sparse_patterns: Vec<String>,
    /// True after `reset()` / `recover()` until the next `snapshot()` or `check_out()`, so a
    /// subsequent `snapshot()` reconstructs the untouched VFS tree from `jj-vfs`'s `base_tree_id`
    /// plus dirty overlay entries.
    #[serde(default, skip_serializing_if = "is_false")]
    pub reset_pending: bool,
}

impl VfsWorkingCopyState {
    pub fn load(state_path: &Path) -> Result<Self> {
        let path = state_path.join(VFS_STATE_FILE_NAME);
        let raw = fs::read(&path).with_context(|| format!("read {}", path.display()))?;
        let state: Self =
            serde_json::from_slice(&raw).with_context(|| format!("parse {}", path.display()))?;
        state.validate()?;
        Ok(state)
    }

    pub fn save_atomic(&self, state_path: &Path) -> Result<()> {
        self.validate()?;
        fs::create_dir_all(state_path)
            .with_context(|| format!("create {}", state_path.display()))?;
        let final_path = state_path.join(VFS_STATE_FILE_NAME);
        let seq = TMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
        let tmp_path = state_path.join(format!(
            "{VFS_STATE_FILE_NAME}.tmp.{}.{seq}",
            std::process::id()
        ));
        let bytes = serde_json::to_vec_pretty(self).context("serialize VfsWorkingCopyState")?;
        fs::write(&tmp_path, bytes).with_context(|| format!("write {}", tmp_path.display()))?;
        fs::rename(&tmp_path, &final_path).with_context(|| {
            format!("rename {} -> {}", tmp_path.display(), final_path.display())
        })?;
        Ok(())
    }

    pub fn validate(&self) -> Result<()> {
        if self.workspace_name.trim().is_empty() {
            bail!("jjserver_vfs.json: workspace_name must not be empty");
        }
        if self.operation_id_hex.trim().is_empty() {
            bail!("jjserver_vfs.json: operation_id_hex must not be empty");
        }
        if self.tree_ids.is_empty() || self.tree_ids.len().is_multiple_of(2) {
            bail!(
                "jjserver_vfs.json: tree_ids must have odd non-zero length, got {}",
                self.tree_ids.len()
            );
        }
        if !self.conflict_labels.is_empty() && self.conflict_labels.len() != self.tree_ids.len() {
            bail!(
                "jjserver_vfs.json: conflict_labels len {} does not match tree_ids len {}",
                self.conflict_labels.len(),
                self.tree_ids.len()
            );
        }
        Ok(())
    }

    pub fn decode_operation_id(&self) -> Result<OperationId> {
        let bytes = hex::decode(self.operation_id_hex.trim())
            .with_context(|| format!("decode operation_id_hex {:?}", self.operation_id_hex))?;
        Ok(OperationId::from_bytes(&bytes))
    }

    pub fn decode_tree(&self, store: &Arc<Store>) -> Result<MergedTree> {
        let mut ids = Vec::with_capacity(self.tree_ids.len());
        for raw in &self.tree_ids {
            let bytes =
                hex::decode(raw.trim()).with_context(|| format!("decode tree_id {raw:?}"))?;
            ids.push(TreeId::from_bytes(&bytes));
        }
        let merge = Merge::from_vec(ids);
        let labels = ConflictLabels::from_vec(self.conflict_labels.clone());
        if !labels.has_labels() {
            if let Some(resolved_id) = merge.as_resolved() {
                return Ok(MergedTree::resolved(store.clone(), resolved_id.clone()));
            }
        }
        Ok(MergedTree::new(store.clone(), merge, labels))
    }

    pub fn decode_sparse_patterns(&self) -> Result<Vec<RepoPathBuf>> {
        let mut out = Vec::with_capacity(self.sparse_patterns.len());
        for raw in &self.sparse_patterns {
            out.push(
                RepoPathBuf::from_internal_string(raw)
                    .with_context(|| format!("invalid sparse pattern {raw:?}"))?,
            );
        }
        Ok(out)
    }
}

fn encode_tree_ids_and_labels(tree: &MergedTree) -> (Vec<String>, Vec<String>) {
    let ids = tree.tree_ids().iter().map(|id| id.hex()).collect();
    let labels = tree.labels().as_slice().to_vec();
    (ids, labels)
}

fn resolve_control_socket(state_socket: &str) -> Result<PathBuf> {
    if let Some(env_sock) = non_empty_env(VFS_CONTROL_SOCKET_ENV) {
        return Ok(PathBuf::from(env_sock));
    }
    let trimmed = state_socket.trim();
    if trimmed.is_empty() {
        bail!(
            "missing jj-vfs control socket path (set {VFS_CONTROL_SOCKET_ENV} or initialize with \
             --vfs-socket)"
        );
    }
    Ok(PathBuf::from(trimmed))
}

fn sparse_matcher_for(patterns: &[RepoPathBuf]) -> Box<dyn Matcher> {
    if patterns.len() == 1 && patterns[0].is_root() {
        Box::new(EverythingMatcher)
    } else {
        Box::new(PrefixMatcher::new(patterns))
    }
}

fn normalize_dirty_rel_path(raw: &str) -> Option<String> {
    let mut cleaned = raw.trim().trim_start_matches("./");
    while let Some(stripped) = cleaned.strip_prefix('/') {
        cleaned = stripped;
    }
    if cleaned.is_empty() || cleaned == ".jj" || cleaned.starts_with(".jj/") {
        return None;
    }
    Some(cleaned.to_string())
}

fn is_ignored_by_gitignore(
    base_ignores: &jj_lib::gitignore::GitIgnoreFile,
    path: &RepoPath,
) -> bool {
    if base_ignores.matches_file(path) {
        return true;
    }
    for ancestor in path.ancestors().skip(1) {
        if !ancestor.is_root() && base_ignores.matches_dir(ancestor) {
            return true;
        }
    }
    false
}

/// Computes the `jj-vfs` `SwapBase` payload `(base_tree_id_hex, conflict_overlays, marker_lens)`
/// for `new_tree`.
///
/// - When `new_tree` is resolved: strictly O(1) with zero backend reads and empty overlays.
/// - When `new_tree` is conflicted (including multi-way octopus merges): selects the first
///   positive tree as `base_tree_id`, diffs `base_tree_id -> new_tree` via
///   `MergedTree::diff_stream_for_file_system` (skipping identical subtrees in O(1)), and
///   materializes conflicted or differing entries into `WireConflictOverlay` items using
///   upstream `jj_lib::conflicts::materialize_tree_value` + `materialize_merge_result_to_bytes`.
pub async fn build_vfs_base_and_overlays(
    store: &Arc<Store>,
    new_tree: &MergedTree,
    sparse_patterns: &[RepoPathBuf],
    marker_style: ConflictMarkerStyle,
) -> Result<(String, Vec<WireConflictOverlay>, BTreeMap<String, usize>), BackendError> {
    if let Some(resolved_id) = new_tree.tree_ids().as_resolved() {
        return Ok((resolved_id.hex(), Vec::new(), BTreeMap::new()));
    }

    let tree_store = new_tree.store();
    let base_tree_id = new_tree.tree_ids().first().clone();
    let base_merged = MergedTree::resolved(tree_store.clone(), base_tree_id.clone());
    let matcher = sparse_matcher_for(sparse_patterns);

    let mut diff_stream = base_merged
        .diff_stream_for_file_system(new_tree, matcher.as_ref())
        .map(|TreeDiffEntry { path, values }| {
            let store = tree_store.clone();
            let labels = new_tree.labels().clone();
            async move {
                match values {
                    Ok(diff) => {
                        let materialized =
                            materialize_tree_value(&store, &path, diff.after, &labels).await;
                        (path, materialized)
                    }
                    Err(err) => (path, Err(err)),
                }
            }
        })
        .buffered(store.concurrency());

    let mut overlays = Vec::new();
    let mut marker_lens = BTreeMap::new();

    while let Some((path, materialized_res)) = diff_stream.next().await {
        let materialized = materialized_res?;
        let rel_path = path.as_internal_file_string().to_string();
        match materialized {
            MaterializedTreeValue::Absent => {
                overlays.push(WireConflictOverlay {
                    path: rel_path,
                    kind: ChangeKind::Delete as i32,
                    content_b64: String::new(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 0,
                });
            }
            MaterializedTreeValue::File(mut file) => {
                let bytes = file.read_all(&path).await?;
                let kind = if file.executable {
                    ChangeKind::Executable as i32
                } else {
                    ChangeKind::File as i32
                };
                overlays.push(WireConflictOverlay {
                    path: rel_path,
                    kind,
                    content_b64: BASE64.encode(&bytes),
                    symlink_target: String::new(),
                    executable: file.executable,
                    seq: 0,
                });
            }
            MaterializedTreeValue::Symlink { target, .. } => {
                overlays.push(WireConflictOverlay {
                    path: rel_path,
                    kind: ChangeKind::Symlink as i32,
                    content_b64: String::new(),
                    symlink_target: target,
                    executable: false,
                    seq: 0,
                });
            }
            MaterializedTreeValue::FileConflict(file) => {
                let marker_len = choose_materialized_conflict_marker_len(&file.contents);
                let options = ConflictMaterializeOptions {
                    marker_style,
                    marker_len: Some(marker_len),
                    merge: store.merge_options().clone(),
                };
                let contents =
                    materialize_merge_result_to_bytes(&file.contents, &file.labels, &options);
                let executable = file.executable.unwrap_or(false);
                let kind = if executable {
                    ChangeKind::Executable as i32
                } else {
                    ChangeKind::File as i32
                };
                marker_lens.insert(rel_path.clone(), marker_len);
                overlays.push(WireConflictOverlay {
                    path: rel_path,
                    kind,
                    content_b64: BASE64.encode(contents.as_slice()),
                    symlink_target: String::new(),
                    executable,
                    seq: 0,
                });
            }
            MaterializedTreeValue::OtherConflict { id, labels } => {
                let description = id.describe(&labels);
                overlays.push(WireConflictOverlay {
                    path: rel_path,
                    kind: ChangeKind::File as i32,
                    content_b64: BASE64.encode(description.as_bytes()),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 0,
                });
            }
            MaterializedTreeValue::AccessDenied(_)
            | MaterializedTreeValue::GitSubmodule(_)
            | MaterializedTreeValue::Tree(_) => {
                // Non-regular entries cannot be materialized as plain conflict overlay files.
            }
        }
    }

    Ok((base_tree_id.hex(), overlays, marker_lens))
}

fn read_dirty_entry_bytes(entry: &VfsDirtyEntry) -> Result<Vec<u8>> {
    if let Some(upper) = entry
        .upper_path
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return fs::read(upper)
            .with_context(|| format!("read dirty file {} from upper_path {upper}", entry.path));
    }
    if let Some(b64) = entry.content_b64.as_deref() {
        return BASE64
            .decode(b64.trim())
            .with_context(|| format!("decode content_b64 for dirty file {}", entry.path));
    }
    bail!(
        "dirty file entry {:?} missing both upper_path and content_b64",
        entry.path
    );
}

fn dirty_entry_file_size(entry: &VfsDirtyEntry) -> Result<u64> {
    if let Some(upper) = entry
        .upper_path
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if let Ok(meta) = fs::metadata(upper) {
            return Ok(meta.len());
        }
    }
    if entry.size_bytes > 0 {
        return Ok(entry.size_bytes);
    }
    if let Some(b64) = entry.content_b64.as_deref() {
        let bytes = BASE64
            .decode(b64.trim())
            .with_context(|| format!("decode content_b64 for dirty file {}", entry.path))?;
        return Ok(bytes.len() as u64);
    }
    Ok(0)
}

async fn write_dirty_file_to_store(
    store: &Store,
    repo_path: &RepoPath,
    entry: &VfsDirtyEntry,
) -> Result<jj_lib::backend::FileId, SnapshotError> {
    if let Some(upper) = entry
        .upper_path
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let file = File::open(upper)
            .map_err(|err| snapshot_other(format!("Failed to open dirty file {upper}"), err))?;
        let mut reader = AllowStdIo::new(file);
        return Ok(store.write_file(repo_path, &mut reader).await?);
    }
    let bytes = read_dirty_entry_bytes(entry).map_err(|err| {
        snapshot_other(
            format!("Failed to read dirty file bytes for {}", entry.path),
            err.into_boxed_dyn_error(),
        )
    })?;
    let mut cursor = Cursor::new(bytes);
    Ok(store.write_file(repo_path, &mut cursor).await?)
}

/// Factory creating and loading [`JjServerVfsWorkingCopy`] instances (`"jjserver-vfs"`).
#[derive(Clone, Debug, Default)]
pub struct JjServerVfsWorkingCopyFactory {
    default_control_socket: Option<PathBuf>,
}

impl JjServerVfsWorkingCopyFactory {
    pub fn new(default_control_socket: Option<PathBuf>) -> Self {
        Self {
            default_control_socket,
        }
    }
}

impl WorkingCopyFactory for JjServerVfsWorkingCopyFactory {
    fn init_working_copy(
        &self,
        store: Arc<Store>,
        working_copy_path: PathBuf,
        state_path: PathBuf,
        operation_id: OperationId,
        workspace_name: WorkspaceNameBuf,
        settings: &UserSettings,
    ) -> Result<Box<dyn WorkingCopy>, WorkingCopyStateError> {
        let control_socket = self
            .default_control_socket
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned())
            .or_else(|| non_empty_env(VFS_CONTROL_SOCKET_ENV))
            .ok_or_else(|| {
                state_err(
                    "Missing jj-vfs control socket for jjserver-vfs working copy",
                    anyhow::anyhow!("pass --vfs-socket <path> or set {VFS_CONTROL_SOCKET_ENV}")
                        .into_boxed_dyn_error(),
                )
            })?;

        let empty_tree = MergedTree::resolved(store.clone(), store.empty_tree_id().clone());
        let (tree_ids, conflict_labels) = encode_tree_ids_and_labels(&empty_tree);
        let state = VfsWorkingCopyState {
            workspace_name: workspace_name.as_str().to_string(),
            operation_id_hex: operation_id.hex(),
            tree_ids,
            conflict_labels,
            conflict_marker_lens: BTreeMap::new(),
            control_socket: control_socket.clone(),
            mountpoint: working_copy_path.to_string_lossy().into_owned(),
            sparse_patterns: default_sparse_patterns(),
            reset_pending: false,
        };
        state.save_atomic(&state_path).map_err(|e| {
            state_err(
                "Failed to save initial jjserver-vfs working copy state",
                e.into_boxed_dyn_error(),
            )
        })?;

        Ok(Box::new(JjServerVfsWorkingCopy {
            store,
            working_copy_path,
            state_path,
            workspace_name,
            operation_id,
            tree: empty_tree,
            sparse_patterns: vec![RepoPathBuf::root()],
            conflict_marker_lens: BTreeMap::new(),
            control_socket,
            reset_pending: false,
            conflict_marker_style: conflict_marker_style_from_settings(settings),
        }))
    }

    fn load_working_copy(
        &self,
        store: Arc<Store>,
        working_copy_path: PathBuf,
        state_path: PathBuf,
        settings: &UserSettings,
    ) -> Result<Box<dyn WorkingCopy>, WorkingCopyStateError> {
        let wc = JjServerVfsWorkingCopy::load(
            store,
            working_copy_path,
            state_path,
            conflict_marker_style_from_settings(settings),
        )?;
        Ok(Box::new(wc))
    }
}

/// Read-only handle to a `jj-vfs`-backed working copy (`"jjserver-vfs"`).
pub struct JjServerVfsWorkingCopy {
    store: Arc<Store>,
    working_copy_path: PathBuf,
    state_path: PathBuf,
    workspace_name: WorkspaceNameBuf,
    operation_id: OperationId,
    tree: MergedTree,
    sparse_patterns: Vec<RepoPathBuf>,
    conflict_marker_lens: BTreeMap<String, usize>,
    control_socket: String,
    reset_pending: bool,
    conflict_marker_style: ConflictMarkerStyle,
}

impl JjServerVfsWorkingCopy {
    pub fn load(
        store: Arc<Store>,
        working_copy_path: PathBuf,
        state_path: PathBuf,
        conflict_marker_style: ConflictMarkerStyle,
    ) -> Result<Self, WorkingCopyStateError> {
        let state = VfsWorkingCopyState::load(&state_path).map_err(|e| {
            state_err(
                "Failed to load jjserver-vfs working copy state",
                e.into_boxed_dyn_error(),
            )
        })?;
        let operation_id = state.decode_operation_id().map_err(|e| {
            state_err(
                "Invalid operation_id_hex in jjserver_vfs.json",
                e.into_boxed_dyn_error(),
            )
        })?;
        let tree = state.decode_tree(&store).map_err(|e| {
            state_err(
                "Invalid tree_ids in jjserver_vfs.json",
                e.into_boxed_dyn_error(),
            )
        })?;
        let sparse_patterns = state.decode_sparse_patterns().map_err(|e| {
            state_err(
                "Invalid sparse_patterns in jjserver_vfs.json",
                e.into_boxed_dyn_error(),
            )
        })?;
        let workspace_name = WorkspaceNameBuf::from(state.workspace_name);
        Ok(Self {
            store,
            working_copy_path,
            state_path,
            workspace_name,
            operation_id,
            tree,
            sparse_patterns,
            conflict_marker_lens: state.conflict_marker_lens,
            control_socket: state.control_socket,
            reset_pending: state.reset_pending,
            conflict_marker_style,
        })
    }

    pub fn control_socket_path(&self) -> Result<PathBuf> {
        resolve_control_socket(&self.control_socket)
    }

    pub fn working_copy_path(&self) -> &Path {
        &self.working_copy_path
    }
}

#[async_trait(?Send)]
impl WorkingCopy for JjServerVfsWorkingCopy {
    fn name(&self) -> &str {
        JJSERVER_VFS_WC_TYPE
    }

    fn workspace_name(&self) -> &WorkspaceName {
        &self.workspace_name
    }

    fn operation_id(&self) -> &OperationId {
        &self.operation_id
    }

    fn tree(&self) -> Result<&MergedTree, WorkingCopyStateError> {
        Ok(&self.tree)
    }

    fn sparse_patterns(&self) -> Result<&[RepoPathBuf], WorkingCopyStateError> {
        Ok(&self.sparse_patterns)
    }

    async fn start_mutation(&self) -> Result<Box<dyn LockedWorkingCopy>, WorkingCopyStateError> {
        let lock_path = self.state_path.join(LOCK_FILE_NAME);
        let lock = FileLock::lock(lock_path)
            .map_err(|err| state_err("Failed to lock jjserver-vfs working copy", err))?;
        // Reload authoritative state after acquiring lock so concurrent mutations are visible.
        let fresh = Self::load(
            self.store.clone(),
            self.working_copy_path.clone(),
            self.state_path.clone(),
            self.conflict_marker_style,
        )?;
        Ok(Box::new(LockedJjServerVfsWorkingCopy {
            store: fresh.store,
            working_copy_path: fresh.working_copy_path,
            state_path: fresh.state_path,
            workspace_name: fresh.workspace_name,
            old_operation_id: fresh.operation_id,
            old_tree: fresh.tree.clone(),
            tree: fresh.tree,
            sparse_patterns: fresh.sparse_patterns,
            conflict_marker_lens: fresh.conflict_marker_lens,
            control_socket: fresh.control_socket,
            reset_pending: fresh.reset_pending,
            dirty_snapshotted_cleanly: false,
            conflict_marker_style: fresh.conflict_marker_style,
            _lock: lock,
        }))
    }
}

/// Locked handle to a `jj-vfs`-backed working copy during a mutation (`snapshot`, `check_out`,
/// `reset`, `recover`, `finish`).
pub struct LockedJjServerVfsWorkingCopy {
    store: Arc<Store>,
    working_copy_path: PathBuf,
    state_path: PathBuf,
    workspace_name: WorkspaceNameBuf,
    old_operation_id: OperationId,
    old_tree: MergedTree,
    tree: MergedTree,
    sparse_patterns: Vec<RepoPathBuf>,
    conflict_marker_lens: BTreeMap<String, usize>,
    control_socket: String,
    reset_pending: bool,
    /// Set to `true` when `snapshot()` consumed all dirty entries (0 skipped untracked/ignored
    /// files) and wrote `self.tree` to `jj-server`. On `finish()`, atomically persists state and
    /// issues `SwapBase(clear_dirty: true)` so subsequent `jj status` calls hit the O(1) empty
    /// dirty-overlay fast path without duplicate blob uploads. Cleared by `check_out()`, `reset()`,
    /// and `recover()`.
    dirty_snapshotted_cleanly: bool,
    conflict_marker_style: ConflictMarkerStyle,
    _lock: FileLock,
}

impl LockedJjServerVfsWorkingCopy {
    fn effective_socket(&self) -> Result<PathBuf> {
        resolve_control_socket(&self.control_socket)
    }

    async fn resolve_reset_base_tree(&self, vfs_base_hex: Option<&str>) -> MergedTree {
        if let Some(hex_str) = vfs_base_hex.map(str::trim).filter(|s| !s.is_empty()) {
            if let Ok(bytes) = hex::decode(hex_str) {
                let candidate_id = TreeId::from_bytes(&bytes);
                if self
                    .store
                    .get_tree(RepoPathBuf::root(), &candidate_id)
                    .await
                    .is_ok()
                {
                    return MergedTree::resolved(self.store.clone(), candidate_id);
                }
            }
        }
        self.tree.clone()
    }
}

#[async_trait]
impl LockedWorkingCopy for LockedJjServerVfsWorkingCopy {
    fn old_operation_id(&self) -> &OperationId {
        &self.old_operation_id
    }

    fn old_tree(&self) -> &MergedTree {
        &self.old_tree
    }

    async fn snapshot(
        &mut self,
        options: &SnapshotOptions,
    ) -> Result<(MergedTree, SnapshotStats), SnapshotError> {
        let socket = self.effective_socket().map_err(|err| {
            snapshot_other(
                "Failed to resolve jj-vfs control socket",
                err.into_boxed_dyn_error(),
            )
        })?;

        let resp = send_vfs_control_request(&socket, &VfsControlRequest::SnapshotDirty)
            .await
            .map_err(|err| {
                snapshot_other(
                    format!(
                        "Failed to query snapshot_dirty from jj-vfs ({})",
                        socket.display()
                    ),
                    err.into_boxed_dyn_error(),
                )
            })?;
        if !resp.ok {
            let detail = resp
                .error
                .unwrap_or_else(|| "unknown jj-vfs error".to_string());
            return Err(snapshot_other(
                format!("jj-vfs snapshot_dirty failed: {detail}"),
                anyhow::anyhow!(detail).into_boxed_dyn_error(),
            ));
        }

        // O(1) fast path: no dirty entries and no pending `reset()`.
        if resp.dirty_entries.is_empty() && !self.reset_pending {
            return Ok((self.tree.clone(), SnapshotStats::default()));
        }

        let base_tree = if self.reset_pending {
            self.resolve_reset_base_tree(resp.base_tree_id.as_deref())
                .await
        } else {
            self.tree.clone()
        };

        let mut tree_builder = MergedTreeBuilder::new(base_tree.clone());
        let mut stats = SnapshotStats::default();
        let mut has_overrides = false;
        let mut skipped_dirty_count = 0usize;

        for entry in &resp.dirty_entries {
            let Some(rel_path) = normalize_dirty_rel_path(&entry.path) else {
                continue;
            };
            let repo_path_buf = RepoPathBuf::from_internal_string(&rel_path).map_err(|err| {
                snapshot_other(format!("Invalid repo path {rel_path:?} from jj-vfs"), err)
            })?;
            let repo_path = repo_path_buf.as_ref();

            if let Some(progress) = options.progress {
                progress(repo_path);
            }

            let old_value = base_tree.path_value(repo_path).await?;
            let is_tracked = !old_value.is_absent();
            let kind = entry.kind.trim().to_ascii_lowercase();

            match kind.as_str() {
                "delete" => {
                    self.conflict_marker_lens.remove(&rel_path);
                    if is_tracked {
                        tree_builder.set_or_remove(repo_path_buf, Merge::absent());
                        has_overrides = true;
                    }
                }
                "symlink" => {
                    if !is_tracked && !options.force_tracking_matcher.matches(repo_path) {
                        if is_ignored_by_gitignore(&options.base_ignores, repo_path) {
                            skipped_dirty_count += 1;
                            continue;
                        }
                        if !options.start_tracking_matcher.matches(repo_path) {
                            stats
                                .untracked_paths
                                .insert(repo_path_buf, UntrackedReason::FileNotAutoTracked);
                            skipped_dirty_count += 1;
                            continue;
                        }
                    }
                    let target = entry.symlink_target.as_deref().unwrap_or("");
                    let symlink_id = self.store.write_symlink(repo_path, target).await?;
                    self.conflict_marker_lens.remove(&rel_path);
                    let new_val = Merge::normal(TreeValue::Symlink(symlink_id));
                    if new_val != old_value {
                        tree_builder.set_or_remove(repo_path_buf, new_val);
                        has_overrides = true;
                    }
                }
                "file" | "executable" => {
                    let executable = kind == "executable" || entry.executable;
                    if !is_tracked && !options.force_tracking_matcher.matches(repo_path) {
                        if is_ignored_by_gitignore(&options.base_ignores, repo_path) {
                            skipped_dirty_count += 1;
                            continue;
                        }
                        if !options.start_tracking_matcher.matches(repo_path) {
                            stats
                                .untracked_paths
                                .insert(repo_path_buf, UntrackedReason::FileNotAutoTracked);
                            skipped_dirty_count += 1;
                            continue;
                        }
                        let file_size = dirty_entry_file_size(entry).map_err(|err| {
                            snapshot_other(
                                format!("Failed to inspect size of dirty file {rel_path}"),
                                err.into_boxed_dyn_error(),
                            )
                        })?;
                        if file_size > options.max_new_file_size {
                            stats.untracked_paths.insert(
                                repo_path_buf,
                                UntrackedReason::FileTooLarge {
                                    size: file_size,
                                    max_size: options.max_new_file_size,
                                },
                            );
                            skipped_dirty_count += 1;
                            continue;
                        }
                    }

                    if !old_value.is_resolved() {
                        let contents = read_dirty_entry_bytes(entry).map_err(|err| {
                            snapshot_other(
                                format!("Failed to read conflicted dirty file {rel_path}"),
                                err.into_boxed_dyn_error(),
                            )
                        })?;
                        if let Some(old_file_ids) = old_value.to_file_merge() {
                            let copy_id = old_value
                                .to_copy_id_merge()
                                .and_then(|m| {
                                    m.resolve_trivial(SameChange::Accept).cloned().flatten()
                                })
                                .unwrap_or_else(CopyId::placeholder);
                            let marker_len = self
                                .conflict_marker_lens
                                .get(&rel_path)
                                .copied()
                                .unwrap_or(MIN_CONFLICT_MARKER_LEN);
                            let new_file_ids = conflicts::update_from_content(
                                &old_file_ids,
                                &self.store,
                                repo_path,
                                &contents,
                                marker_len,
                            )
                            .await?;
                            match new_file_ids.into_resolved() {
                                Ok(Some(file_id)) => {
                                    self.conflict_marker_lens.remove(&rel_path);
                                    tree_builder.set_or_remove(
                                        repo_path_buf,
                                        Merge::normal(TreeValue::File {
                                            id: file_id,
                                            executable,
                                            copy_id,
                                        }),
                                    );
                                    has_overrides = true;
                                }
                                Ok(None) => {
                                    self.conflict_marker_lens.remove(&rel_path);
                                    tree_builder.set_or_remove(repo_path_buf, Merge::absent());
                                    has_overrides = true;
                                }
                                Err(updated_ids) => {
                                    if updated_ids != old_file_ids {
                                        tree_builder.set_or_remove(
                                            repo_path_buf,
                                            old_value.with_new_file_ids(&updated_ids),
                                        );
                                        has_overrides = true;
                                    }
                                }
                            }
                        } else {
                            // Non-file conflict (e.g. symlink vs file or file vs directory).
                            let expected_desc = old_value.describe(base_tree.labels());
                            if contents != expected_desc.as_bytes() {
                                let mut cursor = Cursor::new(contents);
                                let file_id = self.store.write_file(repo_path, &mut cursor).await?;
                                self.conflict_marker_lens.remove(&rel_path);
                                tree_builder.set_or_remove(
                                    repo_path_buf,
                                    Merge::normal(TreeValue::File {
                                        id: file_id,
                                        executable,
                                        copy_id: CopyId::placeholder(),
                                    }),
                                );
                                has_overrides = true;
                            }
                        }
                    } else {
                        let copy_id = match old_value.as_resolved() {
                            Some(Some(TreeValue::File { copy_id, .. })) => copy_id.clone(),
                            _ => CopyId::placeholder(),
                        };
                        let file_id =
                            write_dirty_file_to_store(&self.store, repo_path, entry).await?;
                        let new_val = Merge::normal(TreeValue::File {
                            id: file_id,
                            executable,
                            copy_id,
                        });
                        if new_val != old_value {
                            tree_builder.set_or_remove(repo_path_buf, new_val);
                            has_overrides = true;
                        }
                    }
                }
                other => {
                    return Err(snapshot_other(
                        format!(
                            "Unsupported dirty entry kind {other:?} for path {:?} from jj-vfs",
                            entry.path
                        ),
                        anyhow::anyhow!("unsupported dirty entry kind {other:?}")
                            .into_boxed_dyn_error(),
                    ));
                }
            }
        }

        let new_tree = if has_overrides {
            tree_builder.write_tree().await?
        } else {
            base_tree
        };
        self.tree = new_tree.clone();
        self.reset_pending = false;
        if skipped_dirty_count == 0 && !resp.dirty_entries.is_empty() {
            self.dirty_snapshotted_cleanly = true;
        }
        Ok((new_tree, stats))
    }

    async fn check_out(&mut self, commit: &Commit) -> Result<CheckoutStats, CheckoutError> {
        let new_tree = commit.tree();
        let socket = self.effective_socket().map_err(|err| {
            checkout_other(
                "Failed to resolve jj-vfs control socket",
                err.into_boxed_dyn_error(),
            )
        })?;

        let (base_tree_id, conflict_overlays, marker_lens) = build_vfs_base_and_overlays(
            &self.store,
            &new_tree,
            &self.sparse_patterns,
            self.conflict_marker_style,
        )
        .await?;

        let req = VfsControlRequest::SwapBase {
            tree_id: base_tree_id,
            commit_id: Some(commit.id().hex()),
            clear_dirty: true,
            conflict_overlays,
        };
        let resp = send_vfs_control_request(&socket, &req)
            .await
            .map_err(|err| {
                checkout_other(
                    format!("Failed to send swap_base to jj-vfs ({})", socket.display()),
                    err.into_boxed_dyn_error(),
                )
            })?;
        if !resp.ok {
            let detail = resp
                .error
                .unwrap_or_else(|| "unknown jj-vfs error".to_string());
            return Err(checkout_other(
                format!("jj-vfs swap_base failed: {detail}"),
                anyhow::anyhow!(detail).into_boxed_dyn_error(),
            ));
        }

        self.tree = new_tree;
        self.conflict_marker_lens = marker_lens;
        self.reset_pending = false;
        self.dirty_snapshotted_cleanly = false;
        Ok(CheckoutStats::default())
    }

    fn rename_workspace(&mut self, new_workspace_name: WorkspaceNameBuf) {
        self.workspace_name = new_workspace_name;
    }

    async fn reset(&mut self, commit: &Commit) -> Result<(), ResetError> {
        self.tree = commit.tree();
        if self.tree.tree_ids().is_resolved() {
            self.conflict_marker_lens.clear();
        }
        self.reset_pending = true;
        self.dirty_snapshotted_cleanly = false;
        Ok(())
    }

    async fn recover(&mut self, commit: &Commit) -> Result<(), ResetError> {
        self.tree = commit.tree();
        if self.tree.tree_ids().is_resolved() {
            self.conflict_marker_lens.clear();
        }
        self.reset_pending = true;
        self.dirty_snapshotted_cleanly = false;
        Ok(())
    }

    fn sparse_patterns(&self) -> Result<&[RepoPathBuf], WorkingCopyStateError> {
        Ok(&self.sparse_patterns)
    }

    async fn set_sparse_patterns(
        &mut self,
        new_sparse_patterns: Vec<RepoPathBuf>,
    ) -> Result<CheckoutStats, CheckoutError> {
        self.sparse_patterns = new_sparse_patterns;
        Ok(CheckoutStats::default())
    }

    async fn finish(
        mut self: Box<Self>,
        operation_id: OperationId,
    ) -> Result<Box<dyn WorkingCopy>, WorkingCopyStateError> {
        // When `snapshot()` cleanly persisted all dirty entries into `self.tree` and no
        // subsequent `check_out()` or `reset()` ran, prepare `SwapBase(clear_dirty: true)` so
        // `jj-vfs` immediately serves the committed tree from `jj-server`/cache with an empty
        // dirty overlay (preserving conflict overlays if `self.tree` still has conflicts).
        let pending_swap = if self.dirty_snapshotted_cleanly {
            let (base_tree_id, conflict_overlays, marker_lens) = build_vfs_base_and_overlays(
                &self.store,
                &self.tree,
                &self.sparse_patterns,
                self.conflict_marker_style,
            )
            .await
            .map_err(|err| {
                state_err(
                    "Failed to prepare jj-vfs base/conflict overlays after snapshot",
                    err,
                )
            })?;
            self.conflict_marker_lens = marker_lens;
            Some((base_tree_id, conflict_overlays))
        } else {
            None
        };

        let (tree_ids, conflict_labels) = encode_tree_ids_and_labels(&self.tree);
        let state = VfsWorkingCopyState {
            workspace_name: self.workspace_name.as_str().to_string(),
            operation_id_hex: operation_id.hex(),
            tree_ids,
            conflict_labels,
            conflict_marker_lens: self.conflict_marker_lens.clone(),
            control_socket: self.control_socket.clone(),
            mountpoint: self.working_copy_path.to_string_lossy().into_owned(),
            sparse_patterns: self
                .sparse_patterns
                .iter()
                .map(|p| p.as_internal_file_string().to_string())
                .collect(),
            reset_pending: self.reset_pending,
        };
        state.save_atomic(&self.state_path).map_err(|e| {
            state_err(
                "Failed to persist jjserver-vfs working copy state",
                e.into_boxed_dyn_error(),
            )
        })?;

        if let Some((base_tree_id, conflict_overlays)) = pending_swap {
            let socket = self.effective_socket().map_err(|e| {
                state_err(
                    "Failed to resolve jj-vfs control socket during finish",
                    e.into_boxed_dyn_error(),
                )
            })?;
            let req = VfsControlRequest::SwapBase {
                tree_id: base_tree_id,
                commit_id: None,
                clear_dirty: true,
                conflict_overlays,
            };
            let resp = send_vfs_control_request(&socket, &req).await.map_err(|e| {
                state_err(
                    format!(
                        "Failed to sync snapshotted tree to jj-vfs ({})",
                        socket.display()
                    ),
                    e.into_boxed_dyn_error(),
                )
            })?;
            if !resp.ok {
                let detail = resp
                    .error
                    .unwrap_or_else(|| "unknown jj-vfs error".to_string());
                return Err(state_err(
                    format!("jj-vfs swap_base after snapshot failed: {detail}"),
                    anyhow::anyhow!(detail).into_boxed_dyn_error(),
                ));
            }
        }

        let wc = JjServerVfsWorkingCopy {
            store: self.store,
            working_copy_path: self.working_copy_path,
            state_path: self.state_path,
            workspace_name: self.workspace_name,
            operation_id,
            tree: self.tree,
            sparse_patterns: self.sparse_patterns,
            conflict_marker_lens: self.conflict_marker_lens,
            control_socket: self.control_socket,
            reset_pending: self.reset_pending,
            conflict_marker_style: self.conflict_marker_style,
        };
        Ok(Box::new(wc))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    use jj_lib::backend::{CommitId, MillisSinceEpoch, Signature, Timestamp};
    use jj_lib::config::{ConfigLayer, ConfigSource, StackedConfig};
    use jj_lib::gitignore::GitIgnoreFile;
    use jj_lib::matchers::{EverythingMatcher, NothingMatcher};
    use jj_lib::merge::Merge;
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;
    use jj_lib::op_store::OperationId;
    use jj_lib::ref_name::WorkspaceNameBuf;
    use jj_lib::repo_path::{RepoPath, RepoPathBuf};
    use jj_lib::settings::UserSettings;
    use jj_lib::signing::Signer;
    use jj_lib::simple_backend::SimpleBackend;
    use jj_lib::store::Store;
    use jj_lib::tree_merge::MergeOptions;
    use jj_lib::working_copy::SnapshotOptions;
    use tempfile::Builder;
    use tokio::io::BufReader;
    use tokio::net::UnixListener;

    use super::*;

    fn scratch_dir(prefix: &str) -> tempfile::TempDir {
        let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let candidate = std::env::temp_dir();
        let base = if candidate.is_absolute() && !candidate.starts_with(&manifest_dir) {
            candidate
        } else {
            PathBuf::from("/tmp")
        };
        fs::create_dir_all(&base).expect("create test scratch dir");
        Builder::new()
            .prefix(prefix)
            .tempdir_in(base)
            .expect("tempdir")
    }

    fn test_user_settings() -> UserSettings {
        let mut cfg = StackedConfig::with_defaults();
        let mut layer = ConfigLayer::empty(ConfigSource::User);
        layer.set_value("user.name", "VFS Test").unwrap();
        layer
            .set_value("user.email", "vfs-test@jjserver.local")
            .unwrap();
        layer.set_value("operation.hostname", "vfs-test").unwrap();
        layer.set_value("operation.username", "vfs-test").unwrap();
        cfg.add_layer(layer);
        UserSettings::from_config(cfg).expect("valid user settings")
    }

    fn init_simple_store(dir: &Path, settings: &UserSettings) -> Arc<Store> {
        let store_path = dir.join("simple-store");
        fs::create_dir_all(&store_path).unwrap();
        let backend = SimpleBackend::init(&store_path);
        let signer = Signer::from_settings(settings).expect("signer");
        let merge_options = MergeOptions::from_settings(settings).expect("merge options");
        Store::new(Box::new(backend), signer, merge_options)
    }

    #[derive(Default)]
    struct MockVfsState {
        base_tree_id: String,
        base_commit_id: Option<String>,
        dirty_entries: Vec<VfsDirtyEntry>,
        conflict_overlays: Vec<WireConflictOverlay>,
        requests: Vec<VfsControlRequest>,
    }

    struct MockVfsServer {
        socket_path: PathBuf,
        state: Arc<Mutex<MockVfsState>>,
        task: tokio::task::JoinHandle<()>,
    }

    impl MockVfsServer {
        async fn start(dir: &Path, initial_base_tree: &str) -> Self {
            let socket_path = dir.join("vfs.sock");
            let listener = UnixListener::bind(&socket_path).expect("bind mock vfs socket");
            let state = Arc::new(Mutex::new(MockVfsState {
                base_tree_id: initial_base_tree.to_string(),
                ..Default::default()
            }));
            let state_clone = state.clone();
            let task = tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        break;
                    };
                    let st = state_clone.clone();
                    tokio::spawn(async move {
                        let (rd, mut wr) = stream.into_split();
                        let mut reader = BufReader::new(rd);
                        let mut line = String::new();
                        if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                            return;
                        }
                        let resp = match serde_json::from_str::<VfsControlRequest>(line.trim()) {
                            Ok(req) => {
                                let mut guard = st.lock().unwrap();
                                guard.requests.push(req.clone());
                                match req {
                                    VfsControlRequest::SnapshotDirty => VfsControlResponse {
                                        ok: true,
                                        applied_seq: 0,
                                        pending_paths: guard.dirty_entries.len(),
                                        base_tree_id: Some(guard.base_tree_id.clone()),
                                        base_commit_id: guard.base_commit_id.clone(),
                                        base_generation: Some(1),
                                        dirty_entries: guard.dirty_entries.clone(),
                                        status: None,
                                        error: None,
                                    },
                                    VfsControlRequest::SwapBase {
                                        tree_id,
                                        commit_id,
                                        clear_dirty,
                                        conflict_overlays,
                                    } => {
                                        if clear_dirty {
                                            guard.dirty_entries.clear();
                                        }
                                        guard.base_tree_id = tree_id.clone();
                                        guard.base_commit_id = commit_id.clone();
                                        guard.conflict_overlays = conflict_overlays;
                                        VfsControlResponse {
                                            ok: true,
                                            applied_seq: 0,
                                            pending_paths: 0,
                                            base_tree_id: Some(tree_id),
                                            base_commit_id: commit_id,
                                            base_generation: Some(2),
                                            dirty_entries: Vec::new(),
                                            status: None,
                                            error: None,
                                        }
                                    }
                                    VfsControlRequest::ClearDirty => {
                                        guard.dirty_entries.clear();
                                        VfsControlResponse {
                                            ok: true,
                                            applied_seq: 0,
                                            pending_paths: 0,
                                            base_tree_id: Some(guard.base_tree_id.clone()),
                                            base_commit_id: guard.base_commit_id.clone(),
                                            base_generation: Some(2),
                                            dirty_entries: Vec::new(),
                                            status: None,
                                            error: None,
                                        }
                                    }
                                    VfsControlRequest::Ping | VfsControlRequest::Status => {
                                        VfsControlResponse {
                                            ok: true,
                                            applied_seq: 0,
                                            pending_paths: 0,
                                            base_tree_id: Some(guard.base_tree_id.clone()),
                                            base_commit_id: guard.base_commit_id.clone(),
                                            base_generation: Some(1),
                                            dirty_entries: Vec::new(),
                                            status: None,
                                            error: None,
                                        }
                                    }
                                }
                            }
                            Err(e) => VfsControlResponse {
                                ok: false,
                                applied_seq: 0,
                                pending_paths: 0,
                                base_tree_id: None,
                                base_commit_id: None,
                                base_generation: None,
                                dirty_entries: Vec::new(),
                                status: None,
                                error: Some(e.to_string()),
                            },
                        };
                        let mut out = serde_json::to_vec(&resp).unwrap();
                        out.push(b'\n');
                        let _ = wr.write_all(&out).await;
                        let _ = wr.flush().await;
                    });
                }
            });
            Self {
                socket_path,
                state,
                task,
            }
        }
    }

    impl Drop for MockVfsServer {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    async fn write_test_commit(
        store: &Arc<Store>,
        parents: Vec<CommitId>,
        tree: MergedTree,
        description: &str,
    ) -> Commit {
        let sig = Signature {
            name: "VFS Test".into(),
            email: "vfs@jjserver.local".into(),
            timestamp: Timestamp {
                timestamp: MillisSinceEpoch(1_700_000_000_000),
                tz_offset: 0,
            },
        };
        let (tree_ids, conflict_labels) = tree.into_tree_ids_and_labels();
        let backend_commit = jj_lib::backend::Commit {
            parents,
            predecessors: vec![],
            root_tree: tree_ids,
            conflict_labels: conflict_labels.into_merge(),
            change_id: jj_lib::backend::ChangeId::new(vec![1u8; 16]),
            description: description.to_string(),
            author: sig.clone(),
            committer: sig,
            secure_sig: None,
        };
        store
            .write_commit(backend_commit, None)
            .await
            .expect("write commit")
    }

    async fn make_tree_from_files(store: &Arc<Store>, files: &[(&str, &[u8], bool)]) -> MergedTree {
        let empty = MergedTree::resolved(store.clone(), store.empty_tree_id().clone());
        let mut builder = MergedTreeBuilder::new(empty);
        for (path, content, exec) in files {
            let rp = RepoPathBuf::from_internal_string(*path).unwrap();
            let mut cursor = Cursor::new(content.to_vec());
            let fid = store.write_file(&rp, &mut cursor).await.unwrap();
            builder.set_or_remove(
                rp,
                Merge::normal(TreeValue::File {
                    id: fid,
                    executable: *exec,
                    copy_id: CopyId::placeholder(),
                }),
            );
        }
        builder.write_tree().await.unwrap()
    }

    fn default_snapshot_options<'a>(
        start_tracking: &'a dyn Matcher,
        force_tracking: &'a dyn Matcher,
    ) -> SnapshotOptions<'a> {
        SnapshotOptions {
            base_ignores: GitIgnoreFile::empty(),
            progress: None,
            start_tracking_matcher: start_tracking,
            force_tracking_matcher: force_tracking,
            max_new_file_size: u64::MAX,
        }
    }

    #[test]
    fn wire_protocol_matches_jj_vfs_json_schema() {
        assert_eq!(
            serde_json::to_string(&VfsControlRequest::SnapshotDirty).unwrap(),
            r#"{"op":"snapshot_dirty"}"#
        );
        assert_eq!(
            serde_json::to_string(&VfsControlRequest::ClearDirty).unwrap(),
            r#"{"op":"clear_dirty"}"#
        );
        let swap = VfsControlRequest::SwapBase {
            tree_id: "a".repeat(40),
            commit_id: Some("b".repeat(40)),
            clear_dirty: true,
            conflict_overlays: vec![WireConflictOverlay {
                path: "src/x.txt".into(),
                kind: ChangeKind::File as i32,
                content_b64: BASE64.encode(b"conflict"),
                symlink_target: String::new(),
                executable: false,
                seq: 0,
            }],
        };
        let encoded = serde_json::to_string(&swap).unwrap();
        let val: serde_json::Value = serde_json::from_str(&encoded).unwrap();
        assert_eq!(val["op"], "swap_base");
        assert_eq!(val["tree_id"], "a".repeat(40));
        assert_eq!(val["commit_id"], "b".repeat(40));
        assert_eq!(val["clear_dirty"], true);
        assert_eq!(val["conflict_overlays"][0]["path"], "src/x.txt");
        assert_eq!(val["conflict_overlays"][0]["kind"], 1);

        // Verify responses from jj-vfs with omitted or explicit-null optional fields parse cleanly.
        let resp_from_vfs: VfsControlResponse = serde_json::from_str(
            r#"{"ok":true,"base_tree_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","dirty_entries":[{"path":"a.txt","kind":"file","upper_path":"/tmp/a.txt","size_bytes":null,"executable":null},{"path":"del.txt","kind":"delete"}]}"#,
        )
        .unwrap();
        assert!(resp_from_vfs.ok);
        assert_eq!(resp_from_vfs.dirty_entries.len(), 2);
        assert_eq!(resp_from_vfs.dirty_entries[0].size_bytes, 0);
        assert!(!resp_from_vfs.dirty_entries[0].executable);
        assert_eq!(resp_from_vfs.dirty_entries[1].kind, "delete");

        let swap_resp: VfsControlResponse = serde_json::from_str(
            r#"{"ok":true,"base_tree_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","dirty_entries":null}"#,
        )
        .unwrap();
        assert!(swap_resp.dirty_entries.is_empty());
    }

    #[tokio::test]
    async fn snapshot_handles_add_modify_exec_symlink_delete_and_syncs_vfs_on_finish() {
        let tmp = scratch_dir("vfs-wc-snap-");
        let settings = test_user_settings();
        let store = init_simple_store(tmp.path(), &settings);
        let server = MockVfsServer::start(tmp.path(), &store.empty_tree_id().hex()).await;

        let wc_dir = tmp.path().join("ws");
        let state_dir = wc_dir.join(".jj/working_copy");
        fs::create_dir_all(&state_dir).unwrap();

        let factory = JjServerVfsWorkingCopyFactory::new(Some(server.socket_path.clone()));
        let op0 = OperationId::from_bytes(&[0u8; 16]);
        let wc = factory
            .init_working_copy(
                store.clone(),
                wc_dir.clone(),
                state_dir.clone(),
                op0.clone(),
                WorkspaceNameBuf::from("default"),
                &settings,
            )
            .unwrap();
        assert_eq!(wc.name(), JJSERVER_VFS_WC_TYPE);

        // 1. O(1) empty snapshot returns immediately without writing a tree or calling swap_base.
        let mut locked = wc.start_mutation().await.unwrap();
        let opts = default_snapshot_options(&EverythingMatcher, &NothingMatcher);
        let (empty_tree, stats) = locked.snapshot(&opts).await.unwrap();
        assert!(stats.untracked_paths.is_empty());
        assert_eq!(
            empty_tree.tree_ids().as_resolved(),
            Some(store.empty_tree_id())
        );
        let wc = locked.finish(op0).await.unwrap();
        {
            let guard = server.state.lock().unwrap();
            assert_eq!(guard.requests.len(), 1);
            assert!(matches!(
                guard.requests[0],
                VfsControlRequest::SnapshotDirty
            ));
        }

        // 2. Dirty file (via upper_path), executable (via content_b64 fallback), symlink, and .jj
        //    entry (defensively ignored).
        let upper_dir = tmp.path().join("upper");
        fs::create_dir_all(upper_dir.join("dir")).unwrap();
        let upper_a = upper_dir.join("dir/a.txt");
        fs::write(&upper_a, b"hello from upper\n").unwrap();

        {
            let mut guard = server.state.lock().unwrap();
            guard.dirty_entries = vec![
                VfsDirtyEntry {
                    path: ".jj/working_copy/jjserver_vfs.json".into(),
                    kind: "file".into(),
                    upper_path: None,
                    size_bytes: 2,
                    executable: false,
                    content_b64: Some(BASE64.encode(b"{}")),
                    symlink_target: None,
                },
                VfsDirtyEntry {
                    path: "dir/a.txt".into(),
                    kind: "file".into(),
                    upper_path: Some(upper_a.to_string_lossy().into_owned()),
                    size_bytes: 17,
                    executable: false,
                    content_b64: None,
                    symlink_target: None,
                },
                VfsDirtyEntry {
                    path: "bin/run.sh".into(),
                    kind: "executable".into(),
                    upper_path: None,
                    size_bytes: 19,
                    executable: true,
                    content_b64: Some(BASE64.encode(b"#!/bin/sh\necho ok\n")),
                    symlink_target: None,
                },
                VfsDirtyEntry {
                    path: "link.txt".into(),
                    kind: "symlink".into(),
                    upper_path: None,
                    size_bytes: 0,
                    executable: false,
                    content_b64: None,
                    symlink_target: Some("dir/a.txt".into()),
                },
            ];
        }

        let op1 = OperationId::from_bytes(&[1u8; 16]);
        let mut locked = wc.start_mutation().await.unwrap();
        let (tree1, _) = locked.snapshot(&opts).await.unwrap();
        assert!(tree1.tree_ids().is_resolved());
        assert!(tree1
            .path_value(
                RepoPath::from_internal_string(".jj/working_copy/jjserver_vfs.json").unwrap()
            )
            .await
            .unwrap()
            .is_absent());
        match tree1
            .path_value(RepoPath::from_internal_string("bin/run.sh").unwrap())
            .await
            .unwrap()
            .into_resolved()
        {
            Ok(Some(TreeValue::File { executable, .. })) => assert!(executable),
            other => panic!("expected executable file, got {other:?}"),
        }
        match tree1
            .path_value(RepoPath::from_internal_string("link.txt").unwrap())
            .await
            .unwrap()
            .into_resolved()
        {
            Ok(Some(TreeValue::Symlink(id))) => {
                let target = store
                    .read_symlink(RepoPath::from_internal_string("link.txt").unwrap(), &id)
                    .await
                    .unwrap();
                assert_eq!(target, "dir/a.txt");
            }
            other => panic!("expected symlink, got {other:?}"),
        }
        let wc = locked.finish(op1.clone()).await.unwrap();

        // Finish synced the committed tree to jj-vfs with clear_dirty: true.
        {
            let guard = server.state.lock().unwrap();
            assert!(guard.dirty_entries.is_empty());
            assert_eq!(
                guard.base_tree_id,
                tree1.tree_ids().as_resolved().unwrap().hex()
            );
        }

        // 3. Delete `dir/a.txt` and reload from disk to verify atomic state persistence.
        {
            let mut guard = server.state.lock().unwrap();
            guard.dirty_entries = vec![VfsDirtyEntry {
                path: "dir/a.txt".into(),
                kind: "delete".into(),
                upper_path: None,
                size_bytes: 0,
                executable: false,
                content_b64: None,
                symlink_target: None,
            }];
        }
        drop(wc);
        let reloaded = factory
            .load_working_copy(store.clone(), wc_dir.clone(), state_dir.clone(), &settings)
            .unwrap();
        assert_eq!(reloaded.operation_id(), &op1);
        let op2 = OperationId::from_bytes(&[2u8; 16]);
        let mut locked = reloaded.start_mutation().await.unwrap();
        let (tree2, _) = locked.snapshot(&opts).await.unwrap();
        assert!(tree2
            .path_value(RepoPath::from_internal_string("dir/a.txt").unwrap())
            .await
            .unwrap()
            .is_absent());
        let _wc = locked.finish(op2).await.unwrap();
    }

    #[tokio::test]
    async fn checkout_materializes_multiway_conflicts_and_snapshot_resolves_them() {
        let tmp = scratch_dir("vfs-wc-conflict-");
        let settings = test_user_settings();
        let store = init_simple_store(tmp.path(), &settings);
        let server = MockVfsServer::start(tmp.path(), &store.empty_tree_id().hex()).await;

        let wc_dir = tmp.path().join("ws");
        let state_dir = wc_dir.join(".jj/working_copy");
        fs::create_dir_all(&state_dir).unwrap();

        // Build base + 3 parallel branches creating a 3-way conflict on `shared.txt`,
        // a clean non-overlapping file `p2_only.txt` on branch 2, and a deletion on branch 3.
        let base_tree = make_tree_from_files(
            &store,
            &[
                ("shared.txt", b"line1\nbase\nline3\n", false),
                ("unchanged.txt", b"stay\n", false),
                ("removed_by_p3.txt", b"bye\n", false),
            ],
        )
        .await;
        let t_p1 = make_tree_from_files(
            &store,
            &[
                ("shared.txt", b"line1\np1-edit\nline3\n", false),
                ("unchanged.txt", b"stay\n", false),
                ("removed_by_p3.txt", b"bye\n", false),
            ],
        )
        .await;
        let t_p2 = make_tree_from_files(
            &store,
            &[
                ("shared.txt", b"line1\np2-edit\nline3\n", false),
                ("unchanged.txt", b"stay\n", false),
                ("removed_by_p3.txt", b"bye\n", false),
                ("p2_only.txt", b"added by p2\n", false),
            ],
        )
        .await;
        let t_p3 = make_tree_from_files(
            &store,
            &[
                ("shared.txt", b"line1\np3-edit\nline3\n", false),
                ("unchanged.txt", b"stay\n", false),
            ],
        )
        .await;

        // 3-way merge tree: [p1, base, p2, base, p3]
        let merge_input = Merge::from_vec(vec![
            (t_p1.clone(), "p1".to_string()),
            (base_tree.clone(), "base".to_string()),
            (t_p2.clone(), "p2".to_string()),
            (base_tree.clone(), "base".to_string()),
            (t_p3.clone(), "p3".to_string()),
        ]);
        let conflicted_tree = MergedTree::merge(merge_input).await.unwrap();
        assert!(conflicted_tree.has_conflict());

        let merge_commit = write_test_commit(
            &store,
            vec![store.root_commit_id().clone()],
            conflicted_tree.clone(),
            "3-way octopus merge",
        )
        .await;

        let factory = JjServerVfsWorkingCopyFactory::new(Some(server.socket_path.clone()));
        let op0 = OperationId::from_bytes(&[0u8; 16]);
        let wc = factory
            .init_working_copy(
                store.clone(),
                wc_dir.clone(),
                state_dir.clone(),
                op0,
                WorkspaceNameBuf::from("default"),
                &settings,
            )
            .unwrap();

        // Check out conflicted octopus merge commit -> SwapBase with conflict overlays.
        let mut locked = wc.start_mutation().await.unwrap();
        locked.check_out(&merge_commit).await.unwrap();
        let op1 = OperationId::from_bytes(&[1u8; 16]);
        let wc = locked.finish(op1).await.unwrap();

        let (base_tree_hex, overlays): (String, BTreeMap<String, WireConflictOverlay>) = {
            let guard = server.state.lock().unwrap();
            assert_eq!(
                guard.base_commit_id.as_deref(),
                Some(merge_commit.id().hex().as_str())
            );
            (
                guard.base_tree_id.clone(),
                guard
                    .conflict_overlays
                    .iter()
                    .map(|o| (o.path.clone(), o.clone()))
                    .collect(),
            )
        };
        // `MergedTree::merge()` resolves non-conflicting entries (`p2_only.txt` add and
        // `removed_by_p3.txt` delete) into `base_tree_id` itself, so only truly conflicted
        // paths need overlays.
        let base_id = TreeId::from_bytes(&hex::decode(&base_tree_hex).unwrap());
        let base_root = store.get_tree(RepoPathBuf::root(), &base_id).await.unwrap();
        assert!(
            base_root
                .value(jj_lib::repo_path::RepoPathComponent::new("p2_only.txt").unwrap())
                .is_some(),
            "resolved add p2_only.txt must already exist in base_tree_id"
        );
        assert!(
            base_root
                .value(jj_lib::repo_path::RepoPathComponent::new("removed_by_p3.txt").unwrap())
                .is_none(),
            "resolved delete removed_by_p3.txt must already be absent in base_tree_id"
        );
        // `shared.txt` must carry conflict markers from jj_lib::conflicts; `unchanged.txt` must
        // NOT be in overlays (served lazily from base_tree_id).
        assert!(!overlays.contains_key("unchanged.txt"));
        let shared_ov = overlays
            .get("shared.txt")
            .expect("shared.txt conflict overlay");
        let shared_text =
            String::from_utf8(BASE64.decode(&shared_ov.content_b64).unwrap()).unwrap();
        assert!(
            shared_text.contains("<<<<<<<"),
            "missing conflict markers: {shared_text}"
        );
        assert!(shared_text.contains("p1-edit"));
        assert!(shared_text.contains("p2-edit"));
        assert!(shared_text.contains("p3-edit"));

        // Also verify unsimplified `merge_no_resolve` (where `base_tree_id` is raw `t_p1`) emits
        // overlays for resolved diffs (`p2_only.txt` File and `removed_by_p3.txt` Delete) as well!
        let unsimplified = MergedTree::merge_no_resolve(Merge::from_vec(vec![
            (t_p1.clone(), "p1".to_string()),
            (base_tree.clone(), "base".to_string()),
            (t_p2.clone(), "p2".to_string()),
            (base_tree.clone(), "base".to_string()),
            (t_p3.clone(), "p3".to_string()),
        ]));
        let (raw_base_hex, raw_overlays, _) = build_vfs_base_and_overlays(
            &store,
            &unsimplified,
            &[RepoPathBuf::root()],
            ConflictMarkerStyle::Diff,
        )
        .await
        .unwrap();
        assert_eq!(raw_base_hex, t_p1.tree_ids().as_resolved().unwrap().hex());
        let raw_map: BTreeMap<String, WireConflictOverlay> = raw_overlays
            .into_iter()
            .map(|o| (o.path.clone(), o))
            .collect();
        assert!(!raw_map.contains_key("unchanged.txt"));
        assert!(raw_map.contains_key("shared.txt"));
        assert_eq!(
            BASE64
                .decode(&raw_map.get("p2_only.txt").unwrap().content_b64)
                .unwrap(),
            b"added by p2\n"
        );
        assert_eq!(
            raw_map.get("removed_by_p3.txt").unwrap().kind,
            ChangeKind::Delete as i32
        );

        // Reload working copy from disk to ensure multi-sided tree_ids + conflict_labels persisted.
        drop(wc);
        let wc = factory
            .load_working_copy(store.clone(), wc_dir.clone(), state_dir.clone(), &settings)
            .unwrap();
        assert!(wc.tree().unwrap().has_conflict());
        assert_eq!(
            wc.tree().unwrap().tree_ids_and_labels(),
            conflicted_tree.tree_ids_and_labels()
        );

        // Resolve `shared.txt` in the dirty overlay and snapshot -> conflict cleanly disappears!
        {
            let mut guard = server.state.lock().unwrap();
            guard.dirty_entries = vec![VfsDirtyEntry {
                path: "shared.txt".into(),
                kind: "file".into(),
                upper_path: None,
                size_bytes: 21,
                executable: false,
                content_b64: Some(BASE64.encode(b"line1\nresolved\nline3\n")),
                symlink_target: None,
            }];
        }
        let mut locked = wc.start_mutation().await.unwrap();
        let opts = default_snapshot_options(&EverythingMatcher, &NothingMatcher);
        let (resolved_tree, _) = locked.snapshot(&opts).await.unwrap();
        assert!(
            !resolved_tree.has_conflict(),
            "conflict must be resolved after editing markers"
        );
        assert!(resolved_tree.tree_ids().is_resolved());

        let op2 = OperationId::from_bytes(&[2u8; 16]);
        let _wc = locked.finish(op2).await.unwrap();
        {
            let guard = server.state.lock().unwrap();
            assert!(guard.dirty_entries.is_empty());
            assert!(guard.conflict_overlays.is_empty());
            assert_eq!(
                guard.base_tree_id,
                resolved_tree.tree_ids().as_resolved().unwrap().hex()
            );
        }
    }

    #[tokio::test]
    async fn partial_conflict_resolution_and_custom_marker_len_roundtrip() {
        let tmp = scratch_dir("vfs-wc-partial-");
        let settings = test_user_settings();
        let store = init_simple_store(tmp.path(), &settings);
        let server = MockVfsServer::start(tmp.path(), &store.empty_tree_id().hex()).await;

        let wc_dir = tmp.path().join("ws");
        let state_dir = wc_dir.join(".jj/working_copy");
        fs::create_dir_all(&state_dir).unwrap();

        // Include literal `<<<<<<<` in the file so jj-lib chooses a longer marker length (>7).
        let base_doc = b"<<<<<<< literal header\na-base\nmid1\nmid2\nmid3\nb-base\n";
        let left_doc = b"<<<<<<< literal header\na-left\nmid1\nmid2\nmid3\nb-left\n";
        let right_doc = b"<<<<<<< literal header\na-right\nmid1\nmid2\nmid3\nb-right\n";

        let t_base = make_tree_from_files(&store, &[("doc.md", base_doc, false)]).await;
        let t_left = make_tree_from_files(&store, &[("doc.md", left_doc, false)]).await;
        let t_right = make_tree_from_files(&store, &[("doc.md", right_doc, false)]).await;
        let conflicted = MergedTree::merge(Merge::from_vec(vec![
            (t_left, "left".to_string()),
            (t_base, "base".to_string()),
            (t_right, "right".to_string()),
        ]))
        .await
        .unwrap();
        assert!(conflicted.has_conflict());

        let commit = write_test_commit(
            &store,
            vec![store.root_commit_id().clone()],
            conflicted,
            "two-hunk conflict with literal markers",
        )
        .await;

        let factory = JjServerVfsWorkingCopyFactory::new(Some(server.socket_path.clone()));
        let wc = factory
            .init_working_copy(
                store.clone(),
                wc_dir.clone(),
                state_dir.clone(),
                OperationId::from_bytes(&[0u8; 16]),
                WorkspaceNameBuf::from("default"),
                &settings,
            )
            .unwrap();

        let mut locked = wc.start_mutation().await.unwrap();
        locked.check_out(&commit).await.unwrap();
        let wc = locked
            .finish(OperationId::from_bytes(&[1u8; 16]))
            .await
            .unwrap();

        // Verify persisted conflict_marker_lens recorded > MIN_CONFLICT_MARKER_LEN.
        let persisted = VfsWorkingCopyState::load(&state_dir).unwrap();
        let marker_len = *persisted
            .conflict_marker_lens
            .get("doc.md")
            .expect("recorded marker len");
        assert!(
            marker_len > MIN_CONFLICT_MARKER_LEN,
            "expected marker_len > {MIN_CONFLICT_MARKER_LEN}, got {marker_len}"
        );

        let materialized_bytes = {
            let guard = server.state.lock().unwrap();
            let ov = guard
                .conflict_overlays
                .iter()
                .find(|o| o.path == "doc.md")
                .unwrap();
            BASE64.decode(&ov.content_b64).unwrap()
        };
        let materialized = String::from_utf8(materialized_bytes).unwrap();
        let start_marker = format!("{} conflict 1 of 2", "<".repeat(marker_len));
        let end_marker = format!("{} conflict 1 of 2 ends", ">".repeat(marker_len));
        assert!(
            materialized.contains(&start_marker),
            "expected custom-length start marker {start_marker:?} in:\n{materialized}"
        );

        // Partially resolve ONLY Conflict 1 of 2 (keep Conflict 2 of 2 intact).
        let s_idx = materialized.find(&start_marker).unwrap();
        let e_idx = materialized.find(&end_marker).unwrap();
        let after_end = materialized[e_idx..]
            .find('\n')
            .map(|n| e_idx + n + 1)
            .unwrap();
        let partial = format!(
            "{}a-resolved\n{}",
            &materialized[..s_idx],
            &materialized[after_end..]
        );

        // Reload from disk to verify custom marker_len is loaded from jjserver_vfs.json.
        drop(wc);
        let wc = factory
            .load_working_copy(store.clone(), wc_dir.clone(), state_dir.clone(), &settings)
            .unwrap();
        {
            let mut guard = server.state.lock().unwrap();
            guard.dirty_entries = vec![VfsDirtyEntry {
                path: "doc.md".into(),
                kind: "file".into(),
                upper_path: None,
                size_bytes: partial.len() as u64,
                executable: false,
                content_b64: Some(BASE64.encode(partial.as_bytes())),
                symlink_target: None,
            }];
        }

        let mut locked = wc.start_mutation().await.unwrap();
        let opts = default_snapshot_options(&EverythingMatcher, &NothingMatcher);
        let (partial_tree, _) = locked.snapshot(&opts).await.unwrap();
        assert!(
            partial_tree.has_conflict(),
            "second hunk must remain conflicted"
        );
        let wc = locked
            .finish(OperationId::from_bytes(&[2u8; 16]))
            .await
            .unwrap();

        // Finish must preserve the remaining conflict overlay on jj-vfs!
        let rematerialized = {
            let guard = server.state.lock().unwrap();
            assert_eq!(guard.conflict_overlays.len(), 1);
            String::from_utf8(
                BASE64
                    .decode(&guard.conflict_overlays[0].content_b64)
                    .unwrap(),
            )
            .unwrap()
        };
        assert!(rematerialized.contains("a-resolved"));
        assert!(
            rematerialized.contains("conflict 1 of 1"),
            "expected 1 remaining conflict:\n{rematerialized}"
        );

        // Now resolve the second hunk completely.
        let fully_resolved = b"<<<<<<< literal header\na-resolved\nmid1\nmid2\nmid3\nb-resolved\n";
        {
            let mut guard = server.state.lock().unwrap();
            guard.dirty_entries = vec![VfsDirtyEntry {
                path: "doc.md".into(),
                kind: "file".into(),
                upper_path: None,
                size_bytes: fully_resolved.len() as u64,
                executable: false,
                content_b64: Some(BASE64.encode(fully_resolved)),
                symlink_target: None,
            }];
        }
        let mut locked = wc.start_mutation().await.unwrap();
        let (clean_tree, _) = locked.snapshot(&opts).await.unwrap();
        assert!(!clean_tree.has_conflict());
        assert!(clean_tree.tree_ids().is_resolved());
        let _wc = locked
            .finish(OperationId::from_bytes(&[3u8; 16]))
            .await
            .unwrap();
        {
            let guard = server.state.lock().unwrap();
            assert!(guard.conflict_overlays.is_empty());
            assert!(guard.dirty_entries.is_empty());
        }
    }

    #[tokio::test]
    async fn skipped_untracked_files_and_aborted_mutations_preserve_dirty_overlay() {
        let tmp = scratch_dir("vfs-wc-untracked-");
        let settings = test_user_settings();
        let store = init_simple_store(tmp.path(), &settings);
        let server = MockVfsServer::start(tmp.path(), &store.empty_tree_id().hex()).await;

        let wc_dir = tmp.path().join("ws");
        let state_dir = wc_dir.join(".jj/working_copy");
        fs::create_dir_all(&state_dir).unwrap();

        let factory = JjServerVfsWorkingCopyFactory::new(Some(server.socket_path.clone()));
        let wc = factory
            .init_working_copy(
                store.clone(),
                wc_dir.clone(),
                state_dir.clone(),
                OperationId::from_bytes(&[0u8; 16]),
                WorkspaceNameBuf::from("default"),
                &settings,
            )
            .unwrap();

        // 1. Aborted mutation (dropped without calling finish()) leaves state & VFS untouched.
        {
            let mut guard = server.state.lock().unwrap();
            guard.dirty_entries = vec![VfsDirtyEntry {
                path: "aborted.txt".into(),
                kind: "file".into(),
                upper_path: None,
                size_bytes: 5,
                executable: false,
                content_b64: Some(BASE64.encode(b"hello")),
                symlink_target: None,
            }];
        }
        {
            let mut locked = wc.start_mutation().await.unwrap();
            let opts = default_snapshot_options(&EverythingMatcher, &NothingMatcher);
            let _ = locked.snapshot(&opts).await.unwrap();
            // Intentionally drop `locked` without `finish()`.
        }
        {
            let guard = server.state.lock().unwrap();
            assert_eq!(
                guard.dirty_entries.len(),
                1,
                "aborted snapshot must NOT clear dirty overlay"
            );
        }
        let persisted = VfsWorkingCopyState::load(&state_dir).unwrap();
        assert_eq!(persisted.tree_ids, vec![store.empty_tree_id().hex()]);

        // 2. Untracked file rejected by `max_new_file_size` prevents `clear_dirty: true` on finish.
        {
            let mut guard = server.state.lock().unwrap();
            guard.requests.clear();
            guard.dirty_entries = vec![
                VfsDirtyEntry {
                    path: "small.txt".into(),
                    kind: "file".into(),
                    upper_path: None,
                    size_bytes: 2,
                    executable: false,
                    content_b64: Some(BASE64.encode(b"ok")),
                    symlink_target: None,
                },
                VfsDirtyEntry {
                    path: "huge.bin".into(),
                    kind: "file".into(),
                    upper_path: None,
                    size_bytes: 1024,
                    executable: false,
                    content_b64: Some(BASE64.encode(vec![b'x'; 1024])),
                    symlink_target: None,
                },
            ];
        }
        let mut locked = wc.start_mutation().await.unwrap();
        let mut opts = default_snapshot_options(&EverythingMatcher, &NothingMatcher);
        opts.max_new_file_size = 16;
        let (tree, stats) = locked.snapshot(&opts).await.unwrap();
        assert!(!tree
            .path_value(RepoPath::from_internal_string("small.txt").unwrap())
            .await
            .unwrap()
            .is_absent());
        assert!(tree
            .path_value(RepoPath::from_internal_string("huge.bin").unwrap())
            .await
            .unwrap()
            .is_absent());
        assert!(stats
            .untracked_paths
            .contains_key(RepoPath::from_internal_string("huge.bin").unwrap()));
        let _wc = locked
            .finish(OperationId::from_bytes(&[1u8; 16]))
            .await
            .unwrap();
        {
            let guard = server.state.lock().unwrap();
            assert_eq!(
                guard.dirty_entries.len(),
                2,
                "finish must NOT clear dirty overlay when untracked files were skipped"
            );
            assert!(
                guard.requests.iter().all(|r| !matches!(
                    r,
                    VfsControlRequest::SwapBase {
                        clear_dirty: true,
                        ..
                    }
                )),
                "expected no clear_dirty SwapBase when untracked files remain"
            );
        }
    }

    #[tokio::test]
    async fn reset_preserves_vfs_dirty_state_without_calling_clear_dirty() {
        let tmp = scratch_dir("vfs-wc-reset-");
        let settings = test_user_settings();
        let store = init_simple_store(tmp.path(), &settings);
        let server = MockVfsServer::start(tmp.path(), &store.empty_tree_id().hex()).await;

        let wc_dir = tmp.path().join("ws");
        let state_dir = wc_dir.join(".jj/working_copy");
        fs::create_dir_all(&state_dir).unwrap();

        let tree_a = make_tree_from_files(&store, &[("f.txt", b"v1\n", false)]).await;
        let tree_b = make_tree_from_files(&store, &[("f.txt", b"v2\n", false)]).await;
        let commit_a = write_test_commit(
            &store,
            vec![store.root_commit_id().clone()],
            tree_a.clone(),
            "A",
        )
        .await;
        let commit_b =
            write_test_commit(&store, vec![commit_a.id().clone()], tree_b.clone(), "B").await;

        let factory = JjServerVfsWorkingCopyFactory::new(Some(server.socket_path.clone()));
        let op0 = OperationId::from_bytes(&[0u8; 16]);
        let wc = factory
            .init_working_copy(
                store.clone(),
                wc_dir.clone(),
                state_dir.clone(),
                op0,
                WorkspaceNameBuf::from("default"),
                &settings,
            )
            .unwrap();

        // Checkout commit B so jj-vfs serves tree_b.
        let mut locked = wc.start_mutation().await.unwrap();
        locked.check_out(&commit_b).await.unwrap();
        let wc = locked
            .finish(OperationId::from_bytes(&[1u8; 16]))
            .await
            .unwrap();

        // Add a dirty file, then `reset(&commit_a)`: must NOT clear dirty or call swap_base.
        {
            let mut guard = server.state.lock().unwrap();
            guard.requests.clear();
            guard.dirty_entries = vec![VfsDirtyEntry {
                path: "extra.txt".into(),
                kind: "file".into(),
                upper_path: None,
                size_bytes: 6,
                executable: false,
                content_b64: Some(BASE64.encode(b"extra\n")),
                symlink_target: None,
            }];
        }

        let mut locked = wc.start_mutation().await.unwrap();
        locked.reset(&commit_a).await.unwrap();
        let wc = locked
            .finish(OperationId::from_bytes(&[2u8; 16]))
            .await
            .unwrap();
        assert_eq!(wc.tree().unwrap().tree_ids(), tree_a.tree_ids());
        {
            let guard = server.state.lock().unwrap();
            assert!(
                guard.requests.is_empty(),
                "reset must not call jj-vfs: {:?}",
                guard.requests
            );
            assert_eq!(
                guard.dirty_entries.len(),
                1,
                "reset must not clear dirty entries"
            );
        }

        // Subsequent snapshot sees both B's `f.txt` ("v2") and the untouched dirty `extra.txt`.
        let mut locked = wc.start_mutation().await.unwrap();
        let opts = default_snapshot_options(&EverythingMatcher, &NothingMatcher);
        let (snap_tree, _) = locked.snapshot(&opts).await.unwrap();
        let f_val = snap_tree
            .path_value(RepoPath::from_internal_string("f.txt").unwrap())
            .await
            .unwrap();
        let b_val = tree_b
            .path_value(RepoPath::from_internal_string("f.txt").unwrap())
            .await
            .unwrap();
        assert_eq!(
            f_val, b_val,
            "snapshot after reset must preserve working-copy f.txt"
        );
        assert!(!snap_tree
            .path_value(RepoPath::from_internal_string("extra.txt").unwrap())
            .await
            .unwrap()
            .is_absent());
        let _wc = locked
            .finish(OperationId::from_bytes(&[3u8; 16]))
            .await
            .unwrap();
    }
}
