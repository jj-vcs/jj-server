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

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use jjserver_proto::commit_store::backend::{Commit, TreeEntry};
use jjserver_proto::commit_store::op_store::{Operation, View};
use jjserver_proto::jjserver::v1::ObjectFormat as ProtoObjectFormat;

use crate::auth::acl::ProjectAccessPolicy;
use crate::error_util::StoreResult;

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum ProjectFormat {
    Sha1,
    Sha256,
}

impl ProjectFormat {
    pub fn id_len(self) -> usize {
        match self {
            Self::Sha1 => 20,
            Self::Sha256 => 32,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Sha1 => "sha1",
            Self::Sha256 => "sha256",
        }
    }

    pub fn from_db_str(s: &str) -> Self {
        match s.to_ascii_lowercase().as_str() {
            "sha256" => Self::Sha256,
            _ => Self::Sha1,
        }
    }

    pub fn to_proto(self) -> ProtoObjectFormat {
        match self {
            Self::Sha1 => ProtoObjectFormat::Sha1,
            Self::Sha256 => ProtoObjectFormat::Sha256,
        }
    }

    pub fn from_proto(val: ProtoObjectFormat, default: Self) -> Self {
        match val {
            ProtoObjectFormat::Sha1 => Self::Sha1,
            ProtoObjectFormat::Sha256 => Self::Sha256,
            ProtoObjectFormat::Unspecified => default,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectRecord {
    pub project_id: String,
    pub object_format: ProjectFormat,
    pub created_at_unix_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RepoRecord {
    pub repo_key: Vec<u8>,
    pub repo_id: String,
    pub project_id: String,
    pub created_at_unix_ms: i64,
}

#[derive(Clone, Debug)]
pub struct CommitExtras {
    pub project_id: String,
    pub commit_id: Vec<u8>,
    pub change_id: Vec<u8>,
    pub commit_proto: Commit,
    pub author_repo_id: String,
    pub actor_sub: Option<String>,
    pub actor_uid: Option<String>,
    pub created_at_unix_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WcChangeKind {
    File,
    Executable,
    Symlink,
    Delete,
}

impl WcChangeKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Executable => "executable",
            Self::Symlink => "symlink",
            Self::Delete => "delete",
        }
    }

    pub fn from_db_str(s: &str) -> Option<Self> {
        match s {
            "file" => Some(Self::File),
            "executable" => Some(Self::Executable),
            "symlink" => Some(Self::Symlink),
            "delete" => Some(Self::Delete),
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct PendingWcChange {
    pub path: String,
    pub seq: i64,
    pub kind: WcChangeKind,
    pub object_id: Option<Vec<u8>>,
    pub size_bytes: i64,
}

#[derive(Clone, Debug)]
pub struct WcStateRecord {
    pub wc_key: Vec<u8>,
    pub workspace_id: String,
    pub project_id: String,
    pub repo_id: String,
    pub workspace_name: String,
    pub wc_commit_id: Vec<u8>,
    pub at_op_id: Vec<u8>,
    pub applied_seq: i64,
    pub owner_sub: String,
    pub owner_uid: Option<String>,
    pub updated_at_unix_ms: i64,
}

#[derive(Clone, Debug, Copy)]
pub struct WriteChangesOutcome {
    pub applied_seq: i64,
    pub pending_bytes: i64,
}

pub trait WorkspaceLockGuard: Send + Sync {}

/// Project-scoped immutable Git-compatible object store (`cc_projects`, `cc_repos`, `cc_objects`,
/// `cc_commit_extras`).
#[async_trait]
pub trait ObjectStore: Send + Sync {
    async fn register_project(
        &self,
        project_id: &str,
        format: ProjectFormat,
    ) -> StoreResult<(ProjectRecord, bool)>;

    async fn get_project(&self, project_id: &str) -> StoreResult<Option<ProjectRecord>>;

    async fn ensure_project(&self, project_id: &str) -> StoreResult<ProjectRecord>;

    async fn register_repo(&self, project_id: &str, repo_id: &str) -> StoreResult<RepoRecord>;

    async fn get_repo(&self, repo_id: &str) -> StoreResult<Option<RepoRecord>>;

    async fn delete_repo(&self, project_id: &str, repo_id: &str) -> StoreResult<bool>;

    async fn put_blob(
        &self,
        project_id: &str,
        object_id: &[u8],
        content: &[u8],
        sha256: [u8; 32],
    ) -> StoreResult<()>;

    /// Batched `put_blob` (write-before-publish to S3, then one SQL transaction for all rows).
    async fn put_blobs_batch(
        &self,
        project_id: &str,
        blobs: &[(&[u8], &[u8], [u8; 32])],
    ) -> StoreResult<()> {
        for &(object_id, content, sha256) in blobs {
            self.put_blob(project_id, object_id, content, sha256)
                .await?;
        }
        Ok(())
    }

    async fn get_blob(&self, project_id: &str, object_id: &[u8]) -> StoreResult<Option<Bytes>>;

    /// Reads byte range `[offset, offset + length)` (or `[offset, EOF)` when `length == 0`) of an
    /// immutable blob alongside its total byte size. Returns `Ok(None)` when absent, or
    /// `Ok(Some((Bytes::new(), total_size)))` when `offset >= total_size`.
    async fn get_blob_range(
        &self,
        project_id: &str,
        object_id: &[u8],
        offset: u64,
        length: u64,
    ) -> StoreResult<Option<(Bytes, u64)>> {
        let Some(content) = self.get_blob(project_id, object_id).await? else {
            return Ok(None);
        };
        let total_size = content.len() as u64;
        if offset >= total_size {
            return Ok(Some((Bytes::new(), total_size)));
        }
        let start = offset as usize;
        let end = if length == 0 {
            content.len()
        } else {
            offset.saturating_add(length).min(total_size) as usize
        };
        Ok(Some((content.slice(start..end), total_size)))
    }

    async fn get_blob_digest(
        &self,
        project_id: &str,
        object_id: &[u8],
    ) -> StoreResult<Option<([u8; 32], i64)>>;

    async fn put_symlink(
        &self,
        project_id: &str,
        object_id: &[u8],
        target: &str,
    ) -> StoreResult<()>;

    async fn get_symlink(&self, project_id: &str, object_id: &[u8]) -> StoreResult<Option<String>>;

    async fn put_tree(
        &self,
        project_id: &str,
        object_id: &[u8],
        git_tree_bytes: &[u8],
        entries: &[TreeEntry],
    ) -> StoreResult<()>;

    /// Batched `put_tree` (multi-row SQL `UNNEST` or chunked Spanner mutations).
    async fn put_trees_batch(
        &self,
        project_id: &str,
        trees: &[(&[u8], &[u8], &[TreeEntry])],
    ) -> StoreResult<()> {
        for &(object_id, git_tree_bytes, entries) in trees {
            self.put_tree(project_id, object_id, git_tree_bytes, entries)
                .await?;
        }
        Ok(())
    }

    async fn get_tree(
        &self,
        project_id: &str,
        object_id: &[u8],
    ) -> StoreResult<Option<Vec<TreeEntry>>>;

    async fn put_commit(
        &self,
        project_id: &str,
        object_id: &[u8],
        git_commit_bytes: &[u8],
        extras: &CommitExtras,
    ) -> StoreResult<()>;

    /// Batched `put_commit` (multi-row SQL `UNNEST` transaction or chunked Spanner mutations).
    async fn put_commits_batch(
        &self,
        project_id: &str,
        commits: &[(&[u8], &[u8], &CommitExtras)],
    ) -> StoreResult<()> {
        for &(object_id, git_commit_bytes, extras) in commits {
            self.put_commit(project_id, object_id, git_commit_bytes, extras)
                .await?;
        }
        Ok(())
    }

    async fn get_commit(&self, project_id: &str, object_id: &[u8]) -> StoreResult<Option<Commit>>;

    async fn get_commit_extras(
        &self,
        project_id: &str,
        object_id: &[u8],
    ) -> StoreResult<Option<CommitExtras>>;

    async fn count_commits(&self, project_id: Option<&str>) -> StoreResult<i64>;

    /// Lightweight live connectivity probe (`SELECT 1` on PostgreSQL/SQLite, `Ok(())` on Memory).
    async fn ping(&self) -> StoreResult<()> {
        Ok(())
    }

    /// Returns the shared backing `BlobStore` handle when configured (`PostgresStore`,
    /// `SqliteStore`), allowing stateless chunked uploads to reuse the same store instance.
    fn blob_store_handle(&self) -> Option<Arc<dyn crate::store::blob_store::BlobStore>> {
        None
    }

    /// Returns `true` when [`Self::put_blob_ref`] can insert an already-spilled blob reference
    /// directly without re-reading payload bytes.
    fn supports_blob_ref(&self) -> bool {
        false
    }

    /// Records a metadata-only spilled blob reference in `cc_objects` (`git_bytes = NULL`).
    async fn put_blob_ref(
        &self,
        _project_id: &str,
        _object_id: &[u8],
        _blob_key: &str,
        _size_bytes: u64,
        _sha256: [u8; 32],
    ) -> StoreResult<()> {
        Err(crate::error_util::StoreError::Internal(
            "put_blob_ref is not supported by this object store".into(),
        ))
    }

    /// Returns up to `limit` commit IDs in ascending byte order matching `[low, high)`.
    async fn list_commit_ids_in_range(
        &self,
        _project_id: &str,
        _low: &[u8],
        _high: Option<&[u8]>,
        _limit: usize,
    ) -> StoreResult<Vec<Vec<u8>>> {
        Err(crate::error_util::StoreError::Internal(
            "commit prefix lookup is not supported by this object store".into(),
        ))
    }

    /// Returns distinct ancestor commit IDs reachable from `(project_id, commit_id)` within
    /// `1..=max_depth` parent hops (excluding synthetic root commit IDs).
    async fn graph_commit_ancestors(
        &self,
        project_id: &str,
        commit_id: &[u8],
        max_depth: u32,
    ) -> StoreResult<Vec<Vec<u8>>>;

    /// Returns distinct Git object IDs (subtrees, blobs, symlinks) reachable from
    /// `(project_id, root_tree_id)` within `1..=max_depth` tree-entry hops.
    async fn graph_tree_objects(
        &self,
        project_id: &str,
        root_tree_id: &[u8],
        max_depth: u32,
    ) -> StoreResult<Vec<Vec<u8>>>;

    /// Returns direct stored parent commit IDs of `(project_id, commit_id)` ordered by parent
    /// position (excluding synthetic root commit IDs).
    async fn graph_commit_parents(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> StoreResult<Vec<Vec<u8>>>;
}

/// Repository-scoped operation and view persistence (`cc_operations`, `cc_views`).
#[async_trait]
pub trait OpStore: Send + Sync {
    async fn get_operation(&self, repo_id: &str, op_id: &[u8]) -> StoreResult<Option<Operation>>;

    async fn put_operation(&self, repo_id: &str, op_id: &[u8], op: &Operation) -> StoreResult<()>;

    async fn get_view(&self, repo_id: &str, view_id: &[u8]) -> StoreResult<Option<View>>;

    async fn put_view(&self, repo_id: &str, view_id: &[u8], view: &View) -> StoreResult<()>;

    /// Returns up to `limit` operation IDs in ascending byte order matching `[low, high)`.
    async fn list_operation_ids_in_range(
        &self,
        _repo_id: &str,
        _low: &[u8],
        _high: Option<&[u8]>,
        _limit: usize,
    ) -> StoreResult<Vec<Vec<u8>>> {
        Err(crate::error_util::StoreError::Internal(
            "operation prefix lookup is not supported by this op store".into(),
        ))
    }
}

/// Repository-scoped operation head store (`cc_op_heads`): lock-free additive `update_op_heads`,
/// pure read-only `get_op_heads`, and exact-order CAS `compare_and_swap_op_heads`.
#[async_trait]
pub trait OpHeadsStore: Send + Sync {
    async fn get_op_heads(&self, repo_id: &str) -> StoreResult<Vec<Vec<u8>>>;

    async fn update_op_heads(
        &self,
        repo_id: &str,
        old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> StoreResult<Vec<Vec<u8>>>;

    /// Atomically replaces `expected_heads` with `new_head` only when live `cc_op_heads` match
    /// `expected_heads` in exact ascending lexicographic order. Rejects empty `expected_heads`,
    /// empty head entries, or empty `new_head` with `InvalidArgument`; returns
    /// `SerializationConflict` (gRPC `ABORTED`) on mismatch.
    async fn compare_and_swap_op_heads(
        &self,
        repo_id: &str,
        expected_heads: &[Vec<u8>],
        new_head: &[u8],
    ) -> StoreResult<()>;
}

/// Server-held working copy and workspace state store (`cc_workspaces`, `cc_wc_state`,
/// `cc_wc_changes`).
#[async_trait]
pub trait WorkspaceStore: Send + Sync {
    async fn get_workspace_state(&self, workspace_id: &str) -> StoreResult<Option<WcStateRecord>>;

    async fn upsert_workspace_state(&self, state: &WcStateRecord) -> StoreResult<()>;

    async fn delete_workspace(&self, workspace_id: &str) -> StoreResult<bool>;

    async fn count_active_workspaces(&self, project_id: Option<&str>) -> StoreResult<i64>;

    /// Returns distinct project IDs where `owner_sub` owns active workspaces.
    /// Used on cache miss to enforce consistent cross-replica project affinity for unbound
    /// Substrate actors across all `jj-server` replicas.
    async fn list_projects_for_owner(&self, _owner_sub: &str) -> StoreResult<Vec<String>> {
        Ok(Vec::new())
    }

    async fn write_wc_changes(
        &self,
        workspace_id: &str,
        first_seq: i64,
        entries: &[PendingWcChange],
        max_pending_bytes: i64,
    ) -> StoreResult<WriteChangesOutcome>;

    async fn wait_for_seq(
        &self,
        workspace_id: &str,
        min_seq: i64,
        timeout: Duration,
    ) -> StoreResult<WcStateRecord>;

    async fn lock_workspace(&self, workspace_id: &str) -> StoreResult<Box<dyn WorkspaceLockGuard>>;

    async fn lock_and_get_workspace_state(
        &self,
        workspace_id: &str,
    ) -> StoreResult<Option<(Box<dyn WorkspaceLockGuard>, WcStateRecord)>> {
        let guard = self.lock_workspace(workspace_id).await?;
        Ok(self
            .get_workspace_state(workspace_id)
            .await?
            .map(|s| (guard, s)))
    }

    /// Cross-replica lock for `OpenWorkspace`: ensures first-time workspace creation serializes
    /// even before a `cc_wc_state` row exists in PostgreSQL.
    async fn lock_workspace_for_open(
        &self,
        workspace_id: &str,
        _project_id: &str,
        _repo_id: &str,
        _owner_sub: &str,
        _owner_uid: Option<&str>,
    ) -> StoreResult<Box<dyn WorkspaceLockGuard>> {
        self.lock_workspace(workspace_id).await
    }

    async fn list_pending_changes(&self, workspace_id: &str) -> StoreResult<Vec<PendingWcChange>>;

    async fn commit_workspace_snapshot_and_state(
        &self,
        workspace_id: &str,
        state: &WcStateRecord,
        snapshotted_max_seq: Option<i64>,
    ) -> StoreResult<()>;

    async fn commit_workspace_snapshot_state_and_repo_data(
        &self,
        workspace_id: &str,
        state: &WcStateRecord,
        snapshotted_max_seq: Option<i64>,
        repo_workspace_data: &[u8],
    ) -> StoreResult<()> {
        self.commit_workspace_snapshot_and_state(workspace_id, state, snapshotted_max_seq)
            .await?;
        self.put_repo_workspace_data(&state.repo_id, &state.workspace_name, repo_workspace_data)
            .await
    }

    async fn put_repo_workspace_data(
        &self,
        repo_id: &str,
        workspace_name: &str,
        data: &[u8],
    ) -> StoreResult<()>;

    async fn get_repo_workspace_data(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<Option<Vec<u8>>>;
}

#[derive(Clone)]
pub struct Stores {
    pub objects: Arc<dyn ObjectStore>,
    pub ops: Arc<dyn OpStore>,
    pub op_heads: Arc<dyn OpHeadsStore>,
    pub workspaces: Arc<dyn WorkspaceStore>,
}

/// Immutable set of Git object IDs reachable from a single commit's root tree(s).
#[derive(Clone, Debug, Default)]
pub struct CommitReachableObjects {
    pub root_trees: HashSet<Vec<u8>>,
    pub trees: HashSet<Vec<u8>>,
    pub blobs: HashSet<Vec<u8>>,
    pub symlinks: HashSet<Vec<u8>>,
}

/// Authenticated caller identity extracted by `auth` middleware.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallerIdentity {
    Actor {
        sub: String,
        atespace: String,
        actor_name: String,
        actor_uid: String,
        is_worker_for_actor: bool,
        bound_project: Option<String>,
    },
    ServiceAccount {
        sub: String,
        namespace: String,
        name: String,
    },
    /// Read-only credential scoped to a single immutable `(project_id, commit_id)` pair
    /// (used by `bazel-build` verification jobs).
    CommitScoped {
        sub: String,
        project_id: String,
        commit_id: Vec<u8>,
        base_tree_id: Option<Vec<u8>>,
        base_commit_id: Option<Vec<u8>>,
    },
    Anonymous,
}

impl CallerIdentity {
    pub fn sub(&self) -> &str {
        match self {
            Self::Actor { sub, .. } => sub,
            Self::ServiceAccount { sub, .. } => sub,
            Self::CommitScoped { sub, .. } => sub,
            Self::Anonymous => "anonymous",
        }
    }

    pub fn actor_attribution(&self) -> (Option<String>, Option<String>) {
        match self {
            Self::Actor { sub, actor_uid, .. } => (Some(sub.clone()), Some(actor_uid.clone())),
            Self::ServiceAccount { sub, .. } => (Some(sub.clone()), None),
            Self::CommitScoped { sub, .. } => (Some(sub.clone()), None),
            Self::Anonymous => (None, None),
        }
    }

    pub fn check_write_allowed(&self) -> Result<(), tonic::Status> {
        match self {
            Self::Actor {
                is_worker_for_actor: true,
                ..
            } => Err(tonic::Status::permission_denied(
                "tokens carrying worker-for-actor claim cannot invoke write RPCs",
            )),
            Self::CommitScoped { .. } => Err(tonic::Status::permission_denied(
                "commit-scoped read-only credentials cannot invoke write RPCs",
            )),
            _ => Ok(()),
        }
    }

    pub fn check_project_access(
        &self,
        project_id: &str,
        is_write: bool,
        policy: &ProjectAccessPolicy,
    ) -> Result<(), tonic::Status> {
        if is_write {
            self.check_write_allowed()?;
        }
        match self {
            Self::Actor {
                bound_project: Some(bound),
                sub,
                ..
            } if bound != project_id => Err(tonic::Status::permission_denied(format!(
                "actor {sub:?} bound to project {bound:?} cannot access project {project_id:?}"
            ))),
            Self::Actor { .. } => Ok(()),
            Self::ServiceAccount { sub, .. } => policy.check_service_account(project_id, sub),
            Self::CommitScoped {
                project_id: bound,
                sub,
                ..
            } => {
                if bound != project_id {
                    return Err(tonic::Status::permission_denied(format!(
                        "commit-scoped credential {sub:?} for project {bound:?} cannot access project {project_id:?}"
                    )));
                }
                Ok(())
            }
            Self::Anonymous => Ok(()),
        }
    }

    pub fn check_open_workspace(
        &self,
        project_id: &str,
        repo_id: &str,
        policy: &ProjectAccessPolicy,
    ) -> Result<(String, Option<String>), tonic::Status> {
        self.check_project_access(project_id, true, policy)?;
        match self {
            Self::Actor {
                sub,
                actor_name,
                actor_uid,
                ..
            } => {
                if !repo_id.ends_with(actor_name.as_str()) {
                    return Err(tonic::Status::permission_denied(format!(
                        "actor {actor_name:?} cannot open workspace in repo {repo_id:?} (repo_id must end with actorName)"
                    )));
                }
                Ok((sub.clone(), Some(actor_uid.clone())))
            }
            Self::ServiceAccount { sub, .. } => Ok((sub.clone(), None)),
            Self::CommitScoped { .. } => Err(tonic::Status::permission_denied(
                "commit-scoped read-only credentials cannot open workspaces",
            )),
            Self::Anonymous => Ok(("anonymous".to_string(), None)),
        }
    }

    pub fn check_workspace_owner(
        &self,
        project_id: &str,
        owner_sub: &str,
        is_write: bool,
        policy: &ProjectAccessPolicy,
    ) -> Result<(), tonic::Status> {
        self.check_project_access(project_id, is_write, policy)?;
        match self {
            Self::Actor { sub, .. } => {
                if sub != owner_sub {
                    return Err(tonic::Status::permission_denied(format!(
                        "workspace owned by {owner_sub:?}, not caller {sub:?}"
                    )));
                }
                Ok(())
            }
            Self::ServiceAccount { .. } => Ok(()),
            Self::CommitScoped { .. } => Err(tonic::Status::permission_denied(
                "commit-scoped read-only credentials cannot access mutable workspaces",
            )),
            Self::Anonymous => Ok(()),
        }
    }
}

#[async_trait]
pub trait Authenticator: Send + Sync {
    async fn authenticate(
        &self,
        metadata: &tonic::metadata::MetadataMap,
        is_write: bool,
        is_admin_port: bool,
    ) -> Result<CallerIdentity, tonic::Status>;
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MirrorTreeStats {
    pub tree_id: String,
    pub total_blobs: i64,
    pub uploaded_blobs: i64,
    pub uploaded_bytes: i64,
}

#[async_trait]
pub trait CasMirrorService: Send + Sync {
    fn enqueue_blob(&self, sha256: [u8; 32], content: Bytes);

    async fn mirror_tree(
        &self,
        project_id: &str,
        commit_id_hex: &str,
        object_store: &dyn ObjectStore,
    ) -> Result<MirrorTreeStats, tonic::Status>;
}
