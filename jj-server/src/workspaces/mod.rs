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

#[cfg(test)]
mod lazy_read_tests;
pub mod query;
pub mod snapshot;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod v10_acl_tests;

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use jj_lib::backend::{CommitId, TreeId};
use jj_lib::commit::Commit as JjCommitObj;
use jj_lib::conflicts::{
    materialize_merge_result_to_bytes, materialize_tree_value, ConflictMarkerStyle,
    ConflictMaterializeOptions, MaterializedTreeValue,
};
use jj_lib::merge::MergedTreeValue;
use jj_lib::merged_tree::MergedTree;
use jj_lib::object_id::ObjectId as _;
use jj_lib::ref_name::{WorkspaceName, WorkspaceNameBuf};
use jj_lib::repo::{ReadonlyRepo, Repo as _};
use jj_lib::repo_path::RepoPathBuf;
use jj_lib::signing::Signer;
use jj_lib::store::Store as JjStore;
use jj_lib::tree_merge::MergeOptions;
use jjserver_proto::commit_store::backend::backend_service_server::{
    BackendService, BackendServiceServer,
};
use jjserver_proto::commit_store::backend::{
    tree_value, ReadCommitRequest, ReadCommitResponse, ReadFileRequest, ReadFileResponse,
    ReadSymlinkRequest, ReadSymlinkResponse, ReadTreeRequest, ReadTreeResponse,
    RegisterRepositoryRequest, RegisterRepositoryResponse, WriteCommitRequest, WriteCommitResponse,
    WriteFileRequest, WriteFileResponse, WriteSymlinkRequest, WriteSymlinkResponse,
    WriteTreeRequest, WriteTreeResponse,
};
use jjserver_proto::commit_store::op_store::op_store_service_server::{
    OpStoreService, OpStoreServiceServer,
};
use jjserver_proto::commit_store::op_store::{
    GetOpHeadsRequest, GetOpHeadsResponse, Operation, OperationMetadata, ReadOperationRequest,
    ReadOperationResponse, ReadViewRequest, ReadViewResponse, UpdateOpHeadsRequest,
    UpdateOpHeadsResponse, View, WriteOperationRequest, WriteOperationResponse, WriteViewRequest,
    WriteViewResponse,
};
use jjserver_proto::jjserver::v1::workspaces_server::{Workspaces, WorkspacesServer};
use jjserver_proto::jjserver::v1::{
    action, ChangeEntry, ChangeKind, CheckoutRequest, CheckoutResponse, CloseWorkspaceRequest,
    CloseWorkspaceResponse, OpenWorkspaceRequest, OpenWorkspaceResponse, QueryRequest,
    QueryResponse, ReadBlobRequest, ReadBlobResponse, ReadTreeRequest as WsReadTreeRequest,
    ReadTreeResponse as WsReadTreeResponse, RunActionsRequest, RunActionsResponse,
    TreeEntry as WsTreeEntry, TreeEntryKind, WriteChangesRequest, WriteChangesResponse,
};
use tonic::metadata::MetadataMap;
use tonic::service::Routes;
use tracing::Instrument as _;

use crate::actions::revset_eval::{
    ensure_foreign_commits_indexed, evaluate_single_commit, parse_safe_repo_path,
    write_commit_dedup,
};
use crate::actions::{
    action_metric_label, execute_action, get_or_create_wc_commit, run_commit_with_snapshotted_tree,
    ActionBatchOutcome,
};
use crate::config::AuthMode;
use crate::hash_utils::{
    compute_content_sha256, compute_git_blob_hash_with_format, compute_git_symlink_hash,
    compute_wc_key, empty_tree_id_bytes, encode_change_id_reverse_hex, hash_operation, hash_view,
    is_empty_tree_id, is_root_commit_id, resolve_conflict_primary_tree, root_commit_id_bytes,
    serialize_and_hash_git_commit_in_store, serialize_and_hash_git_tree, OPERATION_ID_LENGTH,
    ROOT_OPERATION_ID_BYTES, ROOT_VIEW_ID_BYTES, VIEW_ID_LENGTH,
};
use crate::jj_engine::{build_server_user_settings, CommitWriteAttribution, InProcessJjBackend};
use crate::traits::{
    CallerIdentity, CommitExtras, CommitReachableObjects, PendingWcChange, ProjectFormat,
    WcChangeKind, WcStateRecord,
};
use crate::workspaces::query::execute_query;
use crate::workspaces::snapshot::{
    apply_pending_changes_to_tree, collect_conflicted_paths, diff_trees_to_changes,
};
use crate::AppState;

const DEFAULT_PROJECT_ID: &str = "default";
const EXPECTED_DIGEST_HEADER: &str = "x-expected-digest";

fn caller_from_extensions<T>(request: &tonic::Request<T>) -> CallerIdentity {
    request
        .extensions()
        .get::<CallerIdentity>()
        .cloned()
        .unwrap_or(CallerIdentity::Anonymous)
}

fn verify_expected_digest_metadata(
    metadata: &MetadataMap,
    computed_id: &[u8],
    kind: &str,
) -> Result<(), tonic::Status> {
    let Some(raw) = metadata.get(EXPECTED_DIGEST_HEADER) else {
        return Ok(());
    };
    let expected_hex = raw.to_str().map_err(|_| {
        tonic::Status::invalid_argument("x-expected-digest header must be valid ASCII hex")
    })?;
    let expected_bytes = hex::decode(expected_hex.trim()).map_err(|_| {
        tonic::Status::invalid_argument(format!(
            "x-expected-digest {expected_hex:?} is not valid hex"
        ))
    })?;
    if expected_bytes.as_slice() != computed_id {
        return Err(tonic::Status::invalid_argument(format!(
            "client {kind} digest {} does not match server-computed digest {}",
            hex::encode(&expected_bytes),
            hex::encode(computed_id)
        )));
    }
    Ok(())
}

fn validate_oid_len(id: &[u8], expected_len: usize, field: &str) -> Result<(), tonic::Status> {
    if id.len() != expected_len {
        return Err(tonic::Status::invalid_argument(format!(
            "{field} byte length {} does not match expected {expected_len}",
            id.len()
        )));
    }
    Ok(())
}

fn caller_author_and_attribution(
    caller: &CallerIdentity,
    repo_id: &str,
) -> (String, String, CommitWriteAttribution) {
    let (actor_sub, actor_uid) = caller.actor_attribution();
    let (author_name, author_email) = match caller {
        CallerIdentity::Actor {
            atespace,
            actor_name,
            ..
        } => (
            actor_name.clone(),
            format!("{actor_name}@{atespace}.actors.jjserver.local"),
        ),
        CallerIdentity::ServiceAccount {
            namespace, name, ..
        } => (
            name.clone(),
            format!("{name}@{namespace}.svc.jjserver.local"),
        ),
        CallerIdentity::CommitScoped { sub, .. } => {
            (sub.clone(), "commit-scoped@jjserver.local".to_string())
        }
        CallerIdentity::Anonymous => (
            "jj-server".to_string(),
            "jj-server@jjserver.local".to_string(),
        ),
    };
    (
        author_name,
        author_email,
        CommitWriteAttribution {
            author_repo_id: repo_id.to_string(),
            actor_sub,
            actor_uid,
        },
    )
}

fn require_authenticated_if_strict(
    state: &AppState,
    caller: &CallerIdentity,
    rpc_name: &str,
) -> Result<(), tonic::Status> {
    if state.config.auth_mode == AuthMode::Strict && matches!(caller, CallerIdentity::Anonymous) {
        return Err(tonic::Status::unauthenticated(format!(
            "missing authenticated caller for {rpc_name}"
        )));
    }
    Ok(())
}

fn record_actor_project(state: &AppState, caller: &CallerIdentity, project_id: &str) {
    if let CallerIdentity::Actor { sub, .. } = caller {
        state
            .actor_projects
            .entry(sub.clone())
            .or_default()
            .insert(project_id.to_string());
    }
}

async fn check_actor_project_affinity(
    state: &AppState,
    caller: &CallerIdentity,
    project_id: &str,
) -> Result<(), tonic::Status> {
    if let CallerIdentity::Actor { sub, .. } = caller {
        if let Some(allowed_projects) = state.actor_projects.get(sub) {
            if !allowed_projects.is_empty() {
                if allowed_projects.contains(project_id) {
                    return Ok(());
                }
                return Err(tonic::Status::permission_denied(format!(
                    "actor {sub:?} has workspaces in other project(s) and cannot access project {project_id:?}"
                )));
            }
        }
        // Cache miss (e.g. multi-replica failover / load balancing across 4 jj-server pods):
        // hydrate durable workspace affinity from `WorkspaceStore` (`cc_wc_state`) so all
        // replicas enforce identical cross-project actor isolation.
        let persisted = state.stores.workspaces.list_projects_for_owner(sub).await?;
        if !persisted.is_empty() {
            let mut set = HashSet::with_capacity(persisted.len());
            for pid in persisted {
                set.insert(pid);
            }
            let allowed = set.contains(project_id);
            state.actor_projects.insert(sub.clone(), set);
            if !allowed {
                return Err(tonic::Status::permission_denied(format!(
                    "actor {sub:?} has workspaces in other project(s) and cannot access project {project_id:?}"
                )));
            }
        }
    }
    Ok(())
}

async fn check_caller_project_access(
    state: &AppState,
    caller: &CallerIdentity,
    project_id: &str,
    is_write: bool,
    rpc_name: &str,
) -> Result<(), tonic::Status> {
    require_authenticated_if_strict(state, caller, rpc_name)?;
    caller.check_project_access(project_id, is_write, &state.access_policy)?;
    check_actor_project_affinity(state, caller, project_id).await?;
    Ok(())
}

async fn check_repo_caller_access(
    state: &AppState,
    caller: &CallerIdentity,
    project_id: &str,
    repo_id: &str,
    is_write: bool,
    allow_commit_scoped: bool,
    rpc_name: &str,
) -> Result<(), tonic::Status> {
    check_caller_project_access(state, caller, project_id, is_write, rpc_name).await?;
    match caller {
        CallerIdentity::Actor { actor_name, .. } => {
            if !repo_id.ends_with(actor_name.as_str()) {
                return Err(tonic::Status::permission_denied(format!(
                    "actor {actor_name:?} cannot access repo {repo_id:?} in {rpc_name} (repo_id must end with actorName)"
                )));
            }
        }
        CallerIdentity::CommitScoped { .. } if !allow_commit_scoped || is_write => {
            return Err(tonic::Status::permission_denied(format!(
                "commit-scoped read-only credentials are not permitted on {rpc_name}"
            )));
        }
        _ => {}
    }
    Ok(())
}

/// Computes and caches the immutable set of Git trees, blobs, and symlinks reachable from
/// `(project_id, commit_id)` using ONLY `get_commit` and `get_tree` (never `get_blob`).
async fn load_commit_reachable_objects(
    state: &AppState,
    project_id: &str,
    format: ProjectFormat,
    commit_id: &[u8],
) -> Result<Arc<CommitReachableObjects>, tonic::Status> {
    let cache_key = (project_id.to_string(), commit_id.to_vec());
    if let Some(cached) = state.commit_reachability_cache.get(&cache_key) {
        return Ok(cached.value().clone());
    }

    let mut reachable = CommitReachableObjects::default();
    let empty_tree = empty_tree_id_bytes(format);
    reachable.trees.insert(empty_tree.clone());

    let mut queue = VecDeque::new();
    if is_root_commit_id(commit_id) {
        reachable.root_trees.insert(empty_tree);
    } else {
        let commit = state
            .stores
            .objects
            .get_commit(project_id, commit_id)
            .await?
            .ok_or_else(|| {
                tonic::Status::permission_denied(format!(
                    "commit {} scoped by credential not found in project {project_id:?}",
                    hex::encode(commit_id)
                ))
            })?;
        for root_tid in commit.root_tree_id {
            reachable.root_trees.insert(root_tid.clone());
            if reachable.trees.insert(root_tid.clone()) {
                queue.push_back(root_tid);
            }
        }
    }

    while let Some(tree_id) = queue.pop_front() {
        if is_empty_tree_id(&tree_id, format) {
            continue;
        }
        let Some(entries) = state.stores.objects.get_tree(project_id, &tree_id).await? else {
            continue;
        };
        for entry in entries {
            let Some(val) = entry.value.and_then(|v| v.value) else {
                continue;
            };
            match val {
                tree_value::Value::File(file) => {
                    reachable.blobs.insert(file.id);
                }
                tree_value::Value::SymlinkId(sym_id) => {
                    reachable.symlinks.insert(sym_id);
                }
                tree_value::Value::TreeId(sub_tid) => {
                    if reachable.trees.insert(sub_tid.clone()) {
                        queue.push_back(sub_tid);
                    }
                }
                tree_value::Value::ConflictId(_) => {}
            }
        }
    }

    let arc = Arc::new(reachable);
    state
        .commit_reachability_cache
        .insert(cache_key, arc.clone());
    Ok(arc)
}

async fn check_commit_scoped_tree(
    state: &AppState,
    caller: &CallerIdentity,
    project_id: &str,
    format: ProjectFormat,
    tree_id: &[u8],
) -> Result<(), tonic::Status> {
    if let CallerIdentity::CommitScoped {
        project_id: bound_proj,
        commit_id: bound_commit,
        ..
    } = caller
    {
        if bound_proj != project_id {
            return Err(tonic::Status::permission_denied(format!(
                "commit-scoped credential for project {bound_proj:?} cannot read tree in project {project_id:?}"
            )));
        }
        let reachable =
            load_commit_reachable_objects(state, project_id, format, bound_commit).await?;
        if !reachable.trees.contains(tree_id) {
            return Err(tonic::Status::permission_denied(format!(
                "tree {} is not reachable from commit {} scoped by credential",
                hex::encode(tree_id),
                hex::encode(bound_commit)
            )));
        }
    }
    Ok(())
}

async fn check_commit_scoped_blob(
    state: &AppState,
    caller: &CallerIdentity,
    project_id: &str,
    format: ProjectFormat,
    blob_id: &[u8],
) -> Result<(), tonic::Status> {
    if let CallerIdentity::CommitScoped {
        project_id: bound_proj,
        commit_id: bound_commit,
        ..
    } = caller
    {
        if bound_proj != project_id {
            return Err(tonic::Status::permission_denied(format!(
                "commit-scoped credential for project {bound_proj:?} cannot read blob in project {project_id:?}"
            )));
        }
        let reachable =
            load_commit_reachable_objects(state, project_id, format, bound_commit).await?;
        if !reachable.blobs.contains(blob_id) {
            return Err(tonic::Status::permission_denied(format!(
                "blob {} is not reachable from commit {} scoped by credential",
                hex::encode(blob_id),
                hex::encode(bound_commit)
            )));
        }
    }
    Ok(())
}

async fn check_commit_scoped_symlink(
    state: &AppState,
    caller: &CallerIdentity,
    project_id: &str,
    format: ProjectFormat,
    sym_id: &[u8],
) -> Result<(), tonic::Status> {
    if let CallerIdentity::CommitScoped {
        project_id: bound_proj,
        commit_id: bound_commit,
        ..
    } = caller
    {
        if bound_proj != project_id {
            return Err(tonic::Status::permission_denied(format!(
                "commit-scoped credential for project {bound_proj:?} cannot read symlink in project {project_id:?}"
            )));
        }
        let reachable =
            load_commit_reachable_objects(state, project_id, format, bound_commit).await?;
        if !reachable.symlinks.contains(sym_id) {
            return Err(tonic::Status::permission_denied(format!(
                "symlink {} is not reachable from commit {} scoped by credential",
                hex::encode(sym_id),
                hex::encode(bound_commit)
            )));
        }
    }
    Ok(())
}

fn check_commit_scoped_commit(
    caller: &CallerIdentity,
    project_id: &str,
    commit_id: &[u8],
) -> Result<(), tonic::Status> {
    if let CallerIdentity::CommitScoped {
        project_id: bound_proj,
        commit_id: bound_commit,
        ..
    } = caller
    {
        if bound_proj != project_id {
            return Err(tonic::Status::permission_denied(format!(
                "commit-scoped credential for project {bound_proj:?} cannot access project {project_id:?}"
            )));
        }
        if bound_commit.as_slice() != commit_id {
            return Err(tonic::Status::permission_denied(format!(
                "commit-scoped credential for commit {} cannot read commit {}",
                hex::encode(bound_commit),
                hex::encode(commit_id)
            )));
        }
    }
    Ok(())
}

fn primary_tree_hex(commit: &JjCommitObj, format: ProjectFormat) -> String {
    match commit.tree_ids().as_resolved() {
        Some(tid) => tid.hex(),
        None => hex::encode(empty_tree_id_bytes(format)),
    }
}

/// Returns a clean, single Git tree hex ID suitable for lazy `ReadTree`/`ReadBlob` mounting
/// (such as `jj-vfs`). For resolved commits this is the exact root tree; for conflicted
/// commits this is the first positive merge term (`commit.tree_ids().iter().next()`), which
/// already holds all resolved non-conflicted entries across merge sides and NEVER contains
/// synthetic `.jjconflict-*` directories or `JJ-CONFLICT-README`.
fn clean_base_tree_hex(commit: &JjCommitObj, format: ProjectFormat) -> String {
    match commit.tree_ids().as_resolved() {
        Some(tid) => tid.hex(),
        None => commit
            .tree_ids()
            .iter()
            .next()
            .map(|tid| tid.hex())
            .unwrap_or_else(|| hex::encode(empty_tree_id_bytes(format))),
    }
}

/// Ensures every unresolved conflict path in `wc_tree` has a materialized `ChangeEntry` in
/// `working_copy_changes` (covering carry-over conflicts such as `jj new @` or `jj commit` on
/// an already-conflicted working copy where `diff_trees_to_changes` emits no diff).
async fn materialize_missing_wc_conflicts(
    store: &Arc<JjStore>,
    wc_tree: &MergedTree,
    working_copy_changes: &mut Vec<ChangeEntry>,
) -> Result<(), tonic::Status> {
    if !wc_tree.has_conflict() {
        return Ok(());
    }
    let missing: Vec<(RepoPathBuf, MergedTreeValue)> = {
        let existing: HashSet<&str> = working_copy_changes
            .iter()
            .map(|c| c.path.as_str())
            .collect();
        let mut pending = Vec::new();
        for (repo_path, value_res) in wc_tree.conflicts() {
            if existing.contains(repo_path.as_internal_file_string()) {
                continue;
            }
            let value = value_res
                .map_err(|e| tonic::Status::internal(format!("jj tree backend error: {e}")))?;
            pending.push((repo_path, value));
        }
        pending
    };
    if missing.is_empty() {
        return Ok(());
    }
    let materialize_opts = ConflictMaterializeOptions {
        marker_style: ConflictMarkerStyle::Diff,
        marker_len: None,
        merge: store.merge_options().clone(),
    };
    let mut extra = Vec::with_capacity(missing.len());
    for (repo_path, value) in missing {
        let path_str = repo_path.as_internal_file_string().to_string();
        let mat = materialize_tree_value(store, &repo_path, value, wc_tree.labels())
            .await
            .map_err(|e| tonic::Status::internal(format!("jj tree backend error: {e}")))?;
        match mat {
            MaterializedTreeValue::FileConflict(fc) => {
                let bytes =
                    materialize_merge_result_to_bytes(&fc.contents, &fc.labels, &materialize_opts);
                let executable = fc.executable.unwrap_or(false);
                let kind = if executable {
                    ChangeKind::Executable
                } else {
                    ChangeKind::File
                };
                extra.push(ChangeEntry {
                    path: path_str,
                    kind: kind as i32,
                    content: Vec::from(bytes),
                    symlink_target: String::new(),
                    executable,
                    seq: 0,
                });
            }
            MaterializedTreeValue::OtherConflict { id, labels } => {
                extra.push(ChangeEntry {
                    path: path_str,
                    kind: ChangeKind::File as i32,
                    content: id.describe(&labels).into_bytes(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 0,
                });
            }
            MaterializedTreeValue::AccessDenied(err) => {
                return Err(tonic::Status::permission_denied(format!(
                    "access denied reading {path_str}: {err}"
                )));
            }
            MaterializedTreeValue::Absent
            | MaterializedTreeValue::File(_)
            | MaterializedTreeValue::Symlink { .. }
            | MaterializedTreeValue::GitSubmodule(_)
            | MaterializedTreeValue::Tree(_) => {}
        }
    }
    extra.sort_by(|a, b| a.path.cmp(&b.path));
    working_copy_changes.extend(extra);
    Ok(())
}

#[derive(Clone)]
pub struct CommitStoreBackendService {
    state: AppState,
}

impl CommitStoreBackendService {
    pub fn new(state: AppState) -> Self {
        Self { state }
    }

    async fn resolve_repo_project_and_format(
        &self,
        repo_id: &str,
    ) -> Result<(String, ProjectFormat), tonic::Status> {
        if repo_id.is_empty() {
            return Err(tonic::Status::invalid_argument("repo_id must not be empty"));
        }
        let repo = self
            .state
            .stores
            .objects
            .get_repo(repo_id)
            .await?
            .ok_or_else(|| {
                tonic::Status::not_found(format!(
                    "repository {repo_id:?} is not registered on jj-server"
                ))
            })?;
        let proj = self
            .state
            .stores
            .objects
            .get_project(&repo.project_id)
            .await?
            .ok_or_else(|| {
                tonic::Status::not_found(format!("project {:?} not found", repo.project_id))
            })?;
        Ok((repo.project_id, proj.object_format))
    }
}

#[tonic::async_trait]
impl BackendService for CommitStoreBackendService {
    async fn register_repository(
        &self,
        request: tonic::Request<RegisterRepositoryRequest>,
    ) -> Result<tonic::Response<RegisterRepositoryResponse>, tonic::Status> {
        let caller = caller_from_extensions(&request);
        let req = request.into_inner();
        let repo_id = req
            .name
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        check_repo_caller_access(
            &self.state,
            &caller,
            DEFAULT_PROJECT_ID,
            &repo_id,
            true,
            false,
            "BackendService.RegisterRepository",
        )
        .await?;
        self.state
            .stores
            .objects
            .register_repo(DEFAULT_PROJECT_ID, &repo_id)
            .await?;
        record_actor_project(&self.state, &caller, DEFAULT_PROJECT_ID);
        Ok(tonic::Response::new(RegisterRepositoryResponse { repo_id }))
    }

    async fn read_commit(
        &self,
        request: tonic::Request<ReadCommitRequest>,
    ) -> Result<tonic::Response<ReadCommitResponse>, tonic::Status> {
        let caller = caller_from_extensions(&request);
        let req = request.into_inner();
        let (project_id, format) = self.resolve_repo_project_and_format(&req.repo_id).await?;
        check_repo_caller_access(
            &self.state,
            &caller,
            &project_id,
            &req.repo_id,
            false,
            true,
            "BackendService.ReadCommit",
        )
        .await?;
        validate_oid_len(&req.commit_id, format.id_len(), "commit_id")?;
        check_commit_scoped_commit(&caller, &project_id, &req.commit_id)?;
        if is_root_commit_id(&req.commit_id) {
            return Ok(tonic::Response::new(ReadCommitResponse {
                commit: Some(jjserver_proto::commit_store::backend::Commit {
                    commit_id: root_commit_id_bytes(format),
                    change_id: vec![0u8; 16],
                    parent_commit_ids: Vec::new(),
                    root_tree_id: vec![empty_tree_id_bytes(format)],
                    description: String::new(),
                    ..Default::default()
                }),
            }));
        }
        let commit = self
            .state
            .stores
            .objects
            .get_commit(&project_id, &req.commit_id)
            .await?
            .ok_or_else(|| {
                tonic::Status::not_found("commit should have been present in server database")
            })?;
        Ok(tonic::Response::new(ReadCommitResponse {
            commit: Some(commit),
        }))
    }

    async fn write_commit(
        &self,
        request: tonic::Request<WriteCommitRequest>,
    ) -> Result<tonic::Response<WriteCommitResponse>, tonic::Status> {
        let caller = caller_from_extensions(&request);
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        let (project_id, format) = self.resolve_repo_project_and_format(&req.repo_id).await?;
        check_repo_caller_access(
            &self.state,
            &caller,
            &project_id,
            &req.repo_id,
            true,
            false,
            "BackendService.WriteCommit",
        )
        .await?;
        let mut commit = req
            .commit
            .ok_or_else(|| tonic::Status::invalid_argument("missing commit payload"))?;
        crate::limits::validate_commit_parents(commit.parent_commit_ids.len())?;
        let (git_bytes, computed_id) = serialize_and_hash_git_commit_in_store(
            &*self.state.stores.objects,
            &project_id,
            format,
            &commit,
            false,
        )
        .await?;
        if !commit.commit_id.is_empty() && commit.commit_id != computed_id {
            return Err(tonic::Status::invalid_argument(format!(
                "client commit_id {} does not match server-computed Git digest {}",
                hex::encode(&commit.commit_id),
                hex::encode(&computed_id)
            )));
        }
        verify_expected_digest_metadata(&metadata, &computed_id, "commit")?;
        resolve_conflict_primary_tree(
            &*self.state.stores.objects,
            &project_id,
            format,
            &commit,
            true,
        )
        .await?;
        commit.commit_id = computed_id.clone();
        let (actor_sub, actor_uid) = caller.actor_attribution();
        let extras = CommitExtras {
            project_id: project_id.clone(),
            commit_id: computed_id.clone(),
            change_id: commit.change_id.clone(),
            commit_proto: commit,
            author_repo_id: req.repo_id,
            actor_sub,
            actor_uid,
            created_at_unix_ms: chrono::Utc::now().timestamp_millis(),
        };
        self.state
            .stores
            .objects
            .put_commit(&project_id, &computed_id, &git_bytes, &extras)
            .await?;
        record_actor_project(&self.state, &caller, &project_id);
        Ok(tonic::Response::new(WriteCommitResponse {
            commit_id: computed_id,
        }))
    }

    async fn read_tree(
        &self,
        request: tonic::Request<ReadTreeRequest>,
    ) -> Result<tonic::Response<ReadTreeResponse>, tonic::Status> {
        let caller = caller_from_extensions(&request);
        let req = request.into_inner();
        let (project_id, format) = self.resolve_repo_project_and_format(&req.repo_id).await?;
        check_repo_caller_access(
            &self.state,
            &caller,
            &project_id,
            &req.repo_id,
            false,
            true,
            "BackendService.ReadTree",
        )
        .await?;
        validate_oid_len(&req.tree_id, format.id_len(), "tree_id")?;
        check_commit_scoped_tree(&self.state, &caller, &project_id, format, &req.tree_id).await?;
        if is_empty_tree_id(&req.tree_id, format) {
            self.state.metrics.record_tree_read(&project_id);
            return Ok(tonic::Response::new(ReadTreeResponse {
                tree_id: req.tree_id,
                entries: Vec::new(),
            }));
        }
        let entries = self
            .state
            .stores
            .objects
            .get_tree(&project_id, &req.tree_id)
            .await?
            .ok_or_else(|| {
                tonic::Status::not_found("tree should have been present in server database")
            })?;
        self.state.metrics.record_tree_read(&project_id);
        Ok(tonic::Response::new(ReadTreeResponse {
            tree_id: req.tree_id,
            entries,
        }))
    }

    async fn write_tree(
        &self,
        request: tonic::Request<WriteTreeRequest>,
    ) -> Result<tonic::Response<WriteTreeResponse>, tonic::Status> {
        let caller = caller_from_extensions(&request);
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        let (project_id, format) = self.resolve_repo_project_and_format(&req.repo_id).await?;
        check_repo_caller_access(
            &self.state,
            &caller,
            &project_id,
            &req.repo_id,
            true,
            false,
            "BackendService.WriteTree",
        )
        .await?;
        if req.entries.is_empty() {
            let empty_id = empty_tree_id_bytes(format);
            verify_expected_digest_metadata(&metadata, &empty_id, "tree")?;
            return Ok(tonic::Response::new(WriteTreeResponse {
                tree_id: empty_id,
            }));
        }
        let mut seen_names = HashSet::with_capacity(req.entries.len());
        for e in &req.entries {
            if !seen_names.insert(e.name.as_str()) {
                return Err(tonic::Status::invalid_argument(format!(
                    "duplicate tree entry name {:?}",
                    e.name
                )));
            }
        }
        let (git_bytes, tree_id) = serialize_and_hash_git_tree(format, &req.entries)?;
        verify_expected_digest_metadata(&metadata, &tree_id, "tree")?;
        self.state
            .stores
            .objects
            .put_tree(&project_id, &tree_id, &git_bytes, &req.entries)
            .await?;
        record_actor_project(&self.state, &caller, &project_id);
        Ok(tonic::Response::new(WriteTreeResponse { tree_id }))
    }

    type ReadFileStream =
        tokio_stream::wrappers::ReceiverStream<Result<ReadFileResponse, tonic::Status>>;

    async fn read_file(
        &self,
        request: tonic::Request<ReadFileRequest>,
    ) -> Result<tonic::Response<Self::ReadFileStream>, tonic::Status> {
        let caller = caller_from_extensions(&request);
        let req = request.into_inner();
        let (project_id, format) = self.resolve_repo_project_and_format(&req.repo_id).await?;
        check_repo_caller_access(
            &self.state,
            &caller,
            &project_id,
            &req.repo_id,
            false,
            true,
            "BackendService.ReadFile",
        )
        .await?;
        validate_oid_len(&req.file_id, format.id_len(), "file_id")?;
        check_commit_scoped_blob(&self.state, &caller, &project_id, format, &req.file_id).await?;
        let content = self
            .state
            .stores
            .objects
            .get_blob(&project_id, &req.file_id)
            .await?
            .ok_or_else(|| {
                tonic::Status::not_found("file should have been present in server database")
            })?;
        self.state.metrics.record_blob_read(&project_id);
        let metrics = self.state.metrics.clone();
        let proj_owned = project_id.clone();
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        tokio::spawn(async move {
            for chunk in content.chunks(64 * 1024) {
                metrics.record_blob_bytes_served(&proj_owned, chunk.len() as u64);
                if tx
                    .send(Ok(ReadFileResponse {
                        chunk: chunk.to_vec(),
                    }))
                    .await
                    .is_err()
                {
                    break;
                }
            }
            if content.is_empty() {
                metrics.record_blob_bytes_served(&proj_owned, 0);
                let _ = tx.send(Ok(ReadFileResponse { chunk: Vec::new() })).await;
            }
        });
        Ok(tonic::Response::new(
            tokio_stream::wrappers::ReceiverStream::new(rx),
        ))
    }

    async fn write_file(
        &self,
        request: tonic::Request<WriteFileRequest>,
    ) -> Result<tonic::Response<WriteFileResponse>, tonic::Status> {
        let caller = caller_from_extensions(&request);
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        let (project_id, format) = self.resolve_repo_project_and_format(&req.repo_id).await?;
        check_repo_caller_access(
            &self.state,
            &caller,
            &project_id,
            &req.repo_id,
            true,
            false,
            "BackendService.WriteFile",
        )
        .await?;
        let file_id = compute_git_blob_hash_with_format(format, &req.content);
        verify_expected_digest_metadata(&metadata, &file_id, "file")?;
        let sha256 = compute_content_sha256(&req.content);
        self.state
            .stores
            .objects
            .put_blob(&project_id, &file_id, &req.content, sha256)
            .await?;
        record_actor_project(&self.state, &caller, &project_id);
        Ok(tonic::Response::new(WriteFileResponse { file_id }))
    }

    async fn read_symlink(
        &self,
        request: tonic::Request<ReadSymlinkRequest>,
    ) -> Result<tonic::Response<ReadSymlinkResponse>, tonic::Status> {
        let caller = caller_from_extensions(&request);
        let req = request.into_inner();
        let (project_id, format) = self.resolve_repo_project_and_format(&req.repo_id).await?;
        check_repo_caller_access(
            &self.state,
            &caller,
            &project_id,
            &req.repo_id,
            false,
            true,
            "BackendService.ReadSymlink",
        )
        .await?;
        validate_oid_len(&req.symlink_id, format.id_len(), "symlink_id")?;
        check_commit_scoped_symlink(&self.state, &caller, &project_id, format, &req.symlink_id)
            .await?;
        let target = self
            .state
            .stores
            .objects
            .get_symlink(&project_id, &req.symlink_id)
            .await?
            .ok_or_else(|| tonic::Status::not_found("symlink not found"))?;
        Ok(tonic::Response::new(ReadSymlinkResponse { target }))
    }

    async fn write_symlink(
        &self,
        request: tonic::Request<WriteSymlinkRequest>,
    ) -> Result<tonic::Response<WriteSymlinkResponse>, tonic::Status> {
        let caller = caller_from_extensions(&request);
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        crate::limits::validate_symlink_target(&req.target)?;
        let (project_id, format) = self.resolve_repo_project_and_format(&req.repo_id).await?;
        check_repo_caller_access(
            &self.state,
            &caller,
            &project_id,
            &req.repo_id,
            true,
            false,
            "BackendService.WriteSymlink",
        )
        .await?;
        let symlink_id = compute_git_symlink_hash(format, &req.target);
        verify_expected_digest_metadata(&metadata, &symlink_id, "symlink")?;
        self.state
            .stores
            .objects
            .put_symlink(&project_id, &symlink_id, &req.target)
            .await?;
        record_actor_project(&self.state, &caller, &project_id);
        Ok(tonic::Response::new(WriteSymlinkResponse { symlink_id }))
    }
}

#[derive(Clone)]
pub struct CommitStoreOpStoreService {
    state: AppState,
}

impl CommitStoreOpStoreService {
    pub fn new(state: AppState) -> Self {
        Self { state }
    }

    async fn ensure_repo(&self, repo_id: &str) -> Result<(String, ProjectFormat), tonic::Status> {
        if repo_id.is_empty() {
            return Err(tonic::Status::invalid_argument("repo_id must not be empty"));
        }
        let repo = self
            .state
            .stores
            .objects
            .get_repo(repo_id)
            .await?
            .ok_or_else(|| {
                tonic::Status::not_found(format!("repository {repo_id:?} is not registered"))
            })?;
        let proj = self
            .state
            .stores
            .objects
            .get_project(&repo.project_id)
            .await?
            .ok_or_else(|| {
                tonic::Status::not_found(format!("project {:?} not found", repo.project_id))
            })?;
        Ok((repo.project_id, proj.object_format))
    }
}

#[tonic::async_trait]
impl OpStoreService for CommitStoreOpStoreService {
    async fn read_operation(
        &self,
        request: tonic::Request<ReadOperationRequest>,
    ) -> Result<tonic::Response<ReadOperationResponse>, tonic::Status> {
        let caller = caller_from_extensions(&request);
        let req = request.into_inner();
        let (project_id, _) = self.ensure_repo(&req.repo_id).await?;
        check_repo_caller_access(
            &self.state,
            &caller,
            &project_id,
            &req.repo_id,
            false,
            false,
            "OpStoreService.ReadOperation",
        )
        .await?;
        crate::limits::validate_metadata_id("operation_id", &req.operation_id, true)?;
        validate_oid_len(&req.operation_id, OPERATION_ID_LENGTH, "operation_id")?;
        if let Some(op) = self
            .state
            .stores
            .ops
            .get_operation(&req.repo_id, &req.operation_id)
            .await?
        {
            return Ok(tonic::Response::new(ReadOperationResponse {
                operation: Some(op),
            }));
        }
        if req.operation_id == ROOT_OPERATION_ID_BYTES {
            let root_op = Operation {
                view_id: ROOT_VIEW_ID_BYTES.to_vec(),
                parents: Vec::new(),
                metadata: Some(OperationMetadata {
                    start_time_millis: 0,
                    end_time_millis: 0,
                    description: "root()".to_string(),
                    is_snapshot: false,
                    workspace_name: None,
                    hostname: String::new(),
                    username: String::new(),
                    attributes: HashMap::new(),
                }),
                commit_predecessors: Vec::new(),
                commit_predecessors_set: true,
            };
            return Ok(tonic::Response::new(ReadOperationResponse {
                operation: Some(root_op),
            }));
        }
        Err(tonic::Status::not_found(format!(
            "operation {} not found in repo {}",
            hex::encode(&req.operation_id),
            req.repo_id
        )))
    }

    async fn write_operation(
        &self,
        request: tonic::Request<WriteOperationRequest>,
    ) -> Result<tonic::Response<WriteOperationResponse>, tonic::Status> {
        let caller = caller_from_extensions(&request);
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        let (project_id, format) = self.ensure_repo(&req.repo_id).await?;
        check_repo_caller_access(
            &self.state,
            &caller,
            &project_id,
            &req.repo_id,
            true,
            false,
            "OpStoreService.WriteOperation",
        )
        .await?;
        let op = req
            .operation
            .ok_or_else(|| tonic::Status::invalid_argument("missing operation payload"))?;
        crate::limits::validate_metadata_id("operation.view_id", &op.view_id, true)?;
        validate_oid_len(&op.view_id, VIEW_ID_LENGTH, "operation.view_id")?;
        crate::limits::validate_operation_parents(op.parents.len())?;
        for parent in &op.parents {
            crate::limits::validate_metadata_id("operation.parent", parent, true)?;
            validate_oid_len(parent, OPERATION_ID_LENGTH, "operation.parent")?;
        }
        for pred in &op.commit_predecessors {
            validate_oid_len(
                &pred.commit_id,
                format.id_len(),
                "commit_predecessors.commit_id",
            )?;
            for pid in &pred.predecessor_ids {
                validate_oid_len(pid, format.id_len(), "commit_predecessors.predecessor_id")?;
            }
        }
        let op_id = hash_operation(&op);
        verify_expected_digest_metadata(&metadata, &op_id, "operation")?;
        self.state
            .stores
            .ops
            .put_operation(&req.repo_id, &op_id, &op)
            .await?;
        record_actor_project(&self.state, &caller, &project_id);
        Ok(tonic::Response::new(WriteOperationResponse {
            operation_id: op_id,
        }))
    }

    async fn read_view(
        &self,
        request: tonic::Request<ReadViewRequest>,
    ) -> Result<tonic::Response<ReadViewResponse>, tonic::Status> {
        let caller = caller_from_extensions(&request);
        let req = request.into_inner();
        let (project_id, format) = self.ensure_repo(&req.repo_id).await?;
        check_repo_caller_access(
            &self.state,
            &caller,
            &project_id,
            &req.repo_id,
            false,
            false,
            "OpStoreService.ReadView",
        )
        .await?;
        crate::limits::validate_metadata_id("view_id", &req.view_id, true)?;
        validate_oid_len(&req.view_id, VIEW_ID_LENGTH, "view_id")?;
        if let Some(v) = self
            .state
            .stores
            .ops
            .get_view(&req.repo_id, &req.view_id)
            .await?
        {
            return Ok(tonic::Response::new(ReadViewResponse {
                view_id: req.view_id,
                view: Some(v),
            }));
        }
        if req.view_id == ROOT_VIEW_ID_BYTES {
            let root_view = View {
                head_ids: vec![root_commit_id_bytes(format)],
                wc_commit_ids: HashMap::new(),
                local_bookmarks: HashMap::new(),
                remote_bookmarks: HashMap::new(),
            };
            return Ok(tonic::Response::new(ReadViewResponse {
                view_id: req.view_id,
                view: Some(root_view),
            }));
        }
        Err(tonic::Status::not_found(format!(
            "view {} not found in repo {}",
            hex::encode(&req.view_id),
            req.repo_id
        )))
    }

    async fn write_view(
        &self,
        request: tonic::Request<WriteViewRequest>,
    ) -> Result<tonic::Response<WriteViewResponse>, tonic::Status> {
        let caller = caller_from_extensions(&request);
        let metadata = request.metadata().clone();
        let req = request.into_inner();
        let (project_id, format) = self.ensure_repo(&req.repo_id).await?;
        check_repo_caller_access(
            &self.state,
            &caller,
            &project_id,
            &req.repo_id,
            true,
            false,
            "OpStoreService.WriteView",
        )
        .await?;
        let view = req
            .view
            .ok_or_else(|| tonic::Status::invalid_argument("missing view payload"))?;
        let id_len = format.id_len();
        for h in &view.head_ids {
            validate_oid_len(h, id_len, "view.head_id")?;
        }
        for wc_id in view.wc_commit_ids.values() {
            validate_oid_len(wc_id, id_len, "view.wc_commit_id")?;
        }
        for target in view.local_bookmarks.values() {
            for t in &target.removes {
                validate_oid_len(&t.commit_id, id_len, "view.local_bookmark.remove")?;
            }
            for t in &target.adds {
                validate_oid_len(&t.commit_id, id_len, "view.local_bookmark.add")?;
            }
        }
        for rref in view.remote_bookmarks.values() {
            if let Some(target) = &rref.target {
                for t in &target.removes {
                    validate_oid_len(&t.commit_id, id_len, "view.remote_bookmark.remove")?;
                }
                for t in &target.adds {
                    validate_oid_len(&t.commit_id, id_len, "view.remote_bookmark.add")?;
                }
            }
        }
        let view_id = hash_view(&view);
        verify_expected_digest_metadata(&metadata, &view_id, "view")?;
        self.state
            .stores
            .ops
            .put_view(&req.repo_id, &view_id, &view)
            .await?;
        record_actor_project(&self.state, &caller, &project_id);
        Ok(tonic::Response::new(WriteViewResponse { view_id }))
    }

    /// Pure read-only op-heads query (`auth::is_write_path` stays `false`); returns sorted live
    /// operation heads with zero reconciliation or write side effects.
    async fn get_op_heads(
        &self,
        request: tonic::Request<GetOpHeadsRequest>,
    ) -> Result<tonic::Response<GetOpHeadsResponse>, tonic::Status> {
        let caller = caller_from_extensions(&request);
        let req = request.into_inner();
        let (project_id, _) = self.ensure_repo(&req.repo_id).await?;
        check_repo_caller_access(
            &self.state,
            &caller,
            &project_id,
            &req.repo_id,
            false,
            false,
            "OpStoreService.GetOpHeads",
        )
        .await?;
        let heads = self
            .state
            .stores
            .op_heads
            .get_op_heads(&req.repo_id)
            .await?;
        Ok(tonic::Response::new(GetOpHeadsResponse {
            op_head_ids: heads,
        }))
    }

    async fn update_op_heads(
        &self,
        request: tonic::Request<UpdateOpHeadsRequest>,
    ) -> Result<tonic::Response<UpdateOpHeadsResponse>, tonic::Status> {
        let caller = caller_from_extensions(&request);
        let req = request.into_inner();
        let (project_id, _) = self.ensure_repo(&req.repo_id).await?;
        check_repo_caller_access(
            &self.state,
            &caller,
            &project_id,
            &req.repo_id,
            true,
            false,
            "OpStoreService.UpdateOpHeads",
        )
        .await?;
        crate::limits::validate_metadata_id("new_op_head_id", &req.new_op_head_id, false)?;
        validate_oid_len(&req.new_op_head_id, OPERATION_ID_LENGTH, "new_op_head_id")?;
        crate::limits::validate_operation_parents(req.old_op_head_ids.len())?;
        for old in &req.old_op_head_ids {
            crate::limits::validate_metadata_id("old_op_head_id", old, true)?;
            validate_oid_len(old, OPERATION_ID_LENGTH, "old_op_head_id")?;
        }
        let current = self
            .state
            .stores
            .op_heads
            .update_op_heads(&req.repo_id, &req.old_op_head_ids, &req.new_op_head_id)
            .await?;
        let advances_head = !req
            .old_op_head_ids
            .iter()
            .any(|old| old == &req.new_op_head_id);
        if advances_head {
            let skip_logical = self
                .state
                .stores
                .ops
                .get_operation(&req.repo_id, &req.new_op_head_id)
                .await
                .ok()
                .flatten()
                .and_then(|op| op.metadata)
                .is_some_and(|meta| {
                    meta.is_snapshot || meta.description.starts_with("reconcile divergent")
                });
            if !skip_logical {
                self.state.metrics.record_logical_commit(&project_id);
            }
        }
        record_actor_project(&self.state, &caller, &project_id);
        Ok(tonic::Response::new(UpdateOpHeadsResponse {
            current_op_head_ids: current,
        }))
    }
}

/// Shared mutating RPC handler for `jjserver.v1.StoreExt/ReconcileOpHeads`.
///
/// Enforces `Strict` auth and mutating repo ACLs (`is_write = true`), checks the
/// `RECONCILE_OP_HEADS_BLOCKED_REPOS` kill switch upfront (`PERMISSION_DENIED`), short-circuits
/// single-head repositories with zero `jj-lib` work and zero write transactions, and dispatches
/// multi-head bounded CAS-guarded reconciliation (256 heads / 100k edges / 200k steps ->
/// `FAILED_PRECONDITION`, 3 attempts with 50ms-30s randomized exponential backoff -> `ABORTED`)
/// onto `JjLocalPool`.
pub async fn handle_reconcile_op_heads(
    state: &AppState,
    caller: &CallerIdentity,
    project_id: &str,
    repo_id: &str,
) -> Result<crate::jj_engine::ReconcileOpHeadsOutcome, tonic::Status> {
    require_authenticated_if_strict(state, caller, "StoreExt.ReconcileOpHeads")?;
    if repo_id.is_empty() {
        return Err(tonic::Status::invalid_argument("repo_id must not be empty"));
    }
    if state.config.is_reconcile_op_heads_blocked(repo_id) {
        return Err(tonic::Status::permission_denied(format!(
            "server-side ReconcileOpHeads is disabled for repository {repo_id:?} via RECONCILE_OP_HEADS_BLOCKED_REPOS"
        )));
    }
    let repo = state
        .stores
        .objects
        .get_repo(repo_id)
        .await?
        .ok_or_else(|| {
            tonic::Status::not_found(format!("repository {repo_id:?} is not registered"))
        })?;
    let proj = state
        .stores
        .objects
        .get_project(&repo.project_id)
        .await?
        .ok_or_else(|| {
            tonic::Status::not_found(format!("project {:?} not found", repo.project_id))
        })?;
    check_repo_caller_access(
        state,
        caller,
        &repo.project_id,
        repo_id,
        true,
        false,
        "StoreExt.ReconcileOpHeads",
    )
    .await?;
    if !project_id.is_empty() && project_id != repo.project_id {
        return Err(tonic::Status::not_found(format!(
            "repository {repo_id:?} does not belong to project {project_id:?}"
        )));
    }

    // Single-head fast path: zero jj-lib work, zero JjLocalPool dispatch, zero write transaction.
    let heads = state.stores.op_heads.get_op_heads(repo_id).await?;
    if let [single_head] = heads.as_slice() {
        record_actor_project(state, caller, &repo.project_id);
        return Ok(crate::jj_engine::ReconcileOpHeadsOutcome {
            op_head_id: single_head.clone(),
            reconciled: false,
            merged_head_count: 1,
        });
    }

    let (author_name, author_email, attribution) = caller_author_and_attribution(caller, repo_id);
    let stores = state.stores.clone();
    let repo_project_id = repo.project_id.clone();
    let repo_id_owned = repo_id.to_string();
    let format = proj.object_format;
    let index_dir = state.config.effective_index_dir();
    let metrics = Some(state.metrics.clone());
    let outcome = run_jj_rpc(move || async move {
        let settings = build_server_user_settings(&author_name, &author_email)?;
        crate::jj_engine::reconcile_op_heads(
            &stores,
            &repo_project_id,
            &repo_id_owned,
            format,
            attribution,
            &settings,
            &index_dir,
            metrics,
        )
        .await
        .map_err(tonic::Status::from)
    })
    .await?;
    record_actor_project(state, caller, &repo.project_id);
    Ok(outcome)
}

/// Server-held working copy and `jj-lib` execution service (`jjserver.v1.Workspaces`).
#[derive(Clone)]
pub struct WorkspacesServiceImpl {
    state: AppState,
}

impl WorkspacesServiceImpl {
    pub fn new(state: AppState) -> Self {
        Self { state }
    }

    async fn resolve_project_format(
        &self,
        project_id: &str,
    ) -> Result<ProjectFormat, tonic::Status> {
        if let Some(fmt) = self.state.project_formats.get(project_id) {
            return Ok(*fmt);
        }
        let proj = self
            .state
            .stores
            .objects
            .get_project(project_id)
            .await?
            .ok_or_else(|| tonic::Status::not_found(format!("project {project_id:?} not found")))?;
        self.state
            .project_formats
            .insert(project_id.to_string(), proj.object_format);
        Ok(proj.object_format)
    }

    async fn load_reconciled_repo(
        &self,
        project_id: &str,
        repo_id: &str,
        format: ProjectFormat,
        caller: &CallerIdentity,
    ) -> Result<std::sync::Arc<ReadonlyRepo>, tonic::Status> {
        let (author_name, author_email, attribution) =
            caller_author_and_attribution(caller, repo_id);
        let index_dir = self.state.config.effective_index_dir();
        let repo = crate::jj_engine::load_and_reconcile_repo_at_head_with_cache(
            &self.state.stores,
            project_id,
            repo_id,
            format,
            attribution,
            &author_name,
            &author_email,
            &index_dir,
            Some(self.state.metrics.clone()),
            Some(&self.state.repo_cache),
        )
        .await?;
        Ok(repo)
    }

    /// Loads `repo_id` reconciled at head, falling back to `fallback_op_id` (or the first live
    /// operation head when `fallback_op_id` is `None`) only when CAS reconciliation exhausts its
    /// bounded retries with `ABORTED` during a concurrent multi-writer burst. Subsequent mutations
    /// publish additively through the lock-free `OpHeadsStore` without fork amplification.
    async fn load_repo_for_write(
        &self,
        project_id: &str,
        repo_id: &str,
        format: ProjectFormat,
        caller: &CallerIdentity,
        fallback_op_id: Option<&[u8]>,
    ) -> Result<std::sync::Arc<ReadonlyRepo>, tonic::Status> {
        match self
            .load_reconciled_repo(project_id, repo_id, format, caller)
            .await
        {
            Ok(repo) => Ok(repo),
            Err(status) if status.code() == tonic::Code::Aborted => {
                let target_op = match fallback_op_id {
                    Some(op) if !op.is_empty() && op != ROOT_OPERATION_ID_BYTES => op.to_vec(),
                    _ => {
                        let heads = self.state.stores.op_heads.get_op_heads(repo_id).await?;
                        match heads.into_iter().next() {
                            Some(head) => head,
                            None => return Err(status),
                        }
                    }
                };
                tracing::debug!(
                    repo_id,
                    op_id = %hex::encode(&target_op),
                    "CAS reconcile contended during write burst; loading exact op for lock-free additive commit"
                );
                let (author_name, author_email, attribution) =
                    caller_author_and_attribution(caller, repo_id);
                let index_dir = self.state.config.effective_index_dir();
                let repo = crate::jj_engine::load_repo_at_op_id_with_cache(
                    &self.state.stores,
                    project_id,
                    repo_id,
                    format,
                    attribution,
                    &author_name,
                    &author_email,
                    &index_dir,
                    &target_op,
                    Some(self.state.metrics.clone()),
                    Some(&self.state.repo_cache),
                )
                .await?;
                Ok(repo)
            }
            Err(status) => Err(status),
        }
    }

    fn cache_repo(
        &self,
        repo_id: &str,
        caller: &CallerIdentity,
        repo: &std::sync::Arc<ReadonlyRepo>,
    ) {
        let (author_name, author_email, attribution) =
            caller_author_and_attribution(caller, repo_id);
        self.state.repo_cache.insert(
            repo_id,
            repo.op_id().as_bytes(),
            &author_name,
            &author_email,
            &attribution,
            repo.clone(),
        );
    }

    fn build_repo_workspace_metadata_bytes(
        ws_record: &WcStateRecord,
    ) -> Result<Vec<u8>, tonic::Status> {
        let payload = serde_json::json!({
            "workspace_id": ws_record.workspace_id,
            "project_id": ws_record.project_id,
            "repo_id": ws_record.repo_id,
            "workspace_name": ws_record.workspace_name,
            "wc_commit_id": hex::encode(&ws_record.wc_commit_id),
            "at_op_id": hex::encode(&ws_record.at_op_id),
            "owner_sub": ws_record.owner_sub,
            "owner_uid": ws_record.owner_uid,
            "updated_at_unix_ms": ws_record.updated_at_unix_ms,
        });
        serde_json::to_vec(&payload)
            .map_err(|e| tonic::Status::internal(format!("serialize workspace metadata: {e}")))
    }

    async fn persist_repo_workspace_metadata(
        &self,
        ws_record: &WcStateRecord,
    ) -> Result<(), tonic::Status> {
        let bytes = Self::build_repo_workspace_metadata_bytes(ws_record)?;
        self.state
            .stores
            .workspaces
            .put_repo_workspace_data(&ws_record.repo_id, &ws_record.workspace_name, &bytes)
            .await?;
        Ok(())
    }

    async fn resolve_base_commit_in_project(
        &self,
        repo: &ReadonlyRepo,
        workspace_name: &WorkspaceName,
        format: ProjectFormat,
        base_str: &str,
    ) -> Result<JjCommitObj, tonic::Status> {
        let trimmed = base_str.trim();
        if trimmed.len() == format.id_len() * 2 {
            if let Ok(bytes) = hex::decode(trimmed) {
                let cid = CommitId::from_bytes(&bytes);
                return repo.store().get_commit_async(&cid).await.map_err(|_| {
                    tonic::Status::not_found(format!(
                        "base_commit_id {trimmed:?} not found in project"
                    ))
                });
            }
        }
        evaluate_single_commit(repo, workspace_name, trimmed).await
    }
}

impl WorkspacesServiceImpl {
    async fn do_open_workspace(
        &self,
        request: tonic::Request<OpenWorkspaceRequest>,
    ) -> Result<tonic::Response<OpenWorkspaceResponse>, tonic::Status> {
        let caller = caller_from_extensions(&request);
        let req = request.into_inner();

        let project_id = req.project_id.trim();
        let repo_id = req.repo_id.trim();
        if project_id.is_empty() {
            return Err(tonic::Status::invalid_argument(
                "project_id must not be empty",
            ));
        }
        if repo_id.is_empty() {
            return Err(tonic::Status::invalid_argument("repo_id must not be empty"));
        }

        let (owner_sub, owner_uid) = {
            require_authenticated_if_strict(&self.state, &caller, "OpenWorkspace")?;
            check_actor_project_affinity(&self.state, &caller, project_id).await?;
            caller.check_open_workspace(project_id, repo_id, &self.state.access_policy)?
        };

        let ws_name = if req.name.trim().is_empty() {
            "default".to_string()
        } else {
            req.name.trim().to_string()
        };
        if ws_name.contains('/') || ws_name.contains('\0') {
            return Err(tonic::Status::invalid_argument(format!(
                "invalid workspace name {ws_name:?}: must not contain '/' or NUL"
            )));
        }
        let workspace_id = format!("{repo_id}/{ws_name}");
        let jj_ws_name = WorkspaceNameBuf::from(ws_name.clone());

        let proj = self.state.stores.objects.ensure_project(project_id).await?;
        self.state
            .stores
            .objects
            .register_repo(project_id, repo_id)
            .await?;
        let format = proj.object_format;
        self.state
            .project_formats
            .insert(project_id.to_string(), format);

        let _ws_lock = self
            .state
            .stores
            .workspaces
            .lock_workspace_for_open(
                &workspace_id,
                project_id,
                repo_id,
                &owner_sub,
                owner_uid.as_deref(),
            )
            .await?;

        let existing = self
            .state
            .stores
            .workspaces
            .get_workspace_state(&workspace_id)
            .await?;
        if let Some(ref prev) = existing {
            caller.check_workspace_owner(
                &prev.project_id,
                &prev.owner_sub,
                true,
                &self.state.access_policy,
            )?;
        }

        let mut repo = self
            .load_repo_for_write(project_id, repo_id, format, &caller, None)
            .await?;

        let requested_base_opt = if req.base_commit_id.trim().is_empty() {
            None
        } else {
            Some(
                self.resolve_base_commit_in_project(
                    repo.as_ref(),
                    &jj_ws_name,
                    format,
                    &req.base_commit_id,
                )
                .await?,
            )
        };

        let existing_wc_commit = match repo.view().get_wc_commit_id(&jj_ws_name) {
            Some(wc_id) if existing.is_some() => repo.store().get_commit_async(wc_id).await.ok(),
            _ => None,
        };

        let reuse_existing = match (&existing_wc_commit, &requested_base_opt) {
            (Some(_), None) => true,
            (Some(wc), Some(base)) => {
                wc.parent_ids() == std::slice::from_ref(base.id())
                    && wc.tree_ids() == base.tree_ids()
                    && wc.description().is_empty()
            }
            (None, _) => false,
        };

        let wc_commit = if reuse_existing {
            existing_wc_commit.unwrap()
        } else {
            let base_commit = match requested_base_opt {
                Some(b) => b,
                None => {
                    let root_id = repo.store().root_commit_id().clone();
                    repo.store()
                        .get_commit_async(&root_id)
                        .await
                        .map_err(|e| tonic::Status::internal(format!("load root commit: {e}")))?
                }
            };

            let mut tx = repo.start_transaction();
            if base_commit.id() != tx.repo().store().root_commit_id() {
                tx.repo_mut()
                    .index_commits(std::slice::from_ref(&base_commit))
                    .await
                    .map_err(|e| {
                        tonic::Status::internal(format!("index base commit failed: {e}"))
                    })?;
            }
            let builder = tx
                .repo_mut()
                .new_commit(vec![base_commit.id().clone()], base_commit.tree())
                .detach();
            let new_wc = write_commit_dedup(tx.repo_mut(), format, builder).await?;
            tx.repo_mut()
                .edit(jj_ws_name.clone(), &new_wc)
                .await
                .map_err(|e| tonic::Status::internal(format!("set workspace @ failed: {e}")))?;
            tx.repo_mut()
                .rebase_descendants()
                .await
                .map_err(|e| tonic::Status::internal(format!("rebase_descendants: {e}")))?;
            repo = tx
                .commit(format!("add workspace {ws_name}"))
                .await
                .map_err(|e| tonic::Status::internal(format!("commit open_workspace: {e}")))?;
            self.cache_repo(repo_id, &caller, &repo);
            new_wc
        };

        let applied_seq = existing.as_ref().map_or(0, |s| s.applied_seq);
        let ws_record = WcStateRecord {
            wc_key: compute_wc_key(&workspace_id),
            workspace_id: workspace_id.clone(),
            project_id: project_id.to_string(),
            repo_id: repo_id.to_string(),
            workspace_name: ws_name,
            wc_commit_id: wc_commit.id().as_bytes().to_vec(),
            at_op_id: repo.op_id().as_bytes().to_vec(),
            applied_seq,
            owner_sub,
            owner_uid,
            updated_at_unix_ms: chrono::Utc::now().timestamp_millis(),
        };
        self.state
            .stores
            .workspaces
            .upsert_workspace_state(&ws_record)
            .await?;
        self.persist_repo_workspace_metadata(&ws_record).await?;
        self.state
            .ws_applied_seqs
            .insert(workspace_id.clone(), applied_seq);
        record_actor_project(&self.state, &caller, project_id);

        let base_tree_id = clean_base_tree_hex(&wc_commit, format);
        let mut response = tonic::Response::new(OpenWorkspaceResponse {
            workspace_id,
            wc_commit_id: wc_commit.id().hex(),
            wc_change_id: encode_change_id_reverse_hex(wc_commit.change_id().as_bytes()),
            operation_id: repo.op_id().hex(),
            tree_id: base_tree_id.clone(),
        });
        if wc_commit.tree_ids().as_resolved().is_none() {
            if let Ok(val) = tonic::metadata::MetadataValue::try_from(base_tree_id.as_str()) {
                response
                    .metadata_mut()
                    .insert("x-jj-server-base-tree-id", val);
            }
        }
        Ok(response)
    }

    async fn pre_wait_for_seq(
        &self,
        caller: &CallerIdentity,
        workspace_id: &str,
        min_seq: i64,
        require_write: bool,
        metric_phase: &'static str,
    ) -> Result<(), tonic::Status> {
        if workspace_id.is_empty() || min_seq <= 0 {
            return Ok(());
        }
        let known_satisfied = self
            .state
            .ws_applied_seqs
            .get(workspace_id)
            .is_some_and(|s| *s >= min_seq);
        if known_satisfied {
            return Ok(());
        }
        let ws_pre = self
            .state
            .stores
            .workspaces
            .get_workspace_state(workspace_id)
            .await?
            .ok_or_else(|| {
                tonic::Status::not_found(format!("workspace {workspace_id:?} not found"))
            })?;
        caller.check_workspace_owner(
            &ws_pre.project_id,
            &ws_pre.owner_sub,
            require_write,
            &self.state.access_policy,
        )?;
        self.state
            .ws_applied_seqs
            .insert(workspace_id.to_string(), ws_pre.applied_seq);
        if ws_pre.applied_seq < min_seq {
            let t_wait = Instant::now();
            let flush_timeout =
                Duration::from_secs(self.state.config.workspaces_flush_timeout_seconds);
            let waited_ws = self
                .state
                .stores
                .workspaces
                .wait_for_seq(workspace_id, min_seq, flush_timeout)
                .await?;
            self.state
                .ws_applied_seqs
                .insert(workspace_id.to_string(), waited_ws.applied_seq);
            self.state
                .metrics
                .record_phase(metric_phase, t_wait.elapsed());
        }
        Ok(())
    }

    async fn do_write_changes(
        &self,
        request: tonic::Request<WriteChangesRequest>,
    ) -> Result<tonic::Response<WriteChangesResponse>, tonic::Status> {
        let t_total = Instant::now();
        let caller = caller_from_extensions(&request);
        require_authenticated_if_strict(&self.state, &caller, "WriteChanges")?;
        caller.check_write_allowed()?;
        let req = request.into_inner();
        if req.workspace_id.is_empty() {
            return Err(tonic::Status::invalid_argument(
                "workspace_id must not be empty",
            ));
        }

        let t_ws = Instant::now();
        let (ws_project_id, format) = if !matches!(caller, CallerIdentity::Actor { .. }) {
            if let Some(cached) = self.state.wc_meta_cache.get(&req.workspace_id) {
                let (proj_id, fmt) = cached.value().clone();
                caller.check_project_access(&proj_id, true, &self.state.access_policy)?;
                (proj_id, fmt)
            } else {
                let ws = self
                    .state
                    .stores
                    .workspaces
                    .get_workspace_state(&req.workspace_id)
                    .await?
                    .ok_or_else(|| {
                        tonic::Status::not_found(format!(
                            "workspace {:?} not found",
                            req.workspace_id
                        ))
                    })?;
                caller.check_workspace_owner(
                    &ws.project_id,
                    &ws.owner_sub,
                    true,
                    &self.state.access_policy,
                )?;
                let format = self.resolve_project_format(&ws.project_id).await?;
                self.state
                    .wc_meta_cache
                    .insert(req.workspace_id.clone(), (ws.project_id.clone(), format));
                (ws.project_id, format)
            }
        } else {
            let ws = self
                .state
                .stores
                .workspaces
                .get_workspace_state(&req.workspace_id)
                .await?
                .ok_or_else(|| {
                    tonic::Status::not_found(format!("workspace {:?} not found", req.workspace_id))
                })?;
            caller.check_workspace_owner(
                &ws.project_id,
                &ws.owner_sub,
                true,
                &self.state.access_policy,
            )?;
            let format = self.resolve_project_format(&ws.project_id).await?;
            self.state
                .wc_meta_cache
                .insert(req.workspace_id.clone(), (ws.project_id.clone(), format));
            (ws.project_id, format)
        };
        self.state
            .metrics
            .record_phase("wc_get_state", t_ws.elapsed());

        // Validate sequence continuity and paths upfront before writing immutable objects.
        for (idx, entry) in req.changes.iter().enumerate() {
            let expected_seq = req.first_seq + idx as i64;
            if entry.seq != expected_seq {
                return Err(tonic::Status::invalid_argument(format!(
                    "non-consecutive ChangeEntry.seq={}, expected {expected_seq}",
                    entry.seq
                )));
            }
            parse_safe_repo_path(&entry.path)?;
            if entry.kind() == ChangeKind::Unspecified {
                return Err(tonic::Status::invalid_argument(format!(
                    "ChangeEntry.kind must be specified for path {:?}",
                    entry.path
                )));
            }
            if entry.kind() == ChangeKind::Symlink {
                crate::limits::validate_symlink_target(&entry.symlink_target).map_err(
                    |status| {
                        tonic::Status::invalid_argument(format!(
                            "invalid symlink target for {:?}: {}",
                            entry.path,
                            status.message()
                        ))
                    },
                )?;
            }
        }

        // Write blobs and symlinks to ObjectStore FIRST, then record pending wc changes.
        let t_hash = Instant::now();
        let mut blob_items: Vec<(Vec<u8>, &[u8], [u8; 32])> = Vec::new();
        let mut pending = Vec::with_capacity(req.changes.len());
        for entry in &req.changes {
            let proto_kind = entry.kind();
            match proto_kind {
                ChangeKind::File | ChangeKind::Executable => {
                    let is_exec = proto_kind == ChangeKind::Executable || entry.executable;
                    let blob_id = compute_git_blob_hash_with_format(format, &entry.content);
                    let sha256 = compute_content_sha256(&entry.content);
                    blob_items.push((blob_id.clone(), entry.content.as_slice(), sha256));
                    pending.push(PendingWcChange {
                        path: entry.path.clone(),
                        seq: entry.seq,
                        kind: if is_exec {
                            WcChangeKind::Executable
                        } else {
                            WcChangeKind::File
                        },
                        object_id: Some(blob_id),
                        size_bytes: entry.content.len() as i64,
                    });
                }
                ChangeKind::Symlink => {
                    let sym_id = compute_git_symlink_hash(format, &entry.symlink_target);
                    self.state
                        .stores
                        .objects
                        .put_symlink(&ws_project_id, &sym_id, &entry.symlink_target)
                        .await?;
                    pending.push(PendingWcChange {
                        path: entry.path.clone(),
                        seq: entry.seq,
                        kind: WcChangeKind::Symlink,
                        object_id: Some(sym_id),
                        size_bytes: entry.symlink_target.len() as i64,
                    });
                }
                ChangeKind::Delete => {
                    pending.push(PendingWcChange {
                        path: entry.path.clone(),
                        seq: entry.seq,
                        kind: WcChangeKind::Delete,
                        object_id: None,
                        size_bytes: 0,
                    });
                }
                ChangeKind::Unspecified => unreachable!("validated above"),
            }
        }
        self.state
            .metrics
            .record_phase("wc_hash_blobs", t_hash.elapsed());

        let t_blobs = Instant::now();
        if !blob_items.is_empty() {
            let batch_refs: Vec<(&[u8], &[u8], [u8; 32])> = blob_items
                .iter()
                .map(|(oid, content, sha)| (oid.as_slice(), *content, *sha))
                .collect();
            self.state
                .stores
                .objects
                .put_blobs_batch(&ws_project_id, &batch_refs)
                .await?;
        }
        self.state
            .metrics
            .record_phase("wc_put_blobs", t_blobs.elapsed());

        let t_wc = Instant::now();
        let outcome = self
            .state
            .stores
            .workspaces
            .write_wc_changes(
                &req.workspace_id,
                req.first_seq,
                &pending,
                self.state.config.workspaces_max_pending_bytes,
            )
            .await?;
        self.state
            .ws_applied_seqs
            .insert(req.workspace_id.clone(), outcome.applied_seq);
        self.state
            .metrics
            .record_phase("wc_write_changes", t_wc.elapsed());
        self.state
            .metrics
            .record_phase("wc_total", t_total.elapsed());

        Ok(tonic::Response::new(WriteChangesResponse {
            applied_seq: outcome.applied_seq,
            pending_bytes: outcome.pending_bytes,
        }))
    }

    async fn do_run_actions(
        &self,
        request: tonic::Request<RunActionsRequest>,
    ) -> Result<tonic::Response<RunActionsResponse>, tonic::Status> {
        let t_total = Instant::now();
        let caller = caller_from_extensions(&request);
        require_authenticated_if_strict(&self.state, &caller, "RunActions")?;
        caller.check_write_allowed()?;
        let req = request.into_inner();
        let _span = tracing::info_span!(
            "RunActions",
            workspace_id = %req.workspace_id,
            min_seq = req.min_seq,
            actions = req.actions.len()
        )
        .entered();
        if req.workspace_id.is_empty() {
            return Err(tonic::Status::invalid_argument(
                "workspace_id must not be empty",
            ));
        }

        let t_pre = Instant::now();
        let mut flush_waited = Duration::ZERO;
        let known_satisfied = req.min_seq <= 0
            || self
                .state
                .ws_applied_seqs
                .get(&req.workspace_id)
                .is_some_and(|s| *s >= req.min_seq);
        if !known_satisfied {
            let ws_pre = self
                .state
                .stores
                .workspaces
                .get_workspace_state(&req.workspace_id)
                .await?
                .ok_or_else(|| {
                    tonic::Status::not_found(format!("workspace {:?} not found", req.workspace_id))
                })?;
            caller.check_workspace_owner(
                &ws_pre.project_id,
                &ws_pre.owner_sub,
                true,
                &self.state.access_policy,
            )?;
            self.state
                .ws_applied_seqs
                .insert(req.workspace_id.clone(), ws_pre.applied_seq);
            self.state
                .metrics
                .record_phase("ra_pre_state", t_pre.elapsed());

            let t_wait = Instant::now();
            if ws_pre.applied_seq < req.min_seq {
                let flush_timeout =
                    Duration::from_secs(self.state.config.workspaces_flush_timeout_seconds);
                let waited_ws = self
                    .state
                    .stores
                    .workspaces
                    .wait_for_seq(&req.workspace_id, req.min_seq, flush_timeout)
                    .await?;
                self.state
                    .ws_applied_seqs
                    .insert(req.workspace_id.clone(), waited_ws.applied_seq);
            }
            flush_waited = t_wait.elapsed();
        } else {
            self.state
                .metrics
                .record_phase("ra_pre_state", Duration::ZERO);
        }
        self.state
            .metrics
            .record_phase("ra_flush_wait", flush_waited);

        let t_lock = Instant::now();
        let (mut _ws_lock, mut ws) = self
            .state
            .stores
            .workspaces
            .lock_and_get_workspace_state(&req.workspace_id)
            .await?
            .ok_or_else(|| {
                tonic::Status::not_found(format!("workspace {:?} not found", req.workspace_id))
            })?;
        caller.check_workspace_owner(
            &ws.project_id,
            &ws.owner_sub,
            true,
            &self.state.access_policy,
        )?;
        check_actor_project_affinity(&self.state, &caller, &ws.project_id).await?;
        if req.min_seq > 0 && ws.applied_seq < req.min_seq {
            drop(_ws_lock);
            let flush_timeout =
                Duration::from_secs(self.state.config.workspaces_flush_timeout_seconds);
            let waited_ws = self
                .state
                .stores
                .workspaces
                .wait_for_seq(&req.workspace_id, req.min_seq, flush_timeout)
                .await?;
            self.state
                .ws_applied_seqs
                .insert(req.workspace_id.clone(), waited_ws.applied_seq);
            let (guard, relocked_ws) = self
                .state
                .stores
                .workspaces
                .lock_and_get_workspace_state(&req.workspace_id)
                .await?
                .ok_or_else(|| {
                    tonic::Status::not_found(format!("workspace {:?} was closed", req.workspace_id))
                })?;
            caller.check_workspace_owner(
                &relocked_ws.project_id,
                &relocked_ws.owner_sub,
                true,
                &self.state.access_policy,
            )?;
            _ws_lock = guard;
            ws = relocked_ws;
        }
        self.state
            .ws_applied_seqs
            .insert(req.workspace_id.clone(), ws.applied_seq);

        let format = self.resolve_project_format(&ws.project_id).await?;
        let jj_ws_name = WorkspaceNameBuf::from(ws.workspace_name.clone());
        self.state
            .metrics
            .record_phase("ra_row_lock", t_lock.elapsed());

        let t_repo = Instant::now();
        let mut repo = self
            .load_repo_for_write(
                &ws.project_id,
                &ws.repo_id,
                format,
                &caller,
                Some(&ws.at_op_id),
            )
            .await?;
        self.state
            .metrics
            .record_phase("ra_repo_load", t_repo.elapsed());

        let t_pend = Instant::now();
        let pending = self
            .state
            .stores
            .workspaces
            .list_pending_changes(&req.workspace_id)
            .await?;
        let snapshotted_max_seq = pending.iter().map(|c| c.seq).max();
        self.state
            .metrics
            .record_snapshot_paths(pending.len() as u64);
        self.state
            .metrics
            .record_phase("ra_list_pending", t_pend.elapsed());

        let t_snap = Instant::now();
        let mut tx = repo.start_transaction();
        let mut outcome = ActionBatchOutcome::default();

        let view_wc_commit =
            get_or_create_wc_commit(tx.repo_mut(), &jj_ws_name, format, &mut outcome).await?;
        let actor_last_wc_id = CommitId::from_bytes(&ws.wc_commit_id);
        let actor_base_tree = if *view_wc_commit.id() == actor_last_wc_id {
            view_wc_commit.tree()
        } else {
            match tx.repo().store().get_commit_async(&actor_last_wc_id).await {
                Ok(c) => c.tree(),
                Err(_) => view_wc_commit.tree(),
            }
        };

        // `pre_action_actor_tree` is the exact tree materialized on the actor's disk right now.
        let pre_action_actor_tree = apply_pending_changes_to_tree(
            &ws.project_id,
            self.state.stores.objects.as_ref(),
            tx.repo().store(),
            &actor_base_tree,
            &pending,
        )
        .await?;

        let snapshotted_wc_tree = if *view_wc_commit.id() == actor_last_wc_id {
            pre_action_actor_tree.clone()
        } else {
            apply_pending_changes_to_tree(
                &ws.project_id,
                self.state.stores.objects.as_ref(),
                tx.repo().store(),
                &view_wc_commit.tree(),
                &pending,
            )
            .await?
        };

        let direct_commit_action =
            if req.actions.len() == 1 && *view_wc_commit.id() == actor_last_wc_id {
                match req.actions[0].action.as_ref() {
                    Some(action::Action::Commit(c)) if c.paths.is_empty() => Some(c),
                    _ => None,
                }
            } else {
                None
            };

        if direct_commit_action.is_none()
            && snapshotted_wc_tree.tree_ids_and_labels()
                != view_wc_commit.tree().tree_ids_and_labels()
        {
            let builder = tx
                .repo_mut()
                .rewrite_commit(&view_wc_commit)
                .set_tree(snapshotted_wc_tree.clone())
                .detach();
            let new_wc = write_commit_dedup(tx.repo_mut(), format, builder).await?;
            outcome.record_touched(new_wc.id());
            tx.repo_mut()
                .set_wc_commit(jj_ws_name.clone(), new_wc.id().clone())
                .map_err(|e| tonic::Status::internal(format!("snapshot set_wc_commit: {e}")))?;
            tx.repo_mut().rebase_descendants().await.map_err(|e| {
                tonic::Status::internal(format!("snapshot rebase_descendants: {e}"))
            })?;
            if req.actions.is_empty() {
                tx.set_is_snapshot(true);
                outcome.push_tx_desc("snapshot working copy");
            }
        }
        self.state
            .metrics
            .record_phase("ra_snapshot", t_snap.elapsed());

        let t_act = Instant::now();
        let mut logical_commits_in_batch: u64 = 0;
        if let Some(c) = direct_commit_action {
            let start = Instant::now();
            let res = run_commit_with_snapshotted_tree(
                &mut tx,
                &jj_ws_name,
                format,
                &view_wc_commit,
                snapshotted_wc_tree,
                &c.message,
                &mut outcome,
            )
            .await;
            self.state
                .metrics
                .record_action_duration("commit", start.elapsed());
            res?;
            logical_commits_in_batch += 1;
        } else {
            for act in &req.actions {
                let label = action_metric_label(act);
                let start = Instant::now();
                let res = execute_action(&mut tx, &jj_ws_name, format, act, &mut outcome).await;
                self.state
                    .metrics
                    .record_action_duration(label, start.elapsed());
                res?;
                if matches!(
                    act.action.as_ref(),
                    Some(action::Action::Commit(_) | action::Action::Merge(_))
                ) {
                    logical_commits_in_batch += 1;
                }
            }
        }

        let _ = get_or_create_wc_commit(tx.repo_mut(), &jj_ws_name, format, &mut outcome).await?;
        self.state
            .metrics
            .record_phase("ra_action", t_act.elapsed());

        let t_tx = Instant::now();
        if tx.repo().has_changes() {
            let tx_desc = if outcome.tx_descriptions.is_empty() {
                "run actions".to_string()
            } else {
                outcome.tx_descriptions.join("; ")
            };
            repo = tx
                .commit(tx_desc)
                .await
                .map_err(|e| tonic::Status::internal(format!("commit run_actions: {e}")))?;
            for _ in 0..logical_commits_in_batch {
                self.state.metrics.record_logical_commit(&ws.project_id);
            }
            self.cache_repo(&ws.repo_id, &caller, &repo);
            if let Some(preds) = &repo.operation().store_operation().commit_predecessors {
                for cid in preds.keys() {
                    outcome.record_touched(cid);
                }
            }
        }
        self.state
            .metrics
            .record_phase("ra_tx_commit", t_tx.elapsed());

        let t_post_state = Instant::now();
        let final_wc_id = repo
            .view()
            .get_wc_commit_id(&jj_ws_name)
            .cloned()
            .ok_or_else(|| tonic::Status::internal("workspace missing @ after RunActions"))?;
        let final_wc_commit = repo
            .store()
            .get_commit_async(&final_wc_id)
            .await
            .map_err(|e| tonic::Status::internal(format!("load final @ commit: {e}")))?;

        let mut updated_ws = ws.clone();
        updated_ws.wc_commit_id = final_wc_commit.id().as_bytes().to_vec();
        updated_ws.at_op_id = repo.op_id().as_bytes().to_vec();
        updated_ws.updated_at_unix_ms = chrono::Utc::now().timestamp_millis();
        if let Some(max_seq) = snapshotted_max_seq {
            updated_ws.applied_seq = updated_ws.applied_seq.max(max_seq);
        }
        let repo_ws_bytes = Self::build_repo_workspace_metadata_bytes(&updated_ws)?;
        self.state
            .stores
            .workspaces
            .commit_workspace_snapshot_state_and_repo_data(
                &req.workspace_id,
                &updated_ws,
                snapshotted_max_seq,
                &repo_ws_bytes,
            )
            .await?;
        self.state
            .ws_applied_seqs
            .insert(req.workspace_id.clone(), updated_ws.applied_seq);
        self.state
            .metrics
            .record_phase("ra_post_state", t_post_state.elapsed());

        let t_diff = Instant::now();
        // Collect conflicted paths across final `@`, `created_commit_id`, and any newly
        // created/rewritten commits that remain visible in the repository view.
        let wc_tree = final_wc_commit.tree();
        let mut conflicted_set: BTreeSet<String> = collect_conflicted_paths(&wc_tree)?;
        if let Some(ref created_id) = outcome.created_commit_id {
            if let Ok(created_c) = repo.store().get_commit_async(created_id).await {
                conflicted_set.extend(collect_conflicted_paths(&created_c.tree())?);
            }
        }
        let visible_heads: Vec<CommitId> = repo.view().heads().iter().cloned().collect();
        for touched_id in &outcome.touched_commit_ids {
            let is_visible = visible_heads.iter().any(|h| {
                h == touched_id || repo.index().is_ancestor(touched_id, h).unwrap_or(false)
            });
            if is_visible {
                if let Ok(c) = repo.store().get_commit_async(touched_id).await {
                    conflicted_set.extend(collect_conflicted_paths(&c.tree())?);
                }
            }
        }

        let mut working_copy_changes =
            diff_trees_to_changes(repo.store(), &pre_action_actor_tree, &wc_tree).await?;
        materialize_missing_wc_conflicts(repo.store(), &wc_tree, &mut working_copy_changes).await?;
        self.state
            .metrics
            .record_phase("ra_post_diff", t_diff.elapsed());
        self.state
            .metrics
            .record_phase("ra_total", t_total.elapsed());

        let created_commit_id = outcome
            .created_commit_id
            .map(|id| id.hex())
            .unwrap_or_default();
        let touched_commit_ids = outcome
            .touched_commit_ids
            .into_iter()
            .map(|id| id.hex())
            .collect();

        let mut response = tonic::Response::new(RunActionsResponse {
            wc_commit_id: final_wc_commit.id().hex(),
            wc_change_id: encode_change_id_reverse_hex(final_wc_commit.change_id().as_bytes()),
            operation_id: repo.op_id().hex(),
            output: outcome.output,
            conflicted_paths: conflicted_set.into_iter().collect(),
            working_copy_changes,
            created_commit_id,
            touched_commit_ids,
        });
        let base_tree_hex = clean_base_tree_hex(&final_wc_commit, format);
        if let Ok(val) = tonic::metadata::MetadataValue::try_from(base_tree_hex.as_str()) {
            response.metadata_mut().insert("x-wc-tree-id", val.clone());
            if final_wc_commit.tree_ids().as_resolved().is_none() {
                response
                    .metadata_mut()
                    .insert("x-jj-server-base-tree-id", val);
            }
        }
        Ok(response)
    }

    async fn do_query(
        &self,
        request: tonic::Request<QueryRequest>,
    ) -> Result<tonic::Response<QueryResponse>, tonic::Status> {
        let t_total = Instant::now();
        let caller = caller_from_extensions(&request);
        require_authenticated_if_strict(&self.state, &caller, "Query")?;
        let req = request.into_inner();
        let _span = tracing::info_span!(
            "Query",
            workspace_id = %req.workspace_id,
            min_seq = req.min_seq,
            command = %req.command
        )
        .entered();
        if req.workspace_id.is_empty() {
            return Err(tonic::Status::invalid_argument(
                "workspace_id must not be empty",
            ));
        }

        let mut ws = self
            .state
            .stores
            .workspaces
            .get_workspace_state(&req.workspace_id)
            .await?
            .ok_or_else(|| {
                tonic::Status::not_found(format!("workspace {:?} not found", req.workspace_id))
            })?;
        caller.check_workspace_owner(
            &ws.project_id,
            &ws.owner_sub,
            false,
            &self.state.access_policy,
        )?;
        check_actor_project_affinity(&self.state, &caller, &ws.project_id).await?;

        let t_wait = Instant::now();
        if req.min_seq > 0 && ws.applied_seq < req.min_seq {
            let flush_timeout =
                Duration::from_secs(self.state.config.workspaces_flush_timeout_seconds);
            ws = self
                .state
                .stores
                .workspaces
                .wait_for_seq(&req.workspace_id, req.min_seq, flush_timeout)
                .await?;
        }
        self.state
            .metrics
            .record_phase("q_flush_wait", t_wait.elapsed());

        let pending_initial = self
            .state
            .stores
            .workspaces
            .list_pending_changes(&req.workspace_id)
            .await?;

        let t_lock = Instant::now();
        let _ws_lock;
        let mut pending = pending_initial;
        if !pending.is_empty() {
            let (guard, locked_ws) = self
                .state
                .stores
                .workspaces
                .lock_and_get_workspace_state(&req.workspace_id)
                .await?
                .ok_or_else(|| {
                    tonic::Status::not_found(format!("workspace {:?} was closed", req.workspace_id))
                })?;
            caller.check_workspace_owner(
                &locked_ws.project_id,
                &locked_ws.owner_sub,
                false,
                &self.state.access_policy,
            )?;
            _ws_lock = Some(guard);
            ws = locked_ws;
            pending = self
                .state
                .stores
                .workspaces
                .list_pending_changes(&req.workspace_id)
                .await?;
        } else {
            _ws_lock = None;
        }
        self.state
            .metrics
            .record_phase("q_row_lock", t_lock.elapsed());

        let format = self.resolve_project_format(&ws.project_id).await?;
        let jj_ws_name = WorkspaceNameBuf::from(ws.workspace_name.clone());

        let t_repo = Instant::now();
        let mut repo = self
            .load_reconciled_repo(&ws.project_id, &ws.repo_id, format, &caller)
            .await?;
        self.state
            .metrics
            .record_phase("q_repo_load", t_repo.elapsed());

        let snapshotted_max_seq = pending.iter().map(|c| c.seq).max();
        self.state
            .metrics
            .record_snapshot_paths(pending.len() as u64);

        let t_snap = Instant::now();
        if !pending.is_empty() {
            let mut tx = repo.start_transaction();
            let mut dummy_outcome = ActionBatchOutcome::default();
            let view_wc_commit =
                get_or_create_wc_commit(tx.repo_mut(), &jj_ws_name, format, &mut dummy_outcome)
                    .await?;
            let new_tree = apply_pending_changes_to_tree(
                &ws.project_id,
                self.state.stores.objects.as_ref(),
                tx.repo().store(),
                &view_wc_commit.tree(),
                &pending,
            )
            .await?;

            if new_tree.tree_ids_and_labels() != view_wc_commit.tree().tree_ids_and_labels() {
                tx.set_is_snapshot(true);
                let builder = tx
                    .repo_mut()
                    .rewrite_commit(&view_wc_commit)
                    .set_tree(new_tree)
                    .detach();
                let new_wc = write_commit_dedup(tx.repo_mut(), format, builder).await?;
                tx.repo_mut()
                    .set_wc_commit(jj_ws_name.clone(), new_wc.id().clone())
                    .map_err(|e| tonic::Status::internal(format!("query snapshot set_wc: {e}")))?;
                tx.repo_mut()
                    .rebase_descendants()
                    .await
                    .map_err(|e| tonic::Status::internal(format!("query snapshot rebase: {e}")))?;
                repo = tx
                    .commit("snapshot working copy")
                    .await
                    .map_err(|e| tonic::Status::internal(format!("query snapshot commit: {e}")))?;
                self.cache_repo(&ws.repo_id, &caller, &repo);
            }

            if let Some(wc_id) = repo.view().get_wc_commit_id(&jj_ws_name) {
                let mut updated_ws = ws.clone();
                updated_ws.wc_commit_id = wc_id.as_bytes().to_vec();
                updated_ws.at_op_id = repo.op_id().as_bytes().to_vec();
                updated_ws.updated_at_unix_ms = chrono::Utc::now().timestamp_millis();
                if let Some(max_seq) = snapshotted_max_seq {
                    updated_ws.applied_seq = updated_ws.applied_seq.max(max_seq);
                }
                let repo_ws_bytes = Self::build_repo_workspace_metadata_bytes(&updated_ws)?;
                self.state
                    .stores
                    .workspaces
                    .commit_workspace_snapshot_state_and_repo_data(
                        &req.workspace_id,
                        &updated_ws,
                        snapshotted_max_seq,
                        &repo_ws_bytes,
                    )
                    .await?;
                self.state
                    .ws_applied_seqs
                    .insert(req.workspace_id.clone(), updated_ws.applied_seq);
            }
        }
        self.state
            .metrics
            .record_phase("q_snapshot", t_snap.elapsed());

        let wc_id = repo
            .view()
            .get_wc_commit_id(&jj_ws_name)
            .cloned()
            .unwrap_or_else(|| CommitId::from_bytes(&ws.wc_commit_id));
        let wc_commit = repo
            .store()
            .get_commit_async(&wc_id)
            .await
            .map_err(|e| tonic::Status::internal(format!("load @ commit for query: {e}")))?;

        let published_op_hex = repo.op_id().hex();

        let t_exec = Instant::now();
        // Allow Query args to reference full commit IDs from sibling task repos in the same
        // project without publishing an operation head.
        let query_repo = {
            let mut tmp_tx = repo.start_transaction();
            ensure_foreign_commits_indexed(tmp_tx.repo_mut(), &req.args).await?;
            if tmp_tx.repo().has_changes() {
                tmp_tx
                    .write("ephemeral query index")
                    .await
                    .map(|u| u.leave_unpublished())
                    .unwrap_or_else(|_| repo.clone())
            } else {
                repo.clone()
            }
        };

        let qres = execute_query(
            &query_repo,
            &jj_ws_name,
            &wc_commit,
            &req.command,
            &req.args,
            req.max_bytes,
        )
        .await?;
        self.state.metrics.record_phase("q_exec", t_exec.elapsed());
        self.state
            .metrics
            .record_phase("q_total", t_total.elapsed());

        Ok(tonic::Response::new(QueryResponse {
            output: qres.output,
            exit_code: qres.exit_code,
            wc_commit_id: wc_commit.id().hex(),
            operation_id: published_op_hex,
            resolved_commit_ids: qres.resolved_commit_ids,
            truncated: qres.truncated,
        }))
    }

    async fn do_checkout(
        &self,
        request: tonic::Request<CheckoutRequest>,
    ) -> Result<tonic::Response<CheckoutResponse>, tonic::Status> {
        let caller = caller_from_extensions(&request);
        let req = request.into_inner();
        let project_id = self
            .validate_read_project_and_caller(&caller, &req.project_id, "Checkout")
            .await?;
        let to_commit_str = req.to_commit_id.trim();
        if to_commit_str.is_empty() {
            return Err(tonic::Status::invalid_argument(
                "to_commit_id must not be empty",
            ));
        }

        let format = self.resolve_project_format(&project_id).await?;
        let settings = build_server_user_settings("jj-server-checkout", "checkout@jjserver.local")?;
        let signer = Signer::from_settings(&settings)
            .map_err(|e| tonic::Status::internal(format!("signer init: {e}")))?;
        let merge_options = MergeOptions::from_settings(&settings)
            .map_err(|e| tonic::Status::internal(format!("merge options: {e}")))?;
        let (_, _, attribution) = caller_author_and_attribution(&caller, &req.repo_id);
        let backend = Box::new(InProcessJjBackend::new(
            project_id.clone(),
            format,
            attribution,
            self.state.stores.clone(),
        ));
        let store = JjStore::new(backend, signer, merge_options);

        let to_commit = if to_commit_str.len() == format.id_len() * 2 {
            let bytes = hex::decode(to_commit_str).map_err(|_| {
                tonic::Status::invalid_argument(format!(
                    "invalid to_commit_id hex {to_commit_str:?}"
                ))
            })?;
            check_commit_scoped_commit(&caller, &project_id, &bytes)?;
            let cid = CommitId::from_bytes(&bytes);
            store.get_commit_async(&cid).await.map_err(|_| {
                tonic::Status::not_found(format!(
                    "commit {to_commit_str:?} not found in project {project_id:?}"
                ))
            })?
        } else if !req.repo_id.trim().is_empty() {
            let repo_id = req.repo_id.trim();
            check_repo_caller_access(
                &self.state,
                &caller,
                &project_id,
                repo_id,
                false,
                false,
                "Checkout",
            )
            .await?;
            let repo_rec = self
                .state
                .stores
                .objects
                .get_repo(repo_id)
                .await?
                .ok_or_else(|| {
                    tonic::Status::not_found(format!("repository {repo_id:?} not found"))
                })?;
            if repo_rec.project_id != project_id {
                return Err(tonic::Status::permission_denied(format!(
                    "repository {repo_id:?} belongs to project {:?}, not {:?}",
                    repo_rec.project_id, project_id
                )));
            }
            let repo = self
                .load_reconciled_repo(&project_id, repo_id, format, &caller)
                .await?;
            evaluate_single_commit(repo.as_ref(), WorkspaceName::DEFAULT, to_commit_str).await?
        } else {
            return Err(tonic::Status::invalid_argument(format!(
                "to_commit_id {to_commit_str:?} must be a {}-char hex digest (or specify repo_id)",
                format.id_len() * 2
            )));
        };
        check_commit_scoped_commit(&caller, &project_id, to_commit.id().as_bytes())?;

        let from_tree = if req.from_tree_id.trim().is_empty() {
            MergedTree::resolved(store.clone(), store.empty_tree_id().clone())
        } else {
            let from_hex = req.from_tree_id.trim();
            let from_bytes = hex::decode(from_hex).map_err(|_| {
                tonic::Status::invalid_argument(format!("invalid from_tree_id hex {from_hex:?}"))
            })?;
            validate_oid_len(&from_bytes, format.id_len(), "from_tree_id")?;
            if !is_empty_tree_id(&from_bytes, format) {
                if let CallerIdentity::CommitScoped {
                    commit_id: bound_commit,
                    base_tree_id,
                    base_commit_id,
                    ..
                } = &caller
                {
                    let reachable = load_commit_reachable_objects(
                        &self.state,
                        &project_id,
                        format,
                        bound_commit,
                    )
                    .await?;
                    let mut allowed_base = base_tree_id.as_deref() == Some(from_bytes.as_slice())
                        || reachable.root_trees.contains(&from_bytes);
                    if !allowed_base {
                        if let Some(base_cid) = base_commit_id {
                            let base_reachable = load_commit_reachable_objects(
                                &self.state,
                                &project_id,
                                format,
                                base_cid,
                            )
                            .await?;
                            allowed_base = base_reachable.root_trees.contains(&from_bytes);
                        }
                    }
                    if !allowed_base {
                        return Err(tonic::Status::permission_denied(format!(
                            "from_tree_id {from_hex} is not authorized by commit-scoped credential"
                        )));
                    }
                }
                let exists = self
                    .state
                    .stores
                    .objects
                    .get_tree(&project_id, &from_bytes)
                    .await?;
                if exists.is_none() {
                    return Err(tonic::Status::not_found(format!(
                        "from_tree_id {from_hex:?} not found in project {project_id:?}"
                    )));
                }
            }
            MergedTree::resolved(store.clone(), TreeId::from_bytes(&from_bytes))
        };

        let to_tree = to_commit.tree();
        let changes = diff_trees_to_changes(&store, &from_tree, &to_tree).await?;

        Ok(tonic::Response::new(CheckoutResponse {
            commit_id: to_commit.id().hex(),
            tree_id: primary_tree_hex(&to_commit, format),
            changes,
        }))
    }

    async fn do_close_workspace(
        &self,
        request: tonic::Request<CloseWorkspaceRequest>,
    ) -> Result<tonic::Response<CloseWorkspaceResponse>, tonic::Status> {
        let caller = caller_from_extensions(&request);
        require_authenticated_if_strict(&self.state, &caller, "CloseWorkspace")?;
        caller.check_write_allowed()?;
        let req = request.into_inner();
        if req.workspace_id.is_empty() {
            return Err(tonic::Status::invalid_argument(
                "workspace_id must not be empty",
            ));
        }

        let Some(ws_pre) = self
            .state
            .stores
            .workspaces
            .get_workspace_state(&req.workspace_id)
            .await?
        else {
            return Ok(tonic::Response::new(CloseWorkspaceResponse {
                closed: false,
            }));
        };
        caller.check_workspace_owner(
            &ws_pre.project_id,
            &ws_pre.owner_sub,
            true,
            &self.state.access_policy,
        )?;

        let _ws_lock = self
            .state
            .stores
            .workspaces
            .lock_workspace(&req.workspace_id)
            .await?;
        let closed = self
            .state
            .stores
            .workspaces
            .delete_workspace(&req.workspace_id)
            .await?;
        self.state.ws_applied_seqs.remove(&req.workspace_id);
        self.state.wc_meta_cache.remove(&req.workspace_id);
        if closed {
            self.state.actor_projects.remove(&ws_pre.owner_sub);
        }

        Ok(tonic::Response::new(CloseWorkspaceResponse { closed }))
    }

    async fn validate_read_project_and_caller(
        &self,
        caller: &CallerIdentity,
        raw_project_id: &str,
        rpc_name: &str,
    ) -> Result<String, tonic::Status> {
        require_authenticated_if_strict(&self.state, caller, rpc_name)?;
        let project_id = raw_project_id.trim();
        crate::limits::validate_identifier_len("project_id", project_id)?;
        if project_id.contains('/') || project_id.chars().any(char::is_control) {
            return Err(tonic::Status::invalid_argument(
                "project_id must not contain '/' or control characters",
            ));
        }
        check_caller_project_access(&self.state, caller, project_id, false, rpc_name).await?;
        Ok(project_id.to_string())
    }

    async fn do_read_tree(
        &self,
        request: tonic::Request<WsReadTreeRequest>,
    ) -> Result<tonic::Response<WsReadTreeResponse>, tonic::Status> {
        use futures::{StreamExt as _, TryStreamExt as _};

        let caller = caller_from_extensions(&request);
        let req = request.into_inner();
        let project_id = self
            .validate_read_project_and_caller(&caller, &req.project_id, "ReadTree")
            .await?;

        let tree_id_str = req.tree_id.trim();
        if tree_id_str.is_empty() {
            return Err(tonic::Status::invalid_argument("tree_id must not be empty"));
        }

        // Verify project existence before handling even the empty-tree sentinel so unknown
        // projects never return synthetic empty trees.
        let format = self.resolve_project_format(&project_id).await?;
        let tree_id_bytes = hex::decode(tree_id_str).map_err(|_| {
            tonic::Status::invalid_argument(format!("invalid tree_id hex {tree_id_str:?}"))
        })?;
        validate_oid_len(&tree_id_bytes, format.id_len(), "tree_id")?;
        check_commit_scoped_tree(&self.state, &caller, &project_id, format, &tree_id_bytes).await?;
        let canonical_tree_id = hex::encode(&tree_id_bytes);

        if is_empty_tree_id(&tree_id_bytes, format) {
            self.state.metrics.record_tree_read(&project_id);
            return Ok(tonic::Response::new(WsReadTreeResponse {
                tree_id: canonical_tree_id,
                entries: Vec::new(),
            }));
        }

        let raw_entries = self
            .state
            .stores
            .objects
            .get_tree(&project_id, &tree_id_bytes)
            .await?
            .ok_or_else(|| {
                tonic::Status::not_found(format!(
                    "tree {canonical_tree_id} not found in project {project_id:?}"
                ))
            })?;

        // Populate entry metadata (size_bytes from `cc_objects`, symlink target from inline
        // symlink metadata) WITHOUT ever calling `get_blob` or fetching blob bytes from S3.
        let objects = self.state.stores.objects.clone();
        let proj_owned = project_id.clone();
        let entries: Vec<WsTreeEntry> = futures::stream::iter(raw_entries.into_iter().map(|entry| {
            let objects = objects.clone();
            let proj = proj_owned.clone();
            async move {
                let val = entry.value.and_then(|v| v.value).ok_or_else(|| {
                    tonic::Status::internal(format!(
                        "tree entry {:?} missing TreeValue",
                        entry.name
                    ))
                })?;
                match val {
                    tree_value::Value::File(file) => {
                        let (_, size_bytes) = objects
                            .get_blob_digest(&proj, &file.id)
                            .await?
                            .ok_or_else(|| {
                                tonic::Status::not_found(format!(
                                    "blob {} referenced by tree entry {:?} not found in project {:?}",
                                    hex::encode(&file.id),
                                    entry.name,
                                    proj
                                ))
                            })?;
                        if size_bytes < 0 {
                            return Err(tonic::Status::internal(format!(
                                "negative size_bytes {size_bytes} on blob {}",
                                hex::encode(&file.id)
                            )));
                        }
                        let kind = if file.executable {
                            TreeEntryKind::Executable
                        } else {
                            TreeEntryKind::File
                        };
                        Ok(WsTreeEntry {
                            name: entry.name,
                            kind: kind as i32,
                            object_id: hex::encode(&file.id),
                            size_bytes: size_bytes as u64,
                            executable: file.executable,
                            symlink_target: String::new(),
                        })
                    }
                    tree_value::Value::SymlinkId(sym_id) => {
                        let target = objects
                            .get_symlink(&proj, &sym_id)
                            .await?
                            .ok_or_else(|| {
                                tonic::Status::not_found(format!(
                                    "symlink {} referenced by tree entry {:?} not found in project {:?}",
                                    hex::encode(&sym_id),
                                    entry.name,
                                    proj
                                ))
                            })?;
                        let size_bytes = target.len() as u64;
                        Ok(WsTreeEntry {
                            name: entry.name,
                            kind: TreeEntryKind::Symlink as i32,
                            object_id: hex::encode(&sym_id),
                            size_bytes,
                            executable: false,
                            symlink_target: target,
                        })
                    }
                    tree_value::Value::TreeId(sub_id) => Ok(WsTreeEntry {
                        name: entry.name,
                        kind: TreeEntryKind::Tree as i32,
                        object_id: hex::encode(&sub_id),
                        size_bytes: 0,
                        executable: false,
                        symlink_target: String::new(),
                    }),
                    tree_value::Value::ConflictId(cid) => Err(tonic::Status::failed_precondition(
                        format!(
                            "tree entry {:?} has unresolved raw conflict {}",
                            entry.name,
                            hex::encode(&cid)
                        ),
                    )),
                }
            }
        }))
        .buffered(32)
        .try_collect()
        .await?;

        self.state.metrics.record_tree_read(&project_id);
        Ok(tonic::Response::new(WsReadTreeResponse {
            tree_id: canonical_tree_id,
            entries,
        }))
    }

    async fn do_read_blob(
        &self,
        request: tonic::Request<ReadBlobRequest>,
    ) -> Result<
        tonic::Response<
            tokio_stream::wrappers::ReceiverStream<Result<ReadBlobResponse, tonic::Status>>,
        >,
        tonic::Status,
    > {
        const READ_BLOB_CHUNK_BYTES: usize = 64 * 1024;
        const READ_BLOB_WINDOW_BYTES: u64 = 1024 * 1024;

        let caller = caller_from_extensions(&request);
        let req = request.into_inner();
        let project_id = self
            .validate_read_project_and_caller(&caller, &req.project_id, "ReadBlob")
            .await?;

        let object_id_str = req.object_id.trim();
        if object_id_str.is_empty() {
            return Err(tonic::Status::invalid_argument(
                "object_id must not be empty",
            ));
        }

        let format = self.resolve_project_format(&project_id).await?;
        let object_id_bytes = hex::decode(object_id_str).map_err(|_| {
            tonic::Status::invalid_argument(format!("invalid object_id hex {object_id_str:?}"))
        })?;
        validate_oid_len(&object_id_bytes, format.id_len(), "object_id")?;
        check_commit_scoped_blob(&self.state, &caller, &project_id, format, &object_id_bytes)
            .await?;

        // Strictly project-scoped bounded O(1 MiB) ranged lookup: `get_blob_range` checks
        // `(project_id, object_id, kind='blob')` first and streams spilled blobs via Range reads
        // without buffering multi-megabyte payloads in RAM.
        let first_window_len = if req.length == 0 {
            READ_BLOB_WINDOW_BYTES
        } else {
            req.length.min(READ_BLOB_WINDOW_BYTES)
        };
        let (first_window, total_size) = self
            .state
            .stores
            .objects
            .get_blob_range(&project_id, &object_id_bytes, req.offset, first_window_len)
            .await?
            .ok_or_else(|| {
                tonic::Status::not_found(format!(
                    "blob {} not found in project {project_id:?}",
                    hex::encode(&object_id_bytes)
                ))
            })?;

        let target_end = if req.length == 0 {
            total_size
        } else {
            req.offset.saturating_add(req.length).min(total_size)
        };

        self.state.metrics.record_blob_read(&project_id);
        let metrics = self.state.metrics.clone();
        let objects = self.state.stores.objects.clone();
        let proj_owned = project_id.clone();
        let oid_owned = object_id_bytes;
        let start_offset = req.offset;

        let (tx, rx) = tokio::sync::mpsc::channel(4);
        tokio::spawn(async move {
            if start_offset >= target_end {
                metrics.record_blob_bytes_served(&proj_owned, 0);
                let _ = tx
                    .send(Ok(ReadBlobResponse {
                        chunk: Vec::new(),
                        total_size,
                        eof: true,
                    }))
                    .await;
                return;
            }
            if first_window.is_empty() {
                let _ = tx
                    .send(Err(tonic::Status::internal(format!(
                        "unexpected empty range window at offset {start_offset}/{total_size} for blob {}",
                        hex::encode(&oid_owned)
                    ))))
                    .await;
                return;
            }
            let mut cursor = start_offset;
            let mut window = first_window;
            loop {
                let remaining_cap = (target_end - cursor) as usize;
                let usable = if window.len() > remaining_cap {
                    window.slice(..remaining_cap)
                } else {
                    window
                };
                cursor = cursor.saturating_add(usable.len() as u64);
                let is_last_window = cursor >= target_end;
                let total_chunks = usable.len().div_ceil(READ_BLOB_CHUNK_BYTES);
                for (idx, chunk) in usable.chunks(READ_BLOB_CHUNK_BYTES).enumerate() {
                    let eof = is_last_window && idx + 1 == total_chunks;
                    metrics.record_blob_bytes_served(&proj_owned, chunk.len() as u64);
                    if tx
                        .send(Ok(ReadBlobResponse {
                            chunk: chunk.to_vec(),
                            total_size,
                            eof,
                        }))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
                if is_last_window {
                    break;
                }
                let next_len = (target_end - cursor).min(READ_BLOB_WINDOW_BYTES);
                match objects
                    .get_blob_range(&proj_owned, &oid_owned, cursor, next_len)
                    .await
                {
                    Ok(Some((next_bytes, _))) if !next_bytes.is_empty() => {
                        window = next_bytes;
                    }
                    Ok(Some(_)) => {
                        let _ = tx
                            .send(Err(tonic::Status::internal(format!(
                                "unexpected empty range window at offset {cursor}/{total_size} for blob {}",
                                hex::encode(&oid_owned)
                            ))))
                            .await;
                        break;
                    }
                    Ok(None) => {
                        let _ = tx
                            .send(Err(tonic::Status::not_found(format!(
                                "blob {} not found in project {proj_owned:?}",
                                hex::encode(&oid_owned)
                            ))))
                            .await;
                        break;
                    }
                    Err(err) => {
                        let _ = tx.send(Err(tonic::Status::from(err))).await;
                        break;
                    }
                }
            }
        });

        Ok(tonic::Response::new(
            tokio_stream::wrappers::ReceiverStream::new(rx),
        ))
    }
}

type LocalRpcJob = Box<dyn FnOnce() + Send + 'static>;

/// Bounded work-stealing thread pool executing one `!Send` `jj-lib` RPC per worker thread.
///
/// Running one RPC to completion per thread prevents `jj-lib`'s synchronous `pollster::block_on`
/// calls from starving sibling RPCs that hold database pool connections.
struct JjLocalPool {
    queue: std::sync::Arc<(
        std::sync::Mutex<std::collections::VecDeque<LocalRpcJob>>,
        std::sync::Condvar,
    )>,
}

impl JjLocalPool {
    fn global() -> &'static Self {
        static POOL: std::sync::OnceLock<JjLocalPool> = std::sync::OnceLock::new();
        POOL.get_or_init(|| {
            let workers = std::thread::available_parallelism()
                .map(|n| n.get().saturating_mul(8))
                .unwrap_or(64)
                .clamp(32, 64);
            let queue = std::sync::Arc::new((
                std::sync::Mutex::new(std::collections::VecDeque::<LocalRpcJob>::new()),
                std::sync::Condvar::new(),
            ));
            for idx in 0..workers {
                let q = queue.clone();
                std::thread::Builder::new()
                    .name(format!("jj-local-{idx}"))
                    .spawn(move || loop {
                        let job = {
                            let (lock, cvar) = &*q;
                            let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
                            loop {
                                if let Some(job) = guard.pop_front() {
                                    break job;
                                }
                                guard = cvar.wait(guard).unwrap_or_else(|e| e.into_inner());
                            }
                        };
                        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job));
                    })
                    .expect("spawn jj-local worker thread");
            }
            Self { queue }
        })
    }

    fn dispatch(&self, job: LocalRpcJob) {
        let (lock, cvar) = &*self.queue;
        {
            let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            guard.push_back(job);
        }
        cvar.notify_one();
    }
}

/// jj-lib `Transaction`, `MutableRepo`, and revset streams are not `Send` and call
/// `pollster::block_on` synchronously, so each Workspaces RPC runs sequentially on one
/// worker from a bounded pool via the main runtime handle.
async fn run_jj_rpc<F, Fut, T>(f: F) -> Result<T, tonic::Status>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<T, tonic::Status>> + 'static,
    T: Send + 'static,
{
    let rt_handle = tokio::runtime::Handle::current();
    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    JjLocalPool::global().dispatch(Box::new(move || {
        if reply_tx.is_closed() {
            return;
        }
        let res = rt_handle.block_on(f());
        let _ = reply_tx.send(res);
    }));
    reply_rx
        .await
        .map_err(|_| tonic::Status::internal("workspace RPC task terminated unexpectedly"))?
}

#[tonic::async_trait]
impl Workspaces for WorkspacesServiceImpl {
    async fn open_workspace(
        &self,
        request: tonic::Request<OpenWorkspaceRequest>,
    ) -> Result<tonic::Response<OpenWorkspaceResponse>, tonic::Status> {
        let this = self.clone();
        run_jj_rpc(move || async move { this.do_open_workspace(request).await }).await
    }

    async fn write_changes(
        &self,
        request: tonic::Request<WriteChangesRequest>,
    ) -> Result<tonic::Response<WriteChangesResponse>, tonic::Status> {
        let span = tracing::info_span!(
            "WriteChanges",
            workspace_id = %request.get_ref().workspace_id,
            first_seq = request.get_ref().first_seq,
            changes = request.get_ref().changes.len()
        );
        self.do_write_changes(request).instrument(span).await
    }

    async fn run_actions(
        &self,
        request: tonic::Request<RunActionsRequest>,
    ) -> Result<tonic::Response<RunActionsResponse>, tonic::Status> {
        let caller = caller_from_extensions(&request);
        let ws_id = request.get_ref().workspace_id.clone();
        let min_seq = request.get_ref().min_seq;
        self.pre_wait_for_seq(&caller, &ws_id, min_seq, true, "ra_flush_wait")
            .await?;
        let this = self.clone();
        run_jj_rpc(move || async move { this.do_run_actions(request).await }).await
    }

    async fn query(
        &self,
        request: tonic::Request<QueryRequest>,
    ) -> Result<tonic::Response<QueryResponse>, tonic::Status> {
        let caller = caller_from_extensions(&request);
        let ws_id = request.get_ref().workspace_id.clone();
        let min_seq = request.get_ref().min_seq;
        self.pre_wait_for_seq(&caller, &ws_id, min_seq, false, "q_flush_wait")
            .await?;
        let this = self.clone();
        run_jj_rpc(move || async move { this.do_query(request).await }).await
    }

    async fn checkout(
        &self,
        request: tonic::Request<CheckoutRequest>,
    ) -> Result<tonic::Response<CheckoutResponse>, tonic::Status> {
        let this = self.clone();
        run_jj_rpc(move || async move { this.do_checkout(request).await }).await
    }

    async fn close_workspace(
        &self,
        request: tonic::Request<CloseWorkspaceRequest>,
    ) -> Result<tonic::Response<CloseWorkspaceResponse>, tonic::Status> {
        self.do_close_workspace(request).await
    }

    async fn read_tree(
        &self,
        request: tonic::Request<WsReadTreeRequest>,
    ) -> Result<tonic::Response<WsReadTreeResponse>, tonic::Status> {
        let span = tracing::info_span!(
            "ReadTree",
            project_id = %request.get_ref().project_id,
            tree_id = %request.get_ref().tree_id
        );
        self.do_read_tree(request).instrument(span).await
    }

    type ReadBlobStream =
        tokio_stream::wrappers::ReceiverStream<Result<ReadBlobResponse, tonic::Status>>;

    async fn read_blob(
        &self,
        request: tonic::Request<ReadBlobRequest>,
    ) -> Result<tonic::Response<Self::ReadBlobStream>, tonic::Status> {
        let span = tracing::info_span!(
            "ReadBlob",
            project_id = %request.get_ref().project_id,
            object_id = %request.get_ref().object_id,
            offset = request.get_ref().offset,
            length = request.get_ref().length
        );
        self.do_read_blob(request).instrument(span).await
    }
}

struct StoresSpilledBlobRegistrar {
    objects: Arc<dyn crate::traits::ObjectStore>,
}

#[async_trait::async_trait]
impl crate::store_ext::SpilledBlobRegistrar for StoresSpilledBlobRegistrar {
    async fn put_blob_ref(
        &self,
        project_id: &str,
        object_id: &[u8],
        blob_key: &str,
        size_bytes: u64,
        sha256: [u8; 32],
    ) -> crate::error_util::StoreResult<()> {
        self.objects
            .put_blob_ref(project_id, object_id, blob_key, size_bytes, sha256)
            .await
    }
}

struct StoresPrefixLookup {
    objects: Arc<dyn crate::traits::ObjectStore>,
    ops: Arc<dyn crate::traits::OpStore>,
}

#[async_trait::async_trait]
impl crate::store_ext::PrefixLookupStore for StoresPrefixLookup {
    async fn list_commit_ids_in_range(
        &self,
        project_id: &str,
        low: &[u8],
        high: Option<&[u8]>,
        limit: usize,
    ) -> crate::error_util::StoreResult<Vec<Vec<u8>>> {
        self.objects
            .list_commit_ids_in_range(project_id, low, high, limit)
            .await
    }

    async fn list_operation_ids_in_range(
        &self,
        repo_id: &str,
        low: &[u8],
        high: Option<&[u8]>,
        limit: usize,
    ) -> crate::error_util::StoreResult<Vec<Vec<u8>>> {
        self.ops
            .list_operation_ids_in_range(repo_id, low, high, limit)
            .await
    }
}

pub async fn build_data_router(state: AppState) -> (Router, tonic_health::server::HealthReporter) {
    use jjserver_proto::jjserver::v1::store_ext_server::StoreExtServer;

    let (mut health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter
        .set_service_status("", tonic_health::ServingStatus::Serving)
        .await;

    let max_msg_bytes = state.config.grpc_max_message_bytes;
    let mut routes = Routes::new(health_service);
    if state.config.enable_store_api {
        let blob_handle = state.stores.objects.blob_store_handle();
        let chunk_uploads = blob_handle
            .as_ref()
            .map(|b| Arc::new(crate::store::ChunkUploadStore::new(b.clone())));
        let mut store_ext = crate::store_ext::StoreExtService::new(state.clone(), chunk_uploads)
            .with_prefix_lookup(Arc::new(StoresPrefixLookup {
                objects: state.stores.objects.clone(),
                ops: state.stores.ops.clone(),
            }));
        if let Some(blobs) = blob_handle {
            store_ext = store_ext.with_fallback_blob_store(blobs);
        }
        if state.stores.objects.supports_blob_ref() {
            store_ext =
                store_ext.with_spilled_blob_registrar(Arc::new(StoresSpilledBlobRegistrar {
                    objects: state.stores.objects.clone(),
                }));
        }

        health_reporter
            .set_serving::<BackendServiceServer<CommitStoreBackendService>>()
            .await;
        health_reporter
            .set_serving::<OpStoreServiceServer<CommitStoreOpStoreService>>()
            .await;
        health_reporter
            .set_serving::<StoreExtServer<crate::store_ext::StoreExtService>>()
            .await;
        routes = routes
            .add_service(
                BackendServiceServer::new(CommitStoreBackendService::new(state.clone()))
                    .max_decoding_message_size(max_msg_bytes)
                    .max_encoding_message_size(max_msg_bytes),
            )
            .add_service(
                OpStoreServiceServer::new(CommitStoreOpStoreService::new(state.clone()))
                    .max_decoding_message_size(max_msg_bytes)
                    .max_encoding_message_size(max_msg_bytes),
            )
            .add_service(
                StoreExtServer::new(store_ext)
                    .max_decoding_message_size(max_msg_bytes)
                    .max_encoding_message_size(max_msg_bytes),
            );
    }
    if state.config.enable_workspaces_api {
        health_reporter
            .set_serving::<WorkspacesServer<WorkspacesServiceImpl>>()
            .await;
        routes = routes.add_service(
            WorkspacesServer::new(WorkspacesServiceImpl::new(state))
                .max_decoding_message_size(max_msg_bytes)
                .max_encoding_message_size(max_msg_bytes),
        );
    }
    (routes.into_axum_router(), health_reporter)
}

#[cfg(test)]
mod local_pool_tests {
    use std::future::Future;
    use std::rc::Rc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Condvar, Mutex};
    use std::task::{Context, Poll, Waker};
    use std::time::Duration;

    use super::{run_jj_rpc, JjLocalPool};

    static POOL_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    #[tokio::test]
    async fn run_jj_rpc_executes_concurrent_non_send_futures() {
        let _pool_guard = POOL_TEST_LOCK.lock().await;
        let mut handles = Vec::new();
        for i in 0..64usize {
            handles.push(tokio::spawn(async move {
                run_jj_rpc(move || async move {
                    let non_send = Rc::new(i);
                    tokio::task::yield_now().await;
                    Ok(*non_send * 2)
                })
                .await
            }));
        }
        for (i, h) in handles.into_iter().enumerate() {
            let val = h.await.expect("join").expect("rpc ok");
            assert_eq!(val, i * 2);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn run_jj_rpc_blocking_pollster_does_not_starve_peers() {
        let _pool_guard = POOL_TEST_LOCK.lock().await;
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let started = Arc::new(tokio::sync::Notify::new());
        let started_clone = started.clone();

        let blocker = tokio::spawn(async move {
            run_jj_rpc(move || async move {
                started_clone.notify_one();
                let _ = pollster::block_on(release_rx);
                Ok(42usize)
            })
            .await
        });
        started.notified().await;

        let mut peers = Vec::new();
        for i in 0..16usize {
            peers.push(tokio::spawn(async move {
                run_jj_rpc(move || async move {
                    let non_send = Rc::new(i);
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    Ok(*non_send)
                })
                .await
            }));
        }
        for (i, h) in peers.into_iter().enumerate() {
            let val = tokio::time::timeout(Duration::from_secs(5), h)
                .await
                .expect("peer must not starve behind pollster::block_on")
                .expect("join")
                .expect("rpc ok");
            assert_eq!(val, i);
        }
        let _ = release_tx.send(());
        assert_eq!(blocker.await.expect("join").expect("blocker ok"), 42);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn run_jj_rpc_skips_cancelled_caller() {
        struct GateRelease(Arc<(Mutex<bool>, Condvar)>);
        impl GateRelease {
            fn release(&self) {
                let (lock, cvar) = &*self.0;
                let mut released = lock.lock().unwrap_or_else(|e| e.into_inner());
                if !*released {
                    *released = true;
                    cvar.notify_all();
                }
            }
        }
        impl Drop for GateRelease {
            fn drop(&mut self) {
                self.release();
            }
        }

        struct SignalOnDrop(Option<tokio::sync::oneshot::Sender<()>>);
        impl Drop for SignalOnDrop {
            fn drop(&mut self) {
                if let Some(tx) = self.0.take() {
                    let _ = tx.send(());
                }
            }
        }

        let _pool_guard = POOL_TEST_LOCK.lock().await;
        let workers = std::thread::available_parallelism()
            .map(|n| n.get().saturating_mul(8))
            .unwrap_or(64)
            .clamp(32, 64);

        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let gate_guard = GateRelease(gate.clone());
        let entered = Arc::new(AtomicUsize::new(0));
        let all_entered = Arc::new(tokio::sync::Notify::new());

        let pool = JjLocalPool::global();
        for _ in 0..workers {
            let gate = gate.clone();
            let entered = entered.clone();
            let all_entered = all_entered.clone();
            pool.dispatch(Box::new(move || {
                if entered.fetch_add(1, Ordering::SeqCst) + 1 == workers {
                    all_entered.notify_one();
                }
                let (lock, cvar) = &*gate;
                let mut released = lock.lock().unwrap_or_else(|e| e.into_inner());
                while !*released {
                    released = cvar.wait(released).unwrap_or_else(|e| e.into_inner());
                }
            }));
        }

        tokio::time::timeout(Duration::from_secs(5), all_entered.notified())
            .await
            .expect("all JjLocalPool workers should be occupied by blockers");

        let ran = Arc::new(AtomicBool::new(false));
        let ran_clone = ran.clone();
        let (dropped_tx, mut dropped_rx) = tokio::sync::oneshot::channel::<()>();
        let drop_signal = SignalOnDrop(Some(dropped_tx));

        let mut fut = Box::pin(run_jj_rpc(move || async move {
            ran_clone.store(true, Ordering::SeqCst);
            drop(drop_signal);
            Ok(())
        }));

        let mut cx = Context::from_waker(Waker::noop());
        assert!(
            matches!(Future::poll(fut.as_mut(), &mut cx), Poll::Pending),
            "first poll should enqueue job onto busy JjLocalPool and return Pending"
        );

        // Dropping the pinned boxed future drops reply_rx and closes the oneshot channel
        // while the job is still queued behind the blockers.
        drop(fut);
        assert!(
            matches!(
                dropped_rx.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            ),
            "cancelled job must remain queued in JjLocalPool after dropping caller future"
        );

        gate_guard.release();

        tokio::time::timeout(Duration::from_secs(5), dropped_rx)
            .await
            .expect("cancelled job should be dequeued and dropped once workers release")
            .expect("drop signal sent");

        let sentinel =
            tokio::time::timeout(Duration::from_secs(5), run_jj_rpc(|| async { Ok(7usize) }))
                .await
                .expect("sentinel RPC should drain after cancelled job")
                .expect("sentinel RPC ok");
        assert_eq!(sentinel, 7);

        assert!(!ran.load(Ordering::SeqCst));
    }
}
