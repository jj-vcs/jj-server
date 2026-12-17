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

//! `jj_server.v1.Bookmarks` gRPC service implementing project-scoped global bookmarks,
//! project main branch (`default_bookmark`) semantics, `LandCommit`, and `SyncGlobalBookmarks`.
//!
//! # Authority and Crash-Safety Ordering
//! Commit-graph ancestry walks and `LandCommit` tree merges execute outside database write
//! transactions; every bookmark write pins its short atomic `MetadataStore` CAS transaction
//! to the observed `(version, commit_id)`. Rebased commits persist bottom-up via
//! `ServerBackend` (with verified actor attribution) before advancing the target bookmark.
//!
//! # Concurrency and Merge Invariants
//! `LandCommit` retries up to 8 times with jittered backoff on internal `CasConflict` races,
//! re-rebasing cleanly onto the newly-advanced tip without holding DB locks across tree merges.
//! `SyncGlobalBookmarks` serializes per-repo `View.remote_bookmarks` updates under
//! `repo_write_locks` and `publish` op-head CAS.
//!
//! # Cross-Process and RPC Boundaries
//! All storage access routes through `AuthorizedStoreFactory`/`AuthorizedStore`, stamping
//! `updated_by` strictly from verified `CallerIdentity.subject` and denying commit-scoped
//! tokens across all endpoints.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use futures::StreamExt as _;
use jj_lib::backend::{Commit as BackendCommit, CommitId, MillisSinceEpoch};
use jj_lib::commit::conflict_label_for_commits;
use jj_lib::index::Index as _;
use jj_lib::merge::Merge;
use jj_lib::merged_tree::MergedTree;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::{RefTarget, RemoteRef, RemoteRefState};
use jj_lib::ref_name::{RefName, RemoteName, RemoteRefSymbol};
use jj_lib::repo::Repo as _;
use jj_lib::revset::{GENERATION_RANGE_FULL, PARENTS_RANGE_FULL, ResolvedExpression};
use jj_server_common::v1::bookmarks_server::Bookmarks;
use jj_server_common::v1::{
    DeleteGlobalBookmarkRequest, DeleteGlobalBookmarkResponse, GetGlobalBookmarkRequest,
    GetGlobalBookmarkResponse, GetProjectMainRequest, GetProjectMainResponse, GlobalBookmark,
    GlobalBookmarkEventKind as ProtoEventKind, GlobalBookmarkHistoryEntry,
    GlobalBookmarkPolicy as ProtoPolicy, LandCommitRequest, LandCommitResponse,
    ListGlobalBookmarkHistoryRequest, ListGlobalBookmarkHistoryResponse,
    ListGlobalBookmarksRequest, ListGlobalBookmarksResponse, SetGlobalBookmarkRequest,
    SetGlobalBookmarkResponse, SetProjectDefaultBookmarkRequest, SetProjectDefaultBookmarkResponse,
    SyncGlobalBookmarksRequest, SyncGlobalBookmarksResponse, UpdateGlobalBookmarkPolicyRequest,
    UpdateGlobalBookmarkPolicyResponse,
};
use jj_server_lib::backend::commit_to_proto;
use prost::Message as _;

use super::engine::{
    MAX_PUBLISH_ATTEMPTS, RepoContext, WORKSPACE_INDEX_WALK_LIMITS, backend_status, cas_backoff,
    run_jj_blocking,
};
use super::{Inner, caller_identity, exhausted_retries, publish, reject_commit_scoped};
use crate::backend::validate_identifier;
use crate::hash_utils::verify_or_compute_git_commit_hash;
use crate::jj_lib_adapters::{IndexWalkBudget, ServerIndex, with_index_walk_budget};
use crate::reconcile_op_heads::{ReconcileRepoMode, quarantine_status};
use crate::resilience::{remaining_rpc_deadline, sanitize_grpc_error_message};
use crate::store::{
    CompositeStore, DeleteGlobalBookmarkInput, GlobalBookmarkCasExpectation,
    GlobalBookmarkEventKind, GlobalBookmarkHistoryRecord, GlobalBookmarkPolicy,
    GlobalBookmarkRecord, SetGlobalBookmarkInput, StoreError, UpdateGlobalBookmarkPolicyInput,
    effective_default_bookmark, resolve_create_policy, validate_bookmark_name,
};

const MAX_BOOKMARK_TEXT_BYTES: usize = 4_096;
const DEFAULT_PAGE_SIZE: usize = 100;
const MAX_PAGE_SIZE: usize = 1_000;
const MAX_LIST_RESPONSE_BYTES: usize = 2 * 1024 * 1024;
const MAX_LAND_ATTEMPTS: usize = 8;
const MAX_LAND_REBASE_COMMITS: usize = 64;
const MAX_LAND_FF_WALK_COMMITS: usize = 4_096;
const LINEAR_HISTORY_BATCH_SIZE: usize = 64;
const MAX_LAND_CONFLICT_PATHS: usize = 20;
const MAX_SYNC_GLOBAL_BOOKMARKS: usize = 50_000;
const MAX_SYNC_EXPLICIT_NAMES: usize = 1_000;
const DEFAULT_SYNC_REMOTE_NAME: &str = "project";

/// `jj_server.v1.Bookmarks` implementation sharing caches, locks, and auth with
/// [`super::JjServerWorkspacesService`].
#[derive(Clone)]
pub struct JjServerBookmarksService {
    inner: Arc<Inner>,
}

impl JjServerBookmarksService {
    pub(super) fn new(inner: Arc<Inner>) -> Self {
        Self { inner }
    }

    fn reject_if_quarantined(&self, repo_id: &str) -> Result<(), tonic::Status> {
        if self.inner.kill_switch.mode_for(repo_id) == ReconcileRepoMode::Quarantine {
            self.inner.metrics.record_reconcile_kill_switch_quarantine();
            return Err(quarantine_status(repo_id));
        }
        Ok(())
    }
}

pub(crate) fn validate_global_bookmark_name(name: &str, field: &str) -> Result<(), tonic::Status> {
    validate_bookmark_name(name, field).map_err(tonic::Status::from)
}

fn validate_remote_name(raw: &str) -> Result<String, tonic::Status> {
    if raw.is_empty() {
        return Ok(DEFAULT_SYNC_REMOTE_NAME.to_string());
    }
    validate_global_bookmark_name(raw, "remote_name")?;
    if raw == "git" || raw.contains('/') || raw.contains('@') {
        return Err(tonic::Status::invalid_argument(format!(
            "invalid remote_name {raw:?}: must not be reserved 'git' or contain '/' or '@'"
        )));
    }
    Ok(raw.to_string())
}

fn validate_metadata_text(value: &str, field: &str) -> Result<(), tonic::Status> {
    if value.len() > MAX_BOOKMARK_TEXT_BYTES {
        return Err(tonic::Status::invalid_argument(format!(
            "{field} exceeds maximum length of {MAX_BOOKMARK_TEXT_BYTES} bytes"
        )));
    }
    if value.as_bytes().contains(&0) {
        return Err(tonic::Status::invalid_argument(format!(
            "{field} must not contain NUL bytes"
        )));
    }
    Ok(())
}

fn parse_commit_id_hex(
    raw: &str,
    field: &str,
    reject_root: bool,
) -> Result<Vec<u8>, tonic::Status> {
    let expected_chars = jj_server_common::COMMIT_ID_LENGTH * 2;
    if raw.len() != expected_chars {
        return Err(tonic::Status::invalid_argument(format!(
            "{field} must be a {expected_chars}-char hex commit ID (got {} bytes)",
            raw.len()
        )));
    }
    let bytes = hex::decode(raw).map_err(|_| {
        tonic::Status::invalid_argument(format!(
            "{field} must be a valid {expected_chars}-char hex commit ID"
        ))
    })?;
    if reject_root && bytes.as_slice() == jj_server_common::ROOT_COMMIT_ID_BYTES {
        return Err(tonic::Status::invalid_argument(format!(
            "{field} must not be the root commit"
        )));
    }
    Ok(bytes)
}

fn parse_optional_expected_commit_id(
    raw: Option<&str>,
    field: &str,
) -> Result<Option<Vec<u8>>, tonic::Status> {
    match raw {
        None => Ok(None),
        Some("") => Ok(Some(Vec::new())),
        Some(hex_str) => Ok(Some(parse_commit_id_hex(hex_str, field, false)?)),
    }
}

fn normalize_page_size(raw: u32) -> usize {
    if raw == 0 {
        DEFAULT_PAGE_SIZE
    } else {
        (raw as usize).min(MAX_PAGE_SIZE)
    }
}

fn current_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

fn check_rpc_deadline(deadline: Option<Instant>, context: &str) -> Result<(), tonic::Status> {
    if deadline.is_some_and(|d| Instant::now() >= d) {
        return Err(tonic::Status::deadline_exceeded(format!(
            "gRPC deadline expired during {context}"
        )));
    }
    Ok(())
}

fn checked_stored_commit_id<'a>(bytes: &'a [u8], context: &str) -> Result<&'a [u8], StoreError> {
    if bytes.len() != jj_server_common::COMMIT_ID_LENGTH {
        return Err(StoreError::Corruption(format!(
            "corrupt {context}: expected {}-byte commit_id, got {} bytes",
            jj_server_common::COMMIT_ID_LENGTH,
            bytes.len()
        )));
    }
    Ok(bytes)
}

pub(crate) fn checked_bookmark_commit_id(
    rec: &GlobalBookmarkRecord,
) -> Result<CommitId, StoreError> {
    let bytes = checked_stored_commit_id(
        &rec.commit_id,
        &format!(
            "global bookmark {:?} in project {:?}",
            rec.name, rec.project_id
        ),
    )?;
    Ok(CommitId::from_bytes(bytes))
}

fn policy_from_proto(p: ProtoPolicy) -> GlobalBookmarkPolicy {
    GlobalBookmarkPolicy {
        fast_forward_only: p.fast_forward_only,
        disallow_delete: p.disallow_delete,
        reject_conflicted_commits: p.reject_conflicted_commits,
        require_linear_history: p.require_linear_history,
    }
}

fn policy_to_proto(p: GlobalBookmarkPolicy) -> ProtoPolicy {
    ProtoPolicy {
        fast_forward_only: p.fast_forward_only,
        disallow_delete: p.disallow_delete,
        reject_conflicted_commits: p.reject_conflicted_commits,
        require_linear_history: p.require_linear_history,
    }
}

fn record_to_proto(
    rec: GlobalBookmarkRecord,
    is_default: bool,
) -> Result<GlobalBookmark, tonic::Status> {
    let commit_id = checked_bookmark_commit_id(&rec)?.hex();
    Ok(GlobalBookmark {
        project_id: rec.project_id,
        name: rec.name,
        commit_id,
        version: rec.version,
        is_default,
        policy: Some(policy_to_proto(rec.policy)),
        description: rec.description,
        updated_by: rec.updated_by,
        updated_at_unix_ms: rec.updated_at_ms,
    })
}

fn history_to_proto(
    rec: GlobalBookmarkHistoryRecord,
) -> Result<GlobalBookmarkHistoryEntry, tonic::Status> {
    let event_kind = match rec.event_kind {
        GlobalBookmarkEventKind::Create => ProtoEventKind::Create,
        GlobalBookmarkEventKind::Update => ProtoEventKind::Update,
        GlobalBookmarkEventKind::Delete => ProtoEventKind::Delete,
        GlobalBookmarkEventKind::PolicyUpdate => ProtoEventKind::PolicyUpdate,
    };
    let old_commit_id = match rec.old_commit_id.as_deref() {
        Some(bytes) if !bytes.is_empty() => hex::encode(checked_stored_commit_id(
            bytes,
            "global bookmark history old_commit_id",
        )?),
        _ => String::new(),
    };
    let new_commit_id = match rec.new_commit_id.as_deref() {
        Some(bytes) if !bytes.is_empty() => hex::encode(checked_stored_commit_id(
            bytes,
            "global bookmark history new_commit_id",
        )?),
        _ => String::new(),
    };
    Ok(GlobalBookmarkHistoryEntry {
        entry_id: uuid::Uuid::from_bytes(rec.entry_id).to_string(),
        version: rec.version,
        event_kind: event_kind as i32,
        old_commit_id,
        new_commit_id,
        updated_by: rec.updated_by,
        updated_at_unix_ms: rec.updated_at_ms,
        reason: rec.reason,
    })
}

fn build_project_index(
    composite: Arc<CompositeStore>,
    project_id: &str,
    budget: IndexWalkBudget,
) -> ServerIndex {
    ServerIndex::with_project_id_budget_and_cache_capacity(
        composite,
        project_id.to_string(),
        project_id.to_string(),
        budget,
        16_384,
    )
}

async fn check_is_ancestor(
    index: &ServerIndex,
    ancestor_bytes: &[u8],
    descendant_bytes: &[u8],
) -> Result<bool, tonic::Status> {
    let anc = CommitId::from_bytes(ancestor_bytes);
    let desc = CommitId::from_bytes(descendant_bytes);
    index
        .is_ancestor(&anc, &desc)
        .await
        .map_err(|e| backend_status("check bookmark commit ancestry", e))
}

fn verify_caller_cas_precheck(
    existing: Option<&GlobalBookmarkRecord>,
    expected_version: Option<u64>,
    expected_commit_id: Option<&[u8]>,
    project_id: &str,
    name: &str,
) -> Result<(), tonic::Status> {
    let cas = GlobalBookmarkCasExpectation {
        expected_version,
        expected_commit_id: expected_commit_id.map(|b| b.to_vec()),
    };
    crate::store::check_global_bookmark_cas(existing, &cas, project_id, name).map_err(|err| {
        match err {
            StoreError::CasConflict(msg) => {
                tonic::Status::failed_precondition(sanitize_grpc_error_message(&msg))
            }
            other => tonic::Status::from(other),
        }
    })
}

fn validate_commit_against_policy(
    commit: &jj_server_common::backend::Commit,
    commit_hex: &str,
    policy: GlobalBookmarkPolicy,
    bookmark_name: &str,
) -> Result<(), tonic::Status> {
    if policy.reject_conflicted_commits && commit.root_tree_id.len() != 1 {
        return Err(tonic::Status::failed_precondition(format!(
            "cannot update bookmark {bookmark_name:?} to conflicted commit {commit_hex}: \
             reject_conflicted_commits policy is enabled"
        )));
    }
    if policy.require_linear_history && commit.parent_commit_ids.len() > 1 {
        return Err(tonic::Status::failed_precondition(format!(
            "cannot update bookmark {bookmark_name:?} to merge commit {commit_hex}: \
             require_linear_history policy is enabled"
        )));
    }
    Ok(())
}

/// Evaluates `::tip ~ ::base` in a single `O(K + D)` revset pass, returning at most `max_commits`
/// commit IDs and a `truncated` flag set when more than `max_commits` commits exist in range.
async fn collect_commit_range(
    ctx: RepoContext,
    index: ServerIndex,
    budget: IndexWalkBudget,
    base_bytes: Vec<u8>,
    tip_bytes: Vec<u8>,
    max_commits: usize,
) -> Result<(Vec<Vec<u8>>, bool), tonic::Status> {
    run_jj_blocking(move || async move {
        with_index_walk_budget(budget, async move {
            let jj_store = ctx.standalone_store()?;
            let expr = ResolvedExpression::Range {
                roots: Box::new(ResolvedExpression::Commits(vec![CommitId::from_bytes(
                    &base_bytes,
                )])),
                heads: Box::new(ResolvedExpression::Commits(vec![CommitId::from_bytes(
                    &tip_bytes,
                )])),
                generation: GENERATION_RANGE_FULL,
                parents_range: PARENTS_RANGE_FULL,
            };
            let revset = index
                .evaluate_revset(&expr, &jj_store)
                .map_err(|e| backend_status("evaluate bookmark commit range", e))?;
            let mut stream = revset.stream();
            let mut commits = Vec::new();
            let mut truncated = false;
            while let Some(res) = stream.next().await {
                let cid = res.map_err(|e| backend_status("collect bookmark commit range", e))?;
                if commits.len() >= max_commits {
                    truncated = true;
                    break;
                }
                commits.push(cid.as_bytes().to_vec());
            }
            Ok((commits, truncated))
        })
        .await
    })
    .await
}

/// Verifies `require_linear_history` on a fast-forward (`is_ancestor(base, tip) == true`) by
/// walking the unique single-parent chain from `tip` back to `base` with zero `is_ancestor` calls.
async fn validate_fast_forward_linear_history(
    composite: &CompositeStore,
    project_id: &str,
    walk_budget: &IndexWalkBudget,
    base_bytes: &[u8],
    tip_bytes: &[u8],
    bookmark_name: &str,
) -> Result<(), tonic::Status> {
    let mut curr = tip_bytes.to_vec();
    let mut steps = 0usize;
    while curr.as_slice() != base_bytes {
        if remaining_rpc_deadline().is_some_and(|rem| rem.is_zero()) {
            return Err(tonic::Status::deadline_exceeded(
                "gRPC deadline expired during bookmark linear-history validation",
            ));
        }
        if curr.as_slice() == jj_server_common::ROOT_COMMIT_ID_BYTES {
            return Err(tonic::Status::failed_precondition(format!(
                "cannot update bookmark {bookmark_name:?} to {}: \
                 require_linear_history policy requires a single-parent chain from {}",
                hex::encode(tip_bytes),
                hex::encode(base_bytes)
            )));
        }
        if steps >= MAX_LAND_FF_WALK_COMMITS {
            return Err(tonic::Status::resource_exhausted(format!(
                "linear-history validation walk exceeded {MAX_LAND_FF_WALK_COMMITS} commits"
            )));
        }
        walk_budget
            .record_aggregate_visit()
            .map_err(|e| backend_status("validate bookmark linear history", e))?;
        steps += 1;
        let commit = composite
            .get_commit_in_project(project_id, &curr)
            .await
            .map_err(tonic::Status::from)?
            .ok_or_else(|| {
                StoreError::Corruption(format!(
                    "missing ancestor commit {} during bookmark linear-history validation",
                    hex::encode(&curr)
                ))
            })?;
        if commit.parent_commit_ids.len() > 1 {
            return Err(tonic::Status::failed_precondition(format!(
                "cannot update bookmark {bookmark_name:?} across merge commit {}: \
                 require_linear_history policy is enabled",
                hex::encode(&curr)
            )));
        }
        let Some(parent) = commit.parent_commit_ids.into_iter().next() else {
            return Err(StoreError::Corruption(format!(
                "commit {} has no parents during bookmark linear-history validation",
                hex::encode(&curr)
            ))
            .into());
        };
        curr = parent;
    }
    Ok(())
}

/// Verifies `require_linear_history` on a non-fast-forward update (`fast_forward_only = false`)
/// by scanning `::tip ~ ::base` in a single `O(K + D)` revset pass. Pure rollbacks (`tip` in
/// `::base`) yield an empty range and succeed immediately; any merge commit strictly in
/// `::tip ~ ::base` fails with `FAILED_PRECONDITION`.
async fn validate_non_ff_linear_history(
    ctx: RepoContext,
    index: ServerIndex,
    budget: IndexWalkBudget,
    base_bytes: &[u8],
    tip_bytes: &[u8],
    bookmark_name: &str,
) -> Result<(), tonic::Status> {
    let composite = ctx.store.clone();
    let project_id = ctx.project_id.clone();
    let (commits, truncated) = collect_commit_range(
        ctx,
        index,
        budget,
        base_bytes.to_vec(),
        tip_bytes.to_vec(),
        MAX_LAND_FF_WALK_COMMITS,
    )
    .await?;
    if truncated {
        return Err(tonic::Status::resource_exhausted(format!(
            "linear-history validation walk exceeded {MAX_LAND_FF_WALK_COMMITS} commits"
        )));
    }
    for chunk in commits.chunks(LINEAR_HISTORY_BATCH_SIZE) {
        if remaining_rpc_deadline().is_some_and(|rem| rem.is_zero()) {
            return Err(tonic::Status::deadline_exceeded(
                "gRPC deadline expired during bookmark linear-history validation",
            ));
        }
        let fetched = composite
            .get_commits_with_generations_batch_in_project(&project_id, chunk)
            .await
            .map_err(tonic::Status::from)?;
        for cid in chunk {
            if cid.as_slice() == jj_server_common::ROOT_COMMIT_ID_BYTES {
                continue;
            }
            let (commit, _) = fetched.get(cid).ok_or_else(|| {
                StoreError::Corruption(format!(
                    "missing ancestor commit {} during bookmark linear-history validation",
                    hex::encode(cid)
                ))
            })?;
            if commit.parent_commit_ids.len() > 1 {
                return Err(tonic::Status::failed_precondition(format!(
                    "cannot update bookmark {bookmark_name:?} across merge commit {}: \
                     require_linear_history policy is enabled",
                    hex::encode(cid)
                )));
            }
        }
    }
    Ok(())
}

/// Collects unlanded commits in `::tip ~ ::base` in a single `O(K + D)` revset pass (capped at
/// [`MAX_LAND_REBASE_COMMITS`]), validates bookmark policies, requires every replayed commit to
/// have exactly one parent, and returns commits in topological order (parent before child).
async fn collect_linear_rebase_stack(
    ctx: RepoContext,
    index: ServerIndex,
    budget: IndexWalkBudget,
    base_bytes: &[u8],
    tip_bytes: &[u8],
    policy: GlobalBookmarkPolicy,
    bookmark_name: &str,
) -> Result<Vec<Vec<u8>>, tonic::Status> {
    let composite = ctx.store.clone();
    let project_id = ctx.project_id.clone();
    let (range_ids, truncated) = collect_commit_range(
        ctx,
        index,
        budget,
        base_bytes.to_vec(),
        tip_bytes.to_vec(),
        MAX_LAND_REBASE_COMMITS,
    )
    .await?;
    if truncated {
        return Err(tonic::Status::failed_precondition(format!(
            "LandCommit rebase range exceeds maximum of {MAX_LAND_REBASE_COMMITS} commits; \
             rebase locally before landing onto {bookmark_name:?}"
        )));
    }
    if range_ids.is_empty() {
        return Err(tonic::Status::failed_precondition(format!(
            "commit {} is already an ancestor of {bookmark_name:?}",
            hex::encode(tip_bytes)
        )));
    }

    let mut in_range: HashMap<Vec<u8>, jj_server_common::backend::Commit> =
        HashMap::with_capacity(range_ids.len());
    for chunk in range_ids.chunks(LINEAR_HISTORY_BATCH_SIZE) {
        if remaining_rpc_deadline().is_some_and(|rem| rem.is_zero()) {
            return Err(tonic::Status::deadline_exceeded(
                "gRPC deadline expired while collecting LandCommit rebase stack",
            ));
        }
        let mut fetched = composite
            .get_commits_with_generations_batch_in_project(&project_id, chunk)
            .await
            .map_err(tonic::Status::from)?;
        for cid in chunk {
            if in_range.contains_key(cid) {
                continue;
            }
            let (commit, _) = fetched.remove(cid).ok_or_else(|| {
                StoreError::Corruption(format!(
                    "missing commit {} while collecting LandCommit rebase stack",
                    hex::encode(cid)
                ))
            })?;
            validate_commit_against_policy(&commit, &hex::encode(cid), policy, bookmark_name)?;
            in_range.insert(cid.clone(), commit);
        }
    }

    // Require every replayed commit to have exactly one parent, including parents already in ::base.
    let mut parent_in_range: HashMap<Vec<u8>, Option<Vec<u8>>> =
        HashMap::with_capacity(in_range.len());
    for (cid, commit) in &in_range {
        let parent = match commit.parent_commit_ids.as_slice() {
            [parent] => parent,
            [] => {
                return Err(StoreError::Corruption(format!(
                    "commit {} has no parents while collecting LandCommit rebase stack",
                    hex::encode(cid)
                ))
                .into());
            }
            many => {
                return Err(tonic::Status::failed_precondition(format!(
                    "LandCommit rebase does not support merge commit {} with {} parents; \
                     rebase locally before landing",
                    hex::encode(cid),
                    many.len()
                )));
            }
        };
        let inside_parent = in_range.contains_key(parent).then(|| parent.clone());
        parent_in_range.insert(cid.clone(), inside_parent);
    }

    // Since `tip` is the sole head and every commit in `in_range` has at most one parent inside
    // `in_range`, walking backward from `tip` yields the exact unique chain in reverse
    // topological order.
    let mut chain = Vec::with_capacity(in_range.len());
    let mut cursor = Some(tip_bytes.to_vec());
    let mut seen_chain: HashSet<Vec<u8>> = HashSet::with_capacity(in_range.len());
    while let Some(cid) = cursor {
        if !seen_chain.insert(cid.clone()) {
            return Err(StoreError::Corruption(format!(
                "cycle detected in commit graph at {}",
                hex::encode(&cid)
            ))
            .into());
        }
        chain.push(cid.clone());
        cursor = parent_in_range.get(&cid).cloned().flatten();
    }
    chain.reverse();
    if chain.len() != in_range.len() {
        return Err(tonic::Status::failed_precondition(
            "LandCommit rebase range is not a single linear chain; rebase locally before landing",
        ));
    }
    Ok(chain)
}

/// Replays `stack_commit_ids` (ordered parent before child) onto `base_commit_bytes` using
/// standalone `jj_lib` `Store` (`ServerBackend` with verified caller identity) and
/// `MergedTree::merge`. Fails closed with `FAILED_PRECONDITION` listing conflicting paths if any
/// replayed commit produces an unresolved tree merge.
async fn replay_linear_stack_onto_base(
    ctx: RepoContext,
    index: ServerIndex,
    budget: IndexWalkBudget,
    base_commit_bytes: Vec<u8>,
    stack_commit_ids: Vec<Vec<u8>>,
    bookmark_name: String,
) -> Result<(Vec<u8>, u32), tonic::Status> {
    let rpc_deadline = remaining_rpc_deadline().map(|rem| Instant::now() + rem);
    run_jj_blocking(move || async move {
        with_index_walk_budget(budget, async move {
            let jj_store = ctx.standalone_store()?;
            let mut current_base = jj_store
                .get_commit_async(&CommitId::from_bytes(&base_commit_bytes))
                .await
                .map_err(|e| backend_status("load LandCommit base commit", e))?;
            let base_hex = hex::encode(&base_commit_bytes);
            let mut rebased_count = 0u32;

            for old_id_bytes in stack_commit_ids {
                check_rpc_deadline(rpc_deadline, "LandCommit rebase")?;
                let old_commit = jj_store
                    .get_commit_async(&CommitId::from_bytes(&old_id_bytes))
                    .await
                    .map_err(|e| backend_status("load commit to rebase for LandCommit", e))?;
                let old_parents = old_commit
                    .parents()
                    .await
                    .map_err(|e| backend_status("load old commit parents for LandCommit", e))?;
                let old_base_tree = match old_parents.as_slice() {
                    [old_parent] => old_parent.tree(),
                    [] => {
                        return Err(StoreError::Corruption(format!(
                            "commit {} has no parents during LandCommit rebase",
                            old_commit.id().hex()
                        ))
                        .into());
                    }
                    many => {
                        return Err(tonic::Status::failed_precondition(format!(
                            "LandCommit rebase does not support merge commit {} with {} parents; \
                             rebase locally before landing",
                            old_commit.id().hex(),
                            many.len()
                        )));
                    }
                };
                let was_empty = old_base_tree.tree_ids() == old_commit.tree_ids();
                let new_base_tree = current_base.tree();
                let merged_tree = MergedTree::merge(Merge::from_vec(vec![
                    (
                        new_base_tree,
                        format!("{} (rebase destination)", current_base.conflict_label()),
                    ),
                    (
                        old_base_tree,
                        format!(
                            "{} (parents of rebased revision)",
                            conflict_label_for_commits(&old_parents)
                        ),
                    ),
                    (
                        old_commit.tree(),
                        format!("{} (rebased revision)", old_commit.conflict_label()),
                    ),
                ]))
                .await
                .map_err(|e| backend_status("merge trees for LandCommit rebase", e))?;

                if merged_tree.has_conflict() {
                    let mut conflicted_paths = Vec::new();
                    let mut stream = merged_tree.conflicts();
                    while let Some((path, res)) = stream.next().await {
                        let _ = res.map_err(|e| {
                            backend_status("inspect conflicted path during LandCommit", e)
                        })?;
                        conflicted_paths.push(path.as_internal_file_string().to_string());
                        if conflicted_paths.len() >= MAX_LAND_CONFLICT_PATHS {
                            break;
                        }
                    }
                    return Err(tonic::Status::failed_precondition(format!(
                        "rebase of commit {} onto {bookmark_name:?} ({base_hex}) produced conflicts in: {}",
                        old_commit.id().hex(),
                        conflicted_paths.join(", ")
                    )));
                }

                // Mirror `EmptyBehavior::AbandonNewlyEmpty` so retrying a landed commit or
                // landing a descendant stack skips commits whose changes are already in base
                // (and skips immediate retries of originally-empty commits recorded in
                // `current_base.predecessors`), avoiding duplicate empty commits and divergent
                // change IDs.
                let result_is_empty = merged_tree.tree_ids() == current_base.tree_ids();
                if result_is_empty
                    && (!was_empty
                        || current_base
                            .store_commit()
                            .predecessors
                            .contains(old_commit.id()))
                {
                    continue;
                }

                let mut committer = old_commit.committer().clone();
                let now_ms = current_unix_ms();
                if committer.timestamp.timestamp.0 < now_ms {
                    committer.timestamp.timestamp = MillisSinceEpoch(now_ms);
                }
                let mut backend_commit = BackendCommit {
                    parents: vec![current_base.id().clone()],
                    predecessors: vec![old_commit.id().clone()],
                    root_tree: merged_tree.tree_ids().clone(),
                    conflict_labels: merged_tree.labels().as_merge().clone(),
                    change_id: old_commit.change_id().clone(),
                    description: old_commit.description().to_string(),
                    author: old_commit.author().clone(),
                    committer,
                    secure_sig: None,
                };

                // Avoid Git SHA-1 commit-ID collisions when rebasing within the same 1-second tick.
                for _ in 0..64 {
                    check_rpc_deadline(rpc_deadline, "LandCommit rebase")?;
                    let mut proto = commit_to_proto(&backend_commit);
                    let Ok(candidate_id) = verify_or_compute_git_commit_hash(&mut proto) else {
                        break;
                    };
                    let exists = index
                        .has_id(&CommitId::from_bytes(&candidate_id))
                        .await
                        .map_err(|e| backend_status("check rebased commit collision", e))?;
                    if !exists {
                        break;
                    }
                    let Some(next_sec_ms) = backend_commit
                        .committer
                        .timestamp
                        .timestamp
                        .0
                        .div_euclid(1000)
                        .checked_add(1)
                        .and_then(|s| s.checked_mul(1000))
                    else {
                        break;
                    };
                    backend_commit.committer.timestamp.timestamp = MillisSinceEpoch(next_sec_ms);
                }

                let written = jj_store
                    .write_commit(backend_commit, None)
                    .await
                    .map_err(|e| backend_status("write rebased commit for LandCommit", e))?;
                current_base = written;
                rebased_count = rebased_count.saturating_add(1);
            }

            Ok((current_base.id().as_bytes().to_vec(), rebased_count))
        })
        .await
    })
    .await
}

async fn snapshot_desired_global_bookmarks(
    store: &CompositeStore,
    project_id: &str,
    unique_names: &[String],
    rpc_deadline: Option<Instant>,
) -> Result<BTreeMap<String, CommitId>, tonic::Status> {
    let mut desired: BTreeMap<String, CommitId> = BTreeMap::new();
    if unique_names.is_empty() {
        let mut after: Option<String> = None;
        loop {
            check_rpc_deadline(rpc_deadline, "listing global bookmarks for sync")?;
            let page = store
                .list_global_bookmarks(project_id, None, after.as_deref(), MAX_PAGE_SIZE)
                .await?;
            if page.is_empty() {
                break;
            }
            let page_len = page.len();
            for rec in page {
                if desired.len() >= MAX_SYNC_GLOBAL_BOOKMARKS {
                    return Err(tonic::Status::resource_exhausted(format!(
                        "project {project_id:?} exceeds {MAX_SYNC_GLOBAL_BOOKMARKS} global bookmarks \
                         for full sync; pass explicit names"
                    )));
                }
                let commit_id = checked_bookmark_commit_id(&rec)?;
                after = Some(rec.name.clone());
                desired.insert(rec.name, commit_id);
            }
            if page_len < MAX_PAGE_SIZE {
                break;
            }
        }
    } else {
        for name in unique_names {
            check_rpc_deadline(rpc_deadline, "fetching global bookmarks for sync")?;
            if let Some(rec) = store.get_global_bookmark(project_id, name).await? {
                let commit_id = checked_bookmark_commit_id(&rec)?;
                desired.insert(rec.name, commit_id);
            }
        }
    }
    Ok(desired)
}

#[tonic::async_trait]
impl Bookmarks for JjServerBookmarksService {
    async fn get_project_main(
        &self,
        request: tonic::Request<GetProjectMainRequest>,
    ) -> Result<tonic::Response<GetProjectMainResponse>, tonic::Status> {
        reject_commit_scoped(&request)?;
        let store = self.inner.authorizer.authorize_read(&request);
        let req = request.into_inner();
        let project_id = req.project_id.trim().to_string();
        validate_identifier(&project_id, "project_id")?;
        let (default_bookmark, record) = store
            .get_project_default_bookmark_record(&project_id)
            .await?;
        let initialized = record.is_some();
        Ok(tonic::Response::new(GetProjectMainResponse {
            project_id,
            default_bookmark,
            initialized,
            bookmark: record.map(|r| record_to_proto(r, true)).transpose()?,
        }))
    }

    async fn set_project_default_bookmark(
        &self,
        request: tonic::Request<SetProjectDefaultBookmarkRequest>,
    ) -> Result<tonic::Response<SetProjectDefaultBookmarkResponse>, tonic::Status> {
        reject_commit_scoped(&request)?;
        let store = self.inner.authorizer.authorize_write(&request)?;
        store.ensure_project_bookmark_admin_authorized("SetProjectDefaultBookmark")?;
        let req = request.into_inner();
        let project_id = req.project_id.trim().to_string();
        validate_identifier(&project_id, "project_id")?;
        validate_global_bookmark_name(&req.default_bookmark, "default_bookmark")?;
        if let Some(ref exp) = req.expected_default_bookmark {
            validate_global_bookmark_name(exp, "expected_default_bookmark")?;
        }
        let (previous_default_bookmark, record) = match store
            .set_project_default_bookmark(
                &project_id,
                &req.default_bookmark,
                req.expected_default_bookmark.as_deref(),
                req.apply_mainline_policy,
                current_unix_ms(),
            )
            .await
        {
            Ok(outcome) => outcome,
            Err(err @ StoreError::CasConflict(_)) => {
                if let Some(exp) = req.expected_default_bookmark.as_deref() {
                    let raw_default = store.get_project_default_bookmark(&project_id).await?;
                    let actual = effective_default_bookmark(raw_default.as_deref());
                    if actual != exp {
                        return Err(tonic::Status::failed_precondition(format!(
                            "project '{project_id}' default bookmark is '{actual}', expected '{exp}'"
                        )));
                    }
                }
                return Err(tonic::Status::from(err));
            }
            Err(other) => return Err(tonic::Status::from(other)),
        };
        let initialized = record.is_some();
        Ok(tonic::Response::new(SetProjectDefaultBookmarkResponse {
            project_id,
            default_bookmark: req.default_bookmark,
            previous_default_bookmark,
            initialized,
            bookmark: record.map(|r| record_to_proto(r, true)).transpose()?,
        }))
    }

    async fn get_global_bookmark(
        &self,
        request: tonic::Request<GetGlobalBookmarkRequest>,
    ) -> Result<tonic::Response<GetGlobalBookmarkResponse>, tonic::Status> {
        reject_commit_scoped(&request)?;
        let store = self.inner.authorizer.authorize_read(&request);
        let req = request.into_inner();
        let project_id = req.project_id.trim().to_string();
        validate_identifier(&project_id, "project_id")?;
        validate_global_bookmark_name(&req.name, "name")?;
        let raw_default = store.get_project_default_bookmark(&project_id).await?;
        let default_bm = effective_default_bookmark(raw_default.as_deref());
        let record = store
            .get_global_bookmark(&project_id, &req.name)
            .await?
            .ok_or_else(|| {
                tonic::Status::not_found(format!(
                    "global bookmark {:?} not found in project {:?}",
                    req.name, project_id
                ))
            })?;
        let is_default = record.name == default_bm;
        Ok(tonic::Response::new(GetGlobalBookmarkResponse {
            bookmark: Some(record_to_proto(record, is_default)?),
        }))
    }

    async fn list_global_bookmarks(
        &self,
        request: tonic::Request<ListGlobalBookmarksRequest>,
    ) -> Result<tonic::Response<ListGlobalBookmarksResponse>, tonic::Status> {
        reject_commit_scoped(&request)?;
        let store = self.inner.authorizer.authorize_read(&request);
        let req = request.into_inner();
        let project_id = req.project_id.trim().to_string();
        validate_identifier(&project_id, "project_id")?;
        validate_metadata_text(&req.prefix, "prefix")?;
        validate_metadata_text(&req.page_token, "page_token")?;
        let raw_default = store.get_project_default_bookmark(&project_id).await?;
        let default_bookmark = effective_default_bookmark(raw_default.as_deref()).to_string();
        let page_size = normalize_page_size(req.page_size);
        let mut rows = store
            .list_global_bookmarks(
                &project_id,
                (!req.prefix.is_empty()).then_some(req.prefix.as_str()),
                (!req.page_token.is_empty()).then_some(req.page_token.as_str()),
                page_size + 1,
            )
            .await?;
        let has_more_from_store = rows.len() > page_size;
        if has_more_from_store {
            rows.truncate(page_size);
        }
        let max_response_bytes = (self.inner.max_message_bytes / 2).min(MAX_LIST_RESPONSE_BYTES);
        let mut bookmarks = Vec::with_capacity(rows.len());
        let mut accumulated_bytes = 0usize;
        let mut truncated_by_bytes = false;
        for r in rows {
            let is_default = r.name == default_bookmark;
            let proto = record_to_proto(r, is_default)?;
            let entry_bytes = proto.encoded_len();
            if !bookmarks.is_empty()
                && accumulated_bytes.saturating_add(entry_bytes) > max_response_bytes
            {
                truncated_by_bytes = true;
                break;
            }
            accumulated_bytes = accumulated_bytes.saturating_add(entry_bytes);
            bookmarks.push(proto);
        }
        let next_page_token = if has_more_from_store || truncated_by_bytes {
            bookmarks.last().map(|b| b.name.clone()).unwrap_or_default()
        } else {
            String::new()
        };
        Ok(tonic::Response::new(ListGlobalBookmarksResponse {
            default_bookmark,
            bookmarks,
            next_page_token,
        }))
    }

    async fn set_global_bookmark(
        &self,
        request: tonic::Request<SetGlobalBookmarkRequest>,
    ) -> Result<tonic::Response<SetGlobalBookmarkResponse>, tonic::Status> {
        reject_commit_scoped(&request)?;
        let store = self.inner.authorizer.authorize_write(&request)?;
        let req = request.into_inner();
        if req.initial_policy.is_some() {
            store.ensure_project_bookmark_admin_authorized(
                "SetGlobalBookmark with initial_policy",
            )?;
        }
        if req.allow_non_fast_forward {
            store.ensure_project_bookmark_admin_authorized("non-fast-forward SetGlobalBookmark")?;
        }
        let project_id = req.project_id.trim().to_string();
        validate_identifier(&project_id, "project_id")?;
        validate_global_bookmark_name(&req.name, "name")?;
        let commit_id_bytes = parse_commit_id_hex(&req.commit_id, "commit_id", true)?;
        let expected_commit_id_bytes = parse_optional_expected_commit_id(
            req.expected_commit_id.as_deref(),
            "expected_commit_id",
        )?;
        validate_metadata_text(&req.reason, "reason")?;
        if let Some(ref desc) = req.description {
            validate_metadata_text(desc, "description")?;
        }

        let raw_default = store.get_project_default_bookmark(&project_id).await?;
        let default_bm = effective_default_bookmark(raw_default.as_deref()).to_string();
        let is_default = req.name == default_bm;

        let target_commit = store
            .get_commit_in_project(&project_id, &commit_id_bytes)
            .await?
            .ok_or_else(|| {
                tonic::Status::failed_precondition(format!(
                    "commit {} not found in project {:?}",
                    req.commit_id, project_id
                ))
            })?;

        let existing = store.get_global_bookmark(&project_id, &req.name).await?;
        if let Some(cur) = existing.as_ref() {
            checked_bookmark_commit_id(cur)?;
        }
        let caller_supplied_cas =
            req.expected_version.is_some() || expected_commit_id_bytes.is_some();
        verify_caller_cas_precheck(
            existing.as_ref(),
            req.expected_version,
            expected_commit_id_bytes.as_deref(),
            &project_id,
            &req.name,
        )?;

        let explicit_create_policy = req.initial_policy.map(policy_from_proto);

        let effective_policy = existing.as_ref().map_or_else(
            || resolve_create_policy(explicit_create_policy, is_default),
            |cur| cur.policy,
        );
        let is_same_commit = existing
            .as_ref()
            .is_some_and(|cur| cur.commit_id == commit_id_bytes);
        if !is_same_commit {
            validate_commit_against_policy(
                &target_commit,
                &req.commit_id,
                effective_policy,
                &req.name,
            )?;
        }

        // Run ancestry and range-policy checks strictly outside DB write transactions.
        if let Some(cur) = existing.as_ref()
            && cur.commit_id != commit_id_bytes
        {
            let composite = store.composite_store();
            let walk_budget = IndexWalkBudget::new(WORKSPACE_INDEX_WALK_LIMITS);
            let index =
                build_project_index(Arc::clone(&composite), &project_id, walk_budget.clone());
            let is_ff = with_index_walk_budget(
                walk_budget.clone(),
                check_is_ancestor(&index, &cur.commit_id, &commit_id_bytes),
            )
            .await?;
            if is_ff {
                if effective_policy.require_linear_history {
                    validate_fast_forward_linear_history(
                        &composite,
                        &project_id,
                        &walk_budget,
                        &cur.commit_id,
                        &commit_id_bytes,
                        &req.name,
                    )
                    .await?;
                }
            } else {
                if !req.allow_non_fast_forward {
                    return Err(tonic::Status::failed_precondition(format!(
                        "refusing non-fast-forward move of bookmark {:?} from {} to {} \
                         (set allow_non_fast_forward=true with expected_version or expected_commit_id)",
                        req.name,
                        hex::encode(&cur.commit_id),
                        req.commit_id
                    )));
                }
                store.ensure_project_bookmark_admin_authorized(
                    "non-fast-forward SetGlobalBookmark",
                )?;
                if effective_policy.fast_forward_only {
                    return Err(tonic::Status::failed_precondition(format!(
                        "bookmark {:?} has fast_forward_only policy enabled; {} is not a \
                         descendant of {}",
                        req.name,
                        req.commit_id,
                        hex::encode(&cur.commit_id)
                    )));
                }
                if !caller_supplied_cas {
                    return Err(tonic::Status::invalid_argument(
                        "non-fast-forward bookmark update requires expected_version or \
                         expected_commit_id (blind force-push is disallowed)",
                    ));
                }
                if effective_policy.require_linear_history {
                    let repo_ctx = RepoContext {
                        store: Arc::clone(&composite),
                        project_id: project_id.clone(),
                        repo_id: project_id.clone(),
                        identity: store.caller_identity().cloned(),
                        repo_cache: Arc::clone(&self.inner.repo_cache),
                        kill_switch: self.inner.kill_switch.clone(),
                        metrics: self.inner.metrics.clone(),
                    };
                    validate_non_ff_linear_history(
                        repo_ctx,
                        index,
                        walk_budget,
                        &cur.commit_id,
                        &commit_id_bytes,
                        &req.name,
                    )
                    .await?;
                }
            }
        }

        // Pin the atomic DB CAS write strictly to the state we validated above.
        let pinned_cas = match existing.as_ref() {
            Some(cur) => GlobalBookmarkCasExpectation {
                expected_version: Some(cur.version),
                expected_commit_id: Some(cur.commit_id.clone()),
            },
            None => GlobalBookmarkCasExpectation {
                expected_version: Some(0),
                expected_commit_id: Some(Vec::new()),
            },
        };
        let input = SetGlobalBookmarkInput {
            project_id: project_id.clone(),
            name: req.name,
            commit_id: commit_id_bytes,
            cas: pinned_cas,
            create_policy: explicit_create_policy,
            expected_is_default: existing.is_none().then_some(is_default),
            description: req.description,
            updated_by: String::new(),
            updated_at_ms: current_unix_ms(),
            reason: req.reason,
        };
        let outcome = match store.set_global_bookmark_cas(&input).await {
            Ok(outcome) => outcome,
            Err(err @ StoreError::CasConflict(_)) => {
                if caller_supplied_cas {
                    let latest = store.get_global_bookmark(&project_id, &input.name).await?;
                    if let Some(cur) = latest.as_ref() {
                        checked_bookmark_commit_id(cur)?;
                    }
                    verify_caller_cas_precheck(
                        latest.as_ref(),
                        req.expected_version,
                        expected_commit_id_bytes.as_deref(),
                        &project_id,
                        &input.name,
                    )?;
                }
                return Err(tonic::Status::from(err));
            }
            Err(other) => return Err(tonic::Status::from(other)),
        };
        Ok(tonic::Response::new(SetGlobalBookmarkResponse {
            bookmark: Some(record_to_proto(outcome.bookmark, outcome.is_default)?),
            changed: outcome.changed,
        }))
    }

    async fn update_global_bookmark_policy(
        &self,
        request: tonic::Request<UpdateGlobalBookmarkPolicyRequest>,
    ) -> Result<tonic::Response<UpdateGlobalBookmarkPolicyResponse>, tonic::Status> {
        reject_commit_scoped(&request)?;
        let store = self.inner.authorizer.authorize_write(&request)?;
        store.ensure_project_bookmark_admin_authorized("UpdateGlobalBookmarkPolicy")?;
        let req = request.into_inner();
        let project_id = req.project_id.trim().to_string();
        validate_identifier(&project_id, "project_id")?;
        validate_global_bookmark_name(&req.name, "name")?;
        let policy = req
            .policy
            .map(policy_from_proto)
            .ok_or_else(|| tonic::Status::invalid_argument("policy must be specified"))?;
        validate_metadata_text(&req.reason, "reason")?;
        if let Some(ref desc) = req.description {
            validate_metadata_text(desc, "description")?;
        }
        let raw_default = store.get_project_default_bookmark(&project_id).await?;
        let default_bm = effective_default_bookmark(raw_default.as_deref()).to_string();
        let input = UpdateGlobalBookmarkPolicyInput {
            project_id,
            name: req.name,
            policy,
            description: req.description,
            expected_version: req.expected_version,
            updated_by: String::new(),
            updated_at_ms: current_unix_ms(),
            reason: req.reason,
        };
        let updated = match store.update_global_bookmark_policy_cas(&input).await {
            Ok(updated) => updated,
            Err(err @ StoreError::CasConflict(_)) => {
                if let Some(exp_ver) = input.expected_version {
                    let latest = store
                        .get_global_bookmark(&input.project_id, &input.name)
                        .await?
                        .ok_or_else(|| {
                            tonic::Status::not_found(format!(
                                "global bookmark {:?} not found in project {:?}",
                                input.name, input.project_id
                            ))
                        })?;
                    verify_caller_cas_precheck(
                        Some(&latest),
                        Some(exp_ver),
                        None,
                        &input.project_id,
                        &input.name,
                    )?;
                }
                return Err(tonic::Status::from(err));
            }
            Err(other) => return Err(tonic::Status::from(other)),
        };
        let is_default = updated.name == default_bm;
        Ok(tonic::Response::new(UpdateGlobalBookmarkPolicyResponse {
            bookmark: Some(record_to_proto(updated, is_default)?),
        }))
    }

    async fn delete_global_bookmark(
        &self,
        request: tonic::Request<DeleteGlobalBookmarkRequest>,
    ) -> Result<tonic::Response<DeleteGlobalBookmarkResponse>, tonic::Status> {
        reject_commit_scoped(&request)?;
        let store = self.inner.authorizer.authorize_write(&request)?;
        store.ensure_project_bookmark_admin_authorized("DeleteGlobalBookmark")?;
        let req = request.into_inner();
        let project_id = req.project_id.trim().to_string();
        validate_identifier(&project_id, "project_id")?;
        validate_global_bookmark_name(&req.name, "name")?;
        let expected_commit_id = parse_optional_expected_commit_id(
            req.expected_commit_id.as_deref(),
            "expected_commit_id",
        )?;
        validate_metadata_text(&req.reason, "reason")?;
        let caller_supplied_cas = req.expected_version.is_some() || expected_commit_id.is_some();
        let input = DeleteGlobalBookmarkInput {
            project_id,
            name: req.name,
            cas: GlobalBookmarkCasExpectation {
                expected_version: req.expected_version,
                expected_commit_id,
            },
            updated_by: String::new(),
            updated_at_ms: current_unix_ms(),
            reason: req.reason,
        };
        let tombstone = match store.delete_global_bookmark_cas(&input).await {
            Ok(tombstone) => tombstone,
            Err(err @ StoreError::CasConflict(_)) => {
                if caller_supplied_cas {
                    let latest = store
                        .get_global_bookmark(&input.project_id, &input.name)
                        .await?;
                    if let Some(cur) = latest.as_ref() {
                        checked_bookmark_commit_id(cur)?;
                    }
                    verify_caller_cas_precheck(
                        latest.as_ref(),
                        input.cas.expected_version,
                        input.cas.expected_commit_id.as_deref(),
                        &input.project_id,
                        &input.name,
                    )?;
                }
                return Err(tonic::Status::from(err));
            }
            Err(other) => return Err(tonic::Status::from(other)),
        };
        Ok(tonic::Response::new(DeleteGlobalBookmarkResponse {
            deleted: tombstone.is_some(),
            tombstone_version: tombstone.unwrap_or(0),
        }))
    }

    async fn list_global_bookmark_history(
        &self,
        request: tonic::Request<ListGlobalBookmarkHistoryRequest>,
    ) -> Result<tonic::Response<ListGlobalBookmarkHistoryResponse>, tonic::Status> {
        reject_commit_scoped(&request)?;
        let store = self.inner.authorizer.authorize_read(&request);
        let req = request.into_inner();
        let project_id = req.project_id.trim().to_string();
        validate_identifier(&project_id, "project_id")?;
        validate_global_bookmark_name(&req.name, "name")?;
        // Verify project exists so unknown projects return NOT_FOUND consistently.
        let _ = store.get_project_default_bookmark(&project_id).await?;
        let page_size = normalize_page_size(req.page_size);
        let before_version = (req.before_version > 0).then_some(req.before_version);
        let mut rows = store
            .list_global_bookmark_history(&project_id, &req.name, before_version, page_size + 1)
            .await?;
        let has_more_from_store = rows.len() > page_size;
        if has_more_from_store {
            rows.truncate(page_size);
        }
        let max_response_bytes = (self.inner.max_message_bytes / 2).min(MAX_LIST_RESPONSE_BYTES);
        let mut entries = Vec::with_capacity(rows.len());
        let mut accumulated_bytes = 0usize;
        let mut truncated_by_bytes = false;
        for r in rows {
            let proto = history_to_proto(r)?;
            let entry_bytes = proto.encoded_len();
            if !entries.is_empty()
                && accumulated_bytes.saturating_add(entry_bytes) > max_response_bytes
            {
                truncated_by_bytes = true;
                break;
            }
            accumulated_bytes = accumulated_bytes.saturating_add(entry_bytes);
            entries.push(proto);
        }
        let next_before_version = if has_more_from_store || truncated_by_bytes {
            entries.last().map(|e| e.version).unwrap_or(0)
        } else {
            0
        };
        Ok(tonic::Response::new(ListGlobalBookmarkHistoryResponse {
            entries,
            next_before_version,
        }))
    }

    async fn land_commit(
        &self,
        request: tonic::Request<LandCommitRequest>,
    ) -> Result<tonic::Response<LandCommitResponse>, tonic::Status> {
        reject_commit_scoped(&request)?;
        let store = self.inner.authorizer.authorize_write(&request)?;
        let identity = store.caller_identity().cloned();
        let req = request.into_inner();
        let project_id = req.project_id.trim().to_string();
        validate_identifier(&project_id, "project_id")?;
        let original_commit_bytes = parse_commit_id_hex(&req.commit_id, "commit_id", true)?;
        let original_commit_hex = hex::encode(&original_commit_bytes);
        let expected_base = parse_optional_expected_commit_id(
            req.expected_base_commit_id.as_deref(),
            "expected_base_commit_id",
        )?;
        validate_metadata_text(&req.reason, "reason")?;
        let reason = if req.reason.trim().is_empty() {
            "landed via LandCommit".to_string()
        } else {
            req.reason
        };

        let use_default_bookmark = req.target_bookmark.is_empty();
        if !use_default_bookmark {
            validate_global_bookmark_name(&req.target_bookmark, "target_bookmark")?;
        }
        let (mut raw_default, mut target_bookmark, mut initial_default_record) =
            if use_default_bookmark {
                let (default_name, record) = store
                    .get_project_default_bookmark_record(&project_id)
                    .await?;
                (None, default_name, Some(record))
            } else {
                let raw = store.get_project_default_bookmark(&project_id).await?;
                (raw, req.target_bookmark, None)
            };

        let original_commit = store
            .get_commit_in_project(&project_id, &original_commit_bytes)
            .await?
            .ok_or_else(|| {
                tonic::Status::failed_precondition(format!(
                    "commit {original_commit_hex} not found in project {project_id:?}"
                ))
            })?;
        if original_commit.root_tree_id.len() != 1 {
            return Err(tonic::Status::failed_precondition(format!(
                "cannot land conflicted commit {original_commit_hex} onto {target_bookmark:?}"
            )));
        }

        let composite = store.composite_store();
        let walk_budget = IndexWalkBudget::new(WORKSPACE_INDEX_WALK_LIMITS);
        let index = build_project_index(Arc::clone(&composite), &project_id, walk_budget.clone());

        for attempt in 0..MAX_LAND_ATTEMPTS {
            let (is_default, current) = if use_default_bookmark {
                let record = match initial_default_record.take() {
                    Some(rec) => rec,
                    None => {
                        let (default_name, rec) = store
                            .get_project_default_bookmark_record(&project_id)
                            .await?;
                        target_bookmark = default_name;
                        rec
                    }
                };
                (true, record)
            } else {
                if attempt > 0 {
                    raw_default = store.get_project_default_bookmark(&project_id).await?;
                }
                let is_def = target_bookmark == effective_default_bookmark(raw_default.as_deref());
                let record = store
                    .get_global_bookmark(&project_id, &target_bookmark)
                    .await?;
                (is_def, record)
            };
            if let Some(cur) = current.as_ref() {
                checked_bookmark_commit_id(cur)?;
            }
            if let Some(exp_base) = expected_base.as_deref() {
                verify_caller_cas_precheck(
                    current.as_ref(),
                    None,
                    Some(exp_base),
                    &project_id,
                    &target_bookmark,
                )?;
            }

            let Some(cur) = current else {
                let create_policy = resolve_create_policy(None, is_default);
                validate_commit_against_policy(
                    &original_commit,
                    &original_commit_hex,
                    create_policy,
                    &target_bookmark,
                )?;
                let input = SetGlobalBookmarkInput {
                    project_id: project_id.clone(),
                    name: target_bookmark.clone(),
                    commit_id: original_commit_bytes.clone(),
                    cas: GlobalBookmarkCasExpectation {
                        expected_version: Some(0),
                        expected_commit_id: Some(Vec::new()),
                    },
                    create_policy: None,
                    expected_is_default: Some(is_default),
                    description: None,
                    updated_by: String::new(),
                    updated_at_ms: current_unix_ms(),
                    reason: reason.clone(),
                };
                match store.set_global_bookmark_cas(&input).await {
                    Ok(outcome) => {
                        return Ok(tonic::Response::new(LandCommitResponse {
                            bookmark: Some(record_to_proto(outcome.bookmark, outcome.is_default)?),
                            landed_commit_id: original_commit_hex.clone(),
                            original_commit_id: original_commit_hex,
                            rebased: false,
                            changed: outcome.changed,
                            rebased_commit_count: 0,
                        }));
                    }
                    Err(StoreError::CasConflict(_)) => {
                        if attempt + 1 < MAX_LAND_ATTEMPTS {
                            cas_backoff(attempt).await?;
                        }
                        continue;
                    }
                    Err(err) => return Err(err.into()),
                }
            };

            if cur.commit_id == original_commit_bytes {
                return Ok(tonic::Response::new(LandCommitResponse {
                    bookmark: Some(record_to_proto(cur, is_default)?),
                    landed_commit_id: original_commit_hex.clone(),
                    original_commit_id: original_commit_hex,
                    rebased: false,
                    changed: false,
                    rebased_commit_count: 0,
                }));
            }

            let is_ff = with_index_walk_budget(
                walk_budget.clone(),
                check_is_ancestor(&index, &cur.commit_id, &original_commit_bytes),
            )
            .await?;

            let (landed_bytes, rebased, rebased_commit_count) = if is_ff {
                if cur.policy.require_linear_history {
                    validate_fast_forward_linear_history(
                        &composite,
                        &project_id,
                        &walk_budget,
                        &cur.commit_id,
                        &original_commit_bytes,
                        &target_bookmark,
                    )
                    .await?;
                }
                (original_commit_bytes.clone(), false, 0u32)
            } else if !req.rebase {
                return Err(tonic::Status::failed_precondition(format!(
                    "commit {original_commit_hex} is not a fast-forward over current \
                     {target_bookmark:?} ({}); set rebase=true or rebase locally",
                    hex::encode(&cur.commit_id)
                )));
            } else {
                let repo_ctx = RepoContext {
                    store: Arc::clone(&composite),
                    project_id: project_id.clone(),
                    repo_id: project_id.clone(),
                    identity: identity.clone(),
                    repo_cache: Arc::clone(&self.inner.repo_cache),
                    kill_switch: self.inner.kill_switch.clone(),
                    metrics: self.inner.metrics.clone(),
                };
                let stack = collect_linear_rebase_stack(
                    repo_ctx.clone(),
                    index.clone(),
                    walk_budget.clone(),
                    &cur.commit_id,
                    &original_commit_bytes,
                    cur.policy,
                    &target_bookmark,
                )
                .await?;
                let (tip_bytes, count) = replay_linear_stack_onto_base(
                    repo_ctx,
                    index.clone(),
                    walk_budget.clone(),
                    cur.commit_id.clone(),
                    stack,
                    target_bookmark.clone(),
                )
                .await?;
                if count == 0 {
                    return Ok(tonic::Response::new(LandCommitResponse {
                        bookmark: Some(record_to_proto(cur, is_default)?),
                        landed_commit_id: hex::encode(&tip_bytes),
                        original_commit_id: original_commit_hex,
                        rebased: false,
                        changed: false,
                        rebased_commit_count: 0,
                    }));
                }
                (tip_bytes, true, count)
            };

            let input = SetGlobalBookmarkInput {
                project_id: project_id.clone(),
                name: target_bookmark.clone(),
                commit_id: landed_bytes.clone(),
                cas: GlobalBookmarkCasExpectation {
                    expected_version: Some(cur.version),
                    expected_commit_id: Some(cur.commit_id.clone()),
                },
                create_policy: None,
                // Pin implicit-default updates to the active default bookmark so a concurrent
                // SetProjectDefaultBookmark triggers a retry instead of updating the retired one.
                expected_is_default: use_default_bookmark.then_some(true),
                description: None,
                updated_by: String::new(),
                updated_at_ms: current_unix_ms(),
                reason: reason.clone(),
            };
            match store.set_global_bookmark_cas(&input).await {
                Ok(outcome) => {
                    for _ in 0..rebased_commit_count {
                        self.inner.metrics.record_commit();
                    }
                    return Ok(tonic::Response::new(LandCommitResponse {
                        bookmark: Some(record_to_proto(outcome.bookmark, outcome.is_default)?),
                        landed_commit_id: hex::encode(&landed_bytes),
                        original_commit_id: original_commit_hex,
                        rebased,
                        changed: outcome.changed,
                        rebased_commit_count,
                    }));
                }
                Err(StoreError::CasConflict(_)) => {
                    if attempt + 1 < MAX_LAND_ATTEMPTS {
                        cas_backoff(attempt).await?;
                    }
                }
                Err(err) => return Err(err.into()),
            }
        }

        if let Some(exp_base) = expected_base.as_deref() {
            let current = if use_default_bookmark {
                let (default_name, record) = store
                    .get_project_default_bookmark_record(&project_id)
                    .await?;
                target_bookmark = default_name;
                record
            } else {
                store
                    .get_global_bookmark(&project_id, &target_bookmark)
                    .await?
            };
            if let Some(cur) = current.as_ref() {
                checked_bookmark_commit_id(cur)?;
            }
            verify_caller_cas_precheck(
                current.as_ref(),
                None,
                Some(exp_base),
                &project_id,
                &target_bookmark,
            )?;
        }

        Err(tonic::Status::aborted(format!(
            "global bookmark {target_bookmark:?} kept changing concurrently; retry LandCommit"
        )))
    }

    async fn sync_global_bookmarks(
        &self,
        request: tonic::Request<SyncGlobalBookmarksRequest>,
    ) -> Result<tonic::Response<SyncGlobalBookmarksResponse>, tonic::Status> {
        reject_commit_scoped(&request)?;
        let identity = caller_identity(&request);
        let req = request.into_inner();
        let project_id = req.project_id.trim().to_string();
        let repo_id = req.repo_id.trim().to_string();
        validate_identifier(&project_id, "project_id")?;
        validate_identifier(&repo_id, "repo_id")?;
        let remote_name = validate_remote_name(&req.remote_name)?;
        if req.names.len() > MAX_SYNC_EXPLICIT_NAMES {
            return Err(tonic::Status::invalid_argument(format!(
                "names exceeds maximum of {MAX_SYNC_EXPLICIT_NAMES} explicit bookmark names"
            )));
        }
        for name in &req.names {
            validate_global_bookmark_name(name, "names")?;
        }

        let store = self
            .inner
            .authorizer
            .authorize_repo_write_identity(identity.as_ref(), &repo_id)?;
        store.check_project_access(&project_id)?;
        store
            .verify_repo_project(&repo_id, &project_id, "syncing global bookmarks")
            .await?;
        self.reject_if_quarantined(&repo_id)?;
        let _ = store.get_project_default_bookmark(&project_id).await?;

        let (unique_names, requested_filter): (Vec<String>, Option<HashSet<String>>) =
            if req.names.is_empty() {
                (Vec::new(), None)
            } else {
                let mut filter = HashSet::with_capacity(req.names.len());
                let mut unique = Vec::with_capacity(req.names.len());
                for name in req.names {
                    if filter.insert(name.clone()) {
                        unique.push(name);
                    }
                }
                (unique, Some(filter))
            };

        let ctx = RepoContext {
            store: store.composite_store(),
            project_id,
            repo_id: repo_id.clone(),
            identity,
            repo_cache: Arc::clone(&self.inner.repo_cache),
            kill_switch: self.inner.kill_switch.clone(),
            metrics: self.inner.metrics.clone(),
        };
        drop(store);

        let guard = self
            .inner
            .repo_write_locks
            .lock_repo_write(&ctx.repo_id)
            .await?;
        let rpc_deadline = remaining_rpc_deadline().map(|rem| Instant::now() + rem);
        let prune = req.prune;
        let resp = run_jj_blocking(move || async move {
            let _guard = guard;
            let remote = RemoteName::new(&remote_name);
            for attempt in 0..MAX_PUBLISH_ATTEMPTS {
                check_rpc_deadline(rpc_deadline, "SyncGlobalBookmarks")?;
                let cache_epoch = ctx.cache_epoch();
                let repo = ctx.load_at_single_head().await?;
                let desired = snapshot_desired_global_bookmarks(
                    &ctx.store,
                    &ctx.project_id,
                    &unique_names,
                    rpc_deadline,
                )
                .await?;
                let mut tx = repo.start_transaction();
                let mut updated_count = 0u32;
                let mut pruned_count = 0u32;

                for (bm_name, commit_id) in &desired {
                    check_rpc_deadline(rpc_deadline, "applying global bookmarks for sync")?;
                    let symbol = RemoteRefSymbol {
                        name: RefName::new(bm_name),
                        remote,
                    };
                    let existing = tx.repo().view().get_remote_bookmark(symbol).clone();
                    let desired_state = if existing.is_tracked() {
                        RemoteRefState::Tracked
                    } else {
                        RemoteRefState::New
                    };
                    let desired_ref = RemoteRef {
                        target: RefTarget::normal(commit_id.clone()),
                        state: desired_state,
                    };
                    if existing != desired_ref {
                        let commit = tx
                            .repo()
                            .store()
                            .get_commit_async(commit_id)
                            .await
                            .map_err(|e| backend_status("load global bookmark commit", e))?;
                        tx.repo_mut()
                            .add_head(&commit)
                            .await
                            .map_err(|e| backend_status("add synced bookmark head", e))?;
                        if existing.is_tracked() {
                            tx.repo_mut()
                                .merge_local_bookmark(
                                    symbol.name,
                                    existing.tracked_target(),
                                    &desired_ref.target,
                                )
                                .await
                                .map_err(|e| backend_status("merge tracked global bookmark", e))?;
                        }
                        tx.repo_mut().set_remote_bookmark(symbol, desired_ref);
                        updated_count = updated_count.saturating_add(1);
                    }
                }

                if prune {
                    let existing_names: Vec<String> = tx
                        .repo()
                        .view()
                        .remote_bookmarks(remote)
                        .filter(|(_, r)| r.is_present())
                        .map(|(n, _)| n.as_str().to_string())
                        .collect();
                    for existing_name in existing_names {
                        check_rpc_deadline(rpc_deadline, "pruning global bookmarks for sync")?;
                        let in_scope = requested_filter
                            .as_ref()
                            .is_none_or(|set| set.contains(&existing_name));
                        if in_scope && !desired.contains_key(&existing_name) {
                            let symbol = RemoteRefSymbol {
                                name: RefName::new(&existing_name),
                                remote,
                            };
                            let existing = tx.repo().view().get_remote_bookmark(symbol).clone();
                            if existing.is_tracked() {
                                tx.repo_mut()
                                    .merge_local_bookmark(
                                        symbol.name,
                                        existing.tracked_target(),
                                        &RefTarget::absent(),
                                    )
                                    .await
                                    .map_err(|e| {
                                        backend_status("merge pruned tracked global bookmark", e)
                                    })?;
                            }
                            let pruned_ref = RemoteRef {
                                target: RefTarget::absent(),
                                state: existing.state,
                            };
                            tx.repo_mut().set_remote_bookmark(symbol, pruned_ref);
                            pruned_count = pruned_count.saturating_add(1);
                        }
                    }
                }

                if !tx.repo().has_changes() {
                    return Ok(SyncGlobalBookmarksResponse {
                        operation_id: repo.op_id().hex(),
                        remote_name,
                        updated_count: 0,
                        pruned_count: 0,
                        changed: false,
                    });
                }

                let desc = format!(
                    "sync global bookmarks to @{remote_name} ({updated_count} updated, {pruned_count} pruned)"
                );
                if let Some(published) = publish(tx, desc).await? {
                    ctx.cache_repo(&published, cache_epoch);
                    return Ok(SyncGlobalBookmarksResponse {
                        operation_id: published.op_id().hex(),
                        remote_name,
                        updated_count,
                        pruned_count,
                        changed: true,
                    });
                }
                if attempt + 1 < MAX_PUBLISH_ATTEMPTS {
                    cas_backoff(attempt).await?;
                }
            }
            Err(exhausted_retries(&ctx.repo_id))
        })
        .await?;

        Ok(tonic::Response::new(resp))
    }
}
