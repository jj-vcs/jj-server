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

//! Additive `jjserver.v1.StoreExt` gRPC service handlers for `jj` clients and
//! lock-free multi-writer operation reconciliation.
//!
//! # Integration wiring notes for `live-integrator`
//! 1. Declare `pub mod store_ext;` in `jj-server/src/lib.rs`.
//! 2. In `jj-server/src/auth/mod.rs::is_write_path`, add the two read-only RPCs to the negated
//!    allowlist (all other 7 `StoreExt` RPCs, including `ReconcileOpHeads`, stay mutating `true`):
//!    - `"/jjserver.v1.StoreExt/ResolveCommitPrefix"`
//!    - `"/jjserver.v1.StoreExt/ResolveOperationPrefix"`
//! 3. In `jj-server/src/workspaces/mod.rs::build_data_router`:
//!    - Gate `WorkspacesServer` behind `state.config.enable_workspaces_api`.
//!    - Gate `BackendServiceServer`, `OpStoreServiceServer`, and `StoreExtServer` behind
//!      `state.config.enable_store_api` (and report health status accordingly).
//!    - Construct `StoreExtService::new(state.clone(), chunk_uploads)` optionally chaining
//!      `.with_spilled_blob_registrar(...)` (for O(1 MiB) zero-re-read `cc_objects` row insert on
//!      `FinalizeChunkedFileWrite`) and `.with_prefix_lookup(...)` (for byte-range prefix index
//!      scans `WHERE project_id = $1 AND commit_id >= $2 [AND commit_id < $3] ORDER BY commit_id
//!      ASC LIMIT 3` and `WHERE repo_key = $1 AND op_id >= $2 [AND op_id < $3] ORDER BY op_id ASC
//!      LIMIT 3`).
//! 4. In `jj-server/src/store/{postgres,sqlite}.rs`, implement `SpilledBlobRegistrar` via: `INSERT
//!    INTO {prefix}objects (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256)
//!    VALUES ($1, $2, 'blob', NULL, $3, $4, $5) ON CONFLICT (project_id, object_id) DO NOTHING` and
//!    `PrefixLookupStore` via the `LIMIT 3` byte-range query on `{prefix}commit_extras` and
//!    `{prefix}operations`.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use jjserver_proto::commit_store::backend::{Commit as ProtoCommit, TreeEntry as ProtoTreeEntry};
use jjserver_proto::commit_store::op_store::{Operation as ProtoOperation, View as ProtoView};
use jjserver_proto::jjserver::v1::store_ext_server::StoreExt;
use jjserver_proto::jjserver::v1::{
    batch_write_file_item, batch_write_item, batch_write_result, resolve_commit_prefix_response,
    resolve_operation_prefix_response, AbortChunkedFileWriteRequest, AbortChunkedFileWriteResponse,
    BatchUpdateOpHeadsResult, BatchWriteRequest, BatchWriteResponse, BatchWriteResult,
    EnsureRepositoryRequest, EnsureRepositoryResponse, FinalizeChunkedFileWriteRequest,
    FinalizeChunkedFileWriteResponse, InitiateChunkedFileWriteRequest,
    InitiateChunkedFileWriteResponse, ReconcileOpHeadsRequest, ReconcileOpHeadsResponse,
    ResolveCommitPrefixRequest, ResolveCommitPrefixResponse, ResolveOperationPrefixRequest,
    ResolveOperationPrefixResponse, WriteFileChunkRequest, WriteFileChunkResponse,
};
use prost::Message as _;
use tonic::{Request, Response, Status};

use crate::config::AuthMode;
use crate::error_util::{StoreError, StoreResult};
use crate::hash_utils::{
    compute_content_sha256, compute_git_blob_hash_with_format, compute_git_symlink_hash,
    empty_tree_id_bytes, git_hash_object, hash_operation, hash_view, is_root_commit_id,
    parse_raw_git_commit_to_proto, parse_raw_git_tree_entries, raw_entries_to_proto_tree_entries,
    resolve_conflict_primary_tree, root_commit_id_bytes, serialize_and_hash_git_commit_in_store,
    serialize_and_hash_git_tree, OPERATION_ID_LENGTH, ROOT_OPERATION_ID_BYTES, VIEW_ID_LENGTH,
};
use crate::store::blob_store::BlobStore;
use crate::store::chunk_upload::{
    validate_project_id, validate_upload_key, ChunkUploadStore, FinalizedUpload, MAX_UPLOAD_CHUNKS,
    MAX_UPLOAD_CHUNK_BYTES,
};
use crate::traits::{CallerIdentity, CommitExtras, ProjectFormat};
use crate::AppState;

/// Hard cap on items in a single `BatchWrite` request.
pub const MAX_BATCH_WRITE_ITEMS: usize = 1024;

/// Maximum parent commits/operations per object inside `BatchWrite` (matches CL 5 limits).
pub const MAX_BATCH_PARENTS: usize = 1024;

/// Maximum symlink target length in bytes (64 KiB, matches CL 5 limits).
pub const MAX_BATCH_SYMLINK_BYTES: usize = 64 * 1024;

/// Maximum inline metadata identifier length in bytes (matches CL 5 limits).
pub const MAX_METADATA_ID_BYTES: usize = 256;

/// Safety bound when promoting a spilled chunked upload via fallback `BlobStore::get_object`
/// when a `SpilledBlobRegistrar` is not yet wired (64 MiB).
pub const MAX_FALLBACK_PROMOTE_BYTES: u64 = 64 * 1024 * 1024;

/// Number of rows requested by prefix byte-range queries (`LIMIT 3` distinguishes 0, 1, and 2+
/// matches even when the virtual root row is also present in the table).
pub const PREFIX_SCAN_LIMIT: usize = 3;

/// Optional store hook for recording an already-spilled blob key in `cc_objects` without
/// re-reading the blob bytes back through server RAM.
#[async_trait]
pub trait SpilledBlobRegistrar: Send + Sync {
    async fn put_blob_ref(
        &self,
        project_id: &str,
        object_id: &[u8],
        blob_key: &str,
        size_bytes: u64,
        sha256: [u8; 32],
    ) -> StoreResult<()>;
}

/// Byte-range prefix lookup hook backed by primary-key scans (`>= low [AND < high] LIMIT 3`)
/// on `cc_commit_extras` and `cc_operations`.
#[async_trait]
pub trait PrefixLookupStore: Send + Sync {
    async fn list_commit_ids_in_range(
        &self,
        project_id: &str,
        low: &[u8],
        high: Option<&[u8]>,
        limit: usize,
    ) -> StoreResult<Vec<Vec<u8>>>;

    async fn list_operation_ids_in_range(
        &self,
        repo_id: &str,
        low: &[u8],
        high: Option<&[u8]>,
        limit: usize,
    ) -> StoreResult<Vec<Vec<u8>>>;
}

/// Half-open byte range `[low, high)` matching a hexadecimal prefix on fixed-width binary keys.
/// `high == None` means the prefix consists entirely of `'f'` nibbles (no upper bound).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrefixRange {
    pub normalized_hex: String,
    pub low: Vec<u8>,
    pub high: Option<Vec<u8>>,
}

/// Result of resolving a hex prefix across DB candidates plus the virtual zero-filled root ID.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PrefixMatch {
    Missing,
    Single(Vec<u8>),
    Ambiguous,
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn increment_bytes_be(bytes: &[u8]) -> Option<Vec<u8>> {
    let mut out = bytes.to_vec();
    for slot in out.iter_mut().rev() {
        if *slot < u8::MAX {
            *slot += 1;
            return Some(out);
        }
        *slot = 0;
    }
    None
}

/// Validates an even- or odd-length hexadecimal object ID prefix and computes the exact half-open
/// byte range `[low, high)` suitable for SQL `id >= $low [AND id < $high] LIMIT 3`.
pub fn hex_prefix_byte_range(prefix_hex: &str, max_id_bytes: usize) -> StoreResult<PrefixRange> {
    if prefix_hex.is_empty() {
        return Err(StoreError::InvalidArgument(
            "prefix_hex must not be empty".into(),
        ));
    }
    let max_hex_len = max_id_bytes.saturating_mul(2);
    if prefix_hex.len() > max_hex_len {
        return Err(StoreError::InvalidArgument(format!(
            "prefix_hex length {} exceeds maximum {} hex characters",
            prefix_hex.len(),
            max_hex_len
        )));
    }
    let raw = prefix_hex.as_bytes();
    let mut nibbles = Vec::with_capacity(raw.len());
    for &b in raw {
        let Some(n) = hex_nibble(b) else {
            return Err(StoreError::InvalidArgument(format!(
                "prefix_hex {prefix_hex:?} contains non-hex character"
            )));
        };
        nibbles.push(n);
    }

    let normalized_hex = prefix_hex.to_ascii_lowercase();
    let full_bytes = nibbles.len() / 2;
    let is_odd = nibbles.len() % 2 == 1;

    let mut low = Vec::with_capacity(full_bytes + usize::from(is_odd));
    for pair in nibbles.as_chunks::<2>().0 {
        low.push((pair[0] << 4) | pair[1]);
    }

    let high = if is_odd {
        let last_nibble = nibbles[nibbles.len() - 1];
        low.push(last_nibble << 4);
        if last_nibble < 0x0f {
            let mut hi = low.clone();
            if let Some(last) = hi.last_mut() {
                *last = (last_nibble + 1) << 4;
            }
            Some(hi)
        } else {
            // Carry past the trailing `f` nibble into the preceding full bytes.
            increment_bytes_be(&low[..full_bytes]).map(|mut carried| {
                carried.push(0x00);
                carried
            })
        }
    } else {
        increment_bytes_be(&low)
    };

    Ok(PrefixRange {
        normalized_hex,
        low,
        high,
    })
}

/// Checks whether binary key `id` starts with the validated hex prefix `normalized_hex`.
pub fn bytes_match_hex_prefix(id: &[u8], normalized_hex: &str) -> bool {
    let raw = normalized_hex.as_bytes();
    let needed_bytes = raw.len().div_ceil(2);
    if id.len() < needed_bytes {
        return false;
    }
    for (i, pair) in raw.chunks(2).enumerate() {
        let Some(hi) = hex_nibble(pair[0]) else {
            return false;
        };
        if pair.len() == 2 {
            let Some(lo) = hex_nibble(pair[1]) else {
                return false;
            };
            if id[i] != ((hi << 4) | lo) {
                return false;
            }
        } else if (id[i] & 0xf0) != (hi << 4) {
            return false;
        }
    }
    true
}

/// Merges DB range-scan candidates with `virtual_root` (when `normalized_hex` is all zeros),
/// deduplicates exact IDs, filters to true prefix matches, and classifies 0 / 1 / 2+ matches.
pub fn resolve_prefix_candidates(
    candidates: Vec<Vec<u8>>,
    virtual_root: &[u8],
    normalized_hex: &str,
) -> PrefixMatch {
    let mut matched: Vec<Vec<u8>> = Vec::with_capacity(3);
    if !normalized_hex.is_empty()
        && normalized_hex.bytes().all(|b| b == b'0')
        && bytes_match_hex_prefix(virtual_root, normalized_hex)
    {
        matched.push(virtual_root.to_vec());
    }
    for cand in candidates {
        if cand.len() != virtual_root.len() || !bytes_match_hex_prefix(&cand, normalized_hex) {
            continue;
        }
        if !matched.iter().any(|existing| existing == &cand) {
            matched.push(cand);
            if matched.len() >= 2 {
                return PrefixMatch::Ambiguous;
            }
        }
    }
    match matched.len() {
        0 => PrefixMatch::Missing,
        1 => PrefixMatch::Single(matched.swap_remove(0)),
        _ => PrefixMatch::Ambiguous,
    }
}

#[derive(Clone)]
pub struct StoreExtService {
    state: AppState,
    chunk_uploads: Option<Arc<ChunkUploadStore>>,
    fallback_blobs: Option<Arc<dyn BlobStore>>,
    spilled_registrar: Option<Arc<dyn SpilledBlobRegistrar>>,
    prefix_lookup: Option<Arc<dyn PrefixLookupStore>>,
}

impl StoreExtService {
    pub fn new(state: AppState, chunk_uploads: Option<Arc<ChunkUploadStore>>) -> Self {
        Self {
            state,
            chunk_uploads,
            fallback_blobs: None,
            spilled_registrar: None,
            prefix_lookup: None,
        }
    }

    pub fn with_fallback_blob_store(mut self, blobs: Arc<dyn BlobStore>) -> Self {
        self.fallback_blobs = Some(blobs);
        self
    }

    pub fn with_spilled_blob_registrar(mut self, registrar: Arc<dyn SpilledBlobRegistrar>) -> Self {
        self.spilled_registrar = Some(registrar);
        self
    }

    pub fn with_prefix_lookup(mut self, lookup: Arc<dyn PrefixLookupStore>) -> Self {
        self.prefix_lookup = Some(lookup);
        self
    }

    fn caller_from_request<T>(request: &Request<T>) -> CallerIdentity {
        request
            .extensions()
            .get::<CallerIdentity>()
            .cloned()
            .unwrap_or(CallerIdentity::Anonymous)
    }

    fn require_chunk_uploads(&self) -> Result<&ChunkUploadStore, Status> {
        self.chunk_uploads
            .as_deref()
            .ok_or_else(|| Status::unimplemented("chunked file upload store is not configured"))
    }

    fn validate_id_string(value: &str, field: &str) -> Result<(), Status> {
        if value.is_empty() {
            return Err(Status::invalid_argument(format!(
                "{field} must not be empty"
            )));
        }
        if value.len() > MAX_METADATA_ID_BYTES {
            return Err(Status::invalid_argument(format!(
                "{field} length {} exceeds max {MAX_METADATA_ID_BYTES}",
                value.len()
            )));
        }
        Ok(())
    }

    fn validate_oid_len(id: &[u8], expected: usize, field: &str) -> Result<(), Status> {
        if id.len() != expected {
            return Err(Status::invalid_argument(format!(
                "{field} byte length {} does not match expected {expected}",
                id.len()
            )));
        }
        Ok(())
    }

    fn validate_optional_expected_id(
        expected: Option<&[u8]>,
        expected_len: usize,
        field: &str,
    ) -> Result<(), Status> {
        if let Some(id) = expected {
            if id.len() != expected_len || id.iter().all(|&b| b == 0) {
                return Err(Status::invalid_argument(format!(
                    "{field} must be {expected_len} non-zero bytes"
                )));
            }
        }
        Ok(())
    }

    fn check_expected_match(
        expected: Option<&[u8]>,
        computed: &[u8],
        kind: &str,
    ) -> Result<(), Status> {
        if let Some(exp) = expected {
            if exp != computed {
                return Err(Status::invalid_argument(format!(
                    "expected {kind} digest {} does not match server-computed digest {}",
                    hex::encode(exp),
                    hex::encode(computed)
                )));
            }
        }
        Ok(())
    }

    fn record_actor_project(&self, caller: &CallerIdentity, project_id: &str) {
        if let CallerIdentity::Actor { sub, .. } = caller {
            self.state
                .actor_projects
                .entry(sub.clone())
                .or_default()
                .insert(project_id.to_string());
        }
    }

    async fn check_actor_project_affinity(
        &self,
        caller: &CallerIdentity,
        project_id: &str,
    ) -> Result<(), Status> {
        if let CallerIdentity::Actor { sub, .. } = caller {
            if let Some(allowed) = self.state.actor_projects.get(sub) {
                if !allowed.is_empty() {
                    if allowed.contains(project_id) {
                        return Ok(());
                    }
                    return Err(Status::permission_denied(format!(
                        "actor {sub:?} has workspaces in other project(s) and cannot access \
                         project {project_id:?}"
                    )));
                }
            }
            let persisted = self
                .state
                .stores
                .workspaces
                .list_projects_for_owner(sub)
                .await?;
            if !persisted.is_empty() {
                let set: HashSet<String> = persisted.into_iter().collect();
                let allowed = set.contains(project_id);
                self.state.actor_projects.insert(sub.clone(), set);
                if !allowed {
                    return Err(Status::permission_denied(format!(
                        "actor {sub:?} has workspaces in other project(s) and cannot access \
                         project {project_id:?}"
                    )));
                }
            }
        }
        Ok(())
    }

    async fn check_project_access(
        &self,
        caller: &CallerIdentity,
        project_id: &str,
        is_write: bool,
        allow_commit_scoped: bool,
        rpc_name: &str,
    ) -> Result<(), Status> {
        if self.state.config.auth_mode == AuthMode::Strict
            && matches!(caller, CallerIdentity::Anonymous)
        {
            return Err(Status::unauthenticated(format!(
                "missing authenticated caller for {rpc_name}"
            )));
        }
        if matches!(caller, CallerIdentity::CommitScoped { .. })
            && (!allow_commit_scoped || is_write)
        {
            return Err(Status::permission_denied(format!(
                "commit-scoped read-only credentials are not permitted on {rpc_name}"
            )));
        }
        caller.check_project_access(project_id, is_write, &self.state.access_policy)?;
        self.check_actor_project_affinity(caller, project_id)
            .await?;
        Ok(())
    }

    async fn check_repo_access(
        &self,
        caller: &CallerIdentity,
        project_id: &str,
        repo_id: &str,
        is_write: bool,
        allow_commit_scoped: bool,
        rpc_name: &str,
    ) -> Result<(), Status> {
        self.check_project_access(caller, project_id, is_write, allow_commit_scoped, rpc_name)
            .await?;
        if let CallerIdentity::Actor { actor_name, .. } = caller {
            if !repo_id.ends_with(actor_name.as_str()) {
                return Err(Status::permission_denied(format!(
                    "actor {actor_name:?} cannot access repo {repo_id:?} in {rpc_name} (repo_id \
                     must end with actorName)"
                )));
            }
        }
        Ok(())
    }

    async fn resolve_repo_and_format(
        &self,
        expected_project_id: &str,
        repo_id: &str,
    ) -> Result<(String, ProjectFormat), Status> {
        Self::validate_id_string(repo_id, "repo_id")?;
        if !expected_project_id.is_empty() {
            Self::validate_id_string(expected_project_id, "project_id")?;
        }
        let repo = self
            .state
            .stores
            .objects
            .get_repo(repo_id)
            .await?
            .ok_or_else(|| {
                Status::not_found(format!(
                    "repository {repo_id:?} is not registered on jj-server"
                ))
            })?;
        if !expected_project_id.is_empty() && repo.project_id != expected_project_id {
            return Err(Status::permission_denied(format!(
                "repository {repo_id:?} does not belong to project {expected_project_id:?}"
            )));
        }
        let proj = self
            .state
            .stores
            .objects
            .get_project(&repo.project_id)
            .await?
            .ok_or_else(|| Status::not_found(format!("project {:?} not found", repo.project_id)))?;
        Ok((repo.project_id, proj.object_format))
    }

    async fn resolve_project_for_upload(
        &self,
        project_id: &str,
        repo_id: &str,
        caller: &CallerIdentity,
        rpc_name: &str,
    ) -> Result<(String, ProjectFormat), Status> {
        if !repo_id.is_empty() {
            let (resolved_project, format) =
                self.resolve_repo_and_format(project_id, repo_id).await?;
            validate_project_id(&resolved_project)?;
            self.check_repo_access(caller, &resolved_project, repo_id, true, false, rpc_name)
                .await?;
            Ok((resolved_project, format))
        } else {
            Self::validate_id_string(project_id, "project_id")?;
            validate_project_id(project_id)?;
            self.check_project_access(caller, project_id, true, false, rpc_name)
                .await?;
            let proj = self
                .state
                .stores
                .objects
                .get_project(project_id)
                .await?
                .ok_or_else(|| {
                    Status::not_found(format!("project {project_id:?} is not registered"))
                })?;
            Ok((proj.project_id, proj.object_format))
        }
    }

    async fn promote_finalized_upload(
        &self,
        project_id: &str,
        fin: &FinalizedUpload,
    ) -> Result<(), Status> {
        if let Some(ref inline) = fin.inline_bytes {
            self.state
                .stores
                .objects
                .put_blob(project_id, &fin.object_id, inline.as_ref(), fin.sha256)
                .await?;
            return Ok(());
        }
        let Some(ref blob_key) = fin.blob_key else {
            return Err(Status::internal(
                "FinalizedUpload missing both inline_bytes and blob_key",
            ));
        };
        if let Some(ref registrar) = self.spilled_registrar {
            registrar
                .put_blob_ref(
                    project_id,
                    &fin.object_id,
                    blob_key,
                    fin.size_bytes,
                    fin.sha256,
                )
                .await?;
            return Ok(());
        }
        if fin.size_bytes > MAX_FALLBACK_PROMOTE_BYTES {
            return Err(Status::failed_precondition(format!(
                "spilled blob size {} exceeds fallback promote limit {}; wire SpilledBlobRegistrar",
                fin.size_bytes, MAX_FALLBACK_PROMOTE_BYTES
            )));
        }
        let Some(ref blobs) = self.fallback_blobs else {
            return Err(Status::unimplemented(
                "SpilledBlobRegistrar is not configured for spilled chunked uploads",
            ));
        };
        let content = blobs.get_object(blob_key).await?.ok_or_else(|| {
            Status::internal(format!(
                "spilled finalized blob {blob_key:?} missing from BlobStore"
            ))
        })?;
        self.state
            .stores
            .objects
            .put_blob(project_id, &fin.object_id, content.as_ref(), fin.sha256)
            .await?;
        Ok(())
    }
}

#[tonic::async_trait]
impl StoreExt for StoreExtService {
    async fn ensure_repository(
        &self,
        request: Request<EnsureRepositoryRequest>,
    ) -> Result<Response<EnsureRepositoryResponse>, Status> {
        let caller = Self::caller_from_request(&request);
        let req = request.into_inner();
        Self::validate_id_string(&req.project_id, "project_id")?;
        Self::validate_id_string(&req.repo_id, "repo_id")?;
        self.check_repo_access(
            &caller,
            &req.project_id,
            &req.repo_id,
            true,
            false,
            "StoreExt.EnsureRepository",
        )
        .await?;

        let project = self
            .state
            .stores
            .objects
            .get_project(&req.project_id)
            .await?
            .ok_or_else(|| {
                Status::not_found(format!("project {:?} is not registered", req.project_id))
            })?;

        let existing = self.state.stores.objects.get_repo(&req.repo_id).await?;
        let created = match existing {
            Some(repo) => {
                if repo.project_id != req.project_id {
                    return Err(Status::permission_denied(format!(
                        "repository {:?} is already registered in a different project",
                        req.repo_id
                    )));
                }
                false
            }
            None => {
                self.state
                    .stores
                    .objects
                    .register_repo(&req.project_id, &req.repo_id)
                    .await?;
                true
            }
        };
        self.record_actor_project(&caller, &req.project_id);

        Ok(Response::new(EnsureRepositoryResponse {
            project_id: project.project_id,
            repo_id: req.repo_id,
            object_format: project.object_format.to_proto() as i32,
            created,
        }))
    }

    async fn reconcile_op_heads(
        &self,
        request: Request<ReconcileOpHeadsRequest>,
    ) -> Result<Response<ReconcileOpHeadsResponse>, Status> {
        let caller = Self::caller_from_request(&request);
        let req = request.into_inner();
        Self::validate_id_string(&req.repo_id, "repo_id")?;
        if !req.project_id.is_empty() {
            Self::validate_id_string(&req.project_id, "project_id")?;
        }
        let out = crate::workspaces::handle_reconcile_op_heads(
            &self.state,
            &caller,
            &req.project_id,
            &req.repo_id,
        )
        .await?;
        Ok(Response::new(ReconcileOpHeadsResponse {
            op_head_id: out.op_head_id,
            reconciled: out.reconciled,
            merged_head_count: out.merged_head_count,
        }))
    }

    async fn batch_write(
        &self,
        request: Request<BatchWriteRequest>,
    ) -> Result<Response<BatchWriteResponse>, Status> {
        let caller = Self::caller_from_request(&request);
        let req = request.into_inner();
        if req.items.len() > MAX_BATCH_WRITE_ITEMS {
            return Err(Status::invalid_argument(format!(
                "BatchWrite item count {} exceeds maximum {MAX_BATCH_WRITE_ITEMS}",
                req.items.len()
            )));
        }
        let (project_id, format) = self
            .resolve_repo_and_format(&req.project_id, &req.repo_id)
            .await?;
        self.check_repo_access(
            &caller,
            &project_id,
            &req.repo_id,
            true,
            false,
            "StoreExt.BatchWrite",
        )
        .await?;

        if req.items.is_empty() {
            return Ok(Response::new(BatchWriteResponse {
                results: Vec::new(),
            }));
        }

        let id_len = format.id_len();
        let mut results: Vec<Option<BatchWriteResult>> = vec![None; req.items.len()];

        enum PendingBatchCommit {
            Structured {
                idx: usize,
                commit: ProtoCommit,
                expected_id: Option<Vec<u8>>,
            },
            RawGit {
                idx: usize,
                oid: Vec<u8>,
                raw_git_commit: Vec<u8>,
                commit: ProtoCommit,
            },
        }

        // Primary-key-sorted deduplicated collections (BTreeMap ensures deterministic lock order).
        let mut inline_blobs: BTreeMap<Vec<u8>, (Vec<u8>, [u8; 32])> = BTreeMap::new();
        let mut chunked_uploads: Vec<(usize, String, Option<Vec<u8>>)> = Vec::new();
        let mut symlinks: BTreeMap<Vec<u8>, String> = BTreeMap::new();
        let mut trees: BTreeMap<Vec<u8>, (Vec<u8>, Vec<ProtoTreeEntry>)> = BTreeMap::new();
        let mut pending_commits: Vec<PendingBatchCommit> = Vec::new();
        let mut views: BTreeMap<Vec<u8>, ProtoView> = BTreeMap::new();
        let mut operations: BTreeMap<Vec<u8>, ProtoOperation> = BTreeMap::new();
        let mut op_head_updates: Vec<(usize, Vec<Vec<u8>>, Vec<u8>)> = Vec::new();

        // Phase 1: Strictly validate syntax, limits, and expected digests before writing anything.
        for (idx, entry) in req.items.into_iter().enumerate() {
            let Some(kind) = entry.item else {
                return Err(Status::invalid_argument(format!(
                    "BatchWrite item[{idx}] has empty oneof"
                )));
            };
            match kind {
                batch_write_item::Item::File(file) => {
                    Self::validate_optional_expected_id(
                        file.expected_id.as_deref(),
                        id_len,
                        "file.expected_id",
                    )?;
                    let Some(content) = file.content else {
                        return Err(Status::invalid_argument(format!(
                            "BatchWrite item[{idx}] file must set raw_content or upload_key"
                        )));
                    };
                    match content {
                        batch_write_file_item::Content::RawContent(bytes) => {
                            let oid = compute_git_blob_hash_with_format(format, &bytes);
                            Self::check_expected_match(file.expected_id.as_deref(), &oid, "file")?;
                            let sha256 = compute_content_sha256(&bytes);
                            inline_blobs.entry(oid.clone()).or_insert((bytes, sha256));
                            results[idx] = Some(BatchWriteResult {
                                result: Some(batch_write_result::Result::FileId(oid)),
                            });
                        }
                        batch_write_file_item::Content::UploadKey(upload_key) => {
                            validate_upload_key(&upload_key)?;
                            let _ = self.require_chunk_uploads()?;
                            chunked_uploads.push((idx, upload_key, file.expected_id));
                        }
                    }
                }
                batch_write_item::Item::Symlink(sym) => {
                    if sym.target.contains('\0') {
                        return Err(Status::invalid_argument(
                            "symlink target must not contain NUL byte",
                        ));
                    }
                    if sym.target.len() > MAX_BATCH_SYMLINK_BYTES {
                        return Err(Status::invalid_argument(format!(
                            "symlink target length {} exceeds max {MAX_BATCH_SYMLINK_BYTES}",
                            sym.target.len()
                        )));
                    }
                    Self::validate_optional_expected_id(
                        sym.expected_id.as_deref(),
                        id_len,
                        "symlink.expected_id",
                    )?;
                    let oid = compute_git_symlink_hash(format, &sym.target);
                    Self::check_expected_match(sym.expected_id.as_deref(), &oid, "symlink")?;
                    symlinks.entry(oid.clone()).or_insert(sym.target);
                    results[idx] = Some(BatchWriteResult {
                        result: Some(batch_write_result::Result::SymlinkId(oid)),
                    });
                }
                batch_write_item::Item::Tree(tree) => {
                    Self::validate_optional_expected_id(
                        tree.expected_id.as_deref(),
                        id_len,
                        "tree.expected_id",
                    )?;
                    if let Some(raw_git_tree) = tree.raw_git_tree {
                        let oid = git_hash_object(format, "tree", &raw_git_tree);
                        Self::check_expected_match(tree.expected_id.as_deref(), &oid, "tree")?;
                        let raw_entries = parse_raw_git_tree_entries(format, &raw_git_tree)?;
                        let mut seen_names = HashSet::with_capacity(raw_entries.len());
                        for e in &raw_entries {
                            if !seen_names.insert(e.name.as_str()) {
                                return Err(Status::invalid_argument(format!(
                                    "duplicate tree entry name {:?}",
                                    e.name
                                )));
                            }
                        }
                        let proto_entries = raw_entries_to_proto_tree_entries(raw_entries);
                        trees
                            .entry(oid.clone())
                            .or_insert((raw_git_tree, proto_entries));
                        results[idx] = Some(BatchWriteResult {
                            result: Some(batch_write_result::Result::TreeId(oid)),
                        });
                    } else if tree.entries.is_empty() {
                        let empty_id = empty_tree_id_bytes(format);
                        Self::check_expected_match(tree.expected_id.as_deref(), &empty_id, "tree")?;
                        results[idx] = Some(BatchWriteResult {
                            result: Some(batch_write_result::Result::TreeId(empty_id)),
                        });
                    } else {
                        let mut seen_names = HashSet::with_capacity(tree.entries.len());
                        for e in &tree.entries {
                            if !seen_names.insert(e.name.as_str()) {
                                return Err(Status::invalid_argument(format!(
                                    "duplicate tree entry name {:?}",
                                    e.name
                                )));
                            }
                        }
                        let (git_bytes, oid) = serialize_and_hash_git_tree(format, &tree.entries)?;
                        Self::check_expected_match(tree.expected_id.as_deref(), &oid, "tree")?;
                        trees
                            .entry(oid.clone())
                            .or_insert((git_bytes, tree.entries));
                        results[idx] = Some(BatchWriteResult {
                            result: Some(batch_write_result::Result::TreeId(oid)),
                        });
                    }
                }
                batch_write_item::Item::Commit(c_item) => {
                    Self::validate_optional_expected_id(
                        c_item.expected_id.as_deref(),
                        id_len,
                        "commit.expected_id",
                    )?;
                    if let Some(raw_git_commit) = c_item.raw_git_commit {
                        let computed_id = git_hash_object(format, "commit", &raw_git_commit);
                        if let Some(ref partial) = c_item.commit {
                            validate_commit_oids(partial, id_len)?;
                            if !partial.commit_id.is_empty() && partial.commit_id != computed_id {
                                return Err(Status::invalid_argument(format!(
                                    "client commit_id {} does not match server-computed Git digest {}",
                                    hex::encode(&partial.commit_id),
                                    hex::encode(&computed_id)
                                )));
                            }
                        }
                        Self::check_expected_match(
                            c_item.expected_id.as_deref(),
                            &computed_id,
                            "commit",
                        )?;
                        let parsed_commit = parse_raw_git_commit_to_proto(
                            format,
                            &computed_id,
                            &raw_git_commit,
                            c_item.commit.as_ref(),
                            MAX_BATCH_PARENTS,
                        )?;
                        pending_commits.push(PendingBatchCommit::RawGit {
                            idx,
                            oid: computed_id,
                            raw_git_commit,
                            commit: parsed_commit,
                        });
                    } else {
                        let commit = c_item.commit.ok_or_else(|| {
                            Status::invalid_argument(format!(
                                "BatchWrite item[{idx}] missing commit payload"
                            ))
                        })?;
                        if commit.parent_commit_ids.len() > MAX_BATCH_PARENTS {
                            return Err(Status::invalid_argument(format!(
                                "commit parent count {} exceeds max {MAX_BATCH_PARENTS}",
                                commit.parent_commit_ids.len()
                            )));
                        }
                        validate_commit_oids(&commit, id_len)?;
                        pending_commits.push(PendingBatchCommit::Structured {
                            idx,
                            commit,
                            expected_id: c_item.expected_id,
                        });
                    }
                }
                batch_write_item::Item::View(v_item) => {
                    Self::validate_optional_expected_id(
                        v_item.expected_id.as_deref(),
                        VIEW_ID_LENGTH,
                        "view.expected_id",
                    )?;
                    let view = v_item.view.ok_or_else(|| {
                        Status::invalid_argument(format!(
                            "BatchWrite item[{idx}] missing view payload"
                        ))
                    })?;
                    validate_view_oids(&view, id_len)?;
                    let view_id = hash_view(&view);
                    Self::check_expected_match(v_item.expected_id.as_deref(), &view_id, "view")?;
                    views.entry(view_id.clone()).or_insert(view);
                    results[idx] = Some(BatchWriteResult {
                        result: Some(batch_write_result::Result::ViewId(view_id)),
                    });
                }
                batch_write_item::Item::Operation(o_item) => {
                    Self::validate_optional_expected_id(
                        o_item.expected_id.as_deref(),
                        OPERATION_ID_LENGTH,
                        "operation.expected_id",
                    )?;
                    let op = o_item.operation.ok_or_else(|| {
                        Status::invalid_argument(format!(
                            "BatchWrite item[{idx}] missing operation payload"
                        ))
                    })?;
                    if op.parents.len() > MAX_BATCH_PARENTS {
                        return Err(Status::invalid_argument(format!(
                            "operation parent count {} exceeds max {MAX_BATCH_PARENTS}",
                            op.parents.len()
                        )));
                    }
                    validate_operation_oids(&op, id_len)?;
                    let op_id = hash_operation(&op);
                    Self::check_expected_match(o_item.expected_id.as_deref(), &op_id, "operation")?;
                    operations.entry(op_id.clone()).or_insert(op);
                    results[idx] = Some(BatchWriteResult {
                        result: Some(batch_write_result::Result::OperationId(op_id)),
                    });
                }
                batch_write_item::Item::OpHeads(oh) => {
                    validate_op_heads_item(&oh.old_op_head_ids, &oh.new_op_head_id)?;
                    op_head_updates.push((idx, oh.old_op_head_ids, oh.new_op_head_id));
                }
            }
        }

        // Phase 2: Write-before-publish — persist blobs (chunked + PK-sorted batch), symlinks,
        // and trees before hashing/persisting commits (so conflicted commits find newly written
        // term trees).
        if !chunked_uploads.is_empty() {
            let uploads = self.require_chunk_uploads()?;
            let inline_threshold = self.state.config.blob_inline_threshold_bytes as u64;
            for (idx, upload_key, expected_id) in chunked_uploads {
                let fin = uploads
                    .finalize(
                        &project_id,
                        caller.sub(),
                        &upload_key,
                        format,
                        inline_threshold,
                        expected_id.as_deref(),
                    )
                    .await?;
                self.promote_finalized_upload(&project_id, &fin).await?;
                results[idx] = Some(BatchWriteResult {
                    result: Some(batch_write_result::Result::FileId(fin.object_id)),
                });
            }
        }

        if !inline_blobs.is_empty() {
            let batch_refs: Vec<(&[u8], &[u8], [u8; 32])> = inline_blobs
                .iter()
                .map(|(oid, (bytes, sha256))| (oid.as_slice(), bytes.as_slice(), *sha256))
                .collect();
            self.state
                .stores
                .objects
                .put_blobs_batch(&project_id, &batch_refs)
                .await?;
        }

        for (oid, target) in &symlinks {
            self.state
                .stores
                .objects
                .put_symlink(&project_id, oid, target)
                .await?;
        }

        if !trees.is_empty() {
            let tree_batch: Vec<(&[u8], &[u8], &[ProtoTreeEntry])> = trees
                .iter()
                .map(|(oid, (git_bytes, entries))| {
                    (oid.as_slice(), git_bytes.as_slice(), entries.as_slice())
                })
                .collect();
            self.state
                .stores
                .objects
                .put_trees_batch(&project_id, &tree_batch)
                .await?;
        }

        // Phase 3: Hash, validate, deduplicate/sort, and persist commits in a single batch.
        let (actor_sub, actor_uid) = caller.actor_attribution();
        let now_ms = chrono::Utc::now().timestamp_millis();
        let mut prepared_commits: BTreeMap<Vec<u8>, (Vec<u8>, CommitExtras)> = BTreeMap::new();
        for pending in pending_commits {
            match pending {
                PendingBatchCommit::Structured {
                    idx,
                    mut commit,
                    expected_id,
                } => {
                    let (git_bytes, computed_id) = serialize_and_hash_git_commit_in_store(
                        &*self.state.stores.objects,
                        &project_id,
                        format,
                        &commit,
                        false,
                    )
                    .await?;
                    if !commit.commit_id.is_empty() && commit.commit_id != computed_id {
                        return Err(Status::invalid_argument(format!(
                            "client commit_id {} does not match server-computed Git digest {}",
                            hex::encode(&commit.commit_id),
                            hex::encode(&computed_id)
                        )));
                    }
                    Self::check_expected_match(expected_id.as_deref(), &computed_id, "commit")?;
                    resolve_conflict_primary_tree(
                        &*self.state.stores.objects,
                        &project_id,
                        format,
                        &commit,
                        true,
                    )
                    .await?;
                    commit.commit_id = computed_id.clone();
                    let extras = CommitExtras {
                        project_id: project_id.clone(),
                        commit_id: computed_id.clone(),
                        change_id: commit.change_id.clone(),
                        commit_proto: commit,
                        author_repo_id: req.repo_id.clone(),
                        actor_sub: actor_sub.clone(),
                        actor_uid: actor_uid.clone(),
                        created_at_unix_ms: now_ms,
                    };
                    insert_prepared_commit(
                        &mut prepared_commits,
                        computed_id.clone(),
                        git_bytes,
                        extras,
                    )?;
                    results[idx] = Some(BatchWriteResult {
                        result: Some(batch_write_result::Result::CommitId(computed_id)),
                    });
                }
                PendingBatchCommit::RawGit {
                    idx,
                    oid,
                    raw_git_commit,
                    commit,
                } => {
                    let extras = CommitExtras {
                        project_id: project_id.clone(),
                        commit_id: oid.clone(),
                        change_id: commit.change_id.clone(),
                        commit_proto: commit,
                        author_repo_id: req.repo_id.clone(),
                        actor_sub: actor_sub.clone(),
                        actor_uid: actor_uid.clone(),
                        created_at_unix_ms: now_ms,
                    };
                    insert_prepared_commit(
                        &mut prepared_commits,
                        oid.clone(),
                        raw_git_commit,
                        extras,
                    )?;
                    results[idx] = Some(BatchWriteResult {
                        result: Some(batch_write_result::Result::CommitId(oid)),
                    });
                }
            }
        }
        if !prepared_commits.is_empty() {
            let commit_batch: Vec<(&[u8], &[u8], &CommitExtras)> = prepared_commits
                .iter()
                .map(|(oid, (git_bytes, extras))| (oid.as_slice(), git_bytes.as_slice(), extras))
                .collect();
            self.state
                .stores
                .objects
                .put_commits_batch(&project_id, &commit_batch)
                .await?;
        }

        // Phase 4: Persist views and operations in PK order, then publish op-head deltas last.
        for (view_id, view) in &views {
            self.state
                .stores
                .ops
                .put_view(&req.repo_id, view_id, view)
                .await?;
        }
        for (op_id, op) in &operations {
            self.state
                .stores
                .ops
                .put_operation(&req.repo_id, op_id, op)
                .await?;
        }
        for (idx, old_ids, new_id) in op_head_updates {
            let current = self
                .state
                .stores
                .op_heads
                .update_op_heads(&req.repo_id, &old_ids, &new_id)
                .await?;
            results[idx] = Some(BatchWriteResult {
                result: Some(batch_write_result::Result::OpHeads(
                    BatchUpdateOpHeadsResult {
                        current_op_head_ids: current,
                    },
                )),
            });
        }

        self.record_actor_project(&caller, &project_id);
        let final_results: Vec<BatchWriteResult> = results
            .into_iter()
            .enumerate()
            .map(|(idx, slot)| {
                slot.ok_or_else(|| {
                    Status::internal(format!("BatchWrite missing result slot {idx}"))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Response::new(BatchWriteResponse {
            results: final_results,
        }))
    }

    async fn resolve_commit_prefix(
        &self,
        request: Request<ResolveCommitPrefixRequest>,
    ) -> Result<Response<ResolveCommitPrefixResponse>, Status> {
        let caller = Self::caller_from_request(&request);
        let req = request.into_inner();

        let (project_id, format) = if !req.repo_id.is_empty() {
            let (pid, fmt) = self
                .resolve_repo_and_format(&req.project_id, &req.repo_id)
                .await?;
            self.check_repo_access(
                &caller,
                &pid,
                &req.repo_id,
                false,
                true,
                "StoreExt.ResolveCommitPrefix",
            )
            .await?;
            (pid, fmt)
        } else {
            Self::validate_id_string(&req.project_id, "project_id")?;
            self.check_project_access(
                &caller,
                &req.project_id,
                false,
                true,
                "StoreExt.ResolveCommitPrefix",
            )
            .await?;
            let proj = self
                .state
                .stores
                .objects
                .get_project(&req.project_id)
                .await?
                .ok_or_else(|| {
                    Status::not_found(format!("project {:?} is not registered", req.project_id))
                })?;
            (proj.project_id, proj.object_format)
        };

        let range = hex_prefix_byte_range(&req.prefix_hex, format.id_len())?;
        let virtual_root = root_commit_id_bytes(format);

        // Commit-scoped read-only credentials must never probe arbitrary commits in the project.
        if let CallerIdentity::CommitScoped {
            commit_id: bound_commit,
            ..
        } = &caller
        {
            let res = resolve_prefix_candidates(
                vec![bound_commit.clone()],
                &virtual_root,
                &range.normalized_hex,
            );
            return Ok(Response::new(commit_prefix_response(res)));
        }

        let candidates = if let Some(ref lookup) = self.prefix_lookup {
            lookup
                .list_commit_ids_in_range(
                    &project_id,
                    &range.low,
                    range.high.as_deref(),
                    PREFIX_SCAN_LIMIT,
                )
                .await?
        } else if range.normalized_hex.len() == format.id_len() * 2 {
            if is_root_commit_id(&range.low) {
                Vec::new()
            } else if self
                .state
                .stores
                .objects
                .get_commit(&project_id, &range.low)
                .await?
                .is_some()
            {
                vec![range.low.clone()]
            } else {
                Vec::new()
            }
        } else {
            return Err(Status::unimplemented(
                "ResolveCommitPrefix short-prefix index scan requires PrefixLookupStore wiring",
            ));
        };

        let resolution =
            resolve_prefix_candidates(candidates, &virtual_root, &range.normalized_hex);
        Ok(Response::new(commit_prefix_response(resolution)))
    }

    async fn resolve_operation_prefix(
        &self,
        request: Request<ResolveOperationPrefixRequest>,
    ) -> Result<Response<ResolveOperationPrefixResponse>, Status> {
        let caller = Self::caller_from_request(&request);
        let req = request.into_inner();
        let (project_id, _format) = self
            .resolve_repo_and_format(&req.project_id, &req.repo_id)
            .await?;
        self.check_repo_access(
            &caller,
            &project_id,
            &req.repo_id,
            false,
            false,
            "StoreExt.ResolveOperationPrefix",
        )
        .await?;

        let range = hex_prefix_byte_range(&req.prefix_hex, OPERATION_ID_LENGTH)?;
        let candidates = if let Some(ref lookup) = self.prefix_lookup {
            lookup
                .list_operation_ids_in_range(
                    &req.repo_id,
                    &range.low,
                    range.high.as_deref(),
                    PREFIX_SCAN_LIMIT,
                )
                .await?
        } else if range.normalized_hex.len() == OPERATION_ID_LENGTH * 2 {
            if range.low.as_slice() == ROOT_OPERATION_ID_BYTES {
                Vec::new()
            } else if self
                .state
                .stores
                .ops
                .get_operation(&req.repo_id, &range.low)
                .await?
                .is_some()
            {
                vec![range.low.clone()]
            } else {
                Vec::new()
            }
        } else {
            return Err(Status::unimplemented(
                "ResolveOperationPrefix short-prefix index scan requires PrefixLookupStore wiring",
            ));
        };

        let resolution =
            resolve_prefix_candidates(candidates, &ROOT_OPERATION_ID_BYTES, &range.normalized_hex);
        Ok(Response::new(operation_prefix_response(resolution)))
    }

    async fn initiate_chunked_file_write(
        &self,
        request: Request<InitiateChunkedFileWriteRequest>,
    ) -> Result<Response<InitiateChunkedFileWriteResponse>, Status> {
        let caller = Self::caller_from_request(&request);
        let req = request.into_inner();
        let (project_id, _) = self
            .resolve_project_for_upload(
                &req.project_id,
                &req.repo_id,
                &caller,
                "StoreExt.InitiateChunkedFileWrite",
            )
            .await?;
        let uploads = self.require_chunk_uploads()?;
        let upload_key = uploads.initiate(&project_id, caller.sub()).await?;
        self.record_actor_project(&caller, &project_id);
        Ok(Response::new(InitiateChunkedFileWriteResponse {
            upload_key,
            max_chunk_bytes: MAX_UPLOAD_CHUNK_BYTES as u64,
            max_chunks: MAX_UPLOAD_CHUNKS as u32,
        }))
    }

    async fn write_file_chunk(
        &self,
        request: Request<WriteFileChunkRequest>,
    ) -> Result<Response<WriteFileChunkResponse>, Status> {
        let caller = Self::caller_from_request(&request);
        let req = request.into_inner();
        let (project_id, _) = self
            .resolve_project_for_upload(
                &req.project_id,
                &req.repo_id,
                &caller,
                "StoreExt.WriteFileChunk",
            )
            .await?;
        validate_upload_key(&req.upload_key)?;
        if req.content.len() > MAX_UPLOAD_CHUNK_BYTES {
            return Err(Status::invalid_argument(format!(
                "chunk size {} exceeds maximum {MAX_UPLOAD_CHUNK_BYTES} bytes",
                req.content.len()
            )));
        }
        let written = req.content.len() as u64;
        let uploads = self.require_chunk_uploads()?;
        uploads
            .write_chunk(
                &project_id,
                caller.sub(),
                &req.upload_key,
                req.offset,
                Bytes::from(req.content),
            )
            .await?;
        Ok(Response::new(WriteFileChunkResponse {
            bytes_written: written,
        }))
    }

    async fn finalize_chunked_file_write(
        &self,
        request: Request<FinalizeChunkedFileWriteRequest>,
    ) -> Result<Response<FinalizeChunkedFileWriteResponse>, Status> {
        let caller = Self::caller_from_request(&request);
        let req = request.into_inner();
        let (project_id, format) = self
            .resolve_project_for_upload(
                &req.project_id,
                &req.repo_id,
                &caller,
                "StoreExt.FinalizeChunkedFileWrite",
            )
            .await?;
        validate_upload_key(&req.upload_key)?;
        Self::validate_optional_expected_id(
            req.expected_file_id.as_deref(),
            format.id_len(),
            "expected_file_id",
        )?;
        let uploads = self.require_chunk_uploads()?;
        let inline_threshold = self.state.config.blob_inline_threshold_bytes as u64;
        let fin = uploads
            .finalize(
                &project_id,
                caller.sub(),
                &req.upload_key,
                format,
                inline_threshold,
                req.expected_file_id.as_deref(),
            )
            .await?;
        self.promote_finalized_upload(&project_id, &fin).await?;
        self.record_actor_project(&caller, &project_id);
        Ok(Response::new(FinalizeChunkedFileWriteResponse {
            file_id: fin.object_id,
            size_bytes: fin.size_bytes,
            sha256: fin.sha256.to_vec(),
        }))
    }

    async fn abort_chunked_file_write(
        &self,
        request: Request<AbortChunkedFileWriteRequest>,
    ) -> Result<Response<AbortChunkedFileWriteResponse>, Status> {
        let caller = Self::caller_from_request(&request);
        let req = request.into_inner();
        let (project_id, _) = self
            .resolve_project_for_upload(
                &req.project_id,
                &req.repo_id,
                &caller,
                "StoreExt.AbortChunkedFileWrite",
            )
            .await?;
        validate_upload_key(&req.upload_key)?;
        let uploads = self.require_chunk_uploads()?;
        match uploads
            .abort(&project_id, caller.sub(), &req.upload_key)
            .await
        {
            Ok(()) => Ok(Response::new(AbortChunkedFileWriteResponse {
                aborted: true,
            })),
            Err(StoreError::NotFound(_)) => Ok(Response::new(AbortChunkedFileWriteResponse {
                aborted: false,
            })),
            Err(err) => Err(err.into()),
        }
    }
}

fn commit_prefix_response(m: PrefixMatch) -> ResolveCommitPrefixResponse {
    let resolution = match m {
        PrefixMatch::Single(id) => resolve_commit_prefix_response::Resolution::CommitId(id),
        PrefixMatch::Ambiguous => resolve_commit_prefix_response::Resolution::Ambiguous(true),
        PrefixMatch::Missing => resolve_commit_prefix_response::Resolution::Missing(true),
    };
    ResolveCommitPrefixResponse {
        resolution: Some(resolution),
    }
}

fn operation_prefix_response(m: PrefixMatch) -> ResolveOperationPrefixResponse {
    let resolution = match m {
        PrefixMatch::Single(id) => resolve_operation_prefix_response::Resolution::OperationId(id),
        PrefixMatch::Ambiguous => resolve_operation_prefix_response::Resolution::Ambiguous(true),
        PrefixMatch::Missing => resolve_operation_prefix_response::Resolution::Missing(true),
    };
    ResolveOperationPrefixResponse {
        resolution: Some(resolution),
    }
}

fn validate_commit_oids(commit: &ProtoCommit, id_len: usize) -> Result<(), Status> {
    if !commit.commit_id.is_empty() {
        StoreExtService::validate_oid_len(&commit.commit_id, id_len, "commit.commit_id")?;
    }
    if !commit.change_id.is_empty() && commit.change_id.len() != crate::hash_utils::CHANGE_ID_LENGTH
    {
        return Err(Status::invalid_argument(format!(
            "commit.change_id byte length {} must be 0 or {}",
            commit.change_id.len(),
            crate::hash_utils::CHANGE_ID_LENGTH
        )));
    }
    for parent in &commit.parent_commit_ids {
        if !parent.is_empty() {
            StoreExtService::validate_oid_len(parent, id_len, "commit.parent_commit_id")?;
        }
    }
    for tree_id in &commit.root_tree_id {
        StoreExtService::validate_oid_len(tree_id, id_len, "commit.root_tree_id")?;
    }
    for pred in &commit.predecessors {
        StoreExtService::validate_oid_len(pred, id_len, "commit.predecessor")?;
    }
    Ok(())
}

fn validate_view_oids(view: &ProtoView, id_len: usize) -> Result<(), Status> {
    for h in &view.head_ids {
        StoreExtService::validate_oid_len(h, id_len, "view.head_id")?;
    }
    for wc_id in view.wc_commit_ids.values() {
        StoreExtService::validate_oid_len(wc_id, id_len, "view.wc_commit_id")?;
    }
    for target in view.local_bookmarks.values() {
        for t in &target.removes {
            StoreExtService::validate_oid_len(&t.commit_id, id_len, "view.local_bookmark.remove")?;
        }
        for t in &target.adds {
            StoreExtService::validate_oid_len(&t.commit_id, id_len, "view.local_bookmark.add")?;
        }
    }
    for rref in view.remote_bookmarks.values() {
        if let Some(target) = &rref.target {
            for t in &target.removes {
                StoreExtService::validate_oid_len(
                    &t.commit_id,
                    id_len,
                    "view.remote_bookmark.remove",
                )?;
            }
            for t in &target.adds {
                StoreExtService::validate_oid_len(
                    &t.commit_id,
                    id_len,
                    "view.remote_bookmark.add",
                )?;
            }
        }
    }
    Ok(())
}

fn validate_operation_oids(op: &ProtoOperation, id_len: usize) -> Result<(), Status> {
    StoreExtService::validate_oid_len(&op.view_id, VIEW_ID_LENGTH, "operation.view_id")?;
    for parent in &op.parents {
        StoreExtService::validate_oid_len(parent, OPERATION_ID_LENGTH, "operation.parent")?;
    }
    for pred in &op.commit_predecessors {
        StoreExtService::validate_oid_len(
            &pred.commit_id,
            id_len,
            "commit_predecessors.commit_id",
        )?;
        for pid in &pred.predecessor_ids {
            StoreExtService::validate_oid_len(pid, id_len, "commit_predecessors.predecessor_id")?;
        }
    }
    Ok(())
}

fn validate_op_heads_item(
    old_op_head_ids: &[Vec<u8>],
    new_op_head_id: &[u8],
) -> Result<(), Status> {
    StoreExtService::validate_oid_len(
        new_op_head_id,
        OPERATION_ID_LENGTH,
        "op_heads.new_op_head_id",
    )?;
    if new_op_head_id == ROOT_OPERATION_ID_BYTES.as_slice() {
        return Err(Status::invalid_argument(
            "op_heads.new_op_head_id must not be the all-zero root operation id",
        ));
    }
    if old_op_head_ids.len() > MAX_BATCH_PARENTS {
        return Err(Status::invalid_argument(format!(
            "op_heads.old_op_head_ids count {} exceeds max {MAX_BATCH_PARENTS}",
            old_op_head_ids.len()
        )));
    }
    for old in old_op_head_ids {
        StoreExtService::validate_oid_len(old, OPERATION_ID_LENGTH, "op_heads.old_op_head_id")?;
    }
    Ok(())
}

fn insert_prepared_commit(
    prepared: &mut BTreeMap<Vec<u8>, (Vec<u8>, CommitExtras)>,
    commit_id: Vec<u8>,
    git_bytes: Vec<u8>,
    extras: CommitExtras,
) -> Result<(), Status> {
    match prepared.entry(commit_id) {
        Entry::Vacant(slot) => {
            slot.insert((git_bytes, extras));
            Ok(())
        }
        Entry::Occupied(existing) => {
            let prev = &existing.get().1;
            if prev.change_id != extras.change_id
                || prev.commit_proto.encode_to_vec() != extras.commit_proto.encode_to_vec()
            {
                return Err(Status::already_exists(format!(
                    "BatchWrite commit collision for {}: conflicting change_id or commit metadata",
                    hex::encode(existing.key())
                )));
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_prefix_byte_range_handles_even_odd_carry_and_overflow() {
        let even = hex_prefix_byte_range("abcd", 20).unwrap();
        assert_eq!(even.low, vec![0xab, 0xcd]);
        assert_eq!(even.high, Some(vec![0xab, 0xce]));

        let even_carry = hex_prefix_byte_range("abff", 20).unwrap();
        assert_eq!(even_carry.low, vec![0xab, 0xff]);
        assert_eq!(even_carry.high, Some(vec![0xac, 0x00]));

        let even_overflow = hex_prefix_byte_range("ffff", 20).unwrap();
        assert_eq!(even_overflow.low, vec![0xff, 0xff]);
        assert_eq!(even_overflow.high, None);

        let odd = hex_prefix_byte_range("AbC", 20).unwrap();
        assert_eq!(odd.normalized_hex, "abc");
        assert_eq!(odd.low, vec![0xab, 0xc0]);
        assert_eq!(odd.high, Some(vec![0xab, 0xd0]));

        let odd_carry = hex_prefix_byte_range("abf", 20).unwrap();
        assert_eq!(odd_carry.low, vec![0xab, 0xf0]);
        assert_eq!(odd_carry.high, Some(vec![0xac, 0x00]));

        let odd_overflow = hex_prefix_byte_range("fff", 20).unwrap();
        assert_eq!(odd_overflow.low, vec![0xff, 0xf0]);
        assert_eq!(odd_overflow.high, None);

        let single_zero = hex_prefix_byte_range("0", 16).unwrap();
        assert_eq!(single_zero.low, vec![0x00]);
        assert_eq!(single_zero.high, Some(vec![0x10]));

        let single_f = hex_prefix_byte_range("f", 16).unwrap();
        assert_eq!(single_f.low, vec![0xf0]);
        assert_eq!(single_f.high, None);
    }

    #[test]
    fn hex_prefix_byte_range_rejects_invalid_inputs() {
        assert!(matches!(
            hex_prefix_byte_range("", 20),
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(matches!(
            hex_prefix_byte_range("12zz", 20),
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(matches!(
            hex_prefix_byte_range(&"a".repeat(41), 20),
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(hex_prefix_byte_range(&"a".repeat(40), 20).is_ok());
        assert!(hex_prefix_byte_range(&"a".repeat(64), 32).is_ok());
    }

    #[test]
    fn resolve_prefix_candidates_includes_virtual_root_and_deduplicates() {
        let root_sha1 = vec![0u8; 20];
        let mut c_zero = vec![0u8; 20];
        c_zero[1] = 0x12;
        let mut c_ab = vec![0u8; 20];
        c_ab[0] = 0xab;
        c_ab[1] = 0xc5;

        assert_eq!(
            resolve_prefix_candidates(vec![], &root_sha1, "00"),
            PrefixMatch::Single(root_sha1.clone())
        );
        assert_eq!(
            resolve_prefix_candidates(vec![root_sha1.clone()], &root_sha1, "00"),
            PrefixMatch::Single(root_sha1.clone())
        );
        assert_eq!(
            resolve_prefix_candidates(vec![c_zero.clone()], &root_sha1, "00"),
            PrefixMatch::Ambiguous
        );
        assert_eq!(
            resolve_prefix_candidates(vec![c_ab.clone()], &root_sha1, "abc"),
            PrefixMatch::Single(c_ab.clone())
        );
        assert_eq!(
            resolve_prefix_candidates(vec![c_ab], &root_sha1, "abd"),
            PrefixMatch::Missing
        );
    }

    #[test]
    fn validate_op_heads_item_rejects_root_new_head_bad_len_and_excess_parents() {
        let valid_new = vec![0x11u8; OPERATION_ID_LENGTH];
        let valid_old = vec![0x22u8; OPERATION_ID_LENGTH];

        // Transitioning away from the virtual all-zero root op head is valid.
        assert!(validate_op_heads_item(&[ROOT_OPERATION_ID_BYTES.to_vec()], &valid_new).is_ok());

        // Publishing the all-zero root op id as new_op_head_id must fail.
        let err = validate_op_heads_item(&[], &ROOT_OPERATION_ID_BYTES).unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);

        // Wrong OID lengths must fail.
        let err = validate_op_heads_item(&[], &[0x11u8; 4]).unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        let err = validate_op_heads_item(&[vec![0x22u8; 4]], &valid_new).unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);

        // Parent count cap matches MAX_BATCH_PARENTS (1024).
        let at_cap = vec![valid_old.clone(); MAX_BATCH_PARENTS];
        assert!(validate_op_heads_item(&at_cap, &valid_new).is_ok());
        let over_cap = vec![valid_old; MAX_BATCH_PARENTS + 1];
        let err = validate_op_heads_item(&over_cap, &valid_new).unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn insert_prepared_commit_allows_identical_and_rejects_collisions() {
        let commit_id = vec![0xabu8; 20];
        let change_a = vec![0x01u8; 16];
        let change_b = vec![0x02u8; 16];
        let make_extras = |change_id: Vec<u8>, predecessors: Vec<Vec<u8>>| CommitExtras {
            project_id: "proj".to_string(),
            commit_id: commit_id.clone(),
            change_id: change_id.clone(),
            commit_proto: ProtoCommit {
                commit_id: commit_id.clone(),
                change_id,
                predecessors,
                ..Default::default()
            },
            author_repo_id: "repo".to_string(),
            actor_sub: None,
            actor_uid: None,
            created_at_unix_ms: 0,
        };

        let mut prepared = BTreeMap::new();
        let base = make_extras(change_a.clone(), vec![]);
        insert_prepared_commit(
            &mut prepared,
            commit_id.clone(),
            b"git".to_vec(),
            base.clone(),
        )
        .unwrap();
        // Idempotent repeat of identical commit metadata succeeds.
        insert_prepared_commit(&mut prepared, commit_id.clone(), b"git".to_vec(), base).unwrap();

        // Same Git commit_id with a different change_id must return AlreadyExists.
        let diff_change = make_extras(change_b, vec![]);
        let err = insert_prepared_commit(
            &mut prepared,
            commit_id.clone(),
            b"git".to_vec(),
            diff_change,
        )
        .unwrap_err();
        assert_eq!(err.code(), tonic::Code::AlreadyExists);

        // Same Git commit_id and change_id with differing commit_proto (e.g. predecessors) must
        // return AlreadyExists.
        let diff_proto = make_extras(change_a, vec![vec![0x99u8; 20]]);
        let err = insert_prepared_commit(&mut prepared, commit_id, b"git".to_vec(), diff_proto)
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::AlreadyExists);
    }

    #[tokio::test]
    async fn batch_write_supports_verbatim_raw_git_tree_and_commit_with_backwards_compat() {
        use jjserver_proto::commit_store::backend::{
            self, tree_value, Signature, Timestamp, TreeValue,
        };
        use jjserver_proto::jjserver::v1::{
            BatchWriteCommitItem, BatchWriteFileItem, BatchWriteItem, BatchWriteTreeItem,
        };

        use crate::config::ServerConfig;
        use crate::hash_utils::{derive_deterministic_change_id, EMPTY_TREE_SHA1_BYTES};

        let cfg = ServerConfig {
            project_sa_allowlist: Some("*=jj-server-system/batch-test".to_string()),
            ..ServerConfig::default()
        };
        let state = AppState::from_config(cfg)
            .await
            .expect("init MemoryStore AppState");
        state
            .stores
            .objects
            .register_project("linux", ProjectFormat::Sha1)
            .await
            .unwrap();
        state
            .stores
            .objects
            .register_repo("linux", "linux-main")
            .await
            .unwrap();

        let svc = StoreExtService::new(state.clone(), None);
        let caller = CallerIdentity::ServiceAccount {
            sub: "system:serviceaccount:jj-server-system:batch-test".to_string(),
            namespace: "jj-server-system".to_string(),
            name: "batch-test".to_string(),
        };
        let authed_req = |req: BatchWriteRequest| {
            let mut r = Request::new(req);
            r.extensions_mut().insert(caller.clone());
            r
        };

        let readme_bytes = b"Linux kernel README\n".to_vec();
        let readme_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &readme_bytes);

        // Raw binary Git tree including regular file, executable, symlink, subtree, and 160000 gitlink.
        let mut raw_tree = Vec::new();
        for (mode, name, oid) in [
            ("100644", "README", readme_oid.as_slice()),
            ("100755", "build.sh", &[0x22u8; 20][..]),
            ("120000", "link", &[0x33u8; 20][..]),
            ("40000", "drivers", &[0x44u8; 20][..]),
            ("160000", "submodule", &[0x55u8; 20][..]),
        ] {
            raw_tree.extend_from_slice(mode.as_bytes());
            raw_tree.push(b' ');
            raw_tree.extend_from_slice(name.as_bytes());
            raw_tree.push(0);
            raw_tree.extend_from_slice(oid);
        }
        let expected_tree_oid = git_hash_object(ProjectFormat::Sha1, "tree", &raw_tree);

        // 66-parent octopus merge raw commit with mergetag, gpgsig, and ISO-8859-1 encoding.
        let mut raw_commit = Vec::new();
        raw_commit
            .extend_from_slice(format!("tree {}\n", hex::encode(&expected_tree_oid)).as_bytes());
        for i in 0u8..66 {
            let mut p = [0u8; 20];
            p[0] = i + 1;
            p[1] = 0xee;
            raw_commit.extend_from_slice(format!("parent {}\n", hex::encode(p)).as_bytes());
        }
        raw_commit.extend_from_slice(b"author J");
        raw_commit.push(0xfc);
        raw_commit.extend_from_slice(b"rgen <j@kernel.org> 1700000000 +0100\n");
        raw_commit.extend_from_slice(b"committer Linus <torvalds@kernel.org> 1700000001 -0800\n");
        raw_commit.extend_from_slice(b"encoding ISO-8859-1\n");
        raw_commit.extend_from_slice(
            b"mergetag object 01ee000000000000000000000000000000000000\n\
             \x20type commit\n\
             \x20tag v7.4-rc5\n\
             \x20\n\
             \x20Signed tag body\n",
        );
        raw_commit.extend_from_slice(
            b"gpgsig -----BEGIN PGP SIGNATURE-----\n\
             \x20\n\
             \x20sigdata\n\
             \x20-----END PGP SIGNATURE-----\n\nOctopus merge M",
        );
        raw_commit.push(0xfc);
        raw_commit.extend_from_slice(b"ller\n");
        let expected_commit_oid = git_hash_object(ProjectFormat::Sha1, "commit", &raw_commit);

        // Structured backwards-compatible commit (raw_git_commit unset).
        let structured_commit = ProtoCommit {
            commit_id: Vec::new(),
            change_id: vec![0x42u8; 16],
            parent_commit_ids: vec![root_commit_id_bytes(ProjectFormat::Sha1)],
            root_tree_id: vec![EMPTY_TREE_SHA1_BYTES.to_vec()],
            description: "structured commit\n".to_string(),
            author: Some(Signature {
                name: "Dev".to_string(),
                email: "dev@example.com".to_string(),
                timestamp: Some(Timestamp {
                    millis_since_epoch: 1_700_000_000_000,
                    tz_offset: 0,
                }),
            }),
            committer: Some(Signature {
                name: "Dev".to_string(),
                email: "dev@example.com".to_string(),
                timestamp: Some(Timestamp {
                    millis_since_epoch: 1_700_000_000_000,
                    tz_offset: 0,
                }),
            }),
            predecessors: Vec::new(),
            conflict_labels: Vec::new(),
            secure_sig: None,
        };

        // Structured backwards-compatible tree (raw_git_tree unset).
        let structured_tree_entries = vec![ProtoTreeEntry {
            name: "README".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(backend::File {
                    id: readme_oid.clone(),
                    executable: false,
                    copy_id: Vec::new(),
                })),
            }),
        }];

        let resp = svc
            .batch_write(authed_req(BatchWriteRequest {
                project_id: "linux".to_string(),
                repo_id: "linux-main".to_string(),
                items: vec![
                    BatchWriteItem {
                        item: Some(batch_write_item::Item::File(BatchWriteFileItem {
                            content: Some(batch_write_file_item::Content::RawContent(
                                readme_bytes.clone(),
                            )),
                            expected_id: Some(readme_oid.clone()),
                        })),
                    },
                    BatchWriteItem {
                        item: Some(batch_write_item::Item::Tree(BatchWriteTreeItem {
                            entries: Vec::new(),
                            expected_id: Some(expected_tree_oid.clone()),
                            raw_git_tree: Some(raw_tree),
                        })),
                    },
                    BatchWriteItem {
                        item: Some(batch_write_item::Item::Commit(BatchWriteCommitItem {
                            commit: None,
                            expected_id: Some(expected_commit_oid.clone()),
                            raw_git_commit: Some(raw_commit),
                        })),
                    },
                    BatchWriteItem {
                        item: Some(batch_write_item::Item::Tree(BatchWriteTreeItem {
                            entries: structured_tree_entries,
                            expected_id: None,
                            raw_git_tree: None,
                        })),
                    },
                    BatchWriteItem {
                        item: Some(batch_write_item::Item::Commit(BatchWriteCommitItem {
                            commit: Some(structured_commit),
                            expected_id: None,
                            raw_git_commit: None,
                        })),
                    },
                ],
            }))
            .await
            .expect("BatchWrite with verbatim raw_git_tree/raw_git_commit + structured items")
            .into_inner();

        assert_eq!(resp.results.len(), 5);
        assert_eq!(
            resp.results[1].result,
            Some(batch_write_result::Result::TreeId(
                expected_tree_oid.clone()
            ))
        );
        assert_eq!(
            resp.results[2].result,
            Some(batch_write_result::Result::CommitId(
                expected_commit_oid.clone()
            ))
        );

        // Verify raw Git tree persisted verbatim and reads back cleanly (160000 gitlink omitted
        // from proto TreeEntry list while regular/exec/symlink/tree entries remain sorted).
        let stored_tree = state
            .stores
            .objects
            .get_tree("linux", &expected_tree_oid)
            .await
            .unwrap()
            .expect("raw git tree persisted");
        let tree_names: Vec<&str> = stored_tree.iter().map(|e| e.name.as_str()).collect();
        assert_eq!(tree_names, vec!["README", "build.sh", "drivers", "link"]);

        // Verify stored CommitExtras from raw_git_commit preserves 66 parents, ISO-8859-1 text,
        // gpgsig, and deterministic SHA-256 change_id.
        let stored_extras = state
            .stores
            .objects
            .get_commit_extras("linux", &expected_commit_oid)
            .await
            .unwrap()
            .expect("raw git commit persisted");
        assert_eq!(
            stored_extras.change_id,
            derive_deterministic_change_id(&expected_commit_oid)
        );
        assert_eq!(stored_extras.commit_proto.parent_commit_ids.len(), 66);
        assert_eq!(
            stored_extras.commit_proto.root_tree_id,
            vec![expected_tree_oid.clone()]
        );
        assert_eq!(
            stored_extras.commit_proto.author.as_ref().unwrap().name,
            "J\u{00fc}rgen"
        );
        assert_eq!(
            stored_extras.commit_proto.description,
            "Octopus merge M\u{00fc}ller\n"
        );

        // Verify expected_id mismatch on raw_git_commit fails with InvalidArgument.
        let err = svc
            .batch_write(authed_req(BatchWriteRequest {
                project_id: "linux".to_string(),
                repo_id: "linux-main".to_string(),
                items: vec![BatchWriteItem {
                    item: Some(batch_write_item::Item::Commit(BatchWriteCommitItem {
                        commit: None,
                        expected_id: Some(vec![0x99u8; 20]),
                        raw_git_commit: Some(
                            b"tree 4b825dc642cb6eb9a060e54bf8d69288fbee4904\n\
                              author A <a@b> 0 +0000\n\
                              committer A <a@b> 0 +0000\n\nhi\n"
                                .to_vec(),
                        ),
                    })),
                }],
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }
}
