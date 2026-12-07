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

//! Git-to-JJ-Server import orchestration, commit-graph traversal, and batched
//! blob and symlink uploads alongside tree and commit uploads.
//!
//! # Authority and Crash-Safety Ordering
//! `GitImporter` preflights reachable refs and commits in post-order topological
//! order (rejecting cycles and invalid objects) before any write RPC. It uploads
//! blobs and symlinks first, writes directory trees bottom-up (`WriteTree`),
//! writes commits parents-before-children (`WriteCommit`), and delegates final
//! `View` and `Operation` publication to `publish_imported_refs`.
//!
//! # Cross-Process and RPC Boundaries
//! Small blobs (`<= 1 MiB`) batch via `WriteFiles` and larger blobs stream via
//! `WriteFileStream`; symlinks batch via `BatchWrite` under conservative count,
//! raw-byte, and encoded-byte caps, degrading to per-object RPCs when an older
//! server returns `UNIMPLEMENTED` or when `JJ_SERVER_BATCH_WRITES=0` disables
//! batching.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};

use bytes::Bytes;
use futures::StreamExt as _;
use jj_lib::backend::CommitId;
use jj_lib::git_backend::synthetic_change_id_from_git_commit_id;
use jj_lib::object_id::ObjectId as _;
use jj_server_common::backend::{
    BatchSymlinkItem, BatchWriteRequest, Commit, File, RegisterRepositoryRequest, TreeEntry,
    TreeValue, WriteCommitRequest, WriteFileChunk, WriteFileItem, WriteFileRequest,
    WriteFilesRequest, WriteSymlinkRequest, WriteTreeRequest, tree_value,
};
use jj_server_common::{
    EMPTY_TREE_ID_BYTES, FILE_STREAM_CHUNK_SIZE, MAX_BATCH_FILE_BYTES, MAX_BATCH_OBJECTS,
    MAX_WRITE_FILES_COUNT, ROOT_COMMIT_ID_BYTES, SYMLINK_ID_LENGTH,
};
use prost::Message as _;

use super::git_repo::{ReftableObjectsDir, resolve_dot_git_dir, verify_reftable_sha1};
use super::objects::{
    ParsedGitCommit, ParsedGitTree, parse_and_validate_git_tree,
    parse_and_validate_git_tree_entries, parse_git_commit,
};
use super::publish::{publish_imported_refs, resolve_single_op_head};
use super::refs::{DiscoveredRefs, discover_git_refs};
use super::{CONCURRENT_UPLOADS, GitImportOptions, GitImportReport, validate_optional_id};
use crate::util::{AuthBackendClient, connect_backend_client, connect_op_store_client};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// `Unpin + Send` stream adapter over a bounded `tokio::sync::mpsc::Receiver` so producer
/// backpressure pipelines cleanly into `StreamExt::buffer_unordered` without `Box::pin` or
/// `futures::stream::unfold` HRTB `Send` pitfalls.
struct ReceiverStream<T>(tokio::sync::mpsc::Receiver<T>);

impl<T> futures::Stream for ReceiverStream<T> {
    type Item = T;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}

/// Maximum single-blob size sent inline via `WriteFiles` (1 MiB). Larger blobs route to
/// `WriteFileStream` (with unary `WriteFile` fallback).
pub(super) const INLINE_BATCH_FILE_MAX_BYTES: usize =
    crate::write_batcher::INLINE_BATCH_FILE_MAX_BYTES;
/// Conservative combined raw payload cap per `WriteFiles` request (8 MiB, below the server's
/// 16 MiB `MAX_BATCH_FILE_BYTES` cap) so concurrent requests keep client RAM bounded.
pub(super) const IMPORT_WRITE_FILES_MAX_BYTES: usize = 8 * 1024 * 1024;
/// Conservative combined raw symlink target cap per `BatchWrite` request (8 MiB, below the
/// server's 16 MiB `MAX_BATCH_FILE_BYTES` cap).
pub(super) const IMPORT_BATCH_SYMLINK_MAX_BYTES: usize = 8 * 1024 * 1024;
/// Hard ceiling on a single encoded `WriteFilesRequest` or `BatchWriteRequest` (56 MiB, leaving
/// headroom under the 64 MiB gRPC message cap). Single objects above this use unary write RPCs.
pub(super) const MAX_BATCH_REQUEST_ENCODED_BYTES: usize = 56 * 1024 * 1024;
/// Bounded in-flight batched `WriteFiles` / `BatchWrite` RPCs so client RAM stays bounded.
const CONCURRENT_BATCH_UPLOADS: usize = 4;
/// Per-batch fallback concurrency so concurrent batch workers stay within `CONCURRENT_UPLOADS`.
const FALLBACK_PER_BATCH_CONCURRENCY: usize = CONCURRENT_UPLOADS / CONCURRENT_BATCH_UPLOADS;

pub struct GitImporter {
    opts: GitImportOptions,
}

impl GitImporter {
    pub fn new(opts: GitImportOptions) -> Self {
        Self { opts }
    }

    pub async fn run(&self) -> Result<GitImportReport, BoxError> {
        let batch_enabled = crate::write_batcher::is_batch_writes_enabled();
        self.run_with_batch_enabled(batch_enabled).await
    }

    pub(super) async fn run_with_batch_enabled(
        &self,
        batch_enabled: bool,
    ) -> Result<GitImportReport, BoxError> {
        let requested_repo_id = validate_optional_id(self.opts.repo_id.as_deref(), "--repo-id")?;
        let requested_project_id =
            validate_optional_id(self.opts.project_id.as_deref(), "--project-id")?;

        let dot_git = resolve_dot_git_dir(&self.opts.git_dir);
        let reftable_objects = ReftableObjectsDir::create_if_reftable(&dot_git)?;
        if reftable_objects.is_some() {
            verify_reftable_sha1(&dot_git, &self.opts.git_dir).await?;
        }
        let open_dir = reftable_objects
            .as_ref()
            .map_or(dot_git.as_path(), |dir| dir.path.as_path());

        let open_opts = gix::open::Options::isolated();
        let thread_safe_repo = gix::ThreadSafeRepository::open_opts(open_dir, open_opts.clone())
            .or_else(|_| gix::ThreadSafeRepository::open_opts(&self.opts.git_dir, open_opts))
            .map_err(|e| {
                format!(
                    "Failed to open Git repository at {}: {e}",
                    self.opts.git_dir.display()
                )
            })?;
        let object_hash = thread_safe_repo.to_thread_local().object_hash();
        if object_hash != gix::hash::Kind::Sha1 {
            return Err(format!(
                "Unsupported Git object hash algorithm {object_hash:?} at {}: JJ Server supports SHA-1 Git repositories only",
                self.opts.git_dir.display()
            )
            .into());
        }

        // Collect and validate the full Git graph (refs, commit metadata/signatures, conflict
        // headers, trees, modes, object kinds, strict UTF-8 filenames, symlinks) before issuing
        // any write RPCs.
        let collected = collect_git_graph(
            &thread_safe_repo,
            &dot_git,
            &self.opts.git_dir,
            reftable_objects.is_some(),
        )
        .await?;

        let mut backend_client = connect_backend_client(self.opts.server_url.clone()).await?;
        let mut op_client = connect_op_store_client(self.opts.server_url.clone()).await?;

        let should_register = self.opts.create_repo || requested_repo_id.is_none();
        let (repo_id, project_id) = if should_register {
            let effective_repo_id =
                requested_repo_id.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
            let effective_project_id =
                requested_project_id.unwrap_or_else(|| effective_repo_id.clone());
            let res = backend_client
                .register_repository(RegisterRepositoryRequest {
                    project_id: effective_project_id,
                    repo_id: Some(effective_repo_id),
                    name: None,
                    hash_algorithm: jj_server_common::backend::HashAlgorithm::Sha1 as i32,
                })
                .await?
                .into_inner();
            (res.repo_id, res.project_id)
        } else {
            let existing_repo =
                requested_repo_id.expect("repo_id must be present when create_repo is false");
            if let Err(e) = resolve_single_op_head(&mut op_client, &existing_repo).await {
                if e.downcast_ref::<tonic::Status>()
                    .is_some_and(|s| s.code() == tonic::Code::NotFound)
                {
                    return Err(format!(
                        "Target repository '{existing_repo}' is not registered on {} (pass --create to register it): {e}",
                        self.opts.server_url
                    )
                    .into());
                }
                return Err(format!(
                    "Failed to resolve target repository '{existing_repo}' on {}: {e}",
                    self.opts.server_url
                )
                .into());
            }
            // `BackendService` has no read-only `GetRepository` RPC yet, so verify an explicit
            // `--project-id` binding through the idempotent `RegisterRepository` check; when
            // omitted, pass `repo_id` and let the server resolve its bound project namespace.
            let proj = if let Some(proj) = requested_project_id {
                backend_client
                    .register_repository(RegisterRepositoryRequest {
                        project_id: proj,
                        repo_id: Some(existing_repo.clone()),
                        name: None,
                        hash_algorithm: jj_server_common::backend::HashAlgorithm::Sha1 as i32,
                    })
                    .await
                    .map_err(|e| {
                        format!(
                            "Failed to verify project binding for repository '{existing_repo}': {e}"
                        )
                    })?
                    .into_inner()
                    .project_id
            } else {
                existing_repo.clone()
            };
            (existing_repo, proj)
        };

        // Upload blobs and symlinks before trees and commits so referenced objects exist before
        // publication.
        let write_files_supported = Arc::new(AtomicBool::new(batch_enabled));
        let batch_write_supported = Arc::new(AtomicBool::new(batch_enabled));
        let prefer_unary_write_file = Arc::new(AtomicBool::new(false));

        let blobs_imported = collected.blob_oids.len();
        upload_blobs(
            &thread_safe_repo,
            &backend_client,
            &project_id,
            collected.blob_oids,
            &write_files_supported,
            &prefer_unary_write_file,
        )
        .await?;

        let symlinks_imported = collected.symlinks.len();
        upload_symlinks_batched(
            &backend_client,
            &project_id,
            collected.symlinks,
            &batch_write_supported,
        )
        .await?;

        let mut tree_cache: HashSet<gix::hash::ObjectId> = HashSet::new();
        for commit_oid in &collected.topo_commits {
            import_single_commit(
                &thread_safe_repo,
                *commit_oid,
                &mut backend_client,
                &project_id,
                &mut tree_cache,
            )
            .await?;
        }

        let bookmarks_imported = if collected.topo_commits.is_empty()
            && collected.head_commit_ids.is_empty()
            && collected.local_branches.is_empty()
            && collected.remote_branches.is_empty()
        {
            0
        } else {
            publish_imported_refs(
                &mut op_client,
                Some((&mut backend_client, &project_id)),
                &repo_id,
                &collected.head_commit_ids,
                &collected.ancestor_commit_ids,
                &collected.commit_parents,
                &collected.local_branches,
                &collected.remote_branches,
            )
            .await?
        };

        Ok(GitImportReport {
            repo_id,
            project_id,
            commits_imported: collected.topo_commits.len(),
            trees_imported: tree_cache.len(),
            blobs_imported,
            symlinks_imported,
            bookmarks_imported,
            skipped_non_utf8_refs: collected.skipped_non_utf8_refs,
        })
    }
}

pub(super) struct CollectedGitGraph {
    pub(super) head_commit_ids: Vec<Vec<u8>>,
    pub(super) ancestor_commit_ids: HashSet<Vec<u8>>,
    pub(super) commit_parents: HashMap<Vec<u8>, Vec<Vec<u8>>>,
    pub(super) local_branches: BTreeMap<String, Vec<u8>>,
    pub(super) remote_branches: BTreeMap<String, Vec<u8>>,
    pub(super) skipped_non_utf8_refs: usize,
    pub(super) topo_commits: Vec<gix::hash::ObjectId>,
    pub(super) blob_oids: Vec<gix::hash::ObjectId>,
    pub(super) symlinks: Vec<(gix::hash::ObjectId, String)>,
}

pub(super) async fn collect_git_graph(
    thread_safe_repo: &gix::ThreadSafeRepository,
    dot_git: &Path,
    work_dir: &Path,
    is_reftable: bool,
) -> Result<CollectedGitGraph, Box<dyn std::error::Error + Send + Sync>> {
    let DiscoveredRefs {
        heads: head_commit_ids,
        local_branches,
        remote_branches,
        skipped_non_utf8_refs,
    } = discover_git_refs(thread_safe_repo, dot_git, work_dir, is_reftable).await?;
    let repo = thread_safe_repo.to_thread_local();

    // Post-order DFS so every parent strictly precedes all of its descendants, even on diamond
    // DAGs. Every parent seen here is a strict ancestor of at least one discovered head.
    let mut topo_commits = Vec::new();
    let mut visit_state: HashMap<gix::hash::ObjectId, u8> = HashMap::new();
    let mut non_head_commits: HashSet<gix::hash::ObjectId> = HashSet::new();
    let mut commit_parents: HashMap<Vec<u8>, Vec<Vec<u8>>> = HashMap::new();
    for head in &head_commit_ids {
        let head_oid = gix::hash::ObjectId::try_from(head.as_slice())?;
        let mut stack = vec![(head_oid, false)];
        while let Some((oid, expanded)) = stack.pop() {
            if expanded {
                if visit_state.get(&oid) != Some(&2) {
                    visit_state.insert(oid, 2);
                    topo_commits.push(oid);
                }
                continue;
            }
            match visit_state.get(&oid) {
                Some(&2) => continue,
                Some(&1) => {
                    return Err(
                        format!("Cycle detected in Git commit graph at commit {oid}").into(),
                    );
                }
                _ => {}
            }
            visit_state.insert(oid, 1);
            let obj = repo.find_object(oid)?;
            let commit_ref = obj
                .try_to_commit_ref()
                .map_err(|e| format!("Failed to decode Git commit {oid}: {e}"))?;
            stack.push((oid, true));
            let parents: Vec<gix::hash::ObjectId> = commit_ref.parents().collect();
            let parent_bytes: Vec<Vec<u8>> = if parents.is_empty() {
                vec![ROOT_COMMIT_ID_BYTES.to_vec()]
            } else {
                parents.iter().map(|p| p.as_bytes().to_vec()).collect()
            };
            commit_parents.insert(oid.as_bytes().to_vec(), parent_bytes);
            for p in parents.into_iter().rev() {
                non_head_commits.insert(p);
                match visit_state.get(&p) {
                    Some(&2) => {}
                    Some(&1) => {
                        return Err(
                            format!("Cycle detected in Git commit graph at commit {p}").into()
                        );
                    }
                    _ => stack.push((p, false)),
                }
            }
        }
    }

    // Preserve jj_lib's minimal-heads View invariant by pruning ancestors of other discovered heads.
    let head_commit_ids: Vec<Vec<u8>> = head_commit_ids
        .into_iter()
        .filter(|head| {
            gix::hash::ObjectId::try_from(head.as_slice())
                .is_ok_and(|oid| !non_head_commits.contains(&oid))
        })
        .collect();
    let ancestor_commit_ids: HashSet<Vec<u8>> = non_head_commits
        .into_iter()
        .map(|oid| oid.as_bytes().to_vec())
        .collect();

    let mut seen_blobs = HashSet::new();
    let mut seen_symlinks = HashSet::new();
    let mut tree_state: HashMap<gix::hash::ObjectId, u8> = HashMap::new();
    let mut blob_oids = Vec::new();
    let mut symlinks = Vec::new();

    for commit_oid in &topo_commits {
        let parsed = parse_git_commit(&repo, *commit_oid)?;
        let mut tree_stack: Vec<(gix::hash::ObjectId, Option<gix::hash::ObjectId>)> =
            vec![(parsed.tree_oid, None)];
        tree_stack.extend(parsed.extra_tree_ids.into_iter().map(|oid| (oid, None)));
        while let Some((tree_oid, post_order_digest)) = tree_stack.pop() {
            if let Some(computed_oid) = post_order_digest {
                if computed_oid != tree_oid {
                    return Err(format!(
                        "Git tree SHA-1 mismatch for {tree_oid}: raw tree bytes hashed to {computed_oid}"
                    )
                    .into());
                }
                tree_state.insert(tree_oid, 2);
                continue;
            }
            if tree_oid.as_bytes() == EMPTY_TREE_ID_BYTES {
                continue;
            }
            match tree_state.get(&tree_oid) {
                Some(&2) => continue,
                Some(&1) => {
                    return Err(
                        format!("Cycle detected in Git tree graph at tree {tree_oid}").into(),
                    );
                }
                _ => {}
            }
            tree_state.insert(tree_oid, 1);
            let tree_obj = repo.find_object(tree_oid)?;
            if tree_obj.kind != gix::object::Kind::Tree {
                return Err(format!(
                    "Expected Git tree for {tree_oid}, found {:?}",
                    tree_obj.kind
                )
                .into());
            }
            let computed_oid = gix::objs::compute_hash(
                gix::hash::Kind::Sha1,
                gix::objs::Kind::Tree,
                &tree_obj.data,
            )
            .map_err(|e| format!("Failed to hash Git tree {tree_oid}: {e}"))?;
            tree_stack.push((tree_oid, Some(computed_oid)));
            let parsed_entries = parse_and_validate_git_tree_entries(tree_oid, &tree_obj.data)?;
            for entry in parsed_entries {
                let entry_oid = entry.oid;
                match entry.kind {
                    jj_server_common::ParsedGitTreeMode::Tree => {
                        tree_stack.push((entry_oid, None));
                    }
                    jj_server_common::ParsedGitTreeMode::Symlink => {
                        if seen_symlinks.insert(entry_oid) {
                            let link_obj = repo.find_object(entry_oid)?;
                            if link_obj.kind != gix::object::Kind::Blob {
                                return Err(format!(
                                    "Expected Git blob for symlink {entry_oid}, found {:?}",
                                    link_obj.kind
                                )
                                .into());
                            }
                            let target = std::str::from_utf8(&link_obj.data)
                                .map_err(|e| format!("Non-UTF8 Git symlink {entry_oid}: {e}"))?;
                            if target.as_bytes().contains(&0) {
                                return Err(format!(
                                    "Git symlink {entry_oid} target must not contain NUL bytes"
                                )
                                .into());
                            }
                            symlinks.push((entry_oid, target.to_string()));
                        }
                    }
                    jj_server_common::ParsedGitTreeMode::File { .. } => {
                        if seen_blobs.insert(entry_oid) {
                            let header = repo.find_header(entry_oid)?;
                            if header.kind() != gix::object::Kind::Blob {
                                return Err(format!(
                                    "Expected Git blob for {entry_oid}, found {:?}",
                                    header.kind()
                                )
                                .into());
                            }
                            blob_oids.push(entry_oid);
                        }
                    }
                    jj_server_common::ParsedGitTreeMode::GitSubmodule => {}
                }
            }
        }
    }

    Ok(CollectedGitGraph {
        head_commit_ids,
        ancestor_commit_ids,
        commit_parents,
        local_branches,
        remote_branches,
        skipped_non_utf8_refs,
        topo_commits,
        blob_oids,
        symlinks,
    })
}

fn batch_write_base_encoded_len(project_id: &str) -> usize {
    BatchWriteRequest {
        project_id: project_id.to_string(),
        ..Default::default()
    }
    .encoded_len()
}

fn symlink_item_field_encoded_len(target: &str) -> usize {
    let target_field = if target.is_empty() {
        0
    } else {
        1usize
            .saturating_add(prost::length_delimiter_len(target.len()))
            .saturating_add(target.len())
    };
    let id_field = 1usize
        .saturating_add(prost::length_delimiter_len(SYMLINK_ID_LENGTH))
        .saturating_add(SYMLINK_ID_LENGTH);
    let inner = target_field.saturating_add(id_field);
    1usize
        .saturating_add(prost::length_delimiter_len(inner))
        .saturating_add(inner)
}

pub(super) fn verify_oid_list(
    rpc_name: &str,
    field_name: &str,
    returned: &[Vec<u8>],
    expected: &[gix::hash::ObjectId],
) -> Result<(), BoxError> {
    if returned.len() != expected.len() {
        return Err(format!(
            "{rpc_name} returned {} {field_name} for {} items",
            returned.len(),
            expected.len()
        )
        .into());
    }
    for (idx, (got, exp)) in returned.iter().zip(expected.iter()).enumerate() {
        if got.as_slice() != exp.as_bytes() {
            return Err(format!(
                "{rpc_name} {field_name}[{idx}] SHA-1 mismatch: expected {exp}, server returned {}",
                hex::encode(got)
            )
            .into());
        }
    }
    Ok(())
}

pub(super) struct BlobBatchPacker {
    max_files: usize,
    max_raw_bytes: usize,
    cur: Vec<gix::hash::ObjectId>,
    cur_bytes: usize,
}

impl BlobBatchPacker {
    pub(super) fn new(max_files: usize, max_raw_bytes: usize) -> Self {
        Self {
            max_files: max_files.max(1),
            max_raw_bytes,
            cur: Vec::new(),
            cur_bytes: 0,
        }
    }

    pub(super) fn push(
        &mut self,
        oid: gix::hash::ObjectId,
        size_bytes: usize,
    ) -> [Option<Vec<gix::hash::ObjectId>>; 2] {
        let prior = if !self.cur.is_empty()
            && (self.cur.len() >= self.max_files
                || self.cur_bytes.saturating_add(size_bytes) > self.max_raw_bytes)
        {
            self.finish()
        } else {
            None
        };
        self.cur_bytes = self.cur_bytes.saturating_add(size_bytes);
        self.cur.push(oid);
        let full = if self.cur.len() >= self.max_files || self.cur_bytes > self.max_raw_bytes {
            self.finish()
        } else {
            None
        };
        [prior, full]
    }

    pub(super) fn finish(&mut self) -> Option<Vec<gix::hash::ObjectId>> {
        if self.cur.is_empty() {
            return None;
        }
        self.cur_bytes = 0;
        Some(std::mem::take(&mut self.cur))
    }
}

#[derive(Debug)]
pub(super) struct SymlinkBatch {
    pub(super) entries: Vec<(gix::hash::ObjectId, String)>,
    pub(super) raw_bytes: usize,
    #[cfg(test)]
    pub(super) encoded_bytes: usize,
    pub(super) force_unary: bool,
}

pub(super) struct SymlinkBatchPacker {
    base_encoded_bytes: usize,
    max_symlinks: usize,
    max_raw_bytes: usize,
    server_max_raw_bytes: usize,
    max_request_encoded_bytes: usize,
    cur_entries: Vec<(gix::hash::ObjectId, String)>,
    cur_raw_bytes: usize,
    cur_encoded_bytes: usize,
}

impl SymlinkBatchPacker {
    pub(super) fn new(
        project_id: &str,
        max_symlinks: usize,
        max_raw_bytes: usize,
        server_max_raw_bytes: usize,
        max_request_encoded_bytes: usize,
    ) -> Self {
        let base_encoded_bytes = batch_write_base_encoded_len(project_id);
        Self {
            base_encoded_bytes,
            max_symlinks: max_symlinks.max(1),
            max_raw_bytes,
            server_max_raw_bytes,
            max_request_encoded_bytes,
            cur_entries: Vec::new(),
            cur_raw_bytes: 0,
            cur_encoded_bytes: base_encoded_bytes,
        }
    }

    pub(super) fn push(
        &mut self,
        oid: gix::hash::ObjectId,
        target: String,
    ) -> [Option<SymlinkBatch>; 2] {
        let raw_len = target.len();
        let item_bytes = symlink_item_field_encoded_len(&target);
        let single_encoded_bytes = self.base_encoded_bytes.saturating_add(item_bytes);
        let is_oversized_single =
            raw_len > self.max_raw_bytes || single_encoded_bytes > self.max_request_encoded_bytes;

        if is_oversized_single {
            let prior = self.finish();
            let single = SymlinkBatch {
                entries: vec![(oid, target)],
                raw_bytes: raw_len,
                #[cfg(test)]
                encoded_bytes: single_encoded_bytes,
                force_unary: raw_len > self.server_max_raw_bytes
                    || single_encoded_bytes > self.max_request_encoded_bytes,
            };
            return [prior, Some(single)];
        }

        let prior = if !self.cur_entries.is_empty()
            && (self.cur_entries.len() >= self.max_symlinks
                || self.cur_raw_bytes.saturating_add(raw_len) > self.max_raw_bytes
                || self.cur_encoded_bytes.saturating_add(item_bytes)
                    > self.max_request_encoded_bytes)
        {
            self.finish()
        } else {
            None
        };

        self.cur_entries.push((oid, target));
        self.cur_raw_bytes = self.cur_raw_bytes.saturating_add(raw_len);
        self.cur_encoded_bytes = self.cur_encoded_bytes.saturating_add(item_bytes);

        let full = if self.cur_entries.len() >= self.max_symlinks {
            self.finish()
        } else {
            None
        };
        [prior, full]
    }

    pub(super) fn finish(&mut self) -> Option<SymlinkBatch> {
        if self.cur_entries.is_empty() {
            return None;
        }
        let entries = std::mem::take(&mut self.cur_entries);
        let raw_bytes = self.cur_raw_bytes;
        let encoded_bytes = self.cur_encoded_bytes;
        self.cur_raw_bytes = 0;
        self.cur_encoded_bytes = self.base_encoded_bytes;
        Some(SymlinkBatch {
            entries,
            raw_bytes,
            #[cfg(test)]
            encoded_bytes,
            force_unary: raw_bytes > self.server_max_raw_bytes
                || encoded_bytes > self.max_request_encoded_bytes,
        })
    }
}

async fn upload_blobs(
    thread_safe_repo: &gix::ThreadSafeRepository,
    backend_client: &AuthBackendClient,
    project_id: &str,
    blob_oids: Vec<gix::hash::ObjectId>,
    write_files_supported: &Arc<AtomicBool>,
    prefer_unary_write_file: &Arc<AtomicBool>,
) -> Result<(), BoxError> {
    if blob_oids.is_empty() {
        return Ok(());
    }
    if !write_files_supported.load(AtomicOrdering::Relaxed) {
        return upload_blobs_streaming(
            thread_safe_repo.clone(),
            backend_client.clone(),
            project_id.to_string(),
            blob_oids,
            Arc::clone(prefer_unary_write_file),
            CONCURRENT_UPLOADS,
        )
        .await;
    }

    let (tx, rx) = tokio::sync::mpsc::channel::<Vec<gix::hash::ObjectId>>(CONCURRENT_BATCH_UPLOADS);
    let ts_repo_producer = thread_safe_repo.clone();
    let producer_handle =
        tokio::task::spawn_blocking(move || -> Result<Vec<gix::hash::ObjectId>, BoxError> {
            let repo = ts_repo_producer.to_thread_local();
            let mut packer =
                BlobBatchPacker::new(MAX_WRITE_FILES_COUNT, IMPORT_WRITE_FILES_MAX_BYTES);
            let mut large_oids = Vec::new();
            for oid in blob_oids {
                if tx.is_closed() {
                    return Ok(Vec::new());
                }
                let header = repo.find_header(oid)?;
                if header.kind() != gix::object::Kind::Blob {
                    return Err(
                        format!("Expected Git blob for {oid}, found {:?}", header.kind()).into(),
                    );
                }
                let size = header.size();
                if size > INLINE_BATCH_FILE_MAX_BYTES as u64 {
                    large_oids.push(oid);
                    continue;
                }
                for batch in packer.push(oid, size as usize).into_iter().flatten() {
                    if tx.blocking_send(batch).is_err() {
                        return Ok(Vec::new());
                    }
                }
            }
            if let Some(batch) = packer.finish() {
                let _ = tx.blocking_send(batch);
            }
            Ok(large_oids)
        });

    let stream_client = backend_client.clone();
    let stream_project_id = project_id.to_string();
    let stream_repo = thread_safe_repo.clone();
    let stream_write_files_supported = Arc::clone(write_files_supported);
    let stream_prefer_unary = Arc::clone(prefer_unary_write_file);
    let mut stream = ReceiverStream(rx)
        .map(move |batch_oids| {
            let mut client = stream_client.clone();
            let p_id = stream_project_id.clone();
            let ts_repo = stream_repo.clone();
            let write_files_supported = Arc::clone(&stream_write_files_supported);
            let prefer_unary = Arc::clone(&stream_prefer_unary);
            async move {
                if !write_files_supported.load(AtomicOrdering::Relaxed) {
                    return upload_blobs_streaming(
                        ts_repo,
                        client,
                        p_id,
                        batch_oids,
                        prefer_unary,
                        FALLBACK_PER_BATCH_CONCURRENCY,
                    )
                    .await;
                }
                let read_oids = batch_oids.clone();
                let read_repo = ts_repo.clone();
                let (items, total_bytes) = tokio::task::spawn_blocking(
                    move || -> Result<(Vec<WriteFileItem>, usize), BoxError> {
                        let repo = read_repo.to_thread_local();
                        let mut items = Vec::with_capacity(read_oids.len());
                        let mut total_bytes = 0usize;
                        for oid in read_oids {
                            let obj = repo.find_object(oid)?;
                            if obj.kind != gix::object::Kind::Blob {
                                return Err(format!(
                                    "Expected Git blob for {oid}, found {:?}",
                                    obj.kind
                                )
                                .into());
                            }
                            let data = obj.detach().data;
                            total_bytes = total_bytes.saturating_add(data.len());
                            items.push(WriteFileItem {
                                content: data,
                                path: String::new(),
                                expected_file_id: Some(oid.as_bytes().to_vec()),
                            });
                        }
                        Ok((items, total_bytes))
                    },
                )
                .await
                .map_err(|e| format!("Failed to join Git blob batch reader task: {e}"))??;

                let req = WriteFilesRequest {
                    project_id: p_id.clone(),
                    files: items,
                };
                if total_bytes > MAX_BATCH_FILE_BYTES
                    || req.encoded_len() > MAX_BATCH_REQUEST_ENCODED_BYTES
                {
                    drop(req);
                    return upload_blobs_streaming(
                        ts_repo,
                        client,
                        p_id,
                        batch_oids,
                        prefer_unary,
                        FALLBACK_PER_BATCH_CONCURRENCY,
                    )
                    .await;
                }
                match client.write_files(req).await {
                    Ok(resp) => {
                        verify_oid_list(
                            "WriteFiles",
                            "file_ids",
                            &resp.into_inner().file_ids,
                            &batch_oids,
                        )?;
                        Ok(())
                    }
                    Err(status) if status.code() == tonic::Code::Unimplemented => {
                        tracing::debug!(
                            "server returned UNIMPLEMENTED for WriteFiles; falling back to per-blob streaming"
                        );
                        write_files_supported.store(false, AtomicOrdering::Relaxed);
                        upload_blobs_streaming(
                            ts_repo,
                            client,
                            p_id,
                            batch_oids,
                            prefer_unary,
                            FALLBACK_PER_BATCH_CONCURRENCY,
                        )
                        .await
                    }
                    Err(status) => Err(status.into()),
                }
            }
        })
        .buffer_unordered(CONCURRENT_BATCH_UPLOADS);

    let mut first_err: Option<BoxError> = None;
    while let Some(res) = stream.next().await {
        if let Err(err) = res {
            first_err = Some(err);
            break;
        }
    }
    drop(stream);
    let producer_res = producer_handle.await;
    if let Some(err) = first_err {
        return Err(err);
    }
    let large_oids =
        producer_res.map_err(|e| format!("Failed to join Git blob header scanner task: {e}"))??;

    if !large_oids.is_empty() {
        upload_blobs_streaming(
            thread_safe_repo.clone(),
            backend_client.clone(),
            project_id.to_string(),
            large_oids,
            Arc::clone(prefer_unary_write_file),
            CONCURRENT_UPLOADS,
        )
        .await?;
    }
    Ok(())
}

async fn upload_blobs_streaming(
    thread_safe_repo: gix::ThreadSafeRepository,
    backend_client: AuthBackendClient,
    project_id: String,
    blob_oids: Vec<gix::hash::ObjectId>,
    prefer_unary: Arc<AtomicBool>,
    concurrency: usize,
) -> Result<(), BoxError> {
    let mut stream = futures::stream::iter(blob_oids.into_iter().map(move |oid| {
        let mut client = backend_client.clone();
        let p_id = project_id.clone();
        let ts_repo = thread_safe_repo.clone();
        let prefer_unary = Arc::clone(&prefer_unary);
        async move {
            let data = tokio::task::spawn_blocking(move || -> Result<Bytes, BoxError> {
                let repo = ts_repo.to_thread_local();
                let obj = repo.find_object(oid)?;
                if obj.kind != gix::object::Kind::Blob {
                    return Err(format!("Expected Git blob for {oid}, found {:?}", obj.kind).into());
                }
                Ok(Bytes::from(obj.detach().data))
            })
            .await
            .map_err(|e| format!("Failed to join Git blob reader task for {oid}: {e}"))??;
            let res = if prefer_unary.load(AtomicOrdering::Relaxed) {
                client
                    .write_file(WriteFileRequest {
                        project_id: p_id,
                        content: data.into(),
                        path: String::new(),
                    })
                    .await?
                    .into_inner()
            } else {
                let total_len = data.len();
                let chunk_count = if total_len == 0 {
                    1
                } else {
                    total_len.div_ceil(FILE_STREAM_CHUNK_SIZE)
                };
                let stream_data = data.clone();
                let stream_project_id = p_id.clone();
                let expected_oid = oid.as_bytes().to_vec();
                let frames = futures::stream::iter(0..chunk_count).map(move |idx| {
                    let start = idx * FILE_STREAM_CHUNK_SIZE;
                    let end = (start + FILE_STREAM_CHUNK_SIZE).min(total_len);
                    WriteFileChunk {
                        project_id: if idx == 0 {
                            stream_project_id.clone()
                        } else {
                            String::new()
                        },
                        chunk: stream_data.slice(start..end).to_vec(),
                        total_size: (idx == 0).then_some(total_len as u64),
                        expected_file_id: (idx == 0).then(|| expected_oid.clone()),
                        path: String::new(),
                    }
                });
                match client.write_file_stream(frames).await {
                    Ok(r) => r.into_inner(),
                    Err(status) if status.code() == tonic::Code::Unimplemented => {
                        prefer_unary.store(true, AtomicOrdering::Relaxed);
                        client
                            .write_file(WriteFileRequest {
                                project_id: p_id,
                                content: data.into(),
                                path: String::new(),
                            })
                            .await?
                            .into_inner()
                    }
                    Err(status) => return Err(status.into()),
                }
            };
            if res.file_id.as_slice() != oid.as_bytes() {
                return Err::<(), BoxError>(
                    format!(
                        "Git blob SHA-1 mismatch: expected {oid}, server computed {}",
                        hex::encode(&res.file_id)
                    )
                    .into(),
                );
            }
            Ok(())
        }
    }))
    .buffer_unordered(concurrency.max(1));

    while let Some(res) = stream.next().await {
        res?;
    }
    Ok(())
}

async fn upload_symlinks_batched(
    backend_client: &AuthBackendClient,
    project_id: &str,
    symlinks: Vec<(gix::hash::ObjectId, String)>,
    batch_write_supported: &Arc<AtomicBool>,
) -> Result<(), BoxError> {
    if symlinks.is_empty() {
        return Ok(());
    }
    if !batch_write_supported.load(AtomicOrdering::Relaxed) {
        return upload_symlinks(
            backend_client.clone(),
            project_id.to_string(),
            symlinks,
            CONCURRENT_UPLOADS,
        )
        .await;
    }

    let mut packer = SymlinkBatchPacker::new(
        project_id,
        MAX_BATCH_OBJECTS,
        IMPORT_BATCH_SYMLINK_MAX_BYTES,
        MAX_BATCH_FILE_BYTES,
        MAX_BATCH_REQUEST_ENCODED_BYTES,
    );
    let mut batches = Vec::new();
    for (oid, target) in symlinks {
        batches.extend(packer.push(oid, target).into_iter().flatten());
    }
    if let Some(last) = packer.finish() {
        batches.push(last);
    }

    let stream_client = backend_client.clone();
    let stream_project_id = project_id.to_string();
    let stream_batch_write_supported = Arc::clone(batch_write_supported);
    let mut stream = futures::stream::iter(batches.into_iter().map(move |batch| {
        let mut client = stream_client.clone();
        let p_id = stream_project_id.clone();
        let batch_write_supported = Arc::clone(&stream_batch_write_supported);
        async move {
            if batch.force_unary || !batch_write_supported.load(AtomicOrdering::Relaxed) {
                return upload_symlinks(
                    client,
                    p_id,
                    batch.entries,
                    FALLBACK_PER_BATCH_CONCURRENCY,
                )
                .await;
            }
            let expected_oids: Vec<gix::hash::ObjectId> =
                batch.entries.iter().map(|(oid, _)| *oid).collect();
            let items: Vec<BatchSymlinkItem> = batch
                .entries
                .iter()
                .map(|(oid, target)| BatchSymlinkItem {
                    target: target.clone(),
                    path: String::new(),
                    expected_symlink_id: Some(oid.as_bytes().to_vec()),
                })
                .collect();
            let req = BatchWriteRequest {
                project_id: p_id.clone(),
                symlinks: items,
                ..Default::default()
            };
            if batch.raw_bytes > MAX_BATCH_FILE_BYTES
                || req.encoded_len() > MAX_BATCH_REQUEST_ENCODED_BYTES
            {
                drop(req);
                return upload_symlinks(
                    client,
                    p_id,
                    batch.entries,
                    FALLBACK_PER_BATCH_CONCURRENCY,
                )
                .await;
            }
            match client.batch_write(req).await {
                Ok(resp) => {
                    verify_oid_list(
                        "BatchWrite",
                        "symlink_ids",
                        &resp.into_inner().symlink_ids,
                        &expected_oids,
                    )?;
                    Ok(())
                }
                Err(status) if status.code() == tonic::Code::Unimplemented => {
                    tracing::debug!(
                        "server returned UNIMPLEMENTED for BatchWrite (symlinks); falling back to WriteSymlink"
                    );
                    batch_write_supported.store(false, AtomicOrdering::Relaxed);
                    upload_symlinks(
                        client,
                        p_id,
                        batch.entries,
                        FALLBACK_PER_BATCH_CONCURRENCY,
                    )
                    .await
                }
                Err(status) => Err(status.into()),
            }
        }
    }))
    .buffer_unordered(CONCURRENT_BATCH_UPLOADS);

    while let Some(res) = stream.next().await {
        res?;
    }
    Ok(())
}

async fn upload_symlinks(
    backend_client: AuthBackendClient,
    project_id: String,
    symlinks: Vec<(gix::hash::ObjectId, String)>,
    concurrency: usize,
) -> Result<(), BoxError> {
    let mut stream = futures::stream::iter(symlinks.into_iter().map(move |(oid, target)| {
        let mut client = backend_client.clone();
        let p_id = project_id.clone();
        async move {
            let res = client
                .write_symlink(WriteSymlinkRequest {
                    project_id: p_id,
                    target,
                    path: String::new(),
                })
                .await?
                .into_inner();
            if res.symlink_id.as_slice() != oid.as_bytes() {
                return Err::<(), BoxError>(
                    format!(
                        "Git symlink SHA-1 mismatch: expected {oid}, server computed {}",
                        hex::encode(&res.symlink_id)
                    )
                    .into(),
                );
            }
            Ok(())
        }
    }))
    .buffer_unordered(concurrency.max(1));

    while let Some(res) = stream.next().await {
        res?;
    }
    Ok(())
}

pub(super) async fn import_tree_recursive(
    thread_safe_repo: &gix::ThreadSafeRepository,
    tree_oid: gix::hash::ObjectId,
    backend_client: &mut AuthBackendClient,
    project_id: &str,
    tree_cache: &mut HashSet<gix::hash::ObjectId>,
    in_progress: &mut HashSet<gix::hash::ObjectId>,
) -> Result<Vec<u8>, Box<dyn std::error::Error + Send + Sync>> {
    if tree_oid.as_bytes() == EMPTY_TREE_ID_BYTES {
        return Ok(EMPTY_TREE_ID_BYTES.to_vec());
    }
    if tree_cache.contains(&tree_oid) {
        return Ok(tree_oid.as_bytes().to_vec());
    }
    if !in_progress.insert(tree_oid) {
        return Err(format!("Cycle detected in Git tree graph at tree {tree_oid}").into());
    }
    let result = import_tree_recursive_inner(
        thread_safe_repo,
        tree_oid,
        backend_client,
        project_id,
        tree_cache,
        in_progress,
    )
    .await;
    in_progress.remove(&tree_oid);
    result
}

async fn import_tree_recursive_inner(
    thread_safe_repo: &gix::ThreadSafeRepository,
    tree_oid: gix::hash::ObjectId,
    backend_client: &mut AuthBackendClient,
    project_id: &str,
    tree_cache: &mut HashSet<gix::hash::ObjectId>,
    in_progress: &mut HashSet<gix::hash::ObjectId>,
) -> Result<Vec<u8>, Box<dyn std::error::Error + Send + Sync>> {
    let ParsedGitTree {
        entries: raw_entries,
        needs_raw_order,
    } = {
        let repo = thread_safe_repo.to_thread_local();
        let tree_obj = repo.find_object(tree_oid)?;
        if tree_obj.kind != gix::object::Kind::Tree {
            return Err(format!(
                "Expected Git tree for {tree_oid}, found {:?}",
                tree_obj.kind
            )
            .into());
        }
        parse_and_validate_git_tree(tree_oid, &tree_obj.data)?
    };

    let mut proto_entries = Vec::with_capacity(raw_entries.len());
    for (idx, entry) in raw_entries.into_iter().enumerate() {
        let val = match entry.kind {
            jj_server_common::ParsedGitTreeMode::Tree => {
                let child_bytes = Box::pin(import_tree_recursive(
                    thread_safe_repo,
                    entry.oid,
                    backend_client,
                    project_id,
                    tree_cache,
                    in_progress,
                ))
                .await?;
                tree_value::Value::TreeId(child_bytes)
            }
            jj_server_common::ParsedGitTreeMode::Symlink => {
                tree_value::Value::SymlinkId(entry.oid.as_bytes().to_vec())
            }
            jj_server_common::ParsedGitTreeMode::GitSubmodule => {
                tree_value::Value::GitSubmoduleId(entry.oid.as_bytes().to_vec())
            }
            jj_server_common::ParsedGitTreeMode::File { executable } => {
                tree_value::Value::File(File {
                    id: entry.oid.as_bytes().to_vec(),
                    executable,
                    copy_id: Vec::new(),
                    size_bytes: None,
                })
            }
        };
        let raw_git_order =
            if needs_raw_order {
                Some(u32::try_from(idx).map_err(|_| {
                    format!("Git tree {tree_oid} entry index {idx} exceeds u32::MAX")
                })?)
            } else {
                None
            };
        proto_entries.push(TreeEntry {
            name: entry.name,
            value: Some(TreeValue { value: Some(val) }),
            raw_git_mode: entry.raw_git_mode,
            raw_git_order,
        });
    }

    let serialized = jj_server_common::validate_and_serialize_git_tree_bytes(&proto_entries)
        .map_err(|e| format!("Failed to serialize Git tree {tree_oid}: {e}"))?;
    let local_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Tree, &serialized)
            .map_err(|e| format!("Failed to hash Git tree {tree_oid}: {e}"))?;
    if local_oid != tree_oid {
        return Err(format!(
            "Git tree SHA-1 mismatch before upload: expected {tree_oid}, computed {local_oid}"
        )
        .into());
    }

    let res = backend_client
        .write_tree(WriteTreeRequest {
            project_id: project_id.to_string(),
            path: String::new(),
            entries: proto_entries,
        })
        .await?
        .into_inner();

    if res.tree_id.as_slice() != tree_oid.as_bytes() {
        return Err(format!(
            "Git tree SHA-1 mismatch: expected {tree_oid}, server computed {}",
            hex::encode(&res.tree_id)
        )
        .into());
    }
    tree_cache.insert(tree_oid);
    Ok(res.tree_id)
}

async fn import_single_commit(
    thread_safe_repo: &gix::ThreadSafeRepository,
    commit_oid: gix::hash::ObjectId,
    backend_client: &mut AuthBackendClient,
    project_id: &str,
    tree_cache: &mut HashSet<gix::hash::ObjectId>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let ParsedGitCommit {
        raw_commit_bytes,
        tree_oid,
        mut parent_ids,
        author,
        committer,
        message,
        parsed_change_id,
        extra_tree_ids,
        conflict_labels,
        secure_sig,
    } = {
        let repo = thread_safe_repo.to_thread_local();
        parse_git_commit(&repo, commit_oid)?
    };

    if parent_ids.is_empty() {
        parent_ids.push(ROOT_COMMIT_ID_BYTES.to_vec());
    }

    let mut in_progress_trees: HashSet<gix::hash::ObjectId> = HashSet::new();
    let root_tree_ids = if extra_tree_ids.len() > 1 {
        let mut ids = Vec::with_capacity(extra_tree_ids.len());
        for tid in &extra_tree_ids {
            ids.push(
                import_tree_recursive(
                    thread_safe_repo,
                    *tid,
                    backend_client,
                    project_id,
                    tree_cache,
                    &mut in_progress_trees,
                )
                .await?,
            );
        }
        // Upload the synthetic `.jjconflict` tree pointed to by the Git commit's `tree` header
        // so round-tripping `raw_git_commit` back to Git passes `git fsck --full`.
        if !extra_tree_ids.contains(&tree_oid) {
            import_tree_recursive(
                thread_safe_repo,
                tree_oid,
                backend_client,
                project_id,
                tree_cache,
                &mut in_progress_trees,
            )
            .await?;
        }
        ids
    } else {
        vec![
            import_tree_recursive(
                thread_safe_repo,
                tree_oid,
                backend_client,
                project_id,
                tree_cache,
                &mut in_progress_trees,
            )
            .await?,
        ]
    };

    let change_id = parsed_change_id.unwrap_or_else(|| {
        synthetic_change_id_from_git_commit_id(&CommitId::from_bytes(commit_oid.as_bytes()))
            .to_bytes()
    });

    let mut external_ids = HashMap::new();
    external_ids.insert("git-sha1".to_string(), commit_oid.as_bytes().to_vec());

    let proto_commit = Commit {
        commit_id: commit_oid.as_bytes().to_vec(),
        change_id,
        parent_commit_ids: parent_ids,
        root_tree_id: root_tree_ids,
        description: message,
        author: Some(author),
        committer: Some(committer),
        predecessors: Vec::new(),
        conflict_labels,
        secure_sig,
        raw_git_commit: raw_commit_bytes,
        external_ids,
    };

    let res = backend_client
        .write_commit(WriteCommitRequest {
            project_id: project_id.to_string(),
            commit: Some(proto_commit),
        })
        .await?
        .into_inner();
    if res.commit_id.as_slice() != commit_oid.as_bytes() {
        return Err(format!(
            "Git commit SHA-1 mismatch: expected {commit_oid}, server returned {}",
            hex::encode(&res.commit_id)
        )
        .into());
    }
    Ok(())
}
