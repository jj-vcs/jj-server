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

//! Server-side revset parsing, cross-repository commit indexing, path matchers,
//! and deduplicated commit writing on `jj-lib`.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use futures::TryStreamExt as _;
use jj_lib::backend::{Commit as JjBackendCommit, CommitId, Timestamp};
use jj_lib::commit::Commit;
use jj_lib::commit_builder::DetachedCommitBuilder;
use jj_lib::fileset::FilesetAliasesMap;
use jj_lib::matchers::{EverythingMatcher, Matcher, PrefixMatcher};
use jj_lib::ref_name::WorkspaceName;
use jj_lib::repo::{MutableRepo, Repo};
use jj_lib::repo_path::{RepoPathBuf, RepoPathUiConverter};
use jj_lib::revset::{
    self, RevsetAliasesMap, RevsetDiagnostics, RevsetExpression, RevsetExtensions,
    RevsetParseContext, RevsetStreamExt as _, RevsetWorkspaceContext, SymbolResolver,
    UserRevsetExpression,
};

use jj_lib::backend::TreeValue;
use jj_lib::object_id::ObjectId as _;
use jj_lib::repo_path::RepoPath;
use jjserver_proto::commit_store::backend::{
    self as pb_backend, tree_value, TreeEntry, TreeValue as ProtoTreeValue,
};

use crate::hash_utils::{
    build_git_conflict_tree, is_empty_tree_id, serialize_and_hash_git_commit_with_primary_tree,
};
use crate::jj_engine::jj_commit_to_proto;
use crate::traits::ProjectFormat;

/// Validates a repository-relative slash-separated path and converts it to `RepoPathBuf`.
/// Rejects empty paths, leading/trailing `/`, NUL bytes, `.` or `..` segments, and `.jj`.
pub fn parse_safe_repo_path(path: &str) -> Result<RepoPathBuf, tonic::Status> {
    if path.is_empty() {
        return Err(tonic::Status::invalid_argument("path must not be empty"));
    }
    if path.starts_with('/') || path.ends_with('/') {
        return Err(tonic::Status::invalid_argument(format!(
            "invalid path {path:?}: must not start or end with '/'"
        )));
    }
    if path.contains('\0') {
        return Err(tonic::Status::invalid_argument(format!(
            "invalid path {path:?}: must not contain NUL byte"
        )));
    }
    for (idx, seg) in path.split('/').enumerate() {
        if seg.is_empty() || seg == "." || seg == ".." {
            return Err(tonic::Status::invalid_argument(format!(
                "invalid path segment {seg:?} in {path:?}"
            )));
        }
        if idx == 0 && seg == ".jj" {
            return Err(tonic::Status::invalid_argument(format!(
                "invalid path {path:?}: '.jj' paths are reserved"
            )));
        }
    }
    RepoPathBuf::from_internal_string(path).map_err(|e| {
        tonic::Status::invalid_argument(format!("invalid repository path {path:?}: {e}"))
    })
}

/// Builds a `Matcher` from user-supplied repository-relative paths (`EverythingMatcher` if empty,
/// `PrefixMatcher` matching files and directory prefixes otherwise).
pub fn build_path_matcher(paths: &[String]) -> Result<Box<dyn Matcher>, tonic::Status> {
    if paths.is_empty() {
        return Ok(Box::new(EverythingMatcher));
    }
    let mut repo_paths = Vec::with_capacity(paths.len());
    for raw in paths {
        let trimmed = raw.trim_end_matches('/');
        if trimmed.is_empty() || trimmed == "." {
            return Ok(Box::new(EverythingMatcher));
        }
        repo_paths.push(parse_safe_repo_path(trimmed)?);
    }
    Ok(Box::new(PrefixMatcher::new(&repo_paths)))
}

/// Extracts candidate full-length hex commit IDs from revset strings and ensures any commits
/// already stored in the project's shared `ObjectStore` (e.g. authored in sibling task repos)
/// are indexed in `mut_repo` before revset resolution or 3-way tree merging.
pub async fn ensure_foreign_commits_indexed<S: AsRef<str>>(
    mut_repo: &mut MutableRepo,
    exprs: &[S],
) -> Result<(), tonic::Status> {
    let expected_hex_len = mut_repo.store().commit_id_length() * 2;
    let mut candidate_hexes = Vec::new();
    for expr in exprs {
        for token in expr
            .as_ref()
            .split(|c: char| !c.is_ascii_hexdigit())
            .filter(|t| t.len() == expected_hex_len)
        {
            candidate_hexes.push(token.to_ascii_lowercase());
        }
    }
    if candidate_hexes.is_empty() {
        return Ok(());
    }

    let mut seen = HashSet::new();
    let mut to_index = Vec::new();
    for hex_str in candidate_hexes {
        if !seen.insert(hex_str.clone()) {
            continue;
        }
        let Ok(bytes) = hex::decode(&hex_str) else {
            continue;
        };
        let commit_id = CommitId::from_bytes(&bytes);
        if mut_repo.index().has_id(&commit_id).unwrap_or(false) {
            continue;
        }
        if let Ok(commit) = mut_repo.store().get_commit_async(&commit_id).await {
            to_index.push(commit);
        }
    }

    if !to_index.is_empty() {
        mut_repo.index_commits(&to_index).await.map_err(|e| {
            tonic::Status::internal(format!("failed to index project commits: {e}"))
        })?;
    }
    Ok(())
}

/// Parses a single revset expression in the context of `workspace_name`.
pub fn parse_revset_expr(
    revset_str: &str,
    workspace_name: &WorkspaceName,
    user_email: &str,
) -> Result<Arc<UserRevsetExpression>, tonic::Status> {
    let trimmed = revset_str.trim();
    if trimmed.is_empty() {
        return Err(tonic::Status::invalid_argument(
            "revset expression must not be empty",
        ));
    }
    let path_converter = RepoPathUiConverter::Fs {
        cwd: PathBuf::from("/"),
        base: PathBuf::from("/"),
    };
    let workspace_ctx = RevsetWorkspaceContext {
        path_converter: &path_converter,
        workspace_name,
    };
    let aliases_map = RevsetAliasesMap::new();
    let fileset_aliases_map = FilesetAliasesMap::new();
    let extensions = RevsetExtensions::default();
    let context = RevsetParseContext {
        aliases_map: &aliases_map,
        local_variables: HashMap::new(),
        user_email,
        date_pattern_context: chrono::Utc::now().fixed_offset().into(),
        default_ignored_remote: None,
        fileset_aliases_map: &fileset_aliases_map,
        extensions: &extensions,
        workspace: Some(workspace_ctx),
    };
    let mut diagnostics = RevsetDiagnostics::new();
    revset::parse(&mut diagnostics, trimmed, &context)
        .map_err(|e| tonic::Status::invalid_argument(format!("invalid revset {revset_str:?}: {e}")))
}

/// Evaluates a revset expression to `CommitId`s in reverse topological order.
pub async fn evaluate_commit_ids(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    revset_str: &str,
) -> Result<Vec<CommitId>, tonic::Status> {
    let user_email = repo.base_repo().settings().user_email();
    let user_expr = parse_revset_expr(revset_str, workspace_name, user_email)?;
    let extensions = RevsetExtensions::default();
    let symbol_resolver = SymbolResolver::new(repo, extensions.symbol_resolvers());
    let resolved = user_expr
        .resolve_user_expression(repo, &symbol_resolver)
        .map_err(|e| {
            tonic::Status::invalid_argument(format!("failed to resolve revset {revset_str:?}: {e}"))
        })?;
    let revset_iter = resolved.evaluate(repo).map_err(|e| {
        tonic::Status::invalid_argument(format!("failed to evaluate revset {revset_str:?}: {e}"))
    })?;
    revset_iter
        .stream()
        .try_collect()
        .await
        .map_err(|e| tonic::Status::internal(format!("revset stream error: {e}")))
}

/// Evaluates a revset expression to `Commit` objects in reverse topological order.
pub async fn evaluate_commits(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    revset_str: &str,
) -> Result<Vec<Commit>, tonic::Status> {
    let user_email = repo.base_repo().settings().user_email();
    let user_expr = parse_revset_expr(revset_str, workspace_name, user_email)?;
    let extensions = RevsetExtensions::default();
    let symbol_resolver = SymbolResolver::new(repo, extensions.symbol_resolvers());
    let resolved = user_expr
        .resolve_user_expression(repo, &symbol_resolver)
        .map_err(|e| {
            tonic::Status::invalid_argument(format!("failed to resolve revset {revset_str:?}: {e}"))
        })?;
    let revset_iter = resolved.evaluate(repo).map_err(|e| {
        tonic::Status::invalid_argument(format!("failed to evaluate revset {revset_str:?}: {e}"))
    })?;
    revset_iter
        .stream()
        .commits(repo.store())
        .try_collect()
        .await
        .map_err(|e| tonic::Status::internal(format!("revset commit load error: {e}")))
}

/// Unions multiple revset expressions and evaluates them once so the returned commits
/// are deduplicated and ordered in reverse topological order (required by `move_commits`).
pub async fn evaluate_union_commits<S: AsRef<str>>(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    exprs: &[S],
) -> Result<Vec<Commit>, tonic::Status> {
    if exprs.is_empty() {
        return Ok(Vec::new());
    }
    let user_email = repo.base_repo().settings().user_email();
    let mut parsed = Vec::with_capacity(exprs.len());
    for expr in exprs {
        parsed.push(parse_revset_expr(
            expr.as_ref(),
            workspace_name,
            user_email,
        )?);
    }
    let union_expr = RevsetExpression::union_all(&parsed);
    let extensions = RevsetExtensions::default();
    let symbol_resolver = SymbolResolver::new(repo, extensions.symbol_resolvers());
    let resolved = union_expr
        .resolve_user_expression(repo, &symbol_resolver)
        .map_err(|e| tonic::Status::invalid_argument(format!("failed to resolve revset: {e}")))?;
    let revset_iter = resolved
        .evaluate(repo)
        .map_err(|e| tonic::Status::invalid_argument(format!("failed to evaluate revset: {e}")))?;
    revset_iter
        .stream()
        .commits(repo.store())
        .try_collect()
        .await
        .map_err(|e| tonic::Status::internal(format!("revset commit load error: {e}")))
}

/// Evaluates multiple revsets preserving caller-specified argument order (used for ordered
/// parent lists in `new` and `merge`), deduplicating repeated commits.
pub async fn evaluate_ordered_commits<S: AsRef<str>>(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    exprs: &[S],
) -> Result<Vec<Commit>, tonic::Status> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for expr in exprs {
        let commits = evaluate_commits(repo, workspace_name, expr.as_ref()).await?;
        if commits.is_empty() {
            return Err(tonic::Status::invalid_argument(format!(
                "revset {:?} resolved to 0 commits",
                expr.as_ref()
            )));
        }
        for c in commits {
            if seen.insert(c.id().clone()) {
                out.push(c);
            }
        }
    }
    Ok(out)
}

/// Evaluates a revset expression expecting exactly one commit.
pub async fn evaluate_single_commit(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    revset_str: &str,
) -> Result<Commit, tonic::Status> {
    let mut commits = evaluate_commits(repo, workspace_name, revset_str).await?;
    match commits.len() {
        1 => Ok(commits.pop().unwrap()),
        0 => Err(tonic::Status::invalid_argument(format!(
            "revset {revset_str:?} resolved to 0 commits"
        ))),
        n => Err(tonic::Status::invalid_argument(format!(
            "revset {revset_str:?} resolved to {n} commits (expected 1)"
        ))),
    }
}

/// Evaluates a revset expression expecting a single non-root rewritable commit.
pub async fn evaluate_single_rewritable_commit(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    revset_str: &str,
) -> Result<Commit, tonic::Status> {
    let commit = evaluate_single_commit(repo, workspace_name, revset_str).await?;
    if commit.id() == repo.store().root_commit_id() {
        return Err(tonic::Status::invalid_argument(
            "cannot rewrite or edit the root commit",
        ));
    }
    Ok(commit)
}

/// Evaluates revset expressions in reverse topological order and rejects the root commit.
pub async fn evaluate_rewritable_commits<S: AsRef<str>>(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    exprs: &[S],
) -> Result<Vec<Commit>, tonic::Status> {
    let commits = evaluate_union_commits(repo, workspace_name, exprs).await?;
    if commits.is_empty() {
        return Err(tonic::Status::invalid_argument(
            "revset resolved to 0 commits",
        ));
    }
    let root_id = repo.store().root_commit_id();
    for c in &commits {
        if c.id() == root_id {
            return Err(tonic::Status::invalid_argument(
                "cannot rewrite or abandon the root commit",
            ));
        }
    }
    Ok(commits)
}

/// Writes a `DetachedCommitBuilder` to `mut_repo`, ensuring that rapid sub-second rewrites of a
/// change (e.g. A -> B -> A within the same Unix second, where Git commit timestamps have 1-second
/// resolution) never collide with an already-indexed `CommitId` in `DefaultIndex`.
pub async fn write_commit_dedup(
    mut_repo: &mut MutableRepo,
    format: ProjectFormat,
    mut builder: DetachedCommitBuilder,
) -> Result<Commit, tonic::Status> {
    loop {
        let candidate_backend = JjBackendCommit {
            parents: builder.parents().to_vec(),
            predecessors: builder.predecessors().to_vec(),
            root_tree: builder.tree_ids().clone(),
            conflict_labels: builder.tree().labels().clone().into_merge(),
            change_id: builder.change_id().clone(),
            description: builder.description().to_string(),
            author: Timestamp::floor_to_sec_sig(builder.author()),
            committer: Timestamp::floor_to_sec_sig(builder.committer()),
            secure_sig: None,
        };
        let proto = jj_commit_to_proto(&candidate_backend);
        let primary_tree =
            match conflict_primary_tree_id(mut_repo, format, &proto.root_tree_id).await {
                Ok(primary) => primary,
                Err(_) => break,
            };
        let Ok((_, candidate_id_bytes)) = serialize_and_hash_git_commit_with_primary_tree(
            format,
            &proto,
            primary_tree.as_deref(),
        ) else {
            break;
        };
        let candidate_id = CommitId::from_bytes(&candidate_id_bytes);
        if !mut_repo.index().has_id(&candidate_id).unwrap_or(false) {
            break;
        }
        let mut bumped = builder.committer().clone();
        let next_sec_ms = (bumped.timestamp.timestamp.0.div_euclid(1000) + 1) * 1000;
        bumped.timestamp.timestamp.0 = next_sec_ms;
        builder.set_committer(bumped);
    }

    builder
        .write(mut_repo)
        .await
        .map_err(|e| tonic::Status::internal(format!("failed to write commit: {e}")))
}

/// Computes upstream jj's synthetic `.jjconflict-*` Git tree ID for a conflicted commit (the same
/// value `InProcessJjBackend::write_commit` hashes), reading the first term's tree through the
/// repo's backend. Returns `None` for commits that are not conflicted.
async fn conflict_primary_tree_id(
    mut_repo: &MutableRepo,
    format: ProjectFormat,
    root_tree_ids: &[Vec<u8>],
) -> Result<Option<Vec<u8>>, tonic::Status> {
    if root_tree_ids.len() <= 1 {
        return Ok(None);
    }
    let first = &root_tree_ids[0];
    let mut first_entries = Vec::new();
    if !is_empty_tree_id(first, format) {
        let tree = mut_repo
            .store()
            .backend()
            .read_tree(
                RepoPath::root(),
                &jj_lib::backend::TreeId::from_bytes(first),
            )
            .await
            .map_err(|e| tonic::Status::internal(format!("read conflict term tree: {e}")))?;
        for entry in tree.entries() {
            let value = match entry.value() {
                TreeValue::File {
                    id,
                    executable,
                    copy_id,
                } => tree_value::Value::File(pb_backend::File {
                    id: id.as_bytes().to_vec(),
                    executable: *executable,
                    copy_id: copy_id.as_bytes().to_vec(),
                }),
                TreeValue::Symlink(id) => tree_value::Value::SymlinkId(id.as_bytes().to_vec()),
                TreeValue::Tree(id) => tree_value::Value::TreeId(id.as_bytes().to_vec()),
                TreeValue::GitSubmodule(_) => {
                    return Err(tonic::Status::unimplemented(
                        "Git submodules are not supported",
                    ));
                }
            };
            first_entries.push(TreeEntry {
                name: entry.name().as_internal_str().to_string(),
                value: Some(ProtoTreeValue { value: Some(value) }),
            });
        }
    }
    let conflict_tree = build_git_conflict_tree(format, root_tree_ids, &first_entries)
        .map_err(|e| tonic::Status::internal(format!("build conflict tree: {e}")))?;
    Ok(Some(conflict_tree.tree_id))
}

trait FloorSigExt {
    fn floor_to_sec_sig(sig: &jj_lib::backend::Signature) -> jj_lib::backend::Signature;
}

impl FloorSigExt for Timestamp {
    fn floor_to_sec_sig(sig: &jj_lib::backend::Signature) -> jj_lib::backend::Signature {
        let mut out = sig.clone();
        out.timestamp.timestamp.0 = out.timestamp.timestamp.0.div_euclid(1000) * 1000;
        out
    }
}
