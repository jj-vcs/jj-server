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

//! Revset predicate filtering and bounded read-only tree/blob diff evaluation for [`ServerIndex`].
//!
//! # Read-Only, Batching, Resource-Budget, and Truncation Invariants
//! Evaluates `files(...)`, `empty()`, and `diff_lines(...)` iteratively and strictly read-only
//! without calling `store.write_file`; clean conflict merges resolve in memory under
//! [`RevsetDiffBudget`] caps and the active RPC deadline. Metadata predicates (`description`,
//! `subject`, `author`, `committer`, `conflict`) adaptively batch candidate protos (`1 -> 4 ->
//! 16 -> 64`, resetting to `1` on match, capped by remaining `IndexWalkBudget` headroom) with
//! lazy candidate error buffering and per-commit `JjCommit` reuse; `signed()` and extension
//! predicates always read via `JjStore` so cached `secure_sig` signatures are never bypassed.
//! `divergent()` uses [`ServerChangeIdIndex`] with explicit budget propagation: returns `Ok(true)`
//! for divergent indexed changes; when truncated, records truncation on `IndexWalkBudget`, returns
//! `Ok(false)` for an indexed commit with a single in-window copy (a twin beyond the 4,096-commit
//! [`MAX_CHANGE_ID_INDEX_COMMITS`] window is not detected), and fails closed with
//! [`super::super::IndexWalkBudgetExceeded`] for unindexed commits beyond the window.

use std::cmp::Ordering;
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

use futures::stream;
use futures::{AsyncReadExt as _, StreamExt as _};
use jj_lib::backend::{
    BackendError, CommitId, CopyId, FileId, MergedTreeVal, MergedTreeValue,
    MergedTreeValueExt as _, TreeId, TreeValue,
};
use jj_lib::commit::{Commit as JjCommit, merge_commit_trees_no_resolve};
use jj_lib::diff::{ContentDiff, DiffHunkKind};
use jj_lib::files::{self, MergeOptions};
use jj_lib::matchers::{Matcher, Visit};
use jj_lib::merge::{Merge, SameChange};
use jj_lib::merged_tree::MergedTree;
use jj_lib::object_id::ObjectId as _;
use jj_lib::repo_path::{RepoPath, RepoPathBuf, RepoPathComponent};
use jj_lib::revset::{
    DiffMatchSide, ResolvedExpression, ResolvedPredicateExpression, RevsetEvaluationError,
    RevsetFilterExtension, RevsetFilterPredicate,
};
use jj_lib::store::Store as JjStore;
use jj_lib::str_util::StringMatcher;
use jj_lib::time_util::DatePattern;
use jj_lib::tree::Tree;

#[allow(unused_imports)]
use super::super::MAX_CHANGE_ID_INDEX_COMMITS;
use super::super::{IndexWalkBudget, ServerChangeIdIndex, ServerIndex, with_index_walk_budget};
use super::{
    AncestorsStepOutcome, AncestorsWalkState, ContainingHandle, EventStream, GENERATION_RANGE_FULL,
    RevsetContext, StreamEvent, eval_expr_stream, index_err_to_revset_err,
};
use crate::store::StoreError;

/// Upper bound on candidate commits fetched in a single adaptive predicate batch.
const FILTER_PREFETCH_MAX_BATCH: usize = 64;

/// Minimum remaining visit headroom required before adaptive `FilterWithin` prefetching will
/// speculatively pull more than 1 candidate when the predicate itself can charge `IndexWalkBudget`
/// (`Set`, `Divergent`, `File`, or `DiffLines`).
const FILTER_PREFETCH_BUDGET_PRED_MIN_HEADROOM: usize = FILTER_PREFETCH_MAX_BATCH * 4;

/// Result of prefetching a single commit proto in [`ServerIndex::fetch_commits_batch_for_filter`],
/// preserving lazy per-candidate error surfacing matching `ServerBackend::read_commit`.
pub(in super::super) enum PrefetchedCommit {
    Ready(JjCommit),
    Missing { hash: String, project_id: String },
    Store(StoreError),
    DecodeError(String),
}

impl PrefetchedCommit {
    fn to_revset_err(&self) -> RevsetEvaluationError {
        match self {
            Self::Ready(_) => unreachable!("only called for error variants"),
            Self::Missing { hash, project_id } => {
                RevsetEvaluationError::Backend(BackendError::ObjectNotFound {
                    object_type: "commit".into(),
                    hash: hash.clone(),
                    source: Some(
                        StoreError::ObjectNotFound {
                            message: format!("commit {hash} not found in project '{project_id}'"),
                        }
                        .into(),
                    ),
                })
            }
            Self::Store(err) => {
                RevsetEvaluationError::Backend(BackendError::Other(Box::new(err.clone())))
            }
            Self::DecodeError(msg) => {
                RevsetEvaluationError::Backend(BackendError::Other(msg.clone().into()))
            }
        }
    }
}

/// Maximum uncompressed blob bytes read for one diff side (file or conflict) during revset
/// `files(...)` / `empty()` / `diff_lines(...)` evaluation (4 MiB).
pub(in super::super) const MAX_REVSET_DIFF_SIDE_BYTES: usize = 4 * 1024 * 1024;

/// Maximum cumulative uncompressed blob bytes read across all diffed files in a single revset
/// evaluation (16 MiB).
pub(in super::super) const MAX_REVSET_DIFF_TOTAL_BYTES: usize = 16 * 1024 * 1024;

/// Maximum cumulative file and symlink blob reads across all diffed files in a single revset
/// evaluation. Prevents unbounded store reads on commits with thousands of 0-byte files or
/// symlinks that would otherwise bypass the cumulative byte cap.
pub(in super::super) const MAX_REVSET_DIFF_FILE_READS: usize = 4_096;

/// Maximum cumulative tree object reads performed across all diffed commits in a single revset
/// evaluation. Bounds directory traversal even when a matcher yields no matching leaf files.
pub(in super::super) const MAX_REVSET_DIFF_TREE_READS: usize = 16_384;

/// Maximum cumulative differing leaf entries inspected across all diffed commits in a single
/// revset evaluation. Bounds work on commits with thousands of non-blob entries (such as
/// submodules or non-file conflicts) that do not perform blob reads.
pub(in super::super) const MAX_REVSET_DIFF_ENTRIES: usize = 65_536;

/// Maximum number of simplified conflict terms (17 sides = 33 terms) inspected when resolving
/// or materializing a conflicted file during revset diff evaluation.
pub(in super::super) const MAX_REVSET_CONFLICT_TERMS: usize = 33;

/// Per-revset resource limits enforced during read-only tree/blob diff predicate evaluation.
#[derive(Clone, Copy, Debug)]
pub(in super::super) struct RevsetDiffLimits {
    pub(in super::super) side_cap: usize,
    pub(in super::super) total_cap: usize,
    pub(in super::super) max_file_reads: usize,
    pub(in super::super) max_tree_reads: usize,
    pub(in super::super) max_diff_entries: usize,
    pub(in super::super) max_conflict_terms: usize,
}

impl Default for RevsetDiffLimits {
    fn default() -> Self {
        Self {
            side_cap: MAX_REVSET_DIFF_SIDE_BYTES,
            total_cap: MAX_REVSET_DIFF_TOTAL_BYTES,
            max_file_reads: MAX_REVSET_DIFF_FILE_READS,
            max_tree_reads: MAX_REVSET_DIFF_TREE_READS,
            max_diff_entries: MAX_REVSET_DIFF_ENTRIES,
            max_conflict_terms: MAX_REVSET_CONFLICT_TERMS,
        }
    }
}

/// Shared atomic budget tracking cumulative blob bytes, file/symlink reads, tree reads, and
/// inspected diff entries across a single revset evaluation.
#[derive(Clone, Debug)]
pub(super) struct RevsetDiffBudget {
    limits: RevsetDiffLimits,
    total_bytes_read: Arc<AtomicUsize>,
    file_reads: Arc<AtomicUsize>,
    tree_reads: Arc<AtomicUsize>,
    diff_entries: Arc<AtomicUsize>,
}

impl RevsetDiffBudget {
    pub(super) fn new(limits: RevsetDiffLimits) -> Self {
        Self {
            limits,
            total_bytes_read: Arc::new(AtomicUsize::new(0)),
            file_reads: Arc::new(AtomicUsize::new(0)),
            tree_reads: Arc::new(AtomicUsize::new(0)),
            diff_entries: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn remaining_total(&self) -> usize {
        self.limits
            .total_cap
            .saturating_sub(self.total_bytes_read.load(AtomicOrdering::Relaxed))
    }

    fn charge_counter(
        counter: &AtomicUsize,
        limit: usize,
        make_err: impl FnOnce() -> String,
    ) -> Result<(), RevsetEvaluationError> {
        let mut cur = counter.load(AtomicOrdering::Relaxed);
        loop {
            if cur >= limit {
                return Err(RevsetEvaluationError::Other(Box::new(
                    StoreError::ResourceExhausted(make_err()),
                )));
            }
            let next = cur + 1;
            match counter.compare_exchange_weak(
                cur,
                next,
                AtomicOrdering::Relaxed,
                AtomicOrdering::Relaxed,
            ) {
                Ok(_) => return Ok(()),
                Err(actual) => cur = actual,
            }
        }
    }

    fn charge_file_read(&self, path: &RepoPath) -> Result<(), RevsetEvaluationError> {
        Self::charge_counter(&self.file_reads, self.limits.max_file_reads, || {
            format!(
                "revset diff exceeded file read budget of {} reads at {}",
                self.limits.max_file_reads,
                path.as_internal_file_string()
            )
        })
    }

    fn charge_tree_read(&self, dir: &RepoPath) -> Result<(), RevsetEvaluationError> {
        Self::charge_counter(&self.tree_reads, self.limits.max_tree_reads, || {
            format!(
                "revset diff exceeded tree read budget of {} reads at {}",
                self.limits.max_tree_reads,
                dir.as_internal_file_string()
            )
        })
    }

    fn charge_diff_entry(&self, path: &RepoPath) -> Result<(), RevsetEvaluationError> {
        Self::charge_counter(&self.diff_entries, self.limits.max_diff_entries, || {
            format!(
                "revset diff exceeded diff entry budget of {} entries at {}",
                self.limits.max_diff_entries,
                path.as_internal_file_string()
            )
        })
    }

    fn charge_bytes(&self, bytes: usize, path: &RepoPath) -> Result<(), RevsetEvaluationError> {
        let mut cur = self.total_bytes_read.load(AtomicOrdering::Relaxed);
        loop {
            let Some(next) = cur.checked_add(bytes) else {
                return Err(RevsetEvaluationError::Other(Box::new(
                    StoreError::ResourceExhausted(format!(
                        "revset diff exceeded total input budget of {} bytes at {}",
                        self.limits.total_cap,
                        path.as_internal_file_string()
                    )),
                )));
            };
            if next > self.limits.total_cap {
                return Err(RevsetEvaluationError::Other(Box::new(
                    StoreError::ResourceExhausted(format!(
                        "revset diff exceeded total input budget of {} bytes at {}",
                        self.limits.total_cap,
                        path.as_internal_file_string()
                    )),
                )));
            }
            match self.total_bytes_read.compare_exchange_weak(
                cur,
                next,
                AtomicOrdering::Relaxed,
                AtomicOrdering::Relaxed,
            ) {
                Ok(_) => return Ok(()),
                Err(actual) => cur = actual,
            }
        }
    }

    fn check_conflict_terms(
        &self,
        term_count: usize,
        path: &RepoPath,
    ) -> Result<(), RevsetEvaluationError> {
        if term_count > self.limits.max_conflict_terms {
            return Err(RevsetEvaluationError::Other(Box::new(
                StoreError::ResourceExhausted(format!(
                    "revset diff conflict at {} has {term_count} simplified terms, exceeding limit of {}",
                    path.as_internal_file_string(),
                    self.limits.max_conflict_terms
                )),
            )));
        }
        Ok(())
    }
}

/// Awaits `fut` bounded by the active task-local RPC deadline, ensuring cached read paths
/// (such as `ServerBackend::with_detached_cached_read_deadline(true)`) still abort promptly
/// with [`StoreError::DeadlineExceeded`]. Falls back to inline polling with pre/post deadline
/// checks when no Tokio runtime is active.
async fn await_with_rpc_deadline<T, Fut>(
    op_name: &'static str,
    fut: Fut,
) -> Result<T, RevsetEvaluationError>
where
    Fut: Future<Output = T>,
{
    match crate::resilience::remaining_rpc_deadline() {
        Some(rem) if rem.is_zero() => Err(RevsetEvaluationError::Other(Box::new(
            StoreError::DeadlineExceeded(format!("gRPC deadline expired before {op_name}")),
        ))),
        Some(rem) if tokio::runtime::Handle::try_current().is_ok() => {
            match tokio::time::timeout(rem, fut).await {
                Ok(val) => Ok(val),
                Err(_) => Err(RevsetEvaluationError::Other(Box::new(
                    StoreError::DeadlineExceeded(format!(
                        "gRPC deadline exceeded during {op_name}"
                    )),
                ))),
            }
        }
        Some(_) => {
            ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
            let val = fut.await;
            ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
            Ok(val)
        }
        None => Ok(fut.await),
    }
}

async fn get_commit_with_deadline(
    store: &Arc<JjStore>,
    commit_id: &CommitId,
) -> Result<JjCommit, RevsetEvaluationError> {
    await_with_rpc_deadline(
        "revset predicate get_commit",
        store.get_commit_async(commit_id),
    )
    .await?
    .map_err(RevsetEvaluationError::Backend)
}

pub(super) enum LeafPredicate {
    ParentCount(Range<u32>),
    Description(StringMatcher),
    Subject(StringMatcher),
    AuthorName(StringMatcher),
    AuthorEmail(StringMatcher),
    AuthorDate(DatePattern),
    CommitterName(StringMatcher),
    CommitterEmail(StringMatcher),
    CommitterDate(DatePattern),
    File(Arc<dyn Matcher>),
    DiffLines {
        text: StringMatcher,
        files: Arc<dyn Matcher>,
        side: DiffMatchSide,
    },
    HasConflict,
    Signed,
    Extension(Arc<dyn RevsetFilterExtension>),
    /// Checks divergence via a repo-scoped [`ServerChangeIdIndex`] over `visible_heads`.
    ///
    /// Returns `Ok(true)` immediately for divergent indexed changes. When the
    /// [`MAX_CHANGE_ID_INDEX_COMMITS`] (4,096) window is truncated, flags the active
    /// `IndexWalkBudget`, returns `Ok(false)` for indexed commits with a single copy in the
    /// indexed window (a second divergent copy beyond the cutoff is not detected), and fails
    /// closed with [`super::super::IndexWalkBudgetExceeded`]
    /// (`IndexWalkBudgetKind::ChangeIdWindow`) for unindexed commits beyond the cutoff.
    Divergent(Box<ServerChangeIdIndex>),
    Set(Box<ContainingHandle>),
}

pub(super) enum CompiledPredicate {
    Leaf(LeafPredicate),
    NotIn(Box<Self>),
    Union(Box<Self>, Box<Self>),
    Intersection(Box<Self>, Box<Self>),
}

pub(super) fn compile_predicate(
    ctx: &RevsetContext,
    pred: &ResolvedPredicateExpression,
) -> CompiledPredicate {
    enum Work<'a> {
        Visit(&'a ResolvedPredicateExpression),
        BuildNotIn,
        BuildUnion,
        BuildIntersection,
    }

    let mut work = vec![Work::Visit(pred)];
    let mut values: Vec<CompiledPredicate> = Vec::new();
    while let Some(item) = work.pop() {
        match item {
            Work::Visit(node) => match node {
                ResolvedPredicateExpression::Filter(filter) => {
                    let leaf = match filter {
                        RevsetFilterPredicate::ParentCount(range) => {
                            LeafPredicate::ParentCount(range.clone())
                        }
                        RevsetFilterPredicate::Description(expr) => {
                            LeafPredicate::Description(expr.to_matcher())
                        }
                        RevsetFilterPredicate::Subject(expr) => {
                            LeafPredicate::Subject(expr.to_matcher())
                        }
                        RevsetFilterPredicate::AuthorName(expr) => {
                            LeafPredicate::AuthorName(expr.to_matcher())
                        }
                        RevsetFilterPredicate::AuthorEmail(expr) => {
                            LeafPredicate::AuthorEmail(expr.to_matcher())
                        }
                        RevsetFilterPredicate::AuthorDate(pat) => LeafPredicate::AuthorDate(*pat),
                        RevsetFilterPredicate::CommitterName(expr) => {
                            LeafPredicate::CommitterName(expr.to_matcher())
                        }
                        RevsetFilterPredicate::CommitterEmail(expr) => {
                            LeafPredicate::CommitterEmail(expr.to_matcher())
                        }
                        RevsetFilterPredicate::CommitterDate(pat) => {
                            LeafPredicate::CommitterDate(*pat)
                        }
                        RevsetFilterPredicate::File(expr) => {
                            LeafPredicate::File(expr.to_matcher().into())
                        }
                        RevsetFilterPredicate::DiffLines { text, files, side } => {
                            LeafPredicate::DiffLines {
                                text: text.to_matcher(),
                                files: files.to_matcher().into(),
                                side: *side,
                            }
                        }
                        RevsetFilterPredicate::HasConflict => LeafPredicate::HasConflict,
                        RevsetFilterPredicate::Signed => LeafPredicate::Signed,
                        RevsetFilterPredicate::Extension(ext) => {
                            LeafPredicate::Extension(Arc::clone(ext))
                        }
                    };
                    values.push(CompiledPredicate::Leaf(leaf));
                }
                ResolvedPredicateExpression::Divergent { visible_heads } => {
                    values.push(CompiledPredicate::Leaf(LeafPredicate::Divergent(Box::new(
                        ServerChangeIdIndex::from_head_slice_with_budget(
                            ctx.index.clone(),
                            visible_heads,
                            ctx.budget.clone(),
                        ),
                    ))));
                }
                ResolvedPredicateExpression::Set(expr) => {
                    values.push(CompiledPredicate::Leaf(LeafPredicate::Set(Box::new(
                        ContainingHandle::new(ctx.clone(), (**expr).clone()),
                    ))));
                }
                ResolvedPredicateExpression::NotIn(inner) => {
                    work.push(Work::BuildNotIn);
                    work.push(Work::Visit(inner));
                }
                ResolvedPredicateExpression::Union(p1, p2) => {
                    work.push(Work::BuildUnion);
                    work.push(Work::Visit(p2));
                    work.push(Work::Visit(p1));
                }
                ResolvedPredicateExpression::Intersection(p1, p2) => {
                    work.push(Work::BuildIntersection);
                    work.push(Work::Visit(p2));
                    work.push(Work::Visit(p1));
                }
            },
            Work::BuildNotIn => {
                if let Some(inner) = values.pop() {
                    values.push(CompiledPredicate::NotIn(Box::new(inner)));
                }
            }
            Work::BuildUnion => {
                if let (Some(right), Some(left)) = (values.pop(), values.pop()) {
                    values.push(CompiledPredicate::Union(Box::new(left), Box::new(right)));
                }
            }
            Work::BuildIntersection => {
                if let (Some(right), Some(left)) = (values.pop(), values.pop()) {
                    values.push(CompiledPredicate::Intersection(
                        Box::new(left),
                        Box::new(right),
                    ));
                }
            }
        }
    }
    values
        .pop()
        .unwrap_or(CompiledPredicate::Leaf(LeafPredicate::Signed))
}

/// Returns whether evaluating `pred` unconditionally reaches a commit-metadata proto leaf
/// (`description`, `subject`, `author`, `committer`, `conflict`) before any short-circuiting
/// branch in [`eval_compiled_predicate`].
///
/// Tracing only `NotIn` and the eagerly evaluated left-hand side (`p1`) of `Union`/`Intersection`
/// avoids speculative `MetadataStore` batch prefetching when a cheaper or `JjStore`-only LHS guard
/// (`ParentCount`, `Signed`, `Extension`, `Set`, `Divergent`, `File`, `DiffLines`) can
/// short-circuit before reading a commit proto.
fn predicate_needs_commit_proto(mut pred: &CompiledPredicate) -> bool {
    loop {
        match pred {
            CompiledPredicate::Leaf(leaf) => {
                return matches!(
                    leaf,
                    LeafPredicate::Description(_)
                        | LeafPredicate::Subject(_)
                        | LeafPredicate::AuthorName(_)
                        | LeafPredicate::AuthorEmail(_)
                        | LeafPredicate::AuthorDate(_)
                        | LeafPredicate::CommitterName(_)
                        | LeafPredicate::CommitterEmail(_)
                        | LeafPredicate::CommitterDate(_)
                        | LeafPredicate::HasConflict
                );
            }
            CompiledPredicate::NotIn(inner) => pred = inner,
            CompiledPredicate::Union(p1, _) | CompiledPredicate::Intersection(p1, _) => pred = p1,
        }
    }
}

/// Returns whether `pred` contains any leaf whose evaluation can charge `IndexWalkBudget`
/// (`Set`, `Divergent`, or merge-commit `File` / `DiffLines` common-ancestor walks).
fn predicate_charges_walk_budget(pred: &CompiledPredicate) -> bool {
    let mut stack = vec![pred];
    while let Some(node) = stack.pop() {
        match node {
            CompiledPredicate::Leaf(leaf) => match leaf {
                LeafPredicate::Set(_)
                | LeafPredicate::Divergent(_)
                | LeafPredicate::File(_)
                | LeafPredicate::DiffLines { .. } => return true,
                LeafPredicate::ParentCount(_)
                | LeafPredicate::Description(_)
                | LeafPredicate::Subject(_)
                | LeafPredicate::AuthorName(_)
                | LeafPredicate::AuthorEmail(_)
                | LeafPredicate::AuthorDate(_)
                | LeafPredicate::CommitterName(_)
                | LeafPredicate::CommitterEmail(_)
                | LeafPredicate::CommitterDate(_)
                | LeafPredicate::HasConflict
                | LeafPredicate::Signed
                | LeafPredicate::Extension(_) => {}
            },
            CompiledPredicate::NotIn(inner) => stack.push(inner),
            CompiledPredicate::Union(p1, p2) | CompiledPredicate::Intersection(p1, p2) => {
                stack.push(p2);
                stack.push(p1);
            }
        }
    }
    false
}

/// Loads `commit_id` once per candidate evaluation, checking the per-commit reuse slot, then the
/// optional prefetched batch map, then falling back to `get_commit_with_deadline(&ctx.store, ...)`.
async fn load_commit_for_predicate<'a>(
    ctx: &RevsetContext,
    commit_id: &CommitId,
    prefetched: Option<&HashMap<CommitId, PrefetchedCommit>>,
    commit_slot: &'a mut Option<JjCommit>,
) -> Result<&'a JjCommit, RevsetEvaluationError> {
    if commit_slot.is_none() {
        let loaded = if let Some(entry) = prefetched.and_then(|map| map.get(commit_id)) {
            match entry {
                PrefetchedCommit::Ready(commit) => commit.clone(),
                err => return Err(err.to_revset_err()),
            }
        } else {
            get_commit_with_deadline(&ctx.store, commit_id).await?
        };
        *commit_slot = Some(loaded);
    }
    Ok(commit_slot.as_ref().expect("commit_slot populated"))
}

async fn eval_leaf_predicate(
    ctx: &RevsetContext,
    pred: &LeafPredicate,
    commit_id: &CommitId,
    prefetched: Option<&HashMap<CommitId, PrefetchedCommit>>,
    commit_slot: &mut Option<JjCommit>,
) -> Result<bool, RevsetEvaluationError> {
    match pred {
        LeafPredicate::ParentCount(range) => {
            let node = ctx
                .index
                .commit_node(commit_id)
                .await
                .map_err(index_err_to_revset_err)?;
            Ok(range.contains(&u32::try_from(node.parents.len()).unwrap_or(u32::MAX)))
        }
        LeafPredicate::Description(matcher) => {
            let commit = load_commit_for_predicate(ctx, commit_id, prefetched, commit_slot).await?;
            Ok(matcher.is_match(commit.description()))
        }
        LeafPredicate::Subject(matcher) => {
            let commit = load_commit_for_predicate(ctx, commit_id, prefetched, commit_slot).await?;
            Ok(matcher.is_match(commit.description().lines().next().unwrap_or_default()))
        }
        LeafPredicate::AuthorName(matcher) => {
            let commit = load_commit_for_predicate(ctx, commit_id, prefetched, commit_slot).await?;
            Ok(matcher.is_match(&commit.author().name))
        }
        LeafPredicate::AuthorEmail(matcher) => {
            let commit = load_commit_for_predicate(ctx, commit_id, prefetched, commit_slot).await?;
            Ok(matcher.is_match(&commit.author().email))
        }
        LeafPredicate::AuthorDate(pat) => {
            let commit = load_commit_for_predicate(ctx, commit_id, prefetched, commit_slot).await?;
            Ok(pat.matches(&commit.author().timestamp))
        }
        LeafPredicate::CommitterName(matcher) => {
            let commit = load_commit_for_predicate(ctx, commit_id, prefetched, commit_slot).await?;
            Ok(matcher.is_match(&commit.committer().name))
        }
        LeafPredicate::CommitterEmail(matcher) => {
            let commit = load_commit_for_predicate(ctx, commit_id, prefetched, commit_slot).await?;
            Ok(matcher.is_match(&commit.committer().email))
        }
        LeafPredicate::CommitterDate(pat) => {
            let commit = load_commit_for_predicate(ctx, commit_id, prefetched, commit_slot).await?;
            Ok(pat.matches(&commit.committer().timestamp))
        }
        LeafPredicate::File(matcher) => {
            let commit = load_commit_for_predicate(ctx, commit_id, prefetched, commit_slot)
                .await?
                .clone();
            has_diff_from_parent(
                &ctx.store,
                &ctx.index,
                &ctx.budget,
                &commit,
                matcher.as_ref(),
                &ctx.diff_budget,
            )
            .await
        }
        LeafPredicate::DiffLines { text, files, side } => {
            let commit = load_commit_for_predicate(ctx, commit_id, prefetched, commit_slot)
                .await?
                .clone();
            matches_diff_from_parent(
                &ctx.store,
                &ctx.index,
                &ctx.budget,
                &commit,
                text,
                files.as_ref(),
                *side,
                &ctx.diff_budget,
            )
            .await
        }
        LeafPredicate::HasConflict => {
            let commit = load_commit_for_predicate(ctx, commit_id, prefetched, commit_slot).await?;
            Ok(commit.has_conflict())
        }
        LeafPredicate::Signed => {
            let commit = get_commit_with_deadline(&ctx.store, commit_id).await?;
            Ok(commit.is_signed())
        }
        LeafPredicate::Extension(ext) => {
            let commit = get_commit_with_deadline(&ctx.store, commit_id).await?;
            Ok(ext.matches_commit(&commit))
        }
        LeafPredicate::Divergent(change_id_index) => {
            let node = ctx
                .index
                .commit_node(commit_id)
                .await
                .map_err(index_err_to_revset_err)?;
            change_id_index
                .is_commit_divergent(&ctx.budget, commit_id, &node.change_id)
                .await
                .map_err(index_err_to_revset_err)
        }
        LeafPredicate::Set(handle) => handle.contains(commit_id).await,
    }
}

pub(super) async fn eval_compiled_predicate(
    ctx: &RevsetContext,
    pred: &CompiledPredicate,
    commit_id: &CommitId,
    prefetched: Option<&HashMap<CommitId, PrefetchedCommit>>,
    commit_slot: &mut Option<JjCommit>,
) -> Result<bool, RevsetEvaluationError> {
    enum Cont<'a> {
        Not,
        UnionRight(&'a CompiledPredicate),
        IntersectionRight(&'a CompiledPredicate),
    }

    let mut stack: Vec<Cont<'_>> = Vec::new();
    let mut curr = pred;
    loop {
        ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
        let mut val = match curr {
            CompiledPredicate::NotIn(inner) => {
                stack.push(Cont::Not);
                curr = inner;
                continue;
            }
            CompiledPredicate::Union(p1, p2) => {
                stack.push(Cont::UnionRight(p2));
                curr = p1;
                continue;
            }
            CompiledPredicate::Intersection(p1, p2) => {
                stack.push(Cont::IntersectionRight(p2));
                curr = p1;
                continue;
            }
            CompiledPredicate::Leaf(leaf) => {
                eval_leaf_predicate(ctx, leaf, commit_id, prefetched, commit_slot).await?
            }
        };
        loop {
            match stack.pop() {
                None => return Ok(val),
                Some(Cont::Not) => val = !val,
                Some(Cont::UnionRight(p2)) => {
                    if !val {
                        curr = p2;
                        break;
                    }
                }
                Some(Cont::IntersectionRight(p2)) => {
                    if val {
                        curr = p2;
                        break;
                    }
                }
            }
        }
    }
}

/// Candidate source for adaptive `FilterWithin` batching whose speculative pulls cannot
/// unboundedly drain `IndexWalkBudget` past `speculative_visit_floor`.
enum FilterCandidates {
    /// Materialized into an in-memory `Vec<StreamEvent>` on the first `next()` call; subsequent
    /// speculative pulls consume 0 walk visits.
    MaterializedAfterFirst(EventStream),
    /// `Ancestors` or `Range` with `GENERATION_RANGE_FULL`, driven step-by-step so speculative
    /// pulls stop before expanding `unwanted_heap`, fetching wide merges, or crossing the floor.
    AncestorsFull(Box<AncestorsWalkState>),
}

impl FilterCandidates {
    async fn next_required(&mut self) -> Result<AncestorsStepOutcome, RevsetEvaluationError> {
        match self {
            Self::MaterializedAfterFirst(stream) => match stream.next().await {
                Some(Ok(ev)) => Ok(AncestorsStepOutcome::Item(ev)),
                Some(Err(err)) => Err(err),
                None => Ok(AncestorsStepOutcome::Done),
            },
            Self::AncestorsFull(walk) => walk.next_step(None).await,
        }
    }

    async fn next_speculative(
        &mut self,
        speculative_visit_floor: usize,
    ) -> Result<AncestorsStepOutcome, RevsetEvaluationError> {
        match self {
            Self::MaterializedAfterFirst(stream) => match stream.next().await {
                Some(Ok(ev)) => Ok(AncestorsStepOutcome::Item(ev)),
                Some(Err(err)) => Err(err),
                None => Ok(AncestorsStepOutcome::Done),
            },
            Self::AncestorsFull(walk) => walk.next_step(Some(speculative_visit_floor)).await,
        }
    }
}

/// Classifies `candidates_expr` for adaptive commit-proto batching.
///
/// Expressions whose `next()` can perform unbounded internal walks per emitted commit
/// (`Intersection`, `Difference`, `FilterWithin`, `Forks`, `Coalesce`, `Union`, or
/// generation-ranged `Ancestors`/`Range`) return `Err(expr)` so `eval_filter_within_stream`
/// evaluates them one candidate at a time without speculative lookahead.
fn classify_batched_candidates(
    ctx: &RevsetContext,
    candidates_expr: ResolvedExpression,
) -> Result<FilterCandidates, ResolvedExpression> {
    match candidates_expr {
        ResolvedExpression::Ancestors {
            heads,
            generation,
            parents_range,
        } if generation == GENERATION_RANGE_FULL => Ok(FilterCandidates::AncestorsFull(Box::new(
            AncestorsWalkState::new_init(ctx.clone(), None, *heads, generation, parents_range),
        ))),
        ResolvedExpression::Range {
            roots,
            heads,
            generation,
            parents_range,
        } if generation == GENERATION_RANGE_FULL => Ok(FilterCandidates::AncestorsFull(Box::new(
            AncestorsWalkState::new_init(
                ctx.clone(),
                Some(*roots),
                *heads,
                generation,
                parents_range,
            ),
        ))),
        expr @ (ResolvedExpression::Commits(_)
        | ResolvedExpression::DagRange { .. }
        | ResolvedExpression::Reachable { .. }
        | ResolvedExpression::Heads(_)
        | ResolvedExpression::HeadsRange { .. }
        | ResolvedExpression::Roots(_)
        | ResolvedExpression::ForkPoint(_)
        | ResolvedExpression::MergePoint { .. }
        | ResolvedExpression::Bisect(_)
        | ResolvedExpression::HasSize { .. }
        | ResolvedExpression::Latest { .. }) => Ok(FilterCandidates::MaterializedAfterFirst(
            eval_expr_stream(ctx.clone(), expr),
        )),
        other @ (ResolvedExpression::Ancestors { .. }
        | ResolvedExpression::Range { .. }
        | ResolvedExpression::Forks { .. }
        | ResolvedExpression::Coalesce(_, _)
        | ResolvedExpression::Union(_, _)
        | ResolvedExpression::Intersection(_, _)
        | ResolvedExpression::Difference(_, _)
        | ResolvedExpression::FilterWithin { .. }) => Err(other),
    }
}

fn eval_filter_within_unbatched(
    ctx: RevsetContext,
    candidates: EventStream,
    compiled: CompiledPredicate,
) -> EventStream {
    stream::try_unfold(
        (ctx, candidates, compiled),
        |(ctx, mut candidates, compiled)| async move {
            while let Some(ev) = candidates.next().await {
                let ev = ev?;
                let mut commit_slot = None;
                if eval_compiled_predicate(&ctx, &compiled, ev.commit_id(), None, &mut commit_slot)
                    .await?
                {
                    return Ok(Some((ev, (ctx, candidates, compiled))));
                }
            }
            Ok(None)
        },
    )
    .boxed_local()
}

pub(super) fn eval_filter_within_stream(
    ctx: RevsetContext,
    candidates_expr: ResolvedExpression,
    predicate: ResolvedPredicateExpression,
) -> EventStream {
    let compiled = compile_predicate(&ctx, &predicate);
    if !predicate_needs_commit_proto(&compiled) {
        let candidates = eval_expr_stream(ctx.clone(), candidates_expr);
        return eval_filter_within_unbatched(ctx, candidates, compiled);
    }
    let candidates = match classify_batched_candidates(&ctx, candidates_expr) {
        Ok(candidates) => candidates,
        Err(unbounded_expr) => {
            let candidates = eval_expr_stream(ctx.clone(), unbounded_expr);
            return eval_filter_within_unbatched(ctx, candidates, compiled);
        }
    };

    struct BatchedFilterState {
        ctx: RevsetContext,
        candidates: FilterCandidates,
        compiled: CompiledPredicate,
        predicate_charges_budget: bool,
        batch_size: usize,
        pending: VecDeque<StreamEvent>,
        prefetched: HashMap<CommitId, PrefetchedCommit>,
        pending_err: Option<RevsetEvaluationError>,
        candidates_done: bool,
    }

    let predicate_charges_budget = predicate_charges_walk_budget(&compiled);
    let state = BatchedFilterState {
        ctx,
        candidates,
        compiled,
        predicate_charges_budget,
        batch_size: 1,
        pending: VecDeque::new(),
        prefetched: HashMap::new(),
        pending_err: None,
        candidates_done: false,
    };

    stream::try_unfold(state, |mut st| async move {
        loop {
            while let Some(ev) = st.pending.pop_front() {
                ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
                let mut commit_slot = None;
                let matched = eval_compiled_predicate(
                    &st.ctx,
                    &st.compiled,
                    ev.commit_id(),
                    (!st.prefetched.is_empty()).then_some(&st.prefetched),
                    &mut commit_slot,
                )
                .await?;
                if matched {
                    st.batch_size = 1;
                    return Ok(Some((ev, st)));
                }
            }

            st.prefetched.clear();
            if let Some(err) = st.pending_err.take() {
                return Err(err);
            }
            if st.candidates_done {
                return Ok(None);
            }

            let remaining_before = st.ctx.budget.remaining_total_visits();
            let max_walk = st.ctx.budget.max_walk_commits();
            let headroom = remaining_before.min(max_walk);
            let (target_batch, visit_reserve) = if st.predicate_charges_budget {
                if headroom < FILTER_PREFETCH_BUDGET_PRED_MIN_HEADROOM {
                    (1, remaining_before)
                } else {
                    let max_speculative = remaining_before / 4;
                    let target = st
                        .batch_size
                        .min(max_speculative)
                        .min(max_walk)
                        .clamp(1, FILTER_PREFETCH_MAX_BATCH);
                    (target, remaining_before.saturating_sub(max_speculative))
                }
            } else {
                let max_speculative = remaining_before / 2;
                let target = st
                    .batch_size
                    .min(max_speculative)
                    .min(max_walk)
                    .clamp(1, FILTER_PREFETCH_MAX_BATCH);
                (target, remaining_before.saturating_sub(max_speculative))
            };

            let mut speculative_visit_floor = visit_reserve;
            while st.pending.len() < target_batch {
                let is_first = st.pending.is_empty();
                let step = if is_first {
                    st.candidates.next_required().await
                } else {
                    st.candidates
                        .next_speculative(speculative_visit_floor)
                        .await
                };
                match step {
                    Ok(AncestorsStepOutcome::Item(ev)) => {
                        st.pending.push_back(ev);
                        if is_first {
                            let remaining_after_first = st.ctx.budget.remaining_total_visits();
                            if st.predicate_charges_budget
                                && remaining_after_first.min(max_walk)
                                    < FILTER_PREFETCH_BUDGET_PRED_MIN_HEADROOM
                            {
                                break;
                            }
                            let speculative_slots = target_batch.saturating_sub(1);
                            let batch_floor = remaining_after_first
                                .saturating_sub(speculative_slots.saturating_mul(2));
                            speculative_visit_floor = visit_reserve.max(batch_floor);
                        }
                    }
                    Ok(AncestorsStepOutcome::SpeculativeBudgetReached) => break,
                    Ok(AncestorsStepOutcome::Done) => {
                        st.candidates_done = true;
                        break;
                    }
                    Err(err) => {
                        st.pending_err = Some(err);
                        st.candidates_done = true;
                        break;
                    }
                }
            }

            if st.pending.is_empty() {
                if let Some(err) = st.pending_err.take() {
                    return Err(err);
                }
                return Ok(None);
            }

            if st.pending.len() >= 2 {
                let batch_ids: Vec<CommitId> =
                    st.pending.iter().map(|ev| ev.commit_id().clone()).collect();
                st.prefetched = st
                    .ctx
                    .index
                    .fetch_commits_batch_for_filter(&st.ctx.store, &batch_ids)
                    .await?;
            }

            st.batch_size = st
                .batch_size
                .saturating_mul(4)
                .min(FILTER_PREFETCH_MAX_BATCH);
        }
    })
    .boxed_local()
}

struct BoundedTreeDiffEntry {
    path: RepoPathBuf,
    before: MergedTreeValue,
    after: MergedTreeValue,
}

enum TreeDiffWorkItem {
    Leaf(BoundedTreeDiffEntry),
    Dir {
        dir: RepoPathBuf,
        before: MergedTreeValue,
        after: MergedTreeValue,
    },
}

/// Iterative, strictly read-only, budget- and deadline-bounded equivalent of `MergedTree::diff`.
///
/// Traverses subtrees in lexicographic pre-order matching `jj_lib`'s `TreeDiffStreamImpl` +
/// `stream_without_trees`, charging [`RevsetDiffBudget::charge_tree_read`] before every unique
/// non-empty `store.get_tree` call and [`RevsetDiffBudget::charge_diff_entry`] on every emitted
/// differing leaf entry (including non-blob entries such as `GitSubmodule` and non-file conflicts).
struct BoundedTreeDiff<'a> {
    store: &'a Arc<JjStore>,
    matcher: &'a dyn Matcher,
    budget: &'a RevsetDiffBudget,
    stack: Vec<TreeDiffWorkItem>,
}

impl<'a> BoundedTreeDiff<'a> {
    fn new(
        store: &'a Arc<JjStore>,
        from_tree: &MergedTree,
        to_tree: &MergedTree,
        matcher: &'a dyn Matcher,
        budget: &'a RevsetDiffBudget,
    ) -> Self {
        let mut stack = Vec::new();
        let from_root = from_tree
            .tree_ids()
            .map(|id| Some(TreeValue::Tree(id.clone())));
        let to_root = to_tree
            .tree_ids()
            .map(|id| Some(TreeValue::Tree(id.clone())));
        let root = RepoPathBuf::root();
        if from_root != to_root && !matcher.visit(&root).is_nothing() {
            stack.push(TreeDiffWorkItem::Dir {
                dir: root,
                before: from_root,
                after: to_root,
            });
        }
        Self {
            store,
            matcher,
            budget,
            stack,
        }
    }

    async fn next(&mut self) -> Result<Option<BoundedTreeDiffEntry>, RevsetEvaluationError> {
        while let Some(item) = self.stack.pop() {
            ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
            match item {
                TreeDiffWorkItem::Leaf(entry) => {
                    self.budget.charge_diff_entry(&entry.path)?;
                    return Ok(Some(entry));
                }
                TreeDiffWorkItem::Dir { dir, before, after } => {
                    let mut loaded = HashMap::new();
                    let trees1 =
                        load_trees_bounded(self.store, &dir, &before, &mut loaded, self.budget)
                            .await?;
                    let trees2 =
                        load_trees_bounded(self.store, &dir, &after, &mut loaded, self.budget)
                            .await?;

                    let left_entries = collect_tree_entries(&trees1);
                    let right_entries = collect_tree_entries(&trees2);
                    let mut i = 0usize;
                    let mut j = 0usize;
                    let mut children = Vec::new();

                    while i < left_entries.len() || j < right_entries.len() {
                        let (basename, diff_before, diff_after) =
                            match (left_entries.get(i), right_entries.get(j)) {
                                (Some((l_name, l_val)), Some((r_name, r_val))) => {
                                    match l_name.cmp(r_name) {
                                        Ordering::Less => {
                                            i += 1;
                                            (*l_name, l_val.clone(), Merge::absent())
                                        }
                                        Ordering::Greater => {
                                            j += 1;
                                            (*r_name, Merge::absent(), r_val.clone())
                                        }
                                        Ordering::Equal => {
                                            i += 1;
                                            j += 1;
                                            (*l_name, l_val.clone(), r_val.clone())
                                        }
                                    }
                                }
                                (Some((l_name, l_val)), None) => {
                                    i += 1;
                                    (*l_name, l_val.clone(), Merge::absent())
                                }
                                (None, Some((r_name, r_val))) => {
                                    j += 1;
                                    (*r_name, Merge::absent(), r_val.clone())
                                }
                                (None, None) => break,
                            };
                        if diff_before == diff_after {
                            continue;
                        }

                        let path = dir.join(basename);
                        let tree_before = diff_before.is_tree();
                        let tree_after = diff_after.is_tree();
                        let tree_matches =
                            (tree_before || tree_after) && !self.matcher.visit(&path).is_nothing();
                        let file_matches =
                            (!tree_before || !tree_after) && self.matcher.matches(&path);

                        let before =
                            if (tree_before && tree_matches) || (!tree_before && file_matches) {
                                diff_before
                            } else {
                                Merge::absent()
                            };
                        let after = if (tree_after && tree_matches) || (!tree_after && file_matches)
                        {
                            diff_after
                        } else {
                            Merge::absent()
                        };
                        if before.is_absent() && after.is_absent() {
                            continue;
                        }

                        if file_matches || self.matcher.matches(&path) {
                            let leaf_before = if before.is_tree() {
                                Merge::absent()
                            } else {
                                before.cloned()
                            };
                            let leaf_after = if after.is_tree() {
                                Merge::absent()
                            } else {
                                after.cloned()
                            };
                            if leaf_before.is_present() || leaf_after.is_present() {
                                children.push(TreeDiffWorkItem::Leaf(BoundedTreeDiffEntry {
                                    path: path.clone(),
                                    before: leaf_before,
                                    after: leaf_after,
                                }));
                            }
                        }

                        if tree_matches {
                            children.push(TreeDiffWorkItem::Dir {
                                dir: path,
                                before: before.cloned(),
                                after: after.cloned(),
                            });
                        }
                    }

                    self.stack.extend(children.into_iter().rev());
                }
            }
        }
        Ok(None)
    }
}

async fn load_trees_bounded(
    store: &Arc<JjStore>,
    dir: &RepoPath,
    values: &MergedTreeValue,
    loaded: &mut HashMap<TreeId, Tree>,
    budget: &RevsetDiffBudget,
) -> Result<Merge<Tree>, RevsetEvaluationError> {
    // jj-lib 0.48: a merge whose non-tree terms cancel out is a tree merge (`is_tree()`), and
    // `to_tree_id_merge` maps the canceled terms to `None`, as jj-lib's own tree diff does.
    let Some(tree_id_merge) = values.to_tree_id_merge() else {
        return Ok(Merge::resolved(Tree::empty(
            Arc::clone(store),
            dir.to_owned(),
        )));
    };
    let mut trees = Vec::with_capacity(tree_id_merge.as_slice().len());
    for opt_id in tree_id_merge.as_slice() {
        match opt_id {
            None => trees.push(Tree::empty(Arc::clone(store), dir.to_owned())),
            Some(id) if id == store.empty_tree_id() => {
                trees.push(Tree::empty(Arc::clone(store), dir.to_owned()));
            }
            Some(id) => {
                if let Some(tree) = loaded.get(id) {
                    trees.push(tree.clone());
                } else {
                    ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
                    budget.charge_tree_read(dir)?;
                    let tree = await_with_rpc_deadline(
                        "revset diff read_tree",
                        store.get_tree(dir.to_owned(), id),
                    )
                    .await?
                    .map_err(RevsetEvaluationError::Backend)?;
                    loaded.insert(id.clone(), tree.clone());
                    trees.push(tree);
                }
            }
        }
    }
    Ok(Merge::from_vec(trees))
}

/// Iterates `(name, values)` pairs of unresolved `trees` non-recursively. Same algorithm as
/// jj-lib's crate-private `merged_tree::all_merged_tree_entries`, built only on public APIs.
/// Kept here on purpose: jj-lib's public `MergedTree::diff` reads subtrees itself, which would
/// bypass the walk budget and RPC deadline this filter charges before every tree read.
fn all_merged_tree_entries(
    trees: &Merge<Tree>,
) -> impl Iterator<Item = (&RepoPathComponent, MergedTreeVal<'_>)> {
    let mut entries_iters: Vec<_> = trees
        .iter()
        .map(|tree| tree.entries_non_recursive().peekable())
        .collect();
    std::iter::from_fn(move || {
        let next_name = entries_iters
            .iter_mut()
            .filter_map(|iter| iter.peek())
            .map(|entry| entry.name())
            .min()?;
        let values: jj_lib::merge::MergeBuilder<_> = entries_iters
            .iter_mut()
            .map(|iter| {
                let entry = iter.next_if(|entry| entry.name() == next_name)?;
                Some(entry.value())
            })
            .collect();
        Some((next_name, values.build()))
    })
}

fn collect_tree_entries(trees: &Merge<Tree>) -> Vec<(&RepoPathComponent, MergedTreeVal<'_>)> {
    if let Some(tree) = trees.as_resolved() {
        tree.entries_non_recursive()
            .map(|entry| (entry.name(), Merge::normal(entry.value())))
            .collect()
    } else {
        let same_change = trees.first().store().merge_options().same_change;
        all_merged_tree_entries(trees)
            .map(|(name, values)| {
                let values = match values.resolve_trivial(same_change) {
                    Some(resolved) => Merge::resolved(*resolved),
                    None => values,
                };
                (name, values)
            })
            .collect()
    }
}

enum ResolvedBefore {
    /// `before` resolved without writing anything or stayed unresolved without reading blobs.
    TreeValue(MergedTreeValue),
    /// `before` was a file-only conflict merged strictly in memory (zero `store.write_file`).
    MergedFile {
        content: Vec<u8>,
        executable: bool,
        copy_id: CopyId,
    },
    /// `before` was a file-only conflict whose in-memory merge did not resolve. Retains the
    /// original value for equality checks plus already-read blobs to avoid duplicate reads.
    UnresolvedFileConflict {
        original: MergedTreeValue,
        cached_blobs: HashMap<FileId, Vec<u8>>,
    },
}

async fn read_blob_bounded(
    store: &JjStore,
    path: &RepoPath,
    file_id: &FileId,
    side_remaining: &mut usize,
    budget: &RevsetDiffBudget,
) -> Result<Vec<u8>, RevsetEvaluationError> {
    ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
    budget.charge_file_read(path)?;
    let total_remaining = budget.remaining_total();
    let allowed = (*side_remaining).min(total_remaining);
    let reader = await_with_rpc_deadline("revset diff read_file", store.read_file(path, file_id))
        .await?
        .map_err(RevsetEvaluationError::Backend)?;
    let read_limit = u64::try_from(allowed).unwrap_or(u64::MAX).saturating_add(1);
    let mut content = Vec::new();
    await_with_rpc_deadline(
        "revset diff read_file stream",
        reader.take(read_limit).read_to_end(&mut content),
    )
    .await?
    .map_err(|err| {
        RevsetEvaluationError::Backend(BackendError::ReadFile {
            path: path.to_owned(),
            id: file_id.clone(),
            source: err.into(),
        })
    })?;
    if content.len() > *side_remaining {
        return Err(RevsetEvaluationError::Other(Box::new(
            StoreError::ResourceExhausted(format!(
                "revset diff side input at {} exceeded per-side limit of {} bytes",
                path.as_internal_file_string(),
                budget.limits.side_cap
            )),
        )));
    }
    if content.len() > total_remaining {
        return Err(RevsetEvaluationError::Other(Box::new(
            StoreError::ResourceExhausted(format!(
                "revset diff exceeded total input budget of {} bytes at {}",
                budget.limits.total_cap,
                path.as_internal_file_string()
            )),
        )));
    }
    budget.charge_bytes(content.len(), path)?;
    *side_remaining = side_remaining.saturating_sub(content.len());
    Ok(content)
}

async fn read_blob_bounded_allow_access_denied(
    store: &JjStore,
    path: &RepoPath,
    file_id: &FileId,
    side_remaining: &mut usize,
    budget: &RevsetDiffBudget,
) -> Result<Option<Vec<u8>>, RevsetEvaluationError> {
    match read_blob_bounded(store, path, file_id, side_remaining, budget).await {
        Ok(content) => Ok(Some(content)),
        Err(RevsetEvaluationError::Backend(BackendError::ReadAccessDenied { .. })) => Ok(None),
        Err(err) => Err(err),
    }
}

/// Streams `file_id` in bounded chunks and returns `Ok(true)` iff its exact bytes equal
/// `expected`. Stops immediately on the first differing byte or as soon as the stream exceeds
/// `expected.len()`, never failing on `side_cap` when `file_id` is larger than `expected`.
async fn blob_equals_bytes_bounded(
    store: &JjStore,
    path: &RepoPath,
    file_id: &FileId,
    expected: &[u8],
    budget: &RevsetDiffBudget,
) -> Result<bool, RevsetEvaluationError> {
    ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
    budget.charge_file_read(path)?;
    let mut reader =
        await_with_rpc_deadline("revset diff read_file", store.read_file(path, file_id))
            .await?
            .map_err(RevsetEvaluationError::Backend)?;

    let mut offset = 0usize;
    let mut buf = [0u8; 8192];
    loop {
        let remaining_expected = expected.len() - offset;
        let max_read = buf
            .len()
            .min(remaining_expected.saturating_add(1))
            .min(budget.remaining_total().saturating_add(1));
        let n = await_with_rpc_deadline(
            "revset diff read_file chunk",
            reader.read(&mut buf[..max_read]),
        )
        .await?
        .map_err(|err| {
            RevsetEvaluationError::Backend(BackendError::ReadFile {
                path: path.to_owned(),
                id: file_id.clone(),
                source: err.into(),
            })
        })?;
        if n == 0 {
            return Ok(offset == expected.len());
        }
        budget.charge_bytes(n, path)?;
        if n > remaining_expected {
            return Ok(false);
        }
        if buf[..n] != expected[offset..offset + n] {
            return Ok(false);
        }
        offset += n;
    }
}

/// Strictly read-only, bounded equivalent of `jj_lib::tree_merge::resolve_file_values`.
/// Never calls `store.write_file`; clean file conflict merges are returned in memory.
async fn resolve_before_read_only(
    store: &JjStore,
    path: &RepoPath,
    before: MergedTreeValue,
    budget: &RevsetDiffBudget,
) -> Result<ResolvedBefore, RevsetEvaluationError> {
    let options = store.merge_options();
    if let Some(resolved) = before.resolve_trivial(options.same_change) {
        return Ok(ResolvedBefore::TreeValue(Merge::resolved(resolved.clone())));
    }

    enum FileMergePlan {
        Unresolvable,
        TrivialFile(TreeValue),
        NeedsContentMerge {
            file_ids: Merge<FileId>,
            executable: bool,
            copy_id: CopyId,
        },
    }

    let plan = {
        let simplified = before.map(|v| v.as_ref()).simplify();
        budget.check_conflict_terms(simplified.as_slice().len(), path)?;

        if let (Ok(file_id_conflict), Ok(executable_conflict), Ok(copy_id_conflict)) = (
            simplified.try_map(|term| match term {
                Some(TreeValue::File { id, .. }) => Ok(id),
                _ => Err(()),
            }),
            simplified.try_map(|term| match term {
                Some(TreeValue::File { executable, .. }) => Ok(executable),
                _ => Err(()),
            }),
            simplified.try_map(|term| match term {
                Some(TreeValue::File { copy_id, .. }) => Ok(copy_id),
                _ => Err(()),
            }),
        ) && let Some(&&executable) = executable_conflict.resolve_trivial(SameChange::Accept)
            && let Some(&copy_id) = copy_id_conflict.resolve_trivial(SameChange::Accept)
        {
            if let Some(&resolved_file_id) = file_id_conflict.resolve_trivial(options.same_change) {
                FileMergePlan::TrivialFile(TreeValue::File {
                    id: resolved_file_id.clone(),
                    executable,
                    copy_id: copy_id.clone(),
                })
            } else {
                FileMergePlan::NeedsContentMerge {
                    file_ids: file_id_conflict.simplify().map(|id| (*id).clone()),
                    executable,
                    copy_id: copy_id.clone(),
                }
            }
        } else {
            FileMergePlan::Unresolvable
        }
    };

    let (file_id_conflict, executable, copy_id) = match plan {
        FileMergePlan::Unresolvable => return Ok(ResolvedBefore::TreeValue(before)),
        FileMergePlan::TrivialFile(val) => {
            return Ok(ResolvedBefore::TreeValue(Merge::normal(val)));
        }
        FileMergePlan::NeedsContentMerge {
            file_ids,
            executable,
            copy_id,
        } => (file_ids, executable, copy_id),
    };
    budget.check_conflict_terms(file_id_conflict.as_slice().len(), path)?;

    let mut side_remaining = budget.limits.side_cap;
    let mut cached_blobs: HashMap<FileId, Vec<u8>> = HashMap::new();
    for fid in file_id_conflict.as_slice() {
        if let Some(existing) = cached_blobs.get(fid) {
            if existing.len() > side_remaining {
                return Err(RevsetEvaluationError::Other(Box::new(
                    StoreError::ResourceExhausted(format!(
                        "revset diff conflict at {} exceeded per-side limit of {} bytes",
                        path.as_internal_file_string(),
                        budget.limits.side_cap
                    )),
                )));
            }
            side_remaining = side_remaining.saturating_sub(existing.len());
        } else {
            let bytes = read_blob_bounded(store, path, fid, &mut side_remaining, budget).await?;
            cached_blobs.insert(fid.clone(), bytes);
        }
    }

    let merged_content = {
        let contents = file_id_conflict.map(|fid| cached_blobs[fid].as_slice());
        files::try_merge(&contents, options)
    };
    if let Some(merged_content) = merged_content {
        Ok(ResolvedBefore::MergedFile {
            content: merged_content.into(),
            executable,
            copy_id,
        })
    } else {
        Ok(ResolvedBefore::UnresolvedFileConflict {
            original: before,
            cached_blobs,
        })
    }
}

async fn materialize_value_bytes_bounded(
    store: &JjStore,
    path: &RepoPath,
    value: MergedTreeValue,
    cached_blobs: Option<&HashMap<FileId, Vec<u8>>>,
    budget: &RevsetDiffBudget,
) -> Result<Merge<Vec<u8>>, RevsetEvaluationError> {
    let empty = || Merge::resolved(Vec::new());
    match value.into_resolved() {
        Ok(None) => Ok(empty()),
        Ok(Some(TreeValue::File { id, .. })) => {
            if let Some(bytes) = cached_blobs.and_then(|c| c.get(&id)) {
                return Ok(Merge::resolved(bytes.clone()));
            }
            let mut side_remaining = budget.limits.side_cap;
            match read_blob_bounded_allow_access_denied(
                store,
                path,
                &id,
                &mut side_remaining,
                budget,
            )
            .await?
            {
                Some(bytes) => Ok(Merge::resolved(bytes)),
                None => Ok(empty()),
            }
        }
        Ok(Some(TreeValue::Symlink(id))) => {
            ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
            budget.charge_file_read(path)?;
            match await_with_rpc_deadline("revset diff read_symlink", store.read_symlink(path, &id))
                .await?
            {
                Ok(target) => {
                    let bytes = target.into_bytes();
                    if bytes.len() > budget.limits.side_cap {
                        return Err(RevsetEvaluationError::Other(Box::new(
                            StoreError::ResourceExhausted(format!(
                                "revset diff symlink target at {} exceeded per-side limit of {} bytes",
                                path.as_internal_file_string(),
                                budget.limits.side_cap
                            )),
                        )));
                    }
                    budget.charge_bytes(bytes.len(), path)?;
                    Ok(Merge::resolved(bytes))
                }
                Err(BackendError::ReadAccessDenied { .. }) => Ok(empty()),
                Err(err) => Err(RevsetEvaluationError::Backend(err)),
            }
        }
        Ok(Some(TreeValue::GitSubmodule(_))) => Ok(empty()),
        Ok(Some(TreeValue::Tree(id))) => Err(RevsetEvaluationError::Backend(BackendError::Other(
            StoreError::Corruption(format!(
                "unexpected tree {} in diff at path {}",
                id.hex(),
                path.as_internal_file_string()
            ))
            .into(),
        ))),
        Err(conflict) => {
            let (Some(unsimplified_ids), Some(_executable_bits)) =
                (conflict.to_file_id_merge(), conflict.to_executable_merge())
            else {
                return Ok(empty());
            };
            let ids = unsimplified_ids.simplify();
            budget.check_conflict_terms(ids.as_slice().len(), path)?;
            let mut side_remaining = budget.limits.side_cap;
            let mut local_cache: HashMap<FileId, Vec<u8>> = HashMap::new();
            let mut terms = Vec::with_capacity(ids.as_slice().len());
            for term in ids.as_slice() {
                match term {
                    None => terms.push(Vec::new()),
                    Some(fid) => {
                        if let Some(bytes) = cached_blobs.and_then(|c| c.get(fid)) {
                            if bytes.len() > side_remaining {
                                return Err(RevsetEvaluationError::Other(Box::new(
                                    StoreError::ResourceExhausted(format!(
                                        "revset diff conflict at {} exceeded per-side limit of {} bytes",
                                        path.as_internal_file_string(),
                                        budget.limits.side_cap
                                    )),
                                )));
                            }
                            side_remaining = side_remaining.saturating_sub(bytes.len());
                            terms.push(bytes.clone());
                        } else if let Some(bytes) = local_cache.get(fid) {
                            if bytes.len() > side_remaining {
                                return Err(RevsetEvaluationError::Other(Box::new(
                                    StoreError::ResourceExhausted(format!(
                                        "revset diff conflict at {} exceeded per-side limit of {} bytes",
                                        path.as_internal_file_string(),
                                        budget.limits.side_cap
                                    )),
                                )));
                            }
                            side_remaining = side_remaining.saturating_sub(bytes.len());
                            terms.push(bytes.clone());
                        } else {
                            let Some(bytes) = read_blob_bounded_allow_access_denied(
                                store,
                                path,
                                fid,
                                &mut side_remaining,
                                budget,
                            )
                            .await?
                            else {
                                return Ok(empty());
                            };
                            local_cache.insert(fid.clone(), bytes.clone());
                            terms.push(bytes);
                        }
                    }
                }
            }
            Ok(Merge::from_vec(terms))
        }
    }
}

async fn has_diff_from_parent(
    store: &Arc<JjStore>,
    index: &ServerIndex,
    budget: &IndexWalkBudget,
    commit: &JjCommit,
    matcher: &dyn Matcher,
    diff_budget: &RevsetDiffBudget,
) -> Result<bool, RevsetEvaluationError> {
    let parents = await_with_rpc_deadline("revset diff commit parents", commit.parents()).await??;
    if let [parent] = parents.as_slice() {
        let unchanged = commit.tree_ids() == parent.tree_ids();
        if matcher.visit(RepoPath::root()) == Visit::AllRecursively {
            return Ok(!unchanged);
        } else if unchanged {
            return Ok(false);
        }
    }

    let from_tree = await_with_rpc_deadline(
        "revset diff merge parent trees",
        with_index_walk_budget(
            budget.clone(),
            merge_commit_trees_no_resolve(store, index, &parents),
        ),
    )
    .await??;
    let to_tree = commit.tree();
    let mut tree_diff = BoundedTreeDiff::new(store, &from_tree, &to_tree, matcher, diff_budget);
    while let Some(entry) = tree_diff.next().await? {
        match resolve_before_read_only(store, &entry.path, entry.before, diff_budget).await? {
            ResolvedBefore::TreeValue(before) => {
                if before != entry.after {
                    return Ok(true);
                }
            }
            ResolvedBefore::UnresolvedFileConflict { original, .. } => {
                if original != entry.after {
                    return Ok(true);
                }
            }
            ResolvedBefore::MergedFile {
                content,
                executable,
                copy_id,
            } => {
                let changed = match entry.after.as_resolved() {
                    Some(Some(TreeValue::File {
                        id: after_id,
                        executable: after_exec,
                        copy_id: after_copy_id,
                    })) if *after_exec == executable && *after_copy_id == copy_id => {
                        !blob_equals_bytes_bounded(
                            store,
                            &entry.path,
                            after_id,
                            &content,
                            diff_budget,
                        )
                        .await?
                    }
                    _ => true,
                };
                if changed {
                    return Ok(true);
                }
            }
        }
    }
    Ok(false)
}

#[allow(clippy::too_many_arguments)]
async fn matches_diff_from_parent(
    store: &Arc<JjStore>,
    index: &ServerIndex,
    budget: &IndexWalkBudget,
    commit: &JjCommit,
    text_matcher: &StringMatcher,
    files_matcher: &dyn Matcher,
    side: DiffMatchSide,
    diff_budget: &RevsetDiffBudget,
) -> Result<bool, RevsetEvaluationError> {
    let parents = await_with_rpc_deadline("revset diff commit parents", commit.parents()).await??;
    let from_tree = await_with_rpc_deadline(
        "revset diff merge parent trees",
        with_index_walk_budget(
            budget.clone(),
            merge_commit_trees_no_resolve(store, index, &parents),
        ),
    )
    .await??;
    let to_tree = commit.tree();
    let mut tree_diff =
        BoundedTreeDiff::new(store, &from_tree, &to_tree, files_matcher, diff_budget);
    while let Some(entry) = tree_diff.next().await? {
        let (left_contents, right_contents) =
            match resolve_before_read_only(store, &entry.path, entry.before, diff_budget).await? {
                ResolvedBefore::TreeValue(before) => {
                    if before == entry.after {
                        continue;
                    }
                    // Mode-only or copy-id-only change (`chmod +x`): identical blob content
                    // produces zero line diffs, so skip reading both sides.
                    if let (
                        Some(Some(TreeValue::File { id: before_id, .. })),
                        Some(Some(TreeValue::File { id: after_id, .. })),
                    ) = (before.as_resolved(), entry.after.as_resolved())
                        && before_id == after_id
                    {
                        continue;
                    }
                    let left = materialize_value_bytes_bounded(
                        store,
                        &entry.path,
                        before,
                        None,
                        diff_budget,
                    )
                    .await?;
                    let right = materialize_value_bytes_bounded(
                        store,
                        &entry.path,
                        entry.after,
                        None,
                        diff_budget,
                    )
                    .await?;
                    (left, right)
                }
                ResolvedBefore::UnresolvedFileConflict {
                    original,
                    cached_blobs,
                } => {
                    if original == entry.after {
                        continue;
                    }
                    let left = materialize_value_bytes_bounded(
                        store,
                        &entry.path,
                        original,
                        Some(&cached_blobs),
                        diff_budget,
                    )
                    .await?;
                    let right = materialize_value_bytes_bounded(
                        store,
                        &entry.path,
                        entry.after,
                        Some(&cached_blobs),
                        diff_budget,
                    )
                    .await?;
                    (left, right)
                }
                ResolvedBefore::MergedFile {
                    content,
                    executable,
                    copy_id,
                } => {
                    let right = match entry.after.as_resolved() {
                        Some(Some(TreeValue::File {
                            id: after_id,
                            executable: after_exec,
                            copy_id: after_copy_id,
                        })) if *after_exec == executable && *after_copy_id == copy_id => {
                            let mut side_remaining = diff_budget.limits.side_cap;
                            match read_blob_bounded_allow_access_denied(
                                store,
                                &entry.path,
                                after_id,
                                &mut side_remaining,
                                diff_budget,
                            )
                            .await?
                            {
                                Some(after_bytes) => {
                                    if content == after_bytes {
                                        continue;
                                    }
                                    Merge::resolved(after_bytes)
                                }
                                None => Merge::resolved(Vec::new()),
                            }
                        }
                        _ => {
                            materialize_value_bytes_bounded(
                                store,
                                &entry.path,
                                entry.after,
                                None,
                                diff_budget,
                            )
                            .await?
                        }
                    };
                    (Merge::resolved(content), right)
                }
            };

        let merge_options = store.merge_options();
        if diff_match_lines(
            &left_contents,
            &right_contents,
            text_matcher,
            merge_options,
            side,
        ) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn diff_match_lines(
    lefts: &Merge<Vec<u8>>,
    rights: &Merge<Vec<u8>>,
    matcher: &StringMatcher,
    merge_options: &MergeOptions,
    side: DiffMatchSide,
) -> bool {
    if side == DiffMatchSide::Either
        && let (Some(left), Some(right)) = (lefts.as_resolved(), rights.as_resolved())
    {
        let left_lines = matcher.match_lines(left);
        let right_lines = matcher.match_lines(right);
        return left_lines.ne(right_lines);
    }

    let collect_matched = |text: &Vec<u8>| -> Vec<u8> {
        let mut buf = Vec::new();
        for line in matcher.match_lines(text) {
            buf.extend_from_slice(line);
        }
        buf
    };
    let lefts = lefts.map(collect_matched);
    let rights = rights.map(collect_matched);
    let lefts = files::merge(&lefts, merge_options);
    let rights = files::merge(&rights, merge_options);
    let diff = ContentDiff::by_line(lefts.iter().chain(rights.iter()));
    let mut hunks = files::conflict_diff_hunks(diff.hunks(), lefts.as_slice().len());
    hunks.any(|hunk| {
        hunk.kind == DiffHunkKind::Different
            && match side {
                DiffMatchSide::Either => true,
                DiffMatchSide::Left => hunk.lefts.iter().any(|lines| !lines.is_empty()),
                DiffMatchSide::Right => hunk.rights.iter().any(|lines| !lines.is_empty()),
            }
    })
}
