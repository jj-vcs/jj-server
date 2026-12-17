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

//! Full `jj_lib` revset evaluation engine over [`ServerIndex`].
//!
//! # Ordering, Pruning, and Budget Invariants
//! Streams revsets lazily in descending `(generation, commit_id)` reverse-topological order
//! whenever generations are strictly monotonic, pruning `DagRange` at `min(gen(roots))` and
//! `Range` via dual-frontier stop sets so `.take(k)` and near-HEAD walks stay O(k). On legacy
//! `generation == 0`, `u64::MAX`, or any non-monotonic edge before ordered emission, disables
//! pruning and falls back to bounded Kahn sorting; post-yield inversions fail closed with
//! [`StoreError::Corruption`]. Threads an explicit [`IndexWalkBudget`] across all walks,
//! enforces upfront ceilings on `latest`, `exactly`, `fork_point`, and `merge_point`, uses
//! cached `CommitGraphNode.committer_timestamp_millis` in `latest()`, and accelerates
//! `ContainingHandle` for `Commits` and monotonic `Ancestors`. Predicate filters live in `filter`.

mod filter;

use std::cell::Cell;
use std::cmp::{Ordering, Reverse};
use std::collections::hash_map::Entry;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::ops::Range;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll};

use async_trait::async_trait;
use futures::future::LocalBoxFuture;
use futures::stream::{self, LocalBoxStream, Stream};
use futures::{StreamExt as _, TryStreamExt as _};
use jj_lib::backend::{BackendError, ChangeId, CommitId, MillisSinceEpoch};
use jj_lib::fileset::FilesetExpression;
use jj_lib::graph::{GraphEdge, GraphNode};
use jj_lib::index::IndexError;
use jj_lib::object_id::ObjectId as _;
use jj_lib::revset::{
    GENERATION_RANGE_FULL, PARENTS_RANGE_FULL, ResolvedExpression, ResolvedPredicateExpression,
    Revset, RevsetContainingFn, RevsetEvaluationError, RevsetFilterPredicate,
};
use jj_lib::store::Store as JjStore;
use jj_lib::str_util::StringExpression;
use tokio::sync::Mutex as AsyncMutex;

use super::{
    CommitGraphNode, GenCommitNode, IndexWalkBudget, IndexWalkBudgetExceeded, ServerIndex,
    is_root_commit_id, is_valid_generation, root_commit_id,
};
use crate::store::StoreError;
pub(super) use filter::PrefetchedCommit;
#[cfg(not(test))]
use filter::RevsetDiffLimits;
use filter::{
    CompiledPredicate, RevsetDiffBudget, compile_predicate, eval_compiled_predicate,
    eval_filter_within_stream,
};
#[cfg(test)]
pub(super) use filter::{
    MAX_REVSET_CONFLICT_TERMS, MAX_REVSET_DIFF_ENTRIES, MAX_REVSET_DIFF_FILE_READS,
    MAX_REVSET_DIFF_SIDE_BYTES, MAX_REVSET_DIFF_TOTAL_BYTES, MAX_REVSET_DIFF_TREE_READS,
    RevsetDiffLimits,
};

/// Upper bound of commits sampled by [`Revset::count_estimate`] before returning an open
/// `(lower, None)` bound, keeping estimates bounded on huge repositories.
const COUNT_ESTIMATE_MAX_ITEMS: usize = 256;

/// Maximum nesting depth permitted for a [`ResolvedExpression`] tree, preventing stack overflow
/// during recursive stream construction or expression cloning.
pub(super) const MAX_REVSET_EXPR_DEPTH: usize = 256;

/// Maximum cumulative generation-range interval propagations permitted during a single revset
/// generation-range walk (`MonotonicGenRange`, `materialize_range_fallback`, `eval_dag_range_ids`).
/// Bounds CPU and memory on multi-parent DAGs whose alternating path lengths prevent intervals
/// from merging.
pub(super) const MAX_REVSET_GEN_RANGE_PROPAGATIONS: usize = 262_144;

fn index_err_to_revset_err(err: IndexError) -> RevsetEvaluationError {
    match err {
        IndexError::Other(source) => RevsetEvaluationError::Other(source),
        other => RevsetEvaluationError::Other(Box::new(other)),
    }
}

fn filter_parents_by_range<'a>(parents: &'a [CommitId], range: &Range<u32>) -> &'a [CommitId] {
    if range.start >= range.end {
        return &[];
    }
    let start = (range.start as usize).min(parents.len());
    let end = (range.end as usize).min(parents.len());
    &parents[start..end]
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum StreamEvent {
    /// Emitted in strict descending `(generation, commit_id)` order (valid reverse-topological
    /// order for monotonic commit graphs).
    Ordered(GenCommitNode),
    /// Emitted in valid reverse-topological order without descending `(generation, commit_id)`
    /// guarantees (triggered when encountering legacy `generation == 0`, `u64::MAX`, or
    /// non-monotonic parent edges).
    Unordered(CommitId),
}

impl StreamEvent {
    fn commit_id(&self) -> &CommitId {
        match self {
            Self::Ordered(n) => &n.1,
            Self::Unordered(id) => id,
        }
    }

    fn into_commit_id(self) -> CommitId {
        match self {
            Self::Ordered(n) => n.1,
            Self::Unordered(id) => id,
        }
    }
}

type EventStream = LocalBoxStream<'static, Result<StreamEvent, RevsetEvaluationError>>;

#[derive(Clone)]
struct RevsetContext {
    index: ServerIndex,
    budget: IndexWalkBudget,
    store: Arc<JjStore>,
    diff_budget: RevsetDiffBudget,
}

fn check_expr_depth(root: &ResolvedExpression) -> Result<(), RevsetEvaluationError> {
    enum DepthNode<'a> {
        Expr(&'a ResolvedExpression),
        Pred(&'a ResolvedPredicateExpression),
        StringExpr(&'a StringExpression),
        FilesetExpr(&'a FilesetExpression),
    }

    let mut stack: Vec<(DepthNode<'_>, usize)> = vec![(DepthNode::Expr(root), 1)];
    while let Some((node, depth)) = stack.pop() {
        if depth > MAX_REVSET_EXPR_DEPTH {
            return Err(RevsetEvaluationError::Other(Box::new(
                StoreError::InvalidArgument(format!(
                    "revset expression exceeded maximum nesting depth of {MAX_REVSET_EXPR_DEPTH}"
                )),
            )));
        }
        let next = depth + 1;
        match node {
            DepthNode::Expr(expr) => match expr {
                ResolvedExpression::Commits(_) => {}
                ResolvedExpression::Ancestors {
                    heads,
                    generation: _,
                    parents_range: _,
                }
                | ResolvedExpression::Forks { heads } => {
                    stack.push((DepthNode::Expr(heads), next));
                }
                ResolvedExpression::Heads(candidates)
                | ResolvedExpression::Roots(candidates)
                | ResolvedExpression::Bisect(candidates)
                | ResolvedExpression::HasSize {
                    candidates,
                    count: _,
                }
                | ResolvedExpression::Latest {
                    candidates,
                    count: _,
                } => {
                    stack.push((DepthNode::Expr(candidates), next));
                }
                ResolvedExpression::FilterWithin {
                    candidates,
                    predicate,
                } => {
                    stack.push((DepthNode::Expr(candidates), next));
                    stack.push((DepthNode::Pred(predicate), next));
                }
                ResolvedExpression::ForkPoint(inner) => {
                    stack.push((DepthNode::Expr(inner), next));
                }
                ResolvedExpression::Range {
                    roots,
                    heads,
                    generation: _,
                    parents_range: _,
                }
                | ResolvedExpression::DagRange {
                    roots,
                    heads,
                    generation_from_roots: _,
                } => {
                    stack.push((DepthNode::Expr(roots), next));
                    stack.push((DepthNode::Expr(heads), next));
                }
                ResolvedExpression::HeadsRange {
                    roots,
                    heads,
                    parents_range: _,
                    filter,
                } => {
                    stack.push((DepthNode::Expr(roots), next));
                    stack.push((DepthNode::Expr(heads), next));
                    if let Some(f) = filter {
                        stack.push((DepthNode::Pred(f), next));
                    }
                }
                ResolvedExpression::Reachable { sources, domain } => {
                    stack.push((DepthNode::Expr(sources), next));
                    stack.push((DepthNode::Expr(domain), next));
                }
                ResolvedExpression::MergePoint {
                    roots,
                    visible_heads,
                } => {
                    stack.push((DepthNode::Expr(roots), next));
                    stack.push((DepthNode::Expr(visible_heads), next));
                }
                ResolvedExpression::Coalesce(e1, e2)
                | ResolvedExpression::Union(e1, e2)
                | ResolvedExpression::Intersection(e1, e2)
                | ResolvedExpression::Difference(e1, e2) => {
                    stack.push((DepthNode::Expr(e1), next));
                    stack.push((DepthNode::Expr(e2), next));
                }
            },
            DepthNode::Pred(pred) => match pred {
                ResolvedPredicateExpression::Filter(filter_pred) => match filter_pred {
                    RevsetFilterPredicate::ParentCount(_)
                    | RevsetFilterPredicate::AuthorDate(_)
                    | RevsetFilterPredicate::CommitterDate(_)
                    | RevsetFilterPredicate::HasConflict
                    | RevsetFilterPredicate::Signed
                    | RevsetFilterPredicate::Extension(_) => {}
                    RevsetFilterPredicate::Description(s)
                    | RevsetFilterPredicate::Subject(s)
                    | RevsetFilterPredicate::AuthorName(s)
                    | RevsetFilterPredicate::AuthorEmail(s)
                    | RevsetFilterPredicate::CommitterName(s)
                    | RevsetFilterPredicate::CommitterEmail(s) => {
                        stack.push((DepthNode::StringExpr(s), next));
                    }
                    RevsetFilterPredicate::File(f) => {
                        stack.push((DepthNode::FilesetExpr(f), next));
                    }
                    RevsetFilterPredicate::DiffLines {
                        text,
                        files,
                        side: _,
                    } => {
                        stack.push((DepthNode::StringExpr(text), next));
                        stack.push((DepthNode::FilesetExpr(files), next));
                    }
                },
                ResolvedPredicateExpression::Divergent { visible_heads: _ } => {}
                ResolvedPredicateExpression::Set(expr) => {
                    stack.push((DepthNode::Expr(expr), next));
                }
                ResolvedPredicateExpression::NotIn(p) => {
                    stack.push((DepthNode::Pred(p), next));
                }
                ResolvedPredicateExpression::Union(p1, p2)
                | ResolvedPredicateExpression::Intersection(p1, p2) => {
                    stack.push((DepthNode::Pred(p1), next));
                    stack.push((DepthNode::Pred(p2), next));
                }
            },
            DepthNode::StringExpr(s) => match s {
                StringExpression::Pattern(_) => {}
                StringExpression::NotIn(inner) => {
                    stack.push((DepthNode::StringExpr(inner), next));
                }
                StringExpression::Union(s1, s2) | StringExpression::Intersection(s1, s2) => {
                    stack.push((DepthNode::StringExpr(s1), next));
                    stack.push((DepthNode::StringExpr(s2), next));
                }
            },
            DepthNode::FilesetExpr(f) => match f {
                FilesetExpression::None
                | FilesetExpression::All
                | FilesetExpression::Pattern(_) => {}
                FilesetExpression::UnionAll(children) => {
                    for child in children {
                        stack.push((DepthNode::FilesetExpr(child), next));
                    }
                }
                FilesetExpression::Intersection(f1, f2) | FilesetExpression::Difference(f1, f2) => {
                    stack.push((DepthNode::FilesetExpr(f1), next));
                    stack.push((DepthNode::FilesetExpr(f2), next));
                }
            },
        }
    }
    Ok(())
}

pub(super) fn evaluate(
    index: ServerIndex,
    budget: IndexWalkBudget,
    store: Arc<JjStore>,
    expression: &ResolvedExpression,
) -> Result<Box<dyn Revset>, RevsetEvaluationError> {
    check_expr_depth(expression)?;
    Ok(Box::new(ServerRevset {
        index,
        budget,
        store,
        diff_limits: RevsetDiffLimits::default(),
        expression: expression.clone(),
    }))
}

#[cfg(test)]
pub(super) fn evaluate_with_diff_limits(
    index: ServerIndex,
    store: Arc<JjStore>,
    expression: ResolvedExpression,
    diff_limits: RevsetDiffLimits,
) -> Result<Box<dyn Revset>, RevsetEvaluationError> {
    check_expr_depth(&expression)?;
    let budget = index.active_budget();
    Ok(Box::new(ServerRevset {
        index: index.with_pinned_budget(budget.clone()),
        budget,
        store,
        diff_limits,
        expression,
    }))
}

#[cfg(test)]
pub(super) async fn collect_stream_events_for_test(
    index: ServerIndex,
    store: Arc<JjStore>,
    expression: ResolvedExpression,
) -> Result<Vec<(CommitId, bool)>, RevsetEvaluationError> {
    check_expr_depth(&expression)?;
    let budget = index.active_budget();
    let ctx = RevsetContext {
        index: index.with_pinned_budget(budget.clone()),
        budget,
        store,
        diff_budget: RevsetDiffBudget::new(RevsetDiffLimits::default()),
    };
    let events = collect_events(&ctx, expression).await?;
    Ok(events
        .into_iter()
        .map(|ev| match ev {
            StreamEvent::Ordered(node) => (node.1, true),
            StreamEvent::Unordered(cid) => (cid, false),
        })
        .collect())
}

pub(super) struct ServerRevset {
    index: ServerIndex,
    budget: IndexWalkBudget,
    store: Arc<JjStore>,
    diff_limits: RevsetDiffLimits,
    expression: ResolvedExpression,
}

impl ServerRevset {
    fn fresh_ctx(&self) -> RevsetContext {
        RevsetContext {
            index: self.index.clone(),
            budget: self.budget.clone(),
            store: self.store.clone(),
            diff_budget: RevsetDiffBudget::new(self.diff_limits),
        }
    }
}

impl fmt::Debug for ServerRevset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerRevset")
            .field("expression", &self.expression)
            .finish()
    }
}

#[async_trait(?Send)]
impl Revset for ServerRevset {
    fn stream<'a>(&self) -> LocalBoxStream<'a, Result<CommitId, RevsetEvaluationError>>
    where
        Self: 'a,
    {
        eval_expr_stream(self.fresh_ctx(), self.expression.clone())
            .map(|res| res.map(StreamEvent::into_commit_id))
            .boxed_local()
    }

    fn commit_change_ids<'a>(
        &self,
    ) -> LocalBoxStream<'a, Result<(CommitId, ChangeId), RevsetEvaluationError>>
    where
        Self: 'a,
    {
        let index = self.index.clone();
        eval_expr_stream(self.fresh_ctx(), self.expression.clone())
            .then(move |res| {
                let index = index.clone();
                async move {
                    let cid = res?.into_commit_id();
                    let node = index
                        .commit_node(&cid)
                        .await
                        .map_err(index_err_to_revset_err)?;
                    Ok((cid, node.change_id))
                }
            })
            .boxed_local()
    }

    fn stream_graph<'a>(
        &self,
    ) -> LocalBoxStream<'a, Result<GraphNode<CommitId>, RevsetEvaluationError>>
    where
        Self: 'a,
    {
        let input = eval_expr_stream(self.fresh_ctx(), self.expression.clone());
        stream_revset_graph(self.index.clone(), self.budget.clone(), input)
    }

    async fn is_empty(&self) -> Result<bool, RevsetEvaluationError> {
        let mut s = eval_expr_stream(self.fresh_ctx(), self.expression.clone());
        Ok(s.next().await.transpose()?.is_none())
    }

    async fn count_estimate(&self) -> Result<(usize, Option<usize>), RevsetEvaluationError> {
        let mut s = eval_expr_stream(self.fresh_ctx(), self.expression.clone());
        let mut count = 0usize;
        while let Some(item) = s.next().await {
            let _ = item?;
            count += 1;
            if count >= COUNT_ESTIMATE_MAX_ITEMS {
                return Ok((COUNT_ESTIMATE_MAX_ITEMS, None));
            }
        }
        Ok((count, Some(count)))
    }

    fn containing_fn<'a>(&self) -> Box<RevsetContainingFn<'a>>
    where
        Self: 'a,
    {
        let handle = ContainingHandle::new(self.fresh_ctx(), self.expression.clone());
        Box::new(move |commit_id: &CommitId| {
            let handle = handle.clone();
            let cid = commit_id.clone();
            Box::pin(async move { handle.contains(&cid).await })
        })
    }
}

#[derive(Clone)]
struct ContainingHandle {
    index: ServerIndex,
    budget: IndexWalkBudget,
    unordered: Rc<Cell<bool>>,
    state: Rc<AsyncMutex<ContainingState>>,
}

fn extract_typed_error<'a, T: std::error::Error + 'static>(
    err: &'a (dyn std::error::Error + 'static),
) -> Option<&'a T> {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = current {
        if let Some(typed) = e.downcast_ref::<T>() {
            return Some(typed);
        }
        if let Some(be) = e.downcast_ref::<BackendError>() {
            let inner: Option<&(dyn std::error::Error + 'static)> = match be {
                BackendError::Other(s)
                | BackendError::ReadObject { source: s, .. }
                | BackendError::ReadAccessDenied { source: s, .. }
                | BackendError::ReadFile { source: s, .. }
                | BackendError::WriteObject { source: s, .. } => Some(s.as_ref()),
                BackendError::ObjectNotFound {
                    source: Some(s), ..
                } => Some(s.as_ref()),
                _ => None,
            };
            if let Some(found) = inner.and_then(extract_typed_error::<T>) {
                return Some(found);
            }
        } else if let Some(IndexError::Other(inner)) = e.downcast_ref::<IndexError>()
            && let Some(found) = extract_typed_error::<T>(inner.as_ref())
        {
            return Some(found);
        } else if let Some(io_err) = e.downcast_ref::<std::io::Error>()
            && let Some(inner) = io_err.get_ref()
            && let Some(found) = extract_typed_error::<T>(inner)
        {
            return Some(found);
        }
        current = e.source();
    }
    None
}

pub(super) enum ContainingError {
    BudgetExceeded(IndexWalkBudgetExceeded),
    Store(StoreError),
    Message(String),
}

impl ContainingError {
    pub(super) fn from_revset_err(err: &RevsetEvaluationError) -> Self {
        let root: &(dyn std::error::Error + 'static) = match err {
            RevsetEvaluationError::Other(source) => source.as_ref(),
            RevsetEvaluationError::Backend(be) => be,
        };
        if let Some(exceeded) = extract_typed_error::<IndexWalkBudgetExceeded>(root) {
            return Self::BudgetExceeded(exceeded.clone());
        }
        if let Some(store_err) = extract_typed_error::<StoreError>(root) {
            return Self::Store(store_err.clone());
        }
        match err {
            RevsetEvaluationError::Other(_) => Self::Message(err.to_string()),
            RevsetEvaluationError::Backend(be) => Self::Message(format!("{err}: {be}")),
        }
    }

    pub(super) fn to_revset_err(&self) -> RevsetEvaluationError {
        match self {
            Self::BudgetExceeded(e) => RevsetEvaluationError::Other(Box::new(e.clone())),
            Self::Store(err) => RevsetEvaluationError::Other(Box::new(err.clone())),
            Self::Message(msg) => RevsetEvaluationError::Other(msg.clone().into()),
        }
    }
}

struct PrecheckedAncestors {
    ctx: RevsetContext,
    uniq_heads: Vec<CommitId>,
    init_nodes: HashMap<CommitId, CommitGraphNode>,
    monotonic: bool,
    generation: Range<u64>,
    parents_range: Range<u32>,
    walk_visits: usize,
    charged: HashSet<CommitId>,
}

enum ContainingMode {
    Empty,
    CommitsPending {
        ctx: Box<RevsetContext>,
        ids: Vec<CommitId>,
    },
    CommitsReady(HashSet<CommitId>),
    AncestorsPending {
        ctx: Box<RevsetContext>,
        head_ids: Vec<CommitId>,
        generation: Range<u64>,
        parents_range: Range<u32>,
    },
    AncestorsReady {
        prechecked: Option<Box<PrecheckedAncestors>>,
        /// When `Some((max_head_gen, gen_start))`, any commit with valid generation satisfying
        /// `target_gen.saturating_add(gen_start) > max_head_gen` cannot belong to this ancestor
        /// set and is rejected in O(1) before creating or stepping the ancestor `EventStream`.
        upper_bound: Option<(u64, u64)>,
        stream: Option<EventStream>,
        seen: HashSet<CommitId>,
        min_ordered: Option<GenCommitNode>,
        exhausted: bool,
    },
    Stream {
        stream: Option<EventStream>,
        seen: HashSet<CommitId>,
        min_ordered: Option<GenCommitNode>,
        exhausted: bool,
    },
}

struct ContainingState {
    mode: ContainingMode,
    failed: Option<ContainingError>,
}

impl ContainingHandle {
    fn new(ctx: RevsetContext, expr: ResolvedExpression) -> Self {
        let index = ctx.index.clone();
        let budget = ctx.budget.clone();
        let mode = match expr {
            ResolvedExpression::Commits(ids) if ids.is_empty() => ContainingMode::Empty,
            ResolvedExpression::Commits(ids) => ContainingMode::CommitsPending {
                ctx: Box::new(ctx),
                ids,
            },
            ResolvedExpression::Ancestors {
                heads,
                generation,
                parents_range,
            } if matches!(heads.as_ref(), ResolvedExpression::Commits(_)) => {
                let ResolvedExpression::Commits(head_ids) = *heads else {
                    unreachable!("matched ResolvedExpression::Commits above");
                };
                if head_ids.is_empty() || generation.is_empty() {
                    ContainingMode::Empty
                } else {
                    ContainingMode::AncestorsPending {
                        ctx: Box::new(ctx),
                        head_ids,
                        generation,
                        parents_range,
                    }
                }
            }
            other => ContainingMode::Stream {
                stream: Some(eval_expr_stream(ctx, other)),
                seen: HashSet::new(),
                min_ordered: None,
                exhausted: false,
            },
        };
        Self {
            index,
            budget,
            unordered: Rc::new(Cell::new(false)),
            state: Rc::new(AsyncMutex::new(ContainingState { mode, failed: None })),
        }
    }

    fn is_unordered(&self) -> bool {
        self.unordered.get()
    }

    async fn contains(&self, commit_id: &CommitId) -> Result<bool, RevsetEvaluationError> {
        let mut guard = self.state.lock().await;
        let st = &mut *guard;
        if let Some(failed) = &st.failed {
            return Err(failed.to_revset_err());
        }

        if let ContainingMode::CommitsPending { ctx, ids } = &st.mode {
            let mut unique = Vec::with_capacity(ids.len());
            let mut dedup = HashSet::with_capacity(ids.len());
            for cid in ids {
                if dedup.insert(cid.clone()) {
                    unique.push(cid.clone());
                }
            }
            let mut walk_visits = 0usize;
            let mut charged = HashSet::with_capacity(unique.len());
            let fetch_res = fetch_commit_nodes_budgeted(
                &ctx.index,
                &ctx.budget,
                &unique,
                &mut walk_visits,
                &mut charged,
            )
            .await;
            match fetch_res {
                Ok(nodes) => {
                    if !unique
                        .iter()
                        .all(|cid| is_valid_generation(cid, nodes[cid].generation))
                    {
                        self.unordered.set(true);
                    }
                    st.mode = ContainingMode::CommitsReady(dedup);
                }
                Err(err) => {
                    st.failed = Some(ContainingError::from_revset_err(&err));
                    st.mode = ContainingMode::Empty;
                    return Err(err);
                }
            }
        }

        match &st.mode {
            ContainingMode::Empty => {
                ServerIndex::record_aggregate_visit_with_budget(&self.budget)
                    .map_err(index_err_to_revset_err)?;
                return Ok(false);
            }
            ContainingMode::CommitsReady(set) => {
                ServerIndex::record_aggregate_visit_with_budget(&self.budget)
                    .map_err(index_err_to_revset_err)?;
                return Ok(set.contains(commit_id));
            }
            _ => {}
        }

        if let ContainingMode::AncestorsPending { ctx, head_ids, .. } = &st.mode {
            let mut uniq_heads = Vec::with_capacity(head_ids.len());
            let mut seen_h = HashSet::with_capacity(head_ids.len());
            for h in head_ids {
                if seen_h.insert(h.clone()) {
                    uniq_heads.push(h.clone());
                }
            }
            let mut walk_visits = 0usize;
            let mut charged = HashSet::with_capacity(uniq_heads.len());
            let init_res = async {
                let init_nodes = fetch_commit_nodes_budgeted(
                    &ctx.index,
                    &ctx.budget,
                    &uniq_heads,
                    &mut walk_visits,
                    &mut charged,
                )
                .await?;
                let mut monotonic = uniq_heads
                    .iter()
                    .all(|cid| is_valid_generation(cid, init_nodes[cid].generation));
                if monotonic {
                    monotonic = check_initial_first_hop_monotonic(
                        &ctx.index,
                        &ctx.budget,
                        &[],
                        &uniq_heads,
                        &init_nodes,
                        &mut walk_visits,
                        &mut charged,
                    )
                    .await?;
                }
                Ok::<_, RevsetEvaluationError>((init_nodes, monotonic))
            }
            .await;
            let (init_nodes, monotonic) = match init_res {
                Ok(ok) => ok,
                Err(err) => {
                    st.failed = Some(ContainingError::from_revset_err(&err));
                    st.mode = ContainingMode::Empty;
                    return Err(err);
                }
            };
            let ContainingMode::AncestorsPending {
                ctx,
                generation,
                parents_range,
                ..
            } = std::mem::replace(&mut st.mode, ContainingMode::Empty)
            else {
                unreachable!();
            };
            if !monotonic {
                self.unordered.set(true);
            }
            let upper_bound = monotonic.then(|| {
                let max_head_gen = uniq_heads
                    .iter()
                    .map(|h| init_nodes[h].generation)
                    .max()
                    .unwrap_or(0);
                (max_head_gen, generation.start)
            });
            st.mode = ContainingMode::AncestorsReady {
                prechecked: Some(Box::new(PrecheckedAncestors {
                    ctx: *ctx,
                    uniq_heads,
                    init_nodes,
                    monotonic,
                    generation,
                    parents_range,
                    walk_visits,
                    charged,
                })),
                upper_bound,
                stream: None,
                seen: HashSet::new(),
                min_ordered: None,
                exhausted: false,
            };
        }

        let ContainingState { mode, failed } = st;
        let (prechecked, upper_bound, stream_slot, seen, min_ordered, exhausted) = match mode {
            ContainingMode::AncestorsReady {
                prechecked,
                upper_bound,
                stream,
                seen,
                min_ordered,
                exhausted,
            } => (
                Some(prechecked),
                *upper_bound,
                stream,
                seen,
                min_ordered,
                exhausted,
            ),
            ContainingMode::Stream {
                stream,
                seen,
                min_ordered,
                exhausted,
            } => (None, None, stream, seen, min_ordered, exhausted),
            ContainingMode::Empty
            | ContainingMode::CommitsPending { .. }
            | ContainingMode::CommitsReady(_)
            | ContainingMode::AncestorsPending { .. } => unreachable!(),
        };

        if seen.contains(commit_id) {
            return Ok(true);
        }
        if *exhausted {
            return Ok(false);
        }
        ServerIndex::record_aggregate_visit_with_budget(&self.budget)
            .map_err(index_err_to_revset_err)?;
        let Some(target_node) = self
            .index
            .try_commit_node(commit_id)
            .await
            .map_err(index_err_to_revset_err)?
        else {
            return Ok(false);
        };
        let target_valid = is_valid_generation(commit_id, target_node.generation);
        let target_key = GenCommitNode(target_node.generation, commit_id.clone());

        if !self.unordered.get() && target_valid {
            if let Some((max_head_gen, gen_start)) = upper_bound
                && target_node.generation.saturating_add(gen_start) > max_head_gen
            {
                return Ok(false);
            }
            if min_ordered.as_ref().is_some_and(|m| m <= &target_key) {
                return Ok(false);
            }
        }

        if stream_slot.is_none()
            && let Some(pre) = prechecked.and_then(Option::take)
        {
            *stream_slot = Some(eval_ancestors_stream_prechecked(*pre));
        }

        while let Some(item) = match stream_slot.as_mut() {
            Some(s) => s.next().await,
            None => None,
        } {
            let ev = match item {
                Ok(ev) => ev,
                Err(err) => {
                    *failed = Some(ContainingError::from_revset_err(&err));
                    *stream_slot = None;
                    return Err(err);
                }
            };
            match ev {
                StreamEvent::Ordered(node) => {
                    let is_match = &node.1 == commit_id;
                    seen.insert(node.1.clone());
                    *min_ordered = Some(node.clone());
                    if is_match {
                        return Ok(true);
                    }
                    if !self.unordered.get() && target_valid && node <= target_key {
                        return Ok(false);
                    }
                }
                StreamEvent::Unordered(id) => {
                    self.unordered.set(true);
                    let is_match = &id == commit_id;
                    seen.insert(id);
                    if is_match {
                        return Ok(true);
                    }
                }
            }
        }
        *exhausted = true;
        *stream_slot = None;
        Ok(false)
    }
}

/// Translated distance-interval representation matching `jj-default-index`'s
/// `RevWalkItemGenerationRange`, generalized to `u64`.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct GenRangeItem {
    start: u64,
    end: u64,
}

impl GenRangeItem {
    fn from_filter_range(range: &Range<u64>) -> Self {
        Self {
            start: 0,
            end: range.end.saturating_sub(range.start),
        }
    }

    fn try_merge_end(self, other: Self) -> Option<Self> {
        (other.start <= self.end).then(|| Self {
            start: self.start,
            end: self.end.max(other.end),
        })
    }

    fn contains_end(self, end: u64) -> bool {
        self.start < end && end <= self.end
    }

    fn advance(self, generation_end: u64) -> Option<Self> {
        if self.start.saturating_add(1) >= generation_end {
            return None;
        }
        Some(Self {
            start: self.start + 1,
            end: self.end.saturating_add(1),
        })
    }
}

fn charge_gen_range_propagations(
    propagated_ranges: &mut usize,
    additional: usize,
) -> Result<(), RevsetEvaluationError> {
    let next = propagated_ranges.saturating_add(additional);
    if next > MAX_REVSET_GEN_RANGE_PROPAGATIONS {
        return Err(RevsetEvaluationError::Other(Box::new(
            StoreError::ResourceExhausted(format!(
                "revset generation-range walk exceeded propagation limit of {MAX_REVSET_GEN_RANGE_PROPAGATIONS} intervals"
            )),
        )));
    }
    *propagated_ranges = next;
    Ok(())
}

fn merge_and_advance_gen_ranges(
    mut ranges: Vec<GenRangeItem>,
    generation_end: u64,
) -> (bool, Vec<GenRangeItem>) {
    ranges.sort_unstable();
    let mut merged: Vec<GenRangeItem> = Vec::new();
    let mut some_in_range = false;
    for r in ranges {
        some_in_range |= r.contains_end(generation_end);
        if let Some(last) = merged.last_mut()
            && let Some(combined) = last.try_merge_end(r)
        {
            *last = combined;
            continue;
        }
        merged.push(r);
    }
    let next_ranges = merged
        .into_iter()
        .filter_map(|r| r.advance(generation_end))
        .collect();
    (some_in_range, next_ranges)
}

fn eval_expr_stream(ctx: RevsetContext, expr: ResolvedExpression) -> EventStream {
    match expr {
        ResolvedExpression::Commits(commit_ids) => eval_commits_stream(ctx, commit_ids),
        ResolvedExpression::Ancestors {
            heads,
            generation,
            parents_range,
        } => eval_ancestors_or_range_stream(ctx, None, *heads, generation, parents_range),
        ResolvedExpression::Range {
            roots,
            heads,
            generation,
            parents_range,
        } => eval_ancestors_or_range_stream(ctx, Some(*roots), *heads, generation, parents_range),
        ResolvedExpression::DagRange {
            roots,
            heads,
            generation_from_roots,
        } => eval_dag_range_stream(ctx, *roots, *heads, generation_from_roots),
        ResolvedExpression::Reachable { sources, domain } => {
            eval_reachable_stream(ctx, *sources, *domain)
        }
        ResolvedExpression::Heads(candidates) => eval_heads_stream(ctx, *candidates),
        ResolvedExpression::HeadsRange {
            roots,
            heads,
            parents_range,
            filter,
        } => eval_heads_range_stream(ctx, *roots, *heads, parents_range, filter),
        ResolvedExpression::Roots(candidates) => eval_roots_stream(ctx, *candidates),
        ResolvedExpression::Forks { heads } => eval_forks_stream(ctx, *heads),
        ResolvedExpression::ForkPoint(inner) => eval_fork_point_stream(ctx, *inner),
        ResolvedExpression::MergePoint {
            roots,
            visible_heads,
        } => eval_merge_point_stream(ctx, *roots, *visible_heads),
        ResolvedExpression::Bisect(candidates) => eval_bisect_stream(ctx, *candidates),
        ResolvedExpression::HasSize { candidates, count } => {
            eval_has_size_stream(ctx, *candidates, count)
        }
        ResolvedExpression::Latest { candidates, count } => {
            eval_latest_stream(ctx, *candidates, count)
        }
        ResolvedExpression::Coalesce(expr1, expr2) => eval_coalesce_stream(ctx, *expr1, *expr2),
        ResolvedExpression::Union(expr1, expr2) => {
            eval_set_combinator_stream(SetCombinator::Union, ctx, *expr1, *expr2)
        }
        ResolvedExpression::Intersection(expr1, expr2) => {
            eval_set_combinator_stream(SetCombinator::Intersection, ctx, *expr1, *expr2)
        }
        ResolvedExpression::Difference(expr1, expr2) => {
            eval_set_combinator_stream(SetCombinator::Difference, ctx, *expr1, *expr2)
        }
        ResolvedExpression::FilterWithin {
            candidates,
            predicate,
        } => eval_filter_within_stream(ctx, *candidates, predicate),
    }
}

async fn collect_events(
    ctx: &RevsetContext,
    expr: ResolvedExpression,
) -> Result<Vec<StreamEvent>, RevsetEvaluationError> {
    let mut s = eval_expr_stream(ctx.clone(), expr);
    let mut out = Vec::new();
    while let Some(ev) = s.next().await {
        out.push(ev?);
    }
    Ok(out)
}

fn check_commits_expr_input_ceiling(
    expr: &ResolvedExpression,
    max_inputs: usize,
    make_err: impl FnOnce(usize) -> IndexWalkBudgetExceeded,
) -> Result<(), RevsetEvaluationError> {
    if let ResolvedExpression::Commits(ids) = expr {
        let mut seen = HashSet::with_capacity(ids.len().min(max_inputs.saturating_add(1)));
        for cid in ids {
            if seen.insert(cid) && seen.len() > max_inputs {
                return Err(index_err_to_revset_err(IndexError::Other(Box::new(
                    make_err(max_inputs),
                ))));
            }
        }
    }
    Ok(())
}

async fn collect_events_capped(
    ctx: &RevsetContext,
    expr: ResolvedExpression,
    max_items: usize,
    make_err: impl FnOnce(usize) -> IndexWalkBudgetExceeded,
) -> Result<Vec<StreamEvent>, RevsetEvaluationError> {
    let mut s = eval_expr_stream(ctx.clone(), expr);
    let mut out = Vec::new();
    while let Some(ev) = s.next().await {
        ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
        let ev = ev?;
        if out.len() >= max_items {
            return Err(index_err_to_revset_err(IndexError::Other(Box::new(
                make_err(max_items),
            ))));
        }
        out.push(ev);
    }
    Ok(out)
}

fn events_from_vec(events: Vec<StreamEvent>) -> EventStream {
    stream::iter(events.into_iter().map(Ok)).boxed_local()
}

/// Fetches commit graph nodes for `ids`, checking the RPC deadline and charging all uncharged
/// commit IDs to `budget` BEFORE querying storage via
/// [`ServerIndex::commit_nodes_batch_chunked`].
async fn fetch_commit_nodes_budgeted(
    index: &ServerIndex,
    budget: &IndexWalkBudget,
    ids: &[CommitId],
    walk_visits: &mut usize,
    charged: &mut HashSet<CommitId>,
) -> Result<HashMap<CommitId, CommitGraphNode>, RevsetEvaluationError> {
    ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let mut unique = Vec::with_capacity(ids.len());
    let mut seen = HashSet::with_capacity(ids.len());
    let mut uncharged_count = 0usize;
    for cid in ids {
        if seen.insert(cid) {
            if !charged.contains(cid) {
                uncharged_count = uncharged_count.saturating_add(1);
            }
            unique.push(cid.clone());
        }
    }
    if uncharged_count > 0 {
        ServerIndex::check_walk_count_with_budget(
            budget,
            walk_visits.saturating_add(uncharged_count),
        )
        .map_err(index_err_to_revset_err)?;
        for cid in &unique {
            if charged.insert(cid.clone()) {
                ServerIndex::record_walk_visit_with_budget(budget, walk_visits)
                    .map_err(index_err_to_revset_err)?;
            }
        }
    }

    index
        .commit_nodes_batch_chunked(&unique)
        .await
        .map_err(index_err_to_revset_err)
}

/// Converts a set of distinct `commit_ids` into ordered `StreamEvent`s:
/// - If all commits have valid generations and all 1-hop parent edges are strictly monotonic,
///   sorts descending by `(generation, commit_id)` as `StreamEvent::Ordered`.
/// - Otherwise closes ancestors within budget and runs Kahn's reverse-topological sort,
///   emitting `StreamEvent::Unordered`.
async fn order_commit_ids(
    index: &ServerIndex,
    budget: &IndexWalkBudget,
    commit_ids: Vec<CommitId>,
) -> Result<Vec<StreamEvent>, RevsetEvaluationError> {
    if commit_ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut unique = Vec::with_capacity(commit_ids.len());
    let mut seen = HashSet::with_capacity(commit_ids.len());
    for cid in commit_ids {
        if seen.insert(cid.clone()) {
            unique.push(cid);
        }
    }
    let mut walk_visits = 0usize;
    let mut charged = HashSet::with_capacity(unique.len());
    let nodes =
        fetch_commit_nodes_budgeted(index, budget, &unique, &mut walk_visits, &mut charged).await?;
    let mut monotonic = unique
        .iter()
        .all(|cid| is_valid_generation(cid, nodes[cid].generation));

    // Verify 1-hop parent monotonicity before emitting `StreamEvent::Ordered` so inverted or
    // legacy edges (e.g. `d(20) -> b(30)` or `d(20) -> x(25) -> b(30)`) route through Kahn
    // reverse-topological sorting (`StreamEvent::Unordered`).
    if monotonic {
        let mut missing_parents = Vec::new();
        for cid in &unique {
            let c_gen = nodes[cid].generation;
            for p in &nodes[cid].parents {
                if let Some(p_node) = nodes.get(p) {
                    if !is_valid_generation(p, p_node.generation) || p_node.generation >= c_gen {
                        monotonic = false;
                        break;
                    }
                } else if !is_root_commit_id(p) {
                    missing_parents.push(p.clone());
                }
            }
            if !monotonic {
                break;
            }
        }
        if monotonic && !missing_parents.is_empty() {
            let parent_nodes = fetch_commit_nodes_budgeted(
                index,
                budget,
                &missing_parents,
                &mut walk_visits,
                &mut charged,
            )
            .await?;
            for cid in &unique {
                let c_gen = nodes[cid].generation;
                for p in &nodes[cid].parents {
                    if is_root_commit_id(p) || nodes.contains_key(p) {
                        continue;
                    }
                    let p_gen = parent_nodes[p].generation;
                    if !is_valid_generation(p, p_gen) || p_gen >= c_gen {
                        monotonic = false;
                        break;
                    }
                }
                if !monotonic {
                    break;
                }
            }
        }
    }

    if monotonic {
        let mut ordered: Vec<GenCommitNode> = unique
            .into_iter()
            .map(|cid| GenCommitNode(nodes[&cid].generation, cid))
            .collect();
        ordered.sort_by(|a, b| b.cmp(a));
        return Ok(ordered.into_iter().map(StreamEvent::Ordered).collect());
    }

    let sorted = topo_sort_arbitrary_commits_with_state(
        index,
        budget,
        &unique,
        &mut walk_visits,
        &mut charged,
    )
    .await?;
    Ok(sorted.into_iter().map(StreamEvent::Unordered).collect())
}

/// Runs Kahn's reverse-topological sort (children before parents) over a closed subgraph
/// `nodes` where every relevant edge between members of `nodes` is present in `node.parents`.
fn kahn_reverse_topo_sort(
    nodes: &HashMap<CommitId, CommitGraphNode>,
) -> Result<Vec<CommitId>, RevsetEvaluationError> {
    if nodes.is_empty() {
        return Ok(Vec::new());
    }
    let mut in_degree: HashMap<CommitId, usize> = HashMap::with_capacity(nodes.len());
    let mut unique_parents: HashMap<CommitId, Vec<CommitId>> = HashMap::with_capacity(nodes.len());
    for cid in nodes.keys() {
        in_degree.insert(cid.clone(), 0);
    }
    for (cid, node) in nodes {
        let mut seen_p = HashSet::new();
        let mut in_sub = Vec::new();
        for p in &node.parents {
            if let Some(deg) = in_degree.get_mut(p)
                && seen_p.insert(p.clone())
            {
                *deg += 1;
                in_sub.push(p.clone());
            }
        }
        unique_parents.insert(cid.clone(), in_sub);
    }

    let mut ready: BinaryHeap<GenCommitNode> = BinaryHeap::new();
    for (cid, &deg) in &in_degree {
        if deg == 0 {
            ready.push(GenCommitNode(nodes[cid].generation, cid.clone()));
        }
    }

    let mut out = Vec::with_capacity(nodes.len());
    while let Some(GenCommitNode(_, cid)) = ready.pop() {
        out.push(cid.clone());
        if let Some(parents) = unique_parents.get(&cid) {
            for p in parents {
                if let Some(deg) = in_degree.get_mut(p) {
                    *deg -= 1;
                    if *deg == 0 {
                        ready.push(GenCommitNode(nodes[p].generation, p.clone()));
                    }
                }
            }
        }
    }

    if out.len() != nodes.len() {
        return Err(RevsetEvaluationError::Other(
            StoreError::Corruption(
                "corrupt commit graph: cycle detected during topological sort".to_string(),
            )
            .into(),
        ));
    }
    Ok(out)
}

/// Reverse-topologically sorts an arbitrary (possibly non-convex) commit set by walking its
/// ancestor closure within `IndexWalkBudget` and filtering Kahn's sort back to `targets`.
async fn topo_sort_arbitrary_commits(
    index: &ServerIndex,
    budget: &IndexWalkBudget,
    targets: &[CommitId],
) -> Result<Vec<CommitId>, RevsetEvaluationError> {
    let mut walk_visits = 0usize;
    let mut charged = HashSet::new();
    topo_sort_arbitrary_commits_with_state(index, budget, targets, &mut walk_visits, &mut charged)
        .await
}

async fn topo_sort_arbitrary_commits_with_state(
    index: &ServerIndex,
    budget: &IndexWalkBudget,
    targets: &[CommitId],
    walk_visits: &mut usize,
    charged: &mut HashSet<CommitId>,
) -> Result<Vec<CommitId>, RevsetEvaluationError> {
    if targets.len() <= 1 {
        return Ok(targets.to_vec());
    }
    let target_set: HashSet<CommitId> = targets.iter().cloned().collect();
    let closure = collect_ancestor_closure(index, budget, targets, walk_visits, charged).await?;
    let sorted = kahn_reverse_topo_sort(&closure)?;
    Ok(sorted
        .into_iter()
        .filter(|cid| target_set.contains(cid))
        .collect())
}

async fn collect_ancestor_closure(
    index: &ServerIndex,
    budget: &IndexWalkBudget,
    starts: &[CommitId],
    walk_visits: &mut usize,
    charged: &mut HashSet<CommitId>,
) -> Result<HashMap<CommitId, CommitGraphNode>, RevsetEvaluationError> {
    let mut visited: HashMap<CommitId, CommitGraphNode> = HashMap::new();
    let mut wave: Vec<CommitId> = Vec::new();
    let mut queued: HashSet<CommitId> = HashSet::new();
    for s in starts {
        if queued.insert(s.clone()) {
            wave.push(s.clone());
        }
    }
    while !wave.is_empty() {
        let fetched =
            fetch_commit_nodes_budgeted(index, budget, &wave, walk_visits, charged).await?;
        let mut next_wave = Vec::new();
        for cid in wave {
            let node = fetched[&cid].clone();
            for p in &node.parents {
                if queued.insert(p.clone()) {
                    next_wave.push(p.clone());
                }
            }
            visited.insert(cid, node);
        }
        wave = next_wave;
    }
    Ok(visited)
}

fn eval_commits_stream(ctx: RevsetContext, commit_ids: Vec<CommitId>) -> EventStream {
    stream::once(async move {
        let events = order_commit_ids(&ctx.index, &ctx.budget, commit_ids).await?;
        Ok::<_, RevsetEvaluationError>(events_from_vec(events))
    })
    .try_flatten()
    .boxed_local()
}

fn non_monotonic_post_yield_error(curr: &GenCommitNode) -> RevsetEvaluationError {
    RevsetEvaluationError::Other(
        StoreError::Corruption(format!(
            "corrupt commit graph: non-monotonic or invalid generation encountered mid-walk at commit {} (gen {}) after ordered emission",
            curr.1.hex(),
            curr.0
        ))
        .into(),
    )
}

async fn check_initial_first_hop_monotonic(
    index: &ServerIndex,
    budget: &IndexWalkBudget,
    root_ids: &[CommitId],
    head_ids: &[CommitId],
    init_nodes: &HashMap<CommitId, CommitGraphNode>,
    walk_visits: &mut usize,
    charged: &mut HashSet<CommitId>,
) -> Result<bool, RevsetEvaluationError> {
    // Check ALL 1-hop parents of both `root_ids` and `head_ids` regardless of
    // `generation.end` or `parents_range`, because emission order among result commits must
    // still respect all DAG parent edges.
    let mut first_hop = Vec::new();
    for cid in root_ids.iter().chain(head_ids.iter()) {
        let c_gen = init_nodes[cid].generation;
        for p in &init_nodes[cid].parents {
            if is_root_commit_id(p) {
                continue;
            }
            if let Some(p_node) = init_nodes.get(p) {
                if !is_valid_generation(p, p_node.generation) || p_node.generation >= c_gen {
                    return Ok(false);
                }
            } else {
                first_hop.push(p.clone());
            }
        }
    }
    if first_hop.is_empty() {
        return Ok(true);
    }
    let hop_nodes =
        fetch_commit_nodes_budgeted(index, budget, &first_hop, walk_visits, charged).await?;
    for cid in root_ids.iter().chain(head_ids.iter()) {
        let c_gen = init_nodes[cid].generation;
        for p in &init_nodes[cid].parents {
            if is_root_commit_id(p) || init_nodes.contains_key(p) {
                continue;
            }
            let p_gen = hop_nodes[p].generation;
            if !is_valid_generation(p, p_gen) || p_gen >= c_gen {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

async fn compute_heads_unpruned(
    index: &ServerIndex,
    budget: &IndexWalkBudget,
    candidates: &[CommitId],
    walk_visits: &mut usize,
    charged: &mut HashSet<CommitId>,
) -> Result<Vec<CommitId>, RevsetEvaluationError> {
    let mut unique = Vec::with_capacity(candidates.len());
    let mut seen = HashSet::with_capacity(candidates.len());
    for cid in candidates {
        if seen.insert(cid.clone()) {
            unique.push(cid.clone());
        }
    }
    if unique.len() <= 1 {
        return Ok(unique);
    }
    unique.retain(|cid| !is_root_commit_id(cid));
    if unique.len() <= 1 {
        return Ok(unique);
    }
    let closure = collect_ancestor_closure(index, budget, &unique, walk_visits, charged).await?;
    let mut proper_ancestors: HashSet<&CommitId> = HashSet::new();
    for node in closure.values() {
        for p in &node.parents {
            proper_ancestors.insert(p);
        }
    }
    let heads_set: HashSet<CommitId> = unique
        .into_iter()
        .filter(|cid| !proper_ancestors.contains(cid))
        .collect();
    let sorted = kahn_reverse_topo_sort(&closure)?;
    Ok(sorted
        .into_iter()
        .filter(|cid| heads_set.contains(cid))
        .collect())
}

/// Evaluates `Ancestors` (`roots_expr == None`) and `Range` (`roots_expr == Some(...)`).
fn eval_ancestors_or_range_stream(
    ctx: RevsetContext,
    roots_expr: Option<ResolvedExpression>,
    heads_expr: ResolvedExpression,
    generation: Range<u64>,
    parents_range: Range<u32>,
) -> EventStream {
    if generation.is_empty() {
        return stream::empty().boxed_local();
    }
    run_ancestors_walk_stream(AncestorsWalkState::Init {
        ctx,
        roots_expr,
        heads_expr,
        generation,
        parents_range,
    })
}

/// Starts an `Ancestors` stream from heads that `ContainingHandle` already fetched, charged, and
/// verified for 1-hop monotonicity so spinning up the stream never double-charges `IndexWalkBudget`.
fn eval_ancestors_stream_prechecked(pre: PrecheckedAncestors) -> EventStream {
    if pre.uniq_heads.is_empty() || pre.generation.is_empty() {
        return stream::empty().boxed_local();
    }
    run_ancestors_walk_stream(AncestorsWalkState::Prechecked(pre))
}

enum AncestorsStepOutcome {
    Item(StreamEvent),
    Done,
    SpeculativeBudgetReached,
}

enum AncestorsWalkState {
    Init {
        ctx: RevsetContext,
        roots_expr: Option<ResolvedExpression>,
        heads_expr: ResolvedExpression,
        generation: Range<u64>,
        parents_range: Range<u32>,
    },
    Prechecked(PrecheckedAncestors),
    MonotonicFull {
        ctx: RevsetContext,
        orig_roots: Vec<CommitId>,
        orig_heads: Vec<CommitId>,
        parents_range: Range<u32>,
        wanted_heap: BinaryHeap<GenCommitNode>,
        wanted_seen: HashMap<CommitId, u64>,
        unwanted_heap: BinaryHeap<GenCommitNode>,
        unwanted_seen: HashMap<CommitId, u64>,
        yielded_ordered: bool,
        walk_visits: usize,
        charged: HashSet<CommitId>,
    },
    MonotonicGenRange {
        ctx: RevsetContext,
        orig_roots: Vec<CommitId>,
        orig_heads: Vec<CommitId>,
        generation: Range<u64>,
        parents_range: Range<u32>,
        wanted_heap: BinaryHeap<GenCommitNode>,
        pending_ranges: HashMap<CommitId, Vec<GenRangeItem>>,
        wanted_seen: HashMap<CommitId, u64>,
        unwanted_heap: BinaryHeap<GenCommitNode>,
        unwanted_seen: HashMap<CommitId, u64>,
        yielded_ordered: bool,
        walk_visits: usize,
        charged: HashSet<CommitId>,
        propagated_ranges: usize,
    },
    Fallback {
        remaining: VecDeque<CommitId>,
    },
    Done,
}

impl AncestorsWalkState {
    fn new_init(
        ctx: RevsetContext,
        roots_expr: Option<ResolvedExpression>,
        heads_expr: ResolvedExpression,
        generation: Range<u64>,
        parents_range: Range<u32>,
    ) -> Self {
        if generation.is_empty() {
            Self::Done
        } else {
            Self::Init {
                ctx,
                roots_expr,
                heads_expr,
                generation,
                parents_range,
            }
        }
    }

    /// Advances the walk by one emitted commit.
    ///
    /// When `speculative_visit_floor` is `Some(floor)`, this is a speculative lookahead step from
    /// `eval_filter_within_stream` (only valid after at least one commit has already been emitted):
    /// it returns [`AncestorsStepOutcome::SpeculativeBudgetReached`] without mutating walk state
    /// if advancing would expand `unwanted_heap`, drop `remaining_total_visits()` below `floor`,
    /// or exceed `max_walk_commits()`.
    async fn next_step(
        &mut self,
        speculative_visit_floor: Option<usize>,
    ) -> Result<AncestorsStepOutcome, RevsetEvaluationError> {
        loop {
            match self {
                AncestorsWalkState::Done => return Ok(AncestorsStepOutcome::Done),
                AncestorsWalkState::Fallback { remaining } => match remaining.pop_front() {
                    Some(cid) => {
                        return Ok(AncestorsStepOutcome::Item(StreamEvent::Unordered(cid)));
                    }
                    None => {
                        *self = AncestorsWalkState::Done;
                        return Ok(AncestorsStepOutcome::Done);
                    }
                },
                AncestorsWalkState::Prechecked(_) => {
                    if speculative_visit_floor.is_some() {
                        return Ok(AncestorsStepOutcome::SpeculativeBudgetReached);
                    }
                    let AncestorsWalkState::Prechecked(pre) =
                        std::mem::replace(self, AncestorsWalkState::Done)
                    else {
                        unreachable!();
                    };
                    let PrecheckedAncestors {
                        ctx,
                        uniq_heads,
                        init_nodes,
                        monotonic,
                        generation,
                        parents_range,
                        mut walk_visits,
                        mut charged,
                    } = pre;
                    let mut propagated_ranges = 0usize;
                    if !monotonic {
                        let fallback = materialize_range_fallback(
                            &ctx.index,
                            &ctx.budget,
                            &[],
                            &uniq_heads,
                            &generation,
                            &parents_range,
                            &mut walk_visits,
                            &mut charged,
                            &mut propagated_ranges,
                        )
                        .await?;
                        *self = AncestorsWalkState::Fallback {
                            remaining: VecDeque::from(fallback),
                        };
                        continue;
                    }
                    if generation == GENERATION_RANGE_FULL {
                        let mut wanted_heap = BinaryHeap::new();
                        let mut wanted_seen = HashMap::with_capacity(uniq_heads.len());
                        for h in &uniq_heads {
                            let h_gen = init_nodes[h].generation;
                            if wanted_seen.insert(h.clone(), h_gen).is_none() {
                                wanted_heap.push(GenCommitNode(h_gen, h.clone()));
                            }
                        }
                        *self = AncestorsWalkState::MonotonicFull {
                            ctx,
                            orig_roots: Vec::new(),
                            orig_heads: uniq_heads,
                            parents_range,
                            wanted_heap,
                            wanted_seen,
                            unwanted_heap: BinaryHeap::new(),
                            unwanted_seen: HashMap::new(),
                            yielded_ordered: false,
                            walk_visits,
                            charged,
                        };
                    } else {
                        let init_range = GenRangeItem::from_filter_range(&generation);
                        charge_gen_range_propagations(&mut propagated_ranges, uniq_heads.len())?;
                        let mut wanted_heap = BinaryHeap::new();
                        let mut pending_ranges: HashMap<CommitId, Vec<GenRangeItem>> =
                            HashMap::with_capacity(uniq_heads.len());
                        let mut wanted_seen = HashMap::with_capacity(uniq_heads.len());
                        for h in &uniq_heads {
                            let h_gen = init_nodes[h].generation;
                            wanted_seen.insert(h.clone(), h_gen);
                            wanted_heap.push(GenCommitNode(h_gen, h.clone()));
                            pending_ranges.insert(h.clone(), vec![init_range]);
                        }
                        *self = AncestorsWalkState::MonotonicGenRange {
                            ctx,
                            orig_roots: Vec::new(),
                            orig_heads: uniq_heads,
                            generation,
                            parents_range,
                            wanted_heap,
                            pending_ranges,
                            wanted_seen,
                            unwanted_heap: BinaryHeap::new(),
                            unwanted_seen: HashMap::new(),
                            yielded_ordered: false,
                            walk_visits,
                            charged,
                            propagated_ranges,
                        };
                    }
                }
                AncestorsWalkState::Init { .. } => {
                    if speculative_visit_floor.is_some() {
                        return Ok(AncestorsStepOutcome::SpeculativeBudgetReached);
                    }
                    let AncestorsWalkState::Init {
                        ctx,
                        roots_expr,
                        heads_expr,
                        generation,
                        parents_range,
                    } = std::mem::replace(self, AncestorsWalkState::Done)
                    else {
                        unreachable!();
                    };
                    let (root_ids, roots_unordered) = match roots_expr {
                        Some(re) => {
                            let events = collect_events(&ctx, re).await?;
                            let unordered = events
                                .iter()
                                .any(|ev| matches!(ev, StreamEvent::Unordered(_)));
                            let ids = events
                                .into_iter()
                                .map(StreamEvent::into_commit_id)
                                .collect();
                            (ids, unordered)
                        }
                        None => (Vec::new(), false),
                    };
                    let root_set: HashSet<CommitId> = root_ids.iter().cloned().collect();
                    let head_events = collect_events(&ctx, heads_expr).await?;
                    let heads_unordered = head_events
                        .iter()
                        .any(|ev| matches!(ev, StreamEvent::Unordered(_)));
                    let mut head_ids: Vec<CommitId> = head_events
                        .into_iter()
                        .map(StreamEvent::into_commit_id)
                        .collect();
                    if !root_set.is_empty() {
                        head_ids.retain(|id| !root_set.contains(id));
                    }
                    // Deduplicate head_ids preserving order.
                    let mut uniq_heads = Vec::with_capacity(head_ids.len());
                    let mut seen_h = HashSet::with_capacity(head_ids.len());
                    for h in head_ids {
                        if seen_h.insert(h.clone()) {
                            uniq_heads.push(h);
                        }
                    }
                    if uniq_heads.is_empty() {
                        return Ok(AncestorsStepOutcome::Done);
                    }

                    let mut walk_visits = 0usize;
                    let mut charged = HashSet::new();
                    let mut propagated_ranges = 0usize;
                    if roots_unordered || heads_unordered {
                        let fallback = materialize_range_fallback(
                            &ctx.index,
                            &ctx.budget,
                            &root_ids,
                            &uniq_heads,
                            &generation,
                            &parents_range,
                            &mut walk_visits,
                            &mut charged,
                            &mut propagated_ranges,
                        )
                        .await?;
                        *self = AncestorsWalkState::Fallback {
                            remaining: VecDeque::from(fallback),
                        };
                        continue;
                    }

                    let mut all_init = Vec::with_capacity(root_ids.len() + uniq_heads.len());
                    all_init.extend(root_ids.iter().cloned());
                    all_init.extend(uniq_heads.iter().cloned());
                    let init_nodes = fetch_commit_nodes_budgeted(
                        &ctx.index,
                        &ctx.budget,
                        &all_init,
                        &mut walk_visits,
                        &mut charged,
                    )
                    .await?;

                    let mut monotonic = all_init
                        .iter()
                        .all(|cid| is_valid_generation(cid, init_nodes[cid].generation));

                    // Prefetch immediate parents of roots and heads (all DAG parents) to catch
                    // 1-hop inversions or legacy rows before yielding.
                    if monotonic {
                        monotonic = check_initial_first_hop_monotonic(
                            &ctx.index,
                            &ctx.budget,
                            &root_ids,
                            &uniq_heads,
                            &init_nodes,
                            &mut walk_visits,
                            &mut charged,
                        )
                        .await?;
                    }

                    if !monotonic {
                        let fallback = materialize_range_fallback(
                            &ctx.index,
                            &ctx.budget,
                            &root_ids,
                            &uniq_heads,
                            &generation,
                            &parents_range,
                            &mut walk_visits,
                            &mut charged,
                            &mut propagated_ranges,
                        )
                        .await?;
                        *self = AncestorsWalkState::Fallback {
                            remaining: VecDeque::from(fallback),
                        };
                        continue;
                    }

                    let mut unwanted_heap = BinaryHeap::new();
                    let mut unwanted_seen = HashMap::with_capacity(root_ids.len());
                    for r in &root_ids {
                        let r_gen = init_nodes[r].generation;
                        if unwanted_seen.insert(r.clone(), r_gen).is_none() {
                            unwanted_heap.push(GenCommitNode(r_gen, r.clone()));
                        }
                    }

                    if generation == GENERATION_RANGE_FULL {
                        let mut wanted_heap = BinaryHeap::new();
                        let mut wanted_seen = HashMap::with_capacity(uniq_heads.len());
                        for h in &uniq_heads {
                            let h_gen = init_nodes[h].generation;
                            if wanted_seen.insert(h.clone(), h_gen).is_none() {
                                wanted_heap.push(GenCommitNode(h_gen, h.clone()));
                            }
                        }
                        *self = AncestorsWalkState::MonotonicFull {
                            ctx,
                            orig_roots: root_ids,
                            orig_heads: uniq_heads,
                            parents_range,
                            wanted_heap,
                            wanted_seen,
                            unwanted_heap,
                            unwanted_seen,
                            yielded_ordered: false,
                            walk_visits,
                            charged,
                        };
                    } else {
                        let init_range = GenRangeItem::from_filter_range(&generation);
                        charge_gen_range_propagations(&mut propagated_ranges, uniq_heads.len())?;
                        let mut wanted_heap = BinaryHeap::new();
                        let mut pending_ranges: HashMap<CommitId, Vec<GenRangeItem>> =
                            HashMap::with_capacity(uniq_heads.len());
                        let mut wanted_seen = HashMap::with_capacity(uniq_heads.len());
                        for h in &uniq_heads {
                            let h_gen = init_nodes[h].generation;
                            wanted_seen.insert(h.clone(), h_gen);
                            wanted_heap.push(GenCommitNode(h_gen, h.clone()));
                            pending_ranges.insert(h.clone(), vec![init_range]);
                        }
                        *self = AncestorsWalkState::MonotonicGenRange {
                            ctx,
                            orig_roots: root_ids,
                            orig_heads: uniq_heads,
                            generation,
                            parents_range,
                            wanted_heap,
                            pending_ranges,
                            wanted_seen,
                            unwanted_heap,
                            unwanted_seen,
                            yielded_ordered: false,
                            walk_visits,
                            charged,
                            propagated_ranges,
                        };
                    }
                }
                AncestorsWalkState::MonotonicFull {
                    ctx,
                    orig_roots,
                    orig_heads,
                    parents_range,
                    wanted_heap,
                    wanted_seen,
                    unwanted_heap,
                    unwanted_seen,
                    yielded_ordered,
                    walk_visits,
                    charged,
                } => {
                    if let Some(floor) = speculative_visit_floor {
                        if !*yielded_ordered {
                            return Ok(AncestorsStepOutcome::SpeculativeBudgetReached);
                        }
                        let Some(curr_ref) = wanted_heap.peek() else {
                            *self = AncestorsWalkState::Done;
                            return Ok(AncestorsStepOutcome::Done);
                        };
                        // Stop speculatively before any node lookup or walk when headroom is at
                        // `floor`, when `unwanted_heap` would need flushing (e.g. a `Range` /
                        // `mutable()` generation gap), or when `curr` is already unwanted.
                        if ctx.budget.remaining_total_visits() <= floor
                            || unwanted_heap.peek().is_some_and(|top| top >= curr_ref)
                            || unwanted_seen.contains_key(&curr_ref.1)
                        {
                            return Ok(AncestorsStepOutcome::SpeculativeBudgetReached);
                        }
                        ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
                        let curr_peek = curr_ref.clone();
                        let node = ctx
                            .index
                            .commit_node(&curr_peek.1)
                            .await
                            .map_err(index_err_to_revset_err)?;
                        for p in &node.parents {
                            if let Some(&p_gen) =
                                wanted_seen.get(p).or_else(|| unwanted_seen.get(p))
                                && (!is_valid_generation(p, p_gen) || p_gen >= curr_peek.0)
                            {
                                // Defer the post-yield corruption error until the next mandatory
                                // pull so speculative lookahead never fails ahead of pending hits.
                                return Ok(AncestorsStepOutcome::SpeculativeBudgetReached);
                            }
                        }
                        let slice = filter_parents_by_range(&node.parents, parents_range);
                        let mut to_fetch = Vec::new();
                        let mut seen_to_fetch = HashSet::new();
                        let mut uncharged_parents = 0usize;
                        for p in slice {
                            if !wanted_seen.contains_key(p)
                                && !unwanted_seen.contains_key(p)
                                && seen_to_fetch.insert(p)
                            {
                                if !charged.contains(p) {
                                    uncharged_parents = uncharged_parents.saturating_add(1);
                                }
                                to_fetch.push(p.clone());
                            }
                        }
                        let curr_self_cost = usize::from(!charged.contains(&curr_peek.1));
                        let step_visits = curr_self_cost.saturating_add(uncharged_parents);
                        if ctx
                            .budget
                            .remaining_total_visits()
                            .checked_sub(floor)
                            .is_none_or(|avail| avail < step_visits)
                            || walk_visits.saturating_add(step_visits)
                                > ctx.budget.max_walk_commits()
                        {
                            return Ok(AncestorsStepOutcome::SpeculativeBudgetReached);
                        }

                        // Step fits within `floor` and `max_walk_commits`: commit the pop and fetch.
                        let curr = wanted_heap.pop().expect("peeked wanted_heap entry");
                        if charged.insert(curr.1.clone()) {
                            ServerIndex::record_walk_visit_with_budget(&ctx.budget, walk_visits)
                                .map_err(index_err_to_revset_err)?;
                        }
                        for p in slice {
                            if !wanted_seen.contains_key(p)
                                && let Some(&p_gen) = unwanted_seen.get(p)
                            {
                                wanted_seen.insert(p.clone(), p_gen);
                            }
                        }
                        if !to_fetch.is_empty() {
                            let fetched = fetch_commit_nodes_budgeted(
                                &ctx.index,
                                &ctx.budget,
                                &to_fetch,
                                walk_visits,
                                charged,
                            )
                            .await?;
                            for p in &to_fetch {
                                let p_gen = fetched[p].generation;
                                if !is_valid_generation(p, p_gen) || p_gen >= curr.0 {
                                    *self = AncestorsWalkState::Done;
                                    return Err(non_monotonic_post_yield_error(&curr));
                                }
                            }
                            for p in to_fetch {
                                let p_gen = fetched[&p].generation;
                                if wanted_seen.insert(p.clone(), p_gen).is_none() {
                                    wanted_heap.push(GenCommitNode(p_gen, p));
                                }
                            }
                        }
                        return Ok(AncestorsStepOutcome::Item(StreamEvent::Ordered(curr)));
                    }

                    let Some(curr) = wanted_heap.pop() else {
                        *self = AncestorsWalkState::Done;
                        return Ok(AncestorsStepOutcome::Done);
                    };
                    if charged.insert(curr.1.clone()) {
                        ServerIndex::record_walk_visit_with_budget(&ctx.budget, walk_visits)
                            .map_err(index_err_to_revset_err)?;
                    } else {
                        ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
                    }

                    let flush_res = flush_unwanted_until(
                        &ctx.index,
                        &ctx.budget,
                        unwanted_heap,
                        unwanted_seen,
                        &curr,
                        walk_visits,
                        charged,
                    )
                    .await?;
                    let Some(is_unwanted) = flush_res else {
                        if *yielded_ordered {
                            *self = AncestorsWalkState::Done;
                            return Err(non_monotonic_post_yield_error(&curr));
                        }
                        let mut propagated_ranges = 0usize;
                        let fallback = materialize_range_fallback(
                            &ctx.index,
                            &ctx.budget,
                            orig_roots,
                            orig_heads,
                            &GENERATION_RANGE_FULL,
                            parents_range,
                            walk_visits,
                            charged,
                            &mut propagated_ranges,
                        )
                        .await?;
                        *self = AncestorsWalkState::Fallback {
                            remaining: VecDeque::from(fallback),
                        };
                        continue;
                    };
                    if is_unwanted || unwanted_seen.contains_key(&curr.1) {
                        continue;
                    }

                    let node = ctx
                        .index
                        .commit_node(&curr.1)
                        .await
                        .map_err(index_err_to_revset_err)?;
                    let slice = filter_parents_by_range(&node.parents, parents_range);
                    let mut to_fetch = Vec::new();
                    let mut non_monotonic = false;
                    // Validate all already-known DAG parents (`wanted_seen` / `unwanted_seen`) for
                    // monotonicity, but only fetch unvisited parents inside `parents_range` so
                    // restricted walks (such as `first_ancestors`) avoid fetching every parent of
                    // an octopus merge.
                    for p in &node.parents {
                        if let Some(&p_gen) = wanted_seen.get(p).or_else(|| unwanted_seen.get(p))
                            && (!is_valid_generation(p, p_gen) || p_gen >= curr.0)
                        {
                            non_monotonic = true;
                            break;
                        }
                    }
                    if !non_monotonic {
                        for p in slice {
                            if !wanted_seen.contains_key(p) {
                                if let Some(&p_gen) = unwanted_seen.get(p) {
                                    wanted_seen.insert(p.clone(), p_gen);
                                } else {
                                    to_fetch.push(p.clone());
                                }
                            }
                        }
                    }
                    if !non_monotonic && !to_fetch.is_empty() {
                        let fetched = fetch_commit_nodes_budgeted(
                            &ctx.index,
                            &ctx.budget,
                            &to_fetch,
                            walk_visits,
                            charged,
                        )
                        .await?;
                        for p in &to_fetch {
                            let p_gen = fetched[p].generation;
                            if !is_valid_generation(p, p_gen) || p_gen >= curr.0 {
                                non_monotonic = true;
                                break;
                            }
                        }
                        if !non_monotonic {
                            for p in to_fetch {
                                let p_gen = fetched[&p].generation;
                                if wanted_seen.insert(p.clone(), p_gen).is_none() {
                                    wanted_heap.push(GenCommitNode(p_gen, p));
                                }
                            }
                        }
                    }
                    if non_monotonic {
                        if *yielded_ordered {
                            *self = AncestorsWalkState::Done;
                            return Err(non_monotonic_post_yield_error(&curr));
                        }
                        let mut propagated_ranges = 0usize;
                        let fallback = materialize_range_fallback(
                            &ctx.index,
                            &ctx.budget,
                            orig_roots,
                            orig_heads,
                            &GENERATION_RANGE_FULL,
                            parents_range,
                            walk_visits,
                            charged,
                            &mut propagated_ranges,
                        )
                        .await?;
                        *self = AncestorsWalkState::Fallback {
                            remaining: VecDeque::from(fallback),
                        };
                        continue;
                    }

                    *yielded_ordered = true;
                    return Ok(AncestorsStepOutcome::Item(StreamEvent::Ordered(curr)));
                }
                AncestorsWalkState::MonotonicGenRange {
                    ctx,
                    orig_roots,
                    orig_heads,
                    generation,
                    parents_range,
                    wanted_heap,
                    pending_ranges,
                    wanted_seen,
                    unwanted_heap,
                    unwanted_seen,
                    yielded_ordered,
                    walk_visits,
                    charged,
                    propagated_ranges,
                } => {
                    if speculative_visit_floor.is_some() {
                        return Ok(AncestorsStepOutcome::SpeculativeBudgetReached);
                    }
                    let Some(curr) = wanted_heap.pop() else {
                        *self = AncestorsWalkState::Done;
                        return Ok(AncestorsStepOutcome::Done);
                    };
                    if charged.insert(curr.1.clone()) {
                        ServerIndex::record_walk_visit_with_budget(&ctx.budget, walk_visits)
                            .map_err(index_err_to_revset_err)?;
                    } else {
                        ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
                    }

                    let ranges = pending_ranges.remove(&curr.1).unwrap_or_default();

                    let flush_res = flush_unwanted_until(
                        &ctx.index,
                        &ctx.budget,
                        unwanted_heap,
                        unwanted_seen,
                        &curr,
                        walk_visits,
                        charged,
                    )
                    .await?;
                    let Some(is_unwanted) = flush_res else {
                        if *yielded_ordered {
                            *self = AncestorsWalkState::Done;
                            return Err(non_monotonic_post_yield_error(&curr));
                        }
                        let fallback = materialize_range_fallback(
                            &ctx.index,
                            &ctx.budget,
                            orig_roots,
                            orig_heads,
                            generation,
                            parents_range,
                            walk_visits,
                            charged,
                            propagated_ranges,
                        )
                        .await?;
                        *self = AncestorsWalkState::Fallback {
                            remaining: VecDeque::from(fallback),
                        };
                        continue;
                    };
                    if is_unwanted || unwanted_seen.contains_key(&curr.1) {
                        continue;
                    }

                    let (some_in_range, next_ranges) =
                        merge_and_advance_gen_ranges(ranges, generation.end);

                    let node = ctx
                        .index
                        .commit_node(&curr.1)
                        .await
                        .map_err(index_err_to_revset_err)?;
                    let mut non_monotonic = false;
                    for p in &node.parents {
                        if let Some(&p_gen) = wanted_seen.get(p).or_else(|| unwanted_seen.get(p))
                            && (!is_valid_generation(p, p_gen) || p_gen >= curr.0)
                        {
                            non_monotonic = true;
                            break;
                        }
                    }

                    if !non_monotonic && !next_ranges.is_empty() {
                        let slice = filter_parents_by_range(&node.parents, parents_range);
                        let mut to_fetch = Vec::new();
                        for p in slice {
                            if !wanted_seen.contains_key(p) {
                                if let Some(&p_gen) = unwanted_seen.get(p) {
                                    wanted_seen.insert(p.clone(), p_gen);
                                } else {
                                    to_fetch.push(p.clone());
                                }
                            }
                        }
                        if !to_fetch.is_empty() {
                            let fetched = fetch_commit_nodes_budgeted(
                                &ctx.index,
                                &ctx.budget,
                                &to_fetch,
                                walk_visits,
                                charged,
                            )
                            .await?;
                            for p in &to_fetch {
                                let p_gen = fetched[p].generation;
                                if !is_valid_generation(p, p_gen) || p_gen >= curr.0 {
                                    non_monotonic = true;
                                    break;
                                }
                            }
                            if !non_monotonic {
                                for p in to_fetch {
                                    let p_gen = fetched[&p].generation;
                                    wanted_seen.insert(p, p_gen);
                                }
                            }
                        }
                        if !non_monotonic {
                            let mut seen_parents =
                                (slice.len() > 1).then(|| HashSet::with_capacity(slice.len()));
                            for p in slice {
                                ServerIndex::check_rpc_deadline()
                                    .map_err(index_err_to_revset_err)?;
                                if let Some(seen) = seen_parents.as_mut()
                                    && !seen.insert(p)
                                {
                                    continue;
                                }
                                charge_gen_range_propagations(
                                    propagated_ranges,
                                    next_ranges.len(),
                                )?;
                                let p_gen = wanted_seen[p];
                                match pending_ranges.entry(p.clone()) {
                                    Entry::Vacant(entry) => {
                                        wanted_heap.push(GenCommitNode(p_gen, p.clone()));
                                        entry.insert(next_ranges.clone());
                                    }
                                    Entry::Occupied(mut entry) => {
                                        entry.get_mut().extend(next_ranges.iter().copied());
                                    }
                                }
                            }
                        }
                    } else if !non_monotonic && some_in_range {
                        // Leaf depth (`next_ranges.is_empty()`): fetch and validate 1-hop parent
                        // monotonicity for all unvisited DAG parents before emitting
                        // `StreamEvent::Ordered(curr)`, matching `order_commit_ids` and
                        // `check_initial_first_hop_monotonic`.
                        let mut to_fetch = Vec::new();
                        for p in &node.parents {
                            if !is_root_commit_id(p)
                                && !wanted_seen.contains_key(p)
                                && !unwanted_seen.contains_key(p)
                            {
                                to_fetch.push(p.clone());
                            }
                        }
                        if !to_fetch.is_empty() {
                            let fetched = fetch_commit_nodes_budgeted(
                                &ctx.index,
                                &ctx.budget,
                                &to_fetch,
                                walk_visits,
                                charged,
                            )
                            .await?;
                            for p in to_fetch {
                                let p_gen = fetched[&p].generation;
                                if !is_valid_generation(&p, p_gen) || p_gen >= curr.0 {
                                    non_monotonic = true;
                                    break;
                                }
                                wanted_seen.insert(p, p_gen);
                            }
                        }
                    }

                    if non_monotonic {
                        if *yielded_ordered {
                            *self = AncestorsWalkState::Done;
                            return Err(non_monotonic_post_yield_error(&curr));
                        }
                        let fallback = materialize_range_fallback(
                            &ctx.index,
                            &ctx.budget,
                            orig_roots,
                            orig_heads,
                            generation,
                            parents_range,
                            walk_visits,
                            charged,
                            propagated_ranges,
                        )
                        .await?;
                        *self = AncestorsWalkState::Fallback {
                            remaining: VecDeque::from(fallback),
                        };
                        continue;
                    }

                    if some_in_range {
                        *yielded_ordered = true;
                        return Ok(AncestorsStepOutcome::Item(StreamEvent::Ordered(curr)));
                    }
                }
            }
        }
    }
}

fn run_ancestors_walk_stream(init: AncestorsWalkState) -> EventStream {
    stream::try_unfold(init, |mut state| async move {
        match state.next_step(None).await? {
            AncestorsStepOutcome::Item(ev) => Ok(Some((ev, state))),
            AncestorsStepOutcome::Done => Ok(None),
            AncestorsStepOutcome::SpeculativeBudgetReached => {
                unreachable!("non-speculative step never returns SpeculativeBudgetReached")
            }
        }
    })
    .boxed_local()
}

/// Advances `unwanted_heap` until its top is strictly less than `target`.
/// Returns `Ok(Some(true))` if `target` was encountered in `unwanted_heap`,
/// `Ok(Some(false))` if not, or `Ok(None)` if a non-monotonic parent edge was observed.
async fn flush_unwanted_until(
    index: &ServerIndex,
    budget: &IndexWalkBudget,
    unwanted_heap: &mut BinaryHeap<GenCommitNode>,
    unwanted_seen: &mut HashMap<CommitId, u64>,
    target: &GenCommitNode,
    walk_visits: &mut usize,
    charged: &mut HashSet<CommitId>,
) -> Result<Option<bool>, RevsetEvaluationError> {
    while unwanted_heap.peek().is_some_and(|top| top >= target) {
        let Some(u) = unwanted_heap.pop() else {
            break;
        };
        if charged.insert(u.1.clone()) {
            ServerIndex::record_walk_visit_with_budget(budget, walk_visits)
                .map_err(index_err_to_revset_err)?;
        } else {
            ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
        }
        let matched = u.1 == target.1;
        let node = index
            .commit_node(&u.1)
            .await
            .map_err(index_err_to_revset_err)?;
        let mut to_fetch = Vec::new();
        for p in node.parents {
            if let Some(&p_gen) = unwanted_seen.get(&p) {
                if !is_valid_generation(&p, p_gen) || p_gen >= u.0 {
                    return Ok(None);
                }
            } else {
                to_fetch.push(p);
            }
        }
        if !to_fetch.is_empty() {
            let fetched =
                fetch_commit_nodes_budgeted(index, budget, &to_fetch, walk_visits, charged).await?;
            for p in to_fetch {
                let p_gen = fetched[&p].generation;
                if !is_valid_generation(&p, p_gen) || p_gen >= u.0 {
                    return Ok(None);
                }
                if unwanted_seen.insert(p.clone(), p_gen).is_none() {
                    unwanted_heap.push(GenCommitNode(p_gen, p));
                }
            }
        }
        if matched {
            return Ok(Some(true));
        }
    }
    Ok(Some(false))
}

/// Non-monotonic / legacy-generation fallback for `Ancestors` and `Range`.
/// Materializes unwanted roots (all parents) and reachable heads (within `parents_range`
/// and `generation.end`), then runs Kahn's reverse-topological sort and interval filtering.
#[allow(clippy::too_many_arguments)]
async fn materialize_range_fallback(
    index: &ServerIndex,
    budget: &IndexWalkBudget,
    root_ids: &[CommitId],
    head_ids: &[CommitId],
    generation: &Range<u64>,
    parents_range: &Range<u32>,
    walk_visits: &mut usize,
    charged: &mut HashSet<CommitId>,
    propagated_ranges: &mut usize,
) -> Result<Vec<CommitId>, RevsetEvaluationError> {
    if head_ids.is_empty() || generation.is_empty() {
        return Ok(Vec::new());
    }

    let unwanted_nodes = if root_ids.is_empty() {
        HashMap::new()
    } else {
        collect_ancestor_closure(index, budget, root_ids, walk_visits, charged).await?
    };

    // BFS from `head_ids` along `parents_range`, stopping at `unwanted_nodes` and depth >= `generation.end`.
    let mut reachable: HashMap<CommitId, CommitGraphNode> = HashMap::new();
    let mut min_depth: HashMap<CommitId, u64> = HashMap::new();
    let mut wave: Vec<CommitId> = Vec::new();
    let mut start_heads: Vec<CommitId> = Vec::new();
    for h in head_ids {
        if !unwanted_nodes.contains_key(h) && !min_depth.contains_key(h) {
            min_depth.insert(h.clone(), 0);
            wave.push(h.clone());
            start_heads.push(h.clone());
        }
    }
    let mut depth = 0u64;
    while !wave.is_empty() {
        let fetched =
            fetch_commit_nodes_budgeted(index, budget, &wave, walk_visits, charged).await?;
        let mut next_wave = Vec::new();
        let can_expand = depth.saturating_add(1) < generation.end;
        for cid in wave {
            let node = fetched[&cid].clone();
            if can_expand {
                for p in filter_parents_by_range(&node.parents, parents_range) {
                    if !unwanted_nodes.contains_key(p) && !min_depth.contains_key(p) {
                        min_depth.insert(p.clone(), depth + 1);
                        next_wave.push(p.clone());
                    }
                }
            }
            reachable.insert(cid, node);
        }
        depth = depth.saturating_add(1);
        wave = next_wave;
    }

    if reachable.is_empty() {
        return Ok(Vec::new());
    }

    // For single-commit results or full parent+generation ranges (`::heads ~ ::roots` is convex
    // in the commit DAG), induced edges suffice for Kahn's sort without walking the full ancestor
    // closure. For multi-commit restricted ranges, close over ancestors so non-convex subsets
    // still emit children before all transitive parents.
    let sorted = if reachable.len() <= 1
        || (parents_range == &PARENTS_RANGE_FULL && generation == &GENERATION_RANGE_FULL)
    {
        kahn_reverse_topo_sort(&reachable)?
    } else {
        let keys: Vec<CommitId> = reachable.keys().cloned().collect();
        let closure = collect_ancestor_closure(index, budget, &keys, walk_visits, charged).await?;
        kahn_reverse_topo_sort(&closure)?
            .into_iter()
            .filter(|cid| reachable.contains_key(cid))
            .collect()
    };

    if generation == &GENERATION_RANGE_FULL {
        return Ok(sorted);
    }

    // Propagate distance intervals in reverse-topological order (children before parents).
    let init_range = GenRangeItem::from_filter_range(generation);
    charge_gen_range_propagations(propagated_ranges, start_heads.len())?;
    let mut incoming: HashMap<CommitId, Vec<GenRangeItem>> = HashMap::new();
    for h in start_heads {
        incoming.entry(h).or_default().push(init_range);
    }

    let mut out = Vec::new();
    for cid in sorted {
        ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
        let Some(ranges) = incoming.remove(&cid) else {
            continue;
        };
        let (some_in_range, next_ranges) = merge_and_advance_gen_ranges(ranges, generation.end);
        if !next_ranges.is_empty() {
            let node = &reachable[&cid];
            let slice = filter_parents_by_range(&node.parents, parents_range);
            let mut seen_parents = (slice.len() > 1).then(|| HashSet::with_capacity(slice.len()));
            for p in slice {
                ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
                if let Some(seen) = seen_parents.as_mut()
                    && !seen.insert(p)
                {
                    continue;
                }
                if reachable.contains_key(p) {
                    charge_gen_range_propagations(propagated_ranges, next_ranges.len())?;
                    incoming
                        .entry(p.clone())
                        .or_default()
                        .extend(next_ranges.iter().copied());
                }
            }
        }
        if some_in_range {
            out.push(cid);
        }
    }
    Ok(out)
}

/// Evaluates `DagRange { roots, heads, generation_from_roots }` (`roots::heads`).
/// Prunes ancestor walks at `min(gen(roots))` when generations are valid and monotonic, and
/// implements any-path generation-range semantics matching `jj-default-index`.
fn eval_dag_range_stream(
    ctx: RevsetContext,
    roots_expr: ResolvedExpression,
    heads_expr: ResolvedExpression,
    generation_from_roots: Range<u64>,
) -> EventStream {
    if generation_from_roots.is_empty() {
        return stream::empty().boxed_local();
    }
    stream::once(async move {
        let root_events = collect_events(&ctx, roots_expr).await?;
        if root_events.is_empty() {
            return Ok::<_, RevsetEvaluationError>(events_from_vec(Vec::new()));
        }
        let head_events = collect_events(&ctx, heads_expr).await?;
        if head_events.is_empty() {
            return Ok(events_from_vec(Vec::new()));
        }
        let any_unordered = root_events
            .iter()
            .chain(head_events.iter())
            .any(|ev| matches!(ev, StreamEvent::Unordered(_)));
        let root_ids: Vec<CommitId> = root_events
            .into_iter()
            .map(StreamEvent::into_commit_id)
            .collect();
        let head_ids: Vec<CommitId> = head_events
            .into_iter()
            .map(StreamEvent::into_commit_id)
            .collect();
        let events = eval_dag_range_ids(
            &ctx.index,
            &ctx.budget,
            &root_ids,
            &head_ids,
            &generation_from_roots,
            !any_unordered,
        )
        .await?;
        Ok(events_from_vec(events))
    })
    .try_flatten()
    .boxed_local()
}

async fn eval_dag_range_ids(
    index: &ServerIndex,
    budget: &IndexWalkBudget,
    root_ids: &[CommitId],
    head_ids: &[CommitId],
    generation_from_roots: &Range<u64>,
    allow_monotonic: bool,
) -> Result<Vec<StreamEvent>, RevsetEvaluationError> {
    if root_ids.is_empty() || head_ids.is_empty() || generation_from_roots.is_empty() {
        return Ok(Vec::new());
    }
    let root_set: HashSet<CommitId> = root_ids.iter().cloned().collect();
    let children_only = generation_from_roots == &(1..2);

    // Collect ancestors of `head_ids` down to `min_root_gen` (or `> min_root_gen` for `1..2`).
    // If any input stream was `Unordered`, or a direct / 1-hop / mid-walk non-monotonic edge
    // is detected, route through the unpruned Kahn fallback.
    let mut walk_visits = 0usize;
    let mut charged = HashSet::new();
    let (candidate_nodes, ordered_desc, used_monotonic) = if allow_monotonic {
        let mut all_init = Vec::with_capacity(root_ids.len() + head_ids.len());
        all_init.extend(root_ids.iter().cloned());
        all_init.extend(head_ids.iter().cloned());
        let init_nodes =
            fetch_commit_nodes_budgeted(index, budget, &all_init, &mut walk_visits, &mut charged)
                .await?;

        let mut monotonic = all_init
            .iter()
            .all(|cid| is_valid_generation(cid, init_nodes[cid].generation));

        // Check direct and 1-hop parent monotonicity for both `root_ids` and `head_ids` before
        // pruning at `min_root_gen` so legacy or inverted edges on either side fall back cleanly.
        if monotonic {
            monotonic = check_initial_first_hop_monotonic(
                index,
                budget,
                root_ids,
                head_ids,
                &init_nodes,
                &mut walk_visits,
                &mut charged,
            )
            .await?;
        }

        if monotonic {
            let min_root_gen = root_ids
                .iter()
                .map(|r| init_nodes[r].generation)
                .min()
                .unwrap_or(0);
            match walk_ancestors_down_to_gen(
                index,
                budget,
                head_ids,
                &init_nodes,
                min_root_gen,
                children_only,
                &mut walk_visits,
                &mut charged,
            )
            .await?
            {
                Some((nodes, desc)) => (nodes, desc, true),
                None => {
                    let closure = collect_ancestor_closure(
                        index,
                        budget,
                        head_ids,
                        &mut walk_visits,
                        &mut charged,
                    )
                    .await?;
                    let desc = kahn_reverse_topo_sort(&closure)?;
                    (closure, desc, false)
                }
            }
        } else {
            let closure =
                collect_ancestor_closure(index, budget, head_ids, &mut walk_visits, &mut charged)
                    .await?;
            let desc = kahn_reverse_topo_sort(&closure)?;
            (closure, desc, false)
        }
    } else {
        let closure =
            collect_ancestor_closure(index, budget, head_ids, &mut walk_visits, &mut charged)
                .await?;
        let desc = kahn_reverse_topo_sort(&closure)?;
        (closure, desc, false)
    };

    // Fast path for direct children (`roots+`, i.e. `1..2`).
    if children_only {
        let mut out = Vec::new();
        for cid in ordered_desc {
            if candidate_nodes[&cid]
                .parents
                .iter()
                .any(|p| root_set.contains(p))
            {
                if used_monotonic {
                    out.push(StreamEvent::Ordered(GenCommitNode(
                        candidate_nodes[&cid].generation,
                        cid,
                    )));
                } else {
                    out.push(StreamEvent::Unordered(cid));
                }
            }
        }
        return Ok(out);
    }

    // Forward pass in topological order (parents before children = reverse of `ordered_desc`).
    if generation_from_roots == &GENERATION_RANGE_FULL {
        let mut reachable: HashSet<CommitId> = HashSet::new();
        let mut asc_matches = Vec::new();
        for cid in ordered_desc.into_iter().rev() {
            let is_match = root_set.contains(&cid)
                || candidate_nodes[&cid]
                    .parents
                    .iter()
                    .any(|p| reachable.contains(p));
            if is_match {
                reachable.insert(cid.clone());
                asc_matches.push(cid);
            }
        }
        asc_matches.reverse();
        return Ok(asc_matches
            .into_iter()
            .map(|cid| {
                if used_monotonic {
                    StreamEvent::Ordered(GenCommitNode(candidate_nodes[&cid].generation, cid))
                } else {
                    StreamEvent::Unordered(cid)
                }
            })
            .collect());
    }

    // General `generation_from_roots` (any-path semantics): build reverse children adjacency
    // over `candidate_nodes` and propagate `GenRangeItem` intervals from reachable roots.
    let mut children_map: HashMap<CommitId, Vec<CommitId>> =
        HashMap::with_capacity(candidate_nodes.len());
    for (cid, node) in &candidate_nodes {
        ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
        let mut seen_parents =
            (node.parents.len() > 1).then(|| HashSet::with_capacity(node.parents.len()));
        for p in &node.parents {
            if let Some(seen) = seen_parents.as_mut()
                && !seen.insert(p)
            {
                continue;
            }
            if candidate_nodes.contains_key(p) {
                children_map.entry(p.clone()).or_default().push(cid.clone());
            }
        }
    }

    let init_range = GenRangeItem::from_filter_range(generation_from_roots);
    let mut incoming: HashMap<CommitId, Vec<GenRangeItem>> = HashMap::new();
    let mut propagated_ranges = 0usize;
    for r in &root_set {
        if candidate_nodes.contains_key(r) {
            charge_gen_range_propagations(&mut propagated_ranges, 1)?;
            incoming.entry(r.clone()).or_default().push(init_range);
        }
    }

    let mut asc_matches = Vec::new();
    for cid in ordered_desc.into_iter().rev() {
        ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
        let Some(ranges) = incoming.remove(&cid) else {
            continue;
        };
        let (some_in_range, next_ranges) =
            merge_and_advance_gen_ranges(ranges, generation_from_roots.end);
        if !next_ranges.is_empty()
            && let Some(children) = children_map.get(&cid)
        {
            for ch in children {
                ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
                charge_gen_range_propagations(&mut propagated_ranges, next_ranges.len())?;
                incoming
                    .entry(ch.clone())
                    .or_default()
                    .extend(next_ranges.iter().copied());
            }
        }
        if some_in_range {
            asc_matches.push(cid);
        }
    }
    asc_matches.reverse();
    Ok(asc_matches
        .into_iter()
        .map(|cid| {
            if used_monotonic {
                StreamEvent::Ordered(GenCommitNode(candidate_nodes[&cid].generation, cid))
            } else {
                StreamEvent::Unordered(cid)
            }
        })
        .collect())
}

/// Walks ancestors of `head_ids` in descending `(generation, commit_id)` order, pruning any
/// commit strictly below `min_gen` (or `<= min_gen` when `strict_gt` is true).
/// Returns `Ok(None)` if a non-monotonic parent edge is detected.
#[allow(clippy::too_many_arguments)]
async fn walk_ancestors_down_to_gen(
    index: &ServerIndex,
    budget: &IndexWalkBudget,
    head_ids: &[CommitId],
    init_nodes: &HashMap<CommitId, CommitGraphNode>,
    min_gen: u64,
    strict_gt: bool,
    walk_visits: &mut usize,
    charged: &mut HashSet<CommitId>,
) -> Result<Option<(HashMap<CommitId, CommitGraphNode>, Vec<CommitId>)>, RevsetEvaluationError> {
    let keep = |g: u64| if strict_gt { g > min_gen } else { g >= min_gen };

    let mut heap = BinaryHeap::new();
    let mut queued = HashSet::new();
    let mut pruned_gens: HashMap<CommitId, u64> = HashMap::new();
    let mut nodes: HashMap<CommitId, CommitGraphNode> = HashMap::new();
    for h in head_ids {
        let node = &init_nodes[h];
        if keep(node.generation) && queued.insert(h.clone()) {
            heap.push(GenCommitNode(node.generation, h.clone()));
            nodes.insert(h.clone(), node.clone());
        }
    }

    let mut desc = Vec::new();
    while let Some(GenCommitNode(curr_gen, curr_id)) = heap.pop() {
        if charged.insert(curr_id.clone()) {
            ServerIndex::record_walk_visit_with_budget(budget, walk_visits)
                .map_err(index_err_to_revset_err)?;
        } else {
            ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
        }
        desc.push(curr_id.clone());
        let parents = nodes[&curr_id].parents.clone();
        let mut to_fetch = Vec::new();
        for p in parents {
            if let Some(p_node) = nodes.get(&p) {
                if !is_valid_generation(&p, p_node.generation) || p_node.generation >= curr_gen {
                    return Ok(None);
                }
            } else if let Some(&p_gen) = pruned_gens.get(&p) {
                if p_gen >= curr_gen {
                    return Ok(None);
                }
            } else {
                to_fetch.push(p);
            }
        }
        if to_fetch.is_empty() {
            continue;
        }
        let fetched =
            fetch_commit_nodes_budgeted(index, budget, &to_fetch, walk_visits, charged).await?;
        for p in to_fetch {
            let p_node = fetched[&p].clone();
            if !is_valid_generation(&p, p_node.generation) || p_node.generation >= curr_gen {
                return Ok(None);
            }
            if keep(p_node.generation) {
                if queued.insert(p.clone()) {
                    heap.push(GenCommitNode(p_node.generation, p.clone()));
                    nodes.insert(p, p_node);
                }
            } else {
                pruned_gens.insert(p, p_node.generation);
            }
        }
    }
    Ok(Some((nodes, desc)))
}

fn eval_reachable_stream(
    ctx: RevsetContext,
    sources_expr: ResolvedExpression,
    domain_expr: ResolvedExpression,
) -> EventStream {
    stream::once(async move {
        let domain_events = collect_events(&ctx, domain_expr).await?;
        if domain_events.is_empty() {
            return Ok::<_, RevsetEvaluationError>(events_from_vec(Vec::new()));
        }
        let domain_ids: Vec<CommitId> = domain_events
            .iter()
            .map(|e| e.commit_id().clone())
            .collect();
        let domain_idx: HashMap<CommitId, usize> = domain_ids
            .iter()
            .enumerate()
            .map(|(i, cid)| (cid.clone(), i))
            .collect();
        let mut walk_visits = 0usize;
        let mut charged = HashSet::new();
        let nodes = fetch_commit_nodes_budgeted(
            &ctx.index,
            &ctx.budget,
            &domain_ids,
            &mut walk_visits,
            &mut charged,
        )
        .await?;

        let mut parent_uf: Vec<usize> = (0..domain_ids.len()).collect();
        fn uf_find(parent: &mut [usize], mut x: usize) -> usize {
            while parent[x] != x {
                parent[x] = parent[parent[x]];
                x = parent[x];
            }
            x
        }
        fn uf_union(parent: &mut [usize], a: usize, b: usize) {
            let ra = uf_find(parent, a);
            let rb = uf_find(parent, b);
            if ra != rb {
                parent[ra] = rb;
            }
        }

        for (idx, cid) in domain_ids.iter().enumerate() {
            for p in &nodes[cid].parents {
                if let Some(&p_idx) = domain_idx.get(p) {
                    uf_union(&mut parent_uf, idx, p_idx);
                }
            }
        }
        let domain_reps: Vec<usize> = (0..domain_ids.len())
            .map(|i| uf_find(&mut parent_uf, i))
            .collect();

        let sources_handle = ContainingHandle::new(ctx.clone(), sources_expr);
        let mut active_reps: HashSet<usize> = HashSet::new();
        for (cid, &rep) in domain_ids.iter().zip(&domain_reps) {
            if active_reps.contains(&rep) {
                continue;
            }
            if sources_handle.contains(cid).await? {
                active_reps.insert(rep);
            }
        }

        let downgrade_unordered = sources_handle.is_unordered();
        let filtered: Vec<StreamEvent> = domain_events
            .into_iter()
            .zip(domain_reps)
            .filter_map(|(ev, rep)| {
                active_reps.contains(&rep).then(|| {
                    if downgrade_unordered {
                        StreamEvent::Unordered(ev.into_commit_id())
                    } else {
                        ev
                    }
                })
            })
            .collect();
        Ok(events_from_vec(filtered))
    })
    .try_flatten()
    .boxed_local()
}

fn eval_heads_stream(ctx: RevsetContext, candidates_expr: ResolvedExpression) -> EventStream {
    stream::once(async move {
        let cand_events = collect_events(&ctx, candidates_expr).await?;
        if cand_events.is_empty() {
            return Ok::<_, RevsetEvaluationError>(events_from_vec(Vec::new()));
        }
        let any_unordered = cand_events
            .iter()
            .any(|ev| matches!(ev, StreamEvent::Unordered(_)));
        let cand_ids: Vec<CommitId> = cand_events
            .into_iter()
            .map(StreamEvent::into_commit_id)
            .collect();
        let mut walk_visits = 0usize;
        let mut charged = HashSet::new();
        let mut monotonic = !any_unordered;
        if monotonic && cand_ids.len() > 1 {
            let init_nodes = fetch_commit_nodes_budgeted(
                &ctx.index,
                &ctx.budget,
                &cand_ids,
                &mut walk_visits,
                &mut charged,
            )
            .await?;
            monotonic = cand_ids
                .iter()
                .all(|cid| is_valid_generation(cid, init_nodes[cid].generation));
            if monotonic {
                monotonic = check_initial_first_hop_monotonic(
                    &ctx.index,
                    &ctx.budget,
                    &[],
                    &cand_ids,
                    &init_nodes,
                    &mut walk_visits,
                    &mut charged,
                )
                .await?;
            }
        }
        if !monotonic {
            let heads = compute_heads_unpruned(
                &ctx.index,
                &ctx.budget,
                &cand_ids,
                &mut walk_visits,
                &mut charged,
            )
            .await?;
            return Ok(events_from_vec(
                heads.into_iter().map(StreamEvent::Unordered).collect(),
            ));
        }
        let (heads, used_monotonic) = ctx
            .index
            .heads_with_monotonicity(&ctx.budget, &mut cand_ids.iter())
            .await
            .map_err(index_err_to_revset_err)?;
        let events = if used_monotonic {
            order_commit_ids(&ctx.index, &ctx.budget, heads).await?
        } else {
            heads.into_iter().map(StreamEvent::Unordered).collect()
        };
        Ok(events_from_vec(events))
    })
    .try_flatten()
    .boxed_local()
}

fn eval_heads_range_stream(
    ctx: RevsetContext,
    roots_expr: ResolvedExpression,
    heads_expr: ResolvedExpression,
    parents_range: Range<u32>,
    filter: Option<ResolvedPredicateExpression>,
) -> EventStream {
    stream::once(async move {
        let root_events = collect_events(&ctx, roots_expr).await?;
        let roots_unordered = root_events
            .iter()
            .any(|ev| matches!(ev, StreamEvent::Unordered(_)));
        let root_ids: Vec<CommitId> = root_events
            .into_iter()
            .map(StreamEvent::into_commit_id)
            .collect();
        let root_set: HashSet<CommitId> = root_ids.iter().cloned().collect();
        let head_events = collect_events(&ctx, heads_expr).await?;
        let heads_unordered = head_events
            .iter()
            .any(|ev| matches!(ev, StreamEvent::Unordered(_)));
        let mut head_ids: Vec<CommitId> = head_events
            .into_iter()
            .map(StreamEvent::into_commit_id)
            .collect();
        head_ids.retain(|id| !root_set.contains(id));
        if head_ids.is_empty() {
            return Ok::<_, RevsetEvaluationError>(events_from_vec(Vec::new()));
        }

        let compiled_filter = filter.as_ref().map(|p| compile_predicate(&ctx, p));
        let mut predicate_cache: HashMap<CommitId, bool> = HashMap::new();
        let mut walk_visits = 0usize;
        let mut charged = HashSet::new();

        if !roots_unordered && !heads_unordered {
            let mut all_init = Vec::with_capacity(root_ids.len() + head_ids.len());
            all_init.extend(root_ids.iter().cloned());
            all_init.extend(head_ids.iter().cloned());
            let init_nodes = fetch_commit_nodes_budgeted(
                &ctx.index,
                &ctx.budget,
                &all_init,
                &mut walk_visits,
                &mut charged,
            )
            .await?;
            let mut init_monotonic = all_init
                .iter()
                .all(|cid| is_valid_generation(cid, init_nodes[cid].generation));
            if init_monotonic {
                init_monotonic = check_initial_first_hop_monotonic(
                    &ctx.index,
                    &ctx.budget,
                    &root_ids,
                    &head_ids,
                    &init_nodes,
                    &mut walk_visits,
                    &mut charged,
                )
                .await?;
            }

            if init_monotonic
                && let Some(found) = heads_range_monotonic(
                    &ctx,
                    &root_ids,
                    &head_ids,
                    &init_nodes,
                    &parents_range,
                    compiled_filter.as_ref(),
                    &mut predicate_cache,
                    &mut walk_visits,
                    &mut charged,
                )
                .await?
            {
                return Ok(events_from_vec(
                    found.into_iter().map(StreamEvent::Ordered).collect(),
                ));
            }
        }

        let heads = if let Some(pred) = compiled_filter.as_ref() {
            // Non-monotonic fallback (filtered): materialize the range in full reverse-topological
            // order and exclude all ancestors of each matched head (reusing cached predicate
            // decisions from the monotonic attempt). When `parents_range != PARENTS_RANGE_FULL`,
            // also walk parents outside `range_nodes` so shadowed commits in `range_commits` skip
            // predicate evaluation just like `heads_range_monotonic` and `DefaultIndex`.
            let mut propagated_ranges = 0usize;
            let range_commits = materialize_range_fallback(
                &ctx.index,
                &ctx.budget,
                &root_ids,
                &head_ids,
                &GENERATION_RANGE_FULL,
                &parents_range,
                &mut walk_visits,
                &mut charged,
                &mut propagated_ranges,
            )
            .await?;
            let range_nodes = fetch_commit_nodes_budgeted(
                &ctx.index,
                &ctx.budget,
                &range_commits,
                &mut walk_visits,
                &mut charged,
            )
            .await?;
            let expand_out_of_range =
                parents_range != PARENTS_RANGE_FULL && range_commits.len() > 1;
            let mut excluded: HashSet<CommitId> = HashSet::new();
            let mut matching = Vec::new();
            for cid in range_commits {
                ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
                if excluded.contains(&cid) {
                    exclude_parents_for_heads_range_fallback(
                        &ctx.index,
                        &ctx.budget,
                        &range_nodes[&cid].parents,
                        &range_nodes,
                        &root_set,
                        expand_out_of_range,
                        &mut excluded,
                        &mut walk_visits,
                        &mut charged,
                    )
                    .await?;
                    continue;
                }
                let matched = if let Some(&cached) = predicate_cache.get(&cid) {
                    cached
                } else {
                    let mut commit_slot = None;
                    let res =
                        eval_compiled_predicate(&ctx, pred, &cid, None, &mut commit_slot).await?;
                    predicate_cache.insert(cid.clone(), res);
                    res
                };
                if matched {
                    exclude_parents_for_heads_range_fallback(
                        &ctx.index,
                        &ctx.budget,
                        &range_nodes[&cid].parents,
                        &range_nodes,
                        &root_set,
                        expand_out_of_range,
                        &mut excluded,
                        &mut walk_visits,
                        &mut charged,
                    )
                    .await?;
                    matching.push(cid);
                }
            }
            matching
        } else {
            // Non-monotonic fallback (unfiltered): every commit in `roots..heads` is an ancestor of
            // some commit in `head_ids \ ::root_ids`, so `heads(roots..heads) == heads(head_ids \ ::root_ids)`.
            let surviving_heads = if root_ids.is_empty() {
                head_ids
            } else {
                let unwanted = collect_ancestor_closure(
                    &ctx.index,
                    &ctx.budget,
                    &root_ids,
                    &mut walk_visits,
                    &mut charged,
                )
                .await?;
                head_ids
                    .into_iter()
                    .filter(|id| !unwanted.contains_key(id))
                    .collect()
            };
            compute_heads_unpruned(
                &ctx.index,
                &ctx.budget,
                &surviving_heads,
                &mut walk_visits,
                &mut charged,
            )
            .await?
        };
        Ok(events_from_vec(
            heads.into_iter().map(StreamEvent::Unordered).collect(),
        ))
    })
    .try_flatten()
    .boxed_local()
}

#[allow(clippy::too_many_arguments)]
async fn exclude_parents_for_heads_range_fallback(
    index: &ServerIndex,
    budget: &IndexWalkBudget,
    parents: &[CommitId],
    range_nodes: &HashMap<CommitId, CommitGraphNode>,
    root_set: &HashSet<CommitId>,
    expand_out_of_range: bool,
    excluded: &mut HashSet<CommitId>,
    walk_visits: &mut usize,
    charged: &mut HashSet<CommitId>,
) -> Result<(), RevsetEvaluationError> {
    let mut wave = Vec::new();
    for p in parents {
        if excluded.insert(p.clone())
            && expand_out_of_range
            && !range_nodes.contains_key(p)
            && !root_set.contains(p)
            && !is_root_commit_id(p)
        {
            wave.push(p.clone());
        }
    }
    while !wave.is_empty() {
        let fetched =
            fetch_commit_nodes_budgeted(index, budget, &wave, walk_visits, charged).await?;
        let mut next_wave = Vec::new();
        for cid in wave {
            for gp in &fetched[&cid].parents {
                if excluded.insert(gp.clone())
                    && !range_nodes.contains_key(gp)
                    && !root_set.contains(gp)
                    && !is_root_commit_id(gp)
                {
                    next_wave.push(gp.clone());
                }
            }
        }
        wave = next_wave;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn heads_range_monotonic(
    ctx: &RevsetContext,
    root_ids: &[CommitId],
    head_ids: &[CommitId],
    init_nodes: &HashMap<CommitId, CommitGraphNode>,
    parents_range: &Range<u32>,
    filter: Option<&CompiledPredicate>,
    predicate_cache: &mut HashMap<CommitId, bool>,
    walk_visits: &mut usize,
    charged: &mut HashSet<CommitId>,
) -> Result<Option<Vec<GenCommitNode>>, RevsetEvaluationError> {
    let mut wanted_heap = BinaryHeap::new();
    let mut wanted_seen = HashMap::with_capacity(head_ids.len());
    for h in head_ids {
        let h_gen = init_nodes[h].generation;
        if wanted_seen.insert(h.clone(), h_gen).is_none() {
            wanted_heap.push(GenCommitNode(h_gen, h.clone()));
        }
    }
    let mut unwanted_heap = BinaryHeap::new();
    let mut unwanted_seen = HashMap::with_capacity(root_ids.len());
    for r in root_ids {
        let r_gen = init_nodes[r].generation;
        if unwanted_seen.insert(r.clone(), r_gen).is_none() {
            unwanted_heap.push(GenCommitNode(r_gen, r.clone()));
        }
    }

    let mut found_heads = Vec::new();
    while let Some(curr) = wanted_heap.pop() {
        if charged.insert(curr.1.clone()) {
            ServerIndex::record_walk_visit_with_budget(&ctx.budget, walk_visits)
                .map_err(index_err_to_revset_err)?;
        } else {
            ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
        }

        let Some(is_unwanted) = flush_unwanted_until(
            &ctx.index,
            &ctx.budget,
            &mut unwanted_heap,
            &mut unwanted_seen,
            &curr,
            walk_visits,
            charged,
        )
        .await?
        else {
            return Ok(None);
        };
        if is_unwanted || unwanted_seen.contains_key(&curr.1) {
            continue;
        }

        let matched = match filter {
            Some(pred) => {
                if let Some(&cached) = predicate_cache.get(&curr.1) {
                    cached
                } else {
                    let mut commit_slot = None;
                    let res =
                        eval_compiled_predicate(ctx, pred, &curr.1, None, &mut commit_slot).await?;
                    predicate_cache.insert(curr.1.clone(), res);
                    res
                }
            }
            None => true,
        };
        let node = ctx
            .index
            .commit_node(&curr.1)
            .await
            .map_err(index_err_to_revset_err)?;

        if matched {
            // Exclude ALL ancestors of a matched head (not just `parents_range`), matching
            // `CompositeCommitIndex::heads_from_range_and_filter`.
            let mut to_fetch = Vec::new();
            for p in &node.parents {
                if let Some(&p_gen) = unwanted_seen.get(p) {
                    if !is_valid_generation(p, p_gen) || p_gen >= curr.0 {
                        return Ok(None);
                    }
                } else {
                    to_fetch.push(p.clone());
                }
            }
            if !to_fetch.is_empty() {
                let fetched = fetch_commit_nodes_budgeted(
                    &ctx.index,
                    &ctx.budget,
                    &to_fetch,
                    walk_visits,
                    charged,
                )
                .await?;
                for p in to_fetch {
                    let p_gen = fetched[&p].generation;
                    if !is_valid_generation(&p, p_gen) || p_gen >= curr.0 {
                        return Ok(None);
                    }
                    if unwanted_seen.insert(p.clone(), p_gen).is_none() {
                        unwanted_heap.push(GenCommitNode(p_gen, p));
                    }
                }
            }
            found_heads.push(curr);
        } else {
            for p in &node.parents {
                if let Some(&p_gen) = wanted_seen.get(p).or_else(|| unwanted_seen.get(p))
                    && (!is_valid_generation(p, p_gen) || p_gen >= curr.0)
                {
                    return Ok(None);
                }
            }
            let slice = filter_parents_by_range(&node.parents, parents_range);
            let mut to_fetch = Vec::new();
            for p in slice {
                if !wanted_seen.contains_key(p) && !unwanted_seen.contains_key(p) {
                    to_fetch.push(p.clone());
                }
            }
            if !to_fetch.is_empty() {
                let fetched = fetch_commit_nodes_budgeted(
                    &ctx.index,
                    &ctx.budget,
                    &to_fetch,
                    walk_visits,
                    charged,
                )
                .await?;
                for p in to_fetch {
                    let p_gen = fetched[&p].generation;
                    if !is_valid_generation(&p, p_gen) || p_gen >= curr.0 {
                        return Ok(None);
                    }
                    if wanted_seen.insert(p.clone(), p_gen).is_none() {
                        wanted_heap.push(GenCommitNode(p_gen, p));
                    }
                }
            }
        }
    }
    Ok(Some(found_heads))
}

fn eval_roots_stream(ctx: RevsetContext, candidates_expr: ResolvedExpression) -> EventStream {
    stream::once(async move {
        let cand_events = collect_events(&ctx, candidates_expr).await?;
        if cand_events.len() <= 1 {
            return Ok::<_, RevsetEvaluationError>(events_from_vec(cand_events));
        }
        let any_unordered = cand_events
            .iter()
            .any(|ev| matches!(ev, StreamEvent::Unordered(_)));
        let cand_ids: Vec<CommitId> = cand_events.iter().map(|e| e.commit_id().clone()).collect();
        let filled_events = eval_dag_range_ids(
            &ctx.index,
            &ctx.budget,
            &cand_ids,
            &cand_ids,
            &GENERATION_RANGE_FULL,
            !any_unordered,
        )
        .await?;
        let filled_unordered = filled_events
            .iter()
            .any(|ev| matches!(ev, StreamEvent::Unordered(_)));
        let filled: HashSet<CommitId> = filled_events
            .into_iter()
            .map(StreamEvent::into_commit_id)
            .collect();
        let mut walk_visits = 0usize;
        let mut charged = HashSet::new();
        let nodes = fetch_commit_nodes_budgeted(
            &ctx.index,
            &ctx.budget,
            &cand_ids,
            &mut walk_visits,
            &mut charged,
        )
        .await?;
        let roots: Vec<StreamEvent> = cand_events
            .into_iter()
            .filter(|ev| {
                !nodes[ev.commit_id()]
                    .parents
                    .iter()
                    .any(|p| filled.contains(p))
            })
            .map(|ev| {
                if filled_unordered {
                    StreamEvent::Unordered(ev.into_commit_id())
                } else {
                    ev
                }
            })
            .collect();
        Ok(events_from_vec(roots))
    })
    .try_flatten()
    .boxed_local()
}

fn eval_forks_stream(ctx: RevsetContext, heads_expr: ResolvedExpression) -> EventStream {
    let ancestors = eval_ancestors_or_range_stream(
        ctx.clone(),
        None,
        heads_expr,
        GENERATION_RANGE_FULL,
        PARENTS_RANGE_FULL,
    );
    let state = (ctx.index, ancestors, HashMap::<CommitId, u32>::new());
    stream::try_unfold(
        state,
        |(index, mut ancestors, mut child_counts)| async move {
            while let Some(ev) = ancestors.next().await {
                let ev = ev?;
                let cid = ev.commit_id().clone();
                let is_fork = child_counts.remove(&cid).unwrap_or(0) >= 2;
                let node = index
                    .commit_node(&cid)
                    .await
                    .map_err(index_err_to_revset_err)?;
                for p in node.parents {
                    *child_counts.entry(p).or_insert(0) += 1;
                }
                if is_fork {
                    return Ok(Some((ev, (index, ancestors, child_counts))));
                }
            }
            Ok(None)
        },
    )
    .boxed_local()
}

fn eval_fork_point_stream(ctx: RevsetContext, inner: ResolvedExpression) -> EventStream {
    stream::once(async move {
        let max_inputs = ctx.budget.limits().max_fork_merge_point_inputs;
        check_commits_expr_input_ceiling(
            &inner,
            max_inputs,
            IndexWalkBudgetExceeded::fork_point_inputs,
        )?;
        let inner_events = collect_events_capped(
            &ctx,
            inner,
            max_inputs,
            IndexWalkBudgetExceeded::fork_point_inputs,
        )
        .await?;
        let inner_unordered = inner_events
            .iter()
            .any(|ev| matches!(ev, StreamEvent::Unordered(_)));
        let ids: Vec<CommitId> = inner_events
            .into_iter()
            .map(StreamEvent::into_commit_id)
            .collect();
        let Some((first, rest)) = ids.split_first() else {
            return Ok::<_, RevsetEvaluationError>(events_from_vec(Vec::new()));
        };
        let mut acc = vec![first.clone()];
        for cid in rest {
            acc = ctx
                .index
                .common_ancestors_with_budget(&ctx.budget, &acc, std::slice::from_ref(cid))
                .await
                .map_err(index_err_to_revset_err)?;
            if acc.is_empty() {
                break;
            }
        }
        let events = if inner_unordered {
            let sorted = topo_sort_arbitrary_commits(&ctx.index, &ctx.budget, &acc).await?;
            sorted.into_iter().map(StreamEvent::Unordered).collect()
        } else {
            order_commit_ids(&ctx.index, &ctx.budget, acc).await?
        };
        Ok(events_from_vec(events))
    })
    .try_flatten()
    .boxed_local()
}

fn eval_merge_point_stream(
    ctx: RevsetContext,
    roots_expr: ResolvedExpression,
    visible_heads_expr: ResolvedExpression,
) -> EventStream {
    stream::once(async move {
        let max_inputs = ctx.budget.limits().max_fork_merge_point_inputs;
        check_commits_expr_input_ceiling(
            &roots_expr,
            max_inputs,
            IndexWalkBudgetExceeded::merge_point_inputs,
        )?;
        let root_events = collect_events_capped(
            &ctx,
            roots_expr,
            max_inputs,
            IndexWalkBudgetExceeded::merge_point_inputs,
        )
        .await?;
        let roots_unordered = root_events
            .iter()
            .any(|ev| matches!(ev, StreamEvent::Unordered(_)));
        let root_ids: Vec<CommitId> = root_events
            .into_iter()
            .map(StreamEvent::into_commit_id)
            .collect();
        let Some((first_root, rest_roots)) = root_ids.split_first() else {
            return Ok::<_, RevsetEvaluationError>(events_from_vec(Vec::new()));
        };
        let visible_head_events = collect_events(&ctx, visible_heads_expr).await?;
        let heads_unordered = visible_head_events
            .iter()
            .any(|ev| matches!(ev, StreamEvent::Unordered(_)));
        let visible_heads: Vec<CommitId> = visible_head_events
            .into_iter()
            .map(StreamEvent::into_commit_id)
            .collect();
        if visible_heads.is_empty() {
            return Ok(events_from_vec(Vec::new()));
        }
        let mut allow_monotonic = !roots_unordered && !heads_unordered;
        let mut candidates = eval_dag_range_ids(
            &ctx.index,
            &ctx.budget,
            std::slice::from_ref(first_root),
            &visible_heads,
            &GENERATION_RANGE_FULL,
            allow_monotonic,
        )
        .await?;
        if candidates
            .iter()
            .any(|ev| matches!(ev, StreamEvent::Unordered(_)))
        {
            allow_monotonic = false;
        }
        for root in rest_roots {
            if candidates.is_empty() {
                return Ok(events_from_vec(Vec::new()));
            }
            if is_root_commit_id(root) {
                continue;
            }
            let cand_ids: Vec<CommitId> =
                candidates.iter().map(|e| e.commit_id().clone()).collect();
            let desc_events = eval_dag_range_ids(
                &ctx.index,
                &ctx.budget,
                std::slice::from_ref(root),
                &cand_ids,
                &GENERATION_RANGE_FULL,
                allow_monotonic,
            )
            .await?;
            let desc_unordered = desc_events
                .iter()
                .any(|ev| matches!(ev, StreamEvent::Unordered(_)));
            if desc_unordered {
                allow_monotonic = false;
                let cand_set: HashSet<CommitId> = cand_ids.into_iter().collect();
                candidates = desc_events
                    .into_iter()
                    .filter(|ev| cand_set.contains(ev.commit_id()))
                    .collect();
            } else {
                let desc_set: HashSet<CommitId> = desc_events
                    .into_iter()
                    .map(StreamEvent::into_commit_id)
                    .collect();
                candidates.retain(|ev| desc_set.contains(ev.commit_id()));
            }
        }
        if candidates.is_empty() {
            return Ok(events_from_vec(Vec::new()));
        }
        let cand_ids: Vec<CommitId> = candidates.iter().map(|e| e.commit_id().clone()).collect();
        let cand_set: HashSet<CommitId> = cand_ids.iter().cloned().collect();
        let mut walk_visits = 0usize;
        let mut charged = HashSet::new();
        let nodes = fetch_commit_nodes_budgeted(
            &ctx.index,
            &ctx.budget,
            &cand_ids,
            &mut walk_visits,
            &mut charged,
        )
        .await?;
        candidates.retain(|ev| {
            !nodes[ev.commit_id()]
                .parents
                .iter()
                .any(|p| cand_set.contains(p))
        });
        Ok(events_from_vec(candidates))
    })
    .try_flatten()
    .boxed_local()
}

fn eval_bisect_stream(ctx: RevsetContext, candidates_expr: ResolvedExpression) -> EventStream {
    stream::once(async move {
        let events = collect_events(&ctx, candidates_expr).await?;
        if events.is_empty() {
            return Ok::<_, RevsetEvaluationError>(events_from_vec(Vec::new()));
        }
        let mid = events.len() / 2;
        Ok(events_from_vec(vec![events[mid].clone()]))
    })
    .try_flatten()
    .boxed_local()
}

fn eval_has_size_stream(
    ctx: RevsetContext,
    candidates_expr: ResolvedExpression,
    count: usize,
) -> EventStream {
    let max_has_size = ctx.budget.limits().max_has_size_count;
    if count > max_has_size {
        return stream::once(async move {
            Err(index_err_to_revset_err(IndexError::Other(Box::new(
                IndexWalkBudgetExceeded::has_size_count(max_has_size),
            ))))
        })
        .boxed_local();
    }
    stream::once(async move {
        let mut s = eval_expr_stream(ctx, candidates_expr);
        let limit = count.saturating_add(1);
        let mut collected = Vec::with_capacity(limit.min(64));
        while collected.len() < limit {
            match s.next().await {
                Some(ev) => collected.push(ev?),
                None => break,
            }
        }
        if collected.len() != count {
            let message = if collected.len() > count {
                format!("The revset has more than the expected {count} revisions")
            } else {
                format!(
                    "The revset has fewer than the expected {count} revisions (got {})",
                    collected.len()
                )
            };
            return Err(RevsetEvaluationError::Other(message.into()));
        }
        Ok(events_from_vec(collected))
    })
    .try_flatten()
    .boxed_local()
}

fn eval_latest_stream(
    ctx: RevsetContext,
    candidates_expr: ResolvedExpression,
    count: usize,
) -> EventStream {
    let max_latest = ctx.budget.limits().max_latest_count;
    if count > max_latest {
        return stream::once(async move {
            Err(index_err_to_revset_err(IndexError::Other(Box::new(
                IndexWalkBudgetExceeded::latest_count(max_latest),
            ))))
        })
        .boxed_local();
    }
    if count == 0 {
        return stream::empty().boxed_local();
    }
    stream::once(async move {
        #[derive(Clone, Eq, PartialEq)]
        struct LatestItem {
            timestamp: MillisSinceEpoch,
            order_idx: usize,
            event: StreamEvent,
        }

        impl Ord for LatestItem {
            fn cmp(&self, other: &Self) -> Ordering {
                // Larger timestamp wins; on ties, earlier reverse-topological emission
                // (smaller `order_idx`, matching higher `GlobalCommitPosition`) wins.
                self.timestamp
                    .cmp(&other.timestamp)
                    .then_with(|| other.order_idx.cmp(&self.order_idx))
            }
        }

        impl PartialOrd for LatestItem {
            fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
                Some(self.cmp(other))
            }
        }

        let mut s = eval_expr_stream(ctx.clone(), candidates_expr);
        let mut min_heap: BinaryHeap<Reverse<LatestItem>> =
            BinaryHeap::with_capacity(count.min(64));
        let mut idx = 0usize;
        while let Some(ev) = s.next().await {
            ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
            let ev = ev?;
            let node = ctx
                .index
                .commit_node(ev.commit_id())
                .await
                .map_err(index_err_to_revset_err)?;
            let item = Reverse(LatestItem {
                timestamp: MillisSinceEpoch(node.committer_timestamp_millis),
                order_idx: idx,
                event: ev,
            });
            idx += 1;
            if min_heap.len() < count {
                min_heap.push(item);
            } else if let Some(mut earliest) = min_heap.peek_mut()
                && earliest.0 < item.0
            {
                *earliest = item;
            }
        }

        let mut selected: Vec<LatestItem> = min_heap.into_iter().map(|r| r.0).collect();
        selected.sort_unstable_by_key(|item| item.order_idx);
        let events: Vec<StreamEvent> = selected.into_iter().map(|item| item.event).collect();
        Ok::<_, RevsetEvaluationError>(events_from_vec(events))
    })
    .try_flatten()
    .boxed_local()
}

fn eval_coalesce_stream(
    ctx: RevsetContext,
    expr1: ResolvedExpression,
    expr2: ResolvedExpression,
) -> EventStream {
    stream::once(async move {
        let mut s1 = eval_expr_stream(ctx.clone(), expr1);
        match s1.next().await {
            Some(first) => {
                let first = first?;
                Ok::<_, RevsetEvaluationError>(
                    stream::once(async move { Ok(first) })
                        .chain(s1)
                        .boxed_local(),
                )
            }
            None => Ok(eval_expr_stream(ctx, expr2)),
        }
    })
    .try_flatten()
    .boxed_local()
}

#[derive(Clone, Copy)]
enum SetCombinator {
    Union,
    Intersection,
    Difference,
}

fn eval_set_combinator_stream(
    op: SetCombinator,
    ctx: RevsetContext,
    expr1: ResolvedExpression,
    expr2: ResolvedExpression,
) -> EventStream {
    struct OrderedCombState {
        op: SetCombinator,
        ctx: RevsetContext,
        s1: EventStream,
        s2: EventStream,
        p1: Option<StreamEvent>,
        p2: Option<StreamEvent>,
        s1_done: bool,
        s2_done: bool,
        started_ordered: bool,
    }

    struct InitCombState {
        op: SetCombinator,
        ctx: RevsetContext,
        expr1: ResolvedExpression,
        expr2: ResolvedExpression,
    }

    enum CombState {
        Init(Box<InitCombState>),
        Ordered(Box<OrderedCombState>),
        FallbackPending(LocalBoxFuture<'static, Result<VecDeque<CommitId>, RevsetEvaluationError>>),
        Fallback(VecDeque<CommitId>),
        Done,
    }

    #[inline(never)]
    fn init_comb_state(init: Box<InitCombState>) -> Box<OrderedCombState> {
        let InitCombState {
            op,
            ctx,
            expr1,
            expr2,
        } = *init;
        let s1 = eval_expr_stream(ctx.clone(), expr1);
        let s2 = eval_expr_stream(ctx.clone(), expr2);
        Box::new(OrderedCombState {
            op,
            ctx,
            s1,
            s2,
            p1: None,
            p2: None,
            s1_done: false,
            s2_done: false,
            started_ordered: false,
        })
    }

    #[inline(never)]
    fn start_comb_fallback(
        mut ord: Box<OrderedCombState>,
    ) -> LocalBoxFuture<'static, Result<VecDeque<CommitId>, RevsetEvaluationError>> {
        Box::pin(async move {
            let mut v1 = Vec::new();
            if let Some(ev) = ord.p1.take() {
                v1.push(ev.into_commit_id());
            }
            if !ord.s1_done {
                while let Some(ev) = ord.s1.next().await {
                    v1.push(ev?.into_commit_id());
                }
            }
            let mut v2 = Vec::new();
            if let Some(ev) = ord.p2.take() {
                v2.push(ev.into_commit_id());
            }
            if !ord.s2_done {
                while let Some(ev) = ord.s2.next().await {
                    v2.push(ev?.into_commit_id());
                }
            }
            let combined = combine_commit_id_sets(ord.op, v1, v2);
            let sorted =
                topo_sort_arbitrary_commits(&ord.ctx.index, &ord.ctx.budget, &combined).await?;
            Ok(VecDeque::from(sorted))
        })
    }

    struct SetCombinatorStream {
        state: CombState,
    }

    impl Stream for SetCombinatorStream {
        type Item = Result<StreamEvent, RevsetEvaluationError>;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            loop {
                match &mut self.state {
                    CombState::Done => return Poll::Ready(None),
                    CombState::Fallback(remaining) => {
                        return match remaining.pop_front() {
                            Some(cid) => Poll::Ready(Some(Ok(StreamEvent::Unordered(cid)))),
                            None => {
                                self.state = CombState::Done;
                                Poll::Ready(None)
                            }
                        };
                    }
                    CombState::FallbackPending(fut) => match fut.as_mut().poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Ok(remaining)) => {
                            self.state = CombState::Fallback(remaining);
                        }
                        Poll::Ready(Err(err)) => {
                            self.state = CombState::Done;
                            return Poll::Ready(Some(Err(err)));
                        }
                    },
                    CombState::Init(_) => {
                        if let CombState::Init(init) =
                            std::mem::replace(&mut self.state, CombState::Done)
                        {
                            self.state = CombState::Ordered(init_comb_state(init));
                        }
                    }
                    CombState::Ordered(ord) => {
                        if ord.p1.is_none() && !ord.s1_done {
                            match ord.s1.as_mut().poll_next(cx) {
                                Poll::Pending => return Poll::Pending,
                                Poll::Ready(Some(Ok(ev))) => ord.p1 = Some(ev),
                                Poll::Ready(Some(Err(err))) => {
                                    self.state = CombState::Done;
                                    return Poll::Ready(Some(Err(err)));
                                }
                                Poll::Ready(None) => ord.s1_done = true,
                            }
                        }
                        let need_p2 = match ord.op {
                            SetCombinator::Union => true,
                            SetCombinator::Intersection | SetCombinator::Difference => {
                                ord.p1.is_some()
                            }
                        };
                        if need_p2 && ord.p2.is_none() && !ord.s2_done {
                            match ord.s2.as_mut().poll_next(cx) {
                                Poll::Pending => return Poll::Pending,
                                Poll::Ready(Some(Ok(ev))) => ord.p2 = Some(ev),
                                Poll::Ready(Some(Err(err))) => {
                                    self.state = CombState::Done;
                                    return Poll::Ready(Some(Err(err)));
                                }
                                Poll::Ready(None) => ord.s2_done = true,
                            }
                        }

                        // If either side emits Unordered before ordered merging has started, drain
                        // both streams and fall back to exact set operation + Kahn reverse-topo
                        // sort. Switching to Unordered after ordered merging started fails closed.
                        let saw_unordered = matches!(ord.p1, Some(StreamEvent::Unordered(_)))
                            || matches!(ord.p2, Some(StreamEvent::Unordered(_)));
                        if saw_unordered {
                            if ord.started_ordered {
                                let cid = match (&ord.p1, &ord.p2) {
                                    (Some(StreamEvent::Unordered(id)), _)
                                    | (_, Some(StreamEvent::Unordered(id))) => id.clone(),
                                    _ => root_commit_id(),
                                };
                                self.state = CombState::Done;
                                return Poll::Ready(Some(Err(non_monotonic_post_yield_error(
                                    &GenCommitNode(0, cid),
                                ))));
                            }
                            if let CombState::Ordered(ord) =
                                std::mem::replace(&mut self.state, CombState::Done)
                            {
                                self.state = CombState::FallbackPending(start_comb_fallback(ord));
                            }
                            continue;
                        }

                        let p1 = ord.p1.take();
                        let p2 = ord.p2.take();
                        match (ord.op, p1, p2) {
                            (SetCombinator::Union, None, None) => {
                                self.state = CombState::Done;
                                return Poll::Ready(None);
                            }
                            (SetCombinator::Union, Some(ev1), None) => {
                                ord.started_ordered = true;
                                return Poll::Ready(Some(Ok(ev1)));
                            }
                            (SetCombinator::Union, None, Some(ev2)) => {
                                ord.started_ordered = true;
                                return Poll::Ready(Some(Ok(ev2)));
                            }
                            (
                                SetCombinator::Union,
                                Some(StreamEvent::Ordered(n1)),
                                Some(StreamEvent::Ordered(n2)),
                            ) => {
                                ord.started_ordered = true;
                                let emit = match n1.cmp(&n2) {
                                    Ordering::Greater => {
                                        ord.p2 = Some(StreamEvent::Ordered(n2));
                                        StreamEvent::Ordered(n1)
                                    }
                                    Ordering::Equal => StreamEvent::Ordered(n1),
                                    Ordering::Less => {
                                        ord.p1 = Some(StreamEvent::Ordered(n1));
                                        StreamEvent::Ordered(n2)
                                    }
                                };
                                return Poll::Ready(Some(Ok(emit)));
                            }

                            (SetCombinator::Intersection, None, _)
                            | (SetCombinator::Intersection, _, None) => {
                                self.state = CombState::Done;
                                return Poll::Ready(None);
                            }
                            (
                                SetCombinator::Intersection,
                                Some(StreamEvent::Ordered(n1)),
                                Some(StreamEvent::Ordered(n2)),
                            ) => {
                                ord.started_ordered = true;
                                match n1.cmp(&n2) {
                                    Ordering::Greater => {
                                        ord.p2 = Some(StreamEvent::Ordered(n2));
                                    }
                                    Ordering::Less => {
                                        ord.p1 = Some(StreamEvent::Ordered(n1));
                                    }
                                    Ordering::Equal => {
                                        return Poll::Ready(Some(Ok(StreamEvent::Ordered(n1))));
                                    }
                                }
                            }

                            (SetCombinator::Difference, None, _) => {
                                self.state = CombState::Done;
                                return Poll::Ready(None);
                            }
                            (SetCombinator::Difference, Some(ev1), None) => {
                                ord.started_ordered = true;
                                return Poll::Ready(Some(Ok(ev1)));
                            }
                            (
                                SetCombinator::Difference,
                                Some(StreamEvent::Ordered(n1)),
                                Some(StreamEvent::Ordered(n2)),
                            ) => {
                                ord.started_ordered = true;
                                match n1.cmp(&n2) {
                                    Ordering::Greater => {
                                        ord.p2 = Some(StreamEvent::Ordered(n2));
                                        return Poll::Ready(Some(Ok(StreamEvent::Ordered(n1))));
                                    }
                                    Ordering::Equal => {}
                                    Ordering::Less => {
                                        ord.p1 = Some(StreamEvent::Ordered(n1));
                                    }
                                }
                            }
                            _ => {
                                self.state = CombState::Done;
                                return Poll::Ready(None);
                            }
                        }
                    }
                }
            }
        }
    }

    Box::pin(SetCombinatorStream {
        state: CombState::Init(Box::new(InitCombState {
            op,
            ctx,
            expr1,
            expr2,
        })),
    })
}

fn combine_commit_id_sets(
    op: SetCombinator,
    ids1: Vec<CommitId>,
    ids2: Vec<CommitId>,
) -> Vec<CommitId> {
    let mut seen = HashSet::new();
    match op {
        SetCombinator::Union => {
            let mut out = Vec::new();
            for cid in ids1.into_iter().chain(ids2) {
                if seen.insert(cid.clone()) {
                    out.push(cid);
                }
            }
            out
        }
        SetCombinator::Intersection => {
            let set2: HashSet<CommitId> = ids2.into_iter().collect();
            let mut out = Vec::new();
            for cid in ids1 {
                if set2.contains(&cid) && seen.insert(cid.clone()) {
                    out.push(cid);
                }
            }
            out
        }
        SetCombinator::Difference => {
            let set2: HashSet<CommitId> = ids2.into_iter().collect();
            let mut out = Vec::new();
            for cid in ids1 {
                if !set2.contains(&cid) && seen.insert(cid.clone()) {
                    out.push(cid);
                }
            }
            out
        }
    }
}

/// Streams `(CommitId, Vec<GraphEdge<CommitId>>)` with transitive-edge removal matching
/// `jj-default-index`'s `RevsetGraphWalk`.
fn stream_revset_graph(
    index: ServerIndex,
    budget: IndexWalkBudget,
    input: EventStream,
) -> LocalBoxStream<'static, Result<GraphNode<CommitId>, RevsetEvaluationError>> {
    struct GraphState {
        index: ServerIndex,
        budget: IndexWalkBudget,
        input: Option<EventStream>,
        /// Remaining commits consumed ahead from `input` (front = next to emit).
        look_ahead_queue: VecDeque<CommitId>,
        look_ahead_set: HashSet<CommitId>,
        /// Smallest `GenCommitNode` consumed so far while in monotonic mode.
        min_key: Option<GenCommitNode>,
        monotonic: bool,
        /// Cached simplified edges for external commits (outside the revset).
        edges: HashMap<CommitId, Rc<[GraphEdge<CommitId>]>>,
        walk_visits: usize,
        charged: HashSet<CommitId>,
    }

    impl GraphState {
        async fn next_commit(&mut self) -> Result<Option<CommitId>, RevsetEvaluationError> {
            if let Some(cid) = self.look_ahead_queue.pop_front() {
                self.look_ahead_set.remove(&cid);
                return Ok(Some(cid));
            }
            let Some(input) = self.input.as_mut() else {
                return Ok(None);
            };
            match input.next().await {
                Some(ev) => match ev? {
                    StreamEvent::Ordered(node) => {
                        self.min_key = Some(node.clone());
                        self.charged.insert(node.1.clone());
                        Ok(Some(node.1))
                    }
                    StreamEvent::Unordered(cid) => {
                        self.charged.insert(cid.clone());
                        self.disable_monotonic_pruning().await?;
                        Ok(Some(cid))
                    }
                },
                None => {
                    self.input = None;
                    Ok(None)
                }
            }
        }

        async fn disable_monotonic_pruning(&mut self) -> Result<(), RevsetEvaluationError> {
            self.monotonic = false;
            self.edges.clear();
            self.drain_input().await
        }

        async fn drain_input(&mut self) -> Result<(), RevsetEvaluationError> {
            let Some(mut input) = self.input.take() else {
                return Ok(());
            };
            while let Some(ev) = input.next().await {
                let cid = ev?.into_commit_id();
                self.charged.insert(cid.clone());
                self.look_ahead_set.insert(cid.clone());
                self.look_ahead_queue.push_back(cid);
            }
            Ok(())
        }

        async fn consume_to(
            &mut self,
            target: &GenCommitNode,
        ) -> Result<(), RevsetEvaluationError> {
            if !self.monotonic {
                self.drain_input().await?;
                return Ok(());
            }
            while self.min_key.as_ref().is_none_or(|m| m > target) {
                let Some(input) = self.input.as_mut() else {
                    break;
                };
                let next = input.next().await;
                match next {
                    Some(ev) => match ev? {
                        StreamEvent::Ordered(node) => {
                            self.min_key = Some(node.clone());
                            self.charged.insert(node.1.clone());
                            self.look_ahead_set.insert(node.1.clone());
                            self.look_ahead_queue.push_back(node.1);
                        }
                        StreamEvent::Unordered(cid) => {
                            self.charged.insert(cid.clone());
                            self.look_ahead_set.insert(cid.clone());
                            self.look_ahead_queue.push_back(cid);
                            self.disable_monotonic_pruning().await?;
                            return Ok(());
                        }
                    },
                    None => {
                        self.input = None;
                        break;
                    }
                }
            }
            Ok(())
        }

        fn is_definitely_below_remaining(&self, target: &GenCommitNode) -> bool {
            if self.input.is_some() {
                return false;
            }
            if self.look_ahead_queue.is_empty() {
                return true;
            }
            self.monotonic && self.min_key.as_ref().is_some_and(|m| target < m)
        }

        async fn new_edges_from_internal_commit(
            &mut self,
            commit_id: &CommitId,
        ) -> Result<Rc<[GraphEdge<CommitId>]>, RevsetEvaluationError> {
            let node = self
                .index
                .commit_node(commit_id)
                .await
                .map_err(index_err_to_revset_err)?;
            if node.parents.is_empty() {
                return Ok(Rc::from([]));
            }
            let parent_nodes = fetch_commit_nodes_budgeted(
                &self.index,
                &self.budget,
                &node.parents,
                &mut self.walk_visits,
                &mut self.charged,
            )
            .await?;

            // Check monotonicity on parent edges before using generation bounds.
            if self.monotonic {
                for p in &node.parents {
                    let p_gen = parent_nodes[p].generation;
                    if !is_valid_generation(commit_id, node.generation)
                        || !is_valid_generation(p, p_gen)
                        || p_gen >= node.generation
                    {
                        self.disable_monotonic_pruning().await?;
                        break;
                    }
                }
            }

            // If `self.monotonic` transitions `true -> false` mid-loop (invalidating earlier
            // monotonically pruned `Missing` branches or cached external edges), retry once with
            // unpruned traversal and drained `look_ahead_set`.
            loop {
                let was_monotonic = self.monotonic;
                let result: Rc<[GraphEdge<CommitId>]> = if node.parents.len() == 1 {
                    let parent_id = &node.parents[0];
                    let parent_key =
                        GenCommitNode(parent_nodes[parent_id].generation, parent_id.clone());
                    self.consume_to(&parent_key).await?;
                    if self.look_ahead_set.contains(parent_id) {
                        Rc::from([GraphEdge::direct(parent_id.clone())])
                    } else {
                        let parent_edges = self.edges_from_external_commit(parent_id).await?;
                        if parent_edges.iter().all(|e| e.is_missing()) {
                            Rc::from([GraphEdge::missing(parent_id.clone())])
                        } else {
                            parent_edges
                        }
                    }
                } else {
                    let mut edges = Vec::new();
                    let mut known_ancestors: HashSet<CommitId> = HashSet::new();
                    for parent_id in &node.parents {
                        let parent_key =
                            GenCommitNode(parent_nodes[parent_id].generation, parent_id.clone());
                        self.consume_to(&parent_key).await?;
                        if self.look_ahead_set.contains(parent_id) {
                            edges.push(GraphEdge::direct(parent_id.clone()));
                        } else {
                            let parent_edges = self.edges_from_external_commit(parent_id).await?;
                            if parent_edges.iter().all(|e| e.is_missing()) {
                                edges.push(GraphEdge::missing(parent_id.clone()));
                            } else {
                                for edge in parent_edges.iter() {
                                    if known_ancestors.insert(edge.target.clone()) {
                                        edges.push(edge.clone());
                                    }
                                }
                            }
                        }
                    }
                    self.remove_transitive_edges(&mut edges).await?;
                    Rc::from(edges)
                };

                if was_monotonic && !self.monotonic {
                    continue;
                }
                return Ok(result);
            }
        }

        async fn edges_from_external_commit(
            &mut self,
            start_id: &CommitId,
        ) -> Result<Rc<[GraphEdge<CommitId>]>, RevsetEvaluationError> {
            if let Some(cached) = self.edges.get(start_id) {
                return Ok(Rc::clone(cached));
            }
            let mut stack = vec![start_id.clone()];
            let mut active: HashSet<CommitId> = HashSet::new();
            while let Some(curr_id) = stack.last().cloned() {
                if self.edges.contains_key(&curr_id) {
                    stack.pop();
                    continue;
                }
                active.insert(curr_id.clone());
                if self.charged.insert(curr_id.clone()) {
                    ServerIndex::record_walk_visit_with_budget(&self.budget, &mut self.walk_visits)
                        .map_err(index_err_to_revset_err)?;
                } else {
                    ServerIndex::check_rpc_deadline().map_err(index_err_to_revset_err)?;
                }
                let node = self
                    .index
                    .commit_node(&curr_id)
                    .await
                    .map_err(index_err_to_revset_err)?;
                if node.parents.is_empty() {
                    stack.pop();
                    active.remove(&curr_id);
                    self.edges.insert(curr_id, Rc::from([]));
                    continue;
                }
                let parent_nodes = fetch_commit_nodes_budgeted(
                    &self.index,
                    &self.budget,
                    &node.parents,
                    &mut self.walk_visits,
                    &mut self.charged,
                )
                .await?;
                if self.monotonic {
                    for p in &node.parents {
                        let p_gen = parent_nodes[p].generation;
                        if !is_valid_generation(&curr_id, node.generation)
                            || !is_valid_generation(p, p_gen)
                            || p_gen >= node.generation
                        {
                            self.disable_monotonic_pruning().await?;
                            break;
                        }
                    }
                }

                let was_monotonic = self.monotonic;
                let complete_edges: Option<Rc<[GraphEdge<CommitId>]>> = if node.parents.len() == 1 {
                    let parent_id = &node.parents[0];
                    if active.contains(parent_id) {
                        return Err(RevsetEvaluationError::Other(
                            StoreError::Corruption(format!(
                                "corrupt commit graph: cycle detected at commit {} -> {}",
                                curr_id.hex(),
                                parent_id.hex()
                            ))
                            .into(),
                        ));
                    }
                    let parent_key =
                        GenCommitNode(parent_nodes[parent_id].generation, parent_id.clone());
                    self.consume_to(&parent_key).await?;
                    if self.look_ahead_set.contains(parent_id) {
                        Some(Rc::from([GraphEdge::indirect(parent_id.clone())]))
                    } else if let Some(parent_edges) = self.edges.get(parent_id) {
                        if parent_edges.iter().all(|e| e.is_missing()) {
                            Some(Rc::from([GraphEdge::missing(parent_id.clone())]))
                        } else {
                            Some(Rc::clone(parent_edges))
                        }
                    } else if self.is_definitely_below_remaining(&parent_key) {
                        Some(Rc::from([GraphEdge::missing(parent_id.clone())]))
                    } else {
                        stack.push(parent_id.clone());
                        None
                    }
                } else {
                    let mut edges = Vec::new();
                    let mut known_ancestors: HashSet<CommitId> = HashSet::new();
                    let mut pushed_parents: HashSet<CommitId> = HashSet::new();
                    let mut parents_complete = true;
                    for parent_id in &node.parents {
                        if active.contains(parent_id) {
                            return Err(RevsetEvaluationError::Other(
                                StoreError::Corruption(format!(
                                    "corrupt commit graph: cycle detected at commit {} -> {}",
                                    curr_id.hex(),
                                    parent_id.hex()
                                ))
                                .into(),
                            ));
                        }
                        let parent_key =
                            GenCommitNode(parent_nodes[parent_id].generation, parent_id.clone());
                        self.consume_to(&parent_key).await?;
                        if self.look_ahead_set.contains(parent_id) {
                            if known_ancestors.insert(parent_id.clone()) {
                                edges.push(GraphEdge::indirect(parent_id.clone()));
                            }
                        } else if let Some(parent_edges) = self.edges.get(parent_id) {
                            if parent_edges.iter().all(|e| e.is_missing()) {
                                edges.push(GraphEdge::missing(parent_id.clone()));
                            } else {
                                for edge in parent_edges.iter() {
                                    if known_ancestors.insert(edge.target.clone()) {
                                        edges.push(edge.clone());
                                    }
                                }
                            }
                        } else if self.is_definitely_below_remaining(&parent_key) {
                            edges.push(GraphEdge::missing(parent_id.clone()));
                        } else {
                            if pushed_parents.insert(parent_id.clone()) {
                                stack.push(parent_id.clone());
                            }
                            parents_complete = false;
                        }
                    }
                    if parents_complete {
                        self.remove_transitive_edges(&mut edges).await?;
                        if was_monotonic && !self.monotonic {
                            // Re-run this multi-parent node once with monotonic pruning disabled so
                            // any earlier `Missing` / cached parent branch is recomputed unpruned.
                            None
                        } else {
                            Some(Rc::from(edges))
                        }
                    } else {
                        None
                    }
                };

                if let Some(edges) = complete_edges {
                    stack.pop();
                    active.remove(&curr_id);
                    self.edges.insert(curr_id, edges);
                }
            }
            Ok(Rc::clone(&self.edges[start_id]))
        }

        async fn remove_transitive_edges(
            &mut self,
            edges: &mut Vec<GraphEdge<CommitId>>,
        ) -> Result<(), RevsetEvaluationError> {
            if !edges.iter().any(|e| e.is_indirect()) {
                return Ok(());
            }
            let targets: Vec<CommitId> = edges
                .iter()
                .filter(|e| !e.is_missing())
                .map(|e| e.target.clone())
                .collect();
            if targets.len() <= 1 {
                return Ok(());
            }
            let target_nodes = fetch_commit_nodes_budgeted(
                &self.index,
                &self.budget,
                &targets,
                &mut self.walk_visits,
                &mut self.charged,
            )
            .await?;
            let all_targets_valid = targets
                .iter()
                .all(|t| is_valid_generation(t, target_nodes[t].generation));
            if self.monotonic && !all_targets_valid {
                self.disable_monotonic_pruning().await?;
            }
            let mut use_gen_pruning = self.monotonic && all_targets_valid;
            let min_generation = if use_gen_pruning {
                targets
                    .iter()
                    .map(|t| target_nodes[t].generation)
                    .min()
                    .unwrap_or(0)
            } else {
                0
            };

            let mut initial_targets: HashSet<CommitId> = HashSet::with_capacity(targets.len());
            let mut work: Vec<(CommitId, Option<u64>)> = Vec::new();
            let mut pruned_work: Vec<(CommitId, Option<u64>)> = Vec::new();
            for t in &targets {
                initial_targets.insert(t.clone());
                let t_gen = target_nodes[t].generation;
                let parent_child_gen = is_valid_generation(t, t_gen).then_some(t_gen);
                if use_gen_pruning && let Some(cached) = self.edges.get(t) {
                    let has_missing = cached.iter().any(|e| e.is_missing());
                    work.extend(
                        cached
                            .iter()
                            .filter(|e| !e.is_missing())
                            .map(|e| (e.target.clone(), parent_child_gen)),
                    );
                    if has_missing {
                        pruned_work.extend(
                            target_nodes[t]
                                .parents
                                .iter()
                                .cloned()
                                .map(|p| (p, parent_child_gen)),
                        );
                    }
                } else {
                    work.extend(
                        target_nodes[t]
                            .parents
                            .iter()
                            .cloned()
                            .map(|p| (p, parent_child_gen)),
                    );
                }
            }

            let mut visited_gens: HashMap<CommitId, u64> = HashMap::new();
            while let Some((cid, child_gen)) = work.pop() {
                if let Some(&prev_gen) = visited_gens.get(&cid) {
                    let valid_gen = is_valid_generation(&cid, prev_gen);
                    let inverted = child_gen.is_some_and(|cg| prev_gen >= cg);
                    if !valid_gen || inverted {
                        if self.monotonic {
                            self.disable_monotonic_pruning().await?;
                        }
                        if use_gen_pruning {
                            use_gen_pruning = false;
                            work.append(&mut pruned_work);
                        }
                    }
                    continue;
                }
                if initial_targets.contains(&cid) {
                    let t_gen = target_nodes[&cid].generation;
                    // Insert into `visited_gens` BEFORE continuing, matching
                    // `RevsetGraphWalk::remove_transitive_edges`, so any initial target reached
                    // from another initial target is marked transitive and removed.
                    visited_gens.insert(cid.clone(), t_gen);
                    let valid_gen = is_valid_generation(&cid, t_gen);
                    let inverted = child_gen.is_some_and(|cg| t_gen >= cg);
                    if !valid_gen || inverted {
                        if self.monotonic {
                            self.disable_monotonic_pruning().await?;
                        }
                        if use_gen_pruning {
                            use_gen_pruning = false;
                            work.append(&mut pruned_work);
                        }
                    }
                    continue;
                }
                ServerIndex::record_walk_visit_with_budget(&self.budget, &mut self.walk_visits)
                    .map_err(index_err_to_revset_err)?;
                let node = self
                    .index
                    .commit_node(&cid)
                    .await
                    .map_err(index_err_to_revset_err)?;
                visited_gens.insert(cid.clone(), node.generation);
                let valid_gen = is_valid_generation(&cid, node.generation);
                let inverted = child_gen.is_some_and(|cg| node.generation >= cg);
                if !valid_gen || inverted {
                    if self.monotonic {
                        self.disable_monotonic_pruning().await?;
                    }
                    if use_gen_pruning {
                        use_gen_pruning = false;
                        work.append(&mut pruned_work);
                    }
                }
                let next_child_gen = valid_gen.then_some(node.generation);
                if use_gen_pruning && node.generation < min_generation {
                    pruned_work.extend(node.parents.into_iter().map(|p| (p, next_child_gen)));
                    continue;
                }
                if use_gen_pruning && let Some(cached) = self.edges.get(&cid) {
                    let has_missing = cached.iter().any(|e| e.is_missing());
                    work.extend(
                        cached
                            .iter()
                            .filter(|e| !e.is_missing())
                            .map(|e| (e.target.clone(), next_child_gen)),
                    );
                    if has_missing {
                        pruned_work.extend(node.parents.into_iter().map(|p| (p, next_child_gen)));
                    }
                } else {
                    work.extend(node.parents.into_iter().map(|p| (p, next_child_gen)));
                }
            }

            edges.retain(|edge| edge.is_missing() || !visited_gens.contains_key(&edge.target));
            Ok(())
        }
    }

    let state = GraphState {
        index,
        budget,
        input: Some(input),
        look_ahead_queue: VecDeque::new(),
        look_ahead_set: HashSet::new(),
        min_key: None,
        monotonic: true,
        edges: HashMap::new(),
        walk_visits: 0,
        charged: HashSet::new(),
    };

    stream::try_unfold(state, |mut st| async move {
        let Some(cid) = st.next_commit().await? else {
            return Ok(None);
        };
        let edges = st.new_edges_from_internal_commit(&cid).await?;
        Ok(Some(((cid, edges.to_vec()), st)))
    })
    .boxed_local()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn containing_error_preserves_store_error_variants() {
        for err in [
            StoreError::Unavailable("backend down".into()),
            StoreError::PermissionDenied("denied".into()),
            StoreError::DeadlineExceeded("timeout".into()),
            StoreError::Corruption("corrupt".into()),
            StoreError::ResourceExhausted("quota".into()),
        ] {
            let expected_discriminant = std::mem::discriminant(&err);
            let wrapped = RevsetEvaluationError::Other(Box::new(err));
            let replayed = ContainingError::from_revset_err(&wrapped).to_revset_err();
            match replayed {
                RevsetEvaluationError::Other(source) => {
                    let store_err = source
                        .downcast_ref::<StoreError>()
                        .expect("expected preserved StoreError");
                    assert_eq!(std::mem::discriminant(store_err), expected_discriminant);
                }
                other => panic!("expected RevsetEvaluationError::Other, got {other:?}"),
            }
        }

        for budget_err in [
            IndexWalkBudgetExceeded::commit_visits(4_096),
            IndexWalkBudgetExceeded::prefix_lookups(256),
            IndexWalkBudgetExceeded::change_id_window(4_096),
            IndexWalkBudgetExceeded::latest_count(1_000),
            IndexWalkBudgetExceeded::has_size_count(1_000),
            IndexWalkBudgetExceeded::fork_point_inputs(1_000),
            IndexWalkBudgetExceeded::merge_point_inputs(1_000),
        ] {
            let wrapped = RevsetEvaluationError::Other(Box::new(budget_err.clone()));
            let replayed = ContainingError::from_revset_err(&wrapped).to_revset_err();
            match replayed {
                RevsetEvaluationError::Other(source) => {
                    let preserved = source
                        .downcast_ref::<IndexWalkBudgetExceeded>()
                        .expect("expected preserved IndexWalkBudgetExceeded");
                    assert_eq!(preserved, &budget_err);
                }
                other => panic!("expected RevsetEvaluationError::Other, got {other:?}"),
            }
        }
    }
}
