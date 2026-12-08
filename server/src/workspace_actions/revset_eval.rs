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

//! Revset parsing, three-stage unbounded-scan policy validation (pre-resolution, post-resolution,
//! and post-`jj_lib::revset::optimize`), commit-ID reference budgeting, path matchers, and
//! collision-free commit writing for the thin-client services.
//!
//! Validation invariants:
//! - Outer-scope built-in `trunk()` `Latest` nodes are pre-simplified and pinned by strong `Arc`
//!   guards across `revset::optimize` so pointer-keyed exemptions survive optimization without
//!   allocator address reuse or leaking into `at_operation()` / `WithinVisibility` scopes.
//! - `AsFilter` and non-`All` `HeadsRange.filter` subtrees validate in predicate mode, mirroring
//!   `jj_lib::revset`'s lowering so boolean combinators do not inject `all()` while set-valued
//!   leaves remain bounded.
//! - Targeted `ServerIndex::commit_validation_info` fetches run only for leaves feeding
//!   `Latest { count: 1 }` or bounded ancestor steps, avoiding `IndexWalkBudget` charges for
//!   unrelated ref sets.

use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::path::PathBuf;
use std::sync::{Arc, LazyLock};

use futures::TryStreamExt as _;
use jj_lib::backend::{ChangeId, Commit as BackendCommit, CommitId, MillisSinceEpoch};
use jj_lib::commit::Commit;
use jj_lib::commit_builder::DetachedCommitBuilder;
use jj_lib::fileset::FilesetAliasesMap;
use jj_lib::matchers::{EverythingMatcher, Matcher, PrefixMatcher};
use jj_lib::object_id::{HexPrefix, ObjectId as _};
use jj_lib::ref_name::WorkspaceName;
use jj_lib::repo::{MutableRepo, Repo};
use jj_lib::repo_path::RepoPathBuf;
use jj_lib::revset::{
    self, GENERATION_RANGE_FULL, PARENTS_RANGE_FULL, ResolvedRevsetExpression, RevsetAliasesMap,
    RevsetCommitRef, RevsetDiagnostics, RevsetExpression, RevsetExtensions, RevsetParseContext,
    RevsetStreamExt as _, RevsetWorkspaceContext, SymbolResolver, UserRevsetExpression,
};
use jj_lib::str_util::{StringExpression, StringPattern};
use jj_lib::ui_path::RepoPathUiConverter;
use jj_server_lib::backend::commit_to_proto;

use crate::hash_utils::verify_or_compute_git_commit_hash;
use crate::jj_lib_adapters::CommitValidationInfo;

/// Standard `jj` built-in revset aliases (`trunk()`, `immutable_heads()`, `immutable()`,
/// `mutable()`, `visible()`, `hidden()`, `builtin_log()`) matching `jj-cli`'s default
/// `revsets.toml` so user revsets such as `mutable()` parse and validate consistently.
static DEFAULT_REVSET_ALIASES: LazyLock<RevsetAliasesMap> = LazyLock::new(|| {
    let mut map = RevsetAliasesMap::new();
    for (decl, defn) in [
        (
            "trunk()",
            r#"latest(remote_bookmarks(exact:"main", exact:"origin") | remote_bookmarks(exact:"master", exact:"origin") | remote_bookmarks(exact:"trunk", exact:"origin") | remote_bookmarks(exact:"main", exact:"upstream") | remote_bookmarks(exact:"master", exact:"upstream") | remote_bookmarks(exact:"trunk", exact:"upstream") | root())"#,
        ),
        (
            "builtin_log()",
            "present(@) | ancestors(immutable_heads().., 2) | trunk()",
        ),
        (
            "builtin_immutable_heads()",
            "trunk() | tags() | untracked_remote_bookmarks() | untracked_remote_tags()",
        ),
        ("immutable_heads()", "builtin_immutable_heads()"),
        ("immutable()", "::(immutable_heads() | root())"),
        ("mutable()", "~immutable()"),
        ("visible()", "::visible_heads()"),
        ("hidden()", "~visible()"),
    ] {
        map.insert(decl, defn, None)
            .expect("built-in revset alias declaration must be valid");
    }
    map
});

/// Policy controlling whether unbounded user revset scans (`all()`, `~x`, unconstrained filter
/// predicates) are rejected before symbol/visibility resolution.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct RevsetScanPolicy {
    /// Rejects unbounded user revset scans when `true` (`--revset-reject-unbounded-scans`).
    pub(crate) reject_unbounded_scans: bool,
    /// Permits top-level streaming unbounded expressions (`all()`, `~@`) when the caller caps
    /// stream collection with a positive item limit (such as `Query(Log)`, including bare `log`
    /// capped by `DEFAULT_LOG_LIMIT` and `log <path>` capped by `MAX_QUERY_LIST_LIMIT`). Eager
    /// or filtered unbounded scans (`latest(all(), 5)`, `all() & author("x")`) remain rejected.
    pub(crate) allow_streaming_unbounded: bool,
}

/// Maximum generation depth permitted on `visible_heads()`-tainted `Ancestors`/`Range` walks
/// (and threshold above which `Ancestors`/`Range` may reach `root()`) under
/// `--revset-reject-unbounded-scans`.
const MAX_BOUNDED_GENERATION_DEPTH: u64 = crate::jj_lib_adapters::MAX_ANCESTRY_WALK_COMMITS as u64;

const UNBOUNDED_SCAN_POLICY_ERR: &str = "unbounded revset scan (all(), ~x, or unconstrained filter) is disabled by server policy; narrow the query with a range such as ancestors(main, 100), trunk()..@, or mutable()";

fn symbol_matches_root_id(sym: &str) -> bool {
    let root_commit_id = CommitId::from_bytes(&jj_server_common::ROOT_COMMIT_ID_BYTES);
    if !sym.is_empty()
        && HexPrefix::try_from_hex(sym).is_some_and(|prefix| prefix.matches(&root_commit_id))
    {
        return true;
    }
    let change_prefix = match sym.split_once('/') {
        Some((lhs, offset)) if !lhs.is_empty() && offset.parse::<usize>().is_ok() => lhs,
        _ => sym,
    };
    let root_change_id = ChangeId::from_bytes(&jj_server_common::ROOT_CHANGE_ID_BYTES);
    !change_prefix.is_empty()
        && HexPrefix::try_from_reverse_hex(change_prefix)
            .is_some_and(|prefix| prefix.matches(&root_change_id))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MinGen {
    /// Set is known to be empty; cannot reach `root()` even under `Ancestors`.
    Empty,
    /// Every commit in the set has shortest-path distance to `root()` at least `g` (`g >= 1`).
    AtLeast(u64),
    /// Generation is unknown (e.g. `visible_heads()`, legacy `generation == 0`, or unlooked-up),
    /// or the set may already contain `root()`.
    Unknown,
}

impl MinGen {
    fn union(self, other: Self) -> Self {
        match (self, other) {
            (Self::Empty, x) | (x, Self::Empty) => x,
            (Self::AtLeast(a), Self::AtLeast(b)) => Self::AtLeast(a.min(b)),
            (Self::Unknown, _) | (_, Self::Unknown) => Self::Unknown,
        }
    }

    fn intersection(self, other: Self) -> Self {
        match (self, other) {
            (Self::Empty, _) | (_, Self::Empty) => Self::Empty,
            (Self::AtLeast(a), Self::AtLeast(b)) => Self::AtLeast(a.max(b)),
            (Self::AtLeast(g), Self::Unknown) | (Self::Unknown, Self::AtLeast(g)) => {
                Self::AtLeast(g)
            }
            (Self::Unknown, Self::Unknown) => Self::Unknown,
        }
    }

    fn step_ancestors(self, steps: u64) -> (Self, bool) {
        if steps == 0 {
            return (self, false);
        }
        match self {
            Self::Empty => (Self::Empty, false),
            Self::AtLeast(g) => {
                if g <= steps {
                    (Self::Unknown, true)
                } else {
                    (Self::AtLeast(g - steps), false)
                }
            }
            Self::Unknown => (Self::Unknown, true),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct BoundedInfo {
    has_non_root_stop: bool,
    /// Stronger than `has_non_root_stop`: guaranteed to contain at least one non-root commit whose
    /// `committer_timestamp_millis` strictly beats `root()` (`> 0`), so possibly-empty ref
    /// patterns (`tags(...)`, `bookmarks(...)`, etc.) and pre-epoch commits cannot clear
    /// `has_root_anchor` under `Latest { count: 1 }`. In pre-resolution validation (before
    /// timestamps are known), conservatively mirrors definite non-root leaves so valid queries
    /// proceed to post-resolution timestamp verification.
    has_definite_non_root_beating_root: bool,
    is_full_ancestors: bool,
    /// Stronger than `is_full_ancestors`: `::x` (or a union of `::x_i`) where every inner head set
    /// is shallow (`can_subtract_from_stream == true`). Only shallow `::x` expressions can be
    /// safely folded by `jj_lib::revset::optimize` into an unstopped streaming `Range(x, ...)`
    /// under `-n k` without eagerly draining deep `x` before yielding commit #1.
    is_shallow_full_ancestors: bool,
    /// Pre-optimize marker for foldable `~::x` (`x..` with a non-root stop and no
    /// `visible_heads_depth`), allowing `visible() & ~::main` through Stages 1 and 2 so
    /// `jj_lib::revset::optimize` can fold it into `Range(main, visible_heads())` before Stage 3.
    is_negated_full_ancestors: bool,
    /// `true` only for shallow finite commit/ref sets (`None`, `Root`, `Commits`, `CommitRef`,
    /// and non-expanding combinators over them) that can safely be subtracted from an unbounded
    /// streaming scan (`~x`, `all() ~ x`, `visible() ~ x`) under `-n k` without draining history
    /// down to generation 0.
    can_subtract_from_stream: bool,
    visible_heads_depth: Option<u64>,
    has_root_anchor: bool,
    ancestor_depth: u64,
    min_gen: MinGen,
}

impl BoundedInfo {
    const EMPTY: Self = Self {
        has_non_root_stop: false,
        has_definite_non_root_beating_root: false,
        is_full_ancestors: false,
        is_shallow_full_ancestors: false,
        is_negated_full_ancestors: false,
        can_subtract_from_stream: true,
        visible_heads_depth: None,
        has_root_anchor: false,
        ancestor_depth: 0,
        min_gen: MinGen::Empty,
    };

    const ROOT: Self = Self {
        has_non_root_stop: false,
        has_definite_non_root_beating_root: false,
        is_full_ancestors: false,
        is_shallow_full_ancestors: false,
        is_negated_full_ancestors: false,
        can_subtract_from_stream: true,
        visible_heads_depth: None,
        has_root_anchor: true,
        ancestor_depth: 0,
        min_gen: MinGen::Unknown,
    };

    const VISIBLE_HEADS: Self = Self {
        has_non_root_stop: true,
        has_definite_non_root_beating_root: false,
        is_full_ancestors: false,
        is_shallow_full_ancestors: false,
        is_negated_full_ancestors: false,
        can_subtract_from_stream: false,
        visible_heads_depth: Some(0),
        has_root_anchor: false,
        ancestor_depth: 0,
        min_gen: MinGen::Unknown,
    };

    const TRUNK_FALLBACK: Self = Self {
        has_non_root_stop: true,
        has_definite_non_root_beating_root: false,
        is_full_ancestors: false,
        is_shallow_full_ancestors: false,
        is_negated_full_ancestors: false,
        can_subtract_from_stream: false,
        visible_heads_depth: None,
        has_root_anchor: false,
        ancestor_depth: 0,
        min_gen: MinGen::Unknown,
    };
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScanClass {
    Bounded(BoundedInfo),
    /// Pure commit filter or predicate (`Filter`, `Divergent`, `AsFilter`). `shallow` is `false`
    /// when a predicate embeds a deep bounded set (e.g. `description("x") | (root()::@)`), so
    /// intersecting it with a shallow commit leaf cannot be subtracted from an unbounded stream.
    FilterOnly {
        shallow: bool,
    },
    /// `all()`, which `jj_lib::revset::optimize` eliminates under `Intersection`/`Difference`
    /// with a bounded set.
    AllExpr,
    /// Direct negation `~x` of a bounded expression. `streamable: true` covers shallow finite
    /// commit/ref sets (`..` = `~root()`, `~@`, `~main`) and (pre-optimize only) foldable `~::x`
    /// that `jj_lib::revset::optimize` rewrites into `Range`. `streamable: false` covers deep,
    /// filtered, or eager sets (`~(..@)`, `~first_ancestors(@)`, `~(::@ & description(""))`,
    /// `~(root()::@)`, `~(main::)`) which are valid only when intersected with another `Bounded`
    /// expression (e.g. `::@ & ~first_ancestors(@)`).
    NegatedBounded {
        streamable: bool,
    },
    /// Streaming unbounded set (`::visible_heads()`, `all() ~ @`, `main | ~@`, etc.) that
    /// `jj_lib::revset::optimize` does not eliminate under `Intersection`/`Difference`.
    UnboundedStream,
    Forbidden,
}

const ALL_BUILTIN_TRUNK_BOOKMARKS: u8 = (1 << 6) - 1;

fn exact_str(expr: &StringExpression) -> Option<&str> {
    match expr {
        StringExpression::Pattern(p) => match p.as_ref() {
            StringPattern::Exact(s) => Some(s.as_str()),
            _ => None,
        },
        _ => None,
    }
}

fn builtin_trunk_bookmark_bit(name: &StringExpression, remote: &StringExpression) -> Option<u8> {
    match (exact_str(name)?, exact_str(remote)?) {
        ("main", "origin") => Some(1 << 0),
        ("master", "origin") => Some(1 << 1),
        ("trunk", "origin") => Some(1 << 2),
        ("main", "upstream") => Some(1 << 3),
        ("master", "upstream") => Some(1 << 4),
        ("trunk", "upstream") => Some(1 << 5),
        _ => None,
    }
}

/// Returns `true` when `expr` matches the exact built-in `trunk()` alias expansion
/// (`latest(...)` over all 6 `(main|master|trunk) @ (origin|upstream)` exact remote bookmarks and
/// `root()`, with no duplicate or extra union arms).
fn is_builtin_trunk_expr(expr: &UserRevsetExpression) -> bool {
    let UserRevsetExpression::Latest {
        candidates,
        count: 1,
    } = expr
    else {
        return false;
    };
    let mut stack = vec![candidates.as_ref()];
    let mut visited = 0usize;
    let mut saw_root = false;
    let mut bookmark_mask = 0u8;
    while let Some(node) = stack.pop() {
        visited += 1;
        if visited > 32 {
            return false;
        }
        match node {
            UserRevsetExpression::Union(lhs, rhs) => {
                stack.push(lhs.as_ref());
                stack.push(rhs.as_ref());
            }
            UserRevsetExpression::Root => {
                if saw_root {
                    return false;
                }
                saw_root = true;
            }
            UserRevsetExpression::CommitRef(RevsetCommitRef::RemoteBookmarks {
                symbol,
                remote_ref_state: None,
            }) => {
                let Some(bit) = builtin_trunk_bookmark_bit(&symbol.name, &symbol.remote) else {
                    return false;
                };
                if bookmark_mask & bit != 0 {
                    return false;
                }
                bookmark_mask |= bit;
            }
            _ => return false,
        }
    }
    saw_root && bookmark_mask == ALL_BUILTIN_TRUNK_BOOKMARKS
}

fn bounded_info_for_commits(
    ids: &[CommitId],
    commit_info: Option<&HashMap<CommitId, CommitValidationInfo>>,
    assume_non_root_beats_root_without_info: bool,
) -> BoundedInfo {
    if ids.is_empty() {
        return BoundedInfo::EMPTY;
    }
    let has_non_root = ids
        .iter()
        .any(|id| id.as_bytes() != jj_server_common::ROOT_COMMIT_ID_BYTES);
    let has_root = ids
        .iter()
        .any(|id| id.as_bytes() == jj_server_common::ROOT_COMMIT_ID_BYTES);
    let has_definite_non_root_beating_root = if !has_non_root {
        false
    } else if let Some(info) = commit_info {
        ids.iter().any(|id| {
            id.as_bytes() != jj_server_common::ROOT_COMMIT_ID_BYTES
                && info
                    .get(id)
                    .is_some_and(|ci| ci.committer_timestamp_millis > 0)
        })
    } else {
        assume_non_root_beats_root_without_info
    };
    let min_gen = if has_root {
        MinGen::Unknown
    } else if let Some(info) = commit_info {
        let mut min_g: Option<u64> = None;
        for id in ids {
            match info.get(id).and_then(|ci| ci.min_generation) {
                Some(g) if g >= 1 => {
                    min_g = Some(min_g.map_or(g, |cur| cur.min(g)));
                }
                _ => {
                    min_g = None;
                    break;
                }
            }
        }
        min_g.map_or(MinGen::Unknown, MinGen::AtLeast)
    } else {
        MinGen::Unknown
    };
    BoundedInfo {
        has_non_root_stop: has_non_root,
        has_definite_non_root_beating_root,
        is_full_ancestors: false,
        is_shallow_full_ancestors: false,
        is_negated_full_ancestors: false,
        can_subtract_from_stream: true,
        visible_heads_depth: None,
        has_root_anchor: has_root,
        ancestor_depth: 0,
        min_gen,
    }
}

fn combine_present(inner: ScanClass) -> ScanClass {
    match inner {
        ScanClass::Bounded(b) => ScanClass::Bounded(BoundedInfo {
            has_definite_non_root_beating_root: false,
            is_negated_full_ancestors: false,
            ..b
        }),
        other => other,
    }
}

fn combine_scope(inner: ScanClass) -> ScanClass {
    match inner {
        ScanClass::Bounded(b) => ScanClass::Bounded(BoundedInfo {
            is_full_ancestors: false,
            is_shallow_full_ancestors: false,
            is_negated_full_ancestors: false,
            ..b
        }),
        ScanClass::AllExpr
        | ScanClass::NegatedBounded { streamable: true }
        | ScanClass::UnboundedStream => ScanClass::UnboundedStream,
        ScanClass::NegatedBounded { streamable: false }
        | ScanClass::FilterOnly { .. }
        | ScanClass::Forbidden => ScanClass::Forbidden,
    }
}

fn combine_as_filter(inner: ScanClass) -> ScanClass {
    match inner {
        ScanClass::Bounded(b) => ScanClass::FilterOnly {
            shallow: b.can_subtract_from_stream,
        },
        ScanClass::FilterOnly { shallow } => ScanClass::FilterOnly { shallow },
        ScanClass::AllExpr
        | ScanClass::NegatedBounded { .. }
        | ScanClass::UnboundedStream
        | ScanClass::Forbidden => ScanClass::Forbidden,
    }
}

fn combine_not_in(inner: ScanClass, post_optimize: bool) -> ScanClass {
    match inner {
        ScanClass::FilterOnly { shallow } => ScanClass::FilterOnly { shallow },
        ScanClass::Bounded(b)
            if !post_optimize
                && b.has_non_root_stop
                && b.is_full_ancestors
                && b.visible_heads_depth.is_none() =>
        {
            ScanClass::Bounded(BoundedInfo {
                has_non_root_stop: false,
                has_definite_non_root_beating_root: false,
                is_full_ancestors: false,
                is_shallow_full_ancestors: false,
                is_negated_full_ancestors: true,
                can_subtract_from_stream: false,
                visible_heads_depth: Some(0),
                has_root_anchor: false,
                ancestor_depth: 0,
                min_gen: MinGen::Unknown,
            })
        }
        ScanClass::Bounded(b) => {
            let streamable = b.can_subtract_from_stream
                || (!post_optimize
                    && b.is_shallow_full_ancestors
                    && b.visible_heads_depth.is_none());
            ScanClass::NegatedBounded { streamable }
        }
        ScanClass::AllExpr
        | ScanClass::NegatedBounded { .. }
        | ScanClass::UnboundedStream
        | ScanClass::Forbidden => ScanClass::Forbidden,
    }
}

fn combine_ancestors(
    inner: ScanClass,
    generation: &Range<u64>,
    parents_range: &Range<u32>,
    enforce_min_gen: bool,
) -> ScanClass {
    match inner {
        ScanClass::Bounded(h) => {
            if generation.is_empty() {
                ScanClass::Bounded(BoundedInfo {
                    can_subtract_from_stream: h.can_subtract_from_stream,
                    ..BoundedInfo::EMPTY
                })
            } else {
                let step = generation.end.saturating_sub(1);
                if let Some(d) = h.visible_heads_depth
                    && d.saturating_add(step) >= MAX_BOUNDED_GENERATION_DEPTH
                {
                    if d.saturating_add(generation.start) >= MAX_BOUNDED_GENERATION_DEPTH {
                        ScanClass::Forbidden
                    } else {
                        ScanClass::UnboundedStream
                    }
                } else {
                    let next_ancestor_depth = h.ancestor_depth.saturating_add(step);
                    let (min_gen, gen_reaches_root) = if enforce_min_gen {
                        h.min_gen.step_ancestors(step)
                    } else {
                        (MinGen::Unknown, false)
                    };
                    let is_full_ancestors = *generation == GENERATION_RANGE_FULL
                        && *parents_range == PARENTS_RANGE_FULL;
                    ScanClass::Bounded(BoundedInfo {
                        has_non_root_stop: generation.start == 0 && h.has_non_root_stop,
                        has_definite_non_root_beating_root: generation.start == 0
                            && h.has_definite_non_root_beating_root,
                        is_full_ancestors,
                        is_shallow_full_ancestors: is_full_ancestors && h.can_subtract_from_stream,
                        is_negated_full_ancestors: false,
                        can_subtract_from_stream: step == 0 && h.can_subtract_from_stream,
                        visible_heads_depth: h.visible_heads_depth.map(|d| d.saturating_add(step)),
                        has_root_anchor: h.has_root_anchor
                            || next_ancestor_depth >= MAX_BOUNDED_GENERATION_DEPTH
                            || gen_reaches_root,
                        ancestor_depth: next_ancestor_depth,
                        min_gen,
                    })
                }
            }
        }
        _ => ScanClass::Forbidden,
    }
}

fn combine_descendants(inner: ScanClass, generation: &Range<u64>) -> ScanClass {
    match inner {
        ScanClass::Bounded(r) => {
            if r.has_root_anchor {
                ScanClass::Forbidden
            } else if generation.is_empty() {
                ScanClass::Bounded(BoundedInfo {
                    can_subtract_from_stream: false,
                    ..BoundedInfo::EMPTY
                })
            } else {
                ScanClass::Bounded(BoundedInfo {
                    has_non_root_stop: false,
                    has_definite_non_root_beating_root: false,
                    is_full_ancestors: false,
                    is_shallow_full_ancestors: false,
                    is_negated_full_ancestors: false,
                    can_subtract_from_stream: false,
                    visible_heads_depth: Some(r.visible_heads_depth.unwrap_or(0)),
                    has_root_anchor: false,
                    ancestor_depth: 0,
                    min_gen: MinGen::Unknown,
                })
            }
        }
        _ => ScanClass::Forbidden,
    }
}

fn combine_merge_point(inner: ScanClass) -> ScanClass {
    match inner {
        ScanClass::Bounded(r) => {
            if r.has_root_anchor {
                ScanClass::Forbidden
            } else {
                ScanClass::Bounded(BoundedInfo {
                    has_non_root_stop: false,
                    has_definite_non_root_beating_root: false,
                    is_full_ancestors: false,
                    is_shallow_full_ancestors: false,
                    is_negated_full_ancestors: false,
                    can_subtract_from_stream: false,
                    // `jj_lib` lowers `MergePoint` over `visible_heads_or_referenced()`,
                    // matching `Descendants`.
                    visible_heads_depth: Some(r.visible_heads_depth.unwrap_or(0)),
                    has_root_anchor: false,
                    ancestor_depth: 0,
                    min_gen: MinGen::Unknown,
                })
            }
        }
        _ => ScanClass::Forbidden,
    }
}

/// Combines `Heads(candidates)` (`heads(x)`). At runtime `eval_heads_stream` walks ancestry
/// between candidate generations down to `min_generation`, so a root-anchored
/// `visible_heads()`-tainted set walks full history down to generation 0 (mirroring
/// `combine_roots`, `combine_fork_point`, and `combine_dag_range`), and `heads(...)` is never a
/// shallow stream-subtrahend under `-n k`.
fn combine_heads(inner: ScanClass) -> ScanClass {
    match inner {
        ScanClass::Bounded(b) => {
            if b.has_root_anchor && b.visible_heads_depth.is_some() {
                ScanClass::Forbidden
            } else {
                ScanClass::Bounded(BoundedInfo {
                    has_non_root_stop: b.has_non_root_stop,
                    has_definite_non_root_beating_root: false,
                    is_full_ancestors: false,
                    is_shallow_full_ancestors: false,
                    is_negated_full_ancestors: false,
                    can_subtract_from_stream: false,
                    visible_heads_depth: b.visible_heads_depth,
                    has_root_anchor: !b.has_non_root_stop && b.has_root_anchor,
                    ancestor_depth: b.ancestor_depth,
                    min_gen: b.min_gen,
                })
            }
        }
        _ => ScanClass::Forbidden,
    }
}

fn combine_latest(
    inner: ScanClass,
    count: usize,
    is_trunk_fallback: bool,
    is_pre_resolution: bool,
) -> ScanClass {
    match inner {
        ScanClass::Bounded(b) => {
            if count == 0 {
                ScanClass::Bounded(BoundedInfo {
                    can_subtract_from_stream: b.can_subtract_from_stream,
                    ..BoundedInfo::EMPTY
                })
            } else if is_trunk_fallback && (is_pre_resolution || !b.has_non_root_stop) {
                ScanClass::Bounded(BoundedInfo::TRUNK_FALLBACK)
            } else {
                let stop_clears_root = count == 1 && b.has_definite_non_root_beating_root;
                let may_return_only_root = b.has_root_anchor && !stop_clears_root;
                ScanClass::Bounded(BoundedInfo {
                    has_non_root_stop: b.has_non_root_stop && !may_return_only_root,
                    has_definite_non_root_beating_root: b.has_definite_non_root_beating_root
                        && !may_return_only_root,
                    is_full_ancestors: false,
                    is_shallow_full_ancestors: false,
                    is_negated_full_ancestors: false,
                    can_subtract_from_stream: b.can_subtract_from_stream,
                    visible_heads_depth: b.visible_heads_depth,
                    has_root_anchor: b.has_root_anchor && !stop_clears_root,
                    ancestor_depth: b.ancestor_depth,
                    min_gen: b.min_gen,
                })
            }
        }
        _ => ScanClass::Forbidden,
    }
}

fn combine_has_size(inner: ScanClass, count: usize) -> ScanClass {
    match inner {
        ScanClass::Bounded(b) => {
            if count == 0 {
                ScanClass::Bounded(BoundedInfo {
                    can_subtract_from_stream: b.can_subtract_from_stream,
                    ..BoundedInfo::EMPTY
                })
            } else {
                ScanClass::Bounded(BoundedInfo {
                    is_full_ancestors: false,
                    is_shallow_full_ancestors: false,
                    is_negated_full_ancestors: false,
                    ..b
                })
            }
        }
        _ => ScanClass::Forbidden,
    }
}

/// Combines `Roots(candidates)` (`roots(x)`). At runtime `eval_roots_stream` evaluates
/// `eval_dag_range_ids(cand_ids, cand_ids)` (`connected(x)`), so a root-anchored
/// `visible_heads()`-tainted set walks full history down to generation 0 (mirroring
/// `combine_dag_range`), and `roots(...)` is never a shallow stream-subtrahend.
fn combine_roots(inner: ScanClass) -> ScanClass {
    match inner {
        ScanClass::Bounded(b) => {
            if b.has_root_anchor && b.visible_heads_depth.is_some() {
                ScanClass::Forbidden
            } else {
                ScanClass::Bounded(BoundedInfo {
                    has_non_root_stop: b.has_non_root_stop && !b.has_root_anchor,
                    has_definite_non_root_beating_root: false,
                    is_full_ancestors: false,
                    is_shallow_full_ancestors: false,
                    is_negated_full_ancestors: false,
                    can_subtract_from_stream: false,
                    visible_heads_depth: b.visible_heads_depth,
                    has_root_anchor: b.has_root_anchor,
                    ancestor_depth: b.ancestor_depth,
                    min_gen: b.min_gen,
                })
            }
        }
        _ => ScanClass::Forbidden,
    }
}

fn combine_bisect(inner: ScanClass) -> ScanClass {
    match inner {
        ScanClass::Bounded(b) => ScanClass::Bounded(BoundedInfo {
            has_non_root_stop: b.has_non_root_stop && !b.has_root_anchor,
            has_definite_non_root_beating_root: false,
            is_full_ancestors: false,
            is_shallow_full_ancestors: false,
            is_negated_full_ancestors: false,
            can_subtract_from_stream: b.can_subtract_from_stream,
            visible_heads_depth: b.visible_heads_depth,
            has_root_anchor: b.has_root_anchor,
            ancestor_depth: b.ancestor_depth,
            min_gen: b.min_gen,
        }),
        _ => ScanClass::Forbidden,
    }
}

fn combine_fork_point(inner: ScanClass) -> ScanClass {
    match inner {
        ScanClass::Bounded(b) => {
            if b.has_root_anchor && b.visible_heads_depth.is_some() {
                ScanClass::Forbidden
            } else {
                ScanClass::Bounded(BoundedInfo {
                    has_non_root_stop: false,
                    has_definite_non_root_beating_root: false,
                    is_full_ancestors: false,
                    is_shallow_full_ancestors: false,
                    is_negated_full_ancestors: false,
                    can_subtract_from_stream: false,
                    visible_heads_depth: b.visible_heads_depth,
                    has_root_anchor: b.min_gen != MinGen::Empty,
                    ancestor_depth: MAX_BOUNDED_GENERATION_DEPTH,
                    min_gen: MinGen::Unknown,
                })
            }
        }
        _ => ScanClass::Forbidden,
    }
}

fn combine_range(
    roots: ScanClass,
    heads: ScanClass,
    generation: &Range<u64>,
    enforce_min_gen: bool,
) -> ScanClass {
    match (roots, heads) {
        (ScanClass::Bounded(r), ScanClass::Bounded(h)) => {
            if generation.is_empty() {
                ScanClass::Bounded(BoundedInfo {
                    can_subtract_from_stream: false,
                    ..BoundedInfo::EMPTY
                })
            } else {
                let step = generation.end.saturating_sub(1);
                if !r.has_non_root_stop
                    && let Some(d) = h.visible_heads_depth
                    && d.saturating_add(step) >= MAX_BOUNDED_GENERATION_DEPTH
                {
                    if r.can_subtract_from_stream
                        && d.saturating_add(generation.start) < MAX_BOUNDED_GENERATION_DEPTH
                    {
                        ScanClass::UnboundedStream
                    } else {
                        ScanClass::Forbidden
                    }
                } else if r.has_non_root_stop {
                    ScanClass::Bounded(BoundedInfo {
                        has_non_root_stop: false,
                        has_definite_non_root_beating_root: false,
                        is_full_ancestors: false,
                        is_shallow_full_ancestors: false,
                        is_negated_full_ancestors: false,
                        can_subtract_from_stream: false,
                        visible_heads_depth: h.visible_heads_depth,
                        has_root_anchor: false,
                        ancestor_depth: h.ancestor_depth,
                        min_gen: MinGen::Unknown,
                    })
                } else {
                    let next_ancestor_depth = h.ancestor_depth.saturating_add(step);
                    let (min_gen, gen_reaches_root) = if enforce_min_gen {
                        h.min_gen.step_ancestors(step)
                    } else {
                        (MinGen::Unknown, false)
                    };
                    ScanClass::Bounded(BoundedInfo {
                        has_non_root_stop: false,
                        has_definite_non_root_beating_root: false,
                        is_full_ancestors: false,
                        is_shallow_full_ancestors: false,
                        is_negated_full_ancestors: false,
                        can_subtract_from_stream: false,
                        visible_heads_depth: h.visible_heads_depth.map(|d| d.saturating_add(step)),
                        has_root_anchor: h.has_root_anchor
                            || next_ancestor_depth >= MAX_BOUNDED_GENERATION_DEPTH
                            || gen_reaches_root,
                        ancestor_depth: next_ancestor_depth,
                        min_gen,
                    })
                }
            }
        }
        _ => ScanClass::Forbidden,
    }
}

/// Combines `DagRange { roots, heads }` (`roots::heads`, including `connected(x)` = `x::x`).
/// Unlike `Range` (where empty `roots` evaluates to `::heads`), `eval_dag_range_stream` returns
/// empty in O(1) when `roots` is empty, and `r.has_root_anchor == false` guarantees `root()` is
/// absent from non-empty `roots` (matching `combine_descendants`).
fn combine_dag_range(roots: ScanClass, heads: ScanClass) -> ScanClass {
    match (roots, heads) {
        (ScanClass::Bounded(r), ScanClass::Bounded(h)) => {
            if r.has_root_anchor && h.visible_heads_depth.is_some() {
                ScanClass::Forbidden
            } else {
                ScanClass::Bounded(BoundedInfo {
                    has_non_root_stop: false,
                    has_definite_non_root_beating_root: false,
                    is_full_ancestors: false,
                    is_shallow_full_ancestors: false,
                    is_negated_full_ancestors: false,
                    can_subtract_from_stream: false,
                    visible_heads_depth: h.visible_heads_depth,
                    has_root_anchor: r.has_root_anchor,
                    ancestor_depth: r.ancestor_depth,
                    min_gen: MinGen::Unknown,
                })
            }
        }
        _ => ScanClass::Forbidden,
    }
}

fn combine_heads_range(roots: ScanClass, heads: ScanClass, filter: ScanClass) -> ScanClass {
    match (roots, heads, filter) {
        (ScanClass::Bounded(r), ScanClass::Bounded(h), f)
            if !matches!(f, ScanClass::UnboundedStream | ScanClass::Forbidden)
                && (r.has_non_root_stop || h.visible_heads_depth.is_none()) =>
        {
            if r.min_gen == MinGen::Empty && f == ScanClass::AllExpr {
                // Unfiltered `HeadsRange { roots: None, heads, filter: All }` evaluates to
                // `heads(::heads) == heads(heads)`, so it matches `combine_heads(heads)` (which
                // already clears `can_subtract_from_stream`).
                combine_heads(ScanClass::Bounded(h))
            } else {
                ScanClass::Bounded(BoundedInfo {
                    has_non_root_stop: false,
                    has_definite_non_root_beating_root: false,
                    is_full_ancestors: false,
                    is_shallow_full_ancestors: false,
                    is_negated_full_ancestors: false,
                    can_subtract_from_stream: false,
                    visible_heads_depth: h.visible_heads_depth,
                    has_root_anchor: !r.has_non_root_stop,
                    ancestor_depth: if r.has_non_root_stop {
                        h.ancestor_depth
                    } else {
                        MAX_BOUNDED_GENERATION_DEPTH
                    },
                    min_gen: MinGen::Unknown,
                })
            }
        }
        _ => ScanClass::Forbidden,
    }
}

fn combine_reachable(sources: ScanClass, domain: ScanClass) -> ScanClass {
    match (sources, domain) {
        (ScanClass::Bounded(s), ScanClass::Bounded(d)) => ScanClass::Bounded(BoundedInfo {
            has_non_root_stop: false,
            has_definite_non_root_beating_root: false,
            is_full_ancestors: false,
            is_shallow_full_ancestors: false,
            is_negated_full_ancestors: false,
            can_subtract_from_stream: false,
            visible_heads_depth: s.visible_heads_depth.max(d.visible_heads_depth),
            has_root_anchor: d.has_root_anchor,
            ancestor_depth: d.ancestor_depth,
            min_gen: d.min_gen,
        }),
        _ => ScanClass::Forbidden,
    }
}

fn combine_coalesce(lhs: ScanClass, rhs: ScanClass) -> ScanClass {
    match (lhs, rhs) {
        (ScanClass::Bounded(a), ScanClass::Bounded(b)) => ScanClass::Bounded(BoundedInfo {
            has_non_root_stop: a.has_non_root_stop && b.has_non_root_stop,
            has_definite_non_root_beating_root: a.has_definite_non_root_beating_root
                && b.has_definite_non_root_beating_root,
            is_full_ancestors: false,
            is_shallow_full_ancestors: false,
            is_negated_full_ancestors: false,
            can_subtract_from_stream: a.can_subtract_from_stream && b.can_subtract_from_stream,
            visible_heads_depth: a.visible_heads_depth.max(b.visible_heads_depth),
            has_root_anchor: a.has_root_anchor || b.has_root_anchor,
            ancestor_depth: a.ancestor_depth.max(b.ancestor_depth),
            min_gen: a.min_gen.union(b.min_gen),
        }),
        (
            ScanClass::AllExpr
            | ScanClass::NegatedBounded { streamable: true }
            | ScanClass::UnboundedStream,
            ScanClass::Bounded(_)
            | ScanClass::AllExpr
            | ScanClass::NegatedBounded { streamable: true }
            | ScanClass::UnboundedStream,
        )
        | (
            ScanClass::Bounded(_),
            ScanClass::AllExpr
            | ScanClass::NegatedBounded { streamable: true }
            | ScanClass::UnboundedStream,
        ) => ScanClass::UnboundedStream,
        _ => ScanClass::Forbidden,
    }
}

fn combine_union(lhs: ScanClass, rhs: ScanClass) -> ScanClass {
    match (lhs, rhs) {
        (ScanClass::Bounded(a), ScanClass::Bounded(b)) => ScanClass::Bounded(BoundedInfo {
            has_non_root_stop: a.has_non_root_stop || b.has_non_root_stop,
            has_definite_non_root_beating_root: a.has_definite_non_root_beating_root
                || b.has_definite_non_root_beating_root,
            is_full_ancestors: a.is_full_ancestors && b.is_full_ancestors,
            is_shallow_full_ancestors: a.is_shallow_full_ancestors && b.is_shallow_full_ancestors,
            is_negated_full_ancestors: false,
            can_subtract_from_stream: a.can_subtract_from_stream && b.can_subtract_from_stream,
            visible_heads_depth: a.visible_heads_depth.max(b.visible_heads_depth),
            has_root_anchor: a.has_root_anchor || b.has_root_anchor,
            ancestor_depth: a.ancestor_depth.max(b.ancestor_depth),
            min_gen: a.min_gen.union(b.min_gen),
        }),
        (ScanClass::FilterOnly { shallow: s1 }, ScanClass::FilterOnly { shallow: s2 }) => {
            ScanClass::FilterOnly { shallow: s1 && s2 }
        }
        (ScanClass::Bounded(b), ScanClass::FilterOnly { shallow })
        | (ScanClass::FilterOnly { shallow }, ScanClass::Bounded(b)) => ScanClass::FilterOnly {
            shallow: shallow && b.can_subtract_from_stream,
        },
        (
            ScanClass::AllExpr
            | ScanClass::NegatedBounded { streamable: true }
            | ScanClass::UnboundedStream,
            ScanClass::Bounded(_)
            | ScanClass::AllExpr
            | ScanClass::NegatedBounded { streamable: true }
            | ScanClass::UnboundedStream,
        )
        | (
            ScanClass::Bounded(_),
            ScanClass::AllExpr
            | ScanClass::NegatedBounded { streamable: true }
            | ScanClass::UnboundedStream,
        ) => ScanClass::UnboundedStream,
        _ => ScanClass::Forbidden,
    }
}

fn combine_intersection(lhs: ScanClass, rhs: ScanClass, post_optimize: bool) -> ScanClass {
    match (lhs, rhs) {
        (ScanClass::Forbidden, _) | (_, ScanClass::Forbidden) => ScanClass::Forbidden,
        (ScanClass::Bounded(a), ScanClass::Bounded(b)) => ScanClass::Bounded(BoundedInfo {
            has_non_root_stop: false,
            has_definite_non_root_beating_root: false,
            is_full_ancestors: false,
            is_shallow_full_ancestors: false,
            is_negated_full_ancestors: false,
            can_subtract_from_stream: a.can_subtract_from_stream && b.can_subtract_from_stream,
            visible_heads_depth: a
                .visible_heads_depth
                .and_then(|da| b.visible_heads_depth.map(|db| da.max(db))),
            has_root_anchor: a.has_root_anchor && b.has_root_anchor,
            ancestor_depth: a.ancestor_depth.min(b.ancestor_depth),
            min_gen: a.min_gen.intersection(b.min_gen),
        }),
        (ScanClass::Bounded(a), ScanClass::AllExpr)
        | (ScanClass::AllExpr, ScanClass::Bounded(a)) => ScanClass::Bounded(BoundedInfo {
            is_full_ancestors: false,
            is_shallow_full_ancestors: false,
            is_negated_full_ancestors: false,
            ..a
        }),
        (ScanClass::Bounded(a), ScanClass::FilterOnly { shallow })
        | (ScanClass::FilterOnly { shallow }, ScanClass::Bounded(a)) => {
            ScanClass::Bounded(BoundedInfo {
                has_non_root_stop: false,
                has_definite_non_root_beating_root: false,
                is_full_ancestors: false,
                is_shallow_full_ancestors: false,
                is_negated_full_ancestors: false,
                can_subtract_from_stream: a.can_subtract_from_stream && shallow,
                ..a
            })
        }
        (ScanClass::Bounded(a), ScanClass::NegatedBounded { streamable })
        | (ScanClass::NegatedBounded { streamable }, ScanClass::Bounded(a)) => {
            ScanClass::Bounded(BoundedInfo {
                has_non_root_stop: false,
                has_definite_non_root_beating_root: false,
                is_full_ancestors: false,
                is_shallow_full_ancestors: false,
                is_negated_full_ancestors: false,
                can_subtract_from_stream: a.can_subtract_from_stream && streamable,
                ..a
            })
        }
        (ScanClass::Bounded(b), ScanClass::UnboundedStream)
        | (ScanClass::UnboundedStream, ScanClass::Bounded(b)) => {
            if !post_optimize && b.is_negated_full_ancestors {
                ScanClass::UnboundedStream
            } else {
                ScanClass::Forbidden
            }
        }
        (ScanClass::FilterOnly { shallow: s1 }, ScanClass::FilterOnly { shallow: s2 }) => {
            ScanClass::FilterOnly { shallow: s1 && s2 }
        }
        (ScanClass::AllExpr, ScanClass::AllExpr) => ScanClass::AllExpr,
        (ScanClass::AllExpr, ScanClass::NegatedBounded { streamable: true })
        | (ScanClass::NegatedBounded { streamable: true }, ScanClass::AllExpr) => {
            ScanClass::NegatedBounded { streamable: true }
        }
        (
            ScanClass::AllExpr | ScanClass::NegatedBounded { streamable: true },
            ScanClass::UnboundedStream,
        )
        | (
            ScanClass::UnboundedStream,
            ScanClass::AllExpr | ScanClass::NegatedBounded { streamable: true },
        )
        | (
            ScanClass::NegatedBounded { streamable: true },
            ScanClass::NegatedBounded { streamable: true },
        ) => ScanClass::UnboundedStream,
        // Intersecting two arbitrary unbounded streams (for example `coalesce(root(), all()) &
        // visible()` or `at_operation(<root_op>, all()) & visible()`) is not eliminated by
        // `jj_lib::revset::optimize` and can force `SetCombinator::Intersection` to drain the
        // higher-generation stream all the way to generation 0 even under `-n k`.
        (ScanClass::UnboundedStream, ScanClass::UnboundedStream) => ScanClass::Forbidden,
        (
            ScanClass::AllExpr | ScanClass::NegatedBounded { .. } | ScanClass::UnboundedStream,
            ScanClass::FilterOnly { .. } | ScanClass::NegatedBounded { streamable: false },
        )
        | (
            ScanClass::FilterOnly { .. } | ScanClass::NegatedBounded { streamable: false },
            ScanClass::AllExpr | ScanClass::NegatedBounded { .. } | ScanClass::UnboundedStream,
        ) => ScanClass::Forbidden,
    }
}

fn combine_difference(lhs: ScanClass, rhs: ScanClass, post_optimize: bool) -> ScanClass {
    match (lhs, rhs) {
        (ScanClass::Forbidden, _) | (_, ScanClass::Forbidden) => ScanClass::Forbidden,
        (ScanClass::Bounded(_), ScanClass::AllExpr) => ScanClass::Bounded(BoundedInfo::EMPTY),
        (ScanClass::Bounded(a), ScanClass::Bounded(b)) => ScanClass::Bounded(BoundedInfo {
            has_non_root_stop: false,
            has_definite_non_root_beating_root: false,
            is_full_ancestors: false,
            is_shallow_full_ancestors: false,
            is_negated_full_ancestors: false,
            can_subtract_from_stream: a.can_subtract_from_stream && b.can_subtract_from_stream,
            ..a
        }),
        (ScanClass::Bounded(a), ScanClass::FilterOnly { shallow }) => {
            ScanClass::Bounded(BoundedInfo {
                has_non_root_stop: false,
                has_definite_non_root_beating_root: false,
                is_full_ancestors: false,
                is_shallow_full_ancestors: false,
                is_negated_full_ancestors: false,
                can_subtract_from_stream: a.can_subtract_from_stream && shallow,
                ..a
            })
        }
        (ScanClass::Bounded(a), ScanClass::NegatedBounded { streamable }) => {
            ScanClass::Bounded(BoundedInfo {
                has_non_root_stop: false,
                has_definite_non_root_beating_root: false,
                is_full_ancestors: false,
                is_shallow_full_ancestors: false,
                is_negated_full_ancestors: false,
                can_subtract_from_stream: a.can_subtract_from_stream && streamable,
                ..a
            })
        }
        (ScanClass::Bounded(_), ScanClass::UnboundedStream) => ScanClass::Forbidden,
        (ScanClass::FilterOnly { shallow: s1 }, ScanClass::FilterOnly { shallow: s2 }) => {
            ScanClass::FilterOnly { shallow: s1 && s2 }
        }
        (
            ScanClass::AllExpr
            | ScanClass::NegatedBounded { streamable: true }
            | ScanClass::UnboundedStream,
            ScanClass::Bounded(b),
        ) => {
            if b.can_subtract_from_stream
                || (!post_optimize
                    && b.visible_heads_depth.is_none()
                    && (b.is_shallow_full_ancestors
                        || (b.is_full_ancestors && b.has_non_root_stop)))
            {
                ScanClass::UnboundedStream
            } else {
                ScanClass::Forbidden
            }
        }
        (
            ScanClass::AllExpr | ScanClass::NegatedBounded { .. } | ScanClass::UnboundedStream,
            ScanClass::Bounded(_)
            | ScanClass::AllExpr
            | ScanClass::NegatedBounded { .. }
            | ScanClass::UnboundedStream
            | ScanClass::FilterOnly { .. },
        )
        | (
            ScanClass::FilterOnly { .. },
            ScanClass::Bounded(_)
            | ScanClass::AllExpr
            | ScanClass::NegatedBounded { .. }
            | ScanClass::UnboundedStream,
        ) => ScanClass::Forbidden,
    }
}

fn finalize_scan_class(class: ScanClass, policy: RevsetScanPolicy) -> Result<(), tonic::Status> {
    match class {
        ScanClass::Bounded(_) => Ok(()),
        ScanClass::AllExpr
        | ScanClass::NegatedBounded { streamable: true }
        | ScanClass::UnboundedStream
            if policy.allow_streaming_unbounded =>
        {
            Ok(())
        }
        ScanClass::AllExpr
        | ScanClass::NegatedBounded { .. }
        | ScanClass::UnboundedStream
        | ScanClass::FilterOnly { .. }
        | ScanClass::Forbidden => Err(tonic::Status::resource_exhausted(UNBOUNDED_SCAN_POLICY_ERR)),
    }
}

/// Iteratively validates that `root` obeys `policy` BEFORE `resolve_user_expression` /
/// `resolve_visibility` rewrites `All` / `NotIn` into `::visible_heads()`. Memoizes by node
/// pointer so shared `Arc` subtrees (such as nested `connected(...)`) evaluate in O(|V|).
pub(crate) fn validate_user_revset_bounded(
    root: &UserRevsetExpression,
    policy: RevsetScanPolicy,
) -> Result<(), tonic::Status> {
    if !policy.reject_unbounded_scans {
        return Ok(());
    }

    enum Work<'a> {
        Visit(&'a UserRevsetExpression),
        Combine(&'a UserRevsetExpression),
    }

    let mut work: Vec<Work<'_>> = vec![Work::Visit(root)];
    let mut results: Vec<ScanClass> = Vec::new();
    let mut memo: HashMap<*const UserRevsetExpression, ScanClass> = HashMap::new();

    while let Some(item) = work.pop() {
        match item {
            Work::Visit(expr) => {
                let key = std::ptr::from_ref(expr);
                if let Some(&cached) = memo.get(&key) {
                    results.push(cached);
                    continue;
                }
                match expr {
                    UserRevsetExpression::None => {
                        let class = ScanClass::Bounded(BoundedInfo::EMPTY);
                        memo.insert(key, class);
                        results.push(class);
                    }
                    UserRevsetExpression::Root => {
                        let class = ScanClass::Bounded(BoundedInfo::ROOT);
                        memo.insert(key, class);
                        results.push(class);
                    }
                    UserRevsetExpression::All => {
                        memo.insert(key, ScanClass::AllExpr);
                        results.push(ScanClass::AllExpr);
                    }
                    UserRevsetExpression::VisibleHeads
                    | UserRevsetExpression::VisibleHeadsOrReferenced => {
                        let class = ScanClass::Bounded(BoundedInfo::VISIBLE_HEADS);
                        memo.insert(key, class);
                        results.push(class);
                    }
                    UserRevsetExpression::Commits(ids) => {
                        let class = ScanClass::Bounded(bounded_info_for_commits(ids, None, true));
                        memo.insert(key, class);
                        results.push(class);
                    }
                    UserRevsetExpression::CommitRef(commit_ref) => {
                        let (
                            has_non_root_stop,
                            has_definite_non_root_beating_root,
                            has_root_anchor,
                        ) = match commit_ref {
                            RevsetCommitRef::CommitId(prefix) => {
                                let root_commit_id =
                                    CommitId::from_bytes(&jj_server_common::ROOT_COMMIT_ID_BYTES);
                                let could_match_root = prefix.matches(&root_commit_id);
                                (!could_match_root, false, could_match_root)
                            }
                            RevsetCommitRef::ChangeId(prefix) => {
                                let root_change_id =
                                    ChangeId::from_bytes(&jj_server_common::ROOT_CHANGE_ID_BYTES);
                                let could_match_root = prefix.matches(&root_change_id);
                                (!could_match_root, false, could_match_root)
                            }
                            RevsetCommitRef::Symbol(sym) => {
                                if symbol_matches_root_id(sym) {
                                    (false, false, true)
                                } else {
                                    (true, true, false)
                                }
                            }
                            RevsetCommitRef::WorkingCopy(_) | RevsetCommitRef::RemoteSymbol(_) => {
                                (true, true, false)
                            }
                            RevsetCommitRef::WorkingCopies
                            | RevsetCommitRef::Bookmarks(_)
                            | RevsetCommitRef::RemoteBookmarks { .. }
                            | RevsetCommitRef::Tags(_)
                            | RevsetCommitRef::RemoteTags { .. } => (true, false, false),
                        };
                        let class = ScanClass::Bounded(BoundedInfo {
                            has_non_root_stop,
                            has_definite_non_root_beating_root,
                            is_full_ancestors: false,
                            is_shallow_full_ancestors: false,
                            is_negated_full_ancestors: false,
                            can_subtract_from_stream: true,
                            visible_heads_depth: None,
                            has_root_anchor,
                            ancestor_depth: 0,
                            min_gen: MinGen::Unknown,
                        });
                        memo.insert(key, class);
                        results.push(class);
                    }
                    UserRevsetExpression::Filter(_) | UserRevsetExpression::Divergent => {
                        let class = ScanClass::FilterOnly { shallow: true };
                        memo.insert(key, class);
                        results.push(class);
                    }
                    UserRevsetExpression::Forks => {
                        memo.insert(key, ScanClass::Forbidden);
                        results.push(ScanClass::Forbidden);
                    }
                    UserRevsetExpression::Ancestors { heads: inner, .. }
                    | UserRevsetExpression::Descendants { roots: inner, .. }
                    | UserRevsetExpression::Heads(inner)
                    | UserRevsetExpression::Roots(inner)
                    | UserRevsetExpression::ForkPoint(inner)
                    | UserRevsetExpression::MergePoint(inner)
                    | UserRevsetExpression::Bisect(inner)
                    | UserRevsetExpression::HasSize {
                        candidates: inner, ..
                    }
                    | UserRevsetExpression::Latest {
                        candidates: inner, ..
                    }
                    | UserRevsetExpression::AsFilter(inner)
                    | UserRevsetExpression::AtOperation {
                        candidates: inner, ..
                    }
                    | UserRevsetExpression::WithinReference {
                        candidates: inner, ..
                    }
                    | UserRevsetExpression::WithinVisibility {
                        candidates: inner, ..
                    }
                    | UserRevsetExpression::Present(inner)
                    | UserRevsetExpression::NotIn(inner) => {
                        work.push(Work::Combine(expr));
                        work.push(Work::Visit(inner));
                    }
                    UserRevsetExpression::Range { roots, heads, .. }
                    | UserRevsetExpression::DagRange { roots, heads } => {
                        work.push(Work::Combine(expr));
                        work.push(Work::Visit(heads));
                        work.push(Work::Visit(roots));
                    }
                    UserRevsetExpression::Reachable { sources, domain } => {
                        work.push(Work::Combine(expr));
                        work.push(Work::Visit(domain));
                        work.push(Work::Visit(sources));
                    }
                    UserRevsetExpression::HeadsRange {
                        roots,
                        heads,
                        filter,
                        ..
                    } => {
                        work.push(Work::Combine(expr));
                        work.push(Work::Visit(filter));
                        work.push(Work::Visit(heads));
                        work.push(Work::Visit(roots));
                    }
                    UserRevsetExpression::Coalesce(lhs, rhs)
                    | UserRevsetExpression::Union(lhs, rhs)
                    | UserRevsetExpression::Intersection(lhs, rhs)
                    | UserRevsetExpression::Difference(lhs, rhs) => {
                        work.push(Work::Combine(expr));
                        work.push(Work::Visit(rhs));
                        work.push(Work::Visit(lhs));
                    }
                }
            }
            Work::Combine(expr) => {
                let class = match expr {
                    UserRevsetExpression::Present(_) => {
                        combine_present(results.pop().unwrap_or(ScanClass::Forbidden))
                    }
                    UserRevsetExpression::AtOperation { .. }
                    | UserRevsetExpression::WithinReference { .. }
                    | UserRevsetExpression::WithinVisibility { .. } => {
                        combine_scope(results.pop().unwrap_or(ScanClass::Forbidden))
                    }
                    UserRevsetExpression::AsFilter(_) => {
                        combine_as_filter(results.pop().unwrap_or(ScanClass::Forbidden))
                    }
                    UserRevsetExpression::NotIn(_) => {
                        combine_not_in(results.pop().unwrap_or(ScanClass::Forbidden), false)
                    }
                    UserRevsetExpression::Ancestors {
                        generation,
                        parents_range,
                        ..
                    } => combine_ancestors(
                        results.pop().unwrap_or(ScanClass::Forbidden),
                        generation,
                        parents_range,
                        false,
                    ),
                    UserRevsetExpression::Descendants { generation, .. } => combine_descendants(
                        results.pop().unwrap_or(ScanClass::Forbidden),
                        generation,
                    ),
                    UserRevsetExpression::MergePoint(_) => {
                        combine_merge_point(results.pop().unwrap_or(ScanClass::Forbidden))
                    }
                    UserRevsetExpression::Heads(_) => {
                        combine_heads(results.pop().unwrap_or(ScanClass::Forbidden))
                    }
                    UserRevsetExpression::Latest { count, .. } => combine_latest(
                        results.pop().unwrap_or(ScanClass::Forbidden),
                        *count,
                        is_builtin_trunk_expr(expr),
                        true,
                    ),
                    UserRevsetExpression::HasSize { count, .. } => {
                        combine_has_size(results.pop().unwrap_or(ScanClass::Forbidden), *count)
                    }
                    UserRevsetExpression::Roots(_) => {
                        combine_roots(results.pop().unwrap_or(ScanClass::Forbidden))
                    }
                    UserRevsetExpression::Bisect(_) => {
                        combine_bisect(results.pop().unwrap_or(ScanClass::Forbidden))
                    }
                    UserRevsetExpression::ForkPoint(_) => {
                        combine_fork_point(results.pop().unwrap_or(ScanClass::Forbidden))
                    }
                    UserRevsetExpression::Range { generation, .. } => {
                        let heads = results.pop().unwrap_or(ScanClass::Forbidden);
                        let roots = results.pop().unwrap_or(ScanClass::Forbidden);
                        combine_range(roots, heads, generation, false)
                    }
                    UserRevsetExpression::DagRange { .. } => {
                        let heads = results.pop().unwrap_or(ScanClass::Forbidden);
                        let roots = results.pop().unwrap_or(ScanClass::Forbidden);
                        combine_dag_range(roots, heads)
                    }
                    UserRevsetExpression::HeadsRange { .. } => {
                        let filter = results.pop().unwrap_or(ScanClass::Forbidden);
                        let heads = results.pop().unwrap_or(ScanClass::Forbidden);
                        let roots = results.pop().unwrap_or(ScanClass::Forbidden);
                        combine_heads_range(roots, heads, filter)
                    }
                    UserRevsetExpression::Reachable { .. } => {
                        let domain = results.pop().unwrap_or(ScanClass::Forbidden);
                        let sources = results.pop().unwrap_or(ScanClass::Forbidden);
                        combine_reachable(sources, domain)
                    }
                    UserRevsetExpression::Coalesce(_, _) => {
                        let rhs = results.pop().unwrap_or(ScanClass::Forbidden);
                        let lhs = results.pop().unwrap_or(ScanClass::Forbidden);
                        combine_coalesce(lhs, rhs)
                    }
                    UserRevsetExpression::Union(_, _) => {
                        let rhs = results.pop().unwrap_or(ScanClass::Forbidden);
                        let lhs = results.pop().unwrap_or(ScanClass::Forbidden);
                        combine_union(lhs, rhs)
                    }
                    UserRevsetExpression::Intersection(_, _) => {
                        let rhs = results.pop().unwrap_or(ScanClass::Forbidden);
                        let lhs = results.pop().unwrap_or(ScanClass::Forbidden);
                        combine_intersection(lhs, rhs, false)
                    }
                    UserRevsetExpression::Difference(_, _) => {
                        let rhs = results.pop().unwrap_or(ScanClass::Forbidden);
                        let lhs = results.pop().unwrap_or(ScanClass::Forbidden);
                        combine_difference(lhs, rhs, false)
                    }
                    _ => unreachable!("leaf expressions do not push Work::Combine"),
                };
                memo.insert(std::ptr::from_ref(expr), class);
                results.push(class);
            }
        }
    }

    finalize_scan_class(results.pop().unwrap_or(ScanClass::Forbidden), policy)
}

/// Walks `(user_root, resolved_root)` in lockstep right after `resolve_user_expression` (before
/// `revset::optimize`) and records the exact pointer of every resolved `Latest` node in outer
/// scope (`scope_id == 0`) whose corresponding pre-resolution node matches
/// [`is_builtin_trunk_expr`]. Stops at `AtOperation` / `WithinVisibility` boundaries so historical
/// visibility scopes never inherit the outer-repo `trunk()` fallback exemption.
fn collect_builtin_trunk_nodes(
    user_root: &UserRevsetExpression,
    resolved_root: &ResolvedRevsetExpression,
) -> HashSet<*const ResolvedRevsetExpression> {
    let mut trunk_nodes = HashSet::new();
    let mut stack = vec![(user_root, resolved_root)];
    let mut seen: HashSet<(*const UserRevsetExpression, *const ResolvedRevsetExpression)> =
        HashSet::new();
    while let Some((user, resolved)) = stack.pop() {
        if !seen.insert((std::ptr::from_ref(user), std::ptr::from_ref(resolved))) {
            continue;
        }
        match (user, resolved) {
            (
                UserRevsetExpression::Present(u_inner),
                ResolvedRevsetExpression::Present(r_inner),
            ) => {
                stack.push((u_inner.as_ref(), r_inner.as_ref()));
            }
            // `ExpressionSymbolResolver` unwraps `Present(u)` on success and collapses missing-ref
            // errors to `None`.
            (UserRevsetExpression::Present(u_inner), r) => {
                if !matches!(r, ResolvedRevsetExpression::None) {
                    stack.push((u_inner.as_ref(), r));
                }
            }
            // Do not recurse into historical visibility scopes: `trunk()` inside `at_operation()`
            // may lack remote bookmarks at that operation even when the outer repo has one, so it
            // must not inherit the outer-repo `TRUNK_FALLBACK` exemption.
            (
                UserRevsetExpression::AtOperation { .. },
                ResolvedRevsetExpression::WithinVisibility { .. },
            )
            | (
                UserRevsetExpression::WithinVisibility { .. },
                ResolvedRevsetExpression::WithinVisibility { .. },
            ) => {}
            (
                UserRevsetExpression::Latest {
                    candidates: u_inner,
                    ..
                },
                ResolvedRevsetExpression::Latest {
                    candidates: r_inner,
                    ..
                },
            ) => {
                if is_builtin_trunk_expr(user) {
                    trunk_nodes.insert(std::ptr::from_ref(resolved));
                } else {
                    stack.push((u_inner.as_ref(), r_inner.as_ref()));
                }
            }
            (
                UserRevsetExpression::Ancestors { heads: u, .. },
                ResolvedRevsetExpression::Ancestors { heads: r, .. },
            )
            | (
                UserRevsetExpression::Descendants { roots: u, .. },
                ResolvedRevsetExpression::Descendants { roots: r, .. },
            )
            | (UserRevsetExpression::Heads(u), ResolvedRevsetExpression::Heads(r))
            | (UserRevsetExpression::Roots(u), ResolvedRevsetExpression::Roots(r))
            | (UserRevsetExpression::ForkPoint(u), ResolvedRevsetExpression::ForkPoint(r))
            | (UserRevsetExpression::MergePoint(u), ResolvedRevsetExpression::MergePoint(r))
            | (UserRevsetExpression::Bisect(u), ResolvedRevsetExpression::Bisect(r))
            | (
                UserRevsetExpression::HasSize { candidates: u, .. },
                ResolvedRevsetExpression::HasSize { candidates: r, .. },
            )
            | (UserRevsetExpression::AsFilter(u), ResolvedRevsetExpression::AsFilter(r))
            | (
                UserRevsetExpression::WithinReference { candidates: u, .. },
                ResolvedRevsetExpression::WithinReference { candidates: r, .. },
            )
            | (UserRevsetExpression::NotIn(u), ResolvedRevsetExpression::NotIn(r)) => {
                stack.push((u.as_ref(), r.as_ref()));
            }
            (
                UserRevsetExpression::Range {
                    roots: ur,
                    heads: uh,
                    ..
                },
                ResolvedRevsetExpression::Range {
                    roots: rr,
                    heads: rh,
                    ..
                },
            )
            | (
                UserRevsetExpression::DagRange {
                    roots: ur,
                    heads: uh,
                },
                ResolvedRevsetExpression::DagRange {
                    roots: rr,
                    heads: rh,
                },
            ) => {
                stack.push((ur.as_ref(), rr.as_ref()));
                stack.push((uh.as_ref(), rh.as_ref()));
            }
            (
                UserRevsetExpression::Reachable {
                    sources: us,
                    domain: ud,
                },
                ResolvedRevsetExpression::Reachable {
                    sources: rs,
                    domain: rd,
                },
            ) => {
                stack.push((us.as_ref(), rs.as_ref()));
                stack.push((ud.as_ref(), rd.as_ref()));
            }
            (
                UserRevsetExpression::HeadsRange {
                    roots: ur,
                    heads: uh,
                    filter: uf,
                    ..
                },
                ResolvedRevsetExpression::HeadsRange {
                    roots: rr,
                    heads: rh,
                    filter: rf,
                    ..
                },
            ) => {
                stack.push((ur.as_ref(), rr.as_ref()));
                stack.push((uh.as_ref(), rh.as_ref()));
                stack.push((uf.as_ref(), rf.as_ref()));
            }
            (
                UserRevsetExpression::Coalesce(u1, u2),
                ResolvedRevsetExpression::Coalesce(r1, r2),
            )
            | (UserRevsetExpression::Union(u1, u2), ResolvedRevsetExpression::Union(r1, r2))
            | (
                UserRevsetExpression::Intersection(u1, u2),
                ResolvedRevsetExpression::Intersection(r1, r2),
            )
            | (
                UserRevsetExpression::Difference(u1, u2),
                ResolvedRevsetExpression::Difference(r1, r2),
            ) => {
                stack.push((u1.as_ref(), r1.as_ref()));
                stack.push((u2.as_ref(), r2.as_ref()));
            }
            _ => {}
        }
    }
    trunk_nodes
}

fn simplify_trunk_candidates(
    candidates: &Arc<ResolvedRevsetExpression>,
) -> Arc<ResolvedRevsetExpression> {
    let mut stack = vec![candidates];
    let mut arms: Vec<Arc<ResolvedRevsetExpression>> = Vec::new();
    while let Some(node) = stack.pop() {
        match node.as_ref() {
            ResolvedRevsetExpression::Union(lhs, rhs) => {
                stack.push(rhs);
                stack.push(lhs);
            }
            ResolvedRevsetExpression::None => {}
            ResolvedRevsetExpression::Commits(ids) if ids.is_empty() => {}
            _ => arms.push(Arc::clone(node)),
        }
    }
    let mut iter = arms.into_iter();
    let Some(first) = iter.next() else {
        return ResolvedRevsetExpression::none();
    };
    iter.fold(first, |acc, next| acc.union(&next))
}

/// Pre-simplifies outer-scope built-in `trunk()` `Latest` nodes (dropping empty `Commits([])` and
/// `None` union arms, matching `jj_lib::revset::fold_redundant_expression`) so their exact `Arc`
/// pointers survive `jj_lib::revset::optimize` untouched. Returns the rewritten expression, the
/// surviving `trunk()` pointer set, and `Arc` guards keeping those pointers pinned against
/// allocator address reuse if `optimize` eliminates a `trunk()` branch (for example
/// `trunk() & none()`). Stops at `WithinVisibility` boundaries so historical visibility scopes are
/// never modified or exempted.
fn simplify_builtin_trunk_nodes(
    root: &Arc<ResolvedRevsetExpression>,
    trunk_nodes: &HashSet<*const ResolvedRevsetExpression>,
) -> (
    Arc<ResolvedRevsetExpression>,
    HashSet<*const ResolvedRevsetExpression>,
    Vec<Arc<ResolvedRevsetExpression>>,
) {
    if trunk_nodes.is_empty() {
        return (Arc::clone(root), HashSet::new(), Vec::new());
    }

    enum Work<'a> {
        Visit(&'a Arc<ResolvedRevsetExpression>),
        Rebuild(&'a Arc<ResolvedRevsetExpression>),
    }

    let mut work = vec![Work::Visit(root)];
    let mut results: Vec<Arc<ResolvedRevsetExpression>> = Vec::new();
    let mut memo: HashMap<*const ResolvedRevsetExpression, Arc<ResolvedRevsetExpression>> =
        HashMap::new();
    let mut new_trunk_nodes: HashSet<*const ResolvedRevsetExpression> = HashSet::new();
    let mut guards: Vec<Arc<ResolvedRevsetExpression>> = Vec::new();

    while let Some(item) = work.pop() {
        match item {
            Work::Visit(expr) => {
                let key = std::ptr::from_ref(expr.as_ref());
                if let Some(cached) = memo.get(&key) {
                    results.push(Arc::clone(cached));
                    continue;
                }
                if trunk_nodes.contains(&key)
                    && let ResolvedRevsetExpression::Latest {
                        candidates,
                        count: 1,
                    } = expr.as_ref()
                {
                    let simplified = Arc::new(ResolvedRevsetExpression::Latest {
                        candidates: simplify_trunk_candidates(candidates),
                        count: 1,
                    });
                    new_trunk_nodes.insert(std::ptr::from_ref(simplified.as_ref()));
                    guards.push(Arc::clone(&simplified));
                    memo.insert(key, Arc::clone(&simplified));
                    results.push(simplified);
                    continue;
                }
                match expr.as_ref() {
                    ResolvedRevsetExpression::None
                    | ResolvedRevsetExpression::All
                    | ResolvedRevsetExpression::VisibleHeads
                    | ResolvedRevsetExpression::VisibleHeadsOrReferenced
                    | ResolvedRevsetExpression::Root
                    | ResolvedRevsetExpression::Commits(_)
                    | ResolvedRevsetExpression::Filter(_)
                    | ResolvedRevsetExpression::Divergent
                    | ResolvedRevsetExpression::Forks
                    | ResolvedRevsetExpression::WithinVisibility { .. } => {
                        let cloned = Arc::clone(expr);
                        memo.insert(key, Arc::clone(&cloned));
                        results.push(cloned);
                    }
                    ResolvedRevsetExpression::CommitRef(infallible) => match *infallible {},
                    ResolvedRevsetExpression::AtOperation { operation, .. } => match *operation {},
                    ResolvedRevsetExpression::Ancestors { heads: inner, .. }
                    | ResolvedRevsetExpression::Descendants { roots: inner, .. }
                    | ResolvedRevsetExpression::Heads(inner)
                    | ResolvedRevsetExpression::Roots(inner)
                    | ResolvedRevsetExpression::ForkPoint(inner)
                    | ResolvedRevsetExpression::MergePoint(inner)
                    | ResolvedRevsetExpression::Bisect(inner)
                    | ResolvedRevsetExpression::HasSize {
                        candidates: inner, ..
                    }
                    | ResolvedRevsetExpression::Latest {
                        candidates: inner, ..
                    }
                    | ResolvedRevsetExpression::AsFilter(inner)
                    | ResolvedRevsetExpression::WithinReference {
                        candidates: inner, ..
                    }
                    | ResolvedRevsetExpression::Present(inner)
                    | ResolvedRevsetExpression::NotIn(inner) => {
                        work.push(Work::Rebuild(expr));
                        work.push(Work::Visit(inner));
                    }
                    ResolvedRevsetExpression::Range { roots, heads, .. }
                    | ResolvedRevsetExpression::DagRange { roots, heads } => {
                        work.push(Work::Rebuild(expr));
                        work.push(Work::Visit(heads));
                        work.push(Work::Visit(roots));
                    }
                    ResolvedRevsetExpression::Reachable { sources, domain } => {
                        work.push(Work::Rebuild(expr));
                        work.push(Work::Visit(domain));
                        work.push(Work::Visit(sources));
                    }
                    ResolvedRevsetExpression::HeadsRange {
                        roots,
                        heads,
                        filter,
                        ..
                    } => {
                        work.push(Work::Rebuild(expr));
                        work.push(Work::Visit(filter));
                        work.push(Work::Visit(heads));
                        work.push(Work::Visit(roots));
                    }
                    ResolvedRevsetExpression::Coalesce(lhs, rhs)
                    | ResolvedRevsetExpression::Union(lhs, rhs)
                    | ResolvedRevsetExpression::Intersection(lhs, rhs)
                    | ResolvedRevsetExpression::Difference(lhs, rhs) => {
                        work.push(Work::Rebuild(expr));
                        work.push(Work::Visit(rhs));
                        work.push(Work::Visit(lhs));
                    }
                }
            }
            Work::Rebuild(expr) => {
                let rebuilt = match expr.as_ref() {
                    ResolvedRevsetExpression::Ancestors {
                        heads,
                        generation,
                        parents_range,
                    } => {
                        let new_heads = results.pop().unwrap_or_else(|| Arc::clone(heads));
                        if Arc::ptr_eq(&new_heads, heads) {
                            Arc::clone(expr)
                        } else {
                            Arc::new(ResolvedRevsetExpression::Ancestors {
                                heads: new_heads,
                                generation: generation.clone(),
                                parents_range: parents_range.clone(),
                            })
                        }
                    }
                    ResolvedRevsetExpression::Descendants { roots, generation } => {
                        let new_roots = results.pop().unwrap_or_else(|| Arc::clone(roots));
                        if Arc::ptr_eq(&new_roots, roots) {
                            Arc::clone(expr)
                        } else {
                            Arc::new(ResolvedRevsetExpression::Descendants {
                                roots: new_roots,
                                generation: generation.clone(),
                            })
                        }
                    }
                    ResolvedRevsetExpression::Heads(inner) => {
                        let new_inner = results.pop().unwrap_or_else(|| Arc::clone(inner));
                        if Arc::ptr_eq(&new_inner, inner) {
                            Arc::clone(expr)
                        } else {
                            Arc::new(ResolvedRevsetExpression::Heads(new_inner))
                        }
                    }
                    ResolvedRevsetExpression::Roots(inner) => {
                        let new_inner = results.pop().unwrap_or_else(|| Arc::clone(inner));
                        if Arc::ptr_eq(&new_inner, inner) {
                            Arc::clone(expr)
                        } else {
                            Arc::new(ResolvedRevsetExpression::Roots(new_inner))
                        }
                    }
                    ResolvedRevsetExpression::ForkPoint(inner) => {
                        let new_inner = results.pop().unwrap_or_else(|| Arc::clone(inner));
                        if Arc::ptr_eq(&new_inner, inner) {
                            Arc::clone(expr)
                        } else {
                            Arc::new(ResolvedRevsetExpression::ForkPoint(new_inner))
                        }
                    }
                    ResolvedRevsetExpression::MergePoint(inner) => {
                        let new_inner = results.pop().unwrap_or_else(|| Arc::clone(inner));
                        if Arc::ptr_eq(&new_inner, inner) {
                            Arc::clone(expr)
                        } else {
                            Arc::new(ResolvedRevsetExpression::MergePoint(new_inner))
                        }
                    }
                    ResolvedRevsetExpression::Bisect(inner) => {
                        let new_inner = results.pop().unwrap_or_else(|| Arc::clone(inner));
                        if Arc::ptr_eq(&new_inner, inner) {
                            Arc::clone(expr)
                        } else {
                            Arc::new(ResolvedRevsetExpression::Bisect(new_inner))
                        }
                    }
                    ResolvedRevsetExpression::HasSize { candidates, count } => {
                        let new_candidates =
                            results.pop().unwrap_or_else(|| Arc::clone(candidates));
                        if Arc::ptr_eq(&new_candidates, candidates) {
                            Arc::clone(expr)
                        } else {
                            Arc::new(ResolvedRevsetExpression::HasSize {
                                candidates: new_candidates,
                                count: *count,
                            })
                        }
                    }
                    ResolvedRevsetExpression::Latest { candidates, count } => {
                        let new_candidates =
                            results.pop().unwrap_or_else(|| Arc::clone(candidates));
                        if Arc::ptr_eq(&new_candidates, candidates) {
                            Arc::clone(expr)
                        } else {
                            Arc::new(ResolvedRevsetExpression::Latest {
                                candidates: new_candidates,
                                count: *count,
                            })
                        }
                    }
                    ResolvedRevsetExpression::AsFilter(inner) => {
                        let new_inner = results.pop().unwrap_or_else(|| Arc::clone(inner));
                        if Arc::ptr_eq(&new_inner, inner) {
                            Arc::clone(expr)
                        } else {
                            Arc::new(ResolvedRevsetExpression::AsFilter(new_inner))
                        }
                    }
                    ResolvedRevsetExpression::WithinReference {
                        candidates,
                        commits,
                    } => {
                        let new_candidates =
                            results.pop().unwrap_or_else(|| Arc::clone(candidates));
                        if Arc::ptr_eq(&new_candidates, candidates) {
                            Arc::clone(expr)
                        } else {
                            Arc::new(ResolvedRevsetExpression::WithinReference {
                                candidates: new_candidates,
                                commits: commits.clone(),
                            })
                        }
                    }
                    ResolvedRevsetExpression::Present(inner) => {
                        let new_inner = results.pop().unwrap_or_else(|| Arc::clone(inner));
                        if Arc::ptr_eq(&new_inner, inner) {
                            Arc::clone(expr)
                        } else {
                            Arc::new(ResolvedRevsetExpression::Present(new_inner))
                        }
                    }
                    ResolvedRevsetExpression::NotIn(inner) => {
                        let new_inner = results.pop().unwrap_or_else(|| Arc::clone(inner));
                        if Arc::ptr_eq(&new_inner, inner) {
                            Arc::clone(expr)
                        } else {
                            Arc::new(ResolvedRevsetExpression::NotIn(new_inner))
                        }
                    }
                    ResolvedRevsetExpression::Range {
                        roots,
                        heads,
                        generation,
                        parents_range,
                    } => {
                        let new_heads = results.pop().unwrap_or_else(|| Arc::clone(heads));
                        let new_roots = results.pop().unwrap_or_else(|| Arc::clone(roots));
                        if Arc::ptr_eq(&new_roots, roots) && Arc::ptr_eq(&new_heads, heads) {
                            Arc::clone(expr)
                        } else {
                            Arc::new(ResolvedRevsetExpression::Range {
                                roots: new_roots,
                                heads: new_heads,
                                generation: generation.clone(),
                                parents_range: parents_range.clone(),
                            })
                        }
                    }
                    ResolvedRevsetExpression::DagRange { roots, heads } => {
                        let new_heads = results.pop().unwrap_or_else(|| Arc::clone(heads));
                        let new_roots = results.pop().unwrap_or_else(|| Arc::clone(roots));
                        if Arc::ptr_eq(&new_roots, roots) && Arc::ptr_eq(&new_heads, heads) {
                            Arc::clone(expr)
                        } else {
                            Arc::new(ResolvedRevsetExpression::DagRange {
                                roots: new_roots,
                                heads: new_heads,
                            })
                        }
                    }
                    ResolvedRevsetExpression::Reachable { sources, domain } => {
                        let new_domain = results.pop().unwrap_or_else(|| Arc::clone(domain));
                        let new_sources = results.pop().unwrap_or_else(|| Arc::clone(sources));
                        if Arc::ptr_eq(&new_sources, sources) && Arc::ptr_eq(&new_domain, domain) {
                            Arc::clone(expr)
                        } else {
                            Arc::new(ResolvedRevsetExpression::Reachable {
                                sources: new_sources,
                                domain: new_domain,
                            })
                        }
                    }
                    ResolvedRevsetExpression::HeadsRange {
                        roots,
                        heads,
                        parents_range,
                        filter,
                    } => {
                        let new_filter = results.pop().unwrap_or_else(|| Arc::clone(filter));
                        let new_heads = results.pop().unwrap_or_else(|| Arc::clone(heads));
                        let new_roots = results.pop().unwrap_or_else(|| Arc::clone(roots));
                        if Arc::ptr_eq(&new_roots, roots)
                            && Arc::ptr_eq(&new_heads, heads)
                            && Arc::ptr_eq(&new_filter, filter)
                        {
                            Arc::clone(expr)
                        } else {
                            Arc::new(ResolvedRevsetExpression::HeadsRange {
                                roots: new_roots,
                                heads: new_heads,
                                parents_range: parents_range.clone(),
                                filter: new_filter,
                            })
                        }
                    }
                    ResolvedRevsetExpression::Coalesce(lhs, rhs) => {
                        let new_rhs = results.pop().unwrap_or_else(|| Arc::clone(rhs));
                        let new_lhs = results.pop().unwrap_or_else(|| Arc::clone(lhs));
                        if Arc::ptr_eq(&new_lhs, lhs) && Arc::ptr_eq(&new_rhs, rhs) {
                            Arc::clone(expr)
                        } else {
                            Arc::new(ResolvedRevsetExpression::Coalesce(new_lhs, new_rhs))
                        }
                    }
                    ResolvedRevsetExpression::Union(lhs, rhs) => {
                        let new_rhs = results.pop().unwrap_or_else(|| Arc::clone(rhs));
                        let new_lhs = results.pop().unwrap_or_else(|| Arc::clone(lhs));
                        if Arc::ptr_eq(&new_lhs, lhs) && Arc::ptr_eq(&new_rhs, rhs) {
                            Arc::clone(expr)
                        } else {
                            Arc::new(ResolvedRevsetExpression::Union(new_lhs, new_rhs))
                        }
                    }
                    ResolvedRevsetExpression::Intersection(lhs, rhs) => {
                        let new_rhs = results.pop().unwrap_or_else(|| Arc::clone(rhs));
                        let new_lhs = results.pop().unwrap_or_else(|| Arc::clone(lhs));
                        if Arc::ptr_eq(&new_lhs, lhs) && Arc::ptr_eq(&new_rhs, rhs) {
                            Arc::clone(expr)
                        } else {
                            Arc::new(ResolvedRevsetExpression::Intersection(new_lhs, new_rhs))
                        }
                    }
                    ResolvedRevsetExpression::Difference(lhs, rhs) => {
                        let new_rhs = results.pop().unwrap_or_else(|| Arc::clone(rhs));
                        let new_lhs = results.pop().unwrap_or_else(|| Arc::clone(lhs));
                        if Arc::ptr_eq(&new_lhs, lhs) && Arc::ptr_eq(&new_rhs, rhs) {
                            Arc::clone(expr)
                        } else {
                            Arc::new(ResolvedRevsetExpression::Difference(new_lhs, new_rhs))
                        }
                    }
                    _ => unreachable!("leaf expressions do not push Work::Rebuild"),
                };
                memo.insert(std::ptr::from_ref(expr.as_ref()), Arc::clone(&rebuilt));
                results.push(rebuilt);
            }
        }
    }

    (
        results.pop().unwrap_or_else(|| Arc::clone(root)),
        new_trunk_nodes,
        guards,
    )
}

#[derive(Debug, Clone, Copy)]
struct ValidationMetadataNeeds {
    needs_generations: bool,
    has_latest_one: bool,
}

impl ValidationMetadataNeeds {
    fn any(self) -> bool {
        self.needs_generations || self.has_latest_one
    }
}

/// Checks whether `root` needs per-commit graph metadata during post-resolution validation:
/// - `needs_generations`: a bounded ancestor step (`1 < generation.end <=
///   MAX_BOUNDED_GENERATION_DEPTH`) combined with a `has_root_anchor` consumer (`Descendants`,
///   `DagRange`, `MergePoint`, `Heads`, `Roots`, `ForkPoint`, `Bisect`, or positive `Latest`).
/// - `has_latest_one`: any `Latest { count: 1, .. }` node, which needs committer timestamps to
///   verify whether non-root candidates strictly beat `root()`.
fn validation_metadata_needs(root: &ResolvedRevsetExpression) -> ValidationMetadataNeeds {
    let mut stack = vec![root];
    let mut seen: HashSet<*const ResolvedRevsetExpression> = HashSet::new();
    let mut has_bounded_ancestor_step = false;
    let mut has_root_anchor_consumer = false;
    let mut has_latest_one = false;
    while let Some(expr) = stack.pop() {
        if !seen.insert(std::ptr::from_ref(expr)) {
            continue;
        }
        match expr {
            ResolvedRevsetExpression::None
            | ResolvedRevsetExpression::All
            | ResolvedRevsetExpression::VisibleHeads
            | ResolvedRevsetExpression::VisibleHeadsOrReferenced
            | ResolvedRevsetExpression::Root
            | ResolvedRevsetExpression::Commits(_)
            | ResolvedRevsetExpression::Filter(_)
            | ResolvedRevsetExpression::Divergent
            | ResolvedRevsetExpression::Forks => {}
            ResolvedRevsetExpression::CommitRef(infallible) => match *infallible {},
            ResolvedRevsetExpression::AtOperation { operation, .. } => match *operation {},
            ResolvedRevsetExpression::Ancestors {
                heads, generation, ..
            } => {
                if !generation.is_empty()
                    && generation.end > 1
                    && generation.end <= MAX_BOUNDED_GENERATION_DEPTH
                {
                    has_bounded_ancestor_step = true;
                }
                stack.push(heads);
            }
            ResolvedRevsetExpression::Range {
                roots,
                heads,
                generation,
                ..
            } => {
                if !generation.is_empty()
                    && generation.end > 1
                    && generation.end <= MAX_BOUNDED_GENERATION_DEPTH
                {
                    has_bounded_ancestor_step = true;
                }
                stack.push(roots);
                stack.push(heads);
            }
            ResolvedRevsetExpression::Descendants { roots, .. } => {
                has_root_anchor_consumer = true;
                stack.push(roots);
            }
            ResolvedRevsetExpression::DagRange { roots, heads } => {
                has_root_anchor_consumer = true;
                stack.push(roots);
                stack.push(heads);
            }
            ResolvedRevsetExpression::MergePoint(inner)
            | ResolvedRevsetExpression::Heads(inner)
            | ResolvedRevsetExpression::Roots(inner)
            | ResolvedRevsetExpression::ForkPoint(inner)
            | ResolvedRevsetExpression::Bisect(inner) => {
                has_root_anchor_consumer = true;
                stack.push(inner);
            }
            ResolvedRevsetExpression::Latest {
                candidates: inner,
                count,
            } => {
                if *count > 0 {
                    has_root_anchor_consumer = true;
                }
                if *count == 1 {
                    has_latest_one = true;
                }
                stack.push(inner);
            }
            ResolvedRevsetExpression::HasSize {
                candidates: inner, ..
            }
            | ResolvedRevsetExpression::AsFilter(inner)
            | ResolvedRevsetExpression::WithinReference {
                candidates: inner, ..
            }
            | ResolvedRevsetExpression::WithinVisibility {
                candidates: inner, ..
            }
            | ResolvedRevsetExpression::Present(inner)
            | ResolvedRevsetExpression::NotIn(inner) => stack.push(inner),
            ResolvedRevsetExpression::Reachable { sources, domain } => {
                stack.push(sources);
                stack.push(domain);
            }
            ResolvedRevsetExpression::HeadsRange {
                roots,
                heads,
                filter,
                ..
            } => {
                stack.push(roots);
                stack.push(heads);
                stack.push(filter);
            }
            ResolvedRevsetExpression::Coalesce(lhs, rhs)
            | ResolvedRevsetExpression::Union(lhs, rhs)
            | ResolvedRevsetExpression::Intersection(lhs, rhs)
            | ResolvedRevsetExpression::Difference(lhs, rhs) => {
                stack.push(lhs);
                stack.push(rhs);
            }
        }
        if has_bounded_ancestor_step && has_root_anchor_consumer && has_latest_one {
            break;
        }
    }
    ValidationMetadataNeeds {
        needs_generations: has_bounded_ancestor_step && has_root_anchor_consumer,
        has_latest_one,
    }
}

/// Collects deduplicated non-root `CommitId`s from leaf `Commits(ids)` and active scoped
/// `VisibleHeads` / `VisibleHeadsOrReferenced` nodes only when they can feed into
/// `Latest { count: 1 }` timestamp checks or bounded `Ancestors`/`Range` generation checks, so
/// unrelated ref sets (`tags()`, `bookmarks()`, untracked remotes, or `visible_heads()` in
/// `mutable()`/`builtin_log()`) are never fetched or charged against `IndexWalkBudget`.
fn collect_validation_commit_ids(
    root: &ResolvedRevsetExpression,
    repo_visible_heads: &[CommitId],
    needs_gens: bool,
) -> Vec<CommitId> {
    let mut scopes: Vec<&[CommitId]> = vec![repo_visible_heads];
    let mut scope_by_node: HashMap<*const ResolvedRevsetExpression, usize> = HashMap::new();
    let mut stack: Vec<(&ResolvedRevsetExpression, usize, bool, bool)> =
        vec![(root, 0, false, false)];
    let mut seen_states: HashSet<(*const ResolvedRevsetExpression, usize, bool, bool)> =
        HashSet::new();
    let mut seen_ids: HashSet<CommitId> = HashSet::new();
    let mut out = Vec::new();
    let mut push_non_root_ids = |ids: &[CommitId]| {
        for id in ids {
            if id.as_bytes() != jj_server_common::ROOT_COMMIT_ID_BYTES
                && seen_ids.insert(id.clone())
            {
                out.push(id.clone());
            }
        }
    };
    while let Some((expr, scope_id, under_latest, under_bounded_anc)) = stack.pop() {
        if !seen_states.insert((
            std::ptr::from_ref(expr),
            scope_id,
            under_latest,
            under_bounded_anc,
        )) {
            continue;
        }
        match expr {
            ResolvedRevsetExpression::Commits(ids) => {
                if under_latest || under_bounded_anc {
                    push_non_root_ids(ids);
                }
            }
            ResolvedRevsetExpression::VisibleHeads
            | ResolvedRevsetExpression::VisibleHeadsOrReferenced => {
                if under_latest || under_bounded_anc {
                    push_non_root_ids(scopes[scope_id]);
                }
            }
            ResolvedRevsetExpression::None
            | ResolvedRevsetExpression::All
            | ResolvedRevsetExpression::Root
            | ResolvedRevsetExpression::Filter(_)
            | ResolvedRevsetExpression::Divergent
            | ResolvedRevsetExpression::Forks => {}
            ResolvedRevsetExpression::CommitRef(infallible) => match *infallible {},
            ResolvedRevsetExpression::AtOperation { operation, .. } => match *operation {},
            ResolvedRevsetExpression::WithinVisibility {
                candidates,
                visible_heads,
            } => {
                let child_scope_id = *scope_by_node
                    .entry(std::ptr::from_ref(expr))
                    .or_insert_with(|| {
                        let id = scopes.len();
                        scopes.push(visible_heads.as_slice());
                        id
                    });
                stack.push((candidates, child_scope_id, under_latest, under_bounded_anc));
            }
            ResolvedRevsetExpression::WithinReference { candidates, .. } => {
                stack.push((candidates, scope_id, under_latest, under_bounded_anc));
            }
            ResolvedRevsetExpression::Ancestors {
                heads, generation, ..
            } => {
                let child_latest = under_latest && !generation.is_empty() && generation.start == 0;
                let is_bounded_step = needs_gens
                    && !generation.is_empty()
                    && generation.end > 1
                    && generation.end <= MAX_BOUNDED_GENERATION_DEPTH;
                let child_bounded_anc = is_bounded_step
                    || (under_bounded_anc
                        && !generation.is_empty()
                        && generation.end <= MAX_BOUNDED_GENERATION_DEPTH);
                stack.push((heads, scope_id, child_latest, child_bounded_anc));
            }
            ResolvedRevsetExpression::Range {
                roots,
                heads,
                generation,
                ..
            } => {
                stack.push((roots, scope_id, false, false));
                let is_bounded_step = needs_gens
                    && !generation.is_empty()
                    && generation.end > 1
                    && generation.end <= MAX_BOUNDED_GENERATION_DEPTH;
                let child_bounded_anc = is_bounded_step
                    || (under_bounded_anc
                        && !generation.is_empty()
                        && generation.end <= MAX_BOUNDED_GENERATION_DEPTH);
                stack.push((heads, scope_id, false, child_bounded_anc));
            }
            ResolvedRevsetExpression::Latest { candidates, count } => {
                let child_latest = *count == 1 || (under_latest && *count > 0);
                let child_bounded_anc = under_bounded_anc && *count > 0;
                stack.push((candidates, scope_id, child_latest, child_bounded_anc));
            }
            ResolvedRevsetExpression::HasSize { candidates, count } => {
                let child_latest = under_latest && *count > 0;
                let child_bounded_anc = under_bounded_anc && *count > 0;
                stack.push((candidates, scope_id, child_latest, child_bounded_anc));
            }
            ResolvedRevsetExpression::Heads(inner)
            | ResolvedRevsetExpression::Roots(inner)
            | ResolvedRevsetExpression::Bisect(inner)
            | ResolvedRevsetExpression::Present(inner) => {
                stack.push((inner, scope_id, false, under_bounded_anc));
            }
            ResolvedRevsetExpression::Descendants { roots: inner, .. }
            | ResolvedRevsetExpression::ForkPoint(inner)
            | ResolvedRevsetExpression::MergePoint(inner)
            | ResolvedRevsetExpression::AsFilter(inner)
            | ResolvedRevsetExpression::NotIn(inner) => {
                stack.push((inner, scope_id, false, false));
            }
            ResolvedRevsetExpression::DagRange { roots, heads } => {
                stack.push((roots, scope_id, false, false));
                stack.push((heads, scope_id, false, false));
            }
            ResolvedRevsetExpression::Reachable { sources, domain } => {
                stack.push((sources, scope_id, false, false));
                stack.push((domain, scope_id, false, under_bounded_anc));
            }
            ResolvedRevsetExpression::HeadsRange {
                roots,
                heads,
                filter,
                ..
            } => {
                stack.push((roots, scope_id, false, false));
                stack.push((heads, scope_id, false, false));
                stack.push((filter, scope_id, false, false));
            }
            ResolvedRevsetExpression::Coalesce(lhs, rhs)
            | ResolvedRevsetExpression::Union(lhs, rhs)
            | ResolvedRevsetExpression::Intersection(lhs, rhs) => {
                stack.push((lhs, scope_id, under_latest, under_bounded_anc));
                stack.push((rhs, scope_id, under_latest, under_bounded_anc));
            }
            ResolvedRevsetExpression::Difference(lhs, rhs) => {
                stack.push((lhs, scope_id, false, under_bounded_anc));
                stack.push((rhs, scope_id, false, false));
            }
        }
    }
    out
}

/// Post-resolution validation run on `ResolvedRevsetExpression` both right after
/// `resolve_user_expression` and again right after `revset::optimize` (before
/// `.to_backend_expression(repo)`), catching both resolved root/empty ref anchors and
/// optimizer-synthesized scans (such as `HeadsRange` produced by `fold_heads_range`). While
/// `VisibleHeads` / `VisibleHeadsOrReferenced` / `All` / `None` / `Root` / `Commits(ids)` are
/// still distinct variants, active `WithinVisibility` scopes thread their resolved
/// `visible_heads`, `AsFilter` / non-`All` `HeadsRange.filter` trees mirror
/// `jj_lib::revset`'s predicate-mode lowering, and exact outer-scope built-in `trunk()` `Latest`
/// nodes are identified by pointer in `trunk_nodes` without leaking exemptions to sibling
/// `latest(..., 1)` subtrees.
pub(crate) fn validate_resolved_revset_bounded(
    root: &ResolvedRevsetExpression,
    policy: RevsetScanPolicy,
    repo_visible_heads: Option<&[CommitId]>,
    trunk_nodes: Option<&HashSet<*const ResolvedRevsetExpression>>,
    commit_info: Option<&HashMap<CommitId, CommitValidationInfo>>,
    post_optimize: bool,
) -> Result<(), tonic::Status> {
    if !policy.reject_unbounded_scans {
        return Ok(());
    }

    enum Work<'a> {
        Visit(&'a ResolvedRevsetExpression, usize, bool),
        Combine(&'a ResolvedRevsetExpression, usize, bool),
        WrapPredicateSet(&'a ResolvedRevsetExpression, usize),
    }

    let enforce_min_gen = commit_info.is_some();
    let mut scopes: Vec<Option<&[CommitId]>> = vec![repo_visible_heads];
    let mut scope_by_node: HashMap<*const ResolvedRevsetExpression, usize> = HashMap::new();
    let mut work: Vec<Work<'_>> = vec![Work::Visit(root, 0, false)];
    let mut results: Vec<ScanClass> = Vec::new();
    let mut memo: HashMap<(*const ResolvedRevsetExpression, usize, bool), ScanClass> =
        HashMap::new();

    while let Some(item) = work.pop() {
        match item {
            Work::Visit(expr, scope_id, true) => {
                let key = (std::ptr::from_ref(expr), scope_id, true);
                if let Some(&cached) = memo.get(&key) {
                    results.push(cached);
                    continue;
                }
                // Mirrors `jj_lib::revset::VisibilityResolutionContext::resolve_predicate`:
                // boolean predicate combinators do not inject `all()`, whereas every set-valued
                // leaf/operator lowers via `Set(self.resolve(expr))` and must be bounded.
                match expr {
                    ResolvedRevsetExpression::Filter(_) | ResolvedRevsetExpression::Divergent => {
                        let class = ScanClass::FilterOnly { shallow: true };
                        memo.insert(key, class);
                        results.push(class);
                    }
                    ResolvedRevsetExpression::CommitRef(infallible) => match *infallible {},
                    ResolvedRevsetExpression::AtOperation { operation, .. } => match *operation {},
                    ResolvedRevsetExpression::AsFilter(inner)
                    | ResolvedRevsetExpression::Present(inner)
                    | ResolvedRevsetExpression::NotIn(inner) => {
                        work.push(Work::Combine(expr, scope_id, true));
                        work.push(Work::Visit(inner, scope_id, true));
                    }
                    ResolvedRevsetExpression::Union(lhs, rhs)
                    | ResolvedRevsetExpression::Intersection(lhs, rhs)
                    | ResolvedRevsetExpression::Difference(lhs, rhs) => {
                        work.push(Work::Combine(expr, scope_id, true));
                        work.push(Work::Visit(rhs, scope_id, true));
                        work.push(Work::Visit(lhs, scope_id, true));
                    }
                    _ => {
                        work.push(Work::WrapPredicateSet(expr, scope_id));
                        work.push(Work::Visit(expr, scope_id, false));
                    }
                }
            }
            Work::WrapPredicateSet(expr, scope_id) => {
                let class = match results.pop().unwrap_or(ScanClass::Forbidden) {
                    ScanClass::Bounded(b) => ScanClass::FilterOnly {
                        shallow: b.can_subtract_from_stream,
                    },
                    _ => ScanClass::Forbidden,
                };
                memo.insert((std::ptr::from_ref(expr), scope_id, true), class);
                results.push(class);
            }
            Work::Visit(expr, scope_id, false) => {
                let key = (std::ptr::from_ref(expr), scope_id, false);
                if let Some(&cached) = memo.get(&key) {
                    results.push(cached);
                    continue;
                }
                match expr {
                    ResolvedRevsetExpression::None => {
                        let class = ScanClass::Bounded(BoundedInfo::EMPTY);
                        memo.insert(key, class);
                        results.push(class);
                    }
                    ResolvedRevsetExpression::Root => {
                        let class = ScanClass::Bounded(BoundedInfo::ROOT);
                        memo.insert(key, class);
                        results.push(class);
                    }
                    ResolvedRevsetExpression::All => {
                        memo.insert(key, ScanClass::AllExpr);
                        results.push(ScanClass::AllExpr);
                    }
                    ResolvedRevsetExpression::VisibleHeads => {
                        let info = match scopes[scope_id] {
                            None => BoundedInfo::VISIBLE_HEADS,
                            Some([]) => BoundedInfo::EMPTY,
                            Some(heads) => BoundedInfo {
                                visible_heads_depth: Some(0),
                                can_subtract_from_stream: false,
                                ..bounded_info_for_commits(heads, commit_info, false)
                            },
                        };
                        let class = ScanClass::Bounded(info);
                        memo.insert(key, class);
                        results.push(class);
                    }
                    ResolvedRevsetExpression::VisibleHeadsOrReferenced => {
                        let info = match scopes[scope_id] {
                            None => BoundedInfo::VISIBLE_HEADS,
                            // `VisibleHeadsOrReferenced` chains `WithinReference.commits` onto
                            // `visible_heads`, so even an empty `visible_heads` scope is not
                            // guaranteed empty; keep `visible_heads_depth: Some(0)` and
                            // `MinGen::Unknown` so Range/HeadsRange/Ancestors fail closed.
                            Some([]) => BoundedInfo {
                                has_non_root_stop: false,
                                ..BoundedInfo::VISIBLE_HEADS
                            },
                            Some(heads) => BoundedInfo {
                                visible_heads_depth: Some(0),
                                can_subtract_from_stream: false,
                                ..bounded_info_for_commits(heads, commit_info, false)
                            },
                        };
                        let class = ScanClass::Bounded(info);
                        memo.insert(key, class);
                        results.push(class);
                    }
                    ResolvedRevsetExpression::Commits(ids) => {
                        let class =
                            ScanClass::Bounded(bounded_info_for_commits(ids, commit_info, false));
                        memo.insert(key, class);
                        results.push(class);
                    }
                    ResolvedRevsetExpression::CommitRef(infallible) => match *infallible {},
                    ResolvedRevsetExpression::AtOperation { operation, .. } => match *operation {},
                    ResolvedRevsetExpression::Filter(_) | ResolvedRevsetExpression::Divergent => {
                        let class = ScanClass::FilterOnly { shallow: true };
                        memo.insert(key, class);
                        results.push(class);
                    }
                    ResolvedRevsetExpression::Forks => {
                        memo.insert(key, ScanClass::Forbidden);
                        results.push(ScanClass::Forbidden);
                    }
                    ResolvedRevsetExpression::WithinVisibility {
                        candidates,
                        visible_heads,
                    } => {
                        let child_scope_id = *scope_by_node
                            .entry(std::ptr::from_ref(expr))
                            .or_insert_with(|| {
                                let id = scopes.len();
                                scopes.push(Some(visible_heads.as_slice()));
                                id
                            });
                        work.push(Work::Combine(expr, scope_id, false));
                        work.push(Work::Visit(candidates, child_scope_id, false));
                    }
                    ResolvedRevsetExpression::AsFilter(inner) => {
                        work.push(Work::Combine(expr, scope_id, false));
                        work.push(Work::Visit(inner, scope_id, true));
                    }
                    ResolvedRevsetExpression::Ancestors { heads: inner, .. }
                    | ResolvedRevsetExpression::Descendants { roots: inner, .. }
                    | ResolvedRevsetExpression::Heads(inner)
                    | ResolvedRevsetExpression::Roots(inner)
                    | ResolvedRevsetExpression::ForkPoint(inner)
                    | ResolvedRevsetExpression::MergePoint(inner)
                    | ResolvedRevsetExpression::Bisect(inner)
                    | ResolvedRevsetExpression::HasSize {
                        candidates: inner, ..
                    }
                    | ResolvedRevsetExpression::Latest {
                        candidates: inner, ..
                    }
                    | ResolvedRevsetExpression::WithinReference {
                        candidates: inner, ..
                    }
                    | ResolvedRevsetExpression::Present(inner)
                    | ResolvedRevsetExpression::NotIn(inner) => {
                        work.push(Work::Combine(expr, scope_id, false));
                        work.push(Work::Visit(inner, scope_id, false));
                    }
                    ResolvedRevsetExpression::Range { roots, heads, .. }
                    | ResolvedRevsetExpression::DagRange { roots, heads } => {
                        work.push(Work::Combine(expr, scope_id, false));
                        work.push(Work::Visit(heads, scope_id, false));
                        work.push(Work::Visit(roots, scope_id, false));
                    }
                    ResolvedRevsetExpression::Reachable { sources, domain } => {
                        work.push(Work::Combine(expr, scope_id, false));
                        work.push(Work::Visit(domain, scope_id, false));
                        work.push(Work::Visit(sources, scope_id, false));
                    }
                    ResolvedRevsetExpression::HeadsRange {
                        roots,
                        heads,
                        filter,
                        ..
                    } => {
                        work.push(Work::Combine(expr, scope_id, false));
                        let filter_in_predicate =
                            !matches!(filter.as_ref(), ResolvedRevsetExpression::All);
                        work.push(Work::Visit(filter, scope_id, filter_in_predicate));
                        work.push(Work::Visit(heads, scope_id, false));
                        work.push(Work::Visit(roots, scope_id, false));
                    }
                    ResolvedRevsetExpression::Coalesce(lhs, rhs)
                    | ResolvedRevsetExpression::Union(lhs, rhs)
                    | ResolvedRevsetExpression::Intersection(lhs, rhs)
                    | ResolvedRevsetExpression::Difference(lhs, rhs) => {
                        work.push(Work::Combine(expr, scope_id, false));
                        work.push(Work::Visit(rhs, scope_id, false));
                        work.push(Work::Visit(lhs, scope_id, false));
                    }
                }
            }
            Work::Combine(expr, scope_id, true) => {
                let class = match expr {
                    ResolvedRevsetExpression::AsFilter(_)
                    | ResolvedRevsetExpression::Present(_)
                    | ResolvedRevsetExpression::NotIn(_) => {
                        match results.pop().unwrap_or(ScanClass::Forbidden) {
                            ScanClass::FilterOnly { shallow } => ScanClass::FilterOnly { shallow },
                            _ => ScanClass::Forbidden,
                        }
                    }
                    ResolvedRevsetExpression::Union(_, _)
                    | ResolvedRevsetExpression::Intersection(_, _)
                    | ResolvedRevsetExpression::Difference(_, _) => {
                        let rhs = results.pop().unwrap_or(ScanClass::Forbidden);
                        let lhs = results.pop().unwrap_or(ScanClass::Forbidden);
                        match (lhs, rhs) {
                            (
                                ScanClass::FilterOnly { shallow: s1 },
                                ScanClass::FilterOnly { shallow: s2 },
                            ) => ScanClass::FilterOnly { shallow: s1 && s2 },
                            _ => ScanClass::Forbidden,
                        }
                    }
                    _ => unreachable!("non-predicate expressions do not push predicate Combine"),
                };
                memo.insert((std::ptr::from_ref(expr), scope_id, true), class);
                results.push(class);
            }
            Work::Combine(expr, scope_id, false) => {
                let class = match expr {
                    ResolvedRevsetExpression::Present(_) => {
                        combine_present(results.pop().unwrap_or(ScanClass::Forbidden))
                    }
                    ResolvedRevsetExpression::WithinReference { .. }
                    | ResolvedRevsetExpression::WithinVisibility { .. } => {
                        combine_scope(results.pop().unwrap_or(ScanClass::Forbidden))
                    }
                    ResolvedRevsetExpression::AsFilter(_) => {
                        combine_as_filter(results.pop().unwrap_or(ScanClass::Forbidden))
                    }
                    ResolvedRevsetExpression::NotIn(_) => {
                        combine_not_in(results.pop().unwrap_or(ScanClass::Forbidden), post_optimize)
                    }
                    ResolvedRevsetExpression::Ancestors {
                        generation,
                        parents_range,
                        ..
                    } => combine_ancestors(
                        results.pop().unwrap_or(ScanClass::Forbidden),
                        generation,
                        parents_range,
                        enforce_min_gen,
                    ),
                    ResolvedRevsetExpression::Descendants { generation, .. } => {
                        combine_descendants(
                            results.pop().unwrap_or(ScanClass::Forbidden),
                            generation,
                        )
                    }
                    ResolvedRevsetExpression::MergePoint(_) => {
                        combine_merge_point(results.pop().unwrap_or(ScanClass::Forbidden))
                    }
                    ResolvedRevsetExpression::Heads(_) => {
                        combine_heads(results.pop().unwrap_or(ScanClass::Forbidden))
                    }
                    ResolvedRevsetExpression::Latest { count, .. } => {
                        let is_trunk_fallback = scope_id == 0
                            && *count == 1
                            && trunk_nodes
                                .is_some_and(|nodes| nodes.contains(&std::ptr::from_ref(expr)));
                        combine_latest(
                            results.pop().unwrap_or(ScanClass::Forbidden),
                            *count,
                            is_trunk_fallback,
                            false,
                        )
                    }
                    ResolvedRevsetExpression::HasSize { count, .. } => {
                        combine_has_size(results.pop().unwrap_or(ScanClass::Forbidden), *count)
                    }
                    ResolvedRevsetExpression::Roots(_) => {
                        combine_roots(results.pop().unwrap_or(ScanClass::Forbidden))
                    }
                    ResolvedRevsetExpression::Bisect(_) => {
                        combine_bisect(results.pop().unwrap_or(ScanClass::Forbidden))
                    }
                    ResolvedRevsetExpression::ForkPoint(_) => {
                        combine_fork_point(results.pop().unwrap_or(ScanClass::Forbidden))
                    }
                    ResolvedRevsetExpression::Range { generation, .. } => {
                        let heads = results.pop().unwrap_or(ScanClass::Forbidden);
                        let roots = results.pop().unwrap_or(ScanClass::Forbidden);
                        combine_range(roots, heads, generation, enforce_min_gen)
                    }
                    ResolvedRevsetExpression::DagRange { .. } => {
                        let heads = results.pop().unwrap_or(ScanClass::Forbidden);
                        let roots = results.pop().unwrap_or(ScanClass::Forbidden);
                        combine_dag_range(roots, heads)
                    }
                    ResolvedRevsetExpression::HeadsRange { .. } => {
                        let filter = results.pop().unwrap_or(ScanClass::Forbidden);
                        let heads = results.pop().unwrap_or(ScanClass::Forbidden);
                        let roots = results.pop().unwrap_or(ScanClass::Forbidden);
                        combine_heads_range(roots, heads, filter)
                    }
                    ResolvedRevsetExpression::Reachable { .. } => {
                        let domain = results.pop().unwrap_or(ScanClass::Forbidden);
                        let sources = results.pop().unwrap_or(ScanClass::Forbidden);
                        combine_reachable(sources, domain)
                    }
                    ResolvedRevsetExpression::Coalesce(_, _) => {
                        let rhs = results.pop().unwrap_or(ScanClass::Forbidden);
                        let lhs = results.pop().unwrap_or(ScanClass::Forbidden);
                        combine_coalesce(lhs, rhs)
                    }
                    ResolvedRevsetExpression::Union(_, _) => {
                        let rhs = results.pop().unwrap_or(ScanClass::Forbidden);
                        let lhs = results.pop().unwrap_or(ScanClass::Forbidden);
                        combine_union(lhs, rhs)
                    }
                    ResolvedRevsetExpression::Intersection(_, _) => {
                        let rhs = results.pop().unwrap_or(ScanClass::Forbidden);
                        let lhs = results.pop().unwrap_or(ScanClass::Forbidden);
                        combine_intersection(lhs, rhs, post_optimize)
                    }
                    ResolvedRevsetExpression::Difference(_, _) => {
                        let rhs = results.pop().unwrap_or(ScanClass::Forbidden);
                        let lhs = results.pop().unwrap_or(ScanClass::Forbidden);
                        combine_difference(lhs, rhs, post_optimize)
                    }
                    _ => unreachable!("leaf expressions do not push Work::Combine"),
                };
                memo.insert((std::ptr::from_ref(expr), scope_id, false), class);
                results.push(class);
            }
        }
    }

    finalize_scan_class(results.pop().unwrap_or(ScanClass::Forbidden), policy)
}

/// Maximum UTF-8 byte length of a single path component, matching Spanner's
/// `TreeEntries.Name STRING(1024)` ceiling.
pub(super) const MAX_REPO_PATH_COMPONENT_BYTES: usize = 1_024;

/// Validates a repository-relative slash-separated path and converts it to `RepoPathBuf`.
/// Rejects empty paths, paths exceeding [`jj_server_common::MAX_REPO_PATH_BYTES`] (4,096 bytes),
/// components exceeding 1,024 bytes, leading/trailing `/`, NUL bytes, `.` or `..` segments,
/// and `.jj`.
pub(crate) fn parse_safe_repo_path(path: &str) -> Result<RepoPathBuf, tonic::Status> {
    if path.is_empty() {
        return Err(tonic::Status::invalid_argument("path must not be empty"));
    }
    jj_server_common::validate_optional_repo_path(path)
        .map_err(|e| tonic::Status::invalid_argument(format!("invalid path: {e}")))?;
    for (idx, seg) in path.split('/').enumerate() {
        if seg.len() > MAX_REPO_PATH_COMPONENT_BYTES {
            return Err(tonic::Status::invalid_argument(format!(
                "path component length {} exceeds maximum of {MAX_REPO_PATH_COMPONENT_BYTES} bytes",
                seg.len()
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

/// Builds a `Matcher` from repository-relative paths (`EverythingMatcher` if empty or if `.`/`./`
/// is present after validating every entry, `PrefixMatcher` matching files and directory prefixes
/// otherwise).
pub(crate) fn build_path_matcher(paths: &[String]) -> Result<Box<dyn Matcher>, tonic::Status> {
    if paths.is_empty() {
        return Ok(Box::new(EverythingMatcher));
    }
    let mut repo_paths = Vec::with_capacity(paths.len());
    let mut match_all = false;
    for raw in paths {
        if raw.is_empty() {
            return Err(tonic::Status::invalid_argument("path must not be empty"));
        }
        if raw.starts_with('/') {
            return Err(tonic::Status::invalid_argument(format!(
                "invalid path {raw:?}: must not start with '/'"
            )));
        }
        if raw == "." || raw == "./" {
            match_all = true;
            continue;
        }
        let normalized = raw.strip_suffix('/').unwrap_or(raw);
        repo_paths.push(parse_safe_repo_path(normalized)?);
    }
    if match_all {
        return Ok(Box::new(EverythingMatcher));
    }
    Ok(Box::new(PrefixMatcher::new(&repo_paths)))
}

/// Maximum number of distinct full-length hex commit ID candidates scanned per RPC for
/// cross-repository foreign-commit indexing.
pub(crate) const MAX_FOREIGN_COMMIT_CANDIDATES: usize = 256;

/// Maximum total full-length hex commit ID token occurrences scanned per RPC (bounds CPU work
/// when adversarial inputs repeat identical 40-char hex tokens).
const MAX_FOREIGN_COMMIT_TOKENS_SCANNED: usize = 4_096;

/// Tracks distinct foreign-commit lookup candidates across one RPC (`Query` or `RunActions`).
#[derive(Debug)]
pub(crate) struct ForeignCommitScanBudget {
    seen: HashSet<CommitId>,
    max_candidates: usize,
    tokens_scanned: usize,
    max_tokens: usize,
}

impl Default for ForeignCommitScanBudget {
    fn default() -> Self {
        Self::new(
            MAX_FOREIGN_COMMIT_CANDIDATES,
            MAX_FOREIGN_COMMIT_TOKENS_SCANNED,
        )
    }
}

impl ForeignCommitScanBudget {
    pub(crate) fn new(max_candidates: usize, max_tokens: usize) -> Self {
        Self {
            seen: HashSet::new(),
            max_candidates,
            tokens_scanned: 0,
            max_tokens,
        }
    }
}

/// Enforces `budget`'s per-RPC cap on distinct full-length hex commit IDs and total scanned
/// hex tokens mentioned in `exprs`, returning `INVALID_ARGUMENT` when exceeded without issuing
/// storage reads. `ServerIndex` resolves any commit in the project's `Commits` table directly
/// in O(1), so foreign commits from sibling repositories require no local index build.
pub(crate) fn check_commit_id_refs_with_budget<S: AsRef<str>>(
    exprs: &[S],
    budget: &mut ForeignCommitScanBudget,
) -> Result<(), tonic::Status> {
    let expected_hex_len = jj_server_common::COMMIT_ID_LENGTH * 2;
    let mut decode_buf = [0u8; jj_server_common::COMMIT_ID_LENGTH];
    for expr in exprs {
        for token in expr
            .as_ref()
            .split(|c: char| !c.is_ascii_hexdigit())
            .filter(|t| t.len() == expected_hex_len)
        {
            budget.tokens_scanned += 1;
            if budget.tokens_scanned > budget.max_tokens {
                return Err(tonic::Status::invalid_argument(format!(
                    "revset arguments exceed maximum of {} commit ID token references per request",
                    budget.max_tokens
                )));
            }
            if hex::decode_to_slice(token, &mut decode_buf).is_err() {
                continue;
            }
            let commit_id = CommitId::from_bytes(&decode_buf);
            if budget.seen.contains(&commit_id) {
                continue;
            }
            if budget.seen.len() >= budget.max_candidates {
                return Err(tonic::Status::invalid_argument(format!(
                    "revset arguments reference more than {} distinct commit IDs per request",
                    budget.max_candidates
                )));
            }
            budget.seen.insert(commit_id);
        }
    }
    Ok(())
}

/// Convenience wrapper around [`check_commit_id_refs_with_budget`] using a fresh per-RPC
/// [`ForeignCommitScanBudget`].
pub(crate) fn check_commit_id_refs_budget<S: AsRef<str>>(exprs: &[S]) -> Result<(), tonic::Status> {
    let mut budget = ForeignCommitScanBudget::default();
    check_commit_id_refs_with_budget(exprs, &mut budget)
}

fn parse_revset_expr(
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
    let fileset_aliases_map = FilesetAliasesMap::new();
    let extensions = RevsetExtensions::default();
    let context = RevsetParseContext {
        aliases_map: &DEFAULT_REVSET_ALIASES,
        local_variables: HashMap::new(),
        user_email,
        current_time: jiff::ZonedDateTime::now(),
        default_ignored_remote: None,
        fileset_aliases_map: &fileset_aliases_map,
        extensions: &extensions,
        workspace: Some(workspace_ctx),
    };
    let mut diagnostics = RevsetDiagnostics::new();
    revset::parse(&mut diagnostics, trimmed, &context)
        .map_err(|e| tonic::Status::invalid_argument(format!("invalid revset {revset_str:?}: {e}")))
}

fn active_change_id_prefix_truncations() -> usize {
    crate::jj_lib_adapters::active_index_walk_budget()
        .map_or(0, |b| b.change_id_prefix_truncations())
}

fn looks_like_change_id_prefix(name: &str) -> bool {
    let prefix = match name.split_once('/') {
        Some((lhs, offset)) if !offset.is_empty() && offset.bytes().all(|b| b.is_ascii_digit()) => {
            lhs
        }
        _ => name,
    };
    !prefix.is_empty() && jj_lib::object_id::HexPrefix::try_from_reverse_hex(prefix).is_some()
}

fn append_change_id_truncation_hint(msg: &mut String) {
    msg.push_str(
        " (hint: the repo-scoped change-ID index window was truncated at 4,096 commits; use a full commit ID to reference older commits)",
    );
}

fn revset_resolution_status_with_truncation(
    label: &str,
    err: jj_lib::revset::RevsetResolutionError,
    prefix_truncated_during_resolution: bool,
) -> tonic::Status {
    match err {
        jj_lib::revset::RevsetResolutionError::Backend(be) => {
            super::engine::backend_status(&format!("resolve revset {label:?}"), be)
        }
        other @ jj_lib::revset::RevsetResolutionError::Other(_) => {
            let ctx = format!("resolve revset {label:?}");
            if let Some(status) = super::engine::try_backend_status(&ctx, &other) {
                return status;
            }
            if super::engine::is_storage_or_index_error(&other) {
                return super::engine::backend_status(&ctx, other);
            }
            tonic::Status::invalid_argument(crate::resilience::sanitize_grpc_error_message(
                &format!("failed to resolve revset {label:?}: {other}"),
            ))
        }
        ref other @ jj_lib::revset::RevsetResolutionError::NoSuchRevision { ref name, .. } => {
            let should_hint =
                prefix_truncated_during_resolution && looks_like_change_id_prefix(name);
            let mut msg = format!("failed to resolve revset {label:?}: {other}");
            if should_hint {
                append_change_id_truncation_hint(&mut msg);
            }
            tonic::Status::invalid_argument(crate::resilience::sanitize_grpc_error_message(&msg))
        }
        other => tonic::Status::invalid_argument(crate::resilience::sanitize_grpc_error_message(
            &format!("failed to resolve revset {label:?}: {other}"),
        )),
    }
}

/// Translates a `RevsetResolutionError`, routing backend/storage/index failures through
/// `backend_status` before falling back to `INVALID_ARGUMENT` for user revset errors.
#[cfg(test)]
pub(crate) fn revset_resolution_status(
    label: &str,
    err: jj_lib::revset::RevsetResolutionError,
) -> tonic::Status {
    revset_resolution_status_with_truncation(label, err, active_change_id_prefix_truncations() > 0)
}

/// Translates a `RevsetEvaluationError`, routing backend/storage/index failures through
/// `backend_status` before falling back to `INVALID_ARGUMENT` for user revset errors.
pub(crate) fn revset_evaluation_status(
    label: &str,
    err: jj_lib::revset::RevsetEvaluationError,
) -> tonic::Status {
    match err {
        jj_lib::revset::RevsetEvaluationError::Backend(be) => {
            super::engine::backend_status(&format!("evaluate revset {label:?}"), be)
        }
        other @ jj_lib::revset::RevsetEvaluationError::Other(_) => {
            let ctx = format!("evaluate revset {label:?}");
            if let Some(status) = super::engine::try_backend_status(&ctx, &other) {
                return status;
            }
            if super::engine::is_storage_or_index_error(&other) {
                return super::engine::backend_status(&ctx, other);
            }
            tonic::Status::invalid_argument(crate::resilience::sanitize_grpc_error_message(
                &format!("failed to evaluate revset {label:?}: {other}"),
            ))
        }
    }
}

async fn evaluate_expression_bounded(
    repo: &dyn Repo,
    expr: Arc<UserRevsetExpression>,
    label: &str,
    max_items: Option<usize>,
    policy: RevsetScanPolicy,
) -> Result<Vec<Commit>, tonic::Status> {
    use futures::StreamExt as _;

    validate_user_revset_bounded(&expr, policy)?;
    let extensions = RevsetExtensions::default();
    let symbol_resolver = SymbolResolver::new(repo, extensions.symbol_resolvers());
    let truncs_before = active_change_id_prefix_truncations();
    let resolved = expr
        .resolve_user_expression(repo, &symbol_resolver)
        .await
        .map_err(|e| {
            let truncated_now = active_change_id_prefix_truncations() > truncs_before;
            revset_resolution_status_with_truncation(label, e, truncated_now)
        })?;
    let revset = if policy.reject_unbounded_scans {
        let (resolved_expr, other_repos) = resolved.into_inner();
        let repo_visible_heads: Vec<CommitId> = repo.view().heads().iter().cloned().collect();
        let trunk_nodes = collect_builtin_trunk_nodes(&expr, &resolved_expr);
        let metadata_needs = validation_metadata_needs(&resolved_expr);
        let commit_info = if metadata_needs.any() {
            if let Some(server_index) = repo
                .base_repo()
                .readonly_index()
                .downcast_ref::<crate::jj_lib_adapters::ServerIndex>()
            {
                let ids = collect_validation_commit_ids(
                    &resolved_expr,
                    &repo_visible_heads,
                    metadata_needs.needs_generations,
                );
                Some(if ids.is_empty() {
                    HashMap::new()
                } else {
                    server_index
                        .commit_validation_info(&ids)
                        .await
                        .map_err(|e| {
                            revset_evaluation_status(
                                label,
                                revset::RevsetEvaluationError::Other(e.into()),
                            )
                        })?
                })
            } else {
                // Fail closed when `readonly_index()` is not a `ServerIndex` (e.g. wrapped or
                // non-`ServerIndex` implementations): an empty metadata map forces `enforce_min_gen`
                // and treats missing commits as `MinGen::Unknown` / non-beating timestamps.
                Some(HashMap::new())
            }
        } else {
            None
        };
        validate_resolved_revset_bounded(
            &resolved_expr,
            policy,
            Some(&repo_visible_heads),
            Some(&trunk_nodes),
            commit_info.as_ref(),
            false,
        )?;
        let (to_optimize, post_opt_trunk_nodes, _trunk_guards) =
            simplify_builtin_trunk_nodes(&resolved_expr, &trunk_nodes);
        let optimized = revset::optimize(to_optimize);
        validate_resolved_revset_bounded(
            &optimized,
            policy,
            Some(&repo_visible_heads),
            Some(&post_opt_trunk_nodes),
            commit_info.as_ref(),
            true,
        )?;
        let backend_expr = optimized.to_backend_expression(repo);
        if other_repos.is_empty() {
            repo.index()
                .evaluate_revset(&backend_expr, repo.store())
                .map_err(|e| revset_evaluation_status(label, e))?
        } else {
            let mut merged_index = repo.base_repo().readonly_index().start_modification();
            for other_repo in &other_repos {
                merged_index
                    .merge_in(other_repo.readonly_index())
                    .map_err(|err| {
                        revset_evaluation_status(
                            label,
                            revset::RevsetEvaluationError::Other(err.into()),
                        )
                    })?;
            }
            merged_index
                .as_index()
                .evaluate_revset(&backend_expr, repo.store())
                .map_err(|e| revset_evaluation_status(label, e))?
        }
    } else {
        resolved
            .evaluate()
            .map_err(|e| revset_evaluation_status(label, e))?
    };
    match max_items {
        Some(cap) => revset
            .stream()
            .take(cap)
            .commits(repo.store())
            .try_collect()
            .await
            .map_err(|e| revset_evaluation_status(label, e)),
        None => revset
            .stream()
            .commits(repo.store())
            .try_collect()
            .await
            .map_err(|e| revset_evaluation_status(label, e)),
    }
}

async fn evaluate_expression(
    repo: &dyn Repo,
    expr: Arc<UserRevsetExpression>,
    label: &str,
    policy: RevsetScanPolicy,
) -> Result<Vec<Commit>, tonic::Status> {
    evaluate_expression_bounded(repo, expr, label, None, policy).await
}

/// Evaluates a revset expression to commits in reverse topological order.
#[cfg(test)]
pub(crate) async fn evaluate_commits(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    revset_str: &str,
) -> Result<Vec<Commit>, tonic::Status> {
    evaluate_commits_with_policy(
        repo,
        workspace_name,
        revset_str,
        RevsetScanPolicy::default(),
    )
    .await
}

/// Evaluates a revset expression to commits in reverse topological order under `policy`.
pub(crate) async fn evaluate_commits_with_policy(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    revset_str: &str,
    policy: RevsetScanPolicy,
) -> Result<Vec<Commit>, tonic::Status> {
    let user_email = repo.base_repo().settings().user_email().to_owned();
    let expr = parse_revset_expr(revset_str, workspace_name, &user_email)?;
    evaluate_expression(repo, expr, revset_str, policy).await
}

/// Evaluates a revset expression to at most `max_items` commits in reverse topological order
/// under `policy`.
pub(crate) async fn evaluate_commits_bounded_with_policy(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    revset_str: &str,
    max_items: usize,
    policy: RevsetScanPolicy,
) -> Result<Vec<Commit>, tonic::Status> {
    let user_email = repo.base_repo().settings().user_email().to_owned();
    let expr = parse_revset_expr(revset_str, workspace_name, &user_email)?;
    evaluate_expression_bounded(repo, expr, revset_str, Some(max_items), policy).await
}

/// Unions revset expressions and evaluates them once under `policy`, so the returned commits are
/// deduplicated and in reverse topological order (as `move_commits` requires).
pub(crate) async fn evaluate_union_commits_with_policy<S: AsRef<str>>(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    exprs: &[S],
    policy: RevsetScanPolicy,
) -> Result<Vec<Commit>, tonic::Status> {
    evaluate_union_commits_bounded_with_policy(repo, workspace_name, exprs, None, policy).await
}

/// Like [`evaluate_union_commits_with_policy`], stopping stream collection after `max_items`
/// commits.
pub(crate) async fn evaluate_union_commits_bounded_with_policy<S: AsRef<str>>(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    exprs: &[S],
    max_items: Option<usize>,
    policy: RevsetScanPolicy,
) -> Result<Vec<Commit>, tonic::Status> {
    if exprs.is_empty() {
        return Ok(Vec::new());
    }
    let user_email = repo.base_repo().settings().user_email().to_owned();
    let mut parsed = Vec::with_capacity(exprs.len());
    for expr in exprs {
        parsed.push(parse_revset_expr(
            expr.as_ref(),
            workspace_name,
            &user_email,
        )?);
    }
    let union_expr = RevsetExpression::union_all(&parsed);
    evaluate_expression_bounded(repo, union_expr, "union", max_items, policy).await
}

/// Evaluates revsets preserving argument order (for ordered parent lists in `new` and
/// `merge`), deduplicating repeated commits, under `policy`.
pub(crate) async fn evaluate_ordered_commits_with_policy<S: AsRef<str>>(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    exprs: &[S],
    policy: RevsetScanPolicy,
) -> Result<Vec<Commit>, tonic::Status> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for expr in exprs {
        let truncs_before = active_change_id_prefix_truncations();
        let commits =
            evaluate_commits_with_policy(repo, workspace_name, expr.as_ref(), policy).await?;
        if commits.is_empty() {
            let mut msg = format!("revset {:?} resolved to 0 commits", expr.as_ref());
            if active_change_id_prefix_truncations() > truncs_before {
                append_change_id_truncation_hint(&mut msg);
            }
            return Err(tonic::Status::invalid_argument(
                crate::resilience::sanitize_grpc_error_message(&msg),
            ));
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
#[cfg(test)]
pub(crate) async fn evaluate_single_commit(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    revset_str: &str,
) -> Result<Commit, tonic::Status> {
    evaluate_single_commit_with_policy(
        repo,
        workspace_name,
        revset_str,
        RevsetScanPolicy::default(),
    )
    .await
}

/// Evaluates a revset expression expecting exactly one commit under `policy`.
pub(crate) async fn evaluate_single_commit_with_policy(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    revset_str: &str,
    policy: RevsetScanPolicy,
) -> Result<Commit, tonic::Status> {
    let truncs_before = active_change_id_prefix_truncations();
    let mut commits =
        evaluate_commits_bounded_with_policy(repo, workspace_name, revset_str, 2, policy).await?;
    match commits.len() {
        1 => Ok(commits.pop().expect("length checked")),
        0 => {
            let mut msg = format!("revset {revset_str:?} resolved to 0 commits");
            if active_change_id_prefix_truncations() > truncs_before {
                append_change_id_truncation_hint(&mut msg);
            }
            Err(tonic::Status::invalid_argument(
                crate::resilience::sanitize_grpc_error_message(&msg),
            ))
        }
        _ => Err(tonic::Status::invalid_argument(format!(
            "revset {revset_str:?} resolved to more than 1 commit (expected 1)"
        ))),
    }
}

/// Evaluates a revset expression expecting a single non-root commit under `policy`.
pub(crate) async fn evaluate_single_rewritable_commit_with_policy(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    revset_str: &str,
    policy: RevsetScanPolicy,
) -> Result<Commit, tonic::Status> {
    let commit =
        evaluate_single_commit_with_policy(repo, workspace_name, revset_str, policy).await?;
    if commit.id() == repo.store().root_commit_id() {
        return Err(tonic::Status::invalid_argument(
            "cannot rewrite or edit the root commit",
        ));
    }
    Ok(commit)
}

/// Evaluates revset expressions in reverse topological order and rejects the root commit under
/// `policy`.
pub(crate) async fn evaluate_rewritable_commits_with_policy<S: AsRef<str>>(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    exprs: &[S],
    policy: RevsetScanPolicy,
) -> Result<Vec<Commit>, tonic::Status> {
    let truncs_before = active_change_id_prefix_truncations();
    let commits = evaluate_union_commits_with_policy(repo, workspace_name, exprs, policy).await?;
    if commits.is_empty() {
        let mut msg = "revset resolved to 0 commits".to_string();
        if active_change_id_prefix_truncations() > truncs_before {
            append_change_id_truncation_hint(&mut msg);
        }
        return Err(tonic::Status::invalid_argument(
            crate::resilience::sanitize_grpc_error_message(&msg),
        ));
    }
    let root_id = repo.store().root_commit_id();
    if commits.iter().any(|c| c.id() == root_id) {
        return Err(tonic::Status::invalid_argument(
            "cannot rewrite or abandon the root commit",
        ));
    }
    Ok(commits)
}

/// Writes `builder`, bumping the committer timestamp by whole seconds when the Git SHA-1
/// commit ID it would get is already indexed. Git timestamps have one-second resolution, so a
/// rewrite A -> B -> A within one second would otherwise resurrect an existing commit ID and
/// record it as its own predecessor.
pub(crate) async fn write_commit_dedup(
    mut_repo: &mut MutableRepo,
    mut builder: DetachedCommitBuilder,
) -> Result<Commit, tonic::Status> {
    for _ in 0..64 {
        let candidate = BackendCommit {
            parents: builder.parents().to_vec(),
            predecessors: builder.predecessors().to_vec(),
            root_tree: builder.tree_ids().clone(),
            conflict_labels: builder.tree().labels().as_merge().clone(),
            change_id: builder.change_id().clone(),
            description: builder.description().to_string(),
            author: builder.author().clone(),
            committer: builder.committer().clone(),
            secure_sig: None,
        };
        let mut proto = commit_to_proto(&candidate);
        let Ok(candidate_id) = verify_or_compute_git_commit_hash(&mut proto) else {
            break;
        };
        let candidate_id = CommitId::from_bytes(&candidate_id);
        if !mut_repo
            .index()
            .has_id(&candidate_id)
            .await
            .map_err(|e| super::engine::backend_status("check commit id collision", e))?
        {
            break;
        }
        let mut bumped = builder.committer().clone();
        let next_sec_ms = (bumped.timestamp.timestamp.0.div_euclid(1000) + 1) * 1000;
        bumped.timestamp.timestamp = MillisSinceEpoch(next_sec_ms);
        builder.set_committer(bumped);
    }
    builder
        .write(mut_repo)
        .await
        .map_err(|e| super::engine::backend_status("write commit", e))
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;

    use jj_lib::backend::CommitId;
    use jj_lib::object_id::HexPrefix;
    use jj_lib::ref_name::WorkspaceName;
    use jj_lib::revset::{
        ResolvedRevsetExpression, RevsetCommitRef, RevsetExpression, RevsetFilterPredicate,
        UserRevsetExpression,
    };
    use jj_lib::str_util::StringExpression;
    use tonic::Code;

    use super::{
        RevsetScanPolicy, collect_builtin_trunk_nodes, collect_validation_commit_ids,
        parse_revset_expr, simplify_builtin_trunk_nodes, validate_resolved_revset_bounded,
        validate_user_revset_bounded, validation_metadata_needs,
    };
    use crate::jj_lib_adapters::CommitValidationInfo;

    #[test]
    fn within_visibility_threads_active_heads_without_shared_arc_memo_collision() {
        let root_id = CommitId::from_bytes(&jj_server_common::ROOT_COMMIT_ID_BYTES);
        let head_id = CommitId::from_bytes(&[0x22; 20]);
        let repo_heads = [head_id];
        let strict = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: false,
        };
        let streaming = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: true,
        };

        // Share the exact same `Arc<ResolvedRevsetExpression>` (`VisibleHeads`) across scope 0
        // (`[head_id]`) and a child `WithinVisibility` scope (`[root_id]`).
        let shared_vh = ResolvedRevsetExpression::visible_heads();
        let root_scoped_vh = Arc::new(ResolvedRevsetExpression::WithinVisibility {
            candidates: shared_vh.clone(),
            visible_heads: vec![root_id.clone()],
        });

        // Visit `shared_vh` under scope 0 first, then under the root-only scope in `Descendants`.
        let shared_desc = shared_vh.union(&root_scoped_vh.descendants());
        assert_eq!(
            validate_resolved_revset_bounded(
                &shared_desc,
                streaming,
                Some(&repo_heads),
                None,
                None,
                false,
            )
            .expect_err("root-only WithinVisibility visible_heads():: must be rejected")
            .code(),
            Code::ResourceExhausted
        );

        // `at_operation(<root_op>, visible_heads())..visible_heads() & author("a")`.
        let root_range_filtered =
            root_scoped_vh
                .range(&shared_vh)
                .intersection(&ResolvedRevsetExpression::filter(
                    RevsetFilterPredicate::AuthorName(StringExpression::substring("a")),
                ));
        assert_eq!(
            validate_resolved_revset_bounded(
                &root_range_filtered,
                streaming,
                Some(&repo_heads),
                None,
                None,
                false,
            )
            .expect_err("root-only WithinVisibility visible_heads()..visible_heads() & author() must be rejected")
            .code(),
            Code::ResourceExhausted
        );

        // Empty `WithinVisibility` behaves like `Commits([])` (no non-root stop).
        let empty_scoped_vh = Arc::new(ResolvedRevsetExpression::WithinVisibility {
            candidates: shared_vh.clone(),
            visible_heads: vec![],
        });
        let empty_range = empty_scoped_vh.range(&shared_vh);
        assert_eq!(
            validate_resolved_revset_bounded(
                &empty_range,
                strict,
                Some(&repo_heads),
                None,
                None,
                false,
            )
            .expect_err("empty WithinVisibility visible_heads()..visible_heads() must be rejected")
            .code(),
            Code::ResourceExhausted
        );

        // Non-root `WithinVisibility` keeps `visible_heads()..` bounded.
        let non_root_scoped_vh = Arc::new(ResolvedRevsetExpression::WithinVisibility {
            candidates: shared_vh.clone(),
            visible_heads: repo_heads.to_vec(),
        });
        validate_resolved_revset_bounded(
            &non_root_scoped_vh.range(&shared_vh),
            strict,
            Some(&repo_heads),
            None,
            None,
            false,
        )
        .expect("non-root WithinVisibility visible_heads()..visible_heads() must stay allowed");
    }

    #[test]
    fn within_visibility_does_not_inherit_builtin_trunk_fallback() {
        let root_id = CommitId::from_bytes(&jj_server_common::ROOT_COMMIT_ID_BYTES);
        let head_id = CommitId::from_bytes(&[0x22; 20]);
        let repo_heads = [head_id.clone()];
        let strict = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: false,
        };
        let streaming = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: true,
        };
        let author_filter = ResolvedRevsetExpression::filter(RevsetFilterPredicate::AuthorName(
            StringExpression::substring("a"),
        ));

        let resolved_trunk = ResolvedRevsetExpression::root().latest(1);
        let scoped_trunk = Arc::new(ResolvedRevsetExpression::WithinVisibility {
            candidates: resolved_trunk.clone(),
            visible_heads: vec![root_id.clone()],
        });

        // `collect_builtin_trunk_nodes` must skip `trunk()` inside `at_operation(...)` while
        // continuing to collect top-level `trunk()` and `present(trunk())`.
        let user_at_op_trunk = parse_revset_expr(
            "at_operation(0000, trunk())::",
            WorkspaceName::DEFAULT,
            "a@b",
        )
        .unwrap();
        assert!(
            collect_builtin_trunk_nodes(&user_at_op_trunk, &scoped_trunk.descendants()).is_empty(),
            "trunk() under AtOperation/WithinVisibility must not be collected into trunk_nodes"
        );
        for top_level in ["trunk()::", "present(trunk())::"] {
            let user_top = parse_revset_expr(top_level, WorkspaceName::DEFAULT, "a@b").unwrap();
            let collected = collect_builtin_trunk_nodes(&user_top, &resolved_trunk.descendants());
            assert!(
                collected.contains(&std::ptr::from_ref(resolved_trunk.as_ref())),
                "top-level {top_level} must still be collected into trunk_nodes"
            );
        }

        // Even when the same `Latest` `Arc` appears in `trunk_nodes` (and is visited first at
        // `scope_id == 0`), evaluating it inside `WithinVisibility` (`scope_id != 0`) must fail
        // closed for outer `Descendants`, `Range`, and `MergePoint`.
        let trunk_nodes = HashSet::from([std::ptr::from_ref(resolved_trunk.as_ref())]);
        let shared_desc = resolved_trunk.union(&scoped_trunk.descendants());
        assert_eq!(
            validate_resolved_revset_bounded(
                &shared_desc,
                streaming,
                Some(&repo_heads),
                Some(&trunk_nodes),
                None,
                false,
            )
            .expect_err("WithinVisibility trunk fallback :: must be rejected")
            .code(),
            Code::ResourceExhausted
        );
        let scoped_range = scoped_trunk.range(&ResolvedRevsetExpression::visible_heads());
        assert_eq!(
            validate_resolved_revset_bounded(
                &scoped_range,
                strict,
                Some(&repo_heads),
                Some(&trunk_nodes),
                None,
                false,
            )
            .expect_err("WithinVisibility trunk fallback .. must be rejected under strict policy")
            .code(),
            Code::ResourceExhausted
        );
        assert_eq!(
            validate_resolved_revset_bounded(
                &scoped_range.intersection(&author_filter),
                streaming,
                Some(&repo_heads),
                Some(&trunk_nodes),
                None,
                false,
            )
            .expect_err("WithinVisibility trunk fallback .. & author() must be rejected")
            .code(),
            Code::ResourceExhausted
        );
        assert_eq!(
            validate_resolved_revset_bounded(
                &scoped_trunk.merge_point(),
                streaming,
                Some(&repo_heads),
                Some(&trunk_nodes),
                None,
                false,
            )
            .expect_err("merge_point(WithinVisibility trunk fallback) must be rejected")
            .code(),
            Code::ResourceExhausted
        );

        // Standalone `WithinVisibility` wrapping a root-only `trunk()` and top-level `trunk()`
        // fallback at `scope_id == 0` remain allowed.
        validate_resolved_revset_bounded(
            &scoped_trunk,
            strict,
            Some(&repo_heads),
            Some(&trunk_nodes),
            None,
            false,
        )
        .expect("standalone WithinVisibility trunk fallback must stay allowed");
        validate_resolved_revset_bounded(
            &resolved_trunk.descendants(),
            strict,
            Some(&repo_heads),
            Some(&trunk_nodes),
            None,
            false,
        )
        .expect("top-level trunk fallback :: must stay allowed");
        validate_resolved_revset_bounded(
            &resolved_trunk.range(&ResolvedRevsetExpression::visible_heads()),
            strict,
            Some(&repo_heads),
            Some(&trunk_nodes),
            None,
            false,
        )
        .expect("top-level trunk fallback .. must stay allowed");

        // A `WithinVisibility` whose `trunk()` resolves to a post-1970 non-root commit stays
        // allowed with outer `Descendants` and `Range` without needing `trunk_nodes`.
        let info = HashMap::from([(
            head_id.clone(),
            CommitValidationInfo {
                min_generation: Some(2),
                committer_timestamp_millis: 1_700_000_000_000,
            },
        )]);
        let scoped_post_epoch_trunk = Arc::new(ResolvedRevsetExpression::WithinVisibility {
            candidates: ResolvedRevsetExpression::root()
                .union(&ResolvedRevsetExpression::commits(vec![head_id]))
                .latest(1),
            visible_heads: repo_heads.to_vec(),
        });
        validate_resolved_revset_bounded(
            &scoped_post_epoch_trunk.descendants(),
            strict,
            Some(&repo_heads),
            None,
            Some(&info),
            false,
        )
        .expect("WithinVisibility post-1970 trunk :: must stay allowed");
        validate_resolved_revset_bounded(
            &scoped_post_epoch_trunk.range(&ResolvedRevsetExpression::visible_heads()),
            strict,
            Some(&repo_heads),
            None,
            Some(&info),
            false,
        )
        .expect("WithinVisibility post-1970 trunk .. must stay allowed");
    }

    #[test]
    fn latest_one_requires_commit_strictly_beating_root_timestamp() {
        let root_id = CommitId::from_bytes(&jj_server_common::ROOT_COMMIT_ID_BYTES);
        let neg_id = CommitId::from_bytes(&[0x33; 20]);
        let zero_id = CommitId::from_bytes(&[0x44; 20]);
        let pos_id = CommitId::from_bytes(&[0x55; 20]);
        let repo_heads = [pos_id.clone()];
        let info = HashMap::from([
            (
                neg_id.clone(),
                CommitValidationInfo {
                    min_generation: Some(2),
                    committer_timestamp_millis: -1_000,
                },
            ),
            (
                zero_id.clone(),
                CommitValidationInfo {
                    min_generation: Some(2),
                    committer_timestamp_millis: 0,
                },
            ),
            (
                pos_id.clone(),
                CommitValidationInfo {
                    min_generation: Some(2),
                    committer_timestamp_millis: 1_700_000_000_000,
                },
            ),
        ]);
        let streaming = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: true,
        };
        let strict = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: false,
        };
        let author_filter = ResolvedRevsetExpression::filter(RevsetFilterPredicate::AuthorName(
            StringExpression::substring("a"),
        ));

        for non_beating in [neg_id, zero_id] {
            let latest_expr = ResolvedRevsetExpression::root()
                .union(&ResolvedRevsetExpression::commits(vec![non_beating]))
                .latest(1);
            assert_eq!(
                validate_resolved_revset_bounded(
                    &latest_expr.descendants(),
                    streaming,
                    Some(&repo_heads),
                    None,
                    Some(&info),
                    false,
                )
                .expect_err("latest(root() | non_beating, 1):: must be rejected")
                .code(),
                Code::ResourceExhausted
            );
            let range_filtered = latest_expr
                .range(&ResolvedRevsetExpression::visible_heads())
                .intersection(&author_filter);
            assert_eq!(
                validate_resolved_revset_bounded(
                    &range_filtered,
                    streaming,
                    Some(&repo_heads),
                    None,
                    Some(&info),
                    false,
                )
                .expect_err("latest(root() | non_beating, 1).. & author() must be rejected")
                .code(),
                Code::ResourceExhausted
            );
        }

        let pos_latest = ResolvedRevsetExpression::root()
            .union(&ResolvedRevsetExpression::commits(vec![pos_id]))
            .latest(1);
        validate_resolved_revset_bounded(
            &pos_latest.descendants(),
            strict,
            Some(&repo_heads),
            None,
            Some(&info),
            false,
        )
        .expect("latest(root() | post_1970, 1):: must stay allowed");
        validate_resolved_revset_bounded(
            &pos_latest.range(&ResolvedRevsetExpression::visible_heads()),
            strict,
            Some(&repo_heads),
            None,
            Some(&info),
            false,
        )
        .expect("latest(root() | post_1970, 1).. must stay allowed");

        // Missing commit info must fail closed for `latest(root() | c, 1)`.
        assert_eq!(
            validate_resolved_revset_bounded(
                &ResolvedRevsetExpression::commits(vec![root_id])
                    .union(&ResolvedRevsetExpression::commits(vec![
                        CommitId::from_bytes(&[0x66; 20])
                    ]))
                    .latest(1)
                    .descendants(),
                streaming,
                Some(&repo_heads),
                None,
                Some(&info),
                false,
            )
            .expect_err("latest(root() | unknown_commit, 1):: must fail closed")
            .code(),
            Code::ResourceExhausted
        );
    }

    #[test]
    fn pre_resolution_allows_non_root_id_prefixes_and_present_ranges() {
        let strict = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: false,
        };
        let non_root_commit_prefix = HexPrefix::try_from_hex("deadbeef").unwrap();
        let root_commit_prefix = HexPrefix::try_from_hex("0000").unwrap();
        let non_root_change_prefix = HexPrefix::try_from_reverse_hex("kxyz").unwrap();
        let root_change_prefix = HexPrefix::try_from_reverse_hex("zzzz").unwrap();

        for allowed in [
            Arc::new(UserRevsetExpression::CommitRef(RevsetCommitRef::CommitId(
                non_root_commit_prefix,
            )))
            .range(&RevsetExpression::visible_heads()),
            Arc::new(UserRevsetExpression::CommitRef(RevsetCommitRef::ChangeId(
                non_root_change_prefix,
            )))
            .range(&RevsetExpression::visible_heads()),
            UserRevsetExpression::symbol("main".to_string())
                .present()
                .range(&RevsetExpression::visible_heads()),
        ] {
            validate_user_revset_bounded(&allowed, strict)
                .expect("non-root commit_id/change_id/present range must pass pre-resolution");
        }

        for rejected in [
            Arc::new(UserRevsetExpression::CommitRef(RevsetCommitRef::CommitId(
                root_commit_prefix,
            )))
            .range(&RevsetExpression::visible_heads()),
            Arc::new(UserRevsetExpression::CommitRef(RevsetCommitRef::ChangeId(
                root_change_prefix,
            )))
            .range(&RevsetExpression::visible_heads()),
            UserRevsetExpression::root()
                .present()
                .range(&RevsetExpression::visible_heads()),
            UserRevsetExpression::root().present().descendants(),
        ] {
            assert_eq!(
                validate_user_revset_bounded(&rejected, strict)
                    .expect_err(
                        "root-matching commit_id/change_id/present must fail pre-resolution"
                    )
                    .code(),
                Code::ResourceExhausted
            );
        }
    }

    #[test]
    fn post_optimize_rejects_heads_range_bypasses_while_preserving_trunk_and_filters() {
        let main_id = CommitId::from_bytes(&[0x11; 20]);
        let other_id = CommitId::from_bytes(&[0x22; 20]);
        let repo_heads = [other_id.clone()];
        let strict = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: false,
        };
        let streaming = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: true,
        };
        let main_expr = ResolvedRevsetExpression::commits(vec![main_id]);
        let other_expr = ResolvedRevsetExpression::commits(vec![other_id]);
        let root_range_post = ResolvedRevsetExpression::root().ancestors().negated();
        let empty_range_post = ResolvedRevsetExpression::commits(vec![])
            .ancestors()
            .negated();
        let empty_filter = ResolvedRevsetExpression::filter(RevsetFilterPredicate::HasConflict);

        // Optimizer rewrites `sort_negations_and_ancestors` + `fold_heads_range` turn each of
        // these into `HeadsRange { roots: <unstopped>, heads: VisibleHeadsOrReferenced, .. }`.
        for bypass in [
            ResolvedRevsetExpression::root()
                .intersection(&root_range_post)
                .heads(),
            main_expr
                .minus(&ResolvedRevsetExpression::root().ancestors())
                .heads(),
            main_expr.intersection(&root_range_post).ancestors(),
            other_expr.intersection(&empty_range_post).heads(),
            other_expr.minus(&main_expr.parents().ancestors()).heads(),
            other_expr
                .intersection(&root_range_post)
                .intersection(&empty_range_post)
                .heads(),
        ] {
            let optimized = jj_lib::revset::optimize(bypass);
            for policy in [strict, streaming] {
                assert_eq!(
                    validate_resolved_revset_bounded(
                        &optimized,
                        policy,
                        Some(&repo_heads),
                        None,
                        None,
                        true,
                    )
                    .expect_err("optimizer-synthesized unstopped HeadsRange must be rejected")
                    .code(),
                    Code::ResourceExhausted
                );
            }
        }

        // Outer-scope local-only `trunk()` survives `revset::optimize` via
        // `simplify_builtin_trunk_nodes` without exempting a sibling non-trunk `latest(..., 1)`.
        let local_trunk = ResolvedRevsetExpression::commits(vec![])
            .union(&ResolvedRevsetExpression::root())
            .latest(1);
        let sibling_fake_trunk = ResolvedRevsetExpression::commits(vec![])
            .union(&ResolvedRevsetExpression::root())
            .latest(1);
        let trunk_nodes = HashSet::from([std::ptr::from_ref(local_trunk.as_ref())]);

        let mutable_expr = local_trunk
            .union(&ResolvedRevsetExpression::commits(vec![]))
            .union(&ResolvedRevsetExpression::root())
            .ancestors()
            .negated();
        let (to_opt_mut, post_trunk_mut, _guards_mut) =
            simplify_builtin_trunk_nodes(&mutable_expr, &trunk_nodes);
        let opt_mut = jj_lib::revset::optimize(to_opt_mut);
        validate_resolved_revset_bounded(
            &opt_mut,
            strict,
            Some(&repo_heads),
            Some(&post_trunk_mut),
            None,
            true,
        )
        .expect("local-only mutable() must remain allowed post-optimize");

        let bypass_with_sibling = local_trunk.union(
            &ResolvedRevsetExpression::root()
                .intersection(&sibling_fake_trunk.ancestors().negated())
                .heads(),
        );
        let (to_opt_sib, post_trunk_sib, _guards_sib) =
            simplify_builtin_trunk_nodes(&bypass_with_sibling, &trunk_nodes);
        let opt_sib = jj_lib::revset::optimize(to_opt_sib);
        assert_eq!(
            validate_resolved_revset_bounded(
                &opt_sib,
                streaming,
                Some(&repo_heads),
                Some(&post_trunk_sib),
                None,
                true,
            )
            .expect_err("sibling non-trunk latest(..., 1) must not inherit trunk exemption")
            .code(),
            Code::ResourceExhausted
        );

        // Compound boolean predicate filters in optimizer-produced `HeadsRange` stay allowed,
        // while `NotIn(All)` inside a `HeadsRange` filter fails closed.
        for allowed in [
            main_expr
                .ancestors()
                .intersection(&other_expr.negated())
                .intersection(&empty_filter.negated())
                .heads(),
            main_expr
                .ancestors()
                .negated()
                .intersection(&other_expr.negated())
                .intersection(&empty_filter.negated())
                .heads(),
        ] {
            let optimized = jj_lib::revset::optimize(allowed);
            validate_resolved_revset_bounded(
                &optimized,
                strict,
                Some(&repo_heads),
                None,
                None,
                true,
            )
            .expect("bounded HeadsRange with compound predicate filter must stay allowed");
        }
        let forbidden_pred_heads_range = Arc::new(ResolvedRevsetExpression::HeadsRange {
            roots: main_expr,
            heads: Arc::new(ResolvedRevsetExpression::VisibleHeadsOrReferenced),
            parents_range: jj_lib::revset::PARENTS_RANGE_FULL,
            filter: ResolvedRevsetExpression::all().negated(),
        });
        assert_eq!(
            validate_resolved_revset_bounded(
                &forbidden_pred_heads_range,
                streaming,
                Some(&repo_heads),
                None,
                None,
                true,
            )
            .expect_err("HeadsRange with NotIn(All) predicate must fail closed")
            .code(),
            Code::ResourceExhausted
        );
    }

    #[test]
    fn collect_validation_commit_ids_skips_commits_outside_latest_and_bounded_ancestors() {
        let wc_id = CommitId::from_bytes(&[0x11; 20]);
        let origin_main_id = CommitId::from_bytes(&[0x22; 20]);
        let tag1_id = CommitId::from_bytes(&[0x33; 20]);
        let tag2_id = CommitId::from_bytes(&[0x44; 20]);
        let remote_id = CommitId::from_bytes(&[0x55; 20]);
        let head_id = CommitId::from_bytes(&[0x66; 20]);
        let repo_heads = [head_id];

        let trunk_with_origin = ResolvedRevsetExpression::commits(vec![origin_main_id.clone()])
            .union(&ResolvedRevsetExpression::root())
            .latest(1);
        let local_only_trunk = ResolvedRevsetExpression::commits(vec![])
            .union(&ResolvedRevsetExpression::root())
            .latest(1);
        let tags_expr = ResolvedRevsetExpression::commits(vec![tag1_id.clone(), tag2_id.clone()]);
        let wc_expr = ResolvedRevsetExpression::commits(vec![wc_id.clone()]);

        // `coalesce(@, tags()) | trunk()` collects only `trunk()`'s `origin/main` candidate.
        let coalesce_and_trunk = Arc::new(ResolvedRevsetExpression::Coalesce(
            wc_expr.clone(),
            tags_expr.clone(),
        ))
        .union(&trunk_with_origin);
        assert_eq!(
            collect_validation_commit_ids(&coalesce_and_trunk, &repo_heads, false),
            vec![origin_main_id.clone()]
        );

        // `tags() | trunk()` on a local-only repo collects zero commit IDs.
        let tags_and_local_trunk = tags_expr.union(&local_only_trunk);
        assert!(
            collect_validation_commit_ids(&tags_and_local_trunk, &repo_heads, false).is_empty()
        );

        // `mutable()` and `builtin_log()` collect only `trunk()`'s candidate, never `tags()`,
        // untracked remotes, `@`, or `repo_heads`.
        let immutable_heads = trunk_with_origin
            .union(&tags_expr)
            .union(&ResolvedRevsetExpression::commits(vec![remote_id]));
        let mutable_expr = immutable_heads
            .union(&ResolvedRevsetExpression::root())
            .ancestors()
            .negated();
        assert_eq!(
            collect_validation_commit_ids(&mutable_expr, &repo_heads, true),
            vec![origin_main_id.clone()]
        );
        let builtin_log_expr = wc_expr
            .union(&immutable_heads.ancestors().negated().ancestors_range(0..2))
            .union(&trunk_with_origin);
        assert_eq!(
            collect_validation_commit_ids(&builtin_log_expr, &repo_heads, true),
            vec![origin_main_id.clone()]
        );

        // Bounded ancestor steps (`wc-::`) and `latest(root() | c, 1)` still collect their leaves.
        assert_eq!(
            collect_validation_commit_ids(&wc_expr.parents().descendants(), &repo_heads, true),
            vec![wc_id.clone()]
        );
        assert_eq!(
            collect_validation_commit_ids(
                &ResolvedRevsetExpression::root().union(&wc_expr).latest(1),
                &repo_heads,
                false,
            ),
            vec![wc_id]
        );
    }

    #[test]
    fn intersection_rejects_two_unbounded_streams_while_preserving_foldable_streaming_shapes() {
        let root_id = CommitId::from_bytes(&jj_server_common::ROOT_COMMIT_ID_BYTES);
        let main_id = CommitId::from_bytes(&[0x11; 20]);
        let wc_id = CommitId::from_bytes(&[0x22; 20]);
        let repo_heads = [wc_id.clone()];
        let strict = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: false,
        };
        let streaming = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: true,
        };

        // Pre-resolution: intersecting two `UnboundedStream`s must be rejected even under
        // streaming `-n k` policy.
        for raw in [
            "coalesce(root(), all()) & visible()",
            "visible() & coalesce(root(), all())",
            "at_operation(0000, all()) & visible()",
            "visible() & at_operation(0000, all())",
            "coalesce(root(), all()) & ancestors(visible_heads(), 999999)",
        ] {
            let parsed = parse_revset_expr(raw, WorkspaceName::DEFAULT, "a@b").unwrap();
            for policy in [strict, streaming] {
                assert_eq!(
                    validate_user_revset_bounded(&parsed, policy)
                        .expect_err(&format!(
                            "pre-resolution must reject unbounded stream intersection {raw}"
                        ))
                        .code(),
                    Code::ResourceExhausted
                );
            }
        }

        // Post-resolution & post-optimize: `Coalesce(Root, All) & Ancestors(VisibleHeads)` and
        // `WithinVisibility(All, [root]) & Ancestors(VisibleHeads)` survive `revset::optimize`
        // and must stay rejected under both strict and streaming policies.
        let visible_resolved = ResolvedRevsetExpression::visible_heads().ancestors();
        let coalesce_root_all = Arc::new(ResolvedRevsetExpression::Coalesce(
            ResolvedRevsetExpression::root(),
            ResolvedRevsetExpression::all(),
        ));
        let root_op_all = Arc::new(ResolvedRevsetExpression::WithinVisibility {
            candidates: ResolvedRevsetExpression::all(),
            visible_heads: vec![root_id],
        });
        for expr in [
            coalesce_root_all.intersection(&visible_resolved),
            visible_resolved.intersection(&coalesce_root_all),
            root_op_all.intersection(&visible_resolved),
            visible_resolved.intersection(&root_op_all),
        ] {
            for (candidate, post_opt) in [
                (expr.clone(), false),
                (jj_lib::revset::optimize(expr), true),
            ] {
                for policy in [strict, streaming] {
                    assert_eq!(
                        validate_resolved_revset_bounded(
                            &candidate,
                            policy,
                            Some(&repo_heads),
                            None,
                            None,
                            post_opt,
                        )
                        .expect_err("resolved/optimized unbounded stream intersection must fail")
                        .code(),
                        Code::ResourceExhausted
                    );
                }
            }
        }

        // Foldable streaming intersections (`all() & visible()`, `visible() & ~@`, `~@ & ~main`)
        // remain allowed under streaming policy both before and after `revset::optimize`.
        for raw in ["all() & visible()", "visible() & ~@", "~@ & ~main"] {
            let parsed = parse_revset_expr(raw, WorkspaceName::DEFAULT, "a@b").unwrap();
            validate_user_revset_bounded(&parsed, streaming)
                .expect("foldable streaming intersection must pass pre-resolution");
        }
        let main_expr = ResolvedRevsetExpression::commits(vec![main_id]);
        let wc_expr = ResolvedRevsetExpression::commits(vec![wc_id]);
        for expr in [
            ResolvedRevsetExpression::all().intersection(&visible_resolved),
            visible_resolved.intersection(&wc_expr.negated()),
            wc_expr.negated().intersection(&main_expr.negated()),
        ] {
            for (candidate, post_opt) in [
                (expr.clone(), false),
                (jj_lib::revset::optimize(expr), true),
            ] {
                validate_resolved_revset_bounded(
                    &candidate,
                    streaming,
                    Some(&repo_heads),
                    None,
                    None,
                    post_opt,
                )
                .expect("foldable streaming intersection must stay allowed post-optimize");
            }
        }
    }

    #[test]
    fn post_optimize_allows_unfiltered_heads_ancestors_descendants_and_range() {
        let wc_id = CommitId::from_bytes(&[0x22; 20]);
        let repo_heads = [wc_id.clone()];
        let strict = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: false,
        };
        let streaming = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: true,
        };
        let wc_expr = ResolvedRevsetExpression::commits(vec![wc_id]);
        let heads_anc_wc = wc_expr.ancestors().heads();

        // `jj_lib::revset::optimize` rewrites `heads(::@)` into
        // `HeadsRange { roots: None, heads: Commits([@]), filter: All }` (wrapped in
        // `WithinReference` by `resolve_referenced_commits`).
        let opt_heads = jj_lib::revset::optimize(heads_anc_wc.clone());
        let opt_inner = match opt_heads.as_ref() {
            ResolvedRevsetExpression::WithinReference { candidates, .. } => candidates.as_ref(),
            other => other,
        };
        assert!(
            matches!(opt_inner, ResolvedRevsetExpression::HeadsRange { .. }),
            "expected optimizer to fold heads(::@) into HeadsRange, got {opt_heads:?}"
        );

        for allowed in [
            heads_anc_wc.descendants(),
            heads_anc_wc.range(&ResolvedRevsetExpression::visible_heads()),
        ] {
            let optimized = jj_lib::revset::optimize(allowed);
            validate_resolved_revset_bounded(
                &optimized,
                strict,
                Some(&repo_heads),
                None,
                None,
                true,
            )
            .expect("unfiltered heads(::@):: and heads(::@).. must stay allowed post-optimize");
        }

        // Filtered or root/empty/visible_heads `HeadsRange` variants must remain rejected.
        let empty_filter = ResolvedRevsetExpression::filter(RevsetFilterPredicate::HasConflict);
        let rejected_strict = [
            wc_expr
                .ancestors()
                .intersection(&empty_filter)
                .heads()
                .descendants(),
            wc_expr
                .ancestors()
                .intersection(&wc_expr.negated())
                .heads()
                .descendants(),
            ResolvedRevsetExpression::root()
                .ancestors()
                .heads()
                .descendants(),
            ResolvedRevsetExpression::none()
                .ancestors()
                .heads()
                .range(&ResolvedRevsetExpression::visible_heads()),
            ResolvedRevsetExpression::visible_heads()
                .ancestors()
                .heads(),
        ];
        for expr in rejected_strict {
            let optimized = jj_lib::revset::optimize(expr);
            assert_eq!(
                validate_resolved_revset_bounded(
                    &optimized,
                    strict,
                    Some(&repo_heads),
                    None,
                    None,
                    true,
                )
                .expect_err("filtered or unstopped HeadsRange must remain rejected")
                .code(),
                Code::ResourceExhausted
            );
        }
        for expr in [
            wc_expr
                .ancestors()
                .intersection(&empty_filter)
                .heads()
                .descendants(),
            ResolvedRevsetExpression::root()
                .ancestors()
                .heads()
                .descendants(),
            ResolvedRevsetExpression::visible_heads()
                .ancestors()
                .heads(),
        ] {
            let optimized = jj_lib::revset::optimize(expr);
            assert_eq!(
                validate_resolved_revset_bounded(
                    &optimized,
                    streaming,
                    Some(&repo_heads),
                    None,
                    None,
                    true,
                )
                .expect_err("filtered/root/visible_heads HeadsRange must remain rejected streaming")
                .code(),
                Code::ResourceExhausted
            );
        }
    }

    #[test]
    fn non_foldable_stream_subtraction_bypasses_are_rejected_while_shallow_and_foldable_pass() {
        let root_id = CommitId::from_bytes(&jj_server_common::ROOT_COMMIT_ID_BYTES);
        let main_id = CommitId::from_bytes(&[0x11; 20]);
        let wc_id = CommitId::from_bytes(&[0x22; 20]);
        let repo_heads = [wc_id.clone()];
        let strict = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: false,
        };
        let streaming = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: true,
        };

        // Pre-resolution: bypass classes 1, 2, 3, 4c, and 5 must be rejected immediately under
        // both strict and streaming policies.
        for raw in [
            "~(..@)",
            "all() ~ ..@",
            "visible() & ~(..@)",
            "~first_ancestors(@)",
            "all() ~ first_ancestors(@)",
            "~ancestors(@, 999999999)",
            r#"~(::@ & description(""))"#,
            r#"all() ~ (::@ & description(""))"#,
            r#"~(::@ & ~files("nonexistent"))"#,
            "~(root()::@)",
            r#"~(root() & (description("nope") | (root()::@)))"#,
            "~(root() & ::@)",
            "~(root() ~ ::@)",
            "visible() & ~at_operation(0000, ::@)",
            "visible() ~ (mutable() | @)",
            "~(main::)",
            "~ancestors(visible_heads(), 4096)",
            "~visible_heads()",
            "~trunk()",
            "coalesce(none(), ~(..@))",
            "root() | ~(..@)",
        ] {
            let parsed = parse_revset_expr(raw, WorkspaceName::DEFAULT, "a@b").unwrap();
            for policy in [strict, streaming] {
                assert_eq!(
                    validate_user_revset_bounded(&parsed, policy)
                        .expect_err(&format!(
                            "pre-resolution must reject non-streamable subtraction {raw}"
                        ))
                        .code(),
                    Code::ResourceExhausted,
                    "{raw} ({policy:?})"
                );
            }
        }

        // Allowed streaming queries must pass pre-resolution under `streaming` (and bounded ones
        // under `strict` as well).
        for raw in [
            "all()",
            "visible()",
            "..",
            "root()..",
            "~@",
            "~main",
            "all() ~ @",
            "visible() & ~@",
            "~@ & ~main",
            "all() & visible()",
            "visible() & ~::main",
            "visible() ~ ::main",
            "~::main",
            "heads(::@)::",
            "heads(::@)..",
            "::@ & ..",
            "::@ & ~first_ancestors(@)",
            r#"~(@ & description(""))"#,
        ] {
            let parsed = parse_revset_expr(raw, WorkspaceName::DEFAULT, "a@b").unwrap();
            validate_user_revset_bounded(&parsed, streaming)
                .unwrap_or_else(|e| panic!("streaming pre-resolution must allow {raw}: {e}"));
        }
        for raw in [
            "~::main",
            "heads(::@)::",
            "heads(::@)..",
            "::@ & ..",
            "::@ & ~first_ancestors(@)",
        ] {
            let parsed = parse_revset_expr(raw, WorkspaceName::DEFAULT, "a@b").unwrap();
            validate_user_revset_bounded(&parsed, strict)
                .unwrap_or_else(|e| panic!("strict pre-resolution must allow {raw}: {e}"));
        }

        // Post-resolution & post-optimize: verify all 5 bypass classes fail in Stage 3 (including
        // class 4 `at_operation(<root_op>, all()) ~ ::@` and `coalesce(root(), all()) ~ ::@`
        // which pass pre-optimize before `optimize` fails to fold them into `Range`).
        let main_expr = ResolvedRevsetExpression::commits(vec![main_id]);
        let wc_expr = ResolvedRevsetExpression::commits(vec![wc_id]);
        let visible_resolved = ResolvedRevsetExpression::visible_heads().ancestors();
        let desc_filter = ResolvedRevsetExpression::filter(RevsetFilterPredicate::Description(
            StringExpression::substring(""),
        ));
        let root_op_all = Arc::new(ResolvedRevsetExpression::WithinVisibility {
            candidates: ResolvedRevsetExpression::all(),
            visible_heads: vec![root_id.clone()],
        });
        let coalesce_root_all = Arc::new(ResolvedRevsetExpression::Coalesce(
            ResolvedRevsetExpression::root(),
            ResolvedRevsetExpression::all(),
        ));
        let scoped_anc_wc = Arc::new(ResolvedRevsetExpression::WithinVisibility {
            candidates: wc_expr.ancestors(),
            visible_heads: repo_heads.to_vec(),
        });
        let first_anc_wc = Arc::new(ResolvedRevsetExpression::Ancestors {
            heads: wc_expr.clone(),
            generation: jj_lib::revset::GENERATION_RANGE_FULL,
            parents_range: 0..1,
        });
        let range_root_wc = ResolvedRevsetExpression::root().range(&wc_expr);
        let mutable_resolved = main_expr.ancestors().negated();

        for (label, expr) in [
            ("~(..@)", range_root_wc.negated()),
            (
                "all() ~ ..@",
                ResolvedRevsetExpression::all().minus(&range_root_wc),
            ),
            (
                "visible() & ~(..@)",
                visible_resolved.intersection(&range_root_wc.negated()),
            ),
            ("~first_ancestors(@)", first_anc_wc.negated()),
            (
                "all() ~ first_ancestors(@)",
                ResolvedRevsetExpression::all().minus(&first_anc_wc),
            ),
            (
                "~ancestors(@, 999999999)",
                wc_expr.ancestors_range(0..999_999_999).negated(),
            ),
            (
                "~(::@ & desc)",
                wc_expr.ancestors().intersection(&desc_filter).negated(),
            ),
            (
                "all() ~ (::@ & desc)",
                ResolvedRevsetExpression::all()
                    .minus(&wc_expr.ancestors().intersection(&desc_filter)),
            ),
            (
                "~(root()::@)",
                ResolvedRevsetExpression::root()
                    .dag_range_to(&wc_expr)
                    .negated(),
            ),
            (
                "~(root() & (desc | root()::@))",
                ResolvedRevsetExpression::root()
                    .intersection(
                        &desc_filter
                            .union(&ResolvedRevsetExpression::root().dag_range_to(&wc_expr)),
                    )
                    .negated(),
            ),
            (
                "at_op(root, all()) ~ ::@",
                root_op_all.minus(&wc_expr.ancestors()),
            ),
            (
                "at_op(root, all()) & ~::@",
                root_op_all.intersection(&wc_expr.ancestors().negated()),
            ),
            (
                "coalesce(root(), all()) ~ ::@",
                coalesce_root_all.minus(&wc_expr.ancestors()),
            ),
            (
                "coalesce(root(), all()) & ~::@",
                coalesce_root_all.intersection(&wc_expr.ancestors().negated()),
            ),
            (
                "visible() & ~at_op(cur, ::@)",
                visible_resolved.intersection(&scoped_anc_wc.negated()),
            ),
            (
                "visible() ~ (mutable() | @)",
                visible_resolved.minus(&mutable_resolved.union(&wc_expr)),
            ),
            ("~(main::)", main_expr.descendants().negated()),
            (
                "~ancestors(visible_heads(), 4096)",
                ResolvedRevsetExpression::visible_heads()
                    .ancestors_range(0..4096)
                    .negated(),
            ),
        ] {
            let optimized = jj_lib::revset::optimize(expr);
            for policy in [strict, streaming] {
                assert_eq!(
                    validate_resolved_revset_bounded(
                        &optimized,
                        policy,
                        Some(&repo_heads),
                        None,
                        None,
                        true,
                    )
                    .expect_err(&format!(
                        "post-optimize must reject {label} under {policy:?}"
                    ))
                    .code(),
                    Code::ResourceExhausted,
                    "{label} ({policy:?})"
                );
            }
        }

        // Raw post-optimize `NotIn(Ancestors(@))` and `Difference(All, Ancestors(@))` fail closed
        // when `post_optimize = true` even though they are foldable before optimization.
        for (label, raw_unfolded) in [
            ("unfolded NotIn(::@)", wc_expr.ancestors().negated()),
            (
                "unfolded Difference(All, ::@)",
                ResolvedRevsetExpression::all().minus(&wc_expr.ancestors()),
            ),
        ] {
            assert_eq!(
                validate_resolved_revset_bounded(
                    &raw_unfolded,
                    streaming,
                    Some(&repo_heads),
                    None,
                    None,
                    true,
                )
                .expect_err(&format!("post_optimize=true must reject {label}"))
                .code(),
                Code::ResourceExhausted
            );
        }

        // Foldable streaming and strict queries pass both pre-optimize and post-optimize.
        for (label, expr, allow_strict) in [
            ("all()", ResolvedRevsetExpression::all(), false),
            ("visible()", visible_resolved.clone(), false),
            ("..", ResolvedRevsetExpression::root().negated(), false),
            (
                "root()..",
                ResolvedRevsetExpression::root().ancestors().negated(),
                false,
            ),
            ("~@", wc_expr.negated(), false),
            ("~main", main_expr.negated(), false),
            (
                "all() ~ @",
                ResolvedRevsetExpression::all().minus(&wc_expr),
                false,
            ),
            (
                "visible() & ~@",
                visible_resolved.intersection(&wc_expr.negated()),
                false,
            ),
            (
                "~@ & ~main",
                wc_expr.negated().intersection(&main_expr.negated()),
                false,
            ),
            (
                "all() & visible()",
                ResolvedRevsetExpression::all().intersection(&visible_resolved),
                false,
            ),
            (
                "visible() & ~::main",
                visible_resolved.intersection(&main_expr.ancestors().negated()),
                false,
            ),
            (
                "visible() ~ ::main",
                visible_resolved.minus(&main_expr.ancestors()),
                false,
            ),
            ("~::main", main_expr.ancestors().negated(), true),
            (
                "::@ & ..",
                wc_expr
                    .ancestors()
                    .intersection(&ResolvedRevsetExpression::root().negated()),
                true,
            ),
            (
                "::@ & ~first_ancestors(@)",
                wc_expr.ancestors().intersection(&first_anc_wc.negated()),
                true,
            ),
        ] {
            for (candidate, post_opt) in [
                (expr.clone(), false),
                (jj_lib::revset::optimize(expr), true),
            ] {
                validate_resolved_revset_bounded(
                    &candidate,
                    streaming,
                    Some(&repo_heads),
                    None,
                    None,
                    post_opt,
                )
                .unwrap_or_else(|e| {
                    panic!("streaming must allow {label} (post_opt={post_opt}): {e}")
                });
                if allow_strict {
                    validate_resolved_revset_bounded(
                        &candidate,
                        strict,
                        Some(&repo_heads),
                        None,
                        None,
                        post_opt,
                    )
                    .unwrap_or_else(|e| {
                        panic!("strict must allow {label} (post_opt={post_opt}): {e}")
                    });
                }
            }
        }
    }

    #[test]
    fn empty_commit_info_and_empty_scope_visible_heads_or_referenced_fail_closed() {
        let wc_id = CommitId::from_bytes(&[0x22; 20]);
        let repo_heads = [wc_id.clone()];
        let strict = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: false,
        };
        let streaming = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: true,
        };
        let wc_expr = ResolvedRevsetExpression::commits(vec![wc_id.clone()]);
        let empty_info: HashMap<CommitId, CommitValidationInfo> = HashMap::new();

        // F2: Passing `Some(&empty_info)` (as when `downcast_ref::<ServerIndex>()` returns `None`
        // while `metadata_needs.any()` is true) enforces `min_gen` and timestamps fail-closed.
        for (label, expr) in [
            ("@-::", wc_expr.parents().descendants()),
            ("@--::", wc_expr.parents().parents().descendants()),
            (
                "latest(root() | @, 1)::",
                ResolvedRevsetExpression::root()
                    .union(&wc_expr)
                    .latest(1)
                    .descendants(),
            ),
        ] {
            for policy in [strict, streaming] {
                assert_eq!(
                    validate_resolved_revset_bounded(
                        &expr,
                        policy,
                        Some(&repo_heads),
                        None,
                        Some(&empty_info),
                        false,
                    )
                    .expect_err(&format!(
                        "empty commit_info must fail closed for {label} under {policy:?}"
                    ))
                    .code(),
                    Code::ResourceExhausted
                );
            }
        }

        // F3: Under an empty `WithinVisibility` scope (`Some([])`), `VisibleHeadsOrReferenced`
        // may still carry commits from `WithinReference`, so it keeps `visible_heads_depth:
        // Some(0)`, `MinGen::Unknown`, and `can_subtract_from_stream: false`.
        let vhor = Arc::new(ResolvedRevsetExpression::VisibleHeadsOrReferenced);
        let wrap_empty_scope_with_ref = |candidates: Arc<ResolvedRevsetExpression>| {
            Arc::new(ResolvedRevsetExpression::WithinReference {
                candidates: Arc::new(ResolvedRevsetExpression::WithinVisibility {
                    candidates,
                    visible_heads: vec![],
                }),
                commits: vec![wc_id.clone()],
            })
        };

        // Unstopped Range and Ancestors to `VisibleHeadsOrReferenced` must NOT be classified as
        // `Bounded` (strict policy must reject them).
        for (label, expr) in [
            (
                "none()..VisibleHeadsOrReferenced",
                wrap_empty_scope_with_ref(ResolvedRevsetExpression::none().range(&vhor)),
            ),
            (
                "::VisibleHeadsOrReferenced",
                wrap_empty_scope_with_ref(vhor.ancestors()),
            ),
        ] {
            assert_eq!(
                validate_resolved_revset_bounded(
                    &expr,
                    strict,
                    Some(&repo_heads),
                    None,
                    None,
                    true
                )
                .expect_err(&format!("strict must reject {label} under empty scope"))
                .code(),
                Code::ResourceExhausted
            );
        }

        // Unstopped `HeadsRange`, `ForkPoint::`, and `~VisibleHeadsOrReferenced` must fail closed
        // under BOTH strict and streaming policies.
        let unstopped_heads_range = Arc::new(ResolvedRevsetExpression::HeadsRange {
            roots: ResolvedRevsetExpression::none(),
            heads: vhor.clone(),
            parents_range: jj_lib::revset::PARENTS_RANGE_FULL,
            filter: ResolvedRevsetExpression::filter(RevsetFilterPredicate::HasConflict),
        });
        for (label, expr) in [
            (
                "HeadsRange(none(), VisibleHeadsOrReferenced, filter)",
                wrap_empty_scope_with_ref(unstopped_heads_range),
            ),
            (
                "fork_point(VisibleHeadsOrReferenced)::",
                wrap_empty_scope_with_ref(vhor.fork_point().descendants()),
            ),
            (
                "~VisibleHeadsOrReferenced",
                wrap_empty_scope_with_ref(vhor.negated()),
            ),
        ] {
            for policy in [strict, streaming] {
                assert_eq!(
                    validate_resolved_revset_bounded(
                        &expr,
                        policy,
                        Some(&repo_heads),
                        None,
                        None,
                        true,
                    )
                    .expect_err(&format!("must fail closed for {label} under {policy:?}"))
                    .code(),
                    Code::ResourceExhausted
                );
            }
        }
    }

    #[test]
    fn merge_point_taints_visible_heads_depth_for_ancestors_filters_and_eager_ops() {
        let a_id = CommitId::from_bytes(&[0x11; 20]);
        let b_id = CommitId::from_bytes(&[0x22; 20]);
        let head_id = CommitId::from_bytes(&[0x33; 20]);
        let repo_heads = [head_id];
        let strict = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: false,
        };
        let streaming = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: true,
        };

        // Pre-resolution: filtered/eager ancestor walks over `merge_point(a | b)` must fail under
        // both strict and streaming policies; bare `::merge_point(a | b)` fails under strict and
        // streams under `-n k`.
        for raw in [
            r#"::merge_point(a | b) & author("nobody")"#,
            r#"::merge_point(a | b) & diff_contains("x")"#,
            r#"heads(::merge_point(a | b) & author("nobody"))"#,
            "latest(::merge_point(a | b), 1)",
            r#"ancestors(merge_point(a | b), 999999999) & author("nobody")"#,
            "root()::merge_point(a | b)",
        ] {
            let parsed = parse_revset_expr(raw, WorkspaceName::DEFAULT, "a@b").unwrap();
            for policy in [strict, streaming] {
                assert_eq!(
                    validate_user_revset_bounded(&parsed, policy)
                        .expect_err(&format!(
                            "pre-resolution must reject {raw} under {policy:?}"
                        ))
                        .code(),
                    Code::ResourceExhausted,
                    "{raw} ({policy:?})"
                );
            }
        }
        let bare_anc_mp =
            parse_revset_expr("::merge_point(a | b)", WorkspaceName::DEFAULT, "a@b").unwrap();
        assert_eq!(
            validate_user_revset_bounded(&bare_anc_mp, strict)
                .expect_err("strict pre-resolution must reject ::merge_point(a | b)")
                .code(),
            Code::ResourceExhausted
        );
        validate_user_revset_bounded(&bare_anc_mp, streaming)
            .expect("streaming pre-resolution must allow bare ::merge_point(a | b)");

        for raw in [
            "merge_point(a | b)",
            r#"merge_point(a | b) & author("x")"#,
            "merge_point(a | b)::",
            "ancestors(merge_point(a | b), 10)",
            "trunk()..merge_point(a | b)",
        ] {
            let parsed = parse_revset_expr(raw, WorkspaceName::DEFAULT, "a@b").unwrap();
            for policy in [strict, streaming] {
                validate_user_revset_bounded(&parsed, policy).unwrap_or_else(|e| {
                    panic!("pre-resolution must allow {raw} under {policy:?}: {e}")
                });
            }
        }

        // Post-resolution & post-optimize: verify the same rejection and allow sets both before
        // and after `jj_lib::revset::optimize` (including `fold_heads_range` on
        // `heads(::merge_point(a | b) & author("nobody"))` and `trunk()..merge_point(a | b)`).
        let a_expr = ResolvedRevsetExpression::commits(vec![a_id]);
        let b_expr = ResolvedRevsetExpression::commits(vec![b_id]);
        let mp = a_expr.union(&b_expr).merge_point();
        let author_filter = ResolvedRevsetExpression::filter(RevsetFilterPredicate::AuthorName(
            StringExpression::substring("nobody"),
        ));
        let diff_filter = ResolvedRevsetExpression::filter(RevsetFilterPredicate::DiffLines {
            text: StringExpression::substring("x"),
            files: jj_lib::fileset::FilesetExpression::all(),
            side: jj_lib::revset::DiffMatchSide::Either,
        });

        for (label, expr) in [
            (
                "::merge_point(a | b) & author",
                mp.ancestors().intersection(&author_filter),
            ),
            (
                "::merge_point(a | b) & diff_contains",
                mp.ancestors().intersection(&diff_filter),
            ),
            (
                "heads(::merge_point(a | b) & author)",
                mp.ancestors().intersection(&author_filter).heads(),
            ),
            ("latest(::merge_point(a | b), 1)", mp.ancestors().latest(1)),
            (
                "ancestors(merge_point(a | b), 999999999) & author",
                mp.ancestors_range(0..999_999_999)
                    .intersection(&author_filter),
            ),
            (
                "root()::merge_point(a | b)",
                ResolvedRevsetExpression::root().dag_range_to(&mp),
            ),
        ] {
            for (candidate, post_opt) in [
                (expr.clone(), false),
                (jj_lib::revset::optimize(expr), true),
            ] {
                for policy in [strict, streaming] {
                    assert_eq!(
                        validate_resolved_revset_bounded(
                            &candidate,
                            policy,
                            Some(&repo_heads),
                            None,
                            None,
                            post_opt,
                        )
                        .expect_err(&format!(
                            "resolved/optimized must reject {label} (post_opt={post_opt}) under {policy:?}"
                        ))
                        .code(),
                        Code::ResourceExhausted,
                        "{label} (post_opt={post_opt}, {policy:?})"
                    );
                }
            }
        }

        let resolved_bare_anc_mp = mp.ancestors();
        for (candidate, post_opt) in [
            (resolved_bare_anc_mp.clone(), false),
            (jj_lib::revset::optimize(resolved_bare_anc_mp), true),
        ] {
            assert_eq!(
                validate_resolved_revset_bounded(
                    &candidate,
                    strict,
                    Some(&repo_heads),
                    None,
                    None,
                    post_opt,
                )
                .expect_err(&format!(
                    "strict must reject ::merge_point(a | b) (post_opt={post_opt})"
                ))
                .code(),
                Code::ResourceExhausted
            );
            validate_resolved_revset_bounded(
                &candidate,
                streaming,
                Some(&repo_heads),
                None,
                None,
                post_opt,
            )
            .unwrap_or_else(|e| {
                panic!("streaming must allow ::merge_point(a | b) (post_opt={post_opt}): {e}")
            });
        }

        for (label, expr) in [
            ("merge_point(a | b)", mp.clone()),
            (
                "merge_point(a | b) & author",
                mp.intersection(&author_filter),
            ),
            ("merge_point(a | b)::", mp.descendants()),
            (
                "ancestors(merge_point(a | b), 10)",
                mp.ancestors_range(0..10),
            ),
            ("a..merge_point(a | b)", a_expr.range(&mp)),
        ] {
            for (candidate, post_opt) in [
                (expr.clone(), false),
                (jj_lib::revset::optimize(expr), true),
            ] {
                validate_resolved_revset_bounded(
                    &candidate,
                    strict,
                    Some(&repo_heads),
                    None,
                    None,
                    post_opt,
                )
                .unwrap_or_else(|e| panic!("strict must allow {label} (post_opt={post_opt}): {e}"));
            }
        }

        // Local-only `trunk()..merge_point(a | b)` stays allowed both pre- and post-optimize.
        let local_trunk = ResolvedRevsetExpression::commits(vec![])
            .union(&ResolvedRevsetExpression::root())
            .latest(1);
        let trunk_nodes = HashSet::from([std::ptr::from_ref(local_trunk.as_ref())]);
        let trunk_range_mp = local_trunk.range(&mp);
        validate_resolved_revset_bounded(
            &trunk_range_mp,
            strict,
            Some(&repo_heads),
            Some(&trunk_nodes),
            None,
            false,
        )
        .expect("local-only trunk()..merge_point(a | b) must stay allowed pre-optimize");
        let (to_opt, post_trunk, _guards) =
            simplify_builtin_trunk_nodes(&trunk_range_mp, &trunk_nodes);
        let optimized = jj_lib::revset::optimize(to_opt);
        validate_resolved_revset_bounded(
            &optimized,
            strict,
            Some(&repo_heads),
            Some(&post_trunk),
            None,
            true,
        )
        .expect("local-only trunk()..merge_point(a | b) must stay allowed post-optimize");
    }

    #[test]
    fn dag_range_and_connected_allow_non_root_bounded_sets_while_rejecting_root_anchors() {
        let main_id = CommitId::from_bytes(&[0x11; 20]);
        let wc_id = CommitId::from_bytes(&[0x22; 20]);
        let repo_heads = [wc_id.clone()];
        let strict = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: false,
        };
        let streaming = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: true,
        };
        let head_info = HashMap::from([(
            wc_id.clone(),
            CommitValidationInfo {
                min_generation: Some(2),
                committer_timestamp_millis: 1_700_000_000_000,
            },
        )]);

        // Pre-resolution: non-root bounded sets inside `connected(...)` and `::visible_heads()`
        // must pass under both strict and streaming policies.
        for raw in [
            "connected(mutable())",
            r#"connected(main.. & author("a"))"#,
            "connected(merge_point(main | @))",
            "connected(main::)",
            "merge_point(main | @)::visible_heads()",
            "mutable()::visible_heads()",
        ] {
            let parsed = parse_revset_expr(raw, WorkspaceName::DEFAULT, "a@b").unwrap();
            for policy in [strict, streaming] {
                validate_user_revset_bounded(&parsed, policy).unwrap_or_else(|e| {
                    panic!("pre-resolution must allow {raw} under {policy:?}: {e}")
                });
            }
        }

        // Pre-resolution: root-anchored `DagRange` and negated-ancestor / non-shallow ranges over
        // `connected(mutable())` must fail under both strict and streaming policies.
        for raw in [
            "root()::visible_heads()",
            "(root() | @)::visible_heads()",
            "root()::mutable()",
            "root()::merge_point(main | @)",
            "connected(mutable())..",
            "connected(mutable())..visible_heads()",
            r#"::connected(mutable()) & author("nobody")"#,
            r#"connected(mutable())..visible_heads() & author("nobody")"#,
        ] {
            let parsed = parse_revset_expr(raw, WorkspaceName::DEFAULT, "a@b").unwrap();
            for policy in [strict, streaming] {
                assert_eq!(
                    validate_user_revset_bounded(&parsed, policy)
                        .expect_err(&format!(
                            "pre-resolution must reject {raw} under {policy:?}"
                        ))
                        .code(),
                    Code::ResourceExhausted,
                    "{raw} ({policy:?})"
                );
            }
        }

        // Bare unbounded ancestor walk over `connected(mutable())` remains rejected under strict
        // mode (and allowed under streaming).
        let bare_anc_conn =
            parse_revset_expr("::connected(mutable())", WorkspaceName::DEFAULT, "a@b").unwrap();
        assert_eq!(
            validate_user_revset_bounded(&bare_anc_conn, strict)
                .expect_err("strict pre-resolution must reject ::connected(mutable())")
                .code(),
            Code::ResourceExhausted
        );

        // Post-resolution & post-optimize checks.
        let main_expr = ResolvedRevsetExpression::commits(vec![main_id]);
        let wc_expr = ResolvedRevsetExpression::commits(vec![wc_id]);
        let vh = ResolvedRevsetExpression::visible_heads();
        let mutable_resolved = main_expr.ancestors().negated();
        let author_filter = ResolvedRevsetExpression::filter(RevsetFilterPredicate::AuthorName(
            StringExpression::substring("a"),
        ));
        let mp = main_expr.union(&wc_expr).merge_point();
        let main_desc = main_expr.descendants();
        let connected_mutable = mutable_resolved.connected();

        for (label, expr) in [
            ("connected(mutable())", connected_mutable.clone()),
            (
                "connected(main.. & author)",
                mutable_resolved.intersection(&author_filter).connected(),
            ),
            ("connected(merge_point(main | @))", mp.connected()),
            ("connected(main::)", main_desc.connected()),
            (
                "merge_point(main | @)::visible_heads()",
                mp.dag_range_to(&vh),
            ),
            (
                "mutable()::visible_heads()",
                mutable_resolved.dag_range_to(&vh),
            ),
        ] {
            for (candidate, post_opt) in [
                (expr.clone(), false),
                (jj_lib::revset::optimize(expr), true),
            ] {
                for policy in [strict, streaming] {
                    validate_resolved_revset_bounded(
                        &candidate,
                        policy,
                        Some(&repo_heads),
                        None,
                        Some(&head_info),
                        post_opt,
                    )
                    .unwrap_or_else(|e| {
                        panic!(
                            "resolved/optimized must allow {label} (post_opt={post_opt}) under {policy:?}: {e}"
                        )
                    });
                }
            }
        }

        // Root-anchored `DagRange` and `connected(ancestors(visible_heads(), 4096))` (caught by
        // Stage 2/3 `min_gen` enforcement) must fail under both strict and streaming policies.
        for (label, expr) in [
            (
                "root()::visible_heads()",
                ResolvedRevsetExpression::root().dag_range_to(&vh),
            ),
            (
                "(root() | @)::visible_heads()",
                ResolvedRevsetExpression::root()
                    .union(&wc_expr)
                    .dag_range_to(&vh),
            ),
            (
                "root()::mutable()",
                ResolvedRevsetExpression::root().dag_range_to(&mutable_resolved),
            ),
            (
                "root()::merge_point(main | @)",
                ResolvedRevsetExpression::root().dag_range_to(&mp),
            ),
            (
                "connected(ancestors(visible_heads(), 4096))",
                vh.ancestors_range(0..4096).connected(),
            ),
            (
                "::connected(mutable()) & author",
                connected_mutable.ancestors().intersection(&author_filter),
            ),
        ] {
            for (candidate, post_opt) in [
                (expr.clone(), false),
                (jj_lib::revset::optimize(expr), true),
            ] {
                for policy in [strict, streaming] {
                    assert_eq!(
                        validate_resolved_revset_bounded(
                            &candidate,
                            policy,
                            Some(&repo_heads),
                            None,
                            Some(&head_info),
                            post_opt,
                        )
                        .expect_err(&format!(
                            "resolved/optimized must reject {label} (post_opt={post_opt}) under {policy:?}"
                        ))
                        .code(),
                        Code::ResourceExhausted,
                        "{label} (post_opt={post_opt}, {policy:?})"
                    );
                }
            }
        }

        // `connected(mutable())..` and `connected(mutable())..visible_heads()` fail under BOTH
        // strict and streaming policies (both pre- and post-optimize); bare
        // `::connected(mutable())` stays rejected under strict mode.
        let connected_mut_range = connected_mutable.ancestors().negated();
        for (label, expr) in [
            ("connected(mutable())..", connected_mut_range),
            (
                "connected(mutable())..visible_heads()",
                connected_mutable.range(&vh),
            ),
        ] {
            for (candidate, post_opt) in [
                (expr.clone(), false),
                (jj_lib::revset::optimize(expr), true),
            ] {
                for policy in [strict, streaming] {
                    assert_eq!(
                        validate_resolved_revset_bounded(
                            &candidate,
                            policy,
                            Some(&repo_heads),
                            None,
                            Some(&head_info),
                            post_opt,
                        )
                        .expect_err(&format!(
                            "{policy:?} must reject {label} (post_opt={post_opt})"
                        ))
                        .code(),
                        Code::ResourceExhausted,
                        "{label} (post_opt={post_opt}, {policy:?})"
                    );
                }
            }
        }
        let anc_connected_mut = connected_mutable.ancestors();
        for (candidate, post_opt) in [
            (anc_connected_mut.clone(), false),
            (jj_lib::revset::optimize(anc_connected_mut), true),
        ] {
            assert_eq!(
                validate_resolved_revset_bounded(
                    &candidate,
                    strict,
                    Some(&repo_heads),
                    None,
                    Some(&head_info),
                    post_opt,
                )
                .expect_err(&format!(
                    "strict must reject ::connected(mutable()) (post_opt={post_opt})"
                ))
                .code(),
                Code::ResourceExhausted
            );
        }
    }

    #[test]
    fn roots_and_fork_point_reject_root_anchored_visible_heads_and_non_shallow_subtraction() {
        let main_id = CommitId::from_bytes(&[0x11; 20]);
        let wc_id = CommitId::from_bytes(&[0x22; 20]);
        let repo_heads = [wc_id.clone()];
        let strict = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: false,
        };
        let streaming = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: true,
        };
        let head_info = HashMap::from([(
            wc_id.clone(),
            CommitValidationInfo {
                min_generation: Some(2),
                committer_timestamp_millis: 1_700_000_000_000,
            },
        )]);

        // Pre-resolution rejected set: F1 (`roots`), F2 (`fork_point`), F4 (`~heads`).
        for raw in [
            "roots(root() | visible_heads())",
            "roots(root() | mutable())",
            "roots(root() | main::)",
            "roots(root() | merge_point(main | @))",
            "~roots(root() | @)",
            "all() ~ roots(root() | @)",
            "visible() & ~roots(root() | @)",
            "fork_point(root() | visible_heads())",
            "fork_point(root() | mutable())",
            "fork_point(root() | main::)",
            "fork_point(root() | merge_point(main | @))",
            "~heads(main | @)",
            "all() ~ heads(main | @)",
            "visible() & ~heads(main | @)",
            "~heads(root() | @)",
        ] {
            let parsed = parse_revset_expr(raw, WorkspaceName::DEFAULT, "a@b").unwrap();
            for policy in [strict, streaming] {
                assert_eq!(
                    validate_user_revset_bounded(&parsed, policy)
                        .expect_err(&format!(
                            "pre-resolution must reject {raw} under {policy:?}"
                        ))
                        .code(),
                    Code::ResourceExhausted,
                    "{raw} ({policy:?})"
                );
            }
        }

        // Pre-resolution allowed set.
        for raw in [
            "roots(mutable())",
            "roots(main..)",
            "roots(main::)",
            "roots(::@)",
            "roots(root() | @)",
            "::@ & ~roots(root() | @)",
            "fork_point(trunk() | @)",
            "fork_point(main | @)",
            "fork_point(visible_heads())",
            "fork_point(mutable())",
            "fork_point(root() | @)",
            "heads(main | @)",
            "::@ & ~heads(main | @)",
        ] {
            let parsed = parse_revset_expr(raw, WorkspaceName::DEFAULT, "a@b").unwrap();
            for policy in [strict, streaming] {
                validate_user_revset_bounded(&parsed, policy).unwrap_or_else(|e| {
                    panic!("pre-resolution must allow {raw} under {policy:?}: {e}")
                });
            }
        }

        // Post-resolution & post-optimize checks, including Stage 2/3 `min_gen` enforcement on
        // `roots(ancestors(visible_heads(), 4096))` and `fork_point(ancestors(visible_heads(), 4096))`.
        let main_expr = ResolvedRevsetExpression::commits(vec![main_id]);
        let wc_expr = ResolvedRevsetExpression::commits(vec![wc_id]);
        let root_expr = ResolvedRevsetExpression::root();
        let vh = ResolvedRevsetExpression::visible_heads();
        let visible_resolved = vh.ancestors();
        let mutable_resolved = main_expr.ancestors().negated();
        let main_desc = main_expr.descendants();
        let mp = main_expr.union(&wc_expr).merge_point();

        // `validation_metadata_needs` requests generations for `fork_point(ancestors(..., 4096))`
        // without triggering fetches on bare `fork_point(visible_heads())`.
        assert!(
            validation_metadata_needs(&vh.ancestors_range(0..4096).fork_point()).needs_generations
        );
        assert!(validation_metadata_needs(&vh.ancestors_range(0..4096).roots()).needs_generations);
        assert!(!validation_metadata_needs(&vh.fork_point()).needs_generations);

        for (label, expr) in [
            (
                "roots(root() | visible_heads())",
                root_expr.union(&vh).roots(),
            ),
            (
                "roots(root() | mutable())",
                root_expr.union(&mutable_resolved).roots(),
            ),
            (
                "roots(root() | main::)",
                root_expr.union(&main_desc).roots(),
            ),
            (
                "roots(root() | merge_point(main | @))",
                root_expr.union(&mp).roots(),
            ),
            (
                "roots(ancestors(visible_heads(), 4096))",
                vh.ancestors_range(0..4096).roots(),
            ),
            (
                "~roots(root() | @)",
                root_expr.union(&wc_expr).roots().negated(),
            ),
            (
                "all() ~ roots(root() | @)",
                ResolvedRevsetExpression::all().minus(&root_expr.union(&wc_expr).roots()),
            ),
            (
                "visible() & ~roots(root() | @)",
                visible_resolved.intersection(&root_expr.union(&wc_expr).roots().negated()),
            ),
            (
                "fork_point(root() | visible_heads())",
                root_expr.union(&vh).fork_point(),
            ),
            (
                "fork_point(root() | mutable())",
                root_expr.union(&mutable_resolved).fork_point(),
            ),
            (
                "fork_point(root() | main::)",
                root_expr.union(&main_desc).fork_point(),
            ),
            (
                "fork_point(root() | merge_point(main | @))",
                root_expr.union(&mp).fork_point(),
            ),
            (
                "fork_point(ancestors(visible_heads(), 4096))",
                vh.ancestors_range(0..4096).fork_point(),
            ),
            (
                "~heads(main | @)",
                main_expr.union(&wc_expr).heads().negated(),
            ),
            (
                "all() ~ heads(main | @)",
                ResolvedRevsetExpression::all().minus(&main_expr.union(&wc_expr).heads()),
            ),
            (
                "visible() & ~heads(main | @)",
                visible_resolved.intersection(&main_expr.union(&wc_expr).heads().negated()),
            ),
        ] {
            for (candidate, post_opt) in [
                (expr.clone(), false),
                (jj_lib::revset::optimize(expr), true),
            ] {
                for policy in [strict, streaming] {
                    assert_eq!(
                        validate_resolved_revset_bounded(
                            &candidate,
                            policy,
                            Some(&repo_heads),
                            None,
                            Some(&head_info),
                            post_opt,
                        )
                        .expect_err(&format!(
                            "resolved/optimized must reject {label} (post_opt={post_opt}) under {policy:?}"
                        ))
                        .code(),
                        Code::ResourceExhausted,
                        "{label} (post_opt={post_opt}, {policy:?})"
                    );
                }
            }
        }

        for (label, expr) in [
            ("roots(mutable())", mutable_resolved.roots()),
            ("roots(main::)", main_desc.roots()),
            ("roots(::@)", wc_expr.ancestors().roots()),
            ("roots(root() | @)", root_expr.union(&wc_expr).roots()),
            (
                "::@ & ~roots(root() | @)",
                wc_expr
                    .ancestors()
                    .intersection(&root_expr.union(&wc_expr).roots().negated()),
            ),
            (
                "fork_point(main | @)",
                main_expr.union(&wc_expr).fork_point(),
            ),
            ("fork_point(visible_heads())", vh.fork_point()),
            ("fork_point(mutable())", mutable_resolved.fork_point()),
            (
                "fork_point(root() | @)",
                root_expr.union(&wc_expr).fork_point(),
            ),
            ("heads(main | @)", main_expr.union(&wc_expr).heads()),
            (
                "::@ & ~heads(main | @)",
                wc_expr
                    .ancestors()
                    .intersection(&main_expr.union(&wc_expr).heads().negated()),
            ),
        ] {
            for (candidate, post_opt) in [
                (expr.clone(), false),
                (jj_lib::revset::optimize(expr), true),
            ] {
                for policy in [strict, streaming] {
                    validate_resolved_revset_bounded(
                        &candidate,
                        policy,
                        Some(&repo_heads),
                        None,
                        Some(&head_info),
                        post_opt,
                    )
                    .unwrap_or_else(|e| {
                        panic!(
                            "resolved/optimized must allow {label} (post_opt={post_opt}) under {policy:?}: {e}"
                        )
                    });
                }
            }
        }
    }

    #[test]
    fn streaming_range_and_negated_ancestors_reject_non_shallow_eager_roots() {
        let root_id = CommitId::from_bytes(&jj_server_common::ROOT_COMMIT_ID_BYTES);
        let main_id = CommitId::from_bytes(&[0x11; 20]);
        let wc_id = CommitId::from_bytes(&[0x22; 20]);
        let repo_heads = [wc_id.clone()];
        let strict = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: false,
        };
        let streaming = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: true,
        };

        // Pre-resolution rejected set under both strict and streaming policies (F3).
        for raw in [
            "connected(mutable())..visible_heads()",
            "(main::)..visible_heads()",
            "merge_point(main | @)..visible_heads()",
            "parents(visible_heads(), 4095)..visible_heads()",
            r#"(::@ & description("")).."#,
            r#"(::@ & diff_contains("never")).."#,
            "(root()::@)..",
            "parents(@, 999999999)..",
            "roots(::@)..",
            "fork_point(root() | @)..",
            "visible() ~ ::(root()::@)",
            r#"all() ~ ::(::@ & description(""))"#,
            "(root()::@)..visible_heads()",
            "visible() ~ (::root() | ::(root()::@))",
            "~present(::(root()::@))",
            "visible() ~ at_operation(0000, ::root())",
            "heads(root())..visible_heads()",
        ] {
            let parsed = parse_revset_expr(raw, WorkspaceName::DEFAULT, "a@b").unwrap();
            for policy in [strict, streaming] {
                assert_eq!(
                    validate_user_revset_bounded(&parsed, policy)
                        .expect_err(&format!(
                            "pre-resolution must reject non-shallow range/negation {raw} under {policy:?}"
                        ))
                        .code(),
                    Code::ResourceExhausted,
                    "{raw} ({policy:?})"
                );
            }
        }

        // Pre-resolution allowed streaming queries (including `visible() ~ ::trunk()`,
        // `visible() ~ immutable()`, and shallow ancestor unions).
        for raw in [
            "root()..",
            "none()..",
            "visible() & ~::main",
            "visible() ~ ::main",
            "visible() ~ ::trunk()",
            "visible() ~ immutable()",
            "visible() ~ (::root() | ::none())",
            "~present(::root())",
            "mutable()",
            "trunk()..",
            "heads(::@)..",
            "main--..main & ~empty()",
        ] {
            let parsed = parse_revset_expr(raw, WorkspaceName::DEFAULT, "a@b").unwrap();
            validate_user_revset_bounded(&parsed, streaming)
                .unwrap_or_else(|e| panic!("streaming pre-resolution must allow {raw}: {e}"));
        }

        // Post-resolution & post-optimize checks.
        let main_expr = ResolvedRevsetExpression::commits(vec![main_id]);
        let wc_expr = ResolvedRevsetExpression::commits(vec![wc_id]);
        let root_expr = ResolvedRevsetExpression::root();
        let vh = ResolvedRevsetExpression::visible_heads();
        let visible_resolved = vh.ancestors();
        let mutable_resolved = main_expr.ancestors().negated();
        let main_desc = main_expr.descendants();
        let mp = main_expr.union(&wc_expr).merge_point();
        let desc_filter = ResolvedRevsetExpression::filter(RevsetFilterPredicate::Description(
            StringExpression::substring(""),
        ));
        let diff_filter = ResolvedRevsetExpression::filter(RevsetFilterPredicate::DiffLines {
            text: StringExpression::substring("never"),
            files: jj_lib::fileset::FilesetExpression::all(),
            side: jj_lib::revset::DiffMatchSide::Either,
        });
        let root_dag_wc = root_expr.dag_range_to(&wc_expr);
        let anc_wc_desc = wc_expr.ancestors().intersection(&desc_filter);
        let anc_wc_diff = wc_expr.ancestors().intersection(&diff_filter);
        let deep_parents_wc = wc_expr.ancestors_range(999_999_999..1_000_000_000);
        let deep_parents_vh = vh.ancestors_range(4095..4096);
        let scoped_anc_root = Arc::new(ResolvedRevsetExpression::WithinVisibility {
            candidates: root_expr.ancestors(),
            visible_heads: vec![root_id.clone()],
        });

        for (label, expr) in [
            (
                "connected(mutable())..visible_heads()",
                mutable_resolved.connected().range(&vh),
            ),
            ("(main::)..visible_heads()", main_desc.range(&vh)),
            ("merge_point(main | @)..visible_heads()", mp.range(&vh)),
            (
                "parents(visible_heads(), 4095)..visible_heads()",
                deep_parents_vh.range(&vh),
            ),
            (
                r#"(::@ & description("")).."#,
                anc_wc_desc.ancestors().negated(),
            ),
            (
                r#"(::@ & diff_contains("never")).."#,
                anc_wc_diff.ancestors().negated(),
            ),
            ("(root()::@)..", root_dag_wc.ancestors().negated()),
            (
                "parents(@, 999999999)..",
                deep_parents_wc.ancestors().negated(),
            ),
            (
                "roots(::@)..",
                wc_expr.ancestors().roots().ancestors().negated(),
            ),
            (
                "fork_point(root() | @)..",
                root_expr.union(&wc_expr).fork_point().ancestors().negated(),
            ),
            (
                "visible() ~ ::(root()::@)",
                visible_resolved.minus(&root_dag_wc.ancestors()),
            ),
            (
                r#"all() ~ ::(::@ & description(""))"#,
                ResolvedRevsetExpression::all().minus(&anc_wc_desc.ancestors()),
            ),
            ("(root()::@)..visible_heads()", root_dag_wc.range(&vh)),
            (
                "visible() ~ (::root() | ::(root()::@))",
                visible_resolved.minus(&root_expr.ancestors().union(&root_dag_wc.ancestors())),
            ),
            (
                "visible() ~ WithinVisibility(::root())",
                visible_resolved.minus(&scoped_anc_root),
            ),
            (
                "heads(root())..visible_heads()",
                root_expr.heads().range(&vh),
            ),
        ] {
            for (candidate, post_opt) in [
                (expr.clone(), false),
                (jj_lib::revset::optimize(expr), true),
            ] {
                for policy in [strict, streaming] {
                    assert_eq!(
                        validate_resolved_revset_bounded(
                            &candidate,
                            policy,
                            Some(&repo_heads),
                            None,
                            None,
                            post_opt,
                        )
                        .expect_err(&format!(
                            "resolved/optimized must reject {label} (post_opt={post_opt}) under {policy:?}"
                        ))
                        .code(),
                        Code::ResourceExhausted,
                        "{label} (post_opt={post_opt}, {policy:?})"
                    );
                }
            }
        }

        // Local-only `trunk()` (`TRUNK_FALLBACK`, where `has_non_root_stop == true` and
        // `can_subtract_from_stream == false`): `visible() ~ ::trunk()` and
        // `visible() ~ immutable()` remain allowed under streaming both pre- and post-optimize,
        // and `trunk()..` / `mutable()` remain allowed under strict mode.
        let local_trunk = ResolvedRevsetExpression::commits(vec![])
            .union(&root_expr)
            .latest(1);
        let trunk_nodes = HashSet::from([std::ptr::from_ref(local_trunk.as_ref())]);
        let local_immutable = local_trunk.union(&root_expr).ancestors();
        for (label, expr, allow_strict) in [
            ("root()..", root_expr.ancestors().negated(), false),
            (
                "none()..",
                ResolvedRevsetExpression::none().ancestors().negated(),
                false,
            ),
            (
                "Commits([])..",
                ResolvedRevsetExpression::commits(vec![])
                    .ancestors()
                    .negated(),
                false,
            ),
            (
                "Commits([root])..",
                ResolvedRevsetExpression::commits(vec![root_id])
                    .ancestors()
                    .negated(),
                false,
            ),
            (
                "visible() ~ ::main",
                visible_resolved.minus(&main_expr.ancestors()),
                false,
            ),
            (
                "visible() ~ ::trunk()",
                visible_resolved.minus(&local_trunk.ancestors()),
                false,
            ),
            (
                "visible() ~ immutable()",
                visible_resolved.minus(&local_immutable),
                false,
            ),
            (
                "visible() ~ (::root() | ::none())",
                visible_resolved.minus(
                    &root_expr
                        .ancestors()
                        .union(&ResolvedRevsetExpression::none().ancestors()),
                ),
                false,
            ),
            ("trunk()..", local_trunk.ancestors().negated(), true),
            ("mutable()", local_immutable.negated(), true),
            (
                "heads(::@)..",
                wc_expr.ancestors().heads().ancestors().negated(),
                true,
            ),
        ] {
            validate_resolved_revset_bounded(
                &expr,
                streaming,
                Some(&repo_heads),
                Some(&trunk_nodes),
                None,
                false,
            )
            .unwrap_or_else(|e| panic!("pre-optimize streaming must allow {label}: {e}"));
            if allow_strict {
                validate_resolved_revset_bounded(
                    &expr,
                    strict,
                    Some(&repo_heads),
                    Some(&trunk_nodes),
                    None,
                    false,
                )
                .unwrap_or_else(|e| panic!("pre-optimize strict must allow {label}: {e}"));
            }
            let (to_opt, post_trunk, _guards) = simplify_builtin_trunk_nodes(&expr, &trunk_nodes);
            let optimized = jj_lib::revset::optimize(to_opt);
            validate_resolved_revset_bounded(
                &optimized,
                streaming,
                Some(&repo_heads),
                Some(&post_trunk),
                None,
                true,
            )
            .unwrap_or_else(|e| panic!("post-optimize streaming must allow {label}: {e}"));
            if allow_strict {
                validate_resolved_revset_bounded(
                    &optimized,
                    strict,
                    Some(&repo_heads),
                    Some(&post_trunk),
                    None,
                    true,
                )
                .unwrap_or_else(|e| panic!("post-optimize strict must allow {label}: {e}"));
            }
        }
    }

    #[test]
    fn heads_rejects_root_anchored_visible_heads_walks_while_allowing_bounded_heads() {
        let main_id = CommitId::from_bytes(&[0x11; 20]);
        let wc_id = CommitId::from_bytes(&[0x22; 20]);
        let repo_heads = [wc_id.clone()];
        let strict = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: false,
        };
        let streaming = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: true,
        };
        let head_info = HashMap::from([(
            wc_id.clone(),
            CommitValidationInfo {
                min_generation: Some(2),
                committer_timestamp_millis: 1_700_000_000_000,
            },
        )]);

        // Pre-resolution rejected set: root-anchored `visible_heads()`-tainted `heads(...)` walks.
        for raw in [
            "heads(root() | visible_heads())",
            "heads(root() | mutable())",
            "heads(root() | main::)",
            "heads(root() | merge_point(main | @))",
            "heads(root() | visible_heads())::",
            "heads(root() | visible_heads())..",
        ] {
            let parsed = parse_revset_expr(raw, WorkspaceName::DEFAULT, "a@b").unwrap();
            for policy in [strict, streaming] {
                assert_eq!(
                    validate_user_revset_bounded(&parsed, policy)
                        .expect_err(&format!(
                            "pre-resolution must reject {raw} under {policy:?}"
                        ))
                        .code(),
                    Code::ResourceExhausted,
                    "{raw} ({policy:?})"
                );
            }
        }

        // Pre-resolution allowed set.
        for raw in [
            "heads(::@)",
            "heads(main | @)",
            "heads(root() | @)",
            "heads(immutable())",
            "heads(visible_heads())",
            "heads(mutable())",
            "heads(::@)::",
            "heads(::@)..",
        ] {
            let parsed = parse_revset_expr(raw, WorkspaceName::DEFAULT, "a@b").unwrap();
            for policy in [strict, streaming] {
                validate_user_revset_bounded(&parsed, policy).unwrap_or_else(|e| {
                    panic!("pre-resolution must allow {raw} under {policy:?}: {e}")
                });
            }
        }

        // Post-resolution & post-optimize checks (including Stage 2/3 `min_gen` enforcement on
        // `heads(ancestors(visible_heads(), 4096))`).
        let main_expr = ResolvedRevsetExpression::commits(vec![main_id]);
        let wc_expr = ResolvedRevsetExpression::commits(vec![wc_id]);
        let root_expr = ResolvedRevsetExpression::root();
        let vh = ResolvedRevsetExpression::visible_heads();
        let mutable_resolved = main_expr.ancestors().negated();
        let main_desc = main_expr.descendants();
        let mp = main_expr.union(&wc_expr).merge_point();
        let local_trunk = ResolvedRevsetExpression::commits(vec![])
            .union(&root_expr)
            .latest(1);
        let trunk_nodes = HashSet::from([std::ptr::from_ref(local_trunk.as_ref())]);
        let local_immutable = local_trunk.union(&root_expr).ancestors();

        // `validation_metadata_needs` requests generations for `heads(ancestors(..., 4096))`
        // without triggering fetches on bare `heads(visible_heads())`.
        assert!(validation_metadata_needs(&vh.ancestors_range(0..4096).heads()).needs_generations);
        assert!(!validation_metadata_needs(&vh.heads()).needs_generations);

        for (label, expr) in [
            (
                "heads(root() | visible_heads())",
                root_expr.union(&vh).heads(),
            ),
            (
                "heads(root() | mutable())",
                root_expr.union(&mutable_resolved).heads(),
            ),
            (
                "heads(root() | main::)",
                root_expr.union(&main_desc).heads(),
            ),
            (
                "heads(root() | merge_point(main | @))",
                root_expr.union(&mp).heads(),
            ),
            (
                "heads(ancestors(visible_heads(), 4096))",
                vh.ancestors_range(0..4096).heads(),
            ),
            (
                "heads(root() | visible_heads())::",
                root_expr.union(&vh).heads().descendants(),
            ),
            (
                "heads(root() | visible_heads())..",
                root_expr.union(&vh).heads().ancestors().negated(),
            ),
        ] {
            for (candidate, post_opt) in [
                (expr.clone(), false),
                (jj_lib::revset::optimize(expr), true),
            ] {
                for policy in [strict, streaming] {
                    assert_eq!(
                        validate_resolved_revset_bounded(
                            &candidate,
                            policy,
                            Some(&repo_heads),
                            None,
                            Some(&head_info),
                            post_opt,
                        )
                        .expect_err(&format!(
                            "resolved/optimized must reject {label} (post_opt={post_opt}) under {policy:?}"
                        ))
                        .code(),
                        Code::ResourceExhausted,
                        "{label} (post_opt={post_opt}, {policy:?})"
                    );
                }
            }
        }

        for (label, expr) in [
            ("heads(::@)", wc_expr.ancestors().heads()),
            ("heads(main | @)", main_expr.union(&wc_expr).heads()),
            ("heads(root() | @)", root_expr.union(&wc_expr).heads()),
            ("heads(immutable())", local_immutable.heads()),
            ("heads(visible_heads())", vh.heads()),
            ("heads(mutable())", local_immutable.negated().heads()),
            ("heads(::@)::", wc_expr.ancestors().heads().descendants()),
            (
                "heads(::@)..",
                wc_expr.ancestors().heads().ancestors().negated(),
            ),
        ] {
            for policy in [strict, streaming] {
                validate_resolved_revset_bounded(
                    &expr,
                    policy,
                    Some(&repo_heads),
                    Some(&trunk_nodes),
                    Some(&head_info),
                    false,
                )
                .unwrap_or_else(|e| {
                    panic!("pre-optimize must allow {label} under {policy:?}: {e}")
                });
            }
            let (to_opt, post_trunk, _guards) = simplify_builtin_trunk_nodes(&expr, &trunk_nodes);
            let optimized = jj_lib::revset::optimize(to_opt);
            for policy in [strict, streaming] {
                validate_resolved_revset_bounded(
                    &optimized,
                    policy,
                    Some(&repo_heads),
                    Some(&post_trunk),
                    Some(&head_info),
                    true,
                )
                .unwrap_or_else(|e| {
                    panic!("post-optimize must allow {label} under {policy:?}: {e}")
                });
            }
        }
    }

    #[test]
    fn empty_generation_and_zero_count_preserve_root_anchor_and_stream_subtraction_guards() {
        let wc_id = CommitId::from_bytes(&[0x22; 20]);
        let repo_heads = [wc_id.clone()];
        let strict = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: false,
        };
        let streaming = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: true,
        };
        let gen1_info = HashMap::from([(
            wc_id.clone(),
            CommitValidationInfo {
                min_generation: Some(1),
                committer_timestamp_millis: 1_700_000_000_000,
            },
        )]);

        // Pre-resolution rejected set under both strict and streaming policies.
        for raw in [
            "descendants(root(), 0)",
            r#"~exactly(::@ & diff_contains("never"), 0)"#,
            r#"exactly(::@ & diff_contains("never"), 0).."#,
            "~ancestors(..@, 0)",
            "ancestors(..@, 0)..",
            "~descendants(root()::@, 0)",
            "~descendants(@, 0)",
            "descendants(@, 0)..",
            "~latest(root()::@, 0)",
            "latest(root()::@, 0)..",
        ] {
            let parsed = parse_revset_expr(raw, WorkspaceName::DEFAULT, "a@b").unwrap();
            for policy in [strict, streaming] {
                assert_eq!(
                    validate_user_revset_bounded(&parsed, policy)
                        .expect_err(&format!(
                            "pre-resolution must reject {raw} under {policy:?}"
                        ))
                        .code(),
                    Code::ResourceExhausted,
                    "{raw} ({policy:?})"
                );
            }
        }

        // Pre-resolution allowed set: `descendants(@, 0)` passes both strict and streaming;
        // shallow `~exactly(none(), 0)` passes streaming and fails strict.
        let desc_wc_0 =
            parse_revset_expr("descendants(@, 0)", WorkspaceName::DEFAULT, "a@b").unwrap();
        for policy in [strict, streaming] {
            validate_user_revset_bounded(&desc_wc_0, policy)
                .unwrap_or_else(|e| panic!("must allow descendants(@, 0) under {policy:?}: {e}"));
        }
        let not_exactly_none_0 =
            parse_revset_expr("~exactly(none(), 0)", WorkspaceName::DEFAULT, "a@b").unwrap();
        assert_eq!(
            validate_user_revset_bounded(&not_exactly_none_0, strict)
                .expect_err("strict must reject ~exactly(none(), 0)")
                .code(),
            Code::ResourceExhausted
        );
        validate_user_revset_bounded(&not_exactly_none_0, streaming)
            .expect("streaming must allow ~exactly(none(), 0)");

        // Post-resolution & post-optimize checks.
        let wc_expr = ResolvedRevsetExpression::commits(vec![wc_id]);
        let root_expr = ResolvedRevsetExpression::root();
        let diff_filter = ResolvedRevsetExpression::filter(RevsetFilterPredicate::DiffLines {
            text: StringExpression::substring("never"),
            files: jj_lib::fileset::FilesetExpression::all(),
            side: jj_lib::revset::DiffMatchSide::Either,
        });
        let anc_wc_diff = wc_expr.ancestors().intersection(&diff_filter);
        let range_root_wc = root_expr.range(&wc_expr);
        let dag_root_wc = root_expr.dag_range_to(&wc_expr);
        let empty_range = Arc::new(ResolvedRevsetExpression::Range {
            roots: wc_expr.clone(),
            heads: wc_expr.clone(),
            generation: 0..0,
            parents_range: jj_lib::revset::PARENTS_RANGE_FULL,
        });

        // `validation_metadata_needs` requests generations for `descendants(@-, 0)` even when
        // `generation.is_empty()` so Stage 2/3 catches root-anchored empty-gen `Descendants`.
        assert!(
            validation_metadata_needs(&wc_expr.parents().descendants_range(0..0)).needs_generations
        );
        assert!(!validation_metadata_needs(&wc_expr.descendants_range(0..0)).needs_generations);

        for (label, expr) in [
            ("descendants(root(), 0)", root_expr.descendants_range(0..0)),
            (
                "descendants(@-, 0) on 1-commit repo",
                wc_expr.parents().descendants_range(0..0),
            ),
            (
                r#"~exactly(::@ & diff_contains("never"), 0)"#,
                anc_wc_diff.has_size(0).negated(),
            ),
            (
                r#"exactly(::@ & diff_contains("never"), 0).."#,
                anc_wc_diff.has_size(0).ancestors().negated(),
            ),
            (
                "~ancestors(..@, 0)",
                range_root_wc.ancestors_range(0..0).negated(),
            ),
            (
                "ancestors(..@, 0)..",
                range_root_wc.ancestors_range(0..0).ancestors().negated(),
            ),
            (
                "~descendants(root()::@, 0)",
                dag_root_wc.descendants_range(0..0).negated(),
            ),
            (
                "~descendants(@, 0)",
                wc_expr.descendants_range(0..0).negated(),
            ),
            (
                "descendants(@, 0)..",
                wc_expr.descendants_range(0..0).ancestors().negated(),
            ),
            ("~latest(root()::@, 0)", dag_root_wc.latest(0).negated()),
            (
                "latest(root()::@, 0)..",
                dag_root_wc.latest(0).ancestors().negated(),
            ),
            ("~Range(@, @, 0..0)", empty_range.negated()),
            ("Range(@, @, 0..0)..", empty_range.ancestors().negated()),
        ] {
            for (candidate, post_opt) in [
                (expr.clone(), false),
                (jj_lib::revset::optimize(expr), true),
            ] {
                for policy in [strict, streaming] {
                    assert_eq!(
                        validate_resolved_revset_bounded(
                            &candidate,
                            policy,
                            Some(&repo_heads),
                            None,
                            Some(&gen1_info),
                            post_opt,
                        )
                        .expect_err(&format!(
                            "resolved/optimized must reject {label} (post_opt={post_opt}) under {policy:?}"
                        ))
                        .code(),
                        Code::ResourceExhausted,
                        "{label} (post_opt={post_opt}, {policy:?})"
                    );
                }
            }
        }

        // Allowed post-resolution & post-optimize cases.
        let resolved_desc_wc_0 = wc_expr.descendants_range(0..0);
        for (candidate, post_opt) in [
            (resolved_desc_wc_0.clone(), false),
            (jj_lib::revset::optimize(resolved_desc_wc_0), true),
        ] {
            for policy in [strict, streaming] {
                validate_resolved_revset_bounded(
                    &candidate,
                    policy,
                    Some(&repo_heads),
                    None,
                    Some(&gen1_info),
                    post_opt,
                )
                .unwrap_or_else(|e| {
                    panic!(
                        "must allow descendants(@, 0) (post_opt={post_opt}) under {policy:?}: {e}"
                    )
                });
            }
        }
        let resolved_not_exactly_none_0 = ResolvedRevsetExpression::none().has_size(0).negated();
        for (candidate, post_opt) in [
            (resolved_not_exactly_none_0.clone(), false),
            (jj_lib::revset::optimize(resolved_not_exactly_none_0), true),
        ] {
            assert_eq!(
                validate_resolved_revset_bounded(
                    &candidate,
                    strict,
                    Some(&repo_heads),
                    None,
                    Some(&gen1_info),
                    post_opt,
                )
                .expect_err(&format!(
                    "strict must reject ~exactly(none(), 0) (post_opt={post_opt})"
                ))
                .code(),
                Code::ResourceExhausted
            );
            validate_resolved_revset_bounded(
                &candidate,
                streaming,
                Some(&repo_heads),
                None,
                Some(&gen1_info),
                post_opt,
            )
            .unwrap_or_else(|e| {
                panic!("streaming must allow ~exactly(none(), 0) (post_opt={post_opt}): {e}")
            });
        }
    }
}
