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

//! Bounded, non-interactive server-side read queries (`status`, `diff`, `log`, `show`,
//! `op log`, `evolog`, `resolve`) for agent workflows.

use std::collections::HashSet;
use std::fmt::Write as _;
use std::pin::pin;
use std::sync::Arc;

use chrono::{TimeZone as _, Utc};
use futures::{StreamExt as _, TryStreamExt as _};
use jj_lib::backend::{BackendError, CommitId};
use jj_lib::commit::Commit;
use jj_lib::conflicts::{materialize_tree_value, ConflictMarkerStyle, ConflictMaterializeOptions};
use jj_lib::diff_presentation::unified::{git_diff_part, unified_diff_hunks, DiffLineType};
use jj_lib::diff_presentation::LineCompareMode;
use jj_lib::evolution::walk_predecessors;
use jj_lib::matchers::{EverythingMatcher, Matcher};
use jj_lib::merge::Diff;
use jj_lib::merged_tree::MergedTree;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_walk;
use jj_lib::ref_name::WorkspaceName;
use jj_lib::repo::{ReadonlyRepo, Repo};
use jj_lib::revset::{
    RevsetExpression, RevsetExtensions, RevsetStreamExt as _, SymbolResolver, UserRevsetExpression,
};

use crate::actions::revset_eval::{build_path_matcher, parse_revset_expr};
use crate::hash_utils::encode_change_id_reverse_hex;
use crate::limits;

pub const DEFAULT_QUERY_MAX_BYTES: usize = 65_536;

pub struct QueryExecutionResult {
    pub output: String,
    pub exit_code: i32,
    pub resolved_commit_ids: Vec<String>,
    pub truncated: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DiffFormatMode {
    NameOnly,
    Summary,
    Stat,
    GitUnified,
}

fn backend_err(err: BackendError) -> tonic::Status {
    tonic::Status::internal(format!("jj query backend error: {err}"))
}

fn format_timestamp_iso(millis_since_epoch: i64, tz_offset_mins: i32) -> String {
    let offset_secs = tz_offset_mins.saturating_mul(60);
    if let Some(offset) = chrono::FixedOffset::east_opt(offset_secs) {
        if let chrono::LocalResult::Single(dt) = offset.timestamp_millis_opt(millis_since_epoch) {
            return dt.format("%Y-%m-%d %H:%M:%S %:z").to_string();
        }
    }
    Utc.timestamp_millis_opt(millis_since_epoch)
        .single()
        .map(|dt| dt.format("%Y-%m-%d %H:%M:%S +00:00").to_string())
        .unwrap_or_else(|| format!("{millis_since_epoch}ms"))
}

fn format_commit_oneliner(repo: &ReadonlyRepo, commit: &Commit) -> String {
    let rev_hex = encode_change_id_reverse_hex(commit.change_id().as_bytes());
    let short_change = &rev_hex[..rev_hex.len().min(8)];
    let commit_hex = commit.id().hex();
    let short_commit = &commit_hex[..commit_hex.len().min(8)];

    let bookmarks: Vec<&str> = repo
        .view()
        .local_bookmarks_for_commit(commit.id())
        .map(|(name, _)| name.as_str())
        .collect();
    let bm_part = if bookmarks.is_empty() {
        String::new()
    } else {
        format!(" {}", bookmarks.join(" "))
    };
    let conflict_part = if commit.has_conflict() {
        " (conflict)"
    } else {
        ""
    };
    let desc = commit
        .description()
        .lines()
        .next()
        .filter(|s| !s.is_empty())
        .unwrap_or("(no description set)");

    let author_email = if commit.author().email.is_empty() {
        "(no email set)"
    } else {
        commit.author().email.as_str()
    };
    let ts = format_timestamp_iso(
        commit.committer().timestamp.timestamp.0,
        commit.committer().timestamp.tz_offset,
    );
    format!("{short_change} {author_email} {ts}{bm_part} {short_commit}{conflict_part} {desc}")
}

fn cap_utf8_output(mut s: String, max_bytes: i64) -> (String, bool) {
    let cap = if max_bytes <= 0 {
        DEFAULT_QUERY_MAX_BYTES
    } else {
        max_bytes as usize
    };
    if s.len() <= cap {
        return (s, false);
    }
    let mut end = cap;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s.truncate(end);
    (s, true)
}

fn build_union_revset_expr<S: AsRef<str>>(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    exprs: &[S],
) -> Result<Arc<UserRevsetExpression>, tonic::Status> {
    let user_email = repo.base_repo().settings().user_email();
    let mut parsed = Vec::with_capacity(exprs.len());
    for expr in exprs {
        parsed.push(parse_revset_expr(
            expr.as_ref(),
            workspace_name,
            user_email,
        )?);
    }
    Ok(RevsetExpression::union_all(&parsed))
}

async fn evaluate_union_commits_bounded<S: AsRef<str>>(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    exprs: &[S],
) -> Result<Vec<Commit>, tonic::Status> {
    if exprs.is_empty() {
        return Ok(Vec::new());
    }
    let union_expr = build_union_revset_expr(repo, workspace_name, exprs)?;
    let extensions = RevsetExtensions::default();
    let symbol_resolver = SymbolResolver::new(repo, extensions.symbol_resolvers());
    let resolved = union_expr
        .resolve_user_expression(repo, &symbol_resolver)
        .map_err(|e| tonic::Status::invalid_argument(format!("failed to resolve revset: {e}")))?;
    let revset_iter = resolved
        .evaluate(repo)
        .map_err(|e| tonic::Status::invalid_argument(format!("failed to evaluate revset: {e}")))?;
    let mut stream = pin!(revset_iter.stream().commits(repo.store()));
    let mut commits = Vec::new();
    let mut visited = 0usize;
    while let Some(commit) = stream
        .try_next()
        .await
        .map_err(|e| tonic::Status::internal(format!("revset commit load error: {e}")))?
    {
        visited += 1;
        limits::check_commit_ancestry_visited(visited)?;
        limits::validate_commit_parents(commit.parent_ids().len())?;
        commits.push(commit);
    }
    Ok(commits)
}

async fn evaluate_single_commit_bounded(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    revset_str: &str,
) -> Result<Commit, tonic::Status> {
    let mut commits = evaluate_union_commits_bounded(repo, workspace_name, &[revset_str]).await?;
    match commits.len() {
        1 => commits
            .pop()
            .ok_or_else(|| tonic::Status::internal("single-commit revset unexpectedly empty")),
        0 => Err(tonic::Status::invalid_argument(format!(
            "revset {revset_str:?} resolved to 0 commits"
        ))),
        n => Err(tonic::Status::invalid_argument(format!(
            "revset {revset_str:?} resolved to {n} commits (expected 1)"
        ))),
    }
}

async fn render_tree_diff(
    repo: &ReadonlyRepo,
    from_tree: &MergedTree,
    to_tree: &MergedTree,
    matcher: &dyn Matcher,
    mode: DiffFormatMode,
) -> Result<String, tonic::Status> {
    let mut out = String::new();
    let store = repo.store();
    let mat_opts = ConflictMaterializeOptions {
        marker_style: ConflictMarkerStyle::Diff,
        marker_len: None,
        merge: store.merge_options().clone(),
    };

    // Drain tree-diff entries and drop the stream before materializing blobs so buffered
    // subtree futures never contend on backend connection pools with file reads.
    let mut diff_entries = Vec::new();
    {
        let mut stream = from_tree.diff_stream(to_tree, matcher);
        while let Some(entry) = stream.next().await {
            let values = entry.values.map_err(backend_err)?;
            diff_entries.push((entry.path, values));
        }
    }
    let mut stat_files = 0usize;
    let mut stat_added = 0usize;
    let mut stat_removed = 0usize;

    for (path, values) in diff_entries {
        let path_str = path.as_internal_file_string();

        match mode {
            DiffFormatMode::NameOnly => {
                let _ = writeln!(out, "{path_str}");
            }
            DiffFormatMode::Summary => {
                let status_ch = if values.before.is_absent() {
                    'A'
                } else if values.after.is_absent() {
                    'D'
                } else {
                    'M'
                };
                let _ = writeln!(out, "{status_ch} {path_str}");
            }
            DiffFormatMode::Stat | DiffFormatMode::GitUnified => {
                let before_mat =
                    materialize_tree_value(store, &path, values.before, from_tree.labels())
                        .await
                        .map_err(backend_err)?;
                let after_mat =
                    materialize_tree_value(store, &path, values.after, to_tree.labels())
                        .await
                        .map_err(backend_err)?;

                let left = git_diff_part(&path, before_mat, &mat_opts)
                    .await
                    .map_err(|e| tonic::Status::internal(format!("diff part error: {e}")))?;
                let right = git_diff_part(&path, after_mat, &mat_opts)
                    .await
                    .map_err(|e| tonic::Status::internal(format!("diff part error: {e}")))?;

                if mode == DiffFormatMode::Stat {
                    let hunks = unified_diff_hunks(
                        Diff::new(
                            AsRef::as_ref(&left.content.contents),
                            AsRef::as_ref(&right.content.contents),
                        ),
                        0,
                        LineCompareMode::Exact,
                    );
                    let mut file_add = 0usize;
                    let mut file_rem = 0usize;
                    for h in hunks {
                        for (lt, _) in h.lines {
                            match lt {
                                DiffLineType::Added => file_add += 1,
                                DiffLineType::Removed => file_rem += 1,
                                DiffLineType::Context => {}
                            }
                        }
                    }
                    stat_files += 1;
                    stat_added += file_add;
                    stat_removed += file_rem;
                    let _ = writeln!(
                        out,
                        "{path_str} | {} (+{file_add}, -{file_rem})",
                        file_add + file_rem
                    );
                    continue;
                }

                // GitUnified
                let _ = writeln!(out, "diff --git a/{path_str} b/{path_str}");
                match (left.mode, right.mode) {
                    (None, Some(rm)) => {
                        let _ = writeln!(out, "new file mode {rm}");
                        let _ = writeln!(out, "index {}..{}", left.hash, right.hash);
                        let _ = writeln!(out, "--- /dev/null");
                        let _ = writeln!(out, "+++ b/{path_str}");
                    }
                    (Some(lm), None) => {
                        let _ = writeln!(out, "deleted file mode {lm}");
                        let _ = writeln!(out, "index {}..{}", left.hash, right.hash);
                        let _ = writeln!(out, "--- a/{path_str}");
                        let _ = writeln!(out, "+++ /dev/null");
                    }
                    (Some(lm), Some(rm)) => {
                        if lm != rm {
                            let _ = writeln!(out, "old mode {lm}");
                            let _ = writeln!(out, "new mode {rm}");
                        }
                        let _ = writeln!(out, "index {}..{}", left.hash, right.hash);
                        let _ = writeln!(out, "--- a/{path_str}");
                        let _ = writeln!(out, "+++ b/{path_str}");
                    }
                    (None, None) => continue,
                }

                if left.content.is_binary || right.content.is_binary {
                    let _ = writeln!(out, "Binary files differ");
                    continue;
                }

                let hunks = unified_diff_hunks(
                    Diff::new(
                        AsRef::as_ref(&left.content.contents),
                        AsRef::as_ref(&right.content.contents),
                    ),
                    3,
                    LineCompareMode::Exact,
                );
                for hunk in hunks {
                    let l_len = hunk.left_line_range.len();
                    let r_len = hunk.right_line_range.len();
                    let l_start = if l_len == 0 {
                        hunk.left_line_range.start
                    } else {
                        hunk.left_line_range.start + 1
                    };
                    let r_start = if r_len == 0 {
                        hunk.right_line_range.start
                    } else {
                        hunk.right_line_range.start + 1
                    };
                    let _ = writeln!(out, "@@ -{l_start},{l_len} +{r_start},{r_len} @@");
                    for (line_type, tokens) in hunk.lines {
                        let prefix = match line_type {
                            DiffLineType::Context => ' ',
                            DiffLineType::Removed => '-',
                            DiffLineType::Added => '+',
                        };
                        out.push(prefix);
                        let mut ended_with_nl = false;
                        for (_, bytes) in tokens {
                            let text = String::from_utf8_lossy(bytes);
                            ended_with_nl = bytes.ends_with(b"\n");
                            out.push_str(&text);
                        }
                        if !ended_with_nl {
                            out.push_str("\n\\ No newline at end of file\n");
                        }
                    }
                }
            }
        }
    }

    if mode == DiffFormatMode::Stat {
        let _ = writeln!(
            out,
            "{stat_files} files changed, {stat_added} insertions(+), {stat_removed} deletions(-)"
        );
    }

    Ok(out)
}

/// Executes a bounded read query (`status`, `diff`, `log`, `show`, `op log`, `evolog`, `resolve`)
/// on an already-snapshotted `ReadonlyRepo`.
pub async fn execute_query(
    repo: &Arc<ReadonlyRepo>,
    workspace_name: &WorkspaceName,
    wc_commit: &Commit,
    command: &str,
    args: &[String],
    max_bytes: i64,
) -> Result<QueryExecutionResult, tonic::Status> {
    let normalized_cmd = command.trim();
    let (effective_cmd, effective_args): (&str, &[String]) =
        if normalized_cmd == "op" && args.first().map(String::as_str) == Some("log") {
            ("op log", &args[1..])
        } else {
            (normalized_cmd, args)
        };

    let (raw_output, exit_code, resolved_commit_ids) = match effective_cmd {
        "status" | "st" => query_status(repo, wc_commit).await?,
        "diff" => query_diff(repo, workspace_name, wc_commit, effective_args).await?,
        "log" => query_log(repo, workspace_name, wc_commit, effective_args).await?,
        "show" => query_show(repo, workspace_name, wc_commit, effective_args).await?,
        "op log" | "op-log" => query_op_log(repo, effective_args).await?,
        "evolog" | "obslog" => query_evolog(repo, workspace_name, effective_args).await?,
        "resolve" => query_resolve(repo, workspace_name, effective_args).await?,
        "revset" | "resolve-revset" => {
            let expr = effective_args.first().map(String::as_str).unwrap_or("@");
            let commits =
                evaluate_union_commits_bounded(repo.as_ref(), workspace_name, &[expr]).await?;
            let hexes: Vec<String> = commits.iter().map(|c| c.id().hex()).collect();
            let body = hexes.iter().map(|h| format!("{h}\n")).collect::<String>();
            (body, 0, hexes)
        }
        other => {
            return Err(tonic::Status::invalid_argument(format!(
                "unsupported Query command {other:?}; supported commands: status, diff, log, show, op log, evolog, resolve"
            )));
        }
    };

    let (output, truncated) = cap_utf8_output(raw_output, max_bytes);
    Ok(QueryExecutionResult {
        output,
        exit_code,
        resolved_commit_ids,
        truncated,
    })
}

async fn query_status(
    repo: &Arc<ReadonlyRepo>,
    wc_commit: &Commit,
) -> Result<(String, i32, Vec<String>), tonic::Status> {
    limits::validate_commit_parents(wc_commit.parent_ids().len())?;
    let mut out = String::new();
    let parent_tree = wc_commit
        .parent_tree(repo.as_ref())
        .await
        .map_err(backend_err)?;
    let wc_tree = wc_commit.tree();
    let summary = render_tree_diff(
        repo,
        &parent_tree,
        &wc_tree,
        &EverythingMatcher,
        DiffFormatMode::Summary,
    )
    .await?;

    if summary.is_empty() {
        let _ = writeln!(out, "The working copy has no changes.");
    } else {
        let _ = writeln!(out, "Working copy changes:");
        out.push_str(&summary);
    }

    let _ = writeln!(
        out,
        "Working copy  (@) : {}",
        format_commit_oneliner(repo, wc_commit)
    );
    let parents = wc_commit.parents().await.map_err(backend_err)?;
    for parent in &parents {
        let _ = writeln!(
            out,
            "Parent commit (@-): {}",
            format_commit_oneliner(repo, parent)
        );
    }

    if wc_tree.has_conflict() {
        let _ = writeln!(out, "There are unresolved conflicts at these paths:");
        for (path, res) in wc_tree.conflicts() {
            let _ = res.map_err(backend_err)?;
            let _ = writeln!(out, "{}", path.as_internal_file_string());
        }
    }

    Ok((out, 0, vec![wc_commit.id().hex()]))
}

async fn query_diff(
    repo: &Arc<ReadonlyRepo>,
    workspace_name: &WorkspaceName,
    wc_commit: &Commit,
    args: &[String],
) -> Result<(String, i32, Vec<String>), tonic::Status> {
    let mut revisions: Vec<String> = Vec::new();
    let mut from_rev: Option<String> = None;
    let mut to_rev: Option<String> = None;
    let mut mode = DiffFormatMode::GitUnified;
    let mut paths: Vec<String> = Vec::new();
    let mut passthrough_paths = false;

    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if passthrough_paths {
            paths.push(arg.clone());
            i += 1;
            continue;
        }
        match arg.as_str() {
            "--" => passthrough_paths = true,
            "--name-only" => mode = DiffFormatMode::NameOnly,
            "-s" | "--summary" => mode = DiffFormatMode::Summary,
            "--stat" => mode = DiffFormatMode::Stat,
            "--git" => mode = DiffFormatMode::GitUnified,
            "-r" | "--revisions" | "--revision" => {
                i += 1;
                let val = args.get(i).ok_or_else(|| {
                    tonic::Status::invalid_argument(format!("{arg} requires a revision argument"))
                })?;
                revisions.push(val.clone());
            }
            "--from" | "-f" => {
                i += 1;
                let val = args.get(i).ok_or_else(|| {
                    tonic::Status::invalid_argument(format!("{arg} requires a revision argument"))
                })?;
                from_rev = Some(val.clone());
            }
            "--to" | "-t" => {
                i += 1;
                let val = args.get(i).ok_or_else(|| {
                    tonic::Status::invalid_argument(format!("{arg} requires a revision argument"))
                })?;
                to_rev = Some(val.clone());
            }
            s if s.starts_with("-r=") || s.starts_with("--revisions=") => {
                let (_, val) = s.split_once('=').unwrap();
                revisions.push(val.to_string());
            }
            s if s.starts_with("--from=") => {
                let (_, val) = s.split_once('=').unwrap();
                from_rev = Some(val.to_string());
            }
            s if s.starts_with("--to=") => {
                let (_, val) = s.split_once('=').unwrap();
                to_rev = Some(val.to_string());
            }
            s if s.starts_with('-') => {
                return Err(tonic::Status::invalid_argument(format!(
                    "unsupported diff flag {s:?}"
                )));
            }
            _ => paths.push(arg.clone()),
        }
        i += 1;
    }

    let matcher = build_path_matcher(&paths)?;

    if from_rev.is_some() || to_rev.is_some() {
        if !revisions.is_empty() {
            return Err(tonic::Status::invalid_argument(
                "cannot combine -r/--revisions with --from/--to in diff",
            ));
        }
        let from_c = evaluate_single_commit_bounded(
            repo.as_ref(),
            workspace_name,
            from_rev.as_deref().unwrap_or("@"),
        )
        .await?;
        let to_c = evaluate_single_commit_bounded(
            repo.as_ref(),
            workspace_name,
            to_rev.as_deref().unwrap_or("@"),
        )
        .await?;
        let text =
            render_tree_diff(repo, &from_c.tree(), &to_c.tree(), matcher.as_ref(), mode).await?;
        let mut resolved = vec![to_c.id().hex()];
        if from_c.id() != to_c.id() {
            resolved.insert(0, from_c.id().hex());
        }
        return Ok((text, 0, resolved));
    }

    if !revisions.is_empty() {
        let commits =
            evaluate_union_commits_bounded(repo.as_ref(), workspace_name, &revisions).await?;
        let mut out = String::new();
        let mut resolved = Vec::with_capacity(commits.len());
        for c in commits.iter().rev() {
            resolved.push(c.id().hex());
            let p_tree = c.parent_tree(repo.as_ref()).await.map_err(backend_err)?;
            let part = render_tree_diff(repo, &p_tree, &c.tree(), matcher.as_ref(), mode).await?;
            out.push_str(&part);
        }
        return Ok((out, 0, resolved));
    }

    limits::validate_commit_parents(wc_commit.parent_ids().len())?;
    let parent_tree = wc_commit
        .parent_tree(repo.as_ref())
        .await
        .map_err(backend_err)?;
    let text = render_tree_diff(
        repo,
        &parent_tree,
        &wc_commit.tree(),
        matcher.as_ref(),
        mode,
    )
    .await?;
    Ok((text, 0, vec![wc_commit.id().hex()]))
}

async fn query_log(
    repo: &Arc<ReadonlyRepo>,
    workspace_name: &WorkspaceName,
    wc_commit: &Commit,
    args: &[String],
) -> Result<(String, i32, Vec<String>), tonic::Status> {
    let mut revisions: Vec<String> = Vec::new();
    let mut limit: Option<usize> = None;
    let mut no_graph = false;
    let mut template: Option<String> = None;
    let mut show_summary = false;
    let mut show_patch = false;
    let mut paths: Vec<String> = Vec::new();
    let mut passthrough = false;

    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if passthrough {
            paths.push(arg.clone());
            i += 1;
            continue;
        }
        match arg.as_str() {
            "--" => passthrough = true,
            "--no-graph" => no_graph = true,
            "-s" | "--summary" => show_summary = true,
            "-p" | "--patch" | "--git" => show_patch = true,
            "-r" | "--revisions" | "--revision" => {
                i += 1;
                let val = args.get(i).ok_or_else(|| {
                    tonic::Status::invalid_argument(format!("{arg} requires a revset"))
                })?;
                revisions.push(val.clone());
            }
            "-n" | "--limit" => {
                i += 1;
                let val = args.get(i).ok_or_else(|| {
                    tonic::Status::invalid_argument(format!("{arg} requires a count"))
                })?;
                limit = Some(val.parse::<usize>().map_err(|_| {
                    tonic::Status::invalid_argument(format!("invalid limit {val:?}"))
                })?);
            }
            "-T" | "--template" => {
                i += 1;
                let val = args.get(i).ok_or_else(|| {
                    tonic::Status::invalid_argument(format!("{arg} requires a template"))
                })?;
                template = Some(val.clone());
            }
            s if s.starts_with("-r=") || s.starts_with("--revisions=") => {
                let (_, v) = s.split_once('=').unwrap();
                revisions.push(v.to_string());
            }
            s if s.starts_with("-n=") || s.starts_with("--limit=") => {
                let (_, v) = s.split_once('=').unwrap();
                limit = Some(v.parse::<usize>().map_err(|_| {
                    tonic::Status::invalid_argument(format!("invalid limit {v:?}"))
                })?);
            }
            s if s.starts_with("-T=") || s.starts_with("--template=") => {
                let (_, v) = s.split_once('=').unwrap();
                template = Some(v.to_string());
            }
            s if s.starts_with('-') => {
                return Err(tonic::Status::invalid_argument(format!(
                    "unsupported log flag {s:?}"
                )));
            }
            _ => paths.push(arg.clone()),
        }
        i += 1;
    }

    if revisions.is_empty() {
        revisions.push("all()".to_string());
    }
    let matcher = build_path_matcher(&paths)?;
    let repo_ref: &dyn Repo = repo.as_ref();
    let union_expr = build_union_revset_expr(repo_ref, workspace_name, &revisions)?;
    let extensions = RevsetExtensions::default();
    let symbol_resolver = SymbolResolver::new(repo_ref, extensions.symbol_resolvers());
    let resolved_expr = union_expr
        .resolve_user_expression(repo_ref, &symbol_resolver)
        .map_err(|e| tonic::Status::invalid_argument(format!("failed to resolve revset: {e}")))?;
    let revset_iter = resolved_expr
        .evaluate(repo_ref)
        .map_err(|e| tonic::Status::invalid_argument(format!("failed to evaluate revset: {e}")))?;

    let mut out = String::new();
    let mut resolved = Vec::new();
    let max_items = limit.unwrap_or(usize::MAX);
    if max_items == 0 {
        return Ok((out, 0, resolved));
    }

    let mut stream = pin!(revset_iter.stream().commits(repo.store()));
    let mut visited = 0usize;

    while let Some(commit) = stream
        .try_next()
        .await
        .map_err(|e| tonic::Status::internal(format!("revset commit load error: {e}")))?
    {
        visited += 1;
        limits::check_commit_ancestry_visited(visited)?;
        limits::validate_commit_parents(commit.parent_ids().len())?;
        if !paths.is_empty() {
            let p_tree = commit
                .parent_tree(repo.as_ref())
                .await
                .map_err(backend_err)?;
            let mut diff_stream = p_tree.diff_stream(&commit.tree(), matcher.as_ref());
            if diff_stream.next().await.is_none() {
                continue;
            }
        }
        resolved.push(commit.id().hex());

        if let Some(ref tmpl) = template {
            render_simple_template(&mut out, tmpl, &commit);
        } else {
            let glyph = if no_graph {
                ""
            } else if commit.id() == wc_commit.id() {
                "@  "
            } else if commit.id() == repo.store().root_commit_id() {
                "◆  "
            } else {
                "○  "
            };
            let _ = writeln!(out, "{glyph}{}", format_commit_oneliner(repo, &commit));
        }

        if show_summary || show_patch {
            let p_tree = commit
                .parent_tree(repo.as_ref())
                .await
                .map_err(backend_err)?;
            let mode = if show_patch {
                DiffFormatMode::GitUnified
            } else {
                DiffFormatMode::Summary
            };
            let diff_str =
                render_tree_diff(repo, &p_tree, &commit.tree(), matcher.as_ref(), mode).await?;
            out.push_str(&diff_str);
        }

        if resolved.len() >= max_items {
            break;
        }
    }

    Ok((out, 0, resolved))
}

fn render_simple_template(out: &mut String, tmpl: &str, commit: &Commit) {
    let trimmed = tmpl.trim();
    match trimmed {
        "commit_id" => {
            out.push_str(&commit.id().hex());
        }
        "commit_id ++ \"\\n\"" => {
            let _ = writeln!(out, "{}", commit.id().hex());
        }
        "change_id" => {
            out.push_str(&encode_change_id_reverse_hex(commit.change_id().as_bytes()));
        }
        "change_id ++ \"\\n\"" => {
            let _ = writeln!(
                out,
                "{}",
                encode_change_id_reverse_hex(commit.change_id().as_bytes())
            );
        }
        "description" => {
            out.push_str(commit.description());
        }
        _ => {
            let rendered = tmpl
                .replace("\\n", "\n")
                .replace("commit_id", &commit.id().hex())
                .replace(
                    "change_id",
                    &encode_change_id_reverse_hex(commit.change_id().as_bytes()),
                )
                .replace("description", commit.description());
            out.push_str(&rendered);
            if !rendered.ends_with('\n') {
                out.push('\n');
            }
        }
    }
}

async fn query_show(
    repo: &Arc<ReadonlyRepo>,
    workspace_name: &WorkspaceName,
    _wc_commit: &Commit,
    args: &[String],
) -> Result<(String, i32, Vec<String>), tonic::Status> {
    let mut rev: Option<String> = None;
    let mut mode = DiffFormatMode::GitUnified;
    let mut no_patch = false;

    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        match arg.as_str() {
            "--name-only" => mode = DiffFormatMode::NameOnly,
            "-s" | "--summary" => mode = DiffFormatMode::Summary,
            "--stat" => mode = DiffFormatMode::Stat,
            "--git" => mode = DiffFormatMode::GitUnified,
            "--no-patch" => no_patch = true,
            "-r" | "--revision" | "--revisions" => {
                i += 1;
                let val = args.get(i).ok_or_else(|| {
                    tonic::Status::invalid_argument(format!("{arg} requires a revision"))
                })?;
                rev = Some(val.clone());
            }
            s if s.starts_with("-r=") || s.starts_with("--revision=") => {
                let (_, v) = s.split_once('=').unwrap();
                rev = Some(v.to_string());
            }
            s if s.starts_with('-') => {
                return Err(tonic::Status::invalid_argument(format!(
                    "unsupported show flag {s:?}"
                )));
            }
            _ => {
                if rev.is_some() {
                    return Err(tonic::Status::invalid_argument(
                        "show accepts at most one revision argument",
                    ));
                }
                rev = Some(arg.clone());
            }
        }
        i += 1;
    }

    let rev_str = rev.as_deref().unwrap_or("@");
    let commit = evaluate_single_commit_bounded(repo.as_ref(), workspace_name, rev_str).await?;

    let mut out = String::new();
    let _ = writeln!(out, "Commit ID: {}", commit.id().hex());
    let _ = writeln!(
        out,
        "Change ID: {}",
        encode_change_id_reverse_hex(commit.change_id().as_bytes())
    );
    let tree_hex = match commit.tree_ids().as_resolved() {
        Some(tid) => tid.hex(),
        None => commit
            .tree_ids()
            .iter()
            .map(|t| t.hex())
            .collect::<Vec<_>>()
            .join(","),
    };
    let _ = writeln!(out, "Tree ID:   {tree_hex}");
    let parents_hex: Vec<String> = commit.parent_ids().iter().map(|p| p.hex()).collect();
    let _ = writeln!(out, "Parents:   {}", parents_hex.join(" "));
    let bookmarks: Vec<&str> = repo
        .view()
        .local_bookmarks_for_commit(commit.id())
        .map(|(n, _)| n.as_str())
        .collect();
    if !bookmarks.is_empty() {
        let _ = writeln!(out, "Bookmarks: {}", bookmarks.join(" "));
    }
    let _ = writeln!(
        out,
        "Author   : {} <{}> ({})",
        commit.author().name,
        commit.author().email,
        format_timestamp_iso(
            commit.author().timestamp.timestamp.0,
            commit.author().timestamp.tz_offset,
        )
    );
    let _ = writeln!(
        out,
        "Committer: {} <{}> ({})",
        commit.committer().name,
        commit.committer().email,
        format_timestamp_iso(
            commit.committer().timestamp.timestamp.0,
            commit.committer().timestamp.tz_offset,
        )
    );
    out.push('\n');
    if commit.description().is_empty() {
        let _ = writeln!(out, "    (no description set)");
    } else {
        for line in commit.description().lines() {
            let _ = writeln!(out, "    {line}");
        }
    }
    out.push('\n');

    if !no_patch {
        let p_tree = commit
            .parent_tree(repo.as_ref())
            .await
            .map_err(backend_err)?;
        let diff_str =
            render_tree_diff(repo, &p_tree, &commit.tree(), &EverythingMatcher, mode).await?;
        out.push_str(&diff_str);
    }

    Ok((out, 0, vec![commit.id().hex()]))
}

async fn query_op_log(
    repo: &Arc<ReadonlyRepo>,
    args: &[String],
) -> Result<(String, i32, Vec<String>), tonic::Status> {
    let mut limit: Option<usize> = None;
    let mut no_graph = false;

    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        match arg.as_str() {
            "--no-graph" => no_graph = true,
            "-n" | "--limit" => {
                i += 1;
                let val = args.get(i).ok_or_else(|| {
                    tonic::Status::invalid_argument(format!("{arg} requires a limit"))
                })?;
                limit = Some(val.parse::<usize>().map_err(|_| {
                    tonic::Status::invalid_argument(format!("invalid limit {val:?}"))
                })?);
            }
            s if s.starts_with("-n=") || s.starts_with("--limit=") => {
                let (_, v) = s.split_once('=').unwrap();
                limit = Some(v.parse::<usize>().map_err(|_| {
                    tonic::Status::invalid_argument(format!("invalid limit {v:?}"))
                })?);
            }
            s if s.starts_with('-') => {
                return Err(tonic::Status::invalid_argument(format!(
                    "unsupported op log flag {s:?}"
                )));
            }
            _ => {}
        }
        i += 1;
    }

    let max_ops = limit.unwrap_or(100);
    let current_op = repo.operation();
    limits::validate_metadata_id("operation_id", current_op.id().as_bytes(), true)?;
    limits::validate_metadata_id("view_id", current_op.view_id().as_bytes(), true)?;
    limits::validate_operation_parents(current_op.parent_ids().len())?;
    if max_ops == 0 {
        return Ok((String::new(), 0, Vec::new()));
    }

    let current_op_id = repo.op_id().clone();
    let mut stream = pin!(op_walk::walk_ancestors(std::slice::from_ref(current_op)));
    let mut out = String::new();
    let mut count = 0usize;
    let mut seen_ops = HashSet::new();
    seen_ops.insert(current_op_id.clone());

    while let Some(op) = stream
        .try_next()
        .await
        .map_err(|e| tonic::Status::internal(format!("op walk error: {e}")))?
    {
        limits::validate_metadata_id("operation_id", op.id().as_bytes(), true)?;
        limits::validate_metadata_id("view_id", op.view_id().as_bytes(), true)?;
        limits::validate_operation_parents(op.parent_ids().len())?;
        if seen_ops.insert(op.id().clone()) {
            limits::check_op_ancestry_visited(seen_ops.len())?;
        }
        count += 1;
        limits::check_op_ancestry_visited(count)?;
        if count < max_ops {
            for parent_id in op.parent_ids() {
                let raw = parent_id.as_bytes();
                limits::validate_metadata_id("parent operation_id", raw, true)?;
                if !raw.iter().all(|&b| b == 0) && seen_ops.insert(parent_id.clone()) {
                    limits::check_op_ancestry_visited(seen_ops.len())?;
                }
            }
        }
        let glyph = if no_graph {
            ""
        } else if *op.id() == current_op_id {
            "@  "
        } else {
            "○  "
        };
        let meta = op.metadata();
        let short_id = &op.id().hex()[..op.id().hex().len().min(12)];
        let ts = format_timestamp_iso(meta.time.end.timestamp.0, meta.time.end.tz_offset);
        let actor = if meta.username.is_empty() && meta.hostname.is_empty() {
            "root".to_string()
        } else {
            format!("{}@{}", meta.username, meta.hostname)
        };
        let _ = writeln!(
            out,
            "{glyph}{short_id} {actor} {ts}\n   {}",
            meta.description
        );
        if count >= max_ops {
            break;
        }
    }

    Ok((out, 0, Vec::new()))
}

async fn query_evolog(
    repo: &Arc<ReadonlyRepo>,
    workspace_name: &WorkspaceName,
    args: &[String],
) -> Result<(String, i32, Vec<String>), tonic::Status> {
    let mut rev: Option<String> = None;
    let mut limit: Option<usize> = None;
    let mut show_patch = false;
    let mut no_graph = false;

    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        match arg.as_str() {
            "-p" | "--patch" | "--git" => show_patch = true,
            "--no-graph" => no_graph = true,
            "-r" | "--revision" | "--revisions" => {
                i += 1;
                let val = args.get(i).ok_or_else(|| {
                    tonic::Status::invalid_argument(format!("{arg} requires a revision"))
                })?;
                rev = Some(val.clone());
            }
            "-n" | "--limit" => {
                i += 1;
                let val = args.get(i).ok_or_else(|| {
                    tonic::Status::invalid_argument(format!("{arg} requires a limit"))
                })?;
                limit = Some(val.parse::<usize>().map_err(|_| {
                    tonic::Status::invalid_argument(format!("invalid limit {val:?}"))
                })?);
            }
            s if s.starts_with("-r=") || s.starts_with("--revision=") => {
                let (_, v) = s.split_once('=').unwrap();
                rev = Some(v.to_string());
            }
            s if s.starts_with('-') => {
                return Err(tonic::Status::invalid_argument(format!(
                    "unsupported evolog flag {s:?}"
                )));
            }
            _ => rev = Some(arg.clone()),
        }
        i += 1;
    }

    let target = evaluate_single_commit_bounded(
        repo.as_ref(),
        workspace_name,
        rev.as_deref().unwrap_or("@"),
    )
    .await?;
    let max_items = limit.unwrap_or(100);
    if max_items == 0 {
        return Ok((String::new(), 0, Vec::new()));
    }
    let start_ids: Vec<CommitId> = vec![target.id().clone()];
    let mut stream = pin!(walk_predecessors(repo.as_ref(), &start_ids));

    let mut out = String::new();
    let mut resolved = Vec::new();
    let mut commit_visited = 0usize;
    let mut op_visited = 0usize;

    while let Some(entry) = stream
        .try_next()
        .await
        .map_err(|e| tonic::Status::internal(format!("evolog error: {e}")))?
    {
        commit_visited += 1;
        limits::check_commit_ancestry_visited(commit_visited)?;
        limits::validate_commit_parents(entry.commit.parent_ids().len())?;
        if let Some(op) = &entry.operation {
            op_visited += 1;
            limits::check_op_ancestry_visited(op_visited)?;
            limits::validate_metadata_id("operation_id", op.id().as_bytes(), true)?;
            limits::validate_operation_parents(op.parent_ids().len())?;
        }
        let glyph = if no_graph {
            ""
        } else if resolved.is_empty() {
            "@  "
        } else {
            "○  "
        };
        resolved.push(entry.commit.id().hex());
        let _ = writeln!(
            out,
            "{glyph}{}",
            format_commit_oneliner(repo, &entry.commit)
        );
        if let Some(op) = &entry.operation {
            let short_op = &op.id().hex()[..op.id().hex().len().min(12)];
            let _ = writeln!(
                out,
                "   -- operation {short_op} {}",
                op.metadata().description
            );
        }
        if show_patch {
            let p_tree = entry
                .commit
                .parent_tree(repo.as_ref())
                .await
                .map_err(backend_err)?;
            let diff_str = render_tree_diff(
                repo,
                &p_tree,
                &entry.commit.tree(),
                &EverythingMatcher,
                DiffFormatMode::GitUnified,
            )
            .await?;
            out.push_str(&diff_str);
        }
        if resolved.len() >= max_items {
            break;
        }
    }

    Ok((out, 0, resolved))
}

async fn query_resolve(
    repo: &Arc<ReadonlyRepo>,
    workspace_name: &WorkspaceName,
    args: &[String],
) -> Result<(String, i32, Vec<String>), tonic::Status> {
    let mut rev: Option<String> = None;
    let mut paths: Vec<String> = Vec::new();

    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        match arg.as_str() {
            "-l" | "--list" | "-q" | "--quiet" => {}
            "-r" | "--revision" => {
                i += 1;
                let val = args.get(i).ok_or_else(|| {
                    tonic::Status::invalid_argument(format!("{arg} requires a revision"))
                })?;
                rev = Some(val.clone());
            }
            s if s.starts_with("-r=") || s.starts_with("--revision=") => {
                let (_, v) = s.split_once('=').unwrap();
                rev = Some(v.to_string());
            }
            s if s.starts_with('-') => {
                return Err(tonic::Status::invalid_argument(format!(
                    "unsupported non-interactive resolve flag {s:?}"
                )));
            }
            _ => paths.push(arg.clone()),
        }
        i += 1;
    }

    let commit = evaluate_single_commit_bounded(
        repo.as_ref(),
        workspace_name,
        rev.as_deref().unwrap_or("@"),
    )
    .await?;
    let matcher = build_path_matcher(&paths)?;
    let tree = commit.tree();

    let mut out = String::new();
    let mut found = 0usize;
    for (path, res) in tree.conflicts_matching(matcher.as_ref()) {
        let val = res.map_err(backend_err)?;
        found += 1;
        let num_sides = val.num_sides();
        let _ = writeln!(
            out,
            "{:<32} {num_sides}-sided conflict",
            path.as_internal_file_string()
        );
    }

    if found == 0 {
        let _ = writeln!(out, "No conflicts found at this revision.");
    }
    Ok((out, 0, vec![commit.id().hex()]))
}
