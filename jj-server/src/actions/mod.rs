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

//! Server-side `jj-lib` version control actions (`new`, `commit`, `describe`, `edit`,
//! `rebase`, `squash`, `abandon`, `restore`, `bookmark set`, `merge`).
//! Owned and implemented by WP2.3 (`wp2-3-workspaces`).

pub mod revset_eval;

use std::collections::HashSet;
use std::fmt::Write as _;

use futures::future::try_join_all;
use futures::TryStreamExt as _;
use itertools::Itertools as _;
use jj_lib::backend::{BackendError, CommitId};
use jj_lib::commit::{conflict_label_for_commits, Commit, CommitIteratorExt as _};
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::RefTarget;
use jj_lib::ref_name::{RefName, WorkspaceName};
use jj_lib::repo::{MutableRepo, Repo as _};
use jj_lib::revset::{RevsetExpression, RevsetStreamExt as _};
use jj_lib::rewrite::{
    merge_commit_trees, move_commits, restore_tree, squash_commits, CommitWithSelection,
    EmptyBehavior, MoveCommitsLocation, MoveCommitsTarget, RebaseOptions, RebasedCommit,
    RewriteRefsOptions,
};
use jj_lib::transaction::Transaction;
use jjserver_proto::jjserver::v1::{
    action, AbandonAction, Action, BookmarkSetAction, CommitAction, DescribeAction, EditAction,
    MergeAction, NewAction, RebaseAction, RestoreAction, SquashAction,
};

use crate::actions::revset_eval::{
    build_path_matcher, ensure_foreign_commits_indexed, evaluate_ordered_commits,
    evaluate_rewritable_commits, evaluate_single_commit, evaluate_single_rewritable_commit,
    evaluate_union_commits, write_commit_dedup,
};
use crate::hash_utils::encode_change_id_reverse_hex;
use crate::traits::ProjectFormat;

/// Returns the canonical metric label for an `Action`.
pub fn action_metric_label(act: &Action) -> &'static str {
    match act.action.as_ref() {
        Some(action::Action::New(_)) => "new",
        Some(action::Action::Commit(_)) => "commit",
        Some(action::Action::Describe(_)) => "describe",
        Some(action::Action::Edit(_)) => "edit",
        Some(action::Action::Rebase(_)) => "rebase",
        Some(action::Action::Squash(_)) => "squash",
        Some(action::Action::Abandon(_)) => "abandon",
        Some(action::Action::Restore(_)) => "restore",
        Some(action::Action::BookmarkSet(_)) => "bookmark_set",
        Some(action::Action::Merge(_)) => "merge",
        None => "unknown",
    }
}

/// Accumulates CLI summary text and commit provenance across ordered actions in `RunActions`.
#[derive(Debug, Default)]
pub struct ActionBatchOutcome {
    pub output: String,
    pub created_commit_id: Option<CommitId>,
    pub touched_commit_ids: Vec<CommitId>,
    touched_seen: HashSet<CommitId>,
    pub tx_descriptions: Vec<String>,
}

impl ActionBatchOutcome {
    pub fn record_touched(&mut self, id: &CommitId) {
        if self.touched_seen.insert(id.clone()) {
            self.touched_commit_ids.push(id.clone());
        }
    }

    pub fn push_tx_desc(&mut self, desc: impl Into<String>) {
        self.tx_descriptions.push(desc.into());
    }
}

fn backend_to_status(err: BackendError) -> tonic::Status {
    tonic::Status::internal(format!("jj backend error: {err}"))
}

fn short_commit_label(commit: &Commit) -> String {
    let rev_hex = encode_change_id_reverse_hex(commit.change_id().as_bytes());
    let short_change = &rev_hex[..rev_hex.len().min(8)];
    let commit_hex = commit.id().hex();
    let short_commit = &commit_hex[..commit_hex.len().min(8)];
    let first_line = commit
        .description()
        .lines()
        .next()
        .unwrap_or("(empty description set)");
    format!("{short_change} {short_commit} {first_line}")
}

pub async fn get_or_create_wc_commit(
    mut_repo: &mut MutableRepo,
    workspace_name: &WorkspaceName,
    format: ProjectFormat,
    outcome: &mut ActionBatchOutcome,
) -> Result<Commit, tonic::Status> {
    if let Some(wc_id) = mut_repo.view().get_wc_commit_id(workspace_name).cloned() {
        return mut_repo
            .store()
            .get_commit_async(&wc_id)
            .await
            .map_err(backend_to_status);
    }
    let root_id = mut_repo.store().root_commit_id().clone();
    let root_commit = mut_repo
        .store()
        .get_commit_async(&root_id)
        .await
        .map_err(backend_to_status)?;
    let builder = mut_repo
        .new_commit(vec![root_id], root_commit.tree())
        .detach();
    let wc = write_commit_dedup(mut_repo, format, builder).await?;
    outcome.record_touched(wc.id());
    mut_repo
        .edit(workspace_name.to_owned(), &wc)
        .await
        .map_err(|e| tonic::Status::internal(format!("failed to set working copy commit: {e}")))?;
    Ok(wc)
}

async fn rebase_descendants_tracking(
    mut_repo: &mut MutableRepo,
    outcome: &mut ActionBatchOutcome,
) -> Result<usize, tonic::Status> {
    rebase_descendants_with_opts_tracking(mut_repo, &RebaseOptions::default(), outcome).await
}

async fn rebase_descendants_with_opts_tracking(
    mut_repo: &mut MutableRepo,
    options: &RebaseOptions,
    outcome: &mut ActionBatchOutcome,
) -> Result<usize, tonic::Status> {
    let mut rebased_ids = Vec::new();
    let mut count = 0usize;
    mut_repo
        .rebase_descendants_with_options(
            &RevsetExpression::none(),
            options,
            |_old_commit, rebased| {
                count += 1;
                if let RebasedCommit::Rewritten(c) = rebased {
                    rebased_ids.push(c.id().clone());
                }
            },
        )
        .await
        .map_err(backend_to_status)?;
    for id in rebased_ids {
        outcome.record_touched(&id);
    }
    Ok(count)
}

/// Executes one typed `Action` against `tx` in `workspace_name`.
pub async fn execute_action(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    format: ProjectFormat,
    act: &Action,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    let variant = act
        .action
        .as_ref()
        .ok_or_else(|| tonic::Status::invalid_argument("Action.action oneof must be set"))?;
    match variant {
        action::Action::New(a) => run_new(tx, workspace_name, format, a, outcome).await,
        action::Action::Commit(a) => run_commit(tx, workspace_name, format, a, outcome).await,
        action::Action::Describe(a) => run_describe(tx, workspace_name, format, a, outcome).await,
        action::Action::Edit(a) => run_edit(tx, workspace_name, format, a, outcome).await,
        action::Action::Rebase(a) => run_rebase(tx, workspace_name, format, a, outcome).await,
        action::Action::Squash(a) => run_squash(tx, workspace_name, format, a, outcome).await,
        action::Action::Abandon(a) => run_abandon(tx, workspace_name, format, a, outcome).await,
        action::Action::Restore(a) => run_restore(tx, workspace_name, format, a, outcome).await,
        action::Action::BookmarkSet(a) => run_bookmark_set(tx, workspace_name, a, outcome).await,
        action::Action::Merge(a) => run_merge(tx, workspace_name, format, a, outcome).await,
    }
}

async fn run_new(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    format: ProjectFormat,
    act: &NewAction,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    let parent_exprs: Vec<&str> = if act.parent_revisions.is_empty() {
        vec!["@"]
    } else {
        act.parent_revisions.iter().map(String::as_str).collect()
    };
    ensure_foreign_commits_indexed(tx.repo_mut(), &parent_exprs).await?;
    let parent_commits =
        evaluate_ordered_commits(tx.repo_mut(), workspace_name, &parent_exprs).await?;
    let parent_ids: Vec<CommitId> = parent_commits.iter().map(|c| c.id().clone()).collect();

    let merged_tree = merge_commit_trees(tx.repo_mut(), &parent_commits)
        .await
        .map_err(backend_to_status)?;
    let builder = tx
        .repo_mut()
        .new_commit(parent_ids.clone(), merged_tree)
        .set_description(&act.message)
        .detach();
    let new_commit = write_commit_dedup(tx.repo_mut(), format, builder).await?;
    outcome.record_touched(new_commit.id());
    if act.no_edit && outcome.created_commit_id.is_none() {
        outcome.created_commit_id = Some(new_commit.id().clone());
    }

    if !act.no_edit {
        tx.repo_mut()
            .edit(workspace_name.to_owned(), &new_commit)
            .await
            .map_err(|e| tonic::Status::invalid_argument(format!("edit new commit failed: {e}")))?;
    }
    let rebased = rebase_descendants_tracking(tx.repo_mut(), outcome).await?;
    let _ = get_or_create_wc_commit(tx.repo_mut(), workspace_name, format, outcome).await?;

    outcome.push_tx_desc(format!(
        "new empty commit (parents: {})",
        parent_ids
            .iter()
            .map(|id| {
                let h = id.hex();
                h[..h.len().min(8)].to_string()
            })
            .join(", ")
    ));
    let _ = writeln!(
        outcome.output,
        "Created new commit {}",
        short_commit_label(&new_commit)
    );
    if rebased > 0 {
        let _ = writeln!(outcome.output, "Rebased {rebased} descendant commits");
    }
    Ok(())
}

async fn run_commit(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    format: ProjectFormat,
    act: &CommitAction,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    let wc_commit = get_or_create_wc_commit(tx.repo_mut(), workspace_name, format, outcome).await?;
    let matcher = build_path_matcher(&act.paths)?;
    let wc_tree = wc_commit.tree();

    let selected_tree = if act.paths.is_empty() {
        wc_tree.clone()
    } else {
        let parent_commits = wc_commit.parents().await.map_err(backend_to_status)?;
        let parent_tree = wc_commit
            .parent_tree(tx.repo_mut())
            .await
            .map_err(backend_to_status)?;
        restore_tree(
            &wc_tree,
            &parent_tree,
            wc_commit.conflict_label(),
            conflict_label_for_commits(&parent_commits),
            matcher.as_ref(),
        )
        .await
        .map_err(backend_to_status)?
    };

    finalize_commit_trees(
        tx,
        workspace_name,
        format,
        &wc_commit,
        wc_tree,
        selected_tree,
        &act.message,
        outcome,
    )
    .await
}

pub async fn run_commit_with_snapshotted_tree(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    format: ProjectFormat,
    wc_commit: &Commit,
    snapshotted_tree: jj_lib::merged_tree::MergedTree,
    message: &str,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    finalize_commit_trees(
        tx,
        workspace_name,
        format,
        wc_commit,
        snapshotted_tree.clone(),
        snapshotted_tree,
        message,
        outcome,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn finalize_commit_trees(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    format: ProjectFormat,
    wc_commit: &Commit,
    wc_tree: jj_lib::merged_tree::MergedTree,
    selected_tree: jj_lib::merged_tree::MergedTree,
    message: &str,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    let finalized_commit = if selected_tree.tree_ids_and_labels()
        == wc_commit.tree().tree_ids_and_labels()
        && wc_commit.description() == message
    {
        wc_commit.clone()
    } else {
        let builder = tx
            .repo_mut()
            .rewrite_commit(wc_commit)
            .set_tree(selected_tree)
            .set_description(message)
            .detach();
        write_commit_dedup(tx.repo_mut(), format, builder).await?
    };
    outcome.record_touched(finalized_commit.id());
    outcome.created_commit_id = Some(finalized_commit.id().clone());

    let new_wc_builder = tx
        .repo_mut()
        .new_commit(vec![finalized_commit.id().clone()], wc_tree)
        .detach();
    let new_wc = write_commit_dedup(tx.repo_mut(), format, new_wc_builder).await?;
    outcome.record_touched(new_wc.id());

    tx.repo_mut()
        .set_wc_commit(workspace_name.to_owned(), new_wc.id().clone())
        .map_err(|e| tonic::Status::invalid_argument(format!("set_wc_commit failed: {e}")))?;
    let rebased = rebase_descendants_tracking(tx.repo_mut(), outcome).await?;

    outcome.push_tx_desc(format!("commit {}", finalized_commit.id().hex()));
    let _ = writeln!(
        outcome.output,
        "Working copy  (@) : {}\nParent commit (@-): {}",
        short_commit_label(&new_wc),
        short_commit_label(&finalized_commit)
    );
    if rebased > 0 {
        let _ = writeln!(outcome.output, "Rebased {rebased} descendant commits");
    }
    Ok(())
}

async fn run_describe(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    format: ProjectFormat,
    act: &DescribeAction,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    let rev = if act.revision.is_empty() {
        "@"
    } else {
        act.revision.as_str()
    };
    ensure_foreign_commits_indexed(tx.repo_mut(), &[rev]).await?;
    let target = evaluate_single_rewritable_commit(tx.repo_mut(), workspace_name, rev).await?;

    if target.description() == act.message {
        let _ = writeln!(
            outcome.output,
            "Commit {} already has the requested description",
            short_commit_label(&target)
        );
        return Ok(());
    }

    let builder = tx
        .repo_mut()
        .rewrite_commit(&target)
        .set_description(&act.message)
        .detach();
    let rewritten = write_commit_dedup(tx.repo_mut(), format, builder).await?;
    outcome.record_touched(rewritten.id());
    let rebased = rebase_descendants_tracking(tx.repo_mut(), outcome).await?;
    let _ = get_or_create_wc_commit(tx.repo_mut(), workspace_name, format, outcome).await?;

    outcome.push_tx_desc(format!("describe commit {}", rewritten.id().hex()));
    let _ = writeln!(
        outcome.output,
        "Working copy / described commit: {}",
        short_commit_label(&rewritten)
    );
    if rebased > 0 {
        let _ = writeln!(outcome.output, "Rebased {rebased} descendant commits");
    }
    Ok(())
}

async fn run_edit(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    format: ProjectFormat,
    act: &EditAction,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    if act.revision.trim().is_empty() {
        return Err(tonic::Status::invalid_argument(
            "EditAction.revision must not be empty",
        ));
    }
    ensure_foreign_commits_indexed(tx.repo_mut(), &[act.revision.as_str()]).await?;
    let commit =
        evaluate_single_rewritable_commit(tx.repo_mut(), workspace_name, &act.revision).await?;

    let current_wc_id = tx.repo().view().get_wc_commit_id(workspace_name).cloned();
    if current_wc_id.as_ref() != Some(commit.id()) {
        tx.repo_mut()
            .edit(workspace_name.to_owned(), &commit)
            .await
            .map_err(|e| tonic::Status::invalid_argument(format!("edit failed: {e}")))?;
        rebase_descendants_tracking(tx.repo_mut(), outcome).await?;
        let _ = get_or_create_wc_commit(tx.repo_mut(), workspace_name, format, outcome).await?;
    }

    outcome.push_tx_desc(format!("edit commit {}", commit.id().hex()));
    let _ = writeln!(
        outcome.output,
        "Working copy  (@) : {}",
        short_commit_label(&commit)
    );
    Ok(())
}

async fn compute_rebase_destination(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    act: &RebaseAction,
) -> Result<(Vec<Commit>, Vec<Commit>, bool), tonic::Status> {
    let has_dest = !act.destinations.is_empty();
    let has_insertion = !act.insert_after.is_empty() || !act.insert_before.is_empty();
    if has_dest && has_insertion {
        return Err(tonic::Status::invalid_argument(
            "RebaseAction cannot combine destinations with insert_after/insert_before",
        ));
    }
    if !has_dest && !has_insertion {
        return Err(tonic::Status::invalid_argument(
            "RebaseAction requires destinations, insert_after, or insert_before",
        ));
    }

    if has_dest {
        ensure_foreign_commits_indexed(tx.repo_mut(), &act.destinations).await?;
        let dest_commits =
            evaluate_ordered_commits(tx.repo_mut(), workspace_name, &act.destinations).await?;
        return Ok((dest_commits, Vec::new(), true));
    }

    ensure_foreign_commits_indexed(tx.repo_mut(), &act.insert_after).await?;
    ensure_foreign_commits_indexed(tx.repo_mut(), &act.insert_before).await?;

    let after_opt = if act.insert_after.is_empty() {
        None
    } else {
        Some(evaluate_ordered_commits(tx.repo_mut(), workspace_name, &act.insert_after).await?)
    };
    let before_opt = if act.insert_before.is_empty() {
        None
    } else {
        Some(evaluate_rewritable_commits(tx.repo_mut(), workspace_name, &act.insert_before).await?)
    };

    match (after_opt, before_opt) {
        (Some(new_parents), Some(new_children)) => Ok((new_parents, new_children, false)),
        (Some(new_parents), None) => {
            let store = tx.repo().store().clone();
            let new_children: Vec<Commit> =
                RevsetExpression::commits(new_parents.iter().ids().cloned().collect())
                    .children()
                    .evaluate(tx.repo())
                    .map_err(|e| tonic::Status::invalid_argument(format!("revset error: {e}")))?
                    .stream()
                    .commits(&store)
                    .try_collect()
                    .await
                    .map_err(|e| tonic::Status::internal(format!("commit stream error: {e}")))?;
            Ok((new_parents, new_children, false))
        }
        (None, Some(new_children)) => {
            let new_parent_ids: Vec<CommitId> = new_children
                .iter()
                .flat_map(|c| c.parent_ids().iter().cloned())
                .unique()
                .collect();
            let store = tx.repo_mut().store().clone();
            let new_parents: Vec<Commit> =
                try_join_all(new_parent_ids.iter().map(|id| store.get_commit_async(id)))
                    .await
                    .map_err(backend_to_status)?;
            Ok((new_parents, new_children, false))
        }
        (None, None) => unreachable!(),
    }
}

async fn run_rebase(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    format: ProjectFormat,
    act: &RebaseAction,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    if !act.sources.is_empty() && !act.revisions.is_empty() {
        return Err(tonic::Status::invalid_argument(
            "RebaseAction cannot specify both sources and revisions",
        ));
    }

    let is_revisions_mode = !act.revisions.is_empty();
    let source_exprs: Vec<String> = if is_revisions_mode {
        act.revisions.clone()
    } else if !act.sources.is_empty() {
        act.sources.clone()
    } else {
        vec!["@".to_string()]
    };

    ensure_foreign_commits_indexed(tx.repo_mut(), &source_exprs).await?;
    let target_commits =
        evaluate_rewritable_commits(tx.repo_mut(), workspace_name, &source_exprs).await?;
    let (new_parents, new_children, is_direct_dest) =
        compute_rebase_destination(tx, workspace_name, act).await?;

    if is_direct_dest {
        if is_revisions_mode {
            for commit in &target_commits {
                if new_parents.iter().any(|p| p.id() == commit.id()) {
                    return Err(tonic::Status::invalid_argument(format!(
                        "cannot rebase {} onto itself",
                        &commit.id().hex()[..12]
                    )));
                }
            }
        } else {
            for commit in &target_commits {
                for parent in &new_parents {
                    if tx
                        .repo()
                        .index()
                        .is_ancestor(commit.id(), parent.id())
                        .map_err(|e| tonic::Status::internal(format!("index error: {e}")))?
                    {
                        return Err(tonic::Status::invalid_argument(format!(
                            "cannot rebase {} onto descendant {}",
                            &commit.id().hex()[..12],
                            &parent.id().hex()[..12]
                        )));
                    }
                }
            }
        }
    }

    let new_parent_ids: Vec<CommitId> = new_parents.iter().ids().cloned().collect();
    let new_child_ids: Vec<CommitId> = new_children.iter().ids().cloned().collect();
    let target_ids: Vec<CommitId> = target_commits.iter().ids().cloned().collect();

    let loc = MoveCommitsLocation {
        new_parent_ids,
        new_child_ids,
        target: if is_revisions_mode {
            MoveCommitsTarget::Commits(target_ids)
        } else {
            MoveCommitsTarget::Roots(target_ids)
        },
    };
    let rebase_options = RebaseOptions {
        empty: if act.skip_emptied {
            EmptyBehavior::AbandonNewlyEmpty
        } else {
            EmptyBehavior::Keep
        },
        rewrite_refs: RewriteRefsOptions {
            delete_abandoned_bookmarks: false,
        },
        simplify_ancestor_merge: false,
    };

    let stats = move_commits(tx.repo_mut(), &loc, &rebase_options)
        .await
        .map_err(backend_to_status)?;
    for rebased in stats.rebased_commits.values() {
        if let RebasedCommit::Rewritten(c) = rebased {
            outcome.record_touched(c.id());
        }
    }
    let extra_rebased =
        rebase_descendants_with_opts_tracking(tx.repo_mut(), &rebase_options, outcome).await?;
    let _ = get_or_create_wc_commit(tx.repo_mut(), workspace_name, format, outcome).await?;

    outcome.push_tx_desc(format!(
        "rebase {} commit(s)",
        stats.num_rebased_targets + stats.num_rebased_descendants + extra_rebased as u32
    ));
    let _ = writeln!(
        outcome.output,
        "Rebased {} commits ({} descendants, {} abandoned empty)",
        stats.num_rebased_targets,
        stats.num_rebased_descendants + extra_rebased as u32,
        stats.num_abandoned_empty
    );
    Ok(())
}

async fn run_squash(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    format: ProjectFormat,
    act: &SquashAction,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    let source_exprs: Vec<String> = if act.sources.is_empty() {
        vec!["@".to_string()]
    } else {
        act.sources.clone()
    };
    let dest_expr = if act.destination.is_empty() {
        "@-"
    } else {
        act.destination.as_str()
    };

    ensure_foreign_commits_indexed(tx.repo_mut(), &source_exprs).await?;
    ensure_foreign_commits_indexed(tx.repo_mut(), &[dest_expr]).await?;

    let sources = evaluate_rewritable_commits(tx.repo_mut(), workspace_name, &source_exprs).await?;
    let destination =
        evaluate_single_rewritable_commit(tx.repo_mut(), workspace_name, dest_expr).await?;

    if sources.iter().any(|s| s.id() == destination.id()) {
        return Err(tonic::Status::invalid_argument(
            "cannot squash a commit into itself",
        ));
    }

    let matcher = build_path_matcher(&act.paths)?;
    let mut selections = Vec::with_capacity(sources.len());
    for commit in &sources {
        let commit_tree = commit.tree();
        let parent_commits = commit.parents().await.map_err(backend_to_status)?;
        let parent_tree = commit
            .parent_tree(tx.repo_mut())
            .await
            .map_err(backend_to_status)?;
        let selected_tree = restore_tree(
            &commit_tree,
            &parent_tree,
            commit.conflict_label(),
            conflict_label_for_commits(&parent_commits),
            matcher.as_ref(),
        )
        .await
        .map_err(backend_to_status)?;
        selections.push(CommitWithSelection {
            commit: commit.clone(),
            selected_tree,
            parent_tree,
        });
    }

    let combined_desc = if !act.message.is_empty() {
        act.message.clone()
    } else {
        let mut parts = Vec::new();
        if !destination.description().trim().is_empty() {
            parts.push(destination.description().trim_end_matches('\n').to_string());
        }
        for s in &selections {
            if !s.is_empty_selection() && !s.commit.description().trim().is_empty() {
                parts.push(s.commit.description().trim_end_matches('\n').to_string());
            }
        }
        if parts.is_empty() {
            String::new()
        } else {
            parts.join("\n")
        }
    };

    let squashed_builder_opt =
        squash_commits(tx.repo_mut(), &selections, &destination, act.keep_emptied)
            .await
            .map_err(backend_to_status)?
            .map(|s| s.commit_builder.set_description(combined_desc).detach());

    if let Some(detached_builder) = squashed_builder_opt {
        let written = write_commit_dedup(tx.repo_mut(), format, detached_builder).await?;
        outcome.record_touched(written.id());
        let _ = writeln!(
            outcome.output,
            "Squashed into {}",
            short_commit_label(&written)
        );
    } else {
        let _ = writeln!(outcome.output, "Nothing changed in squash");
    }

    let rebased = rebase_descendants_tracking(tx.repo_mut(), outcome).await?;
    let new_wc = get_or_create_wc_commit(tx.repo_mut(), workspace_name, format, outcome).await?;
    outcome.record_touched(new_wc.id());

    outcome.push_tx_desc(format!(
        "squash {} commit(s) into {}",
        sources.len(),
        &destination.id().hex()[..8]
    ));
    if rebased > 0 {
        let _ = writeln!(outcome.output, "Rebased {rebased} descendant commits");
    }
    Ok(())
}

async fn run_abandon(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    format: ProjectFormat,
    act: &AbandonAction,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    let rev_exprs: Vec<String> = if act.revisions.is_empty() {
        vec!["@".to_string()]
    } else {
        act.revisions.clone()
    };
    ensure_foreign_commits_indexed(tx.repo_mut(), &rev_exprs).await?;
    let commits = evaluate_rewritable_commits(tx.repo_mut(), workspace_name, &rev_exprs).await?;
    let total = commits.len();

    for commit in &commits {
        tx.repo_mut().record_abandoned_commit(commit);
    }

    let opts = RebaseOptions {
        rewrite_refs: RewriteRefsOptions {
            delete_abandoned_bookmarks: false,
        },
        ..Default::default()
    };
    let rebased = rebase_descendants_with_opts_tracking(tx.repo_mut(), &opts, outcome).await?;
    let new_wc = get_or_create_wc_commit(tx.repo_mut(), workspace_name, format, outcome).await?;
    outcome.record_touched(new_wc.id());

    outcome.push_tx_desc(format!("abandon {total} commit(s)"));
    let _ = writeln!(outcome.output, "Abandoned {total} commits");
    if rebased > 0 {
        let _ = writeln!(outcome.output, "Rebased {rebased} descendant commits");
    }
    Ok(())
}

async fn run_restore(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    format: ProjectFormat,
    act: &RestoreAction,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    let from_rev = if act.from_revision.is_empty() {
        "@-"
    } else {
        act.from_revision.as_str()
    };
    let into_rev = if act.into_revision.is_empty() {
        "@"
    } else {
        act.into_revision.as_str()
    };
    ensure_foreign_commits_indexed(tx.repo_mut(), &[from_rev, into_rev]).await?;

    let source_commit = evaluate_single_commit(tx.repo_mut(), workspace_name, from_rev).await?;
    let dest_commit =
        evaluate_single_rewritable_commit(tx.repo_mut(), workspace_name, into_rev).await?;
    let matcher = build_path_matcher(&act.paths)?;

    let dest_parents = dest_commit.parents().await.map_err(backend_to_status)?;
    let new_tree = restore_tree(
        &source_commit.tree(),
        &dest_commit.tree(),
        source_commit.conflict_label(),
        conflict_label_for_commits(&dest_parents),
        matcher.as_ref(),
    )
    .await
    .map_err(backend_to_status)?;

    if new_tree.tree_ids_and_labels() != dest_commit.tree().tree_ids_and_labels() {
        let builder = tx
            .repo_mut()
            .rewrite_commit(&dest_commit)
            .set_tree(new_tree)
            .detach();
        let rewritten = write_commit_dedup(tx.repo_mut(), format, builder).await?;
        outcome.record_touched(rewritten.id());
        let rebased = rebase_descendants_tracking(tx.repo_mut(), outcome).await?;
        let _ = writeln!(
            outcome.output,
            "Created {} (restored from {})",
            short_commit_label(&rewritten),
            &source_commit.id().hex()[..8]
        );
        if rebased > 0 {
            let _ = writeln!(outcome.output, "Rebased {rebased} descendant commits");
        }
    } else {
        let _ = writeln!(outcome.output, "Nothing changed in restore");
    }

    let _ = get_or_create_wc_commit(tx.repo_mut(), workspace_name, format, outcome).await?;
    outcome.push_tx_desc(format!(
        "restore into {} from {}",
        &dest_commit.id().hex()[..8],
        &source_commit.id().hex()[..8]
    ));
    Ok(())
}

async fn run_bookmark_set(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    act: &BookmarkSetAction,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    let name = act.name.trim();
    if name.is_empty() {
        return Err(tonic::Status::invalid_argument(
            "BookmarkSetAction.name must not be empty",
        ));
    }
    let rev = if act.revision.is_empty() {
        "@"
    } else {
        act.revision.as_str()
    };
    ensure_foreign_commits_indexed(tx.repo_mut(), &[rev]).await?;
    let target = evaluate_single_commit(tx.repo_mut(), workspace_name, rev).await?;
    if target.id() == tx.repo().store().root_commit_id() {
        return Err(tonic::Status::invalid_argument(
            "cannot point bookmark to the root commit",
        ));
    }

    let ref_name = RefName::new(name);
    let old_target = tx.repo().view().get_local_bookmark(ref_name).clone();
    if !act.allow_backwards
        && old_target.is_present()
        && old_target.as_normal() != Some(target.id())
    {
        let mut is_ff = false;
        for old_id in old_target.added_ids() {
            if tx
                .repo()
                .index()
                .is_ancestor(old_id, target.id())
                .map_err(|e| tonic::Status::internal(format!("index error: {e}")))?
            {
                is_ff = true;
                break;
            }
        }
        if !is_ff {
            return Err(tonic::Status::failed_precondition(format!(
                "refusing to move bookmark {name:?} backwards or sideways (set allow_backwards=true)"
            )));
        }
    }

    tx.repo_mut()
        .set_local_bookmark_target(ref_name, RefTarget::normal(target.id().clone()));
    outcome.push_tx_desc(format!("point bookmark {name} to {}", target.id().hex()));
    let _ = writeln!(
        outcome.output,
        "Moved/created bookmark {name} to {}",
        short_commit_label(&target)
    );
    Ok(())
}

async fn run_merge(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    format: ProjectFormat,
    act: &MergeAction,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    if act.parent_revisions.is_empty() {
        return Err(tonic::Status::invalid_argument(
            "MergeAction.parent_revisions must not be empty",
        ));
    }
    ensure_foreign_commits_indexed(tx.repo_mut(), &act.parent_revisions).await?;
    let parent_commits =
        evaluate_ordered_commits(tx.repo_mut(), workspace_name, &act.parent_revisions).await?;
    let parent_ids: Vec<CommitId> = parent_commits.iter().map(|c| c.id().clone()).collect();

    let merged_tree = merge_commit_trees(tx.repo_mut(), &parent_commits)
        .await
        .map_err(backend_to_status)?;
    let merge_builder = tx
        .repo_mut()
        .new_commit(parent_ids.clone(), merged_tree)
        .set_description(&act.message)
        .detach();
    let merge_commit = write_commit_dedup(tx.repo_mut(), format, merge_builder).await?;
    outcome.record_touched(merge_commit.id());
    outcome.created_commit_id = Some(merge_commit.id().clone());

    let bookmark_trimmed = act.bookmark_name.trim();
    if !bookmark_trimmed.is_empty() {
        tx.repo_mut().set_local_bookmark_target(
            RefName::new(bookmark_trimmed),
            RefTarget::normal(merge_commit.id().clone()),
        );
    }

    let new_wc_builder = tx
        .repo_mut()
        .new_commit(vec![merge_commit.id().clone()], merge_commit.tree())
        .detach();
    let new_wc = write_commit_dedup(tx.repo_mut(), format, new_wc_builder).await?;
    outcome.record_touched(new_wc.id());

    tx.repo_mut()
        .edit(workspace_name.to_owned(), &new_wc)
        .await
        .map_err(|e| tonic::Status::internal(format!("failed to edit merge child: {e}")))?;
    rebase_descendants_tracking(tx.repo_mut(), outcome).await?;

    let _ = evaluate_union_commits::<&str>;
    outcome.push_tx_desc(format!(
        "merge {} parent(s) into {}",
        parent_ids.len(),
        merge_commit.id().hex()
    ));
    let _ = writeln!(
        outcome.output,
        "Created merge commit {} with {} parent(s)",
        short_commit_label(&merge_commit),
        parent_ids.len()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas_mirror::build_cas_mirror;
    use crate::config::ServerConfig;
    use crate::jj_engine::{
        build_server_user_settings, load_and_reconcile_repo_at_head, CommitWriteAttribution,
    };
    use crate::metrics::MetricsRegistry;
    use crate::store::MemoryStore;
    use jj_lib::backend::{CopyId, FileId, TreeValue};
    use jj_lib::merge::Merge;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;
    use jj_lib::ref_name::WorkspaceNameBuf;

    fn make_temp_index_dir() -> tempfile::TempDir {
        let manifest_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let candidate = std::env::temp_dir();
        let base = if candidate.is_absolute() && !candidate.starts_with(&manifest_dir) {
            candidate
        } else {
            std::path::PathBuf::from("/tmp")
        };
        std::fs::create_dir_all(&base).unwrap();
        tempfile::Builder::new()
            .prefix("jj-actions-test-")
            .tempdir_in(base)
            .unwrap()
    }

    #[test]
    fn action_metric_labels_cover_all_ten_variants() {
        let cases = [
            (
                Action {
                    action: Some(action::Action::New(NewAction::default())),
                },
                "new",
            ),
            (
                Action {
                    action: Some(action::Action::Commit(CommitAction::default())),
                },
                "commit",
            ),
            (
                Action {
                    action: Some(action::Action::Describe(DescribeAction::default())),
                },
                "describe",
            ),
            (
                Action {
                    action: Some(action::Action::Edit(EditAction::default())),
                },
                "edit",
            ),
            (
                Action {
                    action: Some(action::Action::Rebase(RebaseAction::default())),
                },
                "rebase",
            ),
            (
                Action {
                    action: Some(action::Action::Squash(SquashAction::default())),
                },
                "squash",
            ),
            (
                Action {
                    action: Some(action::Action::Abandon(AbandonAction::default())),
                },
                "abandon",
            ),
            (
                Action {
                    action: Some(action::Action::Restore(RestoreAction::default())),
                },
                "restore",
            ),
            (
                Action {
                    action: Some(action::Action::BookmarkSet(BookmarkSetAction::default())),
                },
                "bookmark_set",
            ),
            (
                Action {
                    action: Some(action::Action::Merge(MergeAction::default())),
                },
                "merge",
            ),
            (Action { action: None }, "unknown"),
        ];
        for (act, expected) in cases {
            assert_eq!(action_metric_label(&act), expected);
        }
    }

    #[test]
    fn safe_repo_path_rejects_invalid_and_reserved_paths() {
        assert!(revset_eval::parse_safe_repo_path("src/main.rs").is_ok());
        assert!(revset_eval::parse_safe_repo_path("foo-bar/foo.txt").is_ok());
        assert!(revset_eval::parse_safe_repo_path("").is_err());
        assert!(revset_eval::parse_safe_repo_path("/leading/slash").is_err());
        assert!(revset_eval::parse_safe_repo_path("trailing/slash/").is_err());
        assert!(revset_eval::parse_safe_repo_path("../escape").is_err());
        assert!(revset_eval::parse_safe_repo_path("a/../b").is_err());
        assert!(revset_eval::parse_safe_repo_path(".jj").is_err());
        assert!(revset_eval::parse_safe_repo_path(".jj/repo/store").is_err());
        assert!(revset_eval::parse_safe_repo_path("a//b").is_err());
    }

    #[tokio::test]
    async fn all_ten_actions_execute_cleanly_in_process() {
        let tmp = make_temp_index_dir();
        let metrics = MetricsRegistry::new();
        let cas = build_cas_mirror(&ServerConfig::default(), metrics.clone()).unwrap();
        let stores = MemoryStore::new(ProjectFormat::Sha1, cas, metrics).into_stores();
        stores
            .objects
            .register_project("proj-act", ProjectFormat::Sha1)
            .await
            .unwrap();
        stores
            .objects
            .register_repo("proj-act", "repo-act")
            .await
            .unwrap();

        let settings = build_server_user_settings("Tester", "tester@jjserver.local").unwrap();
        let attr = CommitWriteAttribution {
            author_repo_id: "repo-act".to_string(),
            actor_sub: Some("actor/ns/tester".to_string()),
            actor_uid: Some("uid-tester".to_string()),
        };
        let repo = load_and_reconcile_repo_at_head(
            &stores,
            "proj-act",
            "repo-act",
            ProjectFormat::Sha1,
            attr,
            &settings,
            tmp.path(),
        )
        .await
        .unwrap();

        let ws_name = WorkspaceNameBuf::from("default");
        let mut tx = repo.start_transaction();
        let mut outcome = ActionBatchOutcome::default();

        // 1. new on root
        execute_action(
            &mut tx,
            &ws_name,
            ProjectFormat::Sha1,
            &Action {
                action: Some(action::Action::New(NewAction {
                    parent_revisions: vec!["root()".to_string()],
                    message: "base work".to_string(),
                    no_edit: false,
                })),
            },
            &mut outcome,
        )
        .await
        .unwrap();

        // Write a file to @ and commit
        let wc =
            get_or_create_wc_commit(tx.repo_mut(), &ws_name, ProjectFormat::Sha1, &mut outcome)
                .await
                .unwrap();
        let path_a = revset_eval::parse_safe_repo_path("a.txt").unwrap();
        let fid_a = tx
            .repo_mut()
            .store()
            .write_file(&path_a, &mut &b"alpha\n"[..])
            .await
            .unwrap();
        let mut tb = MergedTreeBuilder::new(wc.tree());
        tb.set_or_remove(
            path_a.clone(),
            Merge::normal(TreeValue::File {
                id: FileId::from_bytes(fid_a.as_bytes()),
                executable: false,
                copy_id: CopyId::placeholder(),
            }),
        );
        let tree_a = tb.write_tree().await.unwrap();
        let detached_wc = tx.repo_mut().rewrite_commit(&wc).set_tree(tree_a).detach();
        let wc_updated = write_commit_dedup(tx.repo_mut(), ProjectFormat::Sha1, detached_wc)
            .await
            .unwrap();
        tx.repo_mut()
            .set_wc_commit(ws_name.clone(), wc_updated.id().clone())
            .unwrap();
        tx.repo_mut().rebase_descendants().await.unwrap();

        // 2. commit + 9. bookmark_set
        execute_action(
            &mut tx,
            &ws_name,
            ProjectFormat::Sha1,
            &Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: "commit A".to_string(),
                    paths: vec![],
                })),
            },
            &mut outcome,
        )
        .await
        .unwrap();
        let commit_a_hex = outcome.created_commit_id.as_ref().unwrap().hex();

        execute_action(
            &mut tx,
            &ws_name,
            ProjectFormat::Sha1,
            &Action {
                action: Some(action::Action::BookmarkSet(BookmarkSetAction {
                    name: "main".to_string(),
                    revision: commit_a_hex.clone(),
                    allow_backwards: false,
                })),
            },
            &mut outcome,
        )
        .await
        .unwrap();

        // 3. describe @
        execute_action(
            &mut tx,
            &ws_name,
            ProjectFormat::Sha1,
            &Action {
                action: Some(action::Action::Describe(DescribeAction {
                    revision: "@".to_string(),
                    message: "wip B".to_string(),
                })),
            },
            &mut outcome,
        )
        .await
        .unwrap();

        // 4. edit root must fail with InvalidArgument
        let err = execute_action(
            &mut tx,
            &ws_name,
            ProjectFormat::Sha1,
            &Action {
                action: Some(action::Action::Edit(EditAction {
                    revision: "root()".to_string(),
                })),
            },
            &mut outcome,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);

        // 6. squash @ into @-
        execute_action(
            &mut tx,
            &ws_name,
            ProjectFormat::Sha1,
            &Action {
                action: Some(action::Action::Squash(SquashAction {
                    sources: vec!["@".to_string()],
                    destination: "@-".to_string(),
                    message: "squashed A+B".to_string(),
                    keep_emptied: false,
                    paths: vec![],
                })),
            },
            &mut outcome,
        )
        .await
        .unwrap();

        // 8. restore & 7. abandon & 5. rebase & 10. merge
        execute_action(
            &mut tx,
            &ws_name,
            ProjectFormat::Sha1,
            &Action {
                action: Some(action::Action::Restore(RestoreAction {
                    from_revision: "root()".to_string(),
                    into_revision: "@".to_string(),
                    paths: vec!["a.txt".to_string()],
                })),
            },
            &mut outcome,
        )
        .await
        .unwrap();

        execute_action(
            &mut tx,
            &ws_name,
            ProjectFormat::Sha1,
            &Action {
                action: Some(action::Action::Abandon(AbandonAction {
                    revisions: vec!["@".to_string()],
                })),
            },
            &mut outcome,
        )
        .await
        .unwrap();

        // Create a side commit via new --no-edit, rebase it onto main, and merge
        execute_action(
            &mut tx,
            &ws_name,
            ProjectFormat::Sha1,
            &Action {
                action: Some(action::Action::New(NewAction {
                    parent_revisions: vec!["root()".to_string()],
                    message: "side commit".to_string(),
                    no_edit: true,
                })),
            },
            &mut outcome,
        )
        .await
        .unwrap();
        let side_commits =
            revset_eval::evaluate_commits(tx.repo_mut(), &ws_name, "description('side commit')")
                .await
                .unwrap();
        assert_eq!(side_commits.len(), 1);
        let side_hex = side_commits[0].id().hex();

        execute_action(
            &mut tx,
            &ws_name,
            ProjectFormat::Sha1,
            &Action {
                action: Some(action::Action::Rebase(RebaseAction {
                    sources: vec![side_hex],
                    revisions: vec![],
                    destinations: vec!["main".to_string()],
                    insert_after: vec![],
                    insert_before: vec![],
                    skip_emptied: false,
                })),
            },
            &mut outcome,
        )
        .await
        .unwrap();

        let rebased_side =
            revset_eval::evaluate_commits(tx.repo_mut(), &ws_name, "description('side commit')")
                .await
                .unwrap()[0]
                .id()
                .hex();

        execute_action(
            &mut tx,
            &ws_name,
            ProjectFormat::Sha1,
            &Action {
                action: Some(action::Action::Merge(MergeAction {
                    parent_revisions: vec!["main".to_string(), rebased_side],
                    message: "merge heads".to_string(),
                    bookmark_name: "main".to_string(),
                })),
            },
            &mut outcome,
        )
        .await
        .unwrap();

        let committed_repo = tx.commit("test batch").await.unwrap();
        let merge_id = outcome.created_commit_id.unwrap();
        assert_eq!(
            committed_repo
                .view()
                .get_local_bookmark(RefName::new("main"))
                .as_normal(),
            Some(&merge_id)
        );
    }
}
