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

pub mod parse;

use std::collections::HashSet;
use std::path::{Component, Path, PathBuf};

use anyhow::{bail, Context, Result};
use jj_client_common::ipc::{
    apply_via_sync_or_direct, flush_if_running, vfs_flush_if_running, vfs_swap_base_if_running,
};
use jj_client_common::tree::{hash_workspace_git_tree_sha1, validate_rel_path};
use jj_client_common::workspace::{WorkspaceMeta, METADATA_REL_PATH};
use jjserver_proto::jjserver::v1::{
    action, AbandonAction, Action, BookmarkSetAction, ChangeEntry, CommitAction, DescribeAction,
    EditAction, NewAction, QueryRequest, RebaseAction, RestoreAction, RunActionsRequest,
    RunActionsResponse, SquashAction,
};

use crate::commands::parse::{parse_cli_args, ParsedCommand, WriteSpec};
use crate::server::ServerCommandHandler;
use crate::ServerSubcommands;

fn lexical_normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Prefix(p) => out.push(p.as_os_str()),
            Component::RootDir => out.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            Component::Normal(seg) => out.push(seg),
        }
    }
    out
}

fn normalize_repo_paths(
    workspace_root: &Path,
    effective_cwd: &Path,
    raw_paths: &[String],
) -> Result<Vec<String>> {
    if raw_paths.is_empty() {
        return Ok(Vec::new());
    }
    let abs_ws = lexical_normalize(workspace_root);
    let abs_cwd = if effective_cwd.is_absolute() {
        lexical_normalize(effective_cwd)
    } else {
        let base = std::env::current_dir().context("resolve current_dir")?;
        lexical_normalize(&base.join(effective_cwd))
    };

    let mut normalized = Vec::with_capacity(raw_paths.len());
    for raw in raw_paths {
        let raw_path = Path::new(raw);
        let candidate = if raw_path.is_absolute() {
            lexical_normalize(raw_path)
        } else {
            lexical_normalize(&abs_cwd.join(raw_path))
        };

        let stripped = candidate.strip_prefix(&abs_ws).with_context(|| {
            format!(
                "path {:?} resolves outside workspace root {}",
                raw,
                abs_ws.display()
            )
        })?;
        if stripped.as_os_str().is_empty() {
            continue;
        }
        let mut parts = Vec::new();
        for comp in stripped.components() {
            match comp {
                Component::Normal(os) => {
                    let seg = os
                        .to_str()
                        .with_context(|| format!("non-UTF8 path segment in {raw:?}"))?;
                    parts.push(seg);
                }
                _ => bail!("invalid path component in {raw:?}"),
            }
        }
        let rel = parts.join("/");
        validate_rel_path(&rel)?;
        normalized.push(rel);
    }
    Ok(normalized)
}

fn build_action(spec: WriteSpec, workspace_root: &Path, effective_cwd: &Path) -> Result<Action> {
    let inner = match spec {
        WriteSpec::Describe { revision, message } => {
            action::Action::Describe(DescribeAction { revision, message })
        }
        WriteSpec::Commit { message, raw_paths } => {
            let paths = normalize_repo_paths(workspace_root, effective_cwd, &raw_paths)?;
            action::Action::Commit(CommitAction { message, paths })
        }
        WriteSpec::New {
            parent_revisions,
            message,
            no_edit,
        } => action::Action::New(NewAction {
            parent_revisions,
            message,
            no_edit,
        }),
        WriteSpec::Edit { revision } => action::Action::Edit(EditAction { revision }),
        WriteSpec::Rebase {
            sources,
            revisions,
            destinations,
            insert_after,
            insert_before,
            skip_emptied,
        } => action::Action::Rebase(RebaseAction {
            sources,
            revisions,
            destinations,
            insert_after,
            insert_before,
            skip_emptied,
        }),
        WriteSpec::Squash {
            sources,
            destination,
            message,
            keep_emptied,
            raw_paths,
        } => {
            let paths = normalize_repo_paths(workspace_root, effective_cwd, &raw_paths)?;
            action::Action::Squash(SquashAction {
                sources,
                destination,
                message,
                keep_emptied,
                paths,
            })
        }
        WriteSpec::Abandon { revisions } => action::Action::Abandon(AbandonAction { revisions }),
        WriteSpec::Restore {
            from_revision,
            into_revision,
            raw_paths,
        } => {
            let paths = normalize_repo_paths(workspace_root, effective_cwd, &raw_paths)?;
            action::Action::Restore(RestoreAction {
                from_revision,
                into_revision,
                paths,
            })
        }
        WriteSpec::BookmarkSet {
            name,
            revision,
            allow_backwards,
        } => action::Action::BookmarkSet(BookmarkSetAction {
            name,
            revision,
            allow_backwards,
        }),
    };
    Ok(Action {
        action: Some(inner),
    })
}

fn extract_conflict_overlays(resp: &RunActionsResponse) -> Vec<ChangeEntry> {
    if resp.conflicted_paths.is_empty() {
        return Vec::new();
    }
    let conflicted: HashSet<&str> = resp.conflicted_paths.iter().map(String::as_str).collect();
    resp.working_copy_changes
        .iter()
        .filter(|ch| conflicted.contains(ch.path.as_str()))
        .cloned()
        .collect()
}

pub async fn run_cli(args: &[String], cwd: &Path) -> Result<i32> {
    let handler = ServerCommandHandler;
    run_cli_with_server(args, cwd, &handler).await
}

pub async fn run_cli_with_server(
    args: &[String],
    cwd: &Path,
    server: &dyn ServerSubcommands,
) -> Result<i32> {
    let (globals, parsed) = match parse_cli_args(args) {
        Ok(v) => v,
        Err(usage_err) => {
            eprintln!("{usage_err}");
            return Ok(2);
        }
    };

    let effective_cwd = match &globals.repository {
        Some(repo_dir) if repo_dir.is_absolute() => repo_dir.clone(),
        Some(repo_dir) => cwd.join(repo_dir),
        None => cwd.to_path_buf(),
    };

    match parsed {
        ParsedCommand::DisplayText(text) => {
            if text.ends_with('\n') {
                print!("{text}");
            } else {
                println!("{text}");
            }
            Ok(0)
        }

        ParsedCommand::Server { args: sub_args } => server.execute(&sub_args, &effective_cwd).await,

        ParsedCommand::Query {
            command,
            mut flag_args,
            raw_paths,
        } => {
            let (workspace_root, mut meta) = WorkspaceMeta::discover(&effective_cwd)?;
            let norm_paths = normalize_repo_paths(&workspace_root, &effective_cwd, &raw_paths)?;
            flag_args.extend(norm_paths);

            let sock_path = meta.effective_sync_sock();
            let vfs_sock = meta.effective_mount_control_socket();
            let min_seq = if globals.ignore_working_copy {
                0
            } else if let Some(ref vsock) = vfs_sock {
                vfs_flush_if_running(vsock).await?.unwrap_or(0)
            } else {
                flush_if_running(&sock_path).await?.unwrap_or(0)
            };

            let server_url = meta.effective_server_url();
            let req = QueryRequest {
                workspace_id: meta.workspace_id.clone(),
                min_seq,
                command,
                args: flag_args,
                max_bytes: 0,
            };

            let resp = match crate::rpc::query(&server_url, req).await {
                Ok(r) => r,
                Err(status) => {
                    eprintln!("Error: {} ({})", status.message(), status.code());
                    return Ok(1);
                }
            };

            if workspace_root.join(METADATA_REL_PATH).is_file() {
                if !resp.wc_commit_id.is_empty() {
                    meta.wc_commit_id = resp.wc_commit_id.clone();
                }
                if !resp.operation_id.is_empty() {
                    meta.operation_id = resp.operation_id.clone();
                }
                meta.save(&workspace_root)?;
            }

            if !resp.output.is_empty() {
                if resp.output.ends_with('\n') {
                    print!("{}", resp.output);
                } else {
                    println!("{}", resp.output);
                }
            }

            Ok(resp.exit_code)
        }

        ParsedCommand::Write(spec) => {
            let perf_enabled = std::env::var_os("JJ_SERVER_PERF_LOG").is_some_and(|v| v == "1");
            let t_total = std::time::Instant::now();
            let (workspace_root, mut meta) = WorkspaceMeta::discover(&effective_cwd)?;
            let should_swap_vfs_base = matches!(
                spec,
                WriteSpec::New { .. }
                    | WriteSpec::Edit { .. }
                    | WriteSpec::Rebase { .. }
                    | WriteSpec::Commit { .. }
                    | WriteSpec::Squash { .. }
                    | WriteSpec::Abandon { .. }
                    | WriteSpec::Restore { .. }
            );
            let action_msg = build_action(spec, &workspace_root, &effective_cwd)?;
            let t_discover = t_total.elapsed();

            let t_flush_start = std::time::Instant::now();
            let sock_path = meta.effective_sync_sock();
            let vfs_sock = meta.effective_mount_control_socket();
            let min_seq = if globals.ignore_working_copy {
                0
            } else if let Some(ref vsock) = vfs_sock {
                vfs_flush_if_running(vsock).await?.unwrap_or(0)
            } else {
                flush_if_running(&sock_path).await?.unwrap_or(0)
            };
            let t_flush = t_flush_start.elapsed();

            let t_rpc_start = std::time::Instant::now();
            let server_url = meta.effective_server_url();
            let req = RunActionsRequest {
                workspace_id: meta.workspace_id.clone(),
                min_seq,
                actions: vec![action_msg],
            };

            let (resp, server_tree_id) =
                match crate::rpc::run_actions_with_tree_id(&server_url, req).await {
                    Ok(r) => r,
                    Err(status) => {
                        eprintln!("Error: {} ({})", status.message(), status.code());
                        return Ok(1);
                    }
                };
            let t_rpc = t_rpc_start.elapsed();

            let t_apply_start = std::time::Instant::now();
            let mut vfs_swapped = false;
            if let Some(ref vsock) = vfs_sock {
                if should_swap_vfs_base || !resp.working_copy_changes.is_empty() {
                    if let Some(ref tid) = server_tree_id {
                        let conflict_overlays = extract_conflict_overlays(&resp);
                        vfs_swapped = vfs_swap_base_if_running(
                            vsock,
                            tid,
                            Some(&resp.wc_commit_id),
                            &conflict_overlays,
                        )
                        .await?;
                    }
                }
            }
            if !vfs_swapped {
                apply_via_sync_or_direct(&sock_path, &workspace_root, &resp.working_copy_changes)
                    .await?;
            }
            let t_apply = t_apply_start.elapsed();

            let t_hash_start = std::time::Instant::now();
            if workspace_root.join(METADATA_REL_PATH).is_file() {
                meta.wc_commit_id = resp.wc_commit_id.clone();
                meta.wc_change_id = resp.wc_change_id.clone();
                meta.operation_id = resp.operation_id.clone();
                meta.tree_id = match server_tree_id {
                    Some(tid) if vfs_sock.is_some() || resp.conflicted_paths.is_empty() => tid,
                    _ if vfs_sock.is_some() => meta.tree_id.clone(),
                    _ => hash_workspace_git_tree_sha1(&workspace_root, true)?,
                };
                meta.save(&workspace_root)?;
            }
            let t_post = t_hash_start.elapsed();

            if perf_enabled {
                eprintln!(
                    "{{\"side\":\"jj_write\",\"discover_ms\":{:.3},\"flush_ms\":{:.3},\"rpc_ms\":{:.3},\"apply_ms\":{:.3},\"post_hash_save_ms\":{:.3},\"total_ms\":{:.3}}}",
                    t_discover.as_secs_f64() * 1000.0,
                    t_flush.as_secs_f64() * 1000.0,
                    t_rpc.as_secs_f64() * 1000.0,
                    t_apply.as_secs_f64() * 1000.0,
                    t_post.as_secs_f64() * 1000.0,
                    t_total.elapsed().as_secs_f64() * 1000.0
                );
            }

            if !globals.quiet && !resp.output.is_empty() {
                if resp.output.ends_with('\n') {
                    print!("{}", resp.output);
                } else {
                    println!("{}", resp.output);
                }
            }

            if !resp.conflicted_paths.is_empty() {
                eprintln!(
                    "New conflicts appeared in {} path(s):\n  {}",
                    resp.conflicted_paths.len(),
                    resp.conflicted_paths.join("\n  ")
                );
            }

            Ok(0)
        }
    }
}

#[cfg(test)]
mod tests {
    use jjserver_proto::jjserver::v1::ChangeKind;

    use super::*;

    #[test]
    fn extract_conflict_overlays_keeps_only_conflicted_paths() {
        let resp = RunActionsResponse {
            conflicted_paths: vec!["src/conflict.txt".into()],
            working_copy_changes: vec![
                ChangeEntry {
                    path: "src/clean_sibling.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: b"clean\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 0,
                },
                ChangeEntry {
                    path: "src/conflict.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: b"<<<<<<< Conflict 1 of 1\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 0,
                },
            ],
            ..Default::default()
        };
        let overlays = extract_conflict_overlays(&resp);
        assert_eq!(overlays.len(), 1);
        assert_eq!(overlays[0].path, "src/conflict.txt");
        assert_eq!(overlays[0].content, b"<<<<<<< Conflict 1 of 1\n");

        let clean = RunActionsResponse {
            working_copy_changes: resp.working_copy_changes,
            ..Default::default()
        };
        assert!(extract_conflict_overlays(&clean).is_empty());
    }
}
