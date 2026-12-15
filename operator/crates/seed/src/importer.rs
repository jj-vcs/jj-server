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

use std::collections::BTreeMap;
use std::fs::File;
use std::io::Read;

use anyhow::{anyhow, bail, Context, Result};
use async_trait::async_trait;
use flate2::read::GzDecoder;
use jjserver_proto::jjserver::v1::{
    action, admin_client::AdminClient, workspaces_client::WorkspacesClient, Action,
    BookmarkSetAction, ChangeEntry, ChangeKind, CloseWorkspaceRequest, CloseWorkspaceResponse,
    CommitAction, DeleteRepositoryRequest, DeleteRepositoryResponse, NewAction,
    OpenWorkspaceRequest, OpenWorkspaceResponse, QueryRequest, QueryResponse, RunActionsRequest,
    RunActionsResponse, WriteChangesRequest, WriteChangesResponse,
};
use serde::{Deserialize, Serialize};
use tar::{Archive, EntryType};
use tonic::transport::Channel;
use tonic::{Code, Status};

use crate::grpc::{AuthAdminClient, AuthWorkspacesClient};

/// Default per-`WriteChanges` batch payload cap (4 MiB).
pub const DEFAULT_MAX_BATCH_BYTES: usize = 4 * 1024 * 1024;
const MAX_SEQ_PROBE_ATTEMPTS: usize = 3;

/// Configures a seed archive import into a jj-server workspace.
#[derive(Debug, Clone, Default)]
pub struct ImportOptions {
    pub project_id: String,
    pub repo_id: String,
    pub workspace_name: String,
    pub bookmark_name: String,
    pub commit_message: String,
    pub archive_path: String,
    pub max_batch_bytes: usize,
    pub close_workspace: bool,
}

/// JSON-serializable outcome of importing a seed archive.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImportResult {
    pub project_id: String,
    pub integration_repo_id: String,
    pub workspace_id: String,
    pub base_commit_id: String,
    pub operation_id: String,
    pub file_count: usize,
    pub total_bytes: i64,
}

/// Minimal async trait abstracting `jjserver.v1.Workspaces` RPCs for production and tests.
#[async_trait]
pub trait WorkspacesRpc: Send {
    async fn open_workspace(
        &mut self,
        req: OpenWorkspaceRequest,
    ) -> std::result::Result<OpenWorkspaceResponse, Status>;
    async fn write_changes(
        &mut self,
        req: WriteChangesRequest,
    ) -> std::result::Result<WriteChangesResponse, Status>;
    async fn run_actions(
        &mut self,
        req: RunActionsRequest,
    ) -> std::result::Result<RunActionsResponse, Status>;
    async fn query(&mut self, req: QueryRequest) -> std::result::Result<QueryResponse, Status>;
    async fn close_workspace(
        &mut self,
        req: CloseWorkspaceRequest,
    ) -> std::result::Result<CloseWorkspaceResponse, Status>;
}

/// Minimal async trait abstracting `jjserver.v1.Admin` deletion RPCs for production and tests.
#[async_trait]
pub trait AdminRpc: Send {
    async fn delete_repository(
        &mut self,
        req: DeleteRepositoryRequest,
    ) -> std::result::Result<DeleteRepositoryResponse, Status>;
}

macro_rules! impl_workspaces_rpc {
    ($client_ty:ty) => {
        #[async_trait]
        impl WorkspacesRpc for $client_ty {
            async fn open_workspace(
                &mut self,
                req: OpenWorkspaceRequest,
            ) -> std::result::Result<OpenWorkspaceResponse, Status> {
                WorkspacesClient::open_workspace(self, req)
                    .await
                    .map(|r| r.into_inner())
            }

            async fn write_changes(
                &mut self,
                req: WriteChangesRequest,
            ) -> std::result::Result<WriteChangesResponse, Status> {
                WorkspacesClient::write_changes(self, req)
                    .await
                    .map(|r| r.into_inner())
            }

            async fn run_actions(
                &mut self,
                req: RunActionsRequest,
            ) -> std::result::Result<RunActionsResponse, Status> {
                WorkspacesClient::run_actions(self, req)
                    .await
                    .map(|r| r.into_inner())
            }

            async fn query(
                &mut self,
                req: QueryRequest,
            ) -> std::result::Result<QueryResponse, Status> {
                WorkspacesClient::query(self, req)
                    .await
                    .map(|r| r.into_inner())
            }

            async fn close_workspace(
                &mut self,
                req: CloseWorkspaceRequest,
            ) -> std::result::Result<CloseWorkspaceResponse, Status> {
                WorkspacesClient::close_workspace(self, req)
                    .await
                    .map(|r| r.into_inner())
            }
        }
    };
}

impl_workspaces_rpc!(WorkspacesClient<Channel>);
impl_workspaces_rpc!(AuthWorkspacesClient);

macro_rules! impl_admin_rpc {
    ($client_ty:ty) => {
        #[async_trait]
        impl AdminRpc for $client_ty {
            async fn delete_repository(
                &mut self,
                req: DeleteRepositoryRequest,
            ) -> std::result::Result<DeleteRepositoryResponse, Status> {
                AdminClient::delete_repository(self, req)
                    .await
                    .map(|r| r.into_inner())
            }
        }
    };
}

impl_admin_rpc!(AdminClient<Channel>);
impl_admin_rpc!(AuthAdminClient);

/// Reads a gzip-compressed tar stream and converts its regular files, executables,
/// and symlinks into deterministic, path-sorted `ChangeEntry` records.
pub fn extract_tar_gz<R: Read>(reader: R) -> Result<Vec<ChangeEntry>> {
    let gz = GzDecoder::new(reader);
    let mut archive = Archive::new(gz);
    let mut by_path: BTreeMap<String, ChangeEntry> = BTreeMap::new();

    let entries = archive
        .entries()
        .context("reading gzip/tar archive entries")?;
    for entry_res in entries {
        let mut entry = entry_res.context("reading tar header")?;
        let entry_type = entry.header().entry_type();
        if matches!(
            entry_type,
            EntryType::XHeader
                | EntryType::XGlobalHeader
                | EntryType::GNULongName
                | EntryType::GNULongLink
        ) {
            continue;
        }

        // Scope Cow<[u8]> borrow of `entry` before calling `entry.read_to_end(...)`.
        let rel_path = {
            let raw_path_bytes = entry.path_bytes();
            let raw_path = std::str::from_utf8(&raw_path_bytes)
                .with_context(|| format!("non-UTF-8 tar entry path {:?}", raw_path_bytes))?;
            match normalize_tar_path(raw_path)? {
                Some(p) => p,
                None => continue,
            }
        };

        match entry_type {
            EntryType::Directory => continue,
            EntryType::Symlink => {
                let link_bytes = entry
                    .link_name_bytes()
                    .ok_or_else(|| anyhow!("symlink entry {rel_path:?} missing link target"))?;
                let target = std::str::from_utf8(&link_bytes)
                    .with_context(|| format!("non-UTF-8 symlink target for {rel_path:?}"))?
                    .trim()
                    .to_string();
                if target.is_empty() {
                    bail!("symlink entry {rel_path:?} has empty link target");
                }
                by_path.insert(
                    rel_path.clone(),
                    ChangeEntry {
                        path: rel_path,
                        kind: ChangeKind::Symlink as i32,
                        content: Vec::new(),
                        symlink_target: target,
                        executable: false,
                        seq: 0,
                    },
                );
            }
            EntryType::Regular | EntryType::Continuous => {
                let mode = entry.header().mode().unwrap_or(0o644);
                let mut content = Vec::new();
                entry
                    .read_to_end(&mut content)
                    .with_context(|| format!("reading tar entry {rel_path:?}"))?;
                let is_exec = (mode & 0o111) != 0;
                let kind = if is_exec {
                    ChangeKind::Executable
                } else {
                    ChangeKind::File
                };
                by_path.insert(
                    rel_path.clone(),
                    ChangeEntry {
                        path: rel_path,
                        kind: kind as i32,
                        content,
                        symlink_target: String::new(),
                        executable: is_exec,
                        seq: 0,
                    },
                );
            }
            other => {
                bail!("unsupported tar entry type {other:?} for {rel_path:?}");
            }
        }
    }

    Ok(by_path.into_values().collect())
}

/// Opens `opts.archive_path` and imports it into `<repo_id>/<workspace_name>`.
pub async fn import_archive<W: WorkspacesRpc>(
    ws_client: &mut W,
    opts: &ImportOptions,
) -> Result<ImportResult> {
    let archive_path = opts.archive_path.trim();
    if archive_path.is_empty() {
        bail!("archive_path is required");
    }
    let file = File::open(archive_path)
        .with_context(|| format!("opening seed archive {archive_path:?}"))?;
    import_archive_from_reader(ws_client, opts, file).await
}

/// Unpacks a `.tar.gz` reader and imports it into `<repo_id>/<workspace_name>` via
/// `OpenWorkspace`, `WriteChanges` (with seq-mismatch probe), and `RunActions`.
pub async fn import_archive_from_reader<W: WorkspacesRpc, R: Read>(
    ws_client: &mut W,
    opts: &ImportOptions,
    reader: R,
) -> Result<ImportResult> {
    let project_id = opts.project_id.trim();
    let repo_id = opts.repo_id.trim();
    if project_id.is_empty() || repo_id.is_empty() {
        bail!("project_id and repo_id are required");
    }

    let ws_name = if opts.workspace_name.trim().is_empty() {
        "main"
    } else {
        opts.workspace_name.trim()
    };
    let bookmark = if opts.bookmark_name.trim().is_empty() {
        "main"
    } else {
        opts.bookmark_name.trim()
    };
    let commit_msg = if opts.commit_message.trim().is_empty() {
        "Import initial seed archive"
    } else {
        opts.commit_message.trim()
    };
    let max_batch_bytes = if opts.max_batch_bytes == 0 {
        DEFAULT_MAX_BATCH_BYTES
    } else {
        opts.max_batch_bytes
    };

    let mut archive_entries = extract_tar_gz(reader)?;

    let open_resp = ws_client
        .open_workspace(OpenWorkspaceRequest {
            project_id: project_id.to_string(),
            repo_id: repo_id.to_string(),
            name: ws_name.to_string(),
            base_commit_id: String::new(),
        })
        .await
        .with_context(|| format!("opening workspace {repo_id}/{ws_name}"))?;
    let ws_id = open_resp.workspace_id;

    let applied_seq = probe_applied_seq(ws_client, &ws_id).await?;
    let mut next_seq = applied_seq + 1;

    // Reset `@` directly onto `root()` so re-seeding never stacks commits onto a prior `main`.
    ws_client
        .run_actions(RunActionsRequest {
            workspace_id: ws_id.clone(),
            min_seq: applied_seq,
            actions: vec![Action {
                action: Some(action::Action::New(NewAction {
                    parent_revisions: vec!["root()".to_string()],
                    message: String::new(),
                    no_edit: false,
                })),
            }],
        })
        .await
        .with_context(|| format!("resetting workspace {ws_id:?} onto root()"))?;

    let file_count = archive_entries.len();
    let total_bytes: i64 = archive_entries
        .iter()
        .map(|e| (e.content.len() + e.symlink_target.len()) as i64)
        .sum();

    let mut highest_seq = applied_seq;
    let mut start = 0;
    while start < archive_entries.len() {
        let first_seq = next_seq;
        let mut batch = Vec::new();
        let mut batch_bytes = 0usize;
        while start < archive_entries.len() {
            let item_size = archive_entries[start].path.len()
                + archive_entries[start].content.len()
                + archive_entries[start].symlink_target.len();
            if !batch.is_empty() && batch_bytes + item_size > max_batch_bytes {
                break;
            }
            let mut item = std::mem::take(&mut archive_entries[start]);
            item.seq = next_seq;
            batch.push(item);
            batch_bytes += item_size;
            next_seq += 1;
            start += 1;
        }
        let wc_resp = ws_client
            .write_changes(WriteChangesRequest {
                workspace_id: ws_id.clone(),
                first_seq,
                changes: batch,
            })
            .await
            .with_context(|| format!("writing seed changes starting at seq {first_seq}"))?;
        highest_seq = wc_resp.applied_seq;
    }

    let run_resp = ws_client
        .run_actions(RunActionsRequest {
            workspace_id: ws_id.clone(),
            min_seq: highest_seq,
            actions: vec![
                Action {
                    action: Some(action::Action::Commit(CommitAction {
                        message: commit_msg.to_string(),
                        paths: Vec::new(),
                    })),
                },
                Action {
                    action: Some(action::Action::BookmarkSet(BookmarkSetAction {
                        name: bookmark.to_string(),
                        revision: "@-".to_string(),
                        allow_backwards: true,
                    })),
                },
            ],
        })
        .await
        .with_context(|| format!("committing seed archive onto {bookmark:?}"))?;

    let mut base_commit_id = run_resp.created_commit_id.trim().to_string();
    if base_commit_id.is_empty() {
        if let Ok(q_resp) = ws_client
            .query(QueryRequest {
                workspace_id: ws_id.clone(),
                min_seq: 0,
                command: "resolve".to_string(),
                args: vec![bookmark.to_string()],
                max_bytes: 0,
            })
            .await
        {
            if let Some(first) = q_resp.resolved_commit_ids.first() {
                base_commit_id = first.trim().to_string();
            }
        }
    }
    if base_commit_id.is_empty() {
        bail!("RunActions returned empty created_commit_id for seed import");
    }

    if opts.close_workspace {
        ws_client
            .close_workspace(CloseWorkspaceRequest {
                workspace_id: ws_id.clone(),
            })
            .await
            .with_context(|| format!("closing workspace {ws_id:?}"))?;
    }

    Ok(ImportResult {
        project_id: project_id.to_string(),
        integration_repo_id: repo_id.to_string(),
        workspace_id: ws_id,
        base_commit_id,
        operation_id: run_resp.operation_id,
        file_count,
        total_bytes,
    })
}

/// Deletes expired task repositories via `Admin::DeleteRepository`, protecting `integration_repo_id`.
pub async fn delete_repositories<A: AdminRpc>(
    admin_client: &mut A,
    project_id: &str,
    integration_repo_id: &str,
    repo_ids: &[String],
) -> Result<usize> {
    let mut deleted = 0usize;
    for raw_id in repo_ids {
        let repo_id = raw_id.trim();
        if repo_id.is_empty() || repo_id == integration_repo_id {
            continue;
        }
        let resp = admin_client
            .delete_repository(DeleteRepositoryRequest {
                project_id: project_id.to_string(),
                repo_id: repo_id.to_string(),
            })
            .await
            .with_context(|| {
                format!("deleting repository {repo_id:?} in project {project_id:?}")
            })?;
        if resp.deleted {
            deleted += 1;
        }
    }
    Ok(deleted)
}

async fn probe_applied_seq<W: WorkspacesRpc>(ws_client: &mut W, ws_id: &str) -> Result<i64> {
    let mut probe_first_seq = 1_i64;
    for _ in 0..MAX_SEQ_PROBE_ATTEMPTS {
        match ws_client
            .write_changes(WriteChangesRequest {
                workspace_id: ws_id.to_string(),
                first_seq: probe_first_seq,
                changes: Vec::new(),
            })
            .await
        {
            Ok(resp) => return Ok(resp.applied_seq),
            Err(status) => {
                if let Some(expected_seq) = parse_expected_seq_status(&status) {
                    if expected_seq > 0 && expected_seq != probe_first_seq {
                        probe_first_seq = expected_seq;
                        continue;
                    }
                }
                bail!("probing applied_seq for {ws_id:?} (first_seq={probe_first_seq}): {status}");
            }
        }
    }
    bail!(
        "probing applied_seq for {ws_id:?} exceeded {MAX_SEQ_PROBE_ATTEMPTS} probe attempts (last first_seq={probe_first_seq})"
    )
}

fn parse_expected_seq_status(status: &Status) -> Option<i64> {
    if status.code() != Code::FailedPrecondition && status.code() != Code::InvalidArgument {
        return None;
    }
    parse_expected_seq_message(status.message())
}

/// Extracts `<N>` from a `WriteChanges` seq-mismatch error message containing
/// `expected <N>` or `want <N>`.
pub fn parse_expected_seq_message(msg: &str) -> Option<i64> {
    let tokens: Vec<&str> = msg.split_whitespace().collect();
    for pair in tokens.windows(2) {
        let kw = pair[0].trim_matches(|c: char| !c.is_ascii_alphanumeric());
        if kw == "expected" || kw == "want" {
            let digits: String = pair[1].chars().take_while(|c| c.is_ascii_digit()).collect();
            if let Some(n) = digits.parse::<i64>().ok().filter(|&n| n > 0) {
                return Some(n);
            }
        }
    }
    None
}

/// Normalizes a tar archive entry path, rejecting absolute paths and `..` escapes,
/// and returning `Ok(None)` for `.`, `.jj/...`, and `.git/...` entries.
pub fn normalize_tar_path(raw: &str) -> Result<Option<String>> {
    let mut trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "." || trimmed == "./" {
        return Ok(None);
    }
    if trimmed.starts_with('/') {
        bail!("tar entry {raw:?} must not be an absolute path");
    }
    while let Some(rest) = trimmed.strip_prefix("./") {
        trimmed = rest;
    }
    if trimmed.is_empty() || trimmed == "." {
        return Ok(None);
    }

    // Lexical clean matching POSIX/Go `path.Clean` while rejecting any root escape.
    let mut parts: Vec<&str> = Vec::new();
    for seg in trimmed.split('/') {
        match seg {
            "" | "." => continue,
            ".." => {
                if parts.pop().is_none() {
                    bail!("tar entry {raw:?} escapes workspace root");
                }
            }
            other => parts.push(other),
        }
    }
    if parts.is_empty() {
        return Ok(None);
    }
    let cleaned = parts.join("/");
    if cleaned == ".jj"
        || cleaned.starts_with(".jj/")
        || cleaned == ".git"
        || cleaned.starts_with(".git/")
    {
        return Ok(None);
    }
    Ok(Some(cleaned))
}
