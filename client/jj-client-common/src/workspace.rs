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

use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

pub const DEFAULT_SYNC_SOCK: &str = "/run/jj-server/sync.sock";
pub const METADATA_REL_PATH: &str = ".jj/jj-server.json";

/// Persistent local workspace binding written by `jj server init` inside `<dir>/.jj/jj-server.json`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkspaceMeta {
    pub server_url: String,
    pub project_id: String,
    pub repo_id: String,
    pub workspace_id: String,
    pub workspace_dir: String,
    #[serde(default = "default_sync_sock")]
    pub sync_sock: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mount_control_socket: Option<String>,
    #[serde(default)]
    pub wc_commit_id: String,
    #[serde(default)]
    pub wc_change_id: String,
    #[serde(default)]
    pub operation_id: String,
    #[serde(default)]
    pub tree_id: String,
}

pub fn default_sync_sock() -> String {
    env::var("JJ_SERVER_SYNC_SOCK")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_SYNC_SOCK.to_string())
}

impl WorkspaceMeta {
    /// Resolves the effective gRPC server URL (`JJ_SERVER_URL` overrides stored `server_url`).
    pub fn effective_server_url(&self) -> String {
        env::var("JJ_SERVER_URL")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| self.server_url.clone())
    }

    /// Resolves the effective sync Unix socket path (`JJ_SERVER_SYNC_SOCK` overrides stored
    /// `sync_sock`).
    pub fn effective_sync_sock(&self) -> PathBuf {
        env::var("JJ_SERVER_SYNC_SOCK")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(&self.sync_sock))
    }

    /// Resolves the effective `jj-vfs` control Unix socket path (`JJ_SERVER_VFS_SOCKET` overrides
    /// stored `mount_control_socket`). Returns `None` for non-FUSE (direct) workspaces.
    pub fn effective_mount_control_socket(&self) -> Option<PathBuf> {
        env::var("JJ_SERVER_VFS_SOCKET")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .or_else(|| {
                self.mount_control_socket
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned)
            })
            .map(PathBuf::from)
    }

    /// Atomically writes `<workspace_root>/.jj/jj-server.json`.
    pub fn save(&self, workspace_root: &Path) -> Result<()> {
        let jj_dir = workspace_root.join(".jj");
        fs::create_dir_all(&jj_dir).with_context(|| format!("create {}", jj_dir.display()))?;
        let final_path = workspace_root.join(METADATA_REL_PATH);
        let tmp_path = jj_dir.join(format!("jj-server.json.tmp.{}", std::process::id()));
        let bytes = serde_json::to_vec_pretty(self).context("serialize WorkspaceMeta")?;
        fs::write(&tmp_path, bytes).with_context(|| format!("write {}", tmp_path.display()))?;
        fs::rename(&tmp_path, &final_path).with_context(|| {
            format!("rename {} -> {}", tmp_path.display(), final_path.display())
        })?;
        Ok(())
    }

    /// Loads `<workspace_root>/.jj/jj-server.json`.
    pub fn load(workspace_root: &Path) -> Result<Self> {
        let path = workspace_root.join(METADATA_REL_PATH);
        let bytes = fs::read(&path)
            .with_context(|| format!("read workspace metadata {}", path.display()))?;
        serde_json::from_slice(&bytes)
            .with_context(|| format!("parse workspace metadata {}", path.display()))
    }

    /// Walks upward from `start_dir` to locate `.jj/jj-server.json`, or falls back to
    /// `JJ_SERVER_URL` + `JJ_SERVER_WORKSPACE_ID` environment variables if present.
    pub fn discover(start_dir: &Path) -> Result<(PathBuf, Self)> {
        let abs_start = if start_dir.is_absolute() {
            start_dir.to_path_buf()
        } else {
            env::current_dir()
                .context("resolve current_dir")?
                .join(start_dir)
        };

        let mut cur: Option<&Path> = Some(abs_start.as_path());
        while let Some(dir) = cur {
            let candidate = dir.join(METADATA_REL_PATH);
            if candidate.is_file() {
                let meta = Self::load(dir)?;
                return Ok((dir.to_path_buf(), meta));
            }
            cur = dir.parent();
        }

        if let (Ok(server), Ok(ws_id)) = (
            env::var("JJ_SERVER_URL"),
            env::var("JJ_SERVER_WORKSPACE_ID"),
        ) {
            if !server.trim().is_empty() && !ws_id.trim().is_empty() {
                let project_id = env::var("JJ_SERVER_PROJECT").unwrap_or_default();
                let repo_id = env::var("JJ_SERVER_REPO").unwrap_or_else(|_| {
                    ws_id
                        .rsplit_once('/')
                        .map(|(r, _)| r.to_string())
                        .unwrap_or_default()
                });
                let meta = Self {
                    server_url: server,
                    project_id,
                    repo_id,
                    workspace_id: ws_id,
                    workspace_dir: abs_start.to_string_lossy().into_owned(),
                    sync_sock: default_sync_sock(),
                    mount_control_socket: env::var("JJ_SERVER_VFS_SOCKET")
                        .ok()
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty()),
                    wc_commit_id: String::new(),
                    wc_change_id: String::new(),
                    operation_id: String::new(),
                    tree_id: String::new(),
                };
                return Ok((abs_start, meta));
            }
        }

        bail!(
            "Error: There is no jj repo in \"{}\"\nHint: Run `jj server init` first or pass `-R <workspace>`.",
            start_dir.display()
        )
    }
}
