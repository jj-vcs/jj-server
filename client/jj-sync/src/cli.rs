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
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result};
use clap::Parser;
use jj_client_common::workspace::{WorkspaceMeta, DEFAULT_SYNC_SOCK, METADATA_REL_PATH};

pub const DEFAULT_BATCH_MS: u64 = 20;
pub const DEFAULT_BATCH_BYTES: usize = 1_048_576;

/// CLI arguments for the `jj-sync` workspace file-streaming daemon.
#[derive(Debug, Clone, Parser)]
#[command(
    name = "jj-sync",
    about = "Streams workspace filesystem mutations to jj-server via WriteChanges"
)]
pub struct CliArgs {
    /// Target workspace directory (overrides positional `<dir>`).
    #[arg(long = "workspace-dir")]
    pub workspace_dir: Option<PathBuf>,

    /// Optional positional workspace directory (defaults to `/workspace`).
    pub dir: Option<PathBuf>,

    /// gRPC endpoint URL for `jj-server` (`JJ_SERVER_URL` or `.jj/jj-server.json`).
    #[arg(long = "server")]
    pub server: Option<String>,

    /// Canonical workspace ID `<repo_id>/<name>` (`JJ_SERVER_WORKSPACE_ID` or `.jj/jj-server.json`).
    #[arg(long = "workspace-id")]
    pub workspace_id: Option<String>,

    /// Unix domain socket path (`JJ_SERVER_SYNC_SOCK` or `.jj/jj-server.json`).
    #[arg(long = "socket")]
    pub socket: Option<PathBuf>,

    /// Coalescing timer interval in milliseconds.
    #[arg(long = "batch-ms", default_value_t = DEFAULT_BATCH_MS)]
    pub batch_ms: u64,

    /// Immediate batch flush threshold and max RPC payload bytes.
    #[arg(long = "batch-bytes", default_value_t = DEFAULT_BATCH_BYTES)]
    pub batch_bytes: usize,

    /// Upload existing workspace files at startup instead of baselining them at `seq = 0`.
    #[arg(long = "rescan-on-start", default_value_t = false)]
    pub rescan_on_start: bool,
}

/// Resolved runtime configuration for `jj-sync`.
#[derive(Debug, Clone)]
pub struct DaemonConfig {
    pub workspace_dir: PathBuf,
    pub server_url: String,
    pub workspace_id: String,
    pub socket: PathBuf,
    pub batch_ms: u64,
    pub batch_bytes: usize,
    pub rescan_on_start: bool,
}

fn clean_lexical_path(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

fn non_empty_env(name: &str) -> Option<String> {
    env::var(name)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn non_empty_opt(val: Option<String>) -> Option<String> {
    val.map(|v| v.trim().to_string()).filter(|v| !v.is_empty())
}

impl DaemonConfig {
    /// Parses CLI arguments and resolves fallbacks from environment variables and
    /// `.jj/jj-server.json`.
    pub fn from_args(args: Vec<String>) -> Result<Self> {
        let cli = CliArgs::try_parse_from(args).context("parse jj-sync arguments")?;
        Self::from_cli(cli)
    }

    /// Resolves `DaemonConfig` from parsed `CliArgs`.
    pub fn from_cli(cli: CliArgs) -> Result<Self> {
        let explicit_dir = cli.workspace_dir.is_some() || cli.dir.is_some();
        let raw_dir = cli
            .workspace_dir
            .or(cli.dir)
            .unwrap_or_else(|| PathBuf::from("/workspace"));

        let abs_dir = if raw_dir.is_absolute() {
            clean_lexical_path(&raw_dir)
        } else {
            clean_lexical_path(
                &env::current_dir()
                    .context("resolve current_dir")?
                    .join(raw_dir),
            )
        };

        let (workspace_dir, discovered_meta) = if abs_dir.join(METADATA_REL_PATH).is_file() {
            let meta = WorkspaceMeta::load(&abs_dir)?;
            (abs_dir, Some(meta))
        } else if !explicit_dir || cli.workspace_id.is_none() {
            match WorkspaceMeta::discover(&abs_dir) {
                Ok((root, meta)) => {
                    let chosen_dir = if explicit_dir && !root.join(METADATA_REL_PATH).is_file() {
                        abs_dir
                    } else {
                        clean_lexical_path(&root)
                    };
                    (chosen_dir, Some(meta))
                }
                Err(_) => (abs_dir, None),
            }
        } else {
            (abs_dir, None)
        };

        let server_url = non_empty_opt(cli.server)
            .or_else(|| non_empty_env("JJ_SERVER_URL"))
            .or_else(|| {
                discovered_meta
                    .as_ref()
                    .and_then(|m| non_empty_opt(Some(m.server_url.clone())))
            })
            .context(
                "missing server URL: pass --server, set JJ_SERVER_URL, or run inside an initialized workspace",
            )?;

        let workspace_id = non_empty_opt(cli.workspace_id)
            .or_else(|| non_empty_env("JJ_SERVER_WORKSPACE_ID"))
            .or_else(|| {
                discovered_meta
                    .as_ref()
                    .and_then(|m| non_empty_opt(Some(m.workspace_id.clone())))
            })
            .context(
                "missing workspace ID: pass --workspace-id, set JJ_SERVER_WORKSPACE_ID, or run inside an initialized workspace",
            )?;

        let socket = cli
            .socket
            .filter(|p| !p.as_os_str().is_empty())
            .or_else(|| non_empty_env("JJ_SERVER_SYNC_SOCK").map(PathBuf::from))
            .or_else(|| {
                discovered_meta
                    .as_ref()
                    .and_then(|m| non_empty_opt(Some(m.sync_sock.clone())))
                    .map(PathBuf::from)
            })
            .unwrap_or_else(|| PathBuf::from(DEFAULT_SYNC_SOCK));

        let batch_ms = cli.batch_ms.max(1);
        let batch_bytes = cli.batch_bytes.max(1);

        Ok(Self {
            workspace_dir,
            server_url,
            workspace_id,
            socket,
            batch_ms,
            batch_bytes,
            rescan_on_start: cli.rescan_on_start,
        })
    }
}

#[cfg(test)]
mod tests {
    use jj_client_common::test_support::isolated_temp_root;
    use tempfile::Builder;

    use super::*;

    #[test]
    fn cli_discovers_workspace_meta_and_respects_overrides() {
        let dir = Builder::new()
            .prefix("sync-cli-")
            .tempdir_in(isolated_temp_root())
            .unwrap();
        let meta = WorkspaceMeta {
            server_url: "http://127.0.0.1:50051".into(),
            project_id: "demo".into(),
            repo_id: "demo-r1".into(),
            workspace_id: "demo-r1/default".into(),
            workspace_dir: dir.path().to_string_lossy().into_owned(),
            sync_sock: "/tmp/meta-sync.sock".into(),
            mount_control_socket: None,
            wc_commit_id: String::new(),
            wc_change_id: String::new(),
            operation_id: String::new(),
            tree_id: String::new(),
        };
        meta.save(dir.path()).unwrap();

        let cfg = DaemonConfig::from_args(vec![
            "jj-sync".into(),
            dir.path().to_string_lossy().into_owned(),
        ])
        .unwrap();
        assert_eq!(cfg.workspace_dir, dir.path());
        assert_eq!(cfg.server_url, "http://127.0.0.1:50051");
        assert_eq!(cfg.workspace_id, "demo-r1/default");
        assert_eq!(cfg.batch_ms, 20);
        assert_eq!(cfg.batch_bytes, 1_048_576);
        assert!(!cfg.rescan_on_start);

        let override_cfg = DaemonConfig::from_args(vec![
            "jj-sync".into(),
            "--workspace-dir".into(),
            dir.path().to_string_lossy().into_owned(),
            "--server".into(),
            "http://127.0.0.1:60051".into(),
            "--workspace-id".into(),
            "custom/ws".into(),
            "--socket".into(),
            "/tmp/custom.sock".into(),
            "--batch-ms".into(),
            "50".into(),
            "--batch-bytes".into(),
            "2097152".into(),
            "--rescan-on-start".into(),
        ])
        .unwrap();
        assert_eq!(override_cfg.server_url, "http://127.0.0.1:60051");
        assert_eq!(override_cfg.workspace_id, "custom/ws");
        assert_eq!(override_cfg.socket, PathBuf::from("/tmp/custom.sock"));
        assert_eq!(override_cfg.batch_ms, 50);
        assert_eq!(override_cfg.batch_bytes, 2_097_152);
        assert!(override_cfg.rescan_on_start);
    }
}
