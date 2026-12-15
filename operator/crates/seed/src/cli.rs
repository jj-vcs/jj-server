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
use std::fs::{self, File};
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use clap::Parser;
use serde::Serialize;

use crate::duration::parse_go_duration;
use crate::grpc::{connect_admin, connect_workspaces};
use crate::importer::{delete_repositories, import_archive, ImportOptions};

/// CLI options for `jjserver-seed`.
#[derive(Debug, Clone, Parser)]
#[command(
    name = "jjserver-seed",
    about = "Seed archive importer and task-repo GC for jj-server"
)]
pub struct SeedCli {
    /// Copy this binary to the destination path with 0755 permissions and exit.
    #[arg(long = "copy-self", default_value = "")]
    pub copy_self: String,

    /// Execution mode: `seed` or `gc-repos`.
    #[arg(long = "mode", default_value = "seed")]
    pub mode: String,

    /// gRPC endpoint for jj-server Workspaces service (port 50051).
    #[arg(long = "server", default_value = "")]
    pub server: String,

    /// gRPC endpoint for jj-server Admin service (port 50052).
    #[arg(long = "admin-addr", default_value = "")]
    pub admin_addr: String,

    /// jj-server project identifier.
    #[arg(long = "project-id", default_value = "")]
    pub project_id: String,

    /// Integration repository identifier for seed mode.
    #[arg(long = "repo-id", default_value = "")]
    pub repo_id: String,

    /// Integration repository identifier protected from GC.
    #[arg(long = "integration-repo-id", default_value = "")]
    pub integration_repo_id: String,

    /// Workspace name inside the integration repository.
    #[arg(long = "workspace", default_value = "main")]
    pub workspace: String,

    /// Bookmark name set to the imported seed commit.
    #[arg(long = "bookmark", default_value = "main")]
    pub bookmark: String,

    /// Commit message for the imported seed commit.
    #[arg(long = "message", default_value = "Import initial seed archive")]
    pub message: String,

    /// Path to the `.tar.gz` seed archive.
    #[arg(long = "archive", default_value = "")]
    pub archive: String,

    /// Optional projected ServiceAccount token file.
    #[arg(long = "token-file", default_value = "")]
    pub token_file: String,

    /// Optional Kubernetes termination message file.
    #[arg(long = "termination-log", default_value = "")]
    pub termination_log: String,

    /// Comma-separated expired task repository IDs to delete in gc-repos mode.
    #[arg(long = "repo-ids", default_value = "")]
    pub repo_ids: String,

    /// Task repository TTL in seconds for gc-repos mode.
    #[arg(long = "ttl-seconds", default_value_t = 86400)]
    pub ttl_seconds: i64,

    /// Overall RPC execution timeout (Go duration string such as `5m`, `30s`, `1m30s`).
    #[arg(long = "timeout", default_value = "5m")]
    pub timeout: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct GcResult {
    project_id: String,
    ttl_seconds: i64,
    deleted: usize,
}

/// Parses `args` (excluding argv[0]) and runs `jjserver-seed`, writing JSON output to `stdout`.
pub async fn run_cli<W: Write>(args: &[String], stdout: &mut W) -> Result<()> {
    let mut argv = Vec::with_capacity(args.len() + 1);
    argv.push("jjserver-seed".to_string());
    argv.extend(args.iter().cloned());
    let opts = SeedCli::try_parse_from(argv)?;

    if !opts.copy_self.trim().is_empty() {
        let exe_path = env::current_exe().context("resolving current executable")?;
        return copy_executable(&exe_path, Path::new(opts.copy_self.trim()));
    }

    let timeout = parse_go_duration(&opts.timeout)
        .map_err(|e| anyhow::anyhow!("invalid --timeout {:?}: {e}", opts.timeout))?;

    tokio::time::timeout(timeout, async {
        match opts.mode.as_str() {
            "seed" => run_seed_import(&opts, stdout).await,
            "gc-repos" => run_repo_gc(&opts, stdout).await,
            other => bail!("unsupported --mode {other:?} (want seed or gc-repos)"),
        }
    })
    .await
    .map_err(|_| anyhow::anyhow!("jjserver-seed timed out after {:?}", timeout))?
}

async fn run_seed_import<W: Write>(opts: &SeedCli, stdout: &mut W) -> Result<()> {
    if opts.server.trim().is_empty() {
        bail!("--server is required in seed mode");
    }
    if opts.project_id.trim().is_empty() || opts.repo_id.trim().is_empty() {
        bail!("--project-id and --repo-id are required in seed mode");
    }
    if opts.archive.trim().is_empty() {
        bail!("--archive is required in seed mode");
    }

    let token_file = (!opts.token_file.trim().is_empty()).then_some(opts.token_file.as_str());
    let mut ws_client = connect_workspaces(&opts.server, token_file).await?;
    let res = import_archive(
        &mut ws_client,
        &ImportOptions {
            project_id: opts.project_id.clone(),
            repo_id: opts.repo_id.clone(),
            workspace_name: opts.workspace.clone(),
            bookmark_name: opts.bookmark.clone(),
            commit_message: opts.message.clone(),
            archive_path: opts.archive.clone(),
            max_batch_bytes: 0,
            close_workspace: false,
        },
    )
    .await?;

    write_json_result(&res, &opts.termination_log, stdout)
}

async fn run_repo_gc<W: Write>(opts: &SeedCli, stdout: &mut W) -> Result<()> {
    if opts.admin_addr.trim().is_empty() {
        bail!("--admin-addr is required in gc-repos mode");
    }
    if opts.project_id.trim().is_empty() {
        bail!("--project-id is required in gc-repos mode");
    }

    let token_file = (!opts.token_file.trim().is_empty()).then_some(opts.token_file.as_str());
    let mut admin_client = connect_admin(&opts.admin_addr, token_file).await?;

    let env_list = env::var("EXPIRED_TASK_REPOS").ok();
    let repo_ids = collect_gc_repo_ids(&opts.repo_ids, env_list.as_deref());

    let deleted = delete_repositories(
        &mut admin_client,
        opts.project_id.trim(),
        opts.integration_repo_id.trim(),
        &repo_ids,
    )
    .await?;

    let payload = GcResult {
        project_id: opts.project_id.trim().to_string(),
        ttl_seconds: opts.ttl_seconds,
        deleted,
    };
    write_json_result(&payload, &opts.termination_log, stdout)
}

/// Combines comma-separated repository IDs from `--repo-ids` and `EXPIRED_TASK_REPOS`.
pub fn collect_gc_repo_ids(flag_csv: &str, env_csv: Option<&str>) -> Vec<String> {
    let mut repo_ids = collect_csv(flag_csv);
    if let Some(env_list) = env_csv {
        repo_ids.extend(collect_csv(env_list));
    }
    repo_ids
}

fn collect_csv(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

/// Atomically copies `src_path` to `dst_path` with `0755` permissions.
pub fn copy_executable(src_path: &Path, dst_path: &Path) -> Result<()> {
    if let Some(parent) = dst_path.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent)
            .with_context(|| format!("creating directory for {dst_path:?}"))?;
    }
    let mut in_file =
        File::open(src_path).with_context(|| format!("opening source binary {src_path:?}"))?;
    let mut tmp_name = dst_path.as_os_str().to_os_string();
    tmp_name.push(".tmp");
    let tmp_path = PathBuf::from(tmp_name);

    let mut out_file = File::create(&tmp_path)
        .with_context(|| format!("creating destination binary {tmp_path:?}"))?;
    std::io::copy(&mut in_file, &mut out_file)
        .with_context(|| format!("copying binary to {tmp_path:?}"))?;
    out_file
        .set_permissions(fs::Permissions::from_mode(0o755))
        .with_context(|| format!("chmod 0755 on {tmp_path:?}"))?;
    out_file
        .sync_all()
        .with_context(|| format!("syncing destination binary {tmp_path:?}"))?;
    drop(out_file);

    fs::rename(&tmp_path, dst_path)
        .with_context(|| format!("renaming {tmp_path:?} to {dst_path:?}"))?;
    Ok(())
}

fn write_json_result<T: Serialize, W: Write>(
    val: &T,
    termination_log: &str,
    stdout: &mut W,
) -> Result<()> {
    let raw = serde_json::to_vec(val).context("marshaling result JSON")?;
    stdout.write_all(&raw)?;
    stdout.write_all(b"\n")?;
    let term_path = termination_log.trim();
    if !term_path.is_empty() {
        let p = Path::new(term_path);
        if let Some(parent) = p.parent().filter(|p| !p.as_os_str().is_empty()) {
            let _ = fs::create_dir_all(parent);
        }
        let _ = fs::write(p, &raw);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collect_gc_repo_ids_merges_flag_and_env() {
        assert_eq!(
            collect_gc_repo_ids(" task-a , , task-b ", Some("task-c,task-d , ")),
            vec!["task-a", "task-b", "task-c", "task-d"]
        );
        assert_eq!(collect_gc_repo_ids("", None), Vec::<String>::new());
    }
}
