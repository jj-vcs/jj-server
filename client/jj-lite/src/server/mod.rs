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

pub mod git_export;
pub mod git_import;

use std::env;
use std::fs;
use std::future::Future;
use std::io::ErrorKind;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use clap::{error::ErrorKind as ClapErrorKind, Args, Parser, Subcommand};
use jj_client_common::ipc::{
    apply_via_sync_or_direct, flush_if_running, send_sync_request, vfs_flush_if_running,
    vfs_unmount, SyncRequest,
};
use jj_client_common::tree::{apply_changes_to_dir, hash_workspace_git_tree_sha1};
use jj_client_common::workspace::{WorkspaceMeta, DEFAULT_SYNC_SOCK, METADATA_REL_PATH};
use jjserver_proto::jjserver::build::v1::{TargetStatus, TestRequest};
use jjserver_proto::jjserver::v1::{
    provenance_client::ProvenanceClient, AssociationType, CheckoutRequest, ContextType,
    CreateAssociationRequest, EntityAssociation, EntityContext, EntityKind,
    GetCommitProvenanceRequest, OpenWorkspaceRequest, QueryRequest, RecordEntityContextRequest,
};
use serde::Serialize;

use crate::ServerSubcommands;

pub struct ServerCommandHandler;

impl ServerSubcommands for ServerCommandHandler {
    fn execute<'a>(
        &'a self,
        args: &'a [String],
        cwd: &'a Path,
    ) -> Pin<Box<dyn Future<Output = Result<i32>> + Send + 'a>> {
        Box::pin(dispatch_server(args, cwd))
    }
}

#[derive(Debug, Parser)]
#[command(
    name = "jj server",
    about = "jj-server workspace, remote test, materialization, and provenance commands"
)]
struct ServerCli {
    #[command(subcommand)]
    subcommand: ServerCmd,
}

#[derive(Debug, Subcommand)]
enum ServerCmd {
    /// Initialize a local directory bound to a server-held jj-server workspace.
    Init(InitArgs),
    /// Flush and cleanly unmount a `jj-vfs` FUSE-mounted jj-server workspace.
    Unmount(UnmountArgs),
    /// Flush pending edits and execute commit-addressed remote Bazel tests via bazel-build.
    Test(TestArgs),
    /// Materialize a commit's file tree directly on disk without mutating operation history.
    Materialize(MaterializeArgs),
    /// Record agent prompt, trajectory, and lineage associations in jj-meta.
    RecordProvenance(RecordProvenanceArgs),
    /// Fetch the commit provenance subgraph from jj-meta as JSON.
    GetProvenance(GetProvenanceArgs),
    /// Import commits, trees, blobs, and symlinks from a local Git repository with 1:1 SHA-1
    /// parity.
    GitImport(git_import::GitImportArgs),
    /// Export an unconflicted commit graph from jj-server to a Git repository or remote.
    GitExport(git_export::GitExportArgs),
}

#[derive(Debug, Args)]
struct InitArgs {
    /// gRPC endpoint URL for jj-server (falls back to JJ_SERVER_URL).
    #[arg(long)]
    server: Option<String>,

    /// jj-server project identifier (falls back to JJ_SERVER_PROJECT).
    #[arg(long)]
    project: Option<String>,

    /// Repository identifier within the project (falls back to JJ_SERVER_REPO).
    #[arg(long)]
    repo: Option<String>,

    /// Base commit hex digest on which to open `@` (falls back to JJ_SERVER_BASE; empty uses root).
    #[arg(long)]
    base: Option<String>,

    /// Workspace name within the repository.
    #[arg(long, default_value = "default")]
    name: String,

    /// Mount workspace lazily via `jj-vfs` FUSE instead of eager Checkout + `jj-sync`.
    #[arg(long, default_value_t = false)]
    mount: bool,

    /// Optional per-node `jj-cache` Unix socket path forwarded to `jj-vfs` under `--mount`.
    #[arg(long = "cache-socket")]
    cache_socket: Option<String>,

    /// Optional bounded in-memory blob cache size in bytes forwarded to `jj-vfs` under `--mount`.
    #[arg(long = "cache-size-bytes")]
    cache_size_bytes: Option<u64>,

    /// Optional comma-separated ignore patterns forwarded to `jj-vfs` under `--mount`.
    #[arg(long = "ignore-patterns")]
    ignore_patterns: Option<String>,

    /// Optional explicit Unix control socket path for `jj-vfs` under `--mount`.
    #[arg(long = "vfs-sock")]
    vfs_sock: Option<String>,

    /// Pass `--no-userns` to `jj-vfs mount` when caller already holds mount capability.
    #[arg(long = "no-userns", default_value_t = false)]
    no_userns: bool,

    /// Unix socket path for jj-sync (falls back to JJ_SERVER_SYNC_SOCK, then
    /// /run/jj-server/sync.sock).
    #[arg(long = "sync-sock")]
    sync_sock: Option<String>,

    /// Do not spawn the background jj-sync daemon (or `jj-vfs` under `--mount`).
    #[arg(long = "no-sync", default_value_t = false)]
    no_sync: bool,

    /// Target workspace directory to create and initialize.
    #[arg(value_name = "DIR")]
    dir: PathBuf,
}

#[derive(Debug, Args)]
struct UnmountArgs {
    /// Explicit `jj-vfs` control Unix socket path (overrides `.jj/jj-server.json` /
    /// `JJ_SERVER_VFS_SOCKET`).
    #[arg(long = "socket")]
    socket: Option<PathBuf>,

    /// Skip flushing pending write-journal mutations before unmounting.
    #[arg(long = "no-flush", default_value_t = false)]
    no_flush: bool,

    /// Maximum seconds to wait for pre-unmount flush.
    #[arg(long = "timeout-secs", default_value_t = 30)]
    timeout_secs: u64,

    /// Optional workspace directory (defaults to current working directory).
    #[arg(value_name = "DIR")]
    dir: Option<PathBuf>,
}

#[derive(Debug, Args)]
struct TestArgs {
    /// Optional gRPC endpoint URL for bazel-build (falls back to JJ_SERVER_BUILD, then workspace
    /// server_url).
    #[arg(long = "build-server")]
    build_server: Option<String>,

    /// Optional warm snapshot tag override.
    #[arg(long = "warm-tag", default_value = "")]
    warm_tag: String,

    /// Revision expression or commit hex ID to test (e.g. `@-`, `@`, or commit SHA).
    #[arg(value_name = "REVISION")]
    revision: String,

    /// Bazel test target patterns (e.g. `//shop/currency:currency_test`).
    #[arg(value_name = "TARGETS", required = true, num_args = 1..)]
    targets: Vec<String>,
}

#[derive(Debug, Args)]
struct MaterializeArgs {
    /// Destination commit hex ID (or revision) whose tree should be materialized.
    #[arg(value_name = "COMMIT")]
    commit: String,
}

#[derive(Debug, Args)]
struct RecordProvenanceArgs {
    /// gRPC endpoint URL for jj-meta (falls back to JJ_SERVER_META, then JJ_SERVER_URL).
    #[arg(long)]
    meta: Option<String>,

    /// jj-server project identifier (falls back to JJ_SERVER_PROJECT).
    #[arg(long)]
    project: Option<String>,

    /// Repository identifier (falls back to JJ_SERVER_REPO).
    #[arg(long)]
    repo: Option<String>,

    /// Commit hex ID to attach provenance to.
    #[arg(long)]
    commit: String,

    /// Task identifier (e.g. `t01`).
    #[arg(long)]
    task: String,

    /// SHA-256 hex digest of the agent prompt.
    #[arg(long = "prompt-sha256")]
    prompt_sha256: String,

    /// Inline JSON metadata for AGENT.PROMPT.
    #[arg(long = "prompt-json")]
    prompt_json: String,

    /// Inline JSON summary for AGENT.TRAJECTORY.
    #[arg(long = "trajectory-json")]
    trajectory_json: String,

    /// Optional caller JWT `sub` claim.
    #[arg(long = "actor-sub")]
    actor_sub: Option<String>,

    /// Optional Substrate `actorUID` claim; when non-empty, also records EXECUTED_BY.
    #[arg(long = "actor-uid")]
    actor_uid: Option<String>,
}

#[derive(Debug, Args)]
struct GetProvenanceArgs {
    /// gRPC endpoint URL for jj-meta (falls back to JJ_SERVER_META, then JJ_SERVER_URL).
    #[arg(long)]
    meta: Option<String>,

    /// jj-server project identifier (falls back to JJ_SERVER_PROJECT).
    #[arg(long)]
    project: Option<String>,

    /// Commit hex ID to inspect.
    #[arg(long)]
    commit: String,

    /// Include offloaded context payloads.
    #[arg(long = "include-payloads", default_value_t = false)]
    include_payloads: bool,
}

#[derive(Debug, Serialize)]
struct ServerTestJsonOutput {
    passed: bool,
    commit: String,
    invocation_id: String,
    portal_url: String,
    duration_ms: i64,
    warm_tag_used: String,
    stats: ServerTestStatsJson,
    target_results: Vec<ServerTargetResultJson>,
}

#[derive(Debug, Serialize)]
struct ServerTestStatsJson {
    total_actions: i64,
    remote_cache_hits: i64,
    remote_executions: i64,
    local_executions: i64,
    server_pid: i64,
    packages_loaded: i64,
}

#[derive(Debug, Serialize)]
struct ServerTargetResultJson {
    target: String,
    status: String,
    passed: bool,
    duration_ms: i64,
    log_excerpt: String,
}

#[derive(Debug, Serialize)]
struct ProvenanceGraphJson {
    entity_uri: String,
    entities: Vec<ProvenanceEntityJson>,
    contexts: Vec<ProvenanceContextJson>,
    associations: Vec<ProvenanceAssociationJson>,
}

#[derive(Debug, Serialize)]
struct ProvenanceEntityJson {
    entity_uri: String,
    kind: i32,
    project_id: String,
    retention_days: i32,
}

#[derive(Debug, Serialize)]
struct ProvenanceContextJson {
    entity_uri: String,
    context_id: String,
    context_type: i32,
    json: String,
    fingerprint: String,
    project_id: String,
    repo_id: String,
    actor_sub: String,
    actor_uid: String,
}

#[derive(Debug, Serialize)]
struct ProvenanceAssociationJson {
    source_uri: String,
    target_uri: String,
    association_type: i32,
}

pub async fn dispatch_server(args: &[String], cwd: &Path) -> Result<i32> {
    let parsed = match ServerCli::try_parse_from(
        std::iter::once("jj server").chain(args.iter().map(String::as_str)),
    ) {
        Ok(cli) => cli,
        Err(err) => match err.kind() {
            ClapErrorKind::DisplayHelp | ClapErrorKind::DisplayVersion => {
                print!("{err}");
                return Ok(0);
            }
            _ => {
                eprint!("{err}");
                eprintln!(
                    "Supported server subcommands: server init, server unmount, server test, server materialize, server record-provenance, server get-provenance, server git-import, server git-export"
                );
                return Ok(2);
            }
        },
    };

    match parsed.subcommand {
        ServerCmd::Init(cmd) => exec_init(cmd, cwd).await,
        ServerCmd::Unmount(cmd) => exec_unmount(cmd, cwd).await,
        ServerCmd::Test(cmd) => exec_test(cmd, cwd).await,
        ServerCmd::Materialize(cmd) => exec_materialize(cmd, cwd).await,
        ServerCmd::RecordProvenance(cmd) => exec_record_provenance(cmd).await,
        ServerCmd::GetProvenance(cmd) => exec_get_provenance(cmd).await,
        ServerCmd::GitImport(cmd) => git_import::exec_git_import(cmd, cwd).await,
        ServerCmd::GitExport(cmd) => git_export::exec_git_export(cmd, cwd).await,
    }
}

fn non_empty_opt_or_env(flag: Option<String>, env_key: &str) -> Option<String> {
    if let Some(v) = flag {
        let trimmed = v.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    env::var(env_key)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn format_status(op: &str, status: tonic::Status) -> anyhow::Error {
    anyhow::anyhow!(
        "gRPC {op} failed ({:?}): {}",
        status.code(),
        status.message()
    )
}

fn resolve_sync_socket_path(
    explicit_flag: Option<String>,
    cwd: &Path,
    abs_workspace_dir: &Path,
) -> Result<PathBuf> {
    let flag_trimmed = explicit_flag
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let env_trimmed = env::var("JJ_SERVER_SYNC_SOCK")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let was_explicit = flag_trimmed.is_some() || env_trimmed.is_some();
    let candidate_raw = flag_trimmed
        .or(env_trimmed)
        .unwrap_or_else(|| DEFAULT_SYNC_SOCK.to_string());

    let candidate_path = {
        let p = PathBuf::from(&candidate_raw);
        if p.is_absolute() {
            p
        } else {
            cwd.join(p)
        }
    };

    if candidate_raw == DEFAULT_SYNC_SOCK && !was_explicit {
        let default_parent = Path::new("/run/jj-server");
        match fs::create_dir_all(default_parent) {
            Ok(()) => {
                let probe = default_parent.join(format!(".perm-probe-{}", std::process::id()));
                match fs::OpenOptions::new()
                    .write(true)
                    .create(true)
                    .truncate(true)
                    .open(&probe)
                {
                    Ok(_) => {
                        let _ = fs::remove_file(&probe);
                        return Ok(candidate_path);
                    }
                    Err(e)
                        if matches!(
                            e.kind(),
                            ErrorKind::PermissionDenied | ErrorKind::ReadOnlyFilesystem
                        ) =>
                    {
                        return Ok(abs_workspace_dir.join(".jj/sync.sock"));
                    }
                    Err(_) => return Ok(candidate_path),
                }
            }
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::PermissionDenied | ErrorKind::ReadOnlyFilesystem
                ) =>
            {
                return Ok(abs_workspace_dir.join(".jj/sync.sock"));
            }
            Err(e) => {
                return Err(e).with_context(|| format!("create {}", default_parent.display()));
            }
        }
    }

    if let Some(parent) = candidate_path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("create sync socket parent {}", parent.display()))?;
    }
    Ok(candidate_path)
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = fs::metadata(path) else {
        return false;
    };
    meta.is_file() && (meta.permissions().mode() & 0o111) != 0
}

fn find_sibling_or_path_bin(env_keys: &[&str], bin_name: &str) -> Option<PathBuf> {
    for env_key in env_keys {
        if let Ok(explicit) = env::var(env_key) {
            let trimmed = explicit.trim();
            if !trimmed.is_empty() {
                let p = PathBuf::from(trimmed);
                if p.is_file() {
                    return Some(p);
                }
            }
        }
    }

    if let Ok(exe) = env::current_exe() {
        if let Some(dir) = exe.parent() {
            let sibling = dir.join(bin_name);
            if is_executable_file(&sibling) {
                return Some(sibling);
            }
            if dir.file_name().and_then(|s| s.to_str()) == Some("deps") {
                if let Some(parent_dir) = dir.parent() {
                    let parent_sibling = parent_dir.join(bin_name);
                    if is_executable_file(&parent_sibling) {
                        return Some(parent_sibling);
                    }
                }
            }
        }
    }

    if let Some(path_os) = env::var_os("PATH") {
        for dir in env::split_paths(&path_os) {
            let candidate = dir.join(bin_name);
            if is_executable_file(&candidate) {
                return Some(candidate);
            }
        }
    }

    None
}

fn find_jj_sync_bin() -> Option<PathBuf> {
    find_sibling_or_path_bin(&["JJ_SYNC_BIN", "JJ_SERVER_SYNC_BIN"], "jj-sync")
}

fn find_jj_vfs_bin() -> Option<PathBuf> {
    find_sibling_or_path_bin(&["JJ_VFS_BIN", "JJ_SERVER_VFS_BIN"], "jj-vfs")
}

fn resolve_vfs_state_dir(explicit_vfs_sock: Option<&Path>) -> Result<PathBuf> {
    if let Ok(explicit) = env::var("JJ_SERVER_VFS_STATE_DIR") {
        let trimmed = explicit.trim();
        if !trimmed.is_empty() {
            let p = PathBuf::from(trimmed);
            fs::create_dir_all(&p)
                .with_context(|| format!("create VFS state dir {}", p.display()))?;
            return Ok(p);
        }
    }
    if let Some(sock) = explicit_vfs_sock {
        if let Some(parent) = sock.parent() {
            if !parent.as_os_str().is_empty() {
                let p = parent.join(format!("jj-vfs-state-{}", std::process::id()));
                fs::create_dir_all(&p)
                    .with_context(|| format!("create VFS state dir {}", p.display()))?;
                return Ok(p);
            }
        }
    }
    let dir = env::temp_dir().join(format!("jj-vfs-{}", std::process::id()));
    fs::create_dir_all(&dir).with_context(|| format!("create VFS state dir {}", dir.display()))?;
    Ok(dir)
}

async fn exec_init(cmd: InitArgs, cwd: &Path) -> Result<i32> {
    let server = non_empty_opt_or_env(cmd.server, "JJ_SERVER_URL")
        .context("missing --server (or JJ_SERVER_URL environment variable)")?;
    let project = non_empty_opt_or_env(cmd.project, "JJ_SERVER_PROJECT")
        .context("missing --project (or JJ_SERVER_PROJECT environment variable)")?;
    let repo = non_empty_opt_or_env(cmd.repo, "JJ_SERVER_REPO")
        .context("missing --repo (or JJ_SERVER_REPO environment variable)")?;
    let base = non_empty_opt_or_env(cmd.base, "JJ_SERVER_BASE").unwrap_or_default();
    let name = if cmd.name.trim().is_empty() {
        "default".to_string()
    } else {
        cmd.name.trim().to_string()
    };

    let target_dir = if cmd.dir.is_absolute() {
        cmd.dir
    } else {
        cwd.join(&cmd.dir)
    };
    fs::create_dir_all(&target_dir)
        .with_context(|| format!("create workspace directory {}", target_dir.display()))?;
    let abs_dir = fs::canonicalize(&target_dir).unwrap_or(target_dir);

    let open_resp = crate::rpc::open_workspace(
        &server,
        OpenWorkspaceRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            name,
            base_commit_id: base,
        },
    )
    .await
    .map_err(|s| format_status("OpenWorkspace", s))?;

    if cmd.mount {
        let explicit_vfs_sock =
            non_empty_opt_or_env(cmd.vfs_sock, "JJ_SERVER_VFS_SOCKET").map(|raw| {
                let p = PathBuf::from(raw);
                if p.is_absolute() {
                    p
                } else {
                    cwd.join(p)
                }
            });
        let state_dir = resolve_vfs_state_dir(explicit_vfs_sock.as_deref())?;
        let upper_dir = state_dir.join("upper");
        fs::create_dir_all(&upper_dir)
            .with_context(|| format!("create VFS upper dir {}", upper_dir.display()))?;
        let control_socket = explicit_vfs_sock.unwrap_or_else(|| state_dir.join("vfs.sock"));
        if let Some(parent) = control_socket.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("create VFS socket parent {}", parent.display()))?;
        }
        let ready_file = state_dir.join("ready.json");
        let _ = fs::remove_file(&ready_file);
        let log_file_path = state_dir.join("vfs.log");

        let cache_socket = non_empty_opt_or_env(cmd.cache_socket, "JJ_SERVER_CACHE_SOCKET");
        let cache_size_bytes = cmd.cache_size_bytes.or_else(|| {
            env::var("JJ_SERVER_CACHE_SIZE_BYTES")
                .ok()
                .and_then(|s| s.trim().parse::<u64>().ok())
        });
        let ignore_patterns =
            non_empty_opt_or_env(cmd.ignore_patterns, "JJ_SERVER_IGNORE_PATTERNS");
        let no_userns = cmd.no_userns
            || env::var("JJ_SERVER_VFS_NO_USERNS")
                .map(|v| matches!(v.trim(), "1" | "true" | "TRUE"))
                .unwrap_or(false);

        let meta = WorkspaceMeta {
            server_url: server.clone(),
            project_id: project.clone(),
            repo_id: repo.clone(),
            workspace_id: open_resp.workspace_id.clone(),
            workspace_dir: abs_dir.to_string_lossy().into_owned(),
            sync_sock: String::new(),
            mount_control_socket: Some(control_socket.to_string_lossy().into_owned()),
            wc_commit_id: open_resp.wc_commit_id.clone(),
            wc_change_id: open_resp.wc_change_id.clone(),
            operation_id: open_resp.operation_id.clone(),
            tree_id: open_resp.tree_id.clone(),
        };
        // Persist in upper_dir (visible inside the FUSE mountpoint) and on abs_dir for pre-mount
        // discovery.
        meta.save(&upper_dir)?;
        meta.save(&abs_dir)?;

        if !cmd.no_sync {
            let vfs_bin = find_jj_vfs_bin().ok_or_else(|| {
                anyhow::anyhow!(
                    "jj-vfs binary not found (set JJ_VFS_BIN / JJ_SERVER_VFS_BIN, place beside jj, add to PATH, or pass --no-sync)"
                )
            })?;

            let log_file = fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&log_file_path)
                .with_context(|| format!("open {}", log_file_path.display()))?;

            let mut vfs_cmd = Command::new(&vfs_bin);
            vfs_cmd
                .arg("mount")
                .arg("--mountpoint")
                .arg(&abs_dir)
                .arg("--server")
                .arg(&server)
                .arg("--project")
                .arg(&project)
                .arg("--repo")
                .arg(&repo)
                .arg("--workspace-id")
                .arg(&open_resp.workspace_id)
                .arg("--state-dir")
                .arg(&state_dir)
                .arg("--upper-dir")
                .arg(&upper_dir)
                .arg("--control-socket")
                .arg(&control_socket)
                .arg("--ready-file")
                .arg(&ready_file);
            if !open_resp.tree_id.is_empty() {
                vfs_cmd.arg("--base-tree").arg(&open_resp.tree_id);
            }
            if !open_resp.wc_commit_id.is_empty() {
                vfs_cmd.arg("--base-commit").arg(&open_resp.wc_commit_id);
            }
            if let Some(ref cs) = cache_socket {
                vfs_cmd.arg("--cache-socket").arg(cs);
            }
            if let Some(sz) = cache_size_bytes {
                vfs_cmd.arg("--cache-size-bytes").arg(sz.to_string());
            }
            if let Some(ref pats) = ignore_patterns {
                vfs_cmd.arg("--ignore-patterns").arg(pats);
            }
            if no_userns {
                vfs_cmd.arg("--no-userns");
            }

            let mut child = vfs_cmd
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::from(log_file))
                .spawn()
                .with_context(|| format!("spawn {}", vfs_bin.display()))?;

            let deadline = Instant::now() + Duration::from_secs(10);
            let mut ready = false;
            while Instant::now() < deadline {
                if ready_file.is_file() {
                    if let Ok(raw) = fs::read(&ready_file) {
                        if let Ok(doc) = serde_json::from_slice::<serde_json::Value>(&raw) {
                            if let Some(sock_str) =
                                doc.get("control_socket").and_then(|v| v.as_str())
                            {
                                if !sock_str.trim().is_empty()
                                    && meta.mount_control_socket.as_deref() != Some(sock_str)
                                {
                                    let mut updated = meta.clone();
                                    updated.mount_control_socket = Some(sock_str.to_string());
                                    let _ = updated.save(&upper_dir);
                                    let _ = updated.save(&abs_dir);
                                }
                            }
                            ready = true;
                            break;
                        }
                    }
                }
                if let Ok(Some(exit_status)) = child.try_wait() {
                    if exit_status.success() && ready_file.is_file() {
                        ready = true;
                        break;
                    }
                    let log_text = fs::read_to_string(&log_file_path).unwrap_or_default();
                    bail!(
                        "jj-vfs mount ({}) exited prematurely with {exit_status} before ready file {} appeared{}",
                        vfs_bin.display(),
                        ready_file.display(),
                        if log_text.trim().is_empty() {
                            String::new()
                        } else {
                            format!(": {}", log_text.trim())
                        }
                    );
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }

            if !ready {
                let _ = child.kill();
                let _ = child.wait();
                let log_text = fs::read_to_string(&log_file_path).unwrap_or_default();
                bail!(
                    "timed out after 10s waiting for jj-vfs ready file {}{}",
                    ready_file.display(),
                    if log_text.trim().is_empty() {
                        String::new()
                    } else {
                        format!(": {}", log_text.trim())
                    }
                );
            }
        }

        return Ok(0);
    }

    let checkout_resp = crate::rpc::checkout(
        &server,
        CheckoutRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            from_tree_id: String::new(),
            to_commit_id: open_resp.wc_commit_id.clone(),
        },
    )
    .await
    .map_err(|s| format_status("Checkout", s))?;

    apply_changes_to_dir(&abs_dir, &checkout_resp.changes)
        .with_context(|| format!("materialize initial tree into {}", abs_dir.display()))?;

    let sync_sock = resolve_sync_socket_path(cmd.sync_sock, cwd, &abs_dir)?;

    let tree_id = if !checkout_resp.tree_id.is_empty() {
        checkout_resp.tree_id
    } else if !open_resp.tree_id.is_empty() {
        open_resp.tree_id
    } else {
        hash_workspace_git_tree_sha1(&abs_dir, true)?
    };

    let meta = WorkspaceMeta {
        server_url: server.clone(),
        project_id: project,
        repo_id: repo,
        workspace_id: open_resp.workspace_id.clone(),
        workspace_dir: abs_dir.to_string_lossy().into_owned(),
        sync_sock: sync_sock.to_string_lossy().into_owned(),
        mount_control_socket: None,
        wc_commit_id: open_resp.wc_commit_id,
        wc_change_id: open_resp.wc_change_id,
        operation_id: open_resp.operation_id,
        tree_id,
    };
    meta.save(&abs_dir)?;

    if !cmd.no_sync {
        let allow_missing = env::var("JJ_SERVER_ALLOW_MISSING_SYNC")
            .map(|v| v.trim() == "1")
            .unwrap_or(false);

        match find_jj_sync_bin() {
            None if allow_missing => {}
            None => {
                bail!(
                    "jj-sync binary not found (set JJ_SYNC_BIN or JJ_SERVER_SYNC_BIN, place beside jj, add to PATH, or pass --no-sync)"
                );
            }
            Some(sync_bin) => {
                // Gracefully stop any preexisting daemon bound to the same socket before spawning.
                if sync_sock.exists() {
                    let _ = send_sync_request(&sync_sock, &SyncRequest::Shutdown).await;
                }
                if let Some(parent) = sync_sock.parent() {
                    fs::create_dir_all(parent)
                        .with_context(|| format!("create {}", parent.display()))?;
                }

                let mut child = Command::new(&sync_bin)
                    .arg("--workspace-dir")
                    .arg(&abs_dir)
                    .arg("--server")
                    .arg(&server)
                    .arg("--workspace-id")
                    .arg(&open_resp.workspace_id)
                    .arg("--socket")
                    .arg(&sync_sock)
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .spawn()
                    .with_context(|| format!("spawn {}", sync_bin.display()))?;

                let deadline = Instant::now() + Duration::from_secs(3);
                let mut ready = false;
                while Instant::now() < deadline {
                    if let Ok(resp) = send_sync_request(&sync_sock, &SyncRequest::Ping).await {
                        if resp.ok {
                            ready = true;
                            break;
                        }
                    }
                    if let Ok(Some(exit_status)) = child.try_wait() {
                        if allow_missing {
                            return Ok(0);
                        }
                        bail!(
                            "jj-sync ({}) exited prematurely with {exit_status} before socket {} became ready",
                            sync_bin.display(),
                            sync_sock.display()
                        );
                    }
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }

                if !ready {
                    let _ = child.kill();
                    let _ = child.wait();
                    bail!(
                        "timed out after 3s waiting for jj-sync Ping on {}",
                        sync_sock.display()
                    );
                }
            }
        }
    }

    Ok(0)
}

async fn exec_unmount(cmd: UnmountArgs, cwd: &Path) -> Result<i32> {
    let target_dir = match cmd.dir {
        Some(p) if p.is_absolute() => p,
        Some(p) => cwd.join(p),
        None => cwd.to_path_buf(),
    };

    let sock = if let Some(explicit) = cmd.socket {
        if explicit.is_absolute() {
            explicit
        } else {
            cwd.join(explicit)
        }
    } else if let Some(env_sock) = non_empty_opt_or_env(None, "JJ_SERVER_VFS_SOCKET") {
        PathBuf::from(env_sock)
    } else {
        let (_, meta) = WorkspaceMeta::discover(&target_dir)?;
        meta.effective_mount_control_socket().ok_or_else(|| {
            anyhow::anyhow!(
                "workspace at {} is not mounted with jj-vfs (no mount_control_socket in .jj/jj-server.json and JJ_SERVER_VFS_SOCKET is unset)",
                target_dir.display()
            )
        })?
    };

    let applied_seq =
        vfs_unmount(&sock, !cmd.no_flush, cmd.timeout_secs.saturating_mul(1000)).await?;
    println!(
        "{}",
        serde_json::json!({
            "unmounted": true,
            "control_socket": sock.to_string_lossy(),
            "applied_seq": applied_seq,
        })
    );
    Ok(0)
}

fn target_status_label(status: TargetStatus) -> &'static str {
    match status {
        TargetStatus::Unspecified => "UNSPECIFIED",
        TargetStatus::Passed => "PASSED",
        TargetStatus::Failed => "FAILED",
        TargetStatus::Flaky => "FLAKY",
        TargetStatus::Timeout => "TIMEOUT",
        TargetStatus::BuildError => "BUILD_ERROR",
    }
}

async fn exec_test(cmd: TestArgs, cwd: &Path) -> Result<i32> {
    let (workspace_root, mut meta) = WorkspaceMeta::discover(cwd)?;
    let sync_sock = meta.effective_sync_sock();
    let min_seq = if let Some(vfs_sock) = meta.effective_mount_control_socket() {
        vfs_flush_if_running(&vfs_sock).await?.unwrap_or(0)
    } else {
        flush_if_running(&sync_sock).await?.unwrap_or(0)
    };

    let server_url = meta.effective_server_url();
    let resolve_resp = crate::rpc::query(
        &server_url,
        QueryRequest {
            workspace_id: meta.workspace_id.clone(),
            min_seq,
            command: "log".to_string(),
            args: vec![
                "-r".to_string(),
                cmd.revision.clone(),
                "--no-graph".to_string(),
                "-T".to_string(),
                "commit_id".to_string(),
            ],
            max_bytes: 4096,
        },
    )
    .await
    .map_err(|s| format_status("Query(log)", s))?;

    if workspace_root.join(METADATA_REL_PATH).is_file() {
        let mut changed = false;
        if !resolve_resp.wc_commit_id.is_empty() && meta.wc_commit_id != resolve_resp.wc_commit_id {
            meta.wc_commit_id = resolve_resp.wc_commit_id.clone();
            changed = true;
        }
        if !resolve_resp.operation_id.is_empty() && meta.operation_id != resolve_resp.operation_id {
            meta.operation_id = resolve_resp.operation_id.clone();
            changed = true;
        }
        if changed {
            let _ = meta.save(&workspace_root);
        }
    }

    let commit_id = resolve_resp
        .resolved_commit_ids
        .first()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| {
            resolve_resp
                .output
                .lines()
                .map(str::trim)
                .find(|s| !s.is_empty())
                .map(ToOwned::to_owned)
        })
        .with_context(|| format!("failed to resolve revision {:?}", cmd.revision))?;

    let build_url = non_empty_opt_or_env(cmd.build_server, "JJ_SERVER_BUILD")
        .unwrap_or_else(|| server_url.clone());

    let test_resp = crate::rpc::test_targets(
        &build_url,
        TestRequest {
            project_id: meta.project_id.clone(),
            commit_id: commit_id.clone(),
            targets: cmd.targets,
            warm_tag: cmd.warm_tag,
        },
    )
    .await
    .map_err(|s| format_status("Builds.Test", s))?;

    let raw_stats = test_resp.stats.unwrap_or_default();
    let json_out = ServerTestJsonOutput {
        passed: test_resp.passed,
        commit: commit_id,
        invocation_id: test_resp.invocation_id,
        portal_url: test_resp.portal_url,
        duration_ms: test_resp.duration_ms,
        warm_tag_used: test_resp.warm_tag_used,
        stats: ServerTestStatsJson {
            total_actions: raw_stats.total_actions,
            remote_cache_hits: raw_stats.remote_cache_hits,
            remote_executions: raw_stats.remote_executions,
            local_executions: raw_stats.local_executions,
            server_pid: raw_stats.server_pid,
            packages_loaded: raw_stats.packages_loaded,
        },
        target_results: test_resp
            .target_results
            .into_iter()
            .map(|tr| {
                let st = tr.status();
                ServerTargetResultJson {
                    target: tr.target,
                    status: target_status_label(st).to_string(),
                    passed: tr.passed,
                    duration_ms: tr.duration_ms,
                    log_excerpt: tr.log_excerpt,
                }
            })
            .collect(),
    };

    let line = serde_json::to_string(&json_out).context("serialize jj server test JSON")?;
    println!("{line}");

    Ok(if test_resp.passed { 0 } else { 1 })
}

async fn exec_materialize(cmd: MaterializeArgs, cwd: &Path) -> Result<i32> {
    let (workspace_root, mut meta) = WorkspaceMeta::discover(cwd)?;
    let from_tree_id = if !meta.tree_id.trim().is_empty() {
        meta.tree_id.trim().to_string()
    } else {
        hash_workspace_git_tree_sha1(&workspace_root, true)?
    };

    let server_url = meta.effective_server_url();
    let checkout_resp = crate::rpc::checkout(
        &server_url,
        CheckoutRequest {
            project_id: meta.project_id.clone(),
            repo_id: meta.repo_id.clone(),
            from_tree_id,
            to_commit_id: cmd.commit.trim().to_string(),
        },
    )
    .await
    .map_err(|s| format_status("Checkout", s))?;

    let sync_sock = meta.effective_sync_sock();
    apply_via_sync_or_direct(&sync_sock, &workspace_root, &checkout_resp.changes)
        .await
        .with_context(|| {
            format!(
                "apply materialized changes into {}",
                workspace_root.display()
            )
        })?;

    meta.tree_id = checkout_resp.tree_id;
    if workspace_root.join(METADATA_REL_PATH).is_file() {
        meta.save(&workspace_root)?;
    }

    Ok(0)
}

async fn exec_record_provenance(cmd: RecordProvenanceArgs) -> Result<i32> {
    let meta_url = non_empty_opt_or_env(cmd.meta, "JJ_SERVER_META")
        .or_else(|| non_empty_opt_or_env(None, "JJ_SERVER_URL"))
        .context("missing --meta (or JJ_SERVER_META environment variable)")?;
    let project = non_empty_opt_or_env(cmd.project, "JJ_SERVER_PROJECT")
        .context("missing --project (or JJ_SERVER_PROJECT environment variable)")?;
    let repo = non_empty_opt_or_env(cmd.repo, "JJ_SERVER_REPO").unwrap_or_default();

    let commit_id = cmd.commit.trim().to_string();
    let task_id = cmd.task.trim().to_string();
    if commit_id.is_empty() || task_id.is_empty() {
        bail!("--commit and --task must be non-empty");
    }

    let actor_sub = non_empty_opt_or_env(cmd.actor_sub, "JJ_SERVER_ACTOR_SUB").unwrap_or_default();
    let actor_uid = non_empty_opt_or_env(cmd.actor_uid, "JJ_SERVER_ACTOR_UID").unwrap_or_default();

    let commit_uri = format!("projects/{project}/commits/{commit_id}");
    let task_uri = format!("tasks/{task_id}");

    crate::rpc::record_entity_context(
        &meta_url,
        RecordEntityContextRequest {
            context: Some(EntityContext {
                entity_uri: commit_uri.clone(),
                context_id: String::new(),
                context_type: ContextType::AgentPrompt as i32,
                json: cmd.prompt_json,
                payload: Vec::new(),
                payload_key: String::new(),
                fingerprint: cmd.prompt_sha256.trim().to_string(),
                project_id: project.clone(),
                repo_id: repo.clone(),
                actor_sub: actor_sub.clone(),
                actor_uid: actor_uid.clone(),
                created_at_unix_ms: 0,
            }),
            entity_kind: EntityKind::Commit as i32,
            retention_days: 0,
        },
    )
    .await
    .map_err(|s| format_status("RecordEntityContext(AGENT.PROMPT)", s))?;

    crate::rpc::record_entity_context(
        &meta_url,
        RecordEntityContextRequest {
            context: Some(EntityContext {
                entity_uri: commit_uri.clone(),
                context_id: String::new(),
                context_type: ContextType::AgentTrajectory as i32,
                json: cmd.trajectory_json,
                payload: Vec::new(),
                payload_key: String::new(),
                fingerprint: String::new(),
                project_id: project.clone(),
                repo_id: repo,
                actor_sub,
                actor_uid: actor_uid.clone(),
                created_at_unix_ms: 0,
            }),
            entity_kind: EntityKind::Commit as i32,
            retention_days: 0,
        },
    )
    .await
    .map_err(|s| format_status("RecordEntityContext(AGENT.TRAJECTORY)", s))?;

    crate::rpc::create_association(
        &meta_url,
        CreateAssociationRequest {
            association: Some(EntityAssociation {
                source_uri: commit_uri,
                target_uri: task_uri.clone(),
                association_type: AssociationType::AuthoredBy as i32,
                created_at_unix_ms: 0,
            }),
            source_kind: EntityKind::Commit as i32,
            target_kind: EntityKind::Task as i32,
            project_id: project.clone(),
        },
    )
    .await
    .map_err(|s| format_status("CreateAssociation(AUTHORED_BY)", s))?;

    if !actor_uid.is_empty() {
        let actor_uri = format!("actors/{actor_uid}");
        crate::rpc::create_association(
            &meta_url,
            CreateAssociationRequest {
                association: Some(EntityAssociation {
                    source_uri: task_uri,
                    target_uri: actor_uri,
                    association_type: AssociationType::ExecutedBy as i32,
                    created_at_unix_ms: 0,
                }),
                source_kind: EntityKind::Task as i32,
                target_kind: EntityKind::Actor as i32,
                project_id: project,
            },
        )
        .await
        .map_err(|s| format_status("CreateAssociation(EXECUTED_BY)", s))?;
    }

    Ok(0)
}

async fn exec_get_provenance(cmd: GetProvenanceArgs) -> Result<i32> {
    let meta_url = non_empty_opt_or_env(cmd.meta, "JJ_SERVER_META")
        .or_else(|| non_empty_opt_or_env(None, "JJ_SERVER_URL"))
        .context("missing --meta (or JJ_SERVER_META environment variable)")?;
    let project = non_empty_opt_or_env(cmd.project, "JJ_SERVER_PROJECT")
        .context("missing --project (or JJ_SERVER_PROJECT environment variable)")?;
    let commit_id = cmd.commit.trim().to_string();

    let svc = crate::rpc::authed_channel(&meta_url).await?;
    let req = GetCommitProvenanceRequest {
        project_id: project,
        commit_id,
        include_payloads: cmd.include_payloads,
    };
    let resp = crate::rpc::retry_unavailable(|| {
        let mut client = ProvenanceClient::new(svc.clone());
        let r = req.clone();
        async move { Ok(client.get_commit_provenance(r).await?.into_inner()) }
    })
    .await
    .map_err(|s| format_status("GetCommitProvenance", s))?;

    let out = ProvenanceGraphJson {
        entity_uri: resp.entity_uri,
        entities: resp
            .entities
            .into_iter()
            .map(|e| ProvenanceEntityJson {
                entity_uri: e.entity_uri,
                kind: e.kind,
                project_id: e.project_id,
                retention_days: e.retention_days,
            })
            .collect(),
        contexts: resp
            .contexts
            .into_iter()
            .map(|c| ProvenanceContextJson {
                entity_uri: c.entity_uri,
                context_id: c.context_id,
                context_type: c.context_type,
                json: c.json,
                fingerprint: c.fingerprint,
                project_id: c.project_id,
                repo_id: c.repo_id,
                actor_sub: c.actor_sub,
                actor_uid: c.actor_uid,
            })
            .collect(),
        associations: resp
            .associations
            .into_iter()
            .map(|a| ProvenanceAssociationJson {
                source_uri: a.source_uri,
                target_uri: a.target_uri,
                association_type: a.association_type,
            })
            .collect(),
    };

    println!("{}", serde_json::to_string(&out)?);
    Ok(0)
}
