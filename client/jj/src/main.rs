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

//! Standalone `jj` CLI wrapping upstream `jj-cli` + `jj-lib` with custom `jjserver`
//! `Backend`, `OpStore`, and lock-free `OpHeadsStore` factories.

#![allow(clippy::result_large_err)]

use std::io::Write as _;
use std::path::PathBuf;

use clap::{Args, Subcommand};
use jjserver_proto::jjserver::build::v1::{TargetStatus, TestRequest};
use jj::backend::JjServerBackend;
use jj::config::{
    find_jj_lite_workspace_marker, non_empty_env, reject_jj_lite_workspace_marker, run_on_tokio,
    JjServerRpcClients, JjRepoConfig, ObjectHashFormat, WORKSPACE_ISOLATION_HINT,
};
use jj::op_heads_store::{JjServerOpHeadsStore, ReconcileAttempt};
use jj::{create_store_factories, create_working_copy_factories, init_jj_workspace_with_vfs};
use jj_cli::cli_util::{BoxedAsyncCliDispatch, CliRunner, CommandHelper};
use jj_cli::command_error::{user_error, CommandError};
use jj_cli::ui::Ui;
use jj_lib::object_id::{ObjectId as _, PrefixResolution};
use jj_lib::ref_name::{RefName, WorkspaceName, WorkspaceNameBuf};
use jj_lib::repo::Repo as _;
use serde::Serialize;

#[derive(Args, Clone, Debug)]
struct InitArgs {
    /// jj-server gRPC endpoint (e.g. `http://jj-server:50051`).
    #[arg(long, visible_alias = "server", env = "JJ_SERVER_URL")]
    endpoint: String,

    /// jj-server project identifier.
    #[arg(long, env = "JJ_SERVER_PROJECT")]
    project: String,

    /// jj-server repository identifier.
    #[arg(long, env = "JJ_SERVER_REPO")]
    repo: String,

    /// Optional base commit hex ID (or unique prefix) to check out `@` onto.
    #[arg(long, env = "JJ_SERVER_BASE")]
    base: Option<String>,

    /// Optional additional commit hex ID(s) (or unique prefixes) to index as heads during init
    /// without checking them out (repeatable, e.g. for multi-parent `jj new <p1> <p2>`).
    #[arg(long = "extra-head", value_name = "COMMIT", value_delimiter = ',')]
    extra_heads: Vec<String>,

    /// Local Jujutsu workspace name (defaults to `default`).
    #[arg(long, default_value = "default")]
    workspace: String,

    /// Optional Git object hash format (`sha1` or `sha256`); server format overrides when
    /// `EnsureRepository` succeeds.
    #[arg(long, default_value = "sha1")]
    format: String,

    /// Optional per-node `jj-cache` Unix socket for immutable blob and tree reads.
    #[arg(long, env = "JJ_SERVER_CACHE_SOCKET")]
    cache_socket: Option<String>,

    /// Optional `jj-vfs` Unix control socket for lazy FUSE working copy (`jjserver-vfs`).
    #[arg(long = "vfs-socket", env = "JJ_SERVER_VFS_SOCKET")]
    vfs_socket: Option<PathBuf>,

    /// Optional path to a bearer token file (e.g. rotated K8s projected ServiceAccount JWT).
    #[arg(long, env = "JJ_SERVER_TOKEN_FILE")]
    token_file: Option<String>,

    /// Optional PEM CA certificate bundle for `https://` gRPC endpoints.
    #[arg(long, env = "JJ_SERVER_CA_CERT")]
    ca_cert: Option<String>,

    /// Skip calling `StoreExt::EnsureRepository` (for pre-registered repositories).
    #[arg(long, default_value_t = false)]
    skip_ensure_repo: bool,

    /// Reject `jj-lite` `--mount` flag explicitly instead of silently ignoring it.
    #[arg(long, hide = true, default_value_t = false)]
    mount: bool,

    /// Destination workspace directory (defaults to current working directory).
    directory: Option<PathBuf>,
}

#[derive(Args, Clone, Debug)]
struct TestArgs {
    /// Optional gRPC endpoint URL for bazel-build (falls back to JJ_SERVER_BUILD, then repo
    /// endpoint).
    #[arg(long = "build-server")]
    build_server: Option<String>,

    /// Optional warm snapshot tag override.
    #[arg(long = "warm-tag", default_value = "")]
    warm_tag: String,

    /// Revision expression or commit hex ID to test (e.g. `@-`, `@`, bookmark, or commit SHA).
    #[arg(value_name = "REVISION")]
    revision: String,

    /// Bazel test target patterns (e.g. `//shop/currency:currency_test`).
    #[arg(value_name = "TARGETS", required = true, num_args = 1..)]
    targets: Vec<String>,
}

#[derive(Subcommand, Clone, Debug)]
enum ServerSubcommand {
    /// Initialize a jj-server workspace (`.jj/repo/store/type = jjserver`, `JJ_SERVER_CLIENT_MODE=jj`).
    Init(InitArgs),

    /// Explicitly invoke server-side CAS `StoreExt::ReconcileOpHeads` on the current repo.
    Reconcile,

    /// Execute commit-addressed remote Bazel tests via bazel-build.
    Test(TestArgs),
}

#[derive(Subcommand, Clone, Debug)]
enum CustomCommand {
    /// Initialize a jj-server workspace (`.jj/repo/store/type = jjserver`).
    Init(InitArgs),

    /// jj-server management helpers (`init`, `reconcile`, `test`).
    Server {
        #[command(subcommand)]
        command: ServerSubcommand,
    },
}

#[derive(Debug, Serialize)]
struct CloudTestJsonOutput {
    passed: bool,
    commit: String,
    invocation_id: String,
    portal_url: String,
    duration_ms: i64,
    warm_tag_used: String,
    stats: CloudTestStatsJson,
    target_results: Vec<CloudTargetResultJson>,
}

#[derive(Debug, Serialize)]
struct CloudTestStatsJson {
    total_actions: i64,
    remote_cache_hits: i64,
    remote_executions: i64,
    local_executions: i64,
    server_pid: i64,
    packages_loaded: i64,
}

#[derive(Debug, Serialize)]
struct CloudTargetResultJson {
    target: String,
    status: String,
    passed: bool,
    duration_ms: i64,
    log_excerpt: String,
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

async fn guard_jj_lite_workspace_hook(
    ui: &mut Ui,
    command_helper: &CommandHelper,
    next: BoxedAsyncCliDispatch<'_>,
) -> Result<(), CommandError> {
    // Allow `init` / `server init` to target a different fresh directory;
    // `run_init` runs `reject_jj_lite_workspace_marker` on the resolved destination path directly.
    let is_init_cmd = match command_helper.matches().subcommand() {
        Some(("init", _)) => true,
        Some(("server", sub)) => matches!(sub.subcommand_name(), Some("init")),
        _ => false,
    };
    if !is_init_cmd {
        let target_dir = match &command_helper.global_args().repository {
            Some(rel) => command_helper.cwd().join(rel),
            None => command_helper.cwd().to_path_buf(),
        };
        if let Some(jj_lite_root) = find_jj_lite_workspace_marker(&target_dir) {
            return Err(user_error(format!(
                "Workspace at {} is managed by jj-lite (.jj/jj-server.json / server cc_wc_state) \
                 and cannot be opened with jj client.",
                jj_lite_root.display()
            ))
            .hinted(WORKSPACE_ISOLATION_HINT));
        }
    }
    next.call(ui, command_helper).await
}

fn resolve_init_vfs_socket(
    vfs_socket: Option<PathBuf>,
    explicit_cli_flag: bool,
    mount_mode: Option<&str>,
) -> Option<PathBuf> {
    let mount_mode_direct = mount_mode.is_some_and(|m| m.trim().eq_ignore_ascii_case("direct"));
    vfs_socket.filter(|p| {
        !p.as_os_str().is_empty() && (explicit_cli_flag || !mount_mode_direct)
    })
}

async fn run_init(
    ui: &mut Ui,
    command_helper: &CommandHelper,
    args: InitArgs,
) -> Result<(), CommandError> {
    if args.mount {
        return Err(user_error(
            "`--mount` is a jj-lite flag; `jj` uses `--vfs-socket` with a `jj-vfs \
             --jj-client` FUSE mount.",
        )
        .hinted(
            "Mount with `jj-vfs run --jj-client ...` and pass `--vfs-socket \"$JJ_SERVER_VFS_SOCKET\"` \
             (or use `demo-init` with JJ_SERVER_CLIENT_MODE=jj and JJ_SERVER_MOUNT_MODE=fuse).",
        ));
    }

    let wc_path = match args.directory {
        Some(dir) if dir.is_absolute() => dir,
        Some(dir) => command_helper.cwd().join(dir),
        None => command_helper.cwd().to_path_buf(),
    };

    if let Err(err) = reject_jj_lite_workspace_marker(&wc_path) {
        return Err(user_error(err.to_string()).hinted(WORKSPACE_ISOLATION_HINT));
    }

    let object_format =
        ObjectHashFormat::parse_str(&args.format).map_err(|e| user_error(e.to_string()))?;

    let workspace_name = if args.workspace.trim().is_empty() {
        WorkspaceName::DEFAULT.to_owned()
    } else {
        WorkspaceNameBuf::from(args.workspace.trim().to_string())
    };

    let cfg = JjRepoConfig {
        endpoint: args.endpoint,
        project_id: args.project,
        repo_id: args.repo,
        object_format,
        cache_socket: args.cache_socket,
        token_file: args.token_file,
        ca_cert: args.ca_cert,
    };

    let vfs_socket_explicit = std::env::args_os().any(|arg| {
        let s = arg.to_string_lossy();
        s == "--vfs-socket" || s.starts_with("--vfs-socket=")
    });
    let mount_mode = non_empty_env("JJ_SERVER_MOUNT_MODE");
    let effective_vfs_socket =
        resolve_init_vfs_socket(args.vfs_socket, vfs_socket_explicit, mount_mode.as_deref());

    let (settings, _) = command_helper.settings_for_new_workspace(ui, &wc_path)?;
    let (workspace, repo) = init_jj_workspace_with_vfs(
        &settings,
        &wc_path,
        cfg.clone(),
        workspace_name,
        args.base.as_deref(),
        args.skip_ensure_repo,
        effective_vfs_socket.as_deref(),
        &args.extra_heads,
    )
    .await
    .map_err(|e| user_error(format!("{e:#}")))?;

    writeln!(
        ui.status(),
        "Initialized jj-server repo in \"{}\" (project={}, repo={}, wc={}, op={})",
        workspace.workspace_root().display(),
        cfg.project_id,
        cfg.repo_id,
        workspace.working_copy().name(),
        repo.op_id().hex()
    )?;
    Ok(())
}

async fn run_reconcile(ui: &mut Ui, command_helper: &CommandHelper) -> Result<(), CommandError> {
    let loader = command_helper.workspace_loader()?;
    let store_path = loader.repo_path().join("store");
    let cfg = JjRepoConfig::load_for_store_dir(&store_path)
        .map_err(|e| user_error(format!("{e:#}")).hinted(WORKSPACE_ISOLATION_HINT))?;
    let op_heads =
        JjServerOpHeadsStore::from_config(&cfg).map_err(|e| user_error(format!("{e:#}")))?;
    match op_heads.try_server_reconcile().await {
        Ok(ReconcileAttempt::ServerReconciled { op_head_id, reconciled, merged_head_count }) => {
            writeln!(
                ui.status(),
                "op_head={} reconciled={} merged_head_count={}",
                op_head_id.hex(),
                reconciled,
                merged_head_count
            )?;
            Ok(())
        }
        Ok(ReconcileAttempt::FallbackToLocal { code, message }) => {
            writeln!(
                ui.warning_default(),
                "Server reconciliation requested local fallback ({code:?}: {message}); loading \
                 repo at head to reconcile locally..."
            )?;
            let workspace_command = command_helper.workspace_helper_no_snapshot(ui).await?;
            writeln!(
                ui.status(),
                "op_head={} reconciled=true (local fallback)",
                workspace_command.repo().op_id().hex()
            )?;
            Ok(())
        }
        Err(status) => Err(user_error(format!("ReconcileOpHeads failed: {status}"))),
    }
}

async fn run_test(
    ui: &mut Ui,
    command_helper: &CommandHelper,
    args: TestArgs,
) -> Result<(), CommandError> {
    let loader = command_helper.workspace_loader()?;
    let store_path = loader.repo_path().join("store");
    let cfg = JjRepoConfig::load_for_store_dir(&store_path)
        .map_err(|e| user_error(format!("{e:#}")).hinted(WORKSPACE_ISOLATION_HINT))?;

    let rev = args.revision.trim();
    if rev.is_empty() {
        return Err(user_error("revision must not be empty"));
    }

    let expected_hex_len = cfg.object_format.id_len() * 2;
    let commit_id = if rev.len() == expected_hex_len && hex::decode(rev).is_ok() {
        rev.to_ascii_lowercase()
    } else {
        let workspace_command = command_helper.workspace_helper_no_snapshot(ui).await?;
        let repo = workspace_command.repo();
        let ws_name = workspace_command.workspace_name();
        if rev == "@" || rev == "@-" {
            let wc_id = repo
                .view()
                .get_wc_commit_id(ws_name)
                .ok_or_else(|| user_error("current workspace has no working-copy commit"))?;
            if rev == "@" {
                wc_id.hex()
            } else {
                let wc_commit = repo
                    .store()
                    .get_commit_async(wc_id)
                    .await
                    .map_err(|e| user_error(format!("read working-copy commit: {e}")))?;
                let parent_id = wc_commit
                    .parent_ids()
                    .first()
                    .ok_or_else(|| user_error("working-copy commit has no parent"))?;
                parent_id.hex()
            }
        } else if let Some(bm_id) = repo.view().get_local_bookmark(RefName::new(rev)).as_normal() {
            bm_id.hex()
        } else {
            let backend =
                JjServerBackend::from_config(&cfg).map_err(|e| user_error(format!("{e:#}")))?;
            match backend
                .resolve_commit_prefix(rev)
                .await
                .map_err(|e| user_error(format!("resolve revision {rev:?}: {e:#}")))?
            {
                PrefixResolution::SingleMatch(id) => id.hex(),
                PrefixResolution::AmbiguousMatch => {
                    return Err(user_error(format!("revision prefix {rev:?} is ambiguous")));
                }
                PrefixResolution::NoMatch => {
                    return Err(user_error(format!(
                        "revision {rev:?} not found in project {:?}",
                        cfg.project_id
                    )));
                }
            }
        }
    };

    let build_url = args
        .build_server
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .or_else(|| non_empty_env("JJ_SERVER_BUILD"))
        .unwrap_or_else(|| cfg.effective_endpoint());

    let builds_rpc = JjServerRpcClients::from_endpoint(&build_url, &cfg)
        .map_err(|e| user_error(format!("{e:#}")))?;
    let req = TestRequest {
        project_id: cfg.project_id.clone(),
        commit_id: commit_id.clone(),
        targets: args.targets,
        warm_tag: args.warm_tag,
    };
    let test_resp = run_on_tokio(async move {
        builds_rpc
            .retry_transient(|| {
                let mut cli = builds_rpc.builds();
                let r = req.clone();
                async move { cli.test(r).await.map(|resp| resp.into_inner()) }
            })
            .await
    })
    .await
    .map_err(|status| {
        user_error(format!("gRPC Builds.Test failed ({:?}): {}", status.code(), status.message()))
    })?;

    let raw_stats = test_resp.stats.unwrap_or_default();
    let json_out = CloudTestJsonOutput {
        passed: test_resp.passed,
        commit: commit_id,
        invocation_id: test_resp.invocation_id,
        portal_url: test_resp.portal_url,
        duration_ms: test_resp.duration_ms,
        warm_tag_used: test_resp.warm_tag_used,
        stats: CloudTestStatsJson {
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
                CloudTargetResultJson {
                    target: tr.target,
                    status: target_status_label(st).to_string(),
                    passed: tr.passed,
                    duration_ms: tr.duration_ms,
                    log_excerpt: tr.log_excerpt,
                }
            })
            .collect(),
    };

    let line = serde_json::to_string(&json_out)
        .map_err(|e| user_error(format!("serialize jj server test JSON: {e}")))?;
    {
        let mut out = ui.stdout();
        writeln!(out, "{line}")?;
        out.flush()?;
    }

    if !test_resp.passed {
        return Err(user_error("remote tests failed"));
    }
    Ok(())
}

async fn run_custom_command(
    ui: &mut Ui,
    command_helper: &CommandHelper,
    command: CustomCommand,
) -> Result<(), CommandError> {
    match command {
        CustomCommand::Init(args)
        | CustomCommand::Server { command: ServerSubcommand::Init(args) } => {
            run_init(ui, command_helper, args).await
        }
        CustomCommand::Server { command: ServerSubcommand::Reconcile } => {
            run_reconcile(ui, command_helper).await
        }
        CustomCommand::Server { command: ServerSubcommand::Test(args) } => {
            run_test(ui, command_helper, args).await
        }
    }
}

fn main() -> std::process::ExitCode {
    CliRunner::init()
        .name("jj")
        .about("jj-server CLI backed by jj-lib and jj-server gRPC stores")
        .version(concat!(env!("CARGO_PKG_VERSION"), "-jjserver"))
        .add_store_factories(create_store_factories())
        .add_working_copy_factories(create_working_copy_factories())
        .add_dispatch_hook(guard_jj_lite_workspace_hook)
        .add_subcommand(run_custom_command)
        .run()
        .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_init_vfs_socket_honors_explicit_flag_and_mount_mode() {
        let sock = PathBuf::from("/tmp/vfs.sock");
        assert_eq!(
            resolve_init_vfs_socket(Some(sock.clone()), true, Some("direct")),
            Some(sock.clone())
        );
        assert_eq!(
            resolve_init_vfs_socket(Some(sock.clone()), false, Some("fuse")),
            Some(sock.clone())
        );
        assert_eq!(
            resolve_init_vfs_socket(Some(sock.clone()), false, None),
            Some(sock.clone())
        );
        assert_eq!(resolve_init_vfs_socket(Some(sock), false, Some("direct")), None);
        assert_eq!(resolve_init_vfs_socket(Some(PathBuf::new()), true, Some("fuse")), None);
        assert_eq!(resolve_init_vfs_socket(None, false, Some("fuse")), None);
    }

    #[test]
    fn init_args_parses_repeatable_and_csv_extra_heads() {
        use clap::Parser;

        #[derive(Parser)]
        struct Wrapper {
            #[command(flatten)]
            init: InitArgs,
        }

        let h1 = "1".repeat(40);
        let h2 = "2".repeat(40);
        let h3 = "3".repeat(40);
        let parsed = Wrapper::try_parse_from([
            "jj",
            "--endpoint",
            "http://127.0.0.1:50051",
            "--project",
            "demo",
            "--repo",
            "demo-r1",
            "--base",
            &h1,
            "--extra-head",
            &h2,
            "--extra-head",
            &h3,
        ])
        .unwrap();
        assert_eq!(parsed.init.extra_heads, vec![h2.clone(), h3.clone()]);

        let parsed_csv = Wrapper::try_parse_from([
            "jj",
            "--endpoint",
            "http://127.0.0.1:50051",
            "--project",
            "demo",
            "--repo",
            "demo-r1",
            "--extra-head",
            &format!("{h2},{h3}"),
        ])
        .unwrap();
        assert_eq!(parsed_csv.init.extra_heads, vec![h2, h3]);
    }
}
