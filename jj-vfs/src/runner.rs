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

//! Session lifecycle orchestration for `jj-vfs mount` and `jj-vfs run -- <cmd...>`.

use std::env;
use std::fs;
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use jjserver_proto::jjserver::v1::{CheckoutRequest, OpenWorkspaceRequest};
use serde::Serialize;
use tokio::process::Command;
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::{oneshot, watch, Notify};
use tracing::{info, warn};

use crate::cli::MountArgs;
use crate::control::{run_control_server, ControlContext};
use crate::fuse_loop::{create_shutdown_pair, run_fuse_loop, FuseSender};
use crate::ignore::IgnoreFilter;
use crate::journal::WriteJournal;
use crate::overlay::{
    ConflictOverlayEntry, VfsOverlay, EMPTY_TREE_SHA1_HEX, EMPTY_TREE_SHA256_HEX,
};
use crate::rpc::{AuthCredentials, VfsRemoteClient};
use crate::uploader::run_uploader;
use crate::userns::{
    detect_identity, enter_user_and_mount_ns, mount_fuse, unmount_fuse, AttrIdMode,
};

#[derive(Debug, Serialize)]
struct ReadyMarker {
    pid: u32,
    jj_client: bool,
    mountpoint: String,
    upper_dir: String,
    state_dir: String,
    control_socket: String,
    project_id: String,
    repo_id: String,
    workspace_id: String,
    base_tree_id: String,
    base_commit_id: String,
    inner_uid: u32,
    inner_gid: u32,
    outer_kuid: u32,
    outer_kgid: u32,
    mount_syscall_us: f64,
    init_ready_us: f64,
}

/// Resolves the initial `base_tree_id` for `--jj-client` mode without calling
/// `Workspaces::OpenWorkspace`:
/// 1. If `base_tree` is non-empty, returns it directly (zero RPCs).
/// 2. Else if `base_commit` is non-empty, calls `BackendService/ReadCommit` (auto-calling
///    `StoreExt/EnsureRepository` if the repo is not yet registered) and extracts its primary root
///    `tree_id`, cleanly handling multi-tree conflicted commits and empty/root commits.
/// 3. Else defaults to `EMPTY_TREE_SHA1_HEX`.
pub async fn resolve_jj_client_base_tree(
    remote: &VfsRemoteClient,
    project_id: &str,
    repo_id: &str,
    base_tree: &str,
    base_commit: &str,
) -> Result<String> {
    let trimmed_tree = base_tree.trim();
    if !trimmed_tree.is_empty() {
        return Ok(trimmed_tree.to_ascii_lowercase());
    }
    let commit_hex = base_commit.trim().to_ascii_lowercase();
    if commit_hex.is_empty() {
        return Ok(EMPTY_TREE_SHA1_HEX.to_string());
    }
    let commit_bytes = hex::decode(&commit_hex)
        .with_context(|| format!("invalid --base-commit hex {commit_hex:?}"))?;
    let empty_tree =
        if commit_bytes.len() == 32 { EMPTY_TREE_SHA256_HEX } else { EMPTY_TREE_SHA1_HEX };
    if commit_bytes.is_empty() || commit_bytes.iter().all(|&b| b == 0) {
        return Ok(empty_tree.to_string());
    }
    let trimmed_repo = repo_id.trim();
    if trimmed_repo.is_empty() {
        bail!("--jj-client with --base-commit requires --repo (or --base-tree)");
    }

    let resp = match remote.read_commit(trimmed_repo, &commit_bytes).await {
        Ok(r) => r,
        Err(status)
            if status.code() == tonic::Code::NotFound
                && status.message().contains("not registered") =>
        {
            remote.ensure_repository(project_id, trimmed_repo).await.map_err(|s| {
                anyhow::anyhow!("EnsureRepository failed ({:?}): {}", s.code(), s.message())
            })?;
            remote.read_commit(trimmed_repo, &commit_bytes).await.map_err(|s| {
                anyhow::anyhow!("BackendService/ReadCommit failed ({:?}): {}", s.code(), s.message())
            })?
        }
        Err(status) => {
            bail!(
                "BackendService/ReadCommit failed ({:?}): {}",
                status.code(),
                status.message()
            );
        }
    };

    let commit = resp
        .commit
        .ok_or_else(|| anyhow::anyhow!("BackendService/ReadCommit returned empty commit"))?;
    let tree_hex = commit
        .root_tree_id
        .iter()
        .find(|t| !t.is_empty())
        .map(hex::encode)
        .unwrap_or_else(|| empty_tree.to_string());
    Ok(tree_hex)
}

/// Executes a full `jj-vfs mount` (`cmd = None`) or `jj-vfs run -- <cmd...>` (`cmd = Some(...)`)
/// lifecycle. MUST be invoked while the process is still single-threaded so
/// `unshare(CLONE_NEWUSER | CLONE_NEWNS)` succeeds without `CAP_SYS_ADMIN`.
pub fn run_vfs_session(args: MountArgs, cmd: Option<Vec<String>>) -> Result<i32> {
    if args.server.trim().is_empty() {
        bail!("--server must not be empty");
    }
    if args.project.trim().is_empty() {
        bail!("--project must not be empty");
    }

    // Fail closed on missing bearer credentials before entering namespaces or mounting FUSE.
    let auth = AuthCredentials::resolve(args.token_file.as_deref())?;

    let raw_mountpoint = args.effective_mountpoint()?;

    // Resolve state_dir, upper_dir, and control_socket outside mountpoint.
    let state_dir = args
        .state_dir
        .clone()
        .unwrap_or_else(|| env::temp_dir().join(format!("jj-vfs-{}", std::process::id())));
    let upper_dir = args.upper_dir.clone().unwrap_or_else(|| state_dir.join("upper"));
    let control_socket = args.control_socket.clone().unwrap_or_else(|| state_dir.join("vfs.sock"));

    fs::create_dir_all(&raw_mountpoint)
        .with_context(|| format!("create mountpoint {}", raw_mountpoint.display()))?;
    fs::create_dir_all(&state_dir)
        .with_context(|| format!("create state_dir {}", state_dir.display()))?;
    fs::create_dir_all(&upper_dir)
        .with_context(|| format!("create upper_dir {}", upper_dir.display()))?;
    let mountpoint = fs::canonicalize(&raw_mountpoint)
        .with_context(|| format!("canonicalize mountpoint {}", raw_mountpoint.display()))?;

    // 1. Enter unprivileged user + mount namespace BEFORE starting Tokio threads!
    let attr_mode = match args.attr_id_mode.trim().to_ascii_lowercase().as_str() {
        "auto" => AttrIdMode::Auto,
        "outer" => AttrIdMode::Outer,
        "inner" => AttrIdMode::Inner,
        other => bail!("invalid --attr-id-mode {other:?} (expected auto, outer, or inner)"),
    };
    let identity = if args.no_userns { detect_identity() } else { enter_user_and_mount_ns()? }
        .with_attr_mode(attr_mode);
    let effective_ttl = args.effective_ttl_sec(identity.is_gvisor);

    // 2. Build Tokio runtime now that namespaces are established.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_name("jj-vfs-rt")
        .build()
        .context("build Tokio runtime")?;

    rt.block_on(async move {
        let remote = VfsRemoteClient::new(&args.server, args.cache_socket.clone(), auth)?;

        let jj_client = args.jj_client;
        let (
            workspace_id,
            base_tree_id,
            base_commit_id,
            wc_change_id,
            operation_id,
            initial_conflict_overlays,
        ) = if jj_client {
            let ws = args.workspace_id.as_deref().map(str::trim).unwrap_or("").to_string();
            let effective_repo = if !args.repo.trim().is_empty() {
                args.repo.trim()
            } else {
                ws.split_once('/').map(|(r, _)| r.trim()).unwrap_or("")
            };
            let tree = resolve_jj_client_base_tree(
                &remote,
                &args.project,
                effective_repo,
                &args.base_tree,
                &args.base_commit,
            )
            .await?;
            (
                ws,
                tree,
                args.base_commit.trim().to_ascii_lowercase(),
                String::new(),
                String::new(),
                Vec::new(),
            )
        } else {
            match args.workspace_id {
                Some(ws) if !ws.trim().is_empty() => {
                    let tree = if args.base_tree.trim().is_empty() {
                        EMPTY_TREE_SHA1_HEX.to_string()
                    } else {
                        args.base_tree.trim().to_ascii_lowercase()
                    };
                    (
                        ws.trim().to_string(),
                        tree,
                        args.base_commit.trim().to_ascii_lowercase(),
                        String::new(),
                        String::new(),
                        Vec::new(),
                    )
                }
                _ => {
                    if args.repo.trim().is_empty() {
                        bail!("either --workspace-id or --repo must be provided");
                    }
                    let (resp, conflict_base_tree) = remote
                        .open_workspace_with_conflict_base(OpenWorkspaceRequest {
                            project_id: args.project.clone(),
                            repo_id: args.repo.clone(),
                            name: args.workspace_name.clone(),
                            base_commit_id: args.base_commit.clone(),
                        })
                        .await
                        .map_err(|s| {
                            anyhow::anyhow!("OpenWorkspace failed ({:?}): {}", s.code(), s.message())
                        })?;
                    let tree = if !args.base_tree.trim().is_empty() {
                        args.base_tree.trim().to_ascii_lowercase()
                    } else {
                        resp.tree_id
                    };
                    let mut initial_overlays = Vec::new();
                    if let Some(clean_base) = conflict_base_tree {
                        let from_tree =
                            if !args.base_tree.trim().is_empty() { tree.clone() } else { clean_base };
                        let checkout = remote
                            .checkout(CheckoutRequest {
                                project_id: args.project.clone(),
                                repo_id: args.repo.clone(),
                                from_tree_id: from_tree,
                                to_commit_id: resp.wc_commit_id.clone(),
                            })
                            .await
                            .map_err(|s| {
                                anyhow::anyhow!(
                                    "Checkout conflicted overlays failed ({:?}): {}",
                                    s.code(),
                                    s.message()
                                )
                            })?;
                        for ch in &checkout.changes {
                            initial_overlays.push(ConflictOverlayEntry::from_change_entry(ch)?);
                        }
                    }
                    (
                        resp.workspace_id,
                        tree,
                        resp.wc_commit_id,
                        resp.wc_change_id,
                        resp.operation_id,
                        initial_overlays,
                    )
                }
            }
        };

        // In `jj-lite` mode, ensure `<upper_dir>/.jj/jj-server.json` exists so `jj-lite`
        // commands discover `mount_control_socket` automatically with zero RPCs. In `--jj-client`
        // mode, NEVER write `.jj/jj-server.json` because `jj` treats that file as a
        // `jj-lite` workspace marker and rejects it.
        if !jj_client {
            let meta_path = upper_dir.join(".jj").join("jj-server.json");
            if !meta_path.is_file() {
                let ws_meta = serde_json::json!({
                    "server_url": args.server,
                    "project_id": args.project,
                    "repo_id": args.repo,
                    "workspace_id": workspace_id,
                    "workspace_dir": mountpoint.to_string_lossy(),
                    "sync_sock": "",
                    "mount_control_socket": control_socket.to_string_lossy(),
                    "wc_commit_id": base_commit_id,
                    "wc_change_id": wc_change_id,
                    "operation_id": operation_id,
                    "tree_id": base_tree_id,
                });
                write_atomic_json(&meta_path, &ws_meta)?;
            }
        }

        let journal = WriteJournal::open(&state_dir, args.initial_seq)?;
        let ignore = Arc::new(IgnoreFilter::new(
            upper_dir.clone(),
            args.ignore_patterns.clone(),
            !args.no_default_ignores,
        ));
        let overlay = VfsOverlay::new(
            args.project.clone(),
            base_tree_id.clone(),
            base_commit_id.clone(),
            upper_dir.clone(),
            state_dir.clone(),
            identity,
            effective_ttl,
            args.mem_cache_bytes,
            remote,
            journal.clone(),
            ignore,
        )?;
        overlay.set_jj_client(jj_client);
        overlay.set_initial_conflict_overlays(initial_conflict_overlays);

        // 3. Open `/dev/fuse` and mount onto `mountpoint` (zero network reads!).
        let t_start = Instant::now();
        let (fuse_fd, mount_dur) = mount_fuse(&mountpoint, "jj-vfs", identity)?;
        let fuse_fd = Arc::new(fuse_fd);
        let fuse_sender = FuseSender::new(fuse_fd.clone());

        let (fuse_shutdown, shutdown_rd) = create_shutdown_pair()?;
        let shutdown_flag = Arc::new(AtomicBool::new(false));
        let (init_tx, init_rx) = oneshot::channel();

        let fuse_thread = {
            let fuse_fd_c = fuse_fd.clone();
            let shutdown_flag_c = shutdown_flag.clone();
            let overlay_c = overlay.clone();
            let rt_handle = tokio::runtime::Handle::current();
            std::thread::Builder::new()
                .name("jj-vfs-fuse".to_string())
                .spawn(move || {
                    run_fuse_loop(
                        fuse_fd_c,
                        shutdown_rd,
                        shutdown_flag_c,
                        overlay_c,
                        rt_handle,
                        Some(init_tx),
                        t_start,
                    );
                })
                .context("spawn FUSE event loop thread")?
        };

        // Wait for kernel FUSE_INIT handshake so mountpoint is guaranteed active.
        let init_dur = tokio::time::timeout(Duration::from_secs(5), init_rx)
            .await
            .context("timed out waiting for FUSE_INIT")?
            .context("FUSE loop exited before FUSE_INIT")?;

        info!(
            mountpoint = %mountpoint.display(),
            workspace_id = %workspace_id,
            mount_us = mount_dur.as_secs_f64() * 1e6,
            init_us = init_dur.as_secs_f64() * 1e6,
            "jj-vfs mounted"
        );

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let unmount_notify = Arc::new(Notify::new());

        // 4. Start Unix domain socket control plane.
        let ctrl_ctx = Arc::new(ControlContext {
            mountpoint: mountpoint.clone(),
            project_id: args.project.clone(),
            repo_id: args.repo.clone(),
            workspace_id: workspace_id.clone(),
            control_socket: control_socket.clone(),
            overlay: overlay.clone(),
            fuse_sender,
            unmount_notify: unmount_notify.clone(),
        });
        let ctrl_task = {
            let rx = shutdown_rx.clone();
            tokio::spawn(async move {
                if let Err(e) = run_control_server(ctrl_ctx, rx).await {
                    warn!(error = %e, "control server exited with error");
                }
            })
        };

        // Wait briefly until control socket file is bound before emitting ready marker.
        for _ in 0..50 {
            if control_socket.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // 5. Start background WriteChanges uploader task outside FUSE callbacks (disabled in
        //    `--jj-client` mode because `jj` persists commits/trees/blobs directly via
        //    `JjServerBackend`).
        let uploader_task = if jj_client {
            None
        } else {
            let ws_id = workspace_id.clone();
            let ov = overlay.clone();
            let debounce = Duration::from_millis(args.debounce_ms);
            let rx = shutdown_rx.clone();
            Some(tokio::spawn(async move {
                run_uploader(ws_id, ov, debounce, rx).await;
            }))
        };

        // 6. Write atomic readiness marker if requested.
        if let Some(ref ready_path) = args.ready_file {
            let marker = ReadyMarker {
                pid: std::process::id(),
                jj_client,
                mountpoint: mountpoint.to_string_lossy().into_owned(),
                upper_dir: upper_dir.to_string_lossy().into_owned(),
                state_dir: state_dir.to_string_lossy().into_owned(),
                control_socket: control_socket.to_string_lossy().into_owned(),
                project_id: args.project.clone(),
                repo_id: args.repo.clone(),
                workspace_id: workspace_id.clone(),
                base_tree_id: base_tree_id.clone(),
                base_commit_id: base_commit_id.clone(),
                inner_uid: identity.inner_uid,
                inner_gid: identity.inner_gid,
                outer_kuid: identity.outer_kuid,
                outer_kgid: identity.outer_kgid,
                mount_syscall_us: mount_dur.as_secs_f64() * 1e6,
                init_ready_us: init_dur.as_secs_f64() * 1e6,
            };
            write_atomic_json(ready_path, &marker)?;
        }

        let mut sigterm = signal(SignalKind::terminate())?;
        let mut sigint = signal(SignalKind::interrupt())?;

        // 7. Either execute child command (`jj-vfs run`) or park until unmount/signal (`jj-vfs
        //    mount`).
        let mut exit_code: i32 = 0;
        let mut flush_needed_on_exit = false;

        if let Some(cmd_vec) = cmd {
            let mut child_cmd = Command::new(&cmd_vec[0]);
            child_cmd
                .args(&cmd_vec[1..])
                .env("JJ_SERVER_VFS_SOCKET", &control_socket)
                .env("JJ_SERVER_MOUNTPOINT", &mountpoint)
                .stdin(Stdio::inherit())
                .stdout(Stdio::inherit())
                .stderr(Stdio::inherit());
            if !workspace_id.is_empty() {
                child_cmd.env("JJ_SERVER_WORKSPACE_ID", &workspace_id);
            }
            if jj_client {
                child_cmd.env("JJ_SERVER_VFS_JJ_CLIENT", "1");
            }
            let mut child = child_cmd
                .spawn()
                .with_context(|| format!("spawn child command {:?}", cmd_vec[0]))?;

            tokio::select! {
                status_res = child.wait() => {
                    match status_res {
                        Ok(st) => {
                            exit_code = st.code().unwrap_or(1);
                        }
                        Err(e) => {
                            warn!(error = %e, "waiting for child command failed");
                            exit_code = 1;
                        }
                    }
                }
                _ = sigterm.recv() => {
                    let _ = child.kill().await;
                    exit_code = 143;
                }
                _ = sigint.recv() => {
                    let _ = child.kill().await;
                    exit_code = 130;
                }
                _ = unmount_notify.notified() => {
                    let _ = child.kill().await;
                    exit_code = 0;
                }
            }
            flush_needed_on_exit = !args.no_flush_on_exit && !jj_client;
        } else {
            tokio::select! {
                _ = unmount_notify.notified() => {
                    // Unmount control RPC already flushed if requested.
                }
                _ = sigterm.recv() => {
                    flush_needed_on_exit = !args.no_flush_on_exit && !jj_client;
                }
                _ = sigint.recv() => {
                    flush_needed_on_exit = !args.no_flush_on_exit && !jj_client;
                }
            }
        }

        if flush_needed_on_exit {
            let timeout = Duration::from_secs(args.flush_timeout_secs);
            if let Err(e) = journal.flush(timeout).await {
                warn!(error = %e, "pre-exit journal flush failed");
                if exit_code == 0 {
                    exit_code = 1;
                }
            }
        }

        // 8. Clean teardown: stop control/uploader, unmount FUSE, trigger shutdown pipe, join
        //    thread.
        let _ = shutdown_tx.send(true);
        let _ = ctrl_task.await;
        if let Some(task) = uploader_task {
            let _ = task.await;
        }

        if let Err(e) = unmount_fuse(&mountpoint) {
            warn!(mountpoint = %mountpoint.display(), error = %e, "unmount_fuse returned error");
        }
        shutdown_flag.store(true, std::sync::atomic::Ordering::SeqCst);
        fuse_shutdown.trigger();
        let _ = fuse_thread.join();

        if let Some(ref ready_path) = args.ready_file {
            let _ = fs::remove_file(ready_path);
        }
        let _ = fs::remove_file(&control_socket);

        Ok(exit_code)
    })
}

fn write_atomic_json<T: Serialize>(path: &Path, val: &T) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
    let bytes = serde_json::to_vec_pretty(val)?;
    fs::write(&tmp, bytes)?;
    fs::rename(&tmp, path)?;
    Ok(())
}
