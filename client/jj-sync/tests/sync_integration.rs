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
use std::os::unix::fs::{symlink, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Once;
use std::time::{Duration, Instant};

use jj_client_common::ipc::{send_sync_request, SyncRequest, SyncResponse, WireChangeEntry};
use jj_client_common::test_support::{isolated_temp_root, RealServerProcess};
use jj_client_common::tree::hash_workspace_git_tree_sha1;
use jj_sync::{rpc, spawn_daemon, DaemonConfig, DEFAULT_BATCH_BYTES, DEFAULT_BATCH_MS};
use jjserver_proto::jjserver::v1::{
    workspaces_client::WorkspacesClient, ChangeEntry, ChangeKind, OpenWorkspaceRequest,
    QueryRequest,
};
use tempfile::{Builder, TempDir};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

fn test_actor_token() -> String {
    env::var("JJ_SERVER_ACTOR_TOKEN")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "placeholder".to_string())
}

fn ensure_test_actor_token() {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        if env::var_os("JJ_SERVER_ACTOR_TOKEN").is_none() {
            env::set_var("JJ_SERVER_ACTOR_TOKEN", "placeholder");
        }
    });
}

fn new_temp_dir(prefix: &str) -> TempDir {
    ensure_test_actor_token();
    Builder::new()
        .prefix(prefix)
        .tempdir_in(isolated_temp_root())
        .expect("create isolated tempdir")
}

/// Applies a deterministic sequence of real POSIX file mutations (nested creates, overwrites,
/// executable chmod toggles, symlinks, renames, and deletes) inside `ws_dir`.
fn apply_real_mutation_batch(ws_dir: &Path, seed: u64, ops: usize) {
    let mut state = if seed == 0 {
        0x9e37_79b9_7f4a_7c15
    } else {
        seed
    };
    let mut next_u64 = || -> u64 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };

    let dirs = ["src/a", "src/b/nested", "pkg/util", "scripts", "links"];
    let mut tracked_files: Vec<PathBuf> = Vec::new();
    let mut tracked_links: Vec<PathBuf> = Vec::new();

    for op_idx in 0..ops {
        let r = next_u64();
        let dir = dirs[(r as usize) % dirs.len()];
        let slot = ((r >> 8) as usize) % 24;
        match (r >> 16) % 6 {
            0 | 1 => {
                // Create or overwrite a regular file.
                let rel = PathBuf::from(dir).join(format!("file_{slot}.txt"));
                let abs = ws_dir.join(&rel);
                if let Some(parent) = abs.parent() {
                    fs::create_dir_all(parent).unwrap();
                }
                let payload = format!("seed={seed} op={op_idx} val={r:x}\n");
                if fs::symlink_metadata(&abs).is_ok_and(|m| m.file_type().is_symlink()) {
                    let _ = fs::remove_file(&abs);
                }
                fs::write(&abs, payload.as_bytes()).unwrap();
                if !tracked_files.contains(&rel) {
                    tracked_files.push(rel);
                }
            }
            2 => {
                // Create or toggle an executable script.
                let rel = PathBuf::from("scripts").join(format!("tool_{slot}.sh"));
                let abs = ws_dir.join(&rel);
                fs::create_dir_all(abs.parent().unwrap()).unwrap();
                let payload = format!("#!/bin/sh\necho {seed}-{op_idx}\n");
                fs::write(&abs, payload.as_bytes()).unwrap();
                let mode = if (r >> 24) & 1 == 0 { 0o755 } else { 0o644 };
                fs::set_permissions(&abs, fs::Permissions::from_mode(mode)).unwrap();
            }
            3 => {
                // Create or retarget a symlink.
                let rel = PathBuf::from("links").join(format!("link_{slot}.sym"));
                let abs = ws_dir.join(&rel);
                fs::create_dir_all(abs.parent().unwrap()).unwrap();
                let _ = fs::remove_file(&abs);
                let target = format!("../src/a/file_{}.txt", slot % 12);
                symlink(&target, &abs).unwrap();
                if !tracked_links.contains(&rel) {
                    tracked_links.push(rel);
                }
            }
            4 => {
                // Rename an existing regular file if one exists.
                if !tracked_files.is_empty() {
                    let idx = (r as usize) % tracked_files.len();
                    let src_rel = tracked_files.remove(idx);
                    let src_abs = ws_dir.join(&src_rel);
                    if src_abs.is_file() {
                        let dst_rel = PathBuf::from(dir).join(format!("moved_{op_idx}_{slot}.txt"));
                        let dst_abs = ws_dir.join(&dst_rel);
                        if let Some(parent) = dst_abs.parent() {
                            fs::create_dir_all(parent).unwrap();
                        }
                        if fs::rename(&src_abs, &dst_abs).is_ok() {
                            tracked_files.push(dst_rel);
                        }
                    }
                }
            }
            _ => {
                // Delete an existing regular file or symlink.
                if !tracked_files.is_empty() && ((r >> 28) & 1 == 0) {
                    let idx = (r as usize) % tracked_files.len();
                    let rel = tracked_files.remove(idx);
                    let _ = fs::remove_file(ws_dir.join(rel));
                } else if !tracked_links.is_empty() {
                    let idx = (r as usize) % tracked_links.len();
                    let rel = tracked_links.remove(idx);
                    let _ = fs::remove_file(ws_dir.join(rel));
                }
            }
        }
    }
}

async fn test_authed_channel(server_url: &str) -> rpc::AuthedChannel {
    ensure_test_actor_token();
    rpc::authed_channel(server_url).await.unwrap()
}

async fn open_test_workspace(server_url: &str, repo_id: &str) -> String {
    let svc = test_authed_channel(server_url).await;
    let mut client = WorkspacesClient::new(svc);
    let resp = client
        .open_workspace(OpenWorkspaceRequest {
            project_id: "sync-test-proj".into(),
            repo_id: repo_id.into(),
            name: "default".into(),
            base_commit_id: String::new(),
        })
        .await
        .expect("OpenWorkspace RPC")
        .into_inner();
    resp.workspace_id
}

async fn query_server_tree_and_status(
    server_url: &str,
    workspace_id: &str,
    min_seq: i64,
) -> (String, String) {
    let svc = test_authed_channel(server_url).await;
    let mut client = WorkspacesClient::new(svc);

    let st_resp = client
        .query(QueryRequest {
            workspace_id: workspace_id.into(),
            min_seq,
            command: "status".into(),
            args: vec![],
            max_bytes: 65_536,
        })
        .await
        .expect("Query(status)")
        .into_inner();
    assert_eq!(st_resp.exit_code, 0);

    let show_resp = client
        .query(QueryRequest {
            workspace_id: workspace_id.into(),
            min_seq,
            command: "show".into(),
            args: vec!["@".into()],
            max_bytes: 65_536,
        })
        .await
        .expect("Query(show @)")
        .into_inner();
    assert_eq!(show_resp.exit_code, 0);

    let tree_id = show_resp
        .output
        .lines()
        .find_map(|line| {
            line.strip_prefix("Tree ID:")
                .map(|rest| rest.trim().to_string())
        })
        .unwrap_or_else(|| panic!("missing Tree ID in show output:\n{}", show_resp.output));

    (tree_id, st_resp.output)
}

#[tokio::test]
#[ignore = "requires JJ_SERVER_BIN"]
async fn crud_rename_chmod_symlink_and_gitignore_filtering() {
    let srv = RealServerProcess::spawn().expect("spawn real jj-server");
    let tmp = new_temp_dir("sync-crud-");
    let ws_dir = tmp.path().join("ws");
    let sock_path = tmp.path().join("run/sync.sock");
    fs::create_dir_all(&ws_dir).unwrap();

    // Verify default baseline behavior (`rescan_on_start = false` does NOT re-upload base files at seq=0),
    // and then test `rescan_on_start = true` on a second workspace.
    let ws_id_base = open_test_workspace(&srv.grpc_url, "crud-baseline").await;
    fs::write(
        ws_dir.join("base_already_checked_out.txt"),
        b"from-checkout\n",
    )
    .unwrap();

    let base_daemon = spawn_daemon(DaemonConfig {
        workspace_dir: ws_dir.clone(),
        server_url: srv.grpc_url.clone(),
        workspace_id: ws_id_base.clone(),
        socket: sock_path.clone(),
        batch_ms: DEFAULT_BATCH_MS,
        batch_bytes: DEFAULT_BATCH_BYTES,
        rescan_on_start: false,
    })
    .await
    .unwrap();
    let flush0 = send_sync_request(&sock_path, &SyncRequest::Flush)
        .await
        .unwrap();
    assert!(flush0.ok);
    assert_eq!(
        flush0.seq, 0,
        "baseline files should not re-upload without --rescan-on-start"
    );
    let shut0 = send_sync_request(&sock_path, &SyncRequest::Shutdown)
        .await
        .unwrap();
    assert!(shut0.ok);
    base_daemon.join().await.unwrap();
    assert!(!sock_path.exists(), "socket must be unlinked on shutdown");

    // Start fresh workspace with `--rescan-on-start = true` so the existing file IS uploaded.
    let ws_id = open_test_workspace(&srv.grpc_url, "crud-main").await;
    let daemon = spawn_daemon(DaemonConfig {
        workspace_dir: ws_dir.clone(),
        server_url: srv.grpc_url.clone(),
        workspace_id: ws_id.clone(),
        socket: sock_path.clone(),
        batch_ms: DEFAULT_BATCH_MS,
        batch_bytes: DEFAULT_BATCH_BYTES,
        rescan_on_start: true,
    })
    .await
    .unwrap();

    let flush_init = send_sync_request(&sock_path, &SyncRequest::Flush)
        .await
        .unwrap();
    assert!(flush_init.ok && flush_init.seq >= 1);
    let (tree0, _) = query_server_tree_and_status(&srv.grpc_url, &ws_id, flush_init.seq).await;
    assert_eq!(tree0, hash_workspace_git_tree_sha1(&ws_dir, true).unwrap());

    // 1. `.jj/`, `.git/`, and `.gitignore` filtering (including live `.gitignore` creation).
    fs::create_dir_all(ws_dir.join(".jj")).unwrap();
    fs::write(ws_dir.join(".jj/jj-server.json"), b"{\"ignored\":true}\n").unwrap();
    fs::create_dir_all(ws_dir.join(".git")).unwrap();
    fs::write(ws_dir.join(".git/HEAD"), b"ref: refs/heads/main\n").unwrap();
    fs::write(ws_dir.join(".gitignore"), b"*.ignored\nbuild_out/\n").unwrap();

    // Flush `.gitignore` so matcher is active, then write ignored + tracked paths.
    let f_gi = send_sync_request(&sock_path, &SyncRequest::Flush)
        .await
        .unwrap();
    assert!(f_gi.ok);

    fs::write(ws_dir.join("secret.ignored"), b"do not upload\n").unwrap();
    fs::create_dir_all(ws_dir.join("build_out/sub")).unwrap();
    fs::write(
        ws_dir.join("build_out/sub/artifact.bin"),
        b"ignored artifact",
    )
    .unwrap();

    // Deep `mkdir -p` + immediate write race check.
    fs::create_dir_all(ws_dir.join("deep/a/b/c")).unwrap();
    fs::write(ws_dir.join("deep/a/b/c/fast.txt"), b"v1\n").unwrap();

    let f1 = send_sync_request(&sock_path, &SyncRequest::Flush)
        .await
        .unwrap();
    assert!(f1.ok);
    let (tree1, status1) = query_server_tree_and_status(&srv.grpc_url, &ws_id, f1.seq).await;
    assert!(!status1.contains("secret.ignored"));
    assert!(!status1.contains("build_out"));
    assert!(!status1.contains(".jj"));
    assert_eq!(tree1, hash_workspace_git_tree_sha1(&ws_dir, true).unwrap());

    // 2. Modify, chmod +x / -x, symlink (including dangling target), file rename, file delete.
    fs::write(ws_dir.join("deep/a/b/c/fast.txt"), b"v2-modified\n").unwrap();
    let script_path = ws_dir.join("deep/a/b/run.sh");
    fs::write(&script_path, b"#!/bin/sh\necho ok\n").unwrap();
    fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755)).unwrap();
    symlink(
        "../fast_dangling_target.txt",
        ws_dir.join("deep/a/link.sym"),
    )
    .unwrap();

    let f2 = send_sync_request(&sock_path, &SyncRequest::Flush)
        .await
        .unwrap();
    let (tree2, _) = query_server_tree_and_status(&srv.grpc_url, &ws_id, f2.seq).await;
    assert_eq!(tree2, hash_workspace_git_tree_sha1(&ws_dir, true).unwrap());

    // Toggle chmod -x and rename file.
    fs::set_permissions(&script_path, fs::Permissions::from_mode(0o644)).unwrap();
    fs::rename(
        ws_dir.join("deep/a/b/c/fast.txt"),
        ws_dir.join("deep/a/fast_renamed.txt"),
    )
    .unwrap();
    fs::remove_file(ws_dir.join("base_already_checked_out.txt")).unwrap();

    let f3 = send_sync_request(&sock_path, &SyncRequest::Flush)
        .await
        .unwrap();
    let (tree3, _) = query_server_tree_and_status(&srv.grpc_url, &ws_id, f3.seq).await;
    assert_eq!(tree3, hash_workspace_git_tree_sha1(&ws_dir, true).unwrap());

    // 3. Nested directory rename (`deep/a` -> `moved_tree/x`) + subsequent edit inside moved dir + dir delete.
    fs::create_dir_all(ws_dir.join("moved_tree")).unwrap();
    fs::rename(ws_dir.join("deep/a"), ws_dir.join("moved_tree/x")).unwrap();

    let f4 = send_sync_request(&sock_path, &SyncRequest::Flush)
        .await
        .unwrap();
    let (tree4, _) = query_server_tree_and_status(&srv.grpc_url, &ws_id, f4.seq).await;
    assert_eq!(tree4, hash_workspace_git_tree_sha1(&ws_dir, true).unwrap());

    // Edit inside the renamed nested directory to verify watches followed the new path!
    fs::write(
        ws_dir.join("moved_tree/x/b/after_dir_rename.txt"),
        b"watch works after dir move!\n",
    )
    .unwrap();
    let f5 = send_sync_request(&sock_path, &SyncRequest::Flush)
        .await
        .unwrap();
    let (tree5, _) = query_server_tree_and_status(&srv.grpc_url, &ws_id, f5.seq).await;
    assert_eq!(tree5, hash_workspace_git_tree_sha1(&ws_dir, true).unwrap());

    // Delete entire nested directory tree.
    fs::remove_dir_all(ws_dir.join("moved_tree")).unwrap();
    let f6 = send_sync_request(&sock_path, &SyncRequest::Flush)
        .await
        .unwrap();
    let (tree6, _) = query_server_tree_and_status(&srv.grpc_url, &ws_id, f6.seq).await;
    assert_eq!(tree6, hash_workspace_git_tree_sha1(&ws_dir, true).unwrap());

    let shut = send_sync_request(&sock_path, &SyncRequest::Shutdown)
        .await
        .unwrap();
    assert!(shut.ok);
    daemon.join().await.unwrap();
}

#[tokio::test]
#[ignore = "requires JJ_SERVER_BIN"]
async fn batch_threshold_1mib_and_20ms_timer_and_backpressure() {
    let srv = RealServerProcess::spawn().expect("spawn real jj-server");
    let tmp = new_temp_dir("sync-batch-");

    // Part A: Immediate 1 MiB threshold flush (with a 5,000 ms timer so timer cannot fire).
    let ws1 = tmp.path().join("ws-1mib");
    let sock1 = tmp.path().join("sync-1mib.sock");
    let ws_id1 = open_test_workspace(&srv.grpc_url, "batch-1mib").await;

    let daemon1 = spawn_daemon(DaemonConfig {
        workspace_dir: ws1.clone(),
        server_url: srv.grpc_url.clone(),
        workspace_id: ws_id1.clone(),
        socket: sock1.clone(),
        batch_ms: 5_000,
        batch_bytes: DEFAULT_BATCH_BYTES, // 1 MiB
        rescan_on_start: false,
    })
    .await
    .unwrap();

    // 300 KiB (< 1 MiB) should remain buffered before the 5s timer.
    fs::write(ws1.join("part1.bin"), vec![b'a'; 300 * 1024]).unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;
    let ping_small = send_sync_request(&sock1, &SyncRequest::Ping).await.unwrap();
    assert_eq!(
        ping_small.seq, 0,
        "300 KiB payload must stay buffered while below 1 MiB threshold and before timer"
    );

    // Adding 800 KiB pushes buffered payload to ~1.1 MiB (>= 1 MiB) -> must flush immediately!
    fs::write(ws1.join("part2.bin"), vec![b'b'; 800 * 1024]).unwrap();
    let deadline = Instant::now() + Duration::from_millis(800);
    let mut seq_after_1mib = 0;
    while Instant::now() < deadline {
        let ping = send_sync_request(&sock1, &SyncRequest::Ping).await.unwrap();
        if ping.seq >= 2 {
            seq_after_1mib = ping.seq;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        seq_after_1mib, 2,
        "expected immediate flush without timer once buffered bytes crossed 1 MiB"
    );
    let (tree_1mib, _) = query_server_tree_and_status(&srv.grpc_url, &ws_id1, seq_after_1mib).await;
    assert_eq!(tree_1mib, hash_workspace_git_tree_sha1(&ws1, true).unwrap());
    send_sync_request(&sock1, &SyncRequest::Shutdown)
        .await
        .unwrap();
    daemon1.join().await.unwrap();

    // Part B: 20 ms timer batching & coalescing without sequence gaps.
    let ws2 = tmp.path().join("ws-20ms");
    let sock2 = tmp.path().join("sync-20ms.sock");
    let ws_id2 = open_test_workspace(&srv.grpc_url, "batch-20ms").await;
    let daemon2 = spawn_daemon(DaemonConfig {
        workspace_dir: ws2.clone(),
        server_url: srv.grpc_url.clone(),
        workspace_id: ws_id2.clone(),
        socket: sock2.clone(),
        batch_ms: 20,
        batch_bytes: DEFAULT_BATCH_BYTES,
        rescan_on_start: false,
    })
    .await
    .unwrap();

    // Rapidly overwrite the same file 8 times + create & delete an ephemeral file before tick.
    let ephemeral = ws2.join("ephemeral.tmp");
    fs::write(&ephemeral, b"transient").unwrap();
    for i in 0..8 {
        fs::write(ws2.join("coalesced.txt"), format!("rev-{i}\n")).unwrap();
    }
    fs::remove_file(&ephemeral).unwrap();

    let wait_deadline = Instant::now() + Duration::from_millis(500);
    let mut timer_seq = 0;
    while Instant::now() < wait_deadline {
        let ping = send_sync_request(&sock2, &SyncRequest::Ping).await.unwrap();
        if ping.seq > 0 {
            timer_seq = ping.seq;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        timer_seq, 1,
        "8 rapid edits to one file + deleted ephemeral file must coalesce to seq=1 with zero gaps"
    );
    let (tree_20ms, _) = query_server_tree_and_status(&srv.grpc_url, &ws_id2, timer_seq).await;
    assert_eq!(tree_20ms, hash_workspace_git_tree_sha1(&ws2, true).unwrap());
    send_sync_request(&sock2, &SyncRequest::Shutdown)
        .await
        .unwrap();
    daemon2.join().await.unwrap();

    // Part C: ResourceExhausted (`maxPendingBytes`) keeps unsent changes queued and retries after snapshot.
    let bp_srv =
        RealServerProcess::spawn_with_max_pending(160).expect("spawn small pending jj-server");
    let ws3 = tmp.path().join("ws-bp");
    let sock3 = tmp.path().join("sync-bp.sock");
    let ws_id3 = open_test_workspace(&bp_srv.grpc_url, "batch-bp").await;
    let daemon3 = spawn_daemon(DaemonConfig {
        workspace_dir: ws3.clone(),
        server_url: bp_srv.grpc_url.clone(),
        workspace_id: ws_id3.clone(),
        socket: sock3.clone(),
        batch_ms: 20,
        batch_bytes: DEFAULT_BATCH_BYTES,
        rescan_on_start: false,
    })
    .await
    .unwrap();

    fs::write(ws3.join("f1.txt"), vec![b'x'; 90]).unwrap();
    let bp_f1 = send_sync_request(&sock3, &SyncRequest::Flush)
        .await
        .unwrap();
    assert_eq!(bp_f1.seq, 1);

    // Second 90B file pushes server pendingBytes > 160B -> ResourceExhausted!
    fs::write(ws3.join("f2.txt"), vec![b'y'; 90]).unwrap();
    let bp_f2 = send_sync_request(&sock3, &SyncRequest::Flush)
        .await
        .unwrap();
    assert!(bp_f2.ok);
    assert_eq!(
        bp_f2.seq, 1,
        "f2.txt must remain queued while maxPendingBytes is full"
    );

    // Snapshot via Query("status") clears server pendingBytes, allowing next tick to send f2.txt at seq=2!
    let _ = query_server_tree_and_status(&bp_srv.grpc_url, &ws_id3, 1).await;
    let bp_deadline = Instant::now() + Duration::from_millis(500);
    let mut recovered_seq = 1;
    while Instant::now() < bp_deadline {
        let ping = send_sync_request(&sock3, &SyncRequest::Ping).await.unwrap();
        if ping.seq == 2 {
            recovered_seq = ping.seq;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        recovered_seq, 2,
        "queued f2.txt must auto-flush on next tick after snapshot"
    );
    let (tree_bp, _) = query_server_tree_and_status(&bp_srv.grpc_url, &ws_id3, 2).await;
    assert_eq!(tree_bp, hash_workspace_git_tree_sha1(&ws3, true).unwrap());
    send_sync_request(&sock3, &SyncRequest::Shutdown)
        .await
        .unwrap();
    daemon3.join().await.unwrap();
}

#[tokio::test]
#[ignore = "requires JJ_SERVER_BIN"]
async fn echo_suppression_on_sync_apply() {
    let srv = RealServerProcess::spawn().expect("spawn real jj-server");
    let tmp = new_temp_dir("sync-echo-");
    let ws_dir = tmp.path().join("ws");
    let sock = tmp.path().join("sync.sock");
    let ws_id = open_test_workspace(&srv.grpc_url, "echo-repo").await;

    let daemon = spawn_daemon(DaemonConfig {
        workspace_dir: ws_dir.clone(),
        server_url: srv.grpc_url.clone(),
        workspace_id: ws_id.clone(),
        socket: sock.clone(),
        batch_ms: 20,
        batch_bytes: DEFAULT_BATCH_BYTES,
        rescan_on_start: false,
    })
    .await
    .unwrap();

    fs::write(ws_dir.join("local.txt"), b"initial local\n").unwrap();
    let f1 = send_sync_request(&sock, &SyncRequest::Flush).await.unwrap();
    assert_eq!(f1.seq, 1);

    // Apply creates files, executable, symlink, and modifies `local.txt` via IPC.
    let apply1_entries = vec![
        ChangeEntry {
            path: "local.txt".into(),
            kind: ChangeKind::File as i32,
            content: b"updated by server checkout\n".to_vec(),
            symlink_target: String::new(),
            executable: false,
            seq: 0,
        },
        ChangeEntry {
            path: "checked_out/sub/tool.sh".into(),
            kind: ChangeKind::Executable as i32,
            content: b"#!/bin/sh\nexit 0\n".to_vec(),
            symlink_target: String::new(),
            executable: true,
            seq: 0,
        },
        ChangeEntry {
            path: "checked_out/alias".into(),
            kind: ChangeKind::Symlink as i32,
            content: Vec::new(),
            symlink_target: "sub/tool.sh".into(),
            executable: false,
            seq: 0,
        },
    ];
    let wire1: Vec<WireChangeEntry> = apply1_entries.iter().map(WireChangeEntry::from).collect();
    let a1 = send_sync_request(&sock, &SyncRequest::Apply { changes: wire1 })
        .await
        .unwrap();
    assert!(a1.ok && a1.seq == 1);

    // Second Apply deletes symlink and modifies file.
    let apply2_entries = vec![
        ChangeEntry {
            path: "checked_out/alias".into(),
            kind: ChangeKind::Delete as i32,
            content: Vec::new(),
            symlink_target: String::new(),
            executable: false,
            seq: 0,
        },
        ChangeEntry {
            path: "checked_out/sub/readme.md".into(),
            kind: ChangeKind::File as i32,
            content: b"# Checked out\n".to_vec(),
            symlink_target: String::new(),
            executable: false,
            seq: 0,
        },
    ];
    let wire2: Vec<WireChangeEntry> = apply2_entries.iter().map(WireChangeEntry::from).collect();
    let a2 = send_sync_request(&sock, &SyncRequest::Apply { changes: wire2 })
        .await
        .unwrap();
    assert!(a2.ok && a2.seq == 1);

    // Wait across multiple 20ms ticks + explicit Flush: ZERO echo WriteChanges may occur!
    tokio::time::sleep(Duration::from_millis(80)).await;
    let f_after = send_sync_request(&sock, &SyncRequest::Flush).await.unwrap();
    assert!(f_after.ok);
    assert_eq!(
        f_after.seq, 1,
        "SyncRequest::Apply must NEVER echo changes back via WriteChanges"
    );

    // Verify a subsequent genuine local edit inside the applied directory IS streamed at seq=2!
    fs::write(
        ws_dir.join("checked_out/sub/readme.md"),
        b"# Genuine user edit\n",
    )
    .unwrap();
    let f_edit = send_sync_request(&sock, &SyncRequest::Flush).await.unwrap();
    assert_eq!(f_edit.seq, 2);

    send_sync_request(&sock, &SyncRequest::Shutdown)
        .await
        .unwrap();
    daemon.join().await.unwrap();
}

#[tokio::test]
#[ignore = "requires JJ_SERVER_BIN"]
async fn deterministic_1000_op_workspace_mutations_match_tree_every_100_ops() {
    let srv = RealServerProcess::spawn().expect("spawn real jj-server");
    let tmp = new_temp_dir("sync-mut-1000-");
    let ws_dir = tmp.path().join("ws");
    let sock = tmp.path().join("sync.sock");
    fs::create_dir_all(&ws_dir).unwrap();

    let ws_id = open_test_workspace(&srv.grpc_url, "mut-1000").await;
    let daemon = spawn_daemon(DaemonConfig {
        workspace_dir: ws_dir.clone(),
        server_url: srv.grpc_url.clone(),
        workspace_id: ws_id.clone(),
        socket: sock.clone(),
        batch_ms: DEFAULT_BATCH_MS,
        batch_bytes: DEFAULT_BATCH_BYTES,
        rescan_on_start: false,
    })
    .await
    .unwrap();

    for batch in 1u64..=10 {
        let seed = 20261126 + batch;
        apply_real_mutation_batch(&ws_dir, seed, 100);

        let flush_resp = send_sync_request(&sock, &SyncRequest::Flush).await.unwrap();
        assert!(
            flush_resp.ok,
            "batch {batch} Flush failed: {:?}",
            flush_resp.error
        );

        let (server_tree, _status_out) =
            query_server_tree_and_status(&srv.grpc_url, &ws_id, flush_resp.seq).await;
        let rust_tree = hash_workspace_git_tree_sha1(&ws_dir, false).unwrap();

        assert_eq!(
            server_tree, rust_tree,
            "batch {batch} ({} total ops): server Tree ID ({server_tree}) != local workspace tree ({rust_tree})",
            batch * 100
        );
    }

    send_sync_request(&sock, &SyncRequest::Shutdown)
        .await
        .unwrap();
    daemon.join().await.unwrap();
}

#[tokio::test]
#[ignore = "requires JJ_SERVER_BIN"]
async fn missed_inotify_events_recover_all_mutation_kinds_via_rescan_and_reject_simulate_overflow()
{
    let srv = RealServerProcess::spawn().expect("spawn real jj-server");
    let tmp = new_temp_dir("sync-rescan-all-");
    let ws_dir = tmp.path().join("ws");
    let sock = tmp.path().join("sync.sock");
    fs::create_dir_all(&ws_dir).unwrap();

    let ws_id = open_test_workspace(&srv.grpc_url, "rescan-repo").await;
    let daemon = spawn_daemon(DaemonConfig {
        workspace_dir: ws_dir.clone(),
        server_url: srv.grpc_url.clone(),
        workspace_id: ws_id.clone(),
        socket: sock.clone(),
        batch_ms: DEFAULT_BATCH_MS,
        batch_bytes: DEFAULT_BATCH_BYTES,
        rescan_on_start: false,
    })
    .await
    .unwrap();

    // Seed baseline files across nested dirs, executables, and symlinks.
    apply_real_mutation_batch(&ws_dir, 20269001, 100);
    fs::create_dir_all(ws_dir.join("manual/keep_or_move")).unwrap();
    fs::write(ws_dir.join("manual/to_delete.txt"), b"bye\n").unwrap();
    fs::write(ws_dir.join("manual/to_modify.txt"), b"before\n").unwrap();
    let chmod_file = ws_dir.join("manual/toggle.sh");
    fs::write(&chmod_file, b"#!/bin/sh\necho 1\n").unwrap();
    fs::set_permissions(&chmod_file, fs::Permissions::from_mode(0o644)).unwrap();
    fs::write(ws_dir.join("manual/keep_or_move/inside.txt"), b"inside\n").unwrap();
    symlink("to_modify.txt", ws_dir.join("manual/sym")).unwrap();

    let f0 = send_sync_request(&sock, &SyncRequest::Flush).await.unwrap();
    assert!(f0.ok);
    let (base_tree, _) = query_server_tree_and_status(&srv.grpc_url, &ws_id, f0.seq).await;
    assert_eq!(
        base_tree,
        hash_workspace_git_tree_sha1(&ws_dir, false).unwrap()
    );

    // Production daemon IPC must reject raw `simulate_overflow` wire payloads.
    {
        let stream = UnixStream::connect(&sock).await.unwrap();
        let (rd, mut wr) = stream.into_split();
        wr.write_all(b"{\"op\":\"simulate_overflow\"}\n")
            .await
            .unwrap();
        wr.shutdown().await.ok();
        let mut line = String::new();
        BufReader::new(rd).read_line(&mut line).await.unwrap();
        let resp: SyncResponse = serde_json::from_str(&line).unwrap();
        assert!(
            !resp.ok,
            "production daemon must reject simulate_overflow: {line}"
        );
    }

    // Detach watches to drop inotify events, mutate all 6 operation kinds, then recover via Rescan.
    daemon.detach_watches_for_test().await.unwrap();
    fs::write(ws_dir.join("manual/created_offline.txt"), b"new\n").unwrap();
    fs::write(
        ws_dir.join("manual/to_modify.txt"),
        b"after-modify-longer\n",
    )
    .unwrap();
    fs::remove_file(ws_dir.join("manual/to_delete.txt")).unwrap();
    fs::rename(
        ws_dir.join("manual/keep_or_move"),
        ws_dir.join("manual/renamed_dir"),
    )
    .unwrap();
    fs::set_permissions(&chmod_file, fs::Permissions::from_mode(0o755)).unwrap();
    fs::remove_file(ws_dir.join("manual/sym")).unwrap();
    symlink("../created_offline.txt", ws_dir.join("manual/sym")).unwrap();
    apply_real_mutation_batch(&ws_dir, 20269002, 120);

    let rescan = send_sync_request(&sock, &SyncRequest::Rescan)
        .await
        .unwrap();
    assert!(rescan.ok);

    // Apply additional mutations after rescan re-established watches.
    apply_real_mutation_batch(&ws_dir, 20269003, 80);

    tokio::time::sleep(Duration::from_millis(60)).await;
    let f_rec = send_sync_request(&sock, &SyncRequest::Flush).await.unwrap();
    assert!(f_rec.ok);

    let (server_tree, _) = query_server_tree_and_status(&srv.grpc_url, &ws_id, f_rec.seq).await;
    let rust_tree = hash_workspace_git_tree_sha1(&ws_dir, false).unwrap();
    assert_eq!(server_tree, rust_tree);

    send_sync_request(&sock, &SyncRequest::Shutdown)
        .await
        .unwrap();
    daemon.join().await.unwrap();
}

#[tokio::test]
#[ignore = "requires JJ_SERVER_BIN"]
async fn actor_resume_rescan_and_signals_recover_missed_edits() {
    let srv = RealServerProcess::spawn().expect("spawn real jj-server");
    let tmp = new_temp_dir("sync-resume-");

    // Part A: Explicit `SyncRequest::Rescan` and `SIGUSR1` after true zero-inotify-event offline edits.
    // Use `batch_ms: 5_000` here so the automatic >500ms tick jump detector doesn't pre-empt
    // the explicit `Rescan` / `SIGUSR1` triggers under parallel test load (Part B tests default 20ms jump).
    let ws1 = tmp.path().join("ws-rescan");
    let sock1 = tmp.path().join("sync-rescan.sock");
    fs::create_dir_all(&ws1).unwrap();
    let ws_id1 = open_test_workspace(&srv.grpc_url, "resume-ipc").await;

    let daemon1 = spawn_daemon(DaemonConfig {
        workspace_dir: ws1.clone(),
        server_url: srv.grpc_url.clone(),
        workspace_id: ws_id1.clone(),
        socket: sock1.clone(),
        batch_ms: 5_000,
        batch_bytes: DEFAULT_BATCH_BYTES,
        rescan_on_start: false,
    })
    .await
    .unwrap();

    apply_real_mutation_batch(&ws1, 20267001, 100);
    let f1 = send_sync_request(&sock1, &SyncRequest::Flush)
        .await
        .unwrap();
    assert!(f1.ok && f1.seq > 0);
    let seq_before_detach = f1.seq;

    // Detach all kernel watches to simulate snapshot/restore where edits happened offline.
    daemon1.detach_watches_for_test().await.unwrap();
    apply_real_mutation_batch(&ws1, 20267002, 100);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let ping_missed = send_sync_request(&sock1, &SyncRequest::Ping).await.unwrap();
    assert_eq!(
        ping_missed.seq, seq_before_detach,
        "offline edits with detached watches must be genuinely missed prior to Rescan"
    );

    let rescan_resp = send_sync_request(&sock1, &SyncRequest::Rescan)
        .await
        .unwrap();
    assert!(rescan_resp.ok && rescan_resp.seq > seq_before_detach);
    let (tree1, _) = query_server_tree_and_status(&srv.grpc_url, &ws_id1, rescan_resp.seq).await;
    assert_eq!(tree1, hash_workspace_git_tree_sha1(&ws1, false).unwrap());

    // Also verify `SIGUSR1` against detached watches in-process!
    let seq_before_usr1 = rescan_resp.seq;
    daemon1.detach_watches_for_test().await.unwrap();
    apply_real_mutation_batch(&ws1, 20267003, 100);
    unsafe {
        libc::raise(libc::SIGUSR1);
    }
    let usr1_deadline = Instant::now() + Duration::from_secs(1);
    while Instant::now() < usr1_deadline {
        let p = send_sync_request(&sock1, &SyncRequest::Ping).await.unwrap();
        if p.seq > seq_before_usr1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let f_usr1 = send_sync_request(&sock1, &SyncRequest::Flush)
        .await
        .unwrap();
    let (tree_usr1, _) = query_server_tree_and_status(&srv.grpc_url, &ws_id1, f_usr1.seq).await;
    assert_eq!(
        tree_usr1,
        hash_workspace_git_tree_sha1(&ws1, false).unwrap()
    );

    send_sync_request(&sock1, &SyncRequest::Shutdown)
        .await
        .unwrap();
    daemon1.join().await.unwrap();

    // Part B: Real `jj-sync` CLI binary subprocess suspended with `SIGSTOP` (>500ms wall-clock jump)
    // during an edit burst and resumed with `SIGCONT`!
    let ws2 = tmp.path().join("ws-proc");
    let sock2 = tmp.path().join("sync-proc.sock");
    fs::create_dir_all(&ws2).unwrap();
    let ws_id2 = open_test_workspace(&srv.grpc_url, "resume-proc").await;

    let sync_bin = PathBuf::from(env!("CARGO_BIN_EXE_jj-sync"));
    let mut child = Command::new(&sync_bin)
        .env("JJ_SERVER_ACTOR_TOKEN", test_actor_token())
        .arg("--workspace-dir")
        .arg(&ws2)
        .arg("--server")
        .arg(&srv.grpc_url)
        .arg("--workspace-id")
        .arg(&ws_id2)
        .arg("--socket")
        .arg(&sock2)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn jj-sync binary");

    let ready_deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < ready_deadline {
        if let Ok(resp) = send_sync_request(&sock2, &SyncRequest::Ping).await {
            if resp.ok {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    apply_real_mutation_batch(&ws2, 20268001, 80);
    let f_pre = send_sync_request(&sock2, &SyncRequest::Flush)
        .await
        .unwrap();
    assert!(f_pre.ok);

    let pid = child.id() as libc::pid_t;
    unsafe {
        assert_eq!(libc::kill(pid, libc::SIGSTOP), 0);
    }
    apply_real_mutation_batch(&ws2, 20268002, 100);
    // Sleep >500ms while stopped so both SIGCONT and >500ms wall-clock jump detection trigger.
    tokio::time::sleep(Duration::from_millis(550)).await;
    unsafe {
        assert_eq!(libc::kill(pid, libc::SIGCONT), 0);
    }

    // Wait for automatic post-resume rescan & flush without manually sending Rescan!
    let resume_deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < resume_deadline {
        if let Ok(p) = send_sync_request(&sock2, &SyncRequest::Ping).await {
            if p.seq > f_pre.seq {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let f_post = send_sync_request(&sock2, &SyncRequest::Flush)
        .await
        .unwrap();
    assert!(f_post.ok && f_post.seq > f_pre.seq);
    let (tree2, _) = query_server_tree_and_status(&srv.grpc_url, &ws_id2, f_post.seq).await;
    assert_eq!(tree2, hash_workspace_git_tree_sha1(&ws2, false).unwrap());

    let shut2 = send_sync_request(&sock2, &SyncRequest::Shutdown)
        .await
        .unwrap();
    assert!(shut2.ok);
    let exit_status = child.wait().expect("wait jj-sync child");
    assert!(exit_status.success(), "jj-sync exited with {exit_status}");
    assert!(!sock2.exists(), "socket file must be unlinked on Shutdown");
}
