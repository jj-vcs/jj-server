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

use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use jj_client_common::ipc::{send_sync_request, SyncRequest};
use jj_client_common::test_support::{free_local_port, isolated_temp_root, RealServerProcess};
use jj_client_common::tree::hash_workspace_git_tree_sha1;
use jj_client_common::workspace::WorkspaceMeta;
use jjserver_proto::jjserver::build::v1::{
    builds_server::{Builds, BuildsServer},
    BuildRequest, BuildResponse, BuildStats, TargetResult, TargetStatus, TestRequest, TestResponse,
    WarmRequest, WarmResponse,
};
use jjserver_proto::jjserver::v1::{
    action, provenance_client::ProvenanceClient, workspaces_client::WorkspacesClient, Action,
    AssociationType, ChangeEntry, ChangeKind, CommitAction, ContextType,
    GetCommitProvenanceRequest, OpenWorkspaceRequest, QueryRequest, RunActionsRequest,
    WriteChangesRequest,
};
use serde_json::Value;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tonic::{Request, Response, Status};

fn temp_test_dir(prefix: &str) -> TempDir {
    let root = isolated_temp_root();
    fs::create_dir_all(&root).expect("create isolated temp root");
    tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in(root)
        .expect("create tempdir")
}

fn jj_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_jj-lite"))
}

fn ensure_test_actor_token() {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        if std::env::var_os("JJ_SERVER_ACTOR_TOKEN").is_none() {
            std::env::set_var("JJ_SERVER_ACTOR_TOKEN", "placeholder");
        }
    });
}

fn test_actor_token() -> String {
    ensure_test_actor_token();
    std::env::var("JJ_SERVER_ACTOR_TOKEN")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "placeholder".to_string())
}

fn jj_cmd() -> Command {
    let mut cmd = Command::new(jj_bin());
    cmd.env("JJ_SERVER_ACTOR_TOKEN", test_actor_token());
    cmd
}

/// Writes a self-contained Python mock `jj-sync` daemon script in `dir` that implements
/// the Unix socket IPC protocol (`ping`, `flush`, `apply`, `shutdown`) and records calls.
fn write_mock_sync_daemon(dir: &Path) -> PathBuf {
    let script_path = dir.join("mock-jj-sync.py");
    let script = r#"#!/usr/bin/env python3
import argparse
import base64
import json
import os
import socket
import sys

p = argparse.ArgumentParser()
p.add_argument("--workspace-dir", required=True)
p.add_argument("--server", required=True)
p.add_argument("--workspace-id", required=True)
p.add_argument("--socket", required=True)
args, _ = p.parse_known_args()

sock_path = args.socket
ws_dir = args.workspace_dir
os.makedirs(os.path.dirname(sock_path), exist_ok=True)
if os.path.exists(sock_path):
    os.unlink(sock_path)

srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
srv.bind(sock_path)
srv.listen(16)

seq = int(os.environ.get("MOCK_SYNC_SEQ", "0"))
log_path = sock_path + ".ops.jsonl"

def apply_entry(ent):
    rel = ent["path"]
    dst = os.path.join(ws_dir, rel)
    kind = ent.get("kind", 0)
    if kind == 4:
        if os.path.lexists(dst):
            os.unlink(dst)
        return
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    if os.path.lexists(dst):
        os.unlink(dst)
    if kind == 3:
        os.symlink(ent.get("symlink_target", ""), dst)
    else:
        raw = base64.b64decode(ent.get("content_b64", ""))
        with open(dst, "wb") as fh:
            fh.write(raw)
        is_exec = (kind == 2) or bool(ent.get("executable", False))
        os.chmod(dst, 0o755 if is_exec else 0o644)

while True:
    conn, _ = srv.accept()
    with conn:
        data = b""
        while not data.endswith(b"\n"):
            chunk = conn.recv(65536)
            if not chunk:
                break
            data += chunk
        if not data:
            continue
        req = json.loads(data.decode("utf-8"))
        op = req.get("op")
        with open(log_path, "a", encoding="utf-8") as lfh:
            lfh.write(json.dumps({"op": op, "count": len(req.get("changes", []))}) + "\n")
        if op == "ping":
            conn.sendall((json.dumps({"ok": True, "seq": seq}) + "\n").encode("utf-8"))
        elif op == "flush":
            conn.sendall((json.dumps({"ok": True, "seq": seq}) + "\n").encode("utf-8"))
        elif op == "apply":
            for ent in req.get("changes", []):
                apply_entry(ent)
            conn.sendall((json.dumps({"ok": True, "seq": seq}) + "\n").encode("utf-8"))
        elif op == "shutdown":
            conn.sendall((json.dumps({"ok": True, "seq": seq}) + "\n").encode("utf-8"))
            break
        else:
            conn.sendall((json.dumps({"ok": True, "seq": seq}) + "\n").encode("utf-8"))

srv.close()
if os.path.exists(sock_path):
    os.unlink(sock_path)
"#;
    fs::write(&script_path, script).expect("write mock sync script");
    fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755))
        .expect("chmod mock sync script");
    script_path
}

struct TestBuildsService;

#[tonic::async_trait]
impl Builds for TestBuildsService {
    async fn warm(&self, _req: Request<WarmRequest>) -> Result<Response<WarmResponse>, Status> {
        Err(Status::unimplemented("not used"))
    }

    async fn test(&self, req: Request<TestRequest>) -> Result<Response<TestResponse>, Status> {
        let inner = req.into_inner();
        let results = inner
            .targets
            .into_iter()
            .map(|t| {
                let pass = !t.contains("broken");
                TargetResult {
                    target: t,
                    status: if pass {
                        TargetStatus::Passed as i32
                    } else {
                        TargetStatus::Failed as i32
                    },
                    passed: pass,
                    duration_ms: 17,
                    log_excerpt: if pass {
                        String::new()
                    } else {
                        "AssertionError: expected 100 == 99".to_string()
                    },
                }
            })
            .collect::<Vec<_>>();
        let all_passed = results.iter().all(|r| r.passed);
        Ok(Response::new(TestResponse {
            passed: all_passed,
            target_results: results,
            invocation_id: "inv-fail-check-01".to_string(),
            portal_url: "http://bazel-build-portal.local/bazel-invocations/inv-fail-check-01"
                .to_string(),
            duration_ms: 34,
            stats: Some(BuildStats {
                total_actions: 4,
                remote_cache_hits: 3,
                remote_executions: 1,
                local_executions: 0,
                server_pid: 4242,
                packages_loaded: 3,
            }),
            warm_tag_used: "bazel-warm-deadbeef1234".to_string(),
        }))
    }

    async fn build(&self, _req: Request<BuildRequest>) -> Result<Response<BuildResponse>, Status> {
        Err(Status::unimplemented("not used"))
    }
}

#[tokio::test]
#[ignore = "requires JJ_SERVER_BIN"]
async fn server_init_materializes_base_tree_saves_metadata_and_spawns_sync() {
    ensure_test_actor_token();
    let server = RealServerProcess::spawn().expect("spawn real jj-server");
    let tmp = temp_test_dir("server-init-");

    // Seed a base commit on real jj-server containing regular, executable, and symlink entries.
    let ws_ch = jj_lite::rpc::authed_channel(&server.grpc_url)
        .await
        .expect("connect real jj-server");
    let mut ws_client = WorkspacesClient::new(ws_ch);
    let seed_open = ws_client
        .open_workspace(OpenWorkspaceRequest {
            project_id: "proj-init".into(),
            repo_id: "seed-repo".into(),
            name: "default".into(),
            base_commit_id: String::new(),
        })
        .await
        .expect("open seed workspace")
        .into_inner();

    ws_client
        .write_changes(WriteChangesRequest {
            workspace_id: seed_open.workspace_id.clone(),
            first_seq: 1,
            changes: vec![
                ChangeEntry {
                    path: "README.md".into(),
                    kind: ChangeKind::File as i32,
                    content: b"# Shop Monorepo\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 1,
                },
                ChangeEntry {
                    path: "scripts/check.sh".into(),
                    kind: ChangeKind::Executable as i32,
                    content: b"#!/bin/sh\nexit 0\n".to_vec(),
                    symlink_target: String::new(),
                    executable: true,
                    seq: 2,
                },
                ChangeEntry {
                    path: "latest-readme".into(),
                    kind: ChangeKind::Symlink as i32,
                    content: Vec::new(),
                    symlink_target: "README.md".into(),
                    executable: false,
                    seq: 3,
                },
            ],
        })
        .await
        .expect("seed write_changes");

    let commit_resp = ws_client
        .run_actions(RunActionsRequest {
            workspace_id: seed_open.workspace_id,
            min_seq: 3,
            actions: vec![Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: "seed base".into(),
                    paths: vec![],
                })),
            }],
        })
        .await
        .expect("seed commit")
        .into_inner();
    let base_commit = commit_resp.created_commit_id;
    assert_eq!(base_commit.len(), 40);

    // Prepare mock jj-sync and run `jj server init` WITH non-root sync_sock fallback
    // (no --sync-sock and no JJ_SERVER_SYNC_SOCK -> falls back to <ws>/.jj/sync.sock on workstations).
    let mock_sync = write_mock_sync_daemon(tmp.path());
    let ws_dir = tmp.path().join("actor-ws");

    let out = jj_cmd()
        .args([
            "server",
            "init",
            "--server",
            &server.grpc_url,
            "--project",
            "proj-init",
            "--repo",
            "actor-1",
            "--base",
            &base_commit,
        ])
        .arg(&ws_dir)
        .env("JJ_SYNC_BIN", &mock_sync)
        .env_remove("JJ_SERVER_SYNC_BIN")
        .env_remove("JJ_SERVER_SYNC_SOCK")
        .output()
        .expect("run jj server init");

    assert!(
        out.status.success(),
        "jj server init failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );

    assert_eq!(
        fs::read_to_string(ws_dir.join("README.md")).unwrap(),
        "# Shop Monorepo\n"
    );
    let exec_mode = fs::metadata(ws_dir.join("scripts/check.sh"))
        .unwrap()
        .permissions()
        .mode();
    assert_ne!(exec_mode & 0o111, 0, "executable bit must be materialized");
    assert_eq!(
        fs::read_link(ws_dir.join("latest-readme")).unwrap(),
        PathBuf::from("README.md")
    );

    let meta = WorkspaceMeta::load(&ws_dir).expect("load .jj/jj-server.json");
    assert_eq!(meta.project_id, "proj-init");
    assert_eq!(meta.repo_id, "actor-1");
    assert_eq!(meta.workspace_id, "actor-1/default");
    assert_eq!(
        meta.tree_id,
        hash_workspace_git_tree_sha1(&ws_dir, true).unwrap()
    );

    // Verify sync daemon is live and responds to Ping on meta.effective_sync_sock().
    let sock_path = meta.effective_sync_sock();
    let ping = send_sync_request(&sock_path, &SyncRequest::Ping)
        .await
        .expect("ping spawned sync daemon");
    assert!(ping.ok);

    let _ = send_sync_request(&sock_path, &SyncRequest::Shutdown).await;
}

#[tokio::test]
#[ignore = "requires JJ_SERVER_BIN"]
async fn server_materialize_preserves_unchanged_inodes_mtime_and_skips_oplog() {
    ensure_test_actor_token();
    let server = RealServerProcess::spawn().expect("spawn real jj-server");
    let tmp = temp_test_dir("server-mat-");

    let ws_ch = jj_lite::rpc::authed_channel(&server.grpc_url)
        .await
        .expect("connect real jj-server");
    let mut ws_client = WorkspacesClient::new(ws_ch);
    let seed = ws_client
        .open_workspace(OpenWorkspaceRequest {
            project_id: "proj-mat".into(),
            repo_id: "repo-mat".into(),
            name: "seed".into(),
            base_commit_id: String::new(),
        })
        .await
        .unwrap()
        .into_inner();

    // Commit c1: keep.txt + modify.txt + remove.txt
    ws_client
        .write_changes(WriteChangesRequest {
            workspace_id: seed.workspace_id.clone(),
            first_seq: 1,
            changes: vec![
                ChangeEntry {
                    path: "keep.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: b"immutable content\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 1,
                },
                ChangeEntry {
                    path: "modify.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: b"version 1\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 2,
                },
                ChangeEntry {
                    path: "remove.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: b"delete me\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 3,
                },
            ],
        })
        .await
        .unwrap();
    let c1 = ws_client
        .run_actions(RunActionsRequest {
            workspace_id: seed.workspace_id.clone(),
            min_seq: 3,
            actions: vec![Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: "c1".into(),
                    paths: vec![],
                })),
            }],
        })
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;

    // Commit c2: modify.txt updated, remove.txt deleted, added/new.txt created, keep.txt untouched!
    ws_client
        .write_changes(WriteChangesRequest {
            workspace_id: seed.workspace_id.clone(),
            first_seq: 4,
            changes: vec![
                ChangeEntry {
                    path: "modify.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: b"version 2\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 4,
                },
                ChangeEntry {
                    path: "remove.txt".into(),
                    kind: ChangeKind::Delete as i32,
                    content: Vec::new(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 5,
                },
                ChangeEntry {
                    path: "added/new.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: b"brand new\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 6,
                },
            ],
        })
        .await
        .unwrap();
    let c2 = ws_client
        .run_actions(RunActionsRequest {
            workspace_id: seed.workspace_id.clone(),
            min_seq: 6,
            actions: vec![Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: "c2".into(),
                    paths: vec![],
                })),
            }],
        })
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;

    // Initialize builder workspace on c1 (--no-sync).
    let ws_dir = tmp.path().join("builder");
    let sock_path = tmp.path().join("builder.sock");
    let init_out = jj_cmd()
        .args([
            "server",
            "init",
            "--no-sync",
            "--server",
            &server.grpc_url,
            "--project",
            "proj-mat",
            "--repo",
            "repo-mat",
            "--name",
            "builder",
            "--base",
            &c1,
            "--sync-sock",
        ])
        .arg(&sock_path)
        .arg(&ws_dir)
        .output()
        .expect("init builder ws");
    assert!(init_out.status.success());

    let keep_before = fs::metadata(ws_dir.join("keep.txt")).expect("stat keep.txt before");
    let ino_before = keep_before.ino();
    let mtime_before = (keep_before.mtime(), keep_before.mtime_nsec());

    let oplog_before = ws_client
        .query(QueryRequest {
            workspace_id: "repo-mat/builder".into(),
            min_seq: 0,
            command: "op log".into(),
            args: vec![],
            max_bytes: 16384,
        })
        .await
        .unwrap()
        .into_inner()
        .output;
    let op_lines_before = oplog_before.lines().count();

    // Sleep briefly so any accidental rewrite of keep.txt would advance mtime_nsec.
    tokio::time::sleep(Duration::from_millis(25)).await;

    let mat_out = jj_cmd()
        .args(["server", "materialize", &c2])
        .current_dir(&ws_dir)
        .output()
        .expect("run jj server materialize");
    assert!(
        mat_out.status.success(),
        "materialize failed: {}",
        String::from_utf8_lossy(&mat_out.stderr)
    );

    // 1. Unchanged file must keep exact inode and mtime!
    let keep_after = fs::metadata(ws_dir.join("keep.txt")).expect("stat keep.txt after");
    assert_eq!(
        keep_after.ino(),
        ino_before,
        "keep.txt inode must not change"
    );
    assert_eq!(
        (keep_after.mtime(), keep_after.mtime_nsec()),
        mtime_before,
        "keep.txt mtime must not change"
    );

    // 2. Changed, deleted, and added paths must reflect c2!
    assert_eq!(
        fs::read_to_string(ws_dir.join("modify.txt")).unwrap(),
        "version 2\n"
    );
    assert!(!ws_dir.join("remove.txt").exists());
    assert_eq!(
        fs::read_to_string(ws_dir.join("added/new.txt")).unwrap(),
        "brand new\n"
    );

    // 3. Metadata tree_id matches workspace Git SHA-1 tree!
    let updated_meta = WorkspaceMeta::load(&ws_dir).unwrap();
    let disk_tree = hash_workspace_git_tree_sha1(&ws_dir, true).unwrap();
    assert_eq!(updated_meta.tree_id, disk_tree);

    // 4. Operation log count on server is completely unchanged!
    let oplog_after = ws_client
        .query(QueryRequest {
            workspace_id: "repo-mat/builder".into(),
            min_seq: 0,
            command: "op log".into(),
            args: vec![],
            max_bytes: 16384,
        })
        .await
        .unwrap()
        .into_inner()
        .output;
    assert_eq!(
        oplog_after.lines().count(),
        op_lines_before,
        "materialize must not record any server operation"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires JJ_SERVER_BIN"]
async fn server_test_flushes_resolves_emits_json_and_maps_pass_fail_exit_codes() {
    ensure_test_actor_token();
    let server = RealServerProcess::spawn().expect("spawn real jj-server");
    let tmp = temp_test_dir("server-test-");

    let ws_ch = jj_lite::rpc::authed_channel(&server.grpc_url)
        .await
        .unwrap();
    let mut ws_client = WorkspacesClient::new(ws_ch);

    let ws_dir = tmp.path().join("ws");
    let sock_path = tmp.path().join("sync.sock");
    let mock_sync = write_mock_sync_daemon(tmp.path());

    // Spawn mock sync expecting seq=1 via env, and seed seq=1 on real jj-server so min_seq=1
    // succeeds.
    let init_out = jj_cmd()
        .args([
            "server",
            "init",
            "--no-sync",
            "--server",
            &server.grpc_url,
            "--project",
            "proj-test",
            "--repo",
            "repo-test",
            "--sync-sock",
        ])
        .arg(&sock_path)
        .arg(&ws_dir)
        .output()
        .unwrap();
    assert!(init_out.status.success());

    ws_client
        .write_changes(WriteChangesRequest {
            workspace_id: "repo-test/default".into(),
            first_seq: 1,
            changes: vec![ChangeEntry {
                path: "shop/currency/currency.py".into(),
                kind: ChangeKind::File as i32,
                content: b"def format_price(c, code): return f'{code} {c}'\n".to_vec(),
                symlink_target: String::new(),
                executable: false,
                seq: 1,
            }],
        })
        .await
        .unwrap();

    let commit_resp = ws_client
        .run_actions(RunActionsRequest {
            workspace_id: "repo-test/default".into(),
            min_seq: 1,
            actions: vec![Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: "t01: Add currency".into(),
                    paths: vec![],
                })),
            }],
        })
        .await
        .unwrap()
        .into_inner();
    let expected_commit = commit_resp.created_commit_id;

    // Launch mock sync daemon reporting seq=1 to verify `jj server test` calls `flush`.
    let mut sync_child = Command::new(&mock_sync)
        .args([
            "--workspace-dir",
            ws_dir.to_str().unwrap(),
            "--server",
            &server.grpc_url,
            "--workspace-id",
            "repo-test/default",
            "--socket",
            sock_path.to_str().unwrap(),
        ])
        .env("MOCK_SYNC_SEQ", "1")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    for _ in 0..50 {
        if send_sync_request(&sock_path, &SyncRequest::Ping)
            .await
            .is_ok()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // Start in-process BuildsServer for `jj server test` (real jj-server serves Workspaces only).
    let builds_port = free_local_port().unwrap();
    let builds_addr = format!("127.0.0.1:{builds_port}");
    let listener = TcpListener::bind(&builds_addr).await.unwrap();
    let incoming = tokio_stream_wrappers_tcp(listener);
    let srv_handle = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(BuildsServer::new(TestBuildsService))
            .serve_with_incoming(incoming)
            .await;
    });

    // 1. Passing `jj server test @- //shop/currency:currency_test`: exit 0!
    let pass_out = jj_cmd()
        .args(["server", "test", "@-", "//shop/currency:currency_test"])
        .current_dir(&ws_dir)
        .env("JJ_SERVER_BUILD", format!("http://{builds_addr}"))
        .output()
        .expect("run passing jj server test");
    assert_eq!(pass_out.status.code(), Some(0));

    let stdout_str = String::from_utf8(pass_out.stdout).unwrap();
    let lines: Vec<&str> = stdout_str.lines().collect();
    assert_eq!(
        lines.len(),
        1,
        "jj server test must emit exactly ONE JSON line"
    );
    let parsed: Value = serde_json::from_str(lines[0]).expect("parse JSON line");
    assert_eq!(parsed["passed"], Value::Bool(true));
    assert_eq!(parsed["commit"], Value::String(expected_commit.clone()));
    assert!(!parsed["invocation_id"].as_str().unwrap().is_empty());
    assert!(!parsed["portal_url"].as_str().unwrap().is_empty());
    assert!(parsed["duration_ms"].as_i64().unwrap() >= 1);
    assert!(!parsed["warm_tag_used"].as_str().unwrap().is_empty());
    assert!(parsed["stats"].is_object());
    assert!(parsed["stats"]["server_pid"].is_i64());
    assert!(parsed["stats"]["packages_loaded"].is_i64());
    assert_eq!(parsed["target_results"].as_array().unwrap().len(), 1);
    assert_eq!(
        parsed["target_results"][0]["target"],
        "//shop/currency:currency_test"
    );

    // Verify flush was invoked on the sync socket!
    let ops_log = fs::read_to_string(format!("{}.ops.jsonl", sock_path.display())).unwrap();
    assert!(
        ops_log.contains(r#""op": "flush""#),
        "jj server test must flush jj-sync before resolving revision"
    );

    // 2. Failing target via in-process BuildsServer: must emit JSON and exit with code 1!
    let fail_out = jj_cmd()
        .args([
            "server",
            "test",
            "@-",
            "//shop/currency:currency_test",
            "//shop/broken:broken_test",
        ])
        .current_dir(&ws_dir)
        .env("JJ_SERVER_BUILD", format!("http://{builds_addr}"))
        .output()
        .expect("run failing jj server test");
    assert_eq!(
        fail_out.status.code(),
        Some(1),
        "failing target must exit with code 1"
    );
    let fail_json: Value =
        serde_json::from_str(String::from_utf8_lossy(&fail_out.stdout).trim()).unwrap();
    assert_eq!(fail_json["passed"], Value::Bool(false));
    assert_eq!(fail_json["commit"], Value::String(expected_commit));
    assert_eq!(fail_json["stats"]["server_pid"].as_i64(), Some(4242));
    assert_eq!(fail_json["stats"]["packages_loaded"].as_i64(), Some(3));
    assert_eq!(fail_json["target_results"].as_array().unwrap().len(), 2);

    srv_handle.abort();
    let _ = send_sync_request(&sock_path, &SyncRequest::Shutdown).await;
    let _ = sync_child.wait();
}

/// Minimal `Stream` adapter over `tokio::net::TcpListener` without requiring `tokio-stream`.
fn tokio_stream_wrappers_tcp(
    listener: TcpListener,
) -> impl futures_core_stream_compat::Stream<Item = std::io::Result<tokio::net::TcpStream>> {
    futures_core_stream_compat::TcpIncoming { listener }
}

mod futures_core_stream_compat {
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::net::{TcpListener, TcpStream};

    // Re-export tonic's transitive Stream trait via poll_accept.
    pub use tonic::codegen::tokio_stream::Stream;

    pub struct TcpIncoming {
        pub listener: TcpListener,
    }

    impl Stream for TcpIncoming {
        type Item = std::io::Result<TcpStream>;

        fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            match self.get_mut().listener.poll_accept(cx) {
                Poll::Ready(Ok((stream, _))) => Poll::Ready(Some(Ok(stream))),
                Poll::Ready(Err(e)) => Poll::Ready(Some(Err(e))),
                Poll::Pending => Poll::Pending,
            }
        }
    }
}

#[tokio::test]
#[ignore = "requires TEST_JJ_SERVER_META (live jj-meta)"]
async fn server_record_provenance_populates_contexts_and_lineage_edges() {
    ensure_test_actor_token();
    let meta_url = std::env::var("TEST_JJ_SERVER_META")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .expect("TEST_JJ_SERVER_META must be set to a live jj-meta gRPC endpoint");
    let commit_id = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678";
    let prompt_sha = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    let rec_out = jj_cmd()
        .args([
            "server",
            "record-provenance",
            "--meta",
            &meta_url,
            "--project",
            "demo-workload",
            "--repo",
            "demo-workload-t01",
            "--commit",
            commit_id,
            "--task",
            "t01",
            "--prompt-sha256",
            prompt_sha,
            "--prompt-json",
            r#"{"task_id":"t01","title":"Add currency"}"#,
            "--trajectory-json",
            r#"{"steps":4,"tests_passed":true}"#,
            "--actor-sub",
            "actor/jj-server-agents/t01",
            "--actor-uid",
            "uid-actor-t01",
        ])
        .output()
        .expect("run jj server record-provenance");
    assert!(
        rec_out.status.success(),
        "record-provenance failed: {}",
        String::from_utf8_lossy(&rec_out.stderr)
    );

    let meta_ch = jj_lite::rpc::authed_channel(&meta_url).await.unwrap();
    let mut prov_client = ProvenanceClient::new(meta_ch);
    let graph = prov_client
        .get_commit_provenance(GetCommitProvenanceRequest {
            project_id: "demo-workload".into(),
            commit_id: commit_id.into(),
            include_payloads: true,
        })
        .await
        .unwrap()
        .into_inner();

    let commit_uri = format!("projects/demo-workload/commits/{commit_id}");
    assert_eq!(graph.entity_uri, commit_uri);
    assert!(graph
        .contexts
        .iter()
        .any(|c| c.context_type == ContextType::AgentPrompt as i32 && c.fingerprint == prompt_sha));
    assert!(graph
        .contexts
        .iter()
        .any(|c| c.context_type == ContextType::AgentTrajectory as i32));
    assert!(graph.associations.iter().any(|a| {
        a.source_uri == commit_uri
            && a.target_uri == "tasks/t01"
            && a.association_type == AssociationType::AuthoredBy as i32
    }));
    assert!(graph.associations.iter().any(|a| {
        a.source_uri == "tasks/t01"
            && a.target_uri == "actors/uid-actor-t01"
            && a.association_type == AssociationType::ExecutedBy as i32
    }));

    // Also verify `jj server get-provenance` JSON output matches.
    let get_out = jj_cmd()
        .args([
            "server",
            "get-provenance",
            "--meta",
            &meta_url,
            "--project",
            "demo-workload",
            "--commit",
            commit_id,
        ])
        .output()
        .unwrap();
    assert!(get_out.status.success());
    let get_json: Value = serde_json::from_slice(&get_out.stdout).unwrap();
    assert_eq!(get_json["entity_uri"], commit_uri);
    assert_eq!(get_json["associations"].as_array().unwrap().len(), 2);
}
