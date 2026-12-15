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
use std::net::TcpStream;
use std::os::unix::fs::{symlink, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use jj_client_common::test_support::{free_local_port, isolated_temp_root};
use jjserver_proto::commit_store::backend::{
    self as pb_backend, tree_value, Commit, ReadCommitRequest, Signature, Timestamp, TreeEntry,
    TreeValue, WriteCommitRequest, WriteFileRequest, WriteTreeRequest,
};
use jjserver_proto::jjserver::v1::{
    action, Action, BookmarkSetAction, ChangeEntry, ChangeKind, CommitAction, MergeAction,
    NewAction, OpenWorkspaceRequest, RunActionsRequest, WriteChangesRequest,
};
use serde_json::Value;
use tempfile::TempDir;

fn temp_test_dir(prefix: &str) -> TempDir {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let root = env::var("TMPDIR")
        .ok()
        .map(PathBuf::from)
        .filter(|p| p.is_absolute() && !p.starts_with(&manifest_dir))
        .unwrap_or_else(isolated_temp_root);
    fs::create_dir_all(&root).expect("create isolated temp root");
    tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in(root)
        .expect("create tempdir")
}

fn jj_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_jj-lite"))
}

/// Locates (via `JJ_SERVER_BIN`) or compiles the real `jj-server` binary.
fn ensure_real_jj_server_bin() -> PathBuf {
    static BIN: OnceLock<PathBuf> = OnceLock::new();
    BIN.get_or_init(|| {
        if let Ok(explicit) = env::var("JJ_SERVER_BIN") {
            let p = PathBuf::from(explicit.trim());
            assert!(
                p.is_file(),
                "JJ_SERVER_BIN={} does not point to an existing file",
                p.display()
            );
            return p;
        }

        let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let server_manifest = manifest_dir
            .parent()
            .and_then(Path::parent)
            .map(|r| r.join("jj-server/Cargo.toml"))
            .expect("locate jj-server/Cargo.toml relative to client/jj-lite");
        assert!(
            server_manifest.is_file(),
            "jj-server manifest not found at {} (set JJ_SERVER_BIN if testing client standalone)",
            server_manifest.display()
        );

        let build_target_dir = env::var("CARGO_TARGET_DIR")
            .ok()
            .map(PathBuf::from)
            .filter(|p| p.is_absolute() && !p.starts_with(&manifest_dir))
            .map(|td| td.join("jj-server-it"))
            .unwrap_or_else(|| {
                env::var("TMPDIR")
                    .ok()
                    .map(PathBuf::from)
                    .filter(|p| p.is_absolute() && !p.starts_with(&manifest_dir))
                    .unwrap_or_else(isolated_temp_root)
                    .join("jj-server-it-target")
            });
        fs::create_dir_all(&build_target_dir).expect("create jj-server build target dir");

        let run_cargo_build = |offline: bool| {
            let mut cmd = Command::new("cargo");
            cmd.arg("build")
                .arg("--locked")
                .arg("--ignore-rust-version")
                .arg("--manifest-path")
                .arg(&server_manifest)
                .arg("--bin")
                .arg("jj-server")
                .env("CARGO_TARGET_DIR", &build_target_dir);
            if offline {
                cmd.arg("--offline");
            }
            cmd.status().expect("spawn cargo build for jj-server")
        };

        let forced_offline = env::var("CARGO_NET_OFFLINE")
            .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(false);
        let status = if forced_offline {
            run_cargo_build(true)
        } else {
            let offline_status = run_cargo_build(true);
            if offline_status.success() {
                offline_status
            } else {
                run_cargo_build(false)
            }
        };
        assert!(
            status.success(),
            "cargo build --bin jj-server failed: {status}"
        );

        let built = build_target_dir.join("debug/jj-server");
        assert!(
            built.is_file(),
            "expected built jj-server at {}",
            built.display()
        );
        built
    })
    .clone()
}

struct RealJjServerProcess {
    child: Child,
    _index_dir: TempDir,
    grpc_url: String,
    _admin_url: String,
}

impl RealJjServerProcess {
    fn spawn(auth_mode: &str) -> Self {
        let bin = ensure_real_jj_server_bin();
        let grpc_port = free_local_port().expect("free grpc port");
        let admin_port = free_local_port().expect("free admin port");
        let index_dir = temp_test_dir("real-jj-srv-idx-");

        let grpc_addr = format!("127.0.0.1:{grpc_port}");
        let admin_addr = format!("127.0.0.1:{admin_port}");
        let stderr_path = index_dir.path().join("jj-server.stderr.log");
        let stderr_file = fs::File::create(&stderr_path).expect("create jj-server stderr log");

        let child = Command::new(&bin)
            .args([
                "--host",
                "127.0.0.1",
                "--grpc-port",
                &grpc_port.to_string(),
                "--admin-port",
                &admin_port.to_string(),
                "--store-backend",
                "memory",
                "--auth-mode",
                auth_mode,
                "--index-cache-dir",
            ])
            .arg(index_dir.path())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(stderr_file))
            .spawn()
            .unwrap_or_else(|e| panic!("spawn real jj-server {}: {e}", bin.display()));

        let mut proc = Self {
            child,
            _index_dir: index_dir,
            grpc_url: format!("http://{grpc_addr}"),
            _admin_url: format!("http://{admin_addr}"),
        };

        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if TcpStream::connect(&grpc_addr).is_ok() && TcpStream::connect(&admin_addr).is_ok() {
                return proc;
            }
            if let Ok(Some(code)) = proc.child.try_wait() {
                let err_buf = fs::read_to_string(&stderr_path).unwrap_or_default();
                panic!("real jj-server exited prematurely ({code}): {err_buf}");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let err_buf = fs::read_to_string(&stderr_path).unwrap_or_default();
        panic!("timed out waiting for real jj-server on {grpc_addr}: {err_buf}");
    }
}

impl Drop for RealJjServerProcess {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn run_git(dir: &Path, args: &[&str], extra_env: &[(&str, &str)]) -> String {
    let mut cmd = Command::new("git");
    cmd.arg("-C")
        .arg(dir)
        .args(args)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_AUTHOR_NAME", "Ada Lovelace")
        .env("GIT_AUTHOR_EMAIL", "ada@example.com")
        .env("GIT_COMMITTER_NAME", "Ada Lovelace")
        .env("GIT_COMMITTER_EMAIL", "ada@example.com")
        .env("GIT_AUTHOR_DATE", "1700000000 +0000")
        .env("GIT_COMMITTER_DATE", "1700000000 +0000");
    for &(k, v) in extra_env {
        cmd.env(k, v);
    }
    let out = cmd
        .output()
        .unwrap_or_else(|e| panic!("spawn git {:?} in {}: {e}", args, dir.display()));
    assert!(
        out.status.success(),
        "git {:?} failed in {}:\nstdout={}\nstderr={}",
        args,
        dir.display(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).expect("git stdout utf8")
}

fn run_jj(args: &[&str], token: Option<&str>, token_file: Option<&Path>) -> Output {
    let mut cmd = Command::new(jj_bin());
    cmd.args(args)
        .env_remove("JJ_SERVER_ACTOR_TOKEN")
        .env_remove("JJ_SERVER_TOKEN_FILE")
        .env_remove("ATE_TRUST_BUNDLE")
        .env_remove("JJ_SERVER_URL")
        .env_remove("JJ_SERVER_PROJECT")
        .env_remove("JJ_SERVER_REPO");
    if let Some(tok) = token {
        cmd.env("JJ_SERVER_ACTOR_TOKEN", tok);
    }
    if let Some(tf) = token_file {
        cmd.env("JJ_SERVER_TOKEN_FILE", tf);
    }
    cmd.output().expect("spawn compiled jj binary")
}

/// Builds a real multi-commit Git repository containing:
/// - Root commit C1: tricky Git tree ordering (`foo-bar`, `foo.txt`, `foo/nested.txt`), executable
///   script (`scripts/run.sh`), symlink (`docs/latest -> ../README.md`)
/// - Commit C2 on main: modifies `README.md`, adds binary blob `deep/a/b/c/data.bin`, preserves
///   unchanged `scripts/run.sh`
/// - Side branch commit C3 off C1: adds `side/branch.txt`
/// - Merge commit C4 (parents C2, C3): merges `side` into `main`
struct SampleGitRepo {
    _tmp: TempDir,
    path: PathBuf,
    c1: String,
    c2: String,
    c3: String,
    merge_tip: String,
}

fn build_sample_git_repo() -> SampleGitRepo {
    let tmp = temp_test_dir("git-bridge-src-");
    let repo = tmp.path().join("src-repo");
    fs::create_dir_all(&repo).unwrap();

    run_git(&repo, &["init", "-b", "main"], &[]);

    // Commit 1: nested dirs, tricky sorting names, executable, symlink.
    fs::write(repo.join("README.md"), b"# JJ Server Git Bridge\nv1\n").unwrap();
    fs::write(repo.join("foo-bar"), b"dash-entry\n").unwrap();
    fs::write(repo.join("foo.txt"), b"dot-entry\n").unwrap();
    fs::create_dir_all(repo.join("foo")).unwrap();
    fs::write(repo.join("foo/nested.txt"), b"nested-dir-entry\n").unwrap();

    fs::create_dir_all(repo.join("scripts")).unwrap();
    let run_sh = repo.join("scripts/run.sh");
    fs::write(&run_sh, b"#!/bin/sh\nset -eu\necho hello-jj-server\n").unwrap();
    fs::set_permissions(&run_sh, fs::Permissions::from_mode(0o755)).unwrap();

    fs::create_dir_all(repo.join("docs")).unwrap();
    symlink("../README.md", repo.join("docs/latest")).unwrap();

    run_git(&repo, &["add", "."], &[]);
    run_git(
        &repo,
        &[
            "commit",
            "-m",
            "c1: initial tree with nested dirs, exec, and symlink",
        ],
        &[
            ("GIT_AUTHOR_DATE", "1700000100 +0000"),
            ("GIT_COMMITTER_DATE", "1700000100 +0000"),
        ],
    );
    let c1 = run_git(&repo, &["rev-parse", "HEAD"], &[])
        .trim()
        .to_string();

    // Commit 2 on main: edit README, add nested binary file, update symlink, keep scripts/run.sh.
    fs::write(repo.join("README.md"), b"# JJ Server Git Bridge\nv2\n").unwrap();
    fs::create_dir_all(repo.join("deep/a/b/c")).unwrap();
    let binary_payload: Vec<u8> = (0u8..=255u8).cycle().take(2048).collect();
    fs::write(repo.join("deep/a/b/c/data.bin"), &binary_payload).unwrap();
    fs::remove_file(repo.join("docs/latest")).unwrap();
    symlink("../foo/nested.txt", repo.join("docs/latest")).unwrap();

    run_git(&repo, &["add", "."], &[]);
    run_git(
        &repo,
        &[
            "commit",
            "-m",
            "c2: update README, binary blob, and symlink",
        ],
        &[
            ("GIT_AUTHOR_NAME", "Grace Hopper"),
            ("GIT_AUTHOR_EMAIL", "grace@example.com"),
            ("GIT_AUTHOR_DATE", "1700000200 -0700"),
            ("GIT_COMMITTER_DATE", "1700000250 +0530"),
        ],
    );
    let c2 = run_git(&repo, &["rev-parse", "HEAD"], &[])
        .trim()
        .to_string();

    // Commit 3 on side branch rooted at c1.
    run_git(&repo, &["checkout", "-b", "side", &c1], &[]);
    fs::create_dir_all(repo.join("side")).unwrap();
    fs::write(repo.join("side/branch.txt"), b"from side branch\n").unwrap();
    run_git(&repo, &["add", "."], &[]);
    run_git(
        &repo,
        &["commit", "-m", "c3: parallel side branch"],
        &[
            ("GIT_AUTHOR_DATE", "1700000300 +0000"),
            ("GIT_COMMITTER_DATE", "1700000300 +0000"),
        ],
    );
    let c3 = run_git(&repo, &["rev-parse", "HEAD"], &[])
        .trim()
        .to_string();

    // Commit 4: clean two-parent merge back onto main.
    run_git(&repo, &["checkout", "main"], &[]);
    run_git(
        &repo,
        &["merge", "--no-ff", "side", "-m", "c4: merge side into main"],
        &[
            ("GIT_AUTHOR_DATE", "1700000400 +0000"),
            ("GIT_COMMITTER_DATE", "1700000400 +0000"),
        ],
    );
    let merge_tip = run_git(&repo, &["rev-parse", "HEAD"], &[])
        .trim()
        .to_string();

    SampleGitRepo {
        _tmp: tmp,
        path: repo,
        c1,
        c2,
        c3,
        merge_tip,
    }
}

#[tokio::test]
async fn git_import_multi_commit_history_preserves_sha1_and_supports_open_workspace_and_query() {
    let srv = RealJjServerProcess::spawn("permissive");
    let sample = build_sample_git_repo();
    let work = temp_test_dir("git-import-ws-");
    let token_file = work.path().join("sa.token");
    fs::write(&token_file, "placeholder\n").unwrap();

    // 1. Import full multi-commit history using --token-file authentication.
    let import_out = run_jj(
        &[
            "server",
            "git-import",
            sample.path.to_str().unwrap(),
            "--server",
            &srv.grpc_url,
            "--project",
            "proj-import",
            "--repo",
            "repo-import",
            "--ref",
            "HEAD",
            "--bookmark",
            "main",
            "--token-file",
            token_file.to_str().unwrap(),
        ],
        None,
        None,
    );
    assert!(
        import_out.status.success(),
        "git-import failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&import_out.stdout),
        String::from_utf8_lossy(&import_out.stderr)
    );

    let summary: Value =
        serde_json::from_slice(&import_out.stdout).expect("parse git-import JSON summary");
    assert_eq!(summary["tip_commit_id"], sample.merge_tip);
    assert_eq!(summary["commits_total"], 4);
    assert_eq!(summary["commits_uploaded"], 4);
    assert_eq!(summary["commits_skipped"], 0);
    assert_eq!(summary["idempotent_noop"], false);

    // 2. Verify all 4 commits are persisted on real jj-server with exact 1:1 Git SHA-1 IDs and
    //    empty change_id in raw BackendService::ReadCommit proto.
    let ch = jj_lite::rpc::authed_channel_with_token_file(&srv.grpc_url, Some(&token_file))
        .await
        .unwrap();
    for expected_hex in [&sample.c1, &sample.c2, &sample.c3, &sample.merge_tip] {
        let cid_bytes = hex::decode(expected_hex).unwrap();
        let rc = jj_lite::rpc::backend_read_commit(
            &ch,
            ReadCommitRequest {
                repo_id: "repo-import".into(),
                commit_id: cid_bytes.clone(),
            },
        )
        .await
        .unwrap_or_else(|e| panic!("ReadCommit({expected_hex}) failed: {e}"));
        let commit = rc.commit.unwrap();
        assert_eq!(hex::encode(&commit.commit_id), *expected_hex);
        assert!(
            commit.change_id.is_empty(),
            "plain git commit {expected_hex} must preserve empty change_id for 1:1 SHA-1 parity"
        );
    }

    // 3. Open a jj-server workspace directly on the imported plain Git commit by its SHA-1 ID,
    //    verifying jj-server's OpenWorkspace + Checkout + Query succeed with zero panics!
    let ws_dir = work.path().join("ws");
    let init_out = run_jj(
        &[
            "server",
            "init",
            "--no-sync",
            "--server",
            &srv.grpc_url,
            "--project",
            "proj-import",
            "--repo",
            "repo-import",
            "--base",
            &sample.merge_tip,
            ws_dir.to_str().unwrap(),
        ],
        Some("placeholder"),
        None,
    );
    assert!(
        init_out.status.success(),
        "jj server init --base <git-sha1> failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&init_out.stdout),
        String::from_utf8_lossy(&init_out.stderr)
    );

    assert_eq!(
        fs::read_to_string(ws_dir.join("README.md")).unwrap(),
        "# JJ Server Git Bridge\nv2\n"
    );
    assert_eq!(
        fs::read_to_string(ws_dir.join("side/branch.txt")).unwrap(),
        "from side branch\n"
    );
    let exec_mode = fs::metadata(ws_dir.join("scripts/run.sh"))
        .unwrap()
        .permissions()
        .mode();
    assert_ne!(exec_mode & 0o111, 0, "executable bit must round-trip");
    assert_eq!(
        fs::read_link(ws_dir.join("docs/latest")).unwrap(),
        PathBuf::from("../foo/nested.txt")
    );
    let expected_bin: Vec<u8> = (0u8..=255u8).cycle().take(2048).collect();
    assert_eq!(
        fs::read(ws_dir.join("deep/a/b/c/data.bin")).unwrap(),
        expected_bin
    );

    // 4. Query `jj log -r ::main` on real jj-server to confirm bookmark + full ancestry are
    //    indexed!
    let log_out = run_jj(
        &[
            "-R",
            ws_dir.to_str().unwrap(),
            "log",
            "-r",
            "::main",
            "--no-graph",
            "-T",
            r#"commit_id ++ "\n""#,
        ],
        Some("placeholder"),
        None,
    );
    assert!(
        log_out.status.success(),
        "jj log -r ::main failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&log_out.stdout),
        String::from_utf8_lossy(&log_out.stderr)
    );
    let logged_ids: Vec<String> = String::from_utf8_lossy(&log_out.stdout)
        .lines()
        .map(|l| l.trim().to_string())
        .filter(|l| !l.is_empty())
        .collect();
    for expected in [&sample.c1, &sample.c2, &sample.c3, &sample.merge_tip] {
        assert!(
            logged_ids.contains(expected),
            "expected imported Git SHA-1 {expected} in `jj log -r ::main`, got: {logged_ids:?}"
        );
    }

    // 5. Re-import identically -> 0 commits uploaded, 4 skipped, idempotent no-op!
    let reimport_out = run_jj(
        &[
            "server",
            "git-import",
            sample.path.to_str().unwrap(),
            "--server",
            &srv.grpc_url,
            "--project",
            "proj-import",
            "--repo",
            "repo-import",
            "--ref",
            "HEAD",
            "--bookmark",
            "main",
            "--token-file",
            token_file.to_str().unwrap(),
        ],
        None,
        None,
    );
    assert!(
        reimport_out.status.success(),
        "idempotent re-import failed: {}",
        String::from_utf8_lossy(&reimport_out.stderr)
    );
    let summary2: Value = serde_json::from_slice(&reimport_out.stdout).unwrap();
    assert_eq!(summary2["tip_commit_id"], sample.merge_tip);
    assert_eq!(summary2["commits_uploaded"], 0);
    assert_eq!(summary2["commits_skipped"], 4);
    assert_eq!(summary2["blobs_uploaded"], 0);
    assert_eq!(summary2["trees_uploaded"], 0);
}

#[tokio::test]
async fn git_export_clean_commits_to_fresh_bare_remote_preserves_exact_sha1_parity() {
    let srv = RealJjServerProcess::spawn("permissive");
    let sample = build_sample_git_repo();
    let work = temp_test_dir("git-export-bare-");

    // 1. Import sample Git repo into real jj-server.
    let imp = run_jj(
        &[
            "server",
            "git-import",
            sample.path.to_str().unwrap(),
            "--server",
            &srv.grpc_url,
            "--project",
            "proj-exp",
            "--repo",
            "repo-exp",
            "--ref",
            "HEAD",
            "--bookmark",
            "main",
        ],
        Some("placeholder"),
        None,
    );
    assert!(
        imp.status.success(),
        "git-import failed: {}",
        String::from_utf8_lossy(&imp.stderr)
    );

    // 2. Create a fresh empty bare Git remote and export `main` to it.
    let bare_remote = work.path().join("remote.git");
    fs::create_dir_all(&bare_remote).unwrap();
    run_git(&bare_remote, &["init", "--bare", "-b", "main"], &[]);

    let exp = run_jj(
        &[
            "server",
            "git-export",
            "--server",
            &srv.grpc_url,
            "--project",
            "proj-exp",
            "--repo",
            "repo-exp",
            "--rev",
            "main",
            "--remote",
            bare_remote.to_str().unwrap(),
            "--branch",
            "main",
        ],
        Some("placeholder"),
        None,
    );
    assert!(
        exp.status.success(),
        "git-export failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&exp.stdout),
        String::from_utf8_lossy(&exp.stderr)
    );
    let exp_json: Value = serde_json::from_slice(&exp.stdout).unwrap();
    assert_eq!(exp_json["commit_id"], sample.merge_tip);
    assert_eq!(exp_json["commits_exported"], 4);

    // 3. Verify 1:1 Git SHA-1 commit ID parity and strict `git fsck` on bare remote.
    let exported_tip = run_git(&bare_remote, &["rev-parse", "refs/heads/main"], &[])
        .trim()
        .to_string();
    assert_eq!(
        exported_tip, sample.merge_tip,
        "exported Git commit SHA-1 must match original Git commit SHA-1 1:1"
    );
    run_git(&bare_remote, &["fsck", "--full", "--strict"], &[]);

    // Clone the bare remote and verify checked-out files, executable bit, binary bytes, and
    // symlink.
    let clone_dir = work.path().join("cloned");
    let clone_status = Command::new("git")
        .args([
            "clone",
            "-b",
            "main",
            bare_remote.to_str().unwrap(),
            clone_dir.to_str().unwrap(),
        ])
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .status()
        .expect("git clone bare remote");
    assert!(clone_status.success());
    assert_eq!(
        fs::read_to_string(clone_dir.join("README.md")).unwrap(),
        "# JJ Server Git Bridge\nv2\n"
    );
    assert_eq!(
        fs::read_to_string(clone_dir.join("side/branch.txt")).unwrap(),
        "from side branch\n"
    );
    let exec_mode = fs::metadata(clone_dir.join("scripts/run.sh"))
        .unwrap()
        .permissions()
        .mode();
    assert_ne!(
        exec_mode & 0o111,
        0,
        "exported executable bit must be preserved"
    );
    assert_eq!(
        fs::read_link(clone_dir.join("docs/latest")).unwrap(),
        PathBuf::from("../foo/nested.txt")
    );

    // 4. Author a NEW commit directly on jj-server on top of the imported tip and export it to
    //    `feature/from-jj`, proving jj-authored commits (with `change-id` header) ALSO preserve 1:1
    //    Git SHA-1 parity on export and only transfer the 1 new delta commit!
    let token_file = work.path().join("tok");
    fs::write(&token_file, "placeholder").unwrap();
    let ch = jj_lite::rpc::authed_channel_with_token_file(&srv.grpc_url, Some(&token_file))
        .await
        .unwrap();
    let open = jj_lite::rpc::open_workspace_with_channel(
        &ch,
        OpenWorkspaceRequest {
            project_id: "proj-exp".into(),
            repo_id: "repo-exp".into(),
            name: "agent".into(),
            base_commit_id: sample.merge_tip.clone(),
        },
    )
    .await
    .unwrap();

    // Stream one new file via WriteChanges and finalize commit via RunActions.
    let mut ws_client =
        jjserver_proto::jjserver::v1::workspaces_client::WorkspacesClient::new(ch.clone());
    ws_client
        .write_changes(WriteChangesRequest {
            workspace_id: open.workspace_id.clone(),
            first_seq: 1,
            changes: vec![ChangeEntry {
                path: "from_jj/agent.txt".into(),
                kind: ChangeKind::File as i32,
                content: b"authored inside jj-server\n".to_vec(),
                symlink_target: String::new(),
                executable: false,
                seq: 1,
            }],
        })
        .await
        .unwrap();
    let run_resp = ws_client
        .run_actions(RunActionsRequest {
            workspace_id: open.workspace_id.clone(),
            min_seq: 1,
            actions: vec![
                Action {
                    action: Some(action::Action::Commit(CommitAction {
                        message: "agent: add jj-server commit".into(),
                        paths: vec![],
                    })),
                },
                Action {
                    action: Some(action::Action::BookmarkSet(BookmarkSetAction {
                        name: "feature".into(),
                        revision: "@-".into(),
                        allow_backwards: false,
                    })),
                },
            ],
        })
        .await
        .unwrap()
        .into_inner();
    let jj_commit_id = run_resp.created_commit_id;
    assert_eq!(jj_commit_id.len(), 40);

    let exp_jj = run_jj(
        &[
            "server",
            "git-export",
            "--server",
            &srv.grpc_url,
            "--project",
            "proj-exp",
            "--repo",
            "repo-exp",
            "--rev",
            "feature",
            "--remote",
            bare_remote.to_str().unwrap(),
            "--branch",
            "feature/from-jj",
        ],
        Some("placeholder"),
        None,
    );
    assert!(
        exp_jj.status.success(),
        "git-export of jj-authored commit failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&exp_jj.stdout),
        String::from_utf8_lossy(&exp_jj.stderr)
    );
    let exp_jj_json: Value = serde_json::from_slice(&exp_jj.stdout).unwrap();
    assert_eq!(exp_jj_json["commit_id"], jj_commit_id);
    assert_eq!(
        exp_jj_json["commits_exported"], 1,
        "incremental export should skip ancestors already on remote"
    );

    let remote_feature_sha = run_git(
        &bare_remote,
        &["rev-parse", "refs/heads/feature/from-jj"],
        &[],
    )
    .trim()
    .to_string();
    assert_eq!(remote_feature_sha, jj_commit_id);
    run_git(&bare_remote, &["fsck", "--full", "--strict"], &[]);
    let raw_cat = run_git(&bare_remote, &["cat-file", "commit", &jj_commit_id], &[]);
    assert!(
        raw_cat.contains("change-id "),
        "jj-authored commit must preserve change-id header for 1:1 SHA-1 parity"
    );

    // 5. Re-import directly from the bare remote (testing bare-repo `--git-dir` under
    //    `safe.bareRepository=explicit` and roundtripping the jj-authored commit with `change-id`
    //    into a brand-new project/repo with 1:1 SHA-1 parity!).
    let reimp_bare = run_jj(
        &[
            "server",
            "git-import",
            bare_remote.to_str().unwrap(),
            "--server",
            &srv.grpc_url,
            "--project",
            "proj-roundtrip",
            "--repo",
            "repo-roundtrip",
            "--ref",
            "refs/heads/feature/from-jj",
            "--bookmark",
            "imported-feature",
        ],
        Some("placeholder"),
        None,
    );
    assert!(
        reimp_bare.status.success(),
        "bare-repo git-import roundtrip failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&reimp_bare.stdout),
        String::from_utf8_lossy(&reimp_bare.stderr)
    );
    let reimp_json: Value = serde_json::from_slice(&reimp_bare.stdout).unwrap();
    assert_eq!(reimp_json["tip_commit_id"], jj_commit_id);
    assert_eq!(reimp_json["commits_total"], 5);
}

#[tokio::test]
async fn git_export_refuses_conflicted_commits_and_jjconflict_trees() {
    let srv = RealJjServerProcess::spawn("permissive");
    let work = temp_test_dir("git-export-conflict-");
    let bare_remote = work.path().join("remote.git");
    fs::create_dir_all(&bare_remote).unwrap();
    run_git(&bare_remote, &["init", "--bare"], &[]);

    let token_file = work.path().join("tok");
    fs::write(&token_file, "placeholder").unwrap();
    let ch = jj_lite::rpc::authed_channel_with_token_file(&srv.grpc_url, Some(&token_file))
        .await
        .unwrap();
    let mut ws_client =
        jjserver_proto::jjserver::v1::workspaces_client::WorkspacesClient::new(ch.clone());

    // 1. Create a genuine conflicted merge commit on real jj-server via Workspaces::RunActions.
    let open = ws_client
        .open_workspace(OpenWorkspaceRequest {
            project_id: "proj-conf".into(),
            repo_id: "repo-conf".into(),
            name: "default".into(),
            base_commit_id: String::new(),
        })
        .await
        .unwrap()
        .into_inner();

    // Base commit with shared file.
    ws_client
        .write_changes(WriteChangesRequest {
            workspace_id: open.workspace_id.clone(),
            first_seq: 1,
            changes: vec![ChangeEntry {
                path: "conflict.txt".into(),
                kind: ChangeKind::File as i32,
                content: b"base line\n".to_vec(),
                symlink_target: String::new(),
                executable: false,
                seq: 1,
            }],
        })
        .await
        .unwrap();
    let base_commit = ws_client
        .run_actions(RunActionsRequest {
            workspace_id: open.workspace_id.clone(),
            min_seq: 1,
            actions: vec![Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: "base".into(),
                    paths: vec![],
                })),
            }],
        })
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;

    // Side A modifying conflict.txt.
    ws_client
        .write_changes(WriteChangesRequest {
            workspace_id: open.workspace_id.clone(),
            first_seq: 2,
            changes: vec![ChangeEntry {
                path: "conflict.txt".into(),
                kind: ChangeKind::File as i32,
                content: b"side A value\n".to_vec(),
                symlink_target: String::new(),
                executable: false,
                seq: 2,
            }],
        })
        .await
        .unwrap();
    let side_a = ws_client
        .run_actions(RunActionsRequest {
            workspace_id: open.workspace_id.clone(),
            min_seq: 2,
            actions: vec![
                Action {
                    action: Some(action::Action::Commit(CommitAction {
                        message: "side A".into(),
                        paths: vec![],
                    })),
                },
                Action {
                    action: Some(action::Action::New(NewAction {
                        parent_revisions: vec![base_commit.clone()],
                        message: String::new(),
                        no_edit: false,
                    })),
                },
            ],
        })
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;

    // Side B modifying conflict.txt differently.
    ws_client
        .write_changes(WriteChangesRequest {
            workspace_id: open.workspace_id.clone(),
            first_seq: 3,
            changes: vec![ChangeEntry {
                path: "conflict.txt".into(),
                kind: ChangeKind::File as i32,
                content: b"side B value\n".to_vec(),
                symlink_target: String::new(),
                executable: false,
                seq: 3,
            }],
        })
        .await
        .unwrap();
    let side_b = ws_client
        .run_actions(RunActionsRequest {
            workspace_id: open.workspace_id.clone(),
            min_seq: 3,
            actions: vec![Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: "side B".into(),
                    paths: vec![],
                })),
            }],
        })
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;

    // Merge side A + side B -> genuine jj conflicted merge commit!
    let merge_resp = ws_client
        .run_actions(RunActionsRequest {
            workspace_id: open.workspace_id.clone(),
            min_seq: 3,
            actions: vec![Action {
                action: Some(action::Action::Merge(MergeAction {
                    parent_revisions: vec![side_a, side_b],
                    message: "conflicted merge".into(),
                    bookmark_name: "broken".into(),
                })),
            }],
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(merge_resp.conflicted_paths, vec!["conflict.txt"]);
    let conflicted_commit_id = merge_resp.created_commit_id;

    // 2. Attempt git-export on conflicted commit -> MUST refuse with clear non-zero exit!
    let exp_bad = run_jj(
        &[
            "server",
            "git-export",
            "--server",
            &srv.grpc_url,
            "--project",
            "proj-conf",
            "--repo",
            "repo-conf",
            "--rev",
            &conflicted_commit_id,
            "--remote",
            bare_remote.to_str().unwrap(),
            "--branch",
            "should-not-exist",
        ],
        Some("placeholder"),
        None,
    );
    assert!(
        !exp_bad.status.success(),
        "git-export MUST refuse conflicted commit (exit {:?})",
        exp_bad.status.code()
    );
    let stderr_bad = String::from_utf8_lossy(&exp_bad.stderr);
    assert!(
        stderr_bad.contains("conflicted commit"),
        "expected clear conflict refusal error, got: {stderr_bad}"
    );
    let refs_after = run_git(&bare_remote, &["for-each-ref"], &[]);
    assert!(
        refs_after.trim().is_empty(),
        "bare remote must remain untouched after conflict refusal, got: {refs_after}"
    );

    // 3. Also test a single-root-tree commit carrying a raw `.jjconflict-side-0` tree entry!
    let blob_resp = jj_lite::rpc::backend_write_file(
        &ch,
        WriteFileRequest {
            repo_id: "repo-conf".into(),
            content: b"conflict side data\n".to_vec(),
        },
        None,
    )
    .await
    .unwrap();
    let sub_tree = jj_lite::rpc::backend_write_tree(
        &ch,
        WriteTreeRequest {
            repo_id: "repo-conf".into(),
            path: ".jjconflict-side-0".into(),
            entries: vec![TreeEntry {
                name: "conflict.txt".into(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::File(pb_backend::File {
                        id: blob_resp.file_id,
                        executable: false,
                        copy_id: Vec::new(),
                    })),
                }),
            }],
        },
        None,
    )
    .await
    .unwrap();
    let poisoned_root = jj_lite::rpc::backend_write_tree(
        &ch,
        WriteTreeRequest {
            repo_id: "repo-conf".into(),
            path: String::new(),
            entries: vec![TreeEntry {
                name: ".jjconflict-side-0".into(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::TreeId(sub_tree.tree_id)),
                }),
            }],
        },
        None,
    )
    .await
    .unwrap();
    let poisoned_commit = jj_lite::rpc::backend_write_commit(
        &ch,
        WriteCommitRequest {
            repo_id: "repo-conf".into(),
            commit: Some(Commit {
                commit_id: Vec::new(),
                change_id: Vec::new(),
                parent_commit_ids: vec![vec![0u8; 20]],
                root_tree_id: vec![poisoned_root.tree_id],
                description: "poisoned conflict tree\n".into(),
                author: Some(Signature {
                    name: "Test".into(),
                    email: "test@example.com".into(),
                    timestamp: Some(Timestamp {
                        millis_since_epoch: 1_700_000_000_000,
                        tz_offset: 0,
                    }),
                }),
                committer: Some(Signature {
                    name: "Test".into(),
                    email: "test@example.com".into(),
                    timestamp: Some(Timestamp {
                        millis_since_epoch: 1_700_000_000_000,
                        tz_offset: 0,
                    }),
                }),
                predecessors: Vec::new(),
                conflict_labels: Vec::new(),
                secure_sig: None,
            }),
        },
        None,
    )
    .await
    .unwrap();
    let poisoned_hex = hex::encode(&poisoned_commit.commit_id);

    let exp_poisoned = run_jj(
        &[
            "server",
            "git-export",
            "--server",
            &srv.grpc_url,
            "--project",
            "proj-conf",
            "--repo",
            "repo-conf",
            "--rev",
            &poisoned_hex,
            "--remote",
            bare_remote.to_str().unwrap(),
            "--branch",
            "poisoned",
        ],
        Some("placeholder"),
        None,
    );
    assert!(
        !exp_poisoned.status.success(),
        "git-export MUST refuse commit containing .jjconflict-* tree entry"
    );
    assert!(
        String::from_utf8_lossy(&exp_poisoned.stderr).contains(".jjconflict-side-0"),
        "expected .jjconflict-side-0 diagnostic, got: {}",
        String::from_utf8_lossy(&exp_poisoned.stderr)
    );
}

#[tokio::test]
async fn git_import_large_tree_1200_files_deduplicates_and_is_idempotent() {
    let srv = RealJjServerProcess::spawn("permissive");
    let work = temp_test_dir("git-large-tree-");
    let repo = work.path().join("large-repo");
    fs::create_dir_all(&repo).unwrap();
    run_git(&repo, &["init", "-b", "main"], &[]);

    // Generate 1,200 files across 40 nested directories (1,000 unique + 200 duplicate content blobs
    // to exercise blob deduplication, plus executables and symlinks).
    let dir_count = 40usize;
    let files_per_dir = 30usize;
    for d in 0..dir_count {
        let sub = repo.join(format!("pkg/mod_{d:02}/src"));
        fs::create_dir_all(&sub).unwrap();
        for f in 0..files_per_dir {
            let idx = d * files_per_dir + f;
            let file_path = sub.join(format!("file_{f:02}.rs"));
            if idx % 6 == 0 {
                // Shared boilerplate content across 200 files -> single deduplicated blob!
                fs::write(
                    &file_path,
                    b"// shared license header\npub const SHARED: u32 = 1;\n",
                )
                .unwrap();
            } else {
                fs::write(
                    &file_path,
                    format!("// module {d} file {f}\npub fn id_{idx}() -> usize {{ {idx} }}\n"),
                )
                .unwrap();
            }
            if f == 0 {
                fs::set_permissions(&file_path, fs::Permissions::from_mode(0o755)).unwrap();
            }
        }
    }
    symlink("pkg/mod_00/src/file_00.rs", repo.join("entry_link")).unwrap();

    run_git(&repo, &["add", "."], &[]);
    run_git(
        &repo,
        &["commit", "-m", "large tree smoke: 1200 files + symlink"],
        &[],
    );
    let expected_sha = run_git(&repo, &["rev-parse", "HEAD"], &[])
        .trim()
        .to_string();

    let t0 = Instant::now();
    let imp1 = run_jj(
        &[
            "server",
            "git-import",
            repo.to_str().unwrap(),
            "--server",
            &srv.grpc_url,
            "--project",
            "proj-large",
            "--repo",
            "repo-large",
            "--ref",
            "HEAD",
            "--bookmark",
            "main",
            "--max-commits",
            "1",
            "--concurrency",
            "24",
        ],
        Some("placeholder"),
        None,
    );
    let elapsed_first = t0.elapsed();
    assert!(
        imp1.status.success(),
        "large-tree git-import failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&imp1.stdout),
        String::from_utf8_lossy(&imp1.stderr)
    );
    let s1: Value = serde_json::from_slice(&imp1.stdout).unwrap();
    assert_eq!(s1["tip_commit_id"], expected_sha);
    assert_eq!(s1["commits_uploaded"], 1);
    assert_eq!(s1["symlinks_uploaded"], 1);
    // 1,000 unique + 1 shared deduplicated blob = 1,001 blobs total (strictly < 1,200 files!).
    assert_eq!(
        s1["blobs_uploaded"], 1001,
        "expected exact blob deduplication (1000 unique + 1 shared), got: {s1}"
    );
    assert!(
        s1["trees_uploaded"].as_u64().unwrap() >= 82,
        "expected nested directory trees uploaded, got: {s1}"
    );
    eprintln!(
        "large-tree smoke (1,200 files, 1,001 unique blobs) imported in {:.2}s",
        elapsed_first.as_secs_f64()
    );

    // Re-import idempotently -> 0 blobs, 0 trees, 0 commits uploaded, idempotent_noop=true!
    let imp2 = run_jj(
        &[
            "server",
            "git-import",
            repo.to_str().unwrap(),
            "--server",
            &srv.grpc_url,
            "--project",
            "proj-large",
            "--repo",
            "repo-large",
            "--ref",
            "HEAD",
            "--bookmark",
            "main",
        ],
        Some("placeholder"),
        None,
    );
    assert!(imp2.status.success());
    let s2: Value = serde_json::from_slice(&imp2.stdout).unwrap();
    assert_eq!(s2["tip_commit_id"], expected_sha);
    assert_eq!(s2["commits_uploaded"], 0);
    assert_eq!(s2["commits_skipped"], 1);
    assert_eq!(s2["blobs_uploaded"], 0);
    assert_eq!(s2["trees_uploaded"], 0);
    assert_eq!(s2["idempotent_noop"], true);
    assert_eq!(s2["operation_id"], s1["operation_id"]);
}

#[tokio::test]
async fn git_bridge_fails_closed_without_auth_and_rejects_invalid_token_in_strict_mode() {
    let srv_strict = RealJjServerProcess::spawn("strict");
    let work = temp_test_dir("git-auth-");
    let repo = work.path().join("tiny");
    fs::create_dir_all(&repo).unwrap();
    run_git(&repo, &["init", "-b", "main"], &[]);
    fs::write(repo.join("a.txt"), b"hi\n").unwrap();
    run_git(&repo, &["add", "."], &[]);
    run_git(&repo, &["commit", "-m", "tiny"], &[]);

    // 1. No JJ_SERVER_ACTOR_TOKEN / no --token-file -> client fails closed before server.
    let no_auth = run_jj(
        &[
            "server",
            "git-import",
            repo.to_str().unwrap(),
            "--server",
            &srv_strict.grpc_url,
            "--project",
            "proj-auth",
            "--repo",
            "repo-auth",
        ],
        None,
        None,
    );
    assert!(!no_auth.status.success());
    let no_auth_err = String::from_utf8_lossy(&no_auth.stderr);
    assert!(
        no_auth_err.contains("JJ_SERVER_ACTOR_TOKEN"),
        "expected fail-closed auth diagnostic, got: {no_auth_err}"
    );

    // 2. Placeholder/bogus token against real jj-server --auth-mode strict -> rejected
    //    Unauthenticated.
    let bad_tok = run_jj(
        &[
            "server",
            "git-import",
            repo.to_str().unwrap(),
            "--server",
            &srv_strict.grpc_url,
            "--project",
            "proj-auth",
            "--repo",
            "repo-auth",
        ],
        Some("placeholder"),
        None,
    );
    assert!(!bad_tok.status.success());
    let bad_tok_err = String::from_utf8_lossy(&bad_tok.stderr);
    assert!(
        bad_tok_err.contains("Unauthenticated"),
        "strict jj-server must reject invalid bearer token with Unauthenticated, got: {bad_tok_err}"
    );
}

#[tokio::test]
async fn git_import_shallow_and_max_commits_support_workspace_log_and_new_commit() {
    let srv = RealJjServerProcess::spawn("permissive");
    let work = temp_test_dir("git-shallow-");

    // 1. Build a real 3-commit linear Git repository: c1 -> c2 -> c3.
    let full_repo = work.path().join("full-repo");
    fs::create_dir_all(&full_repo).unwrap();
    run_git(&full_repo, &["init", "-b", "main"], &[]);

    fs::write(full_repo.join("base.txt"), b"commit 1\n").unwrap();
    run_git(&full_repo, &["add", "."], &[]);
    run_git(
        &full_repo,
        &["commit", "-m", "c1: base"],
        &[
            ("GIT_AUTHOR_DATE", "1700001000 +0000"),
            ("GIT_COMMITTER_DATE", "1700001000 +0000"),
        ],
    );
    let c1 = run_git(&full_repo, &["rev-parse", "HEAD"], &[])
        .trim()
        .to_string();

    fs::write(full_repo.join("mid.txt"), b"commit 2\n").unwrap();
    run_git(&full_repo, &["add", "."], &[]);
    run_git(
        &full_repo,
        &["commit", "-m", "c2: middle"],
        &[
            ("GIT_AUTHOR_DATE", "1700002000 +0000"),
            ("GIT_COMMITTER_DATE", "1700002000 +0000"),
        ],
    );
    let c2 = run_git(&full_repo, &["rev-parse", "HEAD"], &[])
        .trim()
        .to_string();

    fs::create_dir_all(full_repo.join("src")).unwrap();
    fs::write(full_repo.join("src/tip.txt"), b"commit 3 tip\n").unwrap();
    run_git(&full_repo, &["add", "."], &[]);
    run_git(
        &full_repo,
        &["commit", "-m", "c3: tip"],
        &[
            ("GIT_AUTHOR_DATE", "1700003000 +0000"),
            ("GIT_COMMITTER_DATE", "1700003000 +0000"),
        ],
    );
    let c3 = run_git(&full_repo, &["rev-parse", "HEAD"], &[])
        .trim()
        .to_string();
    assert_ne!(c1, c2);
    assert_ne!(c2, c3);

    // Prepare a bare mirror containing c1..c3 so we can also verify incremental git-export on top
    // of a shallow-imported base commit.
    let bare_remote = work.path().join("upstream.git");
    fs::create_dir_all(&bare_remote).unwrap();
    run_git(&bare_remote, &["init", "--bare", "-b", "main"], &[]);
    run_git(
        &full_repo,
        &[
            "push",
            bare_remote.to_str().unwrap(),
            "main:refs/heads/main",
        ],
        &[],
    );

    // Also create a real `git clone --depth 1` shallow clone (has `.git/shallow`, only c3 locally).
    let shallow_repo = work.path().join("shallow-clone");
    let file_url = format!("file://{}", full_repo.display());
    let clone_out = Command::new("git")
        .args([
            "clone",
            "--depth",
            "1",
            "--branch",
            "main",
            &file_url,
            shallow_repo.to_str().unwrap(),
        ])
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .expect("spawn git clone --depth 1");
    assert!(
        clone_out.status.success(),
        "git clone --depth 1 failed: {}",
        String::from_utf8_lossy(&clone_out.stderr)
    );
    assert!(
        shallow_repo.join(".git/shallow").is_file(),
        "expected real shallow clone boundary file .git/shallow"
    );
    assert_eq!(
        run_git(&shallow_repo, &["rev-parse", "HEAD"], &[]).trim(),
        c3
    );

    let tok_file = work.path().join("token.txt");
    fs::write(&tok_file, "placeholder\n").unwrap();
    let ch = jj_lite::rpc::authed_channel_with_token_file(&srv.grpc_url, Some(&tok_file))
        .await
        .unwrap();

    // Helper verifying that after importing only c3 (leaving parent c2 absent from ObjectStore):
    //  (a) BackendService::ReadCommit(c3) retains exact raw Git parent c2 (1:1 SHA-1 parity),
    //  (b) `jj server init --no-sync --base <c3>` succeeds and materializes c3's tree,
    //  (c) `jj log -r ::main` succeeds and shows c3,
    //  (d) creating a new commit c4 on top of c3 succeeds with parent == c3.
    let verify_shallow_repo = |project: &str,
                               repo: &str,
                               ws_dir: &Path,
                               expected_c4_remote: Option<&Path>| {
        let grpc_url = srv.grpc_url.clone();
        let ch = ch.clone();
        let c2 = c2.clone();
        let c3 = c3.clone();
        let project = project.to_string();
        let repo = repo.to_string();
        let ws_dir = ws_dir.to_path_buf();
        let expected_c4_remote = expected_c4_remote.map(Path::to_path_buf);
        async move {
            // (a) Raw BackendService::ReadCommit preserves real Git parent c2 (1:1 SHA-1 parity).
            let raw_c3 = jj_lite::rpc::backend_read_commit(
                &ch,
                ReadCommitRequest {
                    repo_id: repo.clone(),
                    commit_id: hex::decode(&c3).unwrap(),
                },
            )
            .await
            .expect("ReadCommit(c3) must succeed")
            .commit
            .expect("commit payload");
            assert_eq!(hex::encode(&raw_c3.commit_id), c3);
            assert_eq!(raw_c3.parent_commit_ids.len(), 1);
            assert_eq!(
                hex::encode(&raw_c3.parent_commit_ids[0]),
                c2,
                "raw ObjectStore commit must preserve exact Git parent SHA-1"
            );

            // (b) `jj server init --no-sync --base <c3>` succeeds (OpenWorkspace + Checkout).
            fs::create_dir_all(&ws_dir).unwrap();
            let init_out = run_jj(
                &[
                    "server",
                    "init",
                    "--no-sync",
                    "--server",
                    &grpc_url,
                    "--project",
                    &project,
                    "--repo",
                    &repo,
                    "--name",
                    "shallow-ws",
                    "--base",
                    &c3,
                    ws_dir.to_str().unwrap(),
                ],
                Some("placeholder"),
                None,
            );
            assert!(
                init_out.status.success(),
                "jj server init --base <shallow-c3> failed:\nstdout={}\nstderr={}",
                String::from_utf8_lossy(&init_out.stdout),
                String::from_utf8_lossy(&init_out.stderr)
            );
            assert_eq!(
                fs::read_to_string(ws_dir.join("base.txt")).unwrap(),
                "commit 1\n"
            );
            assert_eq!(
                fs::read_to_string(ws_dir.join("mid.txt")).unwrap(),
                "commit 2\n"
            );
            assert_eq!(
                fs::read_to_string(ws_dir.join("src/tip.txt")).unwrap(),
                "commit 3 tip\n"
            );

            // (c) `jj log -r ::main` succeeds against the shallow-imported repo.
            let log_out = run_jj(
                &[
                    "-R",
                    ws_dir.to_str().unwrap(),
                    "log",
                    "-r",
                    "::main",
                    "-T",
                    r#"commit_id ++ "\n""#,
                ],
                Some("placeholder"),
                None,
            );
            assert!(
                log_out.status.success(),
                "jj log on shallow-imported repo failed:\nstdout={}\nstderr={}",
                String::from_utf8_lossy(&log_out.stdout),
                String::from_utf8_lossy(&log_out.stderr)
            );
            let log_stdout = String::from_utf8_lossy(&log_out.stdout);
            assert!(
                log_stdout.contains(&c3),
                "expected tip {c3} in shallow jj log output, got:\n{log_stdout}"
            );

            // (d) Author a new commit c4 on top of shallow-imported c3 via OpenWorkspace +
            // WriteChanges + Commit.
            let open = jj_lite::rpc::open_workspace_with_channel(
                &ch,
                OpenWorkspaceRequest {
                    project_id: project.clone(),
                    repo_id: repo.clone(),
                    name: "agent-on-shallow".into(),
                    base_commit_id: c3.clone(),
                },
            )
            .await
            .expect("OpenWorkspace on shallow base must succeed");
            let mut ws_client =
                jjserver_proto::jjserver::v1::workspaces_client::WorkspacesClient::new(ch.clone());
            ws_client
                .write_changes(WriteChangesRequest {
                    workspace_id: open.workspace_id.clone(),
                    first_seq: 1,
                    changes: vec![ChangeEntry {
                        path: "src/on_top.txt".into(),
                        kind: ChangeKind::File as i32,
                        content: b"built on top of shallow tip\n".to_vec(),
                        symlink_target: String::new(),
                        executable: false,
                        seq: 1,
                    }],
                })
                .await
                .unwrap();
            let run_resp = ws_client
                .run_actions(RunActionsRequest {
                    workspace_id: open.workspace_id.clone(),
                    min_seq: 1,
                    actions: vec![
                        Action {
                            action: Some(action::Action::Commit(CommitAction {
                                message: "c4: child of shallow tip".into(),
                                paths: vec![],
                            })),
                        },
                        Action {
                            action: Some(action::Action::BookmarkSet(BookmarkSetAction {
                                name: "shallow-work".into(),
                                revision: "@-".into(),
                                allow_backwards: false,
                            })),
                        },
                    ],
                })
                .await
                .unwrap()
                .into_inner();
            let c4 = run_resp.created_commit_id;
            assert_eq!(c4.len(), 40);

            let raw_c4 = jj_lite::rpc::backend_read_commit(
                &ch,
                ReadCommitRequest {
                    repo_id: repo.clone(),
                    commit_id: hex::decode(&c4).unwrap(),
                },
            )
            .await
            .unwrap()
            .commit
            .unwrap();
            assert_eq!(
                hex::encode(&raw_c4.parent_commit_ids[0]),
                c3,
                "new commit c4 must point to exact real Git SHA-1 c3"
            );

            // `jj log` sees both c4 and c3.
            let log_c4 = run_jj(
                &[
                    "-R",
                    ws_dir.to_str().unwrap(),
                    "log",
                    "-r",
                    "::shallow-work",
                    "-T",
                    r#"commit_id ++ "\n""#,
                ],
                Some("placeholder"),
                None,
            );
            assert!(log_c4.status.success());
            let log_c4_out = String::from_utf8_lossy(&log_c4.stdout);
            assert!(log_c4_out.contains(&c4), "missing c4 in log:\n{log_c4_out}");
            assert!(log_c4_out.contains(&c3), "missing c3 in log:\n{log_c4_out}");

            // If a bare remote with c1..c3 is provided, incremental git-export pushes c4 cleanly!
            if let Some(remote_path) = expected_c4_remote {
                let exp = run_jj(
                    &[
                        "server",
                        "git-export",
                        "--server",
                        &grpc_url,
                        "--project",
                        &project,
                        "--repo",
                        &repo,
                        "--rev",
                        "shallow-work",
                        "--remote",
                        remote_path.to_str().unwrap(),
                        "--branch",
                        "shallow-feature",
                    ],
                    Some("placeholder"),
                    None,
                );
                assert!(
                    exp.status.success(),
                    "incremental git-export from shallow base failed:\nstdout={}\nstderr={}",
                    String::from_utf8_lossy(&exp.stdout),
                    String::from_utf8_lossy(&exp.stderr)
                );
                let exp_json: Value = serde_json::from_slice(&exp.stdout).unwrap();
                assert_eq!(exp_json["commit_id"], c4);
                assert_eq!(exp_json["commits_exported"], 1);
                let remote_sha = run_git(
                    &remote_path,
                    &["rev-parse", "refs/heads/shallow-feature"],
                    &[],
                );
                assert_eq!(remote_sha.trim(), c4);
                run_git(&remote_path, &["fsck", "--full", "--strict"], &[]);
            }
        }
    };

    // Case A: Full 3-commit repo imported with `--max-commits 1`.
    let imp_max1 = run_jj(
        &[
            "server",
            "git-import",
            full_repo.to_str().unwrap(),
            "--server",
            &srv.grpc_url,
            "--project",
            "proj-max1",
            "--repo",
            "repo-max1",
            "--ref",
            "HEAD",
            "--bookmark",
            "main",
            "--max-commits",
            "1",
        ],
        Some("placeholder"),
        None,
    );
    assert!(
        imp_max1.status.success(),
        "git-import --max-commits 1 failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&imp_max1.stdout),
        String::from_utf8_lossy(&imp_max1.stderr)
    );
    let max1_json: Value = serde_json::from_slice(&imp_max1.stdout).unwrap();
    assert_eq!(max1_json["tip_commit_id"], c3);
    assert_eq!(max1_json["commits_total"], 1);
    assert_eq!(max1_json["commits_uploaded"], 1);
    verify_shallow_repo(
        "proj-max1",
        "repo-max1",
        &work.path().join("ws-max1"),
        Some(&bare_remote),
    )
    .await;

    // Case B: Real `git clone --depth 1` shallow clone imported without `--max-commits`.
    let imp_shallow = run_jj(
        &[
            "server",
            "git-import",
            shallow_repo.to_str().unwrap(),
            "--server",
            &srv.grpc_url,
            "--project",
            "proj-shallow",
            "--repo",
            "repo-shallow",
            "--ref",
            "HEAD",
            "--bookmark",
            "main",
        ],
        Some("placeholder"),
        None,
    );
    assert!(
        imp_shallow.status.success(),
        "git-import from shallow clone failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&imp_shallow.stdout),
        String::from_utf8_lossy(&imp_shallow.stderr)
    );
    let shallow_json: Value = serde_json::from_slice(&imp_shallow.stdout).unwrap();
    assert_eq!(shallow_json["tip_commit_id"], c3);
    assert_eq!(shallow_json["commits_total"], 1);
    assert_eq!(shallow_json["commits_uploaded"], 1);
    verify_shallow_repo(
        "proj-shallow",
        "repo-shallow",
        &work.path().join("ws-shallow"),
        None,
    )
    .await;
}
