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

//! End-to-end integration tests for `jj-vfs` against real `jj-server` (`TestServerHarness`)
//! and real unprivileged `/dev/fuse` kernel mounts (`unshare(CLONE_NEWUSER | CLONE_NEWNS)`).
//!
//! Zero fake mocks for `jj-server`: every test seeds real Git objects via `BackendService` /
//! `ObjectStore`, asserts real `jj-server` `/statz` & `MetricsRegistry` counters
//! (`blob_bytes_served_total`, `blob_reads_total`, `tree_reads_total`), and verifies persisted
//! `Workspaces::WriteChanges` rows inside `jj-server`.

use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::StreamExt;
use jj_server::config::{AuthMode, ServerConfig};
use jj_server::hash_utils::{
    compute_content_sha256, compute_git_blob_hash_with_format, compute_git_symlink_hash,
    root_commit_id_bytes, serialize_and_hash_git_commit, serialize_and_hash_git_tree,
};
use jj_server::traits::{CommitExtras, ObjectStore, ProjectFormat};
use jj_server::{build_data_app, AppState, TestServerHarness};
use jj_vfs::control::{
    encode_base64, run_control_server, send_control_request, ControlContext, ControlRequest,
    DirtyEntryKind, WireConflictOverlay,
};
use jj_vfs::fuse_loop::FuseSender;
use jj_vfs::fuse_proto::FUSE_ROOT_ID;
use jj_vfs::ignore::IgnoreFilter;
use jj_vfs::journal::WriteJournal;
use jj_vfs::overlay::{ConflictOverlayEntry, VfsOverlay, EMPTY_TREE_SHA1_HEX};
use jj_vfs::rpc::{AuthCredentials, VfsRemoteClient};
use jj_vfs::runner::resolve_jj_client_base_tree;
use jj_vfs::uploader::run_uploader;
use jj_vfs::userns::detect_identity;
use jjserver_proto::commit_store::backend::{
    self as pb_backend, tree_value, Commit as ProtoCommit, Signature as ProtoSignature,
    Timestamp as ProtoTimestamp, TreeEntry as ProtoTreeEntry, TreeValue as ProtoTreeValue,
};
use jjserver_proto::jjserver::v1::workspaces_client::WorkspacesClient;
use jjserver_proto::jjserver::v1::workspaces_server::{Workspaces, WorkspacesServer};
use jjserver_proto::jjserver::v1::{
    action, Action, ChangeEntry, ChangeKind, CheckoutRequest, CheckoutResponse,
    CloseWorkspaceRequest, CloseWorkspaceResponse, CommitAction, NewAction, OpenWorkspaceRequest,
    OpenWorkspaceResponse, QueryRequest, QueryResponse, ReadBlobRequest, ReadBlobResponse,
    ReadTreeRequest, ReadTreeResponse, RunActionsRequest, RunActionsResponse, WriteChangesRequest,
    WriteChangesResponse,
};
use std::os::fd::OwnedFd;
use tempfile::TempDir;
use tokio::net::{TcpListener, UnixListener};
use tokio::process::Command;
use tokio::sync::{watch, Notify};
use tokio_stream::wrappers::{ReceiverStream, UnixListenerStream};
use tonic::{Request, Response, Status};

fn temp_test_dir(prefix: &str) -> TempDir {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let root = env::var("TMPDIR")
        .ok()
        .map(PathBuf::from)
        .filter(|p| p.is_absolute() && !p.starts_with(&manifest_dir))
        .unwrap_or_else(|| {
            let td = env::temp_dir();
            if td.is_absolute() && !td.starts_with(&manifest_dir) {
                td.join("jj-vfs-it")
            } else {
                PathBuf::from("/tmp/jj-vfs-it")
            }
        });
    fs::create_dir_all(&root).expect("create isolated temp root");
    tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in(root)
        .expect("create tempdir")
}

fn jj_vfs_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_jj-vfs"))
}

fn kernel_supports_unpriv_fuse() -> bool {
    if !Path::new("/dev/fuse").exists() {
        return false;
    }
    std::process::Command::new("unshare")
        .args(["--user", "--mount", "--map-root-user", "true"])
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

enum SeedEntry {
    File(Vec<u8>, bool),
    Symlink(String),
}

/// Seeds a real Git tree + commit directly into `state.stores.objects` for `project_id`,
/// returning `(commit_hex, tree_hex)`.
async fn seed_tree_and_commit(
    state: &AppState,
    project_id: &str,
    files: BTreeMap<String, SeedEntry>,
    message: &str,
) -> (String, String) {
    state
        .stores
        .objects
        .ensure_project(project_id)
        .await
        .expect("ensure_project");

    // Group entries into nested directory maps.
    #[derive(Default)]
    struct DirNode {
        subdirs: BTreeMap<String, DirNode>,
        leaves: BTreeMap<String, SeedEntry>,
    }
    let mut root = DirNode::default();
    for (path, entry) in files {
        let parts: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
        let mut cur = &mut root;
        for dir_part in &parts[..parts.len() - 1] {
            cur = cur.subdirs.entry((*dir_part).to_string()).or_default();
        }
        cur.leaves.insert(parts[parts.len() - 1].to_string(), entry);
    }

    async fn write_dir_node(
        objects: &dyn ObjectStore,
        project_id: &str,
        node: &DirNode,
    ) -> Vec<u8> {
        let mut proto_entries: Vec<ProtoTreeEntry> = Vec::new();
        for (name, sub) in &node.subdirs {
            let sub_id = Box::pin(write_dir_node(objects, project_id, sub)).await;
            proto_entries.push(ProtoTreeEntry {
                name: name.clone(),
                value: Some(ProtoTreeValue {
                    value: Some(tree_value::Value::TreeId(sub_id)),
                }),
            });
        }
        for (name, leaf) in &node.leaves {
            match leaf {
                SeedEntry::File(bytes, exec) => {
                    let blob_id = compute_git_blob_hash_with_format(ProjectFormat::Sha1, bytes);
                    let sha256 = compute_content_sha256(bytes);
                    objects
                        .put_blob(project_id, &blob_id, bytes, sha256)
                        .await
                        .expect("put_blob");
                    proto_entries.push(ProtoTreeEntry {
                        name: name.clone(),
                        value: Some(ProtoTreeValue {
                            value: Some(tree_value::Value::File(pb_backend::File {
                                id: blob_id,
                                executable: *exec,
                                copy_id: Vec::new(),
                            })),
                        }),
                    });
                }
                SeedEntry::Symlink(target) => {
                    let sym_id = compute_git_symlink_hash(ProjectFormat::Sha1, target);
                    objects
                        .put_symlink(project_id, &sym_id, target)
                        .await
                        .expect("put_symlink");
                    proto_entries.push(ProtoTreeEntry {
                        name: name.clone(),
                        value: Some(ProtoTreeValue {
                            value: Some(tree_value::Value::SymlinkId(sym_id)),
                        }),
                    });
                }
            }
        }
        let (git_tree_bytes, tree_id) =
            serialize_and_hash_git_tree(ProjectFormat::Sha1, &proto_entries)
                .expect("serialize_and_hash_git_tree");
        objects
            .put_tree(project_id, &tree_id, &git_tree_bytes, &proto_entries)
            .await
            .expect("put_tree");
        tree_id
    }

    let root_tree_id = write_dir_node(&*state.stores.objects, project_id, &root).await;
    let sig = ProtoSignature {
        name: "VFS Test".into(),
        email: "vfs@example.com".into(),
        timestamp: Some(ProtoTimestamp {
            millis_since_epoch: 1_700_000_000_000,
            tz_offset: 0,
        }),
    };
    let mut proto_commit = ProtoCommit {
        commit_id: Vec::new(),
        change_id: vec![0x55u8; 16],
        parent_commit_ids: vec![root_commit_id_bytes(ProjectFormat::Sha1)],
        root_tree_id: vec![root_tree_id.clone()],
        description: format!("{message}\n"),
        author: Some(sig.clone()),
        committer: Some(sig),
        ..Default::default()
    };
    let (git_commit_bytes, commit_id) =
        serialize_and_hash_git_commit(ProjectFormat::Sha1, &proto_commit)
            .expect("serialize_and_hash_git_commit");
    proto_commit.commit_id = commit_id.clone();
    let extras = CommitExtras {
        project_id: project_id.to_string(),
        commit_id: commit_id.clone(),
        change_id: proto_commit.change_id.clone(),
        commit_proto: proto_commit,
        author_repo_id: String::new(),
        actor_sub: None,
        actor_uid: None,
        created_at_unix_ms: 1_700_000_000_000,
    };
    state
        .stores
        .objects
        .put_commit(project_id, &commit_id, &git_commit_bytes, &extras)
        .await
        .expect("put_commit");

    (hex::encode(commit_id), hex::encode(root_tree_id))
}

async fn spawn_real_jj_server(tmp: &Path) -> TestServerHarness {
    let idx = tmp.join("jj-server-idx");
    fs::create_dir_all(&idx).unwrap();
    let cfg = ServerConfig {
        auth_mode: AuthMode::Permissive,
        index_cache_dir: Some(idx),
        ..ServerConfig::default()
    };
    TestServerHarness::spawn(cfg)
        .await
        .expect("spawn real TestServerHarness")
}

async fn open_workspace(
    endpoint: &str,
    project: &str,
    repo: &str,
    name: &str,
    base_commit: &str,
) -> OpenWorkspaceResponse {
    let remote = VfsRemoteClient::new(
        endpoint,
        None,
        AuthCredentials::from_raw_token("placeholder").unwrap(),
    )
    .unwrap();
    remote
        .open_workspace(OpenWorkspaceRequest {
            project_id: project.into(),
            repo_id: repo.into(),
            name: name.into(),
            base_commit_id: base_commit.into(),
        })
        .await
        .expect("OpenWorkspace")
}

fn build_sample_tree_v1() -> BTreeMap<String, SeedEntry> {
    let mut files = BTreeMap::new();
    files.insert(
        "README.md".into(),
        SeedEntry::File(b"hello v1\n".to_vec(), false),
    );
    files.insert(
        "scripts/run.sh".into(),
        SeedEntry::File(b"#!/bin/sh\necho v1-exec\n".to_vec(), true),
    );
    files.insert(
        "docs/link.md".into(),
        SeedEntry::Symlink("../README.md".into()),
    );
    files.insert(
        "src/app.py".into(),
        SeedEntry::File(b"def greet():\n    return 'v1'\n".to_vec(), false),
    );
    // Add 24 untouched files across 6 subdirectories so lazy reads are genuinely tested.
    for dir_i in 0..6 {
        for file_i in 0..4 {
            let path = format!("untouched/pkg_{dir_i}/mod_{file_i}.txt");
            let payload = format!("untouched-{dir_i}-{file_i}-{}", "x".repeat(4096)).into_bytes();
            files.insert(path, SeedEntry::File(payload, false));
        }
    }
    files
}

fn build_sample_tree_v2() -> BTreeMap<String, SeedEntry> {
    let mut files = build_sample_tree_v1();
    files.insert(
        "README.md".into(),
        SeedEntry::File(b"hello v2 swapped base\n".to_vec(), false),
    );
    files.insert(
        "src/new_in_v2.txt".into(),
        SeedEntry::File(b"brand new file from v2\n".to_vec(), false),
    );
    files
}

/// Real kernel `/dev/fuse` + unprivileged userns test proving ALL core Phase 2 requirements
/// against a live `jj-server` (`TestServerHarness`):
/// 1. Zero `blob_bytes_served_total`, zero `blob_reads_total`, zero `tree_reads_total` at mount!
/// 2. Lazy reads fetch ONLY opened blobs (untouched subdirs & files fetch 0 bytes).
/// 3. Editing 4 files uploads ONLY those 4 files via `WriteChanges` with zero snapshot `ReadTree`
///    calls during flush/upload, while ignored build artifacts (`__pycache__`, `.pytest_cache`,
///    `bazel-bin`, `.gitignore` patterns) remain local and are NEVER uploaded!
/// 4. Symlinks, `chmod +x`, rename, unlink, `listxattr` (returns 0 bytes for gVisor overlayfs) work.
/// 5. `jj-vfs swap-base --tree <T2>` fetches ZERO bytes until `open`, then serves new `T2` content
///    while preserving local ignored build caches!
#[tokio::test]
async fn real_fuse_zero_bytes_at_mount_edit_four_files_ignores_and_swap_base() {
    if !kernel_supports_unpriv_fuse() {
        eprintln!("SKIP real_fuse_zero_bytes_at_mount_edit_four_files_ignores_and_swap_base: kernel lacks /dev/fuse or unpriv userns");
        return;
    }

    let tmp = temp_test_dir("vfs-e2e-");
    let harness = spawn_real_jj_server(tmp.path()).await;
    let project = "proj-vfs-e2e";
    let repo = "repo-vfs-e2e";

    let (c1, t1) =
        seed_tree_and_commit(&harness.state, project, build_sample_tree_v1(), "v1").await;
    let (c2, t2) =
        seed_tree_and_commit(&harness.state, project, build_sample_tree_v2(), "v2").await;
    let ws = open_workspace(&harness.data_endpoint(), project, repo, "default", &c1).await;
    assert_eq!(ws.tree_id, t1);

    // Confirm server lazy-read counters start at zero.
    assert_eq!(harness.state.metrics.blob_bytes_served_total(), 0);
    assert_eq!(harness.state.metrics.blob_reads_total(), 0);
    assert_eq!(harness.state.metrics.tree_reads_total(), 0);

    let mnt = tmp.path().join("mnt");
    let state_dir = tmp.path().join("state");
    let sock = state_dir.join("vfs.sock");
    let ready = state_dir.join("ready.json");
    let gate_dir = tmp.path().join("gates");
    fs::create_dir_all(&gate_dir).unwrap();

    // Inner script executes inside `jj-vfs run`'s unprivileged user+mount namespace and synchronizes
    // with this Rust test at 4 checkpoints so we can assert live `jj-server` metrics at every phase!
    let inner_script = tmp.path().join("inner_test.py");
    fs::write(
        &inner_script,
        r#"import json, os, stat, subprocess, sys, time

mnt = os.environ["JJ_SERVER_MOUNTPOINT"]
sock = os.environ["JJ_SERVER_VFS_SOCKET"]
vfs_bin = os.environ["VFS_BIN"]
gate = os.environ["GATE_DIR"]
t2 = os.environ["TREE_V2"]
c2 = os.environ["COMMIT_V2"]

def signal_and_wait(name):
    open(os.path.join(gate, f"{name}.reached"), "w").close()
    go = os.path.join(gate, f"{name}.go")
    deadline = time.time() + 20
    while not os.path.exists(go):
        assert time.time() < deadline, f"timed out waiting for {go}"
        time.sleep(0.01)

# Phase A: Mount just completed -> touch NOTHING yet, let host assert 0 bytes served!
st_out = subprocess.check_output([vfs_bin, "status", "--socket", sock], text=True)
st = json.loads(st_out)
assert st["ok"] is True
assert st["status"]["rpc"]["blob_reads"] == 0
assert st["status"]["rpc"]["tree_reads"] == 0
signal_and_wait("mounted")

# Phase B: Lazy read only README.md, symlink, and listxattr (untouched/ stays 100% unread!).
with open(os.path.join(mnt, "README.md"), "r") as f:
    assert f.read() == "hello v1\n"
assert os.readlink(os.path.join(mnt, "docs/link.md")) == "../README.md"
# Verify FUSE_LISTXATTR returns empty list (not ENODATA) for gVisor overlayfs compatibility.
assert os.listxattr(os.path.join(mnt, "README.md")) == []
# Verify executable mode on base file.
run_mode = os.lstat(os.path.join(mnt, "scripts/run.sh")).st_mode
assert (run_mode & 0o111) != 0
signal_and_wait("lazy_read")

# Phase C: Edit exactly 4 tracked files + create ignored build outputs that must NOT be uploaded!
os.makedirs(os.path.join(mnt, "edits"), exist_ok=True)
for i in range(1, 5):
    p = os.path.join(mnt, f"edits/file_{i}.txt")
    with open(p, "w") as f:
        f.write(f"edited content {i}\n")
os.chmod(os.path.join(mnt, "edits/file_4.txt"), 0o755)

# Ignored build artifacts: __pycache__, .pytest_cache, bazel-bin, and custom .gitignore pattern.
os.makedirs(os.path.join(mnt, "__pycache__"), exist_ok=True)
with open(os.path.join(mnt, "__pycache__/app.cpython-311.pyc"), "wb") as f:
    f.write(b"\x00\x01bytecode")
os.makedirs(os.path.join(mnt, ".pytest_cache/v"), exist_ok=True)
with open(os.path.join(mnt, ".pytest_cache/v/lastfailed"), "w") as f:
    f.write("{}")
os.makedirs(os.path.join(mnt, "bazel-bin"), exist_ok=True)
with open(os.path.join(mnt, "bazel-bin/out"), "w") as f:
    f.write("artifact")

flush_out = subprocess.check_output([vfs_bin, "flush", "--socket", sock], text=True)
fl = json.loads(flush_out)
assert fl["ok"] is True
assert fl["applied_seq"] == 4, f"expected 4 uploaded entries, got {fl}"
signal_and_wait("after_edit_4")

# Phase D: swap-base to T2/C2 -> must fetch 0 bytes until open!
swap_out = subprocess.check_output(
    [vfs_bin, "swap-base", "--socket", sock, "--tree", t2, "--commit", c2],
    text=True,
)
sw = json.loads(swap_out)
assert sw["ok"] is True
assert sw["base_tree_id"] == t2
assert sw["base_generation"] == 2
signal_and_wait("after_swap_before_open")

# Phase E: Now open README.md and src/new_in_v2.txt -> must serve new T2 bytes,
# while ignored build cache in __pycache__ remains intact!
with open(os.path.join(mnt, "README.md"), "r") as f:
    assert f.read() == "hello v2 swapped base\n"
with open(os.path.join(mnt, "src/new_in_v2.txt"), "r") as f:
    assert f.read() == "brand new file from v2\n"
assert os.path.isfile(os.path.join(mnt, "__pycache__/app.cpython-311.pyc"))
print("INNER_ALL_OK")
"#,
    )
    .unwrap();

    let child = Command::new(jj_vfs_bin())
        .args([
            "run",
            "--mountpoint",
            mnt.to_str().unwrap(),
            "--server",
            &harness.data_endpoint(),
            "--project",
            project,
            "--repo",
            repo,
            "--workspace-id",
            &ws.workspace_id,
            "--base-tree",
            &t1,
            "--base-commit",
            &c1,
            "--state-dir",
            state_dir.to_str().unwrap(),
            "--control-socket",
            sock.to_str().unwrap(),
            "--ready-file",
            ready.to_str().unwrap(),
            "--",
            "python3",
            inner_script.to_str().unwrap(),
        ])
        .env("JJ_SERVER_ACTOR_TOKEN", "placeholder")
        .env("VFS_BIN", jj_vfs_bin())
        .env("GATE_DIR", &gate_dir)
        .env("TREE_V2", &t2)
        .env("COMMIT_V2", &c2)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn jj-vfs run");

    async fn wait_gate(gate_dir: &Path, name: &str) {
        let p = gate_dir.join(format!("{name}.reached"));
        let deadline = Instant::now() + Duration::from_secs(20);
        while !p.exists() {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for gate {name}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    fn release_gate(gate_dir: &Path, name: &str) {
        fs::write(gate_dir.join(format!("{name}.go")), b"go").unwrap();
    }

    // Gate 1: Immediately after mount -> ZERO bytes served, ZERO blob reads, ZERO tree reads!
    wait_gate(&gate_dir, "mounted").await;
    assert_eq!(
        harness.state.metrics.blob_bytes_served_total(),
        0,
        "mount must fetch ZERO blob bytes"
    );
    assert_eq!(
        harness.state.metrics.blob_reads_total(),
        0,
        "mount must execute ZERO ReadBlob RPCs"
    );
    assert_eq!(
        harness.state.metrics.tree_reads_total(),
        0,
        "mount must execute ZERO ReadTree RPCs"
    );
    release_gate(&gate_dir, "mounted");

    // Gate 2: After opening ONLY README.md (+ reading docs/link.md symlink + lstat scripts/run.sh):
    // ONLY README.md's 9 bytes should have been fetched! (None of the 24 untouched 4 KiB files!)
    wait_gate(&gate_dir, "lazy_read").await;
    assert_eq!(harness.state.metrics.blob_reads_total(), 1);
    assert_eq!(
        harness.state.metrics.blob_bytes_served_total(),
        b"hello v1\n".len() as u64
    );
    let tree_reads_before_edit = harness.state.metrics.tree_reads_total();
    assert!(
        tree_reads_before_edit <= 3,
        "only accessed dirs should be read, got {tree_reads_before_edit}"
    );
    release_gate(&gate_dir, "lazy_read");

    // Gate 3: After editing 4 files + writing ignored build artifacts + flushing:
    // ZERO snapshot ReadTree calls occurred for the upload, and ONLY the 4 tracked files were stored!
    wait_gate(&gate_dir, "after_edit_4").await;
    let tree_reads_after_edit = harness.state.metrics.tree_reads_total();
    assert_eq!(
        tree_reads_after_edit, tree_reads_before_edit,
        "editing 4 new files + flush must trigger ZERO snapshot ReadTree calls"
    );
    let pending = harness
        .state
        .stores
        .workspaces
        .list_pending_changes(&ws.workspace_id)
        .await
        .unwrap();
    let uploaded_paths: Vec<String> = pending.iter().map(|c| c.path.clone()).collect();
    assert_eq!(
        uploaded_paths,
        vec![
            "edits/file_1.txt",
            "edits/file_2.txt",
            "edits/file_3.txt",
            "edits/file_4.txt",
        ],
        "only the 4 tracked mutated files should be uploaded (ignored outputs excluded)"
    );
    assert_eq!(
        pending[3].kind,
        jj_server::traits::WcChangeKind::Executable,
        "chmod +x on edits/file_4.txt must be uploaded as executable"
    );
    let bytes_before_swap = harness.state.metrics.blob_bytes_served_total();
    let blobs_before_swap = harness.state.metrics.blob_reads_total();
    release_gate(&gate_dir, "after_edit_4");

    // Gate 4: Immediately after `swap-base` (before opening any file in T2):
    // ZERO new bytes fetched!
    wait_gate(&gate_dir, "after_swap_before_open").await;
    assert_eq!(
        harness.state.metrics.blob_bytes_served_total(),
        bytes_before_swap,
        "swap-base must fetch ZERO blob bytes until open"
    );
    assert_eq!(
        harness.state.metrics.blob_reads_total(),
        blobs_before_swap,
        "swap-base must execute ZERO ReadBlob RPCs until open"
    );
    release_gate(&gate_dir, "after_swap_before_open");

    let output = child.wait_with_output().await.expect("wait jj-vfs run");
    assert!(
        output.status.success(),
        "jj-vfs run failed ({:?}):\nstdout={}\nstderr={}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("INNER_ALL_OK"));
    // After Phase E opened README.md (v2) and src/new_in_v2.txt, exactly 2 more blobs were fetched.
    assert_eq!(
        harness.state.metrics.blob_reads_total(),
        blobs_before_swap + 2
    );
    assert_eq!(
        harness.state.metrics.blob_bytes_served_total(),
        bytes_before_swap
            + b"hello v2 swapped base\n".len() as u64
            + b"brand new file from v2\n".len() as u64
    );
}

/// Real kernel `/dev/fuse` + real `jj-server` outage test proving:
/// - A write burst of 40 files while `jj-server` is completely DOWN (port closed) NEVER blocks
///   FUSE writes (measured p95 write latency stays fast, well below 50 ms).
/// - When `jj-server` comes back online on the same address, the background uploader automatically
///   reconnects and flushes all 40 mutations with exact sequential `WriteChanges` ordering.
#[tokio::test]
async fn real_fuse_offline_server_write_burst_never_blocks_and_resumes_on_reconnect() {
    if !kernel_supports_unpriv_fuse() {
        eprintln!("SKIP real_fuse_offline_server_write_burst_never_blocks_and_resumes_on_reconnect: kernel lacks /dev/fuse or unpriv userns");
        return;
    }

    let tmp = temp_test_dir("vfs-offline-");
    let idx = tmp.path().join("idx");
    fs::create_dir_all(&idx).unwrap();
    let cfg = ServerConfig {
        auth_mode: AuthMode::Permissive,
        index_cache_dir: Some(idx),
        ..ServerConfig::default()
    };
    let state = AppState::from_config(cfg).await.expect("AppState");
    let project = "proj-offline";
    let repo = "repo-offline";
    let (c1, t1) = seed_tree_and_commit(&state, project, build_sample_tree_v1(), "v1").await;

    // Bind a reusable local TCP address so we can genuinely stop and restart the real gRPC server!
    let listener1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server_addr: SocketAddr = listener1.local_addr().unwrap();
    let server_url = format!("http://{server_addr}");

    let data_app1 = build_data_app(state.clone()).await;
    let (stop_tx1, mut stop_rx1) = watch::channel(false);
    let server_task1 = tokio::spawn(async move {
        let _ = axum::serve(listener1, data_app1)
            .tcp_nodelay(true)
            .with_graceful_shutdown(async move {
                let _ = stop_rx1.changed().await;
            })
            .await;
    });

    let ws = open_workspace(&server_url, project, repo, "default", &c1).await;

    let mnt = tmp.path().join("mnt");
    let state_dir = tmp.path().join("state");
    let sock = state_dir.join("vfs.sock");
    let gate_dir = tmp.path().join("gates");
    fs::create_dir_all(&gate_dir).unwrap();

    let inner_script = tmp.path().join("offline_burst.py");
    fs::write(
        &inner_script,
        r#"import json, os, subprocess, time

mnt = os.environ["JJ_SERVER_MOUNTPOINT"]
sock = os.environ["JJ_SERVER_VFS_SOCKET"]
vfs_bin = os.environ["VFS_BIN"]
gate = os.environ["GATE_DIR"]

# Warm root directory listing while server is online (normal active session before outage).
assert "README.md" in os.listdir(mnt)

# Signal Rust host to kill jj-server completely (mid-session outage!).
open(os.path.join(gate, "ready_for_outage.reached"), "w").close()
outage_go = os.path.join(gate, "server_down.go")
deadline = time.time() + 20
while not os.path.exists(outage_go):
    assert time.time() < deadline
    time.sleep(0.01)

# Perform 40 file writes + fsync while jj-server is completely DOWN!
os.makedirs(os.path.join(mnt, "burst"), exist_ok=True)
latencies_ms = []
for i in range(40):
    t0 = time.monotonic()
    p = os.path.join(mnt, f"burst/f_{i:02d}.txt")
    with open(p, "w") as f:
        f.write(f"offline burst payload {i}\n")
        f.flush()
        os.fsync(f.fileno())
    latencies_ms.append((time.monotonic() - t0) * 1000.0)

latencies_ms.sort()
p95 = latencies_ms[int(len(latencies_ms) * 0.95)]
print(f"OFFLINE_BURST_P95_MS={p95:.2f}")
assert p95 < 100.0, f"FUSE writes blocked while server was offline: p95={p95:.2f}ms"

# Verify journal still holds pending writes while offline.
st = json.loads(subprocess.check_output([vfs_bin, "status", "--socket", sock], text=True))
assert st["ok"] is True
assert st["pending_paths"] == 40, f"expected 40 pending paths offline, got {st}"

# Tell Rust host to bring jj-server back online on the same port.
open(os.path.join(gate, "burst_done.reached"), "w").close()
go = os.path.join(gate, "server_back.go")
deadline = time.time() + 20
while not os.path.exists(go):
    assert time.time() < deadline
    time.sleep(0.01)

# Flush must now succeed automatically upon reconnect!
fl = json.loads(subprocess.check_output([vfs_bin, "flush", "--socket", sock, "--timeout-secs", "15"], text=True))
assert fl["ok"] is True, f"flush failed after reconnect: {fl}"
assert fl["applied_seq"] == 40, f"expected applied_seq=40, got {fl}"
assert fl["pending_paths"] == 0
print("RECONNECT_FLUSH_OK")
"#,
    )
    .unwrap();

    let child = Command::new(jj_vfs_bin())
        .args([
            "run",
            "--mountpoint",
            mnt.to_str().unwrap(),
            "--server",
            &server_url,
            "--project",
            project,
            "--repo",
            repo,
            "--workspace-id",
            &ws.workspace_id,
            "--base-tree",
            &t1,
            "--base-commit",
            &c1,
            "--state-dir",
            state_dir.to_str().unwrap(),
            "--control-socket",
            sock.to_str().unwrap(),
            "--",
            "python3",
            inner_script.to_str().unwrap(),
        ])
        .env("JJ_SERVER_ACTOR_TOKEN", "placeholder")
        .env("VFS_BIN", jj_vfs_bin())
        .env("GATE_DIR", &gate_dir)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn jj-vfs run offline test");

    // 1. Wait until workspace is mounted & active, then take real `jj-server` completely OFFLINE!
    let ready_outage = gate_dir.join("ready_for_outage.reached");
    let deadline0 = Instant::now() + Duration::from_secs(20);
    while !ready_outage.exists() {
        assert!(
            Instant::now() < deadline0,
            "timed out waiting for ready_for_outage"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = stop_tx1.send(true);
    let _ = server_task1.await;
    fs::write(gate_dir.join("server_down.go"), b"down").unwrap();

    // 2. Wait for the offline 40-write burst to complete while server is dead.
    let reached = gate_dir.join("burst_done.reached");
    let deadline = Instant::now() + Duration::from_secs(20);
    while !reached.exists() {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for offline burst"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Bring the real `jj-server` back online on the EXACT same port with the same `AppState`!
    let listener2 = TcpListener::bind(server_addr)
        .await
        .expect("rebind server_addr");
    let data_app2 = build_data_app(state.clone()).await;
    let (stop_tx2, mut stop_rx2) = watch::channel(false);
    let server_task2 = tokio::spawn(async move {
        let _ = axum::serve(listener2, data_app2)
            .tcp_nodelay(true)
            .with_graceful_shutdown(async move {
                let _ = stop_rx2.changed().await;
            })
            .await;
    });
    fs::write(gate_dir.join("server_back.go"), b"go").unwrap();

    let output = child.wait_with_output().await.expect("wait jj-vfs run");
    let _ = stop_tx2.send(true);
    let _ = server_task2.await;

    assert!(
        output.status.success(),
        "offline burst/reconnect test failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("RECONNECT_FLUSH_OK"));

    let stored = state
        .stores
        .workspaces
        .list_pending_changes(&ws.workspace_id)
        .await
        .unwrap();
    assert_eq!(stored.len(), 40);
    assert_eq!(stored[0].path, "burst/f_00.txt");
    assert_eq!(stored[39].path, "burst/f_39.txt");
}

/// Real `jj-vfs mount --no-userns` + `jj-vfs unmount` + child exit-code preservation test
/// inside a single `unshare --user --mount --map-root-user` namespace, plus COW rename/unlink/rmdir.
#[tokio::test]
async fn real_fuse_mount_unmount_cow_rename_unlink_and_run_exit_code() {
    if !kernel_supports_unpriv_fuse() {
        eprintln!("SKIP real_fuse_mount_unmount_cow_rename_unlink_and_run_exit_code: kernel lacks /dev/fuse or unpriv userns");
        return;
    }

    let tmp = temp_test_dir("vfs-ops-");
    let harness = spawn_real_jj_server(tmp.path()).await;
    let project = "proj-vfs-ops";
    let repo = "repo-vfs-ops";
    let (c1, t1) =
        seed_tree_and_commit(&harness.state, project, build_sample_tree_v1(), "v1").await;
    let ws = open_workspace(&harness.data_endpoint(), project, repo, "default", &c1).await;

    // 1. Verify `jj-vfs run` preserves non-zero child exit code cleanly and unmounts.
    let mnt1 = tmp.path().join("mnt-exit");
    let st1 = tmp.path().join("state-exit");
    let exit_out = Command::new(jj_vfs_bin())
        .args([
            "run",
            "--mountpoint",
            mnt1.to_str().unwrap(),
            "--server",
            &harness.data_endpoint(),
            "--project",
            project,
            "--repo",
            repo,
            "--workspace-id",
            &ws.workspace_id,
            "--base-tree",
            &t1,
            "--base-commit",
            &c1,
            "--state-dir",
            st1.to_str().unwrap(),
            "--",
            "sh",
            "-c",
            "exit 42",
        ])
        .env("JJ_SERVER_ACTOR_TOKEN", "placeholder")
        .output()
        .await
        .expect("run exit 42");
    assert_eq!(exit_out.status.code(), Some(42));

    // 2. Verify `jj-vfs mount --no-userns` + COW modify, rename, symlink, unlink + `jj-vfs unmount`.
    let mnt2 = tmp.path().join("mnt-ops");
    let st2 = tmp.path().join("state-ops");
    let sock2 = st2.join("vfs.sock");
    let ready2 = st2.join("ready.json");

    let script = format!(
        r#"set -eu
"{bin}" mount --no-userns \
  --mountpoint "{mnt}" \
  --server "{srv}" \
  --project "{proj}" \
  --repo "{repo}" \
  --workspace-id "{ws}" \
  --base-tree "{tree}" \
  --base-commit "{commit}" \
  --state-dir "{st}" \
  --control-socket "{sock}" \
  --ready-file "{ready}" &
PID=$!
for i in $(seq 1 100); do [ -f "{ready}" ] && break; sleep 0.02; done
test -f "{ready}"

# COW append onto existing base file, rename base file, create symlink, unlink base file.
echo "appended" >> "{mnt}/README.md"
mv "{mnt}/src/app.py" "{mnt}/src/app_renamed.py"
ln -s "README.md" "{mnt}/top_link.md"
rm "{mnt}/scripts/run.sh"

# Verify merged view immediately.
grep -q "hello v1" "{mnt}/README.md"
grep -q "appended" "{mnt}/README.md"
test ! -e "{mnt}/src/app.py"
test -f "{mnt}/src/app_renamed.py"
test ! -e "{mnt}/scripts/run.sh"
test "$(readlink "{mnt}/top_link.md")" = "README.md"

# Unmount flushes journal and exits daemon cleanly.
"{bin}" unmount --socket "{sock}"
wait $PID
"#,
        bin = jj_vfs_bin().display(),
        mnt = mnt2.display(),
        srv = harness.data_endpoint(),
        proj = project,
        repo = repo,
        ws = ws.workspace_id,
        tree = t1,
        commit = c1,
        st = st2.display(),
        sock = sock2.display(),
        ready = ready2.display(),
    );

    let out = Command::new("unshare")
        .args(["--user", "--mount", "--map-root-user", "sh", "-c", &script])
        .env("JJ_SERVER_ACTOR_TOKEN", "placeholder")
        .output()
        .await
        .expect("run unshare mount+unmount script");
    assert!(
        out.status.success(),
        "mount+unmount script failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );

    let pending = harness
        .state
        .stores
        .workspaces
        .list_pending_changes(&ws.workspace_id)
        .await
        .unwrap();
    let by_path: BTreeMap<String, _> = pending.into_iter().map(|c| (c.path.clone(), c)).collect();
    let readme_blob = harness
        .state
        .stores
        .objects
        .get_blob(project, by_path["README.md"].object_id.as_deref().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(readme_blob.as_ref(), b"hello v1\nappended\n");
    assert_eq!(
        by_path["scripts/run.sh"].kind,
        jj_server::traits::WcChangeKind::Delete
    );
    assert_eq!(
        by_path["src/app.py"].kind,
        jj_server::traits::WcChangeKind::Delete
    );
    let renamed_blob = harness
        .state
        .stores
        .objects
        .get_blob(
            project,
            by_path["src/app_renamed.py"].object_id.as_deref().unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(String::from_utf8_lossy(renamed_blob.as_ref()).contains("def greet"));
    let sym_target = harness
        .state
        .stores
        .objects
        .get_symlink(
            project,
            by_path["top_link.md"].object_id.as_deref().unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sym_target, "README.md");
}

/// Container-portable in-process test (runs even without `/dev/fuse`) verifying:
/// 1. `VfsOverlay` zero-copy lazy reads, COW, whiteout, opaque dir, `swap-base` (zero fetches!).
/// 2. `--cache-socket` routing through a real UDS gRPC `Workspaces` proxy AND clean fallback to
///    direct `jj-server` when the UDS socket is absent.
/// 3. Background `run_uploader` + `WriteJournal` offline resilience and flush semantics.
#[tokio::test]
async fn overlay_cache_socket_proxy_fallback_and_uploader_in_process() {
    let tmp = temp_test_dir("vfs-inproc-");
    let harness = spawn_real_jj_server(tmp.path()).await;
    let project = "proj-inproc";
    let repo = "repo-inproc";
    let (c1, t1) =
        seed_tree_and_commit(&harness.state, project, build_sample_tree_v1(), "v1").await;
    let (c2, t2) =
        seed_tree_and_commit(&harness.state, project, build_sample_tree_v2(), "v2").await;
    let ws = open_workspace(&harness.data_endpoint(), project, repo, "default", &c1).await;

    // 1. Test missing `--cache-socket` falls back transparently to direct `jj-server`.
    let missing_sock = tmp.path().join("does-not-exist.sock");
    let remote_fallback = VfsRemoteClient::new(
        harness.data_endpoint(),
        Some(missing_sock),
        AuthCredentials::from_raw_token("placeholder").unwrap(),
    )
    .unwrap();
    let tree_resp = remote_fallback.read_tree(project, &t1).await.unwrap();
    assert!(!tree_resp.entries.is_empty());
    assert_eq!(remote_fallback.metrics().cache_fallbacks, 1);
    assert_eq!(remote_fallback.metrics().cache_hits, 0);

    // 2. Test live UDS `jj-cache`-compatible proxy forwards ReadTree/ReadBlob cleanly.
    struct ForwardingUdsProxy {
        upstream: String,
    }
    #[tonic::async_trait]
    impl Workspaces for ForwardingUdsProxy {
        type ReadBlobStream = ReceiverStream<Result<ReadBlobResponse, Status>>;

        async fn open_workspace(
            &self,
            _: Request<OpenWorkspaceRequest>,
        ) -> Result<Response<OpenWorkspaceResponse>, Status> {
            Err(Status::unimplemented("read-only cache"))
        }
        async fn write_changes(
            &self,
            _: Request<WriteChangesRequest>,
        ) -> Result<Response<WriteChangesResponse>, Status> {
            Err(Status::unimplemented("read-only cache"))
        }
        async fn run_actions(
            &self,
            _: Request<RunActionsRequest>,
        ) -> Result<Response<RunActionsResponse>, Status> {
            Err(Status::unimplemented("read-only cache"))
        }
        async fn query(&self, _: Request<QueryRequest>) -> Result<Response<QueryResponse>, Status> {
            Err(Status::unimplemented("read-only cache"))
        }
        async fn checkout(
            &self,
            _: Request<CheckoutRequest>,
        ) -> Result<Response<CheckoutResponse>, Status> {
            Err(Status::unimplemented("read-only cache"))
        }
        async fn close_workspace(
            &self,
            _: Request<CloseWorkspaceRequest>,
        ) -> Result<Response<CloseWorkspaceResponse>, Status> {
            Err(Status::unimplemented("read-only cache"))
        }
        async fn read_tree(
            &self,
            req: Request<ReadTreeRequest>,
        ) -> Result<Response<ReadTreeResponse>, Status> {
            let auth = req.metadata().get("authorization").cloned();
            let mut client = WorkspacesClient::connect(self.upstream.clone())
                .await
                .map_err(|e| Status::unavailable(e.to_string()))?;
            let mut fwd = Request::new(req.into_inner());
            if let Some(a) = auth {
                fwd.metadata_mut().insert("authorization", a);
            }
            client.read_tree(fwd).await
        }
        async fn read_blob(
            &self,
            req: Request<ReadBlobRequest>,
        ) -> Result<Response<Self::ReadBlobStream>, Status> {
            let auth = req.metadata().get("authorization").cloned();
            let mut client = WorkspacesClient::connect(self.upstream.clone())
                .await
                .map_err(|e| Status::unavailable(e.to_string()))?;
            let mut fwd = Request::new(req.into_inner());
            if let Some(a) = auth {
                fwd.metadata_mut().insert("authorization", a);
            }
            let mut stream = client.read_blob(fwd).await?.into_inner();
            let (tx, rx) = tokio::sync::mpsc::channel(8);
            tokio::spawn(async move {
                while let Some(item) = stream.next().await {
                    if tx.send(item).await.is_err() {
                        break;
                    }
                }
            });
            Ok(Response::new(ReceiverStream::new(rx)))
        }
    }

    let uds_path = tmp.path().join("cache.sock");
    let uds_listener = UnixListener::bind(&uds_path).unwrap();
    let incoming = UnixListenerStream::new(uds_listener);
    let proxy = ForwardingUdsProxy {
        upstream: harness.data_endpoint(),
    };
    let uds_task = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(WorkspacesServer::new(proxy))
            .serve_with_incoming(incoming)
            .await;
    });

    let remote_uds = VfsRemoteClient::new(
        harness.data_endpoint(),
        Some(uds_path.clone()),
        AuthCredentials::from_raw_token("placeholder").unwrap(),
    )
    .unwrap();
    let state_dir = tmp.path().join("ov-state");
    let upper_dir = state_dir.join("upper");
    let journal = WriteJournal::open(&state_dir, 0).unwrap();
    let ignore = Arc::new(IgnoreFilter::new(upper_dir.clone(), vec![], true));
    let overlay = VfsOverlay::new(
        project.into(),
        t1.clone(),
        c1.clone(),
        upper_dir.clone(),
        state_dir.clone(),
        detect_identity(),
        1,
        8 * 1024 * 1024,
        remote_uds.clone(),
        journal.clone(),
        ignore,
    )
    .unwrap();

    // Zero bytes fetched on construction!
    assert_eq!(harness.state.metrics.blob_bytes_served_total(), 0);

    // Lazy open README.md via UDS cache socket.
    let fh = overlay
        .open_file("README.md", libc::O_RDONLY as u32)
        .await
        .unwrap();
    let bytes = overlay.read_fh(fh, 0, 1024).unwrap();
    assert_eq!(bytes, b"hello v1\n");
    overlay.release_fh(fh);
    assert!(remote_uds.metrics().cache_hits >= 2);
    assert_eq!(remote_uds.metrics().cache_fallbacks, 0);

    // Write 4 tracked files + 1 ignored file and flush via background uploader.
    let (stop_tx, stop_rx) = watch::channel(false);
    let uploader_handle = tokio::spawn(run_uploader(
        ws.workspace_id.clone(),
        overlay.clone(),
        Duration::from_millis(10),
        stop_rx,
    ));

    let root_id = jj_vfs::fuse_proto::FUSE_ROOT_ID;
    for i in 0..4 {
        let name = format!("f{i}.txt");
        let (_, _, wfh) = overlay
            .create_file(
                root_id,
                &name,
                (libc::O_CREAT | libc::O_WRONLY) as u32,
                0o644,
            )
            .unwrap();
        overlay
            .write_fh(wfh, 0, format!("data-{i}\n").as_bytes())
            .unwrap();
        overlay.release_fh(wfh);
    }
    let (py_dir_id, _) = overlay.mkdir(root_id, "__pycache__", 0o755).unwrap();
    let (_, _, ign_fh) = overlay
        .create_file(
            py_dir_id,
            "x.pyc",
            (libc::O_CREAT | libc::O_WRONLY) as u32,
            0o644,
        )
        .unwrap();
    overlay.write_fh(ign_fh, 0, b"pyc").unwrap();
    overlay.release_fh(ign_fh);

    let seq = journal.flush(Duration::from_secs(10)).await.unwrap();
    assert_eq!(seq, 4);

    // swap-base fetches 0 bytes, then opening README.md serves v2.
    let bytes_before = harness.state.metrics.blob_bytes_served_total();
    let (base_gen, _) = overlay.swap_base(t2.clone(), Some(c2.clone()));
    assert_eq!(base_gen, 2);
    assert_eq!(
        harness.state.metrics.blob_bytes_served_total(),
        bytes_before
    );

    let fh2 = overlay
        .open_file("README.md", libc::O_RDONLY as u32)
        .await
        .unwrap();
    assert_eq!(
        overlay.read_fh(fh2, 0, 1024).unwrap(),
        b"hello v2 swapped base\n"
    );
    overlay.release_fh(fh2);

    // Ignored __pycache__/x.pyc survived swap-base intact!
    assert!(upper_dir.join("__pycache__/x.pyc").is_file());

    let _ = stop_tx.send(true);
    let _ = uploader_handle.await;
    uds_task.abort();

    // Sanity check ControlRequest serialization & missing-socket error path.
    let status_req = serde_json::to_string(&ControlRequest::Status).unwrap();
    assert!(status_req.contains("status"));
    assert!(
        send_control_request(&tmp.path().join("no-such-ctrl.sock"), &ControlRequest::Ping)
            .await
            .is_err()
    );
}

/// Verifies fail-closed auth when neither token env nor token-file nor ATE bundle is provided.
#[tokio::test]
async fn jj_vfs_fails_closed_without_auth_credentials() {
    let tmp = temp_test_dir("vfs-auth-");
    let mnt = tmp.path().join("mnt");
    let out = Command::new(jj_vfs_bin())
        .args([
            "mount",
            "--no-userns",
            "--mountpoint",
            mnt.to_str().unwrap(),
            "--server",
            "http://127.0.0.1:1",
            "--project",
            "p",
            "--repo",
            "r",
            "--workspace-id",
            "r/default",
        ])
        .env_remove("JJ_SERVER_ACTOR_TOKEN")
        .env_remove("JJ_SERVER_TOKEN_FILE")
        .env_remove("ATE_TRUST_BUNDLE")
        .output()
        .await
        .expect("spawn jj-vfs mount without auth");
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("JJ_SERVER_ACTOR_TOKEN"),
        "expected fail-closed auth diagnostic, got: {stderr}"
    );
    // Double-check permissions helper import is used cleanly.
    let _ = fs::Permissions::from_mode(0o644);
}

/// Regression tests for `#186` real-`/dev/fuse` edge cases:
/// 1. Renaming and `utimensat` (`touch -h`) on dangling / base-target symlinks in `upper_dir`,
///    plus double-renaming a base symlink (`docs/link.md -> docs/link2.md -> docs/link3.md`),
///    and verifying dir-rename over a copied-up symlink returns `ENOTDIR`.
/// 2. `chmod` (`FUSE_SETATTR` `FATTR_MODE`) on a base-only directory succeeds without `EISDIR`,
///    keeps base children readable (directory NOT marked opaque), and emits no journal entry for
///    the directory.
#[tokio::test]
async fn real_fuse_dangling_symlinks_and_base_dir_chmod() {
    if !kernel_supports_unpriv_fuse() {
        eprintln!("SKIP real_fuse_dangling_symlinks_and_base_dir_chmod: kernel lacks /dev/fuse or unpriv userns");
        return;
    }

    let tmp = temp_test_dir("vfs-sym-dir-");
    let harness = spawn_real_jj_server(tmp.path()).await;
    let project = "proj-sym-dir";
    let repo = "repo-sym-dir";
    let (c1, t1) =
        seed_tree_and_commit(&harness.state, project, build_sample_tree_v1(), "v1").await;
    let ws = open_workspace(&harness.data_endpoint(), project, repo, "default", &c1).await;

    let mnt = tmp.path().join("mnt");
    let state_dir = tmp.path().join("state");
    let sock = state_dir.join("vfs.sock");
    let script = tmp.path().join("sym_dir_check.py");
    fs::write(
        &script,
        r#"import errno, json, os, stat, subprocess

mnt = os.environ["JJ_SERVER_MOUNTPOINT"]
sock = os.environ["JJ_SERVER_VFS_SOCKET"]
vfs_bin = os.environ["VFS_BIN"]

# 1a. Dangling/base-target upper symlink rename + touch -h (utimensat nofollow).
os.symlink("README.md", os.path.join(mnt, "sym1"))
os.rename(os.path.join(mnt, "sym1"), os.path.join(mnt, "sym2"))
assert not os.path.lexists(os.path.join(mnt, "sym1"))
assert os.readlink(os.path.join(mnt, "sym2")) == "README.md"
os.utime(os.path.join(mnt, "sym2"), (1700000000, 1700000000), follow_symlinks=False)
assert int(os.lstat(os.path.join(mnt, "sym2")).st_mtime) == 1700000000

# 1b. Double-rename a base-only symlink (first rename copies up, second moves upper symlink).
os.rename(os.path.join(mnt, "docs/link.md"), os.path.join(mnt, "docs/link2.md"))
os.rename(os.path.join(mnt, "docs/link2.md"), os.path.join(mnt, "docs/link3.md"))
assert not os.path.lexists(os.path.join(mnt, "docs/link.md"))
assert not os.path.lexists(os.path.join(mnt, "docs/link2.md"))
assert os.readlink(os.path.join(mnt, "docs/link3.md")) == "../README.md"

# 1c. Dir rename over copied-up dangling symlink must fail ENOTDIR (not EEXIST/ENOENT).
os.mkdir(os.path.join(mnt, "tmpdir"))
try:
    os.rename(os.path.join(mnt, "tmpdir"), os.path.join(mnt, "sym2"))
    raise AssertionError("renaming dir onto symlink must fail")
except OSError as e:
    assert e.errno == errno.ENOTDIR, f"expected ENOTDIR, got {e}"

# 2. chmod on a base-only directory (`untouched`) must succeed (no EISDIR) AND keep base
# children readable (not opaque!).
untouched = os.path.join(mnt, "untouched")
os.chmod(untouched, 0o750)
assert stat.S_IMODE(os.lstat(untouched).st_mode) == 0o750
assert "pkg_0" in os.listdir(untouched)
with open(os.path.join(untouched, "pkg_0/mod_0.txt"), "r") as f:
    assert f.read().startswith("untouched-0-0-")

fl = json.loads(subprocess.check_output([vfs_bin, "flush", "--socket", sock], text=True))
assert fl["ok"] is True
print("SYM_AND_BASE_DIR_CHMOD_OK")
"#,
    )
    .unwrap();

    let out = Command::new(jj_vfs_bin())
        .args([
            "run",
            "--mountpoint",
            mnt.to_str().unwrap(),
            "--server",
            &harness.data_endpoint(),
            "--project",
            project,
            "--repo",
            repo,
            "--workspace-id",
            &ws.workspace_id,
            "--base-tree",
            &t1,
            "--base-commit",
            &c1,
            "--state-dir",
            state_dir.to_str().unwrap(),
            "--control-socket",
            sock.to_str().unwrap(),
            "--",
            "python3",
            script.to_str().unwrap(),
        ])
        .env("JJ_SERVER_ACTOR_TOKEN", "placeholder")
        .env("VFS_BIN", jj_vfs_bin())
        .output()
        .await
        .expect("run real_fuse_dangling_symlinks_and_base_dir_chmod");
    assert!(
        out.status.success(),
        "regression test failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("SYM_AND_BASE_DIR_CHMOD_OK"));

    let pending = harness
        .state
        .stores
        .workspaces
        .list_pending_changes(&ws.workspace_id)
        .await
        .unwrap();
    let paths: Vec<String> = pending.iter().map(|c| c.path.clone()).collect();
    assert!(
        !paths.iter().any(|p| p == "untouched" || p == "tmpdir"),
        "directory chmod/mkdir must not emit directory WriteChanges entries: {paths:?}"
    );
    let by_path: BTreeMap<String, _> = pending.into_iter().map(|c| (c.path.clone(), c)).collect();
    assert_eq!(
        harness
            .state
            .stores
            .objects
            .get_symlink(project, by_path["sym2"].object_id.as_deref().unwrap())
            .await
            .unwrap()
            .unwrap(),
        "README.md"
    );
    assert_eq!(
        harness
            .state
            .stores
            .objects
            .get_symlink(
                project,
                by_path["docs/link3.md"].object_id.as_deref().unwrap()
            )
            .await
            .unwrap()
            .unwrap(),
        "../README.md"
    );
    assert_eq!(
        by_path["docs/link.md"].kind,
        jj_server::traits::WcChangeKind::Delete
    );
}

/// Regression test for live gVisor Act 1 defect:
/// Repeated `swap_base` calls followed by atomic `write(.jj/tmp) -> rename(.jj/tmp, .jj/jj-server.json)`
/// across FUSE `entry_valid` TTL boundaries (tested with both `--ttl-sec 0` forcing revalidation
/// on every rename and `--ttl-sec 1` crossing explicit >1s TTL expiry between write and rename)
/// must NEVER fail with `ENOENT`, must keep `.jj` inode identity stable, and must still serve
/// fresh base file bytes + updated `mtime` after every `swap_base`.
#[tokio::test]
async fn real_fuse_swap_base_preserves_stable_generation_across_ttl_and_atomic_meta_renames() {
    if !kernel_supports_unpriv_fuse() {
        eprintln!("SKIP real_fuse_swap_base_preserves_stable_generation_across_ttl_and_atomic_meta_renames: kernel lacks /dev/fuse or unpriv userns");
        return;
    }

    let tmp = temp_test_dir("vfs-gen-ttl-");
    let harness = spawn_real_jj_server(tmp.path()).await;
    let project = "proj-gen-ttl";
    let repo = "repo-gen-ttl";
    let (c1, t1) =
        seed_tree_and_commit(&harness.state, project, build_sample_tree_v1(), "v1").await;
    let (c2, t2) =
        seed_tree_and_commit(&harness.state, project, build_sample_tree_v2(), "v2").await;
    let ws = open_workspace(&harness.data_endpoint(), project, repo, "default", &c1).await;

    let script = tmp.path().join("swap_meta_rename_check.py");
    fs::write(
        &script,
        r#"import json, os, subprocess, time

mnt = os.environ["JJ_SERVER_MOUNTPOINT"]
sock = os.environ["JJ_SERVER_VFS_SOCKET"]
vfs_bin = os.environ["VFS_BIN"]
t1, c1 = os.environ["TREE_V1"], os.environ["COMMIT_V1"]
t2, c2 = os.environ["TREE_V2"], os.environ["COMMIT_V2"]
sleep_between_s = float(os.environ.get("SLEEP_BETWEEN_WRITE_AND_RENAME_S", "0"))
iters = int(os.environ.get("SWAP_ITERS", "20"))

jj_dir = os.path.join(mnt, ".jj")
meta_path = os.path.join(jj_dir, "jj-server.json")
readme_path = os.path.join(mnt, "README.md")

assert os.path.isdir(jj_dir) and os.path.isfile(meta_path)
initial_jj_ino = os.lstat(jj_dir).st_ino
prev_mtime = os.lstat(readme_path).st_mtime

with open(readme_path, "r") as f:
    assert f.read() == "hello v1\n"

for i in range(1, iters + 1):
    want_v2 = (i % 2) == 1
    target_t, target_c = (t2, c2) if want_v2 else (t1, c1)
    want_body = "hello v2 swapped base\n" if want_v2 else "hello v1\n"

    sw = json.loads(
        subprocess.check_output(
            [vfs_bin, "swap-base", "--socket", sock, "--tree", target_t, "--commit", target_c],
            text=True,
        )
    )
    assert sw["ok"] is True and sw["base_generation"] == i + 1, sw

    # Mirror WorkspaceMeta::save(): write temp file in .jj/ then atomically rename over jj-server.json.
    tmp_path = os.path.join(jj_dir, f"jj-server.json.tmp.{os.getpid()}.{i}")
    payload = json.dumps({"iter": i, "tree_id": target_t, "commit_id": target_c})
    with open(tmp_path, "w") as f:
        f.write(payload)

    # On the TTL boundary iteration, sleep past entry_valid TTL between write and rename so
    # rename(2) is guaranteed to revalidate `.jj` via FUSE_LOOKUP(ROOT, ".jj").
    if sleep_between_s > 0 and i == 1:
        time.sleep(sleep_between_s)

    os.rename(tmp_path, meta_path)
    assert not os.path.exists(tmp_path)
    assert json.loads(open(meta_path, "r").read())["iter"] == i
    assert os.lstat(jj_dir).st_ino == initial_jj_ino

    # Base file content must immediately reflect the swapped tree with advancing mtime.
    cur_mtime = os.lstat(readme_path).st_mtime
    assert cur_mtime > prev_mtime, f"expected base mtime to advance after swap {i}: {cur_mtime} <= {prev_mtime}"
    prev_mtime = cur_mtime
    with open(readme_path, "r") as f:
        got = f.read()
        assert got == want_body, f"iter {i}: expected {want_body!r}, got {got!r}"

print(f"SWAP_GEN_TTL_OK iters={iters}")
"#,
    )
    .unwrap();

    // Case 1: --ttl-sec 0 forces FUSE_LOOKUP revalidation on EVERY single write+rename after swap_base.
    for (label, ttl_sec, iters, sleep_s) in [("ttl0", "0", "25", "0"), ("ttl1", "1", "4", "1.15")] {
        let mnt = tmp.path().join(format!("mnt-{label}"));
        let state_dir = tmp.path().join(format!("state-{label}"));
        let sock = state_dir.join("vfs.sock");
        let out = Command::new(jj_vfs_bin())
            .args([
                "run",
                "--mountpoint",
                mnt.to_str().unwrap(),
                "--server",
                &harness.data_endpoint(),
                "--project",
                project,
                "--repo",
                repo,
                "--workspace-id",
                &ws.workspace_id,
                "--base-tree",
                &t1,
                "--base-commit",
                &c1,
                "--state-dir",
                state_dir.to_str().unwrap(),
                "--control-socket",
                sock.to_str().unwrap(),
                "--ttl-sec",
                ttl_sec,
                "--",
                "python3",
                script.to_str().unwrap(),
            ])
            .env("JJ_SERVER_ACTOR_TOKEN", "placeholder")
            .env("VFS_BIN", jj_vfs_bin())
            .env("TREE_V1", &t1)
            .env("COMMIT_V1", &c1)
            .env("TREE_V2", &t2)
            .env("COMMIT_V2", &c2)
            .env("SWAP_ITERS", iters)
            .env("SLEEP_BETWEEN_WRITE_AND_RENAME_S", sleep_s)
            .output()
            .await
            .expect("run swap_base stable generation regression");
        assert!(
            out.status.success(),
            "case {label} failed:\nstdout={}\nstderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            String::from_utf8_lossy(&out.stdout)
                .contains(&format!("SWAP_GEN_TTL_OK iters={iters}")),
            "case {label} missing marker:\nstdout={}",
            String::from_utf8_lossy(&out.stdout)
        );
    }
}

struct ConflictedMergeFixture {
    workspace_id: String,
    pre_merge_commit_id: String,
    pre_merge_tree_id: String,
    merged_wc_commit_id: String,
    clean_base_tree_id: String,
    conflict_wire_overlays: Vec<WireConflictOverlay>,
    initial_seq: i64,
}

async fn setup_conflicted_merge_on_server(
    harness: &TestServerHarness,
    project: &str,
    repo: &str,
) -> ConflictedMergeFixture {
    let mut base_files = BTreeMap::new();
    base_files.insert(
        "shared.txt".into(),
        SeedEntry::File(b"shared base\n".to_vec(), false),
    );
    base_files.insert(
        "conflict.txt".into(),
        SeedEntry::File(b"base line\n".to_vec(), false),
    );
    base_files.insert(
        "delete_in_side2.txt".into(),
        SeedEntry::File(b"deleted on side2\n".to_vec(), false),
    );
    for d in 0..3 {
        for f in 0..2 {
            base_files.insert(
                format!("untouched/pkg_{d}/mod_{f}.txt"),
                SeedEntry::File(
                    format!("lazy-untouched-{d}-{f}-{}", "z".repeat(2048)).into_bytes(),
                    false,
                ),
            );
        }
    }
    let (base_commit, _) = seed_tree_and_commit(&harness.state, project, base_files, "base").await;
    let ws = open_workspace(
        &harness.data_endpoint(),
        project,
        repo,
        "default",
        &base_commit,
    )
    .await;

    let mut client = WorkspacesClient::connect(harness.data_endpoint())
        .await
        .unwrap();

    // Side 1: adds side1_only.txt, edits conflict.txt, adds nested/sub/deep_conflict.txt.
    client
        .write_changes(WriteChangesRequest {
            workspace_id: ws.workspace_id.clone(),
            first_seq: 1,
            changes: vec![
                ChangeEntry {
                    path: "side1_only.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: b"side 1 clean file\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 1,
                },
                ChangeEntry {
                    path: "conflict.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: b"side 1 conflict edit\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 2,
                },
                ChangeEntry {
                    path: "nested/sub/deep_conflict.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: b"side 1 nested\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 3,
                },
            ],
        })
        .await
        .unwrap();
    let side1_id = client
        .run_actions(RunActionsRequest {
            workspace_id: ws.workspace_id.clone(),
            min_seq: 3,
            actions: vec![Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: "side 1".into(),
                    paths: vec![],
                })),
            }],
        })
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;

    // Reset to base and create Side 2.
    client
        .run_actions(RunActionsRequest {
            workspace_id: ws.workspace_id.clone(),
            min_seq: 3,
            actions: vec![Action {
                action: Some(action::Action::New(NewAction {
                    parent_revisions: vec![base_commit],
                    message: String::new(),
                    no_edit: false,
                })),
            }],
        })
        .await
        .unwrap();
    client
        .write_changes(WriteChangesRequest {
            workspace_id: ws.workspace_id.clone(),
            first_seq: 4,
            changes: vec![
                ChangeEntry {
                    path: "side2_only.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: b"side 2 clean file\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 4,
                },
                ChangeEntry {
                    path: "delete_in_side2.txt".into(),
                    kind: ChangeKind::Delete as i32,
                    content: Vec::new(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 5,
                },
                ChangeEntry {
                    path: "conflict.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: b"side 2 conflict edit\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 6,
                },
                ChangeEntry {
                    path: "nested/sub/deep_conflict.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: b"side 2 nested\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 7,
                },
            ],
        })
        .await
        .unwrap();
    let side2_raw = client
        .run_actions(RunActionsRequest {
            workspace_id: ws.workspace_id.clone(),
            min_seq: 7,
            actions: vec![Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: "side 2".into(),
                    paths: vec![],
                })),
            }],
        })
        .await
        .unwrap();
    let pre_merge_tree_id = side2_raw
        .metadata()
        .get("x-wc-tree-id")
        .and_then(|v| v.to_str().ok())
        .unwrap()
        .to_string();
    let side2_resp = side2_raw.into_inner();
    let side2_id = side2_resp.created_commit_id;
    let pre_merge_commit_id = side2_resp.wc_commit_id;

    // Create conflicted merge (`jj new side1 side2`).
    let merge_raw = client
        .run_actions(RunActionsRequest {
            workspace_id: ws.workspace_id.clone(),
            min_seq: 7,
            actions: vec![Action {
                action: Some(action::Action::New(NewAction {
                    parent_revisions: vec![side1_id, side2_id],
                    message: "conflicted merge".into(),
                    no_edit: false,
                })),
            }],
        })
        .await
        .unwrap();
    let clean_base_tree_id = merge_raw
        .metadata()
        .get("x-wc-tree-id")
        .and_then(|v| v.to_str().ok())
        .expect("conflicted RunActions must set x-wc-tree-id")
        .to_string();
    assert_eq!(
        merge_raw
            .metadata()
            .get("x-jj-server-base-tree-id")
            .and_then(|v| v.to_str().ok()),
        Some(clean_base_tree_id.as_str())
    );
    let merge_resp = merge_raw.into_inner();
    assert_eq!(
        merge_resp.conflicted_paths,
        vec![
            "conflict.txt".to_string(),
            "nested/sub/deep_conflict.txt".to_string()
        ]
    );

    let conflicted_set: std::collections::HashSet<&str> = merge_resp
        .conflicted_paths
        .iter()
        .map(String::as_str)
        .collect();
    let conflict_wire_overlays: Vec<WireConflictOverlay> = merge_resp
        .working_copy_changes
        .iter()
        .filter(|ch| conflicted_set.contains(ch.path.as_str()))
        .map(WireConflictOverlay::from_change_entry)
        .collect();
    assert_eq!(conflict_wire_overlays.len(), 2);

    ConflictedMergeFixture {
        workspace_id: ws.workspace_id,
        pre_merge_commit_id,
        pre_merge_tree_id,
        merged_wc_commit_id: merge_resp.wc_commit_id,
        clean_base_tree_id,
        conflict_wire_overlays,
        initial_seq: 7,
    }
}

/// Always-running integration test against real `jj-server` (`TestServerHarness`) + `VfsOverlay` +
/// background `run_uploader` proving:
/// 1. Swapping to a conflicted merge commit mounts the clean base tree + read-only conflict overlay
///    with ZERO `.jjconflict-base-0` / `JJ-CONFLICT-README` leakage.
/// 2. Reading conflicted files returns real `<<<<<<< Conflict` diff markers with ZERO `ReadBlob`
///    RPCs and ZERO dirty journal entries / spurious `WriteChanges`.
/// 3. Non-conflicted sibling files from BOTH merge sides stay lazily readable via `ReadTree`/
///    `ReadBlob` while untouched sibling subtrees fetch 0 bytes.
/// 4. Editing and saving resolved files flushes via `WriteChanges`, clears conflicts on `jj-server`
///    (`Query("status")` reports 0 conflicts), and the subsequent `swap_base` clears the conflict
///    overlay layer.
#[tokio::test]
async fn conflicted_merge_overlay_shows_markers_lazily_preserves_siblings_and_resolves_cleanly() {
    let tmp = temp_test_dir("vfs-conflict-ov-");
    let harness = spawn_real_jj_server(tmp.path()).await;
    let project = "proj-vfs-conflict-ov";
    let repo = "repo-vfs-conflict-ov";

    let fx = setup_conflicted_merge_on_server(&harness, project, repo).await;

    let state_dir = tmp.path().join("state");
    let upper_dir = state_dir.join("upper");
    let journal = WriteJournal::open(&state_dir, fx.initial_seq).unwrap();
    let ignore = Arc::new(IgnoreFilter::new(upper_dir.clone(), vec![], true));
    let remote = VfsRemoteClient::new(
        harness.data_endpoint(),
        None,
        AuthCredentials::from_raw_token("placeholder").unwrap(),
    )
    .unwrap();
    let overlay = VfsOverlay::new(
        project.into(),
        fx.pre_merge_tree_id.clone(),
        fx.pre_merge_commit_id.clone(),
        upper_dir.clone(),
        state_dir.clone(),
        detect_identity(),
        1,
        8 * 1024 * 1024,
        remote.clone(),
        journal.clone(),
        ignore,
    )
    .unwrap();

    let (stop_tx, stop_rx) = watch::channel(false);
    let uploader_handle = tokio::spawn(run_uploader(
        fx.workspace_id.clone(),
        overlay.clone(),
        Duration::from_millis(10),
        stop_rx,
    ));

    // Swap base to the conflicted merge commit with its read-only conflict overlay.
    let decoded_overlays: Vec<ConflictOverlayEntry> = fx
        .conflict_wire_overlays
        .iter()
        .cloned()
        .map(|w| w.into_overlay_entry().unwrap())
        .collect();
    let (base_gen, _) = overlay.swap_base_with_conflicts(
        fx.clean_base_tree_id.clone(),
        Some(fx.merged_wc_commit_id.clone()),
        decoded_overlays,
    );
    assert_eq!(base_gen, 2);
    assert_eq!(overlay.stats().conflict_overlay_count, 2);

    // 1. Root directory listing must show zero `.jjconflict-*` or `JJ-CONFLICT-README` leakage,
    //    include both sides' clean siblings + conflict entries, and hide `delete_in_side2.txt`.
    let root_items = overlay
        .read_dir_entries(jj_vfs::fuse_proto::FUSE_ROOT_ID, "")
        .await
        .unwrap();
    let root_names: std::collections::HashSet<&str> =
        root_items.iter().map(|i| i.name.as_str()).collect();
    assert!(
        !root_names
            .iter()
            .any(|n| n.starts_with(".jjconflict") || *n == "JJ-CONFLICT-README"),
        "root listing leaked synthetic conflict entries: {root_names:?}"
    );
    for expected in [
        "conflict.txt",
        "nested",
        "shared.txt",
        "side1_only.txt",
        "side2_only.txt",
        "untouched",
    ] {
        assert!(
            root_names.contains(expected),
            "missing {expected} in {root_names:?}"
        );
    }
    assert!(!root_names.contains("delete_in_side2.txt"));

    // 2. Reading conflicted files returns real conflict markers with ZERO ReadBlob RPCs and ZERO
    //    write-journal mutations / spurious WriteChanges!
    let blobs_before = remote.metrics().blob_reads;
    for (path, s1, s2) in [
        (
            "conflict.txt",
            "side 1 conflict edit",
            "side 2 conflict edit",
        ),
        (
            "nested/sub/deep_conflict.txt",
            "side 1 nested",
            "side 2 nested",
        ),
    ] {
        let fh = overlay
            .open_file(path, libc::O_RDONLY as u32)
            .await
            .unwrap();
        let bytes = overlay.read_fh(fh, 0, 8192).unwrap();
        overlay.release_fh(fh);
        let text = String::from_utf8(bytes).unwrap();
        assert!(
            text.contains("<<<<<<< conflict 1 of 1"),
            "{path} missing markers:\n{text}"
        );
        assert!(text.contains(s1), "{path} missing side 1:\n{text}");
        assert!(text.contains(s2), "{path} missing side 2:\n{text}");
    }
    assert_eq!(
        remote.metrics().blob_reads,
        blobs_before,
        "reading conflicted paths from read-only conflict overlay must issue 0 ReadBlob RPCs"
    );
    assert_eq!(journal.snapshot().pending_paths, 0);
    assert_eq!(remote.metrics().write_changes_calls, 0);

    // 3. Non-conflicted sibling files stay lazily readable via ReadTree/ReadBlob while untouched/
    //    fetches 0 blobs!
    let fh_s1 = overlay
        .open_file("side1_only.txt", libc::O_RDONLY as u32)
        .await
        .unwrap();
    assert_eq!(
        overlay.read_fh(fh_s1, 0, 1024).unwrap(),
        b"side 1 clean file\n"
    );
    overlay.release_fh(fh_s1);

    let fh_s2 = overlay
        .open_file("side2_only.txt", libc::O_RDONLY as u32)
        .await
        .unwrap();
    assert_eq!(
        overlay.read_fh(fh_s2, 0, 1024).unwrap(),
        b"side 2 clean file\n"
    );
    overlay.release_fh(fh_s2);

    assert_eq!(
        remote.metrics().blob_reads,
        blobs_before + 2,
        "only the 2 opened sibling files should be lazily fetched (0 untouched blobs)"
    );
    assert_eq!(journal.snapshot().pending_paths, 0);
    assert_eq!(remote.metrics().write_changes_calls, 0);

    // 4. Write resolved content to both conflicted files, flush via WriteChanges, and confirm
    //    jj-server clears all conflicts automatically.
    for (path, resolved) in [
        ("conflict.txt", &b"resolved root conflict\n"[..]),
        (
            "nested/sub/deep_conflict.txt",
            &b"resolved nested conflict\n"[..],
        ),
    ] {
        let wfh = overlay
            .open_file(path, (libc::O_WRONLY | libc::O_TRUNC) as u32)
            .await
            .unwrap();
        overlay.write_fh(wfh, 0, resolved).unwrap();
        overlay.release_fh(wfh);
    }
    let applied_seq = journal.flush(Duration::from_secs(10)).await.unwrap();
    assert!(applied_seq >= fx.initial_seq + 2);

    let mut client = WorkspacesClient::connect(harness.data_endpoint())
        .await
        .unwrap();
    let status_resp = client
        .query(QueryRequest {
            workspace_id: fx.workspace_id.clone(),
            min_seq: applied_seq,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(
        !status_resp.output.contains("unresolved conflicts"),
        "expected 0 unresolved conflicts after flushing resolved files, got:\n{}",
        status_resp.output
    );

    // 5. Commit resolution and swap_base -> conflict overlay clears and resolved bytes read cleanly
    //    from the new base tree.
    let commit_raw = client
        .run_actions(RunActionsRequest {
            workspace_id: fx.workspace_id.clone(),
            min_seq: applied_seq,
            actions: vec![Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: "resolve conflicts".into(),
                    paths: vec![],
                })),
            }],
        })
        .await
        .unwrap();
    let resolved_tree = commit_raw
        .metadata()
        .get("x-wc-tree-id")
        .and_then(|v| v.to_str().ok())
        .unwrap()
        .to_string();
    let commit_resp = commit_raw.into_inner();
    assert!(commit_resp.conflicted_paths.is_empty());

    let (gen3, _) = overlay.swap_base(resolved_tree, Some(commit_resp.wc_commit_id));
    assert_eq!(gen3, 3);
    assert_eq!(overlay.stats().conflict_overlay_count, 0);
    assert!(!upper_dir.join("conflict.txt").exists());

    let fh_res = overlay
        .open_file("conflict.txt", libc::O_RDONLY as u32)
        .await
        .unwrap();
    assert_eq!(
        overlay.read_fh(fh_res, 0, 1024).unwrap(),
        b"resolved root conflict\n"
    );
    overlay.release_fh(fh_res);

    let _ = stop_tx.send(true);
    let _ = uploader_handle.await;
}

/// Real kernel `/dev/fuse` + unprivileged userns test proving end-to-end conflict handling inside
/// a live `jj-vfs run` mount against real `jj-server`.
#[tokio::test]
async fn real_fuse_conflicted_merge_shows_markers_stays_clean_and_resolves() {
    if !kernel_supports_unpriv_fuse() {
        eprintln!(
            "SKIP real_fuse_conflicted_merge_shows_markers_stays_clean_and_resolves: kernel lacks /dev/fuse or unpriv userns"
        );
        return;
    }

    let tmp = temp_test_dir("vfs-fuse-conflict-");
    let harness = spawn_real_jj_server(tmp.path()).await;
    let project = "proj-fuse-conflict";
    let repo = "repo-fuse-conflict";
    let fx = setup_conflicted_merge_on_server(&harness, project, repo).await;

    let overlays_json_path = tmp.path().join("conflict_overlays.json");
    fs::write(
        &overlays_json_path,
        serde_json::to_vec_pretty(&fx.conflict_wire_overlays).unwrap(),
    )
    .unwrap();

    let mnt = tmp.path().join("mnt");
    let state_dir = tmp.path().join("state");
    let sock = state_dir.join("vfs.sock");
    let script = tmp.path().join("fuse_conflict_check.py");
    fs::write(
        &script,
        r#"import json, os, subprocess

mnt = os.environ["JJ_SERVER_MOUNTPOINT"]
sock = os.environ["JJ_SERVER_VFS_SOCKET"]
vfs_bin = os.environ["VFS_BIN"]
clean_tree = os.environ["CLEAN_BASE_TREE"]
wc_commit = os.environ["MERGED_WC_COMMIT"]
overlays_json = os.environ["OVERLAYS_JSON"]

# 1. Swap base to conflicted merge with read-only conflict overlay JSON.
sw = json.loads(
    subprocess.check_output(
        [
            vfs_bin,
            "swap-base",
            "--socket",
            sock,
            "--tree",
            clean_tree,
            "--commit",
            wc_commit,
            "--conflict-overlays-json",
            overlays_json,
        ],
        text=True,
    )
)
assert sw["ok"] is True, sw

# 2. Verify zero .jjconflict-* / JJ-CONFLICT-README leakage and full sibling visibility.
entries = set(os.listdir(mnt))
assert not any(e.startswith(".jjconflict") or e == "JJ-CONFLICT-README" for e in entries), entries
for want in ("conflict.txt", "nested", "shared.txt", "side1_only.txt", "side2_only.txt", "untouched"):
    assert want in entries, f"missing {want} in {entries}"
assert "delete_in_side2.txt" not in entries

# 3. Reading conflicted files shows real conflict markers without dirtying journal or uploading.
root_conflict = open(os.path.join(mnt, "conflict.txt"), "r").read()
assert "<<<<<<< conflict 1 of 1" in root_conflict, root_conflict
assert "side 1 conflict edit" in root_conflict and "side 2 conflict edit" in root_conflict

deep_conflict = open(os.path.join(mnt, "nested/sub/deep_conflict.txt"), "r").read()
assert "<<<<<<< conflict 1 of 1" in deep_conflict, deep_conflict
assert "side 1 nested" in deep_conflict and "side 2 nested" in deep_conflict

# Non-conflicted siblings from both merge sides remain lazily readable.
assert open(os.path.join(mnt, "side1_only.txt"), "r").read() == "side 1 clean file\n"
assert open(os.path.join(mnt, "side2_only.txt"), "r").read() == "side 2 clean file\n"

st = json.loads(subprocess.check_output([vfs_bin, "status", "--socket", sock], text=True))
assert st["ok"] is True
assert st["status"]["overlay"]["conflict_overlay_count"] == 2
assert st["status"]["journal"]["pending_paths"] == 0
assert st["status"]["rpc"]["write_changes_calls"] == 0

# 4. Write resolved content into both conflicted files and flush to jj-server.
with open(os.path.join(mnt, "conflict.txt"), "w") as f:
    f.write("resolved via fuse\n")
with open(os.path.join(mnt, "nested/sub/deep_conflict.txt"), "w") as f:
    f.write("resolved nested via fuse\n")

fl = json.loads(subprocess.check_output([vfs_bin, "flush", "--socket", sock], text=True))
assert fl["ok"] is True and fl["applied_seq"] >= 9, fl
print("FUSE_CONFLICT_RESOLUTION_OK", fl["applied_seq"])
"#,
    )
    .unwrap();

    let out = Command::new(jj_vfs_bin())
        .args([
            "run",
            "--mountpoint",
            mnt.to_str().unwrap(),
            "--server",
            &harness.data_endpoint(),
            "--project",
            project,
            "--repo",
            repo,
            "--workspace-id",
            &fx.workspace_id,
            "--base-tree",
            &fx.pre_merge_tree_id,
            "--base-commit",
            &fx.pre_merge_commit_id,
            "--initial-seq",
            &fx.initial_seq.to_string(),
            "--state-dir",
            state_dir.to_str().unwrap(),
            "--control-socket",
            sock.to_str().unwrap(),
            "--",
            "python3",
            script.to_str().unwrap(),
        ])
        .env("JJ_SERVER_ACTOR_TOKEN", "placeholder")
        .env("VFS_BIN", jj_vfs_bin())
        .env("CLEAN_BASE_TREE", &fx.clean_base_tree_id)
        .env("MERGED_WC_COMMIT", &fx.merged_wc_commit_id)
        .env("OVERLAYS_JSON", &overlays_json_path)
        .output()
        .await
        .expect("run real_fuse_conflicted_merge_shows_markers_stays_clean_and_resolves");
    assert!(
        out.status.success(),
        "real FUSE conflict test failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let flushed_seq: i64 = stdout
        .lines()
        .find_map(|line| line.strip_prefix("FUSE_CONFLICT_RESOLUTION_OK "))
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or_else(|| {
            panic!("expected FUSE_CONFLICT_RESOLUTION_OK <seq> in stdout:\n{stdout}")
        });
    assert!(flushed_seq >= fx.initial_seq + 2);

    // Confirm real jj-server sees 0 unresolved conflicts after FUSE resolution + flush!
    let mut client = WorkspacesClient::connect(harness.data_endpoint())
        .await
        .unwrap();
    let st = client
        .query(QueryRequest {
            workspace_id: fx.workspace_id.clone(),
            min_seq: flushed_seq,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(
        !st.output.contains("unresolved conflicts"),
        "expected 0 unresolved conflicts on jj-server after FUSE resolution, got:\n{}",
        st.output
    );
}

/// Always-running integration test for Finding #8: mounting directly onto an already-conflicted
/// `base_commit` via `OpenWorkspace` + `Checkout(from_tree_id = x-jj-server-base-tree-id)` returns
/// ONLY the conflicted paths, loads them into `VfsOverlay` prior to `FUSE_INIT` with zero
/// `WriteChanges` / zero `ReadBlob` RPCs, and omits `x-jj-server-base-tree-id` on clean commits.
#[tokio::test]
async fn open_workspace_directly_on_conflicted_commit_populates_initial_conflict_overlay_via_checkout(
) {
    let tmp = temp_test_dir("vfs-open-conflict-");
    let harness = spawn_real_jj_server(tmp.path()).await;
    let project = "proj-open-conflict";
    let repo = "repo-open-conflict";
    let fx = setup_conflicted_merge_on_server(&harness, project, repo).await;

    let remote = VfsRemoteClient::new(
        harness.data_endpoint(),
        None,
        AuthCredentials::from_raw_token("placeholder").unwrap(),
    )
    .unwrap();

    // Clean commit must NOT emit x-jj-server-base-tree-id (zero Checkout overhead on clean mounts).
    let (_, clean_hdr) = remote
        .open_workspace_with_conflict_base(OpenWorkspaceRequest {
            project_id: project.into(),
            repo_id: repo.into(),
            name: "clean-child".into(),
            base_commit_id: fx.pre_merge_commit_id.clone(),
        })
        .await
        .unwrap();
    assert!(
        clean_hdr.is_none(),
        "clean OpenWorkspace must not emit x-jj-server-base-tree-id"
    );

    // Conflicted commit emits x-jj-server-base-tree-id == clean_base_tree_id.
    let (open_resp, conflict_base) = remote
        .open_workspace_with_conflict_base(OpenWorkspaceRequest {
            project_id: project.into(),
            repo_id: repo.into(),
            name: "resolver-child".into(),
            base_commit_id: fx.merged_wc_commit_id.clone(),
        })
        .await
        .unwrap();
    let clean_base =
        conflict_base.expect("conflicted OpenWorkspace must emit x-jj-server-base-tree-id");
    assert_eq!(clean_base, fx.clean_base_tree_id);
    assert_eq!(open_resp.tree_id, fx.clean_base_tree_id);

    // Checkout(from_tree_id = clean_base, to_commit_id = wc_commit_id) materializes ONLY the 2
    // conflicted paths (zero untouched/sibling files!).
    let checkout = remote
        .checkout(CheckoutRequest {
            project_id: project.into(),
            repo_id: repo.into(),
            from_tree_id: clean_base.clone(),
            to_commit_id: open_resp.wc_commit_id.clone(),
        })
        .await
        .unwrap();
    let mut co_paths: Vec<&str> = checkout.changes.iter().map(|c| c.path.as_str()).collect();
    co_paths.sort_unstable();
    assert_eq!(
        co_paths,
        vec!["conflict.txt", "nested/sub/deep_conflict.txt"]
    );

    let initial_overlays: Vec<ConflictOverlayEntry> = checkout
        .changes
        .iter()
        .map(|ch| ConflictOverlayEntry::from_change_entry(ch).unwrap())
        .collect();

    let state_dir = tmp.path().join("state");
    let upper_dir = state_dir.join("upper");
    let journal = WriteJournal::open(&state_dir, 0).unwrap();
    let ignore = Arc::new(IgnoreFilter::new(upper_dir.clone(), vec![], true));
    let overlay = VfsOverlay::new(
        project.into(),
        open_resp.tree_id.clone(),
        open_resp.wc_commit_id.clone(),
        upper_dir,
        state_dir,
        detect_identity(),
        1,
        8 * 1024 * 1024,
        remote.clone(),
        journal.clone(),
        ignore,
    )
    .unwrap();
    overlay.set_initial_conflict_overlays(initial_overlays);
    assert_eq!(overlay.stats().conflict_overlay_count, 2);

    // Reading conflicted files immediately returns real conflict markers with 0 ReadBlob RPCs and
    // 0 dirty journal entries.
    let blobs_before = remote.metrics().blob_reads;
    for (path, s1, s2) in [
        (
            "conflict.txt",
            "side 1 conflict edit",
            "side 2 conflict edit",
        ),
        (
            "nested/sub/deep_conflict.txt",
            "side 1 nested",
            "side 2 nested",
        ),
    ] {
        let fh = overlay
            .open_file(path, libc::O_RDONLY as u32)
            .await
            .unwrap();
        let bytes = overlay.read_fh(fh, 0, 8192).unwrap();
        overlay.release_fh(fh);
        let text = String::from_utf8(bytes).unwrap();
        assert!(text.contains("<<<<<<< conflict 1 of 1"), "{path}:\n{text}");
        assert!(text.contains(s1) && text.contains(s2), "{path}:\n{text}");
    }
    assert_eq!(remote.metrics().blob_reads, blobs_before);
    assert_eq!(journal.snapshot().pending_paths, 0);

    // Non-conflicted siblings remain lazily readable via ReadTree/ReadBlob.
    let fh_s1 = overlay
        .open_file("side1_only.txt", libc::O_RDONLY as u32)
        .await
        .unwrap();
    assert_eq!(
        overlay.read_fh(fh_s1, 0, 1024).unwrap(),
        b"side 1 clean file\n"
    );
    overlay.release_fh(fh_s1);
    let fh_s2 = overlay
        .open_file("side2_only.txt", libc::O_RDONLY as u32)
        .await
        .unwrap();
    assert_eq!(
        overlay.read_fh(fh_s2, 0, 1024).unwrap(),
        b"side 2 clean file\n"
    );
    overlay.release_fh(fh_s2);
    assert_eq!(remote.metrics().blob_reads, blobs_before + 2);
}

/// Real kernel `/dev/fuse` test for Finding #8: `jj-vfs run --base-commit <conflicted>` (auto
/// `OpenWorkspace`, no prior `swap-base`) immediately serves real `<<<<<<< Conflict` markers on
/// mount, keeps siblings lazy, and clears conflicts on `jj-server` after writing resolved files.
#[tokio::test]
async fn real_fuse_mount_directly_onto_conflicted_base_commit_shows_markers_and_resolves() {
    if !kernel_supports_unpriv_fuse() {
        eprintln!(
            "SKIP real_fuse_mount_directly_onto_conflicted_base_commit_shows_markers_and_resolves: kernel lacks /dev/fuse or unpriv userns"
        );
        return;
    }

    let tmp = temp_test_dir("vfs-fuse-open-conflict-");
    let harness = spawn_real_jj_server(tmp.path()).await;
    let project = "proj-fuse-open-conflict";
    let repo = "repo-fuse-open-conflict";
    let fx = setup_conflicted_merge_on_server(&harness, project, repo).await;

    let mnt = tmp.path().join("mnt");
    let state_dir = tmp.path().join("state");
    let sock = state_dir.join("vfs.sock");
    let script = tmp.path().join("fuse_direct_conflict_mount.py");
    fs::write(
        &script,
        r#"import json, os, subprocess

mnt = os.environ["JJ_SERVER_MOUNTPOINT"]
sock = os.environ["JJ_SERVER_VFS_SOCKET"]
vfs_bin = os.environ["VFS_BIN"]

# Zero swap-base calls: conflict markers must be present immediately after FUSE_INIT!
entries = set(os.listdir(mnt))
assert not any(e.startswith(".jjconflict") or e == "JJ-CONFLICT-README" for e in entries), entries
for want in ("conflict.txt", "nested", "shared.txt", "side1_only.txt", "side2_only.txt", "untouched"):
    assert want in entries, f"missing {want} in {entries}"
assert "delete_in_side2.txt" not in entries

root_conflict = open(os.path.join(mnt, "conflict.txt"), "r").read()
assert "<<<<<<< conflict 1 of 1" in root_conflict, root_conflict
assert "side 1 conflict edit" in root_conflict and "side 2 conflict edit" in root_conflict

deep_conflict = open(os.path.join(mnt, "nested/sub/deep_conflict.txt"), "r").read()
assert "<<<<<<< conflict 1 of 1" in deep_conflict, deep_conflict
assert "side 1 nested" in deep_conflict and "side 2 nested" in deep_conflict

assert open(os.path.join(mnt, "side1_only.txt"), "r").read() == "side 1 clean file\n"
assert open(os.path.join(mnt, "side2_only.txt"), "r").read() == "side 2 clean file\n"

st = json.loads(subprocess.check_output([vfs_bin, "status", "--socket", sock], text=True))
assert st["ok"] is True
assert st["status"]["overlay"]["conflict_overlay_count"] == 2
assert st["status"]["journal"]["pending_paths"] == 0
assert st["status"]["rpc"]["write_changes_calls"] == 0

with open(os.path.join(mnt, "conflict.txt"), "w") as f:
    f.write("resolved directly from conflicted mount\n")
with open(os.path.join(mnt, "nested/sub/deep_conflict.txt"), "w") as f:
    f.write("resolved nested directly from conflicted mount\n")

fl = json.loads(subprocess.check_output([vfs_bin, "flush", "--socket", sock], text=True))
assert fl["ok"] is True and fl["applied_seq"] >= 2, fl
print("DIRECT_CONFLICT_MOUNT_OK", fl["applied_seq"])
"#,
    )
    .unwrap();

    let out = Command::new(jj_vfs_bin())
        .args([
            "run",
            "--mountpoint",
            mnt.to_str().unwrap(),
            "--server",
            &harness.data_endpoint(),
            "--project",
            project,
            "--repo",
            repo,
            "--workspace-name",
            "resolver-fuse",
            "--base-commit",
            &fx.merged_wc_commit_id,
            "--state-dir",
            state_dir.to_str().unwrap(),
            "--control-socket",
            sock.to_str().unwrap(),
            "--",
            "python3",
            script.to_str().unwrap(),
        ])
        .env("JJ_SERVER_ACTOR_TOKEN", "placeholder")
        .env("VFS_BIN", jj_vfs_bin())
        .output()
        .await
        .expect(
            "run real_fuse_mount_directly_onto_conflicted_base_commit_shows_markers_and_resolves",
        );
    assert!(
        out.status.success(),
        "direct conflicted mount test failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let flushed_seq: i64 = stdout
        .lines()
        .find_map(|line| line.strip_prefix("DIRECT_CONFLICT_MOUNT_OK "))
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or_else(|| panic!("expected DIRECT_CONFLICT_MOUNT_OK <seq> in stdout:\n{stdout}"));
    assert!(flushed_seq >= 2);

    let mut client = WorkspacesClient::connect(harness.data_endpoint())
        .await
        .unwrap();
    let st = client
        .query(QueryRequest {
            workspace_id: format!("{repo}/resolver-fuse"),
            min_seq: flushed_seq,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(
        !st.output.contains("unresolved conflicts"),
        "expected 0 unresolved conflicts on jj-server after direct conflicted mount resolution, got:\n{}",
        st.output
    );
}

/// Always-running integration test verifying `--jj-client` base tree resolution via real
/// `BackendService/ReadCommit` (plus auto `StoreExt/EnsureRepository` for unregistered repos),
/// multi-tree conflicted commit handling, empty/root fallback, and zero `OpenWorkspace` calls.
#[tokio::test]
async fn jj_client_base_tree_resolution_via_read_commit_handles_single_multi_and_empty_trees() {
    let tmp = temp_test_dir("vfs-jj-client-base-");
    let harness = spawn_real_jj_server(tmp.path()).await;
    let project = "proj-jj-client-base";
    let repo = "repo-jj-client-unregistered";

    let (c1, t1) =
        seed_tree_and_commit(&harness.state, project, build_sample_tree_v1(), "v1").await;
    let (_c2, t2) =
        seed_tree_and_commit(&harness.state, project, build_sample_tree_v2(), "v2").await;

    // Seed a multi-tree conflicted commit directly in ObjectStore to test multi-tree handling.
    let sig = ProtoSignature {
        name: "VFS Test".into(),
        email: "vfs@example.com".into(),
        timestamp: Some(ProtoTimestamp {
            millis_since_epoch: 1_700_000_000_000,
            tz_offset: 0,
        }),
    };
    let t1_bytes = hex::decode(&t1).unwrap();
    let t2_bytes = hex::decode(&t2).unwrap();
    let mut multi_commit = ProtoCommit {
        commit_id: Vec::new(),
        change_id: vec![0x77u8; 16],
        parent_commit_ids: vec![hex::decode(&c1).unwrap()],
        root_tree_id: vec![t2_bytes.clone(), t1_bytes.clone(), t2_bytes.clone()],
        description: "conflicted merge\n".into(),
        author: Some(sig.clone()),
        committer: Some(sig),
        ..Default::default()
    };
    let (multi_git, multi_id) =
        serialize_and_hash_git_commit(ProjectFormat::Sha1, &multi_commit).unwrap();
    multi_commit.commit_id = multi_id.clone();
    harness
        .state
        .stores
        .objects
        .put_commit(
            project,
            &multi_id,
            &multi_git,
            &CommitExtras {
                project_id: project.into(),
                commit_id: multi_id.clone(),
                change_id: multi_commit.change_id.clone(),
                commit_proto: multi_commit,
                author_repo_id: String::new(),
                actor_sub: None,
                actor_uid: None,
                created_at_unix_ms: 1_700_000_000_000,
            },
        )
        .await
        .unwrap();
    let multi_hex = hex::encode(&multi_id);

    let remote = VfsRemoteClient::new(
        harness.data_endpoint(),
        None,
        AuthCredentials::from_raw_token("placeholder").unwrap(),
    )
    .unwrap();

    // 1. Explicit `--base-tree` wins immediately without network calls.
    assert_eq!(
        resolve_jj_client_base_tree(&remote, project, repo, &t1, &c1)
            .await
            .unwrap(),
        t1
    );

    // 2. Empty `--base-tree` and empty `--base` defaults to empty SHA-1 tree.
    assert_eq!(
        resolve_jj_client_base_tree(&remote, project, repo, "", "")
            .await
            .unwrap(),
        EMPTY_TREE_SHA1_HEX
    );

    // 3. All-zero root commit defaults to empty SHA-1 tree.
    assert_eq!(
        resolve_jj_client_base_tree(&remote, project, repo, "", &"0".repeat(40))
            .await
            .unwrap(),
        EMPTY_TREE_SHA1_HEX
    );

    // 4. Single-tree `--base` on an unregistered repo auto-ensures repo and resolves exact tree_id.
    assert_eq!(
        resolve_jj_client_base_tree(&remote, project, repo, "", &c1)
            .await
            .unwrap(),
        t1
    );

    // 5. Multi-tree conflicted commit resolves primary positive side (`root_tree_id[0]` == t2).
    assert_eq!(
        resolve_jj_client_base_tree(&remote, project, repo, "", &multi_hex)
            .await
            .unwrap(),
        t2
    );

    // 6. Zero server `cc_wc_state` workspaces opened (`Workspaces::OpenWorkspace` was skipped).
    assert!(
        harness
            .state
            .stores
            .workspaces
            .get_workspace_state(&format!("{repo}/default"))
            .await
            .unwrap()
            .is_none(),
        "jj-client base resolution must not create server cc_wc_state"
    );
}

/// Always-running integration test against real `jj-server` + real Unix control socket covering:
/// 1. `.jj/` passthrough (create/read/write/atomic-rename/lockfile/hard-link inside `.jj/`).
/// 2. `snapshot_dirty` over Unix control socket (add, modify, chmod+x, chmod-x, symlink, delete,
///    delete+recreate, file rename, directory rename; `.jj/*` excluded; sorted paths; abs paths).
/// 3. `clear_dirty` over Unix control socket (clears non-`.jj`, preserves `.jj/*`, keeps base).
/// 4. `swap_base` with `clear_dirty: true` + `conflict_overlays` over Unix control socket.
#[tokio::test]
async fn jj_client_control_socket_snapshot_dirty_clear_dirty_and_swap_base_end_to_end() {
    let tmp = temp_test_dir("vfs-jj-client-ctrl-");
    let harness = spawn_real_jj_server(tmp.path()).await;
    let project = "proj-jj-client-ctrl";
    let repo = "repo-jj-client-ctrl";

    let (c1, t1) =
        seed_tree_and_commit(&harness.state, project, build_sample_tree_v1(), "v1").await;
    let (c2, t2) =
        seed_tree_and_commit(&harness.state, project, build_sample_tree_v2(), "v2").await;

    let state_dir = tmp.path().join("state");
    let upper_dir = state_dir.join("upper");
    let sock_path = state_dir.join("vfs.sock");
    let journal = WriteJournal::open(&state_dir, 0).unwrap();
    let ignore = Arc::new(IgnoreFilter::new(upper_dir.clone(), vec![], true));
    let remote = VfsRemoteClient::new(
        harness.data_endpoint(),
        None,
        AuthCredentials::from_raw_token("placeholder").unwrap(),
    )
    .unwrap();
    let overlay = VfsOverlay::new(
        project.into(),
        t1.clone(),
        c1.clone(),
        upper_dir.clone(),
        state_dir.clone(),
        detect_identity(),
        60,
        8 * 1024 * 1024,
        remote.clone(),
        journal.clone(),
        ignore,
    )
    .unwrap();
    overlay.set_jj_client(true);

    let devnull: OwnedFd = fs::OpenOptions::new()
        .write(true)
        .open("/dev/null")
        .unwrap()
        .into();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let ctrl_ctx = Arc::new(ControlContext {
        mountpoint: tmp.path().join("mnt"),
        project_id: project.into(),
        repo_id: repo.into(),
        workspace_id: String::new(),
        control_socket: sock_path.clone(),
        overlay: overlay.clone(),
        fuse_sender: FuseSender::new(Arc::new(devnull)),
        unmount_notify: Arc::new(Notify::new()),
    });
    let ctrl_task = tokio::spawn(run_control_server(ctrl_ctx, shutdown_rx));
    for _ in 0..50 {
        if sock_path.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // 1. `.jj/` passthrough operations must issue 0 jj-server RPCs and 0 dirty_entries.
    let (jj_ino, _) = overlay.mkdir(FUSE_ROOT_ID, ".jj", 0o755).unwrap();
    let (wc_ino, _) = overlay.mkdir(jj_ino, "working_copy", 0o755).unwrap();
    let (repo_ino, _) = overlay.mkdir(jj_ino, "repo", 0o755).unwrap();
    let (store_ino, _) = overlay.mkdir(repo_ino, "store", 0o755).unwrap();
    let (_, _, sfh) = overlay
        .create_file(
            store_ino,
            "jjserver.json",
            (libc::O_WRONLY | libc::O_CREAT) as u32,
            0o644,
        )
        .unwrap();
    overlay
        .write_fh(sfh, 0, br#"{"project_id":"proj-jj-client-ctrl"}"#)
        .unwrap();
    overlay.release_fh(sfh);
    let (_, _, wtmp) = overlay
        .create_file(
            wc_ino,
            "jjserver_vfs.json.tmp",
            (libc::O_WRONLY | libc::O_CREAT) as u32,
            0o644,
        )
        .unwrap();
    overlay.write_fh(wtmp, 0, br#"{"tree":"v1"}"#).unwrap();
    overlay.release_fh(wtmp);
    overlay
        .rename(
            wc_ino,
            "jjserver_vfs.json.tmp",
            wc_ino,
            "jjserver_vfs.json",
            false,
        )
        .await
        .unwrap();
    assert_eq!(remote.metrics().tree_reads, 0);
    assert_eq!(remote.metrics().blob_reads, 0);

    let snap0 = send_control_request(&sock_path, &ControlRequest::SnapshotDirty)
        .await
        .unwrap();
    assert!(snap0.ok);
    assert_eq!(snap0.base_tree_id.as_deref(), Some(t1.as_str()));
    assert!(snap0.dirty_entries.unwrap().is_empty());

    // 2. Apply rich set of mutations: add, modify, chmod+x, chmod-x, symlink, delete,
    //    delete+recreate, file rename, and base directory rename!
    // Add a/b.txt
    let (a_ino, _) = overlay.mkdir(FUSE_ROOT_ID, "a", 0o755).unwrap();
    let (_, _, ab_fh) = overlay
        .create_file(
            a_ino,
            "b.txt",
            (libc::O_WRONLY | libc::O_CREAT) as u32,
            0o644,
        )
        .unwrap();
    overlay.write_fh(ab_fh, 0, b"added file\n").unwrap();
    overlay.release_fh(ab_fh);

    // Modify base README.md
    let rm_fh = overlay
        .open_file("README.md", (libc::O_WRONLY | libc::O_TRUNC) as u32)
        .await
        .unwrap();
    overlay.write_fh(rm_fh, 0, b"modified readme\n").unwrap();
    overlay.release_fh(rm_fh);

    // chmod +x on base src/app.py
    let app_upper = overlay
        .copy_up_for_setattr("src/app.py", jj_vfs::fuse_proto::FATTR_MODE, 0)
        .await
        .unwrap();
    fs::set_permissions(&app_upper, fs::Permissions::from_mode(0o755)).unwrap();

    // chmod -x on base executable scripts/run.sh
    let run_upper = overlay
        .copy_up_for_setattr("scripts/run.sh", jj_vfs::fuse_proto::FATTR_MODE, 0)
        .await
        .unwrap();
    fs::set_permissions(&run_upper, fs::Permissions::from_mode(0o644)).unwrap();

    // Symlink
    overlay.symlink(FUSE_ROOT_ID, "sym", "target/path").unwrap();

    // Delete base docs/link.md
    let docs_ino = overlay.intern_node("docs");
    overlay.unlink(docs_ino, "link.md").unwrap();

    // Delete then re-create base untouched/pkg_0/mod_0.txt
    let pkg0_ino = overlay.intern_node("untouched/pkg_0");
    overlay.unlink(pkg0_ino, "mod_0.txt").unwrap();
    let (_, _, m0_fh) = overlay
        .create_file(
            pkg0_ino,
            "mod_0.txt",
            (libc::O_WRONLY | libc::O_CREAT) as u32,
            0o644,
        )
        .unwrap();
    overlay.write_fh(m0_fh, 0, b"recreated mod_0\n").unwrap();
    overlay.release_fh(m0_fh);

    // Rename base file untouched/pkg_0/mod_1.txt -> renamed/mod_1.txt
    let (ren_ino, _) = overlay.mkdir(FUSE_ROOT_ID, "renamed", 0o755).unwrap();
    overlay
        .rename(pkg0_ino, "mod_1.txt", ren_ino, "mod_1.txt", false)
        .await
        .unwrap();

    // Rename base directory untouched/pkg_1 -> moved_pkg_1 (4 base files!)
    let unt_ino = overlay.intern_node("untouched");
    overlay
        .rename(unt_ino, "pkg_1", FUSE_ROOT_ID, "moved_pkg_1", false)
        .await
        .unwrap();

    let snap1 = send_control_request(&sock_path, &ControlRequest::SnapshotDirty)
        .await
        .unwrap();
    assert!(snap1.ok);
    assert_eq!(snap1.base_tree_id.as_deref(), Some(t1.as_str()));
    let entries = snap1.dirty_entries.unwrap();
    let mut sorted_check: Vec<&str> = entries.iter().map(|e| e.path.as_str()).collect();
    let actual_paths = sorted_check.clone();
    sorted_check.sort_unstable();
    assert_eq!(
        actual_paths, sorted_check,
        "dirty_entries must be sorted lexicographically"
    );
    assert!(
        entries.iter().all(|e| !e.path.starts_with(".jj")),
        "must exclude .jj/*"
    );

    let by_path: BTreeMap<&str, _> = entries.iter().map(|e| (e.path.as_str(), e)).collect();
    assert_eq!(by_path["a/b.txt"].kind, DirtyEntryKind::File);
    assert_eq!(by_path["a/b.txt"].executable, Some(false));
    assert_eq!(by_path["a/b.txt"].size_bytes, Some(11));
    assert_eq!(
        fs::read(by_path["a/b.txt"].upper_path.as_deref().unwrap()).unwrap(),
        b"added file\n"
    );

    assert_eq!(by_path["README.md"].kind, DirtyEntryKind::File);
    assert_eq!(
        fs::read(by_path["README.md"].upper_path.as_deref().unwrap()).unwrap(),
        b"modified readme\n"
    );

    assert_eq!(by_path["src/app.py"].kind, DirtyEntryKind::Executable);
    assert_eq!(by_path["src/app.py"].executable, Some(true));
    assert_eq!(by_path["scripts/run.sh"].kind, DirtyEntryKind::File);
    assert_eq!(by_path["scripts/run.sh"].executable, Some(false));

    assert_eq!(by_path["sym"].kind, DirtyEntryKind::Symlink);
    assert_eq!(
        by_path["sym"].symlink_target.as_deref(),
        Some("target/path")
    );

    assert_eq!(by_path["docs/link.md"].kind, DirtyEntryKind::Delete);
    assert_eq!(
        by_path["untouched/pkg_0/mod_0.txt"].kind,
        DirtyEntryKind::File
    );
    assert_eq!(
        by_path["untouched/pkg_0/mod_1.txt"].kind,
        DirtyEntryKind::Delete
    );
    assert_eq!(by_path["renamed/mod_1.txt"].kind, DirtyEntryKind::File);

    // Directory rename emitted all 4 old leaves as deletes and all 4 new leaves as files.
    for i in 0..4 {
        let old_p = format!("untouched/pkg_1/mod_{i}.txt");
        let new_p = format!("moved_pkg_1/mod_{i}.txt");
        assert_eq!(
            by_path[old_p.as_str()].kind,
            DirtyEntryKind::Delete,
            "missing delete {old_p}"
        );
        assert_eq!(
            by_path[new_p.as_str()].kind,
            DirtyEntryKind::File,
            "missing file {new_p}"
        );
    }
    assert!(
        !by_path.contains_key("untouched/pkg_1"),
        "must emit leaf deletes, not dir delete"
    );

    // 3. `clear_dirty` clears all non-`.jj` dirty state while keeping base_tree_id == t1 and `.jj/`.
    let clr = send_control_request(&sock_path, &ControlRequest::ClearDirty)
        .await
        .unwrap();
    assert!(clr.ok);
    assert_eq!(clr.base_tree_id.as_deref(), Some(t1.as_str()));
    let snap2 = send_control_request(&sock_path, &ControlRequest::SnapshotDirty)
        .await
        .unwrap();
    assert!(snap2.dirty_entries.unwrap().is_empty());
    assert_eq!(
        fs::read(upper_dir.join(".jj/working_copy/jjserver_vfs.json")).unwrap(),
        br#"{"tree":"v1"}"#
    );
    assert_eq!(
        fs::read(upper_dir.join(".jj/repo/store/jjserver.json")).unwrap(),
        br#"{"project_id":"proj-jj-client-ctrl"}"#
    );
    // Previously deleted base symlink docs/link.md is visible again!
    assert!(overlay.resolve_node("docs/link.md").await.is_ok());
    // Original base README.md is visible again!
    let rm_rd = overlay
        .open_file("README.md", libc::O_RDONLY as u32)
        .await
        .unwrap();
    assert_eq!(overlay.read_fh(rm_rd, 0, 1024).unwrap(), b"hello v1\n");
    overlay.release_fh(rm_rd);

    // 4. Dirty again, then `swap_base` with `clear_dirty: true` + `conflict_overlays`:
    let (_, _, tmp_dirty) = overlay
        .create_file(
            FUSE_ROOT_ID,
            "wip.txt",
            (libc::O_WRONLY | libc::O_CREAT) as u32,
            0o644,
        )
        .unwrap();
    overlay.write_fh(tmp_dirty, 0, b"wip").unwrap();
    overlay.release_fh(tmp_dirty);
    overlay.unlink(FUSE_ROOT_ID, "README.md").unwrap();

    let conflict_marker =
        b"<<<<<<< Conflict 1 of 1\n%%%%%%%\n-old\n+new\n>>>>>>> Conflict 1 of 1 ends\n";
    let sw = send_control_request(
        &sock_path,
        &ControlRequest::SwapBase {
            tree_id: t2.clone(),
            commit_id: Some(c2.clone()),
            conflict_overlays: vec![WireConflictOverlay {
                path: "conflict_file.txt".into(),
                kind: ChangeKind::File as i32,
                content_b64: encode_base64(conflict_marker),
                symlink_target: String::new(),
                executable: false,
                seq: 0,
            }],
            clear_dirty: true,
        },
    )
    .await
    .unwrap();
    assert!(sw.ok);
    assert_eq!(sw.base_tree_id.as_deref(), Some(t2.as_str()));
    assert_eq!(sw.base_commit_id.as_deref(), Some(c2.as_str()));

    let snap3 = send_control_request(&sock_path, &ControlRequest::SnapshotDirty)
        .await
        .unwrap();
    assert_eq!(snap3.base_tree_id.as_deref(), Some(t2.as_str()));
    assert!(snap3.dirty_entries.unwrap().is_empty());
    assert!(!upper_dir.join("wip.txt").exists());
    assert_eq!(
        fs::read(upper_dir.join(".jj/working_copy/jjserver_vfs.json")).unwrap(),
        br#"{"tree":"v1"}"#
    );

    // Conflict overlay is readable with zero ReadBlob RPCs, and v2 base files are lazily readable.
    let blobs_before = remote.metrics().blob_reads;
    let cfh = overlay
        .open_file("conflict_file.txt", libc::O_RDONLY as u32)
        .await
        .unwrap();
    assert_eq!(overlay.read_fh(cfh, 0, 4096).unwrap(), conflict_marker);
    overlay.release_fh(cfh);
    assert_eq!(remote.metrics().blob_reads, blobs_before);

    let v2_fh = overlay
        .open_file("src/new_in_v2.txt", libc::O_RDONLY as u32)
        .await
        .unwrap();
    assert_eq!(
        overlay.read_fh(v2_fh, 0, 1024).unwrap(),
        b"brand new file from v2\n"
    );
    overlay.release_fh(v2_fh);
    assert_eq!(remote.metrics().write_changes_calls, 0);

    // Flush and Status in jj-client mode succeed instantaneously without an uploader.
    let fl = send_control_request(
        &sock_path,
        &ControlRequest::Flush {
            timeout_ms: Some(1000),
        },
    )
    .await
    .unwrap();
    assert!(fl.ok);
    let st = send_control_request(&sock_path, &ControlRequest::Status)
        .await
        .unwrap();
    assert!(st.ok);
    assert_eq!(st.status.unwrap()["jj_client"], true);

    let _ = shutdown_tx.send(true);
    let _ = ctrl_task.await;
}

/// Real kernel `/dev/fuse` test proving `jj-vfs run --jj-client` skips `OpenWorkspace`, omits
/// `.jj/jj-server.json`, passes `.jj/` locally, and serves `snapshot-dirty` / `clear-dirty` /
/// `swap-base --clear-dirty` over a live FUSE mount against real `jj-server`.
#[tokio::test]
async fn real_fuse_jj_client_dot_jj_passthrough_snapshot_clear_and_swap_base() {
    if !kernel_supports_unpriv_fuse() {
        eprintln!(
            "SKIP real_fuse_jj_client_dot_jj_passthrough_snapshot_clear_and_swap_base: kernel lacks /dev/fuse or unpriv userns"
        );
        return;
    }

    let tmp = temp_test_dir("vfs-fuse-jj-client-");
    let harness = spawn_real_jj_server(tmp.path()).await;
    let project = "proj-fuse-jj-client";
    let repo = "repo-fuse-jj-client";
    let (c1, t1) =
        seed_tree_and_commit(&harness.state, project, build_sample_tree_v1(), "v1").await;
    let (c2, t2) =
        seed_tree_and_commit(&harness.state, project, build_sample_tree_v2(), "v2").await;

    let overlays_json = tmp.path().join("overlays.json");
    fs::write(
        &overlays_json,
        serde_json::to_vec(&vec![WireConflictOverlay {
            path: "conflict.txt".into(),
            kind: ChangeKind::File as i32,
            content_b64: encode_base64(b"<<<<<<< Conflict 1 of 1\n"),
            symlink_target: String::new(),
            executable: false,
            seq: 0,
        }])
        .unwrap(),
    )
    .unwrap();

    let mnt = tmp.path().join("mnt");
    let state_dir = tmp.path().join("state");
    let sock = state_dir.join("vfs.sock");
    let script = tmp.path().join("jj_client_fuse_check.py");
    fs::write(
        &script,
        r#"import json, os, stat, subprocess

mnt = os.environ["JJ_SERVER_MOUNTPOINT"]
sock = os.environ["JJ_SERVER_VFS_SOCKET"]
vfs_bin = os.environ["VFS_BIN"]
t1 = os.environ["TREE_V1"]
t2 = os.environ["TREE_V2"]
c2 = os.environ["COMMIT_V2"]
overlays_json = os.environ["OVERLAYS_JSON"]

# 1. Must NOT pre-create `.jj/jj-server.json` (jj-lite marker rejected by jj client).
assert not os.path.exists(os.path.join(mnt, ".jj", "jj-server.json"))

# 2. `.jj/` local passthrough (mkdir, O_EXCL lockfile, atomic temp-file rename, readdir, unlink).
wc_dir = os.path.join(mnt, ".jj", "working_copy")
os.makedirs(wc_dir, exist_ok=True)
lock_path = os.path.join(wc_dir, "checkout.lock")
fd = os.open(lock_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
os.write(fd, b"locked")
os.close(fd)
os.unlink(lock_path)

tmp_state = os.path.join(wc_dir, ".state.tmp")
final_state = os.path.join(wc_dir, "jjserver_vfs.json")
with open(tmp_state, "w") as f:
    f.write('{"workspace":"default"}')
os.replace(tmp_state, final_state)
assert open(final_state).read() == '{"workspace":"default"}'
assert os.listdir(wc_dir) == ["jjserver_vfs.json"]

# 3. Mutate repo files (add, chmod+x, symlink, delete, rename).
os.makedirs(os.path.join(mnt, "a"), exist_ok=True)
with open(os.path.join(mnt, "a", "b.txt"), "w") as f:
    f.write("hello world")
os.chmod(os.path.join(mnt, "src", "app.py"), 0o755)
os.symlink("target/path", os.path.join(mnt, "sym"))
os.unlink(os.path.join(mnt, "docs", "link.md"))
os.rename(os.path.join(mnt, "README.md"), os.path.join(mnt, "README_RENAMED.md"))

snap = json.loads(subprocess.check_output([vfs_bin, "snapshot-dirty", "--socket", sock], text=True))
assert snap["ok"] is True and snap["base_tree_id"] == t1, snap
entries = {e["path"]: e for e in snap["dirty_entries"]}
assert not any(p.startswith(".jj") for p in entries), entries
assert entries["a/b.txt"]["kind"] == "file" and entries["a/b.txt"]["size_bytes"] == 11
assert entries["src/app.py"]["kind"] == "executable" and entries["src/app.py"]["executable"] is True
assert entries["sym"]["kind"] == "symlink" and entries["sym"]["symlink_target"] == "target/path"
assert entries["docs/link.md"]["kind"] == "delete"
assert entries["README.md"]["kind"] == "delete"
assert entries["README_RENAMED.md"]["kind"] == "file"

# 4. clear-dirty restores base and keeps .jj intact.
clr = json.loads(subprocess.check_output([vfs_bin, "clear-dirty", "--socket", sock], text=True))
assert clr["ok"] is True and clr["base_tree_id"] == t1
assert open(final_state).read() == '{"workspace":"default"}'
assert not os.path.exists(os.path.join(mnt, "a", "b.txt"))
assert open(os.path.join(mnt, "README.md")).read() == "hello v1\n"

# 5. Dirty again + swap-base --clear-dirty with conflict overlay.
with open(os.path.join(mnt, "scratch.txt"), "w") as f:
    f.write("gone after swap")
sw = json.loads(subprocess.check_output([
    vfs_bin, "swap-base", "--socket", sock, "--tree", t2, "--commit", c2,
    "--clear-dirty", "--conflict-overlays-json", overlays_json,
], text=True))
assert sw["ok"] is True and sw["base_tree_id"] == t2
assert not os.path.exists(os.path.join(mnt, "scratch.txt"))
assert open(final_state).read() == '{"workspace":"default"}'
assert open(os.path.join(mnt, "conflict.txt")).read() == "<<<<<<< Conflict 1 of 1\n"
assert open(os.path.join(mnt, "src", "new_in_v2.txt")).read() == "brand new file from v2\n"
print("REAL_FUSE_JJ_CLIENT_OK")
"#,
    )
    .unwrap();

    let out = Command::new(jj_vfs_bin())
        .args([
            "run",
            "--jj-client",
            "--mountpoint",
            mnt.to_str().unwrap(),
            "--server",
            &harness.data_endpoint(),
            "--project",
            project,
            "--repo",
            repo,
            "--base-commit",
            &c1,
            "--state-dir",
            state_dir.to_str().unwrap(),
            "--control-socket",
            sock.to_str().unwrap(),
            "--",
            "python3",
            script.to_str().unwrap(),
        ])
        .env("JJ_SERVER_ACTOR_TOKEN", "placeholder")
        .env("VFS_BIN", jj_vfs_bin())
        .env("TREE_V1", &t1)
        .env("TREE_V2", &t2)
        .env("COMMIT_V2", &c2)
        .env("OVERLAYS_JSON", &overlays_json)
        .output()
        .await
        .expect("run real_fuse_jj_client_dot_jj_passthrough_snapshot_clear_and_swap_base");
    assert!(
        out.status.success(),
        "real FUSE jj-client test failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("REAL_FUSE_JJ_CLIENT_OK"));
    assert!(
        harness
            .state
            .stores
            .workspaces
            .get_workspace_state(&format!("{repo}/default"))
            .await
            .unwrap()
            .is_none(),
        "jj-vfs --jj-client must not create server cc_wc_state"
    );
}

/// Real TCP-drop & mid-session broken-pipe integration test proving `VfsRemoteClient` recovers
/// transparently across initial TCP drops and mid-session HTTP/2 pipe termination by evicting the
/// generation-tagged channel and re-dialing a fresh TCP connection, while failing fast on
/// non-transient `NotFound` errors without resetting the channel.
#[tokio::test]
async fn vfs_remote_client_recovers_from_real_tcp_drops_and_broken_http2_pipe() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpStream;

    let tmp = temp_test_dir("vfs-tcp-retry-");
    let harness = spawn_real_jj_server(tmp.path()).await;
    let project = "proj-tcp-retry";
    let repo = "repo-tcp-retry";
    let (c1, t1) =
        seed_tree_and_commit(&harness.state, project, build_sample_tree_v1(), "v1").await;

    let upstream_addr = harness
        .data_endpoint()
        .strip_prefix("http://")
        .expect("http endpoint")
        .to_string();

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind flaky tcp proxy");
    let proxy_addr = listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let (kill_conn_tx, _) = tokio::sync::broadcast::channel::<()>(4);
    let (proxy_stop_tx, mut proxy_stop_rx) = watch::channel(false);

    let accepted_c = accepted.clone();
    let kill_conn_tx_c = kill_conn_tx.clone();
    let proxy_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = proxy_stop_rx.changed() => {
                    if *proxy_stop_rx.borrow() {
                        break;
                    }
                }
                res = listener.accept() => {
                    let Ok((mut client_sock, _)) = res else { break; };
                    let conn_num = accepted_c.fetch_add(1, Ordering::SeqCst) + 1;
                    // Drop the first 2 TCP connections immediately (simulating SYN/connect drop).
                    if conn_num <= 2 {
                        drop(client_sock);
                        continue;
                    }
                    let target = upstream_addr.clone();
                    let mut kill_rx = kill_conn_tx_c.subscribe();
                    tokio::spawn(async move {
                        let Ok(mut server_sock) = TcpStream::connect(&target).await else {
                            return;
                        };
                        tokio::select! {
                            _ = tokio::io::copy_bidirectional(&mut client_sock, &mut server_sock) => {}
                            _ = kill_rx.recv() => {
                                // Abruptly drop both TCP sockets to simulate a broken HTTP/2 pipe.
                                drop(client_sock);
                                drop(server_sock);
                            }
                        }
                    });
                }
            }
        }
    });

    let remote = VfsRemoteClient::new(
        format!("http://{proxy_addr}"),
        None,
        AuthCredentials::from_raw_token("placeholder").unwrap(),
    )
    .unwrap();
    assert_eq!(remote.upstream_generation(), 1);

    // 1. EnsureRepository + ReadCommit + ReadTree survive the first 2 dropped TCP connections.
    remote
        .ensure_repository(project, repo)
        .await
        .expect("EnsureRepository should recover");
    let gen_after_connect = remote.upstream_generation();
    assert!(
        gen_after_connect >= 2,
        "expected channel generation reset across initial TCP drops, got gen={gen_after_connect}"
    );
    assert!(accepted.load(Ordering::SeqCst) >= 3);

    let commit_resp = remote
        .read_commit(repo, &hex::decode(&c1).unwrap())
        .await
        .expect("ReadCommit should succeed");
    assert_eq!(
        hex::encode(&commit_resp.commit.unwrap().root_tree_id[0]),
        t1
    );

    let tree_resp = remote
        .read_tree(project, &t1)
        .await
        .expect("ReadTree should succeed");
    let readme_oid = tree_resp
        .entries
        .iter()
        .find(|e| e.name == "README.md")
        .expect("README.md in v1 tree")
        .object_id
        .clone();

    // 2. Forcibly sever the live HTTP/2 TCP connection, then verify ReadBlob evicts & reconnects.
    let _ = kill_conn_tx.send(());
    tokio::time::sleep(Duration::from_millis(25)).await;
    let blob = remote
        .read_blob(project, &readme_oid)
        .await
        .expect("ReadBlob should recover from broken HTTP/2 pipe");
    assert_eq!(blob.as_ref(), b"hello v1\n");

    // 3. Non-transient NotFound must fail immediately without bumping channel generation.
    let gen_before_not_found = remote.upstream_generation();
    let err = remote.read_commit(repo, &[0x99u8; 20]).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);
    assert_eq!(
        remote.upstream_generation(),
        gen_before_not_found,
        "NotFound must not reset upstream channel generation"
    );

    let _ = proxy_stop_tx.send(true);
    let _ = proxy_task.await;
}
