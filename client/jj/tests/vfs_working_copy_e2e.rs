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

//! Integration tests exercising `JjServerVfsWorkingCopy` through full `jj_lib::workspace::Workspace`
//! lifecycle (`Workspace::load`, `create_working_copy_factories()`, multi-way octopus merge
//! conflict materialization & resolution, `JJ_SERVER_VFS_SOCKET` env override, and `reset`/`recover`)
//! against an in-process Unix domain control socket speaking the exact `jj-vfs` JSON protocol.

use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use futures::io::Cursor;
use jj::create_working_copy_factories;
use jj::vfs_working_copy::{
    JjServerVfsWorkingCopyFactory, VfsControlRequest, VfsControlResponse, VfsDirtyEntry,
    VfsWorkingCopyState, WireConflictOverlay, JJSERVER_VFS_WC_TYPE, VFS_CONTROL_SOCKET_ENV,
};
use jj_lib::backend::{CopyId, TreeValue};
use jj_lib::config::{ConfigLayer, ConfigSource, StackedConfig};
use jj_lib::gitignore::GitIgnoreFile;
use jj_lib::matchers::{EverythingMatcher, NothingMatcher};
use jj_lib::merge::Merge;
use jj_lib::merged_tree::MergedTree;
use jj_lib::merged_tree_builder::MergedTreeBuilder;
use jj_lib::object_id::ObjectId as _;
use jj_lib::ref_name::WorkspaceNameBuf;
use jj_lib::repo::{ReadonlyRepo, Repo as _, StoreFactories};
use jj_lib::repo_path::{RepoPath, RepoPathBuf};
use jj_lib::settings::UserSettings;
use jj_lib::signing::Signer;
use jj_lib::simple_backend::SimpleBackend;
use jj_lib::simple_op_heads_store::SimpleOpHeadsStore;
use jj_lib::simple_op_store::SimpleOpStore;
use jj_lib::working_copy::{SnapshotOptions, WorkingCopyFactory as _};
use jj_lib::workspace::Workspace;
use jjserver_proto::jjserver::v1::ChangeKind;
use tempfile::Builder;
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::UnixListener;

fn scratch_dir(prefix: &str) -> tempfile::TempDir {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let candidate = env::temp_dir();
    let base = if candidate.is_absolute() && !candidate.starts_with(&manifest_dir) {
        candidate
    } else {
        PathBuf::from("/tmp")
    };
    fs::create_dir_all(&base).expect("create e2e scratch dir");
    Builder::new()
        .prefix(prefix)
        .tempdir_in(base)
        .expect("create tempdir")
}

fn build_user_settings() -> UserSettings {
    let mut cfg = StackedConfig::with_defaults();
    let mut layer = ConfigLayer::empty(ConfigSource::User);
    layer.set_value("user.name", "JJ Server VFS E2E").unwrap();
    layer
        .set_value("user.email", "vfs-e2e@jjserver.local")
        .unwrap();
    layer.set_value("operation.hostname", "vfs-e2e").unwrap();
    layer.set_value("operation.username", "vfs-e2e").unwrap();
    cfg.add_layer(layer);
    UserSettings::from_config(cfg).expect("valid user settings")
}

#[derive(Default)]
struct VfsDaemonSimState {
    base_tree_id: String,
    base_commit_id: Option<String>,
    /// Simulated upper_dir dirty overlay entries (never contains `.jj/*`).
    dirty: BTreeMap<String, VfsDirtyEntry>,
    /// Active materialized conflict overlays mounted by `SwapBase`.
    conflict_overlays: BTreeMap<String, WireConflictOverlay>,
    /// Raw JSON lines received on the control socket (for strict protocol verification).
    raw_requests: Vec<serde_json::Value>,
}

struct VfsDaemonSim {
    socket_path: PathBuf,
    upper_dir: PathBuf,
    state: Arc<Mutex<VfsDaemonSimState>>,
    task: tokio::task::JoinHandle<()>,
}

impl VfsDaemonSim {
    async fn start(dir: &Path, sock_name: &str, initial_base_tree: &str) -> Self {
        let socket_path = dir.join(sock_name);
        let upper_dir = dir.join(format!("upper-{sock_name}"));
        fs::create_dir_all(&upper_dir).unwrap();
        let listener = UnixListener::bind(&socket_path).expect("bind unix socket");
        let state = Arc::new(Mutex::new(VfsDaemonSimState {
            base_tree_id: initial_base_tree.to_string(),
            ..Default::default()
        }));
        let st_clone = state.clone();
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let st = st_clone.clone();
                tokio::spawn(async move {
                    let (rd, mut wr) = stream.into_split();
                    let mut reader = BufReader::new(rd);
                    let mut line = String::new();
                    if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let raw_val: serde_json::Value =
                        serde_json::from_str(line.trim()).unwrap_or(serde_json::Value::Null);
                    let resp = match serde_json::from_str::<VfsControlRequest>(line.trim()) {
                        Ok(req) => {
                            let mut guard = st.lock().unwrap();
                            guard.raw_requests.push(raw_val);
                            match req {
                                VfsControlRequest::SnapshotDirty => VfsControlResponse {
                                    ok: true,
                                    applied_seq: 0,
                                    pending_paths: guard.dirty.len(),
                                    base_tree_id: Some(guard.base_tree_id.clone()),
                                    base_commit_id: guard.base_commit_id.clone(),
                                    base_generation: Some(1),
                                    dirty_entries: guard.dirty.values().cloned().collect(),
                                    status: None,
                                    error: None,
                                },
                                VfsControlRequest::SwapBase {
                                    tree_id,
                                    commit_id,
                                    clear_dirty,
                                    conflict_overlays,
                                } => {
                                    if clear_dirty {
                                        guard.dirty.clear();
                                    }
                                    guard.base_tree_id = tree_id.clone();
                                    guard.base_commit_id = commit_id.clone();
                                    guard.conflict_overlays = conflict_overlays
                                        .into_iter()
                                        .map(|o| (o.path.clone(), o))
                                        .collect();
                                    VfsControlResponse {
                                        ok: true,
                                        applied_seq: 0,
                                        pending_paths: 0,
                                        base_tree_id: Some(tree_id),
                                        base_commit_id: commit_id,
                                        base_generation: Some(2),
                                        dirty_entries: Vec::new(),
                                        status: None,
                                        error: None,
                                    }
                                }
                                VfsControlRequest::ClearDirty => {
                                    guard.dirty.clear();
                                    VfsControlResponse {
                                        ok: true,
                                        applied_seq: 0,
                                        pending_paths: 0,
                                        base_tree_id: Some(guard.base_tree_id.clone()),
                                        base_commit_id: guard.base_commit_id.clone(),
                                        base_generation: Some(2),
                                        dirty_entries: Vec::new(),
                                        status: None,
                                        error: None,
                                    }
                                }
                                VfsControlRequest::Ping | VfsControlRequest::Status => {
                                    VfsControlResponse {
                                        ok: true,
                                        applied_seq: 0,
                                        pending_paths: guard.dirty.len(),
                                        base_tree_id: Some(guard.base_tree_id.clone()),
                                        base_commit_id: guard.base_commit_id.clone(),
                                        base_generation: Some(1),
                                        dirty_entries: Vec::new(),
                                        status: None,
                                        error: None,
                                    }
                                }
                            }
                        }
                        Err(e) => VfsControlResponse {
                            ok: false,
                            applied_seq: 0,
                            pending_paths: 0,
                            base_tree_id: None,
                            base_commit_id: None,
                            base_generation: None,
                            dirty_entries: Vec::new(),
                            status: None,
                            error: Some(e.to_string()),
                        },
                    };
                    let mut out = serde_json::to_vec(&resp).unwrap();
                    out.push(b'\n');
                    let _ = wr.write_all(&out).await;
                    let _ = wr.flush().await;
                });
            }
        });
        Self {
            socket_path,
            upper_dir,
            state,
            task,
        }
    }

    fn write_dirty_file(&self, rel: &str, data: &[u8], executable: bool) {
        let abs = self.upper_dir.join(rel);
        if let Some(p) = abs.parent() {
            fs::create_dir_all(p).unwrap();
        }
        fs::write(&abs, data).unwrap();
        self.state.lock().unwrap().dirty.insert(
            rel.to_string(),
            VfsDirtyEntry {
                path: rel.to_string(),
                kind: if executable { "executable" } else { "file" }.to_string(),
                upper_path: Some(abs.to_string_lossy().into_owned()),
                size_bytes: data.len() as u64,
                executable,
                content_b64: None,
                symlink_target: None,
            },
        );
    }

    fn delete_dirty_path(&self, rel: &str) {
        self.state.lock().unwrap().dirty.insert(
            rel.to_string(),
            VfsDirtyEntry {
                path: rel.to_string(),
                kind: "delete".to_string(),
                upper_path: None,
                size_bytes: 0,
                executable: false,
                content_b64: None,
                symlink_target: None,
            },
        );
    }
}

impl Drop for VfsDaemonSim {
    fn drop(&mut self) {
        self.task.abort();
    }
}

type TreeEdit<'a> = (&'a str, Option<(&'a [u8], bool)>);

async fn write_blob_tree(
    repo: &Arc<ReadonlyRepo>,
    base: &MergedTree,
    edits: &[TreeEdit<'_>],
) -> MergedTree {
    let mut builder = MergedTreeBuilder::new(base.clone());
    for (path, val) in edits {
        let rp = RepoPathBuf::from_internal_string(*path).unwrap();
        match val {
            Some((bytes, exec)) => {
                let mut cursor = Cursor::new(bytes.to_vec());
                let fid = repo.store().write_file(&rp, &mut cursor).await.unwrap();
                builder.set_or_remove(
                    rp,
                    Merge::normal(TreeValue::File {
                        id: fid,
                        executable: *exec,
                        copy_id: CopyId::placeholder(),
                    }),
                );
            }
            None => {
                builder.set_or_remove(rp, Merge::absent());
            }
        }
    }
    builder.write_tree().await.unwrap()
}

#[tokio::test]
async fn workspace_load_octopus_merge_conflict_resolution_and_socket_env_override() {
    let tmp = scratch_dir("vfs-e2e-");
    let ws_root = tmp.path().join("workspace");
    let jj_dir = ws_root.join(".jj");
    let repo_dir = jj_dir.join("repo");
    let wc_state_dir = jj_dir.join("working_copy");
    fs::create_dir_all(&repo_dir).unwrap();
    fs::create_dir_all(&wc_state_dir).unwrap();

    let settings = build_user_settings();
    let signer = Signer::from_settings(&settings).unwrap();
    let repo = ReadonlyRepo::init(
        &settings,
        &repo_dir,
        &|_s, p| Ok(Box::new(SimpleBackend::init(p))),
        signer,
        &|_s, p, root_data| {
            Ok(Box::new(SimpleOpStore::init(p, root_data).map_err(
                |e| jj_lib::backend::BackendInitError(Box::new(e)),
            )?))
        },
        &|_s, p, root_op_id| {
            Ok(Box::new(SimpleOpHeadsStore::init(p, root_op_id).map_err(
                |e| jj_lib::backend::BackendInitError(Box::new(e)),
            )?))
        },
        ReadonlyRepo::default_index_store_initializer(),
        ReadonlyRepo::default_submodule_store_initializer(),
    )
    .await
    .expect("init local SimpleBackend repo");

    // Start simulated jj-vfs daemon speaking exact CL 9 JSON protocol.
    let daemon1 =
        VfsDaemonSim::start(tmp.path(), "vfs1.sock", &repo.store().empty_tree_id().hex()).await;

    let ws_name = WorkspaceNameBuf::from("default");
    let factory = JjServerVfsWorkingCopyFactory::new(Some(daemon1.socket_path.clone()));
    let wc = factory
        .init_working_copy(
            repo.store().clone(),
            ws_root.clone(),
            wc_state_dir.clone(),
            repo.op_id().clone(),
            ws_name.clone(),
            &settings,
        )
        .unwrap();
    fs::write(wc_state_dir.join("type"), wc.name()).unwrap();
    assert_eq!(wc.name(), JJSERVER_VFS_WC_TYPE);
    drop(wc);

    // Reload Workspace through upstream `Workspace::load` using `create_working_copy_factories()`!
    let store_factories = StoreFactories::default();
    let wc_factories = create_working_copy_factories();
    let mut workspace = Workspace::load(&settings, &ws_root, &store_factories, &wc_factories)
        .expect("Workspace::load");
    assert_eq!(workspace.working_copy().name(), JJSERVER_VFS_WC_TYPE);
    let repo = workspace.repo_loader().load_at_head().await.unwrap();

    // Build a base commit and 4 parallel branches modifying `kernel/sched.c` (overlapping) plus
    // independent files & a deletion, then construct a 4-way octopus merge commit.
    let empty_tree =
        MergedTree::resolved(repo.store().clone(), repo.store().empty_tree_id().clone());
    let base_tree = write_blob_tree(
        &repo,
        &empty_tree,
        &[
            (
                "kernel/sched.c",
                Some((b"int sched(void) {\n  return 0;\n}\n", false)),
            ),
            ("kernel/keep.c", Some((b"int keep = 1;\n", false))),
            ("kernel/obsolete.c", Some((b"int old = 1;\n", false))),
        ],
    )
    .await;

    let mut tx = repo.start_transaction();
    let base_commit = tx
        .repo_mut()
        .new_commit(
            vec![repo.store().root_commit_id().clone()],
            base_tree.clone(),
        )
        .set_description("base")
        .write()
        .await
        .unwrap();

    let mut branch_commits = Vec::new();
    for idx in 1..=4 {
        let mut edits: Vec<TreeEdit<'_>> = Vec::new();
        let sched_body = format!("int sched(void) {{\n  return {idx};\n}}\n").into_bytes();
        let extra_path = format!("kernel/branch_{idx}.c");
        let extra_body = format!("int b{idx} = {idx};\n").into_bytes();
        edits.push(("kernel/sched.c", Some((&sched_body, false))));
        edits.push((&extra_path, Some((&extra_body, false))));
        if idx == 4 {
            edits.push(("kernel/obsolete.c", None));
        }
        let btree = write_blob_tree(&repo, &base_tree, &edits).await;
        let c = tx
            .repo_mut()
            .new_commit(vec![base_commit.id().clone()], btree)
            .set_description(format!("branch {idx}"))
            .write()
            .await
            .unwrap();
        branch_commits.push(c);
    }

    // 4-way octopus merge: [b1, base, b2, base, b3, base, b4]
    let merge_terms = Merge::from_vec(vec![
        (branch_commits[0].tree(), "b1".to_string()),
        (base_commit.tree(), "base".to_string()),
        (branch_commits[1].tree(), "b2".to_string()),
        (base_commit.tree(), "base".to_string()),
        (branch_commits[2].tree(), "b3".to_string()),
        (base_commit.tree(), "base".to_string()),
        (branch_commits[3].tree(), "b4".to_string()),
    ]);
    let octopus_tree = MergedTree::merge(merge_terms).await.unwrap();
    assert!(octopus_tree.has_conflict());

    let parent_ids: Vec<_> = branch_commits.iter().map(|c| c.id().clone()).collect();
    let octopus_commit = tx
        .repo_mut()
        .new_commit(parent_ids.clone(), octopus_tree)
        .set_description("4-way octopus merge")
        .write()
        .await
        .unwrap();
    tx.repo_mut()
        .set_wc_commit(ws_name.clone(), octopus_commit.id().clone())
        .unwrap();
    let repo = tx.commit("create 4-way octopus merge").await.unwrap();

    // Check out the 4-way octopus merge via `workspace.check_out`.
    workspace
        .check_out(repo.op_id().clone(), None, &octopus_commit)
        .await
        .unwrap();
    {
        let guard = daemon1.state.lock().unwrap();
        assert_eq!(
            guard.base_commit_id.as_deref(),
            Some(octopus_commit.id().hex().as_str())
        );
        let sched_ov = guard
            .conflict_overlays
            .get("kernel/sched.c")
            .expect("sched.c conflict overlay");
        assert_eq!(sched_ov.kind, ChangeKind::File as i32);
        let text = String::from_utf8(BASE64.decode(&sched_ov.content_b64).unwrap()).unwrap();
        assert!(text.contains("<<<<<<<"));
        for idx in 1..=4 {
            assert!(
                text.contains(&format!("return {idx};")),
                "missing branch {idx} in:\n{text}"
            );
        }
        assert!(
            !guard.conflict_overlays.contains_key("kernel/keep.c"),
            "unchanged file must be served lazily from base_tree_id"
        );
        // Verify raw wire request included `"op":"swap_base"` and `"clear_dirty":true`.
        let last = guard.raw_requests.last().unwrap();
        assert_eq!(last["op"], "swap_base");
        assert_eq!(last["clear_dirty"], true);
    }

    // Simulate daemon remount on a new socket path and override via `JJ_SERVER_VFS_SOCKET`!
    let daemon1_base = daemon1.state.lock().unwrap().base_tree_id.clone();
    let daemon2 = VfsDaemonSim::start(tmp.path(), "vfs2.sock", &daemon1_base).await;
    daemon2.write_dirty_file(
        "kernel/sched.c",
        b"int sched(void) {\n  return 1 + 2 + 3 + 4;\n}\n",
        false,
    );
    daemon2.write_dirty_file("tools/check.sh", b"#!/bin/sh\nexit 0\n", true);
    daemon2.delete_dirty_path("kernel/keep.c");

    // SAFETY: single test function in this integration test binary.
    unsafe {
        env::set_var(VFS_CONTROL_SOCKET_ENV, &daemon2.socket_path);
    }

    let mut workspace =
        Workspace::load(&settings, &ws_root, &store_factories, &wc_factories).expect("reload ws");
    let repo = workspace.repo_loader().load_at_head().await.unwrap();
    let octopus_commit = repo
        .store()
        .get_commit_async(octopus_commit.id())
        .await
        .unwrap();
    let mut locked_ws = workspace.start_working_copy_mutation().await.unwrap();
    let opts = SnapshotOptions {
        base_ignores: GitIgnoreFile::empty(),
        progress: None,
        start_tracking_matcher: &EverythingMatcher,
        force_tracking_matcher: &NothingMatcher,
        max_new_file_size: u64::MAX,
    };
    let (resolved_tree, snap_stats) = locked_ws.locked_wc().snapshot(&opts).await.unwrap();
    assert!(snap_stats.untracked_paths.is_empty());
    assert!(
        !resolved_tree.has_conflict(),
        "4-way conflict must now be resolved"
    );
    assert!(resolved_tree.tree_ids().is_resolved());

    let mut tx = repo.start_transaction();
    let resolved_commit = tx
        .repo_mut()
        .rewrite_commit(&octopus_commit)
        .set_tree(resolved_tree.clone())
        .write()
        .await
        .unwrap();
    assert_eq!(resolved_commit.parent_ids(), parent_ids.as_slice());
    tx.repo_mut()
        .set_wc_commit(ws_name.clone(), resolved_commit.id().clone())
        .unwrap();
    tx.repo_mut().rebase_descendants().await.unwrap();
    let repo = tx.commit("resolve 4-way merge").await.unwrap();
    locked_ws.finish(repo.op_id().clone()).await.unwrap();

    // Verify daemon2 received SnapshotDirty followed by SwapBase(clear_dirty: true) with 0
    // remaining conflict overlays, and state file reflects the resolved tree.
    {
        let guard = daemon2.state.lock().unwrap();
        assert!(guard.dirty.is_empty());
        assert!(guard.conflict_overlays.is_empty());
        assert_eq!(
            guard.base_tree_id,
            resolved_tree.tree_ids().as_resolved().unwrap().hex()
        );
        assert_eq!(guard.raw_requests[0]["op"], "snapshot_dirty");
        assert_eq!(guard.raw_requests[1]["op"], "swap_base");
        assert_eq!(guard.raw_requests[1]["clear_dirty"], true);
    }

    // Verify file states in the resolved commit tree.
    assert!(resolved_tree
        .path_value(RepoPath::from_internal_string("kernel/keep.c").unwrap())
        .await
        .unwrap()
        .is_absent());
    assert!(!resolved_tree
        .path_value(RepoPath::from_internal_string("kernel/branch_2.c").unwrap())
        .await
        .unwrap()
        .is_absent());
    match resolved_tree
        .path_value(RepoPath::from_internal_string("tools/check.sh").unwrap())
        .await
        .unwrap()
        .into_resolved()
    {
        Ok(Some(TreeValue::File { executable, .. })) => assert!(executable),
        other => panic!("expected executable tools/check.sh, got {other:?}"),
    }

    // Verify `recover` updates state tree without touching daemon2.
    let req_count_before = daemon2.state.lock().unwrap().raw_requests.len();
    let mut locked_ws = workspace.start_working_copy_mutation().await.unwrap();
    locked_ws.locked_wc().recover(&base_commit).await.unwrap();
    locked_ws.finish(repo.op_id().clone()).await.unwrap();
    assert_eq!(
        daemon2.state.lock().unwrap().raw_requests.len(),
        req_count_before,
        "recover must not issue VFS socket RPCs"
    );
    let persisted = VfsWorkingCopyState::load(&wc_state_dir).unwrap();
    assert!(persisted.reset_pending);
    assert_eq!(
        persisted.tree_ids,
        vec![base_commit.tree().tree_ids().as_resolved().unwrap().hex()]
    );

    unsafe {
        env::remove_var(VFS_CONTROL_SOCKET_ENV);
    }
}
