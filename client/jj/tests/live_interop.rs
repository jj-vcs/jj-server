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

//! Live integration and cross-flavor interoperability tests for `jj`.
//!
//! Zero mocks, fake servers, or synthetic fixtures: live tests require a real `jj-server`
//! configured via `TEST_JJ_SERVER_URL`, `TEST_JJ_SERVER_PROJECT`, and `TEST_JJ_SERVER_REPO`
//! (plus standard `JJ_SERVER_ACTOR_TOKEN` / `JJ_SERVER_TOKEN` / `JJ_SERVER_TOKEN_FILE` credentials).

use std::env;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use futures::AsyncReadExt as _;
use jj_lib::backend::{Backend as _, CommitId};
use jj_lib::config::{ConfigLayer, ConfigSource, StackedConfig};
use jj_lib::object_id::{HexPrefix, ObjectId as _, PrefixResolution};
use jj_lib::op_heads_store::OpHeadsStore as _;
use jj_lib::op_store::{OpStore as _, RootOperationData};
use jj_lib::ref_name::WorkspaceNameBuf;
use jj_lib::repo::Repo as _;
use jj_lib::repo_path::RepoPath;
use jj_lib::settings::UserSettings;
use jjserver_proto::commit_store::backend::ReadCommitRequest;
use jjserver_proto::jjserver::v1::{
    batch_write_file_item, batch_write_item, batch_write_result, BatchWriteFileItem, BatchWriteItem,
};
use tempfile::Builder;

use jj::backend::{JjServerBackend, CHUNKED_UPLOAD_THRESHOLD_BYTES};
use jj::config::{JjRepoConfig, JjServerRpcClients, ObjectHashFormat, JJSERVER_STORE_TYPE};
use jj::op_heads_store::{JjServerOpHeadsStore, ReconcileAttempt};
use jj::op_store::JjServerOpStore;
use jj::{ensure_remote_repository, init_jj_workspace};

fn scratch_dir(prefix: &str) -> tempfile::TempDir {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let candidate = env::temp_dir();
    let base = if candidate.is_absolute() && !candidate.starts_with(&manifest_dir) {
        candidate
    } else {
        PathBuf::from("/tmp")
    };
    fs::create_dir_all(&base).expect("create live test scratch root");
    Builder::new()
        .prefix(prefix)
        .tempdir_in(base)
        .expect("create tempdir")
}

fn live_config(repo_suffix: &str) -> Option<JjRepoConfig> {
    let endpoint = env::var("TEST_JJ_SERVER_URL")
        .ok()
        .filter(|s| !s.trim().is_empty())?;
    let project_id = env::var("TEST_JJ_SERVER_PROJECT")
        .ok()
        .filter(|s| !s.trim().is_empty())?;
    let base_repo = env::var("TEST_JJ_SERVER_REPO")
        .ok()
        .filter(|s| !s.trim().is_empty())?;
    let format = env::var("TEST_JJ_SERVER_FORMAT")
        .ok()
        .and_then(|s| ObjectHashFormat::parse_str(&s).ok())
        .unwrap_or(ObjectHashFormat::Sha1);
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let repo_id = if env::var("TEST_JJ_SERVER_EXACT_REPO").as_deref() == Ok("1") {
        base_repo
    } else {
        format!("{base_repo}-{repo_suffix}-{unique}")
    };
    Some(JjRepoConfig {
        endpoint,
        project_id,
        repo_id,
        object_format: format,
        cache_socket: env::var("JJ_SERVER_CACHE_SOCKET")
            .ok()
            .filter(|s| !s.trim().is_empty()),
        token_file: env::var("JJ_SERVER_TOKEN_FILE")
            .ok()
            .filter(|s| !s.trim().is_empty()),
        ca_cert: env::var("JJ_SERVER_CA_CERT")
            .ok()
            .filter(|s| !s.trim().is_empty()),
    })
}

fn build_user_settings() -> UserSettings {
    let mut cfg = StackedConfig::with_defaults();
    let mut layer = ConfigLayer::empty(ConfigSource::User);
    layer.set_value("user.name", "JJ Server Interop").unwrap();
    layer
        .set_value("user.email", "jj-interop@jjserver.local")
        .unwrap();
    layer.set_value("operation.hostname", "jj-interop").unwrap();
    layer.set_value("operation.username", "jj-interop").unwrap();
    cfg.add_layer(layer);
    UserSettings::from_config(cfg).expect("valid user settings")
}

#[tokio::test]
async fn jj_init_refuses_jj_lite_managed_workspace_marker() {
    let tmp = scratch_dir("jj-refuse-lite-");
    let jj_dir = tmp.path().join(".jj");
    fs::create_dir_all(&jj_dir).unwrap();
    fs::write(
        jj_dir.join("jj-server.json"),
        br#"{"workspace_id":"r/default"}"#,
    )
    .unwrap();

    let cfg = JjRepoConfig {
        endpoint: "http://127.0.0.1:50051".into(),
        project_id: "demo-workload".into(),
        repo_id: "demo-workload-a1".into(),
        object_format: ObjectHashFormat::Sha1,
        cache_socket: None,
        token_file: None,
        ca_cert: None,
    };
    let settings = build_user_settings();
    let err = match init_jj_workspace(
        &settings,
        tmp.path(),
        cfg,
        WorkspaceNameBuf::from("default"),
        None,
        true,
    )
    .await
    {
        Ok(_) => panic!("must reject jj-lite workspace marker"),
        Err(err) => err,
    };
    let msg = err.to_string();
    assert!(msg.contains("jj-server.json"), "unexpected err: {msg}");
    assert!(
        msg.contains("jj workspace update-stale"),
        "missing hint: {msg}"
    );
}

#[tokio::test]
#[ignore = "requires live jj-server (set TEST_JJ_SERVER_URL, TEST_JJ_SERVER_PROJECT, TEST_JJ_SERVER_REPO)"]
async fn live_jj_init_commit_and_backend_oid_parity() {
    let mut cfg = live_config("init")
        .expect("TEST_JJ_SERVER_URL, TEST_JJ_SERVER_PROJECT, and TEST_JJ_SERVER_REPO must be set");
    cfg.object_format = ensure_remote_repository(&cfg).await.expect("ensure repo");
    let settings = build_user_settings();
    let tmp = scratch_dir("jj-init-");
    let base_hex = env::var("TEST_JJ_SERVER_BASE")
        .ok()
        .filter(|s| !s.trim().is_empty());

    let (_ws, repo) = init_jj_workspace(
        &settings,
        tmp.path(),
        cfg.clone(),
        WorkspaceNameBuf::from("jj-client"),
        base_hex.as_deref(),
        true,
    )
    .await
    .expect("init_jj_workspace");

    // Verify store types and disjoint workspace metadata (no `.jj/jj-server.json`).
    for sub in ["store", "op_store", "op_heads"] {
        let ty = fs::read_to_string(tmp.path().join(".jj/repo").join(sub).join("type")).unwrap();
        assert_eq!(ty, JJSERVER_STORE_TYPE);
    }
    assert!(!tmp.path().join(".jj/jj-server.json").exists());

    // Read a real file from the workspace or Cargo.toml and commit via jj-lib.
    let src_path = env::var("TEST_REAL_REPO_FILE")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml"));
    let real_bytes = fs::read(&src_path).expect("read real file");
    let expected_blob_id = cfg.object_format.git_blob_hash(&real_bytes);

    let backend = JjServerBackend::from_config(&cfg).unwrap();
    let mut cursor = futures::io::Cursor::new(real_bytes.clone());
    let repo_path = RepoPath::from_internal_string("jj_interop_file").unwrap();
    let file_id = backend
        .write_file(repo_path, &mut cursor)
        .await
        .expect("write_file");
    assert_eq!(file_id.as_bytes(), expected_blob_id.as_slice());

    let mut tx = repo.start_transaction();
    let parent_id = repo
        .view()
        .get_wc_commit_id(&WorkspaceNameBuf::from("jj-client"))
        .cloned()
        .unwrap_or_else(|| repo.store().root_commit_id().clone());
    let parent = repo.store().get_commit_async(&parent_id).await.unwrap();
    let commit = tx
        .repo_mut()
        .new_commit(vec![parent.id().clone()], parent.tree())
        .set_description("jj interop live commit\n")
        .write()
        .await
        .expect("write commit");
    let committed_repo = tx.commit("jj interop test").await.expect("commit op");

    // Verify BackendService::ReadCommit exposes the exact same commit ID to jj-lite clients.
    let rpc = JjServerRpcClients::from_config(&cfg).unwrap();
    let read_resp = rpc
        .backend()
        .read_commit(ReadCommitRequest {
            repo_id: cfg.repo_id.clone(),
            commit_id: commit.id().as_bytes().to_vec(),
        })
        .await
        .expect("ReadCommit")
        .into_inner();
    let proto_commit = read_resp.commit.expect("commit present");
    assert_eq!(proto_commit.commit_id, commit.id().as_bytes());
    assert_eq!(proto_commit.description, "jj interop live commit\n");

    // Verify ResolveCommitPrefix and ResolveOperationPrefix against the live server.
    let cid_hex = commit.id().hex();
    assert_eq!(
        backend
            .resolve_commit_prefix(&cid_hex[..9])
            .await
            .expect("odd commit prefix"),
        PrefixResolution::SingleMatch(commit.id().clone())
    );
    let op_store = JjServerOpStore::from_config(
        &cfg,
        RootOperationData {
            root_commit_id: CommitId::from_bytes(&cfg.object_format.root_commit_id_bytes()),
        },
    )
    .unwrap();
    let op_hex = committed_repo.op_id().hex();
    let op_prefix = HexPrefix::try_from_hex(&op_hex[..9]).unwrap();
    assert_eq!(
        op_store
            .resolve_operation_id_prefix(&op_prefix)
            .await
            .expect("odd op prefix"),
        PrefixResolution::SingleMatch(committed_repo.op_id().clone())
    );
}

#[tokio::test]
#[ignore = "requires live jj-server (set TEST_JJ_SERVER_URL, TEST_JJ_SERVER_PROJECT, TEST_JJ_SERVER_REPO)"]
async fn live_jj_chunked_large_file_roundtrip() {
    let mut cfg = live_config("chunked")
        .expect("TEST_JJ_SERVER_URL, TEST_JJ_SERVER_PROJECT, and TEST_JJ_SERVER_REPO must be set");
    cfg.object_format = ensure_remote_repository(&cfg).await.expect("ensure repo");

    // Use an explicit real >4 MiB file (e.g., Linux kernel object/archive) or the real compiled
    // test binary executable on disk (never synthetic fixture payloads).
    let path = env::var("TEST_REAL_LARGE_FILE")
        .map(PathBuf::from)
        .unwrap_or_else(|_| env::current_exe().expect("current_exe"));
    let payload = fs::read(&path).expect("read real >4 MiB file");
    assert!(
        payload.len() > CHUNKED_UPLOAD_THRESHOLD_BYTES,
        "file {} ({} bytes) must exceed {} bytes to exercise chunked upload; set TEST_REAL_LARGE_FILE",
        path.display(),
        payload.len(),
        CHUNKED_UPLOAD_THRESHOLD_BYTES
    );

    let expected_oid = cfg.object_format.git_blob_hash(&payload);
    let backend = JjServerBackend::from_config(&cfg).unwrap();
    let repo_path = RepoPath::from_internal_string("large.bin").unwrap();
    let mut reader = futures::io::Cursor::new(payload.clone());
    let file_id = backend
        .write_file(repo_path, &mut reader)
        .await
        .expect("chunked write_file");
    assert_eq!(file_id.as_bytes(), expected_oid.as_slice());

    let mut back_reader = backend
        .read_file(repo_path, &file_id)
        .await
        .expect("read_file");
    let mut roundtripped = Vec::with_capacity(payload.len());
    back_reader
        .read_to_end(&mut roundtripped)
        .await
        .expect("read stream");
    assert_eq!(roundtripped.len(), payload.len());
    assert_eq!(roundtripped, payload);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires live jj-server (set TEST_JJ_SERVER_URL, TEST_JJ_SERVER_PROJECT, TEST_JJ_SERVER_REPO)"]
async fn live_jj_concurrent_lock_free_op_heads_and_reconcile() {
    let mut cfg = live_config("conc")
        .expect("TEST_JJ_SERVER_URL, TEST_JJ_SERVER_PROJECT, and TEST_JJ_SERVER_REPO must be set");
    cfg.object_format = ensure_remote_repository(&cfg).await.expect("ensure repo");
    let settings = build_user_settings();
    let tmp = scratch_dir("jj-conc-");

    let (_ws, base_repo) = init_jj_workspace(
        &settings,
        tmp.path(),
        cfg.clone(),
        WorkspaceNameBuf::from("seed"),
        None,
        true,
    )
    .await
    .expect("init seed repo");

    let writers: usize = env::var("TEST_CONCURRENT_WRITERS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8);

    let rt_handle = tokio::runtime::Handle::current();
    let mut handles = Vec::with_capacity(writers);
    for idx in 0..writers {
        let repo_clone = Arc::clone(&base_repo);
        let handle = rt_handle.clone();
        handles.push(tokio::task::spawn_blocking(move || {
            handle.block_on(async move {
                let mut tx = repo_clone.start_transaction();
                let root = repo_clone.store().root_commit();
                let c = tx
                    .repo_mut()
                    .new_commit(vec![root.id().clone()], root.tree())
                    .set_description(format!("concurrent jj commit #{idx}\n"))
                    .write()
                    .await
                    .expect("write commit");
                let new_repo = tx
                    .commit(format!("writer-{idx}"))
                    .await
                    .expect("publish op");
                (c.id().clone(), new_repo.op_id().clone())
            })
        }));
    }

    let mut expected_commits = Vec::with_capacity(writers);
    for h in handles {
        let (cid, _op_id) = h.await.expect("join writer");
        expected_commits.push(cid);
    }

    // Pure read-only GetOpHeads returns live heads without mutating them.
    let op_heads = JjServerOpHeadsStore::from_config(&cfg).unwrap();
    let before = op_heads.get_op_heads().await.expect("get_op_heads #1");
    let before_again = op_heads.get_op_heads().await.expect("get_op_heads #2");
    assert_eq!(before, before_again, "GetOpHeads must be pure read-only");

    // Reconcile via server CAS RPC (falling back to local load_at_head on FAILED_PRECONDITION).
    match op_heads
        .try_server_reconcile()
        .await
        .expect("ReconcileOpHeads")
    {
        ReconcileAttempt::ServerReconciled { .. } => {}
        ReconcileAttempt::FallbackToLocal { .. } => {
            let _ = base_repo
                .loader()
                .load_at_head()
                .await
                .expect("local fallback merge");
        }
    }

    let after = op_heads
        .get_op_heads()
        .await
        .expect("get_op_heads after reconcile");
    assert_eq!(
        after.len(),
        1,
        "reconcile must converge to a single op head"
    );

    let converged = base_repo
        .loader()
        .load_at_head()
        .await
        .expect("load converged head");
    for cid in &expected_commits {
        assert!(
            converged.view().heads().contains(cid),
            "lost concurrent commit {} after reconciliation",
            cid.hex()
        );
    }

    // Also smoke-check BatchWrite with a real file read from Cargo.toml.
    let cargo_bytes =
        fs::read(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml")).unwrap();
    let expected_file_id = cfg.object_format.git_blob_hash(&cargo_bytes);
    let backend = JjServerBackend::from_config(&cfg).unwrap();
    let batch_resp = backend
        .batch_write(vec![BatchWriteItem {
            item: Some(batch_write_item::Item::File(BatchWriteFileItem {
                content: Some(batch_write_file_item::Content::RawContent(cargo_bytes)),
                expected_id: Some(expected_file_id.clone()),
            })),
        }])
        .await
        .expect("BatchWrite");
    assert_eq!(batch_resp.results.len(), 1);
    assert_eq!(
        batch_resp.results[0].result,
        Some(batch_write_result::Result::FileId(expected_file_id))
    );
}
