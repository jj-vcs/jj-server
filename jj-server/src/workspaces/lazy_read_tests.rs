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

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt as _;
use jjserver_proto::commit_store::backend::{Commit, TreeEntry};
use jjserver_proto::jjserver::v1::admin_client::AdminClient;
use jjserver_proto::jjserver::v1::workspaces_client::WorkspacesClient;
use jjserver_proto::jjserver::v1::workspaces_server::Workspaces as _;
use jjserver_proto::jjserver::v1::{
    action, Action, ChangeEntry, ChangeKind, CommitAction, ObjectFormat, OpenWorkspaceRequest,
    ReadBlobRequest, ReadTreeRequest, RegisterProjectRequest, RunActionsRequest, TreeEntryKind,
    WriteChangesRequest,
};
use tonic::metadata::MetadataValue;
use tonic::Code;

use crate::auth::is_write_path;
use crate::cas_mirror::NoopCasMirror;
use crate::config::{AuthMode, ServerConfig};
use crate::error_util::StoreResult;
use crate::hash_utils::{
    compute_content_sha256, compute_git_blob_hash_with_format, serialize_and_hash_git_tree,
    EMPTY_TREE_SHA1_HEX, EMPTY_TREE_SHA256_HEX,
};
use crate::jj_engine::RepoCache;
use crate::metrics::MetricsRegistry;
use crate::store::memory::MemoryStore;
use crate::traits::{
    Authenticator, CallerIdentity, CommitExtras, ObjectStore, ProjectFormat, ProjectRecord,
    RepoRecord, Stores,
};
use crate::workspaces::WorkspacesServiceImpl;
use crate::{AppState, TestServerHarness};

fn isolated_tempdir(prefix: &str) -> tempfile::TempDir {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let candidate = std::env::temp_dir();
    let base = if candidate.is_absolute() && !candidate.starts_with(&manifest_dir) {
        candidate.join("jj-server-lazy-api-tmp")
    } else {
        PathBuf::from("/tmp/jj-server-lazy-api-tmp")
    };
    std::fs::create_dir_all(&base).expect("create isolated temp dir");
    tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in(&base)
        .expect("create tempdir")
}

/// Transparent wrapper over any `ObjectStore` that counts `get_blob` and `get_blob_digest`
/// invocations to prove `ReadTree` never fetches blob bytes.
struct CountingObjectStore {
    inner: Arc<dyn ObjectStore>,
    get_blob_calls: AtomicU64,
    get_blob_digest_calls: AtomicU64,
}

impl CountingObjectStore {
    fn new(inner: Arc<dyn ObjectStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            get_blob_calls: AtomicU64::new(0),
            get_blob_digest_calls: AtomicU64::new(0),
        })
    }

    fn get_blob_calls(&self) -> u64 {
        self.get_blob_calls.load(Ordering::SeqCst)
    }

    fn get_blob_digest_calls(&self) -> u64 {
        self.get_blob_digest_calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl ObjectStore for CountingObjectStore {
    async fn register_project(
        &self,
        project_id: &str,
        format: ProjectFormat,
    ) -> StoreResult<(ProjectRecord, bool)> {
        self.inner.register_project(project_id, format).await
    }

    async fn get_project(&self, project_id: &str) -> StoreResult<Option<ProjectRecord>> {
        self.inner.get_project(project_id).await
    }

    async fn ensure_project(&self, project_id: &str) -> StoreResult<ProjectRecord> {
        self.inner.ensure_project(project_id).await
    }

    async fn register_repo(&self, project_id: &str, repo_id: &str) -> StoreResult<RepoRecord> {
        self.inner.register_repo(project_id, repo_id).await
    }

    async fn get_repo(&self, repo_id: &str) -> StoreResult<Option<RepoRecord>> {
        self.inner.get_repo(repo_id).await
    }

    async fn delete_repo(&self, project_id: &str, repo_id: &str) -> StoreResult<bool> {
        self.inner.delete_repo(project_id, repo_id).await
    }

    async fn put_blob(
        &self,
        project_id: &str,
        object_id: &[u8],
        content: &[u8],
        sha256: [u8; 32],
    ) -> StoreResult<()> {
        self.inner
            .put_blob(project_id, object_id, content, sha256)
            .await
    }

    async fn put_blobs_batch(
        &self,
        project_id: &str,
        blobs: &[(&[u8], &[u8], [u8; 32])],
    ) -> StoreResult<()> {
        self.inner.put_blobs_batch(project_id, blobs).await
    }

    async fn get_blob(&self, project_id: &str, object_id: &[u8]) -> StoreResult<Option<Bytes>> {
        self.get_blob_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.get_blob(project_id, object_id).await
    }

    async fn get_blob_range(
        &self,
        project_id: &str,
        object_id: &[u8],
        offset: u64,
        length: u64,
    ) -> StoreResult<Option<(Bytes, u64)>> {
        self.get_blob_calls.fetch_add(1, Ordering::SeqCst);
        self.inner
            .get_blob_range(project_id, object_id, offset, length)
            .await
    }

    async fn get_blob_digest(
        &self,
        project_id: &str,
        object_id: &[u8],
    ) -> StoreResult<Option<([u8; 32], i64)>> {
        self.get_blob_digest_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.get_blob_digest(project_id, object_id).await
    }

    async fn put_symlink(
        &self,
        project_id: &str,
        object_id: &[u8],
        target: &str,
    ) -> StoreResult<()> {
        self.inner.put_symlink(project_id, object_id, target).await
    }

    async fn get_symlink(&self, project_id: &str, object_id: &[u8]) -> StoreResult<Option<String>> {
        self.inner.get_symlink(project_id, object_id).await
    }

    async fn put_tree(
        &self,
        project_id: &str,
        object_id: &[u8],
        git_tree_bytes: &[u8],
        entries: &[TreeEntry],
    ) -> StoreResult<()> {
        self.inner
            .put_tree(project_id, object_id, git_tree_bytes, entries)
            .await
    }

    async fn get_tree(
        &self,
        project_id: &str,
        object_id: &[u8],
    ) -> StoreResult<Option<Vec<TreeEntry>>> {
        self.inner.get_tree(project_id, object_id).await
    }

    async fn put_commit(
        &self,
        project_id: &str,
        object_id: &[u8],
        git_commit_bytes: &[u8],
        extras: &CommitExtras,
    ) -> StoreResult<()> {
        self.inner
            .put_commit(project_id, object_id, git_commit_bytes, extras)
            .await
    }

    async fn get_commit(&self, project_id: &str, object_id: &[u8]) -> StoreResult<Option<Commit>> {
        self.inner.get_commit(project_id, object_id).await
    }

    async fn get_commit_extras(
        &self,
        project_id: &str,
        object_id: &[u8],
    ) -> StoreResult<Option<CommitExtras>> {
        self.inner.get_commit_extras(project_id, object_id).await
    }

    async fn count_commits(&self, project_id: Option<&str>) -> StoreResult<i64> {
        self.inner.count_commits(project_id).await
    }

    async fn graph_commit_ancestors(
        &self,
        project_id: &str,
        commit_id: &[u8],
        max_depth: u32,
    ) -> StoreResult<Vec<Vec<u8>>> {
        self.inner
            .graph_commit_ancestors(project_id, commit_id, max_depth)
            .await
    }

    async fn graph_tree_objects(
        &self,
        project_id: &str,
        root_tree_id: &[u8],
        max_depth: u32,
    ) -> StoreResult<Vec<Vec<u8>>> {
        self.inner
            .graph_tree_objects(project_id, root_tree_id, max_depth)
            .await
    }

    async fn graph_commit_parents(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> StoreResult<Vec<Vec<u8>>> {
        self.inner.graph_commit_parents(project_id, commit_id).await
    }
}

async fn fetch_statz(admin_endpoint: &str, project_id: Option<&str>) -> serde_json::Value {
    let url = match project_id {
        Some(pid) => format!("{admin_endpoint}/statz?project_id={pid}"),
        None => format!("{admin_endpoint}/statz"),
    };
    reqwest::get(url)
        .await
        .expect("GET /statz")
        .json()
        .await
        .expect("parse /statz JSON")
}

async fn collect_blob_stream(
    ws: &mut WorkspacesClient<tonic::transport::Channel>,
    req: ReadBlobRequest,
) -> Result<(Vec<u8>, u64, usize), tonic::Status> {
    let mut stream = ws.read_blob(req).await?.into_inner();
    let mut buf = Vec::new();
    let mut total_size = None;
    let mut chunks = 0usize;
    let mut saw_eof = false;
    while let Some(msg) = stream.next().await {
        let msg = msg?;
        assert!(!saw_eof, "received chunk after eof=true");
        chunks += 1;
        match total_size {
            None => total_size = Some(msg.total_size),
            Some(prev) => assert_eq!(prev, msg.total_size, "total_size must stay constant"),
        }
        buf.extend_from_slice(&msg.chunk);
        saw_eof = msg.eof;
    }
    assert!(saw_eof, "ReadBlob stream must terminate with eof=true");
    Ok((buf, total_size.expect("at least one chunk"), chunks))
}

#[tokio::test]
async fn read_tree_returns_entries_and_size_bytes_without_fetching_blobs() {
    let tmp = isolated_tempdir("jj-lazy-read-tree-");
    let cfg = ServerConfig {
        index_cache_dir: Some(tmp.path().join("idx")),
        ..ServerConfig::default()
    };
    let metrics = MetricsRegistry::new();
    let access_policy =
        Arc::new(crate::auth::acl::ProjectAccessPolicy::from_config(&cfg).expect("access policy"));
    let commit_tokens = Arc::new(
        crate::auth::commit_token::CommitTokenAuthority::from_config(&cfg).expect("commit tokens"),
    );
    let auth = crate::auth::build_authenticator_with_commit_tokens(&cfg, commit_tokens.clone())
        .expect("build auth");
    let cas_mirror: Arc<dyn crate::traits::CasMirrorService> = Arc::new(NoopCasMirror);
    let mem = MemoryStore::new(ProjectFormat::Sha1, cas_mirror.clone(), metrics.clone());
    let counting = CountingObjectStore::new(mem.clone());
    let stores = Stores {
        objects: counting.clone(),
        ops: mem.clone(),
        op_heads: mem.clone(),
        workspaces: mem,
    };
    let state = AppState {
        config: Arc::new(cfg),
        stores,
        auth,
        access_policy,
        commit_tokens,
        cas_mirror,
        metrics,
        repo_cache: Arc::new(RepoCache::default()),
        project_formats: Arc::new(dashmap::DashMap::new()),
        ws_applied_seqs: Arc::new(dashmap::DashMap::new()),
        wc_meta_cache: Arc::new(dashmap::DashMap::new()),
        actor_projects: Arc::new(dashmap::DashMap::new()),
        commit_reachability_cache: Arc::new(dashmap::DashMap::new()),
    };
    let harness = TestServerHarness::spawn_with_state(state)
        .await
        .expect("spawn harness");

    let mut admin = AdminClient::connect(harness.admin_endpoint())
        .await
        .expect("connect admin");
    let mut ws = WorkspacesClient::connect(harness.data_endpoint())
        .await
        .expect("connect data");

    admin
        .register_project(RegisterProjectRequest {
            project_id: "lazy-proj".into(),
            object_format: ObjectFormat::Sha1 as i32,
        })
        .await
        .expect("register project");

    let open = ws
        .open_workspace(OpenWorkspaceRequest {
            project_id: "lazy-proj".into(),
            repo_id: "lazy-proj-repo".into(),
            name: "default".into(),
            base_commit_id: String::new(),
        })
        .await
        .expect("open workspace")
        .into_inner();

    let readme_bytes = b"# JJ Server Lazy VFS Readme\n".to_vec();
    let big_bytes: Vec<u8> = (0..(200 * 1024))
        .map(|i| ((i * 31 + 7) % 251) as u8)
        .collect();
    let script_bytes = b"#!/usr/bin/env bash\necho ok\n".to_vec();
    let deep_bytes = b"deep nested file content".to_vec();
    let symlink_target = "scripts/run.sh".to_string();

    ws.write_changes(WriteChangesRequest {
        workspace_id: open.workspace_id.clone(),
        first_seq: 1,
        changes: vec![
            ChangeEntry {
                path: "README.md".into(),
                kind: ChangeKind::File as i32,
                content: readme_bytes.clone(),
                symlink_target: String::new(),
                executable: false,
                seq: 1,
            },
            ChangeEntry {
                path: "big.bin".into(),
                kind: ChangeKind::File as i32,
                content: big_bytes.clone(),
                symlink_target: String::new(),
                executable: false,
                seq: 2,
            },
            ChangeEntry {
                path: "empty.txt".into(),
                kind: ChangeKind::File as i32,
                content: Vec::new(),
                symlink_target: String::new(),
                executable: false,
                seq: 3,
            },
            ChangeEntry {
                path: "latest".into(),
                kind: ChangeKind::Symlink as i32,
                content: Vec::new(),
                symlink_target: symlink_target.clone(),
                executable: false,
                seq: 4,
            },
            ChangeEntry {
                path: "scripts/run.sh".into(),
                kind: ChangeKind::Executable as i32,
                content: script_bytes.clone(),
                symlink_target: String::new(),
                executable: true,
                seq: 5,
            },
            ChangeEntry {
                path: "scripts/sub/deep.txt".into(),
                kind: ChangeKind::File as i32,
                content: deep_bytes.clone(),
                symlink_target: String::new(),
                executable: false,
                seq: 6,
            },
        ],
    })
    .await
    .expect("write changes");

    let committed = ws
        .run_actions(RunActionsRequest {
            workspace_id: open.workspace_id.clone(),
            min_seq: 6,
            actions: vec![Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: "seed lazy-read tree".into(),
                    paths: Vec::new(),
                })),
            }],
        })
        .await
        .expect("commit")
        .into_inner();
    assert!(!committed.created_commit_id.is_empty());

    // Resolve the committed root tree ID directly from the stored commit metadata.
    let commit_bytes = hex::decode(&committed.created_commit_id).expect("decode commit hex");
    let stored_commit = harness
        .state
        .stores
        .objects
        .get_commit("lazy-proj", &commit_bytes)
        .await
        .expect("get_commit")
        .expect("commit present");
    let root_tree_id = hex::encode(&stored_commit.root_tree_id[0]);

    // Record baseline `get_blob` count after commit setup (ReadTree must add ZERO calls).
    let blob_calls_before = counting.get_blob_calls();
    let digest_calls_before = counting.get_blob_digest_calls();

    // 1. ReadTree on root tree
    let root_resp = ws
        .read_tree(ReadTreeRequest {
            project_id: "lazy-proj".into(),
            tree_id: root_tree_id.clone(),
        })
        .await
        .expect("ReadTree root")
        .into_inner();
    assert_eq!(root_resp.tree_id, root_tree_id);

    let names: Vec<&str> = root_resp.entries.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(
        names,
        vec!["README.md", "big.bin", "empty.txt", "latest", "scripts"]
    );

    let readme = &root_resp.entries[0];
    assert_eq!(readme.kind(), TreeEntryKind::File);
    assert_eq!(readme.size_bytes, readme_bytes.len() as u64);
    assert!(!readme.executable);
    assert!(readme.symlink_target.is_empty());
    assert_eq!(
        readme.object_id,
        hex::encode(compute_git_blob_hash_with_format(
            ProjectFormat::Sha1,
            &readme_bytes
        ))
    );

    let big = &root_resp.entries[1];
    assert_eq!(big.kind(), TreeEntryKind::File);
    assert_eq!(big.size_bytes, big_bytes.len() as u64);
    assert!(!big.executable);
    assert_eq!(
        big.object_id,
        hex::encode(compute_git_blob_hash_with_format(
            ProjectFormat::Sha1,
            &big_bytes
        ))
    );

    let empty = &root_resp.entries[2];
    assert_eq!(empty.kind(), TreeEntryKind::File);
    assert_eq!(empty.size_bytes, 0);
    assert!(!empty.executable);

    let latest = &root_resp.entries[3];
    assert_eq!(latest.kind(), TreeEntryKind::Symlink);
    assert_eq!(latest.size_bytes, symlink_target.len() as u64);
    assert!(!latest.executable);
    assert_eq!(latest.symlink_target, symlink_target);

    let scripts_dir = &root_resp.entries[4];
    assert_eq!(scripts_dir.kind(), TreeEntryKind::Tree);
    assert_eq!(scripts_dir.size_bytes, 0);
    assert!(!scripts_dir.executable);
    assert!(scripts_dir.symlink_target.is_empty());

    // 2. ReadTree on nested `scripts` subtree
    let scripts_resp = ws
        .read_tree(ReadTreeRequest {
            project_id: "lazy-proj".into(),
            tree_id: scripts_dir.object_id.clone(),
        })
        .await
        .expect("ReadTree scripts")
        .into_inner();
    let script_names: Vec<&str> = scripts_resp
        .entries
        .iter()
        .map(|e| e.name.as_str())
        .collect();
    assert_eq!(script_names, vec!["run.sh", "sub"]);
    let run_sh = &scripts_resp.entries[0];
    assert_eq!(run_sh.kind(), TreeEntryKind::Executable);
    assert!(run_sh.executable);
    assert_eq!(run_sh.size_bytes, script_bytes.len() as u64);
    assert_eq!(
        run_sh.object_id,
        hex::encode(compute_git_blob_hash_with_format(
            ProjectFormat::Sha1,
            &script_bytes
        ))
    );
    let sub_dir = &scripts_resp.entries[1];
    assert_eq!(sub_dir.kind(), TreeEntryKind::Tree);
    assert_eq!(sub_dir.size_bytes, 0);

    // 3. ReadTree on canonical empty tree sentinel
    let empty_tree_resp = ws
        .read_tree(ReadTreeRequest {
            project_id: "lazy-proj".into(),
            tree_id: EMPTY_TREE_SHA1_HEX.into(),
        })
        .await
        .expect("ReadTree empty tree")
        .into_inner();
    assert_eq!(empty_tree_resp.tree_id, EMPTY_TREE_SHA1_HEX);
    assert!(empty_tree_resp.entries.is_empty());

    // Critical invariant: ZERO `ObjectStore::get_blob` calls during ReadTree, metadata only!
    assert_eq!(
        counting.get_blob_calls(),
        blob_calls_before,
        "ReadTree MUST NEVER invoke ObjectStore::get_blob"
    );
    assert!(
        counting.get_blob_digest_calls() >= digest_calls_before + 4,
        "ReadTree should resolve file sizes via ObjectStore::get_blob_digest"
    );

    // Critical invariant: /statz reports tree_reads_total == 3 and ZERO blob reads/bytes!
    let statz = fetch_statz(&harness.admin_endpoint(), None).await;
    assert_eq!(statz["tree_reads_total"], 3);
    assert_eq!(statz["blob_reads_total"], 0);
    assert_eq!(statz["blob_bytes_served_total"], 0);

    let proj_statz = fetch_statz(&harness.admin_endpoint(), Some("lazy-proj")).await;
    assert_eq!(proj_statz["tree_reads_total"], 3);
    assert_eq!(proj_statz["blob_reads_total"], 0);
    assert_eq!(proj_statz["blob_bytes_served_total"], 0);
}

#[tokio::test]
async fn read_blob_streams_full_ranged_empty_and_eof_slices_with_statz_counters() {
    let tmp = isolated_tempdir("jj-lazy-read-blob-");
    let cfg = ServerConfig {
        index_cache_dir: Some(tmp.path().join("idx")),
        ..ServerConfig::default()
    };
    let harness = TestServerHarness::spawn(cfg).await.expect("spawn harness");

    let mut admin = AdminClient::connect(harness.admin_endpoint())
        .await
        .expect("connect admin");
    let mut ws = WorkspacesClient::connect(harness.data_endpoint())
        .await
        .expect("connect data");

    admin
        .register_project(RegisterProjectRequest {
            project_id: "blob-proj".into(),
            object_format: ObjectFormat::Sha1 as i32,
        })
        .await
        .expect("register project");

    // Seed a 200 KiB multi-chunk blob and an empty blob directly into ObjectStore.
    let big_content: Vec<u8> = (0..(200 * 1024))
        .map(|i| ((i * 17 + 3) % 256) as u8)
        .collect();
    let big_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &big_content);
    let big_hex = hex::encode(&big_oid);
    harness
        .state
        .stores
        .objects
        .put_blob(
            "blob-proj",
            &big_oid,
            &big_content,
            compute_content_sha256(&big_content),
        )
        .await
        .expect("put big blob");

    let empty_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, b"");
    let empty_hex = hex::encode(&empty_oid);
    harness
        .state
        .stores
        .objects
        .put_blob("blob-proj", &empty_oid, b"", compute_content_sha256(b""))
        .await
        .expect("put empty blob");

    // 1. Full read (offset=0, length=0) streams in 64 KiB chunks (4 chunks for 200 KiB).
    let (got_full, total_size, chunks) = collect_blob_stream(
        &mut ws,
        ReadBlobRequest {
            project_id: "blob-proj".into(),
            object_id: big_hex.to_uppercase(), // uppercase hex should also decode cleanly
            offset: 0,
            length: 0,
        },
    )
    .await
    .expect("full ReadBlob");
    assert_eq!(total_size, big_content.len() as u64);
    assert_eq!(chunks, 4);
    assert_eq!(got_full, big_content);

    // 2. Ranged mid-file slice spanning 2 chunks (70,000 bytes starting at offset 50,000).
    let (got_mid, mid_total, mid_chunks) = collect_blob_stream(
        &mut ws,
        ReadBlobRequest {
            project_id: "blob-proj".into(),
            object_id: big_hex.clone(),
            offset: 50_000,
            length: 70_000,
        },
    )
    .await
    .expect("ranged mid ReadBlob");
    assert_eq!(mid_total, big_content.len() as u64);
    assert_eq!(mid_chunks, 2);
    assert_eq!(got_mid, &big_content[50_000..120_000]);

    // 3. Ranged tail slice where offset + length extends past EOF (clamped cleanly to EOF).
    let tail_offset = (big_content.len() - 123) as u64;
    let (got_tail, tail_total, tail_chunks) = collect_blob_stream(
        &mut ws,
        ReadBlobRequest {
            project_id: "blob-proj".into(),
            object_id: big_hex.clone(),
            offset: tail_offset,
            length: 5000,
        },
    )
    .await
    .expect("ranged tail ReadBlob");
    assert_eq!(tail_total, big_content.len() as u64);
    assert_eq!(tail_chunks, 1);
    assert_eq!(got_tail, &big_content[tail_offset as usize..]);

    // 4. Offset at/beyond EOF returns single empty EOF frame without overflowing.
    let (got_eof, eof_total, eof_chunks) = collect_blob_stream(
        &mut ws,
        ReadBlobRequest {
            project_id: "blob-proj".into(),
            object_id: big_hex.clone(),
            offset: u64::MAX,
            length: u64::MAX,
        },
    )
    .await
    .expect("past-EOF ReadBlob");
    assert_eq!(eof_total, big_content.len() as u64);
    assert_eq!(eof_chunks, 1);
    assert!(got_eof.is_empty());

    // 5. Empty 0-byte blob returns single empty EOF frame with total_size=0.
    let (got_empty, empty_total, empty_chunks) = collect_blob_stream(
        &mut ws,
        ReadBlobRequest {
            project_id: "blob-proj".into(),
            object_id: empty_hex,
            offset: 0,
            length: 0,
        },
    )
    .await
    .expect("empty ReadBlob");
    assert_eq!(empty_total, 0);
    assert_eq!(empty_chunks, 1);
    assert!(got_empty.is_empty());

    // Verify exact /statz counters.
    let expected_bytes = (big_content.len() + 70_000 + 123) as u64;
    let statz = fetch_statz(&harness.admin_endpoint(), None).await;
    assert_eq!(statz["tree_reads_total"], 0);
    assert_eq!(statz["blob_reads_total"], 5);
    assert_eq!(statz["blob_bytes_served_total"], expected_bytes);

    let proj_statz = fetch_statz(&harness.admin_endpoint(), Some("blob-proj")).await;
    assert_eq!(proj_statz["blob_reads_total"], 5);
    assert_eq!(proj_statz["blob_bytes_served_total"], expected_bytes);
}

#[tokio::test]
async fn cross_project_read_tree_and_read_blob_isolation_and_validation() {
    let tmp = isolated_tempdir("jj-lazy-read-acl-");
    let cfg = ServerConfig {
        index_cache_dir: Some(tmp.path().join("idx")),
        ..ServerConfig::default()
    };
    let harness = TestServerHarness::spawn(cfg).await.expect("spawn harness");

    let mut admin = AdminClient::connect(harness.admin_endpoint())
        .await
        .expect("connect admin");
    let mut ws = WorkspacesClient::connect(harness.data_endpoint())
        .await
        .expect("connect data");

    for (pid, fmt) in [
        ("project-alpha", ObjectFormat::Sha1),
        ("project-beta", ObjectFormat::Sha1),
        ("project-sha256", ObjectFormat::Sha256),
    ] {
        admin
            .register_project(RegisterProjectRequest {
                project_id: pid.into(),
                object_format: fmt as i32,
            })
            .await
            .expect("register project");
    }

    // Store a blob and tree ONLY in `project-alpha`.
    let alpha_secret = b"alpha-confidential-payload-999";
    let alpha_blob_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, alpha_secret);
    let alpha_blob_hex = hex::encode(&alpha_blob_oid);
    harness
        .state
        .stores
        .objects
        .put_blob(
            "project-alpha",
            &alpha_blob_oid,
            alpha_secret,
            compute_content_sha256(alpha_secret),
        )
        .await
        .expect("put alpha blob");

    let alpha_entries = vec![TreeEntry {
        name: "secret.txt".into(),
        value: Some(jjserver_proto::commit_store::backend::TreeValue {
            value: Some(
                jjserver_proto::commit_store::backend::tree_value::Value::File(
                    jjserver_proto::commit_store::backend::File {
                        id: alpha_blob_oid.clone(),
                        executable: false,
                        copy_id: Vec::new(),
                    },
                ),
            ),
        }),
    }];
    let (alpha_tree_bytes, alpha_tree_oid) =
        serialize_and_hash_git_tree(ProjectFormat::Sha1, &alpha_entries).expect("hash tree");
    let alpha_tree_hex = hex::encode(&alpha_tree_oid);
    harness
        .state
        .stores
        .objects
        .put_tree(
            "project-alpha",
            &alpha_tree_oid,
            &alpha_tree_bytes,
            &alpha_entries,
        )
        .await
        .expect("put alpha tree");

    // 1. Cross-project ReadTree using alpha's valid tree_id against project-beta -> NotFound.
    let err = ws
        .read_tree(ReadTreeRequest {
            project_id: "project-beta".into(),
            tree_id: alpha_tree_hex.clone(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);

    // 2. Cross-project ReadBlob using alpha's valid blob object_id against project-beta ->
    //    NotFound.
    let err = collect_blob_stream(
        &mut ws,
        ReadBlobRequest {
            project_id: "project-beta".into(),
            object_id: alpha_blob_hex.clone(),
            offset: 0,
            length: 0,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);

    // 2b. Cross-project metadata probing: even if project-beta writes a tree referencing
    // alpha's valid blob OID, ReadTree MUST return NotFound and never leak alpha's size_bytes.
    harness
        .state
        .stores
        .objects
        .put_tree(
            "project-beta",
            &alpha_tree_oid,
            &alpha_tree_bytes,
            &alpha_entries,
        )
        .await
        .expect("seed crafted tree in beta referencing alpha blob");
    assert_eq!(
        ws.read_tree(ReadTreeRequest {
            project_id: "project-beta".into(),
            tree_id: alpha_tree_hex.clone(),
        })
        .await
        .unwrap_err()
        .code(),
        Code::NotFound,
        "ReadTree must not leak cross-project blob size_bytes metadata"
    );

    // 3. Nonexistent project -> NotFound (even for canonical empty tree sentinel!).
    assert_eq!(
        ws.read_tree(ReadTreeRequest {
            project_id: "does-not-exist".into(),
            tree_id: EMPTY_TREE_SHA1_HEX.into(),
        })
        .await
        .unwrap_err()
        .code(),
        Code::NotFound
    );
    assert_eq!(
        collect_blob_stream(
            &mut ws,
            ReadBlobRequest {
                project_id: "does-not-exist".into(),
                object_id: alpha_blob_hex.clone(),
                offset: 0,
                length: 0,
            },
        )
        .await
        .unwrap_err()
        .code(),
        Code::NotFound
    );

    // 4. Kind confusion within the same project: reading a tree via ReadBlob or a blob via ReadTree
    //    -> NotFound.
    assert_eq!(
        collect_blob_stream(
            &mut ws,
            ReadBlobRequest {
                project_id: "project-alpha".into(),
                object_id: alpha_tree_hex.clone(),
                offset: 0,
                length: 0,
            },
        )
        .await
        .unwrap_err()
        .code(),
        Code::NotFound
    );
    assert_eq!(
        ws.read_tree(ReadTreeRequest {
            project_id: "project-alpha".into(),
            tree_id: alpha_blob_hex.clone(),
        })
        .await
        .unwrap_err()
        .code(),
        Code::NotFound
    );

    // 5. Validation errors -> InvalidArgument.
    for bad_req in [
        ReadTreeRequest {
            project_id: String::new(),
            tree_id: alpha_tree_hex.clone(),
        },
        ReadTreeRequest {
            project_id: "bad/slash".into(),
            tree_id: alpha_tree_hex.clone(),
        },
        ReadTreeRequest {
            project_id: "project-alpha".into(),
            tree_id: "not-hex!".into(),
        },
        ReadTreeRequest {
            project_id: "project-alpha".into(),
            tree_id: "abcd".into(),
        },
        ReadTreeRequest {
            project_id: "project-sha256".into(),
            tree_id: EMPTY_TREE_SHA1_HEX.into(), // 40-char SHA-1 hex on SHA-256 project
        },
    ] {
        assert_eq!(
            ws.read_tree(bad_req).await.unwrap_err().code(),
            Code::InvalidArgument
        );
    }

    // 6. None of the denied/invalid calls incremented any /statz read counter!
    let statz_before_ok = fetch_statz(&harness.admin_endpoint(), None).await;
    assert_eq!(statz_before_ok["tree_reads_total"], 0);
    assert_eq!(statz_before_ok["blob_reads_total"], 0);
    assert_eq!(statz_before_ok["blob_bytes_served_total"], 0);

    // 7. Legitimate reads on `project-alpha` and `project-sha256` succeed cleanly.
    let alpha_tree_resp = ws
        .read_tree(ReadTreeRequest {
            project_id: "project-alpha".into(),
            tree_id: alpha_tree_hex,
        })
        .await
        .expect("ReadTree on owning project")
        .into_inner();
    assert_eq!(alpha_tree_resp.entries.len(), 1);
    assert_eq!(
        alpha_tree_resp.entries[0].size_bytes,
        alpha_secret.len() as u64
    );

    let (alpha_bytes, _, _) = collect_blob_stream(
        &mut ws,
        ReadBlobRequest {
            project_id: "project-alpha".into(),
            object_id: alpha_blob_hex,
            offset: 0,
            length: 0,
        },
    )
    .await
    .expect("ReadBlob on owning project");
    assert_eq!(alpha_bytes, alpha_secret);

    let sha256_empty = ws
        .read_tree(ReadTreeRequest {
            project_id: "project-sha256".into(),
            tree_id: EMPTY_TREE_SHA256_HEX.into(),
        })
        .await
        .expect("ReadTree SHA-256 empty tree")
        .into_inner();
    assert!(sha256_empty.entries.is_empty());
}

struct StaticHeaderAuthenticator;

#[async_trait]
impl Authenticator for StaticHeaderAuthenticator {
    async fn authenticate(
        &self,
        metadata: &tonic::metadata::MetadataMap,
        is_write: bool,
        _is_admin_port: bool,
    ) -> Result<CallerIdentity, tonic::Status> {
        let Some(auth) = metadata.get("authorization").and_then(|v| v.to_str().ok()) else {
            return Err(tonic::Status::unauthenticated(
                "missing Authorization Bearer token",
            ));
        };
        let identity = match auth {
            "Bearer worker-ro-token" => CallerIdentity::Actor {
                sub: "actor/jj-server-agents/worker-1".into(),
                atespace: "jj-server-agents".into(),
                actor_name: "worker-1".into(),
                actor_uid: "uid-worker-1".into(),
                is_worker_for_actor: true,
                bound_project: None,
            },
            "Bearer actor-rw-token" => CallerIdentity::Actor {
                sub: "actor/jj-server-agents/agent-1".into(),
                atespace: "jj-server-agents".into(),
                actor_name: "agent-1".into(),
                actor_uid: "uid-agent-1".into(),
                is_worker_for_actor: false,
                bound_project: None,
            },
            _ => return Err(tonic::Status::unauthenticated("invalid token")),
        };
        if is_write {
            identity.check_write_allowed()?;
        }
        Ok(identity)
    }
}

#[tokio::test]
async fn strict_mode_rejects_unauthenticated_and_allows_readonly_worker_tokens() {
    assert!(!is_write_path("/jjserver.v1.Workspaces/ReadTree"));
    assert!(!is_write_path("/jjserver.v1.Workspaces/ReadBlob"));

    // Part A: Real production `ServerAuthenticator` in `AuthMode::Strict`.
    let tmp = isolated_tempdir("jj-lazy-read-strict-");
    let strict_cfg = ServerConfig {
        auth_mode: AuthMode::Strict,
        index_cache_dir: Some(tmp.path().join("idx-strict")),
        ..ServerConfig::default()
    };
    let strict_harness = TestServerHarness::spawn(strict_cfg)
        .await
        .expect("spawn strict harness");
    strict_harness
        .state
        .stores
        .objects
        .register_project("strict-proj", ProjectFormat::Sha1)
        .await
        .expect("seed project");
    let blob_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, b"strict-data");
    let blob_hex = hex::encode(&blob_oid);
    strict_harness
        .state
        .stores
        .objects
        .put_blob(
            "strict-proj",
            &blob_oid,
            b"strict-data",
            compute_content_sha256(b"strict-data"),
        )
        .await
        .expect("seed blob");

    let mut strict_ws = WorkspacesClient::connect(strict_harness.data_endpoint())
        .await
        .expect("connect strict data");

    // 1. Unauthenticated calls (no header) fail with Unauthenticated.
    assert_eq!(
        strict_ws
            .read_tree(ReadTreeRequest {
                project_id: "strict-proj".into(),
                tree_id: EMPTY_TREE_SHA1_HEX.into(),
            })
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    assert_eq!(
        collect_blob_stream(
            &mut strict_ws,
            ReadBlobRequest {
                project_id: "strict-proj".into(),
                object_id: blob_hex.clone(),
                offset: 0,
                length: 0,
            },
        )
        .await
        .unwrap_err()
        .code(),
        Code::Unauthenticated
    );

    // 2. Placeholder token is rejected in Strict mode.
    let mut placeholder_rt = tonic::Request::new(ReadTreeRequest {
        project_id: "strict-proj".into(),
        tree_id: EMPTY_TREE_SHA1_HEX.into(),
    });
    placeholder_rt.metadata_mut().insert(
        "authorization",
        MetadataValue::from_static("Bearer placeholder"),
    );
    assert_eq!(
        strict_ws
            .read_tree(placeholder_rt)
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    let mut placeholder_rb = tonic::Request::new(ReadBlobRequest {
        project_id: "strict-proj".into(),
        object_id: blob_hex.clone(),
        offset: 0,
        length: 0,
    });
    placeholder_rb.metadata_mut().insert(
        "authorization",
        MetadataValue::from_static("Bearer placeholder"),
    );
    assert_eq!(
        strict_ws
            .read_blob(placeholder_rb)
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );

    // 3. Defense-in-depth: direct service invocation without middleware still rejects Anonymous in
    //    Strict mode.
    let direct_svc = WorkspacesServiceImpl::new(strict_harness.state.clone());
    assert_eq!(
        direct_svc
            .read_tree(tonic::Request::new(ReadTreeRequest {
                project_id: "strict-proj".into(),
                tree_id: EMPTY_TREE_SHA1_HEX.into(),
            }))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    assert_eq!(
        direct_svc
            .read_blob(tonic::Request::new(ReadBlobRequest {
                project_id: "strict-proj".into(),
                object_id: blob_hex.clone(),
                offset: 0,
                length: 0,
            }))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );

    // Part B: Strict middleware permits read-only `worker-for-actor` tokens on ReadTree/ReadBlob
    // while continuing to block write RPCs like OpenWorkspace.
    let ro_cfg = ServerConfig {
        auth_mode: AuthMode::Strict,
        index_cache_dir: Some(tmp.path().join("idx-ro")),
        ..ServerConfig::default()
    };
    let mut ro_state = AppState::from_config(ro_cfg).await.expect("ro state");
    ro_state.auth = Arc::new(StaticHeaderAuthenticator);
    ro_state
        .stores
        .objects
        .register_project("ro-proj", ProjectFormat::Sha1)
        .await
        .expect("seed ro-proj");
    ro_state
        .stores
        .objects
        .put_blob(
            "ro-proj",
            &blob_oid,
            b"strict-data",
            compute_content_sha256(b"strict-data"),
        )
        .await
        .expect("seed ro blob");

    let ro_harness = TestServerHarness::spawn_with_state(ro_state)
        .await
        .expect("spawn ro harness");
    let mut ro_ws = WorkspacesClient::connect(ro_harness.data_endpoint())
        .await
        .expect("connect ro data");

    // ReadTree with worker-for-actor token succeeds.
    let mut rt_req = tonic::Request::new(ReadTreeRequest {
        project_id: "ro-proj".into(),
        tree_id: EMPTY_TREE_SHA1_HEX.into(),
    });
    rt_req.metadata_mut().insert(
        "authorization",
        MetadataValue::from_static("Bearer worker-ro-token"),
    );
    let rt_resp = ro_ws
        .read_tree(rt_req)
        .await
        .expect("worker-for-actor allowed on ReadTree")
        .into_inner();
    assert_eq!(rt_resp.tree_id, EMPTY_TREE_SHA1_HEX);

    // ReadBlob with worker-for-actor token succeeds.
    let mut rb_req = tonic::Request::new(ReadBlobRequest {
        project_id: "ro-proj".into(),
        object_id: blob_hex,
        offset: 0,
        length: 0,
    });
    rb_req.metadata_mut().insert(
        "authorization",
        MetadataValue::from_static("Bearer worker-ro-token"),
    );
    let mut rb_stream = ro_ws
        .read_blob(rb_req)
        .await
        .expect("worker-for-actor allowed on ReadBlob")
        .into_inner();
    let frame = rb_stream
        .next()
        .await
        .expect("stream frame")
        .expect("ok frame");
    assert_eq!(frame.chunk, b"strict-data");
    assert!(frame.eof);

    // OpenWorkspace (write RPC) with the same worker-for-actor token fails with PermissionDenied.
    let mut ow_req = tonic::Request::new(OpenWorkspaceRequest {
        project_id: "ro-proj".into(),
        repo_id: "ro-proj-worker-1".into(),
        name: "default".into(),
        base_commit_id: String::new(),
    });
    ow_req.metadata_mut().insert(
        "authorization",
        MetadataValue::from_static("Bearer worker-ro-token"),
    );
    assert_eq!(
        ro_ws.open_workspace(ow_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );
}
