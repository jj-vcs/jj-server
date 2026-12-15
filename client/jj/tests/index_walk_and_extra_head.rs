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

//! Integration tests verifying bounded ancestor index walks (`JJ_SERVER_INDEX_MAX_COMMITS`,
//! `JJ_SERVER_SHALLOW_BOUNDARIES`), verbatim `WriteCommit` parent OID preservation, and repeatable
//! `--extra-head` indexing for multi-parent `jj new <p1> <p2>` over real in-process gRPC
//! `BackendService` + `OpStoreService`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::env;
use std::fs;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use futures::stream::Stream;
use jj::backend::{JjServerBackend, INDEX_MAX_COMMITS_ENV, SHALLOW_BOUNDARIES_ENV};
use jj::config::{
    JjRepoConfig, ObjectHashFormat, EMPTY_TREE_SHA1_BYTES, OPERATION_ID_LENGTH,
    ROOT_OPERATION_ID_BYTES, ROOT_VIEW_ID_BYTES, VIEW_ID_LENGTH,
};
use jj::init_jj_workspace_with_vfs;
use jj_lib::backend::{Backend as _, CommitId};
use jj_lib::config::{ConfigLayer, ConfigSource, StackedConfig};
use jj_lib::object_id::ObjectId as _;
use jj_lib::ref_name::WorkspaceNameBuf;
use jj_lib::repo::Repo as _;
use jj_lib::settings::UserSettings;
use jjserver_proto::commit_store::backend::backend_service_server::{
    BackendService, BackendServiceServer,
};
use jjserver_proto::commit_store::backend::{
    Commit as ProtoCommit, ReadCommitRequest, ReadCommitResponse, ReadFileRequest,
    ReadFileResponse, ReadSymlinkRequest, ReadSymlinkResponse, ReadTreeRequest, ReadTreeResponse,
    RegisterRepositoryRequest, RegisterRepositoryResponse, Signature as ProtoSignature,
    Timestamp as ProtoTimestamp, WriteCommitRequest, WriteCommitResponse, WriteFileRequest,
    WriteFileResponse, WriteSymlinkRequest, WriteSymlinkResponse, WriteTreeRequest,
    WriteTreeResponse,
};
use jjserver_proto::commit_store::op_store::op_store_service_server::{
    OpStoreService, OpStoreServiceServer,
};
use jjserver_proto::commit_store::op_store::{
    GetOpHeadsRequest, GetOpHeadsResponse, Operation as ProtoOperation, ReadOperationRequest,
    ReadOperationResponse, ReadViewRequest, ReadViewResponse, UpdateOpHeadsRequest,
    UpdateOpHeadsResponse, View as ProtoView, WriteOperationRequest, WriteOperationResponse,
    WriteViewRequest, WriteViewResponse,
};
use sha1::{Digest as _, Sha1};
use tempfile::Builder;
use tokio::net::{TcpListener, TcpStream};
use tonic::{Request, Response, Status};

fn scratch_dir(prefix: &str) -> tempfile::TempDir {
    let manifest_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let candidate = env::temp_dir();
    let base = if candidate.is_absolute() && !candidate.starts_with(&manifest_dir) {
        candidate
    } else {
        std::path::PathBuf::from("/tmp")
    };
    fs::create_dir_all(&base).expect("create scratch dir");
    Builder::new()
        .prefix(prefix)
        .tempdir_in(base)
        .expect("create tempdir")
}

fn build_user_settings() -> UserSettings {
    let mut cfg = StackedConfig::with_defaults();
    let mut layer = ConfigLayer::empty(ConfigSource::User);
    layer.set_value("user.name", "Index Walk Test").unwrap();
    layer
        .set_value("user.email", "index-walk@jjserver.local")
        .unwrap();
    layer.set_value("operation.hostname", "index-walk").unwrap();
    layer.set_value("operation.username", "index-walk").unwrap();
    cfg.add_layer(layer);
    UserSettings::from_config(cfg).expect("valid user settings")
}

struct TcpIncoming {
    listener: TcpListener,
}

impl Stream for TcpIncoming {
    type Item = std::io::Result<TcpStream>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.listener.poll_accept(cx) {
            Poll::Ready(Ok((stream, _))) => Poll::Ready(Some(Ok(stream))),
            Poll::Ready(Err(err)) => Poll::Ready(Some(Err(err))),
            Poll::Pending => Poll::Pending,
        }
    }
}

#[derive(Default)]
struct InMemoryGrpcState {
    commits: HashMap<Vec<u8>, ProtoCommit>,
    read_commit_calls: Vec<Vec<u8>>,
    written_commit_parents: BTreeMap<Vec<u8>, Vec<Vec<u8>>>,
    ops: HashMap<Vec<u8>, ProtoOperation>,
    views: HashMap<Vec<u8>, ProtoView>,
    op_heads: HashMap<String, Vec<Vec<u8>>>,
}

#[derive(Clone, Default)]
struct InMemoryJjServer {
    state: Arc<Mutex<InMemoryGrpcState>>,
}

impl InMemoryJjServer {
    fn seed_commit(&self, label: &str, parents: Vec<Vec<u8>>) -> CommitId {
        let mut h = Sha1::new();
        h.update(b"seed-commit:");
        h.update(label.as_bytes());
        for p in &parents {
            h.update(p);
        }
        let cid = h.finalize().to_vec();
        let mut ch = Sha1::new();
        ch.update(b"seed-change:");
        ch.update(label.as_bytes());
        let change_id = ch.finalize()[..16].to_vec();
        let sig = ProtoSignature {
            name: "Seed".into(),
            email: "seed@jjserver.local".into(),
            timestamp: Some(ProtoTimestamp {
                millis_since_epoch: 1_700_000_000_000,
                tz_offset: 0,
            }),
        };
        let proto = ProtoCommit {
            commit_id: cid.clone(),
            change_id,
            parent_commit_ids: parents,
            root_tree_id: vec![EMPTY_TREE_SHA1_BYTES.to_vec()],
            description: format!("{label}\n"),
            author: Some(sig.clone()),
            committer: Some(sig),
            predecessors: Vec::new(),
            conflict_labels: Vec::new(),
            secure_sig: None,
        };
        self.state
            .lock()
            .unwrap()
            .commits
            .insert(cid.clone(), proto);
        CommitId::from_bytes(&cid)
    }

    fn clear_read_log(&self) {
        self.state.lock().unwrap().read_commit_calls.clear();
    }

    fn unique_read_commits(&self) -> HashSet<CommitId> {
        self.state
            .lock()
            .unwrap()
            .read_commit_calls
            .iter()
            .map(|b| CommitId::from_bytes(b))
            .collect()
    }

    async fn spawn(self) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind local tcp");
        let addr = listener.local_addr().unwrap();
        let incoming = TcpIncoming { listener };
        let backend_svc = BackendServiceServer::new(self.clone());
        let op_svc = OpStoreServiceServer::new(self);
        let handle = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(backend_svc)
                .add_service(op_svc)
                .serve_with_incoming(incoming)
                .await;
        });
        (format!("http://{addr}"), handle)
    }
}

#[tonic::async_trait]
impl BackendService for InMemoryJjServer {
    type ReadFileStream = Pin<Box<dyn Stream<Item = Result<ReadFileResponse, Status>> + Send>>;

    async fn register_repository(
        &self,
        request: Request<RegisterRepositoryRequest>,
    ) -> Result<Response<RegisterRepositoryResponse>, Status> {
        Ok(Response::new(RegisterRepositoryResponse {
            repo_id: request
                .into_inner()
                .name
                .unwrap_or_else(|| "default".into()),
        }))
    }

    async fn read_commit(
        &self,
        request: Request<ReadCommitRequest>,
    ) -> Result<Response<ReadCommitResponse>, Status> {
        let cid = request.into_inner().commit_id;
        let mut guard = self.state.lock().unwrap();
        guard.read_commit_calls.push(cid.clone());
        match guard.commits.get(&cid).cloned() {
            Some(commit) => Ok(Response::new(ReadCommitResponse {
                commit: Some(commit),
            })),
            None => Err(Status::not_found("commit not found")),
        }
    }

    async fn write_commit(
        &self,
        request: Request<WriteCommitRequest>,
    ) -> Result<Response<WriteCommitResponse>, Status> {
        let mut commit = request
            .into_inner()
            .commit
            .ok_or_else(|| Status::invalid_argument("missing commit"))?;
        let mut h = Sha1::new();
        h.update(b"written-commit:");
        h.update(&commit.change_id);
        for p in &commit.parent_commit_ids {
            h.update(p);
        }
        h.update(commit.description.as_bytes());
        let cid = h.finalize().to_vec();
        commit.commit_id = cid.clone();
        let mut guard = self.state.lock().unwrap();
        guard
            .written_commit_parents
            .insert(cid.clone(), commit.parent_commit_ids.clone());
        guard.commits.insert(cid.clone(), commit);
        Ok(Response::new(WriteCommitResponse { commit_id: cid }))
    }

    async fn read_tree(
        &self,
        request: Request<ReadTreeRequest>,
    ) -> Result<Response<ReadTreeResponse>, Status> {
        let tid = request.into_inner().tree_id;
        Ok(Response::new(ReadTreeResponse {
            tree_id: tid,
            entries: Vec::new(),
        }))
    }

    async fn write_tree(
        &self,
        _request: Request<WriteTreeRequest>,
    ) -> Result<Response<WriteTreeResponse>, Status> {
        Ok(Response::new(WriteTreeResponse {
            tree_id: EMPTY_TREE_SHA1_BYTES.to_vec(),
        }))
    }

    async fn read_file(
        &self,
        _request: Request<ReadFileRequest>,
    ) -> Result<Response<Self::ReadFileStream>, Status> {
        Ok(Response::new(Box::pin(futures::stream::empty())))
    }

    async fn write_file(
        &self,
        request: Request<WriteFileRequest>,
    ) -> Result<Response<WriteFileResponse>, Status> {
        let content = request.into_inner().content;
        let id = ObjectHashFormat::Sha1.git_blob_hash(&content);
        Ok(Response::new(WriteFileResponse { file_id: id }))
    }

    async fn read_symlink(
        &self,
        _request: Request<ReadSymlinkRequest>,
    ) -> Result<Response<ReadSymlinkResponse>, Status> {
        Err(Status::not_found("symlink not found"))
    }

    async fn write_symlink(
        &self,
        request: Request<WriteSymlinkRequest>,
    ) -> Result<Response<WriteSymlinkResponse>, Status> {
        let id = ObjectHashFormat::Sha1.git_symlink_hash(&request.into_inner().target);
        Ok(Response::new(WriteSymlinkResponse { symlink_id: id }))
    }
}

#[tonic::async_trait]
impl OpStoreService for InMemoryJjServer {
    async fn read_operation(
        &self,
        request: Request<ReadOperationRequest>,
    ) -> Result<Response<ReadOperationResponse>, Status> {
        let op_id = request.into_inner().operation_id;
        if op_id.as_slice() == ROOT_OPERATION_ID_BYTES {
            return Ok(Response::new(ReadOperationResponse {
                operation: Some(ProtoOperation {
                    view_id: ROOT_VIEW_ID_BYTES.to_vec(),
                    parents: Vec::new(),
                    metadata: None,
                    commit_predecessors: Vec::new(),
                    commit_predecessors_set: false,
                }),
            }));
        }
        let guard = self.state.lock().unwrap();
        match guard.ops.get(&op_id).cloned() {
            Some(op) => Ok(Response::new(ReadOperationResponse {
                operation: Some(op),
            })),
            None => Err(Status::not_found("operation not found")),
        }
    }

    async fn write_operation(
        &self,
        request: Request<WriteOperationRequest>,
    ) -> Result<Response<WriteOperationResponse>, Status> {
        let op = request
            .into_inner()
            .operation
            .ok_or_else(|| Status::invalid_argument("missing operation"))?;
        let mut guard = self.state.lock().unwrap();
        let seq = (guard.ops.len() + 1) as u64;
        let mut h = Sha1::new();
        h.update(b"op:");
        h.update(seq.to_le_bytes());
        h.update(&op.view_id);
        let op_id = h.finalize()[..OPERATION_ID_LENGTH].to_vec();
        guard.ops.insert(op_id.clone(), op);
        Ok(Response::new(WriteOperationResponse {
            operation_id: op_id,
        }))
    }

    async fn read_view(
        &self,
        request: Request<ReadViewRequest>,
    ) -> Result<Response<ReadViewResponse>, Status> {
        let view_id = request.into_inner().view_id;
        if view_id.as_slice() == ROOT_VIEW_ID_BYTES {
            return Ok(Response::new(ReadViewResponse {
                view_id: ROOT_VIEW_ID_BYTES.to_vec(),
                view: Some(ProtoView::default()),
            }));
        }
        let guard = self.state.lock().unwrap();
        match guard.views.get(&view_id).cloned() {
            Some(view) => Ok(Response::new(ReadViewResponse {
                view_id,
                view: Some(view),
            })),
            None => Err(Status::not_found("view not found")),
        }
    }

    async fn write_view(
        &self,
        request: Request<WriteViewRequest>,
    ) -> Result<Response<WriteViewResponse>, Status> {
        let view = request
            .into_inner()
            .view
            .ok_or_else(|| Status::invalid_argument("missing view"))?;
        let mut guard = self.state.lock().unwrap();
        let seq = (guard.views.len() + 1) as u64;
        let mut h = Sha1::new();
        h.update(b"view:");
        h.update(seq.to_le_bytes());
        let view_id = h.finalize()[..VIEW_ID_LENGTH].to_vec();
        guard.views.insert(view_id.clone(), view);
        Ok(Response::new(WriteViewResponse { view_id }))
    }

    async fn get_op_heads(
        &self,
        request: Request<GetOpHeadsRequest>,
    ) -> Result<Response<GetOpHeadsResponse>, Status> {
        let repo_id = request.into_inner().repo_id;
        let guard = self.state.lock().unwrap();
        let heads = guard
            .op_heads
            .get(&repo_id)
            .cloned()
            .unwrap_or_else(|| vec![ROOT_OPERATION_ID_BYTES.to_vec()]);
        Ok(Response::new(GetOpHeadsResponse { op_head_ids: heads }))
    }

    async fn update_op_heads(
        &self,
        request: Request<UpdateOpHeadsRequest>,
    ) -> Result<Response<UpdateOpHeadsResponse>, Status> {
        let req = request.into_inner();
        let mut guard = self.state.lock().unwrap();
        let entry = guard
            .op_heads
            .entry(req.repo_id)
            .or_insert_with(|| vec![ROOT_OPERATION_ID_BYTES.to_vec()]);
        entry.retain(|id| !req.old_op_head_ids.contains(id));
        if !entry.contains(&req.new_op_head_id) {
            entry.push(req.new_op_head_id);
        }
        Ok(Response::new(UpdateOpHeadsResponse {
            current_op_head_ids: entry.clone(),
        }))
    }
}

/// Runs all bounded index-walk and `--extra-head` scenarios sequentially in one test binary so
/// process-level `JJ_SERVER_INDEX_MAX_COMMITS` / `JJ_SERVER_SHALLOW_BOUNDARIES` env vars never race.
#[tokio::test]
async fn bounded_index_walk_shallow_boundaries_and_extra_head_multiparent_merge() {
    let tmp = scratch_dir("idx-walk-");
    let token_path = tmp.path().join("token");
    fs::write(&token_path, "test-bearer-token\n").unwrap();

    let server = InMemoryJjServer::default();
    let (endpoint, server_handle) = server.clone().spawn().await;
    let settings = build_user_settings();

    // Seed a 40-commit linear history: c[0] (oldest) -> ... -> c[39] (tip).
    let root_bytes = ObjectHashFormat::Sha1.root_commit_id_bytes();
    let mut chain = Vec::with_capacity(40);
    let mut prev = root_bytes.clone();
    for i in 0..40 {
        let cid = server.seed_commit(&format!("lin-{i}"), vec![prev]);
        prev = cid.as_bytes().to_vec();
        chain.push(cid);
    }
    let tip = chain[39].clone();

    // -------------------------------------------------------------------------
    // Scenario 1: `JJ_SERVER_INDEX_MAX_COMMITS=4` stops the walk cleanly without
    // reading all 40 ancestors, while `WriteCommit` preserves exact parent OIDs.
    // -------------------------------------------------------------------------
    unsafe {
        env::set_var(INDEX_MAX_COMMITS_ENV, "4");
        env::remove_var(SHALLOW_BOUNDARIES_ENV);
    }
    server.clear_read_log();

    let cfg1 = JjRepoConfig {
        endpoint: endpoint.clone(),
        project_id: "demo-linux".into(),
        repo_id: "repo-bounded".into(),
        object_format: ObjectHashFormat::Sha1,
        cache_socket: None,
        token_file: Some(token_path.to_string_lossy().into_owned()),
        ca_cert: None,
    };
    let ws1_dir = tmp.path().join("ws-bounded");
    let (_ws1, repo1) = init_jj_workspace_with_vfs(
        &settings,
        &ws1_dir,
        cfg1.clone(),
        WorkspaceNameBuf::from("default"),
        Some(&tip.hex()),
        true,
        None,
        &[],
    )
    .await
    .expect("init bounded workspace");

    let fetched1 = server.unique_read_commits();
    assert!(
        fetched1.len() <= 7,
        "JJ_SERVER_INDEX_MAX_COMMITS=4 must bound ancestor walk, fetched {} commits",
        fetched1.len()
    );
    assert!(
        !fetched1.contains(&chain[0]) && !fetched1.contains(&chain[20]),
        "deep ancestors must never be fetched when max_index_commits=4"
    );

    // Writing a new commit on top of `tip` must send exact verbatim parent `[tip]`.
    let mut tx = repo1.start_transaction();
    let tip_commit = repo1.store().get_commit_async(&tip).await.unwrap();
    let new_c = tx
        .repo_mut()
        .new_commit(vec![tip.clone()], tip_commit.tree())
        .set_description("child on bounded tip\n")
        .write()
        .await
        .unwrap();
    let _repo1 = tx.commit("write bounded child").await.unwrap();
    {
        let guard = server.state.lock().unwrap();
        assert_eq!(
            guard.written_commit_parents.get(new_c.id().as_bytes()),
            Some(&vec![tip.as_bytes().to_vec()]),
            "WriteCommit must preserve exact verbatim parent OID"
        );
        assert_eq!(
            guard.commits.get(tip.as_bytes()).unwrap().parent_commit_ids,
            vec![chain[38].as_bytes().to_vec()],
            "server cc_objects parent OIDs on tip must remain 100% untouched"
        );
    }

    // -------------------------------------------------------------------------
    // Scenario 2: `JJ_SERVER_SHALLOW_BOUNDARIES=<tip>` truncates immediately on
    // `tip` (even when `JJ_SERVER_INDEX_MAX_COMMITS=0` unbounded) -> 1 unique commit!
    // -------------------------------------------------------------------------
    unsafe {
        env::set_var(INDEX_MAX_COMMITS_ENV, "0");
        env::set_var(SHALLOW_BOUNDARIES_ENV, tip.hex());
    }
    server.clear_read_log();

    let cfg2 = JjRepoConfig {
        repo_id: "repo-shallow-tip".into(),
        ..cfg1.clone()
    };
    let ws2_dir = tmp.path().join("ws-shallow-tip");
    let (_ws2, repo2) = init_jj_workspace_with_vfs(
        &settings,
        &ws2_dir,
        cfg2.clone(),
        WorkspaceNameBuf::from("default"),
        Some(&tip.hex()),
        true,
        None,
        &[],
    )
    .await
    .expect("init shallow-tip workspace");

    let fetched2 = server.unique_read_commits();
    assert_eq!(
        fetched2.len(),
        1,
        "JJ_SERVER_SHALLOW_BOUNDARIES=<tip> must fetch ONLY tip (0 ancestor RPCs), got {}",
        fetched2.len()
    );
    assert!(fetched2.contains(&tip));

    // New child commit still carries exact parent `[tip]` verbatim.
    let wc2_id = repo2
        .view()
        .get_wc_commit_id(&WorkspaceNameBuf::from("default"))
        .unwrap()
        .clone();
    {
        let guard = server.state.lock().unwrap();
        assert_eq!(
            guard.written_commit_parents.get(wc2_id.as_bytes()),
            Some(&vec![tip.as_bytes().to_vec()])
        );
    }

    // -------------------------------------------------------------------------
    // Scenario 3: W3-style diamond DAG with `--extra-head <p2>` and
    // `JJ_SERVER_SHALLOW_BOUNDARIES=<merge_base>` -> 0 RPCs below `merge_base`,
    // `<p2>` immediately resolvable for multi-parent `jj new <p1> <p2>`, and
    // persisted `jjserver_index.json` survives reload without env vars!
    // -------------------------------------------------------------------------
    let merge_base = chain[25].clone();
    let p1_a = server.seed_commit("branch-p1-a", vec![merge_base.as_bytes().to_vec()]);
    let p1_tip = server.seed_commit("branch-p1-tip", vec![p1_a.as_bytes().to_vec()]);
    let p2_a = server.seed_commit("branch-p2-a", vec![merge_base.as_bytes().to_vec()]);
    let p2_tip = server.seed_commit("branch-p2-tip", vec![p2_a.as_bytes().to_vec()]);

    unsafe {
        env::set_var(INDEX_MAX_COMMITS_ENV, "128");
        env::set_var(SHALLOW_BOUNDARIES_ENV, merge_base.hex());
    }
    server.clear_read_log();

    let cfg3 = JjRepoConfig {
        repo_id: "repo-w3-extra-head".into(),
        ..cfg1.clone()
    };
    let ws3_dir = tmp.path().join("ws-w3");
    let (_ws3, repo3) = init_jj_workspace_with_vfs(
        &settings,
        &ws3_dir,
        cfg3.clone(),
        WorkspaceNameBuf::from("default"),
        Some(&p1_tip.hex()),
        true,
        None,
        &[p2_tip.hex()],
    )
    .await
    .expect("init W3 workspace with --extra-head");

    // 1. Zero RPCs past `merge_base` (`chain[0..25]` untouched).
    let fetched3 = server.unique_read_commits();
    assert!(fetched3.contains(&p1_tip));
    assert!(fetched3.contains(&p2_tip));
    assert!(fetched3.contains(&merge_base));
    for old in &chain[..25] {
        assert!(
            !fetched3.contains(old),
            "ancestor {} below shallow boundary {} must never be fetched",
            old.hex(),
            merge_base.hex()
        );
    }

    // 2. Both `p1_tip` (via wc parent) and `p2_tip` (via --extra-head) are indexed & in view heads,
    //    while working copy `@` is checked out onto `p1_tip` only (not `p2_tip`).
    assert!(
        repo3.view().heads().contains(&p2_tip),
        "--extra-head must be in repo view heads"
    );
    assert!(repo3.index().has_id(&p1_tip).unwrap());
    assert!(repo3.index().has_id(&p2_tip).unwrap());
    let wc3_id = repo3
        .view()
        .get_wc_commit_id(&WorkspaceNameBuf::from("default"))
        .unwrap();
    let wc3 = repo3.store().get_commit_async(wc3_id).await.unwrap();
    assert_eq!(wc3.parent_ids(), std::slice::from_ref(&p1_tip));

    // 3. Multi-parent `jj new <p1_tip> <p2_tip>` resolves both commits, finds exact `merge_base`,
    //    and writes exact verbatim `[p1_tip, p2_tip]` parent OIDs to `WriteCommit`!
    let p1_commit = repo3.store().get_commit_async(&p1_tip).await.unwrap();
    let mut tx = repo3.start_transaction();
    let merge_commit = tx
        .repo_mut()
        .new_commit(vec![p1_tip.clone(), p2_tip.clone()], p1_commit.tree())
        .set_description("multi-parent W3 merge\n")
        .write()
        .await
        .unwrap();
    let _repo3 = tx.commit("multi-parent merge").await.unwrap();
    {
        let guard = server.state.lock().unwrap();
        assert_eq!(
            guard
                .written_commit_parents
                .get(merge_commit.id().as_bytes()),
            Some(&vec![
                p1_tip.as_bytes().to_vec(),
                p2_tip.as_bytes().to_vec()
            ]),
            "multi-parent merge WriteCommit must preserve both exact parent OIDs"
        );
    }

    // 4. Reload `JjServerBackend::load` AFTER clearing env vars -> persisted `jjserver_index.json`
    //    still enforces `merge_base` shallow boundary!
    unsafe {
        env::remove_var(INDEX_MAX_COMMITS_ENV);
        env::remove_var(SHALLOW_BOUNDARIES_ENV);
    }
    server.clear_read_log();
    let reloaded_backend =
        JjServerBackend::load(&settings, &ws3_dir.join(".jj/repo/store")).expect("reload backend");
    assert_eq!(reloaded_backend.max_index_commits(), 128);
    let mb_read = reloaded_backend.read_commit(&merge_base).await.unwrap();
    assert_eq!(
        mb_read.parents,
        vec![CommitId::from_bytes(&root_bytes)],
        "persisted shallow boundary must remain active after env vars are cleared"
    );
    assert!(
        !server.unique_read_commits().contains(&chain[24]),
        "reloaded backend must not fetch parent below persisted shallow boundary"
    );

    server_handle.abort();
}
