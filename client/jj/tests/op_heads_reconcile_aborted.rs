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

//! End-to-end gRPC integration tests verifying that `JjServerOpHeadsStore` retries `Code::Aborted`
//! (server CAS contention) with jittered backoff and falls back cleanly to lock-free local
//! `jj-lib` merge + additive `UpdateOpHeads` without failing concurrent writers or losing ops.

use std::collections::{HashMap, HashSet};
use std::env;
use std::fs;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use futures::stream::Stream;
use jj::backend::JjServerBackend;
use jj::config::{
    JjRepoConfig, ObjectHashFormat, EMPTY_TREE_SHA1_BYTES, OPERATION_ID_LENGTH,
    ROOT_OPERATION_ID_BYTES, ROOT_VIEW_ID_BYTES, VIEW_ID_LENGTH,
};
use jj::init_jj_workspace;
use jj::op_heads_store::{JjServerOpHeadsStore, ReconcileAttempt, RECONCILE_ABORTED_MAX_RETRIES};
use jj_lib::backend::{Backend as _, CommitId, FileId, TreeId};
use jj_lib::config::{ConfigLayer, ConfigSource, StackedConfig};
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_heads_store::OpHeadsStore as _;
use jj_lib::op_store::OperationId;
use jj_lib::ref_name::WorkspaceNameBuf;
use jj_lib::repo::Repo as _;
use jj_lib::repo_path::RepoPath;
use jj_lib::settings::UserSettings;
use jjserver_proto::commit_store::backend::backend_service_server::{
    BackendService, BackendServiceServer,
};
use jjserver_proto::commit_store::backend::{
    tree_value, Commit as ProtoCommit, File as ProtoFile, ReadCommitRequest, ReadCommitResponse,
    ReadFileRequest, ReadFileResponse, ReadSymlinkRequest, ReadSymlinkResponse, ReadTreeRequest,
    ReadTreeResponse, RegisterRepositoryRequest, RegisterRepositoryResponse,
    Signature as ProtoSignature, Timestamp as ProtoTimestamp, TreeEntry as ProtoTreeEntry,
    TreeValue as ProtoTreeValue, WriteCommitRequest, WriteCommitResponse, WriteFileRequest,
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
use jjserver_proto::jjserver::v1::store_ext_server::{StoreExt, StoreExtServer};
use jjserver_proto::jjserver::v1::{
    AbortChunkedFileWriteRequest, AbortChunkedFileWriteResponse, BatchWriteRequest,
    BatchWriteResponse, EnsureRepositoryRequest, EnsureRepositoryResponse,
    FinalizeChunkedFileWriteRequest, FinalizeChunkedFileWriteResponse,
    InitiateChunkedFileWriteRequest, InitiateChunkedFileWriteResponse, ObjectFormat,
    ReconcileOpHeadsRequest, ReconcileOpHeadsResponse, ResolveCommitPrefixRequest,
    ResolveCommitPrefixResponse, ResolveOperationPrefixRequest, ResolveOperationPrefixResponse,
    WriteFileChunkRequest, WriteFileChunkResponse,
};
use sha1::{Digest as _, Sha1};
use tempfile::Builder;
use tokio::io::AsyncReadExt as _;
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
    layer
        .set_value("user.name", "OpHeads Contention Test")
        .unwrap();
    layer
        .set_value("user.email", "opheads@jjserver.local")
        .unwrap();
    layer
        .set_value("operation.hostname", "opheads-test")
        .unwrap();
    layer
        .set_value("operation.username", "opheads-test")
        .unwrap();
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

#[derive(Clone, Default)]
enum ReconcileMode {
    #[default]
    AlwaysAborted,
    AbortedThenSucceed {
        remaining_aborts: u32,
        op_head_id: Vec<u8>,
    },
}

#[derive(Default)]
struct ContendedServerState {
    commits: HashMap<Vec<u8>, ProtoCommit>,
    ops: HashMap<Vec<u8>, ProtoOperation>,
    views: HashMap<Vec<u8>, ProtoView>,
    op_heads: HashMap<String, Vec<Vec<u8>>>,
    reconcile_mode: ReconcileMode,
    reconcile_calls: u32,
    update_op_heads_calls: u32,
    remaining_update_aborts: u32,
    /// Optional concurrent op head injected right before the next `UpdateOpHeads` removes >1
    /// old heads, simulating another writer publishing concurrently during local reconciliation.
    inject_concurrent_op_on_merge: Option<(String, Vec<u8>)>,
}

#[derive(Clone, Default)]
struct ContendedJjServer {
    state: Arc<Mutex<ContendedServerState>>,
}

impl ContendedJjServer {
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

    async fn spawn(self) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind local tcp");
        let addr = listener.local_addr().unwrap();
        let incoming = TcpIncoming { listener };
        let backend_svc = BackendServiceServer::new(self.clone());
        let op_svc = OpStoreServiceServer::new(self.clone());
        let store_ext_svc = StoreExtServer::new(self);
        let handle = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(backend_svc)
                .add_service(op_svc)
                .add_service(store_ext_svc)
                .serve_with_incoming(incoming)
                .await;
        });
        (format!("http://{addr}"), handle)
    }
}

#[tonic::async_trait]
impl BackendService for ContendedJjServer {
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
        let guard = self.state.lock().unwrap();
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
        guard.commits.insert(cid.clone(), commit);
        Ok(Response::new(WriteCommitResponse { commit_id: cid }))
    }

    async fn read_tree(
        &self,
        request: Request<ReadTreeRequest>,
    ) -> Result<Response<ReadTreeResponse>, Status> {
        let tid = request.into_inner().tree_id;
        let entries = if tid == vec![0x99; 20] {
            vec![ProtoTreeEntry {
                name: "Kbuild".into(),
                value: Some(ProtoTreeValue {
                    value: Some(tree_value::Value::File(ProtoFile {
                        id: ObjectHashFormat::Sha1.git_blob_hash(b"Kbuild\n"),
                        executable: false,
                        copy_id: Vec::new(),
                    })),
                }),
            }]
        } else {
            Vec::new()
        };
        Ok(Response::new(ReadTreeResponse {
            tree_id: tid,
            entries,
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
        let payload = b"Kbuild recovered over HTTP/2 retry\n".to_vec();
        let stream = futures::stream::once(async move { Ok(ReadFileResponse { chunk: payload }) });
        Ok(Response::new(Box::pin(stream)))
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
impl OpStoreService for ContendedJjServer {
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
        guard.update_op_heads_calls += 1;
        if guard.remaining_update_aborts > 0 {
            guard.remaining_update_aborts -= 1;
            return Err(Status::aborted("transient PG 40001 serialization conflict"));
        }

        // Simulate a concurrent writer publishing a new op head while a local reconciliation
        // merge is in flight. Additive set-delta must retain the concurrent head!
        if req.old_op_head_ids.len() > 1 {
            if let Some((target_repo, concurrent_op)) = guard.inject_concurrent_op_on_merge.take() {
                if target_repo == req.repo_id {
                    let heads = guard.op_heads.entry(req.repo_id.clone()).or_default();
                    if !heads.contains(&concurrent_op) {
                        heads.push(concurrent_op);
                    }
                }
            }
        }

        let old_set: HashSet<Vec<u8>> = req.old_op_head_ids.into_iter().collect();
        let entry = guard.op_heads.entry(req.repo_id).or_default();
        entry.retain(|id| !old_set.contains(id));
        if !entry.contains(&req.new_op_head_id) {
            entry.push(req.new_op_head_id);
        }
        Ok(Response::new(UpdateOpHeadsResponse {
            current_op_head_ids: entry.clone(),
        }))
    }
}

#[tonic::async_trait]
impl StoreExt for ContendedJjServer {
    async fn ensure_repository(
        &self,
        request: Request<EnsureRepositoryRequest>,
    ) -> Result<Response<EnsureRepositoryResponse>, Status> {
        let req = request.into_inner();
        Ok(Response::new(EnsureRepositoryResponse {
            project_id: req.project_id,
            repo_id: req.repo_id,
            object_format: ObjectFormat::Sha1 as i32,
            created: false,
        }))
    }

    async fn reconcile_op_heads(
        &self,
        _request: Request<ReconcileOpHeadsRequest>,
    ) -> Result<Response<ReconcileOpHeadsResponse>, Status> {
        let mut guard = self.state.lock().unwrap();
        guard.reconcile_calls += 1;
        match &mut guard.reconcile_mode {
            ReconcileMode::AlwaysAborted => Err(Status::aborted(
                "reconcile_op_heads lost CAS race after 3 attempts on shared repo",
            )),
            ReconcileMode::AbortedThenSucceed {
                remaining_aborts,
                op_head_id,
            } => {
                if *remaining_aborts > 0 {
                    *remaining_aborts -= 1;
                    Err(Status::aborted("reconcile_op_heads lost CAS race; retry"))
                } else {
                    Ok(Response::new(ReconcileOpHeadsResponse {
                        op_head_id: op_head_id.clone(),
                        reconciled: true,
                        merged_head_count: 32,
                    }))
                }
            }
        }
    }

    async fn batch_write(
        &self,
        _request: Request<BatchWriteRequest>,
    ) -> Result<Response<BatchWriteResponse>, Status> {
        Err(Status::unimplemented("unused in test"))
    }

    async fn resolve_commit_prefix(
        &self,
        _request: Request<ResolveCommitPrefixRequest>,
    ) -> Result<Response<ResolveCommitPrefixResponse>, Status> {
        Err(Status::unimplemented("unused in test"))
    }

    async fn resolve_operation_prefix(
        &self,
        _request: Request<ResolveOperationPrefixRequest>,
    ) -> Result<Response<ResolveOperationPrefixResponse>, Status> {
        Err(Status::unimplemented("unused in test"))
    }

    async fn initiate_chunked_file_write(
        &self,
        _request: Request<InitiateChunkedFileWriteRequest>,
    ) -> Result<Response<InitiateChunkedFileWriteResponse>, Status> {
        Err(Status::unimplemented("unused in test"))
    }

    async fn write_file_chunk(
        &self,
        _request: Request<WriteFileChunkRequest>,
    ) -> Result<Response<WriteFileChunkResponse>, Status> {
        Err(Status::unimplemented("unused in test"))
    }

    async fn finalize_chunked_file_write(
        &self,
        _request: Request<FinalizeChunkedFileWriteRequest>,
    ) -> Result<Response<FinalizeChunkedFileWriteResponse>, Status> {
        Err(Status::unimplemented("unused in test"))
    }

    async fn abort_chunked_file_write(
        &self,
        _request: Request<AbortChunkedFileWriteRequest>,
    ) -> Result<Response<AbortChunkedFileWriteResponse>, Status> {
        Err(Status::unimplemented("unused in test"))
    }
}

#[tokio::test]
async fn reconcile_aborted_retries_then_falls_back_to_local_without_losing_ops() {
    let server = ContendedJjServer::default();
    let root_bytes = ObjectHashFormat::Sha1.root_commit_id_bytes();
    let base_id = server.seed_commit("base", vec![root_bytes]);
    let (endpoint, _handle) = server.clone().spawn().await;
    let settings = build_user_settings();
    let tmp = scratch_dir("op-heads-aborted-");

    let token_path = tmp.path().join("token");
    fs::write(&token_path, "test-bearer-token\n").expect("write test token");

    let repo_id = "w2-shared-32-writers";
    let cfg = JjRepoConfig {
        endpoint: endpoint.clone(),
        project_id: "default".into(),
        repo_id: repo_id.into(),
        object_format: ObjectHashFormat::Sha1,
        ca_cert: None,
        token_file: Some(token_path.to_string_lossy().into_owned()),
        cache_socket: None,
    };

    // Initialize writer 1 (single-head repo -> no reconcile needed yet).
    let (_ws1, repo1) = init_jj_workspace(
        &settings,
        &tmp.path().join("ws1"),
        cfg.clone(),
        WorkspaceNameBuf::from("writer-1"),
        Some(&base_id.hex()),
        false,
    )
    .await
    .expect("init writer-1");

    // Create two divergent operations from repo1's base operation, simulating concurrent `jj`
    // writers publishing simultaneously to the shared repo via lock-free additive UpdateOpHeads.
    let mut tx_a = repo1.start_transaction();
    let commit_a = tx_a
        .repo_mut()
        .new_commit(vec![base_id.clone()], repo1.store().empty_merged_tree())
        .set_description("concurrent branch A\n")
        .write()
        .await
        .expect("write commit_a");
    let repo_a = tx_a.commit("writer A commit").await.expect("commit tx_a");
    let op_a = repo_a.op_id().clone();

    let mut tx_b = repo1.start_transaction();
    let commit_b = tx_b
        .repo_mut()
        .new_commit(vec![base_id.clone()], repo1.store().empty_merged_tree())
        .set_description("concurrent branch B\n")
        .write()
        .await
        .expect("write commit_b");
    let repo_b = tx_b.commit("writer B commit").await.expect("commit tx_b");
    let op_b = repo_b.op_id().clone();

    // Also prepare a third concurrent writer op_c that arrives mid-reconciliation.
    let mut tx_c = repo1.start_transaction();
    let commit_c = tx_c
        .repo_mut()
        .new_commit(vec![base_id.clone()], repo1.store().empty_merged_tree())
        .set_description("concurrent branch C\n")
        .write()
        .await
        .expect("write commit_c");
    let repo_c = tx_c.commit("writer C commit").await.expect("commit tx_c");
    let op_c = repo_c.op_id().clone();

    // Set shared repo op_heads to the divergent pair [op_a, op_b], configure server
    // ReconcileOpHeads to always return Code::Aborted (CAS contention), and arm mid-merge
    // injection of op_c to prove lock-free additive UpdateOpHeads never drops concurrent ops.
    {
        let mut st = server.state.lock().unwrap();
        st.op_heads.insert(
            repo_id.to_string(),
            vec![op_a.as_bytes().to_vec(), op_b.as_bytes().to_vec()],
        );
        st.reconcile_mode = ReconcileMode::AlwaysAborted;
        st.reconcile_calls = 0;
        st.inject_concurrent_op_on_merge = Some((repo_id.to_string(), op_c.as_bytes().to_vec()));
    }

    // Writer 3 opens/loads the repo at head under persistent ReconcileOpHeads ABORTED contention.
    let loaded = repo1.loader().load_at_head().await.expect(
        "load_at_head must succeed via local fallback when ReconcileOpHeads returns ABORTED",
    );

    let reconcile_calls = server.state.lock().unwrap().reconcile_calls;
    assert_eq!(
        reconcile_calls,
        1 + RECONCILE_ABORTED_MAX_RETRIES,
        "ReconcileOpHeads must retry RECONCILE_ABORTED_MAX_RETRIES times before local fallback"
    );

    // Local jj-lib merge preserved both concurrent commits A and B without error.
    assert!(
        loaded.view().heads().contains(commit_a.id()),
        "commit_a preserved in merged view"
    );
    assert!(
        loaded.view().heads().contains(commit_b.id()),
        "commit_b preserved in merged view"
    );

    // Additive UpdateOpHeads removed [op_a, op_b], inserted merged_op, and retained op_c!
    let live_heads: HashSet<Vec<u8>> = server
        .state
        .lock()
        .unwrap()
        .op_heads
        .get(repo_id)
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .collect();
    assert!(
        !live_heads.contains(op_a.as_bytes()),
        "op_a superseded by merged op"
    );
    assert!(
        !live_heads.contains(op_b.as_bytes()),
        "op_b superseded by merged op"
    );
    assert!(
        live_heads.contains(loaded.op_id().as_bytes()),
        "merged op head persisted"
    );
    assert!(
        live_heads.contains(op_c.as_bytes()),
        "concurrent writer op_c must never be dropped by additive UpdateOpHeads"
    );

    // A follow-up load_at_head merges the remaining [merged_op, op_c] and preserves all 3 commits!
    let loaded_all = repo1
        .loader()
        .load_at_head()
        .await
        .expect("second load_at_head merges op_c");
    assert!(loaded_all.view().heads().contains(commit_a.id()));
    assert!(loaded_all.view().heads().contains(commit_b.id()));
    assert!(loaded_all.view().heads().contains(commit_c.id()));

    // Scenario B: transient ABORTED on ReconcileOpHeads succeeds on 3rd attempt via retry.
    let converged_op = vec![0x99; OPERATION_ID_LENGTH];
    {
        let mut st = server.state.lock().unwrap();
        st.reconcile_calls = 0;
        st.reconcile_mode = ReconcileMode::AbortedThenSucceed {
            remaining_aborts: 2,
            op_head_id: converged_op.clone(),
        };
    }
    let op_heads_store =
        JjServerOpHeadsStore::from_config(&cfg).expect("build JjServerOpHeadsStore");
    let attempt = op_heads_store
        .try_server_reconcile()
        .await
        .expect("transient ABORTED must succeed on retry");
    assert_eq!(server.state.lock().unwrap().reconcile_calls, 3);
    assert_eq!(
        attempt,
        ReconcileAttempt::ServerReconciled {
            op_head_id: OperationId::from_bytes(&converged_op),
            reconciled: true,
            merged_head_count: 32,
        }
    );

    // Scenario C: transient ABORTED on additive UpdateOpHeads retries and succeeds cleanly.
    let new_op = OperationId::from_bytes(&[0x55; OPERATION_ID_LENGTH]);
    {
        let mut st = server.state.lock().unwrap();
        st.update_op_heads_calls = 0;
        st.remaining_update_aborts = 2;
    }
    op_heads_store
        .update_op_heads(&[], &new_op)
        .await
        .expect("idempotent additive UpdateOpHeads must retry transient ABORTED");
    assert_eq!(server.state.lock().unwrap().update_op_heads_calls, 3);
    assert!(
        server
            .state
            .lock()
            .unwrap()
            .op_heads
            .get(repo_id)
            .is_some_and(|h| h.contains(&new_op.as_bytes().to_vec())),
        "retried UpdateOpHeads persisted new_op"
    );
}

#[tokio::test]
async fn read_file_recovers_from_real_tonic_broken_pipe_transport_error() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let server = ContendedJjServer::default();
    let (backend_endpoint, _backend_handle) = server.spawn().await;
    let backend_addr = backend_endpoint
        .strip_prefix("http://")
        .unwrap()
        .to_string();

    // Fronting TCP proxy drops the first HTTP/2 connection right after the client writes its
    // preface, forcing tonic to surface a genuine `Code::Unknown("transport error")` (broken pipe
    // / unexpected EOF), then transparently proxies the reconnect to the live tonic server.
    let proxy_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().unwrap();
    let dropped_conns = Arc::new(AtomicUsize::new(0));
    let dropped_clone = dropped_conns.clone();
    let _proxy_handle = tokio::spawn(async move {
        loop {
            let Ok((mut client, _)) = proxy_listener.accept().await else {
                break;
            };
            let prev = dropped_clone.fetch_add(1, Ordering::SeqCst);
            if prev == 0 {
                let mut buf = [0u8; 64];
                let _ = client.read(&mut buf).await;
                drop(client);
                continue;
            }
            let target = backend_addr.clone();
            tokio::spawn(async move {
                if let Ok(mut upstream) = TcpStream::connect(&target).await {
                    let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
                }
            });
        }
    });

    let tmp = scratch_dir("transport-retry-");
    let token_path = tmp.path().join("token");
    fs::write(&token_path, "test-bearer-token\n").expect("write test token");
    let cfg = JjRepoConfig {
        endpoint: format!("http://{proxy_addr}"),
        project_id: "default".into(),
        repo_id: "transport-retry-repo".into(),
        object_format: ObjectHashFormat::Sha1,
        ca_cert: None,
        token_file: Some(token_path.to_string_lossy().into_owned()),
        cache_socket: None,
    };
    let backend = JjServerBackend::from_config(&cfg).expect("build backend");
    let file_id = FileId::from_bytes(&ObjectHashFormat::Sha1.git_blob_hash(b"Kbuild"));
    let mut reader = backend
        .read_file(RepoPath::from_internal_string("Kbuild").unwrap(), &file_id)
        .await
        .expect("read_file must recover from transient tonic transport drop");
    let mut got = Vec::new();
    futures::AsyncReadExt::read_to_end(&mut reader, &mut got)
        .await
        .expect("read bytes");
    assert_eq!(got, b"Kbuild recovered over HTTP/2 retry\n");
    assert!(
        dropped_conns.load(Ordering::SeqCst) >= 2,
        "expected dropped initial connection followed by successful reconnect"
    );
}

#[tokio::test]
async fn concurrent_read_tree_evicts_broken_cached_channel_and_reconnects_on_new_tcp_conn() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::io::AsyncWriteExt as _;

    let server = ContendedJjServer::default();
    let (backend_endpoint, _backend_handle) = server.spawn().await;
    let backend_addr = backend_endpoint
        .strip_prefix("http://")
        .unwrap()
        .to_string();

    // Fronting TCP proxy lets connection #1 warm up normally (caching the HTTP/2 channel at
    // generation 0). Once `arm_break` is set, the very next client->server HTTP/2 frame on
    // connection #1 abruptly tears down the socket mid-request, reproducing gVisor's broken-pipe
    // failure deterministically across 16 concurrent `ReadTree` calls. Subsequent connections
    // proxy transparently to the live tonic server.
    let proxy_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().unwrap();
    let conn_count = Arc::new(AtomicUsize::new(0));
    let conn_count_bg = conn_count.clone();
    let arm_break = Arc::new(AtomicBool::new(false));
    let arm_break_bg = arm_break.clone();
    let _proxy_handle = tokio::spawn(async move {
        loop {
            let Ok((mut client, _)) = proxy_listener.accept().await else {
                break;
            };
            let idx = conn_count_bg.fetch_add(1, Ordering::SeqCst);
            let target = backend_addr.clone();
            let armed = arm_break_bg.clone();
            tokio::spawn(async move {
                let Ok(mut upstream) = TcpStream::connect(&target).await else {
                    return;
                };
                if idx == 0 {
                    let (mut cr, mut cw) = client.split();
                    let (mut ur, mut uw) = upstream.split();
                    let c_to_u = async {
                        let mut buf = [0u8; 4096];
                        loop {
                            let n = cr.read(&mut buf).await.unwrap_or(0);
                            if n == 0 || armed.load(Ordering::SeqCst) {
                                break;
                            }
                            if uw.write_all(&buf[..n]).await.is_err() {
                                break;
                            }
                        }
                    };
                    let u_to_c = async {
                        let _ = tokio::io::copy(&mut ur, &mut cw).await;
                    };
                    tokio::select! {
                        _ = c_to_u => {}
                        _ = u_to_c => {}
                    }
                    drop(client);
                    drop(upstream);
                } else {
                    let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
                }
            });
        }
    });

    let tmp = scratch_dir("concurrent-read-tree-");
    let token_path = tmp.path().join("token");
    fs::write(&token_path, "test-bearer-token\n").expect("write test token");
    let cfg = JjRepoConfig {
        endpoint: format!("http://{proxy_addr}"),
        project_id: "default".into(),
        repo_id: "w2-arity-32-concurrent-tree".into(),
        object_format: ObjectHashFormat::Sha1,
        ca_cert: None,
        token_file: Some(token_path.to_string_lossy().into_owned()),
        cache_socket: None,
    };
    let backend = Arc::new(JjServerBackend::from_config(&cfg).expect("build backend"));
    let tree_id = TreeId::from_bytes(&[0x99; 20]);
    let root_path = RepoPath::root();

    // 1. Warm up and verify the cached HTTP/2 channel works on connection #1 (gen 0).
    let warm = backend
        .read_tree(root_path, &tree_id)
        .await
        .expect("warm read_tree");
    assert_eq!(warm.entries().count(), 1);
    assert_eq!(conn_count.load(Ordering::SeqCst), 1);
    let gen_before = backend.rpc_channel_generation();

    // 2. Arm the mid-flight break on connection #1 and fire 16 concurrent `ReadTree` calls.
    arm_break.store(true, Ordering::SeqCst);

    let mut handles = Vec::with_capacity(16);
    for _ in 0..16 {
        let b = backend.clone();
        let tid = tree_id.clone();
        handles.push(tokio::spawn(async move {
            b.read_tree(RepoPath::root(), &tid).await
        }));
    }
    for h in handles {
        let tree = h
            .await
            .expect("join read_tree task")
            .expect("read_tree must recover on fresh channel");
        assert_eq!(tree.entries().count(), 1);
    }

    assert!(
        conn_count.load(Ordering::SeqCst) >= 2,
        "expected broken cached channel to dial a fresh TCP connection (conns={})",
        conn_count.load(Ordering::SeqCst)
    );
    assert!(
        backend.rpc_channel_generation() > gen_before,
        "expected single-flight channel generation bump on broken pipe (before={gen_before}, after={})",
        backend.rpc_channel_generation()
    );
}
