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
use std::os::unix::fs::PermissionsExt;
use std::sync::{Arc, Mutex};

use flate2::write::GzEncoder;
use flate2::Compression;
use jj_server_operator_seed::cli::run_cli;
use jj_server_operator_seed::ImportResult;
use jjserver_proto::jjserver::v1::{
    admin_server::{Admin, AdminServer},
    workspaces_server::{Workspaces, WorkspacesServer},
    CheckoutRequest, CheckoutResponse, CloseWorkspaceRequest, CloseWorkspaceResponse,
    DeleteRepositoryRequest, DeleteRepositoryResponse, GetStatsRequest, GetStatsResponse,
    MirrorTreeRequest, MirrorTreeResponse, OpenWorkspaceRequest, OpenWorkspaceResponse,
    QueryRequest, QueryResponse, ReadBlobRequest, ReadBlobResponse, ReadTreeRequest,
    ReadTreeResponse, RegisterProjectRequest, RegisterProjectResponse, RunActionsRequest,
    RunActionsResponse, WriteChangesRequest, WriteChangesResponse,
};
use tar::{Builder, EntryType, Header};
use tokio::net::TcpListener;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{Request, Response, Status};

fn create_seed_tar_gz_file(path: &std::path::Path) {
    let mut gz = GzEncoder::new(Vec::new(), Compression::default());
    {
        let mut tw = Builder::new(&mut gz);
        for (name, body) in [
            ("./.bazelversion", "9.3.3\n"),
            ("./MODULE.bazel", "module(name = \"demo_workload\")\n"),
            ("./tools/shop.bzl", "def shop_module(name):\n    pass\n"),
        ] {
            let mut hdr = Header::new_gnu();
            hdr.set_entry_type(EntryType::Regular);
            hdr.set_mode(0o644);
            hdr.set_size(body.len() as u64);
            tw.append_data(&mut hdr, name, body.as_bytes()).unwrap();
        }
        tw.finish().unwrap();
    }
    let bytes = gz.finish().unwrap();
    fs::write(path, bytes).unwrap();
}

#[derive(Default)]
struct FakeServerState {
    seen_auth_headers: Vec<String>,
    deleted_repos: Vec<String>,
    applied_seq: i64,
}

#[derive(Clone, Default)]
struct FakeSeedServer {
    state: Arc<Mutex<FakeServerState>>,
}

impl FakeSeedServer {
    fn record_auth<T>(&self, req: &Request<T>) {
        if let Some(val) = req.metadata().get("authorization") {
            if let Ok(s) = val.to_str() {
                self.state
                    .lock()
                    .unwrap()
                    .seen_auth_headers
                    .push(s.to_string());
            }
        }
    }
}

#[tonic::async_trait]
impl Workspaces for FakeSeedServer {
    type ReadBlobStream = ReceiverStream<Result<ReadBlobResponse, Status>>;

    async fn open_workspace(
        &self,
        req: Request<OpenWorkspaceRequest>,
    ) -> Result<Response<OpenWorkspaceResponse>, Status> {
        self.record_auth(&req);
        let inner = req.into_inner();
        Ok(Response::new(OpenWorkspaceResponse {
            workspace_id: format!("{}/{}", inner.repo_id, inner.name),
            ..Default::default()
        }))
    }

    async fn write_changes(
        &self,
        req: Request<WriteChangesRequest>,
    ) -> Result<Response<WriteChangesResponse>, Status> {
        self.record_auth(&req);
        let inner = req.into_inner();
        let mut st = self.state.lock().unwrap();
        if let Some(last) = inner.changes.last() {
            st.applied_seq = last.seq;
        }
        Ok(Response::new(WriteChangesResponse {
            applied_seq: st.applied_seq,
            pending_bytes: 0,
        }))
    }

    async fn run_actions(
        &self,
        req: Request<RunActionsRequest>,
    ) -> Result<Response<RunActionsResponse>, Status> {
        self.record_auth(&req);
        Ok(Response::new(RunActionsResponse {
            created_commit_id: "0123456789abcdef0123456789abcdef01234567".to_string(),
            operation_id: "op-abc".to_string(),
            ..Default::default()
        }))
    }

    async fn query(&self, _req: Request<QueryRequest>) -> Result<Response<QueryResponse>, Status> {
        Ok(Response::new(QueryResponse::default()))
    }

    async fn checkout(
        &self,
        _req: Request<CheckoutRequest>,
    ) -> Result<Response<CheckoutResponse>, Status> {
        Ok(Response::new(CheckoutResponse::default()))
    }

    async fn close_workspace(
        &self,
        _req: Request<CloseWorkspaceRequest>,
    ) -> Result<Response<CloseWorkspaceResponse>, Status> {
        Ok(Response::new(CloseWorkspaceResponse { closed: true }))
    }

    async fn read_tree(
        &self,
        _req: Request<ReadTreeRequest>,
    ) -> Result<Response<ReadTreeResponse>, Status> {
        Ok(Response::new(ReadTreeResponse::default()))
    }

    async fn read_blob(
        &self,
        _req: Request<ReadBlobRequest>,
    ) -> Result<Response<Self::ReadBlobStream>, Status> {
        let (_tx, rx) = tokio::sync::mpsc::channel(1);
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

#[tonic::async_trait]
impl Admin for FakeSeedServer {
    async fn register_project(
        &self,
        _req: Request<RegisterProjectRequest>,
    ) -> Result<Response<RegisterProjectResponse>, Status> {
        Ok(Response::new(RegisterProjectResponse::default()))
    }

    async fn delete_repository(
        &self,
        req: Request<DeleteRepositoryRequest>,
    ) -> Result<Response<DeleteRepositoryResponse>, Status> {
        self.record_auth(&req);
        let repo_id = req.into_inner().repo_id;
        self.state.lock().unwrap().deleted_repos.push(repo_id);
        Ok(Response::new(DeleteRepositoryResponse { deleted: true }))
    }

    async fn mirror_tree(
        &self,
        _req: Request<MirrorTreeRequest>,
    ) -> Result<Response<MirrorTreeResponse>, Status> {
        Ok(Response::new(MirrorTreeResponse::default()))
    }

    async fn get_stats(
        &self,
        _req: Request<GetStatsRequest>,
    ) -> Result<Response<GetStatsResponse>, Status> {
        Ok(Response::new(GetStatsResponse::default()))
    }
}

#[tokio::test]
async fn copy_self_and_flag_validation() {
    let dir = tempfile::tempdir().unwrap();
    let copy_dest = dir.path().join("staged").join("jjserver-seed");
    let mut out = Vec::new();
    run_cli(&[format!("--copy-self={}", copy_dest.display())], &mut out)
        .await
        .expect("--copy-self succeeds");
    let meta = fs::metadata(&copy_dest).expect("copied binary exists");
    assert!(meta.len() > 0);
    assert_eq!(meta.permissions().mode() & 0o777, 0o755);

    // Reject removed legacy --mode=vfs-seed-image.
    let err = run_cli(
        &[
            "--mode=vfs-seed-image".to_string(),
            "--server=http://127.0.0.1:50051".to_string(),
            "--project-id=demo-workload".to_string(),
        ],
        &mut out,
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("unsupported --mode"));

    // Required flags fail fast.
    let err = run_cli(
        &[
            "--mode=seed".to_string(),
            "--project-id=demo-workload".to_string(),
        ],
        &mut out,
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("--server is required"));

    let err = run_cli(
        &[
            "--mode=gc-repos".to_string(),
            "--project-id=demo-workload".to_string(),
        ],
        &mut out,
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("--admin-addr is required"));
}

#[tokio::test]
async fn seed_and_gc_cli_over_tonic_server() {
    let server = FakeSeedServer::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = TcpListenerStream::new(listener);

    let srv_handle = tokio::spawn({
        let s = server.clone();
        async move {
            tonic::transport::Server::builder()
                .add_service(WorkspacesServer::new(s.clone()))
                .add_service(AdminServer::new(s))
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let archive_file = dir.path().join("demo-workload.tar.gz");
    create_seed_tar_gz_file(&archive_file);
    let term_log = dir.path().join("termination-log");
    let token_file = dir.path().join("token");
    fs::write(&token_file, "sa-jwt-secret\n").unwrap();

    // 1. --mode=seed
    let mut seed_out = Vec::new();
    run_cli(
        &[
            format!("--server=http://{addr}"),
            "--project-id=demo-workload".to_string(),
            "--repo-id=demo-workload-integration".to_string(),
            "--workspace=main".to_string(),
            format!("--archive={}", archive_file.display()),
            format!("--token-file={}", token_file.display()),
            format!("--termination-log={}", term_log.display()),
            "--timeout=30s".to_string(),
        ],
        &mut seed_out,
    )
    .await
    .expect("run_cli(seed)");

    let res: ImportResult = serde_json::from_slice(&seed_out).expect("parse seed JSON");
    assert_eq!(res.base_commit_id.len(), 40);
    assert_eq!(res.file_count, 3);
    let term_raw = fs::read(&term_log).expect("read termination log");
    assert!(!term_raw.is_empty());

    // 2. --mode=gc-repos
    let mut gc_out = Vec::new();
    run_cli(
        &[
            "--mode=gc-repos".to_string(),
            format!("--admin-addr=http://{addr}"),
            "--project-id=demo-workload".to_string(),
            "--integration-repo-id=demo-workload-integration".to_string(),
            "--repo-ids=demo-workload-integration,demo-workload-task-expired".to_string(),
            format!("--token-file={}", token_file.display()),
            "--ttl-seconds=86400".to_string(),
            "--timeout=1m30s".to_string(),
        ],
        &mut gc_out,
    )
    .await
    .expect("run_cli(gc-repos)");

    let gc_val: serde_json::Value = serde_json::from_slice(&gc_out).expect("parse gc JSON");
    assert_eq!(gc_val["deleted"], 1);
    assert_eq!(gc_val["ttlSeconds"], 86400);

    let st = server.state.lock().unwrap();
    assert_eq!(
        st.deleted_repos,
        vec!["demo-workload-task-expired".to_string()]
    );
    assert!(
        st.seen_auth_headers
            .iter()
            .all(|h| h == "Bearer sa-jwt-secret")
            && !st.seen_auth_headers.is_empty(),
        "expected Bearer sa-jwt-secret on all RPCs, got {:?}",
        st.seen_auth_headers
    );

    srv_handle.abort();
}
