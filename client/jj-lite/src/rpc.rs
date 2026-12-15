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

use std::collections::HashMap;
use std::env;
use std::fs;
use std::future::Future;
use std::path::Path;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use jjserver_proto::commit_store::backend::backend_service_client::BackendServiceClient;
use jjserver_proto::commit_store::backend::{
    ReadCommitRequest, ReadCommitResponse, ReadFileRequest, ReadSymlinkRequest,
    ReadSymlinkResponse, ReadTreeRequest, ReadTreeResponse, RegisterRepositoryRequest,
    RegisterRepositoryResponse, WriteCommitRequest, WriteCommitResponse, WriteFileRequest,
    WriteFileResponse, WriteSymlinkRequest, WriteSymlinkResponse, WriteTreeRequest,
    WriteTreeResponse,
};
use jjserver_proto::commit_store::op_store::op_store_service_client::OpStoreServiceClient;
use jjserver_proto::commit_store::op_store::{
    GetOpHeadsRequest, GetOpHeadsResponse, ReadOperationRequest, ReadOperationResponse,
    ReadViewRequest, ReadViewResponse, UpdateOpHeadsRequest, UpdateOpHeadsResponse,
    WriteOperationRequest, WriteOperationResponse, WriteViewRequest, WriteViewResponse,
};
use jjserver_proto::jjserver::build::v1::{builds_client::BuildsClient, TestRequest, TestResponse};
use jjserver_proto::jjserver::v1::{
    provenance_client::ProvenanceClient, workspaces_client::WorkspacesClient, CheckoutRequest,
    CheckoutResponse, CloseWorkspaceRequest, CloseWorkspaceResponse, CreateAssociationRequest,
    CreateAssociationResponse, OpenWorkspaceRequest, OpenWorkspaceResponse, QueryRequest,
    QueryResponse, RecordEntityContextRequest, RecordEntityContextResponse, RunActionsRequest,
    RunActionsResponse,
};
use tonic::metadata::{Ascii, MetadataValue};
use tonic::service::interceptor::{InterceptedService, Interceptor};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tonic::{Code, Request, Status};

pub type AuthInterceptorFn = fn(Request<()>) -> Result<Request<()>, Status>;
pub type AuthedChannel = InterceptedService<Channel, AuthInterceptorFn>;

/// Outbound bearer-token interceptor supporting an explicit token file (`--token-file` or
/// `JJ_SERVER_TOKEN_FILE`) and otherwise delegating directly to `jj_client_common::auth`
/// (`JJ_SERVER_ACTOR_TOKEN` or ATE egress trust bundle — strictly fail-closed).
#[derive(Clone, Debug)]
pub struct TokenAuthInterceptor {
    explicit_bearer: Option<MetadataValue<Ascii>>,
}

impl TokenAuthInterceptor {
    pub fn from_token_file(explicit_path: Option<&Path>) -> Result<Self> {
        let env_path = env::var("JJ_SERVER_TOKEN_FILE")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let chosen = explicit_path
            .map(|p| p.to_path_buf())
            .or_else(|| env_path.map(std::path::PathBuf::from));

        let explicit_bearer = match chosen {
            Some(path) => {
                let raw = fs::read_to_string(&path)
                    .with_context(|| format!("read bearer token file {}", path.display()))?;
                let tok = raw.trim();
                if tok.is_empty() {
                    bail!("bearer token file {} is empty", path.display());
                }
                let header = format!("Bearer {tok}");
                let val = MetadataValue::try_from(header).with_context(|| {
                    format!(
                        "bearer token file {} contains invalid HTTP header bytes",
                        path.display()
                    )
                })?;
                Some(val)
            }
            None => None,
        };
        Ok(Self { explicit_bearer })
    }
}

impl Interceptor for TokenAuthInterceptor {
    fn call(&mut self, mut req: Request<()>) -> Result<Request<()>, Status> {
        if !req
            .metadata()
            .contains_key(jj_client_common::auth::COMMIT_TOKEN_HEADER)
        {
            if let Some(commit_tok) = jj_client_common::auth::resolve_commit_token() {
                let val = MetadataValue::try_from(commit_tok).map_err(|_| {
                    Status::invalid_argument(
                        "JJ_SERVER_COMMIT_TOKEN contains invalid metadata bytes",
                    )
                })?;
                req.metadata_mut()
                    .insert(jj_client_common::auth::COMMIT_TOKEN_HEADER, val);
            }
        }
        if !req.metadata().contains_key("authorization") {
            if let Some(ref val) = self.explicit_bearer {
                req.metadata_mut().insert("authorization", val.clone());
                return Ok(req);
            }
        }
        jj_client_common::auth::auth_interceptor(req)
    }
}

pub type TokenAuthedChannel = InterceptedService<Channel, TokenAuthInterceptor>;

const EXPECTED_DIGEST_HEADER: &str = "x-expected-digest";

/// Maximum gRPC message size for `jj` client channels (`256 MiB`), supporting large `Checkout`
/// and `WriteChanges` tree payloads above tonic's default 4 MiB limit.
pub const MAX_GRPC_MESSAGE_BYTES: usize = 256 * 1024 * 1024;

fn workspaces_client(svc: AuthedChannel) -> WorkspacesClient<AuthedChannel> {
    WorkspacesClient::new(svc)
        .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES)
}

fn workspaces_client_token(svc: TokenAuthedChannel) -> WorkspacesClient<TokenAuthedChannel> {
    WorkspacesClient::new(svc)
        .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES)
}

fn backend_client(svc: TokenAuthedChannel) -> BackendServiceClient<TokenAuthedChannel> {
    BackendServiceClient::new(svc)
        .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES)
}

fn op_store_client(svc: TokenAuthedChannel) -> OpStoreServiceClient<TokenAuthedChannel> {
    OpStoreServiceClient::new(svc)
        .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES)
}

fn builds_client(svc: AuthedChannel) -> BuildsClient<AuthedChannel> {
    BuildsClient::new(svc)
        .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES)
}

fn provenance_client(svc: AuthedChannel) -> ProvenanceClient<AuthedChannel> {
    ProvenanceClient::new(svc)
        .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES)
}

pub fn install_rustls_provider() {
    static INIT: OnceLock<()> = OnceLock::new();
    INIT.get_or_init(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

pub fn auth_interceptor(req: Request<()>) -> Result<Request<()>, Status> {
    jj_client_common::auth::auth_interceptor(req)
}

pub async fn shared_channel(endpoint_url: &str) -> Result<Channel> {
    install_rustls_provider();
    static CHANNELS: OnceLock<Mutex<HashMap<String, Channel>>> = OnceLock::new();
    let map_lock = CHANNELS.get_or_init(|| Mutex::new(HashMap::new()));
    let normalized = endpoint_url.trim().to_string();
    if let Some(ch) = map_lock
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&normalized)
        .cloned()
    {
        return Ok(ch);
    }

    let mut endpoint = Endpoint::from_shared(normalized.clone())
        .with_context(|| format!("invalid gRPC endpoint URL {normalized:?}"))?
        .connect_timeout(Duration::from_secs(2))
        .tcp_nodelay(true)
        .tcp_keepalive(Some(Duration::from_secs(10)))
        .http2_keep_alive_interval(Duration::from_secs(10))
        .keep_alive_while_idle(true);

    if normalized.starts_with("https://") {
        endpoint = endpoint
            .tls_config(ClientTlsConfig::new().with_webpki_roots())
            .context("configure rustls webpki roots")?;
    }

    let ch = endpoint.connect_lazy();
    let mut guard = map_lock.lock().unwrap_or_else(|e| e.into_inner());
    Ok(guard.entry(normalized).or_insert(ch).clone())
}

pub async fn authed_channel(endpoint_url: &str) -> Result<AuthedChannel> {
    let ch = shared_channel(endpoint_url).await?;
    Ok(InterceptedService::new(
        ch,
        auth_interceptor as AuthInterceptorFn,
    ))
}

pub async fn authed_channel_with_token_file(
    endpoint_url: &str,
    token_file: Option<&Path>,
) -> Result<TokenAuthedChannel> {
    let interceptor = TokenAuthInterceptor::from_token_file(token_file)?;
    let ch = shared_channel(endpoint_url).await?;
    Ok(InterceptedService::new(ch, interceptor))
}

fn with_expected_digest<T>(
    payload: T,
    expected_digest_hex: Option<&str>,
) -> Result<Request<T>, Status> {
    let mut req = Request::new(payload);
    if let Some(hex_digest) = expected_digest_hex {
        let val = MetadataValue::try_from(hex_digest).map_err(|_| {
            Status::invalid_argument(format!("invalid x-expected-digest metadata {hex_digest:?}"))
        })?;
        req.metadata_mut().insert(EXPECTED_DIGEST_HEADER, val);
    }
    Ok(req)
}

pub async fn retry_unavailable<F, Fut, T>(mut op: F) -> Result<T, Status>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, Status>>,
{
    let mut attempt = 0u32;
    loop {
        match op().await {
            Ok(val) => return Ok(val),
            Err(status) if status.code() == Code::Unavailable && attempt < 5 => {
                let delay_ms = 25u64 * (1u64 << attempt);
                attempt += 1;
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
            Err(status) => return Err(status),
        }
    }
}

fn map_url_err(err: anyhow::Error) -> Status {
    Status::invalid_argument(err.to_string())
}

pub async fn open_workspace(
    url: &str,
    req: OpenWorkspaceRequest,
) -> Result<OpenWorkspaceResponse, Status> {
    let svc = authed_channel(url).await.map_err(map_url_err)?;
    retry_unavailable(|| {
        let mut client = workspaces_client(svc.clone());
        let r = req.clone();
        async move { Ok(client.open_workspace(r).await?.into_inner()) }
    })
    .await
}

pub async fn run_actions_with_tree_id(
    url: &str,
    req: RunActionsRequest,
) -> Result<(RunActionsResponse, Option<String>), Status> {
    let svc = authed_channel(url).await.map_err(map_url_err)?;
    retry_unavailable(|| {
        let mut client = workspaces_client(svc.clone());
        let r = req.clone();
        async move {
            let resp = client.run_actions(r).await?;
            let tree_id = resp
                .metadata()
                .get("x-wc-tree-id")
                .and_then(|v| v.to_str().ok())
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            Ok((resp.into_inner(), tree_id))
        }
    })
    .await
}

pub async fn run_actions(url: &str, req: RunActionsRequest) -> Result<RunActionsResponse, Status> {
    let (resp, _) = run_actions_with_tree_id(url, req).await?;
    Ok(resp)
}

pub async fn query(url: &str, req: QueryRequest) -> Result<QueryResponse, Status> {
    let svc = authed_channel(url).await.map_err(map_url_err)?;
    retry_unavailable(|| {
        let mut client = workspaces_client(svc.clone());
        let r = req.clone();
        async move { Ok(client.query(r).await?.into_inner()) }
    })
    .await
}

pub async fn checkout(url: &str, req: CheckoutRequest) -> Result<CheckoutResponse, Status> {
    let svc = authed_channel(url).await.map_err(map_url_err)?;
    retry_unavailable(|| {
        let mut client = workspaces_client(svc.clone());
        let r = req.clone();
        async move { Ok(client.checkout(r).await?.into_inner()) }
    })
    .await
}

pub async fn test_targets(url: &str, req: TestRequest) -> Result<TestResponse, Status> {
    let svc = authed_channel(url).await.map_err(map_url_err)?;
    retry_unavailable(|| {
        let mut client = builds_client(svc.clone());
        let r = req.clone();
        async move { Ok(client.test(r).await?.into_inner()) }
    })
    .await
}

pub async fn record_entity_context(
    url: &str,
    req: RecordEntityContextRequest,
) -> Result<RecordEntityContextResponse, Status> {
    let svc = authed_channel(url).await.map_err(map_url_err)?;
    retry_unavailable(|| {
        let mut client = provenance_client(svc.clone());
        let r = req.clone();
        async move { Ok(client.record_entity_context(r).await?.into_inner()) }
    })
    .await
}

pub async fn create_association(
    url: &str,
    req: CreateAssociationRequest,
) -> Result<CreateAssociationResponse, Status> {
    let svc = authed_channel(url).await.map_err(map_url_err)?;
    retry_unavailable(|| {
        let mut client = provenance_client(svc.clone());
        let r = req.clone();
        async move { Ok(client.create_association(r).await?.into_inner()) }
    })
    .await
}

pub async fn open_workspace_with_channel(
    svc: &TokenAuthedChannel,
    req: OpenWorkspaceRequest,
) -> Result<OpenWorkspaceResponse, Status> {
    retry_unavailable(|| {
        let mut client = workspaces_client_token(svc.clone());
        let r = req.clone();
        async move { Ok(client.open_workspace(r).await?.into_inner()) }
    })
    .await
}

pub async fn close_workspace_with_channel(
    svc: &TokenAuthedChannel,
    req: CloseWorkspaceRequest,
) -> Result<CloseWorkspaceResponse, Status> {
    retry_unavailable(|| {
        let mut client = workspaces_client_token(svc.clone());
        let r = req.clone();
        async move { Ok(client.close_workspace(r).await?.into_inner()) }
    })
    .await
}

pub async fn query_with_channel(
    svc: &TokenAuthedChannel,
    req: QueryRequest,
) -> Result<QueryResponse, Status> {
    retry_unavailable(|| {
        let mut client = workspaces_client_token(svc.clone());
        let r = req.clone();
        async move { Ok(client.query(r).await?.into_inner()) }
    })
    .await
}

pub async fn backend_register_repository(
    svc: &TokenAuthedChannel,
    req: RegisterRepositoryRequest,
) -> Result<RegisterRepositoryResponse, Status> {
    retry_unavailable(|| {
        let mut client = backend_client(svc.clone());
        let r = req.clone();
        async move { Ok(client.register_repository(r).await?.into_inner()) }
    })
    .await
}

pub async fn backend_read_commit(
    svc: &TokenAuthedChannel,
    req: ReadCommitRequest,
) -> Result<ReadCommitResponse, Status> {
    retry_unavailable(|| {
        let mut client = backend_client(svc.clone());
        let r = req.clone();
        async move { Ok(client.read_commit(r).await?.into_inner()) }
    })
    .await
}

pub async fn backend_write_commit(
    svc: &TokenAuthedChannel,
    req: WriteCommitRequest,
    expected_digest_hex: Option<&str>,
) -> Result<WriteCommitResponse, Status> {
    retry_unavailable(|| {
        let mut client = backend_client(svc.clone());
        let r = req.clone();
        let digest = expected_digest_hex.map(str::to_owned);
        async move {
            let rpc_req = with_expected_digest(r, digest.as_deref())?;
            Ok(client.write_commit(rpc_req).await?.into_inner())
        }
    })
    .await
}

pub async fn backend_read_tree(
    svc: &TokenAuthedChannel,
    req: ReadTreeRequest,
) -> Result<ReadTreeResponse, Status> {
    retry_unavailable(|| {
        let mut client = backend_client(svc.clone());
        let r = req.clone();
        async move { Ok(client.read_tree(r).await?.into_inner()) }
    })
    .await
}

pub async fn backend_write_tree(
    svc: &TokenAuthedChannel,
    req: WriteTreeRequest,
    expected_digest_hex: Option<&str>,
) -> Result<WriteTreeResponse, Status> {
    retry_unavailable(|| {
        let mut client = backend_client(svc.clone());
        let r = req.clone();
        let digest = expected_digest_hex.map(str::to_owned);
        async move {
            let rpc_req = with_expected_digest(r, digest.as_deref())?;
            Ok(client.write_tree(rpc_req).await?.into_inner())
        }
    })
    .await
}

pub async fn backend_read_file(
    svc: &TokenAuthedChannel,
    req: ReadFileRequest,
) -> Result<Vec<u8>, Status> {
    retry_unavailable(|| {
        let mut client = backend_client(svc.clone());
        let r = req.clone();
        async move {
            let mut stream = client.read_file(r).await?.into_inner();
            let mut out = Vec::new();
            while let Some(chunk_resp) = stream.message().await? {
                out.extend_from_slice(&chunk_resp.chunk);
            }
            Ok(out)
        }
    })
    .await
}

pub async fn backend_write_file(
    svc: &TokenAuthedChannel,
    req: WriteFileRequest,
    expected_digest_hex: Option<&str>,
) -> Result<WriteFileResponse, Status> {
    retry_unavailable(|| {
        let mut client = backend_client(svc.clone());
        let r = req.clone();
        let digest = expected_digest_hex.map(str::to_owned);
        async move {
            let rpc_req = with_expected_digest(r, digest.as_deref())?;
            Ok(client.write_file(rpc_req).await?.into_inner())
        }
    })
    .await
}

pub async fn backend_read_symlink(
    svc: &TokenAuthedChannel,
    req: ReadSymlinkRequest,
) -> Result<ReadSymlinkResponse, Status> {
    retry_unavailable(|| {
        let mut client = backend_client(svc.clone());
        let r = req.clone();
        async move { Ok(client.read_symlink(r).await?.into_inner()) }
    })
    .await
}

pub async fn backend_write_symlink(
    svc: &TokenAuthedChannel,
    req: WriteSymlinkRequest,
    expected_digest_hex: Option<&str>,
) -> Result<WriteSymlinkResponse, Status> {
    retry_unavailable(|| {
        let mut client = backend_client(svc.clone());
        let r = req.clone();
        let digest = expected_digest_hex.map(str::to_owned);
        async move {
            let rpc_req = with_expected_digest(r, digest.as_deref())?;
            Ok(client.write_symlink(rpc_req).await?.into_inner())
        }
    })
    .await
}

pub async fn op_get_op_heads(
    svc: &TokenAuthedChannel,
    req: GetOpHeadsRequest,
) -> Result<GetOpHeadsResponse, Status> {
    retry_unavailable(|| {
        let mut client = op_store_client(svc.clone());
        let r = req.clone();
        async move { Ok(client.get_op_heads(r).await?.into_inner()) }
    })
    .await
}

pub async fn op_read_operation(
    svc: &TokenAuthedChannel,
    req: ReadOperationRequest,
) -> Result<ReadOperationResponse, Status> {
    retry_unavailable(|| {
        let mut client = op_store_client(svc.clone());
        let r = req.clone();
        async move { Ok(client.read_operation(r).await?.into_inner()) }
    })
    .await
}

pub async fn op_write_operation(
    svc: &TokenAuthedChannel,
    req: WriteOperationRequest,
) -> Result<WriteOperationResponse, Status> {
    retry_unavailable(|| {
        let mut client = op_store_client(svc.clone());
        let r = req.clone();
        async move { Ok(client.write_operation(r).await?.into_inner()) }
    })
    .await
}

pub async fn op_read_view(
    svc: &TokenAuthedChannel,
    req: ReadViewRequest,
) -> Result<ReadViewResponse, Status> {
    retry_unavailable(|| {
        let mut client = op_store_client(svc.clone());
        let r = req.clone();
        async move { Ok(client.read_view(r).await?.into_inner()) }
    })
    .await
}

pub async fn op_write_view(
    svc: &TokenAuthedChannel,
    req: WriteViewRequest,
) -> Result<WriteViewResponse, Status> {
    retry_unavailable(|| {
        let mut client = op_store_client(svc.clone());
        let r = req.clone();
        async move { Ok(client.write_view(r).await?.into_inner()) }
    })
    .await
}

pub async fn op_update_op_heads(
    svc: &TokenAuthedChannel,
    req: UpdateOpHeadsRequest,
) -> Result<UpdateOpHeadsResponse, Status> {
    retry_unavailable(|| {
        let mut client = op_store_client(svc.clone());
        let r = req.clone();
        async move { Ok(client.update_op_heads(r).await?.into_inner()) }
    })
    .await
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use jjserver_proto::jjserver::v1::workspaces_server::{Workspaces, WorkspacesServer};
    use jjserver_proto::jjserver::v1::{
        CloseWorkspaceRequest, CloseWorkspaceResponse, ReadBlobRequest, ReadBlobResponse,
        ReadTreeRequest, ReadTreeResponse, WriteChangesRequest, WriteChangesResponse,
    };
    use tokio::net::TcpListener;
    use tonic::metadata::MetadataValue;
    use tonic::transport::server::TcpIncoming;
    use tonic::{Code, Request, Response, Status};

    use super::*;

    #[derive(Clone)]
    struct MockWorkspacesService {
        fail_unavailable_times: usize,
        calls: Arc<AtomicUsize>,
        seen_auth_headers: Arc<Mutex<Vec<Option<String>>>>,
    }

    impl MockWorkspacesService {
        fn new(fail_unavailable_times: usize) -> Self {
            Self {
                fail_unavailable_times,
                calls: Arc::new(AtomicUsize::new(0)),
                seen_auth_headers: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn record_and_maybe_fail<T>(&self, req: &Request<T>) -> Result<usize, Status> {
            let auth = req
                .metadata()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            self.seen_auth_headers.lock().unwrap().push(auth);
            let idx = self.calls.fetch_add(1, Ordering::SeqCst);
            if idx < self.fail_unavailable_times {
                return Err(Status::unavailable(format!(
                    "simulated transient unavailable #{}",
                    idx + 1
                )));
            }
            Ok(idx)
        }
    }

    #[tonic::async_trait]
    impl Workspaces for MockWorkspacesService {
        async fn open_workspace(
            &self,
            req: Request<OpenWorkspaceRequest>,
        ) -> Result<Response<OpenWorkspaceResponse>, Status> {
            self.record_and_maybe_fail(&req)?;
            let inner = req.into_inner();
            Ok(Response::new(OpenWorkspaceResponse {
                workspace_id: format!("{}/{}", inner.repo_id, inner.name),
                wc_commit_id: "1".repeat(40),
                wc_change_id: "k".repeat(32),
                operation_id: "f".repeat(32),
                tree_id: "4b825dc642cb6eb9a060e54bf8d69288fbee4904".into(),
            }))
        }

        async fn write_changes(
            &self,
            req: Request<WriteChangesRequest>,
        ) -> Result<Response<WriteChangesResponse>, Status> {
            self.record_and_maybe_fail(&req)?;
            Ok(Response::new(WriteChangesResponse::default()))
        }

        async fn run_actions(
            &self,
            req: Request<RunActionsRequest>,
        ) -> Result<Response<RunActionsResponse>, Status> {
            self.record_and_maybe_fail(&req)?;
            Ok(Response::new(RunActionsResponse::default()))
        }

        async fn query(
            &self,
            req: Request<QueryRequest>,
        ) -> Result<Response<QueryResponse>, Status> {
            self.record_and_maybe_fail(&req)?;
            Ok(Response::new(QueryResponse {
                output: "The working copy has no changes.\n".into(),
                exit_code: 0,
                wc_commit_id: "1".repeat(40),
                operation_id: "f".repeat(32),
                resolved_commit_ids: vec!["1".repeat(40)],
                truncated: false,
            }))
        }

        async fn checkout(
            &self,
            req: Request<CheckoutRequest>,
        ) -> Result<Response<CheckoutResponse>, Status> {
            self.record_and_maybe_fail(&req)?;
            Ok(Response::new(CheckoutResponse::default()))
        }

        async fn close_workspace(
            &self,
            req: Request<CloseWorkspaceRequest>,
        ) -> Result<Response<CloseWorkspaceResponse>, Status> {
            self.record_and_maybe_fail(&req)?;
            Ok(Response::new(CloseWorkspaceResponse { closed: true }))
        }

        async fn read_tree(
            &self,
            req: Request<ReadTreeRequest>,
        ) -> Result<Response<ReadTreeResponse>, Status> {
            self.record_and_maybe_fail(&req)?;
            Err(Status::unimplemented("read_tree not mocked"))
        }

        type ReadBlobStream = std::pin::Pin<
            Box<
                dyn tonic::codegen::tokio_stream::Stream<Item = Result<ReadBlobResponse, Status>>
                    + Send
                    + 'static,
            >,
        >;

        async fn read_blob(
            &self,
            req: Request<ReadBlobRequest>,
        ) -> Result<Response<Self::ReadBlobStream>, Status> {
            self.record_and_maybe_fail(&req)?;
            Err(Status::unimplemented("read_blob not mocked"))
        }
    }

    async fn spawn_mock_server(
        svc: MockWorkspacesService,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = TcpIncoming::from_listener(listener, true, None).unwrap();
        let url = format!("http://{addr}");
        let handle = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(WorkspacesServer::new(svc))
                .serve_with_incoming(incoming)
                .await;
        });
        (url, handle)
    }

    #[test]
    fn auth_interceptor_preserves_existing_authorization_metadata() {
        let mut req = Request::new(());
        req.metadata_mut().insert(
            "authorization",
            MetadataValue::from_static("Bearer explicit-tok"),
        );
        let intercepted = auth_interceptor(req).expect("auth_interceptor preserves header");
        assert_eq!(
            intercepted
                .metadata()
                .get("authorization")
                .and_then(|v| v.to_str().ok()),
            Some("Bearer explicit-tok")
        );
    }

    #[tokio::test]
    async fn unavailable_retries_succeed_up_to_five_transient_failures_and_attach_bearer_header() {
        let svc = MockWorkspacesService::new(5);
        let (url, handle) = spawn_mock_server(svc.clone()).await;

        let ch = shared_channel(&url).await.unwrap();
        let test_interceptor: AuthInterceptorFn = |mut req: Request<()>| {
            req.metadata_mut().insert(
                "authorization",
                MetadataValue::from_static("Bearer test-token"),
            );
            Ok(req)
        };
        let authed = InterceptedService::new(ch, test_interceptor);
        let resp = retry_unavailable(|| {
            let mut client = workspaces_client(authed.clone());
            async move {
                Ok(client
                    .query(QueryRequest {
                        workspace_id: "repo/default".into(),
                        min_seq: 0,
                        command: "status".into(),
                        args: vec![],
                        max_bytes: 0,
                    })
                    .await?
                    .into_inner())
            }
        })
        .await
        .expect("5 transient Unavailable errors followed by Ok must succeed");

        assert_eq!(resp.output, "The working copy has no changes.\n");
        assert_eq!(svc.calls.load(Ordering::SeqCst), 6);
        let headers = svc.seen_auth_headers.lock().unwrap().clone();
        assert_eq!(headers.len(), 6);
        assert!(headers
            .iter()
            .all(|h| h.as_deref() == Some("Bearer test-token")));

        handle.abort();
    }

    #[tokio::test]
    async fn unavailable_retries_fail_after_exceeding_five_retries() {
        let svc = MockWorkspacesService::new(6);
        let (url, handle) = spawn_mock_server(svc.clone()).await;

        let ch = shared_channel(&url).await.unwrap();
        let test_interceptor: AuthInterceptorFn = |mut req: Request<()>| {
            req.metadata_mut().insert(
                "authorization",
                MetadataValue::from_static("Bearer test-token"),
            );
            Ok(req)
        };
        let authed = InterceptedService::new(ch, test_interceptor);
        let err = retry_unavailable(|| {
            let mut client = workspaces_client(authed.clone());
            async move {
                Ok(client
                    .query(QueryRequest {
                        workspace_id: "repo/default".into(),
                        min_seq: 0,
                        command: "status".into(),
                        args: vec![],
                        max_bytes: 0,
                    })
                    .await?
                    .into_inner())
            }
        })
        .await
        .expect_err("6 Unavailable errors (>5 retries) must fail");

        assert_eq!(err.code(), Code::Unavailable);
        assert_eq!(svc.calls.load(Ordering::SeqCst), 6);

        handle.abort();
    }

    #[tokio::test]
    async fn non_unavailable_errors_do_not_retry() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let counter = attempts.clone();
        let err = retry_unavailable(|| {
            let c = counter.clone();
            async move {
                c.fetch_add(1, Ordering::SeqCst);
                Err::<(), Status>(Status::invalid_argument("bad revision"))
            }
        })
        .await
        .expect_err("InvalidArgument must fail immediately");

        assert_eq!(err.code(), Code::InvalidArgument);
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn shared_channel_caches_per_endpoint_and_configures_https_tls() {
        let ch1 = shared_channel("https://example.com:443")
            .await
            .expect("https endpoint with rustls webpki roots");
        let ch2 = shared_channel("  https://example.com:443  ")
            .await
            .expect("cached https endpoint");
        let _ = (ch1, ch2);
    }

    #[tokio::test]
    async fn checkout_decodes_response_exceeding_4mib_default_limit() {
        use jjserver_proto::jjserver::v1::{ChangeEntry, ChangeKind};

        #[derive(Clone)]
        struct LargeCheckoutService;

        #[tonic::async_trait]
        impl Workspaces for LargeCheckoutService {
            async fn open_workspace(
                &self,
                _req: Request<OpenWorkspaceRequest>,
            ) -> Result<Response<OpenWorkspaceResponse>, Status> {
                Err(Status::unimplemented("unused"))
            }

            async fn write_changes(
                &self,
                _req: Request<WriteChangesRequest>,
            ) -> Result<Response<WriteChangesResponse>, Status> {
                Err(Status::unimplemented("unused"))
            }

            async fn run_actions(
                &self,
                _req: Request<RunActionsRequest>,
            ) -> Result<Response<RunActionsResponse>, Status> {
                Err(Status::unimplemented("unused"))
            }

            async fn query(
                &self,
                _req: Request<QueryRequest>,
            ) -> Result<Response<QueryResponse>, Status> {
                Err(Status::unimplemented("unused"))
            }

            async fn checkout(
                &self,
                _req: Request<CheckoutRequest>,
            ) -> Result<Response<CheckoutResponse>, Status> {
                Ok(Response::new(CheckoutResponse {
                    commit_id: "a".repeat(40),
                    tree_id: "b".repeat(40),
                    changes: vec![ChangeEntry {
                        path: "big.bin".into(),
                        kind: ChangeKind::File as i32,
                        content: vec![0x7au8; 6 * 1024 * 1024],
                        symlink_target: String::new(),
                        executable: false,
                        seq: 1,
                    }],
                }))
            }

            async fn close_workspace(
                &self,
                _req: Request<CloseWorkspaceRequest>,
            ) -> Result<Response<CloseWorkspaceResponse>, Status> {
                Err(Status::unimplemented("unused"))
            }

            async fn read_tree(
                &self,
                _req: Request<ReadTreeRequest>,
            ) -> Result<Response<ReadTreeResponse>, Status> {
                Err(Status::unimplemented("unused"))
            }

            type ReadBlobStream = std::pin::Pin<
                Box<
                    dyn tonic::codegen::tokio_stream::Stream<
                            Item = Result<ReadBlobResponse, Status>,
                        > + Send
                        + 'static,
                >,
            >;

            async fn read_blob(
                &self,
                _req: Request<ReadBlobRequest>,
            ) -> Result<Response<Self::ReadBlobStream>, Status> {
                Err(Status::unimplemented("unused"))
            }
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = TcpIncoming::from_listener(listener, true, None).unwrap();
        let url = format!("http://{addr}");
        let handle = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(
                    WorkspacesServer::new(LargeCheckoutService)
                        .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
                        .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES),
                )
                .serve_with_incoming(incoming)
                .await;
        });

        let ch = shared_channel(&url).await.unwrap();
        let mut client = workspaces_client(InterceptedService::new(
            ch,
            (|mut req: Request<()>| {
                req.metadata_mut().insert(
                    "authorization",
                    MetadataValue::from_static("Bearer test-token"),
                );
                Ok(req)
            }) as AuthInterceptorFn,
        ));
        let resp = client
            .checkout(CheckoutRequest {
                project_id: "p".into(),
                repo_id: "r".into(),
                to_commit_id: "a".repeat(40),
                from_tree_id: String::new(),
            })
            .await
            .expect("6 MiB checkout payload must decode cleanly above tonic 4 MiB default")
            .into_inner();
        assert_eq!(resp.changes.len(), 1);
        assert_eq!(resp.changes[0].content.len(), 6 * 1024 * 1024);

        handle.abort();
    }

    #[test]
    fn token_auth_interceptor_loads_file_and_fails_closed_on_empty_or_missing() {
        let dir = tempfile::Builder::new()
            .prefix("rpc-tok-")
            .tempdir_in(jj_client_common::test_support::isolated_temp_root())
            .unwrap();
        let tok_file = dir.path().join("token");
        std::fs::write(&tok_file, "  my-secret-sa-jwt\n").unwrap();

        let mut interceptor = TokenAuthInterceptor::from_token_file(Some(&tok_file)).unwrap();
        let out = interceptor.call(Request::new(())).unwrap();
        assert_eq!(
            out.metadata()
                .get("authorization")
                .and_then(|v| v.to_str().ok()),
            Some("Bearer my-secret-sa-jwt")
        );

        let empty_file = dir.path().join("empty");
        std::fs::write(&empty_file, "   \n").unwrap();
        assert!(TokenAuthInterceptor::from_token_file(Some(&empty_file)).is_err());

        let missing = dir.path().join("does-not-exist");
        assert!(TokenAuthInterceptor::from_token_file(Some(&missing)).is_err());
    }
}
