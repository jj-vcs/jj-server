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

use axum::extract::{Extension, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use axum::{Json, Router};
use jjserver_proto::jjserver::v1::admin_server::{Admin, AdminServer};
use jjserver_proto::jjserver::v1::{
    DeleteRepositoryRequest, DeleteRepositoryResponse, GetStatsRequest, GetStatsResponse,
    MirrorTreeRequest, MirrorTreeResponse, ObjectFormat as ProtoObjectFormat,
    RegisterProjectRequest, RegisterProjectResponse,
};
use serde::{Deserialize, Serialize};
use tonic::service::Routes;
use tonic_health::server::HealthReporter;

use crate::config::AuthMode;
use crate::hash_utils::{
    empty_tree_id_bytes, is_empty_tree_id, is_root_commit_id, resolve_conflict_primary_tree,
};
use crate::limits;
use crate::metrics::StatsSnapshot;
use crate::traits::{CallerIdentity, ProjectFormat};
use crate::AppState;

#[derive(Clone)]
pub struct AdminServiceImpl {
    state: AppState,
}

impl AdminServiceImpl {
    pub fn new(state: AppState) -> Self {
        Self { state }
    }
}

fn caller_from_extensions<T>(request: &tonic::Request<T>) -> CallerIdentity {
    request
        .extensions()
        .get::<CallerIdentity>()
        .cloned()
        .unwrap_or(CallerIdentity::Anonymous)
}

fn authorize_admin_project(
    state: &AppState,
    caller: &CallerIdentity,
    project_id: Option<&str>,
    rpc_name: &str,
) -> Result<(), tonic::Status> {
    match caller {
        CallerIdentity::Actor { sub, .. } => Err(tonic::Status::permission_denied(format!(
            "actor {sub:?} is not allowed on admin endpoint {rpc_name}"
        ))),
        CallerIdentity::CommitScoped { sub, .. } => Err(tonic::Status::permission_denied(format!(
            "commit-scoped credential {sub:?} is not allowed on admin endpoint {rpc_name}"
        ))),
        CallerIdentity::Anonymous => {
            if state.config.auth_mode == AuthMode::Strict {
                Err(tonic::Status::unauthenticated(format!(
                    "missing authenticated caller for admin endpoint {rpc_name}"
                )))
            } else {
                Ok(())
            }
        }
        CallerIdentity::ServiceAccount { sub, .. } => {
            let target_project = project_id.unwrap_or("*");
            state
                .access_policy
                .check_service_account(target_project, sub)
        }
    }
}

fn status_to_http_err(status: tonic::Status) -> (StatusCode, String) {
    let code = match status.code() {
        tonic::Code::InvalidArgument => StatusCode::BAD_REQUEST,
        tonic::Code::Unauthenticated => StatusCode::UNAUTHORIZED,
        tonic::Code::PermissionDenied => StatusCode::FORBIDDEN,
        tonic::Code::NotFound => StatusCode::NOT_FOUND,
        tonic::Code::FailedPrecondition => StatusCode::PRECONDITION_FAILED,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (code, status.message().to_string())
}

fn validate_project_id(project_id: &str) -> Result<&str, tonic::Status> {
    let trimmed = project_id.trim();
    limits::validate_identifier_len("project_id", trimmed)?;
    if trimmed.contains('/') || trimmed.chars().any(char::is_control) {
        return Err(tonic::Status::invalid_argument(
            "project_id must not contain '/' or control characters",
        ));
    }
    Ok(trimmed)
}

#[tonic::async_trait]
impl Admin for AdminServiceImpl {
    async fn register_project(
        &self,
        request: tonic::Request<RegisterProjectRequest>,
    ) -> Result<tonic::Response<RegisterProjectResponse>, tonic::Status> {
        let caller = caller_from_extensions(&request);
        let req = request.into_inner();
        let project_id = validate_project_id(&req.project_id)?;
        authorize_admin_project(&self.state, &caller, Some(project_id), "RegisterProject")?;
        let proto_format = ProtoObjectFormat::try_from(req.object_format).map_err(|_| {
            tonic::Status::invalid_argument(format!(
                "unsupported object_format enum value {}",
                req.object_format
            ))
        })?;
        let format =
            ProjectFormat::from_proto(proto_format, self.state.config.parsed_object_format());
        let (rec, created) = self
            .state
            .stores
            .objects
            .register_project(project_id, format)
            .await?;
        Ok(tonic::Response::new(RegisterProjectResponse {
            project_id: rec.project_id,
            object_format: rec.object_format.to_proto() as i32,
            created,
            created_at_unix_ms: rec.created_at_unix_ms,
        }))
    }

    async fn delete_repository(
        &self,
        request: tonic::Request<DeleteRepositoryRequest>,
    ) -> Result<tonic::Response<DeleteRepositoryResponse>, tonic::Status> {
        let caller = caller_from_extensions(&request);
        let req = request.into_inner();
        let repo_id = req.repo_id.trim();
        limits::validate_identifier_len("repo_id", repo_id)?;

        let effective_project_id = if req.project_id.trim().is_empty() {
            match self.state.stores.objects.get_repo(repo_id).await? {
                Some(existing) => existing.project_id,
                None => {
                    authorize_admin_project(&self.state, &caller, None, "DeleteRepository")?;
                    return Ok(tonic::Response::new(DeleteRepositoryResponse {
                        deleted: false,
                    }));
                }
            }
        } else {
            validate_project_id(&req.project_id)?.to_string()
        };
        authorize_admin_project(
            &self.state,
            &caller,
            Some(&effective_project_id),
            "DeleteRepository",
        )?;

        let deleted = self
            .state
            .stores
            .objects
            .delete_repo(&effective_project_id, repo_id)
            .await?;
        Ok(tonic::Response::new(DeleteRepositoryResponse { deleted }))
    }

    async fn mirror_tree(
        &self,
        request: tonic::Request<MirrorTreeRequest>,
    ) -> Result<tonic::Response<MirrorTreeResponse>, tonic::Status> {
        let caller = caller_from_extensions(&request);
        let req = request.into_inner();
        let project_id = validate_project_id(&req.project_id)?;
        authorize_admin_project(&self.state, &caller, Some(project_id), "MirrorTree")?;
        let commit_id = req.commit_id.trim();
        if commit_id.is_empty() {
            return Err(tonic::Status::invalid_argument(
                "commit_id must not be empty",
            ));
        }
        let decoded_commit = hex::decode(commit_id).map_err(|e| {
            tonic::Status::invalid_argument(format!("commit_id must be valid hex: {e}"))
        })?;
        if decoded_commit.len() != 20 && decoded_commit.len() != 32 {
            return Err(tonic::Status::invalid_argument(format!(
                "commit_id hex decoded length {} must be 20 (SHA-1) or 32 (SHA-256) bytes",
                decoded_commit.len()
            )));
        }

        let stats = self
            .state
            .cas_mirror
            .mirror_tree(project_id, commit_id, self.state.stores.objects.as_ref())
            .await?;
        Ok(tonic::Response::new(MirrorTreeResponse {
            tree_id: stats.tree_id,
            total_blobs: stats.total_blobs,
            uploaded_blobs: stats.uploaded_blobs,
            uploaded_bytes: stats.uploaded_bytes,
        }))
    }

    async fn get_stats(
        &self,
        request: tonic::Request<GetStatsRequest>,
    ) -> Result<tonic::Response<GetStatsResponse>, tonic::Status> {
        let caller = caller_from_extensions(&request);
        let req = request.into_inner();
        let trimmed_project = req.project_id.trim();
        let filter = if trimmed_project.is_empty() {
            None
        } else {
            Some(trimmed_project)
        };
        authorize_admin_project(&self.state, &caller, filter, "GetStats")?;
        let total_commits = self.state.stores.objects.count_commits(filter).await?;
        let active_ws = self
            .state
            .stores
            .workspaces
            .count_active_workspaces(filter)
            .await?;
        let snap =
            self.state
                .metrics
                .snapshot_stats_for_project(filter, Some(total_commits), active_ws);
        Ok(tonic::Response::new(GetStatsResponse {
            total_commits: snap.total_commits,
            commits_per_second: snap.commits_per_second,
            active_workspaces: snap.active_workspaces,
            rpc_p50_ms: snap.rpc_p50_ms,
            rpc_p95_ms: snap.rpc_p95_ms,
            cas_mirror_dropped_total: snap.cas_mirror_dropped_total,
        }))
    }
}

#[derive(Debug, Default, Deserialize)]
struct StatzQuery {
    #[serde(default)]
    project_id: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct PerfzQuery {
    #[serde(default)]
    reset: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct MintCommitTokenRequest {
    project_id: String,
    commit_id: String,
    #[serde(default)]
    base_tree_id: Option<String>,
    #[serde(default)]
    base_commit_id: Option<String>,
    #[serde(default)]
    ttl_seconds: Option<u64>,
    #[serde(default)]
    subject: Option<String>,
}

#[derive(Debug, Serialize)]
struct MintCommitTokenResponse {
    token: String,
    project_id: String,
    commit_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    base_tree_id: Option<String>,
    expires_at_unix: i64,
}

async fn handle_mint_commit_token(
    State(state): State<AppState>,
    Extension(caller): Extension<CallerIdentity>,
    Json(req): Json<MintCommitTokenRequest>,
) -> Result<Json<MintCommitTokenResponse>, (StatusCode, String)> {
    let project_id = validate_project_id(&req.project_id).map_err(status_to_http_err)?;
    authorize_admin_project(&state, &caller, Some(project_id), "MintCommitToken")
        .map_err(status_to_http_err)?;

    let proj = state
        .stores
        .objects
        .get_project(project_id)
        .await
        .map_err(|e| status_to_http_err(tonic::Status::from(e)))?
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                format!("project {project_id:?} not found"),
            )
        })?;

    let commit_hex = req.commit_id.trim();
    let commit_bytes = hex::decode(commit_hex).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            format!("commit_id must be valid hex: {e}"),
        )
    })?;
    if commit_bytes.len() != proj.object_format.id_len() {
        return Err((
            StatusCode::BAD_REQUEST,
            format!(
                "commit_id byte length {} does not match project {:?} expected {}",
                commit_bytes.len(),
                project_id,
                proj.object_format.id_len()
            ),
        ));
    }
    if !is_root_commit_id(&commit_bytes) {
        let exists = state
            .stores
            .objects
            .get_commit(project_id, &commit_bytes)
            .await
            .map_err(|e| status_to_http_err(tonic::Status::from(e)))?;
        if exists.is_none() {
            return Err((
                StatusCode::NOT_FOUND,
                format!(
                    "commit {} not found in project {:?}",
                    hex::encode(&commit_bytes),
                    project_id
                ),
            ));
        }
    }

    let raw_base_tree = req
        .base_tree_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let raw_base_commit = req
        .base_commit_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if raw_base_tree.is_some() && raw_base_commit.is_some() {
        return Err((
            StatusCode::BAD_REQUEST,
            "specify at most one of base_tree_id or base_commit_id".to_string(),
        ));
    }

    let base_tree_norm = if let Some(raw) = raw_base_tree {
        let base_bytes = hex::decode(raw).map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                format!("base_tree_id must be valid hex: {e}"),
            )
        })?;
        if base_bytes.len() != proj.object_format.id_len() {
            return Err((
                StatusCode::BAD_REQUEST,
                format!(
                    "base_tree_id byte length {} does not match project {:?} expected {}",
                    base_bytes.len(),
                    project_id,
                    proj.object_format.id_len()
                ),
            ));
        }
        if !is_empty_tree_id(&base_bytes, proj.object_format) {
            let exists = state
                .stores
                .objects
                .get_tree(project_id, &base_bytes)
                .await
                .map_err(|e| status_to_http_err(tonic::Status::from(e)))?;
            if exists.is_none() {
                return Err((
                    StatusCode::NOT_FOUND,
                    format!(
                        "base_tree_id {} not found in project {:?}",
                        hex::encode(&base_bytes),
                        project_id
                    ),
                ));
            }
        }
        Some(hex::encode(&base_bytes))
    } else if let Some(raw) = raw_base_commit {
        let base_commit_bytes = hex::decode(raw).map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                format!("base_commit_id must be valid hex: {e}"),
            )
        })?;
        if base_commit_bytes.len() != proj.object_format.id_len() {
            return Err((
                StatusCode::BAD_REQUEST,
                format!(
                    "base_commit_id byte length {} does not match project {:?} expected {}",
                    base_commit_bytes.len(),
                    project_id,
                    proj.object_format.id_len()
                ),
            ));
        }
        if is_root_commit_id(&base_commit_bytes) {
            Some(hex::encode(empty_tree_id_bytes(proj.object_format)))
        } else {
            let base_commit = state
                .stores
                .objects
                .get_commit(project_id, &base_commit_bytes)
                .await
                .map_err(|e| status_to_http_err(tonic::Status::from(e)))?
                .ok_or_else(|| {
                    (
                        StatusCode::NOT_FOUND,
                        format!(
                            "base_commit_id {} not found in project {:?}",
                            hex::encode(&base_commit_bytes),
                            project_id
                        ),
                    )
                })?;
            let root_tree_bytes = if base_commit.root_tree_id.is_empty() {
                empty_tree_id_bytes(proj.object_format)
            } else if base_commit.root_tree_id.len() == 1 {
                base_commit.root_tree_id[0].clone()
            } else {
                resolve_conflict_primary_tree(
                    &*state.stores.objects,
                    project_id,
                    proj.object_format,
                    &base_commit,
                    false,
                )
                .await
                .map_err(|e| status_to_http_err(tonic::Status::from(e)))?
                .unwrap_or_else(|| base_commit.root_tree_id[0].clone())
            };
            Some(hex::encode(&root_tree_bytes))
        }
    } else {
        None
    };

    let canonical_commit = hex::encode(&commit_bytes);
    let subject = req
        .subject
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .unwrap_or_else(|| match &caller {
            CallerIdentity::ServiceAccount { sub, .. } => sub.clone(),
            _ => "bazel-build".to_string(),
        });

    let (token, expires_at_unix) = state
        .commit_tokens
        .mint(
            project_id,
            &canonical_commit,
            base_tree_norm.as_deref(),
            req.ttl_seconds,
            &subject,
        )
        .map_err(status_to_http_err)?;

    Ok(Json(MintCommitTokenResponse {
        token,
        project_id: project_id.to_string(),
        commit_id: canonical_commit,
        base_tree_id: base_tree_norm,
        expires_at_unix,
    }))
}

async fn handle_statz(
    State(state): State<AppState>,
    Query(query): Query<StatzQuery>,
) -> Json<StatsSnapshot> {
    let filter = query
        .project_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let total_commits = state.stores.objects.count_commits(filter).await.ok();
    let active_ws = state
        .stores
        .workspaces
        .count_active_workspaces(filter)
        .await
        .unwrap_or(0);
    Json(
        state
            .metrics
            .snapshot_stats_for_project(filter, total_commits, active_ws),
    )
}

async fn handle_perfz(
    State(state): State<AppState>,
    Query(query): Query<PerfzQuery>,
) -> Json<std::collections::BTreeMap<String, crate::metrics::PhaseSummary>> {
    Json(state.metrics.snapshot_phases(query.reset.unwrap_or(false)))
}

const HEALTHZ_CONTENT_TYPE: &str = "application/json; charset=utf-8";
const HEALTHZ_OK_BODY: &str = r#"{"status":"ok"}"#;
const HEALTHZ_UNHEALTHY_BODY: &str = r#"{"status":"unhealthy"}"#;

fn healthz_response(
    status: StatusCode,
    header_name: header::HeaderName,
    header_value: &'static str,
    body: &'static str,
) -> Response {
    let mut headers = HeaderMap::new();
    headers.insert(header_name, HeaderValue::from_static(header_value));
    (status, headers, body).into_response()
}

async fn handle_healthz(State(state): State<AppState>, method: Method) -> Response {
    if method != Method::GET && method != Method::HEAD {
        return healthz_response(
            StatusCode::METHOD_NOT_ALLOWED,
            header::ALLOW,
            "GET, HEAD",
            "method not allowed",
        );
    }

    let is_head = method == Method::HEAD;
    match tokio::time::timeout(limits::HEALTHZ_PING_TIMEOUT, state.stores.objects.ping()).await {
        Ok(Ok(())) => healthz_response(
            StatusCode::OK,
            header::CONTENT_TYPE,
            HEALTHZ_CONTENT_TYPE,
            if is_head { "" } else { HEALTHZ_OK_BODY },
        ),
        Ok(Err(err)) => {
            tracing::warn!(error = %err, "healthz store ping failed");
            healthz_response(
                StatusCode::SERVICE_UNAVAILABLE,
                header::CONTENT_TYPE,
                HEALTHZ_CONTENT_TYPE,
                if is_head { "" } else { HEALTHZ_UNHEALTHY_BODY },
            )
        }
        Err(_) => {
            tracing::warn!(
                timeout_secs = limits::HEALTHZ_PING_TIMEOUT.as_secs(),
                "healthz store ping timed out"
            );
            healthz_response(
                StatusCode::SERVICE_UNAVAILABLE,
                header::CONTENT_TYPE,
                HEALTHZ_CONTENT_TYPE,
                if is_head { "" } else { HEALTHZ_UNHEALTHY_BODY },
            )
        }
    }
}

/// Flips the root and `jjserver.v1.Admin` gRPC health statuses to `NotServing` on shutdown.
pub async fn mark_admin_not_serving(health_reporter: &mut HealthReporter) {
    health_reporter
        .set_service_status("", tonic_health::ServingStatus::NotServing)
        .await;
    health_reporter
        .set_not_serving::<AdminServer<AdminServiceImpl>>()
        .await;
}

/// Builds the admin HTTP + gRPC router and returns the retained `tonic_health` `HealthReporter`.
///
/// NOTE: `grpc.health.v1` is mounted exactly once here (do not register a duplicate health
/// service). Once `ServerConfig::grpc_max_message_bytes` is wired in `config.rs`, substitute
/// `state.config.grpc_max_message_bytes` for `limits::effective_grpc_max_message_bytes()`.
pub async fn build_admin_router(state: AppState) -> (Router, HealthReporter) {
    let (mut health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter
        .set_service_status("", tonic_health::ServingStatus::Serving)
        .await;
    health_reporter
        .set_serving::<AdminServer<AdminServiceImpl>>()
        .await;

    let max_msg_bytes = state.config.grpc_max_message_bytes;
    let admin_service = AdminServer::new(AdminServiceImpl::new(state.clone()))
        .max_decoding_message_size(max_msg_bytes)
        .max_encoding_message_size(max_msg_bytes);

    let grpc_routes = Routes::new(health_service)
        .add_service(admin_service)
        .into_axum_router();

    let http_routes = Router::new()
        .route("/statz", get(handle_statz))
        .route("/perfz", get(handle_perfz))
        .route("/healthz", any(handle_healthz))
        .route("/admin/commit-token", post(handle_mint_commit_token))
        .with_state(state);

    (http_routes.merge(grpc_routes), health_reporter)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::path::Path;
    use std::process::Command;

    use bytes::{Buf, BufMut};
    use jjserver_proto::commit_store::backend::backend_service_client::BackendServiceClient;
    use jjserver_proto::commit_store::backend::{
        Commit, RegisterRepositoryRequest, Signature, Timestamp, WriteCommitRequest,
        WriteFileRequest,
    };
    use jjserver_proto::jjserver::v1::admin_client::AdminClient;
    use prost::Message as _;
    use prost_types::FileDescriptorSet;
    use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};

    use super::*;
    use crate::config::ServerConfig;
    use crate::hash_utils::{compute_wc_key, empty_tree_id_bytes, ROOT_OPERATION_ID_BYTES};
    use crate::traits::WcStateRecord;
    use crate::TestServerHarness;

    fn make_isolated_tempdir(prefix: &str) -> tempfile::TempDir {
        let manifest_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let candidate = std::env::temp_dir();
        let base = if candidate.is_absolute() && !candidate.starts_with(&manifest_dir) {
            candidate
        } else {
            std::path::PathBuf::from("/tmp")
        };
        std::fs::create_dir_all(&base).expect("create temp base dir");
        tempfile::Builder::new()
            .prefix(prefix)
            .tempdir_in(base)
            .expect("create tempdir")
    }

    #[derive(Clone, Copy, Default)]
    struct RawProtoBytesCodec;

    #[derive(Clone, Copy, Default)]
    struct RawProtoBytesEncoder;

    #[derive(Clone, Copy, Default)]
    struct RawProtoBytesDecoder;

    impl Encoder for RawProtoBytesEncoder {
        type Item = Vec<u8>;
        type Error = tonic::Status;

        fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
            dst.put_slice(&item);
            Ok(())
        }
    }

    impl Decoder for RawProtoBytesDecoder {
        type Item = Vec<u8>;
        type Error = tonic::Status;

        fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
            let len = src.remaining();
            let mut out = vec![0u8; len];
            src.copy_to_slice(&mut out);
            Ok(Some(out))
        }
    }

    impl Codec for RawProtoBytesCodec {
        type Encode = Vec<u8>;
        type Decode = Vec<u8>;
        type Encoder = RawProtoBytesEncoder;
        type Decoder = RawProtoBytesDecoder;

        fn encoder(&mut self) -> Self::Encoder {
            RawProtoBytesEncoder
        }

        fn decoder(&mut self) -> Self::Decoder {
            RawProtoBytesDecoder
        }
    }

    async fn invoke_dynamic_grpc(
        channel: tonic::transport::Channel,
        path_str: &str,
        server_streaming: bool,
    ) -> tonic::Code {
        let mut grpc = tonic::client::Grpc::new(channel);
        grpc.ready().await.expect("gRPC channel ready");
        let path = path_str
            .parse::<http::uri::PathAndQuery>()
            .expect("valid gRPC PathAndQuery");
        if server_streaming {
            match grpc
                .server_streaming(tonic::Request::new(Vec::new()), path, RawProtoBytesCodec)
                .await
            {
                Ok(resp) => {
                    let mut stream = resp.into_inner();
                    loop {
                        match stream.message().await {
                            Ok(Some(_)) => continue,
                            Ok(None) => return tonic::Code::Ok,
                            Err(status) => return status.code(),
                        }
                    }
                }
                Err(status) => status.code(),
            }
        } else {
            match grpc
                .unary(tonic::Request::new(Vec::new()), path, RawProtoBytesCodec)
                .await
            {
                Ok(_) => tonic::Code::Ok,
                Err(status) => status.code(),
            }
        }
    }

    #[tokio::test]
    async fn zero_unimplemented_descriptor_test_all_27_rpcs_across_4_services() {
        let tmp = make_isolated_tempdir("jj-admin-desc-");
        let desc_out = tmp.path().join("jjserver_descriptors.pb");

        let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let proto_root = manifest_dir.parent().expect("jj-server root").join("proto");
        let proto_files = [
            "jjserver/v1/workspaces.proto",
            "jjserver/v1/admin.proto",
            "commit_store/backend.proto",
            "commit_store/op_store.proto",
        ];
        for rel in proto_files {
            assert!(
                proto_root.join(rel).exists(),
                "expected proto file {:?}",
                proto_root.join(rel)
            );
        }

        let protoc_out = Command::new("protoc")
            .arg(format!("--descriptor_set_out={}", desc_out.display()))
            .arg("-I")
            .arg(&proto_root)
            .args(proto_files)
            .output()
            .expect("run protoc to compile FileDescriptorSet");
        assert!(
            protoc_out.status.success(),
            "protoc failed: {}",
            String::from_utf8_lossy(&protoc_out.stderr)
        );

        let desc_bytes = std::fs::read(&desc_out).expect("read compiled FileDescriptorSet");
        let fds = FileDescriptorSet::decode(desc_bytes.as_slice())
            .expect("decode prost_types::FileDescriptorSet");

        let mut discovered_services = BTreeSet::new();
        let mut discovered_rpcs = Vec::new();
        for file in &fds.file {
            let pkg = file.package.as_deref().unwrap_or("");
            for svc in &file.service {
                let svc_name = svc.name.as_deref().expect("service name");
                let full_svc = if pkg.is_empty() {
                    svc_name.to_string()
                } else {
                    format!("{pkg}.{svc_name}")
                };
                discovered_services.insert(full_svc.clone());
                for method in &svc.method {
                    let method_name = method.name.as_deref().expect("method name");
                    let server_streaming = method.server_streaming.unwrap_or(false);
                    discovered_rpcs.push((
                        full_svc.clone(),
                        method_name.to_string(),
                        server_streaming,
                    ));
                }
            }
        }

        let expected_services: BTreeSet<String> = [
            "jjserver.v1.Workspaces",
            "jjserver.v1.Admin",
            "commit_store.backend.BackendService",
            "commit_store.op_store.OpStoreService",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        assert_eq!(discovered_services, expected_services);
        assert_eq!(
            discovered_rpcs.len(),
            27,
            "expected all 27 RPCs across all 4 services, got: {discovered_rpcs:?}"
        );

        let cfg = ServerConfig {
            index_cache_dir: Some(tmp.path().join("idx")),
            ..ServerConfig::default()
        };
        let harness = TestServerHarness::spawn(cfg).await.expect("spawn harness");
        let data_channel = tonic::transport::Endpoint::from_shared(harness.data_endpoint())
            .unwrap()
            .connect()
            .await
            .expect("connect data channel");
        let admin_channel = tonic::transport::Endpoint::from_shared(harness.admin_endpoint())
            .unwrap()
            .connect()
            .await
            .expect("connect admin channel");

        // Negative control: verify an unknown RPC DOES return Code::Unimplemented (12)
        let neg_code = invoke_dynamic_grpc(
            admin_channel.clone(),
            "/jjserver.v1.Admin/NonExistentProbeMethod",
            false,
        )
        .await;
        assert_eq!(neg_code, tonic::Code::Unimplemented);
        assert_eq!(i32::from(neg_code), 12);

        for (full_svc, method_name, server_streaming) in &discovered_rpcs {
            let full_path = format!("/{full_svc}/{method_name}");
            let channel = if full_svc == "jjserver.v1.Admin" {
                admin_channel.clone()
            } else {
                data_channel.clone()
            };
            let code = invoke_dynamic_grpc(channel, &full_path, *server_streaming).await;
            assert_ne!(
                code,
                tonic::Code::Unimplemented,
                "RPC {full_path} returned Unimplemented (grpc-status == 12)!"
            );
            assert_ne!(
                i32::from(code),
                12,
                "RPC {full_path} returned grpc-status 12!"
            );
        }
    }

    #[tokio::test]
    async fn admin_rpcs_and_statz_end_to_end_behavior() {
        let tmp = make_isolated_tempdir("jj-admin-e2e-");
        let cfg = ServerConfig {
            index_cache_dir: Some(tmp.path().join("idx")),
            ..ServerConfig::default()
        };
        let harness = TestServerHarness::spawn(cfg).await.expect("spawn harness");
        let mut admin = AdminClient::connect(harness.admin_endpoint())
            .await
            .expect("connect admin");
        let mut backend = BackendServiceClient::connect(harness.data_endpoint())
            .await
            .expect("connect data");

        // 1. RegisterProject validation, idempotency, and conflicting format rejection
        assert_eq!(
            admin
                .register_project(RegisterProjectRequest {
                    project_id: "".into(),
                    object_format: ProtoObjectFormat::Sha1 as i32,
                })
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            admin
                .register_project(RegisterProjectRequest {
                    project_id: "bad/slash".into(),
                    object_format: ProtoObjectFormat::Sha1 as i32,
                })
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );

        let first_reg = admin
            .register_project(RegisterProjectRequest {
                project_id: "default".into(),
                object_format: ProtoObjectFormat::Sha1 as i32,
            })
            .await
            .expect("register default project")
            .into_inner();
        assert!(first_reg.created);
        assert_eq!(first_reg.object_format, ProtoObjectFormat::Sha1 as i32);
        assert!(first_reg.created_at_unix_ms > 0);

        let second_reg = admin
            .register_project(RegisterProjectRequest {
                project_id: "default".into(),
                object_format: ProtoObjectFormat::Sha1 as i32,
            })
            .await
            .expect("idempotent re-register")
            .into_inner();
        assert!(!second_reg.created);
        assert_eq!(second_reg.created_at_unix_ms, first_reg.created_at_unix_ms);

        assert_eq!(
            admin
                .register_project(RegisterProjectRequest {
                    project_id: "default".into(),
                    object_format: ProtoObjectFormat::Sha256 as i32,
                })
                .await
                .unwrap_err()
                .code(),
            tonic::Code::AlreadyExists
        );

        // Register a SHA-256 project as well
        let sha256_reg = admin
            .register_project(RegisterProjectRequest {
                project_id: "sha256-proj".into(),
                object_format: ProtoObjectFormat::Sha256 as i32,
            })
            .await
            .expect("register sha256 project")
            .into_inner();
        assert!(sha256_reg.created);

        // 2. Write a blob + commit + active workspace in `default`, verify MirrorTree, GetStats &
        //    GET /statz
        let repo = backend
            .register_repository(RegisterRepositoryRequest {
                name: Some("task-repo-1".into()),
            })
            .await
            .unwrap()
            .into_inner();
        let file_resp = backend
            .write_file(WriteFileRequest {
                repo_id: repo.repo_id.clone(),
                content: b"shared project blob".to_vec(),
            })
            .await
            .unwrap()
            .into_inner();

        let empty_tree = empty_tree_id_bytes(ProjectFormat::Sha1);
        let commit_resp = backend
            .write_commit(WriteCommitRequest {
                repo_id: repo.repo_id.clone(),
                commit: Some(Commit {
                    commit_id: Vec::new(),
                    change_id: vec![0xab; 16],
                    parent_commit_ids: Vec::new(),
                    root_tree_id: vec![empty_tree.clone()],
                    description: "test commit".into(),
                    author: Some(Signature {
                        name: "Agent".into(),
                        email: "agent@jjserver.local".into(),
                        timestamp: Some(Timestamp {
                            millis_since_epoch: 1_700_000_000_000,
                            tz_offset: 0,
                        }),
                    }),
                    committer: Some(Signature {
                        name: "Agent".into(),
                        email: "agent@jjserver.local".into(),
                        timestamp: Some(Timestamp {
                            millis_since_epoch: 1_700_000_000_000,
                            tz_offset: 0,
                        }),
                    }),
                    ..Default::default()
                }),
            })
            .await
            .unwrap()
            .into_inner();
        let commit_hex = hex::encode(&commit_resp.commit_id);

        harness
            .state
            .stores
            .workspaces
            .upsert_workspace_state(&WcStateRecord {
                wc_key: compute_wc_key("task-repo-1/default"),
                workspace_id: "task-repo-1/default".into(),
                project_id: "default".into(),
                repo_id: repo.repo_id.clone(),
                workspace_name: "default".into(),
                wc_commit_id: commit_resp.commit_id.clone(),
                at_op_id: ROOT_OPERATION_ID_BYTES.to_vec(),
                applied_seq: 0,
                owner_sub: "actor/ns/a1".into(),
                owner_uid: Some("u1".into()),
                updated_at_unix_ms: 1_700_000_000_000,
            })
            .await
            .unwrap();
        harness.state.metrics.record_cas_mirror_dropped(2);

        // MirrorTree validation & execution
        assert_eq!(
            admin
                .mirror_tree(MirrorTreeRequest {
                    project_id: "default".into(),
                    commit_id: "not-hex".into(),
                })
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
        let mirror_resp = admin
            .mirror_tree(MirrorTreeRequest {
                project_id: "default".into(),
                commit_id: commit_hex,
            })
            .await
            .expect("MirrorTree succeeds")
            .into_inner();
        assert_eq!(mirror_resp.tree_id, hex::encode(&empty_tree));

        // GetStats gRPC & GET /statz HTTP parity: raw WriteCommit updates db_commit_rows_*
        // without inflating logical commits_per_second until a logical commit completes.
        let statz_before_logical: serde_json::Value =
            reqwest::get(format!("{}/statz", harness.admin_endpoint()))
                .await
                .expect("GET /statz before logical commit")
                .json()
                .await
                .expect("parse /statz JSON before logical commit");
        assert_eq!(statz_before_logical["total_commits"], 1);
        assert_eq!(statz_before_logical["db_commit_rows_total"], 1);
        assert!(
            statz_before_logical["db_commit_rows_per_second"]
                .as_f64()
                .unwrap()
                > 0.0
        );
        assert_eq!(statz_before_logical["logical_commits_total"], 0);
        assert_eq!(statz_before_logical["commits_per_second"], 0.0);

        harness.state.metrics.record_logical_commit("default");

        let grpc_stats = admin
            .get_stats(GetStatsRequest {
                project_id: String::new(),
            })
            .await
            .expect("GetStats")
            .into_inner();
        assert_eq!(grpc_stats.total_commits, 1);
        assert!(grpc_stats.commits_per_second > 0.0);
        assert_eq!(grpc_stats.active_workspaces, 1);
        assert!(grpc_stats.rpc_p50_ms >= 0.0);
        assert!(grpc_stats.rpc_p95_ms >= grpc_stats.rpc_p50_ms);
        assert_eq!(grpc_stats.cas_mirror_dropped_total, 2);

        let statz_json: serde_json::Value =
            reqwest::get(format!("{}/statz", harness.admin_endpoint()))
                .await
                .expect("GET /statz")
                .json()
                .await
                .expect("parse /statz JSON");
        assert_eq!(statz_json["total_commits"], 1);
        assert_eq!(statz_json["db_commit_rows_total"], 1);
        assert!(statz_json["db_commit_rows_per_second"].as_f64().unwrap() > 0.0);
        assert_eq!(statz_json["logical_commits_total"], 1);
        assert!(statz_json["logical_commits_per_second"].as_f64().unwrap() > 0.0);
        assert!(statz_json["commits_per_second"].as_f64().unwrap() > 0.0);
        assert_eq!(statz_json["active_workspaces"], 1);
        assert!(statz_json["rpc_p50_ms"].as_f64().is_some());
        assert!(statz_json["rpc_p95_ms"].as_f64().is_some());
        assert!(statz_json["all_rpc_p50_ms"].as_f64().is_some());
        assert!(statz_json["all_rpc_p95_ms"].as_f64().is_some());
        assert_eq!(statz_json["cas_mirror_dropped_total"], 2);
        assert_eq!(statz_json["tree_reads_total"], 0);
        assert_eq!(statz_json["blob_reads_total"], 0);
        assert_eq!(statz_json["blob_bytes_served_total"], 0);

        // Project-scoped GetStats for empty `sha256-proj` returns 0 commits & 0 workspaces
        let sha256_stats = admin
            .get_stats(GetStatsRequest {
                project_id: "sha256-proj".into(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(sha256_stats.total_commits, 0);
        assert_eq!(sha256_stats.commits_per_second, 0.0);
        assert_eq!(sha256_stats.active_workspaces, 0);

        // 3. DeleteRepository removes repo & workspace mutable state while preserving shared
        //    project blobs
        let del_first = admin
            .delete_repository(DeleteRepositoryRequest {
                project_id: "default".into(),
                repo_id: repo.repo_id.clone(),
            })
            .await
            .expect("DeleteRepository")
            .into_inner();
        assert!(del_first.deleted);

        let del_second = admin
            .delete_repository(DeleteRepositoryRequest {
                project_id: "default".into(),
                repo_id: repo.repo_id.clone(),
            })
            .await
            .expect("DeleteRepository second call")
            .into_inner();
        assert!(!del_second.deleted);

        assert!(harness
            .state
            .stores
            .workspaces
            .get_workspace_state("task-repo-1/default")
            .await
            .unwrap()
            .is_none());
        let preserved_blob = harness
            .state
            .stores
            .objects
            .get_blob("default", &file_resp.file_id)
            .await
            .unwrap();
        assert_eq!(
            preserved_blob.as_deref(),
            Some(b"shared project blob".as_slice()),
            "DeleteRepository must preserve shared project objects"
        );
    }

    #[tokio::test]
    async fn live_sqlite_healthz_methods_grpc_health_drain_and_header_timeout() {
        use std::time::Duration;

        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        use tokio::net::{TcpListener, TcpStream};
        use tokio::sync::watch;
        use tonic_health::pb::health_check_response::ServingStatus as HealthServingStatus;
        use tonic_health::pb::health_client::HealthClient;
        use tonic_health::pb::HealthCheckRequest;

        use crate::config::{BlobStoreBackendKind, StoreBackendKind};
        use crate::{
            build_admin_app_with_health, serve_listener_with_graceful_shutdown, store,
            ListenerServeOptions,
        };

        let tmp = make_isolated_tempdir("jj-healthz-sqlite-");
        let cfg = ServerConfig {
            store_backend: StoreBackendKind::Sqlite,
            sqlite_path: Some(tmp.path().join("meta.db")),
            blob_store_backend: BlobStoreBackendKind::Local,
            blob_store_dir: Some(tmp.path().join("blobs")),
            index_cache_dir: Some(tmp.path().join("idx")),
            ..ServerConfig::default()
        };
        store::run_migrations(&cfg)
            .await
            .expect("apply SQLite schema");
        let harness = TestServerHarness::spawn(cfg)
            .await
            .expect("spawn live SQLite harness");

        let client = reqwest::Client::new();
        let healthz_url = format!("{}/healthz", harness.admin_endpoint());

        let get_resp = client.get(&healthz_url).send().await.expect("GET /healthz");
        assert_eq!(get_resp.status(), StatusCode::OK);
        assert_eq!(
            get_resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("application/json; charset=utf-8")
        );
        assert_eq!(
            get_resp.text().await.expect("read GET body"),
            r#"{"status":"ok"}"#
        );

        let head_resp = client
            .head(&healthz_url)
            .send()
            .await
            .expect("HEAD /healthz");
        assert_eq!(head_resp.status(), StatusCode::OK);
        assert_eq!(
            head_resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("application/json; charset=utf-8")
        );
        assert!(head_resp.bytes().await.expect("read HEAD body").is_empty());

        for req in [
            client.post(&healthz_url),
            client.put(&healthz_url),
            client.delete(&healthz_url),
        ] {
            let resp = req.send().await.expect("non-GET/HEAD /healthz");
            assert_eq!(resp.status(), StatusCode::METHOD_NOT_ALLOWED);
            assert_eq!(
                resp.headers()
                    .get(header::ALLOW)
                    .and_then(|v| v.to_str().ok()),
                Some("GET, HEAD")
            );
        }

        // Metadata ID bound enforced on Admin::RegisterProject (>256 bytes -> INVALID_ARGUMENT).
        let mut admin = AdminClient::connect(harness.admin_endpoint())
            .await
            .expect("connect admin");
        let too_long_err = admin
            .register_project(RegisterProjectRequest {
                project_id: "p".repeat(limits::MAX_METADATA_ID_LEN + 1),
                object_format: ProtoObjectFormat::Sha1 as i32,
            })
            .await
            .unwrap_err();
        assert_eq!(too_long_err.code(), tonic::Code::InvalidArgument);

        // Single tonic-health reporter flips both "" and jjserver.v1.Admin to NotServing.
        let admin_channel = tonic::transport::Endpoint::from_shared(harness.admin_endpoint())
            .expect("valid admin URI")
            .connect()
            .await
            .expect("connect admin channel");
        let mut health = HealthClient::new(admin_channel);
        for svc in ["", "jjserver.v1.Admin"] {
            let status = health
                .check(HealthCheckRequest {
                    service: svc.to_string(),
                })
                .await
                .expect("health check serving")
                .into_inner()
                .status;
            assert_eq!(status, HealthServingStatus::Serving as i32);
        }
        let mut reporter = harness.admin_health_reporter();
        mark_admin_not_serving(&mut reporter).await;
        for svc in ["", "jjserver.v1.Admin"] {
            let status = health
                .check(HealthCheckRequest {
                    service: svc.to_string(),
                })
                .await
                .expect("health check not serving")
                .into_inner()
                .status;
            assert_eq!(status, HealthServingStatus::NotServing as i32);
        }

        // Verify admin HTTP/1 header read timeout closes both 0-byte and partial-header stalls.
        let (short_app, _short_reporter) = build_admin_app_with_health(harness.state.clone()).await;
        let short_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind temp listener");
        let short_addr = short_listener.local_addr().expect("local_addr");
        let (stop_tx, stop_rx) = watch::channel(false);
        let short_opts = ListenerServeOptions {
            http1_header_read_timeout: Some(Duration::from_millis(150)),
            ..ListenerServeOptions::admin_defaults()
        };
        let short_task = tokio::spawn(serve_listener_with_graceful_shutdown(
            short_listener,
            short_app,
            short_opts,
            stop_rx,
            Duration::from_secs(2),
        ));

        let mut silent = TcpStream::connect(short_addr)
            .await
            .expect("connect silent client");
        let mut buf = [0u8; 16];
        match tokio::time::timeout(Duration::from_secs(2), silent.read(&mut buf))
            .await
            .expect("silent client must be timed out")
        {
            Ok(0) => {}
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => {}
            other => panic!("expected EOF/reset on stalled 0-byte connection, got {other:?}"),
        }

        let mut partial = TcpStream::connect(short_addr)
            .await
            .expect("connect partial client");
        partial
            .write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\n")
            .await
            .expect("write partial headers");
        match tokio::time::timeout(Duration::from_secs(2), partial.read(&mut buf))
            .await
            .expect("partial-header client must be timed out")
        {
            Ok(0) => {}
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => {}
            other => panic!("expected EOF/reset after HTTP/1 header read timeout, got {other:?}"),
        }

        let _ = stop_tx.send(true);
        short_task
            .await
            .expect("join short server")
            .expect("short server ok");
        harness.shutdown(Duration::from_secs(5)).await;
    }

    #[tokio::test]
    async fn live_postgres_healthz_200_503_and_sigterm_drain() {
        use std::time::Duration;

        use tokio::net::TcpListener;
        use tonic_health::pb::health_check_response::ServingStatus as HealthServingStatus;
        use tonic_health::pb::health_client::HealthClient;
        use tonic_health::pb::HealthCheckRequest;

        use crate::config::{BlobStoreBackendKind, StoreBackendKind};

        let non_empty_env = |key: &str| -> Option<String> {
            std::env::var(key)
                .ok()
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        let Some(dsn) = non_empty_env("TEST_DATABASE_URL") else {
            eprintln!(
                "skipping live_postgres_healthz_200_503_and_sigterm_drain: TEST_DATABASE_URL not set"
            );
            return;
        };

        let tmp = make_isolated_tempdir("jj-healthz-pg-");
        let mut cfg = ServerConfig {
            store_backend: StoreBackendKind::Postgres,
            database_url: Some(dsn.clone()),
            index_cache_dir: Some(tmp.path().join("idx")),
            ..ServerConfig::default()
        };
        if let Some(ep) = non_empty_env("TEST_BLOB_STORE_ENDPOINT") {
            cfg.blob_store_backend = BlobStoreBackendKind::S3;
            cfg.blob_store_endpoint = ep;
            if let Some(bucket) = non_empty_env("TEST_BLOB_STORE_BUCKET") {
                cfg.blob_store_bucket = bucket;
            }
            if let Some(ak) = non_empty_env("TEST_MINIO_ACCESS_KEY") {
                cfg.minio_access_key = ak;
            }
            if let Some(sk) = std::env::var("TEST_MINIO_SECRET_KEY")
                .ok()
                .filter(|s| !s.is_empty())
            {
                cfg.minio_secret_key = sk;
            }
        } else {
            cfg.blob_store_backend = BlobStoreBackendKind::Local;
            cfg.blob_store_dir = Some(tmp.path().join("blobs"));
        }

        // 1. Live PostgreSQL healthy probe: GET 200 JSON, HEAD 200 empty, POST 405 Allow.
        let harness = TestServerHarness::spawn(cfg.clone())
            .await
            .expect("spawn PG harness");
        let client = reqwest::Client::new();
        let ok_url = format!("{}/healthz", harness.admin_endpoint());

        let get_resp = client
            .get(&ok_url)
            .send()
            .await
            .expect("GET /healthz on live PG");
        assert_eq!(get_resp.status(), StatusCode::OK);
        assert_eq!(
            get_resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("application/json; charset=utf-8")
        );
        assert_eq!(
            get_resp.text().await.expect("GET body"),
            r#"{"status":"ok"}"#
        );

        let head_resp = client
            .head(&ok_url)
            .send()
            .await
            .expect("HEAD /healthz on live PG");
        assert_eq!(head_resp.status(), StatusCode::OK);
        assert!(head_resp.bytes().await.expect("HEAD body").is_empty());

        let post_resp = client
            .post(&ok_url)
            .send()
            .await
            .expect("POST /healthz on live PG");
        assert_eq!(post_resp.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(
            post_resp
                .headers()
                .get(header::ALLOW)
                .and_then(|v| v.to_str().ok()),
            Some("GET, HEAD")
        );
        harness.shutdown(Duration::from_secs(5)).await;

        // 2. Unreachable PostgreSQL port (real TCP ECONNREFUSED, no mock server) -> 503.
        let closed_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ephemeral port");
        let closed_port = closed_listener.local_addr().expect("local_addr").port();
        drop(closed_listener);

        let mut bad_cfg = cfg;
        bad_cfg.database_url = Some(format!(
            "postgres://postgres@127.0.0.1:{closed_port}/jjserver?sslmode=disable"
        ));
        let unhealthy = TestServerHarness::spawn(bad_cfg)
            .await
            .expect("spawn unreachable-PG harness");
        let bad_url = format!("{}/healthz", unhealthy.admin_endpoint());

        let bad_get = client
            .get(&bad_url)
            .send()
            .await
            .expect("GET /healthz on closed PG");
        assert_eq!(bad_get.status(), StatusCode::SERVICE_UNAVAILABLE);
        let bad_head = client
            .head(&bad_url)
            .send()
            .await
            .expect("HEAD /healthz on closed PG");
        assert_eq!(bad_head.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(bad_head.bytes().await.expect("HEAD 503 body").is_empty());
        unhealthy.shutdown(Duration::from_secs(5)).await;

        // 3. Optional real jj-server process SIGTERM drain verification when TEST_JJ_SERVER_BIN is
        //    set.
        if let Some(bin) = non_empty_env("TEST_JJ_SERVER_BIN") {
            let l1 = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("reserve grpc port");
            let grpc_port = l1.local_addr().expect("grpc local_addr").port();
            let l2 = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("reserve admin port");
            let admin_port = l2.local_addr().expect("admin local_addr").port();
            drop(l1);
            drop(l2);

            let mut cmd = tokio::process::Command::new(&bin);
            cmd.kill_on_drop(true)
                .env("JJ_SERVER_HOST", "127.0.0.1")
                .env("JJ_SERVER_GRPC_PORT", grpc_port.to_string())
                .env("JJ_SERVER_ADMIN_PORT", admin_port.to_string())
                .env("JJ_SERVER_STORE", "postgres")
                .env("DATABASE_URL", &dsn)
                .env("JJ_SERVER_AUTH_MODE", "strict")
                .env("JJ_SERVER_INDEX_DIR", tmp.path().join("bin-idx"));
            if let Some(ep) = non_empty_env("TEST_BLOB_STORE_ENDPOINT") {
                cmd.env("BLOB_STORE_BACKEND", "s3")
                    .env("BLOB_STORE_ENDPOINT", ep);
                if let Some(b) = non_empty_env("TEST_BLOB_STORE_BUCKET") {
                    cmd.env("BLOB_STORE_BUCKET", b);
                }
                if let Some(ak) = non_empty_env("TEST_MINIO_ACCESS_KEY") {
                    cmd.env("MINIO_ACCESS_KEY", ak);
                }
                if let Some(sk) = std::env::var("TEST_MINIO_SECRET_KEY")
                    .ok()
                    .filter(|s| !s.is_empty())
                {
                    cmd.env("MINIO_SECRET_KEY", sk);
                }
            } else {
                cmd.env("BLOB_STORE_BACKEND", "local")
                    .env("BLOB_STORE_DIR", tmp.path().join("bin-blobs"));
            }

            let mut child = cmd.spawn().expect("spawn real jj-server binary");
            let pid = child.id().expect("child pid");
            let bin_admin = format!("http://127.0.0.1:{admin_port}");
            let bin_healthz = format!("{bin_admin}/healthz");

            let mut ready = false;
            for _ in 0..50 {
                if client
                    .get(&bin_healthz)
                    .send()
                    .await
                    .is_ok_and(|r| r.status() == StatusCode::OK)
                {
                    ready = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            assert!(
                ready,
                "spawned jj-server failed to become healthy on {bin_healthz}"
            );

            let ch = tonic::transport::Endpoint::from_shared(bin_admin)
                .expect("valid bin admin URI")
                .connect()
                .await
                .expect("connect bin admin");
            let mut health = HealthClient::new(ch);
            let mut watch_stream = health
                .watch(HealthCheckRequest {
                    service: String::new(),
                })
                .await
                .expect("open Health/Watch")
                .into_inner();
            let first = watch_stream
                .message()
                .await
                .expect("first Watch frame")
                .expect("initial Serving");
            assert_eq!(first.status, HealthServingStatus::Serving as i32);

            let kill_status = Command::new("kill")
                .args(["-TERM", &pid.to_string()])
                .status()
                .expect("send SIGTERM");
            assert!(kill_status.success(), "kill -TERM failed");

            // tonic-health's Watch yields the current status via borrow() without marking the
            // startup set_service_status version seen, so one extra Serving frame can precede
            // the SIGTERM NotServing transition.
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let frame = watch_stream
                        .message()
                        .await
                        .expect("Watch stream status")
                        .expect("NotServing Watch frame before stream end");
                    if frame.status == HealthServingStatus::NotServing as i32 {
                        break;
                    }
                    assert_eq!(
                        frame.status,
                        HealthServingStatus::Serving as i32,
                        "unexpected Watch status while waiting for NotServing"
                    );
                }
            })
            .await
            .expect("NotServing Watch frame on SIGTERM");
            drop(watch_stream);
            drop(health);

            let exit = tokio::time::timeout(Duration::from_secs(15), child.wait())
                .await
                .expect("jj-server must exit within 15s drain budget")
                .expect("wait on jj-server");
            assert_eq!(
                exit.code(),
                Some(0),
                "expected clean exit code 0 after SIGTERM"
            );
        }
    }
}
