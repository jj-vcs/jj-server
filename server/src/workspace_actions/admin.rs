// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! `jj_server.v1.Admin` control-plane service mapped onto existing project registration,
//! repository deletion, the `/statz` metrics snapshot, and what `GetServerInfo` reports: the
//! build, the protocol version, the limits and the metadata store's schema. `MirrorTree` is
//! UNIMPLEMENTED because jj-server has no remote execution CAS mirror.

use std::sync::Arc;

use jj_server_common::v1::admin_server::Admin;
use jj_server_common::v1::{
    DeleteRepositoryRequest, DeleteRepositoryResponse, GetServerInfoRequest, GetServerInfoResponse,
    GetStatsRequest, GetStatsResponse, MirrorTreeRequest, MirrorTreeResponse, ObjectFormat,
    RegisterProjectRequest, RegisterProjectResponse, ServerLimits,
};
use sha2::{Digest as _, Sha256};

use super::Inner;
use crate::backend::validate_identifier;

/// Largest Admin gRPC message, in bytes, whatever `--grpc-max-message-bytes` allows.
const ADMIN_MAX_MESSAGE_BYTES: usize = 4 * 1024 * 1024;

/// The largest Admin gRPC message for a server whose other services take `max_message_bytes`
/// (`--grpc-max-message-bytes`): 4 MiB, since the flag can't go below 64 MiB. Only a service built
/// directly, as in tests, can have a smaller cap.
pub fn admin_max_message_bytes(max_message_bytes: usize) -> usize {
    max_message_bytes.min(ADMIN_MAX_MESSAGE_BYTES)
}

/// What `Admin.GetServerInfo` reports about this process beyond its build and its gRPC message
/// cap (which comes from [`super::WorkspacesConfig`]): the metadata store and the file size
/// limit it was started with.
#[derive(Clone, Debug)]
pub struct ServerInfo {
    /// `memory`, `sqlite`, `postgres` or `spanner`.
    pub metadata_store: &'static str,
    /// The schema DDL file the metadata store was built with; `None` for the memory store.
    pub schema_ddl: Option<&'static str>,
    /// The largest file a write accepts, after the blob store's own cap.
    pub max_file_bytes: u64,
}

/// Lowercase hex SHA-256 of `ddl`, byte for byte: comments and whitespace count.
pub fn schema_digest(ddl: &str) -> String {
    hex::encode(Sha256::digest(ddl.as_bytes()))
}

/// `jj_server.v1.Admin` implementation sharing caches with [`super::JjServerWorkspacesService`].
#[derive(Clone)]
pub struct JjServerAdminService {
    inner: Arc<Inner>,
    info: Arc<ServerInfo>,
}

impl JjServerAdminService {
    pub(super) fn new(inner: Arc<Inner>, info: ServerInfo) -> Self {
        Self {
            inner,
            info: Arc::new(info),
        }
    }

    fn server_info(&self) -> GetServerInfoResponse {
        let as_u64 = |n: usize| n as u64;
        let max_message_bytes = self.inner.max_message_bytes;
        GetServerInfoResponse {
            build_commit: crate::BUILD_COMMIT.to_string(),
            server_name: "jj-server".to_string(),
            server_version: env!("CARGO_PKG_VERSION").to_string(),
            protocol_version: jj_server_common::PROTOCOL_VERSION,
            // RegisterProject and RegisterRepository refuse SHA-256 for now.
            object_formats: vec![ObjectFormat::Sha1 as i32],
            limits: Some(ServerLimits {
                max_message_bytes: as_u64(max_message_bytes),
                admin_max_message_bytes: as_u64(admin_max_message_bytes(max_message_bytes)),
                max_file_bytes: self.info.max_file_bytes,
                max_write_files_count: as_u64(jj_server_common::MAX_WRITE_FILES_COUNT),
                max_batch_file_bytes: as_u64(jj_server_common::MAX_BATCH_FILE_BYTES),
                max_batch_objects: as_u64(jj_server_common::MAX_BATCH_OBJECTS),
                max_repo_path_bytes: as_u64(jj_server_common::MAX_REPO_PATH_BYTES),
                max_inline_file_bytes: as_u64(super::MAX_INLINE_FILE_BYTES),
                max_inline_total_bytes: as_u64(super::MAX_INLINE_TOTAL_BYTES),
                max_inline_changes_count: as_u64(super::MAX_INLINE_CHANGES),
                max_repo_path_component_bytes: as_u64(
                    super::revset_eval::MAX_REPO_PATH_COMPONENT_BYTES,
                ),
            }),
            metadata_store: self.info.metadata_store.to_string(),
            expected_schema_digest: self.info.schema_ddl.map(schema_digest).unwrap_or_default(),
        }
    }
}

#[tonic::async_trait]
impl Admin for JjServerAdminService {
    async fn register_project(
        &self,
        request: tonic::Request<RegisterProjectRequest>,
    ) -> Result<tonic::Response<RegisterProjectResponse>, tonic::Status> {
        let store = self.inner.authorizer.authorize_write(&request)?;
        let req = request.into_inner();
        let project_id = req.project_id.trim().to_string();
        validate_identifier(&project_id, "project_id")?;
        match ObjectFormat::try_from(req.object_format) {
            Ok(ObjectFormat::Unspecified | ObjectFormat::Sha1) => {}
            Ok(ObjectFormat::Sha256) => {
                return Err(tonic::Status::unimplemented(
                    "SHA-256 projects are not yet implemented; only SHA-1 is supported",
                ));
            }
            Err(_) => {
                return Err(tonic::Status::invalid_argument(format!(
                    "unknown object_format value: {}",
                    req.object_format
                )));
            }
        }
        let existed = store.is_project_registered(&project_id).await?;
        // Also for a project that exists: the repeat changes nothing, and is audited as one.
        store.register_project(&project_id, None).await?;
        Ok(tonic::Response::new(RegisterProjectResponse {
            project_id,
            object_format: ObjectFormat::Sha1 as i32,
            created: !existed,
            created_at_unix_ms: 0,
        }))
    }

    async fn delete_repository(
        &self,
        request: tonic::Request<DeleteRepositoryRequest>,
    ) -> Result<tonic::Response<DeleteRepositoryResponse>, tonic::Status> {
        let store = self.inner.authorizer.authorize_write(&request)?;
        let remote_addr = request
            .remote_addr()
            .map_or_else(|| "unknown".to_string(), |addr| addr.to_string());
        let caller = store.caller_identity();
        let caller_kind = caller.map_or("unauthenticated", |c| c.kind().as_str());
        let caller_issuer = caller.and_then(|c| c.issuer());
        let caller_subject = caller.map(|c| c.subject());
        let caller_uid = caller.and_then(|c| c.actor_uid());
        let caller_principal = caller.and_then(|c| c.principal()).map(|p| p.encode());
        let caller_email = caller.and_then(|c| c.email());
        let caller_role = caller.map(|c| c.audit_role());
        let req = request.into_inner();
        let repo_id = req.repo_id.trim();
        validate_identifier(repo_id, "repo_id")?;
        let project_id = req.project_id.trim();
        let expected_project = if project_id.is_empty() {
            None
        } else {
            validate_identifier(project_id, "project_id")?;
            Some(project_id)
        };
        let delete_res: Result<
            (bool, Vec<String>, tokio::sync::OwnedMutexGuard<()>),
            tonic::Status,
        > = async {
            // Decide deletion before any lookup or lock, so refused calls cost nothing.
            store.ensure_repo_delete_authorized(repo_id).await?;
            if let Some(pid) = expected_project {
                store.check_project_access(pid)?;
            }
            // Resolve the project (and check ProjectAccessPolicy) before taking the repo write mutex.
            let pre_lock_project = match store
                .resolve_repo_project_or_absent(repo_id, "deleting a repository")
                .await
            {
                Ok(pid) => Some(pid),
                Err(crate::store::StoreError::RepoNotFound { .. }) => None,
                Err(err) => return Err(err.into()),
            };
            let guard = self.inner.repo_write_locks.lock_repo_write(repo_id).await?;
            // Re-resolve under the lock in case the repository was rebound while waiting.
            let post_lock_project = match store
                .resolve_repo_project_or_absent(repo_id, "deleting a repository")
                .await
            {
                Ok(pid) => Some(pid),
                Err(crate::store::StoreError::RepoNotFound { .. }) => None,
                Err(err) => return Err(err.into()),
            };
            let mut candidate_projects = Vec::new();
            for pid in post_lock_project
                .into_iter()
                .chain(pre_lock_project)
                .chain(expected_project.map(str::to_string))
            {
                if !candidate_projects.iter().any(|p| p == &pid) {
                    candidate_projects.push(pid);
                }
            }
            let deleted = store.delete_repository(repo_id, expected_project).await?;
            Ok((deleted, candidate_projects, guard))
        }
        .await;

        let (deleted, candidate_projects, guard) = match delete_res {
            Ok(outcome) => outcome,
            Err(status) => {
                if status.code() == tonic::Code::FailedPrecondition
                    && let Some(expected) = expected_project
                {
                    self.inner
                        .repo_cache
                        .invalidate_repo_projects(repo_id, &[expected]);
                }
                tracing::warn!(
                    target: "audit",
                    event = "delete_repository_rejected",
                    repo_id = %repo_id,
                    project_id = ?expected_project,
                    remote_addr = %remote_addr,
                    caller_kind = caller_kind,
                    caller_issuer = ?caller_issuer,
                    caller_subject = ?caller_subject,
                    caller_principal = ?caller_principal,
                    caller_email = ?caller_email,
                    caller_role = ?caller_role,
                    caller_uid = ?caller_uid,
                    code = ?status.code(),
                    error = %status.message(),
                    "Repository deletion rejected"
                );
                return Err(status);
            }
        };

        self.inner
            .cleanup_deleted_repo_locked(
                &guard,
                repo_id,
                deleted,
                expected_project,
                &candidate_projects,
            )
            .await;
        if deleted {
            self.inner.metrics.record_repository_deleted(repo_id);
        }
        drop(guard);
        tracing::warn!(
            target: "audit",
            event = "delete_repository",
            repo_id = %repo_id,
            project_id = ?expected_project,
            remote_addr = %remote_addr,
            caller_kind = caller_kind,
            caller_issuer = ?caller_issuer,
            caller_subject = ?caller_subject,
            caller_principal = ?caller_principal,
            caller_email = ?caller_email,
            caller_role = ?caller_role,
            caller_uid = ?caller_uid,
            existed = deleted,
            "Repository deleted"
        );
        Ok(tonic::Response::new(DeleteRepositoryResponse { deleted }))
    }

    async fn mirror_tree(
        &self,
        _request: tonic::Request<MirrorTreeRequest>,
    ) -> Result<tonic::Response<MirrorTreeResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "MirrorTree is not supported by jj-server: there is no remote execution CAS mirror",
        ))
    }

    async fn get_stats(
        &self,
        request: tonic::Request<GetStatsRequest>,
    ) -> Result<tonic::Response<GetStatsResponse>, tonic::Status> {
        super::reject_commit_scoped(&request)?;
        let snap = self.inner.metrics.snapshot();
        Ok(tonic::Response::new(GetStatsResponse {
            total_commits: snap.total_commits,
            commits_per_second: snap.commits_per_second,
            active_workspaces: snap.active_workspaces,
            rpc_p50_ms: snap.rpc_p50_ms,
            rpc_p95_ms: snap.rpc_p95_ms,
            cas_mirror_dropped_total: snap.cas_mirror_dropped_total,
        }))
    }

    async fn get_server_info(
        &self,
        request: tonic::Request<GetServerInfoRequest>,
    ) -> Result<tonic::Response<GetServerInfoResponse>, tonic::Status> {
        super::reject_commit_scoped(&request)?;
        Ok(tonic::Response::new(self.server_info()))
    }
}
