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

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use jj_server_operator_api::{JjRepository, JjRepositoryStatus, JjServer, ObjectFormat};
use jj_server_operator_manifests::{
    build_jj_repository, builds_address, server_admin_address, server_endpoint, BuildOptions,
    ANNOTATION_BASE_COMMIT_ID, DEFAULT_NAMESPACE,
};
use jj_server_operator_seed::grpc::{connect_admin, connect_builds, connect_workspaces};
use jj_server_operator_seed::ImportResult;
use jjserver_proto::jjserver::build::v1::WarmRequest;
use jjserver_proto::jjserver::v1::{
    CheckoutRequest, DeleteRepositoryRequest, ObjectFormat as ProtoObjectFormat,
    RegisterProjectRequest,
};
use k8s_openapi::api::batch::v1::Job;
use kube::runtime::controller::Action;
use kube::{Api, Client};
use serde_json::Value;
use tracing::warn;

use crate::config::DEFAULT_TOKEN_FILE;
use crate::controller::common::{
    ensure_finalizer, extract_pod_termination_message, is_job_failed, is_not_found,
    patch_status_value, reconcile_cron_job, reconcile_job, remove_finalizer, set_triple_conditions,
    ConditionSpec, ReconcileError, CONDITION_FALSE, CONDITION_TRUE, FINALIZER_NAME,
};
use crate::metrics::OperatorMetrics;

/// Transport abstraction for `jj-server` (`Admin`, `Workspaces`) and `bazel-build` (`Builds`) RPCs.
#[async_trait]
pub trait RepoRpcClients: Send + Sync {
    async fn register_project(
        &self,
        admin_addr: &str,
        project_id: &str,
        object_format: ObjectFormat,
    ) -> Result<(), String>;

    async fn delete_repository(
        &self,
        admin_addr: &str,
        project_id: &str,
        repo_id: &str,
    ) -> Result<(), String>;

    async fn checkout_commit(
        &self,
        server_addr: &str,
        project_id: &str,
        repo_id: &str,
        rev: &str,
    ) -> Result<Option<String>, String>;

    async fn warm_build(
        &self,
        builds_addr: &str,
        project_id: &str,
        base_commit_id: &str,
        targets: Vec<String>,
    ) -> Result<String, String>;
}

/// Production Tonic gRPC implementation authenticated with a projected ServiceAccount token file.
#[derive(Debug, Clone)]
pub struct TonicRepoRpcClients {
    token_file: String,
    rpc_timeout: Duration,
}

impl TonicRepoRpcClients {
    pub fn new(token_file: impl Into<String>) -> Self {
        let raw = token_file.into();
        let token_file = if raw.trim().is_empty() {
            DEFAULT_TOKEN_FILE.to_string()
        } else {
            raw.trim().to_string()
        };
        Self {
            token_file,
            rpc_timeout: Duration::from_secs(30),
        }
    }
}

#[async_trait]
impl RepoRpcClients for TonicRepoRpcClients {
    async fn register_project(
        &self,
        admin_addr: &str,
        project_id: &str,
        object_format: ObjectFormat,
    ) -> Result<(), String> {
        let mut client = connect_admin(admin_addr, Some(&self.token_file))
            .await
            .map_err(|e| format!("dialing Admin {admin_addr}: {e:#}"))?;
        let mut req = tonic::Request::new(RegisterProjectRequest {
            project_id: project_id.to_string(),
            object_format: proto_object_format(object_format).into(),
        });
        req.set_timeout(self.rpc_timeout);
        client
            .register_project(req)
            .await
            .map_err(|s| format!("RegisterProject RPC failed: {s}"))?;
        Ok(())
    }

    async fn delete_repository(
        &self,
        admin_addr: &str,
        project_id: &str,
        repo_id: &str,
    ) -> Result<(), String> {
        let mut client = connect_admin(admin_addr, Some(&self.token_file))
            .await
            .map_err(|e| format!("dialing Admin {admin_addr}: {e:#}"))?;
        let mut req = tonic::Request::new(DeleteRepositoryRequest {
            project_id: project_id.to_string(),
            repo_id: repo_id.to_string(),
        });
        req.set_timeout(Duration::from_secs(5));
        match client.delete_repository(req).await {
            Ok(_) => Ok(()),
            Err(status)
                if matches!(
                    status.code(),
                    tonic::Code::NotFound | tonic::Code::Unavailable
                ) =>
            {
                Ok(())
            }
            Err(status) => Err(format!("DeleteRepository RPC failed: {status}")),
        }
    }

    async fn checkout_commit(
        &self,
        server_addr: &str,
        project_id: &str,
        repo_id: &str,
        rev: &str,
    ) -> Result<Option<String>, String> {
        let mut client = connect_workspaces(server_addr, Some(&self.token_file))
            .await
            .map_err(|e| format!("dialing Workspaces {server_addr}: {e:#}"))?;
        let mut req = tonic::Request::new(CheckoutRequest {
            project_id: project_id.to_string(),
            repo_id: repo_id.to_string(),
            from_tree_id: String::new(),
            to_commit_id: rev.to_string(),
        });
        req.set_timeout(self.rpc_timeout);
        let resp = client
            .checkout(req)
            .await
            .map_err(|s| format!("Checkout RPC failed: {s}"))?
            .into_inner();
        let cid = resp.commit_id.trim().to_string();
        if cid.is_empty() {
            Ok(None)
        } else {
            Ok(Some(cid))
        }
    }

    async fn warm_build(
        &self,
        builds_addr: &str,
        project_id: &str,
        base_commit_id: &str,
        targets: Vec<String>,
    ) -> Result<String, String> {
        let mut client = connect_builds(builds_addr, Some(&self.token_file))
            .await
            .map_err(|e| format!("dialing Builds {builds_addr}: {e:#}"))?;
        let mut req = tonic::Request::new(WarmRequest {
            project_id: project_id.to_string(),
            base_commit_id: base_commit_id.to_string(),
            targets,
        });
        req.set_timeout(Duration::from_secs(600));
        let resp = client
            .warm(req)
            .await
            .map_err(|s| format!("Warm RPC failed: {s}"))?
            .into_inner();
        Ok(resp.warm_tag.trim().to_string())
    }
}

/// Reconciles `JjRepository` custom resources: registers projects via `Admin`, manages the
/// offline seed `Job` and task-repo GC `CronJob`, extracts `baseCommitId`, and triggers
/// `Builds::Warm` when Bazel is enabled.
#[derive(Clone)]
pub struct JjRepositoryReconciler {
    pub client: Client,
    pub operator_image: String,
    pub build_options: BuildOptions,
    pub rpc: Arc<dyn RepoRpcClients>,
    pub metrics: Arc<OperatorMetrics>,
    pub verify_server_ref: bool,
}

impl JjRepositoryReconciler {
    pub fn new(
        client: Client,
        operator_image: impl Into<String>,
        token_file: impl Into<String>,
        build_options: BuildOptions,
        metrics: Arc<OperatorMetrics>,
    ) -> Self {
        Self {
            client,
            operator_image: operator_image.into(),
            build_options,
            rpc: Arc::new(TonicRepoRpcClients::new(token_file)),
            metrics,
            verify_server_ref: true,
        }
    }

    pub fn with_rpc(
        client: Client,
        operator_image: impl Into<String>,
        build_options: BuildOptions,
        rpc: Arc<dyn RepoRpcClients>,
        metrics: Arc<OperatorMetrics>,
        verify_server_ref: bool,
    ) -> Self {
        Self {
            client,
            operator_image: operator_image.into(),
            build_options,
            rpc,
            metrics,
            verify_server_ref,
        }
    }

    /// Reconciles a `JjRepository` object by namespace and name.
    pub async fn reconcile_by_name(
        &self,
        namespace: &str,
        name: &str,
    ) -> Result<Action, ReconcileError> {
        let api: Api<JjRepository> = Api::namespaced(self.client.clone(), namespace);
        let repo = match api.get(name).await {
            Ok(obj) => obj,
            Err(err) if is_not_found(&err) => return Ok(Action::await_change()),
            Err(err) => {
                self.metrics.record_reconcile("jjrepository", false);
                return Err(err.into());
            }
        };
        let res = self.reconcile_obj(repo).await;
        self.metrics.record_reconcile("jjrepository", res.is_ok());
        res
    }

    /// Reconciles an already-fetched `JjRepository` object (called by `kube::runtime::Controller`).
    pub async fn reconcile_obj(&self, mut repo: JjRepository) -> Result<Action, ReconcileError> {
        let ns = repo
            .metadata
            .namespace
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_NAMESPACE)
            .to_string();
        let name = repo.metadata.name.clone().unwrap_or_default();
        let api: Api<JjRepository> = Api::namespaced(self.client.clone(), &ns);

        if repo.metadata.deletion_timestamp.is_some() {
            if !repo.spec.project_id.is_empty() && !repo.spec.integration_repo_id.is_empty() {
                let admin_addr = server_admin_address(&repo.spec.server_ref.name, &ns);
                match tokio::time::timeout(
                    Duration::from_secs(5),
                    self.rpc.delete_repository(
                        &admin_addr,
                        &repo.spec.project_id,
                        &repo.spec.integration_repo_id,
                    ),
                )
                .await
                {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => {
                        warn!(repo = %name, error = %err, "best-effort DeleteRepository failed during finalization");
                    }
                    Err(err) => {
                        warn!(repo = %name, error = %err, "best-effort DeleteRepository timed out during finalization");
                    }
                }
            }
            remove_finalizer(&api, &mut repo, FINALIZER_NAME).await?;
            return Ok(Action::await_change());
        }

        ensure_finalizer(&api, &mut repo, FINALIZER_NAME).await?;

        if self.verify_server_ref && !repo.spec.server_ref.name.is_empty() {
            let srv_api: Api<JjServer> = Api::namespaced(self.client.clone(), &ns);
            match srv_api.get(&repo.spec.server_ref.name).await {
                Ok(_) => {}
                Err(err) if is_not_found(&err) => {
                    let status = repo.status.get_or_insert_with(JjRepositoryStatus::default);
                    status.observed_generation = repo.metadata.generation;
                    let msg = format!(
                        "Waiting for referenced JjServer {:?}",
                        repo.spec.server_ref.name
                    );
                    set_triple_conditions(
                        &mut status.conditions,
                        repo.metadata.generation,
                        ConditionSpec::new(CONDITION_FALSE, "WaitingForJjServer", &msg),
                        ConditionSpec::new(CONDITION_TRUE, "WaitingForJjServer", &msg),
                        ConditionSpec::new(CONDITION_FALSE, "Healthy", "No errors"),
                    );
                    patch_repo_status(&api, &name, status).await?;
                    return Ok(Action::requeue(Duration::from_secs(5)));
                }
                Err(err) => return Err(err.into()),
            }
        }

        let admin_addr = server_admin_address(&repo.spec.server_ref.name, &ns);
        if let Err(err) = self
            .rpc
            .register_project(&admin_addr, &repo.spec.project_id, repo.spec.object_format)
            .await
        {
            return self
                .mark_degraded(
                    &api,
                    &mut repo,
                    &name,
                    "RegisterProjectFailed",
                    &err,
                    Some(ReconcileError::Other(err.clone())),
                )
                .await;
        }

        let objs = build_jj_repository(&repo, &self.operator_image);
        if let Err(err) = reconcile_cron_job(&self.client, &repo, &objs.gc_cron_job).await {
            let msg = err.to_string();
            return self
                .mark_degraded(&api, &mut repo, &name, "GCCronJobFailed", &msg, Some(err))
                .await;
        }

        let mut seed_job: Option<Job> = None;
        let mut seed_terminating = false;
        if let Some(desired_seed) = &objs.seed_job {
            match reconcile_job(&self.client, &repo, desired_seed).await {
                Ok(rj) => {
                    if rj.recreated || rj.terminating {
                        let status = repo.status.get_or_insert_with(JjRepositoryStatus::default);
                        status.base_commit_id = None;
                        status.warm_tag = None;
                    }
                    seed_terminating = rj.terminating;
                    seed_job = Some(rj.job);
                }
                Err(err) => {
                    let msg = err.to_string();
                    return self
                        .mark_degraded(&api, &mut repo, &name, "SeedJobFailed", &msg, Some(err))
                        .await;
                }
            }
        }

        if !seed_terminating {
            let (seed_failed, seed_fail_msg) = is_job_failed(seed_job.as_ref());
            if seed_failed {
                return self
                    .mark_degraded(
                        &api,
                        &mut repo,
                        &name,
                        "SeedImportFailed",
                        &seed_fail_msg,
                        None,
                    )
                    .await;
            }
        }

        let mut base_commit_id = repo
            .status
            .as_ref()
            .and_then(|s| s.base_commit_id.as_deref())
            .map(str::trim)
            .unwrap_or("")
            .to_string();

        if let Some(job) = &seed_job {
            let succeeded = if seed_terminating {
                0
            } else {
                job.status.as_ref().and_then(|s| s.succeeded).unwrap_or(0)
            };
            if succeeded == 0 {
                let job_name = job.metadata.name.as_deref().unwrap_or("");
                let status = repo.status.get_or_insert_with(JjRepositoryStatus::default);
                status.observed_generation = repo.metadata.generation;
                let msg = if seed_terminating {
                    format!("Waiting for previous seed Job {job_name:?} to terminate")
                } else {
                    format!("Waiting for seed Job {job_name:?} to complete")
                };
                set_triple_conditions(
                    &mut status.conditions,
                    repo.metadata.generation,
                    ConditionSpec::new(CONDITION_FALSE, "Seeding", &msg),
                    ConditionSpec::new(CONDITION_TRUE, "Seeding", &msg),
                    ConditionSpec::new(CONDITION_FALSE, "Healthy", "No errors"),
                );
                patch_repo_status(&api, &name, status).await?;
                if seed_terminating {
                    return Ok(Action::requeue(Duration::from_secs(2)));
                }
                return Ok(Action::await_change());
            }

            if let Some(resolved) = self.resolve_seed_base_commit(&ns, &repo, job).await {
                base_commit_id = resolved;
            }
        }

        if !base_commit_id.is_empty() {
            let status = repo.status.get_or_insert_with(JjRepositoryStatus::default);
            status.base_commit_id = Some(base_commit_id.clone());
            status.integration_repo_id = Some(repo.spec.integration_repo_id.clone());
        }

        let current_warm = repo
            .status
            .as_ref()
            .and_then(|s| s.warm_tag.as_deref())
            .unwrap_or("");

        if !base_commit_id.is_empty()
            && self.build_options.bazel_enabled
            && !is_warm_tag_current(current_warm, &base_commit_id)
        {
            let builds_addr = builds_address(&ns);
            let targets = repo
                .spec
                .build
                .as_ref()
                .map(|b| b.warm_targets.clone())
                .unwrap_or_default();
            match self
                .rpc
                .warm_build(
                    &builds_addr,
                    &repo.spec.project_id,
                    &base_commit_id,
                    targets,
                )
                .await
            {
                Ok(tag) => {
                    let status = repo.status.get_or_insert_with(JjRepositoryStatus::default);
                    status.warm_tag = if tag.is_empty() { None } else { Some(tag) };
                }
                Err(err) => {
                    return self
                        .mark_degraded(
                            &api,
                            &mut repo,
                            &name,
                            "WarmBuildFailed",
                            &err,
                            Some(ReconcileError::Other(err.clone())),
                        )
                        .await;
                }
            }
        }

        let status = repo.status.get_or_insert_with(JjRepositoryStatus::default);
        status.observed_generation = repo.metadata.generation;

        let base_present = status
            .base_commit_id
            .as_deref()
            .is_some_and(|s| !s.is_empty());
        let warm_ready = !self.build_options.bazel_enabled
            || is_warm_tag_current(
                status.warm_tag.as_deref().unwrap_or(""),
                status.base_commit_id.as_deref().unwrap_or(""),
            );

        if base_present && warm_ready {
            let ready_msg = if self.build_options.bazel_enabled {
                "Project registered, seed imported, and warm builder tag ready"
            } else {
                "Project registered and seed imported"
            };
            set_triple_conditions(
                &mut status.conditions,
                repo.metadata.generation,
                ConditionSpec::new(CONDITION_TRUE, "Reconciled", ready_msg),
                ConditionSpec::new(CONDITION_FALSE, "RolloutComplete", "Repository ready"),
                ConditionSpec::new(CONDITION_FALSE, "Healthy", "No errors"),
            );
        } else {
            let msg = "Waiting for baseCommitId and warmTag";
            set_triple_conditions(
                &mut status.conditions,
                repo.metadata.generation,
                ConditionSpec::new(CONDITION_FALSE, "PendingSeedCommit", msg),
                ConditionSpec::new(CONDITION_TRUE, "PendingSeedCommit", msg),
                ConditionSpec::new(CONDITION_FALSE, "Healthy", "No errors"),
            );
        }

        patch_repo_status(&api, &name, status).await?;
        Ok(Action::await_change())
    }

    async fn resolve_seed_base_commit(
        &self,
        ns: &str,
        repo: &JjRepository,
        seed_job: &Job,
    ) -> Option<String> {
        if let Some(ann) = seed_job
            .metadata
            .annotations
            .as_ref()
            .and_then(|a| a.get(ANNOTATION_BASE_COMMIT_ID))
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        {
            return Some(ann.to_string());
        }

        let job_name = seed_job.metadata.name.as_deref().unwrap_or("");
        if let Some(term_msg) = extract_pod_termination_message(&self.client, ns, job_name).await {
            if let Ok(res) = serde_json::from_str::<ImportResult>(&term_msg) {
                let cid = res.base_commit_id.trim();
                if !cid.is_empty() {
                    return Some(cid.to_string());
                }
            }
            if is_hex_commit_id(&term_msg) {
                return Some(term_msg);
            }
        }

        let srv_addr = server_endpoint(&repo.spec.server_ref.name, ns);
        if let Ok(Some(cid)) = self
            .rpc
            .checkout_commit(
                &srv_addr,
                &repo.spec.project_id,
                &repo.spec.integration_repo_id,
                "main",
            )
            .await
        {
            let trimmed = cid.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }

        repo.status
            .as_ref()
            .and_then(|s| s.base_commit_id.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
    }

    async fn mark_degraded(
        &self,
        api: &Api<JjRepository>,
        repo: &mut JjRepository,
        name: &str,
        reason: &str,
        msg: &str,
        cause: Option<ReconcileError>,
    ) -> Result<Action, ReconcileError> {
        let status = repo.status.get_or_insert_with(JjRepositoryStatus::default);
        status.observed_generation = repo.metadata.generation;
        set_triple_conditions(
            &mut status.conditions,
            repo.metadata.generation,
            ConditionSpec::new(CONDITION_FALSE, reason, msg),
            ConditionSpec::new(CONDITION_FALSE, reason, msg),
            ConditionSpec::new(CONDITION_TRUE, reason, msg),
        );
        let _ = patch_repo_status(api, name, status).await;
        match cause {
            Some(err) => Err(err),
            None => Ok(Action::await_change()),
        }
    }
}

/// Patches `JjRepository.status` while emitting explicit JSON `null` for cleared `baseCommitId`
/// and `warmTag` fields so RFC 7386 merge patch removes stale status values.
async fn patch_repo_status(
    api: &Api<JjRepository>,
    name: &str,
    status: &JjRepositoryStatus,
) -> Result<(), ReconcileError> {
    let mut val = serde_json::to_value(status)?;
    if let Some(map) = val.as_object_mut() {
        if status.base_commit_id.is_none() {
            map.insert("baseCommitId".to_string(), Value::Null);
        }
        if status.warm_tag.is_none() {
            map.insert("warmTag".to_string(), Value::Null);
        }
    }
    patch_status_value(api, name, val).await
}

pub fn proto_object_format(fmt: ObjectFormat) -> ProtoObjectFormat {
    match fmt {
        ObjectFormat::Sha256 => ProtoObjectFormat::Sha256,
        ObjectFormat::Sha1 => ProtoObjectFormat::Sha1,
    }
}

/// Returns `true` when `warm_tag` starts with `"bazel-warm-<first 12 chars of base_commit_id>"`.
pub fn is_warm_tag_current(warm_tag: &str, base_commit_id: &str) -> bool {
    let warm_tag = warm_tag.trim();
    let base_commit_id = base_commit_id.trim();
    if warm_tag.is_empty() || base_commit_id.is_empty() {
        return false;
    }
    let prefix = if base_commit_id.len() > 12 {
        &base_commit_id[..12]
    } else {
        base_commit_id
    };
    warm_tag.starts_with(&format!("bazel-warm-{prefix}"))
}

/// Returns `true` for 40-hex (SHA-1) or 64-hex (SHA-256) Git commit digests.
pub fn is_hex_commit_id(s: &str) -> bool {
    (s.len() == 40 || s.len() == 64) && s.bytes().all(|b| b.is_ascii_hexdigit())
}
