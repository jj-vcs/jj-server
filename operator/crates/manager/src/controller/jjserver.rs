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

use jj_server_operator_api::{JjServer, JjServerStatus};
use jj_server_operator_manifests::{
    build_jj_server_with_options, server_endpoint, BuildOptions, ANNOTATION_SCHEMA_VERSION,
    DEFAULT_NAMESPACE, DEFAULT_SCHEMA_VERSION,
};
use kube::runtime::controller::Action;
use kube::{Api, Client};

use crate::controller::common::{
    ensure_finalizer, is_job_failed, is_not_found, patch_status, reconcile_config_map,
    reconcile_deployment, reconcile_job, reconcile_network_policy, reconcile_pdb,
    reconcile_service, remove_finalizer, set_triple_conditions, ConditionSpec, ReconcileError,
    CONDITION_FALSE, CONDITION_TRUE, FINALIZER_NAME,
};
use crate::metrics::OperatorMetrics;

/// Reconciles `JjServer` custom resources into their workload ConfigMap, migration Job,
/// Deployment, Services, PDB, and NetworkPolicy.
#[derive(Clone)]
pub struct JjServerReconciler {
    pub client: Client,
    pub build_options: BuildOptions,
    pub metrics: Arc<OperatorMetrics>,
}

impl JjServerReconciler {
    pub fn new(client: Client, build_options: BuildOptions, metrics: Arc<OperatorMetrics>) -> Self {
        Self {
            client,
            build_options,
            metrics,
        }
    }

    /// Reconciles a `JjServer` object by namespace and name.
    pub async fn reconcile_by_name(
        &self,
        namespace: &str,
        name: &str,
    ) -> Result<Action, ReconcileError> {
        let api: Api<JjServer> = Api::namespaced(self.client.clone(), namespace);
        let srv = match api.get(name).await {
            Ok(obj) => obj,
            Err(err) if is_not_found(&err) => return Ok(Action::await_change()),
            Err(err) => {
                self.metrics.record_reconcile("jjserver", false);
                return Err(err.into());
            }
        };
        let res = self.reconcile_obj(srv).await;
        self.metrics.record_reconcile("jjserver", res.is_ok());
        res
    }

    /// Reconciles an already-fetched `JjServer` object (called by `kube::runtime::Controller`).
    pub async fn reconcile_obj(&self, mut srv: JjServer) -> Result<Action, ReconcileError> {
        let ns = srv
            .metadata
            .namespace
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_NAMESPACE)
            .to_string();
        let name = srv.metadata.name.clone().unwrap_or_default();
        let api: Api<JjServer> = Api::namespaced(self.client.clone(), &ns);

        if srv.metadata.deletion_timestamp.is_some() {
            remove_finalizer(&api, &mut srv, FINALIZER_NAME).await?;
            return Ok(Action::await_change());
        }

        ensure_finalizer(&api, &mut srv, FINALIZER_NAME).await?;

        let objs = match build_jj_server_with_options(&srv, &self.build_options) {
            Ok(objs) => objs,
            Err(err) => {
                let msg = err.to_string();
                return self
                    .mark_degraded(&api, &mut srv, &ns, &name, "RenderFailed", &msg, err.into())
                    .await;
            }
        };

        if let Err(err) = reconcile_config_map(&self.client, &srv, &objs.config_map).await {
            let msg = err.to_string();
            return self
                .mark_degraded(&api, &mut srv, &ns, &name, "ConfigMapFailed", &msg, err)
                .await;
        }

        let (migrate_job, migrate_terminating) = match &objs.migrate_job {
            Some(job) => match reconcile_job(&self.client, &srv, job).await {
                Ok(rj) => (Some(rj.job), rj.terminating),
                Err(err) => {
                    let msg = err.to_string();
                    return self
                        .mark_degraded(&api, &mut srv, &ns, &name, "MigrationJobFailed", &msg, err)
                        .await;
                }
            },
            None => (None, false),
        };

        let deploy = match reconcile_deployment(&self.client, &srv, &objs.deployment).await {
            Ok(d) => d,
            Err(err) => {
                let msg = err.to_string();
                return self
                    .mark_degraded(&api, &mut srv, &ns, &name, "DeploymentFailed", &msg, err)
                    .await;
            }
        };

        if let Err(err) = reconcile_service(&self.client, &srv, &objs.service).await {
            let msg = err.to_string();
            return self
                .mark_degraded(&api, &mut srv, &ns, &name, "ServiceFailed", &msg, err)
                .await;
        }
        if let Err(err) = reconcile_service(&self.client, &srv, &objs.admin_service).await {
            let msg = err.to_string();
            return self
                .mark_degraded(&api, &mut srv, &ns, &name, "AdminServiceFailed", &msg, err)
                .await;
        }
        if let Err(err) = reconcile_pdb(&self.client, &srv, &objs.pdb).await {
            let msg = err.to_string();
            return self
                .mark_degraded(&api, &mut srv, &ns, &name, "PDBFailed", &msg, err)
                .await;
        }
        if let Err(err) = reconcile_network_policy(&self.client, &srv, &objs.network_policy).await {
            let msg = err.to_string();
            return self
                .mark_degraded(&api, &mut srv, &ns, &name, "NetworkPolicyFailed", &msg, err)
                .await;
        }

        let desired_replicas = srv.spec.replicas.unwrap_or(4);
        let ready_replicas = deploy
            .status
            .as_ref()
            .and_then(|s| s.ready_replicas)
            .unwrap_or(0);

        let status = srv.status.get_or_insert_with(JjServerStatus::default);
        status.endpoint = Some(server_endpoint(&name, &ns));
        status.ready_replicas = ready_replicas;
        status.observed_generation = srv.metadata.generation;

        let mut migration_succeeded = migrate_job.is_none();
        let mut migration_failed = false;
        let mut migration_fail_msg = String::new();
        let mut succeeded_count = 0_i32;

        if let Some(job) = &migrate_job {
            if !migrate_terminating {
                succeeded_count = job.status.as_ref().and_then(|s| s.succeeded).unwrap_or(0);
                if succeeded_count > 0 {
                    migration_succeeded = true;
                    let schema_ver = job
                        .metadata
                        .annotations
                        .as_ref()
                        .and_then(|a| a.get(ANNOTATION_SCHEMA_VERSION))
                        .map(String::as_str)
                        .filter(|s| !s.is_empty())
                        .unwrap_or(DEFAULT_SCHEMA_VERSION);
                    status.schema_version = Some(schema_ver.to_string());
                }
                let (failed, msg) = is_job_failed(Some(job));
                migration_failed = failed;
                migration_fail_msg = msg;
            }
        } else {
            status.schema_version = Some(DEFAULT_SCHEMA_VERSION.to_string());
        }

        if migration_failed {
            set_triple_conditions(
                &mut status.conditions,
                srv.metadata.generation,
                ConditionSpec::new(CONDITION_FALSE, "MigrationFailed", &migration_fail_msg),
                ConditionSpec::new(CONDITION_FALSE, "MigrationFailed", &migration_fail_msg),
                ConditionSpec::new(CONDITION_TRUE, "MigrationFailed", &migration_fail_msg),
            );
        } else if migration_succeeded && ready_replicas >= desired_replicas {
            set_triple_conditions(
                &mut status.conditions,
                srv.metadata.generation,
                ConditionSpec::new(
                    CONDITION_TRUE,
                    "Reconciled",
                    "jj-server schema migrated and all replicas ready",
                ),
                ConditionSpec::new(CONDITION_FALSE, "RolloutComplete", "Rollout complete"),
                ConditionSpec::new(CONDITION_FALSE, "Healthy", "No errors"),
            );
        } else {
            let msg = format!(
                "Waiting for migration Job ({succeeded_count} succeeded) and Deployment ({ready_replicas}/{desired_replicas} ready)"
            );
            set_triple_conditions(
                &mut status.conditions,
                srv.metadata.generation,
                ConditionSpec::new(CONDITION_FALSE, "RollingOut", &msg),
                ConditionSpec::new(CONDITION_TRUE, "RollingOut", &msg),
                ConditionSpec::new(CONDITION_FALSE, "Healthy", "No errors"),
            );
        }

        patch_status(&api, &name, status).await?;
        if migrate_terminating {
            return Ok(Action::requeue(Duration::from_secs(2)));
        }
        Ok(Action::await_change())
    }

    #[allow(clippy::too_many_arguments)]
    async fn mark_degraded(
        &self,
        api: &Api<JjServer>,
        srv: &mut JjServer,
        ns: &str,
        name: &str,
        reason: &str,
        msg: &str,
        cause: ReconcileError,
    ) -> Result<Action, ReconcileError> {
        let status = srv.status.get_or_insert_with(JjServerStatus::default);
        status.observed_generation = srv.metadata.generation;
        status.endpoint = Some(server_endpoint(name, ns));
        set_triple_conditions(
            &mut status.conditions,
            srv.metadata.generation,
            ConditionSpec::new(CONDITION_FALSE, reason, msg),
            ConditionSpec::new(CONDITION_FALSE, reason, msg),
            ConditionSpec::new(CONDITION_TRUE, reason, msg),
        );
        let _ = patch_status(api, name, status).await;
        Err(cause)
    }
}
