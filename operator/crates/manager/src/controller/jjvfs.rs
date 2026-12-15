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

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};

use jj_server_operator_api::{JjRepository, JjVfs, JjVfsStatus};
use jj_server_operator_manifests::{build_jj_vfs_config_map, DEFAULT_NAMESPACE};
use kube::runtime::controller::Action;
use kube::runtime::reflector::ObjectRef;
use kube::{Api, Client};

use crate::controller::common::{
    ensure_finalizer, is_not_found, patch_status, reconcile_config_map, remove_finalizer,
    set_triple_conditions, ConditionSpec, ReconcileError, CONDITION_FALSE, CONDITION_TRUE,
    FINALIZER_NAME,
};
use crate::metrics::OperatorMetrics;

/// Thread-safe reverse index mapping `(namespace, repository_name)` to referencing `JjVfs` names
/// for synchronous `Controller::watches` event fan-out.
#[derive(Debug, Default)]
pub struct VfsRepoIndex {
    inner: RwLock<BTreeMap<(String, String), BTreeSet<String>>>,
}

impl VfsRepoIndex {
    pub fn new() -> Self {
        Self::default()
    }

    /// Records that `(namespace, vfs_name)` references `repo_name`, clearing stale mappings.
    pub fn record(&self, namespace: &str, vfs_name: &str, repo_name: &str) {
        let mut guard = self.inner.write().unwrap();
        for ((ns, _), set) in guard.iter_mut() {
            if ns == namespace {
                set.remove(vfs_name);
            }
        }
        guard.retain(|_, set| !set.is_empty());
        if !repo_name.is_empty() {
            guard
                .entry((namespace.to_string(), repo_name.to_string()))
                .or_default()
                .insert(vfs_name.to_string());
        }
    }

    /// Removes `(namespace, vfs_name)` from all repository mappings.
    pub fn remove(&self, namespace: &str, vfs_name: &str) {
        let mut guard = self.inner.write().unwrap();
        for ((ns, _), set) in guard.iter_mut() {
            if ns == namespace {
                set.remove(vfs_name);
            }
        }
        guard.retain(|_, set| !set.is_empty());
    }

    /// Returns all `ObjectRef<JjVfs>` targets referencing `repo`.
    pub fn refs_for_repository(&self, repo: &JjRepository) -> Vec<ObjectRef<JjVfs>> {
        let ns = repo
            .metadata
            .namespace
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_NAMESPACE);
        let repo_name = repo.metadata.name.as_deref().unwrap_or("");
        let guard = self.inner.read().unwrap();
        guard
            .get(&(ns.to_string(), repo_name.to_string()))
            .map(|set| {
                set.iter()
                    .map(|name| ObjectRef::<JjVfs>::new(name).within(ns))
                    .collect()
            })
            .unwrap_or_default()
    }
}

/// Reconciles `JjVfs` mount configuration resources (ConfigMap + Status only; never creates Jobs).
#[derive(Clone)]
pub struct JjVfsReconciler {
    pub client: Client,
    pub repo_index: Arc<VfsRepoIndex>,
    pub metrics: Arc<OperatorMetrics>,
}

impl JjVfsReconciler {
    pub fn new(
        client: Client,
        repo_index: Arc<VfsRepoIndex>,
        metrics: Arc<OperatorMetrics>,
    ) -> Self {
        Self {
            client,
            repo_index,
            metrics,
        }
    }

    /// Reconciles a `JjVfs` object by namespace and name.
    pub async fn reconcile_by_name(
        &self,
        namespace: &str,
        name: &str,
    ) -> Result<Action, ReconcileError> {
        let api: Api<JjVfs> = Api::namespaced(self.client.clone(), namespace);
        let vfs = match api.get(name).await {
            Ok(obj) => obj,
            Err(err) if is_not_found(&err) => {
                self.repo_index.remove(namespace, name);
                return Ok(Action::await_change());
            }
            Err(err) => {
                self.metrics.record_reconcile("jjvfs", false);
                return Err(err.into());
            }
        };
        let res = self.reconcile_obj(vfs).await;
        self.metrics.record_reconcile("jjvfs", res.is_ok());
        res
    }

    /// Reconciles an already-fetched `JjVfs` object (called by `kube::runtime::Controller`).
    pub async fn reconcile_obj(&self, mut vfs: JjVfs) -> Result<Action, ReconcileError> {
        let ns = vfs
            .metadata
            .namespace
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_NAMESPACE)
            .to_string();
        let name = vfs.metadata.name.clone().unwrap_or_default();
        let api: Api<JjVfs> = Api::namespaced(self.client.clone(), &ns);

        if vfs.metadata.deletion_timestamp.is_some() {
            self.repo_index.remove(&ns, &name);
            remove_finalizer(&api, &mut vfs, FINALIZER_NAME).await?;
            return Ok(Action::await_change());
        }

        self.repo_index
            .record(&ns, &name, &vfs.spec.repository_ref.name);

        ensure_finalizer(&api, &mut vfs, FINALIZER_NAME).await?;

        if let Some(cache_bytes) = vfs.spec.cache_size_bytes.filter(|&b| b < 0) {
            let msg = format!("spec.cacheSizeBytes must be >= 0 (got {cache_bytes})");
            return self
                .mark_degraded(&api, &mut vfs, &name, "InvalidCacheSize", &msg, None)
                .await;
        }

        let repo_api: Api<JjRepository> = Api::namespaced(self.client.clone(), &ns);
        let repo = match repo_api.get(&vfs.spec.repository_ref.name).await {
            Ok(r) => r,
            Err(err) if is_not_found(&err) => {
                let status = vfs.status.get_or_insert_with(JjVfsStatus::default);
                status.observed_generation = vfs.metadata.generation;
                let msg = format!(
                    "Waiting for JjRepository {:?}",
                    vfs.spec.repository_ref.name
                );
                set_triple_conditions(
                    &mut status.conditions,
                    vfs.metadata.generation,
                    ConditionSpec::new(CONDITION_FALSE, "WaitingForRepository", &msg),
                    ConditionSpec::new(CONDITION_TRUE, "WaitingForRepository", &msg),
                    ConditionSpec::new(CONDITION_FALSE, "Healthy", "No errors"),
                );
                patch_status(&api, &name, status).await?;
                return Ok(Action::await_change());
            }
            Err(err) => return Err(err.into()),
        };

        let base_commit_id = repo
            .status
            .as_ref()
            .and_then(|s| s.base_commit_id.as_deref())
            .map(str::trim)
            .unwrap_or("")
            .to_string();
        if base_commit_id.is_empty() {
            let repo_name = repo.metadata.name.as_deref().unwrap_or("");
            let status = vfs.status.get_or_insert_with(JjVfsStatus::default);
            status.observed_generation = vfs.metadata.generation;
            let msg = format!("Waiting for JjRepository {repo_name:?} status.baseCommitId");
            set_triple_conditions(
                &mut status.conditions,
                vfs.metadata.generation,
                ConditionSpec::new(CONDITION_FALSE, "WaitingForBaseCommit", &msg),
                ConditionSpec::new(CONDITION_TRUE, "WaitingForBaseCommit", &msg),
                ConditionSpec::new(CONDITION_FALSE, "Healthy", "No errors"),
            );
            patch_status(&api, &name, status).await?;
            return Ok(Action::await_change());
        }

        let desired_cm = build_jj_vfs_config_map(
            &vfs,
            &repo.spec.project_id,
            &repo.spec.server_ref.name,
            &base_commit_id,
        );
        let cm_name = desired_cm.metadata.name.clone().unwrap_or_default();
        if let Err(err) = reconcile_config_map(&self.client, &vfs, &desired_cm).await {
            let msg = err.to_string();
            return self
                .mark_degraded(&api, &mut vfs, &name, "MountConfigFailed", &msg, Some(err))
                .await;
        }

        let mode = vfs.spec.mode;
        let status = vfs.status.get_or_insert_with(JjVfsStatus::default);
        status.observed_generation = vfs.metadata.generation;
        status.mode = Some(mode);
        status.config_map_name = Some(cm_name.clone());
        status.base_commit_id = Some(base_commit_id);
        let ready_msg = format!("JjVfs mount config ({mode}) reconciled in ConfigMap {cm_name:?}");
        set_triple_conditions(
            &mut status.conditions,
            vfs.metadata.generation,
            ConditionSpec::new(CONDITION_TRUE, "Reconciled", &ready_msg),
            ConditionSpec::new(
                CONDITION_FALSE,
                "ConfigReady",
                "Mount configuration up to date",
            ),
            ConditionSpec::new(CONDITION_FALSE, "Healthy", "No errors"),
        );

        patch_status(&api, &name, status).await?;
        Ok(Action::await_change())
    }

    async fn mark_degraded(
        &self,
        api: &Api<JjVfs>,
        vfs: &mut JjVfs,
        name: &str,
        reason: &str,
        msg: &str,
        cause: Option<ReconcileError>,
    ) -> Result<Action, ReconcileError> {
        let status = vfs.status.get_or_insert_with(JjVfsStatus::default);
        status.observed_generation = vfs.metadata.generation;
        set_triple_conditions(
            &mut status.conditions,
            vfs.metadata.generation,
            ConditionSpec::new(CONDITION_FALSE, reason, msg),
            ConditionSpec::new(CONDITION_FALSE, reason, msg),
            ConditionSpec::new(CONDITION_TRUE, reason, msg),
        );
        let _ = patch_status(api, name, status).await;
        match cause {
            Some(err) => Err(err),
            None => Ok(Action::await_change()),
        }
    }
}
