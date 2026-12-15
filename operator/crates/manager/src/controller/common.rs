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

use std::collections::BTreeMap;
use std::fmt;

use jj_server_operator_api::{
    CONDITION_TYPE_DEGRADED, CONDITION_TYPE_PROGRESSING, CONDITION_TYPE_READY,
};
use jj_server_operator_manifests::{
    ANNOTATION_BASE_COMMIT_ID, ANNOTATION_SPEC_HASH, DEFAULT_NAMESPACE,
};
use k8s_openapi::api::apps::v1::Deployment;
use k8s_openapi::api::batch::v1::{CronJob, Job};
use k8s_openapi::api::core::v1::{ConfigMap, Pod, Service};
use k8s_openapi::api::networking::v1::NetworkPolicy;
use k8s_openapi::api::policy::v1::PodDisruptionBudget;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{Condition, ObjectMeta, OwnerReference, Time};
use k8s_openapi::chrono::Utc;
use kube::api::{DeleteParams, ListParams, Patch, PatchParams, PostParams, PropagationPolicy};
use kube::{Api, Client, Resource};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::{json, Value};
use thiserror::Error;

/// Finalizer attached to all jj-server custom resources for orderly cleanup.
pub const FINALIZER_NAME: &str = "jjserver.io/finalizer";

/// Kubernetes condition status `"True"`.
pub const CONDITION_TRUE: &str = "True";

/// Kubernetes condition status `"False"`.
pub const CONDITION_FALSE: &str = "False";

/// Error returned by reconciler passes.
#[derive(Debug, Error)]
pub enum ReconcileError {
    #[error("kubernetes API error: {0}")]
    Kube(#[source] Box<kube::Error>),
    #[error("manifest error: {0}")]
    Manifest(#[from] jj_server_operator_manifests::ManifestError),
    #[error("serialization error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("{0}")]
    Other(String),
}

impl From<kube::Error> for ReconcileError {
    fn from(err: kube::Error) -> Self {
        Self::Kube(Box::new(err))
    }
}

/// Returns `true` when `err` is a Kubernetes API `404 NotFound` response.
pub fn is_not_found(err: &kube::Error) -> bool {
    matches!(err, kube::Error::Api(resp) if resp.code == 404)
}

/// Returns `true` when `err` is a Kubernetes API `409 Conflict` response.
pub fn is_conflict(err: &kube::Error) -> bool {
    matches!(err, kube::Error::Api(resp) if resp.code == 409)
}

/// Values for a single Kubernetes status condition update.
#[derive(Debug, Clone, Copy)]
pub struct ConditionSpec<'a> {
    pub status: &'a str,
    pub reason: &'a str,
    pub message: &'a str,
}

impl<'a> ConditionSpec<'a> {
    pub const fn new(status: &'a str, reason: &'a str, message: &'a str) -> Self {
        Self {
            status,
            reason,
            message,
        }
    }
}

/// Inserts or updates a condition by `type_`, preserving `lastTransitionTime` when `status` is unchanged.
pub fn set_status_condition(conditions: &mut Vec<Condition>, cond: Condition) {
    if let Some(existing) = conditions.iter_mut().find(|c| c.type_ == cond.type_) {
        let transition_time = if existing.status == cond.status {
            existing.last_transition_time.clone()
        } else {
            cond.last_transition_time
        };
        existing.status = cond.status;
        existing.observed_generation = cond.observed_generation;
        existing.reason = cond.reason;
        existing.message = cond.message;
        existing.last_transition_time = transition_time;
    } else {
        conditions.push(cond);
    }
}

/// Updates the `Ready`, `Progressing`, and `Degraded` condition triple with `generation`.
pub fn set_triple_conditions(
    conditions: &mut Vec<Condition>,
    generation: Option<i64>,
    ready: ConditionSpec<'_>,
    progressing: ConditionSpec<'_>,
    degraded: ConditionSpec<'_>,
) {
    let now = Time(Utc::now());
    for (cond_type, spec) in [
        (CONDITION_TYPE_READY, ready),
        (CONDITION_TYPE_PROGRESSING, progressing),
        (CONDITION_TYPE_DEGRADED, degraded),
    ] {
        set_status_condition(
            conditions,
            Condition {
                type_: cond_type.to_string(),
                status: spec.status.to_string(),
                observed_generation: generation,
                reason: spec.reason.to_string(),
                message: spec.message.to_string(),
                last_transition_time: now.clone(),
            },
        );
    }
}

/// Returns `true` if `conditions` contains `cond_type` with status `"True"`.
pub fn is_condition_true(conditions: &[Condition], cond_type: &str) -> bool {
    conditions
        .iter()
        .any(|c| c.type_ == cond_type && c.status == CONDITION_TRUE)
}

/// Merges `src` entries into `dst`, allocating `dst` if needed.
pub fn merge_string_map(
    dst: &mut Option<BTreeMap<String, String>>,
    src: Option<&BTreeMap<String, String>>,
) {
    let Some(src) = src else {
        return;
    };
    if src.is_empty() {
        return;
    }
    let map = dst.get_or_insert_with(BTreeMap::new);
    for (k, v) in src {
        map.insert(k.clone(), v.clone());
    }
}

/// Returns `true` if `meta.finalizers` contains `finalizer`.
pub fn has_finalizer(meta: &ObjectMeta, finalizer: &str) -> bool {
    meta.finalizers
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .any(|f| f == finalizer)
}

/// Adds `finalizer` to `obj` via merge patch if not already present.
pub async fn ensure_finalizer<K>(
    api: &Api<K>,
    obj: &mut K,
    finalizer: &str,
) -> Result<bool, ReconcileError>
where
    K: Resource + Clone + fmt::Debug + DeserializeOwned + Serialize,
{
    if has_finalizer(obj.meta(), finalizer) {
        return Ok(false);
    }
    let name = obj.meta().name.clone().unwrap_or_default();
    let mut finalizers = obj.meta().finalizers.clone().unwrap_or_default();
    finalizers.push(finalizer.to_string());
    let patch = json!({ "metadata": { "finalizers": finalizers } });
    let updated = api
        .patch(&name, &PatchParams::default(), &Patch::Merge(&patch))
        .await?;
    *obj = updated;
    Ok(true)
}

/// Removes `finalizer` from `obj` via merge patch if present.
pub async fn remove_finalizer<K>(
    api: &Api<K>,
    obj: &mut K,
    finalizer: &str,
) -> Result<bool, ReconcileError>
where
    K: Resource + Clone + fmt::Debug + DeserializeOwned + Serialize,
{
    if !has_finalizer(obj.meta(), finalizer) {
        return Ok(false);
    }
    let name = obj.meta().name.clone().unwrap_or_default();
    let finalizers: Vec<String> = obj
        .meta()
        .finalizers
        .clone()
        .unwrap_or_default()
        .into_iter()
        .filter(|f| f != finalizer)
        .collect();
    let patch = json!({ "metadata": { "finalizers": finalizers } });
    match api
        .patch(&name, &PatchParams::default(), &Patch::Merge(&patch))
        .await
    {
        Ok(updated) => {
            *obj = updated;
            Ok(true)
        }
        Err(err) if is_not_found(&err) => Ok(true),
        Err(err) => Err(err.into()),
    }
}

/// Attaches a controller `OwnerReference` pointing from `target` to `owner`.
pub fn set_controller_owner_ref<O, T>(owner: &O, target: &mut T)
where
    O: Resource<DynamicType = ()>,
    T: Resource,
{
    let oref = owner
        .controller_owner_ref(&())
        .unwrap_or_else(|| OwnerReference {
            api_version: O::api_version(&()).into_owned(),
            kind: O::kind(&()).into_owned(),
            name: owner.meta().name.clone().unwrap_or_default(),
            uid: owner.meta().uid.clone().unwrap_or_default(),
            controller: Some(true),
            block_owner_deletion: Some(true),
        });
    let refs = target
        .meta_mut()
        .owner_references
        .get_or_insert_with(Vec::new);
    if let Some(existing) = refs
        .iter_mut()
        .find(|r| r.api_version == oref.api_version && r.kind == oref.kind && r.name == oref.name)
    {
        *existing = oref;
    } else {
        refs.push(oref);
    }
}

/// Patches the `/status` subresource of `name` using RFC 7386 merge patch.
pub async fn patch_status_value<K>(
    api: &Api<K>,
    name: &str,
    status_json: Value,
) -> Result<(), ReconcileError>
where
    K: Resource + Clone + fmt::Debug + DeserializeOwned + Serialize,
{
    let payload = json!({ "status": status_json });
    api.patch_status(name, &PatchParams::default(), &Patch::Merge(&payload))
        .await?;
    Ok(())
}

/// Serializes `status` and patches the `/status` subresource of `name`.
pub async fn patch_status<K, S>(api: &Api<K>, name: &str, status: &S) -> Result<(), ReconcileError>
where
    K: Resource + Clone + fmt::Debug + DeserializeOwned + Serialize,
    S: Serialize,
{
    patch_status_value(api, name, serde_json::to_value(status)?).await
}

fn object_ns_and_name(meta: &ObjectMeta) -> (&str, &str) {
    let ns = meta
        .namespace
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_NAMESPACE);
    let name = meta.name.as_deref().unwrap_or("");
    (ns, name)
}

/// Creates or updates a `ConfigMap` owned by `owner`.
pub async fn reconcile_config_map<O>(
    client: &Client,
    owner: &O,
    desired: &ConfigMap,
) -> Result<ConfigMap, ReconcileError>
where
    O: Resource<DynamicType = ()>,
{
    let (ns, name) = object_ns_and_name(&desired.metadata);
    let api: Api<ConfigMap> = Api::namespaced(client.clone(), ns);
    match api.get(name).await {
        Ok(mut cur) => {
            merge_string_map(&mut cur.metadata.labels, desired.metadata.labels.as_ref());
            merge_string_map(
                &mut cur.metadata.annotations,
                desired.metadata.annotations.as_ref(),
            );
            cur.data = desired.data.clone();
            set_controller_owner_ref(owner, &mut cur);
            Ok(api.replace(name, &PostParams::default(), &cur).await?)
        }
        Err(err) if is_not_found(&err) => {
            let mut to_create = desired.clone();
            set_controller_owner_ref(owner, &mut to_create);
            Ok(api.create(&PostParams::default(), &to_create).await?)
        }
        Err(err) => Err(err.into()),
    }
}

/// Creates or updates a `Service` owned by `owner`, preserving pre-existing `clusterIP`,
/// `clusterIPs`, and non-empty `selector` during adoption.
pub async fn reconcile_service<O>(
    client: &Client,
    owner: &O,
    desired: &Service,
) -> Result<Service, ReconcileError>
where
    O: Resource<DynamicType = ()>,
{
    let (ns, name) = object_ns_and_name(&desired.metadata);
    let api: Api<Service> = Api::namespaced(client.clone(), ns);
    match api.get(name).await {
        Ok(mut cur) => {
            merge_string_map(&mut cur.metadata.labels, desired.metadata.labels.as_ref());
            merge_string_map(
                &mut cur.metadata.annotations,
                desired.metadata.annotations.as_ref(),
            );
            let existing_cluster_ip = cur
                .spec
                .as_ref()
                .and_then(|s| s.cluster_ip.clone())
                .filter(|ip| !ip.is_empty());
            let existing_cluster_ips = cur.spec.as_ref().and_then(|s| s.cluster_ips.clone());
            let existing_ip_families = cur
                .spec
                .as_ref()
                .and_then(|s| s.ip_families.clone())
                .filter(|f| !f.is_empty());
            let existing_ip_family_policy = cur
                .spec
                .as_ref()
                .and_then(|s| s.ip_family_policy.clone())
                .filter(|p| !p.is_empty());
            let existing_selector = cur
                .spec
                .as_ref()
                .and_then(|s| s.selector.clone())
                .filter(|sel| !sel.is_empty());

            let mut spec = desired.spec.clone().unwrap_or_default();
            if let Some(cluster_ip) = existing_cluster_ip {
                spec.cluster_ip = Some(cluster_ip);
                spec.cluster_ips = existing_cluster_ips;
            }
            if let Some(ip_families) = existing_ip_families {
                spec.ip_families = Some(ip_families);
            }
            if let Some(ip_family_policy) = existing_ip_family_policy {
                spec.ip_family_policy = Some(ip_family_policy);
            }
            // Keep pre-existing Service selectors so adoption never blackholes traffic during rollout.
            if let Some(selector) = existing_selector {
                spec.selector = Some(selector);
            }
            cur.spec = Some(spec);
            set_controller_owner_ref(owner, &mut cur);
            Ok(api.replace(name, &PostParams::default(), &cur).await?)
        }
        Err(err) if is_not_found(&err) => {
            let mut to_create = desired.clone();
            set_controller_owner_ref(owner, &mut to_create);
            Ok(api.create(&PostParams::default(), &to_create).await?)
        }
        Err(err) => Err(err.into()),
    }
}

/// Creates or updates a `Deployment` owned by `owner`, preserving immutable `spec.selector`
/// during adoption and merging its `matchLabels` into pod template labels.
pub async fn reconcile_deployment<O>(
    client: &Client,
    owner: &O,
    desired: &Deployment,
) -> Result<Deployment, ReconcileError>
where
    O: Resource<DynamicType = ()>,
{
    let (ns, name) = object_ns_and_name(&desired.metadata);
    let api: Api<Deployment> = Api::namespaced(client.clone(), ns);
    match api.get(name).await {
        Ok(mut cur) => {
            merge_string_map(&mut cur.metadata.labels, desired.metadata.labels.as_ref());
            merge_string_map(
                &mut cur.metadata.annotations,
                desired.metadata.annotations.as_ref(),
            );
            let existing_selector = cur.spec.as_ref().map(|s| s.selector.clone()).filter(|sel| {
                sel.match_labels.as_ref().is_some_and(|m| !m.is_empty())
                    || sel
                        .match_expressions
                        .as_ref()
                        .is_some_and(|e| !e.is_empty())
            });

            let mut spec = desired.spec.clone().unwrap_or_default();
            // Keep immutable spec.selector intact on adoption and ensure template labels still match it.
            if let Some(selector) = existing_selector {
                let match_labels = selector.match_labels.clone();
                spec.selector = selector;
                let tpl_meta = spec
                    .template
                    .metadata
                    .get_or_insert_with(ObjectMeta::default);
                merge_string_map(&mut tpl_meta.labels, match_labels.as_ref());
            }
            cur.spec = Some(spec);
            set_controller_owner_ref(owner, &mut cur);
            Ok(api.replace(name, &PostParams::default(), &cur).await?)
        }
        Err(err) if is_not_found(&err) => {
            let mut to_create = desired.clone();
            set_controller_owner_ref(owner, &mut to_create);
            Ok(api.create(&PostParams::default(), &to_create).await?)
        }
        Err(err) => Err(err.into()),
    }
}

/// Creates or updates a `PodDisruptionBudget` owned by `owner`.
pub async fn reconcile_pdb<O>(
    client: &Client,
    owner: &O,
    desired: &PodDisruptionBudget,
) -> Result<PodDisruptionBudget, ReconcileError>
where
    O: Resource<DynamicType = ()>,
{
    let (ns, name) = object_ns_and_name(&desired.metadata);
    let api: Api<PodDisruptionBudget> = Api::namespaced(client.clone(), ns);
    match api.get(name).await {
        Ok(mut cur) => {
            merge_string_map(&mut cur.metadata.labels, desired.metadata.labels.as_ref());
            merge_string_map(
                &mut cur.metadata.annotations,
                desired.metadata.annotations.as_ref(),
            );
            cur.spec = desired.spec.clone();
            set_controller_owner_ref(owner, &mut cur);
            Ok(api.replace(name, &PostParams::default(), &cur).await?)
        }
        Err(err) if is_not_found(&err) => {
            let mut to_create = desired.clone();
            set_controller_owner_ref(owner, &mut to_create);
            Ok(api.create(&PostParams::default(), &to_create).await?)
        }
        Err(err) => Err(err.into()),
    }
}

/// Creates or updates a `NetworkPolicy` owned by `owner`.
pub async fn reconcile_network_policy<O>(
    client: &Client,
    owner: &O,
    desired: &NetworkPolicy,
) -> Result<NetworkPolicy, ReconcileError>
where
    O: Resource<DynamicType = ()>,
{
    let (ns, name) = object_ns_and_name(&desired.metadata);
    let api: Api<NetworkPolicy> = Api::namespaced(client.clone(), ns);
    match api.get(name).await {
        Ok(mut cur) => {
            merge_string_map(&mut cur.metadata.labels, desired.metadata.labels.as_ref());
            merge_string_map(
                &mut cur.metadata.annotations,
                desired.metadata.annotations.as_ref(),
            );
            cur.spec = desired.spec.clone();
            set_controller_owner_ref(owner, &mut cur);
            Ok(api.replace(name, &PostParams::default(), &cur).await?)
        }
        Err(err) if is_not_found(&err) => {
            let mut to_create = desired.clone();
            set_controller_owner_ref(owner, &mut to_create);
            Ok(api.create(&PostParams::default(), &to_create).await?)
        }
        Err(err) => Err(err.into()),
    }
}

/// Creates or updates a `CronJob` owned by `owner`.
pub async fn reconcile_cron_job<O>(
    client: &Client,
    owner: &O,
    desired: &CronJob,
) -> Result<CronJob, ReconcileError>
where
    O: Resource<DynamicType = ()>,
{
    let (ns, name) = object_ns_and_name(&desired.metadata);
    let api: Api<CronJob> = Api::namespaced(client.clone(), ns);
    match api.get(name).await {
        Ok(mut cur) => {
            merge_string_map(&mut cur.metadata.labels, desired.metadata.labels.as_ref());
            merge_string_map(
                &mut cur.metadata.annotations,
                desired.metadata.annotations.as_ref(),
            );
            cur.spec = desired.spec.clone();
            set_controller_owner_ref(owner, &mut cur);
            Ok(api.replace(name, &PostParams::default(), &cur).await?)
        }
        Err(err) if is_not_found(&err) => {
            let mut to_create = desired.clone();
            set_controller_owner_ref(owner, &mut to_create);
            Ok(api.create(&PostParams::default(), &to_create).await?)
        }
        Err(err) => Err(err.into()),
    }
}

/// Result of reconciling an immutable `batch/v1` `Job`.
#[derive(Debug, Clone)]
pub struct ReconciledJob {
    pub job: Job,
    /// `true` when a new Job was created or an existing drifted/terminating Job is being replaced.
    pub recreated: bool,
    /// `true` when the returned Job is still terminating (`deletionTimestamp` set or delete issued)
    /// and must NOT be treated as succeeded.
    pub terminating: bool,
}

/// Ensures an immutable `batch/v1` `Job` exists with matching `jjserver.io/spec-hash` and
/// `jjserver.io/base-commit-id` annotations, deleting and recreating it on drift.
pub async fn reconcile_job<O>(
    client: &Client,
    owner: &O,
    desired: &Job,
) -> Result<ReconciledJob, ReconcileError>
where
    O: Resource<DynamicType = ()>,
{
    let mut to_create = desired.clone();
    set_controller_owner_ref(owner, &mut to_create);

    let (ns, name) = object_ns_and_name(&desired.metadata);
    let api: Api<Job> = Api::namespaced(client.clone(), ns);

    let existing = match api.get(name).await {
        Ok(job) => job,
        Err(err) if is_not_found(&err) => {
            let created = api.create(&PostParams::default(), &to_create).await?;
            return Ok(ReconciledJob {
                job: created,
                recreated: true,
                terminating: false,
            });
        }
        Err(err) => return Err(err.into()),
    };

    // Never treat an already-terminating Job as current or succeeded; wait for it to disappear.
    if existing.metadata.deletion_timestamp.is_some() {
        return Ok(ReconciledJob {
            job: existing,
            recreated: true,
            terminating: true,
        });
    }

    fn ann_val<'a>(meta: &'a ObjectMeta, key: &str) -> &'a str {
        meta.annotations
            .as_ref()
            .and_then(|m| m.get(key))
            .map(String::as_str)
            .unwrap_or("")
    }
    let spec_matched = ann_val(&existing.metadata, ANNOTATION_SPEC_HASH)
        == ann_val(&desired.metadata, ANNOTATION_SPEC_HASH)
        && ann_val(&existing.metadata, ANNOTATION_BASE_COMMIT_ID)
            == ann_val(&desired.metadata, ANNOTATION_BASE_COMMIT_ID);
    if spec_matched {
        return Ok(ReconciledJob {
            job: existing,
            recreated: false,
            terminating: false,
        });
    }

    let dp = DeleteParams {
        propagation_policy: Some(PropagationPolicy::Background),
        ..Default::default()
    };
    match api.delete(name, &dp).await {
        Ok(_) => {}
        Err(err) if is_not_found(&err) => {}
        Err(err) => return Err(err.into()),
    }

    // Requeue if the API server keeps the Job in terminating state; create immediately if gone.
    match api.get(name).await {
        Ok(terminating) => Ok(ReconciledJob {
            job: terminating,
            recreated: true,
            terminating: true,
        }),
        Err(err) if is_not_found(&err) => {
            let created = api.create(&PostParams::default(), &to_create).await?;
            Ok(ReconciledJob {
                job: created,
                recreated: true,
                terminating: false,
            })
        }
        Err(err) => Err(err.into()),
    }
}

/// Checks whether a `Job` has reached a terminal failed state.
pub fn is_job_failed(job: Option<&Job>) -> (bool, String) {
    let Some(job) = job else {
        return (false, String::new());
    };
    let job_name = job.metadata.name.as_deref().unwrap_or("");
    if let Some(status) = &job.status {
        if let Some(conditions) = &status.conditions {
            for cond in conditions {
                if cond.type_ == "Failed" && cond.status == CONDITION_TRUE {
                    let msg = cond
                        .message
                        .as_deref()
                        .filter(|m| !m.is_empty())
                        .map(ToOwned::to_owned)
                        .unwrap_or_else(|| format!("Job {job_name} failed"));
                    return (true, msg);
                }
            }
        }
        let limit = job.spec.as_ref().and_then(|s| s.backoff_limit).unwrap_or(3);
        let failed = status.failed.unwrap_or(0);
        let succeeded = status.succeeded.unwrap_or(0);
        if failed > limit && succeeded == 0 {
            return (true, format!("Job {job_name} exceeded backoffLimit"));
        }
    }
    (false, String::new())
}

/// Reads the first exit-0 container termination message from Pods belonging to `job_name`.
pub async fn extract_pod_termination_message(
    client: &Client,
    namespace: &str,
    job_name: &str,
) -> Option<String> {
    let api: Api<Pod> = Api::namespaced(client.clone(), namespace);
    for label_key in ["batch.kubernetes.io/job-name", "job-name"] {
        let lp = ListParams::default().labels(&format!("{label_key}={job_name}"));
        let Ok(pods) = api.list(&lp).await else {
            continue;
        };
        for pod in &pods.items {
            let Some(statuses) = pod
                .status
                .as_ref()
                .and_then(|s| s.container_statuses.as_ref())
            else {
                continue;
            };
            for cs in statuses {
                let Some(term) = cs.state.as_ref().and_then(|st| st.terminated.as_ref()) else {
                    continue;
                };
                if term.exit_code != 0 {
                    continue;
                }
                if let Some(msg) = term
                    .message
                    .as_deref()
                    .map(str::trim)
                    .filter(|m| !m.is_empty())
                {
                    return Some(msg.to_string());
                }
            }
        }
    }
    None
}
