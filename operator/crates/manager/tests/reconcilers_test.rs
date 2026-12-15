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

mod common;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use jj_server_operator_api::{
    DatabaseDriver, JjMeta, JjRepository, JjServer, JjVfs, JjVfsMode, JjVfsSpec,
    LocalObjectReference, ObjectFormat, CONDITION_TYPE_DEGRADED, CONDITION_TYPE_PROGRESSING,
    CONDITION_TYPE_READY,
};
use jj_server_operator_manager::controller::common::{
    has_finalizer, is_condition_true, is_not_found, FINALIZER_NAME,
};
use jj_server_operator_manager::controller::jjmeta::JjMetaReconciler;
use jj_server_operator_manager::controller::jjrepository::{
    JjRepositoryReconciler, RepoRpcClients,
};
use jj_server_operator_manager::controller::jjserver::JjServerReconciler;
use jj_server_operator_manager::controller::jjvfs::{JjVfsReconciler, VfsRepoIndex};
use jj_server_operator_manager::OperatorMetrics;
use jj_server_operator_manifests::{
    canonical_jj_meta, canonical_jj_repository, canonical_jj_server, canonical_jj_vfs,
    BuildOptions, CANONICAL_BASE_COMMIT_ID, DEFAULT_NAMESPACE, DEFAULT_OPERATOR_IMAGE,
    DEFAULT_VFS_CACHE_SOCKET_PATH,
};
use jj_server_operator_seed::ImportResult;
use k8s_openapi::api::apps::v1::{Deployment, DeploymentSpec};
use k8s_openapi::api::batch::v1::{CronJob, Job, JobCondition, JobStatus};
use k8s_openapi::api::core::v1::{
    ConfigMap, ContainerState, ContainerStateTerminated, ContainerStatus, Pod, PodStatus,
    PodTemplateSpec, Service, ServiceSpec,
};
use k8s_openapi::api::networking::v1::NetworkPolicy;
use k8s_openapi::api::policy::v1::PodDisruptionBudget;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{LabelSelector, ObjectMeta, Time};
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use k8s_openapi::chrono::Utc;
use kube::api::{DeleteParams, ListParams, Patch, PatchParams, PostParams};
use kube::runtime::controller::Action;
use kube::{Api, Resource};
use serde_json::json;

use crate::common::FakeK8sServer;

fn has_controller_owner_ref<K: Resource>(obj: &K, owner_uid: &str) -> bool {
    obj.meta()
        .owner_references
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .any(|r| r.uid == owner_uid && r.controller == Some(true))
}

#[derive(Default)]
struct FakeRpcState {
    registered: Vec<(String, ObjectFormat)>,
    deleted: Vec<(String, String)>,
    warmed: Vec<(String, String, Vec<String>)>,
    checkout_commit: Option<String>,
    fail_register: Option<String>,
    fail_warm: Option<String>,
}

#[derive(Clone, Default)]
struct FakeRepoRpc {
    state: Arc<Mutex<FakeRpcState>>,
}

#[async_trait]
impl RepoRpcClients for FakeRepoRpc {
    async fn register_project(
        &self,
        _admin_addr: &str,
        project_id: &str,
        object_format: ObjectFormat,
    ) -> Result<(), String> {
        let mut st = self.state.lock().unwrap();
        if let Some(err) = st.fail_register.clone() {
            return Err(err);
        }
        st.registered.push((project_id.to_string(), object_format));
        Ok(())
    }

    async fn delete_repository(
        &self,
        _admin_addr: &str,
        project_id: &str,
        repo_id: &str,
    ) -> Result<(), String> {
        self.state
            .lock()
            .unwrap()
            .deleted
            .push((project_id.to_string(), repo_id.to_string()));
        Ok(())
    }

    async fn checkout_commit(
        &self,
        _server_addr: &str,
        _project_id: &str,
        _repo_id: &str,
        _rev: &str,
    ) -> Result<Option<String>, String> {
        Ok(self.state.lock().unwrap().checkout_commit.clone())
    }

    async fn warm_build(
        &self,
        _builds_addr: &str,
        project_id: &str,
        base_commit_id: &str,
        targets: Vec<String>,
    ) -> Result<String, String> {
        let mut st = self.state.lock().unwrap();
        if let Some(err) = st.fail_warm.clone() {
            return Err(err);
        }
        st.warmed
            .push((project_id.to_string(), base_commit_id.to_string(), targets));
        let prefix = &base_commit_id[..base_commit_id.len().min(12)];
        Ok(format!("bazel-warm-{prefix}"))
    }
}

#[tokio::test]
async fn jjserver_reconciler_lifecycle() {
    let server = FakeK8sServer::start().await;
    let client = server.client();
    let ns = DEFAULT_NAMESPACE;

    let mut srv = canonical_jj_server();
    srv.metadata.generation = Some(2);
    server.seed(&srv);

    let metrics = Arc::new(OperatorMetrics::default());
    let rec = JjServerReconciler::new(client.clone(), BuildOptions::default(), metrics);

    rec.reconcile_by_name(ns, "default")
        .await
        .expect("initial reconcile");

    let srv_api: Api<JjServer> = Api::namespaced(client.clone(), ns);
    let got_srv = srv_api.get("default").await.unwrap();
    assert!(has_finalizer(&got_srv.metadata, FINALIZER_NAME));
    let owner_uid = got_srv.metadata.uid.clone().unwrap();
    let st = got_srv.status.as_ref().unwrap();
    assert_eq!(st.observed_generation, Some(2));
    assert_eq!(
        st.endpoint.as_deref(),
        Some("http://jj-server.jj-server-system.svc.cluster.local:50051")
    );
    assert!(is_condition_true(
        &st.conditions,
        CONDITION_TYPE_PROGRESSING
    ));
    assert!(!is_condition_true(&st.conditions, CONDITION_TYPE_READY));

    // All 7 owned child resources exist with controller ownerReferences.
    let cm = Api::<ConfigMap>::namespaced(client.clone(), ns)
        .get("jj-server-config")
        .await
        .unwrap();
    assert!(has_controller_owner_ref(&cm, &owner_uid));

    let job_api: Api<Job> = Api::namespaced(client.clone(), ns);
    let mig_job = job_api.get("jj-server-migrate").await.unwrap();
    assert!(has_controller_owner_ref(&mig_job, &owner_uid));

    let dep_api: Api<Deployment> = Api::namespaced(client.clone(), ns);
    let dep = dep_api.get("jj-server").await.unwrap();
    assert_eq!(dep.spec.as_ref().unwrap().replicas, Some(4));
    assert_eq!(
        dep.spec
            .as_ref()
            .unwrap()
            .template
            .spec
            .as_ref()
            .unwrap()
            .node_selector
            .as_ref()
            .unwrap()
            .get("jj-server/pool")
            .map(String::as_str),
        Some("data")
    );

    let svc_api: Api<Service> = Api::namespaced(client.clone(), ns);
    assert!(has_controller_owner_ref(
        &svc_api.get("jj-server").await.unwrap(),
        &owner_uid
    ));
    assert!(has_controller_owner_ref(
        &svc_api.get("jj-server-admin").await.unwrap(),
        &owner_uid
    ));

    let pdb = Api::<PodDisruptionBudget>::namespaced(client.clone(), ns)
        .get("jj-server-pdb")
        .await
        .unwrap();
    assert_eq!(
        pdb.spec.as_ref().unwrap().max_unavailable,
        Some(IntOrString::Int(1))
    );

    let np = Api::<NetworkPolicy>::namespaced(client.clone(), ns)
        .get("jj-server-ingress")
        .await
        .unwrap();
    assert_eq!(np.spec.as_ref().unwrap().ingress.as_ref().unwrap().len(), 2);

    // Mark migration Job succeeded and 4 Deployment replicas ready.
    job_api
        .patch_status(
            "jj-server-migrate",
            &PatchParams::default(),
            &Patch::Merge(&json!({ "status": { "succeeded": 1 } })),
        )
        .await
        .unwrap();
    dep_api
        .patch_status(
            "jj-server",
            &PatchParams::default(),
            &Patch::Merge(&json!({ "status": { "readyReplicas": 4 } })),
        )
        .await
        .unwrap();

    rec.reconcile_by_name(ns, "default")
        .await
        .expect("ready reconcile");

    let got_srv = srv_api.get("default").await.unwrap();
    let st = got_srv.status.as_ref().unwrap();
    assert_eq!(st.ready_replicas, 4);
    assert_eq!(st.schema_version.as_deref(), Some("0001"));
    assert!(is_condition_true(&st.conditions, CONDITION_TYPE_READY));
    assert!(!is_condition_true(
        &st.conditions,
        CONDITION_TYPE_PROGRESSING
    ));

    // Scaling ready replicas down to 0 explicitly patches status.readyReplicas to 0.
    dep_api
        .patch_status(
            "jj-server",
            &PatchParams::default(),
            &Patch::Merge(&json!({ "status": { "readyReplicas": 0 } })),
        )
        .await
        .unwrap();
    rec.reconcile_by_name(ns, "default")
        .await
        .expect("scale-down reconcile");
    let scaled_srv = srv_api.get("default").await.unwrap();
    let scaled_st = scaled_srv.status.as_ref().unwrap();
    assert_eq!(scaled_st.ready_replicas, 0);
    assert!(!is_condition_true(
        &scaled_st.conditions,
        CONDITION_TYPE_READY
    ));
    assert!(is_condition_true(
        &scaled_st.conditions,
        CONDITION_TYPE_PROGRESSING
    ));

    // Delete marks deletionTimestamp; next reconcile removes finalizer and deletes object.
    srv_api
        .delete("default", &DeleteParams::default())
        .await
        .unwrap();
    rec.reconcile_by_name(ns, "default")
        .await
        .expect("delete reconcile");

    let err = srv_api.get("default").await.unwrap_err();
    assert!(is_not_found(&err));
}

#[tokio::test]
async fn jjserver_reconciler_sqlite_and_degraded_error_path() {
    let server = FakeK8sServer::start().await;
    let client = server.client();
    let ns = DEFAULT_NAMESPACE;

    let mut srv = canonical_jj_server();
    srv.spec.database.driver = DatabaseDriver::Sqlite;
    srv.spec.database.dsn_secret_ref = None;
    srv.spec.replicas = Some(1);
    srv.metadata.generation = Some(1);
    server.seed(&srv);

    let metrics = Arc::new(OperatorMetrics::default());
    let rec = JjServerReconciler::new(client.clone(), BuildOptions::default(), metrics);

    // Inject Deployment write failure -> Degraded=True with DeploymentFailed.
    server.fail_next_write("deployments", 500, "simulated apiserver failure");
    assert!(rec.reconcile_by_name(ns, "default").await.is_err());

    let srv_api: Api<JjServer> = Api::namespaced(client.clone(), ns);
    let got_srv = srv_api.get("default").await.unwrap();
    let st = got_srv.status.as_ref().unwrap();
    assert!(is_condition_true(&st.conditions, CONDITION_TYPE_DEGRADED));

    // Next reconcile succeeds without creating a migration Job for SQLite.
    rec.reconcile_by_name(ns, "default").await.unwrap();
    let job_err = Api::<Job>::namespaced(client.clone(), ns)
        .get("jj-server-migrate")
        .await
        .unwrap_err();
    assert!(is_not_found(&job_err));

    Api::<Deployment>::namespaced(client.clone(), ns)
        .patch_status(
            "jj-server",
            &PatchParams::default(),
            &Patch::Merge(&json!({ "status": { "readyReplicas": 1 } })),
        )
        .await
        .unwrap();
    rec.reconcile_by_name(ns, "default").await.unwrap();
    let got_srv = srv_api.get("default").await.unwrap();
    let st = got_srv.status.as_ref().unwrap();
    assert_eq!(st.schema_version.as_deref(), Some("0001"));
    assert!(is_condition_true(&st.conditions, CONDITION_TYPE_READY));
}

#[tokio::test]
async fn jjmeta_reconciler_lifecycle() {
    let server = FakeK8sServer::start().await;
    let client = server.client();
    let ns = DEFAULT_NAMESPACE;

    let mut meta = canonical_jj_meta();
    meta.metadata.generation = Some(4);
    server.seed(&meta);

    let metrics = Arc::new(OperatorMetrics::default());
    let rec = JjMetaReconciler::new(client.clone(), BuildOptions::default(), metrics);

    rec.reconcile_by_name(ns, "default")
        .await
        .expect("initial reconcile");

    let job_api: Api<Job> = Api::namespaced(client.clone(), ns);
    let dep_api: Api<Deployment> = Api::namespaced(client.clone(), ns);
    let svc_api: Api<Service> = Api::namespaced(client.clone(), ns);
    let meta_api: Api<JjMeta> = Api::namespaced(client.clone(), ns);

    assert!(job_api.get("jj-meta-migrate").await.is_ok());
    let dep = dep_api.get("jj-meta").await.unwrap();
    assert_eq!(dep.spec.as_ref().unwrap().replicas, Some(2));
    let svc = svc_api.get("jj-meta").await.unwrap();
    let ports = svc.spec.as_ref().unwrap().ports.as_ref().unwrap();
    assert_eq!(ports.len(), 1);
    assert_eq!(ports[0].port, 50053);

    // Failed migration Job -> Degraded=True.
    let fail_cond = vec![JobCondition {
        type_: "Failed".to_string(),
        status: "True".to_string(),
        message: Some("connection refused".to_string()),
        ..Default::default()
    }];
    job_api
        .patch_status(
            "jj-meta-migrate",
            &PatchParams::default(),
            &Patch::Merge(&json!({ "status": { "conditions": fail_cond } })),
        )
        .await
        .unwrap();
    rec.reconcile_by_name(ns, "default").await.unwrap();

    let got_meta = meta_api.get("default").await.unwrap();
    assert!(is_condition_true(
        &got_meta.status.as_ref().unwrap().conditions,
        CONDITION_TYPE_DEGRADED
    ));

    // Clear failure, mark migration succeeded + 2 ready replicas -> Ready=True.
    job_api
        .patch_status(
            "jj-meta-migrate",
            &PatchParams::default(),
            &Patch::Merge(&json!({ "status": { "conditions": [], "succeeded": 1 } })),
        )
        .await
        .unwrap();
    dep_api
        .patch_status(
            "jj-meta",
            &PatchParams::default(),
            &Patch::Merge(&json!({ "status": { "readyReplicas": 2 } })),
        )
        .await
        .unwrap();
    rec.reconcile_by_name(ns, "default").await.unwrap();

    let got_meta = meta_api.get("default").await.unwrap();
    let st = got_meta.status.as_ref().unwrap();
    assert_eq!(
        st.endpoint.as_deref(),
        Some("http://jj-meta.jj-server-system.svc.cluster.local:50053")
    );
    assert_eq!(st.ready_replicas, 2);
    assert_eq!(st.schema_version.as_deref(), Some("0001"));
    assert!(is_condition_true(&st.conditions, CONDITION_TYPE_READY));

    // Delete cleans up finalizer.
    meta_api
        .delete("default", &DeleteParams::default())
        .await
        .unwrap();
    rec.reconcile_by_name(ns, "default").await.unwrap();
    assert!(is_not_found(&meta_api.get("default").await.unwrap_err()));
}

#[tokio::test]
async fn jjrepository_reconciler_lifecycle_drift_and_bazel_toggle() {
    let server = FakeK8sServer::start().await;
    let client = server.client();
    let ns = DEFAULT_NAMESPACE;

    let mut repo = canonical_jj_repository();
    repo.metadata.generation = Some(1);
    server.seed(&repo);

    let rpc = FakeRepoRpc::default();
    let metrics = Arc::new(OperatorMetrics::default());
    let rec = JjRepositoryReconciler::with_rpc(
        client.clone(),
        DEFAULT_OPERATOR_IMAGE,
        BuildOptions::default(),
        Arc::new(rpc.clone()),
        Arc::clone(&metrics),
        true,
    );

    // 1. Missing JjServer -> WaitingForJjServer, does not call RegisterProject.
    rec.reconcile_by_name(ns, "demo-workload").await.unwrap();
    let repo_api: Api<JjRepository> = Api::namespaced(client.clone(), ns);
    let got_repo = repo_api.get("demo-workload").await.unwrap();
    let st = got_repo.status.as_ref().unwrap();
    assert!(is_condition_true(
        &st.conditions,
        CONDITION_TYPE_PROGRESSING
    ));
    assert!(st
        .conditions
        .iter()
        .any(|c| c.reason == "WaitingForJjServer"));
    assert!(rpc.state.lock().unwrap().registered.is_empty());

    // 2. Seed JjServer -> RegisterProject + GC CronJob + Seed Job -> Seeding.
    server.seed(&canonical_jj_server());
    rec.reconcile_by_name(ns, "demo-workload").await.unwrap();
    assert_eq!(
        rpc.state.lock().unwrap().registered,
        vec![("demo-workload".to_string(), ObjectFormat::Sha1)]
    );
    let job_api: Api<Job> = Api::namespaced(client.clone(), ns);
    let cron_api: Api<CronJob> = Api::namespaced(client.clone(), ns);
    assert!(job_api.get("demo-workload-seed").await.is_ok());
    assert!(cron_api.get("demo-workload-gc").await.is_ok());
    let got_repo = repo_api.get("demo-workload").await.unwrap();
    assert!(got_repo
        .status
        .as_ref()
        .unwrap()
        .conditions
        .iter()
        .any(|c| c.reason == "Seeding"));

    // 3. Seed Pod succeeds with JSON ImportResult termination message -> extracts baseCommitId + calls Warm -> Ready=True.
    let import_res = ImportResult {
        project_id: "demo-workload".to_string(),
        integration_repo_id: "demo-workload-integration".to_string(),
        workspace_id: "demo-workload-integration/main".to_string(),
        base_commit_id: CANONICAL_BASE_COMMIT_ID.to_string(),
        operation_id: "op-0001".to_string(),
        file_count: 2,
        total_bytes: 42,
    };
    let pod = Pod {
        metadata: ObjectMeta {
            name: Some("demo-workload-seed-abcde".to_string()),
            namespace: Some(ns.to_string()),
            labels: Some(BTreeMap::from([
                (
                    "batch.kubernetes.io/job-name".to_string(),
                    "demo-workload-seed".to_string(),
                ),
                ("app".to_string(), "jjserver-seed".to_string()),
            ])),
            ..Default::default()
        },
        status: Some(PodStatus {
            phase: Some("Succeeded".to_string()),
            container_statuses: Some(vec![ContainerStatus {
                name: "seed".to_string(),
                image: "seed-source".to_string(),
                image_id: String::new(),
                ready: false,
                restart_count: 0,
                state: Some(ContainerState {
                    terminated: Some(ContainerStateTerminated {
                        exit_code: 0,
                        message: Some(serde_json::to_string(&import_res).unwrap()),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }]),
            ..Default::default()
        }),
        ..Default::default()
    };
    Api::<Pod>::namespaced(client.clone(), ns)
        .create(&PostParams::default(), &pod)
        .await
        .unwrap();
    job_api
        .patch_status(
            "demo-workload-seed",
            &PatchParams::default(),
            &Patch::Merge(&json!({ "status": { "succeeded": 1 } })),
        )
        .await
        .unwrap();

    rec.reconcile_by_name(ns, "demo-workload").await.unwrap();
    let got_repo = repo_api.get("demo-workload").await.unwrap();
    let st = got_repo.status.as_ref().unwrap();
    assert_eq!(st.base_commit_id.as_deref(), Some(CANONICAL_BASE_COMMIT_ID));
    assert_eq!(st.warm_tag.as_deref(), Some("bazel-warm-4b825dc642cb"));
    assert!(is_condition_true(&st.conditions, CONDITION_TYPE_READY));
    assert_eq!(rpc.state.lock().unwrap().warmed.len(), 1);

    // 4. Re-reconcile is idempotent and does not re-run Warm when tag matches.
    rec.reconcile_by_name(ns, "demo-workload").await.unwrap();
    assert_eq!(rpc.state.lock().unwrap().warmed.len(), 1);

    // 5. Mutate seed image -> spec-hash drift recreates Seed Job and clears baseCommitId/warmTag.
    let mut updated = repo_api.get("demo-workload").await.unwrap();
    updated.spec.seed.as_mut().unwrap().image = Some("REGISTRY/seed-source:v2".to_string());
    repo_api
        .replace("demo-workload", &PostParams::default(), &updated)
        .await
        .unwrap();
    rec.reconcile_by_name(ns, "demo-workload").await.unwrap();
    let after_drift = repo_api.get("demo-workload").await.unwrap();
    let drift_st = after_drift.status.as_ref().unwrap();
    assert!(drift_st.base_commit_id.is_none());
    assert!(drift_st.warm_tag.is_none());
    assert!(!is_condition_true(
        &drift_st.conditions,
        CONDITION_TYPE_READY
    ));

    // 6. Failed seed Job marks Degraded without returning error.
    let fail_cond = vec![JobCondition {
        type_: "Failed".to_string(),
        status: "True".to_string(),
        message: Some("seed tarball corrupt".to_string()),
        ..Default::default()
    }];
    job_api
        .patch_status(
            "demo-workload-seed",
            &PatchParams::default(),
            &Patch::Merge(&json!({ "status": { "conditions": fail_cond } })),
        )
        .await
        .unwrap();
    rec.reconcile_by_name(ns, "demo-workload").await.unwrap();
    let failed_repo = repo_api.get("demo-workload").await.unwrap();
    assert!(is_condition_true(
        &failed_repo.status.as_ref().unwrap().conditions,
        CONDITION_TYPE_DEGRADED
    ));

    // 7. RegisterProject RPC error -> Degraded + Err.
    rpc.state.lock().unwrap().fail_register = Some("admin unavailable".to_string());
    assert!(rec.reconcile_by_name(ns, "demo-workload").await.is_err());
    rpc.state.lock().unwrap().fail_register = None;

    // 8. With bazel_enabled=false, repository becomes Ready without invoking Builds::Warm.
    job_api
        .patch_status(
            "demo-workload-seed",
            &PatchParams::default(),
            &Patch::Merge(&json!({ "status": { "conditions": [], "succeeded": 1 } })),
        )
        .await
        .unwrap();
    let no_bazel_rec = JjRepositoryReconciler::with_rpc(
        client.clone(),
        DEFAULT_OPERATOR_IMAGE,
        BuildOptions {
            bazel_enabled: false,
            ..BuildOptions::default()
        },
        Arc::new(rpc.clone()),
        Arc::clone(&metrics),
        true,
    );
    no_bazel_rec
        .reconcile_by_name(ns, "demo-workload")
        .await
        .unwrap();
    let no_bazel_repo = repo_api.get("demo-workload").await.unwrap();
    let no_bazel_st = no_bazel_repo.status.as_ref().unwrap();
    assert_eq!(
        no_bazel_st.base_commit_id.as_deref(),
        Some(CANONICAL_BASE_COMMIT_ID)
    );
    assert!(no_bazel_st.warm_tag.is_none());
    assert!(is_condition_true(
        &no_bazel_st.conditions,
        CONDITION_TYPE_READY
    ));
    assert_eq!(rpc.state.lock().unwrap().warmed.len(), 1);

    // 9. Deletion invokes best-effort DeleteRepository and removes finalizer.
    repo_api
        .delete("demo-workload", &DeleteParams::default())
        .await
        .unwrap();
    rec.reconcile_by_name(ns, "demo-workload").await.unwrap();
    assert_eq!(
        rpc.state.lock().unwrap().deleted,
        vec![(
            "demo-workload".to_string(),
            "demo-workload-integration".to_string()
        )]
    );
    assert!(is_not_found(
        &repo_api.get("demo-workload").await.unwrap_err()
    ));
}

#[tokio::test]
async fn jjvfs_reconciler_lifecycle() {
    let server = FakeK8sServer::start().await;
    let client = server.client();
    let ns = DEFAULT_NAMESPACE;

    let mut repo = canonical_jj_repository();
    repo.metadata.generation = Some(1);
    let mut vfs = canonical_jj_vfs();
    vfs.metadata.generation = Some(1);
    server.seed(&repo);
    server.seed(&vfs);

    let index = Arc::new(VfsRepoIndex::new());
    let metrics = Arc::new(OperatorMetrics::default());
    let vfs_rec = JjVfsReconciler::new(client.clone(), Arc::clone(&index), metrics);

    // Pre-seed: WaitingForBaseCommit.
    vfs_rec
        .reconcile_by_name(ns, "workspace-mount")
        .await
        .unwrap();
    let vfs_api: Api<JjVfs> = Api::namespaced(client.clone(), ns);
    let got_vfs = vfs_api.get("workspace-mount").await.unwrap();
    let st = got_vfs.status.as_ref().unwrap();
    assert!(is_condition_true(
        &st.conditions,
        CONDITION_TYPE_PROGRESSING
    ));
    assert!(!is_condition_true(&st.conditions, CONDITION_TYPE_READY));

    // Verify reverse watch index maps repo -> workspace-mount.
    let refs = index.refs_for_repository(&repo);
    assert_eq!(refs.len(), 1);
    assert_eq!(refs[0].name, "workspace-mount");

    // Populate JjRepository.status.baseCommitId -> reconciles ConfigMap only (zero Jobs).
    let repo_api: Api<JjRepository> = Api::namespaced(client.clone(), ns);
    repo_api
        .patch_status(
            "demo-workload",
            &PatchParams::default(),
            &Patch::Merge(&json!({ "status": { "baseCommitId": CANONICAL_BASE_COMMIT_ID } })),
        )
        .await
        .unwrap();

    vfs_rec
        .reconcile_by_name(ns, "workspace-mount")
        .await
        .unwrap();

    let cm = Api::<ConfigMap>::namespaced(client.clone(), ns)
        .get("workspace-mount-config")
        .await
        .unwrap();
    let data = cm.data.as_ref().unwrap();
    assert_eq!(
        data.get("JJ_SERVER_MOUNT_MODE").map(String::as_str),
        Some("fuse")
    );
    assert_eq!(
        data.get("JJ_SERVER_BASE").map(String::as_str),
        Some(CANONICAL_BASE_COMMIT_ID)
    );
    assert_eq!(
        data.get("JJ_SERVER_CACHE_SOCKET").map(String::as_str),
        Some(DEFAULT_VFS_CACHE_SOCKET_PATH)
    );

    let jobs = Api::<Job>::namespaced(client.clone(), ns)
        .list(&ListParams::default())
        .await
        .unwrap();
    assert!(
        jobs.items.is_empty(),
        "JjVfsReconciler must never create Jobs"
    );

    let got_vfs = vfs_api.get("workspace-mount").await.unwrap();
    let st = got_vfs.status.as_ref().unwrap();
    assert!(is_condition_true(&st.conditions, CONDITION_TYPE_READY));
    assert_eq!(st.mode, Some(JjVfsMode::Fuse));
    assert_eq!(
        st.config_map_name.as_deref(),
        Some("workspace-mount-config")
    );
    assert_eq!(st.base_commit_id.as_deref(), Some(CANONICAL_BASE_COMMIT_ID));

    // Negative cacheSizeBytes -> Degraded=True without creating Jobs.
    let mut bad_vfs = JjVfs::new(
        "bad-cache",
        JjVfsSpec {
            mode: JjVfsMode::Direct,
            repository_ref: LocalObjectReference {
                name: "demo-workload".to_string(),
            },
            cache_size_bytes: Some(-1),
            ignore_patterns: Vec::new(),
            cache_socket_path: None,
        },
    );
    bad_vfs.metadata.namespace = Some(ns.to_string());
    bad_vfs.metadata.generation = Some(1);
    server.seed(&bad_vfs);

    vfs_rec.reconcile_by_name(ns, "bad-cache").await.unwrap();
    let got_bad = vfs_api.get("bad-cache").await.unwrap();
    let bad_st = got_bad.status.as_ref().unwrap();
    assert!(is_condition_true(
        &bad_st.conditions,
        CONDITION_TYPE_DEGRADED
    ));
    assert!(!is_condition_true(&bad_st.conditions, CONDITION_TYPE_READY));

    // Deletion removes finalizer cleanly and removes from watch index.
    vfs_api
        .delete("workspace-mount", &DeleteParams::default())
        .await
        .unwrap();
    vfs_rec
        .reconcile_by_name(ns, "workspace-mount")
        .await
        .unwrap();
    assert!(is_not_found(
        &vfs_api.get("workspace-mount").await.unwrap_err()
    ));
    let remaining_refs = index.refs_for_repository(&repo);
    assert_eq!(remaining_refs.len(), 1);
    assert_eq!(remaining_refs[0].name, "bad-cache");

    // Deleting the remaining referencing JjVfs empties the watch index entry completely.
    vfs_api
        .delete("bad-cache", &DeleteParams::default())
        .await
        .unwrap();
    vfs_rec.reconcile_by_name(ns, "bad-cache").await.unwrap();
    assert!(is_not_found(&vfs_api.get("bad-cache").await.unwrap_err()));
    assert!(index.refs_for_repository(&repo).is_empty());
}

#[tokio::test]
async fn reconcilers_adopt_pre_existing_deployments_and_services() {
    let server = FakeK8sServer::start().await;
    let client = server.client();
    let ns = DEFAULT_NAMESPACE;

    let mut srv = canonical_jj_server();
    srv.metadata.uid = Some("srv-uid-1".to_string());
    srv.metadata.generation = Some(1);

    let mut meta = canonical_jj_meta();
    meta.metadata.uid = Some("meta-uid-1".to_string());
    meta.metadata.generation = Some(1);

    let legacy_srv_dep = Deployment {
        metadata: ObjectMeta {
            name: Some("jj-server".to_string()),
            namespace: Some(ns.to_string()),
            labels: Some(BTreeMap::from([(
                "app".to_string(),
                "jj-server".to_string(),
            )])),
            ..Default::default()
        },
        spec: Some(DeploymentSpec {
            selector: LabelSelector {
                match_labels: Some(BTreeMap::from([(
                    "app".to_string(),
                    "jj-server".to_string(),
                )])),
                ..Default::default()
            },
            template: PodTemplateSpec {
                metadata: Some(ObjectMeta {
                    labels: Some(BTreeMap::from([(
                        "app".to_string(),
                        "jj-server".to_string(),
                    )])),
                    ..Default::default()
                }),
                spec: None,
            },
            ..Default::default()
        }),
        ..Default::default()
    };

    let legacy_meta_dep = Deployment {
        metadata: ObjectMeta {
            name: Some("jj-meta".to_string()),
            namespace: Some(ns.to_string()),
            labels: Some(BTreeMap::from([("app".to_string(), "jj-meta".to_string())])),
            ..Default::default()
        },
        spec: Some(DeploymentSpec {
            selector: LabelSelector {
                match_labels: Some(BTreeMap::from([("app".to_string(), "jj-meta".to_string())])),
                ..Default::default()
            },
            template: PodTemplateSpec {
                metadata: Some(ObjectMeta {
                    labels: Some(BTreeMap::from([("app".to_string(), "jj-meta".to_string())])),
                    ..Default::default()
                }),
                spec: None,
            },
            ..Default::default()
        }),
        ..Default::default()
    };

    let make_legacy_svc = |name: &str, app: &str, cluster_ip: &str| Service {
        metadata: ObjectMeta {
            name: Some(name.to_string()),
            namespace: Some(ns.to_string()),
            labels: Some(BTreeMap::from([("app".to_string(), app.to_string())])),
            ..Default::default()
        },
        spec: Some(ServiceSpec {
            cluster_ip: Some(cluster_ip.to_string()),
            cluster_ips: Some(vec![cluster_ip.to_string()]),
            ip_families: Some(vec!["IPv4".to_string(), "IPv6".to_string()]),
            ip_family_policy: Some("PreferDualStack".to_string()),
            selector: Some(BTreeMap::from([("app".to_string(), app.to_string())])),
            ..Default::default()
        }),
        ..Default::default()
    };

    server.seed(&srv);
    server.seed(&meta);
    server.seed(&legacy_srv_dep);
    server.seed(&legacy_meta_dep);
    server.seed(&make_legacy_svc("jj-server", "jj-server", "10.96.0.10"));
    server.seed(&make_legacy_svc(
        "jj-server-admin",
        "jj-server",
        "10.96.0.11",
    ));
    server.seed(&make_legacy_svc("jj-meta", "jj-meta", "10.96.0.12"));

    let metrics = Arc::new(OperatorMetrics::default());
    let srv_rec = JjServerReconciler::new(
        client.clone(),
        BuildOptions::default(),
        Arc::clone(&metrics),
    );
    let meta_rec = JjMetaReconciler::new(client.clone(), BuildOptions::default(), metrics);

    srv_rec.reconcile_by_name(ns, "default").await.unwrap();
    meta_rec.reconcile_by_name(ns, "default").await.unwrap();

    let dep_api: Api<Deployment> = Api::namespaced(client.clone(), ns);
    let svc_api: Api<Service> = Api::namespaced(client.clone(), ns);

    let got_srv_dep = dep_api.get("jj-server").await.unwrap();
    let srv_sel = got_srv_dep
        .spec
        .as_ref()
        .unwrap()
        .selector
        .match_labels
        .as_ref()
        .unwrap();
    assert_eq!(srv_sel.len(), 1);
    assert_eq!(srv_sel.get("app").map(String::as_str), Some("jj-server"));
    let srv_pod_labels = got_srv_dep
        .spec
        .as_ref()
        .unwrap()
        .template
        .metadata
        .as_ref()
        .unwrap()
        .labels
        .as_ref()
        .unwrap();
    assert_eq!(
        srv_pod_labels.get("app").map(String::as_str),
        Some("jj-server")
    );
    assert_eq!(
        srv_pod_labels
            .get("jjserver.io/jjserver")
            .map(String::as_str),
        Some("default")
    );
    assert!(has_controller_owner_ref(&got_srv_dep, "srv-uid-1"));

    for (svc_name, want_ip) in [
        ("jj-server", "10.96.0.10"),
        ("jj-server-admin", "10.96.0.11"),
    ] {
        let got_svc = svc_api.get(svc_name).await.unwrap();
        let spec = got_svc.spec.as_ref().unwrap();
        let sel = spec.selector.as_ref().unwrap();
        assert_eq!(sel.len(), 1);
        assert_eq!(sel.get("app").map(String::as_str), Some("jj-server"));
        assert_eq!(spec.cluster_ip.as_deref(), Some(want_ip));
        assert_eq!(
            spec.cluster_ips.as_deref(),
            Some(&[want_ip.to_string()][..])
        );
        assert_eq!(
            spec.ip_families.as_deref(),
            Some(&["IPv4".to_string(), "IPv6".to_string()][..])
        );
        assert_eq!(spec.ip_family_policy.as_deref(), Some("PreferDualStack"));
        assert!(has_controller_owner_ref(&got_svc, "srv-uid-1"));
    }

    let got_meta_dep = dep_api.get("jj-meta").await.unwrap();
    let meta_sel = got_meta_dep
        .spec
        .as_ref()
        .unwrap()
        .selector
        .match_labels
        .as_ref()
        .unwrap();
    assert_eq!(meta_sel.len(), 1);
    assert_eq!(meta_sel.get("app").map(String::as_str), Some("jj-meta"));
    let meta_pod_labels = got_meta_dep
        .spec
        .as_ref()
        .unwrap()
        .template
        .metadata
        .as_ref()
        .unwrap()
        .labels
        .as_ref()
        .unwrap();
    assert_eq!(
        meta_pod_labels.get("app").map(String::as_str),
        Some("jj-meta")
    );
    assert_eq!(
        meta_pod_labels
            .get("jjserver.io/jjmeta")
            .map(String::as_str),
        Some("default")
    );
    assert!(has_controller_owner_ref(&got_meta_dep, "meta-uid-1"));

    let got_meta_svc = svc_api.get("jj-meta").await.unwrap();
    let meta_svc_spec = got_meta_svc.spec.as_ref().unwrap();
    assert_eq!(meta_svc_spec.selector.as_ref().unwrap().len(), 1);
    assert_eq!(
        meta_svc_spec
            .selector
            .as_ref()
            .unwrap()
            .get("app")
            .map(String::as_str),
        Some("jj-meta")
    );
    assert_eq!(meta_svc_spec.cluster_ip.as_deref(), Some("10.96.0.12"));
    assert_eq!(
        meta_svc_spec.ip_families.as_deref(),
        Some(&["IPv4".to_string(), "IPv6".to_string()][..])
    );
    assert_eq!(
        meta_svc_spec.ip_family_policy.as_deref(),
        Some("PreferDualStack")
    );
    assert!(has_controller_owner_ref(&got_meta_svc, "meta-uid-1"));
}

#[tokio::test]
async fn terminating_jobs_never_mark_ready_and_requeue() {
    let server = FakeK8sServer::start().await;
    let client = server.client();
    let ns = DEFAULT_NAMESPACE;

    let mut srv = canonical_jj_server();
    srv.metadata.generation = Some(1);
    let mut meta = canonical_jj_meta();
    meta.metadata.generation = Some(1);
    let mut repo = canonical_jj_repository();
    repo.metadata.generation = Some(1);

    // Pre-seed Jobs with status.succeeded=1 and a finalizer; jj-server/jj-meta are already
    // terminating (deletionTimestamp set), while demo-workload-seed triggers drift deletion first.
    let make_finalized_job = |name: &str, already_terminating: bool| Job {
        metadata: ObjectMeta {
            name: Some(name.to_string()),
            namespace: Some(ns.to_string()),
            finalizers: Some(vec!["batch.kubernetes.io/job-tracking".to_string()]),
            deletion_timestamp: already_terminating.then(|| Time(Utc::now())),
            annotations: Some(BTreeMap::from([(
                "jjserver.io/spec-hash".to_string(),
                "stale-hash".to_string(),
            )])),
            ..Default::default()
        },
        status: Some(JobStatus {
            succeeded: Some(1),
            ..Default::default()
        }),
        ..Default::default()
    };

    // Also attach a stale exit-0 seed Pod to verify JjRepository does not read stale logs.
    let stale_import = ImportResult {
        project_id: "demo-workload".to_string(),
        integration_repo_id: "demo-workload-integration".to_string(),
        workspace_id: "demo-workload-integration/main".to_string(),
        base_commit_id: CANONICAL_BASE_COMMIT_ID.to_string(),
        operation_id: "op-stale".to_string(),
        file_count: 1,
        total_bytes: 10,
    };
    let stale_pod = Pod {
        metadata: ObjectMeta {
            name: Some("demo-workload-seed-old".to_string()),
            namespace: Some(ns.to_string()),
            labels: Some(BTreeMap::from([(
                "batch.kubernetes.io/job-name".to_string(),
                "demo-workload-seed".to_string(),
            )])),
            ..Default::default()
        },
        status: Some(PodStatus {
            phase: Some("Succeeded".to_string()),
            container_statuses: Some(vec![ContainerStatus {
                name: "seed".to_string(),
                image: "seed-source".to_string(),
                image_id: String::new(),
                ready: false,
                restart_count: 0,
                state: Some(ContainerState {
                    terminated: Some(ContainerStateTerminated {
                        exit_code: 0,
                        message: Some(serde_json::to_string(&stale_import).unwrap()),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }]),
            ..Default::default()
        }),
        ..Default::default()
    };

    server.seed(&srv);
    server.seed(&meta);
    server.seed(&repo);
    server.seed(&make_finalized_job("jj-server-migrate", true));
    server.seed(&make_finalized_job("jj-meta-migrate", true));
    server.seed(&make_finalized_job("demo-workload-seed", false));
    server.seed(&stale_pod);

    let metrics = Arc::new(OperatorMetrics::default());
    let rpc = FakeRepoRpc::default();
    let srv_rec = JjServerReconciler::new(
        client.clone(),
        BuildOptions::default(),
        Arc::clone(&metrics),
    );
    let meta_rec = JjMetaReconciler::new(
        client.clone(),
        BuildOptions::default(),
        Arc::clone(&metrics),
    );
    let repo_rec = JjRepositoryReconciler::with_rpc(
        client.clone(),
        DEFAULT_OPERATOR_IMAGE,
        BuildOptions::default(),
        Arc::new(rpc.clone()),
        metrics,
        true,
    );

    let want_requeue = Action::requeue(Duration::from_secs(2));

    let srv_action = srv_rec.reconcile_by_name(ns, "default").await.unwrap();
    assert_eq!(srv_action, want_requeue);
    let got_srv = Api::<JjServer>::namespaced(client.clone(), ns)
        .get("default")
        .await
        .unwrap();
    assert!(!is_condition_true(
        &got_srv.status.as_ref().unwrap().conditions,
        CONDITION_TYPE_READY
    ));
    assert!(got_srv.status.as_ref().unwrap().schema_version.is_none());

    let meta_action = meta_rec.reconcile_by_name(ns, "default").await.unwrap();
    assert_eq!(meta_action, want_requeue);
    let got_meta = Api::<JjMeta>::namespaced(client.clone(), ns)
        .get("default")
        .await
        .unwrap();
    assert!(!is_condition_true(
        &got_meta.status.as_ref().unwrap().conditions,
        CONDITION_TYPE_READY
    ));
    assert!(got_meta.status.as_ref().unwrap().schema_version.is_none());

    let repo_action = repo_rec
        .reconcile_by_name(ns, "demo-workload")
        .await
        .unwrap();
    assert_eq!(repo_action, want_requeue);
    // Second tick observes deletionTimestamp already set on the still-terminating seed Job.
    let repo_action_2 = repo_rec
        .reconcile_by_name(ns, "demo-workload")
        .await
        .unwrap();
    assert_eq!(repo_action_2, want_requeue);
    let got_repo = Api::<JjRepository>::namespaced(client, ns)
        .get("demo-workload")
        .await
        .unwrap();
    let repo_st = got_repo.status.as_ref().unwrap();
    assert!(!is_condition_true(
        &repo_st.conditions,
        CONDITION_TYPE_READY
    ));
    assert!(is_condition_true(
        &repo_st.conditions,
        CONDITION_TYPE_PROGRESSING
    ));
    assert!(repo_st.base_commit_id.is_none());
    assert!(repo_st.warm_tag.is_none());
    assert!(rpc.state.lock().unwrap().warmed.is_empty());
}
