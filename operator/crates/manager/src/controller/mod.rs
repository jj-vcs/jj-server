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

pub mod common;
pub mod jjmeta;
pub mod jjrepository;
pub mod jjserver;
pub mod jjvfs;

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use futures::StreamExt;
use jj_server_operator_api::{JjMeta, JjRepository, JjServer, JjVfs};
use k8s_openapi::api::apps::v1::Deployment;
use k8s_openapi::api::batch::v1::{CronJob, Job};
use k8s_openapi::api::core::v1::{ConfigMap, Service};
use k8s_openapi::api::networking::v1::NetworkPolicy;
use k8s_openapi::api::policy::v1::PodDisruptionBudget;
use kube::api::ListParams;
use kube::runtime::controller::{Action, Controller};
use kube::runtime::watcher;
use kube::{Api, Client};
use tracing::{debug, info, warn};

use crate::config::ManagerConfig;
use crate::controller::common::ReconcileError;
use crate::controller::jjmeta::JjMetaReconciler;
use crate::controller::jjrepository::JjRepositoryReconciler;
use crate::controller::jjserver::JjServerReconciler;
use crate::controller::jjvfs::{JjVfsReconciler, VfsRepoIndex};
use crate::leader::ShutdownHub;
use crate::metrics::OperatorMetrics;

fn error_policy<K, C>(_obj: Arc<K>, err: &ReconcileError, _ctx: Arc<C>) -> Action {
    warn!(error = %err, "reconcile failed; requeueing");
    Action::requeue(Duration::from_secs(5))
}

async fn reconcile_jjserver(
    obj: Arc<JjServer>,
    ctx: Arc<JjServerReconciler>,
) -> Result<Action, ReconcileError> {
    let res = ctx.reconcile_obj((*obj).clone()).await;
    ctx.metrics.record_reconcile("jjserver", res.is_ok());
    res
}

async fn reconcile_jjmeta(
    obj: Arc<JjMeta>,
    ctx: Arc<JjMetaReconciler>,
) -> Result<Action, ReconcileError> {
    let res = ctx.reconcile_obj((*obj).clone()).await;
    ctx.metrics.record_reconcile("jjmeta", res.is_ok());
    res
}

async fn reconcile_jjrepository(
    obj: Arc<JjRepository>,
    ctx: Arc<JjRepositoryReconciler>,
) -> Result<Action, ReconcileError> {
    let res = ctx.reconcile_obj((*obj).clone()).await;
    ctx.metrics.record_reconcile("jjrepository", res.is_ok());
    res
}

async fn reconcile_jjvfs(
    obj: Arc<JjVfs>,
    ctx: Arc<JjVfsReconciler>,
) -> Result<Action, ReconcileError> {
    let res = ctx.reconcile_obj((*obj).clone()).await;
    ctx.metrics.record_reconcile("jjvfs", res.is_ok());
    res
}

/// Runs all four `kube::runtime::Controller` loops concurrently for `cfg.namespace` until
/// `shutdown_hub` triggers graceful shutdown.
pub async fn run_all_controllers(
    client: Client,
    cfg: &ManagerConfig,
    metrics: Arc<OperatorMetrics>,
    shutdown_hub: ShutdownHub,
) -> Result<()> {
    let ns = cfg.namespace.clone();
    info!(namespace = %ns, "starting jj-server-operator controllers");

    let srv_rec = Arc::new(JjServerReconciler::new(
        client.clone(),
        cfg.build_options,
        Arc::clone(&metrics),
    ));
    let meta_rec = Arc::new(JjMetaReconciler::new(
        client.clone(),
        cfg.build_options,
        Arc::clone(&metrics),
    ));
    let repo_rec = Arc::new(JjRepositoryReconciler::new(
        client.clone(),
        cfg.operator_image.clone(),
        cfg.token_file.clone(),
        cfg.build_options,
        Arc::clone(&metrics),
    ));
    let vfs_index = Arc::new(VfsRepoIndex::new());
    let vfs_api_seed: Api<JjVfs> = Api::namespaced(client.clone(), &ns);
    match vfs_api_seed.list(&ListParams::default()).await {
        Ok(list) => {
            for item in &list.items {
                if let Some(name) = item.metadata.name.as_deref() {
                    vfs_index.record(&ns, name, &item.spec.repository_ref.name);
                }
            }
        }
        Err(err) => {
            warn!(error = %err, namespace = %ns, "initial JjVfs list for watch index failed; continuing");
        }
    }
    let vfs_rec = Arc::new(JjVfsReconciler::new(
        client.clone(),
        Arc::clone(&vfs_index),
        Arc::clone(&metrics),
    ));

    let srv_shutdown = shutdown_hub.subscribe();
    let srv_client = client.clone();
    let srv_ns = ns.clone();
    let srv_fut = async move {
        Controller::new(
            Api::<JjServer>::namespaced(srv_client.clone(), &srv_ns),
            watcher::Config::default(),
        )
        .owns(
            Api::<ConfigMap>::namespaced(srv_client.clone(), &srv_ns),
            watcher::Config::default(),
        )
        .owns(
            Api::<Job>::namespaced(srv_client.clone(), &srv_ns),
            watcher::Config::default(),
        )
        .owns(
            Api::<Deployment>::namespaced(srv_client.clone(), &srv_ns),
            watcher::Config::default(),
        )
        .owns(
            Api::<Service>::namespaced(srv_client.clone(), &srv_ns),
            watcher::Config::default(),
        )
        .owns(
            Api::<PodDisruptionBudget>::namespaced(srv_client.clone(), &srv_ns),
            watcher::Config::default(),
        )
        .owns(
            Api::<NetworkPolicy>::namespaced(srv_client, &srv_ns),
            watcher::Config::default(),
        )
        .graceful_shutdown_on(srv_shutdown)
        .run(
            reconcile_jjserver,
            error_policy::<JjServer, JjServerReconciler>,
            srv_rec,
        )
        .for_each(|res| async move {
            match res {
                Ok((obj, _)) => debug!(controller = "jjserver", object = %obj.name, "reconciled"),
                Err(err) => warn!(controller = "jjserver", error = %err, "controller error"),
            }
        })
        .await;
    };

    let meta_shutdown = shutdown_hub.subscribe();
    let meta_client = client.clone();
    let meta_ns = ns.clone();
    let meta_fut = async move {
        Controller::new(
            Api::<JjMeta>::namespaced(meta_client.clone(), &meta_ns),
            watcher::Config::default(),
        )
        .owns(
            Api::<Job>::namespaced(meta_client.clone(), &meta_ns),
            watcher::Config::default(),
        )
        .owns(
            Api::<Deployment>::namespaced(meta_client.clone(), &meta_ns),
            watcher::Config::default(),
        )
        .owns(
            Api::<Service>::namespaced(meta_client, &meta_ns),
            watcher::Config::default(),
        )
        .graceful_shutdown_on(meta_shutdown)
        .run(
            reconcile_jjmeta,
            error_policy::<JjMeta, JjMetaReconciler>,
            meta_rec,
        )
        .for_each(|res| async move {
            match res {
                Ok((obj, _)) => debug!(controller = "jjmeta", object = %obj.name, "reconciled"),
                Err(err) => warn!(controller = "jjmeta", error = %err, "controller error"),
            }
        })
        .await;
    };

    let repo_shutdown = shutdown_hub.subscribe();
    let repo_client = client.clone();
    let repo_ns = ns.clone();
    let repo_fut = async move {
        Controller::new(
            Api::<JjRepository>::namespaced(repo_client.clone(), &repo_ns),
            watcher::Config::default(),
        )
        .owns(
            Api::<Job>::namespaced(repo_client.clone(), &repo_ns),
            watcher::Config::default(),
        )
        .owns(
            Api::<CronJob>::namespaced(repo_client, &repo_ns),
            watcher::Config::default(),
        )
        .graceful_shutdown_on(repo_shutdown)
        .run(
            reconcile_jjrepository,
            error_policy::<JjRepository, JjRepositoryReconciler>,
            repo_rec,
        )
        .for_each(|res| async move {
            match res {
                Ok((obj, _)) => {
                    debug!(controller = "jjrepository", object = %obj.name, "reconciled")
                }
                Err(err) => warn!(controller = "jjrepository", error = %err, "controller error"),
            }
        })
        .await;
    };

    let vfs_shutdown = shutdown_hub.subscribe();
    let vfs_client = client;
    let vfs_ns = ns;
    let watch_index = Arc::clone(&vfs_index);
    let vfs_fut = async move {
        Controller::new(
            Api::<JjVfs>::namespaced(vfs_client.clone(), &vfs_ns),
            watcher::Config::default(),
        )
        .owns(
            Api::<ConfigMap>::namespaced(vfs_client.clone(), &vfs_ns),
            watcher::Config::default(),
        )
        .watches(
            Api::<JjRepository>::namespaced(vfs_client, &vfs_ns),
            watcher::Config::default(),
            move |repo| watch_index.refs_for_repository(&repo),
        )
        .graceful_shutdown_on(vfs_shutdown)
        .run(
            reconcile_jjvfs,
            error_policy::<JjVfs, JjVfsReconciler>,
            vfs_rec,
        )
        .for_each(|res| async move {
            match res {
                Ok((obj, _)) => debug!(controller = "jjvfs", object = %obj.name, "reconciled"),
                Err(err) => warn!(controller = "jjvfs", error = %err, "controller error"),
            }
        })
        .await;
    };

    tokio::join!(srv_fut, meta_fut, repo_fut, vfs_fut);
    Ok(())
}
