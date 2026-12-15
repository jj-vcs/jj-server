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

use std::sync::Arc;
use std::time::Duration;

use jj_server_operator_manager::leader::{
    run_with_leader_election, LeaseConfig, LeaseElector, ShutdownHub,
};
use jj_server_operator_manager::{OperatorMetrics, CANONICAL_LEADER_ELECTION_ID};
use k8s_openapi::api::coordination::v1::Lease;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::MicroTime;
use k8s_openapi::chrono::{Duration as ChronoDuration, Utc};
use kube::api::PostParams;
use kube::Api;

use crate::common::FakeK8sServer;

#[tokio::test]
async fn lease_acquire_renew_standby_takeover_and_release() {
    let server = FakeK8sServer::start().await;
    let client = server.client();
    let ns = "jj-server-system";

    let mut cfg_a = LeaseConfig::new(CANONICAL_LEADER_ELECTION_ID, ns);
    cfg_a.identity = "replica-a".to_string();
    cfg_a.lease_duration = Duration::from_secs(15);

    let mut cfg_b = LeaseConfig::new(CANONICAL_LEADER_ELECTION_ID, ns);
    cfg_b.identity = "replica-b".to_string();
    cfg_b.lease_duration = Duration::from_secs(15);

    let elector_a = LeaseElector::new(client.clone(), cfg_a);
    let elector_b = LeaseElector::new(client.clone(), cfg_b);

    // Replica A creates and acquires the canonical Lease.
    assert!(elector_a.try_acquire_or_renew().await.unwrap());

    let lease_api: Api<Lease> = Api::namespaced(client.clone(), ns);
    let lease = lease_api.get(CANONICAL_LEADER_ELECTION_ID).await.unwrap();
    let spec = lease.spec.as_ref().unwrap();
    assert_eq!(spec.holder_identity.as_deref(), Some("replica-a"));
    assert_eq!(spec.lease_transitions, Some(0));

    // Replica B cannot steal a non-expired Lease.
    assert!(!elector_b.try_acquire_or_renew().await.unwrap());

    // Replica A renews without incrementing transitions.
    assert!(elector_a.try_acquire_or_renew().await.unwrap());
    let renewed = lease_api.get(CANONICAL_LEADER_ELECTION_ID).await.unwrap();
    assert_eq!(renewed.spec.as_ref().unwrap().lease_transitions, Some(0));

    // Expire the Lease renewTime -> Replica B takes over and increments leaseTransitions.
    let mut expired = renewed.clone();
    expired.spec.as_mut().unwrap().renew_time =
        Some(MicroTime(Utc::now() - ChronoDuration::seconds(30)));
    lease_api
        .replace(
            CANONICAL_LEADER_ELECTION_ID,
            &PostParams::default(),
            &expired,
        )
        .await
        .unwrap();

    assert!(elector_b.try_acquire_or_renew().await.unwrap());
    let taken = lease_api.get(CANONICAL_LEADER_ELECTION_ID).await.unwrap();
    let taken_spec = taken.spec.as_ref().unwrap();
    assert_eq!(taken_spec.holder_identity.as_deref(), Some("replica-b"));
    assert_eq!(taken_spec.lease_transitions, Some(1));

    // Replica A now sees Lease lost.
    assert!(!elector_a.try_acquire_or_renew().await.unwrap());

    // Replica B releases the Lease -> Replica A can immediately acquire.
    elector_b.release().await.unwrap();
    let released = lease_api.get(CANONICAL_LEADER_ELECTION_ID).await.unwrap();
    assert!(released.spec.as_ref().unwrap().holder_identity.is_none());

    assert!(elector_a.try_acquire_or_renew().await.unwrap());
    let reacquired = lease_api.get(CANONICAL_LEADER_ELECTION_ID).await.unwrap();
    assert_eq!(
        reacquired.spec.as_ref().unwrap().holder_identity.as_deref(),
        Some("replica-a")
    );
    assert_eq!(reacquired.spec.as_ref().unwrap().lease_transitions, Some(2));
}

#[tokio::test]
async fn run_with_leader_election_releases_lease_on_shutdown() {
    let server = FakeK8sServer::start().await;
    let client = server.client();
    let ns = "jj-server-system";

    let mut cfg = LeaseConfig::new(CANONICAL_LEADER_ELECTION_ID, ns);
    cfg.identity = "runner-1".to_string();
    cfg.lease_duration = Duration::from_secs(10);
    cfg.renew_interval = Duration::from_millis(50);
    cfg.retry_period = Duration::from_millis(20);

    let elector = LeaseElector::new(client.clone(), cfg);
    let metrics = Arc::new(OperatorMetrics::default());
    let process_hub = ShutdownHub::new();
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();

    let runner_hub = process_hub.clone();
    let runner_metrics = Arc::clone(&metrics);
    let task = tokio::spawn(async move {
        run_with_leader_election(
            elector,
            runner_metrics,
            runner_hub.subscribe(),
            move |ctrl_hub| async move {
                let _ = started_tx.send(());
                ctrl_hub.subscribe().await;
                Ok(())
            },
        )
        .await
    });

    started_rx.await.expect("leader callback started");
    assert!(metrics
        .render_prometheus()
        .contains("jj_server_operator_leader_elected 1"));

    process_hub.trigger();
    task.await.unwrap().unwrap();

    assert!(metrics
        .render_prometheus()
        .contains("jj_server_operator_leader_elected 0"));
    let lease_api: Api<Lease> = Api::namespaced(client, ns);
    let lease = lease_api.get(CANONICAL_LEADER_ELECTION_ID).await.unwrap();
    assert!(lease.spec.as_ref().unwrap().holder_identity.is_none());
}

#[tokio::test]
async fn shutdown_hub_atomic_subscribe_and_trigger() {
    let hub = ShutdownHub::new();
    let pre = hub.subscribe();
    hub.trigger();
    let post = hub.subscribe();

    tokio::time::timeout(Duration::from_secs(1), pre)
        .await
        .expect("pre-trigger subscriber resolves immediately");
    tokio::time::timeout(Duration::from_secs(1), post)
        .await
        .expect("post-trigger subscriber resolves immediately");
}

#[tokio::test]
async fn run_with_leader_election_returns_err_and_skips_release_on_lease_loss() {
    let server = FakeK8sServer::start().await;
    let client = server.client();
    let ns = "jj-server-system";

    let mut cfg = LeaseConfig::new(CANONICAL_LEADER_ELECTION_ID, ns);
    cfg.identity = "runner-1".to_string();
    cfg.lease_duration = Duration::from_secs(10);
    cfg.renew_deadline = Duration::from_secs(6);
    cfg.renew_interval = Duration::from_millis(40);
    cfg.retry_period = Duration::from_millis(20);
    assert!(cfg.effective_renew_deadline() < cfg.lease_duration);

    let elector = LeaseElector::new(client.clone(), cfg);
    let metrics = Arc::new(OperatorMetrics::default());
    let process_hub = ShutdownHub::new();
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();

    let runner_hub = process_hub.clone();
    let runner_metrics = Arc::clone(&metrics);
    let task = tokio::spawn(async move {
        run_with_leader_election(
            elector,
            runner_metrics,
            runner_hub.subscribe(),
            move |ctrl_hub| async move {
                let _ = started_tx.send(());
                ctrl_hub.subscribe().await;
                Ok(())
            },
        )
        .await
    });

    started_rx.await.expect("leader callback started");

    // Simulate another replica taking over the Lease while runner-1 is active.
    let lease_api: Api<Lease> = Api::namespaced(client.clone(), ns);
    let mut lease = lease_api.get(CANONICAL_LEADER_ELECTION_ID).await.unwrap();
    lease.spec.as_mut().unwrap().holder_identity = Some("replica-other".to_string());
    lease.spec.as_mut().unwrap().renew_time = Some(MicroTime(Utc::now()));
    lease_api
        .replace(CANONICAL_LEADER_ELECTION_ID, &PostParams::default(), &lease)
        .await
        .unwrap();

    let res = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("leader task exits promptly after lease loss")
        .expect("task join");
    let err = res.expect_err("lease loss must return Err so Kubernetes restarts replica");
    assert!(
        err.to_string().contains("lost leader election Lease"),
        "unexpected error: {err}"
    );
    assert!(metrics
        .render_prometheus()
        .contains("jj_server_operator_leader_elected 0"));

    // Lease must still belong to replica-other (release skipped on lease loss).
    let after = lease_api.get(CANONICAL_LEADER_ELECTION_ID).await.unwrap();
    assert_eq!(
        after.spec.as_ref().unwrap().holder_identity.as_deref(),
        Some("replica-other")
    );
}
