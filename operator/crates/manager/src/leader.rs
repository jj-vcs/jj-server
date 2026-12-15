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

use std::env;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Poll};
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use k8s_openapi::api::coordination::v1::{Lease, LeaseSpec};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{MicroTime, ObjectMeta};
use k8s_openapi::chrono::{Duration as ChronoDuration, Utc};
use kube::api::PostParams;
use kube::{Api, Client};
use tokio::sync::oneshot;
use tracing::{info, warn};

use crate::controller::common::{is_conflict, is_not_found};
use crate::metrics::OperatorMetrics;

/// `Send + Sync + 'static` shutdown future compatible with `kube::runtime::Controller::graceful_shutdown_on`.
pub struct ShutdownSignal(Mutex<oneshot::Receiver<()>>);

impl Future for ShutdownSignal {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        let mut rx = self.0.lock().unwrap();
        match Pin::new(&mut *rx).poll(cx) {
            Poll::Ready(_) => Poll::Ready(()),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Fan-out coordinator distributing one-shot shutdown signals to tasks and controllers.
#[derive(Clone, Default)]
pub struct ShutdownHub {
    state: Arc<Mutex<(bool, Vec<oneshot::Sender<()>>)>>,
}

impl ShutdownHub {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn subscribe(&self) -> ShutdownSignal {
        let (tx, rx) = oneshot::channel();
        let mut guard = self.state.lock().unwrap();
        if guard.0 {
            let _ = tx.send(());
        } else {
            guard.1.push(tx);
        }
        ShutdownSignal(Mutex::new(rx))
    }

    pub fn trigger(&self) {
        let senders = {
            let mut guard = self.state.lock().unwrap();
            guard.0 = true;
            std::mem::take(&mut guard.1)
        };
        for tx in senders {
            let _ = tx.send(());
        }
    }
}

/// Configuration for `coordination.k8s.io/v1` Lease leader election.
#[derive(Debug, Clone)]
pub struct LeaseConfig {
    pub name: String,
    pub namespace: String,
    pub identity: String,
    pub lease_duration: Duration,
    /// Maximum elapsed time without a successful renew before stepping down (strictly `< lease_duration`).
    pub renew_deadline: Duration,
    pub renew_interval: Duration,
    pub retry_period: Duration,
}

impl LeaseConfig {
    pub fn new(name: impl Into<String>, namespace: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            namespace: namespace.into(),
            identity: default_holder_identity(),
            lease_duration: Duration::from_secs(15),
            renew_deadline: Duration::from_secs(10),
            renew_interval: Duration::from_secs(5),
            retry_period: Duration::from_secs(2),
        }
    }

    /// Returns the effective renew deadline clamped strictly below `lease_duration`.
    pub fn effective_renew_deadline(&self) -> Duration {
        let max_deadline = self
            .lease_duration
            .saturating_sub(Duration::from_millis(1))
            .max(Duration::from_millis(1));
        self.renew_deadline.min(max_deadline)
    }
}

/// Generates a unique Lease holder identity from `POD_NAME`/`HOSTNAME` and process ID.
pub fn default_holder_identity() -> String {
    let host = env::var("POD_NAME")
        .or_else(|_| env::var("HOSTNAME"))
        .unwrap_or_else(|_| "jj-server-operator".to_string());
    format!("{host}-{}", std::process::id())
}

/// Pure-Rust `coordination.k8s.io/v1` `Lease` leader elector with renew, expiry takeover,
/// and release-on-shutdown semantics.
#[derive(Clone)]
pub struct LeaseElector {
    api: Api<Lease>,
    config: LeaseConfig,
}

impl LeaseElector {
    pub fn new(client: Client, config: LeaseConfig) -> Self {
        let api = Api::namespaced(client, &config.namespace);
        Self { api, config }
    }

    pub fn identity(&self) -> &str {
        &self.config.identity
    }

    pub fn config(&self) -> &LeaseConfig {
        &self.config
    }

    /// Attempts to acquire or renew the configured Lease.
    /// Returns `Ok(true)` if this replica holds the Lease after this call, `Ok(false)` otherwise.
    pub async fn try_acquire_or_renew(&self) -> Result<bool> {
        let now = Utc::now();
        let dur_secs = self.config.lease_duration.as_secs().max(1) as i32;

        match self.api.get(&self.config.name).await {
            Ok(mut existing) => {
                let spec = existing.spec.get_or_insert_with(LeaseSpec::default);
                let current_holder = spec.holder_identity.as_deref().map(str::trim).unwrap_or("");

                if current_holder == self.config.identity {
                    spec.lease_duration_seconds = Some(dur_secs);
                    spec.renew_time = Some(MicroTime(now));
                    if spec.acquire_time.is_none() {
                        spec.acquire_time = Some(MicroTime(now));
                    }
                    match self
                        .api
                        .replace(&self.config.name, &PostParams::default(), &existing)
                        .await
                    {
                        Ok(_) => Ok(true),
                        Err(err) if is_conflict(&err) => Ok(false),
                        Err(err) => Err(err).context("renewing leader Lease"),
                    }
                } else {
                    let existing_dur = spec.lease_duration_seconds.unwrap_or(dur_secs).max(1);
                    let expired = current_holder.is_empty()
                        || match spec.renew_time.as_ref().or(spec.acquire_time.as_ref()) {
                            None => true,
                            Some(ts) => {
                                ts.0 + ChronoDuration::seconds(i64::from(existing_dur)) <= now
                            }
                        };
                    if !expired {
                        return Ok(false);
                    }

                    let prev_transitions = spec.lease_transitions.unwrap_or(0);
                    let transitions =
                        if current_holder.is_empty() && spec.lease_transitions.is_none() {
                            0
                        } else {
                            prev_transitions + 1
                        };
                    spec.holder_identity = Some(self.config.identity.clone());
                    spec.lease_duration_seconds = Some(dur_secs);
                    spec.acquire_time = Some(MicroTime(now));
                    spec.renew_time = Some(MicroTime(now));
                    spec.lease_transitions = Some(transitions);

                    match self
                        .api
                        .replace(&self.config.name, &PostParams::default(), &existing)
                        .await
                    {
                        Ok(_) => Ok(true),
                        Err(err) if is_conflict(&err) => Ok(false),
                        Err(err) => Err(err).context("taking over expired leader Lease"),
                    }
                }
            }
            Err(err) if is_not_found(&err) => {
                let lease = Lease {
                    metadata: ObjectMeta {
                        name: Some(self.config.name.clone()),
                        namespace: Some(self.config.namespace.clone()),
                        ..Default::default()
                    },
                    spec: Some(LeaseSpec {
                        holder_identity: Some(self.config.identity.clone()),
                        lease_duration_seconds: Some(dur_secs),
                        acquire_time: Some(MicroTime(now)),
                        renew_time: Some(MicroTime(now)),
                        lease_transitions: Some(0),
                        ..Default::default()
                    }),
                };
                match self.api.create(&PostParams::default(), &lease).await {
                    Ok(_) => Ok(true),
                    Err(err) if is_conflict(&err) => Ok(false),
                    Err(err) => Err(err).context("creating leader Lease"),
                }
            }
            Err(err) => Err(err).context("fetching leader Lease"),
        }
    }

    /// Releases the Lease if still held by this replica so a standby replica can immediately take over.
    pub async fn release(&self) -> Result<()> {
        let mut existing = match self.api.get(&self.config.name).await {
            Ok(lease) => lease,
            Err(err) if is_not_found(&err) => return Ok(()),
            Err(err) => return Err(err).context("fetching leader Lease for release"),
        };
        let spec = existing.spec.get_or_insert_with(LeaseSpec::default);
        if spec.holder_identity.as_deref() != Some(self.config.identity.as_str()) {
            return Ok(());
        }
        spec.holder_identity = None;
        spec.lease_duration_seconds = Some(1);
        spec.renew_time = Some(MicroTime(Utc::now()));
        match self
            .api
            .replace(&self.config.name, &PostParams::default(), &existing)
            .await
        {
            Ok(_) => Ok(()),
            Err(err) if is_conflict(&err) || is_not_found(&err) => Ok(()),
            Err(err) => Err(err).context("releasing leader Lease"),
        }
    }
}

/// Acquires the leader Lease, runs `run_while_leader` with a dedicated shutdown hub,
/// renews the Lease until shutdown or Lease loss, and releases the Lease on exit.
pub async fn run_with_leader_election<F, Fut>(
    elector: LeaseElector,
    metrics: Arc<OperatorMetrics>,
    process_shutdown: ShutdownSignal,
    run_while_leader: F,
) -> Result<()>
where
    F: FnOnce(ShutdownHub) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    tokio::pin!(process_shutdown);

    info!(
        lease = %elector.config().name,
        namespace = %elector.config().namespace,
        identity = %elector.identity(),
        "attempting to acquire leader election Lease"
    );

    loop {
        match elector.try_acquire_or_renew().await {
            Ok(true) => break,
            Ok(false) => {}
            Err(err) => {
                warn!(error = %err, "leader Lease acquire attempt failed; retrying");
            }
        }
        tokio::select! {
            _ = &mut process_shutdown => {
                info!("shutdown received before acquiring leader Lease");
                return Ok(());
            }
            _ = tokio::time::sleep(elector.config().retry_period) => {}
        }
    }

    info!(
        lease = %elector.config().name,
        identity = %elector.identity(),
        "acquired leader election Lease"
    );
    metrics.set_leader_elected(true);

    let controller_hub = ShutdownHub::new();
    let renew_hub = controller_hub.clone();
    let renew_elector = elector.clone();
    let renew_metrics = Arc::clone(&metrics);
    let lease_lost = Arc::new(AtomicBool::new(false));
    let renew_lost = Arc::clone(&lease_lost);
    let renew_stop = ShutdownHub::new();
    let mut renew_stop_rx = renew_stop.subscribe();

    let renew_task = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(renew_elector.config().renew_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await;
        let mut last_renewed = tokio::time::Instant::now();
        let renew_deadline = renew_elector.config().effective_renew_deadline();

        loop {
            tokio::select! {
                _ = &mut renew_stop_rx => break,
                _ = ticker.tick() => {
                    let remaining = renew_deadline.saturating_sub(last_renewed.elapsed());
                    if remaining.is_zero() {
                        warn!(identity = %renew_elector.identity(), "leader Lease renew deadline exceeded; stopping controllers");
                        renew_lost.store(true, Ordering::SeqCst);
                        renew_metrics.set_leader_elected(false);
                        renew_hub.trigger();
                        break;
                    }
                    let attempt = tokio::select! {
                        _ = &mut renew_stop_rx => break,
                        res = tokio::time::timeout(remaining, renew_elector.try_acquire_or_renew()) => res,
                    };
                    match attempt {
                        Ok(Ok(true)) => {
                            last_renewed = tokio::time::Instant::now();
                        }
                        Ok(Ok(false)) => {
                            warn!(identity = %renew_elector.identity(), "lost leader election Lease; stopping controllers");
                            renew_lost.store(true, Ordering::SeqCst);
                            renew_metrics.set_leader_elected(false);
                            renew_hub.trigger();
                            break;
                        }
                        Ok(Err(err)) => {
                            warn!(error = %err, "failed to renew leader Lease");
                            if last_renewed.elapsed() >= renew_deadline {
                                warn!(identity = %renew_elector.identity(), "leader Lease renew deadline exceeded after error; stopping controllers");
                                renew_lost.store(true, Ordering::SeqCst);
                                renew_metrics.set_leader_elected(false);
                                renew_hub.trigger();
                                break;
                            }
                        }
                        Err(_) => {
                            warn!(identity = %renew_elector.identity(), "leader Lease renew timed out past renew_deadline; stopping controllers");
                            renew_lost.store(true, Ordering::SeqCst);
                            renew_metrics.set_leader_elected(false);
                            renew_hub.trigger();
                            break;
                        }
                    }
                }
            }
        }
    });

    let ctrl_fut = run_while_leader(controller_hub.clone());
    tokio::pin!(ctrl_fut);

    let run_res = tokio::select! {
        res = &mut ctrl_fut => res,
        _ = &mut process_shutdown => {
            info!("shutdown signal received; stopping controllers and releasing Lease");
            controller_hub.trigger();
            ctrl_fut.await
        }
    };

    renew_stop.trigger();
    let _ = renew_task.await;
    metrics.set_leader_elected(false);

    if lease_lost.load(Ordering::SeqCst) {
        return Err(anyhow!(
            "lost leader election Lease {:?}; exiting so replica restarts cleanly",
            elector.config().name
        ));
    }

    if let Err(err) = elector.release().await {
        warn!(error = %err, "failed to release leader Lease on shutdown");
    } else {
        info!(lease = %elector.config().name, "released leader election Lease");
    }

    run_res
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shutdown_signal_satisfies_controller_bounds() {
        fn assert_bounds<F: Future<Output = ()> + Send + Sync + 'static>() {}
        assert_bounds::<ShutdownSignal>();
    }
}
