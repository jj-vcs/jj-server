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
use std::process::ExitCode;
use std::sync::Arc;

use anyhow::Result;
use jj_server_operator_manager::config::{normalize_bind_address, parse_manager_config};
use jj_server_operator_manager::controller::run_all_controllers;
use jj_server_operator_manager::http::{
    bind_http, health_router, metrics_router, serve_bound_http,
};
use jj_server_operator_manager::leader::{
    run_with_leader_election, LeaseConfig, LeaseElector, ShutdownHub,
};
use jj_server_operator_manager::OperatorMetrics;
use kube::Client;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> ExitCode {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_target(true)
        .init();

    let args: Vec<String> = env::args().skip(1).collect();
    let cfg = match parse_manager_config(&args, |k| env::var(k).ok()) {
        Ok(cfg) => cfg,
        Err(err) => {
            eprintln!("flag error: {err}");
            return ExitCode::from(2);
        }
    };

    if let Err(err) = run(cfg).await {
        error!(error = %err, "problem running jj-server-operator manager");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

async fn run(cfg: jj_server_operator_manager::ManagerConfig) -> Result<()> {
    let metrics = Arc::new(OperatorMetrics::default());
    let process_hub = ShutdownHub::new();

    let signal_hub = process_hub.clone();
    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        info!("received termination signal; shutting down");
        signal_hub.trigger();
    });

    // Bind health and metrics listeners before spawning so port conflicts fail fast at startup.
    let mut http_tasks = Vec::new();
    if let Some(probe_addr) = normalize_bind_address(&cfg.health_probe_bind_address) {
        let listener = bind_http("health-probe", &probe_addr).await?;
        let shutdown = process_hub.subscribe();
        http_tasks.push(tokio::spawn(async move {
            serve_bound_http("health-probe", listener, health_router(), shutdown).await
        }));
    }
    if let Some(metrics_addr) = normalize_bind_address(&cfg.metrics_bind_address) {
        let listener = bind_http("metrics", &metrics_addr).await?;
        let shutdown = process_hub.subscribe();
        let m = Arc::clone(&metrics);
        http_tasks.push(tokio::spawn(async move {
            serve_bound_http("metrics", listener, metrics_router(m), shutdown).await
        }));
    }

    let client = Client::try_default().await?;
    info!(
        namespace = %cfg.namespace,
        leader_elect = cfg.leader_elect,
        leader_election_id = %cfg.leader_election_id,
        orchestrator_mode = ?cfg.build_options.orchestrator_mode,
        bazel_enabled = cfg.build_options.bazel_enabled,
        "starting jj-server-operator manager"
    );

    let run_result = if cfg.leader_elect {
        let elector = LeaseElector::new(
            client.clone(),
            LeaseConfig::new(cfg.leader_election_id.clone(), cfg.namespace.clone()),
        );
        let run_cfg = cfg.clone();
        let run_metrics = Arc::clone(&metrics);
        run_with_leader_election(
            elector,
            Arc::clone(&metrics),
            process_hub.subscribe(),
            move |controller_hub| async move {
                run_all_controllers(client, &run_cfg, run_metrics, controller_hub).await
            },
        )
        .await
    } else {
        metrics.set_leader_elected(true);
        let res =
            run_all_controllers(client, &cfg, Arc::clone(&metrics), process_hub.clone()).await;
        metrics.set_leader_elected(false);
        res
    };

    process_hub.trigger();
    for handle in http_tasks {
        let _ = handle.await;
    }

    run_result
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm =
            signal(SignalKind::terminate()).expect("failed to install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
