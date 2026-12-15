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

use std::net::SocketAddr;
use std::time::Duration;

use clap::Parser;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::{error, info, warn};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use jj_server::auth::OrchestratorMode;
use jj_server::config::{BlobStoreBackendKind, ServerConfig, StoreBackendKind};
use jj_server::{
    admin, build_admin_app_with_health, build_data_app_with_health, limits, mark_data_not_serving,
    serve_listener_with_graceful_shutdown, store, AppState, ListenerServeOptions,
};

async fn wait_for_shutdown_signal() -> &'static str {
    #[cfg(unix)]
    {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sigterm) => {
                tokio::select! {
                    res = tokio::signal::ctrl_c() => {
                        if let Err(err) = res {
                            warn!(error = %err, "SIGINT listener failed");
                        }
                        "SIGINT"
                    }
                    _ = sigterm.recv() => "SIGTERM",
                }
            }
            Err(err) => {
                warn!(error = %err, "failed to install SIGTERM handler; listening for SIGINT only");
                let _ = tokio::signal::ctrl_c().await;
                "SIGINT"
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        "SIGINT"
    }
}

fn extract_task_err(
    listener: &'static str,
    res: Result<std::io::Result<()>, tokio::task::JoinError>,
) -> Option<Box<dyn std::error::Error>> {
    match res {
        Ok(Ok(())) => None,
        Ok(Err(err)) => Some(format!("{listener} listener failed: {err}").into()),
        Err(join_err) => Some(format!("{listener} listener task failed: {join_err}").into()),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer())
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "jj_server=info".into()),
        )
        .init();

    let mut config = ServerConfig::parse();
    config
        .apply_effective_overrides()
        .map_err(|msg| std::io::Error::new(std::io::ErrorKind::InvalidInput, msg))?;
    let grpc_max_message_bytes =
        limits::validate_grpc_max_message_bytes(config.grpc_max_message_bytes)
            .map_err(|msg| std::io::Error::new(std::io::ErrorKind::InvalidInput, msg))?;

    if config.migrate_only {
        let schema_version = store::run_migrations(&config).await?;
        info!(schema_version = %schema_version, "SQL schema migrations applied");
        return Ok(());
    }

    let data_addr: SocketAddr = format!("{}:{}", config.host, config.grpc_port).parse()?;
    let admin_addr: SocketAddr = format!("{}:{}", config.host, config.admin_port).parse()?;

    let state = AppState::from_config(config).await?;
    let orchestrator_mode = match state.config.orchestrator_mode {
        Some(OrchestratorMode::K8s) => "k8s",
        Some(OrchestratorMode::Substrate) => "substrate",
        None => match OrchestratorMode::from_env() {
            Ok((OrchestratorMode::K8s, _)) => "k8s",
            _ => "substrate",
        },
    };
    let enable_workspaces_api = state.config.enable_workspaces_api;
    let enable_store_api = state.config.enable_store_api;
    let store_backend = match state.config.store_backend {
        StoreBackendKind::Memory => "memory",
        StoreBackendKind::Postgres => "postgres",
        StoreBackendKind::Sqlite => "sqlite",
        StoreBackendKind::SpannerPostgres => "spanner-postgres",
        StoreBackendKind::SpannerGraph => "spanner-graph",
    };
    let blob_store_backend = match state.config.blob_store_backend {
        BlobStoreBackendKind::S3 => "minio",
        BlobStoreBackendKind::Local => "local",
        BlobStoreBackendKind::Gcs => "gcs",
    };
    let bazel_enabled = state.config.bazel_enabled;
    let (data_app, mut data_health) = build_data_app_with_health(state.clone()).await;
    let (admin_app, mut admin_health) = build_admin_app_with_health(state).await;

    let data_listener = TcpListener::bind(data_addr).await?;
    let admin_listener = TcpListener::bind(admin_addr).await?;
    info!(
        grpc_addr = %data_listener.local_addr()?,
        admin_addr = %admin_listener.local_addr()?,
        orchestrator_mode,
        enable_workspaces_api,
        enable_store_api,
        store_backend,
        blob_store_backend,
        bazel_enabled,
        grpc_max_message_bytes,
        http2_keepalive_secs = limits::HTTP2_KEEPALIVE_INTERVAL.as_secs(),
        admin_header_read_timeout_secs = limits::ADMIN_HEADER_READ_TIMEOUT.as_secs(),
        graceful_drain_timeout_secs = limits::GRACEFUL_DRAIN_TIMEOUT.as_secs(),
        "jj-server listening"
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut data_task = tokio::spawn(serve_listener_with_graceful_shutdown(
        data_listener,
        data_app,
        ListenerServeOptions::data_defaults(),
        shutdown_rx.clone(),
        limits::GRACEFUL_DRAIN_TIMEOUT,
    ));
    let mut admin_task = tokio::spawn(serve_listener_with_graceful_shutdown(
        admin_listener,
        admin_app,
        ListenerServeOptions::admin_defaults(),
        shutdown_rx,
        limits::GRACEFUL_DRAIN_TIMEOUT,
    ));

    let mut listener_err: Option<Box<dyn std::error::Error>> = None;
    let mut data_done = false;
    let mut admin_done = false;

    tokio::select! {
        res = &mut data_task => {
            data_done = true;
            listener_err = extract_task_err("data", res);
        }
        res = &mut admin_task => {
            admin_done = true;
            listener_err = extract_task_err("admin", res);
        }
        sig = wait_for_shutdown_signal() => {
            info!(
                signal = sig,
                drain_timeout_secs = limits::GRACEFUL_DRAIN_TIMEOUT.as_secs(),
                "received shutdown signal; marking health NotServing and draining listeners"
            );
        }
    }

    if let Some(ref mut reporter) = data_health {
        mark_data_not_serving(reporter).await;
    }
    admin::mark_admin_not_serving(&mut admin_health).await;
    // Allow active `grpc.health.v1.Health/Watch` tasks one turn to flush `NotServing` before
    // initiating HTTP/2 GOAWAY across active connections.
    tokio::task::yield_now().await;

    let _ = shutdown_tx.send(true);

    let outer_timeout = limits::GRACEFUL_DRAIN_TIMEOUT + Duration::from_secs(1);
    let drain_outcome = tokio::time::timeout(outer_timeout, async {
        tokio::join!(
            async {
                if data_done {
                    None
                } else {
                    extract_task_err("data", (&mut data_task).await)
                }
            },
            async {
                if admin_done {
                    None
                } else {
                    extract_task_err("admin", (&mut admin_task).await)
                }
            },
        )
    })
    .await;

    match drain_outcome {
        Ok((data_err, admin_err)) => {
            if listener_err.is_none() {
                listener_err = data_err.or(admin_err);
            }
        }
        Err(_) => {
            warn!(
                timeout_secs = outer_timeout.as_secs(),
                "outer drain timeout elapsed; aborting listener tasks"
            );
            if !data_done {
                data_task.abort();
            }
            if !admin_done {
                admin_task.abort();
            }
        }
    }

    drop(data_health);
    drop(admin_health);

    if let Some(err) = listener_err {
        error!(error = %err, "jj-server exiting due to listener error");
        return Err(err);
    }

    info!("jj-server drained and closed cleanly");
    Ok(())
}
