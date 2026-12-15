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

//! Binary entrypoint for `jj-meta`: serves `jjserver.v1.Provenance` over h2c gRPC
//! on `:50053` and HTTP health/readiness/graph probes on `:8080`, or applies schema
//! migrations when invoked with `--migrate-only`.

use std::process::ExitCode;

use jj_meta::auth::ensure_rustls_crypto_provider;
use jj_meta::config::CliConfig;

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    ensure_rustls_crypto_provider();

    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("jj_meta=info"));
    tracing_subscriber::fmt()
        .with_env_filter(env_filter)
        .with_ansi(false)
        .with_target(false)
        .init();

    let cfg = match CliConfig::parse_from_process() {
        Ok(cfg) => cfg,
        Err(err) => {
            tracing::error!("jj-meta configuration error: {err}");
            return ExitCode::FAILURE;
        }
    };

    if let Err(err) = jj_meta::run(cfg, |k| std::env::var(k).ok(), shutdown_signal()).await {
        tracing::error!("jj-meta error: {err}");
        return ExitCode::FAILURE;
    }

    ExitCode::SUCCESS
}
