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

use anyhow::{Context, Result};
use axum::extract::State;
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use tokio::net::TcpListener;
use tracing::info;

use crate::leader::ShutdownSignal;
use crate::metrics::OperatorMetrics;

/// Axum router serving Kubernetes liveness (`/healthz`) and readiness (`/readyz`) probes.
pub fn health_router() -> Router {
    Router::new()
        .route("/healthz", get(ok_probe))
        .route("/readyz", get(ok_probe))
}

async fn ok_probe() -> impl IntoResponse {
    (StatusCode::OK, "ok")
}

/// Axum router serving Prometheus metrics exposition on `/metrics`.
pub fn metrics_router(metrics: Arc<OperatorMetrics>) -> Router {
    Router::new()
        .route("/metrics", get(render_metrics))
        .with_state(metrics)
}

async fn render_metrics(State(metrics): State<Arc<OperatorMetrics>>) -> impl IntoResponse {
    let body = metrics.render_prometheus();
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
        )],
        body,
    )
}

/// Binds a `TcpListener` on `bind_addr` so startup fails fast if the port is unavailable.
pub async fn bind_http(name: &'static str, bind_addr: &str) -> Result<TcpListener> {
    let listener = TcpListener::bind(bind_addr)
        .await
        .with_context(|| format!("binding {name} server on {bind_addr}"))?;
    info!(server = name, addr = %bind_addr, "HTTP server listening");
    Ok(listener)
}

/// Serves `router` on an already-bound `listener` until `shutdown` resolves.
pub async fn serve_bound_http(
    name: &'static str,
    listener: TcpListener,
    router: Router,
    shutdown: ShutdownSignal,
) -> Result<()> {
    let addr = listener
        .local_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|_| "<unknown>".to_string());
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown)
        .await
        .with_context(|| format!("serving {name} HTTP server on {addr}"))
}

/// Binds `bind_addr` and serves `router` until `shutdown` resolves.
pub async fn serve_http(
    name: &'static str,
    bind_addr: String,
    router: Router,
    shutdown: ShutdownSignal,
) -> Result<()> {
    let listener = bind_http(name, &bind_addr).await?;
    serve_bound_http(name, listener, router, shutdown).await
}
