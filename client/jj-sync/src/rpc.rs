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

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use anyhow::{Context, Result};
use jjserver_proto::jjserver::v1::{
    workspaces_client::WorkspacesClient, WriteChangesRequest, WriteChangesResponse,
};
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tonic::{Code, Request, Status};

pub type AuthInterceptorFn = fn(Request<()>) -> Result<Request<()>, Status>;
pub type AuthedChannel = InterceptedService<Channel, AuthInterceptorFn>;

/// Maximum gRPC message size for `jj-sync` client channels (`256 MiB`).
pub const MAX_GRPC_MESSAGE_BYTES: usize = 256 * 1024 * 1024;

/// Installs the `ring` crypto provider for `rustls` once per process.
pub fn install_rustls_provider() {
    static INIT: OnceLock<()> = OnceLock::new();
    INIT.get_or_init(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

/// Attaches the resolved actor bearer header when absent.
pub fn auth_interceptor(req: Request<()>) -> Result<Request<()>, Status> {
    jj_client_common::auth::auth_interceptor(req)
}

/// Returns a cached process-wide HTTP/2 `tonic` `Channel` for `endpoint_url`.
pub async fn shared_channel(endpoint_url: &str) -> Result<Channel> {
    install_rustls_provider();
    static CHANNELS: OnceLock<Mutex<HashMap<String, Channel>>> = OnceLock::new();
    let map_lock = CHANNELS.get_or_init(|| Mutex::new(HashMap::new()));
    let normalized = endpoint_url.trim().to_string();
    if let Some(ch) = map_lock.lock().unwrap().get(&normalized).cloned() {
        return Ok(ch);
    }

    let mut endpoint = Endpoint::from_shared(normalized.clone())
        .with_context(|| format!("invalid gRPC endpoint URL {normalized:?}"))?
        .connect_timeout(Duration::from_secs(2))
        .tcp_nodelay(true)
        .tcp_keepalive(Some(Duration::from_secs(10)))
        .http2_keep_alive_interval(Duration::from_secs(10))
        .keep_alive_while_idle(true);

    if normalized.starts_with("https://") {
        endpoint = endpoint
            .tls_config(ClientTlsConfig::new().with_webpki_roots())
            .context("configure rustls webpki roots")?;
    }

    let ch = endpoint.connect_lazy();
    let mut guard = map_lock.lock().unwrap();
    Ok(guard.entry(normalized).or_insert(ch).clone())
}

/// Wraps `shared_channel` with the actor bearer metadata interceptor.
pub async fn authed_channel(endpoint_url: &str) -> Result<AuthedChannel> {
    let ch = shared_channel(endpoint_url).await?;
    Ok(InterceptedService::new(
        ch,
        auth_interceptor as AuthInterceptorFn,
    ))
}

/// Retries transient `Code::Unavailable` gRPC errors up to 5 times with exponential backoff.
pub async fn retry_unavailable<F, Fut, T>(mut op: F) -> Result<T, Status>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, Status>>,
{
    let mut attempt = 0u32;
    loop {
        match op().await {
            Ok(val) => return Ok(val),
            Err(status) if status.code() == Code::Unavailable && attempt < 5 => {
                let delay_ms = 25u64 * (1u64 << attempt);
                attempt += 1;
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
            Err(status) => return Err(status),
        }
    }
}

/// Sends a `WriteChanges` batch to `jj-server` with `Unavailable` retries.
pub async fn write_changes(
    url: &str,
    req: WriteChangesRequest,
) -> Result<WriteChangesResponse, Status> {
    let svc = authed_channel(url)
        .await
        .map_err(|e| Status::invalid_argument(e.to_string()))?;
    retry_unavailable(|| {
        let mut client = WorkspacesClient::new(svc.clone())
            .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES);
        let r = req.clone();
        async move { Ok(client.write_changes(r).await?.into_inner()) }
    })
    .await
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::Arc;
    use tonic::metadata::MetadataValue;

    use super::*;

    #[tokio::test]
    async fn retry_unavailable_succeeds_within_five_retries_and_fails_on_sixth() {
        let count = Arc::new(AtomicU32::new(0));
        let c = count.clone();
        let res = retry_unavailable(|| {
            let c = c.clone();
            async move {
                let cur = c.fetch_add(1, Ordering::SeqCst);
                if cur < 4 {
                    Err(Status::unavailable("transient network blip"))
                } else {
                    Ok(99u64)
                }
            }
        })
        .await;
        assert_eq!(res.unwrap(), 99);
        assert_eq!(count.load(Ordering::SeqCst), 5);

        let fail_count = Arc::new(AtomicU32::new(0));
        let fc = fail_count.clone();
        let err = retry_unavailable(|| {
            let fc = fc.clone();
            async move {
                fc.fetch_add(1, Ordering::SeqCst);
                Err::<(), Status>(Status::unavailable("still down"))
            }
        })
        .await
        .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert_eq!(fail_count.load(Ordering::SeqCst), 6);
    }

    #[test]
    fn auth_interceptor_preserves_existing_authorization_metadata() {
        let mut req = Request::new(());
        req.metadata_mut().insert(
            "authorization",
            MetadataValue::from_static("Bearer explicit-sync-tok"),
        );
        let authed = auth_interceptor(req).unwrap();
        assert_eq!(
            authed.metadata().get("authorization").unwrap(),
            "Bearer explicit-sync-tok"
        );
    }
}
