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

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use jjserver_proto::jjserver::v1::workspaces_client::WorkspacesClient;
use jjserver_proto::jjserver::v1::{ReadBlobRequest, ReadTreeRequest, ReadTreeResponse};
use futures::StreamExt as _;
use hyper_util::rt::TokioIo;
use parking_lot::Mutex;
use tokio::net::UnixStream;
use tonic::transport::{Channel, Endpoint, Uri};
use tower::service_fn;
use tracing::debug;

use crate::auth::attach_authorization_header;

const MAX_GRPC_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

/// Client helper for `jj-vfs` / CLI callers that prefers the local `jj-cache` Unix
/// domain socket (with pooled HTTP/2 channel reuse) and gracefully falls back to direct
/// upstream `jj-server` gRPC whenever the daemon socket is absent or unreachable.
///
/// Auth, permission, and object-not-found errors from `jj-cache` are returned verbatim
/// and never masked by fallback.
#[derive(Clone)]
pub struct CacheClient {
    socket_path: Option<PathBuf>,
    daemon_channel: Arc<Mutex<Option<Channel>>>,
    upstream_channel: Channel,
    daemon_requests: Arc<AtomicU64>,
    fallback_requests: Arc<AtomicU64>,
}

impl CacheClient {
    pub fn new(
        socket_path: Option<PathBuf>,
        upstream_endpoint: impl Into<String>,
    ) -> Result<Self, tonic::transport::Error> {
        let upstream_channel = Endpoint::from_shared(upstream_endpoint.into())?
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(60))
            .connect_lazy();
        Ok(Self {
            socket_path,
            daemon_channel: Arc::new(Mutex::new(None)),
            upstream_channel,
            daemon_requests: Arc::new(AtomicU64::new(0)),
            fallback_requests: Arc::new(AtomicU64::new(0)),
        })
    }

    pub fn daemon_requests(&self) -> u64 {
        self.daemon_requests.load(Ordering::Relaxed)
    }

    pub fn fallback_requests(&self) -> u64 {
        self.fallback_requests.load(Ordering::Relaxed)
    }

    async fn get_or_connect_daemon(&self) -> Option<WorkspacesClient<Channel>> {
        let path = self.socket_path.as_ref()?;
        if !path.exists() {
            *self.daemon_channel.lock() = None;
            return None;
        }
        if let Some(ch) = self.daemon_channel.lock().clone() {
            return Some(
                WorkspacesClient::new(ch)
                    .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
                    .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES),
            );
        }
        let path_owned = path.clone();
        let endpoint = Endpoint::try_from("http://[::]:50051").ok()?;
        match endpoint
            .connect_timeout(Duration::from_secs(2))
            .connect_with_connector(service_fn(move |_: Uri| {
                let p = path_owned.clone();
                async move {
                    let stream = UnixStream::connect(p).await?;
                    Ok::<_, std::io::Error>(TokioIo::new(stream))
                }
            }))
            .await
        {
            Ok(channel) => {
                *self.daemon_channel.lock() = Some(channel.clone());
                Some(
                    WorkspacesClient::new(channel)
                        .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
                        .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES),
                )
            }
            Err(e) => {
                debug!(
                    socket = %path.display(),
                    error = %e,
                    "jj-cache daemon socket unreachable; falling back to upstream jj-server"
                );
                None
            }
        }
    }

    fn invalidate_daemon_channel(&self) {
        *self.daemon_channel.lock() = None;
    }

    fn is_daemon_transport_error(status: &tonic::Status) -> bool {
        matches!(status.code(), tonic::Code::Unavailable)
    }

    fn format_auth_header(bearer_token: Option<&str>) -> Option<String> {
        bearer_token.map(|raw| {
            let trimmed = raw.trim();
            if trimmed
                .split_once(char::is_whitespace)
                .is_some_and(|(s, _)| s.eq_ignore_ascii_case("bearer"))
            {
                trimmed.to_string()
            } else {
                format!("Bearer {trimmed}")
            }
        })
    }

    pub async fn read_tree(
        &self,
        project_id: &str,
        tree_id: &str,
        bearer_token: Option<&str>,
    ) -> Result<ReadTreeResponse, tonic::Status> {
        let auth_hdr = Self::format_auth_header(bearer_token);
        let req_body =
            ReadTreeRequest { project_id: project_id.to_string(), tree_id: tree_id.to_string() };

        if let Some(mut cli) = self.get_or_connect_daemon().await {
            let mut req = tonic::Request::new(req_body.clone());
            attach_authorization_header(&mut req, auth_hdr.as_deref())?;
            match cli.read_tree(req).await {
                Ok(resp) => {
                    self.daemon_requests.fetch_add(1, Ordering::Relaxed);
                    return Ok(resp.into_inner());
                }
                Err(status) if !Self::is_daemon_transport_error(&status) => {
                    self.daemon_requests.fetch_add(1, Ordering::Relaxed);
                    return Err(status);
                }
                Err(status) => {
                    self.invalidate_daemon_channel();
                    debug!(error = %status, "jj-cache ReadTree transport error; falling back to upstream");
                }
            }
        }

        self.fallback_requests.fetch_add(1, Ordering::Relaxed);
        let mut req = tonic::Request::new(req_body);
        attach_authorization_header(&mut req, auth_hdr.as_deref())?;
        let mut cli = WorkspacesClient::new(self.upstream_channel.clone())
            .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES);
        Ok(cli.read_tree(req).await?.into_inner())
    }

    pub async fn read_blob(
        &self,
        project_id: &str,
        object_id: &str,
        offset: u64,
        length: u64,
        bearer_token: Option<&str>,
    ) -> Result<(Bytes, u64), tonic::Status> {
        let auth_hdr = Self::format_auth_header(bearer_token);
        let req_body = ReadBlobRequest {
            project_id: project_id.to_string(),
            object_id: object_id.to_string(),
            offset,
            length,
        };

        if let Some(mut cli) = self.get_or_connect_daemon().await {
            let mut req = tonic::Request::new(req_body.clone());
            attach_authorization_header(&mut req, auth_hdr.as_deref())?;
            match collect_read_blob(&mut cli, req).await {
                Ok(res) => {
                    self.daemon_requests.fetch_add(1, Ordering::Relaxed);
                    return Ok(res);
                }
                Err(status) if !Self::is_daemon_transport_error(&status) => {
                    self.daemon_requests.fetch_add(1, Ordering::Relaxed);
                    return Err(status);
                }
                Err(status) => {
                    self.invalidate_daemon_channel();
                    debug!(error = %status, "jj-cache ReadBlob transport error; falling back to upstream");
                }
            }
        }

        self.fallback_requests.fetch_add(1, Ordering::Relaxed);
        let mut req = tonic::Request::new(req_body);
        attach_authorization_header(&mut req, auth_hdr.as_deref())?;
        let mut cli = WorkspacesClient::new(self.upstream_channel.clone())
            .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES);
        collect_read_blob(&mut cli, req).await
    }
}

async fn collect_read_blob(
    client: &mut WorkspacesClient<Channel>,
    req: tonic::Request<ReadBlobRequest>,
) -> Result<(Bytes, u64), tonic::Status> {
    let mut stream = client.read_blob(req).await?.into_inner();
    let mut out = Vec::new();
    let mut total_size = None;
    let mut saw_eof = false;
    while let Some(msg) = stream.next().await {
        let msg = msg?;
        if total_size.is_none() {
            total_size = Some(msg.total_size);
        }
        out.extend_from_slice(&msg.chunk);
        if msg.eof {
            saw_eof = true;
            break;
        }
    }
    if !saw_eof {
        return Err(tonic::Status::unavailable("ReadBlob stream terminated before eof"));
    }
    Ok((Bytes::from(out), total_size.unwrap_or(0)))
}
