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

//! Optional Unix-socket client for reading immutable trees and blobs through the per-node
//! `jj-cache` daemon (`jjserver.v1.Workspaces/{ReadTree,ReadBlob}`).
//!
//! Mirrors `jj-cache/src/client.rs` semantics:
//! - Returns `Ok(None)` when no cache socket is configured, the socket does not exist, or the
//!   daemon encounters a transport-level `Unavailable` / `Unimplemented` failure (allowing the
//!   caller to fall back directly to `BackendService`).
//! - Propagates `Unauthenticated`, `PermissionDenied`, `NotFound`, and other semantic gRPC errors
//!   verbatim without masking them via fallback.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt as _;
use hyper_util::rt::TokioIo;
use jj_client_common::auth::{resolve_commit_token, COMMIT_TOKEN_HEADER};
use jjserver_proto::jjserver::v1::workspaces_client::WorkspacesClient;
use jjserver_proto::jjserver::v1::{ReadBlobRequest, ReadTreeRequest, ReadTreeResponse};
use parking_lot::Mutex;
use tokio::net::UnixStream;
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, Endpoint, Uri};
use tonic::{Code, Request, Status};
use tower::service_fn;
use tracing::debug;

use crate::config::{is_transient_transport_status, JjAuthInterceptor};

#[derive(Clone, Debug)]
pub struct NodeCacheClient {
    socket_path: PathBuf,
    daemon_channel: Arc<Mutex<Option<Channel>>>,
    auth: JjAuthInterceptor,
    max_message_bytes: usize,
    daemon_hits: Arc<AtomicU64>,
    fallbacks: Arc<AtomicU64>,
}

impl NodeCacheClient {
    pub fn new(socket_path: PathBuf, auth: JjAuthInterceptor, max_message_bytes: usize) -> Self {
        Self {
            socket_path,
            daemon_channel: Arc::new(Mutex::new(None)),
            auth,
            max_message_bytes,
            daemon_hits: Arc::new(AtomicU64::new(0)),
            fallbacks: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn daemon_requests(&self) -> u64 {
        self.daemon_hits.load(Ordering::Relaxed)
    }

    pub fn fallback_requests(&self) -> u64 {
        self.fallbacks.load(Ordering::Relaxed)
    }

    fn attach_auth<T>(&self, req: &mut Request<T>) -> Result<(), Status> {
        if let Some(commit_tok) = resolve_commit_token() {
            let val = MetadataValue::try_from(commit_tok).map_err(|_| {
                Status::invalid_argument("JJ_SERVER_COMMIT_TOKEN contains invalid metadata bytes")
            })?;
            req.metadata_mut().insert(COMMIT_TOKEN_HEADER, val);
        }
        if let Some(bearer) = self.auth.resolve_bearer_header()? {
            let val = MetadataValue::try_from(bearer).map_err(|_| {
                Status::invalid_argument("Authorization header contains invalid metadata bytes")
            })?;
            req.metadata_mut().insert("authorization", val);
        } else if !req.metadata().contains_key(COMMIT_TOKEN_HEADER) {
            return Err(Status::unauthenticated(
                "JJ_SERVER_ACTOR_TOKEN (or JJ_SERVER_TOKEN / JJ_SERVER_TOKEN_FILE / \
                 JJ_SERVER_COMMIT_TOKEN) is required for jj-cache requests",
            ));
        }
        Ok(())
    }

    async fn connect(&self) -> Option<WorkspacesClient<Channel>> {
        if !self.socket_path.exists() {
            *self.daemon_channel.lock() = None;
            return None;
        }
        if let Some(ch) = self.daemon_channel.lock().clone() {
            return Some(
                WorkspacesClient::new(ch)
                    .max_decoding_message_size(self.max_message_bytes)
                    .max_encoding_message_size(self.max_message_bytes),
            );
        }
        let path_owned = self.socket_path.clone();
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
                        .max_decoding_message_size(self.max_message_bytes)
                        .max_encoding_message_size(self.max_message_bytes),
                )
            }
            Err(err) => {
                debug!(
                    socket = %self.socket_path.display(),
                    error = %err,
                    "jj-cache daemon socket unreachable; falling back to BackendService"
                );
                None
            }
        }
    }

    fn invalidate(&self) {
        *self.daemon_channel.lock() = None;
    }

    fn is_fallback_status(status: &Status) -> bool {
        status.code() == Code::Unimplemented || is_transient_transport_status(status)
    }

    /// Reads an immutable Git tree via `jj-cache`. Returns `Ok(None)` when the caller should fall
    /// back to `BackendService::ReadTree`.
    pub async fn try_read_tree(
        &self,
        project_id: &str,
        tree_id_hex: &str,
    ) -> Result<Option<ReadTreeResponse>, Status> {
        let Some(mut client) = self.connect().await else {
            self.fallbacks.fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        };
        let mut req = Request::new(ReadTreeRequest {
            project_id: project_id.to_string(),
            tree_id: tree_id_hex.to_string(),
        });
        self.attach_auth(&mut req)?;
        match client.read_tree(req).await {
            Ok(resp) => {
                self.daemon_hits.fetch_add(1, Ordering::Relaxed);
                Ok(Some(resp.into_inner()))
            }
            Err(status) if Self::is_fallback_status(&status) => {
                self.invalidate();
                self.fallbacks.fetch_add(1, Ordering::Relaxed);
                debug!(error = %status, "jj-cache ReadTree fallback to BackendService");
                Ok(None)
            }
            Err(status) => {
                self.daemon_hits.fetch_add(1, Ordering::Relaxed);
                Err(status)
            }
        }
    }

    /// Reads an immutable Git blob (full or byte-range) via `jj-cache`. Returns `Ok(None)` when
    /// the caller should fall back to `BackendService::ReadFile`.
    pub async fn try_read_blob(
        &self,
        project_id: &str,
        object_id_hex: &str,
        offset: u64,
        length: u64,
    ) -> Result<Option<(Bytes, u64)>, Status> {
        let Some(mut client) = self.connect().await else {
            self.fallbacks.fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        };
        let mut req = Request::new(ReadBlobRequest {
            project_id: project_id.to_string(),
            object_id: object_id_hex.to_string(),
            offset,
            length,
        });
        self.attach_auth(&mut req)?;
        match collect_read_blob(&mut client, req).await {
            Ok(pair) => {
                self.daemon_hits.fetch_add(1, Ordering::Relaxed);
                Ok(Some(pair))
            }
            Err(status) if Self::is_fallback_status(&status) => {
                self.invalidate();
                self.fallbacks.fetch_add(1, Ordering::Relaxed);
                debug!(error = %status, "jj-cache ReadBlob fallback to BackendService");
                Ok(None)
            }
            Err(status) => {
                self.daemon_hits.fetch_add(1, Ordering::Relaxed);
                Err(status)
            }
        }
    }
}

async fn collect_read_blob(
    client: &mut WorkspacesClient<Channel>,
    req: Request<ReadBlobRequest>,
) -> Result<(Bytes, u64), Status> {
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
        return Err(Status::unavailable(
            "jj-cache ReadBlob stream terminated before eof",
        ));
    }
    Ok((Bytes::from(out), total_size.unwrap_or(0)))
}
