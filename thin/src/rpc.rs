// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Stateless gRPC client for `jj_server.v1.Workspaces` and `jj_server.backend.BackendService`.
//!
//! # Authority and Crash-Safety Ordering
//! Small dirty files (`<= 1 MiB`, up to `60 MiB` total by default and `10,000` entries per
//! request) are sent inline in `RunActionsRequest.inline_changes` or `QueryRequest.inline_changes`,
//! so a commit or query completes in one stateless RPC with no server-side buffer or replica
//! affinity. Larger files are pre-uploaded through `BackendService.WriteFile` (up to 4 MiB,
//! bounded below `max_message_bytes` framing headroom) or `WriteFileStream` and referenced by
//! `ChangeEntry.file_id`.

use std::sync::Once;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use jj_server_common::backend::backend_service_client::BackendServiceClient;
use jj_server_common::backend::{WriteFileChunk, WriteFileRequest};
use jj_server_common::v1::workspaces_client::WorkspacesClient;
use jj_server_common::v1::{
    Action, ChangeEntry, ChangeKind, CheckoutRequest, CheckoutResponse, CloseWorkspaceRequest,
    CloseWorkspaceResponse, OpenWorkspaceRequest, OpenWorkspaceResponse, QueryRequest,
    QueryResponse, RunActionsRequest, RunActionsResponse,
};
use prost::Message as _;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};

use jj_server_client_auth::{AuthStatus, Origin};

use crate::auth::{AuthInterceptor, ThinAuth};

/// Default maximum gRPC message size (256 MiB) for large `Checkout` payloads (the server
/// defaults to 64 MiB and supports raising `--grpc-max-message-bytes` up to 256 MiB).
pub const DEFAULT_MAX_GRPC_MESSAGE_BYTES: usize = 256 * 1024 * 1024;

/// Maximum per-file inline byte size (1 MiB) before pre-uploading through `BackendService`.
pub const MAX_INLINE_FILE_BYTES: usize = 1024 * 1024;

/// Default outbound inline content budget per request (60 MiB), leaving 4 MiB of protobuf and
/// path framing headroom below `jj-server`'s default 64 MiB gRPC message limit.
pub const MAX_INLINE_TOTAL_BYTES: usize =
    jj_server_common::MAX_GRPC_MESSAGE_BYTES.saturating_sub(4 * 1024 * 1024);

/// Maximum inline entries per request (10,000), matching `jj-server`.
pub const MAX_INLINE_CHANGES: usize = 10_000;

/// Threshold above which pre-uploaded files use streaming `WriteFileStream` instead of unary
/// `WriteFile` (4 MiB).
pub const STREAM_UPLOAD_THRESHOLD_BYTES: usize = 4 * 1024 * 1024;

/// Framing headroom reserved below `max_message_bytes` for unary gRPC requests
/// (`RunActions`, `Query`, and `BackendService.WriteFile`).
const GRPC_UNARY_FRAMING_HEADROOM_BYTES: usize = 64 * 1024;

/// Response metadata header returned by `RunActions` carrying `@`'s resolved root tree ID.
pub const WC_TREE_ID_HEADER: &str = "x-wc-tree-id";

static RUSTLS_PROVIDER_INIT: Once = Once::new();

fn ensure_rustls_crypto_provider() {
    RUSTLS_PROVIDER_INIT.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

fn normalize_and_validate_server_url(server_url: &str) -> Result<(Origin, Endpoint)> {
    // The client's one origin normaliser: the same canonical origin is used for the credential
    // decision and the dial.
    let origin = Origin::parse(server_url).map_err(|e| anyhow::anyhow!("{e}"))?;
    let endpoint = Endpoint::from_shared(origin.as_str().to_string())
        .with_context(|| format!("invalid server URL {origin}"))?;
    Ok((origin, endpoint))
}

/// Validates and normalizes `server_url` (trimming whitespace and stripping a trailing `/`),
/// rejecting non-`http`/`https` schemes, embedded userinfo, fragments, and non-root paths/queries.
pub fn normalize_server_url(server_url: &str) -> Result<String> {
    normalize_and_validate_server_url(server_url).map(|(origin, _)| origin.as_str().to_string())
}

/// Validates that `server_url` uses `http` or `https`, includes a non-empty host, and has no
/// embedded userinfo, fragments, queries, or non-root paths.
pub fn validate_server_url(server_url: &str) -> Result<Endpoint> {
    normalize_and_validate_server_url(server_url).map(|(_, endpoint)| endpoint)
}

/// Result of a `RunActions` RPC including the optional `x-wc-tree-id` response metadata.
#[derive(Debug, Clone)]
pub struct RunActionsOutcome {
    pub response: RunActionsResponse,
    pub wc_tree_id: Option<String>,
}

/// Parameters for a `Query` RPC.
#[derive(Debug, Clone)]
pub struct QueryParams {
    pub command: String,
    pub args: Vec<String>,
    pub max_bytes: i64,
}

/// Committed server state and paths acknowledged by one pre-snapshot `RunActions` batch.
#[derive(Debug, Clone)]
pub struct SnapshotBatchProgress {
    pub wc_commit_id: String,
    pub wc_change_id: String,
    pub operation_id: String,
    pub wc_tree_id: Option<String>,
    /// `(path, is_delete)` pairs committed in this snapshot batch.
    pub committed_paths: Vec<(String, bool)>,
}

/// Validates a `Query` request upfront before uploading blobs or sending pre-snapshot batches so
/// obviously invalid requests fail closed without mutating `@`.
pub fn validate_query_params(query: &QueryParams) -> Result<()> {
    if query.max_bytes < 0 {
        bail!("query max_bytes must be non-negative");
    }
    let normalized_cmd = query.command.trim();
    let effective_cmd =
        if normalized_cmd == "op" && query.args.first().map(String::as_str) == Some("log") {
            "op log"
        } else {
            normalized_cmd
        };
    match effective_cmd {
        "status" | "st" | "diff" | "log" | "show" | "op log" | "op-log" | "evolog" | "obslog"
        | "resolve" | "revset" | "resolve-revset" => Ok(()),
        other => bail!(
            "unsupported query command {other:?}; supported commands: status, diff, log, \
             show, op log, evolog, resolve, revset"
        ),
    }
}

fn validate_request_base_lens(
    snapshot_base_len: usize,
    final_base_len: usize,
    max_request_bytes: usize,
) -> Result<()> {
    if snapshot_base_len > max_request_bytes {
        bail!(
            "snapshot request header ({snapshot_base_len} bytes) exceeds max request size \
             ({max_request_bytes} bytes)"
        );
    }
    if final_base_len > max_request_bytes {
        bail!(
            "request payload ({final_base_len} bytes) exceeds max request size \
             ({max_request_bytes} bytes)"
        );
    }
    Ok(())
}

type AuthedChannel = AuthStatus<Channel>;
type AuthedWorkspaces = WorkspacesClient<InterceptedService<AuthedChannel, AuthInterceptor>>;
type AuthedBackend = BackendServiceClient<InterceptedService<AuthedChannel, AuthInterceptor>>;

/// Stateless client for `jj_server.v1.Workspaces` and `BackendService`.
#[derive(Clone)]
pub struct ThinClient {
    workspaces: AuthedWorkspaces,
    backend: AuthedBackend,
    max_request_bytes: usize,
    max_unary_upload_bytes: usize,
}

fn compute_client_limits(max_message_bytes: usize) -> (usize, usize, usize) {
    let capped = max_message_bytes.max(4 * 1024 * 1024);
    let headroom_capped = capped.saturating_sub(GRPC_UNARY_FRAMING_HEADROOM_BYTES);
    let max_request_bytes = MAX_INLINE_TOTAL_BYTES.min(headroom_capped);
    let max_unary_upload_bytes = STREAM_UPLOAD_THRESHOLD_BYTES.min(headroom_capped);
    (capped, max_request_bytes, max_unary_upload_bytes)
}

impl ThinClient {
    /// Connects to `server_url` over HTTP/2 gRPC with the given auth interceptor and message cap.
    pub async fn connect(
        server_url: &str,
        auth: ThinAuth,
        max_message_bytes: usize,
    ) -> Result<Self> {
        let (origin, endpoint) = normalize_and_validate_server_url(server_url)?;
        let normalized_url = origin.as_str().to_string();
        let auth = auth.interceptor_for(&origin)?;
        auth.prepare().await?;
        let mut endpoint = endpoint
            .tcp_nodelay(true)
            .http2_keep_alive_interval(Duration::from_secs(300))
            .keep_alive_timeout(Duration::from_secs(20));

        if origin.is_https() {
            ensure_rustls_crypto_provider();
            let mut tls = ClientTlsConfig::new().with_native_roots();
            if let Some(host) = endpoint.uri().host()
                && let Some(unbracketed) = host.strip_prefix('[').and_then(|s| s.strip_suffix(']'))
            {
                tls = tls.domain_name(unbracketed.to_string());
            }
            endpoint = endpoint
                .tls_config(tls)
                .with_context(|| format!("failed to configure TLS for {normalized_url}"))?;
        }

        // `localhost` is dialled at a literal loopback address, never through the resolver.
        let channel = jj_server_client_auth::dial::connect(&endpoint, Duration::from_secs(10))
            .await
            .with_context(|| format!("failed to connect to {normalized_url}"))?;

        let channel = auth.status_layer(channel);
        let (capped, max_request_bytes, max_unary_upload_bytes) =
            compute_client_limits(max_message_bytes);
        let workspaces = WorkspacesClient::with_interceptor(channel.clone(), auth.clone())
            .max_decoding_message_size(capped)
            .max_encoding_message_size(capped);
        let backend = BackendServiceClient::with_interceptor(channel, auth)
            .max_decoding_message_size(capped)
            .max_encoding_message_size(capped);

        Ok(Self {
            workspaces,
            backend,
            max_request_bytes,
            max_unary_upload_bytes,
        })
    }

    pub async fn open_workspace(
        &mut self,
        project_id: String,
        repo_id: String,
        name: String,
        base_commit_id: String,
    ) -> Result<OpenWorkspaceResponse> {
        let resp = self
            .workspaces
            .open_workspace(OpenWorkspaceRequest {
                project_id,
                repo_id,
                name,
                base_commit_id,
            })
            .await
            .context("OpenWorkspace RPC failed")?;
        Ok(resp.into_inner())
    }

    pub async fn close_workspace(
        &mut self,
        workspace_id: String,
    ) -> Result<CloseWorkspaceResponse> {
        let resp = self
            .workspaces
            .close_workspace(CloseWorkspaceRequest { workspace_id })
            .await
            .context("CloseWorkspace RPC failed")?;
        Ok(resp.into_inner())
    }

    pub async fn checkout(
        &mut self,
        project_id: String,
        repo_id: String,
        from_tree_id: String,
        to_commit_id: String,
    ) -> Result<CheckoutResponse> {
        let resp = self
            .workspaces
            .checkout(CheckoutRequest {
                project_id,
                repo_id,
                from_tree_id,
                to_commit_id,
            })
            .await
            .context("Checkout RPC failed")?;
        Ok(resp.into_inner())
    }

    /// Snapshots `changes` inline and executes `actions` in one stateless `RunActions` RPC
    /// (pre-uploading files above 1 MiB through `BackendService` first, and splitting into
    /// snapshot batches whenever entry count or encoded protobuf size exceeds per-request limits).
    ///
    /// When `expected_wc_commit_id` is `Some`, each RPC asserts `@` matches that commit before
    /// mutating (chaining the updated `wc_commit_id` across multi-batch snapshots).
    pub async fn run_actions(
        &mut self,
        project_id: &str,
        workspace_id: &str,
        changes: Vec<ChangeEntry>,
        actions: Vec<Action>,
        expected_wc_commit_id: Option<&str>,
    ) -> Result<RunActionsOutcome> {
        self.run_actions_with_progress(
            project_id,
            workspace_id,
            changes,
            actions,
            expected_wc_commit_id,
            |_| Ok(()),
        )
        .await
    }

    /// Like [`Self::run_actions`], invoking `on_snapshot_batch` after each acknowledged
    /// pre-snapshot `RunActions(actions=[])` batch when changes span multiple requests.
    ///
    /// Never invokes `on_snapshot_batch` on the single-request / zero-change fast path.
    pub async fn run_actions_with_progress<F>(
        &mut self,
        project_id: &str,
        workspace_id: &str,
        changes: Vec<ChangeEntry>,
        actions: Vec<Action>,
        expected_wc_commit_id: Option<&str>,
        on_snapshot_batch: F,
    ) -> Result<RunActionsOutcome>
    where
        F: FnMut(SnapshotBatchProgress) -> Result<()>,
    {
        if actions.iter().any(|a| a.action.is_none()) {
            bail!("RunActions request contains an empty action");
        }
        let expected_wc = normalize_expected_wc_commit_id(expected_wc_commit_id)?;
        let snapshot_base_len = RunActionsRequest {
            workspace_id: workspace_id.to_string(),
            min_seq: 0,
            actions: Vec::new(),
            inline_changes: Vec::new(),
            expected_wc_commit_id: expected_wc.clone().unwrap_or_default(),
        }
        .encoded_len();
        let final_base_len = RunActionsRequest {
            workspace_id: workspace_id.to_string(),
            min_seq: 0,
            actions: actions.clone(),
            inline_changes: Vec::new(),
            expected_wc_commit_id: expected_wc.clone().unwrap_or_default(),
        }
        .encoded_len();
        validate_request_base_lens(snapshot_base_len, final_base_len, self.max_request_bytes)?;

        let prepared = self
            .prepare_inline_changes(project_id, changes, snapshot_base_len)
            .await?;
        let (snapshot_chunks, final_changes) = pack_inline_change_chunks(
            prepared,
            snapshot_base_len,
            final_base_len,
            self.max_request_bytes,
            MAX_INLINE_CHANGES,
        )?;

        let expected_wc = self
            .send_snapshot_chunks(
                workspace_id,
                snapshot_chunks,
                expected_wc,
                "RunActions snapshot batch failed",
                on_snapshot_batch,
            )
            .await?;

        let expected_wc_sent = expected_wc.is_some();
        let resp = self
            .workspaces
            .run_actions(RunActionsRequest {
                workspace_id: workspace_id.to_string(),
                min_seq: 0,
                actions,
                inline_changes: final_changes,
                expected_wc_commit_id: expected_wc.unwrap_or_default(),
            })
            .await
            .map_err(|status| map_rpc_error(status, expected_wc_sent, "RunActions RPC failed"))?;
        let wc_tree_id = extract_wc_tree_id(resp.metadata());
        Ok(RunActionsOutcome {
            response: resp.into_inner(),
            wc_tree_id,
        })
    }

    /// Snapshots `changes` inline and runs `Query` in one stateless RPC (pre-uploading files
    /// above 1 MiB through `BackendService` first, and splitting into snapshot batches whenever
    /// entry count or encoded protobuf size exceeds per-request limits).
    ///
    /// When `expected_wc_commit_id` is `Some`, each RPC asserts `@` matches that commit before
    /// snapshotting or querying (chaining the updated `wc_commit_id` across multi-batch snapshots).
    pub async fn query(
        &mut self,
        project_id: &str,
        workspace_id: &str,
        changes: Vec<ChangeEntry>,
        query: QueryParams,
        expected_wc_commit_id: Option<&str>,
    ) -> Result<QueryResponse> {
        self.query_with_progress(
            project_id,
            workspace_id,
            changes,
            query,
            expected_wc_commit_id,
            |_| Ok(()),
        )
        .await
    }

    /// Like [`Self::query`], invoking `on_snapshot_batch` after each acknowledged pre-snapshot
    /// `RunActions(actions=[])` batch when changes span multiple requests.
    ///
    /// Never invokes `on_snapshot_batch` on the single-request / zero-change fast path.
    pub async fn query_with_progress<F>(
        &mut self,
        project_id: &str,
        workspace_id: &str,
        changes: Vec<ChangeEntry>,
        query: QueryParams,
        expected_wc_commit_id: Option<&str>,
        on_snapshot_batch: F,
    ) -> Result<QueryResponse>
    where
        F: FnMut(SnapshotBatchProgress) -> Result<()>,
    {
        validate_query_params(&query)?;
        let expected_wc = normalize_expected_wc_commit_id(expected_wc_commit_id)?;
        let snapshot_base_len = RunActionsRequest {
            workspace_id: workspace_id.to_string(),
            min_seq: 0,
            actions: Vec::new(),
            inline_changes: Vec::new(),
            expected_wc_commit_id: expected_wc.clone().unwrap_or_default(),
        }
        .encoded_len();
        let final_base_len = QueryRequest {
            workspace_id: workspace_id.to_string(),
            min_seq: 0,
            command: query.command.clone(),
            args: query.args.clone(),
            max_bytes: query.max_bytes,
            inline_changes: Vec::new(),
            expected_wc_commit_id: expected_wc.clone().unwrap_or_default(),
        }
        .encoded_len();
        validate_request_base_lens(snapshot_base_len, final_base_len, self.max_request_bytes)?;

        let prepared = self
            .prepare_inline_changes(project_id, changes, snapshot_base_len)
            .await?;
        let (snapshot_chunks, final_changes) = pack_inline_change_chunks(
            prepared,
            snapshot_base_len,
            final_base_len,
            self.max_request_bytes,
            MAX_INLINE_CHANGES,
        )?;

        let expected_wc = self
            .send_snapshot_chunks(
                workspace_id,
                snapshot_chunks,
                expected_wc,
                "RunActions pre-query snapshot batch failed",
                on_snapshot_batch,
            )
            .await?;

        let expected_wc_sent = expected_wc.is_some();
        let resp = self
            .workspaces
            .query(QueryRequest {
                workspace_id: workspace_id.to_string(),
                min_seq: 0,
                command: query.command,
                args: query.args,
                max_bytes: query.max_bytes,
                inline_changes: final_changes,
                expected_wc_commit_id: expected_wc.unwrap_or_default(),
            })
            .await
            .map_err(|status| map_rpc_error(status, expected_wc_sent, "Query RPC failed"))?;
        Ok(resp.into_inner())
    }

    async fn send_snapshot_chunks<F>(
        &mut self,
        workspace_id: &str,
        snapshot_chunks: Vec<Vec<ChangeEntry>>,
        mut expected_wc_commit_id: Option<String>,
        error_context: &'static str,
        mut on_snapshot_batch: F,
    ) -> Result<Option<String>>
    where
        F: FnMut(SnapshotBatchProgress) -> Result<()>,
    {
        for chunk in snapshot_chunks {
            let committed_paths: Vec<(String, bool)> = chunk
                .iter()
                .map(|c| (c.path.clone(), c.kind == ChangeKind::Delete as i32))
                .collect();
            let expected_wc_sent = expected_wc_commit_id.is_some();
            let resp = self
                .workspaces
                .run_actions(RunActionsRequest {
                    workspace_id: workspace_id.to_string(),
                    min_seq: 0,
                    actions: Vec::new(),
                    inline_changes: chunk,
                    expected_wc_commit_id: expected_wc_commit_id.clone().unwrap_or_default(),
                })
                .await
                .map_err(|status| map_rpc_error(status, expected_wc_sent, error_context))?;
            let wc_tree_id = extract_wc_tree_id(resp.metadata());
            let inner = resp.into_inner();
            if let Some(expected) = &mut expected_wc_commit_id
                && !inner.wc_commit_id.is_empty()
            {
                *expected = inner.wc_commit_id.clone();
            }
            on_snapshot_batch(SnapshotBatchProgress {
                wc_commit_id: inner.wc_commit_id,
                wc_change_id: inner.wc_change_id,
                operation_id: inner.operation_id,
                wc_tree_id,
                committed_paths,
            })?;
        }
        Ok(expected_wc_commit_id)
    }

    /// Pre-uploads any file exceeding [`MAX_INLINE_FILE_BYTES`] (or too large to fit in a single
    /// snapshot request on its own) through `BackendService` and replaces its inline `content`
    /// with the validated `file_id`.
    async fn prepare_inline_changes(
        &mut self,
        project_id: &str,
        mut changes: Vec<ChangeEntry>,
        snapshot_base_len: usize,
    ) -> Result<Vec<ChangeEntry>> {
        for entry in &mut changes {
            let kind = ChangeKind::try_from(entry.kind).unwrap_or(ChangeKind::Unspecified);
            if matches!(kind, ChangeKind::File | ChangeKind::Executable) {
                let exceeds_file_cap = entry.content.len() > MAX_INLINE_FILE_BYTES;
                let exceeds_single_req = snapshot_base_len
                    .saturating_add(repeated_change_entry_wire_len(entry))
                    > self.max_request_bytes;
                if exceeds_file_cap || exceeds_single_req {
                    let content = std::mem::take(&mut entry.content);
                    let file_id = self.upload_blob(project_id, &entry.path, content).await?;
                    entry.file_id = file_id;
                }
            }
        }
        Ok(changes)
    }

    async fn upload_blob(
        &mut self,
        project_id: &str,
        path: &str,
        content: Vec<u8>,
    ) -> Result<Vec<u8>> {
        if content.len() <= self.max_unary_upload_bytes {
            let resp = self
                .backend
                .write_file(WriteFileRequest {
                    project_id: project_id.to_string(),
                    content,
                    path: path.to_string(),
                })
                .await
                .with_context(|| format!("BackendService.WriteFile failed for {path:?}"))?;
            return validate_file_id(resp.into_inner().file_id, path, "BackendService.WriteFile");
        }

        let stream = stream_write_file_chunks(
            project_id.to_string(),
            path.to_string(),
            content,
            jj_server_common::FILE_STREAM_CHUNK_SIZE,
        );
        let resp = self
            .backend
            .write_file_stream(stream)
            .await
            .with_context(|| format!("BackendService.WriteFileStream failed for {path:?}"))?;
        validate_file_id(
            resp.into_inner().file_id,
            path,
            "BackendService.WriteFileStream",
        )
    }
}

fn stream_write_file_chunks(
    project_id: String,
    path: String,
    content: Vec<u8>,
    chunk_size: usize,
) -> impl futures::Stream<Item = WriteFileChunk> + Send + 'static {
    let total_size = content.len() as u64;
    let data = prost::bytes::Bytes::from(content);
    let chunk_size = chunk_size.max(1);
    let num_chunks = data.len().div_ceil(chunk_size);
    futures::stream::iter((0..num_chunks).map(move |idx| {
        let start = idx * chunk_size;
        let end = (start + chunk_size).min(data.len());
        WriteFileChunk {
            project_id: project_id.clone(),
            chunk: data.slice(start..end).to_vec(),
            total_size: if idx == 0 { Some(total_size) } else { None },
            expected_file_id: None,
            path: path.clone(),
        }
    }))
}

fn validate_file_id(file_id: Vec<u8>, path: &str, rpc_name: &str) -> Result<Vec<u8>> {
    if file_id.len() != jj_server_common::FILE_ID_LENGTH {
        bail!(
            "{rpc_name} returned invalid file_id length {} for {path:?} (expected {})",
            file_id.len(),
            jj_server_common::FILE_ID_LENGTH
        );
    }
    Ok(file_id)
}

/// Exact protobuf wire bytes contributed by one `ChangeEntry` in a repeated message field with a
/// 1-byte field tag (`RunActionsRequest.inline_changes = 4`, `QueryRequest.inline_changes = 6`).
fn repeated_change_entry_wire_len(entry: &ChangeEntry) -> usize {
    let inner = entry.encoded_len();
    1 + prost::length_delimiter_len(inner) + inner
}

/// Packs `entries` into snapshot chunks plus a final-RPC chunk so every outgoing request stays
/// within both `max_entries_per_chunk` and `max_request_bytes` (measured by exact protobuf wire
/// size, resetting the byte budget for each chunk).
fn pack_inline_change_chunks(
    entries: Vec<ChangeEntry>,
    snapshot_base_len: usize,
    final_base_len: usize,
    max_request_bytes: usize,
    max_entries_per_chunk: usize,
) -> Result<(Vec<Vec<ChangeEntry>>, Vec<ChangeEntry>)> {
    validate_request_base_lens(snapshot_base_len, final_base_len, max_request_bytes)?;
    if entries.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    if max_entries_per_chunk == 0 {
        bail!("max_entries_per_chunk must be positive");
    }
    let snapshot_budget = max_request_bytes - snapshot_base_len;

    let mut chunks: Vec<(Vec<ChangeEntry>, usize)> = Vec::new();
    let mut cur_chunk: Vec<ChangeEntry> = Vec::new();
    let mut cur_bytes: usize = 0;

    for entry in entries {
        let wire_len = repeated_change_entry_wire_len(&entry);
        if wire_len > snapshot_budget {
            bail!(
                "inline change for {:?} ({wire_len} wire bytes) exceeds max request budget \
                 ({snapshot_budget} bytes)",
                entry.path
            );
        }
        if !cur_chunk.is_empty()
            && (cur_chunk.len() >= max_entries_per_chunk
                || cur_bytes.saturating_add(wire_len) > snapshot_budget)
        {
            chunks.push((cur_chunk, cur_bytes));
            cur_chunk = Vec::new();
            cur_bytes = 0;
        }
        cur_chunk.push(entry);
        cur_bytes = cur_bytes.saturating_add(wire_len);
    }
    if !cur_chunk.is_empty() {
        chunks.push((cur_chunk, cur_bytes));
    }

    let final_changes = if let Some((_, last_bytes)) = chunks.last()
        && final_base_len.saturating_add(*last_bytes) <= max_request_bytes
    {
        chunks.pop().map(|(c, _)| c).unwrap_or_default()
    } else {
        Vec::new()
    };

    let snapshot_chunks = chunks.into_iter().map(|(c, _)| c).collect();
    Ok((snapshot_chunks, final_changes))
}

fn normalize_expected_wc_commit_id(expected_wc_commit_id: Option<&str>) -> Result<Option<String>> {
    match expected_wc_commit_id {
        None => Ok(None),
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                bail!(
                    "expected_wc_commit_id is empty; run `jj-server-thin open` to resync \
                     the workspace before retrying"
                );
            }
            Ok(Some(trimmed.to_string()))
        }
    }
}

fn map_rpc_error(
    status: tonic::Status,
    expected_wc_sent: bool,
    context: &'static str,
) -> anyhow::Error {
    let is_stale = expected_wc_sent
        && status.code() == tonic::Code::FailedPrecondition
        && status
            .message()
            .starts_with(jj_server_common::STALE_WC_ERROR_PREFIX);
    let err = anyhow::Error::new(status);
    if is_stale {
        err.context(
            "working copy is stale (remote @ moved); run `jj-server-thin open` (or \
             `jj-server-thin open --force` to overwrite tracked local edits, or \
             `jj-server-thin open --no-checkout` for metadata-only workspaces) to resync",
        )
    } else {
        err.context(context)
    }
}

fn extract_wc_tree_id(meta: &tonic::metadata::MetadataMap) -> Option<String> {
    meta.get(WC_TREE_ID_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_and_normalizes_server_url() {
        assert_eq!(
            normalize_server_url("http://127.0.0.1:8080").unwrap(),
            "http://127.0.0.1:8080"
        );
        assert_eq!(
            normalize_server_url("  https://jj-server.example.com:443/  ").unwrap(),
            "https://jj-server.example.com"
        );
        assert_eq!(
            normalize_server_url("https://[::1]:8080/").unwrap(),
            "https://[::1]:8080"
        );
        assert!(validate_server_url("http://127.0.0.1:8080/").is_ok());

        assert!(validate_server_url("ftp://example.com").is_err());
        assert!(validate_server_url("http:///no-host").is_err());
        assert!(validate_server_url("https://jj-server.example.com:443/prefix").is_err());
        assert!(validate_server_url("https://jj-server.example.com:443//").is_err());
        assert!(validate_server_url("https://jj-server.example.com:443?k=v").is_err());
        assert!(validate_server_url("https://jj-server.example.com:443/?k=v").is_err());
        assert!(validate_server_url("https://jj-server.example.com:443#frag").is_err());

        let err = validate_server_url("https://user:top-secret-pw@jj-server.example.com:443")
            .unwrap_err();
        assert!(
            !err.to_string().contains("top-secret-pw"),
            "userinfo error must not leak credentials: {err}"
        );
    }

    #[test]
    fn client_limits_keep_unary_headroom_and_safe_default_inline_budget() {
        let (capped, inline, unary) = compute_client_limits(DEFAULT_MAX_GRPC_MESSAGE_BYTES);
        assert_eq!(capped, 256 * 1024 * 1024);
        assert_eq!(inline, 60 * 1024 * 1024);
        assert_eq!(unary, STREAM_UPLOAD_THRESHOLD_BYTES);

        let (capped_floor, inline_floor, unary_floor) = compute_client_limits(1024);
        assert_eq!(capped_floor, 4 * 1024 * 1024);
        assert_eq!(
            inline_floor,
            4 * 1024 * 1024 - GRPC_UNARY_FRAMING_HEADROOM_BYTES
        );
        assert_eq!(
            unary_floor,
            4 * 1024 * 1024 - GRPC_UNARY_FRAMING_HEADROOM_BYTES
        );
    }

    #[test]
    fn validate_file_id_requires_exact_digest_length() {
        let valid = vec![0x42; jj_server_common::FILE_ID_LENGTH];
        assert_eq!(
            validate_file_id(valid.clone(), "a.bin", "WriteFile").unwrap(),
            valid
        );
        for bad in [
            Vec::new(),
            vec![0x01; jj_server_common::FILE_ID_LENGTH - 1],
            vec![0x01; jj_server_common::FILE_ID_LENGTH + 1],
        ] {
            let err = validate_file_id(bad, "a.bin", "WriteFile").unwrap_err();
            assert!(err.to_string().contains("invalid file_id length"));
        }
    }

    #[test]
    fn pack_inline_change_chunks_respects_encoded_message_size_with_long_paths() {
        let (_capped, max_request_bytes, _unary) = compute_client_limits(4 * 1024 * 1024);
        let workspace_id = "repo-1/default".to_string();
        let snapshot_base = RunActionsRequest {
            workspace_id: workspace_id.clone(),
            min_seq: 0,
            actions: Vec::new(),
            inline_changes: Vec::new(),
            expected_wc_commit_id: "a".repeat(40),
        };
        let query_base = QueryRequest {
            workspace_id: workspace_id.clone(),
            min_seq: 0,
            command: "status".to_string(),
            args: Vec::new(),
            max_bytes: 0,
            inline_changes: Vec::new(),
            expected_wc_commit_id: "a".repeat(40),
        };

        // 1,200 entries with ~4 KiB paths exceed the 4 MiB message limit even with empty content
        // and far fewer than MAX_INLINE_CHANGES (10,000) entries.
        let long_dir = format!("{}/", "d".repeat(3900));
        let entries: Vec<ChangeEntry> = (0..1_200)
            .map(|i| ChangeEntry {
                path: format!("{long_dir}file-{i:04}.txt"),
                kind: ChangeKind::File as i32,
                content: Vec::new(),
                symlink_target: String::new(),
                executable: false,
                seq: 0,
                file_id: vec![0xaa; jj_server_common::FILE_ID_LENGTH],
            })
            .collect();

        // Confirm per-entry wire helper matches prost::Message::encoded_len exactly.
        let one_req = RunActionsRequest {
            inline_changes: vec![entries[0].clone()],
            ..snapshot_base.clone()
        };
        assert_eq!(
            one_req.encoded_len(),
            snapshot_base.encoded_len() + repeated_change_entry_wire_len(&entries[0])
        );
        let one_query = QueryRequest {
            inline_changes: vec![entries[0].clone()],
            ..query_base.clone()
        };
        assert_eq!(
            one_query.encoded_len(),
            query_base.encoded_len() + repeated_change_entry_wire_len(&entries[0])
        );

        let (snapshot_chunks, final_chunk) = pack_inline_change_chunks(
            entries.clone(),
            snapshot_base.encoded_len(),
            query_base.encoded_len(),
            max_request_bytes,
            MAX_INLINE_CHANGES,
        )
        .unwrap();

        assert!(
            !snapshot_chunks.is_empty(),
            "long-path batch exceeding 4 MiB must split into multiple chunks"
        );
        let mut total_packed = 0usize;
        for chunk in &snapshot_chunks {
            assert!(chunk.len() <= MAX_INLINE_CHANGES);
            total_packed += chunk.len();
            let req = RunActionsRequest {
                inline_changes: chunk.clone(),
                ..snapshot_base.clone()
            };
            assert!(
                req.encoded_len() <= max_request_bytes,
                "snapshot chunk encoded_len {} exceeded max_request_bytes {max_request_bytes}",
                req.encoded_len()
            );
        }
        total_packed += final_chunk.len();
        let final_req = QueryRequest {
            inline_changes: final_chunk,
            ..query_base
        };
        assert!(final_req.encoded_len() <= max_request_bytes);
        assert_eq!(total_packed, entries.len());
    }

    #[test]
    fn pack_inline_change_chunks_resets_budget_per_chunk_and_flushes_on_large_final_header() {
        // 10 entries of 600 KiB each (~6 MiB total) packed under a 2 MiB budget should split into
        // 4 chunks (3 + 3 + 3 + 1), keeping all files inline without spilling to pre-upload.
        let entries: Vec<ChangeEntry> = (0..10)
            .map(|i| ChangeEntry {
                path: format!("f{i}.bin"),
                kind: ChangeKind::File as i32,
                content: vec![b'x'; 600 * 1024],
                symlink_target: String::new(),
                executable: false,
                seq: 0,
                file_id: Vec::new(),
            })
            .collect();

        let max_req = 2 * 1024 * 1024;
        let (snaps, final_chunk) =
            pack_inline_change_chunks(entries.clone(), 32, 64, max_req, MAX_INLINE_CHANGES)
                .unwrap();
        assert_eq!(snaps.len(), 3);
        assert_eq!(final_chunk.len(), 1);
        assert!(snaps.iter().all(|c| c.len() == 3));

        // When final_base_len leaves no room for the last chunk, flush it into snapshot_chunks.
        let (snaps2, final_chunk2) =
            pack_inline_change_chunks(entries, 32, max_req - 100, max_req, MAX_INLINE_CHANGES)
                .unwrap();
        assert_eq!(snaps2.len(), 4);
        assert!(final_chunk2.is_empty());

        // A single entry exceeding the snapshot budget must fail closed.
        let huge = vec![ChangeEntry {
            path: "too-big.bin".to_string(),
            kind: ChangeKind::File as i32,
            content: vec![b'z'; 1024],
            symlink_target: String::new(),
            executable: false,
            seq: 0,
            file_id: Vec::new(),
        }];
        assert!(pack_inline_change_chunks(huge, 32, 32, 512, MAX_INLINE_CHANGES).is_err());
    }

    #[tokio::test]
    async fn stream_write_file_chunks_splits_lazily_and_sets_total_size_once() {
        use futures::StreamExt as _;

        let payload: Vec<u8> = (0..10u8).collect();
        let chunks: Vec<WriteFileChunk> = stream_write_file_chunks(
            "proj".to_string(),
            "big.bin".to_string(),
            payload.clone(),
            4,
        )
        .collect()
        .await;
        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks[0].total_size, Some(10));
        assert_eq!(chunks[1].total_size, None);
        assert_eq!(chunks[2].total_size, None);
        assert!(
            chunks
                .iter()
                .all(|c| c.project_id == "proj" && c.path == "big.bin")
        );
        let reassembled: Vec<u8> = chunks.into_iter().flat_map(|c| c.chunk).collect();
        assert_eq!(reassembled, payload);
    }

    #[test]
    fn validate_query_params_accepts_server_commands_and_rejects_invalid() {
        for cmd in [
            "status",
            "st",
            "diff",
            "log",
            "show",
            "op log",
            "op-log",
            "evolog",
            "obslog",
            "resolve",
            "revset",
            "resolve-revset",
            "  status  ",
        ] {
            assert!(
                validate_query_params(&QueryParams {
                    command: cmd.to_string(),
                    args: Vec::new(),
                    max_bytes: 0,
                })
                .is_ok(),
                "expected {cmd:?} to be accepted"
            );
        }

        assert!(
            validate_query_params(&QueryParams {
                command: "op".to_string(),
                args: vec!["log".to_string(), "-n".to_string(), "5".to_string()],
                max_bytes: 1024,
            })
            .is_ok()
        );

        for (cmd, args) in [
            ("bogus", vec![]),
            ("", vec![]),
            ("   ", vec![]),
            ("op", vec![]),
            ("op", vec!["restore".to_string()]),
        ] {
            let err = validate_query_params(&QueryParams {
                command: cmd.to_string(),
                args,
                max_bytes: 0,
            })
            .unwrap_err();
            assert!(
                err.to_string().contains("unsupported query command"),
                "unexpected error for {cmd:?}: {err}"
            );
        }

        let neg_err = validate_query_params(&QueryParams {
            command: "status".to_string(),
            args: Vec::new(),
            max_bytes: -1,
        })
        .unwrap_err();
        assert!(neg_err.to_string().contains("non-negative"));
    }

    #[test]
    fn pack_inline_change_chunks_rejects_oversize_final_or_snapshot_base_len() {
        let entry = ChangeEntry {
            path: "a.txt".to_string(),
            kind: ChangeKind::File as i32,
            content: b"hi".to_vec(),
            symlink_target: String::new(),
            executable: false,
            seq: 0,
            file_id: Vec::new(),
        };
        // Non-empty entries with final_base_len > max_request_bytes must fail closed instead of
        // packing entries into snapshot_chunks and sending an oversize final request.
        let err =
            pack_inline_change_chunks(vec![entry], 32, 1025, 1024, MAX_INLINE_CHANGES).unwrap_err();
        assert!(err.to_string().contains("exceeds max request size"));

        // Empty entries with final_base_len > max_request_bytes must also fail closed.
        let err_empty =
            pack_inline_change_chunks(Vec::new(), 32, 1025, 1024, MAX_INLINE_CHANGES).unwrap_err();
        assert!(err_empty.to_string().contains("exceeds max request size"));

        // snapshot_base_len > max_request_bytes must fail closed.
        let err_snap =
            pack_inline_change_chunks(Vec::new(), 1025, 32, 1024, MAX_INLINE_CHANGES).unwrap_err();
        assert!(err_snap.to_string().contains("exceeds max request size"));
    }

    #[test]
    fn map_rpc_error_adds_stale_wc_hint_only_for_stale_precondition() {
        let stale_status = tonic::Status::failed_precondition(format!(
            "{}workspace \"default\" expected @ at aaa, but server @ is bbb",
            jj_server_common::STALE_WC_ERROR_PREFIX
        ));
        let mapped = map_rpc_error(stale_status.clone(), true, "RunActions RPC failed");
        let full = format!("{mapped:#}");
        assert!(full.contains("working copy is stale"), "{full}");
        assert!(full.contains("jj-server-thin open --force"), "{full}");
        assert!(full.contains("jj-server-thin open --no-checkout"), "{full}");
        assert!(full.contains("expected @ at aaa"), "{full}");

        let without_expected = map_rpc_error(stale_status, false, "RunActions RPC failed");
        let full_no_exp = format!("{without_expected:#}");
        assert!(
            !full_no_exp.contains("working copy is stale"),
            "{full_no_exp}"
        );
        assert!(
            full_no_exp.contains("RunActions RPC failed"),
            "{full_no_exp}"
        );

        let other_precond =
            tonic::Status::failed_precondition("refused to move bookmark backwards");
        let mapped_other = map_rpc_error(other_precond, true, "RunActions RPC failed");
        let full_other = format!("{mapped_other:#}");
        assert!(
            !full_other.contains("working copy is stale"),
            "{full_other}"
        );
        assert!(full_other.contains("RunActions RPC failed"), "{full_other}");

        // A `FAILED_PRECONDITION` merely mentioning "stale working copy" mid-message (not starting
        // with `STALE_WC_ERROR_PREFIX`) must not be misclassified as a stale-WC error.
        let incidental_precond = tonic::Status::failed_precondition(
            "refused bookmark move: commit description mentions stale working copy: details",
        );
        let mapped_incidental = map_rpc_error(incidental_precond, true, "RunActions RPC failed");
        let full_incidental = format!("{mapped_incidental:#}");
        assert!(
            !full_incidental.contains("working copy is stale"),
            "{full_incidental}"
        );
        assert!(
            full_incidental.contains("RunActions RPC failed"),
            "{full_incidental}"
        );
    }

    #[tokio::test]
    async fn empty_some_expected_wc_commit_id_fails_closed() {
        assert_eq!(normalize_expected_wc_commit_id(None).unwrap(), None);
        assert_eq!(
            normalize_expected_wc_commit_id(Some("  abcd  ")).unwrap(),
            Some("abcd".to_string())
        );

        let auth = ThinAuth::none()
            .interceptor_for(&Origin::parse("http://127.0.0.1:1").unwrap())
            .unwrap();
        let channel = auth.status_layer(Endpoint::from_static("http://127.0.0.1:1").connect_lazy());
        let (capped, max_request_bytes, max_unary_upload_bytes) =
            compute_client_limits(DEFAULT_MAX_GRPC_MESSAGE_BYTES);
        let mut client = ThinClient {
            workspaces: WorkspacesClient::with_interceptor(channel.clone(), auth.clone())
                .max_decoding_message_size(capped)
                .max_encoding_message_size(capped),
            backend: BackendServiceClient::with_interceptor(channel, auth)
                .max_decoding_message_size(capped)
                .max_encoding_message_size(capped),
            max_request_bytes,
            max_unary_upload_bytes,
        };

        for empty in ["", "   "] {
            let norm_err = normalize_expected_wc_commit_id(Some(empty)).unwrap_err();
            assert!(
                norm_err.to_string().contains("jj-server-thin open"),
                "unexpected normalize error for {empty:?}: {norm_err}"
            );

            let ra_err = client
                .run_actions("proj", "repo/default", Vec::new(), Vec::new(), Some(empty))
                .await
                .unwrap_err();
            assert!(
                ra_err
                    .to_string()
                    .contains("expected_wc_commit_id is empty")
                    && ra_err.to_string().contains("jj-server-thin open"),
                "RunActions must fail closed on Some({empty:?}): {ra_err}"
            );

            let q_err = client
                .query(
                    "proj",
                    "repo/default",
                    Vec::new(),
                    QueryParams {
                        command: "status".to_string(),
                        args: Vec::new(),
                        max_bytes: 0,
                    },
                    Some(empty),
                )
                .await
                .unwrap_err();
            assert!(
                q_err.to_string().contains("expected_wc_commit_id is empty")
                    && q_err.to_string().contains("jj-server-thin open"),
                "Query must fail closed on Some({empty:?}): {q_err}"
            );
        }
    }

    /// The thin client reacts to the server refusing its credential as the library does:
    /// through `AuthStatus` on its channel.
    // The scripted server's checks return `tonic::Status`, as interceptors do.
    #[cfg(unix)]
    #[allow(clippy::result_large_err)]
    mod refusals {
        use std::os::unix::fs::PermissionsExt as _;
        use std::path::Path;
        use std::sync::{Arc, Mutex};

        use jj_server_client_auth::{AuthProblem, CredentialsFile, find_auth_diagnosis};
        use tonic::{Code, Request, Status};

        use super::*;

        const T1: &str = "eyJhbGciOiJSUzI1NiJ9.\
            eyJleHAiOiA0MTAyNDQ0ODAwLCAiZW1haWwiOiAiYWxpY2VAZXhhbXBsZS5jb20iLCAibiI6IDF9.c2ln";
        const T2: &str = "eyJhbGciOiJSUzI1NiJ9.\
            eyJleHAiOiA0MTAyNDQ0ODAwLCAiZW1haWwiOiAiYWxpY2VAZXhhbXBsZS5jb20iLCAibiI6IDJ9.c2ln";
        /// What an accepting test server answers: authentication passed, nothing is served.
        const ACCEPTED: &str = "accepted by the test server";

        type Verdict = Arc<dyn Fn(Option<&str>) -> Result<(), Status> + Send + Sync>;
        type Seen = Arc<Mutex<Vec<(Option<String>, Option<String>)>>>;

        /// A server that records each request's `authorization` and commit token, hands the
        /// `authorization` to `verdict`, and answers an accepted call with `UNIMPLEMENTED`.
        async fn scripted_server(verdict: Verdict) -> (String, Seen) {
            let seen: Seen = Arc::default();
            let seen_srv = Arc::clone(&seen);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let incoming =
                tonic::transport::server::TcpIncoming::from_listener(listener, true, None).unwrap();
            let check = move |req: Request<()>| -> Result<Request<()>, Status> {
                let get = |name: &str| {
                    req.metadata()
                        .get(name)
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_string)
                };
                let auth = get("authorization");
                seen_srv
                    .lock()
                    .unwrap()
                    .push((auth.clone(), get(crate::auth::COMMIT_TOKEN_HEADER)));
                verdict(auth.as_deref())?;
                Err(Status::unimplemented(ACCEPTED))
            };
            tokio::spawn(
                tonic::transport::Server::builder()
                    .layer(tonic::service::interceptor(check))
                    .add_routes(tonic::service::Routes::default())
                    .serve_with_incoming(incoming),
            );
            (format!("http://{addr}"), seen)
        }

        fn refused(code: Code, reason: Option<&'static str>) -> Status {
            let mut md = tonic::metadata::MetadataMap::new();
            if let Some(reason) = reason {
                md.insert(
                    jj_server_common::AUTH_REASON_HEADER,
                    reason.parse().unwrap(),
                );
            }
            Status::with_metadata(code, "refused by the test server", md)
        }

        /// A `gcloud` credential for `url` whose fake gcloud prints `T1` on its first run and
        /// `T2` afterwards, with `vars` as the environment; returns it and a counter of runs.
        fn gcloud_auth(
            url: &str,
            dir: &Path,
            vars: &[(&str, &str)],
        ) -> (ThinAuth, impl Fn() -> usize + use<>) {
            let runs = dir.join("runs");
            let gcloud = dir.join("gcloud");
            std::fs::write(
                &gcloud,
                format!(
                    "#!/bin/sh\necho run >> '{r}'\nif [ \"$(wc -l < '{r}')\" -le 1 ]; then \
                     echo {T1}; else echo {T2}; fi\n",
                    r = runs.display()
                ),
            )
            .unwrap();
            std::fs::set_permissions(&gcloud, std::fs::Permissions::from_mode(0o755)).unwrap();
            let file = CredentialsFile::parse(
                Path::new("/cfg/credentials.toml"),
                &format!(
                    "[[origin]]\nurl = \"{url}\"\nsource = \"gcloud\"\n\
                     account = \"alice@example.com\"\ngcloud_path = \"{}\"\n",
                    gcloud.display()
                ),
            )
            .map(Some);
            let vars: Vec<(String, String)> = vars
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            let auth = ThinAuth::resolve_with(file, None, false, move |name| {
                vars.iter().find(|(k, _)| k == name).map(|(_, v)| v.into())
            })
            .unwrap();
            let count = move || {
                std::fs::read_to_string(&runs)
                    .map(|s| s.lines().count())
                    .unwrap_or(0)
            };
            (auth, count)
        }

        async fn close(url: &str, auth: ThinAuth) -> anyhow::Error {
            let mut client = ThinClient::connect(url, auth, DEFAULT_MAX_GRPC_MESSAGE_BYTES)
                .await
                .unwrap();
            client.close_workspace("w".into()).await.unwrap_err()
        }

        fn status_of(err: &anyhow::Error) -> &Status {
            err.chain()
                .find_map(|e| e.downcast_ref::<Status>())
                .unwrap_or_else(|| panic!("no status in {err:#}"))
        }

        fn auth_of(seen: &Seen) -> Vec<String> {
            seen.lock()
                .unwrap()
                .iter()
                .map(|(a, _)| a.clone().unwrap_or_default())
                .collect()
        }

        /// `UNAUTHENTICATED`: the token is replaced and the call retried once with the fresh
        /// one.
        #[tokio::test(flavor = "multi_thread")]
        async fn a_rejected_token_is_replaced_and_the_call_retried_once() {
            let (url, seen) = scripted_server(Arc::new(|auth| match auth {
                Some(a) if a == format!("Bearer {T2}") => Ok(()),
                _ => Err(refused(Code::Unauthenticated, None)),
            }))
            .await;
            let dir = tempfile::tempdir().unwrap();
            let (auth, runs) = gcloud_auth(&url, dir.path(), &[]);
            let err = close(&url, auth).await;
            assert_eq!(status_of(&err).message(), ACCEPTED, "{err:#}");
            assert_eq!(
                auth_of(&seen),
                [format!("Bearer {T1}"), format!("Bearer {T2}")]
            );
            assert_eq!(runs(), 2);
        }

        /// A second rejection is final and carries the source's login hint, as jj-server-thin
        /// prints it.
        #[tokio::test(flavor = "multi_thread")]
        async fn a_second_rejection_reports_the_login_hint() {
            let (url, seen) =
                scripted_server(Arc::new(|_| Err(refused(Code::Unauthenticated, None)))).await;
            let dir = tempfile::tempdir().unwrap();
            let (auth, _runs) = gcloud_auth(&url, dir.path(), &[]);
            let err = close(&url, auth).await;
            assert_eq!(seen.lock().unwrap().len(), 2, "exactly one retry");
            let diagnosis = find_auth_diagnosis(err.as_ref()).unwrap();
            assert_eq!(diagnosis.problem, AuthProblem::CredentialRejected);
            assert_eq!(
                diagnosis.hint.as_deref(),
                Some("Run `gcloud auth login alice@example.com`.")
            );
        }

        /// `not-admitted`: no retry, and the token is replaced for the next call.
        #[tokio::test(flavor = "multi_thread")]
        async fn not_admitted_replaces_the_token_without_a_retry() {
            let (url, seen) = scripted_server(Arc::new(|auth| match auth {
                Some(a) if a == format!("Bearer {T2}") => Ok(()),
                _ => Err(refused(
                    Code::PermissionDenied,
                    Some(jj_server_common::AUTH_REASON_NOT_ADMITTED),
                )),
            }))
            .await;
            let dir = tempfile::tempdir().unwrap();
            let (auth, runs) = gcloud_auth(&url, dir.path(), &[]);
            let mut client = ThinClient::connect(&url, auth, DEFAULT_MAX_GRPC_MESSAGE_BYTES)
                .await
                .unwrap();
            let err = client.close_workspace("w".into()).await.unwrap_err();
            assert_eq!(status_of(&err).code(), Code::PermissionDenied);
            assert_eq!(auth_of(&seen), [format!("Bearer {T1}")], "no retry");
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            loop {
                let err = client.close_workspace("w".into()).await.unwrap_err();
                if status_of(&err).message() == ACCEPTED {
                    break;
                }
                assert!(std::time::Instant::now() < deadline, "never replaced");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert_eq!(runs(), 2);
        }

        /// A rejected commit token is not the bearer: no retry with the bearer, no hint, and
        /// the bearer's source is never run.
        #[tokio::test(flavor = "multi_thread")]
        async fn a_rejected_commit_token_passes_through() {
            let (url, seen) =
                scripted_server(Arc::new(|_| Err(refused(Code::Unauthenticated, None)))).await;
            let dir = tempfile::tempdir().unwrap();
            let (auth, runs) = gcloud_auth(
                &url,
                dir.path(),
                &[
                    (jj_server_client_auth::COMMIT_TOKEN_VAR, "jjscs1.p.s"),
                    (jj_server_client_auth::AUTH_ORIGINS_VAR, &url),
                ],
            );
            let err = close(&url, auth).await;
            assert_eq!(status_of(&err).code(), Code::Unauthenticated);
            assert_eq!(
                seen.lock().unwrap().as_slice(),
                [(None, Some("jjscs1.p.s".to_string()))]
            );
            assert_eq!(find_auth_diagnosis(err.as_ref()).unwrap().hint, None);
            assert_eq!(runs(), 0);
        }
    }
}
