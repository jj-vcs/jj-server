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

use std::collections::{HashMap, HashSet, VecDeque};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use jjserver_proto::commit_store::backend::tree_value;
use parking_lot::Mutex;
use prost::Message as _;
use tokio::runtime::Handle;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use tonic::metadata::{Ascii, MetadataValue};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use uuid::Uuid;

use crate::config::ServerConfig;
use crate::error_util::{StoreError, StoreResult};
use crate::hash_utils::{is_empty_tree_id, EMPTY_TREE_SHA1_BYTES};
use crate::metrics::MetricsRegistry;
use crate::reapi_proto::build::bazel::remote::execution::v2::content_addressable_storage_client::ContentAddressableStorageClient;
use crate::reapi_proto::build::bazel::remote::execution::v2::{
    batch_update_blobs_request, compressor, digest_function, BatchUpdateBlobsRequest, Digest,
    FindMissingBlobsRequest,
};
use crate::reapi_proto::google::bytestream::byte_stream_client::ByteStreamClient;
use crate::reapi_proto::google::bytestream::WriteRequest;
use crate::traits::{CasMirrorService, MirrorTreeStats, ObjectStore, ProjectFormat};

/// Blobs strictly smaller than 2 MiB upload via `ContentAddressableStorage.BatchUpdateBlobs`;
/// blobs `>= 2 MiB` stream via `ByteStream.Write`.
pub const MAX_INLINE_BLOB_BYTES: usize = 2 * 1024 * 1024;

/// Minimum blob size (`256 KiB`) replicated to every instance in `BAZEL_CAS_MIRROR_INSTANCE_NAMES`
/// (matching bazel-build's chunked-blob threshold where large objects become instance-scoped).
pub const LARGE_BLOB_MULTI_INSTANCE_BYTES: usize = 256 * 1024;

/// Maximum wire budget when coalescing *multiple* `< 2 MiB` blobs into a single
/// `BatchUpdateBlobsRequest` so serialized protobuf framing stays safely under
/// bazel-build's `maximumMessageSizeBytes` (`2 MiB`).
const MAX_COALESCED_BATCH_WIRE_BYTES: usize = MAX_INLINE_BLOB_BYTES - 16 * 1024;

/// Maximum number of small blobs coalesced into one `BatchUpdateBlobs` RPC.
const MAX_BATCH_ITEMS: usize = 64;

/// Per-entry protobuf framing allowance (`Digest` hash + varint length prefixes + tags).
const PROTO_ENTRY_OVERHEAD_BYTES: usize = 128;

/// Streaming chunk size for `ByteStream.Write` (`512 KiB`).
pub const BYTESTREAM_CHUNK_BYTES: usize = 512 * 1024;

/// Maximum number of digests sent per `ContentAddressableStorage.FindMissingBlobs` call.
pub const FIND_MISSING_CHUNK_SIZE: usize = 1_000;

/// Upper bound on queued item count in addition to `bazel_cas_queue_bytes`.
const MAX_QUEUE_ITEMS: usize = 262_144;

/// Maximum gRPC message size configured on CAS / ByteStream clients (`16 MiB`).
const CLIENT_MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;

/// Normalizes a configured CAS endpoint (`grpc://` -> `http://`, `grpcs://` -> `https://`).
pub fn normalize_cas_endpoint(raw: &str) -> StoreResult<Option<String>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let normalized = if let Some(rest) = trimmed.strip_prefix("grpc://") {
        format!("http://{rest}")
    } else if let Some(rest) = trimmed.strip_prefix("grpcs://") {
        format!("https://{rest}")
    } else if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else if !trimmed.contains("://") {
        format!("http://{trimmed}")
    } else {
        return Err(StoreError::InvalidArgument(format!(
            "unsupported CAS endpoint scheme in {trimmed:?}"
        )));
    };

    Endpoint::from_shared(normalized.clone()).map_err(|e| {
        StoreError::InvalidArgument(format!("invalid bazel_cas_endpoint {trimmed:?}: {e}"))
    })?;
    Ok(Some(normalized))
}

/// Formats the REAPI v2 `ByteStream.Write` resource name:
/// `{instance_name}/uploads/{uuid_v4}/blobs/{sha256_hex}/{size_bytes}`
/// (or `uploads/{uuid_v4}/blobs/{sha256_hex}/{size_bytes}` when `instance_name` is empty).
pub fn format_bytestream_write_resource(
    instance_name: &str,
    upload_uuid: Uuid,
    sha256_hex: &str,
    size_bytes: usize,
) -> String {
    let inst = instance_name.trim_matches('/');
    if inst.is_empty() {
        format!("uploads/{upload_uuid}/blobs/{sha256_hex}/{size_bytes}")
    } else {
        format!("{inst}/uploads/{upload_uuid}/blobs/{sha256_hex}/{size_bytes}")
    }
}

fn is_any_empty_tree_id(tree_id: &[u8]) -> bool {
    tree_id.is_empty()
        || tree_id == EMPTY_TREE_SHA1_BYTES
        || is_empty_tree_id(tree_id, ProjectFormat::Sha256)
        || tree_id.iter().all(|&b| b == 0)
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct FileStamp {
    ino: u64,
    size: u64,
    mtime: i64,
    mtime_nsec: i64,
}

struct CachedTokenState {
    stamp: Option<FileStamp>,
    last_read: Option<Instant>,
    header: Option<MetadataValue<Ascii>>,
}

/// Reads and refreshes a projected Kubernetes ServiceAccount JWT (`aud: jj-server-build`)
/// from disk whenever the file exists and is non-empty.
pub struct BearerTokenSource {
    path: PathBuf,
    cache: Mutex<CachedTokenState>,
}

impl BearerTokenSource {
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            cache: Mutex::new(CachedTokenState {
                stamp: None,
                last_read: None,
                header: None,
            }),
        }
    }

    pub fn load_header(&self) -> Option<MetadataValue<Ascii>> {
        let meta = match std::fs::metadata(&self.path) {
            Ok(m) if m.is_file() && m.len() > 0 => m,
            _ => {
                let mut guard = self.cache.lock();
                guard.stamp = None;
                guard.last_read = None;
                guard.header = None;
                return None;
            }
        };

        let stamp = FileStamp {
            ino: meta.ino(),
            size: meta.len(),
            mtime: meta.mtime(),
            mtime_nsec: meta.mtime_nsec(),
        };

        {
            let guard = self.cache.lock();
            if guard.stamp == Some(stamp)
                && guard
                    .last_read
                    .is_some_and(|t| t.elapsed() < Duration::from_millis(50))
            {
                return guard.header.clone();
            }
        }

        let header = Self::read_and_parse(&self.path);
        let mut guard = self.cache.lock();
        guard.stamp = Some(stamp);
        guard.last_read = Some(Instant::now());
        guard.header = header.clone();
        header
    }

    fn read_and_parse(path: &Path) -> Option<MetadataValue<Ascii>> {
        let raw = std::fs::read_to_string(path).ok()?;
        let token = raw.trim();
        if token.is_empty() {
            return None;
        }
        format!("Bearer {token}")
            .parse::<MetadataValue<Ascii>>()
            .ok()
    }
}

struct CasRpcClient {
    channels: Vec<Channel>,
    next_channel: AtomicUsize,
    token_source: BearerTokenSource,
}

impl CasRpcClient {
    fn connect_lazy_pool(
        endpoint_uri: &str,
        pool_size: usize,
        token_path: PathBuf,
    ) -> StoreResult<Arc<Self>> {
        let mut endpoint = Endpoint::from_shared(endpoint_uri.to_string())
            .map_err(|e| {
                StoreError::InvalidArgument(format!("invalid CAS URI {endpoint_uri:?}: {e}"))
            })?
            .connect_timeout(Duration::from_secs(5))
            .tcp_nodelay(true);

        if endpoint_uri.starts_with("https://") {
            let _ = rustls::crypto::ring::default_provider().install_default();
            endpoint = endpoint
                .tls_config(ClientTlsConfig::new().with_enabled_roots())
                .map_err(|e| StoreError::Internal(format!("CAS TLS config error: {e}")))?;
        }

        let count = pool_size.clamp(1, 8);
        let mut channels = Vec::with_capacity(count);
        for _ in 0..count {
            channels.push(endpoint.connect_lazy());
        }

        Ok(Arc::new(Self {
            channels,
            next_channel: AtomicUsize::new(0),
            token_source: BearerTokenSource::new(token_path),
        }))
    }

    fn pick_channel(&self) -> Channel {
        let idx = self.next_channel.fetch_add(1, Ordering::Relaxed) % self.channels.len();
        self.channels[idx].clone()
    }

    fn cas_client(&self) -> ContentAddressableStorageClient<Channel> {
        ContentAddressableStorageClient::new(self.pick_channel())
            .max_decoding_message_size(CLIENT_MAX_MESSAGE_BYTES)
            .max_encoding_message_size(CLIENT_MAX_MESSAGE_BYTES)
    }

    fn bytestream_client(&self) -> ByteStreamClient<Channel> {
        ByteStreamClient::new(self.pick_channel())
            .max_decoding_message_size(CLIENT_MAX_MESSAGE_BYTES)
            .max_encoding_message_size(CLIENT_MAX_MESSAGE_BYTES)
    }

    fn wrap_request<T>(&self, body: T) -> tonic::Request<T> {
        let mut req = tonic::Request::new(body);
        if let Some(auth_val) = self.token_source.load_header() {
            req.metadata_mut().insert("authorization", auth_val);
        }
        req
    }

    async fn find_missing_digests_for_instance(
        &self,
        instance_name: &str,
        digests: &[Digest],
    ) -> Result<HashSet<[u8; 32]>, tonic::Status> {
        let mut missing = HashSet::new();
        for chunk in digests.chunks(FIND_MISSING_CHUNK_SIZE) {
            let req_proto = FindMissingBlobsRequest {
                instance_name: instance_name.to_string(),
                blob_digests: chunk.to_vec(),
                digest_function: digest_function::Value::Sha256 as i32,
            };
            let mut client = self.cas_client();
            let resp = client
                .find_missing_blobs(self.wrap_request(req_proto))
                .await?
                .into_inner();
            for d in resp.missing_blob_digests {
                let decoded = hex::decode(d.hash.trim()).map_err(|e| {
                    tonic::Status::internal(format!(
                        "CAS returned invalid missing digest hex {:?}: {e}",
                        d.hash
                    ))
                })?;
                let arr: [u8; 32] = decoded.try_into().map_err(|_| {
                    tonic::Status::internal(format!(
                        "CAS returned non-32-byte SHA-256 digest {:?}",
                        d.hash
                    ))
                })?;
                missing.insert(arr);
            }
        }
        Ok(missing)
    }

    async fn upload_small_batch_for_instance(
        &self,
        instance_name: &str,
        items: &[([u8; 32], Bytes)],
    ) -> Result<(), tonic::Status> {
        if items.is_empty() {
            return Ok(());
        }
        let requests: Vec<batch_update_blobs_request::Request> = items
            .iter()
            .map(|(sha256, bytes)| batch_update_blobs_request::Request {
                digest: Some(Digest {
                    hash: hex::encode(sha256),
                    size_bytes: bytes.len() as i64,
                }),
                data: bytes.to_vec(),
                compressor: compressor::Value::Identity as i32,
            })
            .collect();

        let batch_req = BatchUpdateBlobsRequest {
            instance_name: instance_name.to_string(),
            requests,
            digest_function: digest_function::Value::Sha256 as i32,
        };
        let single_near_limit = items.len() == 1 && batch_req.encoded_len() > MAX_INLINE_BLOB_BYTES;

        let mut client = self.cas_client();
        match client
            .batch_update_blobs(self.wrap_request(batch_req))
            .await
        {
            Ok(resp) => {
                let inner = resp.into_inner();
                if inner.responses.len() != items.len() {
                    return Err(tonic::Status::internal(format!(
                        "BatchUpdateBlobs returned {} responses for {} requests",
                        inner.responses.len(),
                        items.len()
                    )));
                }
                for entry in inner.responses {
                    let code = entry.status.as_ref().map_or(0, |s| s.code);
                    if code != 0 {
                        let msg = entry
                            .status
                            .map(|s| s.message)
                            .unwrap_or_else(|| "BatchUpdateBlobs item failed".to_string());
                        return Err(tonic::Status::new(tonic::Code::from_i32(code), msg));
                    }
                }
                Ok(())
            }
            Err(status)
                if single_near_limit
                    && matches!(
                        status.code(),
                        tonic::Code::ResourceExhausted | tonic::Code::InvalidArgument
                    ) =>
            {
                let (sha256, ref content) = items[0];
                self.upload_bytestream_for_instance(instance_name, sha256, content)
                    .await
            }
            Err(status) => Err(status),
        }
    }

    async fn upload_bytestream_for_instance(
        &self,
        instance_name: &str,
        sha256: [u8; 32],
        content: &Bytes,
    ) -> Result<(), tonic::Status> {
        let total_len = content.len();
        let sha256_hex = hex::encode(sha256);
        let resource_name =
            format_bytestream_write_resource(instance_name, Uuid::new_v4(), &sha256_hex, total_len);

        let mut chunks = Vec::with_capacity(total_len.div_ceil(BYTESTREAM_CHUNK_BYTES).max(1));
        if total_len == 0 {
            chunks.push(WriteRequest {
                resource_name,
                write_offset: 0,
                finish_write: true,
                data: Vec::new(),
            });
        } else {
            let mut offset = 0usize;
            while offset < total_len {
                let end = (offset + BYTESTREAM_CHUNK_BYTES).min(total_len);
                let finish_write = end == total_len;
                chunks.push(WriteRequest {
                    resource_name: resource_name.clone(),
                    write_offset: offset as i64,
                    finish_write,
                    data: content[offset..end].to_vec(),
                });
                offset = end;
            }
        }

        let req = self.wrap_request(tokio_stream::iter(chunks));
        let mut client = self.bytestream_client();
        let resp = client.write(req).await?.into_inner();
        if resp.committed_size != total_len as i64 {
            return Err(tonic::Status::internal(format!(
                "ByteStream.Write committed_size {} != expected {}",
                resp.committed_size, total_len
            )));
        }
        Ok(())
    }
}

struct ByteReservation {
    queued_bytes: Arc<AtomicUsize>,
    bytes: usize,
}

impl ByteReservation {
    fn try_acquire(
        queued_bytes: &Arc<AtomicUsize>,
        max_bytes: usize,
        bytes: usize,
    ) -> Option<Self> {
        let mut cur = queued_bytes.load(Ordering::Relaxed);
        loop {
            let next = match cur.checked_add(bytes) {
                Some(n) if n <= max_bytes => n,
                _ => return None,
            };
            match queued_bytes.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Relaxed)
            {
                Ok(_) => {
                    return Some(Self {
                        queued_bytes: Arc::clone(queued_bytes),
                        bytes,
                    });
                }
                Err(actual) => cur = actual,
            }
        }
    }
}

impl Drop for ByteReservation {
    fn drop(&mut self) {
        self.queued_bytes.fetch_sub(self.bytes, Ordering::Release);
    }
}

struct QueuedBlob {
    sha256: [u8; 32],
    content: Bytes,
    enqueued_at: Instant,
    _reservation: ByteReservation,
}

struct QueueState {
    closed: bool,
    items: VecDeque<QueuedBlob>,
}

struct MirrorQueueInner {
    rpc: Arc<CasRpcClient>,
    primary_instance: String,
    extra_large_instances: Vec<String>,
    metrics: Arc<MetricsRegistry>,
    queued_bytes: Arc<AtomicUsize>,
    max_queue_bytes: usize,
    max_queue_items: usize,
    queue: Mutex<QueueState>,
    semaphore: Semaphore,
}

/// Non-blocking REAPI v2 background CAS mirror + `MirrorTree` service.
pub struct CasMirror {
    inner: Arc<MirrorQueueInner>,
    workers: Vec<JoinHandle<()>>,
}

impl CasMirror {
    pub fn new(
        endpoint_uri: &str,
        instance_name: String,
        token_path: PathBuf,
        uploaders: usize,
        max_queue_bytes: usize,
        metrics: Arc<MetricsRegistry>,
    ) -> StoreResult<Arc<Self>> {
        let instances = vec![instance_name.clone()];
        Self::new_with_mirror_instances(
            endpoint_uri,
            instance_name,
            instances,
            token_path,
            uploaders,
            max_queue_bytes,
            metrics,
        )
    }

    pub fn new_with_mirror_instances(
        endpoint_uri: &str,
        primary_instance: String,
        mirror_instances: Vec<String>,
        token_path: PathBuf,
        uploaders: usize,
        max_queue_bytes: usize,
        metrics: Arc<MetricsRegistry>,
    ) -> StoreResult<Arc<Self>> {
        let handle = Handle::try_current().map_err(|_| {
            StoreError::Internal("CasMirror::new requires an active Tokio runtime".to_string())
        })?;
        let worker_count = uploaders.max(1);
        let rpc = CasRpcClient::connect_lazy_pool(endpoint_uri, worker_count, token_path)?;
        let extra_large_instances: Vec<String> = mirror_instances
            .into_iter()
            .filter(|inst| {
                let t = inst.trim();
                !t.is_empty() && t != primary_instance
            })
            .collect();
        let inner = Arc::new(MirrorQueueInner {
            rpc,
            primary_instance,
            extra_large_instances,
            metrics,
            queued_bytes: Arc::new(AtomicUsize::new(0)),
            max_queue_bytes,
            max_queue_items: MAX_QUEUE_ITEMS,
            queue: Mutex::new(QueueState {
                closed: false,
                items: VecDeque::new(),
            }),
            semaphore: Semaphore::new(0),
        });

        let mut workers = Vec::with_capacity(worker_count);
        for _ in 0..worker_count {
            let worker_inner = Arc::clone(&inner);
            workers.push(handle.spawn(async move {
                uploader_worker_loop(worker_inner).await;
            }));
        }

        Ok(Arc::new(Self { inner, workers }))
    }

    pub fn queued_bytes(&self) -> usize {
        self.inner.queued_bytes.load(Ordering::Acquire)
    }
}

impl Drop for CasMirror {
    fn drop(&mut self) {
        {
            let mut q = self.inner.queue.lock();
            q.closed = true;
            q.items.clear();
        }
        self.inner.semaphore.close();
        for worker in &self.workers {
            worker.abort();
        }
    }
}

enum DequeuedWork {
    SmallBatch(Vec<QueuedBlob>),
    LargeBlob(QueuedBlob),
}

async fn retry_cas_unavailable<F, Fut>(mut op: F) -> Result<(), tonic::Status>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<(), tonic::Status>>,
{
    for attempt in 0..3 {
        match op().await {
            Ok(()) => return Ok(()),
            Err(e) if attempt < 2 && e.code() == tonic::Code::Unavailable => {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            Err(e) => return Err(e),
        }
    }
    unreachable!()
}

async fn uploader_worker_loop(inner: Arc<MirrorQueueInner>) {
    loop {
        let permit = match inner.semaphore.acquire().await {
            Ok(p) => p,
            Err(_) => break,
        };
        permit.forget();

        let work = {
            let mut q = inner.queue.lock();
            let Some(first) = q.items.pop_front() else {
                if q.closed {
                    break;
                }
                continue;
            };

            if first.content.len() >= MAX_INLINE_BLOB_BYTES {
                DequeuedWork::LargeBlob(first)
            } else {
                let mut batch_wire_bytes = first.content.len() + PROTO_ENTRY_OVERHEAD_BYTES;
                let mut batch = Vec::with_capacity(16);
                batch.push(first);

                while batch.len() < MAX_BATCH_ITEMS {
                    let Some(front) = q.items.front() else {
                        break;
                    };
                    let next_len = front.content.len();
                    if next_len >= MAX_INLINE_BLOB_BYTES {
                        break;
                    }
                    let next_wire = next_len + PROTO_ENTRY_OVERHEAD_BYTES;
                    if batch_wire_bytes + next_wire > MAX_COALESCED_BATCH_WIRE_BYTES {
                        break;
                    }
                    let Ok(extra_permit) = inner.semaphore.try_acquire() else {
                        break;
                    };
                    extra_permit.forget();
                    let next_item = q.items.pop_front().expect("checked front is Some");
                    batch_wire_bytes += next_wire;
                    batch.push(next_item);
                }
                DequeuedWork::SmallBatch(batch)
            }
        };

        match work {
            DequeuedWork::SmallBatch(batch) => {
                let payload: Vec<([u8; 32], Bytes)> = batch
                    .iter()
                    .map(|item| (item.sha256, item.content.clone()))
                    .collect();
                if let Err(err) = retry_cas_unavailable(|| {
                    inner
                        .rpc
                        .upload_small_batch_for_instance(&inner.primary_instance, &payload)
                })
                .await
                {
                    tracing::warn!(
                        instance = %inner.primary_instance,
                        batch_len = batch.len(),
                        error = %err,
                        "background CAS BatchUpdateBlobs upload failed"
                    );
                } else {
                    for item in &batch {
                        inner
                            .metrics
                            .record_cas_mirror_lag(item.enqueued_at.elapsed());
                    }
                }

                // Replicate blobs >= 256 KiB to every extra listed CAS instance.
                let large_items: Vec<([u8; 32], Bytes)> = batch
                    .iter()
                    .filter(|item| item.content.len() >= LARGE_BLOB_MULTI_INSTANCE_BYTES)
                    .map(|item| (item.sha256, item.content.clone()))
                    .collect();
                if !large_items.is_empty() {
                    for inst in &inner.extra_large_instances {
                        if let Err(err) = retry_cas_unavailable(|| {
                            inner
                                .rpc
                                .upload_small_batch_for_instance(inst, &large_items)
                        })
                        .await
                        {
                            tracing::warn!(
                                instance = %inst,
                                batch_len = large_items.len(),
                                error = %err,
                                "background CAS BatchUpdateBlobs replication failed"
                            );
                        }
                    }
                }
                drop(batch);
            }
            DequeuedWork::LargeBlob(item) => {
                if let Err(err) = retry_cas_unavailable(|| {
                    inner.rpc.upload_bytestream_for_instance(
                        &inner.primary_instance,
                        item.sha256,
                        &item.content,
                    )
                })
                .await
                {
                    tracing::warn!(
                        instance = %inner.primary_instance,
                        size_bytes = item.content.len(),
                        error = %err,
                        "background CAS ByteStream.Write upload failed"
                    );
                } else {
                    inner
                        .metrics
                        .record_cas_mirror_lag(item.enqueued_at.elapsed());
                }

                for inst in &inner.extra_large_instances {
                    if let Err(err) = retry_cas_unavailable(|| {
                        inner
                            .rpc
                            .upload_bytestream_for_instance(inst, item.sha256, &item.content)
                    })
                    .await
                    {
                        tracing::warn!(
                            instance = %inst,
                            size_bytes = item.content.len(),
                            error = %err,
                            "background CAS ByteStream.Write replication failed"
                        );
                    }
                }
                drop(item);
            }
        }
    }
}

#[derive(Clone)]
struct TreeBlobRef {
    object_id: Vec<u8>,
    sha256: [u8; 32],
    size_bytes: i64,
}

async fn collect_commit_blobs(
    project_id: &str,
    commit_id_hex: &str,
    object_store: &dyn ObjectStore,
) -> Result<(String, Vec<TreeBlobRef>), tonic::Status> {
    let commit_bytes = hex::decode(commit_id_hex.trim())
        .map_err(|e| tonic::Status::invalid_argument(format!("invalid commit hex: {e}")))?;
    let commit = object_store
        .get_commit(project_id, &commit_bytes)
        .await?
        .ok_or_else(|| tonic::Status::not_found(format!("commit {commit_id_hex} not found")))?;

    let primary_tree_id = commit
        .root_tree_id
        .first()
        .map(hex::encode)
        .unwrap_or_default();

    let mut visited_trees: HashSet<Vec<u8>> = HashSet::new();
    let mut visited_file_oids: HashSet<Vec<u8>> = HashSet::new();
    let mut blobs_by_sha256: HashMap<[u8; 32], usize> = HashMap::new();
    let mut distinct_blobs: Vec<TreeBlobRef> = Vec::new();

    let mut tree_queue: VecDeque<Vec<u8>> = commit.root_tree_id.into_iter().collect();
    while let Some(tree_oid) = tree_queue.pop_front() {
        if is_any_empty_tree_id(&tree_oid) || !visited_trees.insert(tree_oid.clone()) {
            continue;
        }
        let entries = object_store
            .get_tree(project_id, &tree_oid)
            .await?
            .ok_or_else(|| {
                tonic::Status::not_found(format!("tree {} not found", hex::encode(&tree_oid)))
            })?;

        for entry in entries {
            let Some(val) = entry.value.and_then(|v| v.value) else {
                continue;
            };
            match val {
                tree_value::Value::TreeId(sub_tree_id) => {
                    if !is_any_empty_tree_id(&sub_tree_id) && !visited_trees.contains(&sub_tree_id)
                    {
                        tree_queue.push_back(sub_tree_id);
                    }
                }
                tree_value::Value::File(file) => {
                    if !visited_file_oids.insert(file.id.clone()) {
                        continue;
                    }
                    let (sha256, size_bytes) = object_store
                        .get_blob_digest(project_id, &file.id)
                        .await?
                        .ok_or_else(|| {
                            tonic::Status::not_found(format!(
                                "blob {} not found",
                                hex::encode(&file.id)
                            ))
                        })?;
                    // REAPI v2 implicitly has the 0-byte empty blob in every CAS.
                    if size_bytes <= 0 {
                        continue;
                    }
                    if let std::collections::hash_map::Entry::Vacant(entry) =
                        blobs_by_sha256.entry(sha256)
                    {
                        let idx = distinct_blobs.len();
                        entry.insert(idx);
                        distinct_blobs.push(TreeBlobRef {
                            object_id: file.id,
                            sha256,
                            size_bytes,
                        });
                    }
                }
                tree_value::Value::SymlinkId(_) | tree_value::Value::ConflictId(_) => {}
            }
        }
    }

    Ok((primary_tree_id, distinct_blobs))
}

#[allow(clippy::too_many_arguments)]
async fn mirror_blobs_for_instance(
    rpc: &CasRpcClient,
    metrics: &MetricsRegistry,
    instance_name: &str,
    project_id: &str,
    blobs: &[&TreeBlobRef],
    object_store: &dyn ObjectStore,
    fetched_cache: &mut HashMap<[u8; 32], Bytes>,
    uploaded_digests: &mut HashSet<[u8; 32]>,
    uploaded_bytes: &mut i64,
) -> Result<(), tonic::Status> {
    if blobs.is_empty() {
        return Ok(());
    }
    let digests: Vec<Digest> = blobs
        .iter()
        .map(|b| Digest {
            hash: hex::encode(b.sha256),
            size_bytes: b.size_bytes,
        })
        .collect();
    let missing_hashes = rpc
        .find_missing_digests_for_instance(instance_name, &digests)
        .await?;
    if missing_hashes.is_empty() {
        return Ok(());
    }

    let mut small_batch: Vec<([u8; 32], Bytes)> = Vec::new();
    let mut small_batch_wire_bytes = 0usize;

    for blob_ref in blobs {
        if !missing_hashes.contains(&blob_ref.sha256) {
            continue;
        }
        let content = if let Some(cached) = fetched_cache.get(&blob_ref.sha256) {
            cached.clone()
        } else {
            let loaded = object_store
                .get_blob(project_id, &blob_ref.object_id)
                .await?
                .ok_or_else(|| {
                    tonic::Status::not_found(format!(
                        "blob {} missing bytes during mirror_tree",
                        hex::encode(&blob_ref.object_id)
                    ))
                })?;
            if loaded.len() >= LARGE_BLOB_MULTI_INSTANCE_BYTES {
                fetched_cache.insert(blob_ref.sha256, loaded.clone());
            }
            loaded
        };

        if uploaded_digests.insert(blob_ref.sha256) {
            *uploaded_bytes += content.len() as i64;
        }

        if content.len() >= MAX_INLINE_BLOB_BYTES {
            let start = Instant::now();
            rpc.upload_bytestream_for_instance(instance_name, blob_ref.sha256, &content)
                .await?;
            metrics.record_cas_mirror_lag(start.elapsed());
        } else {
            let entry_wire = content.len() + PROTO_ENTRY_OVERHEAD_BYTES;
            if !small_batch.is_empty()
                && (small_batch.len() >= MAX_BATCH_ITEMS
                    || small_batch_wire_bytes + entry_wire > MAX_COALESCED_BATCH_WIRE_BYTES)
            {
                let start = Instant::now();
                rpc.upload_small_batch_for_instance(instance_name, &small_batch)
                    .await?;
                let elapsed = start.elapsed();
                for _ in 0..small_batch.len() {
                    metrics.record_cas_mirror_lag(elapsed);
                }
                small_batch.clear();
                small_batch_wire_bytes = 0;
            }
            small_batch_wire_bytes += entry_wire;
            small_batch.push((blob_ref.sha256, content));
        }
    }

    if !small_batch.is_empty() {
        let start = Instant::now();
        rpc.upload_small_batch_for_instance(instance_name, &small_batch)
            .await?;
        let elapsed = start.elapsed();
        for _ in 0..small_batch.len() {
            metrics.record_cas_mirror_lag(elapsed);
        }
    }
    Ok(())
}

#[async_trait]
impl CasMirrorService for CasMirror {
    fn enqueue_blob(&self, sha256: [u8; 32], content: Bytes) {
        if content.is_empty() {
            return;
        }
        let Some(reservation) = ByteReservation::try_acquire(
            &self.inner.queued_bytes,
            self.inner.max_queue_bytes,
            content.len(),
        ) else {
            self.inner.metrics.record_cas_mirror_dropped(1);
            return;
        };

        let mut q = self.inner.queue.lock();
        if q.closed || q.items.len() >= self.inner.max_queue_items {
            drop(q);
            drop(reservation);
            self.inner.metrics.record_cas_mirror_dropped(1);
            return;
        }
        q.items.push_back(QueuedBlob {
            sha256,
            content,
            enqueued_at: Instant::now(),
            _reservation: reservation,
        });
        self.inner.semaphore.add_permits(1);
    }

    async fn mirror_tree(
        &self,
        project_id: &str,
        commit_id_hex: &str,
        object_store: &dyn ObjectStore,
    ) -> Result<MirrorTreeStats, tonic::Status> {
        let (tree_id, distinct_blobs) =
            collect_commit_blobs(project_id, commit_id_hex, object_store).await?;
        let total_blobs = distinct_blobs.len() as i64;
        if distinct_blobs.is_empty() {
            return Ok(MirrorTreeStats {
                tree_id,
                total_blobs: 0,
                uploaded_blobs: 0,
                uploaded_bytes: 0,
            });
        }

        let mut fetched_cache: HashMap<[u8; 32], Bytes> = HashMap::new();
        let mut uploaded_digests: HashSet<[u8; 32]> = HashSet::new();
        let mut uploaded_bytes = 0i64;

        let all_refs: Vec<&TreeBlobRef> = distinct_blobs.iter().collect();
        mirror_blobs_for_instance(
            &self.inner.rpc,
            &self.inner.metrics,
            &self.inner.primary_instance,
            project_id,
            &all_refs,
            object_store,
            &mut fetched_cache,
            &mut uploaded_digests,
            &mut uploaded_bytes,
        )
        .await?;

        if !self.inner.extra_large_instances.is_empty() {
            let large_refs: Vec<&TreeBlobRef> = distinct_blobs
                .iter()
                .filter(|b| b.size_bytes >= LARGE_BLOB_MULTI_INSTANCE_BYTES as i64)
                .collect();
            for inst in &self.inner.extra_large_instances {
                mirror_blobs_for_instance(
                    &self.inner.rpc,
                    &self.inner.metrics,
                    inst,
                    project_id,
                    &large_refs,
                    object_store,
                    &mut fetched_cache,
                    &mut uploaded_digests,
                    &mut uploaded_bytes,
                )
                .await?;
            }
        }

        Ok(MirrorTreeStats {
            tree_id,
            total_blobs,
            uploaded_blobs: uploaded_digests.len() as i64,
            uploaded_bytes,
        })
    }
}

/// No-op CAS mirror used when `config.bazel_cas_endpoint` is unset. `mirror_tree` still walks
/// the commit so callers get accurate `total_blobs`, but nothing is uploaded.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopCasMirror;

#[async_trait]
impl CasMirrorService for NoopCasMirror {
    fn enqueue_blob(&self, _sha256: [u8; 32], _content: Bytes) {}

    async fn mirror_tree(
        &self,
        project_id: &str,
        commit_id_hex: &str,
        object_store: &dyn ObjectStore,
    ) -> Result<MirrorTreeStats, tonic::Status> {
        let (tree_id, distinct_blobs) =
            collect_commit_blobs(project_id, commit_id_hex, object_store).await?;
        Ok(MirrorTreeStats {
            tree_id,
            total_blobs: distinct_blobs.len() as i64,
            uploaded_blobs: 0,
            uploaded_bytes: 0,
        })
    }
}

pub fn build_cas_mirror(
    config: &ServerConfig,
    metrics: Arc<MetricsRegistry>,
) -> StoreResult<Arc<dyn CasMirrorService>> {
    let Some(ref raw_endpoint) = config.bazel_cas_endpoint else {
        return Ok(Arc::new(NoopCasMirror));
    };
    let Some(endpoint_uri) = normalize_cas_endpoint(raw_endpoint)? else {
        return Ok(Arc::new(NoopCasMirror));
    };

    let mirror = CasMirror::new_with_mirror_instances(
        &endpoint_uri,
        config.bazel_cas_instance_name.clone(),
        config.effective_cas_mirror_instance_names(),
        config.bazel_cas_token_path.clone(),
        config.bazel_cas_uploaders,
        config.bazel_cas_queue_bytes,
        metrics,
    )?;
    Ok(mirror)
}

#[cfg(test)]
mod tests;
