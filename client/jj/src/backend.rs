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

//! Custom `jj-lib` `Backend` implementation backed by jj-server gRPC (`BackendService`, optional
//! per-node `jj-cache` for immutable blob/tree reads, and `StoreExt` stateless chunked uploads
//! for file blobs larger than 4 MiB).

use std::collections::{HashMap, HashSet};
use std::fmt::{Debug, Formatter};
use std::fs;
use std::num::NonZeroUsize;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::SystemTime;

use async_trait::async_trait;
use jjserver_proto::jjserver::v1::{
    resolve_commit_prefix_response, AbortChunkedFileWriteRequest, BatchWriteItem,
    BatchWriteRequest, BatchWriteResponse, FinalizeChunkedFileWriteRequest,
    InitiateChunkedFileWriteRequest, ResolveCommitPrefixRequest, TreeEntry as CacheTreeEntry,
    TreeEntryKind, WriteFileChunkRequest,
};
use jjserver_proto::commit_store::backend::{
    self as pb_backend, tree_value, Commit as ProtoCommit, ReadCommitRequest, ReadFileRequest,
    ReadSymlinkRequest, ReadTreeRequest, Signature as ProtoSignature, Timestamp as ProtoTimestamp,
    TreeEntry as ProtoTreeEntry, TreeValue as ProtoTreeValue, WriteCommitRequest, WriteFileRequest,
    WriteSymlinkRequest, WriteTreeRequest,
};
use futures::stream::{self, BoxStream};
use futures::{AsyncRead, AsyncReadExt as _, StreamExt as _};
use jj_lib::backend::{
    make_root_commit, Backend, BackendError, BackendInitError, BackendLoadError, BackendResult,
    ChangeId, Commit as JjCommit, CommitId, CopyHistory, CopyId, CopyRecord, FileId,
    MillisSinceEpoch, RelatedCopy, Signature as JjSignature, SigningFn, SymlinkId, Timestamp, Tree,
    TreeId, TreeValue,
};
use jj_lib::conflict_labels::ConflictLabels;
use jj_lib::index::Index;
use jj_lib::merge::MergeBuilder;
use jj_lib::object_id::{ObjectId as _, PrefixResolution};
use jj_lib::repo_path::{RepoPath, RepoPathBuf, RepoPathComponentBuf};
use jj_lib::settings::UserSettings;
use lru::LruCache;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tonic::{Code, Status};
use tracing::debug;

use crate::cache_client::NodeCacheClient;
use crate::config::{
    non_empty_env, request_with_expected_digest, run_on_tokio, JjServerRpcClients, JjRepoConfig,
    ObjectHashFormat, CHANGE_ID_LENGTH, JJSERVER_STORE_TYPE, ROOT_CHANGE_ID_BYTES,
};

/// Blobs strictly larger than 4 MiB use stateless chunked uploads via `StoreExt`.
pub const CHUNKED_UPLOAD_THRESHOLD_BYTES: usize = 4 * 1024 * 1024;

/// Default maximum chunk payload per `WriteFileChunk` RPC (1 MiB, matching `ChunkUploadStore`).
pub const DEFAULT_UPLOAD_CHUNK_BYTES: usize = 1024 * 1024;

/// Default maximum chunks per upload session (matching `ChunkUploadStore`).
pub const DEFAULT_MAX_UPLOAD_CHUNKS: usize = 10_000;

const COMMIT_CACHE_CAPACITY: usize = 16_384;

/// Default maximum number of historical ancestor commits traversed per cold `jj-lib` index walk
/// (`JJ_SERVER_INDEX_MAX_COMMITS`, `0` = unbounded). Bounds `DefaultIndexStore` construction on
/// multi-million-commit repositories (such as 1.51M-commit `torvalds/linux`) while leaving
/// `cc_objects` and `WriteCommit` parent OIDs 100% verbatim.
pub const DEFAULT_INDEX_MAX_COMMITS: usize = 512;

/// Environment variable overriding `max_index_commits` (`0` = unbounded).
pub const INDEX_MAX_COMMITS_ENV: &str = "JJ_SERVER_INDEX_MAX_COMMITS";

/// Environment variable specifying comma-separated hex commit IDs whose parents are immediately
/// truncated to `root_commit_id` in the local `DefaultIndex` only (leaving `cc_objects` and
/// `WriteCommit` parent OIDs 100% verbatim).
pub const SHALLOW_BOUNDARIES_ENV: &str = "JJ_SERVER_SHALLOW_BOUNDARIES";

const INDEX_WALK_CONFIG_FILE_NAME: &str = "jjserver_index.json";
static INDEX_CFG_TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct PersistedIndexWalkConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_index_commits: Option<usize>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    shallow_boundaries: Vec<String>,
}

impl PersistedIndexWalkConfig {
    fn load(store_path: &Path) -> Self {
        let path = store_path.join(INDEX_WALK_CONFIG_FILE_NAME);
        let Ok(raw) = fs::read(&path) else {
            return Self::default();
        };
        serde_json::from_slice(&raw).unwrap_or_default()
    }

    fn save_atomic(&self, store_path: &Path) -> anyhow::Result<()> {
        if self.max_index_commits.is_none() && self.shallow_boundaries.is_empty() {
            return Ok(());
        }
        fs::create_dir_all(store_path)?;
        let final_path = store_path.join(INDEX_WALK_CONFIG_FILE_NAME);
        let seq = INDEX_CFG_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let tmp_path = store_path.join(format!(
            "{INDEX_WALK_CONFIG_FILE_NAME}.tmp.{}.{seq}",
            std::process::id()
        ));
        let bytes = serde_json::to_vec_pretty(self)?;
        fs::write(&tmp_path, bytes)?;
        fs::rename(&tmp_path, &final_path)?;
        Ok(())
    }
}

/// Parses comma- or whitespace-separated full hex commit IDs matching `expected_id_len` bytes.
pub fn parse_shallow_boundaries(raw: &str, expected_id_len: usize) -> HashSet<CommitId> {
    let mut out = HashSet::new();
    for token in raw.split(|c: char| c == ',' || c.is_whitespace()) {
        let trimmed = token.trim();
        if trimmed.len() != expected_id_len * 2 {
            continue;
        }
        if let Ok(bytes) = hex::decode(trimmed) {
            if bytes.len() == expected_id_len {
                out.insert(CommitId::from_bytes(&bytes));
            }
        }
    }
    out
}

fn configured_index_max_commits_from_env() -> Option<usize> {
    non_empty_env(INDEX_MAX_COMMITS_ENV).and_then(|v| v.parse::<usize>().ok())
}

fn configured_shallow_boundaries_from_env(expected_id_len: usize) -> HashSet<CommitId> {
    non_empty_env(SHALLOW_BOUNDARIES_ENV)
        .map(|raw| parse_shallow_boundaries(&raw, expected_id_len))
        .unwrap_or_default()
}

#[derive(Default)]
struct IndexWalkState {
    known_commits: HashSet<CommitId>,
    shallow_boundary: HashSet<CommitId>,
    parent_depth: HashMap<CommitId, usize>,
    walk_visited: usize,
}

pub struct JjServerBackend {
    project_id: String,
    repo_id: String,
    format: ObjectHashFormat,
    rpc: JjServerRpcClients,
    cache: Option<NodeCacheClient>,
    commit_cache: Arc<Mutex<LruCache<Vec<u8>, Option<ProtoCommit>>>>,
    root_commit_id: CommitId,
    root_change_id: ChangeId,
    empty_tree_id: TreeId,
    max_index_commits: usize,
    walk_state: Mutex<IndexWalkState>,
}

impl Debug for JjServerBackend {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JjServerBackend")
            .field("project_id", &self.project_id)
            .field("repo_id", &self.repo_id)
            .field("format", &self.format)
            .field("has_cache", &self.cache.is_some())
            .field("max_index_commits", &self.max_index_commits)
            .finish()
    }
}

impl JjServerBackend {
    pub fn from_config(cfg: &JjRepoConfig) -> anyhow::Result<Self> {
        let max_index_commits =
            configured_index_max_commits_from_env().unwrap_or(DEFAULT_INDEX_MAX_COMMITS);
        let shallow_boundaries = configured_shallow_boundaries_from_env(cfg.object_format.id_len());
        Self::from_config_with_index_bounds(cfg, max_index_commits, shallow_boundaries)
    }

    pub fn from_config_with_index_bounds(
        cfg: &JjRepoConfig,
        max_index_commits: usize,
        shallow_boundaries: HashSet<CommitId>,
    ) -> anyhow::Result<Self> {
        cfg.validate()?;
        let rpc = JjServerRpcClients::from_config(cfg)?;
        let cache = cfg.effective_cache_socket().map(|sock| {
            NodeCacheClient::new(sock, rpc.interceptor().clone(), rpc.max_message_bytes())
        });
        let format = cfg.object_format;
        let cap = NonZeroUsize::new(COMMIT_CACHE_CAPACITY).expect("non-zero commit cache capacity");
        Ok(Self {
            project_id: cfg.project_id.clone(),
            repo_id: cfg.repo_id.clone(),
            format,
            rpc,
            cache,
            commit_cache: Arc::new(Mutex::new(LruCache::new(cap))),
            root_commit_id: CommitId::from_bytes(&format.root_commit_id_bytes()),
            root_change_id: ChangeId::from_bytes(&ROOT_CHANGE_ID_BYTES),
            empty_tree_id: TreeId::from_bytes(&format.empty_tree_id_bytes()),
            max_index_commits,
            walk_state: Mutex::new(IndexWalkState {
                shallow_boundary: shallow_boundaries,
                ..Default::default()
            }),
        })
    }

    pub fn init(
        _settings: &UserSettings,
        store_path: &Path,
        cfg: &JjRepoConfig,
    ) -> Result<Self, BackendInitError> {
        cfg.save_to_store_dir(store_path)
            .map_err(|e| BackendInitError(e.into_boxed_dyn_error()))?;
        let env_max = configured_index_max_commits_from_env();
        let env_boundaries = configured_shallow_boundaries_from_env(cfg.object_format.id_len());
        let mut sorted_boundaries: Vec<String> =
            env_boundaries.iter().map(|id| id.hex()).collect();
        sorted_boundaries.sort();
        let persisted = PersistedIndexWalkConfig {
            max_index_commits: env_max,
            shallow_boundaries: sorted_boundaries,
        };
        persisted
            .save_atomic(store_path)
            .map_err(|e| BackendInitError(e.into_boxed_dyn_error()))?;
        Self::from_config_with_index_bounds(
            cfg,
            env_max.unwrap_or(DEFAULT_INDEX_MAX_COMMITS),
            env_boundaries,
        )
        .map_err(|e| BackendInitError(e.into_boxed_dyn_error()))
    }

    pub fn load(_settings: &UserSettings, store_path: &Path) -> Result<Self, BackendLoadError> {
        let cfg = JjRepoConfig::load_for_store_dir(store_path)
            .map_err(|e| BackendLoadError(e.into_boxed_dyn_error()))?;
        let persisted = PersistedIndexWalkConfig::load(store_path);
        let id_len = cfg.object_format.id_len();
        let max_index_commits = configured_index_max_commits_from_env()
            .or(persisted.max_index_commits)
            .unwrap_or(DEFAULT_INDEX_MAX_COMMITS);
        let mut boundaries = configured_shallow_boundaries_from_env(id_len);
        for raw in &persisted.shallow_boundaries {
            boundaries.extend(parse_shallow_boundaries(raw, id_len));
        }
        Self::from_config_with_index_bounds(&cfg, max_index_commits, boundaries)
            .map_err(|e| BackendLoadError(e.into_boxed_dyn_error()))
    }

    pub fn max_index_commits(&self) -> usize {
        self.max_index_commits
    }

    fn decide_index_walk(&self, id: &CommitId) -> (bool, usize) {
        let mut st = self.walk_state.lock();
        if st.shallow_boundary.contains(id) {
            return (true, 0);
        }
        if self.max_index_commits == 0 {
            return (false, 0);
        }
        if st.known_commits.contains(id) {
            let d = st.parent_depth.get(id).copied().unwrap_or(0);
            return (false, d.saturating_add(1));
        }
        if let Some(&d) = st.parent_depth.get(id) {
            if st.walk_visited >= self.max_index_commits {
                st.shallow_boundary.insert(id.clone());
                (true, 0)
            } else {
                st.walk_visited += 1;
                st.known_commits.insert(id.clone());
                (false, d.saturating_add(1))
            }
        } else {
            // Fresh walk root (for example init --base or --extra-head branch tip).
            st.walk_visited = 1;
            st.known_commits.insert(id.clone());
            (false, 1)
        }
    }

    pub fn format(&self) -> ObjectHashFormat {
        self.format
    }

    pub fn cache_client(&self) -> Option<&NodeCacheClient> {
        self.cache.as_ref()
    }

    pub fn rpc_channel_generation(&self) -> u64 {
        self.rpc.channel_generation()
    }

    fn validate_id_len(&self, bytes: &[u8], object_type: &str, hash: String) -> BackendResult<()> {
        let expected = self.format.id_len();
        if bytes.len() != expected {
            return Err(BackendError::InvalidHashLength {
                expected,
                actual: bytes.len(),
                object_type: object_type.to_string(),
                hash,
            });
        }
        Ok(())
    }

    fn map_read_status(status: Status, object_type: &str, hash: String) -> BackendError {
        match status.code() {
            Code::NotFound => BackendError::ObjectNotFound {
                object_type: object_type.to_string(),
                hash,
                source: Box::new(status),
            },
            Code::PermissionDenied | Code::Unauthenticated => BackendError::ReadAccessDenied {
                object_type: object_type.to_string(),
                hash,
                source: Box::new(status),
            },
            _ => BackendError::ReadObject {
                object_type: object_type.to_string(),
                hash,
                source: Box::new(status),
            },
        }
    }

    async fn fetch_raw_commit(&self, id_bytes: &[u8]) -> Result<Option<ProtoCommit>, Status> {
        if let Some(cached) = self.commit_cache.lock().get(id_bytes).cloned() {
            return Ok(cached);
        }
        let rpc = self.rpc.clone();
        let repo_id = self.repo_id.clone();
        let cid = id_bytes.to_vec();
        let fetched = run_on_tokio(async move {
            rpc.retry_transient(|| {
                let mut cli = rpc.backend();
                let req = ReadCommitRequest { repo_id: repo_id.clone(), commit_id: cid.clone() };
                async move { cli.read_commit(req).await.map(|r| r.into_inner()) }
            })
            .await
        })
        .await;

        match fetched {
            Ok(resp) => {
                let commit = resp.commit.ok_or_else(|| {
                    Status::internal("BackendService.ReadCommit returned empty commit payload")
                })?;
                self.commit_cache.lock().put(id_bytes.to_vec(), Some(commit.clone()));
                Ok(Some(commit))
            }
            Err(status) if status.code() == Code::NotFound => {
                self.commit_cache.lock().put(id_bytes.to_vec(), None);
                Ok(None)
            }
            Err(status) => Err(status),
        }
    }

    /// Resolves a hex commit ID prefix via `StoreExt::ResolveCommitPrefix`.
    pub async fn resolve_commit_prefix(
        &self,
        prefix_hex: &str,
    ) -> Result<PrefixResolution<CommitId>, Status> {
        let rpc = self.rpc.clone();
        let project_id = self.project_id.clone();
        let repo_id = self.repo_id.clone();
        let prefix = prefix_hex.to_string();
        let resp = run_on_tokio(async move {
            rpc.retry_transient(|| {
                let mut cli = rpc.store_ext();
                let req = ResolveCommitPrefixRequest {
                    project_id: project_id.clone(),
                    repo_id: repo_id.clone(),
                    prefix_hex: prefix.clone(),
                };
                async move { cli.resolve_commit_prefix(req).await.map(|r| r.into_inner()) }
            })
            .await
        })
        .await?;

        match resp.resolution {
            Some(resolve_commit_prefix_response::Resolution::CommitId(bytes)) => {
                if bytes.len() != self.format.id_len() {
                    return Err(Status::internal(format!(
                        "ResolveCommitPrefix returned commit_id len {}, expected {}",
                        bytes.len(),
                        self.format.id_len()
                    )));
                }
                Ok(PrefixResolution::SingleMatch(CommitId::from_bytes(&bytes)))
            }
            Some(resolve_commit_prefix_response::Resolution::Ambiguous(true)) => {
                Ok(PrefixResolution::AmbiguousMatch)
            }
            _ => Ok(PrefixResolution::NoMatch),
        }
    }

    /// Executes a write-before-publish multi-item batch via `StoreExt::BatchWrite`.
    pub async fn batch_write(
        &self,
        items: Vec<BatchWriteItem>,
    ) -> Result<BatchWriteResponse, Status> {
        let rpc = self.rpc.clone();
        let project_id = self.project_id.clone();
        let repo_id = self.repo_id.clone();
        run_on_tokio(async move {
            let mut cli = rpc.store_ext();
            cli.batch_write(BatchWriteRequest { project_id, repo_id, items })
                .await
                .map(|r| r.into_inner())
        })
        .await
    }

    async fn upload_large_file(
        &self,
        path: &RepoPath,
        initial: Vec<u8>,
        rest: &mut (dyn AsyncRead + Send + Unpin),
    ) -> BackendResult<FileId> {
        let rpc = self.rpc.clone();
        let project_id = self.project_id.clone();
        let repo_id = self.repo_id.clone();
        let path_str = path.as_internal_file_string().to_string();

        let init_resp = run_on_tokio(async move {
            rpc.retry_transient(|| {
                let mut cli = rpc.store_ext();
                let req = InitiateChunkedFileWriteRequest {
                    project_id: project_id.clone(),
                    repo_id: repo_id.clone(),
                    path: path_str.clone(),
                };
                async move { cli.initiate_chunked_file_write(req).await.map(|r| r.into_inner()) }
            })
            .await
        })
        .await
        .map_err(|e| BackendError::WriteObject { object_type: "file", source: Box::new(e) })?;

        let upload_key = init_resp.upload_key;
        let chunk_size = if init_resp.max_chunk_bytes == 0 {
            DEFAULT_UPLOAD_CHUNK_BYTES
        } else {
            (init_resp.max_chunk_bytes as usize).clamp(1, DEFAULT_UPLOAD_CHUNK_BYTES)
        };
        let max_chunks = if init_resp.max_chunks == 0 {
            DEFAULT_MAX_UPLOAD_CHUNKS
        } else {
            init_resp.max_chunks as usize
        };

        let result = self
            .stream_and_finalize_upload(&upload_key, chunk_size, max_chunks, initial, rest)
            .await;

        if result.is_err() {
            let rpc = self.rpc.clone();
            let project_id = self.project_id.clone();
            let repo_id = self.repo_id.clone();
            let key = upload_key.clone();
            let abort_res = run_on_tokio(async move {
                let mut cli = rpc.store_ext();
                cli.abort_chunked_file_write(AbortChunkedFileWriteRequest {
                    project_id,
                    repo_id,
                    upload_key: key,
                })
                .await
            })
            .await;
            if let Err(err) = abort_res {
                debug!(upload_key = %upload_key, error = %err, "best-effort abort chunked upload failed");
            }
        }

        result
    }

    async fn send_chunk(&self, upload_key: &str, offset: u64, data: Vec<u8>) -> BackendResult<()> {
        let rpc = self.rpc.clone();
        let project_id = self.project_id.clone();
        let repo_id = self.repo_id.clone();
        let key = upload_key.to_string();
        let expected_len = data.len() as u64;
        let resp = run_on_tokio(async move {
            rpc.retry_transient(|| {
                let mut cli = rpc.store_ext();
                let req = WriteFileChunkRequest {
                    project_id: project_id.clone(),
                    repo_id: repo_id.clone(),
                    upload_key: key.clone(),
                    offset,
                    content: data.clone(),
                };
                async move { cli.write_file_chunk(req).await.map(|r| r.into_inner()) }
            })
            .await
        })
        .await
        .map_err(|e| BackendError::WriteObject { object_type: "file", source: Box::new(e) })?;

        if resp.bytes_written != expected_len {
            return Err(BackendError::WriteObject {
                object_type: "file",
                source: format!(
                    "short chunk write at offset {offset}: wrote {}, expected {expected_len}",
                    resp.bytes_written
                )
                .into(),
            });
        }
        Ok(())
    }

    async fn stream_and_finalize_upload(
        &self,
        upload_key: &str,
        chunk_size: usize,
        max_chunks: usize,
        initial: Vec<u8>,
        rest: &mut (dyn AsyncRead + Send + Unpin),
    ) -> BackendResult<FileId> {
        let mut offset: u64 = 0;
        let mut chunk_count: usize = 0;

        for slice in initial.chunks(chunk_size) {
            chunk_count += 1;
            if chunk_count > max_chunks {
                return Err(BackendError::WriteObject {
                    object_type: "file",
                    source: format!("chunked upload exceeds max_chunks ({max_chunks})").into(),
                });
            }
            self.send_chunk(upload_key, offset, slice.to_vec()).await?;
            offset = offset.checked_add(slice.len() as u64).ok_or_else(|| {
                BackendError::WriteObject {
                    object_type: "file",
                    source: "file size overflow during chunked upload".into(),
                }
            })?;
        }
        drop(initial);

        loop {
            let chunk = read_up_to(rest, chunk_size).await.map_err(|e| {
                BackendError::WriteObject { object_type: "file", source: Box::new(e) }
            })?;
            if chunk.is_empty() {
                break;
            }
            chunk_count += 1;
            if chunk_count > max_chunks {
                return Err(BackendError::WriteObject {
                    object_type: "file",
                    source: format!("chunked upload exceeds max_chunks ({max_chunks})").into(),
                });
            }
            let n = chunk.len() as u64;
            self.send_chunk(upload_key, offset, chunk).await?;
            offset = offset.checked_add(n).ok_or_else(|| BackendError::WriteObject {
                object_type: "file",
                source: "file size overflow during chunked upload".into(),
            })?;
        }

        let rpc = self.rpc.clone();
        let project_id = self.project_id.clone();
        let repo_id = self.repo_id.clone();
        let key = upload_key.to_string();
        let fin = run_on_tokio(async move {
            let mut cli = rpc.store_ext();
            cli.finalize_chunked_file_write(FinalizeChunkedFileWriteRequest {
                project_id,
                repo_id,
                upload_key: key,
                expected_file_id: None,
            })
            .await
            .map(|r| r.into_inner())
        })
        .await
        .map_err(|e| BackendError::WriteObject { object_type: "file", source: Box::new(e) })?;

        if fin.file_id.len() != self.format.id_len() {
            return Err(BackendError::WriteObject {
                object_type: "file",
                source: format!(
                    "FinalizeChunkedFileWrite returned invalid file_id len {} (expected {})",
                    fin.file_id.len(),
                    self.format.id_len()
                )
                .into(),
            });
        }
        if fin.size_bytes != offset {
            return Err(BackendError::WriteObject {
                object_type: "file",
                source: format!(
                    "FinalizeChunkedFileWrite size mismatch: finalized {}, uploaded {offset}",
                    fin.size_bytes
                )
                .into(),
            });
        }
        Ok(FileId::from_bytes(&fin.file_id))
    }
}

async fn read_up_to(
    reader: &mut (dyn AsyncRead + Send + Unpin),
    limit: usize,
) -> std::io::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(limit.min(64 * 1024));
    let mut scratch = vec![0u8; limit.min(64 * 1024)];
    while out.len() < limit {
        let want = (limit - out.len()).min(scratch.len());
        let n = reader.read(&mut scratch[..want]).await?;
        if n == 0 {
            break;
        }
        out.extend_from_slice(&scratch[..n]);
    }
    Ok(out)
}

pub fn signature_to_proto(sig: &JjSignature) -> ProtoSignature {
    ProtoSignature {
        name: sig.name.clone(),
        email: sig.email.clone(),
        timestamp: Some(ProtoTimestamp {
            millis_since_epoch: sig.timestamp.timestamp.0,
            tz_offset: sig.timestamp.tz_offset,
        }),
    }
}

pub fn signature_from_proto(proto: ProtoSignature) -> JjSignature {
    let ts = proto.timestamp.unwrap_or_default();
    JjSignature {
        name: proto.name,
        email: proto.email,
        timestamp: Timestamp {
            timestamp: MillisSinceEpoch(ts.millis_since_epoch),
            tz_offset: ts.tz_offset,
        },
    }
}

pub fn jj_commit_to_proto(commit: &JjCommit) -> ProtoCommit {
    ProtoCommit {
        commit_id: Vec::new(),
        change_id: commit.change_id.as_bytes().to_vec(),
        parent_commit_ids: commit.parents.iter().map(|id| id.as_bytes().to_vec()).collect(),
        root_tree_id: commit.root_tree.iter().map(|id| id.as_bytes().to_vec()).collect(),
        description: commit.description.clone(),
        author: Some(signature_to_proto(&commit.author)),
        committer: Some(signature_to_proto(&commit.committer)),
        predecessors: commit.predecessors.iter().map(|id| id.as_bytes().to_vec()).collect(),
        conflict_labels: commit.conflict_labels.as_slice().to_owned(),
        secure_sig: commit.secure_sig.as_ref().map(|s| s.sig.clone()),
    }
}

pub fn jj_commit_from_proto(proto_commit: ProtoCommit) -> JjCommit {
    let author = signature_from_proto(proto_commit.author.unwrap_or_default());
    let committer = signature_from_proto(proto_commit.committer.unwrap_or_default());
    let merge_builder: MergeBuilder<TreeId> =
        proto_commit.root_tree_id.into_iter().map(|b| TreeId::from_bytes(&b)).collect();
    let root_tree = merge_builder.build();
    let conflict_labels = ConflictLabels::from_vec(proto_commit.conflict_labels).into_merge();

    // Match jj-server/src/jj_engine.rs 1:1 for plain Git commits without a `change-id` header.
    let change_id = if proto_commit.change_id.len() == CHANGE_ID_LENGTH {
        ChangeId::from_bytes(&proto_commit.change_id)
    } else if proto_commit.commit_id.len() >= 20 {
        jj_lib::git_backend::synthetic_change_id_from_git_commit_id(&CommitId::from_bytes(
            &proto_commit.commit_id,
        ))
    } else {
        ChangeId::from_bytes(&ROOT_CHANGE_ID_BYTES)
    };

    JjCommit {
        parents: proto_commit.parent_commit_ids.iter().map(|b| CommitId::from_bytes(b)).collect(),
        predecessors: proto_commit.predecessors.iter().map(|b| CommitId::from_bytes(b)).collect(),
        root_tree,
        change_id,
        description: proto_commit.description,
        author,
        committer,
        conflict_labels,
        secure_sig: None,
    }
}

fn tree_entry_to_proto(entry: jj_lib::backend::TreeEntry<'_>) -> BackendResult<ProtoTreeEntry> {
    let value = match entry.value() {
        TreeValue::File { id, executable, copy_id } => ProtoTreeValue {
            value: Some(tree_value::Value::File(pb_backend::File {
                id: id.as_bytes().to_vec(),
                executable: *executable,
                copy_id: copy_id.as_bytes().to_vec(),
            })),
        },
        TreeValue::Symlink(id) => {
            ProtoTreeValue { value: Some(tree_value::Value::SymlinkId(id.as_bytes().to_vec())) }
        }
        TreeValue::Tree(id) => {
            ProtoTreeValue { value: Some(tree_value::Value::TreeId(id.as_bytes().to_vec())) }
        }
        TreeValue::GitSubmodule(_) => {
            return Err(BackendError::Unsupported("Git submodules are not supported".into()));
        }
    };
    Ok(ProtoTreeEntry { name: entry.name().as_internal_str().to_string(), value: Some(value) })
}

fn tree_entry_from_proto(
    proto_entry: ProtoTreeEntry,
    expected_id_len: usize,
) -> BackendResult<(RepoPathComponentBuf, TreeValue)> {
    let comp = RepoPathComponentBuf::new(proto_entry.name)
        .map_err(|e| BackendError::Other(Box::new(e)))?;
    let inner = proto_entry
        .value
        .and_then(|v| v.value)
        .ok_or_else(|| BackendError::Other("missing TreeValue in ReadTree response".into()))?;
    let val = match inner {
        tree_value::Value::File(f) => {
            if f.id.len() != expected_id_len {
                return Err(BackendError::InvalidHashLength {
                    expected: expected_id_len,
                    actual: f.id.len(),
                    object_type: "file".to_string(),
                    hash: hex::encode(&f.id),
                });
            }
            TreeValue::File {
                id: FileId::from_bytes(&f.id),
                executable: f.executable,
                copy_id: if f.copy_id.is_empty() {
                    CopyId::placeholder()
                } else {
                    CopyId::from_bytes(&f.copy_id)
                },
            }
        }
        tree_value::Value::SymlinkId(id) => {
            if id.len() != expected_id_len {
                return Err(BackendError::InvalidHashLength {
                    expected: expected_id_len,
                    actual: id.len(),
                    object_type: "symlink".to_string(),
                    hash: hex::encode(&id),
                });
            }
            TreeValue::Symlink(SymlinkId::from_bytes(&id))
        }
        tree_value::Value::TreeId(id) => {
            if id.len() != expected_id_len {
                return Err(BackendError::InvalidHashLength {
                    expected: expected_id_len,
                    actual: id.len(),
                    object_type: "tree".to_string(),
                    hash: hex::encode(&id),
                });
            }
            TreeValue::Tree(TreeId::from_bytes(&id))
        }
        tree_value::Value::ConflictId(_) => {
            return Err(BackendError::Other("unexpected ConflictId in Git-compatible tree".into()));
        }
    };
    Ok((comp, val))
}

fn tree_entry_from_cache(
    entry: CacheTreeEntry,
    expected_id_len: usize,
) -> BackendResult<(RepoPathComponentBuf, TreeValue)> {
    let kind = TreeEntryKind::try_from(entry.kind).unwrap_or(TreeEntryKind::Unspecified);
    let comp =
        RepoPathComponentBuf::new(entry.name).map_err(|e| BackendError::Other(Box::new(e)))?;
    let oid = hex::decode(entry.object_id.trim()).map_err(|e| {
        BackendError::Other(format!("invalid hex object_id in jj-cache ReadTree: {e}").into())
    })?;
    if oid.len() != expected_id_len {
        return Err(BackendError::InvalidHashLength {
            expected: expected_id_len,
            actual: oid.len(),
            object_type: "tree_entry".to_string(),
            hash: entry.object_id,
        });
    }
    let val = match kind {
        TreeEntryKind::File => TreeValue::File {
            id: FileId::from_bytes(&oid),
            executable: entry.executable,
            copy_id: CopyId::placeholder(),
        },
        TreeEntryKind::Executable => TreeValue::File {
            id: FileId::from_bytes(&oid),
            executable: true,
            copy_id: CopyId::placeholder(),
        },
        TreeEntryKind::Symlink => TreeValue::Symlink(SymlinkId::from_bytes(&oid)),
        TreeEntryKind::Tree => TreeValue::Tree(TreeId::from_bytes(&oid)),
        TreeEntryKind::Unspecified => {
            return Err(BackendError::Other(
                "jj-cache ReadTree returned TREE_ENTRY_KIND_UNSPECIFIED".into(),
            ));
        }
    };
    Ok((comp, val))
}

#[async_trait]
impl Backend for JjServerBackend {
    fn name(&self) -> &str {
        JJSERVER_STORE_TYPE
    }

    fn commit_id_length(&self) -> usize {
        self.format.id_len()
    }

    fn change_id_length(&self) -> usize {
        CHANGE_ID_LENGTH
    }

    fn root_commit_id(&self) -> &CommitId {
        &self.root_commit_id
    }

    fn root_change_id(&self) -> &ChangeId {
        &self.root_change_id
    }

    fn empty_tree_id(&self) -> &TreeId {
        &self.empty_tree_id
    }

    fn concurrency(&self) -> usize {
        8
    }

    async fn read_file(
        &self,
        path: &RepoPath,
        id: &FileId,
    ) -> BackendResult<Pin<Box<dyn AsyncRead + Send>>> {
        self.validate_id_len(id.as_bytes(), "file", id.hex())?;

        if let Some(cache) = self.cache.clone() {
            let project_id = self.project_id.clone();
            let id_hex = id.hex();
            let cached =
                run_on_tokio(async move { cache.try_read_blob(&project_id, &id_hex, 0, 0).await })
                    .await;
            match cached {
                Ok(Some((bytes, _total))) => {
                    return Ok(Box::pin(futures::io::Cursor::new(bytes)));
                }
                Ok(None) => {}
                Err(status) => {
                    return Err(match status.code() {
                        Code::NotFound => BackendError::ObjectNotFound {
                            object_type: "file".to_string(),
                            hash: id.hex(),
                            source: Box::new(status),
                        },
                        Code::PermissionDenied | Code::Unauthenticated => {
                            BackendError::ReadAccessDenied {
                                object_type: "file".to_string(),
                                hash: id.hex(),
                                source: Box::new(status),
                            }
                        }
                        _ => BackendError::ReadFile {
                            path: path.to_owned(),
                            id: id.clone(),
                            source: Box::new(status),
                        },
                    });
                }
            }
        }

        let rpc = self.rpc.clone();
        let repo_id = self.repo_id.clone();
        let file_id = id.as_bytes().to_vec();
        let bytes = run_on_tokio(async move {
            rpc.retry_transient(|| {
                let mut cli = rpc.backend();
                let req = ReadFileRequest { repo_id: repo_id.clone(), file_id: file_id.clone() };
                async move {
                    let mut stream = cli.read_file(req).await?.into_inner();
                    let mut out = Vec::new();
                    while let Some(chunk_res) = stream.next().await {
                        let msg = chunk_res?;
                        out.extend_from_slice(&msg.chunk);
                    }
                    Ok(out)
                }
            })
            .await
        })
        .await
        .map_err(|status| match status.code() {
            Code::NotFound => BackendError::ObjectNotFound {
                object_type: "file".to_string(),
                hash: id.hex(),
                source: Box::new(status),
            },
            Code::PermissionDenied | Code::Unauthenticated => BackendError::ReadAccessDenied {
                object_type: "file".to_string(),
                hash: id.hex(),
                source: Box::new(status),
            },
            _ => BackendError::ReadFile {
                path: path.to_owned(),
                id: id.clone(),
                source: Box::new(status),
            },
        })?;

        Ok(Box::pin(futures::io::Cursor::new(bytes)))
    }

    async fn write_file(
        &self,
        path: &RepoPath,
        contents: &mut (dyn AsyncRead + Send + Unpin),
    ) -> BackendResult<FileId> {
        let initial = read_up_to(contents, CHUNKED_UPLOAD_THRESHOLD_BYTES + 1)
            .await
            .map_err(|e| BackendError::WriteObject { object_type: "file", source: Box::new(e) })?;

        if initial.len() > CHUNKED_UPLOAD_THRESHOLD_BYTES {
            return self.upload_large_file(path, initial, contents).await;
        }

        let expected = self.format.git_blob_hash(&initial);
        let expected_len = self.format.id_len();
        let rpc = self.rpc.clone();
        let repo_id = self.repo_id.clone();
        let expected_clone = expected.clone();
        let resp = run_on_tokio(async move {
            rpc.retry_transient(|| {
                let mut cli = rpc.backend();
                let req_body =
                    WriteFileRequest { repo_id: repo_id.clone(), content: initial.clone() };
                let exp = expected_clone.clone();
                async move {
                    let req = request_with_expected_digest(req_body, &exp)?;
                    cli.write_file(req).await.map(|r| r.into_inner())
                }
            })
            .await
        })
        .await
        .map_err(|e| BackendError::WriteObject { object_type: "file", source: Box::new(e) })?;

        if resp.file_id.len() != expected_len || resp.file_id != expected {
            return Err(BackendError::WriteObject {
                object_type: "file",
                source: format!(
                    "server returned file_id {} differing from client Git digest {}",
                    hex::encode(&resp.file_id),
                    hex::encode(&expected)
                )
                .into(),
            });
        }
        Ok(FileId::from_bytes(&resp.file_id))
    }

    async fn read_symlink(&self, _path: &RepoPath, id: &SymlinkId) -> BackendResult<String> {
        self.validate_id_len(id.as_bytes(), "symlink", id.hex())?;
        let rpc = self.rpc.clone();
        let repo_id = self.repo_id.clone();
        let symlink_id = id.as_bytes().to_vec();
        let resp = run_on_tokio(async move {
            rpc.retry_transient(|| {
                let mut cli = rpc.backend();
                let req =
                    ReadSymlinkRequest { repo_id: repo_id.clone(), symlink_id: symlink_id.clone() };
                async move { cli.read_symlink(req).await.map(|r| r.into_inner()) }
            })
            .await
        })
        .await
        .map_err(|s| Self::map_read_status(s, "symlink", id.hex()))?;
        Ok(resp.target)
    }

    async fn write_symlink(&self, _path: &RepoPath, target: &str) -> BackendResult<SymlinkId> {
        let expected = self.format.git_symlink_hash(target);
        let expected_len = self.format.id_len();
        let rpc = self.rpc.clone();
        let repo_id = self.repo_id.clone();
        let target_owned = target.to_string();
        let expected_clone = expected.clone();
        let resp = run_on_tokio(async move {
            rpc.retry_transient(|| {
                let mut cli = rpc.backend();
                let req_body =
                    WriteSymlinkRequest { repo_id: repo_id.clone(), target: target_owned.clone() };
                let exp = expected_clone.clone();
                async move {
                    let req = request_with_expected_digest(req_body, &exp)?;
                    cli.write_symlink(req).await.map(|r| r.into_inner())
                }
            })
            .await
        })
        .await
        .map_err(|e| BackendError::WriteObject { object_type: "symlink", source: Box::new(e) })?;

        if resp.symlink_id.len() != expected_len || resp.symlink_id != expected {
            return Err(BackendError::WriteObject {
                object_type: "symlink",
                source: format!(
                    "server returned symlink_id {} differing from client Git digest {}",
                    hex::encode(&resp.symlink_id),
                    hex::encode(&expected)
                )
                .into(),
            });
        }
        Ok(SymlinkId::from_bytes(&resp.symlink_id))
    }

    async fn read_copy(&self, _id: &CopyId) -> BackendResult<CopyHistory> {
        Err(BackendError::Unsupported("copies are not supported by jjserver backend".into()))
    }

    async fn write_copy(&self, _contents: &CopyHistory) -> BackendResult<CopyId> {
        Err(BackendError::Unsupported("copies are not supported by jjserver backend".into()))
    }

    async fn get_related_copies(&self, _copy_id: &CopyId) -> BackendResult<Vec<RelatedCopy>> {
        Err(BackendError::Unsupported("copies are not supported by jjserver backend".into()))
    }

    async fn read_tree(&self, path: &RepoPath, id: &TreeId) -> BackendResult<Tree> {
        self.validate_id_len(id.as_bytes(), "tree", id.hex())?;
        if *id == self.empty_tree_id {
            return Ok(Tree::from_sorted_entries(Vec::new()));
        }

        let expected_len = self.format.id_len();
        if let Some(cache) = self.cache.clone() {
            let project_id = self.project_id.clone();
            let tree_hex = id.hex();
            let cached =
                run_on_tokio(async move { cache.try_read_tree(&project_id, &tree_hex).await })
                    .await;
            match cached {
                Ok(Some(resp)) => {
                    let mut jj_entries = Vec::with_capacity(resp.entries.len());
                    for entry in resp.entries {
                        jj_entries.push(tree_entry_from_cache(entry, expected_len)?);
                    }
                    jj_entries.sort_by(|(a, _), (b, _)| a.cmp(b));
                    return Ok(Tree::from_sorted_entries(jj_entries));
                }
                Ok(None) => {}
                Err(status) => {
                    return Err(Self::map_read_status(status, "tree", id.hex()));
                }
            }
        }

        let rpc = self.rpc.clone();
        let repo_id = self.repo_id.clone();
        let tree_id = id.as_bytes().to_vec();
        let path_str = path.as_internal_file_string().to_string();
        let resp = run_on_tokio(async move {
            rpc.retry_transient(|| {
                let mut cli = rpc.backend();
                let req = ReadTreeRequest {
                    repo_id: repo_id.clone(),
                    tree_id: tree_id.clone(),
                    path: path_str.clone(),
                };
                async move { cli.read_tree(req).await.map(|r| r.into_inner()) }
            })
            .await
        })
        .await
        .map_err(|s| Self::map_read_status(s, "tree", id.hex()))?;

        let mut jj_entries = Vec::with_capacity(resp.entries.len());
        for entry in resp.entries {
            jj_entries.push(tree_entry_from_proto(entry, expected_len)?);
        }
        jj_entries.sort_by(|(a, _), (b, _)| a.cmp(b));
        Ok(Tree::from_sorted_entries(jj_entries))
    }

    async fn write_tree(&self, path: &RepoPath, tree: &Tree) -> BackendResult<TreeId> {
        if tree.entries().next().is_none() {
            return Ok(self.empty_tree_id.clone());
        }
        let entries: BackendResult<Vec<_>> = tree.entries().map(tree_entry_to_proto).collect();
        let entries = entries?;
        let expected_len = self.format.id_len();
        let rpc = self.rpc.clone();
        let repo_id = self.repo_id.clone();
        let path_str = path.as_internal_file_string().to_string();
        let resp = run_on_tokio(async move {
            rpc.retry_transient(|| {
                let mut cli = rpc.backend();
                let req = WriteTreeRequest {
                    repo_id: repo_id.clone(),
                    path: path_str.clone(),
                    entries: entries.clone(),
                };
                async move { cli.write_tree(req).await.map(|r| r.into_inner()) }
            })
            .await
        })
        .await
        .map_err(|e| BackendError::WriteObject { object_type: "tree", source: Box::new(e) })?;

        if resp.tree_id.len() != expected_len {
            return Err(BackendError::WriteObject {
                object_type: "tree",
                source: format!(
                    "server returned tree_id len {}, expected {expected_len}",
                    resp.tree_id.len()
                )
                .into(),
            });
        }
        Ok(TreeId::from_bytes(&resp.tree_id))
    }

    async fn read_commit(&self, id: &CommitId) -> BackendResult<JjCommit> {
        self.validate_id_len(id.as_bytes(), "commit", id.hex())?;
        if *id == self.root_commit_id {
            return Ok(make_root_commit(self.root_change_id.clone(), self.empty_tree_id.clone()));
        }
        let mut proto_commit = self
            .fetch_raw_commit(id.as_bytes())
            .await
            .map_err(|s| Self::map_read_status(s, "commit", id.hex()))?
            .ok_or_else(|| BackendError::ObjectNotFound {
                object_type: "commit".to_string(),
                hash: id.hex(),
                source: "commit not found on jj-server".into(),
            })?;
        if proto_commit.commit_id.is_empty() {
            proto_commit.commit_id = id.as_bytes().to_vec();
        }

        // Preserve exact shallow-boundary and bounded cold-index walk semantics from
        // `jj-server/src/jj_engine.rs` while caching prefetched parent commits in `commit_cache`
        // so DAG walks do zero extra RPCs and never mutate `cc_objects` or `WriteCommit` parents.
        let (truncate_to_root, next_depth) = self.decide_index_walk(id);
        let mut resolved_parents: Vec<CommitId> =
            Vec::with_capacity(proto_commit.parent_commit_ids.len().max(1));
        if truncate_to_root {
            resolved_parents.push(self.root_commit_id.clone());
        } else {
            for parent_bytes in &proto_commit.parent_commit_ids {
                let mapped = if parent_bytes.as_slice() == self.root_commit_id.as_bytes() {
                    self.root_commit_id.clone()
                } else if self
                    .fetch_raw_commit(parent_bytes)
                    .await
                    .map_err(|s| Self::map_read_status(s, "commit", hex::encode(parent_bytes)))?
                    .is_some()
                {
                    CommitId::from_bytes(parent_bytes)
                } else {
                    self.root_commit_id.clone()
                };
                if !resolved_parents.contains(&mapped) {
                    resolved_parents.push(mapped);
                }
            }
            if resolved_parents.is_empty() {
                resolved_parents.push(self.root_commit_id.clone());
            }
            if self.max_index_commits > 0 {
                let mut st = self.walk_state.lock();
                for parent in &resolved_parents {
                    if *parent != self.root_commit_id
                        && !st.known_commits.contains(parent)
                        && !st.shallow_boundary.contains(parent)
                    {
                        st.parent_depth
                            .entry(parent.clone())
                            .and_modify(|cur| *cur = (*cur).min(next_depth))
                            .or_insert(next_depth);
                    }
                }
            }
        }

        let mut jj_commit = jj_commit_from_proto(proto_commit);
        jj_commit.parents = resolved_parents;
        Ok(jj_commit)
    }

    async fn write_commit(
        &self,
        mut commit: JjCommit,
        _sign_with: Option<&mut SigningFn>,
    ) -> BackendResult<(CommitId, JjCommit)> {
        // Align timestamps to whole seconds to match Git commit wire representation 1:1
        // (matching `jj-server/src/jj_engine.rs`).
        commit.author.timestamp.timestamp.0 =
            commit.author.timestamp.timestamp.0.div_euclid(1000) * 1000;
        commit.committer.timestamp.timestamp.0 =
            commit.committer.timestamp.timestamp.0.div_euclid(1000) * 1000;

        let proto_commit = jj_commit_to_proto(&commit);
        let expected_len = self.format.id_len();
        let rpc = self.rpc.clone();
        let repo_id = self.repo_id.clone();
        let resp = run_on_tokio(async move {
            rpc.retry_transient(|| {
                let mut cli = rpc.backend();
                let req = WriteCommitRequest {
                    repo_id: repo_id.clone(),
                    commit: Some(proto_commit.clone()),
                };
                async move { cli.write_commit(req).await.map(|r| r.into_inner()) }
            })
            .await
        })
        .await
        .map_err(|e| BackendError::WriteObject { object_type: "commit", source: Box::new(e) })?;

        if resp.commit_id.len() != expected_len {
            return Err(BackendError::WriteObject {
                object_type: "commit",
                source: format!(
                    "server returned commit_id len {}, expected {expected_len}",
                    resp.commit_id.len()
                )
                .into(),
            });
        }
        let written_id = CommitId::from_bytes(&resp.commit_id);
        {
            let mut st = self.walk_state.lock();
            st.shallow_boundary.remove(&written_id);
            st.known_commits.insert(written_id.clone());
        }
        Ok((written_id, commit))
    }

    fn get_copy_records(
        &self,
        _paths: Option<&[RepoPathBuf]>,
        _root: &CommitId,
        _head: &CommitId,
    ) -> BackendResult<BoxStream<'_, BackendResult<CopyRecord>>> {
        Ok(stream::empty().boxed())
    }

    fn gc(&self, _index: &dyn Index, _keep_newer: SystemTime) -> BackendResult<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commit_proto_roundtrip_derives_synthetic_change_id_for_plain_git_commits() {
        let git_oid = hex::decode("0123456789abcdef0123456789abcdef01234567").unwrap();
        let proto = ProtoCommit {
            commit_id: git_oid.clone(),
            change_id: Vec::new(),
            parent_commit_ids: vec![ObjectHashFormat::Sha1.root_commit_id_bytes()],
            root_tree_id: vec![ObjectHashFormat::Sha1.empty_tree_id_bytes()],
            description: "plain git commit\n".into(),
            ..Default::default()
        };
        let converted = jj_commit_from_proto(proto);
        assert_eq!(converted.change_id.as_bytes().len(), CHANGE_ID_LENGTH);
        assert_eq!(
            converted.change_id,
            jj_lib::git_backend::synthetic_change_id_from_git_commit_id(&CommitId::from_bytes(
                &git_oid
            ))
        );
    }

    #[test]
    fn cache_tree_entry_conversion_validates_kind_and_length() {
        let oid = "a".repeat(40);
        let (comp, val) = tree_entry_from_cache(
            CacheTreeEntry {
                name: "run.sh".into(),
                kind: TreeEntryKind::Executable as i32,
                object_id: oid.clone(),
                size_bytes: 12,
                executable: true,
                symlink_target: String::new(),
            },
            20,
        )
        .unwrap();
        assert_eq!(comp.as_internal_str(), "run.sh");
        assert!(matches!(val, TreeValue::File { executable: true, .. }));

        let bad = tree_entry_from_cache(
            CacheTreeEntry {
                name: "bad".into(),
                kind: TreeEntryKind::File as i32,
                object_id: "abcd".into(),
                size_bytes: 0,
                executable: false,
                symlink_target: String::new(),
            },
            20,
        );
        assert!(matches!(
            bad,
            Err(BackendError::InvalidHashLength { expected: 20, actual: 2, .. })
        ));
    }

    #[test]
    fn parse_shallow_boundaries_handles_csv_whitespace_and_rejects_wrong_lengths() {
        let a = "a".repeat(40);
        let b = "B".repeat(40);
        let short = "deadbeef";
        let not_hex = "z".repeat(40);
        let parsed = parse_shallow_boundaries(&format!(" {a}, {b} \n {short},{not_hex}, "), 20);
        assert_eq!(parsed.len(), 2);
        assert!(parsed.contains(&CommitId::from_bytes(&hex::decode(&a).unwrap())));
        assert!(parsed.contains(&CommitId::from_bytes(&hex::decode(&b).unwrap())));
    }

    #[test]
    fn persisted_index_walk_config_roundtrips_and_skips_empty_write() {
        let base = std::env::var("TMPDIR").ok().filter(|p| !p.is_empty()).unwrap_or_else(|| {
            std::env::var("HOME")
                .map(|h| format!("{h}/tmp/jj_server_work/cl9_jjwc"))
                .unwrap_or_else(|_| "/tmp".to_string())
        });
        fs::create_dir_all(&base).unwrap();
        let tmp = tempfile::Builder::new().prefix("idx-cfg-").tempdir_in(base).unwrap();

        let empty = PersistedIndexWalkConfig::default();
        empty.save_atomic(tmp.path()).unwrap();
        assert!(!tmp.path().join(INDEX_WALK_CONFIG_FILE_NAME).exists());

        let cfg = PersistedIndexWalkConfig {
            max_index_commits: Some(128),
            shallow_boundaries: vec!["a".repeat(40), "b".repeat(40)],
        };
        cfg.save_atomic(tmp.path()).unwrap();
        let loaded = PersistedIndexWalkConfig::load(tmp.path());
        assert_eq!(loaded.max_index_commits, Some(128));
        assert_eq!(loaded.shallow_boundaries, vec!["a".repeat(40), "b".repeat(40)]);
    }
}
