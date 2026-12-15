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
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use jjserver_proto::commit_store::backend::{
    self, tree_value, Commit, Signature, Timestamp, TreeEntry, TreeValue,
};
use parking_lot::Mutex;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tokio_stream::StreamExt as _;
use tonic::transport::Server;

use super::*;
use crate::hash_utils::{
    compute_content_sha256, compute_git_blob_hash_with_format, compute_git_symlink_hash,
    root_commit_id_bytes, serialize_and_hash_git_commit, serialize_and_hash_git_tree,
    ROOT_CHANGE_ID_BYTES,
};
use crate::reapi_proto::build::bazel::remote::execution::v2::content_addressable_storage_server::{
    ContentAddressableStorage, ContentAddressableStorageServer,
};
use crate::reapi_proto::build::bazel::remote::execution::v2::{
    batch_read_blobs_response, batch_update_blobs_response, BatchReadBlobsRequest,
    BatchReadBlobsResponse, BatchUpdateBlobsResponse, FindMissingBlobsResponse,
};
use crate::reapi_proto::google::bytestream::byte_stream_server::{ByteStream, ByteStreamServer};
use crate::reapi_proto::google::bytestream::{
    QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, ReadResponse, WriteResponse,
};
use crate::reapi_proto::google::rpc::Status as RpcStatus;
use crate::store::MemoryStore;
use crate::traits::CommitExtras;

fn scratch_parent_dir() -> PathBuf {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let candidate = std::env::temp_dir();
    let dir = if candidate.is_absolute() && !candidate.starts_with(&manifest_dir) {
        candidate
    } else {
        PathBuf::from("/tmp")
    };
    let _ = std::fs::create_dir_all(&dir);
    dir
}

fn new_scratch_tempdir(prefix: &str) -> TempDir {
    let parent = scratch_parent_dir();
    tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in(parent)
        .expect("create scratch tempdir")
}

fn bazel_build_storage_bin_path() -> PathBuf {
    if let Ok(explicit) = std::env::var("BAZEL_BUILD_STORAGE_BIN") {
        let trimmed = explicit.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed);
        }
    }
    if let Ok(work_root) = std::env::var("WORK_ROOT") {
        let candidate = PathBuf::from(work_root).join("m2/bin/bazel-build-storage");
        if candidate.exists() {
            return candidate;
        }
    }
    if let Ok(home) = std::env::var("HOME") {
        let candidate = PathBuf::from(home).join("tmp/jj_server_work/m2/bin/bazel-build-storage");
        if candidate.exists() {
            return candidate;
        }
    }
    if let Some(path_os) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_os) {
            let candidate = dir.join("bazel-build-storage");
            if candidate.exists() {
                return candidate;
            }
        }
    }
    PathBuf::from("bazel-build-storage")
}

fn bazel_build_local_cas_config_path() -> PathBuf {
    if let Ok(explicit) = std::env::var("BAZEL_BUILD_LOCAL_CAS_CONFIG") {
        let trimmed = explicit.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed);
        }
    }
    if let Ok(work_root) = std::env::var("WORK_ROOT") {
        let candidate =
            PathBuf::from(work_root).join("m2/bazel-build-deployments/local-cas/storage.jsonnet");
        if candidate.exists() {
            return candidate;
        }
    }
    if let Ok(home) = std::env::var("HOME") {
        let candidate = PathBuf::from(home)
            .join("tmp/jj_server_work/m2/bazel-build-deployments/local-cas/storage.jsonnet");
        if candidate.exists() {
            return candidate;
        }
    }
    PathBuf::from("/tmp/jj-server-work/m2/bazel-build-deployments/local-cas/storage.jsonnet")
}

/// Real local `bazel-build-storage` subprocess harness backed by `$TMPDIR` block files on an ephemeral port.
struct LocalBazelBuildHarness {
    _tempdir: TempDir,
    addr: SocketAddr,
    child: Child,
}

impl LocalBazelBuildHarness {
    async fn spawn() -> Self {
        let bin = bazel_build_storage_bin_path();
        assert!(
            bin.exists(),
            "bazel-build-storage binary must exist at {}",
            bin.display()
        );
        let cfg = bazel_build_local_cas_config_path();
        assert!(
            cfg.exists(),
            "local bazel-build config must exist at {}",
            cfg.display()
        );

        // Retry ephemeral port selection in the unlikely event of a bind race.
        for _ in 0..5 {
            let tempdir = new_scratch_tempdir("bazel-build-local-cas-");
            std::fs::create_dir_all(tempdir.path().join("storage-cs/persistent_state"))
                .expect("mkdir storage-cs");
            std::fs::create_dir_all(tempdir.path().join("storage-cms/persistent_state"))
                .expect("mkdir storage-cms");

            let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
            let addr = probe.local_addr().expect("ephemeral local_addr");
            drop(probe);

            let log_file = std::fs::File::create(tempdir.path().join("bazel-build-storage.log"))
                .expect("create log");
            let log_err = log_file.try_clone().expect("clone log");

            let mut child = Command::new(&bin)
                .arg(&cfg)
                .env("BAZEL_BUILD_LISTEN_ADDR", addr.to_string())
                .env("BAZEL_BUILD_DATA_DIR", tempdir.path())
                .stdout(Stdio::from(log_file))
                .stderr(Stdio::from(log_err))
                .spawn()
                .expect("spawn bazel-build-storage");

            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                if let Ok(Some(_status)) = child.try_wait() {
                    break;
                }
                if tokio::net::TcpStream::connect(addr).await.is_ok() {
                    return Self {
                        _tempdir: tempdir,
                        addr,
                        child,
                    };
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let _ = child.kill();
            let _ = child.wait();
        }
        panic!(
            "failed to start local bazel-build-storage subprocess on an ephemeral localhost port"
        );
    }

    fn grpc_endpoint(&self) -> String {
        format!("grpc://{}", self.addr)
    }

    fn http_endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }
}

impl Drop for LocalBazelBuildHarness {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

async fn store_blob_helper(
    store: &dyn ObjectStore,
    project_id: &str,
    format: ProjectFormat,
    content: &[u8],
) -> (Vec<u8>, [u8; 32]) {
    let oid = compute_git_blob_hash_with_format(format, content);
    let sha256 = compute_content_sha256(content);
    store
        .put_blob(project_id, &oid, content, sha256)
        .await
        .expect("put_blob");
    (oid, sha256)
}

async fn build_sample_multi_file_commit(
    store: &dyn ObjectStore,
    project_id: &str,
    small_a: &[u8],
    small_b: &[u8],
    small_c: &[u8],
    large_bin: &[u8],
) -> (String, Vec<([u8; 32], Vec<u8>)>) {
    let format = ProjectFormat::Sha1;
    store
        .register_project(project_id, format)
        .await
        .expect("register_project");

    let (oid_a, sha_a) = store_blob_helper(store, project_id, format, small_a).await;
    let (oid_b, sha_b) = store_blob_helper(store, project_id, format, small_b).await;
    let (oid_c, sha_c) = store_blob_helper(store, project_id, format, small_c).await;
    // Duplicate content at another path to test deduplication.
    let (oid_dup, _) = store_blob_helper(store, project_id, format, small_a).await;
    // 0-byte empty blob (must be skipped by both enqueue_blob and mirror_tree).
    let (oid_empty, _) = store_blob_helper(store, project_id, format, b"").await;
    // >= 2.5 MiB large blob exercising ByteStream.Write.
    let (oid_large, sha_large) = store_blob_helper(store, project_id, format, large_bin).await;

    // Symlink entry (must be ignored by CAS blob walk).
    let symlink_target = "src/main.py";
    let symlink_oid = compute_git_symlink_hash(format, symlink_target);
    store
        .put_symlink(project_id, &symlink_oid, symlink_target)
        .await
        .expect("put_symlink");

    // Subtree `src/`
    let src_entries = vec![
        TreeEntry {
            name: "main.py".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(backend::File {
                    id: oid_a,
                    executable: true,
                    copy_id: Vec::new(),
                })),
            }),
        },
        TreeEntry {
            name: "util.py".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(backend::File {
                    id: oid_b,
                    executable: false,
                    copy_id: Vec::new(),
                })),
            }),
        },
        TreeEntry {
            name: "copy_main.py".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(backend::File {
                    id: oid_dup,
                    executable: false,
                    copy_id: Vec::new(),
                })),
            }),
        },
    ];
    let (src_bytes, src_tree_id) =
        serialize_and_hash_git_tree(format, &src_entries).expect("hash src tree");
    store
        .put_tree(project_id, &src_tree_id, &src_bytes, &src_entries)
        .await
        .expect("put src tree");

    // Subtree `assets/` holding the >= 2.5 MiB blob and an empty `.keep` file.
    let assets_entries = vec![
        TreeEntry {
            name: ".keep".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(backend::File {
                    id: oid_empty,
                    executable: false,
                    copy_id: Vec::new(),
                })),
            }),
        },
        TreeEntry {
            name: "weights.bin".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(backend::File {
                    id: oid_large,
                    executable: false,
                    copy_id: Vec::new(),
                })),
            }),
        },
    ];
    let (assets_bytes, assets_tree_id) =
        serialize_and_hash_git_tree(format, &assets_entries).expect("hash assets tree");
    store
        .put_tree(project_id, &assets_tree_id, &assets_bytes, &assets_entries)
        .await
        .expect("put assets tree");

    // Root tree
    let root_entries = vec![
        TreeEntry {
            name: "README.md".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(backend::File {
                    id: oid_c,
                    executable: false,
                    copy_id: Vec::new(),
                })),
            }),
        },
        TreeEntry {
            name: "assets".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::TreeId(assets_tree_id)),
            }),
        },
        TreeEntry {
            name: "entrypoint".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::SymlinkId(symlink_oid)),
            }),
        },
        TreeEntry {
            name: "src".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::TreeId(src_tree_id)),
            }),
        },
    ];
    let (root_bytes, root_tree_id) =
        serialize_and_hash_git_tree(format, &root_entries).expect("hash root tree");
    store
        .put_tree(project_id, &root_tree_id, &root_bytes, &root_entries)
        .await
        .expect("put root tree");

    let sig = Signature {
        name: "Test Agent".to_string(),
        email: "agent@jjserver.local".to_string(),
        timestamp: Some(Timestamp {
            millis_since_epoch: 1_764_135_000_000,
            tz_offset: 0,
        }),
    };
    let mut commit_proto = Commit {
        parent_commit_ids: vec![root_commit_id_bytes(format)],
        root_tree_id: vec![root_tree_id],
        change_id: ROOT_CHANGE_ID_BYTES.to_vec(),
        description: "Add shop module and model weights\n".to_string(),
        author: Some(sig.clone()),
        committer: Some(sig),
        secure_sig: None,
        conflict_labels: Vec::new(),
        ..Commit::default()
    };
    let (commit_git_bytes, commit_id) =
        serialize_and_hash_git_commit(format, &commit_proto).expect("hash commit");
    commit_proto.commit_id = commit_id.clone();
    let extras = CommitExtras {
        project_id: project_id.to_string(),
        commit_id: commit_id.clone(),
        change_id: commit_proto.change_id.clone(),
        commit_proto,
        author_repo_id: "demo-repo".to_string(),
        actor_sub: Some("actor/jj-server/agent-1".to_string()),
        actor_uid: Some("uid-1".to_string()),
        created_at_unix_ms: 1_764_135_000_000,
    };
    store
        .put_commit(project_id, &commit_id, &commit_git_bytes, &extras)
        .await
        .expect("put_commit");

    let expected_distinct = vec![
        (sha_a, small_a.to_vec()),
        (sha_b, small_b.to_vec()),
        (sha_c, small_c.to_vec()),
        (sha_large, large_bin.to_vec()),
    ];
    (hex::encode(commit_id), expected_distinct)
}

async fn read_blob_via_bytestream(
    endpoint: &str,
    instance_name: &str,
    sha256: [u8; 32],
    size_bytes: usize,
) -> Vec<u8> {
    let mut client = ByteStreamClient::connect(endpoint.to_string())
        .await
        .expect("connect ByteStreamClient")
        .max_decoding_message_size(CLIENT_MAX_MESSAGE_BYTES);
    let resource_name = format!("{instance_name}/blobs/{}/{size_bytes}", hex::encode(sha256));
    let mut stream = client
        .read(ReadRequest {
            resource_name,
            read_offset: 0,
            read_limit: 0,
        })
        .await
        .expect("ByteStream.Read")
        .into_inner();
    let mut out = Vec::with_capacity(size_bytes);
    while let Some(chunk) = stream.next().await {
        out.extend_from_slice(&chunk.expect("stream chunk").data);
    }
    out
}

#[tokio::test]
async fn bazel_build_storage_live_enqueue_and_mirror_tree_roundtrip() {
    let cas_live = LocalBazelBuildHarness::spawn().await;
    let tempdir = new_scratch_tempdir("wp25-live-");
    let missing_token_path = tempdir.path().join("nonexistent-sa-token");

    let cfg = ServerConfig {
        bazel_cas_endpoint: Some(cas_live.grpc_endpoint()),
        bazel_cas_instance_name: "jj-server".to_string(),
        bazel_cas_token_path: missing_token_path.clone(),
        bazel_cas_uploaders: 16,
        bazel_cas_queue_bytes: 64 * 1024 * 1024,
        ..ServerConfig::default()
    };
    let metrics = MetricsRegistry::new();
    let cas_mirror = build_cas_mirror(&cfg, metrics.clone()).expect("build_cas_mirror");
    let store = MemoryStore::new(ProjectFormat::Sha1, cas_mirror.clone(), metrics.clone());

    let small_a = b"#!/usr/bin/env python3\nprint('jj-server cas mirror a')\n".repeat(25);
    let small_b: Vec<u8> = (0..48_000).map(|i| ((i * 31 + 7) & 0xff) as u8).collect();
    let small_c = b"# JJ Server Demo Workload\nBuilt on bazel-build CAS.\n".to_vec();
    // 2.65 MiB (> 2.5 MiB) blob exercising multi-chunk 512 KiB ByteStream.Write!
    let large_len: usize = 2 * 1024 * 1024 + 665_600;
    let large_bin: Vec<u8> = (0usize..large_len)
        .map(|i| ((i.wrapping_mul(131).wrapping_add(17)) & 0xff) as u8)
        .collect();

    let (commit_hex, expected_blobs) = build_sample_multi_file_commit(
        store.as_ref(),
        "demo-workload",
        &small_a,
        &small_b,
        &small_c,
        &large_bin,
    )
    .await;

    let all_digests: Vec<Digest> = expected_blobs
        .iter()
        .map(|(sha, data)| Digest {
            hash: hex::encode(sha),
            size_bytes: data.len() as i64,
        })
        .collect();

    // 1. Wait for background non-blocking `enqueue_blob` workers to mirror all 4 distinct blobs
    //    (3 via BatchUpdateBlobs + 1 >= 2.5 MiB via ByteStream.Write) into real `bazel-build-storage`.
    let mut cas_client = ContentAddressableStorageClient::connect(cas_live.http_endpoint())
        .await
        .expect("connect CAS client")
        .max_decoding_message_size(CLIENT_MAX_MESSAGE_BYTES);

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let missing = cas_client
            .find_missing_blobs(FindMissingBlobsRequest {
                instance_name: "jj-server".to_string(),
                blob_digests: all_digests.clone(),
                digest_function: digest_function::Value::Sha256 as i32,
            })
            .await
            .expect("FindMissingBlobs")
            .into_inner()
            .missing_blob_digests;
        if missing.is_empty() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for async CAS mirror; still missing {} blobs",
            missing.len()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(metrics.cas_mirror_dropped_total(), 0);

    // Verify small blobs round-trip via BatchReadBlobs on real `bazel-build-storage`.
    let small_digests: Vec<Digest> = all_digests[..3].to_vec();
    let batch_read = cas_client
        .batch_read_blobs(BatchReadBlobsRequest {
            instance_name: "jj-server".to_string(),
            digests: small_digests,
            acceptable_compressors: vec![compressor::Value::Identity as i32],
            digest_function: digest_function::Value::Sha256 as i32,
        })
        .await
        .expect("BatchReadBlobs")
        .into_inner();
    assert_eq!(batch_read.responses.len(), 3);
    for resp in batch_read.responses {
        assert_eq!(resp.status.as_ref().map_or(0, |s| s.code), 0);
        let hash = resp.digest.expect("digest").hash;
        let (_, expected_bytes) = expected_blobs
            .iter()
            .find(|(sha, _)| hex::encode(sha) == hash)
            .expect("matching expected small blob");
        assert_eq!(&resp.data, expected_bytes);
    }

    // Verify >= 2.5 MiB blob round-trips byte-for-byte via ByteStream.Read on real `bazel-build-storage`.
    let (large_sha, ref expected_large) = expected_blobs[3];
    let roundtrip_large =
        read_blob_via_bytestream(&cas_live.http_endpoint(), "jj-server", large_sha, large_len)
            .await;
    assert_eq!(roundtrip_large, *expected_large);

    // Calling `mirror_tree` against the already-mirrored `bazel-build-storage` must upload 0 blobs.
    let warm_stats = cas_mirror
        .mirror_tree("demo-workload", &commit_hex, store.as_ref())
        .await
        .expect("mirror_tree warm");
    assert_eq!(warm_stats.total_blobs, 4);
    assert_eq!(warm_stats.uploaded_blobs, 0);
    assert_eq!(warm_stats.uploaded_bytes, 0);
    assert!(!warm_stats.tree_id.is_empty());

    // 2. Spawn a fresh cold `bazel-build-storage` subprocess, pre-seed 1 small blob so `FindMissingBlobs`
    //    reports a partial missing subset (2 small blobs + 1 >= 2.5 MiB blob), and verify
    //    `mirror_tree` uploads ONLY the missing blobs and leaves 0 missing blobs.
    let cas_cold = LocalBazelBuildHarness::spawn().await;
    let mut cold_cas_client = ContentAddressableStorageClient::connect(cas_cold.http_endpoint())
        .await
        .expect("connect cold CAS client")
        .max_decoding_message_size(CLIENT_MAX_MESSAGE_BYTES);

    let (preseed_sha, ref preseed_bytes) = expected_blobs[0];
    cold_cas_client
        .batch_update_blobs(BatchUpdateBlobsRequest {
            instance_name: "jj-server".to_string(),
            requests: vec![batch_update_blobs_request::Request {
                digest: Some(Digest {
                    hash: hex::encode(preseed_sha),
                    size_bytes: preseed_bytes.len() as i64,
                }),
                data: preseed_bytes.clone(),
                compressor: compressor::Value::Identity as i32,
            }],
            digest_function: digest_function::Value::Sha256 as i32,
        })
        .await
        .expect("preseed 1 small blob");

    let cold_cfg = ServerConfig {
        bazel_cas_endpoint: Some(cas_cold.grpc_endpoint()),
        bazel_cas_instance_name: "jj-server".to_string(),
        bazel_cas_token_path: missing_token_path,
        bazel_cas_uploaders: 8,
        bazel_cas_queue_bytes: 64 * 1024 * 1024,
        ..ServerConfig::default()
    };
    let cold_mirror = build_cas_mirror(&cold_cfg, MetricsRegistry::new()).expect("cold mirror");
    let cold_stats = cold_mirror
        .mirror_tree("demo-workload", &commit_hex, store.as_ref())
        .await
        .expect("mirror_tree cold backfill");

    let expected_uploaded_bytes =
        (expected_blobs[1].1.len() + expected_blobs[2].1.len() + expected_blobs[3].1.len()) as i64;
    assert_eq!(cold_stats.tree_id, warm_stats.tree_id);
    assert_eq!(cold_stats.total_blobs, 4);
    assert_eq!(cold_stats.uploaded_blobs, 3);
    assert_eq!(cold_stats.uploaded_bytes, expected_uploaded_bytes);

    let remaining_missing = cold_cas_client
        .find_missing_blobs(FindMissingBlobsRequest {
            instance_name: "jj-server".to_string(),
            blob_digests: all_digests,
            digest_function: digest_function::Value::Sha256 as i32,
        })
        .await
        .expect("FindMissingBlobs after mirror_tree")
        .into_inner()
        .missing_blob_digests;
    assert!(
        remaining_missing.is_empty(),
        "expected 0 missing blobs after mirror_tree, got {remaining_missing:?}"
    );

    let cold_large_roundtrip =
        read_blob_via_bytestream(&cas_cold.http_endpoint(), "jj-server", large_sha, large_len)
            .await;
    assert_eq!(cold_large_roundtrip, *expected_large);
}

#[derive(Default)]
struct MockReapiState {
    blobs: Mutex<HashMap<String, Vec<u8>>>,
    instance_blobs: Mutex<HashMap<String, HashSet<String>>>,
    track_per_instance: bool,
    auth_headers: Mutex<Vec<Option<String>>>,
    find_missing_batch_sizes: Mutex<Vec<usize>>,
    bytestream_resources: Mutex<Vec<String>>,
    in_flight_gate: Option<Arc<Notify>>,
    entered_rpc_notify: Option<Arc<Notify>>,
    call_count: AtomicUsize,
}

#[derive(Clone)]
struct MockReapiService {
    state: Arc<MockReapiState>,
}

impl MockReapiService {
    fn record_auth<T>(&self, req: &tonic::Request<T>) {
        let auth = req
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);
        self.state.auth_headers.lock().push(auth);
    }
}

#[tonic::async_trait]
impl ContentAddressableStorage for MockReapiService {
    async fn find_missing_blobs(
        &self,
        request: tonic::Request<FindMissingBlobsRequest>,
    ) -> Result<tonic::Response<FindMissingBlobsResponse>, tonic::Status> {
        self.record_auth(&request);
        let req = request.into_inner();
        self.state
            .find_missing_batch_sizes
            .lock()
            .push(req.blob_digests.len());
        let missing_blob_digests = if self.state.track_per_instance {
            let per_inst = self.state.instance_blobs.lock();
            let inst_set = per_inst.get(&req.instance_name);
            req.blob_digests
                .into_iter()
                .filter(|d| !inst_set.is_some_and(|s| s.contains(&d.hash)))
                .collect()
        } else {
            let blobs = self.state.blobs.lock();
            req.blob_digests
                .into_iter()
                .filter(|d| !blobs.contains_key(&d.hash))
                .collect()
        };
        Ok(tonic::Response::new(FindMissingBlobsResponse {
            missing_blob_digests,
        }))
    }

    async fn batch_update_blobs(
        &self,
        request: tonic::Request<BatchUpdateBlobsRequest>,
    ) -> Result<tonic::Response<BatchUpdateBlobsResponse>, tonic::Status> {
        self.record_auth(&request);
        self.state.call_count.fetch_add(1, Ordering::SeqCst);
        if let Some(ref entered) = self.state.entered_rpc_notify {
            entered.notify_waiters();
        }
        if let Some(ref gate) = self.state.in_flight_gate {
            gate.notified().await;
        }
        let req = request.into_inner();
        let mut responses = Vec::with_capacity(req.requests.len());
        {
            let mut blobs = self.state.blobs.lock();
            let mut per_inst = self.state.instance_blobs.lock();
            let inst_set = per_inst.entry(req.instance_name).or_default();
            for item in req.requests {
                let digest = item
                    .digest
                    .ok_or_else(|| tonic::Status::invalid_argument("missing digest"))?;
                let computed = hex::encode(compute_content_sha256(&item.data));
                let status =
                    if computed == digest.hash && item.data.len() as i64 == digest.size_bytes {
                        blobs.insert(digest.hash.clone(), item.data);
                        inst_set.insert(digest.hash.clone());
                        RpcStatus {
                            code: 0,
                            message: String::new(),
                            details: Vec::new(),
                        }
                    } else {
                        RpcStatus {
                            code: tonic::Code::InvalidArgument as i32,
                            message: "digest mismatch".to_string(),
                            details: Vec::new(),
                        }
                    };
                responses.push(batch_update_blobs_response::Response {
                    digest: Some(digest),
                    status: Some(status),
                });
            }
        }
        Ok(tonic::Response::new(BatchUpdateBlobsResponse { responses }))
    }

    async fn batch_read_blobs(
        &self,
        request: tonic::Request<BatchReadBlobsRequest>,
    ) -> Result<tonic::Response<BatchReadBlobsResponse>, tonic::Status> {
        self.record_auth(&request);
        let req = request.into_inner();
        let blobs = self.state.blobs.lock();
        let responses = req
            .digests
            .into_iter()
            .map(|d| match blobs.get(&d.hash) {
                Some(bytes) => batch_read_blobs_response::Response {
                    digest: Some(d),
                    data: bytes.clone(),
                    status: Some(RpcStatus {
                        code: 0,
                        message: String::new(),
                        details: Vec::new(),
                    }),
                    compressor: compressor::Value::Identity as i32,
                },
                None => batch_read_blobs_response::Response {
                    digest: Some(d),
                    data: Vec::new(),
                    status: Some(RpcStatus {
                        code: tonic::Code::NotFound as i32,
                        message: "not found".to_string(),
                        details: Vec::new(),
                    }),
                    compressor: compressor::Value::Identity as i32,
                },
            })
            .collect();
        Ok(tonic::Response::new(BatchReadBlobsResponse { responses }))
    }
}

#[tonic::async_trait]
impl ByteStream for MockReapiService {
    type ReadStream = ReceiverStream<Result<ReadResponse, tonic::Status>>;

    async fn read(
        &self,
        _request: tonic::Request<ReadRequest>,
    ) -> Result<tonic::Response<Self::ReadStream>, tonic::Status> {
        Err(tonic::Status::unimplemented("not needed in mock"))
    }

    async fn write(
        &self,
        request: tonic::Request<tonic::Streaming<WriteRequest>>,
    ) -> Result<tonic::Response<WriteResponse>, tonic::Status> {
        self.record_auth(&request);
        let mut stream = request.into_inner();
        let mut resource_name = String::new();
        let mut buf = Vec::new();
        let mut saw_finish = false;

        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            assert!(!saw_finish, "received extra chunk after finish_write=true");
            if resource_name.is_empty() {
                resource_name = chunk.resource_name.clone();
            } else if !chunk.resource_name.is_empty() {
                assert_eq!(chunk.resource_name, resource_name);
            }
            if chunk.write_offset != buf.len() as i64 {
                return Err(tonic::Status::invalid_argument(format!(
                    "write_offset {} != expected {}",
                    chunk.write_offset,
                    buf.len()
                )));
            }
            buf.extend_from_slice(&chunk.data);
            if chunk.finish_write {
                saw_finish = true;
            }
        }
        if !saw_finish {
            return Err(tonic::Status::invalid_argument(
                "stream ended without finish_write=true",
            ));
        }

        // Parse `{instance}/uploads/{uuid}/blobs/{hash}/{size}` or `uploads/{uuid}/blobs/{hash}/{size}`.
        let parts: Vec<&str> = resource_name.split('/').collect();
        let blobs_pos = parts
            .iter()
            .position(|&p| p == "blobs")
            .ok_or_else(|| tonic::Status::invalid_argument("missing blobs segment"))?;
        let hash = parts
            .get(blobs_pos + 1)
            .ok_or_else(|| tonic::Status::invalid_argument("missing hash segment"))?;
        let size_str = parts
            .get(blobs_pos + 2)
            .ok_or_else(|| tonic::Status::invalid_argument("missing size segment"))?;
        let expected_size: usize = size_str
            .parse()
            .map_err(|_| tonic::Status::invalid_argument("invalid size segment"))?;
        if buf.len() != expected_size {
            return Err(tonic::Status::invalid_argument("size mismatch"));
        }
        let computed = hex::encode(compute_content_sha256(&buf));
        if computed != *hash {
            return Err(tonic::Status::invalid_argument("sha256 mismatch"));
        }
        self.state
            .bytestream_resources
            .lock()
            .push(resource_name.clone());
        let inst_name = resource_name
            .split_once("/uploads/")
            .map(|(inst, _)| inst.to_string())
            .unwrap_or_default();
        let committed_size = buf.len() as i64;
        self.state.blobs.lock().insert((*hash).to_string(), buf);
        self.state
            .instance_blobs
            .lock()
            .entry(inst_name)
            .or_default()
            .insert((*hash).to_string());
        Ok(tonic::Response::new(WriteResponse { committed_size }))
    }

    async fn query_write_status(
        &self,
        _request: tonic::Request<QueryWriteStatusRequest>,
    ) -> Result<tonic::Response<QueryWriteStatusResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("not needed in mock"))
    }
}

struct MockServerHandle {
    addr: SocketAddr,
    task: JoinHandle<()>,
}

impl Drop for MockServerHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn spawn_mock_reapi_server(state: Arc<MockReapiState>) -> MockServerHandle {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock REAPI server");
    let addr = listener.local_addr().expect("mock local_addr");
    let svc = MockReapiService { state };
    let task = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(
                ContentAddressableStorageServer::new(svc.clone())
                    .max_decoding_message_size(CLIENT_MAX_MESSAGE_BYTES)
                    .max_encoding_message_size(CLIENT_MAX_MESSAGE_BYTES),
            )
            .add_service(
                ByteStreamServer::new(svc)
                    .max_decoding_message_size(CLIENT_MAX_MESSAGE_BYTES)
                    .max_encoding_message_size(CLIENT_MAX_MESSAGE_BYTES),
            )
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    MockServerHandle { addr, task }
}

#[tokio::test]
async fn bounded_queue_backpressure_drops_without_blocking() {
    let gate = Arc::new(Notify::new());
    let entered = Arc::new(Notify::new());
    let state = Arc::new(MockReapiState {
        in_flight_gate: Some(gate.clone()),
        entered_rpc_notify: Some(entered.clone()),
        ..MockReapiState::default()
    });
    let server = spawn_mock_reapi_server(state.clone()).await;

    let tempdir = new_scratch_tempdir("wp25-backpressure-");
    let metrics = MetricsRegistry::new();
    let mirror = CasMirror::new(
        &format!("http://{}", server.addr),
        "jj-server".to_string(),
        tempdir.path().join("missing-token"),
        4,
        4096,
        metrics.clone(),
    )
    .expect("CasMirror::new");

    // 0-byte empty blobs are skipped immediately and neither consume queue bytes nor count as drops.
    let empty_sha = compute_content_sha256(b"");
    mirror.enqueue_blob(empty_sha, Bytes::new());
    assert_eq!(mirror.queued_bytes(), 0);
    assert_eq!(metrics.cas_mirror_dropped_total(), 0);

    // Enqueue 20 blobs of 1024 bytes against a stalled CAS server with `queue_bytes = 4096`.
    // Exactly 4 fit (`4 * 1024 == 4096`) and the remaining 16 must drop immediately without blocking!
    // The enqueues run on a plain OS thread while the server gate is still closed: an
    // implementation that waited for queue space or upload progress would never return, so the
    // bounded `recv_timeout` proves non-blocking without a load-sensitive wall-clock threshold.
    // (`#[tokio::test]` is current-thread, so uploader tasks cannot drain while we block here.)
    let enqueue_mirror = Arc::clone(&mirror);
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let start = Instant::now();
        for i in 0u8..20u8 {
            let payload = vec![i.wrapping_add(1); 1024];
            let sha = compute_content_sha256(&payload);
            enqueue_mirror.enqueue_blob(sha, Bytes::from(payload));
        }
        let _ = done_tx.send(start.elapsed());
    });
    let enqueue_elapsed = done_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("enqueue_blob blocked against a stalled CAS server with a full queue");
    eprintln!("20 enqueue_blob calls against stalled server took {enqueue_elapsed:?}");
    assert_eq!(metrics.cas_mirror_dropped_total(), 16);
    assert_eq!(mirror.queued_bytes(), 4096);

    // Wait until at least one uploader is parked inside the slow server, then release the gate.
    tokio::time::timeout(Duration::from_secs(3), async {
        while state.call_count.load(Ordering::SeqCst) == 0 {
            entered.notified().await;
        }
    })
    .await
    .expect("uploader reached slow REAPI server");

    gate.notify_waiters();
    let drain_deadline = Instant::now() + Duration::from_secs(5);
    while mirror.queued_bytes() > 0 {
        assert!(
            Instant::now() < drain_deadline,
            "timed out draining accepted blobs after unblocking server"
        );
        gate.notify_waiters();
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    assert_eq!(state.blobs.lock().len(), 4);
    assert_eq!(metrics.cas_mirror_dropped_total(), 16);
}

#[tokio::test]
async fn projected_sa_token_bearer_header_injection_and_refresh() {
    let state = Arc::new(MockReapiState::default());
    let server = spawn_mock_reapi_server(state.clone()).await;

    let tempdir = new_scratch_tempdir("wp25-token-");
    let token_path = tempdir.path().join("jj-server-build.jwt");
    let token_v1 = "eyJhbGciOiJSUzI1NiIsImtpZCI6IjEifQ.aud-jj-server-build-v1";
    std::fs::write(&token_path, format!("{token_v1}\n")).expect("write token v1");

    let cfg = ServerConfig {
        bazel_cas_endpoint: Some(format!("grpc://{}", server.addr)),
        bazel_cas_instance_name: "jj-server".to_string(),
        bazel_cas_token_path: token_path.clone(),
        bazel_cas_uploaders: 4,
        bazel_cas_queue_bytes: 32 * 1024 * 1024,
        ..ServerConfig::default()
    };
    let metrics = MetricsRegistry::new();
    let mirror = build_cas_mirror(&cfg, metrics.clone()).expect("build_cas_mirror");

    // 1. Small blob via BatchUpdateBlobs + >= 2 MiB blob via ByteStream.Write with token v1.
    let small = Bytes::from_static(b"small authenticated blob");
    let small_sha = compute_content_sha256(&small);
    mirror.enqueue_blob(small_sha, small);

    let large_vec = vec![0x5au8; MAX_INLINE_BLOB_BYTES + 128 * 1024];
    let large_sha = compute_content_sha256(&large_vec);
    mirror.enqueue_blob(large_sha, Bytes::from(large_vec));

    let deadline = Instant::now() + Duration::from_secs(5);
    while state.blobs.lock().len() < 2 {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for v1 uploads"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    {
        let headers = state.auth_headers.lock();
        assert!(headers.len() >= 2);
        for h in headers.iter() {
            assert_eq!(h.as_deref(), Some(format!("Bearer {token_v1}")).as_deref());
        }
    }
    {
        let resources = state.bytestream_resources.lock();
        assert_eq!(resources.len(), 1);
        assert!(
            resources[0].starts_with("jj-server/uploads/")
                && resources[0].ends_with(&format!(
                    "/blobs/{}/{}",
                    hex::encode(large_sha),
                    MAX_INLINE_BLOB_BYTES + 128 * 1024
                )),
            "unexpected ByteStream resource_name: {}",
            resources[0]
        );
    }

    // 2. Simulate Kubelet projected ServiceAccount token rotation via atomic rename.
    let rotated_tmp = tempdir.path().join("jj-server-build.jwt.next");
    let token_v2 = "eyJhbGciOiJSUzI1NiIsImtpZCI6IjIifQ.aud-jj-server-build-v2-rotated";
    std::fs::write(&rotated_tmp, format!("  {token_v2} \n")).expect("write rotated token");
    std::fs::rename(&rotated_tmp, &token_path).expect("atomic rename rotated token");

    state.auth_headers.lock().clear();

    // Exercise both `enqueue_blob` and `mirror_tree` after token rotation.
    let store = MemoryStore::new(ProjectFormat::Sha1, mirror.clone(), metrics);
    let (commit_hex, _) = build_sample_multi_file_commit(
        store.as_ref(),
        "auth-proj",
        b"post-rotation-a",
        b"post-rotation-b",
        b"post-rotation-c",
        b"post-rotation-d",
    )
    .await;
    let _ = mirror
        .mirror_tree("auth-proj", &commit_hex, store.as_ref())
        .await
        .expect("mirror_tree with rotated token");

    let headers_v2 = state.auth_headers.lock().clone();
    assert!(!headers_v2.is_empty());
    for h in headers_v2 {
        assert_eq!(h.as_deref(), Some(format!("Bearer {token_v2}")).as_deref());
    }
}

#[tokio::test]
async fn mirror_tree_chunks_over_1000_digests_and_endpoint_schemes_normalize() {
    assert_eq!(
        normalize_cas_endpoint("grpc://bazel-build-frontend.jj-server-build.svc:8990").unwrap(),
        Some("http://bazel-build-frontend.jj-server-build.svc:8990".to_string())
    );
    assert_eq!(
        normalize_cas_endpoint("grpcs://cas.example.com:443").unwrap(),
        Some("https://cas.example.com:443".to_string())
    );
    assert_eq!(normalize_cas_endpoint("   ").unwrap(), None);

    let state = Arc::new(MockReapiState::default());
    let server = spawn_mock_reapi_server(state.clone()).await;
    let tempdir = new_scratch_tempdir("wp25-chunking-");

    // Populate 1,150 distinct small files in a commit using a NoopCasMirror first, then backfill via `mirror_tree`.
    let noop = build_cas_mirror(&ServerConfig::default(), MetricsRegistry::new()).unwrap();
    let store = MemoryStore::new(ProjectFormat::Sha1, noop, MetricsRegistry::new());
    store
        .register_project("many-blobs", ProjectFormat::Sha1)
        .await
        .expect("register_project");

    let mut entries = Vec::with_capacity(1_150);
    let mut expected_total_bytes = 0i64;
    for i in 0..1_150usize {
        let data = format!("file-content-{i:05}").into_bytes();
        expected_total_bytes += data.len() as i64;
        let (oid, _) =
            store_blob_helper(store.as_ref(), "many-blobs", ProjectFormat::Sha1, &data).await;
        entries.push(TreeEntry {
            name: format!("f_{i:05}.txt"),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(backend::File {
                    id: oid,
                    executable: false,
                    copy_id: Vec::new(),
                })),
            }),
        });
    }
    let (tree_bytes, tree_id) =
        serialize_and_hash_git_tree(ProjectFormat::Sha1, &entries).expect("hash tree");
    store
        .put_tree("many-blobs", &tree_id, &tree_bytes, &entries)
        .await
        .expect("put_tree");

    let mut commit_proto = Commit {
        parent_commit_ids: vec![root_commit_id_bytes(ProjectFormat::Sha1)],
        root_tree_id: vec![tree_id.clone()],
        change_id: ROOT_CHANGE_ID_BYTES.to_vec(),
        description: "1150 files".to_string(),
        author: None,
        committer: None,
        secure_sig: None,
        conflict_labels: Vec::new(),
        ..Commit::default()
    };
    let (commit_bytes, commit_id) =
        serialize_and_hash_git_commit(ProjectFormat::Sha1, &commit_proto).expect("hash commit");
    commit_proto.commit_id = commit_id.clone();
    store
        .put_commit(
            "many-blobs",
            &commit_id,
            &commit_bytes,
            &CommitExtras {
                project_id: "many-blobs".to_string(),
                commit_id: commit_id.clone(),
                change_id: commit_proto.change_id.clone(),
                commit_proto,
                author_repo_id: "r1".to_string(),
                actor_sub: None,
                actor_uid: None,
                created_at_unix_ms: 0,
            },
        )
        .await
        .expect("put_commit");

    let cfg = ServerConfig {
        bazel_cas_endpoint: Some(format!("grpc://{}", server.addr)),
        bazel_cas_instance_name: "jj-server".to_string(),
        bazel_cas_token_path: tempdir.path().join("none"),
        bazel_cas_uploaders: 8,
        bazel_cas_queue_bytes: 16 * 1024 * 1024,
        ..ServerConfig::default()
    };
    let mirror = build_cas_mirror(&cfg, MetricsRegistry::new()).expect("build_cas_mirror");
    let stats = mirror
        .mirror_tree("many-blobs", &hex::encode(&commit_id), store.as_ref())
        .await
        .expect("mirror_tree 1150");

    assert_eq!(stats.tree_id, hex::encode(&tree_id));
    assert_eq!(stats.total_blobs, 1_150);
    assert_eq!(stats.uploaded_blobs, 1_150);
    assert_eq!(stats.uploaded_bytes, expected_total_bytes);
    assert_eq!(
        *state.find_missing_batch_sizes.lock(),
        vec![1_000, 150],
        "FindMissingBlobs must chunk requests over 1,000 digests"
    );
    assert_eq!(state.blobs.lock().len(), 1_150);
}

#[tokio::test]
async fn large_blobs_256kib_and_up_mirror_to_all_configured_instances() {
    assert_eq!(
        ServerConfig::default().effective_cas_mirror_instance_names(),
        vec!["jj-server".to_string(), "jj-server/agents".to_string()]
    );

    let state = Arc::new(MockReapiState {
        track_per_instance: true,
        ..MockReapiState::default()
    });
    let server = spawn_mock_reapi_server(state.clone()).await;
    let tempdir = new_scratch_tempdir("wp25-multi-inst-");

    let cfg = ServerConfig {
        bazel_cas_endpoint: Some(format!("grpc://{}", server.addr)),
        bazel_cas_instance_name: "jj-server".to_string(),
        bazel_cas_mirror_instance_names: vec![
            "jj-server".to_string(),
            "jj-server/agents".to_string(),
            "jj-server/dev".to_string(),
        ],
        bazel_cas_token_path: tempdir.path().join("none"),
        bazel_cas_uploaders: 4,
        bazel_cas_queue_bytes: 32 * 1024 * 1024,
        ..ServerConfig::default()
    };
    let metrics = MetricsRegistry::new();
    let mirror = build_cas_mirror(&cfg, metrics.clone()).expect("build_cas_mirror");

    let small_blob = Bytes::from(vec![0x11u8; 100 * 1024]);
    let small_sha = compute_content_sha256(&small_blob);
    let medium_large_blob = Bytes::from(vec![0x22u8; LARGE_BLOB_MULTI_INSTANCE_BYTES]);
    let medium_large_sha = compute_content_sha256(&medium_large_blob);
    let stream_large_blob = Bytes::from(vec![0x33u8; MAX_INLINE_BLOB_BYTES + 64 * 1024]);
    let stream_large_sha = compute_content_sha256(&stream_large_blob);

    mirror.enqueue_blob(small_sha, small_blob.clone());
    mirror.enqueue_blob(medium_large_sha, medium_large_blob.clone());
    mirror.enqueue_blob(stream_large_sha, stream_large_blob.clone());

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let done = {
            let inst = state.instance_blobs.lock();
            let small_ok = inst
                .get("jj-server")
                .is_some_and(|s| s.contains(&hex::encode(small_sha)));
            let all_three_have_large = ["jj-server", "jj-server/agents", "jj-server/dev"]
                .iter()
                .all(|name| {
                    inst.get(*name).is_some_and(|s| {
                        s.contains(&hex::encode(medium_large_sha))
                            && s.contains(&hex::encode(stream_large_sha))
                    })
                });
            small_ok && all_three_have_large
        };
        if done {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for background multi-instance mirroring"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    {
        let inst = state.instance_blobs.lock();
        assert!(
            !inst
                .get("jj-server/agents")
                .is_some_and(|s| s.contains(&hex::encode(small_sha))),
            "small <256KiB blob should only mirror to primary instance"
        );
        assert!(
            !inst
                .get("jj-server/dev")
                .is_some_and(|s| s.contains(&hex::encode(small_sha))),
            "small <256KiB blob should only mirror to primary instance"
        );
    }

    // Clear instance map, build commit in MemoryStore, and verify mirror_tree replicates >= 256 KiB
    // blobs to every listed instance while primary keeps all 3.
    state.instance_blobs.lock().clear();
    let store = MemoryStore::new(ProjectFormat::Sha1, Arc::new(NoopCasMirror), metrics);
    store
        .register_project("multi-inst", ProjectFormat::Sha1)
        .await
        .unwrap();
    let mut entries = Vec::new();
    for (name, content) in [
        ("small.bin", small_blob.as_ref()),
        ("mid_256k.bin", medium_large_blob.as_ref()),
        ("big_2m.bin", stream_large_blob.as_ref()),
    ] {
        let oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, content);
        let sha = compute_content_sha256(content);
        store
            .put_blob("multi-inst", &oid, content, sha)
            .await
            .unwrap();
        entries.push(TreeEntry {
            name: name.to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(backend::File {
                    id: oid,
                    executable: false,
                    copy_id: Vec::new(),
                })),
            }),
        });
    }
    let (tree_bytes, tree_id) = serialize_and_hash_git_tree(ProjectFormat::Sha1, &entries).unwrap();
    store
        .put_tree("multi-inst", &tree_id, &tree_bytes, &entries)
        .await
        .unwrap();
    let commit_proto = Commit {
        commit_id: Vec::new(),
        change_id: ROOT_CHANGE_ID_BYTES.to_vec(),
        parent_commit_ids: vec![root_commit_id_bytes(ProjectFormat::Sha1)],
        root_tree_id: vec![tree_id],
        description: "multi-instance cas test".to_string(),
        author: Some(Signature::default()),
        committer: Some(Signature::default()),
        predecessors: Vec::new(),
        conflict_labels: Vec::new(),
        secure_sig: None,
    };
    let (_, commit_id) = serialize_and_hash_git_commit(ProjectFormat::Sha1, &commit_proto).unwrap();
    store
        .put_commit(
            "multi-inst",
            &commit_id,
            b"git-commit",
            &CommitExtras {
                project_id: "multi-inst".to_string(),
                commit_id: commit_id.clone(),
                change_id: ROOT_CHANGE_ID_BYTES.to_vec(),
                commit_proto,
                author_repo_id: "r1".to_string(),
                actor_sub: None,
                actor_uid: None,
                created_at_unix_ms: 0,
            },
        )
        .await
        .unwrap();

    let stats = mirror
        .mirror_tree("multi-inst", &hex::encode(&commit_id), store.as_ref())
        .await
        .expect("mirror_tree succeeds");
    assert_eq!(stats.total_blobs, 3);
    assert_eq!(stats.uploaded_blobs, 3);

    let inst = state.instance_blobs.lock();
    assert!(inst
        .get("jj-server")
        .is_some_and(|s| s.contains(&hex::encode(small_sha))));
    for name in ["jj-server", "jj-server/agents", "jj-server/dev"] {
        let s = inst.get(name).expect("instance populated");
        assert!(s.contains(&hex::encode(medium_large_sha)));
        assert!(s.contains(&hex::encode(stream_large_sha)));
    }
    assert!(
        !inst
            .get("jj-server/agents")
            .is_some_and(|s| s.contains(&hex::encode(small_sha))),
        "mirror_tree should not upload <256KiB blobs to secondary instances"
    );
}
