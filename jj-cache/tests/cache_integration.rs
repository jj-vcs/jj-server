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

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use bytes::Bytes;
use dashmap::DashMap;
use jj_cache::auth::jwt_remaining_ttl;
use jj_cache::{CacheClient, CacheConfig, CacheDaemonHandle, CacheKey, CacheTier, TwoTierCache};
use jj_server::auth::acl::ProjectAccessPolicy;
use jj_server::auth::commit_token::CommitTokenAuthority;
use jj_server::cas_mirror::NoopCasMirror;
use jj_server::config::{AuthMode, ServerConfig};
use jj_server::error_util::StoreResult;
use jj_server::hash_utils::{
    compute_content_sha256, compute_git_blob_hash_with_format, serialize_and_hash_git_tree,
};
use jj_server::jj_engine::RepoCache;
use jj_server::metrics::MetricsRegistry;
use jj_server::store::MemoryStore;
use jj_server::traits::{
    Authenticator, CallerIdentity, CasMirrorService, CommitExtras, ObjectStore, ProjectFormat,
    ProjectRecord, RepoRecord, Stores,
};
use jj_server::{AppState, TestServerHarness};
use jjserver_proto::commit_store::backend::{
    self as pb_backend, tree_value, Commit, TreeEntry, TreeValue,
};
use tokio::sync::Barrier;
use tonic::Code;

fn scratch_tempdir(prefix: &str) -> tempfile::TempDir {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let candidate = std::env::temp_dir();
    let base = if candidate.is_absolute() && !candidate.starts_with(&manifest_dir) {
        candidate.join("jj-cache-tmp")
    } else {
        PathBuf::from("/tmp/jj-cache-tmp")
    };
    std::fs::create_dir_all(&base).expect("create scratch dir");
    tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in(&base)
        .expect("create tempdir")
}

/// Strict test authenticator mirroring `jj-server` `AuthMode::Strict`:
/// rejects missing or unknown bearer tokens with `Unauthenticated`, and maps
/// allowlisted actor tokens to distinct `CallerIdentity::Actor` principals.
struct StrictTokenAuthenticator {
    valid_tokens: HashSet<String>,
}

impl StrictTokenAuthenticator {
    fn new(tokens: impl IntoIterator<Item = String>) -> Arc<Self> {
        Arc::new(Self {
            valid_tokens: tokens.into_iter().collect(),
        })
    }
}

#[async_trait]
impl Authenticator for StrictTokenAuthenticator {
    async fn authenticate(
        &self,
        metadata: &tonic::metadata::MetadataMap,
        _is_write: bool,
        _is_admin_port: bool,
    ) -> Result<CallerIdentity, tonic::Status> {
        let raw = metadata
            .get("authorization")
            .ok_or_else(|| tonic::Status::unauthenticated("missing Authorization Bearer token"))?
            .to_str()
            .map_err(|_| tonic::Status::unauthenticated("non-ASCII Authorization header"))?;
        let token = raw
            .trim()
            .strip_prefix("Bearer ")
            .or_else(|| raw.trim().strip_prefix("bearer "))
            .map(str::trim)
            .ok_or_else(|| tonic::Status::unauthenticated("expected Bearer token"))?;
        if !self.valid_tokens.contains(token) {
            return Err(tonic::Status::unauthenticated(format!(
                "invalid bearer token {token:?}"
            )));
        }
        Ok(CallerIdentity::Actor {
            sub: format!("actor/jj-server-agents/{token}"),
            atespace: "jj-server-agents".to_string(),
            actor_name: token.to_string(),
            actor_uid: format!("uid-{token}"),
            is_worker_for_actor: false,
            bound_project: None,
        })
    }
}

/// ObjectStore wrapper that injects a deterministic delay on `get_blob`/`get_tree`
/// so concurrent requests genuinely overlap in-flight for singleflight verification.
struct DelayingObjectStore {
    inner: Arc<dyn ObjectStore>,
    delay: Duration,
}

#[async_trait]
impl ObjectStore for DelayingObjectStore {
    async fn register_project(
        &self,
        project_id: &str,
        format: ProjectFormat,
    ) -> StoreResult<(ProjectRecord, bool)> {
        self.inner.register_project(project_id, format).await
    }
    async fn get_project(&self, project_id: &str) -> StoreResult<Option<ProjectRecord>> {
        self.inner.get_project(project_id).await
    }
    async fn ensure_project(&self, project_id: &str) -> StoreResult<ProjectRecord> {
        self.inner.ensure_project(project_id).await
    }
    async fn register_repo(&self, project_id: &str, repo_id: &str) -> StoreResult<RepoRecord> {
        self.inner.register_repo(project_id, repo_id).await
    }
    async fn get_repo(&self, repo_id: &str) -> StoreResult<Option<RepoRecord>> {
        self.inner.get_repo(repo_id).await
    }
    async fn delete_repo(&self, project_id: &str, repo_id: &str) -> StoreResult<bool> {
        self.inner.delete_repo(project_id, repo_id).await
    }
    async fn put_blob(
        &self,
        project_id: &str,
        object_id: &[u8],
        content: &[u8],
        sha256: [u8; 32],
    ) -> StoreResult<()> {
        self.inner
            .put_blob(project_id, object_id, content, sha256)
            .await
    }
    async fn get_blob(&self, project_id: &str, object_id: &[u8]) -> StoreResult<Option<Bytes>> {
        tokio::time::sleep(self.delay).await;
        self.inner.get_blob(project_id, object_id).await
    }
    async fn get_blob_digest(
        &self,
        project_id: &str,
        object_id: &[u8],
    ) -> StoreResult<Option<([u8; 32], i64)>> {
        self.inner.get_blob_digest(project_id, object_id).await
    }
    async fn put_symlink(
        &self,
        project_id: &str,
        object_id: &[u8],
        target: &str,
    ) -> StoreResult<()> {
        self.inner.put_symlink(project_id, object_id, target).await
    }
    async fn get_symlink(&self, project_id: &str, object_id: &[u8]) -> StoreResult<Option<String>> {
        self.inner.get_symlink(project_id, object_id).await
    }
    async fn put_tree(
        &self,
        project_id: &str,
        object_id: &[u8],
        git_tree_bytes: &[u8],
        entries: &[TreeEntry],
    ) -> StoreResult<()> {
        self.inner
            .put_tree(project_id, object_id, git_tree_bytes, entries)
            .await
    }
    async fn get_tree(
        &self,
        project_id: &str,
        object_id: &[u8],
    ) -> StoreResult<Option<Vec<TreeEntry>>> {
        tokio::time::sleep(self.delay).await;
        self.inner.get_tree(project_id, object_id).await
    }
    async fn put_commit(
        &self,
        project_id: &str,
        object_id: &[u8],
        git_commit_bytes: &[u8],
        extras: &CommitExtras,
    ) -> StoreResult<()> {
        self.inner
            .put_commit(project_id, object_id, git_commit_bytes, extras)
            .await
    }
    async fn get_commit(&self, project_id: &str, object_id: &[u8]) -> StoreResult<Option<Commit>> {
        self.inner.get_commit(project_id, object_id).await
    }
    async fn get_commit_extras(
        &self,
        project_id: &str,
        object_id: &[u8],
    ) -> StoreResult<Option<CommitExtras>> {
        self.inner.get_commit_extras(project_id, object_id).await
    }
    async fn count_commits(&self, project_id: Option<&str>) -> StoreResult<i64> {
        self.inner.count_commits(project_id).await
    }
    async fn graph_commit_ancestors(
        &self,
        project_id: &str,
        commit_id: &[u8],
        max_depth: u32,
    ) -> StoreResult<Vec<Vec<u8>>> {
        self.inner
            .graph_commit_ancestors(project_id, commit_id, max_depth)
            .await
    }
    async fn graph_tree_objects(
        &self,
        project_id: &str,
        root_tree_id: &[u8],
        max_depth: u32,
    ) -> StoreResult<Vec<Vec<u8>>> {
        self.inner
            .graph_tree_objects(project_id, root_tree_id, max_depth)
            .await
    }
    async fn graph_commit_parents(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> StoreResult<Vec<Vec<u8>>> {
        self.inner.graph_commit_parents(project_id, commit_id).await
    }
}

async fn spawn_strict_jj_server(
    tmp: &tempfile::TempDir,
    valid_tokens: Vec<String>,
    object_delay: Option<Duration>,
) -> TestServerHarness {
    let cfg = ServerConfig {
        auth_mode: AuthMode::Strict,
        index_cache_dir: Some(tmp.path().join("jj-index")),
        ..ServerConfig::default()
    };
    let metrics = MetricsRegistry::new();
    let cas_mirror: Arc<dyn CasMirrorService> = Arc::new(NoopCasMirror);
    let mem = MemoryStore::new(ProjectFormat::Sha1, cas_mirror.clone(), metrics.clone());
    let objects: Arc<dyn ObjectStore> = match object_delay {
        Some(delay) => Arc::new(DelayingObjectStore {
            inner: mem.clone(),
            delay,
        }),
        None => mem.clone(),
    };
    let stores = Stores {
        objects,
        ops: mem.clone(),
        op_heads: mem.clone(),
        workspaces: mem,
    };
    let access_policy =
        Arc::new(ProjectAccessPolicy::from_config(&cfg).expect("ProjectAccessPolicy"));
    let commit_tokens =
        Arc::new(CommitTokenAuthority::from_config(&cfg).expect("CommitTokenAuthority"));
    let state = AppState {
        config: Arc::new(cfg),
        stores,
        auth: StrictTokenAuthenticator::new(valid_tokens),
        access_policy,
        commit_tokens,
        cas_mirror,
        metrics,
        repo_cache: Arc::new(RepoCache::default()),
        project_formats: Arc::new(DashMap::new()),
        ws_applied_seqs: Arc::new(DashMap::new()),
        wc_meta_cache: Arc::new(DashMap::new()),
        actor_projects: Arc::new(DashMap::new()),
        commit_reachability_cache: Arc::new(DashMap::new()),
    };
    TestServerHarness::spawn_with_state(state)
        .await
        .expect("spawn strict jj-server")
}

async fn seed_project_tree(
    harness: &TestServerHarness,
    project_id: &str,
    files: &[(String, Vec<u8>)],
) -> (String, Vec<(String, String, Vec<u8>)>) {
    harness
        .state
        .stores
        .objects
        .register_project(project_id, ProjectFormat::Sha1)
        .await
        .expect("register_project");

    let mut entries = Vec::with_capacity(files.len());
    let mut seeded = Vec::with_capacity(files.len());
    for (name, content) in files {
        let oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, content);
        let sha256 = compute_content_sha256(content);
        harness
            .state
            .stores
            .objects
            .put_blob(project_id, &oid, content, sha256)
            .await
            .expect("put_blob");
        entries.push(TreeEntry {
            name: name.clone(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(pb_backend::File {
                    id: oid.clone(),
                    executable: false,
                    copy_id: Vec::new(),
                })),
            }),
        });
        seeded.push((name.clone(), hex::encode(&oid), content.clone()));
    }
    let (tree_bytes, tree_oid) =
        serialize_and_hash_git_tree(ProjectFormat::Sha1, &entries).expect("serialize tree");
    harness
        .state
        .stores
        .objects
        .put_tree(project_id, &tree_oid, &tree_bytes, &entries)
        .await
        .expect("put_tree");
    (hex::encode(&tree_oid), seeded)
}

async fn fetch_jj_server_statz(admin_endpoint: &str) -> serde_json::Value {
    reqwest::get(format!("{admin_endpoint}/statz"))
        .await
        .expect("GET jj-server /statz")
        .json()
        .await
        .expect("parse jj-server /statz JSON")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn v8_benchmark_shared_tree_achieves_over_80pct_blob_read_reduction() {
    let tmp = scratch_tempdir("jj-cache-v8-");
    let num_readers = 10usize;
    let num_files = 40usize;
    let tokens: Vec<String> = (0..num_readers)
        .map(|i| format!("actor-token-{i}"))
        .collect();

    let server = spawn_strict_jj_server(&tmp, tokens.clone(), None).await;
    let files: Vec<(String, Vec<u8>)> = (0..num_files)
        .map(|i| {
            let size = 1024 + (i * 768);
            let data: Vec<u8> = (0..size).map(|b| ((b + i * 17) % 251) as u8).collect();
            (format!("src_file_{i:03}.rs"), data)
        })
        .collect();
    let (tree_hex, seeded) = seed_project_tree(&server, "proj-v8", &files).await;

    let socket_path = tmp.path().join("run").join("jj-cache.sock");
    let disk_dir = tmp.path().join("disk-cache");
    let cache_cfg = CacheConfig {
        upstream: server.data_endpoint(),
        socket: socket_path.clone(),
        metrics_listen: Some("127.0.0.1:0".parse().unwrap()),
        mem_cache_bytes: 16 * 1024 * 1024,
        disk_cache_dir: disk_dir.clone(),
        disk_cache_bytes: 64 * 1024 * 1024,
        auth_cache_ttl_secs: 30,
        ..CacheConfig::default()
    };
    let daemon = CacheDaemonHandle::spawn(cache_cfg)
        .await
        .expect("spawn jj-cache daemon");

    // Verify /healthz endpoint on metrics port.
    let metrics_addr = daemon.metrics_addr().expect("metrics addr");
    let health = reqwest::get(format!("http://{metrics_addr}/healthz"))
        .await
        .expect("GET /healthz")
        .text()
        .await
        .expect("read /healthz");
    assert_eq!(health, "ok");

    // Launch 10 concurrent reader workspaces (10 distinct actor tokens) reading the same 40-file
    // tree.
    let barrier = Arc::new(Barrier::new(num_readers));
    let mut joins = Vec::with_capacity(num_readers);
    let seeded_arc = Arc::new(seeded);

    for reader_idx in 0..num_readers {
        let client = CacheClient::new(Some(socket_path.clone()), server.data_endpoint())
            .expect("CacheClient::new");
        let bar = barrier.clone();
        let token = tokens[reader_idx].clone();
        let tree_id = tree_hex.clone();
        let expected = seeded_arc.clone();

        joins.push(tokio::spawn(async move {
            bar.wait().await;
            let tree = client
                .read_tree("proj-v8", &tree_id, Some(&token))
                .await
                .expect("read_tree via daemon");
            assert_eq!(tree.entries.len(), num_files);

            for (_, oid_hex, expected_bytes) in expected.iter() {
                let (got, total) = client
                    .read_blob("proj-v8", oid_hex, 0, 0, Some(&token))
                    .await
                    .expect("read_blob via daemon");
                assert_eq!(total, expected_bytes.len() as u64);
                assert_eq!(got.as_ref(), expected_bytes.as_slice());
            }
            assert_eq!(client.fallback_requests(), 0);
            assert_eq!(client.daemon_requests(), (num_files + 1) as u64);
        }));
    }
    for j in joins {
        j.await.expect("join v8 reader");
    }

    let total_client_blob_reads = (num_readers * num_files) as u64;
    let server_statz = fetch_jj_server_statz(&server.admin_endpoint()).await;
    let upstream_blob_reads = server_statz["blob_reads_total"]
        .as_u64()
        .expect("blob_reads_total u64");
    let reduction_pct = ((total_client_blob_reads - upstream_blob_reads) as f64
        / total_client_blob_reads as f64)
        * 100.0;

    let daemon_statz: jj_cache::CacheStatsSnapshot =
        reqwest::get(format!("http://{metrics_addr}/statz"))
            .await
            .expect("GET jj-cache /statz")
            .json()
            .await
            .expect("parse jj-cache /statz");

    eprintln!(
        "V8_BENCHMARK: readers={num_readers} files={num_files} client_blob_reads={total_client_blob_reads} \
         upstream_blob_reads={upstream_blob_reads} reduction_pct={reduction_pct:.2}% \
         mem_hits={} disk_hits={} singleflight_coalesced={} auth_checks_upstream={} auth_cache_hits={}",
        daemon_statz.mem_hits,
        daemon_statz.disk_hits,
        daemon_statz.singleflight_coalesced,
        daemon_statz.auth_checks_upstream,
        daemon_statz.auth_cache_hits,
    );

    assert_eq!(
        upstream_blob_reads, num_files as u64,
        "each unique blob should be fetched from jj-server exactly once"
    );
    assert!(
        reduction_pct > 80.0,
        "Gate V8 requires >80% reduction in upstream blob_reads_total, got {reduction_pct:.2}%"
    );
    assert_eq!(daemon_statz.blob_requests_total, total_client_blob_reads);
    assert_eq!(daemon_statz.upstream_blob_fetches, num_files as u64);

    // Verify ranged ReadBlob slicing on warm cache returns exact slice + total_size with 0 upstream
    // calls.
    let range_client = CacheClient::new(Some(socket_path.clone()), server.data_endpoint()).unwrap();
    let (_, ref oid0, ref bytes0) = seeded_arc[5];
    let (slice, total) = range_client
        .read_blob("proj-v8", oid0, 128, 256, Some(&tokens[0]))
        .await
        .expect("ranged read_blob");
    assert_eq!(total, bytes0.len() as u64);
    assert_eq!(slice.as_ref(), &bytes0[128..384]);
    let statz_after_range = fetch_jj_server_statz(&server.admin_endpoint()).await;
    assert_eq!(
        statz_after_range["blob_reads_total"].as_u64().unwrap(),
        num_files as u64
    );

    daemon.shutdown().await;

    // Tier-2 warm disk recovery: restart a fresh daemon with tiny RAM cap (64 KiB) on the SAME
    // disk_dir.
    let socket_path_2 = tmp.path().join("run").join("jj-cache-2.sock");
    let daemon2 = CacheDaemonHandle::spawn(CacheConfig {
        upstream: server.data_endpoint(),
        socket: socket_path_2.clone(),
        mem_cache_bytes: 64 * 1024,
        disk_cache_dir: disk_dir,
        disk_cache_bytes: 64 * 1024 * 1024,
        auth_cache_ttl_secs: 30,
        ..CacheConfig::default()
    })
    .await
    .expect("spawn restarted jj-cache daemon");

    let client2 = CacheClient::new(Some(socket_path_2), server.data_endpoint()).unwrap();
    for (_, oid_hex, expected_bytes) in seeded_arc.iter() {
        let (got, total) = client2
            .read_blob("proj-v8", oid_hex, 0, 0, Some(&tokens[0]))
            .await
            .expect("read_blob from recovered disk cache");
        assert_eq!(total, expected_bytes.len() as u64);
        assert_eq!(got.as_ref(), expected_bytes.as_slice());
    }
    let statz_after_restart = fetch_jj_server_statz(&server.admin_endpoint()).await;
    assert_eq!(
        statz_after_restart["blob_reads_total"].as_u64().unwrap(),
        num_files as u64,
        "Tier-2 local disk cache must serve all 40 blobs across restart with 0 new upstream blob reads"
    );
    let d2_stats = daemon2.stats_snapshot();
    assert_eq!(d2_stats.disk_hits, num_files as u64);
    assert_eq!(d2_stats.upstream_blob_fetches, 0);
    assert!(
        d2_stats.mem_evictions > 0,
        "64 KiB RAM cap must trigger LRU evictions"
    );
    assert!(d2_stats.mem_used_bytes <= 64 * 1024);
    daemon2.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn singleflight_coalesces_concurrent_inflight_fetches() {
    let tmp = scratch_tempdir("jj-cache-sf-");
    let token = "sf-actor-token".to_string();
    // 80ms delay on upstream get_blob/get_tree guarantees 16 concurrent callers overlap in-flight.
    let server =
        spawn_strict_jj_server(&tmp, vec![token.clone()], Some(Duration::from_millis(80))).await;
    let blob_payload: Vec<u8> = (0..131072).map(|i| ((i * 31 + 5) % 251) as u8).collect();
    let (tree_hex, seeded) = seed_project_tree(
        &server,
        "proj-sf",
        &[("big.bin".to_string(), blob_payload.clone())],
    )
    .await;
    let blob_oid = seeded[0].1.clone();

    let socket_path = tmp.path().join("sf.sock");
    let daemon = CacheDaemonHandle::spawn(CacheConfig {
        upstream: server.data_endpoint(),
        socket: socket_path.clone(),
        mem_cache_bytes: 8 * 1024 * 1024,
        disk_cache_dir: tmp.path().join("sf-disk"),
        disk_cache_bytes: 16 * 1024 * 1024,
        auth_cache_ttl_secs: 30,
        ..CacheConfig::default()
    })
    .await
    .expect("spawn singleflight daemon");

    // Pre-warm auth grant once so all 16 callers hit singleflight simultaneously.
    let warm_client = CacheClient::new(Some(socket_path.clone()), server.data_endpoint()).unwrap();
    let _ = warm_client
        .read_tree(
            "proj-sf",
            "4b825dc642cb6eb9a060e54bf8d69288fbee4904",
            Some(&token),
        )
        .await
        .expect("warm empty tree auth");
    let tree_fetches_before = daemon.stats_snapshot().upstream_tree_fetches;

    let n = 16usize;
    let barrier = Arc::new(Barrier::new(n));
    let mut blob_joins = Vec::with_capacity(n);
    for i in 0..n {
        let cli = CacheClient::new(Some(socket_path.clone()), server.data_endpoint()).unwrap();
        let bar = barrier.clone();
        let oid = blob_oid.clone();
        let tok = token.clone();
        let expected = blob_payload.clone();
        blob_joins.push(tokio::spawn(async move {
            bar.wait().await;
            let offset = (i * 1024) as u64;
            let length = 4096u64;
            let (slice, total) = cli
                .read_blob("proj-sf", &oid, offset, length, Some(&tok))
                .await
                .expect("coalesced read_blob");
            assert_eq!(total, expected.len() as u64);
            assert_eq!(
                slice.as_ref(),
                &expected[offset as usize..(offset + length) as usize]
            );
        }));
    }
    for j in blob_joins {
        j.await.expect("join blob singleflight caller");
    }

    // Also prove singleflight coalesces 16 concurrent ReadTree fetches into 1 upstream ReadTree.
    let tree_barrier = Arc::new(Barrier::new(n));
    let mut tree_joins = Vec::with_capacity(n);
    for _ in 0..n {
        let cli = CacheClient::new(Some(socket_path.clone()), server.data_endpoint()).unwrap();
        let bar = tree_barrier.clone();
        let tid = tree_hex.clone();
        let tok = token.clone();
        tree_joins.push(tokio::spawn(async move {
            bar.wait().await;
            let resp = cli
                .read_tree("proj-sf", &tid, Some(&tok))
                .await
                .expect("coalesced read_tree");
            assert_eq!(resp.entries.len(), 1);
            assert_eq!(resp.entries[0].name, "big.bin");
        }));
    }
    for j in tree_joins {
        j.await.expect("join tree singleflight caller");
    }

    let server_statz = fetch_jj_server_statz(&server.admin_endpoint()).await;
    assert_eq!(
        server_statz["blob_reads_total"].as_u64().unwrap(),
        1,
        "16 concurrent ReadBlob calls must coalesce into exactly 1 upstream jj-server ReadBlob"
    );
    let stats = daemon.stats_snapshot();
    assert_eq!(stats.upstream_blob_fetches, 1);
    assert_eq!(
        stats.upstream_tree_fetches - tree_fetches_before,
        1,
        "16 concurrent ReadTree calls must coalesce into exactly 1 upstream ReadTree fetch"
    );
    assert!(
        stats.singleflight_coalesced >= 30,
        "expected >=30 coalesced requests (15 blob + 15 tree), got {}",
        stats.singleflight_coalesced
    );
    daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_confidentiality_blocks_cross_project_and_unauthorized_on_warm_cache() {
    let tmp = scratch_tempdir("jj-cache-conf-");
    let token_alpha = "token-alpha".to_string();
    let token_beta = "token-beta".to_string();

    let server = spawn_strict_jj_server(
        &tmp,
        vec![token_alpha.clone(), token_beta.clone()],
        Some(Duration::from_millis(25)),
    )
    .await;

    let secret_alpha = b"TOP-SECRET-PROJECT-ALPHA-CONTENT\n".to_vec();
    let race_alpha = b"RACE-SECRET-PROJECT-ALPHA-CONTENT\n".to_vec();
    let (tree_alpha, seeded_alpha) = seed_project_tree(
        &server,
        "proj-alpha",
        &[
            ("secret.txt".to_string(), secret_alpha.clone()),
            ("race.txt".to_string(), race_alpha.clone()),
        ],
    )
    .await;
    let secret_oid = seeded_alpha[0].1.clone();
    let race_oid = seeded_alpha[1].1.clone();

    // Register proj-beta with a completely different file (does NOT contain secret_oid).
    let _ = seed_project_tree(
        &server,
        "proj-beta",
        &[("public.txt".to_string(), b"beta public\n".to_vec())],
    )
    .await;

    // Test BOTH auth_cache_ttl_secs=30 AND auth_cache_ttl_secs=0 (live verification on every hit).
    for auth_ttl in [30u64, 0u64] {
        let sock = tmp.path().join(format!("conf-ttl-{auth_ttl}.sock"));
        let disk = tmp.path().join(format!("conf-disk-{auth_ttl}"));
        let daemon = CacheDaemonHandle::spawn(CacheConfig {
            upstream: server.data_endpoint(),
            socket: sock.clone(),
            mem_cache_bytes: 4 * 1024 * 1024,
            disk_cache_dir: disk,
            disk_cache_bytes: 8 * 1024 * 1024,
            auth_cache_ttl_secs: auth_ttl,
            ..CacheConfig::default()
        })
        .await
        .expect("spawn confidentiality daemon");

        let client = CacheClient::new(Some(sock.clone()), server.data_endpoint()).unwrap();

        // Warm proj-alpha tree + secret blob in RAM and disk.
        let t_ok = client
            .read_tree("proj-alpha", &tree_alpha, Some(&token_alpha))
            .await
            .expect("legit proj-alpha read_tree");
        assert_eq!(t_ok.entries.len(), 2);
        let (b_ok, _) = client
            .read_blob("proj-alpha", &secret_oid, 0, 0, Some(&token_alpha))
            .await
            .expect("legit proj-alpha read_blob");
        assert_eq!(b_ok.as_ref(), secret_alpha.as_slice());

        let blob_reads_before_hits = fetch_jj_server_statz(&server.admin_endpoint()).await
            ["blob_reads_total"]
            .as_u64()
            .unwrap();

        // Warm hit for legitimate token must succeed with ZERO additional upstream
        // blob_reads_total!
        let (b_hit, _) = client
            .read_blob("proj-alpha", &secret_oid, 0, 0, Some(&token_alpha))
            .await
            .expect("warm hit for legit token");
        assert_eq!(b_hit.as_ref(), secret_alpha.as_slice());
        let blob_reads_after_hit = fetch_jj_server_statz(&server.admin_endpoint()).await
            ["blob_reads_total"]
            .as_u64()
            .unwrap();
        assert_eq!(
            blob_reads_after_hit, blob_reads_before_hits,
            "warm hit (ttl={auth_ttl}) must not increment upstream blob_reads_total"
        );

        // 1. Missing Authorization header on warm cache MUST return Unauthenticated (0 bytes
        //    leaked).
        let unauth_blob = client
            .read_blob("proj-alpha", &secret_oid, 0, 0, None)
            .await
            .expect_err("unauthenticated ReadBlob must fail");
        assert_eq!(unauth_blob.code(), Code::Unauthenticated);
        let unauth_tree = client
            .read_tree("proj-alpha", &tree_alpha, None)
            .await
            .expect_err("unauthenticated ReadTree must fail");
        assert_eq!(unauth_tree.code(), Code::Unauthenticated);

        // 2. Forged/invalid bearer token on warm cache MUST return Unauthenticated.
        let forged_blob = client
            .read_blob("proj-alpha", &secret_oid, 0, 0, Some("forged-bad-token"))
            .await
            .expect_err("forged token ReadBlob must fail");
        assert_eq!(forged_blob.code(), Code::Unauthenticated);
        let forged_tree = client
            .read_tree("proj-alpha", &tree_alpha, Some("forged-bad-token"))
            .await
            .expect_err("forged token ReadTree must fail");
        assert_eq!(forged_tree.code(), Code::Unauthenticated);

        // 3. Cross-project hash-guessing: valid token-beta knowing proj-alpha's exact cached hashes
        // MUST get NotFound when requesting them under proj-beta (ZERO cross-project cache leaks!).
        let cross_blob = client
            .read_blob("proj-beta", &secret_oid, 0, 0, Some(&token_beta))
            .await
            .expect_err("cross-project ReadBlob using proj-alpha hash must fail");
        assert_eq!(cross_blob.code(), Code::NotFound);
        let cross_tree = client
            .read_tree("proj-beta", &tree_alpha, Some(&token_beta))
            .await
            .expect_err("cross-project ReadTree using proj-alpha hash must fail");
        assert_eq!(cross_tree.code(), Code::NotFound);

        // 4. Concurrent singleflight race: forged token racing a legitimate fetch of uncached
        //    race_oid
        // MUST be rejected with Unauthenticated and NEVER piggyback on the valid flight.
        let bar = Arc::new(Barrier::new(2));
        let c_legit = client.clone();
        let c_attack = client.clone();
        let b1 = bar.clone();
        let b2 = bar.clone();
        let oid_l = race_oid.clone();
        let oid_a = race_oid.clone();
        let tok_l = token_alpha.clone();
        let t_legit = tokio::spawn(async move {
            b1.wait().await;
            c_legit
                .read_blob("proj-alpha", &oid_l, 0, 0, Some(&tok_l))
                .await
        });
        let t_attack = tokio::spawn(async move {
            b2.wait().await;
            c_attack
                .read_blob("proj-alpha", &oid_a, 0, 0, Some("forged-race-token"))
                .await
        });
        let (res_legit, res_attack) = tokio::join!(t_legit, t_attack);
        assert_eq!(
            res_legit.unwrap().expect("legit race fetch").0.as_ref(),
            race_alpha.as_slice()
        );
        assert_eq!(
            res_attack
                .unwrap()
                .expect_err("forged race fetch must fail")
                .code(),
            Code::Unauthenticated
        );

        let stats = daemon.stats_snapshot();
        assert!(stats.auth_denied >= 5, "expected >=5 denied auth checks");
        daemon.shutdown().await;
    }

    // 5. Verify JWT `exp` upper-bound cap helper returns ZERO for expired JWTs and positive for
    //    future JWTs.
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let make_jwt = |exp: i64| {
        let hdr = URL_SAFE_NO_PAD.encode(r#"{"alg":"RS256","typ":"JWT"}"#);
        let pay = URL_SAFE_NO_PAD.encode(format!(r#"{{"sub":"actor/a","exp":{exp}}}"#));
        format!("Bearer {hdr}.{pay}.sig")
    };
    assert_eq!(
        jwt_remaining_ttl(&make_jwt(now_secs - 10)),
        Some(Duration::ZERO)
    );
    let rem = jwt_remaining_ttl(&make_jwt(now_secs + 120)).expect("future jwt ttl");
    assert!(rem > Duration::from_secs(60) && rem <= Duration::from_secs(120));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn client_graceful_fallback_when_daemon_socket_absent_or_stopped() {
    let tmp = scratch_tempdir("jj-cache-fallback-");
    let token = "fallback-actor".to_string();
    let server = spawn_strict_jj_server(&tmp, vec![token.clone()], None).await;
    let payload = b"graceful fallback payload\n".to_vec();
    let (tree_hex, seeded) = seed_project_tree(
        &server,
        "proj-fb",
        &[("hello.txt".to_string(), payload.clone())],
    )
    .await;
    let blob_oid = seeded[0].1.clone();

    // 1. Daemon socket absent -> CacheClient transparently falls back to direct upstream jj-server.
    let missing_sock = tmp.path().join("does-not-exist.sock");
    let client_absent =
        CacheClient::new(Some(missing_sock), server.data_endpoint()).expect("CacheClient::new");
    let tree = client_absent
        .read_tree("proj-fb", &tree_hex, Some(&token))
        .await
        .expect("fallback read_tree");
    assert_eq!(tree.entries.len(), 1);
    let (got, total) = client_absent
        .read_blob("proj-fb", &blob_oid, 0, 0, Some(&token))
        .await
        .expect("fallback read_blob");
    assert_eq!(total, payload.len() as u64);
    assert_eq!(got.as_ref(), payload.as_slice());
    assert_eq!(client_absent.daemon_requests(), 0);
    assert_eq!(client_absent.fallback_requests(), 2);

    // 2. Live daemon -> serves via UDS; non-transport errors (Unauthenticated / NotFound) are NOT
    //    masked;
    // shutting down daemon triggers seamless fallback on subsequent calls!
    let live_sock = tmp.path().join("live.sock");
    let daemon = CacheDaemonHandle::spawn(CacheConfig {
        upstream: server.data_endpoint(),
        socket: live_sock.clone(),
        mem_cache_bytes: 2 * 1024 * 1024,
        disk_cache_dir: tmp.path().join("fb-disk"),
        disk_cache_bytes: 4 * 1024 * 1024,
        auth_cache_ttl_secs: 30,
        ..CacheConfig::default()
    })
    .await
    .expect("spawn live daemon");

    let client = CacheClient::new(Some(live_sock), server.data_endpoint()).unwrap();
    let (got_via_daemon, _) = client
        .read_blob("proj-fb", &blob_oid, 0, 0, Some(&token))
        .await
        .expect("read_blob via live daemon");
    assert_eq!(got_via_daemon.as_ref(), payload.as_slice());
    assert_eq!(client.daemon_requests(), 1);
    assert_eq!(client.fallback_requests(), 0);

    // Auth error from daemon must be returned directly without spurious fallback!
    let auth_err = client
        .read_blob("proj-fb", &blob_oid, 0, 0, Some("bad-token"))
        .await
        .expect_err("bad token must fail");
    assert_eq!(auth_err.code(), Code::Unauthenticated);
    assert_eq!(client.daemon_requests(), 2);
    assert_eq!(client.fallback_requests(), 0);

    // Stop daemon; next read must seamlessly fall back to upstream jj-server.
    daemon.shutdown().await;
    let (got_after_stop, _) = client
        .read_blob("proj-fb", &blob_oid, 0, 0, Some(&token))
        .await
        .expect("fallback read_blob after daemon shutdown");
    assert_eq!(got_after_stop.as_ref(), payload.as_slice());
    assert_eq!(client.fallback_requests(), 1);
}

#[tokio::test]
async fn two_tier_cache_bounded_eviction_and_atomic_sharded_disk_layout() {
    let tmp = scratch_tempdir("jj-cache-tiers-");
    let disk_dir = tmp.path().join("disk");
    // RAM cap = 32 KiB, Disk cap = 64 KiB; each blob = 20 KiB.
    let cache = TwoTierCache::open(32 * 1024, &disk_dir, 64 * 1024).expect("TwoTierCache::open");

    let mut keys = Vec::new();
    let mut payloads = Vec::new();
    for i in 0..5u8 {
        let data = Bytes::from(vec![i + 1; 20 * 1024]);
        let oid = hex::encode(compute_git_blob_hash_with_format(
            ProjectFormat::Sha1,
            &data,
        ));
        let key = CacheKey::blob("proj-tier", &oid);
        cache
            .put(key.clone(), data.clone())
            .await
            .expect("cache put");
        keys.push(key);
        payloads.push(data);
    }

    assert!(cache.mem_used_bytes() <= 32 * 1024);
    assert!(cache.disk_used_bytes() <= 64 * 1024);
    assert!(cache.mem_evictions() >= 4);
    assert!(cache.disk_evictions() >= 2);

    // Newest blob (keys[4]) is in Tier-1 RAM; older retained blob (keys[3]) was evicted from 32 KiB
    // RAM but remains on 64 KiB Disk and promotes back to RAM on read!
    let (b4, tier4) = cache.get(&keys[4]).await.unwrap().expect("keys[4] present");
    assert_eq!(tier4, CacheTier::Memory);
    assert_eq!(b4, payloads[4]);

    let (b3, tier3) = cache
        .get(&keys[3])
        .await
        .unwrap()
        .expect("keys[3] present on disk");
    assert_eq!(tier3, CacheTier::Disk);
    assert_eq!(b3, payloads[3]);

    // Oldest evicted blob (keys[0]) must be gone from both RAM and Disk.
    assert!(cache.get(&keys[0]).await.unwrap().is_none());

    // Cross-project lookup for keys[4].object_id under "proj-other" MUST miss!
    let cross_key = CacheKey::blob("proj-other", &keys[4].object_id);
    assert!(cache.get(&cross_key).await.unwrap().is_none());

    // Verify sharded path exists and zero `.tmp.` files remain.
    let disk_path = cache.object_disk_path(&keys[4]).expect("disk path");
    assert!(disk_path.is_file());
    for entry in std::fs::read_dir(disk_path.parent().unwrap()).unwrap() {
        let name = entry.unwrap().file_name().to_string_lossy().to_string();
        assert!(!name.contains(".tmp."), "stray temp file: {name}");
    }
}

/// Real Tonic Workspaces wrapper around a live `jj-server` that enforces per-project read ACLs
/// (`token-alpha` -> `proj-alpha` only; `token-beta` -> `proj-beta` only), proving that
/// `jj-cache`'s `(token_hash, project_id)` access gate denies `token-beta` on `proj-alpha`'s
/// warm cached objects with `PermissionDenied` and leaks zero cached bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn project_acl_denial_blocks_unauthorized_valid_token_on_warm_cache() {
    use futures::StreamExt as _;
    use jjserver_proto::jjserver::v1::workspaces_client::WorkspacesClient;
    use jjserver_proto::jjserver::v1::workspaces_server::{Workspaces, WorkspacesServer};
    use jjserver_proto::jjserver::v1::{
        CheckoutRequest, CheckoutResponse, CloseWorkspaceRequest, CloseWorkspaceResponse,
        OpenWorkspaceRequest, OpenWorkspaceResponse, QueryRequest, QueryResponse, ReadBlobRequest,
        ReadBlobResponse, ReadTreeRequest, ReadTreeResponse, RunActionsRequest, RunActionsResponse,
        WriteChangesRequest, WriteChangesResponse,
    };
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
    use tonic::transport::{Channel, Endpoint, Server};

    #[derive(Clone)]
    struct ProjectAclEnforcingProxy {
        upstream: WorkspacesClient<Channel>,
    }

    impl ProjectAclEnforcingProxy {
        fn check_acl(
            metadata: &tonic::metadata::MetadataMap,
            project_id: &str,
        ) -> Result<String, tonic::Status> {
            let raw = metadata
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| tonic::Status::unauthenticated("missing token"))?;
            let allowed = match raw.trim() {
                "Bearer token-alpha" => project_id == "proj-alpha",
                "Bearer token-beta" => project_id == "proj-beta",
                _ => return Err(tonic::Status::unauthenticated("unknown token")),
            };
            if !allowed {
                return Err(tonic::Status::permission_denied(format!(
                    "caller not authorized for project {project_id:?}"
                )));
            }
            Ok(raw.trim().to_string())
        }
    }

    #[tonic::async_trait]
    impl Workspaces for ProjectAclEnforcingProxy {
        type ReadBlobStream = ReceiverStream<Result<ReadBlobResponse, tonic::Status>>;

        async fn read_tree(
            &self,
            request: tonic::Request<ReadTreeRequest>,
        ) -> Result<tonic::Response<ReadTreeResponse>, tonic::Status> {
            let auth = Self::check_acl(request.metadata(), &request.get_ref().project_id)?;
            let mut up = tonic::Request::new(request.into_inner());
            up.metadata_mut()
                .insert("authorization", auth.parse().unwrap());
            self.upstream.clone().read_tree(up).await
        }

        async fn read_blob(
            &self,
            request: tonic::Request<ReadBlobRequest>,
        ) -> Result<tonic::Response<Self::ReadBlobStream>, tonic::Status> {
            let auth = Self::check_acl(request.metadata(), &request.get_ref().project_id)?;
            let mut up = tonic::Request::new(request.into_inner());
            up.metadata_mut()
                .insert("authorization", auth.parse().unwrap());
            let mut stream = self.upstream.clone().read_blob(up).await?.into_inner();
            let (tx, rx) = tokio::sync::mpsc::channel(4);
            tokio::spawn(async move {
                while let Some(item) = stream.next().await {
                    if tx.send(item).await.is_err() {
                        break;
                    }
                }
            });
            Ok(tonic::Response::new(ReceiverStream::new(rx)))
        }

        async fn open_workspace(
            &self,
            _request: tonic::Request<OpenWorkspaceRequest>,
        ) -> Result<tonic::Response<OpenWorkspaceResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }
        async fn write_changes(
            &self,
            _request: tonic::Request<WriteChangesRequest>,
        ) -> Result<tonic::Response<WriteChangesResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }
        async fn run_actions(
            &self,
            _request: tonic::Request<RunActionsRequest>,
        ) -> Result<tonic::Response<RunActionsResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }
        async fn query(
            &self,
            _request: tonic::Request<QueryRequest>,
        ) -> Result<tonic::Response<QueryResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }
        async fn checkout(
            &self,
            _request: tonic::Request<CheckoutRequest>,
        ) -> Result<tonic::Response<CheckoutResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }
        async fn close_workspace(
            &self,
            _request: tonic::Request<CloseWorkspaceRequest>,
        ) -> Result<tonic::Response<CloseWorkspaceResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }
    }

    let tmp = scratch_tempdir("jj-cache-acl-");
    let server = spawn_strict_jj_server(
        &tmp,
        vec!["token-alpha".to_string(), "token-beta".to_string()],
        None,
    )
    .await;
    let secret = b"ALPHA-ACL-PROTECTED-BLOB\n".to_vec();
    let (tree_alpha, seeded_alpha) = seed_project_tree(
        &server,
        "proj-alpha",
        &[("acl.txt".to_string(), secret.clone())],
    )
    .await;
    let oid_alpha = seeded_alpha[0].1.clone();
    let _ = seed_project_tree(
        &server,
        "proj-beta",
        &[("b.txt".to_string(), b"beta\n".to_vec())],
    )
    .await;

    let up_ch = Endpoint::from_shared(server.data_endpoint())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let acl_addr = listener.local_addr().unwrap();
    let acl_task = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(WorkspacesServer::new(ProjectAclEnforcingProxy {
                upstream: WorkspacesClient::new(up_ch),
            }))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });

    let sock = tmp.path().join("acl.sock");
    let daemon = CacheDaemonHandle::spawn(CacheConfig {
        upstream: format!("http://{acl_addr}"),
        socket: sock.clone(),
        mem_cache_bytes: 4 * 1024 * 1024,
        disk_cache_dir: tmp.path().join("acl-disk"),
        disk_cache_bytes: 8 * 1024 * 1024,
        auth_cache_ttl_secs: 30,
        ..CacheConfig::default()
    })
    .await
    .expect("spawn acl daemon");

    let client = CacheClient::new(Some(sock), format!("http://{acl_addr}")).unwrap();

    // Warm proj-alpha tree + blob using authorized token-alpha.
    let _ = client
        .read_tree("proj-alpha", &tree_alpha, Some("token-alpha"))
        .await
        .expect("token-alpha read_tree");
    let (got, _) = client
        .read_blob("proj-alpha", &oid_alpha, 0, 0, Some("token-alpha"))
        .await
        .expect("token-alpha read_blob");
    assert_eq!(got.as_ref(), secret.as_slice());

    // Valid authenticated token-beta requesting warm proj-alpha MUST get PermissionDenied (0 bytes
    // leaked)!
    let denied_blob = client
        .read_blob("proj-alpha", &oid_alpha, 0, 0, Some("token-beta"))
        .await
        .expect_err("token-beta must be denied warm proj-alpha blob");
    assert_eq!(denied_blob.code(), Code::PermissionDenied);

    let denied_tree = client
        .read_tree("proj-alpha", &tree_alpha, Some("token-beta"))
        .await
        .expect_err("token-beta must be denied warm proj-alpha tree");
    assert_eq!(denied_tree.code(), Code::PermissionDenied);

    // token-alpha requesting proj-beta must ALSO get PermissionDenied (auth grant is
    // project-scoped!).
    let denied_cross = client
        .read_blob("proj-beta", &oid_alpha, 0, 0, Some("token-alpha"))
        .await
        .expect_err("token-alpha must be denied proj-beta");
    assert_eq!(denied_cross.code(), Code::PermissionDenied);

    daemon.shutdown().await;
    acl_task.abort();
}
