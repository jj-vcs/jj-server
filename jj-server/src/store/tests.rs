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

use std::collections::{HashMap, HashSet};
use std::net::TcpListener as StdTcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Bytes as AxumBytes;
use axum::extract::{Path as AxumPath, State as AxumState};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::routing::put;
use axum::Router;
use bytes::Bytes;
use chrono::{NaiveDateTime, TimeZone as _, Utc};
use jj_lib::backend::CommitId;
use jj_lib::ref_name::RefName;
use jjserver_proto::commit_store::backend::{
    self as pb_backend, tree_value, Commit as ProtoCommit, Signature as ProtoSignature,
    Timestamp as ProtoTimestamp, TreeEntry as ProtoTreeEntry, TreeValue as ProtoTreeValue,
};
use jjserver_proto::commit_store::op_store::{
    Operation as ProtoOperation, OperationMetadata as ProtoOperationMetadata,
    RefTarget as ProtoRefTarget, RefTargetTerm, View as ProtoView,
};
use parking_lot::Mutex;
use sha2::{Digest as _, Sha256};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::Barrier;
use tokio::task::JoinHandle;
use tokio_postgres::{IsolationLevel, NoTls};

use crate::config::{ServerConfig, StoreBackendKind};
use crate::error_util::StoreError;
use crate::hash_utils::{
    compute_content_sha256, compute_git_blob_hash_with_format, compute_git_symlink_hash,
    compute_repo_key, compute_wc_key, empty_tree_id_bytes, hash_operation, hash_view,
    root_commit_id_bytes, serialize_and_hash_git_commit, serialize_and_hash_git_tree,
    ROOT_OPERATION_ID_BYTES,
};
use crate::jj_engine::{load_and_reconcile_repo_at_head, CommitWriteAttribution};
use crate::metrics::MetricsRegistry;
use crate::store::cache::{ObjectCache, DEFAULT_OBJECT_CACHE_MAX_BYTES};
use crate::store::postgres::{
    create_pg_pool, render_migration_sql, PostgresStore, MIGRATION_0001_INIT_SQL,
    MIGRATION_0002_GRAPH_EDGES_SQL,
};
use crate::store::s3::{blob_object_key, sign_s3_request};
use crate::store::{build_stores, load_repo_merging_sibling_op_heads, run_migrations};
use crate::traits::{
    CasMirrorService, CommitExtras, MirrorTreeStats, ObjectStore, PendingWcChange, ProjectFormat,
    WcChangeKind, WcStateRecord,
};

const TEST_ACCESS_KEY: &str = "test-access-key";
const TEST_SECRET_KEY: &str = "test-secret-key";

fn scratch_base_dir() -> PathBuf {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let candidate = std::env::temp_dir();
    let base = if candidate.is_absolute() && !candidate.starts_with(&manifest_dir) {
        candidate.join("jj-server-tmp-wp2-2")
    } else {
        PathBuf::from("/tmp/jj-server-tmp-wp2-2")
    };
    std::fs::create_dir_all(&base).expect("create scratch base dir");
    base
}

fn pg_bin(name: &str) -> PathBuf {
    if let Ok(dir) = std::env::var("PG17_BIN_DIR") {
        let trimmed = dir.trim();
        if !trimmed.is_empty() {
            let candidate = Path::new(trimmed).join(name);
            if candidate.exists() {
                return candidate;
            }
        }
    }
    for dir in ["/usr/lib/postgresql/17/bin", "/usr/lib/postgresql/16/bin"] {
        let candidate = Path::new(dir).join(name);
        if candidate.exists() {
            return candidate;
        }
    }
    if let Some(path_os) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_os) {
            let candidate = dir.join(name);
            if candidate.exists() {
                return candidate;
            }
        }
    }
    PathBuf::from(name)
}

fn allocate_ephemeral_port() -> u16 {
    let listener = StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("local_addr").port()
}

/// Isolated local PostgreSQL 17.12 server rooted inside `$TMPDIR`.
struct LocalPg17 {
    _tmp: TempDir,
    pgdata: PathBuf,
    port: u16,
}

impl LocalPg17 {
    async fn start() -> Self {
        let tmp = tempfile::Builder::new()
            .prefix("jj-pg17-")
            .tempdir_in(scratch_base_dir())
            .expect("create pg17 tempdir");
        let pgdata = tmp.path().join("data");
        let sockdir = tmp.path().join("sock");
        let logfile = tmp.path().join("postgres.log");
        std::fs::create_dir_all(&sockdir).expect("mkdir sockdir");

        let init_out = Command::new(pg_bin("initdb"))
            .arg("-D")
            .arg(&pgdata)
            .arg("-U")
            .arg("postgres")
            .arg("-A")
            .arg("trust")
            .arg("--encoding=UTF8")
            .arg("--no-locale")
            .arg("--no-sync")
            .output()
            .expect("invoke initdb");
        assert!(
            init_out.status.success(),
            "initdb failed: {}",
            String::from_utf8_lossy(&init_out.stderr)
        );

        let port = allocate_ephemeral_port();
        let conf_append = format!(
            "\nlisten_addresses = '127.0.0.1'\nport = {port}\nmax_connections = 120\nunix_socket_directories = '{}'\nfsync = off\nsynchronous_commit = off\nfull_page_writes = off\n",
            sockdir.display()
        );
        use std::io::Write as _;
        std::fs::OpenOptions::new()
            .append(true)
            .open(pgdata.join("postgresql.conf"))
            .expect("open postgresql.conf")
            .write_all(conf_append.as_bytes())
            .expect("append postgresql.conf");

        let start_out = Command::new(pg_bin("pg_ctl"))
            .arg("-D")
            .arg(&pgdata)
            .arg("-l")
            .arg(&logfile)
            .arg("-w")
            .arg("start")
            .output()
            .expect("invoke pg_ctl start");
        if !start_out.status.success() {
            let log_body = std::fs::read_to_string(&logfile).unwrap_or_default();
            panic!(
                "pg_ctl start failed: {}\nlog:\n{log_body}",
                String::from_utf8_lossy(&start_out.stderr)
            );
        }

        let admin_dsn = format!("postgres://postgres@127.0.0.1:{port}/postgres");
        let (client, conn) = tokio_postgres::connect(&admin_dsn, NoTls)
            .await
            .expect("connect admin postgres");
        tokio::spawn(async move {
            let _ = conn.await;
        });
        client
            .batch_execute("CREATE DATABASE jjserver;")
            .await
            .expect("CREATE DATABASE jjserver");

        Self {
            _tmp: tmp,
            pgdata,
            port,
        }
    }

    fn dsn(&self) -> String {
        format!("postgres://postgres@127.0.0.1:{}/jjserver", self.port)
    }
}

impl Drop for LocalPg17 {
    fn drop(&mut self) {
        let _ = Command::new(pg_bin("pg_ctl"))
            .arg("-D")
            .arg(&self.pgdata)
            .arg("-m")
            .arg("immediate")
            .arg("-w")
            .arg("stop")
            .output();
    }
}

type PutHookFn = Arc<dyn Fn(&str, usize) + Send + Sync>;

#[derive(Clone)]
struct MockS3State {
    storage_dir: PathBuf,
    put_count: Arc<AtomicUsize>,
    get_count: Arc<AtomicUsize>,
    head_count: Arc<AtomicUsize>,
    fail_puts: Arc<AtomicBool>,
    put_hook: Arc<Mutex<Option<PutHookFn>>>,
}

/// In-process `axum` S3 HTTP mock server backed by `$TMPDIR` that cryptographically verifies
/// AWS SigV4 (`AWS4-HMAC-SHA256`) path-style `PUT` / `GET` / `HEAD` requests.
struct MockS3Server {
    _tmp: TempDir,
    endpoint: String,
    state: MockS3State,
    task: JoinHandle<()>,
}

fn verify_incoming_sigv4(
    method: &Method,
    uri_path: &str,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<(), (StatusCode, String)> {
    let host = headers
        .get(http::header::HOST)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| (StatusCode::BAD_REQUEST, "missing Host header".into()))?;
    let content_sha = headers
        .get("x-amz-content-sha256")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| {
            (
                StatusCode::BAD_REQUEST,
                "missing x-amz-content-sha256".into(),
            )
        })?;
    let amz_date = headers
        .get("x-amz-date")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| (StatusCode::BAD_REQUEST, "missing x-amz-date".into()))?;
    let auth = headers
        .get(http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| (StatusCode::FORBIDDEN, "missing Authorization header".into()))?;

    let actual_body_sha = hex::encode(Sha256::digest(body));
    if content_sha != actual_body_sha {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("x-amz-content-sha256 {content_sha} != body sha256 {actual_body_sha}"),
        ));
    }

    let naive = NaiveDateTime::parse_from_str(amz_date, "%Y%m%dT%H%M%SZ").map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            format!("invalid x-amz-date {amz_date:?}: {e}"),
        )
    })?;
    let parsed_dt = Utc.from_utc_datetime(&naive);

    let (expected_auth, _, _) = sign_s3_request(
        method,
        uri_path,
        "",
        host,
        content_sha,
        TEST_ACCESS_KEY,
        TEST_SECRET_KEY,
        parsed_dt,
    );
    if auth != expected_auth {
        return Err((
            StatusCode::FORBIDDEN,
            format!("SigV4 mismatch: got {auth:?}, expected {expected_auth:?}"),
        ));
    }
    Ok(())
}

impl MockS3Server {
    async fn start() -> Self {
        let tmp = tempfile::Builder::new()
            .prefix("jj-s3-mock-")
            .tempdir_in(scratch_base_dir())
            .expect("create s3 tempdir");
        let storage_dir = tmp.path().join("objects");
        std::fs::create_dir_all(&storage_dir).expect("mkdir s3 objects");

        let state = MockS3State {
            storage_dir,
            put_count: Arc::new(AtomicUsize::new(0)),
            get_count: Arc::new(AtomicUsize::new(0)),
            head_count: Arc::new(AtomicUsize::new(0)),
            fail_puts: Arc::new(AtomicBool::new(false)),
            put_hook: Arc::new(Mutex::new(None)),
        };

        let app = Router::new()
            .route(
                "/:bucket/*key",
                put(handle_s3_put).get(handle_s3_get).head(handle_s3_head),
            )
            .with_state(state.clone());

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock s3");
        let addr = listener.local_addr().expect("s3 local_addr");
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        Self {
            _tmp: tmp,
            endpoint: format!("http://{addr}"),
            state,
            task,
        }
    }

    fn put_count(&self) -> usize {
        self.state.put_count.load(Ordering::SeqCst)
    }

    fn get_count(&self) -> usize {
        self.state.get_count.load(Ordering::SeqCst)
    }

    fn head_count(&self) -> usize {
        self.state.head_count.load(Ordering::SeqCst)
    }
}

impl Drop for MockS3Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn handle_s3_put(
    AxumState(state): AxumState<MockS3State>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
    headers: HeaderMap,
    body: AxumBytes,
) -> Result<StatusCode, (StatusCode, String)> {
    let uri_path = format!("/{bucket}/{key}");
    verify_incoming_sigv4(&Method::PUT, &uri_path, &headers, &body)?;

    if state.fail_puts.load(Ordering::SeqCst) {
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            "simulated S3 PUT outage".into(),
        ));
    }

    let hook_opt = state.put_hook.lock().clone();
    if let Some(hook) = hook_opt {
        let key_clone = key.clone();
        let len = body.len();
        tokio::task::spawn_blocking(move || hook(&key_clone, len))
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    }

    let dest = state.storage_dir.join(&bucket).join(&key);
    if let Some(parent) = dest.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    }
    std::fs::write(&dest, &body).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    state.put_count.fetch_add(1, Ordering::SeqCst);
    Ok(StatusCode::OK)
}

async fn handle_s3_get(
    AxumState(state): AxumState<MockS3State>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
    headers: HeaderMap,
) -> Result<(StatusCode, Vec<u8>), (StatusCode, String)> {
    let uri_path = format!("/{bucket}/{key}");
    verify_incoming_sigv4(&Method::GET, &uri_path, &headers, b"")?;
    state.get_count.fetch_add(1, Ordering::SeqCst);

    let path = state.storage_dir.join(&bucket).join(&key);
    match std::fs::read(&path) {
        Ok(bytes) => Ok((StatusCode::OK, bytes)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            Err((StatusCode::NOT_FOUND, "NoSuchKey".into()))
        }
        Err(e) => Err((StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
    }
}

async fn handle_s3_head(
    AxumState(state): AxumState<MockS3State>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
    headers: HeaderMap,
) -> Result<StatusCode, (StatusCode, String)> {
    let uri_path = format!("/{bucket}/{key}");
    verify_incoming_sigv4(&Method::HEAD, &uri_path, &headers, b"")?;
    state.head_count.fetch_add(1, Ordering::SeqCst);

    let path = state.storage_dir.join(&bucket).join(&key);
    if path.exists() {
        Ok(StatusCode::OK)
    } else {
        Err((StatusCode::NOT_FOUND, "NoSuchKey".into()))
    }
}

type EnqueueCallback = Arc<dyn Fn([u8; 32], usize) + Send + Sync>;

#[derive(Default)]
struct RecordingCasMirror {
    enqueued: Mutex<Vec<([u8; 32], Bytes)>>,
    on_enqueue: Mutex<Option<EnqueueCallback>>,
}

#[async_trait]
impl CasMirrorService for RecordingCasMirror {
    fn enqueue_blob(&self, sha256: [u8; 32], content: Bytes) {
        if let Some(cb) = self.on_enqueue.lock().clone() {
            cb(sha256, content.len());
        }
        self.enqueued.lock().push((sha256, content));
    }

    async fn mirror_tree(
        &self,
        _project_id: &str,
        _commit_id_hex: &str,
        _object_store: &dyn ObjectStore,
    ) -> Result<MirrorTreeStats, tonic::Status> {
        Ok(MirrorTreeStats::default())
    }
}

fn build_pg_server_config(dsn: &str, s3_endpoint: &str) -> ServerConfig {
    ServerConfig {
        store_backend: StoreBackendKind::Postgres,
        database_url: Some(dsn.to_string()),
        db_driver: "postgres".to_string(),
        db_table_prefix: "cc_".to_string(),
        db_max_conns: 40,
        blob_store_endpoint: s3_endpoint.to_string(),
        blob_store_bucket: "jjserver-blobs".to_string(),
        blob_inline_threshold_bytes: 16384,
        minio_access_key: TEST_ACCESS_KEY.to_string(),
        minio_secret_key: TEST_SECRET_KEY.to_string(),
        object_cache_max_bytes: DEFAULT_OBJECT_CACHE_MAX_BYTES,
        ..ServerConfig::default()
    }
}

#[tokio::test]
async fn wp2_2_portable_ddl_validation_and_idempotent_migrations() {
    // 1. Static portability audit of 0001_init.sql and 0002_graph_edges.sql (PostgreSQL 17 +
    //    Spanner PG dialect).
    for (name, sql) in [
        ("migrations/0001_init.sql", MIGRATION_0001_INIT_SQL),
        (
            "migrations/0002_graph_edges.sql",
            MIGRATION_0002_GRAPH_EDGES_SQL,
        ),
    ] {
        let upper = sql.to_ascii_uppercase();
        for forbidden in [
            "DEFAULT",
            "SERIAL",
            "BIGSERIAL",
            "SMALLSERIAL",
            "SEQUENCE",
            "TRIGGER",
            "ARRAY",
            "[]",
        ] {
            assert!(
                !upper.contains(forbidden),
                "non-portable SQL token {forbidden:?} found in {name}"
            );
        }
    }

    let expected_tables = [
        "projects",
        "repos",
        "objects",
        "commit_extras",
        "operations",
        "views",
        "op_heads",
        "workspaces",
        "wc_state",
        "wc_changes",
    ];
    for tbl in expected_tables {
        assert!(
            MIGRATION_0001_INIT_SQL.contains(&format!("CREATE TABLE IF NOT EXISTS cc_{tbl}")),
            "missing CREATE TABLE IF NOT EXISTS cc_{tbl} in 0001_init.sql"
        );
    }
    let graph_edge_tables = ["commit_parents", "tree_edges"];
    for tbl in graph_edge_tables {
        assert!(
            MIGRATION_0002_GRAPH_EDGES_SQL
                .contains(&format!("CREATE TABLE IF NOT EXISTS cc_{tbl}")),
            "missing CREATE TABLE IF NOT EXISTS cc_{tbl} in 0002_graph_edges.sql"
        );
    }

    // 2. Execute against real PostgreSQL 17.12 and verify idempotence + custom prefix support.
    let pg = LocalPg17::start().await;
    let cfg = build_pg_server_config(&pg.dsn(), "http://127.0.0.1:9000");

    let v1 = run_migrations(&cfg).await.expect("first run_migrations");
    assert_eq!(v1, "0002_graph_edges");
    // Re-running must be 100% idempotent.
    let v2 = run_migrations(&cfg).await.expect("second run_migrations");
    assert_eq!(v2, "0002_graph_edges");

    // Custom table prefix (`sp_`) must render and apply cleanly too.
    let mut custom_cfg = cfg.clone();
    custom_cfg.db_table_prefix = "sp_".to_string();
    assert!(render_migration_sql("sp_")
        .unwrap()
        .contains("CREATE TABLE IF NOT EXISTS sp_wc_changes"));
    assert!(render_migration_sql("sp_")
        .unwrap()
        .contains("CREATE TABLE IF NOT EXISTS sp_commit_parents"));
    run_migrations(&custom_cfg)
        .await
        .expect("custom prefix run_migrations");

    let pool = create_pg_pool(&pg.dsn(), 4).expect("pool");
    let client = pool.get().await.expect("client");

    for prefix in ["cc_", "sp_"] {
        for base in expected_tables.iter().chain(graph_edge_tables.iter()) {
            let table_name = format!("{prefix}{base}");
            let exists_row = client
                .query_one(
                    "SELECT COUNT(*) FROM information_schema.tables \
                     WHERE table_schema = 'public' AND table_name = $1",
                    &[&table_name],
                )
                .await
                .expect("query information_schema.tables");
            assert_eq!(
                exists_row.get::<_, i64>(0),
                1,
                "expected table {table_name} to exist"
            );

            // Verify zero DEFAULT clauses in live catalog.
            let defaults_row = client
                .query_one(
                    "SELECT COUNT(*) FROM information_schema.columns \
                     WHERE table_schema = 'public' AND table_name = $1 AND column_default IS NOT NULL",
                    &[&table_name],
                )
                .await
                .expect("query column_default");
            assert_eq!(
                defaults_row.get::<_, i64>(0),
                0,
                "table {table_name} must have zero column defaults"
            );
        }
    }

    // Verify exact 5-column portable DDL for cc_wc_changes.
    let wc_cols = client
        .query(
            "SELECT column_name FROM information_schema.columns \
             WHERE table_schema = 'public' AND table_name = 'cc_wc_changes' \
             ORDER BY ordinal_position ASC",
            &[],
        )
        .await
        .expect("query cc_wc_changes columns");
    let col_names: Vec<String> = wc_cols.into_iter().map(|r| r.get(0)).collect();
    assert_eq!(
        col_names,
        vec!["wc_key", "path", "seq", "kind", "object_id"]
    );
}

#[tokio::test]
async fn wp2_2_inline_vs_minio_s3_spill_write_before_publish_and_object_sha256() {
    let pg = LocalPg17::start().await;
    let s3 = MockS3Server::start().await;
    let cfg = build_pg_server_config(&pg.dsn(), &s3.endpoint);
    run_migrations(&cfg).await.expect("run_migrations");

    let cas_mirror = Arc::new(RecordingCasMirror::default());
    let metrics = MetricsRegistry::new();
    let stores = build_stores(&cfg, cas_mirror.clone(), metrics.clone())
        .await
        .expect("build_stores");

    let (proj, created) = stores
        .objects
        .register_project("proj-blobs", ProjectFormat::Sha1)
        .await
        .expect("register_project");
    assert!(created);
    assert_eq!(proj.object_format, ProjectFormat::Sha1);

    // 1. Inline blob at exact 16 KiB threshold (16384 bytes): stored inline in git_bytes, 0 S3
    //    PUTs.
    let inline_data: Vec<u8> = (0..16384).map(|i| (i % 251) as u8).collect();
    let inline_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &inline_data);
    let inline_sha256 = compute_content_sha256(&inline_data);

    stores
        .objects
        .put_blob("proj-blobs", &inline_oid, &inline_data, inline_sha256)
        .await
        .expect("put inline blob");
    assert_eq!(s3.put_count(), 0, "inline <=16KiB blob must not hit S3");
    assert_eq!(cas_mirror.enqueued.lock().len(), 1);
    assert_eq!(cas_mirror.enqueued.lock()[0].0, inline_sha256);

    // 2. Spilled blob > 16 KiB (64 KiB = 65536 bytes): prove strict write-before-publish ordering!
    let spill_data: Vec<u8> = (0..65536).map(|i| ((i * 7 + 3) % 253) as u8).collect();
    let spill_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &spill_data);
    let spill_sha256 = compute_content_sha256(&spill_data);
    let expected_s3_key = blob_object_key(&spill_sha256);

    let dsn_for_hook = pg.dsn();
    let spill_oid_for_hook = spill_oid.clone();
    let saw_zero_sql_rows_during_s3_put = Arc::new(AtomicBool::new(false));
    let saw_flag_clone = saw_zero_sql_rows_during_s3_put.clone();
    *s3.state.put_hook.lock() = Some(Arc::new(move |key: &str, len: usize| {
        assert_eq!(len, 65536);
        assert!(key.starts_with("blobs/"));
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("hook runtime");
        let row_count: i64 = rt.block_on(async {
            let (cli, conn) = tokio_postgres::connect(&dsn_for_hook, NoTls)
                .await
                .expect("hook pg connect");
            tokio::spawn(async move {
                let _ = conn.await;
            });
            cli.query_one(
                "SELECT COUNT(*) FROM cc_objects WHERE project_id = 'proj-blobs' AND object_id = $1",
                &[&spill_oid_for_hook.as_slice()],
            )
            .await
            .expect("hook query")
            .get(0)
        });
        assert_eq!(
            row_count, 0,
            "write-before-publish violated: cc_objects row existed BEFORE S3 PUT completed!"
        );
        saw_flag_clone.store(true, Ordering::SeqCst);
    }));

    // Also verify CAS enqueue sees the committed SQL row!
    let dsn_for_cas = pg.dsn();
    let spill_oid_for_cas = spill_oid.clone();
    let cas_saw_committed_sql = Arc::new(AtomicBool::new(false));
    let cas_flag_clone = cas_saw_committed_sql.clone();
    *cas_mirror.on_enqueue.lock() = Some(Arc::new(move |sha, len| {
        if len == 65536 {
            let oid_clone = spill_oid_for_cas.clone();
            let dsn_clone = dsn_for_cas.clone();
            let flag = cas_flag_clone.clone();
            std::thread::spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                let count: i64 = rt.block_on(async {
                    let (cli, conn) = tokio_postgres::connect(&dsn_clone, NoTls).await.unwrap();
                    tokio::spawn(async move {
                        let _ = conn.await;
                    });
                    cli.query_one(
                        "SELECT COUNT(*) FROM cc_objects WHERE project_id = 'proj-blobs' AND object_id = $1 AND sha256 = $2",
                        &[&oid_clone.as_slice(), &&sha[..]],
                    )
                    .await
                    .unwrap()
                    .get(0)
                });
                assert_eq!(count, 1, "CAS mirror enqueued before SQL tx committed!");
                flag.store(true, Ordering::SeqCst);
            })
            .join()
            .unwrap();
        }
    }));

    stores
        .objects
        .put_blob("proj-blobs", &spill_oid, &spill_data, spill_sha256)
        .await
        .expect("put 64KiB spilled blob");

    *s3.state.put_hook.lock() = None;
    *cas_mirror.on_enqueue.lock() = None;

    assert!(saw_zero_sql_rows_during_s3_put.load(Ordering::SeqCst));
    assert!(cas_saw_committed_sql.load(Ordering::SeqCst));
    assert_eq!(s3.put_count(), 1);
    assert_eq!(cas_mirror.enqueued.lock().len(), 2);

    // 3. Verify S3 failure aborts before publishing SQL row or enqueuing to CAS.
    s3.state.fail_puts.store(true, Ordering::SeqCst);
    let failed_data = vec![0xABu8; 32768];
    let failed_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &failed_data);
    let failed_sha = compute_content_sha256(&failed_data);
    let err = stores
        .objects
        .put_blob("proj-blobs", &failed_oid, &failed_data, failed_sha)
        .await
        .expect_err("S3 outage must fail put_blob");
    assert!(err.to_string().contains("S3 PUT"));
    assert_eq!(
        cas_mirror.enqueued.lock().len(),
        2,
        "failed S3 PUT must not enqueue blob to CAS"
    );
    s3.state.fail_puts.store(false, Ordering::SeqCst);

    // 4. Cold-cache verification from a fresh PostgresStore replica + HEAD check.
    let cold_pg_store =
        PostgresStore::from_config(&cfg, cas_mirror.clone(), MetricsRegistry::new())
            .expect("cold PostgresStore");
    assert!(
        cold_pg_store
            .blob_store()
            .head_object(&expected_s3_key)
            .await
            .expect("S3 HEAD"),
        "spilled object must exist at {expected_s3_key}"
    );
    assert_eq!(s3.head_count(), 1);

    let cold_stores = cold_pg_store.into_stores();
    assert_eq!(
        cold_stores
            .objects
            .get_blob("proj-blobs", &failed_oid)
            .await
            .unwrap(),
        None,
        "uncommitted failed blob must not exist in SQL"
    );

    // get_blob_digest reads sha256 + size_bytes from SQL without fetching S3 body!
    let (digest, sz) = cold_stores
        .objects
        .get_blob_digest("proj-blobs", &spill_oid)
        .await
        .expect("get_blob_digest")
        .expect("digest present");
    assert_eq!(digest, spill_sha256);
    assert_eq!(sz, 65536);
    assert_eq!(s3.get_count(), 0);

    let fetched_inline = cold_stores
        .objects
        .get_blob("proj-blobs", &inline_oid)
        .await
        .expect("get inline")
        .expect("inline present");
    assert_eq!(fetched_inline.as_ref(), inline_data.as_slice());
    assert_eq!(s3.get_count(), 0);

    let fetched_spill = cold_stores
        .objects
        .get_blob("proj-blobs", &spill_oid)
        .await
        .expect("get spill")
        .expect("spill present");
    assert_eq!(fetched_spill.as_ref(), spill_data.as_slice());
    assert_eq!(s3.get_count(), 1);

    // 5. Write symlink, tree, and commit; verify cc_objects.sha256 is populated ONLY for 'blob'
    // and NULL for 'symlink', 'tree', and 'commit'.
    let sym_target = "../shared/config.toml";
    let sym_oid = compute_git_symlink_hash(ProjectFormat::Sha1, sym_target);
    stores
        .objects
        .put_symlink("proj-blobs", &sym_oid, sym_target)
        .await
        .expect("put_symlink");
    assert_eq!(
        cold_stores
            .objects
            .get_symlink("proj-blobs", &sym_oid)
            .await
            .unwrap()
            .as_deref(),
        Some(sym_target)
    );

    let tree_entries = vec![
        ProtoTreeEntry {
            name: "inline.bin".to_string(),
            value: Some(ProtoTreeValue {
                value: Some(tree_value::Value::File(pb_backend::File {
                    id: inline_oid.clone(),
                    executable: false,
                    copy_id: Vec::new(),
                })),
            }),
        },
        ProtoTreeEntry {
            name: "spill.bin".to_string(),
            value: Some(ProtoTreeValue {
                value: Some(tree_value::Value::File(pb_backend::File {
                    id: spill_oid.clone(),
                    executable: true,
                    copy_id: Vec::new(),
                })),
            }),
        },
        ProtoTreeEntry {
            name: "link.toml".to_string(),
            value: Some(ProtoTreeValue {
                value: Some(tree_value::Value::SymlinkId(sym_oid.clone())),
            }),
        },
    ];
    let (git_tree_bytes, tree_oid) =
        serialize_and_hash_git_tree(ProjectFormat::Sha1, &tree_entries).unwrap();
    stores
        .objects
        .put_tree("proj-blobs", &tree_oid, &git_tree_bytes, &tree_entries)
        .await
        .expect("put_tree");
    let read_entries = cold_stores
        .objects
        .get_tree("proj-blobs", &tree_oid)
        .await
        .expect("get_tree")
        .expect("tree present");
    assert_eq!(read_entries.len(), 3);

    let mut commit_proto = ProtoCommit {
        commit_id: Vec::new(),
        change_id: vec![0x11u8; 16],
        parent_commit_ids: vec![root_commit_id_bytes(ProjectFormat::Sha1)],
        root_tree_id: vec![tree_oid.clone()],
        description: "test commit\n".to_string(),
        author: Some(ProtoSignature {
            name: "Actor".to_string(),
            email: "actor@ate.local".to_string(),
            timestamp: Some(ProtoTimestamp {
                millis_since_epoch: 1_700_000_000_000,
                tz_offset: 0,
            }),
        }),
        committer: Some(ProtoSignature {
            name: "Actor".to_string(),
            email: "actor@ate.local".to_string(),
            timestamp: Some(ProtoTimestamp {
                millis_since_epoch: 1_700_000_000_000,
                tz_offset: 0,
            }),
        }),
        predecessors: Vec::new(),
        conflict_labels: Vec::new(),
        secure_sig: None,
    };
    let (git_commit_bytes, commit_oid) =
        serialize_and_hash_git_commit(ProjectFormat::Sha1, &commit_proto).unwrap();
    commit_proto.commit_id = commit_oid.clone();
    let extras = CommitExtras {
        project_id: "proj-blobs".to_string(),
        commit_id: commit_oid.clone(),
        change_id: vec![0x11u8; 16],
        commit_proto: commit_proto.clone(),
        author_repo_id: "repo-a1".to_string(),
        actor_sub: Some("actor/ns/a1".to_string()),
        actor_uid: Some("uid-123".to_string()),
        created_at_unix_ms: 1_700_000_000_000,
    };
    stores
        .objects
        .put_commit("proj-blobs", &commit_oid, &git_commit_bytes, &extras)
        .await
        .expect("put_commit");
    assert_eq!(
        cold_stores
            .objects
            .count_commits(Some("proj-blobs"))
            .await
            .unwrap(),
        1
    );
    let read_extras = cold_stores
        .objects
        .get_commit_extras("proj-blobs", &commit_oid)
        .await
        .unwrap()
        .expect("commit_extras present");
    assert_eq!(read_extras.actor_sub.as_deref(), Some("actor/ns/a1"));
    assert_eq!(read_extras.actor_uid.as_deref(), Some("uid-123"));

    // Inspect raw SQL rows to verify git_bytes, blob_key, and sha256 nullability per kind!
    let pool = create_pg_pool(&pg.dsn(), 2).unwrap();
    let client = pool.get().await.unwrap();
    let rows = client
        .query(
            "SELECT object_id, kind, git_bytes IS NOT NULL, blob_key, sha256 \
             FROM cc_objects WHERE project_id = 'proj-blobs'",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 5);
    for r in rows {
        let oid: Vec<u8> = r.get(0);
        let kind: String = r.get(1);
        let has_git_bytes: bool = r.get(2);
        let blob_key: Option<String> = r.get(3);
        let sha256_col: Option<Vec<u8>> = r.get(4);

        match kind.as_str() {
            "blob" if oid == inline_oid => {
                assert!(has_git_bytes);
                assert!(blob_key.is_none());
                assert_eq!(sha256_col.as_deref(), Some(&inline_sha256[..]));
            }
            "blob" if oid == spill_oid => {
                assert!(!has_git_bytes);
                assert_eq!(blob_key.as_deref(), Some(expected_s3_key.as_str()));
                assert_eq!(sha256_col.as_deref(), Some(&spill_sha256[..]));
            }
            "symlink" | "tree" | "commit" => {
                assert!(has_git_bytes);
                assert!(blob_key.is_none());
                assert!(
                    sha256_col.is_none(),
                    "cc_objects.sha256 MUST be NULL for kind={kind}"
                );
            }
            other => panic!("unexpected row kind={other}"),
        }
    }
}

#[tokio::test]
async fn wp2_2_lru_object_cache_2gib_default_and_byte_cap_eviction() {
    assert_eq!(DEFAULT_OBJECT_CACHE_MAX_BYTES, 2 * 1024 * 1024 * 1024);
    assert_eq!(
        ServerConfig::default().object_cache_max_bytes,
        2 * 1024 * 1024 * 1024
    );
    assert_eq!(ObjectCache::default().max_bytes(), 2 * 1024 * 1024 * 1024);

    let pg = LocalPg17::start().await;
    let s3 = MockS3Server::start().await;
    let mut cfg = build_pg_server_config(&pg.dsn(), &s3.endpoint);
    // Cap each of the 64 LRU shards to 64 KiB (65,536 bytes; total 4 MiB); each spilled blob below
    // is 20 KiB (20,480 bytes > 16 KiB) plus ENTRY_OVERHEAD_BYTES + key byte lengths (20,764 B).
    let shard_budget = 64 * 1024;
    cfg.object_cache_max_bytes = crate::store::cache::NUM_CACHE_SHARDS * shard_budget;
    run_migrations(&cfg).await.expect("run_migrations");

    let cas_mirror = Arc::new(RecordingCasMirror::default());
    let pg_store = PostgresStore::from_config(&cfg, cas_mirror, MetricsRegistry::new())
        .expect("PostgresStore");
    pg_store
        .register_project("proj-lru", ProjectFormat::Sha1)
        .await
        .expect("register_project");

    let blob_shard = |project_id: &str, oid: &[u8]| -> usize {
        let mut h: u64 = 14_695_981_039_346_656_037;
        for &b in std::iter::once(&1u8)
            .chain(project_id.as_bytes())
            .chain(std::iter::once(&0u8))
            .chain(oid)
        {
            h = (h ^ u64::from(b)).wrapping_mul(1_099_511_628_211);
        }
        (h & (crate::store::cache::NUM_CACHE_SHARDS as u64 - 1)) as usize
    };
    let mut same_shard_blobs: Vec<(Vec<u8>, Vec<u8>, [u8; 32])> = Vec::with_capacity(4);
    for seed in 0u32..10_000 {
        let mut data: Vec<u8> = (0..20480)
            .map(|i| (seed as u8).wrapping_add((i % 251) as u8))
            .collect();
        data[..4].copy_from_slice(&seed.to_le_bytes());
        let oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &data);
        if blob_shard("proj-lru", &oid) == 0 {
            let sha = compute_content_sha256(&data);
            same_shard_blobs.push((data, oid, sha));
            if same_shard_blobs.len() == 4 {
                break;
            }
        }
    }
    assert_eq!(
        same_shard_blobs.len(),
        4,
        "expected 4 distinct blobs targeting shard 0"
    );
    let (b4, oid4, sha4) = same_shard_blobs.pop().unwrap();
    let (b3, oid3, sha3) = same_shard_blobs.pop().unwrap();
    let (b2, oid2, sha2) = same_shard_blobs.pop().unwrap();
    let (b1, oid1, sha1) = same_shard_blobs.pop().unwrap();
    let entry_cost =
        crate::store::cache::ENTRY_OVERHEAD_BYTES + "proj-lru".len() + oid1.len() + 20480;

    // Insert B1, B2, B3 into shard 0 (3 * 20,764 B = 62,292 B <= 65,536 B): zero evictions.
    pg_store
        .put_blob("proj-lru", &oid1, &b1, sha1)
        .await
        .unwrap();
    pg_store
        .put_blob("proj-lru", &oid2, &b2, sha2)
        .await
        .unwrap();
    pg_store
        .put_blob("proj-lru", &oid3, &b3, sha3)
        .await
        .unwrap();

    assert_eq!(pg_store.cache().len(), 3);
    assert_eq!(pg_store.cache().used_bytes(), 3 * entry_cost);
    assert_eq!(pg_store.cache().evictions(), 0);
    assert_eq!(s3.put_count(), 3);
    assert_eq!(s3.get_count(), 0);

    // Touch B1 via get_blob -> cache hit (0 S3 GETs), promoting B1 so B2 is now LRU!
    let hit1 = pg_store.get_blob("proj-lru", &oid1).await.unwrap().unwrap();
    assert_eq!(hit1.as_ref(), b1.as_slice());
    assert_eq!(s3.get_count(), 0);
    assert_eq!(pg_store.cache().hits(), 1);

    // Insert B4 -> 4 * 20,764 B = 83,056 B > 65,536 B shard budget -> B2 (LRU) MUST be evicted!
    pg_store
        .put_blob("proj-lru", &oid4, &b4, sha4)
        .await
        .unwrap();
    assert_eq!(pg_store.cache().len(), 3);
    assert_eq!(pg_store.cache().used_bytes(), 3 * entry_cost);
    assert!(pg_store.cache().used_bytes() <= cfg.object_cache_max_bytes);
    assert_eq!(pg_store.cache().evictions(), 1);

    // B3, B1, and B4 must all still be in cache (0 S3 GETs)!
    assert_eq!(
        pg_store
            .get_blob("proj-lru", &oid3)
            .await
            .unwrap()
            .unwrap()
            .len(),
        20480
    );
    assert_eq!(
        pg_store
            .get_blob("proj-lru", &oid1)
            .await
            .unwrap()
            .unwrap()
            .len(),
        20480
    );
    assert_eq!(
        pg_store
            .get_blob("proj-lru", &oid4)
            .await
            .unwrap()
            .unwrap()
            .len(),
        20480
    );
    assert_eq!(
        s3.get_count(),
        0,
        "B3, B1, B4 must all be served from in-process LRU cache without S3 GET"
    );

    // Reading evicted B2 must miss cache, fetch from S3 (s3.get_count == 1), and evict B3 (oldest)!
    let fetched2 = pg_store.get_blob("proj-lru", &oid2).await.unwrap().unwrap();
    assert_eq!(fetched2.as_ref(), b2.as_slice());
    assert_eq!(s3.get_count(), 1);
    assert_eq!(pg_store.cache().evictions(), 2);
    assert!(pg_store.cache().used_bytes() <= cfg.object_cache_max_bytes);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn wp2_2_concurrent_op_heads_serializable_cas_retry_and_sibling_merge() {
    let pg = LocalPg17::start().await;
    let s3 = MockS3Server::start().await;
    let mut cfg = build_pg_server_config(&pg.dsn(), &s3.endpoint);
    // Run against local PostgreSQL 17 with driver "postgres" (spanner-pg emits START BATCH DDL
    // and is verified against live Spanner PGAdapter in live_pg_cl2_*).
    cfg.db_driver = "postgres".to_string();
    run_migrations(&cfg).await.expect("run_migrations");

    let cas_mirror = Arc::new(RecordingCasMirror::default());
    let metrics = MetricsRegistry::new();
    let pg_store = PostgresStore::from_config(&cfg, cas_mirror, metrics).expect("PostgresStore");
    let stores = pg_store.clone().into_stores();

    let project_id = "proj-opheads";
    let repo_id = "repo-concurrent-actors";
    stores
        .objects
        .register_repo(project_id, repo_id)
        .await
        .expect("register_repo");

    // Seed a base commit + operation op_base so all concurrent writers branch from op_base.
    let base_commit_proto = ProtoCommit {
        commit_id: Vec::new(),
        change_id: vec![0x01u8; 16],
        parent_commit_ids: vec![root_commit_id_bytes(ProjectFormat::Sha1)],
        root_tree_id: vec![empty_tree_id_bytes(ProjectFormat::Sha1)],
        description: "base commit\n".to_string(),
        author: Some(ProtoSignature {
            name: "Seed".to_string(),
            email: "seed@jjserver.local".to_string(),
            timestamp: Some(ProtoTimestamp {
                millis_since_epoch: 1_700_000_000_000,
                tz_offset: 0,
            }),
        }),
        committer: Some(ProtoSignature {
            name: "Seed".to_string(),
            email: "seed@jjserver.local".to_string(),
            timestamp: Some(ProtoTimestamp {
                millis_since_epoch: 1_700_000_000_000,
                tz_offset: 0,
            }),
        }),
        predecessors: Vec::new(),
        conflict_labels: Vec::new(),
        secure_sig: None,
    };
    let (base_git_bytes, base_commit_id) =
        serialize_and_hash_git_commit(ProjectFormat::Sha1, &base_commit_proto).unwrap();
    let mut base_proto_with_id = base_commit_proto;
    base_proto_with_id.commit_id = base_commit_id.clone();
    stores
        .objects
        .put_commit(
            project_id,
            &base_commit_id,
            &base_git_bytes,
            &CommitExtras {
                project_id: project_id.to_string(),
                commit_id: base_commit_id.clone(),
                change_id: vec![0x01u8; 16],
                commit_proto: base_proto_with_id,
                author_repo_id: repo_id.to_string(),
                actor_sub: None,
                actor_uid: None,
                created_at_unix_ms: 1_700_000_000_000,
            },
        )
        .await
        .unwrap();

    let base_view = ProtoView {
        head_ids: vec![base_commit_id.clone()],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };
    let base_view_id = hash_view(&base_view);
    stores
        .ops
        .put_view(repo_id, &base_view_id, &base_view)
        .await
        .unwrap();

    let base_op = ProtoOperation {
        view_id: base_view_id,
        parents: vec![ROOT_OPERATION_ID_BYTES.to_vec()],
        metadata: Some(ProtoOperationMetadata {
            start_time_millis: 1_700_000_000_000,
            end_time_millis: 1_700_000_000_010,
            description: "seed base".to_string(),
            hostname: "jj-server".to_string(),
            username: "seed".to_string(),
            is_snapshot: false,
            workspace_name: None,
            attributes: HashMap::new(),
        }),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };
    let base_op_id = hash_operation(&base_op);
    stores
        .ops
        .put_operation(repo_id, &base_op_id, &base_op)
        .await
        .unwrap();
    stores
        .op_heads
        .update_op_heads(repo_id, &[ROOT_OPERATION_ID_BYTES.to_vec()], &base_op_id)
        .await
        .unwrap();

    // Hold a short-lived concurrent SERIALIZABLE transaction deleting base_op_id and committing
    // op_0 while 5 parallel tokio tasks simultaneously enter update_op_heads(old=[base_op_id]),
    // guaranteeing real PostgreSQL 17 SQLSTATE 40001 serialization conflicts and retries!
    let num_tasks: usize = 6;
    let mut expected_commits: HashSet<CommitId> = HashSet::new();
    let mut task_ops: Vec<Vec<u8>> = Vec::with_capacity(num_tasks);

    for i in 0..num_tasks {
        let content = format!("task {i} payload\n").into_bytes();
        let file_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &content);
        let sha = compute_content_sha256(&content);
        stores
            .objects
            .put_blob(project_id, &file_oid, &content, sha)
            .await
            .unwrap();

        let entries = vec![ProtoTreeEntry {
            name: format!("task_{i}.txt"),
            value: Some(ProtoTreeValue {
                value: Some(tree_value::Value::File(pb_backend::File {
                    id: file_oid,
                    executable: false,
                    copy_id: Vec::new(),
                })),
            }),
        }];
        let (tree_bytes, tree_oid) =
            serialize_and_hash_git_tree(ProjectFormat::Sha1, &entries).unwrap();
        stores
            .objects
            .put_tree(project_id, &tree_oid, &tree_bytes, &entries)
            .await
            .unwrap();

        let mut change_id = [0u8; 16];
        change_id[0] = (i as u8) + 2;
        let mut c_proto = ProtoCommit {
            commit_id: Vec::new(),
            change_id: change_id.to_vec(),
            parent_commit_ids: vec![base_commit_id.clone()],
            root_tree_id: vec![tree_oid],
            description: format!("task {i} commit\n"),
            author: Some(ProtoSignature {
                name: format!("Actor {i}"),
                email: format!("actor{i}@ate.local"),
                timestamp: Some(ProtoTimestamp {
                    millis_since_epoch: 1_700_000_001_000 + (i as i64) * 1000,
                    tz_offset: 0,
                }),
            }),
            committer: Some(ProtoSignature {
                name: format!("Actor {i}"),
                email: format!("actor{i}@ate.local"),
                timestamp: Some(ProtoTimestamp {
                    millis_since_epoch: 1_700_000_001_000 + (i as i64) * 1000,
                    tz_offset: 0,
                }),
            }),
            predecessors: Vec::new(),
            conflict_labels: Vec::new(),
            secure_sig: None,
        };
        let (c_git_bytes, c_id) =
            serialize_and_hash_git_commit(ProjectFormat::Sha1, &c_proto).unwrap();
        c_proto.commit_id = c_id.clone();
        stores
            .objects
            .put_commit(
                project_id,
                &c_id,
                &c_git_bytes,
                &CommitExtras {
                    project_id: project_id.to_string(),
                    commit_id: c_id.clone(),
                    change_id: change_id.to_vec(),
                    commit_proto: c_proto,
                    author_repo_id: repo_id.to_string(),
                    actor_sub: Some(format!("actor/ns/a{i}")),
                    actor_uid: Some(format!("uid-{i}")),
                    created_at_unix_ms: 1_700_000_001_000 + (i as i64) * 1000,
                },
            )
            .await
            .unwrap();

        let mut bookmarks = HashMap::new();
        bookmarks.insert(
            format!("task-{i}"),
            ProtoRefTarget {
                removes: Vec::new(),
                adds: vec![RefTargetTerm {
                    commit_id: c_id.clone(),
                }],
            },
        );
        let view = ProtoView {
            head_ids: vec![c_id.clone()],
            wc_commit_ids: HashMap::new(),
            local_bookmarks: bookmarks,
            remote_bookmarks: HashMap::new(),
        };
        let view_id = hash_view(&view);
        stores.ops.put_view(repo_id, &view_id, &view).await.unwrap();

        let op = ProtoOperation {
            view_id,
            parents: vec![base_op_id.clone()],
            metadata: Some(ProtoOperationMetadata {
                start_time_millis: 1_700_000_002_000 + (i as i64),
                end_time_millis: 1_700_000_002_010 + (i as i64),
                description: format!("commit task {i}"),
                hostname: "jj-server".to_string(),
                username: format!("actor{i}"),
                is_snapshot: false,
                workspace_name: Some(format!("ws-{i}")),
                attributes: HashMap::new(),
            }),
            commit_predecessors: Vec::new(),
            commit_predecessors_set: true,
        };
        let op_id = hash_operation(&op);
        stores
            .ops
            .put_operation(repo_id, &op_id, &op)
            .await
            .unwrap();

        expected_commits.insert(CommitId::from_bytes(&c_id));
        task_ops.push(op_id);
    }

    // Open a SERIALIZABLE transaction for task 0 that locks (repo_key, base_op_id) just long enough
    // for tasks 1..5 to block on DELETE (repo_key, base_op_id), then commits — deterministically
    // triggering real PostgreSQL 40001 on every blocked SERIALIZABLE transaction!
    let repo_key = compute_repo_key(repo_id);
    let mut blocker_client = pg_store.pool().get().await.unwrap();
    let blocker_tx = blocker_client
        .build_transaction()
        .isolation_level(IsolationLevel::Serializable)
        .start()
        .await
        .unwrap();
    blocker_tx
        .execute(
            "DELETE FROM cc_op_heads WHERE repo_key = $1 AND op_id = $2",
            &[&repo_key, &base_op_id.as_slice()],
        )
        .await
        .unwrap();
    blocker_tx
        .execute(
            "INSERT INTO cc_op_heads (repo_key, op_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
            &[&repo_key, &task_ops[0].as_slice()],
        )
        .await
        .unwrap();

    let barrier = Arc::new(Barrier::new(num_tasks));
    let mut handles = Vec::with_capacity(num_tasks - 1);
    for op_ref in task_ops.iter().skip(1) {
        let op_i = op_ref.clone();
        let stores_cl = stores.clone();
        let base_cl = base_op_id.clone();
        let bar = barrier.clone();
        handles.push(tokio::spawn(async move {
            bar.wait().await;
            stores_cl
                .op_heads
                .update_op_heads(repo_id, &[base_cl], &op_i)
                .await
                .expect("concurrent update_op_heads must succeed via 40001 retry")
        }));
    }

    // Release all 5 tasks simultaneously while blocker_tx holds the row lock, wait 15ms so they
    // queue on the locked row in SERIALIZABLE mode, then commit blocker_tx!
    barrier.wait().await;
    tokio::time::sleep(Duration::from_millis(15)).await;
    blocker_tx.commit().await.unwrap();
    drop(blocker_client);

    for h in handles {
        h.await.expect("join concurrent task");
    }

    // Lock-free additive update_op_heads commits under default READ COMMITTED isolation without
    // taking cc_repos FOR UPDATE, while compare_and_swap_op_heads must reject stale expected heads
    // with SerializationConflict (gRPC ABORTED).
    let stale_cas = stores
        .op_heads
        .compare_and_swap_op_heads(repo_id, std::slice::from_ref(&base_op_id), &task_ops[0])
        .await;
    assert!(
        matches!(stale_cas, Err(StoreError::SerializationConflict(_))),
        "expected SerializationConflict for stale CAS expected_heads, got {stale_cas:?}"
    );

    // Verify all 6 sibling operation heads are preserved in cc_op_heads (and base_op_id is gone)!
    let sibling_heads = stores.op_heads.get_op_heads(repo_id).await.unwrap();
    assert_eq!(
        sibling_heads.len(),
        num_tasks,
        "all {num_tasks} concurrent sibling op heads must be preserved before reconciliation"
    );
    let sibling_set: HashSet<Vec<u8>> = sibling_heads.iter().cloned().collect();
    for op_i in &task_ops {
        assert!(sibling_set.contains(op_i));
    }
    assert!(!sibling_set.contains(&base_op_id));

    // Reconcile sibling op heads in-server via load_repo_merging_sibling_op_heads
    // (which calls crate::jj_engine::load_and_reconcile_repo_at_head)!
    let idx_tmp = tempfile::Builder::new()
        .prefix("jj-idx-merge-")
        .tempdir_in(scratch_base_dir())
        .unwrap();
    let merged_repo = load_repo_merging_sibling_op_heads(
        &stores,
        project_id,
        repo_id,
        CommitWriteAttribution {
            author_repo_id: repo_id.to_string(),
            actor_sub: Some("actor/ns/reconciler".to_string()),
            actor_uid: Some("uid-reconciler".to_string()),
        },
        idx_tmp.path(),
    )
    .await
    .expect("load_repo_merging_sibling_op_heads");

    // Also verify direct call to load_and_reconcile_repo_at_head stays idempotent at 1 head.
    let settings =
        crate::jj_engine::build_server_user_settings("Reconciler", "r@jjserver.local").unwrap();
    let reloaded_repo = load_and_reconcile_repo_at_head(
        &stores,
        project_id,
        repo_id,
        ProjectFormat::Sha1,
        CommitWriteAttribution {
            author_repo_id: repo_id.to_string(),
            actor_sub: None,
            actor_uid: None,
        },
        &settings,
        idx_tmp.path(),
    )
    .await
    .expect("load_and_reconcile_repo_at_head");

    let post_merge_op_heads = stores.op_heads.get_op_heads(repo_id).await.unwrap();
    assert_eq!(
        post_merge_op_heads.len(),
        1,
        "in-server jj-lib reconciliation must collapse {num_tasks} sibling op heads to 1 merged head"
    );

    // Merged operation in cc_operations must have all 6 sibling ops as parents!
    let merged_op_proto = stores
        .ops
        .get_operation(repo_id, &post_merge_op_heads[0])
        .await
        .unwrap()
        .expect("merged operation stored in cc_operations");
    assert_eq!(merged_op_proto.parents.len(), num_tasks);

    // Merged jj-lib view must retain all 6 task commit heads AND all 6 task-* bookmarks!
    assert_eq!(merged_repo.view().heads(), &expected_commits);
    assert_eq!(reloaded_repo.view().heads(), &expected_commits);
    for i in 0..num_tasks {
        let bm_name_str = format!("task-{i}");
        let target = merged_repo
            .view()
            .get_local_bookmark(RefName::new(&bm_name_str));
        assert!(
            target.is_present(),
            "bookmark {bm_name_str} missing after sibling view merge"
        );
    }
}

#[tokio::test]
async fn wp2_2_workspace_store_seq_backpressure_wait_and_snapshot_tx() {
    let pg = LocalPg17::start().await;
    let s3 = MockS3Server::start().await;
    let cfg = build_pg_server_config(&pg.dsn(), &s3.endpoint);
    run_migrations(&cfg).await.expect("run_migrations");

    let cas_mirror = Arc::new(RecordingCasMirror::default());
    let stores = build_stores(&cfg, cas_mirror.clone(), MetricsRegistry::new())
        .await
        .expect("build_stores");

    let project_id = "proj-ws";
    let repo_id = "repo-ws-a1";
    let ws_id = format!("{repo_id}/main");
    stores
        .objects
        .register_repo(project_id, repo_id)
        .await
        .expect("register_repo");

    let put_test_blob = |data: Vec<u8>| {
        let objects = stores.objects.clone();
        async move {
            let oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &data);
            let sha = compute_content_sha256(&data);
            objects
                .put_blob(project_id, &oid, &data, sha)
                .await
                .expect("put_blob");
            oid
        }
    };

    let oid_a = put_test_blob(vec![b'a'; 500]).await;
    let oid_b = put_test_blob(vec![b'b'; 700]).await;
    let oid_c = put_test_blob(vec![b'c'; 900]).await;
    let oid_big = put_test_blob(vec![b'x'; 2048]).await;
    let oid_late = put_test_blob(vec![b'z'; 400]).await;

    let init_state = WcStateRecord {
        wc_key: compute_wc_key(&ws_id),
        workspace_id: ws_id.clone(),
        project_id: project_id.to_string(),
        repo_id: repo_id.to_string(),
        workspace_name: "main".to_string(),
        wc_commit_id: root_commit_id_bytes(ProjectFormat::Sha1),
        at_op_id: ROOT_OPERATION_ID_BYTES.to_vec(),
        applied_seq: 0,
        owner_sub: "actor/ns/a1".to_string(),
        owner_uid: Some("uid-a1".to_string()),
        updated_at_unix_ms: Utc::now().timestamp_millis(),
    };
    stores
        .workspaces
        .upsert_workspace_state(&init_state)
        .await
        .expect("upsert_workspace_state");
    assert_eq!(
        stores
            .workspaces
            .count_active_workspaces(Some(project_id))
            .await
            .unwrap(),
        1
    );

    // 1. Reject sequence gap (first_seq=2 when applied_seq=0) with FailedPrecondition.
    let gap_err = stores
        .workspaces
        .write_wc_changes(
            &ws_id,
            2,
            &[PendingWcChange {
                path: "a.txt".to_string(),
                seq: 2,
                kind: WcChangeKind::File,
                object_id: Some(oid_a.clone()),
                size_bytes: 500,
            }],
            2000,
        )
        .await
        .expect_err("sequence gap must fail");
    assert!(matches!(gap_err, StoreError::FailedPrecondition(_)));

    // 2. Reject non-consecutive seq within batch ([1, 3]) with InvalidArgument.
    let non_consec_err = stores
        .workspaces
        .write_wc_changes(
            &ws_id,
            1,
            &[
                PendingWcChange {
                    path: "a.txt".to_string(),
                    seq: 1,
                    kind: WcChangeKind::File,
                    object_id: Some(oid_a.clone()),
                    size_bytes: 500,
                },
                PendingWcChange {
                    path: "b.txt".to_string(),
                    seq: 3,
                    kind: WcChangeKind::File,
                    object_id: Some(oid_b.clone()),
                    size_bytes: 700,
                },
            ],
            2000,
        )
        .await
        .expect_err("non-consecutive seq must fail");
    assert!(matches!(non_consec_err, StoreError::InvalidArgument(_)));

    // 3. Valid consecutive batch [1, 2] -> applied_seq=2, pending_bytes=1200.
    let out12 = stores
        .workspaces
        .write_wc_changes(
            &ws_id,
            1,
            &[
                PendingWcChange {
                    path: "a.txt".to_string(),
                    seq: 1,
                    kind: WcChangeKind::File,
                    object_id: Some(oid_a.clone()),
                    size_bytes: 500,
                },
                PendingWcChange {
                    path: "b.sh".to_string(),
                    seq: 2,
                    kind: WcChangeKind::Executable,
                    object_id: Some(oid_b.clone()),
                    size_bytes: 700,
                },
            ],
            2000,
        )
        .await
        .expect("write seq 1..=2");
    assert_eq!(out12.applied_seq, 2);
    assert_eq!(out12.pending_bytes, 1200);

    // Verify stateless replica (zero in-memory hints) joins size_bytes directly from cc_objects!
    let replica_stores = build_stores(&cfg, cas_mirror.clone(), MetricsRegistry::new())
        .await
        .expect("replica stores");
    let replica_pending = replica_stores
        .workspaces
        .list_pending_changes(&ws_id)
        .await
        .expect("replica list_pending_changes");
    assert_eq!(replica_pending.len(), 2);
    assert_eq!(replica_pending[0].path, "a.txt");
    assert_eq!(replica_pending[0].size_bytes, 500);
    assert_eq!(replica_pending[1].path, "b.sh");
    assert_eq!(replica_pending[1].size_bytes, 700);

    let replica_state = replica_stores
        .workspaces
        .get_workspace_state(&ws_id)
        .await
        .unwrap()
        .expect("replica state");
    assert_eq!(replica_state.repo_id, repo_id);
    assert_eq!(replica_state.workspace_name, "main");
    assert_eq!(replica_state.applied_seq, 2);

    // 4. Enforce maxPendingBytes backpressure (1200 + 2048 = 3248 > 2000) -> ResourceExhausted!
    let bp_err = replica_stores
        .workspaces
        .write_wc_changes(
            &ws_id,
            3,
            &[PendingWcChange {
                path: "big.bin".to_string(),
                seq: 3,
                kind: WcChangeKind::File,
                object_id: Some(oid_big),
                size_bytes: 2048,
            }],
            2000,
        )
        .await
        .expect_err("exceeding maxPendingBytes must return ResourceExhausted");
    assert!(matches!(bp_err, StoreError::ResourceExhausted(_)));
    assert_eq!(
        stores
            .workspaces
            .get_workspace_state(&ws_id)
            .await
            .unwrap()
            .unwrap()
            .applied_seq,
        2,
        "failed ResourceExhausted write must not advance applied_seq"
    );

    // 5. Overwrite a.txt (900B) at seq=3 and delete b.sh (0B) at seq=4 -> pending_bytes = 900!
    let out34 = stores
        .workspaces
        .write_wc_changes(
            &ws_id,
            3,
            &[
                PendingWcChange {
                    path: "a.txt".to_string(),
                    seq: 3,
                    kind: WcChangeKind::File,
                    object_id: Some(oid_c.clone()),
                    size_bytes: 900,
                },
                PendingWcChange {
                    path: "b.sh".to_string(),
                    seq: 4,
                    kind: WcChangeKind::Delete,
                    object_id: None,
                    size_bytes: 0,
                },
            ],
            2000,
        )
        .await
        .expect("write seq 3..=4");
    assert_eq!(out34.applied_seq, 4);
    assert_eq!(out34.pending_bytes, 900);

    // 6. Test wait_for_seq wakeup and timeout!
    let waiter_ws = stores.workspaces.clone();
    let ws_id_cl = ws_id.clone();
    let waiter = tokio::spawn(async move {
        waiter_ws
            .wait_for_seq(&ws_id_cl, 5, Duration::from_secs(2))
            .await
    });
    tokio::time::sleep(Duration::from_millis(35)).await;
    stores
        .workspaces
        .write_wc_changes(
            &ws_id,
            5,
            &[PendingWcChange {
                path: "c.txt".to_string(),
                seq: 5,
                kind: WcChangeKind::File,
                object_id: Some(oid_a.clone()),
                size_bytes: 500,
            }],
            2000,
        )
        .await
        .expect("write seq 5");
    let woken_state = waiter.await.unwrap().expect("wait_for_seq(5) succeeded");
    assert_eq!(woken_state.applied_seq, 5);

    let timeout_err = stores
        .workspaces
        .wait_for_seq(&ws_id, 99, Duration::from_millis(60))
        .await
        .expect_err("wait_for_seq(99) must time out");
    assert!(matches!(timeout_err, StoreError::DeadlineExceeded(_)));

    // 7. Test lock_workspace mutual exclusion + commit_workspace_snapshot_and_state deleting
    // snapshotted rows (seq <= 5) while retaining concurrent seq=6 in the same SQL transaction!
    stores
        .workspaces
        .write_wc_changes(
            &ws_id,
            6,
            &[PendingWcChange {
                path: "late.txt".to_string(),
                seq: 6,
                kind: WcChangeKind::File,
                object_id: Some(oid_late.clone()),
                size_bytes: 400,
            }],
            2000,
        )
        .await
        .expect("write seq 6");

    let lock_guard = stores
        .workspaces
        .lock_workspace(&ws_id)
        .await
        .expect("lock_workspace");
    let new_wc_commit = vec![0x55u8; 20];
    let new_op = vec![0x66u8; 16];
    let post_snap_state = WcStateRecord {
        wc_key: compute_wc_key(&ws_id),
        workspace_id: ws_id.clone(),
        project_id: project_id.to_string(),
        repo_id: repo_id.to_string(),
        workspace_name: "main".to_string(),
        wc_commit_id: new_wc_commit.clone(),
        at_op_id: new_op.clone(),
        applied_seq: 5,
        owner_sub: "actor/ns/a1".to_string(),
        owner_uid: Some("uid-a1".to_string()),
        updated_at_unix_ms: Utc::now().timestamp_millis(),
    };
    stores
        .workspaces
        .commit_workspace_snapshot_and_state(&ws_id, &post_snap_state, Some(5))
        .await
        .expect("commit_workspace_snapshot_and_state");
    drop(lock_guard);

    let remaining = replica_stores
        .workspaces
        .list_pending_changes(&ws_id)
        .await
        .expect("remaining pending changes");
    assert_eq!(
        remaining.len(),
        1,
        "all cc_wc_changes with seq <= 5 must be deleted in the snapshot SQL transaction"
    );
    assert_eq!(remaining[0].path, "late.txt");
    assert_eq!(remaining[0].seq, 6);
    assert_eq!(remaining[0].size_bytes, 400);

    let final_state = replica_stores
        .workspaces
        .get_workspace_state(&ws_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(final_state.wc_commit_id, new_wc_commit);
    assert_eq!(final_state.at_op_id, new_op);
    assert_eq!(
        final_state.applied_seq, 6,
        "concurrent seq=6 must remain reflected in applied_seq"
    );

    // Also verify cc_workspaces repo workspace metadata + delete_workspace cleanup.
    stores
        .workspaces
        .put_repo_workspace_data(repo_id, "main", b"ws-meta-v1")
        .await
        .expect("put_repo_workspace_data");
    assert_eq!(
        replica_stores
            .workspaces
            .get_repo_workspace_data(repo_id, "main")
            .await
            .unwrap()
            .as_deref(),
        Some(&b"ws-meta-v1"[..])
    );

    assert!(stores.workspaces.delete_workspace(&ws_id).await.unwrap());
    assert!(replica_stores
        .workspaces
        .get_workspace_state(&ws_id)
        .await
        .unwrap()
        .is_none());
    assert!(replica_stores
        .workspaces
        .list_pending_changes(&ws_id)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wp2_2_cross_replica_workspace_row_lock_for_update() {
    let pg = LocalPg17::start().await;
    let s3 = MockS3Server::start().await;
    let cfg = build_pg_server_config(&pg.dsn(), &s3.endpoint);
    run_migrations(&cfg).await.expect("run_migrations");

    // Two independent PostgresStore instances on the same database simulate 2 jj-server replicas
    // (separate pools, separate in-process mutex maps).
    let replica_a = PostgresStore::from_config(
        &cfg,
        Arc::new(RecordingCasMirror::default()),
        MetricsRegistry::new(),
    )
    .expect("replica A");
    let replica_b = PostgresStore::from_config(
        &cfg,
        Arc::new(RecordingCasMirror::default()),
        MetricsRegistry::new(),
    )
    .expect("replica B");
    let stores_a = replica_a.clone().into_stores();
    let stores_b = replica_b.clone().into_stores();

    let project_id = "proj-lock";
    let repo_id = "repo-lock-a1";
    let ws_id = format!("{repo_id}/main");
    stores_a
        .objects
        .register_repo(project_id, repo_id)
        .await
        .expect("register_repo");
    let base_state = WcStateRecord {
        wc_key: compute_wc_key(&ws_id),
        workspace_id: ws_id.clone(),
        project_id: project_id.to_string(),
        repo_id: repo_id.to_string(),
        workspace_name: "main".to_string(),
        wc_commit_id: vec![0x01u8; 20],
        at_op_id: vec![0x02u8; 16],
        applied_seq: 0,
        owner_sub: "actor/ns/a1".to_string(),
        owner_uid: Some("uid-a1".to_string()),
        updated_at_unix_ms: Utc::now().timestamp_millis(),
    };
    stores_a
        .workspaces
        .upsert_workspace_state(&base_state)
        .await
        .expect("seed wc_state row");

    // 1. Replica A takes the workspace row lock.
    let guard_a = stores_a
        .workspaces
        .lock_workspace(&ws_id)
        .await
        .expect("replica A lock_workspace");

    // 2. Replica B's lock_workspace must block on the PostgreSQL row lock.
    let b_acquired = Arc::new(AtomicBool::new(false));
    let b_flag = b_acquired.clone();
    let stores_b_task = stores_b.clone();
    let ws_id_b = ws_id.clone();
    let b_task = tokio::spawn(async move {
        let guard_b = stores_b_task
            .workspaces
            .lock_workspace(&ws_id_b)
            .await
            .expect("replica B lock_workspace");
        b_flag.store(true, Ordering::SeqCst);
        guard_b
    });

    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        !b_acquired.load(Ordering::SeqCst),
        "replica B acquired the workspace lock while replica A still holds it"
    );

    // Prove B is waiting on a PostgreSQL heavyweight row lock (not just an in-process mutex).
    let probe_pool = create_pg_pool(&pg.dsn(), 2).unwrap();
    let probe = probe_pool.get().await.unwrap();
    let waiting: i64 = probe
        .query_one(
            "SELECT COUNT(*) FROM pg_stat_activity \
             WHERE wait_event_type = 'Lock' AND query LIKE '%FOR UPDATE%'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        waiting, 1,
        "expected exactly 1 session (replica B) blocked on the FOR UPDATE row lock"
    );

    // 3. Dropping A's guard releases the row lock; B must acquire promptly.
    drop(guard_a);
    let guard_b = tokio::time::timeout(Duration::from_secs(5), b_task)
        .await
        .expect("replica B must acquire the lock after replica A's guard drops")
        .expect("join B");
    assert!(b_acquired.load(Ordering::SeqCst));

    // 4. While B holds the lock, its own routed snapshot commit must not self-deadlock and must be
    // durable on return (visible from replica A).
    let mut b_state = base_state.clone();
    b_state.wc_commit_id = vec![0xBBu8; 20];
    b_state.at_op_id = vec![0xCCu8; 16];
    b_state.updated_at_unix_ms = Utc::now().timestamp_millis();
    tokio::time::timeout(
        Duration::from_secs(5),
        stores_b
            .workspaces
            .commit_workspace_snapshot_and_state(&ws_id, &b_state, Some(0)),
    )
    .await
    .expect("routed commit_workspace_snapshot_and_state must not deadlock against own row lock")
    .expect("commit_workspace_snapshot_and_state under lock");
    let seen_by_a = stores_a
        .workspaces
        .get_workspace_state(&ws_id)
        .await
        .unwrap()
        .expect("state row");
    assert_eq!(seen_by_a.wc_commit_id, vec![0xBBu8; 20]);
    assert_eq!(seen_by_a.at_op_id, vec![0xCCu8; 16]);
    drop(guard_b);

    // 5. Lock is reusable afterwards on both replicas (no leaked transaction / row lock), and a
    // routed upsert + delete under the lock also complete without deadlock.
    let guard_a2 = tokio::time::timeout(
        Duration::from_secs(5),
        stores_a.workspaces.lock_workspace(&ws_id),
    )
    .await
    .expect("replica A re-lock must not hang")
    .expect("replica A re-lock");
    let mut a_state = base_state.clone();
    a_state.applied_seq = 0;
    a_state.wc_commit_id = vec![0xAAu8; 20];
    tokio::time::timeout(
        Duration::from_secs(5),
        stores_a.workspaces.upsert_workspace_state(&a_state),
    )
    .await
    .expect("routed upsert must not deadlock")
    .expect("routed upsert");
    drop(guard_a2);

    let guard_b2 = tokio::time::timeout(
        Duration::from_secs(5),
        stores_b.workspaces.lock_workspace(&ws_id),
    )
    .await
    .expect("replica B re-lock must not hang")
    .expect("replica B re-lock");
    assert_eq!(
        stores_b
            .workspaces
            .get_workspace_state(&ws_id)
            .await
            .unwrap()
            .unwrap()
            .wc_commit_id,
        vec![0xAAu8; 20]
    );
    let closed = tokio::time::timeout(
        Duration::from_secs(5),
        stores_b.workspaces.delete_workspace(&ws_id),
    )
    .await
    .expect("routed delete must not deadlock")
    .expect("routed delete");
    assert!(closed);
    drop(guard_b2);

    // No session may remain idle-in-transaction after all guards dropped.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let idle_in_tx: i64 = probe
        .query_one(
            "SELECT COUNT(*) FROM pg_stat_activity WHERE state LIKE 'idle in transaction%'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(idle_in_tx, 0, "lock guard leaked an open transaction");
    assert!(stores_a
        .workspaces
        .get_workspace_state(&ws_id)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn i1_cross_replica_first_open_workspace_race_and_rollback() {
    let pg = LocalPg17::start().await;
    let s3 = MockS3Server::start().await;
    let mut cfg = build_pg_server_config(&pg.dsn(), &s3.endpoint);
    let idx_a = tempfile::Builder::new()
        .prefix("jj-i1-idx-a-")
        .tempdir_in(scratch_base_dir())
        .expect("idx a");
    let idx_b = tempfile::Builder::new()
        .prefix("jj-i1-idx-b-")
        .tempdir_in(scratch_base_dir())
        .expect("idx b");

    run_migrations(&cfg).await.expect("run_migrations");
    cfg.index_cache_dir = Some(idx_a.path().to_path_buf());
    let state_a = AppState::from_config(cfg.clone()).await.expect("state A");
    cfg.index_cache_dir = Some(idx_b.path().to_path_buf());
    let state_b = AppState::from_config(cfg.clone()).await.expect("state B");

    use crate::AppState;
    use jjserver_proto::jjserver::v1::workspaces_server::Workspaces as _;
    use jjserver_proto::jjserver::v1::OpenWorkspaceRequest;
    let svc_a = crate::workspaces::WorkspacesServiceImpl::new(state_a.clone());
    let svc_b = crate::workspaces::WorkspacesServiceImpl::new(state_b.clone());

    let project_id = "proj-first-open-race";
    let repo_id = "repo-race-a1";

    // 1. Failed OpenWorkspace (nonexistent base_commit_id) must roll back its provisional lock row
    // so a subsequent OpenWorkspace creates the workspace cleanly.
    let err = svc_a
        .open_workspace(tonic::Request::new(OpenWorkspaceRequest {
            project_id: project_id.to_string(),
            repo_id: repo_id.to_string(),
            name: "main".to_string(),
            base_commit_id: "1111111111111111111111111111111111111111".to_string(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        state_a
            .stores
            .workspaces
            .get_workspace_state("repo-race-a1/main")
            .await
            .unwrap()
            .is_none(),
        "failed OpenWorkspace must roll back provisional cc_wc_state row"
    );

    // 2. Two independent replicas racing a first-time OpenWorkspace on the exact same workspace_id
    // must serialize, create a single op head, and return the exact same wc_commit_id/wc_change_id.
    let barrier = Arc::new(Barrier::new(2));
    let b1 = barrier.clone();
    let b2 = barrier.clone();
    let req1 = OpenWorkspaceRequest {
        project_id: project_id.to_string(),
        repo_id: repo_id.to_string(),
        name: "main".to_string(),
        base_commit_id: String::new(),
    };
    let req2 = req1.clone();
    let t1 = tokio::spawn(async move {
        b1.wait().await;
        svc_a
            .open_workspace(tonic::Request::new(req1))
            .await
            .expect("replica A open_workspace")
            .into_inner()
    });
    let t2 = tokio::spawn(async move {
        b2.wait().await;
        svc_b
            .open_workspace(tonic::Request::new(req2))
            .await
            .expect("replica B open_workspace")
            .into_inner()
    });
    let (r1, r2) = tokio::join!(t1, t2);
    let r1 = r1.expect("join A");
    let r2 = r2.expect("join B");
    assert_eq!(r1.workspace_id, "repo-race-a1/main");
    assert_eq!(r1.workspace_id, r2.workspace_id);
    assert_eq!(r1.wc_commit_id, r2.wc_commit_id);
    assert_eq!(r1.wc_change_id, r2.wc_change_id);

    let heads = state_a
        .stores
        .op_heads
        .get_op_heads(repo_id)
        .await
        .expect("get_op_heads");
    assert_eq!(
        heads.len(),
        1,
        "racing first-time OpenWorkspace across two replicas must produce exactly 1 op head"
    );
}

// ============================================================================
// Phase 6: SQLite metadata backend + LocalDiskBlobStore / S3 BlobStore tests
// ============================================================================

fn build_sqlite_local_config(sqlite_path: &Path, blob_dir: &Path) -> ServerConfig {
    ServerConfig {
        store_backend: StoreBackendKind::Sqlite,
        sqlite_path: Some(sqlite_path.to_path_buf()),
        db_table_prefix: "cc_".to_string(),
        blob_store_backend: crate::config::BlobStoreBackendKind::Local,
        blob_store_dir: Some(blob_dir.to_path_buf()),
        blob_inline_threshold_bytes: 16384,
        object_cache_max_bytes: DEFAULT_OBJECT_CACHE_MAX_BYTES,
        ..ServerConfig::default()
    }
}

fn build_sqlite_s3_config(sqlite_path: &Path, s3_endpoint: &str) -> ServerConfig {
    ServerConfig {
        store_backend: StoreBackendKind::Sqlite,
        sqlite_path: Some(sqlite_path.to_path_buf()),
        db_table_prefix: "cc_".to_string(),
        blob_store_backend: crate::config::BlobStoreBackendKind::S3,
        blob_store_endpoint: s3_endpoint.to_string(),
        blob_store_bucket: "jjserver-blobs".to_string(),
        blob_inline_threshold_bytes: 16384,
        minio_access_key: TEST_ACCESS_KEY.to_string(),
        minio_secret_key: TEST_SECRET_KEY.to_string(),
        object_cache_max_bytes: DEFAULT_OBJECT_CACHE_MAX_BYTES,
        ..ServerConfig::default()
    }
}

#[test]
fn phase6_config_defaults_preserve_s3_and_parse_sqlite_local_flags() {
    use crate::config::BlobStoreBackendKind;
    use crate::store::{build_blob_store, SqliteStore};
    use clap::Parser as _;

    // Default config and bare CLI keep MinIO S3 as default blob driver.
    let def = ServerConfig::default();
    assert_eq!(def.store_backend, StoreBackendKind::Memory);
    assert_eq!(def.blob_store_backend, BlobStoreBackendKind::S3);
    assert!(def.sqlite_path.is_none());
    assert!(def.blob_store_dir.is_none());

    let bare = ServerConfig::try_parse_from(["jj-server"]).expect("parse bare CLI");
    assert_eq!(bare.store_backend, StoreBackendKind::Memory);
    assert_eq!(bare.blob_store_backend, BlobStoreBackendKind::S3);

    let pg_cli = ServerConfig::try_parse_from([
        "jj-server",
        "--store-backend=postgres",
        "--database-url=postgres://postgres@127.0.0.1:5432/jjserver",
    ])
    .expect("parse postgres CLI");
    assert_eq!(pg_cli.store_backend, StoreBackendKind::Postgres);
    assert_eq!(pg_cli.blob_store_backend, BlobStoreBackendKind::S3);

    let sqlite_s3_cli = ServerConfig::try_parse_from([
        "jj-server",
        "--store-backend=sqlite",
        "--sqlite-path=/tmp/jjserver-meta.sqlite",
    ])
    .expect("parse sqlite+s3 CLI");
    assert_eq!(sqlite_s3_cli.store_backend, StoreBackendKind::Sqlite);
    assert_eq!(sqlite_s3_cli.blob_store_backend, BlobStoreBackendKind::S3);
    assert_eq!(
        sqlite_s3_cli.sqlite_path.as_deref(),
        Some(Path::new("/tmp/jjserver-meta.sqlite"))
    );

    let sqlite_local_cli = ServerConfig::try_parse_from([
        "jj-server",
        "--store-backend=sqlite",
        "--sqlite-path=/tmp/jjserver-meta.sqlite",
        "--blob-store-backend=local",
        "--blob-store-dir=/tmp/jjserver-blobs",
    ])
    .expect("parse sqlite+local CLI");
    assert_eq!(sqlite_local_cli.store_backend, StoreBackendKind::Sqlite);
    assert_eq!(
        sqlite_local_cli.blob_store_backend,
        BlobStoreBackendKind::Local
    );
    assert_eq!(
        sqlite_local_cli.blob_store_dir.as_deref(),
        Some(Path::new("/tmp/jjserver-blobs"))
    );

    // Missing required paths fail with InvalidArgument instead of touching CWD.
    let missing_sqlite = ServerConfig {
        store_backend: StoreBackendKind::Sqlite,
        sqlite_path: None,
        ..ServerConfig::default()
    };
    let err = SqliteStore::from_config(
        &missing_sqlite,
        Arc::new(RecordingCasMirror::default()),
        MetricsRegistry::new(),
    )
    .err()
    .expect("missing sqlite_path must fail");
    assert!(matches!(err, StoreError::InvalidArgument(_)));

    let missing_blob_dir = ServerConfig {
        blob_store_backend: BlobStoreBackendKind::Local,
        blob_store_dir: None,
        ..ServerConfig::default()
    };
    let err = build_blob_store(&missing_blob_dir)
        .err()
        .expect("missing blob_store_dir must fail");
    assert!(matches!(err, StoreError::InvalidArgument(_)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase6_local_disk_blob_store_atomic_sharded_writes_and_safety() {
    use crate::store::{BlobStore, LocalDiskBlobStore, S3BlobClient};

    let tmp = tempfile::Builder::new()
        .prefix("jj-local-blob-")
        .tempdir_in(scratch_base_dir())
        .expect("local blob tempdir");
    let store = Arc::new(LocalDiskBlobStore::new(tmp.path()).expect("LocalDiskBlobStore::new"));
    assert_eq!(store.backend_name(), "local");

    let s3_client = S3BlobClient::new("http://127.0.0.1:9000", "jjserver-blobs", "k", "s")
        .expect("S3BlobClient::new");
    assert_eq!(s3_client.backend_name(), "s3");

    let payload = Bytes::from(
        (0..65536)
            .map(|i| ((i * 13 + 7) % 251) as u8)
            .collect::<Vec<u8>>(),
    );
    let sha = compute_content_sha256(&payload);
    let key = blob_object_key(&sha);

    assert!(!store.head_object(&key).await.expect("head missing"));
    assert_eq!(store.get_object(&key).await.expect("get missing"), None);

    // Reject SHA-256 mismatch before creating any file.
    let mut bad_sha = sha;
    bad_sha[0] ^= 0xff;
    let err = store
        .put_object(&key, payload.clone(), &bad_sha)
        .await
        .expect_err("mismatched sha256 must fail");
    assert!(matches!(err, StoreError::InvalidArgument(_)));
    assert!(!store.head_object(&key).await.expect("head after bad put"));

    // Reject path traversal and unsafe keys.
    for bad_key in [
        "",
        "/etc/passwd",
        "../escape",
        "blobs/../../escape",
        "blobs/aa/bb/",
        "blobs\\aa\\bb",
        "blobs/aa/bb\0x",
    ] {
        assert!(
            matches!(
                store.get_object(bad_key).await,
                Err(StoreError::InvalidArgument(_))
            ),
            "expected InvalidArgument for unsafe key {bad_key:?}"
        );
    }

    // Concurrent atomic writes of the same content-addressed blob + distinct blobs.
    let barrier = Arc::new(Barrier::new(16));
    let mut handles = Vec::with_capacity(16);
    for i in 0..16usize {
        let s = store.clone();
        let b = barrier.clone();
        let p = payload.clone();
        let k = key.clone();
        handles.push(tokio::spawn(async move {
            b.wait().await;
            s.put_object(&k, p, &sha)
                .await
                .expect("concurrent same-key put");
            let uniq = Bytes::from(vec![(i as u8).wrapping_add(1); 20480]);
            let u_sha = compute_content_sha256(&uniq);
            let u_key = blob_object_key(&u_sha);
            s.put_object(&u_key, uniq.clone(), &u_sha)
                .await
                .expect("concurrent distinct-key put");
            let got = s
                .get_object(&u_key)
                .await
                .expect("read distinct")
                .expect("distinct present");
            assert_eq!(got, uniq);
        }));
    }
    for h in handles {
        h.await.expect("join concurrent blob writer");
    }

    assert!(store.head_object(&key).await.expect("head present"));
    let fetched = store
        .get_object(&key)
        .await
        .expect("get present")
        .expect("blob present");
    assert_eq!(fetched, payload);

    // Verify exact 2-level sharded path on disk and zero leftover temp files in shard dir.
    let exact_path = store.object_path(&key).expect("object_path");
    assert!(
        exact_path.is_file(),
        "expected sharded file at {}",
        exact_path.display()
    );
    let hex_sha = hex::encode(sha);
    assert_eq!(
        exact_path,
        tmp.path()
            .join("blobs")
            .join(&hex_sha[0..2])
            .join(&hex_sha[2..4])
            .join(&hex_sha)
    );
    let shard_dir = exact_path.parent().expect("shard parent");
    for entry in std::fs::read_dir(shard_dir).expect("read shard dir") {
        let name = entry.expect("dir entry").file_name();
        let name_str = name.to_string_lossy();
        assert!(
            !name_str.contains(".tmp."),
            "leftover temp file found in shard dir: {name_str}"
        );
    }
}

#[tokio::test]
async fn phase6_sqlite_schema_parity_wal_foreign_keys_and_idempotent_migrations() {
    use crate::store::SqliteStore;

    let tmp = tempfile::Builder::new()
        .prefix("jj-sqlite-schema-")
        .tempdir_in(scratch_base_dir())
        .expect("sqlite schema tempdir");
    let db_path = tmp.path().join("nested").join("jjserver.sqlite");
    let blob_dir = tmp.path().join("blobs");
    let cfg = build_sqlite_local_config(&db_path, &blob_dir);

    let v1 = run_migrations(&cfg).await.expect("first sqlite migration");
    assert_eq!(v1, "0001_init");
    let v2 = run_migrations(&cfg).await.expect("second sqlite migration");
    assert_eq!(v2, "0001_init");

    // Custom table prefix (`sp_`) also migrates cleanly.
    let mut custom_cfg = cfg.clone();
    custom_cfg.db_table_prefix = "sp_".to_string();
    let v3 = run_migrations(&custom_cfg)
        .await
        .expect("custom prefix sqlite migration");
    assert_eq!(v3, "0001_init");

    let sqlite = SqliteStore::from_config(
        &cfg,
        Arc::new(RecordingCasMirror::default()),
        MetricsRegistry::new(),
    )
    .expect("open SqliteStore");

    assert_eq!(
        sqlite
            .journal_mode()
            .await
            .expect("journal_mode")
            .to_ascii_lowercase(),
        "wal",
        "file-backed SqliteStore must enable WAL mode"
    );
    assert!(
        sqlite
            .foreign_keys_enabled()
            .await
            .expect("foreign_keys_enabled"),
        "SqliteStore must enable PRAGMA foreign_keys = ON"
    );

    // Inspect SQLite catalog directly to verify 100% table + column parity with
    // migrations/0001_init.sql.
    let expected_schema: &[(&str, &[&str])] = &[
        ("projects", &["project_id", "object_format", "created_at"]),
        (
            "repos",
            &["repo_key", "repo_id", "project_id", "created_at"],
        ),
        (
            "objects",
            &[
                "project_id",
                "object_id",
                "kind",
                "git_bytes",
                "blob_key",
                "size_bytes",
                "sha256",
            ],
        ),
        (
            "commit_extras",
            &[
                "project_id",
                "commit_id",
                "change_id",
                "data",
                "author_repo_id",
                "actor_sub",
                "actor_uid",
                "created_at",
            ],
        ),
        ("operations", &["repo_key", "op_id", "data"]),
        ("views", &["view_id", "data"]),
        ("op_heads", &["repo_key", "op_id"]),
        ("workspaces", &["repo_key", "workspace_name", "data"]),
        (
            "wc_state",
            &[
                "wc_key",
                "workspace_id",
                "project_id",
                "repo_key",
                "wc_commit_id",
                "at_op_id",
                "applied_seq",
                "owner_sub",
                "owner_uid",
                "updated_at",
            ],
        ),
        (
            "wc_changes",
            &["wc_key", "path", "seq", "kind", "object_id"],
        ),
    ];

    let conn = rusqlite::Connection::open(&db_path).expect("direct rusqlite open");
    for prefix in ["cc_", "sp_"] {
        for &(table, expected_cols) in expected_schema {
            let full_name = format!("{prefix}{table}");
            let exists: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
                    rusqlite::params![&full_name],
                    |r| r.get(0),
                )
                .expect("query sqlite_master");
            assert_eq!(exists, 1, "expected SQLite table {full_name}");

            let mut stmt = conn
                .prepare(&format!("PRAGMA table_info({full_name})"))
                .expect("prepare PRAGMA table_info");
            let cols: Vec<String> = stmt
                .query_map([], |r| r.get::<_, String>(1))
                .expect("query_map table_info")
                .map(|r| r.expect("col name"))
                .collect();
            let expected: Vec<String> = expected_cols.iter().map(|s| s.to_string()).collect();
            assert_eq!(
                cols, expected,
                "column parity mismatch on table {full_name}"
            );
        }
    }
}

/// Shared contract test suite run across Memory, Sqlite + LocalDiskBlobStore, and Sqlite + S3:
/// verifies full CRUD, blob offload > inline_threshold_bytes, concurrent op_heads updates + jj-lib
/// sibling reconciliation, WorkspaceStore semantics, and strict project isolation.
async fn run_store_contract_suite(stores: crate::traits::Stores, inline_threshold_bytes: usize) {
    // 1. Project + Repo CRUD and cross-project collision enforcement.
    let (p_alpha, created_alpha) = stores
        .objects
        .register_project("proj-alpha", ProjectFormat::Sha1)
        .await
        .expect("register proj-alpha");
    assert!(created_alpha);
    assert_eq!(p_alpha.object_format, ProjectFormat::Sha1);

    let (_, created_again) = stores
        .objects
        .register_project("proj-alpha", ProjectFormat::Sha1)
        .await
        .expect("idempotent register proj-alpha");
    assert!(!created_again);

    let fmt_conflict = stores
        .objects
        .register_project("proj-alpha", ProjectFormat::Sha256)
        .await
        .expect_err("format mismatch must fail");
    assert!(matches!(fmt_conflict, StoreError::AlreadyExists(_)));

    let (_, created_beta) = stores
        .objects
        .register_project("proj-beta", ProjectFormat::Sha1)
        .await
        .expect("register proj-beta");
    assert!(created_beta);

    let repo_a = stores
        .objects
        .register_repo("proj-alpha", "repo-alpha-1")
        .await
        .expect("register repo-alpha-1");
    assert_eq!(repo_a.project_id, "proj-alpha");
    assert_eq!(
        stores
            .objects
            .get_repo("repo-alpha-1")
            .await
            .unwrap()
            .expect("get_repo")
            .project_id,
        "proj-alpha"
    );

    let repo_conflict = stores
        .objects
        .register_repo("proj-beta", "repo-alpha-1")
        .await
        .expect_err("cross-project repo registration must fail");
    assert!(matches!(repo_conflict, StoreError::AlreadyExists(_)));

    // 2. Inline blob, spilled blob (> inline_threshold_bytes), batch put, symlink, tree, commit.
    let inline_bytes: Vec<u8> = (0..inline_threshold_bytes.min(4096))
        .map(|i| (i % 241) as u8)
        .collect();
    let inline_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &inline_bytes);
    let inline_sha = compute_content_sha256(&inline_bytes);

    let spill_bytes: Vec<u8> = (0..(inline_threshold_bytes + 8192))
        .map(|i| ((i * 5 + 11) % 251) as u8)
        .collect();
    let spill_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &spill_bytes);
    let spill_sha = compute_content_sha256(&spill_bytes);

    let batch_inline: Vec<u8> = b"batch inline payload".to_vec();
    let batch_inline_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &batch_inline);
    let batch_inline_sha = compute_content_sha256(&batch_inline);

    let batch_spill: Vec<u8> = vec![0x5Au8; inline_threshold_bytes + 4096];
    let batch_spill_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &batch_spill);
    let batch_spill_sha = compute_content_sha256(&batch_spill);

    stores
        .objects
        .put_blob("proj-alpha", &inline_oid, &inline_bytes, inline_sha)
        .await
        .expect("put inline blob");
    stores
        .objects
        .put_blob("proj-alpha", &spill_oid, &spill_bytes, spill_sha)
        .await
        .expect("put spilled blob");
    stores
        .objects
        .put_blobs_batch(
            "proj-alpha",
            &[
                (&batch_inline_oid, &batch_inline, batch_inline_sha),
                (&batch_spill_oid, &batch_spill, batch_spill_sha),
            ],
        )
        .await
        .expect("put_blobs_batch");

    assert_eq!(
        stores
            .objects
            .get_blob("proj-alpha", &inline_oid)
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        inline_bytes.as_slice()
    );
    assert_eq!(
        stores
            .objects
            .get_blob("proj-alpha", &spill_oid)
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        spill_bytes.as_slice()
    );
    assert_eq!(
        stores
            .objects
            .get_blob_digest("proj-alpha", &spill_oid)
            .await
            .unwrap(),
        Some((spill_sha, spill_bytes.len() as i64))
    );
    assert_eq!(
        stores
            .objects
            .get_blob("proj-alpha", &batch_spill_oid)
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        batch_spill.as_slice()
    );

    let sym_target = "../shared/target.txt";
    let sym_oid = compute_git_symlink_hash(ProjectFormat::Sha1, sym_target);
    stores
        .objects
        .put_symlink("proj-alpha", &sym_oid, sym_target)
        .await
        .expect("put_symlink");
    assert_eq!(
        stores
            .objects
            .get_symlink("proj-alpha", &sym_oid)
            .await
            .unwrap()
            .as_deref(),
        Some(sym_target)
    );

    let tree_entries = vec![
        ProtoTreeEntry {
            name: "inline.bin".to_string(),
            value: Some(ProtoTreeValue {
                value: Some(tree_value::Value::File(pb_backend::File {
                    id: inline_oid.clone(),
                    executable: false,
                    copy_id: Vec::new(),
                })),
            }),
        },
        ProtoTreeEntry {
            name: "spill.bin".to_string(),
            value: Some(ProtoTreeValue {
                value: Some(tree_value::Value::File(pb_backend::File {
                    id: spill_oid.clone(),
                    executable: true,
                    copy_id: Vec::new(),
                })),
            }),
        },
        ProtoTreeEntry {
            name: "link.txt".to_string(),
            value: Some(ProtoTreeValue {
                value: Some(tree_value::Value::SymlinkId(sym_oid.clone())),
            }),
        },
    ];
    let (tree_bytes, tree_oid) =
        serialize_and_hash_git_tree(ProjectFormat::Sha1, &tree_entries).expect("serialize tree");
    stores
        .objects
        .put_tree("proj-alpha", &tree_oid, &tree_bytes, &tree_entries)
        .await
        .expect("put_tree");
    assert_eq!(
        stores
            .objects
            .get_tree("proj-alpha", &tree_oid)
            .await
            .unwrap()
            .expect("tree present")
            .len(),
        3
    );

    let mut base_commit = ProtoCommit {
        commit_id: Vec::new(),
        change_id: vec![0x21u8; 16],
        parent_commit_ids: vec![root_commit_id_bytes(ProjectFormat::Sha1)],
        root_tree_id: vec![tree_oid.clone()],
        description: "base contract commit\n".to_string(),
        author: Some(ProtoSignature {
            name: "Author".to_string(),
            email: "author@jjserver.local".to_string(),
            timestamp: Some(ProtoTimestamp {
                millis_since_epoch: 1_700_000_000_000,
                tz_offset: 0,
            }),
        }),
        committer: Some(ProtoSignature {
            name: "Author".to_string(),
            email: "author@jjserver.local".to_string(),
            timestamp: Some(ProtoTimestamp {
                millis_since_epoch: 1_700_000_000_000,
                tz_offset: 0,
            }),
        }),
        predecessors: Vec::new(),
        conflict_labels: Vec::new(),
        secure_sig: None,
    };
    let (commit_bytes, commit_oid) =
        serialize_and_hash_git_commit(ProjectFormat::Sha1, &base_commit).expect("serialize commit");
    base_commit.commit_id = commit_oid.clone();
    let extras = CommitExtras {
        project_id: "proj-alpha".to_string(),
        commit_id: commit_oid.clone(),
        change_id: vec![0x21u8; 16],
        commit_proto: base_commit.clone(),
        author_repo_id: "repo-alpha-1".to_string(),
        actor_sub: Some("actor/ns/alpha".to_string()),
        actor_uid: Some("uid-alpha".to_string()),
        created_at_unix_ms: 1_700_000_000_000,
    };
    stores
        .objects
        .put_commit("proj-alpha", &commit_oid, &commit_bytes, &extras)
        .await
        .expect("put_commit");
    assert_eq!(
        stores
            .objects
            .count_commits(Some("proj-alpha"))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        stores
            .objects
            .get_commit_extras("proj-alpha", &commit_oid)
            .await
            .unwrap()
            .expect("commit extras")
            .actor_uid
            .as_deref(),
        Some("uid-alpha")
    );

    // 3. Strict project isolation: proj-beta must NOT see ANY object written to proj-alpha,
    // even when content-addressed spilled blobs share the underlying BlobStore!
    assert_eq!(
        stores
            .objects
            .get_blob("proj-beta", &inline_oid)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        stores
            .objects
            .get_blob("proj-beta", &spill_oid)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        stores
            .objects
            .get_blob_digest("proj-beta", &spill_oid)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        stores
            .objects
            .get_symlink("proj-beta", &sym_oid)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        stores
            .objects
            .get_tree("proj-beta", &tree_oid)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        stores
            .objects
            .get_commit("proj-beta", &commit_oid)
            .await
            .unwrap(),
        None
    );
    assert!(stores
        .objects
        .get_commit_extras("proj-beta", &commit_oid)
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        stores
            .objects
            .count_commits(Some("proj-beta"))
            .await
            .unwrap(),
        0
    );

    // Writing the identical spilled blob into proj-beta makes it visible in proj-beta cleanly.
    stores
        .objects
        .put_blob("proj-beta", &spill_oid, &spill_bytes, spill_sha)
        .await
        .expect("put same spilled blob in proj-beta");
    assert_eq!(
        stores
            .objects
            .get_blob("proj-beta", &spill_oid)
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        spill_bytes.as_slice()
    );

    // 4. Concurrent op_heads updates + jj-lib sibling merge.
    let base_view = ProtoView {
        head_ids: vec![commit_oid.clone()],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };
    let base_view_id = hash_view(&base_view);
    stores
        .ops
        .put_view("repo-alpha-1", &base_view_id, &base_view)
        .await
        .expect("put base view");
    assert!(stores
        .ops
        .get_view("repo-alpha-1", &base_view_id)
        .await
        .unwrap()
        .is_some());

    let base_op = ProtoOperation {
        view_id: base_view_id,
        parents: vec![ROOT_OPERATION_ID_BYTES.to_vec()],
        metadata: Some(ProtoOperationMetadata {
            start_time_millis: 1_700_000_000_000,
            end_time_millis: 1_700_000_000_010,
            description: "seed base".to_string(),
            hostname: "jj-server".to_string(),
            username: "seed".to_string(),
            is_snapshot: false,
            workspace_name: None,
            attributes: HashMap::new(),
        }),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };
    let base_op_id = hash_operation(&base_op);
    stores
        .ops
        .put_operation("repo-alpha-1", &base_op_id, &base_op)
        .await
        .expect("put base op");
    assert_eq!(
        stores.op_heads.get_op_heads("repo-alpha-1").await.unwrap(),
        vec![ROOT_OPERATION_ID_BYTES.to_vec()]
    );
    stores
        .op_heads
        .update_op_heads(
            "repo-alpha-1",
            &[ROOT_OPERATION_ID_BYTES.to_vec()],
            &base_op_id,
        )
        .await
        .expect("seed base op head");

    let num_tasks = 8usize;
    let mut expected_commits: HashSet<CommitId> = HashSet::new();
    let mut task_ops: Vec<Vec<u8>> = Vec::with_capacity(num_tasks);
    for i in 0..num_tasks {
        let data = format!("concurrent-op-{i}\n").into_bytes();
        let f_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &data);
        let f_sha = compute_content_sha256(&data);
        stores
            .objects
            .put_blob("proj-alpha", &f_oid, &data, f_sha)
            .await
            .unwrap();
        let entries = vec![ProtoTreeEntry {
            name: format!("f_{i}.txt"),
            value: Some(ProtoTreeValue {
                value: Some(tree_value::Value::File(pb_backend::File {
                    id: f_oid,
                    executable: false,
                    copy_id: Vec::new(),
                })),
            }),
        }];
        let (tb, toid) = serialize_and_hash_git_tree(ProjectFormat::Sha1, &entries).unwrap();
        stores
            .objects
            .put_tree("proj-alpha", &toid, &tb, &entries)
            .await
            .unwrap();
        let mut chg = [0u8; 16];
        chg[0] = (i as u8) + 10;
        let mut c = ProtoCommit {
            commit_id: Vec::new(),
            change_id: chg.to_vec(),
            parent_commit_ids: vec![commit_oid.clone()],
            root_tree_id: vec![toid],
            description: format!("concurrent commit {i}\n"),
            author: base_commit.author.clone(),
            committer: base_commit.committer.clone(),
            predecessors: Vec::new(),
            conflict_labels: Vec::new(),
            secure_sig: None,
        };
        let (cb, cid) = serialize_and_hash_git_commit(ProjectFormat::Sha1, &c).unwrap();
        c.commit_id = cid.clone();
        stores
            .objects
            .put_commit(
                "proj-alpha",
                &cid,
                &cb,
                &CommitExtras {
                    project_id: "proj-alpha".to_string(),
                    commit_id: cid.clone(),
                    change_id: chg.to_vec(),
                    commit_proto: c,
                    author_repo_id: "repo-alpha-1".to_string(),
                    actor_sub: Some(format!("actor/ns/t{i}")),
                    actor_uid: Some(format!("uid-t{i}")),
                    created_at_unix_ms: 1_700_000_001_000 + (i as i64) * 1000,
                },
            )
            .await
            .unwrap();

        let mut bms = HashMap::new();
        bms.insert(
            format!("task-{i}"),
            ProtoRefTarget {
                removes: Vec::new(),
                adds: vec![RefTargetTerm {
                    commit_id: cid.clone(),
                }],
            },
        );
        let view = ProtoView {
            head_ids: vec![cid.clone()],
            wc_commit_ids: HashMap::new(),
            local_bookmarks: bms,
            remote_bookmarks: HashMap::new(),
        };
        let vid = hash_view(&view);
        stores
            .ops
            .put_view("repo-alpha-1", &vid, &view)
            .await
            .unwrap();
        let op = ProtoOperation {
            view_id: vid,
            parents: vec![base_op_id.clone()],
            metadata: Some(ProtoOperationMetadata {
                start_time_millis: 1_700_000_001_000 + (i as i64) * 1000,
                end_time_millis: 1_700_000_001_050 + (i as i64) * 1000,
                description: format!("task {i}"),
                hostname: "jj-server".to_string(),
                username: format!("actor-{i}"),
                is_snapshot: false,
                workspace_name: None,
                attributes: HashMap::new(),
            }),
            commit_predecessors: Vec::new(),
            commit_predecessors_set: true,
        };
        let op_id = hash_operation(&op);
        stores
            .ops
            .put_operation("repo-alpha-1", &op_id, &op)
            .await
            .unwrap();
        expected_commits.insert(CommitId::from_bytes(&cid));
        task_ops.push(op_id);
    }

    let barrier = Arc::new(Barrier::new(num_tasks));
    let mut handles = Vec::with_capacity(num_tasks);
    for op_ref in &task_ops {
        let op_i = op_ref.clone();
        let s = stores.clone();
        let base = base_op_id.clone();
        let b = barrier.clone();
        handles.push(tokio::spawn(async move {
            b.wait().await;
            s.op_heads
                .update_op_heads("repo-alpha-1", &[base], &op_i)
                .await
                .expect("concurrent update_op_heads")
        }));
    }
    for h in handles {
        h.await.expect("join op_heads updater");
    }

    let sibling_heads = stores.op_heads.get_op_heads("repo-alpha-1").await.unwrap();
    assert_eq!(sibling_heads.len(), num_tasks);
    let sibling_set: HashSet<Vec<u8>> = sibling_heads.into_iter().collect();
    assert!(!sibling_set.contains(&base_op_id));
    for op_i in &task_ops {
        assert!(sibling_set.contains(op_i));
    }

    let idx_tmp = tempfile::Builder::new()
        .prefix("jj-idx-contract-")
        .tempdir_in(scratch_base_dir())
        .unwrap();
    let merged = load_repo_merging_sibling_op_heads(
        &stores,
        "proj-alpha",
        "repo-alpha-1",
        CommitWriteAttribution {
            author_repo_id: "repo-alpha-1".to_string(),
            actor_sub: Some("actor/ns/reconciler".to_string()),
            actor_uid: None,
        },
        idx_tmp.path(),
    )
    .await
    .expect("reconcile sibling op heads");
    assert_eq!(
        stores
            .op_heads
            .get_op_heads("repo-alpha-1")
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(merged.view().heads(), &expected_commits);
    for i in 0..num_tasks {
        let bm = format!("task-{i}");
        assert!(merged
            .view()
            .get_local_bookmark(RefName::new(&bm))
            .is_present());
    }

    // 5. WorkspaceStore CRUD, sequence enforcement, backpressure, wait_for_seq, locking, snapshot
    //    tx.
    let ws_blob_a = vec![b'a'; 600];
    let ws_oid_a = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &ws_blob_a);
    stores
        .objects
        .put_blob(
            "proj-alpha",
            &ws_oid_a,
            &ws_blob_a,
            compute_content_sha256(&ws_blob_a),
        )
        .await
        .expect("put ws_blob_a");

    let ws_blob_b = vec![b'b'; 700];
    let ws_oid_b = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &ws_blob_b);
    stores
        .objects
        .put_blob(
            "proj-alpha",
            &ws_oid_b,
            &ws_blob_b,
            compute_content_sha256(&ws_blob_b),
        )
        .await
        .expect("put ws_blob_b");

    let ws_blob_huge = vec![b'h'; 1000];
    let ws_oid_huge = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &ws_blob_huge);
    stores
        .objects
        .put_blob(
            "proj-alpha",
            &ws_oid_huge,
            &ws_blob_huge,
            compute_content_sha256(&ws_blob_huge),
        )
        .await
        .expect("put ws_blob_huge");

    let ws_id = "repo-alpha-1/main";
    let init_ws = WcStateRecord {
        wc_key: compute_wc_key(ws_id),
        workspace_id: ws_id.to_string(),
        project_id: "proj-alpha".to_string(),
        repo_id: "repo-alpha-1".to_string(),
        workspace_name: "main".to_string(),
        wc_commit_id: commit_oid.clone(),
        at_op_id: base_op_id.clone(),
        applied_seq: 0,
        owner_sub: "actor/ns/alpha".to_string(),
        owner_uid: Some("uid-alpha".to_string()),
        updated_at_unix_ms: Utc::now().timestamp_millis(),
    };
    stores
        .workspaces
        .upsert_workspace_state(&init_ws)
        .await
        .expect("upsert_workspace_state");
    assert_eq!(
        stores
            .workspaces
            .count_active_workspaces(Some("proj-alpha"))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        stores
            .workspaces
            .count_active_workspaces(Some("proj-beta"))
            .await
            .unwrap(),
        0
    );

    // Gap rejected with FailedPrecondition; non-consecutive rejected with InvalidArgument.
    let gap = stores
        .workspaces
        .write_wc_changes(
            ws_id,
            2,
            &[PendingWcChange {
                path: "a.txt".to_string(),
                seq: 2,
                kind: WcChangeKind::File,
                object_id: Some(inline_oid.clone()),
                size_bytes: 500,
            }],
            2000,
        )
        .await
        .expect_err("seq gap must fail");
    assert!(matches!(gap, StoreError::FailedPrecondition(_)));

    let non_consec = stores
        .workspaces
        .write_wc_changes(
            ws_id,
            1,
            &[
                PendingWcChange {
                    path: "a.txt".to_string(),
                    seq: 1,
                    kind: WcChangeKind::File,
                    object_id: Some(inline_oid.clone()),
                    size_bytes: 500,
                },
                PendingWcChange {
                    path: "b.txt".to_string(),
                    seq: 3,
                    kind: WcChangeKind::File,
                    object_id: Some(inline_oid.clone()),
                    size_bytes: 500,
                },
            ],
            2000,
        )
        .await
        .expect_err("non-consecutive seq must fail");
    assert!(matches!(non_consec, StoreError::InvalidArgument(_)));

    let out12 = stores
        .workspaces
        .write_wc_changes(
            ws_id,
            1,
            &[
                PendingWcChange {
                    path: "a.txt".to_string(),
                    seq: 1,
                    kind: WcChangeKind::File,
                    object_id: Some(ws_oid_a.clone()),
                    size_bytes: 600,
                },
                PendingWcChange {
                    path: "b.sh".to_string(),
                    seq: 2,
                    kind: WcChangeKind::Executable,
                    object_id: Some(ws_oid_b.clone()),
                    size_bytes: 700,
                },
            ],
            2000,
        )
        .await
        .expect("write seq 1..=2");
    assert_eq!(out12.applied_seq, 2);
    assert_eq!(out12.pending_bytes, 1300);

    // Backpressure enforced cleanly without advancing applied_seq.
    let bp = stores
        .workspaces
        .write_wc_changes(
            ws_id,
            3,
            &[PendingWcChange {
                path: "huge.bin".to_string(),
                seq: 3,
                kind: WcChangeKind::File,
                object_id: Some(ws_oid_huge.clone()),
                size_bytes: 1000,
            }],
            2000,
        )
        .await
        .expect_err("backpressure must reject > maxPendingBytes");
    assert!(matches!(bp, StoreError::ResourceExhausted(_)));
    assert_eq!(
        stores
            .workspaces
            .get_workspace_state(ws_id)
            .await
            .unwrap()
            .unwrap()
            .applied_seq,
        2
    );

    // wait_for_seq wakes when seq 3 lands, and times out for seq 99.
    let ws_for_wait = stores.workspaces.clone();
    let waiter = tokio::spawn(async move {
        ws_for_wait
            .wait_for_seq(ws_id, 3, Duration::from_secs(2))
            .await
    });
    tokio::time::sleep(Duration::from_millis(25)).await;
    stores
        .workspaces
        .write_wc_changes(
            ws_id,
            3,
            &[PendingWcChange {
                path: "b.sh".to_string(),
                seq: 3,
                kind: WcChangeKind::Delete,
                object_id: None,
                size_bytes: 0,
            }],
            2000,
        )
        .await
        .expect("write delete seq 3");
    let woken = waiter.await.unwrap().expect("wait_for_seq wakeup");
    assert_eq!(woken.applied_seq, 3);

    let timed_out = stores
        .workspaces
        .wait_for_seq(ws_id, 99, Duration::from_millis(50))
        .await
        .expect_err("wait_for_seq must time out");
    assert!(matches!(timed_out, StoreError::DeadlineExceeded(_)));

    // Mutual exclusion via lock_workspace + atomic snapshot state & repo data commit.
    let lock1 = stores
        .workspaces
        .lock_workspace(ws_id)
        .await
        .expect("lock1");
    let lock2_acquired = Arc::new(AtomicBool::new(false));
    let flag = lock2_acquired.clone();
    let ws_cl = stores.workspaces.clone();
    let t_lock2 = tokio::spawn(async move {
        let g = ws_cl.lock_workspace(ws_id).await.expect("lock2");
        flag.store(true, Ordering::SeqCst);
        g
    });
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(!lock2_acquired.load(Ordering::SeqCst));

    let mut snapped = init_ws.clone();
    snapped.wc_commit_id = vec![0x77u8; 20];
    snapped.applied_seq = 3;
    stores
        .workspaces
        .commit_workspace_snapshot_state_and_repo_data(ws_id, &snapped, Some(2), b"ws-data-v1")
        .await
        .expect("commit_workspace_snapshot_state_and_repo_data");
    drop(lock1);

    let lock2 = tokio::time::timeout(Duration::from_secs(2), t_lock2)
        .await
        .expect("lock2 acquired promptly")
        .expect("join lock2");
    assert!(lock2_acquired.load(Ordering::SeqCst));
    drop(lock2);

    let rem = stores.workspaces.list_pending_changes(ws_id).await.unwrap();
    assert_eq!(rem.len(), 1);
    assert_eq!(rem[0].path, "b.sh");
    assert_eq!(rem[0].seq, 3);
    assert_eq!(
        stores
            .workspaces
            .get_repo_workspace_data("repo-alpha-1", "main")
            .await
            .unwrap()
            .as_deref(),
        Some(&b"ws-data-v1"[..])
    );

    // Cross-project delete_repo is rejected; matching project delete_repo cleans up repo +
    // workspace.
    assert!(!stores
        .objects
        .delete_repo("proj-beta", "repo-alpha-1")
        .await
        .unwrap());
    assert!(stores
        .objects
        .delete_repo("proj-alpha", "repo-alpha-1")
        .await
        .unwrap());
    assert!(stores
        .objects
        .get_repo("repo-alpha-1")
        .await
        .unwrap()
        .is_none());
    assert!(stores
        .workspaces
        .get_workspace_state(ws_id)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase6_store_suite_memory() {
    let cfg = ServerConfig::default();
    let stores = build_stores(
        &cfg,
        Arc::new(RecordingCasMirror::default()),
        MetricsRegistry::new(),
    )
    .await
    .expect("build memory stores");
    run_store_contract_suite(stores, cfg.blob_inline_threshold_bytes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase6_store_suite_sqlite_local_blob() {
    let tmp = tempfile::Builder::new()
        .prefix("jj-sqlite-local-suite-")
        .tempdir_in(scratch_base_dir())
        .expect("tempdir");
    let db_path = tmp.path().join("meta.sqlite");
    let blob_dir = tmp.path().join("blobs");
    let cfg = build_sqlite_local_config(&db_path, &blob_dir);
    let stores = build_stores(
        &cfg,
        Arc::new(RecordingCasMirror::default()),
        MetricsRegistry::new(),
    )
    .await
    .expect("build sqlite+local stores");
    run_store_contract_suite(stores, cfg.blob_inline_threshold_bytes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase6_store_suite_sqlite_s3() {
    let tmp = tempfile::Builder::new()
        .prefix("jj-sqlite-s3-suite-")
        .tempdir_in(scratch_base_dir())
        .expect("tempdir");
    let db_path = tmp.path().join("meta.sqlite");
    let s3 = MockS3Server::start().await;
    let cfg = build_sqlite_s3_config(&db_path, &s3.endpoint);
    let stores = build_stores(
        &cfg,
        Arc::new(RecordingCasMirror::default()),
        MetricsRegistry::new(),
    )
    .await
    .expect("build sqlite+s3 stores");
    run_store_contract_suite(stores, cfg.blob_inline_threshold_bytes).await;
    assert!(
        s3.put_count() >= 2,
        "expected spilled blobs (>16 KiB) to offload to S3, got put_count={}",
        s3.put_count()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase6_sqlite_blob_offload_write_before_publish_and_cold_reopen() {
    use crate::store::SqliteStore;

    // Part A: SqliteStore + LocalDiskBlobStore offload + cold reopen.
    let tmp_local = tempfile::Builder::new()
        .prefix("jj-sqlite-offload-local-")
        .tempdir_in(scratch_base_dir())
        .expect("tempdir local");
    let db_local = tmp_local.path().join("meta.sqlite");
    let blob_dir = tmp_local.path().join("blobs");
    let cfg_local = build_sqlite_local_config(&db_local, &blob_dir);
    let cas_local = Arc::new(RecordingCasMirror::default());
    let store_local =
        SqliteStore::from_config(&cfg_local, cas_local.clone(), MetricsRegistry::new())
            .expect("open sqlite+local");
    assert_eq!(store_local.blob_store().backend_name(), "local");

    // Exact threshold (16384B): stays inline in SQLite git_bytes, 0 files written to blob_dir.
    let inline_data: Vec<u8> = (0..16384).map(|i| (i % 251) as u8).collect();
    let inline_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &inline_data);
    let inline_sha = compute_content_sha256(&inline_data);
    let inline_key = blob_object_key(&inline_sha);
    store_local
        .put_blob("proj-offload", &inline_oid, &inline_data, inline_sha)
        .await
        .expect("put inline");
    assert!(!store_local
        .blob_store()
        .head_object(&inline_key)
        .await
        .expect("head inline"));

    // Above threshold (65536B): offloaded to LocalDiskBlobStore sharded file, git_bytes IS NULL.
    let spill_data: Vec<u8> = (0..65536).map(|i| ((i * 7 + 3) % 253) as u8).collect();
    let spill_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &spill_data);
    let spill_sha = compute_content_sha256(&spill_data);
    let spill_key = blob_object_key(&spill_sha);
    store_local
        .put_blob("proj-offload", &spill_oid, &spill_data, spill_sha)
        .await
        .expect("put spill");
    assert!(store_local
        .blob_store()
        .head_object(&spill_key)
        .await
        .expect("head spill"));

    // Cold reopen on a fresh SqliteStore instance (empty LRU cache).
    let cold_local =
        SqliteStore::from_config(&cfg_local, cas_local.clone(), MetricsRegistry::new())
            .expect("cold reopen sqlite+local");
    assert_eq!(
        cold_local
            .get_blob_digest("proj-offload", &spill_oid)
            .await
            .unwrap(),
        Some((spill_sha, 65536))
    );
    assert_eq!(
        cold_local
            .get_blob("proj-offload", &inline_oid)
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        inline_data.as_slice()
    );
    assert_eq!(
        cold_local
            .get_blob("proj-offload", &spill_oid)
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        spill_data.as_slice()
    );

    // Part B: SqliteStore + S3BlobClient write-before-publish ordering, failure rollback, & cold
    // reopen.
    let tmp_s3 = tempfile::Builder::new()
        .prefix("jj-sqlite-offload-s3-")
        .tempdir_in(scratch_base_dir())
        .expect("tempdir s3");
    let db_s3 = tmp_s3.path().join("meta.sqlite");
    let s3 = MockS3Server::start().await;
    let cfg_s3 = build_sqlite_s3_config(&db_s3, &s3.endpoint);
    let cas_s3 = Arc::new(RecordingCasMirror::default());
    let store_s3 = SqliteStore::from_config(&cfg_s3, cas_s3.clone(), MetricsRegistry::new())
        .expect("open sqlite+s3");
    assert_eq!(store_s3.blob_store().backend_name(), "s3");

    store_s3
        .put_blob("proj-s3", &inline_oid, &inline_data, inline_sha)
        .await
        .expect("put inline s3");
    assert_eq!(s3.put_count(), 0);

    // Prove write-before-publish: during S3 PUT, SQLite must NOT yet contain the cc_objects row.
    let db_for_hook = db_s3.clone();
    let oid_for_hook = spill_oid.clone();
    let saw_zero_before_put = Arc::new(AtomicBool::new(false));
    let saw_flag = saw_zero_before_put.clone();
    *s3.state.put_hook.lock() = Some(Arc::new(move |key: &str, len: usize| {
        assert_eq!(len, 65536);
        assert!(key.starts_with("blobs/"));
        let conn = rusqlite::Connection::open(&db_for_hook).expect("hook sqlite open");
        let cnt: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM cc_objects WHERE project_id = 'proj-s3' AND object_id = ?1",
                rusqlite::params![&oid_for_hook],
                |r| r.get(0),
            )
            .expect("hook query");
        assert_eq!(
            cnt, 0,
            "write-before-publish violated: SQLite row existed before S3 PUT completed"
        );
        saw_flag.store(true, Ordering::SeqCst);
    }));

    store_s3
        .put_blob("proj-s3", &spill_oid, &spill_data, spill_sha)
        .await
        .expect("put spilled s3");
    *s3.state.put_hook.lock() = None;
    assert!(saw_zero_before_put.load(Ordering::SeqCst));
    assert_eq!(s3.put_count(), 1);
    assert_eq!(cas_s3.enqueued.lock().len(), 2);

    // S3 PUT failure must abort before inserting SQLite row or enqueuing CAS mirror.
    s3.state.fail_puts.store(true, Ordering::SeqCst);
    let failed_data = vec![0xCDu8; 32768];
    let failed_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &failed_data);
    let failed_sha = compute_content_sha256(&failed_data);
    let put_err = store_s3
        .put_blob("proj-s3", &failed_oid, &failed_data, failed_sha)
        .await
        .expect_err("S3 failure must fail put_blob");
    assert!(put_err.to_string().contains("S3 PUT"));
    assert_eq!(cas_s3.enqueued.lock().len(), 2);
    s3.state.fail_puts.store(false, Ordering::SeqCst);

    // Write symlink/tree/commit and inspect raw SQLite rows for git_bytes/blob_key/sha256 parity.
    let sym_oid = compute_git_symlink_hash(ProjectFormat::Sha1, "../a");
    store_s3
        .put_symlink("proj-s3", &sym_oid, "../a")
        .await
        .unwrap();
    let (tb, toid) = serialize_and_hash_git_tree(ProjectFormat::Sha1, &[]).unwrap();
    store_s3.put_tree("proj-s3", &toid, &tb, &[]).await.unwrap();

    let cold_s3 = SqliteStore::from_config(&cfg_s3, cas_s3.clone(), MetricsRegistry::new())
        .expect("cold sqlite+s3");
    assert_eq!(
        cold_s3.get_blob("proj-s3", &failed_oid).await.unwrap(),
        None
    );
    // get_blob_digest must NOT fetch blob bytes from S3!
    assert_eq!(
        cold_s3
            .get_blob_digest("proj-s3", &spill_oid)
            .await
            .unwrap(),
        Some((spill_sha, 65536))
    );
    assert_eq!(s3.get_count(), 0);
    // Reading inline blob must NOT hit S3!
    assert_eq!(
        cold_s3
            .get_blob("proj-s3", &inline_oid)
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        inline_data.as_slice()
    );
    assert_eq!(s3.get_count(), 0);
    // Reading spilled blob fetches from S3 once, then hits LRU cache on second read!
    assert_eq!(
        cold_s3
            .get_blob("proj-s3", &spill_oid)
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        spill_data.as_slice()
    );
    assert_eq!(s3.get_count(), 1);
    assert_eq!(
        cold_s3
            .get_blob("proj-s3", &spill_oid)
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        spill_data.as_slice()
    );
    assert_eq!(s3.get_count(), 1);

    let conn = rusqlite::Connection::open(&db_s3).expect("inspect raw sqlite rows");
    let mut stmt = conn
        .prepare(
            "SELECT object_id, kind, git_bytes IS NOT NULL, blob_key, sha256 \
             FROM cc_objects WHERE project_id = 'proj-s3'",
        )
        .unwrap();
    type SqliteObjectRow = (Vec<u8>, String, bool, Option<String>, Option<Vec<u8>>);
    let rows: Vec<SqliteObjectRow> = stmt
        .query_map([], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(rows.len(), 4);
    for (oid, kind, has_git_bytes, bkey, sha_col) in rows {
        match kind.as_str() {
            "blob" if oid == inline_oid => {
                assert!(has_git_bytes);
                assert!(bkey.is_none());
                assert_eq!(sha_col.as_deref(), Some(&inline_sha[..]));
            }
            "blob" if oid == spill_oid => {
                assert!(!has_git_bytes);
                assert_eq!(bkey.as_deref(), Some(spill_key.as_str()));
                assert_eq!(sha_col.as_deref(), Some(&spill_sha[..]));
            }
            "symlink" | "tree" => {
                assert!(has_git_bytes);
                assert!(bkey.is_none());
                assert!(sha_col.is_none(), "sha256 must be NULL for kind={kind}");
            }
            other => panic!("unexpected kind={other}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase6_sqlite_cross_handle_op_heads_workspace_cas_and_grpc_persistence() {
    use crate::store::SqliteStore;
    use crate::TestServerHarness;
    use jjserver_proto::jjserver::v1::admin_client::AdminClient;
    use jjserver_proto::jjserver::v1::workspaces_client::WorkspacesClient;
    use jjserver_proto::jjserver::v1::{
        action, Action, ChangeEntry, ChangeKind, CommitAction, ObjectFormat, OpenWorkspaceRequest,
        RegisterProjectRequest, RunActionsRequest, WriteChangesRequest,
    };

    let tmp = tempfile::Builder::new()
        .prefix("jj-sqlite-cross-")
        .tempdir_in(scratch_base_dir())
        .expect("tempdir");
    let db_path = tmp.path().join("shared.sqlite");
    let blob_dir = tmp.path().join("blobs");
    let idx_dir = tmp.path().join("jj-index");
    let mut cfg = build_sqlite_local_config(&db_path, &blob_dir);
    cfg.index_cache_dir = Some(idx_dir);

    // 1. Two independent SqliteStore handles against the SAME WAL-mode file contending on op_heads.
    let handle_a = SqliteStore::from_config(
        &cfg,
        Arc::new(RecordingCasMirror::default()),
        MetricsRegistry::new(),
    )
    .expect("handle A")
    .into_stores();
    let handle_b = SqliteStore::from_config(
        &cfg,
        Arc::new(RecordingCasMirror::default()),
        MetricsRegistry::new(),
    )
    .expect("handle B")
    .into_stores();

    handle_a
        .objects
        .register_repo("proj-cross", "repo-cross")
        .await
        .expect("register_repo");
    let base_op = vec![0x01u8; 16];
    handle_a
        .op_heads
        .update_op_heads("repo-cross", &[ROOT_OPERATION_ID_BYTES.to_vec()], &base_op)
        .await
        .expect("seed base op");

    let n = 8usize;
    let barrier = Arc::new(Barrier::new(n));
    let mut joins = Vec::with_capacity(n);
    let mut expected_ops = HashSet::new();
    for i in 0..n {
        let mut op = [0u8; 16];
        op[0] = (i as u8) + 0x20;
        expected_ops.insert(op.to_vec());
        let st = if i % 2 == 0 {
            handle_a.clone()
        } else {
            handle_b.clone()
        };
        let b = barrier.clone();
        let base = base_op.clone();
        joins.push(tokio::spawn(async move {
            b.wait().await;
            st.op_heads
                .update_op_heads("repo-cross", &[base], &op)
                .await
                .expect("cross-handle update_op_heads")
        }));
    }
    for j in joins {
        j.await.expect("join cross-handle op_heads");
    }
    let observed: HashSet<Vec<u8>> = handle_b
        .op_heads
        .get_op_heads("repo-cross")
        .await
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(observed, expected_ops);

    // 2. Cross-handle workspace optimistic CAS detects concurrent modification.
    let ws_id = "repo-cross/main";
    let init_state = WcStateRecord {
        wc_key: compute_wc_key(ws_id),
        workspace_id: ws_id.to_string(),
        project_id: "proj-cross".to_string(),
        repo_id: "repo-cross".to_string(),
        workspace_name: "main".to_string(),
        wc_commit_id: vec![0x10u8; 20],
        at_op_id: vec![0x20u8; 16],
        applied_seq: 0,
        owner_sub: "actor/ns/a".to_string(),
        owner_uid: None,
        updated_at_unix_ms: Utc::now().timestamp_millis(),
    };
    handle_a
        .workspaces
        .upsert_workspace_state(&init_state)
        .await
        .expect("seed wc_state");

    let (guard_a, _state_a) = handle_a
        .workspaces
        .lock_and_get_workspace_state(ws_id)
        .await
        .expect("lock_and_get")
        .expect("present");
    let mut b_state = init_state.clone();
    b_state.wc_commit_id = vec![0x99u8; 20];
    b_state.at_op_id = vec![0x88u8; 16];
    handle_b
        .workspaces
        .commit_workspace_snapshot_and_state(ws_id, &b_state, None)
        .await
        .expect("handle B concurrent commit");

    let mut a_state = init_state.clone();
    a_state.wc_commit_id = vec![0xAAu8; 20];
    let conflict = handle_a
        .workspaces
        .commit_workspace_snapshot_and_state(ws_id, &a_state, None)
        .await
        .expect_err("handle A stale CAS commit must fail with SerializationConflict");
    assert!(matches!(conflict, StoreError::SerializationConflict(_)));
    drop(guard_a);

    // 3. Full end-to-end jj-server gRPC persistence across server restart on SQLite +
    //    LocalDiskBlobStore.
    let harness1 = TestServerHarness::spawn(cfg.clone())
        .await
        .expect("spawn sqlite+local harness 1");
    let mut admin = AdminClient::connect(harness1.admin_endpoint())
        .await
        .expect("connect admin");
    admin
        .register_project(RegisterProjectRequest {
            project_id: "proj-e2e".to_string(),
            object_format: ObjectFormat::Sha1 as i32,
        })
        .await
        .expect("register_project");

    let mut ws = WorkspacesClient::connect(harness1.data_endpoint())
        .await
        .expect("connect workspaces");
    let opened = ws
        .open_workspace(OpenWorkspaceRequest {
            project_id: "proj-e2e".to_string(),
            repo_id: "repo-e2e-a1".to_string(),
            name: "main".to_string(),
            base_commit_id: String::new(),
        })
        .await
        .expect("open_workspace")
        .into_inner();
    let large_payload = vec![b'L'; 32768];
    ws.write_changes(WriteChangesRequest {
        workspace_id: opened.workspace_id.clone(),
        first_seq: 1,
        changes: vec![ChangeEntry {
            path: "large.dat".to_string(),
            kind: ChangeKind::File as i32,
            content: large_payload.clone(),
            symlink_target: String::new(),
            executable: false,
            seq: 1,
        }],
    })
    .await
    .expect("write_changes");
    let committed = ws
        .run_actions(RunActionsRequest {
            workspace_id: opened.workspace_id.clone(),
            min_seq: 1,
            actions: vec![Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: "sqlite local e2e commit".to_string(),
                    paths: Vec::new(),
                })),
            }],
        })
        .await
        .expect("run_actions commit")
        .into_inner();
    assert_eq!(committed.created_commit_id.len(), 40);
    let created_commit_bytes = hex::decode(&committed.created_commit_id).expect("hex commit");
    drop(harness1);

    // Restart a brand-new server against the same SQLite DB + LocalDiskBlobStore directory.
    let harness2 = TestServerHarness::spawn(cfg)
        .await
        .expect("spawn sqlite+local harness 2");
    assert!(
        harness2
            .state
            .stores
            .objects
            .count_commits(Some("proj-e2e"))
            .await
            .unwrap()
            >= 1,
        "expected persisted commits across server restart"
    );
    let persisted_commit = harness2
        .state
        .stores
        .objects
        .get_commit("proj-e2e", &created_commit_bytes)
        .await
        .unwrap()
        .expect("commit persisted across server restart");
    assert_eq!(
        persisted_commit.description.trim(),
        "sqlite local e2e commit"
    );
    let large_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &large_payload);
    let persisted_blob = harness2
        .state
        .stores
        .objects
        .get_blob("proj-e2e", &large_oid)
        .await
        .unwrap()
        .expect("spilled blob persisted in LocalDiskBlobStore across restart");
    assert_eq!(persisted_blob.as_ref(), large_payload.as_slice());
}

#[tokio::test]
async fn sqlite_list_projects_for_owner_returns_distinct_sorted_projects() {
    let tmp = tempfile::Builder::new()
        .prefix("sqlite-owner-projects-")
        .tempdir_in(scratch_base_dir())
        .expect("create tempdir");
    let db_path = tmp.path().join("meta.db");
    let blob_dir = tmp.path().join("blobs");
    let cfg = ServerConfig {
        store_backend: StoreBackendKind::Sqlite,
        sqlite_path: Some(db_path),
        blob_store_backend: crate::config::BlobStoreBackendKind::Local,
        blob_store_dir: Some(blob_dir),
        ..ServerConfig::default()
    };
    let metrics = MetricsRegistry::new();
    let cas: Arc<dyn CasMirrorService> = Arc::new(crate::cas_mirror::NoopCasMirror);
    let stores = build_stores(&cfg, cas, metrics)
        .await
        .expect("build sqlite stores");

    assert!(stores
        .workspaces
        .list_projects_for_owner("")
        .await
        .unwrap()
        .is_empty());
    assert!(stores
        .workspaces
        .list_projects_for_owner("actor/jj-server-agents/a1")
        .await
        .unwrap()
        .is_empty());

    let mk_state = |ws: &str, proj: &str, owner: &str| WcStateRecord {
        wc_key: compute_wc_key(ws),
        workspace_id: ws.to_string(),
        project_id: proj.to_string(),
        repo_id: format!("{proj}-repo"),
        workspace_name: "default".to_string(),
        wc_commit_id: vec![0x11; 20],
        at_op_id: ROOT_OPERATION_ID_BYTES.to_vec(),
        applied_seq: 0,
        owner_sub: owner.to_string(),
        owner_uid: None,
        updated_at_unix_ms: 1_700_000_000_000,
    };

    stores
        .workspaces
        .upsert_workspace_state(&mk_state("ws-b1", "proj-beta", "actor/a1"))
        .await
        .unwrap();
    stores
        .workspaces
        .upsert_workspace_state(&mk_state("ws-a1", "proj-alpha", "actor/a1"))
        .await
        .unwrap();
    stores
        .workspaces
        .upsert_workspace_state(&mk_state("ws-a2", "proj-alpha", "actor/a1"))
        .await
        .unwrap();
    stores
        .workspaces
        .upsert_workspace_state(&mk_state("ws-other", "proj-gamma", "actor/a2"))
        .await
        .unwrap();

    assert_eq!(
        stores
            .workspaces
            .list_projects_for_owner("actor/a1")
            .await
            .unwrap(),
        vec!["proj-alpha".to_string(), "proj-beta".to_string()]
    );
    assert_eq!(
        stores
            .workspaces
            .list_projects_for_owner("actor/a2")
            .await
            .unwrap(),
        vec!["proj-gamma".to_string()]
    );

    stores.workspaces.delete_workspace("ws-b1").await.unwrap();
    assert_eq!(
        stores
            .workspaces
            .list_projects_for_owner("actor/a1")
            .await
            .unwrap(),
        vec!["proj-alpha".to_string()]
    );
}
