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

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::Utc;
use dashmap::DashMap;
use jjserver_proto::commit_store::backend::{Commit, TreeEntry};
use jjserver_proto::commit_store::op_store::{Operation, View};
use parking_lot::Mutex as SyncMutex;
use prost::Message as _;
use rand::Rng as _;
use rusqlite::{
    params, Connection, ErrorCode, OpenFlags, OptionalExtension as _, Transaction,
    TransactionBehavior,
};
use tokio::sync::{Mutex as AsyncMutex, Notify, OwnedMutexGuard, OwnedSemaphorePermit, Semaphore};

use crate::config::ServerConfig;
use crate::error_util::{StoreError, StoreResult};
use crate::hash_utils::{
    compute_content_sha256, compute_repo_key, compute_wc_key, parse_git_tree_bytes,
    ROOT_OPERATION_ID_BYTES,
};
use crate::metrics::MetricsRegistry;
use crate::store::blob_store::{build_blob_store, slice_blob_range, BlobStore};
use crate::store::cache::ObjectCache;
use crate::store::postgres::{
    dedup_and_sort_blobs, fold_op_head_delta, validate_cas_op_heads_args, validate_table_prefix,
};
use crate::store::s3::blob_object_key;
use crate::traits::{
    CasMirrorService, CommitExtras, ObjectStore, OpHeadsStore, OpStore, PendingWcChange,
    ProjectFormat, ProjectRecord, RepoRecord, Stores, WcChangeKind, WcStateRecord,
    WorkspaceLockGuard, WorkspaceStore, WriteChangesOutcome,
};

pub const MAX_SQLITE_BUSY_RETRIES: usize = 10;
pub const SQLITE_BUSY_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_READER_CONNS: usize = 8;

enum TxAttemptError {
    Sqlite(rusqlite::Error),
    Domain(StoreError),
}

impl From<rusqlite::Error> for TxAttemptError {
    fn from(err: rusqlite::Error) -> Self {
        Self::Sqlite(err)
    }
}

impl From<StoreError> for TxAttemptError {
    fn from(err: StoreError) -> Self {
        Self::Domain(err)
    }
}

fn is_sqlite_busy(err: &rusqlite::Error) -> bool {
    matches!(
        err,
        rusqlite::Error::SqliteFailure(ffi_err, _)
            if matches!(
                ffi_err.code,
                ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked
            )
    )
}

fn sqlite_err(err: rusqlite::Error) -> StoreError {
    if is_sqlite_busy(&err) {
        StoreError::SerializationConflict(format!("sqlite busy/locked: {err}"))
    } else {
        StoreError::Internal(format!("sqlite error: {err}"))
    }
}

fn retry_jitter_duration(retry_index: usize) -> Duration {
    let cap_ms = 8u64.saturating_mul(1u64 << retry_index.min(6));
    let jitter_ms = {
        let mut rng = rand::thread_rng();
        rng.gen_range(1..=cap_ms)
    };
    Duration::from_millis(jitter_ms)
}

fn is_in_memory_path(path: &Path) -> bool {
    path.as_os_str() == ":memory:"
}

/// Renders the SQLite schema DDL with full table and column parity against
/// `migrations/0001_init.sql`.
pub fn render_sqlite_migration_sql(prefix: &str) -> StoreResult<String> {
    validate_table_prefix(prefix)?;
    Ok(format!(
        "CREATE TABLE IF NOT EXISTS {p}projects (
            project_id TEXT PRIMARY KEY,
            object_format TEXT NOT NULL,
            created_at INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS {p}repos (
            repo_key BLOB PRIMARY KEY,
            repo_id TEXT NOT NULL,
            project_id TEXT NOT NULL,
            created_at INTEGER NOT NULL,
            FOREIGN KEY (project_id) REFERENCES {p}projects(project_id)
        );

        CREATE TABLE IF NOT EXISTS {p}objects (
            project_id TEXT NOT NULL,
            object_id BLOB NOT NULL,
            kind TEXT NOT NULL,
            git_bytes BLOB,
            blob_key TEXT,
            size_bytes INTEGER NOT NULL,
            sha256 BLOB,
            PRIMARY KEY (project_id, object_id)
        );

        CREATE TABLE IF NOT EXISTS {p}commit_extras (
            project_id TEXT NOT NULL,
            commit_id BLOB NOT NULL,
            change_id BLOB NOT NULL,
            data BLOB NOT NULL,
            author_repo_id TEXT NOT NULL,
            actor_sub TEXT,
            actor_uid TEXT,
            created_at INTEGER NOT NULL,
            PRIMARY KEY (project_id, commit_id)
        );

        CREATE TABLE IF NOT EXISTS {p}operations (
            repo_key BLOB NOT NULL,
            op_id BLOB NOT NULL,
            data BLOB NOT NULL,
            PRIMARY KEY (repo_key, op_id)
        );

        CREATE TABLE IF NOT EXISTS {p}views (
            view_id BLOB PRIMARY KEY,
            data BLOB NOT NULL
        );

        CREATE TABLE IF NOT EXISTS {p}op_heads (
            repo_key BLOB NOT NULL,
            op_id BLOB NOT NULL,
            PRIMARY KEY (repo_key, op_id)
        );

        CREATE TABLE IF NOT EXISTS {p}workspaces (
            repo_key BLOB NOT NULL,
            workspace_name TEXT NOT NULL,
            data BLOB NOT NULL,
            PRIMARY KEY (repo_key, workspace_name)
        );

        CREATE TABLE IF NOT EXISTS {p}wc_state (
            wc_key BLOB PRIMARY KEY,
            workspace_id TEXT NOT NULL,
            project_id TEXT NOT NULL,
            repo_key BLOB NOT NULL,
            wc_commit_id BLOB NOT NULL,
            at_op_id BLOB NOT NULL,
            applied_seq INTEGER NOT NULL,
            owner_sub TEXT NOT NULL,
            owner_uid TEXT,
            updated_at INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS {p}wc_changes (
            wc_key BLOB NOT NULL,
            path TEXT NOT NULL,
            seq INTEGER NOT NULL,
            kind TEXT NOT NULL,
            object_id BLOB,
            PRIMARY KEY (wc_key, path),
            FOREIGN KEY (wc_key) REFERENCES {p}wc_state(wc_key) ON DELETE CASCADE
        );

        CREATE INDEX IF NOT EXISTS idx_{p}repos_project
            ON {p}repos (project_id);
        CREATE INDEX IF NOT EXISTS idx_{p}commit_extras_project_id
            ON {p}commit_extras (project_id);
        CREATE INDEX IF NOT EXISTS idx_{p}wc_state_project_id
            ON {p}wc_state (project_id);
        CREATE INDEX IF NOT EXISTS idx_{p}wc_state_repo_key
            ON {p}wc_state (repo_key);
        CREATE INDEX IF NOT EXISTS idx_{p}wc_changes_wc_seq
            ON {p}wc_changes (wc_key, seq);",
        p = prefix
    ))
}

fn configure_writer_connection(conn: &Connection, in_memory: bool) -> StoreResult<()> {
    conn.busy_timeout(SQLITE_BUSY_TIMEOUT).map_err(sqlite_err)?;
    conn.execute_batch("PRAGMA foreign_keys = ON;")
        .map_err(sqlite_err)?;
    if !in_memory {
        let mode: String = conn
            .query_row("PRAGMA journal_mode = WAL;", [], |row| row.get(0))
            .map_err(sqlite_err)?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(StoreError::Internal(format!(
                "expected SQLite WAL journal_mode, got {mode:?}"
            )));
        }
        conn.execute_batch("PRAGMA synchronous = NORMAL;")
            .map_err(sqlite_err)?;
    }
    Ok(())
}

fn configure_reader_connection(conn: &Connection) -> StoreResult<()> {
    conn.busy_timeout(SQLITE_BUSY_TIMEOUT).map_err(sqlite_err)?;
    conn.execute_batch("PRAGMA foreign_keys = ON; PRAGMA query_only = ON;")
        .map_err(sqlite_err)?;
    Ok(())
}

fn open_writer_connection(path: &Path) -> StoreResult<Connection> {
    let in_memory = is_in_memory_path(path);
    if !in_memory {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent).map_err(|e| {
                    StoreError::Internal(format!(
                        "create SQLite parent dir {}: {e}",
                        parent.display()
                    ))
                })?;
            }
        }
    }
    let conn = if in_memory {
        Connection::open_in_memory().map_err(sqlite_err)?
    } else {
        Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(sqlite_err)?
    };
    configure_writer_connection(&conn, in_memory)?;
    Ok(conn)
}

fn open_reader_connection(path: &Path) -> StoreResult<Connection> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(sqlite_err)?;
    configure_reader_connection(&conn)?;
    Ok(conn)
}

pub fn run_migrations_at_path(path: &Path, table_prefix: &str) -> StoreResult<String> {
    let ddl = render_sqlite_migration_sql(table_prefix)?;
    let conn = open_writer_connection(path)?;
    conn.execute_batch(&ddl).map_err(sqlite_err)?;
    Ok("0001_init".to_string())
}

pub fn run_migrations_from_config(config: &ServerConfig) -> StoreResult<String> {
    let path = config
        .sqlite_path
        .as_deref()
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or_else(|| {
            StoreError::InvalidArgument(
                "SQLITE_PATH (--sqlite-path) is required for SQLite migrations".into(),
            )
        })?;
    run_migrations_at_path(path, &config.db_table_prefix)
}

struct ReaderPool {
    conns: SyncMutex<Vec<Connection>>,
    sem: Arc<Semaphore>,
}

impl ReaderPool {
    fn open(path: &Path, count: usize) -> StoreResult<Arc<Self>> {
        let n = count.clamp(1, MAX_READER_CONNS);
        let mut conns = Vec::with_capacity(n);
        for _ in 0..n {
            conns.push(open_reader_connection(path)?);
        }
        Ok(Arc::new(Self {
            conns: SyncMutex::new(conns),
            sem: Arc::new(Semaphore::new(n)),
        }))
    }

    async fn checkout(self: &Arc<Self>) -> StoreResult<ReaderCheckout> {
        let permit = self
            .sem
            .clone()
            .acquire_owned()
            .await
            .map_err(|e| StoreError::Internal(format!("sqlite reader pool closed: {e}")))?;
        let conn =
            self.conns.lock().pop().ok_or_else(|| {
                StoreError::Internal("sqlite reader pool unexpectedly empty".into())
            })?;
        Ok(ReaderCheckout {
            pool: self.clone(),
            conn: Some(conn),
            _permit: permit,
        })
    }
}

struct ReaderCheckout {
    pool: Arc<ReaderPool>,
    conn: Option<Connection>,
    _permit: OwnedSemaphorePermit,
}

impl ReaderCheckout {
    fn conn(&self) -> &Connection {
        self.conn.as_ref().expect("reader connection present")
    }
}

impl Drop for ReaderCheckout {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            self.pool.conns.lock().push(conn);
        }
    }
}

struct HeldSqliteLock {
    expected_version: SyncMutex<Option<(Vec<u8>, Vec<u8>)>>,
}

type HeldSqliteLockRegistry = Arc<DashMap<String, Arc<HeldSqliteLock>>>;

struct SqliteWorkspaceLockGuard {
    workspace_id: String,
    held: Arc<HeldSqliteLock>,
    registry: HeldSqliteLockRegistry,
    _local_guard: OwnedMutexGuard<()>,
}

impl WorkspaceLockGuard for SqliteWorkspaceLockGuard {}

impl Drop for SqliteWorkspaceLockGuard {
    fn drop(&mut self) {
        let held = self.held.clone();
        self.registry
            .remove_if(&self.workspace_id, |_, v| Arc::ptr_eq(v, &held));
    }
}

/// Embedded SQLite metadata backend (`--store-backend=sqlite`) paired with any `BlobStore`
/// (`LocalDiskBlobStore` for standalone local deployments or `S3BlobClient` for MinIO/S3)
/// and an in-process byte-weighted LRU `ObjectCache`.
pub struct SqliteStore {
    sqlite_path: PathBuf,
    writer: Arc<SyncMutex<Connection>>,
    readers: Option<Arc<ReaderPool>>,
    prefix: String,
    default_format: ProjectFormat,
    inline_threshold_bytes: usize,
    blob_store: Arc<dyn BlobStore>,
    cache: Arc<ObjectCache>,
    cas_mirror: Arc<dyn CasMirrorService>,
    metrics: Arc<MetricsRegistry>,
    sql_tx_retries: AtomicU64,
    projects_cache: DashMap<String, ProjectRecord>,
    workspace_names: DashMap<String, String>,
    synthetic_wc_sizes: DashMap<(Vec<u8>, String), (i64, i64)>,
    wc_locks: DashMap<String, Arc<AsyncMutex<()>>>,
    wc_notifiers: DashMap<String, Arc<Notify>>,
    held_locks: HeldSqliteLockRegistry,
}

impl SqliteStore {
    pub fn from_config(
        config: &ServerConfig,
        cas_mirror: Arc<dyn CasMirrorService>,
        metrics: Arc<MetricsRegistry>,
    ) -> StoreResult<Arc<Self>> {
        let sqlite_path = config
            .sqlite_path
            .as_deref()
            .filter(|p| !p.as_os_str().is_empty())
            .ok_or_else(|| {
                StoreError::InvalidArgument(
                    "SQLITE_PATH (--sqlite-path) is required for SQLite store backend".into(),
                )
            })?
            .to_path_buf();
        let blob_store = build_blob_store(config)?;
        Self::open_with_blob_store(sqlite_path, config, blob_store, cas_mirror, metrics)
    }

    pub fn open_with_blob_store(
        sqlite_path: PathBuf,
        config: &ServerConfig,
        blob_store: Arc<dyn BlobStore>,
        cas_mirror: Arc<dyn CasMirrorService>,
        metrics: Arc<MetricsRegistry>,
    ) -> StoreResult<Arc<Self>> {
        validate_table_prefix(&config.db_table_prefix)?;
        let ddl = render_sqlite_migration_sql(&config.db_table_prefix)?;
        let writer_conn = open_writer_connection(&sqlite_path)?;
        writer_conn.execute_batch(&ddl).map_err(sqlite_err)?;

        let readers = if is_in_memory_path(&sqlite_path) {
            None
        } else {
            Some(ReaderPool::open(&sqlite_path, config.db_max_conns)?)
        };

        let cache = Arc::new(ObjectCache::with_max_item_bytes(
            config.object_cache_max_bytes,
            config.object_cache_max_item_bytes,
        ));
        Ok(Arc::new(Self {
            sqlite_path,
            writer: Arc::new(SyncMutex::new(writer_conn)),
            readers,
            prefix: config.db_table_prefix.clone(),
            default_format: config.parsed_object_format(),
            inline_threshold_bytes: config.blob_inline_threshold_bytes,
            blob_store,
            cache,
            cas_mirror,
            metrics,
            sql_tx_retries: AtomicU64::new(0),
            projects_cache: DashMap::new(),
            workspace_names: DashMap::new(),
            synthetic_wc_sizes: DashMap::new(),
            wc_locks: DashMap::new(),
            wc_notifiers: DashMap::new(),
            held_locks: Arc::new(DashMap::new()),
        }))
    }

    pub fn into_stores(self: Arc<Self>) -> Stores {
        Stores {
            objects: self.clone(),
            ops: self.clone(),
            op_heads: self.clone(),
            workspaces: self,
        }
    }

    pub fn sqlite_path(&self) -> &Path {
        &self.sqlite_path
    }

    pub fn table_prefix(&self) -> &str {
        &self.prefix
    }

    pub fn cache(&self) -> &Arc<ObjectCache> {
        &self.cache
    }

    pub fn blob_store(&self) -> &Arc<dyn BlobStore> {
        &self.blob_store
    }

    pub fn sql_tx_retries(&self) -> u64 {
        self.sql_tx_retries.load(Ordering::Relaxed)
    }

    pub async fn journal_mode(&self) -> StoreResult<String> {
        self.with_read(|conn| {
            let mode: String = conn.query_row("PRAGMA journal_mode;", [], |r| r.get(0))?;
            Ok(mode)
        })
        .await
    }

    pub async fn foreign_keys_enabled(&self) -> StoreResult<bool> {
        self.with_read(|conn| {
            let enabled: i64 = conn.query_row("PRAGMA foreign_keys;", [], |r| r.get(0))?;
            Ok(enabled != 0)
        })
        .await
    }

    fn record_retry(&self) {
        self.sql_tx_retries.fetch_add(1, Ordering::Relaxed);
        self.metrics.record_sql_tx_retry();
    }

    fn notifier_for(&self, workspace_id: &str) -> Arc<Notify> {
        self.wc_notifiers
            .entry(workspace_id.to_string())
            .or_insert_with(|| Arc::new(Notify::new()))
            .clone()
    }

    fn expected_wc_version(&self, workspace_id: &str) -> Option<(Vec<u8>, Vec<u8>)> {
        self.held_locks
            .get(workspace_id)
            .and_then(|e| e.value().expected_version.lock().clone())
    }

    fn update_held_wc_version(&self, workspace_id: &str, wc_commit_id: Vec<u8>, at_op_id: Vec<u8>) {
        if let Some(entry) = self.held_locks.get(workspace_id) {
            let mut slot = entry.value().expected_version.lock();
            if slot.is_some() {
                *slot = Some((wc_commit_id, at_op_id));
            }
        }
    }

    fn recover_repo_id(repo_key: &[u8], joined_repo_id: Option<String>) -> String {
        if let Some(id) = joined_repo_id {
            return id;
        }
        if repo_key.len() > 8 {
            String::from_utf8_lossy(&repo_key[8..]).into_owned()
        } else {
            String::new()
        }
    }

    fn recover_workspace_name(&self, workspace_id: &str, repo_id: &str) -> String {
        let prefix = format!("{repo_id}/");
        if !repo_id.is_empty() {
            if let Some(rest) = workspace_id.strip_prefix(&prefix) {
                if !rest.is_empty() {
                    return rest.to_string();
                }
            }
        }
        if let Some(entry) = self.workspace_names.get(workspace_id) {
            return entry.value().clone();
        }
        "default".to_string()
    }

    fn resolve_pending_size(
        &self,
        wc_key: &[u8],
        path: &str,
        seq: i64,
        kind: &WcChangeKind,
        joined_size_bytes: Option<i64>,
    ) -> i64 {
        if *kind == WcChangeKind::Delete {
            return 0;
        }
        if let Some(sz) = joined_size_bytes {
            return sz;
        }
        if let Some(entry) = self
            .synthetic_wc_sizes
            .get(&(wc_key.to_vec(), path.to_string()))
        {
            let (hint_seq, hint_sz) = *entry.value();
            if hint_seq == seq {
                return hint_sz;
            }
        }
        0
    }

    async fn with_read<T, F>(&self, op: F) -> StoreResult<T>
    where
        T: Send + 'static,
        F: FnOnce(&Connection) -> Result<T, TxAttemptError> + Send + 'static,
    {
        if let Some(ref pool) = self.readers {
            let checkout = pool.checkout().await?;
            tokio::task::spawn_blocking(move || {
                let res = op(checkout.conn());
                drop(checkout);
                res
            })
            .await
            .map_err(|e| StoreError::Internal(format!("sqlite read task join error: {e}")))?
            .map_err(|e| match e {
                TxAttemptError::Sqlite(se) => sqlite_err(se),
                TxAttemptError::Domain(de) => de,
            })
        } else {
            let writer = self.writer.clone();
            tokio::task::spawn_blocking(move || {
                let conn = writer.lock();
                op(&conn)
            })
            .await
            .map_err(|e| StoreError::Internal(format!("sqlite read task join error: {e}")))?
            .map_err(|e| match e {
                TxAttemptError::Sqlite(se) => sqlite_err(se),
                TxAttemptError::Domain(de) => de,
            })
        }
    }

    async fn with_write_tx<T, F>(&self, op: F) -> StoreResult<T>
    where
        T: Send + 'static,
        F: Fn(&Transaction<'_>) -> Result<T, TxAttemptError> + Send + Sync + 'static,
    {
        let op = Arc::new(op);
        for retry in 0..=MAX_SQLITE_BUSY_RETRIES {
            let writer = self.writer.clone();
            let op_cl = op.clone();
            let attempt = tokio::task::spawn_blocking(move || -> Result<T, TxAttemptError> {
                let mut conn = writer.lock();
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let out = op_cl(&tx)?;
                tx.commit()?;
                Ok(out)
            })
            .await
            .map_err(|e| StoreError::Internal(format!("sqlite write task join error: {e}")))?;

            match attempt {
                Ok(val) => return Ok(val),
                Err(TxAttemptError::Sqlite(e))
                    if is_sqlite_busy(&e) && retry < MAX_SQLITE_BUSY_RETRIES =>
                {
                    self.record_retry();
                    tokio::time::sleep(retry_jitter_duration(retry)).await;
                }
                Err(TxAttemptError::Sqlite(e)) => return Err(sqlite_err(e)),
                Err(TxAttemptError::Domain(e)) => return Err(e),
            }
        }
        unreachable!()
    }
}

#[async_trait]
impl ObjectStore for SqliteStore {
    async fn register_project(
        &self,
        project_id: &str,
        format: ProjectFormat,
    ) -> StoreResult<(ProjectRecord, bool)> {
        if project_id.is_empty() {
            return Err(StoreError::InvalidArgument(
                "project_id must not be empty".into(),
            ));
        }
        let pid = project_id.to_string();
        let prefix = self.prefix.clone();
        let now_ms = Utc::now().timestamp_millis();
        let fmt_str = format.as_str().to_string();

        let (rec, created) = self
            .with_write_tx(move |tx| {
                let inserted = tx.execute(
                    &format!(
                        "INSERT INTO {prefix}projects (project_id, object_format, created_at) \
                         VALUES (?1, ?2, ?3) ON CONFLICT (project_id) DO NOTHING"
                    ),
                    params![&pid, &fmt_str, now_ms],
                )?;
                if inserted == 1 {
                    return Ok((
                        ProjectRecord {
                            project_id: pid.clone(),
                            object_format: format,
                            created_at_unix_ms: now_ms,
                        },
                        true,
                    ));
                }
                let (db_pid, db_fmt_str, created_at): (String, String, i64) = tx
                    .query_row(
                        &format!(
                            "SELECT project_id, object_format, created_at \
                             FROM {prefix}projects WHERE project_id = ?1"
                        ),
                        params![&pid],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .optional()?
                    .ok_or_else(|| {
                        StoreError::Internal(format!("project {pid:?} vanished after conflict"))
                    })?;
                let db_fmt = ProjectFormat::from_db_str(&db_fmt_str);
                if db_fmt != format {
                    return Err(TxAttemptError::Domain(StoreError::AlreadyExists(format!(
                        "project {pid:?} already registered with format {:?}, requested {:?}",
                        db_fmt, format
                    ))));
                }
                Ok((
                    ProjectRecord {
                        project_id: db_pid,
                        object_format: db_fmt,
                        created_at_unix_ms: created_at,
                    },
                    false,
                ))
            })
            .await?;

        self.projects_cache
            .insert(rec.project_id.clone(), rec.clone());
        Ok((rec, created))
    }

    async fn get_project(&self, project_id: &str) -> StoreResult<Option<ProjectRecord>> {
        if let Some(cached) = self.projects_cache.get(project_id) {
            return Ok(Some(cached.value().clone()));
        }
        let pid = project_id.to_string();
        let prefix = self.prefix.clone();
        let rec = self
            .with_read(move |conn| {
                let row = conn
                    .query_row(
                        &format!(
                            "SELECT project_id, object_format, created_at \
                             FROM {prefix}projects WHERE project_id = ?1"
                        ),
                        params![&pid],
                        |row| {
                            let project_id: String = row.get(0)?;
                            let fmt_str: String = row.get(1)?;
                            let created_at: i64 = row.get(2)?;
                            Ok(ProjectRecord {
                                project_id,
                                object_format: ProjectFormat::from_db_str(&fmt_str),
                                created_at_unix_ms: created_at,
                            })
                        },
                    )
                    .optional()?;
                Ok(row)
            })
            .await?;
        if let Some(ref r) = rec {
            self.projects_cache.insert(r.project_id.clone(), r.clone());
        }
        Ok(rec)
    }

    async fn ensure_project(&self, project_id: &str) -> StoreResult<ProjectRecord> {
        if let Some(existing) = self.get_project(project_id).await? {
            return Ok(existing);
        }
        match self.register_project(project_id, self.default_format).await {
            Ok((rec, _)) => Ok(rec),
            Err(StoreError::AlreadyExists(_)) => self
                .get_project(project_id)
                .await?
                .ok_or_else(|| StoreError::Internal(format!("project {project_id:?} not found"))),
            Err(e) => Err(e),
        }
    }

    async fn register_repo(&self, project_id: &str, repo_id: &str) -> StoreResult<RepoRecord> {
        if repo_id.is_empty() {
            return Err(StoreError::InvalidArgument(
                "repo_id must not be empty".into(),
            ));
        }
        self.ensure_project(project_id).await?;
        let repo_key = compute_repo_key(repo_id);
        let pid = project_id.to_string();
        let rid = repo_id.to_string();
        let prefix = self.prefix.clone();
        let now_ms = Utc::now().timestamp_millis();

        self.with_write_tx(move |tx| {
            let inserted = tx.execute(
                &format!(
                    "INSERT INTO {prefix}repos (repo_key, repo_id, project_id, created_at) \
                     VALUES (?1, ?2, ?3, ?4) ON CONFLICT (repo_key) DO NOTHING"
                ),
                params![&repo_key, &rid, &pid, now_ms],
            )?;
            if inserted == 1 {
                return Ok(RepoRecord {
                    repo_key: repo_key.clone(),
                    repo_id: rid.clone(),
                    project_id: pid.clone(),
                    created_at_unix_ms: now_ms,
                });
            }
            let (db_key, db_rid, db_pid, created_at): (Vec<u8>, String, String, i64) = tx
                .query_row(
                    &format!(
                        "SELECT repo_key, repo_id, project_id, created_at \
                         FROM {prefix}repos WHERE repo_key = ?1"
                    ),
                    params![&repo_key],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .optional()?
                .ok_or_else(|| {
                    StoreError::Internal(format!("repo {rid:?} vanished after conflict"))
                })?;
            if db_pid != pid {
                return Err(TxAttemptError::Domain(StoreError::AlreadyExists(format!(
                    "repo {rid:?} belongs to project {db_pid:?}, not {pid:?}"
                ))));
            }
            Ok(RepoRecord {
                repo_key: db_key,
                repo_id: db_rid,
                project_id: db_pid,
                created_at_unix_ms: created_at,
            })
        })
        .await
    }

    async fn get_repo(&self, repo_id: &str) -> StoreResult<Option<RepoRecord>> {
        let repo_key = compute_repo_key(repo_id);
        let prefix = self.prefix.clone();
        self.with_read(move |conn| {
            let row = conn
                .query_row(
                    &format!(
                        "SELECT repo_key, repo_id, project_id, created_at \
                         FROM {prefix}repos WHERE repo_key = ?1"
                    ),
                    params![&repo_key],
                    |row| {
                        Ok(RepoRecord {
                            repo_key: row.get(0)?,
                            repo_id: row.get(1)?,
                            project_id: row.get(2)?,
                            created_at_unix_ms: row.get(3)?,
                        })
                    },
                )
                .optional()?;
            Ok(row)
        })
        .await
    }

    async fn delete_repo(&self, project_id: &str, repo_id: &str) -> StoreResult<bool> {
        let repo_key = compute_repo_key(repo_id);
        let pid = project_id.to_string();
        let prefix = self.prefix.clone();

        let (deleted, deleted_ws_ids, deleted_wc_keys) = self
            .with_write_tx(move |tx| {
                let row_project: Option<String> = tx
                    .query_row(
                        &format!("SELECT project_id FROM {prefix}repos WHERE repo_key = ?1"),
                        params![&repo_key],
                        |row| row.get(0),
                    )
                    .optional()?;
                let Some(row_project) = row_project else {
                    return Ok((false, Vec::new(), Vec::new()));
                };
                if !pid.is_empty() && row_project != pid {
                    return Ok((false, Vec::new(), Vec::new()));
                }

                let mut wc_keys = Vec::new();
                let mut ws_ids = Vec::new();
                {
                    let mut stmt = tx.prepare(&format!(
                        "SELECT wc_key, workspace_id FROM {prefix}wc_state WHERE repo_key = ?1"
                    ))?;
                    let mut rows = stmt.query(params![&repo_key])?;
                    while let Some(row) = rows.next()? {
                        wc_keys.push(row.get::<_, Vec<u8>>(0)?);
                        ws_ids.push(row.get::<_, String>(1)?);
                    }
                }

                for wc_key in &wc_keys {
                    tx.execute(
                        &format!("DELETE FROM {prefix}wc_changes WHERE wc_key = ?1"),
                        params![wc_key],
                    )?;
                }
                tx.execute(
                    &format!("DELETE FROM {prefix}wc_state WHERE repo_key = ?1"),
                    params![&repo_key],
                )?;
                tx.execute(
                    &format!("DELETE FROM {prefix}workspaces WHERE repo_key = ?1"),
                    params![&repo_key],
                )?;
                tx.execute(
                    &format!("DELETE FROM {prefix}op_heads WHERE repo_key = ?1"),
                    params![&repo_key],
                )?;
                tx.execute(
                    &format!("DELETE FROM {prefix}operations WHERE repo_key = ?1"),
                    params![&repo_key],
                )?;
                let deleted = tx.execute(
                    &format!("DELETE FROM {prefix}repos WHERE repo_key = ?1"),
                    params![&repo_key],
                )?;

                Ok((deleted > 0, ws_ids, wc_keys))
            })
            .await?;

        for ws_id in deleted_ws_ids {
            self.workspace_names.remove(&ws_id);
        }
        if !deleted_wc_keys.is_empty() {
            self.synthetic_wc_sizes
                .retain(|(k, _), _| !deleted_wc_keys.contains(k));
        }

        Ok(deleted)
    }

    async fn put_blob(
        &self,
        project_id: &str,
        object_id: &[u8],
        content: &[u8],
        sha256: [u8; 32],
    ) -> StoreResult<()> {
        if self.cache.get_blob(project_id, object_id).is_some() {
            return Ok(());
        }
        let bytes = Bytes::copy_from_slice(content);
        let size_bytes = content.len() as i64;

        let (inline_opt, blob_key_opt) = if content.len() > self.inline_threshold_bytes {
            // Write-before-publish: persist spilled blob to BlobStore BEFORE committing SQLite row.
            let key = blob_object_key(&sha256);
            self.blob_store
                .put_object(&key, bytes.clone(), &sha256)
                .await?;
            (None, Some(key))
        } else {
            (Some(content.to_vec()), None)
        };

        let pid = project_id.to_string();
        let oid = object_id.to_vec();
        let sha_vec = sha256.to_vec();
        let prefix = self.prefix.clone();

        self.with_write_tx(move |tx| {
            tx.execute(
                &format!(
                    "INSERT INTO {prefix}objects \
                     (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256) \
                     VALUES (?1, ?2, 'blob', ?3, ?4, ?5, ?6) \
                     ON CONFLICT (project_id, object_id) DO NOTHING"
                ),
                params![
                    &pid,
                    &oid,
                    inline_opt.as_deref(),
                    blob_key_opt.as_deref(),
                    size_bytes,
                    &sha_vec,
                ],
            )?;
            Ok(())
        })
        .await?;

        // Populate LRU cache and enqueue to CAS mirror strictly AFTER SQLite commit.
        self.cache
            .put_blob(project_id, object_id, bytes.clone(), sha256);
        self.cas_mirror.enqueue_blob(sha256, bytes);
        Ok(())
    }

    async fn put_blobs_batch(
        &self,
        project_id: &str,
        blobs: &[(&[u8], &[u8], [u8; 32])],
    ) -> StoreResult<()> {
        if blobs.is_empty() {
            return Ok(());
        }

        // Deduplicate and sort by object_id for deterministic lock/write ordering and single spill
        // upload per unique blob; write-before-publish all spilled blobs before touching SQLite.
        let ordered = dedup_and_sort_blobs(blobs);
        let mut prepared: Vec<(Vec<u8>, Bytes, [u8; 32], Option<String>)> =
            Vec::with_capacity(ordered.len());
        for (object_id, content, sha256) in ordered {
            if self.cache.get_blob(project_id, object_id).is_some() {
                continue;
            }
            let bytes = Bytes::copy_from_slice(content);
            let key_opt = if content.len() > self.inline_threshold_bytes {
                let key = blob_object_key(&sha256);
                self.blob_store
                    .put_object(&key, bytes.clone(), &sha256)
                    .await?;
                Some(key)
            } else {
                None
            };
            prepared.push((object_id.to_vec(), bytes, sha256, key_opt));
        }

        if prepared.is_empty() {
            return Ok(());
        }

        let rows_for_sql: Vec<(Vec<u8>, Option<Vec<u8>>, Option<String>, i64, Vec<u8>)> = prepared
            .iter()
            .map(|(oid, bytes, sha256, key_opt)| {
                let inline = if key_opt.is_some() {
                    None
                } else {
                    Some(bytes.to_vec())
                };
                (
                    oid.clone(),
                    inline,
                    key_opt.clone(),
                    bytes.len() as i64,
                    sha256.to_vec(),
                )
            })
            .collect();

        let pid = project_id.to_string();
        let prefix = self.prefix.clone();
        self.with_write_tx(move |tx| {
            let mut stmt = tx.prepare_cached(&format!(
                "INSERT INTO {prefix}objects \
                 (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256) \
                 VALUES (?1, ?2, 'blob', ?3, ?4, ?5, ?6) \
                 ON CONFLICT (project_id, object_id) DO NOTHING"
            ))?;
            for (oid, inline, key_opt, size_bytes, sha_vec) in &rows_for_sql {
                stmt.execute(params![
                    &pid,
                    oid,
                    inline.as_deref(),
                    key_opt.as_deref(),
                    *size_bytes,
                    sha_vec,
                ])?;
            }
            Ok(())
        })
        .await?;

        for (oid, bytes, sha256, _) in prepared {
            self.cache.put_blob(project_id, &oid, bytes.clone(), sha256);
            self.cas_mirror.enqueue_blob(sha256, bytes);
        }
        Ok(())
    }

    async fn get_blob(&self, project_id: &str, object_id: &[u8]) -> StoreResult<Option<Bytes>> {
        if let Some((bytes, _)) = self.cache.get_blob(project_id, object_id) {
            return Ok(Some(bytes));
        }

        let pid = project_id.to_string();
        let oid = object_id.to_vec();
        let prefix = self.prefix.clone();
        let row = self
            .with_read(move |conn| {
                let res = conn
                    .query_row(
                        &format!(
                            "SELECT git_bytes, blob_key, sha256 FROM {prefix}objects \
                             WHERE project_id = ?1 AND object_id = ?2 AND kind = 'blob'"
                        ),
                        params![&pid, &oid],
                        |row| {
                            Ok((
                                row.get::<_, Option<Vec<u8>>>(0)?,
                                row.get::<_, Option<String>>(1)?,
                                row.get::<_, Option<Vec<u8>>>(2)?,
                            ))
                        },
                    )
                    .optional()?;
                Ok(res)
            })
            .await?;

        let Some((inline_bytes, blob_key, db_sha256)) = row else {
            return Ok(None);
        };

        let bytes = if let Some(raw) = inline_bytes {
            Bytes::from(raw)
        } else if let Some(key) = blob_key {
            self.blob_store.get_object(&key).await?.ok_or_else(|| {
                StoreError::Internal(format!(
                    "spilled blob missing in {} blob store at key {key:?} for object {}",
                    self.blob_store.backend_name(),
                    hex::encode(object_id)
                ))
            })?
        } else {
            return Err(StoreError::Internal(format!(
                "corrupt {}objects blob row {}: neither git_bytes nor blob_key set",
                self.prefix,
                hex::encode(object_id)
            )));
        };

        let sha256_arr = match db_sha256
            .as_deref()
            .and_then(|s| <[u8; 32]>::try_from(s).ok())
        {
            Some(arr) => arr,
            None => compute_content_sha256(&bytes),
        };
        self.cache
            .put_blob(project_id, object_id, bytes.clone(), sha256_arr);
        Ok(Some(bytes))
    }

    async fn get_blob_range(
        &self,
        project_id: &str,
        object_id: &[u8],
        offset: u64,
        length: u64,
    ) -> StoreResult<Option<(Bytes, u64)>> {
        if let Some((bytes, _)) = self.cache.get_blob(project_id, object_id) {
            return Ok(Some(slice_blob_range(bytes, offset, length)));
        }

        let pid = project_id.to_string();
        let oid = object_id.to_vec();
        let prefix = self.prefix.clone();
        let row = self
            .with_read(move |conn| {
                let res = conn
                    .query_row(
                        &format!(
                            "SELECT git_bytes, blob_key, sha256 FROM {prefix}objects \
                             WHERE project_id = ?1 AND object_id = ?2 AND kind = 'blob'"
                        ),
                        params![&pid, &oid],
                        |row| {
                            Ok((
                                row.get::<_, Option<Vec<u8>>>(0)?,
                                row.get::<_, Option<String>>(1)?,
                                row.get::<_, Option<Vec<u8>>>(2)?,
                            ))
                        },
                    )
                    .optional()?;
                Ok(res)
            })
            .await?;

        let Some((inline_bytes, blob_key, db_sha256)) = row else {
            return Ok(None);
        };

        if let Some(raw) = inline_bytes {
            let bytes = Bytes::from(raw);
            if bytes.len() <= self.cache.max_item_bytes() {
                let sha256_arr = match db_sha256
                    .as_deref()
                    .and_then(|s| <[u8; 32]>::try_from(s).ok())
                {
                    Some(arr) => arr,
                    None => compute_content_sha256(&bytes),
                };
                self.cache
                    .put_blob(project_id, object_id, bytes.clone(), sha256_arr);
            }
            return Ok(Some(slice_blob_range(bytes, offset, length)));
        }

        let Some(key) = blob_key else {
            return Err(StoreError::Internal(format!(
                "corrupt {}objects blob row {}: neither git_bytes nor blob_key set",
                self.prefix,
                hex::encode(object_id)
            )));
        };

        let (bytes, total) = self
            .blob_store
            .get_object_range(&key, offset, length)
            .await?
            .ok_or_else(|| {
                StoreError::Internal(format!(
                    "spilled blob missing in {} blob store at key {key:?} for object {}",
                    self.blob_store.backend_name(),
                    hex::encode(object_id)
                ))
            })?;
        if offset == 0 && bytes.len() as u64 == total && bytes.len() <= self.cache.max_item_bytes()
        {
            let sha256_arr = match db_sha256
                .as_deref()
                .and_then(|s| <[u8; 32]>::try_from(s).ok())
            {
                Some(arr) => arr,
                None => compute_content_sha256(&bytes),
            };
            self.cache
                .put_blob(project_id, object_id, bytes.clone(), sha256_arr);
        }
        Ok(Some((bytes, total)))
    }

    async fn get_blob_digest(
        &self,
        project_id: &str,
        object_id: &[u8],
    ) -> StoreResult<Option<([u8; 32], i64)>> {
        if let Some((bytes, sha256)) = self.cache.get_blob(project_id, object_id) {
            return Ok(Some((sha256, bytes.len() as i64)));
        }

        let pid = project_id.to_string();
        let oid = object_id.to_vec();
        let prefix = self.prefix.clone();
        let row = self
            .with_read(move |conn| {
                let res = conn
                    .query_row(
                        &format!(
                            "SELECT sha256, size_bytes FROM {prefix}objects \
                             WHERE project_id = ?1 AND object_id = ?2 AND kind = 'blob'"
                        ),
                        params![&pid, &oid],
                        |row| Ok((row.get::<_, Option<Vec<u8>>>(0)?, row.get::<_, i64>(1)?)),
                    )
                    .optional()?;
                Ok(res)
            })
            .await?;

        let Some((sha_opt, size_bytes)) = row else {
            return Ok(None);
        };
        let sha_vec = sha_opt.ok_or_else(|| {
            StoreError::Internal(format!(
                "blob row {} missing sha256 column",
                hex::encode(object_id)
            ))
        })?;
        let sha_arr: [u8; 32] = sha_vec.as_slice().try_into().map_err(|_| {
            StoreError::Internal(format!(
                "blob row {} has invalid sha256 length {}",
                hex::encode(object_id),
                sha_vec.len()
            ))
        })?;
        Ok(Some((sha_arr, size_bytes)))
    }

    async fn put_symlink(
        &self,
        project_id: &str,
        object_id: &[u8],
        target: &str,
    ) -> StoreResult<()> {
        let pid = project_id.to_string();
        let oid = object_id.to_vec();
        let target_bytes = target.as_bytes().to_vec();
        let size_bytes = target_bytes.len() as i64;
        let prefix = self.prefix.clone();

        self.with_write_tx(move |tx| {
            tx.execute(
                &format!(
                    "INSERT INTO {prefix}objects \
                     (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256) \
                     VALUES (?1, ?2, 'symlink', ?3, NULL, ?4, NULL) \
                     ON CONFLICT (project_id, object_id) DO NOTHING"
                ),
                params![&pid, &oid, &target_bytes, size_bytes],
            )?;
            Ok(())
        })
        .await?;

        self.cache
            .put_symlink(project_id, object_id, target.to_string());
        Ok(())
    }

    async fn get_symlink(&self, project_id: &str, object_id: &[u8]) -> StoreResult<Option<String>> {
        if let Some(target) = self.cache.get_symlink(project_id, object_id) {
            return Ok(Some(target));
        }

        let pid = project_id.to_string();
        let oid = object_id.to_vec();
        let prefix = self.prefix.clone();
        let row = self
            .with_read(move |conn| {
                let res = conn
                    .query_row(
                        &format!(
                            "SELECT git_bytes FROM {prefix}objects \
                             WHERE project_id = ?1 AND object_id = ?2 AND kind = 'symlink'"
                        ),
                        params![&pid, &oid],
                        |row| row.get::<_, Option<Vec<u8>>>(0),
                    )
                    .optional()?;
                Ok(res)
            })
            .await?;

        let Some(raw) = row else {
            return Ok(None);
        };
        let bytes = raw.ok_or_else(|| {
            StoreError::Internal(format!(
                "symlink {} missing git_bytes",
                hex::encode(object_id)
            ))
        })?;
        let target = String::from_utf8(bytes)
            .map_err(|e| StoreError::Internal(format!("invalid UTF-8 symlink target: {e}")))?;
        self.cache
            .put_symlink(project_id, object_id, target.clone());
        Ok(Some(target))
    }

    async fn put_tree(
        &self,
        project_id: &str,
        object_id: &[u8],
        git_tree_bytes: &[u8],
        _entries: &[TreeEntry],
    ) -> StoreResult<()> {
        if self.cache.get_tree_bytes(project_id, object_id).is_some() {
            return Ok(());
        }
        let pid = project_id.to_string();
        let oid = object_id.to_vec();
        let bytes = Bytes::copy_from_slice(git_tree_bytes);
        let raw_vec = git_tree_bytes.to_vec();
        let size_bytes = raw_vec.len() as i64;
        let prefix = self.prefix.clone();

        self.with_write_tx(move |tx| {
            tx.execute(
                &format!(
                    "INSERT INTO {prefix}objects \
                     (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256) \
                     VALUES (?1, ?2, 'tree', ?3, NULL, ?4, NULL) \
                     ON CONFLICT (project_id, object_id) DO NOTHING"
                ),
                params![&pid, &oid, &raw_vec, size_bytes],
            )?;
            Ok(())
        })
        .await?;

        self.cache.put_tree_bytes(project_id, object_id, bytes);
        Ok(())
    }

    async fn get_tree(
        &self,
        project_id: &str,
        object_id: &[u8],
    ) -> StoreResult<Option<Vec<TreeEntry>>> {
        let format = self
            .get_project(project_id)
            .await?
            .map(|p| p.object_format)
            .unwrap_or(self.default_format);

        if let Some(bytes) = self.cache.get_tree_bytes(project_id, object_id) {
            return Ok(Some(parse_git_tree_bytes(format, &bytes)?));
        }

        let pid = project_id.to_string();
        let oid = object_id.to_vec();
        let prefix = self.prefix.clone();
        let row = self
            .with_read(move |conn| {
                let res = conn
                    .query_row(
                        &format!(
                            "SELECT git_bytes FROM {prefix}objects \
                             WHERE project_id = ?1 AND object_id = ?2 AND kind = 'tree'"
                        ),
                        params![&pid, &oid],
                        |row| row.get::<_, Option<Vec<u8>>>(0),
                    )
                    .optional()?;
                Ok(res)
            })
            .await?;

        let Some(raw) = row else {
            return Ok(None);
        };
        let bytes = Bytes::from(raw.ok_or_else(|| {
            StoreError::Internal(format!("tree {} missing git_bytes", hex::encode(object_id)))
        })?);
        let parsed = parse_git_tree_bytes(format, &bytes)?;
        self.cache.put_tree_bytes(project_id, object_id, bytes);
        Ok(Some(parsed))
    }

    async fn put_commit(
        &self,
        project_id: &str,
        object_id: &[u8],
        git_commit_bytes: &[u8],
        extras: &CommitExtras,
    ) -> StoreResult<()> {
        let proto_data = extras.commit_proto.encode_to_vec();
        if let Some(cached) = self.cache.get_commit_extras(project_id, object_id) {
            if cached.change_id != extras.change_id
                || cached.commit_proto.encode_to_vec() != proto_data
            {
                return Err(StoreError::AlreadyExists(format!(
                    "commit extras mismatch for commit {}",
                    hex::encode(object_id)
                )));
            }
            return Ok(());
        }
        let pid = project_id.to_string();
        let oid = object_id.to_vec();
        let git_bytes = git_commit_bytes.to_vec();
        let size_bytes = git_bytes.len() as i64;
        let change_id = extras.change_id.clone();
        let author_repo_id = extras.author_repo_id.clone();
        let actor_sub = extras.actor_sub.clone();
        let actor_uid = extras.actor_uid.clone();
        let created_at = extras.created_at_unix_ms;
        let prefix = self.prefix.clone();
        let weight = git_commit_bytes.len().max(proto_data.len());

        let inserted = self
            .with_write_tx(move |tx| {
                tx.execute(
                    &format!(
                        "INSERT INTO {prefix}objects \
                         (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256) \
                         VALUES (?1, ?2, 'commit', ?3, NULL, ?4, NULL) \
                         ON CONFLICT (project_id, object_id) DO NOTHING"
                    ),
                    params![&pid, &oid, &git_bytes, size_bytes],
                )?;
                let n = tx.execute(
                    &format!(
                        "INSERT INTO {prefix}commit_extras \
                         (project_id, commit_id, change_id, data, author_repo_id, actor_sub, actor_uid, created_at) \
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) \
                         ON CONFLICT (project_id, commit_id) DO NOTHING"
                    ),
                    params![
                        &pid,
                        &oid,
                        &change_id,
                        &proto_data,
                        &author_repo_id,
                        actor_sub.as_deref(),
                        actor_uid.as_deref(),
                        created_at,
                    ],
                )?;
                if n == 0 {
                    let (existing_change_id, existing_data): (Vec<u8>, Vec<u8>) = tx
                        .query_row(
                            &format!(
                                "SELECT change_id, data FROM {prefix}commit_extras \
                                 WHERE project_id = ?1 AND commit_id = ?2"
                            ),
                            params![&pid, &oid],
                            |row| Ok((row.get(0)?, row.get(1)?)),
                        )
                        .optional()?
                        .ok_or_else(|| {
                            StoreError::Internal(format!(
                                "commit extras {} vanished after conflict",
                                hex::encode(&oid)
                            ))
                        })?;
                    if existing_change_id != change_id || existing_data != proto_data {
                        return Err(TxAttemptError::Domain(StoreError::AlreadyExists(format!(
                            "commit extras mismatch for commit {}",
                            hex::encode(&oid)
                        ))));
                    }
                }
                Ok(n)
            })
            .await?;

        if inserted > 0 {
            self.metrics.record_commit(project_id);
        }
        self.cache
            .put_commit_extras(project_id, object_id, Arc::new(extras.clone()), weight);
        Ok(())
    }

    async fn get_commit(&self, project_id: &str, object_id: &[u8]) -> StoreResult<Option<Commit>> {
        Ok(self
            .get_commit_extras(project_id, object_id)
            .await?
            .map(|e| e.commit_proto))
    }

    async fn get_commit_extras(
        &self,
        project_id: &str,
        object_id: &[u8],
    ) -> StoreResult<Option<CommitExtras>> {
        if let Some(cached) = self.cache.get_commit_extras(project_id, object_id) {
            return Ok(Some((*cached).clone()));
        }

        let pid = project_id.to_string();
        let oid = object_id.to_vec();
        let prefix = self.prefix.clone();
        let row = self
            .with_read(move |conn| {
                let res = conn
                    .query_row(
                        &format!(
                            "SELECT change_id, data, author_repo_id, actor_sub, actor_uid, created_at \
                             FROM {prefix}commit_extras WHERE project_id = ?1 AND commit_id = ?2"
                        ),
                        params![&pid, &oid],
                        |row| {
                            Ok((
                                row.get::<_, Vec<u8>>(0)?,
                                row.get::<_, Vec<u8>>(1)?,
                                row.get::<_, String>(2)?,
                                row.get::<_, Option<String>>(3)?,
                                row.get::<_, Option<String>>(4)?,
                                row.get::<_, i64>(5)?,
                            ))
                        },
                    )
                    .optional()?;
                Ok(res)
            })
            .await?;

        let Some((change_id, data, author_repo_id, actor_sub, actor_uid, created_at)) = row else {
            return Ok(None);
        };

        let weight = data.len();
        let commit_proto = Commit::decode(data.as_slice())
            .map_err(|e| StoreError::Internal(format!("decode Commit proto: {e}")))?;
        let extras = CommitExtras {
            project_id: project_id.to_string(),
            commit_id: object_id.to_vec(),
            change_id,
            commit_proto,
            author_repo_id,
            actor_sub,
            actor_uid,
            created_at_unix_ms: created_at,
        };
        self.cache
            .put_commit_extras(project_id, object_id, Arc::new(extras.clone()), weight);
        Ok(Some(extras))
    }

    async fn count_commits(&self, project_id: Option<&str>) -> StoreResult<i64> {
        let filter = project_id
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        let prefix = self.prefix.clone();
        self.with_read(move |conn| {
            let count: i64 = match filter {
                Some(ref pid) => conn.query_row(
                    &format!("SELECT COUNT(*) FROM {prefix}commit_extras WHERE project_id = ?1"),
                    params![pid],
                    |row| row.get(0),
                )?,
                None => conn.query_row(
                    &format!("SELECT COUNT(*) FROM {prefix}commit_extras"),
                    [],
                    |row| row.get(0),
                )?,
            };
            Ok(count)
        })
        .await
    }

    async fn ping(&self) -> StoreResult<()> {
        self.with_read(|conn| {
            let _: i64 = conn.query_row("SELECT 1", [], |row| row.get(0))?;
            Ok(())
        })
        .await
    }

    fn blob_store_handle(&self) -> Option<Arc<dyn BlobStore>> {
        Some(self.blob_store.clone())
    }

    fn supports_blob_ref(&self) -> bool {
        true
    }

    async fn put_blob_ref(
        &self,
        project_id: &str,
        object_id: &[u8],
        blob_key: &str,
        size_bytes: u64,
        sha256: [u8; 32],
    ) -> StoreResult<()> {
        crate::store::blob_store::validate_blob_key_path(blob_key)?;
        let size_i64 = i64::try_from(size_bytes).map_err(|_| {
            StoreError::InvalidArgument(format!("blob size {size_bytes} exceeds i64::MAX"))
        })?;
        let pid = project_id.to_string();
        let oid = object_id.to_vec();
        let key = blob_key.to_string();
        let sha = sha256.to_vec();
        let prefix = self.prefix.clone();
        self.with_write_tx(move |tx| {
            tx.execute(
                &format!(
                    "INSERT INTO {prefix}objects \
                     (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256) \
                     VALUES (?1, ?2, 'blob', NULL, ?3, ?4, ?5) \
                     ON CONFLICT (project_id, object_id) DO NOTHING"
                ),
                params![&pid, &oid, &key, size_i64, &sha],
            )?;
            Ok(())
        })
        .await
    }

    async fn list_commit_ids_in_range(
        &self,
        project_id: &str,
        low: &[u8],
        high: Option<&[u8]>,
        limit: usize,
    ) -> StoreResult<Vec<Vec<u8>>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let pid = project_id.to_string();
        let low_vec = low.to_vec();
        let high_vec = high.map(|h| h.to_vec());
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        let prefix = self.prefix.clone();
        self.with_read(move |conn| {
            let mut out = Vec::new();
            if let Some(hi) = high_vec {
                let mut stmt = conn.prepare(&format!(
                    "SELECT commit_id FROM {prefix}commit_extras \
                     WHERE project_id = ?1 AND commit_id >= ?2 AND commit_id < ?3 \
                     ORDER BY commit_id ASC LIMIT ?4"
                ))?;
                let rows = stmt.query_map(params![&pid, &low_vec, &hi, limit_i64], |r| r.get(0))?;
                for row in rows {
                    out.push(row?);
                }
            } else {
                let mut stmt = conn.prepare(&format!(
                    "SELECT commit_id FROM {prefix}commit_extras \
                     WHERE project_id = ?1 AND commit_id >= ?2 \
                     ORDER BY commit_id ASC LIMIT ?3"
                ))?;
                let rows = stmt.query_map(params![&pid, &low_vec, limit_i64], |r| r.get(0))?;
                for row in rows {
                    out.push(row?);
                }
            }
            Ok(out)
        })
        .await
    }

    async fn graph_commit_ancestors(
        &self,
        project_id: &str,
        commit_id: &[u8],
        max_depth: u32,
    ) -> StoreResult<Vec<Vec<u8>>> {
        crate::store::bfs_commit_ancestors(self, project_id, commit_id, max_depth).await
    }

    async fn graph_tree_objects(
        &self,
        project_id: &str,
        root_tree_id: &[u8],
        max_depth: u32,
    ) -> StoreResult<Vec<Vec<u8>>> {
        crate::store::bfs_tree_objects(self, project_id, root_tree_id, max_depth).await
    }

    async fn graph_commit_parents(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> StoreResult<Vec<Vec<u8>>> {
        crate::store::direct_commit_parents(self, project_id, commit_id).await
    }
}

#[async_trait]
impl OpStore for SqliteStore {
    async fn get_operation(&self, repo_id: &str, op_id: &[u8]) -> StoreResult<Option<Operation>> {
        if let Some(op) = self.cache.get_operation(repo_id, op_id) {
            return Ok(Some(op));
        }
        let repo_key = compute_repo_key(repo_id);
        let oid = op_id.to_vec();
        let prefix = self.prefix.clone();
        let data = self
            .with_read(move |conn| {
                let res = conn
                    .query_row(
                        &format!(
                            "SELECT data FROM {prefix}operations WHERE repo_key = ?1 AND op_id = ?2"
                        ),
                        params![&repo_key, &oid],
                        |row| row.get::<_, Vec<u8>>(0),
                    )
                    .optional()?;
                Ok(res)
            })
            .await?;

        let Some(data) = data else {
            return Ok(None);
        };
        let op = Operation::decode(data.as_slice())
            .map_err(|e| StoreError::Internal(format!("decode Operation proto: {e}")))?;
        self.cache.put_operation(repo_id, op_id, op.clone());
        Ok(Some(op))
    }

    async fn put_operation(&self, repo_id: &str, op_id: &[u8], op: &Operation) -> StoreResult<()> {
        let repo_key = compute_repo_key(repo_id);
        let oid = op_id.to_vec();
        let data = op.encode_to_vec();
        let prefix = self.prefix.clone();

        self.with_write_tx(move |tx| {
            tx.execute(
                &format!(
                    "INSERT INTO {prefix}operations (repo_key, op_id, data) \
                     VALUES (?1, ?2, ?3) ON CONFLICT (repo_key, op_id) DO NOTHING"
                ),
                params![&repo_key, &oid, &data],
            )?;
            Ok(())
        })
        .await?;

        self.cache.put_operation(repo_id, op_id, op.clone());
        Ok(())
    }

    async fn get_view(&self, _repo_id: &str, view_id: &[u8]) -> StoreResult<Option<View>> {
        if let Some(view) = self.cache.get_view(view_id) {
            return Ok(Some(view));
        }
        let vid = view_id.to_vec();
        let prefix = self.prefix.clone();
        let data = self
            .with_read(move |conn| {
                let res = conn
                    .query_row(
                        &format!("SELECT data FROM {prefix}views WHERE view_id = ?1"),
                        params![&vid],
                        |row| row.get::<_, Vec<u8>>(0),
                    )
                    .optional()?;
                Ok(res)
            })
            .await?;

        let Some(data) = data else {
            return Ok(None);
        };
        let view = View::decode(data.as_slice())
            .map_err(|e| StoreError::Internal(format!("decode View proto: {e}")))?;
        self.cache.put_view(view_id, view.clone());
        Ok(Some(view))
    }

    async fn put_view(&self, _repo_id: &str, view_id: &[u8], view: &View) -> StoreResult<()> {
        let vid = view_id.to_vec();
        let data = view.encode_to_vec();
        let prefix = self.prefix.clone();

        self.with_write_tx(move |tx| {
            tx.execute(
                &format!(
                    "INSERT INTO {prefix}views (view_id, data) \
                     VALUES (?1, ?2) ON CONFLICT (view_id) DO NOTHING"
                ),
                params![&vid, &data],
            )?;
            Ok(())
        })
        .await?;

        self.cache.put_view(view_id, view.clone());
        Ok(())
    }

    async fn list_operation_ids_in_range(
        &self,
        repo_id: &str,
        low: &[u8],
        high: Option<&[u8]>,
        limit: usize,
    ) -> StoreResult<Vec<Vec<u8>>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let repo_key = compute_repo_key(repo_id);
        let low_vec = low.to_vec();
        let high_vec = high.map(|h| h.to_vec());
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        let prefix = self.prefix.clone();
        self.with_read(move |conn| {
            let mut out = Vec::new();
            if let Some(hi) = high_vec {
                let mut stmt = conn.prepare(&format!(
                    "SELECT op_id FROM {prefix}operations \
                     WHERE repo_key = ?1 AND op_id >= ?2 AND op_id < ?3 \
                     ORDER BY op_id ASC LIMIT ?4"
                ))?;
                let rows =
                    stmt.query_map(params![&repo_key, &low_vec, &hi, limit_i64], |r| r.get(0))?;
                for row in rows {
                    out.push(row?);
                }
            } else {
                let mut stmt = conn.prepare(&format!(
                    "SELECT op_id FROM {prefix}operations \
                     WHERE repo_key = ?1 AND op_id >= ?2 \
                     ORDER BY op_id ASC LIMIT ?3"
                ))?;
                let rows = stmt.query_map(params![&repo_key, &low_vec, limit_i64], |r| r.get(0))?;
                for row in rows {
                    out.push(row?);
                }
            }
            Ok(out)
        })
        .await
    }
}

#[async_trait]
impl OpHeadsStore for SqliteStore {
    async fn get_op_heads(&self, repo_id: &str) -> StoreResult<Vec<Vec<u8>>> {
        let repo_key = compute_repo_key(repo_id);
        let prefix = self.prefix.clone();
        let rows = self
            .with_read(move |conn| {
                let mut stmt = conn.prepare_cached(&format!(
                    "SELECT op_id FROM {prefix}op_heads WHERE repo_key = ?1 ORDER BY op_id ASC"
                ))?;
                let mut out = Vec::new();
                let mut iter = stmt.query(params![&repo_key])?;
                while let Some(row) = iter.next()? {
                    out.push(row.get::<_, Vec<u8>>(0)?);
                }
                Ok(out)
            })
            .await?;

        if rows.is_empty() {
            Ok(vec![ROOT_OPERATION_ID_BYTES.to_vec()])
        } else {
            Ok(rows)
        }
    }

    async fn update_op_heads(
        &self,
        repo_id: &str,
        old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> StoreResult<Vec<Vec<u8>>> {
        if repo_id.is_empty() {
            return Err(StoreError::InvalidArgument(
                "repo_id must not be empty".into(),
            ));
        }
        let sorted_removes = fold_op_head_delta(old_ids, new_id)?;
        let repo_key = compute_repo_key(repo_id);
        let new_id_owned = new_id.to_vec();
        let prefix = self.prefix.clone();

        self.with_write_tx(move |tx| {
            {
                let mut del_stmt = tx.prepare_cached(&format!(
                    "DELETE FROM {prefix}op_heads WHERE repo_key = ?1 AND op_id = ?2"
                ))?;
                for old_id in &sorted_removes {
                    del_stmt.execute(params![&repo_key, old_id])?;
                }
            }

            tx.execute(
                &format!(
                    "INSERT INTO {prefix}op_heads (repo_key, op_id) \
                     VALUES (?1, ?2) ON CONFLICT (repo_key, op_id) DO NOTHING"
                ),
                params![&repo_key, &new_id_owned],
            )?;

            let mut sel_stmt = tx.prepare_cached(&format!(
                "SELECT op_id FROM {prefix}op_heads WHERE repo_key = ?1 ORDER BY op_id ASC"
            ))?;
            let mut heads = Vec::new();
            let mut rows = sel_stmt.query(params![&repo_key])?;
            while let Some(row) = rows.next()? {
                heads.push(row.get::<_, Vec<u8>>(0)?);
            }
            Ok(heads)
        })
        .await
    }

    async fn compare_and_swap_op_heads(
        &self,
        repo_id: &str,
        expected_heads: &[Vec<u8>],
        new_head: &[u8],
    ) -> StoreResult<()> {
        let deletes = validate_cas_op_heads_args(repo_id, expected_heads, new_head)?;
        let repo_key = compute_repo_key(repo_id);
        let expected_owned = expected_heads.to_vec();
        let new_head_owned = new_head.to_vec();
        let new_already_expected = expected_heads.iter().any(|h| h.as_slice() == new_head);
        let rid = repo_id.to_string();
        let prefix = self.prefix.clone();

        self.with_write_tx(move |tx| {
            let live = {
                let mut sel_stmt = tx.prepare_cached(&format!(
                    "SELECT op_id FROM {prefix}op_heads WHERE repo_key = ?1 ORDER BY op_id ASC"
                ))?;
                let mut out = Vec::new();
                let mut rows = sel_stmt.query(params![&repo_key])?;
                while let Some(row) = rows.next()? {
                    out.push(row.get::<_, Vec<u8>>(0)?);
                }
                out
            };

            if live != expected_owned {
                return Err(TxAttemptError::Domain(StoreError::SerializationConflict(format!(
                    "op heads CAS mismatch on repo {rid:?}: expected {} head(s), found {} live head(s)",
                    expected_owned.len(),
                    live.len()
                ))));
            }

            {
                let mut del_stmt = tx.prepare_cached(&format!(
                    "DELETE FROM {prefix}op_heads WHERE repo_key = ?1 AND op_id = ?2"
                ))?;
                for old_id in &deletes {
                    let affected = del_stmt.execute(params![&repo_key, old_id])?;
                    if affected != 1 {
                        return Err(TxAttemptError::Domain(StoreError::SerializationConflict(
                            format!(
                                "op head {} changed concurrently during CAS on repo {rid:?}",
                                hex::encode(old_id)
                            ),
                        )));
                    }
                }
            }

            if !new_already_expected {
                tx.execute(
                    &format!(
                        "INSERT INTO {prefix}op_heads (repo_key, op_id) \
                         VALUES (?1, ?2) ON CONFLICT (repo_key, op_id) DO NOTHING"
                    ),
                    params![&repo_key, &new_head_owned],
                )?;
            }
            Ok(())
        })
        .await
    }
}

#[async_trait]
impl WorkspaceStore for SqliteStore {
    async fn get_workspace_state(&self, workspace_id: &str) -> StoreResult<Option<WcStateRecord>> {
        let wc_key = compute_wc_key(workspace_id);
        let prefix = self.prefix.clone();
        let raw = self
            .with_read(move |conn| {
                let res = conn
                    .query_row(
                        &format!(
                            "SELECT s.wc_key, s.workspace_id, s.project_id, s.repo_key, r.repo_id, \
                                    s.wc_commit_id, s.at_op_id, s.applied_seq, s.owner_sub, s.owner_uid, s.updated_at \
                             FROM {prefix}wc_state s \
                             LEFT JOIN {prefix}repos r ON r.repo_key = s.repo_key \
                             WHERE s.wc_key = ?1"
                        ),
                        params![&wc_key],
                        |row| {
                            Ok((
                                row.get::<_, Vec<u8>>(0)?,
                                row.get::<_, String>(1)?,
                                row.get::<_, String>(2)?,
                                row.get::<_, Vec<u8>>(3)?,
                                row.get::<_, Option<String>>(4)?,
                                row.get::<_, Vec<u8>>(5)?,
                                row.get::<_, Vec<u8>>(6)?,
                                row.get::<_, i64>(7)?,
                                row.get::<_, String>(8)?,
                                row.get::<_, Option<String>>(9)?,
                                row.get::<_, i64>(10)?,
                            ))
                        },
                    )
                    .optional()?;
                Ok(res)
            })
            .await?;

        Ok(raw.map(
            |(
                db_wc_key,
                db_ws_id,
                project_id,
                repo_key,
                joined_repo_id,
                wc_commit_id,
                at_op_id,
                applied_seq,
                owner_sub,
                owner_uid,
                updated_at_unix_ms,
            )| {
                let repo_id = Self::recover_repo_id(&repo_key, joined_repo_id);
                let workspace_name = self.recover_workspace_name(&db_ws_id, &repo_id);
                WcStateRecord {
                    wc_key: db_wc_key,
                    workspace_id: db_ws_id,
                    project_id,
                    repo_id,
                    workspace_name,
                    wc_commit_id,
                    at_op_id,
                    applied_seq,
                    owner_sub,
                    owner_uid,
                    updated_at_unix_ms,
                }
            },
        ))
    }

    async fn upsert_workspace_state(&self, state: &WcStateRecord) -> StoreResult<()> {
        let wc_key = compute_wc_key(&state.workspace_id);
        let repo_key = compute_repo_key(&state.repo_id);
        let state_cl = state.clone();
        let prefix = self.prefix.clone();

        self.with_write_tx(move |tx| {
            tx.execute(
                &format!(
                    "INSERT INTO {prefix}wc_state \
                     (wc_key, workspace_id, project_id, repo_key, wc_commit_id, at_op_id, applied_seq, owner_sub, owner_uid, updated_at) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10) \
                     ON CONFLICT (wc_key) DO UPDATE SET \
                         workspace_id = excluded.workspace_id, \
                         project_id = excluded.project_id, \
                         repo_key = excluded.repo_key, \
                         wc_commit_id = excluded.wc_commit_id, \
                         at_op_id = excluded.at_op_id, \
                         applied_seq = excluded.applied_seq, \
                         owner_sub = excluded.owner_sub, \
                         owner_uid = excluded.owner_uid, \
                         updated_at = excluded.updated_at"
                ),
                params![
                    &wc_key,
                    &state_cl.workspace_id,
                    &state_cl.project_id,
                    &repo_key,
                    &state_cl.wc_commit_id,
                    &state_cl.at_op_id,
                    state_cl.applied_seq,
                    &state_cl.owner_sub,
                    state_cl.owner_uid.as_deref(),
                    state_cl.updated_at_unix_ms,
                ],
            )?;
            Ok(())
        })
        .await?;

        self.workspace_names
            .insert(state.workspace_id.clone(), state.workspace_name.clone());
        self.update_held_wc_version(
            &state.workspace_id,
            state.wc_commit_id.clone(),
            state.at_op_id.clone(),
        );
        self.notifier_for(&state.workspace_id).notify_waiters();
        Ok(())
    }

    async fn delete_workspace(&self, workspace_id: &str) -> StoreResult<bool> {
        let wc_key = compute_wc_key(workspace_id);
        let wc_key_for_sql = wc_key.clone();
        let prefix = self.prefix.clone();

        let deleted = self
            .with_write_tx(move |tx| {
                tx.execute(
                    &format!("DELETE FROM {prefix}wc_changes WHERE wc_key = ?1"),
                    params![&wc_key_for_sql],
                )?;
                let n = tx.execute(
                    &format!("DELETE FROM {prefix}wc_state WHERE wc_key = ?1"),
                    params![&wc_key_for_sql],
                )?;
                Ok(n > 0)
            })
            .await?;

        self.workspace_names.remove(workspace_id);
        self.synthetic_wc_sizes.retain(|(k, _), _| k != &wc_key);
        Ok(deleted)
    }

    async fn count_active_workspaces(&self, project_id: Option<&str>) -> StoreResult<i64> {
        let filter = project_id
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        let prefix = self.prefix.clone();
        self.with_read(move |conn| {
            let count: i64 = match filter {
                Some(ref pid) => conn.query_row(
                    &format!("SELECT COUNT(*) FROM {prefix}wc_state WHERE project_id = ?1"),
                    params![pid],
                    |row| row.get(0),
                )?,
                None => conn.query_row(
                    &format!("SELECT COUNT(*) FROM {prefix}wc_state"),
                    [],
                    |row| row.get(0),
                )?,
            };
            Ok(count)
        })
        .await
    }

    async fn list_projects_for_owner(&self, owner_sub: &str) -> StoreResult<Vec<String>> {
        if owner_sub.is_empty() {
            return Ok(Vec::new());
        }
        let owner = owner_sub.to_string();
        let prefix = self.prefix.clone();
        self.with_read(move |conn| {
            let mut stmt = conn.prepare_cached(&format!(
                "SELECT DISTINCT project_id FROM {prefix}wc_state \
                 WHERE owner_sub = ?1 AND project_id <> '' \
                 ORDER BY project_id"
            ))?;
            let mut out = Vec::new();
            let mut rows = stmt.query(params![&owner])?;
            while let Some(row) = rows.next()? {
                out.push(row.get::<_, String>(0)?);
            }
            Ok(out)
        })
        .await
    }

    async fn write_wc_changes(
        &self,
        workspace_id: &str,
        first_seq: i64,
        entries: &[PendingWcChange],
        max_pending_bytes: i64,
    ) -> StoreResult<WriteChangesOutcome> {
        for (idx, e) in entries.iter().enumerate() {
            let expected = first_seq + idx as i64;
            if e.seq != expected {
                return Err(StoreError::InvalidArgument(format!(
                    "non-consecutive ChangeEntry.seq={}, expected {expected}",
                    e.seq
                )));
            }
        }

        let wc_key = compute_wc_key(workspace_id);
        let ws_id = workspace_id.to_string();
        let entries_owned = entries.to_vec();
        let prefix = self.prefix.clone();

        // Snapshot synthetic size hints for this workspace so the blocking SQLite tx stays
        // self-contained.
        let synthetic_snapshot: BTreeMap<String, (i64, i64)> = self
            .synthetic_wc_sizes
            .iter()
            .filter(|e| e.key().0 == wc_key)
            .map(|e| (e.key().1.clone(), *e.value()))
            .collect();

        let wc_key_for_sql = wc_key.clone();
        let outcome = self
            .with_write_tx(move |tx| {
                let state_row: Option<(String, i64)> = tx
                    .query_row(
                        &format!(
                            "SELECT project_id, applied_seq FROM {prefix}wc_state WHERE wc_key = ?1"
                        ),
                        params![&wc_key_for_sql],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional()?;
                let Some((project_id, current_applied_seq)) = state_row else {
                    return Err(TxAttemptError::Domain(StoreError::NotFound(format!(
                        "workspace {ws_id:?} not found"
                    ))));
                };
                let expected_first = current_applied_seq + 1;
                if first_seq != expected_first {
                    return Err(TxAttemptError::Domain(StoreError::FailedPrecondition(
                        format!(
                            "sequence gap or out-of-order WriteChanges on {ws_id:?}: first_seq={first_seq}, expected {expected_first}"
                        ),
                    )));
                }

                let mut candidate_sizes: BTreeMap<String, i64> = BTreeMap::new();
                {
                    let mut stmt = tx.prepare(&format!(
                        "SELECT c.path, c.seq, c.kind, o.size_bytes \
                         FROM {prefix}wc_changes c \
                         LEFT JOIN {prefix}objects o \
                           ON o.project_id = ?2 AND o.object_id = c.object_id \
                         WHERE c.wc_key = ?1"
                    ))?;
                    let mut rows = stmt.query(params![&wc_key_for_sql, &project_id])?;
                    while let Some(r) = rows.next()? {
                        let path: String = r.get(0)?;
                        let seq: i64 = r.get(1)?;
                        let kind_str: String = r.get(2)?;
                        let joined_sz: Option<i64> = r.get(3)?;
                        let kind =
                            WcChangeKind::from_db_str(&kind_str).unwrap_or(WcChangeKind::File);
                        let sz = if kind == WcChangeKind::Delete {
                            0
                        } else if let Some(jsz) = joined_sz {
                            jsz
                        } else if let Some(&(hint_seq, hint_sz)) = synthetic_snapshot.get(&path) {
                            if hint_seq == seq {
                                hint_sz
                            } else {
                                0
                            }
                        } else {
                            0
                        };
                        candidate_sizes.insert(path, sz);
                    }
                }

                for e in &entries_owned {
                    let sz = if e.kind == WcChangeKind::Delete {
                        0
                    } else if e.size_bytes > 0 {
                        e.size_bytes
                    } else if let Some(ref oid) = e.object_id {
                        tx.query_row(
                            &format!(
                                "SELECT size_bytes FROM {prefix}objects \
                                 WHERE project_id = ?1 AND object_id = ?2"
                            ),
                            params![&project_id, oid],
                            |row| row.get::<_, i64>(0),
                        )
                        .optional()?
                        .unwrap_or(0)
                    } else {
                        0
                    };
                    candidate_sizes.insert(e.path.clone(), sz);
                }

                let pending_bytes: i64 = candidate_sizes.values().sum();
                if pending_bytes > max_pending_bytes {
                    return Err(TxAttemptError::Domain(StoreError::ResourceExhausted(
                        format!(
                            "workspace {ws_id:?} pending change list ({pending_bytes} bytes) exceeds maxPendingBytes ({max_pending_bytes})"
                        ),
                    )));
                }

                let new_applied_seq = if entries_owned.is_empty() {
                    current_applied_seq
                } else {
                    first_seq + entries_owned.len() as i64 - 1
                };
                let now_ms = Utc::now().timestamp_millis();

                let mut deduped: BTreeMap<&str, &PendingWcChange> = BTreeMap::new();
                for e in &entries_owned {
                    deduped.insert(e.path.as_str(), e);
                }

                {
                    let mut up_stmt = tx.prepare_cached(&format!(
                        "INSERT INTO {prefix}wc_changes (wc_key, path, seq, kind, object_id) \
                         VALUES (?1, ?2, ?3, ?4, ?5) \
                         ON CONFLICT (wc_key, path) DO UPDATE SET \
                             seq = excluded.seq, \
                             kind = excluded.kind, \
                             object_id = excluded.object_id"
                    ))?;
                    for e in deduped.into_values() {
                        up_stmt.execute(params![
                            &wc_key_for_sql,
                            &e.path,
                            e.seq,
                            e.kind.as_str(),
                            e.object_id.as_deref(),
                        ])?;
                    }
                }

                tx.execute(
                    &format!(
                        "UPDATE {prefix}wc_state SET applied_seq = ?2, updated_at = ?3 WHERE wc_key = ?1"
                    ),
                    params![&wc_key_for_sql, new_applied_seq, now_ms],
                )?;

                Ok(WriteChangesOutcome {
                    applied_seq: new_applied_seq,
                    pending_bytes,
                })
            })
            .await?;

        for e in entries {
            let key = (wc_key.clone(), e.path.clone());
            if e.kind == WcChangeKind::Delete {
                self.synthetic_wc_sizes.remove(&key);
            } else if e.size_bytes > 0 {
                self.synthetic_wc_sizes.insert(key, (e.seq, e.size_bytes));
            }
        }
        self.metrics.record_wc_pending_bytes(outcome.pending_bytes);
        self.notifier_for(workspace_id).notify_waiters();
        Ok(outcome)
    }

    async fn wait_for_seq(
        &self,
        workspace_id: &str,
        min_seq: i64,
        timeout: Duration,
    ) -> StoreResult<WcStateRecord> {
        let deadline = tokio::time::Instant::now() + timeout;
        let notifier = self.notifier_for(workspace_id);
        loop {
            let notified = notifier.notified();
            let state = self
                .get_workspace_state(workspace_id)
                .await?
                .ok_or_else(|| {
                    StoreError::NotFound(format!("workspace {workspace_id:?} not found"))
                })?;
            if state.applied_seq >= min_seq {
                return Ok(state);
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(StoreError::DeadlineExceeded(format!(
                    "timed out waiting for min_seq={min_seq} on workspace {workspace_id:?}"
                )));
            }
            let remaining = deadline - now;
            let _ = tokio::time::timeout(remaining.min(Duration::from_millis(25)), notified).await;
        }
    }

    async fn lock_workspace(&self, workspace_id: &str) -> StoreResult<Box<dyn WorkspaceLockGuard>> {
        let mutex = self
            .wc_locks
            .entry(workspace_id.to_string())
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone();
        let local_guard = mutex.lock_owned().await;
        let held = Arc::new(HeldSqliteLock {
            expected_version: SyncMutex::new(None),
        });
        self.held_locks
            .insert(workspace_id.to_string(), held.clone());
        Ok(Box::new(SqliteWorkspaceLockGuard {
            workspace_id: workspace_id.to_string(),
            held,
            registry: self.held_locks.clone(),
            _local_guard: local_guard,
        }))
    }

    async fn lock_and_get_workspace_state(
        &self,
        workspace_id: &str,
    ) -> StoreResult<Option<(Box<dyn WorkspaceLockGuard>, WcStateRecord)>> {
        let mutex = self
            .wc_locks
            .entry(workspace_id.to_string())
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone();
        let local_guard = mutex.lock_owned().await;
        let Some(rec) = self.get_workspace_state(workspace_id).await? else {
            drop(local_guard);
            return Ok(None);
        };
        let held = Arc::new(HeldSqliteLock {
            expected_version: SyncMutex::new(Some((
                rec.wc_commit_id.clone(),
                rec.at_op_id.clone(),
            ))),
        });
        self.held_locks
            .insert(workspace_id.to_string(), held.clone());
        let guard: Box<dyn WorkspaceLockGuard> = Box::new(SqliteWorkspaceLockGuard {
            workspace_id: workspace_id.to_string(),
            held,
            registry: self.held_locks.clone(),
            _local_guard: local_guard,
        });
        Ok(Some((guard, rec)))
    }

    async fn list_pending_changes(&self, workspace_id: &str) -> StoreResult<Vec<PendingWcChange>> {
        let wc_key = compute_wc_key(workspace_id);
        let wc_key_for_sql = wc_key.clone();
        let prefix = self.prefix.clone();

        let rows = self
            .with_read(move |conn| {
                let mut stmt = conn.prepare_cached(&format!(
                    "SELECT c.path, c.seq, c.kind, c.object_id, o.size_bytes \
                     FROM {prefix}wc_changes c \
                     JOIN {prefix}wc_state s ON s.wc_key = c.wc_key \
                     LEFT JOIN {prefix}objects o \
                       ON o.project_id = s.project_id AND o.object_id = c.object_id \
                     WHERE c.wc_key = ?1 \
                     ORDER BY c.path ASC"
                ))?;
                let mut out = Vec::new();
                let mut iter = stmt.query(params![&wc_key_for_sql])?;
                while let Some(r) = iter.next()? {
                    out.push((
                        r.get::<_, String>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, Option<Vec<u8>>>(3)?,
                        r.get::<_, Option<i64>>(4)?,
                    ));
                }
                Ok(out)
            })
            .await?;

        let mut out = Vec::with_capacity(rows.len());
        for (path, seq, kind_str, object_id, joined_sz) in rows {
            let kind = WcChangeKind::from_db_str(&kind_str).ok_or_else(|| {
                StoreError::Internal(format!(
                    "unknown WcChangeKind {kind_str:?} in {}wc_changes",
                    self.prefix
                ))
            })?;
            let size_bytes = self.resolve_pending_size(&wc_key, &path, seq, &kind, joined_sz);
            out.push(PendingWcChange {
                path,
                seq,
                kind,
                object_id,
                size_bytes,
            });
        }
        Ok(out)
    }

    async fn commit_workspace_snapshot_and_state(
        &self,
        workspace_id: &str,
        state: &WcStateRecord,
        snapshotted_max_seq: Option<i64>,
    ) -> StoreResult<()> {
        let wc_key = compute_wc_key(workspace_id);
        let repo_key = compute_repo_key(&state.repo_id);
        let ws_id = workspace_id.to_string();
        let state_cl = state.clone();
        let expected_version = self.expected_wc_version(workspace_id);
        let prefix = self.prefix.clone();
        let wc_key_for_sql = wc_key.clone();

        self.with_write_tx(move |tx| {
            let existing: Option<(i64, Vec<u8>, Vec<u8>)> = tx
                .query_row(
                    &format!(
                        "SELECT applied_seq, wc_commit_id, at_op_id \
                         FROM {prefix}wc_state WHERE wc_key = ?1"
                    ),
                    params![&wc_key_for_sql],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()?;

            if let Some((ref exp_wc, ref exp_op)) = expected_version {
                let matched = existing
                    .as_ref()
                    .is_some_and(|(_, cur_wc, cur_op)| cur_wc == exp_wc && cur_op == exp_op);
                if !matched {
                    return Err(TxAttemptError::Domain(StoreError::SerializationConflict(
                        format!("concurrent workspace update detected on {ws_id:?}"),
                    )));
                }
            }

            let effective_applied_seq = match (existing.map(|(seq, _, _)| seq), snapshotted_max_seq)
            {
                (Some(cur), Some(_)) => cur.max(state_cl.applied_seq),
                _ => state_cl.applied_seq,
            };

            tx.execute(
                &format!(
                    "INSERT INTO {prefix}wc_state \
                     (wc_key, workspace_id, project_id, repo_key, wc_commit_id, at_op_id, applied_seq, owner_sub, owner_uid, updated_at) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10) \
                     ON CONFLICT (wc_key) DO UPDATE SET \
                         workspace_id = excluded.workspace_id, \
                         project_id = excluded.project_id, \
                         repo_key = excluded.repo_key, \
                         wc_commit_id = excluded.wc_commit_id, \
                         at_op_id = excluded.at_op_id, \
                         applied_seq = excluded.applied_seq, \
                         owner_sub = excluded.owner_sub, \
                         owner_uid = excluded.owner_uid, \
                         updated_at = excluded.updated_at"
                ),
                params![
                    &wc_key_for_sql,
                    &ws_id,
                    &state_cl.project_id,
                    &repo_key,
                    &state_cl.wc_commit_id,
                    &state_cl.at_op_id,
                    effective_applied_seq,
                    &state_cl.owner_sub,
                    state_cl.owner_uid.as_deref(),
                    state_cl.updated_at_unix_ms,
                ],
            )?;

            if let Some(max_seq) = snapshotted_max_seq {
                tx.execute(
                    &format!("DELETE FROM {prefix}wc_changes WHERE wc_key = ?1 AND seq <= ?2"),
                    params![&wc_key_for_sql, max_seq],
                )?;
            }
            Ok(())
        })
        .await?;

        self.workspace_names
            .insert(workspace_id.to_string(), state.workspace_name.clone());
        self.update_held_wc_version(
            workspace_id,
            state.wc_commit_id.clone(),
            state.at_op_id.clone(),
        );
        if let Some(max_seq) = snapshotted_max_seq {
            self.synthetic_wc_sizes
                .retain(|(k, _), (seq, _)| k != &wc_key || *seq > max_seq);
        }
        self.notifier_for(workspace_id).notify_waiters();
        Ok(())
    }

    async fn commit_workspace_snapshot_state_and_repo_data(
        &self,
        workspace_id: &str,
        state: &WcStateRecord,
        snapshotted_max_seq: Option<i64>,
        repo_workspace_data: &[u8],
    ) -> StoreResult<()> {
        let wc_key = compute_wc_key(workspace_id);
        let repo_key = compute_repo_key(&state.repo_id);
        let ws_id = workspace_id.to_string();
        let state_cl = state.clone();
        let repo_ws_bytes = repo_workspace_data.to_vec();
        let expected_version = self.expected_wc_version(workspace_id);
        let prefix = self.prefix.clone();
        let wc_key_for_sql = wc_key.clone();

        self.with_write_tx(move |tx| {
            let existing: Option<(i64, Vec<u8>, Vec<u8>)> = tx
                .query_row(
                    &format!(
                        "SELECT applied_seq, wc_commit_id, at_op_id \
                         FROM {prefix}wc_state WHERE wc_key = ?1"
                    ),
                    params![&wc_key_for_sql],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()?;

            if let Some((ref exp_wc, ref exp_op)) = expected_version {
                let matched = existing
                    .as_ref()
                    .is_some_and(|(_, cur_wc, cur_op)| cur_wc == exp_wc && cur_op == exp_op);
                if !matched {
                    return Err(TxAttemptError::Domain(StoreError::SerializationConflict(
                        format!("concurrent workspace update detected on {ws_id:?}"),
                    )));
                }
            }

            let effective_applied_seq = match (existing.map(|(seq, _, _)| seq), snapshotted_max_seq)
            {
                (Some(cur), Some(_)) => cur.max(state_cl.applied_seq),
                _ => state_cl.applied_seq,
            };

            tx.execute(
                &format!(
                    "INSERT INTO {prefix}wc_state \
                     (wc_key, workspace_id, project_id, repo_key, wc_commit_id, at_op_id, applied_seq, owner_sub, owner_uid, updated_at) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10) \
                     ON CONFLICT (wc_key) DO UPDATE SET \
                         workspace_id = excluded.workspace_id, \
                         project_id = excluded.project_id, \
                         repo_key = excluded.repo_key, \
                         wc_commit_id = excluded.wc_commit_id, \
                         at_op_id = excluded.at_op_id, \
                         applied_seq = excluded.applied_seq, \
                         owner_sub = excluded.owner_sub, \
                         owner_uid = excluded.owner_uid, \
                         updated_at = excluded.updated_at"
                ),
                params![
                    &wc_key_for_sql,
                    &ws_id,
                    &state_cl.project_id,
                    &repo_key,
                    &state_cl.wc_commit_id,
                    &state_cl.at_op_id,
                    effective_applied_seq,
                    &state_cl.owner_sub,
                    state_cl.owner_uid.as_deref(),
                    state_cl.updated_at_unix_ms,
                ],
            )?;

            tx.execute(
                &format!(
                    "INSERT INTO {prefix}workspaces (repo_key, workspace_name, data) \
                     VALUES (?1, ?2, ?3) \
                     ON CONFLICT (repo_key, workspace_name) DO UPDATE SET data = excluded.data"
                ),
                params![&repo_key, &state_cl.workspace_name, &repo_ws_bytes],
            )?;

            if let Some(max_seq) = snapshotted_max_seq {
                tx.execute(
                    &format!("DELETE FROM {prefix}wc_changes WHERE wc_key = ?1 AND seq <= ?2"),
                    params![&wc_key_for_sql, max_seq],
                )?;
            }
            Ok(())
        })
        .await?;

        self.workspace_names
            .insert(workspace_id.to_string(), state.workspace_name.clone());
        self.update_held_wc_version(
            workspace_id,
            state.wc_commit_id.clone(),
            state.at_op_id.clone(),
        );
        if let Some(max_seq) = snapshotted_max_seq {
            self.synthetic_wc_sizes
                .retain(|(k, _), (seq, _)| k != &wc_key || *seq > max_seq);
        }
        self.notifier_for(workspace_id).notify_waiters();
        Ok(())
    }

    async fn put_repo_workspace_data(
        &self,
        repo_id: &str,
        workspace_name: &str,
        data: &[u8],
    ) -> StoreResult<()> {
        let repo_key = compute_repo_key(repo_id);
        let ws_name = workspace_name.to_string();
        let data_vec = data.to_vec();
        let prefix = self.prefix.clone();

        self.with_write_tx(move |tx| {
            tx.execute(
                &format!(
                    "INSERT INTO {prefix}workspaces (repo_key, workspace_name, data) \
                     VALUES (?1, ?2, ?3) \
                     ON CONFLICT (repo_key, workspace_name) DO UPDATE SET data = excluded.data"
                ),
                params![&repo_key, &ws_name, &data_vec],
            )?;
            Ok(())
        })
        .await
    }

    async fn get_repo_workspace_data(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<Option<Vec<u8>>> {
        let repo_key = compute_repo_key(repo_id);
        let ws_name = workspace_name.to_string();
        let prefix = self.prefix.clone();
        self.with_read(move |conn| {
            let res = conn
                .query_row(
                    &format!(
                        "SELECT data FROM {prefix}workspaces \
                         WHERE repo_key = ?1 AND workspace_name = ?2"
                    ),
                    params![&repo_key, &ws_name],
                    |row| row.get::<_, Vec<u8>>(0),
                )
                .optional()?;
            Ok(res)
        })
        .await
    }
}

#[cfg(test)]
mod sqlite_hardening_tests {
    use super::*;
    use crate::cas_mirror::build_cas_mirror;
    use crate::config::{BlobStoreBackendKind, StoreBackendKind};
    use crate::hash_utils::{
        compute_content_sha256, compute_git_blob_hash_with_format, empty_tree_id_bytes,
        root_commit_id_bytes, serialize_and_hash_git_commit,
    };
    use jjserver_proto::commit_store::backend::{Signature, Timestamp};

    fn test_tempdir(prefix: &str) -> tempfile::TempDir {
        let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let candidate = std::env::temp_dir();
        let base = if candidate.is_absolute() && !candidate.starts_with(&manifest_dir) {
            candidate
        } else {
            PathBuf::from("/tmp")
        };
        std::fs::create_dir_all(&base).expect("create test tempdir base");
        tempfile::Builder::new()
            .prefix(prefix)
            .tempdir_in(base)
            .expect("create tempdir")
    }

    fn sqlite_test_config(dir: &Path, table_prefix: &str) -> ServerConfig {
        ServerConfig {
            store_backend: StoreBackendKind::Sqlite,
            sqlite_path: Some(dir.join("jjserver.sqlite")),
            db_table_prefix: table_prefix.to_string(),
            blob_store_backend: BlobStoreBackendKind::Local,
            blob_store_dir: Some(dir.join("blobs")),
            blob_inline_threshold_bytes: 16384,
            ..ServerConfig::default()
        }
    }

    fn open_real_sqlite(cfg: &ServerConfig) -> Arc<SqliteStore> {
        let metrics = MetricsRegistry::new();
        let cas = build_cas_mirror(cfg, metrics.clone()).expect("build cas mirror");
        SqliteStore::from_config(cfg, cas, metrics).expect("open real sqlite store")
    }

    #[tokio::test]
    async fn migration_creates_repos_project_index_for_default_and_custom_prefix() {
        let tmp = test_tempdir("jj-sqlite-idx-");
        for prefix in ["cc_", "sp_"] {
            let db_path = tmp.path().join(format!("{prefix}test.sqlite"));
            run_migrations_at_path(&db_path, prefix).expect("run sqlite migrations");
            let conn = open_reader_connection(&db_path).expect("open reader");
            let idx_name = format!("idx_{prefix}repos_project");
            let tbl_name = format!("{prefix}repos");
            let count: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ?1 AND tbl_name = ?2",
                    params![&idx_name, &tbl_name],
                    |r| r.get(0),
                )
                .expect("query sqlite_master");
            assert_eq!(count, 1, "expected index {idx_name} on {tbl_name}");
        }
    }

    #[tokio::test]
    async fn put_blobs_batch_deduplicates_and_sorts_real_inline_and_spilled_blobs() {
        let tmp = test_tempdir("jj-sqlite-batch-");
        let cfg = sqlite_test_config(tmp.path(), "cc_");
        let store = open_real_sqlite(&cfg);
        store
            .register_project("proj-batch", ProjectFormat::Sha1)
            .await
            .expect("register project");

        let b1 = b"first real blob payload\n".to_vec();
        let b2 = vec![0x5Au8; 20 * 1024]; // > 16 KiB threshold -> LocalDiskBlobStore
        let b3 = b"third real blob payload\n".to_vec();
        let items: Vec<(Vec<u8>, Vec<u8>, [u8; 32])> = [b1, b2, b3]
            .into_iter()
            .map(|data| {
                let oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &data);
                let sha = compute_content_sha256(&data);
                (oid, data, sha)
            })
            .collect();

        // Pass unsorted with explicit duplicates.
        let batch_refs: Vec<(&[u8], &[u8], [u8; 32])> = vec![
            (items[2].0.as_slice(), items[2].1.as_slice(), items[2].2),
            (items[0].0.as_slice(), items[0].1.as_slice(), items[0].2),
            (items[1].0.as_slice(), items[1].1.as_slice(), items[1].2),
            (items[1].0.as_slice(), items[1].1.as_slice(), items[1].2),
            (items[0].0.as_slice(), items[0].1.as_slice(), items[0].2),
        ];
        store
            .put_blobs_batch("proj-batch", &batch_refs)
            .await
            .expect("put_blobs_batch");

        // Verify from a fresh cold-cache SqliteStore handle.
        let cold = open_real_sqlite(&cfg);
        for (oid, expected, _) in &items {
            let got = cold
                .get_blob("proj-batch", oid)
                .await
                .expect("get_blob")
                .expect("present");
            assert_eq!(got.as_ref(), expected.as_slice());
        }
    }

    #[tokio::test]
    async fn put_commit_idempotent_retry_vs_collision_already_exists() {
        let tmp = test_tempdir("jj-sqlite-commit-");
        let cfg = sqlite_test_config(tmp.path(), "cc_");
        let store = open_real_sqlite(&cfg);
        store
            .register_project("proj-c", ProjectFormat::Sha1)
            .await
            .expect("register project");

        let mut proto = Commit {
            commit_id: Vec::new(),
            change_id: vec![0x11u8; 16],
            parent_commit_ids: vec![root_commit_id_bytes(ProjectFormat::Sha1)],
            root_tree_id: vec![empty_tree_id_bytes(ProjectFormat::Sha1)],
            description: "commit collision check\n".to_string(),
            author: Some(Signature {
                name: "Dev".to_string(),
                email: "dev@example.com".to_string(),
                timestamp: Some(Timestamp {
                    millis_since_epoch: 1_700_000_000_000,
                    tz_offset: 0,
                }),
            }),
            committer: Some(Signature {
                name: "Dev".to_string(),
                email: "dev@example.com".to_string(),
                timestamp: Some(Timestamp {
                    millis_since_epoch: 1_700_000_000_000,
                    tz_offset: 0,
                }),
            }),
            predecessors: Vec::new(),
            conflict_labels: Vec::new(),
            secure_sig: None,
        };
        let (git_bytes, cid) =
            serialize_and_hash_git_commit(ProjectFormat::Sha1, &proto).expect("hash commit");
        proto.commit_id = cid.clone();

        let base_extras = CommitExtras {
            project_id: "proj-c".to_string(),
            commit_id: cid.clone(),
            change_id: vec![0x11u8; 16],
            commit_proto: proto.clone(),
            author_repo_id: "repo-1".to_string(),
            actor_sub: Some("actor-a".to_string()),
            actor_uid: Some("uid-a".to_string()),
            created_at_unix_ms: 1_700_000_000_000,
        };

        store
            .put_commit("proj-c", &cid, &git_bytes, &base_extras)
            .await
            .expect("initial put");

        // Idempotent retry with differing attribution metadata succeeds on both warm & cold store.
        let mut retry_extras = base_extras.clone();
        retry_extras.author_repo_id = "repo-2".to_string();
        retry_extras.actor_sub = Some("actor-b".to_string());
        retry_extras.created_at_unix_ms = 1_700_000_099_000;
        store
            .put_commit("proj-c", &cid, &git_bytes, &retry_extras)
            .await
            .expect("warm retry");

        let cold = open_real_sqlite(&cfg);
        cold.put_commit("proj-c", &cid, &git_bytes, &retry_extras)
            .await
            .expect("cold retry");

        // Diverging change_id -> AlreadyExists (warm and cold).
        let mut bad_change = base_extras.clone();
        bad_change.change_id = vec![0x22u8; 16];
        let err = store
            .put_commit("proj-c", &cid, &git_bytes, &bad_change)
            .await
            .unwrap_err();
        assert!(
            matches!(err, StoreError::AlreadyExists(_)),
            "expected AlreadyExists, got {err:?}"
        );
        let cold2 = open_real_sqlite(&cfg);
        let err = cold2
            .put_commit("proj-c", &cid, &git_bytes, &bad_change)
            .await
            .unwrap_err();
        assert!(
            matches!(err, StoreError::AlreadyExists(_)),
            "expected AlreadyExists, got {err:?}"
        );

        // Diverging encoded Commit proto data -> AlreadyExists (warm and cold).
        let mut bad_data = base_extras.clone();
        bad_data.commit_proto.description = "tampered description\n".to_string();
        let err = store
            .put_commit("proj-c", &cid, &git_bytes, &bad_data)
            .await
            .unwrap_err();
        assert!(
            matches!(err, StoreError::AlreadyExists(_)),
            "expected AlreadyExists, got {err:?}"
        );
        let cold3 = open_real_sqlite(&cfg);
        let err = cold3
            .put_commit("proj-c", &cid, &git_bytes, &bad_data)
            .await
            .unwrap_err();
        assert!(
            matches!(err, StoreError::AlreadyExists(_)),
            "expected AlreadyExists, got {err:?}"
        );

        assert_eq!(cold3.count_commits(Some("proj-c")).await.expect("count"), 1);
    }

    fn sqlite_stores(store: Arc<SqliteStore>) -> Stores {
        Stores {
            objects: store.clone(),
            ops: store.clone(),
            op_heads: store.clone(),
            workspaces: store,
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn put_real_commit_and_op(
        stores: &Stores,
        project_id: &str,
        repo_id: &str,
        parent_commit_id: &[u8],
        parent_op_ids: &[Vec<u8>],
        tag: &str,
        ts_ms: i64,
        change_seed: u16,
        bookmark: Option<&str>,
    ) -> (Vec<u8>, Vec<u8>) {
        use crate::hash_utils::{hash_operation, hash_view, serialize_and_hash_git_tree};
        use jjserver_proto::commit_store::backend::{self as pb_backend, tree_value, TreeValue};
        use jjserver_proto::commit_store::op_store::{OperationMetadata, RefTarget, RefTargetTerm};
        use std::collections::HashMap;

        let content = format!("real-blob-{tag}\n").into_bytes();
        let blob_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &content);
        let blob_sha = compute_content_sha256(&content);
        stores
            .objects
            .put_blob(project_id, &blob_oid, &content, blob_sha)
            .await
            .expect("put_blob");

        let entries = vec![TreeEntry {
            name: format!("{tag}.txt"),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(pb_backend::File {
                    id: blob_oid,
                    executable: false,
                    copy_id: Vec::new(),
                })),
            }),
        }];
        let (tree_bytes, tree_oid) =
            serialize_and_hash_git_tree(ProjectFormat::Sha1, &entries).expect("hash tree");
        stores
            .objects
            .put_tree(project_id, &tree_oid, &tree_bytes, &entries)
            .await
            .expect("put_tree");

        let mut change_id = [0u8; 16];
        change_id[0..2].copy_from_slice(&change_seed.to_be_bytes());
        change_id[15] = 1;
        let mut proto = Commit {
            commit_id: Vec::new(),
            change_id: change_id.to_vec(),
            parent_commit_ids: vec![parent_commit_id.to_vec()],
            root_tree_id: vec![tree_oid],
            description: format!("commit {tag}\n"),
            author: Some(Signature {
                name: format!("Writer {tag}"),
                email: format!("{tag}@jjserver.local"),
                timestamp: Some(Timestamp {
                    millis_since_epoch: ts_ms,
                    tz_offset: 0,
                }),
            }),
            committer: Some(Signature {
                name: format!("Writer {tag}"),
                email: format!("{tag}@jjserver.local"),
                timestamp: Some(Timestamp {
                    millis_since_epoch: ts_ms,
                    tz_offset: 0,
                }),
            }),
            predecessors: Vec::new(),
            conflict_labels: Vec::new(),
            secure_sig: None,
        };
        let (git_bytes, cid) =
            serialize_and_hash_git_commit(ProjectFormat::Sha1, &proto).expect("hash commit");
        proto.commit_id = cid.clone();
        stores
            .objects
            .put_commit(
                project_id,
                &cid,
                &git_bytes,
                &CommitExtras {
                    project_id: project_id.to_string(),
                    commit_id: cid.clone(),
                    change_id: change_id.to_vec(),
                    commit_proto: proto,
                    author_repo_id: repo_id.to_string(),
                    actor_sub: Some(format!("actor/{tag}")),
                    actor_uid: None,
                    created_at_unix_ms: ts_ms,
                },
            )
            .await
            .expect("put_commit");

        let mut local_bookmarks = HashMap::new();
        if let Some(bm) = bookmark {
            local_bookmarks.insert(
                bm.to_string(),
                RefTarget {
                    removes: Vec::new(),
                    adds: vec![RefTargetTerm {
                        commit_id: cid.clone(),
                    }],
                },
            );
        }
        let view = View {
            head_ids: vec![cid.clone()],
            wc_commit_ids: HashMap::new(),
            local_bookmarks,
            remote_bookmarks: HashMap::new(),
        };
        let view_id = hash_view(&view);
        stores
            .ops
            .put_view(repo_id, &view_id, &view)
            .await
            .expect("put_view");

        let op = Operation {
            view_id,
            parents: parent_op_ids.to_vec(),
            metadata: Some(OperationMetadata {
                start_time_millis: ts_ms,
                end_time_millis: ts_ms + 1,
                description: format!("op {tag}"),
                hostname: "jj-server".to_string(),
                username: tag.to_string(),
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
            .put_operation(repo_id, &op_id, &op)
            .await
            .expect("put_operation");
        (cid, op_id)
    }

    #[tokio::test]
    async fn cl2_ping_blob_range_additive_delta_pure_read_and_cas_exact_order() {
        let tmp = test_tempdir("jj-sqlite-cl2-cas-");
        let cfg = sqlite_test_config(tmp.path(), "cc_");
        let store = open_real_sqlite(&cfg);
        store.ping().await.expect("sqlite ping");

        let proj = "proj-cl2";
        let repo = "repo-cl2";
        store
            .register_project(proj, ProjectFormat::Sha1)
            .await
            .expect("register project");
        store
            .register_repo(proj, repo)
            .await
            .expect("register repo");

        // Verify default ObjectStore::get_blob_range hook on real stored blobs.
        let payload = b"0123456789abcdef".to_vec();
        let oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &payload);
        store
            .put_blob(proj, &oid, &payload, compute_content_sha256(&payload))
            .await
            .unwrap();
        assert_eq!(
            store.get_blob_range(proj, &oid, 4, 6).await.unwrap(),
            Some((Bytes::from_static(b"456789"), 16))
        );
        assert_eq!(
            store.get_blob_range(proj, &oid, 10, 0).await.unwrap(),
            Some((Bytes::from_static(b"abcdef"), 16))
        );
        assert_eq!(
            store.get_blob_range(proj, &oid, 16, 4).await.unwrap(),
            Some((Bytes::new(), 16))
        );
        assert_eq!(
            store
                .get_blob_range(proj, &[0xFFu8; 20], 0, 8)
                .await
                .unwrap(),
            None
        );

        let empty_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, b"");
        store
            .put_blob(proj, &empty_oid, b"", compute_content_sha256(b""))
            .await
            .unwrap();
        assert_eq!(
            store.get_blob_range(proj, &empty_oid, 0, 0).await.unwrap(),
            Some((Bytes::new(), 0))
        );

        // Initial GetOpHeads returns synthetic root without mutating cc_op_heads; CAS against empty
        // table must reject with SerializationConflict (gRPC ABORTED).
        let h1 = vec![0x11u8; 16];
        let h2 = vec![0x22u8; 16];
        let h3 = vec![0x33u8; 16];
        let merged = vec![0x99u8; 16];
        assert_eq!(
            store.get_op_heads(repo).await.unwrap(),
            vec![ROOT_OPERATION_ID_BYTES.to_vec()]
        );
        let empty_cas = store
            .compare_and_swap_op_heads(repo, std::slice::from_ref(&h1), &merged)
            .await;
        assert!(matches!(
            empty_cas,
            Err(StoreError::SerializationConflict(_))
        ));
        assert_eq!(
            tonic::Status::from(empty_cas.unwrap_err()).code(),
            tonic::Code::Aborted
        );

        // Reject invalid CAS arguments with InvalidArgument.
        assert!(matches!(
            store.compare_and_swap_op_heads(repo, &[], &merged).await,
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(matches!(
            store
                .compare_and_swap_op_heads(repo, std::slice::from_ref(&h1), &[])
                .await,
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(matches!(
            store
                .compare_and_swap_op_heads(repo, &[Vec::new()], &merged)
                .await,
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(matches!(
            store
                .compare_and_swap_op_heads("", std::slice::from_ref(&h1), &merged)
                .await,
            Err(StoreError::InvalidArgument(_))
        ));

        // Additive delta folding: duplicate old_ids and self-add new_id in old_ids preserve new_id.
        let cur = store
            .update_op_heads(repo, std::slice::from_ref(&h1), &h1)
            .await
            .unwrap();
        assert_eq!(cur, vec![h1.clone()]);
        let cur = store.update_op_heads(repo, &[], &h2).await.unwrap();
        assert_eq!(cur, vec![h1.clone(), h2.clone()]);
        let cur = store
            .update_op_heads(repo, &[h3.clone(), h3.clone()], &h3)
            .await
            .unwrap();
        assert_eq!(cur, vec![h1.clone(), h2.clone(), h3.clone()]);

        // GetOpHeads is pure read-only and returns exact ascending order without collapsing heads.
        assert_eq!(
            store.get_op_heads(repo).await.unwrap(),
            vec![h1.clone(), h2.clone(), h3.clone()]
        );
        assert_eq!(
            store.get_op_heads(repo).await.unwrap(),
            vec![h1.clone(), h2.clone(), h3.clone()]
        );

        // CAS requires exact ordered match (rejects unsorted, partial, or duplicate lists).
        assert!(matches!(
            store
                .compare_and_swap_op_heads(repo, &[h2.clone(), h1.clone(), h3.clone()], &merged)
                .await,
            Err(StoreError::SerializationConflict(_))
        ));
        assert!(matches!(
            store
                .compare_and_swap_op_heads(repo, &[h1.clone(), h2.clone()], &merged)
                .await,
            Err(StoreError::SerializationConflict(_))
        ));
        assert!(matches!(
            store
                .compare_and_swap_op_heads(repo, &[h1.clone(), h1.clone(), h2.clone()], &merged)
                .await,
            Err(StoreError::SerializationConflict(_))
        ));

        // Exact ordered match atomically replaces [h1, h2, h3] with [merged].
        store
            .compare_and_swap_op_heads(repo, &[h1.clone(), h2.clone(), h3.clone()], &merged)
            .await
            .expect("exact-order CAS must succeed");
        assert_eq!(
            store.get_op_heads(repo).await.unwrap(),
            vec![merged.clone()]
        );

        // Ancestor-prune style CAS where new_head is already in expected_heads.
        store.update_op_heads(repo, &[], &h1).await.unwrap();
        store
            .compare_and_swap_op_heads(repo, &[h1, merged.clone()], &merged)
            .await
            .expect("in-set CAS prune must succeed");
        assert_eq!(store.get_op_heads(repo).await.unwrap(), vec![merged]);
    }

    #[tokio::test]
    async fn cl2_reconcile_fast_path_ancestor_prune_kill_switch_and_caps() {
        use crate::jj_engine::{
            analyze_op_heads_ancestry_with_caps, build_server_user_settings, reconcile_op_heads,
            CommitWriteAttribution, MAX_RECONCILE_OP_HEADS,
        };
        use crate::traits::CallerIdentity;
        use crate::workspaces::handle_reconcile_op_heads;
        use crate::AppState;

        let tmp = test_tempdir("jj-sqlite-cl2-rec-");
        let idx_dir = tmp.path().join("idx");
        let mut cfg = sqlite_test_config(tmp.path(), "cc_");
        cfg.index_cache_dir = Some(idx_dir.clone());
        let store = open_real_sqlite(&cfg);
        let stores = sqlite_stores(store.clone());

        let proj = "proj-rec";
        let repo = "repo-rec";
        store
            .register_project(proj, ProjectFormat::Sha1)
            .await
            .unwrap();
        store.register_repo(proj, repo).await.unwrap();

        let root_cid = root_commit_id_bytes(ProjectFormat::Sha1);
        let root_op = vec![ROOT_OPERATION_ID_BYTES.to_vec()];
        let (c1, op1) = put_real_commit_and_op(
            &stores,
            proj,
            repo,
            &root_cid,
            &root_op,
            "base",
            1_700_000_000_000,
            1,
            Some("main"),
        )
        .await;
        store.update_op_heads(repo, &[], &op1).await.unwrap();

        let settings = build_server_user_settings("Tester", "t@jjserver.local").unwrap();
        let attr = CommitWriteAttribution {
            author_repo_id: repo.to_string(),
            actor_sub: Some("tester".to_string()),
            actor_uid: None,
        };

        // 1. Single-head fast path returns reconciled=false, merged_head_count=1 with no write.
        let fast = reconcile_op_heads(
            &stores,
            proj,
            repo,
            ProjectFormat::Sha1,
            attr.clone(),
            &settings,
            &idx_dir,
            None,
        )
        .await
        .expect("single-head fast path");
        assert_eq!(fast.op_head_id, op1);
        assert!(!fast.reconciled);
        assert_eq!(fast.merged_head_count, 1);

        // 2. Ancestor-only multi-head state [op1, op2] (op2 -> op1) prunes op1 without merge op.
        let (c2, op2) = put_real_commit_and_op(
            &stores,
            proj,
            repo,
            &c1,
            std::slice::from_ref(&op1),
            "child",
            1_700_000_001_000,
            2,
            Some("main"),
        )
        .await;
        store.update_op_heads(repo, &[], &op2).await.unwrap();
        assert_eq!(store.get_op_heads(repo).await.unwrap().len(), 2);

        let pruned = reconcile_op_heads(
            &stores,
            proj,
            repo,
            ProjectFormat::Sha1,
            attr.clone(),
            &settings,
            &idx_dir,
            None,
        )
        .await
        .expect("ancestor prune");
        assert_eq!(pruned.op_head_id, op2);
        assert!(pruned.reconciled);
        assert_eq!(pruned.merged_head_count, 2);
        assert_eq!(store.get_op_heads(repo).await.unwrap(), vec![op2.clone()]);

        // 3. Kill switch via RECONCILE_OP_HEADS_BLOCKED_REPOS returns PERMISSION_DENIED.
        let mut blocked_cfg = cfg.clone();
        blocked_cfg.reconcile_op_heads_blocked_repos = vec![repo.to_string()];
        let blocked_state = AppState::from_config(blocked_cfg)
            .await
            .expect("blocked AppState");
        let caller = CallerIdentity::ServiceAccount {
            sub: "system:serviceaccount:jj-server-system:seed".to_string(),
            namespace: "jj-server-system".to_string(),
            name: "seed".to_string(),
        };
        let status = handle_reconcile_op_heads(&blocked_state, &caller, proj, repo)
            .await
            .expect_err("blocked repo must fail");
        assert_eq!(status.code(), tonic::Code::PermissionDenied);

        // Unblocked handler hits 1-head fast path and rejects mismatched project_id with NOT_FOUND.
        let open_state = AppState::from_config(cfg.clone())
            .await
            .expect("open AppState");
        let ok = handle_reconcile_op_heads(&open_state, &caller, proj, repo)
            .await
            .unwrap();
        assert_eq!(ok.op_head_id, op2);
        assert!(!ok.reconciled);
        assert_eq!(ok.merged_head_count, 1);
        let wrong_proj = handle_reconcile_op_heads(&open_state, &caller, "other-proj", repo)
            .await
            .unwrap_err();
        assert_eq!(wrong_proj.code(), tonic::Code::NotFound);

        // 4. Edge cap, propagation-step cap, and cycle detection on real SQLite operation rows.
        let (c_m2, op_m2) = put_real_commit_and_op(
            &stores,
            proj,
            repo,
            &c2,
            &[op2.clone(), op1.clone()],
            "m2",
            1_700_000_002_000,
            3,
            None,
        )
        .await;
        let (_, op_ha) = put_real_commit_and_op(
            &stores,
            proj,
            repo,
            &c_m2,
            std::slice::from_ref(&op_m2),
            "ha",
            1_700_000_003_000,
            4,
            None,
        )
        .await;
        let (c_mid, op_mid) = put_real_commit_and_op(
            &stores,
            proj,
            repo,
            &c_m2,
            std::slice::from_ref(&op_m2),
            "mid",
            1_700_000_004_000,
            5,
            None,
        )
        .await;
        let (_, op_hb) = put_real_commit_and_op(
            &stores,
            proj,
            repo,
            &c_mid,
            std::slice::from_ref(&op_mid),
            "hb",
            1_700_000_005_000,
            6,
            None,
        )
        .await;

        let edge_err = analyze_op_heads_ancestry_with_caps(
            &*stores.ops,
            repo,
            &[op_ha.clone(), op_hb.clone()],
            MAX_RECONCILE_OP_HEADS,
            1,
            100,
            100,
        )
        .await
        .expect_err("edge cap must trigger");
        assert!(matches!(edge_err, StoreError::FailedPrecondition(_)));

        let prop_err = analyze_op_heads_ancestry_with_caps(
            &*stores.ops,
            repo,
            &[op_ha, op_hb],
            MAX_RECONCILE_OP_HEADS,
            100,
            1,
            100,
        )
        .await
        .expect_err("prop-step cap must trigger");
        assert!(matches!(prop_err, StoreError::FailedPrecondition(_)));

        // Corrupted 2-cycle detection returns Internal.
        let cyc_a = vec![0xA1u8; 16];
        let cyc_b = vec![0xB2u8; 16];
        let cyc_op_a = Operation {
            parents: vec![cyc_b.clone()],
            ..Default::default()
        };
        let cyc_op_b = Operation {
            parents: vec![cyc_a.clone()],
            ..Default::default()
        };
        store.put_operation(repo, &cyc_a, &cyc_op_a).await.unwrap();
        store.put_operation(repo, &cyc_b, &cyc_op_b).await.unwrap();
        let cyc_err = analyze_op_heads_ancestry_with_caps(
            &*stores.ops,
            repo,
            &[cyc_a, cyc_b],
            MAX_RECONCILE_OP_HEADS,
            100,
            100,
            100,
        )
        .await
        .expect_err("2-cycle must fail");
        assert!(matches!(cyc_err, StoreError::Internal(_)));

        // 5. > 256 heads cap returns FailedPrecondition (gRPC FAILED_PRECONDITION).
        let cap_repo = "repo-cap-257";
        store.register_repo(proj, cap_repo).await.unwrap();
        for i in 0..=(MAX_RECONCILE_OP_HEADS as u16) {
            let mut op_id = vec![0u8; 16];
            op_id[0..2].copy_from_slice(&(i + 1).to_be_bytes());
            store.update_op_heads(cap_repo, &[], &op_id).await.unwrap();
        }
        assert_eq!(
            store.get_op_heads(cap_repo).await.unwrap().len(),
            MAX_RECONCILE_OP_HEADS + 1
        );
        let head_cap_err = reconcile_op_heads(
            &stores,
            proj,
            cap_repo,
            ProjectFormat::Sha1,
            attr,
            &settings,
            &idx_dir,
            None,
        )
        .await
        .expect_err("257 heads must exceed cap");
        assert!(matches!(head_cap_err, StoreError::FailedPrecondition(_)));
        assert_eq!(
            tonic::Status::from(head_cap_err).code(),
            tonic::Code::FailedPrecondition
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn cl2_64_concurrent_writers_and_reconcilers_stress() {
        use crate::jj_engine::{
            build_server_user_settings, load_and_reconcile_repo_at_head, reconcile_op_heads,
            CommitWriteAttribution,
        };
        use jj_lib::backend::CommitId;
        use jj_lib::ref_name::RefName;
        use std::collections::HashSet;
        use tokio::sync::Barrier;

        const NUM_WRITERS: usize = 64;
        const NUM_RECONCILERS: usize = 4;

        let tmp = test_tempdir("jj-sqlite-cl2-64w-");
        let cfg = sqlite_test_config(tmp.path(), "cc_");
        let store = open_real_sqlite(&cfg);
        let stores = sqlite_stores(store.clone());

        let proj = "proj-stress";
        let repo = "repo-stress";
        store
            .register_project(proj, ProjectFormat::Sha1)
            .await
            .unwrap();
        store.register_repo(proj, repo).await.unwrap();

        let root_cid = root_commit_id_bytes(ProjectFormat::Sha1);
        let (base_cid, base_op) = put_real_commit_and_op(
            &stores,
            proj,
            repo,
            &root_cid,
            &[ROOT_OPERATION_ID_BYTES.to_vec()],
            "base",
            1_700_000_000_000,
            1,
            None,
        )
        .await;
        store.update_op_heads(repo, &[], &base_op).await.unwrap();

        let barrier = Arc::new(Barrier::new(NUM_WRITERS + NUM_RECONCILERS));
        let mut writer_handles = Vec::with_capacity(NUM_WRITERS);
        for i in 0..NUM_WRITERS {
            let st = stores.clone();
            let bar = barrier.clone();
            let bc = base_cid.clone();
            let bo = base_op.clone();
            writer_handles.push(tokio::spawn(async move {
                let tag = format!("w-{i}");
                let (cid, op_id) = put_real_commit_and_op(
                    &st,
                    proj,
                    repo,
                    &bc,
                    std::slice::from_ref(&bo),
                    &tag,
                    1_700_000_001_000 + (i as i64) * 1000,
                    (i as u16) + 2,
                    Some(&tag),
                )
                .await;
                bar.wait().await;
                st.op_heads
                    .update_op_heads(repo, &[bo], &op_id)
                    .await
                    .expect("lock-free update_op_heads must succeed");
                (i, cid)
            }));
        }

        let rt_handle = tokio::runtime::Handle::current();
        let mut rec_handles = Vec::with_capacity(NUM_RECONCILERS);
        for r in 0..NUM_RECONCILERS {
            let st = stores.clone();
            let bar = barrier.clone();
            let rt = rt_handle.clone();
            let idx_dir = tmp.path().join(format!("idx-rec-{r}"));
            rec_handles.push(tokio::task::spawn_blocking(move || {
                rt.block_on(async move {
                    let settings =
                        build_server_user_settings("Reconciler", "rec@jjserver.local").unwrap();
                    let attr = CommitWriteAttribution {
                        author_repo_id: repo.to_string(),
                        actor_sub: Some(format!("reconciler-{r}")),
                        actor_uid: None,
                    };
                    bar.wait().await;
                    for round in 0..2u64 {
                        tokio::time::sleep(Duration::from_millis((r as u64) * 3 + round * 5)).await;
                        match reconcile_op_heads(
                            &st,
                            proj,
                            repo,
                            ProjectFormat::Sha1,
                            attr.clone(),
                            &settings,
                            &idx_dir,
                            None,
                        )
                        .await
                        {
                            Ok(_) | Err(StoreError::SerializationConflict(_)) => {}
                            Err(other) => panic!("unexpected reconciler error: {other:?}"),
                        }
                    }
                });
            }));
        }

        let mut expected_commits = HashSet::with_capacity(NUM_WRITERS);
        let mut expected_bookmarks = Vec::with_capacity(NUM_WRITERS);
        for h in writer_handles {
            let (i, cid) = h.await.expect("writer join");
            let jid = CommitId::from_bytes(&cid);
            expected_commits.insert(jid.clone());
            expected_bookmarks.push((format!("w-{i}"), jid));
        }
        for h in rec_handles {
            h.await.expect("reconciler join");
        }

        // Final reconciliation converges to strictly 1 head with all 64 commits and bookmarks
        // intact.
        let final_idx = tmp.path().join("idx-final");
        let settings = build_server_user_settings("Reconciler", "rec@jjserver.local").unwrap();
        let attr = CommitWriteAttribution {
            author_repo_id: repo.to_string(),
            actor_sub: Some("final-reconciler".to_string()),
            actor_uid: None,
        };
        let final_out = reconcile_op_heads(
            &stores,
            proj,
            repo,
            ProjectFormat::Sha1,
            attr.clone(),
            &settings,
            &final_idx,
            None,
        )
        .await
        .expect("final reconcile_op_heads");
        let heads = store.get_op_heads(repo).await.unwrap();
        assert_eq!(heads, vec![final_out.op_head_id.clone()]);

        // Re-running reconcile_op_heads on 1 head hits zero-write fast path.
        let noop = reconcile_op_heads(
            &stores,
            proj,
            repo,
            ProjectFormat::Sha1,
            attr.clone(),
            &settings,
            &final_idx,
            None,
        )
        .await
        .expect("idempotent fast path");
        assert!(!noop.reconciled);
        assert_eq!(noop.merged_head_count, 1);
        assert_eq!(noop.op_head_id, final_out.op_head_id);

        let merged_repo = load_and_reconcile_repo_at_head(
            &stores,
            proj,
            repo,
            ProjectFormat::Sha1,
            attr,
            &settings,
            &final_idx,
        )
        .await
        .expect("load_and_reconcile_repo_at_head");
        assert_eq!(merged_repo.view().heads(), &expected_commits);
        for (bm, expected_cid) in &expected_bookmarks {
            let target = merged_repo.view().get_local_bookmark(RefName::new(bm));
            assert_eq!(
                target.removed_ids().count(),
                0,
                "bookmark {bm} must not conflict"
            );
            let adds: Vec<&CommitId> = target.added_ids().collect();
            assert_eq!(adds, vec![expected_cid], "bookmark {bm} mismatch");
        }
    }
}
