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

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::BufReader;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use dashmap::DashMap;
use deadpool_postgres::{
    ClientWrapper, Hook, HookError, Manager, ManagerConfig, Object as PooledClient, Pool,
    RecyclingMethod, Runtime, Transaction as PooledTransaction,
};
use futures::{StreamExt as _, TryStreamExt as _};
use jjserver_proto::commit_store::backend::{Commit, TreeEntry};
use jjserver_proto::commit_store::op_store::{Operation, View};
use prost::Message as _;
use rand::Rng as _;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::WebPkiServerVerifier;
use rustls::crypto::{verify_tls12_signature, verify_tls13_signature, WebPkiSupportedAlgorithms};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, Error as RustlsError, RootCertStore,
    SignatureScheme,
};
use tokio::sync::{Mutex as AsyncMutex, Notify, OwnedMutexGuard, OwnedSemaphorePermit, Semaphore};
use tokio_postgres::config::SslMode as PgConfigSslMode;
use tokio_postgres::types::ToSql;
use tokio_postgres::{IsolationLevel, NoTls, SimpleQueryMessage};
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::config::ServerConfig;
use crate::error_util::{StoreError, StoreResult};
use crate::hash_utils::{
    compute_content_sha256, compute_repo_key, compute_wc_key, parse_git_tree_bytes,
    ROOT_OPERATION_ID_BYTES,
};
use crate::metrics::MetricsRegistry;
use crate::store::blob_store::{build_blob_store, slice_blob_range, BlobStore};
use crate::store::cache::ObjectCache;
use crate::store::s3::blob_object_key;
use crate::store::spanner_graph::{extract_commit_edges, extract_tree_entry_edges, TreeEntryEdge};
use crate::traits::{
    CasMirrorService, CommitExtras, ObjectStore, OpHeadsStore, OpStore, PendingWcChange,
    ProjectFormat, ProjectRecord, RepoRecord, Stores, WcChangeKind, WcStateRecord,
    WorkspaceLockGuard, WorkspaceStore, WriteChangesOutcome,
};

pub const MIGRATION_0001_INIT_SQL: &str = include_str!("../../migrations/0001_init.sql");
pub const MIGRATION_0002_GRAPH_EDGES_SQL: &str =
    include_str!("../../migrations/0002_graph_edges.sql");
pub const PG_EDGE_BATCH_CHUNK_SIZE: usize = 2000;
pub const TREE_EDGE_KIND_FILE: i64 = 1;
pub const TREE_EDGE_KIND_EXECUTABLE: i64 = 2;
pub const TREE_EDGE_KIND_SYMLINK: i64 = 3;
pub const TREE_EDGE_KIND_TREE: i64 = 4;
pub const TREE_EDGE_KIND_GITLINK: i64 = 5;
pub const TREE_EDGE_KIND_CONFLICT: i64 = 6;

pub(crate) fn tree_edge_kind_code(kind: &str) -> i64 {
    match kind {
        "file" => TREE_EDGE_KIND_FILE,
        "executable" => TREE_EDGE_KIND_EXECUTABLE,
        "symlink" => TREE_EDGE_KIND_SYMLINK,
        "tree" => TREE_EDGE_KIND_TREE,
        "gitlink" => TREE_EDGE_KIND_GITLINK,
        _ => TREE_EDGE_KIND_CONFLICT,
    }
}
pub const MAX_SERIALIZABLE_RETRIES: usize = 10;
pub const SQLSTATE_SERIALIZATION_FAILURE: &str = "40001";
pub const SQLSTATE_DEADLOCK_DETECTED: &str = "40P01";
pub const PG_ROLLBACK_TIMEOUT: Duration = Duration::from_secs(5);
const SYSTEM_CA_BUNDLE_PATHS: &[&str] = &[
    "/etc/ssl/certs/ca-certificates.crt",
    "/etc/pki/tls/certs/ca-bundle.crt",
    "/etc/ssl/cert.pem",
];

enum TxAttemptError {
    Pg(tokio_postgres::Error),
    Domain(StoreError),
}

impl From<tokio_postgres::Error> for TxAttemptError {
    fn from(err: tokio_postgres::Error) -> Self {
        Self::Pg(err)
    }
}

impl From<StoreError> for TxAttemptError {
    fn from(err: StoreError) -> Self {
        Self::Domain(err)
    }
}

fn pg_err(err: tokio_postgres::Error) -> StoreError {
    let detail = match err.as_db_error() {
        Some(db) => format!(
            "{} (SQLSTATE {}): {}",
            db.severity(),
            db.code().code(),
            db.message()
        ),
        None => err.to_string(),
    };
    if is_retryable_sql_error(&err) {
        StoreError::SerializationConflict(detail)
    } else {
        StoreError::Internal(format!("postgres error: {detail}"))
    }
}

fn map_pool_err(err: deadpool_postgres::PoolError) -> StoreError {
    match err {
        deadpool_postgres::PoolError::Timeout(_) => {
            StoreError::ResourceExhausted(format!("postgres pool checkout error: {err}"))
        }
        other => StoreError::Internal(format!("postgres pool checkout error: {other}")),
    }
}

pub fn is_retryable_sqlstate(code: &str) -> bool {
    matches!(
        code,
        SQLSTATE_SERIALIZATION_FAILURE | SQLSTATE_DEADLOCK_DETECTED
    )
}

pub fn is_retryable_sql_error(err: &tokio_postgres::Error) -> bool {
    err.code().is_some_and(|c| is_retryable_sqlstate(c.code()))
}

pub fn is_spanner_pg_driver(driver: &str) -> bool {
    driver.trim().eq_ignore_ascii_case("spanner-pg")
}

pub const PG_BATCH_CHUNK_SIZE: usize = 500;
pub const PG_BLOB_SPILL_CONCURRENCY: usize = 32;

/// Deduplicates blob inputs by `object_id` (keeping the first occurrence) and sorts them
/// lexicographically by `object_id` to guarantee deterministic lock ordering across multi-row
/// writes and avoid redundant blob-store uploads.
pub(crate) fn dedup_and_sort_blobs<'a>(
    blobs: &[(&'a [u8], &'a [u8], [u8; 32])],
) -> Vec<(&'a [u8], &'a [u8], [u8; 32])> {
    let mut by_id: BTreeMap<&'a [u8], (&'a [u8], [u8; 32])> = BTreeMap::new();
    for &(object_id, content, sha256) in blobs {
        by_id.entry(object_id).or_insert((content, sha256));
    }
    by_id
        .into_iter()
        .map(|(oid, (content, sha256))| (oid, content, sha256))
        .collect()
}

/// Borrowed tree entry tuple `(object_id, git_tree_bytes, proto_entries)` used in batch writes.
pub(crate) type TreeBatchRow<'a> = (&'a [u8], &'a [u8], &'a [TreeEntry]);

/// Deduplicated, pre-encoded commit row ordered by `object_id` for batched persistence.
#[derive(Debug)]
pub(crate) struct PreparedCommitRow<'a> {
    pub object_id: &'a [u8],
    pub git_bytes: &'a [u8],
    pub extras: &'a CommitExtras,
    pub proto_data: Vec<u8>,
}

/// Deduplicates tree inputs by `object_id` (keeping the first occurrence) and sorts them
/// lexicographically by `object_id` for deterministic primary-key lock ordering.
pub(crate) fn dedup_and_sort_trees<'a>(trees: &[TreeBatchRow<'a>]) -> Vec<TreeBatchRow<'a>> {
    let mut by_id: BTreeMap<&'a [u8], (&'a [u8], &'a [TreeEntry])> = BTreeMap::new();
    for &(object_id, git_bytes, entries) in trees {
        by_id.entry(object_id).or_insert((git_bytes, entries));
    }
    by_id
        .into_iter()
        .map(|(oid, (git_bytes, entries))| (oid, git_bytes, entries))
        .collect()
}

/// Deduplicates commit inputs by `object_id` in ascending primary-key order, pre-encoding each
/// `Commit` protobuf once and rejecting any duplicate `object_id` whose `(change_id, commit_proto)`
/// differs with `StoreError::AlreadyExists`.
pub(crate) fn dedup_and_sort_commits<'a>(
    commits: &[(&'a [u8], &'a [u8], &'a CommitExtras)],
) -> StoreResult<Vec<PreparedCommitRow<'a>>> {
    let mut by_id: BTreeMap<&'a [u8], PreparedCommitRow<'a>> = BTreeMap::new();
    for &(object_id, git_bytes, extras) in commits {
        let proto_data = extras.commit_proto.encode_to_vec();
        if let Some(existing) = by_id.get(object_id) {
            if existing.extras.change_id != extras.change_id || existing.proto_data != proto_data {
                return Err(StoreError::AlreadyExists(format!(
                    "commit extras mismatch for commit {}",
                    hex::encode(object_id)
                )));
            }
            continue;
        }
        by_id.insert(
            object_id,
            PreparedCommitRow {
                object_id,
                git_bytes,
                extras,
                proto_data,
            },
        );
    }
    Ok(by_id.into_values().collect())
}

pub(crate) fn pg_unnest_put_blobs_sql(prefix: &str) -> String {
    format!(
        "INSERT INTO {prefix}objects \
         (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256) \
         SELECT $1::TEXT, u.object_id, 'blob', u.git_bytes, u.blob_key, u.size_bytes, u.sha256 \
         FROM UNNEST($2::BYTEA[], $3::BYTEA[], $4::TEXT[], $5::BIGINT[], $6::BYTEA[]) \
           AS u(object_id, git_bytes, blob_key, size_bytes, sha256) \
         ON CONFLICT (project_id, object_id) DO NOTHING"
    )
}

pub(crate) fn pg_unnest_put_trees_sql(prefix: &str) -> String {
    format!(
        "INSERT INTO {prefix}objects \
         (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256) \
         SELECT $1::TEXT, u.object_id, 'tree', u.git_bytes, NULL::TEXT, u.size_bytes, NULL::BYTEA \
         FROM UNNEST($2::BYTEA[], $3::BYTEA[], $4::BIGINT[]) \
           AS u(object_id, git_bytes, size_bytes) \
         ON CONFLICT (project_id, object_id) DO NOTHING"
    )
}

pub(crate) fn pg_unnest_put_commit_objects_sql(prefix: &str) -> String {
    format!(
        "INSERT INTO {prefix}objects \
         (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256) \
         SELECT $1::TEXT, u.object_id, 'commit', u.git_bytes, NULL::TEXT, u.size_bytes, NULL::BYTEA \
         FROM UNNEST($2::BYTEA[], $3::BYTEA[], $4::BIGINT[]) \
           AS u(object_id, git_bytes, size_bytes) \
         ON CONFLICT (project_id, object_id) DO NOTHING"
    )
}

pub(crate) fn pg_unnest_put_commit_extras_sql(prefix: &str) -> String {
    format!(
        "INSERT INTO {prefix}commit_extras \
         (project_id, commit_id, change_id, data, author_repo_id, actor_sub, actor_uid, created_at) \
         SELECT $1::TEXT, u.commit_id, u.change_id, u.data, u.author_repo_id, u.actor_sub, u.actor_uid, u.created_at \
         FROM UNNEST($2::BYTEA[], $3::BYTEA[], $4::BYTEA[], $5::TEXT[], $6::TEXT[], $7::TEXT[], $8::TIMESTAMPTZ[]) \
           AS u(commit_id, change_id, data, author_repo_id, actor_sub, actor_uid, created_at) \
         ON CONFLICT (project_id, commit_id) DO NOTHING"
    )
}

pub(crate) fn pg_unnest_put_commit_parents_sql(prefix: &str) -> String {
    format!(
        "INSERT INTO {prefix}commit_parents \
         (project_id, child_commit_id, parent_commit_id, parent_ord) \
         SELECT $1::TEXT, u.child_commit_id, u.parent_commit_id, u.parent_ord \
         FROM UNNEST($2::BYTEA[], $3::BYTEA[], $4::BIGINT[]) \
           AS u(child_commit_id, parent_commit_id, parent_ord) \
         ON CONFLICT (project_id, child_commit_id, parent_ord) DO NOTHING"
    )
}

pub(crate) fn pg_unnest_put_tree_edges_sql(prefix: &str) -> String {
    format!(
        "INSERT INTO {prefix}tree_edges \
         (project_id, tree_id, entry_name, child_id, child_kind) \
         SELECT $1::TEXT, u.tree_id, u.entry_name, u.child_id, u.child_kind \
         FROM UNNEST($2::BYTEA[], $3::TEXT[], $4::BYTEA[], $5::BIGINT[]) \
           AS u(tree_id, entry_name, child_id, child_kind) \
         ON CONFLICT (project_id, tree_id, entry_name) DO NOTHING"
    )
}

/// Validates and folds an unconditional atomic set-delta `(heads \ old_ids) U {new_id}`:
/// rejects empty `new_id` or empty entries in `old_ids`, omits `new_id` from deletes (add wins
/// after remove), deduplicates `old_ids`, and returns `sorted_removes` in strict ascending
/// lexicographic order to prevent lock-order deadlocks.
pub fn fold_op_head_delta(old_ids: &[Vec<u8>], new_id: &[u8]) -> StoreResult<Vec<Vec<u8>>> {
    if new_id.is_empty() {
        return Err(StoreError::InvalidArgument(
            "new_id must not be empty".into(),
        ));
    }
    let mut removes = BTreeSet::new();
    for old in old_ids {
        if old.is_empty() {
            return Err(StoreError::InvalidArgument(
                "old_id must not be empty".into(),
            ));
        }
        if old.as_slice() != new_id {
            removes.insert(old.as_slice());
        }
    }
    Ok(removes.into_iter().map(|id| id.to_vec()).collect())
}

/// Validates arguments to `OpHeadsStore::compare_and_swap_op_heads` and returns the ordered subset
/// of `expected_heads` that differ from `new_head` and must be deleted once exact ordered equality
/// against live `cc_op_heads` succeeds.
pub fn validate_cas_op_heads_args(
    repo_id: &str,
    expected_heads: &[Vec<u8>],
    new_head: &[u8],
) -> StoreResult<Vec<Vec<u8>>> {
    if repo_id.is_empty() {
        return Err(StoreError::InvalidArgument(
            "repo_id must not be empty".into(),
        ));
    }
    if expected_heads.is_empty() {
        return Err(StoreError::InvalidArgument(
            "expected_heads must not be empty for compare_and_swap_op_heads".into(),
        ));
    }
    if new_head.is_empty() {
        return Err(StoreError::InvalidArgument(
            "new_head must not be empty".into(),
        ));
    }
    let mut deletes = Vec::with_capacity(expected_heads.len());
    for head in expected_heads {
        if head.is_empty() {
            return Err(StoreError::InvalidArgument(
                "expected_heads must not contain empty op_id".into(),
            ));
        }
        if head.as_slice() != new_head {
            deletes.push(head.clone());
        }
    }
    Ok(deletes)
}

/// Executes `ROLLBACK` on `client` bounded by `PG_ROLLBACK_TIMEOUT` (5s). On timeout or error,
/// detaches `client` via `deadpool_postgres::Object::take` so connections with unknown
/// transaction state never return to the pool.
async fn rollback_or_detach(client: PooledClient) {
    let _ = rollback_or_detach_with_timeout(client, PG_ROLLBACK_TIMEOUT).await;
}

pub(crate) async fn rollback_or_detach_with_timeout(
    client: PooledClient,
    timeout: Duration,
) -> bool {
    if timeout.is_zero() {
        drop(deadpool_postgres::Object::take(client));
        return false;
    }
    match tokio::time::timeout(timeout, client.batch_execute("ROLLBACK")).await {
        Ok(Ok(())) => {
            drop(client);
            true
        }
        Ok(Err(_)) | Err(_) => {
            drop(deadpool_postgres::Object::take(client));
            false
        }
    }
}

/// Rolls back an active `Transaction` under `timeout`, returning `true` if `ROLLBACK` succeeded
/// cleanly and `false` if the caller must detach the underlying pooled connection via
/// `deadpool_postgres::Object::take`.
async fn finish_tx_rollback(tx: PooledTransaction<'_>, timeout: Duration) -> bool {
    matches!(
        tokio::time::timeout(timeout, tx.rollback()).await,
        Ok(Ok(()))
    )
}

fn should_detach_after_commit_err(err: &tokio_postgres::Error) -> bool {
    err.as_db_error().is_none()
}

fn retry_jitter_duration(retry_index: usize) -> Duration {
    let cap_ms = 8u64.saturating_mul(1u64 << retry_index.min(6));
    let jitter_ms = {
        let mut rng = rand::thread_rng();
        rng.gen_range(1..=cap_ms)
    };
    Duration::from_millis(jitter_ms)
}

fn ms_to_utc(ms: i64) -> DateTime<Utc> {
    DateTime::<Utc>::from_timestamp_millis(ms).unwrap_or_else(Utc::now)
}

fn utc_to_ms(dt: DateTime<Utc>) -> i64 {
    dt.timestamp_millis()
}

pub fn validate_table_prefix(prefix: &str) -> StoreResult<&str> {
    let mut chars = prefix.chars();
    let Some(first) = chars.next() else {
        return Err(StoreError::InvalidArgument(
            "db_table_prefix must not be empty".into(),
        ));
    };
    if !(first.is_ascii_alphabetic() || first == '_')
        || !chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return Err(StoreError::InvalidArgument(format!(
            "invalid db_table_prefix {prefix:?}: only ASCII alphanumeric and '_' allowed"
        )));
    }
    Ok(prefix)
}

fn replace_on_cc_prefix(sql: &str, prefix: &str) -> String {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0;
    while i < bytes.len() {
        let at_word_start = i == 0 || bytes[i - 1].is_ascii_whitespace();
        if at_word_start && bytes[i..].starts_with(b"ON") {
            let mut ws_end = i + 2;
            while ws_end < bytes.len() && bytes[ws_end].is_ascii_whitespace() {
                ws_end += 1;
            }
            if ws_end > i + 2 && bytes[ws_end..].starts_with(b"cc_") {
                out.push_str(&sql[i..ws_end]);
                out.push_str(prefix);
                i = ws_end + 3;
                continue;
            }
        }
        let ch = sql[i..].chars().next().expect("valid utf-8 boundary");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn render_sql_with_prefix(sql: &str, prefix: &str) -> String {
    if prefix == "cc_" {
        sql.to_string()
    } else {
        let replaced = sql
            .replace(
                "CREATE TABLE IF NOT EXISTS cc_",
                &format!("CREATE TABLE IF NOT EXISTS {prefix}"),
            )
            .replace(
                "CREATE INDEX IF NOT EXISTS idx_cc_",
                &format!("CREATE INDEX IF NOT EXISTS idx_{prefix}"),
            );
        replace_on_cc_prefix(&replaced, prefix)
    }
}

pub fn render_migration_sql(prefix: &str) -> StoreResult<String> {
    validate_table_prefix(prefix)?;
    let part1 = render_sql_with_prefix(MIGRATION_0001_INIT_SQL, prefix);
    let part2 = render_sql_with_prefix(MIGRATION_0002_GRAPH_EDGES_SQL, prefix);
    Ok(format!("{part1}\n\n{part2}"))
}

/// Strips SQL `--` line comments and `/* ... */` (including nested) block comments outside
/// single-quoted string literals and double-quoted identifiers, then splits on unquoted `;`
/// into individual trimmed non-empty statements without trailing semicolons.
pub fn parse_ddl_statements(sql_text: &str) -> Vec<String> {
    let bytes = sql_text.as_bytes();
    let mut cleaned = Vec::with_capacity(bytes.len());
    let mut in_single = false;
    let mut in_double = false;
    let mut i = 0;

    while i < bytes.len() {
        let b = bytes[i];
        if in_single {
            cleaned.push(b);
            if b == b'\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    cleaned.push(b'\'');
                    i += 2;
                    continue;
                }
                in_single = false;
            }
            i += 1;
            continue;
        }
        if in_double {
            cleaned.push(b);
            if b == b'"' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                    cleaned.push(b'"');
                    i += 2;
                    continue;
                }
                in_double = false;
            }
            i += 1;
            continue;
        }
        if b == b'\'' {
            in_single = true;
            cleaned.push(b);
            i += 1;
            continue;
        }
        if b == b'"' {
            in_double = true;
            cleaned.push(b);
            i += 1;
            continue;
        }
        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            let mut depth = 1usize;
            while i < bytes.len() && depth > 0 {
                if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if i + 1 < bytes.len() && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            cleaned.push(b' ');
            continue;
        }
        cleaned.push(b);
        i += 1;
    }

    let mut stmts = Vec::new();
    let mut cur = Vec::new();
    in_single = false;
    in_double = false;
    i = 0;
    while i < cleaned.len() {
        let b = cleaned[i];
        if in_single {
            cur.push(b);
            if b == b'\'' {
                if i + 1 < cleaned.len() && cleaned[i + 1] == b'\'' {
                    cur.push(b'\'');
                    i += 2;
                    continue;
                }
                in_single = false;
            }
            i += 1;
            continue;
        }
        if in_double {
            cur.push(b);
            if b == b'"' {
                if i + 1 < cleaned.len() && cleaned[i + 1] == b'"' {
                    cur.push(b'"');
                    i += 2;
                    continue;
                }
                in_double = false;
            }
            i += 1;
            continue;
        }
        if b == b'\'' {
            in_single = true;
            cur.push(b);
            i += 1;
            continue;
        }
        if b == b'"' {
            in_double = true;
            cur.push(b);
            i += 1;
            continue;
        }
        if b == b';' {
            let chunk = String::from_utf8_lossy(&cur);
            let trimmed = chunk.trim();
            if !trimmed.is_empty() {
                stmts.push(trimmed.to_string());
            }
            cur.clear();
            i += 1;
            continue;
        }
        cur.push(b);
        i += 1;
    }
    if !cur.is_empty() {
        let chunk = String::from_utf8_lossy(&cur);
        let trimmed = chunk.trim();
        if !trimmed.is_empty() {
            stmts.push(trimmed.to_string());
        }
    }
    stmts
}

/// Wraps DDL statements into a single Spanner PGAdapter DDL batch (`START BATCH DDL; ... RUN
/// BATCH;`) so schema application completes in one Spanner LRO instead of sequential per-table
/// LROs.
pub fn format_spanner_ddl_batch(stmts: &[String]) -> String {
    let non_empty: Vec<&str> = stmts
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .collect();
    if non_empty.is_empty() {
        return String::new();
    }
    let mut out = String::from("START BATCH DDL;\n");
    for stmt in non_empty {
        out.push_str(stmt.trim_end_matches(';').trim());
        out.push_str(";\n");
    }
    out.push_str("RUN BATCH;");
    out
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum PgSslMode {
    Disable,
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

impl PgSslMode {
    pub fn parse(raw: &str) -> StoreResult<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "disable" => Ok(Self::Disable),
            "prefer" => Ok(Self::Prefer),
            "require" => Ok(Self::Require),
            "verify-ca" => Ok(Self::VerifyCa),
            "verify-full" => Ok(Self::VerifyFull),
            other => Err(StoreError::InvalidArgument(format!(
                "unsupported PG_SSL_MODE {other:?} (expected disable, prefer, require, verify-ca, or verify-full)"
            ))),
        }
    }

    pub fn to_tokio_postgres_ssl_mode(self) -> PgConfigSslMode {
        match self {
            Self::Disable => PgConfigSslMode::Disable,
            Self::Prefer => PgConfigSslMode::Prefer,
            Self::Require | Self::VerifyCa | Self::VerifyFull => PgConfigSslMode::Require,
        }
    }
}

/// Connection-pool options derived from `ServerConfig` or DSN defaults.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PgPoolOptions {
    pub max_conns: usize,
    pub db_driver: String,
    pub ssl_mode: PgSslMode,
    pub ssl_root_cert: Option<PathBuf>,
    pub disable_prepared_cache: bool,
}

impl PgPoolOptions {
    pub fn from_dsn_defaults(dsn: &str, max_conns: usize) -> StoreResult<Self> {
        let (_, dsn_mode) = extract_and_normalize_dsn_sslmode(dsn)?;
        Ok(Self {
            max_conns,
            db_driver: "postgres".to_string(),
            ssl_mode: dsn_mode.unwrap_or(PgSslMode::Disable),
            ssl_root_cert: None,
            disable_prepared_cache: false,
        })
    }

    pub fn from_server_config(dsn: &str, config: &ServerConfig) -> StoreResult<Self> {
        let (_, dsn_mode) = extract_and_normalize_dsn_sslmode(dsn)?;
        let ssl_mode = resolve_pg_ssl_mode(config.pg_ssl_mode.as_deref(), dsn_mode)?;
        let ssl_root_cert = config
            .pg_ssl_root_cert
            .clone()
            .filter(|p| !p.as_os_str().is_empty());
        Ok(Self {
            max_conns: config.db_max_conns,
            db_driver: config.db_driver.clone(),
            ssl_mode,
            ssl_root_cert,
            disable_prepared_cache: config.effective_pg_disable_prepared_cache(),
        })
    }

    pub fn effective_disable_prepared_cache(&self) -> bool {
        self.disable_prepared_cache || is_spanner_pg_driver(&self.db_driver)
    }
}

pub fn resolve_pg_ssl_mode(
    explicit: Option<&str>,
    dsn_mode: Option<PgSslMode>,
) -> StoreResult<PgSslMode> {
    if let Some(raw) = explicit.map(str::trim).filter(|s| !s.is_empty()) {
        PgSslMode::parse(raw)
    } else {
        Ok(dsn_mode.unwrap_or(PgSslMode::Disable))
    }
}

/// Extracts any `sslmode` parameter from a PostgreSQL URL or libpq key=value DSN and rewrites
/// `verify-ca` / `verify-full` to `require` because `tokio-postgres` rejects those values in
/// `Config::from_str` and delegates certificate verification to the TLS connector.
pub fn extract_and_normalize_dsn_sslmode(dsn: &str) -> StoreResult<(String, Option<PgSslMode>)> {
    let trimmed = dsn.trim();
    if trimmed.starts_with("postgres://") || trimmed.starts_with("postgresql://") {
        if let Ok(mut parsed) = url::Url::parse(trimmed) {
            let mut found: Option<PgSslMode> = None;
            let mut needs_rewrite = false;
            let pairs: Vec<(String, String)> = parsed
                .query_pairs()
                .map(|(k, v)| (k.into_owned(), v.into_owned()))
                .collect();
            let mut rewritten = Vec::with_capacity(pairs.len());
            for (k, v) in pairs {
                if k.eq_ignore_ascii_case("sslmode") {
                    let mode = PgSslMode::parse(&v)?;
                    found = Some(mode);
                    if matches!(mode, PgSslMode::VerifyCa | PgSslMode::VerifyFull) {
                        needs_rewrite = true;
                        rewritten.push((k, "require".to_string()));
                        continue;
                    }
                }
                rewritten.push((k, v));
            }
            if needs_rewrite {
                parsed.query_pairs_mut().clear().extend_pairs(rewritten);
                return Ok((parsed.to_string(), found));
            }
            return Ok((trimmed.to_string(), found));
        }
        // Fallback for multi-host PostgreSQL URLs (e.g. `postgres://u:p@h1:5432,h2:5432/db?...`).
        let Some((base, query_and_frag)) = trimmed.split_once('?') else {
            return Ok((trimmed.to_string(), None));
        };
        let (query, frag) = match query_and_frag.split_once('#') {
            Some((q, f)) => (q, Some(f)),
            None => (query_and_frag, None),
        };
        let mut found: Option<PgSslMode> = None;
        let mut needs_rewrite = false;
        let mut out_parts = Vec::new();
        for part in query.split('&') {
            if let Some((k, v)) = part.split_once('=') {
                if k.eq_ignore_ascii_case("sslmode") {
                    let mode = PgSslMode::parse(v)?;
                    found = Some(mode);
                    if matches!(mode, PgSslMode::VerifyCa | PgSslMode::VerifyFull) {
                        needs_rewrite = true;
                        out_parts.push(format!("{k}=require"));
                        continue;
                    }
                }
            }
            out_parts.push(part.to_string());
        }
        if needs_rewrite {
            let mut rebuilt = format!("{base}?{}", out_parts.join("&"));
            if let Some(f) = frag {
                rebuilt.push('#');
                rebuilt.push_str(f);
            }
            return Ok((rebuilt, found));
        }
        return Ok((trimmed.to_string(), found));
    }

    normalize_kv_dsn_sslmode(trimmed)
}

fn normalize_kv_dsn_sslmode(dsn: &str) -> StoreResult<(String, Option<PgSslMode>)> {
    let bytes = dsn.as_bytes();
    let mut out = String::with_capacity(dsn.len());
    let mut found: Option<PgSslMode> = None;
    let mut needs_rewrite = false;
    let mut i = 0;

    while i < bytes.len() {
        let ws_start = i;
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        out.push_str(&dsn[ws_start..i]);
        if i >= bytes.len() {
            break;
        }
        let tok_start = i;
        while i < bytes.len() && bytes[i] != b'=' && !bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        let key = &dsn[tok_start..i];
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() || bytes[i] != b'=' {
            out.push_str(&dsn[tok_start..i]);
            continue;
        }
        i += 1; // skip '='
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        let val = if i < bytes.len() && bytes[i] == b'\'' {
            i += 1;
            let mut unescaped = String::new();
            while i < bytes.len() {
                if bytes[i] == b'\\' && i + 1 < bytes.len() {
                    if let Some(ch) = dsn[i + 1..].chars().next() {
                        unescaped.push(ch);
                        i += 1 + ch.len_utf8();
                    } else {
                        i += 1;
                    }
                } else if bytes[i] == b'\'' {
                    i += 1;
                    break;
                } else {
                    let ch = dsn[i..].chars().next().unwrap_or_default();
                    unescaped.push(ch);
                    i += ch.len_utf8();
                }
            }
            unescaped
        } else {
            let val_start = i;
            while i < bytes.len() && !bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            dsn[val_start..i].to_string()
        };

        if key.eq_ignore_ascii_case("sslmode") {
            let mode = PgSslMode::parse(&val)?;
            found = Some(mode);
            if matches!(mode, PgSslMode::VerifyCa | PgSslMode::VerifyFull) {
                needs_rewrite = true;
                out.push_str("sslmode=require");
                continue;
            }
        }
        out.push_str(&dsn[tok_start..i]);
    }

    if needs_rewrite {
        Ok((out, found))
    } else {
        Ok((dsn.to_string(), found))
    }
}

pub fn load_root_cert_store_from_pem(pem: &[u8], label: &str) -> StoreResult<RootCertStore> {
    let mut reader = BufReader::new(pem);
    let mut certs = Vec::new();
    for cert_res in rustls_pemfile::certs(&mut reader) {
        let cert = cert_res.map_err(|e| {
            StoreError::InvalidArgument(format!("parse PEM PostgreSQL root CA {label}: {e}"))
        })?;
        certs.push(cert);
    }
    if certs.is_empty() {
        return Err(StoreError::InvalidArgument(format!(
            "no PEM certificates found in PostgreSQL root CA {label}"
        )));
    }
    let mut store = RootCertStore::empty();
    let (added, _ignored) = store.add_parsable_certificates(certs);
    if added == 0 {
        return Err(StoreError::InvalidArgument(format!(
            "no valid X.509 certificates parsed from PostgreSQL root CA {label}"
        )));
    }
    Ok(store)
}

fn load_root_cert_store(root_cert_path: Option<&Path>) -> StoreResult<RootCertStore> {
    if let Some(path) = root_cert_path {
        let pem = std::fs::read(path).map_err(|e| {
            StoreError::InvalidArgument(format!("read PG_SSL_ROOT_CERT {:?}: {e}", path.display()))
        })?;
        return load_root_cert_store_from_pem(&pem, &path.display().to_string());
    }
    for candidate in SYSTEM_CA_BUNDLE_PATHS {
        let path = Path::new(candidate);
        if path.exists() {
            let pem = std::fs::read(path).map_err(|e| {
                StoreError::InvalidArgument(format!("read system CA bundle {candidate:?}: {e}"))
            })?;
            return load_root_cert_store_from_pem(&pem, candidate);
        }
    }
    Err(StoreError::InvalidArgument(
        "PG_SSL_ROOT_CERT is required when no system CA bundle exists for verify-ca/verify-full"
            .into(),
    ))
}

/// Verifies TLS handshake signatures against the peer's certificate without CA chain validation
/// (matches libpq `sslmode=prefer` / `sslmode=require` when no `sslrootcert` is configured).
#[derive(Debug)]
struct EncryptOnlyServerVerifier {
    algorithms: WebPkiSupportedAlgorithms,
}

impl ServerCertVerifier for EncryptOnlyServerVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, RustlsError> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        verify_tls12_signature(message, cert, dss, &self.algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        verify_tls13_signature(message, cert, dss, &self.algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

/// Verifies the full X.509 CA chain, signatures, and validity window while ignoring hostname
/// mismatch (matches libpq `sslmode=verify-ca`).
#[derive(Debug)]
struct VerifyCaOnlyVerifier {
    inner: Arc<WebPkiServerVerifier>,
}

impl ServerCertVerifier for VerifyCaOnlyVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, RustlsError> {
        match self.inner.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        ) {
            Ok(verified) => Ok(verified),
            Err(RustlsError::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            )) => Ok(ServerCertVerified::assertion()),
            Err(err) => Err(err),
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

pub fn build_pg_rustls_config(
    mode: PgSslMode,
    root_cert_path: Option<&Path>,
) -> StoreResult<ClientConfig> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| StoreError::Internal(format!("configure rustls protocol versions: {e}")))?;

    match mode {
        PgSslMode::Disable => Err(StoreError::InvalidArgument(
            "build_pg_rustls_config called with sslmode=disable".into(),
        )),
        PgSslMode::Prefer | PgSslMode::Require if root_cert_path.is_none() => {
            let verifier = EncryptOnlyServerVerifier {
                algorithms: provider.signature_verification_algorithms,
            };
            Ok(builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(verifier))
                .with_no_client_auth())
        }
        PgSslMode::Prefer | PgSslMode::Require | PgSslMode::VerifyCa => {
            let roots = load_root_cert_store(root_cert_path)?;
            let inner = WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider)
                .build()
                .map_err(|e| {
                    StoreError::InvalidArgument(format!("build PostgreSQL CA verifier: {e}"))
                })?;
            Ok(builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(VerifyCaOnlyVerifier { inner }))
                .with_no_client_auth())
        }
        PgSslMode::VerifyFull => {
            let roots = load_root_cert_store(root_cert_path)?;
            Ok(builder.with_root_certificates(roots).with_no_client_auth())
        }
    }
}

pub const PG_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
pub const PG_POOL_WAIT_TIMEOUT: Duration = Duration::from_secs(45);
pub const PG_POOL_CREATE_TIMEOUT: Duration = Duration::from_secs(10);
pub const PG_POOL_RECYCLE_TIMEOUT: Duration = Duration::from_secs(5);

pub fn create_pg_pool(dsn: &str, max_conns: usize) -> StoreResult<Pool> {
    let opts = PgPoolOptions::from_dsn_defaults(dsn, max_conns)?;
    create_pg_pool_with_options(dsn, &opts)
}

pub fn create_pg_pool_from_config(dsn: &str, config: &ServerConfig) -> StoreResult<Pool> {
    let opts = PgPoolOptions::from_server_config(dsn, config)?;
    create_pg_pool_with_options(dsn, &opts)
}

pub fn create_pg_pool_with_options(dsn: &str, opts: &PgPoolOptions) -> StoreResult<Pool> {
    let (normalized_dsn, _) = extract_and_normalize_dsn_sslmode(dsn)?;
    let mut pg_cfg: tokio_postgres::Config = normalized_dsn
        .parse()
        .map_err(|e| StoreError::InvalidArgument(format!("invalid DATABASE_URL: {e}")))?;
    pg_cfg
        .ssl_mode(opts.ssl_mode.to_tokio_postgres_ssl_mode())
        .connect_timeout(PG_CONNECT_TIMEOUT)
        .keepalives(true)
        .keepalives_idle(Duration::from_secs(30))
        .keepalives_interval(Duration::from_secs(10))
        .keepalives_retries(3);

    let mgr_cfg = ManagerConfig {
        recycling_method: RecyclingMethod::Fast,
    };
    let mgr = if opts.ssl_mode == PgSslMode::Disable {
        Manager::from_config(pg_cfg, NoTls, mgr_cfg)
    } else {
        let tls_cfg = build_pg_rustls_config(opts.ssl_mode, opts.ssl_root_cert.as_deref())?;
        Manager::from_config(pg_cfg, MakeRustlsConnect::new(tls_cfg), mgr_cfg)
    };

    let mut builder = Pool::builder(mgr)
        .max_size(opts.max_conns.max(1))
        .runtime(Runtime::Tokio1)
        .wait_timeout(Some(PG_POOL_WAIT_TIMEOUT))
        .create_timeout(Some(PG_POOL_CREATE_TIMEOUT))
        .recycle_timeout(Some(PG_POOL_RECYCLE_TIMEOUT));

    if is_spanner_pg_driver(&opts.db_driver) {
        builder = builder.post_create(Hook::async_fn(|client: &mut ClientWrapper, _metrics| {
            Box::pin(async move {
                client
                    .batch_execute("SET SPANNER.RETRY_ABORTS_INTERNALLY = false")
                    .await
                    .map_err(HookError::Backend)
            })
        }));
    }
    if opts.effective_disable_prepared_cache() {
        builder = builder.post_recycle(Hook::sync_fn(|client: &mut ClientWrapper, _metrics| {
            client.statement_cache.clear();
            Ok(())
        }));
    }

    builder
        .build()
        .map_err(|e| StoreError::Internal(format!("build deadpool-postgres pool: {e}")))
}

pub async fn run_migrations_with_dsn(dsn: &str, table_prefix: &str) -> StoreResult<String> {
    let pool = create_pg_pool(dsn, 4)?;
    run_migrations_on_pool(&pool, table_prefix).await
}

pub async fn run_migrations_from_config(config: &ServerConfig) -> StoreResult<String> {
    let dsn = config
        .database_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            StoreError::InvalidArgument("DATABASE_URL is required for SQL migrations".into())
        })?;
    let mut opts = PgPoolOptions::from_server_config(dsn, config)?;
    opts.max_conns = opts.max_conns.clamp(1, 4);
    let pool = create_pg_pool_with_options(dsn, &opts)?;
    run_migrations_on_pool_for_driver(&pool, &config.db_table_prefix, &config.db_driver).await
}

pub async fn run_migrations_on_pool(pool: &Pool, table_prefix: &str) -> StoreResult<String> {
    run_migrations_on_pool_for_driver(pool, table_prefix, "postgres").await
}

pub async fn run_migrations_on_pool_for_driver(
    pool: &Pool,
    table_prefix: &str,
    db_driver: &str,
) -> StoreResult<String> {
    let rendered = render_migration_sql(table_prefix)?;
    let stmts = parse_ddl_statements(&rendered);
    if stmts.is_empty() {
        return Ok("0001_init".to_string());
    }
    let client = pool
        .get()
        .await
        .map_err(|e| StoreError::Internal(format!("acquire migration connection: {e}")))?;

    if is_spanner_pg_driver(db_driver) {
        let batch_sql = format_spanner_ddl_batch(&stmts);
        client.batch_execute(&batch_sql).await.map_err(pg_err)?;
    } else {
        for stmt in &stmts {
            client
                .batch_execute(&format!("{stmt};"))
                .await
                .map_err(pg_err)?;
        }
    }
    Ok("0002_graph_edges".to_string())
}

/// Connection holding an open transaction that ran `SELECT ... FROM cc_wc_state ... FOR UPDATE`,
/// or an optimistic `(wc_commit_id, at_op_id)` snapshot version for Spanner PGAdapter CAS checks.
struct HeldWorkspaceLock {
    client: AsyncMutex<Option<PooledClient>>,
    expected_version: Option<(Vec<u8>, Vec<u8>)>,
}

type HeldLockRegistry = Arc<DashMap<String, Arc<HeldWorkspaceLock>>>;

/// Cross-replica workspace lock: an in-process mutex (so same-replica contenders do not burn pool
/// connections) in front of a pooled connection holding an open transaction that ran
/// `SELECT wc_key FROM cc_wc_state WHERE wc_key = $1 FOR UPDATE`.
///
/// Writes to the locked row issued by the lock holder (`upsert_workspace_state`,
/// `commit_workspace_snapshot_and_state`, `delete_workspace`) run inside that same transaction and
/// COMMIT it, which makes them durable on return and avoids self-deadlock against the row lock.
/// Otherwise, dropping the guard ROLLBACKs the lock transaction (a no-op for read-only locks, and
/// cleans up any uncommitted first-open placeholder row on error) before releasing the local mutex.
struct PostgresWorkspaceLockGuard {
    workspace_id: String,
    held: Arc<HeldWorkspaceLock>,
    registry: HeldLockRegistry,
    local_guard: Option<OwnedMutexGuard<()>>,
    lock_permit: Option<OwnedSemaphorePermit>,
    rt_handle: Option<tokio::runtime::Handle>,
}

impl WorkspaceLockGuard for PostgresWorkspaceLockGuard {}

impl Drop for PostgresWorkspaceLockGuard {
    fn drop(&mut self) {
        let held = self.held.clone();
        self.registry
            .remove_if(&self.workspace_id, |_, v| Arc::ptr_eq(v, &held));
        let local_guard = self.local_guard.take();
        let lock_permit = self.lock_permit.take();
        let handle = self
            .rt_handle
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok());
        match handle {
            Some(handle) => {
                handle.spawn(async move {
                    let client = held.client.lock().await.take();
                    if let Some(client) = client {
                        // Bounded 5s ROLLBACK; detaches via Object::take on timeout or error so a
                        // connection with unknown transaction state never returns to the pool.
                        rollback_or_detach(client).await;
                    }
                    drop(lock_permit);
                    drop(local_guard);
                });
            }
            None => {
                if let Ok(mut slot) = held.client.try_lock() {
                    if let Some(client) = slot.take() {
                        drop(deadpool_postgres::Object::take(client));
                    }
                }
                drop(lock_permit);
                drop(local_guard);
            }
        }
    }
}

/// Reserve half the pool for nested queries executed while workspace locks hold open transactions.
fn workspace_lock_permits(max_conns: usize) -> usize {
    (max_conns / 2).max(1)
}

/// Production storage engine backed by PostgreSQL 17 / Spanner PGAdapter (`deadpool-postgres`),
/// MinIO S3 (`S3BlobClient` with AWS SigV4), and a byte-weighted LRU `ObjectCache`.
pub struct PostgresStore {
    pool: Pool,
    prefix: String,
    use_serializable_tx: bool,
    disable_prepared_cache: bool,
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
    held_locks: HeldLockRegistry,
    lock_sem: Arc<Semaphore>,
    rt_handle: Option<tokio::runtime::Handle>,
}

impl PostgresStore {
    pub fn from_config(
        config: &ServerConfig,
        cas_mirror: Arc<dyn CasMirrorService>,
        metrics: Arc<MetricsRegistry>,
    ) -> StoreResult<Arc<Self>> {
        let dsn = config
            .database_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                StoreError::InvalidArgument(
                    "DATABASE_URL is required for PostgreSQL store backend".into(),
                )
            })?;
        validate_table_prefix(&config.db_table_prefix)?;
        let pool = create_pg_pool_from_config(dsn, config)?;
        let blob_store = build_blob_store(config)?;
        let cache = Arc::new(ObjectCache::with_max_item_bytes(
            config.object_cache_max_bytes,
            config.object_cache_max_item_bytes,
        ));

        let use_serializable_tx = config.is_spanner_pg();
        let disable_prepared_cache = config.effective_pg_disable_prepared_cache();
        Ok(Arc::new(Self {
            pool,
            prefix: config.db_table_prefix.clone(),
            use_serializable_tx,
            disable_prepared_cache,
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
            lock_sem: Arc::new(Semaphore::new(workspace_lock_permits(config.db_max_conns))),
            rt_handle: tokio::runtime::Handle::try_current().ok(),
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

    pub fn pool(&self) -> &Pool {
        &self.pool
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

    pub fn prepared_cache_disabled(&self) -> bool {
        self.disable_prepared_cache
    }

    fn record_retry(&self) {
        self.sql_tx_retries.fetch_add(1, Ordering::Relaxed);
        self.metrics.record_sql_tx_retry();
    }

    async fn get_client(&self) -> StoreResult<PooledClient> {
        let pool = self.pool.clone();
        // Run pool checkouts and connection creation on the main multi-threaded runtime so
        // `tokio_postgres::Connection` drivers stay decoupled from dedicated `jj-local` workers.
        let client = self
            .run_on_rt(async move { pool.get().await.map_err(map_pool_err) })
            .await?;
        if self.disable_prepared_cache {
            client.statement_cache.clear();
        }
        Ok(client)
    }

    async fn run_on_rt<T, Fut>(&self, fut: Fut) -> StoreResult<T>
    where
        T: Send + 'static,
        Fut: std::future::Future<Output = StoreResult<T>> + Send + 'static,
    {
        struct AbortOnDrop<U>(Option<tokio::task::JoinHandle<U>>);
        impl<U> Drop for AbortOnDrop<U> {
            fn drop(&mut self) {
                if let Some(handle) = self.0.take() {
                    handle.abort();
                }
            }
        }
        match &self.rt_handle {
            Some(rt) => {
                let mut guard = AbortOnDrop(Some(rt.spawn(fut)));
                let joined = guard.0.as_mut().expect("join handle present").await;
                guard.0 = None;
                joined.map_err(|e| {
                    StoreError::Internal(format!("postgres query task join error: {e}"))
                })?
            }
            None => fut.await,
        }
    }

    /// Checks out a pooled client, runs a 2-parameter object lookup query, and drops the
    /// `PooledClient` inside `rt.spawn` before returning so paused `jj-lib` diff streams never
    /// pin connections across `JoinHandle` boundaries or MinIO S3 HTTP reads.
    async fn query_opt_by_project_and_id(
        &self,
        sql: String,
        project_id: &str,
        object_id: &[u8],
    ) -> StoreResult<Option<tokio_postgres::Row>> {
        let pool = self.pool.clone();
        let disable_prepared_cache = self.disable_prepared_cache;
        let project_id = project_id.to_string();
        let object_id = object_id.to_vec();
        self.run_on_rt(async move {
            let client = pool.get().await.map_err(map_pool_err)?;
            if disable_prepared_cache {
                client.statement_cache.clear();
            }
            client
                .query_opt(&sql, &[&project_id, &object_id])
                .await
                .map_err(pg_err)
        })
        .await
    }

    /// Execute a single SQL statement, retrying transient SQLSTATE 40001 (serialization failure)
    /// and 40P01 (deadlock detected) errors.
    async fn execute_with_retry(
        &self,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> StoreResult<u64> {
        for retry in 0..=MAX_SERIALIZABLE_RETRIES {
            let client = self.get_client().await?;
            match client.execute(sql, params).await {
                Ok(n) => return Ok(n),
                Err(e) if is_retryable_sql_error(&e) && retry < MAX_SERIALIZABLE_RETRIES => {
                    drop(client);
                    self.record_retry();
                    tokio::time::sleep(retry_jitter_duration(retry)).await;
                }
                Err(e) => return Err(pg_err(e)),
            }
        }
        unreachable!()
    }

    async fn verify_existing_commit_extras(
        &self,
        project_id: &str,
        object_id: &[u8],
        expected_change_id: &[u8],
        expected_data: &[u8],
    ) -> StoreResult<()> {
        let sql = format!(
            "SELECT change_id, data FROM {}commit_extras WHERE project_id = $1 AND commit_id = $2",
            self.prefix
        );
        for retry in 0..=MAX_SERIALIZABLE_RETRIES {
            let client = self.get_client().await?;
            match client.query_opt(&sql, &[&project_id, &object_id]).await {
                Ok(Some(row)) => {
                    let existing_change_id: Vec<u8> = row.get(0);
                    let existing_data: Vec<u8> = row.get(1);
                    if existing_change_id.as_slice() != expected_change_id
                        || existing_data.as_slice() != expected_data
                    {
                        return Err(StoreError::AlreadyExists(format!(
                            "commit extras mismatch for commit {}",
                            hex::encode(object_id)
                        )));
                    }
                    return Ok(());
                }
                Ok(None) => {
                    return Err(StoreError::Internal(format!(
                        "commit extras {} vanished after conflict",
                        hex::encode(object_id)
                    )));
                }
                Err(e) if is_retryable_sql_error(&e) && retry < MAX_SERIALIZABLE_RETRIES => {
                    drop(client);
                    self.record_retry();
                    tokio::time::sleep(retry_jitter_duration(retry)).await;
                }
                Err(e) => return Err(pg_err(e)),
            }
        }
        unreachable!()
    }

    /// PostgreSQL 17 uses held `FOR UPDATE` row locks; Spanner PG uses short SERIALIZABLE txs.
    fn uses_held_row_lock(&self) -> bool {
        !self.use_serializable_tx
    }

    fn notifier_for(&self, workspace_id: &str) -> Arc<Notify> {
        self.wc_notifiers
            .entry(workspace_id.to_string())
            .or_insert_with(|| Arc::new(Notify::new()))
            .clone()
    }

    /// If this process holds the cross-replica row lock for `workspace_id`, takes ownership of the
    /// lock's connection (still inside the `FOR UPDATE` transaction). The caller MUST end that
    /// transaction with COMMIT, or detach the connection on error.
    async fn take_held_lock_client(&self, workspace_id: &str) -> Option<PooledClient> {
        let held = self
            .held_locks
            .get(workspace_id)
            .map(|e| e.value().clone())?;
        let mut slot = held.client.lock().await;
        slot.take()
    }

    fn expected_wc_version(&self, workspace_id: &str) -> Option<(Vec<u8>, Vec<u8>)> {
        self.held_locks
            .get(workspace_id)
            .and_then(|e| e.value().expected_version.clone())
    }

    fn upsert_wc_state_sql(&self) -> String {
        format!(
            "INSERT INTO {}wc_state \
             (wc_key, workspace_id, project_id, repo_key, wc_commit_id, at_op_id, applied_seq, owner_sub, owner_uid, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) \
             ON CONFLICT (wc_key) DO UPDATE SET \
                 workspace_id = EXCLUDED.workspace_id, \
                 project_id = EXCLUDED.project_id, \
                 repo_key = EXCLUDED.repo_key, \
                 wc_commit_id = EXCLUDED.wc_commit_id, \
                 at_op_id = EXCLUDED.at_op_id, \
                 applied_seq = EXCLUDED.applied_seq, \
                 owner_sub = EXCLUDED.owner_sub, \
                 owner_uid = EXCLUDED.owner_uid, \
                 updated_at = EXCLUDED.updated_at",
            self.prefix
        )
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

    fn parse_wc_state_row(&self, row: &tokio_postgres::Row) -> WcStateRecord {
        let db_wc_key: Vec<u8> = row.get(0);
        let db_ws_id: String = row.get(1);
        let project_id: String = row.get(2);
        let repo_key: Vec<u8> = row.get(3);
        let joined_repo_id: Option<String> = row.get(4);
        let wc_commit_id: Vec<u8> = row.get(5);
        let at_op_id: Vec<u8> = row.get(6);
        let applied_seq: i64 = row.get(7);
        let owner_sub: String = row.get(8);
        let owner_uid: Option<String> = row.get(9);
        let updated_at: DateTime<Utc> = row.get(10);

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
            updated_at_unix_ms: utc_to_ms(updated_at),
        }
    }
}

const SPANNER_TREE_EDGE_CHUNK_SIZE: usize = 180;
const SPANNER_GRAPH_FRONTIER_CHUNK_SIZE: usize = 900;

fn build_spanner_tree_edge_insert_sql(prefix: &str, row_count: usize) -> String {
    let mut sql = String::from("INSERT INTO ");
    sql.push_str(prefix);
    sql.push_str("tree_edges (project_id, tree_id, entry_name, child_id, child_kind) VALUES ");
    for idx in 0..row_count {
        if idx > 0 {
            sql.push_str(", ");
        }
        // $1 is shared project_id; each row binds 4 values (1 + 180*4 = 721 <= 950 Spanner PGAdapter limit).
        let base = idx * 4 + 2;
        use std::fmt::Write as _;
        let _ = write!(
            sql,
            "($1, ${}, ${}, ${}, ${})",
            base,
            base + 1,
            base + 2,
            base + 3
        );
    }
    sql.push_str(" ON CONFLICT (project_id, tree_id, entry_name) DO NOTHING");
    sql
}

fn build_spanner_in_placeholders(start_idx: usize, count: usize) -> String {
    let mut out = String::with_capacity(count * 5);
    for idx in 0..count {
        if idx > 0 {
            out.push_str(", ");
        }
        use std::fmt::Write as _;
        let _ = write!(out, "${}", start_idx + idx);
    }
    out
}

fn build_spanner_ancestors_hop_sql(prefix: &str, frontier_len: usize) -> String {
    let placeholders = build_spanner_in_placeholders(2, frontier_len);
    format!(
        "SELECT DISTINCT cp.parent_commit_id \
         FROM {prefix}commit_parents cp \
         INNER JOIN {prefix}commit_extras ce \
           ON ce.project_id = cp.project_id AND ce.commit_id = cp.parent_commit_id \
         WHERE cp.project_id = $1 AND cp.child_commit_id IN ({placeholders})"
    )
}

fn build_spanner_tree_objects_hop_sql(prefix: &str, frontier_len: usize) -> String {
    let placeholders = build_spanner_in_placeholders(2, frontier_len);
    format!(
        "SELECT DISTINCT te.child_id, te.child_kind \
         FROM {prefix}tree_edges te \
         INNER JOIN {prefix}objects o \
           ON o.project_id = te.project_id AND o.object_id = te.child_id \
         WHERE te.project_id = $1 AND te.tree_id IN ({placeholders})"
    )
}

impl PostgresStore {
    async fn insert_tree_edges_spanner_pg(
        &self,
        project_id: &str,
        edges: &[(&[u8], &str, &[u8], i64)],
    ) -> StoreResult<()> {
        for chunk in edges.chunks(SPANNER_TREE_EDGE_CHUNK_SIZE) {
            let sql = build_spanner_tree_edge_insert_sql(&self.prefix, chunk.len());
            let mut params: Vec<&(dyn ToSql + Sync)> = Vec::with_capacity(1 + chunk.len() * 4);
            params.push(&project_id);
            for (tree_id, entry_name, child_id, child_kind) in chunk {
                params.push(tree_id);
                params.push(entry_name);
                params.push(child_id);
                params.push(child_kind);
            }
            self.execute_with_retry(&sql, &params).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl ObjectStore for PostgresStore {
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
        let now = Utc::now();
        let fmt_str = format.as_str();
        let inserted = self
            .execute_with_retry(
                &format!(
                    "INSERT INTO {}projects (project_id, object_format, created_at) \
                     VALUES ($1, $2, $3) ON CONFLICT (project_id) DO NOTHING",
                    self.prefix
                ),
                &[&project_id, &fmt_str, &now],
            )
            .await?;

        if inserted == 1 {
            let rec = ProjectRecord {
                project_id: project_id.to_string(),
                object_format: format,
                created_at_unix_ms: utc_to_ms(now),
            };
            self.projects_cache
                .insert(project_id.to_string(), rec.clone());
            return Ok((rec, true));
        }

        let client = self.get_client().await?;
        let row = client
            .query_opt(
                &format!(
                    "SELECT project_id, object_format, created_at FROM {}projects WHERE project_id = $1",
                    self.prefix
                ),
                &[&project_id],
            )
            .await
            .map_err(pg_err)?
            .ok_or_else(|| {
                StoreError::Internal(format!("project {project_id:?} vanished after conflict"))
            })?;

        let db_fmt = ProjectFormat::from_db_str(row.get::<_, &str>(1));
        let created_at: DateTime<Utc> = row.get(2);
        if db_fmt != format {
            return Err(StoreError::AlreadyExists(format!(
                "project {project_id:?} already registered with format {:?}, requested {:?}",
                db_fmt, format
            )));
        }
        let rec = ProjectRecord {
            project_id: row.get(0),
            object_format: db_fmt,
            created_at_unix_ms: utc_to_ms(created_at),
        };
        self.projects_cache
            .insert(project_id.to_string(), rec.clone());
        Ok((rec, false))
    }

    async fn get_project(&self, project_id: &str) -> StoreResult<Option<ProjectRecord>> {
        if let Some(cached) = self.projects_cache.get(project_id) {
            return Ok(Some(cached.value().clone()));
        }
        let pool = self.pool.clone();
        let disable_prepared_cache = self.disable_prepared_cache;
        let sql = format!(
            "SELECT project_id, object_format, created_at FROM {}projects WHERE project_id = $1",
            self.prefix
        );
        let pid = project_id.to_string();
        let row = self
            .run_on_rt(async move {
                let client = pool.get().await.map_err(map_pool_err)?;
                if disable_prepared_cache {
                    client.statement_cache.clear();
                }
                client.query_opt(&sql, &[&pid]).await.map_err(pg_err)
            })
            .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let created_at: DateTime<Utc> = row.get(2);
        let rec = ProjectRecord {
            project_id: row.get(0),
            object_format: ProjectFormat::from_db_str(row.get::<_, &str>(1)),
            created_at_unix_ms: utc_to_ms(created_at),
        };
        self.projects_cache
            .insert(project_id.to_string(), rec.clone());
        Ok(Some(rec))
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
        let now = Utc::now();
        let inserted = self
            .execute_with_retry(
                &format!(
                    "INSERT INTO {}repos (repo_key, repo_id, project_id, created_at) \
                     VALUES ($1, $2, $3, $4) ON CONFLICT (repo_key) DO NOTHING",
                    self.prefix
                ),
                &[&repo_key, &repo_id, &project_id, &now],
            )
            .await?;

        if inserted == 1 {
            return Ok(RepoRecord {
                repo_key,
                repo_id: repo_id.to_string(),
                project_id: project_id.to_string(),
                created_at_unix_ms: utc_to_ms(now),
            });
        }

        let client = self.get_client().await?;
        let row = client
            .query_opt(
                &format!(
                    "SELECT repo_key, repo_id, project_id, created_at FROM {}repos WHERE repo_key = $1",
                    self.prefix
                ),
                &[&repo_key],
            )
            .await
            .map_err(pg_err)?
            .ok_or_else(|| {
                StoreError::Internal(format!("repo {repo_id:?} vanished after conflict"))
            })?;

        let existing_project: String = row.get(2);
        if existing_project != project_id {
            return Err(StoreError::AlreadyExists(format!(
                "repo {repo_id:?} belongs to project {existing_project:?}, not {project_id:?}"
            )));
        }
        let created_at: DateTime<Utc> = row.get(3);
        Ok(RepoRecord {
            repo_key: row.get(0),
            repo_id: row.get(1),
            project_id: existing_project,
            created_at_unix_ms: utc_to_ms(created_at),
        })
    }

    async fn get_repo(&self, repo_id: &str) -> StoreResult<Option<RepoRecord>> {
        let repo_key = compute_repo_key(repo_id);
        let client = self.get_client().await?;
        let row = client
            .query_opt(
                &format!(
                    "SELECT repo_key, repo_id, project_id, created_at FROM {}repos WHERE repo_key = $1",
                    self.prefix
                ),
                &[&repo_key],
            )
            .await
            .map_err(pg_err)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let created_at: DateTime<Utc> = row.get(3);
        Ok(Some(RepoRecord {
            repo_key: row.get(0),
            repo_id: row.get(1),
            project_id: row.get(2),
            created_at_unix_ms: utc_to_ms(created_at),
        }))
    }

    async fn delete_repo(&self, project_id: &str, repo_id: &str) -> StoreResult<bool> {
        let repo_key = compute_repo_key(repo_id);
        let mut client = self.get_client().await?;
        let tx = client.transaction().await.map_err(pg_err)?;

        let body: Result<Option<(u64, Vec<String>, Vec<Vec<u8>>)>, tokio_postgres::Error> = async {
            let repo_row = tx
                .query_opt(
                    &format!(
                        "SELECT project_id FROM {}repos WHERE repo_key = $1",
                        self.prefix
                    ),
                    &[&repo_key],
                )
                .await?;
            let Some(repo_row) = repo_row else {
                return Ok(None);
            };
            let row_project: String = repo_row.get(0);
            if !project_id.is_empty() && row_project != project_id {
                return Ok(None);
            }

            let wc_rows = tx
                .query(
                    &format!(
                        "SELECT wc_key, workspace_id FROM {}wc_state WHERE repo_key = $1",
                        self.prefix
                    ),
                    &[&repo_key],
                )
                .await?;

            let mut deleted_ws_ids = Vec::with_capacity(wc_rows.len());
            let mut deleted_wc_keys = Vec::with_capacity(wc_rows.len());
            for wc_row in wc_rows {
                let wc_key: Vec<u8> = wc_row.get(0);
                let ws_id: String = wc_row.get(1);
                tx.execute(
                    &format!("DELETE FROM {}wc_changes WHERE wc_key = $1", self.prefix),
                    &[&wc_key],
                )
                .await?;
                deleted_wc_keys.push(wc_key);
                deleted_ws_ids.push(ws_id);
            }

            tx.execute(
                &format!("DELETE FROM {}wc_state WHERE repo_key = $1", self.prefix),
                &[&repo_key],
            )
            .await?;
            tx.execute(
                &format!("DELETE FROM {}workspaces WHERE repo_key = $1", self.prefix),
                &[&repo_key],
            )
            .await?;
            tx.execute(
                &format!("DELETE FROM {}op_heads WHERE repo_key = $1", self.prefix),
                &[&repo_key],
            )
            .await?;
            tx.execute(
                &format!("DELETE FROM {}operations WHERE repo_key = $1", self.prefix),
                &[&repo_key],
            )
            .await?;
            let deleted = tx
                .execute(
                    &format!("DELETE FROM {}repos WHERE repo_key = $1", self.prefix),
                    &[&repo_key],
                )
                .await?;
            Ok(Some((deleted, deleted_ws_ids, deleted_wc_keys)))
        }
        .await;

        let (deleted, deleted_ws_ids, deleted_wc_keys) = match body {
            Ok(Some(res)) => {
                if let Err(e) = tx.commit().await {
                    if should_detach_after_commit_err(&e) {
                        drop(deadpool_postgres::Object::take(client));
                    }
                    return Err(pg_err(e));
                }
                res
            }
            Ok(None) => {
                if !finish_tx_rollback(tx, PG_ROLLBACK_TIMEOUT).await {
                    drop(deadpool_postgres::Object::take(client));
                }
                return Ok(false);
            }
            Err(e) => {
                if !finish_tx_rollback(tx, PG_ROLLBACK_TIMEOUT).await {
                    drop(deadpool_postgres::Object::take(client));
                }
                return Err(pg_err(e));
            }
        };

        for ws_id in deleted_ws_ids {
            self.workspace_names.remove(&ws_id);
        }
        if !deleted_wc_keys.is_empty() {
            self.synthetic_wc_sizes
                .retain(|(k, _), _| !deleted_wc_keys.contains(k));
        }

        Ok(deleted > 0)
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
        let sha256_slice: &[u8] = &sha256;

        if content.len() > self.inline_threshold_bytes {
            // Write-before-publish: upload spilled blob to MinIO S3 BEFORE inserting cc_objects
            // row.
            let key = blob_object_key(&sha256);
            self.blob_store
                .put_object(&key, bytes.clone(), &sha256)
                .await?;

            let none_bytes: Option<&[u8]> = None;
            let some_key: Option<&str> = Some(key.as_str());
            self.execute_with_retry(
                &format!(
                    "INSERT INTO {}objects \
                     (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256) \
                     VALUES ($1, $2, 'blob', $3, $4, $5, $6) \
                     ON CONFLICT (project_id, object_id) DO NOTHING",
                    self.prefix
                ),
                &[
                    &project_id,
                    &object_id,
                    &none_bytes,
                    &some_key,
                    &size_bytes,
                    &Some(sha256_slice),
                ],
            )
            .await?;
        } else {
            // Inline blob (<= inline_threshold_bytes): store directly in git_bytes, blob_key =
            // NULL.
            let some_bytes: Option<&[u8]> = Some(content);
            let none_key: Option<&str> = None;
            self.execute_with_retry(
                &format!(
                    "INSERT INTO {}objects \
                     (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256) \
                     VALUES ($1, $2, 'blob', $3, $4, $5, $6) \
                     ON CONFLICT (project_id, object_id) DO NOTHING",
                    self.prefix
                ),
                &[
                    &project_id,
                    &object_id,
                    &some_bytes,
                    &none_key,
                    &size_bytes,
                    &Some(sha256_slice),
                ],
            )
            .await?;
        }

        // Populate 2 GiB LRU cache and enqueue to CAS mirror strictly AFTER SQL transaction
        // commits.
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

        // Deduplicate and sort deterministically by object_id before uploading or inserting so
        // concurrent multi-row inserts acquire row locks in identical order (no lock-order
        // deadlocks) and duplicate spilled blobs only upload once.
        let ordered = dedup_and_sort_blobs(blobs);
        let mut prepared: Vec<(&[u8], &[u8], [u8; 32], Option<String>)> =
            Vec::with_capacity(ordered.len());
        let mut spill_jobs: Vec<(String, Bytes, [u8; 32])> = Vec::new();
        let mut seen_spill_keys: BTreeSet<String> = BTreeSet::new();
        for (object_id, content, sha256) in ordered {
            if self.cache.get_blob(project_id, object_id).is_some() {
                continue;
            }
            let key_opt = if content.len() > self.inline_threshold_bytes {
                let key = blob_object_key(&sha256);
                if seen_spill_keys.insert(key.clone()) {
                    spill_jobs.push((key.clone(), Bytes::copy_from_slice(content), sha256));
                }
                Some(key)
            } else {
                None
            };
            prepared.push((object_id, content, sha256, key_opt));
        }

        if prepared.is_empty() {
            return Ok(());
        }

        // Write-before-publish: parallelize spilled blob uploads with bounded concurrency before
        // inserting any `cc_objects` rows.
        if !spill_jobs.is_empty() {
            let blob_store = Arc::clone(&self.blob_store);
            futures::stream::iter(spill_jobs.into_iter().map(|(key, bytes, sha256)| {
                let blob_store = Arc::clone(&blob_store);
                async move { blob_store.put_object(&key, bytes, &sha256).await }
            }))
            .buffer_unordered(PG_BLOB_SPILL_CONCURRENCY)
            .try_collect::<Vec<()>>()
            .await?;
        }

        if !self.use_serializable_tx {
            let sql = pg_unnest_put_blobs_sql(&self.prefix);
            for chunk in prepared.chunks(PG_BATCH_CHUNK_SIZE) {
                let mut object_ids: Vec<&[u8]> = Vec::with_capacity(chunk.len());
                let mut git_bytes: Vec<Option<&[u8]>> = Vec::with_capacity(chunk.len());
                let mut blob_keys: Vec<Option<&str>> = Vec::with_capacity(chunk.len());
                let mut size_bytes: Vec<i64> = Vec::with_capacity(chunk.len());
                let mut sha256s: Vec<&[u8]> = Vec::with_capacity(chunk.len());

                for (oid, content, sha256, key_opt) in chunk {
                    object_ids.push(*oid);
                    git_bytes.push(if key_opt.is_some() {
                        None
                    } else {
                        Some(*content)
                    });
                    blob_keys.push(key_opt.as_deref());
                    size_bytes.push(content.len() as i64);
                    sha256s.push(sha256.as_slice());
                }

                self.execute_with_retry(
                    &sql,
                    &[
                        &project_id,
                        &object_ids,
                        &git_bytes,
                        &blob_keys,
                        &size_bytes,
                        &sha256s,
                    ],
                )
                .await?;
            }
        } else {
            for chunk in prepared.chunks(PG_BATCH_CHUNK_SIZE) {
                let mut sql = String::from("INSERT INTO ");
                sql.push_str(&self.prefix);
                sql.push_str(
                    "objects (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256) VALUES ",
                );

                let mut owned_vals: Vec<(Vec<u8>, Option<&[u8]>, Option<&str>, i64)> =
                    Vec::with_capacity(chunk.len());
                for (idx, &(_object_id, content, sha256, ref key_opt)) in chunk.iter().enumerate() {
                    if idx > 0 {
                        sql.push_str(", ");
                    }
                    let base = idx * 6 + 1;
                    use std::fmt::Write as _;
                    let _ = write!(
                        sql,
                        "(${}, ${}, 'blob', ${}, ${}, ${}, ${})",
                        base,
                        base + 1,
                        base + 2,
                        base + 3,
                        base + 4,
                        base + 5
                    );
                    let inline_opt: Option<&[u8]> = if key_opt.is_some() {
                        None
                    } else {
                        Some(content)
                    };
                    owned_vals.push((
                        sha256.to_vec(),
                        inline_opt,
                        key_opt.as_deref(),
                        content.len() as i64,
                    ));
                }
                sql.push_str(" ON CONFLICT (project_id, object_id) DO NOTHING");

                let mut params: Vec<&(dyn ToSql + Sync)> = Vec::with_capacity(chunk.len() * 6);
                let mut sha_opts: Vec<Option<&[u8]>> = Vec::with_capacity(chunk.len());
                for (sha_vec, _, _, _) in &owned_vals {
                    sha_opts.push(Some(sha_vec.as_slice()));
                }
                for (i, item) in chunk.iter().enumerate() {
                    params.push(&project_id);
                    params.push(&item.0);
                    params.push(&owned_vals[i].1);
                    params.push(&owned_vals[i].2);
                    params.push(&owned_vals[i].3);
                    params.push(&sha_opts[i]);
                }
                self.execute_with_retry(&sql, &params).await?;
            }
        }

        for (object_id, content, sha256, _) in prepared {
            let bytes = Bytes::copy_from_slice(content);
            self.cache
                .put_blob(project_id, object_id, bytes.clone(), sha256);
            self.cas_mirror.enqueue_blob(sha256, bytes);
        }
        Ok(())
    }

    async fn get_blob(&self, project_id: &str, object_id: &[u8]) -> StoreResult<Option<Bytes>> {
        if let Some((bytes, _)) = self.cache.get_blob(project_id, object_id) {
            return Ok(Some(bytes));
        }

        let row = self
            .query_opt_by_project_and_id(
                format!(
                    "SELECT git_bytes, blob_key, sha256 FROM {}objects \
                     WHERE project_id = $1 AND object_id = $2 AND kind = 'blob'",
                    self.prefix
                ),
                project_id,
                object_id,
            )
            .await?;

        let Some(row) = row else {
            return Ok(None);
        };

        let inline_bytes: Option<Vec<u8>> = row.get(0);
        let blob_key: Option<String> = row.get(1);
        let db_sha256: Option<Vec<u8>> = row.get(2);

        let bytes = if let Some(raw) = inline_bytes {
            Bytes::from(raw)
        } else if let Some(key) = blob_key {
            self.blob_store.get_object(&key).await?.ok_or_else(|| {
                StoreError::Internal(format!(
                    "spilled blob missing in S3 at key {key:?} for object {}",
                    hex::encode(object_id)
                ))
            })?
        } else {
            return Err(StoreError::Internal(format!(
                "corrupt cc_objects blob row {}: neither git_bytes nor blob_key set",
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

        let row = self
            .query_opt_by_project_and_id(
                format!(
                    "SELECT git_bytes, blob_key, sha256 FROM {}objects \
                     WHERE project_id = $1 AND object_id = $2 AND kind = 'blob'",
                    self.prefix
                ),
                project_id,
                object_id,
            )
            .await?;

        let Some(row) = row else {
            return Ok(None);
        };

        let inline_bytes: Option<Vec<u8>> = row.get(0);
        let blob_key: Option<String> = row.get(1);
        let db_sha256: Option<Vec<u8>> = row.get(2);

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
        // Only cache complete full-object reads that fit inside `max_item_bytes`; skip partial
        // range windows and oversized blobs so large streaming reads never buffer or thrash cache.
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

        let row = self
            .query_opt_by_project_and_id(
                format!(
                    "SELECT sha256, size_bytes FROM {}objects \
                     WHERE project_id = $1 AND object_id = $2 AND kind = 'blob'",
                    self.prefix
                ),
                project_id,
                object_id,
            )
            .await?;

        let Some(row) = row else {
            return Ok(None);
        };
        let sha_opt: Option<Vec<u8>> = row.get(0);
        let size_bytes: i64 = row.get(1);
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
        let target_bytes = target.as_bytes();
        let size_bytes = target_bytes.len() as i64;
        let none_key: Option<&str> = None;
        let none_sha256: Option<&[u8]> = None;

        self.execute_with_retry(
            &format!(
                "INSERT INTO {}objects \
                 (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256) \
                 VALUES ($1, $2, 'symlink', $3, $4, $5, $6) \
                 ON CONFLICT (project_id, object_id) DO NOTHING",
                self.prefix
            ),
            &[
                &project_id,
                &object_id,
                &Some(target_bytes),
                &none_key,
                &size_bytes,
                &none_sha256,
            ],
        )
        .await?;

        self.cache
            .put_symlink(project_id, object_id, target.to_string());
        Ok(())
    }

    async fn get_symlink(&self, project_id: &str, object_id: &[u8]) -> StoreResult<Option<String>> {
        if let Some(target) = self.cache.get_symlink(project_id, object_id) {
            return Ok(Some(target));
        }

        let row = self
            .query_opt_by_project_and_id(
                format!(
                    "SELECT git_bytes FROM {}objects \
                     WHERE project_id = $1 AND object_id = $2 AND kind = 'symlink'",
                    self.prefix
                ),
                project_id,
                object_id,
            )
            .await?;

        let Some(row) = row else {
            return Ok(None);
        };
        let raw: Option<Vec<u8>> = row.get(0);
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
        entries: &[TreeEntry],
    ) -> StoreResult<()> {
        if self.cache.get_tree_bytes(project_id, object_id).is_some() {
            return Ok(());
        }
        let format = self
            .get_project(project_id)
            .await?
            .map(|p| p.object_format)
            .unwrap_or(self.default_format);
        let edges = extract_tree_entry_edges(format, git_tree_bytes, entries)?;
        let size_bytes = git_tree_bytes.len() as i64;
        let none_key: Option<&str> = None;
        let none_sha256: Option<&[u8]> = None;

        if !self.use_serializable_tx && !edges.is_empty() {
            let entry_names: Vec<&str> = edges.iter().map(|e| e.entry_name.as_str()).collect();
            let child_ids: Vec<&[u8]> =
                edges.iter().map(|e| e.entry_object_id.as_slice()).collect();
            let child_kinds: Vec<i64> = edges
                .iter()
                .map(|e| tree_edge_kind_code(e.entry_kind))
                .collect();
            let git_opt = Some(git_tree_bytes);
            let sql = format!(
                "WITH ins_obj AS ( \
                     INSERT INTO {prefix}objects \
                     (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256) \
                     VALUES ($1, $2, 'tree', $3, NULL, $4, NULL) \
                     ON CONFLICT (project_id, object_id) DO NOTHING \
                 ) \
                 INSERT INTO {prefix}tree_edges \
                 (project_id, tree_id, entry_name, child_id, child_kind) \
                 SELECT $1::TEXT, $2::BYTEA, u.entry_name, u.child_id, u.child_kind \
                 FROM UNNEST($5::TEXT[], $6::BYTEA[], $7::BIGINT[]) \
                   AS u(entry_name, child_id, child_kind) \
                 ON CONFLICT (project_id, tree_id, entry_name) DO NOTHING",
                prefix = self.prefix
            );
            self.execute_with_retry(
                &sql,
                &[
                    &project_id,
                    &object_id,
                    &git_opt,
                    &size_bytes,
                    &entry_names,
                    &child_ids,
                    &child_kinds,
                ],
            )
            .await?;
        } else {
            self.execute_with_retry(
                &format!(
                    "INSERT INTO {}objects \
                     (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256) \
                     VALUES ($1, $2, 'tree', $3, $4, $5, $6) \
                     ON CONFLICT (project_id, object_id) DO NOTHING",
                    self.prefix
                ),
                &[
                    &project_id,
                    &object_id,
                    &Some(git_tree_bytes),
                    &none_key,
                    &size_bytes,
                    &none_sha256,
                ],
            )
            .await?;
            if !edges.is_empty() {
                let edge_rows: Vec<(&[u8], &str, &[u8], i64)> = edges
                    .iter()
                    .map(|e| {
                        (
                            object_id,
                            e.entry_name.as_str(),
                            e.entry_object_id.as_slice(),
                            tree_edge_kind_code(e.entry_kind),
                        )
                    })
                    .collect();
                self.insert_tree_edges_spanner_pg(project_id, &edge_rows)
                    .await?;
            }
        }

        self.cache.put_tree_bytes(
            project_id,
            object_id,
            Bytes::copy_from_slice(git_tree_bytes),
        );
        Ok(())
    }

    async fn put_trees_batch(
        &self,
        project_id: &str,
        trees: &[(&[u8], &[u8], &[TreeEntry])],
    ) -> StoreResult<()> {
        if trees.is_empty() {
            return Ok(());
        }
        let ordered = dedup_and_sort_trees(trees);
        let uncached: Vec<TreeBatchRow<'_>> = ordered
            .into_iter()
            .filter(|(oid, _, _)| self.cache.get_tree_bytes(project_id, oid).is_none())
            .collect();
        if uncached.is_empty() {
            return Ok(());
        }
        let format = self
            .get_project(project_id)
            .await?
            .map(|p| p.object_format)
            .unwrap_or(self.default_format);
        let mut prepared: Vec<(&[u8], &[u8], Vec<TreeEntryEdge>)> =
            Vec::with_capacity(uncached.len());
        for (oid, git_bytes, entries) in uncached {
            let edges = extract_tree_entry_edges(format, git_bytes, entries)?;
            prepared.push((oid, git_bytes, edges));
        }

        if !self.use_serializable_tx {
            let sql = pg_unnest_put_trees_sql(&self.prefix);
            let edge_sql = pg_unnest_put_tree_edges_sql(&self.prefix);
            for chunk in prepared.chunks(PG_BATCH_CHUNK_SIZE) {
                let mut object_ids: Vec<&[u8]> = Vec::with_capacity(chunk.len());
                let mut git_bytes_arr: Vec<&[u8]> = Vec::with_capacity(chunk.len());
                let mut size_bytes_arr: Vec<i64> = Vec::with_capacity(chunk.len());
                let mut edge_rows: Vec<(&[u8], &str, &[u8], i64)> = Vec::new();
                for (oid, git_bytes, edges) in chunk {
                    object_ids.push(*oid);
                    git_bytes_arr.push(*git_bytes);
                    size_bytes_arr.push(git_bytes.len() as i64);
                    for edge in edges {
                        edge_rows.push((
                            *oid,
                            edge.entry_name.as_str(),
                            edge.entry_object_id.as_slice(),
                            tree_edge_kind_code(edge.entry_kind),
                        ));
                    }
                }
                if edge_rows.is_empty() {
                    self.execute_with_retry(
                        &sql,
                        &[&project_id, &object_ids, &git_bytes_arr, &size_bytes_arr],
                    )
                    .await?;
                } else {
                    for retry in 0..=MAX_SERIALIZABLE_RETRIES {
                        let mut client = self.get_client().await?;
                        let attempt: Result<(), (TxAttemptError, bool)> = async {
                            let tx = client
                                .transaction()
                                .await
                                .map_err(|e| (TxAttemptError::Pg(e), true))?;
                            let body: Result<(), TxAttemptError> = async {
                                tx.execute(
                                    &sql,
                                    &[&project_id, &object_ids, &git_bytes_arr, &size_bytes_arr],
                                )
                                .await?;
                                for edge_chunk in edge_rows.chunks(PG_EDGE_BATCH_CHUNK_SIZE) {
                                    let e_tree_ids: Vec<&[u8]> =
                                        edge_chunk.iter().map(|(t, _, _, _)| *t).collect();
                                    let e_names: Vec<&str> =
                                        edge_chunk.iter().map(|(_, n, _, _)| *n).collect();
                                    let e_child_ids: Vec<&[u8]> =
                                        edge_chunk.iter().map(|(_, _, c, _)| *c).collect();
                                    let e_kinds: Vec<i64> =
                                        edge_chunk.iter().map(|(_, _, _, k)| *k).collect();
                                    tx.execute(
                                        &edge_sql,
                                        &[
                                            &project_id,
                                            &e_tree_ids,
                                            &e_names,
                                            &e_child_ids,
                                            &e_kinds,
                                        ],
                                    )
                                    .await?;
                                }
                                Ok(())
                            }
                            .await;
                            match body {
                                Ok(()) => {
                                    if let Err(e) = tx.commit().await {
                                        let detach = should_detach_after_commit_err(&e);
                                        return Err((TxAttemptError::Pg(e), detach));
                                    }
                                    Ok(())
                                }
                                Err(err) => {
                                    let detach = !finish_tx_rollback(tx, PG_ROLLBACK_TIMEOUT).await;
                                    Err((err, detach))
                                }
                            }
                        }
                        .await;

                        match attempt {
                            Ok(()) => break,
                            Err((TxAttemptError::Pg(e), detach))
                                if is_retryable_sql_error(&e)
                                    && retry < MAX_SERIALIZABLE_RETRIES =>
                            {
                                if detach {
                                    drop(deadpool_postgres::Object::take(client));
                                } else {
                                    drop(client);
                                }
                                self.record_retry();
                                tokio::time::sleep(retry_jitter_duration(retry)).await;
                            }
                            Err((TxAttemptError::Pg(e), detach)) => {
                                if detach {
                                    drop(deadpool_postgres::Object::take(client));
                                }
                                return Err(pg_err(e));
                            }
                            Err((TxAttemptError::Domain(e), detach)) => {
                                if detach {
                                    drop(deadpool_postgres::Object::take(client));
                                }
                                return Err(e);
                            }
                        }
                    }
                }
            }
        } else {
            for chunk in prepared.chunks(PG_BATCH_CHUNK_SIZE) {
                let mut sql = String::from("INSERT INTO ");
                sql.push_str(&self.prefix);
                sql.push_str(
                    "objects (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256) VALUES ",
                );
                let mut sizes: Vec<i64> = Vec::with_capacity(chunk.len());
                let mut edge_rows: Vec<(&[u8], &str, &[u8], i64)> = Vec::new();
                for (idx, (oid, git_bytes, edges)) in chunk.iter().enumerate() {
                    if idx > 0 {
                        sql.push_str(", ");
                    }
                    let base = idx * 4 + 1;
                    use std::fmt::Write as _;
                    let _ = write!(
                        sql,
                        "(${}, ${}, 'tree', ${}, NULL, ${}, NULL)",
                        base,
                        base + 1,
                        base + 2,
                        base + 3
                    );
                    sizes.push(git_bytes.len() as i64);
                    for edge in edges {
                        edge_rows.push((
                            *oid,
                            edge.entry_name.as_str(),
                            edge.entry_object_id.as_slice(),
                            tree_edge_kind_code(edge.entry_kind),
                        ));
                    }
                }
                sql.push_str(" ON CONFLICT (project_id, object_id) DO NOTHING");

                let mut params: Vec<&(dyn ToSql + Sync)> = Vec::with_capacity(chunk.len() * 4);
                let mut bytes_opts: Vec<Option<&[u8]>> = Vec::with_capacity(chunk.len());
                for item in chunk {
                    bytes_opts.push(Some(item.1));
                }
                for (i, item) in chunk.iter().enumerate() {
                    params.push(&project_id);
                    params.push(&item.0);
                    params.push(&bytes_opts[i]);
                    params.push(&sizes[i]);
                }
                self.execute_with_retry(&sql, &params).await?;
                if !edge_rows.is_empty() {
                    self.insert_tree_edges_spanner_pg(project_id, &edge_rows)
                        .await?;
                }
            }
        }

        for (oid, git_bytes, _) in prepared {
            self.cache
                .put_tree_bytes(project_id, oid, Bytes::copy_from_slice(git_bytes));
        }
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

        let row = self
            .query_opt_by_project_and_id(
                format!(
                    "SELECT git_bytes FROM {}objects \
                     WHERE project_id = $1 AND object_id = $2 AND kind = 'tree'",
                    self.prefix
                ),
                project_id,
                object_id,
            )
            .await?;

        let Some(row) = row else {
            return Ok(None);
        };
        let raw: Option<Vec<u8>> = row.get(0);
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
        let size_bytes = git_commit_bytes.len() as i64;
        let created_at = ms_to_utc(extras.created_at_unix_ms);
        let (_, parent_edges, _) = extract_commit_edges(&extras.commit_proto);

        let inserted = if !self.use_serializable_tx {
            let change_id_slice = extras.change_id.as_slice();
            let proto_slice = proto_data.as_slice();
            let author_repo = extras.author_repo_id.as_str();
            let actor_sub = extras.actor_sub.as_deref();
            let actor_uid = extras.actor_uid.as_deref();
            let git_opt = Some(git_commit_bytes);
            let n = if parent_edges.is_empty() {
                let sql = format!(
                    "WITH ins_obj AS ( \
                         INSERT INTO {prefix}objects \
                         (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256) \
                         VALUES ($1, $2, 'commit', $3, NULL, $4, NULL) \
                         ON CONFLICT (project_id, object_id) DO NOTHING \
                     ) \
                     INSERT INTO {prefix}commit_extras \
                     (project_id, commit_id, change_id, data, author_repo_id, actor_sub, actor_uid, created_at) \
                     VALUES ($1, $2, $5, $6, $7, $8, $9, $10) \
                     ON CONFLICT (project_id, commit_id) DO NOTHING",
                    prefix = self.prefix
                );
                self.execute_with_retry(
                    &sql,
                    &[
                        &project_id,
                        &object_id,
                        &git_opt,
                        &size_bytes,
                        &change_id_slice,
                        &proto_slice,
                        &author_repo,
                        &actor_sub,
                        &actor_uid,
                        &created_at,
                    ],
                )
                .await?
            } else {
                let parent_ids: Vec<&[u8]> =
                    parent_edges.iter().map(|(pid, _)| pid.as_slice()).collect();
                let parent_ords: Vec<i64> = parent_edges.iter().map(|(_, ord)| *ord).collect();
                let sql = format!(
                    "WITH ins_obj AS ( \
                         INSERT INTO {prefix}objects \
                         (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256) \
                         VALUES ($1, $2, 'commit', $3, NULL, $4, NULL) \
                         ON CONFLICT (project_id, object_id) DO NOTHING \
                     ), \
                     ins_parents AS ( \
                         INSERT INTO {prefix}commit_parents \
                         (project_id, child_commit_id, parent_commit_id, parent_ord) \
                         SELECT $1::TEXT, $2::BYTEA, u.parent_commit_id, u.parent_ord \
                         FROM UNNEST($11::BYTEA[], $12::BIGINT[]) \
                           AS u(parent_commit_id, parent_ord) \
                         ON CONFLICT (project_id, child_commit_id, parent_ord) DO NOTHING \
                     ) \
                     INSERT INTO {prefix}commit_extras \
                     (project_id, commit_id, change_id, data, author_repo_id, actor_sub, actor_uid, created_at) \
                     VALUES ($1, $2, $5, $6, $7, $8, $9, $10) \
                     ON CONFLICT (project_id, commit_id) DO NOTHING",
                    prefix = self.prefix
                );
                self.execute_with_retry(
                    &sql,
                    &[
                        &project_id,
                        &object_id,
                        &git_opt,
                        &size_bytes,
                        &change_id_slice,
                        &proto_slice,
                        &author_repo,
                        &actor_sub,
                        &actor_uid,
                        &created_at,
                        &parent_ids,
                        &parent_ords,
                    ],
                )
                .await?
            };
            if n == 0 {
                self.verify_existing_commit_extras(
                    project_id,
                    object_id,
                    &extras.change_id,
                    &proto_data,
                )
                .await?;
            }
            n
        } else {
            let none_key: Option<&str> = None;
            let none_sha256: Option<&[u8]> = None;
            let mut inserted_out = 0u64;
            for retry in 0..=MAX_SERIALIZABLE_RETRIES {
                let mut client = self.get_client().await?;
                let attempt: Result<u64, (TxAttemptError, bool)> = async {
                    let tx = client
                        .build_transaction()
                        .isolation_level(IsolationLevel::Serializable)
                        .start()
                        .await
                        .map_err(|e| (TxAttemptError::Pg(e), true))?;
                    let body: Result<u64, TxAttemptError> = async {
                        tx.execute(
                            &format!(
                                "INSERT INTO {}objects \
                                 (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256) \
                                 VALUES ($1, $2, 'commit', $3, $4, $5, $6) \
                                 ON CONFLICT (project_id, object_id) DO NOTHING",
                                self.prefix
                            ),
                            &[
                                &project_id,
                                &object_id,
                                &Some(git_commit_bytes),
                                &none_key,
                                &size_bytes,
                                &none_sha256,
                            ],
                        )
                        .await?;

                        let inserted = tx
                            .execute(
                                &format!(
                                    "INSERT INTO {}commit_extras \
                                     (project_id, commit_id, change_id, data, author_repo_id, actor_sub, actor_uid, created_at) \
                                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8) \
                                     ON CONFLICT (project_id, commit_id) DO NOTHING",
                                    self.prefix
                                ),
                                &[
                                    &project_id,
                                    &object_id,
                                    &extras.change_id.as_slice(),
                                    &proto_data.as_slice(),
                                    &extras.author_repo_id.as_str(),
                                    &extras.actor_sub.as_deref(),
                                    &extras.actor_uid.as_deref(),
                                    &created_at,
                                ],
                            )
                            .await?;

                        if inserted == 0 {
                            let existing = tx
                                .query_opt(
                                    &format!(
                                        "SELECT change_id, data FROM {}commit_extras \
                                         WHERE project_id = $1 AND commit_id = $2",
                                        self.prefix
                                    ),
                                    &[&project_id, &object_id],
                                )
                                .await?
                                .ok_or_else(|| {
                                    StoreError::Internal(format!(
                                        "commit extras {} vanished after conflict",
                                        hex::encode(object_id)
                                    ))
                                })?;
                            let existing_change_id: Vec<u8> = existing.get(0);
                            let existing_data: Vec<u8> = existing.get(1);
                            if existing_change_id != extras.change_id
                                || existing_data != proto_data
                            {
                                return Err(TxAttemptError::Domain(StoreError::AlreadyExists(
                                    format!(
                                        "commit extras mismatch for commit {}",
                                        hex::encode(object_id)
                                    ),
                                )));
                            }
                        }

                        for (parent_id, parent_ord) in &parent_edges {
                            let parent_slice: &[u8] = parent_id.as_slice();
                            tx.execute(
                                &format!(
                                    "INSERT INTO {}commit_parents \
                                     (project_id, child_commit_id, parent_commit_id, parent_ord) \
                                     VALUES ($1, $2, $3, $4) \
                                     ON CONFLICT (project_id, child_commit_id, parent_ord) DO NOTHING",
                                    self.prefix
                                ),
                                &[&project_id, &object_id, &parent_slice, parent_ord],
                            )
                            .await?;
                        }
                        Ok(inserted)
                    }
                    .await;

                    match body {
                        Ok(inserted) => {
                            if let Err(e) = tx.commit().await {
                                let detach = should_detach_after_commit_err(&e);
                                return Err((TxAttemptError::Pg(e), detach));
                            }
                            Ok(inserted)
                        }
                        Err(err) => {
                            let detach = !finish_tx_rollback(tx, PG_ROLLBACK_TIMEOUT).await;
                            Err((err, detach))
                        }
                    }
                }
                .await;

                match attempt {
                    Ok(n) => {
                        inserted_out = n;
                        break;
                    }
                    Err((TxAttemptError::Pg(e), detach))
                        if is_retryable_sql_error(&e) && retry < MAX_SERIALIZABLE_RETRIES =>
                    {
                        if detach {
                            drop(deadpool_postgres::Object::take(client));
                        } else {
                            drop(client);
                        }
                        self.record_retry();
                        tokio::time::sleep(retry_jitter_duration(retry)).await;
                    }
                    Err((TxAttemptError::Pg(e), detach)) => {
                        if detach {
                            drop(deadpool_postgres::Object::take(client));
                        }
                        return Err(pg_err(e));
                    }
                    Err((TxAttemptError::Domain(e), detach)) => {
                        if detach {
                            drop(deadpool_postgres::Object::take(client));
                        }
                        return Err(e);
                    }
                }
            }
            inserted_out
        };

        if inserted > 0 {
            self.metrics.record_commit(project_id);
        }
        let weight = git_commit_bytes.len().max(proto_data.len());
        self.cache
            .put_commit_extras(project_id, object_id, Arc::new(extras.clone()), weight);
        Ok(())
    }

    async fn put_commits_batch(
        &self,
        project_id: &str,
        commits: &[(&[u8], &[u8], &CommitExtras)],
    ) -> StoreResult<()> {
        if commits.is_empty() {
            return Ok(());
        }
        let ordered = dedup_and_sort_commits(commits)?;
        let mut uncached: Vec<PreparedCommitRow<'_>> = Vec::with_capacity(ordered.len());
        for row in ordered {
            if let Some(cached) = self.cache.get_commit_extras(project_id, row.object_id) {
                if cached.change_id != row.extras.change_id
                    || cached.commit_proto.encode_to_vec() != row.proto_data
                {
                    return Err(StoreError::AlreadyExists(format!(
                        "commit extras mismatch for commit {}",
                        hex::encode(row.object_id)
                    )));
                }
                continue;
            }
            uncached.push(row);
        }
        if uncached.is_empty() {
            return Ok(());
        }

        if self.use_serializable_tx {
            for row in uncached {
                self.put_commit(project_id, row.object_id, row.git_bytes, row.extras)
                    .await?;
            }
            return Ok(());
        }

        let obj_sql = pg_unnest_put_commit_objects_sql(&self.prefix);
        let extras_sql = pg_unnest_put_commit_extras_sql(&self.prefix);
        let parents_sql = pg_unnest_put_commit_parents_sql(&self.prefix);
        let verify_sql = format!(
            "SELECT commit_id, change_id, data FROM {}commit_extras \
             WHERE project_id = $1 AND commit_id = ANY($2::BYTEA[])",
            self.prefix
        );

        for chunk in uncached.chunks(PG_BATCH_CHUNK_SIZE) {
            let mut object_ids: Vec<&[u8]> = Vec::with_capacity(chunk.len());
            let mut git_bytes_arr: Vec<&[u8]> = Vec::with_capacity(chunk.len());
            let mut size_bytes_arr: Vec<i64> = Vec::with_capacity(chunk.len());
            let mut change_ids: Vec<&[u8]> = Vec::with_capacity(chunk.len());
            let mut proto_datas: Vec<&[u8]> = Vec::with_capacity(chunk.len());
            let mut author_repos: Vec<&str> = Vec::with_capacity(chunk.len());
            let mut actor_subs: Vec<Option<&str>> = Vec::with_capacity(chunk.len());
            let mut actor_uids: Vec<Option<&str>> = Vec::with_capacity(chunk.len());
            let mut created_ats: Vec<DateTime<Utc>> = Vec::with_capacity(chunk.len());
            let mut parent_rows: Vec<(&[u8], Vec<u8>, i64)> = Vec::new();

            for row in chunk {
                object_ids.push(row.object_id);
                git_bytes_arr.push(row.git_bytes);
                size_bytes_arr.push(row.git_bytes.len() as i64);
                change_ids.push(row.extras.change_id.as_slice());
                proto_datas.push(row.proto_data.as_slice());
                author_repos.push(row.extras.author_repo_id.as_str());
                actor_subs.push(row.extras.actor_sub.as_deref());
                actor_uids.push(row.extras.actor_uid.as_deref());
                created_ats.push(ms_to_utc(row.extras.created_at_unix_ms));
                let (_, parents, _) = extract_commit_edges(&row.extras.commit_proto);
                for (parent_id, parent_ord) in parents {
                    parent_rows.push((row.object_id, parent_id, parent_ord));
                }
            }

            let mut inserted_out = 0u64;
            for retry in 0..=MAX_SERIALIZABLE_RETRIES {
                let mut client = self.get_client().await?;
                let attempt: Result<u64, (TxAttemptError, bool)> = async {
                    let tx = client
                        .transaction()
                        .await
                        .map_err(|e| (TxAttemptError::Pg(e), true))?;
                    let body: Result<u64, TxAttemptError> = async {
                        tx.execute(
                            &obj_sql,
                            &[&project_id, &object_ids, &git_bytes_arr, &size_bytes_arr],
                        )
                        .await?;

                        let inserted = tx
                            .execute(
                                &extras_sql,
                                &[
                                    &project_id,
                                    &object_ids,
                                    &change_ids,
                                    &proto_datas,
                                    &author_repos,
                                    &actor_subs,
                                    &actor_uids,
                                    &created_ats,
                                ],
                            )
                            .await?;

                        if inserted < chunk.len() as u64 {
                            let rows = tx.query(&verify_sql, &[&project_id, &object_ids]).await?;
                            let mut by_id: HashMap<Vec<u8>, (Vec<u8>, Vec<u8>)> =
                                HashMap::with_capacity(rows.len());
                            for row in rows {
                                let cid: Vec<u8> = row.get(0);
                                let chg: Vec<u8> = row.get(1);
                                let data: Vec<u8> = row.get(2);
                                by_id.insert(cid, (chg, data));
                            }
                            for item in chunk {
                                let Some((existing_change, existing_data)) =
                                    by_id.get(item.object_id)
                                else {
                                    return Err(TxAttemptError::Domain(StoreError::Internal(
                                        format!(
                                            "commit extras {} vanished after conflict",
                                            hex::encode(item.object_id)
                                        ),
                                    )));
                                };
                                if existing_change.as_slice() != item.extras.change_id.as_slice()
                                    || existing_data.as_slice() != item.proto_data.as_slice()
                                {
                                    return Err(TxAttemptError::Domain(StoreError::AlreadyExists(
                                        format!(
                                            "commit extras mismatch for commit {}",
                                            hex::encode(item.object_id)
                                        ),
                                    )));
                                }
                            }
                        }

                        for edge_chunk in parent_rows.chunks(PG_EDGE_BATCH_CHUNK_SIZE) {
                            let child_ids: Vec<&[u8]> =
                                edge_chunk.iter().map(|(c, _, _)| *c).collect();
                            let parent_ids: Vec<&[u8]> =
                                edge_chunk.iter().map(|(_, p, _)| p.as_slice()).collect();
                            let parent_ords: Vec<i64> =
                                edge_chunk.iter().map(|(_, _, ord)| *ord).collect();
                            tx.execute(
                                &parents_sql,
                                &[&project_id, &child_ids, &parent_ids, &parent_ords],
                            )
                            .await?;
                        }

                        Ok(inserted)
                    }
                    .await;

                    match body {
                        Ok(inserted) => {
                            if let Err(e) = tx.commit().await {
                                let detach = should_detach_after_commit_err(&e);
                                return Err((TxAttemptError::Pg(e), detach));
                            }
                            Ok(inserted)
                        }
                        Err(err) => {
                            let detach = !finish_tx_rollback(tx, PG_ROLLBACK_TIMEOUT).await;
                            Err((err, detach))
                        }
                    }
                }
                .await;

                match attempt {
                    Ok(n) => {
                        inserted_out = n;
                        break;
                    }
                    Err((TxAttemptError::Pg(e), detach))
                        if is_retryable_sql_error(&e) && retry < MAX_SERIALIZABLE_RETRIES =>
                    {
                        if detach {
                            drop(deadpool_postgres::Object::take(client));
                        } else {
                            drop(client);
                        }
                        self.record_retry();
                        tokio::time::sleep(retry_jitter_duration(retry)).await;
                    }
                    Err((TxAttemptError::Pg(e), detach)) => {
                        if detach {
                            drop(deadpool_postgres::Object::take(client));
                        }
                        return Err(pg_err(e));
                    }
                    Err((TxAttemptError::Domain(e), detach)) => {
                        if detach {
                            drop(deadpool_postgres::Object::take(client));
                        }
                        return Err(e);
                    }
                }
            }

            for _ in 0..inserted_out {
                self.metrics.record_commit(project_id);
            }
            for item in chunk {
                let weight = item.git_bytes.len().max(item.proto_data.len());
                self.cache.put_commit_extras(
                    project_id,
                    item.object_id,
                    Arc::new(item.extras.clone()),
                    weight,
                );
            }
        }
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

        let row = self
            .query_opt_by_project_and_id(
                format!(
                    "SELECT change_id, data, author_repo_id, actor_sub, actor_uid, created_at \
                     FROM {}commit_extras WHERE project_id = $1 AND commit_id = $2",
                    self.prefix
                ),
                project_id,
                object_id,
            )
            .await?;

        let Some(row) = row else {
            return Ok(None);
        };

        let change_id: Vec<u8> = row.get(0);
        let data: Vec<u8> = row.get(1);
        let author_repo_id: String = row.get(2);
        let actor_sub: Option<String> = row.get(3);
        let actor_uid: Option<String> = row.get(4);
        let created_at: DateTime<Utc> = row.get(5);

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
            created_at_unix_ms: utc_to_ms(created_at),
        };
        self.cache
            .put_commit_extras(project_id, object_id, Arc::new(extras.clone()), weight);
        Ok(Some(extras))
    }

    async fn count_commits(&self, project_id: Option<&str>) -> StoreResult<i64> {
        let client = self.get_client().await?;
        let row = match project_id {
            Some(pid) if !pid.is_empty() => client
                .query_one(
                    &format!(
                        "SELECT COUNT(*) FROM {}commit_extras WHERE project_id = $1",
                        self.prefix
                    ),
                    &[&pid],
                )
                .await
                .map_err(pg_err)?,
            _ => client
                .query_one(
                    &format!("SELECT COUNT(*) FROM {}commit_extras", self.prefix),
                    &[],
                )
                .await
                .map_err(pg_err)?,
        };
        Ok(row.get(0))
    }

    async fn ping(&self) -> StoreResult<()> {
        let client = self.get_client().await?;
        client.batch_execute("SELECT 1").await.map_err(pg_err)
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
        let none_bytes: Option<&[u8]> = None;
        let some_key: Option<&str> = Some(blob_key);
        let sha256_slice: &[u8] = &sha256;
        self.execute_with_retry(
            &format!(
                "INSERT INTO {}objects \
                 (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256) \
                 VALUES ($1, $2, 'blob', $3, $4, $5, $6) \
                 ON CONFLICT (project_id, object_id) DO NOTHING",
                self.prefix
            ),
            &[
                &project_id,
                &object_id,
                &none_bytes,
                &some_key,
                &size_i64,
                &Some(sha256_slice),
            ],
        )
        .await?;
        Ok(())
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
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        let client = self.get_client().await?;
        let rows = if let Some(hi) = high {
            client
                .query(
                    &format!(
                        "SELECT commit_id FROM {}commit_extras \
                         WHERE project_id = $1 AND commit_id >= $2 AND commit_id < $3 \
                         ORDER BY commit_id ASC LIMIT $4",
                        self.prefix
                    ),
                    &[&project_id, &low, &hi, &limit_i64],
                )
                .await
                .map_err(pg_err)?
        } else {
            client
                .query(
                    &format!(
                        "SELECT commit_id FROM {}commit_extras \
                         WHERE project_id = $1 AND commit_id >= $2 \
                         ORDER BY commit_id ASC LIMIT $3",
                        self.prefix
                    ),
                    &[&project_id, &low, &limit_i64],
                )
                .await
                .map_err(pg_err)?
        };
        Ok(rows.into_iter().map(|r| r.get::<_, Vec<u8>>(0)).collect())
    }

    async fn graph_commit_ancestors(
        &self,
        project_id: &str,
        commit_id: &[u8],
        max_depth: u32,
    ) -> StoreResult<Vec<Vec<u8>>> {
        let depth = max_depth.clamp(1, 64) as i64;
        let pool = self.pool.clone();
        let disable_prepared_cache = self.disable_prepared_cache;
        let pid = project_id.to_string();
        let cid = commit_id.to_vec();
        let prefix = self.prefix.clone();
        if self.use_serializable_tx {
            // Spanner PGAdapter rejects WITH RECURSIVE; walk bounded BFS hops iteratively.
            return self
                .run_on_rt(async move {
                    let client = pool.get().await.map_err(map_pool_err)?;
                    let mut visited: std::collections::HashSet<Vec<u8>> =
                        std::collections::HashSet::new();
                    let mut frontier: Vec<Vec<u8>> = vec![cid];
                    for _ in 0..depth {
                        if frontier.is_empty() {
                            break;
                        }
                        let mut next_frontier: Vec<Vec<u8>> = Vec::new();
                        for chunk in frontier.chunks(SPANNER_GRAPH_FRONTIER_CHUNK_SIZE) {
                            if disable_prepared_cache {
                                client.statement_cache.clear();
                            }
                            let sql = build_spanner_ancestors_hop_sql(&prefix, chunk.len());
                            let mut params: Vec<&(dyn ToSql + Sync)> =
                                Vec::with_capacity(1 + chunk.len());
                            params.push(&pid);
                            for id in chunk {
                                params.push(id);
                            }
                            let rows = client.query(&sql, &params).await.map_err(pg_err)?;
                            for row in rows {
                                let parent_id: Vec<u8> = row.get(0);
                                if visited.insert(parent_id.clone()) {
                                    next_frontier.push(parent_id);
                                }
                            }
                        }
                        frontier = next_frontier;
                    }
                    Ok(visited.into_iter().collect())
                })
                .await;
        }
        let sql = format!(
            "WITH RECURSIVE anc(commit_id, depth) AS ( \
                 SELECT cp.parent_commit_id, 1::BIGINT \
                 FROM {prefix}commit_parents cp \
                 INNER JOIN {prefix}commit_extras ce \
                   ON ce.project_id = cp.project_id AND ce.commit_id = cp.parent_commit_id \
                 WHERE cp.project_id = $1 AND cp.child_commit_id = $2 \
                 UNION \
                 SELECT cp.parent_commit_id, a.depth + 1::BIGINT \
                 FROM anc a \
                 INNER JOIN {prefix}commit_parents cp \
                   ON cp.project_id = $1 AND cp.child_commit_id = a.commit_id \
                 INNER JOIN {prefix}commit_extras ce \
                   ON ce.project_id = cp.project_id AND ce.commit_id = cp.parent_commit_id \
                 WHERE a.depth < $3::BIGINT \
             ) \
             SELECT DISTINCT commit_id FROM anc",
        );
        self.run_on_rt(async move {
            let client = pool.get().await.map_err(map_pool_err)?;
            if disable_prepared_cache {
                client.statement_cache.clear();
            }
            let rows = client
                .query(&sql, &[&pid, &cid, &depth])
                .await
                .map_err(pg_err)?;
            Ok(rows.into_iter().map(|r| r.get::<_, Vec<u8>>(0)).collect())
        })
        .await
    }

    async fn graph_tree_objects(
        &self,
        project_id: &str,
        root_tree_id: &[u8],
        max_depth: u32,
    ) -> StoreResult<Vec<Vec<u8>>> {
        let depth = max_depth.clamp(1, 16) as i64;
        let pool = self.pool.clone();
        let disable_prepared_cache = self.disable_prepared_cache;
        let pid = project_id.to_string();
        let tid = root_tree_id.to_vec();
        let prefix = self.prefix.clone();
        if self.use_serializable_tx {
            // Spanner PGAdapter rejects WITH RECURSIVE; walk tree levels iteratively.
            return self
                .run_on_rt(async move {
                    let client = pool.get().await.map_err(map_pool_err)?;
                    let mut objects: std::collections::HashSet<Vec<u8>> =
                        std::collections::HashSet::new();
                    let mut expanded_trees: std::collections::HashSet<Vec<u8>> =
                        std::collections::HashSet::new();
                    expanded_trees.insert(tid.clone());
                    let mut frontier: Vec<Vec<u8>> = vec![tid];
                    for _ in 0..depth {
                        if frontier.is_empty() {
                            break;
                        }
                        let mut next_frontier: Vec<Vec<u8>> = Vec::new();
                        for chunk in frontier.chunks(SPANNER_GRAPH_FRONTIER_CHUNK_SIZE) {
                            if disable_prepared_cache {
                                client.statement_cache.clear();
                            }
                            let sql = build_spanner_tree_objects_hop_sql(&prefix, chunk.len());
                            let mut params: Vec<&(dyn ToSql + Sync)> =
                                Vec::with_capacity(1 + chunk.len());
                            params.push(&pid);
                            for id in chunk {
                                params.push(id);
                            }
                            let rows = client.query(&sql, &params).await.map_err(pg_err)?;
                            for row in rows {
                                let child_id: Vec<u8> = row.get(0);
                                let child_kind: i64 = row.get(1);
                                objects.insert(child_id.clone());
                                if child_kind == TREE_EDGE_KIND_TREE
                                    && expanded_trees.insert(child_id.clone())
                                {
                                    next_frontier.push(child_id);
                                }
                            }
                        }
                        frontier = next_frontier;
                    }
                    Ok(objects.into_iter().collect())
                })
                .await;
        }
        let sql = format!(
            "WITH RECURSIVE walked(object_id, child_kind, depth) AS ( \
                 SELECT te.child_id, te.child_kind, 1::BIGINT \
                 FROM {prefix}tree_edges te \
                 INNER JOIN {prefix}objects o \
                   ON o.project_id = te.project_id AND o.object_id = te.child_id \
                 WHERE te.project_id = $1 AND te.tree_id = $2 \
                 UNION \
                 SELECT te.child_id, te.child_kind, w.depth + 1::BIGINT \
                 FROM walked w \
                 INNER JOIN {prefix}tree_edges te \
                   ON te.project_id = $1 AND te.tree_id = w.object_id \
                 INNER JOIN {prefix}objects o \
                   ON o.project_id = te.project_id AND o.object_id = te.child_id \
                 WHERE w.child_kind = {tree_kind}::BIGINT AND w.depth < $3::BIGINT \
             ) \
             SELECT DISTINCT object_id FROM walked",
            tree_kind = TREE_EDGE_KIND_TREE,
        );
        self.run_on_rt(async move {
            let client = pool.get().await.map_err(map_pool_err)?;
            if disable_prepared_cache {
                client.statement_cache.clear();
            }
            let rows = client
                .query(&sql, &[&pid, &tid, &depth])
                .await
                .map_err(pg_err)?;
            Ok(rows.into_iter().map(|r| r.get::<_, Vec<u8>>(0)).collect())
        })
        .await
    }

    async fn graph_commit_parents(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> StoreResult<Vec<Vec<u8>>> {
        let sql = format!(
            "SELECT cp.parent_commit_id \
             FROM {prefix}commit_parents cp \
             INNER JOIN {prefix}commit_extras ce \
               ON ce.project_id = cp.project_id AND ce.commit_id = cp.parent_commit_id \
             WHERE cp.project_id = $1 AND cp.child_commit_id = $2 \
             ORDER BY cp.parent_ord ASC",
            prefix = self.prefix
        );
        let pool = self.pool.clone();
        let disable_prepared_cache = self.disable_prepared_cache;
        let pid = project_id.to_string();
        let cid = commit_id.to_vec();
        self.run_on_rt(async move {
            let client = pool.get().await.map_err(map_pool_err)?;
            if disable_prepared_cache {
                client.statement_cache.clear();
            }
            let rows = client.query(&sql, &[&pid, &cid]).await.map_err(pg_err)?;
            Ok(rows.into_iter().map(|r| r.get::<_, Vec<u8>>(0)).collect())
        })
        .await
    }
}

#[async_trait]
impl OpStore for PostgresStore {
    async fn get_operation(&self, repo_id: &str, op_id: &[u8]) -> StoreResult<Option<Operation>> {
        if let Some(op) = self.cache.get_operation(repo_id, op_id) {
            return Ok(Some(op));
        }
        let repo_key = compute_repo_key(repo_id);
        let client = self.get_client().await?;
        let row = client
            .query_opt(
                &format!(
                    "SELECT data FROM {}operations WHERE repo_key = $1 AND op_id = $2",
                    self.prefix
                ),
                &[&repo_key, &op_id],
            )
            .await
            .map_err(pg_err)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let data: Vec<u8> = row.get(0);
        let op = Operation::decode(data.as_slice())
            .map_err(|e| StoreError::Internal(format!("decode Operation proto: {e}")))?;
        self.cache.put_operation(repo_id, op_id, op.clone());
        Ok(Some(op))
    }

    async fn put_operation(&self, repo_id: &str, op_id: &[u8], op: &Operation) -> StoreResult<()> {
        let repo_key = compute_repo_key(repo_id);
        let data = op.encode_to_vec();
        self.execute_with_retry(
            &format!(
                "INSERT INTO {}operations (repo_key, op_id, data) \
                 VALUES ($1, $2, $3) ON CONFLICT (repo_key, op_id) DO NOTHING",
                self.prefix
            ),
            &[&repo_key, &op_id, &data.as_slice()],
        )
        .await?;
        self.cache.put_operation(repo_id, op_id, op.clone());
        Ok(())
    }

    async fn get_view(&self, _repo_id: &str, view_id: &[u8]) -> StoreResult<Option<View>> {
        if let Some(view) = self.cache.get_view(view_id) {
            return Ok(Some(view));
        }
        let client = self.get_client().await?;
        let row = client
            .query_opt(
                &format!("SELECT data FROM {}views WHERE view_id = $1", self.prefix),
                &[&view_id],
            )
            .await
            .map_err(pg_err)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let data: Vec<u8> = row.get(0);
        let view = View::decode(data.as_slice())
            .map_err(|e| StoreError::Internal(format!("decode View proto: {e}")))?;
        self.cache.put_view(view_id, view.clone());
        Ok(Some(view))
    }

    async fn put_view(&self, _repo_id: &str, view_id: &[u8], view: &View) -> StoreResult<()> {
        let data = view.encode_to_vec();
        self.execute_with_retry(
            &format!(
                "INSERT INTO {}views (view_id, data) \
                 VALUES ($1, $2) ON CONFLICT (view_id) DO NOTHING",
                self.prefix
            ),
            &[&view_id, &data.as_slice()],
        )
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
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        let client = self.get_client().await?;
        let rows = if let Some(hi) = high {
            client
                .query(
                    &format!(
                        "SELECT op_id FROM {}operations \
                         WHERE repo_key = $1 AND op_id >= $2 AND op_id < $3 \
                         ORDER BY op_id ASC LIMIT $4",
                        self.prefix
                    ),
                    &[&repo_key, &low, &hi, &limit_i64],
                )
                .await
                .map_err(pg_err)?
        } else {
            client
                .query(
                    &format!(
                        "SELECT op_id FROM {}operations \
                         WHERE repo_key = $1 AND op_id >= $2 \
                         ORDER BY op_id ASC LIMIT $3",
                        self.prefix
                    ),
                    &[&repo_key, &low, &limit_i64],
                )
                .await
                .map_err(pg_err)?
        };
        Ok(rows.into_iter().map(|r| r.get::<_, Vec<u8>>(0)).collect())
    }
}

#[async_trait]
impl OpHeadsStore for PostgresStore {
    /// Pure read-only snapshot of live `cc_op_heads` ordered lexicographically ascending.
    /// Never performs writes or reconciliation side effects.
    async fn get_op_heads(&self, repo_id: &str) -> StoreResult<Vec<Vec<u8>>> {
        let repo_key = compute_repo_key(repo_id);
        let client = self.get_client().await?;
        let rows = client
            .query(
                &format!(
                    "SELECT op_id FROM {}op_heads WHERE repo_key = $1 ORDER BY op_id ASC",
                    self.prefix
                ),
                &[&repo_key],
            )
            .await
            .map_err(pg_err)?;
        if rows.is_empty() {
            Ok(vec![ROOT_OPERATION_ID_BYTES.to_vec()])
        } else {
            Ok(rows.into_iter().map(|r| r.get::<_, Vec<u8>>(0)).collect())
        }
    }

    /// Lock-free additive atomic set-delta `(heads \ old_ids) U {new_id}` under default
    /// transaction isolation (`READ COMMITTED` on PG17, point row mutations on `spanner-pg`),
    /// with deduplicated lexicographically sorted deletes and SQLSTATE `40001`/`40P01` retry.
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

        if !self.use_serializable_tx {
            let repo_hex = hex::encode(&repo_key);
            let new_hex = hex::encode(new_id);
            let mut sql = String::with_capacity(256 + sorted_removes.len() * 112);
            use std::fmt::Write as _;
            sql.push_str("BEGIN; ");
            for old_id in &sorted_removes {
                let _ = write!(
                    sql,
                    "DELETE FROM {prefix}op_heads WHERE repo_key = '\\x{repo_hex}' AND op_id = '\\x{}'; ",
                    hex::encode(old_id),
                    prefix = self.prefix
                );
            }
            let _ = write!(
                sql,
                "INSERT INTO {prefix}op_heads (repo_key, op_id) VALUES ('\\x{repo_hex}', '\\x{new_hex}') ON CONFLICT (repo_key, op_id) DO NOTHING; \
                 SELECT encode(op_id, 'hex') FROM {prefix}op_heads WHERE repo_key = '\\x{repo_hex}' ORDER BY op_id ASC; \
                 COMMIT;",
                prefix = self.prefix
            );

            for retry in 0..=MAX_SERIALIZABLE_RETRIES {
                let client = self.get_client().await?;
                match client.simple_query(&sql).await {
                    Ok(msgs) => {
                        let mut heads = Vec::new();
                        for msg in msgs {
                            if let SimpleQueryMessage::Row(row) = msg {
                                if let Some(h) = row.get(0) {
                                    if row.columns().first().is_some_and(|c| c.name() == "encode") {
                                        let bytes = hex::decode(h).map_err(|e| {
                                            StoreError::Internal(format!("decode op_id hex: {e}"))
                                        })?;
                                        heads.push(bytes);
                                    }
                                }
                            }
                        }
                        return Ok(heads);
                    }
                    Err(e) if is_retryable_sql_error(&e) => {
                        rollback_or_detach(client).await;
                        if retry < MAX_SERIALIZABLE_RETRIES {
                            self.record_retry();
                            tokio::time::sleep(retry_jitter_duration(retry)).await;
                            continue;
                        }
                        return Err(StoreError::SerializationConflict(e.to_string()));
                    }
                    Err(e) => {
                        drop(deadpool_postgres::Object::take(client));
                        return Err(pg_err(e));
                    }
                }
            }
            unreachable!()
        }

        // Spanner PGAdapter: default transaction isolation (native Spanner row mutations) with NO
        // whole-repo predicate SELECT inside the write transaction.
        for retry in 0..=MAX_SERIALIZABLE_RETRIES {
            let mut client = self.get_client().await?;
            let attempt: Result<(), (TxAttemptError, bool)> = async {
                let tx = client
                    .transaction()
                    .await
                    .map_err(|e| (TxAttemptError::Pg(e), true))?;

                let body: Result<(), TxAttemptError> = async {
                    for old_id in &sorted_removes {
                        let old_slice: &[u8] = old_id.as_slice();
                        tx.execute(
                            &format!(
                                "DELETE FROM {}op_heads WHERE repo_key = $1 AND op_id = $2",
                                self.prefix
                            ),
                            &[&repo_key, &old_slice],
                        )
                        .await?;
                    }

                    tx.execute(
                        &format!(
                            "INSERT INTO {}op_heads (repo_key, op_id) \
                             VALUES ($1, $2) ON CONFLICT (repo_key, op_id) DO NOTHING",
                            self.prefix
                        ),
                        &[&repo_key, &new_id],
                    )
                    .await?;
                    Ok(())
                }
                .await;

                match body {
                    Ok(()) => {
                        if let Err(e) = tx.commit().await {
                            let detach = should_detach_after_commit_err(&e);
                            return Err((TxAttemptError::Pg(e), detach));
                        }
                        Ok(())
                    }
                    Err(err) => {
                        let detach = !finish_tx_rollback(tx, PG_ROLLBACK_TIMEOUT).await;
                        Err((err, detach))
                    }
                }
            }
            .await;

            match attempt {
                Ok(()) => {
                    // Read current sorted heads outside the write transaction so no whole-repo
                    // read-write range lock is taken during ordinary additive updates.
                    let rows = client
                        .query(
                            &format!(
                                "SELECT op_id FROM {}op_heads WHERE repo_key = $1 ORDER BY op_id ASC",
                                self.prefix
                            ),
                            &[&repo_key],
                        )
                        .await
                        .map_err(pg_err)?;
                    return Ok(rows.into_iter().map(|r| r.get::<_, Vec<u8>>(0)).collect());
                }
                Err((TxAttemptError::Pg(e), detach)) if is_retryable_sql_error(&e) => {
                    if detach {
                        drop(deadpool_postgres::Object::take(client));
                    } else {
                        drop(client);
                    }
                    if retry < MAX_SERIALIZABLE_RETRIES {
                        self.record_retry();
                        tokio::time::sleep(retry_jitter_duration(retry)).await;
                        continue;
                    }
                    return Err(StoreError::SerializationConflict(e.to_string()));
                }
                Err((TxAttemptError::Pg(e), detach)) => {
                    if detach {
                        drop(deadpool_postgres::Object::take(client));
                    }
                    return Err(pg_err(e));
                }
                Err((TxAttemptError::Domain(e), detach)) => {
                    if detach {
                        drop(deadpool_postgres::Object::take(client));
                    }
                    return Err(e);
                }
            }
        }
        unreachable!()
    }

    async fn compare_and_swap_op_heads(
        &self,
        repo_id: &str,
        expected_heads: &[Vec<u8>],
        new_head: &[u8],
    ) -> StoreResult<()> {
        let deletes = validate_cas_op_heads_args(repo_id, expected_heads, new_head)?;
        let new_already_expected = expected_heads.iter().any(|h| h.as_slice() == new_head);
        let repo_key = compute_repo_key(repo_id);

        for retry in 0..=MAX_SERIALIZABLE_RETRIES {
            let mut client = self.get_client().await?;
            let attempt: Result<(), (TxAttemptError, bool)> = async {
                let mut builder = client.build_transaction();
                if !self.use_serializable_tx {
                    builder = builder.isolation_level(IsolationLevel::Serializable);
                }
                let tx = builder.start().await.map_err(|e| (TxAttemptError::Pg(e), true))?;

                let body: Result<(), TxAttemptError> = async {
                    let select_sql = if self.use_serializable_tx {
                        format!(
                            "SELECT op_id FROM {}op_heads WHERE repo_key = $1 ORDER BY op_id ASC",
                            self.prefix
                        )
                    } else {
                        format!(
                            "SELECT op_id FROM {}op_heads WHERE repo_key = $1 ORDER BY op_id ASC FOR UPDATE",
                            self.prefix
                        )
                    };
                    let rows = tx.query(&select_sql, &[&repo_key]).await?;
                    let live: Vec<Vec<u8>> =
                        rows.into_iter().map(|r| r.get::<_, Vec<u8>>(0)).collect();
                    if live.as_slice() != expected_heads {
                        return Err(TxAttemptError::Domain(StoreError::SerializationConflict(
                            format!(
                                "op heads CAS mismatch on repo {repo_id:?}: expected {} head(s), found {} live head(s)",
                                expected_heads.len(),
                                live.len()
                            ),
                        )));
                    }

                    for old_id in &deletes {
                        let old_slice: &[u8] = old_id.as_slice();
                        let affected = tx
                            .execute(
                                &format!(
                                    "DELETE FROM {}op_heads WHERE repo_key = $1 AND op_id = $2",
                                    self.prefix
                                ),
                                &[&repo_key, &old_slice],
                            )
                            .await?;
                        if affected != 1 {
                            return Err(TxAttemptError::Domain(StoreError::SerializationConflict(
                                format!(
                                    "op head {} changed concurrently during CAS on repo {repo_id:?}",
                                    hex::encode(old_slice)
                                ),
                            )));
                        }
                    }

                    if !new_already_expected {
                        tx.execute(
                            &format!(
                                "INSERT INTO {}op_heads (repo_key, op_id) \
                                 VALUES ($1, $2) ON CONFLICT (repo_key, op_id) DO NOTHING",
                                self.prefix
                            ),
                            &[&repo_key, &new_head],
                        )
                        .await?;
                    }
                    Ok(())
                }
                .await;

                match body {
                    Ok(()) => {
                        if let Err(e) = tx.commit().await {
                            let detach = should_detach_after_commit_err(&e);
                            return Err((TxAttemptError::Pg(e), detach));
                        }
                        Ok(())
                    }
                    Err(err) => {
                        let detach = !finish_tx_rollback(tx, PG_ROLLBACK_TIMEOUT).await;
                        Err((err, detach))
                    }
                }
            }
            .await;

            match attempt {
                Ok(()) => return Ok(()),
                Err((TxAttemptError::Pg(e), detach)) if is_retryable_sql_error(&e) => {
                    if detach {
                        drop(deadpool_postgres::Object::take(client));
                    } else {
                        drop(client);
                    }
                    if retry < MAX_SERIALIZABLE_RETRIES {
                        self.record_retry();
                        tokio::time::sleep(retry_jitter_duration(retry)).await;
                        continue;
                    }
                    return Err(StoreError::SerializationConflict(e.to_string()));
                }
                Err((TxAttemptError::Pg(e), detach)) => {
                    if detach {
                        drop(deadpool_postgres::Object::take(client));
                    }
                    return Err(pg_err(e));
                }
                Err((TxAttemptError::Domain(e), detach)) => {
                    if detach {
                        drop(deadpool_postgres::Object::take(client));
                    }
                    return Err(e);
                }
            }
        }
        unreachable!()
    }
}

#[async_trait]
impl WorkspaceStore for PostgresStore {
    async fn get_workspace_state(&self, workspace_id: &str) -> StoreResult<Option<WcStateRecord>> {
        let wc_key = compute_wc_key(workspace_id);
        let client = self.get_client().await?;
        let row = client
            .query_opt(
                &format!(
                    "SELECT s.wc_key, s.workspace_id, s.project_id, s.repo_key, r.repo_id, \
                            s.wc_commit_id, s.at_op_id, s.applied_seq, s.owner_sub, s.owner_uid, s.updated_at \
                     FROM {}wc_state s \
                     LEFT JOIN {}repos r ON r.repo_key = s.repo_key \
                     WHERE s.wc_key = $1",
                    self.prefix, self.prefix
                ),
                &[&wc_key],
            )
            .await
            .map_err(pg_err)?;

        Ok(row.map(|r| self.parse_wc_state_row(&r)))
    }

    async fn upsert_workspace_state(&self, state: &WcStateRecord) -> StoreResult<()> {
        let wc_key = compute_wc_key(&state.workspace_id);
        let repo_key = compute_repo_key(&state.repo_id);
        let updated_at = ms_to_utc(state.updated_at_unix_ms);
        let sql = self.upsert_wc_state_sql();
        let owner_uid = state.owner_uid.as_deref();
        let params: [&(dyn tokio_postgres::types::ToSql + Sync); 10] = [
            &wc_key,
            &state.workspace_id,
            &state.project_id,
            &repo_key,
            &state.wc_commit_id,
            &state.at_op_id,
            &state.applied_seq,
            &state.owner_sub,
            &owner_uid,
            &updated_at,
        ];

        if let Some(client) = self.take_held_lock_client(&state.workspace_id).await {
            // Lock holder: write inside the FOR UPDATE transaction and COMMIT it.
            let res: Result<(), tokio_postgres::Error> = async {
                client.execute(&sql, &params).await?;
                client.batch_execute("COMMIT").await
            }
            .await;
            if let Err(e) = res {
                drop(deadpool_postgres::Object::take(client));
                return Err(pg_err(e));
            }
        } else {
            self.execute_with_retry(&sql, &params).await?;
        }

        self.workspace_names
            .insert(state.workspace_id.clone(), state.workspace_name.clone());
        self.notifier_for(&state.workspace_id).notify_waiters();
        Ok(())
    }

    async fn delete_workspace(&self, workspace_id: &str) -> StoreResult<bool> {
        let wc_key = compute_wc_key(workspace_id);
        let del_changes = format!("DELETE FROM {}wc_changes WHERE wc_key = $1", self.prefix);
        let del_state = format!("DELETE FROM {}wc_state WHERE wc_key = $1", self.prefix);

        let deleted = if let Some(client) = self.take_held_lock_client(workspace_id).await {
            let res: Result<u64, tokio_postgres::Error> = async {
                client.execute(&del_changes, &[&wc_key]).await?;
                let n = client.execute(&del_state, &[&wc_key]).await?;
                client.batch_execute("COMMIT").await?;
                Ok(n)
            }
            .await;
            match res {
                Ok(n) => n,
                Err(e) => {
                    drop(deadpool_postgres::Object::take(client));
                    return Err(pg_err(e));
                }
            }
        } else {
            let mut deleted_rows = 0u64;
            for retry in 0..=MAX_SERIALIZABLE_RETRIES {
                let mut client = self.get_client().await?;
                let attempt: Result<u64, (tokio_postgres::Error, bool)> = async {
                    let mut builder = client.build_transaction();
                    if self.use_serializable_tx {
                        builder = builder.isolation_level(IsolationLevel::Serializable);
                    }
                    let tx = builder.start().await.map_err(|e| (e, true))?;
                    let body: Result<u64, tokio_postgres::Error> = async {
                        tx.execute(&del_changes, &[&wc_key]).await?;
                        tx.execute(&del_state, &[&wc_key]).await
                    }
                    .await;
                    match body {
                        Ok(n) => {
                            if let Err(e) = tx.commit().await {
                                let detach = should_detach_after_commit_err(&e);
                                return Err((e, detach));
                            }
                            Ok(n)
                        }
                        Err(e) => {
                            let detach = !finish_tx_rollback(tx, PG_ROLLBACK_TIMEOUT).await;
                            Err((e, detach))
                        }
                    }
                }
                .await;
                match attempt {
                    Ok(n) => {
                        deleted_rows = n;
                        break;
                    }
                    Err((e, detach)) if is_retryable_sql_error(&e) => {
                        if detach {
                            drop(deadpool_postgres::Object::take(client));
                        } else {
                            drop(client);
                        }
                        if retry < MAX_SERIALIZABLE_RETRIES {
                            self.record_retry();
                            tokio::time::sleep(retry_jitter_duration(retry)).await;
                            continue;
                        }
                        return Err(StoreError::SerializationConflict(e.to_string()));
                    }
                    Err((e, detach)) => {
                        if detach {
                            drop(deadpool_postgres::Object::take(client));
                        }
                        return Err(pg_err(e));
                    }
                }
            }
            deleted_rows
        };

        self.workspace_names.remove(workspace_id);
        self.synthetic_wc_sizes.retain(|(k, _), _| k != &wc_key);
        Ok(deleted > 0)
    }

    async fn count_active_workspaces(&self, project_id: Option<&str>) -> StoreResult<i64> {
        let client = self.get_client().await?;
        let row = match project_id {
            Some(pid) if !pid.is_empty() => client
                .query_one(
                    &format!(
                        "SELECT COUNT(*) FROM {}wc_state WHERE project_id = $1",
                        self.prefix
                    ),
                    &[&pid],
                )
                .await
                .map_err(pg_err)?,
            _ => client
                .query_one(
                    &format!("SELECT COUNT(*) FROM {}wc_state", self.prefix),
                    &[],
                )
                .await
                .map_err(pg_err)?,
        };
        Ok(row.get(0))
    }

    async fn list_projects_for_owner(&self, owner_sub: &str) -> StoreResult<Vec<String>> {
        if owner_sub.is_empty() {
            return Ok(Vec::new());
        }
        let client = self.get_client().await?;
        let rows = client
            .query(
                &format!(
                    "SELECT DISTINCT project_id FROM {}wc_state \
                     WHERE owner_sub = $1 AND project_id <> '' \
                     ORDER BY project_id",
                    self.prefix
                ),
                &[&owner_sub],
            )
            .await
            .map_err(pg_err)?;
        Ok(rows.into_iter().map(|r| r.get::<_, String>(0)).collect())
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

        for retry in 0..=MAX_SERIALIZABLE_RETRIES {
            let mut client = self.get_client().await?;
            let attempt: Result<WriteChangesOutcome, (TxAttemptError, bool)> = async {
                let mut builder = client.build_transaction();
                if self.use_serializable_tx {
                    builder = builder.isolation_level(IsolationLevel::Serializable);
                }
                let tx = builder.start().await.map_err(|e| (TxAttemptError::Pg(e), true))?;

                let body: Result<WriteChangesOutcome, TxAttemptError> = async {
                // Deduplicate by path (keeping highest seq per path) so one multi-row
                // ON CONFLICT DO UPDATE statement never updates the same row twice.
                let mut deduped: BTreeMap<&str, &PendingWcChange> = BTreeMap::new();
                for e in entries {
                    deduped.insert(e.path.as_str(), e);
                }
                let unique_entries: Vec<&PendingWcChange> = deduped.into_values().collect();
                let use_fast_pending_sum = !self.use_serializable_tx
                    && self.synthetic_wc_sizes.is_empty()
                    && entries
                        .iter()
                        .all(|e| e.kind == WcChangeKind::Delete || e.size_bytes > 0);

                let (current_applied_seq, pending_bytes) = if use_fast_pending_sum {
                    let unique_paths: Vec<&str> =
                        unique_entries.iter().map(|e| e.path.as_str()).collect();
                    let state_row = tx
                        .query_opt(
                            &format!(
                                "SELECT s.applied_seq, \
                                        COALESCE(( \
                                            SELECT SUM(COALESCE(o.size_bytes, 0))::BIGINT \
                                            FROM {prefix}wc_changes c \
                                            LEFT JOIN {prefix}objects o \
                                              ON o.project_id = s.project_id AND o.object_id = c.object_id \
                                            WHERE c.wc_key = $1 AND NOT (c.path = ANY($2)) \
                                        ), 0) \
                                 FROM {prefix}wc_state s \
                                 WHERE s.wc_key = $1 FOR UPDATE OF s",
                                prefix = self.prefix
                            ),
                            &[&wc_key, &unique_paths],
                        )
                        .await?
                        .ok_or_else(|| {
                            StoreError::NotFound(format!("workspace {workspace_id:?} not found"))
                        })?;
                    let cur_seq: i64 = state_row.get(0);
                    let expected_first = cur_seq + 1;
                    if first_seq != expected_first {
                        return Err(TxAttemptError::Domain(StoreError::FailedPrecondition(
                            format!(
                                "sequence gap or out-of-order WriteChanges on {workspace_id:?}: first_seq={first_seq}, expected {expected_first}"
                            ),
                        )));
                    }
                    let existing_rem_bytes: i64 = state_row.get(1);
                    let batch_bytes: i64 = unique_entries
                        .iter()
                        .map(|e| {
                            if e.kind == WcChangeKind::Delete {
                                0
                            } else {
                                e.size_bytes
                            }
                        })
                        .sum();
                    (cur_seq, existing_rem_bytes.saturating_add(batch_bytes))
                } else {
                    let state_sql = if self.use_serializable_tx {
                        format!(
                            "SELECT project_id, applied_seq FROM {}wc_state WHERE wc_key = $1",
                            self.prefix
                        )
                    } else {
                        format!(
                            "SELECT project_id, applied_seq FROM {}wc_state WHERE wc_key = $1 FOR UPDATE",
                            self.prefix
                        )
                    };
                    let state_row = tx
                        .query_opt(&state_sql, &[&wc_key])
                        .await?
                        .ok_or_else(|| {
                            StoreError::NotFound(format!("workspace {workspace_id:?} not found"))
                        })?;

                    let project_id: String = state_row.get(0);
                    let current_applied_seq: i64 = state_row.get(1);
                    let expected_first = current_applied_seq + 1;
                    if first_seq != expected_first {
                        return Err(TxAttemptError::Domain(StoreError::FailedPrecondition(
                            format!(
                                "sequence gap or out-of-order WriteChanges on {workspace_id:?}: first_seq={first_seq}, expected {expected_first}"
                            ),
                        )));
                    }

                    let existing_rows = tx
                        .query(
                            &format!(
                                "SELECT c.path, c.seq, c.kind, o.size_bytes \
                                 FROM {}wc_changes c \
                                 LEFT JOIN {}objects o \
                                   ON o.project_id = $2 AND o.object_id = c.object_id \
                                 WHERE c.wc_key = $1",
                                self.prefix, self.prefix
                            ),
                            &[&wc_key, &project_id],
                        )
                        .await?;

                    let mut candidate_sizes: BTreeMap<String, i64> = BTreeMap::new();
                    for r in existing_rows {
                        let path: String = r.get(0);
                        let seq: i64 = r.get(1);
                        let kind_str: String = r.get(2);
                        let joined_sz: Option<i64> = r.get(3);
                        let kind =
                            WcChangeKind::from_db_str(&kind_str).unwrap_or(WcChangeKind::File);
                        let sz = self.resolve_pending_size(&wc_key, &path, seq, &kind, joined_sz);
                        candidate_sizes.insert(path, sz);
                    }

                    for e in entries {
                        let sz = if e.kind == WcChangeKind::Delete {
                            0
                        } else if e.size_bytes > 0 {
                            e.size_bytes
                        } else if let Some(ref oid) = e.object_id {
                            let oid_row = tx
                                .query_opt(
                                    &format!(
                                        "SELECT size_bytes FROM {}objects WHERE project_id = $1 AND object_id = $2",
                                        self.prefix
                                    ),
                                    &[&project_id, &oid.as_slice()],
                                )
                                .await?;
                            oid_row.map(|r| r.get::<_, i64>(0)).unwrap_or(0)
                        } else {
                            0
                        };
                        candidate_sizes.insert(e.path.clone(), sz);
                    }

                    (current_applied_seq, candidate_sizes.values().sum())
                };

                if pending_bytes > max_pending_bytes {
                    return Err(TxAttemptError::Domain(StoreError::ResourceExhausted(
                        format!(
                            "workspace {workspace_id:?} pending change list ({pending_bytes} bytes) exceeds maxPendingBytes ({max_pending_bytes})"
                        ),
                    )));
                }

                let new_applied_seq = if entries.is_empty() {
                    current_applied_seq
                } else {
                    first_seq + entries.len() as i64 - 1
                };
                let now = Utc::now();

                if !unique_entries.is_empty() && !self.use_serializable_tx {
                    let mut sql = String::from("WITH up AS (INSERT INTO ");
                    sql.push_str(&self.prefix);
                    sql.push_str("wc_changes (wc_key, path, seq, kind, object_id) VALUES ");
                    let mut kinds: Vec<&'static str> = Vec::with_capacity(unique_entries.len());
                    let mut oids: Vec<Option<&[u8]>> = Vec::with_capacity(unique_entries.len());
                    for (idx, e) in unique_entries.iter().enumerate() {
                        if idx > 0 {
                            sql.push_str(", ");
                        }
                        let base = idx * 4 + 4;
                        use std::fmt::Write as _;
                        let _ = write!(
                            sql,
                            "($1, ${}, ${}, ${}, ${})",
                            base,
                            base + 1,
                            base + 2,
                            base + 3
                        );
                        kinds.push(e.kind.as_str());
                        oids.push(e.object_id.as_deref());
                    }
                    use std::fmt::Write as _;
                    let _ = write!(
                        sql,
                        " ON CONFLICT (wc_key, path) DO UPDATE SET seq = EXCLUDED.seq, kind = EXCLUDED.kind, object_id = EXCLUDED.object_id) \
                         UPDATE {prefix}wc_state SET applied_seq = $2, updated_at = $3 WHERE wc_key = $1",
                        prefix = self.prefix
                    );
                    let mut params: Vec<&(dyn ToSql + Sync)> =
                        Vec::with_capacity(3 + unique_entries.len() * 4);
                    params.push(&wc_key);
                    params.push(&new_applied_seq);
                    params.push(&now);
                    for (i, e) in unique_entries.iter().enumerate() {
                        params.push(&e.path);
                        params.push(&e.seq);
                        params.push(&kinds[i]);
                        params.push(&oids[i]);
                    }
                    tx.execute(&sql, &params).await?;
                } else {
                    for e in unique_entries {
                        let kind_str = e.kind.as_str();
                        let oid_opt: Option<&[u8]> = e.object_id.as_deref();
                        tx.execute(
                            &format!(
                                "INSERT INTO {}wc_changes (wc_key, path, seq, kind, object_id) \
                                 VALUES ($1, $2, $3, $4, $5) \
                                 ON CONFLICT (wc_key, path) DO UPDATE SET \
                                     seq = EXCLUDED.seq, \
                                     kind = EXCLUDED.kind, \
                                     object_id = EXCLUDED.object_id",
                                self.prefix
                            ),
                            &[&wc_key, &e.path, &e.seq, &kind_str, &oid_opt],
                        )
                        .await?;
                    }

                    tx.execute(
                        &format!(
                            "UPDATE {}wc_state SET applied_seq = $2, updated_at = $3 WHERE wc_key = $1",
                            self.prefix
                        ),
                        &[&wc_key, &new_applied_seq, &now],
                    )
                    .await?;
                }

                Ok(WriteChangesOutcome {
                    applied_seq: new_applied_seq,
                    pending_bytes,
                })
                }
                .await;

                match body {
                    Ok(outcome) => {
                        if let Err(e) = tx.commit().await {
                            let detach = should_detach_after_commit_err(&e);
                            return Err((TxAttemptError::Pg(e), detach));
                        }
                        Ok(outcome)
                    }
                    Err(err) => {
                        let detach = !finish_tx_rollback(tx, PG_ROLLBACK_TIMEOUT).await;
                        Err((err, detach))
                    }
                }
            }
            .await;

            match attempt {
                Ok(outcome) => {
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
                    return Ok(outcome);
                }
                Err((TxAttemptError::Pg(e), detach)) if is_retryable_sql_error(&e) => {
                    if detach {
                        drop(deadpool_postgres::Object::take(client));
                    } else {
                        drop(client);
                    }
                    if retry < MAX_SERIALIZABLE_RETRIES {
                        self.record_retry();
                        tokio::time::sleep(retry_jitter_duration(retry)).await;
                        continue;
                    }
                    return Err(StoreError::SerializationConflict(e.to_string()));
                }
                Err((TxAttemptError::Pg(e), detach)) => {
                    if detach {
                        drop(deadpool_postgres::Object::take(client));
                    }
                    return Err(pg_err(e));
                }
                Err((TxAttemptError::Domain(e), detach)) => {
                    if detach {
                        drop(deadpool_postgres::Object::take(client));
                    }
                    return Err(e);
                }
            }
        }
        unreachable!()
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
        if !self.uses_held_row_lock() {
            let held = Arc::new(HeldWorkspaceLock {
                client: AsyncMutex::new(None),
                expected_version: None,
            });
            return Ok(Box::new(PostgresWorkspaceLockGuard {
                workspace_id: workspace_id.to_string(),
                held,
                registry: self.held_locks.clone(),
                local_guard: Some(local_guard),
                lock_permit: None,
                rt_handle: self.rt_handle.clone(),
            }));
        }
        let lock_permit =
            self.lock_sem.clone().acquire_owned().await.map_err(|e| {
                StoreError::Internal(format!("workspace lock semaphore closed: {e}"))
            })?;

        let wc_key = compute_wc_key(workspace_id);
        let client = self.get_client().await?;
        let lock_res: Result<(), tokio_postgres::Error> = async {
            client.batch_execute("BEGIN").await?;
            client
                .query_opt(
                    &format!(
                        "SELECT wc_key FROM {}wc_state WHERE wc_key = $1 FOR UPDATE",
                        self.prefix
                    ),
                    &[&wc_key],
                )
                .await?;
            Ok(())
        }
        .await;
        if let Err(e) = lock_res {
            drop(deadpool_postgres::Object::take(client));
            return Err(pg_err(e));
        }

        let held = Arc::new(HeldWorkspaceLock {
            client: AsyncMutex::new(Some(client)),
            expected_version: None,
        });
        self.held_locks
            .insert(workspace_id.to_string(), held.clone());
        Ok(Box::new(PostgresWorkspaceLockGuard {
            workspace_id: workspace_id.to_string(),
            held,
            registry: self.held_locks.clone(),
            local_guard: Some(local_guard),
            lock_permit: Some(lock_permit),
            rt_handle: self.rt_handle.clone(),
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
        if !self.uses_held_row_lock() {
            let Some(rec) = self.get_workspace_state(workspace_id).await? else {
                drop(local_guard);
                return Ok(None);
            };
            let held = Arc::new(HeldWorkspaceLock {
                client: AsyncMutex::new(None),
                expected_version: Some((rec.wc_commit_id.clone(), rec.at_op_id.clone())),
            });
            self.held_locks
                .insert(workspace_id.to_string(), held.clone());
            let guard: Box<dyn WorkspaceLockGuard> = Box::new(PostgresWorkspaceLockGuard {
                workspace_id: workspace_id.to_string(),
                held,
                registry: self.held_locks.clone(),
                local_guard: Some(local_guard),
                lock_permit: None,
                rt_handle: self.rt_handle.clone(),
            });
            return Ok(Some((guard, rec)));
        }
        let lock_permit =
            self.lock_sem.clone().acquire_owned().await.map_err(|e| {
                StoreError::Internal(format!("workspace lock semaphore closed: {e}"))
            })?;

        let wc_key = compute_wc_key(workspace_id);
        let client = self.get_client().await?;
        let lock_res: Result<Option<tokio_postgres::Row>, tokio_postgres::Error> = async {
            client.batch_execute("BEGIN").await?;
            client
                .query_opt(
                    &format!(
                        "SELECT s.wc_key, s.workspace_id, s.project_id, s.repo_key, r.repo_id, \
                                s.wc_commit_id, s.at_op_id, s.applied_seq, s.owner_sub, s.owner_uid, s.updated_at \
                         FROM {}wc_state s \
                         LEFT JOIN {}repos r ON r.repo_key = s.repo_key \
                         WHERE s.wc_key = $1 FOR UPDATE OF s",
                        self.prefix, self.prefix
                    ),
                    &[&wc_key],
                )
                .await
        }
        .await;
        let row_opt = match lock_res {
            Ok(r) => r,
            Err(e) => {
                drop(deadpool_postgres::Object::take(client));
                return Err(pg_err(e));
            }
        };

        let Some(row) = row_opt else {
            rollback_or_detach(client).await;
            drop(lock_permit);
            drop(local_guard);
            return Ok(None);
        };

        let rec = self.parse_wc_state_row(&row);
        let held = Arc::new(HeldWorkspaceLock {
            client: AsyncMutex::new(Some(client)),
            expected_version: None,
        });
        self.held_locks
            .insert(workspace_id.to_string(), held.clone());
        let guard: Box<dyn WorkspaceLockGuard> = Box::new(PostgresWorkspaceLockGuard {
            workspace_id: workspace_id.to_string(),
            held,
            registry: self.held_locks.clone(),
            local_guard: Some(local_guard),
            lock_permit: Some(lock_permit),
            rt_handle: self.rt_handle.clone(),
        });
        Ok(Some((guard, rec)))
    }

    async fn lock_workspace_for_open(
        &self,
        workspace_id: &str,
        project_id: &str,
        repo_id: &str,
        owner_sub: &str,
        owner_uid: Option<&str>,
    ) -> StoreResult<Box<dyn WorkspaceLockGuard>> {
        let mutex = self
            .wc_locks
            .entry(workspace_id.to_string())
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone();
        let local_guard = mutex.lock_owned().await;
        if !self.uses_held_row_lock() {
            let held = Arc::new(HeldWorkspaceLock {
                client: AsyncMutex::new(None),
                expected_version: None,
            });
            return Ok(Box::new(PostgresWorkspaceLockGuard {
                workspace_id: workspace_id.to_string(),
                held,
                registry: self.held_locks.clone(),
                local_guard: Some(local_guard),
                lock_permit: None,
                rt_handle: self.rt_handle.clone(),
            }));
        }
        let lock_permit =
            self.lock_sem.clone().acquire_owned().await.map_err(|e| {
                StoreError::Internal(format!("workspace lock semaphore closed: {e}"))
            })?;

        let wc_key = compute_wc_key(workspace_id);
        let repo_key = compute_repo_key(repo_id);
        let placeholder_oid: &[u8] = &[];
        let zero_seq: i64 = 0;
        let now = Utc::now();
        let client = self.get_client().await?;

        // Insert a provisional row inside the lock transaction BEFORE `SELECT ... FOR UPDATE`.
        // Two replicas racing a first-time OpenWorkspace both execute `INSERT ... ON CONFLICT DO
        // NOTHING`; PostgreSQL blocks the second replica until the first commits (so it observes
        // the committed row via `get_workspace_state`) or rolls back (so it creates the row).
        let lock_res: Result<(), tokio_postgres::Error> = async {
            client.batch_execute("BEGIN").await?;
            client
                .execute(
                    &format!(
                        "INSERT INTO {}wc_state \
                         (wc_key, workspace_id, project_id, repo_key, wc_commit_id, at_op_id, applied_seq, owner_sub, owner_uid, updated_at) \
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) \
                         ON CONFLICT (wc_key) DO NOTHING",
                        self.prefix
                    ),
                    &[
                        &wc_key,
                        &workspace_id,
                        &project_id,
                        &repo_key,
                        &placeholder_oid,
                        &placeholder_oid,
                        &zero_seq,
                        &owner_sub,
                        &owner_uid,
                        &now,
                    ],
                )
                .await?;
            client
                .query_opt(
                    &format!(
                        "SELECT wc_key FROM {}wc_state WHERE wc_key = $1 FOR UPDATE",
                        self.prefix
                    ),
                    &[&wc_key],
                )
                .await?;
            Ok(())
        }
        .await;
        if let Err(e) = lock_res {
            drop(deadpool_postgres::Object::take(client));
            return Err(pg_err(e));
        }

        let held = Arc::new(HeldWorkspaceLock {
            client: AsyncMutex::new(Some(client)),
            expected_version: None,
        });
        self.held_locks
            .insert(workspace_id.to_string(), held.clone());
        Ok(Box::new(PostgresWorkspaceLockGuard {
            workspace_id: workspace_id.to_string(),
            held,
            registry: self.held_locks.clone(),
            local_guard: Some(local_guard),
            lock_permit: Some(lock_permit),
            rt_handle: self.rt_handle.clone(),
        }))
    }

    async fn list_pending_changes(&self, workspace_id: &str) -> StoreResult<Vec<PendingWcChange>> {
        let wc_key = compute_wc_key(workspace_id);
        let client = self.get_client().await?;
        let rows = client
            .query(
                &format!(
                    "SELECT c.path, c.seq, c.kind, c.object_id, o.size_bytes \
                     FROM {}wc_changes c \
                     JOIN {}wc_state s ON s.wc_key = c.wc_key \
                     LEFT JOIN {}objects o \
                       ON o.project_id = s.project_id AND o.object_id = c.object_id \
                     WHERE c.wc_key = $1 \
                     ORDER BY c.path ASC",
                    self.prefix, self.prefix, self.prefix
                ),
                &[&wc_key],
            )
            .await
            .map_err(pg_err)?;

        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let path: String = r.get(0);
            let seq: i64 = r.get(1);
            let kind_str: String = r.get(2);
            let object_id: Option<Vec<u8>> = r.get(3);
            let joined_sz: Option<i64> = r.get(4);
            let kind = WcChangeKind::from_db_str(&kind_str).ok_or_else(|| {
                StoreError::Internal(format!(
                    "unknown WcChangeKind {kind_str:?} in cc_wc_changes"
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
        let updated_at = ms_to_utc(state.updated_at_unix_ms);

        if let Some(client) = self.take_held_lock_client(workspace_id).await {
            // Lock holder: the row is already locked FOR UPDATE in this transaction, so concurrent
            // WriteChanges are blocked and applied_seq is stable. Write state + delete snapshotted
            // changes in a single SQL round trip and COMMIT (releasing the row lock).
            let owner_uid = state.owner_uid.as_deref();
            let res: Result<(), tokio_postgres::Error> = async {
                if let Some(max_seq) = snapshotted_max_seq {
                    client
                        .execute(
                            &format!(
                                "WITH ups AS ( \
                                     INSERT INTO {prefix}wc_state \
                                     (wc_key, workspace_id, project_id, repo_key, wc_commit_id, at_op_id, applied_seq, owner_sub, owner_uid, updated_at) \
                                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) \
                                     ON CONFLICT (wc_key) DO UPDATE SET \
                                         workspace_id = EXCLUDED.workspace_id, \
                                         project_id = EXCLUDED.project_id, \
                                         repo_key = EXCLUDED.repo_key, \
                                         wc_commit_id = EXCLUDED.wc_commit_id, \
                                         at_op_id = EXCLUDED.at_op_id, \
                                         applied_seq = GREATEST({prefix}wc_state.applied_seq, EXCLUDED.applied_seq), \
                                         owner_sub = EXCLUDED.owner_sub, \
                                         owner_uid = EXCLUDED.owner_uid, \
                                         updated_at = EXCLUDED.updated_at \
                                 ) \
                                 DELETE FROM {prefix}wc_changes WHERE wc_key = $1 AND seq <= $11",
                                prefix = self.prefix
                            ),
                            &[
                                &wc_key,
                                &workspace_id,
                                &state.project_id,
                                &repo_key,
                                &state.wc_commit_id,
                                &state.at_op_id,
                                &state.applied_seq,
                                &state.owner_sub,
                                &owner_uid,
                                &updated_at,
                                &max_seq,
                            ],
                        )
                        .await?;
                } else {
                    let sql = self.upsert_wc_state_sql();
                    client
                        .execute(
                            &sql,
                            &[
                                &wc_key,
                                &workspace_id,
                                &state.project_id,
                                &repo_key,
                                &state.wc_commit_id,
                                &state.at_op_id,
                                &state.applied_seq,
                                &state.owner_sub,
                                &owner_uid,
                                &updated_at,
                            ],
                        )
                        .await?;
                }
                client.batch_execute("COMMIT").await
            }
            .await;
            if let Err(e) = res {
                drop(deadpool_postgres::Object::take(client));
                return Err(pg_err(e));
            }
            drop(client);
            self.workspace_names
                .insert(workspace_id.to_string(), state.workspace_name.clone());
            if let Some(max_seq) = snapshotted_max_seq {
                self.synthetic_wc_sizes
                    .retain(|(k, _), (seq, _)| k != &wc_key || *seq > max_seq);
            }
            self.notifier_for(workspace_id).notify_waiters();
            return Ok(());
        }

        let expected_version = if self.use_serializable_tx {
            self.expected_wc_version(workspace_id)
        } else {
            None
        };
        for retry in 0..=MAX_SERIALIZABLE_RETRIES {
            let mut client = self.get_client().await?;
            let attempt: Result<(), (TxAttemptError, bool)> = async {
                let mut builder = client.build_transaction();
                if self.use_serializable_tx {
                    builder = builder.isolation_level(IsolationLevel::Serializable);
                }
                let tx = builder.start().await.map_err(|e| (TxAttemptError::Pg(e), true))?;

                let body: Result<(), TxAttemptError> = async {
                let seq_sql = if self.use_serializable_tx {
                    format!(
                        "SELECT applied_seq, wc_commit_id, at_op_id FROM {}wc_state WHERE wc_key = $1",
                        self.prefix
                    )
                } else {
                    format!(
                        "SELECT applied_seq, wc_commit_id, at_op_id FROM {}wc_state WHERE wc_key = $1 FOR UPDATE",
                        self.prefix
                    )
                };
                let existing_row = tx.query_opt(&seq_sql, &[&wc_key]).await?;
                if let Some((exp_wc, exp_op)) = expected_version.as_ref() {
                    let matched = existing_row.as_ref().is_some_and(|r| {
                        let cur_wc: Vec<u8> = r.get(1);
                        let cur_op: Vec<u8> = r.get(2);
                        cur_wc == *exp_wc && cur_op == *exp_op
                    });
                    if !matched {
                        return Err(TxAttemptError::Domain(StoreError::SerializationConflict(
                            format!(
                                "concurrent workspace update detected on {workspace_id:?}"
                            ),
                        )));
                    }
                }
                let existing_seq: Option<i64> = existing_row.map(|r| r.get(0));

                let effective_applied_seq = match (existing_seq, snapshotted_max_seq) {
                    (Some(cur), Some(_)) => cur.max(state.applied_seq),
                    _ => state.applied_seq,
                };

                tx.execute(
                    &format!(
                        "INSERT INTO {}wc_state \
                         (wc_key, workspace_id, project_id, repo_key, wc_commit_id, at_op_id, applied_seq, owner_sub, owner_uid, updated_at) \
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) \
                         ON CONFLICT (wc_key) DO UPDATE SET \
                             workspace_id = EXCLUDED.workspace_id, \
                             project_id = EXCLUDED.project_id, \
                             repo_key = EXCLUDED.repo_key, \
                             wc_commit_id = EXCLUDED.wc_commit_id, \
                             at_op_id = EXCLUDED.at_op_id, \
                             applied_seq = EXCLUDED.applied_seq, \
                             owner_sub = EXCLUDED.owner_sub, \
                             owner_uid = EXCLUDED.owner_uid, \
                             updated_at = EXCLUDED.updated_at",
                        self.prefix
                    ),
                    &[
                        &wc_key,
                        &workspace_id,
                        &state.project_id,
                        &repo_key,
                        &state.wc_commit_id,
                        &state.at_op_id,
                        &effective_applied_seq,
                        &state.owner_sub,
                        &state.owner_uid.as_deref(),
                        &updated_at,
                    ],
                )
                .await?;

                if let Some(max_seq) = snapshotted_max_seq {
                    tx.execute(
                        &format!(
                            "DELETE FROM {}wc_changes WHERE wc_key = $1 AND seq <= $2",
                            self.prefix
                        ),
                        &[&wc_key, &max_seq],
                    )
                    .await?;
                }

                Ok(())
                }
                .await;

                match body {
                    Ok(()) => {
                        if let Err(e) = tx.commit().await {
                            let detach = should_detach_after_commit_err(&e);
                            return Err((TxAttemptError::Pg(e), detach));
                        }
                        Ok(())
                    }
                    Err(err) => {
                        let detach = !finish_tx_rollback(tx, PG_ROLLBACK_TIMEOUT).await;
                        Err((err, detach))
                    }
                }
            }
            .await;

            match attempt {
                Ok(()) => {
                    self.workspace_names
                        .insert(workspace_id.to_string(), state.workspace_name.clone());
                    if let Some(max_seq) = snapshotted_max_seq {
                        self.synthetic_wc_sizes
                            .retain(|(k, _), (seq, _)| k != &wc_key || *seq > max_seq);
                    }
                    self.notifier_for(workspace_id).notify_waiters();
                    return Ok(());
                }
                Err((TxAttemptError::Pg(e), detach)) if is_retryable_sql_error(&e) => {
                    if detach {
                        drop(deadpool_postgres::Object::take(client));
                    } else {
                        drop(client);
                    }
                    if retry < MAX_SERIALIZABLE_RETRIES {
                        self.record_retry();
                        tokio::time::sleep(retry_jitter_duration(retry)).await;
                        continue;
                    }
                    return Err(StoreError::SerializationConflict(e.to_string()));
                }
                Err((TxAttemptError::Pg(e), detach)) => {
                    if detach {
                        drop(deadpool_postgres::Object::take(client));
                    }
                    return Err(pg_err(e));
                }
                Err((TxAttemptError::Domain(e), detach)) => {
                    if detach {
                        drop(deadpool_postgres::Object::take(client));
                    }
                    return Err(e);
                }
            }
        }
        unreachable!()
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
        let updated_at = ms_to_utc(state.updated_at_unix_ms);

        if let Some(client) = self.take_held_lock_client(workspace_id).await {
            let owner_uid = state.owner_uid.as_deref();
            let res: Result<(), tokio_postgres::Error> = async {
                if let Some(max_seq) = snapshotted_max_seq {
                    client
                        .execute(
                            &format!(
                                "WITH ups AS ( \
                                     INSERT INTO {prefix}wc_state \
                                     (wc_key, workspace_id, project_id, repo_key, wc_commit_id, at_op_id, applied_seq, owner_sub, owner_uid, updated_at) \
                                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) \
                                     ON CONFLICT (wc_key) DO UPDATE SET \
                                         workspace_id = EXCLUDED.workspace_id, \
                                         project_id = EXCLUDED.project_id, \
                                         repo_key = EXCLUDED.repo_key, \
                                         wc_commit_id = EXCLUDED.wc_commit_id, \
                                         at_op_id = EXCLUDED.at_op_id, \
                                         applied_seq = GREATEST({prefix}wc_state.applied_seq, EXCLUDED.applied_seq), \
                                         owner_sub = EXCLUDED.owner_sub, \
                                         owner_uid = EXCLUDED.owner_uid, \
                                         updated_at = EXCLUDED.updated_at \
                                 ), ws_data AS ( \
                                     INSERT INTO {prefix}workspaces (repo_key, workspace_name, data) \
                                     VALUES ($4, $12, $13) \
                                     ON CONFLICT (repo_key, workspace_name) DO UPDATE SET data = EXCLUDED.data \
                                 ) \
                                 DELETE FROM {prefix}wc_changes WHERE wc_key = $1 AND seq <= $11",
                                prefix = self.prefix
                            ),
                            &[
                                &wc_key,
                                &workspace_id,
                                &state.project_id,
                                &repo_key,
                                &state.wc_commit_id,
                                &state.at_op_id,
                                &state.applied_seq,
                                &state.owner_sub,
                                &owner_uid,
                                &updated_at,
                                &max_seq,
                                &state.workspace_name,
                                &repo_workspace_data,
                            ],
                        )
                        .await?;
                } else {
                    client
                        .execute(
                            &format!(
                                "WITH ups AS ( \
                                     INSERT INTO {prefix}wc_state \
                                     (wc_key, workspace_id, project_id, repo_key, wc_commit_id, at_op_id, applied_seq, owner_sub, owner_uid, updated_at) \
                                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) \
                                     ON CONFLICT (wc_key) DO UPDATE SET \
                                         workspace_id = EXCLUDED.workspace_id, \
                                         project_id = EXCLUDED.project_id, \
                                         repo_key = EXCLUDED.repo_key, \
                                         wc_commit_id = EXCLUDED.wc_commit_id, \
                                         at_op_id = EXCLUDED.at_op_id, \
                                         applied_seq = EXCLUDED.applied_seq, \
                                         owner_sub = EXCLUDED.owner_sub, \
                                         owner_uid = EXCLUDED.owner_uid, \
                                         updated_at = EXCLUDED.updated_at \
                                 ) \
                                 INSERT INTO {prefix}workspaces (repo_key, workspace_name, data) \
                                 VALUES ($4, $11, $12) \
                                 ON CONFLICT (repo_key, workspace_name) DO UPDATE SET data = EXCLUDED.data",
                                prefix = self.prefix
                            ),
                            &[
                                &wc_key,
                                &workspace_id,
                                &state.project_id,
                                &repo_key,
                                &state.wc_commit_id,
                                &state.at_op_id,
                                &state.applied_seq,
                                &state.owner_sub,
                                &owner_uid,
                                &updated_at,
                                &state.workspace_name,
                                &repo_workspace_data,
                            ],
                        )
                        .await?;
                }
                client.batch_execute("COMMIT").await
            }
            .await;
            if let Err(e) = res {
                drop(deadpool_postgres::Object::take(client));
                return Err(pg_err(e));
            }
            drop(client);
            self.workspace_names
                .insert(workspace_id.to_string(), state.workspace_name.clone());
            if let Some(max_seq) = snapshotted_max_seq {
                self.synthetic_wc_sizes
                    .retain(|(k, _), (seq, _)| k != &wc_key || *seq > max_seq);
            }
            self.notifier_for(workspace_id).notify_waiters();
            return Ok(());
        }

        let owner_uid = state.owner_uid.as_deref();
        let expected_version = if self.use_serializable_tx {
            self.expected_wc_version(workspace_id)
        } else {
            None
        };
        for retry in 0..=MAX_SERIALIZABLE_RETRIES {
            let mut client = self.get_client().await?;
            let attempt: Result<(), (TxAttemptError, bool)> = async {
                let mut builder = client.build_transaction();
                if self.use_serializable_tx {
                    builder = builder.isolation_level(IsolationLevel::Serializable);
                }
                let tx = builder.start().await.map_err(|e| (TxAttemptError::Pg(e), true))?;

                let body: Result<(), TxAttemptError> = async {
                let seq_sql = if self.use_serializable_tx {
                    format!(
                        "SELECT applied_seq, wc_commit_id, at_op_id FROM {}wc_state WHERE wc_key = $1",
                        self.prefix
                    )
                } else {
                    format!(
                        "SELECT applied_seq, wc_commit_id, at_op_id FROM {}wc_state WHERE wc_key = $1 FOR UPDATE",
                        self.prefix
                    )
                };
                let existing_row = tx.query_opt(&seq_sql, &[&wc_key]).await?;
                if let Some((exp_wc, exp_op)) = expected_version.as_ref() {
                    let matched = existing_row.as_ref().is_some_and(|r| {
                        let cur_wc: Vec<u8> = r.get(1);
                        let cur_op: Vec<u8> = r.get(2);
                        cur_wc == *exp_wc && cur_op == *exp_op
                    });
                    if !matched {
                        return Err(TxAttemptError::Domain(StoreError::SerializationConflict(
                            format!(
                                "concurrent workspace update detected on {workspace_id:?}"
                            ),
                        )));
                    }
                }
                let existing_seq: Option<i64> = existing_row.map(|r| r.get(0));

                let effective_applied_seq = match (existing_seq, snapshotted_max_seq) {
                    (Some(cur), Some(_)) => cur.max(state.applied_seq),
                    _ => state.applied_seq,
                };

                tx.execute(
                    &format!(
                        "INSERT INTO {}wc_state \
                         (wc_key, workspace_id, project_id, repo_key, wc_commit_id, at_op_id, applied_seq, owner_sub, owner_uid, updated_at) \
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) \
                         ON CONFLICT (wc_key) DO UPDATE SET \
                             workspace_id = EXCLUDED.workspace_id, \
                             project_id = EXCLUDED.project_id, \
                             repo_key = EXCLUDED.repo_key, \
                             wc_commit_id = EXCLUDED.wc_commit_id, \
                             at_op_id = EXCLUDED.at_op_id, \
                             applied_seq = EXCLUDED.applied_seq, \
                             owner_sub = EXCLUDED.owner_sub, \
                             owner_uid = EXCLUDED.owner_uid, \
                             updated_at = EXCLUDED.updated_at",
                        self.prefix
                    ),
                    &[
                        &wc_key,
                        &workspace_id,
                        &state.project_id,
                        &repo_key,
                        &state.wc_commit_id,
                        &state.at_op_id,
                        &effective_applied_seq,
                        &state.owner_sub,
                        &owner_uid,
                        &updated_at,
                    ],
                )
                .await?;

                tx.execute(
                    &format!(
                        "INSERT INTO {}workspaces (repo_key, workspace_name, data) \
                         VALUES ($1, $2, $3) \
                         ON CONFLICT (repo_key, workspace_name) DO UPDATE SET data = EXCLUDED.data",
                        self.prefix
                    ),
                    &[&repo_key, &state.workspace_name, &repo_workspace_data],
                )
                .await?;

                if let Some(max_seq) = snapshotted_max_seq {
                    tx.execute(
                        &format!(
                            "DELETE FROM {}wc_changes WHERE wc_key = $1 AND seq <= $2",
                            self.prefix
                        ),
                        &[&wc_key, &max_seq],
                    )
                    .await?;
                }

                Ok(())
                }
                .await;

                match body {
                    Ok(()) => {
                        if let Err(e) = tx.commit().await {
                            let detach = should_detach_after_commit_err(&e);
                            return Err((TxAttemptError::Pg(e), detach));
                        }
                        Ok(())
                    }
                    Err(err) => {
                        let detach = !finish_tx_rollback(tx, PG_ROLLBACK_TIMEOUT).await;
                        Err((err, detach))
                    }
                }
            }
            .await;

            match attempt {
                Ok(()) => {
                    self.workspace_names
                        .insert(workspace_id.to_string(), state.workspace_name.clone());
                    if let Some(max_seq) = snapshotted_max_seq {
                        self.synthetic_wc_sizes
                            .retain(|(k, _), (seq, _)| k != &wc_key || *seq > max_seq);
                    }
                    self.notifier_for(workspace_id).notify_waiters();
                    return Ok(());
                }
                Err((TxAttemptError::Pg(e), detach)) if is_retryable_sql_error(&e) => {
                    if detach {
                        drop(deadpool_postgres::Object::take(client));
                    } else {
                        drop(client);
                    }
                    if retry < MAX_SERIALIZABLE_RETRIES {
                        self.record_retry();
                        tokio::time::sleep(retry_jitter_duration(retry)).await;
                        continue;
                    }
                    return Err(StoreError::SerializationConflict(e.to_string()));
                }
                Err((TxAttemptError::Pg(e), detach)) => {
                    if detach {
                        drop(deadpool_postgres::Object::take(client));
                    }
                    return Err(pg_err(e));
                }
                Err((TxAttemptError::Domain(e), detach)) => {
                    if detach {
                        drop(deadpool_postgres::Object::take(client));
                    }
                    return Err(e);
                }
            }
        }
        unreachable!()
    }

    async fn put_repo_workspace_data(
        &self,
        repo_id: &str,
        workspace_name: &str,
        data: &[u8],
    ) -> StoreResult<()> {
        let repo_key = compute_repo_key(repo_id);
        self.execute_with_retry(
            &format!(
                "INSERT INTO {}workspaces (repo_key, workspace_name, data) \
                 VALUES ($1, $2, $3) \
                 ON CONFLICT (repo_key, workspace_name) DO UPDATE SET data = EXCLUDED.data",
                self.prefix
            ),
            &[&repo_key, &workspace_name, &data],
        )
        .await?;
        Ok(())
    }

    async fn get_repo_workspace_data(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<Option<Vec<u8>>> {
        let repo_key = compute_repo_key(repo_id);
        let client = self.get_client().await?;
        let row = client
            .query_opt(
                &format!(
                    "SELECT data FROM {}workspaces WHERE repo_key = $1 AND workspace_name = $2",
                    self.prefix
                ),
                &[&repo_key, &workspace_name],
            )
            .await
            .map_err(pg_err)?;
        Ok(row.map(|r| r.get::<_, Vec<u8>>(0)))
    }
}

#[cfg(test)]
mod lock_permit_tests {
    use std::path::PathBuf;
    use std::time::Duration;

    use jjserver_proto::commit_store::backend::{Commit, Signature, Timestamp};

    use super::{
        build_pg_rustls_config, build_spanner_ancestors_hop_sql,
        build_spanner_tree_edge_insert_sql, build_spanner_tree_objects_hop_sql, create_pg_pool,
        create_pg_pool_with_options, dedup_and_sort_blobs, dedup_and_sort_commits,
        dedup_and_sort_trees, extract_and_normalize_dsn_sslmode, fold_op_head_delta,
        format_spanner_ddl_batch, is_retryable_sqlstate, is_spanner_pg_driver,
        load_root_cert_store_from_pem, parse_ddl_statements, pg_unnest_put_blobs_sql,
        pg_unnest_put_commit_extras_sql, pg_unnest_put_commit_objects_sql, pg_unnest_put_trees_sql,
        render_migration_sql, resolve_pg_ssl_mode, rollback_or_detach_with_timeout,
        run_migrations_from_config, validate_cas_op_heads_args, workspace_lock_permits,
        PgPoolOptions, PgSslMode, PostgresStore, MIGRATION_0001_INIT_SQL,
        MIGRATION_0002_GRAPH_EDGES_SQL, PG_BATCH_CHUNK_SIZE, PG_BLOB_SPILL_CONCURRENCY,
        PG_POOL_CREATE_TIMEOUT, PG_POOL_RECYCLE_TIMEOUT, PG_POOL_WAIT_TIMEOUT, PG_ROLLBACK_TIMEOUT,
        SPANNER_GRAPH_FRONTIER_CHUNK_SIZE, SPANNER_TREE_EDGE_CHUNK_SIZE,
    };
    use crate::cas_mirror::build_cas_mirror;
    use crate::config::{ServerConfig, StoreBackendKind};
    use crate::error_util::StoreError;
    use crate::hash_utils::{
        compute_content_sha256, compute_git_blob_hash_with_format, empty_tree_id_bytes,
        root_commit_id_bytes, serialize_and_hash_git_commit,
    };
    use crate::metrics::MetricsRegistry;
    use crate::traits::{CommitExtras, ObjectStore, ProjectFormat};

    #[test]
    fn reserves_pool_headroom_for_nested_queries() {
        assert_eq!(workspace_lock_permits(40), 20);
        assert_eq!(workspace_lock_permits(33), 16);
        assert_eq!(workspace_lock_permits(2), 1);
        assert_eq!(workspace_lock_permits(1), 1);
        assert_eq!(workspace_lock_permits(0), 1);
    }

    #[test]
    fn create_pg_pool_sets_bounded_timeouts() {
        let pool = create_pg_pool("postgres://user:pass@127.0.0.1:5432/db?sslmode=disable", 12)
            .expect("build pool");
        let timeouts = pool.timeouts();
        assert_eq!(timeouts.wait, Some(PG_POOL_WAIT_TIMEOUT));
        assert_eq!(timeouts.create, Some(PG_POOL_CREATE_TIMEOUT));
        assert_eq!(timeouts.recycle, Some(PG_POOL_RECYCLE_TIMEOUT));
        assert_eq!(PG_ROLLBACK_TIMEOUT, Duration::from_secs(5));
    }

    #[test]
    fn retryable_sqlstate_classifies_40001_and_40p01_only() {
        assert!(is_retryable_sqlstate("40001"));
        assert!(is_retryable_sqlstate("40P01"));
        for non_retryable in [
            "", "00000", "23505", "23503", "40000", "40p01", "42601", "57014",
        ] {
            assert!(
                !is_retryable_sqlstate(non_retryable),
                "unexpected retryable SQLSTATE {non_retryable:?}"
            );
        }
    }

    #[test]
    fn parse_ddl_statements_is_quote_safe_for_line_and_block_comments() {
        let sql = "\
            -- leading comment; with semicolon\n\
            CREATE/*inline;comment*/TABLE t1 (\n\
                a TEXT, -- trailing comment; ignored\n\
                b TEXT /* nested /* block; */ comment */\n\
            );\n\
            INSERT INTO t1 VALUES ('keep -- not comment; /* still text */', 'it''s;ok');\n\
            CREATE TABLE \"semi;col--name\" (x INT);\n\
            /* trailing unterminated comment; ignored";
        let stmts = parse_ddl_statements(sql);
        assert_eq!(stmts.len(), 3);
        assert_eq!(stmts[0], "CREATE TABLE t1 (\na TEXT, \nb TEXT  \n)");
        assert_eq!(
            stmts[1],
            "INSERT INTO t1 VALUES ('keep -- not comment; /* still text */', 'it''s;ok')"
        );
        assert_eq!(stmts[2], "CREATE TABLE \"semi;col--name\" (x INT)");

        // Verify the embedded production schema parses to 10 tables + idx_cc_repos_project.
        let init_stmts = parse_ddl_statements(MIGRATION_0001_INIT_SQL);
        assert_eq!(init_stmts.len(), 11);
        let last_norm = init_stmts
            .last()
            .expect("index statement")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .replace(" (", "(");
        assert_eq!(
            last_norm,
            "CREATE INDEX IF NOT EXISTS idx_cc_repos_project ON cc_repos(project_id)"
        );
    }

    #[test]
    fn format_spanner_ddl_batch_formats_single_batch() {
        assert_eq!(format_spanner_ddl_batch(&[]), "");
        assert_eq!(format_spanner_ddl_batch(&["   ".to_string()]), "");
        let batch = format_spanner_ddl_batch(&[
            "CREATE TABLE IF NOT EXISTS cc_a (id TEXT PRIMARY KEY)".to_string(),
            "CREATE INDEX IF NOT EXISTS idx_cc_a ON cc_a (id);".to_string(),
        ]);
        assert_eq!(
            batch,
            "START BATCH DDL;\n\
             CREATE TABLE IF NOT EXISTS cc_a (id TEXT PRIMARY KEY);\n\
             CREATE INDEX IF NOT EXISTS idx_cc_a ON cc_a (id);\n\
             RUN BATCH;"
        );
    }

    #[test]
    fn render_migration_sql_rewrites_tables_and_project_index_prefix() {
        let normalize = |sql: &str| {
            sql.split_whitespace()
                .collect::<Vec<_>>()
                .join(" ")
                .replace(" (", "(")
        };
        let default_sql = normalize(&render_migration_sql("cc_").expect("default prefix"));
        assert!(default_sql
            .contains("CREATE INDEX IF NOT EXISTS idx_cc_repos_project ON cc_repos(project_id);"));
        assert!(default_sql.contains("CREATE TABLE IF NOT EXISTS cc_commit_parents("));
        assert!(default_sql.contains("CREATE TABLE IF NOT EXISTS cc_tree_edges("));
        assert_eq!(
            parse_ddl_statements(MIGRATION_0002_GRAPH_EDGES_SQL).len(),
            5
        );

        let custom_sql = render_migration_sql("sp_").expect("custom prefix");
        let custom_norm = normalize(&custom_sql);
        assert!(custom_norm.contains("CREATE TABLE IF NOT EXISTS sp_repos("));
        assert!(custom_norm.contains("CREATE TABLE IF NOT EXISTS sp_commit_parents("));
        assert!(custom_norm.contains("CREATE TABLE IF NOT EXISTS sp_tree_edges("));
        assert!(custom_norm
            .contains("CREATE INDEX IF NOT EXISTS idx_sp_repos_project ON sp_repos(project_id);"));
        assert!(custom_norm.contains(
            "CREATE INDEX IF NOT EXISTS idx_sp_commit_parents_child ON sp_commit_parents(project_id, child_commit_id);"
        ));
        assert!(custom_norm.contains(
            "CREATE INDEX IF NOT EXISTS idx_sp_commit_parents_parent ON sp_commit_parents(project_id, parent_commit_id);"
        ));
        assert!(custom_norm.contains(
            "CREATE INDEX IF NOT EXISTS idx_sp_tree_edges_tree ON sp_tree_edges(project_id, tree_id);"
        ));
        assert!(!custom_sql.contains("idx_cc_repos_project"));
        assert!(!custom_sql.contains("cc_repos"));
        assert!(!custom_sql.contains("cc_commit_parents"));
        assert!(!custom_sql.contains("cc_tree_edges"));
        assert!(!custom_sql.contains(" ON cc_repos"));

        for bad in ["", "1bad_", "cc_;DROP", "cc-dash_"] {
            assert!(
                render_migration_sql(bad).is_err(),
                "expected invalid prefix {bad:?}"
            );
        }
    }

    #[test]
    fn tls_config_and_dsn_normalization() {
        assert_eq!(PgSslMode::parse("disable").unwrap(), PgSslMode::Disable);
        assert_eq!(PgSslMode::parse("PREFER").unwrap(), PgSslMode::Prefer);
        assert_eq!(PgSslMode::parse(" require ").unwrap(), PgSslMode::Require);
        assert_eq!(PgSslMode::parse("verify-ca").unwrap(), PgSslMode::VerifyCa);
        assert_eq!(
            PgSslMode::parse("verify-full").unwrap(),
            PgSslMode::VerifyFull
        );
        assert!(PgSslMode::parse("allow").is_err());

        let (norm, mode) = extract_and_normalize_dsn_sslmode(
            "postgres://u:p@db.internal:5432/jjserver?sslmode=verify-full&application_name=jj",
        )
        .unwrap();
        assert_eq!(mode, Some(PgSslMode::VerifyFull));
        assert!(norm.contains("sslmode=require"), "got {norm}");
        assert!(norm.contains("application_name=jj"), "got {norm}");

        let (kv_norm, kv_mode) = extract_and_normalize_dsn_sslmode(
            "host=127.0.0.1 password='has sslmode=verify-full inside' sslmode=verify-ca dbname=jj",
        )
        .unwrap();
        assert_eq!(kv_mode, Some(PgSslMode::VerifyCa));
        assert!(kv_norm.contains("password='has sslmode=verify-full inside'"));
        assert!(kv_norm.ends_with("sslmode=require dbname=jj"));

        // Multi-host URL fallback rewrites verify-ca without failing url::Url::parse.
        let (mh_norm, mh_mode) = extract_and_normalize_dsn_sslmode(
            "postgres://u:p@h1:5432,h2:5432/jjserver?sslmode=verify-ca",
        )
        .unwrap();
        assert_eq!(mh_mode, Some(PgSslMode::VerifyCa));
        assert_eq!(
            mh_norm,
            "postgres://u:p@h1:5432,h2:5432/jjserver?sslmode=require"
        );

        assert_eq!(resolve_pg_ssl_mode(None, None).unwrap(), PgSslMode::Disable);
        assert_eq!(
            resolve_pg_ssl_mode(None, Some(PgSslMode::Require)).unwrap(),
            PgSslMode::Require
        );
        assert_eq!(
            resolve_pg_ssl_mode(Some("disable"), Some(PgSslMode::VerifyFull)).unwrap(),
            PgSslMode::Disable
        );

        // Pool creation succeeds for disable (NoTls), prefer, and require without opening sockets.
        for mode in [PgSslMode::Disable, PgSslMode::Prefer, PgSslMode::Require] {
            let opts = PgPoolOptions {
                max_conns: 4,
                db_driver: "postgres".to_string(),
                ssl_mode: mode,
                ssl_root_cert: None,
                disable_prepared_cache: false,
            };
            let pool = create_pg_pool_with_options("postgres://u:p@127.0.0.1:5432/jjserver", &opts)
                .expect("build pool");
            assert_eq!(pool.timeouts().wait, Some(PG_POOL_WAIT_TIMEOUT));
        }

        // Empty/missing/invalid PEM CA certs are rejected cleanly.
        assert!(build_pg_rustls_config(PgSslMode::Disable, None).is_err());
        assert!(load_root_cert_store_from_pem(b"", "empty.pem").is_err());
        assert!(load_root_cert_store_from_pem(b"not a pem", "bad.pem").is_err());
        let missing = PathBuf::from("/nonexistent/jjserver-ca-does-not-exist.pem");
        assert!(build_pg_rustls_config(PgSslMode::VerifyFull, Some(&missing)).is_err());

        // Statement cache guard is always on for spanner-pg or explicit PG_DISABLE_PREPARED_CACHE.
        assert!(is_spanner_pg_driver("spanner-pg"));
        assert!(is_spanner_pg_driver("SPANNER-PG"));
        assert!(!is_spanner_pg_driver("postgres"));
        let mut cfg = ServerConfig::default();
        assert!(!cfg.effective_pg_disable_prepared_cache());
        cfg.pg_disable_prepared_cache = true;
        assert!(cfg.effective_pg_disable_prepared_cache());
        cfg.pg_disable_prepared_cache = false;
        cfg.db_driver = "spanner-pg".to_string();
        assert!(cfg.effective_pg_disable_prepared_cache());
    }

    #[test]
    fn dedup_and_sort_blobs_orders_and_keeps_first_occurrence() {
        let a = b"aaa";
        let b = b"bbb";
        let c = b"ccc";
        let inputs: Vec<(&[u8], &[u8], [u8; 32])> = vec![
            (c.as_slice(), b"c-first".as_slice(), [3u8; 32]),
            (a.as_slice(), b"a-first".as_slice(), [1u8; 32]),
            (c.as_slice(), b"c-dup".as_slice(), [9u8; 32]),
            (b.as_slice(), b"b-first".as_slice(), [2u8; 32]),
            (a.as_slice(), b"a-dup".as_slice(), [8u8; 32]),
        ];
        let out = dedup_and_sort_blobs(&inputs);
        assert_eq!(out.len(), 3);
        assert_eq!(out[0], (a.as_slice(), b"a-first".as_slice(), [1u8; 32]));
        assert_eq!(out[1], (b.as_slice(), b"b-first".as_slice(), [2u8; 32]));
        assert_eq!(out[2], (c.as_slice(), b"c-first".as_slice(), [3u8; 32]));
    }

    #[test]
    fn fold_op_head_delta_validates_dedups_sorts_and_excludes_new_id() {
        let h1 = vec![0x11u8; 16];
        let h2 = vec![0x22u8; 16];
        let h3 = vec![0x33u8; 16];
        let out = fold_op_head_delta(
            &[h3.clone(), h1.clone(), h2.clone(), h3.clone(), h1.clone()],
            &h2,
        )
        .expect("fold valid delta");
        assert_eq!(out, vec![h1.clone(), h3.clone()]);

        assert!(matches!(
            fold_op_head_delta(&[], &[]),
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(matches!(
            fold_op_head_delta(&[h1, Vec::new()], &h2),
            Err(StoreError::InvalidArgument(_))
        ));
        assert_eq!(fold_op_head_delta(&[], &h2).unwrap(), Vec::<Vec<u8>>::new());
    }

    #[test]
    fn validate_cas_op_heads_args_rejects_empty_and_preserves_order() {
        let h1 = vec![0x11u8; 16];
        let h2 = vec![0x22u8; 16];
        let h3 = vec![0x33u8; 16];
        let merged = vec![0x99u8; 16];

        assert!(matches!(
            validate_cas_op_heads_args("", std::slice::from_ref(&h1), &merged),
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(matches!(
            validate_cas_op_heads_args("repo", &[], &merged),
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(matches!(
            validate_cas_op_heads_args("repo", std::slice::from_ref(&h1), &[]),
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(matches!(
            validate_cas_op_heads_args("repo", &[h1.clone(), Vec::new()], &merged),
            Err(StoreError::InvalidArgument(_))
        ));

        let deletes =
            validate_cas_op_heads_args("repo", &[h3.clone(), h1.clone(), h2.clone()], &merged)
                .unwrap();
        assert_eq!(deletes, vec![h3, h1.clone(), h2.clone()]);

        let prune_deletes =
            validate_cas_op_heads_args("repo", &[h1.clone(), h2.clone()], &h2).unwrap();
        assert_eq!(prune_deletes, vec![h1]);
    }

    /// Live real-DB verification for CL 1 against CNPG PostgreSQL 17 or Spanner PGAdapter.
    /// Set `TEST_PG_DSN` (and optional `TEST_PG_DRIVER`, `TEST_PG_SSL_MODE`,
    /// `TEST_PG_SSL_ROOT_CERT`) to execute against a real database instance; skips cleanly when
    /// unset.
    #[tokio::test]
    async fn live_pg_cl1_hardening_suite() {
        let Ok(dsn) = std::env::var("TEST_PG_DSN") else {
            return;
        };
        if dsn.trim().is_empty() {
            return;
        }
        let driver = std::env::var("TEST_PG_DRIVER").unwrap_or_else(|_| "postgres".to_string());
        let pg_ssl_mode = std::env::var("TEST_PG_SSL_MODE")
            .ok()
            .filter(|s| !s.trim().is_empty());
        let pg_ssl_root_cert = std::env::var("TEST_PG_SSL_ROOT_CERT")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from);
        let suffix = &uuid::Uuid::new_v4().simple().to_string()[..8];
        let prefix = format!("cl1_{suffix}_");

        let cfg = ServerConfig {
            store_backend: StoreBackendKind::Postgres,
            database_url: Some(dsn),
            db_driver: driver.clone(),
            db_table_prefix: prefix.clone(),
            db_max_conns: 8,
            pg_ssl_mode,
            pg_ssl_root_cert,
            pg_disable_prepared_cache: true,
            minio_access_key: std::env::var("TEST_MINIO_ACCESS_KEY")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "test-access-key".to_string()),
            minio_secret_key: std::env::var("TEST_MINIO_SECRET_KEY")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "test-secret-key".to_string()),
            ..ServerConfig::default()
        };

        run_migrations_from_config(&cfg)
            .await
            .expect("run_migrations_from_config");

        let metrics = MetricsRegistry::new();
        let cas = build_cas_mirror(&cfg, metrics.clone()).expect("build_cas_mirror");
        let store = PostgresStore::from_config(&cfg, cas.clone(), metrics.clone())
            .expect("PostgresStore::from_config");
        assert!(store.prepared_cache_disabled());

        // 1. Verify idx_<prefix>repos_project exists and Spanner post_create hook ran.
        let cli = store.pool().get().await.expect("checkout client");
        let expected_idx = format!("idx_{prefix}repos_project");
        if is_spanner_pg_driver(&driver) {
            let msgs = cli
                .simple_query("SHOW VARIABLE SPANNER.RETRY_ABORTS_INTERNALLY")
                .await
                .expect("show spanner variable");
            let val = msgs
                .into_iter()
                .find_map(|m| match m {
                    super::SimpleQueryMessage::Row(r) => r.get(0).map(str::to_string),
                    _ => None,
                })
                .expect("spanner variable row");
            let lowered = val.to_ascii_lowercase();
            assert!(
                matches!(lowered.as_str(), "false" | "f" | "off"),
                "expected SPANNER.RETRY_ABORTS_INTERNALLY to be false/f/off, got {val:?}"
            );
            let idx_row = cli
                .query_one(
                    "SELECT COUNT(*) FROM information_schema.indexes WHERE index_name = $1",
                    &[&expected_idx],
                )
                .await
                .expect("query spanner indexes");
            assert_eq!(idx_row.get::<_, i64>(0), 1);
        } else {
            let idx_row = cli
                .query_one(
                    "SELECT COUNT(*) FROM pg_indexes WHERE indexname = $1",
                    &[&expected_idx],
                )
                .await
                .expect("query pg_indexes");
            assert_eq!(idx_row.get::<_, i64>(0), 1);
        }
        drop(cli);

        // 2. Verify rollback timeout detaches dirty connection via Object::take instead of
        // returning it to the pool.
        let size_before = store.pool().status().size;
        let dirty_client = store.pool().get().await.expect("checkout dirty client");
        dirty_client.batch_execute("BEGIN").await.expect("BEGIN");
        let returned_cleanly = rollback_or_detach_with_timeout(dirty_client, Duration::ZERO).await;
        assert!(
            !returned_cleanly,
            "zero-duration rollback timeout must detach client"
        );
        assert!(
            store.pool().status().size < size_before.max(1),
            "detached connection must not remain in pool"
        );
        let fresh = store
            .pool()
            .get()
            .await
            .expect("fresh checkout after detach");
        fresh
            .batch_execute("SELECT 1")
            .await
            .expect("fresh connection healthy");
        drop(fresh);

        // 3. Verify put_blobs_batch dedup + sort with inline blobs against real DB.
        let proj = format!("proj-{suffix}");
        store
            .register_project(&proj, ProjectFormat::Sha1)
            .await
            .expect("register_project");
        let b1 = b"cl1-alpha\n".to_vec();
        let b2 = b"cl1-beta\n".to_vec();
        let b3 = b"cl1-gamma\n".to_vec();
        let blobs: Vec<(Vec<u8>, Vec<u8>, [u8; 32])> = [b1, b2, b3]
            .into_iter()
            .map(|d| {
                let oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, &d);
                let sha = compute_content_sha256(&d);
                (oid, d, sha)
            })
            .collect();
        let batch = vec![
            (blobs[2].0.as_slice(), blobs[2].1.as_slice(), blobs[2].2),
            (blobs[0].0.as_slice(), blobs[0].1.as_slice(), blobs[0].2),
            (blobs[2].0.as_slice(), blobs[2].1.as_slice(), blobs[2].2),
            (blobs[1].0.as_slice(), blobs[1].1.as_slice(), blobs[1].2),
        ];
        store
            .put_blobs_batch(&proj, &batch)
            .await
            .expect("put_blobs_batch");

        let cold = PostgresStore::from_config(&cfg, cas.clone(), MetricsRegistry::new())
            .expect("cold PostgresStore");
        for (oid, expected, _) in &blobs {
            let got = cold
                .get_blob(&proj, oid)
                .await
                .expect("get_blob")
                .expect("present");
            assert_eq!(got.as_ref(), expected.as_slice());
        }

        // 4. Verify put_commit idempotent retry vs (change_id, data) mismatch -> AlreadyExists.
        let mut proto = Commit {
            commit_id: Vec::new(),
            change_id: vec![0x33u8; 16],
            parent_commit_ids: vec![root_commit_id_bytes(ProjectFormat::Sha1)],
            root_tree_id: vec![empty_tree_id_bytes(ProjectFormat::Sha1)],
            description: "cl1 live commit\n".to_string(),
            author: Some(Signature {
                name: "CL1".to_string(),
                email: "cl1@example.com".to_string(),
                timestamp: Some(Timestamp {
                    millis_since_epoch: 1_700_000_000_000,
                    tz_offset: 0,
                }),
            }),
            committer: Some(Signature {
                name: "CL1".to_string(),
                email: "cl1@example.com".to_string(),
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
        let extras = CommitExtras {
            project_id: proj.clone(),
            commit_id: cid.clone(),
            change_id: vec![0x33u8; 16],
            commit_proto: proto,
            author_repo_id: format!("repo-{suffix}"),
            actor_sub: None,
            actor_uid: None,
            created_at_unix_ms: 1_700_000_000_000,
        };
        store
            .put_commit(&proj, &cid, &git_bytes, &extras)
            .await
            .expect("initial put_commit");
        store
            .put_commit(&proj, &cid, &git_bytes, &extras)
            .await
            .expect("warm retry");
        cold.put_commit(&proj, &cid, &git_bytes, &extras)
            .await
            .expect("cold retry");

        let mut bad_change = extras.clone();
        bad_change.change_id = vec![0x44u8; 16];
        assert!(matches!(
            store.put_commit(&proj, &cid, &git_bytes, &bad_change).await,
            Err(StoreError::AlreadyExists(_))
        ));
        let cold2 = PostgresStore::from_config(&cfg, cas.clone(), MetricsRegistry::new()).unwrap();
        assert!(matches!(
            cold2.put_commit(&proj, &cid, &git_bytes, &bad_change).await,
            Err(StoreError::AlreadyExists(_))
        ));

        let mut bad_data = extras.clone();
        bad_data.commit_proto.description = "cl1 collision\n".to_string();
        assert!(matches!(
            cold2.put_commit(&proj, &cid, &git_bytes, &bad_data).await,
            Err(StoreError::AlreadyExists(_))
        ));

        // Clean up temporary prefixed tables.
        let cleanup_cli = store.pool().get().await.expect("cleanup client");
        let tables = [
            "wc_changes",
            "wc_state",
            "workspaces",
            "op_heads",
            "views",
            "operations",
            "commit_extras",
            "objects",
            "repos",
            "projects",
        ];
        if is_spanner_pg_driver(&driver) {
            let mut stmts = vec![format!("DROP INDEX IF EXISTS idx_{prefix}repos_project")];
            for t in tables {
                stmts.push(format!("DROP TABLE IF EXISTS {prefix}{t}"));
            }
            let _ = cleanup_cli
                .batch_execute(&format_spanner_ddl_batch(&stmts))
                .await;
        } else {
            for t in tables {
                let _ = cleanup_cli
                    .batch_execute(&format!("DROP TABLE IF EXISTS {prefix}{t} CASCADE;"))
                    .await;
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn put_live_commit_and_op(
        stores: &crate::traits::Stores,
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
        use jjserver_proto::commit_store::backend::{
            self as pb_backend, tree_value, TreeEntry, TreeValue,
        };
        use jjserver_proto::commit_store::op_store::{
            Operation, OperationMetadata, RefTarget, RefTargetTerm, View,
        };
        use std::collections::HashMap;

        let content = format!("pg-real-blob-{tag}\n").into_bytes();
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
            description: format!("pg commit {tag}\n"),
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
                description: format!("pg op {tag}"),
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

    /// Live real-DB CL 2 verification against CNPG PostgreSQL 17 or Spanner PGAdapter:
    /// `ping()`, pure read-only `get_op_heads`, lock-free `update_op_heads`, exact-order
    /// `compare_and_swap_op_heads` (including concurrent CAS race), 1-head fast path,
    /// ancestor-only pruning, 257-head cap (`FAILED_PRECONDITION`), kill switch
    /// (`PERMISSION_DENIED`), and 64-concurrent-writer + 4-concurrent-reconciler stress test.
    /// Set `TEST_PG_DSN` (and optional `TEST_PG_DRIVER`, `TEST_PG_SSL_MODE`,
    /// `TEST_PG_SSL_ROOT_CERT`) to run; skips cleanly when unset.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn live_pg_cl2_lock_free_op_heads_cas_and_64_writer_stress() {
        use dashmap::DashMap;
        use jj_lib::backend::CommitId;
        use jj_lib::ref_name::RefName;
        use std::collections::HashSet;
        use std::sync::Arc;
        use tokio::sync::Barrier;

        use crate::auth::acl::ProjectAccessPolicy;
        use crate::auth::build_authenticator_with_commit_tokens;
        use crate::auth::commit_token::CommitTokenAuthority;
        use crate::hash_utils::ROOT_OPERATION_ID_BYTES;
        use crate::jj_engine::{
            build_server_user_settings, load_and_reconcile_repo_at_head, reconcile_op_heads,
            CommitWriteAttribution, RepoCache, MAX_RECONCILE_OP_HEADS,
        };
        use crate::traits::{CallerIdentity, OpHeadsStore, Stores};
        use crate::workspaces::handle_reconcile_op_heads;
        use crate::AppState;

        let Ok(dsn) = std::env::var("TEST_PG_DSN") else {
            return;
        };
        if dsn.trim().is_empty() {
            return;
        }
        let driver = std::env::var("TEST_PG_DRIVER").unwrap_or_else(|_| "postgres".to_string());
        let pg_ssl_mode = std::env::var("TEST_PG_SSL_MODE")
            .ok()
            .filter(|s| !s.trim().is_empty());
        let pg_ssl_root_cert = std::env::var("TEST_PG_SSL_ROOT_CERT")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from);
        let suffix = &uuid::Uuid::new_v4().simple().to_string()[..8];
        let prefix = format!("cl2_{suffix}_");

        let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let candidate = std::env::temp_dir();
        let tmp_base = if candidate.is_absolute() && !candidate.starts_with(&manifest_dir) {
            candidate
        } else {
            PathBuf::from("/tmp")
        };
        std::fs::create_dir_all(&tmp_base).expect("create tmp base");
        let tmp = tempfile::Builder::new()
            .prefix("jj-pg-cl2-")
            .tempdir_in(tmp_base)
            .expect("create tempdir");

        let cfg = ServerConfig {
            store_backend: StoreBackendKind::Postgres,
            database_url: Some(dsn),
            db_driver: driver.clone(),
            db_table_prefix: prefix.clone(),
            db_max_conns: 40,
            pg_ssl_mode,
            pg_ssl_root_cert,
            index_cache_dir: Some(tmp.path().join("idx-state")),
            minio_access_key: std::env::var("TEST_MINIO_ACCESS_KEY")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "test-access-key".to_string()),
            minio_secret_key: std::env::var("TEST_MINIO_SECRET_KEY")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "test-secret-key".to_string()),
            ..ServerConfig::default()
        };

        run_migrations_from_config(&cfg)
            .await
            .expect("run_migrations_from_config");

        let metrics = MetricsRegistry::new();
        let cas = build_cas_mirror(&cfg, metrics.clone()).expect("build_cas_mirror");
        let store = PostgresStore::from_config(&cfg, cas.clone(), metrics.clone())
            .expect("PostgresStore::from_config");
        let stores = Stores {
            objects: store.clone(),
            ops: store.clone(),
            op_heads: store.clone(),
            workspaces: store.clone(),
        };

        // 1. Health ping + registration.
        store.ping().await.expect("postgres ping");
        let proj = format!("proj-cl2-{suffix}");
        let cas_repo = format!("repo-cas-{suffix}");
        store
            .register_project(&proj, ProjectFormat::Sha1)
            .await
            .expect("register_project");
        store
            .register_repo(&proj, &cas_repo)
            .await
            .expect("register_repo");

        // 2. Pure read-only GetOpHeads + CAS exact-order + dual concurrent CAS race.
        let h1 = vec![0x11u8; 16];
        let h2 = vec![0x22u8; 16];
        let m_a = vec![0xA0u8; 16];
        let m_b = vec![0xB0u8; 16];
        assert_eq!(
            store.get_op_heads(&cas_repo).await.unwrap(),
            vec![ROOT_OPERATION_ID_BYTES.to_vec()]
        );
        assert!(matches!(
            store.compare_and_swap_op_heads(&cas_repo, &[], &m_a).await,
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(matches!(
            store
                .compare_and_swap_op_heads(&cas_repo, std::slice::from_ref(&h1), &m_a)
                .await,
            Err(StoreError::SerializationConflict(_))
        ));

        let cur = store
            .update_op_heads(&cas_repo, &[h1.clone(), h1.clone()], &h1)
            .await
            .unwrap();
        assert_eq!(cur, vec![h1.clone()]);
        let cur = store.update_op_heads(&cas_repo, &[], &h2).await.unwrap();
        assert_eq!(cur, vec![h1.clone(), h2.clone()]);
        // Repeated GetOpHeads never collapses live heads.
        assert_eq!(
            store.get_op_heads(&cas_repo).await.unwrap(),
            vec![h1.clone(), h2.clone()]
        );
        assert!(matches!(
            store
                .compare_and_swap_op_heads(&cas_repo, &[h2.clone(), h1.clone()], &m_a)
                .await,
            Err(StoreError::SerializationConflict(_))
        ));

        let cas_barrier = Arc::new(Barrier::new(2));
        let expected_pair = vec![h1.clone(), h2.clone()];
        let s1 = store.clone();
        let s2 = store.clone();
        let r1 = cas_repo.clone();
        let r2 = cas_repo.clone();
        let e1 = expected_pair.clone();
        let e2 = expected_pair;
        let b1 = cas_barrier.clone();
        let b2 = cas_barrier;
        let ma = m_a.clone();
        let mb = m_b.clone();
        let t1 = tokio::spawn(async move {
            b1.wait().await;
            s1.compare_and_swap_op_heads(&r1, &e1, &ma).await
        });
        let t2 = tokio::spawn(async move {
            b2.wait().await;
            s2.compare_and_swap_op_heads(&r2, &e2, &mb).await
        });
        let (res1, res2) = (t1.await.unwrap(), t2.await.unwrap());
        let ok_count = usize::from(res1.is_ok()) + usize::from(res2.is_ok());
        let conflict_count = usize::from(matches!(res1, Err(StoreError::SerializationConflict(_))))
            + usize::from(matches!(res2, Err(StoreError::SerializationConflict(_))));
        assert_eq!(
            ok_count, 1,
            "expected exactly 1 CAS winner: res1={res1:?}, res2={res2:?}"
        );
        assert_eq!(conflict_count, 1, "expected exactly 1 CAS conflict");
        let after_race = store.get_op_heads(&cas_repo).await.unwrap();
        assert_eq!(after_race.len(), 1);
        assert!(after_race[0] == m_a || after_race[0] == m_b);

        // 3. Kill switch (PERMISSION_DENIED), 1-head fast path, ancestor prune, 257-head cap.
        let rec_repo = format!("repo-rec-{suffix}");
        store.register_repo(&proj, &rec_repo).await.unwrap();
        let root_cid = root_commit_id_bytes(ProjectFormat::Sha1);
        let (c1, op1) = put_live_commit_and_op(
            &stores,
            &proj,
            &rec_repo,
            &root_cid,
            &[ROOT_OPERATION_ID_BYTES.to_vec()],
            "rbase",
            1_700_000_000_000,
            1,
            Some("main"),
        )
        .await;
        store.update_op_heads(&rec_repo, &[], &op1).await.unwrap();

        let mut blocked_cfg = cfg.clone();
        blocked_cfg.reconcile_op_heads_blocked_repos = vec![rec_repo.clone()];
        let access_policy = Arc::new(ProjectAccessPolicy::from_config(&blocked_cfg).unwrap());
        let commit_tokens = Arc::new(CommitTokenAuthority::from_config(&blocked_cfg).unwrap());
        let auth =
            build_authenticator_with_commit_tokens(&blocked_cfg, commit_tokens.clone()).unwrap();
        let blocked_state = AppState {
            config: Arc::new(blocked_cfg),
            stores: stores.clone(),
            auth,
            access_policy,
            commit_tokens,
            cas_mirror: cas.clone(),
            metrics: metrics.clone(),
            repo_cache: Arc::new(RepoCache::default()),
            project_formats: Arc::new(DashMap::new()),
            ws_applied_seqs: Arc::new(DashMap::new()),
            wc_meta_cache: Arc::new(DashMap::new()),
            actor_projects: Arc::new(DashMap::new()),
            commit_reachability_cache: Arc::new(DashMap::new()),
        };
        let caller = CallerIdentity::ServiceAccount {
            sub: "system:serviceaccount:jj-server-system:seed".to_string(),
            namespace: "jj-server-system".to_string(),
            name: "seed".to_string(),
        };
        let blocked_err = handle_reconcile_op_heads(&blocked_state, &caller, &proj, &rec_repo)
            .await
            .expect_err("kill switch must block repo");
        assert_eq!(blocked_err.code(), tonic::Code::PermissionDenied);

        let settings = build_server_user_settings("Reconciler", "rec@jjserver.local").unwrap();
        let rec_idx = tmp.path().join("idx-rec");
        let rec_attr = CommitWriteAttribution {
            author_repo_id: rec_repo.clone(),
            actor_sub: Some("reconciler".to_string()),
            actor_uid: None,
        };
        let fast = reconcile_op_heads(
            &stores,
            &proj,
            &rec_repo,
            ProjectFormat::Sha1,
            rec_attr.clone(),
            &settings,
            &rec_idx,
            None,
        )
        .await
        .expect("1-head fast path");
        assert_eq!(fast.op_head_id, op1);
        assert!(!fast.reconciled);
        assert_eq!(fast.merged_head_count, 1);

        let (_, op2) = put_live_commit_and_op(
            &stores,
            &proj,
            &rec_repo,
            &c1,
            std::slice::from_ref(&op1),
            "rchild",
            1_700_000_001_000,
            2,
            Some("main"),
        )
        .await;
        store.update_op_heads(&rec_repo, &[], &op2).await.unwrap();
        let pruned = reconcile_op_heads(
            &stores,
            &proj,
            &rec_repo,
            ProjectFormat::Sha1,
            rec_attr.clone(),
            &settings,
            &rec_idx,
            None,
        )
        .await
        .expect("ancestor prune");
        assert_eq!(pruned.op_head_id, op2);
        assert!(pruned.reconciled);
        assert_eq!(pruned.merged_head_count, 2);

        let cap_repo = format!("repo-cap-{suffix}");
        store.register_repo(&proj, &cap_repo).await.unwrap();
        for i in 0..=(MAX_RECONCILE_OP_HEADS as u16) {
            let mut op_id = vec![0u8; 16];
            op_id[0..2].copy_from_slice(&(i + 1).to_be_bytes());
            store.update_op_heads(&cap_repo, &[], &op_id).await.unwrap();
        }
        let cap_err = reconcile_op_heads(
            &stores,
            &proj,
            &cap_repo,
            ProjectFormat::Sha1,
            rec_attr,
            &settings,
            &rec_idx,
            None,
        )
        .await
        .expect_err("257 heads must fail with FailedPrecondition");
        assert!(matches!(cap_err, StoreError::FailedPrecondition(_)));

        // 4. 64 concurrent lock-free writers + 4 concurrent CAS reconcilers stress test.
        const NUM_WRITERS: usize = 64;
        const NUM_RECONCILERS: usize = 4;

        let stress_repo = format!("repo-stress-{suffix}");
        store.register_repo(&proj, &stress_repo).await.unwrap();
        let (base_cid, base_op) = put_live_commit_and_op(
            &stores,
            &proj,
            &stress_repo,
            &root_cid,
            &[ROOT_OPERATION_ID_BYTES.to_vec()],
            "sbase",
            1_700_000_000_000,
            10,
            None,
        )
        .await;
        store
            .update_op_heads(&stress_repo, &[], &base_op)
            .await
            .unwrap();

        let stress_barrier = Arc::new(Barrier::new(NUM_WRITERS + NUM_RECONCILERS));
        let mut writer_handles = Vec::with_capacity(NUM_WRITERS);
        for i in 0..NUM_WRITERS {
            let st = stores.clone();
            let bar = stress_barrier.clone();
            let pid = proj.clone();
            let rid = stress_repo.clone();
            let bc = base_cid.clone();
            let bo = base_op.clone();
            writer_handles.push(tokio::spawn(async move {
                let tag = format!("w-{i}");
                let (cid, op_id) = put_live_commit_and_op(
                    &st,
                    &pid,
                    &rid,
                    &bc,
                    std::slice::from_ref(&bo),
                    &tag,
                    1_700_000_001_000 + (i as i64) * 1000,
                    (i as u16) + 20,
                    Some(&tag),
                )
                .await;
                bar.wait().await;
                st.op_heads
                    .update_op_heads(&rid, &[bo], &op_id)
                    .await
                    .expect("concurrent lock-free update_op_heads must succeed");
                (i, cid)
            }));
        }

        let rt_handle = tokio::runtime::Handle::current();
        let mut rec_handles = Vec::with_capacity(NUM_RECONCILERS);
        for r in 0..NUM_RECONCILERS {
            let st = stores.clone();
            let bar = stress_barrier.clone();
            let pid = proj.clone();
            let rid = stress_repo.clone();
            let rt = rt_handle.clone();
            let idx_dir = tmp.path().join(format!("idx-stress-{r}"));
            rec_handles.push(tokio::task::spawn_blocking(move || {
                rt.block_on(async move {
                    let s = build_server_user_settings("Reconciler", "rec@jjserver.local").unwrap();
                    let attr = CommitWriteAttribution {
                        author_repo_id: rid.clone(),
                        actor_sub: Some(format!("reconciler-{r}")),
                        actor_uid: None,
                    };
                    bar.wait().await;
                    for round in 0..2u64 {
                        tokio::time::sleep(Duration::from_millis((r as u64) * 5 + round * 10))
                            .await;
                        match reconcile_op_heads(
                            &st,
                            &pid,
                            &rid,
                            ProjectFormat::Sha1,
                            attr.clone(),
                            &s,
                            &idx_dir,
                            None,
                        )
                        .await
                        {
                            Ok(_) | Err(StoreError::SerializationConflict(_)) => {}
                            Err(other) => panic!("unexpected live reconciler error: {other:?}"),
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

        let final_idx = tmp.path().join("idx-stress-final");
        let final_attr = CommitWriteAttribution {
            author_repo_id: stress_repo.clone(),
            actor_sub: Some("final-reconciler".to_string()),
            actor_uid: None,
        };
        let final_out = reconcile_op_heads(
            &stores,
            &proj,
            &stress_repo,
            ProjectFormat::Sha1,
            final_attr.clone(),
            &settings,
            &final_idx,
            None,
        )
        .await
        .expect("final reconcile_op_heads");
        assert_eq!(
            store.get_op_heads(&stress_repo).await.unwrap(),
            vec![final_out.op_head_id]
        );

        let merged_repo = load_and_reconcile_repo_at_head(
            &stores,
            &proj,
            &stress_repo,
            ProjectFormat::Sha1,
            final_attr,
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

        // Clean up temporary prefixed tables.
        let cleanup_cli = store.pool().get().await.expect("cleanup client");
        let tables = [
            "wc_changes",
            "wc_state",
            "workspaces",
            "op_heads",
            "views",
            "operations",
            "commit_extras",
            "objects",
            "repos",
            "projects",
        ];
        if is_spanner_pg_driver(&driver) {
            let mut stmts = vec![format!("DROP INDEX IF EXISTS idx_{prefix}repos_project")];
            for t in tables {
                stmts.push(format!("DROP TABLE IF EXISTS {prefix}{t}"));
            }
            let _ = cleanup_cli
                .batch_execute(&format_spanner_ddl_batch(&stmts))
                .await;
        } else {
            for t in tables {
                let _ = cleanup_cli
                    .batch_execute(&format!("DROP TABLE IF EXISTS {prefix}{t} CASCADE;"))
                    .await;
            }
        }
    }

    #[test]
    fn postgres_unnest_batch_sql_and_dedup_sorting_invariants() {
        assert_eq!(PG_BATCH_CHUNK_SIZE, 500);
        assert_eq!(PG_BLOB_SPILL_CONCURRENCY, 32);

        let blobs_sql = pg_unnest_put_blobs_sql("cc_");
        assert!(blobs_sql.contains("INSERT INTO cc_objects"));
        assert!(blobs_sql.contains("FROM UNNEST("));
        assert!(blobs_sql.contains("ON CONFLICT (project_id, object_id) DO NOTHING"));

        let trees_sql = pg_unnest_put_trees_sql("test_");
        assert!(trees_sql.contains("INSERT INTO test_objects"));
        assert!(trees_sql.contains("'tree'"));
        assert!(trees_sql.contains("FROM UNNEST("));
        assert!(trees_sql.contains("ON CONFLICT (project_id, object_id) DO NOTHING"));

        let commit_obj_sql = pg_unnest_put_commit_objects_sql("cc_");
        assert!(commit_obj_sql.contains("INSERT INTO cc_objects"));
        assert!(commit_obj_sql.contains("'commit'"));
        assert!(commit_obj_sql.contains("FROM UNNEST("));

        let commit_ext_sql = pg_unnest_put_commit_extras_sql("cc_");
        assert!(commit_ext_sql.contains("INSERT INTO cc_commit_extras"));
        assert!(commit_ext_sql.contains("FROM UNNEST("));
        assert!(commit_ext_sql.contains("ON CONFLICT (project_id, commit_id) DO NOTHING"));

        // dedup_and_sort_trees sorts in ascending primary-key order and deduplicates by object_id.
        let t_b = [0xbbu8; 20];
        let t_a = [0xaau8; 20];
        let sorted_trees = dedup_and_sort_trees(&[
            (t_b.as_slice(), b"tree-b".as_slice(), &[]),
            (t_a.as_slice(), b"tree-a".as_slice(), &[]),
            (t_b.as_slice(), b"dup".as_slice(), &[]),
        ]);
        assert_eq!(sorted_trees.len(), 2);
        assert_eq!(sorted_trees[0].0, &t_a);
        assert_eq!(sorted_trees[1].0, &t_b);
        assert_eq!(sorted_trees[1].1, b"tree-b");

        // dedup_and_sort_commits sorts ascending, allows idempotent repeats, and rejects metadata
        // collisions with AlreadyExists.
        let make_extras = |cid: &[u8], chg: u8| CommitExtras {
            project_id: "proj".to_string(),
            commit_id: cid.to_vec(),
            change_id: vec![chg; 16],
            commit_proto: Commit {
                commit_id: cid.to_vec(),
                change_id: vec![chg; 16],
                ..Default::default()
            },
            author_repo_id: "repo".to_string(),
            actor_sub: None,
            actor_uid: None,
            created_at_unix_ms: 1_700_000_000_000,
        };
        let c1 = [0x01u8; 20];
        let c2 = [0x02u8; 20];
        let e1 = make_extras(&c1, 0x11);
        let e2 = make_extras(&c2, 0x22);
        let e2_conflict = make_extras(&c2, 0x99);

        let sorted_commits = dedup_and_sort_commits(&[
            (c2.as_slice(), b"g2".as_slice(), &e2),
            (c1.as_slice(), b"g1".as_slice(), &e1),
            (c2.as_slice(), b"g2".as_slice(), &e2),
        ])
        .unwrap();
        assert_eq!(sorted_commits.len(), 2);
        assert_eq!(sorted_commits[0].object_id, &c1);
        assert_eq!(sorted_commits[1].object_id, &c2);

        let err = dedup_and_sort_commits(&[
            (c2.as_slice(), b"g2".as_slice(), &e2),
            (c2.as_slice(), b"g2".as_slice(), &e2_conflict),
        ])
        .unwrap_err();
        assert!(matches!(err, StoreError::AlreadyExists(_)));
    }

    #[test]
    fn spanner_graph_and_tree_edge_sql_stay_within_pgadapter_limits() {
        assert!(1 + SPANNER_TREE_EDGE_CHUNK_SIZE * 4 <= 950);
        assert!(1 + SPANNER_GRAPH_FRONTIER_CHUNK_SIZE <= 950);

        let edge_sql = build_spanner_tree_edge_insert_sql("cc_", 2);
        assert!(edge_sql.contains("($1, $2, $3, $4, $5), ($1, $6, $7, $8, $9)"));
        assert!(edge_sql.ends_with("ON CONFLICT (project_id, tree_id, entry_name) DO NOTHING"));

        let anc_sql = build_spanner_ancestors_hop_sql("cc_", 3);
        assert!(!anc_sql.contains("WITH RECURSIVE"));
        assert!(anc_sql.contains("cp.child_commit_id IN ($2, $3, $4)"));

        let tree_sql = build_spanner_tree_objects_hop_sql("cc_", 2);
        assert!(!tree_sql.contains("WITH RECURSIVE"));
        assert!(tree_sql.contains("te.tree_id IN ($2, $3)"));
    }
}
