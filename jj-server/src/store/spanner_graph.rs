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

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine as _;
use bytes::Bytes;
use chrono::{DateTime, SecondsFormat, Utc};
use dashmap::DashMap;
use futures::{StreamExt as _, TryStreamExt as _};
use jjserver_proto::commit_store::backend::{tree_value, Commit, TreeEntry};
use jjserver_proto::commit_store::op_store::{Operation, View};
use prost::Message as _;
use prost_types::{value, ListValue, Struct as ProtoStruct, Value as ProtoValue};
use rand::Rng as _;
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex as AsyncMutex, Notify, OwnedMutexGuard};
use tonic::metadata::{Ascii, MetadataValue};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use uuid::Uuid;

use crate::config::ServerConfig;
use crate::error_util::{StoreError, StoreResult};
use crate::hash_utils::{
    compute_content_sha256, compute_repo_key, compute_wc_key, is_root_commit_id,
    parse_git_tree_bytes, parse_raw_git_tree_entries, ROOT_OPERATION_ID_BYTES,
};
use crate::metrics::MetricsRegistry;
use crate::spanner_proto::google::longrunning::operations_client::OperationsClient;
use crate::spanner_proto::google::longrunning::{operation, GetOperationRequest};
use crate::spanner_proto::google::spanner::admin::database::v1::database_admin_client::DatabaseAdminClient;
use crate::spanner_proto::google::spanner::admin::database::v1::{
    GetDatabaseDdlRequest, UpdateDatabaseDdlRequest,
};
use crate::spanner_proto::google::spanner::v1::spanner_client::SpannerClient;
use crate::spanner_proto::google::spanner::v1::{
    commit_request, commit_response, execute_batch_dml_request, mutation, result_set_stats,
    transaction_options, transaction_selector, BeginTransactionRequest, CommitRequest,
    CommitResponse, CreateSessionRequest, DeleteSessionRequest, ExecuteBatchDmlRequest,
    ExecuteSqlRequest, GetSessionRequest, MultiplexedSessionPrecommitToken, Mutation,
    PartialResultSet, ResultSet, ResultSetMetadata, ResultSetStats, RollbackRequest, Session,
    Transaction, TransactionOptions, TransactionSelector, Type, TypeCode,
};
use crate::store::blob_store::{
    build_blob_store, slice_blob_range, validate_blob_key_path, BlobStore,
};
use crate::store::cache::ObjectCache;
use crate::store::postgres::{
    dedup_and_sort_blobs, dedup_and_sort_commits, dedup_and_sort_trees, fold_op_head_delta,
    parse_ddl_statements, validate_cas_op_heads_args,
};
use crate::store::s3::blob_object_key;
use crate::traits::{
    CasMirrorService, CommitExtras, ObjectStore, OpHeadsStore, OpStore, PendingWcChange,
    ProjectFormat, ProjectRecord, RepoRecord, Stores, WcChangeKind, WcStateRecord,
    WorkspaceLockGuard, WorkspaceStore, WriteChangesOutcome,
};

pub const SPANNER_GRAPH_INIT_SQL: &str = include_str!("../../migrations/spanner_graph_init.sql");
pub const DEFAULT_SPANNER_GRAPH_NAME: &str = "JjServerMetadataGraph";
pub const SPANNER_GRAPH_SCHEMA_VERSION: &str = "spanner_graph_init";
pub const MAX_SPANNER_TX_RETRIES: usize = 12;
pub const MAX_COMMIT_PRECOMMIT_RETRIES: usize = 16;
pub const SPANNER_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
pub const SPANNER_ROLLBACK_TIMEOUT: Duration = Duration::from_secs(3);
pub const SPANNER_DDL_POLL_TIMEOUT: Duration = Duration::from_secs(180);
pub const SPANNER_SESSION_REFRESH_INTERVAL: Duration = Duration::from_secs(45 * 60);
pub const SPANNER_GRPC_MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;
pub const WORKSPACE_LEASE_TTL: Duration = Duration::from_secs(30);
pub const WORKSPACE_LEASE_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(15);
pub const WORKSPACE_LEASE_POLL_INTERVAL: Duration = Duration::from_millis(25);
const BATCH_DML_CHUNK_SIZE: usize = 100;

/// Conservative mutation count cap per Spanner `Commit` RPC (well below Spanner's 20,000 limit).
pub const MAX_SPANNER_MUTATIONS_PER_COMMIT: usize = 12_000;

/// Conservative estimated wire payload cap per Spanner `Commit` RPC (well below 64 MiB gRPC limit).
pub const MAX_SPANNER_COMMIT_PAYLOAD_BYTES: usize = 16 * 1024 * 1024;

/// Bounded concurrency for parallel blob-store spills in `SpannerGraphStore::put_blobs_batch`.
pub const SPANNER_BLOB_SPILL_CONCURRENCY: usize = 32;

const CC_OBJECTS_COLS: &[&str] = &[
    "project_id",
    "object_id",
    "kind",
    "git_bytes",
    "blob_key",
    "size_bytes",
    "sha256",
];
const CC_TREE_ENTRIES_COLS: &[&str] = &[
    "project_id",
    "object_id",
    "entry_name",
    "entry_object_id",
    "entry_kind",
    "executable",
];
const CC_COMMITS_COLS: &[&str] = &[
    "project_id",
    "commit_id",
    "change_id",
    "root_tree_id",
    "author_repo_id",
    "actor_sub",
    "actor_uid",
    "data",
    "created_at",
];
const CC_COMMIT_PARENTS_COLS: &[&str] = &[
    "project_id",
    "commit_id",
    "parent_commit_id",
    "parent_order",
];
const CC_COMMIT_TREES_COLS: &[&str] = &["project_id", "commit_id", "tree_id"];

/// Registry mapping live `SpannerGraphStore` object-store pointers (weakly) so the admin
/// `:50052/graphz` handler can query live GQL stats without altering `AppState` or `ObjectStore`.
static ACTIVE_GRAPH_STORES: OnceLock<DashMap<usize, Weak<SpannerGraphStore>>> = OnceLock::new();

fn active_graph_stores() -> &'static DashMap<usize, Weak<SpannerGraphStore>> {
    ACTIVE_GRAPH_STORES.get_or_init(DashMap::new)
}

/// Looks up the active `SpannerGraphStore` backing `objects`, returning `None` for non-graph
/// store backends (`MemoryStore`, `PostgresStore`, `SqliteStore`).
pub fn lookup_graph_store(objects: &Arc<dyn ObjectStore>) -> Option<Arc<SpannerGraphStore>> {
    let key = Arc::as_ptr(objects) as *const () as usize;
    let map = active_graph_stores();
    let upgraded = map.get(&key).and_then(|entry| entry.value().upgrade());
    if upgraded.is_some() {
        return upgraded;
    }
    map.remove(&key);
    None
}

/// Resolved connection and property-graph settings for `SpannerGraphStore`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpannerGraphConfig {
    pub endpoint: String,
    pub database: String,
    pub graph_name: String,
}

impl SpannerGraphConfig {
    pub fn new(endpoint: &str, database: &str, graph_name: &str) -> StoreResult<Self> {
        let endpoint = normalize_spanner_endpoint(endpoint)?;
        let database = validate_spanner_database(database)?;
        let trimmed_graph = graph_name.trim();
        let effective_graph = if trimmed_graph.is_empty() {
            DEFAULT_SPANNER_GRAPH_NAME
        } else {
            trimmed_graph
        };
        validate_graph_name(effective_graph)?;
        Ok(Self {
            endpoint,
            database,
            graph_name: effective_graph.to_string(),
        })
    }

    pub fn from_server_config(config: &ServerConfig) -> StoreResult<Self> {
        let endpoint = config
            .spanner_endpoint
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                StoreError::InvalidArgument(
                    "SPANNER_ENDPOINT (--spanner-endpoint) is required for spanner-graph store"
                        .into(),
                )
            })?;
        let database = config
            .spanner_database
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                StoreError::InvalidArgument(
                    "SPANNER_DATABASE (--spanner-database) is required for spanner-graph store"
                        .into(),
                )
            })?;
        Self::new(endpoint, database, &config.spanner_graph_name)
    }
}

/// Normalizes a Spanner gRPC endpoint (`grpc://` -> `http://`, `grpcs://` -> `https://`,
/// bare `host:port` -> `http://host:port`).
pub fn normalize_spanner_endpoint(raw: &str) -> StoreResult<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(StoreError::InvalidArgument(
            "SPANNER_ENDPOINT must not be empty".into(),
        ));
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
            "unsupported SPANNER_ENDPOINT scheme in {trimmed:?}"
        )));
    };
    Endpoint::from_shared(normalized.clone()).map_err(|e| {
        StoreError::InvalidArgument(format!("invalid SPANNER_ENDPOINT {trimmed:?}: {e}"))
    })?;
    Ok(normalized)
}

/// Validates a Spanner database resource name (`instances/<inst>/databases/<db>` for Spanner Omni
/// or `projects/<proj>/instances/<inst>/databases/<db>` for Cloud Spanner).
pub fn validate_spanner_database(raw: &str) -> StoreResult<String> {
    let trimmed = raw.trim().trim_matches('/');
    if trimmed.is_empty() || trimmed.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(StoreError::InvalidArgument(format!(
            "invalid SPANNER_DATABASE {raw:?}: must not be empty or contain whitespace"
        )));
    }
    let parts: Vec<&str> = trimmed.split('/').collect();
    let valid = match parts.as_slice() {
        ["instances", inst, "databases", db] => !inst.is_empty() && !db.is_empty(),
        ["projects", proj, "instances", inst, "databases", db] => {
            !proj.is_empty() && !inst.is_empty() && !db.is_empty()
        }
        _ => false,
    };
    if !valid {
        return Err(StoreError::InvalidArgument(format!(
            "invalid SPANNER_DATABASE {raw:?}: expected 'instances/<instance>/databases/<database>' \
             or 'projects/<project>/instances/<instance>/databases/<database>'"
        )));
    }
    Ok(trimmed.to_string())
}

/// Validates a Spanner Property Graph identifier (`[A-Za-z_][A-Za-z0-9_]*`, max 128 chars).
pub fn validate_graph_name(name: &str) -> StoreResult<&str> {
    if name.is_empty() || name.len() > 128 {
        return Err(StoreError::InvalidArgument(format!(
            "invalid SPANNER_GRAPH_NAME {name:?}: length must be 1..=128"
        )));
    }
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return Err(StoreError::InvalidArgument(
            "SPANNER_GRAPH_NAME must not be empty".into(),
        ));
    };
    if !(first.is_ascii_alphabetic() || first == '_')
        || !chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return Err(StoreError::InvalidArgument(format!(
            "invalid SPANNER_GRAPH_NAME {name:?}: only ASCII alphanumeric and '_' allowed"
        )));
    }
    Ok(name)
}

/// Renders `spanner_graph_init.sql` for `graph_name` and splits it into individual Spanner DDL
/// statements suitable for `DatabaseAdmin.UpdateDatabaseDdl`.
///
/// The SQL file is free-form: the formatter may put any whitespace between the keywords of the
/// `CREATE OR REPLACE PROPERTY GRAPH <name>` header, so the graph name is located by keyword
/// tokens rather than by an exact single-line string. The file must contain exactly one such
/// statement, named `DEFAULT_SPANNER_GRAPH_NAME`.
pub fn render_spanner_graph_ddl(graph_name: &str) -> StoreResult<Vec<String>> {
    validate_graph_name(graph_name)?;
    let mut stmts = parse_ddl_statements(SPANNER_GRAPH_INIT_SQL);
    let mut graph_stmts = stmts
        .iter()
        .enumerate()
        .filter_map(|(i, s)| property_graph_name_range(s).map(|r| (i, r)));
    let (idx, name_range) = graph_stmts.next().ok_or_else(|| {
        StoreError::Internal(
            "spanner_graph_init.sql has no CREATE OR REPLACE PROPERTY GRAPH statement".into(),
        )
    })?;
    if graph_stmts.next().is_some() {
        return Err(StoreError::Internal(
            "spanner_graph_init.sql has more than one CREATE OR REPLACE PROPERTY GRAPH statement"
                .into(),
        ));
    }
    let found = &stmts[idx][name_range.clone()];
    if found != DEFAULT_SPANNER_GRAPH_NAME {
        return Err(StoreError::Internal(format!(
            "spanner_graph_init.sql defines property graph {found:?}, expected \
             {DEFAULT_SPANNER_GRAPH_NAME:?}"
        )));
    }
    stmts[idx].replace_range(name_range, graph_name);
    Ok(stmts)
}

/// Returns the byte range of `<name>` when `stmt` starts with
/// `CREATE OR REPLACE PROPERTY GRAPH <name>`, with keywords matched case-insensitively and
/// separated by any whitespace.
fn property_graph_name_range(stmt: &str) -> Option<std::ops::Range<usize>> {
    let mut pos = 0;
    for kw in ["CREATE", "OR", "REPLACE", "PROPERTY", "GRAPH"] {
        let rest = &stmt[pos..];
        let start = pos + (rest.len() - rest.trim_start().len());
        let end = start + kw.len();
        if !stmt.get(start..end)?.eq_ignore_ascii_case(kw)
            || !stmt[end..].starts_with(char::is_whitespace)
        {
            return None;
        }
        pos = end;
    }
    let rest = &stmt[pos..];
    let start = pos + (rest.len() - rest.trim_start().len());
    let len = stmt[start..]
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .unwrap_or(stmt.len() - start);
    (len > 0).then(|| start..start + len)
}

/// Live ISO GQL counts and query latency stats served by `:50052/graphz`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct GraphStatsSnapshot {
    pub enabled: bool,
    pub backend: String,
    pub graph_name: String,
    pub database: String,
    pub projects: i64,
    pub repos: i64,
    pub objects: i64,
    pub commits: i64,
    pub commit_parent_edges: i64,
    pub commit_tree_edges: i64,
    pub tree_entry_edges: i64,
    pub operations: i64,
    pub operation_parent_edges: i64,
    pub op_heads: i64,
    pub workspaces: i64,
    pub gql_queries_total: u64,
    pub gql_errors_total: u64,
    pub gql_p50_ms: f64,
    pub gql_p95_ms: f64,
}

impl GraphStatsSnapshot {
    pub fn disabled(backend: &str, metrics: &MetricsRegistry) -> Self {
        let (gql_p50_ms, gql_p95_ms) = metrics.spanner_gql_latency_percentiles_ms();
        Self {
            enabled: false,
            backend: backend.to_string(),
            graph_name: String::new(),
            database: String::new(),
            gql_queries_total: metrics.spanner_gql_queries_total(),
            gql_errors_total: metrics.spanner_gql_errors_total(),
            gql_p50_ms,
            gql_p95_ms,
            ..Self::default()
        }
    }
}

/// Extracted edge row for `CcTreeEntries` (`CONTAINS_ENTRY`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TreeEntryEdge {
    pub entry_name: String,
    pub entry_object_id: Vec<u8>,
    pub entry_kind: &'static str,
    pub executable: bool,
}

/// Extracts deduplicated `CONTAINS_ENTRY` graph edges from `git_tree_bytes` (preserving all valid
/// Git modes including `160000` gitlink submodules) or falls back to `entries` when
/// `git_tree_bytes` is empty.
pub fn extract_tree_entry_edges(
    format: ProjectFormat,
    git_tree_bytes: &[u8],
    entries: &[TreeEntry],
) -> StoreResult<Vec<TreeEntryEdge>> {
    if !git_tree_bytes.is_empty() {
        let raw_entries = parse_raw_git_tree_entries(format, git_tree_bytes)?;
        let mut seen = HashSet::with_capacity(raw_entries.len());
        let mut out = Vec::with_capacity(raw_entries.len());
        for entry in raw_entries {
            if entry.name.is_empty() || entry.oid.is_empty() || !seen.insert(entry.name.clone()) {
                continue;
            }
            out.push(TreeEntryEdge {
                entry_name: entry.name,
                entry_object_id: entry.oid,
                entry_kind: entry.mode.as_graph_kind(),
                executable: entry.mode.is_executable(),
            });
        }
        return Ok(out);
    }

    if entries.is_empty() {
        return Ok(Vec::new());
    }

    let mut seen = HashSet::with_capacity(entries.len());
    let mut out = Vec::with_capacity(entries.len());
    for entry in entries {
        if entry.name.is_empty() || !seen.insert(entry.name.as_str()) {
            continue;
        }
        let Some(val) = entry.value.as_ref().and_then(|v| v.value.as_ref()) else {
            continue;
        };
        let (oid, kind, executable) = match val {
            tree_value::Value::File(f) => (
                &f.id,
                if f.executable { "executable" } else { "file" },
                f.executable,
            ),
            tree_value::Value::SymlinkId(id) => (id, "symlink", false),
            tree_value::Value::TreeId(id) => (id, "tree", false),
            tree_value::Value::ConflictId(id) => (id, "conflict", false),
        };
        if oid.is_empty() {
            continue;
        }
        out.push(TreeEntryEdge {
            entry_name: entry.name.clone(),
            entry_object_id: oid.clone(),
            entry_kind: kind,
            executable,
        });
    }
    Ok(out)
}

/// Extracted commit graph edge tuple: `(primary_root_tree, parent_edges_with_order,
/// unique_root_trees)`.
pub type ExtractedCommitEdges = (Option<Vec<u8>>, Vec<(Vec<u8>, i64)>, Vec<Vec<u8>>);

/// Extracts `(primary_root_tree, parent_edges_with_order, unique_root_trees)` from a `Commit`
/// proto, skipping synthetic empty / all-zero root commit parents.
pub fn extract_commit_edges(commit: &Commit) -> ExtractedCommitEdges {
    let primary_root_tree = commit
        .root_tree_id
        .first()
        .filter(|t| !t.is_empty())
        .cloned();

    let mut seen_parents = HashSet::new();
    let mut parents = Vec::new();
    for (idx, parent) in commit.parent_commit_ids.iter().enumerate() {
        if parent.is_empty() || is_root_commit_id(parent) {
            continue;
        }
        if seen_parents.insert(parent.as_slice()) {
            parents.push((parent.clone(), idx as i64));
        }
    }

    let mut seen_trees = HashSet::new();
    let mut trees = Vec::new();
    for tree in &commit.root_tree_id {
        if tree.is_empty() {
            continue;
        }
        if seen_trees.insert(tree.as_slice()) {
            trees.push(tree.clone());
        }
    }

    (primary_root_tree, parents, trees)
}

/// Extracts deduplicated `(parent_op_id, parent_order)` edges from an `Operation` proto.
pub fn extract_operation_parent_edges(op: &Operation) -> Vec<(Vec<u8>, i64)> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for (idx, parent) in op.parents.iter().enumerate() {
        if parent.is_empty() {
            continue;
        }
        if seen.insert(parent.as_slice()) {
            out.push((parent.clone(), idx as i64));
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Batched Spanner Mutation Builders & Mutation-Count-Aware Chunkers
// ---------------------------------------------------------------------------

fn insert_mutation(table: &str, columns: &[&str], values: Vec<ListValue>) -> Mutation {
    Mutation {
        operation: Some(mutation::Operation::Insert(mutation::Write {
            table: table.to_string(),
            columns: columns.iter().map(|c| (*c).to_string()).collect(),
            values,
        })),
    }
}

fn insert_or_update_mutation(table: &str, columns: &[&str], values: Vec<ListValue>) -> Mutation {
    Mutation {
        operation: Some(mutation::Operation::InsertOrUpdate(mutation::Write {
            table: table.to_string(),
            columns: columns.iter().map(|c| (*c).to_string()).collect(),
            values,
        })),
    }
}

/// Computes Spanner's exact mutation count across `mutations`: each `Write` row contributes
/// `columns.len()` mutations toward Spanner's 20,000-mutation transaction hard limit.
pub fn count_spanner_mutations(mutations: &[Mutation]) -> usize {
    mutations
        .iter()
        .map(|m| match &m.operation {
            Some(
                mutation::Operation::Insert(w)
                | mutation::Operation::Update(w)
                | mutation::Operation::InsertOrUpdate(w)
                | mutation::Operation::Replace(w),
            ) => w.columns.len().saturating_mul(w.values.len()),
            Some(mutation::Operation::Delete(d)) => d
                .key_set
                .as_ref()
                .map_or(0, |ks| ks.keys.len() + ks.ranges.len()),
            None => 0,
        })
        .sum()
}

/// Selects a single lightweight row mutation for `BeginTransactionRequest.mutation_key`
/// (required by Spanner multiplexed sessions for blind-write mutation transactions).
pub fn select_mutation_key(mutations: &[Mutation]) -> Option<Mutation> {
    for m in mutations {
        let op = match &m.operation {
            Some(mutation::Operation::InsertOrUpdate(w)) if !w.values.is_empty() => {
                Some(mutation::Operation::InsertOrUpdate(mutation::Write {
                    table: w.table.clone(),
                    columns: w.columns.clone(),
                    values: vec![w.values[0].clone()],
                }))
            }
            Some(mutation::Operation::Insert(w)) if !w.values.is_empty() => {
                Some(mutation::Operation::Insert(mutation::Write {
                    table: w.table.clone(),
                    columns: w.columns.clone(),
                    values: vec![w.values[0].clone()],
                }))
            }
            Some(mutation::Operation::Update(w)) if !w.values.is_empty() => {
                Some(mutation::Operation::Update(mutation::Write {
                    table: w.table.clone(),
                    columns: w.columns.clone(),
                    values: vec![w.values[0].clone()],
                }))
            }
            Some(mutation::Operation::Replace(w)) if !w.values.is_empty() => {
                Some(mutation::Operation::Replace(mutation::Write {
                    table: w.table.clone(),
                    columns: w.columns.clone(),
                    values: vec![w.values[0].clone()],
                }))
            }
            Some(mutation::Operation::Delete(d)) => Some(mutation::Operation::Delete(d.clone())),
            _ => None,
        };
        if op.is_some() {
            return Some(Mutation { operation: op });
        }
    }
    None
}

/// Prepared blob row ready for batched Spanner `CcObjects` mutation encoding.
pub struct PreparedBlobMutation<'a> {
    pub object_id: &'a [u8],
    pub content: &'a [u8],
    pub sha256: [u8; 32],
    pub blob_key: Option<String>,
}

/// Chunks `blobs` into batched `CcObjects` `InsertOrUpdate` mutation sets safely capped at
/// `<= max_mutations` mutations and `<= max_payload_bytes` estimated wire bytes per commit.
pub fn build_blob_mutation_chunks(
    project_id: &str,
    blobs: &[PreparedBlobMutation<'_>],
    max_mutations: usize,
    max_payload_bytes: usize,
) -> Vec<Vec<Mutation>> {
    if blobs.is_empty() {
        return Vec::new();
    }
    let row_muts = CC_OBJECTS_COLS.len();
    let effective_max_muts = max_mutations.max(row_muts);
    let mut chunks: Vec<Vec<Mutation>> = Vec::new();
    let mut rows: Vec<ListValue> = Vec::new();
    let mut chunk_muts = 0usize;
    let mut chunk_bytes = 0usize;

    for blob in blobs {
        let inline_bytes = if blob.blob_key.is_some() {
            None
        } else {
            Some(blob.content)
        };
        let est_bytes = inline_bytes.map_or(0, |b| b.len().saturating_mul(4) / 3)
            + blob.blob_key.as_ref().map_or(0, String::len)
            + 160;
        if !rows.is_empty()
            && (chunk_muts + row_muts > effective_max_muts
                || chunk_bytes.saturating_add(est_bytes) > max_payload_bytes)
        {
            chunks.push(vec![insert_or_update_mutation(
                "CcObjects",
                CC_OBJECTS_COLS,
                std::mem::take(&mut rows),
            )]);
            chunk_muts = 0;
            chunk_bytes = 0;
        }
        rows.push(ListValue {
            values: vec![
                encode_string(project_id),
                encode_bytes(blob.object_id),
                encode_string("blob"),
                inline_bytes.map_or_else(encode_null, encode_bytes),
                blob.blob_key
                    .as_deref()
                    .map_or_else(encode_null, encode_string),
                encode_i64(blob.content.len() as i64),
                encode_bytes(&blob.sha256),
            ],
        });
        chunk_muts += row_muts;
        chunk_bytes = chunk_bytes.saturating_add(est_bytes);
    }

    if !rows.is_empty() {
        chunks.push(vec![insert_or_update_mutation(
            "CcObjects",
            CC_OBJECTS_COLS,
            rows,
        )]);
    }
    chunks
}

/// Prepared tree and its extracted `CONTAINS_ENTRY` edges ready for batched Spanner mutations.
pub struct PreparedTreeMutation<'a> {
    pub object_id: &'a [u8],
    pub git_tree_bytes: &'a [u8],
    pub edges: Vec<TreeEntryEdge>,
}

fn encode_tree_object_row(project_id: &str, object_id: &[u8], git_tree_bytes: &[u8]) -> ListValue {
    ListValue {
        values: vec![
            encode_string(project_id),
            encode_bytes(object_id),
            encode_string("tree"),
            encode_bytes(git_tree_bytes),
            encode_null(),
            encode_i64(git_tree_bytes.len() as i64),
            encode_null(),
        ],
    }
}

fn encode_tree_entry_row(project_id: &str, object_id: &[u8], edge: &TreeEntryEdge) -> ListValue {
    ListValue {
        values: vec![
            encode_string(project_id),
            encode_bytes(object_id),
            encode_string(&edge.entry_name),
            encode_bytes(&edge.entry_object_id),
            encode_string(edge.entry_kind),
            encode_bool(edge.executable),
        ],
    }
}

/// Chunks `trees` into batched `InsertOrUpdate` mutation sets for `CcObjects` (7 cols/row) and
/// interleaved `CcTreeEntries` (6 cols/row), strictly capped at `<= max_mutations` mutations and
/// `<= max_payload_bytes` estimated wire bytes per commit.
///
/// Guarantees parent-before-child ordering for `INTERLEAVE IN PARENT CcObjects`:
/// - For normal trees, parent `CcObjects` rows always precede their `CcTreeEntries` children in
///   the same `Commit`.
/// - For mega-trees exceeding `max_mutations` on their own (e.g., Linux `arch/arm/boot/dts/` with
///   over 2,000 entries), Chunk 1 commits the parent `CcObjects` row plus the first slice of
///   `CcTreeEntries` within `max_mutations`, and subsequent chunks commit remaining child slices
///   against the already-committed parent row.
pub fn build_tree_mutation_chunks(
    project_id: &str,
    trees: &[PreparedTreeMutation<'_>],
    max_mutations: usize,
    max_payload_bytes: usize,
) -> Vec<Vec<Mutation>> {
    if trees.is_empty() {
        return Vec::new();
    }
    let obj_cols = CC_OBJECTS_COLS.len();
    let edge_cols = CC_TREE_ENTRIES_COLS.len();
    let effective_max_muts = max_mutations.max(obj_cols);

    let mut chunks: Vec<Vec<Mutation>> = Vec::new();
    let mut obj_rows: Vec<ListValue> = Vec::new();
    let mut entry_rows: Vec<ListValue> = Vec::new();
    let mut chunk_muts = 0usize;
    let mut chunk_bytes = 0usize;

    let flush = |chunks: &mut Vec<Vec<Mutation>>,
                 obj_rows: &mut Vec<ListValue>,
                 entry_rows: &mut Vec<ListValue>,
                 chunk_muts: &mut usize,
                 chunk_bytes: &mut usize| {
        if obj_rows.is_empty() && entry_rows.is_empty() {
            return;
        }
        let mut muts = Vec::with_capacity(2);
        if !obj_rows.is_empty() {
            muts.push(insert_or_update_mutation(
                "CcObjects",
                CC_OBJECTS_COLS,
                std::mem::take(obj_rows),
            ));
        }
        if !entry_rows.is_empty() {
            muts.push(insert_or_update_mutation(
                "CcTreeEntries",
                CC_TREE_ENTRIES_COLS,
                std::mem::take(entry_rows),
            ));
        }
        chunks.push(muts);
        *chunk_muts = 0;
        *chunk_bytes = 0;
    };

    for tree in trees {
        let total_muts = obj_cols.saturating_add(tree.edges.len().saturating_mul(edge_cols));
        let est_bytes = tree.git_tree_bytes.len().saturating_mul(4) / 3
            + tree.edges.len().saturating_mul(128)
            + 160;

        if total_muts <= effective_max_muts {
            if (!obj_rows.is_empty() || !entry_rows.is_empty())
                && (chunk_muts + total_muts > effective_max_muts
                    || chunk_bytes.saturating_add(est_bytes) > max_payload_bytes)
            {
                flush(
                    &mut chunks,
                    &mut obj_rows,
                    &mut entry_rows,
                    &mut chunk_muts,
                    &mut chunk_bytes,
                );
            }
            obj_rows.push(encode_tree_object_row(
                project_id,
                tree.object_id,
                tree.git_tree_bytes,
            ));
            for edge in &tree.edges {
                entry_rows.push(encode_tree_entry_row(project_id, tree.object_id, edge));
            }
            chunk_muts += total_muts;
            chunk_bytes = chunk_bytes.saturating_add(est_bytes);
        } else {
            // Mega-tree: flush pending batch, commit parent `CcObjects` + first child slice in
            // Chunk 1, then emit remaining `CcTreeEntries` slices in subsequent commits.
            flush(
                &mut chunks,
                &mut obj_rows,
                &mut entry_rows,
                &mut chunk_muts,
                &mut chunk_bytes,
            );
            let first_cap = effective_max_muts.saturating_sub(obj_cols) / edge_cols;
            let split_at = first_cap.min(tree.edges.len());

            let mut first_muts = vec![insert_or_update_mutation(
                "CcObjects",
                CC_OBJECTS_COLS,
                vec![encode_tree_object_row(
                    project_id,
                    tree.object_id,
                    tree.git_tree_bytes,
                )],
            )];
            if split_at > 0 {
                let first_edges: Vec<ListValue> = tree.edges[..split_at]
                    .iter()
                    .map(|e| encode_tree_entry_row(project_id, tree.object_id, e))
                    .collect();
                first_muts.push(insert_or_update_mutation(
                    "CcTreeEntries",
                    CC_TREE_ENTRIES_COLS,
                    first_edges,
                ));
            }
            chunks.push(first_muts);

            let sub_cap = (effective_max_muts / edge_cols).max(1);
            for slice in tree.edges[split_at..].chunks(sub_cap) {
                let slice_rows: Vec<ListValue> = slice
                    .iter()
                    .map(|e| encode_tree_entry_row(project_id, tree.object_id, e))
                    .collect();
                chunks.push(vec![insert_or_update_mutation(
                    "CcTreeEntries",
                    CC_TREE_ENTRIES_COLS,
                    slice_rows,
                )]);
            }
        }
    }

    flush(
        &mut chunks,
        &mut obj_rows,
        &mut entry_rows,
        &mut chunk_muts,
        &mut chunk_bytes,
    );
    chunks
}

/// Prepared commit and extracted graph edges ready for batched Spanner mutations.
#[derive(Clone)]
pub struct PreparedCommitMutation<'a> {
    pub object_id: &'a [u8],
    pub git_commit_bytes: &'a [u8],
    pub extras: &'a CommitExtras,
    pub proto_data: Vec<u8>,
    pub primary_root_tree: Option<Vec<u8>>,
    pub parent_edges: Vec<(Vec<u8>, i64)>,
    pub tree_edges: Vec<Vec<u8>>,
}

fn encode_commit_object_row(
    project_id: &str,
    object_id: &[u8],
    git_commit_bytes: &[u8],
) -> ListValue {
    ListValue {
        values: vec![
            encode_string(project_id),
            encode_bytes(object_id),
            encode_string("commit"),
            encode_bytes(git_commit_bytes),
            encode_null(),
            encode_i64(git_commit_bytes.len() as i64),
            encode_null(),
        ],
    }
}

fn encode_commit_node_row(project_id: &str, commit: &PreparedCommitMutation<'_>) -> ListValue {
    ListValue {
        values: vec![
            encode_string(project_id),
            encode_bytes(commit.object_id),
            encode_bytes(&commit.extras.change_id),
            commit
                .primary_root_tree
                .as_deref()
                .map_or_else(encode_null, encode_bytes),
            encode_string(&commit.extras.author_repo_id),
            commit
                .extras
                .actor_sub
                .as_deref()
                .map_or_else(encode_null, encode_string),
            commit
                .extras
                .actor_uid
                .as_deref()
                .map_or_else(encode_null, encode_string),
            encode_bytes(&commit.proto_data),
            encode_timestamp(ms_to_utc(commit.extras.created_at_unix_ms)),
        ],
    }
}

fn encode_commit_parent_row(
    project_id: &str,
    commit_id: &[u8],
    parent_id: &[u8],
    parent_order: i64,
) -> ListValue {
    ListValue {
        values: vec![
            encode_string(project_id),
            encode_bytes(commit_id),
            encode_bytes(parent_id),
            encode_i64(parent_order),
        ],
    }
}

fn encode_commit_tree_row(project_id: &str, commit_id: &[u8], tree_id: &[u8]) -> ListValue {
    ListValue {
        values: vec![
            encode_string(project_id),
            encode_bytes(commit_id),
            encode_bytes(tree_id),
        ],
    }
}

/// Single commit-range batch of Spanner mutations paired with the slice indices into the input
/// `PreparedCommitMutation` slice that it inserts.
pub struct CommitMutationGroup {
    pub commit_range: std::ops::Range<usize>,
    pub chunks: Vec<Vec<Mutation>>,
}

/// Given a slice of candidate commits from a chunk whose `Insert` on `CcCommits` hit
/// `AlreadyExists`, compares them against existing `(commit_id -> (change_id, data))` rows read
/// from `CcCommits`:
/// - Returns `Err(StoreError::AlreadyExists(_))` if any existing commit has differing
///   `(change_id, data)`.
/// - Otherwise returns the indices (into `candidates`) of commits not yet present in `existing`
///   so the caller commits only brand-new commits and increments `record_commit` strictly for
///   newly inserted rows.
pub fn filter_existing_commits_on_conflict(
    candidates: &[PreparedCommitMutation<'_>],
    existing: &HashMap<Vec<u8>, (Vec<u8>, Vec<u8>)>,
) -> StoreResult<Vec<usize>> {
    let mut remaining = Vec::with_capacity(candidates.len());
    for (idx, c) in candidates.iter().enumerate() {
        if let Some((existing_change_id, existing_data)) = existing.get(c.object_id) {
            if existing_change_id.as_slice() != c.extras.change_id.as_slice()
                || existing_data.as_slice() != c.proto_data.as_slice()
            {
                return Err(StoreError::AlreadyExists(format!(
                    "commit extras mismatch for commit {}",
                    hex::encode(c.object_id)
                )));
            }
        } else {
            remaining.push(idx);
        }
    }
    Ok(remaining)
}

/// Chunks `commits` into commit-range mutation groups using `Insert` for `CcCommits` (9 cols,
/// ensuring cold-cache collisions fail fast with `AlreadyExists` instead of silently overwriting)
/// and `InsertOrUpdate` for `CcObjects` (7 cols), interleaved `CcCommitParents` (4 cols/parent),
/// and interleaved `CcCommitTrees` (3 cols/tree), strictly capped at `<= max_mutations` mutations
/// and `<= max_payload_bytes` estimated wire bytes per commit.
///
/// Guarantees parent `CcCommits` rows always precede their interleaved `CcCommitParents` and
/// `CcCommitTrees` children in the same `Commit` (or in Chunk 1 if an extreme commit exceeds
/// `max_mutations` by itself).
pub fn build_commit_mutation_groups(
    project_id: &str,
    commits: &[PreparedCommitMutation<'_>],
    max_mutations: usize,
    max_payload_bytes: usize,
) -> Vec<CommitMutationGroup> {
    if commits.is_empty() {
        return Vec::new();
    }
    let obj_cols = CC_OBJECTS_COLS.len();
    let commit_cols = CC_COMMITS_COLS.len();
    let parent_cols = CC_COMMIT_PARENTS_COLS.len();
    let tree_cols = CC_COMMIT_TREES_COLS.len();
    let base_muts = obj_cols + commit_cols;
    let effective_max_muts = max_mutations.max(base_muts);

    let mut groups: Vec<CommitMutationGroup> = Vec::new();
    let mut obj_rows: Vec<ListValue> = Vec::new();
    let mut commit_rows: Vec<ListValue> = Vec::new();
    let mut parent_rows: Vec<ListValue> = Vec::new();
    let mut tree_rows: Vec<ListValue> = Vec::new();
    let mut chunk_start: Option<usize> = None;
    let mut chunk_muts = 0usize;
    let mut chunk_bytes = 0usize;

    let flush = |groups: &mut Vec<CommitMutationGroup>,
                 obj_rows: &mut Vec<ListValue>,
                 commit_rows: &mut Vec<ListValue>,
                 parent_rows: &mut Vec<ListValue>,
                 tree_rows: &mut Vec<ListValue>,
                 chunk_start: &mut Option<usize>,
                 chunk_end: usize,
                 chunk_muts: &mut usize,
                 chunk_bytes: &mut usize| {
        let Some(start) = chunk_start.take() else {
            return;
        };
        if obj_rows.is_empty()
            && commit_rows.is_empty()
            && parent_rows.is_empty()
            && tree_rows.is_empty()
        {
            return;
        }
        let mut muts = Vec::with_capacity(4);
        if !obj_rows.is_empty() {
            muts.push(insert_or_update_mutation(
                "CcObjects",
                CC_OBJECTS_COLS,
                std::mem::take(obj_rows),
            ));
        }
        if !commit_rows.is_empty() {
            muts.push(insert_mutation(
                "CcCommits",
                CC_COMMITS_COLS,
                std::mem::take(commit_rows),
            ));
        }
        if !parent_rows.is_empty() {
            muts.push(insert_or_update_mutation(
                "CcCommitParents",
                CC_COMMIT_PARENTS_COLS,
                std::mem::take(parent_rows),
            ));
        }
        if !tree_rows.is_empty() {
            muts.push(insert_or_update_mutation(
                "CcCommitTrees",
                CC_COMMIT_TREES_COLS,
                std::mem::take(tree_rows),
            ));
        }
        groups.push(CommitMutationGroup {
            commit_range: start..chunk_end,
            chunks: vec![muts],
        });
        *chunk_muts = 0;
        *chunk_bytes = 0;
    };

    for (idx, c) in commits.iter().enumerate() {
        let total_muts = base_muts
            .saturating_add(c.parent_edges.len().saturating_mul(parent_cols))
            .saturating_add(c.tree_edges.len().saturating_mul(tree_cols));
        let est_bytes =
            (c.git_commit_bytes.len().saturating_add(c.proto_data.len())).saturating_mul(4) / 3
                + c.parent_edges.len().saturating_mul(80)
                + c.tree_edges.len().saturating_mul(64)
                + 256;

        if total_muts <= effective_max_muts {
            if !commit_rows.is_empty()
                && (chunk_muts + total_muts > effective_max_muts
                    || chunk_bytes.saturating_add(est_bytes) > max_payload_bytes)
            {
                flush(
                    &mut groups,
                    &mut obj_rows,
                    &mut commit_rows,
                    &mut parent_rows,
                    &mut tree_rows,
                    &mut chunk_start,
                    idx,
                    &mut chunk_muts,
                    &mut chunk_bytes,
                );
            }
            if chunk_start.is_none() {
                chunk_start = Some(idx);
            }
            obj_rows.push(encode_commit_object_row(
                project_id,
                c.object_id,
                c.git_commit_bytes,
            ));
            commit_rows.push(encode_commit_node_row(project_id, c));
            for (parent_id, parent_order) in &c.parent_edges {
                parent_rows.push(encode_commit_parent_row(
                    project_id,
                    c.object_id,
                    parent_id,
                    *parent_order,
                ));
            }
            for tree_id in &c.tree_edges {
                tree_rows.push(encode_commit_tree_row(project_id, c.object_id, tree_id));
            }
            chunk_muts += total_muts;
            chunk_bytes = chunk_bytes.saturating_add(est_bytes);
        } else {
            flush(
                &mut groups,
                &mut obj_rows,
                &mut commit_rows,
                &mut parent_rows,
                &mut tree_rows,
                &mut chunk_start,
                idx,
                &mut chunk_muts,
                &mut chunk_bytes,
            );
            let mut rem = effective_max_muts.saturating_sub(base_muts);
            let p_first = (rem / parent_cols).min(c.parent_edges.len());
            rem = rem.saturating_sub(p_first * parent_cols);
            let t_first = (rem / tree_cols).min(c.tree_edges.len());

            let mut first_muts = vec![
                insert_or_update_mutation(
                    "CcObjects",
                    CC_OBJECTS_COLS,
                    vec![encode_commit_object_row(
                        project_id,
                        c.object_id,
                        c.git_commit_bytes,
                    )],
                ),
                insert_mutation(
                    "CcCommits",
                    CC_COMMITS_COLS,
                    vec![encode_commit_node_row(project_id, c)],
                ),
            ];
            if p_first > 0 {
                first_muts.push(insert_or_update_mutation(
                    "CcCommitParents",
                    CC_COMMIT_PARENTS_COLS,
                    c.parent_edges[..p_first]
                        .iter()
                        .map(|(pid, ord)| {
                            encode_commit_parent_row(project_id, c.object_id, pid, *ord)
                        })
                        .collect(),
                ));
            }
            if t_first > 0 {
                first_muts.push(insert_or_update_mutation(
                    "CcCommitTrees",
                    CC_COMMIT_TREES_COLS,
                    c.tree_edges[..t_first]
                        .iter()
                        .map(|tid| encode_commit_tree_row(project_id, c.object_id, tid))
                        .collect(),
                ));
            }
            let mut mega_chunks = vec![first_muts];

            let p_cap = (effective_max_muts / parent_cols).max(1);
            for slice in c.parent_edges[p_first..].chunks(p_cap) {
                mega_chunks.push(vec![insert_or_update_mutation(
                    "CcCommitParents",
                    CC_COMMIT_PARENTS_COLS,
                    slice
                        .iter()
                        .map(|(pid, ord)| {
                            encode_commit_parent_row(project_id, c.object_id, pid, *ord)
                        })
                        .collect(),
                )]);
            }
            let t_cap = (effective_max_muts / tree_cols).max(1);
            for slice in c.tree_edges[t_first..].chunks(t_cap) {
                mega_chunks.push(vec![insert_or_update_mutation(
                    "CcCommitTrees",
                    CC_COMMIT_TREES_COLS,
                    slice
                        .iter()
                        .map(|tid| encode_commit_tree_row(project_id, c.object_id, tid))
                        .collect(),
                )]);
            }
            groups.push(CommitMutationGroup {
                commit_range: idx..idx + 1,
                chunks: mega_chunks,
            });
        }
    }

    flush(
        &mut groups,
        &mut obj_rows,
        &mut commit_rows,
        &mut parent_rows,
        &mut tree_rows,
        &mut chunk_start,
        commits.len(),
        &mut chunk_muts,
        &mut chunk_bytes,
    );
    groups
}

/// Flattened view of [`build_commit_mutation_groups`] returning each Spanner `Commit` mutation
/// chunk in parent-before-child order.
pub fn build_commit_mutation_chunks(
    project_id: &str,
    commits: &[PreparedCommitMutation<'_>],
    max_mutations: usize,
    max_payload_bytes: usize,
) -> Vec<Vec<Mutation>> {
    build_commit_mutation_groups(project_id, commits, max_mutations, max_payload_bytes)
        .into_iter()
        .flat_map(|g| g.chunks)
        .collect()
}

// ---------------------------------------------------------------------------
// ISO GQL Query Builders
// ---------------------------------------------------------------------------

pub fn gql_commit_ancestors(graph_name: &str, max_depth: usize) -> StoreResult<String> {
    validate_graph_name(graph_name)?;
    let depth = max_depth.clamp(1, 64);
    Ok(format!(
        "GRAPH {graph_name} \
         MATCH (c:Commit {{project_id: @p, commit_id: @c}})-[:PARENT_OF]->{{1,{depth}}}(anc:Commit) \
         RETURN DISTINCT anc.commit_id, anc.change_id"
    ))
}

pub fn gql_tree_objects(graph_name: &str, max_depth: usize) -> StoreResult<String> {
    validate_graph_name(graph_name)?;
    let depth = max_depth.clamp(1, 16);
    Ok(format!(
        "GRAPH {graph_name} \
         MATCH (t:GitObject {{project_id: @p, object_id: @t}})-[:CONTAINS_ENTRY]->{{1,{depth}}}(o:GitObject) \
         RETURN DISTINCT o.object_id"
    ))
}

pub fn gql_commit_parents(graph_name: &str) -> StoreResult<String> {
    validate_graph_name(graph_name)?;
    Ok(format!(
        "GRAPH {graph_name} \
         MATCH (c:Commit {{project_id: @p, commit_id: @c}})-[e:PARENT_OF]->(p:Commit) \
         RETURN p.commit_id AS parent_commit_id, e.parent_order AS parent_order \
         ORDER BY parent_order ASC"
    ))
}

pub fn gql_reachable_operations(graph_name: &str) -> StoreResult<String> {
    validate_graph_name(graph_name)?;
    Ok(format!(
        "GRAPH {graph_name} \
         MATCH (r:Repo {{repo_key: @rk}})-[:HAS_OP_HEAD]->(h:Operation)-[:OP_PARENT_OF]->{{0,64}}(op:Operation) \
         RETURN DISTINCT op.op_id"
    ))
}

pub fn gql_workspace_reachable_objects(graph_name: &str) -> StoreResult<String> {
    validate_graph_name(graph_name)?;
    Ok(format!(
        "GRAPH {graph_name} \
         MATCH (w:Workspace {{workspace_id: @ws}})-[:CHECKED_OUT_COMMIT]->(c:Commit)-[:HAS_ROOT_TREE]->(t:GitObject)-[:CONTAINS_ENTRY]->{{1,16}}(o:GitObject) \
         RETURN DISTINCT o.object_id, o.kind"
    ))
}

pub fn gql_list_projects_for_owner(graph_name: &str) -> StoreResult<String> {
    validate_graph_name(graph_name)?;
    Ok(format!(
        "GRAPH {graph_name} \
         MATCH (w:Workspace {{owner_sub: @sub}})-[:WORKSPACE_IN_REPO]->(r:Repo)-[:BELONGS_TO_PROJECT]->(p:Project) \
         RETURN DISTINCT p.project_id"
    ))
}

pub fn gql_count_query(graph_name: &str, pattern: &str, var: &str) -> StoreResult<String> {
    validate_graph_name(graph_name)?;
    Ok(format!(
        "GRAPH {graph_name} MATCH {pattern} RETURN COUNT({var}) AS cnt"
    ))
}

// ---------------------------------------------------------------------------
// Spanner v1 Wire Value Encoding & Decoding (google.spanner.v1.TypeCode)
// ---------------------------------------------------------------------------

fn spanner_type(code: TypeCode) -> Type {
    Type {
        code: code as i32,
        ..Default::default()
    }
}

fn spanner_array_type(elem: TypeCode) -> Type {
    Type {
        code: TypeCode::Array as i32,
        array_element_type: Some(Box::new(spanner_type(elem))),
        ..Default::default()
    }
}

pub fn encode_null() -> ProtoValue {
    ProtoValue {
        kind: Some(value::Kind::NullValue(0)),
    }
}

pub fn encode_bool(v: bool) -> ProtoValue {
    ProtoValue {
        kind: Some(value::Kind::BoolValue(v)),
    }
}

/// Spanner `INT64` values are encoded as decimal `StringValue`s.
pub fn encode_i64(v: i64) -> ProtoValue {
    ProtoValue {
        kind: Some(value::Kind::StringValue(v.to_string())),
    }
}

pub fn encode_string(v: &str) -> ProtoValue {
    ProtoValue {
        kind: Some(value::Kind::StringValue(v.to_string())),
    }
}

/// Spanner `BYTES` values are encoded as RFC 4648 section 4 standard base64 `StringValue`s.
pub fn encode_bytes(v: &[u8]) -> ProtoValue {
    ProtoValue {
        kind: Some(value::Kind::StringValue(BASE64_STANDARD.encode(v))),
    }
}

/// Spanner `TIMESTAMP` values are encoded as RFC 3339 UTC `"Z"` `StringValue`s.
pub fn encode_timestamp(dt: DateTime<Utc>) -> ProtoValue {
    ProtoValue {
        kind: Some(value::Kind::StringValue(
            dt.to_rfc3339_opts(SecondsFormat::Nanos, true),
        )),
    }
}

pub fn decode_is_null(v: &ProtoValue) -> bool {
    matches!(v.kind, None | Some(value::Kind::NullValue(_)))
}

pub fn decode_string(v: &ProtoValue) -> StoreResult<String> {
    match &v.kind {
        Some(value::Kind::StringValue(s)) => Ok(s.clone()),
        other => Err(StoreError::Internal(format!(
            "expected Spanner STRING value, got {other:?}"
        ))),
    }
}

pub fn decode_opt_string(v: &ProtoValue) -> StoreResult<Option<String>> {
    if decode_is_null(v) {
        return Ok(None);
    }
    decode_string(v).map(Some)
}

pub fn decode_bytes(v: &ProtoValue) -> StoreResult<Vec<u8>> {
    let b64 = decode_string(v)?;
    BASE64_STANDARD
        .decode(b64.as_bytes())
        .map_err(|e| StoreError::Internal(format!("decode Spanner BYTES base64: {e}")))
}

pub fn decode_opt_bytes(v: &ProtoValue) -> StoreResult<Option<Vec<u8>>> {
    if decode_is_null(v) {
        return Ok(None);
    }
    decode_bytes(v).map(Some)
}

pub fn decode_i64(v: &ProtoValue) -> StoreResult<i64> {
    match &v.kind {
        Some(value::Kind::StringValue(s)) => s
            .parse::<i64>()
            .map_err(|e| StoreError::Internal(format!("decode Spanner INT64 {s:?}: {e}"))),
        Some(value::Kind::NumberValue(n)) if n.is_finite() && n.fract() == 0.0 => Ok(*n as i64),
        other => Err(StoreError::Internal(format!(
            "expected Spanner INT64 value, got {other:?}"
        ))),
    }
}

pub fn decode_opt_i64(v: &ProtoValue) -> StoreResult<Option<i64>> {
    if decode_is_null(v) {
        return Ok(None);
    }
    decode_i64(v).map(Some)
}

pub fn decode_bool(v: &ProtoValue) -> StoreResult<bool> {
    match &v.kind {
        Some(value::Kind::BoolValue(b)) => Ok(*b),
        other => Err(StoreError::Internal(format!(
            "expected Spanner BOOL value, got {other:?}"
        ))),
    }
}

pub fn decode_timestamp_ms(v: &ProtoValue) -> StoreResult<i64> {
    let raw = decode_string(v)?;
    let dt = DateTime::parse_from_rfc3339(&raw)
        .map_err(|e| StoreError::Internal(format!("decode Spanner TIMESTAMP {raw:?}: {e}")))?;
    Ok(dt.with_timezone(&Utc).timestamp_millis())
}

fn ms_to_utc(ms: i64) -> DateTime<Utc> {
    DateTime::<Utc>::from_timestamp_millis(ms).unwrap_or_else(Utc::now)
}

/// Typed Spanner SQL / GQL parameter bag mapping `@name` -> `(google.protobuf.Value, Type)`.
#[derive(Clone, Debug, Default)]
pub struct ParamMap {
    fields: BTreeMap<String, ProtoValue>,
    types: HashMap<String, Type>,
}

impl ParamMap {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_string(mut self, name: &str, val: &str) -> Self {
        self.fields.insert(name.to_string(), encode_string(val));
        self.types
            .insert(name.to_string(), spanner_type(TypeCode::String));
        self
    }

    pub fn with_opt_string(mut self, name: &str, val: Option<&str>) -> Self {
        let encoded = match val {
            Some(s) => encode_string(s),
            None => encode_null(),
        };
        self.fields.insert(name.to_string(), encoded);
        self.types
            .insert(name.to_string(), spanner_type(TypeCode::String));
        self
    }

    pub fn with_bytes(mut self, name: &str, val: &[u8]) -> Self {
        self.fields.insert(name.to_string(), encode_bytes(val));
        self.types
            .insert(name.to_string(), spanner_type(TypeCode::Bytes));
        self
    }

    pub fn with_opt_bytes(mut self, name: &str, val: Option<&[u8]>) -> Self {
        let encoded = match val {
            Some(b) => encode_bytes(b),
            None => encode_null(),
        };
        self.fields.insert(name.to_string(), encoded);
        self.types
            .insert(name.to_string(), spanner_type(TypeCode::Bytes));
        self
    }

    pub fn with_i64(mut self, name: &str, val: i64) -> Self {
        self.fields.insert(name.to_string(), encode_i64(val));
        self.types
            .insert(name.to_string(), spanner_type(TypeCode::Int64));
        self
    }

    pub fn with_bool(mut self, name: &str, val: bool) -> Self {
        self.fields.insert(name.to_string(), encode_bool(val));
        self.types
            .insert(name.to_string(), spanner_type(TypeCode::Bool));
        self
    }

    pub fn with_timestamp(mut self, name: &str, dt: DateTime<Utc>) -> Self {
        self.fields.insert(name.to_string(), encode_timestamp(dt));
        self.types
            .insert(name.to_string(), spanner_type(TypeCode::Timestamp));
        self
    }

    pub fn with_bytes_array(mut self, name: &str, vals: &[&[u8]]) -> Self {
        let list = ListValue {
            values: vals.iter().copied().map(encode_bytes).collect(),
        };
        self.fields.insert(
            name.to_string(),
            ProtoValue {
                kind: Some(value::Kind::ListValue(list)),
            },
        );
        self.types
            .insert(name.to_string(), spanner_array_type(TypeCode::Bytes));
        self
    }

    pub fn into_proto(self) -> (Option<ProtoStruct>, HashMap<String, Type>) {
        if self.fields.is_empty() {
            (None, self.types)
        } else {
            (
                Some(ProtoStruct {
                    fields: self.fields,
                }),
                self.types,
            )
        }
    }
}

/// Borrowed view over a single decoded Spanner result row.
#[derive(Clone, Copy, Debug)]
pub struct RowView<'a> {
    values: &'a [ProtoValue],
}

impl<'a> RowView<'a> {
    pub fn new(values: &'a [ProtoValue]) -> Self {
        Self { values }
    }

    fn col(&self, idx: usize) -> StoreResult<&'a ProtoValue> {
        self.values.get(idx).ok_or_else(|| {
            StoreError::Internal(format!(
                "Spanner result row column index {idx} out of bounds (len={})",
                self.values.len()
            ))
        })
    }

    pub fn get_string(&self, idx: usize) -> StoreResult<String> {
        decode_string(self.col(idx)?)
    }

    pub fn get_opt_string(&self, idx: usize) -> StoreResult<Option<String>> {
        decode_opt_string(self.col(idx)?)
    }

    pub fn get_bytes(&self, idx: usize) -> StoreResult<Vec<u8>> {
        decode_bytes(self.col(idx)?)
    }

    pub fn get_opt_bytes(&self, idx: usize) -> StoreResult<Option<Vec<u8>>> {
        decode_opt_bytes(self.col(idx)?)
    }

    pub fn get_i64(&self, idx: usize) -> StoreResult<i64> {
        decode_i64(self.col(idx)?)
    }

    pub fn get_opt_i64(&self, idx: usize) -> StoreResult<Option<i64>> {
        decode_opt_i64(self.col(idx)?)
    }

    pub fn get_bool(&self, idx: usize) -> StoreResult<bool> {
        decode_bool(self.col(idx)?)
    }

    pub fn get_timestamp_ms(&self, idx: usize) -> StoreResult<i64> {
        decode_timestamp_ms(self.col(idx)?)
    }
}

/// Merges two chunked `google.protobuf.Value` fragments per `PartialResultSet` specification.
pub fn merge_chunked_value(left: &mut ProtoValue, right: ProtoValue) -> StoreResult<()> {
    match (&mut left.kind, right.kind) {
        (Some(value::Kind::StringValue(l)), Some(value::Kind::StringValue(r))) => {
            l.push_str(&r);
            Ok(())
        }
        (Some(value::Kind::ListValue(l)), Some(value::Kind::ListValue(mut r))) => {
            if !r.values.is_empty() {
                if let Some(last) = l.values.last_mut() {
                    let can_merge = matches!(
                        (&last.kind, &r.values[0].kind),
                        (
                            Some(value::Kind::StringValue(_)),
                            Some(value::Kind::StringValue(_))
                        ) | (
                            Some(value::Kind::ListValue(_)),
                            Some(value::Kind::ListValue(_))
                        ) | (
                            Some(value::Kind::StructValue(_)),
                            Some(value::Kind::StructValue(_))
                        )
                    );
                    if can_merge {
                        let first_r = r.values.remove(0);
                        merge_chunked_value(last, first_r)?;
                    }
                }
                l.values.extend(r.values);
            }
            Ok(())
        }
        (Some(value::Kind::StructValue(l)), Some(value::Kind::StructValue(r))) => {
            for (k, rv) in r.fields {
                if let Some(lv) = l.fields.get_mut(&k) {
                    merge_chunked_value(lv, rv)?;
                } else {
                    l.fields.insert(k, rv);
                }
            }
            Ok(())
        }
        (l, r) => Err(StoreError::Internal(format!(
            "cannot merge incompatible Spanner chunked values: left={l:?}, right={r:?}"
        ))),
    }
}

/// Reassembles a stream of `PartialResultSet` messages (including chunked values across frame
/// boundaries) into a complete `ResultSet`.
#[derive(Default, Debug)]
pub struct StreamingResultAssembler {
    metadata: Option<ResultSetMetadata>,
    stats: Option<ResultSetStats>,
    precommit_token: Option<MultiplexedSessionPrecommitToken>,
    col_count: usize,
    pending_chunk: Option<ProtoValue>,
    current_row: Vec<ProtoValue>,
    rows: Vec<ListValue>,
}

impl StreamingResultAssembler {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, part: PartialResultSet) -> StoreResult<()> {
        if let Some(meta) = part.metadata {
            if let Some(ref rt) = meta.row_type {
                self.col_count = rt.fields.len();
            }
            if let Some(ref tx) = meta.transaction {
                update_precommit_token(&mut self.precommit_token, tx.precommit_token.as_ref());
            }
            if self.metadata.is_none() {
                self.metadata = Some(meta);
            }
        }
        update_precommit_token(&mut self.precommit_token, part.precommit_token.as_ref());
        if let Some(stats) = part.stats {
            self.stats = Some(stats);
        }

        let mut iter = part.values.into_iter().peekable();
        if let Some(mut pending) = self.pending_chunk.take() {
            if let Some(first) = iter.next() {
                merge_chunked_value(&mut pending, first)?;
                if part.chunked_value && iter.peek().is_none() {
                    self.pending_chunk = Some(pending);
                    return Ok(());
                }
                self.push_complete_value(pending)?;
            } else {
                self.pending_chunk = Some(pending);
                return Ok(());
            }
        }

        while let Some(val) = iter.next() {
            if part.chunked_value && iter.peek().is_none() {
                self.pending_chunk = Some(val);
            } else {
                self.push_complete_value(val)?;
            }
        }
        Ok(())
    }

    fn push_complete_value(&mut self, val: ProtoValue) -> StoreResult<()> {
        if self.col_count == 0 {
            return Err(StoreError::Internal(
                "Spanner PartialResultSet contained values before row_type metadata".into(),
            ));
        }
        self.current_row.push(val);
        if self.current_row.len() == self.col_count {
            let completed = std::mem::take(&mut self.current_row);
            self.rows.push(ListValue { values: completed });
        }
        Ok(())
    }

    pub fn finish(mut self) -> StoreResult<ResultSet> {
        if let Some(pending) = self.pending_chunk.take() {
            self.push_complete_value(pending)?;
        }
        if !self.current_row.is_empty() {
            return Err(StoreError::Internal(format!(
                "Spanner streaming result ended mid-row ({} of {} columns)",
                self.current_row.len(),
                self.col_count
            )));
        }
        Ok(ResultSet {
            metadata: self.metadata,
            rows: self.rows,
            stats: self.stats,
            precommit_token: self.precommit_token,
        })
    }
}

/// Retains the multiplexed-session precommit token with the highest `seq_num`.
pub fn update_precommit_token(
    current: &mut Option<MultiplexedSessionPrecommitToken>,
    candidate: Option<&MultiplexedSessionPrecommitToken>,
) {
    let Some(cand) = candidate else {
        return;
    };
    if cand.precommit_token.is_empty() {
        return;
    }
    let replace = match current.as_ref() {
        None => true,
        Some(existing) => cand.seq_num >= existing.seq_num,
    };
    if replace {
        *current = Some(cand.clone());
    }
}

fn extract_row_count(stats: Option<&ResultSetStats>) -> i64 {
    match stats.and_then(|s| s.row_count.as_ref()) {
        Some(result_set_stats::RowCount::RowCountExact(n)) => *n,
        Some(result_set_stats::RowCount::RowCountLowerBound(n)) => *n,
        None => 0,
    }
}

fn tonic_code_to_store_err(code: tonic::Code, msg: String) -> StoreError {
    match code {
        tonic::Code::NotFound => StoreError::NotFound(msg),
        tonic::Code::InvalidArgument => StoreError::InvalidArgument(msg),
        tonic::Code::FailedPrecondition => StoreError::FailedPrecondition(msg),
        tonic::Code::AlreadyExists => StoreError::AlreadyExists(msg),
        tonic::Code::ResourceExhausted => StoreError::ResourceExhausted(msg),
        tonic::Code::PermissionDenied => StoreError::PermissionDenied(msg),
        tonic::Code::Unauthenticated => StoreError::Unauthenticated(msg),
        tonic::Code::DeadlineExceeded => StoreError::DeadlineExceeded(msg),
        tonic::Code::Aborted => StoreError::SerializationConflict(msg),
        _ => StoreError::Internal(format!("spanner rpc error ({code:?}): {msg}")),
    }
}

fn is_session_not_found(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::NotFound
        && status.message().to_ascii_lowercase().contains("session")
}

fn retry_backoff(retry_index: usize) -> Duration {
    let cap_ms = 8u64.saturating_mul(1u64 << retry_index.min(6));
    let jitter_ms = {
        let mut rng = rand::thread_rng();
        rng.gen_range(1..=cap_ms)
    };
    Duration::from_millis(jitter_ms)
}

#[derive(Debug)]
enum TxExecError {
    Aborted(String),
    SessionExpired,
    Domain(StoreError),
}

impl From<StoreError> for TxExecError {
    fn from(err: StoreError) -> Self {
        Self::Domain(err)
    }
}

impl From<tonic::Status> for TxExecError {
    fn from(status: tonic::Status) -> Self {
        if status.code() == tonic::Code::Aborted {
            Self::Aborted(status.message().to_string())
        } else if is_session_not_found(&status) {
            Self::SessionExpired
        } else {
            Self::Domain(tonic_code_to_store_err(
                status.code(),
                status.message().to_string(),
            ))
        }
    }
}

// ---------------------------------------------------------------------------
// Direct google.spanner.v1 + DatabaseAdmin + Longrunning gRPC Client
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct SpannerGrpcClient {
    channel: Channel,
    config: SpannerGraphConfig,
    session_cache: Arc<AsyncMutex<Option<(String, Instant)>>>,
    metrics: Arc<MetricsRegistry>,
    tx_retries: Arc<AtomicU64>,
}

impl SpannerGrpcClient {
    pub fn connect_lazy(
        config: SpannerGraphConfig,
        metrics: Arc<MetricsRegistry>,
    ) -> StoreResult<Self> {
        let mut ep = Endpoint::from_shared(config.endpoint.clone())
            .map_err(|e| StoreError::InvalidArgument(format!("invalid Spanner endpoint: {e}")))?
            .connect_timeout(SPANNER_CONNECT_TIMEOUT)
            .tcp_nodelay(true)
            .http2_keep_alive_interval(Duration::from_secs(30))
            .keep_alive_timeout(Duration::from_secs(10))
            .keep_alive_while_idle(true);

        if config.endpoint.starts_with("https://") {
            let _ = rustls::crypto::ring::default_provider().install_default();
            ep = ep
                .tls_config(ClientTlsConfig::new().with_enabled_roots())
                .map_err(|e| StoreError::Internal(format!("configure Spanner TLS: {e}")))?;
        }

        let channel = ep.connect_lazy();
        Ok(Self {
            channel,
            config,
            session_cache: Arc::new(AsyncMutex::new(None)),
            metrics,
            tx_retries: Arc::new(AtomicU64::new(0)),
        })
    }

    pub fn config(&self) -> &SpannerGraphConfig {
        &self.config
    }

    pub fn tx_retries(&self) -> u64 {
        self.tx_retries.load(Ordering::Relaxed)
    }

    fn record_tx_retry(&self) {
        self.tx_retries.fetch_add(1, Ordering::Relaxed);
        self.metrics.record_sql_tx_retry();
    }

    fn spanner_stub(&self) -> SpannerClient<Channel> {
        SpannerClient::new(self.channel.clone())
            .max_decoding_message_size(SPANNER_GRPC_MAX_MESSAGE_BYTES)
            .max_encoding_message_size(SPANNER_GRPC_MAX_MESSAGE_BYTES)
    }

    fn admin_stub(&self) -> DatabaseAdminClient<Channel> {
        DatabaseAdminClient::new(self.channel.clone())
            .max_decoding_message_size(SPANNER_GRPC_MAX_MESSAGE_BYTES)
            .max_encoding_message_size(SPANNER_GRPC_MAX_MESSAGE_BYTES)
    }

    fn ops_stub(&self) -> OperationsClient<Channel> {
        OperationsClient::new(self.channel.clone())
            .max_decoding_message_size(SPANNER_GRPC_MAX_MESSAGE_BYTES)
            .max_encoding_message_size(SPANNER_GRPC_MAX_MESSAGE_BYTES)
    }

    fn tagged_request<T>(&self, msg: T) -> tonic::Request<T> {
        let mut req = tonic::Request::new(msg);
        if let Ok(val) = self.config.database.parse::<MetadataValue<Ascii>>() {
            req.metadata_mut()
                .insert("google-cloud-resource-prefix", val);
        }
        req
    }

    /// Acquires (or reuses) a multiplexed Spanner session (`session.multiplexed = true`).
    pub async fn get_or_create_multiplexed_session(&self) -> StoreResult<String> {
        let mut guard = self.session_cache.lock().await;
        if let Some(name) = guard
            .as_ref()
            .filter(|(_, created)| created.elapsed() < SPANNER_SESSION_REFRESH_INTERVAL)
            .map(|(name, _)| name.clone())
        {
            return Ok(name);
        }
        let mut stub = self.spanner_stub();
        let req = self.tagged_request(CreateSessionRequest {
            database: self.config.database.clone(),
            session: Some(Session {
                multiplexed: true,
                ..Default::default()
            }),
        });
        let session = stub
            .create_session(req)
            .await
            .map_err(|s| tonic_code_to_store_err(s.code(), s.message().to_string()))?
            .into_inner();
        if session.name.is_empty() {
            return Err(StoreError::Internal(
                "Spanner CreateSession returned empty session name".into(),
            ));
        }
        *guard = Some((session.name.clone(), Instant::now()));
        Ok(session.name)
    }

    pub async fn invalidate_session(&self, expired: &str) {
        let mut guard = self.session_cache.lock().await;
        if guard.as_ref().is_some_and(|(name, _)| name == expired) {
            *guard = None;
        }
    }

    pub async fn get_session(&self, name: &str) -> StoreResult<Session> {
        let mut stub = self.spanner_stub();
        let req = self.tagged_request(GetSessionRequest {
            name: name.to_string(),
        });
        stub.get_session(req)
            .await
            .map(|r| r.into_inner())
            .map_err(|s| tonic_code_to_store_err(s.code(), s.message().to_string()))
    }

    pub async fn delete_session(&self, name: &str) -> StoreResult<()> {
        let mut stub = self.spanner_stub();
        let req = self.tagged_request(DeleteSessionRequest {
            name: name.to_string(),
        });
        stub.delete_session(req)
            .await
            .map(|_| ())
            .map_err(|s| tonic_code_to_store_err(s.code(), s.message().to_string()))
    }

    pub async fn begin_transaction(
        &self,
        previous_tx_id: Option<&[u8]>,
    ) -> StoreResult<Transaction> {
        let session = self.get_or_create_multiplexed_session().await?;
        let mut stub = self.spanner_stub();
        let req = self.tagged_request(BeginTransactionRequest {
            session,
            options: Some(TransactionOptions {
                mode: Some(transaction_options::Mode::ReadWrite(
                    transaction_options::ReadWrite {
                        read_lock_mode: transaction_options::read_write::ReadLockMode::Unspecified
                            as i32,
                        multiplexed_session_previous_transaction_id: previous_tx_id
                            .map(|b| b.to_vec())
                            .unwrap_or_default(),
                    },
                )),
                exclude_txn_from_change_streams: false,
                isolation_level: transaction_options::IsolationLevel::Serializable as i32,
            }),
            ..Default::default()
        });
        stub.begin_transaction(req)
            .await
            .map(|r| r.into_inner())
            .map_err(|s| tonic_code_to_store_err(s.code(), s.message().to_string()))
    }

    async fn begin_transaction_with_key(
        &self,
        session: &str,
        previous_tx_id: Option<&[u8]>,
        mutation_key: Option<Mutation>,
    ) -> Result<Transaction, TxExecError> {
        let mut stub = self.spanner_stub();
        let req = self.tagged_request(BeginTransactionRequest {
            session: session.to_string(),
            options: Some(TransactionOptions {
                mode: Some(transaction_options::Mode::ReadWrite(
                    transaction_options::ReadWrite {
                        read_lock_mode: transaction_options::read_write::ReadLockMode::Unspecified
                            as i32,
                        multiplexed_session_previous_transaction_id: previous_tx_id
                            .map(|b| b.to_vec())
                            .unwrap_or_default(),
                    },
                )),
                exclude_txn_from_change_streams: false,
                isolation_level: transaction_options::IsolationLevel::Serializable as i32,
            }),
            mutation_key,
            ..Default::default()
        });
        let tx = stub.begin_transaction(req).await?.into_inner();
        Ok(tx)
    }

    /// Applies DDL statements via `DatabaseAdmin.UpdateDatabaseDdl` and polls
    /// `google.longrunning.Operations.GetOperation` until completion.
    pub async fn update_database_ddl(&self, statements: Vec<String>) -> StoreResult<()> {
        if statements.is_empty() {
            return Ok(());
        }
        let mut admin = self.admin_stub();
        let req = self.tagged_request(UpdateDatabaseDdlRequest {
            database: self.config.database.clone(),
            statements,
            ..Default::default()
        });
        let op = admin
            .update_database_ddl(req)
            .await
            .map_err(|s| tonic_code_to_store_err(s.code(), s.message().to_string()))?
            .into_inner();
        self.wait_for_operation(&op.name, SPANNER_DDL_POLL_TIMEOUT)
            .await
    }

    pub async fn get_database_ddl(&self) -> StoreResult<Vec<String>> {
        let mut admin = self.admin_stub();
        let req = self.tagged_request(GetDatabaseDdlRequest {
            database: self.config.database.clone(),
        });
        let resp = admin
            .get_database_ddl(req)
            .await
            .map_err(|s| tonic_code_to_store_err(s.code(), s.message().to_string()))?
            .into_inner();
        Ok(resp.statements)
    }

    pub async fn wait_for_operation(&self, op_name: &str, timeout: Duration) -> StoreResult<()> {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut sleep_ms = 100u64;
        let mut ops = self.ops_stub();
        loop {
            let req = self.tagged_request(GetOperationRequest {
                name: op_name.to_string(),
            });
            let op = ops
                .get_operation(req)
                .await
                .map_err(|s| tonic_code_to_store_err(s.code(), s.message().to_string()))?
                .into_inner();
            if op.done {
                if let Some(operation::Result::Error(status)) = op.result {
                    let code = tonic::Code::from_i32(status.code);
                    return Err(tonic_code_to_store_err(code, status.message));
                }
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(StoreError::DeadlineExceeded(format!(
                    "timed out waiting for Spanner LRO {op_name:?}"
                )));
            }
            tokio::time::sleep(Duration::from_millis(sleep_ms)).await;
            sleep_ms = (sleep_ms * 2).min(2000);
        }
    }

    /// Executes a strong single-use read-only SQL or ISO GQL query via `ExecuteSql`.
    pub async fn query_strong(&self, sql: &str, params: ParamMap) -> StoreResult<ResultSet> {
        let (param_struct, param_types) = params.into_proto();
        for attempt in 0..2 {
            let session = self.get_or_create_multiplexed_session().await?;
            let mut stub = self.spanner_stub();
            let req = self.tagged_request(ExecuteSqlRequest {
                session: session.clone(),
                transaction: Some(TransactionSelector {
                    selector: Some(transaction_selector::Selector::SingleUse(
                        TransactionOptions {
                            mode: Some(transaction_options::Mode::ReadOnly(
                                transaction_options::ReadOnly {
                                    timestamp_bound: Some(
                                        transaction_options::read_only::TimestampBound::Strong(
                                            true,
                                        ),
                                    ),
                                    return_read_timestamp: false,
                                },
                            )),
                            ..Default::default()
                        },
                    )),
                }),
                sql: sql.to_string(),
                params: param_struct.clone(),
                param_types: param_types.clone(),
                ..Default::default()
            });
            match stub.execute_sql(req).await {
                Ok(resp) => return Ok(resp.into_inner()),
                Err(status) if attempt == 0 && is_session_not_found(&status) => {
                    self.invalidate_session(&session).await;
                }
                Err(status) => {
                    return Err(tonic_code_to_store_err(
                        status.code(),
                        status.message().to_string(),
                    ));
                }
            }
        }
        unreachable!()
    }

    /// Executes a strong single-use read-only SQL or ISO GQL query via `ExecuteStreamingSql`,
    /// merging `PartialResultSet` chunks cleanly for large result sets (> 10 MiB).
    pub async fn query_streaming_strong(
        &self,
        sql: &str,
        params: ParamMap,
    ) -> StoreResult<ResultSet> {
        let (param_struct, param_types) = params.into_proto();
        for attempt in 0..2 {
            let session = self.get_or_create_multiplexed_session().await?;
            let mut stub = self.spanner_stub();
            let req = self.tagged_request(ExecuteSqlRequest {
                session: session.clone(),
                transaction: Some(TransactionSelector {
                    selector: Some(transaction_selector::Selector::SingleUse(
                        TransactionOptions {
                            mode: Some(transaction_options::Mode::ReadOnly(
                                transaction_options::ReadOnly {
                                    timestamp_bound: Some(
                                        transaction_options::read_only::TimestampBound::Strong(
                                            true,
                                        ),
                                    ),
                                    return_read_timestamp: false,
                                },
                            )),
                            ..Default::default()
                        },
                    )),
                }),
                sql: sql.to_string(),
                params: param_struct.clone(),
                param_types: param_types.clone(),
                ..Default::default()
            });
            match stub.execute_streaming_sql(req).await {
                Ok(resp) => {
                    let mut stream = resp.into_inner();
                    let mut assembler = StreamingResultAssembler::new();
                    let mut expired = false;
                    while let Some(chunk_res) = stream.message().await.transpose() {
                        match chunk_res {
                            Ok(part) => assembler.push(part)?,
                            Err(status) if attempt == 0 && is_session_not_found(&status) => {
                                self.invalidate_session(&session).await;
                                expired = true;
                                break;
                            }
                            Err(status) => {
                                return Err(tonic_code_to_store_err(
                                    status.code(),
                                    status.message().to_string(),
                                ));
                            }
                        }
                    }
                    if expired {
                        continue;
                    }
                    return assembler.finish();
                }
                Err(status) if attempt == 0 && is_session_not_found(&status) => {
                    self.invalidate_session(&session).await;
                }
                Err(status) => {
                    return Err(tonic_code_to_store_err(
                        status.code(),
                        status.message().to_string(),
                    ));
                }
            }
        }
        unreachable!()
    }

    async fn new_rw_tx(&self, previous_tx_id: Option<&[u8]>) -> StoreResult<SpannerRwTx> {
        let session = self.get_or_create_multiplexed_session().await?;
        Ok(SpannerRwTx {
            client: self.clone(),
            session,
            tx_id: None,
            previous_tx_id: previous_tx_id.map(|b| b.to_vec()),
            precommit_token: None,
            seqno: 0,
            committed: false,
        })
    }
}

/// Active read-write transaction on a Spanner multiplexed session, automatically tracking
/// transaction ID, monotonic DML `seqno`, and highest-sequence `MultiplexedSessionPrecommitToken`.
struct SpannerRwTx {
    client: SpannerGrpcClient,
    session: String,
    tx_id: Option<Vec<u8>>,
    previous_tx_id: Option<Vec<u8>>,
    precommit_token: Option<MultiplexedSessionPrecommitToken>,
    seqno: i64,
    committed: bool,
}

impl SpannerRwTx {
    fn selector(&self) -> TransactionSelector {
        match &self.tx_id {
            Some(id) => TransactionSelector {
                selector: Some(transaction_selector::Selector::Id(id.clone())),
            },
            None => TransactionSelector {
                selector: Some(transaction_selector::Selector::Begin(self.rw_options())),
            },
        }
    }

    fn rw_options(&self) -> TransactionOptions {
        TransactionOptions {
            mode: Some(transaction_options::Mode::ReadWrite(
                transaction_options::ReadWrite {
                    read_lock_mode: transaction_options::read_write::ReadLockMode::Unspecified
                        as i32,
                    multiplexed_session_previous_transaction_id: self
                        .previous_tx_id
                        .clone()
                        .unwrap_or_default(),
                },
            )),
            exclude_txn_from_change_streams: false,
            isolation_level: transaction_options::IsolationLevel::Serializable as i32,
        }
    }

    fn absorb_result_set_tx(&mut self, rs: &ResultSet) {
        if let Some(tx) = rs.metadata.as_ref().and_then(|m| m.transaction.as_ref()) {
            if self.tx_id.is_none() && !tx.id.is_empty() {
                self.tx_id = Some(tx.id.clone());
            }
            update_precommit_token(&mut self.precommit_token, tx.precommit_token.as_ref());
        }
        update_precommit_token(&mut self.precommit_token, rs.precommit_token.as_ref());
    }

    async fn query(&mut self, sql: &str, params: ParamMap) -> Result<ResultSet, TxExecError> {
        let (param_struct, param_types) = params.into_proto();
        let mut stub = self.client.spanner_stub();
        let req = self.client.tagged_request(ExecuteSqlRequest {
            session: self.session.clone(),
            transaction: Some(self.selector()),
            sql: sql.to_string(),
            params: param_struct,
            param_types,
            ..Default::default()
        });
        let rs = stub.execute_sql(req).await?.into_inner();
        self.absorb_result_set_tx(&rs);
        Ok(rs)
    }

    async fn dml(&mut self, sql: &str, params: ParamMap) -> Result<i64, TxExecError> {
        self.seqno += 1;
        let (param_struct, param_types) = params.into_proto();
        let mut stub = self.client.spanner_stub();
        let req = self.client.tagged_request(ExecuteSqlRequest {
            session: self.session.clone(),
            transaction: Some(self.selector()),
            sql: sql.to_string(),
            params: param_struct,
            param_types,
            seqno: self.seqno,
            ..Default::default()
        });
        let rs = stub.execute_sql(req).await?.into_inner();
        self.absorb_result_set_tx(&rs);
        Ok(extract_row_count(rs.stats.as_ref()))
    }

    async fn batch_dml(
        &mut self,
        stmts: Vec<execute_batch_dml_request::Statement>,
    ) -> Result<Vec<i64>, TxExecError> {
        if stmts.is_empty() {
            return Ok(Vec::new());
        }
        self.seqno += 1;
        let mut stub = self.client.spanner_stub();
        let req = self.client.tagged_request(ExecuteBatchDmlRequest {
            session: self.session.clone(),
            transaction: Some(self.selector()),
            statements: stmts,
            seqno: self.seqno,
            ..Default::default()
        });
        let resp = stub.execute_batch_dml(req).await?.into_inner();
        for rs in &resp.result_sets {
            self.absorb_result_set_tx(rs);
        }
        update_precommit_token(&mut self.precommit_token, resp.precommit_token.as_ref());

        if let Some(status) = resp.status.filter(|s| s.code != 0) {
            let code = tonic::Code::from_i32(status.code);
            if code == tonic::Code::Aborted {
                return Err(TxExecError::Aborted(status.message));
            }
            return Err(TxExecError::Domain(tonic_code_to_store_err(
                code,
                status.message,
            )));
        }
        Ok(resp
            .result_sets
            .iter()
            .map(|rs| extract_row_count(rs.stats.as_ref()))
            .collect())
    }

    async fn commit(&mut self) -> Result<CommitResponse, TxExecError> {
        let Some(tx_id) = self.tx_id.clone() else {
            self.committed = true;
            return Ok(CommitResponse::default());
        };
        let mut stub = self.client.spanner_stub();
        for _ in 0..MAX_COMMIT_PRECOMMIT_RETRIES {
            let req = self.client.tagged_request(CommitRequest {
                session: self.session.clone(),
                transaction: Some(commit_request::Transaction::TransactionId(tx_id.clone())),
                precommit_token: self.precommit_token.clone(),
                ..Default::default()
            });
            let resp = stub.commit(req).await?.into_inner();
            if let Some(commit_response::MultiplexedSessionRetry::PrecommitToken(retry_tok)) =
                resp.multiplexed_session_retry
            {
                update_precommit_token(&mut self.precommit_token, Some(&retry_tok));
                continue;
            }
            self.committed = true;
            return Ok(resp);
        }
        Err(TxExecError::Aborted(
            "Spanner multiplexed session commit exceeded precommit_token retry budget".into(),
        ))
    }

    async fn rollback(mut self) {
        if self.committed {
            return;
        }
        let Some(tx_id) = self.tx_id.take() else {
            return;
        };
        let mut stub = self.client.spanner_stub();
        let req = self.client.tagged_request(RollbackRequest {
            session: self.session.clone(),
            transaction_id: tx_id,
        });
        let _ = tokio::time::timeout(SPANNER_ROLLBACK_TIMEOUT, stub.rollback(req)).await;
    }

    fn take_tx_id(&mut self) -> Option<Vec<u8>> {
        self.tx_id.take()
    }
}

fn dml_stmt(sql: &str, params: ParamMap) -> execute_batch_dml_request::Statement {
    let (param_struct, param_types) = params.into_proto();
    execute_batch_dml_request::Statement {
        sql: sql.to_string(),
        params: param_struct,
        param_types,
    }
}

/// Applies the idempotent `spanner_graph_init.sql` DDL migration to the configured Spanner
/// database via `DatabaseAdmin.UpdateDatabaseDdl`.
pub async fn run_migrations_from_config(config: &ServerConfig) -> StoreResult<String> {
    let sg_cfg = SpannerGraphConfig::from_server_config(config)?;
    let metrics = MetricsRegistry::new();
    let client = SpannerGrpcClient::connect_lazy(sg_cfg.clone(), metrics)?;
    let stmts = render_spanner_graph_ddl(&sg_cfg.graph_name)?;
    client.update_database_ddl(stmts).await?;
    Ok(SPANNER_GRAPH_SCHEMA_VERSION.to_string())
}

// ---------------------------------------------------------------------------
// Distributed TrueTime Workspace Lease Guard (`CcWorkspaceLocks`)
// ---------------------------------------------------------------------------

struct HeldWorkspaceLease {
    expected_version: Option<(Vec<u8>, Vec<u8>)>,
}

type HeldLeaseRegistry = Arc<DashMap<String, Arc<HeldWorkspaceLease>>>;

struct SpannerWorkspaceLockGuard {
    workspace_id: String,
    holder_id: String,
    client: SpannerGrpcClient,
    held: Arc<HeldWorkspaceLease>,
    registry: HeldLeaseRegistry,
    local_guard: Option<OwnedMutexGuard<()>>,
    rt_handle: Option<tokio::runtime::Handle>,
}

impl WorkspaceLockGuard for SpannerWorkspaceLockGuard {}

impl Drop for SpannerWorkspaceLockGuard {
    fn drop(&mut self) {
        let held = self.held.clone();
        self.registry
            .remove_if(&self.workspace_id, |_, v| Arc::ptr_eq(v, &held));
        let workspace_id = self.workspace_id.clone();
        let holder_id = self.holder_id.clone();
        let client = self.client.clone();
        let local_guard = self.local_guard.take();
        let handle = self
            .rt_handle
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok());
        match handle {
            Some(handle) => {
                handle.spawn(async move {
                    let _ = release_workspace_lease(&client, &workspace_id, &holder_id).await;
                    drop(local_guard);
                });
            }
            None => {
                drop(local_guard);
            }
        }
    }
}

async fn acquire_workspace_lease(
    client: &SpannerGrpcClient,
    workspace_id: &str,
    holder_id: &str,
    lease_ttl: Duration,
    acquire_timeout: Duration,
) -> StoreResult<()> {
    let deadline = tokio::time::Instant::now() + acquire_timeout;
    let ttl_ms = lease_ttl.as_millis() as i64;
    let mut prev_tx_id: Option<Vec<u8>> = None;

    loop {
        let mut tx = client.new_rw_tx(prev_tx_id.as_deref()).await?;
        let session_used = tx.session.clone();
        let step: Result<bool, TxExecError> = async {
            let rs = tx
                .query(
                    "SELECT holder_id, (expires_at <= CURRENT_TIMESTAMP()) AS expired \
                     FROM CcWorkspaceLocks WHERE workspace_id = @workspace_id",
                    ParamMap::new().with_string("workspace_id", workspace_id),
                )
                .await?;

            let can_acquire = match rs.rows.first() {
                None => true,
                Some(row) => {
                    let view = RowView::new(&row.values);
                    let existing_holder = view.get_string(0)?;
                    let expired = view.get_bool(1)?;
                    expired || existing_holder == holder_id
                }
            };

            if !can_acquire {
                return Ok(false);
            }

            tx.dml(
                "INSERT OR UPDATE INTO CcWorkspaceLocks (workspace_id, holder_id, expires_at) \
                 VALUES (@workspace_id, @holder_id, TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL @ttl_ms MILLISECOND))",
                ParamMap::new()
                    .with_string("workspace_id", workspace_id)
                    .with_string("holder_id", holder_id)
                    .with_i64("ttl_ms", ttl_ms),
            )
            .await?;
            Ok(true)
        }
        .await;

        match step {
            Ok(true) => match tx.commit().await {
                Ok(_) => return Ok(()),
                Err(TxExecError::Aborted(_)) => {
                    prev_tx_id = tx.take_tx_id();
                    client.record_tx_retry();
                    tokio::time::sleep(WORKSPACE_LEASE_POLL_INTERVAL).await;
                }
                Err(TxExecError::SessionExpired) => {
                    client.invalidate_session(&session_used).await;
                }
                Err(TxExecError::Domain(e)) => return Err(e),
            },
            Ok(false) => {
                tx.rollback().await;
                if tokio::time::Instant::now() >= deadline {
                    return Err(StoreError::DeadlineExceeded(format!(
                        "timed out acquiring TrueTime workspace lease for {workspace_id:?}"
                    )));
                }
                tokio::time::sleep(WORKSPACE_LEASE_POLL_INTERVAL).await;
            }
            Err(TxExecError::Aborted(_)) => {
                prev_tx_id = tx.take_tx_id();
                tx.rollback().await;
                client.record_tx_retry();
                tokio::time::sleep(WORKSPACE_LEASE_POLL_INTERVAL).await;
            }
            Err(TxExecError::SessionExpired) => {
                tx.rollback().await;
                client.invalidate_session(&session_used).await;
            }
            Err(TxExecError::Domain(e)) => {
                tx.rollback().await;
                return Err(e);
            }
        }

        if tokio::time::Instant::now() >= deadline {
            return Err(StoreError::DeadlineExceeded(format!(
                "timed out acquiring TrueTime workspace lease for {workspace_id:?}"
            )));
        }
    }
}

async fn release_workspace_lease(
    client: &SpannerGrpcClient,
    workspace_id: &str,
    holder_id: &str,
) -> StoreResult<()> {
    let mut prev_tx_id: Option<Vec<u8>> = None;
    for retry in 0..=MAX_SPANNER_TX_RETRIES {
        let mut tx = client.new_rw_tx(prev_tx_id.as_deref()).await?;
        let session_used = tx.session.clone();
        let res = tx
            .dml(
                "DELETE FROM CcWorkspaceLocks WHERE workspace_id = @workspace_id AND holder_id = @holder_id",
                ParamMap::new()
                    .with_string("workspace_id", workspace_id)
                    .with_string("holder_id", holder_id),
            )
            .await;
        match res {
            Ok(_) => match tx.commit().await {
                Ok(_) => return Ok(()),
                Err(TxExecError::Aborted(msg)) => {
                    prev_tx_id = tx.take_tx_id();
                    if retry < MAX_SPANNER_TX_RETRIES {
                        client.record_tx_retry();
                        tokio::time::sleep(retry_backoff(retry)).await;
                        continue;
                    }
                    return Err(StoreError::SerializationConflict(msg));
                }
                Err(TxExecError::SessionExpired) => {
                    client.invalidate_session(&session_used).await;
                    continue;
                }
                Err(TxExecError::Domain(e)) => return Err(e),
            },
            Err(TxExecError::Aborted(msg)) => {
                prev_tx_id = tx.take_tx_id();
                tx.rollback().await;
                if retry < MAX_SPANNER_TX_RETRIES {
                    client.record_tx_retry();
                    tokio::time::sleep(retry_backoff(retry)).await;
                    continue;
                }
                return Err(StoreError::SerializationConflict(msg));
            }
            Err(TxExecError::SessionExpired) => {
                tx.rollback().await;
                client.invalidate_session(&session_used).await;
                continue;
            }
            Err(TxExecError::Domain(e)) => {
                tx.rollback().await;
                return Err(e);
            }
        }
    }
    unreachable!()
}

// ---------------------------------------------------------------------------
// Native Spanner Graph Storage Backend (`JjServerMetadataGraph`)
// ---------------------------------------------------------------------------

/// Production storage engine backed directly by Spanner / Spanner Omni over `google.spanner.v1`
/// gRPC, maintaining the `JjServerMetadataGraph` property graph atomically on writes and executing
/// native ISO GQL traversals alongside a configured `BlobStore` and 2 GiB LRU `ObjectCache`.
pub struct SpannerGraphStore {
    client: SpannerGrpcClient,
    default_format: ProjectFormat,
    inline_threshold_bytes: usize,
    blob_store: Arc<dyn BlobStore>,
    cache: Arc<ObjectCache>,
    cas_mirror: Arc<dyn CasMirrorService>,
    metrics: Arc<MetricsRegistry>,
    projects_cache: DashMap<String, ProjectRecord>,
    workspace_names: DashMap<String, String>,
    synthetic_wc_sizes: DashMap<(Vec<u8>, String), (i64, i64)>,
    wc_locks: DashMap<String, Arc<AsyncMutex<()>>>,
    wc_notifiers: DashMap<String, Arc<Notify>>,
    held_leases: HeldLeaseRegistry,
    rt_handle: Option<tokio::runtime::Handle>,
}

impl Drop for SpannerGraphStore {
    fn drop(&mut self) {
        let key = self as *const Self as usize;
        active_graph_stores().remove(&key);
    }
}

impl SpannerGraphStore {
    pub fn from_config(
        config: &ServerConfig,
        cas_mirror: Arc<dyn CasMirrorService>,
        metrics: Arc<MetricsRegistry>,
    ) -> StoreResult<Arc<Self>> {
        let sg_cfg = SpannerGraphConfig::from_server_config(config)?;
        let blob_store = build_blob_store(config)?;
        let cache = Arc::new(ObjectCache::with_max_item_bytes(
            config.object_cache_max_bytes,
            config.object_cache_max_item_bytes,
        ));
        Self::new(
            sg_cfg,
            config.parsed_object_format(),
            config.blob_inline_threshold_bytes,
            blob_store,
            cache,
            cas_mirror,
            metrics,
        )
    }

    pub fn new(
        sg_cfg: SpannerGraphConfig,
        default_format: ProjectFormat,
        inline_threshold_bytes: usize,
        blob_store: Arc<dyn BlobStore>,
        cache: Arc<ObjectCache>,
        cas_mirror: Arc<dyn CasMirrorService>,
        metrics: Arc<MetricsRegistry>,
    ) -> StoreResult<Arc<Self>> {
        let client = SpannerGrpcClient::connect_lazy(sg_cfg, metrics.clone())?;
        Ok(Arc::new(Self {
            client,
            default_format,
            inline_threshold_bytes,
            blob_store,
            cache,
            cas_mirror,
            metrics,
            projects_cache: DashMap::new(),
            workspace_names: DashMap::new(),
            synthetic_wc_sizes: DashMap::new(),
            wc_locks: DashMap::new(),
            wc_notifiers: DashMap::new(),
            held_leases: Arc::new(DashMap::new()),
            rt_handle: tokio::runtime::Handle::try_current().ok(),
        }))
    }

    pub fn into_stores(self: Arc<Self>) -> Stores {
        let objects: Arc<dyn ObjectStore> = self.clone();
        let key = Arc::as_ptr(&objects) as *const () as usize;
        let map = active_graph_stores();
        map.retain(|_, weak| weak.strong_count() > 0);
        map.insert(key, Arc::downgrade(&self));
        Stores {
            objects,
            ops: self.clone(),
            op_heads: self.clone(),
            workspaces: self,
        }
    }

    pub fn spanner_config(&self) -> &SpannerGraphConfig {
        self.client.config()
    }

    pub fn graph_name(&self) -> &str {
        &self.client.config().graph_name
    }

    pub fn cache(&self) -> &Arc<ObjectCache> {
        &self.cache
    }

    pub fn blob_store(&self) -> &Arc<dyn BlobStore> {
        &self.blob_store
    }

    pub fn tx_retries(&self) -> u64 {
        self.client.tx_retries()
    }

    fn notifier_for(&self, workspace_id: &str) -> Arc<Notify> {
        self.wc_notifiers
            .entry(workspace_id.to_string())
            .or_insert_with(|| Arc::new(Notify::new()))
            .clone()
    }

    fn expected_wc_version(&self, workspace_id: &str) -> Option<(Vec<u8>, Vec<u8>)> {
        self.held_leases
            .get(workspace_id)
            .and_then(|e| e.value().expected_version.clone())
    }

    fn recover_repo_id(repo_key: &[u8], joined_repo_id: Option<String>) -> String {
        if let Some(id) = joined_repo_id.filter(|s| !s.is_empty()) {
            return id;
        }
        if repo_key.len() > 8 {
            String::from_utf8_lossy(&repo_key[8..]).into_owned()
        } else {
            String::new()
        }
    }

    fn recover_workspace_name(
        &self,
        workspace_id: &str,
        repo_id: &str,
        stored_name: &str,
    ) -> String {
        if !stored_name.is_empty() {
            return stored_name.to_string();
        }
        if !repo_id.is_empty() {
            let prefix = format!("{repo_id}/");
            if let Some(rest) = workspace_id.strip_prefix(&prefix).filter(|r| !r.is_empty()) {
                return rest.to_string();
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
        if let Some(hint_sz) = self
            .synthetic_wc_sizes
            .get(&(wc_key.to_vec(), path.to_string()))
            .and_then(|entry| {
                let (hint_seq, hint_sz) = *entry.value();
                (hint_seq == seq).then_some(hint_sz)
            })
        {
            return hint_sz;
        }
        0
    }

    fn parse_wc_state_row(&self, row: &ListValue) -> StoreResult<WcStateRecord> {
        let view = RowView::new(&row.values);
        let wc_key = view.get_bytes(0)?;
        let workspace_id = view.get_string(1)?;
        let project_id = view.get_string(2)?;
        let repo_key = view.get_bytes(3)?;
        let joined_repo_id = view.get_opt_string(4)?;
        let stored_ws_name = view.get_string(5)?;
        let wc_commit_id = view.get_bytes(6)?;
        let at_op_id = view.get_bytes(7)?;
        let applied_seq = view.get_i64(8)?;
        let owner_sub = view.get_string(9)?;
        let owner_uid = view.get_opt_string(10)?;
        let updated_at_unix_ms = view.get_timestamp_ms(11)?;

        let repo_id = Self::recover_repo_id(&repo_key, joined_repo_id);
        let workspace_name = self.recover_workspace_name(&workspace_id, &repo_id, &stored_ws_name);

        Ok(WcStateRecord {
            wc_key,
            workspace_id,
            project_id,
            repo_id,
            workspace_name,
            wc_commit_id,
            at_op_id,
            applied_seq,
            owner_sub,
            owner_uid,
            updated_at_unix_ms,
        })
    }

    async fn execute_single_dml_retry(&self, sql: &str, params: ParamMap) -> StoreResult<i64> {
        let mut prev_tx_id: Option<Vec<u8>> = None;
        for retry in 0..=MAX_SPANNER_TX_RETRIES {
            let mut tx = self.client.new_rw_tx(prev_tx_id.as_deref()).await?;
            let session_used = tx.session.clone();
            match tx.dml(sql, params.clone()).await {
                Ok(n) => match tx.commit().await {
                    Ok(_) => return Ok(n),
                    Err(TxExecError::Aborted(msg)) => {
                        prev_tx_id = tx.take_tx_id();
                        if retry < MAX_SPANNER_TX_RETRIES {
                            self.client.record_tx_retry();
                            tokio::time::sleep(retry_backoff(retry)).await;
                            continue;
                        }
                        return Err(StoreError::SerializationConflict(msg));
                    }
                    Err(TxExecError::SessionExpired) => {
                        self.client.invalidate_session(&session_used).await;
                        continue;
                    }
                    Err(TxExecError::Domain(e)) => return Err(e),
                },
                Err(TxExecError::Aborted(msg)) => {
                    prev_tx_id = tx.take_tx_id();
                    tx.rollback().await;
                    if retry < MAX_SPANNER_TX_RETRIES {
                        self.client.record_tx_retry();
                        tokio::time::sleep(retry_backoff(retry)).await;
                        continue;
                    }
                    return Err(StoreError::SerializationConflict(msg));
                }
                Err(TxExecError::SessionExpired) => {
                    tx.rollback().await;
                    self.client.invalidate_session(&session_used).await;
                    continue;
                }
                Err(TxExecError::Domain(e)) => {
                    tx.rollback().await;
                    return Err(e);
                }
            }
        }
        unreachable!()
    }

    async fn execute_batch_dml_retry(
        &self,
        stmts: &[execute_batch_dml_request::Statement],
    ) -> StoreResult<Vec<i64>> {
        if stmts.is_empty() {
            return Ok(Vec::new());
        }
        let mut prev_tx_id: Option<Vec<u8>> = None;
        for retry in 0..=MAX_SPANNER_TX_RETRIES {
            let mut tx = self.client.new_rw_tx(prev_tx_id.as_deref()).await?;
            let session_used = tx.session.clone();
            let mut counts = Vec::with_capacity(stmts.len());
            let mut failed: Option<TxExecError> = None;
            for chunk in stmts.chunks(BATCH_DML_CHUNK_SIZE) {
                match tx.batch_dml(chunk.to_vec()).await {
                    Ok(part) => counts.extend(part),
                    Err(err) => {
                        failed = Some(err);
                        break;
                    }
                }
            }
            if let Some(err) = failed {
                prev_tx_id = tx.take_tx_id();
                tx.rollback().await;
                match err {
                    TxExecError::Aborted(_) if retry < MAX_SPANNER_TX_RETRIES => {
                        self.client.record_tx_retry();
                        tokio::time::sleep(retry_backoff(retry)).await;
                        continue;
                    }
                    TxExecError::Aborted(msg) => {
                        return Err(StoreError::SerializationConflict(msg))
                    }
                    TxExecError::SessionExpired => {
                        self.client.invalidate_session(&session_used).await;
                        continue;
                    }
                    TxExecError::Domain(e) => return Err(e),
                }
            }
            match tx.commit().await {
                Ok(_) => return Ok(counts),
                Err(TxExecError::Aborted(_)) if retry < MAX_SPANNER_TX_RETRIES => {
                    prev_tx_id = tx.take_tx_id();
                    self.client.record_tx_retry();
                    tokio::time::sleep(retry_backoff(retry)).await;
                    continue;
                }
                Err(TxExecError::Aborted(msg)) => {
                    return Err(StoreError::SerializationConflict(msg))
                }
                Err(TxExecError::SessionExpired) => {
                    self.client.invalidate_session(&session_used).await;
                    continue;
                }
                Err(TxExecError::Domain(e)) => return Err(e),
            }
        }
        unreachable!()
    }

    /// Commits a pre-chunked batch of Spanner `Mutation`s via `BeginTransaction` (with
    /// `mutation_key` routing hint for multiplexed sessions) + `Commit`, handling `precommit_token`
    /// retries, session expiration, and `ABORTED` retries carrying
    /// `multiplexed_session_previous_transaction_id`.
    async fn commit_mutations_retry(
        &self,
        mutations: Vec<Mutation>,
    ) -> StoreResult<CommitResponse> {
        if mutations.is_empty() {
            return Ok(CommitResponse::default());
        }
        let mutation_key = select_mutation_key(&mutations);
        let mut prev_tx_id: Option<Vec<u8>> = None;

        for retry in 0..=MAX_SPANNER_TX_RETRIES {
            let session = self.client.get_or_create_multiplexed_session().await?;
            let tx = match self
                .client
                .begin_transaction_with_key(&session, prev_tx_id.as_deref(), mutation_key.clone())
                .await
            {
                Ok(tx) => tx,
                Err(TxExecError::Aborted(_)) if retry < MAX_SPANNER_TX_RETRIES => {
                    self.client.record_tx_retry();
                    tokio::time::sleep(retry_backoff(retry)).await;
                    continue;
                }
                Err(TxExecError::Aborted(msg)) => {
                    return Err(StoreError::SerializationConflict(msg));
                }
                Err(TxExecError::SessionExpired) => {
                    self.client.invalidate_session(&session).await;
                    if retry < MAX_SPANNER_TX_RETRIES {
                        continue;
                    }
                    return Err(StoreError::Internal(
                        "Spanner session expired repeatedly during BeginTransaction".into(),
                    ));
                }
                Err(TxExecError::Domain(e)) => return Err(e),
            };

            if tx.id.is_empty() {
                return Err(StoreError::Internal(
                    "Spanner BeginTransaction returned empty transaction id".into(),
                ));
            }
            let tx_id = tx.id;
            let mut precommit_token = tx.precommit_token;
            let mut stub = self.client.spanner_stub();

            let mut commit_outcome: Result<CommitResponse, TxExecError> =
                Err(TxExecError::Aborted(
                    "Spanner multiplexed session commit exceeded precommit_token retry budget"
                        .into(),
                ));
            for _ in 0..MAX_COMMIT_PRECOMMIT_RETRIES {
                let req = self.client.tagged_request(CommitRequest {
                    session: session.clone(),
                    transaction: Some(commit_request::Transaction::TransactionId(tx_id.clone())),
                    mutations: mutations.clone(),
                    precommit_token: precommit_token.clone(),
                    ..Default::default()
                });
                match stub.commit(req).await {
                    Ok(resp) => {
                        let inner = resp.into_inner();
                        if let Some(commit_response::MultiplexedSessionRetry::PrecommitToken(
                            retry_tok,
                        )) = inner.multiplexed_session_retry
                        {
                            update_precommit_token(&mut precommit_token, Some(&retry_tok));
                            continue;
                        }
                        commit_outcome = Ok(inner);
                        break;
                    }
                    Err(status) => {
                        commit_outcome = Err(TxExecError::from(status));
                        break;
                    }
                }
            }

            match commit_outcome {
                Ok(resp) => return Ok(resp),
                Err(TxExecError::Aborted(_)) if retry < MAX_SPANNER_TX_RETRIES => {
                    prev_tx_id = Some(tx_id);
                    self.client.record_tx_retry();
                    tokio::time::sleep(retry_backoff(retry)).await;
                    continue;
                }
                Err(TxExecError::Aborted(msg)) => {
                    return Err(StoreError::SerializationConflict(msg));
                }
                Err(TxExecError::SessionExpired) => {
                    self.client.invalidate_session(&session).await;
                    if retry < MAX_SPANNER_TX_RETRIES {
                        continue;
                    }
                    return Err(StoreError::Internal(
                        "Spanner session expired repeatedly during Commit".into(),
                    ));
                }
                Err(TxExecError::Domain(e)) => return Err(e),
            }
        }
        unreachable!()
    }

    async fn fetch_existing_commits_for_conflict(
        &self,
        project_id: &str,
        commit_ids: &[&[u8]],
    ) -> StoreResult<HashMap<Vec<u8>, (Vec<u8>, Vec<u8>)>> {
        if commit_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let rs = self
            .client
            .query_strong(
                "SELECT commit_id, change_id, data FROM CcCommits \
                 WHERE project_id = @project_id AND commit_id IN UNNEST(@commit_ids)",
                ParamMap::new()
                    .with_string("project_id", project_id)
                    .with_bytes_array("commit_ids", commit_ids),
            )
            .await?;
        let mut by_id = HashMap::with_capacity(rs.rows.len());
        for row in &rs.rows {
            let view = RowView::new(&row.values);
            let cid = view.get_bytes(0)?;
            let chg = view.get_bytes(1)?;
            let data = view.get_bytes(2)?;
            by_id.insert(cid, (chg, data));
        }
        Ok(by_id)
    }

    async fn execute_gql_query(
        &self,
        metric_name: &str,
        sql: &str,
        params: ParamMap,
        streaming: bool,
    ) -> StoreResult<ResultSet> {
        let start = Instant::now();
        let res = if streaming {
            self.client.query_streaming_strong(sql, params).await
        } else {
            self.client.query_strong(sql, params).await
        };
        self.metrics
            .record_spanner_gql_query(metric_name, start.elapsed(), res.is_ok());
        res
    }

    async fn query_gql_count(
        &self,
        metric_name: &str,
        pattern: &str,
        var: &str,
    ) -> StoreResult<i64> {
        let sql = gql_count_query(self.graph_name(), pattern, var)?;
        let rs = self
            .execute_gql_query(metric_name, &sql, ParamMap::new(), false)
            .await?;
        match rs.rows.first() {
            Some(row) => RowView::new(&row.values).get_i64(0),
            None => Ok(0),
        }
    }

    // -----------------------------------------------------------------------
    // Real ISO GQL Property Graph Queries (`JjServerMetadataGraph`)
    // -----------------------------------------------------------------------

    /// Multi-hop commit ancestry traversal over `PARENT_OF` (`->{1,max_depth}`, capped at 64).
    pub async fn commit_ancestors(
        &self,
        project_id: &str,
        commit_id: &[u8],
        max_depth: usize,
    ) -> StoreResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let sql = gql_commit_ancestors(self.graph_name(), max_depth)?;
        let params = ParamMap::new()
            .with_string("p", project_id)
            .with_bytes("c", commit_id);
        let rs = self
            .execute_gql_query("commit_ancestors", &sql, params, true)
            .await?;
        let mut out = Vec::with_capacity(rs.rows.len());
        for row in &rs.rows {
            let view = RowView::new(&row.values);
            out.push((view.get_bytes(0)?, view.get_bytes(1)?));
        }
        Ok(out)
    }

    /// Multi-hop tree-rooted object reachability over `CONTAINS_ENTRY` (`->{1,max_depth}`, capped
    /// at 16).
    pub async fn tree_objects(
        &self,
        project_id: &str,
        root_tree_id: &[u8],
        max_depth: usize,
    ) -> StoreResult<Vec<Vec<u8>>> {
        let sql = gql_tree_objects(self.graph_name(), max_depth)?;
        let params = ParamMap::new()
            .with_string("p", project_id)
            .with_bytes("t", root_tree_id);
        let rs = self
            .execute_gql_query("tree_objects", &sql, params, true)
            .await?;
        let mut out = Vec::with_capacity(rs.rows.len());
        for row in &rs.rows {
            out.push(RowView::new(&row.values).get_bytes(0)?);
        }
        Ok(out)
    }

    /// Single-hop direct parent traversal over `PARENT_OF` ordered by `parent_order ASC`.
    pub async fn commit_parents_gql(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> StoreResult<Vec<Vec<u8>>> {
        let sql = gql_commit_parents(self.graph_name())?;
        let params = ParamMap::new()
            .with_string("p", project_id)
            .with_bytes("c", commit_id);
        let rs = self
            .execute_gql_query("commit_parents", &sql, params, false)
            .await?;
        let mut out = Vec::with_capacity(rs.rows.len());
        for row in &rs.rows {
            out.push(RowView::new(&row.values).get_bytes(0)?);
        }
        Ok(out)
    }

    /// Lock-free operation DAG reachability from all live `HAS_OP_HEAD` edges (`OP_PARENT_OF
    /// ->{0,64}`).
    pub async fn reachable_operations(&self, repo_key: &[u8]) -> StoreResult<Vec<Vec<u8>>> {
        let sql = gql_reachable_operations(self.graph_name())?;
        let params = ParamMap::new().with_bytes("rk", repo_key);
        let rs = self
            .execute_gql_query("reachable_operations", &sql, params, true)
            .await?;
        let mut out = Vec::with_capacity(rs.rows.len());
        for row in &rs.rows {
            out.push(RowView::new(&row.values).get_bytes(0)?);
        }
        Ok(out)
    }

    /// Convenience wrapper computing `repo_key` for `repo_id` before executing
    /// `reachable_operations`.
    pub async fn reachable_operations_for_repo(&self, repo_id: &str) -> StoreResult<Vec<Vec<u8>>> {
        let repo_key = compute_repo_key(repo_id);
        self.reachable_operations(&repo_key).await
    }

    /// End-to-end object reachability from a workspace through its checked-out commit, root tree,
    /// and nested `CONTAINS_ENTRY` tree edges (`->{1,16}`).
    pub async fn workspace_reachable_objects(
        &self,
        workspace_id: &str,
    ) -> StoreResult<Vec<(Vec<u8>, String)>> {
        let sql = gql_workspace_reachable_objects(self.graph_name())?;
        let params = ParamMap::new().with_string("ws", workspace_id);
        let rs = self
            .execute_gql_query("workspace_reachable_objects", &sql, params, true)
            .await?;
        let mut out = Vec::with_capacity(rs.rows.len());
        for row in &rs.rows {
            let view = RowView::new(&row.values);
            out.push((view.get_bytes(0)?, view.get_string(1)?));
        }
        Ok(out)
    }

    /// Executes native ISO GQL project affinity traversal for `owner_sub`.
    pub async fn list_projects_for_owner_gql(&self, owner_sub: &str) -> StoreResult<Vec<String>> {
        if owner_sub.is_empty() {
            return Ok(Vec::new());
        }
        let sql = gql_list_projects_for_owner(self.graph_name())?;
        let params = ParamMap::new().with_string("sub", owner_sub);
        let rs = self
            .execute_gql_query("list_projects_for_owner", &sql, params, false)
            .await?;
        let mut out = Vec::with_capacity(rs.rows.len());
        for row in &rs.rows {
            let pid = RowView::new(&row.values).get_string(0)?;
            if !pid.is_empty() {
                out.push(pid);
            }
        }
        out.sort();
        out.dedup();
        Ok(out)
    }

    /// Computes live ISO GQL node and edge counts across `JjServerMetadataGraph` for
    /// `:50052/graphz`.
    pub async fn graph_stats(&self) -> StoreResult<GraphStatsSnapshot> {
        let (
            projects,
            repos,
            objects,
            commits,
            commit_parent_edges,
            commit_tree_edges,
            tree_entry_edges,
            operations,
            operation_parent_edges,
            op_heads,
            workspaces,
        ) = tokio::try_join!(
            self.query_gql_count("graphz_projects", "(n:Project)", "n"),
            self.query_gql_count("graphz_repos", "(n:Repo)", "n"),
            self.query_gql_count("graphz_objects", "(n:GitObject)", "n"),
            self.query_gql_count("graphz_commits", "(n:Commit)", "n"),
            self.query_gql_count("graphz_commit_parents", "()-[e:PARENT_OF]->()", "e"),
            self.query_gql_count("graphz_commit_trees", "()-[e:HAS_ROOT_TREE]->()", "e"),
            self.query_gql_count("graphz_tree_entries", "()-[e:CONTAINS_ENTRY]->()", "e"),
            self.query_gql_count("graphz_operations", "(n:Operation)", "n"),
            self.query_gql_count("graphz_op_parents", "()-[e:OP_PARENT_OF]->()", "e"),
            self.query_gql_count("graphz_op_heads", "()-[e:HAS_OP_HEAD]->()", "e"),
            self.query_gql_count("graphz_workspaces", "(n:Workspace)", "n"),
        )?;

        let (gql_p50_ms, gql_p95_ms) = self.metrics.spanner_gql_latency_percentiles_ms();
        Ok(GraphStatsSnapshot {
            enabled: true,
            backend: "spanner-graph".to_string(),
            graph_name: self.graph_name().to_string(),
            database: self.spanner_config().database.clone(),
            projects,
            repos,
            objects,
            commits,
            commit_parent_edges,
            commit_tree_edges,
            tree_entry_edges,
            operations,
            operation_parent_edges,
            op_heads,
            workspaces,
            gql_queries_total: self.metrics.spanner_gql_queries_total(),
            gql_errors_total: self.metrics.spanner_gql_errors_total(),
            gql_p50_ms,
            gql_p95_ms,
        })
    }
}

// ---------------------------------------------------------------------------
// ObjectStore Implementation
// ---------------------------------------------------------------------------

#[async_trait]
impl ObjectStore for SpannerGraphStore {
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
        let now_ms = now.timestamp_millis();
        let fmt_str = format.as_str();
        let mut prev_tx_id: Option<Vec<u8>> = None;

        for retry in 0..=MAX_SPANNER_TX_RETRIES {
            let mut tx = self.client.new_rw_tx(prev_tx_id.as_deref()).await?;
            let session_used = tx.session.clone();
            let step: Result<(ProjectRecord, bool), TxExecError> = async {
                let rs = tx
                    .query(
                        "SELECT project_id, object_format, created_at FROM CcProjects WHERE project_id = @project_id",
                        ParamMap::new().with_string("project_id", project_id),
                    )
                    .await?;
                if let Some(row) = rs.rows.first() {
                    let view = RowView::new(&row.values);
                    let db_id = view.get_string(0)?;
                    let db_fmt = ProjectFormat::from_db_str(&view.get_string(1)?);
                    let created_ms = view.get_timestamp_ms(2)?;
                    if db_fmt != format {
                        return Err(TxExecError::Domain(StoreError::AlreadyExists(format!(
                            "project {project_id:?} already registered with format {:?}, requested {:?}",
                            db_fmt, format
                        ))));
                    }
                    return Ok((
                        ProjectRecord {
                            project_id: db_id,
                            object_format: db_fmt,
                            created_at_unix_ms: created_ms,
                        },
                        false,
                    ));
                }

                tx.dml(
                    "INSERT INTO CcProjects (project_id, object_format, created_at) \
                     VALUES (@project_id, @object_format, @created_at)",
                    ParamMap::new()
                        .with_string("project_id", project_id)
                        .with_string("object_format", fmt_str)
                        .with_timestamp("created_at", now),
                )
                .await?;
                Ok((
                    ProjectRecord {
                        project_id: project_id.to_string(),
                        object_format: format,
                        created_at_unix_ms: now_ms,
                    },
                    true,
                ))
            }
            .await;

            match step {
                Ok((rec, created)) => {
                    if created {
                        match tx.commit().await {
                            Ok(_) => {
                                self.projects_cache
                                    .insert(project_id.to_string(), rec.clone());
                                return Ok((rec, true));
                            }
                            Err(TxExecError::Aborted(_)) if retry < MAX_SPANNER_TX_RETRIES => {
                                prev_tx_id = tx.take_tx_id();
                                self.client.record_tx_retry();
                                tokio::time::sleep(retry_backoff(retry)).await;
                                continue;
                            }
                            Err(TxExecError::Aborted(msg)) => {
                                return Err(StoreError::SerializationConflict(msg));
                            }
                            Err(TxExecError::SessionExpired) => {
                                self.client.invalidate_session(&session_used).await;
                                continue;
                            }
                            Err(TxExecError::Domain(e)) => return Err(e),
                        }
                    } else {
                        tx.rollback().await;
                        self.projects_cache
                            .insert(project_id.to_string(), rec.clone());
                        return Ok((rec, false));
                    }
                }
                Err(TxExecError::Aborted(_)) if retry < MAX_SPANNER_TX_RETRIES => {
                    prev_tx_id = tx.take_tx_id();
                    tx.rollback().await;
                    self.client.record_tx_retry();
                    tokio::time::sleep(retry_backoff(retry)).await;
                    continue;
                }
                Err(TxExecError::Aborted(msg)) => {
                    tx.rollback().await;
                    return Err(StoreError::SerializationConflict(msg));
                }
                Err(TxExecError::SessionExpired) => {
                    tx.rollback().await;
                    self.client.invalidate_session(&session_used).await;
                    continue;
                }
                Err(TxExecError::Domain(e)) => {
                    tx.rollback().await;
                    return Err(e);
                }
            }
        }
        unreachable!()
    }

    async fn get_project(&self, project_id: &str) -> StoreResult<Option<ProjectRecord>> {
        if let Some(cached) = self.projects_cache.get(project_id) {
            return Ok(Some(cached.value().clone()));
        }
        let rs = self
            .client
            .query_strong(
                "SELECT project_id, object_format, created_at FROM CcProjects WHERE project_id = @project_id",
                ParamMap::new().with_string("project_id", project_id),
            )
            .await?;
        let Some(row) = rs.rows.first() else {
            return Ok(None);
        };
        let view = RowView::new(&row.values);
        let rec = ProjectRecord {
            project_id: view.get_string(0)?,
            object_format: ProjectFormat::from_db_str(&view.get_string(1)?),
            created_at_unix_ms: view.get_timestamp_ms(2)?,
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
        let now_ms = now.timestamp_millis();
        let mut prev_tx_id: Option<Vec<u8>> = None;

        for retry in 0..=MAX_SPANNER_TX_RETRIES {
            let mut tx = self.client.new_rw_tx(prev_tx_id.as_deref()).await?;
            let session_used = tx.session.clone();
            let step: Result<(RepoRecord, bool), TxExecError> = async {
                let rs = tx
                    .query(
                        "SELECT repo_key, repo_id, project_id, created_at FROM CcRepos WHERE repo_key = @repo_key",
                        ParamMap::new().with_bytes("repo_key", &repo_key),
                    )
                    .await?;
                if let Some(row) = rs.rows.first() {
                    let view = RowView::new(&row.values);
                    let existing_key = view.get_bytes(0)?;
                    let existing_repo = view.get_string(1)?;
                    let existing_project = view.get_string(2)?;
                    let created_ms = view.get_timestamp_ms(3)?;
                    if existing_project != project_id {
                        return Err(TxExecError::Domain(StoreError::AlreadyExists(format!(
                            "repo {repo_id:?} belongs to project {existing_project:?}, not {project_id:?}"
                        ))));
                    }
                    return Ok((
                        RepoRecord {
                            repo_key: existing_key,
                            repo_id: existing_repo,
                            project_id: existing_project,
                            created_at_unix_ms: created_ms,
                        },
                        false,
                    ));
                }

                tx.dml(
                    "INSERT INTO CcRepos (repo_key, repo_id, project_id, created_at) \
                     VALUES (@repo_key, @repo_id, @project_id, @created_at)",
                    ParamMap::new()
                        .with_bytes("repo_key", &repo_key)
                        .with_string("repo_id", repo_id)
                        .with_string("project_id", project_id)
                        .with_timestamp("created_at", now),
                )
                .await?;
                Ok((
                    RepoRecord {
                        repo_key: repo_key.clone(),
                        repo_id: repo_id.to_string(),
                        project_id: project_id.to_string(),
                        created_at_unix_ms: now_ms,
                    },
                    true,
                ))
            }
            .await;

            match step {
                Ok((rec, created)) => {
                    if created {
                        match tx.commit().await {
                            Ok(_) => return Ok(rec),
                            Err(TxExecError::Aborted(_)) if retry < MAX_SPANNER_TX_RETRIES => {
                                prev_tx_id = tx.take_tx_id();
                                self.client.record_tx_retry();
                                tokio::time::sleep(retry_backoff(retry)).await;
                                continue;
                            }
                            Err(TxExecError::Aborted(msg)) => {
                                return Err(StoreError::SerializationConflict(msg));
                            }
                            Err(TxExecError::SessionExpired) => {
                                self.client.invalidate_session(&session_used).await;
                                continue;
                            }
                            Err(TxExecError::Domain(e)) => return Err(e),
                        }
                    } else {
                        tx.rollback().await;
                        return Ok(rec);
                    }
                }
                Err(TxExecError::Aborted(_)) if retry < MAX_SPANNER_TX_RETRIES => {
                    prev_tx_id = tx.take_tx_id();
                    tx.rollback().await;
                    self.client.record_tx_retry();
                    tokio::time::sleep(retry_backoff(retry)).await;
                    continue;
                }
                Err(TxExecError::Aborted(msg)) => {
                    tx.rollback().await;
                    return Err(StoreError::SerializationConflict(msg));
                }
                Err(TxExecError::SessionExpired) => {
                    tx.rollback().await;
                    self.client.invalidate_session(&session_used).await;
                    continue;
                }
                Err(TxExecError::Domain(e)) => {
                    tx.rollback().await;
                    return Err(e);
                }
            }
        }
        unreachable!()
    }

    async fn get_repo(&self, repo_id: &str) -> StoreResult<Option<RepoRecord>> {
        let repo_key = compute_repo_key(repo_id);
        let rs = self
            .client
            .query_strong(
                "SELECT repo_key, repo_id, project_id, created_at FROM CcRepos WHERE repo_key = @repo_key",
                ParamMap::new().with_bytes("repo_key", &repo_key),
            )
            .await?;
        let Some(row) = rs.rows.first() else {
            return Ok(None);
        };
        let view = RowView::new(&row.values);
        Ok(Some(RepoRecord {
            repo_key: view.get_bytes(0)?,
            repo_id: view.get_string(1)?,
            project_id: view.get_string(2)?,
            created_at_unix_ms: view.get_timestamp_ms(3)?,
        }))
    }

    async fn delete_repo(&self, project_id: &str, repo_id: &str) -> StoreResult<bool> {
        let repo_key = compute_repo_key(repo_id);
        let mut prev_tx_id: Option<Vec<u8>> = None;

        for retry in 0..=MAX_SPANNER_TX_RETRIES {
            let mut tx = self.client.new_rw_tx(prev_tx_id.as_deref()).await?;
            let session_used = tx.session.clone();
            let step: Result<Option<(i64, Vec<String>, Vec<Vec<u8>>)>, TxExecError> = async {
                let repo_rs = tx
                    .query(
                        "SELECT project_id FROM CcRepos WHERE repo_key = @repo_key",
                        ParamMap::new().with_bytes("repo_key", &repo_key),
                    )
                    .await?;
                let Some(repo_row) = repo_rs.rows.first() else {
                    return Ok(None);
                };
                let row_project = RowView::new(&repo_row.values).get_string(0)?;
                if !project_id.is_empty() && row_project != project_id {
                    return Ok(None);
                }

                let wc_rs = tx
                    .query(
                        "SELECT wc_key, workspace_id FROM CcWorkspaces WHERE repo_key = @repo_key",
                        ParamMap::new().with_bytes("repo_key", &repo_key),
                    )
                    .await?;
                let mut deleted_ws_ids = Vec::with_capacity(wc_rs.rows.len());
                let mut deleted_wc_keys = Vec::with_capacity(wc_rs.rows.len());
                let mut stmts = Vec::with_capacity(wc_rs.rows.len() + 4);
                for row in &wc_rs.rows {
                    let view = RowView::new(&row.values);
                    let wc_key = view.get_bytes(0)?;
                    let ws_id = view.get_string(1)?;
                    stmts.push(dml_stmt(
                        "DELETE FROM CcWorkspaceLocks WHERE workspace_id = @workspace_id",
                        ParamMap::new().with_string("workspace_id", &ws_id),
                    ));
                    deleted_wc_keys.push(wc_key);
                    deleted_ws_ids.push(ws_id);
                }

                // Interleaved child tables (`CcWcChanges`, `CcOperationParents`, `CcOpHeads`)
                // cascade automatically via `ON DELETE CASCADE`.
                stmts.push(dml_stmt(
                    "DELETE FROM CcWorkspaces WHERE repo_key = @repo_key",
                    ParamMap::new().with_bytes("repo_key", &repo_key),
                ));
                stmts.push(dml_stmt(
                    "DELETE FROM CcRepoWorkspaces WHERE repo_key = @repo_key",
                    ParamMap::new().with_bytes("repo_key", &repo_key),
                ));
                stmts.push(dml_stmt(
                    "DELETE FROM CcOperations WHERE repo_key = @repo_key",
                    ParamMap::new().with_bytes("repo_key", &repo_key),
                ));
                stmts.push(dml_stmt(
                    "DELETE FROM CcRepos WHERE repo_key = @repo_key",
                    ParamMap::new().with_bytes("repo_key", &repo_key),
                ));

                let mut last_count = 0i64;
                for chunk in stmts.chunks(BATCH_DML_CHUNK_SIZE) {
                    let counts = tx.batch_dml(chunk.to_vec()).await?;
                    if let Some(&c) = counts.last() {
                        last_count = c;
                    }
                }
                Ok(Some((last_count, deleted_ws_ids, deleted_wc_keys)))
            }
            .await;

            match step {
                Ok(Some((deleted, deleted_ws_ids, deleted_wc_keys))) => match tx.commit().await {
                    Ok(_) => {
                        for ws_id in deleted_ws_ids {
                            self.workspace_names.remove(&ws_id);
                        }
                        if !deleted_wc_keys.is_empty() {
                            self.synthetic_wc_sizes
                                .retain(|(k, _), _| !deleted_wc_keys.contains(k));
                        }
                        return Ok(deleted > 0);
                    }
                    Err(TxExecError::Aborted(_)) if retry < MAX_SPANNER_TX_RETRIES => {
                        prev_tx_id = tx.take_tx_id();
                        self.client.record_tx_retry();
                        tokio::time::sleep(retry_backoff(retry)).await;
                        continue;
                    }
                    Err(TxExecError::Aborted(msg)) => {
                        return Err(StoreError::SerializationConflict(msg));
                    }
                    Err(TxExecError::SessionExpired) => {
                        self.client.invalidate_session(&session_used).await;
                        continue;
                    }
                    Err(TxExecError::Domain(e)) => return Err(e),
                },
                Ok(None) => {
                    tx.rollback().await;
                    return Ok(false);
                }
                Err(TxExecError::Aborted(_)) if retry < MAX_SPANNER_TX_RETRIES => {
                    prev_tx_id = tx.take_tx_id();
                    tx.rollback().await;
                    self.client.record_tx_retry();
                    tokio::time::sleep(retry_backoff(retry)).await;
                    continue;
                }
                Err(TxExecError::Aborted(msg)) => {
                    tx.rollback().await;
                    return Err(StoreError::SerializationConflict(msg));
                }
                Err(TxExecError::SessionExpired) => {
                    tx.rollback().await;
                    self.client.invalidate_session(&session_used).await;
                    continue;
                }
                Err(TxExecError::Domain(e)) => {
                    tx.rollback().await;
                    return Err(e);
                }
            }
        }
        unreachable!()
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
            let key = blob_object_key(&sha256);
            self.blob_store
                .put_object(&key, bytes.clone(), &sha256)
                .await?;
            (None, Some(key))
        } else {
            (Some(content), None)
        };

        self.execute_single_dml_retry(
            "INSERT OR IGNORE INTO CcObjects \
             (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256) \
             VALUES (@project_id, @object_id, 'blob', @git_bytes, @blob_key, @size_bytes, @sha256)",
            ParamMap::new()
                .with_string("project_id", project_id)
                .with_bytes("object_id", object_id)
                .with_opt_bytes("git_bytes", inline_opt)
                .with_opt_string("blob_key", blob_key_opt.as_deref())
                .with_i64("size_bytes", size_bytes)
                .with_bytes("sha256", &sha256),
        )
        .await?;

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
        let ordered = dedup_and_sort_blobs(blobs);
        let mut prepared: Vec<PreparedBlobMutation<'_>> = Vec::with_capacity(ordered.len());
        let mut spill_jobs: Vec<(String, Bytes, [u8; 32])> = Vec::new();
        let mut seen_spill_keys: BTreeSet<String> = BTreeSet::new();

        for (object_id, content, sha256) in ordered {
            if self.cache.get_blob(project_id, object_id).is_some() {
                continue;
            }
            let blob_key = if content.len() > self.inline_threshold_bytes {
                let key = blob_object_key(&sha256);
                if seen_spill_keys.insert(key.clone()) {
                    spill_jobs.push((key.clone(), Bytes::copy_from_slice(content), sha256));
                }
                Some(key)
            } else {
                None
            };
            prepared.push(PreparedBlobMutation {
                object_id,
                content,
                sha256,
                blob_key,
            });
        }

        if prepared.is_empty() {
            return Ok(());
        }

        // Write-before-publish: parallelize blob-store spills with bounded concurrency before
        // committing any `CcObjects` mutations.
        if !spill_jobs.is_empty() {
            let blob_store = Arc::clone(&self.blob_store);
            futures::stream::iter(spill_jobs.into_iter().map(|(key, bytes, sha256)| {
                let blob_store = Arc::clone(&blob_store);
                async move { blob_store.put_object(&key, bytes, &sha256).await }
            }))
            .buffer_unordered(SPANNER_BLOB_SPILL_CONCURRENCY)
            .try_collect::<Vec<()>>()
            .await?;
        }

        let chunks = build_blob_mutation_chunks(
            project_id,
            &prepared,
            MAX_SPANNER_MUTATIONS_PER_COMMIT,
            MAX_SPANNER_COMMIT_PAYLOAD_BYTES,
        );
        for chunk in chunks {
            self.commit_mutations_retry(chunk).await?;
        }

        for blob in prepared {
            let bytes = Bytes::copy_from_slice(blob.content);
            self.cache
                .put_blob(project_id, blob.object_id, bytes.clone(), blob.sha256);
            self.cas_mirror.enqueue_blob(blob.sha256, bytes);
        }
        Ok(())
    }

    async fn get_blob(&self, project_id: &str, object_id: &[u8]) -> StoreResult<Option<Bytes>> {
        if let Some((bytes, _)) = self.cache.get_blob(project_id, object_id) {
            return Ok(Some(bytes));
        }
        let rs = self
            .client
            .query_strong(
                "SELECT git_bytes, blob_key, sha256 FROM CcObjects \
                 WHERE project_id = @project_id AND object_id = @object_id AND kind = 'blob'",
                ParamMap::new()
                    .with_string("project_id", project_id)
                    .with_bytes("object_id", object_id),
            )
            .await?;
        let Some(row) = rs.rows.first() else {
            return Ok(None);
        };
        let view = RowView::new(&row.values);
        let inline_bytes = view.get_opt_bytes(0)?;
        let blob_key = view.get_opt_string(1)?;
        let db_sha256 = view.get_opt_bytes(2)?;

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
                "corrupt CcObjects blob row {}: neither git_bytes nor blob_key set",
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
        let rs = self
            .client
            .query_strong(
                "SELECT git_bytes, blob_key, sha256 FROM CcObjects \
                 WHERE project_id = @project_id AND object_id = @object_id AND kind = 'blob'",
                ParamMap::new()
                    .with_string("project_id", project_id)
                    .with_bytes("object_id", object_id),
            )
            .await?;
        let Some(row) = rs.rows.first() else {
            return Ok(None);
        };
        let view = RowView::new(&row.values);
        let inline_bytes = view.get_opt_bytes(0)?;
        let blob_key = view.get_opt_string(1)?;
        let db_sha256 = view.get_opt_bytes(2)?;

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
                "corrupt CcObjects blob row {}: neither git_bytes nor blob_key set",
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
        let rs = self
            .client
            .query_strong(
                "SELECT sha256, size_bytes FROM CcObjects \
                 WHERE project_id = @project_id AND object_id = @object_id AND kind = 'blob'",
                ParamMap::new()
                    .with_string("project_id", project_id)
                    .with_bytes("object_id", object_id),
            )
            .await?;
        let Some(row) = rs.rows.first() else {
            return Ok(None);
        };
        let view = RowView::new(&row.values);
        let sha_vec = view.get_opt_bytes(0)?.ok_or_else(|| {
            StoreError::Internal(format!(
                "blob row {} missing sha256 column",
                hex::encode(object_id)
            ))
        })?;
        let size_bytes = view.get_i64(1)?;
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
        self.execute_single_dml_retry(
            "INSERT OR IGNORE INTO CcObjects \
             (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256) \
             VALUES (@project_id, @object_id, 'symlink', @git_bytes, NULL, @size_bytes, NULL)",
            ParamMap::new()
                .with_string("project_id", project_id)
                .with_bytes("object_id", object_id)
                .with_bytes("git_bytes", target_bytes)
                .with_i64("size_bytes", target_bytes.len() as i64),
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
        let rs = self
            .client
            .query_strong(
                "SELECT git_bytes FROM CcObjects \
                 WHERE project_id = @project_id AND object_id = @object_id AND kind = 'symlink'",
                ParamMap::new()
                    .with_string("project_id", project_id)
                    .with_bytes("object_id", object_id),
            )
            .await?;
        let Some(row) = rs.rows.first() else {
            return Ok(None);
        };
        let raw = RowView::new(&row.values).get_opt_bytes(0)?.ok_or_else(|| {
            StoreError::Internal(format!(
                "symlink {} missing git_bytes",
                hex::encode(object_id)
            ))
        })?;
        let target = String::from_utf8(raw)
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
        self.put_trees_batch(project_id, &[(object_id, git_tree_bytes, entries)])
            .await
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
        let uncached: Vec<(&[u8], &[u8], &[TreeEntry])> = ordered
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

        let mut prepared = Vec::with_capacity(uncached.len());
        for (object_id, git_tree_bytes, entries) in uncached {
            let edges = extract_tree_entry_edges(format, git_tree_bytes, entries)?;
            prepared.push(PreparedTreeMutation {
                object_id,
                git_tree_bytes,
                edges,
            });
        }

        let chunks = build_tree_mutation_chunks(
            project_id,
            &prepared,
            MAX_SPANNER_MUTATIONS_PER_COMMIT,
            MAX_SPANNER_COMMIT_PAYLOAD_BYTES,
        );
        for chunk in chunks {
            self.commit_mutations_retry(chunk).await?;
        }

        for tree in prepared {
            self.cache.put_tree_bytes(
                project_id,
                tree.object_id,
                Bytes::copy_from_slice(tree.git_tree_bytes),
            );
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

        let rs = self
            .client
            .query_strong(
                "SELECT git_bytes FROM CcObjects \
                 WHERE project_id = @project_id AND object_id = @object_id AND kind = 'tree'",
                ParamMap::new()
                    .with_string("project_id", project_id)
                    .with_bytes("object_id", object_id),
            )
            .await?;
        let Some(row) = rs.rows.first() else {
            return Ok(None);
        };
        let raw = RowView::new(&row.values).get_opt_bytes(0)?.ok_or_else(|| {
            StoreError::Internal(format!("tree {} missing git_bytes", hex::encode(object_id)))
        })?;
        let bytes = Bytes::from(raw);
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
        let (primary_root_tree, parent_edges, tree_edges) =
            extract_commit_edges(&extras.commit_proto);

        let mut prev_tx_id: Option<Vec<u8>> = None;
        let mut inserted_count = 0i64;

        for retry in 0..=MAX_SPANNER_TX_RETRIES {
            let mut tx = self.client.new_rw_tx(prev_tx_id.as_deref()).await?;
            let session_used = tx.session.clone();

            let step: Result<i64, TxExecError> = async {
                let mut base_stmts = Vec::with_capacity(2 + parent_edges.len() + tree_edges.len());
                base_stmts.push(dml_stmt(
                    "INSERT OR IGNORE INTO CcObjects \
                     (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256) \
                     VALUES (@project_id, @object_id, 'commit', @git_bytes, NULL, @size_bytes, NULL)",
                    ParamMap::new()
                        .with_string("project_id", project_id)
                        .with_bytes("object_id", object_id)
                        .with_bytes("git_bytes", git_commit_bytes)
                        .with_i64("size_bytes", size_bytes),
                ));
                base_stmts.push(dml_stmt(
                    "INSERT OR IGNORE INTO CcCommits \
                     (project_id, commit_id, change_id, root_tree_id, author_repo_id, actor_sub, actor_uid, data, created_at) \
                     VALUES (@project_id, @commit_id, @change_id, @root_tree_id, @author_repo_id, @actor_sub, @actor_uid, @data, @created_at)",
                    ParamMap::new()
                        .with_string("project_id", project_id)
                        .with_bytes("commit_id", object_id)
                        .with_bytes("change_id", &extras.change_id)
                        .with_opt_bytes("root_tree_id", primary_root_tree.as_deref())
                        .with_string("author_repo_id", &extras.author_repo_id)
                        .with_opt_string("actor_sub", extras.actor_sub.as_deref())
                        .with_opt_string("actor_uid", extras.actor_uid.as_deref())
                        .with_bytes("data", &proto_data)
                        .with_timestamp("created_at", created_at),
                ));

                for (parent_id, parent_order) in &parent_edges {
                    base_stmts.push(dml_stmt(
                        "INSERT OR IGNORE INTO CcCommitParents \
                         (project_id, commit_id, parent_commit_id, parent_order) \
                         VALUES (@project_id, @commit_id, @parent_commit_id, @parent_order)",
                        ParamMap::new()
                            .with_string("project_id", project_id)
                            .with_bytes("commit_id", object_id)
                            .with_bytes("parent_commit_id", parent_id)
                            .with_i64("parent_order", *parent_order),
                    ));
                }

                for tree_id in &tree_edges {
                    base_stmts.push(dml_stmt(
                        "INSERT OR IGNORE INTO CcCommitTrees \
                         (project_id, commit_id, tree_id) \
                         VALUES (@project_id, @commit_id, @tree_id)",
                        ParamMap::new()
                            .with_string("project_id", project_id)
                            .with_bytes("commit_id", object_id)
                            .with_bytes("tree_id", tree_id),
                    ));
                }

                let mut commit_inserted = 0i64;
                for (chunk_idx, chunk) in base_stmts.chunks(BATCH_DML_CHUNK_SIZE).enumerate() {
                    let counts = tx.batch_dml(chunk.to_vec()).await?;
                    if chunk_idx == 0 && counts.len() >= 2 {
                        commit_inserted = counts[1];
                    }
                }

                if commit_inserted == 0 {
                    let existing = tx
                        .query(
                            "SELECT change_id, data FROM CcCommits \
                             WHERE project_id = @project_id AND commit_id = @commit_id",
                            ParamMap::new()
                                .with_string("project_id", project_id)
                                .with_bytes("commit_id", object_id),
                        )
                        .await?;
                    let Some(row) = existing.rows.first() else {
                        return Err(TxExecError::Domain(StoreError::Internal(format!(
                            "commit {} vanished after conflict",
                            hex::encode(object_id)
                        ))));
                    };
                    let view = RowView::new(&row.values);
                    let existing_change_id = view.get_bytes(0)?;
                    let existing_data = view.get_bytes(1)?;
                    if existing_change_id != extras.change_id || existing_data != proto_data {
                        return Err(TxExecError::Domain(StoreError::AlreadyExists(format!(
                            "commit extras mismatch for commit {}",
                            hex::encode(object_id)
                        ))));
                    }
                }

                Ok(commit_inserted)
            }
            .await;

            match step {
                Ok(n) => match tx.commit().await {
                    Ok(_) => {
                        inserted_count = n;
                        break;
                    }
                    Err(TxExecError::Aborted(_)) if retry < MAX_SPANNER_TX_RETRIES => {
                        prev_tx_id = tx.take_tx_id();
                        self.client.record_tx_retry();
                        tokio::time::sleep(retry_backoff(retry)).await;
                        continue;
                    }
                    Err(TxExecError::Aborted(msg)) => {
                        return Err(StoreError::SerializationConflict(msg));
                    }
                    Err(TxExecError::SessionExpired) => {
                        self.client.invalidate_session(&session_used).await;
                        continue;
                    }
                    Err(TxExecError::Domain(e)) => return Err(e),
                },
                Err(TxExecError::Aborted(_)) if retry < MAX_SPANNER_TX_RETRIES => {
                    prev_tx_id = tx.take_tx_id();
                    tx.rollback().await;
                    self.client.record_tx_retry();
                    tokio::time::sleep(retry_backoff(retry)).await;
                    continue;
                }
                Err(TxExecError::Aborted(msg)) => {
                    tx.rollback().await;
                    return Err(StoreError::SerializationConflict(msg));
                }
                Err(TxExecError::SessionExpired) => {
                    tx.rollback().await;
                    self.client.invalidate_session(&session_used).await;
                    continue;
                }
                Err(TxExecError::Domain(e)) => {
                    tx.rollback().await;
                    return Err(e);
                }
            }
        }

        if inserted_count > 0 {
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
        let mut prepared = Vec::with_capacity(ordered.len());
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
            let (primary_root_tree, parent_edges, tree_edges) =
                extract_commit_edges(&row.extras.commit_proto);
            prepared.push(PreparedCommitMutation {
                object_id: row.object_id,
                git_commit_bytes: row.git_bytes,
                extras: row.extras,
                proto_data: row.proto_data,
                primary_root_tree,
                parent_edges,
                tree_edges,
            });
        }
        if prepared.is_empty() {
            return Ok(());
        }

        let groups = build_commit_mutation_groups(
            project_id,
            &prepared,
            MAX_SPANNER_MUTATIONS_PER_COMMIT,
            MAX_SPANNER_COMMIT_PAYLOAD_BYTES,
        );
        let mut newly_inserted = 0usize;
        for group in groups {
            let mut active: Vec<PreparedCommitMutation<'_>> = Vec::new();
            let mut active_chunks = group.chunks;
            let mut is_initial = true;
            let mut committed_group = false;

            for _ in 0..=MAX_SPANNER_TX_RETRIES {
                let slice: &[PreparedCommitMutation<'_>] = if is_initial {
                    &prepared[group.commit_range.clone()]
                } else {
                    &active
                };
                if slice.is_empty() || active_chunks.is_empty() {
                    committed_group = true;
                    break;
                }
                let mut chunks_iter = active_chunks.into_iter();
                let first_chunk = chunks_iter.next().expect("non-empty commit chunk group");
                match self.commit_mutations_retry(first_chunk).await {
                    Ok(_) => {
                        for tail_chunk in chunks_iter {
                            self.commit_mutations_retry(tail_chunk).await?;
                        }
                        newly_inserted += slice.len();
                        committed_group = true;
                        break;
                    }
                    Err(StoreError::AlreadyExists(_)) => {
                        let ids: Vec<&[u8]> = slice.iter().map(|c| c.object_id).collect();
                        let existing = self
                            .fetch_existing_commits_for_conflict(project_id, &ids)
                            .await?;
                        let remaining_idx = filter_existing_commits_on_conflict(slice, &existing)?;
                        if remaining_idx.is_empty() {
                            committed_group = true;
                            break;
                        }
                        if remaining_idx.len() == slice.len() {
                            return Err(StoreError::Internal(
                                "Spanner CcCommits Insert returned AlreadyExists but matching rows were not found"
                                    .into(),
                            ));
                        }
                        let next_active: Vec<PreparedCommitMutation<'_>> = remaining_idx
                            .into_iter()
                            .map(|i| slice[i].clone())
                            .collect();
                        active = next_active;
                        is_initial = false;
                        active_chunks = build_commit_mutation_chunks(
                            project_id,
                            &active,
                            MAX_SPANNER_MUTATIONS_PER_COMMIT,
                            MAX_SPANNER_COMMIT_PAYLOAD_BYTES,
                        );
                    }
                    Err(e) => return Err(e),
                }
            }
            if !committed_group {
                return Err(StoreError::SerializationConflict(
                    "Spanner put_commits_batch exceeded concurrent conflict retry budget".into(),
                ));
            }
        }

        for _ in 0..newly_inserted {
            self.metrics.record_commit(project_id);
        }
        for commit in prepared {
            let weight = commit.git_commit_bytes.len().max(commit.proto_data.len());
            self.cache.put_commit_extras(
                project_id,
                commit.object_id,
                Arc::new(commit.extras.clone()),
                weight,
            );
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
        let rs = self
            .client
            .query_strong(
                "SELECT change_id, data, author_repo_id, actor_sub, actor_uid, created_at \
                 FROM CcCommits WHERE project_id = @project_id AND commit_id = @commit_id",
                ParamMap::new()
                    .with_string("project_id", project_id)
                    .with_bytes("commit_id", object_id),
            )
            .await?;
        let Some(row) = rs.rows.first() else {
            return Ok(None);
        };
        let view = RowView::new(&row.values);
        let change_id = view.get_bytes(0)?;
        let data = view.get_bytes(1)?;
        let author_repo_id = view.get_string(2)?;
        let actor_sub = view.get_opt_string(3)?;
        let actor_uid = view.get_opt_string(4)?;
        let created_at_unix_ms = view.get_timestamp_ms(5)?;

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
            created_at_unix_ms,
        };
        self.cache
            .put_commit_extras(project_id, object_id, Arc::new(extras.clone()), weight);
        Ok(Some(extras))
    }

    async fn count_commits(&self, project_id: Option<&str>) -> StoreResult<i64> {
        let rs = match project_id {
            Some(pid) if !pid.is_empty() => {
                self.client
                    .query_strong(
                        "SELECT COUNT(*) FROM CcCommits WHERE project_id = @project_id",
                        ParamMap::new().with_string("project_id", pid),
                    )
                    .await?
            }
            _ => {
                self.client
                    .query_strong("SELECT COUNT(*) FROM CcCommits", ParamMap::new())
                    .await?
            }
        };
        match rs.rows.first() {
            Some(row) => RowView::new(&row.values).get_i64(0),
            None => Ok(0),
        }
    }

    async fn ping(&self) -> StoreResult<()> {
        let rs = self
            .client
            .query_strong("SELECT 1", ParamMap::new())
            .await?;
        if rs.rows.is_empty() {
            return Err(StoreError::Internal(
                "Spanner SELECT 1 returned no rows".into(),
            ));
        }
        Ok(())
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
        validate_blob_key_path(blob_key)?;
        let size_i64 = i64::try_from(size_bytes).map_err(|_| {
            StoreError::InvalidArgument(format!("blob size {size_bytes} exceeds i64::MAX"))
        })?;
        self.execute_single_dml_retry(
            "INSERT OR IGNORE INTO CcObjects \
             (project_id, object_id, kind, git_bytes, blob_key, size_bytes, sha256) \
             VALUES (@project_id, @object_id, 'blob', NULL, @blob_key, @size_bytes, @sha256)",
            ParamMap::new()
                .with_string("project_id", project_id)
                .with_bytes("object_id", object_id)
                .with_string("blob_key", blob_key)
                .with_i64("size_bytes", size_i64)
                .with_bytes("sha256", &sha256),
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
        let rs = if let Some(hi) = high {
            self.client
                .query_strong(
                    "SELECT commit_id FROM CcCommits \
                     WHERE project_id = @project_id AND commit_id >= @low AND commit_id < @high \
                     ORDER BY commit_id ASC LIMIT @limit",
                    ParamMap::new()
                        .with_string("project_id", project_id)
                        .with_bytes("low", low)
                        .with_bytes("high", hi)
                        .with_i64("limit", limit_i64),
                )
                .await?
        } else {
            self.client
                .query_strong(
                    "SELECT commit_id FROM CcCommits \
                     WHERE project_id = @project_id AND commit_id >= @low \
                     ORDER BY commit_id ASC LIMIT @limit",
                    ParamMap::new()
                        .with_string("project_id", project_id)
                        .with_bytes("low", low)
                        .with_i64("limit", limit_i64),
                )
                .await?
        };
        let mut out = Vec::with_capacity(rs.rows.len());
        for row in &rs.rows {
            out.push(RowView::new(&row.values).get_bytes(0)?);
        }
        Ok(out)
    }

    async fn graph_commit_ancestors(
        &self,
        project_id: &str,
        commit_id: &[u8],
        max_depth: u32,
    ) -> StoreResult<Vec<Vec<u8>>> {
        let depth = max_depth.clamp(1, 64) as usize;
        let rows = self.commit_ancestors(project_id, commit_id, depth).await?;
        Ok(rows.into_iter().map(|(cid, _)| cid).collect())
    }

    async fn graph_tree_objects(
        &self,
        project_id: &str,
        root_tree_id: &[u8],
        max_depth: u32,
    ) -> StoreResult<Vec<Vec<u8>>> {
        let depth = max_depth.clamp(1, 16) as usize;
        self.tree_objects(project_id, root_tree_id, depth).await
    }

    async fn graph_commit_parents(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> StoreResult<Vec<Vec<u8>>> {
        self.commit_parents_gql(project_id, commit_id).await
    }
}

// ---------------------------------------------------------------------------
// OpStore Implementation
// ---------------------------------------------------------------------------

#[async_trait]
impl OpStore for SpannerGraphStore {
    async fn get_operation(&self, repo_id: &str, op_id: &[u8]) -> StoreResult<Option<Operation>> {
        if let Some(op) = self.cache.get_operation(repo_id, op_id) {
            return Ok(Some(op));
        }
        let repo_key = compute_repo_key(repo_id);
        let rs = self
            .client
            .query_strong(
                "SELECT data FROM CcOperations WHERE repo_key = @repo_key AND op_id = @op_id",
                ParamMap::new()
                    .with_bytes("repo_key", &repo_key)
                    .with_bytes("op_id", op_id),
            )
            .await?;
        let Some(row) = rs.rows.first() else {
            return Ok(None);
        };
        let data = RowView::new(&row.values).get_bytes(0)?;
        let op = Operation::decode(data.as_slice())
            .map_err(|e| StoreError::Internal(format!("decode Operation proto: {e}")))?;
        self.cache.put_operation(repo_id, op_id, op.clone());
        Ok(Some(op))
    }

    async fn put_operation(&self, repo_id: &str, op_id: &[u8], op: &Operation) -> StoreResult<()> {
        let repo_key = compute_repo_key(repo_id);
        let data = op.encode_to_vec();
        let created_at = op
            .metadata
            .as_ref()
            .filter(|m| m.end_time_millis > 0)
            .map(|m| ms_to_utc(m.end_time_millis))
            .unwrap_or_else(Utc::now);
        let parent_edges = extract_operation_parent_edges(op);

        let mut stmts = Vec::with_capacity(1 + parent_edges.len());
        stmts.push(dml_stmt(
            "INSERT OR IGNORE INTO CcOperations (repo_key, op_id, view_id, data, created_at) \
             VALUES (@repo_key, @op_id, @view_id, @data, @created_at)",
            ParamMap::new()
                .with_bytes("repo_key", &repo_key)
                .with_bytes("op_id", op_id)
                .with_bytes("view_id", &op.view_id)
                .with_bytes("data", &data)
                .with_timestamp("created_at", created_at),
        ));
        for (parent_op_id, parent_order) in &parent_edges {
            stmts.push(dml_stmt(
                "INSERT OR IGNORE INTO CcOperationParents \
                 (repo_key, op_id, parent_op_id, parent_order) \
                 VALUES (@repo_key, @op_id, @parent_op_id, @parent_order)",
                ParamMap::new()
                    .with_bytes("repo_key", &repo_key)
                    .with_bytes("op_id", op_id)
                    .with_bytes("parent_op_id", parent_op_id)
                    .with_i64("parent_order", *parent_order),
            ));
        }

        // Insert CcOperations and interleaved CcOperationParents atomically in ONE transaction.
        self.execute_batch_dml_retry(&stmts).await?;
        self.cache.put_operation(repo_id, op_id, op.clone());
        Ok(())
    }

    async fn get_view(&self, _repo_id: &str, view_id: &[u8]) -> StoreResult<Option<View>> {
        if let Some(view) = self.cache.get_view(view_id) {
            return Ok(Some(view));
        }
        let rs = self
            .client
            .query_strong(
                "SELECT data FROM CcViews WHERE view_id = @view_id",
                ParamMap::new().with_bytes("view_id", view_id),
            )
            .await?;
        let Some(row) = rs.rows.first() else {
            return Ok(None);
        };
        let data = RowView::new(&row.values).get_bytes(0)?;
        let view = View::decode(data.as_slice())
            .map_err(|e| StoreError::Internal(format!("decode View proto: {e}")))?;
        self.cache.put_view(view_id, view.clone());
        Ok(Some(view))
    }

    async fn put_view(&self, _repo_id: &str, view_id: &[u8], view: &View) -> StoreResult<()> {
        let data = view.encode_to_vec();
        self.execute_single_dml_retry(
            "INSERT OR IGNORE INTO CcViews (view_id, data) VALUES (@view_id, @data)",
            ParamMap::new()
                .with_bytes("view_id", view_id)
                .with_bytes("data", &data),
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
        let rs = if let Some(hi) = high {
            self.client
                .query_strong(
                    "SELECT op_id FROM CcOperations \
                     WHERE repo_key = @repo_key AND op_id >= @low AND op_id < @high \
                     ORDER BY op_id ASC LIMIT @limit",
                    ParamMap::new()
                        .with_bytes("repo_key", &repo_key)
                        .with_bytes("low", low)
                        .with_bytes("high", hi)
                        .with_i64("limit", limit_i64),
                )
                .await?
        } else {
            self.client
                .query_strong(
                    "SELECT op_id FROM CcOperations \
                     WHERE repo_key = @repo_key AND op_id >= @low \
                     ORDER BY op_id ASC LIMIT @limit",
                    ParamMap::new()
                        .with_bytes("repo_key", &repo_key)
                        .with_bytes("low", low)
                        .with_i64("limit", limit_i64),
                )
                .await?
        };
        let mut out = Vec::with_capacity(rs.rows.len());
        for row in &rs.rows {
            out.push(RowView::new(&row.values).get_bytes(0)?);
        }
        Ok(out)
    }
}

// ---------------------------------------------------------------------------
// OpHeadsStore Implementation (Lock-Free Point Mutations + SERIALIZABLE CAS)
// ---------------------------------------------------------------------------

#[async_trait]
impl OpHeadsStore for SpannerGraphStore {
    async fn get_op_heads(&self, repo_id: &str) -> StoreResult<Vec<Vec<u8>>> {
        let repo_key = compute_repo_key(repo_id);
        let rs = self
            .client
            .query_strong(
                "SELECT op_id FROM CcOpHeads WHERE repo_key = @repo_key ORDER BY op_id ASC",
                ParamMap::new().with_bytes("repo_key", &repo_key),
            )
            .await?;
        if rs.rows.is_empty() {
            Ok(vec![ROOT_OPERATION_ID_BYTES.to_vec()])
        } else {
            let mut out = Vec::with_capacity(rs.rows.len());
            for row in &rs.rows {
                out.push(RowView::new(&row.values).get_bytes(0)?);
            }
            Ok(out)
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

        // Lock-free point row mutations with zero whole-repo range SELECT inside the write tx.
        let mut stmts = Vec::with_capacity(sorted_removes.len() + 1);
        for old_id in &sorted_removes {
            stmts.push(dml_stmt(
                "DELETE FROM CcOpHeads WHERE repo_key = @repo_key AND op_id = @op_id",
                ParamMap::new()
                    .with_bytes("repo_key", &repo_key)
                    .with_bytes("op_id", old_id),
            ));
        }
        stmts.push(dml_stmt(
            "INSERT OR IGNORE INTO CcOpHeads (repo_key, op_id) VALUES (@repo_key, @op_id)",
            ParamMap::new()
                .with_bytes("repo_key", &repo_key)
                .with_bytes("op_id", new_id),
        ));
        self.execute_batch_dml_retry(&stmts).await?;

        // Read sorted live heads outside the write transaction so no range lock is held.
        let rs = self
            .client
            .query_strong(
                "SELECT op_id FROM CcOpHeads WHERE repo_key = @repo_key ORDER BY op_id ASC",
                ParamMap::new().with_bytes("repo_key", &repo_key),
            )
            .await?;
        let mut heads = Vec::with_capacity(rs.rows.len());
        for row in &rs.rows {
            heads.push(RowView::new(&row.values).get_bytes(0)?);
        }
        Ok(heads)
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
        let mut prev_tx_id: Option<Vec<u8>> = None;

        for retry in 0..=MAX_SPANNER_TX_RETRIES {
            let mut tx = self.client.new_rw_tx(prev_tx_id.as_deref()).await?;
            let session_used = tx.session.clone();
            let step: Result<(), TxExecError> = async {
                let rs = tx
                    .query(
                        "SELECT op_id FROM CcOpHeads WHERE repo_key = @repo_key ORDER BY op_id ASC",
                        ParamMap::new().with_bytes("repo_key", &repo_key),
                    )
                    .await?;
                let mut live = Vec::with_capacity(rs.rows.len());
                for row in &rs.rows {
                    live.push(RowView::new(&row.values).get_bytes(0)?);
                }
                if live.as_slice() != expected_heads {
                    return Err(TxExecError::Domain(StoreError::SerializationConflict(format!(
                        "op heads CAS mismatch on repo {repo_id:?}: expected {} head(s), found {} live head(s)",
                        expected_heads.len(),
                        live.len()
                    ))));
                }

                let mut stmts = Vec::with_capacity(deletes.len() + usize::from(!new_already_expected));
                for old_id in &deletes {
                    stmts.push(dml_stmt(
                        "DELETE FROM CcOpHeads WHERE repo_key = @repo_key AND op_id = @op_id",
                        ParamMap::new()
                            .with_bytes("repo_key", &repo_key)
                            .with_bytes("op_id", old_id),
                    ));
                }
                if !new_already_expected {
                    stmts.push(dml_stmt(
                        "INSERT OR IGNORE INTO CcOpHeads (repo_key, op_id) VALUES (@repo_key, @op_id)",
                        ParamMap::new()
                            .with_bytes("repo_key", &repo_key)
                            .with_bytes("op_id", new_head),
                    ));
                }

                let mut deleted_checked = 0usize;
                for chunk in stmts.chunks(BATCH_DML_CHUNK_SIZE) {
                    let counts = tx.batch_dml(chunk.to_vec()).await?;
                    for count in counts {
                        if deleted_checked < deletes.len() {
                            if count != 1 {
                                return Err(TxExecError::Domain(
                                    StoreError::SerializationConflict(format!(
                                        "op head {} changed concurrently during CAS on repo {repo_id:?}",
                                        hex::encode(&deletes[deleted_checked])
                                    )),
                                ));
                            }
                            deleted_checked += 1;
                        }
                    }
                }
                Ok(())
            }
            .await;

            match step {
                Ok(()) => match tx.commit().await {
                    Ok(_) => return Ok(()),
                    Err(TxExecError::Aborted(_)) if retry < MAX_SPANNER_TX_RETRIES => {
                        prev_tx_id = tx.take_tx_id();
                        self.client.record_tx_retry();
                        tokio::time::sleep(retry_backoff(retry)).await;
                        continue;
                    }
                    Err(TxExecError::Aborted(msg)) => {
                        return Err(StoreError::SerializationConflict(msg));
                    }
                    Err(TxExecError::SessionExpired) => {
                        self.client.invalidate_session(&session_used).await;
                        continue;
                    }
                    Err(TxExecError::Domain(e)) => return Err(e),
                },
                Err(TxExecError::Aborted(_)) if retry < MAX_SPANNER_TX_RETRIES => {
                    prev_tx_id = tx.take_tx_id();
                    tx.rollback().await;
                    self.client.record_tx_retry();
                    tokio::time::sleep(retry_backoff(retry)).await;
                    continue;
                }
                Err(TxExecError::Aborted(msg)) => {
                    tx.rollback().await;
                    return Err(StoreError::SerializationConflict(msg));
                }
                Err(TxExecError::SessionExpired) => {
                    tx.rollback().await;
                    self.client.invalidate_session(&session_used).await;
                    continue;
                }
                Err(TxExecError::Domain(e)) => {
                    tx.rollback().await;
                    return Err(e);
                }
            }
        }
        unreachable!()
    }
}

// ---------------------------------------------------------------------------
// WorkspaceStore Implementation (ISO GQL Affinity + TrueTime Lease)
// ---------------------------------------------------------------------------

#[async_trait]
impl WorkspaceStore for SpannerGraphStore {
    async fn get_workspace_state(&self, workspace_id: &str) -> StoreResult<Option<WcStateRecord>> {
        let wc_key = compute_wc_key(workspace_id);
        let rs = self
            .client
            .query_strong(
                "SELECT w.wc_key, w.workspace_id, w.project_id, w.repo_key, r.repo_id, \
                        w.workspace_name, w.wc_commit_id, w.at_op_id, w.applied_seq, \
                        w.owner_sub, w.owner_uid, w.updated_at \
                 FROM CcWorkspaces w \
                 LEFT JOIN CcRepos r ON r.repo_key = w.repo_key \
                 WHERE w.wc_key = @wc_key",
                ParamMap::new().with_bytes("wc_key", &wc_key),
            )
            .await?;
        match rs.rows.first() {
            Some(row) => Ok(Some(self.parse_wc_state_row(row)?)),
            None => Ok(None),
        }
    }

    async fn upsert_workspace_state(&self, state: &WcStateRecord) -> StoreResult<()> {
        let wc_key = compute_wc_key(&state.workspace_id);
        let repo_key = compute_repo_key(&state.repo_id);
        let updated_at = ms_to_utc(state.updated_at_unix_ms);
        self.execute_single_dml_retry(
            "INSERT OR UPDATE INTO CcWorkspaces \
             (wc_key, workspace_id, project_id, repo_key, workspace_name, wc_commit_id, \
              at_op_id, applied_seq, owner_sub, owner_uid, updated_at) \
             VALUES (@wc_key, @workspace_id, @project_id, @repo_key, @workspace_name, \
                     @wc_commit_id, @at_op_id, @applied_seq, @owner_sub, @owner_uid, @updated_at)",
            ParamMap::new()
                .with_bytes("wc_key", &wc_key)
                .with_string("workspace_id", &state.workspace_id)
                .with_string("project_id", &state.project_id)
                .with_bytes("repo_key", &repo_key)
                .with_string("workspace_name", &state.workspace_name)
                .with_bytes("wc_commit_id", &state.wc_commit_id)
                .with_bytes("at_op_id", &state.at_op_id)
                .with_i64("applied_seq", state.applied_seq)
                .with_string("owner_sub", &state.owner_sub)
                .with_opt_string("owner_uid", state.owner_uid.as_deref())
                .with_timestamp("updated_at", updated_at),
        )
        .await?;
        self.workspace_names
            .insert(state.workspace_id.clone(), state.workspace_name.clone());
        self.notifier_for(&state.workspace_id).notify_waiters();
        Ok(())
    }

    async fn delete_workspace(&self, workspace_id: &str) -> StoreResult<bool> {
        let wc_key = compute_wc_key(workspace_id);
        // CcWcChanges cascades automatically via `INTERLEAVE IN PARENT CcWorkspaces ON DELETE
        // CASCADE`.
        let stmts = vec![
            dml_stmt(
                "DELETE FROM CcWorkspaceLocks WHERE workspace_id = @workspace_id",
                ParamMap::new().with_string("workspace_id", workspace_id),
            ),
            dml_stmt(
                "DELETE FROM CcWorkspaces WHERE wc_key = @wc_key",
                ParamMap::new().with_bytes("wc_key", &wc_key),
            ),
        ];
        let counts = self.execute_batch_dml_retry(&stmts).await?;
        let deleted = counts.get(1).copied().unwrap_or(0);
        self.workspace_names.remove(workspace_id);
        self.synthetic_wc_sizes.retain(|(k, _), _| k != &wc_key);
        Ok(deleted > 0)
    }

    async fn count_active_workspaces(&self, project_id: Option<&str>) -> StoreResult<i64> {
        let rs = match project_id {
            Some(pid) if !pid.is_empty() => {
                self.client
                    .query_strong(
                        "SELECT COUNT(*) FROM CcWorkspaces WHERE project_id = @project_id",
                        ParamMap::new().with_string("project_id", pid),
                    )
                    .await?
            }
            _ => {
                self.client
                    .query_strong("SELECT COUNT(*) FROM CcWorkspaces", ParamMap::new())
                    .await?
            }
        };
        match rs.rows.first() {
            Some(row) => RowView::new(&row.values).get_i64(0),
            None => Ok(0),
        }
    }

    /// Executes native ISO GQL project affinity traversal over `JjServerMetadataGraph`.
    async fn list_projects_for_owner(&self, owner_sub: &str) -> StoreResult<Vec<String>> {
        self.list_projects_for_owner_gql(owner_sub).await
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
        let mut deduped: BTreeMap<&str, &PendingWcChange> = BTreeMap::new();
        for e in entries {
            deduped.insert(e.path.as_str(), e);
        }
        let unique_entries: Vec<&PendingWcChange> = deduped.into_values().collect();
        let mut prev_tx_id: Option<Vec<u8>> = None;

        for retry in 0..=MAX_SPANNER_TX_RETRIES {
            let mut tx = self.client.new_rw_tx(prev_tx_id.as_deref()).await?;
            let session_used = tx.session.clone();
            let step: Result<WriteChangesOutcome, TxExecError> = async {
                let state_rs = tx
                    .query(
                        "SELECT project_id, applied_seq FROM CcWorkspaces WHERE wc_key = @wc_key",
                        ParamMap::new().with_bytes("wc_key", &wc_key),
                    )
                    .await?;
                let Some(state_row) = state_rs.rows.first() else {
                    return Err(TxExecError::Domain(StoreError::NotFound(format!(
                        "workspace {workspace_id:?} not found"
                    ))));
                };
                let state_view = RowView::new(&state_row.values);
                let project_id = state_view.get_string(0)?;
                let current_applied_seq = state_view.get_i64(1)?;
                let expected_first = current_applied_seq + 1;
                if first_seq != expected_first {
                    return Err(TxExecError::Domain(StoreError::FailedPrecondition(format!(
                        "sequence gap or out-of-order WriteChanges on {workspace_id:?}: first_seq={first_seq}, expected {expected_first}"
                    ))));
                }

                let existing_rs = tx
                    .query(
                        "SELECT c.path, c.seq, c.kind, o.size_bytes \
                         FROM CcWcChanges c \
                         LEFT JOIN CcObjects o \
                           ON o.project_id = @project_id AND o.object_id = c.object_id \
                         WHERE c.wc_key = @wc_key",
                        ParamMap::new()
                            .with_bytes("wc_key", &wc_key)
                            .with_string("project_id", &project_id),
                    )
                    .await?;

                let mut candidate_sizes: BTreeMap<String, i64> = BTreeMap::new();
                for row in &existing_rs.rows {
                    let view = RowView::new(&row.values);
                    let path = view.get_string(0)?;
                    let seq = view.get_i64(1)?;
                    let kind_str = view.get_string(2)?;
                    let joined_sz = view.get_opt_i64(3)?;
                    let kind = WcChangeKind::from_db_str(&kind_str).unwrap_or(WcChangeKind::File);
                    let sz = self.resolve_pending_size(&wc_key, &path, seq, &kind, joined_sz);
                    candidate_sizes.insert(path, sz);
                }

                for e in entries {
                    let sz = if e.kind == WcChangeKind::Delete {
                        0
                    } else if e.size_bytes > 0 {
                        e.size_bytes
                    } else if let Some(ref oid) = e.object_id {
                        let oid_rs = tx
                            .query(
                                "SELECT size_bytes FROM CcObjects \
                                 WHERE project_id = @project_id AND object_id = @object_id",
                                ParamMap::new()
                                    .with_string("project_id", &project_id)
                                    .with_bytes("object_id", oid),
                            )
                            .await?;
                        match oid_rs.rows.first() {
                            Some(r) => RowView::new(&r.values).get_i64(0)?,
                            None => 0,
                        }
                    } else {
                        0
                    };
                    candidate_sizes.insert(e.path.clone(), sz);
                }

                let pending_bytes: i64 = candidate_sizes.values().sum();
                if pending_bytes > max_pending_bytes {
                    return Err(TxExecError::Domain(StoreError::ResourceExhausted(format!(
                        "workspace {workspace_id:?} pending change list ({pending_bytes} bytes) exceeds maxPendingBytes ({max_pending_bytes})"
                    ))));
                }

                let new_applied_seq = if entries.is_empty() {
                    current_applied_seq
                } else {
                    first_seq + entries.len() as i64 - 1
                };
                let now = Utc::now();

                let mut stmts = Vec::with_capacity(unique_entries.len() + 1);
                for e in &unique_entries {
                    stmts.push(dml_stmt(
                        "INSERT OR UPDATE INTO CcWcChanges (wc_key, path, seq, kind, object_id) \
                         VALUES (@wc_key, @path, @seq, @kind, @object_id)",
                        ParamMap::new()
                            .with_bytes("wc_key", &wc_key)
                            .with_string("path", &e.path)
                            .with_i64("seq", e.seq)
                            .with_string("kind", e.kind.as_str())
                            .with_opt_bytes("object_id", e.object_id.as_deref()),
                    ));
                }
                stmts.push(dml_stmt(
                    "UPDATE CcWorkspaces SET applied_seq = @applied_seq, updated_at = @updated_at \
                     WHERE wc_key = @wc_key",
                    ParamMap::new()
                        .with_bytes("wc_key", &wc_key)
                        .with_i64("applied_seq", new_applied_seq)
                        .with_timestamp("updated_at", now),
                ));

                for chunk in stmts.chunks(BATCH_DML_CHUNK_SIZE) {
                    tx.batch_dml(chunk.to_vec()).await?;
                }

                Ok(WriteChangesOutcome { applied_seq: new_applied_seq, pending_bytes })
            }
            .await;

            match step {
                Ok(outcome) => match tx.commit().await {
                    Ok(_) => {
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
                    Err(TxExecError::Aborted(_)) if retry < MAX_SPANNER_TX_RETRIES => {
                        prev_tx_id = tx.take_tx_id();
                        self.client.record_tx_retry();
                        tokio::time::sleep(retry_backoff(retry)).await;
                        continue;
                    }
                    Err(TxExecError::Aborted(msg)) => {
                        return Err(StoreError::SerializationConflict(msg));
                    }
                    Err(TxExecError::SessionExpired) => {
                        self.client.invalidate_session(&session_used).await;
                        continue;
                    }
                    Err(TxExecError::Domain(e)) => return Err(e),
                },
                Err(TxExecError::Aborted(_)) if retry < MAX_SPANNER_TX_RETRIES => {
                    prev_tx_id = tx.take_tx_id();
                    tx.rollback().await;
                    self.client.record_tx_retry();
                    tokio::time::sleep(retry_backoff(retry)).await;
                    continue;
                }
                Err(TxExecError::Aborted(msg)) => {
                    tx.rollback().await;
                    return Err(StoreError::SerializationConflict(msg));
                }
                Err(TxExecError::SessionExpired) => {
                    tx.rollback().await;
                    self.client.invalidate_session(&session_used).await;
                    continue;
                }
                Err(TxExecError::Domain(e)) => {
                    tx.rollback().await;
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
        let holder_id = Uuid::new_v4().to_string();
        acquire_workspace_lease(
            &self.client,
            workspace_id,
            &holder_id,
            WORKSPACE_LEASE_TTL,
            WORKSPACE_LEASE_ACQUIRE_TIMEOUT,
        )
        .await?;
        let held = Arc::new(HeldWorkspaceLease {
            expected_version: None,
        });
        self.held_leases
            .insert(workspace_id.to_string(), held.clone());
        Ok(Box::new(SpannerWorkspaceLockGuard {
            workspace_id: workspace_id.to_string(),
            holder_id,
            client: self.client.clone(),
            held,
            registry: self.held_leases.clone(),
            local_guard: Some(local_guard),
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
        let holder_id = Uuid::new_v4().to_string();
        acquire_workspace_lease(
            &self.client,
            workspace_id,
            &holder_id,
            WORKSPACE_LEASE_TTL,
            WORKSPACE_LEASE_ACQUIRE_TIMEOUT,
        )
        .await?;

        let rec = match self.get_workspace_state(workspace_id).await {
            Ok(Some(rec)) => rec,
            Ok(None) => {
                let _ = release_workspace_lease(&self.client, workspace_id, &holder_id).await;
                drop(local_guard);
                return Ok(None);
            }
            Err(err) => {
                let _ = release_workspace_lease(&self.client, workspace_id, &holder_id).await;
                drop(local_guard);
                return Err(err);
            }
        };

        let held = Arc::new(HeldWorkspaceLease {
            expected_version: Some((rec.wc_commit_id.clone(), rec.at_op_id.clone())),
        });
        self.held_leases
            .insert(workspace_id.to_string(), held.clone());
        let guard: Box<dyn WorkspaceLockGuard> = Box::new(SpannerWorkspaceLockGuard {
            workspace_id: workspace_id.to_string(),
            holder_id,
            client: self.client.clone(),
            held,
            registry: self.held_leases.clone(),
            local_guard: Some(local_guard),
            rt_handle: self.rt_handle.clone(),
        });
        Ok(Some((guard, rec)))
    }

    async fn lock_workspace_for_open(
        &self,
        workspace_id: &str,
        _project_id: &str,
        _repo_id: &str,
        _owner_sub: &str,
        _owner_uid: Option<&str>,
    ) -> StoreResult<Box<dyn WorkspaceLockGuard>> {
        self.lock_workspace(workspace_id).await
    }

    async fn list_pending_changes(&self, workspace_id: &str) -> StoreResult<Vec<PendingWcChange>> {
        let wc_key = compute_wc_key(workspace_id);
        let rs = self
            .client
            .query_strong(
                "SELECT c.path, c.seq, c.kind, c.object_id, o.size_bytes \
                 FROM CcWcChanges c \
                 JOIN CcWorkspaces s ON s.wc_key = c.wc_key \
                 LEFT JOIN CcObjects o \
                   ON o.project_id = s.project_id AND o.object_id = c.object_id \
                 WHERE c.wc_key = @wc_key \
                 ORDER BY c.path ASC",
                ParamMap::new().with_bytes("wc_key", &wc_key),
            )
            .await?;

        let mut out = Vec::with_capacity(rs.rows.len());
        for row in &rs.rows {
            let view = RowView::new(&row.values);
            let path = view.get_string(0)?;
            let seq = view.get_i64(1)?;
            let kind_str = view.get_string(2)?;
            let object_id = view.get_opt_bytes(3)?;
            let joined_sz = view.get_opt_i64(4)?;
            let kind = WcChangeKind::from_db_str(&kind_str).ok_or_else(|| {
                StoreError::Internal(format!("unknown WcChangeKind {kind_str:?} in CcWcChanges"))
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
        self.commit_workspace_snapshot_inner(workspace_id, state, snapshotted_max_seq, None)
            .await
    }

    async fn commit_workspace_snapshot_state_and_repo_data(
        &self,
        workspace_id: &str,
        state: &WcStateRecord,
        snapshotted_max_seq: Option<i64>,
        repo_workspace_data: &[u8],
    ) -> StoreResult<()> {
        self.commit_workspace_snapshot_inner(
            workspace_id,
            state,
            snapshotted_max_seq,
            Some(repo_workspace_data),
        )
        .await
    }

    async fn put_repo_workspace_data(
        &self,
        repo_id: &str,
        workspace_name: &str,
        data: &[u8],
    ) -> StoreResult<()> {
        let repo_key = compute_repo_key(repo_id);
        self.execute_single_dml_retry(
            "INSERT OR UPDATE INTO CcRepoWorkspaces (repo_key, workspace_name, data) \
             VALUES (@repo_key, @workspace_name, @data)",
            ParamMap::new()
                .with_bytes("repo_key", &repo_key)
                .with_string("workspace_name", workspace_name)
                .with_bytes("data", data),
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
        let rs = self
            .client
            .query_strong(
                "SELECT data FROM CcRepoWorkspaces \
                 WHERE repo_key = @repo_key AND workspace_name = @workspace_name",
                ParamMap::new()
                    .with_bytes("repo_key", &repo_key)
                    .with_string("workspace_name", workspace_name),
            )
            .await?;
        match rs.rows.first() {
            Some(row) => Ok(Some(RowView::new(&row.values).get_bytes(0)?)),
            None => Ok(None),
        }
    }
}

impl SpannerGraphStore {
    async fn commit_workspace_snapshot_inner(
        &self,
        workspace_id: &str,
        state: &WcStateRecord,
        snapshotted_max_seq: Option<i64>,
        repo_workspace_data: Option<&[u8]>,
    ) -> StoreResult<()> {
        let wc_key = compute_wc_key(workspace_id);
        let repo_key = compute_repo_key(&state.repo_id);
        let updated_at = ms_to_utc(state.updated_at_unix_ms);
        let expected_version = self.expected_wc_version(workspace_id);
        let mut prev_tx_id: Option<Vec<u8>> = None;

        for retry in 0..=MAX_SPANNER_TX_RETRIES {
            let mut tx = self.client.new_rw_tx(prev_tx_id.as_deref()).await?;
            let session_used = tx.session.clone();
            let step: Result<(), TxExecError> = async {
                let existing_rs = tx
                    .query(
                        "SELECT applied_seq, wc_commit_id, at_op_id FROM CcWorkspaces WHERE wc_key = @wc_key",
                        ParamMap::new().with_bytes("wc_key", &wc_key),
                    )
                    .await?;
                let existing_seq = if let Some(row) = existing_rs.rows.first() {
                    let view = RowView::new(&row.values);
                    let cur_seq = view.get_i64(0)?;
                    let cur_wc = view.get_bytes(1)?;
                    let cur_op = view.get_bytes(2)?;
                    if expected_version
                        .as_ref()
                        .is_some_and(|(exp_wc, exp_op)| cur_wc != *exp_wc || cur_op != *exp_op)
                    {
                        return Err(TxExecError::Domain(StoreError::SerializationConflict(
                            format!("concurrent workspace update detected on {workspace_id:?}"),
                        )));
                    }
                    Some(cur_seq)
                } else {
                    if expected_version.is_some() {
                        return Err(TxExecError::Domain(StoreError::SerializationConflict(
                            format!("concurrent workspace update detected on {workspace_id:?}"),
                        )));
                    }
                    None
                };

                let effective_applied_seq = match (existing_seq, snapshotted_max_seq) {
                    (Some(cur), Some(_)) => cur.max(state.applied_seq),
                    _ => state.applied_seq,
                };

                let mut stmts = Vec::with_capacity(3);
                stmts.push(dml_stmt(
                    "INSERT OR UPDATE INTO CcWorkspaces \
                     (wc_key, workspace_id, project_id, repo_key, workspace_name, wc_commit_id, \
                      at_op_id, applied_seq, owner_sub, owner_uid, updated_at) \
                     VALUES (@wc_key, @workspace_id, @project_id, @repo_key, @workspace_name, \
                             @wc_commit_id, @at_op_id, @applied_seq, @owner_sub, @owner_uid, @updated_at)",
                    ParamMap::new()
                        .with_bytes("wc_key", &wc_key)
                        .with_string("workspace_id", workspace_id)
                        .with_string("project_id", &state.project_id)
                        .with_bytes("repo_key", &repo_key)
                        .with_string("workspace_name", &state.workspace_name)
                        .with_bytes("wc_commit_id", &state.wc_commit_id)
                        .with_bytes("at_op_id", &state.at_op_id)
                        .with_i64("applied_seq", effective_applied_seq)
                        .with_string("owner_sub", &state.owner_sub)
                        .with_opt_string("owner_uid", state.owner_uid.as_deref())
                        .with_timestamp("updated_at", updated_at),
                ));

                if let Some(repo_data) = repo_workspace_data {
                    stmts.push(dml_stmt(
                        "INSERT OR UPDATE INTO CcRepoWorkspaces (repo_key, workspace_name, data) \
                         VALUES (@repo_key, @workspace_name, @data)",
                        ParamMap::new()
                            .with_bytes("repo_key", &repo_key)
                            .with_string("workspace_name", &state.workspace_name)
                            .with_bytes("data", repo_data),
                    ));
                }

                if let Some(max_seq) = snapshotted_max_seq {
                    stmts.push(dml_stmt(
                        "DELETE FROM CcWcChanges WHERE wc_key = @wc_key AND seq <= @max_seq",
                        ParamMap::new()
                            .with_bytes("wc_key", &wc_key)
                            .with_i64("max_seq", max_seq),
                    ));
                }

                tx.batch_dml(stmts).await?;
                Ok(())
            }
            .await;

            match step {
                Ok(()) => match tx.commit().await {
                    Ok(_) => {
                        self.workspace_names
                            .insert(workspace_id.to_string(), state.workspace_name.clone());
                        if let Some(max_seq) = snapshotted_max_seq {
                            self.synthetic_wc_sizes
                                .retain(|(k, _), (seq, _)| k != &wc_key || *seq > max_seq);
                        }
                        self.notifier_for(workspace_id).notify_waiters();
                        return Ok(());
                    }
                    Err(TxExecError::Aborted(_)) if retry < MAX_SPANNER_TX_RETRIES => {
                        prev_tx_id = tx.take_tx_id();
                        self.client.record_tx_retry();
                        tokio::time::sleep(retry_backoff(retry)).await;
                        continue;
                    }
                    Err(TxExecError::Aborted(msg)) => {
                        return Err(StoreError::SerializationConflict(msg));
                    }
                    Err(TxExecError::SessionExpired) => {
                        self.client.invalidate_session(&session_used).await;
                        continue;
                    }
                    Err(TxExecError::Domain(e)) => return Err(e),
                },
                Err(TxExecError::Aborted(_)) if retry < MAX_SPANNER_TX_RETRIES => {
                    prev_tx_id = tx.take_tx_id();
                    tx.rollback().await;
                    self.client.record_tx_retry();
                    tokio::time::sleep(retry_backoff(retry)).await;
                    continue;
                }
                Err(TxExecError::Aborted(msg)) => {
                    tx.rollback().await;
                    return Err(StoreError::SerializationConflict(msg));
                }
                Err(TxExecError::SessionExpired) => {
                    tx.rollback().await;
                    self.client.invalidate_session(&session_used).await;
                    continue;
                }
                Err(TxExecError::Domain(e)) => {
                    tx.rollback().await;
                    return Err(e);
                }
            }
        }
        unreachable!()
    }
}

#[cfg(test)]
mod tests {
    use jjserver_proto::commit_store::backend::{self, TreeValue};

    use super::*;
    use crate::spanner_proto::google::spanner::v1::{struct_type, StructType};

    #[test]
    fn endpoint_database_and_graph_name_validation() {
        assert_eq!(
            normalize_spanner_endpoint("spanner.spanner-ns.svc.cluster.local:15000").unwrap(),
            "http://spanner.spanner-ns.svc.cluster.local:15000"
        );
        assert_eq!(
            normalize_spanner_endpoint("grpc://127.0.0.1:15000").unwrap(),
            "http://127.0.0.1:15000"
        );
        assert_eq!(
            normalize_spanner_endpoint("grpcs://spanner.googleapis.com:443").unwrap(),
            "https://spanner.googleapis.com:443"
        );
        assert!(normalize_spanner_endpoint("").is_err());
        assert!(normalize_spanner_endpoint("ftp://bad:15000").is_err());

        assert_eq!(
            validate_spanner_database("instances/default/databases/jjserver").unwrap(),
            "instances/default/databases/jjserver"
        );
        assert_eq!(
            validate_spanner_database("projects/p1/instances/i1/databases/d1").unwrap(),
            "projects/p1/instances/i1/databases/d1"
        );
        assert!(validate_spanner_database("databases/jjserver").is_err());
        assert!(validate_spanner_database("instances//databases/jjserver").is_err());

        assert_eq!(
            validate_graph_name("JjServerMetadataGraph").unwrap(),
            "JjServerMetadataGraph"
        );
        assert!(validate_graph_name("").is_err());
        assert!(validate_graph_name("123bad").is_err());
        assert!(validate_graph_name("bad-name").is_err());
        assert!(validate_graph_name("bad; DROP GRAPH").is_err());
    }

    #[test]
    fn spanner_graph_ddl_contains_all_nodes_edges_control_tables_and_graph() {
        let stmts = render_spanner_graph_ddl(DEFAULT_SPANNER_GRAPH_NAME).expect("render DDL");
        assert_eq!(
            stmts.len(),
            21,
            "expected 15 tables + 5 indexes + 1 property graph"
        );

        let joined = stmts.join("\n");
        for table in [
            "CcProjects",
            "CcRepos",
            "CcObjects",
            "CcCommits",
            "CcOperations",
            "CcViews",
            "CcWorkspaces",
            "CcCommitParents",
            "CcCommitTrees",
            "CcTreeEntries",
            "CcOperationParents",
            "CcOpHeads",
            "CcRepoWorkspaces",
            "CcWcChanges",
            "CcWorkspaceLocks",
        ] {
            assert!(
                joined.contains(&format!("CREATE TABLE IF NOT EXISTS {table}")),
                "missing table {table}"
            );
        }
        // The SQL formatter splits the graph header across lines, so compare with whitespace
        // collapsed; the graph must still be the last statement, after every table it references.
        let collapse_ws = |s: &str| s.split_whitespace().collect::<Vec<_>>().join(" ");
        let graph_stmt = stmts.last().expect("graph stmt");
        let graph_flat = collapse_ws(graph_stmt);
        assert!(
            graph_flat
                .starts_with("CREATE OR REPLACE PROPERTY GRAPH JjServerMetadataGraph NODE TABLES"),
            "last DDL statement is not the property graph: {graph_flat:.120}"
        );
        assert!(stmts[..stmts.len() - 1]
            .iter()
            .all(|s| !collapse_ws(s).contains("PROPERTY GRAPH")));
        for label in [
            "LABEL Project",
            "LABEL Repo",
            "LABEL GitObject",
            "LABEL Commit",
            "LABEL Operation",
            "LABEL View",
            "LABEL Workspace",
            "LABEL BELONGS_TO_PROJECT",
            "LABEL PARENT_OF",
            "LABEL HAS_ROOT_TREE",
            "LABEL CONTAINS_ENTRY",
            "LABEL OP_PARENT_OF",
            "LABEL HAS_OP_HEAD",
            "LABEL SNAPSHOTS_VIEW",
            "LABEL WORKSPACE_IN_REPO",
            "LABEL CHECKED_OUT_COMMIT",
            "LABEL AT_OPERATION",
        ] {
            assert!(graph_flat.contains(label), "missing graph label {label}");
        }
        assert!(!graph_stmt.contains("CcRepoWorkspaces"));
        assert!(!graph_stmt.contains("CcWcChanges"));
        assert!(!graph_stmt.contains("CcWorkspaceLocks"));

        let custom = render_spanner_graph_ddl("CustomGraph").expect("custom graph");
        assert_eq!(custom.len(), stmts.len());
        let custom_graph = custom.last().unwrap();
        assert!(collapse_ws(custom_graph)
            .starts_with("CREATE OR REPLACE PROPERTY GRAPH CustomGraph NODE TABLES"));
        assert!(!custom_graph.contains(DEFAULT_SPANNER_GRAPH_NAME));
        assert_eq!(custom[..custom.len() - 1], stmts[..stmts.len() - 1]);

        // Header matching tolerates formatter whitespace and rejects near-misses.
        let messy = "create or\n  replace\tPROPERTY\n GRAPH\n    G_1\n NODE";
        let r = property_graph_name_range(messy).expect("messy header");
        assert_eq!(&messy[r], "G_1");
        assert!(property_graph_name_range("CREATE PROPERTY GRAPH G NODE").is_none());
        assert!(property_graph_name_range("CREATE OR REPLACE PROPERTY GRAPHG NODE").is_none());
        assert!(property_graph_name_range("CREATE TABLE IF NOT EXISTS CcProjects(").is_none());
    }

    #[test]
    fn wire_value_encoding_and_decoding_matches_spanner_v1_spec() {
        // INT64 encoded as decimal string
        let int_val = encode_i64(-9_007_199_254_740_993);
        assert_eq!(
            int_val.kind,
            Some(value::Kind::StringValue("-9007199254740993".to_string()))
        );
        assert_eq!(decode_i64(&int_val).unwrap(), -9_007_199_254_740_993);

        // BYTES encoded as standard RFC 4648 base64 string
        let raw = vec![0x00, 0xde, 0xad, 0xbe, 0xef, 0xff];
        let bytes_val = encode_bytes(&raw);
        assert_eq!(
            bytes_val.kind,
            Some(value::Kind::StringValue("AN6tvu//".to_string()))
        );
        assert_eq!(decode_bytes(&bytes_val).unwrap(), raw);

        // TIMESTAMP encoded as RFC 3339 UTC 'Z' string
        let dt = DateTime::<Utc>::from_timestamp_millis(1_764_646_209_123).unwrap();
        let ts_val = encode_timestamp(dt);
        let ts_str = decode_string(&ts_val).unwrap();
        assert!(ts_str.ends_with('Z'));
        assert_eq!(decode_timestamp_ms(&ts_val).unwrap(), 1_764_646_209_123);

        // NULL + BOOL + STRING
        assert!(decode_is_null(&encode_null()));
        assert_eq!(decode_opt_bytes(&encode_null()).unwrap(), None);
        assert_eq!(decode_opt_string(&encode_null()).unwrap(), None);
        assert_eq!(decode_opt_i64(&encode_null()).unwrap(), None);
        assert!(decode_bool(&encode_bool(true)).unwrap());
        assert!(!decode_bool(&encode_bool(false)).unwrap());

        // ParamMap builds matching Struct fields and TypeCode entries
        let (st, types) = ParamMap::new()
            .with_string("p", "demo")
            .with_bytes("c", &raw)
            .with_i64("seq", 42)
            .with_bool("flag", true)
            .with_timestamp("ts", dt)
            .with_opt_bytes("maybe", None)
            .into_proto();
        let fields = st.unwrap().fields;
        assert_eq!(fields.len(), 6);
        assert_eq!(types["p"].code, TypeCode::String as i32);
        assert_eq!(types["c"].code, TypeCode::Bytes as i32);
        assert_eq!(types["seq"].code, TypeCode::Int64 as i32);
        assert_eq!(types["flag"].code, TypeCode::Bool as i32);
        assert_eq!(types["ts"].code, TypeCode::Timestamp as i32);
        assert_eq!(types["maybe"].code, TypeCode::Bytes as i32);
        assert!(decode_is_null(&fields["maybe"]));
    }

    #[test]
    fn streaming_result_assembler_merges_chunked_values_and_tracks_precommit_token() {
        let mut assembler = StreamingResultAssembler::new();
        let meta = ResultSetMetadata {
            row_type: Some(StructType {
                fields: vec![
                    struct_type::Field {
                        name: "id".to_string(),
                        r#type: Some(spanner_type(TypeCode::String)),
                    },
                    struct_type::Field {
                        name: "payload".to_string(),
                        r#type: Some(spanner_type(TypeCode::Bytes)),
                    },
                ],
            }),
            ..Default::default()
        };
        let encoded_payload = BASE64_STANDARD.encode(b"spanner-graph-chunked-payload");
        let split_at = encoded_payload.len() / 2;

        assembler
            .push(PartialResultSet {
                metadata: Some(meta),
                values: vec![
                    encode_string("row-1"),
                    encode_string(&encoded_payload[..split_at]),
                ],
                chunked_value: true,
                precommit_token: Some(MultiplexedSessionPrecommitToken {
                    precommit_token: b"tok-1".to_vec(),
                    seq_num: 1,
                }),
                ..Default::default()
            })
            .unwrap();
        assembler
            .push(PartialResultSet {
                values: vec![
                    encode_string(&encoded_payload[split_at..]),
                    encode_string("row-2"),
                    encode_bytes(b"second"),
                ],
                chunked_value: false,
                precommit_token: Some(MultiplexedSessionPrecommitToken {
                    precommit_token: b"tok-3".to_vec(),
                    seq_num: 3,
                }),
                last: true,
                ..Default::default()
            })
            .unwrap();

        let rs = assembler.finish().unwrap();
        assert_eq!(rs.rows.len(), 2);
        assert_eq!(
            RowView::new(&rs.rows[0].values).get_string(0).unwrap(),
            "row-1"
        );
        assert_eq!(
            RowView::new(&rs.rows[0].values).get_bytes(1).unwrap(),
            b"spanner-graph-chunked-payload"
        );
        assert_eq!(
            RowView::new(&rs.rows[1].values).get_string(0).unwrap(),
            "row-2"
        );
        assert_eq!(
            RowView::new(&rs.rows[1].values).get_bytes(1).unwrap(),
            b"second"
        );
        assert_eq!(rs.precommit_token.unwrap().seq_num, 3);
    }

    #[test]
    fn precommit_token_keeps_highest_sequence_number() {
        let mut cur = None;
        let t1 = MultiplexedSessionPrecommitToken {
            precommit_token: b"a".to_vec(),
            seq_num: 2,
        };
        let t2 = MultiplexedSessionPrecommitToken {
            precommit_token: b"b".to_vec(),
            seq_num: 1,
        };
        let t3 = MultiplexedSessionPrecommitToken {
            precommit_token: b"c".to_vec(),
            seq_num: 5,
        };
        update_precommit_token(&mut cur, Some(&t1));
        assert_eq!(cur.as_ref().unwrap().seq_num, 2);
        update_precommit_token(&mut cur, Some(&t2));
        assert_eq!(cur.as_ref().unwrap().seq_num, 2);
        update_precommit_token(&mut cur, Some(&t3));
        assert_eq!(cur.as_ref().unwrap().seq_num, 5);
        assert_eq!(cur.as_ref().unwrap().precommit_token, b"c");
    }

    #[test]
    fn gql_builders_match_expected_iso_gql_queries() {
        let anc = gql_commit_ancestors("JjServerMetadataGraph", 64).unwrap();
        assert_eq!(
            anc,
            "GRAPH JjServerMetadataGraph MATCH (c:Commit {project_id: @p, commit_id: @c})-[:PARENT_OF]->{1,64}(anc:Commit) RETURN DISTINCT anc.commit_id, anc.change_id"
        );
        let anc_clamped = gql_commit_ancestors("JjServerMetadataGraph", 999).unwrap();
        assert!(anc_clamped.contains("->{1,64}"));
        let anc_min = gql_commit_ancestors("JjServerMetadataGraph", 0).unwrap();
        assert!(anc_min.contains("->{1,1}"));

        let tree_objs = gql_tree_objects("JjServerMetadataGraph", 16).unwrap();
        assert_eq!(
            tree_objs,
            "GRAPH JjServerMetadataGraph MATCH (t:GitObject {project_id: @p, object_id: @t})-[:CONTAINS_ENTRY]->{1,16}(o:GitObject) RETURN DISTINCT o.object_id"
        );
        assert!(gql_tree_objects("JjServerMetadataGraph", 99)
            .unwrap()
            .contains("->{1,16}"));
        assert!(gql_tree_objects("JjServerMetadataGraph", 0)
            .unwrap()
            .contains("->{1,1}"));

        let parents = gql_commit_parents("JjServerMetadataGraph").unwrap();
        assert_eq!(
            parents,
            "GRAPH JjServerMetadataGraph MATCH (c:Commit {project_id: @p, commit_id: @c})-[e:PARENT_OF]->(p:Commit) RETURN p.commit_id AS parent_commit_id, e.parent_order AS parent_order ORDER BY parent_order ASC"
        );

        let ops = gql_reachable_operations("JjServerMetadataGraph").unwrap();
        assert_eq!(
            ops,
            "GRAPH JjServerMetadataGraph MATCH (r:Repo {repo_key: @rk})-[:HAS_OP_HEAD]->(h:Operation)-[:OP_PARENT_OF]->{0,64}(op:Operation) RETURN DISTINCT op.op_id"
        );

        let objs = gql_workspace_reachable_objects("JjServerMetadataGraph").unwrap();
        assert_eq!(
            objs,
            "GRAPH JjServerMetadataGraph MATCH (w:Workspace {workspace_id: @ws})-[:CHECKED_OUT_COMMIT]->(c:Commit)-[:HAS_ROOT_TREE]->(t:GitObject)-[:CONTAINS_ENTRY]->{1,16}(o:GitObject) RETURN DISTINCT o.object_id, o.kind"
        );

        let projects = gql_list_projects_for_owner("JjServerMetadataGraph").unwrap();
        assert_eq!(
            projects,
            "GRAPH JjServerMetadataGraph MATCH (w:Workspace {owner_sub: @sub})-[:WORKSPACE_IN_REPO]->(r:Repo)-[:BELONGS_TO_PROJECT]->(p:Project) RETURN DISTINCT p.project_id"
        );
    }

    #[test]
    fn commit_tree_and_operation_edge_extractors_dedup_and_skip_root_commit() {
        let commit = Commit {
            commit_id: vec![0xaa; 20],
            change_id: vec![0xbb; 16],
            parent_commit_ids: vec![
                vec![0x00; 20],
                vec![0x11; 20],
                vec![0x11; 20],
                vec![0x22; 20],
            ],
            root_tree_id: vec![vec![0x33; 20], vec![0x33; 20], vec![0x44; 20]],
            ..Default::default()
        };
        let (root_tree, parents, trees) = extract_commit_edges(&commit);
        assert_eq!(root_tree, Some(vec![0x33; 20]));
        assert_eq!(parents, vec![(vec![0x11; 20], 1), (vec![0x22; 20], 3)]);
        assert_eq!(trees, vec![vec![0x33; 20], vec![0x44; 20]]);

        let entries = vec![
            TreeEntry {
                name: "run.sh".to_string(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::File(backend::File {
                        id: vec![0x01; 20],
                        executable: true,
                        copy_id: Vec::new(),
                    })),
                }),
            },
            TreeEntry {
                name: "sub".to_string(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::TreeId(vec![0x02; 20])),
                }),
            },
            TreeEntry {
                name: "link".to_string(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::SymlinkId(vec![0x03; 20])),
                }),
            },
        ];
        let tree_edges = extract_tree_entry_edges(ProjectFormat::Sha1, &[], &entries).unwrap();
        assert_eq!(tree_edges.len(), 3);
        assert_eq!(tree_edges[0].entry_kind, "executable");
        assert!(tree_edges[0].executable);
        assert_eq!(tree_edges[1].entry_kind, "tree");
        assert_eq!(tree_edges[2].entry_kind, "symlink");

        let op = Operation {
            view_id: vec![0x55; 16],
            parents: vec![Vec::new(), vec![0x66; 16], vec![0x66; 16], vec![0x77; 16]],
            ..Default::default()
        };
        let op_edges = extract_operation_parent_edges(&op);
        assert_eq!(op_edges, vec![(vec![0x66; 16], 1), (vec![0x77; 16], 3)]);
    }

    #[test]
    fn graph_stats_disabled_and_non_graph_store_lookup() {
        let metrics = MetricsRegistry::new();
        metrics.record_spanner_gql_query("commit_ancestors", Duration::from_millis(4), true);
        let snap = GraphStatsSnapshot::disabled("memory", &metrics);
        assert!(!snap.enabled);
        assert_eq!(snap.backend, "memory");
        assert_eq!(snap.gql_queries_total, 1);
        assert_eq!(snap.gql_errors_total, 0);
        assert!((snap.gql_p50_ms - 4.0).abs() < 1e-6);

        let cas = crate::cas_mirror::build_cas_mirror(&ServerConfig::default(), metrics.clone())
            .expect("build noop cas mirror");
        let stores =
            crate::store::MemoryStore::new(ProjectFormat::Sha1, cas, metrics).into_stores();
        assert!(lookup_graph_store(&stores.objects).is_none());
    }

    #[test]
    fn extract_tree_entry_edges_parses_raw_git_tree_with_160000_gitlink() {
        let mut raw = Vec::new();
        for (mode, name, oid) in [
            ("100644", "Makefile", &[0x11u8; 20][..]),
            ("100755", "scripts.sh", &[0x22u8; 20][..]),
            ("120000", "asm", &[0x33u8; 20][..]),
            ("040000", "kernel", &[0x44u8; 20][..]),
            ("160000", "submod", &[0x55u8; 20][..]),
        ] {
            raw.extend_from_slice(mode.as_bytes());
            raw.push(b' ');
            raw.extend_from_slice(name.as_bytes());
            raw.push(0);
            raw.extend_from_slice(oid);
        }
        let edges = extract_tree_entry_edges(ProjectFormat::Sha1, &raw, &[]).unwrap();
        assert_eq!(edges.len(), 5);
        assert_eq!(edges[0].entry_kind, "file");
        assert!(!edges[0].executable);
        assert_eq!(edges[1].entry_kind, "executable");
        assert!(edges[1].executable);
        assert_eq!(edges[2].entry_kind, "symlink");
        assert_eq!(edges[3].entry_kind, "tree");
        assert_eq!(edges[4].entry_name, "submod");
        assert_eq!(edges[4].entry_kind, "gitlink");
        assert_eq!(edges[4].entry_object_id, vec![0x55; 20]);
    }

    #[test]
    fn spanner_mutation_chunking_caps_at_12000_and_preserves_interleaved_parent_ordering() {
        fn mutation_table(m: &Mutation) -> &str {
            match m.operation.as_ref().unwrap() {
                mutation::Operation::Insert(w) | mutation::Operation::InsertOrUpdate(w) => &w.table,
                other => panic!("expected Insert or InsertOrUpdate, got {other:?}"),
            }
        }
        fn mutation_rows(m: &Mutation) -> &[ListValue] {
            match m.operation.as_ref().unwrap() {
                mutation::Operation::Insert(w) | mutation::Operation::InsertOrUpdate(w) => {
                    &w.values
                }
                other => panic!("expected Insert or InsertOrUpdate, got {other:?}"),
            }
        }
        fn is_insert(m: &Mutation) -> bool {
            matches!(m.operation.as_ref(), Some(mutation::Operation::Insert(_)))
        }
        fn is_insert_or_update(m: &Mutation) -> bool {
            matches!(
                m.operation.as_ref(),
                Some(mutation::Operation::InsertOrUpdate(_))
            )
        }

        // 1. Blob batch chunking (2,000 blobs * 7 cols = 14,000 mutations -> 2 commits <= 12,000).
        let blob_oids: Vec<[u8; 20]> = (0..2000u32)
            .map(|i| {
                let mut id = [0u8; 20];
                id[..4].copy_from_slice(&i.to_be_bytes());
                id
            })
            .collect();
        let blobs: Vec<PreparedBlobMutation<'_>> = blob_oids
            .iter()
            .enumerate()
            .map(|(i, oid)| PreparedBlobMutation {
                object_id: oid,
                content: b"payload",
                sha256: [0xaa; 32],
                blob_key: if i.is_multiple_of(10) {
                    Some(format!("blobs/aa/aa/{i:064x}"))
                } else {
                    None
                },
            })
            .collect();
        let blob_chunks = build_blob_mutation_chunks(
            "linux",
            &blobs,
            MAX_SPANNER_MUTATIONS_PER_COMMIT,
            MAX_SPANNER_COMMIT_PAYLOAD_BYTES,
        );
        assert_eq!(blob_chunks.len(), 2);
        let mut total_blob_rows = 0usize;
        for chunk in &blob_chunks {
            let cnt = count_spanner_mutations(chunk);
            assert!(
                cnt > 0 && cnt <= MAX_SPANNER_MUTATIONS_PER_COMMIT,
                "blob chunk muts={cnt}"
            );
            assert_eq!(mutation_table(&chunk[0]), "CcObjects");
            total_blob_rows += mutation_rows(&chunk[0]).len();
        }
        assert_eq!(total_blob_rows, 2000);

        // Verify select_mutation_key extracts strictly ONE row (never full multi-row batch).
        let key_mut = select_mutation_key(&blob_chunks[0]).expect("mutation_key");
        assert_eq!(mutation_rows(&key_mut).len(), 1);

        // 2. Tree batch chunking including a 3,500-entry Linux mega-tree (21,007 mutations > 12,000)
        //    plus 100 normal 50-entry trees (30,700 mutations).
        let mut tree_oids: Vec<[u8; 20]> = Vec::new();
        for i in 0..101u32 {
            let mut id = [0u8; 20];
            id[..4].copy_from_slice(&i.to_be_bytes());
            tree_oids.push(id);
        }
        let mut trees: Vec<PreparedTreeMutation<'_>> = Vec::with_capacity(101);
        for (idx, oid) in tree_oids.iter().enumerate() {
            let edge_count = if idx == 50 { 3500 } else { 50 };
            let edges: Vec<TreeEntryEdge> = (0..edge_count)
                .map(|j| TreeEntryEdge {
                    entry_name: format!("file_{j:04}.c"),
                    entry_object_id: vec![0x77; 20],
                    entry_kind: "file",
                    executable: false,
                })
                .collect();
            trees.push(PreparedTreeMutation {
                object_id: oid,
                git_tree_bytes: b"raw",
                edges,
            });
        }
        let tree_chunks = build_tree_mutation_chunks(
            "linux",
            &trees,
            MAX_SPANNER_MUTATIONS_PER_COMMIT,
            MAX_SPANNER_COMMIT_PAYLOAD_BYTES,
        );
        assert!(tree_chunks.len() >= 5);
        let mut committed_tree_parents: HashSet<Vec<u8>> = HashSet::new();
        let mut total_edge_rows = 0usize;
        for chunk in &tree_chunks {
            let cnt = count_spanner_mutations(chunk);
            assert!(
                cnt > 0 && cnt <= MAX_SPANNER_MUTATIONS_PER_COMMIT,
                "tree chunk muts={cnt}"
            );
            let mut saw_entries = false;
            for m in chunk {
                match mutation_table(m) {
                    "CcObjects" => {
                        assert!(!saw_entries, "CcObjects parent must precede CcTreeEntries");
                        for row in mutation_rows(m) {
                            committed_tree_parents.insert(decode_bytes(&row.values[1]).unwrap());
                        }
                    }
                    "CcTreeEntries" => {
                        saw_entries = true;
                        for row in mutation_rows(m) {
                            let parent_oid = decode_bytes(&row.values[1]).unwrap();
                            assert!(
                                committed_tree_parents.contains(&parent_oid),
                                "CcTreeEntries child emitted before parent CcObjects row"
                            );
                            total_edge_rows += 1;
                        }
                    }
                    other => panic!("unexpected table {other}"),
                }
            }
        }
        assert_eq!(committed_tree_parents.len(), 101);
        assert_eq!(total_edge_rows, 100 * 50 + 3500);

        // 3. Commit batch chunking: 600 commits including a root commit (0 parents) and a
        //    66-parent octopus merge (`CcCommits` always co-located before `CcCommitParents` /
        //    `CcCommitTrees`, and every chunk <= 12,000 mutations).
        let commit_oids: Vec<[u8; 20]> = (0..600u32)
            .map(|i| {
                let mut id = [0u8; 20];
                id[..4].copy_from_slice(&(i + 1).to_be_bytes());
                id
            })
            .collect();
        let extras_vec: Vec<CommitExtras> = commit_oids
            .iter()
            .enumerate()
            .map(|(i, oid)| {
                let parents: Vec<Vec<u8>> = if i == 0 {
                    vec![vec![0u8; 20]]
                } else if i == 100 {
                    (0..66u8).map(|p| vec![p + 1; 20]).collect()
                } else {
                    vec![commit_oids[i - 1].to_vec()]
                };
                CommitExtras {
                    project_id: "linux".to_string(),
                    commit_id: oid.to_vec(),
                    change_id: vec![0x33; 16],
                    commit_proto: Commit {
                        commit_id: oid.to_vec(),
                        change_id: vec![0x33; 16],
                        parent_commit_ids: parents,
                        root_tree_id: vec![vec![0x4b; 20]],
                        ..Default::default()
                    },
                    author_repo_id: "linux-main".to_string(),
                    actor_sub: None,
                    actor_uid: None,
                    created_at_unix_ms: 1_700_000_000_000,
                }
            })
            .collect();
        let prepared_commits: Vec<PreparedCommitMutation<'_>> = commit_oids
            .iter()
            .zip(extras_vec.iter())
            .map(|(oid, extras)| {
                let (primary_root_tree, parent_edges, tree_edges) =
                    extract_commit_edges(&extras.commit_proto);
                PreparedCommitMutation {
                    object_id: oid,
                    git_commit_bytes: b"raw-commit",
                    extras,
                    proto_data: extras.commit_proto.encode_to_vec(),
                    primary_root_tree,
                    parent_edges,
                    tree_edges,
                }
            })
            .collect();

        let commit_chunks = build_commit_mutation_chunks(
            "linux",
            &prepared_commits,
            MAX_SPANNER_MUTATIONS_PER_COMMIT,
            MAX_SPANNER_COMMIT_PAYLOAD_BYTES,
        );
        assert!(commit_chunks.len() >= 2);
        let mut total_commits = 0usize;
        let mut total_parent_edges = 0usize;
        let mut total_tree_edges = 0usize;
        for chunk in &commit_chunks {
            let cnt = count_spanner_mutations(chunk);
            assert!(
                cnt > 0 && cnt <= MAX_SPANNER_MUTATIONS_PER_COMMIT,
                "commit chunk muts={cnt}"
            );
            let mut chunk_commits: HashSet<Vec<u8>> = HashSet::new();
            let mut saw_children = false;
            for m in chunk {
                match mutation_table(m) {
                    "CcObjects" => {
                        assert!(is_insert_or_update(m), "CcObjects must use InsertOrUpdate");
                        assert!(!saw_children);
                    }
                    "CcCommits" => {
                        assert!(
                            is_insert(m),
                            "CcCommits must use Insert to prevent cold-cache silent overwrites"
                        );
                        assert!(!saw_children, "CcCommits must precede child edge tables");
                        for row in mutation_rows(m) {
                            chunk_commits.insert(decode_bytes(&row.values[1]).unwrap());
                            total_commits += 1;
                        }
                    }
                    "CcCommitParents" => {
                        assert!(
                            is_insert_or_update(m),
                            "CcCommitParents must use InsertOrUpdate"
                        );
                        saw_children = true;
                        for row in mutation_rows(m) {
                            let cid = decode_bytes(&row.values[1]).unwrap();
                            assert!(
                                chunk_commits.contains(&cid),
                                "CcCommitParents child must co-locate with parent CcCommits row"
                            );
                            total_parent_edges += 1;
                        }
                    }
                    "CcCommitTrees" => {
                        assert!(
                            is_insert_or_update(m),
                            "CcCommitTrees must use InsertOrUpdate"
                        );
                        saw_children = true;
                        for row in mutation_rows(m) {
                            let cid = decode_bytes(&row.values[1]).unwrap();
                            assert!(
                                chunk_commits.contains(&cid),
                                "CcCommitTrees child must co-locate with parent CcCommits row"
                            );
                            total_tree_edges += 1;
                        }
                    }
                    other => panic!("unexpected commit mutation table {other}"),
                }
            }
        }
        assert_eq!(total_commits, 600);
        assert_eq!(total_parent_edges, 598 + 66);
        assert_eq!(total_tree_edges, 600);
    }

    #[test]
    fn filter_existing_commits_on_conflict_detects_mismatch_and_filters_idempotent_rows() {
        let oids = [[0x01u8; 20], [0x02u8; 20], [0x03u8; 20]];
        let extras: Vec<CommitExtras> = oids
            .iter()
            .enumerate()
            .map(|(i, oid)| CommitExtras {
                project_id: "linux".to_string(),
                commit_id: oid.to_vec(),
                change_id: vec![(i as u8) + 0x10; 16],
                commit_proto: Commit {
                    commit_id: oid.to_vec(),
                    change_id: vec![(i as u8) + 0x10; 16],
                    description: format!("commit {i}\n"),
                    ..Default::default()
                },
                author_repo_id: "linux-main".to_string(),
                actor_sub: None,
                actor_uid: None,
                created_at_unix_ms: 1_700_000_000_000,
            })
            .collect();
        let candidates: Vec<PreparedCommitMutation<'_>> = oids
            .iter()
            .zip(extras.iter())
            .map(|(oid, ex)| PreparedCommitMutation {
                object_id: oid,
                git_commit_bytes: b"raw",
                extras: ex,
                proto_data: ex.commit_proto.encode_to_vec(),
                primary_root_tree: None,
                parent_edges: Vec::new(),
                tree_edges: Vec::new(),
            })
            .collect();

        // 1. Partial idempotent overlap: commit 0 already exists identically; only 1 and 2 remain.
        let mut existing = HashMap::new();
        existing.insert(
            oids[0].to_vec(),
            (
                extras[0].change_id.clone(),
                candidates[0].proto_data.clone(),
            ),
        );
        let remaining = filter_existing_commits_on_conflict(&candidates, &existing).unwrap();
        assert_eq!(remaining, vec![1, 2]);

        // 2. Full idempotent overlap: all 3 already exist identically -> empty remaining list
        //    (so 0 extra writes and 0 record_commit increments).
        existing.insert(
            oids[1].to_vec(),
            (
                extras[1].change_id.clone(),
                candidates[1].proto_data.clone(),
            ),
        );
        existing.insert(
            oids[2].to_vec(),
            (
                extras[2].change_id.clone(),
                candidates[2].proto_data.clone(),
            ),
        );
        let remaining_all = filter_existing_commits_on_conflict(&candidates, &existing).unwrap();
        assert!(remaining_all.is_empty());

        // 3. Differing change_id on cold-cache collision -> StoreError::AlreadyExists.
        let mut bad_change = HashMap::new();
        bad_change.insert(
            oids[1].to_vec(),
            (vec![0xff; 16], candidates[1].proto_data.clone()),
        );
        assert!(matches!(
            filter_existing_commits_on_conflict(&candidates, &bad_change),
            Err(StoreError::AlreadyExists(_))
        ));

        // 4. Differing commit_proto bytes on cold-cache collision -> StoreError::AlreadyExists.
        let mut bad_data = HashMap::new();
        bad_data.insert(
            oids[1].to_vec(),
            (extras[1].change_id.clone(), b"corrupted".to_vec()),
        );
        assert!(matches!(
            filter_existing_commits_on_conflict(&candidates, &bad_data),
            Err(StoreError::AlreadyExists(_))
        ));

        // 5. Verify ParamMap::with_bytes_array encodes ARRAY<BYTES> correctly for IN UNNEST.
        let (param_struct, param_types) = ParamMap::new()
            .with_bytes_array("commit_ids", &[oids[0].as_slice(), oids[1].as_slice()])
            .into_proto();
        let ty = param_types.get("commit_ids").expect("commit_ids type");
        assert_eq!(ty.code, TypeCode::Array as i32);
        assert_eq!(
            ty.array_element_type.as_deref().unwrap().code,
            TypeCode::Bytes as i32
        );
        let field = param_struct.unwrap().fields.remove("commit_ids").unwrap();
        match field.kind {
            Some(value::Kind::ListValue(lv)) => {
                assert_eq!(lv.values.len(), 2);
                assert_eq!(decode_bytes(&lv.values[0]).unwrap(), oids[0]);
                assert_eq!(decode_bytes(&lv.values[1]).unwrap(), oids[1]);
            }
            other => panic!("expected ListValue, got {other:?}"),
        }
    }
}
