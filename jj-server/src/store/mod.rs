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

pub mod blob_store;
pub mod cache;
pub mod chunk_upload;
pub mod gcs;
pub mod local_blob;
pub mod memory;
pub mod postgres;
pub mod s3;
pub mod spanner_graph;
pub mod sqlite;

#[cfg(test)]
mod tests;

use std::collections::{HashSet, VecDeque};
use std::path::Path;
use std::sync::Arc;

use jj_lib::repo::ReadonlyRepo;
use jjserver_proto::commit_store::backend::tree_value;

pub use blob_store::{
    build_blob_store, validate_blob_key_path, validate_blob_prefix, BlobByteStream, BlobObjectMeta,
    BlobStore,
};
pub use cache::ObjectCache;
pub use chunk_upload::{ChunkUploadStore, FinalizedUpload};
pub use gcs::{GcsBlobClient, GcsConfig};
pub use local_blob::LocalDiskBlobStore;
pub use memory::MemoryStore;
pub use postgres::PostgresStore;
pub use s3::S3BlobClient;
pub use spanner_graph::{GraphStatsSnapshot, SpannerGraphConfig, SpannerGraphStore};
pub use sqlite::SqliteStore;

use crate::config::{ServerConfig, StoreBackendKind};
use crate::error_util::StoreResult;
use crate::hash_utils::is_root_commit_id;
use crate::jj_engine::{
    build_server_user_settings, load_and_reconcile_repo_at_head, CommitWriteAttribution,
};
use crate::metrics::MetricsRegistry;
use crate::traits::{CasMirrorService, ObjectStore, ProjectFormat, Stores};

/// Constructs the configured storage backends (`MemoryStore`, `SqliteStore`,
/// PostgreSQL / Spanner PGAdapter, or native Spanner Graph `JjServerMetadataGraph`).
pub async fn build_stores(
    config: &ServerConfig,
    cas_mirror: Arc<dyn CasMirrorService>,
    metrics: Arc<MetricsRegistry>,
) -> StoreResult<Stores> {
    let has_database_url = config
        .database_url
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty());

    match config.store_backend {
        StoreBackendKind::Postgres | StoreBackendKind::SpannerPostgres => {
            let pg = PostgresStore::from_config(config, cas_mirror, metrics)?;
            Ok(pg.into_stores())
        }
        StoreBackendKind::SpannerGraph => {
            let sg = SpannerGraphStore::from_config(config, cas_mirror, metrics)?;
            Ok(sg.into_stores())
        }
        StoreBackendKind::Sqlite => {
            let sqlite = SqliteStore::from_config(config, cas_mirror, metrics)?;
            Ok(sqlite.into_stores())
        }
        StoreBackendKind::Memory if has_database_url => {
            let pg = PostgresStore::from_config(config, cas_mirror, metrics)?;
            Ok(pg.into_stores())
        }
        StoreBackendKind::Memory => {
            Ok(MemoryStore::new(config.parsed_object_format(), cas_mirror, metrics).into_stores())
        }
    }
}

/// Applies schema migrations (`0001_init.sql`, SQLite parity schema, or native Spanner Graph DDL).
pub async fn run_migrations(config: &ServerConfig) -> StoreResult<String> {
    match config.store_backend {
        StoreBackendKind::SpannerGraph => spanner_graph::run_migrations_from_config(config).await,
        StoreBackendKind::Sqlite => {
            postgres::validate_table_prefix(&config.db_table_prefix)?;
            sqlite::run_migrations_from_config(config)
        }
        StoreBackendKind::Postgres | StoreBackendKind::SpannerPostgres => {
            postgres::validate_table_prefix(&config.db_table_prefix)?;
            postgres::run_migrations_from_config(config).await
        }
        StoreBackendKind::Memory => {
            postgres::validate_table_prefix(&config.db_table_prefix)?;
            match config
                .database_url
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                Some(_) => postgres::run_migrations_from_config(config).await,
                None => Ok("0001_init".to_string()),
            }
        }
    }
}

/// Loads `repo_id` at head against `stores` and automatically reconciles any divergent sibling
/// operation heads in-server using `jj-lib`'s 3-way view merge.
pub async fn load_repo_merging_sibling_op_heads(
    stores: &Stores,
    project_id: &str,
    repo_id: &str,
    attribution: CommitWriteAttribution,
    index_base_dir: &Path,
) -> StoreResult<Arc<ReadonlyRepo>> {
    let format = stores
        .objects
        .get_project(project_id)
        .await?
        .map(|p| p.object_format)
        .unwrap_or(ProjectFormat::Sha1);
    let settings = build_server_user_settings("JJ Server", "jj-server@jjserver.local")?;
    load_and_reconcile_repo_at_head(
        stores,
        project_id,
        repo_id,
        format,
        attribution,
        &settings,
        index_base_dir,
    )
    .await
}

/// Shared BFS commit-ancestry traversal for embedded backends (`SqliteStore`, `MemoryStore`).
pub(crate) async fn bfs_commit_ancestors<S: ObjectStore + ?Sized>(
    store: &S,
    project_id: &str,
    commit_id: &[u8],
    max_depth: u32,
) -> StoreResult<Vec<Vec<u8>>> {
    let depth_limit = max_depth.clamp(1, 64);
    let mut ancestors: HashSet<Vec<u8>> = HashSet::new();
    let mut expanded: HashSet<Vec<u8>> = HashSet::new();
    let mut queue: VecDeque<(Vec<u8>, u32)> = VecDeque::new();
    queue.push_back((commit_id.to_vec(), 0));

    while let Some((cur, depth)) = queue.pop_front() {
        if depth >= depth_limit || !expanded.insert(cur.clone()) {
            continue;
        }
        let Some(commit) = store.get_commit(project_id, &cur).await? else {
            continue;
        };
        for parent in commit.parent_commit_ids {
            if parent.is_empty() || is_root_commit_id(&parent) {
                continue;
            }
            if store.get_commit(project_id, &parent).await?.is_none() {
                continue;
            }
            if ancestors.insert(parent.clone()) && depth + 1 < depth_limit {
                queue.push_back((parent, depth + 1));
            }
        }
    }
    Ok(ancestors.into_iter().collect())
}

/// Shared BFS tree-object reachability traversal for embedded backends (`SqliteStore`,
/// `MemoryStore`), checking metadata without reading blob payloads.
pub(crate) async fn bfs_tree_objects<S: ObjectStore + ?Sized>(
    store: &S,
    project_id: &str,
    root_tree_id: &[u8],
    max_depth: u32,
) -> StoreResult<Vec<Vec<u8>>> {
    let depth_limit = max_depth.clamp(1, 16);
    if store.get_tree(project_id, root_tree_id).await?.is_none() {
        return Ok(Vec::new());
    }
    let mut objects: HashSet<Vec<u8>> = HashSet::new();
    let mut visited_trees: HashSet<Vec<u8>> = HashSet::new();
    let mut queue: VecDeque<(Vec<u8>, u32)> = VecDeque::new();
    visited_trees.insert(root_tree_id.to_vec());
    queue.push_back((root_tree_id.to_vec(), 0));

    while let Some((tid, depth)) = queue.pop_front() {
        if depth >= depth_limit {
            continue;
        }
        let Some(entries) = store.get_tree(project_id, &tid).await? else {
            continue;
        };
        for entry in entries {
            let Some(val) = entry.value.and_then(|v| v.value) else {
                continue;
            };
            match val {
                tree_value::Value::File(file) => {
                    if store.get_blob_digest(project_id, &file.id).await?.is_some() {
                        objects.insert(file.id);
                    }
                }
                tree_value::Value::SymlinkId(sym_id) => {
                    if store.get_symlink(project_id, &sym_id).await?.is_some() {
                        objects.insert(sym_id);
                    }
                }
                tree_value::Value::TreeId(sub_tid) => {
                    if store.get_tree(project_id, &sub_tid).await?.is_some() {
                        objects.insert(sub_tid.clone());
                        if depth + 1 < depth_limit && visited_trees.insert(sub_tid.clone()) {
                            queue.push_back((sub_tid, depth + 1));
                        }
                    }
                }
                tree_value::Value::ConflictId(_) => {}
            }
        }
    }
    Ok(objects.into_iter().collect())
}

/// Shared 1-hop parent lookup for embedded backends (`SqliteStore`, `MemoryStore`).
pub(crate) async fn direct_commit_parents<S: ObjectStore + ?Sized>(
    store: &S,
    project_id: &str,
    commit_id: &[u8],
) -> StoreResult<Vec<Vec<u8>>> {
    let Some(commit) = store.get_commit(project_id, commit_id).await? else {
        return Ok(Vec::new());
    };
    let mut seen: HashSet<Vec<u8>> = HashSet::new();
    let mut out = Vec::new();
    for parent in commit.parent_commit_ids {
        if parent.is_empty() || is_root_commit_id(&parent) || !seen.insert(parent.clone()) {
            continue;
        }
        if store.get_commit(project_id, &parent).await?.is_some() {
            out.push(parent);
        }
    }
    Ok(out)
}
