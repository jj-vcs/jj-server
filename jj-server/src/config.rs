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

use std::path::PathBuf;

use clap::{Parser, ValueEnum};

use crate::traits::ProjectFormat;

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
pub enum StoreBackendKind {
    Memory,
    Postgres,
    Sqlite,
    #[value(name = "spanner-postgres", alias = "spanner-pg")]
    SpannerPostgres,
    #[value(name = "spanner-graph")]
    SpannerGraph,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
pub enum BlobStoreBackendKind {
    /// MinIO / S3 HTTP API client (default for demo and GKE deployments).
    #[value(name = "minio", alias = "s3")]
    S3,
    /// Local filesystem content-addressed sharded blob store.
    Local,
    /// Google Cloud Storage JSON/REST API client.
    Gcs,
}

/// Alias for [`BlobStoreBackendKind`] matching the `Local` / `Minio` / `Gcs` naming contract.
pub type BlobStoreKind = BlobStoreBackendKind;

impl BlobStoreBackendKind {
    /// Canonical alias for [`BlobStoreBackendKind::S3`] (MinIO / S3-compatible object storage).
    #[allow(non_upper_case_globals)]
    pub const Minio: Self = Self::S3;
}

/// Alias for [`ServerConfig`] exported for cross-module ergonomics.
pub type Config = ServerConfig;

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
pub enum AuthMode {
    /// Enforces OIDC Actor JWTs, Kubernetes TokenReview, and commit-scoped credentials on all
    /// RPCs.
    Strict,
    /// Accepts unauthenticated calls as Anonymous when no Authorization header is sent,
    /// while still validating any Bearer token that is presented.
    /// Compiled out of release builds unless the `permissive-auth` feature is explicitly enabled.
    #[cfg(any(test, debug_assertions, feature = "permissive-auth"))]
    Permissive,
}

#[derive(Parser, Clone, Debug)]
#[command(
    name = "jj-server",
    about = "Commit Store and server-side execution server for jj-server"
)]
pub struct ServerConfig {
    #[arg(long, env = "JJ_SERVER_HOST", default_value = "0.0.0.0")]
    pub host: String,

    #[arg(long, env = "JJ_SERVER_GRPC_PORT", default_value_t = 50051)]
    pub grpc_port: u16,

    #[arg(long, env = "JJ_SERVER_ADMIN_PORT", default_value_t = 50052)]
    pub admin_port: u16,

    /// Maximum gRPC message size (bytes) enforced across both data and admin servers.
    #[arg(
        long,
        env = "GRPC_MAX_MESSAGE_BYTES",
        default_value_t = crate::limits::DEFAULT_GRPC_MAX_MESSAGE_BYTES
    )]
    pub grpc_max_message_bytes: usize,

    #[arg(long, value_enum, env = "JJ_SERVER_STORE", default_value_t = StoreBackendKind::Memory)]
    pub store_backend: StoreBackendKind,

    #[arg(long, env = "OBJECT_FORMAT", default_value = "sha1")]
    pub default_object_format: String,

    #[arg(long, env = "DATABASE_URL")]
    pub database_url: Option<String>,

    #[arg(long, env = "SQLITE_PATH")]
    pub sqlite_path: Option<PathBuf>,

    /// Spanner Omni or Cloud Spanner gRPC endpoint (e.g. `http://spanner.spanner-ns.svc.cluster.local:15000`).
    #[arg(long, env = "SPANNER_ENDPOINT")]
    pub spanner_endpoint: Option<String>,

    /// Spanner database resource path (e.g. `instances/default/databases/jjserver`).
    #[arg(long, env = "SPANNER_DATABASE")]
    pub spanner_database: Option<String>,

    /// Spanner Property Graph name for native GQL metadata queries.
    #[arg(
        long,
        env = "SPANNER_GRAPH_NAME",
        default_value = "JjServerMetadataGraph"
    )]
    pub spanner_graph_name: String,

    #[arg(long, env = "DB_DRIVER", default_value = "postgres")]
    pub db_driver: String,

    #[arg(long, env = "DB_TABLE_PREFIX", default_value = "cc_")]
    pub db_table_prefix: String,

    #[arg(long, env = "DB_MAX_CONNS", default_value_t = 40)]
    pub db_max_conns: usize,

    /// PostgreSQL TLS mode (`disable`, `prefer`, `require`, `verify-ca`, `verify-full`).
    /// When unset, honors `sslmode=` in `DATABASE_URL` and otherwise defaults to `disable`.
    #[arg(long, env = "PG_SSL_MODE")]
    pub pg_ssl_mode: Option<String>,

    /// Optional PEM-encoded root CA bundle path used for PostgreSQL TLS verification.
    #[arg(long, env = "PG_SSL_ROOT_CERT")]
    pub pg_ssl_root_cert: Option<PathBuf>,

    /// Clear/bypass per-connection prepared statement caching (always active when
    /// `DB_DRIVER=spanner-pg`) to avoid stale named statements behind PgBouncer/PGAdapter.
    #[arg(long, env = "PG_DISABLE_PREPARED_CACHE", default_value_t = false)]
    pub pg_disable_prepared_cache: bool,

    #[arg(long, value_enum, env = "BLOB_STORE_BACKEND", default_value_t = BlobStoreBackendKind::S3)]
    pub blob_store_backend: BlobStoreBackendKind,

    #[arg(long, env = "BLOB_STORE_DIR")]
    pub blob_store_dir: Option<PathBuf>,

    #[arg(
        long,
        env = "BLOB_STORE_ENDPOINT",
        default_value = "http://minio.jj-server-system.svc.cluster.local:80"
    )]
    pub blob_store_endpoint: String,

    #[arg(long, env = "BLOB_STORE_BUCKET", default_value = "jjserver-blobs")]
    pub blob_store_bucket: String,

    #[arg(
        long,
        env = "BLOB_STORE_REGION",
        default_value = crate::store::s3::DEFAULT_S3_REGION
    )]
    pub blob_store_region: String,

    #[arg(long, env = "BLOB_INLINE_THRESHOLD_BYTES", default_value_t = 16384)]
    pub blob_inline_threshold_bytes: usize,

    #[arg(long, env = "MINIO_ACCESS_KEY", default_value = "")]
    pub minio_access_key: String,

    #[arg(long, env = "MINIO_SECRET_KEY", default_value = "")]
    pub minio_secret_key: String,

    /// Target Google Cloud Storage bucket when `blob_store_backend=gcs` (falls back to
    /// `S3_BUCKET`).
    #[arg(long, env = "GCS_BUCKET")]
    pub gcs_bucket: Option<String>,

    /// Optional key prefix prepended to all objects stored in GCS.
    #[arg(long, env = "GCS_PREFIX")]
    pub gcs_prefix: Option<String>,

    /// GCS JSON/REST API base endpoint.
    #[arg(
        long,
        env = "GCS_ENDPOINT",
        default_value = "https://storage.googleapis.com"
    )]
    pub gcs_endpoint: String,

    /// Optional path to a GCP Service Account JSON key file for GCS OAuth token exchange.
    #[arg(long, env = "GOOGLE_APPLICATION_CREDENTIALS")]
    pub gcs_credentials_file: Option<String>,

    /// Optional static OAuth2 bearer token for GCS API requests.
    #[arg(long, env = "GCS_ACCESS_TOKEN")]
    pub gcs_access_token: Option<String>,

    #[arg(long, env = "OBJECT_CACHE_MAX_BYTES", default_value_t = 2 * 1024 * 1024 * 1024)]
    pub object_cache_max_bytes: usize,

    #[arg(
        long,
        env = "OBJECT_CACHE_MAX_ITEM_BYTES",
        default_value_t = crate::store::cache::DEFAULT_MAX_CACHE_ITEM_BYTES
    )]
    pub object_cache_max_item_bytes: usize,

    #[arg(long, env = "WORKSPACES_MAX_PENDING_BYTES", default_value_t = 64 * 1024 * 1024)]
    pub workspaces_max_pending_bytes: i64,

    #[arg(long, env = "WORKSPACES_FLUSH_TIMEOUT_SECONDS", default_value_t = 10)]
    pub workspaces_flush_timeout_seconds: u64,

    #[arg(long, env = "WORKSPACES_IDLE_TTL_SECONDS", default_value_t = 86400)]
    pub workspaces_idle_ttl_seconds: u64,

    /// Enable bazel-build CAS mirroring integration. When `false`, `bazel_cas_endpoint` is
    /// ignored.
    #[arg(
        long,
        env = "BAZEL_ENABLED",
        default_value_t = true,
        default_missing_value = "true",
        num_args = 0..=1,
        action = clap::ArgAction::Set
    )]
    pub bazel_enabled: bool,

    #[arg(long, env = "BAZEL_CAS_ENDPOINT")]
    pub bazel_cas_endpoint: Option<String>,

    #[arg(long, env = "BAZEL_CAS_INSTANCE_NAME", default_value = "jj-server")]
    pub bazel_cas_instance_name: String,

    #[arg(
        long,
        env = "BAZEL_CAS_MIRROR_INSTANCE_NAMES",
        value_delimiter = ',',
        default_value = "jj-server,jj-server/agents"
    )]
    pub bazel_cas_mirror_instance_names: Vec<String>,

    #[arg(
        long,
        env = "BAZEL_CAS_TOKEN_AUDIENCE",
        default_value = "jj-server-build"
    )]
    pub bazel_cas_token_audience: String,

    #[arg(
        long,
        env = "BAZEL_CAS_TOKEN_PATH",
        default_value = "/var/run/secrets/tokens/jj-server-build"
    )]
    pub bazel_cas_token_path: PathBuf,

    #[arg(long, env = "BAZEL_CAS_UPLOADERS", default_value_t = 64)]
    pub bazel_cas_uploaders: usize,

    #[arg(long, env = "BAZEL_CAS_QUEUE_BYTES", default_value_t = 256 * 1024 * 1024)]
    pub bazel_cas_queue_bytes: usize,

    #[arg(long, value_enum, env = "JJ_SERVER_AUTH_MODE", default_value_t = AuthMode::Strict)]
    pub auth_mode: AuthMode,

    /// Orchestration auth mode (`k8s` or `substrate`). When unset, defaults to `substrate`
    /// without forcing strict Substrate startup validation on legacy deployments.
    #[arg(long, value_enum, env = "ORCHESTRATOR_MODE")]
    pub orchestrator_mode: Option<crate::auth::OrchestratorMode>,

    #[arg(
        long,
        env = "ACTOR_JWT_ISSUER",
        default_value = "https://idp.ate-system.svc"
    )]
    pub actor_jwt_issuer: String,

    #[arg(long, env = "ACTOR_JWT_AUDIENCE", default_value = "jj-server")]
    pub actor_jwt_audience: String,

    #[arg(long, env = "ACTOR_JWT_CA_CERT_PATH")]
    pub actor_jwt_ca_cert_path: Option<PathBuf>,

    #[arg(
        long,
        env = "ALLOWED_SERVICE_ACCOUNTS",
        value_delimiter = ',',
        default_value = "jj-server-system/seed,jj-server-system/jjserver-seed,jj-server-system/bazel-build,jj-server-system/jj-server-operator,jj-server-system/jjserver-check"
    )]
    pub allowed_service_accounts: Vec<String>,

    /// Explicit per-project Kubernetes ServiceAccount allowlist.
    /// Syntax: `<project>=<sa1>,<sa2>;<project2>=<sa3>` where `<sa>` is either
    /// `system:serviceaccount:<ns>:<name>` or `<ns>/<name>` (use `*` for cluster-wide SAs).
    /// Unset/empty fails closed and denies all ServiceAccounts on project/workspace RPCs.
    #[arg(long, env = "JJ_SERVER_PROJECT_SA_ALLOWLIST")]
    pub project_sa_allowlist: Option<String>,

    /// Shared HMAC-SHA256 secret used to verify and mint commit-scoped read-only credentials.
    #[arg(long, env = "JJ_SERVER_COMMIT_TOKEN_SECRET")]
    pub commit_token_secret: Option<String>,

    /// Path to a file containing the HMAC-SHA256 secret for commit-scoped credentials.
    #[arg(long, env = "JJ_SERVER_COMMIT_TOKEN_SECRET_FILE")]
    pub commit_token_secret_file: Option<PathBuf>,

    /// Default TTL (seconds) for commit-scoped read-only tokens minted via Admin API.
    #[arg(
        long,
        env = "JJ_SERVER_COMMIT_TOKEN_TTL_SECONDS",
        default_value_t = 1800
    )]
    pub commit_token_ttl_seconds: u64,

    #[arg(long, env = "K8S_TOKEN_REVIEW_URL")]
    pub k8s_token_review_url: Option<String>,

    #[arg(
        long,
        env = "K8S_SA_TOKEN_PATH",
        default_value = "/var/run/secrets/kubernetes.io/serviceaccount/token"
    )]
    pub k8s_sa_token_path: PathBuf,

    #[arg(
        long,
        env = "K8S_CA_CERT_PATH",
        default_value = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
    )]
    pub k8s_ca_cert_path: PathBuf,

    #[arg(long, env = "JJ_SERVER_INDEX_DIR")]
    pub index_cache_dir: Option<PathBuf>,

    /// Run SQL schema migrations and exit immediately (used by jj-server-migrate Job).
    #[arg(long, default_value_t = false)]
    pub migrate_only: bool,

    /// Comma-separated repository IDs (or `*` for all repos) blocked from server-side
    /// `ReconcileOpHeads` execution (returns `PERMISSION_DENIED`).
    #[arg(long, env = "RECONCILE_OP_HEADS_BLOCKED_REPOS", value_delimiter = ',')]
    pub reconcile_op_heads_blocked_repos: Vec<String>,

    /// Enable the `jj-lite` `jjserver.v1.Workspaces` gRPC API surface on the data port.
    #[arg(
        long,
        env = "ENABLE_WORKSPACES_API",
        default_value_t = true,
        default_missing_value = "true",
        num_args = 0..=1,
        action = clap::ArgAction::Set
    )]
    pub enable_workspaces_api: bool,

    /// Enable the `jj` client store gRPC API surface (`BackendService` / `OpStoreService` /
    /// `StoreExt`) on the data port.
    #[arg(
        long,
        env = "ENABLE_STORE_API",
        default_value_t = true,
        default_missing_value = "true",
        num_args = 0..=1,
        action = clap::ArgAction::Set
    )]
    pub enable_store_api: bool,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            grpc_port: 50051,
            admin_port: 50052,
            grpc_max_message_bytes: crate::limits::DEFAULT_GRPC_MAX_MESSAGE_BYTES,
            store_backend: StoreBackendKind::Memory,
            default_object_format: "sha1".to_string(),
            database_url: None,
            sqlite_path: None,
            spanner_endpoint: None,
            spanner_database: None,
            spanner_graph_name: "JjServerMetadataGraph".to_string(),
            db_driver: "postgres".to_string(),
            db_table_prefix: "cc_".to_string(),
            db_max_conns: 40,
            pg_ssl_mode: None,
            pg_ssl_root_cert: None,
            pg_disable_prepared_cache: false,
            blob_store_backend: BlobStoreBackendKind::S3,
            blob_store_dir: None,
            blob_store_endpoint: "http://127.0.0.1:9000".to_string(),
            blob_store_bucket: "jjserver-blobs".to_string(),
            blob_store_region: crate::store::s3::DEFAULT_S3_REGION.to_string(),
            blob_inline_threshold_bytes: 16384,
            minio_access_key: String::new(),
            minio_secret_key: String::new(),
            gcs_bucket: None,
            gcs_prefix: None,
            gcs_endpoint: "https://storage.googleapis.com".to_string(),
            gcs_credentials_file: None,
            gcs_access_token: None,
            object_cache_max_bytes: 2 * 1024 * 1024 * 1024,
            object_cache_max_item_bytes: crate::store::cache::DEFAULT_MAX_CACHE_ITEM_BYTES,
            workspaces_max_pending_bytes: 64 * 1024 * 1024,
            workspaces_flush_timeout_seconds: 10,
            workspaces_idle_ttl_seconds: 86400,
            bazel_enabled: true,
            bazel_cas_endpoint: None,
            bazel_cas_instance_name: "jj-server".to_string(),
            bazel_cas_mirror_instance_names: vec![
                "jj-server".to_string(),
                "jj-server/agents".to_string(),
            ],
            bazel_cas_token_audience: "jj-server-build".to_string(),
            bazel_cas_token_path: PathBuf::from("/var/run/secrets/tokens/jj-server-build"),
            bazel_cas_uploaders: 64,
            bazel_cas_queue_bytes: 256 * 1024 * 1024,
            #[cfg(any(test, debug_assertions, feature = "permissive-auth"))]
            auth_mode: AuthMode::Permissive,
            #[cfg(not(any(test, debug_assertions, feature = "permissive-auth")))]
            auth_mode: AuthMode::Strict,
            orchestrator_mode: None,
            actor_jwt_issuer: "https://idp.ate-system.svc".to_string(),
            actor_jwt_audience: "jj-server".to_string(),
            actor_jwt_ca_cert_path: None,
            allowed_service_accounts: vec![
                "jj-server-system/seed".to_string(),
                "jj-server-system/jjserver-seed".to_string(),
                "jj-server-system/bazel-build".to_string(),
                "jj-server-system/jj-server-operator".to_string(),
                "jj-server-system/jjserver-check".to_string(),
            ],
            project_sa_allowlist: Some(
                "*=system:serviceaccount:jj-server-system:seed,\
                 system:serviceaccount:jj-server-system:jjserver-seed,\
                 system:serviceaccount:jj-server-system:bazel-build,\
                 system:serviceaccount:jj-server-system:jj-server-operator,\
                 system:serviceaccount:jj-server-system:jjserver-check"
                    .to_string(),
            ),
            commit_token_secret: None,
            commit_token_secret_file: None,
            commit_token_ttl_seconds: 1800,
            k8s_token_review_url: None,
            k8s_sa_token_path: PathBuf::from("/var/run/secrets/kubernetes.io/serviceaccount/token"),
            k8s_ca_cert_path: PathBuf::from("/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"),
            index_cache_dir: None,
            migrate_only: false,
            reconcile_op_heads_blocked_repos: Vec::new(),
            enable_workspaces_api: true,
            enable_store_api: true,
        }
    }
}

impl ServerConfig {
    pub fn is_spanner_pg(&self) -> bool {
        matches!(self.store_backend, StoreBackendKind::SpannerPostgres)
            || self.db_driver.trim().eq_ignore_ascii_case("spanner-pg")
            || self
                .db_driver
                .trim()
                .eq_ignore_ascii_case("spanner-postgres")
    }

    pub fn is_spanner_graph(&self) -> bool {
        matches!(self.store_backend, StoreBackendKind::SpannerGraph)
            || self.db_driver.trim().eq_ignore_ascii_case("spanner-graph")
    }

    pub fn effective_pg_disable_prepared_cache(&self) -> bool {
        self.pg_disable_prepared_cache || self.is_spanner_pg()
    }

    /// Returns the configured Bazel CAS endpoint only when `bazel_enabled` is `true`.
    pub fn effective_bazel_cas_endpoint(&self) -> Option<&str> {
        if !self.bazel_enabled {
            return None;
        }
        self.bazel_cas_endpoint
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    /// Resolves the GCS bucket from `gcs_bucket` (`GCS_BUCKET`) with fallback to `S3_BUCKET`.
    pub fn effective_gcs_bucket(&self) -> Option<String> {
        if let Some(bucket) = self
            .gcs_bucket
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(bucket.to_string());
        }
        std::env::var("S3_BUCKET")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
    }

    /// Resolves the local blob directory from `blob_store_dir` (`BLOB_STORE_DIR`) with fallback
    /// to `LOCAL_BLOB_DIR`.
    pub fn effective_local_blob_dir(&self) -> Option<PathBuf> {
        if let Some(dir) = self
            .blob_store_dir
            .as_deref()
            .filter(|p| !p.as_os_str().is_empty())
        {
            return Some(dir.to_path_buf());
        }
        std::env::var("LOCAL_BLOB_DIR")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
    }

    /// Normalizes cross-field overrides and environment fallbacks after CLI parsing:
    /// - Clears `bazel_cas_endpoint` when `bazel_enabled` is `false`.
    /// - Honors `STORE_BACKEND` when `JJ_SERVER_STORE` was not set and `store_backend` stayed at
    ///   its default `Memory`.
    /// - Applies `S3_BUCKET` fallback for `gcs_bucket` and `LOCAL_BLOB_DIR` fallback for
    ///   `blob_store_dir`.
    pub fn apply_effective_overrides(&mut self) -> Result<(), String> {
        if !self.bazel_enabled {
            self.bazel_cas_endpoint = None;
        }
        if matches!(self.store_backend, StoreBackendKind::Memory)
            && std::env::var("JJ_SERVER_STORE")
                .ok()
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .is_none()
        {
            if let Ok(raw) = std::env::var("STORE_BACKEND") {
                let trimmed = raw.trim();
                if !trimmed.is_empty() {
                    self.store_backend =
                        <StoreBackendKind as ValueEnum>::from_str(trimmed, true)
                            .map_err(|e| format!("invalid STORE_BACKEND {trimmed:?}: {e}"))?;
                }
            }
        }
        if self
            .gcs_bucket
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .is_none()
        {
            self.gcs_bucket = self.effective_gcs_bucket();
        }
        if self
            .blob_store_dir
            .as_deref()
            .filter(|p| !p.as_os_str().is_empty())
            .is_none()
        {
            self.blob_store_dir = self.effective_local_blob_dir();
        }
        Ok(())
    }

    pub fn is_reconcile_op_heads_blocked(&self, repo_id: &str) -> bool {
        let target = repo_id.trim();
        if target.is_empty() {
            return false;
        }
        self.reconcile_op_heads_blocked_repos.iter().any(|entry| {
            let trimmed = entry.trim();
            !trimmed.is_empty() && (trimmed == "*" || trimmed == target)
        })
    }

    pub fn parsed_object_format(&self) -> ProjectFormat {
        match self.default_object_format.to_ascii_lowercase().as_str() {
            "sha256" => ProjectFormat::Sha256,
            _ => ProjectFormat::Sha1,
        }
    }

    /// Returns unique CAS instance names configured for `>= 256 KiB` multi-instance mirroring,
    /// starting with `bazel_cas_instance_name` followed by `bazel_cas_mirror_instance_names`.
    pub fn effective_cas_mirror_instance_names(&self) -> Vec<String> {
        let mut out = Vec::new();
        let mut push_unique = |raw: &str| {
            let trimmed = raw.trim();
            if !trimmed.is_empty() && !out.iter().any(|existing: &String| existing == trimmed) {
                out.push(trimmed.to_string());
            }
        };
        push_unique(&self.bazel_cas_instance_name);
        for inst in &self.bazel_cas_mirror_instance_names {
            push_unique(inst);
        }
        if out.is_empty() {
            out.push(self.bazel_cas_instance_name.trim().to_string());
        }
        out
    }

    pub fn effective_index_dir(&self) -> PathBuf {
        if let Some(ref dir) = self.index_cache_dir {
            return dir.clone();
        }
        std::env::temp_dir().join("jj-server-index")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_datastore_and_blobstore_variants_and_aliases() {
        let sp_pg = ServerConfig::try_parse_from(["jj-server", "--store-backend=spanner-postgres"])
            .expect("parse spanner-postgres");
        assert_eq!(sp_pg.store_backend, StoreBackendKind::SpannerPostgres);
        assert!(sp_pg.is_spanner_pg());
        assert!(sp_pg.effective_pg_disable_prepared_cache());

        let sp_pg_legacy =
            ServerConfig::try_parse_from(["jj-server", "--store-backend=spanner-pg"])
                .expect("parse legacy spanner-pg");
        assert_eq!(
            sp_pg_legacy.store_backend,
            StoreBackendKind::SpannerPostgres
        );
        assert!(sp_pg_legacy.is_spanner_pg());

        let sp_graph = ServerConfig::try_parse_from([
            "jj-server",
            "--store-backend=spanner-graph",
            "--spanner-endpoint=http://spanner.spanner-ns.svc.cluster.local:15000",
            "--spanner-database=instances/default/databases/jjserver",
        ])
        .expect("parse spanner-graph");
        assert_eq!(sp_graph.store_backend, StoreBackendKind::SpannerGraph);
        assert!(sp_graph.is_spanner_graph());
        assert_eq!(sp_graph.spanner_graph_name, "JjServerMetadataGraph");
        assert_eq!(
            sp_graph.spanner_endpoint.as_deref(),
            Some("http://spanner.spanner-ns.svc.cluster.local:15000")
        );
        assert_eq!(
            sp_graph.spanner_database.as_deref(),
            Some("instances/default/databases/jjserver")
        );

        let minio = ServerConfig::try_parse_from(["jj-server", "--blob-store-backend=minio"])
            .expect("parse minio");
        assert_eq!(minio.blob_store_backend, BlobStoreKind::Minio);
        assert_eq!(minio.blob_store_backend, BlobStoreBackendKind::S3);
        if std::env::var("MINIO_ACCESS_KEY")
            .ok()
            .as_deref()
            .unwrap_or("")
            .is_empty()
        {
            assert!(minio.minio_access_key.is_empty());
        }
        if std::env::var("MINIO_SECRET_KEY")
            .ok()
            .as_deref()
            .unwrap_or("")
            .is_empty()
        {
            assert!(minio.minio_secret_key.is_empty());
        }

        let s3_legacy = ServerConfig::try_parse_from(["jj-server", "--blob-store-backend=s3"])
            .expect("parse legacy s3");
        assert_eq!(s3_legacy.blob_store_backend, BlobStoreKind::Minio);

        let gcs = ServerConfig::try_parse_from([
            "jj-server",
            "--blob-store-backend=gcs",
            "--gcs-bucket=my-gcp-project-jj-server-blobs",
            "--gcs-prefix=ci/run-1",
        ])
        .expect("parse gcs");
        assert_eq!(gcs.blob_store_backend, BlobStoreKind::Gcs);
        assert_eq!(
            gcs.gcs_bucket.as_deref(),
            Some("my-gcp-project-jj-server-blobs")
        );
        assert_eq!(gcs.gcs_prefix.as_deref(), Some("ci/run-1"));
        assert_eq!(gcs.gcs_endpoint, "https://storage.googleapis.com");
    }

    #[test]
    fn default_config_leaves_minio_credentials_empty() {
        let def = ServerConfig::default();
        assert!(def.minio_access_key.is_empty());
        assert!(def.minio_secret_key.is_empty());
    }

    #[test]
    fn bazel_enabled_toggle_defaults_true_and_clears_cas_endpoint_when_false() {
        let def = ServerConfig::try_parse_from([
            "jj-server",
            "--bazel-cas-endpoint=http://bazel-build-frontend:8990",
        ])
        .expect("parse default bazel_enabled");
        assert!(def.bazel_enabled);
        assert_eq!(
            def.effective_bazel_cas_endpoint(),
            Some("http://bazel-build-frontend:8990")
        );

        let mut disabled = ServerConfig::try_parse_from([
            "jj-server",
            "--bazel-enabled=false",
            "--bazel-cas-endpoint=http://bazel-build-frontend:8990",
        ])
        .expect("parse bazel_enabled=false");
        assert!(!disabled.bazel_enabled);
        assert_eq!(disabled.effective_bazel_cas_endpoint(), None);
        disabled
            .apply_effective_overrides()
            .expect("apply overrides");
        assert!(disabled.bazel_cas_endpoint.is_none());
    }
}
