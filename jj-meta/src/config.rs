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

//! CLI flag and environment variable parsing for `jj-meta`.

use std::fmt;
use std::net::{SocketAddr, ToSocketAddrs};

use clap::Parser;

use crate::auth::{self, OrchestratorMode};
use crate::migrations;
use crate::payload;
use crate::store;

/// Canonical DB driver string for PostgreSQL.
pub const DB_DRIVER_POSTGRES: &str = "postgres";
/// Canonical DB driver string for Spanner PGAdapter.
pub const DB_DRIVER_SPANNER_POSTGRES: &str = "spanner-postgres";
/// Canonical DB driver string for native Spanner Graph.
pub const DB_DRIVER_SPANNER_GRAPH: &str = "spanner-graph";

/// Default jj-server graph name ignored by jj-meta when falling back from `SPANNER_GRAPH_NAME`.
pub const JJ_SERVER_DEFAULT_GRAPH_NAME: &str = "JjServerMetadataGraph";

/// Default gRPC h2c listen address.
pub const DEFAULT_LISTEN_ADDR: &str = ":50053";
/// Default HTTP probe listen address.
pub const DEFAULT_HTTP_LISTEN_ADDR: &str = ":8080";
/// Default maximum SQL connections in pool.
pub const DEFAULT_MAX_CONNS: i32 = 20;
/// Default in-cluster Kubernetes ServiceAccount token path.
pub const DEFAULT_K8S_REVIEWER_TOKEN_FILE: &str =
    "/var/run/secrets/kubernetes.io/serviceaccount/token";

/// Selected database driver backend.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum DbDriver {
    Postgres,
    SpannerPostgres,
    SpannerGraph,
}

impl DbDriver {
    /// Parses `DB_DRIVER` / `STORE_BACKEND` with Go-parity aliases.
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "" | DB_DRIVER_POSTGRES | "postgresql" => Ok(Self::Postgres),
            DB_DRIVER_SPANNER_POSTGRES | "spanner-pg" => Ok(Self::SpannerPostgres),
            DB_DRIVER_SPANNER_GRAPH => Ok(Self::SpannerGraph),
            _ => Err(format!(
                "unsupported DB_DRIVER {raw:?}: expected postgres, spanner-postgres, spanner-pg, or spanner-graph"
            )),
        }
    }

    /// Returns the canonical lowercase driver name logged at startup.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Postgres => DB_DRIVER_POSTGRES,
            Self::SpannerPostgres => DB_DRIVER_SPANNER_POSTGRES,
            Self::SpannerGraph => DB_DRIVER_SPANNER_GRAPH,
        }
    }
}

impl fmt::Display for DbDriver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Raw CLI overrides parsed by `clap` before merging with environment variables.
#[derive(Debug, Default, Parser)]
#[command(
    name = "jj-meta",
    about = "Provenance metadata gRPC server (jjserver.v1.Provenance)"
)]
struct RawCliArgs {
    /// Apply schema migrations and exit.
    #[arg(long = "migrate-only", num_args = 0..=1, default_missing_value = "true")]
    migrate_only: Option<bool>,

    /// Apply schema migrations on startup before serving.
    #[arg(long = "auto-migrate", num_args = 0..=1, default_missing_value = "true")]
    auto_migrate: Option<bool>,

    /// gRPC h2c listen address.
    #[arg(long = "listen")]
    listen: Option<String>,

    /// HTTP health/readiness listen address.
    #[arg(long = "http-listen")]
    http_listen: Option<String>,

    /// Maximum SQL connections in pool.
    #[arg(long = "max-conns", allow_hyphen_values = true)]
    max_conns: Option<i32>,

    /// SQL table prefix.
    #[arg(long = "table-prefix")]
    table_prefix: Option<String>,

    /// Default entity retention window in days.
    #[arg(long = "retention-days", allow_hyphen_values = true)]
    retention_days: Option<i32>,

    /// Maximum inline SQL payload size in bytes before object storage offload.
    #[arg(long = "inline-threshold-bytes", allow_hyphen_values = true)]
    inline_threshold_bytes: Option<i64>,

    /// Database driver: postgres, spanner-postgres (alias spanner-pg), or spanner-graph.
    #[arg(long = "db-driver")]
    db_driver: Option<String>,

    /// PostgreSQL / PGAdapter connection URI.
    #[arg(long = "database-url")]
    database_url: Option<String>,

    /// Spanner Omni / Cloud Spanner gRPC endpoint (for DB_DRIVER=spanner-graph).
    #[arg(long = "spanner-endpoint")]
    spanner_endpoint: Option<String>,

    /// Spanner database URI (for DB_DRIVER=spanner-graph).
    #[arg(long = "spanner-database")]
    spanner_database: Option<String>,

    /// Spanner Property Graph name (default MetaProvenanceGraph).
    #[arg(long = "spanner-graph-name")]
    spanner_graph_name: Option<String>,

    /// MinIO S3 HTTP(S) endpoint.
    #[arg(long = "minio-endpoint")]
    minio_endpoint: Option<String>,

    /// MinIO bucket for offloaded context payloads.
    #[arg(long = "minio-bucket")]
    minio_bucket: Option<String>,

    /// MinIO access key ID.
    #[arg(long = "minio-access-key")]
    minio_access_key: Option<String>,

    /// MinIO secret access key.
    #[arg(long = "minio-secret-key")]
    minio_secret_key: Option<String>,

    /// Orchestration auth mode: substrate or k8s.
    #[arg(long = "orchestrator-mode")]
    orchestrator_mode: Option<String>,

    /// Actor JWT OIDC issuer URL.
    #[arg(long = "actor-jwt-issuer")]
    actor_jwt_issuer: Option<String>,

    /// Required JWT/TokenReview audience.
    #[arg(long = "actor-jwt-audience")]
    actor_jwt_audience: Option<String>,

    /// Optional PEM RootCA bundle for OIDC TLS.
    #[arg(long = "actor-jwt-ca-file")]
    actor_jwt_ca_file: Option<String>,

    /// Comma-separated <namespace>/<name> Kubernetes ServiceAccounts allowed via TokenReview.
    #[arg(long = "allowed-service-accounts")]
    allowed_service_accounts: Option<String>,

    /// Kubernetes API server base URL for TokenReview.
    #[arg(long = "k8s-api-server")]
    k8s_api_server: Option<String>,

    /// Bearer token for TokenReview calls.
    #[arg(long = "k8s-reviewer-token")]
    k8s_reviewer_token: Option<String>,

    /// File containing ServiceAccount token for TokenReview calls.
    #[arg(long = "k8s-reviewer-token-file")]
    k8s_reviewer_token_file: Option<String>,

    /// PEM CA file for Kubernetes API server.
    #[arg(long = "k8s-ca-file")]
    k8s_ca_file: Option<String>,

    /// Disable gRPC authentication (local testing only).
    #[arg(long = "disable-auth", num_args = 0..=1, default_missing_value = "true")]
    disable_auth: Option<bool>,
}

/// Validated runtime configuration for `jj-meta`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CliConfig {
    pub migrate_only: bool,
    pub auto_migrate: bool,
    pub listen_addr: String,
    pub http_listen_addr: String,
    pub max_conns: usize,
    pub table_prefix: String,
    pub retention_days: i32,
    pub inline_threshold_bytes: usize,

    pub db_driver: DbDriver,
    pub database_url: String,
    pub spanner_endpoint: String,
    pub spanner_database: String,
    pub spanner_graph_name: String,

    pub minio_endpoint: String,
    pub minio_bucket: String,
    pub minio_access_key: String,
    pub minio_secret_key: String,

    pub orchestrator_mode: OrchestratorMode,
    pub orchestrator_mode_explicit: bool,
    pub actor_jwt_issuer: String,
    pub actor_jwt_audience: String,
    pub actor_jwt_ca_file: String,
    pub allowed_service_accounts: String,
    pub k8s_api_server: String,
    pub k8s_reviewer_token: String,
    pub k8s_reviewer_token_file: String,
    pub k8s_ca_file: String,
    pub disable_auth: bool,
}

/// Resolves the Spanner Property Graph name for `jj-meta`, preferring
/// `SPANNER_META_GRAPH_NAME`, falling back to `SPANNER_GRAPH_NAME` unless it is
/// `jj-server`'s default `JjServerMetadataGraph`, and otherwise defaulting to
/// `MetaProvenanceGraph`.
pub fn resolve_spanner_meta_graph_name<F>(getenv: &F) -> String
where
    F: Fn(&str) -> Option<String>,
{
    if let Some(explicit) = getenv("SPANNER_META_GRAPH_NAME") {
        let trimmed = explicit.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    if let Some(shared) = getenv("SPANNER_GRAPH_NAME") {
        let trimmed = shared.trim();
        if !trimmed.is_empty() && trimmed != JJ_SERVER_DEFAULT_GRAPH_NAME {
            return trimmed.to_string();
        }
    }
    migrations::DEFAULT_SPANNER_GRAPH_NAME.to_string()
}

/// Normalizes Go `flag`-style single-dash long flags (such as `-migrate-only` or
/// `-max-conns=4`) into double-dash `--` flags before `clap` parsing.
pub fn normalize_go_style_args<I, S>(args: I) -> Vec<String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut out = vec!["jj-meta".to_string()];
    let mut after_double_dash = false;
    for raw in args {
        let s = raw.as_ref();
        if after_double_dash {
            out.push(s.to_string());
            continue;
        }
        if s == "--" {
            after_double_dash = true;
            out.push(s.to_string());
            continue;
        }
        let bytes = s.as_bytes();
        if bytes.len() > 2 && bytes[0] == b'-' && bytes[1].is_ascii_alphabetic() {
            out.push(format!("-{s}"));
        } else {
            out.push(s.to_string());
        }
    }
    out
}

/// Normalizes Go-style listen addresses (including `:50053` and `:8080`) into a `SocketAddr`.
pub fn normalize_listen_addr(raw: &str) -> Result<SocketAddr, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("listen address must not be empty".to_string());
    }
    let normalized = if trimmed.starts_with(':') {
        format!("0.0.0.0{trimmed}")
    } else {
        trimmed.to_string()
    };
    if let Ok(addr) = normalized.parse::<SocketAddr>() {
        return Ok(addr);
    }
    normalized
        .to_socket_addrs()
        .map_err(|e| format!("invalid listen address {raw:?}: {e}"))?
        .next()
        .ok_or_else(|| format!("listen address {raw:?} resolved to no socket addresses"))
}

impl CliConfig {
    /// Parses CLI arguments from `std::env::args_os` and environment variables from `std::env::var`.
    pub fn parse_from_process() -> Result<Self, String> {
        let args: Vec<String> = std::env::args().skip(1).collect();
        Self::parse_from_args_and_env(&args, |k| std::env::var(k).ok())
    }

    /// Parses CLI arguments and environment variables using an injectable `getenv` lookup.
    pub fn parse_from_args_and_env<I, S, F>(args: I, getenv: F) -> Result<Self, String>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
        F: Fn(&str) -> Option<String>,
    {
        let argv = normalize_go_style_args(args);
        let cli = RawCliArgs::try_parse_from(argv).map_err(|e| e.to_string())?;

        let migrate_only = cli.migrate_only.unwrap_or(false);
        let auto_migrate = cli
            .auto_migrate
            .unwrap_or_else(|| env_bool(&getenv, "AUTO_MIGRATE", false));
        let listen_addr = cli
            .listen
            .unwrap_or_else(|| env_or_default(&getenv, "LISTEN_ADDR", DEFAULT_LISTEN_ADDR));
        let http_listen_addr = cli.http_listen.unwrap_or_else(|| {
            env_or_default(&getenv, "HTTP_LISTEN_ADDR", DEFAULT_HTTP_LISTEN_ADDR)
        });
        let max_conns_raw = cli
            .max_conns
            .unwrap_or_else(|| env_i32(&getenv, "MAX_CONNS", DEFAULT_MAX_CONNS));
        let table_prefix_raw = cli.table_prefix.unwrap_or_else(|| {
            env_or_default(&getenv, "TABLE_PREFIX", migrations::DEFAULT_TABLE_PREFIX)
        });
        let retention_days = cli
            .retention_days
            .unwrap_or_else(|| env_i32(&getenv, "RETENTION_DAYS", store::DEFAULT_RETENTION_DAYS));
        let inline_threshold_raw = cli.inline_threshold_bytes.unwrap_or_else(|| {
            env_i64(
                &getenv,
                "INLINE_THRESHOLD_BYTES",
                payload::DEFAULT_INLINE_THRESHOLD_BYTES as i64,
            )
        });

        let db_driver_raw = cli.db_driver.unwrap_or_else(|| {
            first_env_or_default(&getenv, DB_DRIVER_POSTGRES, &["DB_DRIVER", "STORE_BACKEND"])
        });
        let database_url = cli
            .database_url
            .unwrap_or_else(|| getenv("DATABASE_URL").unwrap_or_default());
        let spanner_endpoint = cli
            .spanner_endpoint
            .unwrap_or_else(|| getenv("SPANNER_ENDPOINT").unwrap_or_default());
        let spanner_database_raw = cli
            .spanner_database
            .unwrap_or_else(|| getenv("SPANNER_DATABASE").unwrap_or_default());
        let spanner_graph_name_raw = cli
            .spanner_graph_name
            .unwrap_or_else(|| resolve_spanner_meta_graph_name(&getenv));

        let minio_endpoint = cli
            .minio_endpoint
            .unwrap_or_else(|| getenv("MINIO_ENDPOINT").unwrap_or_default());
        let minio_bucket = cli
            .minio_bucket
            .unwrap_or_else(|| env_or_default(&getenv, "MINIO_BUCKET", payload::DEFAULT_BUCKET));
        let minio_access_key = cli
            .minio_access_key
            .unwrap_or_else(|| getenv("MINIO_ACCESS_KEY").unwrap_or_default());
        let minio_secret_key = cli
            .minio_secret_key
            .unwrap_or_else(|| getenv("MINIO_SECRET_KEY").unwrap_or_default());

        let env_orch_explicit = getenv("ORCHESTRATOR_MODE").is_some_and(|v| !v.trim().is_empty());
        let orchestrator_mode_explicit = env_orch_explicit || cli.orchestrator_mode.is_some();
        let orchestrator_mode_raw = cli.orchestrator_mode.unwrap_or_else(|| {
            env_or_default(
                &getenv,
                "ORCHESTRATOR_MODE",
                OrchestratorMode::Substrate.as_str(),
            )
        });
        let orchestrator_mode = OrchestratorMode::parse(&orchestrator_mode_raw)?;

        let actor_jwt_issuer = cli
            .actor_jwt_issuer
            .unwrap_or_else(|| getenv("ACTOR_JWT_ISSUER").unwrap_or_default());
        let actor_jwt_audience = cli.actor_jwt_audience.unwrap_or_else(|| {
            env_or_default(&getenv, "ACTOR_JWT_AUDIENCE", auth::DEFAULT_AUDIENCE)
        });
        let actor_jwt_ca_file = cli.actor_jwt_ca_file.unwrap_or_else(|| {
            first_env(&getenv, &["ACTOR_JWT_CA_FILE", "ACTOR_JWT_CA_CERT_PATH"])
        });
        let allowed_service_accounts = cli
            .allowed_service_accounts
            .unwrap_or_else(|| getenv("ALLOWED_SERVICE_ACCOUNTS").unwrap_or_default());
        let k8s_api_server = cli
            .k8s_api_server
            .unwrap_or_else(|| first_env(&getenv, &["KUBERNETES_API_SERVER", "K8S_API_SERVER"]));
        let k8s_reviewer_token = cli
            .k8s_reviewer_token
            .unwrap_or_else(|| getenv("KUBERNETES_REVIEWER_TOKEN").unwrap_or_default());
        let k8s_reviewer_token_file = cli.k8s_reviewer_token_file.unwrap_or_else(|| {
            first_env_or_default(
                &getenv,
                DEFAULT_K8S_REVIEWER_TOKEN_FILE,
                &["KUBERNETES_REVIEWER_TOKEN_FILE", "K8S_TOKEN_FILE"],
            )
        });
        let k8s_ca_file = cli
            .k8s_ca_file
            .unwrap_or_else(|| first_env(&getenv, &["KUBERNETES_CA_FILE", "K8S_CA_FILE"]));
        let disable_auth = cli
            .disable_auth
            .unwrap_or_else(|| env_bool(&getenv, "DISABLE_AUTH", false));

        let db_driver = DbDriver::parse(&db_driver_raw)?;
        let table_prefix = migrations::validate_table_prefix(&table_prefix_raw)?;
        if max_conns_raw < 1 {
            return Err(format!("--max-conns must be >= 1 (got {max_conns_raw})"));
        }
        if retention_days < 1 {
            return Err(format!(
                "--retention-days must be >= 1 (got {retention_days})"
            ));
        }
        if inline_threshold_raw < 0 {
            return Err(format!(
                "--inline-threshold-bytes must be >= 0 (got {inline_threshold_raw})"
            ));
        }

        let (spanner_database, spanner_graph_name) = if db_driver == DbDriver::SpannerGraph {
            store::spanner_graph::normalize_spanner_endpoint(&spanner_endpoint)?;
            let db = store::spanner_graph::validate_spanner_database(&spanner_database_raw)?;
            let graph = migrations::validate_graph_name(&spanner_graph_name_raw)?;
            (db, graph)
        } else {
            if database_url.trim().is_empty() {
                return Err(format!(
                    "DATABASE_URL (or --database-url) is required for DB_DRIVER={db_driver}"
                ));
            }
            (spanner_database_raw, spanner_graph_name_raw)
        };

        Ok(Self {
            migrate_only,
            auto_migrate,
            listen_addr,
            http_listen_addr,
            max_conns: max_conns_raw as usize,
            table_prefix,
            retention_days,
            inline_threshold_bytes: inline_threshold_raw as usize,
            db_driver,
            database_url,
            spanner_endpoint,
            spanner_database,
            spanner_graph_name,
            minio_endpoint,
            minio_bucket,
            minio_access_key,
            minio_secret_key,
            orchestrator_mode,
            orchestrator_mode_explicit,
            actor_jwt_issuer,
            actor_jwt_audience,
            actor_jwt_ca_file,
            allowed_service_accounts,
            k8s_api_server,
            k8s_reviewer_token,
            k8s_reviewer_token_file,
            k8s_ca_file,
            disable_auth,
        })
    }
}

pub fn first_env<F>(getenv: &F, keys: &[&str]) -> String
where
    F: Fn(&str) -> Option<String>,
{
    for key in keys {
        if let Some(val) = getenv(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
    }
    String::new()
}

pub fn first_env_or_default<F>(getenv: &F, fallback: &str, keys: &[&str]) -> String
where
    F: Fn(&str) -> Option<String>,
{
    let val = first_env(getenv, keys);
    if !val.is_empty() {
        val
    } else {
        fallback.to_string()
    }
}

pub fn split_csv(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect()
}

fn env_or_default<F>(getenv: &F, key: &str, fallback: &str) -> String
where
    F: Fn(&str) -> Option<String>,
{
    getenv(key)
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| fallback.to_string())
}

fn env_i32<F>(getenv: &F, key: &str, fallback: i32) -> i32
where
    F: Fn(&str) -> Option<String>,
{
    getenv(key)
        .and_then(|v| v.trim().parse::<i32>().ok())
        .unwrap_or(fallback)
}

fn env_i64<F>(getenv: &F, key: &str, fallback: i64) -> i64
where
    F: Fn(&str) -> Option<String>,
{
    getenv(key)
        .and_then(|v| v.trim().parse::<i64>().ok())
        .unwrap_or(fallback)
}

fn parse_go_bool(raw: &str) -> Option<bool> {
    match raw.trim() {
        "1" | "t" | "T" | "true" | "TRUE" | "True" => Some(true),
        "0" | "f" | "F" | "false" | "FALSE" | "False" => Some(false),
        _ => None,
    }
}

fn env_bool<F>(getenv: &F, key: &str, fallback: bool) -> bool
where
    F: Fn(&str) -> Option<String>,
{
    getenv(key)
        .and_then(|v| parse_go_bool(&v))
        .unwrap_or(fallback)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn map_env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        move |k: &str| map.get(k).cloned()
    }

    #[test]
    fn parse_flags_db_driver_selection() {
        struct Case<'a> {
            name: &'a str,
            env: &'a [(&'a str, &'a str)],
            args: &'a [&'a str],
            want_driver: Option<DbDriver>,
            want_graph_name: &'a str,
            want_err: bool,
        }

        let cases = [
            Case {
                name: "default_postgres",
                env: &[(
                    "DATABASE_URL",
                    "postgres://postgres@127.0.0.1:5432/jjserver?sslmode=disable",
                )],
                args: &[],
                want_driver: Some(DbDriver::Postgres),
                want_graph_name: "MetaProvenanceGraph",
                want_err: false,
            },
            Case {
                name: "postgresql_alias",
                env: &[
                    ("DB_DRIVER", "postgresql"),
                    (
                        "DATABASE_URL",
                        "postgres://postgres@127.0.0.1:5432/jjserver?sslmode=disable",
                    ),
                ],
                args: &[],
                want_driver: Some(DbDriver::Postgres),
                want_graph_name: "MetaProvenanceGraph",
                want_err: false,
            },
            Case {
                name: "spanner_postgres_canonical",
                env: &[
                    ("DB_DRIVER", "spanner-postgres"),
                    (
                        "DATABASE_URL",
                        "postgres://postgres@spanner-pgadapter:5432/jjserver?sslmode=disable",
                    ),
                ],
                args: &[],
                want_driver: Some(DbDriver::SpannerPostgres),
                want_graph_name: "MetaProvenanceGraph",
                want_err: false,
            },
            Case {
                name: "spanner_pg_alias",
                env: &[
                    ("DB_DRIVER", "spanner-pg"),
                    (
                        "DATABASE_URL",
                        "postgres://postgres@spanner-pgadapter:5432/jjserver?sslmode=disable",
                    ),
                ],
                args: &[],
                want_driver: Some(DbDriver::SpannerPostgres),
                want_graph_name: "MetaProvenanceGraph",
                want_err: false,
            },
            Case {
                name: "spanner_graph_no_database_url_required",
                env: &[
                    ("DB_DRIVER", "spanner-graph"),
                    (
                        "SPANNER_ENDPOINT",
                        "http://spanner.spanner-ns.svc.cluster.local:15000",
                    ),
                    ("SPANNER_DATABASE", "instances/default/databases/jjserver"),
                    ("SPANNER_GRAPH_NAME", "JjServerMetadataGraph"),
                ],
                args: &[],
                want_driver: Some(DbDriver::SpannerGraph),
                want_graph_name: "MetaProvenanceGraph",
                want_err: false,
            },
            Case {
                name: "spanner_graph_store_backend_fallback_and_meta_graph_override",
                env: &[
                    ("STORE_BACKEND", "spanner-graph"),
                    (
                        "SPANNER_ENDPOINT",
                        "spanner.spanner-ns.svc.cluster.local:15000",
                    ),
                    ("SPANNER_DATABASE", "instances/default/databases/jjserver"),
                    ("SPANNER_META_GRAPH_NAME", "CustomProvenanceGraph"),
                ],
                args: &[],
                want_driver: Some(DbDriver::SpannerGraph),
                want_graph_name: "CustomProvenanceGraph",
                want_err: false,
            },
            Case {
                name: "spanner_graph_missing_endpoint",
                env: &[
                    ("DB_DRIVER", "spanner-graph"),
                    ("SPANNER_DATABASE", "instances/default/databases/jjserver"),
                ],
                args: &[],
                want_driver: None,
                want_graph_name: "",
                want_err: true,
            },
            Case {
                name: "spanner_graph_missing_database",
                env: &[
                    ("DB_DRIVER", "spanner-graph"),
                    (
                        "SPANNER_ENDPOINT",
                        "http://spanner.spanner-ns.svc.cluster.local:15000",
                    ),
                ],
                args: &[],
                want_driver: None,
                want_graph_name: "",
                want_err: true,
            },
            Case {
                name: "postgres_missing_database_url",
                env: &[("DB_DRIVER", "postgres")],
                args: &[],
                want_driver: None,
                want_graph_name: "",
                want_err: true,
            },
            Case {
                name: "unsupported_driver",
                env: &[
                    ("DB_DRIVER", "mysql"),
                    ("DATABASE_URL", "mysql://localhost/db"),
                ],
                args: &[],
                want_driver: None,
                want_graph_name: "",
                want_err: true,
            },
        ];

        for tc in cases {
            let res = CliConfig::parse_from_args_and_env(tc.args, map_env(tc.env));
            assert_eq!(
                res.is_err(),
                tc.want_err,
                "case {}: res = {:?}",
                tc.name,
                res
            );
            if let Ok(cfg) = res {
                assert_eq!(
                    Some(cfg.db_driver),
                    tc.want_driver,
                    "case {}: driver mismatch",
                    tc.name
                );
                assert_eq!(
                    cfg.spanner_graph_name, tc.want_graph_name,
                    "case {}: graph name mismatch",
                    tc.name
                );
            }
        }
    }

    #[test]
    fn go_style_single_dash_flags_and_validation() {
        let env = map_env(&[(
            "DATABASE_URL",
            "postgres://postgres@127.0.0.1:5432/postgres?sslmode=disable",
        )]);
        let cfg = CliConfig::parse_from_args_and_env(
            [
                "-migrate-only",
                "-table-prefix=alt_",
                "-max-conns=4",
                "-retention-days=90",
                "-inline-threshold-bytes=16384",
                "-orchestrator-mode=k8s",
                "-disable-auth=true",
            ],
            &env,
        )
        .expect("single-dash Go flags");
        assert!(cfg.migrate_only);
        assert_eq!(cfg.table_prefix, "alt_");
        assert_eq!(cfg.max_conns, 4);
        assert_eq!(cfg.retention_days, 90);
        assert_eq!(cfg.inline_threshold_bytes, 16384);
        assert_eq!(cfg.orchestrator_mode, OrchestratorMode::K8s);
        assert!(cfg.orchestrator_mode_explicit);
        assert!(cfg.disable_auth);

        assert!(CliConfig::parse_from_args_and_env(["--max-conns=0"], &env).is_err());
        assert!(CliConfig::parse_from_args_and_env(["--retention-days", "-1"], &env).is_err());
        assert!(
            CliConfig::parse_from_args_and_env(["--inline-threshold-bytes", "-5"], &env).is_err()
        );
    }

    #[test]
    fn normalize_listen_addr_handles_go_colon_port_forms() {
        assert_eq!(
            normalize_listen_addr(":50053").unwrap(),
            "0.0.0.0:50053".parse::<SocketAddr>().unwrap()
        );
        assert_eq!(
            normalize_listen_addr(":8080").unwrap(),
            "0.0.0.0:8080".parse::<SocketAddr>().unwrap()
        );
        assert_eq!(
            normalize_listen_addr("127.0.0.1:50053").unwrap(),
            "127.0.0.1:50053".parse::<SocketAddr>().unwrap()
        );
        assert_eq!(
            normalize_listen_addr("[::]:50053").unwrap(),
            "[::]:50053".parse::<SocketAddr>().unwrap()
        );
        assert!(normalize_listen_addr("").is_err());
    }
}
