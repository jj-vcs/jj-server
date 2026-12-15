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

use std::collections::{BTreeMap, HashSet};
use std::path::Path;

use jj_server_operator_api::{
    parse_quantity_bytes, ActorJwtSpec, DatabaseDriver, JjServer, ObjectStoreBackend,
};
use k8s_openapi::api::apps::v1::{Deployment, DeploymentSpec};
use k8s_openapi::api::batch::v1::{Job, JobSpec};
use k8s_openapi::api::core::v1::{
    ClusterTrustBundleProjection, ConfigMap, ConfigMapEnvSource, ConfigMapVolumeSource, Container,
    ContainerPort, EmptyDirVolumeSource, EnvFromSource, EnvVar, EnvVarSource, HTTPGetAction,
    PodSpec, PodTemplateSpec, Probe, ProjectedVolumeSource, SecretKeySelector, SecretVolumeSource,
    Service, ServiceAccountTokenProjection, ServicePort, ServiceSpec, Volume, VolumeMount,
    VolumeProjection,
};
use k8s_openapi::api::networking::v1::{
    NetworkPolicy, NetworkPolicyIngressRule, NetworkPolicyPeer, NetworkPolicyPort,
    NetworkPolicySpec,
};
use k8s_openapi::api::policy::v1::{PodDisruptionBudget, PodDisruptionBudgetSpec};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{
    LabelSelector, LabelSelectorRequirement, ObjectMeta,
};
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use serde::Serialize;

use crate::defaults::{
    btreemap, default_container_security_context, default_pod_security_context, meta_endpoint,
    namespace_or_default, server_admin_service_name, server_resource_prefix, sha256_hex,
    BuildOptions, ManifestError, ANNOTATION_CONFIG_SHA256, ANNOTATION_SCHEMA_VERSION,
    ANNOTATION_SPEC_HASH, DEFAULT_SCHEMA_VERSION, MANAGED_BY_LABEL, MANAGED_BY_VALUE,
    PART_OF_LABEL, PART_OF_VALUE,
};

pub(crate) const DEFAULT_GCS_ENDPOINT: &str = "https://storage.googleapis.com";
const DEFAULT_SERVER_LOCAL_BLOB_PATH: &str = "/var/lib/jj-server/blobs";
const DEFAULT_SERVER_SQLITE_PATH: &str = "/var/lib/jj-server/jj-server.sqlite";
const DEFAULT_SERVER_GRAPH_NAME: &str = "JjServerMetadataGraph";

/// Kubernetes objects reconciled for a `JjServer` resource.
#[derive(Debug, Clone)]
pub struct JjServerObjects {
    pub config_map: ConfigMap,
    pub migrate_job: Option<Job>,
    pub deployment: Deployment,
    pub service: Service,
    pub admin_service: Service,
    pub pdb: PodDisruptionBudget,
    pub network_policy: NetworkPolicy,
    pub config_checksum: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ServerConfigPayload {
    object_format: String,
    database: ServerDatabaseConfig,
    blob_store: ServerBlobConfig,
    object_cache: ServerCacheConfig,
    workspaces: ServerWsConfig,
    bazel_enabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    bazel_cas: Option<ServerCasConfig>,
    auth: ServerAuthConfig,
    #[serde(skip_serializing_if = "Option::is_none")]
    meta_service_endpoint: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ServerDatabaseConfig {
    driver: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    table_prefix: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_conns: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sqlite_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    spanner_endpoint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    spanner_database: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    spanner_graph_name: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ServerBlobConfig {
    backend: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    endpoint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bucket: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    gcs_prefix: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    local_path: Option<String>,
    inline_threshold_bytes: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ServerCacheConfig {
    max_bytes: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ServerWsConfig {
    max_pending_bytes: String,
    flush_timeout_seconds: i64,
    #[serde(rename = "idleTTLSeconds")]
    idle_ttl_seconds: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ServerCasConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    endpoint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    instance_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    token_audience: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    uploaders: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    queue_bytes: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ServerAuthConfig {
    actor_jwt: ActorJwtSpec,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    service_accounts: Vec<String>,
}

/// Constructs all Kubernetes objects for `srv` using default options (`substrate`, `bazelEnabled=true`).
pub fn build_jj_server(srv: &JjServer) -> Result<JjServerObjects, ManifestError> {
    build_jj_server_with_options(srv, &BuildOptions::default())
}

/// Constructs all Kubernetes objects for `srv` honoring operator `BuildOptions`.
pub fn build_jj_server_with_options(
    srv: &JjServer,
    opts: &BuildOptions,
) -> Result<JjServerObjects, ManifestError> {
    let srv_name = srv.metadata.name.as_deref().unwrap_or("default");
    let ns = namespace_or_default(srv.metadata.namespace.as_deref().unwrap_or("")).to_string();
    let prefix = server_resource_prefix(srv_name);
    let cm_name = format!("{prefix}-config");
    let migrate_name = format!("{prefix}-migrate");
    let deploy_name = prefix.clone();
    let svc_name = prefix.clone();
    let admin_svc_name = server_admin_service_name(srv_name);
    let pdb_name = format!("{prefix}-pdb");
    let netpol_name = format!("{prefix}-ingress");

    let driver = srv.spec.database.driver;
    let blob_backend = srv
        .spec
        .blob_store
        .backend
        .unwrap_or(ObjectStoreBackend::Minio);
    let bazel_enabled = srv.spec.bazel_enabled.unwrap_or(opts.bazel_enabled);

    let mut sqlite_path = String::new();
    let mut spanner_endpoint = String::new();
    let mut spanner_database = String::new();
    let mut spanner_graph_name = String::new();
    let mut needs_dsn = false;
    let mut needs_migrate_job = true;

    let store_backend = match driver {
        DatabaseDriver::Sqlite => {
            sqlite_path = srv
                .spec
                .database
                .sqlite_path
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(DEFAULT_SERVER_SQLITE_PATH)
                .to_string();
            needs_migrate_job = false;
            "sqlite"
        }
        DatabaseDriver::Postgres => {
            needs_dsn = true;
            "postgres"
        }
        DatabaseDriver::SpannerPostgres | DatabaseDriver::SpannerPg => {
            needs_dsn = true;
            "spanner-postgres"
        }
        DatabaseDriver::SpannerGraph => {
            spanner_endpoint = srv
                .spec
                .database
                .spanner_endpoint
                .as_deref()
                .map(str::trim)
                .unwrap_or("")
                .to_string();
            spanner_database = srv
                .spec
                .database
                .spanner_database
                .as_deref()
                .map(str::trim)
                .unwrap_or("")
                .to_string();
            if spanner_endpoint.is_empty() || spanner_database.is_empty() {
                return Err(ManifestError::Validation(
                    "database.spannerEndpoint and database.spannerDatabase are required when database.driver=spanner-graph".to_string(),
                ));
            }
            spanner_graph_name = srv
                .spec
                .database
                .spanner_graph_name
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(DEFAULT_SERVER_GRAPH_NAME)
                .to_string();
            "spanner-graph"
        }
    };

    let dsn_secret_name = srv
        .spec
        .database
        .dsn_secret_ref
        .as_ref()
        .map(|s| s.name.trim())
        .unwrap_or("");
    let dsn_secret_key = srv
        .spec
        .database
        .dsn_secret_ref
        .as_ref()
        .map(|s| s.key.trim())
        .unwrap_or("");
    if needs_dsn && (dsn_secret_name.is_empty() || dsn_secret_key.is_empty()) {
        return Err(ManifestError::Validation(format!(
            "database.dsnSecretRef.name and database.dsnSecretRef.key are required when database.driver={driver}"
        )));
    }

    let mut gcs_endpoint = String::new();
    let mut gcs_prefix = String::new();
    let mut local_blob_path = String::new();
    let blob_creds_secret = srv
        .spec
        .blob_store
        .credentials_secret_ref
        .as_ref()
        .map(|r| r.name.trim())
        .unwrap_or("");
    let blob_endpoint = srv
        .spec
        .blob_store
        .endpoint
        .as_deref()
        .map(str::trim)
        .unwrap_or("");
    let blob_bucket = srv
        .spec
        .blob_store
        .bucket
        .as_deref()
        .map(str::trim)
        .unwrap_or("");

    match blob_backend {
        ObjectStoreBackend::Minio => {
            if blob_endpoint.is_empty() {
                return Err(ManifestError::Validation(
                    "blobStore.endpoint is required when blobStore.backend=minio".to_string(),
                ));
            }
            if blob_bucket.is_empty() {
                return Err(ManifestError::Validation(
                    "blobStore.bucket is required when blobStore.backend=minio".to_string(),
                ));
            }
            if blob_creds_secret.is_empty() {
                return Err(ManifestError::Validation(
                    "blobStore.credentialsSecretRef.name is required when blobStore.backend=minio"
                        .to_string(),
                ));
            }
        }
        ObjectStoreBackend::Gcs => {
            if blob_bucket.is_empty() {
                return Err(ManifestError::Validation(
                    "blobStore.bucket is required when blobStore.backend=gcs".to_string(),
                ));
            }
            gcs_endpoint = if blob_endpoint.is_empty() {
                DEFAULT_GCS_ENDPOINT.to_string()
            } else {
                blob_endpoint.to_string()
            };
            gcs_prefix = srv
                .spec
                .blob_store
                .gcs_prefix
                .as_deref()
                .map(str::trim)
                .unwrap_or("")
                .to_string();
        }
        ObjectStoreBackend::Local => {
            local_blob_path = srv
                .spec
                .blob_store
                .local_path
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(DEFAULT_SERVER_LOCAL_BLOB_PATH)
                .to_string();
        }
    }

    let obj_fmt = srv.spec.object_format.as_str();
    let table_prefix = srv
        .spec
        .database
        .table_prefix
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or("cc_");
    let max_conns = srv.spec.database.max_conns.filter(|&v| v > 0).unwrap_or(40);
    let inline_threshold = srv
        .spec
        .blob_store
        .inline_threshold_bytes
        .filter(|&v| v > 0)
        .unwrap_or(16384);

    let cache_qty = srv
        .spec
        .object_cache
        .as_ref()
        .and_then(|c| c.max_bytes.as_ref())
        .filter(|q| !q.0.trim().is_empty());
    let cache_max_bytes: i64 = match cache_qty {
        Some(q) => {
            let v = parse_quantity_bytes(q).map_err(ManifestError::Validation)?;
            if v > 0 {
                v
            } else {
                2 * 1024 * 1024 * 1024
            }
        }
        None => 2 * 1024 * 1024 * 1024,
    };
    let cache_max_bytes_str = cache_qty
        .map(|q| q.0.clone())
        .filter(|s| s != "0")
        .unwrap_or_else(|| "2Gi".to_string());

    let ws_pending_qty = srv
        .spec
        .workspaces
        .as_ref()
        .and_then(|w| w.max_pending_bytes.as_ref())
        .filter(|q| !q.0.trim().is_empty());
    let max_pending_bytes: i64 = match ws_pending_qty {
        Some(q) => {
            let v = parse_quantity_bytes(q).map_err(ManifestError::Validation)?;
            if v > 0 {
                v
            } else {
                64 * 1024 * 1024
            }
        }
        None => 64 * 1024 * 1024,
    };
    let max_pending_bytes_str = ws_pending_qty
        .map(|q| q.0.clone())
        .filter(|s| s != "0")
        .unwrap_or_else(|| "64Mi".to_string());

    let flush_timeout = srv
        .spec
        .workspaces
        .as_ref()
        .and_then(|w| w.flush_timeout_seconds)
        .filter(|&v| v > 0)
        .unwrap_or(10);
    let idle_ttl = srv
        .spec
        .workspaces
        .as_ref()
        .and_then(|w| w.idle_ttl_seconds)
        .filter(|&v| v > 0)
        .unwrap_or(86400);

    let cas_spec = srv.spec.bazel_cas.as_ref();
    let token_audience = cas_spec
        .and_then(|c| c.token_audience.as_deref())
        .filter(|s| !s.is_empty())
        .unwrap_or("jj-server-build");
    let cas_uploaders = cas_spec
        .and_then(|c| c.uploaders)
        .filter(|&v| v > 0)
        .unwrap_or(64);
    let cas_queue_qty = cas_spec
        .and_then(|c| c.queue_bytes.as_ref())
        .filter(|q| !q.0.trim().is_empty());
    let cas_queue_bytes: i64 = match cas_queue_qty {
        Some(q) => {
            let v = parse_quantity_bytes(q).map_err(ManifestError::Validation)?;
            if v > 0 {
                v
            } else {
                256 * 1024 * 1024
            }
        }
        None => 256 * 1024 * 1024,
    };
    let raw_cas_endpoint = cas_spec
        .and_then(|c| c.endpoint.as_deref())
        .map(str::trim)
        .unwrap_or("");
    let cas_endpoint = if let Some(rest) = raw_cas_endpoint.strip_prefix("grpc://") {
        format!("http://{rest}")
    } else {
        raw_cas_endpoint.to_string()
    };
    let cas_instance = cas_spec
        .and_then(|c| c.instance_name.as_deref())
        .filter(|s| !s.is_empty())
        .unwrap_or("jj-server");

    let spec_actor_issuer = srv
        .spec
        .auth
        .as_ref()
        .and_then(|a| a.actor_jwt.as_ref())
        .and_then(|j| j.issuer.as_deref())
        .map(str::trim)
        .unwrap_or("");
    let actor_issuer = if !spec_actor_issuer.is_empty() {
        Some(spec_actor_issuer.to_string())
    } else if opts.orchestrator_mode.is_substrate() {
        Some("https://idp.ate-system.svc".to_string())
    } else {
        None
    };
    let actor_audience = srv
        .spec
        .auth
        .as_ref()
        .and_then(|a| a.actor_jwt.as_ref())
        .and_then(|j| j.audience.as_deref())
        .filter(|s| !s.is_empty())
        .unwrap_or("jj-server");
    let service_accounts: Vec<String> = srv
        .spec
        .auth
        .as_ref()
        .map(|a| a.service_accounts.clone())
        .unwrap_or_default();

    let meta_service_name = srv
        .spec
        .meta_service_ref
        .as_ref()
        .map(|r| r.name.trim())
        .filter(|s| !s.is_empty());

    let cfg_payload = ServerConfigPayload {
        object_format: obj_fmt.to_string(),
        database: ServerDatabaseConfig {
            driver: driver.as_str().to_string(),
            table_prefix: Some(table_prefix.to_string()),
            max_conns: Some(max_conns),
            sqlite_path: (!sqlite_path.is_empty()).then(|| sqlite_path.clone()),
            spanner_endpoint: (!spanner_endpoint.is_empty()).then(|| spanner_endpoint.clone()),
            spanner_database: (!spanner_database.is_empty()).then(|| spanner_database.clone()),
            spanner_graph_name: (!spanner_graph_name.is_empty())
                .then(|| spanner_graph_name.clone()),
        },
        blob_store: match blob_backend {
            ObjectStoreBackend::Minio => ServerBlobConfig {
                backend: blob_backend.as_str().to_string(),
                endpoint: Some(blob_endpoint.to_string()),
                bucket: Some(blob_bucket.to_string()),
                gcs_prefix: None,
                local_path: None,
                inline_threshold_bytes: inline_threshold,
            },
            ObjectStoreBackend::Gcs => ServerBlobConfig {
                backend: blob_backend.as_str().to_string(),
                endpoint: Some(gcs_endpoint.clone()),
                bucket: Some(blob_bucket.to_string()),
                gcs_prefix: (!gcs_prefix.is_empty()).then(|| gcs_prefix.clone()),
                local_path: None,
                inline_threshold_bytes: inline_threshold,
            },
            ObjectStoreBackend::Local => ServerBlobConfig {
                backend: blob_backend.as_str().to_string(),
                endpoint: None,
                bucket: None,
                gcs_prefix: None,
                local_path: Some(local_blob_path.clone()),
                inline_threshold_bytes: inline_threshold,
            },
        },
        object_cache: ServerCacheConfig {
            max_bytes: cache_max_bytes_str,
        },
        workspaces: ServerWsConfig {
            max_pending_bytes: max_pending_bytes_str,
            flush_timeout_seconds: flush_timeout,
            idle_ttl_seconds: idle_ttl,
        },
        bazel_enabled,
        bazel_cas: bazel_enabled.then(|| ServerCasConfig {
            endpoint: cas_spec
                .and_then(|c| c.endpoint.clone())
                .filter(|s| !s.is_empty()),
            instance_name: cas_spec
                .and_then(|c| c.instance_name.clone())
                .filter(|s| !s.is_empty()),
            token_audience: cas_spec
                .and_then(|c| c.token_audience.clone())
                .filter(|s| !s.is_empty()),
            uploaders: cas_spec.and_then(|c| c.uploaders).filter(|&v| v > 0),
            queue_bytes: cas_queue_qty.map(|q| q.0.clone()).filter(|s| s != "0"),
        }),
        auth: ServerAuthConfig {
            actor_jwt: srv
                .spec
                .auth
                .as_ref()
                .and_then(|a| a.actor_jwt.clone())
                .unwrap_or_default(),
            service_accounts: service_accounts.clone(),
        },
        meta_service_endpoint: meta_service_name.map(|m| meta_endpoint(m, &ns)),
    };
    let mut cfg_json = serde_json::to_string_pretty(&cfg_payload)?;
    cfg_json.push('\n');
    let cfg_sha = sha256_hex(&cfg_json);

    let base_labels = btreemap([
        ("app", "jj-server"),
        (MANAGED_BY_LABEL, MANAGED_BY_VALUE),
        (PART_OF_LABEL, PART_OF_VALUE),
        ("jjserver.io/jjserver", srv_name),
    ]);
    let selector_labels = btreemap([("app", "jj-server"), ("jjserver.io/jjserver", srv_name)]);
    let pod_labels = btreemap([
        ("app", "jj-server"),
        (PART_OF_LABEL, PART_OF_VALUE),
        ("jjserver.io/jjserver", srv_name),
    ]);

    let node_selector = if srv.spec.node_selector.is_empty() {
        btreemap([("jj-server/pool", "data")])
    } else {
        srv.spec.node_selector.clone()
    };
    let replicas = srv.spec.replicas.unwrap_or(4);

    let mut cm_data = BTreeMap::new();
    cm_data.insert("config.json".to_string(), cfg_json);
    cm_data.insert("JJ_SERVER_STORE".to_string(), store_backend.to_string());
    cm_data.insert("JJ_SERVER_AUTH_MODE".to_string(), "strict".to_string());
    cm_data.insert(
        "JJ_SERVER_INDEX_DIR".to_string(),
        "/var/cache/jj-index".to_string(),
    );
    cm_data.insert("OBJECT_FORMAT".to_string(), obj_fmt.to_string());
    cm_data.insert("DB_DRIVER".to_string(), driver.as_str().to_string());
    cm_data.insert("DB_TABLE_PREFIX".to_string(), table_prefix.to_string());
    cm_data.insert("DB_MAX_CONNS".to_string(), max_conns.to_string());
    cm_data.insert(
        "BLOB_STORE_BACKEND".to_string(),
        blob_backend.as_str().to_string(),
    );
    cm_data.insert(
        "BLOB_INLINE_THRESHOLD_BYTES".to_string(),
        inline_threshold.to_string(),
    );
    cm_data.insert(
        "OBJECT_CACHE_MAX_BYTES".to_string(),
        cache_max_bytes.to_string(),
    );
    cm_data.insert(
        "WORKSPACES_MAX_PENDING_BYTES".to_string(),
        max_pending_bytes.to_string(),
    );
    cm_data.insert(
        "WORKSPACES_FLUSH_TIMEOUT_SECONDS".to_string(),
        flush_timeout.to_string(),
    );
    cm_data.insert(
        "WORKSPACES_IDLE_TTL_SECONDS".to_string(),
        idle_ttl.to_string(),
    );
    cm_data.insert(
        "ORCHESTRATOR_MODE".to_string(),
        opts.orchestrator_mode.as_str().to_string(),
    );
    cm_data.insert("BAZEL_ENABLED".to_string(), bazel_enabled.to_string());
    if let Some(issuer) = actor_issuer {
        cm_data.insert("ACTOR_JWT_ISSUER".to_string(), issuer);
    }
    cm_data.insert("ACTOR_JWT_AUDIENCE".to_string(), actor_audience.to_string());
    if opts.orchestrator_mode.is_substrate() {
        cm_data.insert(
            "ACTOR_JWT_CA_CERT_PATH".to_string(),
            "/run/servicedns-ca/trust-bundle.pem".to_string(),
        );
    }
    cm_data.insert(
        "ALLOWED_SERVICE_ACCOUNTS".to_string(),
        service_accounts.join(","),
    );

    match driver {
        DatabaseDriver::Sqlite => {
            cm_data.insert("SQLITE_PATH".to_string(), sqlite_path.clone());
        }
        DatabaseDriver::SpannerPostgres | DatabaseDriver::SpannerPg => {
            cm_data.insert("PG_DISABLE_PREPARED_CACHE".to_string(), "true".to_string());
        }
        DatabaseDriver::SpannerGraph => {
            cm_data.insert("SPANNER_ENDPOINT".to_string(), spanner_endpoint.clone());
            cm_data.insert("SPANNER_DATABASE".to_string(), spanner_database.clone());
            cm_data.insert("SPANNER_GRAPH_NAME".to_string(), spanner_graph_name.clone());
        }
        DatabaseDriver::Postgres => {}
    }

    match blob_backend {
        ObjectStoreBackend::Minio => {
            cm_data.insert("BLOB_STORE_ENDPOINT".to_string(), blob_endpoint.to_string());
            cm_data.insert("BLOB_STORE_BUCKET".to_string(), blob_bucket.to_string());
        }
        ObjectStoreBackend::Gcs => {
            cm_data.insert("GCS_BUCKET".to_string(), blob_bucket.to_string());
            cm_data.insert("GCS_ENDPOINT".to_string(), gcs_endpoint);
            if !gcs_prefix.is_empty() {
                cm_data.insert("GCS_PREFIX".to_string(), gcs_prefix);
            }
            if !blob_creds_secret.is_empty() {
                cm_data.insert(
                    "GOOGLE_APPLICATION_CREDENTIALS".to_string(),
                    "/var/run/secrets/gcs/credentials.json".to_string(),
                );
            }
        }
        ObjectStoreBackend::Local => {
            cm_data.insert("BLOB_STORE_DIR".to_string(), local_blob_path.clone());
            cm_data.insert("LOCAL_BLOB_DIR".to_string(), local_blob_path.clone());
        }
    }

    if bazel_enabled {
        cm_data.insert(
            "BAZEL_CAS_INSTANCE_NAME".to_string(),
            cas_instance.to_string(),
        );
        cm_data.insert(
            "BAZEL_CAS_TOKEN_AUDIENCE".to_string(),
            token_audience.to_string(),
        );
        cm_data.insert(
            "BAZEL_CAS_TOKEN_PATH".to_string(),
            "/var/run/secrets/tokens/jj-server-build".to_string(),
        );
        cm_data.insert("BAZEL_CAS_UPLOADERS".to_string(), cas_uploaders.to_string());
        cm_data.insert(
            "BAZEL_CAS_QUEUE_BYTES".to_string(),
            cas_queue_bytes.to_string(),
        );
        if !cas_endpoint.is_empty() {
            cm_data.insert("BAZEL_CAS_ENDPOINT".to_string(), cas_endpoint);
        }
    }
    if let Some(allowlist) = format_project_sa_allowlist(&service_accounts) {
        cm_data.insert("JJ_SERVER_PROJECT_SA_ALLOWLIST".to_string(), allowlist);
    }
    if let Some(meta_name) = meta_service_name {
        cm_data.insert("META_SERVICE_NAME".to_string(), meta_name.to_string());
    }

    let config_map = ConfigMap {
        metadata: ObjectMeta {
            name: Some(cm_name.clone()),
            namespace: Some(ns.clone()),
            labels: Some(base_labels.clone()),
            ..Default::default()
        },
        data: Some(cm_data),
        ..Default::default()
    };

    let migrate_job = if needs_migrate_job {
        let mut migrate_env = Vec::new();
        if !dsn_secret_name.is_empty() {
            migrate_env.push(EnvVar {
                name: "DATABASE_URL".to_string(),
                value: None,
                value_from: Some(EnvVarSource {
                    secret_key_ref: Some(SecretKeySelector {
                        name: dsn_secret_name.to_string(),
                        key: dsn_secret_key.to_string(),
                        optional: None,
                    }),
                    ..Default::default()
                }),
            });
        }
        let spec_hash_input = [
            srv.spec.image.as_str(),
            driver.as_str(),
            table_prefix,
            dsn_secret_name,
            dsn_secret_key,
            spanner_endpoint.as_str(),
            spanner_database.as_str(),
            spanner_graph_name.as_str(),
        ]
        .join("|");
        Some(Job {
            metadata: ObjectMeta {
                name: Some(migrate_name.clone()),
                namespace: Some(ns.clone()),
                labels: Some(btreemap([
                    ("app", migrate_name.as_str()),
                    ("app.kubernetes.io/component", "migration"),
                    (MANAGED_BY_LABEL, MANAGED_BY_VALUE),
                    (PART_OF_LABEL, PART_OF_VALUE),
                    ("jjserver.io/jjserver", srv_name),
                ])),
                annotations: Some(btreemap([
                    (ANNOTATION_SCHEMA_VERSION, DEFAULT_SCHEMA_VERSION),
                    (ANNOTATION_SPEC_HASH, sha256_hex(&spec_hash_input).as_str()),
                ])),
                ..Default::default()
            },
            spec: Some(JobSpec {
                backoff_limit: Some(3),
                template: PodTemplateSpec {
                    metadata: Some(ObjectMeta {
                        labels: Some(btreemap([
                            ("app", migrate_name.as_str()),
                            (PART_OF_LABEL, PART_OF_VALUE),
                            ("jjserver.io/jjserver", srv_name),
                        ])),
                        ..Default::default()
                    }),
                    spec: Some(PodSpec {
                        service_account_name: Some("jj-server".to_string()),
                        enable_service_links: Some(false),
                        restart_policy: Some("OnFailure".to_string()),
                        node_selector: Some(node_selector.clone()),
                        security_context: Some(default_pod_security_context()),
                        containers: vec![Container {
                            name: "migrate".to_string(),
                            image: Some(srv.spec.image.clone()),
                            args: Some(vec!["--migrate-only".to_string()]),
                            security_context: Some(default_container_security_context()),
                            env_from: Some(vec![EnvFromSource {
                                config_map_ref: Some(ConfigMapEnvSource {
                                    name: cm_name.clone(),
                                    optional: None,
                                }),
                                ..Default::default()
                            }]),
                            env: (!migrate_env.is_empty()).then_some(migrate_env),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }),
                },
                ..Default::default()
            }),
            ..Default::default()
        })
    } else {
        None
    };

    let mut deploy_env = Vec::new();
    if !dsn_secret_name.is_empty() {
        deploy_env.push(EnvVar {
            name: "DATABASE_URL".to_string(),
            value: None,
            value_from: Some(EnvVarSource {
                secret_key_ref: Some(SecretKeySelector {
                    name: dsn_secret_name.to_string(),
                    key: dsn_secret_key.to_string(),
                    optional: None,
                }),
                ..Default::default()
            }),
        });
    }
    if blob_backend == ObjectStoreBackend::Minio {
        deploy_env.push(EnvVar {
            name: "MINIO_ACCESS_KEY".to_string(),
            value: None,
            value_from: Some(EnvVarSource {
                secret_key_ref: Some(SecretKeySelector {
                    name: blob_creds_secret.to_string(),
                    key: "accessKey".to_string(),
                    optional: None,
                }),
                ..Default::default()
            }),
        });
        deploy_env.push(EnvVar {
            name: "MINIO_SECRET_KEY".to_string(),
            value: None,
            value_from: Some(EnvVarSource {
                secret_key_ref: Some(SecretKeySelector {
                    name: blob_creds_secret.to_string(),
                    key: "secretKey".to_string(),
                    optional: None,
                }),
                ..Default::default()
            }),
        });
    }
    deploy_env.push(EnvVar {
        name: "JJ_SERVER_COMMIT_TOKEN_SECRET".to_string(),
        value: None,
        value_from: Some(EnvVarSource {
            secret_key_ref: Some(SecretKeySelector {
                name: "jjserver-commit-token-secret".to_string(),
                key: "secret".to_string(),
                optional: None,
            }),
            ..Default::default()
        }),
    });

    let mut volume_mounts = vec![VolumeMount {
        name: "config".to_string(),
        mount_path: "/etc/jj-server".to_string(),
        read_only: Some(true),
        ..Default::default()
    }];
    let mut volumes = vec![Volume {
        name: "config".to_string(),
        config_map: Some(ConfigMapVolumeSource {
            name: cm_name.clone(),
            ..Default::default()
        }),
        ..Default::default()
    }];

    if bazel_enabled {
        volume_mounts.push(VolumeMount {
            name: "cas-token".to_string(),
            mount_path: "/var/run/secrets/tokens".to_string(),
            read_only: Some(true),
            ..Default::default()
        });
        volumes.push(Volume {
            name: "cas-token".to_string(),
            projected: Some(ProjectedVolumeSource {
                default_mode: None,
                sources: Some(vec![VolumeProjection {
                    service_account_token: Some(ServiceAccountTokenProjection {
                        audience: Some(token_audience.to_string()),
                        expiration_seconds: Some(3600),
                        path: "jj-server-build".to_string(),
                    }),
                    ..Default::default()
                }]),
            }),
            ..Default::default()
        });
    }

    if opts.orchestrator_mode.is_substrate() {
        volume_mounts.push(VolumeMount {
            name: "servicedns-ca".to_string(),
            mount_path: "/run/servicedns-ca".to_string(),
            read_only: Some(true),
            ..Default::default()
        });
        volumes.push(Volume {
            name: "servicedns-ca".to_string(),
            projected: Some(ProjectedVolumeSource {
                default_mode: Some(420),
                sources: Some(vec![VolumeProjection {
                    cluster_trust_bundle: Some(ClusterTrustBundleProjection {
                        signer_name: Some("servicedns.podcert.ate.dev/identity".to_string()),
                        label_selector: Some(LabelSelector {
                            match_labels: Some(btreemap([("podcert.ate.dev/canarying", "live")])),
                            match_expressions: None,
                        }),
                        path: "trust-bundle.pem".to_string(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }]),
            }),
            ..Default::default()
        });
    }

    volume_mounts.push(VolumeMount {
        name: "jj-index".to_string(),
        mount_path: "/var/cache/jj-index".to_string(),
        ..Default::default()
    });
    volumes.push(Volume {
        name: "jj-index".to_string(),
        empty_dir: Some(EmptyDirVolumeSource::default()),
        ..Default::default()
    });

    if blob_backend == ObjectStoreBackend::Gcs && !blob_creds_secret.is_empty() {
        volume_mounts.push(VolumeMount {
            name: "gcs-credentials".to_string(),
            mount_path: "/var/run/secrets/gcs".to_string(),
            read_only: Some(true),
            ..Default::default()
        });
        volumes.push(Volume {
            name: "gcs-credentials".to_string(),
            secret: Some(SecretVolumeSource {
                secret_name: Some(blob_creds_secret.to_string()),
                ..Default::default()
            }),
            ..Default::default()
        });
    }

    if blob_backend == ObjectStoreBackend::Local {
        volume_mounts.push(VolumeMount {
            name: "local-blobs".to_string(),
            mount_path: local_blob_path.clone(),
            ..Default::default()
        });
        volumes.push(Volume {
            name: "local-blobs".to_string(),
            empty_dir: Some(EmptyDirVolumeSource::default()),
            ..Default::default()
        });
    }

    if driver == DatabaseDriver::Sqlite {
        if let Some(parent) = Path::new(&sqlite_path).parent().and_then(Path::to_str) {
            if !parent.is_empty() && parent != "/" && parent != local_blob_path {
                volume_mounts.push(VolumeMount {
                    name: "sqlite-data".to_string(),
                    mount_path: parent.to_string(),
                    ..Default::default()
                });
                volumes.push(Volume {
                    name: "sqlite-data".to_string(),
                    empty_dir: Some(EmptyDirVolumeSource::default()),
                    ..Default::default()
                });
            }
        }
    }

    let deployment = Deployment {
        metadata: ObjectMeta {
            name: Some(deploy_name),
            namespace: Some(ns.clone()),
            labels: Some(base_labels.clone()),
            ..Default::default()
        },
        spec: Some(DeploymentSpec {
            replicas: Some(replicas),
            selector: LabelSelector {
                match_labels: Some(selector_labels.clone()),
                match_expressions: None,
            },
            template: PodTemplateSpec {
                metadata: Some(ObjectMeta {
                    labels: Some(pod_labels),
                    annotations: Some(btreemap([(ANNOTATION_CONFIG_SHA256, cfg_sha.as_str())])),
                    ..Default::default()
                }),
                spec: Some(PodSpec {
                    enable_service_links: Some(false),
                    service_account_name: Some("jj-server".to_string()),
                    node_selector: Some(node_selector),
                    security_context: Some(default_pod_security_context()),
                    containers: vec![Container {
                        name: "jj-server".to_string(),
                        image: Some(srv.spec.image.clone()),
                        security_context: Some(default_container_security_context()),
                        ports: Some(vec![
                            ContainerPort {
                                name: Some("grpc".to_string()),
                                container_port: 50051,
                                protocol: Some("TCP".to_string()),
                                ..Default::default()
                            },
                            ContainerPort {
                                name: Some("admin".to_string()),
                                container_port: 50052,
                                protocol: Some("TCP".to_string()),
                                ..Default::default()
                            },
                        ]),
                        env_from: Some(vec![EnvFromSource {
                            config_map_ref: Some(ConfigMapEnvSource {
                                name: cm_name,
                                optional: None,
                            }),
                            ..Default::default()
                        }]),
                        env: Some(deploy_env),
                        readiness_probe: Some(Probe {
                            http_get: Some(HTTPGetAction {
                                path: Some("/healthz".to_string()),
                                port: IntOrString::Int(50052),
                                ..Default::default()
                            }),
                            initial_delay_seconds: Some(2),
                            period_seconds: Some(5),
                            timeout_seconds: Some(5),
                            ..Default::default()
                        }),
                        liveness_probe: Some(Probe {
                            http_get: Some(HTTPGetAction {
                                path: Some("/healthz".to_string()),
                                port: IntOrString::Int(50052),
                                ..Default::default()
                            }),
                            initial_delay_seconds: Some(5),
                            period_seconds: Some(10),
                            timeout_seconds: Some(5),
                            ..Default::default()
                        }),
                        volume_mounts: Some(volume_mounts),
                        ..Default::default()
                    }],
                    volumes: Some(volumes),
                    ..Default::default()
                }),
            },
            ..Default::default()
        }),
        ..Default::default()
    };

    let service = Service {
        metadata: ObjectMeta {
            name: Some(svc_name),
            namespace: Some(ns.clone()),
            labels: Some(base_labels.clone()),
            ..Default::default()
        },
        spec: Some(ServiceSpec {
            type_: Some("ClusterIP".to_string()),
            selector: Some(selector_labels.clone()),
            ports: Some(vec![ServicePort {
                name: Some("grpc".to_string()),
                port: 50051,
                target_port: Some(IntOrString::Int(50051)),
                protocol: Some("TCP".to_string()),
                app_protocol: Some("kubernetes.io/h2c".to_string()),
                ..Default::default()
            }]),
            ..Default::default()
        }),
        ..Default::default()
    };

    let admin_service = Service {
        metadata: ObjectMeta {
            name: Some(admin_svc_name),
            namespace: Some(ns.clone()),
            labels: Some(base_labels.clone()),
            ..Default::default()
        },
        spec: Some(ServiceSpec {
            type_: Some("ClusterIP".to_string()),
            selector: Some(selector_labels.clone()),
            ports: Some(vec![ServicePort {
                name: Some("admin".to_string()),
                port: 50052,
                target_port: Some(IntOrString::Int(50052)),
                protocol: Some("TCP".to_string()),
                app_protocol: Some("kubernetes.io/h2c".to_string()),
                ..Default::default()
            }]),
            ..Default::default()
        }),
        ..Default::default()
    };

    let pdb = PodDisruptionBudget {
        metadata: ObjectMeta {
            name: Some(pdb_name),
            namespace: Some(ns.clone()),
            labels: Some(base_labels.clone()),
            ..Default::default()
        },
        spec: Some(PodDisruptionBudgetSpec {
            max_unavailable: Some(IntOrString::Int(1)),
            selector: Some(LabelSelector {
                match_labels: Some(selector_labels),
                match_expressions: None,
            }),
            ..Default::default()
        }),
        ..Default::default()
    };

    let mut netpol_selector = btreemap([("app", "jj-server")]);
    if !srv_name.is_empty() && srv_name != "default" {
        netpol_selector.insert("jjserver.io/jjserver".to_string(), srv_name.to_string());
    }

    let mut grpc_peers = Vec::new();
    if opts.orchestrator_mode.is_substrate() {
        grpc_peers.push(NetworkPolicyPeer {
            namespace_selector: Some(LabelSelector {
                match_labels: Some(btreemap([("kubernetes.io/metadata.name", "ate-system")])),
                match_expressions: None,
            }),
            pod_selector: Some(LabelSelector {
                match_labels: Some(btreemap([("app", "atenet-egress")])),
                match_expressions: None,
            }),
            ip_block: None,
        });
    }
    grpc_peers.push(NetworkPolicyPeer {
        namespace_selector: None,
        pod_selector: Some(LabelSelector {
            match_labels: Some(btreemap([("app", "jjserver-seed")])),
            match_expressions: None,
        }),
        ip_block: None,
    });
    grpc_peers.push(NetworkPolicyPeer {
        namespace_selector: None,
        pod_selector: Some(LabelSelector {
            match_labels: Some(btreemap([("app", "jj-cache")])),
            match_expressions: None,
        }),
        ip_block: None,
    });

    let admin_allowed_apps = if bazel_enabled {
        vec![
            "jj-server-operator".to_string(),
            "bazel-build".to_string(),
            "jjserver-make-check".to_string(),
        ]
    } else {
        vec![
            "jj-server-operator".to_string(),
            "jjserver-make-check".to_string(),
        ]
    };

    let network_policy = NetworkPolicy {
        metadata: ObjectMeta {
            name: Some(netpol_name),
            namespace: Some(ns),
            labels: Some(base_labels),
            ..Default::default()
        },
        spec: Some(NetworkPolicySpec {
            pod_selector: LabelSelector {
                match_labels: Some(netpol_selector),
                match_expressions: None,
            },
            policy_types: Some(vec!["Ingress".to_string()]),
            ingress: Some(vec![
                NetworkPolicyIngressRule {
                    from: Some(grpc_peers),
                    ports: Some(vec![NetworkPolicyPort {
                        protocol: Some("TCP".to_string()),
                        port: Some(IntOrString::Int(50051)),
                        end_port: None,
                    }]),
                },
                NetworkPolicyIngressRule {
                    from: Some(vec![NetworkPolicyPeer {
                        namespace_selector: None,
                        pod_selector: Some(LabelSelector {
                            match_labels: None,
                            match_expressions: Some(vec![LabelSelectorRequirement {
                                key: "app".to_string(),
                                operator: "In".to_string(),
                                values: Some(admin_allowed_apps),
                            }]),
                        }),
                        ip_block: None,
                    }]),
                    ports: Some(vec![NetworkPolicyPort {
                        protocol: Some("TCP".to_string()),
                        port: Some(IntOrString::Int(50052)),
                        end_port: None,
                    }]),
                },
            ]),
            egress: None,
        }),
    };

    Ok(JjServerObjects {
        config_map,
        migrate_job,
        deployment,
        service,
        admin_service,
        pdb,
        network_policy,
        config_checksum: cfg_sha,
    })
}

fn format_project_sa_allowlist(service_accounts: &[String]) -> Option<String> {
    let mut seen = HashSet::with_capacity(service_accounts.len());
    let mut subjects = Vec::with_capacity(service_accounts.len());
    for raw in service_accounts {
        let s = raw.trim();
        if s.is_empty() {
            continue;
        }
        let canonical = if s.starts_with("system:serviceaccount:") {
            s.to_string()
        } else if let Some((ns, name)) = s.split_once('/') {
            if ns.is_empty() || name.is_empty() {
                continue;
            }
            format!("system:serviceaccount:{ns}:{name}")
        } else {
            continue;
        };
        if seen.insert(canonical.clone()) {
            subjects.push(canonical);
        }
    }
    if subjects.is_empty() {
        None
    } else {
        Some(format!("*={}", subjects.join(",")))
    }
}
