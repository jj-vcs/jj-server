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

use jj_server_operator_api::{
    ActorJwtSpec, AuthSpec, BazelCasSpec, DatabaseDriver, DatabaseSpec, JjMeta, JjMetaSpec,
    JjRepository, JjRepositorySpec, JjServer, JjServerSpec, JjVfs, JjVfsMode, JjVfsSpec,
    LocalObjectReference, ObjectCacheSpec, ObjectFormat, ObjectStoreSpec, RepositoryBuildSpec,
    RepositorySeedSpec, SecretKeySelector, WorkspacesSpec,
};
use k8s_openapi::api::core::v1::{
    Capabilities, PodSecurityContext, SeccompProfile, SecurityContext,
};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::jjvfs::{
    default_vfs_ignore_patterns, DEFAULT_VFS_CACHE_SIZE_BYTES, DEFAULT_VFS_CACHE_SOCKET_PATH,
};

/// Control-plane namespace hosting jj-server services.
pub const DEFAULT_NAMESPACE: &str = "jj-server-system";

/// Standard Kubernetes managed-by label key.
pub const MANAGED_BY_LABEL: &str = "app.kubernetes.io/managed-by";

/// Identifies resources reconciled by jj-server-operator.
pub const MANAGED_BY_VALUE: &str = "jj-server-operator";

/// Standard Kubernetes part-of label key.
pub const PART_OF_LABEL: &str = "app.kubernetes.io/part-of";

/// Standard Kubernetes part-of label value for jj-server.
pub const PART_OF_VALUE: &str = "jj-server";

/// Default operator image containing `/manager` and `/jjserver-seed`.
pub const DEFAULT_OPERATOR_IMAGE: &str = "REGISTRY/jj-server/jj-server-operator@sha256:DIGEST";

/// Current portable SQL schema version for jj-server and jj-meta.
pub const DEFAULT_SCHEMA_VERSION: &str = "0001";

/// Records the schema version targeted by a migration Job.
pub const ANNOTATION_SCHEMA_VERSION: &str = "jjserver.io/schema-version";

/// Records the rendered ConfigMap digest on pod templates.
pub const ANNOTATION_CONFIG_SHA256: &str = "jjserver.io/config-sha256";

/// Records a deterministic hash of immutable Job inputs.
pub const ANNOTATION_SPEC_HASH: &str = "jjserver.io/spec-hash";

/// Records the base commit ID observed by a JjVfs ConfigMap or produced by a seed Job.
pub const ANNOTATION_BASE_COMMIT_ID: &str = "jjserver.io/base-commit-id";

/// Canonical 40-hex SHA-1 commit ID used in static manifests and tests for JjVfs.
pub const CANONICAL_BASE_COMMIT_ID: &str = "4b825dc642cb6eb9a060e54bf8d69288fbee4904";

/// Errors produced when validating or rendering Kubernetes manifests.
#[derive(Debug, Error)]
pub enum ManifestError {
    #[error("{0}")]
    Validation(String),
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
}

/// Execution orchestrator environment controlling Substrate-specific mounts and policies.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OrchestratorMode {
    /// Agent Substrate mode with servicedns-ca ClusterTrustBundle and ate-system peers.
    #[default]
    Substrate,
    /// Pure Kubernetes mode with zero Substrate references.
    K8s,
}

impl OrchestratorMode {
    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "k8s" | "kubernetes" => Self::K8s,
            _ => Self::Substrate,
        }
    }

    pub fn is_substrate(self) -> bool {
        matches!(self, Self::Substrate)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Substrate => "substrate",
            Self::K8s => "k8s",
        }
    }
}

/// Operator runtime environment overrides controlling manifest generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BuildOptions {
    pub orchestrator_mode: OrchestratorMode,
    pub bazel_enabled: bool,
}

impl Default for BuildOptions {
    fn default() -> Self {
        Self {
            orchestrator_mode: OrchestratorMode::Substrate,
            bazel_enabled: true,
        }
    }
}

impl BuildOptions {
    /// Reads `ORCHESTRATOR_MODE` and `BAZEL_ENABLED` from the process environment.
    pub fn from_env() -> Self {
        Self::from_env_lookup(|k| std::env::var(k).ok())
    }

    /// Parses `ORCHESTRATOR_MODE` and `BAZEL_ENABLED` using a custom lookup function.
    pub fn from_env_lookup<F>(lookup: F) -> Self
    where
        F: Fn(&str) -> Option<String>,
    {
        let orchestrator_mode = lookup("ORCHESTRATOR_MODE")
            .map(|v| OrchestratorMode::parse(&v))
            .unwrap_or_default();
        let bazel_enabled = lookup("BAZEL_ENABLED")
            .map(|v| parse_bool_env(&v, true))
            .unwrap_or(true);
        Self {
            orchestrator_mode,
            bazel_enabled,
        }
    }
}

fn parse_bool_env(raw: &str, default: bool) -> bool {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" => true,
        "false" | "0" | "no" => false,
        _ => default,
    }
}

/// Returns `"jj-server"` for the default `JjServer` and `"jj-server-<name>"` otherwise.
pub fn server_resource_prefix(name: &str) -> String {
    if name.is_empty() || name == "default" {
        "jj-server".to_string()
    } else {
        format!("jj-server-{name}")
    }
}

/// Returns the admin Service name on port 50052 for a `JjServer`.
pub fn server_admin_service_name(name: &str) -> String {
    format!("{}-admin", server_resource_prefix(name))
}

/// Returns the in-cluster HTTP/2 gRPC URL for a `JjServer` on port 50051.
pub fn server_endpoint(name: &str, namespace: &str) -> String {
    let ns = namespace_or_default(namespace);
    format!(
        "http://{}.{}.svc.cluster.local:50051",
        server_resource_prefix(name),
        ns
    )
}

/// Returns the in-cluster gRPC host:port for a `JjServer` admin service on port 50052.
pub fn server_admin_address(name: &str, namespace: &str) -> String {
    let ns = namespace_or_default(namespace);
    format!(
        "{}.{}.svc.cluster.local:50052",
        server_admin_service_name(name),
        ns
    )
}

/// Returns `"jj-meta"` for the default `JjMeta` and `"jj-meta-<name>"` otherwise.
pub fn meta_resource_prefix(name: &str) -> String {
    if name.is_empty() || name == "default" {
        "jj-meta".to_string()
    } else {
        format!("jj-meta-{name}")
    }
}

/// Returns the in-cluster HTTP/2 gRPC URL for a `JjMeta` service on port 50053.
pub fn meta_endpoint(name: &str, namespace: &str) -> String {
    let ns = namespace_or_default(namespace);
    format!(
        "http://{}.{}.svc.cluster.local:50053",
        meta_resource_prefix(name),
        ns
    )
}

/// Returns the in-cluster gRPC host:port for `bazel-build` on port 50056.
pub fn builds_address(namespace: &str) -> String {
    let ns = namespace_or_default(namespace);
    format!("bazel-build.{ns}.svc.cluster.local:50056")
}

/// Returns the canonical default `JjServer` CR matching `operator/deploy/samples.yaml`.
pub fn canonical_jj_server() -> JjServer {
    let mut node_selector = BTreeMap::new();
    node_selector.insert("jj-server/pool".to_string(), "data".to_string());
    let mut srv = JjServer::new(
        "default",
        JjServerSpec {
            image: "REGISTRY/jj-server/jj-server@sha256:DIGEST".to_string(),
            replicas: Some(4),
            node_selector,
            object_format: ObjectFormat::Sha1,
            database: DatabaseSpec {
                driver: DatabaseDriver::Postgres,
                dsn_secret_ref: Some(SecretKeySelector {
                    name: "jjserver-pg-app".to_string(),
                    key: "uri".to_string(),
                }),
                table_prefix: Some("cc_".to_string()),
                max_conns: Some(40),
                ..Default::default()
            },
            blob_store: ObjectStoreSpec {
                endpoint: Some("http://minio.jj-server-system.svc.cluster.local:80".to_string()),
                bucket: Some("jjserver-blobs".to_string()),
                inline_threshold_bytes: Some(16384),
                credentials_secret_ref: Some(LocalObjectReference {
                    name: "jjserver-minio-creds".to_string(),
                }),
                ..Default::default()
            },
            object_cache: Some(ObjectCacheSpec {
                max_bytes: Some(Quantity("2Gi".to_string())),
            }),
            workspaces: Some(WorkspacesSpec {
                max_pending_bytes: Some(Quantity("64Mi".to_string())),
                flush_timeout_seconds: Some(10),
                idle_ttl_seconds: Some(86400),
            }),
            bazel_enabled: None,
            bazel_cas: Some(BazelCasSpec {
                endpoint: Some(
                    "grpc://bazel-build-frontend.jj-server-build.svc.cluster.local:8990"
                        .to_string(),
                ),
                instance_name: Some("jj-server".to_string()),
                token_audience: Some("jj-server-build".to_string()),
                uploaders: Some(64),
                queue_bytes: Some(Quantity("256Mi".to_string())),
            }),
            auth: Some(AuthSpec {
                actor_jwt: Some(ActorJwtSpec {
                    issuer: Some("https://idp.ate-system.svc".to_string()),
                    audience: Some("jj-server".to_string()),
                }),
                service_accounts: vec![
                    "jj-server-system/seed".to_string(),
                    "jj-server-system/bazel-build".to_string(),
                    "jj-server-system/jj-server-operator".to_string(),
                ],
            }),
            meta_service_ref: Some(LocalObjectReference {
                name: "default".to_string(),
            }),
        },
    );
    srv.metadata = ObjectMeta {
        name: Some("default".to_string()),
        namespace: Some(DEFAULT_NAMESPACE.to_string()),
        ..Default::default()
    };
    srv
}

/// Returns the canonical default `JjMeta` CR matching `operator/deploy/samples.yaml`.
pub fn canonical_jj_meta() -> JjMeta {
    let mut meta = JjMeta::new(
        "default",
        JjMetaSpec {
            image: "REGISTRY/jj-server/jj-meta@sha256:DIGEST".to_string(),
            replicas: Some(2),
            node_selector: BTreeMap::new(),
            database: DatabaseSpec {
                driver: DatabaseDriver::Postgres,
                dsn_secret_ref: Some(SecretKeySelector {
                    name: "jjserver-pg-app".to_string(),
                    key: "uri".to_string(),
                }),
                table_prefix: Some("meta_".to_string()),
                max_conns: Some(20),
                ..Default::default()
            },
            payload_store: ObjectStoreSpec {
                endpoint: Some("http://minio.jj-server-system.svc.cluster.local:80".to_string()),
                bucket: Some("jjserver-meta-payloads".to_string()),
                inline_threshold_bytes: Some(32768),
                credentials_secret_ref: Some(LocalObjectReference {
                    name: "jjserver-minio-creds".to_string(),
                }),
                ..Default::default()
            },
            retention_days: 60,
        },
    );
    meta.metadata = ObjectMeta {
        name: Some("default".to_string()),
        namespace: Some(DEFAULT_NAMESPACE.to_string()),
        ..Default::default()
    };
    meta
}

/// Returns the canonical `demo-workload` `JjRepository` CR matching `operator/deploy/samples.yaml`.
pub fn canonical_jj_repository() -> JjRepository {
    let mut repo = JjRepository::new(
        "demo-workload",
        JjRepositorySpec {
            project_id: "demo-workload".to_string(),
            object_format: ObjectFormat::Sha1,
            server_ref: LocalObjectReference {
                name: "default".to_string(),
            },
            meta_ref: Some(LocalObjectReference {
                name: "default".to_string(),
            }),
            seed: Some(RepositorySeedSpec {
                image: Some("REGISTRY/jj-server/seed-source@sha256:DIGEST".to_string()),
                path: Some("/seed/demo-workload.tar.gz".to_string()),
            }),
            integration_repo_id: "demo-workload-integration".to_string(),
            task_repo_ttl_seconds: Some(86400),
            build: Some(RepositoryBuildSpec {
                warm_targets: vec!["//...".to_string()],
            }),
        },
    );
    repo.metadata = ObjectMeta {
        name: Some("demo-workload".to_string()),
        namespace: Some(DEFAULT_NAMESPACE.to_string()),
        ..Default::default()
    };
    repo
}

/// Returns the canonical `workspace-mount` `JjVfs` CR matching `operator/deploy/samples.yaml`.
pub fn canonical_jj_vfs() -> JjVfs {
    let mut vfs = JjVfs::new(
        "workspace-mount",
        JjVfsSpec {
            mode: JjVfsMode::Fuse,
            repository_ref: LocalObjectReference {
                name: "demo-workload".to_string(),
            },
            cache_size_bytes: Some(DEFAULT_VFS_CACHE_SIZE_BYTES),
            ignore_patterns: default_vfs_ignore_patterns(),
            cache_socket_path: Some(DEFAULT_VFS_CACHE_SOCKET_PATH.to_string()),
        },
    );
    vfs.metadata = ObjectMeta {
        name: Some("workspace-mount".to_string()),
        namespace: Some(DEFAULT_NAMESPACE.to_string()),
        ..Default::default()
    };
    vfs
}

pub(crate) fn namespace_or_default(ns: &str) -> &str {
    if ns.is_empty() {
        DEFAULT_NAMESPACE
    } else {
        ns
    }
}

/// Computes lowercase hex SHA-256 of UTF-8 input.
pub fn sha256_hex(data: &str) -> String {
    let digest = Sha256::digest(data.as_bytes());
    hex::encode(digest)
}

/// Non-root pod security context matching PSS Restricted (`65532:65532`, `RuntimeDefault`).
pub fn default_pod_security_context() -> PodSecurityContext {
    PodSecurityContext {
        run_as_non_root: Some(true),
        run_as_user: Some(65532),
        run_as_group: Some(65532),
        fs_group: Some(65532),
        seccomp_profile: Some(SeccompProfile {
            type_: "RuntimeDefault".to_string(),
            localhost_profile: None,
        }),
        ..Default::default()
    }
}

/// Hardened container security context matching PSS Restricted (read-only rootfs, drop ALL).
pub fn default_container_security_context() -> SecurityContext {
    SecurityContext {
        run_as_non_root: Some(true),
        run_as_user: Some(65532),
        run_as_group: Some(65532),
        read_only_root_filesystem: Some(true),
        allow_privilege_escalation: Some(false),
        capabilities: Some(Capabilities {
            add: None,
            drop: Some(vec!["ALL".to_string()]),
        }),
        seccomp_profile: Some(SeccompProfile {
            type_: "RuntimeDefault".to_string(),
            localhost_profile: None,
        }),
        ..Default::default()
    }
}

pub(crate) fn btreemap<const N: usize>(pairs: [(&str, &str); N]) -> BTreeMap<String, String> {
    pairs
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}
