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

use std::path::Path;

use jj_server_operator_api::{DatabaseDriver, JjMeta, ObjectStoreBackend};
use k8s_openapi::api::apps::v1::{Deployment, DeploymentSpec};
use k8s_openapi::api::batch::v1::{Job, JobSpec};
use k8s_openapi::api::core::v1::{
    ClusterTrustBundleProjection, Container, ContainerPort, EmptyDirVolumeSource, EnvVar,
    EnvVarSource, HTTPGetAction, PodSpec, PodTemplateSpec, Probe, ProjectedVolumeSource,
    SecretKeySelector, SecretVolumeSource, Service, ServicePort, ServiceSpec, Volume, VolumeMount,
    VolumeProjection,
};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{LabelSelector, ObjectMeta};
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;

use crate::defaults::{
    btreemap, default_container_security_context, default_pod_security_context,
    meta_resource_prefix, namespace_or_default, sha256_hex, BuildOptions, ManifestError,
    ANNOTATION_SCHEMA_VERSION, ANNOTATION_SPEC_HASH, DEFAULT_SCHEMA_VERSION, MANAGED_BY_LABEL,
    MANAGED_BY_VALUE, PART_OF_LABEL, PART_OF_VALUE,
};
use crate::jjserver::DEFAULT_GCS_ENDPOINT;

const DEFAULT_META_LOCAL_PAYLOAD_PATH: &str = "/var/lib/jj-server/payloads";
const DEFAULT_META_SQLITE_PATH: &str = "/var/lib/jj-server/jj-meta.sqlite";
const DEFAULT_META_GRAPH_NAME: &str = "MetaProvenanceGraph";

/// Kubernetes objects reconciled for a `JjMeta` resource.
#[derive(Debug, Clone)]
pub struct JjMetaObjects {
    pub migrate_job: Option<Job>,
    pub deployment: Deployment,
    pub service: Service,
}

/// Constructs the migration Job, Deployment, and Service for `meta` using default options.
pub fn build_jj_meta(meta: &JjMeta) -> Result<JjMetaObjects, ManifestError> {
    build_jj_meta_with_options(meta, &BuildOptions::default())
}

/// Constructs the migration Job, Deployment, and Service for `meta` honoring operator options.
pub fn build_jj_meta_with_options(
    meta: &JjMeta,
    opts: &BuildOptions,
) -> Result<JjMetaObjects, ManifestError> {
    let meta_name = meta.metadata.name.as_deref().unwrap_or("default");
    let ns = namespace_or_default(meta.metadata.namespace.as_deref().unwrap_or("")).to_string();
    let prefix = meta_resource_prefix(meta_name);
    let migrate_name = format!("{prefix}-migrate");
    let deploy_name = prefix.clone();
    let svc_name = prefix;

    let driver = meta.spec.database.driver;
    let payload_backend = meta
        .spec
        .payload_store
        .backend
        .unwrap_or(ObjectStoreBackend::Minio);

    let mut sqlite_path = String::new();
    let mut spanner_endpoint = String::new();
    let mut spanner_database = String::new();
    let mut spanner_graph_name = String::new();
    let mut needs_dsn = false;
    let mut needs_migrate_job = true;

    match driver {
        DatabaseDriver::Sqlite => {
            sqlite_path = meta
                .spec
                .database
                .sqlite_path
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(DEFAULT_META_SQLITE_PATH)
                .to_string();
            needs_migrate_job = false;
        }
        DatabaseDriver::Postgres | DatabaseDriver::SpannerPostgres | DatabaseDriver::SpannerPg => {
            needs_dsn = true;
        }
        DatabaseDriver::SpannerGraph => {
            spanner_endpoint = meta
                .spec
                .database
                .spanner_endpoint
                .as_deref()
                .map(str::trim)
                .unwrap_or("")
                .to_string();
            spanner_database = meta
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
            spanner_graph_name = meta
                .spec
                .database
                .spanner_graph_name
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(DEFAULT_META_GRAPH_NAME)
                .to_string();
        }
    }

    let dsn_secret_name = meta
        .spec
        .database
        .dsn_secret_ref
        .as_ref()
        .map(|s| s.name.trim())
        .unwrap_or("");
    let dsn_secret_key = meta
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
    let mut local_payload_path = String::new();
    let payload_endpoint = meta
        .spec
        .payload_store
        .endpoint
        .as_deref()
        .map(str::trim)
        .unwrap_or("");
    let payload_bucket = meta
        .spec
        .payload_store
        .bucket
        .as_deref()
        .map(str::trim)
        .unwrap_or("");
    let payload_creds_secret = meta
        .spec
        .payload_store
        .credentials_secret_ref
        .as_ref()
        .map(|r| r.name.trim())
        .unwrap_or("");

    match payload_backend {
        ObjectStoreBackend::Minio => {
            if payload_endpoint.is_empty() {
                return Err(ManifestError::Validation(
                    "payloadStore.endpoint is required when payloadStore.backend=minio".to_string(),
                ));
            }
            if payload_bucket.is_empty() {
                return Err(ManifestError::Validation(
                    "payloadStore.bucket is required when payloadStore.backend=minio".to_string(),
                ));
            }
            if payload_creds_secret.is_empty() {
                return Err(ManifestError::Validation(
                    "payloadStore.credentialsSecretRef.name is required when payloadStore.backend=minio".to_string(),
                ));
            }
        }
        ObjectStoreBackend::Gcs => {
            if payload_bucket.is_empty() {
                return Err(ManifestError::Validation(
                    "payloadStore.bucket is required when payloadStore.backend=gcs".to_string(),
                ));
            }
            gcs_endpoint = if payload_endpoint.is_empty() {
                DEFAULT_GCS_ENDPOINT.to_string()
            } else {
                payload_endpoint.to_string()
            };
            gcs_prefix = meta
                .spec
                .payload_store
                .gcs_prefix
                .as_deref()
                .map(str::trim)
                .unwrap_or("")
                .to_string();
        }
        ObjectStoreBackend::Local => {
            local_payload_path = meta
                .spec
                .payload_store
                .local_path
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(DEFAULT_META_LOCAL_PAYLOAD_PATH)
                .to_string();
        }
    }

    let base_labels = btreemap([
        ("app", "jj-meta"),
        (MANAGED_BY_LABEL, MANAGED_BY_VALUE),
        (PART_OF_LABEL, PART_OF_VALUE),
        ("jjserver.io/jjmeta", meta_name),
    ]);
    let selector_labels = btreemap([("app", "jj-meta"), ("jjserver.io/jjmeta", meta_name)]);
    let pod_labels = btreemap([
        ("app", "jj-meta"),
        (PART_OF_LABEL, PART_OF_VALUE),
        ("jjserver.io/jjmeta", meta_name),
    ]);

    let replicas = meta.spec.replicas.unwrap_or(2);
    let table_prefix = meta
        .spec
        .database
        .table_prefix
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or("meta_");
    let max_conns = meta
        .spec
        .database
        .max_conns
        .filter(|&v| v > 0)
        .unwrap_or(20);
    let inline_threshold = meta
        .spec
        .payload_store
        .inline_threshold_bytes
        .filter(|&v| v > 0)
        .unwrap_or(32768);
    let retention_days = if meta.spec.retention_days > 0 {
        meta.spec.retention_days
    } else {
        60
    };
    let node_selector =
        (!meta.spec.node_selector.is_empty()).then(|| meta.spec.node_selector.clone());

    let mut db_env = vec![EnvVar {
        name: "DB_DRIVER".to_string(),
        value: Some(driver.as_str().to_string()),
        value_from: None,
    }];
    if !dsn_secret_name.is_empty() {
        db_env.push(EnvVar {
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
    match driver {
        DatabaseDriver::Sqlite => {
            db_env.push(EnvVar {
                name: "SQLITE_PATH".to_string(),
                value: Some(sqlite_path.clone()),
                value_from: None,
            });
        }
        DatabaseDriver::SpannerGraph => {
            db_env.push(EnvVar {
                name: "SPANNER_ENDPOINT".to_string(),
                value: Some(spanner_endpoint.clone()),
                value_from: None,
            });
            db_env.push(EnvVar {
                name: "SPANNER_DATABASE".to_string(),
                value: Some(spanner_database.clone()),
                value_from: None,
            });
            db_env.push(EnvVar {
                name: "SPANNER_META_GRAPH_NAME".to_string(),
                value: Some(spanner_graph_name.clone()),
                value_from: None,
            });
        }
        _ => {}
    }

    let migrate_job = if needs_migrate_job {
        let spec_hash_input = [
            meta.spec.image.as_str(),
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
                    ("jjserver.io/jjmeta", meta_name),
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
                            ("jjserver.io/jjmeta", meta_name),
                        ])),
                        ..Default::default()
                    }),
                    spec: Some(PodSpec {
                        service_account_name: Some("jj-meta".to_string()),
                        enable_service_links: Some(false),
                        restart_policy: Some("OnFailure".to_string()),
                        node_selector: node_selector.clone(),
                        security_context: Some(default_pod_security_context()),
                        containers: vec![Container {
                            name: "migrate".to_string(),
                            image: Some(meta.spec.image.clone()),
                            security_context: Some(default_container_security_context()),
                            args: Some(vec![
                                "--migrate-only".to_string(),
                                format!("--table-prefix={table_prefix}"),
                                "--max-conns=4".to_string(),
                            ]),
                            env: Some(db_env.clone()),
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

    let mut deploy_env = db_env;
    deploy_env.push(EnvVar {
        name: "PAYLOAD_STORE_BACKEND".to_string(),
        value: Some(payload_backend.as_str().to_string()),
        value_from: None,
    });

    let mut volume_mounts = Vec::new();
    let mut volumes = Vec::new();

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

    match payload_backend {
        ObjectStoreBackend::Minio => {
            deploy_env.push(EnvVar {
                name: "MINIO_ENDPOINT".to_string(),
                value: Some(payload_endpoint.to_string()),
                value_from: None,
            });
            deploy_env.push(EnvVar {
                name: "MINIO_BUCKET".to_string(),
                value: Some(payload_bucket.to_string()),
                value_from: None,
            });
            deploy_env.push(EnvVar {
                name: "MINIO_ACCESS_KEY".to_string(),
                value: None,
                value_from: Some(EnvVarSource {
                    secret_key_ref: Some(SecretKeySelector {
                        name: payload_creds_secret.to_string(),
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
                        name: payload_creds_secret.to_string(),
                        key: "secretKey".to_string(),
                        optional: None,
                    }),
                    ..Default::default()
                }),
            });
        }
        ObjectStoreBackend::Gcs => {
            deploy_env.push(EnvVar {
                name: "GCS_BUCKET".to_string(),
                value: Some(payload_bucket.to_string()),
                value_from: None,
            });
            deploy_env.push(EnvVar {
                name: "GCS_ENDPOINT".to_string(),
                value: Some(gcs_endpoint),
                value_from: None,
            });
            if !gcs_prefix.is_empty() {
                deploy_env.push(EnvVar {
                    name: "GCS_PREFIX".to_string(),
                    value: Some(gcs_prefix),
                    value_from: None,
                });
            }
            if !payload_creds_secret.is_empty() {
                deploy_env.push(EnvVar {
                    name: "GOOGLE_APPLICATION_CREDENTIALS".to_string(),
                    value: Some("/var/run/secrets/gcs/credentials.json".to_string()),
                    value_from: None,
                });
                volume_mounts.push(VolumeMount {
                    name: "gcs-credentials".to_string(),
                    mount_path: "/var/run/secrets/gcs".to_string(),
                    read_only: Some(true),
                    ..Default::default()
                });
                volumes.push(Volume {
                    name: "gcs-credentials".to_string(),
                    secret: Some(SecretVolumeSource {
                        secret_name: Some(payload_creds_secret.to_string()),
                        ..Default::default()
                    }),
                    ..Default::default()
                });
            }
        }
        ObjectStoreBackend::Local => {
            deploy_env.push(EnvVar {
                name: "LOCAL_BLOB_DIR".to_string(),
                value: Some(local_payload_path.clone()),
                value_from: None,
            });
            volume_mounts.push(VolumeMount {
                name: "local-payloads".to_string(),
                mount_path: local_payload_path.clone(),
                ..Default::default()
            });
            volumes.push(Volume {
                name: "local-payloads".to_string(),
                empty_dir: Some(EmptyDirVolumeSource::default()),
                ..Default::default()
            });
        }
    }

    if driver == DatabaseDriver::Sqlite {
        if let Some(parent) = Path::new(&sqlite_path).parent().and_then(Path::to_str) {
            if !parent.is_empty() && parent != "/" && parent != local_payload_path {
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

    deploy_env.push(EnvVar {
        name: "ORCHESTRATOR_MODE".to_string(),
        value: Some(opts.orchestrator_mode.as_str().to_string()),
        value_from: None,
    });
    if opts.orchestrator_mode.is_substrate() {
        deploy_env.push(EnvVar {
            name: "ACTOR_JWT_ISSUER".to_string(),
            value: Some("https://idp.ate-system.svc".to_string()),
            value_from: None,
        });
        deploy_env.push(EnvVar {
            name: "ACTOR_JWT_CA_FILE".to_string(),
            value: Some("/run/servicedns-ca/trust-bundle.pem".to_string()),
            value_from: None,
        });
    }
    deploy_env.push(EnvVar {
        name: "ACTOR_JWT_AUDIENCE".to_string(),
        value: Some("jj-server".to_string()),
        value_from: None,
    });
    let allowed_sas = if opts.bazel_enabled {
        format!("{ns}/seed,{ns}/bazel-build,{ns}/jj-server-operator")
    } else {
        format!("{ns}/seed,{ns}/jj-server-operator")
    };
    deploy_env.push(EnvVar {
        name: "ALLOWED_SERVICE_ACCOUNTS".to_string(),
        value: Some(allowed_sas),
        value_from: None,
    });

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
                    ..Default::default()
                }),
                spec: Some(PodSpec {
                    service_account_name: Some("jj-meta".to_string()),
                    enable_service_links: Some(false),
                    node_selector,
                    security_context: Some(default_pod_security_context()),
                    containers: vec![Container {
                        name: "jj-meta".to_string(),
                        image: Some(meta.spec.image.clone()),
                        security_context: Some(default_container_security_context()),
                        args: Some(vec![
                            "--listen=:50053".to_string(),
                            "--http-listen=:8080".to_string(),
                            format!("--max-conns={max_conns}"),
                            format!("--table-prefix={table_prefix}"),
                            format!("--retention-days={retention_days}"),
                            format!("--inline-threshold-bytes={inline_threshold}"),
                        ]),
                        ports: Some(vec![
                            ContainerPort {
                                name: Some("grpc".to_string()),
                                container_port: 50053,
                                protocol: Some("TCP".to_string()),
                                ..Default::default()
                            },
                            ContainerPort {
                                name: Some("http".to_string()),
                                container_port: 8080,
                                protocol: Some("TCP".to_string()),
                                ..Default::default()
                            },
                        ]),
                        env: Some(deploy_env),
                        readiness_probe: Some(Probe {
                            http_get: Some(HTTPGetAction {
                                path: Some("/readyz".to_string()),
                                port: IntOrString::Int(8080),
                                ..Default::default()
                            }),
                            initial_delay_seconds: Some(3),
                            period_seconds: Some(5),
                            ..Default::default()
                        }),
                        liveness_probe: Some(Probe {
                            http_get: Some(HTTPGetAction {
                                path: Some("/healthz".to_string()),
                                port: IntOrString::Int(8080),
                                ..Default::default()
                            }),
                            initial_delay_seconds: Some(5),
                            period_seconds: Some(10),
                            ..Default::default()
                        }),
                        volume_mounts: (!volume_mounts.is_empty()).then_some(volume_mounts),
                        ..Default::default()
                    }],
                    volumes: (!volumes.is_empty()).then_some(volumes),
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
            namespace: Some(ns),
            labels: Some(base_labels),
            ..Default::default()
        },
        spec: Some(ServiceSpec {
            type_: Some("ClusterIP".to_string()),
            selector: Some(selector_labels),
            ports: Some(vec![ServicePort {
                name: Some("grpc".to_string()),
                port: 50053,
                target_port: Some(IntOrString::Int(50053)),
                protocol: Some("TCP".to_string()),
                app_protocol: Some("kubernetes.io/h2c".to_string()),
                ..Default::default()
            }]),
            ..Default::default()
        }),
        ..Default::default()
    };

    Ok(JjMetaObjects {
        migrate_job,
        deployment,
        service,
    })
}
