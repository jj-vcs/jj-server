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

use jj_server_operator_api::{
    DatabaseDriver, DatabaseSpec, JjMeta, JjMetaSpec, JjServer, JjServerSpec, JjVfs, JjVfsMode,
    JjVfsSpec, LocalObjectReference, ObjectFormat, ObjectStoreBackend, ObjectStoreSpec,
};
use jj_server_operator_manifests::{
    build_jj_meta, build_jj_meta_with_options, build_jj_repository, build_jj_server,
    build_jj_server_with_options, build_jj_vfs_config_map, canonical_jj_meta,
    canonical_jj_repository, canonical_jj_server, default_vfs_ignore_patterns, BuildOptions,
    OrchestratorMode, VfsMountConfig, CANONICAL_BASE_COMMIT_ID, DEFAULT_VFS_CACHE_SIZE_BYTES,
    DEFAULT_VFS_CACHE_SOCKET_PATH,
};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;

#[test]
fn build_jj_server_network_policy_and_defaults() {
    let srv = canonical_jj_server();
    let objs = build_jj_server(&srv).expect("build_jj_server");

    assert_eq!(
        objs.config_map.metadata.name.as_deref(),
        Some("jj-server-config")
    );
    assert_eq!(
        objs.migrate_job
            .as_ref()
            .and_then(|j| j.metadata.name.as_deref()),
        Some("jj-server-migrate")
    );
    assert_eq!(objs.service.metadata.name.as_deref(), Some("jj-server"));
    assert_eq!(
        objs.admin_service.metadata.name.as_deref(),
        Some("jj-server-admin")
    );
    assert_eq!(objs.pdb.metadata.name.as_deref(), Some("jj-server-pdb"));
    assert_eq!(
        objs.network_policy.metadata.name.as_deref(),
        Some("jj-server-ingress")
    );

    let rules = objs
        .network_policy
        .spec
        .as_ref()
        .and_then(|s| s.ingress.as_ref())
        .expect("network policy ingress rules");
    assert_eq!(rules.len(), 2);

    let rule0_ports = rules[0].ports.as_ref().unwrap();
    let rule0_from = rules[0].from.as_ref().unwrap();
    assert_eq!(rule0_ports.len(), 1);
    assert_eq!(rule0_ports[0].port, Some(IntOrString::Int(50051)));
    assert_eq!(rule0_from.len(), 3);
    assert_eq!(
        rule0_from[2]
            .pod_selector
            .as_ref()
            .and_then(|s| s.match_labels.as_ref())
            .and_then(|m| m.get("app"))
            .map(String::as_str),
        Some("jj-cache")
    );

    let rule1_ports = rules[1].ports.as_ref().unwrap();
    let rule1_from = rules[1].from.as_ref().unwrap();
    assert_eq!(rule1_ports.len(), 1);
    assert_eq!(rule1_ports[0].port, Some(IntOrString::Int(50052)));
    assert_eq!(rule1_from.len(), 1);
    let exprs = rule1_from[0]
        .pod_selector
        .as_ref()
        .and_then(|s| s.match_expressions.as_ref())
        .unwrap();
    assert_eq!(exprs.len(), 1);
    assert_eq!(exprs[0].key, "app");
    assert_eq!(exprs[0].operator, "In");
    assert_eq!(
        exprs[0].values.as_deref(),
        Some(
            &[
                "jj-server-operator".to_string(),
                "bazel-build".to_string(),
                "jjserver-make-check".to_string()
            ][..]
        )
    );

    // Non-default CR naming does not collide with default and nil replicas defaults to 4.
    let mut custom = srv.clone();
    custom.metadata.name = Some("canary".to_string());
    custom.spec.replicas = None;
    let custom_objs = build_jj_server(&custom).expect("build canary JjServer");
    assert_eq!(
        custom_objs.deployment.metadata.name.as_deref(),
        Some("jj-server-canary")
    );
    assert_eq!(
        custom_objs
            .deployment
            .spec
            .as_ref()
            .and_then(|s| s.replicas),
        Some(4)
    );
}

#[test]
fn build_jj_vfs_config_map_and_meta_defaults() {
    let mut meta = canonical_jj_meta();
    meta.spec.replicas = None;
    let meta_objs = build_jj_meta(&meta).expect("build_jj_meta");
    assert_eq!(
        meta_objs.deployment.spec.as_ref().and_then(|s| s.replicas),
        Some(2)
    );

    let mut vfs = JjVfs::new(
        "workspace-mount",
        JjVfsSpec {
            mode: JjVfsMode::Fuse,
            repository_ref: LocalObjectReference {
                name: "demo-workload".to_string(),
            },
            cache_size_bytes: None,
            ignore_patterns: vec![],
            cache_socket_path: None,
        },
    );
    vfs.metadata = ObjectMeta {
        name: Some("workspace-mount".to_string()),
        namespace: Some("jj-server-system".to_string()),
        ..Default::default()
    };

    let cm = build_jj_vfs_config_map(&vfs, "demo-workload", "default", CANONICAL_BASE_COMMIT_ID);
    assert_eq!(cm.metadata.name.as_deref(), Some("workspace-mount-config"));
    let data = cm.data.as_ref().expect("ConfigMap data");
    assert_eq!(
        data.get("JJ_SERVER_MOUNT_MODE").map(String::as_str),
        Some("fuse")
    );
    assert_eq!(
        data.get("JJ_SERVER_CACHE_SOCKET").map(String::as_str),
        Some(DEFAULT_VFS_CACHE_SOCKET_PATH)
    );

    let parsed: VfsMountConfig =
        serde_json::from_str(data.get("mount-config.json").expect("mount-config.json"))
            .expect("parse mount-config.json");
    assert_eq!(parsed.mode, JjVfsMode::Fuse);
    assert_eq!(parsed.cache_size_bytes, DEFAULT_VFS_CACHE_SIZE_BYTES);
    assert_eq!(parsed.ignore_patterns, default_vfs_ignore_patterns());

    let mut direct_vfs = vfs;
    direct_vfs.spec.mode = JjVfsMode::Direct;
    direct_vfs.spec.ignore_patterns = vec!["target".to_string(), "dist".to_string()];
    let direct_cm = build_jj_vfs_config_map(
        &direct_vfs,
        "demo-workload",
        "default",
        CANONICAL_BASE_COMMIT_ID,
    );
    let direct_data = direct_cm.data.as_ref().unwrap();
    assert_eq!(
        direct_data.get("JJ_SERVER_MOUNT_MODE").map(String::as_str),
        Some("direct")
    );
    assert_eq!(
        direct_data
            .get("JJ_SERVER_IGNORE_PATTERNS")
            .map(String::as_str),
        Some("target,dist")
    );
}

#[test]
fn build_jj_server_spanner_graph_gcs_local_and_bazel_disabled() {
    let mut srv = JjServer::new(
        "default",
        JjServerSpec {
            image: "REGISTRY/jj-server/jj-server:test".to_string(),
            object_format: ObjectFormat::Sha1,
            database: DatabaseSpec {
                driver: DatabaseDriver::SpannerGraph,
                spanner_endpoint: Some(
                    "http://spanner.spanner-ns.svc.cluster.local:15000".to_string(),
                ),
                spanner_database: Some("instances/default/databases/jjserver".to_string()),
                ..Default::default()
            },
            blob_store: ObjectStoreSpec {
                backend: Some(ObjectStoreBackend::Gcs),
                bucket: Some("my-gcp-project-jj-server-blobs".to_string()),
                gcs_prefix: Some("ci/graph".to_string()),
                ..Default::default()
            },
            bazel_enabled: Some(false),
            ..Default::default()
        },
    );
    srv.metadata = ObjectMeta {
        name: Some("default".to_string()),
        namespace: Some("jj-server-system".to_string()),
        ..Default::default()
    };

    let objs = build_jj_server(&srv).expect("build spanner-graph+gcs+bazel=false");
    let cm = objs.config_map.data.as_ref().unwrap();
    assert_eq!(
        cm.get("JJ_SERVER_STORE").map(String::as_str),
        Some("spanner-graph")
    );
    assert_eq!(
        cm.get("DB_DRIVER").map(String::as_str),
        Some("spanner-graph")
    );
    assert_eq!(
        cm.get("SPANNER_ENDPOINT").map(String::as_str),
        Some("http://spanner.spanner-ns.svc.cluster.local:15000")
    );
    assert_eq!(
        cm.get("SPANNER_DATABASE").map(String::as_str),
        Some("instances/default/databases/jjserver")
    );
    assert_eq!(
        cm.get("SPANNER_GRAPH_NAME").map(String::as_str),
        Some("JjServerMetadataGraph")
    );
    assert_eq!(
        cm.get("BLOB_STORE_BACKEND").map(String::as_str),
        Some("gcs")
    );
    assert_eq!(
        cm.get("GCS_BUCKET").map(String::as_str),
        Some("my-gcp-project-jj-server-blobs")
    );
    assert_eq!(cm.get("GCS_PREFIX").map(String::as_str), Some("ci/graph"));
    assert_eq!(
        cm.get("GCS_ENDPOINT").map(String::as_str),
        Some("https://storage.googleapis.com")
    );
    assert_eq!(cm.get("BAZEL_ENABLED").map(String::as_str), Some("false"));

    for forbidden_key in [
        "BAZEL_CAS_ENDPOINT",
        "BAZEL_CAS_INSTANCE_NAME",
        "BAZEL_CAS_TOKEN_AUDIENCE",
        "BAZEL_CAS_TOKEN_PATH",
        "BAZEL_CAS_UPLOADERS",
        "BAZEL_CAS_QUEUE_BYTES",
        "BLOB_STORE_ENDPOINT",
        "BLOB_STORE_BUCKET",
    ] {
        assert!(
            !cm.contains_key(forbidden_key),
            "ConfigMap unexpectedly contains {forbidden_key:?}"
        );
    }

    let pod_spec = objs
        .deployment
        .spec
        .as_ref()
        .unwrap()
        .template
        .spec
        .as_ref()
        .unwrap();
    assert_eq!(
        pod_spec
            .security_context
            .as_ref()
            .and_then(|s| s.run_as_user),
        Some(65532)
    );
    let ctr = &pod_spec.containers[0];
    assert_eq!(
        ctr.security_context
            .as_ref()
            .and_then(|s| s.read_only_root_filesystem),
        Some(true)
    );
    for env in ctr.env.as_deref().unwrap_or(&[]) {
        assert!(
            env.name != "DATABASE_URL"
                && env.name != "MINIO_ACCESS_KEY"
                && env.name != "MINIO_SECRET_KEY",
            "deployment env unexpectedly contains {}",
            env.name
        );
    }
    for vol in pod_spec.volumes.as_deref().unwrap_or(&[]) {
        assert_ne!(
            vol.name, "cas-token",
            "deployment unexpectedly mounts cas-token when bazelEnabled=false"
        );
    }

    let admin_allowed = objs
        .network_policy
        .spec
        .as_ref()
        .unwrap()
        .ingress
        .as_ref()
        .unwrap()[1]
        .from
        .as_ref()
        .unwrap()[0]
        .pod_selector
        .as_ref()
        .unwrap()
        .match_expressions
        .as_ref()
        .unwrap()[0]
        .values
        .as_ref()
        .unwrap();
    assert!(!admin_allowed.iter().any(|v| v == "bazel-build"));

    // SQLite + local skips MigrateJob and mounts writable local-blobs volume.
    let mut sqlite_srv = srv.clone();
    sqlite_srv.spec.database = DatabaseSpec {
        driver: DatabaseDriver::Sqlite,
        ..Default::default()
    };
    sqlite_srv.spec.blob_store = ObjectStoreSpec {
        backend: Some(ObjectStoreBackend::Local),
        local_path: Some("/var/lib/jj-server/blobs".to_string()),
        ..Default::default()
    };
    let sqlite_objs = build_jj_server(&sqlite_srv).expect("build sqlite+local");
    assert!(sqlite_objs.migrate_job.is_none());
    let sqlite_cm = sqlite_objs.config_map.data.as_ref().unwrap();
    assert_eq!(
        sqlite_cm.get("BLOB_STORE_BACKEND").map(String::as_str),
        Some("local")
    );
    assert_eq!(
        sqlite_cm.get("BLOB_STORE_DIR").map(String::as_str),
        Some("/var/lib/jj-server/blobs")
    );

    // Negative validation: minio requires credentialsSecretRef.
    let mut bad_minio = srv;
    bad_minio.spec.blob_store = ObjectStoreSpec {
        backend: Some(ObjectStoreBackend::Minio),
        endpoint: Some("http://minio:80".to_string()),
        bucket: Some("b".to_string()),
        ..Default::default()
    };
    assert!(build_jj_server(&bad_minio).is_err());
}

#[test]
fn build_jj_meta_spanner_graph_gcs_and_local() {
    let mut meta = JjMeta::new(
        "default",
        JjMetaSpec {
            image: "REGISTRY/jj-server/jj-meta:test".to_string(),
            database: DatabaseSpec {
                driver: DatabaseDriver::SpannerGraph,
                spanner_endpoint: Some(
                    "http://spanner.spanner-ns.svc.cluster.local:15000".to_string(),
                ),
                spanner_database: Some("instances/default/databases/jjserver".to_string()),
                ..Default::default()
            },
            payload_store: ObjectStoreSpec {
                backend: Some(ObjectStoreBackend::Gcs),
                bucket: Some("my-gcp-project-jj-server-blobs".to_string()),
                gcs_prefix: Some("meta-payloads".to_string()),
                ..Default::default()
            },
            retention_days: 60,
            ..Default::default()
        },
    );
    meta.metadata = ObjectMeta {
        name: Some("default".to_string()),
        namespace: Some("jj-server-system".to_string()),
        ..Default::default()
    };

    let objs = build_jj_meta(&meta).expect("build spanner-graph+gcs JjMeta");
    assert!(objs.migrate_job.is_some());

    let envs = objs
        .deployment
        .spec
        .as_ref()
        .unwrap()
        .template
        .spec
        .as_ref()
        .unwrap()
        .containers[0]
        .env
        .as_deref()
        .unwrap_or(&[]);
    let mut env_map = std::collections::BTreeMap::new();
    for e in envs {
        if e.value_from.is_none() {
            if let Some(v) = &e.value {
                env_map.insert(e.name.as_str(), v.as_str());
            }
        }
        assert!(
            e.name != "DATABASE_URL"
                && e.name != "MINIO_ACCESS_KEY"
                && e.name != "MINIO_SECRET_KEY"
        );
    }
    assert_eq!(env_map.get("DB_DRIVER"), Some(&"spanner-graph"));
    assert_eq!(
        env_map.get("SPANNER_ENDPOINT"),
        Some(&"http://spanner.spanner-ns.svc.cluster.local:15000")
    );
    assert_eq!(
        env_map.get("SPANNER_DATABASE"),
        Some(&"instances/default/databases/jjserver")
    );
    assert_eq!(
        env_map.get("SPANNER_META_GRAPH_NAME"),
        Some(&"MetaProvenanceGraph")
    );
    assert_eq!(env_map.get("PAYLOAD_STORE_BACKEND"), Some(&"gcs"));
    assert_eq!(
        env_map.get("GCS_BUCKET"),
        Some(&"my-gcp-project-jj-server-blobs")
    );
    assert_eq!(env_map.get("GCS_PREFIX"), Some(&"meta-payloads"));

    let mut local_meta = meta;
    local_meta.spec.database = DatabaseSpec {
        driver: DatabaseDriver::Sqlite,
        ..Default::default()
    };
    local_meta.spec.payload_store = ObjectStoreSpec {
        backend: Some(ObjectStoreBackend::Local),
        local_path: Some("/var/lib/jj-server/payloads".to_string()),
        ..Default::default()
    };
    let local_objs = build_jj_meta(&local_meta).expect("build sqlite+local JjMeta");
    assert!(local_objs.migrate_job.is_none());
}

#[test]
fn k8s_orchestrator_mode_omits_substrate_resources() {
    let opts = BuildOptions {
        orchestrator_mode: OrchestratorMode::K8s,
        bazel_enabled: false,
    };
    let mut srv = canonical_jj_server();
    srv.spec
        .auth
        .as_mut()
        .unwrap()
        .actor_jwt
        .as_mut()
        .unwrap()
        .issuer = None;
    let srv_objs = build_jj_server_with_options(&srv, &opts).expect("build k8s JjServer");
    let srv_json = serde_json::to_string(&srv_objs.deployment).unwrap();
    assert!(!srv_json.contains("servicedns-ca"));
    assert!(!srv_json.contains("ate-system"));
    assert!(!srv_objs
        .config_map
        .data
        .as_ref()
        .unwrap()
        .contains_key("ACTOR_JWT_CA_CERT_PATH"));
    let np_json = serde_json::to_string(&srv_objs.network_policy).unwrap();
    assert!(!np_json.contains("ate-system"));
    assert!(!np_json.contains("atenet-egress"));

    let meta = canonical_jj_meta();
    let meta_objs = build_jj_meta_with_options(&meta, &opts).expect("build k8s JjMeta");
    let meta_json = serde_json::to_string(&meta_objs.deployment).unwrap();
    assert!(!meta_json.contains("servicedns-ca"));
    assert!(!meta_json.contains("ate-system"));
}

#[test]
fn build_jj_repository_seed_and_gc_manifests() {
    let repo = canonical_jj_repository();
    let objs = build_jj_repository(&repo, "example.com/operator:v1");
    let seed = objs.seed_job.expect("seed job");
    assert_eq!(seed.metadata.name.as_deref(), Some("demo-workload-seed"));
    let pod_spec = seed.spec.unwrap().template.spec.unwrap();
    assert_eq!(
        pod_spec.init_containers.as_ref().unwrap()[0]
            .command
            .as_deref()
            .unwrap(),
        &["/jjserver-seed", "--copy-self=/jjserver-bin/jjserver-seed"][..]
    );
    assert_eq!(
        pod_spec.containers[0].command.as_deref().unwrap(),
        &["/jjserver-bin/jjserver-seed"][..]
    );
    assert_eq!(
        objs.gc_cron_job.metadata.name.as_deref(),
        Some("demo-workload-gc")
    );
    assert_eq!(
        objs.gc_cron_job.spec.as_ref().unwrap().schedule,
        "*/15 * * * *"
    );
}

#[test]
fn non_default_namespace_service_accounts_and_orchestrator_mode() {
    let k8s_opts = BuildOptions {
        orchestrator_mode: OrchestratorMode::K8s,
        bazel_enabled: false,
    };
    let substrate_opts = BuildOptions {
        orchestrator_mode: OrchestratorMode::Substrate,
        bazel_enabled: true,
    };

    let mut srv = canonical_jj_server();
    srv.metadata.namespace = Some("jjs-rust-val".to_string());
    let k8s_srv = build_jj_server_with_options(&srv, &k8s_opts).expect("build k8s JjServer");
    assert_eq!(
        k8s_srv
            .config_map
            .data
            .as_ref()
            .unwrap()
            .get("ORCHESTRATOR_MODE")
            .map(String::as_str),
        Some("k8s")
    );
    let sub_srv = build_jj_server_with_options(&srv, &substrate_opts).expect("build sub JjServer");
    assert_eq!(
        sub_srv
            .config_map
            .data
            .as_ref()
            .unwrap()
            .get("ORCHESTRATOR_MODE")
            .map(String::as_str),
        Some("substrate")
    );

    let mut meta = canonical_jj_meta();
    meta.metadata.namespace = Some("jjs-rust-val".to_string());
    let k8s_meta = build_jj_meta_with_options(&meta, &k8s_opts).expect("build k8s JjMeta");
    let k8s_env: std::collections::BTreeMap<&str, &str> = k8s_meta
        .deployment
        .spec
        .as_ref()
        .unwrap()
        .template
        .spec
        .as_ref()
        .unwrap()
        .containers[0]
        .env
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .filter_map(|e| e.value.as_deref().map(|v| (e.name.as_str(), v)))
        .collect();
    assert_eq!(k8s_env.get("ORCHESTRATOR_MODE"), Some(&"k8s"));
    assert_eq!(
        k8s_env.get("ALLOWED_SERVICE_ACCOUNTS"),
        Some(&"jjs-rust-val/seed,jjs-rust-val/jj-server-operator")
    );

    let sub_meta = build_jj_meta_with_options(&meta, &substrate_opts).expect("build sub JjMeta");
    let sub_env: std::collections::BTreeMap<&str, &str> = sub_meta
        .deployment
        .spec
        .as_ref()
        .unwrap()
        .template
        .spec
        .as_ref()
        .unwrap()
        .containers[0]
        .env
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .filter_map(|e| e.value.as_deref().map(|v| (e.name.as_str(), v)))
        .collect();
    assert_eq!(sub_env.get("ORCHESTRATOR_MODE"), Some(&"substrate"));
    assert_eq!(
        sub_env.get("ALLOWED_SERVICE_ACCOUNTS"),
        Some(&"jjs-rust-val/seed,jjs-rust-val/bazel-build,jjs-rust-val/jj-server-operator")
    );
}
