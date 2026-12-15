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

use std::fs;
use std::path::PathBuf;

use jj_server_operator_api::{
    parse_quantity_bytes, DatabaseDriver, JjMeta, JjRepository, JjServer, JjVfs, JjVfsMode,
    ObjectFormat, ObjectStoreBackend, GROUP, VERSION,
};
use k8s_openapi::apiextensions_apiserver::pkg::apis::apiextensions::v1::CustomResourceDefinition;
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use kube::CustomResourceExt;
use serde::Deserialize;

fn samples_yaml_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("deploy")
        .join("samples.yaml")
}

fn crd_dir_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("..")
        .join("deploy")
        .join("charts")
        .join("jj-server")
        .join("crds")
}

#[test]
fn samples_yaml_deserializes_and_roundtrips() {
    let raw = fs::read_to_string(samples_yaml_path()).expect("read operator/deploy/samples.yaml");
    let mut docs: Vec<serde_yaml::Value> = Vec::new();
    for doc in serde_yaml::Deserializer::from_str(&raw) {
        let val = serde_yaml::Value::deserialize(doc).expect("parse YAML doc");
        if !val.is_null() {
            docs.push(val);
        }
    }
    assert_eq!(docs.len(), 4, "samples.yaml must contain 4 CR documents");

    let srv: JjServer = serde_yaml::from_value(docs[0].clone()).expect("decode JjServer");
    assert_eq!(srv.metadata.name.as_deref(), Some("default"));
    assert_eq!(srv.metadata.namespace.as_deref(), Some("jj-server-system"));
    assert_eq!(srv.spec.image, "REGISTRY/jj-server/jj-server@sha256:DIGEST");
    assert_eq!(srv.spec.replicas, Some(4));
    assert_eq!(
        srv.spec
            .node_selector
            .get("jj-server/pool")
            .map(String::as_str),
        Some("data")
    );
    assert_eq!(srv.spec.object_format, ObjectFormat::Sha1);
    assert_eq!(srv.spec.database.driver, DatabaseDriver::Postgres);
    let dsn = srv
        .spec
        .database
        .dsn_secret_ref
        .as_ref()
        .expect("dsnSecretRef");
    assert_eq!(dsn.name, "jjserver-pg-app");
    assert_eq!(dsn.key, "uri");
    assert_eq!(srv.spec.database.table_prefix.as_deref(), Some("cc_"));
    assert_eq!(srv.spec.database.max_conns, Some(40));
    assert_eq!(srv.spec.blob_store.backend, None);
    assert_eq!(
        srv.spec.blob_store.endpoint.as_deref(),
        Some("http://minio.jj-server-system.svc.cluster.local:80")
    );
    assert_eq!(
        srv.spec.blob_store.bucket.as_deref(),
        Some("jjserver-blobs")
    );
    assert_eq!(srv.spec.blob_store.inline_threshold_bytes, Some(16384));
    assert_eq!(
        srv.spec
            .blob_store
            .credentials_secret_ref
            .as_ref()
            .map(|r| r.name.as_str()),
        Some("jjserver-minio-creds")
    );
    assert_eq!(
        parse_quantity_bytes(
            srv.spec
                .object_cache
                .as_ref()
                .and_then(|c| c.max_bytes.as_ref())
                .expect("objectCache.maxBytes")
        )
        .unwrap(),
        2 * 1024 * 1024 * 1024
    );
    let ws = srv.spec.workspaces.as_ref().expect("workspaces");
    assert_eq!(
        parse_quantity_bytes(ws.max_pending_bytes.as_ref().expect("maxPendingBytes")).unwrap(),
        64 * 1024 * 1024
    );
    assert_eq!(ws.flush_timeout_seconds, Some(10));
    assert_eq!(ws.idle_ttl_seconds, Some(86400));
    let cas = srv.spec.bazel_cas.as_ref().expect("bazelCas");
    assert_eq!(
        cas.endpoint.as_deref(),
        Some("grpc://bazel-build-frontend.jj-server-build.svc.cluster.local:8990")
    );
    assert_eq!(cas.instance_name.as_deref(), Some("jj-server"));
    assert_eq!(cas.token_audience.as_deref(), Some("jj-server-build"));
    assert_eq!(cas.uploaders, Some(64));
    assert_eq!(
        parse_quantity_bytes(cas.queue_bytes.as_ref().expect("queueBytes")).unwrap(),
        256 * 1024 * 1024
    );
    let auth = srv.spec.auth.as_ref().expect("auth");
    let jwt = auth.actor_jwt.as_ref().expect("actorJwt");
    assert_eq!(jwt.issuer.as_deref(), Some("https://idp.ate-system.svc"));
    assert_eq!(jwt.audience.as_deref(), Some("jj-server"));
    assert_eq!(
        auth.service_accounts,
        vec![
            "jj-server-system/seed",
            "jj-server-system/bazel-build",
            "jj-server-system/jj-server-operator",
        ]
    );
    assert_eq!(
        srv.spec.meta_service_ref.as_ref().map(|r| r.name.as_str()),
        Some("default")
    );

    // JSON round-trip check preserving camelCase field names (including idleTTLSeconds).
    let srv_json = serde_json::to_value(&srv).expect("serialize JjServer");
    assert_eq!(srv_json["spec"]["workspaces"]["idleTTLSeconds"], 86400);
    let srv_rt: JjServer = serde_json::from_value(srv_json).expect("roundtrip JjServer");
    assert_eq!(srv, srv_rt);

    let meta: JjMeta = serde_yaml::from_value(docs[1].clone()).expect("decode JjMeta");
    assert_eq!(meta.metadata.name.as_deref(), Some("default"));
    assert_eq!(meta.spec.replicas, Some(2));
    assert_eq!(meta.spec.database.driver, DatabaseDriver::Postgres);
    assert_eq!(meta.spec.database.table_prefix.as_deref(), Some("meta_"));
    assert_eq!(meta.spec.database.max_conns, Some(20));
    assert_eq!(
        meta.spec.payload_store.bucket.as_deref(),
        Some("jjserver-meta-payloads")
    );
    assert_eq!(meta.spec.payload_store.inline_threshold_bytes, Some(32768));
    assert_eq!(meta.spec.retention_days, 60);
    let meta_rt: JjMeta =
        serde_json::from_str(&serde_json::to_string(&meta).unwrap()).expect("roundtrip JjMeta");
    assert_eq!(meta, meta_rt);

    let repo: JjRepository = serde_yaml::from_value(docs[2].clone()).expect("decode JjRepository");
    assert_eq!(repo.metadata.name.as_deref(), Some("demo-workload"));
    assert_eq!(repo.spec.project_id, "demo-workload");
    assert_eq!(repo.spec.object_format, ObjectFormat::Sha1);
    assert_eq!(repo.spec.server_ref.name, "default");
    assert_eq!(
        repo.spec.meta_ref.as_ref().map(|r| r.name.as_str()),
        Some("default")
    );
    let seed = repo.spec.seed.as_ref().expect("seed");
    assert_eq!(
        seed.image.as_deref(),
        Some("REGISTRY/jj-server/seed-source@sha256:DIGEST")
    );
    assert_eq!(seed.path.as_deref(), Some("/seed/demo-workload.tar.gz"));
    assert_eq!(repo.spec.integration_repo_id, "demo-workload-integration");
    assert_eq!(repo.spec.task_repo_ttl_seconds, Some(86400));
    assert_eq!(
        repo.spec.build.as_ref().map(|b| b.warm_targets.clone()),
        Some(vec!["//...".to_string()])
    );
    let repo_json = serde_json::to_value(&repo).expect("serialize JjRepository");
    assert_eq!(repo_json["spec"]["taskRepoTTLSeconds"], 86400);
    let repo_rt: JjRepository = serde_json::from_value(repo_json).expect("roundtrip JjRepository");
    assert_eq!(repo, repo_rt);

    let vfs: JjVfs = serde_yaml::from_value(docs[3].clone()).expect("decode JjVfs");
    assert_eq!(vfs.metadata.name.as_deref(), Some("workspace-mount"));
    assert_eq!(vfs.spec.mode, JjVfsMode::Fuse);
    assert_eq!(vfs.spec.repository_ref.name, "demo-workload");
    assert_eq!(vfs.spec.cache_size_bytes, Some(268435456));
    assert_eq!(
        vfs.spec.ignore_patterns,
        vec!["__pycache__", ".pytest_cache", "bazel-*"]
    );
    assert_eq!(
        vfs.spec.cache_socket_path.as_deref(),
        Some("/run/jj-cache/jj-cache.sock")
    );
    let vfs_rt: JjVfs =
        serde_json::from_str(&serde_json::to_string(&vfs).unwrap()).expect("roundtrip JjVfs");
    assert_eq!(vfs, vfs_rt);
}

#[test]
fn minimal_spanner_graph_and_gcs_configs_deserialize() {
    let spanner_srv_yaml = r#"
apiVersion: jjserver.io/v1alpha1
kind: JjServer
metadata:
  name: default
  namespace: jj-server-system
spec:
  image: REGISTRY/jj-server/jj-server@sha256:DIGEST
  objectFormat: sha1
  database:
    driver: spanner-graph
    spannerEndpoint: http://spanner.spanner-ns.svc.cluster.local:15000
    spannerDatabase: instances/default/databases/jjserver
    spannerGraphName: JjServerMetadataGraph
  blobStore:
    backend: gcs
    bucket: my-gcp-project-jj-server-blobs
    gcsPrefix: e2e
  bazelEnabled: false
"#;
    let srv: JjServer = serde_yaml::from_str(spanner_srv_yaml).expect("parse spanner-graph srv");
    assert_eq!(srv.spec.database.driver, DatabaseDriver::SpannerGraph);
    assert_eq!(srv.spec.blob_store.backend, Some(ObjectStoreBackend::Gcs));
    assert_eq!(srv.spec.bazel_enabled, Some(false));
    assert!(srv.spec.bazel_cas.is_none());
    assert!(srv.spec.database.dsn_secret_ref.is_none());

    let spanner_meta_yaml = r#"
apiVersion: jjserver.io/v1alpha1
kind: JjMeta
metadata:
  name: default
  namespace: jj-server-system
spec:
  image: REGISTRY/jj-server/jj-meta@sha256:DIGEST
  database:
    driver: spanner-graph
    spannerEndpoint: http://spanner.spanner-ns.svc.cluster.local:15000
    spannerDatabase: instances/default/databases/jjserver
    spannerGraphName: MetaProvenanceGraph
  payloadStore:
    backend: local
    localPath: /var/lib/jj-server/payloads
  retentionDays: 60
"#;
    let meta: JjMeta = serde_yaml::from_str(spanner_meta_yaml).expect("parse spanner-graph meta");
    assert_eq!(meta.spec.database.driver, DatabaseDriver::SpannerGraph);
    assert_eq!(
        meta.spec.payload_store.backend,
        Some(ObjectStoreBackend::Local)
    );
}

#[test]
fn invalid_enum_values_are_rejected() {
    assert!(serde_json::from_str::<ObjectFormat>("\"md5\"").is_err());
    assert!(serde_json::from_str::<DatabaseDriver>("\"mysql\"").is_err());
    assert!(serde_json::from_str::<ObjectStoreBackend>("\"azure\"").is_err());
    assert!(serde_json::from_str::<JjVfsMode>("\"SnapshotSeed\"").is_err());
    assert!(serde_json::from_str::<JjVfsMode>("\"HostFuse\"").is_err());
}

#[test]
fn generated_crds_match_helm_crd_manifests() {
    let crd_dir = crd_dir_path();
    assert!(
        !crd_dir.join("kustomization.yaml").exists(),
        "unexpected kustomization.yaml in crds/"
    );

    let generated = [
        ("jjserver.io_jjservers.yaml", JjServer::crd()),
        ("jjserver.io_jjmetas.yaml", JjMeta::crd()),
        ("jjserver.io_jjrepositories.yaml", JjRepository::crd()),
        ("jjserver.io_jjvfses.yaml", JjVfs::crd()),
    ];

    for (file_name, gen_crd) in generated {
        let raw = fs::read_to_string(crd_dir.join(file_name)).expect("read Helm CRD");
        let legacy_pfx = "ax";
        for forbidden in [
            "ate-system",
            &format!("{legacy_pfx}-system"),
            "Agent Substrate",
            "Substrate actor",
        ] {
            assert!(
                !raw.contains(forbidden),
                "CRD {file_name} must remain orchestrator-neutral (found {forbidden:?})"
            );
        }

        let helm_crd: CustomResourceDefinition =
            serde_yaml::from_str(&raw).expect("parse Helm CRD");

        assert_eq!(gen_crd.metadata.name, helm_crd.metadata.name);
        assert_eq!(gen_crd.spec.group, GROUP);
        assert_eq!(gen_crd.spec.group, helm_crd.spec.group);
        assert_eq!(gen_crd.spec.scope, helm_crd.spec.scope);
        assert_eq!(gen_crd.spec.names.kind, helm_crd.spec.names.kind);
        assert_eq!(gen_crd.spec.names.plural, helm_crd.spec.names.plural);
        assert_eq!(gen_crd.spec.names.singular, helm_crd.spec.names.singular);
        assert_eq!(
            gen_crd.spec.names.short_names,
            helm_crd.spec.names.short_names
        );

        let gen_v = &gen_crd.spec.versions[0];
        let helm_v = &helm_crd.spec.versions[0];
        assert_eq!(gen_v.name, VERSION);
        assert_eq!(gen_v.name, helm_v.name);
        assert!(gen_v
            .subresources
            .as_ref()
            .and_then(|s| s.status.as_ref())
            .is_some());
        assert_eq!(
            gen_v.additional_printer_columns.as_ref().map(Vec::len),
            helm_v.additional_printer_columns.as_ref().map(Vec::len)
        );

        // Verify every spec and status property key in the generated Rust OpenAPI schema
        // exists in the committed Helm CRD schema, and vice versa.
        let gen_props = gen_v
            .schema
            .as_ref()
            .and_then(|s| s.open_api_v3_schema.as_ref())
            .and_then(|s| s.properties.as_ref())
            .expect("generated openAPIV3Schema.properties");
        let helm_props = helm_v
            .schema
            .as_ref()
            .and_then(|s| s.open_api_v3_schema.as_ref())
            .and_then(|s| s.properties.as_ref())
            .expect("helm openAPIV3Schema.properties");

        for section in ["spec", "status"] {
            let gen_sec = gen_props[section]
                .properties
                .as_ref()
                .expect("generated section props");
            let helm_sec = helm_props[section]
                .properties
                .as_ref()
                .expect("helm section props");
            let gen_keys: Vec<&String> = gen_sec.keys().collect();
            let helm_keys: Vec<&String> = helm_sec.keys().collect();
            assert_eq!(
                gen_keys, helm_keys,
                "{file_name} .{section} property keys mismatch"
            );
        }
    }
}

#[test]
fn quantity_byte_parsing() {
    assert_eq!(parse_quantity_bytes(&Quantity("0".into())).unwrap(), 0);
    assert_eq!(
        parse_quantity_bytes(&Quantity("1024".into())).unwrap(),
        1024
    );
    assert_eq!(parse_quantity_bytes(&Quantity("1Ki".into())).unwrap(), 1024);
    assert_eq!(
        parse_quantity_bytes(&Quantity("64Mi".into())).unwrap(),
        64 * 1024 * 1024
    );
    assert_eq!(
        parse_quantity_bytes(&Quantity("256Mi".into())).unwrap(),
        256 * 1024 * 1024
    );
    assert_eq!(
        parse_quantity_bytes(&Quantity("2Gi".into())).unwrap(),
        2 * 1024 * 1024 * 1024
    );
    assert_eq!(parse_quantity_bytes(&Quantity("1k".into())).unwrap(), 1_000);
    assert_eq!(
        parse_quantity_bytes(&Quantity("5M".into())).unwrap(),
        5_000_000
    );
    assert_eq!(
        parse_quantity_bytes(&Quantity("1e6".into())).unwrap(),
        1_000_000
    );
    assert!(parse_quantity_bytes(&Quantity("not-a-qty".into())).is_err());
    assert!(parse_quantity_bytes(&Quantity("Gi".into())).is_err());
}

#[test]
fn quantity_fields_deserialize_int_float_string_and_null() {
    // Matches Kubernetes x-kubernetes-int-or-string JSON emitted by Helm --set server.objectCacheMaxBytes=134217728.
    let int_json = r#"{
        "apiVersion": "jjserver.io/v1alpha1",
        "kind": "JjServer",
        "metadata": { "name": "default", "namespace": "jj-server-system" },
        "spec": {
            "image": "localhost/jj-server/jj-server:dev",
            "objectFormat": "sha1",
            "database": { "driver": "sqlite" },
            "blobStore": { "backend": "local" },
            "objectCache": { "maxBytes": 134217728 },
            "workspaces": { "maxPendingBytes": 0 },
            "bazelCas": { "queueBytes": 1073741824 }
        }
    }"#;
    let srv: JjServer =
        serde_json::from_str(int_json).expect("decode JjServer with int quantities");
    let max_bytes = srv
        .spec
        .object_cache
        .as_ref()
        .and_then(|c| c.max_bytes.as_ref())
        .expect("objectCache.maxBytes");
    assert_eq!(max_bytes.0, "134217728");
    assert_eq!(parse_quantity_bytes(max_bytes).unwrap(), 134_217_728);

    let max_pending = srv
        .spec
        .workspaces
        .as_ref()
        .and_then(|w| w.max_pending_bytes.as_ref())
        .expect("workspaces.maxPendingBytes");
    assert_eq!(max_pending.0, "0");
    assert_eq!(parse_quantity_bytes(max_pending).unwrap(), 0);

    let queue_bytes = srv
        .spec
        .bazel_cas
        .as_ref()
        .and_then(|c| c.queue_bytes.as_ref())
        .expect("bazelCas.queueBytes");
    assert_eq!(queue_bytes.0, "1073741824");
    assert_eq!(parse_quantity_bytes(queue_bytes).unwrap(), 1_073_741_824);

    // Float, string, and explicit null forms also deserialize cleanly across JSON and YAML.
    let mixed_json = r#"{
        "apiVersion": "jjserver.io/v1alpha1",
        "kind": "JjServer",
        "metadata": { "name": "default", "namespace": "jj-server-system" },
        "spec": {
            "image": "localhost/jj-server/jj-server:dev",
            "objectFormat": "sha1",
            "database": { "driver": "sqlite" },
            "blobStore": { "backend": "local" },
            "objectCache": { "maxBytes": "2Gi" },
            "workspaces": { "maxPendingBytes": 1.5 },
            "bazelCas": { "queueBytes": null }
        }
    }"#;
    let mixed: JjServer = serde_json::from_str(mixed_json)
        .expect("decode JjServer with string/float/null quantities");
    assert_eq!(
        parse_quantity_bytes(
            mixed
                .spec
                .object_cache
                .as_ref()
                .and_then(|c| c.max_bytes.as_ref())
                .unwrap()
        )
        .unwrap(),
        2 * 1024 * 1024 * 1024
    );
    assert_eq!(
        parse_quantity_bytes(
            mixed
                .spec
                .workspaces
                .as_ref()
                .and_then(|w| w.max_pending_bytes.as_ref())
                .unwrap()
        )
        .unwrap(),
        2
    );
    assert!(mixed
        .spec
        .bazel_cas
        .as_ref()
        .and_then(|c| c.queue_bytes.as_ref())
        .is_none());

    let int_yaml = r#"
apiVersion: jjserver.io/v1alpha1
kind: JjServer
metadata:
  name: default
  namespace: jj-server-system
spec:
  image: localhost/jj-server/jj-server:dev
  objectFormat: sha1
  database:
    driver: sqlite
  blobStore:
    backend: local
  objectCache:
    maxBytes: 134217728
  workspaces:
    maxPendingBytes: 67108864
  bazelCas:
    queueBytes: 268435456
"#;
    let yaml_srv: JjServer =
        serde_yaml::from_str(int_yaml).expect("decode YAML JjServer with int quantities");
    assert_eq!(
        parse_quantity_bytes(
            yaml_srv
                .spec
                .object_cache
                .as_ref()
                .and_then(|c| c.max_bytes.as_ref())
                .unwrap()
        )
        .unwrap(),
        134_217_728
    );
}
