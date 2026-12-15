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
use std::env;
use std::path::{Path, PathBuf};
use std::process::Command;

use jj_server_operator_api::{JjMeta, JjRepository, JjServer, JjVfs, JjVfsMode};
use jj_server_operator_manifests::{
    build_jj_meta, build_jj_repository, build_jj_server, build_jj_vfs_config_map, VfsMountConfig,
    CANONICAL_BASE_COMMIT_ID,
};
use k8s_openapi::api::apps::v1::Deployment;
use k8s_openapi::api::batch::v1::{CronJob, Job};
use k8s_openapi::api::core::v1::{ConfigMap, EnvVar, Service, ServiceAccount};
use k8s_openapi::api::networking::v1::NetworkPolicy;
use k8s_openapi::api::policy::v1::PodDisruptionBudget;
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use serde::de::DeserializeOwned;
use serde::Deserialize;

fn chart_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("..")
        .join("deploy")
        .join("charts")
        .join("jj-server")
}

fn find_helm_binary() -> PathBuf {
    if let Ok(env_bin) = env::var("HELM_BIN") {
        let trimmed = env_bin.trim();
        if !trimmed.is_empty() {
            let p = PathBuf::from(trimmed);
            if p.is_file() {
                return p;
            }
            if let Some(found) = lookup_in_path(trimmed) {
                return found;
            }
            panic!("HELM_BIN={trimmed:?} not found or not executable");
        }
    }
    if let Some(found) = lookup_in_path("helm") {
        return found;
    }
    if let Ok(home) = env::var("HOME") {
        let candidate = PathBuf::from(home).join(".local/bin/helm");
        if candidate.is_file() {
            return candidate;
        }
    }
    panic!("helm binary not found via HELM_BIN, PATH, or ~/.local/bin/helm");
}

fn lookup_in_path(bin: &str) -> Option<PathBuf> {
    let path_var = env::var_os("PATH")?;
    for dir in env::split_paths(&path_var) {
        let candidate = dir.join(bin);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

fn resource_id(doc: &serde_yaml::Value) -> String {
    let api_ver = doc.get("apiVersion").and_then(|v| v.as_str()).unwrap_or("");
    let kind = doc.get("kind").and_then(|v| v.as_str()).unwrap_or("");
    let meta = doc.get("metadata");
    let ns = meta
        .and_then(|m| m.get("namespace"))
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let name = meta
        .and_then(|m| m.get("name"))
        .and_then(|v| v.as_str())
        .unwrap_or("");
    format!("{api_ver}/{kind}/{ns}/{name}")
}

fn render_helm_chart(
    helm: &Path,
    chart: &Path,
    extra_args: &[&str],
) -> (String, BTreeMap<String, serde_yaml::Value>) {
    let mut cmd = Command::new(helm);
    cmd.arg("template")
        .arg("jj-server")
        .arg(chart)
        .arg("--include-crds");
    for arg in extra_args {
        cmd.arg(arg);
    }
    let output = cmd.output().expect("execute helm template");
    assert!(
        output.status.success(),
        "helm template failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let raw = String::from_utf8(output.stdout).expect("helm UTF-8 output");
    let mut docs = BTreeMap::new();
    for doc in serde_yaml::Deserializer::from_str(&raw) {
        let val = serde_yaml::Value::deserialize(doc).expect("parse helm YAML doc");
        if val.is_null() {
            continue;
        }
        if let Some(m) = val.as_mapping() {
            if m.is_empty() {
                continue;
            }
        }
        let id = resource_id(&val);
        assert!(
            docs.insert(id.clone(), val).is_none(),
            "duplicate resource rendered by Helm: {id}"
        );
    }
    (raw, docs)
}

fn decode_doc<T: DeserializeOwned>(docs: &BTreeMap<String, serde_yaml::Value>, id: &str) -> T {
    let val = docs
        .get(id)
        .unwrap_or_else(|| panic!("expected resource {id} missing from Helm render"));
    serde_yaml::from_value(val.clone()).unwrap_or_else(|e| panic!("failed to decode {id}: {e}"))
}

fn env_slice_to_map(envs: &[EnvVar]) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for e in envs {
        if e.value_from.is_none() {
            if let Some(v) = &e.value {
                out.insert(e.name.clone(), v.clone());
            }
        }
    }
    out
}

fn assert_zero_legacy_runner_refs(label: &str, raw: &str) {
    let lower = raw.to_ascii_lowercase();
    let pfx = "ax";
    for forbidden in [
        format!("{pfx}-system"),
        format!("{pfx}-server"),
        format!("{pfx}-postgres"),
        format!("{pfx}-runner-volume"),
        format!("{pfx}-server-runner"),
        format!("{pfx}-task-runner"),
        format!("{pfx}endpoint"),
        format!("{pfx}_endpoint"),
        format!("{pfx}runnervolumeimage"),
        format!("/opt/{pfx}"),
    ] {
        assert!(
            !lower.contains(&forbidden),
            "{label} Helm render must not contain legacy runner reference {forbidden:?}"
        );
    }
}

fn assert_zero_console_refs(label: &str, raw: &str) {
    let lower = raw.to_ascii_lowercase();
    for forbidden in [
        "jj-server-console",
        "console-backend",
        "console-ui",
        "ate-subagent-broker",
        "console-sandbox-manager",
        "jj-server-agent-jj",
        "jj-server-agent-agy",
    ] {
        assert!(
            !lower.contains(forbidden),
            "{label} Helm render must not contain removed console/legacy reference {forbidden:?}"
        );
    }
}

#[test]
fn golden_helm_parity() {
    let chart = chart_dir();
    let helm = find_helm_binary();

    const TEST_IMAGE_REGISTRY: &str =
        "global.imageRegistry=us-central1-docker.pkg.dev/my-gcp-project/jj-server";
    const TEST_GEMINI_CRED_URI: &str =
        "agentRuntime.geminiApiKeyCredentialUri=secret://jj-server/gemini-api-key";

    let (raw_default, helm_docs) =
        render_helm_chart(&helm, &chart, &["--set", TEST_IMAGE_REGISTRY]);
    assert_zero_legacy_runner_refs("default(substrate)", &raw_default);
    assert_zero_console_refs("default(substrate)", &raw_default);

    assert!(
        !raw_default.contains("vfs-seed-image")
            && !raw_default.contains("/opt/jj-server/seed")
            && !raw_default.contains("workspace-seed-build"),
        "helm template must not emit baked-seed JjVfs Jobs or /opt/jj-server/seed"
    );

    // Verify ClusterRoleBindings are namespace-scoped.
    for crb_name in [
        "jj-server-system-jj-server-auth-delegator",
        "jj-server-system-jj-meta-auth-delegator",
        "jj-server-system-bazel-build-auth-delegator",
    ] {
        let id = format!("rbac.authorization.k8s.io/v1/ClusterRoleBinding//{crb_name}");
        assert!(
            helm_docs.contains_key(&id),
            "ClusterRoleBinding {crb_name} missing from default Helm render"
        );
    }
    assert!(
        !helm_docs.contains_key(
            "rbac.authorization.k8s.io/v1/ClusterRoleBinding//jj-meta-auth-delegator"
        ),
        "default Helm render must not emit bare ClusterRoleBinding/jj-meta-auth-delegator"
    );

    // Verify all 4 CRDs are shipped inside deploy/charts/jj-server/crds/.
    for crd_name in [
        "jjservers.jjserver.io",
        "jjmetas.jjserver.io",
        "jjrepositories.jjserver.io",
        "jjvfses.jjserver.io",
    ] {
        let id = format!("apiextensions.k8s.io/v1/CustomResourceDefinition//{crd_name}");
        assert!(
            helm_docs.contains_key(&id),
            "CRD {crd_name} missing from helm template --include-crds output"
        );
    }

    // Decode all 4 Helm-rendered CRs and verify manifest builder parity.
    let srv_cr: JjServer = decode_doc(
        &helm_docs,
        "jjserver.io/v1alpha1/JjServer/jj-server-system/default",
    );
    let meta_cr: JjMeta = decode_doc(
        &helm_docs,
        "jjserver.io/v1alpha1/JjMeta/jj-server-system/default",
    );
    let repo_cr: JjRepository = decode_doc(
        &helm_docs,
        "jjserver.io/v1alpha1/JjRepository/jj-server-system/demo-workload",
    );
    let vfs_cr: JjVfs = decode_doc(
        &helm_docs,
        "jjserver.io/v1alpha1/JjVfs/jj-server-system/workspace-mount",
    );
    let op_dep: Deployment = decode_doc(
        &helm_docs,
        "apps/v1/Deployment/jj-server-system/jj-server-operator",
    );
    let operator_image = op_dep.spec.unwrap().template.spec.unwrap().containers[0]
        .image
        .clone()
        .expect("operator image");

    let srv_objs = build_jj_server(&srv_cr).expect("build_jj_server from Helm CR");
    let meta_objs = build_jj_meta(&meta_cr).expect("build_jj_meta from Helm CR");
    let repo_objs = build_jj_repository(&repo_cr, &operator_image);
    let vfs_cm = build_jj_vfs_config_map(
        &vfs_cr,
        &repo_cr.spec.project_id,
        &repo_cr.spec.server_ref.name,
        CANONICAL_BASE_COMMIT_ID,
    );

    // Compare jj-server-config keys.
    let helm_srv_cm: ConfigMap =
        decode_doc(&helm_docs, "v1/ConfigMap/jj-server-system/jj-server-config");
    let rec_srv_data = srv_objs.config_map.data.as_ref().unwrap();
    let helm_srv_data = helm_srv_cm.data.as_ref().unwrap();
    for key in [
        "ORCHESTRATOR_MODE",
        "JJ_SERVER_STORE",
        "JJ_SERVER_AUTH_MODE",
        "JJ_SERVER_INDEX_DIR",
        "OBJECT_FORMAT",
        "DB_DRIVER",
        "DB_TABLE_PREFIX",
        "DB_MAX_CONNS",
        "BLOB_STORE_ENDPOINT",
        "BLOB_STORE_BUCKET",
        "BLOB_INLINE_THRESHOLD_BYTES",
        "OBJECT_CACHE_MAX_BYTES",
        "WORKSPACES_MAX_PENDING_BYTES",
        "WORKSPACES_FLUSH_TIMEOUT_SECONDS",
        "WORKSPACES_IDLE_TTL_SECONDS",
        "BAZEL_CAS_ENDPOINT",
        "BAZEL_CAS_INSTANCE_NAME",
        "BAZEL_CAS_TOKEN_AUDIENCE",
        "BAZEL_CAS_TOKEN_PATH",
        "BAZEL_CAS_UPLOADERS",
        "BAZEL_CAS_QUEUE_BYTES",
        "ACTOR_JWT_ISSUER",
        "ACTOR_JWT_AUDIENCE",
        "ACTOR_JWT_CA_CERT_PATH",
        "META_SERVICE_NAME",
    ] {
        assert_eq!(
            rec_srv_data.get(key),
            helm_srv_data.get(key),
            "jj-server-config[{key:?}] mismatch"
        );
    }

    // Compare jj-server Deployment and upgrade-safe selectors.
    let helm_srv_dep: Deployment =
        decode_doc(&helm_docs, "apps/v1/Deployment/jj-server-system/jj-server");
    assert_eq!(
        srv_objs.deployment.spec.as_ref().unwrap().replicas,
        helm_srv_dep.spec.as_ref().unwrap().replicas
    );
    assert_eq!(
        srv_objs
            .deployment
            .spec
            .as_ref()
            .unwrap()
            .template
            .spec
            .as_ref()
            .unwrap()
            .containers[0]
            .image,
        helm_srv_dep
            .spec
            .as_ref()
            .unwrap()
            .template
            .spec
            .as_ref()
            .unwrap()
            .containers[0]
            .image
    );
    assert_eq!(
        srv_objs
            .deployment
            .spec
            .as_ref()
            .unwrap()
            .template
            .spec
            .as_ref()
            .unwrap()
            .node_selector,
        helm_srv_dep
            .spec
            .as_ref()
            .unwrap()
            .template
            .spec
            .as_ref()
            .unwrap()
            .node_selector
    );
    assert_eq!(
        helm_srv_dep
            .metadata
            .labels
            .as_ref()
            .and_then(|l| l.get("jjserver.io/jjserver"))
            .map(String::as_str),
        Some("default")
    );
    let want_srv_sel: BTreeMap<String, String> = [("app".to_string(), "jj-server".to_string())]
        .into_iter()
        .collect();
    assert_eq!(
        helm_srv_dep
            .spec
            .as_ref()
            .unwrap()
            .selector
            .match_labels
            .as_ref(),
        Some(&want_srv_sel)
    );
    let helm_srv_pod_labels = helm_srv_dep
        .spec
        .as_ref()
        .unwrap()
        .template
        .metadata
        .as_ref()
        .unwrap()
        .labels
        .as_ref()
        .unwrap();
    for (k, v) in srv_objs
        .deployment
        .spec
        .as_ref()
        .unwrap()
        .selector
        .match_labels
        .as_ref()
        .unwrap()
    {
        assert_eq!(helm_srv_pod_labels.get(k), Some(v));
    }
    for svc_id in [
        "v1/Service/jj-server-system/jj-server",
        "v1/Service/jj-server-system/jj-server-admin",
        "v1/Service/jj-server-system/jj-server-admin-headless",
    ] {
        let helm_svc: Service = decode_doc(&helm_docs, svc_id);
        assert_eq!(
            helm_svc.spec.as_ref().unwrap().selector.as_ref(),
            Some(&want_srv_sel)
        );
    }
    let helm_srv_pdb: PodDisruptionBudget = decode_doc(
        &helm_docs,
        "policy/v1/PodDisruptionBudget/jj-server-system/jj-server",
    );
    assert_eq!(
        helm_srv_pdb
            .spec
            .as_ref()
            .unwrap()
            .selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref(),
        Some(&want_srv_sel)
    );

    // Compare jj-meta Deployment.
    let helm_meta_dep: Deployment =
        decode_doc(&helm_docs, "apps/v1/Deployment/jj-server-system/jj-meta");
    assert_eq!(
        meta_objs.deployment.spec.as_ref().unwrap().replicas,
        helm_meta_dep.spec.as_ref().unwrap().replicas
    );
    let rec_meta_c = &meta_objs
        .deployment
        .spec
        .as_ref()
        .unwrap()
        .template
        .spec
        .as_ref()
        .unwrap()
        .containers[0];
    let helm_meta_c = &helm_meta_dep
        .spec
        .as_ref()
        .unwrap()
        .template
        .spec
        .as_ref()
        .unwrap()
        .containers[0];
    assert_eq!(rec_meta_c.image, helm_meta_c.image);
    assert_eq!(rec_meta_c.args, helm_meta_c.args);
    let rec_meta_env = env_slice_to_map(rec_meta_c.env.as_deref().unwrap_or(&[]));
    let helm_meta_env = env_slice_to_map(helm_meta_c.env.as_deref().unwrap_or(&[]));
    for key in [
        "ORCHESTRATOR_MODE",
        "MINIO_ENDPOINT",
        "MINIO_BUCKET",
        "ACTOR_JWT_ISSUER",
        "ACTOR_JWT_AUDIENCE",
        "ACTOR_JWT_CA_FILE",
    ] {
        assert_eq!(
            rec_meta_env.get(key),
            helm_meta_env.get(key),
            "jj-meta env[{key:?}] mismatch"
        );
    }

    // Compare demo-workload-seed Job and demo-workload-gc CronJob.
    let helm_seed_job: Job = decode_doc(
        &helm_docs,
        "batch/v1/Job/jj-server-system/demo-workload-seed",
    );
    let rec_seed_job = repo_objs.seed_job.as_ref().expect("reconciled seed job");
    assert_eq!(
        rec_seed_job
            .spec
            .as_ref()
            .unwrap()
            .template
            .spec
            .as_ref()
            .unwrap()
            .containers[0]
            .args,
        helm_seed_job
            .spec
            .as_ref()
            .unwrap()
            .template
            .spec
            .as_ref()
            .unwrap()
            .containers[0]
            .args
    );
    assert_eq!(
        rec_seed_job
            .spec
            .as_ref()
            .unwrap()
            .template
            .spec
            .as_ref()
            .unwrap()
            .containers[0]
            .image,
        helm_seed_job
            .spec
            .as_ref()
            .unwrap()
            .template
            .spec
            .as_ref()
            .unwrap()
            .containers[0]
            .image
    );

    let helm_gc_cron: CronJob = decode_doc(
        &helm_docs,
        "batch/v1/CronJob/jj-server-system/demo-workload-gc",
    );
    assert_eq!(
        repo_objs.gc_cron_job.spec.as_ref().unwrap().schedule,
        helm_gc_cron.spec.as_ref().unwrap().schedule
    );
    assert_eq!(
        repo_objs
            .gc_cron_job
            .spec
            .as_ref()
            .unwrap()
            .job_template
            .spec
            .as_ref()
            .unwrap()
            .template
            .spec
            .as_ref()
            .unwrap()
            .containers[0]
            .args,
        helm_gc_cron
            .spec
            .as_ref()
            .unwrap()
            .job_template
            .spec
            .as_ref()
            .unwrap()
            .template
            .spec
            .as_ref()
            .unwrap()
            .containers[0]
            .args
    );

    // Compare workspace-mount-config ConfigMap.
    let helm_vfs_cm: ConfigMap = decode_doc(
        &helm_docs,
        "v1/ConfigMap/jj-server-system/workspace-mount-config",
    );
    let rec_vfs_data = vfs_cm.data.as_ref().unwrap();
    let helm_vfs_data = helm_vfs_cm.data.as_ref().unwrap();
    for key in [
        "JJ_SERVER_MOUNT_MODE",
        "JJ_SERVER_PROJECT",
        "JJ_SERVER_URL",
        "JJ_SERVER_BASE",
        "JJ_SERVER_CACHE_SIZE_BYTES",
        "JJ_SERVER_CACHE_SOCKET",
        "JJ_SERVER_IGNORE_PATTERNS",
    ] {
        assert_eq!(
            rec_vfs_data.get(key),
            helm_vfs_data.get(key),
            "workspace-mount-config[{key:?}] mismatch"
        );
    }
    let rec_mount_cfg: VfsMountConfig =
        serde_json::from_str(&rec_vfs_data["mount-config.json"]).unwrap();
    let helm_mount_cfg: VfsMountConfig =
        serde_json::from_str(&helm_vfs_data["mount-config.json"]).unwrap();
    assert_eq!(rec_mount_cfg, helm_mount_cfg);
    assert_eq!(
        helm_vfs_data
            .get("JJ_SERVER_CLIENT_MODE")
            .map(String::as_str),
        Some("jj")
    );
    assert_eq!(
        helm_vfs_data
            .get("JJ_SERVER_MOUNT_MODE")
            .map(String::as_str),
        Some("direct")
    );

    // Default omits demo-subagent-broker; opt-in enables it with atenet-router mTLS and zero console.
    for absent_id in [
        "apps/v1/Deployment/jj-server-system/demo-subagent-broker",
        "v1/Service/jj-server-system/demo-subagent-broker",
        "v1/ServiceAccount/jj-server-system/demo-subagent-broker",
        "networking.k8s.io/v1/NetworkPolicy/jj-server-system/demo-subagent-broker-policy",
    ] {
        assert!(
            !helm_docs.contains_key(absent_id),
            "default Helm render must omit {absent_id}"
        );
    }
    let (raw_broker, broker_docs) = render_helm_chart(
        &helm,
        &chart,
        &[
            "--set",
            TEST_IMAGE_REGISTRY,
            "--set",
            "demoHarness.subagentBroker.enabled=true",
            "--set",
            TEST_GEMINI_CRED_URI,
        ],
    );
    assert_zero_legacy_runner_refs("demo-subagent-broker", &raw_broker);
    assert_zero_console_refs("demo-subagent-broker", &raw_broker);
    assert!(broker_docs.contains_key("v1/ServiceAccount/jj-server-system/demo-subagent-broker"));
    assert!(broker_docs.contains_key(
        "rbac.authorization.k8s.io/v1/ClusterRoleBinding//jj-server-system-demo-subagent-broker-auth-delegator"
    ));
    assert!(broker_docs.contains_key("v1/Service/jj-server-system/demo-subagent-broker"));

    let broker_dep: Deployment = decode_doc(
        &broker_docs,
        "apps/v1/Deployment/jj-server-system/demo-subagent-broker",
    );
    let broker_c = &broker_dep
        .spec
        .as_ref()
        .unwrap()
        .template
        .spec
        .as_ref()
        .unwrap()
        .containers[0];
    let broker_env = env_slice_to_map(broker_c.env.as_deref().unwrap_or(&[]));
    for (k, want) in [
        ("ORCHESTRATOR_MODE", "substrate"),
        ("SUBSTRATE_ENDPOINT", "api.ate-system.svc.cluster.local:443"),
        (
            "SUBSTRATE_AGENT_ROUTER_URL",
            "https://atenet-router.ate-system.svc",
        ),
        (
            "SUBSTRATE_ROUTER_CERT",
            "/run/podcert/credential-bundle.pem",
        ),
        ("SUBSTRATE_ROUTER_CA", "/run/servicedns-ca/trust-bundle.pem"),
        ("SUBSTRATE_DEMO_AGENTD_PORT", "8090"),
        ("SUBSTRATE_AGENT_TEMPLATE", "demo-agent-agy"),
        (
            "BROKER_SERVICE_HOST",
            "demo-subagent-broker.jj-server-system.svc.cluster.local",
        ),
        (
            "ALLOWED_SERVICE_ACCOUNTS",
            "jj-server-system/seed,jj-server-system/demo-subagent-broker",
        ),
        ("DEFAULT_MODEL", "gemini-4-hydrogen"),
    ] {
        assert_eq!(
            broker_env.get(k).map(String::as_str),
            Some(want),
            "demo-subagent-broker env[{k:?}] mismatch"
        );
    }
    let has_podcert_mount = broker_c
        .volume_mounts
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .any(|vm| {
            vm.name == "podcert" && vm.mount_path == "/run/podcert" && vm.read_only == Some(true)
        });
    assert!(
        has_podcert_mount,
        "demo-subagent-broker missing /run/podcert mount"
    );

    // Inspect raw YAML for alpha podCertificate projected volume source.
    let broker_raw = &broker_docs["apps/v1/Deployment/jj-server-system/demo-subagent-broker"];
    let broker_volumes = broker_raw["spec"]["template"]["spec"]["volumes"]
        .as_sequence()
        .expect("broker volumes");
    let has_podcert_vol = broker_volumes.iter().any(|v| {
        v.get("name").and_then(|n| n.as_str()) == Some("podcert")
            && v["projected"]["sources"].as_sequence().is_some_and(|srcs| {
                srcs.iter().any(|s| {
                    let pc = &s["podCertificate"];
                    pc.get("signerName").and_then(|x| x.as_str())
                        == Some("podidentity.podcert.ate.dev/identity")
                        && pc.get("keyType").and_then(|x| x.as_str()) == Some("ECDSAP256")
                        && pc.get("credentialBundlePath").and_then(|x| x.as_str())
                            == Some("credential-bundle.pem")
                })
            })
    });
    assert!(
        has_podcert_vol,
        "demo-subagent-broker missing projected podCertificate volume"
    );

    let broker_np: NetworkPolicy = decode_doc(
        &broker_docs,
        "networking.k8s.io/v1/NetworkPolicy/jj-server-system/demo-subagent-broker-policy",
    );
    let mut ate_ports = std::collections::BTreeSet::new();
    for rule in broker_np.spec.unwrap().egress.unwrap_or_default() {
        let targets_ate = rule.to.unwrap_or_default().iter().any(|p| {
            p.namespace_selector
                .as_ref()
                .and_then(|ns| ns.match_labels.as_ref())
                .and_then(|m| m.get("kubernetes.io/metadata.name"))
                .map(String::as_str)
                == Some("ate-system")
        });
        if targets_ate {
            for port in rule.ports.unwrap_or_default() {
                if let Some(IntOrString::Int(p)) = port.port {
                    ate_ports.insert(p);
                }
            }
        }
    }
    for required_port in [443, 8443, 8444] {
        assert!(
            ate_ports.contains(&required_port),
            "demo-subagent-broker-policy missing ate-system port {required_port}"
        );
    }

    // Pure Kubernetes + default jj flavor has zero Substrate refs and uses demo-agent-jj.
    let (raw_k8s_jj, k8s_docs) = render_helm_chart(
        &helm,
        &chart,
        &[
            "--set",
            TEST_IMAGE_REGISTRY,
            "--set",
            "orchestrator.mode=k8s",
        ],
    );
    assert_zero_legacy_runner_refs("k8s+jj", &raw_k8s_jj);
    assert_zero_console_refs("k8s+jj", &raw_k8s_jj);
    for forbidden in [
        "ate-system",
        "EgressPolicy",
        "servicedns-ca",
        "/var/run/secrets/ateapi",
        "podidentity",
        "/run/podcert",
        "ate.dev/api-access",
    ] {
        assert!(
            !raw_k8s_jj.contains(forbidden),
            "k8s+jj Helm render must not contain Substrate reference {forbidden:?}"
        );
    }
    let k8s_srv_cr: JjServer = decode_doc(
        &k8s_docs,
        "jjserver.io/v1alpha1/JjServer/jj-server-system/default",
    );
    assert!(k8s_srv_cr
        .spec
        .auth
        .as_ref()
        .and_then(|a| a.actor_jwt.as_ref())
        .and_then(|j| j.issuer.as_deref())
        .unwrap_or("")
        .is_empty());
    let k8s_vfs_cr: JjVfs = decode_doc(
        &k8s_docs,
        "jjserver.io/v1alpha1/JjVfs/jj-server-system/workspace-mount",
    );
    assert_eq!(k8s_vfs_cr.spec.mode, JjVfsMode::Direct);
    let k8s_vfs_cm: ConfigMap = decode_doc(
        &k8s_docs,
        "v1/ConfigMap/jj-server-system/workspace-mount-config",
    );
    let k8s_vfs_data = k8s_vfs_cm.data.as_ref().unwrap();
    assert_eq!(
        k8s_vfs_data
            .get("JJ_SERVER_CLIENT_MODE")
            .map(String::as_str),
        Some("jj")
    );
    assert_eq!(
        k8s_vfs_data.get("JJ_SERVER_MOUNT_MODE").map(String::as_str),
        Some("direct")
    );
    assert!(k8s_vfs_data["JJ_SERVER_AGENT_IMAGE"].contains("/demo-agent-jj:"));

    // Explicit client.flavor=jj-lite selects fuse mode and demo-agent-jj-lite.
    let (raw_k8s_lite, k8s_lite_docs) = render_helm_chart(
        &helm,
        &chart,
        &[
            "--set",
            TEST_IMAGE_REGISTRY,
            "--set",
            "orchestrator.mode=k8s",
            "--set",
            "client.flavor=jj-lite",
        ],
    );
    assert_zero_console_refs("k8s+jj-lite", &raw_k8s_lite);
    let k8s_lite_vfs_cr: JjVfs = decode_doc(
        &k8s_lite_docs,
        "jjserver.io/v1alpha1/JjVfs/jj-server-system/workspace-mount",
    );
    assert_eq!(k8s_lite_vfs_cr.spec.mode, JjVfsMode::Fuse);
    let k8s_lite_vfs_cm: ConfigMap = decode_doc(
        &k8s_lite_docs,
        "v1/ConfigMap/jj-server-system/workspace-mount-config",
    );
    let k8s_lite_data = k8s_lite_vfs_cm.data.as_ref().unwrap();
    assert_eq!(
        k8s_lite_data
            .get("JJ_SERVER_CLIENT_MODE")
            .map(String::as_str),
        Some("jj-lite")
    );
    assert_eq!(
        k8s_lite_data
            .get("JJ_SERVER_MOUNT_MODE")
            .map(String::as_str),
        Some("fuse")
    );
    assert!(k8s_lite_data["JJ_SERVER_AGENT_IMAGE"].contains("/demo-agent-jj-lite:"));
}

#[test]
fn golden_helm_toggles() {
    let chart = chart_dir();
    let helm = find_helm_binary();
    const TEST_IMAGE_REGISTRY: &str =
        "global.imageRegistry=us-central1-docker.pkg.dev/my-gcp-project/jj-server";

    // 1. Default render includes embedded bazel-build subchart.
    let (raw_def, default_docs) = render_helm_chart(&helm, &chart, &["--set", TEST_IMAGE_REGISTRY]);
    assert_zero_console_refs("default-toggles", &raw_def);
    for id in [
        "apps/v1/Deployment/jj-server-build/bazel-build-frontend",
        "apps/v1/StatefulSet/jj-server-build/bazel-build-storage",
        "apps/v1/Deployment/jj-server-build/bazel-build-scheduler",
        "apps/v1/Deployment/jj-server-build/bazel-build-worker",
        "apps/v1/Deployment/jj-server-system/bazel-build",
        "postgresql.cnpg.io/v1/Cluster/jj-server-system/jjserver-pg",
    ] {
        assert!(default_docs.contains_key(id), "missing {id}");
    }

    // 2. bazel.enabled=false strips bazel-build, build namespace, and bazelCas.
    let (raw_no_bazel, no_bazel_docs) = render_helm_chart(
        &helm,
        &chart,
        &["--set", TEST_IMAGE_REGISTRY, "--set", "bazel.enabled=false"],
    );
    assert_zero_console_refs("bazel-disabled", &raw_no_bazel);
    let mut non_crd = String::new();
    for doc in no_bazel_docs.values() {
        if doc.get("kind").and_then(|k| k.as_str()) == Some("CustomResourceDefinition") {
            continue;
        }
        non_crd.push_str(&serde_yaml::to_string(doc).unwrap());
        non_crd.push_str("---\n");
    }
    let lower_non_crd = non_crd.to_ascii_lowercase();
    for forbidden in [
        "bazel-build",
        "bazel_build",
        "bazelcas",
        "bazel_cas",
        "jj-server-build",
    ] {
        assert!(
            !lower_non_crd.contains(forbidden),
            "bazel.enabled=false non-CRD YAML must not contain {forbidden:?}"
        );
    }

    // 3. storage.datastore=spanner-graph wires Spanner Omni endpoint and omits CNPG/PGAdapter.
    let (_, sg_docs) = render_helm_chart(
        &helm,
        &chart,
        &[
            "--set",
            TEST_IMAGE_REGISTRY,
            "--set",
            "storage.datastore=spanner-graph",
        ],
    );
    assert!(!sg_docs.contains_key("postgresql.cnpg.io/v1/Cluster/jj-server-system/jjserver-pg"));
    assert!(!sg_docs.contains_key("apps/v1/Deployment/jj-server-system/spanner-pgadapter"));
    let sg_srv_cm: ConfigMap =
        decode_doc(&sg_docs, "v1/ConfigMap/jj-server-system/jj-server-config");
    let sg_data = sg_srv_cm.data.as_ref().unwrap();
    assert_eq!(
        sg_data.get("STORE_BACKEND").map(String::as_str),
        Some("spanner-graph")
    );
    assert_eq!(
        sg_data.get("DB_DRIVER").map(String::as_str),
        Some("spanner-graph")
    );

    // 4. storage.blobstore=gcs omits MinIO and adds WI annotation.
    let (_, gcs_docs) = render_helm_chart(
        &helm,
        &chart,
        &[
            "--set",
            TEST_IMAGE_REGISTRY,
            "--set",
            "storage.blobstore=gcs",
            "--set",
            "storage.gcs.bucket=my-gcp-project-jj-server-blobs",
            "--set",
            "storage.gcs.prefix=jjserver/",
            "--set",
            "storage.gcs.credentialsSecretRef=gcs-sa-key",
            "--set",
            "storage.gcs.serviceAccountAnnotation=jj-server-gcs@my-gcp-project.iam.gserviceaccount.com",
        ],
    );
    assert!(
        !gcs_docs.contains_key("networking.k8s.io/v1/NetworkPolicy/jj-server-system/minio-ingress")
    );
    let gcs_sa: ServiceAccount =
        decode_doc(&gcs_docs, "v1/ServiceAccount/jj-server-system/jj-server");
    assert_eq!(
        gcs_sa
            .metadata
            .annotations
            .as_ref()
            .and_then(|a| a.get("iam.gke.io/gcp-service-account"))
            .map(String::as_str),
        Some("jj-server-gcs@my-gcp-project.iam.gserviceaccount.com")
    );

    // 5. storage.blobstore=local keeps readOnlyRootFilesystem=true and mounts writable emptyDir.
    let (_, local_docs) = render_helm_chart(
        &helm,
        &chart,
        &[
            "--set",
            TEST_IMAGE_REGISTRY,
            "--set",
            "storage.blobstore=local",
        ],
    );
    let local_dep: Deployment =
        decode_doc(&local_docs, "apps/v1/Deployment/jj-server-system/jj-server");
    let local_c = &local_dep.spec.unwrap().template.spec.unwrap().containers[0];
    assert_eq!(
        local_c
            .security_context
            .as_ref()
            .and_then(|s| s.read_only_root_filesystem),
        Some(true)
    );
    assert!(local_c
        .volume_mounts
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .any(|vm| vm.mount_path == "/var/lib/jj-server/blobs" && vm.read_only != Some(true)));
}
