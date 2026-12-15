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

use std::collections::HashMap;
use std::sync::Arc;

use jj_server_operator_api::{JjMeta, JjRepository, JjServer, JjVfs};
use jj_server_operator_manager::http::{health_router, metrics_router};
use jj_server_operator_manager::{
    normalize_bind_address, parse_manager_config, OperatorMetrics, CANONICAL_LEADER_ELECTION_ID,
    DEFAULT_TOKEN_FILE,
};
use jj_server_operator_manifests::{OrchestratorMode, DEFAULT_OPERATOR_IMAGE};
use kube::Resource;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn args(list: &[&str]) -> Vec<String> {
    list.iter().map(|s| (*s).to_string()).collect()
}

#[test]
fn parse_flags_and_manager_options() {
    let cfg = parse_manager_config(
        &args(&[
            "--leader-elect",
            "--metrics-bind-address=:8080",
            "--health-probe-bind-address=:8081",
            "--namespace=jj-server-system",
        ]),
        |_| None,
    )
    .expect("parse_manager_config");

    assert!(cfg.leader_elect);
    assert_eq!(cfg.leader_election_id, CANONICAL_LEADER_ELECTION_ID);
    assert_eq!(cfg.leader_election_id, "jj-server-operator.jjserver.io");
    assert_eq!(cfg.metrics_bind_address, ":8080");
    assert_eq!(cfg.health_probe_bind_address, ":8081");
    assert_eq!(cfg.namespace, "jj-server-system");
    assert_eq!(cfg.operator_image, DEFAULT_OPERATOR_IMAGE);
    assert_eq!(cfg.token_file, DEFAULT_TOKEN_FILE);
    assert_eq!(
        cfg.build_options.orchestrator_mode,
        OrchestratorMode::Substrate
    );
    assert!(cfg.build_options.bazel_enabled);

    // Verify all 4 CRDs share the jjserver.io/v1alpha1 group/version.
    assert_eq!(JjServer::group(&()), "jjserver.io");
    assert_eq!(JjServer::version(&()), "v1alpha1");
    assert_eq!(JjMeta::kind(&()), "JjMeta");
    assert_eq!(JjRepository::kind(&()), "JjRepository");
    assert_eq!(JjVfs::kind(&()), "JjVfs");
}

#[test]
fn parse_leader_elect_variants_and_env_overrides() {
    let env: HashMap<&str, &str> = HashMap::from([
        ("WATCH_NAMESPACE", "custom-ns"),
        ("OPERATOR_IMAGE", "us-central1-docker.pkg.dev/demo/op:v2"),
        ("ORCHESTRATOR_MODE", "k8s"),
        ("BAZEL_ENABLED", "false"),
    ]);

    let cfg_false = parse_manager_config(&args(&["--leader-elect=false"]), |k| {
        env.get(k).map(|v| (*v).to_string())
    })
    .expect("leader-elect=false");
    assert!(!cfg_false.leader_elect);
    assert_eq!(cfg_false.namespace, "custom-ns");
    assert_eq!(
        cfg_false.operator_image,
        "us-central1-docker.pkg.dev/demo/op:v2"
    );
    assert_eq!(
        cfg_false.build_options.orchestrator_mode,
        OrchestratorMode::K8s
    );
    assert!(!cfg_false.build_options.bazel_enabled);

    let cfg_true =
        parse_manager_config(&args(&["--leader-elect=true"]), |_| None).expect("leader-elect=true");
    assert!(cfg_true.leader_elect);

    let cfg_default = parse_manager_config(&[], |_| None).expect("default args");
    assert!(!cfg_default.leader_elect);
}

#[test]
fn normalize_bind_address_handles_go_style_ports() {
    assert_eq!(
        normalize_bind_address(":8080").as_deref(),
        Some("0.0.0.0:8080")
    );
    assert_eq!(
        normalize_bind_address(":8081").as_deref(),
        Some("0.0.0.0:8081")
    );
    assert_eq!(
        normalize_bind_address("127.0.0.1:9090").as_deref(),
        Some("127.0.0.1:9090")
    );
    assert_eq!(normalize_bind_address("0"), None);
    assert_eq!(normalize_bind_address("  "), None);
}

async fn http_get(addr: std::net::SocketAddr, path: &str) -> String {
    let mut stream = TcpStream::connect(addr).await.expect("connect test http");
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.expect("write req");
    let mut buf = String::new();
    stream.read_to_string(&mut buf).await.expect("read resp");
    buf
}

#[tokio::test]
async fn health_and_metrics_endpoints_serve_expected_responses() {
    let probe_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let probe_addr = probe_ln.local_addr().unwrap();
    let probe_task = tokio::spawn(async move {
        let _ = axum::serve(probe_ln, health_router()).await;
    });

    let metrics = Arc::new(OperatorMetrics::default());
    metrics.record_reconcile("jjserver", true);
    metrics.record_reconcile("jjrepository", false);
    metrics.set_leader_elected(true);

    let metrics_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let metrics_addr = metrics_ln.local_addr().unwrap();
    let metrics_task = tokio::spawn(async move {
        let _ = axum::serve(metrics_ln, metrics_router(metrics)).await;
    });

    let healthz = http_get(probe_addr, "/healthz").await;
    assert!(healthz.starts_with("HTTP/1.1 200 OK"));
    assert!(healthz.ends_with("\r\n\r\nok"));

    let readyz = http_get(probe_addr, "/readyz").await;
    assert!(readyz.starts_with("HTTP/1.1 200 OK"));
    assert!(readyz.ends_with("\r\n\r\nok"));

    let metrics_resp = http_get(metrics_addr, "/metrics").await;
    assert!(metrics_resp.starts_with("HTTP/1.1 200 OK"));
    assert!(metrics_resp
        .contains("jj_server_operator_reconcile_total{controller=\"jjserver\",result=\"ok\"} 1"));
    assert!(metrics_resp.contains(
        "jj_server_operator_reconcile_total{controller=\"jjrepository\",result=\"error\"} 1"
    ));
    assert!(metrics_resp.contains("jj_server_operator_leader_elected 1"));

    probe_task.abort();
    metrics_task.abort();
}
