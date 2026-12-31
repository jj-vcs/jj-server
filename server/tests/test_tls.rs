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

//! TLS on the gRPC listener, end to end against the jj-server binary.
//!
//! Clients trust the test CA only through `SSL_CERT_FILE`, as deployments without the CA in the
//! system store will. The variable is read when a TLS channel is built, so each client runs in a
//! child process (this test binary re-run on the ignored `tls_client_probe` test) instead of
//! changing the environment of the multi-threaded test process.

use std::io::{BufRead as _, Read as _};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant, SystemTime};

use jj_server_common::backend::RegisterRepositoryRequest;
use jj_server_common::backend::backend_service_client::BackendServiceClient;
use testutils::tls::{LeafSpec, TestCa, TestKey};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::health_client::HealthClient;

const LOCALHOST: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);
const DAY: Duration = Duration::from_secs(86_400);
const TOKEN: &str = "tls-test-token";
const PROBE_URL_ENV: &str = "JJ_SERVER_TLS_PROBE_URL";

/// A CA, a server certificate, and their files.
struct TlsFiles {
    _dir: tempfile::TempDir,
    ca: PathBuf,
    cert: PathBuf,
    key: PathBuf,
}

impl TlsFiles {
    fn write(ca: &TestCa, cert_pem: &str, key_pem: &str) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let files = Self {
            ca: dir.path().join("ca.pem"),
            cert: dir.path().join("cert.pem"),
            key: dir.path().join("key.pem"),
            _dir: dir,
        };
        std::fs::write(&files.ca, ca.cert_pem()).unwrap();
        std::fs::write(&files.cert, cert_pem).unwrap();
        std::fs::write(&files.key, key_pem).unwrap();
        files
    }

    fn for_names(dns: &[&str], ips: &[IpAddr]) -> Self {
        let ca = TestCa::new("jj-server test CA");
        let leaf = ca.issue(&LeafSpec::new(dns, ips));
        Self::write(&ca, &leaf.cert_pem(), &leaf.key_pem())
    }

    fn args(&self) -> [String; 2] {
        [
            format!("--tls-cert={}", self.cert.display()),
            format!("--tls-key={}", self.key.display()),
        ]
    }
}

async fn spawn_tls_server(files: &TlsFiles, extra: &[&str]) -> testutils::ServerGuard {
    let [cert, key] = files.args();
    let mut args = vec![cert.as_str(), key.as_str()];
    args.extend_from_slice(extra);
    testutils::spawn_server_with_env(&[("JJ_SERVER_AUTH_TOKEN", TOKEN)], &args).await
}

fn https_url(server: &testutils::ServerGuard) -> String {
    server.url().replacen("http://", "https://", 1)
}

/// The client half: connects through jj-server-lib (`connect_channel`, which trusts the OS store
/// and so `SSL_CERT_FILE`), checks health and makes one authenticated call, and prints
/// `PROBE-OK` or `PROBE-ERR: <error chain>`. Run by [`run_probe`].
#[tokio::test]
#[ignore = "client half of the TLS tests, run in a child process with SSL_CERT_FILE set"]
async fn tls_client_probe() {
    let Ok(url) = std::env::var(PROBE_URL_ENV) else {
        return;
    };
    let result: Result<(), Box<dyn std::error::Error + Send + Sync>> = async {
        let channel = jj_server_lib::util::connect_channel(&url.parse()?).await?;
        HealthClient::new(channel.clone())
            .check(HealthCheckRequest {
                service: String::new(),
            })
            .await?;
        let mut request = tonic::Request::new(RegisterRepositoryRequest {
            project_id: "tls-probe".to_string(),
            repo_id: None,
            name: None,
            hash_algorithm: 0,
        });
        request
            .metadata_mut()
            .insert("authorization", format!("Bearer {TOKEN}").parse()?);
        BackendServiceClient::new(channel)
            .register_repository(request)
            .await?;
        Ok(())
    }
    .await;
    match result {
        Ok(()) => println!("PROBE-OK"),
        Err(err) => {
            let mut chain = err.to_string();
            let mut source = err.source();
            while let Some(s) = source {
                chain.push_str(&format!(": {s}"));
                source = s.source();
            }
            println!("PROBE-ERR: {chain}");
        }
    }
}

/// Runs [`tls_client_probe`] against `url` with `SSL_CERT_FILE=ca_file`; `Ok` or the error.
fn run_probe(url: &str, ca_file: &Path) -> Result<(), String> {
    let out = std::process::Command::new(std::env::current_exe().expect("test binary path"))
        .args([
            "tls_client_probe",
            "--exact",
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(PROBE_URL_ENV, url)
        .env("SSL_CERT_FILE", ca_file)
        .env_remove("SSL_CERT_DIR")
        .output()
        .expect("the probe child should run");
    let stdout = String::from_utf8_lossy(&out.stdout);
    // The harness prints `test tls_client_probe ... ` on the same line as the result.
    if stdout.lines().any(|l| l.ends_with("PROBE-OK")) {
        return Ok(());
    }
    match stdout
        .lines()
        .find_map(|l| l.split_once("PROBE-ERR: ").map(|(_, err)| err))
    {
        Some(err) => Err(err.to_string()),
        None => panic!(
            "the probe printed no result; stdout: {stdout}; stderr: {}",
            String::from_utf8_lossy(&out.stderr)
        ),
    }
}

async fn http_get(addr: SocketAddr, path: &str) -> (u16, String) {
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8(raw).unwrap();
    let (head, body) = text.split_once("\r\n\r\n").unwrap();
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, body.to_string())
}

#[tokio::test]
async fn config_mode_registers_a_project_over_tls() {
    let files = TlsFiles::for_names(&["localhost"], &[LOCALHOST]);
    let dir = files.cert.parent().unwrap();
    let tokens = dir.join("tokens");
    let config = dir.join("auth.toml");
    std::fs::write(&tokens, TOKEN).unwrap();
    std::fs::write(
        &config,
        format!(
            r#"[static_tokens]
token_file = {:?}
role = "admin"
"#,
            tokens.display().to_string()
        ),
    )
    .unwrap();
    let [cert, key] = files.args();
    let server = testutils::spawn_server_with_args(&[
        &cert,
        &key,
        &format!("--auth-config={}", config.display()),
    ])
    .await;
    run_probe(&https_url(&server), &files.ca).expect("a config-mode admin can create projects");
}

#[tokio::test]
async fn tls_end_to_end_with_ca_from_ssl_cert_file() {
    let files = TlsFiles::for_names(&["localhost"], &[LOCALHOST]);
    let server = spawn_tls_server(&files, &["--metrics-listen=127.0.0.1:0"]).await;
    let url = https_url(&server);

    run_probe(&url, &files.ca).expect("a client trusting the CA should connect and call");

    // A client that does not trust the CA is refused by its own verifier.
    let unrelated = TestCa::new("unrelated CA");
    let unrelated_leaf = unrelated.issue(&LeafSpec::new(&["localhost"], &[LOCALHOST]));
    let other_ca = TlsFiles::write(
        &unrelated,
        &unrelated_leaf.cert_pem(),
        &unrelated_leaf.key_pem(),
    );
    let err = run_probe(&url, &other_ca.ca).expect_err("an untrusted CA must fail");
    assert!(
        err.contains("UnknownIssuer") || err.contains("unknown issuer"),
        "{err}"
    );

    // Plaintext gRPC to the TLS port gets nothing.
    let plaintext = tonic::transport::Endpoint::from_shared(server.url().to_string())
        .unwrap()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(5));
    if let Ok(channel) = plaintext.connect().await {
        HealthClient::new(channel)
            .check(HealthCheckRequest {
                service: String::new(),
            })
            .await
            .expect_err("plaintext HTTP/2 to the TLS port must fail");
    }

    // Ready under TLS, and the expiry gauge is exported.
    let metrics = server.metrics_addr().expect("metrics listener");
    let (status, body) = http_get(metrics, "/readyz").await;
    assert_eq!((status, body.as_str()), (200, "ok\n"));
    let (_, text) = http_get(metrics, "/metrics").await;
    let days: f64 = text
        .lines()
        .find_map(|l| l.strip_prefix("jj_server_tls_certificate_expiry_days "))
        .unwrap_or_else(|| panic!("expiry gauge missing: {text}"))
        .parse()
        .unwrap();
    assert!((29.0..=30.0).contains(&days), "{days}");

    // With TLS on the gRPC port, the plaintext metrics port still serves no Admin route, with
    // or without a valid credential.
    assert_no_admin_on_metrics_listener(metrics, None).await;
    assert_no_admin_on_metrics_listener(metrics, Some(TOKEN)).await;
}

/// Asserts that the metrics listener at `addr` routes no `jj_server.v1.Admin` call, over
/// HTTP/1.1 or as plaintext HTTP/2 gRPC.
async fn assert_no_admin_on_metrics_listener(addr: SocketAddr, bearer: Option<&str>) {
    use jj_server_common::v1::GetServerInfoRequest;
    use jj_server_common::v1::admin_client::AdminClient;

    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    // An empty `GetServerInfoRequest` in one gRPC frame.
    let frame = [0u8, 0, 0, 0, 0];
    let mut request = format!(
        "POST /jj_server.v1.Admin/GetServerInfo HTTP/1.1\r\nHost: {addr}\r\n\
         Content-Type: application/grpc\r\nContent-Length: {}\r\nConnection: close\r\n",
        frame.len()
    );
    if let Some(token) = bearer {
        request.push_str(&format!("Authorization: Bearer {token}\r\n"));
    }
    request.push_str("\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    stream.write_all(&frame).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let response = String::from_utf8_lossy(&raw);
    assert!(
        response.starts_with("HTTP/1.1 404 Not Found"),
        "the metrics listener must not route Admin requests: {response}"
    );

    let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .expect("plaintext HTTP/2 to the metrics port");
    let mut call = tonic::Request::new(GetServerInfoRequest {});
    if let Some(token) = bearer {
        call.metadata_mut()
            .insert("authorization", format!("Bearer {token}").parse().unwrap());
    }
    let err = AdminClient::new(channel)
        .get_server_info(call)
        .await
        .expect_err("Admin gRPC must not be served on the metrics listener");
    assert_eq!(err.code(), tonic::Code::Unimplemented, "{err:?}");
}

#[tokio::test]
async fn tls_certificate_for_another_name_is_rejected() {
    let files = TlsFiles::for_names(&["jj-server.wrong.example"], &[]);
    let server = spawn_tls_server(&files, &[]).await;
    let err = run_probe(&https_url(&server), &files.ca)
        .expect_err("a certificate that does not name 127.0.0.1 must be rejected");
    assert!(
        err.contains("NotValidForName") || err.contains("not valid for name"),
        "{err}"
    );
}

#[tokio::test]
async fn tls_handshake_deadline_closes_silent_connections_and_keeps_serving() {
    let files = TlsFiles::for_names(&["localhost"], &[LOCALHOST]);
    let server = spawn_tls_server(&files, &["--tls-handshake-timeout-secs=1"]).await;
    let addr: SocketAddr = server.url().trim_start_matches("http://").parse().unwrap();
    let mut silent = tokio::net::TcpStream::connect(addr).await.unwrap();
    let started = Instant::now();
    let mut buf = [0u8; 16];
    let n = tokio::time::timeout(Duration::from_secs(10), silent.read(&mut buf))
        .await
        .expect("a silent connection must be closed at the handshake deadline")
        .unwrap_or(0);
    assert_eq!(n, 0);
    assert!(started.elapsed() >= Duration::from_millis(900));
    run_probe(&https_url(&server), &files.ca).expect("the listener must keep serving");
}

#[tokio::test]
async fn tls_pending_handshake_cap_drops_and_counts_extra_connections() {
    let files = TlsFiles::for_names(&["localhost"], &[LOCALHOST]);
    let server = spawn_tls_server(
        &files,
        &[
            "--tls-max-pending-handshakes=1",
            "--metrics-listen=127.0.0.1:0",
        ],
    )
    .await;
    let addr: SocketAddr = server.url().trim_start_matches("http://").parse().unwrap();
    let metrics = server.metrics_addr().expect("metrics listener");
    let sample = |name: &'static str| async move {
        let (_, text) = http_get(metrics, "/metrics").await;
        let prefix = format!("{name} ");
        text.lines()
            .find_map(|l| l.strip_prefix(prefix.as_str()))
            .unwrap_or_else(|| panic!("{name} missing: {text}"))
            .parse::<u64>()
            .unwrap()
    };
    let dropped = || sample("jj_server_tls_handshakes_dropped_total");
    let pending = || sample("jj_server_tls_handshakes_pending");
    assert_eq!(dropped().await, 0);
    assert_eq!(pending().await, 0);
    assert_eq!(sample("jj_server_tls_handshake_slots").await, 1);

    // One silent client takes the only regular slot. The readiness self-handshake comes from
    // loopback and uses the reserved slot, so the replica stays ready.
    let silent = tokio::net::TcpStream::connect(addr).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(pending().await, 1, "the silent connection holds a slot");
    let (status, body) = http_get(metrics, "/readyz").await;
    assert_eq!((status, body.as_str()), (200, "ok\n"));
    assert_eq!(dropped().await, 0);

    // This test's clients are loopback too: a second one takes the reserved slot, and the next
    // connection is closed at once.
    let silent_reserved = tokio::net::TcpStream::connect(addr).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut over_cap = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut buf = [0u8; 16];
    let n = tokio::time::timeout(Duration::from_secs(2), over_cap.read(&mut buf))
        .await
        .expect("a connection over the cap must be closed at once")
        .unwrap_or(0);
    assert_eq!(n, 0);
    assert_eq!(dropped().await, 1);
    // Saturation is visible: every slot pending, the reserved one included, and the reserve
    // apart, so `pending - reserved` reads the regular slots in use.
    assert_eq!(pending().await, 2);
    assert_eq!(sample("jj_server_tls_handshakes_pending_reserved").await, 1);
    // With every slot held, the readiness self-handshake cannot connect either: `/readyz`
    // reports it, which pins the TLS self-check into the readiness endpoint. Waits out the
    // cached result of the earlier probe first.
    tokio::time::sleep(jj_server::metrics::DEFAULT_READINESS_CACHE_TTL * 2).await;
    let (status, body) = http_get(metrics, "/readyz").await;
    assert_eq!((status, body.as_str()), (503, "not ready\n"));

    // Once the slot is free the listener serves again.
    drop(silent);
    drop(silent_reserved);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(pending().await, 0);
    assert_eq!(sample("jj_server_tls_handshakes_pending_reserved").await, 0);
    run_probe(&https_url(&server), &files.ca).expect("the listener must keep serving");
    tokio::time::sleep(jj_server::metrics::DEFAULT_READINESS_CACHE_TTL * 2).await;
    let (status, _) = http_get(metrics, "/readyz").await;
    assert_eq!(status, 200, "readiness recovers once a slot is free");
}

/// Running out of file descriptors is a condition of the moment: both listeners must accept again
/// once it has passed. A metrics listener that ended would fail `/readyz` until a restart.
#[cfg(unix)]
#[tokio::test]
async fn both_listeners_recover_from_too_many_open_files() {
    let server = testutils::spawn_server_with_open_file_limit(
        100,
        &["--store-type=memory", "--metrics-listen=127.0.0.1:0"],
    )
    .await;
    let addr: SocketAddr = server.url().trim_start_matches("http://").parse().unwrap();
    let metrics = server.metrics_addr().expect("metrics listener");
    let (status, _) = http_get(metrics, "/readyz").await;
    assert_eq!(status, 200);

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        // More connections than the server has descriptors. The kernel completes them; the
        // server cannot accept them all, nor the ones to the metrics port behind them.
        let mut held = Vec::new();
        for _ in 0..150 {
            held.push(tokio::net::TcpStream::connect(addr).await.unwrap());
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        for _ in 0..3 {
            held.push(tokio::net::TcpStream::connect(metrics).await.unwrap());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        drop(held);

        // The cached readiness result may still be the one from under the limit.
        loop {
            let (status, body) = http_get(metrics, "/readyz").await;
            if (status, body.as_str()) == (200, "ok\n") {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "not ready again: {status} {body}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let (_, text) = http_get(metrics, "/metrics").await;
        let errors: u64 = text
            .lines()
            .find_map(|l| l.strip_prefix("jj_server_accept_errors_total "))
            .expect("accept error counter")
            .parse()
            .unwrap();
        // A busy machine may not have accepted enough connections in that time: try again.
        if errors > 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the test must reach the open-file limit"
        );
    }
    tokio::net::TcpStream::connect(addr)
        .await
        .expect("the gRPC listener must still accept");
}

/// Runs the server binary expecting it to exit; returns (success, stderr).
fn run_to_exit(args: &[&str]) -> (bool, String) {
    run_to_exit_with_env(&[], args)
}

/// [`run_to_exit`] with extra environment variables.
fn run_to_exit_with_env(env: &[(&str, &str)], args: &[&str]) -> (bool, String) {
    let mut cmd = std::process::Command::new(testutils::server_binary_path());
    for var in testutils::SANITIZED_SERVER_ENV_VARS {
        cmd.env_remove(var);
    }
    let mut child = cmd
        .envs(env.iter().copied())
        .arg("--port=0")
        .args(args)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("jj-server should spawn");
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("jj-server {args:?} started serving instead of failing");
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let mut stderr = String::new();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    (status.success(), stderr)
}

#[test]
fn tls_startup_fails_closed_on_bad_certificate_or_key() {
    let ca = TestCa::new("jj-server test CA");
    let now = SystemTime::now();
    let names = LeafSpec::new(&["localhost"], &[LOCALHOST]);

    let expired = ca.issue(&names.clone().valid_between(now - 30 * DAY, now - DAY));
    let files = TlsFiles::write(&ca, &expired.cert_pem(), &expired.key_pem());
    let [cert, key] = files.args();
    let (ok, stderr) = run_to_exit(&[&cert, &key]);
    assert!(!ok);
    assert!(stderr.contains("the certificate expired at"), "{stderr}");

    let current = ca.issue(&names);
    let files = TlsFiles::write(&ca, &current.cert_pem(), &TestKey::generate().pem());
    let [cert, key] = files.args();
    let (ok, stderr) = run_to_exit(&[&cert, &key]);
    assert!(!ok);
    assert!(
        stderr.contains("the private key does not match the certificate"),
        "{stderr}"
    );
    let key_pem = std::fs::read_to_string(&files.key).unwrap();
    let key_body = key_pem.lines().nth(1).unwrap();
    assert!(
        !stderr.contains(key_body),
        "key material must not be printed"
    );

    // A key whose line breaks were lost (passed through an environment variable, JSON or a
    // template): the PEM parser's own message would quote the whole key.
    let flat_key = current.key_pem().replace('\n', " ");
    let files = TlsFiles::write(&ca, &current.cert_pem(), &flat_key);
    let [cert, key] = files.args();
    let (ok, stderr) = run_to_exit(&[&cert, &key]);
    assert!(!ok);
    assert!(stderr.contains("the key file is not valid PEM"), "{stderr}");
    // "PRIVATE" as the parser's byte list.
    assert!(
        !stderr.contains("80, 82, 73, 86, 65, 84, 69"),
        "a byte list was printed: {stderr}"
    );
    for line in current
        .key_pem()
        .lines()
        .filter(|l| !l.starts_with("-----"))
    {
        assert!(
            !stderr.contains(line),
            "key material must not be printed: {stderr}"
        );
    }

    // The key itself where its path belongs: refused without printing it.
    // A key pasted as the flag's value or in the variable is never printed: neither the PEM text
    // nor the body of a short EC key on its own, which looks like a file name.
    let secret = "MHcCAQEEIKeyBodyWithoutItsHeaderLine";
    let block = format!("-----BEGIN EC PRIVATE KEY-----\n{secret}\n-----END EC PRIVATE KEY-----\n");
    for pasted in [secret, &block] {
        for (env, args) in [
            (vec![], vec![cert.as_str(), "--tls-key", pasted]),
            (vec![("JJ_SERVER_TLS_KEY", pasted)], vec![cert.as_str()]),
            (
                vec![],
                vec!["--tls-cert", pasted, "--tls-key", "missing.pem"],
            ),
        ] {
            let (ok, stderr) = run_to_exit_with_env(&env, &args);
            assert!(!ok, "{stderr}");
            assert!(stderr.contains("--tls-"), "{stderr}");
            assert!(!stderr.contains(secret), "{stderr}");
        }
    }
    let pasted = current.key_pem();
    let (ok, stderr) = run_to_exit_with_env(&[("JJ_SERVER_TLS_KEY", &pasted)], &[&cert]);
    assert!(!ok);
    assert!(stderr.contains("--tls-key must be a file path"), "{stderr}");
    for line in pasted.lines().filter(|l| !l.starts_with("-----")) {
        assert!(!stderr.contains(line), "key material must not be printed");
    }

    let (ok, stderr) = run_to_exit(&[&cert]);
    assert!(!ok);
    assert!(stderr.contains("--tls-key"), "{stderr}");

    let files = TlsFiles::write(&ca, &current.cert_pem(), &current.key_pem());
    let [cert, key] = files.args();
    let (ok, stderr) = run_to_exit(&[&cert, &key, "--insecure-plaintext-listener"]);
    assert!(!ok);
    assert!(
        stderr.contains("cannot be used with --tls-cert"),
        "{stderr}"
    );
    let (ok, stderr) = run_to_exit_with_env(
        &[("JJ_SERVER_INSECURE_PLAINTEXT_LISTENER", "true")],
        &[&cert, &key],
    );
    assert!(!ok);
    assert!(
        stderr.contains("cannot be used with --tls-cert"),
        "{stderr}"
    );
}

#[test]
fn insecure_plaintext_listener_env_false_is_the_same_as_unset() {
    // A manifest may set the variable to false next to --tls-cert.
    let files = TlsFiles::for_names(&["localhost"], &[LOCALHOST]);
    let [cert, key] = files.args();
    let log = startup_log(
        &[("JJ_SERVER_INSECURE_PLAINTEXT_LISTENER", "false")],
        &[&cert, &key],
    );
    assert!(log.contains("TLS enabled on the gRPC listener"), "{log}");
}

/// Starts the server and returns its log lines up to the listening line, then stops it.
fn startup_log(env: &[(&str, &str)], args: &[&str]) -> String {
    let mut cmd = std::process::Command::new(testutils::server_binary_path());
    for var in testutils::SANITIZED_SERVER_ENV_VARS {
        cmd.env_remove(var);
    }
    let mut child = cmd
        .envs(env.iter().copied())
        .arg("--port=0")
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("jj-server should spawn");
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut log = String::new();
        for line in std::io::BufReader::new(stdout).lines() {
            let Ok(line) = line else { break };
            log.push_str(&line);
            log.push('\n');
            if line.contains("jj-server listening on") {
                break;
            }
        }
        let _ = tx.send(log);
    });
    let log = rx.recv_timeout(Duration::from_secs(10));
    let _ = child.kill();
    let _ = child.wait();
    let log = log.expect("the server should log its listening line");
    assert!(log.contains("jj-server listening on"), "{log}");
    log
}

#[test]
fn legacy_plaintext_listener_starts_with_a_warning() {
    let auth = [("JJ_SERVER_AUTH_TOKEN", TOKEN)];
    let log = startup_log(&auth, &["--host=0.0.0.0"]);
    assert!(
        log.contains("serves plaintext while authentication is enabled"),
        "{log}"
    );

    let (ok, stderr) = run_to_exit(&["--insecure-plaintext-listener"]);
    assert!(
        !ok && stderr.contains("applies only with --auth-config"),
        "{stderr}"
    );

    let log = startup_log(&auth, &[]);
    assert!(
        !log.contains("serves plaintext"),
        "loopback must not warn: {log}"
    );

    let files = TlsFiles::for_names(&["localhost"], &[LOCALHOST]);
    let [cert, key] = files.args();
    let log = startup_log(&auth, &["--host=0.0.0.0", &cert, &key]);
    assert!(
        !log.contains("serves plaintext"),
        "TLS must not warn: {log}"
    );
    assert!(log.contains("TLS enabled on the gRPC listener"), "{log}");
}

/// A config-mode file admitting one static token as a member; returns `--auth-config=<path>`.
fn config_mode_arg(dir: &Path) -> String {
    let tokens = dir.join("tokens");
    let config = dir.join("auth.toml");
    std::fs::write(&tokens, TOKEN).unwrap();
    std::fs::write(
        &config,
        format!(
            "[static_tokens]\ntoken_file = {:?}\nrole = \"member\"\n",
            tokens.display().to_string()
        ),
    )
    .unwrap();
    format!("--auth-config={}", config.display())
}

/// What the server does with one combination of listener settings.
#[derive(Debug)]
enum Startup {
    /// Serves, and logs no plaintext warning.
    Quiet,
    /// Serves, with a plaintext warning containing the text.
    Warns(&'static str),
    /// Refuses to start, with an error containing every text.
    Refuses(&'static [&'static str]),
}

fn assert_startup(env: &[(&str, &str)], args: &[&str], expected: &Startup) {
    match expected {
        Startup::Quiet => {
            let log = startup_log(env, args);
            assert!(
                !log.contains("serves plaintext"),
                "{args:?}: must start without a plaintext warning: {log}"
            );
        }
        Startup::Warns(text) => {
            let log = startup_log(env, args);
            assert!(
                log.contains("serves plaintext") && log.contains(text),
                "{args:?}: must start with a plaintext warning: {log}"
            );
        }
        Startup::Refuses(texts) => {
            let (ok, stderr) = run_to_exit_with_env(env, args);
            assert!(!ok, "{args:?}: must refuse to start");
            for text in *texts {
                assert!(stderr.contains(text), "{args:?}: {stderr}");
            }
        }
    }
}

/// Every combination of mode, TLS, `--insecure-plaintext-listener` and listener address that
/// decides whether bearer credentials may cross the network in clear.
#[test]
fn listener_transport_startup_matrix() {
    let files = TlsFiles::for_names(&["localhost"], &[LOCALHOST]);
    let [cert, key] = files.args();
    let config = config_mode_arg(files.cert.parent().unwrap());
    const LOOPBACK: &str = "--host=127.0.0.1";
    const PUBLIC: &str = "--host=0.0.0.0";
    const FLAG: &str = "--insecure-plaintext-listener";
    const WITH_TLS: &[&str] = &["cannot be used with --tls-cert"];
    use Startup::{Quiet, Refuses, Warns};

    // Config mode: plaintext on a non-loopback address needs the flag; TLS excludes the flag.
    for (tls, flag, host, expected) in [
        (true, false, LOOPBACK, Quiet),
        (true, false, PUBLIC, Quiet),
        (true, true, LOOPBACK, Refuses(WITH_TLS)),
        (true, true, PUBLIC, Refuses(WITH_TLS)),
        (false, false, LOOPBACK, Quiet),
        (
            false,
            false,
            PUBLIC,
            Refuses(&[
                "--auth-config requires TLS on non-loopback listeners",
                "--tls-cert",
                "--insecure-plaintext-listener",
            ]),
        ),
        (false, true, LOOPBACK, Quiet),
        (
            false,
            true,
            PUBLIC,
            Warns("(--insecure-plaintext-listener)"),
        ),
    ] {
        let mut args = vec![config.as_str(), host];
        if tls {
            args.extend([cert.as_str(), key.as_str()]);
        }
        if flag {
            args.push(FLAG);
        }
        assert_startup(&[], &args, &expected);
    }

    // Legacy mode: plaintext on a non-loopback address only warns; the flag is refused.
    let token = [("JJ_SERVER_AUTH_TOKEN", TOKEN)];
    for (tls, flag, host, expected) in [
        (true, false, LOOPBACK, Quiet),
        (true, false, PUBLIC, Quiet),
        (true, true, PUBLIC, Refuses(WITH_TLS)),
        (false, false, LOOPBACK, Quiet),
        (
            false,
            false,
            PUBLIC,
            Warns("while authentication is enabled"),
        ),
        (
            false,
            true,
            PUBLIC,
            Refuses(&["applies only with --auth-config"]),
        ),
    ] {
        let mut args = vec![host];
        if tls {
            args.extend([cert.as_str(), key.as_str()]);
        }
        if flag {
            args.push(FLAG);
        }
        assert_startup(&token, &args, &expected);
    }

    // The rule follows the whole auth layer: commit tokens alone carry credentials too.
    let secret = "--commit-token-secret=0123456789abcdef0123456789abcdef";
    assert_startup(
        &[],
        &[PUBLIC, secret],
        &Warns("while authentication is enabled"),
    );
    assert_startup(&[], &[PUBLIC, "--allow-unauthenticated"], &Quiet);
}
