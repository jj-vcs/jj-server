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

//! The client's credential path end to end, against the jj-server binary: jj-server-lib reads
//! the user's credentials file, reaches the server over TLS from a test CA, and goes through
//! jj-server-daemon with ID tokens.
//!
//! The lib reads the credentials file (`XDG_CONFIG_HOME`), the trusted roots (`SSL_CERT_FILE`)
//! and the daemon settings from its process environment, once. So each client runs in a child
//! process (this test binary re-run on the ignored [`client_probe`] test) with its own
//! environment, and two clients with different credentials files can share one daemon.

use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use aws_lc_rs::rand::SystemRandom;
use aws_lc_rs::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair};
use axum::Router;
use axum::routing::get;
use futures::StreamExt as _;
use jj_server_common::backend::{ReadFileRequest, RegisterRepositoryRequest, WriteFileRequest};
use jsonwebtoken::jwk::{Jwk, JwkSet, PublicKeyUse};
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use serde_json::json;
use testutils::tls::{LeafSpec, TestCa};

const LOCALHOST: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);
/// What the probe child does: `<action>|<url>|<project>|<argument>`.
const PROBE_ENV: &str = "JJ_SERVER_CLIENT_CREDENTIALS_PROBE";
const ADMITTED: &str = "system:actor:e2e:alice";
const NOT_ADMITTED: &str = "system:actor:e2e:mallory";
const AUDIENCE: &str = "jj-server";

/// The client half. Actions:
/// * `register`: registers a repository in the project (creating it);
/// * `write-read`: registers, writes a file whose content is the argument, reads it twice, and
///   reports its id in hex;
/// * `read`: reads the file whose hex id is the argument.
///
/// Prints `PROBE-OK <result>`, or `PROBE-ERR code=<code> reason=<server reason>
/// local=<local-failure kind> <message>`.
#[tokio::test]
#[ignore = "client half of the credential tests, run in a child process with its own environment"]
async fn client_probe() {
    let Ok(spec) = std::env::var(PROBE_ENV) else {
        return;
    };
    let parts: Vec<&str> = spec.splitn(4, '|').collect();
    let [action, url, project, arg] = parts[..] else {
        panic!("bad probe spec {spec:?}");
    };
    let result: Result<String, Box<dyn std::error::Error + Send + Sync>> = async {
        let mut client = jj_server_lib::util::connect_backend_client(url).await?;
        let register = RegisterRepositoryRequest {
            project_id: project.to_string(),
            repo_id: None,
            name: None,
            hash_algorithm: 0,
        };
        match action {
            "register" => {
                client.register_repository(register).await?;
                Ok(String::new())
            }
            "write-read" => {
                client.register_repository(register).await?;
                let file_id = client
                    .write_file(WriteFileRequest {
                        project_id: project.to_string(),
                        content: arg.as_bytes().to_vec(),
                        path: String::new(),
                    })
                    .await?
                    .into_inner()
                    .file_id;
                for _ in 0..2 {
                    let read = read_file(&mut client, project, &file_id).await?;
                    assert_eq!(read, arg.as_bytes());
                }
                Ok(hex::encode(file_id))
            }
            "read" => {
                let read = read_file(&mut client, project, &hex::decode(arg)?).await?;
                Ok(String::from_utf8_lossy(&read).into_owned())
            }
            other => panic!("unknown probe action {other}"),
        }
    }
    .await;
    match result {
        Ok(out) => println!("PROBE-OK {out}"),
        Err(err) => {
            let status = std::iter::successors(
                Some(err.as_ref() as &(dyn std::error::Error + 'static)),
                |e| e.source(),
            )
            .find_map(|e| e.downcast_ref::<tonic::Status>());
            match status {
                Some(status) => {
                    let get = |key: &str| {
                        status
                            .metadata()
                            .get(key)
                            .and_then(|v| v.to_str().ok())
                            .map(|v| v.split(';').next().unwrap_or_default().to_string())
                            .unwrap_or_default()
                    };
                    println!(
                        "PROBE-ERR code={:?} reason={} local={} {}",
                        status.code(),
                        get(jj_server_common::AUTH_REASON_HEADER),
                        get("x-jj-server-client-auth-failure"),
                        status.message().replace('\n', " ")
                    );
                }
                None => {
                    let mut chain = err.to_string();
                    let mut source = err.source();
                    while let Some(s) = source {
                        chain.push_str(&format!(": {s}"));
                        source = s.source();
                    }
                    println!("PROBE-ERR code=None reason= local= {chain}");
                }
            }
        }
    }
}

async fn read_file(
    client: &mut jj_server_lib::util::AuthBackendClient,
    project: &str,
    file_id: &[u8],
) -> Result<Vec<u8>, Box<dyn std::error::Error + Send + Sync>> {
    let mut stream = client
        .read_file(ReadFileRequest {
            project_id: project.to_string(),
            file_id: file_id.to_vec(),
            offset: 0,
            max_bytes: 0,
            path: String::new(),
        })
        .await?
        .into_inner();
    let mut content = Vec::new();
    while let Some(chunk) = stream.next().await {
        content.extend_from_slice(&chunk?.chunk);
    }
    Ok(content)
}

/// One client environment: a user config directory with an optional credentials file, plus
/// what the probe child gets.
struct Client {
    _dir: tempfile::TempDir,
    xdg: PathBuf,
    env: Vec<(String, PathBuf)>,
    daemon: Option<PathBuf>,
}

impl Client {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let xdg = dir.path().join("xdg");
        std::fs::create_dir(&xdg).unwrap();
        Self {
            xdg,
            _dir: dir,
            env: Vec::new(),
            daemon: None,
        }
    }

    /// Binds each `(origin, token)` in the credentials file with a `token_file` source.
    fn bind(self, bindings: &[(&str, &str)]) -> Self {
        let dir = self.xdg.join("jj-server");
        std::fs::create_dir_all(&dir).unwrap();
        let mut file = String::new();
        for (i, (url, token)) in bindings.iter().enumerate() {
            let tok = dir.join(format!("token-{i}"));
            std::fs::write(&tok, token).unwrap();
            file.push_str(&format!(
                "[[origin]]\nurl = \"{url}\"\nsource = \"token_file\"\ntoken_file = \"{}\"\n",
                tok.display()
            ));
        }
        std::fs::write(dir.join("credentials.toml"), file).unwrap();
        self
    }

    fn trusting(mut self, ca_file: &Path) -> Self {
        self.env.push(("SSL_CERT_FILE".into(), ca_file.into()));
        self
    }

    /// Routes through the daemon whose state lives in `daemon_dir`.
    fn via_daemon(mut self, daemon_dir: &Path) -> Self {
        self.daemon = Some(daemon_dir.into());
        self
    }

    /// Runs the probe; `Ok(result)` or `Err(error line)`.
    fn probe(&self, action: &str, url: &str, project: &str, arg: &str) -> Result<String, String> {
        self.probe_with_stderr(action, url, project, arg).0
    }

    /// [`Self::probe`], with what the child printed on stderr.
    fn probe_with_stderr(
        &self,
        action: &str,
        url: &str,
        project: &str,
        arg: &str,
    ) -> (Result<String, String>, String) {
        let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
        cmd.args([
            "client_probe",
            "--exact",
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(PROBE_ENV, format!("{action}|{url}|{project}|{arg}"))
        .env("XDG_CONFIG_HOME", &self.xdg)
        .env_remove("SSL_CERT_DIR")
        .env_remove("SSL_CERT_FILE");
        for (name, _) in std::env::vars_os() {
            if testutils::is_client_credential_env_var(&name) {
                cmd.env_remove(name);
            }
        }
        for var in testutils::SANITIZED_DAEMON_ENV_VARS {
            cmd.env_remove(var);
        }
        for (k, v) in &self.env {
            cmd.env(k, v);
        }
        match &self.daemon {
            Some(dir) => {
                std::fs::write(dir.join("daemon.toml"), "enabled = true\n").unwrap();
                cmd.env("JJ_SERVER_USE_DAEMON", "1")
                    .env("JJ_SERVER_DAEMON_BIN", testutils::daemon_binary_path())
                    .env("JJ_SERVER_DAEMON_DIR", dir.join("state"))
                    .env("JJ_SERVER_CACHE_DIR", dir.join("cache"))
                    .env("JJ_SERVER_DAEMON_CONFIG", dir.join("daemon.toml"));
            }
            None => {
                cmd.env("JJ_SERVER_USE_DAEMON", "0");
            }
        }
        let out = cmd.output().expect("the probe child should run");
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
        // The harness prints `test client_probe ... ` on the same line as the result.
        if let Some(ok) = stdout
            .lines()
            .find_map(|l| l.split_once("PROBE-OK ").map(|(_, r)| r.trim().to_string()))
        {
            return (Ok(ok), stderr);
        }
        match stdout
            .lines()
            .find_map(|l| l.split_once("PROBE-ERR ").map(|(_, e)| e.to_string()))
        {
            Some(err) => (Err(err), stderr),
            None => panic!("the probe printed no result; stdout: {stdout}; stderr: {stderr}"),
        }
    }
}

/// Stops every daemon whose command line names `dir`, as `testutils::DaemonSandbox` does.
struct DaemonDir(tempfile::TempDir);

impl DaemonDir {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    fn path(&self) -> &Path {
        self.0.path()
    }
}

impl Drop for DaemonDir {
    fn drop(&mut self) {
        let pattern = self.0.path().to_string_lossy().into_owned();
        let _ = std::process::Command::new("pkill")
            .args(["-f", &pattern])
            .status();
    }
}

fn write_static_config(dir: &Path, token: &str) -> String {
    let tokens = dir.join("tokens");
    let config = dir.join("auth.toml");
    std::fs::write(&tokens, token).unwrap();
    std::fs::write(
        &config,
        format!(
            "[static_tokens]\ntoken_file = {:?}\nrole = \"admin\"\n",
            tokens.display().to_string()
        ),
    )
    .unwrap();
    format!("--auth-config={}", config.display())
}

/// jj-server-lib takes the credential for an `https://` origin from the user's credentials
/// file and reaches the server over TLS, trusting the test CA only through `SSL_CERT_FILE`.
#[tokio::test]
async fn a_credentials_file_token_reaches_a_tls_server() {
    let dir = tempfile::tempdir().unwrap();
    let ca = TestCa::new("jj-server credentials test CA");
    let leaf = ca.issue(&LeafSpec::new(&["localhost"], &[LOCALHOST]));
    let (ca_file, cert, key) = (
        dir.path().join("ca.pem"),
        dir.path().join("cert.pem"),
        dir.path().join("key.pem"),
    );
    std::fs::write(&ca_file, ca.cert_pem()).unwrap();
    std::fs::write(&cert, leaf.cert_pem()).unwrap();
    std::fs::write(&key, leaf.key_pem()).unwrap();
    let server = testutils::spawn_server_with_args(&[
        &format!("--tls-cert={}", cert.display()),
        &format!("--tls-key={}", key.display()),
        &write_static_config(dir.path(), "tls-file-token"),
    ])
    .await;
    let url = server.url().replacen("http://", "https://", 1);

    let bound = Client::new()
        .bind(&[(&url, "tls-file-token")])
        .trusting(&ca_file);
    bound
        .probe("register", &url, "tls-creds", "")
        .expect("the bound token over TLS should be accepted");

    // The success came from the file: without it the same call is refused by the server.
    let unbound = Client::new().trusting(&ca_file);
    let err = unbound
        .probe("register", &url, "tls-creds", "")
        .unwrap_err();
    assert!(
        err.starts_with("code=Unauthenticated reason= local= "),
        "{err}"
    );

    // A file that binds only another origin: refused locally, before anything is sent.
    let elsewhere = Client::new()
        .bind(&[("https://127.0.0.1:1", "tls-file-token")])
        .trusting(&ca_file);
    let err = elsewhere
        .probe("register", &url, "tls-creds", "")
        .unwrap_err();
    assert!(err.contains("local=unbound"), "{err}");

    #[cfg(unix)]
    {
        // Through a daemon, which makes the TLS connection with the trust it was started with.
        let daemon = DaemonDir::new();
        Client::new()
            .bind(&[(&url, "tls-file-token")])
            .trusting(&ca_file)
            .via_daemon(daemon.path())
            .probe("register", &url, "tls-daemon", "")
            .expect("the daemon reaches the TLS server");
        // A client that trusts another CA only succeeds because the daemon connects for it.
        let other = dir.path().join("daemon-client-ca.pem");
        std::fs::write(&other, TestCa::new("another CA").cert_pem()).unwrap();
        Client::new()
            .bind(&[(&url, "tls-file-token")])
            .trusting(&other)
            .via_daemon(daemon.path())
            .probe("register", &url, "tls-daemon", "")
            .expect("the call goes through the daemon that trusts the CA");
    }

    // The bound token still needs a trusted certificate.
    let other_ca = TestCa::new("unrelated CA");
    let other_ca_file = dir.path().join("other-ca.pem");
    std::fs::write(&other_ca_file, other_ca.cert_pem()).unwrap();
    let untrusting = Client::new()
        .bind(&[(&url, "tls-file-token")])
        .trusting(&other_ca_file);
    let err = untrusting
        .probe("register", &url, "tls-creds", "")
        .unwrap_err();
    assert!(
        err.contains("UnknownIssuer") || err.contains("unknown issuer"),
        "{err}"
    );
}

/// A user who asked for the daemon is told on stderr, once, when it can't be used, because `jj`
/// hides `tracing` warnings; the calls go to the server directly. A user who didn't ask is not
/// told.
#[cfg(unix)]
#[tokio::test]
async fn an_unusable_daemon_is_reported_on_stderr_and_calls_go_direct() {
    let dir = tempfile::tempdir().unwrap();
    let server =
        testutils::spawn_server_with_args(&[&write_static_config(dir.path(), "direct-token")])
            .await;
    let url = server.url();
    // A file where the daemon's state directory belongs, so no daemon can start.
    let daemon = DaemonDir::new();
    std::fs::write(daemon.path().join("state"), "").unwrap();

    let warning = "Warning: jj-server-daemon unavailable";
    let client = Client::new().bind(&[(url, "direct-token")]);
    let (result, stderr) = client.probe_with_stderr("write-read", url, "no-daemon", "x");
    result.expect("the call goes directly to the server");
    assert_eq!(stderr.matches(warning).count(), 0, "{stderr}");

    let (result, stderr) =
        client
            .via_daemon(daemon.path())
            .probe_with_stderr("write-read", url, "no-daemon", "x");
    result.expect("the call falls back to the server");
    assert_eq!(stderr.matches(warning).count(), 1, "{stderr}");
}

/// An ES256 key and the JWKS endpoint that publishes it, as a minimal OIDC issuer.
struct Issuer {
    url: String,
    kid: &'static str,
    key: EncodingKey,
}

impl Issuer {
    async fn start() -> Self {
        let _ = jsonwebtoken::crypto::aws_lc::DEFAULT_PROVIDER.install_default();
        let pkcs8 =
            EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &SystemRandom::new())
                .unwrap();
        let key = EncodingKey::from_ec_der(pkcs8.as_ref());
        let mut jwk = Jwk::from_encoding_key(&key, Algorithm::ES256).unwrap();
        jwk.common.key_id = Some("e2e-k1".to_string());
        jwk.common.public_key_use = Some(PublicKeyUse::Signature);
        let jwks = serde_json::to_value(JwkSet { keys: vec![jwk] }).unwrap();
        let listener = tokio::net::TcpListener::bind((LOCALHOST, 0)).await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new().route(
            "/jwks.json",
            get(move || {
                let jwks = jwks.clone();
                async move { axum::Json(jwks) }
            }),
        );
        tokio::spawn(async move { axum::serve(listener, app).await });
        Self {
            url,
            kid: "e2e-k1",
            key,
        }
    }

    /// An actor ID token for `subject`, valid for ten minutes.
    fn token(&self, subject: &str) -> String {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let name = subject.rsplit(':').next().unwrap();
        let mut header = Header::new(Algorithm::ES256);
        header.kid = Some(self.kid.to_string());
        jsonwebtoken::encode(
            &header,
            &json!({
                "iss": self.url,
                "aud": AUDIENCE,
                "sub": subject,
                "exp": now + 600,
                "nbf": now - 10,
                "actor.ate.dev": {
                    "atespace": "e2e",
                    "actorName": name,
                    "actorUID": format!("00000000-0000-0000-0000-00000000000{}", name.len()),
                }
            }),
            &self.key,
        )
        .unwrap()
    }
}

/// Through one jj-server-daemon shared by two callers (I10, I17): the daemon serves a cached
/// object only to a caller the server verified, so a caller no rule admits gets the server's
/// `not-admitted` refusal (reason included) for an object the daemon holds; and each request
/// goes to its own origin with that origin's credential, never another's.
// Multi-threaded: the issuer's JWKS endpoint runs on this runtime while the probes block.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn the_daemon_partitions_id_token_callers_and_keeps_each_origin() {
    let issuer = Issuer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("oidc.toml");
    std::fs::write(
        &config,
        format!(
            "[[oidc]]\nid = \"e2e\"\nissuer = \"{url}\"\naudience = \"{AUDIENCE}\"\n\
             jwks_uri = \"{url}/jwks.json\"\nclaims = \"actor\"\n\
             admit = {{ subjects = [\"{ADMITTED}\"] }}\ncreate_projects = true\n",
            url = issuer.url
        ),
    )
    .unwrap();
    let oidc_server =
        testutils::spawn_server_with_args(&[&format!("--auth-config={}", config.display())]).await;
    let static_dir = tempfile::tempdir().unwrap();
    let static_server = testutils::spawn_server_with_args(&[&write_static_config(
        static_dir.path(),
        "static-origin-token",
    )])
    .await;
    let (oidc_url, static_url) = (oidc_server.url(), static_server.url());

    let daemon = DaemonDir::new();
    let alice = Client::new()
        .bind(&[
            (oidc_url, &issuer.token(ADMITTED)),
            (static_url, "static-origin-token"),
        ])
        .via_daemon(daemon.path());
    let file_id = alice
        .probe("write-read", oidc_url, "e2e", "partitioned content")
        .expect("the admitted caller writes and reads through the daemon");

    // A caller no rule admits, through the same daemon: refused by the server with its reason,
    // not served the cached object.
    let mallory = Client::new()
        .bind(&[(oidc_url, &issuer.token(NOT_ADMITTED))])
        .via_daemon(daemon.path());
    let err = mallory
        .probe("read", oidc_url, "e2e", &file_id)
        .unwrap_err();
    assert!(
        err.starts_with("code=PermissionDenied reason=not-admitted local= "),
        "{err}"
    );
    // The admitted caller still reads it.
    assert_eq!(
        alice.probe("read", oidc_url, "e2e", &file_id).as_deref(),
        Ok("partitioned content")
    );

    // The reads went through the daemon: it holds the object and served cached reads. The
    // daemon writes its counters at most every 25 ms, and only while handling an RPC, so a
    // hit counted inside that window shows only after a later RPC. Each pass reads the
    // object again to give the daemon that RPC.
    let state = daemon.path().join("state");
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let stats = jj_server_lib::daemon_client::read_daemon_stats(&state);
        if stats.as_ref().is_some_and(|s| s.l1_hits + s.l2_hits >= 1) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the daemon never served a cached read: {stats:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            alice.probe("read", oidc_url, "e2e", &file_id).as_deref(),
            Ok("partitioned content")
        );
    }

    // The same daemon forwards each request to its own origin with that origin's credential:
    // the static-token server accepts its own token, which it could only have got from a
    // request bound to it (alice's ID token would be refused there).
    alice
        .probe("register", static_url, "e2e-static", "")
        .expect("the static-token origin gets its own credential through the daemon");
    let jwt_only = Client::new()
        .bind(&[(static_url, &issuer.token(ADMITTED))])
        .via_daemon(daemon.path());
    let err = jwt_only
        .probe("register", static_url, "e2e-static", "")
        .unwrap_err();
    assert!(err.starts_with("code=Unauthenticated"), "{err}");
}
