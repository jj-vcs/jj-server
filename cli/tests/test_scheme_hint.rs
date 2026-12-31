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

//! What `jj` says when a server moved between plaintext and TLS.

use std::fs;
use std::net::{IpAddr, Ipv4Addr};
use std::path::Path;

use testutils::tls::{LeafSpec, TestCa};

/// Runs `jj` with `args` in `dir`; returns its stderr when it fails and `None` when it succeeds.
fn failure(
    workspace: &testutils::TestWorkspace,
    direct: bool,
    dir: &Path,
    args: &[&str],
) -> Option<String> {
    let mut cmd = workspace.jj_cmd();
    cmd.current_dir(dir).args(args);
    if direct {
        // Without a daemon to start, jj talks to the server itself.
        cmd.env("JJ_SERVER_DAEMON_BIN", "/nonexistent");
    }
    let output = cmd.output().unwrap();
    (!output.status.success()).then(|| String::from_utf8_lossy(&output.stderr).into_owned())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_that_moved_between_plaintext_and_tls_gets_a_hint() {
    let workspace = testutils::TestWorkspace::init().await;
    let repo = workspace.repo_path();
    let config = repo.join(".jj/repo/store/config.toml");
    let original = fs::read_to_string(&config).unwrap();
    let plaintext = workspace.server_url().strip_prefix("http://").unwrap();

    let dir = tempfile::tempdir().unwrap();
    let leaf =
        TestCa::new("test CA").issue(&LeafSpec::new(&[], &[IpAddr::V4(Ipv4Addr::LOCALHOST)]));
    let (cert, key) = (dir.path().join("cert.pem"), dir.path().join("key.pem"));
    fs::write(&cert, leaf.cert_pem()).unwrap();
    fs::write(&key, leaf.key_pem()).unwrap();
    let tls = testutils::spawn_server_with_args(&[
        &format!("--tls-cert={}", cert.display()),
        &format!("--tls-key={}", key.display()),
    ])
    .await;
    let tls = tls.url().strip_prefix("http://").unwrap();

    let nested = repo.join("some/dir");
    fs::create_dir_all(&nested).unwrap();
    let mut wrong = Vec::new();
    for direct in [false, true] {
        for (address, says, change_to) in [
            (
                format!("http://{tls}"),
                "uses TLS. Change",
                format!("https://{tls}"),
            ),
            (
                format!("https://{plaintext}"),
                "answers without TLS. Ask who runs it before you change",
                format!("http://{plaintext}"),
            ),
        ] {
            fs::write(&config, original.replace(workspace.server_url(), &address)).unwrap();
            let outside = dir.path().to_str().unwrap();
            let checkout = repo.to_str().unwrap();
            for (dir, args, place) in [
                (repo, &["log"][..], "store/config.toml"),
                (&nested, &["status"][..], "store/config.toml"),
                (
                    dir.path(),
                    &["-R", checkout, "log"][..],
                    "store/config.toml",
                ),
                (
                    // The server on the command line counts, not the checkout around it.
                    dir.path(),
                    &["server", "clone", "--server", &address, "repo", "cloned"][..],
                    "the server address",
                ),
            ] {
                let stderr = failure(&workspace, direct, dir, args).expect("no failure");
                let hints = stderr.matches("Hint: The server at").count();
                if hints != 1
                    || ![says, place, &change_to].iter().all(|part| {
                        stderr
                            .split_whitespace()
                            .collect::<Vec<_>>()
                            .join(" ")
                            .contains(part)
                    })
                {
                    wrong.push(format!(
                        "direct={direct} {address} {args:?} ({outside}):\n{stderr}"
                    ));
                }
            }
        }
        // With the right address: a mistake of the user's own gets no hint, and all else works.
        fs::write(&config, &original).unwrap();
        let stderr = failure(&workspace, direct, repo, &["log", "-r", "nosuchrev"]).unwrap();
        assert!(!stderr.contains("The server at"), "{stderr}");
        assert_eq!(failure(&workspace, direct, repo, &["log"]), None);
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
