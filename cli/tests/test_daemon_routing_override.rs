// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! In-process clients in tests connect directly once `testutils` has started a test server, even
//! when the environment asks for daemon routing. The routing settings are process environment, so
//! the check runs in a child process of this test binary that gets them through `Command::env`.

#![cfg(unix)]

use std::os::unix::fs::PermissionsExt as _;

/// Set in the child process that runs [`in_process_client_after_spawn_server`].
const CHILD_ENV: &str = "JJ_SERVER_TEST_ROUTING_OVERRIDE_CHILD";

#[test]
fn test_in_process_clients_skip_the_daemon_after_spawn_server() {
    let dir = tempfile::tempdir().expect("tempdir");
    // A stand-in daemon binary that only records that a client tried to start it.
    let marker = dir.path().join("spawned");
    let fake_bin = dir.path().join("fake-daemon");
    std::fs::write(
        &fake_bin,
        format!("#!/bin/sh\ntouch '{}'\n", marker.display()),
    )
    .unwrap();
    std::fs::set_permissions(&fake_bin, std::fs::Permissions::from_mode(0o755)).unwrap();

    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "in_process_client_after_spawn_server",
            "--exact",
            "--ignored",
            "--nocapture",
        ])
        .env(CHILD_ENV, "1")
        .env("JJ_SERVER_USE_DAEMON", "1")
        .env("JJ_SERVER_DAEMON_BIN", &fake_bin)
        .env("JJ_SERVER_DAEMON_DIR", dir.path().join("state"))
        .env("JJ_SERVER_CACHE_DIR", dir.path().join("cache"))
        .env("JJ_SERVER_DAEMON_CONFIG", dir.path().join("daemon.toml"))
        .env_remove("JJ_SERVER_DAEMON_SOCKET")
        .env_remove("JJ_SERVER_DAEMON_LISTEN")
        .output()
        .expect("run the client in a child process");
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success() && stdout.contains("1 passed"),
        "child failed:\n{stdout}\n{stderr}"
    );
    assert!(
        !marker.exists(),
        "an in-process client tried to start jj-server-daemon after spawn_server"
    );
}

#[tokio::test]
#[ignore = "run in a child process by test_in_process_clients_skip_the_daemon_after_spawn_server"]
async fn in_process_client_after_spawn_server() {
    // Fail rather than pass with nothing tested when the parent did not set up the environment.
    assert_eq!(
        std::env::var(CHILD_ENV).as_deref(),
        Ok("1"),
        "run test_in_process_clients_skip_the_daemon_after_spawn_server, which sets {CHILD_ENV}"
    );
    let server = testutils::spawn_server().await;
    jj_server_lib::util::connect_backend_client(server.url())
        .await
        .expect("direct connection to the test server");
}
