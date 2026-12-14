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

#![cfg(unix)]

use std::os::unix::fs::DirBuilderExt as _;
use std::process::Command;
use std::time::Duration;
use std::time::Instant;

/// A SIGTERM sent as soon as `daemon.json` appears shuts the daemon down cleanly: it exits 0
/// and removes its socket and discovery file. Repeated, because the window is short.
#[test]
fn test_daemon_exits_cleanly_on_sigterm_right_after_start() {
    for _ in 0..30 {
        let tmp = tempfile::tempdir().unwrap();
        // The daemon refuses a state directory that is not 0700.
        let dir = tmp.path().join("state");
        std::fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        let socket = dir.join("daemon.sock");
        let info = dir.join("daemon.json");
        let mut child = Command::new(env!("CARGO_BIN_EXE_jj-server-daemon"))
            .arg("--state-dir")
            .arg(&dir)
            .arg("--socket")
            .arg(&socket)
            .arg("--cache-dir")
            .arg(tmp.path().join("cache"))
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !info.exists() {
            if let Some(status) = child.try_wait().unwrap() {
                panic!("daemon exited before writing daemon.json: {status}");
            }
            assert!(Instant::now() < deadline, "daemon.json never appeared");
            std::thread::sleep(Duration::from_micros(200));
        }
        let kill = Command::new("kill")
            .args(["-TERM", &child.id().to_string()])
            .status()
            .unwrap();
        assert!(kill.success());
        let status = child.wait().unwrap();
        assert!(
            status.success(),
            "daemon died instead of shutting down: {status}"
        );
        assert!(!info.exists(), "daemon.json left behind");
        assert!(!socket.exists(), "socket left behind");
    }
}
