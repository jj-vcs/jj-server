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

use std::env;
use std::fs;
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};

/// Returns an isolated temporary directory outside the crate source tree.
pub fn isolated_temp_root() -> PathBuf {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let base = env::temp_dir();
    let dir = if base.is_absolute() && !base.starts_with(&manifest_dir) {
        base
    } else {
        PathBuf::from("/tmp")
    };
    let _ = fs::create_dir_all(&dir);
    dir
}

/// Allocates an available localhost TCP port.
pub fn free_local_port() -> Result<u16> {
    let listener = TcpListener::bind("127.0.0.1:0").context("bind ephemeral port")?;
    Ok(listener.local_addr()?.port())
}

/// Resolves the compiled real `jj-server` binary path from `JJ_SERVER_BIN`.
///
/// Panics if `JJ_SERVER_BIN` is unset, empty, or does not point to an existing file.
pub fn jj_server_bin() -> PathBuf {
    let raw = env::var("JJ_SERVER_BIN")
        .expect("JJ_SERVER_BIN must be set to the path of a compiled real jj-server binary");
    let trimmed = raw.trim();
    assert!(
        !trimmed.is_empty(),
        "JJ_SERVER_BIN must not be empty; set it to a compiled real jj-server binary"
    );
    let path = PathBuf::from(trimmed);
    assert!(
        path.is_file(),
        "JJ_SERVER_BIN={} does not point to an existing file",
        path.display()
    );
    path
}

/// Running real `jj-server` subprocess guarded by RAII `Drop`.
pub struct RealServerProcess {
    child: Child,
    state_dir: PathBuf,
    pub grpc_addr: String,
    pub grpc_url: String,
    pub admin_addr: String,
    pub admin_url: String,
}

impl RealServerProcess {
    pub fn spawn() -> Result<Self> {
        Self::spawn_with_max_pending(64 * 1024 * 1024)
    }

    pub fn spawn_with_max_pending(max_pending_bytes: i64) -> Result<Self> {
        static NEXT_DIR_ID: AtomicU64 = AtomicU64::new(0);

        let bin = jj_server_bin();
        let grpc_port = free_local_port()?;
        let admin_port = free_local_port()?;
        let grpc_addr = format!("127.0.0.1:{grpc_port}");
        let admin_addr = format!("127.0.0.1:{admin_port}");
        let grpc_url = format!("http://{grpc_addr}");
        let admin_url = format!("http://{admin_addr}");

        let dir_id = NEXT_DIR_ID.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let state_dir = isolated_temp_root().join(format!(
            "real-jj-srv-{}-{nanos}-{dir_id}",
            std::process::id()
        ));
        let index_dir = state_dir.join("index");
        let blob_dir = state_dir.join("blobs");
        fs::create_dir_all(&index_dir)
            .with_context(|| format!("create index dir {}", index_dir.display()))?;
        fs::create_dir_all(&blob_dir)
            .with_context(|| format!("create blob dir {}", blob_dir.display()))?;

        let stderr_path = state_dir.join("jj-server.stderr.log");
        let stderr_file = fs::File::create(&stderr_path)
            .with_context(|| format!("create stderr log {}", stderr_path.display()))?;

        let auth_mode = env::var("JJ_SERVER_AUTH_MODE")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "permissive".to_string());

        let child = Command::new(&bin)
            .args([
                "--host",
                "127.0.0.1",
                "--grpc-port",
                &grpc_port.to_string(),
                "--admin-port",
                &admin_port.to_string(),
                "--store-backend",
                "memory",
                "--blob-store-backend",
                "local",
                "--bazel-enabled=false",
                "--auth-mode",
                &auth_mode,
                "--workspaces-max-pending-bytes",
                &max_pending_bytes.to_string(),
            ])
            .arg("--blob-store-dir")
            .arg(&blob_dir)
            .arg("--index-cache-dir")
            .arg(&index_dir)
            .env_remove("DATABASE_URL")
            .env_remove("STORE_BACKEND")
            .env_remove("JJ_SERVER_STORE")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(stderr_file))
            .spawn()
            .with_context(|| format!("spawn real jj-server {}", bin.display()))?;

        let mut proc = Self {
            child,
            state_dir,
            grpc_addr: grpc_addr.clone(),
            grpc_url,
            admin_addr: admin_addr.clone(),
            admin_url,
        };

        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if TcpStream::connect(&grpc_addr).is_ok() && TcpStream::connect(&admin_addr).is_ok() {
                return Ok(proc);
            }
            if let Ok(Some(code)) = proc.child.try_wait() {
                let err_buf = fs::read_to_string(&stderr_path).unwrap_or_default();
                bail!("real jj-server exited prematurely with {code}: {err_buf}");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let err_buf = fs::read_to_string(&stderr_path).unwrap_or_default();
        bail!("timed out waiting for real jj-server on {grpc_addr}: {err_buf}")
    }
}

impl Drop for RealServerProcess {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = fs::remove_dir_all(&self.state_dir);
    }
}
