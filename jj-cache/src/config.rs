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

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;

/// Default Tier-1 in-memory LRU cache cap (512 MiB).
pub const DEFAULT_MEM_CACHE_BYTES: usize = 512 * 1024 * 1024;
/// Default Tier-2 local-disk content-addressed cache cap (4 GiB).
pub const DEFAULT_DISK_CACHE_BYTES: u64 = 4 * 1024 * 1024 * 1024;
/// Default bounded TTL for verified `(token_hash, project_id)` read grants (5s).
pub const DEFAULT_AUTH_CACHE_TTL_SECS: u64 = 5;

#[derive(Parser, Clone, Debug)]
#[command(
    name = "jj-cache",
    about = "Per-node shared host cache daemon for jj-server ReadTree and ReadBlob lazy-read RPCs"
)]
pub struct CacheConfig {
    /// Upstream jj-server gRPC endpoint (e.g. `http://jj-server.jj-server-system.svc.cluster.local:50051`).
    #[arg(
        long,
        env = "JJ_CACHE_UPSTREAM",
        default_value = "http://jj-server.jj-server-system.svc.cluster.local:50051"
    )]
    pub upstream: String,

    /// Local Unix domain socket path where jj-cache serves gRPC ReadTree/ReadBlob proxy requests.
    #[arg(long, env = "JJ_CACHE_SOCKET", default_value = "/run/jj-cache/jj-cache.sock")]
    pub socket: PathBuf,

    /// Optional octal permissions applied to the Unix socket (e.g. 0666 so sandboxed actors can
    /// connect).
    #[arg(long, env = "JJ_CACHE_SOCKET_MODE", default_value = "0666")]
    pub socket_mode: String,

    /// Optional localhost/TCP gRPC listen address in addition to the Unix domain socket.
    #[arg(long, env = "JJ_CACHE_LISTEN")]
    pub listen: Option<SocketAddr>,

    /// Optional HTTP `/healthz` and `/statz` listen address (e.g. `127.0.0.1:50062`).
    #[arg(long, env = "JJ_CACHE_METRICS_LISTEN")]
    pub metrics_listen: Option<SocketAddr>,

    /// Tier-1 in-memory LRU cache capacity in bytes.
    #[arg(long, env = "JJ_CACHE_MEM_BYTES", default_value_t = DEFAULT_MEM_CACHE_BYTES)]
    pub mem_cache_bytes: usize,

    /// Tier-2 local-disk content-addressed cache root directory.
    #[arg(long, env = "JJ_CACHE_DISK_DIR", default_value = "/var/cache/jj-cache")]
    pub disk_cache_dir: PathBuf,

    /// Tier-2 local-disk cache maximum capacity in bytes.
    #[arg(long, env = "JJ_CACHE_DISK_BYTES", default_value_t = DEFAULT_DISK_CACHE_BYTES)]
    pub disk_cache_bytes: u64,

    /// Bounded TTL in seconds for verified `(token_hash, project_id)` access grants
    /// (capped downward by JWT `exp`; set to `0` to verify live with `jj-server` on every cache
    /// hit).
    #[arg(
        long,
        env = "JJ_CACHE_AUTH_CACHE_TTL_SECS",
        default_value_t = DEFAULT_AUTH_CACHE_TTL_SECS
    )]
    pub auth_cache_ttl_secs: u64,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            upstream: "http://127.0.0.1:50051".to_string(),
            socket: PathBuf::from("/tmp/jj-cache.sock"),
            socket_mode: "0666".to_string(),
            listen: None,
            metrics_listen: None,
            mem_cache_bytes: DEFAULT_MEM_CACHE_BYTES,
            disk_cache_dir: PathBuf::from("/tmp/jj-cache-disk"),
            disk_cache_bytes: DEFAULT_DISK_CACHE_BYTES,
            auth_cache_ttl_secs: DEFAULT_AUTH_CACHE_TTL_SECS,
        }
    }
}

impl CacheConfig {
    pub fn auth_cache_ttl(&self) -> Duration {
        Duration::from_secs(self.auth_cache_ttl_secs)
    }

    pub fn parsed_socket_mode(&self) -> Option<u32> {
        let trimmed = self.socket_mode.trim().trim_start_matches("0o");
        u32::from_str_radix(trimmed, 8).ok()
    }
}
