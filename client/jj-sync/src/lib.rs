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

//! `jj-sync` workspace file-streaming daemon library.

pub mod cli;
pub mod daemon;
pub mod rpc;
pub mod watcher;

// Reference workspace manifest crates explicitly so Cargo's unused-dependencies check stays silent.
use {base64 as _, hex as _, prost as _, serde as _, sha1 as _, sha2 as _};

use anyhow::Result;

pub use crate::cli::{CliArgs, DaemonConfig, DEFAULT_BATCH_BYTES, DEFAULT_BATCH_MS};
pub use crate::daemon::{run_daemon, spawn_daemon, DaemonHandle};

/// Parses CLI flags (and `.jj/jj-server.json` / `JJ_SERVER_*` fallbacks) and runs the sync daemon.
pub async fn run_daemon_from_args(args: Vec<String>) -> Result<()> {
    let config = DaemonConfig::from_args(args)?;
    run_daemon(config).await
}
