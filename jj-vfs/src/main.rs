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

//! `jj-vfs` binary entrypoint.
//!
//! Intentionally uses a synchronous `main()` (NOT `#[tokio::main]`) so `mount` and `run`
//! invoke `unshare(CLONE_NEWUSER | CLONE_NEWNS)` while strictly single-threaded.

use std::process::ExitCode;

use anyhow::{Context, Result};
use clap::Parser;
use tracing_subscriber::EnvFilter;

use jj_vfs::cli::{Cli, Commands};
use jj_vfs::control::{send_control_request, ControlRequest, WireConflictOverlay};
use jj_vfs::runner::run_vfs_session;

fn main() -> ExitCode {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn"));
    let _ =
        tracing_subscriber::fmt().with_env_filter(filter).with_writer(std::io::stderr).try_init();

    let cli = Cli::parse();
    match dispatch(cli) {
        Ok(code) => ExitCode::from((code & 0xff) as u8),
        Err(err) => {
            eprintln!("jj-vfs error: {err:#}");
            ExitCode::from(1)
        }
    }
}

fn dispatch(cli: Cli) -> Result<i32> {
    match cli.command {
        Commands::Run { mount, cmd } => run_vfs_session(mount, Some(cmd)),
        Commands::Mount(mount) => run_vfs_session(mount, None),
        Commands::Flush { socket, timeout_secs } => run_control_client(
            &socket,
            ControlRequest::Flush { timeout_ms: Some(timeout_secs.saturating_mul(1000)) },
        ),
        Commands::SwapBase { socket, tree_id, commit_id, conflict_overlays_json, clear_dirty } => {
            let conflict_overlays: Vec<WireConflictOverlay> = match conflict_overlays_json {
                Some(path) => {
                    let raw = std::fs::read_to_string(&path).with_context(|| {
                        format!("read conflict overlays JSON {}", path.display())
                    })?;
                    serde_json::from_str(&raw).with_context(|| {
                        format!("parse conflict overlays JSON {}", path.display())
                    })?
                }
                None => Vec::new(),
            };
            run_control_client(
                &socket,
                ControlRequest::SwapBase { tree_id, commit_id, conflict_overlays, clear_dirty },
            )
        }
        Commands::SnapshotDirty { socket } => {
            run_control_client(&socket, ControlRequest::SnapshotDirty)
        }
        Commands::ClearDirty { socket } => run_control_client(&socket, ControlRequest::ClearDirty),
        Commands::Status { socket } => run_control_client(&socket, ControlRequest::Status),
        Commands::Unmount { socket, mountpoint, no_flush, timeout_secs } => {
            if let Some(sock) = socket {
                run_control_client(
                    &sock,
                    ControlRequest::Unmount {
                        flush: Some(!no_flush),
                        timeout_ms: Some(timeout_secs.saturating_mul(1000)),
                    },
                )
            } else if let Some(mnt) = mountpoint {
                jj_vfs::userns::unmount_fuse(&mnt)?;
                Ok(0)
            } else {
                anyhow::bail!("jj-vfs unmount requires --socket <PATH> or <MOUNTPOINT>");
            }
        }
    }
}

fn run_control_client(socket: &std::path::Path, req: ControlRequest) -> Result<i32> {
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
    let resp = rt.block_on(send_control_request(socket, &req))?;
    println!("{}", serde_json::to_string_pretty(&resp)?);
    if resp.ok {
        Ok(0)
    } else {
        Ok(1)
    }
}
