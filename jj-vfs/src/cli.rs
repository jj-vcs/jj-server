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

//! CLI argument definitions for `jj-vfs`.

use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};

#[derive(Debug, Parser)]
#[command(
    name = "jj-vfs",
    version,
    about = "Zero-copy in-sandbox pure-Rust FUSE virtual filesystem for jj-server"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Enter an unprivileged user+mount namespace, mount `/workspace` via FUSE, execute `<CMD>`,
    /// flush the write journal on exit, and cleanly unmount.
    Run {
        #[command(flatten)]
        mount: MountArgs,

        /// Command and arguments to execute inside the mounted namespace.
        #[arg(last = true, required = true)]
        cmd: Vec<String>,
    },

    /// Mount the FUSE workspace and run until `jj-vfs unmount` or SIGTERM/SIGINT.
    Mount(MountArgs),

    /// Flush all pending write-journal mutations to `jj-server` via `Workspaces::WriteChanges`.
    Flush {
        /// Path to the running `jj-vfs` control Unix socket.
        #[arg(long, env = "JJ_SERVER_VFS_SOCKET")]
        socket: PathBuf,

        /// Maximum seconds to wait for flush completion.
        #[arg(long = "timeout-secs", default_value_t = 30)]
        timeout_secs: u64,
    },

    /// Atomically swap the read-only base tree/commit without rewriting or pre-fetching files.
    SwapBase {
        /// Path to the running `jj-vfs` control Unix socket.
        #[arg(long, env = "JJ_SERVER_VFS_SOCKET")]
        socket: PathBuf,

        /// New base Git tree hex digest.
        #[arg(long = "tree")]
        tree_id: String,

        /// Optional new base commit hex digest.
        #[arg(long = "commit")]
        commit_id: Option<String>,

        /// Optional path to a JSON file containing read-only conflict overlay entries.
        #[arg(long = "conflict-overlays-json")]
        conflict_overlays_json: Option<PathBuf>,

        /// Atomically clear all non-`.jj` dirty overlay files, dirs, and whiteouts before
        /// switching base tree.
        #[arg(long = "clear-dirty", default_value_t = false)]
        clear_dirty: bool,
    },

    /// Snapshot all non-`.jj` dirty overlay entries from a running `jj-vfs` daemon.
    SnapshotDirty {
        /// Path to the running `jj-vfs` control Unix socket.
        #[arg(long, env = "JJ_SERVER_VFS_SOCKET")]
        socket: PathBuf,
    },

    /// Atomically clear all non-`.jj` dirty overlay entries/whiteouts without changing base tree.
    ClearDirty {
        /// Path to the running `jj-vfs` control Unix socket.
        #[arg(long, env = "JJ_SERVER_VFS_SOCKET")]
        socket: PathBuf,
    },

    /// Print JSON status and metrics from a running `jj-vfs` daemon.
    Status {
        /// Path to the running `jj-vfs` control Unix socket.
        #[arg(long, env = "JJ_SERVER_VFS_SOCKET")]
        socket: PathBuf,
    },

    /// Flush pending mutations (unless `--no-flush`) and cleanly unmount + stop the daemon.
    Unmount {
        /// Path to the running `jj-vfs` control Unix socket.
        #[arg(long, env = "JJ_SERVER_VFS_SOCKET")]
        socket: Option<PathBuf>,

        /// Optional positional mountpoint path when invoked as `jj-vfs unmount <MOUNTPOINT>`.
        #[arg(value_name = "MOUNTPOINT")]
        mountpoint: Option<PathBuf>,

        /// Skip flushing pending journal mutations before unmounting.
        #[arg(long = "no-flush", default_value_t = false)]
        no_flush: bool,

        /// Maximum seconds to wait for pre-unmount flush.
        #[arg(long = "timeout-secs", default_value_t = 30)]
        timeout_secs: u64,
    },
}

#[derive(Debug, Clone, Args)]
pub struct MountArgs {
    /// Directory where the FUSE virtual workspace will be mounted.
    #[arg(long)]
    pub mountpoint: Option<PathBuf>,

    /// Optional positional mountpoint directory (used by `demo-init` as `jj-vfs mount ...
    /// <DIR>`).
    #[arg(value_name = "MOUNTPOINT")]
    pub mountpoint_pos: Option<PathBuf>,

    /// Upstream `jj-server` gRPC endpoint URL.
    #[arg(long, env = "JJ_SERVER_URL")]
    pub server: String,

    /// jj-server project identifier.
    #[arg(long, env = "JJ_SERVER_PROJECT")]
    pub project: String,

    /// Repository identifier within the project (required if `--workspace-id` is omitted).
    #[arg(long, env = "JJ_SERVER_REPO", default_value = "")]
    pub repo: String,

    /// Existing workspace ID (`<repo>/<name>`). When omitted, `jj-vfs` calls `OpenWorkspace`.
    #[arg(long = "workspace-id", env = "JJ_SERVER_WORKSPACE_ID")]
    pub workspace_id: Option<String>,

    /// Workspace name used when auto-opening a workspace via `OpenWorkspace`.
    #[arg(long = "workspace-name", default_value = "default")]
    pub workspace_name: String,

    /// Base Git tree hex ID for zero-copy read-only views (defaults to empty tree or
    /// `OpenWorkspace` tree).
    #[arg(long = "base-tree", default_value = "")]
    pub base_tree: String,

    /// Base Git commit hex ID (used for `OpenWorkspace` or metadata tracking).
    #[arg(long = "base-commit", alias = "base", default_value = "")]
    pub base_commit: String,

    /// Local writable upper directory outside the mountpoint (defaults to `<state-dir>/upper`).
    #[arg(long = "upper-dir")]
    pub upper_dir: Option<PathBuf>,

    /// Local state directory outside the mountpoint for journal, blob cache, and socket.
    #[arg(long = "state-dir")]
    pub state_dir: Option<PathBuf>,

    /// Unix domain socket path for `flush`/`swap-base`/`status`/`unmount` control commands.
    #[arg(long = "control-socket", env = "JJ_SERVER_VFS_SOCKET")]
    pub control_socket: Option<PathBuf>,

    /// Optional per-node `jj-cache` Unix domain socket path for `ReadTree`/`ReadBlob`.
    #[arg(long = "cache-socket", env = "JJ_SERVER_CACHE_SOCKET")]
    pub cache_socket: Option<PathBuf>,

    /// Optional Bearer token file path (falls back to `JJ_SERVER_TOKEN_FILE`,
    /// `JJ_SERVER_ACTOR_TOKEN`, or ATE trust bundle).
    #[arg(long = "token-file", env = "JJ_SERVER_TOKEN_FILE")]
    pub token_file: Option<PathBuf>,

    /// Optional atomic JSON readiness marker file written once `FUSE_INIT` + control socket are
    /// ready.
    #[arg(long = "ready-file")]
    pub ready_file: Option<PathBuf>,

    /// Additional ignore patterns kept local in the upper dir and excluded from the write journal.
    #[arg(long = "ignore", alias = "ignore-patterns", value_delimiter = ',')]
    pub ignore_patterns: Vec<String>,

    /// Disable built-in build-output ignore patterns (`__pycache__/`, `.pytest_cache/`, `bazel-*`,
    /// etc.).
    #[arg(long = "no-default-ignores", default_value_t = false)]
    pub no_default_ignores: bool,

    /// Kernel FUSE entry/attribute cache TTL in seconds (default: 60 on native Linux where
    /// `FUSE_NOTIFY_INVAL_*` is honored, 1 on gVisor where kernel notify is ignored).
    #[arg(long = "ttl-sec")]
    pub ttl_sec: Option<u64>,

    /// Bounded in-memory LRU base blob cache size in bytes (default: 64 MiB).
    #[arg(
        long = "mem-cache-bytes",
        alias = "cache-size-bytes",
        default_value_t = 64 * 1024 * 1024
    )]
    pub mem_cache_bytes: usize,

    /// Background uploader batch coalesce debounce in milliseconds (default: 20).
    #[arg(long = "debounce-ms", default_value_t = 20)]
    pub debounce_ms: u64,

    /// Initial `WriteChanges` applied sequence number when attaching to a pre-existing workspace.
    #[arg(long = "initial-seq", default_value_t = 0)]
    pub initial_seq: i64,

    /// Skip `unshare(CLONE_NEWUSER | CLONE_NEWNS)` (use when caller already holds mount capability
    /// or already entered a user+mount namespace).
    #[arg(long = "no-userns", default_value_t = false)]
    pub no_userns: bool,

    /// FUSEAttr UID/GID reporting mode (`auto`, `outer`, or `inner`).
    /// `auto` uses outer KUID/KGID on gVisor and inner userns UID/GID on native Linux.
    #[arg(long = "attr-id-mode", default_value = "auto")]
    pub attr_id_mode: String,

    /// Skip flushing pending writes automatically when `jj-vfs run` child exits.
    #[arg(long = "no-flush-on-exit", default_value_t = false)]
    pub no_flush_on_exit: bool,

    /// Maximum seconds to wait for pre-exit flush.
    #[arg(long = "flush-timeout-secs", default_value_t = 30)]
    pub flush_timeout_secs: u64,

    /// Enable `jj` client working-copy mode (`JjServerVfsWorkingCopy`): skips
    /// `Workspaces::OpenWorkspace` and disables the background `WriteChanges` uploader, passes
    /// `.jj/` directly through to local `upper_dir/.jj/`, and serves `snapshot_dirty` /
    /// `clear_dirty` / `swap_base(clear_dirty: true)` over the control socket.
    #[arg(long = "jj-client", env = "JJ_SERVER_VFS_JJ_CLIENT", default_value_t = false)]
    pub jj_client: bool,
}

impl MountArgs {
    /// Resolves either `--mountpoint <DIR>` or positional `<MOUNTPOINT>`.
    pub fn effective_mountpoint(&self) -> anyhow::Result<PathBuf> {
        self.mountpoint.clone().or_else(|| self.mountpoint_pos.clone()).ok_or_else(|| {
            anyhow::anyhow!("missing mountpoint (pass --mountpoint <DIR> or positional <DIR>)")
        })
    }

    /// Returns the effective FUSE entry/attribute cache TTL in seconds (60s on native Linux,
    /// 1s on gVisor when `--ttl-sec` is not explicitly specified).
    pub fn effective_ttl_sec(&self, is_gvisor: bool) -> u64 {
        self.ttl_sec.unwrap_or(if is_gvisor { 1 } else { 60 })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_accepts_both_canonical_and_jj_server_init_alias_flags() {
        let cli = Cli::try_parse_from([
            "jj-vfs",
            "mount",
            "--server",
            "http://127.0.0.1:50051",
            "--project",
            "demo",
            "--repo",
            "demo-a1",
            "--base",
            "0123456789abcdef0123456789abcdef01234567",
            "--cache-size-bytes",
            "33554432",
            "--ignore-patterns",
            "dist/,*.log",
            "/workspace",
        ])
        .unwrap();
        match cli.command {
            Commands::Mount(m) => {
                assert_eq!(m.effective_mountpoint().unwrap(), PathBuf::from("/workspace"));
                assert_eq!(m.base_commit, "0123456789abcdef0123456789abcdef01234567");
                assert_eq!(m.mem_cache_bytes, 33_554_432);
                assert_eq!(m.ignore_patterns, vec!["dist/", "*.log"]);
                assert_eq!(m.effective_ttl_sec(false), 60);
                assert_eq!(m.effective_ttl_sec(true), 1);
            }
            _ => panic!("expected Mount"),
        }
    }

    #[test]
    fn cli_swap_base_accepts_optional_conflict_overlays_json() {
        let cli = Cli::try_parse_from([
            "jj-vfs",
            "swap-base",
            "--socket",
            "/tmp/vfs.sock",
            "--tree",
            "0123456789abcdef0123456789abcdef01234567",
            "--commit",
            "fedcba9876543210fedcba9876543210fedcba98",
            "--conflict-overlays-json",
            "/tmp/conflicts.json",
        ])
        .unwrap();
        match cli.command {
            Commands::SwapBase {
                socket,
                tree_id,
                commit_id,
                conflict_overlays_json,
                clear_dirty,
            } => {
                assert_eq!(socket, PathBuf::from("/tmp/vfs.sock"));
                assert_eq!(tree_id, "0123456789abcdef0123456789abcdef01234567");
                assert_eq!(commit_id.as_deref(), Some("fedcba9876543210fedcba9876543210fedcba98"));
                assert_eq!(conflict_overlays_json, Some(PathBuf::from("/tmp/conflicts.json")));
                assert!(!clear_dirty);
            }
            _ => panic!("expected SwapBase"),
        }
    }

    #[test]
    fn cli_accepts_jj_client_and_dirty_control_subcommands() {
        let cli = Cli::try_parse_from([
            "jj-vfs",
            "run",
            "--jj-client",
            "--server",
            "http://127.0.0.1:50051",
            "--project",
            "demo",
            "--repo",
            "demo-a1",
            "--base-commit",
            "0123456789abcdef0123456789abcdef01234567",
            "--mountpoint",
            "/workspace",
            "--",
            "jj",
            "status",
        ])
        .unwrap();
        match cli.command {
            Commands::Run { mount, cmd } => {
                assert!(mount.jj_client);
                assert_eq!(mount.effective_mountpoint().unwrap(), PathBuf::from("/workspace"));
                assert_eq!(cmd, vec!["jj", "status"]);
            }
            _ => panic!("expected Run"),
        }

        let sw = Cli::try_parse_from([
            "jj-vfs",
            "swap-base",
            "--socket",
            "/tmp/vfs.sock",
            "--tree",
            "4b825dc642cb6eb9a060e54bf8d69288fbee4904",
            "--clear-dirty",
        ])
        .unwrap();
        match sw.command {
            Commands::SwapBase { clear_dirty, .. } => assert!(clear_dirty),
            _ => panic!("expected SwapBase"),
        }

        let snap = Cli::try_parse_from(["jj-vfs", "snapshot-dirty", "--socket", "/tmp/vfs.sock"])
            .unwrap();
        assert!(matches!(snap.command, Commands::SnapshotDirty { .. }));

        let clr =
            Cli::try_parse_from(["jj-vfs", "clear-dirty", "--socket", "/tmp/vfs.sock"]).unwrap();
        assert!(matches!(clr.command, Commands::ClearDirty { .. }));
    }
}
