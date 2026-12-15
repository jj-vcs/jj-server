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

use std::io::ErrorKind;
use std::path::Path;

use anyhow::{bail, Context, Result};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use jjserver_proto::jjserver::v1::{ChangeEntry, ChangeKind};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

use crate::tree::apply_changes_to_dir;

/// JSON-serializable mirror of `jjserver.v1.ChangeEntry` sent over `/run/jj-server/sync.sock`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WireChangeEntry {
    pub path: String,
    pub kind: i32,
    #[serde(default)]
    pub content_b64: String,
    #[serde(default)]
    pub symlink_target: String,
    #[serde(default)]
    pub executable: bool,
    #[serde(default)]
    pub seq: i64,
}

impl From<&ChangeEntry> for WireChangeEntry {
    fn from(entry: &ChangeEntry) -> Self {
        Self {
            path: entry.path.clone(),
            kind: entry.kind,
            content_b64: if entry.content.is_empty() {
                String::new()
            } else {
                BASE64.encode(&entry.content)
            },
            symlink_target: entry.symlink_target.clone(),
            executable: entry.executable,
            seq: entry.seq,
        }
    }
}

impl TryFrom<WireChangeEntry> for ChangeEntry {
    type Error = anyhow::Error;

    fn try_from(wire: WireChangeEntry) -> Result<Self> {
        let content = if wire.content_b64.is_empty() {
            Vec::new()
        } else {
            BASE64
                .decode(&wire.content_b64)
                .with_context(|| format!("decode base64 content for {}", wire.path))?
        };
        let _ = ChangeKind::try_from(wire.kind).unwrap_or(ChangeKind::Unspecified);
        Ok(ChangeEntry {
            path: wire.path,
            kind: wire.kind,
            content,
            symlink_target: wire.symlink_target,
            executable: wire.executable,
            seq: wire.seq,
        })
    }
}

/// Request sent by `jj` CLI or test harnesses to `jj-sync` over `/run/jj-server/sync.sock`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum SyncRequest {
    /// Drain pending inotify events, send pending `WriteChanges`, and return highest stored `seq`.
    Flush,
    /// Apply `RunActions` / `Checkout` `ChangeEntry` mutations with echo suppression.
    Apply { changes: Vec<WireChangeEntry> },
    /// Force a full `stat` rescan of `/workspace` against `last_sent_state` and flush diffs.
    Rescan,
    /// Deterministic test hook: discard queued unread inotify events and mark queue overflowed.
    #[cfg(test)]
    SimulateOverflow,
    /// Health check returning current `applied_seq`.
    Ping,
    /// Graceful daemon shutdown.
    Shutdown,
}

/// Response returned by `jj-sync` over `/run/jj-server/sync.sock`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncResponse {
    pub ok: bool,
    #[serde(default)]
    pub seq: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl SyncResponse {
    pub fn ok(seq: i64) -> Self {
        Self {
            ok: true,
            seq,
            error: None,
        }
    }

    pub fn err(msg: impl Into<String>) -> Self {
        Self {
            ok: false,
            seq: 0,
            error: Some(msg.into()),
        }
    }
}

/// Sends one `SyncRequest` over `sock_path` and parses the `SyncResponse`.
pub async fn send_sync_request(sock_path: &Path, req: &SyncRequest) -> Result<SyncResponse> {
    let stream = UnixStream::connect(sock_path)
        .await
        .with_context(|| format!("connect sync socket {}", sock_path.display()))?;
    let (rd, mut wr) = stream.into_split();
    let mut line = serde_json::to_vec(req).context("encode SyncRequest")?;
    line.push(b'\n');
    wr.write_all(&line).await.context("write SyncRequest")?;
    wr.shutdown().await.ok();

    let mut reader = BufReader::new(rd);
    let mut resp_line = String::new();
    let n = reader
        .read_line(&mut resp_line)
        .await
        .context("read SyncResponse")?;
    if n == 0 {
        bail!(
            "sync daemon closed {} without replying",
            sock_path.display()
        );
    }
    let resp: SyncResponse =
        serde_json::from_str(&resp_line).context("decode SyncResponse JSON")?;
    Ok(resp)
}

fn is_socket_absent(err: &std::io::Error) -> bool {
    matches!(
        err.kind(),
        ErrorKind::NotFound | ErrorKind::ConnectionRefused
    )
}

/// Connects to `sock_path` to invoke `flush` if `jj-sync` is running.
/// Returns `Ok(None)` when the socket is absent (e.g. standalone builder or unit test without
/// daemon), `Ok(Some(seq))` when flushed cleanly, or `Err` if `jj-sync` reported a flush
/// failure.
pub async fn flush_if_running(sock_path: &Path) -> Result<Option<i64>> {
    let stream = match UnixStream::connect(sock_path).await {
        Ok(s) => s,
        Err(e) if is_socket_absent(&e) => return Ok(None),
        Err(e) => {
            return Err(e).with_context(|| format!("connect sync socket {}", sock_path.display()))
        }
    };
    let (rd, mut wr) = stream.into_split();
    let mut line = serde_json::to_vec(&SyncRequest::Flush)?;
    line.push(b'\n');
    wr.write_all(&line).await?;
    wr.shutdown().await.ok();

    let mut reader = BufReader::new(rd);
    let mut resp_line = String::new();
    let n = reader.read_line(&mut resp_line).await?;
    if n == 0 {
        bail!("sync daemon closed {} during flush", sock_path.display());
    }
    let resp: SyncResponse = serde_json::from_str(&resp_line)?;
    if !resp.ok {
        bail!(
            "jj-sync flush failed: {}",
            resp.error.unwrap_or_else(|| "unknown error".to_string())
        );
    }
    Ok(Some(resp.seq))
}

/// Applies `ChangeEntry` items returned by `RunActions` or `Checkout` via `jj-sync`
/// (preserving echo suppression and `last_sent_state`) when the daemon socket is active,
/// or directly onto `workspace_root` when no daemon is running.
pub async fn apply_via_sync_or_direct(
    sock_path: &Path,
    workspace_root: &Path,
    changes: &[ChangeEntry],
) -> Result<()> {
    if changes.is_empty() {
        return Ok(());
    }
    match UnixStream::connect(sock_path).await {
        Ok(stream) => {
            let (rd, mut wr) = stream.into_split();
            let wire: Vec<WireChangeEntry> = changes.iter().map(WireChangeEntry::from).collect();
            let mut line = serde_json::to_vec(&SyncRequest::Apply { changes: wire })?;
            line.push(b'\n');
            wr.write_all(&line).await?;
            wr.shutdown().await.ok();

            let mut reader = BufReader::new(rd);
            let mut resp_line = String::new();
            let n = reader.read_line(&mut resp_line).await?;
            if n == 0 {
                bail!("sync daemon closed {} during apply", sock_path.display());
            }
            let resp: SyncResponse = serde_json::from_str(&resp_line)?;
            if !resp.ok {
                bail!(
                    "jj-sync apply failed: {}",
                    resp.error.unwrap_or_else(|| "unknown error".to_string())
                );
            }
            Ok(())
        }
        Err(e) if is_socket_absent(&e) => apply_changes_to_dir(workspace_root, changes),
        Err(e) => Err(e).with_context(|| format!("connect sync socket {}", sock_path.display())),
    }
}

/// Control request wire format matching `jj-vfs`'s Unix domain control socket
/// (`jj-vfs/src/control.rs`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum VfsControlRequest {
    Flush {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timeout_ms: Option<u64>,
    },
    SwapBase {
        tree_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        commit_id: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        conflict_overlays: Vec<WireChangeEntry>,
    },
    Status,
    Unmount {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        flush: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timeout_ms: Option<u64>,
    },
    Ping,
}

/// Control response wire format returned by `jj-vfs`'s Unix domain control socket.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VfsControlResponse {
    pub ok: bool,
    #[serde(default)]
    pub applied_seq: i64,
    #[serde(default)]
    pub pending_paths: usize,
    #[serde(default)]
    pub base_tree_id: Option<String>,
    #[serde(default)]
    pub base_commit_id: Option<String>,
    #[serde(default)]
    pub base_generation: Option<u64>,
    #[serde(default)]
    pub error: Option<String>,
}

/// Sends a single JSON line `VfsControlRequest` to `sock_path` and parses the `VfsControlResponse`.
pub async fn send_vfs_control_request(
    sock_path: &Path,
    req: &VfsControlRequest,
) -> Result<VfsControlResponse> {
    let stream = UnixStream::connect(sock_path)
        .await
        .with_context(|| format!("connect jj-vfs control socket {}", sock_path.display()))?;
    let (rd, mut wr) = stream.into_split();
    let mut line = serde_json::to_vec(req).context("encode VfsControlRequest")?;
    line.push(b'\n');
    wr.write_all(&line)
        .await
        .context("write VfsControlRequest")?;
    wr.flush().await.context("flush VfsControlRequest")?;

    let mut reader = BufReader::new(rd);
    let mut resp_line = String::new();
    let n = reader
        .read_line(&mut resp_line)
        .await
        .context("read VfsControlResponse")?;
    if n == 0 {
        bail!(
            "jj-vfs daemon closed {} without replying",
            sock_path.display()
        );
    }
    serde_json::from_str(resp_line.trim()).context("decode VfsControlResponse JSON")
}

/// Flushes pending write-journal mutations via `jj-vfs` control socket if running.
/// Returns `Ok(None)` when the socket is absent, `Ok(Some(applied_seq))` on success,
/// or `Err` if `jj-vfs` reported a flush failure.
pub async fn vfs_flush_if_running(sock_path: &Path) -> Result<Option<i64>> {
    match send_vfs_control_request(
        sock_path,
        &VfsControlRequest::Flush {
            timeout_ms: Some(30_000),
        },
    )
    .await
    {
        Ok(resp) => {
            if !resp.ok {
                bail!(
                    "jj-vfs flush failed: {}",
                    resp.error.unwrap_or_else(|| "unknown error".to_string())
                );
            }
            Ok(Some(resp.applied_seq))
        }
        Err(err) => {
            if err
                .downcast_ref::<std::io::Error>()
                .is_some_and(is_socket_absent)
            {
                Ok(None)
            } else {
                Err(err)
            }
        }
    }
}

/// Atomically swaps the base tree/commit on a running `jj-vfs` daemon without fetching blobs,
/// optionally installing read-only materialized conflict overlay entries (and clearing any
/// previous conflict overlays when `conflict_overlays` is empty).
/// Returns `Ok(true)` if swapped, `Ok(false)` if socket is absent, or `Err` on failure.
pub async fn vfs_swap_base_if_running(
    sock_path: &Path,
    tree_id: &str,
    commit_id: Option<&str>,
    conflict_overlays: &[ChangeEntry],
) -> Result<bool> {
    let wire_overlays: Vec<WireChangeEntry> = conflict_overlays
        .iter()
        .map(WireChangeEntry::from)
        .collect();
    match send_vfs_control_request(
        sock_path,
        &VfsControlRequest::SwapBase {
            tree_id: tree_id.to_string(),
            commit_id: commit_id
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned),
            conflict_overlays: wire_overlays,
        },
    )
    .await
    {
        Ok(resp) => {
            if !resp.ok {
                bail!(
                    "jj-vfs swap-base failed: {}",
                    resp.error.unwrap_or_else(|| "unknown error".to_string())
                );
            }
            Ok(true)
        }
        Err(err) => {
            if err
                .downcast_ref::<std::io::Error>()
                .is_some_and(is_socket_absent)
            {
                Ok(false)
            } else {
                Err(err)
            }
        }
    }
}

/// Sends an `unmount` request to a running `jj-vfs` daemon over `sock_path`.
pub async fn vfs_unmount(sock_path: &Path, flush: bool, timeout_ms: u64) -> Result<i64> {
    let resp = send_vfs_control_request(
        sock_path,
        &VfsControlRequest::Unmount {
            flush: Some(flush),
            timeout_ms: Some(timeout_ms),
        },
    )
    .await?;
    if !resp.ok {
        bail!(
            "jj-vfs unmount failed: {}",
            resp.error.unwrap_or_else(|| "unknown error".to_string())
        );
    }
    Ok(resp.applied_seq)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vfs_swap_base_request_is_backward_compatible_and_round_trips_conflict_overlays() {
        // Legacy callers omit `conflict_overlays`.
        let legacy_json = r#"{"op":"swap_base","tree_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","commit_id":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}"#;
        let parsed: VfsControlRequest = serde_json::from_str(legacy_json).unwrap();
        match parsed {
            VfsControlRequest::SwapBase {
                tree_id,
                commit_id,
                conflict_overlays,
            } => {
                assert_eq!(tree_id, "a".repeat(40));
                assert_eq!(
                    commit_id.as_deref(),
                    Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
                );
                assert!(conflict_overlays.is_empty());
            }
            other => panic!("expected SwapBase, got {other:?}"),
        }

        // Empty `conflict_overlays` is omitted on the wire.
        let clean_req = VfsControlRequest::SwapBase {
            tree_id: "a".repeat(40),
            commit_id: Some("b".repeat(40)),
            conflict_overlays: Vec::new(),
        };
        let clean_json = serde_json::to_string(&clean_req).unwrap();
        assert!(
            !clean_json.contains("conflict_overlays"),
            "empty conflict_overlays should be omitted: {clean_json}"
        );

        // Conflicted swap-base round-trips materialized conflict markers + executable flag.
        let markers = b"<<<<<<< Conflict 1 of 1\n%%%%%%% Changes from base\n-base\n+side1\n+++++++ side2\nside2\n>>>>>>> Conflict 1 of 1 ends\n";
        let entry = ChangeEntry {
            path: "src/conflict.sh".to_string(),
            kind: ChangeKind::Executable as i32,
            content: markers.to_vec(),
            symlink_target: String::new(),
            executable: true,
            seq: 0,
        };
        let conflicted_req = VfsControlRequest::SwapBase {
            tree_id: "c".repeat(40),
            commit_id: Some("d".repeat(40)),
            conflict_overlays: vec![WireChangeEntry::from(&entry)],
        };
        let wire_json = serde_json::to_string(&conflicted_req).unwrap();
        let decoded: VfsControlRequest = serde_json::from_str(&wire_json).unwrap();
        match decoded {
            VfsControlRequest::SwapBase {
                tree_id,
                commit_id,
                conflict_overlays,
            } => {
                assert_eq!(tree_id, "c".repeat(40));
                assert_eq!(
                    commit_id.as_deref(),
                    Some("dddddddddddddddddddddddddddddddddddddddd")
                );
                assert_eq!(conflict_overlays.len(), 1);
                let round_tripped = ChangeEntry::try_from(conflict_overlays[0].clone()).unwrap();
                assert_eq!(round_tripped.path, "src/conflict.sh");
                assert_eq!(round_tripped.kind, ChangeKind::Executable as i32);
                assert!(round_tripped.executable);
                assert_eq!(round_tripped.content, markers);
            }
            other => panic!("expected SwapBase, got {other:?}"),
        }
    }

    #[test]
    fn simulate_overflow_variant_exists_only_in_cfg_test() {
        let wire = serde_json::to_string(&SyncRequest::SimulateOverflow).unwrap();
        assert_eq!(wire, r#"{"op":"simulate_overflow"}"#);
        let decoded: SyncRequest = serde_json::from_str(&wire).unwrap();
        assert!(matches!(decoded, SyncRequest::SimulateOverflow));
    }
}
