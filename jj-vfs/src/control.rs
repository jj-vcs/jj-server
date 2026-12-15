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

//! Unix domain socket control plane for `jj-vfs` (`flush`, `swap-base`, `snapshot-dirty`,
//! `clear-dirty`, `status`, `unmount`, `ping`).

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use jjserver_proto::jjserver::v1::{ChangeEntry, ChangeKind};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{watch, Notify};
use tracing::{debug, warn};

use crate::fuse_loop::FuseSender;
use crate::journal::JournalSnapshot;
use crate::overlay::{
    normalize_overlay_rel_path, ConflictOverlayEntry, ConflictOverlayKind, OverlayStatsSnapshot,
    VfsOverlay,
};
pub use crate::overlay::{DirtyEntryKind, WireDirtyEntry};
use crate::rpc::RpcMetricsSnapshot;

const B64_ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Encodes arbitrary bytes into standard padded RFC 4648 base64.
pub fn encode_base64(input: &[u8]) -> String {
    if input.is_empty() {
        return String::new();
    }
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    let (chunks, rem) = input.as_chunks::<3>();
    for chunk in chunks {
        let n = ((chunk[0] as u32) << 16) | ((chunk[1] as u32) << 8) | (chunk[2] as u32);
        out.push(B64_ALPHABET[((n >> 18) & 0x3f) as usize] as char);
        out.push(B64_ALPHABET[((n >> 12) & 0x3f) as usize] as char);
        out.push(B64_ALPHABET[((n >> 6) & 0x3f) as usize] as char);
        out.push(B64_ALPHABET[(n & 0x3f) as usize] as char);
    }
    match rem {
        [a] => {
            let n = (*a as u32) << 16;
            out.push(B64_ALPHABET[((n >> 18) & 0x3f) as usize] as char);
            out.push(B64_ALPHABET[((n >> 12) & 0x3f) as usize] as char);
            out.push('=');
            out.push('=');
        }
        [a, b] => {
            let n = ((*a as u32) << 16) | ((*b as u32) << 8);
            out.push(B64_ALPHABET[((n >> 18) & 0x3f) as usize] as char);
            out.push(B64_ALPHABET[((n >> 12) & 0x3f) as usize] as char);
            out.push(B64_ALPHABET[((n >> 6) & 0x3f) as usize] as char);
            out.push('=');
        }
        _ => {}
    }
    out
}

/// Strictly decodes standard padded RFC 4648 base64 bytes.
pub fn decode_base64(input: &str) -> Result<Vec<u8>> {
    let bytes: Vec<u8> = input.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    if !bytes.len().is_multiple_of(4) {
        bail!("invalid base64 length {}", bytes.len());
    }
    let decode_sextet = |b: u8| -> Result<u8> {
        match b {
            b'A'..=b'Z' => Ok(b - b'A'),
            b'a'..=b'z' => Ok(b - b'a' + 26),
            b'0'..=b'9' => Ok(b - b'0' + 52),
            b'+' => Ok(62),
            b'/' => Ok(63),
            _ => bail!("invalid base64 byte 0x{b:02x}"),
        }
    };
    let mut out = Vec::with_capacity((bytes.len() / 4) * 3);
    for (idx, chunk) in bytes.as_chunks::<4>().0.iter().enumerate() {
        let is_last = (idx + 1) * 4 == bytes.len();
        if chunk[0] == b'=' || chunk[1] == b'=' {
            bail!("invalid base64 padding position");
        }
        let a = decode_sextet(chunk[0])?;
        let b = decode_sextet(chunk[1])?;
        match (chunk[2], chunk[3]) {
            (b'=', b'=') => {
                if !is_last {
                    bail!("base64 padding before end of input");
                }
                out.push((a << 2) | (b >> 4));
            }
            (c_byte, b'=') => {
                if !is_last {
                    bail!("base64 padding before end of input");
                }
                let c = decode_sextet(c_byte)?;
                out.push((a << 2) | (b >> 4));
                out.push((b << 4) | (c >> 2));
            }
            (b'=', _) => {
                bail!("invalid base64 padding sequence");
            }
            (c_byte, d_byte) => {
                let c = decode_sextet(c_byte)?;
                let d = decode_sextet(d_byte)?;
                out.push((a << 2) | (b >> 4));
                out.push((b << 4) | (c >> 2));
                out.push((c << 6) | d);
            }
        }
    }
    Ok(out)
}

fn default_overlay_kind() -> i32 {
    ChangeKind::File as i32
}

/// Wire-level representation of a read-only materialized conflict overlay entry sent in
/// `ControlRequest::SwapBase.conflict_overlays`. Matches `jj_client_common::ipc::WireChangeEntry`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WireConflictOverlay {
    pub path: String,
    #[serde(default = "default_overlay_kind")]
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

impl WireConflictOverlay {
    pub fn from_change_entry(entry: &ChangeEntry) -> Self {
        Self {
            path: entry.path.clone(),
            kind: entry.kind,
            content_b64: encode_base64(&entry.content),
            symlink_target: entry.symlink_target.clone(),
            executable: entry.executable,
            seq: entry.seq,
        }
    }

    pub fn into_overlay_entry(self) -> Result<ConflictOverlayEntry> {
        let path = normalize_overlay_rel_path(&self.path)?;
        let kind_enum = ChangeKind::try_from(self.kind).unwrap_or(ChangeKind::Unspecified);
        let kind = match kind_enum {
            ChangeKind::Delete => ConflictOverlayKind::Delete,
            ChangeKind::Symlink => ConflictOverlayKind::Symlink {
                target: self.symlink_target,
            },
            ChangeKind::Executable => {
                let bytes = decode_base64(&self.content_b64)
                    .with_context(|| format!("decode base64 content for {path:?}"))?;
                ConflictOverlayKind::File {
                    data: Arc::new(bytes),
                    executable: true,
                }
            }
            ChangeKind::File | ChangeKind::Unspecified => {
                let bytes = decode_base64(&self.content_b64)
                    .with_context(|| format!("decode base64 content for {path:?}"))?;
                ConflictOverlayKind::File {
                    data: Arc::new(bytes),
                    executable: self.executable,
                }
            }
        };
        Ok(ConflictOverlayEntry { path, kind })
    }
}

fn is_false(v: &bool) -> bool {
    !*v
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum ControlRequest {
    Flush {
        #[serde(default)]
        timeout_ms: Option<u64>,
    },
    SwapBase {
        tree_id: String,
        #[serde(default)]
        commit_id: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        conflict_overlays: Vec<WireConflictOverlay>,
        #[serde(default, skip_serializing_if = "is_false")]
        clear_dirty: bool,
    },
    SnapshotDirty,
    ClearDirty,
    Status,
    Unmount {
        #[serde(default)]
        flush: Option<bool>,
        #[serde(default)]
        timeout_ms: Option<u64>,
    },
    Ping,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ControlResponse {
    pub ok: bool,
    #[serde(default)]
    pub applied_seq: i64,
    #[serde(default)]
    pub pending_paths: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_tree_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_commit_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dirty_entries: Option<Vec<WireDirtyEntry>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl ControlResponse {
    pub fn err(msg: impl Into<String>) -> Self {
        Self {
            ok: false,
            applied_seq: 0,
            pending_paths: 0,
            base_tree_id: None,
            base_commit_id: None,
            base_generation: None,
            dirty_entries: None,
            status: None,
            error: Some(msg.into()),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct VfsStatusPayload {
    pub mounted: bool,
    pub jj_client: bool,
    pub mountpoint: String,
    pub project_id: String,
    pub repo_id: String,
    pub workspace_id: String,
    pub control_socket: String,
    pub overlay: OverlayStatsSnapshot,
    pub journal: JournalSnapshot,
    pub rpc: RpcMetricsSnapshot,
}

pub struct ControlContext {
    pub mountpoint: PathBuf,
    pub project_id: String,
    pub repo_id: String,
    pub workspace_id: String,
    pub control_socket: PathBuf,
    pub overlay: Arc<VfsOverlay>,
    pub fuse_sender: FuseSender,
    pub unmount_notify: Arc<Notify>,
}

/// Starts the Unix domain socket control server and serves requests until `shutdown_rx` turns true.
pub async fn run_control_server(
    ctx: Arc<ControlContext>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    if let Some(parent) = ctx.control_socket.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("create control socket dir {}", parent.display()))?;
    }
    if ctx.control_socket.exists() {
        let _ = fs::remove_file(&ctx.control_socket);
    }
    let listener = UnixListener::bind(&ctx.control_socket)
        .with_context(|| format!("bind control socket {}", ctx.control_socket.display()))?;

    loop {
        tokio::select! {
            accept_res = listener.accept() => {
                match accept_res {
                    Ok((stream, _)) => {
                        let ctx_c = ctx.clone();
                        tokio::spawn(async move {
                            if let Err(e) = handle_client(stream, ctx_c).await {
                                debug!(error = %e, "control socket client error");
                            }
                        });
                    }
                    Err(e) => {
                        warn!(error = %e, "control socket accept failed");
                    }
                }
            }
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
        }
    }

    let _ = fs::remove_file(&ctx.control_socket);
    Ok(())
}

async fn handle_client(stream: UnixStream, ctx: Arc<ControlContext>) -> Result<()> {
    let (rd, mut wr) = stream.into_split();
    let mut reader = BufReader::new(rd);
    let mut line = String::new();
    let n = reader.read_line(&mut line).await?;
    if n == 0 {
        return Ok(());
    }

    let resp = match serde_json::from_str::<ControlRequest>(line.trim()) {
        Ok(req) => execute_request(req, &ctx).await,
        Err(e) => ControlResponse::err(format!("invalid control request JSON: {e}")),
    };

    let mut out = serde_json::to_vec(&resp)?;
    out.push(b'\n');
    wr.write_all(&out).await?;
    wr.flush().await?;
    Ok(())
}

async fn execute_request(req: ControlRequest, ctx: &ControlContext) -> ControlResponse {
    match req {
        ControlRequest::Ping => {
            let snap = ctx.overlay.journal().snapshot();
            ControlResponse {
                ok: true,
                applied_seq: snap.applied_seq,
                pending_paths: snap.pending_paths,
                base_tree_id: None,
                base_commit_id: None,
                base_generation: None,
                dirty_entries: None,
                status: None,
                error: None,
            }
        }
        ControlRequest::Flush { timeout_ms } => {
            if ctx.overlay.is_jj_client() {
                let snap = ctx.overlay.journal().snapshot();
                return ControlResponse {
                    ok: true,
                    applied_seq: snap.applied_seq,
                    pending_paths: snap.pending_paths,
                    base_tree_id: None,
                    base_commit_id: None,
                    base_generation: None,
                    dirty_entries: None,
                    status: None,
                    error: None,
                };
            }
            let timeout = Duration::from_millis(timeout_ms.unwrap_or(30_000));
            match ctx.overlay.journal().flush(timeout).await {
                Ok(applied_seq) => {
                    let snap = ctx.overlay.journal().snapshot();
                    ControlResponse {
                        ok: true,
                        applied_seq,
                        pending_paths: snap.pending_paths,
                        base_tree_id: None,
                        base_commit_id: None,
                        base_generation: None,
                        dirty_entries: None,
                        status: None,
                        error: None,
                    }
                }
                Err(e) => ControlResponse::err(e.to_string()),
            }
        }
        ControlRequest::SnapshotDirty => match ctx.overlay.snapshot_dirty() {
            Ok(snap) => {
                let jsnap = ctx.overlay.journal().snapshot();
                ControlResponse {
                    ok: true,
                    applied_seq: jsnap.applied_seq,
                    pending_paths: jsnap.pending_paths,
                    base_tree_id: Some(snap.base_tree_id),
                    base_commit_id: Some(snap.base_commit_id),
                    base_generation: Some(snap.base_generation),
                    dirty_entries: Some(snap.dirty_entries),
                    status: None,
                    error: None,
                }
            }
            Err(e) => ControlResponse::err(format!("snapshot_dirty failed: {e}")),
        },
        ControlRequest::ClearDirty => {
            let (base_gen, inval_packets) = ctx.overlay.clear_dirty();
            ctx.fuse_sender.send_notify_packets(&inval_packets);
            let st = ctx.overlay.stats();
            let jsnap = ctx.overlay.journal().snapshot();
            ControlResponse {
                ok: true,
                applied_seq: jsnap.applied_seq,
                pending_paths: jsnap.pending_paths,
                base_tree_id: Some(st.base_tree_id),
                base_commit_id: Some(st.base_commit_id),
                base_generation: Some(base_gen),
                dirty_entries: None,
                status: None,
                error: None,
            }
        }
        ControlRequest::SwapBase {
            tree_id,
            commit_id,
            conflict_overlays,
            clear_dirty,
        } => {
            let mut decoded = Vec::with_capacity(conflict_overlays.len());
            for wire in conflict_overlays {
                match wire.into_overlay_entry() {
                    Ok(entry) => decoded.push(entry),
                    Err(e) => {
                        return ControlResponse::err(format!("invalid conflict overlay: {e}"))
                    }
                }
            }
            let (base_gen, inval_packets) =
                ctx.overlay
                    .swap_base_with_options(tree_id, commit_id, decoded, clear_dirty);
            ctx.fuse_sender.send_notify_packets(&inval_packets);
            let st = ctx.overlay.stats();
            let jsnap = ctx.overlay.journal().snapshot();
            ControlResponse {
                ok: true,
                applied_seq: jsnap.applied_seq,
                pending_paths: jsnap.pending_paths,
                base_tree_id: Some(st.base_tree_id),
                base_commit_id: Some(st.base_commit_id),
                base_generation: Some(base_gen),
                dirty_entries: None,
                status: None,
                error: None,
            }
        }
        ControlRequest::Status => {
            let ov = ctx.overlay.stats();
            let jsnap = ctx.overlay.journal().snapshot();
            let rpc = ctx.overlay.remote().metrics();
            let payload = VfsStatusPayload {
                mounted: true,
                jj_client: ctx.overlay.is_jj_client(),
                mountpoint: ctx.mountpoint.to_string_lossy().into_owned(),
                project_id: ctx.project_id.clone(),
                repo_id: ctx.repo_id.clone(),
                workspace_id: ctx.workspace_id.clone(),
                control_socket: ctx.control_socket.to_string_lossy().into_owned(),
                overlay: ov.clone(),
                journal: jsnap.clone(),
                rpc,
            };
            ControlResponse {
                ok: true,
                applied_seq: jsnap.applied_seq,
                pending_paths: jsnap.pending_paths,
                base_tree_id: Some(ov.base_tree_id),
                base_commit_id: Some(ov.base_commit_id),
                base_generation: Some(ov.base_generation),
                dirty_entries: None,
                status: serde_json::to_value(payload).ok(),
                error: None,
            }
        }
        ControlRequest::Unmount { flush, timeout_ms } => {
            let should_flush = flush.unwrap_or(true) && !ctx.overlay.is_jj_client();
            if should_flush {
                let timeout = Duration::from_millis(timeout_ms.unwrap_or(30_000));
                if let Err(e) = ctx.overlay.journal().flush(timeout).await {
                    return ControlResponse::err(format!("pre-unmount flush failed: {e}"));
                }
            }
            let snap = ctx.overlay.journal().snapshot();
            ctx.unmount_notify.notify_waiters();
            ControlResponse {
                ok: true,
                applied_seq: snap.applied_seq,
                pending_paths: snap.pending_paths,
                base_tree_id: None,
                base_commit_id: None,
                base_generation: None,
                dirty_entries: None,
                status: None,
                error: None,
            }
        }
    }
}

/// Sends one control command over `socket_path` and parses the JSON response.
pub async fn send_control_request(
    socket_path: &Path,
    req: &ControlRequest,
) -> Result<ControlResponse> {
    let stream = UnixStream::connect(socket_path)
        .await
        .with_context(|| format!("connect jj-vfs control socket {}", socket_path.display()))?;
    let (rd, mut wr) = stream.into_split();
    let mut line = serde_json::to_vec(req).context("encode ControlRequest")?;
    line.push(b'\n');
    wr.write_all(&line).await.context("write ControlRequest")?;
    wr.flush().await.context("flush ControlRequest")?;

    let mut reader = BufReader::new(rd);
    let mut resp_line = String::new();
    let n = reader
        .read_line(&mut resp_line)
        .await
        .context("read ControlResponse")?;
    if n == 0 {
        anyhow::bail!("jj-vfs control socket closed without response");
    }
    serde_json::from_str(resp_line.trim()).context("decode ControlResponse")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_codec_round_trips_and_rejects_invalid_inputs() {
        for case in [
            &b""[..],
            &b"f"[..],
            &b"fo"[..],
            &b"foo"[..],
            &b"foob"[..],
            &b"fooba"[..],
            &b"foobar"[..],
            b"<<<<<<< Conflict 1 of 1\n%%%%%%%\n-a\n+b\n+++++++\nc\n>>>>>>> Conflict 1 of 1 ends\n",
        ] {
            let enc = encode_base64(case);
            let dec = decode_base64(&enc).unwrap();
            assert_eq!(dec.as_slice(), case);
        }
        let all_bytes: Vec<u8> = (0u8..=255).collect();
        assert_eq!(
            decode_base64(&encode_base64(&all_bytes)).unwrap(),
            all_bytes
        );

        assert_eq!(encode_base64(b"f"), "Zg==");
        assert_eq!(encode_base64(b"fo"), "Zm8=");
        assert_eq!(encode_base64(b"foo"), "Zm9v");

        for bad in ["abc", "===a", "Zg=a", "Z===", "Zg==Zg==", "Zg!!"] {
            assert!(
                decode_base64(bad).is_err(),
                "expected base64 error for {bad:?}"
            );
        }
    }

    #[test]
    fn swap_base_control_request_parses_legacy_and_conflict_overlay_payloads() {
        let legacy = r#"{"op":"swap_base","tree_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","commit_id":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}"#;
        let parsed: ControlRequest = serde_json::from_str(legacy).unwrap();
        match parsed {
            ControlRequest::SwapBase {
                tree_id,
                commit_id,
                conflict_overlays,
                clear_dirty,
            } => {
                assert_eq!(tree_id, "a".repeat(40));
                assert_eq!(
                    commit_id.as_deref(),
                    Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
                );
                assert!(conflict_overlays.is_empty());
                assert!(!clear_dirty);
            }
            other => panic!("expected SwapBase, got {other:?}"),
        }

        let clear_swap = r#"{"op":"swap_base","tree_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","clear_dirty":true}"#;
        let parsed_clear: ControlRequest = serde_json::from_str(clear_swap).unwrap();
        match parsed_clear {
            ControlRequest::SwapBase { clear_dirty, .. } => assert!(clear_dirty),
            other => panic!("expected SwapBase, got {other:?}"),
        }

        assert!(matches!(
            serde_json::from_str::<ControlRequest>(r#"{"op":"snapshot_dirty"}"#).unwrap(),
            ControlRequest::SnapshotDirty
        ));
        assert!(matches!(
            serde_json::from_str::<ControlRequest>(r#"{"op":"clear_dirty"}"#).unwrap(),
            ControlRequest::ClearDirty
        ));

        let overlay_json = format!(
            r#"{{"op":"swap_base","tree_id":"{}","conflict_overlays":[{{"path":"conflict.txt","content_b64":"{}","executable":true}}]}}"#,
            "c".repeat(40),
            encode_base64(b"<<<<<<< Conflict 1 of 1\n")
        );
        let parsed: ControlRequest = serde_json::from_str(&overlay_json).unwrap();
        match parsed {
            ControlRequest::SwapBase {
                conflict_overlays, ..
            } => {
                assert_eq!(conflict_overlays.len(), 1);
                let entry = conflict_overlays[0].clone().into_overlay_entry().unwrap();
                assert_eq!(entry.path, "conflict.txt");
                assert_eq!(
                    entry.kind,
                    ConflictOverlayKind::File {
                        data: Arc::new(b"<<<<<<< Conflict 1 of 1\n".to_vec()),
                        executable: true,
                    }
                );
            }
            other => panic!("expected SwapBase, got {other:?}"),
        }

        let traversal = WireConflictOverlay {
            path: "../escape.txt".into(),
            kind: ChangeKind::File as i32,
            content_b64: String::new(),
            symlink_target: String::new(),
            executable: false,
            seq: 0,
        };
        assert!(traversal.into_overlay_entry().is_err());
    }

    #[test]
    fn snapshot_dirty_and_clear_dirty_wire_contract_matches_exact_json_schema() {
        let snap_req = serde_json::to_string(&ControlRequest::SnapshotDirty).unwrap();
        assert_eq!(snap_req, r#"{"op":"snapshot_dirty"}"#);

        let clear_req = serde_json::to_string(&ControlRequest::ClearDirty).unwrap();
        assert_eq!(clear_req, r#"{"op":"clear_dirty"}"#);

        // `clear_dirty: false` omits the field for 100% backwards compatibility with jj-lite.
        let swap_legacy = serde_json::to_string(&ControlRequest::SwapBase {
            tree_id: "4b825dc642cb6eb9a060e54bf8d69288fbee4904".into(),
            commit_id: None,
            conflict_overlays: vec![],
            clear_dirty: false,
        })
        .unwrap();
        assert!(
            !swap_legacy.contains("clear_dirty"),
            "unexpected clear_dirty in {swap_legacy}"
        );

        let swap_clear = serde_json::to_string(&ControlRequest::SwapBase {
            tree_id: "4b825dc642cb6eb9a060e54bf8d69288fbee4904".into(),
            commit_id: None,
            conflict_overlays: vec![],
            clear_dirty: true,
        })
        .unwrap();
        assert!(
            swap_clear.contains(r#""clear_dirty":true"#),
            "missing clear_dirty in {swap_clear}"
        );

        let resp = ControlResponse {
            ok: true,
            applied_seq: 0,
            pending_paths: 0,
            base_tree_id: Some("4b825dc642cb6eb9a060e54bf8d69288fbee4904".into()),
            base_commit_id: Some(String::new()),
            base_generation: Some(1),
            dirty_entries: Some(vec![
                WireDirtyEntry {
                    path: "a/b.txt".into(),
                    kind: DirtyEntryKind::File,
                    upper_path: Some("/abs/path/in/upper/a/b.txt".into()),
                    size_bytes: Some(123),
                    executable: Some(false),
                    content_b64: None,
                    symlink_target: None,
                },
                WireDirtyEntry {
                    path: "bin/x.sh".into(),
                    kind: DirtyEntryKind::Executable,
                    upper_path: Some("/abs/path/in/upper/bin/x.sh".into()),
                    size_bytes: Some(45),
                    executable: Some(true),
                    content_b64: None,
                    symlink_target: None,
                },
                WireDirtyEntry {
                    path: "mem.txt".into(),
                    kind: DirtyEntryKind::File,
                    upper_path: None,
                    size_bytes: Some(5),
                    executable: Some(false),
                    content_b64: Some(encode_base64(b"hello")),
                    symlink_target: None,
                },
                WireDirtyEntry {
                    path: "removed.txt".into(),
                    kind: DirtyEntryKind::Delete,
                    upper_path: None,
                    size_bytes: None,
                    executable: None,
                    content_b64: None,
                    symlink_target: None,
                },
                WireDirtyEntry {
                    path: "sym".into(),
                    kind: DirtyEntryKind::Symlink,
                    upper_path: None,
                    size_bytes: None,
                    executable: None,
                    content_b64: None,
                    symlink_target: Some("target/path".into()),
                },
            ]),
            status: None,
            error: None,
        };

        let val = serde_json::to_value(&resp).unwrap();
        assert_eq!(val["ok"], true);
        assert_eq!(
            val["base_tree_id"],
            "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
        );
        let entries = val["dirty_entries"].as_array().unwrap();
        assert_eq!(entries.len(), 5);
        assert_eq!(
            entries[0],
            serde_json::json!({
                "path": "a/b.txt",
                "kind": "file",
                "upper_path": "/abs/path/in/upper/a/b.txt",
                "size_bytes": 123,
                "executable": false
            })
        );
        assert_eq!(
            entries[1],
            serde_json::json!({
                "path": "bin/x.sh",
                "kind": "executable",
                "upper_path": "/abs/path/in/upper/bin/x.sh",
                "size_bytes": 45,
                "executable": true
            })
        );
        assert_eq!(
            entries[2],
            serde_json::json!({
                "path": "mem.txt",
                "kind": "file",
                "size_bytes": 5,
                "executable": false,
                "content_b64": "aGVsbG8="
            })
        );
        assert_eq!(
            entries[3],
            serde_json::json!({"path": "removed.txt", "kind": "delete"})
        );
        assert_eq!(
            entries[4],
            serde_json::json!({"path": "sym", "kind": "symlink", "symlink_target": "target/path"})
        );

        // Round-trip deserialize back into ControlResponse.
        let rt: ControlResponse = serde_json::from_value(val).unwrap();
        assert_eq!(rt.dirty_entries.unwrap(), resp.dirty_entries.unwrap());
    }
}
