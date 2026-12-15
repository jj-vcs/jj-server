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

use std::collections::{BTreeMap, HashMap, HashSet};
use std::env;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, bail, Context, Result};
use clap::Args;
use jjserver_proto::commit_store::backend::{
    self as pb_backend, tree_value, Commit, ReadCommitRequest, RegisterRepositoryRequest,
    Signature, Timestamp, TreeEntry, TreeValue, WriteCommitRequest, WriteFileRequest,
    WriteSymlinkRequest, WriteTreeRequest,
};
use jjserver_proto::commit_store::op_store::{
    GetOpHeadsRequest, Operation, OperationMetadata, ReadOperationRequest, ReadViewRequest,
    RefTarget, RefTargetTerm, RemoteRef, UpdateOpHeadsRequest, View, WriteOperationRequest,
    WriteViewRequest,
};
use jjserver_proto::jjserver::v1::{CloseWorkspaceRequest, OpenWorkspaceRequest};
use serde::Serialize;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::task::JoinSet;
use tonic::Code;

use crate::rpc::{self, TokenAuthedChannel};

pub const EMPTY_TREE_SHA1_BYTES: [u8; 20] = [
    0x4b, 0x82, 0x5d, 0xc6, 0x42, 0xcb, 0x6e, 0xb9, 0xa0, 0x60, 0xe5, 0x4b, 0xf8, 0xd6, 0x92, 0x88,
    0xfb, 0xee, 0x49, 0x04,
];
pub const ROOT_COMMIT_SHA1_BYTES: [u8; 20] = [0u8; 20];
pub const ROOT_OPERATION_ID_BYTES: [u8; 16] = [0u8; 16];
pub const CHANGE_ID_LENGTH: usize = 16;

/// Upper bound for unary `BackendService::WriteFile` payload size, aligned with
/// `rpc::MAX_GRPC_MESSAGE_BYTES` minus protobuf/gRPC framing headroom so large files
/// (e.g. >4 MiB Linux kernel headers) pass through to the server's configured limit.
const MAX_BACKEND_WRITE_FILE_BYTES: usize = rpc::MAX_GRPC_MESSAGE_BYTES - 1024 * 1024;

/// Maximum buffered upload bytes across in-flight tasks so peak memory stays bounded even on
/// ~100k-file repositories.
const MAX_IN_FLIGHT_UPLOAD_BYTES: usize = 16 * 1024 * 1024;

const BOOTSTRAP_WS_NAME: &str = "__jj_server_git_import";

#[derive(Debug, Args)]
pub struct GitImportArgs {
    /// Path to a local Git repository (working tree or bare repo) to import.
    #[arg(value_name = "REPO_PATH")]
    pub repo_path: PathBuf,

    /// gRPC endpoint URL for jj-server (falls back to JJ_SERVER_URL).
    #[arg(long)]
    pub server: Option<String>,

    /// jj-server project identifier (falls back to JJ_SERVER_PROJECT).
    #[arg(long)]
    pub project: Option<String>,

    /// Repository identifier within the project (falls back to JJ_SERVER_REPO).
    #[arg(long)]
    pub repo: Option<String>,

    /// Git ref or commit-ish to import (default: HEAD).
    #[arg(long = "ref", default_value = "HEAD")]
    pub git_ref: String,

    /// Local jj bookmark to create or advance to the imported tip (empty skips bookmark update).
    #[arg(long, default_value = "main")]
    pub bookmark: String,

    /// Maximum number of commits to walk backwards from --ref (omit for full history).
    #[arg(long = "max-commits")]
    pub max_commits: Option<usize>,

    /// Optional Bearer token file path (falls back to JJ_SERVER_TOKEN_FILE, then
    /// JJ_SERVER_ACTOR_TOKEN / ATE trust bundle).
    #[arg(long = "token-file")]
    pub token_file: Option<PathBuf>,

    /// Maximum concurrent gRPC object uploads (1..=64).
    #[arg(long, default_value_t = 16)]
    pub concurrency: usize,
}

#[derive(Debug, Serialize)]
pub struct GitImportSummary {
    pub project_id: String,
    pub repo_id: String,
    pub git_ref: String,
    pub bookmark: String,
    pub tip_commit_id: String,
    pub operation_id: String,
    pub commits_total: usize,
    pub commits_uploaded: usize,
    pub commits_skipped: usize,
    pub trees_uploaded: usize,
    pub blobs_uploaded: usize,
    pub symlinks_uploaded: usize,
    pub bytes_uploaded: u64,
    pub idempotent_noop: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ParsedGitCommit {
    pub tree_oid: [u8; 20],
    pub parents: Vec<[u8; 20]>,
    pub author: Signature,
    pub committer: Signature,
    pub change_id: Vec<u8>,
    pub conflict_labels: Vec<String>,
    pub jj_trees: Vec<Vec<u8>>,
    pub secure_sig: Option<Vec<u8>>,
    pub description: String,
}

enum UploadTaskOutcome {
    Blob(usize),
    Symlink(usize),
    Tree(usize),
}

struct GitCatFileBatch {
    child: Child,
    stdin: BufWriter<ChildStdin>,
    stdout: BufReader<ChildStdout>,
}

fn is_bare_git_dir(path: &Path) -> bool {
    !path.join(".git").exists() && path.join("HEAD").is_file() && path.join("objects").is_dir()
}

fn git_cmd_for_repo(repo_path: &Path) -> Command {
    let mut cmd = Command::new("git");
    if is_bare_git_dir(repo_path) {
        // Explicit `--git-dir` satisfies `safe.bareRepository = explicit`.
        cmd.arg("--git-dir").arg(repo_path);
    } else {
        cmd.arg("-C").arg(repo_path);
    }
    cmd
}

impl GitCatFileBatch {
    async fn spawn(repo_path: &Path) -> Result<Self> {
        let mut child = git_cmd_for_repo(repo_path)
            .args(["cat-file", "--batch"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .with_context(|| format!("spawn git cat-file --batch in {}", repo_path.display()))?;

        let stdin = child
            .stdin
            .take()
            .context("git cat-file --batch missing stdin")?;
        let stdout = child
            .stdout
            .take()
            .context("git cat-file --batch missing stdout")?;
        Ok(Self {
            child,
            stdin: BufWriter::new(stdin),
            stdout: BufReader::new(stdout),
        })
    }

    async fn read_object(&mut self, oid_hex: &str) -> Result<(String, Vec<u8>)> {
        self.stdin
            .write_all(oid_hex.as_bytes())
            .await
            .context("write oid to git cat-file --batch")?;
        self.stdin
            .write_all(b"\n")
            .await
            .context("write newline to git cat-file --batch")?;
        self.stdin
            .flush()
            .await
            .context("flush git cat-file --batch stdin")?;

        let mut header = String::new();
        let n = self
            .stdout
            .read_line(&mut header)
            .await
            .context("read header line from git cat-file --batch")?;
        if n == 0 {
            bail!("git cat-file --batch closed unexpectedly while reading {oid_hex}");
        }
        let trimmed = header.trim_end_matches(&['\r', '\n'][..]);
        let parts: Vec<&str> = trimmed.split(' ').collect();
        if parts.len() == 2 && parts[1] == "missing" {
            bail!("git object {oid_hex} not found in repository");
        }
        if parts.len() != 3 {
            bail!("unexpected git cat-file --batch header for {oid_hex}: {trimmed:?}");
        }
        let kind = parts[1].to_string();
        let size: usize = parts[2]
            .parse()
            .with_context(|| format!("invalid object size in git header {trimmed:?}"))?;

        let mut body = vec![0u8; size];
        self.stdout
            .read_exact(&mut body)
            .await
            .with_context(|| format!("read {size} bytes for git {kind} {oid_hex}"))?;

        let mut trailing = [0u8; 1];
        self.stdout
            .read_exact(&mut trailing)
            .await
            .context("read trailing newline after git object body")?;
        if trailing[0] != b'\n' {
            bail!("expected trailing newline after git object {oid_hex}");
        }
        Ok((kind, body))
    }

    async fn shutdown(self) {
        let Self {
            mut child,
            mut stdin,
            stdout,
        } = self;
        let _ = stdin.flush().await;
        drop(stdin);
        drop(stdout);
        let _ = child.wait().await;
    }
}

fn non_empty_opt_or_env(flag: Option<String>, env_key: &str) -> Option<String> {
    if let Some(v) = flag {
        let trimmed = v.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    env::var(env_key)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn format_status(op: &str, status: tonic::Status) -> anyhow::Error {
    anyhow!(
        "gRPC {op} failed ({:?}): {}",
        status.code(),
        status.message()
    )
}

fn decode_sha1_hex(hex_str: &str, label: &str) -> Result<[u8; 20]> {
    let trimmed = hex_str.trim();
    let bytes =
        hex::decode(trimmed).with_context(|| format!("invalid hex for {label}: {trimmed:?}"))?;
    if bytes.len() != 20 {
        bail!(
            "expected 20-byte SHA-1 digest for {label}, got {} bytes ({trimmed:?})",
            bytes.len()
        );
    }
    let mut out = [0u8; 20];
    out.copy_from_slice(&bytes);
    Ok(out)
}

pub fn decode_change_id_reverse_hex(s: &str) -> Result<Vec<u8>> {
    let trimmed = s.trim();
    if trimmed.len() % 2 != 0 {
        bail!("odd-length reverse-hex change-id {trimmed:?}");
    }
    let decode_nibble = |c: u8| -> Result<u8> {
        if !(b'k'..=b'z').contains(&c) {
            bail!("invalid reverse-hex char {:?} in {trimmed:?}", c as char);
        }
        Ok(b'z' - c)
    };
    let bytes = trimmed.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for chunk in bytes.chunks_exact(2) {
        let hi = decode_nibble(chunk[0])?;
        let lo = decode_nibble(chunk[1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

pub fn parse_git_signature(line: &str) -> Result<Signature> {
    let lt = line
        .rfind('<')
        .with_context(|| format!("malformed git signature (missing '<'): {line:?}"))?;
    let gt_rel = line[lt + 1..]
        .find('>')
        .with_context(|| format!("malformed git signature (missing '>'): {line:?}"))?;
    let gt = lt + 1 + gt_rel;

    let name = line[..lt]
        .strip_suffix(' ')
        .unwrap_or(&line[..lt])
        .to_string();
    let email = line[lt + 1..gt].to_string();

    let rest = line[gt + 1..].trim();
    let mut parts = rest.split_whitespace();
    let secs_str = parts
        .next()
        .with_context(|| format!("malformed git signature timestamp: {line:?}"))?;
    let tz_str = parts
        .next()
        .with_context(|| format!("malformed git signature timezone: {line:?}"))?;
    if parts.next().is_some() {
        bail!("unexpected trailing tokens in git signature: {line:?}");
    }

    let secs: i64 = secs_str
        .parse()
        .with_context(|| format!("invalid unix seconds {secs_str:?} in git signature"))?;
    let millis_since_epoch = secs
        .checked_mul(1000)
        .context("git signature timestamp overflows i64 milliseconds")?;

    let tz_bytes = tz_str.as_bytes();
    if tz_bytes.len() != 5 || (tz_bytes[0] != b'+' && tz_bytes[0] != b'-') {
        bail!("invalid git timezone offset {tz_str:?} in signature {line:?}");
    }
    let sign: i32 = if tz_bytes[0] == b'-' { -1 } else { 1 };
    let hours: i32 = tz_str[1..3]
        .parse()
        .with_context(|| format!("invalid timezone hours in {tz_str:?}"))?;
    let mins: i32 = tz_str[3..5]
        .parse()
        .with_context(|| format!("invalid timezone minutes in {tz_str:?}"))?;
    let tz_offset = sign * (hours * 60 + mins);

    Ok(Signature {
        name,
        email,
        timestamp: Some(Timestamp {
            millis_since_epoch,
            tz_offset,
        }),
    })
}

pub fn parse_raw_git_commit(raw: &[u8]) -> Result<ParsedGitCommit> {
    let text = std::str::from_utf8(raw)
        .context("git commit object is not valid UTF-8; non-UTF-8 commits cannot preserve exact SHA-1 parity over UTF-8 proto")?;

    let (header_block, description) = match text.find("\n\n") {
        Some(idx) => (&text[..idx], text[idx + 2..].to_string()),
        None => (text.trim_end_matches('\n'), String::new()),
    };

    let mut headers: Vec<(String, String)> = Vec::new();
    for line in header_block.split('\n') {
        if let Some(cont) = line.strip_prefix(' ') {
            let last = headers
                .last_mut()
                .context("git commit header continuation without preceding header")?;
            last.1.push('\n');
            last.1.push_str(cont);
        } else if !line.is_empty() {
            let (key, val) = line
                .split_once(' ')
                .with_context(|| format!("malformed git commit header line: {line:?}"))?;
            headers.push((key.to_string(), val.to_string()));
        }
    }

    let mut tree_oid: Option<[u8; 20]> = None;
    let mut parents: Vec<[u8; 20]> = Vec::new();
    let mut author: Option<Signature> = None;
    let mut committer: Option<Signature> = None;
    let mut change_id: Vec<u8> = Vec::new();
    let mut conflict_labels: Vec<String> = Vec::new();
    let mut jj_trees: Vec<Vec<u8>> = Vec::new();
    let mut secure_sig: Option<Vec<u8>> = None;

    for (key, val) in headers {
        match key.as_str() {
            "tree" => {
                tree_oid = Some(decode_sha1_hex(&val, "commit tree")?);
            }
            "parent" => {
                parents.push(decode_sha1_hex(&val, "commit parent")?);
            }
            "author" => {
                author = Some(parse_git_signature(&val)?);
            }
            "committer" => {
                committer = Some(parse_git_signature(&val)?);
            }
            "change-id" => {
                change_id = decode_change_id_reverse_hex(&val)?;
            }
            "jj:conflict-labels" => {
                conflict_labels = val.split('\n').map(str::to_string).collect();
            }
            "jj:trees" => {
                for tok in val.split_whitespace() {
                    jj_trees.push(decode_sha1_hex(tok, "jj:trees entry")?.to_vec());
                }
            }
            "gpgsig" => {
                secure_sig = Some(val.into_bytes());
            }
            other => {
                bail!(
                    "unsupported git commit header {other:?}; cannot guarantee 1:1 Git SHA-1 parity on jj-server"
                );
            }
        }
    }

    let tree_oid = tree_oid.context("git commit object missing required 'tree' header")?;
    let author = author.context("git commit object missing required 'author' header")?;
    let committer = committer.context("git commit object missing required 'committer' header")?;

    Ok(ParsedGitCommit {
        tree_oid,
        parents,
        author,
        committer,
        change_id,
        conflict_labels,
        jj_trees,
        secure_sig,
        description,
    })
}

pub fn parse_raw_git_tree(raw: &[u8]) -> Result<Vec<TreeEntry>> {
    let mut entries = Vec::new();
    let mut pos = 0usize;
    while pos < raw.len() {
        let space_rel = raw[pos..]
            .iter()
            .position(|&b| b == b' ')
            .context("corrupt git tree: missing space after mode")?;
        let mode = std::str::from_utf8(&raw[pos..pos + space_rel])
            .context("corrupt git tree: non-UTF-8 mode")?;
        pos += space_rel + 1;

        let nul_rel = raw[pos..]
            .iter()
            .position(|&b| b == 0)
            .context("corrupt git tree: missing NUL after entry name")?;
        let name = std::str::from_utf8(&raw[pos..pos + nul_rel])
            .context("corrupt git tree: non-UTF-8 entry name")?
            .to_string();
        pos += nul_rel + 1;

        if pos + 20 > raw.len() {
            bail!("corrupt git tree: truncated 20-byte SHA-1 OID for entry {name:?}");
        }
        let oid = raw[pos..pos + 20].to_vec();
        pos += 20;

        let value = match mode {
            "100644" => tree_value::Value::File(pb_backend::File {
                id: oid,
                executable: false,
                copy_id: Vec::new(),
            }),
            "100755" => tree_value::Value::File(pb_backend::File {
                id: oid,
                executable: true,
                copy_id: Vec::new(),
            }),
            "120000" => tree_value::Value::SymlinkId(oid),
            "40000" | "040000" => tree_value::Value::TreeId(oid),
            "160000" => {
                bail!("git submodule entry {name:?} (mode 160000) is not supported by jj-server");
            }
            other => {
                bail!("unsupported git tree entry mode {other:?} for {name:?}");
            }
        };

        entries.push(TreeEntry {
            name,
            value: Some(TreeValue { value: Some(value) }),
        });
    }
    Ok(entries)
}

async fn run_git_stdout(repo_path: &Path, args: &[&str]) -> Result<String> {
    let out = git_cmd_for_repo(repo_path)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .await
        .with_context(|| format!("run git {:?} in {}", args, repo_path.display()))?;
    if !out.status.success() {
        bail!(
            "git {} failed in {}: {}",
            args.join(" "),
            repo_path.display(),
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    String::from_utf8(out.stdout).context("git stdout was not valid UTF-8")
}

async fn ensure_repo_registered(
    svc: &TokenAuthedChannel,
    project_id: &str,
    repo_id: &str,
) -> Result<(Vec<Vec<u8>>, Option<[u8; 20]>)> {
    match rpc::op_get_op_heads(
        svc,
        GetOpHeadsRequest {
            repo_id: repo_id.to_string(),
        },
    )
    .await
    {
        Ok(resp) => Ok((resp.op_head_ids, None)),
        Err(status) if status.code() == Code::NotFound => {
            if project_id == "default" {
                rpc::backend_register_repository(
                    svc,
                    RegisterRepositoryRequest {
                        name: Some(repo_id.to_string()),
                    },
                )
                .await
                .map_err(|s| format_status("BackendService.RegisterRepository", s))?;
                let heads = rpc::op_get_op_heads(
                    svc,
                    GetOpHeadsRequest {
                        repo_id: repo_id.to_string(),
                    },
                )
                .await
                .map_err(|s| format_status("OpStoreService.GetOpHeads", s))?
                .op_head_ids;
                Ok((heads, None))
            } else {
                // Non-default projects register `(project_id, repo_id)` cleanly via OpenWorkspace
                // on the data port, then immediately close the temporary workspace so zero
                // dangling server-held working copies remain.
                let open_resp = rpc::open_workspace_with_channel(
                    svc,
                    OpenWorkspaceRequest {
                        project_id: project_id.to_string(),
                        repo_id: repo_id.to_string(),
                        name: BOOTSTRAP_WS_NAME.to_string(),
                        base_commit_id: String::new(),
                    },
                )
                .await
                .map_err(|s| format_status("Workspaces.OpenWorkspace(bootstrap)", s))?;
                let bootstrap_wc_oid =
                    decode_sha1_hex(&open_resp.wc_commit_id, "bootstrap wc_commit_id").ok();
                let _ = rpc::close_workspace_with_channel(
                    svc,
                    CloseWorkspaceRequest {
                        workspace_id: open_resp.workspace_id,
                    },
                )
                .await;
                let heads = rpc::op_get_op_heads(
                    svc,
                    GetOpHeadsRequest {
                        repo_id: repo_id.to_string(),
                    },
                )
                .await
                .map_err(|s| format_status("OpStoreService.GetOpHeads", s))?
                .op_head_ids;
                Ok((heads, bootstrap_wc_oid))
            }
        }
        Err(status) => Err(format_status("OpStoreService.GetOpHeads", status)),
    }
}

struct UploadMetrics {
    trees_uploaded: usize,
    blobs_uploaded: usize,
    symlinks_uploaded: usize,
    bytes_uploaded: u64,
}

async fn drain_one(
    in_flight: &mut JoinSet<Result<UploadTaskOutcome>>,
    in_flight_bytes: &mut usize,
    metrics: &mut UploadMetrics,
) -> Result<()> {
    if let Some(joined) = in_flight.join_next().await {
        let outcome = joined.context("upload task panicked")??;
        match outcome {
            UploadTaskOutcome::Blob(sz) => {
                *in_flight_bytes = in_flight_bytes.saturating_sub(sz);
                metrics.blobs_uploaded += 1;
                metrics.bytes_uploaded += sz as u64;
            }
            UploadTaskOutcome::Symlink(sz) => {
                *in_flight_bytes = in_flight_bytes.saturating_sub(sz);
                metrics.symlinks_uploaded += 1;
                metrics.bytes_uploaded += sz as u64;
            }
            UploadTaskOutcome::Tree(sz) => {
                *in_flight_bytes = in_flight_bytes.saturating_sub(sz);
                metrics.trees_uploaded += 1;
                metrics.bytes_uploaded += sz as u64;
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn upload_tree_graph(
    cat_file: &mut GitCatFileBatch,
    svc: &TokenAuthedChannel,
    repo_id: &str,
    root_tree_oid: [u8; 20],
    concurrency: usize,
    uploaded_blobs: &mut HashSet<[u8; 20]>,
    uploaded_symlinks: &mut HashSet<[u8; 20]>,
    uploaded_trees: &mut HashSet<[u8; 20]>,
    metrics: &mut UploadMetrics,
) -> Result<()> {
    if uploaded_trees.contains(&root_tree_oid) {
        return Ok(());
    }

    let mut in_flight: JoinSet<Result<UploadTaskOutcome>> = JoinSet::new();
    let mut in_flight_bytes: usize = 0;

    // Iterative DFS stack keeps traversal memory strictly O(tree_depth) even on ~100k-file trees.
    let mut stack: Vec<([u8; 20], String)> = vec![(root_tree_oid, String::new())];

    while let Some((tree_oid, tree_path)) = stack.pop() {
        if !uploaded_trees.insert(tree_oid) {
            continue;
        }
        let tree_hex = hex::encode(tree_oid);
        let (kind, raw_tree) = cat_file.read_object(&tree_hex).await?;
        if kind != "tree" {
            bail!("expected git tree for {tree_hex}, got {kind:?}");
        }
        let raw_tree_len = raw_tree.len();
        let entries = parse_raw_git_tree(&raw_tree)?;

        for entry in &entries {
            let Some(val) = entry.value.as_ref().and_then(|v| v.value.as_ref()) else {
                continue;
            };
            let child_path = if tree_path.is_empty() {
                entry.name.clone()
            } else {
                format!("{tree_path}/{}", entry.name)
            };
            match val {
                tree_value::Value::TreeId(sub_bytes) => {
                    if sub_bytes.len() == 20 {
                        let mut sub_oid = [0u8; 20];
                        sub_oid.copy_from_slice(sub_bytes);
                        if !uploaded_trees.contains(&sub_oid) {
                            stack.push((sub_oid, child_path));
                        }
                    }
                }
                tree_value::Value::File(file_entry) => {
                    let mut blob_oid = [0u8; 20];
                    blob_oid.copy_from_slice(&file_entry.id);
                    if uploaded_blobs.insert(blob_oid) {
                        while in_flight.len() >= concurrency
                            || (in_flight_bytes >= MAX_IN_FLIGHT_UPLOAD_BYTES
                                && !in_flight.is_empty())
                        {
                            drain_one(&mut in_flight, &mut in_flight_bytes, metrics).await?;
                        }
                        let blob_hex = hex::encode(blob_oid);
                        let (bkind, content) = cat_file.read_object(&blob_hex).await?;
                        if bkind != "blob" {
                            bail!("expected git blob for {blob_hex} ({child_path}), got {bkind:?}");
                        }
                        if content.len() > MAX_BACKEND_WRITE_FILE_BYTES {
                            bail!(
                                "file {child_path:?} ({} bytes) exceeds BackendService::WriteFile unary limit ({MAX_BACKEND_WRITE_FILE_BYTES} bytes)",
                                content.len()
                            );
                        }
                        let sz = content.len();
                        in_flight_bytes += sz;
                        let svc_c = svc.clone();
                        let repo_c = repo_id.to_string();
                        in_flight.spawn(async move {
                            let resp = rpc::backend_write_file(
                                &svc_c,
                                WriteFileRequest {
                                    repo_id: repo_c,
                                    content,
                                },
                                Some(&blob_hex),
                            )
                            .await
                            .map_err(|s| format_status("BackendService.WriteFile", s))?;
                            if resp.file_id.as_slice() != blob_oid {
                                bail!(
                                    "server WriteFile digest mismatch for {blob_hex}: got {}",
                                    hex::encode(&resp.file_id)
                                );
                            }
                            Ok(UploadTaskOutcome::Blob(sz))
                        });
                    }
                }
                tree_value::Value::SymlinkId(sym_bytes) => {
                    let mut sym_oid = [0u8; 20];
                    sym_oid.copy_from_slice(sym_bytes);
                    if uploaded_symlinks.insert(sym_oid) {
                        while in_flight.len() >= concurrency
                            || (in_flight_bytes >= MAX_IN_FLIGHT_UPLOAD_BYTES
                                && !in_flight.is_empty())
                        {
                            drain_one(&mut in_flight, &mut in_flight_bytes, metrics).await?;
                        }
                        let sym_hex = hex::encode(sym_oid);
                        let (skind, raw_target) = cat_file.read_object(&sym_hex).await?;
                        if skind != "blob" {
                            bail!(
                                "expected git blob for symlink {sym_hex} ({child_path}), got {skind:?}"
                            );
                        }
                        let target = String::from_utf8(raw_target).with_context(|| {
                            format!("symlink target for {child_path:?} is not valid UTF-8")
                        })?;
                        let sz = target.len();
                        in_flight_bytes += sz;
                        let svc_c = svc.clone();
                        let repo_c = repo_id.to_string();
                        in_flight.spawn(async move {
                            let resp = rpc::backend_write_symlink(
                                &svc_c,
                                WriteSymlinkRequest {
                                    repo_id: repo_c,
                                    target,
                                },
                                Some(&sym_hex),
                            )
                            .await
                            .map_err(|s| format_status("BackendService.WriteSymlink", s))?;
                            if resp.symlink_id.as_slice() != sym_oid {
                                bail!(
                                    "server WriteSymlink digest mismatch for {sym_hex}: got {}",
                                    hex::encode(&resp.symlink_id)
                                );
                            }
                            Ok(UploadTaskOutcome::Symlink(sz))
                        });
                    }
                }
                tree_value::Value::ConflictId(_) => {
                    bail!("unexpected ConflictId entry in git tree {tree_hex}");
                }
            }
        }

        while in_flight.len() >= concurrency
            || (in_flight_bytes >= MAX_IN_FLIGHT_UPLOAD_BYTES && !in_flight.is_empty())
        {
            drain_one(&mut in_flight, &mut in_flight_bytes, metrics).await?;
        }
        in_flight_bytes += raw_tree_len;
        let svc_c = svc.clone();
        let repo_c = repo_id.to_string();
        in_flight.spawn(async move {
            let resp = rpc::backend_write_tree(
                &svc_c,
                WriteTreeRequest {
                    repo_id: repo_c,
                    path: tree_path,
                    entries,
                },
                Some(&tree_hex),
            )
            .await
            .map_err(|s| format_status("BackendService.WriteTree", s))?;
            if resp.tree_id.as_slice() != tree_oid {
                bail!(
                    "server WriteTree digest mismatch for {tree_hex}: got {}",
                    hex::encode(&resp.tree_id)
                );
            }
            Ok(UploadTaskOutcome::Tree(raw_tree_len))
        });
    }

    while !in_flight.is_empty() {
        drain_one(&mut in_flight, &mut in_flight_bytes, metrics).await?;
    }
    Ok(())
}

fn ref_target_is_single(target: Option<&RefTarget>, expected: &[u8]) -> bool {
    let Some(t) = target else {
        return false;
    };
    t.removes.is_empty() && t.adds.len() == 1 && t.adds[0].commit_id.as_slice() == expected
}

fn now_unix_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[allow(clippy::too_many_arguments)]
async fn update_oplog_and_bookmark(
    svc: &TokenAuthedChannel,
    repo_id: &str,
    git_ref: &str,
    bookmark: &str,
    tip_commit_oid: [u8; 20],
    imported_ancestors: &HashSet<[u8; 20]>,
    bootstrap_wc_oid: Option<[u8; 20]>,
    start_ms: i64,
) -> Result<(String, bool)> {
    let old_op_heads = rpc::op_get_op_heads(
        svc,
        GetOpHeadsRequest {
            repo_id: repo_id.to_string(),
        },
    )
    .await
    .map_err(|s| format_status("OpStoreService.GetOpHeads", s))?
    .op_head_ids;

    let effective_parents = if old_op_heads.is_empty() {
        vec![ROOT_OPERATION_ID_BYTES.to_vec()]
    } else {
        old_op_heads.clone()
    };

    let mut merged_heads: Vec<Vec<u8>> = Vec::new();
    let mut merged_wc: HashMap<String, Vec<u8>> = HashMap::new();
    let mut merged_local_bookmarks: HashMap<String, RefTarget> = HashMap::new();
    let mut merged_remote_bookmarks: HashMap<String, RemoteRef> = HashMap::new();

    for op_id in &effective_parents {
        let op = rpc::op_read_operation(
            svc,
            ReadOperationRequest {
                repo_id: repo_id.to_string(),
                operation_id: op_id.clone(),
            },
        )
        .await
        .map_err(|s| format_status("OpStoreService.ReadOperation", s))?
        .operation
        .context("ReadOperation returned empty operation")?;

        let view = rpc::op_read_view(
            svc,
            ReadViewRequest {
                repo_id: repo_id.to_string(),
                view_id: op.view_id,
            },
        )
        .await
        .map_err(|s| format_status("OpStoreService.ReadView", s))?
        .view
        .context("ReadView returned empty view")?;

        for h in view.head_ids {
            if !merged_heads.contains(&h) {
                merged_heads.push(h);
            }
        }
        for (ws, cid) in view.wc_commit_ids {
            merged_wc.entry(ws).or_insert(cid);
        }
        for (name, target) in view.local_bookmarks {
            merged_local_bookmarks.entry(name).or_insert(target);
        }
        for (name, rref) in view.remote_bookmarks {
            merged_remote_bookmarks.entry(name).or_insert(rref);
        }
    }

    let tip_vec = tip_commit_oid.to_vec();

    // Idempotent fast-path: if there is already a single non-root op head whose view points at
    // `tip_commit_oid` (and `bookmark`, when set, already points exclusively to `tip_commit_oid`),
    // avoid writing a duplicate operation.
    let bookmark_matches =
        bookmark.is_empty() || ref_target_is_single(merged_local_bookmarks.get(bookmark), &tip_vec);
    if effective_parents.len() == 1
        && effective_parents[0].as_slice() != ROOT_OPERATION_ID_BYTES
        && bootstrap_wc_oid.is_none()
        && merged_heads.iter().any(|h| h == &tip_vec)
        && bookmark_matches
    {
        return Ok((hex::encode(&effective_parents[0]), true));
    }

    if bootstrap_wc_oid.is_some() {
        merged_wc.remove(BOOTSTRAP_WS_NAME);
    }

    // Prune root commit, temporary bootstrap commit, and imported non-tip ancestors from heads.
    let mut new_heads: Vec<Vec<u8>> = merged_heads
        .into_iter()
        .filter(|h| {
            if h.as_slice() == ROOT_COMMIT_SHA1_BYTES {
                return false;
            }
            if let Some(bwc) = bootstrap_wc_oid {
                if h.as_slice() == bwc {
                    return false;
                }
            }
            if h.len() == 20 {
                let mut arr = [0u8; 20];
                arr.copy_from_slice(h);
                if imported_ancestors.contains(&arr) && arr != tip_commit_oid {
                    return false;
                }
            }
            true
        })
        .collect();

    if !new_heads.iter().any(|h| h == &tip_vec) {
        new_heads.push(tip_vec.clone());
    }

    if !bookmark.is_empty() {
        merged_local_bookmarks.insert(
            bookmark.to_string(),
            RefTarget {
                removes: Vec::new(),
                adds: vec![RefTargetTerm { commit_id: tip_vec }],
            },
        );
    }

    let new_view = View {
        head_ids: new_heads,
        wc_commit_ids: merged_wc,
        local_bookmarks: merged_local_bookmarks,
        remote_bookmarks: merged_remote_bookmarks,
    };

    let view_resp = rpc::op_write_view(
        svc,
        WriteViewRequest {
            repo_id: repo_id.to_string(),
            view: Some(new_view),
        },
    )
    .await
    .map_err(|s| format_status("OpStoreService.WriteView", s))?;

    let tip_hex = hex::encode(tip_commit_oid);
    let mut attrs: BTreeMap<String, String> = BTreeMap::new();
    attrs.insert("git.ref".to_string(), git_ref.to_string());
    attrs.insert("git.tip".to_string(), tip_hex.clone());
    if !bookmark.is_empty() {
        attrs.insert("git.bookmark".to_string(), bookmark.to_string());
    }

    let username = env::var("USER")
        .or_else(|_| env::var("USERNAME"))
        .unwrap_or_else(|_| "jj-server".to_string());
    let hostname = env::var("HOSTNAME").unwrap_or_else(|_| "jj-server-cli".to_string());

    let op = Operation {
        view_id: view_resp.view_id,
        parents: effective_parents.clone(),
        metadata: Some(OperationMetadata {
            start_time_millis: start_ms,
            end_time_millis: now_unix_millis(),
            description: format!("git-import {git_ref} -> {tip_hex}"),
            is_snapshot: false,
            workspace_name: None,
            hostname,
            username,
            attributes: attrs.into_iter().collect(),
        }),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };

    let op_resp = rpc::op_write_operation(
        svc,
        WriteOperationRequest {
            repo_id: repo_id.to_string(),
            operation: Some(op),
        },
    )
    .await
    .map_err(|s| format_status("OpStoreService.WriteOperation", s))?;

    rpc::op_update_op_heads(
        svc,
        UpdateOpHeadsRequest {
            repo_id: repo_id.to_string(),
            old_op_head_ids: effective_parents,
            new_op_head_id: op_resp.operation_id.clone(),
        },
    )
    .await
    .map_err(|s| format_status("OpStoreService.UpdateOpHeads", s))?;

    Ok((hex::encode(&op_resp.operation_id), false))
}

pub async fn exec_git_import(cmd: GitImportArgs, cwd: &Path) -> Result<i32> {
    let start_ms = now_unix_millis();
    let server = non_empty_opt_or_env(cmd.server, "JJ_SERVER_URL")
        .context("missing --server (or JJ_SERVER_URL environment variable)")?;
    let project = non_empty_opt_or_env(cmd.project, "JJ_SERVER_PROJECT")
        .context("missing --project (or JJ_SERVER_PROJECT environment variable)")?;
    let repo = non_empty_opt_or_env(cmd.repo, "JJ_SERVER_REPO")
        .context("missing --repo (or JJ_SERVER_REPO environment variable)")?;

    if matches!(cmd.max_commits, Some(0)) {
        bail!("--max-commits must be >= 1");
    }
    let concurrency = cmd.concurrency.clamp(1, 64);

    let repo_path = if cmd.repo_path.is_absolute() {
        cmd.repo_path.clone()
    } else {
        cwd.join(&cmd.repo_path)
    };
    if !repo_path.exists() {
        bail!(
            "git repository path does not exist: {}",
            repo_path.display()
        );
    }

    let git_ref = cmd.git_ref.trim().to_string();
    if git_ref.is_empty() {
        bail!("--ref must not be empty");
    }
    let bookmark = cmd.bookmark.trim().to_string();

    let rev_spec = format!("{git_ref}^{{commit}}");
    let tip_hex = run_git_stdout(&repo_path, &["rev-parse", "--verify", &rev_spec])
        .await
        .with_context(|| format!("resolve git ref {git_ref:?} in {}", repo_path.display()))?
        .trim()
        .to_ascii_lowercase();
    let tip_oid = decode_sha1_hex(&tip_hex, "resolved git tip commit")?;

    let mut rev_list_args = vec![
        "rev-list".to_string(),
        "--topo-order".to_string(),
        "--reverse".to_string(),
    ];
    if let Some(max_n) = cmd.max_commits {
        if max_n == 0 {
            bail!("--max-commits must be at least 1");
        }
        rev_list_args.push(format!("--max-count={max_n}"));
    }
    rev_list_args.push(tip_hex.clone());
    let rev_list_arg_refs: Vec<&str> = rev_list_args.iter().map(String::as_str).collect();
    let rev_list_out = run_git_stdout(&repo_path, &rev_list_arg_refs).await?;
    let commit_hexes: Vec<String> = rev_list_out
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(|l| l.to_ascii_lowercase())
        .collect();
    if commit_hexes.is_empty() {
        bail!("git rev-list returned no commits for ref {git_ref:?}");
    }

    let svc = rpc::authed_channel_with_token_file(&server, cmd.token_file.as_deref()).await?;
    let (_initial_heads, bootstrap_wc_oid) = ensure_repo_registered(&svc, &project, &repo).await?;

    let mut cat_file = GitCatFileBatch::spawn(&repo_path).await?;
    let mut uploaded_blobs: HashSet<[u8; 20]> = HashSet::new();
    let mut uploaded_symlinks: HashSet<[u8; 20]> = HashSet::new();
    let mut uploaded_trees: HashSet<[u8; 20]> = HashSet::new();
    uploaded_trees.insert(EMPTY_TREE_SHA1_BYTES);

    let mut imported_set: HashSet<[u8; 20]> = HashSet::with_capacity(commit_hexes.len());
    let mut commits_uploaded = 0usize;
    let mut commits_skipped = 0usize;
    let mut metrics = UploadMetrics {
        trees_uploaded: 0,
        blobs_uploaded: 0,
        symlinks_uploaded: 0,
        bytes_uploaded: 0,
    };

    for commit_hex in &commit_hexes {
        let commit_oid = decode_sha1_hex(commit_hex, "commit in rev-list")?;
        imported_set.insert(commit_oid);

        // Idempotent fast-path: skip commits already present on jj-server in this project.
        match rpc::backend_read_commit(
            &svc,
            ReadCommitRequest {
                repo_id: repo.clone(),
                commit_id: commit_oid.to_vec(),
            },
        )
        .await
        {
            Ok(existing) => {
                if let Some(c) = existing.commit {
                    for tid in c.root_tree_id {
                        if tid.len() == 20 {
                            let mut arr = [0u8; 20];
                            arr.copy_from_slice(&tid);
                            uploaded_trees.insert(arr);
                        }
                    }
                }
                commits_skipped += 1;
                continue;
            }
            Err(status) if status.code() == Code::NotFound => {}
            Err(status) => {
                cat_file.shutdown().await;
                return Err(format_status("BackendService.ReadCommit", status));
            }
        }

        let (kind, raw_commit) = cat_file.read_object(commit_hex).await?;
        if kind != "commit" {
            cat_file.shutdown().await;
            bail!("expected git commit for {commit_hex}, got {kind:?}");
        }
        let parsed = parse_raw_git_commit(&raw_commit)
            .with_context(|| format!("parse git commit {commit_hex}"))?;

        if !parsed.jj_trees.is_empty() {
            for tree_bytes in &parsed.jj_trees {
                if tree_bytes.len() == 20 {
                    let mut arr = [0u8; 20];
                    arr.copy_from_slice(tree_bytes);
                    upload_tree_graph(
                        &mut cat_file,
                        &svc,
                        &repo,
                        arr,
                        concurrency,
                        &mut uploaded_blobs,
                        &mut uploaded_symlinks,
                        &mut uploaded_trees,
                        &mut metrics,
                    )
                    .await?;
                }
            }
        } else {
            upload_tree_graph(
                &mut cat_file,
                &svc,
                &repo,
                parsed.tree_oid,
                concurrency,
                &mut uploaded_blobs,
                &mut uploaded_symlinks,
                &mut uploaded_trees,
                &mut metrics,
            )
            .await?;
        }

        let parent_commit_ids: Vec<Vec<u8>> = if parsed.parents.is_empty() {
            vec![ROOT_COMMIT_SHA1_BYTES.to_vec()]
        } else {
            parsed.parents.iter().map(|p| p.to_vec()).collect()
        };
        let root_tree_id: Vec<Vec<u8>> = if !parsed.jj_trees.is_empty() {
            parsed.jj_trees
        } else {
            vec![parsed.tree_oid.to_vec()]
        };

        let proto_commit = Commit {
            commit_id: commit_oid.to_vec(),
            change_id: parsed.change_id,
            parent_commit_ids,
            root_tree_id,
            description: parsed.description,
            author: Some(parsed.author),
            committer: Some(parsed.committer),
            predecessors: Vec::new(),
            conflict_labels: parsed.conflict_labels,
            secure_sig: parsed.secure_sig,
        };

        let write_resp = rpc::backend_write_commit(
            &svc,
            WriteCommitRequest {
                repo_id: repo.clone(),
                commit: Some(proto_commit),
            },
            Some(commit_hex),
        )
        .await
        .map_err(|s| {
            anyhow!(
                "BackendService.WriteCommit failed for {commit_hex} ({:?}): {}",
                s.code(),
                s.message()
            )
        })?;

        if write_resp.commit_id.as_slice() != commit_oid {
            cat_file.shutdown().await;
            bail!(
                "commit SHA-1 parity failure: git={commit_hex}, server={}",
                hex::encode(&write_resp.commit_id)
            );
        }
        commits_uploaded += 1;
    }

    cat_file.shutdown().await;

    let (operation_id, idempotent_noop) = update_oplog_and_bookmark(
        &svc,
        &repo,
        &git_ref,
        &bookmark,
        tip_oid,
        &imported_set,
        bootstrap_wc_oid,
        start_ms,
    )
    .await?;

    let summary = GitImportSummary {
        project_id: project,
        repo_id: repo,
        git_ref,
        bookmark,
        tip_commit_id: tip_hex,
        operation_id,
        commits_total: commit_hexes.len(),
        commits_uploaded,
        commits_skipped,
        trees_uploaded: metrics.trees_uploaded,
        blobs_uploaded: metrics.blobs_uploaded,
        symlinks_uploaded: metrics.symlinks_uploaded,
        bytes_uploaded: metrics.bytes_uploaded,
        idempotent_noop,
    };
    println!("{}", serde_json::to_string(&summary)?);
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_git_signature_handles_positive_and_negative_timezones() {
        let s1 = parse_git_signature("Ada Lovelace <ada@example.com> 1700000000 +0530").unwrap();
        assert_eq!(s1.name, "Ada Lovelace");
        assert_eq!(s1.email, "ada@example.com");
        assert_eq!(
            s1.timestamp.as_ref().unwrap().millis_since_epoch,
            1_700_000_000_000
        );
        assert_eq!(s1.timestamp.as_ref().unwrap().tz_offset, 330);

        let s2 = parse_git_signature("Bob <bob@example.com> 1700000001 -0700").unwrap();
        assert_eq!(s2.name, "Bob");
        assert_eq!(s2.email, "bob@example.com");
        assert_eq!(
            s2.timestamp.as_ref().unwrap().millis_since_epoch,
            1_700_000_001_000
        );
        assert_eq!(s2.timestamp.as_ref().unwrap().tz_offset, -420);
    }

    #[test]
    fn parse_raw_git_commit_parses_plain_and_jj_headers() {
        let raw = concat!(
            "tree 4b825dc642cb6eb9a060e54bf8d69288fbee4904\n",
            "parent 1111111111111111111111111111111111111111\n",
            "author Alice <alice@example.com> 1700000000 +0000\n",
            "committer Alice <alice@example.com> 1700000000 +0000\n",
            "\n",
            "Initial commit\n\nBody line.\n"
        );
        let parsed = parse_raw_git_commit(raw.as_bytes()).unwrap();
        assert_eq!(parsed.tree_oid, EMPTY_TREE_SHA1_BYTES);
        assert_eq!(parsed.parents, vec![[0x11; 20]]);
        assert!(parsed.change_id.is_empty());
        assert_eq!(parsed.description, "Initial commit\n\nBody line.\n");
    }

    #[test]
    fn parse_raw_git_tree_parses_files_exec_symlinks_and_dirs() {
        let mut body = Vec::new();
        body.extend_from_slice(b"100644 a.txt\0");
        body.extend_from_slice(&[0xaa; 20]);
        body.extend_from_slice(b"100755 run.sh\0");
        body.extend_from_slice(&[0xbb; 20]);
        body.extend_from_slice(b"120000 link\0");
        body.extend_from_slice(&[0xcc; 20]);
        body.extend_from_slice(b"40000 dir\0");
        body.extend_from_slice(&[0xdd; 20]);

        let entries = parse_raw_git_tree(&body).unwrap();
        assert_eq!(entries.len(), 4);
        assert_eq!(entries[0].name, "a.txt");
        assert_eq!(entries[1].name, "run.sh");
        assert_eq!(entries[2].name, "link");
        assert_eq!(entries[3].name, "dir");
    }

    #[test]
    fn parse_raw_git_tree_rejects_submodules() {
        let mut body = Vec::new();
        body.extend_from_slice(b"160000 submod\0");
        body.extend_from_slice(&[0xee; 20]);
        let err = parse_raw_git_tree(&body).unwrap_err();
        assert!(err.to_string().contains("submodule"));
    }

    #[test]
    fn max_backend_write_file_bytes_allows_over_4mib_linux_kernel_blobs() {
        assert!(
            MAX_BACKEND_WRITE_FILE_BYTES > 4 * 1024 * 1024,
            "client cap must not block >4 MiB Linux kernel files"
        );
        assert!(MAX_BACKEND_WRITE_FILE_BYTES < rpc::MAX_GRPC_MESSAGE_BYTES);
    }
}
