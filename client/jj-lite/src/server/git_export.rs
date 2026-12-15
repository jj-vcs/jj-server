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

use std::collections::{HashMap, HashSet, VecDeque};
use std::env;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use anyhow::{anyhow, bail, Context, Result};
use clap::Args;
use jjserver_proto::commit_store::backend::{
    tree_value, Commit, ReadCommitRequest, ReadFileRequest, ReadSymlinkRequest, ReadTreeRequest,
    Signature, TreeEntry,
};
use jjserver_proto::commit_store::op_store::{
    GetOpHeadsRequest, ReadOperationRequest, ReadViewRequest, RefTarget, View,
};
use jjserver_proto::jjserver::v1::QueryRequest;
use serde::Serialize;
use sha1::{Digest, Sha1};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::task::JoinSet;

use crate::rpc::{self, TokenAuthedChannel};
use crate::server::git_import::{
    EMPTY_TREE_SHA1_BYTES, ROOT_COMMIT_SHA1_BYTES, ROOT_OPERATION_ID_BYTES,
};

const EMPTY_STRING_PLACEHOLDER: &str = "JJ_EMPTY_STRING";
const JJ_CONFLICT_README_FILE_NAME: &str = "JJ-CONFLICT-README";

#[derive(Debug, Args)]
pub struct GitExportArgs {
    /// gRPC endpoint URL for jj-server (falls back to JJ_SERVER_URL).
    #[arg(long)]
    pub server: Option<String>,

    /// jj-server project identifier (falls back to JJ_SERVER_PROJECT).
    #[arg(long)]
    pub project: Option<String>,

    /// Repository identifier within the project (falls back to JJ_SERVER_REPO).
    #[arg(long)]
    pub repo: Option<String>,

    /// Revision expression, bookmark name, or 40-char commit SHA-1 hex ID to export.
    #[arg(long)]
    pub rev: String,

    /// Target Git repository path (bare or non-bare) or remote URL to push to.
    #[arg(long)]
    pub remote: String,

    /// Destination Git branch name (e.g. `main` or `feature/foo`).
    #[arg(long)]
    pub branch: String,

    /// Optional Bearer token file path (falls back to JJ_SERVER_TOKEN_FILE, then
    /// JJ_SERVER_ACTOR_TOKEN / ATE trust bundle).
    #[arg(long = "token-file")]
    pub token_file: Option<PathBuf>,

    /// Force-update the remote branch when non-fast-forward.
    #[arg(long, default_value_t = false)]
    pub force: bool,

    /// Maximum concurrent gRPC object fetches (1..=64).
    #[arg(long, default_value_t = 16)]
    pub concurrency: usize,
}

#[derive(Debug, Serialize)]
pub struct GitExportSummary {
    pub project_id: String,
    pub repo_id: String,
    pub rev: String,
    pub commit_id: String,
    pub remote: String,
    pub branch: String,
    pub commits_exported: usize,
    pub trees_exported: usize,
    pub blobs_exported: usize,
    pub symlinks_exported: usize,
    pub bytes_exported: u64,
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

fn is_root_commit_id(id: &[u8]) -> bool {
    !id.is_empty() && id.iter().all(|&b| b == 0)
}

pub fn encode_change_id_reverse_hex(id: &[u8]) -> String {
    let mut out = String::with_capacity(id.len() * 2);
    for &b in id {
        out.push((b'z' - (b >> 4)) as char);
        out.push((b'z' - (b & 0x0f)) as char);
    }
    out
}

fn git_sha1_object(kind: &str, body: &[u8]) -> [u8; 20] {
    let mut hasher = Sha1::new();
    hasher.update(format!("{kind} {}\0", body.len()).as_bytes());
    hasher.update(body);
    hasher.finalize().into()
}

fn is_dir_entry(entry: &TreeEntry) -> bool {
    matches!(
        entry.value.as_ref().and_then(|v| v.value.as_ref()),
        Some(tree_value::Value::TreeId(_))
    )
}

/// Exact Git `base_name_compare` ordering matching `jj-server/src/hash_utils.rs`.
fn compare_git_tree_entries(a: &TreeEntry, b: &TreeEntry) -> std::cmp::Ordering {
    let a_bytes = a.name.as_bytes();
    let b_bytes = b.name.as_bytes();
    let a_dir = is_dir_entry(a);
    let b_dir = is_dir_entry(b);
    let min_len = a_bytes.len().min(b_bytes.len());
    for i in 0..min_len {
        if a_bytes[i] != b_bytes[i] {
            return a_bytes[i].cmp(&b_bytes[i]);
        }
    }
    let c1: i32 = if a_bytes.len() > min_len {
        i32::from(a_bytes[min_len])
    } else if a_dir {
        i32::from(b'/')
    } else {
        -1
    };
    let c2: i32 = if b_bytes.len() > min_len {
        i32::from(b_bytes[min_len])
    } else if b_dir {
        i32::from(b'/')
    } else {
        -1
    };
    c1.cmp(&c2)
}

fn format_git_signature(sig: Option<&Signature>) -> String {
    let sanitize = |s: &str| -> String {
        let cleaned = s.replace(['<', '>'], "").replace('\n', " ");
        if cleaned.is_empty() {
            EMPTY_STRING_PLACEHOLDER.to_string()
        } else {
            cleaned
        }
    };
    let (name, email, secs, tz_mins) = match sig {
        Some(s) => {
            let (ms, tz) = s
                .timestamp
                .as_ref()
                .map_or((0, 0), |t| (t.millis_since_epoch, t.tz_offset));
            (
                sanitize(&s.name),
                sanitize(&s.email),
                ms.div_euclid(1000),
                tz,
            )
        }
        None => (
            EMPTY_STRING_PLACEHOLDER.to_string(),
            EMPTY_STRING_PLACEHOLDER.to_string(),
            0,
            0,
        ),
    };
    let sign = if tz_mins < 0 { '-' } else { '+' };
    let abs_tz = tz_mins.abs();
    let hours = abs_tz / 60;
    let mins = abs_tz % 60;
    format!("{name} <{email}> {secs} {sign}{hours:02}{mins:02}")
}

fn write_git_extra_header(buf: &mut Vec<u8>, key: &str, value: &str) {
    buf.extend_from_slice(key.as_bytes());
    buf.push(b' ');
    let continued = value.replace('\n', "\n ");
    buf.extend_from_slice(continued.as_bytes());
    buf.push(b'\n');
}

/// Validates that `commit` has a single resolved root tree and no conflict metadata.
pub fn refuse_if_conflicted_commit(commit: &Commit, commit_hex: &str) -> Result<[u8; 20]> {
    if commit.root_tree_id.is_empty() {
        bail!("refusing to export commit {commit_hex}: commit has no root_tree_id");
    }
    if commit.root_tree_id.len() > 1 {
        bail!(
            "refusing to export conflicted commit {commit_hex}: commit has {} root_tree_ids (resolve conflicts before git-export)",
            commit.root_tree_id.len()
        );
    }
    if commit.conflict_labels.iter().any(|l| !l.is_empty()) {
        bail!(
            "refusing to export conflicted commit {commit_hex}: commit carries conflict_labels {:?}",
            commit.conflict_labels
        );
    }
    let root_bytes = &commit.root_tree_id[0];
    if root_bytes.len() != 20 {
        bail!(
            "commit {commit_hex} root_tree_id length {} != 20 (SHA-1)",
            root_bytes.len()
        );
    }
    let mut out = [0u8; 20];
    out.copy_from_slice(root_bytes);
    Ok(out)
}

/// Refuses any tree containing Jujutsu conflict artifacts (`.jjconflict-*`, `JJ-CONFLICT-README`,
/// or `TreeValue::ConflictId`).
pub fn refuse_if_conflicted_tree_entries(
    commit_hex: &str,
    tree_path: &str,
    entries: &[TreeEntry],
) -> Result<()> {
    for entry in entries {
        if entry.name.starts_with(".jjconflict") || entry.name == JJ_CONFLICT_README_FILE_NAME {
            let full = if tree_path.is_empty() {
                entry.name.clone()
            } else {
                format!("{tree_path}/{}", entry.name)
            };
            bail!(
                "refusing to export conflicted commit {commit_hex}: tree contains Jujutsu conflict entry {full:?}"
            );
        }
        if matches!(
            entry.value.as_ref().and_then(|v| v.value.as_ref()),
            Some(tree_value::Value::ConflictId(_))
        ) {
            let full = if tree_path.is_empty() {
                entry.name.clone()
            } else {
                format!("{tree_path}/{}", entry.name)
            };
            bail!(
                "refusing to export conflicted commit {commit_hex}: tree contains raw ConflictId at {full:?}"
            );
        }
    }
    Ok(())
}

/// Serializes clean `entries` into canonical Git tree bytes and verifies the SHA-1 digest.
pub fn serialize_git_tree_bytes(entries: &[TreeEntry]) -> Result<(Vec<u8>, [u8; 20])> {
    let mut sorted = entries.to_vec();
    sorted.sort_by(compare_git_tree_entries);

    let mut body = Vec::new();
    for entry in &sorted {
        if entry.name.is_empty() || entry.name.contains('/') || entry.name.contains('\0') {
            bail!("invalid tree entry name {:?}", entry.name);
        }
        let val = entry
            .value
            .as_ref()
            .and_then(|v| v.value.as_ref())
            .with_context(|| format!("missing TreeValue for {:?}", entry.name))?;
        let (mode_str, oid_bytes): (&str, &[u8]) = match val {
            tree_value::Value::File(f) => {
                let mode = if f.executable { "100755" } else { "100644" };
                (mode, &f.id)
            }
            tree_value::Value::SymlinkId(id) => ("120000", id),
            tree_value::Value::TreeId(id) => ("40000", id),
            tree_value::Value::ConflictId(_) => {
                bail!(
                    "refusing to serialize ConflictId tree entry {:?}",
                    entry.name
                );
            }
        };
        if oid_bytes.len() != 20 {
            bail!(
                "tree entry {:?} OID length {} != 20 (SHA-1)",
                entry.name,
                oid_bytes.len()
            );
        }
        body.extend_from_slice(mode_str.as_bytes());
        body.push(b' ');
        body.extend_from_slice(entry.name.as_bytes());
        body.push(0);
        body.extend_from_slice(oid_bytes);
    }

    let hash = git_sha1_object("tree", &body);
    Ok((body, hash))
}

/// Serializes an unconflicted `Commit` into canonical Git commit body bytes matching
/// `jj-server/src/hash_utils.rs::serialize_and_hash_git_commit_with_primary_tree`.
pub fn serialize_clean_git_commit_bytes(
    commit: &Commit,
    commit_hex: &str,
) -> Result<(Vec<u8>, [u8; 20])> {
    let root_tree = refuse_if_conflicted_commit(commit, commit_hex)?;

    let mut body = Vec::new();
    body.extend_from_slice(b"tree ");
    body.extend_from_slice(hex::encode(root_tree).as_bytes());
    body.push(b'\n');

    for parent in &commit.parent_commit_ids {
        if parent.is_empty() || is_root_commit_id(parent) {
            continue;
        }
        if parent.len() != 20 {
            bail!(
                "commit {commit_hex} parent_commit_id length {} != 20",
                parent.len()
            );
        }
        body.extend_from_slice(b"parent ");
        body.extend_from_slice(hex::encode(parent).as_bytes());
        body.push(b'\n');
    }

    body.extend_from_slice(b"author ");
    body.extend_from_slice(format_git_signature(commit.author.as_ref()).as_bytes());
    body.push(b'\n');

    body.extend_from_slice(b"committer ");
    body.extend_from_slice(format_git_signature(commit.committer.as_ref()).as_bytes());
    body.push(b'\n');

    if !commit.change_id.is_empty() {
        let rev_hex = encode_change_id_reverse_hex(&commit.change_id);
        write_git_extra_header(&mut body, "change-id", &rev_hex);
    }
    if let Some(ref sig) = commit.secure_sig {
        if !sig.is_empty() {
            if let Ok(sig_str) = std::str::from_utf8(sig) {
                write_git_extra_header(&mut body, "gpgsig", sig_str);
            }
        }
    }

    body.push(b'\n');
    body.extend_from_slice(commit.description.as_bytes());

    let hash = git_sha1_object("commit", &body);
    Ok((body, hash))
}

fn looks_like_remote_url(raw: &str) -> bool {
    if raw.contains("://") {
        return true;
    }
    // SCP-style git URL: user@host:path (colon before any slash).
    if let Some(colon) = raw.find(':') {
        let prefix = &raw[..colon];
        if !prefix.is_empty() && !prefix.contains('/') && prefix.contains('@') {
            return true;
        }
    }
    false
}

fn resolve_remote_target(raw: &str, cwd: &Path) -> String {
    let trimmed = raw.trim();
    if looks_like_remote_url(trimmed) {
        return trimmed.to_string();
    }
    let p = Path::new(trimmed);
    let abs = if p.is_absolute() {
        p.to_path_buf()
    } else {
        cwd.join(p)
    };
    abs.to_string_lossy().into_owned()
}

async fn run_git_bare_checked(git_dir: &Path, args: &[&str]) -> Result<String> {
    let out = Command::new("git")
        .arg("--git-dir")
        .arg(git_dir)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .await
        .with_context(|| format!("run git {:?} in {}", args, git_dir.display()))?;
    if !out.status.success() {
        bail!(
            "git {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    String::from_utf8(out.stdout).context("git stdout was not UTF-8")
}

async fn git_object_exists(git_dir: &Path, spec: &str) -> bool {
    Command::new("git")
        .arg("--git-dir")
        .arg(git_dir)
        .args(["cat-file", "-e", spec])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .map(|s| s.success())
        .unwrap_or(false)
}

async fn git_write_raw_object(
    git_dir: &Path,
    kind: &str,
    body: &[u8],
    expected_oid: [u8; 20],
) -> Result<()> {
    let mut child = Command::new("git")
        .arg("--git-dir")
        .arg(git_dir)
        .args(["hash-object", "-t", kind, "-w", "--stdin"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .with_context(|| format!("spawn git hash-object -t {kind} -w --stdin"))?;

    if let Some(mut stdin) = child.stdin.take() {
        stdin
            .write_all(body)
            .await
            .with_context(|| format!("write {kind} body to git hash-object"))?;
        stdin.shutdown().await?;
    }

    let out = child
        .wait_with_output()
        .await
        .with_context(|| format!("wait for git hash-object -t {kind}"))?;
    if !out.status.success() {
        bail!(
            "git hash-object -t {kind} failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }

    let got_hex = String::from_utf8_lossy(&out.stdout)
        .trim()
        .to_ascii_lowercase();
    let expected_hex = hex::encode(expected_oid);
    if got_hex != expected_hex {
        bail!(
            "Git SHA-1 parity mismatch writing {kind}: expected {expected_hex}, git computed {got_hex}"
        );
    }
    Ok(())
}

async fn load_merged_views(svc: &TokenAuthedChannel, repo_id: &str) -> Result<Vec<View>> {
    let heads = rpc::op_get_op_heads(
        svc,
        GetOpHeadsRequest {
            repo_id: repo_id.to_string(),
        },
    )
    .await
    .map_err(|s| format_status("OpStoreService.GetOpHeads", s))?
    .op_head_ids;

    let effective = if heads.is_empty() {
        vec![ROOT_OPERATION_ID_BYTES.to_vec()]
    } else {
        heads
    };

    let mut views = Vec::with_capacity(effective.len());
    for op_id in effective {
        let op = rpc::op_read_operation(
            svc,
            ReadOperationRequest {
                repo_id: repo_id.to_string(),
                operation_id: op_id,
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
        views.push(view);
    }
    Ok(views)
}

fn single_ref_target_oid(target: &RefTarget, bookmark: &str) -> Result<[u8; 20]> {
    if !target.removes.is_empty() || target.adds.len() != 1 {
        bail!(
            "bookmark {bookmark:?} is conflicted or absent (adds={}, removes={}); resolve before git-export",
            target.adds.len(),
            target.removes.len()
        );
    }
    let bytes = &target.adds[0].commit_id;
    if bytes.len() != 20 {
        bail!("bookmark {bookmark:?} target length {} != 20", bytes.len());
    }
    let mut out = [0u8; 20];
    out.copy_from_slice(bytes);
    Ok(out)
}

async fn resolve_revision_commit_id(
    svc: &TokenAuthedChannel,
    repo_id: &str,
    rev: &str,
) -> Result<[u8; 20]> {
    let trimmed = rev.trim();
    if trimmed.is_empty() {
        bail!("--rev must not be empty");
    }

    // 1. Direct 40-char SHA-1 hex commit ID.
    if trimmed.len() == 40 && trimmed.chars().all(|c| c.is_ascii_hexdigit()) {
        let bytes = hex::decode(trimmed).context("decode 40-char commit hex")?;
        let mut out = [0u8; 20];
        out.copy_from_slice(&bytes);
        return Ok(out);
    }

    let views = load_merged_views(svc, repo_id).await?;

    // 2. Exact local bookmark lookup across current view(s).
    let mut bookmark_targets: Vec<[u8; 20]> = Vec::new();
    for view in &views {
        if let Some(target) = view.local_bookmarks.get(trimmed) {
            let oid = single_ref_target_oid(target, trimmed)?;
            if !bookmark_targets.contains(&oid) {
                bookmark_targets.push(oid);
            }
        }
    }
    if bookmark_targets.len() == 1 {
        return Ok(bookmark_targets[0]);
    } else if bookmark_targets.len() > 1 {
        bail!("bookmark {trimmed:?} diverges across concurrent operation heads; reconcile first");
    }

    // 3. Evaluate revset expression through an existing server workspace if one exists.
    let existing_ws = views
        .iter()
        .flat_map(|v| v.wc_commit_ids.keys())
        .next()
        .cloned();
    if let Some(ws_name) = existing_ws {
        let ws_id = format!("{repo_id}/{ws_name}");
        if let Ok(qresp) = rpc::query_with_channel(
            svc,
            QueryRequest {
                workspace_id: ws_id,
                min_seq: 0,
                command: "resolve".to_string(),
                args: vec![trimmed.to_string()],
                max_bytes: 4096,
            },
        )
        .await
        {
            if qresp.resolved_commit_ids.len() == 1 {
                let bytes = hex::decode(qresp.resolved_commit_ids[0].trim())
                    .context("decode resolved commit hex")?;
                if bytes.len() == 20 {
                    let mut out = [0u8; 20];
                    out.copy_from_slice(&bytes);
                    return Ok(out);
                }
            } else if qresp.resolved_commit_ids.len() > 1 {
                bail!(
                    "revision {trimmed:?} resolved to {} commits; specify a single commit or bookmark",
                    qresp.resolved_commit_ids.len()
                );
            }
        }
    }

    // 4. Unique hex prefix search across commits reachable from view heads.
    if (4..40).contains(&trimmed.len()) && trimmed.chars().all(|c| c.is_ascii_hexdigit()) {
        let needle = trimmed.to_ascii_lowercase();
        let mut queue: VecDeque<[u8; 20]> = VecDeque::new();
        let mut visited: HashSet<[u8; 20]> = HashSet::new();
        for view in &views {
            for h in &view.head_ids {
                if h.len() == 20 {
                    let mut arr = [0u8; 20];
                    arr.copy_from_slice(h);
                    if arr != ROOT_COMMIT_SHA1_BYTES && visited.insert(arr) {
                        queue.push_back(arr);
                    }
                }
            }
        }
        let mut matches = Vec::new();
        while let Some(cid) = queue.pop_front() {
            if hex::encode(cid).starts_with(&needle) {
                matches.push(cid);
            }
            if let Ok(resp) = rpc::backend_read_commit(
                svc,
                ReadCommitRequest {
                    repo_id: repo_id.to_string(),
                    commit_id: cid.to_vec(),
                },
            )
            .await
            {
                if let Some(commit) = resp.commit {
                    for p in commit.parent_commit_ids {
                        if p.len() == 20 {
                            let mut parr = [0u8; 20];
                            parr.copy_from_slice(&p);
                            if parr != ROOT_COMMIT_SHA1_BYTES && visited.insert(parr) {
                                queue.push_back(parr);
                            }
                        }
                    }
                }
            }
        }
        if matches.len() == 1 {
            return Ok(matches[0]);
        } else if matches.len() > 1 {
            bail!(
                "commit prefix {trimmed:?} is ambiguous ({} matches)",
                matches.len()
            );
        }
    }

    bail!("failed to resolve revision {trimmed:?} in repository {repo_id:?}")
}

fn topo_sort_commits(commits: &HashMap<[u8; 20], Commit>) -> Result<Vec<[u8; 20]>> {
    let mut in_degree: HashMap<[u8; 20], usize> = HashMap::with_capacity(commits.len());
    let mut children: HashMap<[u8; 20], Vec<[u8; 20]>> = HashMap::with_capacity(commits.len());

    for (&cid, commit) in commits {
        in_degree.entry(cid).or_insert(0);
        for p in &commit.parent_commit_ids {
            if p.len() == 20 {
                let mut parr = [0u8; 20];
                parr.copy_from_slice(p);
                if commits.contains_key(&parr) {
                    *in_degree.entry(cid).or_insert(0) += 1;
                    children.entry(parr).or_default().push(cid);
                }
            }
        }
    }

    let mut ready: VecDeque<[u8; 20]> = in_degree
        .iter()
        .filter(|(_, &deg)| deg == 0)
        .map(|(&cid, _)| cid)
        .collect();

    let mut ordered = Vec::with_capacity(commits.len());
    while let Some(cid) = ready.pop_front() {
        ordered.push(cid);
        if let Some(ch_list) = children.get(&cid) {
            for &ch in ch_list {
                if let Some(deg) = in_degree.get_mut(&ch) {
                    *deg -= 1;
                    if *deg == 0 {
                        ready.push_back(ch);
                    }
                }
            }
        }
    }

    if ordered.len() != commits.len() {
        bail!("commit parent graph contains a cycle");
    }
    Ok(ordered)
}

enum ExportLeafOutcome {
    Blob(usize),
    Symlink(usize),
}

struct ExportMetrics {
    trees_exported: usize,
    blobs_exported: usize,
    symlinks_exported: usize,
    bytes_exported: u64,
}

async fn drain_export_leaf(
    in_flight: &mut JoinSet<Result<ExportLeafOutcome>>,
    metrics: &mut ExportMetrics,
) -> Result<()> {
    if let Some(joined) = in_flight.join_next().await {
        match joined.context("export task panicked")?? {
            ExportLeafOutcome::Blob(sz) => {
                metrics.blobs_exported += 1;
                metrics.bytes_exported += sz as u64;
            }
            ExportLeafOutcome::Symlink(sz) => {
                metrics.symlinks_exported += 1;
                metrics.bytes_exported += sz as u64;
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn export_tree_graph(
    svc: &TokenAuthedChannel,
    repo_id: &str,
    commit_hex: &str,
    root_tree_oid: [u8; 20],
    staging_dir: &Path,
    concurrency: usize,
    exported_blobs: &mut HashSet<[u8; 20]>,
    exported_symlinks: &mut HashSet<[u8; 20]>,
    exported_trees: &mut HashSet<[u8; 20]>,
    metrics: &mut ExportMetrics,
) -> Result<()> {
    if root_tree_oid == EMPTY_TREE_SHA1_BYTES {
        // Ensure empty tree object is present in staging git ODB.
        if exported_trees.insert(EMPTY_TREE_SHA1_BYTES) {
            git_write_raw_object(staging_dir, "tree", &[], EMPTY_TREE_SHA1_BYTES).await?;
            metrics.trees_exported += 1;
        }
        return Ok(());
    }
    if exported_trees.contains(&root_tree_oid) {
        return Ok(());
    }

    // Iterative DFS collecting trees while streaming blobs/symlinks with bounded concurrency.
    let mut visit_stack: Vec<([u8; 20], String)> = vec![(root_tree_oid, String::new())];
    let mut pending_trees: Vec<([u8; 20], Vec<TreeEntry>)> = Vec::new();
    let mut visited_in_walk: HashSet<[u8; 20]> = HashSet::new();

    let mut in_flight: JoinSet<Result<ExportLeafOutcome>> = JoinSet::new();

    while let Some((tree_oid, tree_path)) = visit_stack.pop() {
        if exported_trees.contains(&tree_oid) || !visited_in_walk.insert(tree_oid) {
            continue;
        }
        let tree_hex = hex::encode(tree_oid);
        if git_object_exists(staging_dir, &format!("{tree_hex}^{{tree}}")).await {
            exported_trees.insert(tree_oid);
            continue;
        }

        let rt = rpc::backend_read_tree(
            svc,
            ReadTreeRequest {
                repo_id: repo_id.to_string(),
                tree_id: tree_oid.to_vec(),
                path: tree_path.clone(),
            },
        )
        .await
        .map_err(|s| format_status("BackendService.ReadTree", s))?;

        refuse_if_conflicted_tree_entries(commit_hex, &tree_path, &rt.entries)?;

        for entry in &rt.entries {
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
                    if sub_bytes.len() != 20 {
                        bail!(
                            "subtree {child_path:?} OID length {} != 20",
                            sub_bytes.len()
                        );
                    }
                    let mut sub_oid = [0u8; 20];
                    sub_oid.copy_from_slice(sub_bytes);
                    if !exported_trees.contains(&sub_oid) && !visited_in_walk.contains(&sub_oid) {
                        visit_stack.push((sub_oid, child_path));
                    }
                }
                tree_value::Value::File(f) => {
                    if f.id.len() != 20 {
                        bail!("file {child_path:?} OID length {} != 20", f.id.len());
                    }
                    let mut blob_oid = [0u8; 20];
                    blob_oid.copy_from_slice(&f.id);
                    if exported_blobs.insert(blob_oid) {
                        let blob_hex = hex::encode(blob_oid);
                        if git_object_exists(staging_dir, &format!("{blob_hex}^{{blob}}")).await {
                            continue;
                        }
                        while in_flight.len() >= concurrency {
                            drain_export_leaf(&mut in_flight, metrics).await?;
                        }
                        let svc_c = svc.clone();
                        let repo_c = repo_id.to_string();
                        let dir_c = staging_dir.to_path_buf();
                        in_flight.spawn(async move {
                            let bytes = rpc::backend_read_file(
                                &svc_c,
                                ReadFileRequest {
                                    repo_id: repo_c,
                                    file_id: blob_oid.to_vec(),
                                },
                            )
                            .await
                            .map_err(|s| format_status("BackendService.ReadFile", s))?;
                            git_write_raw_object(&dir_c, "blob", &bytes, blob_oid).await?;
                            Ok(ExportLeafOutcome::Blob(bytes.len()))
                        });
                    }
                }
                tree_value::Value::SymlinkId(sym_bytes) => {
                    if sym_bytes.len() != 20 {
                        bail!(
                            "symlink {child_path:?} OID length {} != 20",
                            sym_bytes.len()
                        );
                    }
                    let mut sym_oid = [0u8; 20];
                    sym_oid.copy_from_slice(sym_bytes);
                    if exported_symlinks.insert(sym_oid) {
                        let sym_hex = hex::encode(sym_oid);
                        if git_object_exists(staging_dir, &format!("{sym_hex}^{{blob}}")).await {
                            continue;
                        }
                        while in_flight.len() >= concurrency {
                            drain_export_leaf(&mut in_flight, metrics).await?;
                        }
                        let svc_c = svc.clone();
                        let repo_c = repo_id.to_string();
                        let dir_c = staging_dir.to_path_buf();
                        in_flight.spawn(async move {
                            let resp = rpc::backend_read_symlink(
                                &svc_c,
                                ReadSymlinkRequest {
                                    repo_id: repo_c,
                                    symlink_id: sym_oid.to_vec(),
                                },
                            )
                            .await
                            .map_err(|s| format_status("BackendService.ReadSymlink", s))?;
                            let target_bytes = resp.target.into_bytes();
                            git_write_raw_object(&dir_c, "blob", &target_bytes, sym_oid).await?;
                            Ok(ExportLeafOutcome::Symlink(target_bytes.len()))
                        });
                    }
                }
                tree_value::Value::ConflictId(_) => {
                    bail!(
                        "refusing to export conflicted commit {commit_hex}: raw ConflictId at {child_path:?}"
                    );
                }
            }
        }

        pending_trees.push((tree_oid, rt.entries));
    }

    while !in_flight.is_empty() {
        drain_export_leaf(&mut in_flight, metrics).await?;
    }

    // Write trees in reverse discovery order (children before parents).
    for (tree_oid, entries) in pending_trees.into_iter().rev() {
        let (raw_body, computed_oid) = serialize_git_tree_bytes(&entries)?;
        if computed_oid != tree_oid {
            bail!(
                "tree SHA-1 mismatch during git-export of {commit_hex}: server tree={}, serialized={}",
                hex::encode(tree_oid),
                hex::encode(computed_oid)
            );
        }
        git_write_raw_object(staging_dir, "tree", &raw_body, tree_oid).await?;
        exported_trees.insert(tree_oid);
        metrics.trees_exported += 1;
        metrics.bytes_exported += raw_body.len() as u64;
    }

    Ok(())
}

pub async fn exec_git_export(cmd: GitExportArgs, cwd: &Path) -> Result<i32> {
    let server = non_empty_opt_or_env(cmd.server, "JJ_SERVER_URL")
        .context("missing --server (or JJ_SERVER_URL environment variable)")?;
    let project = non_empty_opt_or_env(cmd.project, "JJ_SERVER_PROJECT")
        .context("missing --project (or JJ_SERVER_PROJECT environment variable)")?;
    let repo = non_empty_opt_or_env(cmd.repo, "JJ_SERVER_REPO")
        .context("missing --repo (or JJ_SERVER_REPO environment variable)")?;

    let branch = cmd
        .branch
        .trim()
        .strip_prefix("refs/heads/")
        .unwrap_or(cmd.branch.trim())
        .to_string();
    if branch.is_empty() {
        bail!("--branch must not be empty");
    }
    let remote = resolve_remote_target(&cmd.remote, cwd);
    if remote.is_empty() {
        bail!("--remote must not be empty");
    }
    let concurrency = cmd.concurrency.clamp(1, 64);

    let svc = rpc::authed_channel_with_token_file(&server, cmd.token_file.as_deref()).await?;

    // 1. Resolve --rev to a concrete 20-byte commit ID.
    let target_oid = resolve_revision_commit_id(&svc, &repo, &cmd.rev).await?;
    let target_hex = hex::encode(target_oid);

    // 2. Fetch and immediately validate the target commit before touching Git or staging disk.
    let target_commit = rpc::backend_read_commit(
        &svc,
        ReadCommitRequest {
            repo_id: repo.clone(),
            commit_id: target_oid.to_vec(),
        },
    )
    .await
    .map_err(|s| format_status("BackendService.ReadCommit", s))?
    .commit
    .with_context(|| format!("ReadCommit returned empty commit for {target_hex}"))?;

    let target_root_tree = refuse_if_conflicted_commit(&target_commit, &target_hex)?;
    if target_root_tree != EMPTY_TREE_SHA1_BYTES {
        let rt = rpc::backend_read_tree(
            &svc,
            ReadTreeRequest {
                repo_id: repo.clone(),
                tree_id: target_root_tree.to_vec(),
                path: String::new(),
            },
        )
        .await
        .map_err(|s| format_status("BackendService.ReadTree", s))?;
        refuse_if_conflicted_tree_entries(&target_hex, "", &rt.entries)?;
    }

    // 3. Create an isolated bare staging Git repository in $TMPDIR and pre-fetch existing remote
    //    refs.
    let staging = tempfile::Builder::new()
        .prefix("jj-server-git-export-")
        .tempdir()
        .context("create temporary bare Git staging directory")?;
    let init_out = Command::new("git")
        .args(["init", "--bare", "--quiet"])
        .arg(staging.path())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .await
        .context("spawn git init --bare")?;
    if !init_out.status.success() {
        bail!(
            "git init --bare failed: {}",
            String::from_utf8_lossy(&init_out.stderr).trim()
        );
    }

    // Validate destination branch ref name using git's own rules.
    let full_ref = format!("refs/heads/{branch}");
    run_git_bare_checked(staging.path(), &["check-ref-format", &full_ref])
        .await
        .with_context(|| format!("invalid destination branch name {branch:?}"))?;

    // Best-effort pre-fetch existing commits from remote so incremental exports avoid
    // re-downloading ancestors already present on the remote.
    let _ = Command::new("git")
        .arg("--git-dir")
        .arg(staging.path())
        .args([
            "fetch",
            "--quiet",
            "--no-tags",
            &remote,
            "+refs/heads/*:refs/remotes/export/*",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await;

    // 4. Walk missing ancestor commits from target_oid and refuse any conflicted commit in the
    //    graph.
    let mut commits_to_export: HashMap<[u8; 20], Commit> = HashMap::new();
    let mut queue: VecDeque<[u8; 20]> = VecDeque::new();
    if !git_object_exists(staging.path(), &format!("{target_hex}^{{commit}}")).await {
        commits_to_export.insert(target_oid, target_commit);
        queue.push_back(target_oid);
    }

    while let Some(cid) = queue.pop_front() {
        let parents: Vec<Vec<u8>> = commits_to_export
            .get(&cid)
            .map(|c| c.parent_commit_ids.clone())
            .unwrap_or_default();
        for p in parents {
            if p.is_empty() || is_root_commit_id(&p) {
                continue;
            }
            if p.len() != 20 {
                bail!(
                    "parent commit ID length {} != 20 while walking {}",
                    p.len(),
                    hex::encode(cid)
                );
            }
            let mut p_oid = [0u8; 20];
            p_oid.copy_from_slice(&p);
            if commits_to_export.contains_key(&p_oid) {
                continue;
            }
            let p_hex = hex::encode(p_oid);
            if git_object_exists(staging.path(), &format!("{p_hex}^{{commit}}")).await {
                continue;
            }
            let p_commit = rpc::backend_read_commit(
                &svc,
                ReadCommitRequest {
                    repo_id: repo.clone(),
                    commit_id: p_oid.to_vec(),
                },
            )
            .await
            .map_err(|s| format_status("BackendService.ReadCommit(ancestor)", s))?
            .commit
            .with_context(|| format!("ancestor commit {p_hex} not found on jj-server"))?;
            refuse_if_conflicted_commit(&p_commit, &p_hex)?;
            commits_to_export.insert(p_oid, p_commit);
            queue.push_back(p_oid);
        }
    }

    // 5. Export trees, blobs, symlinks, and commit objects in topological (parent-before-child)
    //    order.
    let ordered_commits = topo_sort_commits(&commits_to_export)?;
    let mut exported_blobs: HashSet<[u8; 20]> = HashSet::new();
    let mut exported_symlinks: HashSet<[u8; 20]> = HashSet::new();
    let mut exported_trees: HashSet<[u8; 20]> = HashSet::new();
    let mut metrics = ExportMetrics {
        trees_exported: 0,
        blobs_exported: 0,
        symlinks_exported: 0,
        bytes_exported: 0,
    };

    for cid in &ordered_commits {
        let commit = &commits_to_export[cid];
        let cid_hex = hex::encode(cid);
        let root_tree = refuse_if_conflicted_commit(commit, &cid_hex)?;
        export_tree_graph(
            &svc,
            &repo,
            &cid_hex,
            root_tree,
            staging.path(),
            concurrency,
            &mut exported_blobs,
            &mut exported_symlinks,
            &mut exported_trees,
            &mut metrics,
        )
        .await?;

        let (commit_body, computed_oid) = serialize_clean_git_commit_bytes(commit, &cid_hex)?;
        if computed_oid != *cid {
            bail!(
                "commit SHA-1 parity failure during git-export: server={}, serialized={}",
                cid_hex,
                hex::encode(computed_oid)
            );
        }
        git_write_raw_object(staging.path(), "commit", &commit_body, *cid).await?;
        metrics.bytes_exported += commit_body.len() as u64;
    }

    // 6. Push exact commit SHA-1 to destination branch on --remote.
    let refspec = format!("{target_hex}:{full_ref}");
    let mut push_args = vec!["push"];
    if cmd.force {
        push_args.push("--force");
    }
    push_args.push(&remote);
    push_args.push(&refspec);
    run_git_bare_checked(staging.path(), &push_args)
        .await
        .with_context(|| format!("push {target_hex} to {remote} ({full_ref})"))?;

    let summary = GitExportSummary {
        project_id: project,
        repo_id: repo,
        rev: cmd.rev,
        commit_id: target_hex,
        remote,
        branch,
        commits_exported: ordered_commits.len(),
        trees_exported: metrics.trees_exported,
        blobs_exported: metrics.blobs_exported,
        symlinks_exported: metrics.symlinks_exported,
        bytes_exported: metrics.bytes_exported,
    };
    println!("{}", serde_json::to_string(&summary)?);
    Ok(0)
}

#[cfg(test)]
mod tests {
    use jjserver_proto::commit_store::backend::{self as pb_backend, TreeValue};

    use super::*;

    #[test]
    fn refuses_commit_with_multiple_root_tree_ids() {
        let commit = Commit {
            commit_id: vec![0x11; 20],
            root_tree_id: vec![vec![0xaa; 20], vec![0xbb; 20], vec![0xcc; 20]],
            ..Default::default()
        };
        let err = refuse_if_conflicted_commit(&commit, &"11".repeat(20)).unwrap_err();
        assert!(err.to_string().contains("conflicted commit"));
        assert!(err.to_string().contains("3 root_tree_ids"));
    }

    #[test]
    fn refuses_commit_with_conflict_labels() {
        let commit = Commit {
            commit_id: vec![0x22; 20],
            root_tree_id: vec![EMPTY_TREE_SHA1_BYTES.to_vec()],
            conflict_labels: vec!["side 1".into(), "base".into(), "side 2".into()],
            ..Default::default()
        };
        let err = refuse_if_conflicted_commit(&commit, &"22".repeat(20)).unwrap_err();
        assert!(err.to_string().contains("conflict_labels"));
    }

    #[test]
    fn refuses_tree_with_jjconflict_or_conflict_id_entries() {
        let jjconflict_tree = vec![TreeEntry {
            name: ".jjconflict-side-0".into(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::TreeId(vec![0xaa; 20])),
            }),
        }];
        let err1 =
            refuse_if_conflicted_tree_entries(&"33".repeat(20), "", &jjconflict_tree).unwrap_err();
        assert!(err1.to_string().contains(".jjconflict-side-0"));

        let readme_tree = vec![TreeEntry {
            name: "JJ-CONFLICT-README".into(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(pb_backend::File {
                    id: vec![0xbb; 20],
                    executable: false,
                    copy_id: vec![],
                })),
            }),
        }];
        let err2 =
            refuse_if_conflicted_tree_entries(&"33".repeat(20), "", &readme_tree).unwrap_err();
        assert!(err2.to_string().contains("JJ-CONFLICT-README"));

        let conflict_id_tree = vec![TreeEntry {
            name: "broken.txt".into(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::ConflictId(vec![0xcc; 20])),
            }),
        }];
        let err3 = refuse_if_conflicted_tree_entries(&"33".repeat(20), "sub", &conflict_id_tree)
            .unwrap_err();
        assert!(err3.to_string().contains("ConflictId"));
    }

    #[test]
    fn tree_sort_matches_git_base_name_compare_directory_slash_rule() {
        // Git sorts `foo-bar` (file, '-'=45) < `foo` (dir, '/'=47) < `foo.txt` (file, '.'=46? wait:
        // '-'=45, '.'=46, '/'=47!) Specifically: '-' (0x2d=45) < '.' (0x2e=46) < '/' (0x2f=47) ->
        // foo-bar, foo.txt, foo/!
        let entries = vec![
            TreeEntry {
                name: "foo".into(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::TreeId(vec![0x01; 20])),
                }),
            },
            TreeEntry {
                name: "foo.txt".into(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::File(pb_backend::File {
                        id: vec![0x02; 20],
                        executable: false,
                        copy_id: vec![],
                    })),
                }),
            },
            TreeEntry {
                name: "foo-bar".into(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::File(pb_backend::File {
                        id: vec![0x03; 20],
                        executable: false,
                        copy_id: vec![],
                    })),
                }),
            },
        ];
        let (body, _) = serialize_git_tree_bytes(&entries).unwrap();
        let pos_dash = body.windows(7).position(|w| w == b"foo-bar").unwrap();
        let pos_dot = body.windows(7).position(|w| w == b"foo.txt").unwrap();
        let pos_dir = body.windows(10).position(|w| w == b"40000 foo\0").unwrap();
        assert!(pos_dash < pos_dot && pos_dot < pos_dir);
    }
}
