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

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::{symlink, PermissionsExt};
use std::path::{Component, Path, PathBuf};

use anyhow::{bail, Context, Result};
use ignore::gitignore::{Gitignore, GitignoreBuilder};
use jjserver_proto::jjserver::v1::{ChangeEntry, ChangeKind};
use sha1::{Digest, Sha1};

pub const EMPTY_TREE_SHA1_HEX: &str = "4b825dc642cb6eb9a060e54bf8d69288fbee4904";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeafEntry {
    File { content: Vec<u8>, executable: bool },
    Symlink { target: String },
}

/// Validates a slash-separated repository-relative path (no `..`, no leading `/`, no `.jj` or `.git`).
pub fn validate_rel_path(rel_path: &str) -> Result<()> {
    if rel_path.is_empty() {
        bail!("empty relative path");
    }
    if rel_path.starts_with('/') || rel_path.ends_with('/') {
        bail!("invalid relative path {rel_path:?}: leading/trailing '/' forbidden");
    }
    if rel_path.contains('\0') || rel_path.contains('\\') {
        bail!("invalid relative path {rel_path:?}: NUL or backslash forbidden");
    }
    for seg in rel_path.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." {
            bail!("invalid path segment {seg:?} in {rel_path:?}");
        }
        if seg == ".jj" || seg == ".git" {
            bail!("reserved VCS path segment {seg:?} in {rel_path:?}");
        }
    }
    Ok(())
}

/// Converts an absolute path inside `workspace_root` to a normalized POSIX relative path.
pub fn to_rel_posix_path(workspace_root: &Path, path: &Path) -> Option<String> {
    let stripped = path.strip_prefix(workspace_root).ok()?;
    let mut parts = Vec::new();
    for comp in stripped.components() {
        match comp {
            Component::Normal(os) => {
                let s = os.to_str()?;
                if s == ".jj" || s == ".git" {
                    return None;
                }
                parts.push(s);
            }
            _ => return None,
        }
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("/"))
    }
}

/// Builds a `Gitignore` matcher from `.gitignore` files inside `workspace_root`.
pub fn build_gitignore(workspace_root: &Path) -> Gitignore {
    let mut builder = GitignoreBuilder::new(workspace_root);
    add_gitignores_recursive(workspace_root, workspace_root, &mut builder);
    builder.build().unwrap_or_else(|_| Gitignore::empty())
}

fn add_gitignores_recursive(root: &Path, dir: &Path, builder: &mut GitignoreBuilder) {
    let gi_file = dir.join(".gitignore");
    if gi_file.is_file() {
        let _ = builder.add(&gi_file);
    }
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for ent in entries.flatten() {
        let name = ent.file_name();
        if name == ".jj" || name == ".git" {
            continue;
        }
        let Ok(ft) = ent.file_type() else {
            continue;
        };
        if ft.is_dir() && !ft.is_symlink() {
            let sub = ent.path();
            if sub.strip_prefix(root).is_ok() {
                add_gitignores_recursive(root, &sub, builder);
            }
        }
    }
}

/// Checks whether `abs_path` under `workspace_root` should be ignored (`.jj`, `.git`, or `.gitignore`).
pub fn is_ignored_path(
    workspace_root: &Path,
    gitignore: &Gitignore,
    abs_path: &Path,
    is_dir: bool,
) -> bool {
    let Ok(rel) = abs_path.strip_prefix(workspace_root) else {
        return true;
    };
    for comp in rel.components() {
        if let Component::Normal(os) = comp {
            if os == ".jj" || os == ".git" {
                return true;
            }
        }
    }
    if rel.as_os_str().is_empty() {
        return false;
    }
    gitignore
        .matched_path_or_any_parents(abs_path, is_dir)
        .is_ignore()
}

/// Ensures no ancestor component of `dst` inside `workspace_root` is a regular file or symlink,
/// removing conflicting file/symlink ancestors before creating parent directories.
fn ensure_parent_dirs_clean(workspace_root: &Path, dst: &Path) -> Result<()> {
    let rel = dst
        .strip_prefix(workspace_root)
        .context("dst must reside under workspace_root")?;
    let mut cur = workspace_root.to_path_buf();
    let comps: Vec<_> = rel.components().collect();
    if comps.len() <= 1 {
        return Ok(());
    }
    for comp in &comps[..comps.len() - 1] {
        cur.push(comp);
        if let Ok(meta) = fs::symlink_metadata(&cur) {
            if !meta.file_type().is_dir() {
                fs::remove_file(&cur).with_context(|| {
                    format!("remove conflicting ancestor file {}", cur.display())
                })?;
            }
        }
    }
    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("create parent dir {}", parent.display()))?;
    }
    Ok(())
}

/// Removes an existing file, symlink, or directory subtree at `dst` without following symlinks.
fn remove_existing_target(dst: &Path) -> Result<()> {
    let Ok(meta) = fs::symlink_metadata(dst) else {
        return Ok(());
    };
    if meta.file_type().is_dir() {
        fs::remove_dir_all(dst).with_context(|| format!("remove dir {}", dst.display()))?;
    } else {
        fs::remove_file(dst).with_context(|| format!("remove file {}", dst.display()))?;
    }
    Ok(())
}

fn prune_empty_parents(workspace_root: &Path, mut dir: PathBuf) {
    while dir != workspace_root && dir.starts_with(workspace_root) {
        if fs::remove_dir(&dir).is_err() {
            break;
        }
        let Some(parent) = dir.parent() else {
            break;
        };
        dir = parent.to_path_buf();
    }
}

/// Safely applies a slice of `ChangeEntry` mutations onto `workspace_root` on POSIX filesystems.
pub fn apply_changes_to_dir(workspace_root: &Path, changes: &[ChangeEntry]) -> Result<()> {
    fs::create_dir_all(workspace_root)
        .with_context(|| format!("ensure workspace root {}", workspace_root.display()))?;

    // Apply deletions before creations so file<->directory replacements succeed in any order.
    for entry in changes {
        if entry.kind() == ChangeKind::Delete {
            validate_rel_path(&entry.path)?;
            let dst = workspace_root.join(&entry.path);
            remove_existing_target(&dst)?;
            if let Some(parent) = dst.parent() {
                prune_empty_parents(workspace_root, parent.to_path_buf());
            }
        }
    }

    for entry in changes {
        let kind = entry.kind();
        if kind == ChangeKind::Delete {
            continue;
        }
        validate_rel_path(&entry.path)?;
        let dst = workspace_root.join(&entry.path);
        ensure_parent_dirs_clean(workspace_root, &dst)?;
        remove_existing_target(&dst)?;

        match kind {
            ChangeKind::Delete => continue,
            ChangeKind::Symlink => {
                if entry.symlink_target.is_empty() {
                    bail!("symlink {} has empty symlink_target", entry.path);
                }
                symlink(&entry.symlink_target, &dst).with_context(|| {
                    format!(
                        "create symlink {} -> {}",
                        dst.display(),
                        entry.symlink_target
                    )
                })?;
            }
            ChangeKind::Executable | ChangeKind::File | ChangeKind::Unspecified => {
                let is_exec = kind == ChangeKind::Executable || entry.executable;
                fs::write(&dst, &entry.content)
                    .with_context(|| format!("write file {}", dst.display()))?;
                let mode = if is_exec { 0o755 } else { 0o644 };
                fs::set_permissions(&dst, fs::Permissions::from_mode(mode))
                    .with_context(|| format!("chmod {:o} {}", mode, dst.display()))?;
            }
        }
    }
    Ok(())
}

/// Scans `workspace_root` without following symlinks (skipping `.jj`, `.git`, and `.gitignore` matches when `respect_gitignore` is true).
pub fn scan_workspace_files(
    workspace_root: &Path,
    respect_gitignore: bool,
) -> Result<BTreeMap<String, LeafEntry>> {
    let gitignore = if respect_gitignore {
        build_gitignore(workspace_root)
    } else {
        Gitignore::empty()
    };
    let mut out = BTreeMap::new();
    if !workspace_root.exists() {
        return Ok(out);
    }
    walk_scan(
        workspace_root,
        workspace_root,
        "",
        respect_gitignore,
        &gitignore,
        &mut out,
    )?;
    Ok(out)
}

fn walk_scan(
    root: &Path,
    abs_dir: &Path,
    rel_prefix: &str,
    respect_gitignore: bool,
    gitignore: &Gitignore,
    out: &mut BTreeMap<String, LeafEntry>,
) -> Result<()> {
    let entries =
        fs::read_dir(abs_dir).with_context(|| format!("read_dir {}", abs_dir.display()))?;
    for ent in entries {
        let ent = ent?;
        let os_name = ent.file_name();
        let Some(name) = os_name.to_str() else {
            continue;
        };
        if name == ".jj" || name == ".git" {
            continue;
        }
        let abs_path = abs_dir.join(name);
        let meta = fs::symlink_metadata(&abs_path)
            .with_context(|| format!("lstat {}", abs_path.display()))?;
        let ft = meta.file_type();
        let is_dir = ft.is_dir();

        if respect_gitignore && is_ignored_path(root, gitignore, &abs_path, is_dir) {
            continue;
        }

        let rel_path = if rel_prefix.is_empty() {
            name.to_string()
        } else {
            format!("{rel_prefix}/{name}")
        };

        if ft.is_dir() {
            walk_scan(
                root,
                &abs_path,
                &rel_path,
                respect_gitignore,
                gitignore,
                out,
            )?;
        } else if ft.is_symlink() {
            let target_os = fs::read_link(&abs_path)
                .with_context(|| format!("readlink {}", abs_path.display()))?;
            let target = target_os
                .to_str()
                .with_context(|| format!("non-UTF8 symlink target at {}", abs_path.display()))?
                .to_string();
            out.insert(rel_path, LeafEntry::Symlink { target });
        } else if ft.is_file() {
            let content =
                fs::read(&abs_path).with_context(|| format!("read {}", abs_path.display()))?;
            let executable = (meta.permissions().mode() & 0o111) != 0;
            out.insert(
                rel_path,
                LeafEntry::File {
                    content,
                    executable,
                },
            );
        }
    }
    Ok(())
}

fn git_sha1_object(kind: &str, body: &[u8]) -> [u8; 20] {
    let mut hasher = Sha1::new();
    hasher.update(format!("{kind} {}\0", body.len()).as_bytes());
    hasher.update(body);
    hasher.finalize().into()
}

#[derive(Default)]
struct DirNode {
    files: BTreeMap<String, (&'static str, [u8; 20])>,
    subdirs: BTreeMap<String, DirNode>,
}

fn compare_git_tree_names(
    a_name: &str,
    a_is_dir: bool,
    b_name: &str,
    b_is_dir: bool,
) -> std::cmp::Ordering {
    let ab = a_name.as_bytes();
    let bb = b_name.as_bytes();
    let min_len = ab.len().min(bb.len());
    for i in 0..min_len {
        if ab[i] != bb[i] {
            return ab[i].cmp(&bb[i]);
        }
    }
    let c1: i32 = if ab.len() > min_len {
        ab[min_len] as i32
    } else if a_is_dir {
        b'/' as i32
    } else {
        -1
    };
    let c2: i32 = if bb.len() > min_len {
        bb[min_len] as i32
    } else if b_is_dir {
        b'/' as i32
    } else {
        -1
    };
    c1.cmp(&c2)
}

fn hash_dir_node(node: &DirNode) -> [u8; 20] {
    let mut raw_entries: Vec<(String, &'static str, [u8; 20], bool)> = Vec::new();
    for (name, (mode, oid)) in &node.files {
        raw_entries.push((name.clone(), mode, *oid, false));
    }
    for (name, sub) in &node.subdirs {
        if sub.files.is_empty() && sub.subdirs.is_empty() {
            continue;
        }
        let sub_oid = hash_dir_node(sub);
        raw_entries.push((name.clone(), "40000", sub_oid, true));
    }
    raw_entries.sort_by(|a, b| compare_git_tree_names(&a.0, a.3, &b.0, b.3));

    let mut body = Vec::new();
    for (name, mode, oid, _) in raw_entries {
        body.extend_from_slice(mode.as_bytes());
        body.push(b' ');
        body.extend_from_slice(name.as_bytes());
        body.push(0);
        body.extend_from_slice(&oid);
    }
    git_sha1_object("tree", &body)
}

/// Computes the canonical Git SHA-1 root tree digest from a map of `LeafEntry` items,
/// matching `jjserver.io/jjserver/fixtures/git_vectors.BuildTreeFromFiles` identically.
pub fn hash_git_tree_from_map(files: &BTreeMap<String, LeafEntry>) -> String {
    if files.is_empty() {
        return EMPTY_TREE_SHA1_HEX.to_string();
    }
    let mut root = DirNode::default();
    for (rel_path, leaf) in files {
        let (mode, oid) = match leaf {
            LeafEntry::File {
                content,
                executable,
            } => {
                let m = if *executable { "100755" } else { "100644" };
                (m, git_sha1_object("blob", content))
            }
            LeafEntry::Symlink { target } => ("120000", git_sha1_object("blob", target.as_bytes())),
        };
        let parts: Vec<&str> = rel_path.split('/').collect();
        let mut cur = &mut root;
        for dir_part in &parts[..parts.len() - 1] {
            cur = cur.subdirs.entry((*dir_part).to_string()).or_default();
        }
        cur.files
            .insert(parts[parts.len() - 1].to_string(), (mode, oid));
    }
    hex::encode(hash_dir_node(&root))
}

/// Computes the canonical Git SHA-1 root tree digest of `workspace_root` on disk.
pub fn hash_workspace_git_tree_sha1(
    workspace_root: &Path,
    respect_gitignore: bool,
) -> Result<String> {
    let files = scan_workspace_files(workspace_root, respect_gitignore)?;
    Ok(hash_git_tree_from_map(&files))
}
