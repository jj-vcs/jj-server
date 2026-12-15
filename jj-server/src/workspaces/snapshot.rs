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

//! Server-held working copy snapshotting (`cc_wc_changes` -> `MergedTree`) and
//! filesystem-safe `MergedTree` diff materialization (`Checkout` & `working_copy_changes`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures::StreamExt as _;
use jj_lib::backend::{BackendError, CopyId, FileId, SymlinkId, TreeValue};
use jj_lib::conflicts::{
    materialize_merge_result_to_bytes, materialize_tree_value, update_from_content,
    ConflictMarkerStyle, ConflictMaterializeOptions, MaterializedTreeValue,
    MIN_CONFLICT_MARKER_LEN,
};
use jj_lib::matchers::{EverythingMatcher, PrefixMatcher};
use jj_lib::merge::{Merge, MergedTreeValue};
use jj_lib::merged_tree::MergedTree;
use jj_lib::merged_tree_builder::MergedTreeBuilder;
use jj_lib::repo_path::RepoPathBuf;
use jj_lib::store::Store as JjStore;
use jjserver_proto::jjserver::v1::{ChangeEntry, ChangeKind};

use crate::actions::revset_eval::parse_safe_repo_path;
use crate::traits::{ObjectStore, PendingWcChange, WcChangeKind};

fn backend_err(err: BackendError) -> tonic::Status {
    tonic::Status::internal(format!("jj tree backend error: {err}"))
}

/// Applies `pending` workspace changes onto `base_tree` and persists any newly created
/// `Tree` objects into `store`, returning the updated `MergedTree`.
pub async fn apply_pending_changes_to_tree(
    project_id: &str,
    objects: &dyn ObjectStore,
    store: &Arc<JjStore>,
    base_tree: &MergedTree,
    pending: &[PendingWcChange],
) -> Result<MergedTree, tonic::Status> {
    if pending.is_empty() {
        return Ok(base_tree.clone());
    }

    let mut ordered: Vec<&PendingWcChange> = pending.iter().collect();
    ordered.sort_by_key(|c| c.seq);

    let mut pending_overrides: BTreeMap<RepoPathBuf, MergedTreeValue> = BTreeMap::new();

    for change in ordered {
        let repo_path = parse_safe_repo_path(&change.path)?;
        match change.kind {
            WcChangeKind::Delete => {
                pending_overrides.insert(repo_path.clone(), Merge::absent());
                let prefix_matcher = PrefixMatcher::new([&repo_path]);
                for (existing_path, entry_res) in base_tree.entries_matching(&prefix_matcher) {
                    let _ = entry_res.map_err(backend_err)?;
                    pending_overrides.insert(existing_path, Merge::absent());
                }
                let keys_under: Vec<RepoPathBuf> = pending_overrides
                    .keys()
                    .filter(|k| k.starts_with(&repo_path))
                    .cloned()
                    .collect();
                for k in keys_under {
                    pending_overrides.insert(k, Merge::absent());
                }
            }
            WcChangeKind::File | WcChangeKind::Executable | WcChangeKind::Symlink => {
                // 1. Clear any existing subtree entries strictly underneath `repo_path`
                //    (handles directory -> file/symlink replacement cleanly).
                let prefix_matcher = PrefixMatcher::new([&repo_path]);
                for (existing_path, entry_res) in base_tree.entries_matching(&prefix_matcher) {
                    let _ = entry_res.map_err(backend_err)?;
                    if existing_path != repo_path {
                        pending_overrides.insert(existing_path, Merge::absent());
                    }
                }
                let descendants_in_batch: Vec<RepoPathBuf> = pending_overrides
                    .keys()
                    .filter(|k| *k != &repo_path && k.starts_with(&repo_path))
                    .cloned()
                    .collect();
                for k in descendants_in_batch {
                    pending_overrides.insert(k, Merge::absent());
                }

                // 2. Clear any strict ancestor that was previously a non-directory entry
                //    (handles file/symlink -> directory replacement cleanly).
                let mut cur = repo_path.parent();
                while let Some(anc) = cur {
                    if anc.is_root() {
                        break;
                    }
                    let anc_buf = anc.to_owned();
                    let base_anc_val = base_tree.path_value(&anc_buf).await.map_err(backend_err)?;
                    if !base_anc_val.is_absent() && !base_anc_val.is_tree() {
                        pending_overrides.insert(anc_buf.clone(), Merge::absent());
                    } else if let Some(prev) = pending_overrides.get(&anc_buf) {
                        if !prev.is_absent() {
                            pending_overrides.insert(anc_buf.clone(), Merge::absent());
                        }
                    }
                    cur = anc.parent();
                }

                // 3. Construct new MergedTreeValue for `repo_path`.
                let oid = change.object_id.as_ref().ok_or_else(|| {
                    tonic::Status::internal(format!(
                        "missing object_id on non-delete PendingWcChange for {:?}",
                        change.path
                    ))
                })?;

                let new_val = match change.kind {
                    WcChangeKind::Symlink => {
                        Merge::normal(TreeValue::Symlink(SymlinkId::from_bytes(oid)))
                    }
                    WcChangeKind::File | WcChangeKind::Executable => {
                        let executable = matches!(change.kind, WcChangeKind::Executable);
                        let old_val = base_tree
                            .path_value(&repo_path)
                            .await
                            .map_err(backend_err)?;
                        if !old_val.is_resolved() {
                            if let Some(file_ids) = old_val.to_file_merge() {
                                let raw_bytes =
                                    objects.get_blob(project_id, oid).await?.ok_or_else(|| {
                                        tonic::Status::not_found(format!(
                                            "blob {} missing during conflict snapshot",
                                            hex::encode(oid)
                                        ))
                                    })?;
                                let updated_ids = update_from_content(
                                    &file_ids,
                                    store,
                                    &repo_path,
                                    &raw_bytes,
                                    MIN_CONFLICT_MARKER_LEN,
                                )
                                .await
                                .map_err(backend_err)?;
                                updated_ids.map(|opt_fid| {
                                    opt_fid.clone().map(|fid| TreeValue::File {
                                        id: fid,
                                        executable,
                                        copy_id: CopyId::placeholder(),
                                    })
                                })
                            } else {
                                Merge::normal(TreeValue::File {
                                    id: FileId::from_bytes(oid),
                                    executable,
                                    copy_id: CopyId::placeholder(),
                                })
                            }
                        } else {
                            Merge::normal(TreeValue::File {
                                id: FileId::from_bytes(oid),
                                executable,
                                copy_id: CopyId::placeholder(),
                            })
                        }
                    }
                    WcChangeKind::Delete => unreachable!(),
                };
                pending_overrides.insert(repo_path, new_val);
            }
        }
    }

    let mut builder = MergedTreeBuilder::new(base_tree.clone());
    for (path, val) in pending_overrides {
        builder.set_or_remove(path, val);
    }
    builder.write_tree().await.map_err(backend_err)
}

/// Computes the exact path-level `ChangeEntry` mutations transforming `from_tree` into
/// `to_tree`, ordering all `CHANGE_KIND_DELETE` mutations (deepest paths first) before
/// file/executable/symlink creations so local filesystem application never collides on
/// file-vs-directory replacements.
pub async fn diff_trees_to_changes(
    store: &Arc<JjStore>,
    from_tree: &MergedTree,
    to_tree: &MergedTree,
) -> Result<Vec<ChangeEntry>, tonic::Status> {
    if from_tree.tree_ids_and_labels() == to_tree.tree_ids_and_labels() {
        return Ok(Vec::new());
    }

    let materialize_opts = ConflictMaterializeOptions {
        marker_style: ConflictMarkerStyle::Diff,
        marker_len: None,
        merge: store.merge_options().clone(),
    };

    let mut deletes = Vec::new();
    let mut writes = Vec::new();

    // Drain tree-diff entries first and drop the stream before reading file blobs so buffered
    // subtree futures never contend on backend connection pools with `materialize_tree_value`.
    let mut diff_entries = Vec::new();
    {
        let mut stream = from_tree.diff_stream_for_file_system(to_tree, &EverythingMatcher);
        while let Some(diff_entry) = stream.next().await {
            let values = diff_entry.values.map_err(backend_err)?;
            diff_entries.push((diff_entry.path, values.after));
        }
    }

    for (path, after) in diff_entries {
        let path_str = path.as_internal_file_string().to_string();
        let mat = materialize_tree_value(store, &path, after, to_tree.labels())
            .await
            .map_err(backend_err)?;

        match mat {
            MaterializedTreeValue::Absent => {
                deletes.push(ChangeEntry {
                    path: path_str,
                    kind: ChangeKind::Delete as i32,
                    content: Vec::new(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 0,
                });
            }
            MaterializedTreeValue::File(mut file) => {
                let content = file.read_all(&path).await.map_err(backend_err)?;
                let kind = if file.executable {
                    ChangeKind::Executable
                } else {
                    ChangeKind::File
                };
                writes.push(ChangeEntry {
                    path: path_str,
                    kind: kind as i32,
                    content,
                    symlink_target: String::new(),
                    executable: file.executable,
                    seq: 0,
                });
            }
            MaterializedTreeValue::Symlink { target, .. } => {
                writes.push(ChangeEntry {
                    path: path_str,
                    kind: ChangeKind::Symlink as i32,
                    content: Vec::new(),
                    symlink_target: target,
                    executable: false,
                    seq: 0,
                });
            }
            MaterializedTreeValue::FileConflict(fc) => {
                let bytes =
                    materialize_merge_result_to_bytes(&fc.contents, &fc.labels, &materialize_opts);
                let executable = fc.executable.unwrap_or(false);
                let kind = if executable {
                    ChangeKind::Executable
                } else {
                    ChangeKind::File
                };
                writes.push(ChangeEntry {
                    path: path_str,
                    kind: kind as i32,
                    content: Vec::from(bytes),
                    symlink_target: String::new(),
                    executable,
                    seq: 0,
                });
            }
            MaterializedTreeValue::OtherConflict { id, labels } => {
                writes.push(ChangeEntry {
                    path: path_str,
                    kind: ChangeKind::File as i32,
                    content: id.describe(&labels).into_bytes(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 0,
                });
            }
            MaterializedTreeValue::AccessDenied(err) => {
                return Err(tonic::Status::permission_denied(format!(
                    "access denied reading {path_str}: {err}"
                )));
            }
            MaterializedTreeValue::GitSubmodule(_) | MaterializedTreeValue::Tree(_) => {}
        }
    }

    // Sort deletes deepest-first so child files are unlinked before parent paths,
    // followed by sorted file/executable/symlink writes.
    deletes.sort_by(|a, b| {
        let depth_a = a.path.bytes().filter(|&c| c == b'/').count();
        let depth_b = b.path.bytes().filter(|&c| c == b'/').count();
        depth_b.cmp(&depth_a).then_with(|| a.path.cmp(&b.path))
    });
    writes.sort_by(|a, b| a.path.cmp(&b.path));

    let mut out = Vec::with_capacity(deletes.len() + writes.len());
    out.extend(deletes);
    out.extend(writes);
    Ok(out)
}

/// Collects all repository-relative paths with unresolved conflicts in `tree`.
pub fn collect_conflicted_paths(tree: &MergedTree) -> Result<BTreeSet<String>, tonic::Status> {
    let mut paths = BTreeSet::new();
    if !tree.has_conflict() {
        return Ok(paths);
    }
    for (path, res) in tree.conflicts() {
        let _ = res.map_err(backend_err)?;
        paths.insert(path.as_internal_file_string().to_string());
    }
    Ok(paths)
}
