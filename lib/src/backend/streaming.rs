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

//! Streaming file I/O, paginated tree RPCs, symlink RPCs, and tree or blob digest
//! verification for [`super::JjServerBackend`].
//!
//! # Authority and Crash-Safety Ordering
//! File uploads stream in `FILE_STREAM_CHUNK_SIZE` chunks through `WriteFileStream`
//! with transparent fallback to unary `WriteFile` when an older server returns
//! `UNIMPLEMENTED`. Tree and blob reads verify Git SHA-1 digests (including legacy
//! `raw_git_mode` / `raw_git_order` trees) before returning bytes or `Tree` values to
//! `jj_lib`. `read_file_range`, for clients outside `jj_lib`, passes chunks on as they
//! arrive: a read of a whole file ends in an error after its bytes on a mismatch, and a
//! partial read isn't checked. Given the file's size, it hashes a whole read as it
//! streams, with no buffer.
//!
//! # Cross-Process and RPC Boundaries
//! Caps buffered `ReadFile` and `WriteFile` streams at `MAX_STREAM_FILE_BYTES` (512 MiB),
//! enforces `MAX_TREE_ENTRIES` and strictly advancing pagination cursors on `ReadTree`, and
//! translates gRPC `Code::NotFound` statuses into `BackendError::ObjectNotFound`.

use std::pin::Pin;
use std::sync::atomic::Ordering;

use futures::AsyncReadExt as _;
use futures::StreamExt as _;
use futures::stream;
use jj_lib::backend::*;
use jj_lib::object_id::ObjectId;
use jj_lib::repo_path::{RepoPath, RepoPathComponentBuf};

use super::JjServerBackend;
use crate::util::run_on_tokio;
use crate::write_batcher::ObjectKind;

/// Maximum total entries accumulated when assembling a paginated `ReadTree` response,
/// matching `jj-server-daemon`.
const MAX_TREE_ENTRIES: usize = 500_000;

/// Maximum total bytes buffered when assembling streamed `ReadFile` or `WriteFile`
/// payloads, matching the server's 512 MiB `MAX_STREAM_FILE_BYTES` limit.
const MAX_STREAM_FILE_BYTES: usize = 512 * 1024 * 1024;

pub fn tree_entry_to_proto(
    entry: &jj_lib::backend::TreeEntry,
) -> BackendResult<jj_server_common::backend::TreeEntry> {
    let value = match entry.value() {
        TreeValue::File {
            id,
            executable,
            copy_id,
        } => jj_server_common::backend::TreeValue {
            value: Some(jj_server_common::backend::tree_value::Value::File(
                jj_server_common::backend::File {
                    id: id.to_bytes().to_vec(),
                    executable: *executable,
                    copy_id: copy_id.to_bytes().to_vec(),
                    size_bytes: None,
                },
            )),
        },
        TreeValue::Symlink(id) => jj_server_common::backend::TreeValue {
            value: Some(jj_server_common::backend::tree_value::Value::SymlinkId(
                id.to_bytes().to_vec(),
            )),
        },
        TreeValue::Tree(id) => jj_server_common::backend::TreeValue {
            value: Some(jj_server_common::backend::tree_value::Value::TreeId(
                id.to_bytes().to_vec(),
            )),
        },
        TreeValue::GitSubmodule(id) => jj_server_common::backend::TreeValue {
            value: Some(
                jj_server_common::backend::tree_value::Value::GitSubmoduleId(
                    id.to_bytes().to_vec(),
                ),
            ),
        },
    };

    Ok(jj_server_common::backend::TreeEntry {
        name: entry.name().as_internal_str().to_string(),
        value: Some(value),
        raw_git_mode: None,
        raw_git_order: None,
    })
}

pub fn tree_entry_from_proto(
    proto_entry: jj_server_common::backend::TreeEntry,
) -> Result<(RepoPathComponentBuf, TreeValue), Box<dyn std::error::Error + Send + Sync>> {
    let name = &proto_entry.name;
    if name.is_empty() || name == "." || name == ".." || name.contains(['/', '\0']) {
        return Err(format!("invalid tree entry name {name:?}").into());
    }
    let component = RepoPathComponentBuf::new(proto_entry.name)?;
    let proto_val = proto_entry
        .value
        .ok_or("tree entry should have contained a TreeValue")?;
    let val = match proto_val
        .value
        .ok_or("TreeValue should have contained an inner value")?
    {
        jj_server_common::backend::tree_value::Value::File(f) => {
            if f.id.len() != jj_server_common::FILE_ID_LENGTH {
                return Err(format!(
                    "tree file entry id must be {} bytes (got {} bytes)",
                    jj_server_common::FILE_ID_LENGTH,
                    f.id.len()
                )
                .into());
            }
            if !f.copy_id.is_empty() {
                return Err(format!(
                    "tree file entry copy_id is unsupported and must be empty (got {} bytes)",
                    f.copy_id.len()
                )
                .into());
            }
            TreeValue::File {
                id: FileId::from_bytes(&f.id),
                executable: f.executable,
                copy_id: CopyId::placeholder(),
            }
        }
        jj_server_common::backend::tree_value::Value::SymlinkId(id) => {
            if id.len() != jj_server_common::SYMLINK_ID_LENGTH {
                return Err(format!(
                    "tree symlink entry id must be {} bytes (got {} bytes)",
                    jj_server_common::SYMLINK_ID_LENGTH,
                    id.len()
                )
                .into());
            }
            TreeValue::Symlink(SymlinkId::from_bytes(&id))
        }
        jj_server_common::backend::tree_value::Value::TreeId(id) => {
            if id.len() != jj_server_common::TREE_ID_LENGTH {
                return Err(format!(
                    "tree subdir entry id must be {} bytes (got {} bytes)",
                    jj_server_common::TREE_ID_LENGTH,
                    id.len()
                )
                .into());
            }
            TreeValue::Tree(TreeId::from_bytes(&id))
        }
        jj_server_common::backend::tree_value::Value::GitSubmoduleId(id) => {
            if id.len() != jj_server_common::COMMIT_ID_LENGTH {
                return Err(format!(
                    "tree submodule entry id must be {} bytes (got {} bytes)",
                    jj_server_common::COMMIT_ID_LENGTH,
                    id.len()
                )
                .into());
            }
            TreeValue::GitSubmodule(CommitId::from_bytes(&id))
        }
        jj_server_common::backend::tree_value::Value::ConflictId(_) => {
            return Err("tree entry should not have contained a ConflictId".into());
        }
    };
    Ok((component, val))
}

pub(super) fn tree_from_proto_entries(
    proto_entries: Vec<jj_server_common::backend::TreeEntry>,
) -> BackendResult<Tree> {
    let mut jj_entries = Vec::with_capacity(proto_entries.len());
    for entry in proto_entries {
        let (comp, val) = tree_entry_from_proto(entry).map_err(BackendError::Other)?;
        jj_entries.push((comp, val));
    }
    jj_entries.sort_by(|(a, _), (b, _)| a.cmp(b));
    for pair in jj_entries.windows(2) {
        if pair[0].0 == pair[1].0 {
            return Err(BackendError::Other(
                format!(
                    "ReadTree returned duplicate entry name {:?}",
                    pair[0].0.as_internal_str()
                )
                .into(),
            ));
        }
    }
    Ok(Tree::from_sorted_entries(jj_entries))
}

fn verify_git_blob_digest(
    content: &[u8],
    expected_id: &[u8],
    operation: &str,
) -> BackendResult<()> {
    check_git_blob_digest(
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, content),
        expected_id,
        operation,
    )
}

/// Compares a computed Git blob id (all of it, or as a hasher finished it) with `expected_id`.
fn check_git_blob_digest(
    computed: Result<gix::ObjectId, gix::hash::hasher::Error>,
    expected_id: &[u8],
    operation: &str,
) -> BackendResult<()> {
    let computed =
        computed.map_err(|e| BackendError::Other(format!("SHA-1 digest error: {e}").into()))?;
    if computed.as_bytes() != expected_id {
        return Err(BackendError::Other(
            format!(
                "{operation} digest mismatch: computed {computed} did not match requested {}",
                jj_lib::hex_util::encode_hex(expected_id)
            )
            .into(),
        ));
    }
    Ok(())
}

/// Computes the canonical Git tree SHA-1 in Git's trailing-`/` directory sort order
/// (`gix::objs::tree::Entry`'s `Ord`), matching `server::hash_utils::compute_git_tree_hash`,
/// without disturbing `Tree`'s `RepoPathComponent` byte ordering.
pub(super) fn compute_git_tree_hash(tree: &Tree) -> BackendResult<gix::hash::ObjectId> {
    use gix::objs::WriteTo as _;

    let mut gix_entries = Vec::new();
    for entry in tree.entries() {
        let (kind, id_bytes) = match entry.value() {
            TreeValue::File { id, executable, .. } => {
                let kind = if *executable {
                    gix::objs::tree::EntryKind::BlobExecutable
                } else {
                    gix::objs::tree::EntryKind::Blob
                };
                (kind, id.as_bytes())
            }
            TreeValue::Tree(id) => (gix::objs::tree::EntryKind::Tree, id.as_bytes()),
            TreeValue::Symlink(id) => (gix::objs::tree::EntryKind::Link, id.as_bytes()),
            TreeValue::GitSubmodule(id) => (gix::objs::tree::EntryKind::Commit, id.as_bytes()),
        };
        let oid = super::codec::sha1_object_id(id_bytes, "tree entry object ID")?;
        gix_entries.push(gix::objs::tree::Entry {
            mode: kind.into(),
            filename: entry.name().as_internal_str().as_bytes().into(),
            oid,
        });
    }
    gix_entries.sort_unstable();

    let gix_tree = gix::objs::Tree {
        entries: gix_entries,
    };
    let mut buf = Vec::new();
    gix_tree
        .write_to(&mut buf)
        .map_err(|e| BackendError::Other(format!("tree cannot be serialized: {e}").into()))?;
    gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Tree, &buf)
        .map_err(|e| BackendError::Other(format!("SHA-1 digest error: {e}").into()))
}

/// Each file entry's id and the size the server stored with it.
fn proto_file_sizes(
    entries: &[jj_server_common::backend::TreeEntry],
) -> super::tree_sizes_handoff::FileSizes {
    entries
        .iter()
        .filter_map(|entry| match entry.value.as_ref()?.value.as_ref()? {
            jj_server_common::backend::tree_value::Value::File(file) => {
                Some((FileId::from_bytes(&file.id), file.size_bytes))
            }
            _ => None,
        })
        .collect()
}

fn verify_git_tree_digest(
    proto_entries: &[jj_server_common::backend::TreeEntry],
    expected_id: &TreeId,
) -> BackendResult<()> {
    let raw_bytes = jj_server_common::validate_and_serialize_git_tree_bytes(proto_entries)
        .map_err(|e| BackendError::Other(e.into()))?;
    let computed =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Tree, &raw_bytes)
            .map_err(|e| BackendError::Other(format!("SHA-1 digest error: {e}").into()))?;
    if computed.as_bytes() != expected_id.as_bytes() {
        return Err(BackendError::Other(
            format!(
                "ReadTree digest mismatch: computed {computed} did not match requested {}",
                expected_id.hex()
            )
            .into(),
        ));
    }
    Ok(())
}

fn write_file_chunk_stream(
    raw_bytes: bytes::Bytes,
    project_id: String,
    path: String,
) -> impl futures::Stream<Item = jj_server_common::backend::WriteFileChunk> + Send + 'static {
    let total_len = raw_bytes.len() as u64;
    stream::unfold(
        (raw_bytes, Some((project_id, path))),
        move |(mut remaining, mut first_meta)| async move {
            let first = first_meta.take();
            if first.is_none() && remaining.is_empty() {
                return None;
            }
            let take = remaining
                .len()
                .min(jj_server_common::FILE_STREAM_CHUNK_SIZE);
            let chunk = remaining.split_to(take).to_vec();
            let (chunk_project_id, chunk_path, total_size) = match first {
                Some((pid, p)) => (pid, p, Some(total_len)),
                None => (String::new(), String::new(), None),
            };
            Some((
                jj_server_common::backend::WriteFileChunk {
                    project_id: chunk_project_id,
                    chunk,
                    total_size,
                    expected_file_id: None,
                    path: chunk_path,
                },
                (remaining, None),
            ))
        },
    )
}

/// Formats `path` as an optional advisory `BackendService` path hint, omitting it (`""`) if it
/// would fail server-side path validation (for example, deeply nested Git paths exceeding
/// `MAX_REPO_PATH_BYTES`).
pub(super) fn optional_repo_path_hint(path: &RepoPath) -> String {
    let path_str = path.as_internal_file_string();
    if jj_server_common::validate_optional_repo_path(path_str).is_ok() {
        path_str.to_owned()
    } else {
        String::new()
    }
}

impl JjServerBackend {
    /// Reads all of file `id` into memory, failing once it exceeds `max_bytes`,
    /// and checks it against `id`.
    pub(super) async fn read_file_with_max_bytes(
        &self,
        path: &RepoPath,
        id: &FileId,
        max_bytes: usize,
    ) -> BackendResult<Vec<u8>> {
        // Not checked as it streams: checked below, from this one buffer.
        let mut chunks = self.file_chunks(path, id, 0, None, None, false).await?;
        let mut content = Vec::new();
        while let Some(chunk) = chunks.next().await {
            let chunk = chunk?;
            if content
                .len()
                .checked_add(chunk.len())
                .is_none_or(|n| n > max_bytes)
            {
                return Err(BackendError::Other(
                    format!(
                        "ReadFile exceeded maximum allowed size of {max_bytes} bytes for file {}",
                        id.hex()
                    )
                    .into(),
                ));
            }
            content.extend_from_slice(&chunk);
        }
        verify_git_blob_digest(&content, id.as_bytes(), "ReadFile")?;
        Ok(content)
    }

    pub(super) async fn read_file_streaming(
        &self,
        path: &RepoPath,
        id: &FileId,
    ) -> BackendResult<Pin<Box<dyn futures::AsyncRead + Send>>> {
        let content = self
            .read_file_with_max_bytes(path, id, MAX_STREAM_FILE_BYTES)
            .await?;
        let cursor = futures::io::Cursor::new(content);
        Ok(Box::pin(cursor) as Pin<Box<dyn futures::AsyncRead + Send>>)
    }

    pub(super) async fn write_file_streaming_with_max_bytes(
        &self,
        path: &RepoPath,
        contents: &mut (dyn futures::AsyncRead + Send + Unpin),
        max_bytes: usize,
    ) -> BackendResult<FileId> {
        let mut raw_bytes = Vec::new();
        let mut scratch = vec![0u8; jj_server_common::FILE_STREAM_CHUNK_SIZE];
        loop {
            let n = contents
                .read(&mut scratch)
                .await
                .map_err(|e| BackendError::Other(e.into()))?;
            if n == 0 {
                break;
            }
            if raw_bytes
                .len()
                .checked_add(n)
                .is_none_or(|total| total > max_bytes)
            {
                return Err(BackendError::Other(
                    format!("WriteFile exceeded maximum allowed size of {max_bytes} bytes").into(),
                ));
            }
            raw_bytes.extend_from_slice(&scratch[..n]);
        }
        let raw_bytes = bytes::Bytes::from(raw_bytes);
        let path_str = optional_repo_path_hint(path);

        if let Some(batcher) = &self.batcher
            && raw_bytes.len() <= crate::write_batcher::INLINE_BATCH_FILE_MAX_BYTES
        {
            let file_id =
                gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &raw_bytes)
                    .map_err(|e| BackendError::Other(format!("SHA-1 digest error: {e}").into()))?
                    .as_bytes()
                    .to_vec();
            batcher
                .stage_file_or_flush(file_id.clone(), path_str, raw_bytes)
                .await
                .map_err(BackendError::Other)?;
            return Ok(FileId::from_bytes(&file_id));
        }

        let server_url = self.server_url.clone();
        let project_id = self.project_id.clone();
        let try_unary_first = self.prefer_unary_write_file.load(Ordering::Relaxed);
        let stalls = std::sync::Arc::clone(&self.upload_stalls);
        let upload_timeout = self.upload_timeout;

        let (file_id_bytes, switched_to_unary) = run_on_tokio(async move {
            let mut client = crate::util::connect_backend_client(server_url).await?;
            if !try_unary_first {
                let chunk_stream = write_file_chunk_stream(
                    raw_bytes.clone(),
                    project_id.clone(),
                    path_str.clone(),
                );
                // Bounded here, inside the task: a caller that drops it leaves it running until
                // the call ends or it stalls (`UPLOAD_STALL_TIMEOUT`); there is no client total.
                let sent = crate::util::send_upload_stream(chunk_stream, &stalls, |request| {
                    client.write_file_stream(request)
                });
                match sent.await.unwrap_or_else(Err) {
                    Ok(res) => return Ok((res.into_inner().file_id, false)),
                    Err(status) if status.code() == tonic::Code::Unimplemented => {}
                    Err(status) => return Err(status.into()),
                }
            }

            let request = jj_server_common::backend::WriteFileRequest {
                project_id,
                content: Vec::from(raw_bytes),
                path: path_str,
            };
            let timeout = upload_timeout(prost::Message::encoded_len(&request));
            let res =
                crate::util::send_upload(request, timeout, |request| client.write_file(request))
                    .await
                    .unwrap_or_else(Err)?;
            Ok((res.into_inner().file_id, true))
        })
        .await
        .map_err(BackendError::Other)?;

        if switched_to_unary && !try_unary_first {
            self.prefer_unary_write_file.store(true, Ordering::Relaxed);
        }

        super::validate_response_digest_len(
            &file_id_bytes,
            jj_server_common::FILE_ID_LENGTH,
            "WriteFile response file_id",
        )?;
        Ok(FileId::from_bytes(&file_id_bytes))
    }

    pub(super) async fn write_file_streaming(
        &self,
        path: &RepoPath,
        contents: &mut (dyn futures::AsyncRead + Send + Unpin),
    ) -> BackendResult<FileId> {
        self.write_file_streaming_with_max_bytes(path, contents, MAX_STREAM_FILE_BYTES)
            .await
    }

    pub(super) async fn read_symlink_verified(
        &self,
        path: &RepoPath,
        id: &SymlinkId,
    ) -> BackendResult<String> {
        if let Some(batcher) = &self.batcher
            && let Some(staged) = batcher.get_staged_symlink(id.as_bytes())
        {
            verify_git_blob_digest(staged.as_bytes(), id.as_bytes(), "ReadSymlink")?;
            return Ok(staged);
        }

        let server_url = self.server_url.clone();
        let project_id = self.project_id.clone();
        let symlink_id_bytes = id.to_bytes().to_vec();
        let symlink_id_hex = id.hex();
        let path_str = optional_repo_path_hint(path);

        let target = run_on_tokio(crate::util::read_with_direct_retry(move || {
            let server_url = server_url.clone();
            let project_id = project_id.clone();
            let symlink_id_bytes = symlink_id_bytes.clone();
            let symlink_id_hex = symlink_id_hex.clone();
            let path_str = path_str.clone();
            async move {
                let mut client = crate::util::connect_backend_client(server_url).await?;
                let res = client
                    .read_symlink(tonic::Request::new(
                        jj_server_common::backend::ReadSymlinkRequest {
                            project_id,
                            symlink_id: symlink_id_bytes,
                            path: path_str,
                        },
                    ))
                    .await;

                match res {
                    Ok(r) => Ok(r.into_inner().target),
                    Err(status) if status.code() == tonic::Code::NotFound => {
                        Err(Box::new(BackendError::ObjectNotFound {
                            object_type: "symlink".into(),
                            hash: symlink_id_hex,
                            source: Some(status.into()),
                        })
                            as Box<dyn std::error::Error + Send + Sync>)
                    }
                    Err(status) => {
                        Err(Box::new(status) as Box<dyn std::error::Error + Send + Sync>)
                    }
                }
            }
        }))
        .await
        .map_err(|e| match e.downcast::<BackendError>() {
            Ok(err) => *err,
            Err(e) => BackendError::Other(e),
        })
        .map_err(|err| self.explain_not_found(ObjectKind::Symlink, id.as_bytes(), err))?;

        if target.contains('\0') {
            return Err(BackendError::Other(
                format!(
                    "ReadSymlink target for {} must not contain NUL bytes",
                    id.hex()
                )
                .into(),
            ));
        }
        verify_git_blob_digest(target.as_bytes(), id.as_bytes(), "ReadSymlink")?;
        Ok(target)
    }

    pub(super) async fn write_symlink_rpc(
        &self,
        path: &RepoPath,
        target: &str,
    ) -> BackendResult<SymlinkId> {
        let path_str = optional_repo_path_hint(path);
        if let Some(batcher) = &self.batcher {
            if target.as_bytes().contains(&0) {
                return Err(BackendError::Other(
                    "symlink target must not contain NUL bytes".into(),
                ));
            }
            let symlink_id = gix::objs::compute_hash(
                gix::hash::Kind::Sha1,
                gix::objs::Kind::Blob,
                target.as_bytes(),
            )
            .map_err(|e| BackendError::Other(format!("SHA-1 digest error: {e}").into()))?
            .as_bytes()
            .to_vec();
            batcher
                .stage_symlink_or_flush(symlink_id.clone(), path_str, target.to_string())
                .await
                .map_err(BackendError::Other)?;
            return Ok(SymlinkId::from_bytes(&symlink_id));
        }

        let server_url = self.server_url.clone();
        let project_id = self.project_id.clone();
        let target_owned = target.to_string();

        let symlink_id_bytes = run_on_tokio(async move {
            let mut client = crate::util::connect_backend_client(server_url).await?;
            let res = client
                .write_symlink(tonic::Request::new(
                    jj_server_common::backend::WriteSymlinkRequest {
                        project_id,
                        target: target_owned,
                        path: path_str,
                    },
                ))
                .await?;
            Ok(res.into_inner().symlink_id)
        })
        .await
        .map_err(BackendError::Other)?;

        super::validate_response_digest_len(
            &symlink_id_bytes,
            jj_server_common::SYMLINK_ID_LENGTH,
            "WriteSymlink response symlink_id",
        )?;
        Ok(SymlinkId::from_bytes(&symlink_id_bytes))
    }

    pub(super) async fn read_tree_paginated(
        &self,
        path: &RepoPath,
        id: &TreeId,
    ) -> BackendResult<Tree> {
        if *id == self.empty_tree_id {
            return Ok(Tree::from_sorted_entries(vec![]));
        }

        let (proto_entries, from_server) = self.read_tree_proto_entries(path, id).await?;
        verify_git_tree_digest(&proto_entries, id)?;
        let file_sizes =
            (from_server && self.tree_sizes.is_on()).then(|| proto_file_sizes(&proto_entries));
        let tree = tree_from_proto_entries(proto_entries)?;
        if let Some(file_sizes) = file_sizes {
            self.tree_sizes.put(path, id, file_sizes);
        }
        Ok(tree)
    }

    /// The entries of tree `id` as the server stores them: from the write
    /// batcher if the tree is staged there, or else from `ReadTree`, all pages,
    /// with `true` in the second case.
    /// Not verified against `id`; callers verify them with `verify_git_tree_digest`.
    async fn read_tree_proto_entries(
        &self,
        path: &RepoPath,
        id: &TreeId,
    ) -> BackendResult<(Vec<jj_server_common::backend::TreeEntry>, bool)> {
        if let Some(batcher) = &self.batcher
            && let Some(staged_entries) = batcher.get_staged_tree(id.as_bytes())
        {
            return Ok((staged_entries, false));
        }

        let server_url = self.server_url.clone();
        let project_id = self.project_id.clone();
        let tree_id_bytes = id.to_bytes().to_vec();
        let tree_id_hex = id.hex();
        let path_str = optional_repo_path_hint(path);

        let proto_entries = run_on_tokio(crate::util::read_with_direct_retry(move || {
            let server_url = server_url.clone();
            let project_id = project_id.clone();
            let tree_id_bytes = tree_id_bytes.clone();
            let tree_id_hex = tree_id_hex.clone();
            let path_str = path_str.clone();
            async move {
                let mut client = crate::util::connect_backend_client(server_url).await?;
                let mut all_entries = Vec::new();
                let mut page_token = String::new();
                loop {
                    let res = client
                        .read_tree(tonic::Request::new(jj_server_common::backend::ReadTreeRequest {
                            project_id: project_id.clone(),
                            tree_id: tree_id_bytes.clone(),
                            path: path_str.clone(),
                            page_size: 0,
                            page_token: page_token.clone(),
                        }))
                        .await;

                    let resp = match res {
                        Ok(r) => r.into_inner(),
                        Err(status) if status.code() == tonic::Code::NotFound => {
                            return Err(Box::new(BackendError::ObjectNotFound {
                                object_type: "tree".into(),
                                hash: tree_id_hex,
                                source: Some(status.into()),
                            })
                                as Box<dyn std::error::Error + Send + Sync>);
                        }
                        Err(status) => {
                            return Err(Box::new(status) as Box<dyn std::error::Error + Send + Sync>);
                        }
                    };
                    if !resp.tree_id.is_empty() && resp.tree_id != tree_id_bytes {
                        return Err(Box::new(std::io::Error::other(format!(
                            "ReadTree response tree_id {} did not match requested {tree_id_hex}",
                            jj_lib::hex_util::encode_hex(&resp.tree_id),
                        )))
                            as Box<dyn std::error::Error + Send + Sync>);
                    }
                    if resp.entries.is_empty() && !resp.next_page_token.is_empty() {
                        return Err(Box::new(std::io::Error::other(format!(
                            "ReadTree returned empty page with non-empty next_page_token for tree {tree_id_hex}"
                        )))
                            as Box<dyn std::error::Error + Send + Sync>);
                    }
                    if all_entries.len().saturating_add(resp.entries.len()) > MAX_TREE_ENTRIES {
                        return Err(Box::new(std::io::Error::other(format!(
                            "ReadTree exceeded maximum of {MAX_TREE_ENTRIES} entries for tree {tree_id_hex}"
                        )))
                            as Box<dyn std::error::Error + Send + Sync>);
                    }
                    all_entries.extend(resp.entries);
                    if resp.next_page_token.is_empty() {
                        break;
                    }
                    if !page_token.is_empty()
                        && resp.next_page_token.as_bytes() <= page_token.as_bytes()
                    {
                        return Err(Box::new(std::io::Error::other(format!(
                            "read_tree pagination cursor did not advance for tree {tree_id_hex}"
                        )))
                            as Box<dyn std::error::Error + Send + Sync>);
                    }
                    page_token = resp.next_page_token;
                }
                Ok(all_entries)
            }
        }))
        .await
        .map_err(|e| match e.downcast::<BackendError>() {
            Ok(err) => *err,
            Err(e) => BackendError::Other(e),
        })
        .map_err(|err| self.explain_not_found(ObjectKind::Tree, id.as_bytes(), err))?;
        Ok((proto_entries, true))
    }

    pub(super) async fn write_tree_rpc(
        &self,
        path: &RepoPath,
        tree: &Tree,
    ) -> BackendResult<TreeId> {
        if tree.entries().next().is_none() {
            return Ok(self.empty_tree_id.clone());
        }

        let proto_entries: Result<Vec<_>, _> =
            tree.entries().map(|e| tree_entry_to_proto(&e)).collect();
        let proto_entries = proto_entries?;
        let path_str = optional_repo_path_hint(path);

        if let Some(batcher) = &self.batcher {
            let tree_id = compute_git_tree_hash(tree)?.as_bytes().to_vec();
            batcher
                .stage_tree_or_flush(tree_id.clone(), path_str, proto_entries)
                .await
                .map_err(BackendError::Other)?;
            return Ok(TreeId::from_bytes(&tree_id));
        }

        let server_url = self.server_url.clone();
        let project_id = self.project_id.clone();

        let tree_id_bytes = run_on_tokio(async move {
            let mut client = crate::util::connect_backend_client(server_url).await?;
            let res = client
                .write_tree(tonic::Request::new(
                    jj_server_common::backend::WriteTreeRequest {
                        project_id,
                        path: path_str,
                        entries: proto_entries,
                    },
                ))
                .await?;
            Ok(res.into_inner().tree_id)
        })
        .await
        .map_err(BackendError::Other)?;

        super::validate_response_digest_len(
            &tree_id_bytes,
            jj_server_common::TREE_ID_LENGTH,
            "WriteTree response tree_id",
        )?;
        Ok(TreeId::from_bytes(&tree_id_bytes))
    }
}

/// The chunks of a file that [`JjServerBackend::read_file_range`] streams.
pub type FileChunks = futures::stream::BoxStream<'static, BackendResult<Vec<u8>>>;

/// How many chunks [`JjServerBackend::read_file_range`] reads ahead of its
/// caller.
const RANGE_READ_AHEAD_CHUNKS: usize = 4;

/// Reads that jj-lib's [`Backend`] has no place for. jj-lib's tree type has no
/// file sizes, and its `read_file` reads a whole file from the start, while
/// jj-server stores a size with every file entry of a tree and serves byte
/// ranges. A client that serves files to a file system (a virtual file system
/// over a jj workspace, say) uses these to answer `stat` and partial reads
/// without downloading files.
impl JjServerBackend {
    /// The sizes of the files directly in tree `id`, as the server stores them
    /// with the tree, keyed by file id. Reads the tree like
    /// [`Backend::read_tree`] (one `ReadTree`, all pages; a tree staged in the
    /// write batcher needs no call) and reads no file content.
    ///
    /// A file staged in the write batcher has its staged length, which wins
    /// over the server's size (that can't be checked). A file with neither is
    /// left out. A tree staged in the write batcher has no sizes from the
    /// server, so only its staged files have one: until the batch is flushed,
    /// files it shares with the server, or too large to stage, are left out.
    /// Subtrees, symlinks and submodules are left out. The entries are
    /// verified against `id` as in `read_tree`, since the sizes are keyed by
    /// the ids they name.
    ///
    /// The first call turns on a hand-off: from then on, `read_tree` of a tree
    /// fetched from the server keeps its sizes, and a later call for the same
    /// path and tree uses them, once, and makes no call, unless newer trees
    /// pushed them out of the bounded hand-off.
    pub async fn read_tree_file_sizes(
        &self,
        path: &RepoPath,
        id: &TreeId,
    ) -> BackendResult<std::collections::HashMap<FileId, u64>> {
        self.tree_sizes.turn_on();
        if *id == self.empty_tree_id {
            return Ok(std::collections::HashMap::new());
        }
        let file_sizes = match self.tree_sizes.take(path, id) {
            Some(file_sizes) => file_sizes,
            None => {
                let (proto_entries, _) = self.read_tree_proto_entries(path, id).await?;
                let file_sizes = proto_file_sizes(&proto_entries);
                verify_git_tree_digest(&proto_entries, id)?;
                tree_from_proto_entries(proto_entries)?;
                file_sizes
            }
        };
        let staged_size = |file_id: &[u8]| {
            self.batcher
                .as_ref()
                .and_then(|batcher| batcher.get_staged_file(file_id))
                .map(|staged| staged.len() as u64)
        };
        let mut sizes = std::collections::HashMap::new();
        for (file_id, server_size) in file_sizes {
            let Some(size) = staged_size(file_id.as_bytes()).or(server_size) else {
                continue;
            };
            match sizes.entry(file_id) {
                std::collections::hash_map::Entry::Vacant(vacant) => {
                    vacant.insert(size);
                }
                std::collections::hash_map::Entry::Occupied(occupied)
                    if *occupied.get() != size =>
                {
                    return Err(BackendError::Other(
                        format!(
                            "ReadTree gave file {} two sizes, {} and {size}",
                            occupied.key().hex(),
                            occupied.get()
                        )
                        .into(),
                    ));
                }
                std::collections::hash_map::Entry::Occupied(_) => {}
            }
        }
        Ok(sizes)
    }

    /// Streams `length` bytes of file `id` from byte `offset`, or to the end of
    /// the file if `length` is `None`. Chunks are passed on as the server sends
    /// them (64 KiB each), so the first arrives before the file is read and a
    /// partial read costs only its range. The stream never yields more than
    /// `length` bytes, whatever the server sends, and never an empty chunk. A
    /// range that starts at or past the end of the file is empty. A file staged
    /// in the write batcher needs no call. Dropping the stream ends the call to
    /// the server. An error the server sends after the range's last byte still
    /// ends the stream with that error.
    ///
    /// A read of the whole file is checked against `id`: on a mismatch, the
    /// stream ends with an error after the bytes. `size` is the file's size if
    /// the caller knows it (from [`Self::read_tree_file_sizes`]):
    ///
    /// - With `size`, a read from 0 whose `length` is absent or at least `size`
    ///   is of the whole file. It is hashed as it streams, with no buffer and
    ///   no limit, and one that doesn't send exactly `size` bytes is an error.
    ///   A shorter read is not checked.
    /// - Without it, a read is of the whole file if it starts at 0 and has no
    ///   `length`, or ends before its `length` (it reached the end of the
    ///   file). The check holds the read in memory, up to the same 512 MiB as
    ///   [`Backend::read_file`]: a read from 0 with no `length` of a larger
    ///   file ends with an error at 512 MiB. A read from 0 whose `length` is
    ///   exactly the file's, or over 512 MiB, is not checked.
    ///
    /// Any other read is not checked, since a Git blob id covers the whole file
    /// only.
    pub async fn read_file_range(
        &self,
        path: &RepoPath,
        id: &FileId,
        offset: u64,
        length: Option<u64>,
        size: Option<u64>,
    ) -> BackendResult<FileChunks> {
        self.file_chunks(path, id, offset, length, size, true).await
    }

    /// [`Self::read_file_range`], with the check of a whole read against `id`
    /// left to the caller if `check_whole` is false (as `read_file` does, from
    /// the one buffer it collects anyway).
    async fn file_chunks(
        &self,
        path: &RepoPath,
        id: &FileId,
        offset: u64,
        length: Option<u64>,
        size: Option<u64>,
        check_whole: bool,
    ) -> BackendResult<FileChunks> {
        if length == Some(0) {
            return Ok(stream::empty().boxed());
        }
        // With the size known, a read from 0 that covers it is of the whole
        // file: hash it as it streams.
        let hashed_size = size.filter(|&size| {
            check_whole && offset == 0 && length.is_none_or(|length| length >= size)
        });
        // Without it, a read from 0 may turn out to be of the whole file: keep
        // it (up to the cap) to check it if it does.
        let check = check_whole
            && size.is_none()
            && offset == 0
            && length.is_none_or(|length| length <= MAX_STREAM_FILE_BYTES as u64);

        if let Some(batcher) = &self.batcher
            && let Some(staged) = batcher.get_staged_file(id.as_bytes())
        {
            // A staged file's length is known, whatever `size` says.
            if check_whole
                && offset == 0
                && length.is_none_or(|length| length >= staged.len() as u64)
            {
                verify_git_blob_digest(&staged, id.as_bytes(), "ReadFile")?;
            }
            let len = staged.len() as u64;
            let start = offset.min(len);
            let end = length.map_or(len, |length| start.saturating_add(length).min(len));
            if start == end {
                return Ok(stream::empty().boxed());
            }
            // Both are at most `len`, a `usize`.
            let range = start as usize..end as usize;
            return Ok(stream::iter([Ok(staged[range].to_vec())]).boxed());
        }

        let server_url = self.server_url.clone();
        let project_id = self.project_id.clone();
        let file_id_bytes = id.to_bytes().to_vec();
        let file_id_hex = id.hex();
        let path_str = optional_repo_path_hint(path);
        let batcher = self.batcher.clone();

        let chunks = run_on_tokio(crate::util::read_with_direct_retry(move || {
            let server_url = server_url.clone();
            let project_id = project_id.clone();
            let file_id_bytes = file_id_bytes.clone();
            let file_id_hex = file_id_hex.clone();
            let path_str = path_str.clone();
            let batcher = batcher.clone();
            async move {
                let resume_url = server_url.clone();
                let resume_project_id = project_id.clone();
                let resume_path = path_str.clone();
                let mut client = crate::util::connect_backend_client(server_url).await?;
                let via_daemon = crate::util::read_attempt_via_daemon();
                let res = client
                    .read_file(tonic::Request::new(
                        jj_server_common::backend::ReadFileRequest {
                            project_id,
                            file_id: file_id_bytes.clone(),
                            offset,
                            max_bytes: length.unwrap_or(0),
                            path: path_str,
                        },
                    ))
                    .await;
                let mut stream = match res {
                    Ok(r) => r.into_inner(),
                    Err(status) if status.code() == tonic::Code::NotFound => {
                        return Err(Box::new(BackendError::ObjectNotFound {
                            object_type: "file".into(),
                            hash: file_id_hex,
                            source: Some(status.into()),
                        })
                            as Box<dyn std::error::Error + Send + Sync>);
                    }
                    // The range starts past the end of the file. A whole read
                    // starts at 0, which is never past the end: there the file
                    // must be the empty one. jj-server checks the offset against
                    // the file's size before it streams anything, and reports a
                    // blob store's out-of-range after that as corruption, so this
                    // comes only as the call's status.
                    Err(status) if status.code() == tonic::Code::OutOfRange => {
                        if check || hashed_size.is_some() {
                            verify_git_blob_digest(b"", &file_id_bytes, "ReadFile").map_err(|err| {
                                Box::new(err) as Box<dyn std::error::Error + Send + Sync>
                            })?;
                        }
                        return Ok(None);
                    }
                    Err(status) => {
                        return Err(Box::new(status) as Box<dyn std::error::Error + Send + Sync>);
                    }
                };

                // Before any data reaches the caller, a daemon that fails here
                // makes the read retry directly. A later failure resumes the read
                // directly where the daemon stopped (see below).
                let first = match stream.next().await {
                    Some(Err(status)) if crate::util::is_transport_failure(&status) => {
                        return Err(Box::new(status) as Box<dyn std::error::Error + Send + Sync>);
                    }
                    other => other,
                };
                let mut stream = stream::iter(first).chain(stream).boxed();

                // Read on the shared runtime, which drives the connection, and
                // hand the chunks over to the caller's executor.
                let (tx, rx) = tokio::sync::mpsc::channel(RANGE_READ_AHEAD_CHUNKS);
                tokio::spawn(async move {
                    // Keeps the channel to the server while the stream is read.
                    let _client = client;
                    let mut _resumed_client = None;
                    // Bytes sent to the caller, and whether the read already resumed
                    // directly after the daemon failed.
                    let mut delivered = 0u64;
                    let mut resumed = false;
                    let status_error = |status: tonic::Status| {
                        if status.code() == tonic::Code::NotFound {
                            let mut source = Some(status.into());
                            if let Some(batcher) = &batcher {
                                batcher.explain_not_found(
                                    ObjectKind::File,
                                    &file_id_bytes,
                                    &mut source,
                                );
                            }
                            BackendError::ObjectNotFound {
                                object_type: "file".into(),
                                hash: file_id_hex.clone(),
                                source,
                            }
                        } else {
                            BackendError::Other(status.into())
                        }
                    };
                    let mut content = check.then(Vec::new);
                    // (hasher, the size it was started with, bytes hashed)
                    let mut hashed = hashed_size.map(|size| {
                        let mut hasher = gix::hash::hasher(gix::hash::Kind::Sha1);
                        hasher.update(&gix::objs::encode::loose_header(
                            gix::objs::Kind::Blob,
                            size,
                        ));
                        (hasher, size, 0u64)
                    });
                    let mut remaining = length.unwrap_or(u64::MAX);
                    while remaining > 0 {
                        let chunk = tokio::select! {
                            // The caller dropped the stream: dropping `stream`
                            // ends the call, even while the server sends nothing.
                            () = tx.closed() => return,
                            chunk = stream.next() => chunk,
                        };
                        let Some(chunk) = chunk else {
                            break;
                        };
                        let mut chunk = match chunk {
                            Ok(chunk) => chunk.chunk,
                            // The daemon failed after part of the file reached the
                            // caller: read the rest directly, feeding the same checks.
                            Err(status)
                                if via_daemon
                                    && !resumed
                                    && crate::util::is_transport_failure(&status) =>
                            {
                                tracing::debug!(
                                    "ReadFile through jj-server-daemon failed after {delivered} \
                                     bytes ({status}); resuming directly"
                                );
                                crate::daemon_client::mark_daemon_unavailable();
                                resumed = true;
                                let resume = async {
                                    let mut client =
                                        crate::util::connect_backend_client_direct(
                                            resume_url.clone(),
                                        )
                                        .await
                                        .map_err(|err| tonic::Status::unavailable(err.to_string()))?;
                                    let res = client
                                        .read_file(tonic::Request::new(
                                            jj_server_common::backend::ReadFileRequest {
                                                project_id: resume_project_id.clone(),
                                                file_id: file_id_bytes.clone(),
                                                offset: offset + delivered,
                                                max_bytes: if length.is_some() {
                                                    remaining
                                                } else {
                                                    0
                                                },
                                                path: resume_path.clone(),
                                            },
                                        ))
                                        .await?;
                                    Ok::<_, tonic::Status>((client, res.into_inner()))
                                };
                                match resume.await {
                                    Ok((client, resumed_stream)) => {
                                        _resumed_client = Some(client);
                                        stream = resumed_stream.boxed();
                                        continue;
                                    }
                                    // The daemon had sent the whole file.
                                    Err(status) if status.code() == tonic::Code::OutOfRange => {
                                        break;
                                    }
                                    Err(status) => {
                                        tx.send(Err(status_error(status))).await.ok();
                                        return;
                                    }
                                }
                            }
                            Err(status) => {
                                tx.send(Err(status_error(status))).await.ok();
                                return;
                            }
                        };
                        // Some consumers take an empty chunk for the end of the
                        // file.
                        if chunk.is_empty() {
                            continue;
                        }
                        // A server that sends more than asked for: keep only the
                        // range.
                        if chunk.len() as u64 > remaining {
                            chunk.truncate(remaining as usize);
                        }
                        remaining -= chunk.len() as u64;
                        delivered += chunk.len() as u64;
                        if let Some((hasher, _, read)) = &mut hashed {
                            hasher.update(&chunk);
                            *read += chunk.len() as u64;
                        }
                        if let Some(content) = &mut content {
                            if content
                                .len()
                                .checked_add(chunk.len())
                                .is_none_or(|n| n > MAX_STREAM_FILE_BYTES)
                            {
                                let err = BackendError::Other(
                                    format!(
                                        "ReadFile exceeded maximum allowed size of \
                                         {MAX_STREAM_FILE_BYTES} bytes for file {file_id_hex}"
                                    )
                                    .into(),
                                );
                                tx.send(Err(err)).await.ok();
                                return;
                            }
                            content.extend_from_slice(&chunk);
                        }
                        if tx.send(Ok(chunk)).await.is_err() {
                            // The caller dropped the stream.
                            return;
                        }
                    }
                    // The range is complete, but the server may still end the call
                    // with an error, as when its blob store finds the object longer
                    // than its record only after the range's last byte. The server
                    // stops at `max_bytes`, so this reads no more data, unless it
                    // ignores `max_bytes`: then there is nothing more to learn.
                    if remaining == 0 {
                        loop {
                            let item = tokio::select! {
                                () = tx.closed() => return,
                                item = stream.next() => item,
                            };
                            match item {
                                None => break,
                                Some(Ok(extra)) if extra.chunk.is_empty() => {}
                                Some(Ok(_)) => break,
                                // The daemon failed after the range's last byte: the
                                // data is complete, so the read does not fail.
                                Some(Err(status))
                                    if via_daemon
                                        && !resumed
                                        && crate::util::is_transport_failure(&status) =>
                                {
                                    tracing::debug!(
                                        "ReadFile through jj-server-daemon failed after its last \
                                         byte ({status}); ending the read"
                                    );
                                    crate::daemon_client::mark_daemon_unavailable();
                                    break;
                                }
                                Some(Err(status)) => {
                                    tx.send(Err(status_error(status))).await.ok();
                                    return;
                                }
                            }
                        }
                    }
                    if let Some((hasher, size, read)) = hashed {
                        let checked = if read == size {
                            check_git_blob_digest(hasher.try_finalize(), &file_id_bytes, "ReadFile")
                        } else {
                            Err(BackendError::Other(
                                format!(
                                    "ReadFile sent {read} bytes of file {file_id_hex} of size {size}"
                                )
                                .into(),
                            ))
                        };
                        if let Err(err) = checked {
                            tx.send(Err(err)).await.ok();
                        }
                    }
                    // The read is of the whole file if it ended before its length.
                    if let Some(content) = content
                        && (length.is_none() || remaining > 0)
                        && let Err(err) = verify_git_blob_digest(&content, &file_id_bytes, "ReadFile")
                    {
                        tx.send(Err(err)).await.ok();
                    }
                });
                Ok(Some(rx))
            }
        }))
        .await
        .map_err(|e| match e.downcast::<BackendError>() {
            Ok(err) => *err,
            Err(e) => BackendError::Other(e),
        })
        .map_err(|err| self.explain_not_found(ObjectKind::File, id.as_bytes(), err))?;

        Ok(match chunks {
            // A tokio receiver can be polled from any executor.
            Some(mut chunks) => stream::poll_fn(move |cx| chunks.poll_recv(cx)).boxed(),
            None => stream::empty().boxed(),
        })
    }
}
