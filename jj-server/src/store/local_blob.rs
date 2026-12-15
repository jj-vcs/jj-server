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

use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read as _, Seek as _, SeekFrom, Write as _};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt as _;
use sha2::{Digest as _, Sha256};
use tokio::io::AsyncWriteExt as _;

use crate::error_util::{StoreError, StoreResult};
use crate::hash_utils::compute_content_sha256;
use crate::store::blob_store::{
    validate_blob_key_path, validate_blob_prefix, BlobByteStream, BlobObjectMeta, BlobStore,
};
use crate::store::s3::blob_object_key;

static TMP_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Removes an uncommitted temp file on drop unless disarmed after atomic `rename(2)`.
struct TempFileGuard(Option<PathBuf>);

impl TempFileGuard {
    fn new(path: PathBuf) -> Self {
        Self(Some(path))
    }

    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = fs::remove_file(path);
        }
    }
}

/// Local filesystem content-addressed sharded blob store (`--blob-store-backend=local`).
///
/// Stores spilled objects under `<root_dir>/blobs/{aa}/{bb}/{sha256_hex}` using atomic
/// same-directory temp-file + `sync_all()` (`fsync`) + `rename(2)` + parent directory sync so
/// concurrent readers never observe partial writes and crashes never corrupt published blobs.
#[derive(Clone, Debug)]
pub struct LocalDiskBlobStore {
    root_dir: PathBuf,
}

impl LocalDiskBlobStore {
    pub fn new(root_dir: impl Into<PathBuf>) -> StoreResult<Self> {
        let root_dir = root_dir.into();
        if root_dir.as_os_str().is_empty() {
            return Err(StoreError::InvalidArgument(
                "blob_store_dir must not be empty".into(),
            ));
        }
        fs::create_dir_all(&root_dir).map_err(|e| {
            StoreError::Internal(format!(
                "create local blob store root {}: {e}",
                root_dir.display()
            ))
        })?;
        Ok(Self { root_dir })
    }

    pub fn root_dir(&self) -> &Path {
        &self.root_dir
    }

    /// Validates `key` as a safe relative object path and resolves it under `root_dir`.
    pub fn object_path(&self, key: &str) -> StoreResult<PathBuf> {
        validate_blob_key_path(key)?;
        let mut resolved = self.root_dir.clone();
        let mut segments = 0usize;
        for comp in Path::new(key).components() {
            match comp {
                Component::Normal(seg) => {
                    if seg.is_empty() {
                        return Err(StoreError::InvalidArgument(format!(
                            "empty path segment in local blob key {key:?}"
                        )));
                    }
                    resolved.push(seg);
                    segments += 1;
                }
                _ => {
                    return Err(StoreError::InvalidArgument(format!(
                        "unsafe path component in local blob key {key:?}"
                    )));
                }
            }
        }
        if segments == 0 {
            return Err(StoreError::InvalidArgument(format!(
                "empty local blob key {key:?}"
            )));
        }
        Ok(resolved)
    }

    fn prefix_scan_root(&self, prefix: &str) -> StoreResult<PathBuf> {
        validate_blob_prefix(prefix)?;
        let ends_with_slash = prefix.ends_with('/');
        let core = prefix.strip_suffix('/').unwrap_or(prefix);
        let resolved = self.object_path(core)?;
        if ends_with_slash {
            Ok(resolved)
        } else {
            Ok(resolved
                .parent()
                .map_or_else(|| self.root_dir.clone(), Path::to_path_buf))
        }
    }

    fn write_atomic_sync(
        final_path: &Path,
        content: &[u8],
        skip_if_present_same_len: bool,
    ) -> StoreResult<()> {
        if skip_if_present_same_len {
            if let Ok(meta) = fs::metadata(final_path) {
                if meta.is_file() && meta.len() == content.len() as u64 {
                    return Ok(());
                }
            }
        }

        let parent = final_path.parent().ok_or_else(|| {
            StoreError::Internal(format!(
                "local blob path {} has no parent directory",
                final_path.display()
            ))
        })?;
        fs::create_dir_all(parent).map_err(|e| {
            StoreError::Internal(format!(
                "create local blob shard dir {}: {e}",
                parent.display()
            ))
        })?;

        let file_name = final_path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("blob");
        let pid = std::process::id();

        let (mut tmp_file, tmp_path) = loop {
            let seq = TMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
            let nonce: u64 = rand::random();
            let candidate = parent.join(format!(".{file_name}.tmp.{pid}.{seq}.{nonce:016x}"));
            match OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&candidate)
            {
                Ok(f) => break (f, candidate),
                Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
                Err(e) => {
                    return Err(StoreError::Internal(format!(
                        "create temp blob file {}: {e}",
                        candidate.display()
                    )));
                }
            }
        };
        let mut guard = TempFileGuard::new(tmp_path.clone());

        let write_and_sync = (|| -> std::io::Result<()> {
            tmp_file.write_all(content)?;
            tmp_file.sync_all()?;
            Ok(())
        })();

        drop(tmp_file);

        if let Err(e) = write_and_sync {
            return Err(StoreError::Internal(format!(
                "write/fsync temp blob file {}: {e}",
                tmp_path.display()
            )));
        }

        if let Err(e) = fs::rename(&tmp_path, final_path) {
            return Err(StoreError::Internal(format!(
                "atomic rename {} -> {}: {e}",
                tmp_path.display(),
                final_path.display()
            )));
        }
        guard.disarm();

        if let Ok(dir) = File::open(parent) {
            let _ = dir.sync_all();
        }

        Ok(())
    }

    fn read_range_sync(
        final_path: &Path,
        offset: u64,
        length: u64,
    ) -> StoreResult<Option<(Bytes, u64)>> {
        let mut file = match File::open(final_path) {
            Ok(f) => f,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(e) => {
                return Err(StoreError::Internal(format!(
                    "open local blob {}: {e}",
                    final_path.display()
                )));
            }
        };
        let meta = file.metadata().map_err(|e| {
            StoreError::Internal(format!("stat local blob {}: {e}", final_path.display()))
        })?;
        if !meta.is_file() {
            return Err(StoreError::Internal(format!(
                "local blob path {} is not a regular file",
                final_path.display()
            )));
        }
        let total_size = meta.len();
        if total_size == 0 || offset >= total_size {
            return Ok(Some((Bytes::new(), total_size)));
        }
        let avail = total_size - offset;
        let to_read = if length == 0 {
            avail
        } else {
            avail.min(length)
        };
        let cap = usize::try_from(to_read).map_err(|_| {
            StoreError::InvalidArgument(format!(
                "requested local blob range length {to_read} exceeds addressable memory"
            ))
        })?;

        file.seek(SeekFrom::Start(offset)).map_err(|e| {
            StoreError::Internal(format!(
                "seek local blob {} to {offset}: {e}",
                final_path.display()
            ))
        })?;
        let mut buf = Vec::with_capacity(cap);
        file.take(to_read).read_to_end(&mut buf).map_err(|e| {
            StoreError::Internal(format!(
                "read range from local blob {}: {e}",
                final_path.display()
            ))
        })?;
        Ok(Some((Bytes::from(buf), total_size)))
    }

    fn list_prefix_sync(
        root_dir: &Path,
        scan_root: &Path,
        prefix: &str,
        limit: Option<usize>,
    ) -> StoreResult<Vec<BlobObjectMeta>> {
        if limit == Some(0) {
            return Ok(Vec::new());
        }
        enum WalkItem {
            Dir(PathBuf),
            File(PathBuf),
        }

        let mut out = Vec::new();
        let mut stack = vec![WalkItem::Dir(scan_root.to_path_buf())];

        while let Some(item) = stack.pop() {
            match item {
                WalkItem::File(path) => {
                    let Ok(rel) = path.strip_prefix(root_dir) else {
                        continue;
                    };
                    let rel_key = rel
                        .components()
                        .filter_map(|c| match c {
                            Component::Normal(s) => s.to_str(),
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                        .join("/");
                    if !rel_key.starts_with(prefix) {
                        continue;
                    }
                    let meta = match fs::symlink_metadata(&path) {
                        Ok(m) => m,
                        Err(e) if e.kind() == ErrorKind::NotFound => continue,
                        Err(e) => {
                            return Err(StoreError::Internal(format!(
                                "stat local blob {}: {e}",
                                path.display()
                            )));
                        }
                    };
                    if !meta.is_file() {
                        continue;
                    }
                    out.push(BlobObjectMeta {
                        key: rel_key,
                        size: meta.len(),
                        etag: None,
                    });
                    if let Some(max) = limit {
                        if out.len() >= max {
                            return Ok(out);
                        }
                    }
                }
                WalkItem::Dir(dir) => {
                    let entries = match fs::read_dir(&dir) {
                        Ok(rd) => rd,
                        Err(e) if e.kind() == ErrorKind::NotFound => continue,
                        Err(e) => {
                            return Err(StoreError::Internal(format!(
                                "list local blob dir {}: {e}",
                                dir.display()
                            )));
                        }
                    };

                    let mut children: Vec<(String, WalkItem)> = Vec::new();
                    for entry_res in entries {
                        let entry = match entry_res {
                            Ok(e) => e,
                            Err(e) if e.kind() == ErrorKind::NotFound => continue,
                            Err(e) => {
                                return Err(StoreError::Internal(format!(
                                    "read dir entry in {}: {e}",
                                    dir.display()
                                )));
                            }
                        };
                        let name_os = entry.file_name();
                        let Some(name) = name_os.to_str() else {
                            continue;
                        };
                        // Skip hidden in-flight atomic temp files
                        // (`.<name>.tmp.<pid>.<seq>.<nonce>`).
                        if name.starts_with('.') {
                            continue;
                        }
                        let file_type = match entry.file_type() {
                            Ok(ft) => ft,
                            Err(e) if e.kind() == ErrorKind::NotFound => continue,
                            Err(e) => {
                                return Err(StoreError::Internal(format!(
                                    "stat dir entry {}: {e}",
                                    entry.path().display()
                                )));
                            }
                        };
                        if file_type.is_symlink() {
                            continue;
                        }
                        if file_type.is_dir() {
                            // Append '/' so directory ordering matches S3 flat-key UTF-8 ordering.
                            children.push((format!("{name}/"), WalkItem::Dir(entry.path())));
                        } else if file_type.is_file() {
                            children.push((name.to_string(), WalkItem::File(entry.path())));
                        }
                    }

                    // Sort ascending, then push in reverse so LIFO pops strictly ascending.
                    children.sort_by(|a, b| a.0.cmp(&b.0));
                    for (_, child) in children.into_iter().rev() {
                        stack.push(child);
                    }
                }
            }
        }

        out.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(out)
    }
}

#[async_trait]
impl BlobStore for LocalDiskBlobStore {
    async fn put_object(&self, key: &str, content: Bytes, sha256: &[u8; 32]) -> StoreResult<()> {
        let final_path = self.object_path(key)?;
        let actual_sha256 = compute_content_sha256(&content);
        if actual_sha256 != *sha256 {
            return Err(StoreError::InvalidArgument(format!(
                "local blob SHA-256 mismatch for {key:?}: expected {}, computed {}",
                hex::encode(sha256),
                hex::encode(actual_sha256)
            )));
        }

        let is_canonical_content_key = key == blob_object_key(sha256);

        tokio::task::spawn_blocking(move || {
            Self::write_atomic_sync(&final_path, &content, is_canonical_content_key)
        })
        .await
        .map_err(|e| StoreError::Internal(format!("local blob put join error: {e}")))?
    }

    async fn put_object_stream(
        &self,
        key: &str,
        content_len: u64,
        sha256: &[u8; 32],
        mut stream: BlobByteStream,
    ) -> StoreResult<()> {
        let final_path = self.object_path(key)?;
        let parent = final_path
            .parent()
            .ok_or_else(|| {
                StoreError::Internal(format!(
                    "local blob path {} has no parent directory",
                    final_path.display()
                ))
            })?
            .to_path_buf();
        tokio::fs::create_dir_all(&parent).await.map_err(|e| {
            StoreError::Internal(format!(
                "create local blob shard dir {}: {e}",
                parent.display()
            ))
        })?;

        let file_name = final_path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("blob");
        let pid = std::process::id();
        let (mut tmp_file, tmp_path) = loop {
            let seq = TMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
            let nonce: u64 = rand::random();
            let candidate = parent.join(format!(".{file_name}.tmp.{pid}.{seq}.{nonce:016x}"));
            match tokio::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&candidate)
                .await
            {
                Ok(f) => break (f, candidate),
                Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
                Err(e) => {
                    return Err(StoreError::Internal(format!(
                        "create temp blob file {}: {e}",
                        candidate.display()
                    )));
                }
            }
        };
        let mut guard = TempFileGuard::new(tmp_path.clone());

        let mut hasher = Sha256::new();
        let mut written: u64 = 0;
        while let Some(item) = stream.next().await {
            let chunk = item?;
            let chunk_len = chunk.len() as u64;
            let next_written = written.checked_add(chunk_len).ok_or_else(|| {
                StoreError::InvalidArgument(format!("stream for {key:?} length overflow"))
            })?;
            if next_written > content_len {
                return Err(StoreError::InvalidArgument(format!(
                    "stream for {key:?} exceeded declared size {content_len}"
                )));
            }
            if !chunk.is_empty() {
                hasher.update(&chunk);
                tmp_file.write_all(&chunk).await.map_err(|e| {
                    StoreError::Internal(format!(
                        "write temp blob file {}: {e}",
                        tmp_path.display()
                    ))
                })?;
                written = next_written;
            }
        }

        if written != content_len {
            return Err(StoreError::InvalidArgument(format!(
                "stream for {key:?} ended at {written} != declared size {content_len}"
            )));
        }

        let digest = hasher.finalize();
        let mut actual_sha256 = [0u8; 32];
        actual_sha256.copy_from_slice(&digest);
        if actual_sha256 != *sha256 {
            return Err(StoreError::InvalidArgument(format!(
                "local blob stream SHA-256 mismatch for {key:?}: expected {}, computed {}",
                hex::encode(sha256),
                hex::encode(actual_sha256)
            )));
        }

        tmp_file.sync_all().await.map_err(|e| {
            StoreError::Internal(format!("fsync temp blob file {}: {e}", tmp_path.display()))
        })?;
        drop(tmp_file);

        tokio::fs::rename(&tmp_path, &final_path)
            .await
            .map_err(|e| {
                StoreError::Internal(format!(
                    "atomic rename {} -> {}: {e}",
                    tmp_path.display(),
                    final_path.display()
                ))
            })?;
        guard.disarm();

        let _ = tokio::task::spawn_blocking(move || {
            if let Ok(dir) = File::open(&parent) {
                let _ = dir.sync_all();
            }
        })
        .await;

        Ok(())
    }

    async fn get_object(&self, key: &str) -> StoreResult<Option<Bytes>> {
        let final_path = self.object_path(key)?;
        tokio::task::spawn_blocking(move || match fs::read(&final_path) {
            Ok(bytes) => Ok(Some(Bytes::from(bytes))),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(StoreError::Internal(format!(
                "read local blob {}: {e}",
                final_path.display()
            ))),
        })
        .await
        .map_err(|e| StoreError::Internal(format!("local blob get join error: {e}")))?
    }

    async fn get_object_range(
        &self,
        key: &str,
        offset: u64,
        length: u64,
    ) -> StoreResult<Option<(Bytes, u64)>> {
        let final_path = self.object_path(key)?;
        tokio::task::spawn_blocking(move || Self::read_range_sync(&final_path, offset, length))
            .await
            .map_err(|e| StoreError::Internal(format!("local blob range get join error: {e}")))?
    }

    async fn head_object(&self, key: &str) -> StoreResult<bool> {
        let final_path = self.object_path(key)?;
        tokio::task::spawn_blocking(move || match fs::metadata(&final_path) {
            Ok(meta) => Ok(meta.is_file()),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
            Err(e) => Err(StoreError::Internal(format!(
                "stat local blob {}: {e}",
                final_path.display()
            ))),
        })
        .await
        .map_err(|e| StoreError::Internal(format!("local blob head join error: {e}")))?
    }

    async fn delete_object(&self, key: &str) -> StoreResult<()> {
        let final_path = self.object_path(key)?;
        tokio::task::spawn_blocking(move || match fs::remove_file(&final_path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(StoreError::Internal(format!(
                "delete local blob {}: {e}",
                final_path.display()
            ))),
        })
        .await
        .map_err(|e| StoreError::Internal(format!("local blob delete join error: {e}")))?
    }

    async fn list_prefix(&self, prefix: &str) -> StoreResult<Vec<BlobObjectMeta>> {
        let scan_root = self.prefix_scan_root(prefix)?;
        let root_dir = self.root_dir.clone();
        let prefix_owned = prefix.to_string();
        tokio::task::spawn_blocking(move || {
            Self::list_prefix_sync(&root_dir, &scan_root, &prefix_owned, None)
        })
        .await
        .map_err(|e| StoreError::Internal(format!("local blob list join error: {e}")))?
    }

    async fn list_prefix_with_limit(
        &self,
        prefix: &str,
        limit: usize,
    ) -> StoreResult<Vec<BlobObjectMeta>> {
        let scan_root = self.prefix_scan_root(prefix)?;
        let root_dir = self.root_dir.clone();
        let prefix_owned = prefix.to_string();
        tokio::task::spawn_blocking(move || {
            Self::list_prefix_sync(&root_dir, &scan_root, &prefix_owned, Some(limit))
        })
        .await
        .map_err(|e| StoreError::Internal(format!("local blob list join error: {e}")))?
    }

    fn backend_name(&self) -> &'static str {
        "local"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::stream;

    fn isolated_tempdir() -> tempfile::TempDir {
        let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let candidate = std::env::temp_dir();
        let base = if candidate.is_absolute() && !candidate.starts_with(&manifest_dir) {
            candidate.join("jj-server-blob-range-tests")
        } else {
            PathBuf::from("/tmp/jj-server-blob-range-tests")
        };
        fs::create_dir_all(&base).expect("create test scratch dir");
        tempfile::Builder::new()
            .prefix("local-blob-range-")
            .tempdir_in(&base)
            .expect("create tempdir")
    }

    fn real_source_payload() -> Bytes {
        let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut raw = fs::read(manifest_dir.join("src/store/local_blob.rs"))
            .expect("read src/store/local_blob.rs");
        raw.extend_from_slice(&fs::read(manifest_dir.join("Cargo.toml")).expect("read Cargo.toml"));
        assert!(raw.len() > 4096);
        Bytes::from(raw)
    }

    #[tokio::test]
    async fn local_disk_blob_store_range_stream_list_and_delete() {
        let tmp = isolated_tempdir();
        let store = LocalDiskBlobStore::new(tmp.path()).expect("new store");

        let payload = real_source_payload();
        let total = payload.len() as u64;
        let sha = compute_content_sha256(&payload);
        let key = blob_object_key(&sha);

        let empty_sha = compute_content_sha256(b"");
        let empty_key = blob_object_key(&empty_sha);

        // Missing object and unsafe key checks.
        assert_eq!(store.get_object_range(&key, 0, 128).await.unwrap(), None);
        for bad in [
            "",
            "/abs",
            "blobs/aa/",
            "blobs//aa",
            "blobs/a..b",
            "blobs/./aa",
            "a\\b",
            "a\0b",
        ] {
            assert!(
                matches!(
                    store.get_object_range(bad, 0, 16).await,
                    Err(StoreError::InvalidArgument(_))
                ),
                "expected InvalidArgument for {bad:?}"
            );
        }

        // Write via put_object_stream in real chunks, then verify range reads.
        let chunk_vecs: Vec<StoreResult<Bytes>> = payload
            .chunks(1024)
            .map(|c| Ok(Bytes::copy_from_slice(c)))
            .collect();
        store
            .put_object_stream(&key, total, &sha, Box::pin(stream::iter(chunk_vecs)))
            .await
            .expect("put_object_stream");
        store
            .put_object(&empty_key, Bytes::new(), &empty_sha)
            .await
            .expect("put empty");

        // Full read (offset=0, length=0).
        let (full, full_total) = store.get_object_range(&key, 0, 0).await.unwrap().unwrap();
        assert_eq!(full_total, total);
        assert_eq!(full, payload);

        // Mid-file slice via seek + take.
        let (mid, mid_total) = store
            .get_object_range(&key, 300, 1500)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(mid_total, total);
        assert_eq!(mid.as_ref(), &payload[300..1800]);

        // Open-ended slice (offset > 0, length = 0).
        let tail_start = total - 250;
        let (tail, tail_total) = store
            .get_object_range(&key, tail_start, 0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(tail_total, total);
        assert_eq!(tail.as_ref(), &payload[tail_start as usize..]);

        // Tail slice extending past EOF clamps cleanly.
        let (clamped, clamped_total) = store
            .get_object_range(&key, total - 75, 4096)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(clamped_total, total);
        assert_eq!(clamped.as_ref(), &payload[(total - 75) as usize..]);

        // At EOF, past EOF, and u64::MAX return empty Bytes + total_size.
        assert_eq!(
            store.get_object_range(&key, total, 64).await.unwrap(),
            Some((Bytes::new(), total))
        );
        assert_eq!(
            store
                .get_object_range(&key, total + 1000, 64)
                .await
                .unwrap(),
            Some((Bytes::new(), total))
        );
        assert_eq!(
            store
                .get_object_range(&key, u64::MAX, u64::MAX)
                .await
                .unwrap(),
            Some((Bytes::new(), total))
        );

        // Empty 0-byte blob.
        assert_eq!(
            store.get_object_range(&empty_key, 0, 0).await.unwrap(),
            Some((Bytes::new(), 0))
        );
        assert_eq!(
            store.get_object_range(&empty_key, 0, 512).await.unwrap(),
            Some((Bytes::new(), 0))
        );
        assert_eq!(
            store.get_object_range(&empty_key, 42, 10).await.unwrap(),
            Some((Bytes::new(), 0))
        );

        // Reject mismatched length / SHA-256 on put_object_stream without creating final file.
        let bad_key = "uploads/proj/0123456789abcdef0123456789abcdef/bad";
        assert!(matches!(
            store
                .put_object_stream(
                    bad_key,
                    10,
                    &sha,
                    Box::pin(stream::iter(vec![Ok(Bytes::from_static(b"short"))])),
                )
                .await,
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(!store.head_object(bad_key).await.unwrap());

        // List prefix sorting, hidden temp exclusion, limit, and idempotent delete.
        let pfx = "uploads/demo/0123456789abcdef0123456789abcdef/";
        let k_meta = format!("{pfx}_meta");
        let k_c0 = format!("{pfx}00000000000000000000");
        let k_c1 = format!("{pfx}00000000000000000005");
        store
            .put_object(
                &k_meta,
                Bytes::from_static(b"{}"),
                &compute_content_sha256(b"{}"),
            )
            .await
            .unwrap();
        store
            .put_object(
                &k_c1,
                Bytes::from_static(b"world"),
                &compute_content_sha256(b"world"),
            )
            .await
            .unwrap();
        store
            .put_object(
                &k_c0,
                Bytes::from_static(b"hello"),
                &compute_content_sha256(b"hello"),
            )
            .await
            .unwrap();

        let listed = store.list_prefix(pfx).await.unwrap();
        assert_eq!(
            listed
                .iter()
                .map(|m| (m.key.as_str(), m.size))
                .collect::<Vec<_>>(),
            vec![(k_c0.as_str(), 5), (k_c1.as_str(), 5), (k_meta.as_str(), 2)]
        );
        let limited = store.list_prefix_with_limit(pfx, 2).await.unwrap();
        assert_eq!(limited.len(), 2);
        assert_eq!(limited[0].key, k_c0);
        assert_eq!(limited[1].key, k_c1);

        assert!(store
            .list_prefix("uploads/missing/")
            .await
            .unwrap()
            .is_empty());

        store.delete_object(&k_c0).await.unwrap();
        store.delete_object(&k_c0).await.unwrap();
        assert!(!store.head_object(&k_c0).await.unwrap());
    }
}
