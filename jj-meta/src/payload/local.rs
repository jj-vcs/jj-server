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

//! Local filesystem payload store using atomic temp-file + fsync + rename writes.

use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write as _};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;

use crate::payload::{normalize_safe_object_key, PayloadError, PayloadStore};

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempFileGuard(Option<PathBuf>);

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if let Some(p) = self.0.take() {
            let _ = fs::remove_file(p);
        }
    }
}

/// Local filesystem [`PayloadStore`] rooted at `root_dir`.
#[derive(Clone, Debug)]
pub struct LocalPayloadStore {
    root_dir: PathBuf,
}

impl LocalPayloadStore {
    pub fn new(root_dir: impl AsRef<Path>) -> Result<Self, PayloadError> {
        let raw = root_dir.as_ref().to_string_lossy();
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(PayloadError::InvalidArgument(
                "local payload store rootDir is required".to_string(),
            ));
        }
        let cleaned = normalize_dir_path(Path::new(trimmed));
        if cleaned == Path::new(".") || cleaned.as_os_str().is_empty() {
            return Err(PayloadError::InvalidArgument(format!(
                "local payload store rootDir {trimmed:?} must be an explicit directory path"
            )));
        }
        Ok(Self { root_dir: cleaned })
    }

    pub fn root_dir(&self) -> &Path {
        &self.root_dir
    }

    fn resolve_path(&self, raw_key: &str) -> Result<PathBuf, PayloadError> {
        let key = normalize_safe_object_key(raw_key)?;
        let mut dst = self.root_dir.clone();
        for seg in key.split('/') {
            dst.push(seg);
        }
        if !dst.starts_with(&self.root_dir) || dst == self.root_dir {
            return Err(PayloadError::InvalidArgument(format!(
                "payload key {raw_key:?} escapes root directory"
            )));
        }
        Ok(dst)
    }
}

fn normalize_dir_path(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            other => out.push(other.as_os_str()),
        }
    }
    if out.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        out
    }
}

#[async_trait]
impl PayloadStore for LocalPayloadStore {
    async fn ensure_bucket(&self) -> Result<(), PayloadError> {
        let root = self.root_dir.clone();
        tokio::task::spawn_blocking(move || {
            fs::create_dir_all(&root).map_err(|e| {
                PayloadError::Other(format!("create local payload dir {}: {e}", root.display()))
            })
        })
        .await
        .map_err(|e| PayloadError::Other(format!("local ensure_bucket join error: {e}")))?
    }

    async fn put(&self, key: &str, data: &[u8]) -> Result<(), PayloadError> {
        let dst_path = self.resolve_path(key)?;
        let key_owned = key.to_string();
        let bytes = data.to_vec();

        tokio::task::spawn_blocking(move || {
            let parent = dst_path.parent().ok_or_else(|| {
                PayloadError::Other(format!("payload path for {key_owned:?} has no parent"))
            })?;
            fs::create_dir_all(parent).map_err(|e| {
                PayloadError::Other(format!("create payload parent dir for {key_owned:?}: {e}"))
            })?;

            let pid = std::process::id();
            let (mut tmp_file, tmp_path) = loop {
                let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
                let nonce: u64 = rand::random();
                let cand = parent.join(format!(".payload-{pid}-{seq}-{nonce:016x}.tmp"));
                match OpenOptions::new().write(true).create_new(true).open(&cand) {
                    Ok(f) => break (f, cand),
                    Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
                    Err(e) => {
                        return Err(PayloadError::Other(format!(
                            "create temp payload file for {key_owned:?}: {e}"
                        )));
                    }
                }
            };
            let mut guard = TempFileGuard(Some(tmp_path.clone()));

            tmp_file.write_all(&bytes).map_err(|e| {
                PayloadError::Other(format!("write temp payload file for {key_owned:?}: {e}"))
            })?;
            tmp_file.sync_all().map_err(|e| {
                PayloadError::Other(format!("fsync temp payload file for {key_owned:?}: {e}"))
            })?;
            drop(tmp_file);

            fs::rename(&tmp_path, &dst_path).map_err(|e| {
                PayloadError::Other(format!("rename payload file for {key_owned:?}: {e}"))
            })?;
            guard.0 = None;
            Ok(())
        })
        .await
        .map_err(|e| PayloadError::Other(format!("local put join error: {e}")))?
    }

    async fn get(&self, key: &str) -> Result<Vec<u8>, PayloadError> {
        let dst_path = self.resolve_path(key)?;
        let key_owned = key.to_string();

        tokio::task::spawn_blocking(move || match fs::read(&dst_path) {
            Ok(raw) => Ok(raw),
            Err(e) if e.kind() == ErrorKind::NotFound => Err(PayloadError::NotFound(key_owned)),
            Err(e) => Err(PayloadError::Other(format!(
                "read local payload {key_owned:?}: {e}"
            ))),
        })
        .await
        .map_err(|e| PayloadError::Other(format!("local get join error: {e}")))?
    }

    fn backend_name(&self) -> &'static str {
        "local"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn local_store_round_trip_and_safety() {
        let tmp = tempfile::Builder::new()
            .prefix("jjmeta-local-payload-")
            .tempdir()
            .unwrap();
        let root_dir = tmp.path().join("payloads");

        let st = LocalPayloadStore::new(root_dir.to_str().unwrap()).unwrap();
        st.ensure_bucket().await.unwrap();
        st.ensure_bucket().await.unwrap();

        let large: Vec<u8> = (0..(64 * 1024 + 137))
            .map(|i| ((i * 17 + 3) & 0xff) as u8)
            .collect();
        let key = "contexts/ctx-001/abcdef0123456789.bin";
        st.put(key, &large).await.unwrap();
        assert_eq!(st.get(key).await.unwrap(), large);

        // Atomic overwrite.
        let updated = b"updated payload bytes";
        st.put(key, updated).await.unwrap();
        assert_eq!(st.get(key).await.unwrap(), updated);

        // Missing key -> NotFound.
        assert!(matches!(
            st.get("contexts/missing/none.bin").await,
            Err(PayloadError::NotFound(_))
        ));

        // Reject traversal and malformed keys.
        for bad_key in [
            "",
            "/",
            "/leading",
            "trailing/",
            "../escape",
            "a/../b",
            "a/./b",
            "a//b",
            "a\\b",
            "a\0b",
        ] {
            assert!(
                st.put(bad_key, b"x").await.is_err(),
                "Put({bad_key:?}) expected error"
            );
            assert!(
                st.get(bad_key).await.is_err(),
                "Get({bad_key:?}) expected error"
            );
        }

        assert!(LocalPayloadStore::new("").is_err());
        assert!(LocalPayloadStore::new(".").is_err());
    }
}
