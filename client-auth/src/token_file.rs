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

//! Reading a bearer token from a file: the `token_file` credentials source and the legacy
//! `JJ_SERVER_CLIENT_AUTH_TOKEN_FILE` variable.
//!
//! # Invariants
//! Symlinks are followed so Kubernetes projected-token rotation (`token -> ..data/token`)
//! works. The opened file must be a regular file of at most 64 KiB holding one token of
//! visible ASCII; a FIFO or a terminal fails fast. Any read failure fails closed: it never
//! falls back to another source. A token read is reused for 5 s per reader, so one reader
//! never re-reads a file more often. Errors never contain the file's content.

use std::fs;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use tonic::metadata::{Ascii, MetadataValue};

pub(crate) const MAX_TOKEN_FILE_BYTES: u64 = 64 * 1024;
pub(crate) const TOKEN_FILE_CACHE_TTL: Duration = Duration::from_secs(5);

/// Builds a sensitive `Bearer` header from a raw token, refusing anything but visible ASCII.
pub(crate) fn bearer_header(token: &str) -> Option<MetadataValue<Ascii>> {
    let trimmed = token.trim();
    if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_graphic()) {
        return None;
    }
    let mut header = String::with_capacity("Bearer ".len() + trimmed.len());
    header.push_str("Bearer ");
    header.push_str(trimmed);
    let parsed = MetadataValue::try_from(header.as_str()).ok();
    scrub(header.into_bytes());
    parsed.map(|mut v| {
        v.set_sensitive(true);
        v
    })
}

pub(crate) fn scrub(mut bytes: Vec<u8>) {
    bytes.fill(0);
    std::hint::black_box(bytes.as_slice());
}

/// Reads a token file and returns its `Bearer` header. `label` names the setting in errors.
pub(crate) fn read_token_file(path: &Path, label: &str) -> Result<MetadataValue<Ascii>, String> {
    let shown = path.display();
    // `O_NONBLOCK` makes a FIFO fail at the regular-file check instead of hanging, and
    // `O_NOCTTY` never acquires a controlling terminal.
    #[cfg(unix)]
    let opened = {
        use rustix::fs::{Mode, OFlags};
        rustix::fs::open(
            path,
            OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOCTTY | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map(fs::File::from)
        .map_err(std::io::Error::from)
    };
    #[cfg(not(unix))]
    let opened = fs::File::open(path);
    let file = opened.map_err(|e| format!("failed to open {label} '{shown}': {e}"))?;
    let metadata = file
        .metadata()
        .map_err(|e| format!("failed to inspect {label} '{shown}': {e}"))?;
    if !metadata.is_file() {
        return Err(format!("{label} '{shown}' must be a regular file"));
    }
    let mut raw = Vec::with_capacity(
        usize::try_from(metadata.len().min(MAX_TOKEN_FILE_BYTES)).unwrap_or(0) + 32,
    );
    if let Err(e) = file.take(MAX_TOKEN_FILE_BYTES + 1).read_to_end(&mut raw) {
        scrub(raw);
        return Err(format!("failed to read {label} '{shown}': {e}"));
    }
    if raw.len() as u64 > MAX_TOKEN_FILE_BYTES {
        scrub(raw);
        return Err(format!(
            "{label} '{shown}' exceeds maximum size of {MAX_TOKEN_FILE_BYTES} bytes"
        ));
    }
    let text = match String::from_utf8(raw) {
        Ok(s) => s,
        Err(e) => {
            scrub(e.into_bytes());
            return Err(format!("{label} '{shown}' is not valid UTF-8"));
        }
    };
    let result = if text.trim().is_empty() {
        Err(format!("{label} '{shown}' is empty"))
    } else {
        bearer_header(&text)
            .ok_or_else(|| format!("{label} '{shown}' contains invalid Bearer token characters"))
    };
    scrub(text.into_bytes());
    result
}

/// A token file with a 5 s read cache, owned by one origin's credential.
#[derive(Debug)]
pub(crate) struct TokenFileReader {
    path: PathBuf,
    label: &'static str,
    ttl: Duration,
    cached: Mutex<Option<(Instant, MetadataValue<Ascii>)>>,
}

impl TokenFileReader {
    pub(crate) fn new(path: PathBuf, label: &'static str) -> Self {
        Self {
            path,
            label,
            ttl: TOKEN_FILE_CACHE_TTL,
            cached: Mutex::new(None),
        }
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn label(&self) -> &'static str {
        self.label
    }

    pub(crate) fn header_at(&self, now: Instant) -> Result<MetadataValue<Ascii>, String> {
        {
            let guard = self.cached.lock().unwrap_or_else(|e| e.into_inner());
            if let Some((loaded_at, val)) = guard.as_ref()
                && now
                    .checked_duration_since(*loaded_at)
                    .is_some_and(|age| age < self.ttl)
            {
                return Ok(val.clone());
            }
        }
        let result = read_token_file(&self.path, self.label);
        let mut guard = self.cached.lock().unwrap_or_else(|e| e.into_inner());
        match &result {
            Ok(val) => {
                if guard.as_ref().is_none_or(|(at, _)| *at <= now) {
                    *guard = Some((now, val.clone()));
                }
            }
            Err(_) => {
                if guard.as_ref().is_some_and(|(at, _)| *at <= now) {
                    *guard = None;
                }
            }
        }
        result
    }

    pub(crate) fn header(&self) -> Result<MetadataValue<Ascii>, String> {
        self.header_at(Instant::now())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LABEL: &str = "JJ_SERVER_CLIENT_AUTH_TOKEN_FILE";

    fn assert_bearer(val: &MetadataValue<Ascii>, expected: &str) {
        assert!(val.is_sensitive());
        assert_eq!(val.to_str().unwrap(), expected);
    }

    #[test]
    fn follows_symlink_rotation_and_respects_the_ttl() {
        let dir = tempfile::tempdir().unwrap();
        #[cfg(unix)]
        let token_path = {
            use std::os::unix::fs::symlink;
            for (d, tok) in [("..v1", "token-v1\n"), ("..v2", "token-v2\n")] {
                fs::create_dir(dir.path().join(d)).unwrap();
                fs::write(dir.path().join(d).join("token"), tok).unwrap();
            }
            symlink("..v1", dir.path().join("..data")).unwrap();
            let link = dir.path().join("token");
            symlink("..data/token", &link).unwrap();
            link
        };
        #[cfg(not(unix))]
        let token_path = {
            let path = dir.path().join("token");
            fs::write(&path, "token-v1\n").unwrap();
            path
        };
        let reader = TokenFileReader::new(token_path.clone(), LABEL);
        let t0 = Instant::now();
        assert_bearer(&reader.header_at(t0).unwrap(), "Bearer token-v1");
        #[cfg(unix)]
        {
            let tmp = dir.path().join("..data_tmp");
            std::os::unix::fs::symlink("..v2", &tmp).unwrap();
            fs::rename(&tmp, dir.path().join("..data")).unwrap();
        }
        #[cfg(not(unix))]
        fs::write(&token_path, "token-v2\n").unwrap();
        assert_bearer(
            &reader.header_at(t0 + Duration::from_secs(4)).unwrap(),
            "Bearer token-v1",
        );
        assert_bearer(
            &reader.header_at(t0 + TOKEN_FILE_CACHE_TTL).unwrap(),
            "Bearer token-v2",
        );
        fs::remove_file(dir.path().join("..v2").join("token")).unwrap();
        let later = t0 + TOKEN_FILE_CACHE_TTL * 3;
        assert!(reader.header_at(later).is_err());
        assert!(reader.cached.lock().unwrap().is_none(), "failure evicts");
    }

    #[test]
    fn fails_closed_without_leaking_the_content() {
        let dir = tempfile::tempdir().unwrap();
        let read = |p: &Path| read_token_file(p, LABEL);
        assert!(read(&dir.path().join("missing")).is_err());
        assert!(read(dir.path()).unwrap_err().contains("regular file"));
        #[cfg(unix)]
        {
            let fifo = dir.path().join("token.fifo");
            let status = std::process::Command::new("mkfifo")
                .arg(&fifo)
                .status()
                .expect("run mkfifo");
            assert!(status.success(), "mkfifo failed");
            assert!(read(&fifo).unwrap_err().contains("regular file"));
        }
        let exact = dir.path().join("exact");
        fs::write(&exact, "a".repeat(MAX_TOKEN_FILE_BYTES as usize)).unwrap();
        assert!(read(&exact).is_ok());
        let big = dir.path().join("big");
        fs::write(&big, "s".repeat(MAX_TOKEN_FILE_BYTES as usize + 1)).unwrap();
        let err = read(&big).unwrap_err();
        assert!(err.contains("maximum size") && !err.contains("sss"));
        for content in ["", "  \r\n\t "] {
            let f = dir.path().join("empty");
            fs::write(&f, content).unwrap();
            assert!(read(&f).unwrap_err().contains("empty"));
        }
        let bad_utf8 = dir.path().join("bad-utf8");
        fs::write(&bad_utf8, [b's', b'e', 0xff]).unwrap();
        assert!(read(&bad_utf8).unwrap_err().contains("UTF-8"));
        for bad in [
            "secret-leak\r\nX-Injected: 1",
            "secret-leak with-space",
            "secret-leak\0nul",
            "secret-leak-é",
        ] {
            let f = dir.path().join("bad");
            fs::write(&f, bad).unwrap();
            let err = read(&f).unwrap_err();
            assert!(
                !err.contains("secret-leak") && !err.contains("X-Injected"),
                "{err}"
            );
        }
        let ok = dir.path().join("ok");
        fs::write(&ok, "  file-secret-token \n").unwrap();
        assert_bearer(&read(&ok).unwrap(), "Bearer file-secret-token");
    }

    #[test]
    fn poisoned_cache_recovers() {
        let dir = tempfile::tempdir().unwrap();
        let f = dir.path().join("tok");
        fs::write(&f, "after-poison\n").unwrap();
        let reader = std::sync::Arc::new(TokenFileReader::new(f, LABEL));
        let r2 = std::sync::Arc::clone(&reader);
        let _ = std::thread::spawn(move || {
            let _g = r2.cached.lock().unwrap();
            panic!("poison");
        })
        .join();
        assert_bearer(&reader.header().unwrap(), "Bearer after-poison");
    }
}
