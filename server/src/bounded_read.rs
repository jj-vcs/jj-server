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

//! Bounded reads of operator-configured files at start-up.
//!
//! # Ordering and Failure Modes
//! [`read_regular_file`] checks the path's metadata before opening it, so a FIFO, socket or
//! device at a configured path fails start-up with an error instead of blocking it or streaming
//! into memory. The read itself is capped at the limit plus one byte, so a file that grows
//! between the check and the read is refused too. The path is operator-controlled, so a swap
//! between the check and the open is not defended against.

use std::io::Read;
use std::path::Path;

/// Reads `path`, which `what` names in errors (a flag such as `--auth-config`), refusing
/// anything that is not a regular file or is larger than `max_bytes`.
pub(crate) fn read_regular_file(
    path: &Path,
    what: &str,
    max_bytes: u64,
) -> Result<Vec<u8>, String> {
    let shown = path.display();
    let meta = std::fs::metadata(path).map_err(|e| format!("cannot read {what} '{shown}': {e}"))?;
    if !meta.is_file() {
        return Err(format!("{what} '{shown}' is not a regular file"));
    }
    if meta.len() > max_bytes {
        return Err(format!("{what} '{shown}' is larger than {max_bytes} bytes"));
    }
    let file =
        std::fs::File::open(path).map_err(|e| format!("cannot read {what} '{shown}': {e}"))?;
    let mut buf = Vec::new();
    file.take(max_bytes.saturating_add(1))
        .read_to_end(&mut buf)
        .map_err(|e| format!("cannot read {what} '{shown}': {e}"))?;
    if buf.len() as u64 > max_bytes {
        return Err(format!("{what} '{shown}' is larger than {max_bytes} bytes"));
    }
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refuses_fifos_directories_and_oversized_files() {
        let dir = tempfile::tempdir().expect("tempdir");
        let fifo = dir.path().join("fifo");
        let status = std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .expect("run mkfifo");
        assert!(status.success());
        // A FIFO with no writer would block a plain read forever.
        let err = read_regular_file(&fifo, "--auth-config", 1024).unwrap_err();
        assert!(err.contains("is not a regular file"), "{err}");
        let err = read_regular_file(dir.path(), "--auth-config", 1024).unwrap_err();
        assert!(err.contains("is not a regular file"), "{err}");
        let big = dir.path().join("big");
        std::fs::write(&big, vec![b'x'; 1025]).unwrap();
        let err = read_regular_file(&big, "--auth-config", 1024).unwrap_err();
        assert!(err.contains("larger than 1024 bytes"), "{err}");
        let ok = dir.path().join("ok");
        std::fs::write(&ok, b"fits").unwrap();
        assert_eq!(
            read_regular_file(&ok, "--auth-config", 1024).unwrap(),
            b"fits"
        );
    }
}
