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
//!
//! A secret pasted where its file's path belongs must not reach the logs, so an error shows the
//! value only if it is an absolute path or names something that exists (see [`shown_path`]).

use std::fs::File;
use std::io::{self, Read};
use std::path::Path;

/// Reads `path`, which `what` names in errors (a flag such as `--auth-config`), refusing
/// anything that is not a regular file or is larger than `max_bytes`.
pub(crate) fn read_regular_file(
    path: &Path,
    what: &str,
    max_bytes: u64,
) -> Result<Vec<u8>, String> {
    if is_file_contents(path) {
        return Err(format!(
            "{what} must be a file path, not the contents of the file (the value is not shown)"
        ));
    }
    let shown = shown_path(path);
    let file = open_regular_file(path).map_err(|e| format!("cannot read {what} {shown}: {e}"))?;
    let mut buf = Vec::new();
    file.take(max_bytes.saturating_add(1))
        .read_to_end(&mut buf)
        .map_err(|e| format!("cannot read {what} {shown}: {e}"))?;
    if buf.len() as u64 > max_bytes {
        return Err(format!("{what} {shown} is larger than {max_bytes} bytes"));
    }
    Ok(buf)
}

/// Opens `path` for reading if it is a regular file. Anything else is an error instead of an open
/// that blocks (a FIFO with no writer) or a read that never ends (a device).
pub(crate) fn open_regular_file(path: &Path) -> io::Result<File> {
    require_regular(&std::fs::metadata(path)?)?;
    File::open(path)
}

/// [`open_regular_file`] for a file that is read again while the server runs.
pub(crate) async fn open_regular_file_async(path: &Path) -> io::Result<tokio::fs::File> {
    require_regular(&tokio::fs::metadata(path).await?)?;
    tokio::fs::File::open(path).await
}

fn require_regular(meta: &std::fs::Metadata) -> io::Result<()> {
    if meta.is_file() {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "it is not a regular file",
        ))
    }
}

/// `path` for an error message, quoted. A relative path to nothing is not shown, because it could
/// be the file's contents, such as a key or a token, given instead of its path.
pub(crate) fn shown_path(path: &Path) -> String {
    if !is_file_contents(path) && (path.is_absolute() || path.exists()) {
        format!("'{}'", path.display())
    } else {
        "(value not shown: it is neither an absolute path nor an existing file, so it could be \
         the file's contents)"
            .to_string()
    }
}

/// Whether `path` is not a path but pasted file contents: it has a line break, a PEM header, or
/// a component longer than any file system allows.
fn is_file_contents(path: &Path) -> bool {
    let text = path.to_string_lossy();
    text.contains(['\n', '\r'])
        || text.contains("-----BEGIN")
        || text.split('/').any(|component| component.len() > 255)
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

    #[test]
    fn pasted_file_contents_are_refused_without_being_printed() {
        let secret = "c2VjcmV0LWtleS1ib2R5";
        for pasted in [
            format!("-----BEGIN PRIVATE KEY-----\n{secret}\n-----END PRIVATE KEY-----\n"),
            format!("-----BEGIN PRIVATE KEY----- {secret} -----END PRIVATE KEY-----"),
            format!("{secret}\n{secret}"),
            secret.repeat(20),
        ] {
            let err = read_regular_file(Path::new(&pasted), "--tls-key", 1024).unwrap_err();
            assert!(err.contains("--tls-key must be a file path"), "{err}");
            assert!(!err.contains(secret), "{err}");
        }
        // Short enough for a file name, or split into short parts by the slashes of base64.
        for pasted in [secret.repeat(9), format!("{secret}/{secret}/").repeat(10)] {
            let err = read_regular_file(Path::new(&pasted), "--tls-key", 1024).unwrap_err();
            assert!(
                err.contains("cannot read --tls-key (value not shown"),
                "{err}"
            );
            assert!(!err.contains(secret), "{err}");
        }
        // A mistyped absolute path is still named.
        let err = read_regular_file(Path::new("/no/such.pem"), "--tls-key", 1024).unwrap_err();
        assert!(err.contains("'/no/such.pem'"), "{err}");
    }
}
