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

//! The user-level credentials file, `$XDG_CONFIG_HOME/jj-server/credentials.toml`: the only
//! place that binds a credential source to a server origin.
//!
//! # Invariants
//! The path comes from the user's environment only (`XDG_CONFIG_HOME`, else
//! `$HOME/.config`), never from a repository. On Unix the parent directory is opened once and
//! the file is opened relative to that descriptor without following a symlink; both must be
//! owned by the effective user or root and not be group- or world-writable, checked with
//! `fstat` on the opened descriptors. Only that directory is checked, not its ancestors;
//! the directory itself may be reached through a symlink. Parsing is strict: unknown keys, unknown sources, keys
//! that do not belong to the entry's source, duplicate origins, relative paths and a
//! meaningless `allow_plaintext` are errors. Sources are a fixed set. `gcloud_path` may name
//! any absolute program, always run with the fixed gcloud argv; the ownership and mode
//! checks are what make that acceptable, since only the user or root can write the file.

use std::collections::HashMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::error::{AuthError, LocalFailure};
use crate::origin::Origin;

const MAX_CREDENTIALS_FILE_BYTES: u64 = 1024 * 1024;

/// Where a credential for one origin comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SourceSpec {
    /// `gcloud auth print-identity-token --account <account>`.
    Gcloud {
        account: String,
        /// An absolute path to gcloud; `None` resolves `gcloud` from `PATH` once.
        gcloud_path: Option<PathBuf>,
    },
    /// A service-account ID token for `audience` from the GCE metadata server.
    GceMetadata { audience: String },
    /// A file holding a bearer token, re-read at most every 5 s.
    TokenFile { path: PathBuf },
    /// No credential: a server without authentication, named so that requests to it are sent.
    None,
}

impl SourceSpec {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Gcloud { .. } => "gcloud",
            Self::GceMetadata { .. } => "gce_metadata",
            Self::TokenFile { .. } => "token_file",
            Self::None => "none",
        }
    }
}

/// One `[[origin]]` entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CredentialEntry {
    pub origin: Origin,
    pub source: SourceSpec,
    /// Lets a credential cross the network in clear to this non-loopback `http://` origin.
    pub allow_plaintext: bool,
}

/// A loaded, validated credentials file.
#[derive(Debug, Clone, Default)]
pub struct CredentialsFile {
    path: PathBuf,
    entries: HashMap<Origin, CredentialEntry>,
}

impl CredentialsFile {
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn get(&self, origin: &Origin) -> Option<&CredentialEntry> {
        self.entries.get(origin)
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Parses file content; `path` is used in error messages only.
    pub fn parse(path: &Path, content: &str) -> Result<Self, AuthError> {
        let err = |msg: String| {
            AuthError::new(
                LocalFailure::CredentialsFile,
                format!("credentials file {}: {msg}", path.display()),
            )
        };
        let raw: RawFile = toml::from_str(content).map_err(|e| err(e.message().to_string()))?;
        let mut entries = HashMap::new();
        for (index, entry) in raw.origin.into_iter().enumerate() {
            let n = index + 1;
            let origin = Origin::parse(&entry.url).map_err(|e| err(format!("entry {n}: {e}")))?;
            let at = |msg: String| err(format!("entry for {origin}: {msg}"));
            let allowed: &[&str] = match entry.source.as_str() {
                "gcloud" => &["account", "gcloud_path"],
                "gce_metadata" => &["audience"],
                "token_file" => &["token_file"],
                "none" => &[],
                _ => {
                    return Err(at(
                        "unknown source; the sources are \"gcloud\", \"gce_metadata\", \"token_file\" and \"none\""
                            .into(),
                    ));
                }
            };
            for (present, key) in [
                (entry.account.is_some(), "account"),
                (entry.gcloud_path.is_some(), "gcloud_path"),
                (entry.audience.is_some(), "audience"),
                (entry.token_file.is_some(), "token_file"),
            ] {
                if present && !allowed.contains(&key) {
                    return Err(at(format!(
                        "`{key}` does not apply to source \"{}\"",
                        entry.source
                    )));
                }
            }
            let needs = |key: &str| at(format!("source \"{}\" needs `{key}`", entry.source));
            let absolute = |path: PathBuf, key: &str| {
                if path.is_absolute() {
                    Ok(path)
                } else {
                    Err(at(format!("`{key}` must be an absolute path")))
                }
            };
            let source = match entry.source.as_str() {
                "gcloud" => {
                    let account = entry.account.ok_or_else(|| needs("account"))?;
                    crate::source::gcloud::validate_account(&account).map_err(at)?;
                    let gcloud_path = entry
                        .gcloud_path
                        .map(|p| absolute(p, "gcloud_path"))
                        .transpose()?;
                    SourceSpec::Gcloud {
                        account,
                        gcloud_path,
                    }
                }
                "gce_metadata" => {
                    let audience = entry.audience.ok_or_else(|| needs("audience"))?;
                    crate::source::gce_metadata::validate_audience(&audience).map_err(at)?;
                    SourceSpec::GceMetadata { audience }
                }
                "none" => SourceSpec::None,
                _ => SourceSpec::TokenFile {
                    path: absolute(
                        entry.token_file.ok_or_else(|| needs("token_file"))?,
                        "token_file",
                    )?,
                },
            };
            let allow_plaintext = entry.allow_plaintext.unwrap_or(false);
            if allow_plaintext && source == SourceSpec::None {
                return Err(at(
                    "`allow_plaintext` does not apply to source \"none\", which sends no credential"
                        .into(),
                ));
            }
            if allow_plaintext && !origin.is_plaintext_non_loopback() {
                return Err(at(
                    "`allow_plaintext` applies only to http:// origins that are not loopback"
                        .into(),
                ));
            }
            if entries.contains_key(&origin) {
                return Err(err(format!("{origin} appears more than once")));
            }
            entries.insert(
                origin.clone(),
                CredentialEntry {
                    origin,
                    source,
                    allow_plaintext,
                },
            );
        }
        Ok(Self {
            path: path.to_path_buf(),
            entries,
        })
    }

    /// Loads `path` after the trust checks. A missing file or directory is `Ok(None)`.
    pub fn load(path: &Path) -> Result<Option<Self>, AuthError> {
        let Some(bytes) = read_trusted(path)? else {
            return Ok(None);
        };
        let content = String::from_utf8(bytes).map_err(|_| {
            AuthError::new(
                LocalFailure::CredentialsFile,
                format!("credentials file {} is not valid UTF-8", path.display()),
            )
        })?;
        Self::parse(path, &content).map(Some)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawFile {
    #[serde(default)]
    origin: Vec<RawEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawEntry {
    url: String,
    source: String,
    account: Option<String>,
    gcloud_path: Option<PathBuf>,
    audience: Option<String>,
    token_file: Option<PathBuf>,
    allow_plaintext: Option<bool>,
}

/// The default credentials file path, from the user's environment.
pub fn default_credentials_path() -> Option<PathBuf> {
    default_credentials_path_from(std::env::var_os("XDG_CONFIG_HOME"), std::env::home_dir())
}

pub(crate) fn default_credentials_path_from(
    xdg_config: Option<OsString>,
    home: Option<PathBuf>,
) -> Option<PathBuf> {
    // The XDG base-directory specification says relative values are ignored.
    let base = xdg_config
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .or_else(|| home.filter(|h| h.is_absolute()).map(|h| h.join(".config")))?;
    Some(base.join("jj-server").join("credentials.toml"))
}

fn file_error(path: &Path, msg: impl std::fmt::Display) -> AuthError {
    AuthError::new(
        LocalFailure::CredentialsFile,
        format!("credentials file {}: {msg}", path.display()),
    )
}

/// Whether a file owned by `owner` can only be written by the user `euid` or root, as far as its
/// owner goes.
#[cfg(unix)]
fn owner_is_trusted(owner: u32, euid: u32) -> bool {
    owner == euid || owner == 0
}

#[cfg(unix)]
fn read_trusted(path: &Path) -> Result<Option<Vec<u8>>, AuthError> {
    use std::io::Read as _;
    use std::os::unix::fs::MetadataExt as _;

    use rustix::fs::{Mode, OFlags};
    use rustix::io::Errno;

    let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
        return Err(file_error(path, "the path has no parent directory"));
    };
    let parent = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    let euid = rustix::process::geteuid().as_raw();
    let trusted = |meta: &std::fs::Metadata, what: &str| -> Result<(), AuthError> {
        if !owner_is_trusted(meta.uid(), euid) {
            return Err(file_error(
                path,
                format!(
                    "{what} is owned by uid {}, not by uid {euid} or root",
                    meta.uid()
                ),
            ));
        }
        if meta.mode() & 0o022 != 0 {
            return Err(file_error(
                path,
                format!(
                    "{what} is group- or world-writable (mode {:o})",
                    meta.mode() & 0o7777
                ),
            ));
        }
        Ok(())
    };
    let dir = match rustix::fs::open(
        parent,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    ) {
        Ok(dir) => std::fs::File::from(dir),
        Err(Errno::NOENT) => return Ok(None),
        Err(e) => {
            let e = std::io::Error::from(e);
            return Err(file_error(path, format!("cannot open its directory: {e}")));
        }
    };
    let dir_meta = dir
        .metadata()
        .map_err(|e| file_error(path, format!("cannot inspect its directory: {e}")))?;
    trusted(&dir_meta, "its directory")?;
    // Opened relative to the checked directory, without following a symbolic link, so the
    // file read is the one in the directory whose owner and mode were checked.
    let file = match rustix::fs::openat(
        &dir,
        name,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOCTTY,
        Mode::empty(),
    ) {
        Ok(fd) => std::fs::File::from(fd),
        Err(Errno::NOENT) => return Ok(None),
        Err(Errno::LOOP) => return Err(file_error(path, "must not be a symbolic link")),
        Err(e) => {
            let e = std::io::Error::from(e);
            return Err(file_error(path, format!("cannot open: {e}")));
        }
    };
    let meta = file
        .metadata()
        .map_err(|e| file_error(path, format!("cannot inspect: {e}")))?;
    if !meta.is_file() {
        return Err(file_error(path, "is not a regular file"));
    }
    trusted(&meta, "the file")?;
    if meta.len() > MAX_CREDENTIALS_FILE_BYTES {
        return Err(file_error(path, "is larger than 1 MiB"));
    }
    let mut bytes = Vec::new();
    file.take(MAX_CREDENTIALS_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| file_error(path, format!("cannot read: {e}")))?;
    if bytes.len() as u64 > MAX_CREDENTIALS_FILE_BYTES {
        return Err(file_error(path, "is larger than 1 MiB"));
    }
    Ok(Some(bytes))
}

/// Without the Unix ownership and mode checks, nothing shows that only the user can write the
/// file, and its entries choose where tokens go and which program runs as `gcloud`. So an
/// existing file is refused, which fails every credentialed connection closed; a missing file
/// means no credentials, as on Unix.
#[cfg(not(unix))]
fn read_trusted(path: &Path) -> Result<Option<Vec<u8>>, AuthError> {
    match std::fs::symlink_metadata(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        _ => Err(file_error(
            path,
            "cannot be checked for ownership on this platform; credentials files are supported \
             on Unix only",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(content: &str) -> Result<CredentialsFile, AuthError> {
        CredentialsFile::parse(
            Path::new("/home/u/.config/jj-server/credentials.toml"),
            content,
        )
    }

    #[test]
    fn parses_token_file_entries_by_canonical_origin() {
        let file = parse(
            r#"
            [[origin]]
            url = "HTTPS://Jj.Example:443/"
            source = "token_file"
            token_file = "/run/user/1000/jj/token"

            [[origin]]
            url = "http://10.0.0.5:8080"
            source = "token_file"
            token_file = "/run/token"
            allow_plaintext = true
            "#,
        )
        .unwrap();
        let entry = file
            .get(&Origin::parse("https://jj.example").unwrap())
            .unwrap();
        assert_eq!(
            entry.source,
            SourceSpec::TokenFile {
                path: "/run/user/1000/jj/token".into()
            }
        );
        assert!(!entry.allow_plaintext);
        assert!(
            file.get(&Origin::parse("http://10.0.0.5:8080").unwrap())
                .unwrap()
                .allow_plaintext
        );
        assert!(parse("").unwrap().is_empty());
        let file = parse(
            r#"
            [[origin]]
            url = "https://g.example"
            source = "gcloud"
            account = "alice@example.com"
            gcloud_path = "/usr/bin/gcloud"

            [[origin]]
            url = "https://m.example"
            source = "gce_metadata"
            audience = "https://jj.example.internal"
            "#,
        )
        .unwrap();
        assert_eq!(
            file.get(&Origin::parse("https://g.example").unwrap())
                .unwrap()
                .source,
            SourceSpec::Gcloud {
                account: "alice@example.com".into(),
                gcloud_path: Some("/usr/bin/gcloud".into()),
            }
        );
        assert_eq!(
            file.get(&Origin::parse("https://m.example").unwrap())
                .unwrap()
                .source,
            SourceSpec::GceMetadata {
                audience: "https://jj.example.internal".into()
            }
        );
    }

    #[test]
    fn strict_parsing_refuses_everything_unexpected() {
        let cases = [
            (
                "[[origin]]\nurl = \"https://a.example\"\nsource = \"token_file\"\n",
                "needs",
            ),
            (
                "[[origin]]\nurl = \"https://a.example\"\nsource = \"token_file\"\ntoken_file = \"rel/tok\"\n",
                "absolute",
            ),
            (
                "[[origin]]\nurl = \"https://a.example\"\nsource = \"command\"\ntoken_file = \"/t\"\n",
                "unknown source",
            ),
            (
                "[[origin]]\nurl = \"https://a.example\"\nsource = \"gcloud\"\n",
                "needs `account`",
            ),
            (
                "[[origin]]\nurl = \"https://a.example\"\nsource = \"gcloud\"\naccount = \"-x@b.example\"\n",
                "email",
            ),
            (
                "[[origin]]\nurl = \"https://a.example\"\nsource = \"gcloud\"\naccount = \"a@b.example\"\ngcloud_path = \"bin/gcloud\"\n",
                "absolute",
            ),
            (
                "[[origin]]\nurl = \"https://a.example\"\nsource = \"gcloud\"\naccount = \"a@b.example\"\naudience = \"x\"\n",
                "does not apply",
            ),
            (
                "[[origin]]\nurl = \"https://a.example\"\nsource = \"gce_metadata\"\n",
                "needs `audience`",
            ),
            (
                "[[origin]]\nurl = \"https://a.example\"\nsource = \"gce_metadata\"\naudience = \"a b\"\n",
                "audience",
            ),
            (
                "[[origin]]\nurl = \"https://a.example\"\nsource = \"gce_metadata\"\naudience = \"x\"\naccount = \"a@b.example\"\n",
                "does not apply",
            ),
            (
                "[[origin]]\nurl = \"https://a.example\"\nsource = \"token_file\"\ntoken_file = \"/t\"\naccount = \"a@b.example\"\n",
                "does not apply",
            ),
            (
                "[[origin]]\nurl = \"https://a.example\"\nsource = \"token_file\"\ntoken_file = \"/t\"\ncommand = \"sh\"\n",
                "unknown field",
            ),
            (
                "[[origin]]\nurl = \"https://a.example\"\nsource = \"token_file\"\ntoken_file = \"/t\"\naccount = \"x@y.example\"\n",
                "does not apply",
            ),
            (
                "[[origin]]\nurl = \"https://a.example\"\nsource = \"token_file\"\ntoken_file = \"/t\"\nallow_plaintext = true\n",
                "allow_plaintext",
            ),
            (
                "[[origin]]\nurl = \"http://127.0.0.1:1\"\nsource = \"token_file\"\ntoken_file = \"/t\"\nallow_plaintext = true\n",
                "allow_plaintext",
            ),
            (
                "[[origin]]\nurl = \"https://u:p@a.example\"\nsource = \"token_file\"\ntoken_file = \"/t\"\n",
                "entry 1",
            ),
            (
                "[[origin]]\nurl = \"https://a.example\"\nsource = \"token_file\"\ntoken_file = \"/t\"\n[[origin]]\nurl = \"https://A.example:443/\"\nsource = \"token_file\"\ntoken_file = \"/u\"\n",
                "more than once",
            ),
            (
                "[[origins]]\nurl = \"https://a.example\"\n",
                "unknown field",
            ),
        ];
        for (content, needle) in cases {
            let err = parse(content).expect_err(content);
            assert_eq!(err.kind(), LocalFailure::CredentialsFile);
            assert!(err.message().contains(needle), "{content}: {err}");
            assert!(!err.message().contains(":p@"), "{err}");
        }
    }

    #[test]
    fn default_path_follows_xdg_and_ignores_relative_values() {
        assert_eq!(
            default_credentials_path_from(Some("/x".into()), Some("/home/u".into())),
            Some(PathBuf::from("/x/jj-server/credentials.toml"))
        );
        assert_eq!(
            default_credentials_path_from(Some("rel".into()), Some("/home/u".into())),
            Some(PathBuf::from("/home/u/.config/jj-server/credentials.toml"))
        );
        assert_eq!(
            default_credentials_path_from(None, Some("rel".into())),
            None
        );
        assert_eq!(default_credentials_path_from(None, None), None);
    }

    #[cfg(unix)]
    mod trust {
        use std::os::unix::fs::PermissionsExt as _;

        use super::*;

        const VALID: &str = "[[origin]]\nurl = \"https://a.example\"\nsource = \"token_file\"\ntoken_file = \"/t\"\n";

        fn setup() -> (tempfile::TempDir, PathBuf) {
            let root = tempfile::tempdir().unwrap();
            let dir = root.path().join("jj-server");
            std::fs::create_dir(&dir).unwrap();
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
            let file = dir.join("credentials.toml");
            std::fs::write(&file, VALID).unwrap();
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
            (root, file)
        }

        #[test]
        fn loads_a_private_file_and_treats_missing_as_none() {
            let (root, file) = setup();
            assert!(!CredentialsFile::load(&file).unwrap().unwrap().is_empty());
            assert!(
                CredentialsFile::load(&root.path().join("nope/credentials.toml"))
                    .unwrap()
                    .is_none()
            );
            std::fs::remove_file(&file).unwrap();
            assert!(CredentialsFile::load(&file).unwrap().is_none());
        }

        #[test]
        fn refuses_group_or_world_writable_file_or_directory() {
            for mode in [0o620, 0o602, 0o666] {
                let (_root, file) = setup();
                std::fs::set_permissions(&file, std::fs::Permissions::from_mode(mode)).unwrap();
                let err = CredentialsFile::load(&file).unwrap_err();
                assert!(err.message().contains("writable"), "{mode:o}: {err}");
            }
            for mode in [0o770, 0o707, 0o777] {
                let (_root, file) = setup();
                let dir = file.parent().unwrap();
                std::fs::set_permissions(dir, std::fs::Permissions::from_mode(mode)).unwrap();
                let err = CredentialsFile::load(&file).unwrap_err();
                assert!(
                    err.message().contains("directory is group"),
                    "{mode:o}: {err}"
                );
            }
        }

        #[test]
        fn refuses_a_symlinked_file_and_a_non_regular_file() {
            let (_root, file) = setup();
            let real = file.with_file_name("real.toml");
            std::fs::rename(&file, &real).unwrap();
            std::os::unix::fs::symlink(&real, &file).unwrap();
            let err = CredentialsFile::load(&file).unwrap_err();
            assert!(err.message().contains("symbolic link"), "{err}");

            let (_root, file) = setup();
            std::fs::remove_file(&file).unwrap();
            std::fs::create_dir(&file).unwrap();
            let err = CredentialsFile::load(&file).unwrap_err();
            assert!(err.message().contains("regular file"), "{err}");
        }

        /// Opening a FIFO without `O_NONBLOCK` waits for a writer, which would hang every
        /// command. On its own thread, so that a hang fails the test instead of stopping it.
        #[test]
        fn a_fifo_is_refused_without_waiting_for_a_writer() {
            let (_root, file) = setup();
            std::fs::remove_file(&file).unwrap();
            let status = std::process::Command::new("mkfifo")
                .args(["-m", "600"])
                .arg(&file)
                .status()
                .expect("run mkfifo");
            assert!(status.success(), "mkfifo failed");
            let (tx, rx) = std::sync::mpsc::channel();
            std::thread::spawn(move || tx.send(CredentialsFile::load(&file)));
            let err = rx
                .recv_timeout(std::time::Duration::from_secs(10))
                .expect("loading the file waits for a writer")
                .unwrap_err();
            assert!(err.message().contains("regular file"), "{err}");
        }

        #[test]
        fn only_the_user_and_root_are_trusted_owners() {
            for (owner, euid, trusted) in [
                (1000, 1000, true),
                (0, 1000, true),
                (0, 0, true),
                (1001, 1000, false),
                (1000, 0, false),
            ] {
                assert_eq!(owner_is_trusted(owner, euid), trusted, "{owner} {euid}");
            }
        }
    }

    /// Without ownership checks, an existing credentials file is refused rather than trusted,
    /// and a missing one still means no credentials.
    #[cfg(not(unix))]
    #[test]
    fn refuses_an_existing_file_where_ownership_cannot_be_checked() {
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("credentials.toml");
        assert!(CredentialsFile::load(&file).unwrap().is_none());
        std::fs::write(
            &file,
            "[[origin]]\nurl = \"https://a.example\"\nsource = \"token_file\"\ntoken_file = \"C:\\\\t\"\n",
        )
        .unwrap();
        let err = CredentialsFile::load(&file).unwrap_err();
        assert_eq!(err.kind(), LocalFailure::CredentialsFile);
        assert!(err.message().contains("Unix only"), "{err}");
    }
}
