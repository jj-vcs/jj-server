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

use jjserver_proto::commit_store::backend::{
    self, tree_value, Commit, Signature, Timestamp, TreeEntry, TreeValue,
};
use jjserver_proto::commit_store::op_store::{Operation, RefTarget, View};
use sha1::Sha1;
use sha2::{Digest as _, Sha256};

use crate::error_util::{StoreError, StoreResult};
use crate::traits::{ObjectStore, ProjectFormat};

pub const COMMIT_ID_SHA1_LEN: usize = 20;
pub const COMMIT_ID_SHA256_LEN: usize = 32;
pub const CHANGE_ID_LENGTH: usize = 16;
pub const OPERATION_ID_LENGTH: usize = 16;
pub const VIEW_ID_LENGTH: usize = 16;

pub const ROOT_CHANGE_ID_BYTES: [u8; CHANGE_ID_LENGTH] = [0u8; CHANGE_ID_LENGTH];
pub const ROOT_OPERATION_ID_BYTES: [u8; OPERATION_ID_LENGTH] = [0u8; OPERATION_ID_LENGTH];
pub const ROOT_VIEW_ID_BYTES: [u8; VIEW_ID_LENGTH] = [0u8; VIEW_ID_LENGTH];

pub const EMPTY_TREE_SHA1_HEX: &str = "4b825dc642cb6eb9a060e54bf8d69288fbee4904";
pub const EMPTY_TREE_SHA1_BYTES: [u8; 20] = [
    0x4b, 0x82, 0x5d, 0xc6, 0x42, 0xcb, 0x6e, 0xb9, 0xa0, 0x60, 0xe5, 0x4b, 0xf8, 0xd6, 0x92, 0x88,
    0xfb, 0xee, 0x49, 0x04,
];
pub const EMPTY_TREE_SHA256_HEX: &str =
    "6ef19b41225c5369f1c104d45d8d85efa9b057b53b14b4b9b939dd74decc5321";

pub const EMPTY_STRING_PLACEHOLDER: &str = "JJ_EMPTY_STRING";

pub fn root_commit_id_bytes(format: ProjectFormat) -> Vec<u8> {
    vec![0u8; format.id_len()]
}

pub fn empty_tree_id_bytes(format: ProjectFormat) -> Vec<u8> {
    match format {
        ProjectFormat::Sha1 => EMPTY_TREE_SHA1_BYTES.to_vec(),
        ProjectFormat::Sha256 => hex::decode(EMPTY_TREE_SHA256_HEX).expect("valid sha256 hex"),
    }
}

pub fn is_root_commit_id(id: &[u8]) -> bool {
    !id.is_empty() && id.iter().all(|&b| b == 0)
}

pub fn is_empty_tree_id(id: &[u8], format: ProjectFormat) -> bool {
    id == empty_tree_id_bytes(format).as_slice()
}

/// Computes `first 8 bytes of sha256(repo_id) || repo_id` per Section 3.3.
pub fn compute_repo_key(repo_id: &str) -> Vec<u8> {
    let digest = Sha256::digest(repo_id.as_bytes());
    let mut out = Vec::with_capacity(8 + repo_id.len());
    out.extend_from_slice(&digest[..8]);
    out.extend_from_slice(repo_id.as_bytes());
    out
}

/// Computes `first 8 bytes of sha256(workspace_id) || workspace_id` per Section 3.3.
pub fn compute_wc_key(workspace_id: &str) -> Vec<u8> {
    let digest = Sha256::digest(workspace_id.as_bytes());
    let mut out = Vec::with_capacity(8 + workspace_id.len());
    out.extend_from_slice(&digest[..8]);
    out.extend_from_slice(workspace_id.as_bytes());
    out
}

/// Computes the raw content SHA-256 digest used by `cc_objects.sha256` and bazel-build CAS.
pub fn compute_content_sha256(content: &[u8]) -> [u8; 32] {
    let digest = Sha256::digest(content);
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

/// Encodes raw change ID bytes into Jujutsu's canonical `z`-`k` reverse-hex representation.
pub fn encode_change_id_reverse_hex(id: &[u8]) -> String {
    let mut out = String::with_capacity(id.len() * 2);
    for &b in id {
        out.push((b'z' - (b >> 4)) as char);
        out.push((b'z' - (b & 0x0f)) as char);
    }
    out
}

/// Decodes a Jujutsu `z`-`k` reverse-hex change ID into raw bytes.
pub fn decode_change_id_reverse_hex(s: &str) -> StoreResult<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return Err(StoreError::InvalidArgument(format!(
            "odd-length reverse-hex change-id {s:?}"
        )));
    }
    let decode_nibble = |c: u8| -> StoreResult<u8> {
        if !(b'k'..=b'z').contains(&c) {
            return Err(StoreError::InvalidArgument(format!(
                "invalid reverse-hex char {:?} in {s:?}",
                c as char
            )));
        }
        Ok(b'z' - c)
    };
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for chunk in bytes.as_chunks::<2>().0 {
        let hi = decode_nibble(chunk[0])?;
        let lo = decode_nibble(chunk[1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

pub fn git_hash_object(format: ProjectFormat, kind: &str, body: &[u8]) -> Vec<u8> {
    let header = format!("{kind} {}\0", body.len());
    match format {
        ProjectFormat::Sha1 => {
            let mut hasher = Sha1::new();
            hasher.update(header.as_bytes());
            hasher.update(body);
            hasher.finalize().to_vec()
        }
        ProjectFormat::Sha256 => {
            let mut hasher = Sha256::new();
            hasher.update(header.as_bytes());
            hasher.update(body);
            hasher.finalize().to_vec()
        }
    }
}

pub fn compute_git_blob_hash_with_format(format: ProjectFormat, content: &[u8]) -> Vec<u8> {
    if format == ProjectFormat::Sha1 {
        if let Ok(oid) =
            gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, content)
        {
            return oid.as_bytes().to_vec();
        }
    }
    git_hash_object(format, "blob", content)
}

pub fn compute_git_blob_hash(content: &[u8]) -> Vec<u8> {
    compute_git_blob_hash_with_format(ProjectFormat::Sha1, content)
}

pub fn compute_git_symlink_hash(format: ProjectFormat, target: &str) -> Vec<u8> {
    compute_git_blob_hash_with_format(format, target.as_bytes())
}

fn is_dir_entry(entry: &TreeEntry) -> bool {
    matches!(
        entry.value.as_ref().and_then(|v| v.value.as_ref()),
        Some(tree_value::Value::TreeId(_))
    )
}

/// Compares two tree entries using Git's exact `base_name_compare` rule
/// (directories compare as if their name had a trailing `/`).
pub fn compare_git_tree_entries(a: &TreeEntry, b: &TreeEntry) -> std::cmp::Ordering {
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

/// Serializes `entries` into canonical Git tree body bytes and computes its Git tree hash.
pub fn serialize_and_hash_git_tree(
    format: ProjectFormat,
    entries: &[TreeEntry],
) -> StoreResult<(Vec<u8>, Vec<u8>)> {
    let mut sorted = entries.to_vec();
    sorted.sort_by(compare_git_tree_entries);

    let expected_oid_len = format.id_len();
    let mut body = Vec::new();
    for entry in &sorted {
        if entry.name.is_empty() || entry.name.contains('/') || entry.name.contains('\0') {
            return Err(StoreError::InvalidArgument(format!(
                "invalid tree entry name {:?}",
                entry.name
            )));
        }
        let val = entry
            .value
            .as_ref()
            .and_then(|v| v.value.as_ref())
            .ok_or_else(|| {
                StoreError::InvalidArgument(format!("missing TreeValue for {:?}", entry.name))
            })?;
        let (mode_str, oid_bytes): (&str, &[u8]) = match val {
            tree_value::Value::File(f) => {
                let mode = if f.executable { "100755" } else { "100644" };
                (mode, &f.id)
            }
            tree_value::Value::SymlinkId(id) => ("120000", id),
            tree_value::Value::TreeId(id) => ("40000", id),
            tree_value::Value::ConflictId(_) => {
                return Err(StoreError::InvalidArgument(
                    "Git-compatible trees cannot contain raw ConflictId entries; use Merge<TreeId> on Commit".to_string(),
                ));
            }
        };
        if oid_bytes.len() != expected_oid_len {
            return Err(StoreError::InvalidArgument(format!(
                "entry {:?} oid length {} does not match format {:?} ({})",
                entry.name,
                oid_bytes.len(),
                format,
                expected_oid_len
            )));
        }
        body.extend_from_slice(mode_str.as_bytes());
        body.push(b' ');
        body.extend_from_slice(entry.name.as_bytes());
        body.push(0);
        body.extend_from_slice(oid_bytes);
    }

    let hash = git_hash_object(format, "tree", &body);
    Ok((body, hash))
}

/// Git tree entry file mode kind parsed from raw binary Git tree bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GitTreeEntryMode {
    File,
    Executable,
    Symlink,
    Tree,
    Gitlink,
}

impl GitTreeEntryMode {
    pub fn as_graph_kind(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Executable => "executable",
            Self::Symlink => "symlink",
            Self::Tree => "tree",
            Self::Gitlink => "gitlink",
        }
    }

    pub fn is_executable(self) -> bool {
        matches!(self, Self::Executable)
    }
}

/// Single entry decoded from a raw binary Git tree object (`<mode> <name>\0<oid>`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawGitTreeEntry {
    pub name: String,
    pub oid: Vec<u8>,
    pub mode: GitTreeEntryMode,
}

/// Parses raw binary Git tree body bytes into typed entries supporting all valid Git modes:
/// `100644`, `100755`, historical early-Git `100xxx` regular file modes (e.g. `100664`),
/// `120000` symlinks, `40000`/`040000` subtrees, and `160000` gitlink submodules.
pub fn parse_raw_git_tree_entries(
    format: ProjectFormat,
    body: &[u8],
) -> StoreResult<Vec<RawGitTreeEntry>> {
    let oid_len = format.id_len();
    let mut entries = Vec::new();
    let mut pos = 0;
    while pos < body.len() {
        let space_rel = body[pos..].iter().position(|&b| b == b' ').ok_or_else(|| {
            StoreError::InvalidArgument("corrupt git tree: missing mode space".into())
        })?;
        let mode_str = std::str::from_utf8(&body[pos..pos + space_rel]).map_err(|_| {
            StoreError::InvalidArgument("corrupt git tree: invalid utf8 mode".into())
        })?;
        if mode_str.is_empty() {
            return Err(StoreError::InvalidArgument(
                "corrupt git tree: empty mode".into(),
            ));
        }
        let mode_oct = u32::from_str_radix(mode_str, 8).map_err(|_| {
            StoreError::InvalidArgument(format!("corrupt git tree: non-octal mode {mode_str:?}"))
        })?;
        let mode = match mode_oct {
            0o040000 => GitTreeEntryMode::Tree,
            0o120000 => GitTreeEntryMode::Symlink,
            0o160000 => GitTreeEntryMode::Gitlink,
            m if (m & 0o170000) == 0o100000 => {
                if (m & 0o111) != 0 {
                    GitTreeEntryMode::Executable
                } else {
                    GitTreeEntryMode::File
                }
            }
            _ => {
                return Err(StoreError::InvalidArgument(format!(
                    "unsupported git tree entry mode {mode_str:?}"
                )));
            }
        };
        pos += space_rel + 1;

        let nul_rel = body[pos..].iter().position(|&b| b == 0).ok_or_else(|| {
            StoreError::InvalidArgument("corrupt git tree: missing filename nul".into())
        })?;
        let name_bytes = &body[pos..pos + nul_rel];
        if name_bytes.is_empty() || name_bytes.contains(&b'/') {
            return Err(StoreError::InvalidArgument(format!(
                "corrupt git tree: invalid entry name {:?}",
                String::from_utf8_lossy(name_bytes)
            )));
        }
        let name = match std::str::from_utf8(name_bytes) {
            Ok(s) => s.to_string(),
            Err(_) => String::from_utf8_lossy(name_bytes).into_owned(),
        };
        pos += nul_rel + 1;

        if pos + oid_len > body.len() {
            return Err(StoreError::InvalidArgument(
                "corrupt git tree: truncated oid bytes".into(),
            ));
        }
        let oid = body[pos..pos + oid_len].to_vec();
        pos += oid_len;

        entries.push(RawGitTreeEntry { name, oid, mode });
    }
    Ok(entries)
}

/// Converts parsed raw Git tree entries into proto `TreeEntry` items sorted in UTF-8 name order
/// (matching `jj_lib::backend::Tree::from_sorted_entries`). `160000` gitlink entries are omitted
/// from `commit_store.backend.TreeValue` (which has no submodule variant) while remaining intact
/// in verbatim `git_bytes` and Spanner `CcTreeEntries` graph edges.
pub fn raw_entries_to_proto_tree_entries(raw: Vec<RawGitTreeEntry>) -> Vec<TreeEntry> {
    let mut entries = Vec::with_capacity(raw.len());
    for entry in raw {
        let value = match entry.mode {
            GitTreeEntryMode::File => tree_value::Value::File(backend::File {
                id: entry.oid,
                executable: false,
                copy_id: Vec::new(),
            }),
            GitTreeEntryMode::Executable => tree_value::Value::File(backend::File {
                id: entry.oid,
                executable: true,
                copy_id: Vec::new(),
            }),
            GitTreeEntryMode::Symlink => tree_value::Value::SymlinkId(entry.oid),
            GitTreeEntryMode::Tree => tree_value::Value::TreeId(entry.oid),
            GitTreeEntryMode::Gitlink => continue,
        };
        entries.push(TreeEntry {
            name: entry.name,
            value: Some(TreeValue { value: Some(value) }),
        });
    }
    entries.sort_by(|a, b| a.name.as_bytes().cmp(b.name.as_bytes()));
    entries
}

/// Parses canonical Git tree body bytes back into `TreeEntry` items sorted in UTF-8 name order
/// (matching `jj_lib::backend::Tree::from_sorted_entries` requirements).
pub fn parse_git_tree_bytes(format: ProjectFormat, body: &[u8]) -> StoreResult<Vec<TreeEntry>> {
    let raw = parse_raw_git_tree_entries(format, body)?;
    Ok(raw_entries_to_proto_tree_entries(raw))
}

/// Derives a deterministic 16-byte Jujutsu `change_id` from SHA-256 of `commit_oid`.
pub fn derive_deterministic_change_id(commit_oid: &[u8]) -> Vec<u8> {
    let digest = Sha256::digest(commit_oid);
    digest[..CHANGE_ID_LENGTH].to_vec()
}

const ISO_8859_2_HIGH: [char; 96] = [
    '\u{00a0}', '\u{0104}', '\u{02d8}', '\u{0141}', '\u{00a4}', '\u{013d}', '\u{015a}', '\u{00a7}',
    '\u{00a8}', '\u{0160}', '\u{015e}', '\u{0164}', '\u{0179}', '\u{00ad}', '\u{017d}', '\u{017b}',
    '\u{00b0}', '\u{0105}', '\u{02db}', '\u{0142}', '\u{00b4}', '\u{013e}', '\u{015b}', '\u{02c7}',
    '\u{00b8}', '\u{0161}', '\u{015f}', '\u{0165}', '\u{017a}', '\u{02dd}', '\u{017e}', '\u{017c}',
    '\u{0154}', '\u{00c1}', '\u{00c2}', '\u{0102}', '\u{00c4}', '\u{0139}', '\u{0106}', '\u{00c7}',
    '\u{010c}', '\u{00c9}', '\u{0118}', '\u{00cb}', '\u{011a}', '\u{00cd}', '\u{00ce}', '\u{010e}',
    '\u{0110}', '\u{0143}', '\u{0147}', '\u{00d3}', '\u{00d4}', '\u{0150}', '\u{00d6}', '\u{00d7}',
    '\u{0158}', '\u{016e}', '\u{00da}', '\u{0170}', '\u{00dc}', '\u{00dd}', '\u{0162}', '\u{00df}',
    '\u{0155}', '\u{00e1}', '\u{00e2}', '\u{0103}', '\u{00e4}', '\u{013a}', '\u{0107}', '\u{00e7}',
    '\u{010d}', '\u{00e9}', '\u{0119}', '\u{00eb}', '\u{011b}', '\u{00ed}', '\u{00ee}', '\u{010f}',
    '\u{0111}', '\u{0144}', '\u{0148}', '\u{00f3}', '\u{00f4}', '\u{0151}', '\u{00f6}', '\u{00f7}',
    '\u{0159}', '\u{016f}', '\u{00fa}', '\u{0171}', '\u{00fc}', '\u{00fd}', '\u{0163}', '\u{02d9}',
];

/// Decodes raw Git commit header or message bytes into UTF-8 using the commit's optional
/// `encoding` header (supporting `ISO-8859-1` / `latin1`, `ISO-8859-2` / `latin2`,
/// `ISO-8859-15` / `latin9`, and UTF-8 with lossy fallback for unlabeled historical non-UTF-8
/// commits).
pub fn decode_git_bytes_with_encoding(bytes: &[u8], encoding: Option<&str>) -> String {
    if let Some(enc) = encoding {
        let norm = enc.trim().to_ascii_lowercase();
        if matches!(
            norm.as_str(),
            "iso-8859-1" | "iso8859-1" | "iso88591" | "iso_8859-1" | "latin1" | "latin-1" | "l1"
        ) {
            return bytes.iter().map(|&b| char::from(b)).collect();
        }
        if matches!(
            norm.as_str(),
            "iso-8859-2" | "iso8859-2" | "iso88592" | "iso_8859-2" | "latin2" | "latin-2" | "l2"
        ) {
            return bytes
                .iter()
                .map(|&b| {
                    if b < 0xa0 {
                        char::from(b)
                    } else {
                        ISO_8859_2_HIGH[(b - 0xa0) as usize]
                    }
                })
                .collect();
        }
        if matches!(
            norm.as_str(),
            "iso-8859-15" | "iso8859-15" | "iso_8859-15" | "latin9" | "latin-9"
        ) {
            return bytes
                .iter()
                .map(|&b| match b {
                    0xa4 => '\u{20ac}',
                    0xa6 => '\u{0160}',
                    0xa8 => '\u{0161}',
                    0xb4 => '\u{017d}',
                    0xb8 => '\u{017e}',
                    0xbc => '\u{0152}',
                    0xbd => '\u{0153}',
                    0xbe => '\u{0178}',
                    other => char::from(other),
                })
                .collect();
        }
    }
    match std::str::from_utf8(bytes) {
        Ok(s) => s.to_string(),
        Err(_) => String::from_utf8_lossy(bytes).into_owned(),
    }
}

/// Tolerantly parses a raw Git `author` or `committer` line (`Name <email> <secs> <±HHMM>`) into
/// a `Signature`, preserving exact timestamps for canonical lines while tolerating historical
/// BitKeeper/early-Git quirks without failing ingestion.
pub fn parse_git_signature_tolerant(line: &str) -> Signature {
    let Some(gt) = line.rfind('>') else {
        return Signature {
            name: line.trim().to_string(),
            email: String::new(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 0,
                tz_offset: 0,
            }),
        };
    };
    let Some(lt) = line[..gt].rfind('<') else {
        return Signature {
            name: line.trim().to_string(),
            email: String::new(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 0,
                tz_offset: 0,
            }),
        };
    };

    let name = line[..lt]
        .strip_suffix(' ')
        .unwrap_or(&line[..lt])
        .to_string();
    let email = line[lt + 1..gt].to_string();

    let mut parts = line[gt + 1..].split_whitespace();
    let secs = parts
        .next()
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(0);
    let millis_since_epoch = secs.saturating_mul(1000);
    let tz_offset = parts.next().and_then(parse_git_tz_offset).unwrap_or(0);

    Signature {
        name,
        email,
        timestamp: Some(Timestamp {
            millis_since_epoch,
            tz_offset,
        }),
    }
}

fn parse_git_tz_offset(tz_str: &str) -> Option<i32> {
    let bytes = tz_str.as_bytes();
    if bytes.len() != 5
        || !tz_str.is_ascii()
        || (bytes[0] != b'+' && bytes[0] != b'-')
        || !bytes[1..].iter().all(u8::is_ascii_digit)
    {
        return None;
    }
    let sign: i32 = if bytes[0] == b'-' { -1 } else { 1 };
    let hours: i32 = tz_str[1..3].parse().ok()?;
    let mins: i32 = tz_str[3..5].parse().ok()?;
    Some(sign * (hours * 60 + mins))
}

fn decode_git_hex_oid(val: &[u8], expected_len: usize, label: &str) -> StoreResult<Vec<u8>> {
    let s = std::str::from_utf8(val)
        .map_err(|_| StoreError::InvalidArgument(format!("non-UTF-8 hex in {label}")))?
        .trim();
    let decoded = hex::decode(s)
        .map_err(|e| StoreError::InvalidArgument(format!("invalid hex in {label} {s:?}: {e}")))?;
    if decoded.len() != expected_len {
        return Err(StoreError::InvalidArgument(format!(
            "{label} byte length {} does not match expected {expected_len}",
            decoded.len()
        )));
    }
    Ok(decoded)
}

/// Parses a verbatim raw Git commit body (without the `"commit <len>\0"` framing header) into a
/// `commit_store.backend.Commit` proto suitable for `CommitExtras`, preserving arbitrary headers
/// (`mergetag`, `gpgsig`, `gpgsig-sha256`, `encoding`, `change-id`, `jj:trees`,
/// `jj:conflict-labels`), multi-line continuations (including blank `" "` lines), and up to
/// `max_parents` parent commits (e.g. 66-parent Linux octopus merges).
pub fn parse_raw_git_commit_to_proto(
    format: ProjectFormat,
    computed_oid: &[u8],
    raw: &[u8],
    partial_commit: Option<&Commit>,
    max_parents: usize,
) -> StoreResult<Commit> {
    if raw.is_empty() {
        return Err(StoreError::InvalidArgument(
            "raw_git_commit must not be empty".into(),
        ));
    }
    let oid_len = format.id_len();
    if computed_oid.len() != oid_len {
        return Err(StoreError::InvalidArgument(format!(
            "computed commit OID length {} does not match format {:?} ({oid_len})",
            computed_oid.len(),
            format
        )));
    }

    // Split headers from commit message body byte-by-byte so multi-line continuation headers
    // (including blank continuation lines `" "` inside `mergetag` and `gpgsig`) stay intact.
    let mut headers: Vec<(String, Vec<u8>)> = Vec::new();
    let mut pos = 0usize;
    let mut body_bytes: &[u8] = &[];
    while pos < raw.len() {
        let line_end = raw[pos..]
            .iter()
            .position(|&b| b == b'\n')
            .map_or(raw.len(), |rel| pos + rel);
        let line = &raw[pos..line_end];
        let next_pos = if line_end < raw.len() {
            line_end + 1
        } else {
            raw.len()
        };

        if line.is_empty() {
            body_bytes = &raw[next_pos..];
            break;
        }
        if let Some(cont) = line.strip_prefix(b" ") {
            let Some(last) = headers.last_mut() else {
                return Err(StoreError::InvalidArgument(
                    "raw_git_commit header continuation without preceding header".into(),
                ));
            };
            last.1.push(b'\n');
            last.1.extend_from_slice(cont);
        } else if let Some(sp) = line.iter().position(|&b| b == b' ') {
            let key = String::from_utf8_lossy(&line[..sp]).into_owned();
            let val = line[sp + 1..].to_vec();
            headers.push((key, val));
        } else {
            let key = String::from_utf8_lossy(line).into_owned();
            headers.push((key, Vec::new()));
        }
        pos = next_pos;
    }

    // Read `encoding` header first because Git emits it after `author`/`committer`.
    let encoding: Option<String> = headers
        .iter()
        .find(|(k, _)| k == "encoding")
        .map(|(_, v)| String::from_utf8_lossy(v).trim().to_string());

    let mut tree_oid: Option<Vec<u8>> = None;
    let mut parents: Vec<Vec<u8>> = Vec::new();
    let mut author: Option<Signature> = None;
    let mut committer: Option<Signature> = None;
    let mut change_id: Option<Vec<u8>> = None;
    let mut conflict_labels: Vec<String> = Vec::new();
    let mut jj_trees: Vec<Vec<u8>> = Vec::new();
    let mut secure_sig: Option<Vec<u8>> = None;

    for (key, val) in &headers {
        match key.as_str() {
            "tree" => {
                tree_oid = Some(decode_git_hex_oid(val, oid_len, "raw_git_commit tree")?);
            }
            "parent" => {
                if parents.len() >= max_parents {
                    return Err(StoreError::InvalidArgument(format!(
                        "raw_git_commit parent count exceeds max {max_parents}"
                    )));
                }
                parents.push(decode_git_hex_oid(val, oid_len, "raw_git_commit parent")?);
            }
            "author" => {
                let decoded = decode_git_bytes_with_encoding(val, encoding.as_deref());
                author = Some(parse_git_signature_tolerant(&decoded));
            }
            "committer" => {
                let decoded = decode_git_bytes_with_encoding(val, encoding.as_deref());
                committer = Some(parse_git_signature_tolerant(&decoded));
            }
            "change-id" => {
                if let Some(cid) = std::str::from_utf8(val)
                    .ok()
                    .and_then(|s| decode_change_id_reverse_hex(s.trim()).ok())
                    .filter(|cid| cid.len() == CHANGE_ID_LENGTH)
                {
                    change_id = Some(cid);
                }
            }
            "jj:conflict-labels" => {
                let decoded = decode_git_bytes_with_encoding(val, encoding.as_deref());
                conflict_labels = decoded.split('\n').map(str::to_string).collect();
            }
            "jj:trees" => {
                let s = std::str::from_utf8(val).map_err(|_| {
                    StoreError::InvalidArgument(
                        "non-UTF-8 jj:trees header in raw_git_commit".into(),
                    )
                })?;
                for tok in s.split_whitespace() {
                    jj_trees.push(decode_git_hex_oid(
                        tok.as_bytes(),
                        oid_len,
                        "raw_git_commit jj:trees",
                    )?);
                }
            }
            "gpgsig" | "gpgsig-sha256" if secure_sig.is_none() => {
                secure_sig = Some(val.clone());
            }
            // Accept `encoding`, `mergetag`, and all other arbitrary Git commit headers cleanly;
            // the original bytes remain verbatim in `cc_objects.git_bytes` / `CcObjects.git_bytes`.
            _ => {}
        }
    }

    let tree_oid = tree_oid.ok_or_else(|| {
        StoreError::InvalidArgument("raw_git_commit missing required 'tree' header".into())
    })?;
    let author = author.ok_or_else(|| {
        StoreError::InvalidArgument("raw_git_commit missing required 'author' header".into())
    })?;
    let committer = committer.ok_or_else(|| {
        StoreError::InvalidArgument("raw_git_commit missing required 'committer' header".into())
    })?;

    let final_change_id = if let Some(cid) = change_id {
        cid
    } else if let Some(partial) = partial_commit.filter(|c| c.change_id.len() == CHANGE_ID_LENGTH) {
        partial.change_id.clone()
    } else {
        derive_deterministic_change_id(computed_oid)
    };

    let parent_commit_ids = if parents.is_empty() {
        vec![root_commit_id_bytes(format)]
    } else {
        parents
    };
    let root_tree_id = if !jj_trees.is_empty() {
        jj_trees
    } else {
        vec![tree_oid]
    };
    let predecessors = partial_commit
        .map(|c| c.predecessors.clone())
        .unwrap_or_default();
    let description = decode_git_bytes_with_encoding(body_bytes, encoding.as_deref());

    Ok(Commit {
        commit_id: computed_oid.to_vec(),
        change_id: final_change_id,
        parent_commit_ids,
        root_tree_id,
        description,
        author: Some(author),
        committer: Some(committer),
        predecessors,
        conflict_labels,
        secure_sig,
    })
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

/// Serializes `commit` into canonical Git commit body bytes (with Jujutsu's exact GitBackend
/// headers `jj:conflict-labels`, `jj:trees`, and `change-id` in `z-k` reverse-hex) and computes
/// its Git SHA-1 or SHA-256 commit ID.
///
/// For conflicted commits this writes the empty tree as the `tree` header, which is the form
/// used by the M0 golden fixture `vectors.json` (`conflicted_commit_with_jj_trees`). Upstream
/// jj GitBackend instead writes a synthetic `.jjconflict-*` tree; use
/// [`serialize_and_hash_git_commit_in_store`] for upstream-identical commit IDs.
pub fn serialize_and_hash_git_commit(
    format: ProjectFormat,
    commit: &Commit,
) -> StoreResult<(Vec<u8>, Vec<u8>)> {
    serialize_and_hash_git_commit_with_primary_tree(format, commit, None)
}

/// Same as [`serialize_and_hash_git_commit`], but uses `conflict_primary_tree_id` as the Git
/// `tree` header of a conflicted commit (`root_tree_id.len() > 1`) when provided.
pub fn serialize_and_hash_git_commit_with_primary_tree(
    format: ProjectFormat,
    commit: &Commit,
    conflict_primary_tree_id: Option<&[u8]>,
) -> StoreResult<(Vec<u8>, Vec<u8>)> {
    let oid_len = format.id_len();
    let empty_tree_bytes = empty_tree_id_bytes(format);

    let is_conflicted = commit.root_tree_id.len() > 1;
    let primary_tree_hex = if is_conflicted {
        match conflict_primary_tree_id {
            Some(id) => {
                if id.len() != oid_len {
                    return Err(StoreError::InvalidArgument(format!(
                        "conflict tree id length {} != expected {}",
                        id.len(),
                        oid_len
                    )));
                }
                hex::encode(id)
            }
            None => hex::encode(&empty_tree_bytes),
        }
    } else if commit.root_tree_id.is_empty() {
        hex::encode(&empty_tree_bytes)
    } else {
        if commit.root_tree_id[0].len() != oid_len {
            return Err(StoreError::InvalidArgument(format!(
                "root_tree_id length {} != expected {}",
                commit.root_tree_id[0].len(),
                oid_len
            )));
        }
        hex::encode(&commit.root_tree_id[0])
    };

    let mut body = Vec::new();
    body.extend_from_slice(b"tree ");
    body.extend_from_slice(primary_tree_hex.as_bytes());
    body.push(b'\n');

    for parent in &commit.parent_commit_ids {
        if parent.is_empty() || is_root_commit_id(parent) {
            continue;
        }
        if parent.len() != oid_len {
            return Err(StoreError::InvalidArgument(format!(
                "parent_commit_id length {} != expected {}",
                parent.len(),
                oid_len
            )));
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

    // Upstream jj GitBackend header order:
    // 1. jj:conflict-labels (when non-empty)
    // 2. jj:trees (when conflicted: > 1 tree IDs)
    // 3. change-id (z-k reverse-hex)
    if !commit.conflict_labels.is_empty() && commit.conflict_labels.iter().any(|l| !l.is_empty()) {
        write_git_extra_header(
            &mut body,
            "jj:conflict-labels",
            &commit.conflict_labels.join("\n"),
        );
    }
    if is_conflicted {
        let mut tree_hexes = Vec::with_capacity(commit.root_tree_id.len());
        for t in &commit.root_tree_id {
            if t.len() != oid_len {
                return Err(StoreError::InvalidArgument(format!(
                    "jj:trees entry length {} != expected {}",
                    t.len(),
                    oid_len
                )));
            }
            tree_hexes.push(hex::encode(t));
        }
        write_git_extra_header(&mut body, "jj:trees", &tree_hexes.join(" "));
    }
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

    let hash = git_hash_object(format, "commit", &body);
    Ok((body, hash))
}

/// File name of the README that upstream jj GitBackend adds to conflict trees.
pub const JJ_CONFLICT_README_FILE_NAME: &str = "JJ-CONFLICT-README";

/// Exact README bytes from jj-lib 0.43.0 `git_backend.rs` `write_tree_conflict`.
pub const JJ_CONFLICT_README: &str = r#"This commit was made by jj, https://jj-vcs.dev/.
The commit contains file conflicts, and therefore looks wrong when used with
plain Git or other tools that are unfamiliar with jj.

The .jjconflict-* directories represent the different inputs to the conflict.
For details, see
https://docs.jj-vcs.dev/latest/git-compatibility/#format-mapping-details

If you see this file in your working copy, it probably means that you used a
regular `git` command to check out a conflicted commit. Use `jj abandon` to
recover.
"#;

/// The synthetic Git tree that upstream jj writes as the `tree` header of a conflicted commit.
#[derive(Debug, Clone)]
pub struct GitConflictTree {
    pub readme_id: Vec<u8>,
    pub tree_bytes: Vec<u8>,
    pub tree_id: Vec<u8>,
    /// Entries sorted by UTF-8 name (the order `ObjectStore::get_tree` returns).
    pub entries: Vec<TreeEntry>,
}

/// Builds the conflict tree exactly like jj-lib 0.43.0 `write_tree_conflict`:
/// `.jjconflict-base-N` for each removed term, `.jjconflict-side-N` for each added term
/// (`root_tree_ids` is in `Merge` order: add, remove, add, ...), a `JJ-CONFLICT-README` blob,
/// and every entry of the first term's tree except `.jjconflict*` and the README.
pub fn build_git_conflict_tree(
    format: ProjectFormat,
    root_tree_ids: &[Vec<u8>],
    first_tree_entries: &[TreeEntry],
) -> StoreResult<GitConflictTree> {
    if root_tree_ids.len() < 3 || root_tree_ids.len().is_multiple_of(2) {
        return Err(StoreError::InvalidArgument(format!(
            "conflicted root_tree_id must have an odd number (>= 3) of terms, got {}",
            root_tree_ids.len()
        )));
    }
    let tree_entry = |name: String, id: &[u8]| TreeEntry {
        name,
        value: Some(TreeValue {
            value: Some(tree_value::Value::TreeId(id.to_vec())),
        }),
    };
    let mut entries: Vec<TreeEntry> = Vec::new();
    for (i, id) in root_tree_ids.iter().skip(1).step_by(2).enumerate() {
        entries.push(tree_entry(format!(".jjconflict-base-{i}"), id));
    }
    for (i, id) in root_tree_ids.iter().step_by(2).enumerate() {
        entries.push(tree_entry(format!(".jjconflict-side-{i}"), id));
    }
    let readme_id = compute_git_blob_hash_with_format(format, JJ_CONFLICT_README.as_bytes());
    entries.push(TreeEntry {
        name: JJ_CONFLICT_README_FILE_NAME.to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(backend::File {
                id: readme_id.clone(),
                executable: false,
                copy_id: Vec::new(),
            })),
        }),
    });
    for entry in first_tree_entries {
        if !entry.name.starts_with(".jjconflict") && entry.name != JJ_CONFLICT_README_FILE_NAME {
            entries.push(entry.clone());
        }
    }
    let (tree_bytes, tree_id) = serialize_and_hash_git_tree(format, &entries)?;
    entries.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(GitConflictTree {
        readme_id,
        tree_bytes,
        tree_id,
        entries,
    })
}

/// Computes (and with `persist`, writes the README blob and tree of) the upstream jj conflict
/// tree for `commit`. Returns `None` for commits that are not conflicted.
pub async fn resolve_conflict_primary_tree(
    objects: &dyn ObjectStore,
    project_id: &str,
    format: ProjectFormat,
    commit: &Commit,
    persist: bool,
) -> StoreResult<Option<Vec<u8>>> {
    if commit.root_tree_id.len() <= 1 {
        return Ok(None);
    }
    let first = &commit.root_tree_id[0];
    let first_entries = if is_empty_tree_id(first, format) {
        Vec::new()
    } else {
        objects.get_tree(project_id, first).await?.ok_or_else(|| {
            StoreError::NotFound(format!("conflict term tree {}", hex::encode(first)))
        })?
    };
    let conflict_tree = build_git_conflict_tree(format, &commit.root_tree_id, &first_entries)?;
    if persist {
        let readme = JJ_CONFLICT_README.as_bytes();
        objects
            .put_blob(
                project_id,
                &conflict_tree.readme_id,
                readme,
                compute_content_sha256(readme),
            )
            .await?;
        objects
            .put_tree(
                project_id,
                &conflict_tree.tree_id,
                &conflict_tree.tree_bytes,
                &conflict_tree.entries,
            )
            .await?;
    }
    Ok(Some(conflict_tree.tree_id))
}

/// Serializes and hashes `commit` exactly like upstream jj GitBackend, including the synthetic
/// `.jjconflict-*` tree header for conflicted commits (read from and, with `persist`, written
/// to `objects`).
pub async fn serialize_and_hash_git_commit_in_store(
    objects: &dyn ObjectStore,
    project_id: &str,
    format: ProjectFormat,
    commit: &Commit,
    persist: bool,
) -> StoreResult<(Vec<u8>, Vec<u8>)> {
    let primary =
        resolve_conflict_primary_tree(objects, project_id, format, commit, persist).await?;
    serialize_and_hash_git_commit_with_primary_tree(format, commit, primary.as_deref())
}

fn append_length_prefixed_bytes(buf: &mut Vec<u8>, bytes: &[u8]) {
    buf.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
    buf.extend_from_slice(bytes);
}

fn append_length_prefixed_str(buf: &mut Vec<u8>, s: &str) {
    append_length_prefixed_bytes(buf, s.as_bytes());
}

/// Computes a deterministic 16-byte OperationId digest over sorted fields (from upstream
/// upstream Jujutsu remote storage).
pub fn hash_operation(op: &Operation) -> Vec<u8> {
    let mut buf = Vec::new();
    append_length_prefixed_bytes(&mut buf, &op.view_id);
    for p in &op.parents {
        append_length_prefixed_bytes(&mut buf, p);
    }
    if let Some(meta) = &op.metadata {
        buf.extend_from_slice(&meta.start_time_millis.to_le_bytes());
        buf.extend_from_slice(&meta.end_time_millis.to_le_bytes());
        append_length_prefixed_str(&mut buf, &meta.description);
        append_length_prefixed_str(&mut buf, &meta.hostname);
        append_length_prefixed_str(&mut buf, &meta.username);
        buf.extend_from_slice(&[u8::from(meta.is_snapshot)]);
        if let Some(ws) = &meta.workspace_name {
            append_length_prefixed_str(&mut buf, ws);
        }
        let sorted_attrs: BTreeMap<_, _> = meta.attributes.iter().collect();
        for (k, v) in sorted_attrs {
            append_length_prefixed_str(&mut buf, k);
            append_length_prefixed_str(&mut buf, v);
        }
    }
    let mut sorted_preds: Vec<_> = op.commit_predecessors.iter().collect();
    sorted_preds.sort_by(|a, b| a.commit_id.cmp(&b.commit_id));
    for pred in sorted_preds {
        append_length_prefixed_bytes(&mut buf, &pred.commit_id);
        for p_id in &pred.predecessor_ids {
            append_length_prefixed_bytes(&mut buf, p_id);
        }
    }
    let hash = git_hash_object(ProjectFormat::Sha1, "blob", &buf);
    hash[..OPERATION_ID_LENGTH].to_vec()
}

/// Computes a deterministic 16-byte ViewId digest over sorted fields (from upstream
/// upstream Jujutsu remote storage).
pub fn hash_view(view: &View) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut head_ids = view.head_ids.clone();
    head_ids.sort();
    for head in &head_ids {
        append_length_prefixed_bytes(&mut buf, head);
    }

    let sorted_wc: BTreeMap<_, _> = view.wc_commit_ids.iter().collect();
    for (k, v) in sorted_wc {
        append_length_prefixed_str(&mut buf, k);
        append_length_prefixed_bytes(&mut buf, v);
    }

    let append_ref_target = |buf: &mut Vec<u8>, target: &RefTarget| {
        let mut removes: Vec<_> = target.removes.iter().map(|t| &t.commit_id).collect();
        removes.sort();
        append_length_prefixed_bytes(buf, &(removes.len() as u64).to_le_bytes());
        for commit_id in removes {
            append_length_prefixed_bytes(buf, commit_id);
        }
        let mut adds: Vec<_> = target.adds.iter().map(|t| &t.commit_id).collect();
        adds.sort();
        append_length_prefixed_bytes(buf, &(adds.len() as u64).to_le_bytes());
        for commit_id in adds {
            append_length_prefixed_bytes(buf, commit_id);
        }
    };

    let sorted_bookmarks: BTreeMap<_, _> = view.local_bookmarks.iter().collect();
    for (name, target) in sorted_bookmarks {
        append_length_prefixed_str(&mut buf, name);
        append_ref_target(&mut buf, target);
    }

    let sorted_remotes: BTreeMap<_, _> = view.remote_bookmarks.iter().collect();
    for (name, remote_ref) in sorted_remotes {
        append_length_prefixed_str(&mut buf, name);
        buf.extend_from_slice(&[u8::from(remote_ref.is_tracked)]);
        if let Some(target) = &remote_ref.target {
            append_ref_target(&mut buf, target);
        }
    }

    let hash = git_hash_object(ProjectFormat::Sha1, "blob", &buf);
    hash[..VIEW_ID_LENGTH].to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn push_raw_tree_entry(buf: &mut Vec<u8>, mode: &str, name: &str, oid: &[u8]) {
        buf.extend_from_slice(mode.as_bytes());
        buf.push(b' ');
        buf.extend_from_slice(name.as_bytes());
        buf.push(0);
        buf.extend_from_slice(oid);
    }

    #[test]
    fn parse_raw_git_tree_handles_all_modes_including_gitlink_and_historical_100664() {
        let mut raw = Vec::new();
        push_raw_tree_entry(&mut raw, "100644", "README.md", &[0x11; 20]);
        push_raw_tree_entry(&mut raw, "100664", "legacy.c", &[0x12; 20]);
        push_raw_tree_entry(&mut raw, "100755", "run.sh", &[0x22; 20]);
        push_raw_tree_entry(&mut raw, "120000", "latest", &[0x33; 20]);
        push_raw_tree_entry(&mut raw, "040000", "arch", &[0x44; 20]);
        push_raw_tree_entry(&mut raw, "40000", "drivers", &[0x45; 20]);
        push_raw_tree_entry(&mut raw, "160000", "third_party_sub", &[0x55; 20]);

        let raw_entries = parse_raw_git_tree_entries(ProjectFormat::Sha1, &raw).unwrap();
        assert_eq!(raw_entries.len(), 7);
        assert_eq!(raw_entries[0].mode, GitTreeEntryMode::File);
        assert_eq!(raw_entries[1].mode, GitTreeEntryMode::File);
        assert_eq!(raw_entries[2].mode, GitTreeEntryMode::Executable);
        assert_eq!(raw_entries[3].mode, GitTreeEntryMode::Symlink);
        assert_eq!(raw_entries[4].mode, GitTreeEntryMode::Tree);
        assert_eq!(raw_entries[5].mode, GitTreeEntryMode::Tree);
        assert_eq!(raw_entries[6].mode, GitTreeEntryMode::Gitlink);
        assert_eq!(raw_entries[6].name, "third_party_sub");
        assert_eq!(raw_entries[6].oid, vec![0x55; 20]);

        // `parse_git_tree_bytes` succeeds cleanly, preserves all non-gitlink entries in UTF-8
        // order, and omits 160000 gitlinks cleanly from `commit_store.backend.TreeValue`.
        let proto_entries = parse_git_tree_bytes(ProjectFormat::Sha1, &raw).unwrap();
        assert_eq!(proto_entries.len(), 6);
        let names: Vec<&str> = proto_entries.iter().map(|e| e.name.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "README.md",
                "arch",
                "drivers",
                "latest",
                "legacy.c",
                "run.sh"
            ]
        );

        // SHA-256 raw tree with 32-byte OIDs and gitlink.
        let mut raw_256 = Vec::new();
        push_raw_tree_entry(&mut raw_256, "160000", "sub256", &[0x77; 32]);
        let parsed_256 = parse_raw_git_tree_entries(ProjectFormat::Sha256, &raw_256).unwrap();
        assert_eq!(parsed_256.len(), 1);
        assert_eq!(parsed_256[0].mode, GitTreeEntryMode::Gitlink);
        assert_eq!(parsed_256[0].oid.len(), 32);

        // Truncated OID and unsupported mode are rejected.
        assert!(matches!(
            parse_raw_git_tree_entries(ProjectFormat::Sha1, b"100644 a\0short"),
            Err(StoreError::InvalidArgument(_))
        ));
        let mut bad_mode = Vec::new();
        push_raw_tree_entry(&mut bad_mode, "020000", "chr", &[0x11; 20]);
        assert!(matches!(
            parse_raw_git_tree_entries(ProjectFormat::Sha1, &bad_mode),
            Err(StoreError::InvalidArgument(_))
        ));
    }

    #[test]
    fn parse_raw_git_commit_handles_mergetag_gpgsig_encodings_and_66_parent_octopus() {
        // 1. 66-parent octopus merge with mergetag + gpgsig (including blank " " continuation
        //    lines) + ISO-8859-1 encoding in both author name and message body.
        let mut raw = Vec::new();
        raw.extend_from_slice(b"tree 4b825dc642cb6eb9a060e54bf8d69288fbee4904\n");
        let mut expected_parents = Vec::with_capacity(66);
        for i in 0u8..66 {
            let mut p = [0u8; 20];
            p[0] = i + 1;
            p[19] = 0xa0 + (i % 16);
            expected_parents.push(p.to_vec());
            raw.extend_from_slice(format!("parent {}\n", hex::encode(p)).as_bytes());
        }
        // Author name "Björn" in ISO-8859-1: 0xf6 = 'ö'
        raw.extend_from_slice(b"author Bj");
        raw.push(0xf6);
        raw.extend_from_slice(b"rn Maintainer <bjorn@kernel.org> 1388678400 +0100\n");
        raw.extend_from_slice(
            b"committer Linus Torvalds <torvalds@linux-foundation.org> 1388678500 -0800\n",
        );
        raw.extend_from_slice(b"encoding ISO-8859-1\n");
        raw.extend_from_slice(
            b"mergetag object 01000000000000000000000000000000000000a0\n\
             \x20type commit\n\
             \x20tag asoc-v3.14\n\
             \x20tagger Mark Brown <broonie@kernel.org> 1388670000 +0000\n\
             \x20\n\
             \x20ASoC updates for v3.14\n\
             \x20-----BEGIN PGP SIGNATURE-----\n\
             \x20iQEzBAABCAAdFiEEtest\n\
             \x20-----END PGP SIGNATURE-----\n",
        );
        raw.extend_from_slice(
            b"gpgsig -----BEGIN PGP SIGNATURE-----\n\
             \x20\n\
             \x20iQIzBAABCAAdFiEEsig\n\
             \x20-----END PGP SIGNATURE-----\n",
        );
        raw.push(b'\n');
        // Body with ISO-8859-1 "Müller" (0xfc = 'ü')
        raw.extend_from_slice(b"Merge 66 branches from M");
        raw.push(0xfc);
        raw.extend_from_slice(b"ller\n");

        let oid = git_hash_object(ProjectFormat::Sha1, "commit", &raw);
        let parsed =
            parse_raw_git_commit_to_proto(ProjectFormat::Sha1, &oid, &raw, None, 1024).unwrap();

        assert_eq!(parsed.commit_id, oid);
        assert_eq!(parsed.change_id, derive_deterministic_change_id(&oid));
        assert_eq!(parsed.change_id.len(), CHANGE_ID_LENGTH);
        assert_eq!(parsed.parent_commit_ids.len(), 66);
        assert_eq!(parsed.parent_commit_ids, expected_parents);
        assert_eq!(parsed.root_tree_id, vec![EMPTY_TREE_SHA1_BYTES.to_vec()]);
        assert_eq!(
            parsed.author.as_ref().unwrap().name,
            "Bj\u{00f6}rn Maintainer"
        );
        assert_eq!(
            parsed
                .author
                .as_ref()
                .unwrap()
                .timestamp
                .as_ref()
                .unwrap()
                .tz_offset,
            60
        );
        assert_eq!(
            parsed
                .committer
                .as_ref()
                .unwrap()
                .timestamp
                .as_ref()
                .unwrap()
                .tz_offset,
            -480
        );
        assert_eq!(parsed.description, "Merge 66 branches from M\u{00fc}ller\n");
        let sig_str = std::str::from_utf8(parsed.secure_sig.as_deref().unwrap()).unwrap();
        assert!(sig_str.contains("BEGIN PGP SIGNATURE"));
        assert!(sig_str.contains("iQIzBAABCAAdFiEEsig"));

        // Exceeding max_parents cap fails cleanly.
        assert!(matches!(
            parse_raw_git_commit_to_proto(ProjectFormat::Sha1, &oid, &raw, None, 65),
            Err(StoreError::InvalidArgument(_))
        ));

        // 2. ISO-8859-2 (Central European) root commit (0 parents -> virtual root parent).
        let mut raw_l2 = Vec::new();
        raw_l2.extend_from_slice(b"tree 4b825dc642cb6eb9a060e54bf8d69288fbee4904\n");
        // 0xb3 = 'ł', 0xe6 = 'ć' in ISO-8859-2
        raw_l2.extend_from_slice(b"author Pawe");
        raw_l2.push(0xb3);
        raw_l2.extend_from_slice(b" <pawel@example.org> 1113690036 +0200\n");
        raw_l2.extend_from_slice(b"committer Linus <torvalds@osdl.org> 1113690036 -0700\n");
        raw_l2.extend_from_slice(b"encoding ISO-8859-2\n\nFix ");
        raw_l2.push(0xe6);
        raw_l2.push(b'\n');

        let oid_l2 = git_hash_object(ProjectFormat::Sha1, "commit", &raw_l2);
        let parsed_l2 =
            parse_raw_git_commit_to_proto(ProjectFormat::Sha1, &oid_l2, &raw_l2, None, 1024)
                .unwrap();
        assert_eq!(
            parsed_l2.parent_commit_ids,
            vec![root_commit_id_bytes(ProjectFormat::Sha1)]
        );
        assert_eq!(parsed_l2.author.as_ref().unwrap().name, "Pawe\u{0142}");
        assert_eq!(parsed_l2.description, "Fix \u{0107}\n");
    }

    #[test]
    fn parse_git_tz_offset_rejects_non_ascii_five_byte_tokens_without_panicking() {
        assert_eq!(parse_git_tz_offset("+0100"), Some(60));
        assert_eq!(parse_git_tz_offset("-0830"), Some(-510));
        // 5-byte non-ASCII strings starting with '+' / '-' must return None without panicking
        // on UTF-8 char boundaries.
        assert_eq!(parse_git_tz_offset("+a\u{00fc}b"), None);
        assert_eq!(parse_git_tz_offset("+\u{1f600}"), None);
        assert_eq!(parse_git_tz_offset("-\u{1f600}"), None);
        assert_eq!(parse_git_tz_offset("+-123"), None);

        let sig = parse_git_signature_tolerant("Author <a@b> 1700000000 +a\u{00fc}b");
        assert_eq!(
            sig.timestamp.as_ref().unwrap().millis_since_epoch,
            1_700_000_000_000
        );
        assert_eq!(sig.timestamp.as_ref().unwrap().tz_offset, 0);
    }
}
