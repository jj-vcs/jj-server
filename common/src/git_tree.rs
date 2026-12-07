// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Pure validation, parsing, and raw Git serialization for `TreeEntry` lists,
//! including historical non-canonical Git file modes and `treeNotSorted` orderings.
//!
//! # Authority and Crash-Safety Ordering
//! Both `jj-server` (`WriteTree`, `BatchWrite`) and clients (`JjServerBackend::read_tree`,
//! `import-git`, `export-git`) validate every entry name, digest length, `raw_git_mode`,
//! and `raw_git_order` through [`validate_and_serialize_git_tree_bytes`] before hashing or
//! writing objects so every Git tree maps to a unique protobuf representation.
//!
//! # Concurrency and Merge Invariants
//! Canonical entries must omit `raw_git_mode` and canonical trees must omit `raw_git_order`;
//! storage keeps entries sorted by UTF-8 `name`, while Git hashing reconstructs canonical
//! trailing-`/` order or the validated `0..N-1` `raw_git_order` bijection.

use std::cmp::Ordering;
use std::collections::HashSet;

use crate::backend::{tree_value, TreeEntry};
use crate::{COMMIT_ID_LENGTH, FILE_ID_LENGTH, SYMLINK_ID_LENGTH, TREE_ID_LENGTH};

const MIN_RAW_GIT_MODE_LEN: usize = 5;
const MAX_RAW_GIT_MODE_LEN: usize = 7;
const MAX_MODE_ERROR_PREVIEW_BYTES: usize = 32;
const MAX_POSIX_MODE: u32 = 0o177777;
const FILE_TYPE_MASK: u32 = 0o170000;
const PERM_MASK: u32 = 0o7777;
const MAX_ALLOWED_PERMS: u32 = 0o777;
const OWNER_EXEC_BIT: u32 = 0o100;

const S_IFDIR: u32 = 0o040000;
const S_IFREG: u32 = 0o100000;
const S_IFLNK: u32 = 0o120000;
const S_IFGITLINK: u32 = 0o160000;

/// One entry decoded verbatim from a raw Git tree object (`<mode> <name>\0<20-byte-oid>`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RawGitTreeEntry<'a> {
    pub mode: &'a str,
    pub filename: &'a [u8],
    pub oid: &'a [u8; TREE_ID_LENGTH],
}

/// Logical entry kind derived from a validated Git tree octal mode string.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParsedGitTreeMode {
    Tree,
    File { executable: bool },
    Symlink,
    GitSubmodule,
}

impl ParsedGitTreeMode {
    pub fn canonical_mode_str(self) -> &'static str {
        match self {
            Self::Tree => "40000",
            Self::File { executable: false } => "100644",
            Self::File { executable: true } => "100755",
            Self::Symlink => "120000",
            Self::GitSubmodule => "160000",
        }
    }
}

/// Returns the canonical Git octal mode string for a `TreeValue` variant.
pub fn canonical_git_mode(value: &tree_value::Value) -> Result<&'static str, String> {
    match value {
        tree_value::Value::File(f) => {
            if f.executable {
                Ok("100755")
            } else {
                Ok("100644")
            }
        }
        tree_value::Value::TreeId(_) => Ok("40000"),
        tree_value::Value::SymlinkId(_) => Ok("120000"),
        tree_value::Value::GitSubmoduleId(_) => Ok("160000"),
        tree_value::Value::ConflictId(_) => {
            Err("ConflictId entry has no Git tree mode".to_string())
        }
    }
}

fn format_bounded_mode_bytes(bytes: &[u8]) -> String {
    if bytes.len() <= MAX_MODE_ERROR_PREVIEW_BYTES {
        format!("{:?}", String::from_utf8_lossy(bytes))
    } else {
        let preview = String::from_utf8_lossy(&bytes[..MAX_MODE_ERROR_PREVIEW_BYTES]);
        format!("{preview:?}... ({} bytes)", bytes.len())
    }
}

fn parse_raw_octal_mode(mode_str: &str) -> Result<u32, String> {
    if !(MIN_RAW_GIT_MODE_LEN..=MAX_RAW_GIT_MODE_LEN).contains(&mode_str.len())
        || !mode_str.bytes().all(|b| matches!(b, b'0'..=b'7'))
    {
        return Err(format!(
            "invalid raw_git_mode {}: must be {MIN_RAW_GIT_MODE_LEN} to {MAX_RAW_GIT_MODE_LEN} ASCII octal digits",
            format_bounded_mode_bytes(mode_str.as_bytes())
        ));
    }
    let parsed = u32::from_str_radix(mode_str, 8)
        .map_err(|e| format!("invalid raw_git_mode {mode_str:?}: {e}"))?;
    if parsed > MAX_POSIX_MODE {
        return Err(format!(
            "invalid raw_git_mode {mode_str:?}: exceeds 16-bit POSIX mode 0o177777"
        ));
    }
    Ok(parsed)
}

/// Classifies a raw Git tree mode string from a Git tree object into its logical
/// [`ParsedGitTreeMode`] and returns `Some(mode_str)` only when it differs from the canonical
/// mode string for that kind.
pub fn classify_raw_git_mode(mode_str: &str) -> Result<(ParsedGitTreeMode, Option<&str>), String> {
    let mode = parse_raw_octal_mode(mode_str)?;
    let file_type = mode & FILE_TYPE_MASK;
    let perms = mode & PERM_MASK;

    let kind = match file_type {
        S_IFDIR => {
            if perms != 0 {
                return Err(format!(
                    "unsupported directory mode {mode_str:?}: directory entries must have zero permission bits"
                ));
            }
            ParsedGitTreeMode::Tree
        }
        S_IFREG => {
            if perms > MAX_ALLOWED_PERMS {
                return Err(format!(
                    "unsupported file mode {mode_str:?}: special permission bits (> 0o777) are not allowed"
                ));
            }
            ParsedGitTreeMode::File {
                executable: (mode & OWNER_EXEC_BIT) != 0,
            }
        }
        S_IFLNK => {
            if perms > MAX_ALLOWED_PERMS {
                return Err(format!(
                    "unsupported symlink mode {mode_str:?}: special permission bits (> 0o777) are not allowed"
                ));
            }
            ParsedGitTreeMode::Symlink
        }
        S_IFGITLINK => {
            if perms != 0 {
                return Err(format!(
                    "unsupported submodule mode {mode_str:?}: submodule entries must have zero permission bits"
                ));
            }
            ParsedGitTreeMode::GitSubmodule
        }
        _ => {
            return Err(format!(
                "unsupported Git tree entry mode {mode_str:?}: file type 0o{file_type:06o} is not a regular file, directory, symlink, or submodule"
            ));
        }
    };

    let raw_override = if mode_str == kind.canonical_mode_str() {
        None
    } else {
        Some(mode_str)
    };
    Ok((kind, raw_override))
}

/// Validates an optional `TreeEntry.raw_git_mode` string against `value`.
///
/// Rejects canonical modes (which must be omitted), invalid octal strings, unsupported file
/// types or special permission bits (`> 0o777`), non-zero directory or submodule permissions, and
/// file modes whose owner-execute bit (`mode & 0o100 != 0`) disagrees with `File.executable`.
pub fn validate_raw_git_mode(mode_str: &str, value: &tree_value::Value) -> Result<(), String> {
    let canonical = canonical_git_mode(value)?;
    if mode_str == canonical {
        return Err(format!(
            "raw_git_mode {mode_str:?} matches canonical mode and must be omitted"
        ));
    }
    let (kind, _) = classify_raw_git_mode(mode_str)?;
    let matches_value = match (kind, value) {
        (ParsedGitTreeMode::File { executable }, tree_value::Value::File(f)) => {
            executable == f.executable
        }
        (ParsedGitTreeMode::Tree, tree_value::Value::TreeId(_)) => true,
        (ParsedGitTreeMode::Symlink, tree_value::Value::SymlinkId(_)) => true,
        (ParsedGitTreeMode::GitSubmodule, tree_value::Value::GitSubmoduleId(_)) => true,
        _ => false,
    };
    if !matches_value {
        return Err(format!(
            "raw_git_mode {mode_str:?} does not match TreeValue type or executable bit (canonical {canonical})"
        ));
    }
    Ok(())
}

/// Compares two Git tree entries in canonical Git trailing-`/` directory sort order
/// (matching Git's `base_name_compare` where directories sort as `<name>/` and non-directories
/// including submodules sort as `<name>`).
pub fn cmp_git_tree_entry_names(
    a_name: &[u8],
    a_is_dir: bool,
    b_name: &[u8],
    b_is_dir: bool,
) -> Ordering {
    a_name
        .iter()
        .copied()
        .chain(a_is_dir.then_some(b'/'))
        .cmp(b_name.iter().copied().chain(b_is_dir.then_some(b'/')))
}

/// Returns `true` when `entries` (`(name_bytes, is_dir)`) are already in strict canonical
/// Git trailing-`/` sort order (always `true` for 0- or 1-entry trees).
pub fn is_canonical_git_tree_order<'a, I>(entries: I) -> bool
where
    I: IntoIterator<Item = (&'a [u8], bool)>,
{
    let mut iter = entries.into_iter();
    let mut prev = match iter.next() {
        Some(first) => first,
        None => return true,
    };
    for next in iter {
        if cmp_git_tree_entry_names(prev.0, prev.1, next.0, next.1) != Ordering::Less {
            return false;
        }
        prev = next;
    }
    true
}

/// Parses a raw Git SHA-1 tree object body (`<ascii-octal-mode> <name>\0<20-byte-oid>`)
/// verbatim without discarding zero-padded modes or asserting canonical entry sort order.
pub fn parse_raw_git_tree_bytes(data: &[u8]) -> Result<Vec<RawGitTreeEntry<'_>>, String> {
    let mut entries = Vec::new();
    let mut rest = data;
    while !rest.is_empty() {
        let space_pos = rest
            .iter()
            .position(|&b| b == b' ')
            .ok_or_else(|| "truncated Git tree entry: missing mode separator".to_string())?;
        let mode_bytes = &rest[..space_pos];
        if mode_bytes.is_empty()
            || mode_bytes.len() > MAX_RAW_GIT_MODE_LEN
            || !mode_bytes.iter().all(|b| matches!(b, b'0'..=b'7'))
        {
            return Err(format!(
                "invalid Git tree entry mode {}",
                format_bounded_mode_bytes(mode_bytes)
            ));
        }
        let mode = std::str::from_utf8(mode_bytes).expect("ASCII octal digits must be UTF-8");
        let after_space = &rest[space_pos + 1..];
        let nul_pos = after_space.iter().position(|&b| b == 0).ok_or_else(|| {
            "truncated Git tree entry: missing filename NUL terminator".to_string()
        })?;
        let filename = &after_space[..nul_pos];
        let after_nul = &after_space[nul_pos + 1..];
        if after_nul.len() < TREE_ID_LENGTH {
            return Err(format!(
                "truncated Git tree entry: expected {TREE_ID_LENGTH}-byte object ID (got {} bytes)",
                after_nul.len()
            ));
        }
        let oid: &[u8; TREE_ID_LENGTH] = after_nul[..TREE_ID_LENGTH]
            .try_into()
            .expect("slice length checked above");
        entries.push(RawGitTreeEntry {
            mode,
            filename,
            oid,
        });
        rest = &after_nul[TREE_ID_LENGTH..];
    }
    Ok(entries)
}

struct ValidatedEntry<'a> {
    mode: &'a str,
    name: &'a str,
    is_dir: bool,
    oid: &'a [u8],
    raw_order: Option<u32>,
}

/// Validates a `TreeEntry` list and serializes its exact Git tree object body bytes
/// (`<mode> <name>\0<20-byte-oid>` per entry, without the `"tree <len>\0"` object header).
///
/// Enforces valid unique entry names, 20-byte object digests, empty `File.copy_id`, no
/// `ConflictId` entries, strict `raw_git_mode` rules, and all-or-none strictly non-canonical
/// `0..N-1` `raw_git_order` permutations.
pub fn validate_and_serialize_git_tree_bytes(entries: &[TreeEntry]) -> Result<Vec<u8>, String> {
    if entries.is_empty() {
        return Ok(Vec::new());
    }

    let mut names = HashSet::with_capacity(entries.len());
    let mut validated = Vec::with_capacity(entries.len());
    let mut any_raw_order = false;
    let mut all_raw_order = true;
    let mut estimated_bytes = 0usize;

    for entry in entries {
        let name = entry.name.as_str();
        if name.is_empty() || name == "." || name == ".." || name.contains(['/', '\0']) {
            return Err(format!(
                "invalid tree entry name {}",
                format_bounded_mode_bytes(name.as_bytes())
            ));
        }
        if !names.insert(name) {
            return Err(format!(
                "duplicate tree entry name {}",
                format_bounded_mode_bytes(name.as_bytes())
            ));
        }
        let val = entry
            .value
            .as_ref()
            .and_then(|v| v.value.as_ref())
            .ok_or_else(|| {
                format!(
                    "tree entry {} has no value",
                    format_bounded_mode_bytes(name.as_bytes())
                )
            })?;
        let (is_dir, oid, expected_len) = match val {
            tree_value::Value::File(f) => {
                if !f.copy_id.is_empty() {
                    return Err(format!(
                        "tree entry {} has a non-empty copy_id, which the Git tree digest cannot bind",
                        format_bounded_mode_bytes(name.as_bytes())
                    ));
                }
                (false, f.id.as_slice(), FILE_ID_LENGTH)
            }
            tree_value::Value::TreeId(id) => (true, id.as_slice(), TREE_ID_LENGTH),
            tree_value::Value::SymlinkId(id) => (false, id.as_slice(), SYMLINK_ID_LENGTH),
            tree_value::Value::GitSubmoduleId(id) => (false, id.as_slice(), COMMIT_ID_LENGTH),
            tree_value::Value::ConflictId(_) => {
                return Err(format!(
                    "tree entry {} has an unsupported ConflictId value",
                    format_bounded_mode_bytes(name.as_bytes())
                ));
            }
        };
        if oid.len() != expected_len {
            return Err(format!(
                "tree entry {} object ID must be {expected_len} bytes (got {} bytes)",
                format_bounded_mode_bytes(name.as_bytes()),
                oid.len()
            ));
        }

        let mode = match entry.raw_git_mode.as_deref() {
            Some(raw_mode) => {
                validate_raw_git_mode(raw_mode, val).map_err(|e| {
                    format!(
                        "tree entry {}: {e}",
                        format_bounded_mode_bytes(name.as_bytes())
                    )
                })?;
                raw_mode
            }
            None => canonical_git_mode(val)?,
        };

        if entry.raw_git_order.is_some() {
            any_raw_order = true;
        } else {
            all_raw_order = false;
        }

        estimated_bytes = estimated_bytes
            .saturating_add(mode.len())
            .saturating_add(1)
            .saturating_add(name.len())
            .saturating_add(1)
            .saturating_add(oid.len());

        validated.push(ValidatedEntry {
            mode,
            name,
            is_dir,
            oid,
            raw_order: entry.raw_git_order,
        });
    }

    let order: Vec<usize> = if any_raw_order {
        if validated.len() < 2 {
            return Err(
                "raw_git_order must be omitted on trees with fewer than 2 entries".to_string(),
            );
        }
        if !all_raw_order {
            return Err(
                "raw_git_order must be set on either all entries or no entries".to_string(),
            );
        }
        let n = validated.len();
        let mut slots: Vec<Option<usize>> = vec![None; n];
        for (idx, item) in validated.iter().enumerate() {
            let ord = item.raw_order.expect("all_raw_order verified");
            let pos = usize::try_from(ord).map_err(|_| {
                format!("raw_git_order {ord} is out of range for tree with {n} entries")
            })?;
            if pos >= n {
                return Err(format!(
                    "raw_git_order {ord} is out of range for tree with {n} entries"
                ));
            }
            if slots[pos].is_some() {
                return Err(format!("duplicate raw_git_order {ord}"));
            }
            slots[pos] = Some(idx);
        }
        let ordered: Vec<usize> = slots
            .into_iter()
            .map(|slot| slot.expect("dense 0..N bijection verified"))
            .collect();
        if is_canonical_git_tree_order(
            ordered
                .iter()
                .map(|&idx| (validated[idx].name.as_bytes(), validated[idx].is_dir)),
        ) {
            return Err(
                "raw_git_order must be omitted when entries are already in canonical Git sort order"
                    .to_string(),
            );
        }
        ordered
    } else {
        let mut indices: Vec<usize> = (0..validated.len()).collect();
        indices.sort_unstable_by(|&a, &b| {
            cmp_git_tree_entry_names(
                validated[a].name.as_bytes(),
                validated[a].is_dir,
                validated[b].name.as_bytes(),
                validated[b].is_dir,
            )
        });
        indices
    };

    let mut out = Vec::with_capacity(estimated_bytes);
    for idx in order {
        let item = &validated[idx];
        out.extend_from_slice(item.mode.as_bytes());
        out.push(b' ');
        out.extend_from_slice(item.name.as_bytes());
        out.push(0);
        out.extend_from_slice(item.oid);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::{File, TreeValue};

    fn file_val(id_byte: u8, executable: bool) -> tree_value::Value {
        tree_value::Value::File(File {
            id: vec![id_byte; FILE_ID_LENGTH],
            executable,
            copy_id: Vec::new(),
            size_bytes: None,
        })
    }

    fn make_entry(
        name: &str,
        value: tree_value::Value,
        raw_git_mode: Option<&str>,
        raw_git_order: Option<u32>,
    ) -> TreeEntry {
        TreeEntry {
            name: name.to_string(),
            value: Some(TreeValue { value: Some(value) }),
            raw_git_mode: raw_git_mode.map(ToOwned::to_owned),
            raw_git_order,
        }
    }

    #[test]
    fn canonical_and_legacy_modes_validate_and_classify_consistently() {
        let valid_legacy = [
            (
                "100664",
                file_val(0x01, false),
                ParsedGitTreeMode::File { executable: false },
            ),
            (
                "100775",
                file_val(0x02, true),
                ParsedGitTreeMode::File { executable: true },
            ),
            (
                "100645",
                file_val(0x03, false),
                ParsedGitTreeMode::File { executable: false },
            ),
            (
                "100000",
                file_val(0x04, false),
                ParsedGitTreeMode::File { executable: false },
            ),
            (
                "100100",
                file_val(0x05, true),
                ParsedGitTreeMode::File { executable: true },
            ),
            (
                "0100644",
                file_val(0x06, false),
                ParsedGitTreeMode::File { executable: false },
            ),
            (
                "0100755",
                file_val(0x07, true),
                ParsedGitTreeMode::File { executable: true },
            ),
            (
                "040000",
                tree_value::Value::TreeId(vec![0x08; 20]),
                ParsedGitTreeMode::Tree,
            ),
            (
                "0040000",
                tree_value::Value::TreeId(vec![0x09; 20]),
                ParsedGitTreeMode::Tree,
            ),
            (
                "120777",
                tree_value::Value::SymlinkId(vec![0x0a; 20]),
                ParsedGitTreeMode::Symlink,
            ),
            (
                "0120000",
                tree_value::Value::SymlinkId(vec![0x0b; 20]),
                ParsedGitTreeMode::Symlink,
            ),
            (
                "0160000",
                tree_value::Value::GitSubmoduleId(vec![0x0c; 20]),
                ParsedGitTreeMode::GitSubmodule,
            ),
        ];

        for (mode, val, expected_kind) in valid_legacy {
            assert_eq!(
                classify_raw_git_mode(mode).unwrap(),
                (expected_kind, Some(mode)),
                "classify_raw_git_mode failed for {mode}"
            );
            validate_raw_git_mode(mode, &val)
                .unwrap_or_else(|e| panic!("validate_raw_git_mode rejected {mode}: {e}"));
        }

        let canonical_cases = [
            (
                "100644",
                file_val(0x01, false),
                ParsedGitTreeMode::File { executable: false },
            ),
            (
                "100755",
                file_val(0x02, true),
                ParsedGitTreeMode::File { executable: true },
            ),
            (
                "40000",
                tree_value::Value::TreeId(vec![0x03; 20]),
                ParsedGitTreeMode::Tree,
            ),
            (
                "120000",
                tree_value::Value::SymlinkId(vec![0x04; 20]),
                ParsedGitTreeMode::Symlink,
            ),
            (
                "160000",
                tree_value::Value::GitSubmoduleId(vec![0x05; 20]),
                ParsedGitTreeMode::GitSubmodule,
            ),
        ];
        for (mode, val, expected_kind) in canonical_cases {
            assert_eq!(canonical_git_mode(&val).unwrap(), mode);
            assert_eq!(classify_raw_git_mode(mode).unwrap(), (expected_kind, None));
            assert!(
                validate_raw_git_mode(mode, &val).is_err(),
                "canonical mode {mode} must be rejected in raw_git_mode"
            );
        }
    }

    #[test]
    fn validate_raw_git_mode_rejects_mismatched_and_forbidden_modes() {
        let reg_file = file_val(0x11, false);
        let exec_file = file_val(0x11, true);
        let dir = tree_value::Value::TreeId(vec![0x22; 20]);
        let sym = tree_value::Value::SymlinkId(vec![0x33; 20]);
        let sub = tree_value::Value::GitSubmoduleId(vec![0x44; 20]);
        let conflict = tree_value::Value::ConflictId(vec![0x55; 20]);

        let invalid = [
            // Executable bit mismatch (owner exec `0o100`).
            ("100664", &exec_file),
            ("100645", &exec_file),
            ("100775", &reg_file),
            ("0100755", &reg_file),
            ("0100644", &exec_file),
            // Type mismatch.
            ("040000", &reg_file),
            ("100664", &dir),
            ("120777", &reg_file),
            ("160755", &dir),
            ("0160000", &sym),
            // Forbidden file types: FIFO, char dev, block dev, socket, zero.
            ("010644", &reg_file),
            ("020644", &reg_file),
            ("060644", &reg_file),
            ("140755", &exec_file),
            ("000000", &reg_file),
            // Special permission bits (setuid / setgid / sticky > 0o777).
            ("104755", &exec_file),
            ("102755", &exec_file),
            ("101755", &exec_file),
            ("124777", &sym),
            ("164000", &sub),
            // Non-zero directory and submodule permissions.
            ("040755", &dir),
            ("40755", &dir),
            ("0040755", &dir),
            ("160755", &sub),
            ("160644", &sub),
            ("0160755", &sub),
            // Bad lengths, non-octal, overflow > 0o177777.
            ("", &reg_file),
            ("4000", &dir),
            ("00100644", &reg_file),
            ("100844", &reg_file),
            ("200644", &reg_file),
            ("7777777", &reg_file),
            ("+100644", &reg_file),
            // ConflictId.
            ("100664", &conflict),
        ];

        for (mode, val) in invalid {
            assert!(
                validate_raw_git_mode(mode, val).is_err(),
                "expected validate_raw_git_mode({mode:?}, ...) to fail"
            );
        }
    }

    #[test]
    fn canonical_sort_order_and_tree_not_sorted_serialization() {
        // Canonical Git sort order places `"foo-bar"` (file) BEFORE `"foo"` (dir) because
        // `'-'` (0x2d) < `'/'` (0x2f), whereas submodules sort without trailing `'/'`.
        let entries_canonical = vec![
            make_entry("foo", tree_value::Value::TreeId(vec![0xaa; 20]), None, None),
            make_entry("foo-bar", file_val(0xbb, false), None, None),
            make_entry(
                "sub",
                tree_value::Value::GitSubmoduleId(vec![0xcc; 20]),
                None,
                None,
            ),
            make_entry("sub-file", file_val(0xdd, false), None, None),
        ];
        let raw_canon = validate_and_serialize_git_tree_bytes(&entries_canonical).unwrap();
        let parsed_canon = parse_raw_git_tree_bytes(&raw_canon).unwrap();
        let canon_names: Vec<&[u8]> = parsed_canon.iter().map(|e| e.filename).collect();
        assert_eq!(
            canon_names,
            vec![
                b"foo-bar".as_slice(),
                b"foo".as_slice(),
                b"sub".as_slice(),
                b"sub-file".as_slice()
            ]
        );
        assert_eq!(
            parsed_canon.iter().map(|e| e.mode).collect::<Vec<_>>(),
            vec!["100644", "40000", "160000", "100644"]
        );

        // `treeNotSorted`: `"foo"` (dir) before `"foo-bar"` (file), plus legacy modes.
        let entries_unsorted = vec![
            make_entry(
                "foo",
                tree_value::Value::TreeId(vec![0xaa; 20]),
                Some("040000"),
                Some(0),
            ),
            make_entry("foo-bar", file_val(0xbb, false), Some("100664"), Some(1)),
            make_entry(
                "padded.txt",
                file_val(0xcc, false),
                Some("0100644"),
                Some(2),
            ),
            make_entry(
                "sym",
                tree_value::Value::SymlinkId(vec![0xdd; 20]),
                Some("120777"),
                Some(3),
            ),
        ];
        let raw_unsorted = validate_and_serialize_git_tree_bytes(&entries_unsorted).unwrap();
        let parsed_unsorted = parse_raw_git_tree_bytes(&raw_unsorted).unwrap();
        assert_eq!(
            parsed_unsorted
                .iter()
                .map(|e| (e.mode, e.filename))
                .collect::<Vec<_>>(),
            vec![
                ("040000", b"foo".as_slice()),
                ("100664", b"foo-bar".as_slice()),
                ("0100644", b"padded.txt".as_slice()),
                ("120777", b"sym".as_slice()),
            ]
        );
    }

    #[test]
    fn validate_and_serialize_rejects_invalid_raw_git_order() {
        // 1-entry tree with raw_git_order.
        assert!(validate_and_serialize_git_tree_bytes(&[make_entry(
            "only.txt",
            file_val(0x01, false),
            None,
            Some(0),
        )])
        .is_err());

        // Partial raw_git_order.
        assert!(validate_and_serialize_git_tree_bytes(&[
            make_entry("b.txt", file_val(0x01, false), None, Some(0)),
            make_entry("a.txt", file_val(0x02, false), None, None),
        ])
        .is_err());

        // Duplicate raw_git_order.
        assert!(validate_and_serialize_git_tree_bytes(&[
            make_entry("b.txt", file_val(0x01, false), None, Some(0)),
            make_entry("a.txt", file_val(0x02, false), None, Some(0)),
        ])
        .is_err());

        // Out-of-range raw_git_order.
        assert!(validate_and_serialize_git_tree_bytes(&[
            make_entry("b.txt", file_val(0x01, false), None, Some(0)),
            make_entry("a.txt", file_val(0x02, false), None, Some(2)),
        ])
        .is_err());

        // Already-canonical raw_git_order (plain files).
        assert!(validate_and_serialize_git_tree_bytes(&[
            make_entry("a.txt", file_val(0x01, false), None, Some(0)),
            make_entry("b.txt", file_val(0x02, false), None, Some(1)),
        ])
        .is_err());

        // Already-canonical raw_git_order (stored in UTF-8 order: `"foo"` dir at index 1,
        // `"foo-bar"` file at index 0 -> raw sequence is `["foo-bar", "foo"]`, which IS canonical).
        assert!(validate_and_serialize_git_tree_bytes(&[
            make_entry(
                "foo",
                tree_value::Value::TreeId(vec![0x01; 20]),
                None,
                Some(1)
            ),
            make_entry("foo-bar", file_val(0x02, false), None, Some(0)),
        ])
        .is_err());
    }

    #[test]
    fn parse_raw_git_tree_bytes_handles_empty_and_rejects_malformed() {
        assert_eq!(parse_raw_git_tree_bytes(&[]).unwrap(), Vec::new());

        // Missing space separator.
        assert!(parse_raw_git_tree_bytes(b"100644").is_err());
        // Empty mode.
        assert!(parse_raw_git_tree_bytes(b" a\x0001234567890123456789").is_err());
        // Non-octal mode.
        assert!(parse_raw_git_tree_bytes(b"100844 a\x0001234567890123456789").is_err());
        // Missing NUL terminator.
        assert!(parse_raw_git_tree_bytes(b"100644 abc").is_err());
        // Truncated 19-byte OID.
        assert!(parse_raw_git_tree_bytes(b"100644 a\x000123456789012345678").is_err());
        // Oversized mode strings must produce bounded error messages.
        let huge_mode = "0".repeat(4096);
        let huge_err = validate_raw_git_mode(&huge_mode, &file_val(0x01, false)).unwrap_err();
        assert!(
            huge_err.len() < 256 && huge_err.contains("4096 bytes"),
            "oversized raw_git_mode error must stay bounded, got {huge_err:?}"
        );
        let mut huge_raw_tree = Vec::new();
        huge_raw_tree.extend_from_slice(huge_mode.as_bytes());
        huge_raw_tree.extend_from_slice(b" a\x0001234567890123456789");
        let huge_raw_err = parse_raw_git_tree_bytes(&huge_raw_tree).unwrap_err();
        assert!(
            huge_raw_err.len() < 256 && huge_raw_err.contains("4096 bytes"),
            "oversized raw tree mode error must stay bounded, got {huge_raw_err:?}"
        );
        // Empty filename parses raw framing so caller filename validation produces filename error.
        let empty_name = parse_raw_git_tree_bytes(b"100644 \x0001234567890123456789").unwrap();
        assert_eq!(empty_name.len(), 1);
        assert_eq!(empty_name[0].mode, "100644");
        assert_eq!(empty_name[0].filename, b"");
    }
}
