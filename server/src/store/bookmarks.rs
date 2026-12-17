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

//! Project-scoped global bookmark domain types, CAS validation, and keyset helpers.
//!
//! # Authority and Crash-Safety Ordering
//! `GlobalBookmarks` and `GlobalBookmarkHistory` are project-scoped relational records
//! updated atomically inside short database transactions after commit existence and
//! ancestry checks run outside write locks.
//!
//! # Concurrency and Merge Invariants
//! [`check_global_bookmark_cas`] enforces uniform compare-and-swap semantics across all
//! `MetadataStore` backends (`expected_version = 0` or empty `expected_commit_id` asserts
//! absence; mismatch returns [`StoreError::CasConflict`]). History rows key on random
//! 16-byte UUIDv4 `entry_id` to avoid base-table primary-key hotspotting, while the
//! secondary unique index on `(project_id, name, version DESC)` supports ordered descending
//! scans and enforces strictly monotonic versions across delete-and-recreate cycles.

use super::{StoreError, StoreResult};

/// Default project main bookmark name when `Projects.default_bookmark` is `NULL`.
pub const DEFAULT_PROJECT_BOOKMARK: &str = "main";

/// Maximum permitted UTF-8 byte length of a global or project default bookmark name.
pub const MAX_GLOBAL_BOOKMARK_NAME_BYTES: usize = 255;

/// Resolves a project's effective default bookmark name (`"main"` when unset or empty).
pub fn effective_default_bookmark(default_bookmark: Option<&str>) -> &str {
    default_bookmark
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_PROJECT_BOOKMARK)
}

/// Validates that a global bookmark or default-bookmark name is 1..=255 UTF-8 bytes and
/// conforms to Git/jj reference name syntax.
pub(crate) fn validate_bookmark_name(name: &str, field: &str) -> StoreResult<()> {
    if name.is_empty() {
        return Err(StoreError::InvalidArgument(format!(
            "{field} must not be empty"
        )));
    }
    if name.len() > MAX_GLOBAL_BOOKMARK_NAME_BYTES {
        return Err(StoreError::InvalidArgument(format!(
            "{field} exceeds maximum length of {MAX_GLOBAL_BOOKMARK_NAME_BYTES} bytes"
        )));
    }
    if name == "@" {
        return Err(StoreError::InvalidArgument(format!(
            "{field} must not be '@'"
        )));
    }
    if name.starts_with('/') || name.ends_with('/') {
        return Err(StoreError::InvalidArgument(format!(
            "{field} must not start or end with '/'"
        )));
    }
    if name.ends_with('.') {
        return Err(StoreError::InvalidArgument(format!(
            "{field} must not end with '.'"
        )));
    }
    if name.contains("..") || name.contains("//") || name.contains("@{") {
        return Err(StoreError::InvalidArgument(format!(
            "{field} must not contain '..', '//', or '@{{'"
        )));
    }
    if name.chars().any(|ch| {
        ch.is_control()
            || ch.is_whitespace()
            || matches!(ch, '~' | '^' | ':' | '?' | '*' | '[' | '\\')
    }) {
        return Err(StoreError::InvalidArgument(format!(
            "{field} contains forbidden control, whitespace, or ref-syntax characters"
        )));
    }
    for segment in name.split('/') {
        if segment.is_empty() || segment.starts_with('.') || segment.ends_with(".lock") {
            return Err(StoreError::InvalidArgument(format!(
                "{field} contains an invalid path segment"
            )));
        }
    }
    Ok(())
}

/// Validates a global bookmark target `commit_id`, rejecting empty, non-20-byte, and
/// virtual-root commit IDs with [`StoreError::InvalidArgument`].
pub(crate) fn validate_bookmark_commit_id(commit_id: &[u8]) -> StoreResult<()> {
    if commit_id.is_empty() {
        return Err(StoreError::InvalidArgument(
            "global bookmark commit_id must not be empty".to_string(),
        ));
    }
    if commit_id.len() != jj_server_common::COMMIT_ID_LENGTH {
        return Err(StoreError::InvalidArgument(format!(
            "global bookmark commit_id must be {} bytes (got {})",
            jj_server_common::COMMIT_ID_LENGTH,
            commit_id.len()
        )));
    }
    if commit_id == jj_server_common::ROOT_COMMIT_ID_BYTES {
        return Err(StoreError::InvalidArgument(
            "global bookmark cannot point to the virtual root commit".to_string(),
        ));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GlobalBookmarkPolicy {
    pub fast_forward_only: bool,
    pub disallow_delete: bool,
    pub reject_conflicted_commits: bool,
    pub require_linear_history: bool,
}

impl GlobalBookmarkPolicy {
    /// Default mainline protection applied when creating the project default bookmark or
    /// hardening it via `SetProjectDefaultBookmark(apply_mainline_policy = true)`.
    pub const fn mainline_defaults() -> Self {
        Self {
            fast_forward_only: true,
            disallow_delete: true,
            reject_conflicted_commits: true,
            require_linear_history: false,
        }
    }

    /// Hardens an existing policy to include mainline protections while keeping
    /// `require_linear_history` enabled if already set.
    pub const fn with_mainline_defaults(self) -> Self {
        Self {
            fast_forward_only: true,
            disallow_delete: true,
            reject_conflicted_commits: true,
            require_linear_history: self.require_linear_history,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GlobalBookmarkRecord {
    pub project_id: String,
    pub name: String,
    pub commit_id: Vec<u8>,
    pub version: u64,
    pub policy: GlobalBookmarkPolicy,
    pub description: String,
    pub updated_by: String,
    pub updated_at_ms: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i16)]
pub enum GlobalBookmarkEventKind {
    Create = 1,
    Update = 2,
    Delete = 3,
    PolicyUpdate = 4,
}

impl GlobalBookmarkEventKind {
    pub const fn as_i16(self) -> i16 {
        self as i16
    }

    pub const fn as_i64(self) -> i64 {
        self as i64
    }

    pub fn from_i64(raw: i64) -> StoreResult<Self> {
        match raw {
            1 => Ok(Self::Create),
            2 => Ok(Self::Update),
            3 => Ok(Self::Delete),
            4 => Ok(Self::PolicyUpdate),
            other => Err(StoreError::Corruption(format!(
                "invalid global_bookmark_history.event_kind: {other}"
            ))),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GlobalBookmarkHistoryRecord {
    pub entry_id: [u8; 16],
    pub version: u64,
    pub event_kind: GlobalBookmarkEventKind,
    pub old_commit_id: Option<Vec<u8>>,
    pub new_commit_id: Option<Vec<u8>>,
    pub updated_by: String,
    pub updated_at_ms: i64,
    pub reason: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GlobalBookmarkCasExpectation {
    /// `Some(0)` asserts the bookmark is absent; `Some(v)` (`v > 0`) asserts `version == v`.
    pub expected_version: Option<u64>,
    /// `Some(empty)` asserts the bookmark is absent; `Some(bytes)` asserts `commit_id == bytes`.
    pub expected_commit_id: Option<Vec<u8>>,
}

impl GlobalBookmarkCasExpectation {
    /// Returns `true` when at least one compare-and-swap precondition is set.
    pub fn is_constrained(&self) -> bool {
        self.expected_version.is_some() || self.expected_commit_id.is_some()
    }

    /// Returns `true` when `cas` excludes creating a new bookmark (requiring either
    /// `expected_version > 0` or a non-empty `expected_commit_id`).
    pub fn requires_existing(&self) -> bool {
        self.expected_version.is_some_and(|v| v > 0)
            || self
                .expected_commit_id
                .as_ref()
                .is_some_and(|c| !c.is_empty())
    }
}

#[derive(Clone, Debug)]
pub struct SetGlobalBookmarkInput {
    pub project_id: String,
    pub name: String,
    pub commit_id: Vec<u8>,
    pub cas: GlobalBookmarkCasExpectation,
    /// Policy applied only when creating a new bookmark (ignored on updates). When `None`, the
    /// backend resolves the policy atomically inside the write transaction against
    /// `Projects.default_bookmark`: [`GlobalBookmarkPolicy::mainline_defaults`] when `name` is
    /// the effective default bookmark and [`GlobalBookmarkPolicy::default`] otherwise.
    pub create_policy: Option<GlobalBookmarkPolicy>,
    /// Optional precondition asserted atomically inside the write transaction against whether
    /// `name` is the project's effective default bookmark, failing with
    /// [`StoreError::CasConflict`] on mismatch.
    pub expected_is_default: Option<bool>,
    /// Description to store (`None` uses `""` on create and preserves existing on update).
    pub description: Option<String>,
    pub updated_by: String,
    pub updated_at_ms: i64,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SetGlobalBookmarkOutcome {
    pub bookmark: GlobalBookmarkRecord,
    pub changed: bool,
    /// Whether `bookmark.name` matched the project's effective default bookmark inside the
    /// write transaction.
    pub is_default: bool,
}

#[derive(Clone, Debug)]
pub struct UpdateGlobalBookmarkPolicyInput {
    pub project_id: String,
    pub name: String,
    pub policy: GlobalBookmarkPolicy,
    pub description: Option<String>,
    pub expected_version: Option<u64>,
    pub updated_by: String,
    pub updated_at_ms: i64,
    pub reason: String,
}

#[derive(Clone, Debug)]
pub struct DeleteGlobalBookmarkInput {
    pub project_id: String,
    pub name: String,
    pub cas: GlobalBookmarkCasExpectation,
    pub updated_by: String,
    pub updated_at_ms: i64,
    pub reason: String,
}

/// Validates a [`GlobalBookmarkCasExpectation`] upfront, rejecting malformed non-empty
/// `expected_commit_id` values and contradictory `expected_version`/`expected_commit_id`
/// pairs with [`StoreError::InvalidArgument`].
pub(crate) fn validate_global_bookmark_cas(cas: &GlobalBookmarkCasExpectation) -> StoreResult<()> {
    if let Some(exp_cid) = cas.expected_commit_id.as_deref()
        && !exp_cid.is_empty()
    {
        validate_bookmark_commit_id(exp_cid)?;
    }
    if let (Some(exp_ver), Some(exp_cid)) =
        (cas.expected_version, cas.expected_commit_id.as_deref())
    {
        if exp_ver == 0 && !exp_cid.is_empty() {
            return Err(StoreError::InvalidArgument(
                "contradictory global bookmark CAS expectation: expected_version = 0 asserts absence, while non-empty expected_commit_id asserts existence"
                    .to_string(),
            ));
        }
        if exp_ver > 0 && exp_cid.is_empty() {
            return Err(StoreError::InvalidArgument(format!(
                "contradictory global bookmark CAS expectation: expected_version = {exp_ver} asserts existence, while empty expected_commit_id asserts absence"
            )));
        }
    }
    Ok(())
}

/// Validates `cas` against `existing`, returning [`StoreError::CasConflict`] on mismatch.
pub(crate) fn check_global_bookmark_cas(
    existing: Option<&GlobalBookmarkRecord>,
    cas: &GlobalBookmarkCasExpectation,
    project_id: &str,
    name: &str,
) -> StoreResult<()> {
    if let Some(exp_ver) = cas.expected_version {
        match (exp_ver, existing) {
            (0, None) => {}
            (0, Some(cur)) => {
                return Err(StoreError::CasConflict(format!(
                    "global bookmark '{name}' in project '{project_id}' already exists at version {} (expected absent)",
                    cur.version
                )));
            }
            (v, None) => {
                return Err(StoreError::CasConflict(format!(
                    "global bookmark '{name}' in project '{project_id}' does not exist (expected version {v})"
                )));
            }
            (v, Some(cur)) if cur.version != v => {
                return Err(StoreError::CasConflict(format!(
                    "global bookmark '{name}' in project '{project_id}' is at version {}, expected {v}",
                    cur.version
                )));
            }
            (_, Some(_)) => {}
        }
    }

    if let Some(exp_cid) = cas.expected_commit_id.as_deref() {
        match (exp_cid.is_empty(), existing) {
            (true, None) => {}
            (true, Some(cur)) => {
                return Err(StoreError::CasConflict(format!(
                    "global bookmark '{name}' in project '{project_id}' already exists at commit {} (expected absent)",
                    hex::encode(&cur.commit_id)
                )));
            }
            (false, None) => {
                return Err(StoreError::CasConflict(format!(
                    "global bookmark '{name}' in project '{project_id}' does not exist (expected commit {})",
                    hex::encode(exp_cid)
                )));
            }
            (false, Some(cur)) if cur.commit_id.as_slice() != exp_cid => {
                return Err(StoreError::CasConflict(format!(
                    "global bookmark '{name}' in project '{project_id}' points to {}, expected {}",
                    hex::encode(&cur.commit_id),
                    hex::encode(exp_cid)
                )));
            }
            (false, Some(_)) => {}
        }
    }

    Ok(())
}

/// Validates an optional `expected_is_default` precondition against the in-transaction
/// `actual_is_default` flag, returning [`StoreError::CasConflict`] on mismatch.
pub(crate) fn check_expected_is_default(
    actual_is_default: bool,
    expected_is_default: Option<bool>,
    project_id: &str,
    name: &str,
) -> StoreResult<()> {
    if let Some(expected) = expected_is_default
        && actual_is_default != expected
    {
        return Err(StoreError::CasConflict(format!(
            "global bookmark '{name}' in project '{project_id}' default status is {actual_is_default}, expected {expected}"
        )));
    }
    Ok(())
}

/// Resolves the initial policy for a newly created global bookmark inside the write transaction.
pub(crate) fn resolve_create_policy(
    create_policy: Option<GlobalBookmarkPolicy>,
    is_default: bool,
) -> GlobalBookmarkPolicy {
    create_policy.unwrap_or_else(|| {
        if is_default {
            GlobalBookmarkPolicy::mainline_defaults()
        } else {
            GlobalBookmarkPolicy::default()
        }
    })
}

/// Returns `true` when `input` leaves `existing` completely unchanged (same `commit_id` and
/// no description change).
pub(crate) fn is_global_bookmark_set_noop(
    existing: &GlobalBookmarkRecord,
    input: &SetGlobalBookmarkInput,
) -> bool {
    existing.commit_id == input.commit_id
        && input
            .description
            .as_deref()
            .is_none_or(|d| d == existing.description)
}

/// Computes the next strictly monotonic version above both `current_version` and
/// `max_history_version`.
pub(crate) fn next_bookmark_version(
    current_version: Option<u64>,
    max_history_version: Option<u64>,
) -> StoreResult<u64> {
    let base = current_version
        .unwrap_or(0)
        .max(max_history_version.unwrap_or(0));
    base.checked_add(1).ok_or_else(|| {
        StoreError::Corruption("global bookmark version counter overflowed u64::MAX".to_string())
    })
}

/// Converts a stored signed 64-bit SQL version column to `u64`, failing closed on negative values.
pub(crate) fn decode_sql_u64_version(raw: i64, context: &str) -> StoreResult<u64> {
    u64::try_from(raw)
        .map_err(|_| StoreError::Corruption(format!("negative {context} version: {raw}")))
}

/// Converts a `u64` version to `i64` for SQL databases storing signed 64-bit integers.
pub(crate) fn encode_sql_u64_version(version: u64) -> StoreResult<i64> {
    i64::try_from(version).map_err(|_| {
        StoreError::OutOfRange(format!(
            "global bookmark version {version} exceeds signed 64-bit integer limit"
        ))
    })
}

/// Computes the smallest valid UTF-8 string strictly greater than every string starting with
/// `prefix` in UTF-8 byte order (identical to Unicode scalar order), or `None` when `prefix`
/// is empty or consists solely of `U+10FFFF`.
pub(crate) fn utf8_prefix_upper_bound(prefix: &str) -> Option<String> {
    if prefix.is_empty() {
        return None;
    }
    let mut chars: Vec<char> = prefix.chars().collect();
    while let Some(last) = chars.pop() {
        let next = match last as u32 {
            0x0010_FFFF => continue,
            0xD7FF => '\u{E000}',
            code => char::from_u32(code + 1).expect("non-surrogate scalar + 1 is valid"),
        };
        chars.push(next);
        return Some(chars.into_iter().collect());
    }
    None
}

/// Generates a fresh 16-byte random UUIDv4 for a `GlobalBookmarkHistory` primary key.
pub(crate) fn new_history_entry_id() -> [u8; 16] {
    *uuid::Uuid::new_v4().as_bytes()
}

/// Decodes a 16-byte `entry_id` blob from storage.
pub(crate) fn decode_history_entry_id(bytes: &[u8]) -> StoreResult<[u8; 16]> {
    <[u8; 16]>::try_from(bytes).map_err(|_| {
        StoreError::Corruption(format!(
            "global_bookmark_history.entry_id must be 16 bytes (got {})",
            bytes.len()
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn utf8_prefix_upper_bound_handles_ascii_surrogate_and_max_scalar() {
        assert_eq!(utf8_prefix_upper_bound(""), None);
        assert_eq!(utf8_prefix_upper_bound("foo/"), Some("foo0".to_string()));
        assert_eq!(
            utf8_prefix_upper_bound("a\x7f"),
            Some("a\u{0080}".to_string())
        );
        assert_eq!(
            utf8_prefix_upper_bound("a\u{D7FF}"),
            Some("a\u{E000}".to_string())
        );
        assert_eq!(
            utf8_prefix_upper_bound("a\u{10FFFF}"),
            Some("b".to_string())
        );
        assert_eq!(utf8_prefix_upper_bound("\u{10FFFF}"), None);
        assert_eq!(utf8_prefix_upper_bound("\u{10FFFF}\u{10FFFF}"), None);

        for prefix in ["main", "feat/", "release/v1.", "a\x7f", "日本語/"] {
            let upper = utf8_prefix_upper_bound(prefix).unwrap();
            let sample = format!("{prefix}tail");
            assert!(sample.as_bytes() >= prefix.as_bytes());
            assert!(sample.as_bytes() < upper.as_bytes());
            assert!(!upper.starts_with(prefix));
        }
    }

    #[test]
    fn validate_bookmark_name_enforces_bounds_and_ref_syntax() {
        let max_len = "a".repeat(MAX_GLOBAL_BOOKMARK_NAME_BYTES);
        for valid in [
            "main",
            "release/v1.2.3",
            "feat/alice-123_ok",
            "user@example",
            "日本語/v1",
            max_len.as_str(),
        ] {
            assert!(
                validate_bookmark_name(valid, "name").is_ok(),
                "expected valid bookmark name: {valid:?}"
            );
        }

        let too_long = "a".repeat(MAX_GLOBAL_BOOKMARK_NAME_BYTES + 1);
        for invalid in [
            "",
            too_long.as_str(),
            "@",
            "/main",
            "main/",
            "main.",
            "a..b",
            "a//b",
            "main@{0}",
            "a\x00b",
            "a\x1fb",
            "a\x7fb",
            "a\u{0085}b",
            "a b",
            "a\tb",
            "a\nb",
            "a\u{00A0}b",
            "a~1",
            "a^1",
            "a:b",
            "a?b",
            "a*b",
            "a[0",
            "a\\b",
            ".hidden",
            "foo/.bar",
            "main.lock",
            "a/b.lock",
            "a.lock/b",
        ] {
            assert!(
                matches!(
                    validate_bookmark_name(invalid, "name"),
                    Err(StoreError::InvalidArgument(_))
                ),
                "expected invalid bookmark name to be rejected: {invalid:?}"
            );
        }
    }

    #[test]
    fn validate_bookmark_commit_id_rejects_empty_wrong_length_and_root() {
        assert!(validate_bookmark_commit_id(&[0x11; jj_server_common::COMMIT_ID_LENGTH]).is_ok());
        assert!(matches!(
            validate_bookmark_commit_id(&[]),
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(matches!(
            validate_bookmark_commit_id(&[0x11; 19]),
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(matches!(
            validate_bookmark_commit_id(&[0x11; 21]),
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(matches!(
            validate_bookmark_commit_id(&jj_server_common::ROOT_COMMIT_ID_BYTES),
            Err(StoreError::InvalidArgument(_))
        ));
    }

    #[test]
    fn resolve_create_policy_and_requires_existing_behave_as_documented() {
        assert_eq!(
            resolve_create_policy(None, true),
            GlobalBookmarkPolicy::mainline_defaults()
        );
        assert_eq!(
            resolve_create_policy(None, false),
            GlobalBookmarkPolicy::default()
        );
        let custom = GlobalBookmarkPolicy {
            require_linear_history: true,
            ..Default::default()
        };
        assert_eq!(resolve_create_policy(Some(custom), true), custom);
        assert_eq!(resolve_create_policy(Some(custom), false), custom);

        assert!(!GlobalBookmarkCasExpectation::default().requires_existing());
        assert!(
            !GlobalBookmarkCasExpectation {
                expected_version: Some(0),
                expected_commit_id: Some(Vec::new()),
            }
            .requires_existing()
        );
        assert!(
            GlobalBookmarkCasExpectation {
                expected_version: Some(1),
                expected_commit_id: None,
            }
            .requires_existing()
        );
        assert!(
            GlobalBookmarkCasExpectation {
                expected_version: None,
                expected_commit_id: Some(vec![0x11; jj_server_common::COMMIT_ID_LENGTH]),
            }
            .requires_existing()
        );
    }

    #[test]
    fn validate_global_bookmark_cas_rejects_bad_commit_id_and_contradictions() {
        let valid_cid = vec![0x11; jj_server_common::COMMIT_ID_LENGTH];
        for valid in [
            GlobalBookmarkCasExpectation::default(),
            GlobalBookmarkCasExpectation {
                expected_version: Some(0),
                expected_commit_id: None,
            },
            GlobalBookmarkCasExpectation {
                expected_version: None,
                expected_commit_id: Some(Vec::new()),
            },
            GlobalBookmarkCasExpectation {
                expected_version: Some(0),
                expected_commit_id: Some(Vec::new()),
            },
            GlobalBookmarkCasExpectation {
                expected_version: Some(1),
                expected_commit_id: None,
            },
            GlobalBookmarkCasExpectation {
                expected_version: None,
                expected_commit_id: Some(valid_cid.clone()),
            },
            GlobalBookmarkCasExpectation {
                expected_version: Some(3),
                expected_commit_id: Some(valid_cid.clone()),
            },
        ] {
            assert!(
                validate_global_bookmark_cas(&valid).is_ok(),
                "expected valid CAS expectation: {valid:?}"
            );
        }

        for invalid in [
            GlobalBookmarkCasExpectation {
                expected_version: None,
                expected_commit_id: Some(vec![0x11; jj_server_common::COMMIT_ID_LENGTH - 1]),
            },
            GlobalBookmarkCasExpectation {
                expected_version: None,
                expected_commit_id: Some(vec![0x11; jj_server_common::COMMIT_ID_LENGTH + 1]),
            },
            GlobalBookmarkCasExpectation {
                expected_version: None,
                expected_commit_id: Some(jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()),
            },
            GlobalBookmarkCasExpectation {
                expected_version: Some(0),
                expected_commit_id: Some(valid_cid),
            },
            GlobalBookmarkCasExpectation {
                expected_version: Some(1),
                expected_commit_id: Some(Vec::new()),
            },
        ] {
            assert!(
                matches!(
                    validate_global_bookmark_cas(&invalid),
                    Err(StoreError::InvalidArgument(_))
                ),
                "expected InvalidArgument for CAS expectation: {invalid:?}"
            );
        }
    }
}
