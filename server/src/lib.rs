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

//! JJ Server library exposing gRPC services and pluggable storage backends.
//!
//! # Authority and Crash-Safety Ordering
//! `CompositeStore` enforces write-before-publish ordering across [`store::BlobStore`]
//! and [`store::MetadataStore`]: file bytes persist to `BlobStore` before `BlobRecord`
//! and `ProjectBlobs` rows commit in `MetadataStore`, and child objects are verified before
//! parent trees, commits, operations, or operation heads are published.
//!
//! # Concurrency and Merge Invariants
//! Content-addressed entities are immutable and idempotent across all backends
//! (`MemoryMetadataStore`, `SqliteMetadataStore`, and `SpannerMetadataStore`).
//! `MetadataStore::update_op_heads` serializes per-repository head transitions while
//! retaining concurrent sibling heads for lock-free client reconciliation.
//!
//! # Cross-Process and RPC Boundaries
//! [`backend::JjServerBackendService`], [`op_store::JjServerOpStoreService`], and
//! [`workspace::JjServerWorkspaceService`] translate [`store::StoreError`] variants
//! into deterministic gRPC status codes.

#![allow(clippy::result_large_err, clippy::type_complexity)]

pub mod auth;
pub mod backend;
pub(crate) mod bounded_read;
pub mod hash_utils;
pub mod jj_lib_adapters;
pub mod listener;
pub mod metrics;
pub mod op_store;
pub mod reconcile_op_heads;
pub mod resilience;
pub mod store;
pub mod tls;
pub mod workspace;
pub mod workspace_actions;

/// Source commit the binary was built from, or `"unknown"` when the build did not set
/// `JJ_SERVER_BUILD_COMMIT`. Cargo rebuilds when that variable changes, so the value
/// cannot drift from the binary that reports it.
pub const BUILD_COMMIT: &str = build_commit_or_unknown(option_env!("JJ_SERVER_BUILD_COMMIT"));

/// Treats an empty `JJ_SERVER_BUILD_COMMIT` like an unset one, so a build that exports the
/// variable without a value (`docker build` with no `BUILD_COMMIT`) reports `"unknown"`.
const fn build_commit_or_unknown(commit: Option<&'static str>) -> &'static str {
    match commit {
        Some(commit) if !commit.is_empty() => commit,
        _ => "unknown",
    }
}

#[cfg(test)]
mod tests {
    use super::build_commit_or_unknown;

    #[test]
    fn build_commit_falls_back_to_unknown() {
        assert_eq!(build_commit_or_unknown(None), "unknown");
        assert_eq!(build_commit_or_unknown(Some("")), "unknown");
        assert_eq!(build_commit_or_unknown(Some("abc123")), "abc123");
    }
}
