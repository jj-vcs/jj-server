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

//! Project-scoped global bookmark and default-bookmark coordination on [`CompositeStore`].
//!
//! # Authority and Crash-Safety Ordering
//! Delegates directly to the authoritative [`MetadataStore`] without cross-request caching so
//! concurrent bookmark moves and default-bookmark updates are immediately visible across
//! replicas.

use super::CompositeStore;
use crate::store::{
    DeleteGlobalBookmarkInput, GlobalBookmarkHistoryRecord, GlobalBookmarkRecord,
    SetGlobalBookmarkInput, SetGlobalBookmarkOutcome, StoreResult, UpdateGlobalBookmarkPolicyInput,
    validate_bookmark_commit_id, validate_bookmark_name, validate_global_bookmark_cas,
};

impl CompositeStore {
    pub async fn get_project_default_bookmark(
        &self,
        project_id: &str,
    ) -> StoreResult<Option<String>> {
        self.metadata.get_project_default_bookmark(project_id).await
    }

    /// Atomically returns `(effective_default_bookmark_name, optional_current_bookmark_record)`
    /// for `project_id`, failing with `ObjectNotFound` if `project_id` is not registered.
    pub async fn get_project_default_bookmark_record(
        &self,
        project_id: &str,
    ) -> StoreResult<(String, Option<GlobalBookmarkRecord>)> {
        self.metadata
            .get_project_default_bookmark_record(project_id)
            .await
    }

    pub async fn set_project_default_bookmark(
        &self,
        project_id: &str,
        default_bookmark: &str,
        expected: Option<&str>,
        apply_mainline_policy: bool,
        updated_by: &str,
        updated_at_ms: i64,
    ) -> StoreResult<(String, Option<GlobalBookmarkRecord>)> {
        validate_bookmark_name(default_bookmark, "default_bookmark")?;
        if let Some(exp) = expected {
            validate_bookmark_name(exp, "expected default_bookmark")?;
        }
        self.metadata
            .set_project_default_bookmark(
                project_id,
                default_bookmark,
                expected,
                apply_mainline_policy,
                updated_by,
                updated_at_ms,
            )
            .await
    }

    pub async fn get_global_bookmark(
        &self,
        project_id: &str,
        name: &str,
    ) -> StoreResult<Option<GlobalBookmarkRecord>> {
        self.metadata.get_global_bookmark(project_id, name).await
    }

    pub async fn list_global_bookmarks(
        &self,
        project_id: &str,
        prefix: Option<&str>,
        after_name: Option<&str>,
        limit: usize,
    ) -> StoreResult<Vec<GlobalBookmarkRecord>> {
        self.metadata
            .list_global_bookmarks(project_id, prefix, after_name, limit)
            .await
    }

    pub async fn set_global_bookmark_cas(
        &self,
        input: &SetGlobalBookmarkInput,
    ) -> StoreResult<SetGlobalBookmarkOutcome> {
        validate_bookmark_name(&input.name, "global bookmark name")?;
        validate_bookmark_commit_id(&input.commit_id)?;
        validate_global_bookmark_cas(&input.cas)?;
        self.metadata.set_global_bookmark_cas(input).await
    }

    pub async fn update_global_bookmark_policy_cas(
        &self,
        input: &UpdateGlobalBookmarkPolicyInput,
    ) -> StoreResult<GlobalBookmarkRecord> {
        validate_bookmark_name(&input.name, "global bookmark name")?;
        self.metadata.update_global_bookmark_policy_cas(input).await
    }

    pub async fn delete_global_bookmark_cas(
        &self,
        input: &DeleteGlobalBookmarkInput,
    ) -> StoreResult<Option<u64>> {
        validate_bookmark_name(&input.name, "global bookmark name")?;
        validate_global_bookmark_cas(&input.cas)?;
        self.metadata.delete_global_bookmark_cas(input).await
    }

    pub async fn list_global_bookmark_history(
        &self,
        project_id: &str,
        name: &str,
        before_version: Option<u64>,
        limit: usize,
    ) -> StoreResult<Vec<GlobalBookmarkHistoryRecord>> {
        self.metadata
            .list_global_bookmark_history(project_id, name, before_version, limit)
            .await
    }
}
