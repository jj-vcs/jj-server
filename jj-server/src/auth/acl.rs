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

use std::collections::{HashMap, HashSet};

use crate::config::ServerConfig;
use crate::error_util::{StoreError, StoreResult};

/// Per-project Kubernetes ServiceAccount authorization policy parsed from
/// `JJ_SERVER_PROJECT_SA_ALLOWLIST`.
///
/// Format: semicolon-separated (or newline-separated) `<project>=<sa1>,<sa2>` bindings, where:
/// - `<project>` is an exact project identifier (e.g. `demo-workload`) or `*` for cluster-wide
///   platform ServiceAccounts.
/// - `<sa>` is either a full Kubernetes subject (`system:serviceaccount:<ns>:<name>`) or shorthand
///   `<ns>/<name>` (normalized to `system:serviceaccount:<ns>:<name>`).
///
/// Fails closed: when empty/unset, NO ServiceAccount is authorized on any project or workspace.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProjectAccessPolicy {
    per_project: HashMap<String, HashSet<String>>,
    wildcard: HashSet<String>,
}

impl ProjectAccessPolicy {
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn from_config(config: &ServerConfig) -> StoreResult<Self> {
        match config.project_sa_allowlist.as_deref() {
            None => Ok(Self::empty()),
            Some(raw) => Self::parse(raw),
        }
    }

    pub fn parse(raw: &str) -> StoreResult<Self> {
        let mut policy = Self::default();
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Ok(policy);
        }

        for segment in trimmed.split([';', '\n']) {
            let segment = segment.trim();
            if segment.is_empty() {
                continue;
            }
            let (first_proj, rest) = segment.split_once('=').ok_or_else(|| {
                StoreError::InvalidArgument(format!(
                    "invalid JJ_SERVER_PROJECT_SA_ALLOWLIST segment {segment:?}: expected '<project>=<sa>[,<sa>...]'"
                ))
            })?;

            let mut current_project = validate_project_key(first_proj)?;
            let mut saw_sa_for_current = false;

            for token in rest.split(',') {
                let token = token.trim();
                if token.is_empty() {
                    continue;
                }
                if let Some((next_proj, first_sa)) = token.split_once('=') {
                    if !saw_sa_for_current {
                        return Err(StoreError::InvalidArgument(format!(
                            "empty service-account list for project {current_project:?} in JJ_SERVER_PROJECT_SA_ALLOWLIST"
                        )));
                    }
                    current_project = validate_project_key(next_proj)?;
                    let sa_sub = normalize_sa_subject(first_sa)?;
                    policy.insert(&current_project, sa_sub);
                    saw_sa_for_current = true;
                } else {
                    let sa_sub = normalize_sa_subject(token)?;
                    policy.insert(&current_project, sa_sub);
                    saw_sa_for_current = true;
                }
            }

            if !saw_sa_for_current {
                return Err(StoreError::InvalidArgument(format!(
                    "empty service-account list for project {current_project:?} in JJ_SERVER_PROJECT_SA_ALLOWLIST"
                )));
            }
        }

        Ok(policy)
    }

    fn insert(&mut self, project_key: &str, sa_sub: String) {
        if project_key == "*" {
            self.wildcard.insert(sa_sub);
        } else {
            self.per_project
                .entry(project_key.to_string())
                .or_default()
                .insert(sa_sub);
        }
    }

    pub fn is_service_account_allowed(&self, project_id: &str, sa_sub: &str) -> bool {
        if project_id.is_empty() || sa_sub.is_empty() {
            return false;
        }
        if self.wildcard.contains(sa_sub) {
            return true;
        }
        self.per_project
            .get(project_id)
            .is_some_and(|allowed| allowed.contains(sa_sub))
    }

    pub fn check_service_account(
        &self,
        project_id: &str,
        sa_sub: &str,
    ) -> Result<(), tonic::Status> {
        if self.is_service_account_allowed(project_id, sa_sub) {
            Ok(())
        } else {
            Err(tonic::Status::permission_denied(format!(
                "service account {sa_sub:?} is not authorized for project {project_id:?}"
            )))
        }
    }
}

fn validate_project_key(raw: &str) -> StoreResult<String> {
    let key = raw.trim();
    if key.is_empty() {
        return Err(StoreError::InvalidArgument(
            "project key in JJ_SERVER_PROJECT_SA_ALLOWLIST must not be empty".into(),
        ));
    }
    if key != "*" && (key.contains('/') || key.contains('*') || key.chars().any(char::is_control)) {
        return Err(StoreError::InvalidArgument(format!(
            "invalid project key {key:?} in JJ_SERVER_PROJECT_SA_ALLOWLIST"
        )));
    }
    Ok(key.to_string())
}

pub fn normalize_sa_subject(raw: &str) -> StoreResult<String> {
    let s = raw.trim();
    if s.is_empty() || s.contains('*') || s.chars().any(char::is_control) {
        return Err(StoreError::InvalidArgument(format!(
            "invalid service account entry {raw:?} in JJ_SERVER_PROJECT_SA_ALLOWLIST"
        )));
    }
    if let Some(rest) = s.strip_prefix("system:serviceaccount:") {
        let mut parts = rest.split(':');
        let ns = parts.next().unwrap_or("");
        let name = parts.next().unwrap_or("");
        if ns.is_empty() || name.is_empty() || parts.next().is_some() {
            return Err(StoreError::InvalidArgument(format!(
                "malformed Kubernetes service account subject {s:?}"
            )));
        }
        return Ok(s.to_string());
    }
    if let Some((ns, name)) = s.split_once('/') {
        let ns = ns.trim();
        let name = name.trim();
        if ns.is_empty()
            || name.is_empty()
            || name.contains('/')
            || ns.contains(':')
            || name.contains(':')
        {
            return Err(StoreError::InvalidArgument(format!(
                "malformed <namespace>/<name> service account entry {s:?}"
            )));
        }
        return Ok(format!("system:serviceaccount:{ns}:{name}"));
    }
    Err(StoreError::InvalidArgument(format!(
        "service account entry {s:?} must be 'system:serviceaccount:<ns>:<name>' or '<ns>/<name>'"
    )))
}
