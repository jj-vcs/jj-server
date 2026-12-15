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

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Condition;
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::common::{LocalObjectReference, ObjectFormat};

/// Configures initial seed archive import for a `JjRepository`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RepositorySeedSpec {
    /// Container image holding the offline seed tarball.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,

    /// Path to the seed tarball inside the seed container image.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
}

/// Configures warm builder snapshot preparation for a `JjRepository`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RepositoryBuildSpec {
    /// Bazel targets built and tested during bazel-build Warm at baseCommitId.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warm_targets: Vec<String>,
}

/// Desired state of a `JjRepository`.
#[derive(CustomResource, Debug, Clone, PartialEq, Default, Serialize, Deserialize, JsonSchema)]
#[kube(
    group = "jjserver.io",
    version = "v1alpha1",
    kind = "JjRepository",
    plural = "jjrepositories",
    singular = "jjrepository",
    shortname = "jjrepo",
    namespaced,
    status = "JjRepositoryStatus",
    derive = "PartialEq",
    printcolumn = r#"{"name":"Ready","type":"string","jsonPath":".status.conditions[?(@.type=='Ready')].status"}"#,
    printcolumn = r#"{"name":"Project","type":"string","jsonPath":".spec.projectId"}"#,
    printcolumn = r#"{"name":"BaseCommit","type":"string","jsonPath":".status.baseCommitId"}"#,
    printcolumn = r#"{"name":"WarmTag","type":"string","jsonPath":".status.warmTag"}"#,
    printcolumn = r#"{"name":"Age","type":"date","jsonPath":".metadata.creationTimestamp"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct JjRepositorySpec {
    /// Logical JJ Server project identifier registered in jj-server.
    pub project_id: String,

    /// Git-compatible object hash algorithm ("sha1" or "sha256").
    #[serde(default)]
    pub object_format: ObjectFormat,

    /// References the `JjServer` instance hosting this project.
    pub server_ref: LocalObjectReference,

    /// References the `JjMeta` instance recording provenance for this project.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meta_ref: Option<LocalObjectReference>,

    /// Configures the seed Job that imports the initial repository commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed: Option<RepositorySeedSpec>,

    /// Shared integration repository ID holding the main bookmark.
    pub integration_repo_id: String,

    /// TTL in seconds after which per-task repositories are garbage collected.
    #[serde(
        rename = "taskRepoTTLSeconds",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub task_repo_ttl_seconds: Option<i64>,

    /// Configures warm Bazel builder snapshot targets.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build: Option<RepositoryBuildSpec>,
}

/// Observed state of `JjRepository`.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct JjRepositoryStatus {
    /// Hex commit ID imported by the seed Job onto main.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_commit_id: Option<String>,

    /// Active integration repository ID populated once seeded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub integration_repo_id: Option<String>,

    /// Optional builder snapshot tag (for example "bazel-warm-<base12>") returned by bazel-build Warm.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warm_tag: Option<String>,

    /// Reflects the `metadata.generation` most recently observed by the controller.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,

    /// Latest available observations of JjRepository state (Ready, Progressing, Degraded).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<Condition>,
}
