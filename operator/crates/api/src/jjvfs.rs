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

use std::fmt;

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Condition;
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::common::LocalObjectReference;

/// Specifies the workspace mount mechanism for `JjVfs`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
pub enum JjVfsMode {
    /// Mounts the workspace lazily via in-sandbox unprivileged FUSE (`jj-vfs`).
    #[default]
    #[serde(rename = "fuse")]
    Fuse,
    /// Initializes workspaces directly via `jj server init` without FUSE.
    #[serde(rename = "direct")]
    Direct,
}

impl JjVfsMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fuse => "fuse",
            Self::Direct => "direct",
        }
    }
}

impl fmt::Display for JjVfsMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Desired mount configuration for `JjVfs`.
#[derive(CustomResource, Debug, Clone, PartialEq, Default, Serialize, Deserialize, JsonSchema)]
#[kube(
    group = "jjserver.io",
    version = "v1alpha1",
    kind = "JjVfs",
    plural = "jjvfses",
    singular = "jjvfs",
    shortname = "jjvfs",
    namespaced,
    status = "JjVfsStatus",
    derive = "PartialEq",
    printcolumn = r#"{"name":"Ready","type":"string","jsonPath":".status.conditions[?(@.type=='Ready')].status"}"#,
    printcolumn = r#"{"name":"Mode","type":"string","jsonPath":".spec.mode"}"#,
    printcolumn = r#"{"name":"ConfigMap","type":"string","jsonPath":".status.configMapName"}"#,
    printcolumn = r#"{"name":"BaseCommit","type":"string","jsonPath":".status.baseCommitId"}"#,
    printcolumn = r#"{"name":"Age","type":"date","jsonPath":".metadata.creationTimestamp"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct JjVfsSpec {
    /// Selects how actor workspaces are mounted ("fuse" or "direct").
    #[serde(default)]
    pub mode: JjVfsMode,

    /// References the `JjRepository` whose baseCommitId is mounted for actors.
    pub repository_ref: LocalObjectReference,

    /// Maximum local object cache footprint in bytes for jj-vfs (defaults to 256 MiB).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_size_bytes: Option<i64>,

    /// Glob patterns kept local in the sandbox overlay and excluded from the write journal.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ignore_patterns: Vec<String>,

    /// Optional Unix domain socket path for the per-node jj-cache daemon.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_socket_path: Option<String>,
}

/// Observed state of `JjVfs`.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct JjVfsStatus {
    /// Active resolved workspace mount mode ("fuse" or "direct").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<JjVfsMode>,

    /// Name of the reconciled ConfigMap holding mount configuration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_map_name: Option<String>,

    /// `JjRepository` base commit observed for mount configuration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_commit_id: Option<String>,

    /// Reflects the `metadata.generation` most recently observed by the controller.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,

    /// Latest available observations of JjVfs state (Ready, Progressing, Degraded).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<Condition>,
}
