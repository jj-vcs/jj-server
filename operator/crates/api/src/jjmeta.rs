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

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Condition;
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::common::{DatabaseSpec, ObjectStoreSpec};

/// Desired state of a `JjMeta` provenance service deployment.
#[derive(CustomResource, Debug, Clone, PartialEq, Default, Serialize, Deserialize, JsonSchema)]
#[kube(
    group = "jjserver.io",
    version = "v1alpha1",
    kind = "JjMeta",
    plural = "jjmetas",
    singular = "jjmeta",
    shortname = "jjmeta",
    namespaced,
    status = "JjMetaStatus",
    derive = "PartialEq",
    printcolumn = r#"{"name":"Ready","type":"string","jsonPath":".status.conditions[?(@.type=='Ready')].status"}"#,
    printcolumn = r#"{"name":"Replicas","type":"integer","jsonPath":".status.readyReplicas"}"#,
    printcolumn = r#"{"name":"Endpoint","type":"string","jsonPath":".status.endpoint"}"#,
    printcolumn = r#"{"name":"Schema","type":"string","jsonPath":".status.schemaVersion"}"#,
    printcolumn = r#"{"name":"Age","type":"date","jsonPath":".metadata.creationTimestamp"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct JjMetaSpec {
    /// Container image reference for the jj-meta provenance service.
    pub image: String,

    /// Desired number of jj-meta pods (defaults to 2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replicas: Option<i32>,

    /// Constrains jj-meta pods to nodes with matching labels.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub node_selector: BTreeMap<String, String>,

    /// Metadata database storage for provenance entities, contexts, and associations.
    pub database: DatabaseSpec,

    /// Object storage for context payloads above inlineThresholdBytes.
    pub payload_store: ObjectStoreSpec,

    /// Default retention window in days for recorded provenance entities.
    #[serde(default)]
    pub retention_days: i32,
}

/// Observed state of `JjMeta`.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct JjMetaStatus {
    /// Number of jj-meta pods currently ready.
    #[serde(default)]
    pub ready_replicas: i32,

    /// Latest SQL migration version applied to the metadata tables.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_version: Option<String>,

    /// In-cluster gRPC address serving Provenance RPCs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,

    /// Reflects the `metadata.generation` most recently observed by the controller.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,

    /// Latest available observations of JjMeta state (Ready, Progressing, Degraded).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<Condition>,
}
