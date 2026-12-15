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

use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Condition;
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::common::{DatabaseSpec, LocalObjectReference, ObjectFormat, ObjectStoreSpec};

/// Configures the in-process LRU cache for immutable jj objects.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ObjectCacheSpec {
    /// Maximum memory capacity of the in-process object cache (for example "2Gi").
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::common::deserialize_opt_quantity"
    )]
    pub max_bytes: Option<Quantity>,
}

/// Configures server-held working copies in jj-server.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct WorkspacesSpec {
    /// Caps pending WriteChanges bytes per workspace before requiring a snapshot (for example "64Mi").
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::common::deserialize_opt_quantity"
    )]
    pub max_pending_bytes: Option<Quantity>,

    /// How long RunActions waits for changes up to min_seq to arrive.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flush_timeout_seconds: Option<i64>,

    /// Idle duration after which inactive server-held workspace state is garbage collected.
    #[serde(
        rename = "idleTTLSeconds",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub idle_ttl_seconds: Option<i64>,
}

/// Configures asynchronous blob mirroring from jj-server into bazel-build CAS.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BazelCasSpec {
    /// gRPC address of the bazel-build frontend CAS listener.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,

    /// Remote Execution API instance name used for CAS uploads (for example "jj-server").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_name: Option<String>,

    /// Projected ServiceAccount token audience sent to bazel-build.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_audience: Option<String>,

    /// Number of concurrent background CAS upload workers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uploaders: Option<i32>,

    /// Caps the bounded in-memory upload queue size before dropping blobs (for example "256Mi").
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::common::deserialize_opt_quantity"
    )]
    pub queue_bytes: Option<Quantity>,
}

/// Configures optional OIDC verification of actor JWTs.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ActorJwtSpec {
    /// Optional OIDC issuer URL (for example "https://issuer.example.com").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,

    /// Required JWT audience claim (for example "jj-server").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<String>,
}

/// Configures actor JWT and Kubernetes ServiceAccount authentication for jj-server.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AuthSpec {
    /// Configures optional OIDC actor JWT verification.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor_jwt: Option<ActorJwtSpec>,

    /// Lists "<namespace>/<name>" Kubernetes ServiceAccounts permitted via TokenReview.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub service_accounts: Vec<String>,
}

/// Desired state of a `JjServer` deployment.
#[derive(CustomResource, Debug, Clone, PartialEq, Default, Serialize, Deserialize, JsonSchema)]
#[kube(
    group = "jjserver.io",
    version = "v1alpha1",
    kind = "JjServer",
    plural = "jjservers",
    singular = "jjserver",
    shortname = "jjsrv",
    namespaced,
    status = "JjServerStatus",
    derive = "PartialEq",
    printcolumn = r#"{"name":"Ready","type":"string","jsonPath":".status.conditions[?(@.type=='Ready')].status"}"#,
    printcolumn = r#"{"name":"Replicas","type":"integer","jsonPath":".status.readyReplicas"}"#,
    printcolumn = r#"{"name":"Endpoint","type":"string","jsonPath":".status.endpoint"}"#,
    printcolumn = r#"{"name":"Schema","type":"string","jsonPath":".status.schemaVersion"}"#,
    printcolumn = r#"{"name":"Age","type":"date","jsonPath":".metadata.creationTimestamp"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct JjServerSpec {
    /// Container image reference for the Rust jj-server binary.
    pub image: String,

    /// Desired number of jj-server pods (defaults to 4).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replicas: Option<i32>,

    /// Constrains jj-server pods to nodes with matching labels.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub node_selector: BTreeMap<String, String>,

    /// Default Git object hash format ("sha1" or "sha256").
    #[serde(default)]
    pub object_format: ObjectFormat,

    /// Metadata database storage configuration.
    pub database: DatabaseSpec,

    /// Object storage configuration for blobs above inlineThresholdBytes.
    pub blob_store: ObjectStoreSpec,

    /// In-process immutable object LRU cache configuration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_cache: Option<ObjectCacheSpec>,

    /// Server-held working copy limits and timeouts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspaces: Option<WorkspacesSpec>,

    /// Enables Bazel/bazel-build CAS mirroring integration (defaults to true).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bazel_enabled: Option<bool>,

    /// Asynchronous CAS blob mirroring configuration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bazel_cas: Option<BazelCasSpec>,

    /// Caller authentication configuration for actors and Kubernetes ServiceAccounts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<AuthSpec>,

    /// References the companion JjMeta resource in the same namespace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meta_service_ref: Option<LocalObjectReference>,
}

/// Observed state of `JjServer`.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct JjServerStatus {
    /// Number of jj-server pods currently ready.
    #[serde(default)]
    pub ready_replicas: i32,

    /// Latest SQL migration version applied to the database.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_version: Option<String>,

    /// In-cluster gRPC address serving workspaces and commit-store RPCs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,

    /// Reflects the `metadata.generation` most recently observed by the controller.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,

    /// Latest available observations of JjServer state (Ready, Progressing, Degraded).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<Condition>,
}
