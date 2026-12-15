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

use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Kubernetes API group for jj-server resources.
pub const GROUP: &str = "jjserver.io";

/// Kubernetes API version for v1alpha1 jj-server resources.
pub const VERSION: &str = "v1alpha1";

/// Condition type indicating the resource reconciled successfully and is ready to serve.
pub const CONDITION_TYPE_READY: &str = "Ready";

/// Condition type indicating a reconciliation or rollout is currently in progress.
pub const CONDITION_TYPE_PROGRESSING: &str = "Progressing";

/// Condition type indicating the resource encountered an error or degraded state.
pub const CONDITION_TYPE_DEGRADED: &str = "Degraded";

/// Selects the Git-compatible object hash algorithm for a project or server default.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
pub enum ObjectFormat {
    /// 20-byte SHA-1 Git-compatible object digests.
    #[default]
    #[serde(rename = "sha1")]
    Sha1,
    /// 32-byte SHA-256 Git-compatible object digests.
    #[serde(rename = "sha256")]
    Sha256,
}

impl ObjectFormat {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Sha1 => "sha1",
            Self::Sha256 => "sha256",
        }
    }
}

impl fmt::Display for ObjectFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Selects the metadata database backend used by jj-server services.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
pub enum DatabaseDriver {
    /// Stores metadata in a local SQLite database file.
    #[serde(rename = "sqlite")]
    Sqlite,
    /// Connects directly to PostgreSQL (for example CloudNativePG).
    #[default]
    #[serde(rename = "postgres")]
    Postgres,
    /// Connects to Spanner PostgreSQL dialect via PGAdapter.
    #[serde(rename = "spanner-postgres")]
    SpannerPostgres,
    /// Legacy alias for Spanner PostgreSQL dialect.
    #[serde(rename = "spanner-pg")]
    SpannerPg,
    /// Connects directly to Spanner GoogleSQL and ISO GQL over gRPC.
    #[serde(rename = "spanner-graph")]
    SpannerGraph,
}

impl DatabaseDriver {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Sqlite => "sqlite",
            Self::Postgres => "postgres",
            Self::SpannerPostgres => "spanner-postgres",
            Self::SpannerPg => "spanner-pg",
            Self::SpannerGraph => "spanner-graph",
        }
    }
}

impl fmt::Display for DatabaseDriver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Selects the blob or payload storage backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
pub enum ObjectStoreBackend {
    /// Stores objects on a local filesystem path.
    #[serde(rename = "local")]
    Local,
    /// Stores objects in a MinIO or S3-compatible bucket.
    #[default]
    #[serde(rename = "minio")]
    Minio,
    /// Stores objects in Google Cloud Storage via the JSON/REST API.
    #[serde(rename = "gcs")]
    Gcs,
}

impl ObjectStoreBackend {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Minio => "minio",
            Self::Gcs => "gcs",
        }
    }
}

impl fmt::Display for ObjectStoreBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Contains enough information to locate a referenced object inside the same namespace.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct LocalObjectReference {
    /// Name of the referent within the same namespace.
    pub name: String,
}

/// Selects a key of a Secret in the same namespace.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SecretKeySelector {
    /// Name of the Secret in the same namespace.
    pub name: String,
    /// Key of the Secret to select from.
    pub key: String,
}

/// Configures metadata database storage for JjServer or JjMeta.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DatabaseSpec {
    /// Selects the metadata database backend.
    #[serde(default)]
    pub driver: DatabaseDriver,

    /// References the Secret key holding the PostgreSQL connection URI.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dsn_secret_ref: Option<SecretKeySelector>,

    /// Sets the local database file path when driver is sqlite.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sqlite_path: Option<String>,

    /// Sets the Spanner gRPC endpoint when driver is spanner-graph.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spanner_endpoint: Option<String>,

    /// Sets the Spanner database resource path when driver is spanner-graph.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spanner_database: Option<String>,

    /// Overrides the Spanner Property Graph name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spanner_graph_name: Option<String>,

    /// Sets the SQL table prefix (for example "cc_" or "meta_").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table_prefix: Option<String>,

    /// Caps the SQL connection pool size per replica.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_conns: Option<i32>,
}

/// Configures object storage (local, minio, or gcs) for blobs or large provenance payloads.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ObjectStoreSpec {
    /// Selects the blob/payload store implementation (defaults to minio).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend: Option<ObjectStoreBackend>,

    /// HTTP(S) URL of the S3/MinIO endpoint or optional GCS API endpoint override.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,

    /// Target bucket name (required for minio and gcs).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bucket: Option<String>,

    /// Optional object key prefix prepended to all GCS objects when backend is gcs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gcs_prefix: Option<String>,

    /// Container filesystem directory used when backend is local.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_path: Option<String>,

    /// Maximum byte size stored inline in metadata storage before spilling to object storage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inline_threshold_bytes: Option<i64>,

    /// References the Secret holding S3/MinIO credentials or optional GCS service account JSON.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credentials_secret_ref: Option<LocalObjectReference>,
}

/// Deserializes an optional Kubernetes `Quantity` from a JSON/YAML string, integer, float, or null,
/// matching Kubernetes `x-kubernetes-int-or-string: true` and Go `resource.Quantity`.
pub fn deserialize_opt_quantity<'de, D>(deserializer: D) -> Result<Option<Quantity>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct OptQuantityVisitor;

    impl<'de> serde::de::Visitor<'de> for OptQuantityVisitor {
        type Value = Option<Quantity>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a Kubernetes Quantity string, number, or null")
        }

        fn visit_none<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D2>(self, deserializer: D2) -> Result<Self::Value, D2::Error>
        where
            D2: serde::Deserializer<'de>,
        {
            deserializer.deserialize_any(self)
        }

        fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
            Ok(Some(Quantity(v.to_string())))
        }

        fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
            Ok(Some(Quantity(v)))
        }

        fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> {
            Ok(Some(Quantity(v.to_string())))
        }

        fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
            Ok(Some(Quantity(v.to_string())))
        }

        fn visit_f64<E>(self, v: f64) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            if !v.is_finite() {
                return Err(E::custom("non-finite Quantity number"));
            }
            Ok(Some(Quantity(v.to_string())))
        }
    }

    deserializer.deserialize_any(OptQuantityVisitor)
}

/// Parses a Kubernetes `Quantity` (for example `"2Gi"`, `"64Mi"`, `"256Mi"`, `"1000"`, `"1.5G"`)
/// into a signed 64-bit integer byte count matching `resource.Quantity.Value()`.
pub fn parse_quantity_bytes(q: &Quantity) -> Result<i64, String> {
    let raw = q.0.trim();
    if raw.is_empty() {
        return Ok(0);
    }

    // Separate optional binary/decimal SI suffix from the numeric prefix.
    let (num_str, multiplier): (&str, f64) = if let Some(s) = raw.strip_suffix("Ki") {
        (s, 1024_f64)
    } else if let Some(s) = raw.strip_suffix("Mi") {
        (s, (1024_u64.pow(2)) as f64)
    } else if let Some(s) = raw.strip_suffix("Gi") {
        (s, (1024_u64.pow(3)) as f64)
    } else if let Some(s) = raw.strip_suffix("Ti") {
        (s, (1024_u64.pow(4)) as f64)
    } else if let Some(s) = raw.strip_suffix("Pi") {
        (s, (1024_u64.pow(5)) as f64)
    } else if let Some(s) = raw.strip_suffix("Ei") {
        (s, (1024_u64.pow(6)) as f64)
    } else if let Some(s) = raw.strip_suffix('k') {
        (s, 1e3)
    } else if let Some(s) = raw.strip_suffix('M') {
        (s, 1e6)
    } else if let Some(s) = raw.strip_suffix('G') {
        (s, 1e9)
    } else if let Some(s) = raw.strip_suffix('T') {
        (s, 1e12)
    } else if let Some(s) = raw.strip_suffix('P') {
        (s, 1e15)
    } else if let Some(s) = raw.strip_suffix('E') {
        (s, 1e18)
    } else if let Some(s) = raw.strip_suffix('m') {
        (s, 1e-3)
    } else if let Some(s) = raw.strip_suffix('u') {
        (s, 1e-6)
    } else if let Some(s) = raw.strip_suffix('n') {
        (s, 1e-9)
    } else {
        (raw, 1.0)
    };

    if num_str.is_empty() {
        return Err(format!(
            "invalid Kubernetes quantity {raw:?}: missing number"
        ));
    }

    // Fast exact integer path when no decimal point or exponent is present and multiplier >= 1.
    if !num_str.contains(['.', 'e', 'E']) && multiplier >= 1.0 {
        let base: i128 = num_str
            .parse()
            .map_err(|_| format!("invalid Kubernetes quantity {raw:?}"))?;
        let mult_int = multiplier as i128;
        let prod = base
            .checked_mul(mult_int)
            .ok_or_else(|| format!("Kubernetes quantity overflow: {raw:?}"))?;
        return i64::try_from(prod)
            .map_err(|_| format!("Kubernetes quantity out of i64 range: {raw:?}"));
    }

    let val: f64 = num_str
        .parse()
        .map_err(|_| format!("invalid Kubernetes quantity {raw:?}"))?;
    if !val.is_finite() {
        return Err(format!("non-finite Kubernetes quantity {raw:?}"));
    }
    let scaled = (val * multiplier).ceil();
    if scaled < i64::MIN as f64 || scaled > i64::MAX as f64 {
        return Err(format!("Kubernetes quantity out of i64 range: {raw:?}"));
    }
    Ok(scaled as i64)
}
