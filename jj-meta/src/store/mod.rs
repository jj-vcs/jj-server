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

//! Provenance storage layer supporting PostgreSQL 17, Spanner PGAdapter,
//! and native Spanner Graph (`MetaProvenanceGraph`).

pub mod postgres;
pub mod spanner_graph;

use std::sync::Arc;
use std::time::Duration;

use deadpool_postgres::Pool;
use jjserver_proto::jjserver::v1::{
    AssociationType, ContextType, CreateAssociationRequest, EntityAssociation, EntityContext,
    EntityKind, GetCommitProvenanceRequest, GetCommitProvenanceResponse,
    RecordEntityContextRequest,
};
use rand::Rng as _;
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use crate::auth::CallerIdentity;
use crate::migrations;
use crate::payload::{self, PayloadStore};
use crate::store::postgres::PostgresStore;
use crate::store::spanner_graph::SpannerGraphStore;

/// Default entity retention window in days (60 days).
pub const DEFAULT_RETENTION_DAYS: i32 = 60;

/// Maximum number of retry attempts after an initial SQLSTATE 40001 / gRPC Aborted error.
pub const MAX_SERIALIZATION_RETRIES: usize = 24;

/// Configuration for [`Store`] table naming, retention defaults, and payload offloading.
#[derive(Clone, Debug)]
pub struct StoreConfig {
    pub table_prefix: String,
    pub retention_days: i32,
    pub inline_threshold_bytes: usize,
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self {
            table_prefix: migrations::DEFAULT_TABLE_PREFIX.to_string(),
            retention_days: DEFAULT_RETENTION_DAYS,
            inline_threshold_bytes: payload::DEFAULT_INLINE_THRESHOLD_BYTES,
        }
    }
}

enum StoreBackend {
    Postgres(PostgresStore),
    SpannerGraph(Arc<SpannerGraphStore>),
}

/// Unified provenance store dispatching to PostgreSQL / Spanner PGAdapter or
/// native Spanner Graph.
pub struct Store {
    backend: StoreBackend,
}

impl Store {
    /// Constructs a PostgreSQL / Spanner PGAdapter store, applying defaults when fields are unset.
    pub fn new_postgres(
        pool: Option<Pool>,
        payloads: Option<Arc<dyn PayloadStore>>,
        mut cfg: StoreConfig,
    ) -> Result<Self, String> {
        cfg.table_prefix = migrations::validate_table_prefix(&cfg.table_prefix)?;
        if cfg.retention_days <= 0 {
            cfg.retention_days = DEFAULT_RETENTION_DAYS;
        }
        if cfg.inline_threshold_bytes == 0 {
            cfg.inline_threshold_bytes = payload::DEFAULT_INLINE_THRESHOLD_BYTES;
        }
        Ok(Self {
            backend: StoreBackend::Postgres(PostgresStore::new(pool, payloads, cfg)),
        })
    }

    /// Constructs a Store backed by a native [`SpannerGraphStore`].
    pub fn new_spanner_graph(sg: Arc<SpannerGraphStore>) -> Self {
        Self {
            backend: StoreBackend::SpannerGraph(sg),
        }
    }

    /// Returns the underlying [`SpannerGraphStore`] when backed by Spanner Graph.
    pub fn spanner_graph(&self) -> Option<Arc<SpannerGraphStore>> {
        match &self.backend {
            StoreBackend::SpannerGraph(sg) => Some(sg.clone()),
            StoreBackend::Postgres(_) => None,
        }
    }

    /// Checks live backend readiness for `/readyz`.
    pub async fn ping(&self) -> Result<(), String> {
        match &self.backend {
            StoreBackend::Postgres(pg) => pg.ping().await,
            StoreBackend::SpannerGraph(sg) => sg.ping().await,
        }
    }

    pub async fn record_entity_context(
        &self,
        caller: Option<&CallerIdentity>,
        req: RecordEntityContextRequest,
    ) -> Result<EntityContext, tonic::Status> {
        match &self.backend {
            StoreBackend::Postgres(pg) => pg.record_entity_context(caller, req).await,
            StoreBackend::SpannerGraph(sg) => sg.record_entity_context(caller, req).await,
        }
    }

    pub async fn create_association(
        &self,
        req: CreateAssociationRequest,
    ) -> Result<EntityAssociation, tonic::Status> {
        match &self.backend {
            StoreBackend::Postgres(pg) => pg.create_association(req).await,
            StoreBackend::SpannerGraph(sg) => sg.create_association(req).await,
        }
    }

    pub async fn get_commit_provenance(
        &self,
        req: GetCommitProvenanceRequest,
    ) -> Result<GetCommitProvenanceResponse, tonic::Status> {
        match &self.backend {
            StoreBackend::Postgres(pg) => pg.get_commit_provenance(req).await,
            StoreBackend::SpannerGraph(sg) => sg.get_commit_provenance(req).await,
        }
    }
}

/// Maps `ContextType` bijectively to its canonical SQL string.
pub fn format_context_type(ct: ContextType) -> Result<&'static str, String> {
    match ct {
        ContextType::AgentPrompt => Ok("AGENT.PROMPT"),
        ContextType::AgentTrajectory => Ok("AGENT.TRAJECTORY"),
        ContextType::AgentModelReceipt => Ok("AGENT.MODEL_RECEIPT"),
        ContextType::VerifyTestResult => Ok("VERIFY.TEST_RESULT"),
        ContextType::Unspecified => Err(format!("unsupported context_type {ct:?}")),
    }
}

/// Parses a canonical SQL `context_type` string back to `ContextType`.
pub fn parse_context_type(s: &str) -> Result<ContextType, String> {
    match s {
        "AGENT.PROMPT" => Ok(ContextType::AgentPrompt),
        "AGENT.TRAJECTORY" => Ok(ContextType::AgentTrajectory),
        "AGENT.MODEL_RECEIPT" => Ok(ContextType::AgentModelReceipt),
        "VERIFY.TEST_RESULT" => Ok(ContextType::VerifyTestResult),
        _ => Err(format!("unknown SQL context_type {s:?}")),
    }
}

/// Maps `AssociationType` bijectively to its canonical SQL string.
pub fn format_association_type(at: AssociationType) -> Result<&'static str, String> {
    match at {
        AssociationType::AuthoredBy => Ok("AUTHORED_BY"),
        AssociationType::ExecutedBy => Ok("EXECUTED_BY"),
        AssociationType::MergedInto => Ok("MERGED_INTO"),
        AssociationType::Unspecified => Err(format!("unsupported association_type {at:?}")),
    }
}

/// Parses a canonical SQL `association_type` string back to `AssociationType`.
pub fn parse_association_type(s: &str) -> Result<AssociationType, String> {
    match s {
        "AUTHORED_BY" => Ok(AssociationType::AuthoredBy),
        "EXECUTED_BY" => Ok(AssociationType::ExecutedBy),
        "MERGED_INTO" => Ok(AssociationType::MergedInto),
        _ => Err(format!("unknown SQL association_type {s:?}")),
    }
}

/// Maps `EntityKind` bijectively to its canonical SQL string.
pub fn format_entity_kind(k: EntityKind) -> Result<&'static str, String> {
    match k {
        EntityKind::Commit => Ok("COMMIT"),
        EntityKind::Change => Ok("CHANGE"),
        EntityKind::Task => Ok("TASK"),
        EntityKind::Actor => Ok("ACTOR"),
        EntityKind::Unspecified => Ok("UNSPECIFIED"),
    }
}

/// Parses a canonical SQL `kind` string back to `EntityKind`.
pub fn parse_entity_kind(s: &str) -> Result<EntityKind, String> {
    match s {
        "COMMIT" => Ok(EntityKind::Commit),
        "CHANGE" => Ok(EntityKind::Change),
        "TASK" => Ok(EntityKind::Task),
        "ACTOR" => Ok(EntityKind::Actor),
        "UNSPECIFIED" | "" => Ok(EntityKind::Unspecified),
        _ => Err(format!("unknown SQL entity kind {s:?}")),
    }
}

/// Infers [`EntityKind`] from a canonical entity URI when unspecified.
pub fn infer_entity_kind(uri: &str) -> EntityKind {
    if uri.contains("/commits/") {
        EntityKind::Commit
    } else if uri.contains("/changes/") {
        EntityKind::Change
    } else if uri.starts_with("tasks/") {
        EntityKind::Task
    } else if uri.starts_with("actors/") || uri.starts_with("actor/") {
        EntityKind::Actor
    } else {
        EntityKind::Unspecified
    }
}

/// Infers `project_id` from `projects/<project_id>/...`.
pub fn infer_project_from_uri(uri: &str) -> String {
    if let Some(rest) = uri.strip_prefix("projects/") {
        if let Some(idx) = rest.find('/') {
            if idx > 0 {
                return rest[..idx].to_string();
            }
        }
    }
    String::new()
}

pub(crate) fn compute_content_sha256_hex(json: &str, payload: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(json.as_bytes());
    hasher.update(payload);
    hex::encode(hasher.finalize())
}

pub(crate) fn deterministic_context_id(entity_uri: &str, fingerprint: &str) -> String {
    let mut input = Vec::with_capacity(entity_uri.len() + 1 + fingerprint.len());
    input.extend_from_slice(entity_uri.as_bytes());
    input.push(0);
    input.extend_from_slice(fingerprint.as_bytes());
    Uuid::new_v5(&Uuid::NAMESPACE_URL, &input).to_string()
}

pub(crate) fn prefix_hex(s: &str, max_len: usize) -> &str {
    if s.len() <= max_len {
        s
    } else {
        &s[..max_len]
    }
}

/// Reports whether a PostgreSQL SQLSTATE code represents a retryable serialization
/// abort (`40001`) or deadlock (`40P01`).
pub fn is_retryable_sqlstate(code: &str) -> bool {
    matches!(code, "40001" | "40P01")
}

/// Reports whether a `tokio_postgres::Error` is eligible for transaction retry.
pub fn is_retryable_pg_error(err: &tokio_postgres::Error) -> bool {
    if err.code().is_some_and(|c| is_retryable_sqlstate(c.code())) {
        return true;
    }
    is_retryable_tx_message(&err.to_string())
}

/// Reports whether a `tonic::Status` represents a retryable transaction abort.
pub fn is_retryable_status(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::Aborted || is_retryable_tx_message(status.message())
}

/// Reports whether an error message signals a retryable serialization / Spanner abort.
pub fn is_retryable_tx_message(msg: &str) -> bool {
    msg.contains("SQLSTATE 40001")
        || msg.contains("Transaction was aborted")
        || msg.contains("ABORTED")
}

pub(crate) fn retry_backoff(attempt: usize) -> Duration {
    let shift = attempt.saturating_sub(1).min(6) as u32;
    let cap_ms = (10u64 << shift).min(150);
    let jitter_ms = rand::thread_rng().gen_range(0..=cap_ms);
    Duration::from_millis(5 + jitter_ms)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn enum_bijections_uri_inference_and_input_validation() {
        let ctx_cases = [
            (ContextType::AgentPrompt, "AGENT.PROMPT"),
            (ContextType::AgentTrajectory, "AGENT.TRAJECTORY"),
            (ContextType::AgentModelReceipt, "AGENT.MODEL_RECEIPT"),
            (ContextType::VerifyTestResult, "VERIFY.TEST_RESULT"),
        ];
        for (proto_val, sql_str) in ctx_cases {
            assert_eq!(format_context_type(proto_val).unwrap(), sql_str);
            assert_eq!(parse_context_type(sql_str).unwrap(), proto_val);
        }
        assert!(format_context_type(ContextType::Unspecified).is_err());

        let assoc_cases = [
            (AssociationType::AuthoredBy, "AUTHORED_BY"),
            (AssociationType::ExecutedBy, "EXECUTED_BY"),
            (AssociationType::MergedInto, "MERGED_INTO"),
        ];
        for (proto_val, sql_str) in assoc_cases {
            assert_eq!(format_association_type(proto_val).unwrap(), sql_str);
            assert_eq!(parse_association_type(sql_str).unwrap(), proto_val);
        }
        assert!(format_association_type(AssociationType::Unspecified).is_err());

        let kind_cases = [
            ("projects/demo/commits/abc123", EntityKind::Commit),
            ("projects/demo/changes/xyz789", EntityKind::Change),
            ("tasks/t-01", EntityKind::Task),
            ("actors/uid-01", EntityKind::Actor),
            ("actor/jj-server-agents/a1", EntityKind::Actor),
            ("other/unknown", EntityKind::Unspecified),
        ];
        for (uri, want) in kind_cases {
            assert_eq!(infer_entity_kind(uri), want);
            let sql_str = format_entity_kind(want).unwrap();
            assert_eq!(parse_entity_kind(sql_str).unwrap(), want);
        }

        assert!(is_retryable_sqlstate("40001"));
        assert!(is_retryable_sqlstate("40P01"));
        assert!(!is_retryable_sqlstate("23505"));
        assert!(is_retryable_status(&tonic::Status::aborted("rw conflict")));

        let st = Store::new_postgres(None, None, StoreConfig::default()).unwrap();
        let err = st
            .record_entity_context(None, RecordEntityContextRequest::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);

        let err = st
            .create_association(CreateAssociationRequest::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);

        let err = st
            .get_commit_provenance(GetCommitProvenanceRequest::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }
}
