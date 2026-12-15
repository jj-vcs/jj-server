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

//! Native Spanner GoogleSQL + ISO GQL Property Graph (`MetaProvenanceGraph`)
//! provenance store over `google.spanner.v1` gRPC with multiplexed sessions.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine as _;
use chrono::{DateTime, SecondsFormat, Utc};
use jjserver_proto::jjserver::v1::{
    AssociationType, ContextType, CreateAssociationRequest, Entity, EntityAssociation,
    EntityContext, EntityKind, GetCommitProvenanceRequest, GetCommitProvenanceResponse,
    RecordEntityContextRequest,
};
use prost_types::{value, ListValue, Struct as ProtoStruct, Value as ProtoValue};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex as AsyncMutex;
use tonic::metadata::{Ascii, MetadataValue};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};

use crate::auth::{ensure_rustls_crypto_provider, CallerIdentity};
use crate::migrations;
use crate::payload::{self, PayloadStore};
use crate::spanner_proto::google::longrunning::operations_client::OperationsClient;
use crate::spanner_proto::google::longrunning::{operation, GetOperationRequest};
use crate::spanner_proto::google::spanner::admin::database::v1::database_admin_client::DatabaseAdminClient;
use crate::spanner_proto::google::spanner::admin::database::v1::UpdateDatabaseDdlRequest;
use crate::spanner_proto::google::spanner::v1::spanner_client::SpannerClient;
use crate::spanner_proto::google::spanner::v1::{
    commit_request, commit_response, transaction_options, transaction_selector, CommitRequest,
    CreateSessionRequest, ExecuteSqlRequest, MultiplexedSessionPrecommitToken, PartialResultSet,
    ResultSet, ResultSetMetadata, ResultSetStats, RollbackRequest, Session, TransactionOptions,
    TransactionSelector, Type, TypeCode,
};
use crate::store::{
    compute_content_sha256_hex, deterministic_context_id, format_association_type,
    format_context_type, format_entity_kind, infer_entity_kind, infer_project_from_uri,
    parse_association_type, parse_context_type, parse_entity_kind, prefix_hex, retry_backoff,
    DEFAULT_RETENTION_DAYS, MAX_SERIALIZATION_RETRIES,
};

/// Default Spanner Property Graph name for `jj-meta`.
pub const DEFAULT_SPANNER_GRAPH_NAME: &str = migrations::DEFAULT_SPANNER_GRAPH_NAME;

const MAX_PRECOMMIT_COMMIT_RETRIES: usize = 8;
const MAX_PROVENANCE_TRAVERSE_HOPS: usize = 8;
const DDL_POLL_INITIAL_DELAY: Duration = Duration::from_millis(100);
const DDL_POLL_MAX_DELAY: Duration = Duration::from_secs(2);
const SPANNER_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const SPANNER_GRPC_MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

/// Configuration for [`SpannerGraphStore`].
#[derive(Clone, Debug)]
pub struct SpannerGraphConfig {
    pub endpoint: String,
    pub database: String,
    pub graph_name: String,
    pub retention_days: i32,
    pub inline_threshold_bytes: usize,
}

impl Default for SpannerGraphConfig {
    fn default() -> Self {
        Self {
            endpoint: String::new(),
            database: String::new(),
            graph_name: DEFAULT_SPANNER_GRAPH_NAME.to_string(),
            retention_days: DEFAULT_RETENTION_DAYS,
            inline_threshold_bytes: payload::DEFAULT_INLINE_THRESHOLD_BYTES,
        }
    }
}

/// Live ISO GQL entity and edge counts served by `/graphz`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpannerGraphStats {
    pub graph_name: String,
    pub database: String,
    pub entities: i64,
    pub contexts: i64,
    pub has_context_edges: i64,
    pub associations: i64,
}

/// Normalizes a Spanner endpoint string (`http://host:port`, `https://host[:port]`,
/// `grpc://host:port`, `grpcs://host[:port]`, bare `host:port`, or gRPC resolver URI)
/// into `(target, use_tls)`.
pub fn normalize_spanner_endpoint(raw: &str) -> Result<(String, bool), String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("SPANNER_ENDPOINT is required".to_string());
    }
    if trimmed.starts_with("dns:///")
        || trimmed.starts_with("passthrough:///")
        || trimmed.starts_with("unix:")
    {
        return Ok((trimmed.to_string(), false));
    }
    if let Some((_, rest)) = trimmed.split_once("://") {
        if rest.is_empty() || rest.starts_with('/') {
            return Err(format!("SPANNER_ENDPOINT {raw:?} missing host"));
        }
        let parsed =
            url::Url::parse(trimmed).map_err(|e| format!("parse SPANNER_ENDPOINT {raw:?}: {e}"))?;
        let host = parsed
            .host_str()
            .filter(|h| !h.is_empty())
            .ok_or_else(|| format!("SPANNER_ENDPOINT {raw:?} missing host"))?;
        let host_port = match parsed.port() {
            Some(port) => format!("{host}:{port}"),
            None => host.to_string(),
        };
        match parsed.scheme().to_ascii_lowercase().as_str() {
            "http" | "grpc" => Ok((host_port, false)),
            "https" | "grpcs" => {
                let target = if parsed.port().is_some() {
                    host_port
                } else {
                    format!("{host}:443")
                };
                Ok((target, true))
            }
            scheme => Err(format!("unsupported SPANNER_ENDPOINT scheme {scheme:?}")),
        }
    } else {
        Ok((trimmed.to_string(), false))
    }
}

fn spanner_tonic_uri(raw: &str) -> Result<(String, bool), String> {
    let (target, use_tls) = normalize_spanner_endpoint(raw)?;
    let stripped = target
        .strip_prefix("dns:///")
        .or_else(|| target.strip_prefix("passthrough:///"))
        .unwrap_or(&target);
    let uri = if use_tls {
        format!("https://{stripped}")
    } else {
        format!("http://{stripped}")
    };
    Endpoint::from_shared(uri.clone())
        .map_err(|e| format!("invalid SPANNER_ENDPOINT {raw:?}: {e}"))?;
    Ok((uri, use_tls))
}

/// Validates a Spanner database resource path (for example
/// `instances/default/databases/jjserver` or `projects/<p>/instances/<i>/databases/<d>`).
pub fn validate_spanner_database(db: &str) -> Result<String, String> {
    let trimmed = db.trim();
    if trimmed.is_empty() {
        return Err("SPANNER_DATABASE is required".to_string());
    }
    if !trimmed.contains("/databases/") || trimmed.ends_with("/databases/") {
        return Err(format!(
            "invalid SPANNER_DATABASE {db:?}: must contain /databases/<name>"
        ));
    }
    Ok(trimmed.to_string())
}

fn normalize_config(mut cfg: SpannerGraphConfig) -> Result<SpannerGraphConfig, String> {
    cfg.database = validate_spanner_database(&cfg.database)?;
    cfg.graph_name = migrations::validate_graph_name(&cfg.graph_name)?;
    if cfg.retention_days <= 0 {
        cfg.retention_days = DEFAULT_RETENTION_DAYS;
    }
    if cfg.inline_threshold_bytes == 0 {
        cfg.inline_threshold_bytes = payload::DEFAULT_INLINE_THRESHOLD_BYTES;
    }
    Ok(cfg)
}

/// Native Spanner GoogleSQL + ISO GQL provenance store.
pub struct SpannerGraphStore {
    channel: Channel,
    payloads: Option<Arc<dyn PayloadStore>>,
    cfg: SpannerGraphConfig,
    session_mu: AsyncMutex<Option<String>>,
}

impl SpannerGraphStore {
    /// Connects lazily to `cfg.endpoint` and constructs a [`SpannerGraphStore`].
    pub fn connect(
        cfg: SpannerGraphConfig,
        payloads: Option<Arc<dyn PayloadStore>>,
    ) -> Result<Self, String> {
        let (uri, use_tls) = spanner_tonic_uri(&cfg.endpoint)?;
        let norm_cfg = normalize_config(cfg)?;
        let mut ep = Endpoint::from_shared(uri)
            .map_err(|e| format!("dial Spanner endpoint: {e}"))?
            .connect_timeout(SPANNER_CONNECT_TIMEOUT)
            .tcp_nodelay(true)
            .http2_keep_alive_interval(Duration::from_secs(30))
            .keep_alive_timeout(Duration::from_secs(10))
            .keep_alive_while_idle(true);

        if use_tls {
            ensure_rustls_crypto_provider();
            ep = ep
                .tls_config(ClientTlsConfig::new().with_enabled_roots())
                .map_err(|e| format!("configure Spanner TLS: {e}"))?;
        }

        let channel = ep.connect_lazy();
        Ok(Self {
            channel,
            payloads,
            cfg: norm_cfg,
            session_mu: AsyncMutex::new(None),
        })
    }

    /// Wraps an existing `tonic::transport::Channel` in a [`SpannerGraphStore`].
    pub fn from_channel(
        channel: Channel,
        payloads: Option<Arc<dyn PayloadStore>>,
        cfg: SpannerGraphConfig,
    ) -> Result<Self, String> {
        let norm_cfg = normalize_config(cfg)?;
        Ok(Self {
            channel,
            payloads,
            cfg: norm_cfg,
            session_mu: AsyncMutex::new(None),
        })
    }

    pub fn graph_name(&self) -> &str {
        &self.cfg.graph_name
    }

    pub fn database(&self) -> &str {
        &self.cfg.database
    }

    pub fn channel(&self) -> Channel {
        self.channel.clone()
    }

    fn spanner_stub(&self) -> SpannerClient<Channel> {
        SpannerClient::new(self.channel.clone())
            .max_decoding_message_size(SPANNER_GRPC_MAX_MESSAGE_BYTES)
            .max_encoding_message_size(SPANNER_GRPC_MAX_MESSAGE_BYTES)
    }

    fn admin_stub(&self) -> DatabaseAdminClient<Channel> {
        DatabaseAdminClient::new(self.channel.clone())
            .max_decoding_message_size(SPANNER_GRPC_MAX_MESSAGE_BYTES)
            .max_encoding_message_size(SPANNER_GRPC_MAX_MESSAGE_BYTES)
    }

    fn ops_stub(&self) -> OperationsClient<Channel> {
        OperationsClient::new(self.channel.clone())
            .max_decoding_message_size(SPANNER_GRPC_MAX_MESSAGE_BYTES)
            .max_encoding_message_size(SPANNER_GRPC_MAX_MESSAGE_BYTES)
    }

    fn tagged_request<T>(&self, msg: T) -> tonic::Request<T> {
        let mut req = tonic::Request::new(msg);
        if let Ok(val) = self.cfg.database.parse::<MetadataValue<Ascii>>() {
            req.metadata_mut()
                .insert("google-cloud-resource-prefix", val);
        }
        req
    }

    /// Idempotently applies the `MetaProvenanceGraph` DDL via `DatabaseAdmin.UpdateDatabaseDdl`
    /// and waits for the long-running operation to complete.
    pub async fn apply_ddl(&self) -> Result<(), String> {
        let stmts = migrations::spanner_graph_statements(&self.cfg.graph_name)?;
        let mut admin = self.admin_stub();
        let req = self.tagged_request(UpdateDatabaseDdlRequest {
            database: self.cfg.database.clone(),
            statements: stmts,
            ..Default::default()
        });
        let op = admin
            .update_database_ddl(req)
            .await
            .map_err(|s| format!("update Spanner Graph DDL: {s}"))?
            .into_inner();
        self.wait_for_operation(op).await
    }

    async fn wait_for_operation(
        &self,
        mut op: crate::spanner_proto::google::longrunning::Operation,
    ) -> Result<(), String> {
        let mut delay = DDL_POLL_INITIAL_DELAY;
        let mut ops = self.ops_stub();
        loop {
            if op.done {
                if let Some(operation::Result::Error(st)) = op.result {
                    return Err(format!(
                        "Spanner DDL failed (code {}): {}",
                        st.code, st.message
                    ));
                }
                return Ok(());
            }
            if op.name.is_empty() {
                return Err("Spanner pending DDL operation missing operation name".to_string());
            }
            tokio::time::sleep(delay).await;
            let req = self.tagged_request(GetOperationRequest {
                name: op.name.clone(),
            });
            op = ops
                .get_operation(req)
                .await
                .map_err(|s| format!("poll Spanner DDL operation {:?}: {s}", op.name))?
                .into_inner();
            delay = (delay * 2).min(DDL_POLL_MAX_DELAY);
        }
    }

    /// Verifies Spanner connectivity by executing `SELECT 1` on a multiplexed session.
    pub async fn ping(&self) -> Result<(), String> {
        self.execute_read_once("SELECT 1", ParamMap::new(), single_use_strong())
            .await
            .map(|_| ())
            .map_err(|s| {
                format!(
                    "ping Spanner database {:?}: {}",
                    self.cfg.database,
                    s.message()
                )
            })
    }

    pub async fn record_entity_context(
        &self,
        caller: Option<&CallerIdentity>,
        req: RecordEntityContextRequest,
    ) -> Result<EntityContext, tonic::Status> {
        let Some(in_ctx) = req.context else {
            return Err(tonic::Status::invalid_argument("context is required"));
        };
        let entity_uri = in_ctx.entity_uri.trim().to_string();
        if entity_uri.is_empty() {
            return Err(tonic::Status::invalid_argument(
                "context.entity_uri is required",
            ));
        }
        let context_type_enum =
            ContextType::try_from(in_ctx.context_type).unwrap_or(ContextType::Unspecified);
        let context_type_str = format_context_type(context_type_enum)
            .map_err(|_| tonic::Status::invalid_argument("context.context_type is required"))?;
        if req.retention_days < 0 {
            return Err(tonic::Status::invalid_argument(
                "retention_days must be >= 0",
            ));
        }

        let mut explicit_kind = EntityKind::try_from(req.entity_kind)
            .map_err(|_| tonic::Status::invalid_argument("invalid entity_kind"))?;
        if explicit_kind == EntityKind::Unspecified {
            explicit_kind = infer_entity_kind(&entity_uri);
        }
        let entity_kind_str = format_entity_kind(explicit_kind)
            .map_err(|e| tonic::Status::invalid_argument(format!("invalid entity_kind: {e}")))?;

        let mut project_id = in_ctx.project_id.trim().to_string();
        if project_id.is_empty() {
            project_id = infer_project_from_uri(&entity_uri);
        }
        let repo_id = in_ctx.repo_id.trim().to_string();

        let mut actor_sub = in_ctx.actor_sub.trim().to_string();
        let mut actor_uid = in_ctx.actor_uid.trim().to_string();
        if let Some(c) = caller {
            actor_sub = c.subject.clone();
            if !c.actor_uid.is_empty() {
                actor_uid = c.actor_uid.clone();
            }
        }

        let content_sha256 = compute_content_sha256_hex(&in_ctx.json, &in_ctx.payload);
        let fingerprint = {
            let trimmed = in_ctx.fingerprint.trim();
            if trimmed.is_empty() {
                content_sha256.clone()
            } else {
                trimmed.to_string()
            }
        };

        let context_id = {
            let trimmed = in_ctx.context_id.trim();
            if trimmed.is_empty() {
                deterministic_context_id(&entity_uri, &fingerprint)
            } else {
                trimmed.to_string()
            }
        };

        let use_commit_timestamp = in_ctx.created_at_unix_ms <= 0;
        let created_at = if use_commit_timestamp {
            Utc::now()
        } else {
            DateTime::<Utc>::from_timestamp_millis(in_ctx.created_at_unix_ms)
                .unwrap_or_else(Utc::now)
        };

        let raw_payload = in_ctx.payload;
        let (inline_payload, payload_uri_opt): (Option<Vec<u8>>, Option<String>) =
            if raw_payload.len() > self.cfg.inline_threshold_bytes {
                let Some(ref payloads) = self.payloads else {
                    return Err(tonic::Status::internal(
                        "payload store is required for payloads exceeding inlineThresholdBytes",
                    ));
                };
                let key = format!("contexts/{context_id}/{}.bin", prefix_hex(&fingerprint, 16));
                payloads.put(&key, &raw_payload).await.map_err(|e| {
                    tonic::Status::internal(format!("offload context payload: {e}"))
                })?;
                (None, Some(key))
            } else {
                let inline = if raw_payload.is_empty() {
                    None
                } else {
                    Some(raw_payload)
                };
                let existing_key = in_ctx.payload_key.trim();
                let key_opt = if inline.is_none() && !existing_key.is_empty() {
                    Some(existing_key.to_string())
                } else {
                    None
                };
                (inline, key_opt)
            };

        let explicit_retention = req.retention_days;
        let effective_retention = if explicit_retention > 0 {
            explicit_retention
        } else {
            self.cfg.retention_days
        };

        let mut prev_aborted_tx_id: Option<Vec<u8>> = None;
        let mut refreshed_session = false;
        let mut last_err = tonic::Status::aborted("record entity context aborted");

        for attempt in 0..=MAX_SERIALIZATION_RETRIES {
            if attempt > 0 {
                tokio::time::sleep(retry_backoff(attempt)).await;
            }
            let session_name = self.ensure_session().await?;
            let mut tx = SpannerRwTx::new(session_name.clone(), prev_aborted_tx_id.clone());

            let step_res: Result<(EntityContext, bool), tonic::Status> = async {
                self.upsert_entity_tx(
                    &mut tx,
                    &entity_uri,
                    entity_kind_str,
                    &project_id,
                    effective_retention,
                    explicit_retention > 0,
                    use_commit_timestamp,
                    created_at,
                )
                .await?;

                if let Some(existing) = self
                    .find_context_by_fingerprint_tx(&mut tx, &entity_uri, &fingerprint)
                    .await?
                {
                    return Ok((existing, false));
                }
                if let Some(existing_by_id) = self
                    .find_context_by_id_tx(&mut tx, &entity_uri, &context_id)
                    .await?
                {
                    return Ok((existing_by_id, false));
                }

                let mut params = ParamMap::new()
                    .with_string("entity_uri", &entity_uri)
                    .with_string("context_id", &context_id)
                    .with_string("context_type", context_type_str)
                    .with_string("json", &in_ctx.json)
                    .with_opt_string("payload_uri", payload_uri_opt.as_deref())
                    .with_opt_bytes("inline_payload", inline_payload.as_deref())
                    .with_string("fingerprint", &fingerprint)
                    .with_string("sha256", &content_sha256)
                    .with_string("project_id", &project_id)
                    .with_string("repo_id", &repo_id)
                    .with_string("actor_sub", &actor_sub)
                    .with_string("actor_uid", &actor_uid);

                let insert_sql = if use_commit_timestamp {
                    "INSERT INTO MetaContexts (
  entity_uri, context_id, context_type, json,
  payload_uri, inline_payload, fingerprint, sha256,
  project_id, repo_id, actor_sub, actor_uid, created_at
) VALUES (
  @entity_uri, @context_id, @context_type, @json,
  @payload_uri, @inline_payload, @fingerprint, @sha256,
  @project_id, @repo_id, @actor_sub, @actor_uid, PENDING_COMMIT_TIMESTAMP()
)"
                } else {
                    params = params.with_timestamp("created_at", created_at);
                    "INSERT INTO MetaContexts (
  entity_uri, context_id, context_type, json,
  payload_uri, inline_payload, fingerprint, sha256,
  project_id, repo_id, actor_sub, actor_uid, created_at
) VALUES (
  @entity_uri, @context_id, @context_type, @json,
  @payload_uri, @inline_payload, @fingerprint, @sha256,
  @project_id, @repo_id, @actor_sub, @actor_uid, @created_at
)"
                };

                self.exec_dml_tx(&mut tx, insert_sql, params).await?;

                let ec = EntityContext {
                    entity_uri: entity_uri.clone(),
                    context_id: context_id.clone(),
                    context_type: context_type_enum as i32,
                    json: in_ctx.json.clone(),
                    payload: inline_payload.clone().unwrap_or_default(),
                    payload_key: payload_uri_opt.clone().unwrap_or_default(),
                    fingerprint: fingerprint.clone(),
                    project_id: project_id.clone(),
                    repo_id: repo_id.clone(),
                    actor_sub: actor_sub.clone(),
                    actor_uid: actor_uid.clone(),
                    created_at_unix_ms: created_at.timestamp_millis(),
                };
                Ok((ec, true))
            }
            .await;

            match step_res {
                Ok((mut stored, inserted_new)) => {
                    if tx.tx_id.is_some() {
                        match self.commit_with_precommit_retry(&mut tx).await {
                            Ok(commit_ts_ms) => {
                                if inserted_new && use_commit_timestamp {
                                    if let Some(ms) = commit_ts_ms {
                                        stored.created_at_unix_ms = ms;
                                    }
                                }
                                return Ok(stored);
                            }
                            Err(commit_err) => {
                                if !refreshed_session && is_session_not_found(&commit_err) {
                                    self.invalidate_session(&session_name).await;
                                    refreshed_session = true;
                                    continue;
                                }
                                if commit_err.code() == tonic::Code::Aborted
                                    && attempt < MAX_SERIALIZATION_RETRIES
                                {
                                    prev_aborted_tx_id = tx.tx_id.clone();
                                    last_err = commit_err;
                                    continue;
                                }
                                return Err(commit_err);
                            }
                        }
                    }
                    return Ok(stored);
                }
                Err(fn_err) => {
                    self.rollback_tx(&tx).await;
                    if !refreshed_session && is_session_not_found(&fn_err) {
                        self.invalidate_session(&session_name).await;
                        refreshed_session = true;
                        continue;
                    }
                    if fn_err.code() == tonic::Code::Aborted && attempt < MAX_SERIALIZATION_RETRIES
                    {
                        prev_aborted_tx_id = tx.tx_id.clone();
                        last_err = fn_err;
                        continue;
                    }
                    return Err(fn_err);
                }
            }
        }
        Err(last_err)
    }

    pub async fn create_association(
        &self,
        req: CreateAssociationRequest,
    ) -> Result<EntityAssociation, tonic::Status> {
        let Some(in_assoc) = req.association else {
            return Err(tonic::Status::invalid_argument("association is required"));
        };
        let src = in_assoc.source_uri.trim().to_string();
        let dst = in_assoc.target_uri.trim().to_string();
        if src.is_empty() || dst.is_empty() {
            return Err(tonic::Status::invalid_argument(
                "association.source_uri and association.target_uri are required",
            ));
        }
        if src == dst {
            return Err(tonic::Status::invalid_argument(
                "association.source_uri and association.target_uri must differ",
            ));
        }
        let assoc_type_enum = AssociationType::try_from(in_assoc.association_type)
            .unwrap_or(AssociationType::Unspecified);
        let assoc_type_str = format_association_type(assoc_type_enum).map_err(|_| {
            tonic::Status::invalid_argument("association.association_type is required")
        })?;

        let mut src_kind = EntityKind::try_from(req.source_kind)
            .map_err(|_| tonic::Status::invalid_argument("invalid source_kind"))?;
        if src_kind == EntityKind::Unspecified {
            src_kind = infer_entity_kind(&src);
        }
        let src_kind_str = format_entity_kind(src_kind)
            .map_err(|e| tonic::Status::invalid_argument(format!("invalid source_kind: {e}")))?;

        let mut dst_kind = EntityKind::try_from(req.target_kind)
            .map_err(|_| tonic::Status::invalid_argument("invalid target_kind"))?;
        if dst_kind == EntityKind::Unspecified {
            dst_kind = infer_entity_kind(&dst);
        }
        let dst_kind_str = format_entity_kind(dst_kind)
            .map_err(|e| tonic::Status::invalid_argument(format!("invalid target_kind: {e}")))?;

        let req_project_id = req.project_id.trim();
        let src_project_id = if !req_project_id.is_empty() {
            req_project_id.to_string()
        } else {
            infer_project_from_uri(&src)
        };
        let dst_project_id = if !req_project_id.is_empty() {
            req_project_id.to_string()
        } else {
            infer_project_from_uri(&dst)
        };

        let use_commit_timestamp = in_assoc.created_at_unix_ms <= 0;
        let created_at = if use_commit_timestamp {
            Utc::now()
        } else {
            DateTime::<Utc>::from_timestamp_millis(in_assoc.created_at_unix_ms)
                .unwrap_or_else(Utc::now)
        };

        let mut prev_aborted_tx_id: Option<Vec<u8>> = None;
        let mut refreshed_session = false;
        let mut last_err = tonic::Status::aborted("create association aborted");

        for attempt in 0..=MAX_SERIALIZATION_RETRIES {
            if attempt > 0 {
                tokio::time::sleep(retry_backoff(attempt)).await;
            }
            let session_name = self.ensure_session().await?;
            let mut tx = SpannerRwTx::new(session_name.clone(), prev_aborted_tx_id.clone());

            let step_res: Result<(EntityAssociation, bool), tonic::Status> = async {
                if src < dst {
                    self.upsert_entity_tx(
                        &mut tx,
                        &src,
                        src_kind_str,
                        &src_project_id,
                        self.cfg.retention_days,
                        false,
                        use_commit_timestamp,
                        created_at,
                    )
                    .await?;
                    self.upsert_entity_tx(
                        &mut tx,
                        &dst,
                        dst_kind_str,
                        &dst_project_id,
                        self.cfg.retention_days,
                        false,
                        use_commit_timestamp,
                        created_at,
                    )
                    .await?;
                } else {
                    self.upsert_entity_tx(
                        &mut tx,
                        &dst,
                        dst_kind_str,
                        &dst_project_id,
                        self.cfg.retention_days,
                        false,
                        use_commit_timestamp,
                        created_at,
                    )
                    .await?;
                    self.upsert_entity_tx(
                        &mut tx,
                        &src,
                        src_kind_str,
                        &src_project_id,
                        self.cfg.retention_days,
                        false,
                        use_commit_timestamp,
                        created_at,
                    )
                    .await?;
                }

                let lookup_params = ParamMap::new()
                    .with_string("src", &src)
                    .with_string("dst", &dst)
                    .with_string("assoc_type", assoc_type_str);
                let select_sql = "SELECT created_at
FROM MetaAssociations
WHERE src_entity_uri = @src AND dst_entity_uri = @dst AND association_type = @assoc_type";
                let rs = self.query_tx(&mut tx, select_sql, lookup_params).await?;

                let (effective_ms, inserted_new) = if let Some(first_row) = rs.rows.first() {
                    let val = first_row.values.first().ok_or_else(|| {
                        tonic::Status::internal("unexpected MetaAssociations lookup width 0")
                    })?;
                    let ts = decode_spanner_timestamp(val).map_err(tonic::Status::internal)?;
                    (ts.timestamp_millis(), false)
                } else {
                    let mut insert_params = ParamMap::new()
                        .with_string("src", &src)
                        .with_string("dst", &dst)
                        .with_string("assoc_type", assoc_type_str)
                        .with_opt_string("metadata", None);
                    let insert_sql = if use_commit_timestamp {
                        "INSERT INTO MetaAssociations (
  src_entity_uri, dst_entity_uri, association_type, metadata, created_at
) VALUES (@src, @dst, @assoc_type, @metadata, PENDING_COMMIT_TIMESTAMP())"
                    } else {
                        insert_params = insert_params.with_timestamp("created_at", created_at);
                        "INSERT INTO MetaAssociations (
  src_entity_uri, dst_entity_uri, association_type, metadata, created_at
) VALUES (@src, @dst, @assoc_type, @metadata, @created_at)"
                    };
                    self.exec_dml_tx(&mut tx, insert_sql, insert_params).await?;
                    (created_at.timestamp_millis(), true)
                };

                Ok((
                    EntityAssociation {
                        source_uri: src.clone(),
                        target_uri: dst.clone(),
                        association_type: assoc_type_enum as i32,
                        created_at_unix_ms: effective_ms,
                    },
                    inserted_new,
                ))
            }
            .await;

            match step_res {
                Ok((mut stored, inserted_new)) => {
                    if tx.tx_id.is_some() {
                        match self.commit_with_precommit_retry(&mut tx).await {
                            Ok(commit_ts_ms) => {
                                if inserted_new && use_commit_timestamp {
                                    if let Some(ms) = commit_ts_ms {
                                        stored.created_at_unix_ms = ms;
                                    }
                                }
                                return Ok(stored);
                            }
                            Err(commit_err) => {
                                if !refreshed_session && is_session_not_found(&commit_err) {
                                    self.invalidate_session(&session_name).await;
                                    refreshed_session = true;
                                    continue;
                                }
                                if commit_err.code() == tonic::Code::Aborted
                                    && attempt < MAX_SERIALIZATION_RETRIES
                                {
                                    prev_aborted_tx_id = tx.tx_id.clone();
                                    last_err = commit_err;
                                    continue;
                                }
                                return Err(commit_err);
                            }
                        }
                    }
                    return Ok(stored);
                }
                Err(fn_err) => {
                    self.rollback_tx(&tx).await;
                    if !refreshed_session && is_session_not_found(&fn_err) {
                        self.invalidate_session(&session_name).await;
                        refreshed_session = true;
                        continue;
                    }
                    if fn_err.code() == tonic::Code::Aborted && attempt < MAX_SERIALIZATION_RETRIES
                    {
                        prev_aborted_tx_id = tx.tx_id.clone();
                        last_err = fn_err;
                        continue;
                    }
                    return Err(fn_err);
                }
            }
        }
        Err(last_err)
    }

    pub async fn get_commit_provenance(
        &self,
        req: GetCommitProvenanceRequest,
    ) -> Result<GetCommitProvenanceResponse, tonic::Status> {
        let project_id = req.project_id.trim();
        let commit_id = req.commit_id.trim();
        if project_id.is_empty() || commit_id.is_empty() {
            return Err(tonic::Status::invalid_argument(
                "project_id and commit_id are required",
            ));
        }

        let root_uri = format!("projects/{project_id}/commits/{commit_id}");

        let entity_rs = self
            .execute_read_once(
                &self.build_provenance_entities_gql(),
                ParamMap::new().with_string("uri", &root_uri),
                begin_read_only_strong(),
            )
            .await?;

        let entities = decode_entity_rows(&entity_rs.rows)
            .map_err(|e| tonic::Status::internal(format!("decode provenance entities: {e}")))?;
        if entities.is_empty() {
            return Ok(GetCommitProvenanceResponse {
                entity_uri: root_uri,
                ..Default::default()
            });
        }

        let snapshot_sel = entity_rs
            .metadata
            .as_ref()
            .and_then(|m| m.transaction.as_ref())
            .filter(|t| !t.id.is_empty())
            .map(|t| TransactionSelector {
                selector: Some(transaction_selector::Selector::Id(t.id.clone())),
            })
            .unwrap_or_else(single_use_strong);

        let sorted_uris: Vec<String> = entities.iter().map(|e| e.entity_uri.clone()).collect();

        let ctx_rs = self
            .execute_read_once(
                &self.build_contexts_for_entities_gql(),
                ParamMap::new().with_string_array("uris", &sorted_uris),
                snapshot_sel.clone(),
            )
            .await?;
        let mut contexts = decode_context_rows(&ctx_rs.rows)
            .map_err(|e| tonic::Status::internal(format!("decode provenance contexts: {e}")))?;
        if req.include_payloads {
            self.hydrate_offloaded_payloads(&mut contexts)
                .await
                .map_err(|e| tonic::Status::internal(format!("load offloaded payloads: {e}")))?;
        }

        let assoc_rs = self
            .execute_read_once(
                &self.build_subgraph_associations_gql(),
                ParamMap::new().with_string_array("uris", &sorted_uris),
                snapshot_sel,
            )
            .await?;
        let associations = decode_association_rows(&assoc_rs.rows)
            .map_err(|e| tonic::Status::internal(format!("decode provenance associations: {e}")))?;

        Ok(GetCommitProvenanceResponse {
            entity_uri: root_uri,
            entities,
            contexts,
            associations,
        })
    }

    /// Executes a directed multi-hop ISO GQL traversal for `1..=max_hops` (clamped to `[1, 8]`).
    pub async fn traverse_provenance(
        &self,
        entity_uri: &str,
        max_hops: usize,
    ) -> Result<Vec<Entity>, tonic::Status> {
        let uri = entity_uri.trim();
        if uri.is_empty() {
            return Err(tonic::Status::invalid_argument("entity_uri is required"));
        }
        let hops = if max_hops == 0 {
            MAX_PROVENANCE_TRAVERSE_HOPS
        } else {
            max_hops.min(MAX_PROVENANCE_TRAVERSE_HOPS)
        };
        let rs = self
            .execute_read_once(
                &self.build_directed_traversal_gql(hops),
                ParamMap::new().with_string("uri", uri),
                single_use_strong(),
            )
            .await?;
        decode_entity_rows(&rs.rows)
            .map_err(|e| tonic::Status::internal(format!("decode traversed entities: {e}")))
    }

    /// Executes an ISO GQL `HAS_CONTEXT` edge traversal for `entity_uri`.
    pub async fn list_entity_contexts(
        &self,
        entity_uri: &str,
        include_payloads: bool,
    ) -> Result<Vec<EntityContext>, tonic::Status> {
        let uri = entity_uri.trim();
        if uri.is_empty() {
            return Err(tonic::Status::invalid_argument("entity_uri is required"));
        }
        let rs = self
            .execute_read_once(
                &self.build_entity_contexts_gql(),
                ParamMap::new().with_string("uri", uri),
                single_use_strong(),
            )
            .await?;
        let mut contexts = decode_context_rows(&rs.rows)
            .map_err(|e| tonic::Status::internal(format!("decode entity contexts: {e}")))?;
        if include_payloads {
            self.hydrate_offloaded_payloads(&mut contexts)
                .await
                .map_err(|e| tonic::Status::internal(format!("load offloaded payloads: {e}")))?;
        }
        Ok(contexts)
    }

    /// Executes an ISO GQL query returning all `ASSOCIATED_WITH` edges incident to `entity_uri`.
    pub async fn list_associations(
        &self,
        entity_uri: &str,
    ) -> Result<Vec<EntityAssociation>, tonic::Status> {
        let uri = entity_uri.trim();
        if uri.is_empty() {
            return Err(tonic::Status::invalid_argument("entity_uri is required"));
        }
        let rs = self
            .execute_read_once(
                &self.build_incident_associations_gql(),
                ParamMap::new().with_string("uri", uri),
                single_use_strong(),
            )
            .await?;
        decode_association_rows(&rs.rows)
            .map_err(|e| tonic::Status::internal(format!("decode associations: {e}")))
    }

    /// Executes live ISO GQL count queries over `MetaProvenanceGraph` for `/graphz`.
    pub async fn graph_stats(&self) -> Result<SpannerGraphStats, String> {
        let mut stats = SpannerGraphStats {
            graph_name: self.cfg.graph_name.clone(),
            database: self.cfg.database.clone(),
            ..Default::default()
        };
        let queries = [
            format!(
                "GRAPH {} MATCH (e:Entity) RETURN COUNT(e) AS c",
                self.cfg.graph_name
            ),
            format!(
                "GRAPH {} MATCH (c:Context) RETURN COUNT(c) AS c",
                self.cfg.graph_name
            ),
            format!(
                "GRAPH {} MATCH -[:HAS_CONTEXT]-> RETURN COUNT(*) AS c",
                self.cfg.graph_name
            ),
            format!(
                "GRAPH {} MATCH -[a:ASSOCIATED_WITH]-> RETURN COUNT(a) AS c",
                self.cfg.graph_name
            ),
        ];
        let mut counts = [0i64; 4];
        for (idx, sql) in queries.iter().enumerate() {
            let rs = self
                .execute_read_once(sql, ParamMap::new(), single_use_strong())
                .await
                .map_err(|s| format!("query graph stats ({sql}): {}", s.message()))?;
            if let Some(val) = rs.rows.first().and_then(|r| r.values.first()) {
                counts[idx] = decode_spanner_i64(val)
                    .map_err(|e| format!("decode graph stats count: {e}"))?;
            }
        }
        stats.entities = counts[0];
        stats.contexts = counts[1];
        stats.has_context_edges = counts[2];
        stats.associations = counts[3];
        Ok(stats)
    }

    // ISO GQL query builders.

    pub(crate) fn build_provenance_entities_gql(&self) -> String {
        format!(
            "GRAPH {}
MATCH (root:Entity {{entity_uri: @uri}})-[:ASSOCIATED_WITH]-{{0,2}}(target:Entity)
RETURN DISTINCT
  target.entity_uri AS entity_uri,
  target.entity_kind AS entity_kind,
  target.project_id AS project_id,
  target.retention_days AS retention_days,
  target.created_at AS created_at
ORDER BY entity_uri ASC",
            self.cfg.graph_name
        )
    }

    pub(crate) fn build_directed_traversal_gql(&self, max_hops: usize) -> String {
        format!(
            "GRAPH {}
MATCH (e:Entity {{entity_uri: @uri}})-[a:ASSOCIATED_WITH]->{{1,{max_hops}}}(target:Entity)
RETURN DISTINCT
  target.entity_uri AS entity_uri,
  target.entity_kind AS entity_kind,
  target.project_id AS project_id,
  target.retention_days AS retention_days,
  target.created_at AS created_at
ORDER BY entity_uri ASC",
            self.cfg.graph_name
        )
    }

    pub(crate) fn build_contexts_for_entities_gql(&self) -> String {
        format!(
            "GRAPH {}
MATCH (e:Entity)-[:HAS_CONTEXT]->(c:Context)
WHERE e.entity_uri IN UNNEST(@uris)
RETURN
  c.entity_uri AS entity_uri,
  c.context_id AS context_id,
  c.context_type AS context_type,
  c.json AS json,
  c.inline_payload AS inline_payload,
  c.payload_uri AS payload_uri,
  c.fingerprint AS fingerprint,
  c.project_id AS project_id,
  c.repo_id AS repo_id,
  c.actor_sub AS actor_sub,
  c.actor_uid AS actor_uid,
  c.created_at AS created_at
ORDER BY created_at ASC, entity_uri ASC, context_id ASC",
            self.cfg.graph_name
        )
    }

    pub(crate) fn build_entity_contexts_gql(&self) -> String {
        format!(
            "GRAPH {}
MATCH (e:Entity {{entity_uri: @uri}})-[:HAS_CONTEXT]->(c:Context)
RETURN
  c.entity_uri AS entity_uri,
  c.context_id AS context_id,
  c.context_type AS context_type,
  c.json AS json,
  c.inline_payload AS inline_payload,
  c.payload_uri AS payload_uri,
  c.fingerprint AS fingerprint,
  c.project_id AS project_id,
  c.repo_id AS repo_id,
  c.actor_sub AS actor_sub,
  c.actor_uid AS actor_uid,
  c.created_at AS created_at
ORDER BY created_at ASC, context_id ASC",
            self.cfg.graph_name
        )
    }

    pub(crate) fn build_subgraph_associations_gql(&self) -> String {
        format!(
            "GRAPH {}
MATCH (src:Entity)-[a:ASSOCIATED_WITH]->(dst:Entity)
WHERE src.entity_uri IN UNNEST(@uris) AND dst.entity_uri IN UNNEST(@uris)
RETURN
  a.src_entity_uri AS src_entity_uri,
  a.dst_entity_uri AS dst_entity_uri,
  a.association_type AS association_type,
  a.created_at AS created_at
ORDER BY created_at ASC, src_entity_uri ASC, dst_entity_uri ASC, association_type ASC",
            self.cfg.graph_name
        )
    }

    pub(crate) fn build_incident_associations_gql(&self) -> String {
        format!(
            "GRAPH {}
MATCH (src:Entity)-[a:ASSOCIATED_WITH]->(dst:Entity)
WHERE src.entity_uri = @uri OR dst.entity_uri = @uri
RETURN
  a.src_entity_uri AS src_entity_uri,
  a.dst_entity_uri AS dst_entity_uri,
  a.association_type AS association_type,
  a.created_at AS created_at
ORDER BY created_at ASC, src_entity_uri ASC, dst_entity_uri ASC, association_type ASC",
            self.cfg.graph_name
        )
    }

    // Internal session, transaction, and query helpers.

    async fn ensure_session(&self) -> Result<String, tonic::Status> {
        let mut guard = self.session_mu.lock().await;
        if let Some(ref name) = *guard {
            return Ok(name.clone());
        }
        let mut stub = self.spanner_stub();
        let req = self.tagged_request(CreateSessionRequest {
            database: self.cfg.database.clone(),
            session: Some(Session {
                multiplexed: true,
                ..Default::default()
            }),
        });
        let sess = stub.create_session(req).await?.into_inner();
        if sess.name.is_empty() {
            return Err(tonic::Status::internal(
                "Spanner CreateSession returned empty session name",
            ));
        }
        *guard = Some(sess.name.clone());
        Ok(sess.name)
    }

    async fn invalidate_session(&self, stale: &str) {
        let mut guard = self.session_mu.lock().await;
        if guard.as_deref() == Some(stale) {
            *guard = None;
        }
    }

    async fn execute_streaming_sql(
        &self,
        req: ExecuteSqlRequest,
    ) -> Result<ResultSet, tonic::Status> {
        let mut stub = self.spanner_stub();
        let mut stream = stub
            .execute_streaming_sql(self.tagged_request(req))
            .await?
            .into_inner();
        let mut assembler = StreamingResultAssembler::new();
        while let Some(part) = stream.message().await? {
            assembler.push(part).map_err(tonic::Status::internal)?;
        }
        assembler.finish().map_err(tonic::Status::internal)
    }

    async fn execute_read_once(
        &self,
        sql: &str,
        params: ParamMap,
        tx_sel: TransactionSelector,
    ) -> Result<ResultSet, tonic::Status> {
        let (param_struct, param_types) = params.into_proto();
        for attempt in 0..2 {
            let session_name = self.ensure_session().await?;
            let req = ExecuteSqlRequest {
                session: session_name.clone(),
                transaction: Some(tx_sel.clone()),
                sql: sql.to_string(),
                params: param_struct.clone(),
                param_types: param_types.clone(),
                ..Default::default()
            };
            match self.execute_streaming_sql(req).await {
                Ok(rs) => return Ok(rs),
                Err(status) if attempt == 0 && is_session_not_found(&status) => {
                    self.invalidate_session(&session_name).await;
                }
                Err(status) => return Err(status),
            }
        }
        Err(tonic::Status::internal(
            "execute Spanner read: exhausted session refresh",
        ))
    }

    async fn query_tx(
        &self,
        tx: &mut SpannerRwTx,
        sql: &str,
        params: ParamMap,
    ) -> Result<ResultSet, tonic::Status> {
        let (param_struct, param_types) = params.into_proto();
        let rs = self
            .execute_streaming_sql(ExecuteSqlRequest {
                session: tx.session_name.clone(),
                transaction: Some(tx.selector()),
                sql: sql.to_string(),
                params: param_struct,
                param_types,
                ..Default::default()
            })
            .await?;
        tx.record_response_meta(rs.metadata.as_ref(), rs.precommit_token.as_ref());
        Ok(rs)
    }

    async fn exec_dml_tx(
        &self,
        tx: &mut SpannerRwTx,
        sql: &str,
        params: ParamMap,
    ) -> Result<ResultSet, tonic::Status> {
        tx.seqno += 1;
        let (param_struct, param_types) = params.into_proto();
        let mut stub = self.spanner_stub();
        let req = self.tagged_request(ExecuteSqlRequest {
            session: tx.session_name.clone(),
            transaction: Some(tx.selector()),
            sql: sql.to_string(),
            params: param_struct,
            param_types,
            seqno: tx.seqno,
            ..Default::default()
        });
        let rs = stub.execute_sql(req).await?.into_inner();
        tx.record_response_meta(rs.metadata.as_ref(), rs.precommit_token.as_ref());
        Ok(rs)
    }

    async fn commit_with_precommit_retry(
        &self,
        tx: &mut SpannerRwTx,
    ) -> Result<Option<i64>, tonic::Status> {
        let Some(ref tx_id) = tx.tx_id else {
            return Ok(None);
        };
        let mut stub = self.spanner_stub();
        for _ in 0..MAX_PRECOMMIT_COMMIT_RETRIES {
            let req = self.tagged_request(CommitRequest {
                session: tx.session_name.clone(),
                transaction: Some(commit_request::Transaction::TransactionId(tx_id.clone())),
                precommit_token: tx.best_token.clone(),
                ..Default::default()
            });
            let resp = stub.commit(req).await?.into_inner();
            if let Some(ts) = resp.commit_timestamp {
                let dt = DateTime::<Utc>::from_timestamp(ts.seconds, ts.nanos as u32)
                    .unwrap_or_else(Utc::now);
                return Ok(Some(dt.timestamp_millis()));
            }
            if let Some(commit_response::MultiplexedSessionRetry::PrecommitToken(retry_tok)) =
                resp.multiplexed_session_retry
            {
                update_precommit_token(&mut tx.best_token, Some(&retry_tok));
                continue;
            }
            return Ok(None);
        }
        Err(tonic::Status::aborted(
            "Spanner multiplexed commit exceeded precommit_token retry budget",
        ))
    }

    async fn rollback_tx(&self, tx: &SpannerRwTx) {
        let Some(ref tx_id) = tx.tx_id else {
            return;
        };
        let mut stub = self.spanner_stub();
        let req = self.tagged_request(RollbackRequest {
            session: tx.session_name.clone(),
            transaction_id: tx_id.clone(),
        });
        let _ = stub.rollback(req).await;
    }

    #[allow(clippy::too_many_arguments)]
    async fn upsert_entity_tx(
        &self,
        tx: &mut SpannerRwTx,
        entity_uri: &str,
        kind_str: &str,
        project_id: &str,
        retention_days: i32,
        explicit_retention_override: bool,
        use_commit_timestamp: bool,
        created_at: DateTime<Utc>,
    ) -> Result<(), tonic::Status> {
        let select_sql = "SELECT entity_kind, project_id, retention_days
FROM MetaEntities
WHERE entity_uri = @entity_uri";
        let rs = self
            .query_tx(
                tx,
                select_sql,
                ParamMap::new().with_string("entity_uri", entity_uri),
            )
            .await?;

        if rs.rows.is_empty() {
            let mut ins_params = ParamMap::new()
                .with_string("entity_uri", entity_uri)
                .with_string("entity_kind", kind_str)
                .with_string("project_id", project_id)
                .with_i64("retention_days", i64::from(retention_days));
            let insert_sql = if use_commit_timestamp {
                "INSERT INTO MetaEntities (
  entity_uri, entity_kind, project_id, retention_days, created_at
) VALUES (@entity_uri, @entity_kind, @project_id, @retention_days, PENDING_COMMIT_TIMESTAMP())"
            } else {
                ins_params = ins_params.with_timestamp("created_at", created_at);
                "INSERT INTO MetaEntities (
  entity_uri, entity_kind, project_id, retention_days, created_at
) VALUES (@entity_uri, @entity_kind, @project_id, @retention_days, @created_at)"
            };
            self.exec_dml_tx(tx, insert_sql, ins_params).await?;
            return Ok(());
        }

        let vals = &rs.rows[0].values;
        if vals.len() < 3 {
            return Err(tonic::Status::internal(format!(
                "unexpected MetaEntities lookup width {}",
                vals.len()
            )));
        }
        let existing_kind = decode_spanner_string(&vals[0]).map_err(tonic::Status::internal)?;
        let existing_project = decode_spanner_string(&vals[1]).map_err(tonic::Status::internal)?;
        let existing_retention = decode_spanner_i64(&vals[2]).map_err(tonic::Status::internal)?;

        let new_kind = if existing_kind == "UNSPECIFIED" && kind_str != "UNSPECIFIED" {
            kind_str
        } else {
            existing_kind.as_str()
        };
        let new_project = if existing_project.is_empty() && !project_id.is_empty() {
            project_id
        } else {
            existing_project.as_str()
        };
        let new_retention =
            if explicit_retention_override && i64::from(retention_days) != existing_retention {
                i64::from(retention_days)
            } else {
                existing_retention
            };

        if new_kind != existing_kind
            || new_project != existing_project
            || new_retention != existing_retention
        {
            let upd_params = ParamMap::new()
                .with_string("entity_uri", entity_uri)
                .with_string("entity_kind", new_kind)
                .with_string("project_id", new_project)
                .with_i64("retention_days", new_retention);
            let update_sql = "UPDATE MetaEntities
SET entity_kind = @entity_kind, project_id = @project_id, retention_days = @retention_days
WHERE entity_uri = @entity_uri";
            self.exec_dml_tx(tx, update_sql, upd_params).await?;
        }
        Ok(())
    }

    async fn find_context_by_fingerprint_tx(
        &self,
        tx: &mut SpannerRwTx,
        entity_uri: &str,
        fingerprint: &str,
    ) -> Result<Option<EntityContext>, tonic::Status> {
        let query =
            "SELECT entity_uri, context_id, context_type, json, inline_payload, payload_uri,
       fingerprint, project_id, repo_id, actor_sub, actor_uid, created_at
FROM MetaContexts
WHERE entity_uri = @entity_uri AND fingerprint = @fingerprint
ORDER BY created_at ASC, context_id ASC
LIMIT 1";
        let params = ParamMap::new()
            .with_string("entity_uri", entity_uri)
            .with_string("fingerprint", fingerprint);
        let rs = self.query_tx(tx, query, params).await?;
        match rs.rows.first() {
            Some(row) => decode_context_row(row)
                .map(Some)
                .map_err(tonic::Status::internal),
            None => Ok(None),
        }
    }

    async fn find_context_by_id_tx(
        &self,
        tx: &mut SpannerRwTx,
        entity_uri: &str,
        context_id: &str,
    ) -> Result<Option<EntityContext>, tonic::Status> {
        let query =
            "SELECT entity_uri, context_id, context_type, json, inline_payload, payload_uri,
       fingerprint, project_id, repo_id, actor_sub, actor_uid, created_at
FROM MetaContexts
WHERE entity_uri = @entity_uri AND context_id = @context_id";
        let params = ParamMap::new()
            .with_string("entity_uri", entity_uri)
            .with_string("context_id", context_id);
        let rs = self.query_tx(tx, query, params).await?;
        match rs.rows.first() {
            Some(row) => decode_context_row(row)
                .map(Some)
                .map_err(tonic::Status::internal),
            None => Ok(None),
        }
    }

    async fn hydrate_offloaded_payloads(
        &self,
        contexts: &mut [EntityContext],
    ) -> Result<(), String> {
        for c in contexts {
            if !c.payload_key.is_empty() && c.payload.is_empty() {
                let Some(ref payloads) = self.payloads else {
                    return Err(format!(
                        "payload store not configured to load {:?}",
                        c.payload_key
                    ));
                };
                c.payload = payloads
                    .get(&c.payload_key)
                    .await
                    .map_err(|e| e.to_string())?;
            }
        }
        Ok(())
    }
}

struct SpannerRwTx {
    session_name: String,
    prev_aborted_tx_id: Option<Vec<u8>>,
    tx_id: Option<Vec<u8>>,
    seqno: i64,
    best_token: Option<MultiplexedSessionPrecommitToken>,
}

impl SpannerRwTx {
    fn new(session_name: String, prev_aborted_tx_id: Option<Vec<u8>>) -> Self {
        Self {
            session_name,
            prev_aborted_tx_id,
            tx_id: None,
            seqno: 0,
            best_token: None,
        }
    }

    fn selector(&self) -> TransactionSelector {
        if let Some(ref id) = self.tx_id {
            TransactionSelector {
                selector: Some(transaction_selector::Selector::Id(id.clone())),
            }
        } else {
            TransactionSelector {
                selector: Some(transaction_selector::Selector::Begin(TransactionOptions {
                    mode: Some(transaction_options::Mode::ReadWrite(
                        transaction_options::ReadWrite {
                            read_lock_mode:
                                transaction_options::read_write::ReadLockMode::Unspecified as i32,
                            multiplexed_session_previous_transaction_id: self
                                .prev_aborted_tx_id
                                .clone()
                                .unwrap_or_default(),
                        },
                    )),
                    ..Default::default()
                })),
            }
        }
    }

    fn record_response_meta(
        &mut self,
        meta: Option<&ResultSetMetadata>,
        token: Option<&MultiplexedSessionPrecommitToken>,
    ) {
        if let Some(tx) = meta.and_then(|m| m.transaction.as_ref()) {
            if self.tx_id.is_none() && !tx.id.is_empty() {
                self.tx_id = Some(tx.id.clone());
            }
            update_precommit_token(&mut self.best_token, tx.precommit_token.as_ref());
        }
        update_precommit_token(&mut self.best_token, token);
    }
}

fn single_use_strong() -> TransactionSelector {
    TransactionSelector {
        selector: Some(transaction_selector::Selector::SingleUse(
            TransactionOptions {
                mode: Some(transaction_options::Mode::ReadOnly(
                    transaction_options::ReadOnly {
                        timestamp_bound: Some(
                            transaction_options::read_only::TimestampBound::Strong(true),
                        ),
                        return_read_timestamp: false,
                    },
                )),
                ..Default::default()
            },
        )),
    }
}

fn begin_read_only_strong() -> TransactionSelector {
    TransactionSelector {
        selector: Some(transaction_selector::Selector::Begin(TransactionOptions {
            mode: Some(transaction_options::Mode::ReadOnly(
                transaction_options::ReadOnly {
                    timestamp_bound: Some(transaction_options::read_only::TimestampBound::Strong(
                        true,
                    )),
                    return_read_timestamp: false,
                },
            )),
            ..Default::default()
        })),
    }
}

fn is_session_not_found(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::NotFound
        && status.message().to_ascii_lowercase().contains("session")
}

/// Retains the multiplexed-session precommit token with the highest `seq_num`.
pub fn update_precommit_token(
    current: &mut Option<MultiplexedSessionPrecommitToken>,
    candidate: Option<&MultiplexedSessionPrecommitToken>,
) {
    let Some(cand) = candidate else {
        return;
    };
    let replace = match current.as_ref() {
        None => true,
        Some(existing) => cand.seq_num >= existing.seq_num,
    };
    if replace {
        *current = Some(cand.clone());
    }
}

// Spanner parameter encoding and row decoding.

fn spanner_type(code: TypeCode) -> Type {
    Type {
        code: code as i32,
        ..Default::default()
    }
}

fn spanner_array_type(elem: TypeCode) -> Type {
    Type {
        code: TypeCode::Array as i32,
        array_element_type: Some(Box::new(spanner_type(elem))),
        ..Default::default()
    }
}

pub fn encode_null() -> ProtoValue {
    ProtoValue {
        kind: Some(value::Kind::NullValue(0)),
    }
}

pub fn encode_string(v: &str) -> ProtoValue {
    ProtoValue {
        kind: Some(value::Kind::StringValue(v.to_string())),
    }
}

pub fn encode_i64(v: i64) -> ProtoValue {
    ProtoValue {
        kind: Some(value::Kind::StringValue(v.to_string())),
    }
}

pub fn encode_bytes(v: &[u8]) -> ProtoValue {
    ProtoValue {
        kind: Some(value::Kind::StringValue(BASE64_STANDARD.encode(v))),
    }
}

pub fn encode_timestamp(dt: DateTime<Utc>) -> ProtoValue {
    ProtoValue {
        kind: Some(value::Kind::StringValue(
            dt.to_rfc3339_opts(SecondsFormat::Nanos, true),
        )),
    }
}

/// Typed Spanner SQL/GQL parameter bag adhering to `google.spanner.v1.TypeCode`.
#[derive(Clone, Debug, Default)]
pub struct ParamMap {
    fields: BTreeMap<String, ProtoValue>,
    types: HashMap<String, Type>,
}

impl ParamMap {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_string(mut self, name: &str, val: &str) -> Self {
        self.fields.insert(name.to_string(), encode_string(val));
        self.types
            .insert(name.to_string(), spanner_type(TypeCode::String));
        self
    }

    pub fn with_opt_string(mut self, name: &str, val: Option<&str>) -> Self {
        let encoded = val.map_or_else(encode_null, encode_string);
        self.fields.insert(name.to_string(), encoded);
        self.types
            .insert(name.to_string(), spanner_type(TypeCode::String));
        self
    }

    pub fn with_i64(mut self, name: &str, val: i64) -> Self {
        self.fields.insert(name.to_string(), encode_i64(val));
        self.types
            .insert(name.to_string(), spanner_type(TypeCode::Int64));
        self
    }

    pub fn with_opt_bytes(mut self, name: &str, val: Option<&[u8]>) -> Self {
        let encoded = val.map_or_else(encode_null, encode_bytes);
        self.fields.insert(name.to_string(), encoded);
        self.types
            .insert(name.to_string(), spanner_type(TypeCode::Bytes));
        self
    }

    pub fn with_timestamp(mut self, name: &str, dt: DateTime<Utc>) -> Self {
        self.fields.insert(name.to_string(), encode_timestamp(dt));
        self.types
            .insert(name.to_string(), spanner_type(TypeCode::Timestamp));
        self
    }

    pub fn with_string_array(mut self, name: &str, vals: &[String]) -> Self {
        let list = ListValue {
            values: vals.iter().map(|s| encode_string(s)).collect(),
        };
        self.fields.insert(
            name.to_string(),
            ProtoValue {
                kind: Some(value::Kind::ListValue(list)),
            },
        );
        self.types
            .insert(name.to_string(), spanner_array_type(TypeCode::String));
        self
    }

    pub fn into_proto(self) -> (Option<ProtoStruct>, HashMap<String, Type>) {
        if self.fields.is_empty() {
            (None, self.types)
        } else {
            (
                Some(ProtoStruct {
                    fields: self.fields,
                }),
                self.types,
            )
        }
    }
}

pub fn decode_spanner_string(v: &ProtoValue) -> Result<String, String> {
    match &v.kind {
        Some(value::Kind::StringValue(s)) => Ok(s.clone()),
        other => Err(format!("expected Spanner STRING value, got {other:?}")),
    }
}

pub fn decode_spanner_nullable_string(v: &ProtoValue) -> Result<Option<String>, String> {
    match &v.kind {
        None | Some(value::Kind::NullValue(_)) => Ok(None),
        _ => decode_spanner_string(v).map(Some),
    }
}

pub fn decode_spanner_i64(v: &ProtoValue) -> Result<i64, String> {
    match &v.kind {
        Some(value::Kind::StringValue(s)) => s
            .parse::<i64>()
            .map_err(|e| format!("parse Spanner INT64 {s:?}: {e}")),
        Some(value::Kind::NumberValue(n)) if n.is_finite() && n.fract() == 0.0 => Ok(*n as i64),
        other => Err(format!(
            "expected Spanner INT64 decimal string, got {other:?}"
        )),
    }
}

pub fn decode_spanner_nullable_bytes(v: &ProtoValue) -> Result<Option<Vec<u8>>, String> {
    match &v.kind {
        None | Some(value::Kind::NullValue(_)) => Ok(None),
        Some(value::Kind::StringValue(b64)) => BASE64_STANDARD
            .decode(b64.as_bytes())
            .map(Some)
            .map_err(|e| format!("decode Spanner BYTES base64: {e}")),
        other => Err(format!(
            "expected Spanner BYTES base64 string, got {other:?}"
        )),
    }
}

pub fn decode_spanner_timestamp(v: &ProtoValue) -> Result<DateTime<Utc>, String> {
    let raw = decode_spanner_string(v)?;
    DateTime::parse_from_rfc3339(&raw)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|e| format!("parse Spanner TIMESTAMP {raw:?}: {e}"))
}

pub(crate) fn decode_entity_rows(rows: &[ListValue]) -> Result<Vec<Entity>, String> {
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let vals = &row.values;
        if vals.len() < 5 {
            return Err(format!("expected 5 entity columns, got {}", vals.len()));
        }
        let entity_uri = decode_spanner_string(&vals[0])?;
        let kind_str = decode_spanner_string(&vals[1])?;
        let project_id = decode_spanner_string(&vals[2])?;
        let retention_days = decode_spanner_i64(&vals[3])?;
        let created_at = decode_spanner_timestamp(&vals[4])?;
        let kind = parse_entity_kind(&kind_str)?;
        out.push(Entity {
            entity_uri,
            kind: kind as i32,
            project_id,
            retention_days: retention_days as i32,
            created_at_unix_ms: created_at.timestamp_millis(),
        });
    }
    Ok(out)
}

pub(crate) fn decode_context_rows(rows: &[ListValue]) -> Result<Vec<EntityContext>, String> {
    rows.iter().map(decode_context_row).collect()
}

pub(crate) fn decode_context_row(row: &ListValue) -> Result<EntityContext, String> {
    let vals = &row.values;
    if vals.len() < 12 {
        return Err(format!("expected 12 context columns, got {}", vals.len()));
    }
    let entity_uri = decode_spanner_string(&vals[0])?;
    let context_id = decode_spanner_string(&vals[1])?;
    let context_type_str = decode_spanner_string(&vals[2])?;
    let json = decode_spanner_string(&vals[3])?;
    let inline_payload = decode_spanner_nullable_bytes(&vals[4])?;
    let payload_uri = decode_spanner_nullable_string(&vals[5])?;
    let fingerprint = decode_spanner_string(&vals[6])?;
    let project_id = decode_spanner_string(&vals[7])?;
    let repo_id = decode_spanner_string(&vals[8])?;
    let actor_sub = decode_spanner_string(&vals[9])?;
    let actor_uid = decode_spanner_string(&vals[10])?;
    let created_at = decode_spanner_timestamp(&vals[11])?;
    let ct = parse_context_type(&context_type_str)?;
    Ok(EntityContext {
        entity_uri,
        context_id,
        context_type: ct as i32,
        json,
        payload: inline_payload.unwrap_or_default(),
        payload_key: payload_uri.unwrap_or_default(),
        fingerprint,
        project_id,
        repo_id,
        actor_sub,
        actor_uid,
        created_at_unix_ms: created_at.timestamp_millis(),
    })
}

pub(crate) fn decode_association_rows(
    rows: &[ListValue],
) -> Result<Vec<EntityAssociation>, String> {
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let vals = &row.values;
        if vals.len() < 4 {
            return Err(format!(
                "expected 4 association columns, got {}",
                vals.len()
            ));
        }
        let source_uri = decode_spanner_string(&vals[0])?;
        let target_uri = decode_spanner_string(&vals[1])?;
        let assoc_type_str = decode_spanner_string(&vals[2])?;
        let created_at = decode_spanner_timestamp(&vals[3])?;
        let at = parse_association_type(&assoc_type_str)?;
        out.push(EntityAssociation {
            source_uri,
            target_uri,
            association_type: at as i32,
            created_at_unix_ms: created_at.timestamp_millis(),
        });
    }
    Ok(out)
}

/// Merges two chunked `google.protobuf.Value` fragments per `PartialResultSet` spec.
pub fn merge_chunked_value(left: &mut ProtoValue, right: ProtoValue) -> Result<(), String> {
    match (&mut left.kind, right.kind) {
        (Some(value::Kind::StringValue(l)), Some(value::Kind::StringValue(r))) => {
            l.push_str(&r);
            Ok(())
        }
        (Some(value::Kind::ListValue(l)), Some(value::Kind::ListValue(mut r))) => {
            if !r.values.is_empty() {
                if let Some(last) = l.values.last_mut() {
                    let can_merge = matches!(
                        (&last.kind, &r.values[0].kind),
                        (
                            Some(value::Kind::StringValue(_)),
                            Some(value::Kind::StringValue(_))
                        ) | (
                            Some(value::Kind::ListValue(_)),
                            Some(value::Kind::ListValue(_))
                        ) | (
                            Some(value::Kind::StructValue(_)),
                            Some(value::Kind::StructValue(_))
                        )
                    );
                    if can_merge {
                        let first_r = r.values.remove(0);
                        merge_chunked_value(last, first_r)?;
                    }
                }
                l.values.extend(r.values);
            }
            Ok(())
        }
        (Some(value::Kind::StructValue(l)), Some(value::Kind::StructValue(r))) => {
            for (k, rv) in r.fields {
                if let Some(lv) = l.fields.get_mut(&k) {
                    merge_chunked_value(lv, rv)?;
                } else {
                    l.fields.insert(k, rv);
                }
            }
            Ok(())
        }
        (l, r) => Err(format!(
            "cannot merge incompatible Spanner chunked values: left={l:?}, right={r:?}"
        )),
    }
}

/// Reassembles a stream of `PartialResultSet` chunks into a complete `ResultSet`.
#[derive(Default, Debug)]
pub struct StreamingResultAssembler {
    metadata: Option<ResultSetMetadata>,
    stats: Option<ResultSetStats>,
    precommit_token: Option<MultiplexedSessionPrecommitToken>,
    col_count: usize,
    pending_chunk: Option<ProtoValue>,
    current_row: Vec<ProtoValue>,
    rows: Vec<ListValue>,
}

impl StreamingResultAssembler {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, part: PartialResultSet) -> Result<(), String> {
        if let Some(meta) = part.metadata {
            if let Some(ref rt) = meta.row_type {
                self.col_count = rt.fields.len();
            }
            if let Some(ref tx) = meta.transaction {
                update_precommit_token(&mut self.precommit_token, tx.precommit_token.as_ref());
            }
            if self.metadata.is_none() {
                self.metadata = Some(meta);
            }
        }
        update_precommit_token(&mut self.precommit_token, part.precommit_token.as_ref());
        if let Some(stats) = part.stats {
            self.stats = Some(stats);
        }

        let mut iter = part.values.into_iter().peekable();
        if let Some(mut pending) = self.pending_chunk.take() {
            if let Some(first) = iter.next() {
                merge_chunked_value(&mut pending, first)?;
                if part.chunked_value && iter.peek().is_none() {
                    self.pending_chunk = Some(pending);
                    return Ok(());
                }
                self.push_complete_value(pending)?;
            } else {
                self.pending_chunk = Some(pending);
                return Ok(());
            }
        }

        while let Some(val) = iter.next() {
            if part.chunked_value && iter.peek().is_none() {
                self.pending_chunk = Some(val);
            } else {
                self.push_complete_value(val)?;
            }
        }
        Ok(())
    }

    fn push_complete_value(&mut self, val: ProtoValue) -> Result<(), String> {
        if self.col_count == 0 {
            return Err(
                "Spanner PartialResultSet contained values before row_type metadata".to_string(),
            );
        }
        self.current_row.push(val);
        if self.current_row.len() == self.col_count {
            let completed = std::mem::take(&mut self.current_row);
            self.rows.push(ListValue { values: completed });
        }
        Ok(())
    }

    pub fn finish(self) -> Result<ResultSet, String> {
        if self.pending_chunk.is_some() {
            return Err(
                "Spanner PartialResultSet ended with unterminated chunked_value".to_string(),
            );
        }
        if !self.current_row.is_empty() {
            return Err(format!(
                "Spanner streaming result ended mid-row ({} of {} columns)",
                self.current_row.len(),
                self.col_count
            ));
        }
        Ok(ResultSet {
            metadata: self.metadata,
            rows: self.rows,
            stats: self.stats,
            precommit_token: self.precommit_token,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use chrono::TimeZone as _;
    use prost_types::Timestamp;
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
    use tonic::transport::Server;

    use crate::spanner_proto::google::longrunning::operations_server::{
        Operations, OperationsServer,
    };
    use crate::spanner_proto::google::longrunning::Operation;
    use crate::spanner_proto::google::spanner::admin::database::v1::database_admin_server::{
        DatabaseAdmin, DatabaseAdminServer,
    };
    use crate::spanner_proto::google::spanner::admin::database::v1::{
        GetDatabaseDdlRequest, GetDatabaseDdlResponse,
    };
    use crate::spanner_proto::google::spanner::v1::spanner_server::{Spanner, SpannerServer};
    use crate::spanner_proto::google::spanner::v1::{
        struct_type, BeginTransactionRequest, CommitResponse, DeleteSessionRequest,
        ExecuteBatchDmlRequest, ExecuteBatchDmlResponse, GetSessionRequest, StructType,
        Transaction,
    };
    use crate::store::Store;

    use super::*;

    #[test]
    fn normalize_spanner_endpoint_cases() {
        let cases = [
            (
                "http://spanner.spanner-ns.svc.cluster.local:15000",
                Some(("spanner.spanner-ns.svc.cluster.local:15000", false)),
            ),
            (
                "https://spanner.googleapis.com:443",
                Some(("spanner.googleapis.com:443", true)),
            ),
            (
                "https://spanner.googleapis.com",
                Some(("spanner.googleapis.com:443", true)),
            ),
            (
                "spanner.spanner-ns.svc.cluster.local:15000",
                Some(("spanner.spanner-ns.svc.cluster.local:15000", false)),
            ),
            (
                "dns:///spanner.spanner-ns.svc.cluster.local:15000",
                Some(("dns:///spanner.spanner-ns.svc.cluster.local:15000", false)),
            ),
            ("   ", None),
            ("postgres://localhost:5432/jjserver", None),
            ("http:///missing-host", None),
        ];
        for (raw, want) in cases {
            let got = normalize_spanner_endpoint(raw);
            match want {
                Some((t, tls)) => {
                    let (gt, gtls) = got.unwrap_or_else(|e| panic!("{raw:?}: {e}"));
                    assert_eq!((gt.as_str(), gtls), (t, tls));
                }
                None => assert!(got.is_err(), "expected error for {raw:?}"),
            }
        }
    }

    #[test]
    fn validate_spanner_database_cases() {
        assert_eq!(
            validate_spanner_database("instances/default/databases/jjserver").unwrap(),
            "instances/default/databases/jjserver"
        );
        assert_eq!(
            validate_spanner_database("projects/demo/instances/default/databases/jjserver")
                .unwrap(),
            "projects/demo/instances/default/databases/jjserver"
        );
        for bad in ["", "instances/default", "instances/default/databases/"] {
            assert!(
                validate_spanner_database(bad).is_err(),
                "expected err for {bad:?}"
            );
        }
    }

    #[test]
    fn wire_type_code_encodings_and_row_decoders() {
        let raw_bytes = vec![0x00, 0x01, 0x7f, 0x80, 0xfe, 0xff];
        let ts = Utc.with_ymd_and_hms(2026, 12, 2, 3, 45, 6).unwrap()
            + chrono::Duration::nanoseconds(123_456_789);
        let (params_opt, types) = ParamMap::new()
            .with_string("s", "projects/p/commits/abc")
            .with_opt_string("opt_set", Some("contexts/c1/abcdef.bin"))
            .with_opt_string("opt_nil", None)
            .with_i64("i_pos", i64::MAX)
            .with_i64("i_neg", i64::MIN)
            .with_opt_bytes("b_raw", Some(&raw_bytes))
            .with_opt_bytes("b_nil", None)
            .with_timestamp("ts", ts)
            .with_string_array("uris", &["projects/p/commits/c1".into(), "tasks/t1".into()])
            .into_proto();
        let fields = params_opt.unwrap().fields;

        assert_eq!(
            decode_spanner_string(&fields["i_pos"]).unwrap(),
            "9223372036854775807"
        );
        assert_eq!(types["i_pos"].code, TypeCode::Int64 as i32);
        assert_eq!(decode_spanner_i64(&fields["i_neg"]).unwrap(), i64::MIN);

        assert_eq!(
            decode_spanner_nullable_bytes(&fields["b_raw"]).unwrap(),
            Some(raw_bytes)
        );
        assert_eq!(
            decode_spanner_nullable_bytes(&fields["b_nil"]).unwrap(),
            None
        );

        assert_eq!(
            decode_spanner_string(&fields["ts"]).unwrap(),
            "2026-12-02T03:45:06.123456789Z"
        );
        assert_eq!(decode_spanner_timestamp(&fields["ts"]).unwrap(), ts);

        assert_eq!(
            decode_spanner_nullable_string(&fields["opt_set"]).unwrap(),
            Some("contexts/c1/abcdef.bin".to_string())
        );
        assert_eq!(
            decode_spanner_nullable_string(&fields["opt_nil"]).unwrap(),
            None
        );

        assert_eq!(types["uris"].code, TypeCode::Array as i32);
        assert_eq!(
            types["uris"].array_element_type.as_ref().unwrap().code,
            TypeCode::String as i32
        );
    }

    #[test]
    fn assemble_partial_result_sets_chunk_merging() {
        let meta = ResultSetMetadata {
            row_type: Some(StructType {
                fields: vec![
                    struct_type::Field {
                        name: "entity_uri".into(),
                        r#type: Some(spanner_type(TypeCode::String)),
                    },
                    struct_type::Field {
                        name: "json".into(),
                        r#type: Some(spanner_type(TypeCode::String)),
                    },
                ],
            }),
            transaction: Some(Transaction {
                id: b"tx-1".to_vec(),
                ..Default::default()
            }),
            ..Default::default()
        };

        let mut asm = StreamingResultAssembler::new();
        asm.push(PartialResultSet {
            metadata: Some(meta.clone()),
            values: vec![
                encode_string("projects/p/commits/c1"),
                encode_string(r#"{"part":"#),
            ],
            chunked_value: true,
            precommit_token: Some(MultiplexedSessionPrecommitToken {
                precommit_token: b"t1".to_vec(),
                seq_num: 1,
            }),
            ..Default::default()
        })
        .unwrap();
        asm.push(PartialResultSet {
            values: vec![encode_string(r#""one"#)],
            chunked_value: true,
            precommit_token: Some(MultiplexedSessionPrecommitToken {
                precommit_token: b"t3".to_vec(),
                seq_num: 3,
            }),
            ..Default::default()
        })
        .unwrap();
        asm.push(PartialResultSet {
            values: vec![
                encode_string(r#""}"#),
                encode_string("projects/p/commits/c2"),
                encode_string(r#"{"part":"two"}"#),
            ],
            precommit_token: Some(MultiplexedSessionPrecommitToken {
                precommit_token: b"t2".to_vec(),
                seq_num: 2,
            }),
            last: true,
            ..Default::default()
        })
        .unwrap();

        let rs = asm.finish().unwrap();
        assert_eq!(rs.rows.len(), 2);
        assert_eq!(
            decode_spanner_string(&rs.rows[0].values[1]).unwrap(),
            r#"{"part":"one"}"#
        );
        assert_eq!(
            decode_spanner_string(&rs.rows[1].values[0]).unwrap(),
            "projects/p/commits/c2"
        );
        let tok = rs.precommit_token.unwrap();
        assert_eq!(tok.seq_num, 3);
        assert_eq!(tok.precommit_token, b"t3");

        // Unterminated chunked_value must error.
        let mut bad = StreamingResultAssembler::new();
        bad.push(PartialResultSet {
            metadata: Some(meta),
            values: vec![encode_string("a")],
            chunked_value: true,
            ..Default::default()
        })
        .unwrap();
        assert!(bad.finish().is_err());

        // List & Struct chunk merging.
        let mut left_list = ProtoValue {
            kind: Some(value::Kind::ListValue(ListValue {
                values: vec![encode_string("a"), encode_string("b")],
            })),
        };
        let right_list = ProtoValue {
            kind: Some(value::Kind::ListValue(ListValue {
                values: vec![encode_string("c"), encode_string("d")],
            })),
        };
        merge_chunked_value(&mut left_list, right_list).unwrap();
        if let Some(value::Kind::ListValue(l)) = left_list.kind {
            let strs: Vec<String> = l
                .values
                .iter()
                .map(|v| decode_spanner_string(v).unwrap())
                .collect();
            assert_eq!(strs, vec!["a", "bc", "d"]);
        } else {
            panic!("expected ListValue");
        }

        let mut left_struct = ProtoValue {
            kind: Some(value::Kind::StructValue(ProtoStruct {
                fields: BTreeMap::from([("a".to_string(), encode_string("1"))]),
            })),
        };
        let right_struct = ProtoValue {
            kind: Some(value::Kind::StructValue(ProtoStruct {
                fields: BTreeMap::from([
                    ("a".to_string(), encode_string("2")),
                    ("b".to_string(), encode_string("3")),
                ]),
            })),
        };
        merge_chunked_value(&mut left_struct, right_struct).unwrap();
        if let Some(value::Kind::StructValue(s)) = left_struct.kind {
            assert_eq!(decode_spanner_string(&s.fields["a"]).unwrap(), "12");
            assert_eq!(decode_spanner_string(&s.fields["b"]).unwrap(), "3");
        } else {
            panic!("expected StructValue");
        }
    }

    #[tokio::test]
    async fn gql_query_builders_and_validation() {
        let sg = SpannerGraphStore::connect(
            SpannerGraphConfig {
                endpoint: "http://127.0.0.1:15000".into(),
                database: "instances/default/databases/jjserver".into(),
                graph_name: DEFAULT_SPANNER_GRAPH_NAME.into(),
                ..Default::default()
            },
            None,
        )
        .unwrap();

        let q1 = sg.build_provenance_entities_gql();
        assert!(q1.contains("GRAPH MetaProvenanceGraph"));
        assert!(q1.contains(
            "MATCH (root:Entity {entity_uri: @uri})-[:ASSOCIATED_WITH]-{0,2}(target:Entity)"
        ));
        assert!(q1.contains("ORDER BY entity_uri ASC"));

        let q2 = sg.build_directed_traversal_gql(8);
        assert!(q2.contains(
            "MATCH (e:Entity {entity_uri: @uri})-[a:ASSOCIATED_WITH]->{1,8}(target:Entity)"
        ));

        let q3 = sg.build_contexts_for_entities_gql();
        assert!(q3.contains("MATCH (e:Entity)-[:HAS_CONTEXT]->(c:Context)"));
        assert!(q3.contains("WHERE e.entity_uri IN UNNEST(@uris)"));

        let q4 = sg.build_entity_contexts_gql();
        assert!(q4.contains("MATCH (e:Entity {entity_uri: @uri})-[:HAS_CONTEXT]->(c:Context)"));

        let q5 = sg.build_subgraph_associations_gql();
        assert!(q5
            .contains("WHERE src.entity_uri IN UNNEST(@uris) AND dst.entity_uri IN UNNEST(@uris)"));

        let q6 = sg.build_incident_associations_gql();
        assert!(q6.contains("WHERE src.entity_uri = @uri OR dst.entity_uri = @uri"));
    }

    #[derive(Clone, Default)]
    struct MockSpannerServer {
        ddl_polls: Arc<AtomicUsize>,
        commit_calls: Arc<AtomicUsize>,
        ddl_statements_seen: Arc<AsyncMutex<Vec<String>>>,
        dml_queries_seen: Arc<AsyncMutex<Vec<String>>>,
    }

    #[tonic::async_trait]
    impl DatabaseAdmin for MockSpannerServer {
        async fn update_database_ddl(
            &self,
            request: tonic::Request<UpdateDatabaseDdlRequest>,
        ) -> Result<tonic::Response<Operation>, tonic::Status> {
            *self.ddl_statements_seen.lock().await = request.into_inner().statements;
            Ok(tonic::Response::new(Operation {
                name: "instances/default/databases/jjserver/operations/ddl-1".into(),
                done: false,
                ..Default::default()
            }))
        }

        async fn get_database_ddl(
            &self,
            _request: tonic::Request<GetDatabaseDdlRequest>,
        ) -> Result<tonic::Response<GetDatabaseDdlResponse>, tonic::Status> {
            Ok(tonic::Response::new(GetDatabaseDdlResponse::default()))
        }
    }

    #[tonic::async_trait]
    impl Operations for MockSpannerServer {
        async fn get_operation(
            &self,
            request: tonic::Request<GetOperationRequest>,
        ) -> Result<tonic::Response<Operation>, tonic::Status> {
            let n = self.ddl_polls.fetch_add(1, Ordering::SeqCst);
            Ok(tonic::Response::new(Operation {
                name: request.into_inner().name,
                done: n >= 1,
                ..Default::default()
            }))
        }
    }

    #[tonic::async_trait]
    impl Spanner for MockSpannerServer {
        type ExecuteStreamingSqlStream = ReceiverStream<Result<PartialResultSet, tonic::Status>>;

        async fn create_session(
            &self,
            request: tonic::Request<CreateSessionRequest>,
        ) -> Result<tonic::Response<Session>, tonic::Status> {
            let req = request.into_inner();
            assert!(req.session.as_ref().is_some_and(|s| s.multiplexed));
            Ok(tonic::Response::new(Session {
                name: format!("{}/sessions/mux-1", req.database),
                multiplexed: true,
                ..Default::default()
            }))
        }

        async fn get_session(
            &self,
            _request: tonic::Request<GetSessionRequest>,
        ) -> Result<tonic::Response<Session>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }

        async fn delete_session(
            &self,
            _request: tonic::Request<DeleteSessionRequest>,
        ) -> Result<tonic::Response<()>, tonic::Status> {
            Ok(tonic::Response::new(()))
        }

        async fn execute_sql(
            &self,
            request: tonic::Request<ExecuteSqlRequest>,
        ) -> Result<tonic::Response<ResultSet>, tonic::Status> {
            let req = request.into_inner();
            self.dml_queries_seen.lock().await.push(req.sql);
            Ok(tonic::Response::new(ResultSet {
                metadata: Some(ResultSetMetadata {
                    transaction: Some(Transaction {
                        id: b"rw-tx-1".to_vec(),
                        precommit_token: Some(MultiplexedSessionPrecommitToken {
                            precommit_token: b"pt-1".to_vec(),
                            seq_num: 1,
                        }),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }))
        }

        async fn execute_streaming_sql(
            &self,
            request: tonic::Request<ExecuteSqlRequest>,
        ) -> Result<tonic::Response<Self::ExecuteStreamingSqlStream>, tonic::Status> {
            let req = request.into_inner();
            let (tx, rx) = tokio::sync::mpsc::channel(4);
            let ts = "2026-12-02T03:00:00Z";

            let part = if req.sql == "SELECT 1" {
                PartialResultSet {
                    metadata: Some(ResultSetMetadata {
                        row_type: Some(StructType {
                            fields: vec![struct_type::Field {
                                name: "c".into(),
                                r#type: Some(spanner_type(TypeCode::Int64)),
                            }],
                        }),
                        ..Default::default()
                    }),
                    values: vec![encode_i64(1)],
                    last: true,
                    ..Default::default()
                }
            } else if req.sql.contains("RETURN COUNT(") {
                let n = if req.sql.contains("(e:Entity)") {
                    4
                } else if req.sql.contains("(c:Context)") || req.sql.contains(":HAS_CONTEXT") {
                    3
                } else {
                    2
                };
                PartialResultSet {
                    metadata: Some(ResultSetMetadata {
                        row_type: Some(StructType {
                            fields: vec![struct_type::Field {
                                name: "c".into(),
                                r#type: Some(spanner_type(TypeCode::Int64)),
                            }],
                        }),
                        ..Default::default()
                    }),
                    values: vec![encode_i64(n)],
                    last: true,
                    ..Default::default()
                }
            } else if req.sql.contains("MATCH (root:Entity") {
                PartialResultSet {
                    metadata: Some(ResultSetMetadata {
                        row_type: Some(StructType {
                            fields: (0..5)
                                .map(|i| struct_type::Field {
                                    name: format!("c{i}"),
                                    r#type: Some(spanner_type(TypeCode::String)),
                                })
                                .collect(),
                        }),
                        transaction: Some(Transaction {
                            id: b"ro-snap-1".to_vec(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    values: vec![
                        encode_string("projects/p1/commits/c1"),
                        encode_string("COMMIT"),
                        encode_string("p1"),
                        encode_i64(60),
                        encode_string(ts),
                    ],
                    last: true,
                    ..Default::default()
                }
            } else if req.sql.contains("MATCH (e:Entity)-[:HAS_CONTEXT]") {
                PartialResultSet {
                    metadata: Some(ResultSetMetadata {
                        row_type: Some(StructType {
                            fields: (0..12)
                                .map(|i| struct_type::Field {
                                    name: format!("c{i}"),
                                    r#type: Some(spanner_type(TypeCode::String)),
                                })
                                .collect(),
                        }),
                        ..Default::default()
                    }),
                    values: vec![
                        encode_string("projects/p1/commits/c1"),
                        encode_string("ctx-1"),
                        encode_string("AGENT.PROMPT"),
                        encode_string(r#"{"ok":true}"#),
                        encode_bytes(b"hello"),
                        encode_null(),
                        encode_string("fp-1"),
                        encode_string("p1"),
                        encode_string("repo-1"),
                        encode_string("actor/ns/a1"),
                        encode_string("uid-1"),
                        encode_string(ts),
                    ],
                    last: true,
                    ..Default::default()
                }
            } else if req.sql.contains("MATCH (src:Entity)-[a:ASSOCIATED_WITH]") {
                PartialResultSet {
                    metadata: Some(ResultSetMetadata {
                        row_type: Some(StructType {
                            fields: (0..4)
                                .map(|i| struct_type::Field {
                                    name: format!("c{i}"),
                                    r#type: Some(spanner_type(TypeCode::String)),
                                })
                                .collect(),
                        }),
                        ..Default::default()
                    }),
                    values: vec![
                        encode_string("projects/p1/commits/c1"),
                        encode_string("tasks/t1"),
                        encode_string("AUTHORED_BY"),
                        encode_string(ts),
                    ],
                    last: true,
                    ..Default::default()
                }
            } else {
                // Empty lookup inside RW tx (MetaEntities / MetaContexts / MetaAssociations).
                PartialResultSet {
                    metadata: Some(ResultSetMetadata {
                        row_type: Some(StructType { fields: vec![] }),
                        transaction: Some(Transaction {
                            id: b"rw-tx-1".to_vec(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    last: true,
                    ..Default::default()
                }
            };

            let _ = tx.send(Ok(part)).await;
            Ok(tonic::Response::new(ReceiverStream::new(rx)))
        }

        async fn execute_batch_dml(
            &self,
            _request: tonic::Request<ExecuteBatchDmlRequest>,
        ) -> Result<tonic::Response<ExecuteBatchDmlResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }

        async fn begin_transaction(
            &self,
            _request: tonic::Request<BeginTransactionRequest>,
        ) -> Result<tonic::Response<Transaction>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }

        async fn commit(
            &self,
            _request: tonic::Request<CommitRequest>,
        ) -> Result<tonic::Response<CommitResponse>, tonic::Status> {
            let n = self.commit_calls.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                // Exercise multiplexed precommit_token retry on first Commit!
                return Ok(tonic::Response::new(CommitResponse {
                    multiplexed_session_retry: Some(
                        commit_response::MultiplexedSessionRetry::PrecommitToken(
                            MultiplexedSessionPrecommitToken {
                                precommit_token: b"pt-2".to_vec(),
                                seq_num: 2,
                            },
                        ),
                    ),
                    ..Default::default()
                }));
            }
            Ok(tonic::Response::new(CommitResponse {
                commit_timestamp: Some(Timestamp {
                    seconds: 1_796_180_400,
                    nanos: 0,
                }),
                ..Default::default()
            }))
        }

        async fn rollback(
            &self,
            _request: tonic::Request<RollbackRequest>,
        ) -> Result<tonic::Response<()>, tonic::Status> {
            Ok(tonic::Response::new(()))
        }
    }

    #[tokio::test]
    async fn mock_spanner_graph_end_to_end_ddl_write_gql_and_stats() {
        let mock = MockSpannerServer::default();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = TcpListenerStream::new(listener);

        let srv = mock.clone();
        tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(SpannerServer::new(srv.clone()))
                .add_service(DatabaseAdminServer::new(srv.clone()))
                .add_service(OperationsServer::new(srv))
                .serve_with_incoming(incoming)
                .await;
        });

        let sg = Arc::new(
            SpannerGraphStore::connect(
                SpannerGraphConfig {
                    endpoint: format!("http://{addr}"),
                    database: "instances/default/databases/jjserver".into(),
                    graph_name: DEFAULT_SPANNER_GRAPH_NAME.into(),
                    retention_days: 60,
                    inline_threshold_bytes: 32768,
                },
                None,
            )
            .unwrap(),
        );

        sg.apply_ddl().await.unwrap();
        assert_eq!(mock.ddl_statements_seen.lock().await.len(), 7);
        assert!(mock.ddl_polls.load(Ordering::SeqCst) >= 2);

        sg.ping().await.unwrap();

        let wrapped = Store::new_spanner_graph(sg.clone());
        assert!(wrapped.spanner_graph().is_some());

        // Validation checks.
        assert_eq!(
            wrapped
                .record_entity_context(None, RecordEntityContextRequest::default())
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            wrapped
                .create_association(CreateAssociationRequest {
                    association: Some(EntityAssociation {
                        source_uri: "tasks/t1".into(),
                        target_uri: "tasks/t1".into(),
                        association_type: AssociationType::AuthoredBy as i32,
                        ..Default::default()
                    }),
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            sg.traverse_provenance("", 4).await.unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            sg.list_entity_contexts("", false).await.unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            sg.list_associations("").await.unwrap_err().code(),
            tonic::Code::InvalidArgument
        );

        // Live write exercises precommit_token retry and commit timestamp hydration.
        let rec = wrapped
            .record_entity_context(
                None,
                RecordEntityContextRequest {
                    context: Some(EntityContext {
                        entity_uri: "projects/p1/commits/c1".into(),
                        context_type: ContextType::AgentPrompt as i32,
                        json: r#"{"ok":true}"#.into(),
                        payload: b"hello".to_vec(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(rec.created_at_unix_ms, 1_796_180_400_000);
        assert!(mock.commit_calls.load(Ordering::SeqCst) >= 2);

        // Live CreateAssociation.
        let assoc = wrapped
            .create_association(CreateAssociationRequest {
                association: Some(EntityAssociation {
                    source_uri: "projects/p1/commits/c1".into(),
                    target_uri: "tasks/t1".into(),
                    association_type: AssociationType::AuthoredBy as i32,
                    ..Default::default()
                }),
                project_id: "p1".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(assoc.created_at_unix_ms, 1_796_180_400_000);

        // Live GQL GetCommitProvenance.
        let prov = wrapped
            .get_commit_provenance(GetCommitProvenanceRequest {
                project_id: "p1".into(),
                commit_id: "c1".into(),
                include_payloads: false,
            })
            .await
            .unwrap();
        assert_eq!(prov.entities.len(), 1);
        assert_eq!(prov.contexts.len(), 1);
        assert_eq!(prov.associations.len(), 1);

        // Live /graphz stats.
        let stats = sg.graph_stats().await.unwrap();
        assert_eq!(stats.graph_name, "MetaProvenanceGraph");
        assert_eq!(stats.entities, 4);
        assert_eq!(stats.contexts, 3);
        assert_eq!(stats.has_context_edges, 3);
        assert_eq!(stats.associations, 2);
    }
}
