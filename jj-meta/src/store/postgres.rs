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

//! Portable PostgreSQL 17 and Spanner PGAdapter provenance storage.

use std::collections::{BTreeMap, HashMap};
use std::io::BufReader;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use deadpool_postgres::{
    ClientWrapper, Hook, Manager, ManagerConfig, Pool, RecyclingMethod, Runtime,
    Transaction as PooledTransaction,
};
use jjserver_proto::jjserver::v1::{
    AssociationType, ContextType, CreateAssociationRequest, Entity, EntityAssociation,
    EntityContext, EntityKind, GetCommitProvenanceRequest, GetCommitProvenanceResponse,
    RecordEntityContextRequest,
};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::WebPkiServerVerifier;
use rustls::crypto::{verify_tls12_signature, verify_tls13_signature, WebPkiSupportedAlgorithms};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, Error as RustlsError, RootCertStore,
    SignatureScheme,
};
use tokio_postgres::config::SslMode as PgConfigSslMode;
use tokio_postgres::types::ToSql;
use tokio_postgres::{NoTls, Row};
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::auth::{ensure_rustls_crypto_provider, CallerIdentity};
use crate::payload::PayloadStore;
use crate::store::{
    compute_content_sha256_hex, deterministic_context_id, format_association_type,
    format_context_type, format_entity_kind, infer_entity_kind, infer_project_from_uri,
    is_retryable_pg_error, parse_association_type, parse_context_type, parse_entity_kind,
    prefix_hex, retry_backoff, StoreConfig, MAX_SERIALIZATION_RETRIES,
};

const PG_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const PG_POOL_WAIT_TIMEOUT: Duration = Duration::from_secs(45);
const PG_POOL_CREATE_TIMEOUT: Duration = Duration::from_secs(10);
const PG_POOL_RECYCLE_TIMEOUT: Duration = Duration::from_secs(5);

const SYSTEM_CA_BUNDLE_PATHS: &[&str] = &[
    "/etc/ssl/certs/ca-certificates.crt",
    "/etc/pki/tls/certs/ca-bundle.crt",
    "/etc/ssl/cert.pem",
];

/// Supported libpq SSL modes for PostgreSQL / PGAdapter connections.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum PgSslMode {
    Disable,
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

impl PgSslMode {
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "disable" => Ok(Self::Disable),
            "prefer" => Ok(Self::Prefer),
            "require" => Ok(Self::Require),
            "verify-ca" => Ok(Self::VerifyCa),
            "verify-full" => Ok(Self::VerifyFull),
            other => Err(format!(
                "unsupported sslmode {other:?} (expected disable, prefer, require, verify-ca, or verify-full)"
            )),
        }
    }

    fn to_tokio_postgres(self) -> PgConfigSslMode {
        match self {
            Self::Disable => PgConfigSslMode::Disable,
            Self::Prefer => PgConfigSslMode::Prefer,
            Self::Require | Self::VerifyCa | Self::VerifyFull => PgConfigSslMode::Require,
        }
    }
}

/// Extracts any `sslmode` parameter from a PostgreSQL URL or libpq key=value DSN and
/// rewrites `verify-ca` / `verify-full` to `require` for `tokio-postgres`.
pub fn extract_and_normalize_dsn_sslmode(dsn: &str) -> Result<(String, Option<PgSslMode>), String> {
    let trimmed = dsn.trim();
    if trimmed.starts_with("postgres://") || trimmed.starts_with("postgresql://") {
        if let Ok(mut parsed) = url::Url::parse(trimmed) {
            let mut found = None;
            let mut needs_rewrite = false;
            let pairs: Vec<(String, String)> = parsed
                .query_pairs()
                .map(|(k, v)| (k.into_owned(), v.into_owned()))
                .collect();
            let mut rewritten = Vec::with_capacity(pairs.len());
            for (k, v) in pairs {
                if k.eq_ignore_ascii_case("sslmode") {
                    let mode = PgSslMode::parse(&v)?;
                    found = Some(mode);
                    if matches!(mode, PgSslMode::VerifyCa | PgSslMode::VerifyFull) {
                        needs_rewrite = true;
                        rewritten.push((k, "require".to_string()));
                        continue;
                    }
                }
                rewritten.push((k, v));
            }
            if needs_rewrite {
                parsed.query_pairs_mut().clear().extend_pairs(rewritten);
                return Ok((parsed.to_string(), found));
            }
            return Ok((trimmed.to_string(), found));
        }
    }

    let mut found = None;
    let mut needs_rewrite = false;
    let mut parts = Vec::new();
    for tok in trimmed.split_whitespace() {
        if let Some((k, v)) = tok.split_once('=') {
            if k.eq_ignore_ascii_case("sslmode") {
                let mode = PgSslMode::parse(v.trim_matches('\''))?;
                found = Some(mode);
                if matches!(mode, PgSslMode::VerifyCa | PgSslMode::VerifyFull) {
                    needs_rewrite = true;
                    parts.push("sslmode=require".to_string());
                    continue;
                }
            }
        }
        parts.push(tok.to_string());
    }
    if needs_rewrite {
        Ok((parts.join(" "), found))
    } else {
        Ok((trimmed.to_string(), found))
    }
}

#[derive(Debug)]
struct EncryptOnlyServerVerifier {
    algorithms: WebPkiSupportedAlgorithms,
}

impl ServerCertVerifier for EncryptOnlyServerVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, RustlsError> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        verify_tls12_signature(message, cert, dss, &self.algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        verify_tls13_signature(message, cert, dss, &self.algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

#[derive(Debug)]
struct VerifyCaOnlyVerifier {
    inner: Arc<WebPkiServerVerifier>,
}

impl ServerCertVerifier for VerifyCaOnlyVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, RustlsError> {
        match self.inner.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        ) {
            Ok(verified) => Ok(verified),
            Err(RustlsError::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            )) => Ok(ServerCertVerified::assertion()),
            Err(err) => Err(err),
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

fn load_root_cert_store(root_cert_path: Option<&Path>) -> Result<RootCertStore, String> {
    let (pem, label) = if let Some(path) = root_cert_path {
        let bytes = std::fs::read(path)
            .map_err(|e| format!("read PG_SSL_ROOT_CERT {:?}: {e}", path.display()))?;
        (bytes, path.display().to_string())
    } else {
        let mut found = None;
        for candidate in SYSTEM_CA_BUNDLE_PATHS {
            let path = Path::new(candidate);
            if path.exists() {
                let bytes = std::fs::read(path)
                    .map_err(|e| format!("read system CA bundle {candidate:?}: {e}"))?;
                found = Some((bytes, (*candidate).to_string()));
                break;
            }
        }
        found.ok_or_else(|| {
            "PG_SSL_ROOT_CERT is required when no system CA bundle exists for verify-ca/verify-full"
                .to_string()
        })?
    };

    let mut reader = BufReader::new(pem.as_slice());
    let mut certs = Vec::new();
    for res in rustls_pemfile::certs(&mut reader) {
        let cert = res.map_err(|e| format!("parse PEM PostgreSQL root CA {label}: {e}"))?;
        certs.push(cert);
    }
    let mut store = RootCertStore::empty();
    let (added, _) = store.add_parsable_certificates(certs);
    if added == 0 {
        return Err(format!("no valid X.509 certificates parsed from {label}"));
    }
    Ok(store)
}

fn build_pg_rustls_config(
    mode: PgSslMode,
    root_cert_path: Option<&Path>,
) -> Result<ClientConfig, String> {
    ensure_rustls_crypto_provider();
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("configure rustls protocol versions: {e}"))?;

    match mode {
        PgSslMode::Disable => Err("build_pg_rustls_config called with sslmode=disable".to_string()),
        PgSslMode::Prefer | PgSslMode::Require if root_cert_path.is_none() => {
            let verifier = EncryptOnlyServerVerifier {
                algorithms: provider.signature_verification_algorithms,
            };
            Ok(builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(verifier))
                .with_no_client_auth())
        }
        PgSslMode::Prefer | PgSslMode::Require | PgSslMode::VerifyCa => {
            let roots = load_root_cert_store(root_cert_path)?;
            let inner = WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider)
                .build()
                .map_err(|e| format!("build PostgreSQL CA verifier: {e}"))?;
            Ok(builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(VerifyCaOnlyVerifier { inner }))
                .with_no_client_auth())
        }
        PgSslMode::VerifyFull => {
            let roots = load_root_cert_store(root_cert_path)?;
            Ok(builder.with_root_certificates(roots).with_no_client_auth())
        }
    }
}

/// Builds a `deadpool_postgres::Pool` with pure-Rust `rustls` TLS support and
/// optional `PG_SSL_MODE` / `PG_SSL_ROOT_CERT` environment overrides.
pub fn create_pg_pool<F>(dsn: &str, max_conns: usize, getenv: F) -> Result<Pool, String>
where
    F: Fn(&str) -> Option<String>,
{
    let (normalized_dsn, dsn_ssl_mode) = extract_and_normalize_dsn_sslmode(dsn)?;
    let explicit_mode = getenv("PG_SSL_MODE")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let ssl_mode = match explicit_mode {
        Some(raw) => PgSslMode::parse(&raw)?,
        None => dsn_ssl_mode.unwrap_or(PgSslMode::Prefer),
    };
    let root_cert = getenv("PG_SSL_ROOT_CERT")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);

    let mut pg_cfg: tokio_postgres::Config = normalized_dsn
        .parse()
        .map_err(|e| format!("parse DATABASE_URL: {e}"))?;
    pg_cfg
        .ssl_mode(ssl_mode.to_tokio_postgres())
        .connect_timeout(PG_CONNECT_TIMEOUT)
        .keepalives(true)
        .keepalives_idle(Duration::from_secs(30))
        .keepalives_interval(Duration::from_secs(10))
        .keepalives_retries(3);

    let mgr_cfg = ManagerConfig {
        recycling_method: RecyclingMethod::Fast,
    };
    let mgr = if ssl_mode == PgSslMode::Disable {
        Manager::from_config(pg_cfg, NoTls, mgr_cfg)
    } else {
        let tls_cfg = build_pg_rustls_config(ssl_mode, root_cert.as_deref())?;
        Manager::from_config(pg_cfg, MakeRustlsConnect::new(tls_cfg), mgr_cfg)
    };

    Pool::builder(mgr)
        .max_size(max_conns.max(1))
        .runtime(Runtime::Tokio1)
        .wait_timeout(Some(PG_POOL_WAIT_TIMEOUT))
        .create_timeout(Some(PG_POOL_CREATE_TIMEOUT))
        .recycle_timeout(Some(PG_POOL_RECYCLE_TIMEOUT))
        .post_recycle(Hook::sync_fn(|client: &mut ClientWrapper, _metrics| {
            client.statement_cache.clear();
            Ok(())
        }))
        .build()
        .map_err(|e| format!("build postgres pool: {e}"))
}

/// Verifies database connectivity via a lightweight `SELECT 1`.
pub async fn ping_pool(pool: &Pool) -> Result<(), String> {
    let client = pool
        .get()
        .await
        .map_err(|e| format!("acquire database connection: {e}"))?;
    client
        .simple_query("SELECT 1")
        .await
        .map(|_| ())
        .map_err(|e| format!("ping database: {e}"))
}

enum PgAttemptErr {
    Retryable(String),
    Fatal(tonic::Status),
}

impl From<tokio_postgres::Error> for PgAttemptErr {
    fn from(err: tokio_postgres::Error) -> Self {
        if is_retryable_pg_error(&err) {
            Self::Retryable(err.to_string())
        } else {
            Self::Fatal(tonic::Status::internal(err.to_string()))
        }
    }
}

/// PostgreSQL 17 / Spanner PGAdapter implementation of provenance storage.
pub struct PostgresStore {
    pool: Option<Pool>,
    payloads: Option<Arc<dyn PayloadStore>>,
    cfg: StoreConfig,
    entities_table: String,
    contexts_table: String,
    associations_table: String,
}

impl PostgresStore {
    pub fn new(
        pool: Option<Pool>,
        payloads: Option<Arc<dyn PayloadStore>>,
        cfg: StoreConfig,
    ) -> Self {
        let prefix = &cfg.table_prefix;
        let entities_table = format!("{prefix}entities");
        let contexts_table = format!("{prefix}contexts");
        let associations_table = format!("{prefix}associations");
        Self {
            pool,
            payloads,
            cfg,
            entities_table,
            contexts_table,
            associations_table,
        }
    }

    pub async fn ping(&self) -> Result<(), String> {
        let Some(ref pool) = self.pool else {
            return Err("database pool is not configured".to_string());
        };
        ping_pool(pool).await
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
        let Some(ref pool) = self.pool else {
            return Err(tonic::Status::unavailable(
                "database pool is not configured",
            ));
        };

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

        let mut fingerprint = in_ctx.fingerprint.trim().to_string();
        if fingerprint.is_empty() {
            fingerprint = compute_content_sha256_hex(&in_ctx.json, &in_ctx.payload);
        }

        let mut context_id = in_ctx.context_id.trim().to_string();
        if context_id.is_empty() {
            context_id = deterministic_context_id(&entity_uri, &fingerprint);
        }

        let created_at = if in_ctx.created_at_unix_ms > 0 {
            DateTime::<Utc>::from_timestamp_millis(in_ctx.created_at_unix_ms)
                .unwrap_or_else(Utc::now)
        } else {
            Utc::now()
        };

        let raw_payload = in_ctx.payload;
        let (inline_payload, payload_key_opt): (Option<Vec<u8>>, Option<String>) =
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

        let mut last_err = String::new();
        for attempt in 0..=MAX_SERIALIZATION_RETRIES {
            if attempt > 0 {
                tokio::time::sleep(retry_backoff(attempt)).await;
            }
            let res = self
                .record_entity_context_tx(
                    pool,
                    &entity_uri,
                    entity_kind_str,
                    &project_id,
                    effective_retention,
                    explicit_retention > 0,
                    &context_id,
                    context_type_enum,
                    context_type_str,
                    &in_ctx.json,
                    inline_payload.as_deref(),
                    payload_key_opt.as_deref(),
                    &fingerprint,
                    &repo_id,
                    &actor_sub,
                    &actor_uid,
                    created_at,
                )
                .await;
            match res {
                Ok(stored) => return Ok(stored),
                Err(PgAttemptErr::Retryable(msg)) if attempt < MAX_SERIALIZATION_RETRIES => {
                    last_err = msg;
                }
                Err(PgAttemptErr::Retryable(msg)) => {
                    return Err(tonic::Status::aborted(format!(
                        "record entity context aborted after retries: {msg}"
                    )));
                }
                Err(PgAttemptErr::Fatal(status)) => return Err(status),
            }
        }
        Err(tonic::Status::aborted(format!(
            "record entity context aborted after retries: {last_err}"
        )))
    }

    #[allow(clippy::too_many_arguments)]
    async fn record_entity_context_tx(
        &self,
        pool: &Pool,
        entity_uri: &str,
        entity_kind_str: &str,
        project_id: &str,
        effective_retention: i32,
        explicit_retention_override: bool,
        context_id: &str,
        context_type_enum: ContextType,
        context_type_str: &str,
        json_text: &str,
        inline_payload: Option<&[u8]>,
        payload_key_opt: Option<&str>,
        fingerprint: &str,
        repo_id: &str,
        actor_sub: &str,
        actor_uid: &str,
        created_at: DateTime<Utc>,
    ) -> Result<EntityContext, PgAttemptErr> {
        let mut client = pool
            .get()
            .await
            .map_err(|e| PgAttemptErr::Fatal(tonic::Status::internal(format!("pool get: {e}"))))?;
        let tx = client.transaction().await?;

        self.upsert_entity_tx(
            &tx,
            entity_uri,
            entity_kind_str,
            project_id,
            effective_retention,
            explicit_retention_override,
            created_at,
        )
        .await?;

        if let Some(existing) = self
            .find_context_by_fingerprint_tx(&tx, entity_uri, fingerprint)
            .await?
        {
            tx.commit().await?;
            return Ok(existing);
        }

        let insert_sql = format!(
            "INSERT INTO {} (
                entity_uri, context_id, context_type, json,
                inline_payload, payload_key, fingerprint,
                project_id, repo_id, actor_sub, actor_uid, created_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
            ON CONFLICT (entity_uri, context_id) DO NOTHING",
            self.contexts_table
        );
        let rows_affected = tx
            .execute(
                &insert_sql,
                &[
                    &entity_uri,
                    &context_id,
                    &context_type_str,
                    &json_text,
                    &inline_payload,
                    &payload_key_opt,
                    &fingerprint,
                    &project_id,
                    &repo_id,
                    &actor_sub,
                    &actor_uid,
                    &created_at,
                ],
            )
            .await?;

        let stored = if rows_affected == 0 {
            if let Some(existing) = self
                .find_context_by_id_tx(&tx, entity_uri, context_id)
                .await?
            {
                existing
            } else {
                build_entity_context(
                    entity_uri,
                    context_id,
                    context_type_enum,
                    json_text,
                    inline_payload,
                    payload_key_opt,
                    fingerprint,
                    project_id,
                    repo_id,
                    actor_sub,
                    actor_uid,
                    created_at,
                )
            }
        } else {
            build_entity_context(
                entity_uri,
                context_id,
                context_type_enum,
                json_text,
                inline_payload,
                payload_key_opt,
                fingerprint,
                project_id,
                repo_id,
                actor_sub,
                actor_uid,
                created_at,
            )
        };

        tx.commit().await?;
        Ok(stored)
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
        let Some(ref pool) = self.pool else {
            return Err(tonic::Status::unavailable(
                "database pool is not configured",
            ));
        };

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

        let created_at = if in_assoc.created_at_unix_ms > 0 {
            DateTime::<Utc>::from_timestamp_millis(in_assoc.created_at_unix_ms)
                .unwrap_or_else(Utc::now)
        } else {
            Utc::now()
        };

        let mut last_err = String::new();
        for attempt in 0..=MAX_SERIALIZATION_RETRIES {
            if attempt > 0 {
                tokio::time::sleep(retry_backoff(attempt)).await;
            }
            let res = self
                .create_association_tx(
                    pool,
                    &src,
                    src_kind_str,
                    &src_project_id,
                    &dst,
                    dst_kind_str,
                    &dst_project_id,
                    assoc_type_enum,
                    assoc_type_str,
                    created_at,
                )
                .await;
            match res {
                Ok(stored) => return Ok(stored),
                Err(PgAttemptErr::Retryable(msg)) if attempt < MAX_SERIALIZATION_RETRIES => {
                    last_err = msg;
                }
                Err(PgAttemptErr::Retryable(msg)) => {
                    return Err(tonic::Status::aborted(format!(
                        "create association aborted after retries: {msg}"
                    )));
                }
                Err(PgAttemptErr::Fatal(status)) => return Err(status),
            }
        }
        Err(tonic::Status::aborted(format!(
            "create association aborted after retries: {last_err}"
        )))
    }

    #[allow(clippy::too_many_arguments)]
    async fn create_association_tx(
        &self,
        pool: &Pool,
        src: &str,
        src_kind_str: &str,
        src_project_id: &str,
        dst: &str,
        dst_kind_str: &str,
        dst_project_id: &str,
        assoc_type_enum: AssociationType,
        assoc_type_str: &str,
        created_at: DateTime<Utc>,
    ) -> Result<EntityAssociation, PgAttemptErr> {
        let mut client = pool
            .get()
            .await
            .map_err(|e| PgAttemptErr::Fatal(tonic::Status::internal(format!("pool get: {e}"))))?;
        let tx = client.transaction().await?;

        // Upsert endpoints in deterministic URI order to prevent lock-order deadlocks.
        if src < dst {
            self.upsert_entity_tx(
                &tx,
                src,
                src_kind_str,
                src_project_id,
                self.cfg.retention_days,
                false,
                created_at,
            )
            .await?;
            self.upsert_entity_tx(
                &tx,
                dst,
                dst_kind_str,
                dst_project_id,
                self.cfg.retention_days,
                false,
                created_at,
            )
            .await?;
        } else {
            self.upsert_entity_tx(
                &tx,
                dst,
                dst_kind_str,
                dst_project_id,
                self.cfg.retention_days,
                false,
                created_at,
            )
            .await?;
            self.upsert_entity_tx(
                &tx,
                src,
                src_kind_str,
                src_project_id,
                self.cfg.retention_days,
                false,
                created_at,
            )
            .await?;
        }

        let insert_sql = format!(
            "INSERT INTO {} (source_uri, target_uri, association_type, created_at)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (source_uri, target_uri, association_type) DO NOTHING",
            self.associations_table
        );
        let rows_affected = tx
            .execute(&insert_sql, &[&src, &dst, &assoc_type_str, &created_at])
            .await?;

        let effective_time = if rows_affected == 0 {
            let select_sql = format!(
                "SELECT created_at FROM {}
                 WHERE source_uri = $1 AND target_uri = $2 AND association_type = $3",
                self.associations_table
            );
            let row = tx
                .query_one(&select_sql, &[&src, &dst, &assoc_type_str])
                .await?;
            row.get::<_, DateTime<Utc>>(0)
        } else {
            created_at
        };

        tx.commit().await?;
        Ok(EntityAssociation {
            source_uri: src.to_string(),
            target_uri: dst.to_string(),
            association_type: assoc_type_enum as i32,
            created_at_unix_ms: effective_time.timestamp_millis(),
        })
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
        let Some(ref pool) = self.pool else {
            return Err(tonic::Status::unavailable(
                "database pool is not configured",
            ));
        };

        let root_uri = format!("projects/{project_id}/commits/{commit_id}");
        let mut reachable: BTreeMap<String, usize> = BTreeMap::new();
        reachable.insert(root_uri.clone(), 0);
        let mut frontier = vec![root_uri.clone()];

        for hop in 0..2 {
            if frontier.is_empty() {
                break;
            }
            let edges = self
                .query_incident_associations(pool, &frontier)
                .await
                .map_err(|e| {
                    tonic::Status::internal(format!("query provenance associations: {e}"))
                })?;
            let mut next_frontier = Vec::new();
            for edge in edges {
                if reachable.contains_key(&edge.source_uri)
                    && !reachable.contains_key(&edge.target_uri)
                {
                    reachable.insert(edge.target_uri.clone(), hop + 1);
                    next_frontier.push(edge.target_uri.clone());
                }
                if reachable.contains_key(&edge.target_uri)
                    && !reachable.contains_key(&edge.source_uri)
                {
                    reachable.insert(edge.source_uri.clone(), hop + 1);
                    next_frontier.push(edge.source_uri.clone());
                }
            }
            next_frontier.sort();
            frontier = next_frontier;
        }

        let sorted_uris: Vec<String> = reachable.keys().cloned().collect();
        let entities = self
            .load_entities_by_uri(pool, &sorted_uris)
            .await
            .map_err(|e| tonic::Status::internal(format!("load provenance entities: {e}")))?;
        let contexts = self
            .load_contexts_by_uri(pool, &sorted_uris, req.include_payloads)
            .await
            .map_err(|e| tonic::Status::internal(format!("load provenance contexts: {e}")))?;
        let associations = self
            .load_subgraph_associations(pool, &sorted_uris, &reachable)
            .await
            .map_err(|e| tonic::Status::internal(format!("load subgraph associations: {e}")))?;

        Ok(GetCommitProvenanceResponse {
            entity_uri: root_uri,
            entities,
            contexts,
            associations,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn upsert_entity_tx(
        &self,
        tx: &PooledTransaction<'_>,
        entity_uri: &str,
        kind_str: &str,
        project_id: &str,
        retention_days: i32,
        explicit_retention_override: bool,
        created_at: DateTime<Utc>,
    ) -> Result<(), PgAttemptErr> {
        let select_sql = format!(
            "SELECT kind, project_id, retention_days FROM {} WHERE entity_uri = $1",
            self.entities_table
        );
        let maybe_row = tx.query_opt(&select_sql, &[&entity_uri]).await?;
        let Some(row) = maybe_row else {
            let insert_sql = format!(
                "INSERT INTO {} (entity_uri, kind, project_id, retention_days, created_at)
                 VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT (entity_uri) DO NOTHING",
                self.entities_table
            );
            let ret_i64 = i64::from(retention_days);
            tx.execute(
                &insert_sql,
                &[&entity_uri, &kind_str, &project_id, &ret_i64, &created_at],
            )
            .await?;
            return Ok(());
        };

        let existing_kind: String = row.get(0);
        let existing_project: String = row.get(1);
        let existing_retention: i64 = row.get(2);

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
            let update_sql = format!(
                "UPDATE {} SET kind = $2, project_id = $3, retention_days = $4 WHERE entity_uri = $1",
                self.entities_table
            );
            tx.execute(
                &update_sql,
                &[&entity_uri, &new_kind, &new_project, &new_retention],
            )
            .await?;
        }
        Ok(())
    }

    async fn find_context_by_fingerprint_tx(
        &self,
        tx: &PooledTransaction<'_>,
        entity_uri: &str,
        fingerprint: &str,
    ) -> Result<Option<EntityContext>, PgAttemptErr> {
        let query = format!(
            "SELECT entity_uri, context_id, context_type, json, inline_payload, payload_key,
                    fingerprint, project_id, repo_id, actor_sub, actor_uid, created_at
             FROM {}
             WHERE entity_uri = $1 AND fingerprint = $2
             ORDER BY created_at ASC, context_id ASC
             LIMIT 1",
            self.contexts_table
        );
        match tx.query_opt(&query, &[&entity_uri, &fingerprint]).await? {
            Some(row) => scan_context_row(&row).map(Some),
            None => Ok(None),
        }
    }

    async fn find_context_by_id_tx(
        &self,
        tx: &PooledTransaction<'_>,
        entity_uri: &str,
        context_id: &str,
    ) -> Result<Option<EntityContext>, PgAttemptErr> {
        let query = format!(
            "SELECT entity_uri, context_id, context_type, json, inline_payload, payload_key,
                    fingerprint, project_id, repo_id, actor_sub, actor_uid, created_at
             FROM {}
             WHERE entity_uri = $1 AND context_id = $2",
            self.contexts_table
        );
        match tx.query_opt(&query, &[&entity_uri, &context_id]).await? {
            Some(row) => scan_context_row(&row).map(Some),
            None => Ok(None),
        }
    }

    async fn query_incident_associations(
        &self,
        pool: &Pool,
        uris: &[String],
    ) -> Result<Vec<EntityAssociation>, String> {
        if uris.is_empty() {
            return Ok(Vec::new());
        }
        let placeholders = build_placeholders(uris.len());
        let params: Vec<&(dyn ToSql + Sync)> =
            uris.iter().map(|u| u as &(dyn ToSql + Sync)).collect();

        let out_sql = format!(
            "SELECT source_uri, target_uri, association_type, created_at
             FROM {}
             WHERE source_uri IN ({placeholders})",
            self.associations_table
        );
        let mut edges = self.query_associations_sql(pool, &out_sql, &params).await?;

        let in_sql = format!(
            "SELECT source_uri, target_uri, association_type, created_at
             FROM {}
             WHERE target_uri IN ({placeholders})",
            self.associations_table
        );
        let in_edges = self.query_associations_sql(pool, &in_sql, &params).await?;
        edges.extend(in_edges);
        Ok(edges)
    }

    async fn load_subgraph_associations(
        &self,
        pool: &Pool,
        sorted_uris: &[String],
        reachable: &BTreeMap<String, usize>,
    ) -> Result<Vec<EntityAssociation>, String> {
        if sorted_uris.is_empty() {
            return Ok(Vec::new());
        }
        let placeholders = build_placeholders(sorted_uris.len());
        let params: Vec<&(dyn ToSql + Sync)> = sorted_uris
            .iter()
            .map(|u| u as &(dyn ToSql + Sync))
            .collect();
        let query = format!(
            "SELECT source_uri, target_uri, association_type, created_at
             FROM {}
             WHERE source_uri IN ({placeholders})
             ORDER BY created_at ASC, source_uri ASC, target_uri ASC, association_type ASC",
            self.associations_table
        );
        let candidates = self.query_associations_sql(pool, &query, &params).await?;
        Ok(candidates
            .into_iter()
            .filter(|a| reachable.contains_key(&a.target_uri))
            .collect())
    }

    async fn query_associations_sql(
        &self,
        pool: &Pool,
        query: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Vec<EntityAssociation>, String> {
        let client = pool.get().await.map_err(|e| e.to_string())?;
        let rows = client
            .query(query, params)
            .await
            .map_err(|e| e.to_string())?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let source_uri: String = row.get(0);
            let target_uri: String = row.get(1);
            let assoc_type_str: String = row.get(2);
            let created_at: DateTime<Utc> = row.get(3);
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

    async fn load_entities_by_uri(
        &self,
        pool: &Pool,
        sorted_uris: &[String],
    ) -> Result<Vec<Entity>, String> {
        if sorted_uris.is_empty() {
            return Ok(Vec::new());
        }
        let placeholders = build_placeholders(sorted_uris.len());
        let params: Vec<&(dyn ToSql + Sync)> = sorted_uris
            .iter()
            .map(|u| u as &(dyn ToSql + Sync))
            .collect();
        let query = format!(
            "SELECT entity_uri, kind, project_id, retention_days, created_at
             FROM {}
             WHERE entity_uri IN ({placeholders})
             ORDER BY entity_uri ASC",
            self.entities_table
        );
        let client = pool.get().await.map_err(|e| e.to_string())?;
        let rows = client
            .query(&query, &params)
            .await
            .map_err(|e| e.to_string())?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let entity_uri: String = row.get(0);
            let kind_str: String = row.get(1);
            let project_id: String = row.get(2);
            let retention_days: i64 = row.get(3);
            let created_at: DateTime<Utc> = row.get(4);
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

    async fn load_contexts_by_uri(
        &self,
        pool: &Pool,
        sorted_uris: &[String],
        include_payloads: bool,
    ) -> Result<Vec<EntityContext>, String> {
        if sorted_uris.is_empty() {
            return Ok(Vec::new());
        }
        let placeholders = build_placeholders(sorted_uris.len());
        let params: Vec<&(dyn ToSql + Sync)> = sorted_uris
            .iter()
            .map(|u| u as &(dyn ToSql + Sync))
            .collect();
        let query = format!(
            "SELECT entity_uri, context_id, context_type, json, inline_payload, payload_key,
                    fingerprint, project_id, repo_id, actor_sub, actor_uid, created_at
             FROM {}
             WHERE entity_uri IN ({placeholders})
             ORDER BY created_at ASC, entity_uri ASC, context_id ASC",
            self.contexts_table
        );
        let client = pool.get().await.map_err(|e| e.to_string())?;
        let rows = client
            .query(&query, &params)
            .await
            .map_err(|e| e.to_string())?;
        let mut contexts = Vec::with_capacity(rows.len());
        for row in rows {
            let ec = scan_context_row(&row).map_err(|e| match e {
                PgAttemptErr::Retryable(m) => m,
                PgAttemptErr::Fatal(s) => s.message().to_string(),
            })?;
            contexts.push(ec);
        }

        if include_payloads {
            let mut cache: HashMap<String, Vec<u8>> = HashMap::new();
            for c in &mut contexts {
                if !c.payload_key.is_empty() && c.payload.is_empty() {
                    let Some(ref payloads) = self.payloads else {
                        return Err(format!(
                            "payload store not configured to load {:?}",
                            c.payload_key
                        ));
                    };
                    if let Some(bytes) = cache.get(&c.payload_key) {
                        c.payload = bytes.clone();
                    } else {
                        let raw = payloads
                            .get(&c.payload_key)
                            .await
                            .map_err(|e| e.to_string())?;
                        cache.insert(c.payload_key.clone(), raw.clone());
                        c.payload = raw;
                    }
                }
            }
        }
        Ok(contexts)
    }
}

fn scan_context_row(row: &Row) -> Result<EntityContext, PgAttemptErr> {
    let entity_uri: String = row.get(0);
    let context_id: String = row.get(1);
    let context_type_str: String = row.get(2);
    let json: String = row.get(3);
    let inline_payload: Option<Vec<u8>> = row.get(4);
    let payload_key: Option<String> = row.get(5);
    let fingerprint: String = row.get(6);
    let project_id: String = row.get(7);
    let repo_id: String = row.get(8);
    let actor_sub: String = row.get(9);
    let actor_uid: String = row.get(10);
    let created_at: DateTime<Utc> = row.get(11);

    let ct = parse_context_type(&context_type_str)
        .map_err(|e| PgAttemptErr::Fatal(tonic::Status::internal(e)))?;

    Ok(EntityContext {
        entity_uri,
        context_id,
        context_type: ct as i32,
        json,
        payload: inline_payload.unwrap_or_default(),
        payload_key: payload_key.unwrap_or_default(),
        fingerprint,
        project_id,
        repo_id,
        actor_sub,
        actor_uid,
        created_at_unix_ms: created_at.timestamp_millis(),
    })
}

#[allow(clippy::too_many_arguments)]
fn build_entity_context(
    entity_uri: &str,
    context_id: &str,
    context_type: ContextType,
    json_text: &str,
    inline_payload: Option<&[u8]>,
    payload_key_opt: Option<&str>,
    fingerprint: &str,
    project_id: &str,
    repo_id: &str,
    actor_sub: &str,
    actor_uid: &str,
    created_at: DateTime<Utc>,
) -> EntityContext {
    EntityContext {
        entity_uri: entity_uri.to_string(),
        context_id: context_id.to_string(),
        context_type: context_type as i32,
        json: json_text.to_string(),
        payload: inline_payload.map(ToOwned::to_owned).unwrap_or_default(),
        payload_key: payload_key_opt.map(ToOwned::to_owned).unwrap_or_default(),
        fingerprint: fingerprint.to_string(),
        project_id: project_id.to_string(),
        repo_id: repo_id.to_string(),
        actor_sub: actor_sub.to_string(),
        actor_uid: actor_uid.to_string(),
        created_at_unix_ms: created_at.timestamp_millis(),
    }
}

fn build_placeholders(n: usize) -> String {
    (1..=n)
        .map(|i| format!("${i}"))
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sslmode_extraction_and_normalization() {
        let (dsn, mode) = extract_and_normalize_dsn_sslmode(
            "postgres://postgres@127.0.0.1:5432/jjserver?sslmode=disable",
        )
        .unwrap();
        assert_eq!(mode, Some(PgSslMode::Disable));
        assert!(dsn.contains("sslmode=disable"));

        let (dsn, mode) = extract_and_normalize_dsn_sslmode(
            "postgres://postgres@db.example:5432/jjserver?sslmode=verify-full",
        )
        .unwrap();
        assert_eq!(mode, Some(PgSslMode::VerifyFull));
        assert!(dsn.contains("sslmode=require"));

        let (dsn, mode) = extract_and_normalize_dsn_sslmode(
            "host=127.0.0.1 port=5432 dbname=jjserver sslmode=verify-ca",
        )
        .unwrap();
        assert_eq!(mode, Some(PgSslMode::VerifyCa));
        assert!(dsn.contains("sslmode=require"));

        assert!(extract_and_normalize_dsn_sslmode(
            "postgres://postgres@127.0.0.1:5432/jjserver?sslmode=bogus"
        )
        .is_err());
    }

    #[test]
    fn placeholders_builder() {
        assert_eq!(build_placeholders(1), "$1");
        assert_eq!(build_placeholders(3), "$1, $2, $3");
    }
}
