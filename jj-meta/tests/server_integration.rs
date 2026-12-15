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

//! Integration tests for `jj-meta` gRPC (`jjserver.v1.Provenance` +
//! `grpc.health.v1.Health`), HTTP probes (`/healthz`, `/readyz`, `/graphz`),
//! full `jj_meta::run(...)` lifecycle against a stateful mock Spanner Graph
//! server, and optional live PostgreSQL 17 E2E verification.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine as _;
use jj_meta::config::CliConfig;
use jj_meta::migrations;
use jj_meta::payload::{self, LocalPayloadStore, PayloadStore};
use jj_meta::server::{
    build_grpc_router, build_http_router, serve_listener_with_graceful_shutdown, ListenerOptions,
    ProvenanceService,
};
use jj_meta::spanner_proto::google::longrunning::operations_server::{
    Operations, OperationsServer,
};
use jj_meta::spanner_proto::google::longrunning::{GetOperationRequest, Operation};
use jj_meta::spanner_proto::google::spanner::admin::database::v1::database_admin_server::{
    DatabaseAdmin, DatabaseAdminServer,
};
use jj_meta::spanner_proto::google::spanner::admin::database::v1::{
    GetDatabaseDdlRequest, GetDatabaseDdlResponse, UpdateDatabaseDdlRequest,
};
use jj_meta::spanner_proto::google::spanner::v1::spanner_server::{Spanner, SpannerServer};
use jj_meta::spanner_proto::google::spanner::v1::{
    struct_type, BeginTransactionRequest, CommitRequest, CommitResponse, CreateSessionRequest,
    DeleteSessionRequest, ExecuteBatchDmlRequest, ExecuteBatchDmlResponse, ExecuteSqlRequest,
    GetSessionRequest, PartialResultSet, ResultSet, ResultSetMetadata, RollbackRequest, Session,
    StructType, Transaction, Type, TypeCode,
};
use jj_meta::store::postgres::create_pg_pool;
use jj_meta::store::spanner_graph::SpannerGraphStats;
use jj_meta::store::{Store, StoreConfig};
use jjserver_proto::jjserver::v1::provenance_client::ProvenanceClient;
use jjserver_proto::jjserver::v1::provenance_server::ProvenanceServer;
use jjserver_proto::jjserver::v1::{
    AssociationType, ContextType, CreateAssociationRequest, EntityAssociation, EntityContext,
    EntityKind, GetCommitProvenanceRequest, RecordEntityContextRequest,
};
use prost_types::{value, Struct as ProtoStruct, Timestamp, Value as ProtoValue};
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch, Mutex as AsyncMutex};
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::server::NamedService;
use tonic::transport::Server;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;
use tonic_health::pb::HealthCheckRequest;

fn spanner_type(code: TypeCode) -> Type {
    Type {
        code: code as i32,
        ..Default::default()
    }
}

fn encode_string(s: &str) -> ProtoValue {
    ProtoValue {
        kind: Some(value::Kind::StringValue(s.to_string())),
    }
}

fn encode_opt_string(s: Option<&str>) -> ProtoValue {
    match s {
        Some(v) => encode_string(v),
        None => encode_null(),
    }
}

fn encode_i64(n: i64) -> ProtoValue {
    encode_string(&n.to_string())
}

fn encode_opt_bytes(b: Option<&[u8]>) -> ProtoValue {
    match b {
        Some(v) => encode_string(&BASE64_STANDARD.encode(v)),
        None => encode_null(),
    }
}

fn encode_null() -> ProtoValue {
    ProtoValue {
        kind: Some(value::Kind::NullValue(0)),
    }
}

fn param_str(params: &Option<ProtoStruct>, name: &str) -> String {
    params
        .as_ref()
        .and_then(|s| s.fields.get(name))
        .and_then(|v| match &v.kind {
            Some(value::Kind::StringValue(s)) => Some(s.clone()),
            _ => None,
        })
        .unwrap_or_default()
}

fn param_opt_str(params: &Option<ProtoStruct>, name: &str) -> Option<String> {
    params
        .as_ref()
        .and_then(|s| s.fields.get(name))
        .and_then(|v| match &v.kind {
            Some(value::Kind::StringValue(s)) => Some(s.clone()),
            _ => None,
        })
}

fn param_opt_bytes(params: &Option<ProtoStruct>, name: &str) -> Option<Vec<u8>> {
    param_opt_str(params, name).and_then(|b64| BASE64_STANDARD.decode(b64).ok())
}

fn param_i64(params: &Option<ProtoStruct>, name: &str) -> i64 {
    param_str(params, name).parse().unwrap_or(0)
}

fn param_str_list(params: &Option<ProtoStruct>, name: &str) -> Vec<String> {
    params
        .as_ref()
        .and_then(|s| s.fields.get(name))
        .and_then(|v| match &v.kind {
            Some(value::Kind::ListValue(lv)) => Some(
                lv.values
                    .iter()
                    .filter_map(|item| match &item.kind {
                        Some(value::Kind::StringValue(s)) => Some(s.clone()),
                        _ => None,
                    })
                    .collect(),
            ),
            _ => None,
        })
        .unwrap_or_default()
}

fn make_fields(count: usize) -> StructType {
    StructType {
        fields: (0..count)
            .map(|i| struct_type::Field {
                name: format!("c{i}"),
                r#type: Some(spanner_type(TypeCode::String)),
            })
            .collect(),
    }
}

#[derive(Clone, Debug)]
struct MockEntityRow {
    entity_uri: String,
    entity_kind: String,
    project_id: String,
    retention_days: i64,
    created_at: String,
}

#[derive(Clone, Debug)]
struct MockContextRow {
    entity_uri: String,
    context_id: String,
    context_type: String,
    json: String,
    inline_payload: Option<Vec<u8>>,
    payload_uri: Option<String>,
    fingerprint: String,
    project_id: String,
    repo_id: String,
    actor_sub: String,
    actor_uid: String,
    created_at: String,
}

#[derive(Clone, Debug)]
struct MockAssocRow {
    src: String,
    dst: String,
    assoc_type: String,
    created_at: String,
}

#[derive(Default)]
struct StatefulMockDb {
    ddl_stmts: Vec<String>,
    entities: BTreeMap<String, MockEntityRow>,
    contexts: Vec<MockContextRow>,
    assocs: Vec<MockAssocRow>,
}

#[derive(Clone, Default)]
struct StatefulMockSpanner {
    db: Arc<AsyncMutex<StatefulMockDb>>,
}

impl StatefulMockSpanner {
    const COMMIT_TS: &'static str = "2026-12-02T03:00:00Z";
    const COMMIT_TS_SECS: i64 = 1_796_180_400;

    async fn spawn(self) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = TcpListenerStream::new(listener);
        tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(SpannerServer::new(self.clone()))
                .add_service(DatabaseAdminServer::new(self.clone()))
                .add_service(OperationsServer::new(self))
                .serve_with_incoming(incoming)
                .await;
        });
        addr
    }
}

#[tonic::async_trait]
impl DatabaseAdmin for StatefulMockSpanner {
    async fn update_database_ddl(
        &self,
        request: tonic::Request<UpdateDatabaseDdlRequest>,
    ) -> Result<tonic::Response<Operation>, tonic::Status> {
        let req = request.into_inner();
        let mut db = self.db.lock().await;
        db.ddl_stmts = req.statements;
        Ok(tonic::Response::new(Operation {
            name: "instances/default/databases/jjserver/operations/ddl-1".into(),
            done: true,
            ..Default::default()
        }))
    }

    async fn get_database_ddl(
        &self,
        _request: tonic::Request<GetDatabaseDdlRequest>,
    ) -> Result<tonic::Response<GetDatabaseDdlResponse>, tonic::Status> {
        let db = self.db.lock().await;
        Ok(tonic::Response::new(GetDatabaseDdlResponse {
            statements: db.ddl_stmts.clone(),
            ..Default::default()
        }))
    }
}

#[tonic::async_trait]
impl Operations for StatefulMockSpanner {
    async fn get_operation(
        &self,
        request: tonic::Request<GetOperationRequest>,
    ) -> Result<tonic::Response<Operation>, tonic::Status> {
        Ok(tonic::Response::new(Operation {
            name: request.into_inner().name,
            done: true,
            ..Default::default()
        }))
    }
}

#[tonic::async_trait]
impl Spanner for StatefulMockSpanner {
    type ExecuteStreamingSqlStream = ReceiverStream<Result<PartialResultSet, tonic::Status>>;

    async fn create_session(
        &self,
        request: tonic::Request<CreateSessionRequest>,
    ) -> Result<tonic::Response<Session>, tonic::Status> {
        let req = request.into_inner();
        Ok(tonic::Response::new(Session {
            name: format!("{}/sessions/mux-1", req.database),
            multiplexed: true,
            ..Default::default()
        }))
    }

    async fn get_session(
        &self,
        request: tonic::Request<GetSessionRequest>,
    ) -> Result<tonic::Response<Session>, tonic::Status> {
        Ok(tonic::Response::new(Session {
            name: request.into_inner().name,
            multiplexed: true,
            ..Default::default()
        }))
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
        let sql = req.sql.trim();
        let mut db = self.db.lock().await;

        if sql.starts_with("INSERT INTO MetaEntities") {
            let uri = param_str(&req.params, "entity_uri");
            let created_at = param_opt_str(&req.params, "created_at")
                .unwrap_or_else(|| Self::COMMIT_TS.to_string());
            db.entities.insert(
                uri.clone(),
                MockEntityRow {
                    entity_uri: uri,
                    entity_kind: param_str(&req.params, "entity_kind"),
                    project_id: param_str(&req.params, "project_id"),
                    retention_days: param_i64(&req.params, "retention_days"),
                    created_at,
                },
            );
        } else if sql.starts_with("UPDATE MetaEntities") {
            let uri = param_str(&req.params, "entity_uri");
            if let Some(ent) = db.entities.get_mut(&uri) {
                ent.entity_kind = param_str(&req.params, "entity_kind");
                ent.project_id = param_str(&req.params, "project_id");
                ent.retention_days = param_i64(&req.params, "retention_days");
            }
        } else if sql.starts_with("INSERT INTO MetaContexts") {
            let created_at = param_opt_str(&req.params, "created_at")
                .unwrap_or_else(|| Self::COMMIT_TS.to_string());
            db.contexts.push(MockContextRow {
                entity_uri: param_str(&req.params, "entity_uri"),
                context_id: param_str(&req.params, "context_id"),
                context_type: param_str(&req.params, "context_type"),
                json: param_str(&req.params, "json"),
                inline_payload: param_opt_bytes(&req.params, "inline_payload"),
                payload_uri: param_opt_str(&req.params, "payload_uri"),
                fingerprint: param_str(&req.params, "fingerprint"),
                project_id: param_str(&req.params, "project_id"),
                repo_id: param_str(&req.params, "repo_id"),
                actor_sub: param_str(&req.params, "actor_sub"),
                actor_uid: param_str(&req.params, "actor_uid"),
                created_at,
            });
        } else if sql.starts_with("INSERT INTO MetaAssociations") {
            let created_at = param_opt_str(&req.params, "created_at")
                .unwrap_or_else(|| Self::COMMIT_TS.to_string());
            db.assocs.push(MockAssocRow {
                src: param_str(&req.params, "src"),
                dst: param_str(&req.params, "dst"),
                assoc_type: param_str(&req.params, "assoc_type"),
                created_at,
            });
        }

        Ok(tonic::Response::new(ResultSet {
            metadata: Some(ResultSetMetadata {
                transaction: Some(Transaction {
                    id: b"rw-tx-1".to_vec(),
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
        let sql = req.sql.trim();
        let db = self.db.lock().await;
        let (tx, rx) = tokio::sync::mpsc::channel(4);

        let part = if sql == "SELECT 1" {
            PartialResultSet {
                metadata: Some(ResultSetMetadata {
                    row_type: Some(make_fields(1)),
                    ..Default::default()
                }),
                values: vec![encode_i64(1)],
                last: true,
                ..Default::default()
            }
        } else if sql.contains("RETURN COUNT(") {
            let count = if sql.contains("(e:Entity)") {
                db.entities.len() as i64
            } else if sql.contains("(c:Context)") || sql.contains(":HAS_CONTEXT") {
                db.contexts.len() as i64
            } else {
                db.assocs.len() as i64
            };
            PartialResultSet {
                metadata: Some(ResultSetMetadata {
                    row_type: Some(make_fields(1)),
                    ..Default::default()
                }),
                values: vec![encode_i64(count)],
                last: true,
                ..Default::default()
            }
        } else if sql.contains("FROM MetaEntities") && sql.contains("entity_uri = @entity_uri") {
            let uri = param_str(&req.params, "entity_uri");
            let values = if let Some(ent) = db.entities.get(&uri) {
                vec![
                    encode_string(&ent.entity_kind),
                    encode_string(&ent.project_id),
                    encode_i64(ent.retention_days),
                ]
            } else {
                vec![]
            };
            PartialResultSet {
                metadata: Some(ResultSetMetadata {
                    row_type: Some(make_fields(3)),
                    transaction: Some(Transaction {
                        id: b"rw-tx-1".to_vec(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                values,
                last: true,
                ..Default::default()
            }
        } else if sql.contains("FROM MetaContexts") && sql.contains("fingerprint = @fingerprint") {
            let uri = param_str(&req.params, "entity_uri");
            let fp = param_str(&req.params, "fingerprint");
            let values = db
                .contexts
                .iter()
                .find(|c| c.entity_uri == uri && c.fingerprint == fp)
                .map(|c| {
                    vec![
                        encode_string(&c.entity_uri),
                        encode_string(&c.context_id),
                        encode_string(&c.context_type),
                        encode_string(&c.json),
                        encode_opt_bytes(c.inline_payload.as_deref()),
                        encode_opt_string(c.payload_uri.as_deref()),
                        encode_string(&c.fingerprint),
                        encode_string(&c.project_id),
                        encode_string(&c.repo_id),
                        encode_string(&c.actor_sub),
                        encode_string(&c.actor_uid),
                        encode_string(&c.created_at),
                    ]
                })
                .unwrap_or_default();
            PartialResultSet {
                metadata: Some(ResultSetMetadata {
                    row_type: Some(make_fields(12)),
                    transaction: Some(Transaction {
                        id: b"rw-tx-1".to_vec(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                values,
                last: true,
                ..Default::default()
            }
        } else if sql.contains("FROM MetaContexts") && sql.contains("context_id = @context_id") {
            let uri = param_str(&req.params, "entity_uri");
            let cid = param_str(&req.params, "context_id");
            let values = db
                .contexts
                .iter()
                .find(|c| c.entity_uri == uri && c.context_id == cid)
                .map(|c| {
                    vec![
                        encode_string(&c.entity_uri),
                        encode_string(&c.context_id),
                        encode_string(&c.context_type),
                        encode_string(&c.json),
                        encode_opt_bytes(c.inline_payload.as_deref()),
                        encode_opt_string(c.payload_uri.as_deref()),
                        encode_string(&c.fingerprint),
                        encode_string(&c.project_id),
                        encode_string(&c.repo_id),
                        encode_string(&c.actor_sub),
                        encode_string(&c.actor_uid),
                        encode_string(&c.created_at),
                    ]
                })
                .unwrap_or_default();
            PartialResultSet {
                metadata: Some(ResultSetMetadata {
                    row_type: Some(make_fields(12)),
                    transaction: Some(Transaction {
                        id: b"rw-tx-1".to_vec(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                values,
                last: true,
                ..Default::default()
            }
        } else if sql.contains("FROM MetaAssociations") && sql.contains("src_entity_uri = @src") {
            let src = param_str(&req.params, "src");
            let dst = param_str(&req.params, "dst");
            let at = param_str(&req.params, "assoc_type");
            let values = db
                .assocs
                .iter()
                .find(|a| a.src == src && a.dst == dst && a.assoc_type == at)
                .map(|a| vec![encode_string(&a.created_at)])
                .unwrap_or_default();
            PartialResultSet {
                metadata: Some(ResultSetMetadata {
                    row_type: Some(make_fields(1)),
                    transaction: Some(Transaction {
                        id: b"rw-tx-1".to_vec(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                values,
                last: true,
                ..Default::default()
            }
        } else if sql.contains("MATCH (root:Entity") {
            let root = param_str(&req.params, "uri");
            let mut visited = BTreeSet::new();
            if db.entities.contains_key(&root) {
                visited.insert(root.clone());
                let mut frontier = vec![root];
                for _ in 0..2 {
                    let mut next = Vec::new();
                    for a in &db.assocs {
                        if frontier.contains(&a.src) && visited.insert(a.dst.clone()) {
                            next.push(a.dst.clone());
                        }
                        if frontier.contains(&a.dst) && visited.insert(a.src.clone()) {
                            next.push(a.src.clone());
                        }
                    }
                    frontier = next;
                }
            }
            let mut values = Vec::new();
            for uri in visited {
                if let Some(ent) = db.entities.get(&uri) {
                    values.push(encode_string(&ent.entity_uri));
                    values.push(encode_string(&ent.entity_kind));
                    values.push(encode_string(&ent.project_id));
                    values.push(encode_i64(ent.retention_days));
                    values.push(encode_string(&ent.created_at));
                }
            }
            PartialResultSet {
                metadata: Some(ResultSetMetadata {
                    row_type: Some(make_fields(5)),
                    transaction: Some(Transaction {
                        id: b"ro-snap-1".to_vec(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                values,
                last: true,
                ..Default::default()
            }
        } else if sql.contains("MATCH (e:Entity)-[:HAS_CONTEXT]") {
            let uris: BTreeSet<String> = param_str_list(&req.params, "uris").into_iter().collect();
            let mut values = Vec::new();
            for c in &db.contexts {
                if uris.contains(&c.entity_uri) {
                    values.push(encode_string(&c.entity_uri));
                    values.push(encode_string(&c.context_id));
                    values.push(encode_string(&c.context_type));
                    values.push(encode_string(&c.json));
                    values.push(encode_opt_bytes(c.inline_payload.as_deref()));
                    values.push(encode_opt_string(c.payload_uri.as_deref()));
                    values.push(encode_string(&c.fingerprint));
                    values.push(encode_string(&c.project_id));
                    values.push(encode_string(&c.repo_id));
                    values.push(encode_string(&c.actor_sub));
                    values.push(encode_string(&c.actor_uid));
                    values.push(encode_string(&c.created_at));
                }
            }
            PartialResultSet {
                metadata: Some(ResultSetMetadata {
                    row_type: Some(make_fields(12)),
                    ..Default::default()
                }),
                values,
                last: true,
                ..Default::default()
            }
        } else if sql.contains("MATCH (src:Entity)-[a:ASSOCIATED_WITH]") {
            let uris: BTreeSet<String> = param_str_list(&req.params, "uris").into_iter().collect();
            let mut values = Vec::new();
            for a in &db.assocs {
                if uris.contains(&a.src) && uris.contains(&a.dst) {
                    values.push(encode_string(&a.src));
                    values.push(encode_string(&a.dst));
                    values.push(encode_string(&a.assoc_type));
                    values.push(encode_string(&a.created_at));
                }
            }
            PartialResultSet {
                metadata: Some(ResultSetMetadata {
                    row_type: Some(make_fields(4)),
                    ..Default::default()
                }),
                values,
                last: true,
                ..Default::default()
            }
        } else {
            PartialResultSet {
                metadata: Some(ResultSetMetadata {
                    row_type: Some(make_fields(0)),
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
        Ok(tonic::Response::new(CommitResponse {
            commit_timestamp: Some(Timestamp {
                seconds: Self::COMMIT_TS_SECS,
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

fn free_tcp_addr() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind free port");
    let addr = listener.local_addr().expect("local_addr");
    addr.to_string()
}

#[tokio::test]
async fn zero_unimplemented_provenance_rpcs_and_health_probes() {
    assert_eq!(
        <ProvenanceServer<ProvenanceService> as NamedService>::NAME,
        "jjserver.v1.Provenance"
    );

    let store = Arc::new(Store::new_postgres(None, None, StoreConfig::default()).unwrap());
    let (grpc_router, _health) = build_grpc_router(store.clone(), None).await;
    let http_router = build_http_router(store);

    let grpc_lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = grpc_lis.local_addr().unwrap();
    let http_lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_lis.local_addr().unwrap();

    let (stop_tx, stop_rx) = watch::channel(false);
    let stop_http = stop_rx.clone();

    let grpc_task = tokio::spawn(async move {
        let _ = serve_listener_with_graceful_shutdown(
            grpc_lis,
            grpc_router,
            ListenerOptions::grpc_h2c(),
            stop_rx,
            Duration::from_secs(2),
        )
        .await;
    });
    let http_task = tokio::spawn(async move {
        let _ = serve_listener_with_graceful_shutdown(
            http_lis,
            http_router,
            ListenerOptions::http_probe(),
            stop_http,
            Duration::from_secs(2),
        )
        .await;
    });

    let endpoint = format!("http://{grpc_addr}");
    let health_channel = tonic::transport::Channel::from_shared(endpoint.clone())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut health = HealthClient::new(health_channel);
    for svc in ["", "jjserver.v1.Provenance"] {
        let resp = health
            .check(HealthCheckRequest {
                service: svc.to_string(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.status, ServingStatus::Serving as i32);
    }

    let mut client = ProvenanceClient::connect(endpoint).await.unwrap();

    let rec_err = client
        .record_entity_context(RecordEntityContextRequest::default())
        .await
        .unwrap_err();
    assert_ne!(rec_err.code(), tonic::Code::Unimplemented);
    assert_eq!(rec_err.code(), tonic::Code::InvalidArgument);

    let assoc_err = client
        .create_association(CreateAssociationRequest::default())
        .await
        .unwrap_err();
    assert_ne!(assoc_err.code(), tonic::Code::Unimplemented);
    assert_eq!(assoc_err.code(), tonic::Code::InvalidArgument);

    let prov_err = client
        .get_commit_provenance(GetCommitProvenanceRequest::default())
        .await
        .unwrap_err();
    assert_ne!(prov_err.code(), tonic::Code::Unimplemented);
    assert_eq!(prov_err.code(), tonic::Code::InvalidArgument);

    let http_client = reqwest::Client::new();
    let healthz = http_client
        .get(format!("http://{http_addr}/healthz"))
        .send()
        .await
        .unwrap();
    assert_eq!(healthz.status(), reqwest::StatusCode::OK);
    assert_eq!(healthz.text().await.unwrap(), "ok\n");

    let readyz = http_client
        .get(format!("http://{http_addr}/readyz"))
        .send()
        .await
        .unwrap();
    assert_eq!(readyz.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);

    let graphz = http_client
        .get(format!("http://{http_addr}/graphz"))
        .send()
        .await
        .unwrap();
    assert_eq!(graphz.status(), reqwest::StatusCode::NOT_FOUND);

    let _ = stop_tx.send(true);
    let _ = tokio::join!(grpc_task, http_task);
}

#[tokio::test]
async fn run_spanner_graph_migrate_only_and_live_h2c_e2e() {
    let mock = StatefulMockSpanner::default();
    let spanner_addr = mock.clone().spawn().await;
    let blob_dir = tempfile::Builder::new()
        .prefix("jjmeta-run-e2e-")
        .tempdir()
        .unwrap();

    let base_env: HashMap<String, String> = HashMap::from([
        ("DB_DRIVER".into(), "spanner-graph".into()),
        ("SPANNER_ENDPOINT".into(), format!("http://{spanner_addr}")),
        (
            "SPANNER_DATABASE".into(),
            "instances/default/databases/jjserver".into(),
        ),
        ("PAYLOAD_STORE_BACKEND".into(), "local".into()),
        (
            "LOCAL_BLOB_DIR".into(),
            blob_dir.path().to_str().unwrap().to_string(),
        ),
    ]);
    let getenv = {
        let env = base_env.clone();
        move |k: &str| env.get(k).cloned()
    };

    // 1. Run --migrate-only against mock Spanner Graph server.
    let migrate_cfg = CliConfig::parse_from_args_and_env(["--migrate-only"], &getenv).unwrap();
    jj_meta::run(migrate_cfg, &getenv, std::future::pending())
        .await
        .expect("migrate-only spanner-graph");
    assert_eq!(mock.db.lock().await.ddl_stmts.len(), 7);

    // 2. Start live dual-port gRPC (h2c) + HTTP probe server via jj_meta::run.
    let grpc_addr = free_tcp_addr();
    let http_addr = free_tcp_addr();
    let serve_cfg = CliConfig::parse_from_args_and_env(
        [
            format!("--listen={grpc_addr}"),
            format!("--http-listen={http_addr}"),
            "--retention-days=60".to_string(),
            "--inline-threshold-bytes=32768".to_string(),
            "--orchestrator-mode=k8s".to_string(),
            "--disable-auth".to_string(),
        ],
        &getenv,
    )
    .unwrap();

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let env_for_task = base_env.clone();
    let run_handle = tokio::spawn(async move {
        jj_meta::run(serve_cfg, |k| env_for_task.get(k).cloned(), async move {
            let _ = shutdown_rx.await;
        })
        .await
    });

    let http_client = reqwest::Client::new();
    let mut ready = false;
    for _ in 0..80 {
        if let Ok(resp) = http_client
            .get(format!("http://{http_addr}/readyz"))
            .send()
            .await
        {
            if resp.status() == reqwest::StatusCode::OK
                && resp.text().await.unwrap_or_default() == "ready\n"
            {
                ready = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(ready, "timed out waiting for /readyz on {http_addr}");

    let healthz = http_client
        .get(format!("http://{http_addr}/healthz"))
        .send()
        .await
        .unwrap();
    assert_eq!(healthz.status(), reqwest::StatusCode::OK);
    assert_eq!(healthz.text().await.unwrap(), "ok\n");

    let health_channel = tonic::transport::Channel::from_shared(format!("http://{grpc_addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut health = HealthClient::new(health_channel);
    let hc = health
        .check(HealthCheckRequest {
            service: "jjserver.v1.Provenance".into(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(hc.status, ServingStatus::Serving as i32);

    let mut client = ProvenanceClient::connect(format!("http://{grpc_addr}"))
        .await
        .unwrap();

    let commit_uri = "projects/demo-workload/commits/c001";
    let inline_32k = vec![b'I'; payload::DEFAULT_INLINE_THRESHOLD_BYTES];
    let offloaded_64k: Vec<u8> = (0..65536).map(|i| ((i * 31 + 7) & 0xff) as u8).collect();

    // Record exact 32 KiB inline payload and 64 KiB offloaded payload.
    let prompt_resp = client
        .record_entity_context(RecordEntityContextRequest {
            context: Some(EntityContext {
                entity_uri: commit_uri.into(),
                context_type: ContextType::AgentPrompt as i32,
                json: r#"{"prompt_sha256":"abc123"}"#.into(),
                payload: inline_32k.clone(),
                repo_id: "demo-workload-agent-01".into(),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .context
        .unwrap();
    assert!(prompt_resp.payload_key.is_empty());
    assert_eq!(prompt_resp.payload, inline_32k);

    let traj_resp = client
        .record_entity_context(RecordEntityContextRequest {
            context: Some(EntityContext {
                entity_uri: commit_uri.into(),
                context_type: ContextType::AgentTrajectory as i32,
                json: r#"{"steps":14}"#.into(),
                payload: offloaded_64k.clone(),
                repo_id: "demo-workload-agent-01".into(),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .context
        .unwrap();
    assert!(traj_resp.payload.is_empty());
    assert!(traj_resp
        .payload_key
        .starts_with(&format!("contexts/{}/", traj_resp.context_id)));

    // Duplicate fingerprint dedup returns original context_id and updates retention_days.
    let dup_resp = client
        .record_entity_context(RecordEntityContextRequest {
            context: Some(EntityContext {
                entity_uri: commit_uri.into(),
                context_id: "should-be-deduped".into(),
                context_type: ContextType::AgentPrompt as i32,
                json: r#"{"prompt_sha256":"abc123"}"#.into(),
                payload: inline_32k.clone(),
                ..Default::default()
            }),
            retention_days: 90,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .context
        .unwrap();
    assert_eq!(dup_resp.context_id, prompt_resp.context_id);
    assert_eq!(mock.db.lock().await.entities[commit_uri].retention_days, 90);

    // Associations + idempotent timestamp + self-loop rejection.
    let task_uri = "tasks/task-01";
    let actor_uri = "actors/uid-agent-01";
    let a1 = client
        .create_association(CreateAssociationRequest {
            association: Some(EntityAssociation {
                source_uri: commit_uri.into(),
                target_uri: task_uri.into(),
                association_type: AssociationType::AuthoredBy as i32,
                created_at_unix_ms: 1_796_000_000_000,
            }),
            project_id: "demo-workload".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .association
        .unwrap();
    let a1_dup = client
        .create_association(CreateAssociationRequest {
            association: Some(EntityAssociation {
                source_uri: commit_uri.into(),
                target_uri: task_uri.into(),
                association_type: AssociationType::AuthoredBy as i32,
                created_at_unix_ms: 1_796_999_999_000,
            }),
            project_id: "demo-workload".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .association
        .unwrap();
    assert_eq!(a1.created_at_unix_ms, a1_dup.created_at_unix_ms);

    client
        .create_association(CreateAssociationRequest {
            association: Some(EntityAssociation {
                source_uri: task_uri.into(),
                target_uri: actor_uri.into(),
                association_type: AssociationType::ExecutedBy as i32,
                ..Default::default()
            }),
            project_id: "demo-workload".into(),
            ..Default::default()
        })
        .await
        .unwrap();

    let self_loop = client
        .create_association(CreateAssociationRequest {
            association: Some(EntityAssociation {
                source_uri: task_uri.into(),
                target_uri: task_uri.into(),
                association_type: AssociationType::AuthoredBy as i32,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(self_loop.code(), tonic::Code::InvalidArgument);

    // 2-hop GetCommitProvenance: include_payloads=false vs true.
    let prov_no = client
        .get_commit_provenance(GetCommitProvenanceRequest {
            project_id: "demo-workload".into(),
            commit_id: "c001".into(),
            include_payloads: false,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(prov_no.entities.len(), 3);
    assert_eq!(prov_no.contexts.len(), 2);
    assert_eq!(prov_no.associations.len(), 2);
    for c in &prov_no.contexts {
        if c.context_type == ContextType::AgentTrajectory as i32 {
            assert!(c.payload.is_empty());
            assert!(!c.payload_key.is_empty());
        } else if c.context_type == ContextType::AgentPrompt as i32 {
            assert_eq!(c.payload, inline_32k);
        }
    }

    let prov_yes = client
        .get_commit_provenance(GetCommitProvenanceRequest {
            project_id: "demo-workload".into(),
            commit_id: "c001".into(),
            include_payloads: true,
        })
        .await
        .unwrap()
        .into_inner();
    let hydrated = prov_yes
        .contexts
        .iter()
        .find(|c| c.context_type == ContextType::AgentTrajectory as i32)
        .expect("trajectory context");
    assert_eq!(hydrated.payload, offloaded_64k);

    // Live /graphz JSON stats match stored counts.
    let graphz_resp = http_client
        .get(format!("http://{http_addr}/graphz"))
        .send()
        .await
        .unwrap();
    assert_eq!(graphz_resp.status(), reqwest::StatusCode::OK);
    let stats: SpannerGraphStats = graphz_resp.json().await.unwrap();
    assert_eq!(stats.graph_name, "MetaProvenanceGraph");
    assert_eq!(stats.database, "instances/default/databases/jjserver");
    assert_eq!(stats.entities, 3);
    assert_eq!(stats.contexts, 2);
    assert_eq!(stats.has_context_edges, 2);
    assert_eq!(stats.associations, 2);

    // Graceful shutdown.
    let _ = shutdown_tx.send(());
    let run_res = tokio::time::timeout(Duration::from_secs(5), run_handle)
        .await
        .expect("graceful shutdown timeout")
        .expect("run task join");
    assert!(run_res.is_ok(), "graceful shutdown error: {run_res:?}");
}

struct EphemeralPg17 {
    dsn: String,
    pg_ctl: PathBuf,
    data_dir: PathBuf,
    ld_library_path: Option<String>,
    _base_dir: tempfile::TempDir,
    _sock_dir: tempfile::TempDir,
}

impl Drop for EphemeralPg17 {
    fn drop(&mut self) {
        let mut cmd = Command::new(&self.pg_ctl);
        cmd.args([
            "-D",
            self.data_dir.to_str().unwrap_or_default(),
            "-m",
            "immediate",
            "-w",
            "stop",
        ])
        .env("LC_ALL", "C");
        if let Some(ref ld) = self.ld_library_path {
            cmd.env("LD_LIBRARY_PATH", ld);
        }
        let _ = cmd.status();
    }
}

fn find_pg_bins() -> Option<(PathBuf, PathBuf, Option<String>)> {
    if let Ok(dir) = std::env::var("PG17_BIN_DIR") {
        let trimmed = dir.trim();
        if !trimmed.is_empty() {
            let bin_dir = PathBuf::from(trimmed);
            let initdb = bin_dir.join("initdb");
            let pg_ctl = bin_dir.join("pg_ctl");
            if initdb.exists() && pg_ctl.exists() {
                let ld = std::env::var("PG17_LIB_DIR")
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .map(|lib| match std::env::var("LD_LIBRARY_PATH") {
                        Ok(cur) if !cur.is_empty() => format!("{lib}:{cur}"),
                        _ => lib,
                    });
                return Some((initdb, pg_ctl, ld));
            }
        }
    }

    if let Ok(home) = std::env::var("HOME") {
        let bin_dir = PathBuf::from(&home)
            .join("tmp/jj_server_work/m8a/tools/pg17/usr/lib/postgresql/17/bin");
        let initdb = bin_dir.join("initdb");
        let pg_ctl = bin_dir.join("pg_ctl");
        if initdb.exists() && pg_ctl.exists() {
            let lib_dir = PathBuf::from(&home)
                .join("tmp/jj_server_work/m8a/tools/pg17/usr/lib/x86_64-linux-gnu");
            let ld = match std::env::var("LD_LIBRARY_PATH") {
                Ok(cur) if !cur.is_empty() => format!("{}:{cur}", lib_dir.display()),
                _ => lib_dir.display().to_string(),
            };
            return Some((initdb, pg_ctl, Some(ld)));
        }
    }

    for sys_dir in ["/usr/lib/postgresql/17/bin", "/usr/lib/postgresql/16/bin"] {
        let bin_dir = PathBuf::from(sys_dir);
        let initdb = bin_dir.join("initdb");
        let pg_ctl = bin_dir.join("pg_ctl");
        if initdb.exists() && pg_ctl.exists() {
            return Some((initdb, pg_ctl, None));
        }
    }

    if let Some(path_os) = std::env::var_os("PATH") {
        let mut initdb_found = None;
        let mut pg_ctl_found = None;
        for dir in std::env::split_paths(&path_os) {
            if initdb_found.is_none() {
                let cand = dir.join("initdb");
                if cand.exists() {
                    initdb_found = Some(cand);
                }
            }
            if pg_ctl_found.is_none() {
                let cand = dir.join("pg_ctl");
                if cand.exists() {
                    pg_ctl_found = Some(cand);
                }
            }
        }
        if let (Some(initdb), Some(pg_ctl)) = (initdb_found, pg_ctl_found) {
            return Some((initdb, pg_ctl, None));
        }
    }

    None
}

fn try_start_ephemeral_pg17() -> Option<EphemeralPg17> {
    let (initdb, pg_ctl, ld_library_path) = find_pg_bins()?;

    let base_dir = tempfile::Builder::new()
        .prefix("jjmeta-pg17-")
        .tempdir()
        .ok()?;
    let data_dir = base_dir.path().join("pgdata");
    let log_file = base_dir.path().join("postgres.log");
    let sock_dir = tempfile::Builder::new()
        .prefix("jjmeta-pgs-")
        .tempdir_in("/tmp")
        .ok()?;

    let mut init_cmd = Command::new(&initdb);
    init_cmd
        .args([
            "-D",
            data_dir.to_str()?,
            "-U",
            "postgres",
            "-A",
            "trust",
            "--encoding=UTF8",
            "--no-sync",
        ])
        .env("LC_ALL", "C");
    if let Some(ref ld) = ld_library_path {
        init_cmd.env("LD_LIBRARY_PATH", ld);
    }
    let init_out = init_cmd.output().ok()?;
    assert!(
        init_out.status.success(),
        "initdb failed: {}",
        String::from_utf8_lossy(&init_out.stderr)
    );

    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .ok()?
        .local_addr()
        .ok()?
        .port();
    let pg_opts = format!(
        "-F -k {} -h 127.0.0.1 -p {} -c max_connections=100",
        sock_dir.path().display(),
        port
    );
    let mut start_cmd = Command::new(&pg_ctl);
    start_cmd
        .args([
            "-D",
            data_dir.to_str()?,
            "-l",
            log_file.to_str()?,
            "-w",
            "-t",
            "20",
            "-o",
            &pg_opts,
            "start",
        ])
        .env("LC_ALL", "C");
    if let Some(ref ld) = ld_library_path {
        start_cmd.env("LD_LIBRARY_PATH", ld);
    }
    let start_out = start_cmd.output().ok()?;
    assert!(
        start_out.status.success(),
        "pg_ctl start failed: {}",
        String::from_utf8_lossy(&start_out.stderr)
    );

    Some(EphemeralPg17 {
        dsn: format!("postgres://postgres@127.0.0.1:{port}/postgres?sslmode=disable"),
        pg_ctl,
        data_dir,
        ld_library_path,
        _base_dir: base_dir,
        _sock_dir: sock_dir,
    })
}

fn non_empty_env(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

#[tokio::test]
async fn live_postgres17_provenance_e2e_when_available() {
    let _pg_guard;
    let dsn = if let Some(url) =
        non_empty_env("TEST_DATABASE_URL").or_else(|| non_empty_env("DATABASE_URL"))
    {
        _pg_guard = None;
        url
    } else if let Some(pg) = try_start_ephemeral_pg17() {
        let d = pg.dsn.clone();
        _pg_guard = Some(pg);
        d
    } else {
        eprintln!("skipping live_postgres17_provenance_e2e_when_available: PG binaries absent");
        return;
    };

    let pool = create_pg_pool(&dsn, 20, |_| None).expect("create PG17 pool");
    migrations::apply(&pool, "meta_").await.expect("apply #1");
    migrations::apply(&pool, "meta_")
        .await
        .expect("apply #2 idempotent");

    let client = pool.get().await.unwrap();
    let defaults: i64 = client
        .query_one(
            "SELECT COUNT(*) FROM information_schema.columns
             WHERE table_schema = 'public'
               AND table_name IN ('meta_entities', 'meta_contexts', 'meta_associations')
               AND column_default IS NOT NULL",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(defaults, 0);

    let arrays: i64 = client
        .query_one(
            "SELECT COUNT(*) FROM information_schema.columns
             WHERE table_schema = 'public'
               AND table_name IN ('meta_entities', 'meta_contexts', 'meta_associations')
               AND data_type = 'ARRAY'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(arrays, 0);
    drop(client);

    let blob_tmp = tempfile::Builder::new()
        .prefix("jjmeta-pg-blobs-")
        .tempdir()
        .unwrap();
    let payloads: Arc<dyn PayloadStore> =
        Arc::new(LocalPayloadStore::new(blob_tmp.path()).unwrap());
    let store = Arc::new(
        Store::new_postgres(
            Some(pool),
            Some(payloads),
            StoreConfig {
                table_prefix: "meta_".into(),
                retention_days: 60,
                inline_threshold_bytes: 32768,
            },
        )
        .unwrap(),
    );

    let commit_uri = "projects/demo-workload/commits/pg-c001";
    let inline_32k = vec![b'P'; 32768];
    let offloaded_64k = vec![b'O'; 65536];

    let r_inline = store
        .record_entity_context(
            None,
            RecordEntityContextRequest {
                context: Some(EntityContext {
                    entity_uri: commit_uri.into(),
                    context_type: ContextType::AgentPrompt as i32,
                    json: r#"{"kind":"inline"}"#.into(),
                    payload: inline_32k.clone(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(r_inline.payload_key.is_empty());
    assert_eq!(r_inline.payload, inline_32k);

    let r_off = store
        .record_entity_context(
            None,
            RecordEntityContextRequest {
                context: Some(EntityContext {
                    entity_uri: commit_uri.into(),
                    context_type: ContextType::AgentTrajectory as i32,
                    json: r#"{"kind":"offloaded"}"#.into(),
                    payload: offloaded_64k.clone(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(r_off.payload.is_empty());
    assert!(!r_off.payload_key.is_empty());

    store
        .create_association(CreateAssociationRequest {
            association: Some(EntityAssociation {
                source_uri: commit_uri.into(),
                target_uri: "tasks/pg-t01".into(),
                association_type: AssociationType::AuthoredBy as i32,
                ..Default::default()
            }),
            project_id: "demo-workload".into(),
            ..Default::default()
        })
        .await
        .unwrap();

    let prov = store
        .get_commit_provenance(GetCommitProvenanceRequest {
            project_id: "demo-workload".into(),
            commit_id: "pg-c001".into(),
            include_payloads: true,
        })
        .await
        .unwrap();
    assert_eq!(prov.entities.len(), 2);
    assert_eq!(prov.contexts.len(), 2);
    assert_eq!(prov.associations.len(), 1);
    assert_eq!(prov.entities[0].kind, EntityKind::Commit as i32);
    let traj = prov
        .contexts
        .iter()
        .find(|c| c.context_type == ContextType::AgentTrajectory as i32)
        .unwrap();
    assert_eq!(traj.payload, offloaded_64k);
}
