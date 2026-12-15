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

use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use futures::StreamExt as _;
use http::StatusCode;
use jjserver_proto::commit_store::backend::backend_service_client::BackendServiceClient;
use jjserver_proto::commit_store::backend::{
    ReadCommitRequest, ReadFileRequest, ReadSymlinkRequest, ReadTreeRequest as BackendReadTreeReq,
    RegisterRepositoryRequest, WriteFileRequest,
};
use jjserver_proto::commit_store::op_store::op_store_service_client::OpStoreServiceClient;
use jjserver_proto::commit_store::op_store::GetOpHeadsRequest;
use jjserver_proto::jjserver::v1::admin_client::AdminClient;
use jjserver_proto::jjserver::v1::workspaces_client::WorkspacesClient;
use jjserver_proto::jjserver::v1::{
    action, Action, ChangeEntry, ChangeKind, CheckoutRequest, CloseWorkspaceRequest, CommitAction,
    GetStatsRequest, ObjectFormat, OpenWorkspaceRequest, QueryRequest, ReadBlobRequest,
    ReadTreeRequest, RegisterProjectRequest, RunActionsRequest, WriteChangesRequest,
};
use tonic::metadata::MetadataValue;
use tonic::Code;

use crate::auth::acl::ProjectAccessPolicy;
use crate::auth::commit_token::{is_commit_scoped_token, CommitTokenAuthority};
use crate::config::{AuthMode, ServerConfig};
use crate::hash_utils::{
    compute_git_blob_hash_with_format, compute_git_symlink_hash, EMPTY_TREE_SHA1_HEX,
};
use crate::traits::{Authenticator, CallerIdentity, ProjectFormat};
use crate::{AppState, TestServerHarness};

fn isolated_tempdir(prefix: &str) -> tempfile::TempDir {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let candidate = std::env::temp_dir();
    let base = if candidate.is_absolute() && !candidate.starts_with(&manifest_dir) {
        candidate.join("jj-server-lazy-api-tmp")
    } else {
        PathBuf::from("/tmp/jj-server-lazy-api-tmp")
    };
    std::fs::create_dir_all(&base).expect("create isolated temp dir");
    tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in(&base)
        .expect("create tempdir")
}

fn with_bearer<T>(msg: T, token: &str) -> tonic::Request<T> {
    let mut req = tonic::Request::new(msg);
    let val = MetadataValue::try_from(format!("Bearer {token}")).expect("valid bearer metadata");
    req.metadata_mut().insert("authorization", val);
    req
}

async fn read_blob_all(
    ws: &mut WorkspacesClient<tonic::transport::Channel>,
    req: tonic::Request<ReadBlobRequest>,
) -> Result<Vec<u8>, tonic::Status> {
    let mut stream = ws.read_blob(req).await?.into_inner();
    let mut out = Vec::new();
    while let Some(frame) = stream.next().await {
        out.extend_from_slice(&frame?.chunk);
    }
    Ok(out)
}

async fn fetch_statz(admin_endpoint: &str, project_id: &str) -> serde_json::Value {
    reqwest::get(format!("{admin_endpoint}/statz?project_id={project_id}"))
        .await
        .expect("GET /statz")
        .json()
        .await
        .expect("parse /statz json")
}

/// Hybrid strict test authenticator:
/// - Real `CommitTokenAuthority::verify` for every `jjscs1.*` commit-scoped token
/// - Static test ServiceAccounts and Actors (with and without JWT `bound_project`)
/// - Enforces admin-port restriction and write restriction identically to `ServerAuthenticator`
struct V10StrictAuthenticator {
    commit_tokens: Arc<CommitTokenAuthority>,
}

#[async_trait]
impl Authenticator for V10StrictAuthenticator {
    async fn authenticate(
        &self,
        metadata: &tonic::metadata::MetadataMap,
        is_write: bool,
        is_admin_port: bool,
    ) -> Result<CallerIdentity, tonic::Status> {
        let raw = metadata
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| tonic::Status::unauthenticated("missing Authorization header"))?;
        let token = raw
            .strip_prefix("Bearer ")
            .ok_or_else(|| tonic::Status::unauthenticated("expected Bearer scheme"))?
            .trim();

        let identity = if is_commit_scoped_token(token) {
            self.commit_tokens.verify(token)?
        } else {
            match token {
                "sa-proj-a" => CallerIdentity::ServiceAccount {
                    sub: "system:serviceaccount:jj-server-system:sa-a".into(),
                    namespace: "jj-server-system".into(),
                    name: "sa-a".into(),
                },
                "sa-proj-b" => CallerIdentity::ServiceAccount {
                    sub: "system:serviceaccount:jj-server-system:sa-b".into(),
                    namespace: "jj-server-system".into(),
                    name: "sa-b".into(),
                },
                "sa-cluster" => CallerIdentity::ServiceAccount {
                    sub: "system:serviceaccount:jj-server-system:bazel-build".into(),
                    namespace: "jj-server-system".into(),
                    name: "bazel-build".into(),
                },
                "sa-foreign" => CallerIdentity::ServiceAccount {
                    sub: "system:serviceaccount:untrusted-ns:intruder".into(),
                    namespace: "untrusted-ns".into(),
                    name: "intruder".into(),
                },
                "actor-a-bound" => CallerIdentity::Actor {
                    sub: "actor/jj-server-agents/agent-a".into(),
                    atespace: "jj-server-agents".into(),
                    actor_name: "agent-a".into(),
                    actor_uid: "uid-a".into(),
                    is_worker_for_actor: false,
                    bound_project: Some("proj-a".into()),
                },
                "actor-a-unbound" => CallerIdentity::Actor {
                    sub: "actor/jj-server-agents/agent-a-unbound".into(),
                    atespace: "jj-server-agents".into(),
                    actor_name: "agent-a-unbound".into(),
                    actor_uid: "uid-a-u".into(),
                    is_worker_for_actor: false,
                    bound_project: None,
                },
                "actor-b-unbound" => CallerIdentity::Actor {
                    sub: "actor/jj-server-agents/agent-b".into(),
                    atespace: "jj-server-agents".into(),
                    actor_name: "agent-b".into(),
                    actor_uid: "uid-b".into(),
                    is_worker_for_actor: false,
                    bound_project: None,
                },
                _ => return Err(tonic::Status::unauthenticated("invalid bearer token")),
            }
        };

        if matches!(
            identity,
            CallerIdentity::Actor { .. } | CallerIdentity::CommitScoped { .. }
        ) && is_admin_port
        {
            return Err(tonic::Status::permission_denied(
                "Actor JWTs and commit-scoped credentials are not permitted on Admin port",
            ));
        }
        if is_write {
            identity.check_write_allowed()?;
        }
        Ok(identity)
    }
}

async fn spawn_v10_harness(
    prefix: &str,
    allowlist: Option<&str>,
    secret: Option<&str>,
) -> (TestServerHarness, tempfile::TempDir) {
    let tmp = isolated_tempdir(prefix);
    let cfg = ServerConfig {
        auth_mode: AuthMode::Strict,
        project_sa_allowlist: allowlist.map(String::from),
        commit_token_secret: secret.map(String::from),
        index_cache_dir: Some(tmp.path().join("idx")),
        ..ServerConfig::default()
    };
    let mut state = AppState::from_config(cfg).await.expect("init AppState");
    state.auth = Arc::new(V10StrictAuthenticator {
        commit_tokens: state.commit_tokens.clone(),
    });
    let harness = TestServerHarness::spawn_with_state(state)
        .await
        .expect("spawn v10 harness");
    (harness, tmp)
}

#[tokio::test]
async fn v10_per_project_sa_allowlist_denies_foreign_and_cross_project_sa() {
    let allowlist = "proj-a=system:serviceaccount:jj-server-system:sa-a;proj-b=jj-server-system/sa-b;*=jj-server-system/bazel-build";
    let (harness, _tmp) = spawn_v10_harness("jj-v10-sa-", Some(allowlist), None).await;

    let mut admin = AdminClient::connect(harness.admin_endpoint())
        .await
        .unwrap();
    let mut ws = WorkspacesClient::connect(harness.data_endpoint())
        .await
        .unwrap();
    let mut backend = BackendServiceClient::connect(harness.data_endpoint())
        .await
        .unwrap();
    let mut op_store = OpStoreServiceClient::connect(harness.data_endpoint())
        .await
        .unwrap();

    // 1. Authorized per-project SAs can register their own projects, but NOT each other's.
    admin
        .register_project(with_bearer(
            RegisterProjectRequest {
                project_id: "proj-a".into(),
                object_format: ObjectFormat::Sha1 as i32,
            },
            "sa-proj-a",
        ))
        .await
        .expect("sa-proj-a registers proj-a");

    assert_eq!(
        admin
            .register_project(with_bearer(
                RegisterProjectRequest {
                    project_id: "proj-b".into(),
                    object_format: ObjectFormat::Sha1 as i32,
                },
                "sa-proj-a",
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        admin
            .register_project(with_bearer(
                RegisterProjectRequest {
                    project_id: "proj-b".into(),
                    object_format: ObjectFormat::Sha1 as i32,
                },
                "sa-foreign",
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );

    admin
        .register_project(with_bearer(
            RegisterProjectRequest {
                project_id: "proj-b".into(),
                object_format: ObjectFormat::Sha1 as i32,
            },
            "sa-proj-b",
        ))
        .await
        .expect("sa-proj-b registers proj-b");

    // 2. Seed commits in both projects via their respective SAs.
    let open_a = ws
        .open_workspace(with_bearer(
            OpenWorkspaceRequest {
                project_id: "proj-a".into(),
                repo_id: "proj-a-repo".into(),
                name: "default".into(),
                base_commit_id: String::new(),
            },
            "sa-proj-a",
        ))
        .await
        .expect("sa-proj-a opens proj-a ws")
        .into_inner();
    let open_b = ws
        .open_workspace(with_bearer(
            OpenWorkspaceRequest {
                project_id: "proj-b".into(),
                repo_id: "proj-b-repo".into(),
                name: "default".into(),
                base_commit_id: String::new(),
            },
            "sa-proj-b",
        ))
        .await
        .expect("sa-proj-b opens proj-b ws")
        .into_inner();

    let secret_b = b"top secret project B payload\n";
    let blob_b_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, secret_b);
    let blob_b_hex = hex::encode(&blob_b_oid);

    ws.write_changes(with_bearer(
        WriteChangesRequest {
            workspace_id: open_b.workspace_id.clone(),
            first_seq: 1,
            changes: vec![ChangeEntry {
                seq: 1,
                path: "secret.txt".into(),
                kind: ChangeKind::File as i32,
                content: secret_b.to_vec(),
                executable: false,
                symlink_target: String::new(),
            }],
        },
        "sa-proj-b",
    ))
    .await
    .expect("sa-proj-b writes secret");

    let run_b = ws
        .run_actions(with_bearer(
            RunActionsRequest {
                workspace_id: open_b.workspace_id.clone(),
                min_seq: 1,
                actions: vec![Action {
                    action: Some(action::Action::Commit(CommitAction {
                        message: "seed proj-b".into(),
                        paths: vec![],
                    })),
                }],
            },
            "sa-proj-b",
        ))
        .await
        .expect("sa-proj-b commits")
        .into_inner();
    let commit_b_hex = run_b.created_commit_id;
    let commit_b_bytes = hex::decode(&commit_b_hex).unwrap();

    let co_b = ws
        .checkout(with_bearer(
            CheckoutRequest {
                project_id: "proj-b".into(),
                repo_id: String::new(),
                from_tree_id: String::new(),
                to_commit_id: commit_b_hex.clone(),
            },
            "sa-proj-b",
        ))
        .await
        .expect("sa-proj-b checkout succeeds")
        .into_inner();
    let tree_b_hex = co_b.tree_id;
    let tree_b_bytes = hex::decode(&tree_b_hex).unwrap();

    // 3. Cross-project SA (`sa-proj-a`) and foreign SA (`sa-foreign`) are DENIED on EVERY write and
    //    read RPC targeting `proj-b` (even with cached wc_meta_cache populated!).
    for attacker in ["sa-proj-a", "sa-foreign"] {
        assert_eq!(
            ws.open_workspace(with_bearer(
                OpenWorkspaceRequest {
                    project_id: "proj-b".into(),
                    repo_id: "proj-b-repo".into(),
                    name: "other".into(),
                    base_commit_id: String::new(),
                },
                attacker,
            ))
            .await
            .unwrap_err()
            .code(),
            Code::PermissionDenied,
            "{attacker} must be denied OpenWorkspace on proj-b"
        );
        assert_eq!(
            ws.write_changes(with_bearer(
                WriteChangesRequest {
                    workspace_id: open_b.workspace_id.clone(),
                    first_seq: 2,
                    changes: vec![ChangeEntry {
                        seq: 2,
                        path: "pwn.txt".into(),
                        kind: ChangeKind::File as i32,
                        content: b"nope".to_vec(),
                        executable: false,
                        symlink_target: String::new(),
                    }],
                },
                attacker,
            ))
            .await
            .unwrap_err()
            .code(),
            Code::PermissionDenied,
            "{attacker} must be denied WriteChanges on proj-b (even via wc_meta_cache)"
        );
        assert_eq!(
            ws.run_actions(with_bearer(
                RunActionsRequest {
                    workspace_id: open_b.workspace_id.clone(),
                    min_seq: 0,
                    actions: vec![],
                },
                attacker,
            ))
            .await
            .unwrap_err()
            .code(),
            Code::PermissionDenied,
            "{attacker} must be denied RunActions on proj-b"
        );
        assert_eq!(
            ws.query(with_bearer(
                QueryRequest {
                    workspace_id: open_b.workspace_id.clone(),
                    min_seq: 0,
                    command: "status".into(),
                    args: vec![],
                    max_bytes: 0,
                },
                attacker,
            ))
            .await
            .unwrap_err()
            .code(),
            Code::PermissionDenied,
            "{attacker} must be denied Query on proj-b"
        );
        assert_eq!(
            ws.checkout(with_bearer(
                CheckoutRequest {
                    project_id: "proj-b".into(),
                    repo_id: String::new(),
                    from_tree_id: String::new(),
                    to_commit_id: commit_b_hex.clone(),
                },
                attacker,
            ))
            .await
            .unwrap_err()
            .code(),
            Code::PermissionDenied,
            "{attacker} must be denied Checkout on proj-b"
        );
        assert_eq!(
            ws.read_tree(with_bearer(
                ReadTreeRequest {
                    project_id: "proj-b".into(),
                    tree_id: tree_b_hex.clone()
                },
                attacker,
            ))
            .await
            .unwrap_err()
            .code(),
            Code::PermissionDenied,
            "{attacker} must be denied ReadTree on proj-b"
        );
        assert_eq!(
            read_blob_all(
                &mut ws,
                with_bearer(
                    ReadBlobRequest {
                        project_id: "proj-b".into(),
                        object_id: blob_b_hex.clone(),
                        offset: 0,
                        length: 0,
                    },
                    attacker,
                ),
            )
            .await
            .unwrap_err()
            .code(),
            Code::PermissionDenied,
            "{attacker} must be denied ReadBlob on proj-b"
        );
        assert_eq!(
            backend
                .read_commit(with_bearer(
                    ReadCommitRequest {
                        repo_id: "proj-b-repo".into(),
                        commit_id: commit_b_bytes.clone(),
                    },
                    attacker,
                ))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied,
            "{attacker} must be denied BackendService.ReadCommit on proj-b-repo"
        );
        assert_eq!(
            backend
                .read_tree(with_bearer(
                    BackendReadTreeReq {
                        repo_id: "proj-b-repo".into(),
                        path: String::new(),
                        tree_id: tree_b_bytes.clone(),
                    },
                    attacker,
                ))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied,
            "{attacker} must be denied BackendService.ReadTree on proj-b-repo"
        );
        assert_eq!(
            backend
                .read_file(with_bearer(
                    ReadFileRequest {
                        repo_id: "proj-b-repo".into(),
                        file_id: blob_b_oid.clone()
                    },
                    attacker,
                ))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied,
            "{attacker} must be denied BackendService.ReadFile on proj-b-repo"
        );
        assert_eq!(
            op_store
                .get_op_heads(with_bearer(
                    GetOpHeadsRequest {
                        repo_id: "proj-b-repo".into()
                    },
                    attacker,
                ))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied,
            "{attacker} must be denied OpStoreService.GetOpHeads on proj-b-repo"
        );
        assert_eq!(
            admin
                .get_stats(with_bearer(
                    GetStatsRequest {
                        project_id: "proj-b".into()
                    },
                    attacker,
                ))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied,
            "{attacker} must be denied Admin.GetStats(proj-b)"
        );
        assert_eq!(
            admin
                .get_stats(with_bearer(GetStatsRequest::default(), attacker))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied,
            "{attacker} must be denied global Admin.GetStats"
        );
    }

    // 4. Cluster wildcard SA (`sa-cluster` on `*`) is allowed on both projects + global GetStats.
    let bytes = read_blob_all(
        &mut ws,
        with_bearer(
            ReadBlobRequest {
                project_id: "proj-b".into(),
                object_id: blob_b_hex.clone(),
                offset: 0,
                length: 0,
            },
            "sa-cluster",
        ),
    )
    .await
    .expect("wildcard SA reads proj-b blob");
    assert_eq!(bytes, secret_b);
    admin
        .get_stats(with_bearer(GetStatsRequest::default(), "sa-cluster"))
        .await
        .expect("wildcard SA reads global stats");

    // 5. Empty/unset allowlist fails closed for ALL ServiceAccounts.
    let (closed_harness, _closed_tmp) = spawn_v10_harness("jj-v10-closed-", None, None).await;
    let mut closed_ws = WorkspacesClient::connect(closed_harness.data_endpoint())
        .await
        .unwrap();
    assert!(ProjectAccessPolicy::empty()
        .check_service_account(
            "proj-a",
            "system:serviceaccount:jj-server-system:bazel-build"
        )
        .is_err());
    assert_eq!(
        closed_ws
            .open_workspace(with_bearer(
                OpenWorkspaceRequest {
                    project_id: "proj-a".into(),
                    repo_id: "proj-a-repo".into(),
                    name: "default".into(),
                    base_commit_id: String::new(),
                },
                "sa-cluster",
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let _ = open_a;
}

#[tokio::test]
async fn v10_actor_cross_project_isolation_on_reads_and_writes() {
    let allowlist = "*=jj-server-system/bazel-build";
    let (harness, _tmp) = spawn_v10_harness("jj-v10-actor-", Some(allowlist), None).await;

    let mut admin = AdminClient::connect(harness.admin_endpoint())
        .await
        .unwrap();
    let mut ws = WorkspacesClient::connect(harness.data_endpoint())
        .await
        .unwrap();
    let mut backend = BackendServiceClient::connect(harness.data_endpoint())
        .await
        .unwrap();
    let mut op_store = OpStoreServiceClient::connect(harness.data_endpoint())
        .await
        .unwrap();

    for pid in ["proj-a", "proj-b"] {
        admin
            .register_project(with_bearer(
                RegisterProjectRequest {
                    project_id: pid.into(),
                    object_format: ObjectFormat::Sha1 as i32,
                },
                "sa-cluster",
            ))
            .await
            .unwrap();
    }

    // Seed a commit in proj-b via sa-cluster.
    let open_b = ws
        .open_workspace(with_bearer(
            OpenWorkspaceRequest {
                project_id: "proj-b".into(),
                repo_id: "proj-b-agent-b".into(),
                name: "default".into(),
                base_commit_id: String::new(),
            },
            "actor-b-unbound",
        ))
        .await
        .expect("actor-b opens proj-b ws")
        .into_inner();
    let b_content = b"confidential proj-b data\n";
    let b_blob_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, b_content);
    let b_blob_hex = hex::encode(&b_blob_oid);
    ws.write_changes(with_bearer(
        WriteChangesRequest {
            workspace_id: open_b.workspace_id.clone(),
            first_seq: 1,
            changes: vec![ChangeEntry {
                seq: 1,
                path: "b.txt".into(),
                kind: ChangeKind::File as i32,
                content: b_content.to_vec(),
                executable: false,
                symlink_target: String::new(),
            }],
        },
        "actor-b-unbound",
    ))
    .await
    .unwrap();
    let run_b = ws
        .run_actions(with_bearer(
            RunActionsRequest {
                workspace_id: open_b.workspace_id.clone(),
                min_seq: 1,
                actions: vec![Action {
                    action: Some(action::Action::Commit(CommitAction {
                        message: "proj-b commit".into(),
                        paths: vec![],
                    })),
                }],
            },
            "actor-b-unbound",
        ))
        .await
        .unwrap()
        .into_inner();
    let commit_b_hex = run_b.created_commit_id;
    let co_b = ws
        .checkout(with_bearer(
            CheckoutRequest {
                project_id: "proj-b".into(),
                repo_id: String::new(),
                from_tree_id: String::new(),
                to_commit_id: commit_b_hex.clone(),
            },
            "actor-b-unbound",
        ))
        .await
        .unwrap()
        .into_inner();
    let tree_b_hex = co_b.tree_id;

    // 1. Actor with JWT-bound `bound_project = Some("proj-a")` succeeds on proj-a and is DENIED
    //    across all read/write RPCs on proj-b.
    ws.open_workspace(with_bearer(
        OpenWorkspaceRequest {
            project_id: "proj-a".into(),
            repo_id: "proj-a-agent-a".into(),
            name: "default".into(),
            base_commit_id: String::new(),
        },
        "actor-a-bound",
    ))
    .await
    .expect("bound actor-a opens proj-a ws");

    assert_eq!(
        ws.open_workspace(with_bearer(
            OpenWorkspaceRequest {
                project_id: "proj-b".into(),
                repo_id: "proj-b-agent-a".into(),
                name: "default".into(),
                base_commit_id: String::new(),
            },
            "actor-a-bound",
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        ws.checkout(with_bearer(
            CheckoutRequest {
                project_id: "proj-b".into(),
                repo_id: String::new(),
                from_tree_id: String::new(),
                to_commit_id: commit_b_hex.clone(),
            },
            "actor-a-bound",
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        ws.read_tree(with_bearer(
            ReadTreeRequest {
                project_id: "proj-b".into(),
                tree_id: tree_b_hex.clone()
            },
            "actor-a-bound",
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        read_blob_all(
            &mut ws,
            with_bearer(
                ReadBlobRequest {
                    project_id: "proj-b".into(),
                    object_id: b_blob_hex.clone(),
                    offset: 0,
                    length: 0,
                },
                "actor-a-bound",
            ),
        )
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    // Asking proj-a for proj-b's valid object_id/tree_id returns NotFound (no cross-project leak).
    assert_eq!(
        read_blob_all(
            &mut ws,
            with_bearer(
                ReadBlobRequest {
                    project_id: "proj-a".into(),
                    object_id: b_blob_hex.clone(),
                    offset: 0,
                    length: 0,
                },
                "actor-a-bound",
            ),
        )
        .await
        .unwrap_err()
        .code(),
        Code::NotFound
    );
    assert_eq!(
        ws.read_tree(with_bearer(
            ReadTreeRequest {
                project_id: "proj-a".into(),
                tree_id: tree_b_hex.clone()
            },
            "actor-a-bound",
        ))
        .await
        .unwrap_err()
        .code(),
        Code::NotFound
    );

    // 2. Unbound actor opens workspace in proj-a -> workspace affinity blocks reads/writes in
    //    proj-b!
    ws.open_workspace(with_bearer(
        OpenWorkspaceRequest {
            project_id: "proj-a".into(),
            repo_id: "proj-a-agent-a-unbound".into(),
            name: "default".into(),
            base_commit_id: String::new(),
        },
        "actor-a-unbound",
    ))
    .await
    .expect("unbound actor-a opens proj-a ws");

    assert_eq!(
        ws.checkout(with_bearer(
            CheckoutRequest {
                project_id: "proj-b".into(),
                repo_id: String::new(),
                from_tree_id: String::new(),
                to_commit_id: commit_b_hex.clone(),
            },
            "actor-a-unbound",
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        ws.read_tree(with_bearer(
            ReadTreeRequest {
                project_id: "proj-b".into(),
                tree_id: tree_b_hex.clone()
            },
            "actor-a-unbound",
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        read_blob_all(
            &mut ws,
            with_bearer(
                ReadBlobRequest {
                    project_id: "proj-b".into(),
                    object_id: b_blob_hex.clone(),
                    offset: 0,
                    length: 0,
                },
                "actor-a-unbound",
            ),
        )
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        backend
            .read_commit(with_bearer(
                ReadCommitRequest {
                    repo_id: "proj-b-agent-b".into(),
                    commit_id: hex::decode(&commit_b_hex).unwrap(),
                },
                "actor-a-unbound",
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        op_store
            .get_op_heads(with_bearer(
                GetOpHeadsRequest {
                    repo_id: "proj-b-agent-b".into()
                },
                "actor-a-unbound",
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
}

#[tokio::test]
async fn v10_commit_scoped_credentials_end_to_end() {
    let allowlist =
        "proj-a=jj-server-system/sa-a;proj-b=jj-server-system/sa-b;*=jj-server-system/bazel-build";
    let secret = "v10-shared-test-secret-0123456789";
    let (harness, _tmp) = spawn_v10_harness("jj-v10-commit-", Some(allowlist), Some(secret)).await;

    let mut admin = AdminClient::connect(harness.admin_endpoint())
        .await
        .unwrap();
    let mut ws = WorkspacesClient::connect(harness.data_endpoint())
        .await
        .unwrap();
    let mut backend = BackendServiceClient::connect(harness.data_endpoint())
        .await
        .unwrap();
    let mut op_store = OpStoreServiceClient::connect(harness.data_endpoint())
        .await
        .unwrap();
    let http_client = reqwest::Client::new();

    for pid in ["proj-a", "proj-b"] {
        admin
            .register_project(with_bearer(
                RegisterProjectRequest {
                    project_id: pid.into(),
                    object_format: ObjectFormat::Sha1 as i32,
                },
                "sa-cluster",
            ))
            .await
            .unwrap();
    }

    // Seed proj-a with commit_1 (file + nested dir file + symlink) and commit_2 (additional secret
    // file).
    let open_a = ws
        .open_workspace(with_bearer(
            OpenWorkspaceRequest {
                project_id: "proj-a".into(),
                repo_id: "proj-a-repo".into(),
                name: "default".into(),
                base_commit_id: String::new(),
            },
            "sa-proj-a",
        ))
        .await
        .unwrap()
        .into_inner();

    let file1 = b"commit 1 root file\n";
    let nested1 = b"commit 1 nested file\n";
    let sym1_target = "README.md";
    let blob1_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, file1);
    let nested1_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, nested1);
    let sym1_oid = compute_git_symlink_hash(ProjectFormat::Sha1, sym1_target);

    ws.write_changes(with_bearer(
        WriteChangesRequest {
            workspace_id: open_a.workspace_id.clone(),
            first_seq: 1,
            changes: vec![
                ChangeEntry {
                    seq: 1,
                    path: "README.md".into(),
                    kind: ChangeKind::File as i32,
                    content: file1.to_vec(),
                    executable: false,
                    symlink_target: String::new(),
                },
                ChangeEntry {
                    seq: 2,
                    path: "sub/nested.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: nested1.to_vec(),
                    executable: false,
                    symlink_target: String::new(),
                },
                ChangeEntry {
                    seq: 3,
                    path: "link.md".into(),
                    kind: ChangeKind::Symlink as i32,
                    content: vec![],
                    executable: false,
                    symlink_target: sym1_target.into(),
                },
            ],
        },
        "sa-proj-a",
    ))
    .await
    .unwrap();

    let run_1 = ws
        .run_actions(with_bearer(
            RunActionsRequest {
                workspace_id: open_a.workspace_id.clone(),
                min_seq: 3,
                actions: vec![Action {
                    action: Some(action::Action::Commit(CommitAction {
                        message: "commit 1".into(),
                        paths: vec![],
                    })),
                }],
            },
            "sa-proj-a",
        ))
        .await
        .unwrap()
        .into_inner();
    let commit1_hex = run_1.created_commit_id;
    let commit1_bytes = hex::decode(&commit1_hex).unwrap();

    let co1_admin = ws
        .checkout(with_bearer(
            CheckoutRequest {
                project_id: "proj-a".into(),
                repo_id: String::new(),
                from_tree_id: String::new(),
                to_commit_id: commit1_hex.clone(),
            },
            "sa-proj-a",
        ))
        .await
        .unwrap()
        .into_inner();
    let tree1_hex = co1_admin.tree_id;
    let tree1_bytes = hex::decode(&tree1_hex).unwrap();

    // Commit 2 in the SAME project adds a new blob that commit_1 token MUST NOT read.
    let file2 = b"commit 2 secret-only blob\n";
    let blob2_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, file2);
    let blob2_hex = hex::encode(&blob2_oid);
    ws.write_changes(with_bearer(
        WriteChangesRequest {
            workspace_id: open_a.workspace_id.clone(),
            first_seq: 4,
            changes: vec![ChangeEntry {
                seq: 4,
                path: "later/only_in_c2.txt".into(),
                kind: ChangeKind::File as i32,
                content: file2.to_vec(),
                executable: false,
                symlink_target: String::new(),
            }],
        },
        "sa-proj-a",
    ))
    .await
    .unwrap();
    let run_2 = ws
        .run_actions(with_bearer(
            RunActionsRequest {
                workspace_id: open_a.workspace_id.clone(),
                min_seq: 4,
                actions: vec![Action {
                    action: Some(action::Action::Commit(CommitAction {
                        message: "commit 2".into(),
                        paths: vec![],
                    })),
                }],
            },
            "sa-proj-a",
        ))
        .await
        .unwrap()
        .into_inner();
    let commit2_hex = run_2.created_commit_id;
    let commit2_bytes = hex::decode(&commit2_hex).unwrap();
    let co2_admin = ws
        .checkout(with_bearer(
            CheckoutRequest {
                project_id: "proj-a".into(),
                repo_id: String::new(),
                from_tree_id: String::new(),
                to_commit_id: commit2_hex.clone(),
            },
            "sa-proj-a",
        ))
        .await
        .unwrap()
        .into_inner();
    let tree2_hex = co2_admin.tree_id;
    let tree2_bytes = hex::decode(&tree2_hex).unwrap();

    // Seed proj-b with commit_b.
    let open_b = ws
        .open_workspace(with_bearer(
            OpenWorkspaceRequest {
                project_id: "proj-b".into(),
                repo_id: "proj-b-repo".into(),
                name: "default".into(),
                base_commit_id: String::new(),
            },
            "sa-proj-b",
        ))
        .await
        .unwrap()
        .into_inner();
    let file_b = b"proj-b exclusive blob\n";
    let blob_b_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, file_b);
    ws.write_changes(with_bearer(
        WriteChangesRequest {
            workspace_id: open_b.workspace_id.clone(),
            first_seq: 1,
            changes: vec![ChangeEntry {
                seq: 1,
                path: "b.txt".into(),
                kind: ChangeKind::File as i32,
                content: file_b.to_vec(),
                executable: false,
                symlink_target: String::new(),
            }],
        },
        "sa-proj-b",
    ))
    .await
    .unwrap();
    let commit_b_hex = ws
        .run_actions(with_bearer(
            RunActionsRequest {
                workspace_id: open_b.workspace_id.clone(),
                min_seq: 1,
                actions: vec![Action {
                    action: Some(action::Action::Commit(CommitAction {
                        message: "proj-b commit".into(),
                        paths: vec![],
                    })),
                }],
            },
            "sa-proj-b",
        ))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;
    let tree_b_hex = ws
        .checkout(with_bearer(
            CheckoutRequest {
                project_id: "proj-b".into(),
                repo_id: String::new(),
                from_tree_id: String::new(),
                to_commit_id: commit_b_hex.clone(),
            },
            "sa-proj-b",
        ))
        .await
        .unwrap()
        .into_inner()
        .tree_id;

    // 1. Admin HTTP endpoint POST /admin/commit-token rejects unauthorized callers and missing
    //    commits.
    let mint_url = format!("{}/admin/commit-token", harness.admin_endpoint());
    let mint_body = serde_json::json!({
        "project_id": "proj-a",
        "commit_id": commit1_hex,
        "ttl_seconds": 600,
    });
    assert_eq!(
        http_client
            .post(&mint_url)
            .json(&mint_body)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    for denied in ["sa-proj-b", "sa-foreign", "actor-a-bound"] {
        assert_eq!(
            http_client
                .post(&mint_url)
                .bearer_auth(denied)
                .json(&mint_body)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN,
            "{denied} must be forbidden from minting proj-a commit token"
        );
    }
    assert_eq!(
        http_client
            .post(&mint_url)
            .bearer_auth("sa-proj-a")
            .json(&serde_json::json!({
                "project_id": "proj-a",
                "commit_id": commit_b_hex,
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );

    // 2. Authorized SA mints a commit-scoped token for (proj-a, commit1).
    let mint_resp = http_client
        .post(&mint_url)
        .bearer_auth("sa-proj-a")
        .json(&mint_body)
        .send()
        .await
        .unwrap();
    assert_eq!(mint_resp.status(), StatusCode::OK);
    let mint_json: serde_json::Value = mint_resp.json().await.unwrap();
    let tok1 = mint_json["token"]
        .as_str()
        .expect("minted token")
        .to_string();
    assert!(tok1.starts_with("jjscs1."));

    // 3. (a) Allowed reads on (proj-a, commit1) succeed: ReadTree (0 blob reads!), ReadBlob,
    //    Checkout, BackendService.
    let statz_before = fetch_statz(&harness.admin_endpoint(), "proj-a").await;
    let blob_reads_before = statz_before["blob_reads_total"].as_u64().unwrap();

    let rt_root = ws
        .read_tree(with_bearer(
            ReadTreeRequest {
                project_id: "proj-a".into(),
                tree_id: tree1_hex.clone(),
            },
            &tok1,
        ))
        .await
        .expect("commit1 token reads root tree")
        .into_inner();
    let sub_entry = rt_root
        .entries
        .iter()
        .find(|e| e.name == "sub")
        .expect("sub dir entry");
    let rt_sub = ws
        .read_tree(with_bearer(
            ReadTreeRequest {
                project_id: "proj-a".into(),
                tree_id: sub_entry.object_id.clone(),
            },
            &tok1,
        ))
        .await
        .expect("commit1 token reads nested subtree")
        .into_inner();
    assert_eq!(rt_sub.entries.len(), 1);
    assert_eq!(rt_sub.entries[0].name, "nested.txt");

    // ReadTree reachability traversal MUST NOT fetch blobs or increment blob_reads_total!
    let statz_after_rt = fetch_statz(&harness.admin_endpoint(), "proj-a").await;
    assert_eq!(
        statz_after_rt["blob_reads_total"].as_u64().unwrap(),
        blob_reads_before,
        "ReadTree with commit-scoped token must not read blobs"
    );

    let got_nested = read_blob_all(
        &mut ws,
        with_bearer(
            ReadBlobRequest {
                project_id: "proj-a".into(),
                object_id: hex::encode(&nested1_oid),
                offset: 0,
                length: 0,
            },
            &tok1,
        ),
    )
    .await
    .expect("commit1 token reads reachable nested blob");
    assert_eq!(got_nested, nested1);

    let co1 = ws
        .checkout(with_bearer(
            CheckoutRequest {
                project_id: "proj-a".into(),
                repo_id: String::new(),
                from_tree_id: String::new(),
                to_commit_id: commit1_hex.clone(),
            },
            &tok1,
        ))
        .await
        .expect("commit1 token checks out commit1")
        .into_inner();
    assert_eq!(co1.commit_id, commit1_hex);
    assert_eq!(co1.tree_id, tree1_hex);

    backend
        .read_commit(with_bearer(
            ReadCommitRequest {
                repo_id: "proj-a-repo".into(),
                commit_id: commit1_bytes.clone(),
            },
            &tok1,
        ))
        .await
        .expect("commit1 token BackendService.ReadCommit");
    backend
        .read_tree(with_bearer(
            BackendReadTreeReq {
                repo_id: "proj-a-repo".into(),
                path: String::new(),
                tree_id: tree1_bytes.clone(),
            },
            &tok1,
        ))
        .await
        .expect("commit1 token BackendService.ReadTree");
    backend
        .read_file(with_bearer(
            ReadFileRequest {
                repo_id: "proj-a-repo".into(),
                file_id: blob1_oid.clone(),
            },
            &tok1,
        ))
        .await
        .expect("commit1 token BackendService.ReadFile");
    backend
        .read_symlink(with_bearer(
            ReadSymlinkRequest {
                repo_id: "proj-a-repo".into(),
                symlink_id: sym1_oid.clone(),
            },
            &tok1,
        ))
        .await
        .expect("commit1 token BackendService.ReadSymlink");

    // Incremental checkout with explicit base_tree_id succeeds when token authorizes base_tree_id.
    let mint2_resp = http_client
        .post(&mint_url)
        .bearer_auth("sa-cluster")
        .json(&serde_json::json!({
            "project_id": "proj-a",
            "commit_id": commit2_hex,
            "base_tree_id": tree1_hex,
            "ttl_seconds": 600,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(mint2_resp.status(), StatusCode::OK);
    let tok2_with_base = mint2_resp.json::<serde_json::Value>().await.unwrap()["token"]
        .as_str()
        .unwrap()
        .to_string();
    let co2_inc = ws
        .checkout(with_bearer(
            CheckoutRequest {
                project_id: "proj-a".into(),
                repo_id: String::new(),
                from_tree_id: tree1_hex.clone(),
                to_commit_id: commit2_hex.clone(),
            },
            &tok2_with_base,
        ))
        .await
        .expect("commit2 token with authorized base_tree_id incremental checkout")
        .into_inner();
    assert_eq!(co2_inc.changes.len(), 1);
    assert_eq!(co2_inc.changes[0].path, "later/only_in_c2.txt");

    // Incremental checkout via `base_commit_id` in POST /admin/commit-token (server resolves warm
    // base commit -> base_tree_id automatically, and rejects cross-project base_commit_id with
    // 404).
    assert_eq!(
        http_client
            .post(&mint_url)
            .bearer_auth("sa-cluster")
            .json(&serde_json::json!({
                "project_id": "proj-a",
                "commit_id": commit2_hex,
                "base_commit_id": commit_b_hex,
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        http_client
            .post(&mint_url)
            .bearer_auth("sa-cluster")
            .json(&serde_json::json!({
                "project_id": "proj-a",
                "commit_id": commit2_hex,
                "base_tree_id": tree1_hex,
                "base_commit_id": commit1_hex,
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    let mint2_by_base_commit = http_client
        .post(&mint_url)
        .bearer_auth("sa-cluster")
        .json(&serde_json::json!({
            "project_id": "proj-a",
            "commit_id": commit2_hex,
            "base_commit_id": commit1_hex,
            "ttl_seconds": 600,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(mint2_by_base_commit.status(), StatusCode::OK);
    let mint2_by_base_json: serde_json::Value = mint2_by_base_commit.json().await.unwrap();
    assert_eq!(
        mint2_by_base_json["base_tree_id"].as_str(),
        Some(tree1_hex.as_str())
    );
    let tok2_by_base_commit = mint2_by_base_json["token"].as_str().unwrap().to_string();
    let co2_from_base_commit = ws
        .checkout(with_bearer(
            CheckoutRequest {
                project_id: "proj-a".into(),
                repo_id: String::new(),
                from_tree_id: tree1_hex.clone(),
                to_commit_id: commit2_hex.clone(),
            },
            &tok2_by_base_commit,
        ))
        .await
        .expect("incremental Checkout succeeds with server-resolved base_commit_id -> base_tree_id")
        .into_inner();
    assert_eq!(co2_from_base_commit.changes.len(), 1);
    assert_eq!(co2_from_base_commit.changes[0].path, "later/only_in_c2.txt");

    // Local HMAC commit token carrying `base_commit_id` directly also authorizes incremental
    // Checkout.
    let (tok2_local_base_commit, _) = harness
        .state
        .commit_tokens
        .mint_with_base_commit(
            "proj-a",
            &commit2_hex,
            None,
            Some(&commit1_hex),
            Some(600),
            "system:serviceaccount:jj-server-system:bazel-build",
        )
        .unwrap();
    let co2_from_local_base_commit = ws
        .checkout(with_bearer(
            CheckoutRequest {
                project_id: "proj-a".into(),
                repo_id: String::new(),
                from_tree_id: tree1_hex.clone(),
                to_commit_id: commit2_hex.clone(),
            },
            &tok2_local_base_commit,
        ))
        .await
        .expect("incremental Checkout succeeds with local HMAC base_commit_id claim")
        .into_inner();
    assert_eq!(co2_from_local_base_commit.changes.len(), 1);
    assert_eq!(
        co2_from_local_base_commit.changes[0].path,
        "later/only_in_c2.txt"
    );

    // 4. (b) Commit-scoped token is DENIED on ALL write RPCs, Query, OpStore, and Admin port!
    assert_eq!(
        ws.open_workspace(with_bearer(
            OpenWorkspaceRequest {
                project_id: "proj-a".into(),
                repo_id: "proj-a-repo".into(),
                name: "build".into(),
                base_commit_id: commit1_hex.clone(),
            },
            &tok1,
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        ws.write_changes(with_bearer(
            WriteChangesRequest {
                workspace_id: open_a.workspace_id.clone(),
                first_seq: 10,
                changes: vec![ChangeEntry {
                    seq: 10,
                    path: "x.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: b"x".to_vec(),
                    executable: false,
                    symlink_target: String::new(),
                }],
            },
            &tok1,
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        ws.run_actions(with_bearer(
            RunActionsRequest {
                workspace_id: open_a.workspace_id.clone(),
                min_seq: 0,
                actions: vec![],
            },
            &tok1,
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        ws.close_workspace(with_bearer(
            CloseWorkspaceRequest {
                workspace_id: open_a.workspace_id.clone()
            },
            &tok1,
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        ws.query(with_bearer(
            QueryRequest {
                workspace_id: open_a.workspace_id.clone(),
                min_seq: 0,
                command: "status".into(),
                args: vec![],
                max_bytes: 0,
            },
            &tok1,
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        backend
            .write_file(with_bearer(
                WriteFileRequest {
                    repo_id: "proj-a-repo".into(),
                    content: b"nope".to_vec()
                },
                &tok1,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        backend
            .register_repository(with_bearer(
                RegisterRepositoryRequest {
                    name: Some("evil".into())
                },
                &tok1,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        op_store
            .get_op_heads(with_bearer(
                GetOpHeadsRequest {
                    repo_id: "proj-a-repo".into()
                },
                &tok1,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        admin
            .get_stats(with_bearer(
                GetStatsRequest {
                    project_id: "proj-a".into()
                },
                &tok1,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        http_client
            .post(&mint_url)
            .bearer_auth(&tok1)
            .json(&mint_body)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );

    // 5. (c) Commit-scoped token for commit1 is DENIED on commit2 (same project), commit2's
    //    trees/blobs, unauthorized from_tree_id, revset resolution, AND any other project!
    assert_eq!(
        ws.checkout(with_bearer(
            CheckoutRequest {
                project_id: "proj-a".into(),
                repo_id: String::new(),
                from_tree_id: String::new(),
                to_commit_id: commit2_hex.clone(),
            },
            &tok1,
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    // Unauthorized from_tree_id diff-oracle probe
    assert_eq!(
        ws.checkout(with_bearer(
            CheckoutRequest {
                project_id: "proj-a".into(),
                repo_id: String::new(),
                from_tree_id: tree2_hex.clone(),
                to_commit_id: commit1_hex.clone(),
            },
            &tok1,
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    // Revset probe via repo_id
    assert_eq!(
        ws.checkout(with_bearer(
            CheckoutRequest {
                project_id: "proj-a".into(),
                repo_id: "proj-a-repo".into(),
                from_tree_id: String::new(),
                to_commit_id: "@".into(),
            },
            &tok1,
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        ws.read_tree(with_bearer(
            ReadTreeRequest {
                project_id: "proj-a".into(),
                tree_id: tree2_hex.clone()
            },
            &tok1,
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    let blob_reads_before_denied = fetch_statz(&harness.admin_endpoint(), "proj-a").await
        ["blob_reads_total"]
        .as_u64()
        .unwrap();
    assert_eq!(
        read_blob_all(
            &mut ws,
            with_bearer(
                ReadBlobRequest {
                    project_id: "proj-a".into(),
                    object_id: blob2_hex.clone(),
                    offset: 0,
                    length: 0,
                },
                &tok1,
            ),
        )
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        fetch_statz(&harness.admin_endpoint(), "proj-a").await["blob_reads_total"]
            .as_u64()
            .unwrap(),
        blob_reads_before_denied,
        "denied ReadBlob must not fetch bytes or increment blob_reads_total"
    );
    assert_eq!(
        backend
            .read_commit(with_bearer(
                ReadCommitRequest {
                    repo_id: "proj-a-repo".into(),
                    commit_id: commit2_bytes.clone(),
                },
                &tok1,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        backend
            .read_tree(with_bearer(
                BackendReadTreeReq {
                    repo_id: "proj-a-repo".into(),
                    path: String::new(),
                    tree_id: tree2_bytes.clone(),
                },
                &tok1,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        backend
            .read_file(with_bearer(
                ReadFileRequest {
                    repo_id: "proj-a-repo".into(),
                    file_id: blob2_oid.clone()
                },
                &tok1,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    // Cross-project probes with commit1 token
    assert_eq!(
        ws.checkout(with_bearer(
            CheckoutRequest {
                project_id: "proj-b".into(),
                repo_id: String::new(),
                from_tree_id: String::new(),
                to_commit_id: commit_b_hex.clone(),
            },
            &tok1,
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        ws.read_tree(with_bearer(
            ReadTreeRequest {
                project_id: "proj-b".into(),
                tree_id: tree_b_hex.clone()
            },
            &tok1,
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        read_blob_all(
            &mut ws,
            with_bearer(
                ReadBlobRequest {
                    project_id: "proj-b".into(),
                    object_id: hex::encode(&blob_b_oid),
                    offset: 0,
                    length: 0,
                },
                &tok1,
            ),
        )
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );

    // 6. (d) Tampered, expired, wrong-secret, and "placeholder" tokens fail with Unauthenticated.
    let mut tampered = tok1.clone();
    let last = tampered.pop().unwrap();
    tampered.push(if last == 'A' { 'B' } else { 'A' });
    assert_eq!(
        ws.read_tree(with_bearer(
            ReadTreeRequest {
                project_id: "proj-a".into(),
                tree_id: tree1_hex.clone()
            },
            &tampered,
        ))
        .await
        .unwrap_err()
        .code(),
        Code::Unauthenticated
    );

    let auth_expired = CommitTokenAuthority::from_secret(secret.as_bytes(), 600).unwrap();
    let (expired_tok, _) = auth_expired
        .mint_at(
            "proj-a",
            &commit1_hex,
            None,
            Some(60),
            "bazel-build",
            1_600_000_000,
        )
        .unwrap();
    assert_eq!(
        ws.read_tree(with_bearer(
            ReadTreeRequest {
                project_id: "proj-a".into(),
                tree_id: tree1_hex.clone()
            },
            &expired_tok,
        ))
        .await
        .unwrap_err()
        .code(),
        Code::Unauthenticated
    );

    let auth_wrong =
        CommitTokenAuthority::from_secret(b"different-secret-0123456789abcdef", 600).unwrap();
    let (wrong_secret_tok, _) = auth_wrong
        .mint("proj-a", &commit1_hex, None, Some(600), "bazel-build")
        .unwrap();
    assert_eq!(
        ws.read_tree(with_bearer(
            ReadTreeRequest {
                project_id: "proj-a".into(),
                tree_id: tree1_hex.clone()
            },
            &wrong_secret_tok,
        ))
        .await
        .unwrap_err()
        .code(),
        Code::Unauthenticated
    );

    assert_eq!(
        ws.read_tree(with_bearer(
            ReadTreeRequest {
                project_id: "proj-a".into(),
                tree_id: EMPTY_TREE_SHA1_HEX.into()
            },
            "placeholder",
        ))
        .await
        .unwrap_err()
        .code(),
        Code::Unauthenticated
    );
}

#[test]
fn v10_commit_token_cross_language_vector_with_go_bazel_build() {
    // Must stay byte-for-byte identical to `TestCommitTokenCrossLanguageVector` in
    // `build/bazel-build/pkg/auth/commit_token_test.go`.
    let auth = CommitTokenAuthority::from_secret(b"cross-lang-test-secret-0123456789", 1800)
        .expect("init authority");
    let (token, exp) = auth
        .mint_at(
            "demo-workload",
            "0123456789abcdef0123456789abcdef01234567",
            None,
            Some(1800),
            "system:serviceaccount:jj-server-system:bazel-build",
            1_700_000_000,
        )
        .expect("mint deterministic vector");
    assert_eq!(exp, 1_700_001_800);

    // Exact expected JSON:
    // {"v":1,"project_id":"demo-workload","commit_id":"0123456789abcdef0123456789abcdef01234567","
    // iat":1700000000,"exp":1700001800,"iss":"jj-server","sub":"system:serviceaccount:
    // jj-server-system:bazel-build"}
    let expected_json = r#"{"v":1,"project_id":"demo-workload","commit_id":"0123456789abcdef0123456789abcdef01234567","iat":1700000000,"exp":1700001800,"iss":"jj-server","sub":"system:serviceaccount:jj-server-system:bazel-build"}"#;
    let payload_b64 = token
        .strip_prefix("jjscs1.")
        .unwrap()
        .split_once('.')
        .unwrap()
        .0;
    let decoded = base64::Engine::decode(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD,
        payload_b64,
    )
    .unwrap();
    assert_eq!(String::from_utf8(decoded).unwrap(), expected_json);

    let caller = auth
        .verify_at(&token, 1_700_000_100)
        .expect("verify vector");
    match caller {
        CallerIdentity::CommitScoped {
            sub,
            project_id,
            commit_id,
            base_tree_id,
            base_commit_id,
        } => {
            assert_eq!(sub, "system:serviceaccount:jj-server-system:bazel-build");
            assert_eq!(project_id, "demo-workload");
            assert_eq!(
                hex::encode(commit_id),
                "0123456789abcdef0123456789abcdef01234567"
            );
            assert!(base_tree_id.is_none());
            assert!(base_commit_id.is_none());
        }
        other => panic!("expected CommitScoped, got {other:?}"),
    }
}

#[tokio::test]
async fn backend_service_accepts_over_4mib_blob_payload() {
    let allowlist = "*=jj-server-system/bazel-build";
    let (harness, _tmp) = spawn_v10_harness("jj-v10-bigblob-", Some(allowlist), None).await;
    let mut admin = AdminClient::connect(harness.admin_endpoint())
        .await
        .unwrap();
    admin
        .register_project(with_bearer(
            RegisterProjectRequest {
                project_id: "default".into(),
                object_format: ObjectFormat::Sha1 as i32,
            },
            "sa-cluster",
        ))
        .await
        .unwrap();

    let mut backend = BackendServiceClient::connect(harness.data_endpoint())
        .await
        .unwrap()
        .max_decoding_message_size(256 * 1024 * 1024)
        .max_encoding_message_size(256 * 1024 * 1024);
    let repo = backend
        .register_repository(with_bearer(
            RegisterRepositoryRequest {
                name: Some("kernel-import".into()),
            },
            "sa-cluster",
        ))
        .await
        .unwrap()
        .into_inner();

    let big_blob = vec![0x5au8; 5 * 1024 * 1024];
    let wf = backend
        .write_file(with_bearer(
            WriteFileRequest {
                repo_id: repo.repo_id.clone(),
                content: big_blob.clone(),
            },
            "sa-cluster",
        ))
        .await
        .expect("WriteFile >4 MiB must succeed with 256 MiB server limit")
        .into_inner();
    let mut rf_stream = backend
        .read_file(with_bearer(
            ReadFileRequest {
                repo_id: repo.repo_id,
                file_id: wf.file_id,
            },
            "sa-cluster",
        ))
        .await
        .expect("ReadFile >4 MiB must succeed with 256 MiB server limit")
        .into_inner();
    let mut got_blob = Vec::with_capacity(big_blob.len());
    while let Some(frame) = rf_stream.next().await {
        got_blob.extend_from_slice(&frame.expect("read_file chunk").chunk);
    }
    assert_eq!(got_blob.len(), big_blob.len());
    assert_eq!(got_blob, big_blob);
}

#[tokio::test]
async fn v10_multi_replica_unbound_actor_affinity_persisted_in_workspace_store() {
    // Two independent jj-server replicas sharing the SAME durable Stores (`MemoryStore` simulating
    // shared PostgreSQL `cc_wc_state`), each with its own independent in-memory `actor_projects`
    // cache.
    let tmp = isolated_tempdir("jj-v10-multi-replica-");
    let allowlist = "*=jj-server-system/bazel-build";

    let cfg1 = ServerConfig {
        auth_mode: AuthMode::Strict,
        project_sa_allowlist: Some(allowlist.into()),
        index_cache_dir: Some(tmp.path().join("idx-1")),
        ..ServerConfig::default()
    };
    let mut state1 = AppState::from_config(cfg1).await.expect("state1");
    state1.auth = Arc::new(V10StrictAuthenticator {
        commit_tokens: state1.commit_tokens.clone(),
    });

    // Replica 2 shares `state1.stores` but has fresh empty `actor_projects` + caches.
    let cfg2 = ServerConfig {
        auth_mode: AuthMode::Strict,
        project_sa_allowlist: Some(allowlist.into()),
        index_cache_dir: Some(tmp.path().join("idx-2")),
        ..ServerConfig::default()
    };
    let mut state2 = AppState::from_config(cfg2).await.expect("state2");
    state2.stores = state1.stores.clone();
    state2.auth = Arc::new(V10StrictAuthenticator {
        commit_tokens: state2.commit_tokens.clone(),
    });

    let replica1 = TestServerHarness::spawn_with_state(state1)
        .await
        .expect("spawn replica1");
    let replica2 = TestServerHarness::spawn_with_state(state2)
        .await
        .expect("spawn replica2");

    let mut admin1 = AdminClient::connect(replica1.admin_endpoint())
        .await
        .unwrap();
    let mut ws1 = WorkspacesClient::connect(replica1.data_endpoint())
        .await
        .unwrap();
    let mut ws2 = WorkspacesClient::connect(replica2.data_endpoint())
        .await
        .unwrap();
    let mut backend2 = BackendServiceClient::connect(replica2.data_endpoint())
        .await
        .unwrap();

    for pid in ["proj-a", "proj-b"] {
        admin1
            .register_project(with_bearer(
                RegisterProjectRequest {
                    project_id: pid.into(),
                    object_format: ObjectFormat::Sha1 as i32,
                },
                "sa-cluster",
            ))
            .await
            .unwrap();
    }

    // Seed a commit + blob in proj-b on replica 1 via actor-b.
    let open_b = ws1
        .open_workspace(with_bearer(
            OpenWorkspaceRequest {
                project_id: "proj-b".into(),
                repo_id: "proj-b-agent-b".into(),
                name: "default".into(),
                base_commit_id: String::new(),
            },
            "actor-b-unbound",
        ))
        .await
        .unwrap()
        .into_inner();
    let b_bytes = b"multi-replica secret proj-b\n";
    let b_oid = compute_git_blob_hash_with_format(ProjectFormat::Sha1, b_bytes);
    ws1.write_changes(with_bearer(
        WriteChangesRequest {
            workspace_id: open_b.workspace_id.clone(),
            first_seq: 1,
            changes: vec![ChangeEntry {
                seq: 1,
                path: "secret.txt".into(),
                kind: ChangeKind::File as i32,
                content: b_bytes.to_vec(),
                executable: false,
                symlink_target: String::new(),
            }],
        },
        "actor-b-unbound",
    ))
    .await
    .unwrap();
    let commit_b_hex = ws1
        .run_actions(with_bearer(
            RunActionsRequest {
                workspace_id: open_b.workspace_id.clone(),
                min_seq: 1,
                actions: vec![Action {
                    action: Some(action::Action::Commit(CommitAction {
                        message: "proj-b commit".into(),
                        paths: vec![],
                    })),
                }],
            },
            "actor-b-unbound",
        ))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;
    let tree_b_hex = ws1
        .checkout(with_bearer(
            CheckoutRequest {
                project_id: "proj-b".into(),
                repo_id: String::new(),
                from_tree_id: String::new(),
                to_commit_id: commit_b_hex.clone(),
            },
            "actor-b-unbound",
        ))
        .await
        .unwrap()
        .into_inner()
        .tree_id;

    // Unbound actor-a opens a workspace in proj-a on REPLICA 1 only.
    let open_a = ws1
        .open_workspace(with_bearer(
            OpenWorkspaceRequest {
                project_id: "proj-a".into(),
                repo_id: "proj-a-agent-a-unbound".into(),
                name: "default".into(),
                base_commit_id: String::new(),
            },
            "actor-a-unbound",
        ))
        .await
        .expect("actor-a opens proj-a ws on replica1")
        .into_inner();

    // Confirm replica 2 has ZERO cached affinity for actor-a before the request arrives.
    assert!(
        replica2.state.actor_projects.is_empty(),
        "replica2 actor_projects must start empty to test WorkspaceStore hydration"
    );

    // Every cross-project read/write targeting proj-b on REPLICA 2 MUST fail PermissionDenied
    // by hydrating actor-a's durable workspace affinity from `WorkspaceStore`.
    assert_eq!(
        ws2.read_tree(with_bearer(
            ReadTreeRequest {
                project_id: "proj-b".into(),
                tree_id: tree_b_hex.clone()
            },
            "actor-a-unbound",
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        read_blob_all(
            &mut ws2,
            with_bearer(
                ReadBlobRequest {
                    project_id: "proj-b".into(),
                    object_id: hex::encode(&b_oid),
                    offset: 0,
                    length: 0,
                },
                "actor-a-unbound",
            ),
        )
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        ws2.checkout(with_bearer(
            CheckoutRequest {
                project_id: "proj-b".into(),
                repo_id: String::new(),
                from_tree_id: String::new(),
                to_commit_id: commit_b_hex.clone(),
            },
            "actor-a-unbound",
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        ws2.open_workspace(with_bearer(
            OpenWorkspaceRequest {
                project_id: "proj-b".into(),
                repo_id: "proj-b-agent-a-unbound".into(),
                name: "default".into(),
                base_commit_id: String::new(),
            },
            "actor-a-unbound",
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        backend2
            .read_commit(with_bearer(
                ReadCommitRequest {
                    repo_id: "proj-b-agent-b".into(),
                    commit_id: hex::decode(&commit_b_hex).unwrap(),
                },
                "actor-a-unbound",
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );

    // Same-project read on REPLICA 2 still succeeds!
    ws2.read_tree(with_bearer(
        ReadTreeRequest {
            project_id: "proj-a".into(),
            tree_id: EMPTY_TREE_SHA1_HEX.into(),
        },
        "actor-a-unbound",
    ))
    .await
    .expect("actor-a reads own proj-a on replica2");

    // Closing the workspace on replica 2 clears affinity in store + cache.
    let closed = ws2
        .close_workspace(with_bearer(
            CloseWorkspaceRequest {
                workspace_id: open_a.workspace_id,
            },
            "actor-a-unbound",
        ))
        .await
        .expect("close proj-a ws on replica2")
        .into_inner();
    assert!(closed.closed);
    assert!(replica2
        .state
        .stores
        .workspaces
        .list_projects_for_owner("actor/jj-server-agents/agent-a-unbound")
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn v10_real_server_authenticator_accepts_x_jj_server_commit_token_header() {
    // Exercises production `ServerAuthenticator` (no test mock!) with `x-jj-server-commit-token`
    // gRPC metadata header (used when bazel-buildd/jj runs behind egress proxy header replacement).
    let tmp = isolated_tempdir("jj-v10-xheader-");
    let secret = "real-auth-x-header-secret-01234567";
    let cfg = ServerConfig {
        auth_mode: AuthMode::Strict,
        commit_token_secret: Some(secret.into()),
        index_cache_dir: Some(tmp.path().join("idx")),
        ..ServerConfig::default()
    };
    let harness = TestServerHarness::spawn(cfg)
        .await
        .expect("spawn strict harness with real ServerAuthenticator");

    harness
        .state
        .stores
        .objects
        .register_project("build-proj", ProjectFormat::Sha1)
        .await
        .unwrap();
    let root_commit_hex = "0000000000000000000000000000000000000000";
    let (tok, _) = harness
        .state
        .commit_tokens
        .mint(
            "build-proj",
            root_commit_hex,
            None,
            Some(600),
            "system:serviceaccount:jj-server-system:bazel-build",
        )
        .unwrap();

    let mut ws = WorkspacesClient::connect(harness.data_endpoint())
        .await
        .unwrap();
    let mut admin = AdminClient::connect(harness.admin_endpoint())
        .await
        .unwrap();

    // 1. ReadTree via x-jj-server-commit-token succeeds (even if an invalid/egress Authorization
    //    header is also present).
    let mut rt_req = tonic::Request::new(ReadTreeRequest {
        project_id: "build-proj".into(),
        tree_id: EMPTY_TREE_SHA1_HEX.into(),
    });
    rt_req.metadata_mut().insert(
        "x-jj-server-commit-token",
        MetadataValue::try_from(tok.as_str()).unwrap(),
    );
    rt_req.metadata_mut().insert(
        "authorization",
        MetadataValue::from_static("Bearer ignored-when-commit-header-present"),
    );
    let rt_resp = ws
        .read_tree(rt_req)
        .await
        .expect("x-jj-server-commit-token allows scoped ReadTree")
        .into_inner();
    assert_eq!(rt_resp.tree_id, EMPTY_TREE_SHA1_HEX);

    // 2. Write RPC via x-jj-server-commit-token is DENIED with PermissionDenied.
    let mut ow_req = tonic::Request::new(OpenWorkspaceRequest {
        project_id: "build-proj".into(),
        repo_id: "build-proj-repo".into(),
        name: "default".into(),
        base_commit_id: String::new(),
    });
    ow_req.metadata_mut().insert(
        "x-jj-server-commit-token",
        MetadataValue::try_from(tok.as_str()).unwrap(),
    );
    assert_eq!(
        ws.open_workspace(ow_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    // 3. Admin port via x-jj-server-commit-token is DENIED with PermissionDenied.
    let mut adm_req = tonic::Request::new(GetStatsRequest {
        project_id: "build-proj".into(),
    });
    adm_req.metadata_mut().insert(
        "x-jj-server-commit-token",
        MetadataValue::try_from(tok.as_str()).unwrap(),
    );
    assert_eq!(
        admin.get_stats(adm_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    // 4. Malformed x-jj-server-commit-token fails closed with Unauthenticated.
    let mut bad_req = tonic::Request::new(ReadTreeRequest {
        project_id: "build-proj".into(),
        tree_id: EMPTY_TREE_SHA1_HEX.into(),
    });
    bad_req.metadata_mut().insert(
        "x-jj-server-commit-token",
        MetadataValue::from_static("jjscs1.bad.sig"),
    );
    assert_eq!(
        ws.read_tree(bad_req).await.unwrap_err().code(),
        Code::Unauthenticated
    );
}
