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

use std::collections::{BTreeMap, HashSet};
use std::os::unix::fs::{symlink as unix_symlink, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::process::Command;

use futures::StreamExt as _;
use jjserver_proto::commit_store::backend::backend_service_server::BackendService as _;
use jjserver_proto::commit_store::backend::{
    tree_value, Commit as ProtoCommit, File as ProtoFile, ReadCommitRequest, ReadFileRequest,
    ReadSymlinkRequest, ReadTreeRequest, RegisterRepositoryRequest, Signature as ProtoSignature,
    Timestamp as ProtoTimestamp, TreeEntry as ProtoTreeEntry, TreeValue as ProtoTreeValue,
    WriteCommitRequest, WriteFileRequest, WriteSymlinkRequest, WriteTreeRequest,
};
use jjserver_proto::commit_store::op_store::op_store_service_server::OpStoreService as _;
use jjserver_proto::commit_store::op_store::{
    GetOpHeadsRequest, Operation as ProtoOperation, OperationMetadata as ProtoOpMeta,
    ReadOperationRequest, ReadViewRequest, UpdateOpHeadsRequest, View as ProtoView,
    WriteOperationRequest, WriteViewRequest,
};
use jjserver_proto::jjserver::v1::workspaces_server::Workspaces as _;
use jjserver_proto::jjserver::v1::{
    action, Action, BookmarkSetAction, ChangeEntry, ChangeKind, CheckoutRequest,
    CloseWorkspaceRequest, CommitAction, MergeAction, NewAction, OpenWorkspaceRequest,
    QueryRequest, RestoreAction, RunActionsRequest, WriteChangesRequest,
};
use serde::Deserialize;
use tonic::Code;

use super::{
    CommitStoreBackendService, CommitStoreOpStoreService, WorkspacesServiceImpl,
    EXPECTED_DIGEST_HEADER,
};
use crate::config::ServerConfig;
use crate::hash_utils::{
    decode_change_id_reverse_hex, root_commit_id_bytes, EMPTY_TREE_SHA1_HEX,
    ROOT_OPERATION_ID_BYTES, ROOT_VIEW_ID_BYTES,
};
use crate::traits::{CallerIdentity, ProjectFormat};
use crate::AppState;

const GIT_VECTORS_PATH: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../fixtures/git_vectors/vectors.json"
);

fn isolated_temp_base() -> PathBuf {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let candidate = std::env::temp_dir();
    let dir = if candidate.is_absolute() && !candidate.starts_with(&manifest_dir) {
        candidate.join("jj-server-tmp-wp2-3")
    } else {
        PathBuf::from("/tmp/jj-server-tmp-wp2-3")
    };
    std::fs::create_dir_all(&dir).expect("create isolated temp dir");
    dir
}

fn new_isolated_tempdir(prefix: &str) -> tempfile::TempDir {
    let base = isolated_temp_base();
    let td = tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in(&base)
        .expect("create tempdir");
    assert!(!td.path().starts_with(env!("CARGO_MANIFEST_DIR")));
    td
}

async fn make_test_state_with_config(mut cfg: ServerConfig) -> (AppState, tempfile::TempDir) {
    let idx_dir = new_isolated_tempdir("jj-wp23-idx-");
    cfg.index_cache_dir = Some(idx_dir.path().to_path_buf());
    let state = AppState::from_config(cfg).await.expect("init AppState");
    (state, idx_dir)
}

async fn make_test_state() -> (AppState, tempfile::TempDir) {
    make_test_state_with_config(ServerConfig::default()).await
}

fn req_with_caller<T>(msg: T, caller: CallerIdentity) -> tonic::Request<T> {
    let mut r = tonic::Request::new(msg);
    r.extensions_mut().insert(caller);
    r
}

fn actor_caller(name: &str, uid: &str, worker_for_actor: bool) -> CallerIdentity {
    CallerIdentity::Actor {
        sub: format!("actor/jj-server-agents/{name}"),
        atespace: "jj-server-agents".to_string(),
        actor_name: name.to_string(),
        actor_uid: uid.to_string(),
        is_worker_for_actor: worker_for_actor,
        bound_project: None,
    }
}

fn sa_caller(ns: &str, name: &str) -> CallerIdentity {
    CallerIdentity::ServiceAccount {
        sub: format!("system:serviceaccount:{ns}:{name}"),
        namespace: ns.to_string(),
        name: name.to_string(),
    }
}

// ============================================================================
// 1. Upstream 15 RPCs + Digest Verification + Auth & Ownership Enforcement
// ============================================================================

#[tokio::test]
async fn wp2_3_upstream_15_rpcs_and_digest_mismatch_rejection() {
    let (state, _idx) = make_test_state().await;
    let backend = CommitStoreBackendService::new(state.clone());
    let op_store = CommitStoreOpStoreService::new(state.clone());

    // 1. RegisterRepository
    let reg = backend
        .register_repository(tonic::Request::new(RegisterRepositoryRequest {
            name: Some("upstream-repo".to_string()),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reg.repo_id, "upstream-repo");

    // 2. WriteFile + digest mismatch check + 3. ReadFile
    let mut bad_wf = tonic::Request::new(WriteFileRequest {
        repo_id: "upstream-repo".to_string(),
        content: b"hello world\n".to_vec(),
    });
    bad_wf.metadata_mut().insert(
        EXPECTED_DIGEST_HEADER,
        "0000000000000000000000000000000000000001".parse().unwrap(),
    );
    assert_eq!(
        backend.write_file(bad_wf).await.unwrap_err().code(),
        Code::InvalidArgument
    );

    let wf = backend
        .write_file(tonic::Request::new(WriteFileRequest {
            repo_id: "upstream-repo".to_string(),
            content: b"hello world\n".to_vec(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        hex::encode(&wf.file_id),
        "3b18e512dba79e4c8300dd08aeb37f8e728b8dad"
    );

    let mut rf_stream = backend
        .read_file(tonic::Request::new(ReadFileRequest {
            repo_id: "upstream-repo".to_string(),
            file_id: wf.file_id.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    let mut read_bytes = Vec::new();
    while let Some(chunk) = rf_stream.next().await {
        read_bytes.extend_from_slice(&chunk.unwrap().chunk);
    }
    assert_eq!(read_bytes, b"hello world\n");

    // 4. WriteSymlink + digest mismatch + 5. ReadSymlink
    let mut bad_ws = tonic::Request::new(WriteSymlinkRequest {
        repo_id: "upstream-repo".to_string(),
        target: "../shared/target.txt".to_string(),
    });
    bad_ws.metadata_mut().insert(
        EXPECTED_DIGEST_HEADER,
        "1111111111111111111111111111111111111111".parse().unwrap(),
    );
    assert_eq!(
        backend.write_symlink(bad_ws).await.unwrap_err().code(),
        Code::InvalidArgument
    );

    let wsym = backend
        .write_symlink(tonic::Request::new(WriteSymlinkRequest {
            repo_id: "upstream-repo".to_string(),
            target: "../shared/target.txt".to_string(),
        }))
        .await
        .unwrap()
        .into_inner();
    let rsym = backend
        .read_symlink(tonic::Request::new(ReadSymlinkRequest {
            repo_id: "upstream-repo".to_string(),
            symlink_id: wsym.symlink_id.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(rsym.target, "../shared/target.txt");

    // 6. WriteTree + duplicate entry & digest mismatch + 7. ReadTree
    let tree_entry = ProtoTreeEntry {
        name: "hello.txt".to_string(),
        value: Some(ProtoTreeValue {
            value: Some(tree_value::Value::File(ProtoFile {
                id: wf.file_id.clone(),
                executable: false,
                copy_id: Vec::new(),
            })),
        }),
    };
    assert_eq!(
        backend
            .write_tree(tonic::Request::new(WriteTreeRequest {
                repo_id: "upstream-repo".to_string(),
                path: String::new(),
                entries: vec![tree_entry.clone(), tree_entry.clone()],
            }))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );

    let mut bad_wt = tonic::Request::new(WriteTreeRequest {
        repo_id: "upstream-repo".to_string(),
        path: String::new(),
        entries: vec![tree_entry.clone()],
    });
    bad_wt.metadata_mut().insert(
        EXPECTED_DIGEST_HEADER,
        "2222222222222222222222222222222222222222".parse().unwrap(),
    );
    assert_eq!(
        backend.write_tree(bad_wt).await.unwrap_err().code(),
        Code::InvalidArgument
    );

    let wt = backend
        .write_tree(tonic::Request::new(WriteTreeRequest {
            repo_id: "upstream-repo".to_string(),
            path: String::new(),
            entries: vec![tree_entry],
        }))
        .await
        .unwrap()
        .into_inner();
    let rt = backend
        .read_tree(tonic::Request::new(ReadTreeRequest {
            repo_id: "upstream-repo".to_string(),
            tree_id: wt.tree_id.clone(),
            path: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(rt.entries.len(), 1);
    assert_eq!(rt.entries[0].name, "hello.txt");

    // 8. WriteCommit + client commit_id mismatch + 9. ReadCommit
    let commit_proto = ProtoCommit {
        commit_id: vec![0xaa; 20], // mismatched client digest!
        change_id: vec![0x01; 16],
        parent_commit_ids: vec![root_commit_id_bytes(ProjectFormat::Sha1)],
        root_tree_id: vec![wt.tree_id.clone()],
        description: "test commit\n".to_string(),
        author: Some(ProtoSignature {
            name: "Alice".to_string(),
            email: "alice@example.com".to_string(),
            timestamp: Some(ProtoTimestamp {
                millis_since_epoch: 1_700_000_000_000,
                tz_offset: 0,
            }),
        }),
        committer: Some(ProtoSignature {
            name: "Alice".to_string(),
            email: "alice@example.com".to_string(),
            timestamp: Some(ProtoTimestamp {
                millis_since_epoch: 1_700_000_000_000,
                tz_offset: 0,
            }),
        }),
        predecessors: Vec::new(),
        conflict_labels: Vec::new(),
        secure_sig: None,
    };
    assert_eq!(
        backend
            .write_commit(tonic::Request::new(WriteCommitRequest {
                repo_id: "upstream-repo".to_string(),
                commit: Some(commit_proto.clone()),
            }))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );

    let mut valid_commit = commit_proto;
    valid_commit.commit_id.clear();
    let wc = backend
        .write_commit(tonic::Request::new(WriteCommitRequest {
            repo_id: "upstream-repo".to_string(),
            commit: Some(valid_commit),
        }))
        .await
        .unwrap()
        .into_inner();
    let rc = backend
        .read_commit(tonic::Request::new(ReadCommitRequest {
            repo_id: "upstream-repo".to_string(),
            commit_id: wc.commit_id.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(rc.commit.unwrap().description, "test commit\n");

    // 10. WriteView + digest mismatch + 11. ReadView
    let view = ProtoView {
        head_ids: vec![wc.commit_id.clone()],
        wc_commit_ids: [("default".to_string(), wc.commit_id.clone())]
            .into_iter()
            .collect(),
        local_bookmarks: Default::default(),
        remote_bookmarks: Default::default(),
    };
    let mut bad_wv = tonic::Request::new(WriteViewRequest {
        repo_id: "upstream-repo".to_string(),
        view: Some(view.clone()),
    });
    bad_wv.metadata_mut().insert(
        EXPECTED_DIGEST_HEADER,
        "33333333333333333333333333333333".parse().unwrap(),
    );
    assert_eq!(
        op_store.write_view(bad_wv).await.unwrap_err().code(),
        Code::InvalidArgument
    );

    let wv = op_store
        .write_view(tonic::Request::new(WriteViewRequest {
            repo_id: "upstream-repo".to_string(),
            view: Some(view),
        }))
        .await
        .unwrap()
        .into_inner();
    let rv = op_store
        .read_view(tonic::Request::new(ReadViewRequest {
            repo_id: "upstream-repo".to_string(),
            view_id: wv.view_id.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(rv.view.unwrap().head_ids, vec![wc.commit_id.clone()]);

    // Root view read
    let root_rv = op_store
        .read_view(tonic::Request::new(ReadViewRequest {
            repo_id: "upstream-repo".to_string(),
            view_id: ROOT_VIEW_ID_BYTES.to_vec(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(root_rv.view.unwrap().head_ids.len(), 1);

    // 12. WriteOperation + digest mismatch + 13. ReadOperation
    let op = ProtoOperation {
        view_id: wv.view_id.clone(),
        parents: vec![ROOT_OPERATION_ID_BYTES.to_vec()],
        metadata: Some(ProtoOpMeta {
            start_time_millis: 1000,
            end_time_millis: 1001,
            description: "test op".to_string(),
            is_snapshot: false,
            workspace_name: Some("default".to_string()),
            hostname: "jj-server".to_string(),
            username: "alice".to_string(),
            attributes: Default::default(),
        }),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };
    let mut bad_wo = tonic::Request::new(WriteOperationRequest {
        repo_id: "upstream-repo".to_string(),
        operation: Some(op.clone()),
    });
    bad_wo.metadata_mut().insert(
        EXPECTED_DIGEST_HEADER,
        "44444444444444444444444444444444".parse().unwrap(),
    );
    assert_eq!(
        op_store.write_operation(bad_wo).await.unwrap_err().code(),
        Code::InvalidArgument
    );

    let wo = op_store
        .write_operation(tonic::Request::new(WriteOperationRequest {
            repo_id: "upstream-repo".to_string(),
            operation: Some(op),
        }))
        .await
        .unwrap()
        .into_inner();
    let ro = op_store
        .read_operation(tonic::Request::new(ReadOperationRequest {
            repo_id: "upstream-repo".to_string(),
            operation_id: wo.operation_id.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(ro.operation.unwrap().view_id, wv.view_id);

    // 14. GetOpHeads + 15. UpdateOpHeads
    let initial_heads = op_store
        .get_op_heads(tonic::Request::new(GetOpHeadsRequest {
            repo_id: "upstream-repo".to_string(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        initial_heads.op_head_ids,
        vec![ROOT_OPERATION_ID_BYTES.to_vec()]
    );

    let updated = op_store
        .update_op_heads(tonic::Request::new(UpdateOpHeadsRequest {
            repo_id: "upstream-repo".to_string(),
            old_op_head_ids: initial_heads.op_head_ids,
            new_op_head_id: wo.operation_id.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(updated.current_op_head_ids, vec![wo.operation_id]);
}

#[tokio::test]
async fn wp2_3_actor_ownership_worker_for_actor_and_backpressure_checks() {
    let cfg = ServerConfig {
        workspaces_max_pending_bytes: 128, // small cap to test RESOURCE_EXHAUSTED
        ..ServerConfig::default()
    };
    let (state, _idx) = make_test_state_with_config(cfg).await;
    let svc = WorkspacesServiceImpl::new(state.clone());

    let actor1 = actor_caller("actor-1", "uid-111", false);
    let actor2 = actor_caller("actor-2", "uid-222", false);
    let worker_tok = actor_caller("actor-1", "uid-111", true);

    // worker-for-actor rejected on OpenWorkspace
    assert_eq!(
        svc.open_workspace(req_with_caller(
            OpenWorkspaceRequest {
                project_id: "demo".to_string(),
                repo_id: "demo-actor-1".to_string(),
                name: "default".to_string(),
                base_commit_id: String::new(),
            },
            worker_tok.clone(),
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );

    // Actor cannot open workspace if repo_id does not end with actorName
    assert_eq!(
        svc.open_workspace(req_with_caller(
            OpenWorkspaceRequest {
                project_id: "demo".to_string(),
                repo_id: "demo-other-repo".to_string(),
                name: "default".to_string(),
                base_commit_id: String::new(),
            },
            actor1.clone(),
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );

    // Valid OpenWorkspace for actor-1
    let open = svc
        .open_workspace(req_with_caller(
            OpenWorkspaceRequest {
                project_id: "demo".to_string(),
                repo_id: "demo-actor-1".to_string(),
                name: String::new(), // defaults to "default"
                base_commit_id: String::new(),
            },
            actor1.clone(),
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(open.workspace_id, "demo-actor-1/default");
    assert_eq!(open.tree_id, EMPTY_TREE_SHA1_HEX);

    // Reopen by same actor returns current @
    let reopen = svc
        .open_workspace(req_with_caller(
            OpenWorkspaceRequest {
                project_id: "demo".to_string(),
                repo_id: "demo-actor-1".to_string(),
                name: "default".to_string(),
                base_commit_id: String::new(),
            },
            actor1.clone(),
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reopen.wc_commit_id, open.wc_commit_id);

    // Cross-actor WriteChanges / Query / CloseWorkspace rejected
    assert_eq!(
        svc.write_changes(req_with_caller(
            WriteChangesRequest {
                workspace_id: open.workspace_id.clone(),
                first_seq: 1,
                changes: vec![],
            },
            actor2.clone(),
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        svc.query(req_with_caller(
            QueryRequest {
                workspace_id: open.workspace_id.clone(),
                min_seq: 0,
                command: "status".to_string(),
                args: vec![],
                max_bytes: 0,
            },
            actor2.clone(),
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );

    // Reserved / invalid paths rejected
    for bad_path in ["", "/abs.txt", "../up.txt", ".jj", ".jj/repo/store"] {
        assert_eq!(
            svc.write_changes(req_with_caller(
                WriteChangesRequest {
                    workspace_id: open.workspace_id.clone(),
                    first_seq: 1,
                    changes: vec![ChangeEntry {
                        path: bad_path.to_string(),
                        kind: ChangeKind::File as i32,
                        content: b"x".to_vec(),
                        symlink_target: String::new(),
                        executable: false,
                        seq: 1,
                    }],
                },
                actor1.clone(),
            ))
            .await
            .unwrap_err()
            .code(),
            Code::InvalidArgument,
            "path {bad_path:?} should be rejected"
        );
    }

    // Sequence gap rejected
    assert_eq!(
        svc.write_changes(req_with_caller(
            WriteChangesRequest {
                workspace_id: open.workspace_id.clone(),
                first_seq: 2, // gap! expected 1
                changes: vec![ChangeEntry {
                    path: "ok.txt".to_string(),
                    kind: ChangeKind::File as i32,
                    content: b"hi".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 2,
                }],
            },
            actor1.clone(),
        ))
        .await
        .unwrap_err()
        .code(),
        Code::FailedPrecondition
    );

    // Exceeding maxPendingBytes (128 bytes) returns RESOURCE_EXHAUSTED
    assert_eq!(
        svc.write_changes(req_with_caller(
            WriteChangesRequest {
                workspace_id: open.workspace_id.clone(),
                first_seq: 1,
                changes: vec![ChangeEntry {
                    path: "big.bin".to_string(),
                    kind: ChangeKind::File as i32,
                    content: vec![b'A'; 200],
                    symlink_target: String::new(),
                    executable: false,
                    seq: 1,
                }],
            },
            actor1.clone(),
        ))
        .await
        .unwrap_err()
        .code(),
        Code::ResourceExhausted
    );

    // Within cap succeeds, commits, and records actor attribution in CommitExtras!
    let wc_resp = svc
        .write_changes(req_with_caller(
            WriteChangesRequest {
                workspace_id: open.workspace_id.clone(),
                first_seq: 1,
                changes: vec![ChangeEntry {
                    path: "ok.txt".to_string(),
                    kind: ChangeKind::File as i32,
                    content: b"attributed content\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 1,
                }],
            },
            actor1.clone(),
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(wc_resp.applied_seq, 1);

    let act_resp = svc
        .run_actions(req_with_caller(
            RunActionsRequest {
                workspace_id: open.workspace_id.clone(),
                min_seq: 1,
                actions: vec![Action {
                    action: Some(action::Action::Commit(CommitAction {
                        message: "actor commit".to_string(),
                        paths: vec![],
                    })),
                }],
            },
            actor1.clone(),
        ))
        .await
        .unwrap()
        .into_inner();
    let created_bytes = hex::decode(&act_resp.created_commit_id).unwrap();
    let extras = state
        .stores
        .objects
        .get_commit_extras("demo", &created_bytes)
        .await
        .unwrap()
        .expect("CommitExtras stored");
    assert_eq!(extras.author_repo_id, "demo-actor-1");
    assert_eq!(
        extras.actor_sub.as_deref(),
        Some("actor/jj-server-agents/actor-1")
    );
    assert_eq!(extras.actor_uid.as_deref(), Some("uid-111"));

    // CloseWorkspace deletes wc state while preserving commits
    let closed = svc
        .close_workspace(req_with_caller(
            CloseWorkspaceRequest {
                workspace_id: open.workspace_id.clone(),
            },
            actor1,
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(closed.closed);
    assert!(state
        .stores
        .objects
        .get_commit("demo", &created_bytes)
        .await
        .unwrap()
        .is_some());
}

#[tokio::test]
async fn wp2_3_cross_repo_task_merge_queries_and_checkout() {
    let (state, _idx) = make_test_state().await;
    let svc = WorkspacesServiceImpl::new(state.clone());
    let operator_sa = sa_caller("jj-server-system", "jj-server-operator");

    // Seed integration repo
    let seed_ws = svc
        .open_workspace(req_with_caller(
            OpenWorkspaceRequest {
                project_id: "demo-workload".to_string(),
                repo_id: "demo-workload-integration".to_string(),
                name: "main".to_string(),
                base_commit_id: String::new(),
            },
            operator_sa.clone(),
        ))
        .await
        .unwrap()
        .into_inner();

    svc.write_changes(req_with_caller(
        WriteChangesRequest {
            workspace_id: seed_ws.workspace_id.clone(),
            first_seq: 1,
            changes: vec![ChangeEntry {
                path: "README.md".to_string(),
                kind: ChangeKind::File as i32,
                content: b"# Demo Shop\n".to_vec(),
                symlink_target: String::new(),
                executable: false,
                seq: 1,
            }],
        },
        operator_sa.clone(),
    ))
    .await
    .unwrap();

    let seed_commit = svc
        .run_actions(req_with_caller(
            RunActionsRequest {
                workspace_id: seed_ws.workspace_id.clone(),
                min_seq: 1,
                actions: vec![
                    Action {
                        action: Some(action::Action::Commit(CommitAction {
                            message: "seed commit".to_string(),
                            paths: vec![],
                        })),
                    },
                    Action {
                        action: Some(action::Action::BookmarkSet(BookmarkSetAction {
                            name: "main".to_string(),
                            revision: "@-".to_string(),
                            allow_backwards: false,
                        })),
                    },
                ],
            },
            operator_sa.clone(),
        ))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;

    // Two independent task actors open workspaces in THEIR OWN repos on `seed_commit`
    let mut task_commits = Vec::new();
    for (actor_name, pkg, body) in [
        (
            "task-1",
            "currency",
            b"def format_price(): pass\n".as_slice(),
        ),
        (
            "task-2",
            "shipping",
            b"def calc_shipping(): pass\n".as_slice(),
        ),
    ] {
        let caller = actor_caller(actor_name, &format!("uid-{actor_name}"), false);
        let repo_id = format!("demo-workload-{actor_name}");
        let ws = svc
            .open_workspace(req_with_caller(
                OpenWorkspaceRequest {
                    project_id: "demo-workload".to_string(),
                    repo_id,
                    name: "default".to_string(),
                    base_commit_id: seed_commit.clone(),
                },
                caller.clone(),
            ))
            .await
            .unwrap()
            .into_inner();

        svc.write_changes(req_with_caller(
            WriteChangesRequest {
                workspace_id: ws.workspace_id.clone(),
                first_seq: 1,
                changes: vec![ChangeEntry {
                    path: format!("shop/{pkg}/{pkg}.py"),
                    kind: ChangeKind::File as i32,
                    content: body.to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 1,
                }],
            },
            caller.clone(),
        ))
        .await
        .unwrap();

        // Check `Query("diff", ["--name-only"])` snapshots pending changes first!
        let q_diff = svc
            .query(req_with_caller(
                QueryRequest {
                    workspace_id: ws.workspace_id.clone(),
                    min_seq: 1,
                    command: "diff".to_string(),
                    args: vec!["--name-only".to_string()],
                    max_bytes: 0,
                },
                caller.clone(),
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(q_diff.output.trim(), format!("shop/{pkg}/{pkg}.py"));
        assert!(!q_diff.truncated);

        let committed = svc
            .run_actions(req_with_caller(
                RunActionsRequest {
                    workspace_id: ws.workspace_id.clone(),
                    min_seq: 1,
                    actions: vec![Action {
                        action: Some(action::Action::Commit(CommitAction {
                            message: format!("feat: add {pkg}"),
                            paths: vec![],
                        })),
                    }],
                },
                caller,
            ))
            .await
            .unwrap()
            .into_inner();
        task_commits.push(committed.created_commit_id);
    }

    // Operator SA merges both cross-repo task commits on `demo-workload-integration/main`
    let merge_resp = svc
        .run_actions(req_with_caller(
            RunActionsRequest {
                workspace_id: seed_ws.workspace_id.clone(),
                min_seq: 0,
                actions: vec![Action {
                    action: Some(action::Action::Merge(MergeAction {
                        parent_revisions: task_commits.clone(),
                        message: "Merge 2 agent heads".to_string(),
                        bookmark_name: "main".to_string(),
                    })),
                }],
            },
            operator_sa.clone(),
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(merge_resp.conflicted_paths.is_empty());
    assert_eq!(merge_resp.created_commit_id.len(), 40);
    // Integration workspace received the two new files in working_copy_changes!
    let wc_paths: Vec<&str> = merge_resp
        .working_copy_changes
        .iter()
        .map(|c| c.path.as_str())
        .collect();
    assert_eq!(
        wc_paths,
        vec!["shop/currency/currency.py", "shop/shipping/shipping.py"]
    );

    // Checkout from empty tree to merge commit returns all 3 files
    let co = svc
        .checkout(tonic::Request::new(CheckoutRequest {
            project_id: "demo-workload".to_string(),
            repo_id: String::new(),
            from_tree_id: String::new(),
            to_commit_id: merge_resp.created_commit_id.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    let co_paths: Vec<&str> = co.changes.iter().map(|c| c.path.as_str()).collect();
    assert_eq!(
        co_paths,
        vec![
            "README.md",
            "shop/currency/currency.py",
            "shop/shipping/shipping.py"
        ]
    );

    // Exercise Query commands (`status`, `log`, `show`, `op log`, `evolog`, `resolve`) + truncation
    for (cmd, args) in [
        ("status", vec![]),
        ("log", vec!["-r".to_string(), "main".to_string()]),
        ("show", vec!["main".to_string()]),
        ("op log", vec!["-n".to_string(), "5".to_string()]),
        ("evolog", vec!["-r".to_string(), "@".to_string()]),
        ("resolve", vec!["--list".to_string()]),
    ] {
        let q = svc
            .query(req_with_caller(
                QueryRequest {
                    workspace_id: seed_ws.workspace_id.clone(),
                    min_seq: 0,
                    command: cmd.to_string(),
                    args,
                    max_bytes: 0,
                },
                operator_sa.clone(),
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(q.exit_code, 0, "query {cmd} failed");
        assert!(!q.output.is_empty(), "query {cmd} returned empty output");
        if cmd == "show" {
            assert!(
                q.output.contains("Tree ID:"),
                "show missing Tree ID: {}",
                q.output
            );
            assert!(
                q.output.contains("Parents:"),
                "show missing Parents: {}",
                q.output
            );
        }
    }

    let q_trunc = svc
        .query(req_with_caller(
            QueryRequest {
                workspace_id: seed_ws.workspace_id.clone(),
                min_seq: 0,
                command: "show".to_string(),
                args: vec!["main".to_string()],
                max_bytes: 16,
            },
            operator_sa,
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(q_trunc.truncated);
    assert!(q_trunc.output.len() <= 16);
}

// ============================================================================
// 2(a). Mandatory Git SHA-1 Compatibility Suite (vectors.json + /usr/bin/jj & /usr/bin/git)
// ============================================================================

#[derive(Debug, Deserialize)]
struct GoldenVectors {
    blobs: Vec<GoldenBlob>,
    trees: Vec<GoldenTree>,
    commits: Vec<GoldenCommit>,
}

#[derive(Debug, Deserialize)]
struct GoldenBlob {
    name: String,
    content_utf8: String,
    content_hex: String,
    expected_sha1: String,
    expected_sha256: String,
}

#[derive(Debug, Deserialize)]
struct GoldenTree {
    name: String,
    entries: Vec<GoldenTreeEntry>,
    expected_sha1: String,
}

#[derive(Debug, Deserialize)]
struct GoldenTreeEntry {
    name: String,
    mode: String,
    oid: String,
}

#[derive(Debug, Deserialize)]
struct GoldenSig {
    name: String,
    email: String,
    unix_seconds: i64,
    tz_offset_minutes: i32,
}

#[derive(Debug, Deserialize)]
struct GoldenCommitSpec {
    tree: String,
    #[serde(default)]
    parents: Vec<String>,
    author: GoldenSig,
    committer: GoldenSig,
    #[serde(default)]
    change_id: String,
    #[serde(default)]
    jj_trees: Vec<String>,
    #[serde(default)]
    conflict_labels: Vec<String>,
    message: String,
}

#[derive(Debug, Deserialize)]
struct GoldenCommit {
    name: String,
    spec: GoldenCommitSpec,
    expected_sha1: String,
}

fn run_isolated_cmd(
    cwd: &Path,
    home: &Path,
    bin: &str,
    args: &[&str],
    envs: &[(&str, &str)],
) -> String {
    assert!(
        !cwd.starts_with(env!("CARGO_MANIFEST_DIR")),
        "refusing to invoke {bin} inside crate source tree: {cwd:?}"
    );
    assert!(
        !home.starts_with(env!("CARGO_MANIFEST_DIR")),
        "refusing to use crate source tree as HOME: {home:?}"
    );
    let mut cmd = Command::new(bin);
    cmd.current_dir(cwd)
        .args(args)
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", home)
        .env("TMPDIR", isolated_temp_base())
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("JJ_USER", "Test Parity")
        .env("JJ_EMAIL", "parity@example.com");
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let out = cmd
        .output()
        .unwrap_or_else(|e| panic!("failed to run {bin}: {e}"));
    assert!(
        out.status.success(),
        "{bin} {args:?} failed (status={}):\nstdout: {}\nstderr: {}",
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).expect("utf8 command stdout")
}

/// Splits a raw Git commit (`git cat-file commit`) into headers (continuation lines joined with
/// `\n`) and the message.
fn parse_raw_git_commit(raw: &str) -> (Vec<(String, String)>, String) {
    let (head, message) = raw
        .split_once("\n\n")
        .expect("commit has a message separator");
    let mut headers: Vec<(String, String)> = Vec::new();
    for line in head.lines() {
        if let Some(cont) = line.strip_prefix(' ') {
            let last = headers.last_mut().expect("continuation after a header");
            last.1.push('\n');
            last.1.push_str(cont);
        } else {
            let (k, v) = line.split_once(' ').expect("header has a value");
            headers.push((k.to_string(), v.to_string()));
        }
    }
    (headers, message.to_string())
}

/// Parses `Name <email> <unix-seconds> <+hhmm>`.
fn parse_git_signature_line(line: &str) -> (String, String, i64, i32) {
    let mut parts = line.rsplitn(3, ' ');
    let tz = parts.next().unwrap();
    let secs: i64 = parts.next().unwrap().parse().unwrap();
    let ident = parts.next().unwrap();
    let (name, rest) = ident.split_once(" <").unwrap();
    let email = rest.strip_suffix('>').unwrap();
    let sign = if tz.starts_with('-') { -1 } else { 1 };
    let hh: i32 = tz[1..3].parse().unwrap();
    let mm: i32 = tz[3..5].parse().unwrap();
    (
        name.to_string(),
        email.to_string(),
        secs,
        sign * (hh * 60 + mm),
    )
}

#[tokio::test]
async fn wp2_3_git_sha1_compatibility_vectors_and_jj_cli_parity() {
    // Part 1: Verify golden vectors.json through BackendService & Workspaces::RunActions
    let raw_json = std::fs::read_to_string(GIT_VECTORS_PATH).expect("read vectors.json");
    let vectors: GoldenVectors = serde_json::from_str(&raw_json).expect("parse vectors.json");

    let (state, _idx) = make_test_state().await;
    let backend = CommitStoreBackendService::new(state.clone());
    let ws_svc = WorkspacesServiceImpl::new(state.clone());

    backend
        .register_repository(tonic::Request::new(RegisterRepositoryRequest {
            name: Some("vectors-repo".to_string()),
        }))
        .await
        .unwrap();

    for b in &vectors.blobs {
        let bytes = if !b.content_hex.is_empty() {
            hex::decode(&b.content_hex).unwrap()
        } else {
            b.content_utf8.as_bytes().to_vec()
        };
        let wf = backend
            .write_file(tonic::Request::new(WriteFileRequest {
                repo_id: "vectors-repo".to_string(),
                content: bytes.clone(),
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            hex::encode(&wf.file_id),
            b.expected_sha1,
            "blob SHA-1 mismatch on {}",
            b.name
        );
        let (sha256, sz) = state
            .stores
            .objects
            .get_blob_digest("default", &wf.file_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            hex::encode(sha256),
            b.expected_sha256,
            "SHA-256 mismatch on {}",
            b.name
        );
        assert_eq!(sz, bytes.len() as i64);
    }

    for t in &vectors.trees {
        let mut proto_entries = Vec::with_capacity(t.entries.len());
        for e in &t.entries {
            let oid = hex::decode(&e.oid).unwrap();
            let val = match e.mode.as_str() {
                "100644" => tree_value::Value::File(ProtoFile {
                    id: oid,
                    executable: false,
                    copy_id: Vec::new(),
                }),
                "100755" => tree_value::Value::File(ProtoFile {
                    id: oid,
                    executable: true,
                    copy_id: Vec::new(),
                }),
                "120000" => tree_value::Value::SymlinkId(oid),
                "40000" | "040000" => tree_value::Value::TreeId(oid),
                other => panic!("unexpected mode {other}"),
            };
            proto_entries.push(ProtoTreeEntry {
                name: e.name.clone(),
                value: Some(ProtoTreeValue { value: Some(val) }),
            });
        }
        let wt = backend
            .write_tree(tonic::Request::new(WriteTreeRequest {
                repo_id: "vectors-repo".to_string(),
                path: String::new(),
                entries: proto_entries,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            hex::encode(&wt.tree_id),
            t.expected_sha1,
            "tree SHA-1 mismatch on {}",
            t.name
        );
    }

    for c in &vectors.commits {
        let root_tree_id: Vec<Vec<u8>> = if !c.spec.jj_trees.is_empty() {
            c.spec
                .jj_trees
                .iter()
                .map(|h| hex::decode(h).unwrap())
                .collect()
        } else {
            vec![hex::decode(&c.spec.tree).unwrap()]
        };
        let proto_commit = ProtoCommit {
            commit_id: Vec::new(),
            change_id: decode_change_id_reverse_hex(&c.spec.change_id).unwrap(),
            parent_commit_ids: c
                .spec
                .parents
                .iter()
                .map(|p| hex::decode(p).unwrap())
                .collect(),
            root_tree_id,
            description: c.spec.message.clone(),
            author: Some(ProtoSignature {
                name: c.spec.author.name.clone(),
                email: c.spec.author.email.clone(),
                timestamp: Some(ProtoTimestamp {
                    millis_since_epoch: c.spec.author.unix_seconds * 1000,
                    tz_offset: c.spec.author.tz_offset_minutes,
                }),
            }),
            committer: Some(ProtoSignature {
                name: c.spec.committer.name.clone(),
                email: c.spec.committer.email.clone(),
                timestamp: Some(ProtoTimestamp {
                    millis_since_epoch: c.spec.committer.unix_seconds * 1000,
                    tz_offset: c.spec.committer.tz_offset_minutes,
                }),
            }),
            predecessors: Vec::new(),
            conflict_labels: c.spec.conflict_labels.clone(),
            secure_sig: None,
        };
        let wc = backend
            .write_commit(tonic::Request::new(WriteCommitRequest {
                repo_id: "vectors-repo".to_string(),
                commit: Some(proto_commit),
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            hex::encode(&wc.commit_id),
            c.expected_sha1,
            "commit SHA-1 mismatch on {}",
            c.name
        );
    }

    // Part 2: Side-by-side live parity between `Workspaces::RunActions` and `/usr/bin/jj`
    // (GitBackend)
    // + `/usr/bin/git cat-file -p` in an isolated temp directory!
    let iso = new_isolated_tempdir("jj-git-parity-");
    let home_dir = iso.path().join("home");
    let repo_dir = iso.path().join("colocated_repo");
    std::fs::create_dir_all(&home_dir).unwrap();
    assert!(!repo_dir.starts_with(env!("CARGO_MANIFEST_DIR")));

    // Configure clean isolated jj config so /usr/bin/jj uses standard Git backend without external
    // extensions
    let jj_cfg_dir = home_dir.join(".config/jj");
    std::fs::create_dir_all(&jj_cfg_dir).unwrap();
    std::fs::write(
        jj_cfg_dir.join("config.toml"),
        "user.name = 'jj-server'\nuser.email = 'jj-server@jjserver.local'\n",
    )
    .unwrap();

    run_isolated_cmd(
        iso.path(),
        &home_dir,
        "/usr/bin/jj",
        &["git", "init", "--colocate", repo_dir.to_str().unwrap()],
        &[],
    );

    // Open matching workspace on jj-server
    let srv_ws = ws_svc
        .open_workspace(tonic::Request::new(OpenWorkspaceRequest {
            project_id: "git-parity".to_string(),
            repo_id: "git-parity-repo".to_string(),
            name: "default".to_string(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();

    // Step A: Base commit with tricky `foo` dir (`foo/nested.txt`) vs `foo-bar` vs `foo.txt`,
    // executable `run.sh`, symlink `link.txt`, and `conflict.txt`!
    std::fs::create_dir_all(repo_dir.join("foo")).unwrap();
    std::fs::write(repo_dir.join("foo/nested.txt"), b"nested content\n").unwrap();
    std::fs::write(repo_dir.join("foo-bar"), b"hello world\n").unwrap();
    std::fs::write(repo_dir.join("foo.txt"), b"hello world\n").unwrap();
    std::fs::write(
        repo_dir.join("run.sh"),
        b"#!/bin/sh\nset -eu\necho jj-server\n",
    )
    .unwrap();
    std::fs::set_permissions(
        repo_dir.join("run.sh"),
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    unix_symlink("../shared/target.txt", repo_dir.join("link.txt")).unwrap();
    std::fs::write(repo_dir.join("conflict.txt"), b"base line\n").unwrap();

    run_isolated_cmd(
        &repo_dir,
        &home_dir,
        "/usr/bin/jj",
        &["commit", "-m", "base tricky tree"],
        &[],
    );
    let cli_base_commit = run_isolated_cmd(
        &repo_dir,
        &home_dir,
        "/usr/bin/jj",
        &["log", "--no-graph", "-r", "@-", "-T", "commit_id"],
        &[],
    )
    .trim()
    .to_string();
    let cli_base_cat = run_isolated_cmd(
        &repo_dir,
        &home_dir,
        "/usr/bin/git",
        &["cat-file", "-p", &cli_base_commit],
        &[],
    );
    let cli_base_tree = cli_base_cat
        .lines()
        .find_map(|l| l.strip_prefix("tree "))
        .expect("tree header in git commit")
        .trim()
        .to_string();

    // Commit the exact same tree through `WriteChanges` + `RunActions`!
    ws_svc
        .write_changes(tonic::Request::new(WriteChangesRequest {
            workspace_id: srv_ws.workspace_id.clone(),
            first_seq: 1,
            changes: vec![
                ChangeEntry {
                    path: "foo/nested.txt".to_string(),
                    kind: ChangeKind::File as i32,
                    content: b"nested content\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 1,
                },
                ChangeEntry {
                    path: "foo-bar".to_string(),
                    kind: ChangeKind::File as i32,
                    content: b"hello world\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 2,
                },
                ChangeEntry {
                    path: "foo.txt".to_string(),
                    kind: ChangeKind::File as i32,
                    content: b"hello world\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 3,
                },
                ChangeEntry {
                    path: "run.sh".to_string(),
                    kind: ChangeKind::Executable as i32,
                    content: b"#!/bin/sh\nset -eu\necho jj-server\n".to_vec(),
                    symlink_target: String::new(),
                    executable: true,
                    seq: 4,
                },
                ChangeEntry {
                    path: "link.txt".to_string(),
                    kind: ChangeKind::Symlink as i32,
                    content: Vec::new(),
                    symlink_target: "../shared/target.txt".to_string(),
                    executable: false,
                    seq: 5,
                },
                ChangeEntry {
                    path: "conflict.txt".to_string(),
                    kind: ChangeKind::File as i32,
                    content: b"base line\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 6,
                },
            ],
        }))
        .await
        .unwrap();

    let srv_base_resp = ws_svc
        .run_actions(tonic::Request::new(RunActionsRequest {
            workspace_id: srv_ws.workspace_id.clone(),
            min_seq: 6,
            actions: vec![Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: "base tricky tree".to_string(),
                    paths: vec![],
                })),
            }],
        }))
        .await
        .unwrap()
        .into_inner();
    let srv_base_commit_proto = state
        .stores
        .objects
        .get_commit(
            "git-parity",
            &hex::decode(&srv_base_resp.created_commit_id).unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        hex::encode(&srv_base_commit_proto.root_tree_id[0]),
        cli_base_tree,
        "1:1 Git tree SHA-1 parity failed on tricky foo/foo-bar/foo.txt + exec + symlink tree!"
    );

    // Step B: Create two branches (side1 & side2) for BOTH clean merge AND conflicted merge!
    // In /usr/bin/jj:
    std::fs::write(repo_dir.join("side1_only.txt"), b"side 1 clean\n").unwrap();
    std::fs::write(repo_dir.join("conflict.txt"), b"side 1 edit\n").unwrap();
    run_isolated_cmd(
        &repo_dir,
        &home_dir,
        "/usr/bin/jj",
        &["commit", "-m", "side 1"],
        &[],
    );
    let cli_side1 = run_isolated_cmd(
        &repo_dir,
        &home_dir,
        "/usr/bin/jj",
        &["log", "--no-graph", "-r", "@-", "-T", "commit_id"],
        &[],
    )
    .trim()
    .to_string();

    run_isolated_cmd(
        &repo_dir,
        &home_dir,
        "/usr/bin/jj",
        &["new", &cli_base_commit],
        &[],
    );
    std::fs::write(repo_dir.join("side2_only.txt"), b"side 2 clean\n").unwrap();
    std::fs::write(repo_dir.join("conflict.txt"), b"side 2 conflicting edit\n").unwrap();
    run_isolated_cmd(
        &repo_dir,
        &home_dir,
        "/usr/bin/jj",
        &["commit", "-m", "side 2"],
        &[],
    );
    let cli_side2 = run_isolated_cmd(
        &repo_dir,
        &home_dir,
        "/usr/bin/jj",
        &["log", "--no-graph", "-r", "@-", "-T", "commit_id"],
        &[],
    )
    .trim()
    .to_string();

    // Conflicted merge in /usr/bin/jj:
    run_isolated_cmd(
        &repo_dir,
        &home_dir,
        "/usr/bin/jj",
        &["new", &cli_side1, &cli_side2, "-m", "conflicted merge"],
        &[],
    );
    let cli_conflicted_merge = run_isolated_cmd(
        &repo_dir,
        &home_dir,
        "/usr/bin/jj",
        &["log", "--no-graph", "-r", "@", "-T", "commit_id"],
        &[],
    )
    .trim()
    .to_string();
    let cli_conflict_cat = run_isolated_cmd(
        &repo_dir,
        &home_dir,
        "/usr/bin/git",
        &["cat-file", "-p", &cli_conflicted_merge],
        &[],
    );
    let cli_jj_trees_line = cli_conflict_cat
        .lines()
        .find_map(|l| l.strip_prefix("jj:trees "))
        .expect("jj:trees header in /usr/bin/jj conflicted commit")
        .trim()
        .to_string();
    assert!(
        cli_conflict_cat.contains("jj:conflict-labels "),
        "expected jj:conflict-labels in git commit:\n{cli_conflict_cat}"
    );
    let cli_primary_conflict_tree = cli_conflict_cat
        .lines()
        .find_map(|l| l.strip_prefix("tree "))
        .unwrap()
        .trim()
        .to_string();
    // Upstream jj GitBackend writes the `tree` header of a conflicted commit as a synthetic tree
    // holding `.jjconflict-base-N`, `.jjconflict-side-N`, `JJ-CONFLICT-README`, plus the first
    // term's entries.
    let cli_conflict_tree_ls = run_isolated_cmd(
        &repo_dir,
        &home_dir,
        "/usr/bin/git",
        &["ls-tree", "--name-only", &cli_primary_conflict_tree],
        &[],
    );
    for expected in [
        ".jjconflict-base-0",
        ".jjconflict-side-0",
        ".jjconflict-side-1",
        "JJ-CONFLICT-README",
    ] {
        assert!(
            cli_conflict_tree_ls.lines().any(|l| l.trim() == expected),
            "expected {expected} in /usr/bin/jj conflict tree:\n{cli_conflict_tree_ls}"
        );
    }
    assert_ne!(cli_primary_conflict_tree, EMPTY_TREE_SHA1_HEX);

    // Mirror exact side1, side2, and conflicted merge on jj-server via RunActions!
    ws_svc
        .write_changes(tonic::Request::new(WriteChangesRequest {
            workspace_id: srv_ws.workspace_id.clone(),
            first_seq: 7,
            changes: vec![
                ChangeEntry {
                    path: "side1_only.txt".to_string(),
                    kind: ChangeKind::File as i32,
                    content: b"side 1 clean\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 7,
                },
                ChangeEntry {
                    path: "conflict.txt".to_string(),
                    kind: ChangeKind::File as i32,
                    content: b"side 1 edit\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 8,
                },
            ],
        }))
        .await
        .unwrap();
    let srv_side1 = ws_svc
        .run_actions(tonic::Request::new(RunActionsRequest {
            workspace_id: srv_ws.workspace_id.clone(),
            min_seq: 8,
            actions: vec![Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: "side 1".to_string(),
                    paths: vec![],
                })),
            }],
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;

    ws_svc
        .run_actions(tonic::Request::new(RunActionsRequest {
            workspace_id: srv_ws.workspace_id.clone(),
            min_seq: 8,
            actions: vec![Action {
                action: Some(action::Action::New(NewAction {
                    parent_revisions: vec![srv_base_resp.created_commit_id.clone()],
                    message: String::new(),
                    no_edit: false,
                })),
            }],
        }))
        .await
        .unwrap();

    ws_svc
        .write_changes(tonic::Request::new(WriteChangesRequest {
            workspace_id: srv_ws.workspace_id.clone(),
            first_seq: 9,
            changes: vec![
                ChangeEntry {
                    path: "side2_only.txt".to_string(),
                    kind: ChangeKind::File as i32,
                    content: b"side 2 clean\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 9,
                },
                ChangeEntry {
                    path: "conflict.txt".to_string(),
                    kind: ChangeKind::File as i32,
                    content: b"side 2 conflicting edit\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 10,
                },
            ],
        }))
        .await
        .unwrap();
    let srv_side2 = ws_svc
        .run_actions(tonic::Request::new(RunActionsRequest {
            workspace_id: srv_ws.workspace_id.clone(),
            min_seq: 10,
            actions: vec![Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: "side 2".to_string(),
                    paths: vec![],
                })),
            }],
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;

    let srv_merge_resp = ws_svc
        .run_actions(tonic::Request::new(RunActionsRequest {
            workspace_id: srv_ws.workspace_id.clone(),
            min_seq: 10,
            actions: vec![Action {
                action: Some(action::Action::Merge(MergeAction {
                    parent_revisions: vec![srv_side1.clone(), srv_side2.clone()],
                    message: "conflicted merge".to_string(),
                    bookmark_name: "conflict-bm".to_string(),
                })),
            }],
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(srv_merge_resp.conflicted_paths, vec!["conflict.txt"]);

    let srv_merge_proto = state
        .stores
        .objects
        .get_commit(
            "git-parity",
            &hex::decode(&srv_merge_resp.created_commit_id).unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    let srv_jj_trees_joined = srv_merge_proto
        .root_tree_id
        .iter()
        .map(hex::encode)
        .collect::<Vec<_>>()
        .join(" ");
    assert_eq!(
        srv_jj_trees_joined, cli_jj_trees_line,
        "1:1 jj:trees SHA-1 parity failed between RunActions and /usr/bin/jj GitBackend!"
    );
    assert_eq!(srv_merge_proto.conflict_labels.len(), 3);

    // Also verify the raw Git commit serialization of srv_merge_proto hashes identically via
    // `/usr/bin/git hash-object -t commit --stdin`! The RunActions conflicted commit uses the same
    // synthetic conflict tree as /usr/bin/jj, and that tree and its README blob are persisted in
    // the object store.
    let srv_primary_conflict_tree = crate::hash_utils::resolve_conflict_primary_tree(
        &*state.stores.objects,
        "git-parity",
        ProjectFormat::Sha1,
        &srv_merge_proto,
        false,
    )
    .await
    .unwrap()
    .expect("conflicted commit has a synthetic conflict tree");
    assert_eq!(
        hex::encode(&srv_primary_conflict_tree),
        cli_primary_conflict_tree,
        "synthetic .jjconflict-* tree SHA-1 parity failed between RunActions and /usr/bin/jj!"
    );
    let persisted_conflict_tree = state
        .stores
        .objects
        .get_tree("git-parity", &srv_primary_conflict_tree)
        .await
        .unwrap()
        .expect("conflict tree persisted by InProcessJjBackend::write_commit");
    assert!(persisted_conflict_tree
        .iter()
        .any(|e| e.name == crate::hash_utils::JJ_CONFLICT_README_FILE_NAME));
    let cli_readme_id = run_isolated_cmd(
        &repo_dir,
        &home_dir,
        "/usr/bin/git",
        &[
            "rev-parse",
            &format!("{cli_primary_conflict_tree}:JJ-CONFLICT-README"),
        ],
        &[],
    )
    .trim()
    .to_string();
    let persisted_readme = state
        .stores
        .objects
        .get_blob("git-parity", &hex::decode(&cli_readme_id).unwrap())
        .await
        .unwrap()
        .expect("JJ-CONFLICT-README blob persisted");
    assert_eq!(
        &persisted_readme[..],
        crate::hash_utils::JJ_CONFLICT_README.as_bytes()
    );

    let (raw_git_commit_body, computed_commit_id) =
        crate::hash_utils::serialize_and_hash_git_commit_in_store(
            &*state.stores.objects,
            "git-parity",
            ProjectFormat::Sha1,
            &srv_merge_proto,
            false,
        )
        .await
        .unwrap();
    assert_eq!(
        hex::encode(&computed_commit_id),
        srv_merge_resp.created_commit_id
    );
    assert!(
        raw_git_commit_body.starts_with(format!("tree {cli_primary_conflict_tree}\n").as_bytes())
    );

    // Exact commit ID parity: rebuild /usr/bin/jj's conflicted commit metadata (parents,
    // signatures, change-id, labels, message) on top of the server's conflict terms and hash it
    // through the server path; it must equal /usr/bin/jj's commit ID byte for byte.
    let cli_raw_commit = run_isolated_cmd(
        &repo_dir,
        &home_dir,
        "/usr/bin/git",
        &["cat-file", "commit", &cli_conflicted_merge],
        &[],
    );
    let (cli_headers, cli_message) = parse_raw_git_commit(&cli_raw_commit);
    let header = |key: &str| -> Vec<String> {
        cli_headers
            .iter()
            .filter(|(k, _)| k == key)
            .map(|(_, v)| v.clone())
            .collect()
    };
    let mut cli_commit = srv_merge_proto.clone();
    cli_commit.commit_id.clear();
    cli_commit.parent_commit_ids = header("parent")
        .iter()
        .map(|p| hex::decode(p).unwrap())
        .collect();
    assert_eq!(cli_commit.parent_commit_ids.len(), 2);
    cli_commit.change_id = decode_change_id_reverse_hex(&header("change-id")[0]).unwrap();
    cli_commit.conflict_labels = header("jj:conflict-labels")[0]
        .split('\n')
        .map(str::to_string)
        .collect();
    cli_commit.description = cli_message;
    for (key, slot) in [
        ("author", &mut cli_commit.author),
        ("committer", &mut cli_commit.committer),
    ] {
        let (name, email, secs, tz_mins) = parse_git_signature_line(&header(key)[0]);
        let sig = slot.as_mut().unwrap();
        sig.name = name;
        sig.email = email;
        let ts = sig.timestamp.as_mut().unwrap();
        ts.millis_since_epoch = secs * 1000;
        ts.tz_offset = tz_mins;
    }
    assert_eq!(
        header("jj:trees")[0],
        cli_commit
            .root_tree_id
            .iter()
            .map(hex::encode)
            .collect::<Vec<_>>()
            .join(" ")
    );
    let (rebuilt_body, rebuilt_id) = crate::hash_utils::serialize_and_hash_git_commit_in_store(
        &*state.stores.objects,
        "git-parity",
        ProjectFormat::Sha1,
        &cli_commit,
        false,
    )
    .await
    .unwrap();
    assert_eq!(
        String::from_utf8(rebuilt_body).unwrap(),
        cli_raw_commit,
        "server Git commit serialization must be byte-identical to /usr/bin/jj's"
    );
    assert_eq!(
        hex::encode(&rebuilt_id),
        cli_conflicted_merge,
        "conflicted commit ID parity failed between server hashing and /usr/bin/jj GitBackend!"
    );
    // M0's vectors.json empty-tree form yields a different ID for the same commit.
    let (_, legacy_id) =
        crate::hash_utils::serialize_and_hash_git_commit(ProjectFormat::Sha1, &cli_commit).unwrap();
    assert_ne!(hex::encode(&legacy_id), cli_conflicted_merge);

    let commit_tmp_file = iso.path().join("srv_merge_commit.raw");
    std::fs::write(&commit_tmp_file, &raw_git_commit_body).unwrap();
    let git_hashed_commit = run_isolated_cmd(
        &repo_dir,
        &home_dir,
        "/usr/bin/git",
        &[
            "hash-object",
            "-t",
            "commit",
            commit_tmp_file.to_str().unwrap(),
        ],
        &[],
    )
    .trim()
    .to_string();
    assert_eq!(
        git_hashed_commit, srv_merge_resp.created_commit_id,
        "/usr/bin/git hash-object -t commit must match RunActions created_commit_id 1:1!"
    );

    // Also test a CLEAN multi-parent merge in both /usr/bin/jj and RunActions and prove identical
    // merged tree SHA-1 + /usr/bin/git commit hash!
    run_isolated_cmd(
        &repo_dir,
        &home_dir,
        "/usr/bin/jj",
        &["new", &cli_base_commit],
        &[],
    );
    std::fs::write(repo_dir.join("clean_a.txt"), b"clean branch A\n").unwrap();
    run_isolated_cmd(
        &repo_dir,
        &home_dir,
        "/usr/bin/jj",
        &["commit", "-m", "clean A"],
        &[],
    );
    let cli_clean_a = run_isolated_cmd(
        &repo_dir,
        &home_dir,
        "/usr/bin/jj",
        &["log", "--no-graph", "-r", "@-", "-T", "commit_id"],
        &[],
    )
    .trim()
    .to_string();

    run_isolated_cmd(
        &repo_dir,
        &home_dir,
        "/usr/bin/jj",
        &["new", &cli_base_commit],
        &[],
    );
    std::fs::write(repo_dir.join("clean_b.txt"), b"clean branch B\n").unwrap();
    run_isolated_cmd(
        &repo_dir,
        &home_dir,
        "/usr/bin/jj",
        &["commit", "-m", "clean B"],
        &[],
    );
    let cli_clean_b = run_isolated_cmd(
        &repo_dir,
        &home_dir,
        "/usr/bin/jj",
        &["log", "--no-graph", "-r", "@-", "-T", "commit_id"],
        &[],
    )
    .trim()
    .to_string();

    run_isolated_cmd(
        &repo_dir,
        &home_dir,
        "/usr/bin/jj",
        &["new", &cli_clean_a, &cli_clean_b, "-m", "clean merge"],
        &[],
    );
    let cli_clean_merge = run_isolated_cmd(
        &repo_dir,
        &home_dir,
        "/usr/bin/jj",
        &["log", "--no-graph", "-r", "@", "-T", "commit_id"],
        &[],
    )
    .trim()
    .to_string();
    let cli_clean_merge_tree = run_isolated_cmd(
        &repo_dir,
        &home_dir,
        "/usr/bin/git",
        &["cat-file", "-p", &cli_clean_merge],
        &[],
    )
    .lines()
    .find_map(|l| l.strip_prefix("tree "))
    .unwrap()
    .trim()
    .to_string();

    // Clean merge on jj-server
    ws_svc
        .run_actions(tonic::Request::new(RunActionsRequest {
            workspace_id: srv_ws.workspace_id.clone(),
            min_seq: 10,
            actions: vec![Action {
                action: Some(action::Action::New(NewAction {
                    parent_revisions: vec![srv_base_resp.created_commit_id.clone()],
                    message: String::new(),
                    no_edit: false,
                })),
            }],
        }))
        .await
        .unwrap();
    ws_svc
        .write_changes(tonic::Request::new(WriteChangesRequest {
            workspace_id: srv_ws.workspace_id.clone(),
            first_seq: 11,
            changes: vec![ChangeEntry {
                path: "clean_a.txt".to_string(),
                kind: ChangeKind::File as i32,
                content: b"clean branch A\n".to_vec(),
                symlink_target: String::new(),
                executable: false,
                seq: 11,
            }],
        }))
        .await
        .unwrap();
    let srv_clean_a = ws_svc
        .run_actions(tonic::Request::new(RunActionsRequest {
            workspace_id: srv_ws.workspace_id.clone(),
            min_seq: 11,
            actions: vec![Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: "clean A".to_string(),
                    paths: vec![],
                })),
            }],
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;

    ws_svc
        .run_actions(tonic::Request::new(RunActionsRequest {
            workspace_id: srv_ws.workspace_id.clone(),
            min_seq: 11,
            actions: vec![Action {
                action: Some(action::Action::New(NewAction {
                    parent_revisions: vec![srv_base_resp.created_commit_id.clone()],
                    message: String::new(),
                    no_edit: false,
                })),
            }],
        }))
        .await
        .unwrap();
    ws_svc
        .write_changes(tonic::Request::new(WriteChangesRequest {
            workspace_id: srv_ws.workspace_id.clone(),
            first_seq: 12,
            changes: vec![ChangeEntry {
                path: "clean_b.txt".to_string(),
                kind: ChangeKind::File as i32,
                content: b"clean branch B\n".to_vec(),
                symlink_target: String::new(),
                executable: false,
                seq: 12,
            }],
        }))
        .await
        .unwrap();
    let srv_clean_b = ws_svc
        .run_actions(tonic::Request::new(RunActionsRequest {
            workspace_id: srv_ws.workspace_id.clone(),
            min_seq: 12,
            actions: vec![Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: "clean B".to_string(),
                    paths: vec![],
                })),
            }],
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;

    let srv_clean_merge = ws_svc
        .run_actions(tonic::Request::new(RunActionsRequest {
            workspace_id: srv_ws.workspace_id.clone(),
            min_seq: 12,
            actions: vec![Action {
                action: Some(action::Action::Merge(MergeAction {
                    parent_revisions: vec![srv_clean_a, srv_clean_b],
                    message: "clean merge".to_string(),
                    bookmark_name: "main".to_string(),
                })),
            }],
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(srv_clean_merge.conflicted_paths.is_empty());
    let srv_clean_merge_proto = state
        .stores
        .objects
        .get_commit(
            "git-parity",
            &hex::decode(&srv_clean_merge.created_commit_id).unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        hex::encode(&srv_clean_merge_proto.root_tree_id[0]),
        cli_clean_merge_tree,
        "clean multi-parent merge tree SHA-1 must match /usr/bin/jj GitBackend 1:1!"
    );
}

// ============================================================================
// 2(b). Mandatory High-Concurrency Suite (1,000 tasks + 50 tasks on 1 shared repo)
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn wp2_3_concurrency_1000_workspaces_commits() {
    let (state, _idx) = make_test_state().await;
    state
        .stores
        .objects
        .register_project("scale-1k", ProjectFormat::Sha1)
        .await
        .unwrap();
    let svc = WorkspacesServiceImpl::new(state.clone());

    let mut handles = Vec::with_capacity(1_000);
    for i in 0..1_000usize {
        let svc_c = svc.clone();
        handles.push(tokio::spawn(async move {
            let actor = actor_caller(&format!("load-{i}"), &format!("uid-{i}"), false);
            let repo_id = format!("scale-repo-load-{i}");
            let open = svc_c
                .open_workspace(req_with_caller(
                    OpenWorkspaceRequest {
                        project_id: "scale-1k".to_string(),
                        repo_id,
                        name: "default".to_string(),
                        base_commit_id: String::new(),
                    },
                    actor.clone(),
                ))
                .await
                .expect("open_workspace 1k")
                .into_inner();

            svc_c
                .write_changes(req_with_caller(
                    WriteChangesRequest {
                        workspace_id: open.workspace_id.clone(),
                        first_seq: 1,
                        changes: vec![ChangeEntry {
                            path: format!("load/actor-{i}/payload.txt"),
                            kind: ChangeKind::File as i32,
                            content: format!("payload from actor {i}\n").into_bytes(),
                            symlink_target: String::new(),
                            executable: false,
                            seq: 1,
                        }],
                    },
                    actor.clone(),
                ))
                .await
                .expect("write_changes 1k");

            let committed = svc_c
                .run_actions(req_with_caller(
                    RunActionsRequest {
                        workspace_id: open.workspace_id,
                        min_seq: 1,
                        actions: vec![Action {
                            action: Some(action::Action::Commit(CommitAction {
                                message: format!("load commit #{i}"),
                                paths: vec![],
                            })),
                        }],
                    },
                    actor,
                ))
                .await
                .expect("run_actions commit 1k")
                .into_inner();
            assert_eq!(committed.created_commit_id.len(), 40);
            committed.created_commit_id
        }));
    }

    let mut commit_ids = HashSet::with_capacity(1_000);
    for h in handles {
        let cid = h.await.expect("task join 1k");
        assert!(commit_ids.insert(cid), "duplicate commit_id in 1k sweep");
    }
    assert_eq!(commit_ids.len(), 1_000);
    assert_eq!(
        state
            .stores
            .workspaces
            .count_active_workspaces(Some("scale-1k"))
            .await
            .unwrap(),
        1_000
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn wp2_3_concurrency_50_workspaces_shared_repo_op_head_merge() {
    let (state, _idx) = make_test_state().await;
    let svc = WorkspacesServiceImpl::new(state.clone());
    let op_svc = CommitStoreOpStoreService::new(state.clone());
    let sa = sa_caller("jj-server-system", "seed");

    // Pre-register shared repository with a base commit so all 50 workspaces branch from it
    let init_ws = svc
        .open_workspace(req_with_caller(
            OpenWorkspaceRequest {
                project_id: "shared-proj".to_string(),
                repo_id: "shared-repo-50".to_string(),
                name: "init".to_string(),
                base_commit_id: String::new(),
            },
            sa.clone(),
        ))
        .await
        .unwrap()
        .into_inner();
    svc.write_changes(req_with_caller(
        WriteChangesRequest {
            workspace_id: init_ws.workspace_id.clone(),
            first_seq: 1,
            changes: vec![ChangeEntry {
                path: "base.txt".to_string(),
                kind: ChangeKind::File as i32,
                content: b"shared base\n".to_vec(),
                symlink_target: String::new(),
                executable: false,
                seq: 1,
            }],
        },
        sa.clone(),
    ))
    .await
    .unwrap();
    let base_commit = svc
        .run_actions(req_with_caller(
            RunActionsRequest {
                workspace_id: init_ws.workspace_id.clone(),
                min_seq: 1,
                actions: vec![Action {
                    action: Some(action::Action::Commit(CommitAction {
                        message: "base".to_string(),
                        paths: vec![],
                    })),
                }],
            },
            sa.clone(),
        ))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;
    svc.close_workspace(req_with_caller(
        CloseWorkspaceRequest {
            workspace_id: init_ws.workspace_id,
        },
        sa.clone(),
    ))
    .await
    .unwrap();

    // Barrier ensures all 50 tasks open & commit concurrently on the SAME repository!
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(50));
    let mut handles = Vec::with_capacity(50);

    for i in 0..50usize {
        let svc_c = svc.clone();
        let sa_c = sa.clone();
        let base_c = base_commit.clone();
        let bar_c = barrier.clone();
        handles.push(tokio::spawn(async move {
            let ws_name = format!("ws-{i:02}");
            let open = svc_c
                .open_workspace(req_with_caller(
                    OpenWorkspaceRequest {
                        project_id: "shared-proj".to_string(),
                        repo_id: "shared-repo-50".to_string(),
                        name: ws_name.clone(),
                        base_commit_id: base_c,
                    },
                    sa_c.clone(),
                ))
                .await
                .expect("open shared ws")
                .into_inner();

            svc_c
                .write_changes(req_with_caller(
                    WriteChangesRequest {
                        workspace_id: open.workspace_id.clone(),
                        first_seq: 1,
                        changes: vec![ChangeEntry {
                            path: format!("workers/{ws_name}.txt"),
                            kind: ChangeKind::File as i32,
                            content: format!("content from {ws_name}\n").into_bytes(),
                            symlink_target: String::new(),
                            executable: false,
                            seq: 1,
                        }],
                    },
                    sa_c.clone(),
                ))
                .await
                .expect("write shared ws");

            bar_c.wait().await;

            let resp = svc_c
                .run_actions(req_with_caller(
                    RunActionsRequest {
                        workspace_id: open.workspace_id,
                        min_seq: 1,
                        actions: vec![Action {
                            action: Some(action::Action::Commit(CommitAction {
                                message: format!("commit from {ws_name}"),
                                paths: vec![],
                            })),
                        }],
                    },
                    sa_c,
                ))
                .await
                .expect("commit shared ws")
                .into_inner();
            (ws_name, resp.created_commit_id)
        }));
    }

    let mut expected_commits = BTreeMap::new();
    for h in handles {
        let (ws_name, cid) = h.await.expect("join shared 50");
        expected_commits.insert(ws_name, cid);
    }
    assert_eq!(expected_commits.len(), 50);

    // Trigger server-side sibling op-head reconciliation via Query on `shared-repo-50/ws-00`
    let q = svc
        .query(req_with_caller(
            QueryRequest {
                workspace_id: "shared-repo-50/ws-00".to_string(),
                min_seq: 1,
                command: "log".to_string(),
                args: vec!["-r".to_string(), "all()".to_string()],
                max_bytes: 256 * 1024,
            },
            sa,
        ))
        .await
        .unwrap()
        .into_inner();

    // 1. Sibling operation heads must now be merged down to 1 single head!
    let heads = op_svc
        .get_op_heads(tonic::Request::new(GetOpHeadsRequest {
            repo_id: "shared-repo-50".to_string(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        heads.op_head_ids.len(),
        1,
        "all sibling operation heads must merge into 1 head"
    );

    // 2. Read the merged operation's View and verify all 50 workspaces are preserved!
    let merged_op = op_svc
        .read_operation(tonic::Request::new(ReadOperationRequest {
            repo_id: "shared-repo-50".to_string(),
            operation_id: heads.op_head_ids[0].clone(),
        }))
        .await
        .unwrap()
        .into_inner()
        .operation
        .unwrap();
    let merged_view = op_svc
        .read_view(tonic::Request::new(ReadViewRequest {
            repo_id: "shared-repo-50".to_string(),
            view_id: merged_op.view_id,
        }))
        .await
        .unwrap()
        .into_inner()
        .view
        .unwrap();

    for i in 0..50usize {
        let ws_name = format!("ws-{i:02}");
        assert!(
            merged_view.wc_commit_ids.contains_key(&ws_name),
            "merged view lost workspace {ws_name}"
        );
    }

    // 3. All 50 committed changes must be present in the reconciled repository log!
    let resolved_set: HashSet<&str> = q.resolved_commit_ids.iter().map(String::as_str).collect();
    for (ws_name, cid) in &expected_commits {
        assert!(
            resolved_set.contains(cid.as_str()),
            "commit {cid} from {ws_name} missing after sibling op-head reconciliation!"
        );
    }
}

// ============================================================================
// 2(c). Mandatory Workspace Edit-Storm Suite (500+ random operations + disk parity)
// ============================================================================

#[derive(Clone, Debug, PartialEq, Eq)]
enum LocalFsEntry {
    File { content: Vec<u8>, executable: bool },
    Symlink { target: String },
}

fn apply_change_to_disk(root: &Path, change: &ChangeEntry) {
    let full = root.join(&change.path);
    match change.kind() {
        ChangeKind::Delete => {
            if let Ok(meta) = std::fs::symlink_metadata(&full) {
                if meta.is_dir() {
                    let _ = std::fs::remove_dir_all(&full);
                } else {
                    let _ = std::fs::remove_file(&full);
                }
            }
            let mut cur = full.parent();
            while let Some(p) = cur {
                if p == root {
                    break;
                }
                if std::fs::remove_dir(p).is_err() {
                    break;
                }
                cur = p.parent();
            }
        }
        ChangeKind::File | ChangeKind::Executable => {
            // Clear any conflicting file/symlink ancestors or directory at `full`
            let rel = Path::new(&change.path);
            let mut acc = root.to_path_buf();
            if let Some(parent_rel) = rel.parent() {
                for comp in parent_rel.components() {
                    acc.push(comp);
                    if let Ok(meta) = std::fs::symlink_metadata(&acc) {
                        if !meta.is_dir() {
                            std::fs::remove_file(&acc).unwrap();
                        }
                    }
                }
                std::fs::create_dir_all(&acc).unwrap();
            }
            if let Ok(meta) = std::fs::symlink_metadata(&full) {
                if meta.is_dir() {
                    std::fs::remove_dir_all(&full).unwrap();
                } else {
                    std::fs::remove_file(&full).unwrap();
                }
            }
            std::fs::write(&full, &change.content).unwrap();
            let mode = if change.kind() == ChangeKind::Executable || change.executable {
                0o755
            } else {
                0o644
            };
            std::fs::set_permissions(&full, std::fs::Permissions::from_mode(mode)).unwrap();
        }
        ChangeKind::Symlink => {
            let rel = Path::new(&change.path);
            let mut acc = root.to_path_buf();
            if let Some(parent_rel) = rel.parent() {
                for comp in parent_rel.components() {
                    acc.push(comp);
                    if let Ok(meta) = std::fs::symlink_metadata(&acc) {
                        if !meta.is_dir() {
                            std::fs::remove_file(&acc).unwrap();
                        }
                    }
                }
                std::fs::create_dir_all(&acc).unwrap();
            }
            if let Ok(meta) = std::fs::symlink_metadata(&full) {
                if meta.is_dir() {
                    std::fs::remove_dir_all(&full).unwrap();
                } else {
                    std::fs::remove_file(&full).unwrap();
                }
            }
            unix_symlink(&change.symlink_target, &full).unwrap();
        }
        ChangeKind::Unspecified => panic!("unexpected ChangeKind::Unspecified"),
    }
}

fn scan_disk_workspace(root: &Path) -> BTreeMap<String, LocalFsEntry> {
    fn walk(base: &Path, dir: &Path, out: &mut BTreeMap<String, LocalFsEntry>) {
        let mut entries: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        entries.sort_by_key(|e| e.file_name());
        for entry in entries {
            let path = entry.path();
            let rel = path
                .strip_prefix(base)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            if rel == ".jj" || rel.starts_with(".jj/") {
                continue;
            }
            let meta = std::fs::symlink_metadata(&path).unwrap();
            let ft = meta.file_type();
            if ft.is_symlink() {
                let target = std::fs::read_link(&path)
                    .unwrap()
                    .to_string_lossy()
                    .to_string();
                out.insert(rel, LocalFsEntry::Symlink { target });
            } else if ft.is_dir() {
                walk(base, &path, out);
            } else if ft.is_file() {
                let content = std::fs::read(&path).unwrap();
                let executable = (meta.permissions().mode() & 0o111) != 0;
                out.insert(
                    rel,
                    LocalFsEntry::File {
                        content,
                        executable,
                    },
                );
            }
        }
    }
    let mut map = BTreeMap::new();
    walk(root, root, &mut map);
    map
}

fn server_checkout_to_map(changes: &[ChangeEntry]) -> BTreeMap<String, LocalFsEntry> {
    let mut map = BTreeMap::new();
    for c in changes {
        match c.kind() {
            ChangeKind::File => {
                map.insert(
                    c.path.clone(),
                    LocalFsEntry::File {
                        content: c.content.clone(),
                        executable: c.executable,
                    },
                );
            }
            ChangeKind::Executable => {
                map.insert(
                    c.path.clone(),
                    LocalFsEntry::File {
                        content: c.content.clone(),
                        executable: true,
                    },
                );
            }
            ChangeKind::Symlink => {
                map.insert(
                    c.path.clone(),
                    LocalFsEntry::Symlink {
                        target: c.symlink_target.clone(),
                    },
                );
            }
            ChangeKind::Delete | ChangeKind::Unspecified => {
                panic!("full checkout from empty tree should not emit Delete/Unspecified: {c:?}");
            }
        }
    }
    map
}

struct DeterministicRng(u64);

impl DeterministicRng {
    fn next_u64(&mut self) -> u64 {
        // SplitMix64
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn gen_range(&mut self, upper: usize) -> usize {
        (self.next_u64() as usize) % upper
    }
}

#[tokio::test]
async fn wp2_3_workspace_random_edit_storm_500_ops() {
    let (state, _idx) = make_test_state().await;
    let svc = WorkspacesServiceImpl::new(state.clone());
    let ws_tmp = new_isolated_tempdir("jj-edit-storm-ws-");
    let ws_disk = ws_tmp.path().join("workspace");
    std::fs::create_dir_all(&ws_disk).unwrap();
    assert!(!ws_disk.starts_with(env!("CARGO_MANIFEST_DIR")));

    let actor = actor_caller("storm-actor", "uid-storm", false);
    let open = svc
        .open_workspace(req_with_caller(
            OpenWorkspaceRequest {
                project_id: "storm-proj".to_string(),
                repo_id: "storm-proj-storm-actor".to_string(),
                name: "default".to_string(),
                base_commit_id: String::new(),
            },
            actor.clone(),
        ))
        .await
        .unwrap()
        .into_inner();

    let candidate_paths = [
        "alpha.txt",
        "alpha-dash.txt",
        "alpha/sub1.txt",
        "alpha/sub2.sh",
        "pkg/mod_a/lib.py",
        "pkg/mod_a/test_lib.py",
        "pkg/mod_b/util.py",
        "scripts/deploy.sh",
        "scripts/check.sh",
        "links/latest",
        "links/config_ref",
        "flex_node",
        "flex_node/nested/deep.txt",
        "docs/readme.md",
        "docs/spec.txt",
        "bin/tool",
    ];

    let mut rng = DeterministicRng(0xC100_D117_2026_0523);
    let mut next_seq: i64 = 1;
    let mut pending_batch: Vec<ChangeEntry> = Vec::new();
    let mut committed_checkpoints: Vec<String> = Vec::new();
    let total_ops = 600usize;

    let push_local_and_queue =
        |disk: &Path, batch: &mut Vec<ChangeEntry>, seq: &mut i64, mut entry: ChangeEntry| {
            entry.seq = *seq;
            *seq += 1;
            apply_change_to_disk(disk, &entry);
            batch.push(entry);
        };

    for step in 0..total_ops {
        let current_disk = scan_disk_workspace(&ws_disk);
        let existing_keys: Vec<String> = current_disk.keys().cloned().collect();
        let op_choice = rng.gen_range(6);

        match op_choice {
            // 0: Create or overwrite file
            0 => {
                let p = candidate_paths[rng.gen_range(candidate_paths.len())];
                // Avoid creating nested file under an existing symlink on disk (POSIX follows
                // symlinks!)
                let has_symlink_ancestor = existing_keys.iter().any(|k| {
                    matches!(current_disk.get(k), Some(LocalFsEntry::Symlink { .. }))
                        && p.starts_with(&format!("{k}/"))
                });
                if has_symlink_ancestor {
                    let sym_anc = existing_keys
                        .iter()
                        .find(|k| p.starts_with(&format!("{k}/")))
                        .unwrap()
                        .clone();
                    push_local_and_queue(
                        &ws_disk,
                        &mut pending_batch,
                        &mut next_seq,
                        ChangeEntry {
                            path: sym_anc,
                            kind: ChangeKind::Delete as i32,
                            content: Vec::new(),
                            symlink_target: String::new(),
                            executable: false,
                            seq: 0,
                        },
                    );
                }
                // Also if `p` is currently a directory on disk (`p/...`), send explicit deletes for
                // its children
                for child in existing_keys
                    .iter()
                    .filter(|k| k.starts_with(&format!("{p}/")))
                {
                    push_local_and_queue(
                        &ws_disk,
                        &mut pending_batch,
                        &mut next_seq,
                        ChangeEntry {
                            path: child.clone(),
                            kind: ChangeKind::Delete as i32,
                            content: Vec::new(),
                            symlink_target: String::new(),
                            executable: false,
                            seq: 0,
                        },
                    );
                }
                let exec = rng.gen_range(4) == 0;
                let content = format!("step={step} rand={}\n", rng.next_u64()).into_bytes();
                push_local_and_queue(
                    &ws_disk,
                    &mut pending_batch,
                    &mut next_seq,
                    ChangeEntry {
                        path: p.to_string(),
                        kind: if exec {
                            ChangeKind::Executable as i32
                        } else {
                            ChangeKind::File as i32
                        },
                        content,
                        symlink_target: String::new(),
                        executable: exec,
                        seq: 0,
                    },
                );
            }
            // 1: Modify existing file
            1 if !existing_keys.is_empty() => {
                let k = &existing_keys[rng.gen_range(existing_keys.len())];
                let exec = matches!(
                    current_disk.get(k),
                    Some(LocalFsEntry::File {
                        executable: true,
                        ..
                    })
                );
                let content = format!("modified@{step} v={}\n", rng.next_u64()).into_bytes();
                push_local_and_queue(
                    &ws_disk,
                    &mut pending_batch,
                    &mut next_seq,
                    ChangeEntry {
                        path: k.clone(),
                        kind: if exec {
                            ChangeKind::Executable as i32
                        } else {
                            ChangeKind::File as i32
                        },
                        content,
                        symlink_target: String::new(),
                        executable: exec,
                        seq: 0,
                    },
                );
            }
            // 2: Delete existing path
            2 if !existing_keys.is_empty() => {
                let k = &existing_keys[rng.gen_range(existing_keys.len())];
                push_local_and_queue(
                    &ws_disk,
                    &mut pending_batch,
                    &mut next_seq,
                    ChangeEntry {
                        path: k.clone(),
                        kind: ChangeKind::Delete as i32,
                        content: Vec::new(),
                        symlink_target: String::new(),
                        executable: false,
                        seq: 0,
                    },
                );
            }
            // 3: Rename existing path to another candidate path
            3 if !existing_keys.is_empty() => {
                let src = existing_keys[rng.gen_range(existing_keys.len())].clone();
                let dst = candidate_paths[rng.gen_range(candidate_paths.len())];
                let has_symlink_anc = existing_keys.iter().any(|k| {
                    k != &src
                        && matches!(current_disk.get(k), Some(LocalFsEntry::Symlink { .. }))
                        && dst.starts_with(&format!("{k}/"))
                });
                if src != dst && !has_symlink_anc {
                    let entry_val = current_disk.get(&src).unwrap().clone();
                    push_local_and_queue(
                        &ws_disk,
                        &mut pending_batch,
                        &mut next_seq,
                        ChangeEntry {
                            path: src,
                            kind: ChangeKind::Delete as i32,
                            content: Vec::new(),
                            symlink_target: String::new(),
                            executable: false,
                            seq: 0,
                        },
                    );
                    for child in existing_keys
                        .iter()
                        .filter(|k| k.starts_with(&format!("{dst}/")))
                    {
                        push_local_and_queue(
                            &ws_disk,
                            &mut pending_batch,
                            &mut next_seq,
                            ChangeEntry {
                                path: child.clone(),
                                kind: ChangeKind::Delete as i32,
                                content: Vec::new(),
                                symlink_target: String::new(),
                                executable: false,
                                seq: 0,
                            },
                        );
                    }
                    let create_entry = match entry_val {
                        LocalFsEntry::File {
                            content,
                            executable,
                        } => ChangeEntry {
                            path: dst.to_string(),
                            kind: if executable {
                                ChangeKind::Executable as i32
                            } else {
                                ChangeKind::File as i32
                            },
                            content,
                            symlink_target: String::new(),
                            executable,
                            seq: 0,
                        },
                        LocalFsEntry::Symlink { target } => ChangeEntry {
                            path: dst.to_string(),
                            kind: ChangeKind::Symlink as i32,
                            content: Vec::new(),
                            symlink_target: target,
                            executable: false,
                            seq: 0,
                        },
                    };
                    push_local_and_queue(&ws_disk, &mut pending_batch, &mut next_seq, create_entry);
                }
            }
            // 4: Mode toggle (100644 <-> 100755)
            4 if !existing_keys.is_empty() => {
                if let Some((
                    k,
                    LocalFsEntry::File {
                        content,
                        executable,
                    },
                )) = current_disk
                    .iter()
                    .find(|(_, v)| matches!(v, LocalFsEntry::File { .. }))
                {
                    let new_exec = !*executable;
                    push_local_and_queue(
                        &ws_disk,
                        &mut pending_batch,
                        &mut next_seq,
                        ChangeEntry {
                            path: k.clone(),
                            kind: if new_exec {
                                ChangeKind::Executable as i32
                            } else {
                                ChangeKind::File as i32
                            },
                            content: content.clone(),
                            symlink_target: String::new(),
                            executable: new_exec,
                            seq: 0,
                        },
                    );
                }
            }
            // 5: Symlink create / retarget
            _ => {
                let sym_paths = ["links/latest", "links/config_ref", "alpha-dash.txt"];
                let sp = sym_paths[rng.gen_range(sym_paths.len())];
                let target = format!("../targets/t-{}.txt", rng.gen_range(20));
                push_local_and_queue(
                    &ws_disk,
                    &mut pending_batch,
                    &mut next_seq,
                    ChangeEntry {
                        path: sp.to_string(),
                        kind: ChangeKind::Symlink as i32,
                        content: Vec::new(),
                        symlink_target: target,
                        executable: false,
                        seq: 0,
                    },
                );
            }
        }

        // Flush batch every ~12 steps, and run a Query / RunActions checkpoint every 25 steps!
        if !pending_batch.is_empty() && (pending_batch.len() >= 12 || (step + 1) % 25 == 0) {
            let first_seq = pending_batch[0].seq;
            let batch = std::mem::take(&mut pending_batch);
            let highest = first_seq + batch.len() as i64 - 1;
            let w_resp = svc
                .write_changes(req_with_caller(
                    WriteChangesRequest {
                        workspace_id: open.workspace_id.clone(),
                        first_seq,
                        changes: batch,
                    },
                    actor.clone(),
                ))
                .await
                .expect("storm write_changes")
                .into_inner();
            assert_eq!(w_resp.applied_seq, highest);
        }

        if (step + 1) % 25 == 0 {
            let flush_seq = next_seq - 1;
            // Alternate between Query("status"), Commit, Restore, and New/Abandon checkpoints!
            let checkpoint_idx = (step + 1) / 25;
            let current_wc_commit_hex = match checkpoint_idx % 4 {
                0 => {
                    let q = svc
                        .query(req_with_caller(
                            QueryRequest {
                                workspace_id: open.workspace_id.clone(),
                                min_seq: flush_seq,
                                command: "status".to_string(),
                                args: vec![],
                                max_bytes: 0,
                            },
                            actor.clone(),
                        ))
                        .await
                        .expect("storm query status")
                        .into_inner();
                    q.wc_commit_id
                }
                1 | 2 => {
                    let r = svc
                        .run_actions(req_with_caller(
                            RunActionsRequest {
                                workspace_id: open.workspace_id.clone(),
                                min_seq: flush_seq,
                                actions: vec![Action {
                                    action: Some(action::Action::Commit(CommitAction {
                                        message: format!("storm checkpoint {checkpoint_idx}"),
                                        paths: vec![],
                                    })),
                                }],
                            },
                            actor.clone(),
                        ))
                        .await
                        .expect("storm commit")
                        .into_inner();
                    for ch in &r.working_copy_changes {
                        apply_change_to_disk(&ws_disk, ch);
                    }
                    committed_checkpoints.push(r.created_commit_id);
                    r.wc_commit_id
                }
                _ => {
                    // Tree-mutating server action (`restore` from an earlier committed checkpoint
                    // or `@-`) proving `working_copy_changes` keeps `/workspace` 100% synchronized!
                    let from_rev = committed_checkpoints
                        .first()
                        .cloned()
                        .unwrap_or_else(|| "@-".to_string());
                    let r = svc
                        .run_actions(req_with_caller(
                            RunActionsRequest {
                                workspace_id: open.workspace_id.clone(),
                                min_seq: flush_seq,
                                actions: vec![Action {
                                    action: Some(action::Action::Restore(RestoreAction {
                                        from_revision: from_rev,
                                        into_revision: "@".to_string(),
                                        paths: vec!["pkg".to_string()],
                                    })),
                                }],
                            },
                            actor.clone(),
                        ))
                        .await
                        .expect("storm restore")
                        .into_inner();
                    for ch in &r.working_copy_changes {
                        apply_change_to_disk(&ws_disk, ch);
                    }
                    r.wc_commit_id
                }
            };

            // Verify server-held `@` tree matches `/workspace` 1:1 after EVERY checkpoint!
            let checkout = svc
                .checkout(tonic::Request::new(CheckoutRequest {
                    project_id: "storm-proj".to_string(),
                    repo_id: String::new(),
                    from_tree_id: String::new(),
                    to_commit_id: current_wc_commit_hex,
                }))
                .await
                .expect("storm checkout")
                .into_inner();
            let server_tree_map = server_checkout_to_map(&checkout.changes);
            let disk_tree_map = scan_disk_workspace(&ws_disk);
            assert_eq!(
                server_tree_map,
                disk_tree_map,
                "server-held @ tree diverged from /workspace at step {} (checkpoint {})!",
                step + 1,
                checkpoint_idx
            );
        }
    }

    assert!(
        next_seq > 500,
        "expected >= 500 streamed mutations, got {}",
        next_seq - 1
    );
}

#[tokio::test]
async fn conflicted_run_actions_and_open_workspace_return_clean_base_tree_without_jjconflict_leakage(
) {
    let (state, _idx_dir) = make_test_state().await;
    let ws_svc = WorkspacesServiceImpl::new(state.clone());

    let project = "vfs-conflict-meta-proj";
    let repo = "vfs-conflict-meta-repo";
    let open = ws_svc
        .open_workspace(tonic::Request::new(OpenWorkspaceRequest {
            project_id: project.to_string(),
            repo_id: repo.to_string(),
            name: "default".to_string(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();

    // Base commit with shared file, conflicted target, a file side2 will modify, and a file
    // side2 will delete.
    ws_svc
        .write_changes(tonic::Request::new(WriteChangesRequest {
            workspace_id: open.workspace_id.clone(),
            first_seq: 1,
            changes: vec![
                ChangeEntry {
                    path: "shared.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: b"shared base\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 1,
                },
                ChangeEntry {
                    path: "conflict.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: b"base line\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 2,
                },
                ChangeEntry {
                    path: "mod_in_side2.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: b"old value\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 3,
                },
                ChangeEntry {
                    path: "delete_in_side2.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: b"remove me\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 4,
                },
            ],
        }))
        .await
        .unwrap();
    let base_commit_id = ws_svc
        .run_actions(tonic::Request::new(RunActionsRequest {
            workspace_id: open.workspace_id.clone(),
            min_seq: 4,
            actions: vec![Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: "base".into(),
                    paths: vec![],
                })),
            }],
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;

    // Side 1: adds side1_only.txt and modifies conflict.txt.
    ws_svc
        .write_changes(tonic::Request::new(WriteChangesRequest {
            workspace_id: open.workspace_id.clone(),
            first_seq: 5,
            changes: vec![
                ChangeEntry {
                    path: "side1_only.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: b"only on side 1\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 5,
                },
                ChangeEntry {
                    path: "conflict.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: b"side 1 edit\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 6,
                },
            ],
        }))
        .await
        .unwrap();
    let side1_id = ws_svc
        .run_actions(tonic::Request::new(RunActionsRequest {
            workspace_id: open.workspace_id.clone(),
            min_seq: 6,
            actions: vec![Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: "side 1".into(),
                    paths: vec![],
                })),
            }],
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;

    // Switch back to base and create Side 2: adds side2_only.txt, modifies mod_in_side2.txt,
    // deletes delete_in_side2.txt, and modifies conflict.txt.
    ws_svc
        .run_actions(tonic::Request::new(RunActionsRequest {
            workspace_id: open.workspace_id.clone(),
            min_seq: 6,
            actions: vec![Action {
                action: Some(action::Action::New(NewAction {
                    parent_revisions: vec![base_commit_id],
                    message: String::new(),
                    no_edit: false,
                })),
            }],
        }))
        .await
        .unwrap();
    ws_svc
        .write_changes(tonic::Request::new(WriteChangesRequest {
            workspace_id: open.workspace_id.clone(),
            first_seq: 7,
            changes: vec![
                ChangeEntry {
                    path: "side2_only.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: b"only on side 2\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 7,
                },
                ChangeEntry {
                    path: "mod_in_side2.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: b"updated by side 2\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 8,
                },
                ChangeEntry {
                    path: "delete_in_side2.txt".into(),
                    kind: ChangeKind::Delete as i32,
                    content: Vec::new(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 9,
                },
                ChangeEntry {
                    path: "conflict.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: b"side 2 conflicting edit\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 10,
                },
            ],
        }))
        .await
        .unwrap();
    let side2_id = ws_svc
        .run_actions(tonic::Request::new(RunActionsRequest {
            workspace_id: open.workspace_id.clone(),
            min_seq: 10,
            actions: vec![Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: "side 2".into(),
                    paths: vec![],
                })),
            }],
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;

    // Create a conflicted merge via `jj new side1 side2` (while @ sits on side 2).
    let merge_raw = ws_svc
        .run_actions(tonic::Request::new(RunActionsRequest {
            workspace_id: open.workspace_id.clone(),
            min_seq: 10,
            actions: vec![Action {
                action: Some(action::Action::New(NewAction {
                    parent_revisions: vec![side1_id, side2_id],
                    message: "conflicted merge".into(),
                    no_edit: false,
                })),
            }],
        }))
        .await
        .unwrap();
    let wc_tree_hdr = merge_raw
        .metadata()
        .get("x-wc-tree-id")
        .and_then(|v| v.to_str().ok())
        .expect("conflicted RunActions must emit x-wc-tree-id")
        .to_string();
    let base_tree_hdr = merge_raw
        .metadata()
        .get("x-jj-server-base-tree-id")
        .and_then(|v| v.to_str().ok())
        .expect("conflicted RunActions must emit x-jj-server-base-tree-id")
        .to_string();
    let merge_resp = merge_raw.into_inner();
    assert_eq!(wc_tree_hdr, base_tree_hdr);
    assert_ne!(wc_tree_hdr, EMPTY_TREE_SHA1_HEX);
    assert_eq!(merge_resp.conflicted_paths, vec!["conflict.txt"]);

    // Confirm x-wc-tree-id equals the first positive side tree (NOT synthetic .jjconflict-*!).
    let wc_proto = state
        .stores
        .objects
        .get_commit(project, &hex::decode(&merge_resp.wc_commit_id).unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(wc_tree_hdr, hex::encode(&wc_proto.root_tree_id[0]));
    let synthetic_conflict_tree = crate::hash_utils::resolve_conflict_primary_tree(
        &*state.stores.objects,
        project,
        ProjectFormat::Sha1,
        &wc_proto,
        false,
    )
    .await
    .unwrap()
    .expect("conflicted commit has synthetic git tree");
    assert_ne!(wc_tree_hdr, hex::encode(&synthetic_conflict_tree));

    // ReadTree on x-wc-tree-id must contain zero .jjconflict-* entries and ALL resolved siblings
    // from both sides (with delete_in_side2.txt absent and mod_in_side2.txt updated).
    let rt = ws_svc
        .read_tree(tonic::Request::new(
            jjserver_proto::jjserver::v1::ReadTreeRequest {
                project_id: project.to_string(),
                tree_id: wc_tree_hdr.clone(),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    let entry_names: HashSet<&str> = rt.entries.iter().map(|e| e.name.as_str()).collect();
    assert!(
        !entry_names
            .iter()
            .any(|n| n.starts_with(".jjconflict") || *n == "JJ-CONFLICT-README"),
        "clean base tree must never leak .jjconflict-* or JJ-CONFLICT-README: {entry_names:?}"
    );
    for expected in [
        "shared.txt",
        "side1_only.txt",
        "side2_only.txt",
        "mod_in_side2.txt",
    ] {
        assert!(
            entry_names.contains(expected),
            "missing {expected} in {entry_names:?}"
        );
    }
    assert!(
        !entry_names.contains("delete_in_side2.txt"),
        "deleted file from side2 must stay absent in clean base tree"
    );

    let conflict_change = merge_resp
        .working_copy_changes
        .iter()
        .find(|c| c.path == "conflict.txt")
        .expect("working_copy_changes must include materialized conflict.txt");
    let conflict_text = std::str::from_utf8(&conflict_change.content).unwrap();
    assert!(
        conflict_text.contains("<<<<<<< conflict 1 of 1"),
        "got: {conflict_text}"
    );
    assert!(
        conflict_text.contains("side 1 edit"),
        "got: {conflict_text}"
    );
    assert!(
        conflict_text.contains("side 2 conflicting edit"),
        "got: {conflict_text}"
    );

    // Carry-over conflict (`jj new @` without resolving) must STILL emit clean x-wc-tree-id and
    // materialized conflict.txt so jj-vfs does not drop conflict markers across swap-base.
    let child_raw = ws_svc
        .run_actions(tonic::Request::new(RunActionsRequest {
            workspace_id: open.workspace_id.clone(),
            min_seq: 10,
            actions: vec![Action {
                action: Some(action::Action::New(NewAction {
                    parent_revisions: vec!["@".into()],
                    message: "child of conflicted".into(),
                    no_edit: false,
                })),
            }],
        }))
        .await
        .unwrap();
    let child_tree_hdr = child_raw
        .metadata()
        .get("x-wc-tree-id")
        .and_then(|v| v.to_str().ok())
        .expect("carry-over conflicted RunActions must emit x-wc-tree-id")
        .to_string();
    let child_resp = child_raw.into_inner();
    assert_eq!(child_tree_hdr, wc_tree_hdr);
    assert_eq!(child_resp.conflicted_paths, vec!["conflict.txt"]);
    let carried = child_resp
        .working_copy_changes
        .iter()
        .find(|c| c.path == "conflict.txt")
        .expect("carry-over conflict must remain materialized in working_copy_changes");
    assert!(std::str::from_utf8(&carried.content)
        .unwrap()
        .contains("<<<<<<< conflict 1 of 1"));

    // OpenWorkspace on the conflicted commit must also return the clean base tree ID, and
    // Checkout(from_tree_id = clean_base, to_commit_id = conflicted_wc) must materialize ONLY
    // the conflicted path(s) (zero non-conflicted sibling churn!).
    let open_conflicted = ws_svc
        .open_workspace(tonic::Request::new(OpenWorkspaceRequest {
            project_id: project.to_string(),
            repo_id: repo.to_string(),
            name: "second".to_string(),
            base_commit_id: child_resp.wc_commit_id.clone(),
        }))
        .await
        .unwrap();
    assert_eq!(
        open_conflicted
            .metadata()
            .get("x-jj-server-base-tree-id")
            .and_then(|v| v.to_str().ok()),
        Some(wc_tree_hdr.as_str())
    );
    let open_conflicted_resp = open_conflicted.into_inner();
    assert_eq!(open_conflicted_resp.tree_id, wc_tree_hdr);

    let conflict_only_checkout = ws_svc
        .checkout(tonic::Request::new(CheckoutRequest {
            project_id: project.to_string(),
            repo_id: repo.to_string(),
            from_tree_id: wc_tree_hdr.clone(),
            to_commit_id: open_conflicted_resp.wc_commit_id.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        conflict_only_checkout
            .changes
            .iter()
            .map(|c| c.path.as_str())
            .collect::<Vec<_>>(),
        vec!["conflict.txt"],
        "Checkout from clean base tree to conflicted commit must emit ONLY conflicted paths"
    );
    let co_conflict_text = std::str::from_utf8(&conflict_only_checkout.changes[0].content).unwrap();
    assert!(
        co_conflict_text.contains("<<<<<<< conflict 1 of 1"),
        "got: {co_conflict_text}"
    );
    assert!(
        co_conflict_text.contains("side 1 edit"),
        "got: {co_conflict_text}"
    );
    assert!(
        co_conflict_text.contains("side 2 conflicting edit"),
        "got: {co_conflict_text}"
    );

    // Resolving conflict.txt via WriteChanges clears conflicts in `jj status` and on commit.
    ws_svc
        .write_changes(tonic::Request::new(WriteChangesRequest {
            workspace_id: open.workspace_id.clone(),
            first_seq: 11,
            changes: vec![ChangeEntry {
                path: "conflict.txt".into(),
                kind: ChangeKind::File as i32,
                content: b"resolved merge\n".to_vec(),
                symlink_target: String::new(),
                executable: false,
                seq: 11,
            }],
        }))
        .await
        .unwrap();
    let st = ws_svc
        .query(tonic::Request::new(QueryRequest {
            workspace_id: open.workspace_id.clone(),
            min_seq: 11,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(
        !st.output.contains("unresolved conflicts"),
        "expected 0 unresolved conflicts after writing resolved file, got:\n{}",
        st.output
    );

    let resolved_commit_raw = ws_svc
        .run_actions(tonic::Request::new(RunActionsRequest {
            workspace_id: open.workspace_id.clone(),
            min_seq: 11,
            actions: vec![Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: "resolved".into(),
                    paths: vec![],
                })),
            }],
        }))
        .await
        .unwrap();
    assert!(resolved_commit_raw.metadata().get("x-wc-tree-id").is_some());
    assert!(resolved_commit_raw
        .metadata()
        .get("x-jj-server-base-tree-id")
        .is_none());
    assert!(resolved_commit_raw.into_inner().conflicted_paths.is_empty());
}
