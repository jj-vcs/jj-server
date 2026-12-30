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

//! Audit lines for changes to repository state, read from a real server's log: every RPC that
//! moves operation heads or changes a workspace record, called over gRPC by an authenticated
//! caller.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use jj_server_common::backend::backend_service_client::BackendServiceClient;
use jj_server_common::backend::*;
use jj_server_common::op_store::op_store_service_client::OpStoreServiceClient;
use jj_server_common::op_store::*;
use jj_server_common::v1::workspaces_client::WorkspacesClient;
use jj_server_common::v1::{
    Action, ChangeEntry, ChangeKind, CloseWorkspaceRequest, CommitAction, OpenWorkspaceRequest,
    QueryRequest, RunActionsRequest, action,
};
use jj_server_common::workspace::workspace_service_client::WorkspaceServiceClient;
use jj_server_common::workspace::*;
use jj_server_common::{ROOT_COMMIT_ID_BYTES, ROOT_OPERATION_ID_BYTES};
use tonic::{Code, Request};

const TOKEN: &str = "change-audit-token";
const REPO: &str = "repo-audited";

fn authed<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request
        .metadata_mut()
        .insert("authorization", format!("Bearer {TOKEN}").parse().unwrap());
    request
}

/// Reads the change lines the server logs, each once.
struct Changes<'a> {
    server: &'a testutils::ServerGuard,
    seen: usize,
}

impl Changes<'_> {
    fn all(&self) -> Vec<String> {
        self.server
            .log()
            .lines()
            .filter(|line| line.contains("Repository changed"))
            .map(str::to_string)
            .collect()
    }

    /// The next `count` lines, which must name `rpc`, the repository and the caller.
    async fn next(&mut self, rpc: &str, count: usize) -> Vec<String> {
        let deadline = Instant::now() + Duration::from_secs(10);
        let lines = loop {
            let lines = self.all();
            if lines.len() >= self.seen + count || Instant::now() > deadline {
                break lines[self.seen..].to_vec();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert_eq!(lines.len(), count, "{rpc}: {lines:#?}");
        self.seen += count;
        for line in &lines {
            for field in [
                rpc,
                "outcome=\"ok\"",
                &format!("repo_id={REPO}"),
                "caller_kind=\"static_token\"",
                "caller_role=Some(admin)",
            ] {
                assert!(line.contains(field), "{rpc}: no {field} in {line}");
            }
            assert!(!line.contains(TOKEN), "{line}");
        }
        lines
    }
}

fn view() -> View {
    View {
        head_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
        wc_commit_ids: HashMap::from([("ws".to_string(), ROOT_COMMIT_ID_BYTES.to_vec())]),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    }
}

fn operation(parent: &[u8], description: &str) -> Operation {
    Operation {
        view_id: Vec::new(),
        parents: vec![parent.to_vec()],
        metadata: Some(OperationMetadata {
            description: description.to_string(),
            ..Default::default()
        }),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    }
}

fn publish(parent: &[u8], replaced: &[&[u8]], description: &str) -> PublishOperationRequest {
    PublishOperationRequest {
        repo_id: REPO.to_string(),
        view: Some(view()),
        operation: Some(operation(parent, description)),
        old_op_head_ids: replaced.iter().map(|id| id.to_vec()).collect(),
        workspace: None,
    }
}

#[allow(deprecated)]
fn workspace_record(operation_id: &[u8]) -> WorkspaceState {
    WorkspaceState {
        repo_id: REPO.to_string(),
        user: "alice".to_string(),
        workspace_name: "ws".to_string(),
        commit_id: Vec::new(),
        operation_id: operation_id.to_vec(),
        tree_id: Vec::new(),
        tree_ids: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
        conflict_labels: Vec::new(),
        sparse_patterns: Vec::new(),
        sparse_patterns_set: false,
    }
}

fn assert_heads(line: &str, replaced: &[&[u8]], new: &[u8]) {
    let replaced: Vec<String> = replaced.iter().map(hex::encode).collect();
    for field in [
        "event=\"op_heads_changed\"".to_string(),
        format!("replaced_heads=[{}]", replaced.join(", ")),
        format!("new_head={}", hex::encode(new)),
        "current_heads=[".to_string(),
    ] {
        assert!(line.contains(&field), "no {field} in {line}");
    }
}

#[tokio::test]
async fn every_change_to_heads_or_a_workspace_is_logged_with_its_caller_and_rpc() {
    check_every_change_is_logged(&[], &[]).await;
}

/// The same with the repository cache on: a repository that an earlier RPC loaded still logs a
/// change under the RPC that makes it.
#[tokio::test]
async fn every_change_is_logged_under_its_own_rpc_with_the_repository_cache_on() {
    check_every_change_is_logged(&[], &["--workspaces-repo-cache-entries=16"]).await;
}

/// The same on Cloud Spanner, whose answers carry less about what a write found.
#[tokio::test]
async fn every_change_is_logged_on_the_spanner_emulator() {
    let Some(emulator) = testutils::SpannerEmulatorGuard::start_or_skip(
        "every_change_is_logged_on_the_spanner_emulator",
        false,
    )
    .await
    else {
        return;
    };
    // Its own database: the test names its repository, and an external emulator keeps its data.
    let id = uuid::Uuid::new_v4().simple().to_string();
    let database_id = format!("audit_{}", &id[..12]);
    let database = format!("--spanner-database={}", emulator.database_uri(&database_id));
    check_every_change_is_logged(
        &[
            ("SPANNER_EMULATOR_HOST", emulator.grpc_host_port()),
            ("SPANNER_EMULATOR_REST_HOST", emulator.rest_endpoint()),
        ],
        &[
            "--store-type=spanner",
            &database,
            "--spanner-auto-migrate",
            "--blob-store=memory",
        ],
    )
    .await;
}

async fn check_every_change_is_logged(env: &[(&str, &str)], store_args: &[&str]) {
    let dir = tempfile::tempdir().unwrap();
    let tokens = dir.path().join("tokens");
    std::fs::write(&tokens, TOKEN).unwrap();
    let config = dir.path().join("auth.toml");
    std::fs::write(
        &config,
        format!(
            "[static_tokens]\ntoken_file = {:?}\nrole = \"admin\"\n",
            tokens.display().to_string()
        ),
    )
    .unwrap();
    let auth = format!("--auth-config={}", config.display());
    let env = [env, &[("NO_COLOR", "1")]].concat();
    let args = [store_args, &[auth.as_str()]].concat();
    let server = testutils::spawn_server_with_env(&env, &args).await;
    let channel = tonic::transport::Endpoint::from_shared(server.url().to_string())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut backend = BackendServiceClient::new(channel.clone());
    let mut ops = OpStoreServiceClient::new(channel.clone());
    let mut records = WorkspaceServiceClient::new(channel.clone());
    let mut workspaces = WorkspacesClient::new(channel);
    let mut changes = Changes {
        server: &server,
        seen: 0,
    };
    backend
        .register_repository(authed(RegisterRepositoryRequest {
            project_id: "proj-audited".to_string(),
            repo_id: Some(REPO.to_string()),
            name: None,
            hash_algorithm: HashAlgorithm::Sha1 as i32,
        }))
        .await
        .unwrap();
    let root: &[u8] = &ROOT_OPERATION_ID_BYTES;

    // PublishOperation, with no line for a repeat, then one refused for its workspace.
    let mut first = Vec::new();
    for _ in 0..2 {
        first = ops
            .publish_operation(authed(publish(root, &[root], "first")))
            .await
            .unwrap()
            .into_inner()
            .operation_id;
    }
    let lines = changes.next("OpStoreService/PublishOperation", 1).await;
    assert_heads(&lines[0], &[root], &first);

    let update = |op: &[u8], expected: &[u8]| WorkspaceUpdate {
        workspace: Some(workspace_record(op)),
        expected_operation_id: expected.to_vec(),
        request_id: vec![7; 16],
    };
    let mut with_record = publish(&first, &[&first], "second");
    let probe = ops
        .publish_operation(authed(PublishOperationRequest {
            workspace: Some(update(&[1; 64], &[])),
            ..with_record.clone()
        }))
        .await
        .unwrap_err();
    assert_eq!(probe.code(), Code::InvalidArgument, "{probe:?}");

    // PublishOperation with a workspace record: the heads and the record, and no line for a
    // replay of the same request.
    let mut op = operation(&first, "second");
    op.view_id = jj_server::hash_utils::hash_view(&view()).unwrap();
    let second = jj_server::hash_utils::hash_operation(&op).unwrap();
    with_record.workspace = Some(update(&second, &[]));
    for _ in 0..2 {
        ops.publish_operation(authed(with_record.clone()))
            .await
            .unwrap();
    }
    let lines = changes.next("OpStoreService/PublishOperation", 2).await;
    assert_heads(&lines[0], &[&first], &second);
    assert!(
        lines[1].contains("event=\"workspace_updated\""),
        "{lines:?}"
    );
    assert!(lines[1].contains("workspace=\"ws\""), "{lines:?}");

    // UpdateOpHeads, with no line for a repeat.
    let third = ops
        .write_operation(authed(WriteOperationRequest {
            repo_id: REPO.to_string(),
            operation: Some({
                let mut op = operation(&second, "third");
                op.view_id = jj_server::hash_utils::hash_view(&view()).unwrap();
                op
            }),
        }))
        .await
        .unwrap()
        .into_inner()
        .operation_id;
    for _ in 0..2 {
        ops.update_op_heads(authed(UpdateOpHeadsRequest {
            repo_id: REPO.to_string(),
            old_op_head_ids: vec![second.clone()],
            new_op_head_id: third.clone(),
        }))
        .await
        .unwrap();
    }
    let lines = changes.next("OpStoreService/UpdateOpHeads", 1).await;
    assert_heads(&lines[0], &[&second], &third);

    // UpdateWorkspace, with no line for a repeat (it has no request ID, so it is not a replay),
    // and one that loses its compare-and-swap.
    for _ in 0..2 {
        records
            .update_workspace(authed(UpdateWorkspaceRequest {
                workspace: Some(workspace_record(&third)),
                expected_operation_id: Some(second.clone()),
                request_id: Vec::new(),
            }))
            .await
            .unwrap();
    }
    let lines = changes.next("WorkspaceService/UpdateWorkspace", 1).await;
    assert!(
        lines[0].contains("event=\"workspace_updated\""),
        "{lines:?}"
    );
    records
        .update_workspace(authed(UpdateWorkspaceRequest {
            workspace: Some(workspace_record(&second)),
            expected_operation_id: Some(first.clone()),
            request_id: Vec::new(),
        }))
        .await
        .unwrap_err();

    // DeleteWorkspace, and one with nothing to delete.
    for _ in 0..2 {
        records
            .delete_workspace(authed(DeleteWorkspaceRequest {
                repo_id: REPO.to_string(),
                workspace_name: "ws".to_string(),
                request_id: Vec::new(),
            }))
            .await
            .unwrap();
    }
    let lines = changes.next("WorkspaceService/DeleteWorkspace", 1).await;
    assert!(
        lines[0].contains("event=\"workspace_deleted\""),
        "{lines:?}"
    );

    // BatchWrite with `publish`.
    let fourth = backend
        .batch_write(authed(BatchWriteRequest {
            project_id: "proj-audited".to_string(),
            publish: Some(BatchPublishOperation {
                repo_id: REPO.to_string(),
                view: Some(view()),
                operation: Some(operation(&third, "fourth")),
                old_op_head_ids: vec![third.clone()],
            }),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner()
        .publish
        .unwrap()
        .operation_id;
    let lines = changes.next("BackendService/BatchWrite", 1).await;
    assert_heads(&lines[0], &[&third], &fourth);

    // ReconcileOpHeads merges on a thread of its own; repeated, it changes nothing.
    let sibling = ops
        .publish_operation(authed(publish(&third, &[], "sibling")))
        .await
        .unwrap()
        .into_inner()
        .operation_id;
    changes.next("OpStoreService/PublishOperation", 1).await;
    let mut merged = Vec::new();
    for _ in 0..2 {
        merged = ops
            .reconcile_op_heads(authed(ReconcileOpHeadsRequest {
                repo_id: REPO.to_string(),
            }))
            .await
            .unwrap()
            .into_inner()
            .op_head;
    }
    let lines = changes.next("OpStoreService/ReconcileOpHeads", 1).await;
    for id in [&fourth, &sibling] {
        assert!(lines[0].contains(&hex::encode(id)), "{lines:?}");
    }
    assert!(lines[0].contains(&format!("new_head={}", hex::encode(&merged))));

    // The Workspaces service moves the heads and the record in every RPC that publishes.
    let id = workspaces
        .open_workspace(authed(OpenWorkspaceRequest {
            project_id: "proj-audited".to_string(),
            repo_id: REPO.to_string(),
            name: "main".to_string(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;
    let heads_and_record = |lines: &[String]| {
        assert!(lines[0].contains("event=\"op_heads_changed\""), "{lines:?}");
        assert!(lines[0].contains("current_heads=["), "{lines:?}");
        assert!(
            lines[1].contains("event=\"workspace_updated\""),
            "{lines:?}"
        );
        assert!(lines[1].contains("workspace=\"main\""), "{lines:?}");
    };
    heads_and_record(&changes.next("Workspaces/OpenWorkspace", 2).await);

    workspaces
        .query(authed(QueryRequest {
            workspace_id: id.clone(),
            command: "status".to_string(),
            inline_changes: vec![ChangeEntry {
                path: "a.txt".to_string(),
                kind: ChangeKind::File as i32,
                content: b"a\n".to_vec(),
                seq: 1,
                ..Default::default()
            }],
            ..Default::default()
        }))
        .await
        .unwrap();
    heads_and_record(&changes.next("Workspaces/Query", 2).await);

    workspaces
        .run_actions(authed(RunActionsRequest {
            workspace_id: id.clone(),
            actions: vec![Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: "c".to_string(),
                    paths: vec![],
                })),
            }],
            ..Default::default()
        }))
        .await
        .unwrap();
    heads_and_record(&changes.next("Workspaces/RunActions", 2).await);

    workspaces
        .close_workspace(authed(CloseWorkspaceRequest { workspace_id: id }))
        .await
        .unwrap();
    let lines = changes.next("Workspaces/CloseWorkspace", 2).await;
    for event in ["op_heads_changed", "workspace_deleted"] {
        assert!(lines.iter().any(|l| l.contains(event)), "{lines:?}");
    }

    // Every change was announced before it was made, and closed once.
    let log = server.log();
    let started = log
        .lines()
        .filter(|l| l.contains("Repository change started"));
    for line in started {
        let id = line.split("audit_id=").nth(1).unwrap();
        let id = id.split_whitespace().next().unwrap();
        assert_eq!(log.matches(id).count(), 2, "{line}");
    }

    // Nothing above logged a line that was not asked for.
    assert_eq!(changes.all().len(), changes.seen, "{:#?}", changes.all());
}
