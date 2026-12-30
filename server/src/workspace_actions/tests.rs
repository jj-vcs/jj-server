// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use jj_server_common::backend::backend_service_server::BackendService as _;
use jj_server_common::backend::{HashAlgorithm, RegisterRepositoryRequest};
use jj_server_common::v1::admin_server::Admin;
use jj_server_common::v1::workspaces_server::Workspaces;
use jj_server_common::v1::{
    Action, BookmarkSetAction, ChangeEntry, ChangeKind, CheckoutRequest, CloseWorkspaceRequest,
    CommitAction, DeleteRepositoryRequest, DescribeAction, GetServerInfoRequest, GetStatsRequest,
    MergeAction, MirrorTreeRequest, NewAction, ObjectFormat, OpenWorkspaceRequest,
    OpenWorkspaceResponse, QueryRequest, RebaseAction, RegisterProjectRequest, RunActionsRequest,
    RunActionsResponse, WriteChangesRequest, action,
};
use tonic::{Code, Request};

use super::{JjServerWorkspacesService, ServerInfo, WorkspacesConfig};
use crate::auth::{
    ACTOR_SUB_EXTERNAL_ID_KEY, ACTOR_UID_EXTERNAL_ID_KEY, AuthorizedStoreFactory, CallerIdentity,
    CallerKind, TestIdentity,
};
use crate::hash_utils::verify_or_compute_git_commit_hash;
use crate::metrics::ServerMetrics;
use crate::store::{
    BlobStore, CompositeStore, MemoryBlobStore, MetadataStore, PostgresConnectConfig,
    PostgresMetadataStore, SqliteMetadataStore,
};

struct Harness {
    svc: JjServerWorkspacesService,
    store: Arc<CompositeStore>,
    metrics: ServerMetrics,
}

fn harness(store: Arc<CompositeStore>) -> Harness {
    let metrics = ServerMetrics::new();
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        metrics.clone(),
        WorkspacesConfig::default(),
    );
    Harness {
        svc,
        store,
        metrics,
    }
}

/// A `ServerInfo` for the memory store. `main` passes the effective file size limit, which is
/// lower for that store; `test_server_startup.rs` checks it.
fn memory_info() -> ServerInfo {
    ServerInfo {
        metadata_store: "memory",
        schema_ddl: None,
        max_file_bytes: crate::backend::MAX_STREAM_FILE_BYTES,
    }
}

fn unique(prefix: &str) -> String {
    format!("{prefix}-{:08x}", rand::random::<u32>())
}

fn file(path: &str, content: &str, seq: i64) -> ChangeEntry {
    ChangeEntry {
        path: path.to_string(),
        kind: ChangeKind::File as i32,
        content: content.as_bytes().to_vec(),
        seq,
        ..Default::default()
    }
}

fn act(a: action::Action) -> Action {
    Action { action: Some(a) }
}

fn field<'a>(output: &'a str, prefix: &str) -> &'a str {
    output
        .lines()
        .find_map(|l| l.strip_prefix(prefix))
        .unwrap_or_else(|| panic!("missing {prefix:?} in:\n{output}"))
        .trim()
}

impl Harness {
    async fn open(&self, project: &str, repo: &str, base: &str) -> OpenWorkspaceResponse {
        self.svc
            .open_workspace(Request::new(OpenWorkspaceRequest {
                project_id: project.into(),
                repo_id: repo.into(),
                name: "main".into(),
                base_commit_id: base.into(),
            }))
            .await
            .unwrap()
            .into_inner()
    }

    async fn run(&self, ws: &str, min_seq: i64, actions: Vec<Action>) -> RunActionsResponse {
        self.run_req(Request::new(RunActionsRequest {
            workspace_id: ws.into(),
            min_seq,
            actions,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
    }

    async fn run_req(&self, req: Request<RunActionsRequest>) -> RunActionsResponse {
        self.svc.run_actions(req).await.unwrap().into_inner()
    }

    async fn query(&self, ws: &str, min_seq: i64, command: &str, args: &[&str]) -> String {
        self.svc
            .query(Request::new(QueryRequest {
                workspace_id: ws.into(),
                min_seq,
                command: command.into(),
                args: args.iter().map(|s| s.to_string()).collect(),
                max_bytes: 0,
                inline_changes: vec![],
                expected_wc_commit_id: String::new(),
            }))
            .await
            .unwrap()
            .into_inner()
            .output
    }
}

async fn exercise_workspace_lifecycle(h: &Harness) {
    let project = unique("proj");
    let repo = unique("repo");
    let opened = h.open(&project, &repo, "").await;
    let ws = opened.workspace_id.clone();
    assert_eq!(ws, format!("{repo}/main"));
    assert_eq!(opened.tree_id, jj_server_common::EMPTY_TREE_ID_HEX);

    // Reopening without a base is idempotent.
    let reopened = h.open(&project, &repo, "").await;
    assert_eq!(reopened.wc_commit_id, opened.wc_commit_id);
    assert_eq!(reopened.operation_id, opened.operation_id);

    let status = h.query(&ws, 0, "status", &[]).await;
    assert!(status.contains("Working copy  (@) : "), "{status}");
    assert!(status.contains("Parent commit (@-): "), "{status}");

    let committed = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Commit(CommitAction {
                message: "first commit".into(),
                paths: vec![],
            }))],
        )
        .await;
    let first = committed.created_commit_id.clone();
    assert_eq!(first.len(), 40);
    assert!(committed.working_copy_changes.is_empty());
    assert!(committed.touched_commit_ids.contains(&first));

    let show = h.query(&ws, 0, "show", &["@-", "--summary"]).await;
    assert_eq!(field(&show, "Commit ID:"), first);
    assert_eq!(field(&show, "Parents:"), "0".repeat(40));
    assert!(show.contains("    first commit\n"), "{show}");
    let first_tree = field(&show, "Tree ID:").to_string();

    // Second commit described in place and sealed with `new`.
    let described = h
        .run(
            &ws,
            0,
            vec![
                act(action::Action::Describe(DescribeAction {
                    revision: "@".into(),
                    message: "second".into(),
                })),
                act(action::Action::New(NewAction::default())),
            ],
        )
        .await;
    assert!(!described.operation_id.is_empty());
    let log = h.query(&ws, 0, "log", &["--no-graph", "-r", "::@"]).await;
    let lines: Vec<&str> = log.lines().collect();
    assert_eq!(lines.len(), 4, "{log}");
    assert!(lines[0].ends_with("(no description set)"), "{log}");
    assert!(lines[1].ends_with(" second"), "{log}");
    assert!(lines[2].ends_with(" first commit"), "{log}");
    let op_log = h
        .query(&ws, 0, "op", &["log", "--no-graph", "-n", "3"])
        .await;
    assert!(op_log.contains("new empty commit"), "{op_log}");

    // Checkout of `first` returns its tree ID.
    let full = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project.clone(),
            to_commit_id: first.clone(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(full.commit_id, first);
    assert_eq!(full.tree_id, first_tree);

    // Bookmark plus a merge of three sibling heads.
    h.run(
        &ws,
        0,
        vec![act(action::Action::BookmarkSet(BookmarkSetAction {
            name: "main".into(),
            revision: first.clone(),
            allow_backwards: false,
        }))],
    )
    .await;
    let mut sides = Vec::new();
    for i in 0..3 {
        let resp = h
            .run(
                &ws,
                0,
                vec![act(action::Action::New(NewAction {
                    parent_revisions: vec![first.clone()],
                    message: format!("side {i}"),
                    no_edit: true,
                }))],
            )
            .await;
        sides.push(resp.created_commit_id);
    }
    let merged = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Merge(MergeAction {
                parent_revisions: sides.clone(),
                message: "merge sides".into(),
                bookmark_name: "main".into(),
            }))],
        )
        .await;
    let merge_show = h.query(&ws, 0, "show", &["main", "--no-patch"]).await;
    assert_eq!(field(&merge_show, "Commit ID:"), merged.created_commit_id);
    assert_eq!(field(&merge_show, "Parents:"), sides.join(" "));
    assert_eq!(field(&merge_show, "Bookmarks:"), "main");

    let closed = h
        .svc
        .close_workspace(Request::new(CloseWorkspaceRequest {
            workspace_id: ws.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(closed.closed);
    let again = h
        .svc
        .close_workspace(Request::new(CloseWorkspaceRequest { workspace_id: ws }))
        .await
        .unwrap()
        .into_inner();
    assert!(!again.closed);
    assert_eq!(h.store.get_op_heads(&repo).await.unwrap().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workspace_lifecycle_on_memory_store() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    exercise_workspace_lifecycle(&h).await;
    // Every phase that /perfz reports also reaches jj_server_phase_duration_seconds.
    let rendered = h.metrics.render_prometheus();
    for phase in [
        "ra_total",
        "ra_load_repo",
        "ra_snapshot",
        "ra_action",
        "ra_tx_commit",
        "q_total",
    ] {
        let prefix = format!("jj_server_phase_duration_seconds_count{{phase=\"{phase}\"}} ");
        let count: u64 = rendered
            .lines()
            .find_map(|l| l.strip_prefix(&prefix))
            .unwrap_or_else(|| panic!("no {phase} series in:\n{rendered}"))
            .parse()
            .unwrap();
        assert!(count >= 1, "{phase}: {count}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workspace_lifecycle_on_sqlite_store() {
    let dir = tempfile::tempdir().unwrap();
    let meta = SqliteMetadataStore::open(&dir.path().join("meta.db")).unwrap();
    let store = Arc::new(CompositeStore::new(
        Arc::new(meta),
        Arc::new(MemoryBlobStore::new()),
    ));
    exercise_workspace_lifecycle(&harness(store)).await;
}

async fn postgres_meta_or_skip(test_name: &str) -> Option<Arc<dyn MetadataStore>> {
    let require = std::env::var("JJ_SERVER_REQUIRE_POSTGRES")
        .ok()
        .is_some_and(|v| matches!(v.trim(), "1" | "true" | "TRUE" | "yes" | "YES"));
    let url = std::env::var("POSTGRES_URL")
        .ok()
        .or_else(|| std::env::var("DATABASE_URL").ok())
        .filter(|s| !s.trim().is_empty());
    let Some(url) = url else {
        assert!(
            !require,
            "{test_name}: JJ_SERVER_REQUIRE_POSTGRES is set without POSTGRES_URL or DATABASE_URL"
        );
        eprintln!("skipping {test_name}: set POSTGRES_URL to run PostgreSQL tests");
        return None;
    };
    let cfg = PostgresConnectConfig {
        url,
        max_conns: 8,
        auto_migrate: true,
        tx_retries: Some(Arc::new(AtomicU64::new(0))),
        ..Default::default()
    };
    match PostgresMetadataStore::connect(&cfg).await {
        Ok(meta) => Some(Arc::new(meta)),
        Err(err) if require => panic!("{test_name}: PostgreSQL connect failed: {err}"),
        Err(err) => {
            eprintln!("skipping {test_name}: PostgreSQL not reachable: {err}");
            None
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workspace_lifecycle_on_postgres_store() {
    let Some(meta) = postgres_meta_or_skip("workspace_lifecycle_on_postgres_store").await else {
        return;
    };
    let store = Arc::new(CompositeStore::new(meta, Arc::new(MemoryBlobStore::new())));
    exercise_workspace_lifecycle(&harness(store)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn write_changes_and_nonzero_min_seq_return_unimplemented() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let ws = h
        .open(&unique("proj"), &unique("repo"), "")
        .await
        .workspace_id;
    let err = h
        .svc
        .write_changes(Request::new(WriteChangesRequest {
            workspace_id: ws.clone(),
            first_seq: 1,
            changes: vec![file("x.txt", "x\n", 1)],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unimplemented);

    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 1,
            actions: vec![],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unimplemented);

    let err = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws,
            min_seq: 1,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unimplemented);
}

async fn assert_concurrent_open_converges(a: &Harness, b: &Harness) {
    for round in 0..3 {
        let project = unique("proj");
        let repo = unique("race");
        let (ra, rb) = tokio::join!(a.open(&project, &repo, ""), b.open(&project, &repo, ""));
        assert_eq!(ra.workspace_id, rb.workspace_id, "round {round}");
        assert_eq!(ra.wc_commit_id, rb.wc_commit_id, "round {round}");
        assert_eq!(ra.wc_change_id, rb.wc_change_id, "round {round}");
        assert_eq!(a.store.get_op_heads(&repo).await.unwrap().len(), 1);
        assert_eq!(b.store.get_op_heads(&repo).await.unwrap().len(), 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_open_on_two_sqlite_replicas_converges_to_one_op_head() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("shared.db");
    let blobs: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
    let replica = |blobs: Arc<dyn BlobStore>| {
        let meta = SqliteMetadataStore::open(&db).unwrap();
        harness(Arc::new(CompositeStore::new(Arc::new(meta), blobs)))
    };
    let a = replica(blobs.clone());
    let b = replica(blobs);
    assert_concurrent_open_converges(&a, &b).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_open_on_two_postgres_replicas_converges_to_one_op_head() {
    let test = "concurrent_open_on_two_postgres_replicas_converges_to_one_op_head";
    let (Some(meta_a), Some(meta_b)) = (
        postgres_meta_or_skip(test).await,
        postgres_meta_or_skip(test).await,
    ) else {
        return;
    };
    let blobs: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
    let a = harness(Arc::new(CompositeStore::new(meta_a, blobs.clone())));
    let b = harness(Arc::new(CompositeStore::new(meta_b, blobs)));
    assert_concurrent_open_converges(&a, &b).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commits_carry_verified_actor_attribution() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let identity = TestIdentity {
        subject: "actor/jj-server-agents/e0-smoke".into(),
        actor_uid: Some("uid-e0".into()),
        actor_name: Some("e0-smoke".into()),
        atespace: Some("jj-server-agents".into()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
        ..TestIdentity::default()
    }
    .build();
    let project = unique("proj");
    let repo = unique("repo");
    let mut open = Request::new(OpenWorkspaceRequest {
        project_id: project.clone(),
        repo_id: repo.clone(),
        name: "main".into(),
        base_commit_id: String::new(),
    });
    open.extensions_mut().insert(identity.clone());
    let ws = h
        .svc
        .open_workspace(open)
        .await
        .unwrap()
        .into_inner()
        .workspace_id;
    let mut req = Request::new(RunActionsRequest {
        workspace_id: ws.clone(),
        min_seq: 0,
        actions: vec![act(action::Action::Commit(CommitAction {
            message: "attributed".into(),
            paths: vec![],
        }))],
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    });
    req.extensions_mut().insert(identity.clone());
    let created = h.run_req(req).await.created_commit_id;

    let stored = h
        .store
        .get_commit(&project, &hex::decode(&created).unwrap())
        .await
        .unwrap();
    assert_eq!(
        stored
            .external_ids
            .get(ACTOR_SUB_EXTERNAL_ID_KEY)
            .map(Vec::as_slice),
        Some(identity.subject().as_bytes())
    );
    assert_eq!(
        stored
            .external_ids
            .get(ACTOR_UID_EXTERNAL_ID_KEY)
            .map(Vec::as_slice),
        Some(b"uid-e0".as_slice())
    );
    let author = stored.author.as_ref().unwrap();
    assert_eq!(author.name, "e0-smoke");
    assert_eq!(
        author.email,
        "e0-smoke@jj-server-agents.actors.jj-server.local"
    );
    // Attribution never enters the Git SHA-1 commit hash.
    let mut unattributed = stored.clone();
    unattributed.external_ids.clear();
    unattributed.commit_id.clear();
    assert_eq!(
        hex::encode(verify_or_compute_git_commit_hash(&mut unattributed).unwrap()),
        created
    );
}

#[tokio::test]
async fn repeating_a_project_registration_is_audited_as_a_repeat() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let admin = h.svc.admin_service(memory_info());
    let project = unique("proj");
    let (logs, _guard) = crate::backend::tests::capture_audit_logs();
    for _ in 0..2 {
        admin
            .register_project(Request::new(RegisterProjectRequest {
                project_id: project.clone(),
                object_format: 0,
            }))
            .await
            .unwrap();
    }
    let logs = logs.text();
    let lines: Vec<&str> = logs.lines().filter(|l| l.contains(&project)).collect();
    assert_eq!(lines.len(), 2, "{logs}");
    assert!(lines[0].contains("created=true"), "{logs}");
    assert!(lines[1].contains("created=false"), "{logs}");
}

/// Another caller registers the project while this call is under way: whatever the answer says
/// about who created it, the audit line says the same.
#[tokio::test]
async fn a_racing_project_registration_is_answered_as_it_is_audited() {
    let meta = Arc::new(GatedWalkMeta::new());
    let h = harness(Arc::new(CompositeStore::new(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    )));
    let project = unique("proj");
    let (logs, _guard) = crate::backend::tests::capture_audit_logs();
    meta.register_after_lookup
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let created = h
        .svc
        .admin_service(memory_info())
        .register_project(Request::new(RegisterProjectRequest {
            project_id: project.clone(),
            object_format: 0,
        }))
        .await
        .unwrap()
        .into_inner()
        .created;
    let logs = logs.text();
    let line = logs.lines().find(|l| l.contains(&project)).unwrap();
    assert!(line.contains(&format!("created={created}")), "{line}");
}

/// The lookup finds no project, but the store does: the call then renames a project that another
/// caller created, and neither the answer nor the audit line may claim the creation.
#[tokio::test]
async fn naming_a_project_that_another_call_just_created_is_audited_as_a_rename() {
    let meta = Arc::new(GatedWalkMeta::new());
    let h = harness(Arc::new(CompositeStore::new(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    )));
    let project = unique("proj");
    let (logs, _guard) = crate::backend::tests::capture_audit_logs();
    meta.register_after_lookup
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let created = h
        .svc
        .inner
        .authorizer
        .authorize_write_identity(None)
        .unwrap()
        .register_project(&project, Some("named"))
        .await
        .unwrap();
    assert!(!created);
    let logs = logs.text();
    let lines: Vec<_> = logs.lines().filter(|l| l.contains(&project)).collect();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains("created=false"), "{lines:?}");
    assert!(lines[0].contains("ok"), "{lines:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn admin_service_registers_deletes_and_reports_stats() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let admin = h.svc.admin_service(memory_info());
    let project = unique("proj");
    let register = |format: i32| {
        admin.register_project(Request::new(RegisterProjectRequest {
            project_id: project.clone(),
            object_format: format,
        }))
    };
    assert!(register(0).await.unwrap().into_inner().created);
    assert!(!register(1).await.unwrap().into_inner().created);
    assert_eq!(register(2).await.unwrap_err().code(), Code::Unimplemented);

    let repo = unique("repo");
    let ws = h.open(&project, &repo, "").await.workspace_id;
    h.run(
        &ws,
        0,
        vec![act(action::Action::Commit(CommitAction {
            message: "c".into(),
            paths: vec![],
        }))],
    )
    .await;
    let stats = admin
        .get_stats(Request::new(GetStatsRequest::default()))
        .await
        .unwrap()
        .into_inner();
    assert!(stats.total_commits >= 1);
    assert!(stats.active_workspaces >= 1);

    let info = admin
        .get_server_info(Request::new(GetServerInfoRequest::default()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(info.build_commit, crate::BUILD_COMMIT);
    assert_eq!(info.server_name, "jj-server");
    assert_eq!(info.server_version, env!("CARGO_PKG_VERSION"));
    assert_eq!(info.protocol_version, jj_server_common::PROTOCOL_VERSION);
    assert_eq!(info.object_formats, vec![ObjectFormat::Sha1 as i32]);
    let limits = info.limits.unwrap();
    assert_eq!(
        limits.max_message_bytes,
        jj_server_common::MAX_GRPC_MESSAGE_BYTES as u64
    );
    assert_eq!(limits.admin_max_message_bytes, 4 * 1024 * 1024);
    assert_eq!(limits.max_file_bytes, crate::backend::MAX_STREAM_FILE_BYTES);
    assert_eq!(
        limits.max_batch_objects,
        jj_server_common::MAX_BATCH_OBJECTS as u64
    );
    assert_eq!(limits.max_write_files_count, 1_000);
    assert_eq!(limits.max_batch_file_bytes, 16 * 1024 * 1024);
    assert_eq!(limits.max_repo_path_bytes, 4_096);
    assert_eq!(limits.max_inline_file_bytes, 1024 * 1024);
    assert_eq!(limits.max_inline_total_bytes, 100 * 1024 * 1024);
    assert_eq!(limits.max_inline_changes_count, 10_000);
    assert_eq!(limits.max_repo_path_component_bytes, 1_024);
    assert_eq!(info.metadata_store, "memory");
    assert_eq!(info.expected_schema_digest, "");

    let mirror = admin
        .mirror_tree(Request::new(MirrorTreeRequest::default()))
        .await
        .unwrap_err();
    assert_eq!(mirror.code(), Code::Unimplemented);

    let delete = || {
        admin.delete_repository(Request::new(DeleteRepositoryRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
        }))
    };
    assert!(delete().await.unwrap().into_inner().deleted);
    assert!(!delete().await.unwrap().into_inner().deleted);
}

struct NotifyOnDrop(Option<tokio::sync::oneshot::Sender<()>>);

impl Drop for NotifyOnDrop {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(());
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_run_jj_blocking_cancels_inner_future_promptly() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use super::engine::run_jj_blocking;

    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (unblock_tx, unblock_rx) = tokio::sync::oneshot::channel::<()>();
    let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
    let after_await = Arc::new(AtomicBool::new(false));
    let after_await_worker = after_await.clone();

    let task = tokio::spawn(run_jj_blocking(move || async move {
        let _drop_guard = NotifyOnDrop(Some(dropped_tx));
        let _ = started_tx.send(());
        let _ = unblock_rx.await;
        after_await_worker.store(true, Ordering::SeqCst);
        Ok::<(), tonic::Status>(())
    }));

    tokio::time::timeout(Duration::from_secs(2), started_rx)
        .await
        .expect("worker should start promptly")
        .unwrap();

    // Dropping the outer `run_jj_blocking` future (via task abort) must cancel the inner
    // `handle.block_on` task so code after `.await` never runs.
    task.abort();
    let _ = task.await;

    tokio::time::timeout(Duration::from_secs(2), dropped_rx)
        .await
        .expect("dropping run_jj_blocking must drop the inner future promptly")
        .unwrap();

    let _ = unblock_tx.send(());
    assert!(!after_await.load(Ordering::SeqCst));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_jj_blocking_enforces_rpc_deadline_and_aborts_inner_future() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use super::engine::run_jj_blocking;

    // Warm Tokio's blocking pool before starting the deadline clock so heavy parallel test
    // load does not expire the deadline before `work_fut` is polled into `pending().await`.
    tokio::task::spawn_blocking(|| ()).await.unwrap();

    let (dropped_tx, mut dropped_rx) = tokio::sync::oneshot::channel();
    let after_await = Arc::new(AtomicBool::new(false));
    let after_await_worker = after_await.clone();

    let deadline = std::time::Instant::now() + Duration::from_millis(200);
    let err = crate::resilience::with_rpc_context(
        Some(deadline),
        None,
        run_jj_blocking(move || async move {
            let _drop_guard = NotifyOnDrop(Some(dropped_tx));
            std::future::pending::<()>().await;
            after_await_worker.store(true, Ordering::SeqCst);
            Ok::<(), tonic::Status>(())
        }),
    )
    .await
    .unwrap_err();

    assert_eq!(err.code(), Code::DeadlineExceeded);
    dropped_rx
        .try_recv()
        .expect("inner future must already be dropped when DeadlineExceeded returns");
    assert!(!after_await.load(Ordering::SeqCst));
}

#[test]
fn pre_blocking_repo_mutex_and_semaphore_avoid_pool_starvation_deadlock() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use super::engine::{RepoWriteLocks, run_jj_blocking, run_jj_blocking_with_slots};

    // Tiny blocking pool (4 threads) with 16 concurrent callers each performing an inner
    // `spawn_blocking` call (mimicking SQLite / LocalFsBlobStore). Acquiring `RepoWriteLocks`
    // inside `run_jj_blocking` or spawning unbounded `run_jj_blocking` tasks would deadlock all
    // 4 threads immediately.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(4)
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let write_locks = Arc::new(RepoWriteLocks::default());
        let repo_id = unique("starve-same-repo");
        let same_repo_tasks: Vec<_> = (0..16usize)
            .map(|i| {
                let repo_id = repo_id.clone();
                let write_locks = write_locks.clone();
                tokio::spawn(async move {
                    let guard = write_locks.lock_repo_write(&repo_id).await?;
                    run_jj_blocking(move || async move {
                        let _guard = guard;
                        let val = tokio::task::spawn_blocking(move || i * 2)
                            .await
                            .map_err(|e| tonic::Status::internal(e.to_string()))?;
                        Ok(val)
                    })
                    .await
                })
            })
            .collect();

        tokio::time::timeout(Duration::from_secs(5), async {
            for (i, task) in same_repo_tasks.into_iter().enumerate() {
                assert_eq!(task.await.unwrap().unwrap(), i * 2);
            }
        })
        .await
        .expect("same-repo callers queueing on lock_repo_write must not deadlock blocking pool");

        let slots = Arc::new(tokio::sync::Semaphore::new(2));
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let cross_repo_tasks: Vec<_> = (0..16usize)
            .map(|i| {
                let slots = slots.clone();
                let active = active.clone();
                let peak = peak.clone();
                tokio::spawn(async move {
                    run_jj_blocking_with_slots(&slots, move || async move {
                        let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(cur, Ordering::SeqCst);
                        let val = tokio::task::spawn_blocking(move || i + 1)
                            .await
                            .map_err(|e| tonic::Status::internal(e.to_string()))?;
                        active.fetch_sub(1, Ordering::SeqCst);
                        Ok(val)
                    })
                    .await
                })
            })
            .collect();

        tokio::time::timeout(Duration::from_secs(5), async {
            for (i, task) in cross_repo_tasks.into_iter().enumerate() {
                assert_eq!(task.await.unwrap().unwrap(), i + 1);
            }
        })
        .await
        .expect("semaphore-bounded run_jj_blocking must not starve inner spawn_blocking tasks");
        assert!(
            peak.load(Ordering::SeqCst) <= 2,
            "semaphore cap of 2 must bound concurrent workers (observed peak {})",
            peak.load(Ordering::SeqCst)
        );
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mutex_and_semaphore_waits_respect_rpc_deadline() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use super::engine::{RepoWriteLocks, run_jj_blocking_with_slots};

    let write_locks = RepoWriteLocks::default();
    let repo_id = unique("deadline-lock");
    let held_guard = write_locks.mutex_for(&repo_id).lock_owned().await;
    let deadline = std::time::Instant::now() + Duration::from_millis(30);
    let err = crate::resilience::with_rpc_context(
        Some(deadline),
        None,
        write_locks.lock_repo_write(&repo_id),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::DeadlineExceeded);
    drop(held_guard);

    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let held_permit = slots.clone().acquire_owned().await.unwrap();
    let invoked = Arc::new(AtomicBool::new(false));
    let invoked_worker = invoked.clone();
    let deadline = std::time::Instant::now() + Duration::from_millis(30);
    let err = crate::resilience::with_rpc_context(
        Some(deadline),
        None,
        run_jj_blocking_with_slots(&slots, move || async move {
            invoked_worker.store(true, Ordering::SeqCst);
            Ok::<(), tonic::Status>(())
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::DeadlineExceeded);
    assert!(!invoked.load(Ordering::SeqCst));
    drop(held_permit);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cas_backoff_respects_rpc_deadline() {
    use std::time::Duration;

    use super::engine::cas_backoff;

    let expired = std::time::Instant::now()
        .checked_sub(Duration::from_millis(1))
        .unwrap_or_else(std::time::Instant::now);
    let start = std::time::Instant::now();
    let err = crate::resilience::with_rpc_context(Some(expired), None, cas_backoff(6))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::DeadlineExceeded);
    assert!(
        start.elapsed() < Duration::from_millis(50),
        "expired deadline should fail immediately, took {:?}",
        start.elapsed()
    );

    let short = std::time::Instant::now() + Duration::from_millis(20);
    let start = std::time::Instant::now();
    let err = crate::resilience::with_rpc_context(Some(short), None, cas_backoff(6))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::DeadlineExceeded);
    assert!(
        start.elapsed() < Duration::from_millis(100),
        "insufficient deadline for backoff should fail fast, took {:?}",
        start.elapsed()
    );

    crate::resilience::with_rpc_context(None, None, cas_backoff(0))
        .await
        .expect("cas_backoff without deadline should succeed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reconcile_kill_switch_blocks_quarantined_repo() {
    let store = Arc::new(CompositeStore::in_memory());
    let ks = crate::reconcile_op_heads::ReconcileKillSwitch::try_from_repo_lists(
        Vec::<&str>::new(),
        ["quar-repo"],
    )
    .unwrap();
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig {
            kill_switch: ks,
            ..WorkspacesConfig::default()
        },
    );
    store.register_project("proj-ks", None).await.unwrap();
    let err = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: "proj-ks".into(),
            repo_id: "quar-repo".into(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_and_close_workspace_sync_metadata_table() {
    let store = Arc::new(CompositeStore::in_memory());
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig::default(),
    );
    store.register_project("proj-ws-sync", None).await.unwrap();
    let opened = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: "proj-ws-sync".into(),
            repo_id: "repo-ws-sync".into(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    let persisted = store
        .get_workspace("repo-ws-sync", "default")
        .await
        .unwrap()
        .expect("Workspaces table row must exist after OpenWorkspace");
    assert_eq!(hex::encode(&persisted.commit_id), opened.wc_commit_id);
    assert_eq!(hex::encode(&persisted.operation_id), opened.operation_id);

    let closed = svc
        .close_workspace(Request::new(CloseWorkspaceRequest {
            workspace_id: opened.workspace_id,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(closed.closed);
    assert!(
        store
            .get_workspace("repo-ws-sync", "default")
            .await
            .unwrap()
            .is_none(),
        "Workspaces table row must be removed after CloseWorkspace"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_indexes_foreign_commit_from_sibling_repo() {
    let store = Arc::new(CompositeStore::in_memory());
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig::default(),
    );
    store.register_project("proj-foreign", None).await.unwrap();

    // Author a commit in repo-a.
    let ws_a = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: "proj-foreign".into(),
            repo_id: "repo-a".into(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    let committed = svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_a.workspace_id,
            min_seq: 0,
            actions: vec![Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: "foreign commit msg".into(),
                    paths: vec![],
                })),
            }],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    let foreign_commit_id = committed.created_commit_id;
    assert_eq!(foreign_commit_id.len(), 40);

    // Open sibling repo-b in the same project and query the foreign commit by full hex ID.
    let ws_b = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: "proj-foreign".into(),
            repo_id: "repo-b".into(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    let q = svc
        .query(Request::new(QueryRequest {
            workspace_id: ws_b.workspace_id,
            min_seq: 0,
            command: "show".into(),
            args: vec![foreign_commit_id.clone()],
            max_bytes: 0,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(q.exit_code, 0, "query output: {}", q.output);
    assert!(
        q.output.contains("foreign commit msg"),
        "expected foreign commit message in show output, got: {}",
        q.output
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_is_read_only_and_root_merge_parents_and_negative_min_seq_are_rejected() {
    use crate::auth::{CommitTokenAuthority, CommitTokenScope};

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-ro");
    let repo = unique("repo-ro");
    let opened = h.open(&project, &repo, "").await;
    let ws = opened.workspace_id.clone();

    let committed = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Commit(CommitAction {
                message: "base commit".into(),
                paths: vec![],
            }))],
        )
        .await;
    let base_id = committed.created_commit_id;

    // Combining root() with another parent in New or Merge must fail with INVALID_ARGUMENT.
    let root_new_err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::New(NewAction {
                parent_revisions: vec!["root()".into(), base_id.clone()],
                message: "bad merge".into(),
                no_edit: true,
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(root_new_err.code(), Code::InvalidArgument);

    let root_merge_err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec!["root()".into(), base_id.clone()],
                message: "bad merge".into(),
                bookmark_name: String::new(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(root_merge_err.code(), Code::InvalidArgument);

    // Negative min_seq returns INVALID_ARGUMENT.
    let neg_err = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws.clone(),
            min_seq: -1,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(neg_err.code(), Code::InvalidArgument);

    // Read-only worker-for-actor identity can call Query without needing write access.
    let worker_id = TestIdentity {
        subject: "worker/ns/bot".into(),
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: true,
        kind: CallerKind::OidcActor,
        ..TestIdentity::default()
    }
    .build();
    let mut ro_query = Request::new(QueryRequest {
        workspace_id: ws.clone(),
        min_seq: 0,
        command: "log".into(),
        args: vec!["-n".into(), "5".into()],
        max_bytes: 0,
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    });
    ro_query.extensions_mut().insert(worker_id);
    let q_resp = h.svc.query(ro_query).await.unwrap().into_inner();
    assert!(q_resp.output.contains("base commit"));

    // CommitTokenScope on Checkout rejects wrong project, wrong commit, and revset expressions.
    let authority =
        CommitTokenAuthority::from_secret(b"0123456789abcdef0123456789abcdef", 600).unwrap();
    let (tok, _) = authority
        .mint(&project, &base_id, None, None, Some(300), "jj-build")
        .unwrap();
    let scope = CommitTokenScope::from(&authority.verify(&tok).unwrap());

    let mut wrong_commit = Request::new(CheckoutRequest {
        project_id: project.clone(),
        repo_id: repo.clone(),
        from_tree_id: String::new(),
        to_commit_id: "ab".repeat(20),
    });
    wrong_commit.extensions_mut().insert(scope.clone());
    assert_eq!(
        h.svc.checkout(wrong_commit).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    let mut revset_checkout = Request::new(CheckoutRequest {
        project_id: project.clone(),
        repo_id: repo,
        from_tree_id: String::new(),
        to_commit_id: "@".into(),
    });
    revset_checkout.extensions_mut().insert(scope.clone());
    assert_eq!(
        h.svc.checkout(revset_checkout).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    let mut ok_checkout = Request::new(CheckoutRequest {
        project_id: project,
        repo_id: String::new(),
        from_tree_id: String::new(),
        to_commit_id: base_id,
    });
    ok_checkout.extensions_mut().insert(scope);
    assert!(h.svc.checkout(ok_checkout).await.is_ok());
}

/// Commit-scoped reads as the auth layer delivers them (an enabled layer, the commit-scoped
/// identity and its verified scope): the scope reaches the authorization decision, so the scoped
/// commit checks out and its tree reads. The same identity without its scope is refused, but by
/// the handler's `extract_commit_scope` before authorization runs; the guard in `authorize.rs`
/// that refuses a commit-scoped caller with no scope is pinned in `auth/tests.rs`, not here.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_scoped_checkout_carries_its_scope_into_authorization() {
    use crate::auth::{CommitTokenAuthority, CommitTokenScope};
    use jj_server_common::v1::ReadTreeRequest;

    let store = Arc::new(CompositeStore::in_memory());
    let h = harness(store.clone());
    let project = unique("proj-scoped");
    let repo = unique("repo-scoped");
    let opened = h.open(&project, &repo, "").await;
    let committed = h
        .run(
            &opened.workspace_id,
            0,
            vec![act(action::Action::Commit(CommitAction {
                message: "scoped commit".into(),
                paths: vec![],
            }))],
        )
        .await;
    let commit_id = committed.created_commit_id;
    let enabled = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store, crate::auth::AuthLayerMode::Enabled),
        ServerMetrics::new(),
        WorkspacesConfig::default(),
    );
    let authority =
        CommitTokenAuthority::from_secret(b"0123456789abcdef0123456789abcdef", 600).unwrap();
    let (token, _) = authority
        .mint(&project, &commit_id, None, None, Some(300), "jj-build")
        .unwrap();
    let scope = CommitTokenScope::from(&authority.verify(&token).unwrap());
    let identity = TestIdentity {
        subject: "jj-build".into(),
        is_worker_for_actor: true,
        kind: CallerKind::CommitScoped,
        ..TestIdentity::default()
    }
    .build();
    let checkout = |with_scope: bool| {
        let mut request = Request::new(CheckoutRequest {
            project_id: project.clone(),
            repo_id: String::new(),
            from_tree_id: String::new(),
            to_commit_id: commit_id.clone(),
        });
        request.extensions_mut().insert(identity.clone());
        if with_scope {
            request.extensions_mut().insert(scope.clone());
        }
        request
    };
    let tree_id = enabled
        .checkout(checkout(true))
        .await
        .unwrap()
        .into_inner()
        .tree_id;
    assert_eq!(
        enabled.checkout(checkout(false)).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    let read_tree = |with_scope: bool| {
        let mut request = Request::new(ReadTreeRequest {
            project_id: project.clone(),
            tree_id: tree_id.clone(),
            path: None,
        });
        request.extensions_mut().insert(identity.clone());
        if with_scope {
            request.extensions_mut().insert(scope.clone());
        }
        request
    };
    enabled.read_tree(read_tree(true)).await.unwrap();
    assert_eq!(
        enabled
            .read_tree(read_tree(false))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_workspace_and_unseeded_workspace_table_sync_and_backend_status_mapping() {
    use super::engine::backend_status;
    use crate::store::StoreError;

    // 1. Verify backend_status maps typed StoreError and BackendError variants to exact codes.
    assert_eq!(
        backend_status("ctx", StoreError::DeadlineExceeded("slow".into())).code(),
        Code::DeadlineExceeded
    );
    assert_eq!(
        backend_status("ctx", StoreError::Unavailable("down".into())).code(),
        Code::Unavailable
    );
    assert_eq!(
        backend_status("ctx", StoreError::ResourceExhausted("full".into())).code(),
        Code::ResourceExhausted
    );
    assert_eq!(
        backend_status(
            "ctx",
            jj_lib::backend::BackendError::Unsupported("bad parent".into())
        )
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        backend_status(
            "ctx",
            jj_lib::backend::BackendError::ObjectNotFound {
                object_type: "commit".into(),
                hash: "00".into(),
                source: Some("missing".into()),
            }
        )
        .code(),
        Code::NotFound
    );

    // 2. Two workspaces on the same repo: w2 advances the repo head, then w1 commits;
    // Workspaces[w1] must advance rather than failing CAS against w2's op_id.
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-2ws");
    let repo = unique("repo-2ws");
    h.store.register_project(&project, None).await.unwrap();

    let w1 = h
        .svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            name: "w1".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    let w2 = h
        .svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project,
            repo_id: repo.clone(),
            name: "w2".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();

    // w2 commits (advancing repo head past w1's stored row op_id).
    h.run(
        &w2.workspace_id,
        0,
        vec![act(action::Action::Commit(CommitAction {
            message: "w2 commit".into(),
            paths: vec![],
        }))],
    )
    .await;

    // Now w1 commits; its Workspaces table row must advance to the new op_id.
    let w1_res = h
        .run(
            &w1.workspace_id,
            0,
            vec![act(action::Action::Commit(CommitAction {
                message: "w1 commit".into(),
                paths: vec![],
            }))],
        )
        .await;
    let persisted_w1 = h
        .store
        .get_workspace(&repo, "w1")
        .await
        .unwrap()
        .expect("w1 row exists");
    assert_eq!(hex::encode(&persisted_w1.operation_id), w1_res.operation_id);

    // 3. Unseeded workspace row (deleted from Workspaces table, still in View): committing
    // re-inserts the Workspaces row cleanly.
    assert!(h.store.delete_workspace(&repo, "w1").await.unwrap());
    let w1_res2 = h
        .run(
            &w1.workspace_id,
            0,
            vec![act(action::Action::Commit(CommitAction {
                message: "w1 after unseed".into(),
                paths: vec![],
            }))],
        )
        .await;
    let recreated_w1 = h
        .store
        .get_workspace(&repo, "w1")
        .await
        .unwrap()
        .expect("unseeded w1 row must be recreated");
    assert_eq!(
        hex::encode(&recreated_w1.operation_id),
        w1_res2.operation_id
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rebase_rejects_cycles_and_root_in_multi_parent_insert_before() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-rebase");
    let repo = unique("repo-rebase");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    // Linear chain: root() -> A -> B -> C, plus side commit D on root().
    let a = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Commit(CommitAction {
                message: "A".into(),
                paths: vec![],
            }))],
        )
        .await
        .created_commit_id;
    let b = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Commit(CommitAction {
                message: "B".into(),
                paths: vec![],
            }))],
        )
        .await
        .created_commit_id;
    let c = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Commit(CommitAction {
                message: "C".into(),
                paths: vec![],
            }))],
        )
        .await
        .created_commit_id;
    let d = h
        .run(
            &ws,
            0,
            vec![act(action::Action::New(NewAction {
                parent_revisions: vec!["root()".into()],
                message: "D".into(),
                no_edit: true,
            }))],
        )
        .await
        .created_commit_id;

    // 1. insert_after=[C] + insert_before=[A] would create A -> ... -> C -> D -> A cycle.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Rebase(RebaseAction {
                revisions: vec![d.clone()],
                insert_after: vec![c.clone()],
                insert_before: vec![a.clone()],
                ..Default::default()
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // 2. Multi-target insert_after=[A, B] where A -> B puts B in both new_parents and new_children.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Rebase(RebaseAction {
                revisions: vec![d.clone()],
                insert_after: vec![a.clone(), b.clone()],
                ..Default::default()
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // 3. Multi-target insert_before=[A, B] where A -> B puts A in both new_parents and new_children.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Rebase(RebaseAction {
                revisions: vec![d.clone()],
                insert_before: vec![a.clone(), b.clone()],
                ..Default::default()
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // 4. Multi-target insert_before=[A, C] derives new_parents=[root(), B], which combines root()
    // with another parent and must be rejected.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws,
            min_seq: 0,
            actions: vec![act(action::Action::Rebase(RebaseAction {
                revisions: vec![d],
                insert_before: vec![a, c],
                ..Default::default()
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workspace_table_cas_prevents_backward_overwrite_and_closed_resurrection() {
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo::Repo as _;

    use super::engine::{RepoContext, run_jj_blocking};
    use super::sync_workspace_table_best_effort;

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-cas");
    let repo = unique("repo-cas");
    let ws_open = h.open(&project, &repo, "").await;
    let op1_bytes = hex::decode(&ws_open.operation_id).unwrap();

    // Advance twice: op1 -> op2 -> op3.
    let r2 = h
        .run(
            &ws_open.workspace_id,
            0,
            vec![act(action::Action::Commit(CommitAction {
                message: "op2".into(),
                paths: vec![],
            }))],
        )
        .await;
    let op2_bytes = hex::decode(&r2.operation_id).unwrap();
    let r3 = h
        .run(
            &ws_open.workspace_id,
            0,
            vec![act(action::Action::Commit(CommitAction {
                message: "op3".into(),
                paths: vec![],
            }))],
        )
        .await;
    let op3_bytes = hex::decode(&r3.operation_id).unwrap();

    let ctx = RepoContext::for_test(
        h.store.clone(),
        project.clone(),
        repo.clone(),
        None,
        Arc::new(super::engine::RepoCache::new(0)),
        crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        ServerMetrics::new(),
    );

    // Load op2 and op3 Operation/Commit snapshots via jj_lib.
    let (op2_bytes_c, op3_bytes_c, ctx_c) = (op2_bytes.clone(), op3_bytes.clone(), ctx.clone());
    let (store_c, project_c, repo_c) = (h.store.clone(), project.clone(), repo.clone());
    run_jj_blocking(move || async move {
        let head_repo = ctx_c.load_at_single_head().await?;
        let op3 = head_repo.operation().clone();
        assert_eq!(op3.id().as_bytes(), op3_bytes_c.as_slice());
        let op2 = op3.parents().await.unwrap().pop().unwrap();
        assert_eq!(op2.id().as_bytes(), op2_bytes_c.as_slice());

        let ws_name = jj_lib::ref_name::WorkspaceName::new("main");
        let wc3_id = head_repo.view().get_wc_commit_id(ws_name).unwrap().clone();
        let wc3 = head_repo.store().get_commit_async(&wc3_id).await.unwrap();
        let wc2_id = op2
            .view()
            .await
            .unwrap()
            .get_wc_commit_id(ws_name)
            .unwrap()
            .clone();
        let wc2 = head_repo.store().get_commit_async(&wc2_id).await.unwrap();

        // 1. Stale replica finishing op2 after op3 already updated Workspaces must NOT overwrite
        // op3 backwards (neither when pre_publish had op1 nor when pre_publish was None).
        sync_workspace_table_best_effort(&ctx_c, "main", &op2, &wc2, Some(&op1_bytes)).await;
        let row = store_c
            .get_workspace(&repo_c, "main")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.operation_id, op3_bytes_c, "must not regress op3 -> op2");

        sync_workspace_table_best_effort(&ctx_c, "main", &op2, &wc2, None).await;
        let row = store_c
            .get_workspace(&repo_c, "main")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            row.operation_id, op3_bytes_c,
            "insert-if-absent must not overwrite existing newer row"
        );

        // 2. Legitimate catch-up: row is at op2 (strict ancestor of op3), caller had stale
        // pre_publish=op1 -> CAS conflict re-reads op2, verifies strict ancestor, advances to op3.
        let mut stale_row = row.clone();
        stale_row.operation_id = op2_bytes_c.clone();
        stale_row.commit_id = wc2.id().as_bytes().to_vec();
        store_c
            .put_workspace_cas_for_project(&project_c, &stale_row, Some(&op3_bytes_c), None)
            .await
            .unwrap();
        sync_workspace_table_best_effort(&ctx_c, "main", &op3, &wc3, Some(&op1_bytes)).await;
        let row = store_c
            .get_workspace(&repo_c, "main")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            row.operation_id, op3_bytes_c,
            "strict-ancestor CAS retry must advance op2 -> op3"
        );

        // 3. Concurrent CloseWorkspace deletes the row after pre_publish observed op2 -> stale
        // post-publish sync must NOT resurrect the deleted row.
        assert!(store_c.delete_workspace(&repo_c, "main").await.unwrap());
        sync_workspace_table_best_effort(&ctx_c, "main", &op3, &wc3, Some(&op2_bytes_c)).await;
        assert!(
            store_c
                .get_workspace(&repo_c, "main")
                .await
                .unwrap()
                .is_none(),
            "closed workspace must not be resurrected by stale post-publish sync"
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_diff_bounds_revisions_and_enforces_byte_cap_incrementally() {
    use jj_lib::backend::TreeValue;
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo::Repo as _;
    use jj_lib::repo_path::RepoPath;

    use super::engine::{RepoContext, run_jj_blocking};

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-diffcap");
    let repo = unique("repo-diffcap");
    let opened = h.open(&project, &repo, "").await;

    // Seed several commits with large file diffs directly through jj_lib so Query("diff", ["-r", ...])
    // has substantial unified diff output to cap.
    let ctx = RepoContext::for_test(
        h.store.clone(),
        project.clone(),
        repo.clone(),
        None,
        Arc::new(super::engine::RepoCache::new(0)),
        crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        ServerMetrics::new(),
    );
    let seeded_commits = run_jj_blocking(move || async move {
        let mut loaded = ctx.load_at_single_head().await?;
        let mut tx = loaded.start_transaction();
        let store = tx.repo().store().clone();
        let ws_name = jj_lib::ref_name::WorkspaceName::new("main");
        let mut parent_id = tx.repo().view().get_wc_commit_id(ws_name).unwrap().clone();
        let mut ids = Vec::new();
        for idx in 0..8usize {
            let path = format!("file_{idx}.txt");
            let repo_path = RepoPath::from_internal_string(&path).unwrap();
            let payload: Vec<u8> = (0..120)
                .map(|line| format!("commit {idx} line {line:03} padding-bytes-0123456789\n"))
                .collect::<String>()
                .into_bytes();
            let file_id = store
                .write_file(repo_path, &mut payload.as_slice())
                .await
                .unwrap();
            let mut builder = MergedTreeBuilder::new(MergedTree::resolved(
                store.clone(),
                store.empty_tree_id().clone(),
            ));
            builder.set_or_remove(
                repo_path.to_owned(),
                Some(TreeValue::File {
                    id: file_id,
                    executable: false,
                    copy_id: jj_lib::backend::CopyId::placeholder(),
                }),
            );
            let tree = builder.write_tree().await.unwrap();
            let commit = tx
                .repo_mut()
                .new_commit(vec![parent_id], tree)
                .set_description(format!("big commit {idx}"))
                .write()
                .await
                .unwrap();
            parent_id = commit.id().clone();
            ids.push(parent_id.hex());
        }
        let tip = tx
            .repo()
            .store()
            .get_commit_async(&parent_id)
            .await
            .unwrap();
        tx.repo_mut().edit(ws_name.to_owned(), &tip).await.unwrap();
        loaded = tx.commit("seed large commits").await.unwrap();
        assert!(!loaded.op_id().as_bytes().is_empty());
        Ok(ids)
    })
    .await
    .unwrap();

    // Small byte cap must stop early, return valid UTF-8 <= max_bytes, set truncated=true, and
    // avoid resolving/rendering all 8 commits.
    let capped = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: opened.workspace_id.clone(),
            min_seq: 0,
            command: "diff".into(),
            args: vec!["-r".into(), "all()".into()],
            max_bytes: 512,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(capped.truncated, "expected diff output to be truncated");
    assert!(capped.output.len() <= 512, "len={}", capped.output.len());
    assert!(
        capped.resolved_commit_ids.len() < seeded_commits.len(),
        "incremental cap should stop before iterating all {} commits (visited {})",
        seeded_commits.len(),
        capped.resolved_commit_ids.len()
    );

    // Log -p with small max_bytes also stops early and caps output cleanly.
    let log_capped = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: opened.workspace_id,
            min_seq: 0,
            command: "log".into(),
            args: vec!["-p".into(), "-r".into(), "all()".into()],
            max_bytes: 512,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(log_capped.truncated);
    assert!(log_capped.output.len() <= 512);
    assert!(log_capped.resolved_commit_ids.len() < seeded_commits.len());
}

#[test]
fn backend_status_redacts_io_errors_and_maps_edit_and_root_errors() {
    use super::engine::backend_status;
    use crate::store::StoreError;

    // Raw io::Error containing host paths must be logged server-side and redacted on the wire.
    let io_err = std::io::Error::new(
        std::io::ErrorKind::PermissionDenied,
        "cannot open /var/lib/secret-host-dir/index/segments",
    );
    let status = backend_status("create workspace index directory", io_err);
    assert_eq!(status.code(), Code::Internal);
    assert_eq!(status.message(), "internal server error");
    assert!(!status.message().contains("/var/lib/secret-host-dir"));

    // StoreError::Backend is delegated to StoreError's From impl (sanitized/redacted).
    let store_status = backend_status(
        "load commit",
        StoreError::Backend("SQLSTATE 42P01 /etc/secret.conf".into()),
    );
    assert_eq!(store_status.code(), Code::Internal);
    assert!(!store_status.message().contains("SQLSTATE"));
    assert!(!store_status.message().contains("/etc/secret.conf"));

    // RewriteRootCommit and EditCommitError variants map accurately.
    assert_eq!(
        backend_status("set wc", jj_lib::repo::RewriteRootCommit).code(),
        Code::InvalidArgument
    );
    assert_eq!(
        backend_status(
            "edit commit",
            jj_lib::repo::EditCommitError::RewriteRootCommit(jj_lib::repo::RewriteRootCommit)
        )
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        backend_status(
            "edit commit",
            jj_lib::repo::EditCommitError::BackendError(jj_lib::backend::BackendError::Other(
                Box::new(StoreError::Unavailable("spanny down".into()))
            ))
        )
        .code(),
        Code::Unavailable
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admin_delete_repository_does_not_leak_foreign_project_id_and_enforces_auth_first() {
    use crate::auth::ProjectAccessPolicy;

    let store = Arc::new(CompositeStore::in_memory());
    store
        .register_repo_in_project("repo-secret", Some("proj-secret"), None)
        .await
        .unwrap();
    store.register_project("proj-allowed", None).await.unwrap();

    let policy = ProjectAccessPolicy::parse("proj-allowed=ns/sa-allowed").unwrap();
    let authorizer =
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled)
            .with_project_access_policy(Some(Arc::new(policy)))
            .with_actor_repo_suffix_enforcement(true);
    let svc = JjServerWorkspacesService::new(
        authorizer,
        ServerMetrics::new(),
        WorkspacesConfig::default(),
    );
    let admin = svc.admin_service(memory_info());

    // K8s SA authorized only on `proj-allowed` calling DeleteRepository with a forbidden
    // `project_id="proj-other"` on `repo-secret` must get PermissionDenied mentioning only
    // `proj-other` and NEVER leaking `proj-secret`.
    let sa_identity = TestIdentity {
        subject: "system:serviceaccount:ns:sa-allowed".into(),
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: false,
        kind: CallerKind::K8sServiceAccount,
        ..TestIdentity::default()
    }
    .build();
    let mut req = Request::new(DeleteRepositoryRequest {
        project_id: "proj-other".into(),
        repo_id: "repo-secret".into(),
    });
    req.extensions_mut().insert(sa_identity);
    let err = admin.delete_repository(req).await.unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    assert!(
        !err.message().contains("proj-secret"),
        "error leaked foreign project_id: {}",
        err.message()
    );

    // OIDC actor attempting to delete another actor's repo must be rejected by
    // ensure_repo_write_authorized before any lookup.
    let actor_identity = TestIdentity {
        subject: "actor/ns/alice".into(),
        actor_uid: Some("uid-alice".into()),
        actor_name: Some("alice".into()),
        atespace: Some("ns".into()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
        ..TestIdentity::default()
    }
    .build();
    let mut actor_req = Request::new(DeleteRepositoryRequest {
        project_id: String::new(),
        repo_id: "repo-secret".into(),
    });
    actor_req.extensions_mut().insert(actor_identity);
    let err = admin.delete_repository(actor_req).await.unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    assert!(!err.message().contains("proj-secret"));
    assert!(
        store
            .ensure_repo_registered("repo-secret", "verify repo kept")
            .await
            .is_ok()
    );
}

/// A confined ServiceAccount can repeat `CloseWorkspace` after its repository is gone, and is
/// still refused a repository it may not read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_confined_service_account_can_repeat_close_workspace() {
    let store = Arc::new(CompositeStore::in_memory());
    store
        .register_repo_in_project("repo-secret", Some("proj-secret"), None)
        .await
        .unwrap();
    let policy = crate::auth::ProjectAccessPolicy::parse("proj-a=ns/sa").unwrap();
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store, crate::auth::AuthLayerMode::Disabled)
            .with_project_access_policy(Some(Arc::new(policy))),
        ServerMetrics::new(),
        WorkspacesConfig::default(),
    );
    let close = |workspace_id: &str| {
        let mut request = Request::new(CloseWorkspaceRequest {
            workspace_id: workspace_id.into(),
        });
        request.extensions_mut().insert(
            TestIdentity {
                subject: "system:serviceaccount:ns:sa".into(),
                kind: CallerKind::K8sServiceAccount,
                ..TestIdentity::default()
            }
            .build(),
        );
        svc.close_workspace(request)
    };
    assert!(!close("repo-gone/ws").await.unwrap().into_inner().closed);
    let refused = close("repo-secret/ws").await.unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied, "{refused:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quarantine_runs_after_auth_and_rechecks_inside_load_at_single_head() {
    use super::engine::RepoContext;
    use crate::reconcile_op_heads::{ReconcileKillSwitch, ReconcileRepoMode};

    let store = Arc::new(CompositeStore::in_memory());
    let ks = ReconcileKillSwitch::try_from_repo_lists(Vec::<&str>::new(), ["app_ns_bob"]).unwrap();
    let metrics = ServerMetrics::new();
    let authorizer =
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled)
            .with_actor_repo_suffix_enforcement(true);
    let svc = JjServerWorkspacesService::new(
        authorizer,
        metrics.clone(),
        WorkspacesConfig {
            kill_switch: ks.clone(),
            ..WorkspacesConfig::default()
        },
    );
    store
        .register_repo_in_project("app_ns_bob", Some("proj-q"), None)
        .await
        .unwrap();

    // Unauthorized actor targeting quarantined repo must get PermissionDenied (NOT
    // FailedPrecondition) and must NOT increment the quarantine metric.
    let alice = TestIdentity {
        subject: "actor/ns/alice".into(),
        actor_uid: Some("uid-alice".into()),
        actor_name: Some("alice".into()),
        atespace: Some("ns".into()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
        ..TestIdentity::default()
    }
    .build();
    let mut open_req = Request::new(OpenWorkspaceRequest {
        project_id: "proj-q".into(),
        repo_id: "app_ns_bob".into(),
        name: "default".into(),
        base_commit_id: String::new(),
    });
    open_req.extensions_mut().insert(alice.clone());
    assert_eq!(
        svc.open_workspace(open_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    let mut ra_req = Request::new(RunActionsRequest {
        workspace_id: "app_ns_bob/default".into(),
        min_seq: 0,
        actions: vec![],
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    });
    ra_req.extensions_mut().insert(alice.clone());
    assert_eq!(
        svc.run_actions(ra_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    let mut close_req = Request::new(CloseWorkspaceRequest {
        workspace_id: "app_ns_bob/default".into(),
    });
    close_req.extensions_mut().insert(alice.clone());
    assert_eq!(
        svc.close_workspace(close_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    let mut query_req = Request::new(QueryRequest {
        workspace_id: "app_ns_bob/default".into(),
        command: "status".into(),
        args: vec![],
        min_seq: 0,
        max_bytes: 0,
        inline_changes: vec![ChangeEntry {
            path: "a.txt".into(),
            kind: ChangeKind::File as i32,
            content: b"x".to_vec(),
            ..Default::default()
        }],
        expected_wc_commit_id: String::new(),
    });
    query_req.extensions_mut().insert(alice);
    assert_eq!(
        svc.query(query_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    assert_eq!(metrics.snapshot().reconcile_kill_switch_quarantine_total, 0);

    // Authorized owner hitting quarantined repo gets FailedPrecondition and increments metric.
    let bob = TestIdentity {
        subject: "actor/ns/bob".into(),
        actor_uid: Some("uid-bob".into()),
        actor_name: Some("bob".into()),
        atespace: Some("ns".into()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
        ..TestIdentity::default()
    }
    .build();
    let mut bob_open = Request::new(OpenWorkspaceRequest {
        project_id: "proj-q".into(),
        repo_id: "app_ns_bob".into(),
        name: "default".into(),
        base_commit_id: String::new(),
    });
    bob_open.extensions_mut().insert(bob);
    assert_eq!(
        svc.open_workspace(bob_open).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    assert_eq!(metrics.snapshot().reconcile_kill_switch_quarantine_total, 1);

    // RepoContext::load_at_single_head must also enforce quarantine BEFORE the single-head fast
    // path and record the metric (e.g., if quarantine is toggled on dynamically).
    let ctx = RepoContext::for_test(
        store.clone(),
        "proj-q".into(),
        "app_ns_bob".into(),
        None,
        Arc::new(super::engine::RepoCache::new(0)),
        ks.clone(),
        metrics.clone(),
    );
    assert_eq!(ks.mode_for("app_ns_bob"), ReconcileRepoMode::Quarantine);
    let err = ctx.load_at_single_head().await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(metrics.snapshot().reconcile_kill_switch_quarantine_total, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn validation_rejects_control_chars_bad_merge_bookmark_and_invalid_checkout_repo_id() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-val");
    let repo = unique("repo-val");
    let opened = h.open(&project, &repo, "").await;

    // Blank / control-char workspace names rejected.
    for bad_ws in ["   ", "foo\nbar", "foo\0bar"] {
        let err = h
            .svc
            .open_workspace(Request::new(OpenWorkspaceRequest {
                project_id: project.clone(),
                repo_id: repo.clone(),
                name: bad_ws.into(),
                base_commit_id: String::new(),
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument, "ws={bad_ws:?}");
    }

    // MergeAction rejects invalid bookmark names (control chars / > 256 bytes / whitespace-only).
    let long_bm = "b".repeat(257);
    for bad_bm in ["   ", "main\n", "bad\0name", long_bm.as_str()] {
        let err = h
            .svc
            .run_actions(Request::new(RunActionsRequest {
                workspace_id: opened.workspace_id.clone(),
                min_seq: 0,
                actions: vec![act(action::Action::Merge(MergeAction {
                    parent_revisions: vec!["@".into()],
                    message: "m".into(),
                    bookmark_name: bad_bm.into(),
                }))],
                inline_changes: vec![],
                expected_wc_commit_id: String::new(),
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument, "bm={bad_bm:?}");
    }

    // Full-hex Checkout rejects malformed non-empty repo_id.
    let err = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project,
            repo_id: "../bad".into(),
            from_tree_id: String::new(),
            to_commit_id: opened.wc_commit_id,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_scoped_token_rejected_on_query_and_admin_get_stats_and_get_server_info() {
    use crate::auth::{CommitTokenAuthority, CommitTokenScope};

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let admin = h.svc.admin_service(memory_info());
    let project = unique("proj-cs-reject");
    let repo = unique("repo-cs-reject");
    let opened = h.open(&project, &repo, "").await;

    let authority =
        CommitTokenAuthority::from_secret(b"0123456789abcdef0123456789abcdef", 600).unwrap();
    let (tok, _) = authority
        .mint(&project, &opened.wc_commit_id, None, None, Some(300), "bot")
        .unwrap();
    let scope = CommitTokenScope::from(&authority.verify(&tok).unwrap());
    let commit_identity = TestIdentity {
        subject: "bot".into(),
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: true,
        kind: CallerKind::CommitScoped,
        ..TestIdentity::default()
    }
    .build();

    // Query rejects both CommitTokenScope and CallerKind::CommitScoped.
    let mut q_scope = Request::new(QueryRequest {
        workspace_id: opened.workspace_id.clone(),
        min_seq: 0,
        command: "status".into(),
        args: vec![],
        max_bytes: 0,
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    });
    q_scope.extensions_mut().insert(scope.clone());
    assert_eq!(
        h.svc.query(q_scope).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    let mut q_ident = Request::new(QueryRequest {
        workspace_id: opened.workspace_id,
        min_seq: 0,
        command: "status".into(),
        args: vec![],
        max_bytes: 0,
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    });
    q_ident.extensions_mut().insert(commit_identity.clone());
    assert_eq!(
        h.svc.query(q_ident).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    // Admin.GetStats rejects both CommitTokenScope and CallerKind::CommitScoped.
    let mut s_scope = Request::new(GetStatsRequest::default());
    s_scope.extensions_mut().insert(scope.clone());
    assert_eq!(
        admin.get_stats(s_scope).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    let mut s_ident = Request::new(GetStatsRequest::default());
    s_ident.extensions_mut().insert(commit_identity.clone());
    assert_eq!(
        admin.get_stats(s_ident).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    // So does Admin.GetServerInfo.
    let mut i_scope = Request::new(GetServerInfoRequest::default());
    i_scope.extensions_mut().insert(scope);
    assert_eq!(
        admin.get_server_info(i_scope).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    let mut i_ident = Request::new(GetServerInfoRequest::default());
    i_ident.extensions_mut().insert(commit_identity);
    assert_eq!(
        admin.get_server_info(i_ident).await.unwrap_err().code(),
        Code::PermissionDenied
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_actions_rejects_unknown_and_closed_workspaces() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-unknown-ws");
    let repo = unique("repo-unknown-ws");
    let opened = h.open(&project, &repo, "").await;

    // Unknown workspace in an existing repo returns NOT_FOUND and does not create a row.
    let unknown_ws = format!("{repo}/never-opened");
    for actions in [
        vec![],
        vec![act(action::Action::Commit(CommitAction {
            message: "should fail".into(),
            paths: vec![],
        }))],
    ] {
        let err = h
            .svc
            .run_actions(Request::new(RunActionsRequest {
                workspace_id: unknown_ws.clone(),
                min_seq: 0,
                actions,
                inline_changes: vec![],
                expected_wc_commit_id: String::new(),
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
    }
    assert!(
        h.store
            .get_workspace(&repo, "never-opened")
            .await
            .unwrap()
            .is_none()
    );

    // Closed workspace returns NOT_FOUND and is not resurrected.
    let closed = h
        .svc
        .close_workspace(Request::new(CloseWorkspaceRequest {
            workspace_id: opened.workspace_id.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(closed.closed);

    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: opened.workspace_id,
            min_seq: 0,
            actions: vec![act(action::Action::Describe(DescribeAction {
                revision: "@".into(),
                message: "resurrect".into(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    assert!(
        h.store
            .get_workspace(&repo, "main")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merge_action_refuses_backwards_or_sideways_bookmark_move() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-merge-ff");
    let repo = unique("repo-merge-ff");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    let a = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Commit(CommitAction {
                message: "A".into(),
                paths: vec![],
            }))],
        )
        .await
        .created_commit_id;
    let b = h
        .run(
            &ws,
            0,
            vec![act(action::Action::New(NewAction {
                parent_revisions: vec![a.clone()],
                message: "B".into(),
                no_edit: true,
            }))],
        )
        .await
        .created_commit_id;
    let c = h
        .run(
            &ws,
            0,
            vec![act(action::Action::New(NewAction {
                parent_revisions: vec![a.clone()],
                message: "C".into(),
                no_edit: true,
            }))],
        )
        .await
        .created_commit_id;

    // Point `main` at B.
    h.run(
        &ws,
        0,
        vec![act(action::Action::BookmarkSet(BookmarkSetAction {
            name: "main".into(),
            revision: b.clone(),
            allow_backwards: false,
        }))],
    )
    .await;

    // Sideways merge (parents [A, C] do not include B) must fail with FAILED_PRECONDITION.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![a.clone(), c.clone()],
                message: "sideways".into(),
                bookmark_name: "main".into(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);

    // Backwards merge onto [A] must also fail with FAILED_PRECONDITION.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![a],
                message: "backwards".into(),
                bookmark_name: "main".into(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);

    // Bookmark `main` must still point to B.
    let show = h.query(&ws, 0, "show", &["main", "--no-patch"]).await;
    assert_eq!(field(&show, "Commit ID:"), b);

    // True fast-forward merge including B succeeds.
    let merged = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![b, c],
                message: "ff merge".into(),
                bookmark_name: "main".into(),
            }))],
        )
        .await;
    let show = h.query(&ws, 0, "show", &["main", "--no-patch"]).await;
    assert_eq!(field(&show, "Commit ID:"), merged.created_commit_id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn conflicted_root_tree_returns_empty_tree_id_in_open_and_checkout() {
    use jj_lib::backend::TreeValue;
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo::Repo as _;
    use jj_lib::repo_path::RepoPath;

    use super::engine::{RepoContext, run_jj_blocking};

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-conflict-tree");
    let repo = unique("repo-conflict-tree");
    let opened = h.open(&project, &repo, "").await;

    let ctx = RepoContext::for_test(
        h.store.clone(),
        project.clone(),
        repo.clone(),
        None,
        Arc::new(super::engine::RepoCache::new(0)),
        crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        ServerMetrics::new(),
    );
    let (left_id, right_id) = run_jj_blocking(move || async move {
        let loaded = ctx.load_at_single_head().await?;
        let mut tx = loaded.start_transaction();
        let store = tx.repo().store().clone();
        let root_id = store.root_commit_id().clone();
        let path = RepoPath::from_internal_string("conflict.txt").unwrap();

        let mut make_side = async |content: &[u8], msg: &str| {
            let file_id = store.write_file(path, &mut &content[..]).await.unwrap();
            let mut builder = MergedTreeBuilder::new(MergedTree::resolved(
                store.clone(),
                store.empty_tree_id().clone(),
            ));
            builder.set_or_remove(
                path.to_owned(),
                Some(TreeValue::File {
                    id: file_id,
                    executable: false,
                    copy_id: jj_lib::backend::CopyId::placeholder(),
                }),
            );
            let tree = builder.write_tree().await.unwrap();
            tx.repo_mut()
                .new_commit(vec![root_id.clone()], tree)
                .set_description(msg)
                .write()
                .await
                .unwrap()
                .id()
                .hex()
        };
        let left = make_side(b"left content\n", "left").await;
        let right = make_side(b"right content\n", "right").await;
        tx.commit("seed conflicting sides").await.unwrap();
        Ok((left, right))
    })
    .await
    .unwrap();

    let merged = h
        .run(
            &opened.workspace_id,
            0,
            vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![left_id, right_id],
                message: "conflicted merge".into(),
                bookmark_name: String::new(),
            }))],
        )
        .await;
    assert_eq!(merged.conflicted_paths, vec!["conflict.txt"]);

    // Checkout of the conflicted commit must return an empty tree_id (NOT EMPTY_TREE_ID_HEX).
    let co = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project.clone(),
            to_commit_id: merged.created_commit_id.clone(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(co.tree_id, "");
    assert_eq!(co.changes.len(), 1);

    // OpenWorkspace seated on the conflicted commit must also return an empty tree_id.
    let opened_conflicted = h
        .svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project,
            repo_id: repo,
            name: "conflicted-ws".into(),
            base_commit_id: merged.created_commit_id,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(opened_conflicted.tree_id, "");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn diff_trees_to_changes_enforces_byte_and_entry_caps() {
    use jj_lib::backend::TreeValue;
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo::Repo as _;
    use jj_lib::repo_path::RepoPath;

    use super::engine::{RepoContext, run_jj_blocking};
    use super::snapshot::diff_trees_to_changes;

    let store = Arc::new(CompositeStore::in_memory());
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig {
            max_message_bytes: 256,
            ..WorkspacesConfig::default()
        },
    );
    let project = unique("proj-cap");
    let repo = unique("repo-cap");
    svc.open_workspace(Request::new(OpenWorkspaceRequest {
        project_id: project.clone(),
        repo_id: repo.clone(),
        name: "main".into(),
        base_commit_id: String::new(),
    }))
    .await
    .unwrap();

    let ctx = RepoContext::for_test(
        store.clone(),
        project.clone(),
        repo.clone(),
        None,
        Arc::new(super::engine::RepoCache::new(0)),
        crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        ServerMetrics::new(),
    );
    let commit_id = run_jj_blocking(move || async move {
        let loaded = ctx.load_at_single_head().await?;
        let mut tx = loaded.start_transaction();
        let jj_store = tx.repo().store().clone();
        let mut builder = MergedTreeBuilder::new(MergedTree::resolved(
            jj_store.clone(),
            jj_store.empty_tree_id().clone(),
        ));
        for name in ["a.bin", "b.bin"] {
            let p = RepoPath::from_internal_string(name).unwrap();
            let payload = vec![b'x'; 200];
            let fid = jj_store
                .write_file(p, &mut payload.as_slice())
                .await
                .unwrap();
            builder.set_or_remove(
                p.to_owned(),
                Some(TreeValue::File {
                    id: fid,
                    executable: false,
                    copy_id: jj_lib::backend::CopyId::placeholder(),
                }),
            );
        }
        let tree = builder.write_tree().await.unwrap();
        let empty = MergedTree::resolved(jj_store.clone(), jj_store.empty_tree_id().clone());

        // Entry-count cap exceeded fails fast with ResourceExhausted.
        let entry_err = diff_trees_to_changes(&jj_store, &empty, &tree, 10_000, 1)
            .await
            .unwrap_err();
        assert_eq!(entry_err.code(), Code::ResourceExhausted);

        // Byte cap exceeded (400 bytes > 256) fails fast with ResourceExhausted.
        let byte_err = diff_trees_to_changes(&jj_store, &empty, &tree, 256, 100)
            .await
            .unwrap_err();
        assert_eq!(byte_err.code(), Code::ResourceExhausted);

        // Within both caps succeeds.
        let ok = diff_trees_to_changes(&jj_store, &empty, &tree, 1024, 2)
            .await
            .unwrap();
        assert_eq!(ok.len(), 2);

        let c = tx
            .repo_mut()
            .new_commit(vec![jj_store.root_commit_id().clone()], tree)
            .set_description("two files")
            .write()
            .await
            .unwrap();
        let hex = c.id().hex();
        tx.commit("seed capped files").await.unwrap();
        Ok(hex)
    })
    .await
    .unwrap();

    // Checkout RPC using service's max_message_bytes=256 fails fast with ResourceExhausted.
    let err = svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project,
            to_commit_id: commit_id,
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_scope_tree_auth_fast_paths_root_trees_and_caps_subtree_walk() {
    use jj_lib::backend::TreeValue;
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo::Repo as _;
    use jj_lib::repo_path::RepoPath;

    use super::collect_reachable_trees_capped;
    use super::engine::{RepoContext, run_jj_blocking};
    use crate::auth::{CommitTokenAuthority, CommitTokenScope};

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-scope-tree");
    let repo = unique("repo-scope-tree");
    h.open(&project, &repo, "").await;

    let ctx = RepoContext::for_test(
        h.store.clone(),
        project.clone(),
        repo.clone(),
        None,
        Arc::new(super::engine::RepoCache::new(0)),
        crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        ServerMetrics::new(),
    );
    let (commit_hex, root_tree_hex, sub_tree_hex, unrelated_tree_hex) =
        run_jj_blocking(move || async move {
            let loaded = ctx.load_at_single_head().await?;
            let mut tx = loaded.start_transaction();
            let jj_store = tx.repo().store().clone();
            let mut builder = MergedTreeBuilder::new(MergedTree::resolved(
                jj_store.clone(),
                jj_store.empty_tree_id().clone(),
            ));
            for rel in ["d1/a.txt", "d2/b.txt", "d3/c.txt"] {
                let p = RepoPath::from_internal_string(rel).unwrap();
                let fid = jj_store.write_file(p, &mut &b"hi"[..]).await.unwrap();
                builder.set_or_remove(
                    p.to_owned(),
                    Some(TreeValue::File {
                        id: fid,
                        executable: false,
                        copy_id: jj_lib::backend::CopyId::placeholder(),
                    }),
                );
            }
            let tree = builder.write_tree().await.unwrap();
            let root_tid = tree.tree_ids().as_resolved().unwrap().clone();
            let c = tx
                .repo_mut()
                .new_commit(vec![jj_store.root_commit_id().clone()], tree)
                .set_description("nested dirs")
                .write()
                .await
                .unwrap();

            // Build an unrelated tree not reachable from `c`.
            let mut other_builder = MergedTreeBuilder::new(MergedTree::resolved(
                jj_store.clone(),
                jj_store.empty_tree_id().clone(),
            ));
            let op = RepoPath::from_internal_string("secret.txt").unwrap();
            let ofid = jj_store.write_file(op, &mut &b"secret"[..]).await.unwrap();
            other_builder.set_or_remove(
                op.to_owned(),
                Some(TreeValue::File {
                    id: ofid,
                    executable: false,
                    copy_id: jj_lib::backend::CopyId::placeholder(),
                }),
            );
            let other_tree = other_builder.write_tree().await.unwrap();
            let other_tid = other_tree.tree_ids().as_resolved().unwrap().clone();

            // Pick a child subtree ID from root_tid.
            let entries = ctx
                .raw_store_for_test()
                .get_tree(ctx.project_id(), root_tid.as_bytes())
                .await
                .unwrap();
            let sub_tid = entries
                .into_iter()
                .find_map(|e| match e.value.and_then(|v| v.value) {
                    Some(jj_server_common::backend::tree_value::Value::TreeId(id)) => Some(id),
                    _ => None,
                })
                .expect("expected at least one nested subtree");

            tx.commit("seed nested trees").await.unwrap();
            Ok((
                c.id().hex(),
                root_tid.hex(),
                hex::encode(sub_tid),
                other_tid.hex(),
            ))
        })
        .await
        .unwrap();

    // Capped tree walk rejects wide tree BEFORE inserting beyond max_trees.
    let err = collect_reachable_trees_capped(
        &crate::auth::ProjectObjects::for_test(Arc::clone(&h.store), &project),
        &project,
        vec![hex::decode(&root_tree_hex).unwrap()],
        3,
    )
    .await
    .err()
    .expect("3 subtrees + root + empty exceeds max_trees=3");
    assert_eq!(err.code(), Code::ResourceExhausted);

    let authority =
        CommitTokenAuthority::from_secret(b"0123456789abcdef0123456789abcdef", 600).unwrap();
    let (tok, _) = authority
        .mint(&project, &commit_hex, None, None, Some(300), "bot")
        .unwrap();
    let scope = CommitTokenScope::from(&authority.verify(&tok).unwrap());

    // Fast path: root tree of `commit_hex` succeeds without populating commit_scope_cache.
    let mut root_req = Request::new(CheckoutRequest {
        project_id: project.clone(),
        repo_id: String::new(),
        from_tree_id: root_tree_hex,
        to_commit_id: commit_hex.clone(),
    });
    root_req.extensions_mut().insert(scope.clone());
    assert!(h.svc.checkout(root_req).await.is_ok());
    assert!(
        h.svc.inner.commit_scope_cache.lock().unwrap().is_empty(),
        "root-tree fast path must avoid full subtree walk"
    );

    // Nested subtree falls back to walk and is authorized.
    let mut sub_req = Request::new(CheckoutRequest {
        project_id: project.clone(),
        repo_id: String::new(),
        from_tree_id: sub_tree_hex,
        to_commit_id: commit_hex.clone(),
    });
    sub_req.extensions_mut().insert(scope.clone());
    assert!(h.svc.checkout(sub_req).await.is_ok());

    // Unrelated tree is rejected with PermissionDenied.
    let mut bad_req = Request::new(CheckoutRequest {
        project_id: project,
        repo_id: String::new(),
        from_tree_id: unrelated_tree_hex,
        to_commit_id: commit_hex,
    });
    bad_req.extensions_mut().insert(scope);
    assert_eq!(
        h.svc.checkout(bad_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );
}

#[test]
fn build_path_matcher_rejects_empty_root_and_validates_after_dot() {
    use jj_lib::repo_path::RepoPath;

    use super::revset_eval::build_path_matcher;

    for bad in [
        vec!["".to_string()],
        vec!["/".to_string()],
        vec!["///".to_string()],
        vec![".".to_string(), "../bad".to_string()],
        vec!["./".to_string(), "".to_string()],
        vec![".".to_string(), "/etc".to_string()],
        vec![".".to_string(), ".jj/store".to_string()],
    ] {
        let err = build_path_matcher(&bad).expect_err("must fail");
        assert_eq!(err.code(), Code::InvalidArgument, "paths={bad:?}");
    }

    for good in [
        vec![".".to_string()],
        vec!["./".to_string()],
        vec![".".to_string(), "src/".to_string()],
    ] {
        let matcher = build_path_matcher(&good).expect("must succeed");
        assert!(matcher.matches(RepoPath::from_internal_string("any/file.rs").unwrap()));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_log_template_caps_length_and_bounds_expansion() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-tmpl");
    let repo = unique("repo-tmpl");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    let big_desc = "D".repeat(4096);
    h.run(
        &ws,
        0,
        vec![act(action::Action::Commit(CommitAction {
            message: big_desc,
            paths: vec![],
        }))],
    )
    .await;

    // Template longer than 4 KiB is rejected with INVALID_ARGUMENT.
    let oversized = "x".repeat(4097);
    let err = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            command: "log".into(),
            args: vec!["-T".into(), oversized],
            max_bytes: 0,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // Repeating `description` many times with small max_bytes streams bounded output and truncates.
    let repeated = "description ".repeat(100);
    let resp = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws,
            min_seq: 0,
            command: "log".into(),
            args: vec!["-r".into(), "@-".into(), "-T".into(), repeated],
            max_bytes: 256,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(resp.truncated);
    assert!(resp.output.len() <= 256);
    assert!(resp.output.starts_with("DDDD"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_workspace_checks_repo_ownership_before_quarantine_and_hides_bound_project() {
    use crate::auth::ProjectAccessPolicy;
    use crate::reconcile_op_heads::ReconcileKillSwitch;

    let store = Arc::new(CompositeStore::in_memory());
    store
        .register_repo_in_project("repo-secret", Some("proj-secret"), None)
        .await
        .unwrap();
    store.register_project("proj-allowed", None).await.unwrap();

    let policy = ProjectAccessPolicy::parse("proj-allowed=ns/sa-allowed").unwrap();
    let authorizer =
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled)
            .with_project_access_policy(Some(Arc::new(policy)));
    let ks = ReconcileKillSwitch::try_from_repo_lists(Vec::<&str>::new(), ["repo-secret"]).unwrap();
    let metrics = ServerMetrics::new();
    let svc = JjServerWorkspacesService::new(
        authorizer,
        metrics.clone(),
        WorkspacesConfig {
            kill_switch: ks,
            ..WorkspacesConfig::default()
        },
    );

    // SA authorized only on `proj-allowed` targeting quarantined `repo-secret` in `proj-secret`
    // must get PermissionDenied before quarantine is checked, with zero quarantine metric bumps
    // and no `proj-secret` leak.
    let sa_identity = TestIdentity {
        subject: "system:serviceaccount:ns:sa-allowed".into(),
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: false,
        kind: CallerKind::K8sServiceAccount,
        ..TestIdentity::default()
    }
    .build();
    let mut sa_req = Request::new(OpenWorkspaceRequest {
        project_id: "proj-allowed".into(),
        repo_id: "repo-secret".into(),
        name: "default".into(),
        base_commit_id: String::new(),
    });
    sa_req.extensions_mut().insert(sa_identity);
    let err = svc.open_workspace(sa_req).await.unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    assert!(!err.message().contains("proj-secret"), "{}", err.message());
    assert_eq!(metrics.snapshot().reconcile_kill_switch_quarantine_total, 0);

    // Unscoped caller passing wrong project_id gets FailedPrecondition BEFORE quarantine and
    // without echoing `proj-secret`.
    let err = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: "proj-allowed".into(),
            repo_id: "repo-secret".into(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(!err.message().contains("proj-secret"), "{}", err.message());
    assert_eq!(metrics.snapshot().reconcile_kill_switch_quarantine_total, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn small_hardening_fixes_regressions() {
    use jj_lib::backend::TreeValue;
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;
    use jj_lib::repo::Repo as _;
    use jj_lib::repo_path::RepoPath;
    use jj_server_common::v1::SquashAction;

    use super::engine::{RepoContext, author_for_identity, run_jj_blocking};

    let store = Arc::new(CompositeStore::in_memory());

    // 1. author_for_identity sanitizes <, >, \r, \n.
    let dirty = TestIdentity {
        subject: "alice<evil>\r\n".into(),
        actor_uid: None,
        actor_name: Some("act<or>\n".into()),
        atespace: Some("ns\r>".into()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
        ..TestIdentity::default()
    }
    .build();
    let (name, email) = author_for_identity(Some(&dirty));
    assert_eq!(name, "actor");
    assert_eq!(email, "actor@ns.actors.jj-server.local");
    let dirty_user = TestIdentity {
        subject: "<>\r\n".into(),
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: false,
        kind: CallerKind::OidcUser,
        ..TestIdentity::default()
    }
    .build();
    let (uname, uemail) = author_for_identity(Some(&dirty_user));
    assert_eq!(uname, "jj-server");
    assert_eq!(uemail, "jj-server@users.jj-server.local");

    // 3. RunActions caps actions.len() at 256, Query rejects max_bytes < 0.
    let h = harness(store);
    let project = unique("proj-small");
    let repo = unique("repo-small");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    let too_many: Vec<Action> = (0..257)
        .map(|_| act(action::Action::New(NewAction::default())))
        .collect();
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: too_many,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let err = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            command: "status".into(),
            args: vec![],
            max_bytes: -1,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // 4. Squash of an empty described source commit preserves its description when abandoned.
    h.run(
        &ws,
        0,
        vec![act(action::Action::Commit(CommitAction {
            message: "dest desc".into(),
            paths: vec![],
        }))],
    )
    .await;
    h.run(
        &ws,
        0,
        vec![
            act(action::Action::Describe(DescribeAction {
                revision: "@".into(),
                message: "empty source desc".into(),
            })),
            act(action::Action::Squash(SquashAction {
                sources: vec!["@".into()],
                destination: "@-".into(),
                message: String::new(),
                keep_emptied: false,
                paths: vec![],
            })),
        ],
    )
    .await;
    let show = h.query(&ws, 0, "show", &["@-", "--no-patch"]).await;
    assert!(show.contains("dest desc"), "{show}");
    assert!(show.contains("empty source desc"), "{show}");

    // 5. DiffFormatMode::Stat guards binary blobs with `| Bin`.
    let ctx = RepoContext::for_test(
        h.store.clone(),
        project,
        repo,
        None,
        Arc::new(super::engine::RepoCache::new(0)),
        crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        ServerMetrics::new(),
    );
    let bin_commit = run_jj_blocking(move || async move {
        let loaded = ctx.load_at_single_head().await?;
        let mut tx = loaded.start_transaction();
        let jj_store = tx.repo().store().clone();
        let p = RepoPath::from_internal_string("image.bin").unwrap();
        let binary: &[u8] = &[0x00, 0x01, 0x02, 0xff, 0x00, b'A'];
        let fid = jj_store.write_file(p, &mut &binary[..]).await.unwrap();
        let mut builder = MergedTreeBuilder::new(MergedTree::resolved(
            jj_store.clone(),
            jj_store.empty_tree_id().clone(),
        ));
        builder.set_or_remove(
            p.to_owned(),
            Some(TreeValue::File {
                id: fid,
                executable: false,
                copy_id: jj_lib::backend::CopyId::placeholder(),
            }),
        );
        let tree = builder.write_tree().await.unwrap();
        let c = tx
            .repo_mut()
            .new_commit(vec![jj_store.root_commit_id().clone()], tree)
            .set_description("add binary")
            .write()
            .await
            .unwrap();
        let hex = jj_lib::object_id::ObjectId::hex(c.id());
        tx.commit("seed binary").await.unwrap();
        Ok(hex)
    })
    .await
    .unwrap();
    let stat = h
        .query(&ws, 0, "diff", &["-r", &bin_commit, "--stat"])
        .await;
    assert!(stat.contains("image.bin | Bin"), "{stat}");
}

struct CountingBlobStore {
    inner: Arc<MemoryBlobStore>,
    read_ids: Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
}

impl CountingBlobStore {
    fn new() -> (Self, Arc<std::sync::Mutex<Vec<Vec<u8>>>>) {
        let read_ids = Arc::new(std::sync::Mutex::new(Vec::new()));
        (
            Self {
                inner: Arc::new(MemoryBlobStore::new()),
                read_ids: read_ids.clone(),
            },
            read_ids,
        )
    }
}

#[async_trait::async_trait]
impl BlobStore for CountingBlobStore {
    fn location_id(&self) -> &str {
        self.inner.location_id()
    }

    async fn put_blob(&self, blob_id: &[u8], data: bytes::Bytes) -> crate::store::StoreResult<()> {
        self.inner.put_blob(blob_id, data).await
    }

    async fn get_blob(&self, blob_id: &[u8]) -> crate::store::StoreResult<Option<bytes::Bytes>> {
        self.read_ids.lock().unwrap().push(blob_id.to_vec());
        self.inner.get_blob(blob_id).await
    }

    async fn get_blob_range(
        &self,
        blob_id: &[u8],
        offset: u64,
        length: Option<u64>,
    ) -> crate::store::StoreResult<Option<bytes::Bytes>> {
        self.read_ids.lock().unwrap().push(blob_id.to_vec());
        self.inner.get_blob_range(blob_id, offset, length).await
    }

    async fn get_blob_range_with_record(
        &self,
        record: &crate::store::BlobRecord,
        offset: u64,
        length: Option<u64>,
    ) -> crate::store::StoreResult<Option<bytes::Bytes>> {
        self.read_ids.lock().unwrap().push(record.blob_id.clone());
        self.inner
            .get_blob_range_with_record(record, offset, length)
            .await
    }

    async fn get_blob_range_stream(
        self: Arc<Self>,
        record: crate::store::BlobRecord,
        offset: u64,
        length: Option<u64>,
    ) -> crate::store::StoreResult<
        Option<tokio::sync::mpsc::Receiver<crate::store::StoreResult<bytes::Bytes>>>,
    > {
        self.read_ids.lock().unwrap().push(record.blob_id.clone());
        self.inner
            .clone()
            .get_blob_range_stream(record, offset, length)
            .await
    }
}

struct CountingCommitLookupMeta {
    inner: crate::store::MemoryMetadataStore,
    commit_lookups: Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
    prefix_lookups: Arc<std::sync::atomic::AtomicUsize>,
    fail_repo_project_lookup: Arc<std::sync::atomic::AtomicBool>,
    cas_conflicts_remaining: Arc<std::sync::atomic::AtomicUsize>,
}

impl CountingCommitLookupMeta {
    fn new() -> (Self, Arc<std::sync::Mutex<Vec<Vec<u8>>>>) {
        let (meta, commit_lookups, _) = Self::new_with_prefix_counter();
        (meta, commit_lookups)
    }

    fn new_with_prefix_counter() -> (
        Self,
        Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let (meta, commit_lookups, prefix_lookups, _, _) = Self::new_with_controls();
        (meta, commit_lookups, prefix_lookups)
    }

    #[allow(clippy::type_complexity)]
    fn new_with_controls() -> (
        Self,
        Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
        Arc<std::sync::atomic::AtomicUsize>,
        Arc<std::sync::atomic::AtomicBool>,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let commit_lookups = Arc::new(std::sync::Mutex::new(Vec::new()));
        let prefix_lookups = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fail_repo_project_lookup = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let cas_conflicts_remaining = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        (
            Self {
                inner: crate::store::MemoryMetadataStore::new(),
                commit_lookups: commit_lookups.clone(),
                prefix_lookups: prefix_lookups.clone(),
                fail_repo_project_lookup: fail_repo_project_lookup.clone(),
                cas_conflicts_remaining: cas_conflicts_remaining.clone(),
            },
            commit_lookups,
            prefix_lookups,
            fail_repo_project_lookup,
            cas_conflicts_remaining,
        )
    }
}

#[async_trait::async_trait]
impl MetadataStore for CountingCommitLookupMeta {
    fn backend_name(&self) -> &'static str {
        "counting_memory"
    }
    async fn ping(&self) -> crate::store::StoreResult<()> {
        self.inner.ping().await
    }
    async fn register_project(&self, p: &str, n: Option<&str>) -> crate::store::StoreResult<()> {
        self.inner.register_project(p, n).await
    }
    async fn is_project_registered(&self, p: &str) -> crate::store::StoreResult<bool> {
        self.inner.is_project_registered(p).await
    }
    async fn get_repo_project_id(&self, r: &str) -> crate::store::StoreResult<Option<String>> {
        if self
            .fail_repo_project_lookup
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(crate::store::StoreError::Unavailable(
                "simulated repo project lookup failure".to_string(),
            ));
        }
        self.inner.get_repo_project_id(r).await
    }
    async fn get_repo_project_and_op_heads(
        &self,
        r: &str,
    ) -> crate::store::StoreResult<(String, Vec<crate::store::OpId>)> {
        self.inner.get_repo_project_and_op_heads(r).await
    }
    async fn register_repo_in_project(
        &self,
        r: &str,
        p: &str,
        n: Option<&str>,
    ) -> crate::store::StoreResult<String> {
        self.inner.register_repo_in_project(r, p, n).await
    }
    async fn delete_repository(
        &self,
        r: &str,
        ep: Option<&str>,
    ) -> crate::store::StoreResult<bool> {
        self.inner.delete_repository(r, ep).await
    }
    async fn get_commit(
        &self,
        p: &str,
        cid: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::backend::Commit>> {
        self.commit_lookups.lock().unwrap().push(cid.to_vec());
        self.inner.get_commit(p, cid).await
    }
    async fn get_commit_generation(
        &self,
        p: &str,
        cid: &[u8],
    ) -> crate::store::StoreResult<Option<u64>> {
        self.inner.get_commit_generation(p, cid).await
    }
    async fn put_commit(
        &self,
        p: &str,
        cid: &[u8],
        c: &jj_server_common::backend::Commit,
        g: u64,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_commit(p, cid, c, g).await
    }
    async fn list_commit_ids(
        &self,
        p: &str,
        after: Option<&[u8]>,
        limit: usize,
    ) -> crate::store::StoreResult<Vec<crate::store::CommitId>> {
        self.inner.list_commit_ids(p, after, limit).await
    }
    async fn current_commit_watermark(&self, p: &str) -> crate::store::StoreResult<Vec<u8>> {
        self.inner.current_commit_watermark(p).await
    }
    async fn list_commit_ids_since(
        &self,
        p: &str,
        since: &[u8],
        limit: usize,
    ) -> crate::store::StoreResult<(Vec<crate::store::CommitId>, Vec<u8>, bool)> {
        self.inner.list_commit_ids_since(p, since, limit).await
    }
    async fn resolve_commit_id_prefix(
        &self,
        p: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::CommitId>> {
        self.prefix_lookups
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.resolve_commit_id_prefix(p, min_id, max_id).await
    }
    async fn get_tree(
        &self,
        p: &str,
        tid: &[u8],
    ) -> crate::store::StoreResult<Option<Vec<jj_server_common::backend::TreeEntry>>> {
        self.inner.get_tree(p, tid).await
    }
    async fn put_tree(
        &self,
        p: &str,
        tid: &[u8],
        e: &[jj_server_common::backend::TreeEntry],
    ) -> crate::store::StoreResult<()> {
        self.inner.put_tree(p, tid, e).await
    }
    async fn find_existing_trees(
        &self,
        p: &str,
        tids: &[Vec<u8>],
    ) -> crate::store::StoreResult<std::collections::HashSet<Vec<u8>>> {
        self.inner.find_existing_trees(p, tids).await
    }
    async fn get_symlink(&self, p: &str, sid: &[u8]) -> crate::store::StoreResult<Option<String>> {
        self.inner.get_symlink(p, sid).await
    }
    async fn put_symlink(&self, p: &str, sid: &[u8], t: &str) -> crate::store::StoreResult<()> {
        self.inner.put_symlink(p, sid, t).await
    }
    async fn find_existing_symlinks(
        &self,
        p: &str,
        sids: &[Vec<u8>],
    ) -> crate::store::StoreResult<std::collections::HashSet<Vec<u8>>> {
        self.inner.find_existing_symlinks(p, sids).await
    }
    async fn get_blob_record(
        &self,
        p: &str,
        bid: &[u8],
    ) -> crate::store::StoreResult<Option<crate::store::BlobRecord>> {
        self.inner.get_blob_record(p, bid).await
    }
    async fn get_blob_sizes_batch(
        &self,
        p: &str,
        bids: &[Vec<u8>],
    ) -> crate::store::StoreResult<std::collections::HashMap<Vec<u8>, u64>> {
        self.inner.get_blob_sizes_batch(p, bids).await
    }
    async fn get_global_blob_record(
        &self,
        bid: &[u8],
    ) -> crate::store::StoreResult<Option<crate::store::BlobRecord>> {
        self.inner.get_global_blob_record(bid).await
    }
    async fn put_blob_record(
        &self,
        p: &str,
        rec: &crate::store::BlobRecord,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_blob_record(p, rec).await
    }
    async fn add_blob_replica_location(
        &self,
        bid: &[u8],
        loc: &str,
    ) -> crate::store::StoreResult<()> {
        self.inner.add_blob_replica_location(bid, loc).await
    }
    async fn get_operation(
        &self,
        r: &str,
        oid: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::op_store::Operation>> {
        self.inner.get_operation(r, oid).await
    }
    async fn get_operation_for_project(
        &self,
        r: &str,
        ep: &str,
        oid: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::op_store::Operation>> {
        self.inner.get_operation_for_project(r, ep, oid).await
    }
    async fn put_operation(
        &self,
        r: &str,
        oid: &[u8],
        op: &jj_server_common::op_store::Operation,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_operation(r, oid, op).await
    }
    async fn put_operation_for_project(
        &self,
        r: &str,
        ep: &str,
        oid: &[u8],
        op: &jj_server_common::op_store::Operation,
        req_deps: bool,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_operation_for_project(r, ep, oid, op, req_deps)
            .await
    }
    async fn resolve_operation_id_prefix(
        &self,
        r: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .resolve_operation_id_prefix(r, min_id, max_id)
            .await
    }
    async fn resolve_operation_id_prefix_for_project(
        &self,
        r: &str,
        ep: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .resolve_operation_id_prefix_for_project(r, ep, min_id, max_id)
            .await
    }
    async fn get_view(
        &self,
        r: &str,
        vid: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::op_store::View>> {
        self.inner.get_view(r, vid).await
    }
    async fn get_view_for_project(
        &self,
        r: &str,
        ep: &str,
        vid: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::op_store::View>> {
        self.inner.get_view_for_project(r, ep, vid).await
    }
    async fn has_view_for_project(
        &self,
        r: &str,
        ep: &str,
        vid: &[u8],
    ) -> crate::store::StoreResult<bool> {
        self.inner.has_view_for_project(r, ep, vid).await
    }
    async fn put_view(
        &self,
        r: &str,
        vid: &[u8],
        v: &jj_server_common::op_store::View,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_view(r, vid, v).await
    }
    async fn put_view_for_project(
        &self,
        r: &str,
        ep: &str,
        vid: &[u8],
        v: &jj_server_common::op_store::View,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_view_for_project(r, ep, vid, v).await
    }
    async fn get_op_heads(
        &self,
        r: &str,
    ) -> crate::store::StoreResult<Option<Vec<crate::store::OpId>>> {
        self.inner.get_op_heads(r).await
    }
    async fn update_op_heads(
        &self,
        r: &str,
        old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> crate::store::StoreResult<crate::store::HeadsUpdate> {
        self.inner.update_op_heads(r, old_ids, new_id).await
    }
    async fn update_op_heads_for_project(
        &self,
        r: &str,
        ep: &str,
        old_ids: &[Vec<u8>],
        new_id: &[u8],
        req_op: bool,
    ) -> crate::store::StoreResult<crate::store::HeadsUpdate> {
        self.inner
            .update_op_heads_for_project(r, ep, old_ids, new_id, req_op)
            .await
    }
    async fn publish_operation_atomic(
        &self,
        r: &str,
        vid: &[u8],
        v: &jj_server_common::op_store::View,
        oid: &[u8],
        op: &jj_server_common::op_store::Operation,
        old_ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<crate::store::HeadsUpdate> {
        self.inner
            .publish_operation_atomic(r, vid, v, oid, op, old_ids)
            .await
    }
    async fn publish_operation_for_project(
        &self,
        r: &str,
        ep: &str,
        vid: &[u8],
        v: &jj_server_common::op_store::View,
        oid: &[u8],
        op: &jj_server_common::op_store::Operation,
        old_ids: &[Vec<u8>],
        req_deps: bool,
    ) -> crate::store::StoreResult<crate::store::HeadsUpdate> {
        self.inner
            .publish_operation_for_project(r, ep, vid, v, oid, op, old_ids, req_deps)
            .await
    }
    async fn compare_and_swap_op_heads(
        &self,
        r: &str,
        expected: &[Vec<u8>],
        new_id: &[u8],
    ) -> crate::store::StoreResult<()> {
        self.inner
            .compare_and_swap_op_heads(r, expected, new_id)
            .await
    }
    async fn update_op_heads_cas_for_project(
        &self,
        r: &str,
        ep: &str,
        expected: &[Vec<u8>],
        new_id: &[u8],
        req_op: bool,
    ) -> crate::store::StoreResult<()> {
        let mut remaining = self
            .cas_conflicts_remaining
            .load(std::sync::atomic::Ordering::SeqCst);
        while let Some(next) = remaining.checked_sub(1) {
            match self.cas_conflicts_remaining.compare_exchange_weak(
                remaining,
                next,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            ) {
                Ok(_) => {
                    return Err(crate::store::StoreError::CasConflict(
                        "simulated divergent merge CAS conflict".to_string(),
                    ));
                }
                Err(actual) => remaining = actual,
            }
        }
        self.inner
            .update_op_heads_cas_for_project(r, ep, expected, new_id, req_op)
            .await
    }
    async fn get_workspace(
        &self,
        r: &str,
        ws: &str,
    ) -> crate::store::StoreResult<Option<jj_server_common::workspace::WorkspaceState>> {
        self.inner.get_workspace(r, ws).await
    }
    async fn get_repo_project_and_workspace(
        &self,
        r: &str,
        ws: &str,
    ) -> crate::store::StoreResult<
        Option<(String, Option<jj_server_common::workspace::WorkspaceState>)>,
    > {
        self.inner.get_repo_project_and_workspace(r, ws).await
    }
    async fn put_workspace_cas(
        &self,
        ws: &jj_server_common::workspace::WorkspaceState,
        exp: Option<&[u8]>,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_workspace_cas(ws, exp).await
    }
    async fn put_workspace_cas_for_project(
        &self,
        ep: &str,
        ws: &jj_server_common::workspace::WorkspaceState,
        exp: Option<&[u8]>,
        req_op: bool,
        receipt: Option<&crate::store::RequestReceipt>,
    ) -> crate::store::StoreResult<crate::store::Receipted<()>> {
        self.inner
            .put_workspace_cas_for_project(ep, ws, exp, req_op, receipt)
            .await
    }
    async fn list_workspaces(
        &self,
        r: &str,
    ) -> crate::store::StoreResult<Vec<jj_server_common::workspace::WorkspaceState>> {
        self.inner.list_workspaces(r).await
    }
    async fn list_workspaces_page_for_project(
        &self,
        r: &str,
        ep: &str,
        after: Option<&str>,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> crate::store::StoreResult<(Vec<jj_server_common::workspace::WorkspaceState>, bool)> {
        self.inner
            .list_workspaces_page_for_project(r, ep, after, limit, max_bytes)
            .await
    }
    async fn delete_workspace(&self, r: &str, ws: &str) -> crate::store::StoreResult<bool> {
        self.inner.delete_workspace(r, ws).await
    }
    async fn delete_workspace_for_project(
        &self,
        r: &str,
        ep: &str,
        ws: &str,
        receipt: Option<&crate::store::RequestReceipt>,
    ) -> crate::store::StoreResult<crate::store::Receipted<bool>> {
        self.inner
            .delete_workspace_for_project(r, ep, ws, receipt)
            .await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshot_diff_rejects_oversized_file_and_conflict_without_reading_blobs() {
    use jj_lib::backend::TreeValue;
    use jj_lib::merge::Merge;
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;
    use jj_lib::repo::Repo as _;
    use jj_lib::repo_path::RepoPath;

    use super::engine::{RepoContext, run_jj_blocking};
    use super::snapshot::diff_trees_to_changes;
    use crate::store::{CompositeStoreConfig, MemoryMetadataStore};

    let (blobs, read_ids) = CountingBlobStore::new();
    let store = Arc::new(CompositeStore::with_config(
        Arc::new(MemoryMetadataStore::new()),
        Arc::new(blobs),
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            ..Default::default()
        },
    ));
    let h = harness(store.clone());
    let project = unique("proj-snap-size");
    let repo = unique("repo-snap-size");
    h.open(&project, &repo, "").await;

    let ctx = RepoContext::for_test(
        store.clone(),
        project,
        repo,
        None,
        Arc::new(super::engine::RepoCache::new(0)),
        crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        ServerMetrics::new(),
    );
    let read_ids_worker = read_ids.clone();
    run_jj_blocking(move || async move {
        let loaded = ctx.load_at_single_head().await?;
        let jj_store = loaded.store().clone();
        let empty = MergedTree::resolved(jj_store.clone(), jj_store.empty_tree_id().clone());
        let p = RepoPath::from_internal_string("big.txt").unwrap();

        let make_tree = |content: Vec<u8>| {
            let jj_store = jj_store.clone();
            async move {
                let fid = jj_store
                    .write_file(p, &mut content.as_slice())
                    .await
                    .unwrap();
                let mut builder = MergedTreeBuilder::new(MergedTree::resolved(
                    jj_store.clone(),
                    jj_store.empty_tree_id().clone(),
                ));
                builder.set_or_remove(
                    p.to_owned(),
                    Some(TreeValue::File {
                        id: fid,
                        executable: false,
                        copy_id: jj_lib::backend::CopyId::placeholder(),
                    }),
                );
                builder.write_tree().await.unwrap()
            }
        };

        let oversized_left = make_tree(vec![b'A'; 500]).await;
        let oversized_right = make_tree(vec![b'B'; 500]).await;
        let conflict_tree = MergedTree::new(
            jj_store.clone(),
            Merge::from_vec(vec![
                oversized_left.tree_ids().as_resolved().unwrap().clone(),
                jj_store.empty_tree_id().clone(),
                oversized_right.tree_ids().as_resolved().unwrap().clone(),
            ]),
            jj_lib::conflict_labels::ConflictLabels::unlabeled(),
        );

        // Oversized single file must fail fast via metadata size check with ZERO blob reads.
        read_ids_worker.lock().unwrap().clear();
        let err = diff_trees_to_changes(&jj_store, &empty, &oversized_left, 256, 100)
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
        assert!(
            read_ids_worker.lock().unwrap().is_empty(),
            "oversized file must be rejected before reading BlobStore"
        );

        // Oversized FileConflict must fail fast via metadata size check with ZERO blob reads.
        read_ids_worker.lock().unwrap().clear();
        let err = diff_trees_to_changes(&jj_store, &empty, &conflict_tree, 256, 100)
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
        assert!(
            read_ids_worker.lock().unwrap().is_empty(),
            "oversized FileConflict must be rejected before reading BlobStore"
        );

        // Conflict whose individual sides fit under max_bytes but whose materialized output
        // exceeds max_bytes also fails with ResourceExhausted.
        let med_left = make_tree(vec![b'L'; 180]).await;
        let med_right = make_tree(vec![b'R'; 180]).await;
        let med_conflict = MergedTree::new(
            jj_store.clone(),
            Merge::from_vec(vec![
                med_left.tree_ids().as_resolved().unwrap().clone(),
                jj_store.empty_tree_id().clone(),
                med_right.tree_ids().as_resolved().unwrap().clone(),
            ]),
            jj_lib::conflict_labels::ConflictLabels::unlabeled(),
        );
        let err = diff_trees_to_changes(&jj_store, &empty, &med_conflict, 256, 100)
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);

        // Small FileConflict within budget materializes with conflict markers.
        let small_left = make_tree(b"left\n".to_vec()).await;
        let small_right = make_tree(b"right\n".to_vec()).await;
        let small_conflict = MergedTree::new(
            jj_store.clone(),
            Merge::from_vec(vec![
                small_left.tree_ids().as_resolved().unwrap().clone(),
                jj_store.empty_tree_id().clone(),
                small_right.tree_ids().as_resolved().unwrap().clone(),
            ]),
            jj_lib::conflict_labels::ConflictLabels::unlabeled(),
        );
        let ok = diff_trees_to_changes(&jj_store, &empty, &small_conflict, 512, 100)
            .await
            .unwrap();
        assert_eq!(ok.len(), 1);
        let text = String::from_utf8_lossy(&ok[0].content);
        assert!(text.contains("<<<<<<<"), "{text}");
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_diff_caps_oversized_files_and_cumulative_input_bytes_without_reading_excess_blobs() {
    use jj_lib::backend::TreeValue;
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::ref_name::WorkspaceName;
    use jj_lib::repo::Repo as _;
    use jj_lib::repo_path::RepoPath;

    use super::engine::{RepoContext, run_jj_blocking};
    use super::query::{DiffInputBudget, ParsedQuery};
    use crate::store::{CompositeStoreConfig, MemoryMetadataStore};

    let (blobs, read_ids) = CountingBlobStore::new();
    let store = Arc::new(CompositeStore::with_config(
        Arc::new(MemoryMetadataStore::new()),
        Arc::new(blobs),
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            ..Default::default()
        },
    ));
    let h = harness(store.clone());
    let project = unique("proj-qdiff-cap");
    let repo = unique("repo-qdiff-cap");
    h.open(&project, &repo, "").await;

    let ctx = RepoContext::for_test(
        store.clone(),
        project,
        repo,
        None,
        Arc::new(super::engine::RepoCache::new(0)),
        crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        ServerMetrics::new(),
    );
    let read_ids_worker = read_ids.clone();
    run_jj_blocking(move || async move {
        let loaded = ctx.load_at_single_head().await?;
        let mut tx = loaded.start_transaction();
        let jj_store = tx.repo().store().clone();
        let ws_name = WorkspaceName::new("main");
        let root_id = jj_store.root_commit_id().clone();

        let write_files = |entries: &[(&str, Vec<u8>)]| {
            let jj_store = jj_store.clone();
            let owned: Vec<(String, Vec<u8>)> = entries
                .iter()
                .map(|(k, v)| ((*k).to_string(), v.clone()))
                .collect();
            async move {
                let mut builder = MergedTreeBuilder::new(MergedTree::resolved(
                    jj_store.clone(),
                    jj_store.empty_tree_id().clone(),
                ));
                let mut fids = std::collections::HashMap::new();
                for (name, data) in owned {
                    let p = RepoPath::from_internal_string(&name).unwrap().to_owned();
                    let fid = jj_store.write_file(&p, &mut data.as_slice()).await.unwrap();
                    fids.insert(name, fid.as_bytes().to_vec());
                    builder.set_or_remove(
                        p,
                        Some(TreeValue::File {
                            id: fid,
                            executable: false,
                            copy_id: jj_lib::backend::CopyId::placeholder(),
                        }),
                    );
                }
                (builder.write_tree().await.unwrap(), fids)
            }
        };

        let (t1, fids1) = write_files(&[
            ("a_small.txt", format!("{}\n", "a".repeat(99)).into_bytes()),
            ("b_huge.txt", format!("{}\n", "B".repeat(599)).into_bytes()),
            ("c_small.txt", format!("{}\n", "c".repeat(99)).into_bytes()),
        ])
        .await;
        let c1 = tx
            .repo_mut()
            .new_commit(vec![root_id], t1)
            .set_description("commit 1")
            .write()
            .await
            .unwrap();
        let (t2, fids2) = write_files(&[
            ("d_small.txt", format!("{}\n", "d".repeat(99)).into_bytes()),
            ("e_small.txt", format!("{}\n", "e".repeat(99)).into_bytes()),
        ])
        .await;
        let c2 = tx
            .repo_mut()
            .new_commit(vec![c1.id().clone()], t2)
            .set_description("commit 2")
            .write()
            .await
            .unwrap();
        let published = tx.commit("seed diff cap commits").await.unwrap();
        let wc_id = published.view().get_wc_commit_id(ws_name).unwrap().clone();
        let wc = published.store().get_commit_async(&wc_id).await.unwrap();

        let huge_fid = &fids1["b_huge.txt"];
        let d_fid = &fids2["d_small.txt"];
        let e_fid = &fids2["e_small.txt"];

        // 1. Per-side cap (256 bytes) skips `b_huge.txt` without reading its blob in both
        // GitUnified and Stat modes, while still diffing `a_small.txt` and `c_small.txt`.
        for (extra_args, expected_marker) in [
            (vec!["-r".into(), c1.id().hex()], "File too large to diff"),
            (
                vec!["-r".into(), c1.id().hex(), "--stat".into()],
                "b_huge.txt | (too large to diff)",
            ),
        ] {
            read_ids_worker.lock().unwrap().clear();
            let parsed = ParsedQuery::parse("diff", &extra_args, 65_536)?;
            let res = parsed
                .execute_with_diff_budget(
                    published.as_ref(),
                    ws_name,
                    &wc,
                    DiffInputBudget::new(256, 250),
                )
                .await?;
            assert!(
                !res.truncated,
                "single oversized file should not exhaust total budget"
            );
            assert!(res.output.contains("a_small.txt"), "{}", res.output);
            assert!(res.output.contains(expected_marker), "{}", res.output);
            assert!(res.output.contains("c_small.txt"), "{}", res.output);
            let reads = read_ids_worker.lock().unwrap().clone();
            assert!(
                !reads.contains(huge_fid),
                "oversized blob must never be read from BlobStore"
            );
        }

        // 2. Cumulative per-RPC input budget (250 bytes) across multiple commits stops before
        // reading `d_small.txt` / `e_small.txt` and marks `truncated = true` in both modes.
        let range = format!("{}|{}", c1.id().hex(), c2.id().hex());
        for extra_args in [
            vec!["-r".into(), range.clone()],
            vec!["-r".into(), range, "--stat".into()],
        ] {
            read_ids_worker.lock().unwrap().clear();
            let parsed = ParsedQuery::parse("diff", &extra_args, 65_536)?;
            let res = parsed
                .execute_with_diff_budget(
                    published.as_ref(),
                    ws_name,
                    &wc,
                    DiffInputBudget::new(256, 250),
                )
                .await?;
            assert!(
                res.truncated,
                "cumulative input cap must set truncated=true"
            );
            assert!(
                res.output.contains("input byte limit exceeded"),
                "{}",
                res.output
            );
            let reads = read_ids_worker.lock().unwrap().clone();
            assert!(!reads.contains(huge_fid), "huge blob must never be read");
            assert!(
                !reads.contains(d_fid) && !reads.contains(e_fid),
                "blobs past cumulative diff-input budget must never be read"
            );
        }

        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn foreign_commit_scan_caps_candidates_and_query_skips_non_revset_args() {
    use super::revset_eval::MAX_FOREIGN_COMMIT_CANDIDATES;

    let (meta, lookups) = CountingCommitLookupMeta::new();
    let store = Arc::new(CompositeStore::new(
        Arc::new(meta),
        Arc::new(MemoryBlobStore::new()),
    ));
    let h = harness(store);
    let project = unique("proj-scan-cap");
    let repo = unique("repo-scan-cap");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    let fake_hex = |i: usize| format!("{i:040x}");
    let fake_bytes = |i: usize| hex::decode(fake_hex(i)).unwrap();

    // 1. Unsupported Query command is rejected BEFORE scanning args for foreign commits.
    lookups.lock().unwrap().clear();
    let err = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            command: "unsupported-cmd".into(),
            args: (1..=10).map(fake_hex).collect(),
            max_bytes: 0,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(
        lookups.lock().unwrap().is_empty(),
        "unsupported command must not trigger any commit lookups"
    );

    // 2. Non-revset commands (`status`, `op log`) and non-revset args (paths, `--template`)
    // must NOT trigger foreign-commit DB lookups.
    let f1 = fake_hex(1001);
    let f2 = fake_hex(1002);
    let f3 = fake_hex(1003);
    let f4 = fake_hex(1004);
    let f5 = fake_hex(1005);
    let f6 = fake_hex(1006);
    let f7 = fake_hex(1007);
    let watched: std::collections::HashSet<Vec<u8>> = [1001, 1002, 1003, 1004, 1005, 1006, 1007]
        .into_iter()
        .map(fake_bytes)
        .collect();

    lookups.lock().unwrap().clear();
    for (cmd, args) in [
        ("status", vec![f1.clone()]),
        ("op", vec!["log".into(), f2.clone()]),
        ("diff", vec!["--summary".into(), f3.clone()]),
        ("diff", vec!["--".into(), f4.clone()]),
        (
            "log",
            vec!["-T".into(), f5.clone(), "--".into(), f6.clone()],
        ),
        ("resolve", vec![f7.clone()]),
    ] {
        h.svc
            .query(Request::new(QueryRequest {
                workspace_id: ws.clone(),
                min_seq: 0,
                command: cmd.into(),
                args,
                max_bytes: 0,
                inline_changes: vec![],
                expected_wc_commit_id: String::new(),
            }))
            .await
            .unwrap_or_else(|e| panic!("query {cmd} failed: {e}"));
    }
    let hit_watched: Vec<_> = lookups
        .lock()
        .unwrap()
        .iter()
        .filter(|id| watched.contains(*id))
        .cloned()
        .collect();
    assert!(
        hit_watched.is_empty(),
        "non-revset Query commands/args triggered foreign-commit DB lookups: {hit_watched:?}"
    );

    // 3. Query revset exceeding MAX_FOREIGN_COMMIT_CANDIDATES fails with INVALID_ARGUMENT and
    // stops DB lookups at the cap.
    let too_many_expr = (1..=(MAX_FOREIGN_COMMIT_CANDIDATES + 20))
        .map(|i| fake_hex(2000 + i))
        .collect::<Vec<_>>()
        .join("|");
    lookups.lock().unwrap().clear();
    let err = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            command: "revset".into(),
            args: vec![too_many_expr],
            max_bytes: 0,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    let looked_up_fakes: std::collections::HashSet<Vec<u8>> = lookups
        .lock()
        .unwrap()
        .iter()
        .filter(|id| id.starts_with(&[0u8; 16]))
        .cloned()
        .collect();
    assert!(
        looked_up_fakes.len() <= MAX_FOREIGN_COMMIT_CANDIDATES,
        "lookups exceeded cap: {}",
        looked_up_fakes.len()
    );

    // 4. Multi-action RunActions enforces the candidate cap cumulatively across actions.
    let half = MAX_FOREIGN_COMMIT_CANDIDATES / 2 + 5;
    let first_half: Vec<String> = (0..half).map(|i| fake_hex(5000 + i)).collect();
    let second_half: Vec<String> = (0..half).map(|i| fake_hex(6000 + i)).collect();
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws,
            min_seq: 0,
            actions: vec![
                act(action::Action::New(NewAction {
                    parent_revisions: first_half,
                    message: "batch 1".into(),
                    no_edit: true,
                })),
                act(action::Action::New(NewAction {
                    parent_revisions: second_half,
                    message: "batch 2".into(),
                    no_edit: true,
                })),
            ],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[test]
fn backend_status_and_revset_errors_unwrap_all_transparent_jj_lib_wrappers() {
    use jj_lib::backend::{BackendError, FileId};
    use jj_lib::diff_presentation::unified::UnifiedDiffError;
    use jj_lib::evolution::WalkPredecessorsError;
    use jj_lib::index::IndexError;
    use jj_lib::op_store::OpStoreError;
    use jj_lib::op_walk::OpsetEvaluationError;
    use jj_lib::repo::RepoLoaderError;
    use jj_lib::repo_path::RepoPathBuf;
    use jj_lib::revset::{RevsetEvaluationError, RevsetResolutionError};

    use super::engine::backend_status;
    use super::revset_eval::{revset_evaluation_status, revset_resolution_status};
    use crate::jj_lib_adapters::OpWalkCapExceeded;
    use crate::store::StoreError;

    // UnifiedDiffError::Backend
    let ude_unavail = UnifiedDiffError::Backend(BackendError::Other(Box::new(
        StoreError::Unavailable("blob store down".into()),
    )));
    assert_eq!(
        backend_status("diff", ude_unavail).code(),
        Code::Unavailable
    );
    let ude_not_found = UnifiedDiffError::Backend(BackendError::ObjectNotFound {
        object_type: "file".into(),
        hash: "ab".repeat(20),
        source: None,
    });
    assert_eq!(backend_status("diff", ude_not_found).code(), Code::NotFound);

    // WalkPredecessorsError::{Backend, OpStore}
    let wpe_deadline = WalkPredecessorsError::Backend(BackendError::Other(Box::new(
        StoreError::DeadlineExceeded("commit fetch timeout".into()),
    )));
    assert_eq!(
        backend_status("evolog", wpe_deadline).code(),
        Code::DeadlineExceeded
    );
    let wpe_cap =
        WalkPredecessorsError::OpStore(OpStoreError::Other(Box::new(OpWalkCapExceeded {
            limit: 5,
        })));
    assert_eq!(
        backend_status("evolog", wpe_cap).code(),
        Code::ResourceExhausted
    );
    let wpe_not_found = WalkPredecessorsError::OpStore(OpStoreError::ObjectNotFound {
        object_type: "operation".into(),
        hash: "cd".repeat(16),
        source: None,
    });
    assert_eq!(
        backend_status("evolog", wpe_not_found).code(),
        Code::NotFound
    );

    // Streaming io::Error::other(StoreError) inside BackendError::ReadFile
    let stream_io_err = BackendError::ReadFile {
        path: RepoPathBuf::from_internal_string("a.txt").unwrap(),
        id: FileId::from_bytes(&[0x11; 20]),
        source: Box::new(std::io::Error::other(StoreError::Unavailable(
            "stream blip".into(),
        ))),
    };
    assert_eq!(
        backend_status("read file", stream_io_err).code(),
        Code::Unavailable
    );

    // RevsetResolutionError::{Backend, Other} -> backend_status before InvalidArgument fallback
    assert_eq!(
        revset_resolution_status(
            "r",
            RevsetResolutionError::Backend(BackendError::Other(Box::new(
                StoreError::DeadlineExceeded("timeout".into())
            )))
        )
        .code(),
        Code::DeadlineExceeded
    );
    assert_eq!(
        revset_resolution_status(
            "r",
            RevsetResolutionError::Other(Box::new(OpsetEvaluationError::OpStore(
                OpStoreError::Other(Box::new(StoreError::Unavailable("op down".into())))
            )))
        )
        .code(),
        Code::Unavailable
    );
    assert_eq!(
        revset_resolution_status(
            "r",
            RevsetResolutionError::Other(Box::new(RepoLoaderError::OpStore(OpStoreError::Other(
                Box::new(OpWalkCapExceeded { limit: 7 })
            ))))
        )
        .code(),
        Code::ResourceExhausted
    );
    let host_io_res = revset_resolution_status(
        "r",
        RevsetResolutionError::Other(Box::new(std::io::Error::other("/secret/index/path"))),
    );
    assert_eq!(host_io_res.code(), Code::Internal);
    assert!(!host_io_res.message().contains("/secret/index/path"));
    assert_eq!(
        revset_resolution_status(
            "r",
            RevsetResolutionError::NoSuchRevision {
                name: "nope".into(),
                candidates: vec![],
            }
        )
        .code(),
        Code::InvalidArgument
    );

    // RevsetEvaluationError::{Backend, Other} -> backend_status before InvalidArgument fallback
    assert_eq!(
        revset_evaluation_status(
            "e",
            RevsetEvaluationError::Backend(BackendError::Other(Box::new(StoreError::Unavailable(
                "down".into()
            ))))
        )
        .code(),
        Code::Unavailable
    );
    assert_eq!(
        revset_evaluation_status(
            "e",
            RevsetEvaluationError::Other(Box::new(IndexError::Other(Box::new(
                StoreError::DeadlineExceeded("idx timeout".into())
            ))))
        )
        .code(),
        Code::DeadlineExceeded
    );
    assert_eq!(
        revset_evaluation_status(
            "e",
            RevsetEvaluationError::Other(Box::new(OpWalkCapExceeded { limit: 42 }))
        )
        .code(),
        Code::ResourceExhausted
    );
    assert_eq!(
        revset_evaluation_status(
            "e",
            RevsetEvaluationError::Other(
                "The revset has more than the expected 1 revisions".into()
            )
        )
        .code(),
        Code::InvalidArgument
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_actions_diff_cap_exceeded_does_not_publish_or_mutate_workspace_table() {
    use jj_lib::backend::TreeValue;
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo::Repo as _;
    use jj_lib::repo_path::RepoPath;
    use jj_server_common::v1::EditAction;

    use super::engine::{RepoContext, run_jj_blocking};

    let store = Arc::new(CompositeStore::in_memory());
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig {
            max_message_bytes: 256,
            ..WorkspacesConfig::default()
        },
    );
    let project = unique("proj-prepub");
    let repo = unique("repo-prepub");
    let opened = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            name: "main".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();

    let ctx = RepoContext::for_test(
        store.clone(),
        project,
        repo.clone(),
        None,
        Arc::new(super::engine::RepoCache::new(0)),
        crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        ServerMetrics::new(),
    );
    let big_commit_hex = run_jj_blocking(move || async move {
        let loaded = ctx.load_at_single_head().await?;
        let mut tx = loaded.start_transaction();
        let jj_store = tx.repo().store().clone();
        let mut builder = MergedTreeBuilder::new(MergedTree::resolved(
            jj_store.clone(),
            jj_store.empty_tree_id().clone(),
        ));
        for name in ["f1.bin", "f2.bin"] {
            let p = RepoPath::from_internal_string(name).unwrap();
            let payload = vec![b'X'; 200];
            let fid = jj_store
                .write_file(p, &mut payload.as_slice())
                .await
                .unwrap();
            builder.set_or_remove(
                p.to_owned(),
                Some(TreeValue::File {
                    id: fid,
                    executable: false,
                    copy_id: jj_lib::backend::CopyId::placeholder(),
                }),
            );
        }
        let tree = builder.write_tree().await.unwrap();
        let c = tx
            .repo_mut()
            .new_commit(vec![jj_store.root_commit_id().clone()], tree)
            .set_description("big target")
            .write()
            .await
            .unwrap();
        let hex = c.id().hex();
        tx.commit("seed big target commit").await.unwrap();
        Ok(hex)
    })
    .await
    .unwrap();

    let heads_before = store.get_op_heads(&repo).await.unwrap();
    let ws_before = store.get_workspace(&repo, "main").await.unwrap();

    // Editing `@` to `big_commit_hex` requires 400 bytes of working_copy_changes (> 256 cap).
    // RunActions must return RESOURCE_EXHAUSTED BEFORE publishing or touching Workspaces.
    let err = svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: opened.workspace_id,
            min_seq: 0,
            actions: vec![act(action::Action::Edit(EditAction {
                revision: big_commit_hex,
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);
    assert_eq!(
        store.get_op_heads(&repo).await.unwrap(),
        heads_before,
        "op heads must not advance when diff_trees_to_changes fails with RESOURCE_EXHAUSTED"
    );
    assert_eq!(
        store.get_workspace(&repo, "main").await.unwrap(),
        ws_before,
        "Workspaces row must remain unchanged when diff_trees_to_changes fails"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkout_commit_scope_fail_closed_hides_foreign_project_and_noop_squash_untouched() {
    use jj_server_common::v1::SquashAction;

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project_a = unique("proj-co-a");
    let project_b = unique("proj-co-b");
    let repo_a = unique("repo-co-a");
    let opened = h.open(&project_a, &repo_a, "").await;
    h.store.register_project(&project_b, None).await.unwrap();

    // 1. Checkout fails closed when CallerKind::CommitScoped appears without CommitTokenScope.
    let mut missing_scope_req = Request::new(CheckoutRequest {
        project_id: project_a.clone(),
        repo_id: String::new(),
        from_tree_id: String::new(),
        to_commit_id: opened.wc_commit_id.clone(),
    });
    missing_scope_req.extensions_mut().insert(
        TestIdentity {
            subject: "bot".into(),
            actor_uid: None,
            actor_name: None,
            atespace: None,
            is_worker_for_actor: true,
            kind: CallerKind::CommitScoped,
            ..TestIdentity::default()
        }
        .build(),
    );
    assert_eq!(
        h.svc.checkout(missing_scope_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    // 2. Non-hex Checkout with mismatched project_id must not leak the bound project_id.
    let err = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project_b,
            repo_id: repo_a,
            from_tree_id: String::new(),
            to_commit_id: "@".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(
        !err.message().contains(&project_a),
        "checkout mismatch leaked foreign project_id: {}",
        err.message()
    );

    // 3. No-op squash ("Nothing changed in squash") must not record `@` as touched.
    h.run(
        &opened.workspace_id,
        0,
        vec![act(action::Action::Commit(CommitAction {
            message: "base".into(),
            paths: vec![],
        }))],
    )
    .await;
    let noop = h
        .run(
            &opened.workspace_id,
            0,
            vec![act(action::Action::Squash(SquashAction {
                sources: vec!["@".into()],
                destination: "@-".into(),
                message: String::new(),
                keep_emptied: true,
                paths: vec![],
            }))],
        )
        .await;
    assert!(
        noop.output.contains("Nothing changed in squash"),
        "{}",
        noop.output
    );
    assert!(
        noop.touched_commit_ids.is_empty(),
        "no-op squash must not record touched_commit_ids, got {:?}",
        noop.touched_commit_ids
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_tree_and_read_blob_stream_and_enforce_commit_token_scope() {
    use bytes::Bytes;
    use jj_server_common::backend::{TreeEntry, TreeValue, tree_value};
    use jj_server_common::v1::{ReadBlobRequest, ReadTreeRequest, TreeEntryKind};
    use tokio_stream::StreamExt as _;

    use crate::auth::{CommitTokenAuthority, CommitTokenScope};
    use crate::hash_utils::{compute_git_tree_hash, try_compute_git_blob_hash};

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-rt");
    h.store.register_project(&project, None).await.unwrap();

    let payload = b"hello ranged blob world!\n";
    let blob_id = try_compute_git_blob_hash(payload).unwrap();
    h.store
        .put_file(&project, &blob_id, Bytes::from_static(payload))
        .await
        .unwrap();
    let other_blob_id = try_compute_git_blob_hash(b"other secret\n").unwrap();
    h.store
        .put_file(
            &project,
            &other_blob_id,
            Bytes::from_static(b"other secret\n"),
        )
        .await
        .unwrap();

    let entries = vec![TreeEntry {
        name: "hello.txt".into(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(jj_server_common::backend::File {
                id: blob_id.clone(),
                executable: false,
                copy_id: Vec::new(),
                size_bytes: None,
            })),
        }),
        ..Default::default()
    }];
    let tree_id = compute_git_tree_hash(&entries).unwrap();
    h.store
        .put_tree(&project, &tree_id, &entries)
        .await
        .unwrap();

    let tree_hex = hex::encode(&tree_id);
    let blob_hex = hex::encode(&blob_id);

    // ReadTree returns metadata-only entry with size_bytes and accepts optional path.
    let rt = h
        .svc
        .read_tree(Request::new(ReadTreeRequest {
            project_id: project.clone(),
            tree_id: tree_hex.clone(),
            path: Some(String::new()),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(rt.tree_id, tree_hex);
    assert_eq!(rt.entries.len(), 1);
    assert_eq!(rt.entries[0].name, "hello.txt");
    assert_eq!(rt.entries[0].kind, TreeEntryKind::File as i32);
    assert_eq!(rt.entries[0].object_id, blob_hex);
    assert_eq!(rt.entries[0].size_bytes, payload.len() as u64);

    // ReadBlob streams exact byte range and sets eof only on the last chunk.
    let mut stream = h
        .svc
        .read_blob(Request::new(ReadBlobRequest {
            project_id: project.clone(),
            object_id: blob_hex.clone(),
            offset: 6,
            length: 6,
            path: Some("hello.txt".into()),
        }))
        .await
        .unwrap()
        .into_inner();
    let mut got = Vec::new();
    let mut saw_eof = false;
    while let Some(msg) = stream.next().await {
        let chunk = msg.unwrap();
        assert!(!saw_eof, "no ReadBlob frames may follow eof=true");
        assert_eq!(chunk.total_size, payload.len() as u64);
        got.extend_from_slice(&chunk.chunk);
        saw_eof = chunk.eof;
    }
    assert!(saw_eof);
    assert_eq!(got, b"ranged");

    // CommitTokenScope allows reachable blob and rejects unreachable blob.
    let authority =
        CommitTokenAuthority::from_secret(b"0123456789abcdef0123456789abcdef", 600).unwrap();
    let root_hex = hex::encode(jj_server_common::ROOT_COMMIT_ID_BYTES);
    let (tok, _) = authority
        .mint(
            &project,
            &root_hex,
            Some(&tree_hex),
            None,
            Some(300),
            "jj-build",
        )
        .unwrap();
    let claims = authority.verify(&tok).unwrap();
    let scope = CommitTokenScope::from(&claims);

    let mut allowed_req = Request::new(ReadBlobRequest {
        project_id: project.clone(),
        object_id: blob_hex,
        offset: 0,
        length: 0,
        path: Some("hello.txt".into()),
    });
    allowed_req.extensions_mut().insert(scope.clone());
    assert!(h.svc.read_blob(allowed_req).await.is_ok());

    let mut denied_req = Request::new(ReadBlobRequest {
        project_id: project,
        object_id: hex::encode(&other_blob_id),
        offset: 0,
        length: 0,
        path: Some("other.txt".into()),
    });
    denied_req.extensions_mut().insert(scope);
    let err = h.svc.read_blob(denied_req).await.unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_tree_and_read_blob_close_cross_project_oracle_and_edge_cases() {
    use bytes::Bytes;
    use jj_server_common::backend::{TreeEntry, TreeValue, tree_value};
    use jj_server_common::v1::{ReadBlobRequest, ReadTreeRequest, TreeEntryKind};
    use tokio_stream::StreamExt as _;

    use crate::auth::{CommitTokenAuthority, CommitTokenScope, is_read_only_grpc_path};
    use crate::hash_utils::{compute_git_tree_hash, try_compute_git_blob_hash};

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-rt-edge");
    h.store.register_project(&project, None).await.unwrap();

    // Multi-chunk (> 64 KiB) executable file, symlink, and empty subtree.
    let big_payload = vec![b'z'; jj_server_common::FILE_STREAM_CHUNK_SIZE + 123];
    let big_id = try_compute_git_blob_hash(&big_payload).unwrap();
    h.store
        .put_file(&project, &big_id, Bytes::from(big_payload.clone()))
        .await
        .unwrap();
    let empty_id = try_compute_git_blob_hash(b"").unwrap();
    h.store
        .put_file(&project, &empty_id, Bytes::new())
        .await
        .unwrap();
    let sym_id = try_compute_git_blob_hash(b"run.sh").unwrap();
    h.store
        .put_symlink(&project, &sym_id, "run.sh")
        .await
        .unwrap();

    let entries = vec![
        TreeEntry {
            name: "link".into(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::SymlinkId(sym_id)),
            }),
            ..Default::default()
        },
        TreeEntry {
            name: "run.sh".into(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(jj_server_common::backend::File {
                    id: big_id.clone(),
                    executable: true,
                    copy_id: Vec::new(),
                    size_bytes: None,
                })),
            }),
            ..Default::default()
        },
        TreeEntry {
            name: "sub".into(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::TreeId(
                    jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
                )),
            }),
            ..Default::default()
        },
    ];
    let tree_id = compute_git_tree_hash(&entries).unwrap();
    h.store
        .put_tree(&project, &tree_id, &entries)
        .await
        .unwrap();
    let tree_hex = hex::encode(&tree_id);

    // ReadTree returns executable, symlink, and subtree entries.
    let rt = h
        .svc
        .read_tree(Request::new(ReadTreeRequest {
            project_id: project.clone(),
            tree_id: tree_hex.clone(),
            path: None,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(rt.entries.len(), 3);
    assert_eq!(rt.entries[0].kind, TreeEntryKind::Symlink as i32);
    assert_eq!(rt.entries[0].symlink_target, "run.sh");
    assert_eq!(rt.entries[1].kind, TreeEntryKind::Executable as i32);
    assert!(rt.entries[1].executable);
    assert_eq!(rt.entries[1].size_bytes, big_payload.len() as u64);
    assert_eq!(rt.entries[2].kind, TreeEntryKind::Tree as i32);

    // Empty tree sentinel succeeds on registered project.
    let empty_rt = h
        .svc
        .read_tree(Request::new(ReadTreeRequest {
            project_id: project.clone(),
            tree_id: jj_server_common::EMPTY_TREE_ID_HEX.to_string(),
            path: None,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(empty_rt.entries.is_empty());

    // Cross-project CommitTokenScope against a non-existent project must return
    // PERMISSION_DENIED (not NOT_FOUND) before touching storage.
    let authority =
        CommitTokenAuthority::from_secret(b"0123456789abcdef0123456789abcdef", 600).unwrap();
    let root_hex = hex::encode(jj_server_common::ROOT_COMMIT_ID_BYTES);
    let (tok, _) = authority
        .mint(
            &project,
            &root_hex,
            Some(&tree_hex),
            None,
            Some(300),
            "jj-build",
        )
        .unwrap();
    let scope = CommitTokenScope::from(&authority.verify(&tok).unwrap());

    let mut wrong_proj_tree = Request::new(ReadTreeRequest {
        project_id: "nonexistent-project-oracle".into(),
        tree_id: tree_hex.clone(),
        path: None,
    });
    wrong_proj_tree.extensions_mut().insert(scope.clone());
    assert_eq!(
        h.svc.read_tree(wrong_proj_tree).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    let mut wrong_proj_blob = Request::new(ReadBlobRequest {
        project_id: "nonexistent-project-oracle".into(),
        object_id: hex::encode(&big_id),
        offset: 0,
        length: 0,
        path: None,
    });
    wrong_proj_blob.extensions_mut().insert(scope.clone());
    assert_eq!(
        h.svc.read_blob(wrong_proj_blob).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    // ReadTree with CommitTokenScope rejects unreachable tree in the same project.
    let mut unreachable_tree = Request::new(ReadTreeRequest {
        project_id: project.clone(),
        tree_id: "ab".repeat(20),
        path: None,
    });
    unreachable_tree.extensions_mut().insert(scope);
    assert_eq!(
        h.svc.read_tree(unreachable_tree).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    // Multi-chunk ReadBlob streams across >64 KiB boundary with eof only on the final frame.
    let mut stream = h
        .svc
        .read_blob(Request::new(ReadBlobRequest {
            project_id: project.clone(),
            object_id: hex::encode(&big_id),
            offset: 0,
            length: 0,
            path: Some("run.sh".into()),
        }))
        .await
        .unwrap()
        .into_inner();
    let mut collected = Vec::new();
    let mut frames = 0;
    let mut saw_eof = false;
    while let Some(msg) = stream.next().await {
        let frame = msg.unwrap();
        assert!(!saw_eof, "no ReadBlob frames may follow eof=true");
        assert_eq!(frame.total_size, big_payload.len() as u64);
        frames += 1;
        collected.extend_from_slice(&frame.chunk);
        saw_eof = frame.eof;
    }
    assert!(frames >= 2);
    assert!(saw_eof);
    assert_eq!(collected, big_payload);

    // Explicit multi-chunk length reaching exact EOF, exceeding EOF, or saturating u64::MAX
    // streams the exact tail and marks eof only on the final chunk.
    for (offset, length) in [
        (10u64, big_payload.len() as u64 - 10),
        (10u64, big_payload.len() as u64 + 500),
        (10u64, u64::MAX),
    ] {
        let mut s = h
            .svc
            .read_blob(Request::new(ReadBlobRequest {
                project_id: project.clone(),
                object_id: hex::encode(&big_id),
                offset,
                length,
                path: Some("run.sh".into()),
            }))
            .await
            .unwrap()
            .into_inner();
        let mut tail = Vec::new();
        let mut tail_frames = 0;
        let mut tail_eof = false;
        while let Some(msg) = s.next().await {
            let frame = msg.unwrap();
            assert!(!tail_eof, "no ReadBlob frames may follow eof=true");
            assert_eq!(frame.total_size, big_payload.len() as u64);
            tail_frames += 1;
            tail.extend_from_slice(&frame.chunk);
            tail_eof = frame.eof;
        }
        assert!(tail_frames >= 2);
        assert!(tail_eof);
        assert_eq!(tail, &big_payload[offset as usize..]);
    }

    // offset >= total_size and 0-byte blob each return one empty eof frame.
    for (oid, offset, expected_total) in [
        (
            hex::encode(&big_id),
            big_payload.len() as u64,
            big_payload.len() as u64,
        ),
        (
            hex::encode(&big_id),
            big_payload.len() as u64 + 50,
            big_payload.len() as u64,
        ),
        (hex::encode(&empty_id), 0, 0),
    ] {
        let mut s = h
            .svc
            .read_blob(Request::new(ReadBlobRequest {
                project_id: project.clone(),
                object_id: oid,
                offset,
                length: 0,
                path: None,
            }))
            .await
            .unwrap()
            .into_inner();
        let frame = s.next().await.unwrap().unwrap();
        assert!(frame.chunk.is_empty());
        assert_eq!(frame.total_size, expected_total);
        assert!(frame.eof);
        assert!(s.next().await.is_none());
    }

    // Empty path on ReadBlob is rejected.
    let empty_path_err = h
        .svc
        .read_blob(Request::new(ReadBlobRequest {
            project_id: project,
            object_id: hex::encode(&big_id),
            offset: 0,
            length: 0,
            path: Some(String::new()),
        }))
        .await
        .unwrap_err();
    assert_eq!(empty_path_err.code(), Code::InvalidArgument);

    // worker-for-actor read-only path allowlist includes Query/Checkout/ReadTree/ReadBlob/GetStats,
    // not mutating RPCs like RunActions.
    assert!(is_read_only_grpc_path("/jj_server.v1.Workspaces/Query"));
    assert!(is_read_only_grpc_path("/jj_server.v1.Workspaces/Checkout"));
    assert!(is_read_only_grpc_path("/jj_server.v1.Workspaces/ReadTree"));
    assert!(is_read_only_grpc_path("/jj_server.v1.Workspaces/ReadBlob"));
    assert!(is_read_only_grpc_path("/jj_server.v1.Admin/GetStats"));
    assert!(is_read_only_grpc_path("/jj_server.v1.Admin/GetServerInfo"));
    assert!(!is_read_only_grpc_path(
        "/jj_server.v1.Workspaces/RunActions"
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_blob_propagates_trailing_corruption_error_after_expected_bytes() {
    use bytes::Bytes;
    use jj_server_common::v1::ReadBlobRequest;
    use tokio::sync::mpsc;
    use tokio_stream::StreamExt as _;

    use crate::hash_utils::try_compute_git_blob_hash;
    use crate::store::{
        BlobRecord, BlobStore, MemoryBlobStore, MemoryMetadataStore, StoreError, StoreResult,
    };

    struct TrailingErrorBlobStore {
        inner: MemoryBlobStore,
    }

    #[tonic::async_trait]
    impl BlobStore for TrailingErrorBlobStore {
        fn location_id(&self) -> &str {
            self.inner.location_id()
        }
        async fn put_blob(&self, blob_id: &[u8], data: Bytes) -> StoreResult<()> {
            self.inner.put_blob(blob_id, data).await
        }
        async fn get_blob(&self, blob_id: &[u8]) -> StoreResult<Option<Bytes>> {
            self.inner.get_blob(blob_id).await
        }
        async fn get_blob_range_stream(
            self: Arc<Self>,
            record: BlobRecord,
            _offset: u64,
            _max_bytes: Option<u64>,
        ) -> StoreResult<Option<mpsc::Receiver<StoreResult<Bytes>>>> {
            let data = self.inner.get_blob(&record.blob_id).await?.unwrap();
            let (tx, rx) = mpsc::channel(4);
            tokio::spawn(async move {
                let _ = tx.send(Ok(data)).await;
                let _ = tx
                    .send(Err(StoreError::Corruption(
                        "trailing CRC32C mismatch".into(),
                    )))
                    .await;
            });
            Ok(Some(rx))
        }
    }

    let store = Arc::new(CompositeStore::new(
        Arc::new(MemoryMetadataStore::new()),
        Arc::new(TrailingErrorBlobStore {
            inner: MemoryBlobStore::new(),
        }),
    ));
    let h = harness(store);
    let project = unique("proj-trailing-err");
    h.store.register_project(&project, None).await.unwrap();
    let payload = b"corrupt-at-eof";
    let blob_id = try_compute_git_blob_hash(payload).unwrap();
    h.store
        .put_file(&project, &blob_id, Bytes::from_static(payload))
        .await
        .unwrap();

    let mut stream = h
        .svc
        .read_blob(Request::new(ReadBlobRequest {
            project_id: project,
            object_id: hex::encode(&blob_id),
            offset: 0,
            length: 0,
            path: None,
        }))
        .await
        .unwrap()
        .into_inner();
    let mut saw_err = None;
    while let Some(item) = stream.next().await {
        match item {
            Ok(frame) => {
                assert!(
                    !frame.eof,
                    "ReadBlob must not emit eof=true before trailing stream error"
                );
            }
            Err(status) => {
                saw_err = Some(status);
                break;
            }
        }
    }
    let err =
        saw_err.expect("ReadBlob must propagate trailing Corruption error instead of eof=true");
    assert_eq!(err.code(), Code::DataLoss);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_tree_and_read_blob_validate_hex_digests_without_echoing_input() {
    use jj_server_common::v1::{ReadBlobRequest, ReadTreeRequest};

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-hex");
    h.store.register_project(&project, None).await.unwrap();

    let huge = "a".repeat(10_000);
    let non_hex_exact = "g".repeat(jj_server_common::TREE_ID_LENGTH * 2);
    for bad in ["", "   ", "deadbeef", huge.as_str(), non_hex_exact.as_str()] {
        let tree_err = h
            .svc
            .read_tree(Request::new(ReadTreeRequest {
                project_id: project.clone(),
                tree_id: bad.to_string(),
                path: None,
            }))
            .await
            .unwrap_err();
        assert_eq!(tree_err.code(), Code::InvalidArgument, "tree_id={bad:?}");
        assert!(
            tree_err.message().len() < 128,
            "error message too long: {}",
            tree_err.message()
        );
        assert!(
            !tree_err.message().contains("deadbeef")
                && !tree_err.message().contains("aaaaaaaa")
                && !tree_err.message().contains("gggg"),
            "error message echoed raw input: {}",
            tree_err.message()
        );

        let blob_err = h
            .svc
            .read_blob(Request::new(ReadBlobRequest {
                project_id: project.clone(),
                object_id: bad.to_string(),
                offset: 0,
                length: 0,
                path: None,
            }))
            .await
            .unwrap_err();
        assert_eq!(blob_err.code(), Code::InvalidArgument, "object_id={bad:?}");
        assert!(
            blob_err.message().len() < 128,
            "error message too long: {}",
            blob_err.message()
        );
        assert!(
            !blob_err.message().contains("deadbeef")
                && !blob_err.message().contains("aaaaaaaa")
                && !blob_err.message().contains("gggg"),
            "error message echoed raw input: {}",
            blob_err.message()
        );
    }

    // Valid uppercase hex with surrounding whitespace is accepted and canonicalized to lowercase.
    let upper_empty = format!(
        "  {}  ",
        jj_server_common::EMPTY_TREE_ID_HEX.to_ascii_uppercase()
    );
    let resp = h
        .svc
        .read_tree(Request::new(ReadTreeRequest {
            project_id: project,
            tree_id: upper_empty,
            path: None,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.tree_id, jj_server_common::EMPTY_TREE_ID_HEX);
    assert!(resp.entries.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_blob_maps_oversized_and_truncated_streams_to_data_loss() {
    use bytes::Bytes;
    use jj_server_common::v1::ReadBlobRequest;
    use tokio::sync::mpsc;
    use tokio_stream::StreamExt as _;

    use crate::hash_utils::try_compute_git_blob_hash;
    use crate::store::{
        BlobRecord, BlobStore, CompositeStoreConfig, MemoryBlobStore, MemoryMetadataStore,
        StoreResult,
    };

    #[derive(Clone, Copy)]
    enum FaultMode {
        SingleChunkOversized,
        TrailingExtraChunk,
        TruncatedEarly,
    }

    struct FaultyStreamBlobStore {
        inner: MemoryBlobStore,
        mode: FaultMode,
    }

    #[tonic::async_trait]
    impl BlobStore for FaultyStreamBlobStore {
        fn location_id(&self) -> &str {
            self.inner.location_id()
        }
        async fn put_blob(&self, blob_id: &[u8], data: Bytes) -> StoreResult<()> {
            self.inner.put_blob(blob_id, data).await
        }
        async fn get_blob(&self, blob_id: &[u8]) -> StoreResult<Option<Bytes>> {
            self.inner.get_blob(blob_id).await
        }
        async fn get_blob_range_stream(
            self: Arc<Self>,
            record: BlobRecord,
            _offset: u64,
            _max_bytes: Option<u64>,
        ) -> StoreResult<Option<mpsc::Receiver<StoreResult<Bytes>>>> {
            let data = self.inner.get_blob(&record.blob_id).await?.unwrap();
            let mode = self.mode;
            let (tx, rx) = mpsc::channel(4);
            tokio::spawn(async move {
                match mode {
                    FaultMode::SingleChunkOversized => {
                        let mut extra = data.to_vec();
                        extra.extend_from_slice(b"-overflow");
                        let _ = tx.send(Ok(Bytes::from(extra))).await;
                    }
                    FaultMode::TrailingExtraChunk => {
                        let _ = tx.send(Ok(data)).await;
                        let _ = tx.send(Ok(Bytes::from_static(b"!"))).await;
                    }
                    FaultMode::TruncatedEarly => {
                        let _ = tx.send(Ok(data.slice(..data.len() / 2))).await;
                    }
                }
            });
            Ok(Some(rx))
        }
    }

    let payload = b"expected-payload";
    let blob_id = try_compute_git_blob_hash(payload).unwrap();
    let blob_hex = hex::encode(&blob_id);

    for mode in [
        FaultMode::SingleChunkOversized,
        FaultMode::TrailingExtraChunk,
        FaultMode::TruncatedEarly,
    ] {
        let store = Arc::new(CompositeStore::with_config(
            Arc::new(MemoryMetadataStore::new()),
            Arc::new(FaultyStreamBlobStore {
                inner: MemoryBlobStore::new(),
                mode,
            }),
            CompositeStoreConfig {
                inline_blob_threshold: 0,
                ..Default::default()
            },
        ));
        let h = harness(store);
        let project = unique("proj-bad-stream");
        h.store.register_project(&project, None).await.unwrap();
        h.store
            .put_file(&project, &blob_id, Bytes::from_static(payload))
            .await
            .unwrap();

        let mut stream = h
            .svc
            .read_blob(Request::new(ReadBlobRequest {
                project_id: project,
                object_id: blob_hex.clone(),
                offset: 0,
                length: 0,
                path: None,
            }))
            .await
            .unwrap()
            .into_inner();
        let mut saw_err = None;
        while let Some(item) = stream.next().await {
            match item {
                Ok(frame) => {
                    assert!(
                        !frame.eof,
                        "ReadBlob must not emit eof=true on corrupt stream"
                    );
                }
                Err(status) => {
                    saw_err = Some(status);
                    break;
                }
            }
        }
        let err = saw_err.expect("corrupt stream must terminate with an error");
        assert_eq!(err.code(), Code::DataLoss);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_blob_commit_scope_enforces_nested_reachability_and_caps_blobs() {
    use bytes::Bytes;
    use jj_server_common::backend::{File, TreeEntry, TreeValue, tree_value};
    use jj_server_common::v1::ReadBlobRequest;
    use tokio_stream::StreamExt as _;

    use super::collect_reachable_objects_capped;
    use crate::auth::{CommitTokenAuthority, CommitTokenScope};
    use crate::hash_utils::{
        compute_git_tree_hash, try_compute_git_blob_hash, verify_or_compute_git_commit_hash,
    };

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-scope-blobs");
    h.store.register_project(&project, None).await.unwrap();

    let b1 = try_compute_git_blob_hash(b"blob-1").unwrap();
    let b2 = try_compute_git_blob_hash(b"blob-2").unwrap();
    let b3 = try_compute_git_blob_hash(b"blob-3").unwrap();
    let secret = try_compute_git_blob_hash(b"out-of-scope").unwrap();
    for (id, data) in [
        (&b1, b"blob-1".as_slice()),
        (&b2, b"blob-2".as_slice()),
        (&b3, b"blob-3".as_slice()),
        (&secret, b"out-of-scope".as_slice()),
    ] {
        h.store
            .put_file(&project, id, Bytes::copy_from_slice(data))
            .await
            .unwrap();
    }

    let file_entry = |name: &str, id: &Vec<u8>| TreeEntry {
        name: name.into(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(File {
                id: id.clone(),
                executable: false,
                copy_id: Vec::new(),
                size_bytes: None,
            })),
        }),
        ..Default::default()
    };

    // Subtree contains a duplicate reference to b1 plus distinct b2.
    let sub_entries = vec![
        file_entry("dup_a.txt", &b1),
        file_entry("dup_b.txt", &b1),
        file_entry("two.txt", &b2),
    ];
    let sub_tree_id = compute_git_tree_hash(&sub_entries).unwrap();
    h.store
        .put_tree(&project, &sub_tree_id, &sub_entries)
        .await
        .unwrap();

    let root_entries = vec![
        file_entry("three.txt", &b3),
        TreeEntry {
            name: "sub".into(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::TreeId(sub_tree_id)),
            }),
            ..Default::default()
        },
    ];
    let root_tree_id = compute_git_tree_hash(&root_entries).unwrap();
    h.store
        .put_tree(&project, &root_tree_id, &root_entries)
        .await
        .unwrap();

    // Unique blob count is 3 (b1 is duplicated across two entries): cap=3 succeeds, cap=2 fails.
    let ok = collect_reachable_objects_capped(
        &crate::auth::ProjectObjects::for_test(Arc::clone(&h.store), &project),
        &project,
        vec![root_tree_id.clone()],
        16,
        3,
    )
    .await
    .expect("3 unique blobs fits max_blobs=3");
    assert_eq!(ok.blobs.len(), 3);
    assert!(ok.blobs.contains(&b1));
    assert!(ok.blobs.contains(&b2));
    assert!(ok.blobs.contains(&b3));
    assert!(!ok.blobs.contains(&secret));

    let cap_err = collect_reachable_objects_capped(
        &crate::auth::ProjectObjects::for_test(Arc::clone(&h.store), &project),
        &project,
        vec![root_tree_id.clone()],
        16,
        2,
    )
    .await
    .err()
    .expect("3 unique blobs must exceed max_blobs=2");
    assert_eq!(cap_err.code(), Code::ResourceExhausted);

    // Mint a commit-scoped token bound to a commit pointing at root_tree_id (no base_tree_id).
    let sig = jj_server_common::backend::Signature {
        name: "Test".into(),
        email: "test@example.com".into(),
        timestamp: Some(jj_server_common::backend::Timestamp {
            millis_since_epoch: 1_700_000_000_000,
            tz_offset: 0,
        }),
    };
    let mut commit = jj_server_common::backend::Commit {
        parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![root_tree_id],
        change_id: vec![0x55; jj_server_common::CHANGE_ID_LENGTH],
        description: "nested commit".into(),
        author: Some(sig.clone()),
        committer: Some(sig),
        ..Default::default()
    };
    let commit_id = verify_or_compute_git_commit_hash(&mut commit).unwrap();
    h.store
        .put_commit(&project, &commit_id, &commit)
        .await
        .unwrap();

    let authority =
        CommitTokenAuthority::from_secret(b"0123456789abcdef0123456789abcdef", 600).unwrap();
    let (tok, _) = authority
        .mint(
            &project,
            &hex::encode(&commit_id),
            None,
            None,
            Some(300),
            "bot",
        )
        .unwrap();
    let scope = CommitTokenScope::from(&authority.verify(&tok).unwrap());

    let mut nested_req = Request::new(ReadBlobRequest {
        project_id: project.clone(),
        object_id: hex::encode(&b2),
        offset: 0,
        length: 0,
        path: Some("sub/two.txt".into()),
    });
    nested_req.extensions_mut().insert(scope.clone());
    let mut stream = h.svc.read_blob(nested_req).await.unwrap().into_inner();
    let frame = stream.next().await.unwrap().unwrap();
    assert_eq!(frame.chunk, b"blob-2");
    assert!(frame.eof);
    assert!(stream.next().await.is_none());

    let mut secret_req = Request::new(ReadBlobRequest {
        project_id: project,
        object_id: hex::encode(&secret),
        offset: 0,
        length: 0,
        path: None,
    });
    secret_req.extensions_mut().insert(scope);
    assert_eq!(
        h.svc.read_blob(secret_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_tree_validates_entries_upfront_and_deduplicates_symlink_fetches() {
    use std::collections::{HashMap, HashSet};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use jj_server_common::backend::{Commit, File, TreeEntry, TreeValue, tree_value};
    use jj_server_common::op_store::{Operation, View};
    use jj_server_common::v1::{ReadTreeRequest, TreeEntryKind};
    use jj_server_common::workspace::WorkspaceState;

    use crate::hash_utils::try_compute_git_blob_hash;
    use crate::store::{BlobRecord, CommitId, MemoryMetadataStore, OpId, StoreResult};

    struct CountingReadTreeMeta {
        inner: MemoryMetadataStore,
        symlink_fetches: AtomicUsize,
        blob_size_batches: AtomicUsize,
    }

    #[tonic::async_trait]
    impl MetadataStore for CountingReadTreeMeta {
        fn backend_name(&self) -> &'static str {
            "counting-read-tree-memory"
        }
        async fn ping(&self) -> StoreResult<()> {
            self.inner.ping().await
        }
        async fn register_project(&self, project_id: &str, name: Option<&str>) -> StoreResult<()> {
            self.inner.register_project(project_id, name).await
        }
        async fn is_project_registered(&self, project_id: &str) -> StoreResult<bool> {
            self.inner.is_project_registered(project_id).await
        }
        async fn get_repo_project_id(&self, repo_id: &str) -> StoreResult<Option<String>> {
            self.inner.get_repo_project_id(repo_id).await
        }
        async fn get_repo_project_and_op_heads(
            &self,
            repo_id: &str,
        ) -> StoreResult<(String, Vec<OpId>)> {
            self.inner.get_repo_project_and_op_heads(repo_id).await
        }
        async fn register_repo_in_project(
            &self,
            repo_id: &str,
            project_id: &str,
            name: Option<&str>,
        ) -> StoreResult<String> {
            self.inner
                .register_repo_in_project(repo_id, project_id, name)
                .await
        }
        async fn delete_repository(
            &self,
            repo_id: &str,
            expected_project_id: Option<&str>,
        ) -> StoreResult<bool> {
            self.inner
                .delete_repository(repo_id, expected_project_id)
                .await
        }
        async fn get_commit(
            &self,
            project_id: &str,
            commit_id: &[u8],
        ) -> StoreResult<Option<Commit>> {
            self.inner.get_commit(project_id, commit_id).await
        }
        async fn get_commit_generation(
            &self,
            project_id: &str,
            commit_id: &[u8],
        ) -> StoreResult<Option<u64>> {
            self.inner
                .get_commit_generation(project_id, commit_id)
                .await
        }
        async fn put_commit(
            &self,
            project_id: &str,
            commit_id: &[u8],
            commit: &Commit,
            generation: u64,
        ) -> StoreResult<()> {
            self.inner
                .put_commit(project_id, commit_id, commit, generation)
                .await
        }
        async fn list_commit_ids(
            &self,
            project_id: &str,
            after_commit_id: Option<&[u8]>,
            limit: usize,
        ) -> StoreResult<Vec<CommitId>> {
            self.inner
                .list_commit_ids(project_id, after_commit_id, limit)
                .await
        }
        async fn current_commit_watermark(&self, project_id: &str) -> StoreResult<Vec<u8>> {
            self.inner.current_commit_watermark(project_id).await
        }
        async fn list_commit_ids_since(
            &self,
            project_id: &str,
            since_token: &[u8],
            limit: usize,
        ) -> StoreResult<(Vec<CommitId>, Vec<u8>, bool)> {
            self.inner
                .list_commit_ids_since(project_id, since_token, limit)
                .await
        }
        async fn resolve_commit_id_prefix(
            &self,
            project_id: &str,
            min_id: &[u8],
            max_id: &[u8],
        ) -> StoreResult<Vec<CommitId>> {
            self.inner
                .resolve_commit_id_prefix(project_id, min_id, max_id)
                .await
        }
        async fn get_tree(
            &self,
            project_id: &str,
            tree_id: &[u8],
        ) -> StoreResult<Option<Vec<TreeEntry>>> {
            self.inner.get_tree(project_id, tree_id).await
        }
        async fn put_tree(
            &self,
            project_id: &str,
            tree_id: &[u8],
            entries: &[TreeEntry],
        ) -> StoreResult<()> {
            self.inner.put_tree(project_id, tree_id, entries).await
        }
        async fn find_existing_trees(
            &self,
            project_id: &str,
            tree_ids: &[Vec<u8>],
        ) -> StoreResult<HashSet<Vec<u8>>> {
            self.inner.find_existing_trees(project_id, tree_ids).await
        }
        async fn get_symlink(
            &self,
            project_id: &str,
            symlink_id: &[u8],
        ) -> StoreResult<Option<String>> {
            self.symlink_fetches.fetch_add(1, Ordering::SeqCst);
            self.inner.get_symlink(project_id, symlink_id).await
        }
        async fn put_symlink(
            &self,
            project_id: &str,
            symlink_id: &[u8],
            target: &str,
        ) -> StoreResult<()> {
            self.inner.put_symlink(project_id, symlink_id, target).await
        }
        async fn find_existing_symlinks(
            &self,
            project_id: &str,
            symlink_ids: &[Vec<u8>],
        ) -> StoreResult<HashSet<Vec<u8>>> {
            self.inner
                .find_existing_symlinks(project_id, symlink_ids)
                .await
        }
        async fn get_blob_record(
            &self,
            project_id: &str,
            blob_id: &[u8],
        ) -> StoreResult<Option<BlobRecord>> {
            self.inner.get_blob_record(project_id, blob_id).await
        }
        async fn get_blob_sizes_batch(
            &self,
            project_id: &str,
            blob_ids: &[Vec<u8>],
        ) -> StoreResult<HashMap<Vec<u8>, u64>> {
            self.blob_size_batches.fetch_add(1, Ordering::SeqCst);
            self.inner.get_blob_sizes_batch(project_id, blob_ids).await
        }
        async fn get_global_blob_record(&self, blob_id: &[u8]) -> StoreResult<Option<BlobRecord>> {
            self.inner.get_global_blob_record(blob_id).await
        }
        async fn put_blob_record(&self, project_id: &str, record: &BlobRecord) -> StoreResult<()> {
            self.inner.put_blob_record(project_id, record).await
        }
        async fn add_blob_replica_location(
            &self,
            blob_id: &[u8],
            location: &str,
        ) -> StoreResult<()> {
            self.inner
                .add_blob_replica_location(blob_id, location)
                .await
        }
        async fn get_operation(
            &self,
            repo_id: &str,
            op_id: &[u8],
        ) -> StoreResult<Option<Operation>> {
            self.inner.get_operation(repo_id, op_id).await
        }
        async fn get_operation_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            op_id: &[u8],
        ) -> StoreResult<Option<Operation>> {
            self.inner
                .get_operation_for_project(repo_id, expected_project_id, op_id)
                .await
        }
        async fn put_operation(
            &self,
            repo_id: &str,
            op_id: &[u8],
            op: &Operation,
        ) -> StoreResult<()> {
            self.inner.put_operation(repo_id, op_id, op).await
        }
        async fn put_operation_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            op_id: &[u8],
            op: &Operation,
            require_dependencies_exist: bool,
        ) -> StoreResult<()> {
            self.inner
                .put_operation_for_project(
                    repo_id,
                    expected_project_id,
                    op_id,
                    op,
                    require_dependencies_exist,
                )
                .await
        }
        async fn resolve_operation_id_prefix(
            &self,
            repo_id: &str,
            min_id: &[u8],
            max_id: &[u8],
        ) -> StoreResult<Vec<OpId>> {
            self.inner
                .resolve_operation_id_prefix(repo_id, min_id, max_id)
                .await
        }
        async fn resolve_operation_id_prefix_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            min_id: &[u8],
            max_id: &[u8],
        ) -> StoreResult<Vec<OpId>> {
            self.inner
                .resolve_operation_id_prefix_for_project(
                    repo_id,
                    expected_project_id,
                    min_id,
                    max_id,
                )
                .await
        }
        async fn get_view(&self, repo_id: &str, view_id: &[u8]) -> StoreResult<Option<View>> {
            self.inner.get_view(repo_id, view_id).await
        }
        async fn get_view_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            view_id: &[u8],
        ) -> StoreResult<Option<View>> {
            self.inner
                .get_view_for_project(repo_id, expected_project_id, view_id)
                .await
        }
        async fn has_view_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            view_id: &[u8],
        ) -> StoreResult<bool> {
            self.inner
                .has_view_for_project(repo_id, expected_project_id, view_id)
                .await
        }
        async fn put_view(&self, repo_id: &str, view_id: &[u8], view: &View) -> StoreResult<()> {
            self.inner.put_view(repo_id, view_id, view).await
        }
        async fn put_view_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            view_id: &[u8],
            view: &View,
        ) -> StoreResult<()> {
            self.inner
                .put_view_for_project(repo_id, expected_project_id, view_id, view)
                .await
        }
        async fn get_op_heads(&self, repo_id: &str) -> StoreResult<Option<Vec<OpId>>> {
            self.inner.get_op_heads(repo_id).await
        }
        async fn update_op_heads(
            &self,
            repo_id: &str,
            old_ids: &[Vec<u8>],
            new_id: &[u8],
        ) -> StoreResult<crate::store::HeadsUpdate> {
            self.inner.update_op_heads(repo_id, old_ids, new_id).await
        }
        async fn update_op_heads_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            old_head_ids: &[Vec<u8>],
            new_head_id: &[u8],
            require_op_exists: bool,
        ) -> StoreResult<crate::store::HeadsUpdate> {
            self.inner
                .update_op_heads_for_project(
                    repo_id,
                    expected_project_id,
                    old_head_ids,
                    new_head_id,
                    require_op_exists,
                )
                .await
        }
        async fn publish_operation_atomic(
            &self,
            repo_id: &str,
            view_id: &[u8],
            view: &View,
            op_id: &[u8],
            op: &Operation,
            old_ids: &[Vec<u8>],
        ) -> StoreResult<crate::store::HeadsUpdate> {
            self.inner
                .publish_operation_atomic(repo_id, view_id, view, op_id, op, old_ids)
                .await
        }
        async fn publish_operation_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            view_id: &[u8],
            view: &View,
            op_id: &[u8],
            op: &Operation,
            old_op_head_ids: &[Vec<u8>],
            require_dependencies_exist: bool,
        ) -> StoreResult<crate::store::HeadsUpdate> {
            self.inner
                .publish_operation_for_project(
                    repo_id,
                    expected_project_id,
                    view_id,
                    view,
                    op_id,
                    op,
                    old_op_head_ids,
                    require_dependencies_exist,
                )
                .await
        }
        async fn compare_and_swap_op_heads(
            &self,
            repo_id: &str,
            expected_old_ids: &[Vec<u8>],
            new_id: &[u8],
        ) -> StoreResult<()> {
            self.inner
                .compare_and_swap_op_heads(repo_id, expected_old_ids, new_id)
                .await
        }
        async fn update_op_heads_cas_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            expected_exact_heads: &[Vec<u8>],
            new_head_id: &[u8],
            require_op_exists: bool,
        ) -> StoreResult<()> {
            self.inner
                .update_op_heads_cas_for_project(
                    repo_id,
                    expected_project_id,
                    expected_exact_heads,
                    new_head_id,
                    require_op_exists,
                )
                .await
        }
        async fn get_workspace(
            &self,
            repo_id: &str,
            workspace_name: &str,
        ) -> StoreResult<Option<WorkspaceState>> {
            self.inner.get_workspace(repo_id, workspace_name).await
        }
        async fn get_repo_project_and_workspace(
            &self,
            repo_id: &str,
            workspace_name: &str,
        ) -> StoreResult<Option<(String, Option<WorkspaceState>)>> {
            self.inner
                .get_repo_project_and_workspace(repo_id, workspace_name)
                .await
        }
        async fn put_workspace_cas(
            &self,
            workspace: &WorkspaceState,
            expected_operation_id: Option<&[u8]>,
        ) -> StoreResult<()> {
            self.inner
                .put_workspace_cas(workspace, expected_operation_id)
                .await
        }
        async fn put_workspace_cas_for_project(
            &self,
            expected_project_id: &str,
            workspace: &WorkspaceState,
            expected_operation_id: Option<&[u8]>,
            require_operation_exists: bool,
            receipt: Option<&crate::store::RequestReceipt>,
        ) -> StoreResult<crate::store::Receipted<()>> {
            self.inner
                .put_workspace_cas_for_project(
                    expected_project_id,
                    workspace,
                    expected_operation_id,
                    require_operation_exists,
                    receipt,
                )
                .await
        }
        async fn list_workspaces(&self, repo_id: &str) -> StoreResult<Vec<WorkspaceState>> {
            self.inner.list_workspaces(repo_id).await
        }
        async fn list_workspaces_page_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            after_workspace_name: Option<&str>,
            limit: usize,
            max_bytes: Option<usize>,
        ) -> StoreResult<(Vec<WorkspaceState>, bool)> {
            self.inner
                .list_workspaces_page_for_project(
                    repo_id,
                    expected_project_id,
                    after_workspace_name,
                    limit,
                    max_bytes,
                )
                .await
        }
        async fn delete_workspace(&self, repo_id: &str, workspace_name: &str) -> StoreResult<bool> {
            self.inner.delete_workspace(repo_id, workspace_name).await
        }
        async fn delete_workspace_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            workspace_name: &str,
            receipt: Option<&crate::store::RequestReceipt>,
        ) -> StoreResult<crate::store::Receipted<bool>> {
            self.inner
                .delete_workspace_for_project(repo_id, expected_project_id, workspace_name, receipt)
                .await
        }
    }

    let meta = Arc::new(CountingReadTreeMeta {
        inner: MemoryMetadataStore::new(),
        symlink_fetches: AtomicUsize::new(0),
        blob_size_batches: AtomicUsize::new(0),
    });
    let store = Arc::new(CompositeStore::new(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    ));
    let h = harness(store);
    let project = unique("proj-rt-dedup");
    meta.register_project(&project, None).await.unwrap();

    let sym_shared = try_compute_git_blob_hash(b"shared/target").unwrap();
    let sym_unique = try_compute_git_blob_hash(b"other/target").unwrap();
    meta.put_symlink(&project, &sym_shared, "shared/target")
        .await
        .unwrap();
    meta.put_symlink(&project, &sym_unique, "other/target")
        .await
        .unwrap();

    let dedup_tree_id = vec![0x31; jj_server_common::TREE_ID_LENGTH];
    meta.put_tree(
        &project,
        &dedup_tree_id,
        &[
            TreeEntry {
                name: "l1".into(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::SymlinkId(sym_shared.clone())),
                }),
                ..Default::default()
            },
            TreeEntry {
                name: "l2".into(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::SymlinkId(sym_shared.clone())),
                }),
                ..Default::default()
            },
            TreeEntry {
                name: "l3".into(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::SymlinkId(sym_shared.clone())),
                }),
                ..Default::default()
            },
            TreeEntry {
                name: "l4".into(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::SymlinkId(sym_unique.clone())),
                }),
                ..Default::default()
            },
        ],
    )
    .await
    .unwrap();

    let resp = h
        .svc
        .read_tree(Request::new(ReadTreeRequest {
            project_id: project.clone(),
            tree_id: hex::encode(&dedup_tree_id),
            path: None,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.entries.len(), 4);
    for (idx, expected_target) in [
        (0, "shared/target"),
        (1, "shared/target"),
        (2, "shared/target"),
        (3, "other/target"),
    ] {
        assert_eq!(resp.entries[idx].kind, TreeEntryKind::Symlink as i32);
        assert_eq!(resp.entries[idx].symlink_target, expected_target);
        assert_eq!(resp.entries[idx].size_bytes, expected_target.len() as u64);
    }
    assert_eq!(
        meta.symlink_fetches.load(Ordering::SeqCst),
        2,
        "shared SymlinkId must be fetched only once"
    );

    // Unsupported, malformed, or missing TreeValue variants must fail upfront before any
    // blob-size batch or symlink fetch runs.
    let file_without_size = TreeEntry {
        name: "a_file".into(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(File {
                id: vec![0xaa; jj_server_common::FILE_ID_LENGTH],
                executable: false,
                copy_id: Vec::new(),
                size_bytes: None,
            })),
        }),
        ..Default::default()
    };
    let symlink_entry = TreeEntry {
        name: "b_link".into(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::SymlinkId(sym_shared)),
        }),
        ..Default::default()
    };
    for (tag, bad_entry, expected_code) in [
        (
            0x41u8,
            TreeEntry {
                name: "z_conflict".into(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::ConflictId(vec![0x12; 20])),
                }),
                ..Default::default()
            },
            Code::FailedPrecondition,
        ),
        (
            0x42u8,
            TreeEntry {
                name: "z_submodule_short".into(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::GitSubmoduleId(vec![
                        0x34;
                        jj_server_common::COMMIT_ID_LENGTH
                            - 1
                    ])),
                }),
                ..Default::default()
            },
            Code::Internal,
        ),
        (
            0x43u8,
            TreeEntry {
                name: "z_submodule_long".into(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::GitSubmoduleId(vec![
                        0x34;
                        jj_server_common::COMMIT_ID_LENGTH
                            + 1
                    ])),
                }),
                ..Default::default()
            },
            Code::Internal,
        ),
        (
            0x44u8,
            TreeEntry {
                name: "z_submodule_empty".into(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::GitSubmoduleId(Vec::new())),
                }),
                ..Default::default()
            },
            Code::Internal,
        ),
        (
            0x45u8,
            TreeEntry {
                name: "z_missing".into(),
                value: None,
                ..Default::default()
            },
            Code::Internal,
        ),
    ] {
        meta.symlink_fetches.store(0, Ordering::SeqCst);
        meta.blob_size_batches.store(0, Ordering::SeqCst);
        let bad_tree_id = vec![tag; jj_server_common::TREE_ID_LENGTH];
        meta.put_tree(
            &project,
            &bad_tree_id,
            &[file_without_size.clone(), symlink_entry.clone(), bad_entry],
        )
        .await
        .unwrap();

        let err = h
            .svc
            .read_tree(Request::new(ReadTreeRequest {
                project_id: project.clone(),
                tree_id: hex::encode(&bad_tree_id),
                path: None,
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), expected_code);
        assert_eq!(
            meta.blob_size_batches.load(Ordering::SeqCst),
            0,
            "unsupported or malformed entry must fail before get_blob_sizes_batch"
        );
        assert_eq!(
            meta.symlink_fetches.load(Ordering::SeqCst),
            0,
            "unsupported or malformed entry must fail before get_symlink"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_tree_returns_git_submodule_entries_and_respects_commit_scope() {
    use bytes::Bytes;
    use jj_server_common::backend::{
        Commit, File, Signature, Timestamp, TreeEntry, TreeValue, tree_value,
    };
    use jj_server_common::v1::{ReadBlobRequest, ReadTreeRequest, TreeEntryKind};

    use crate::auth::{CommitTokenAuthority, CommitTokenScope};
    use crate::hash_utils::{compute_git_tree_hash, try_compute_git_blob_hash};

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-rt-gitlink");
    h.store.register_project(&project, None).await.unwrap();

    let file_bytes = b"plain file\n";
    let file_id = try_compute_git_blob_hash(file_bytes).unwrap();
    h.store
        .put_file(&project, &file_id, Bytes::from_static(file_bytes))
        .await
        .unwrap();

    let exec_bytes = b"#!/bin/sh\nexit 0\n";
    let exec_id = try_compute_git_blob_hash(exec_bytes).unwrap();
    h.store
        .put_file(&project, &exec_id, Bytes::from_static(exec_bytes))
        .await
        .unwrap();

    let sym_target = "a_file";
    let sym_id = try_compute_git_blob_hash(sym_target.as_bytes()).unwrap();
    h.store
        .put_symlink(&project, &sym_id, sym_target)
        .await
        .unwrap();

    let root_submod_id: Vec<u8> = vec![
        0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x10, 0x32, 0x54, 0x76, 0x98, 0xba, 0xdc,
        0xfe, 0xde, 0xad, 0xbe, 0xef,
    ];
    let nested_submod_id: Vec<u8> = vec![
        0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54, 0x32, 0x10, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67,
        0x89, 0xaa, 0xbb, 0xcc, 0xdd,
    ];
    let root_submod_hex = hex::encode(&root_submod_id);
    let nested_submod_hex = hex::encode(&nested_submod_id);
    assert_eq!(root_submod_hex.len(), 40);
    assert_eq!(nested_submod_hex.len(), 40);

    // Child subtree containing a file and a nested gitlink (external commit ID not stored in
    // this project).
    let child_entries = vec![
        TreeEntry {
            name: "nested_sub".into(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::GitSubmoduleId(nested_submod_id.clone())),
            }),
            ..Default::default()
        },
        TreeEntry {
            name: "child.txt".into(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: file_id.clone(),
                    executable: false,
                    copy_id: Vec::new(),
                    size_bytes: None,
                })),
            }),
            ..Default::default()
        },
    ];
    let child_tree_id = compute_git_tree_hash(&child_entries).unwrap();
    h.store
        .put_tree(&project, &child_tree_id, &child_entries)
        .await
        .unwrap();
    let child_tree_hex = hex::encode(&child_tree_id);

    // Root tree in deliberately unsorted order mixing all 5 TreeEntryKind variants.
    let root_entries = vec![
        TreeEntry {
            name: "z_tree".into(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::TreeId(child_tree_id.clone())),
            }),
            ..Default::default()
        },
        TreeEntry {
            name: "m_submod".into(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::GitSubmoduleId(root_submod_id.clone())),
            }),
            ..Default::default()
        },
        TreeEntry {
            name: "l_link".into(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::SymlinkId(sym_id.clone())),
            }),
            ..Default::default()
        },
        TreeEntry {
            name: "e_exec".into(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: exec_id.clone(),
                    executable: true,
                    copy_id: Vec::new(),
                    size_bytes: None,
                })),
            }),
            ..Default::default()
        },
        TreeEntry {
            name: "a_file".into(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: file_id.clone(),
                    executable: false,
                    copy_id: Vec::new(),
                    size_bytes: None,
                })),
            }),
            ..Default::default()
        },
    ];
    let root_tree_id = compute_git_tree_hash(&root_entries).unwrap();
    h.store
        .put_tree(&project, &root_tree_id, &root_entries)
        .await
        .unwrap();
    let root_tree_hex = hex::encode(&root_tree_id);

    assert_eq!(TreeEntryKind::GitSubmodule as i32, 5);

    let resp = h
        .svc
        .read_tree(Request::new(ReadTreeRequest {
            project_id: project.clone(),
            tree_id: root_tree_hex.clone(),
            path: None,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.tree_id, root_tree_hex);
    let names: Vec<&str> = resp.entries.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(
        names,
        vec!["a_file", "e_exec", "l_link", "m_submod", "z_tree"]
    );

    assert_eq!(resp.entries[0].kind, TreeEntryKind::File as i32);
    assert_eq!(resp.entries[0].object_id, hex::encode(&file_id));
    assert_eq!(resp.entries[0].size_bytes, file_bytes.len() as u64);
    assert!(!resp.entries[0].executable);
    assert!(resp.entries[0].symlink_target.is_empty());

    assert_eq!(resp.entries[1].kind, TreeEntryKind::Executable as i32);
    assert_eq!(resp.entries[1].object_id, hex::encode(&exec_id));
    assert_eq!(resp.entries[1].size_bytes, exec_bytes.len() as u64);
    assert!(resp.entries[1].executable);
    assert!(resp.entries[1].symlink_target.is_empty());

    assert_eq!(resp.entries[2].kind, TreeEntryKind::Symlink as i32);
    assert_eq!(resp.entries[2].object_id, hex::encode(&sym_id));
    assert_eq!(resp.entries[2].size_bytes, sym_target.len() as u64);
    assert!(!resp.entries[2].executable);
    assert_eq!(resp.entries[2].symlink_target, sym_target);

    let submod = &resp.entries[3];
    assert_eq!(submod.name, "m_submod");
    assert_eq!(submod.kind, TreeEntryKind::GitSubmodule as i32);
    assert_eq!(submod.object_id, root_submod_hex);
    assert_eq!(submod.size_bytes, 0);
    assert!(!submod.executable);
    assert!(submod.symlink_target.is_empty());

    assert_eq!(resp.entries[4].kind, TreeEntryKind::Tree as i32);
    assert_eq!(resp.entries[4].object_id, child_tree_hex);
    assert_eq!(resp.entries[4].size_bytes, 0);
    assert!(!resp.entries[4].executable);
    assert!(resp.entries[4].symlink_target.is_empty());

    // Commit-scoped read token works cleanly on both the root tree and nested subtrees
    // containing gitlinks, and never authorizes the gitlink commit ID as a tree or blob.
    let mut commit = Commit {
        commit_id: Vec::new(),
        change_id: vec![0x55; jj_server_common::CHANGE_ID_LENGTH],
        parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![root_tree_id.clone()],
        description: "tree with gitlinks\n".into(),
        author: Some(Signature {
            name: "Tester".into(),
            email: "tester@example.com".into(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_700_000_000_000,
                tz_offset: 0,
            }),
        }),
        committer: Some(Signature {
            name: "Tester".into(),
            email: "tester@example.com".into(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_700_000_000_000,
                tz_offset: 0,
            }),
        }),
        ..Default::default()
    };
    let commit_id = verify_or_compute_git_commit_hash(&mut commit).unwrap();
    h.store
        .put_commit(&project, &commit_id, &commit)
        .await
        .unwrap();

    let authority =
        CommitTokenAuthority::from_secret(b"0123456789abcdef0123456789abcdef", 600).unwrap();
    let (tok, _) = authority
        .mint(
            &project,
            &hex::encode(&commit_id),
            None,
            None,
            Some(300),
            "jj-build",
        )
        .unwrap();
    let scope = CommitTokenScope::from(&authority.verify(&tok).unwrap());

    let mut scoped_root_req = Request::new(ReadTreeRequest {
        project_id: project.clone(),
        tree_id: root_tree_hex,
        path: Some(String::new()),
    });
    scoped_root_req.extensions_mut().insert(scope.clone());
    let scoped_root = h.svc.read_tree(scoped_root_req).await.unwrap().into_inner();
    assert_eq!(scoped_root.entries[3].name, "m_submod");
    assert_eq!(
        scoped_root.entries[3].kind,
        TreeEntryKind::GitSubmodule as i32
    );
    assert_eq!(scoped_root.entries[3].object_id, root_submod_hex);

    // Reading the nested subtree forces the full commit-scope DAG walk past `m_submod`.
    let mut scoped_child_req = Request::new(ReadTreeRequest {
        project_id: project.clone(),
        tree_id: child_tree_hex,
        path: Some("z_tree".into()),
    });
    scoped_child_req.extensions_mut().insert(scope.clone());
    let scoped_child = h
        .svc
        .read_tree(scoped_child_req)
        .await
        .unwrap()
        .into_inner();
    assert_eq!(scoped_child.entries.len(), 2);
    assert_eq!(scoped_child.entries[0].name, "child.txt");
    assert_eq!(scoped_child.entries[0].kind, TreeEntryKind::File as i32);
    assert_eq!(scoped_child.entries[1].name, "nested_sub");
    assert_eq!(
        scoped_child.entries[1].kind,
        TreeEntryKind::GitSubmodule as i32
    );
    assert_eq!(scoped_child.entries[1].object_id, nested_submod_hex);
    assert_eq!(scoped_child.entries[1].size_bytes, 0);
    assert!(!scoped_child.entries[1].executable);
    assert!(scoped_child.entries[1].symlink_target.is_empty());

    // The gitlink commit ID must never be treated as a reachable tree or blob.
    let mut gitlink_as_tree = Request::new(ReadTreeRequest {
        project_id: project.clone(),
        tree_id: root_submod_hex.clone(),
        path: None,
    });
    gitlink_as_tree.extensions_mut().insert(scope.clone());
    assert_eq!(
        h.svc.read_tree(gitlink_as_tree).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    let mut gitlink_as_blob = Request::new(ReadBlobRequest {
        project_id: project,
        object_id: root_submod_hex,
        offset: 0,
        length: 0,
        path: Some("m_submod".into()),
    });
    gitlink_as_blob.extensions_mut().insert(scope);
    assert_eq!(
        h.svc.read_blob(gitlink_as_blob).await.unwrap_err().code(),
        Code::PermissionDenied
    );
}

#[test]
fn commit_scope_cache_enforces_byte_budget_and_skips_oversized_entries() {
    use super::{CommitReachableObjects, CommitScopeCache, DigestSetBuilder};
    use crate::auth::CommitTokenScope;

    fn make_scope(tag: &str) -> CommitTokenScope {
        CommitTokenScope {
            project_id: "proj-budget".into(),
            commit_id: format!("{tag:0>40}"),
            base_tree_id: None,
            base_commit_id: None,
        }
    }

    fn make_reachable(
        seed: u8,
        num_blobs: usize,
        extra_other: Option<Vec<u8>>,
    ) -> Arc<CommitReachableObjects> {
        let mut trees = DigestSetBuilder::default();
        trees.insert(jj_server_common::EMPTY_TREE_ID_BYTES.to_vec());
        let mut blobs = DigestSetBuilder::default();
        for i in 0..num_blobs {
            let mut id = [0u8; jj_server_common::FILE_ID_LENGTH];
            id[0] = seed;
            id[1..9].copy_from_slice(&(i as u64).to_be_bytes());
            blobs.insert(id.to_vec());
        }
        if let Some(other) = extra_other {
            blobs.insert(other);
        }
        Arc::new(CommitReachableObjects {
            trees: trees.finish(),
            blobs: blobs.finish(),
        })
    }

    let entry_a = make_reachable(1, 5, Some(vec![0xfe; 32]));
    let entry_b = make_reachable(2, 5, None);
    let entry_c = make_reachable(3, 5, None);
    let entry_oversized = make_reachable(4, 25, None);

    // CompactDigestSet handles both 20-byte digests and non-20-byte fallback IDs.
    assert!(
        entry_a
            .trees
            .contains(&jj_server_common::EMPTY_TREE_ID_BYTES)
    );
    assert!(entry_a.blobs.contains(&[0xfe; 32]));
    assert!(!entry_a.blobs.contains(&[0xfd; 32]));
    let mut probe_b = [0u8; jj_server_common::FILE_ID_LENGTH];
    probe_b[0] = 2;
    assert!(entry_b.blobs.contains(&probe_b));

    let single_size = entry_b.estimated_bytes();
    assert!(entry_a.estimated_bytes() > single_size);
    let budget = entry_a.estimated_bytes() + single_size;
    assert!(entry_oversized.estimated_bytes() > budget);

    let mut cache = CommitScopeCache::new(16, budget);
    let scope_a = make_scope("a");
    let scope_b = make_scope("b");
    let scope_c = make_scope("c");
    let scope_big = make_scope("big");

    assert!(cache.put(scope_a.clone(), Arc::clone(&entry_a)));
    assert!(cache.put(scope_b.clone(), Arc::clone(&entry_b)));
    assert_eq!(cache.len(), 2);
    assert_eq!(cache.total_bytes(), budget);

    // Touch scope_a so scope_b becomes the least-recently-used entry.
    assert!(cache.get(&scope_a).is_some());

    // Inserting scope_c exceeds the byte budget and must evict scope_b (LRU), keeping a and c.
    assert!(cache.put(scope_c.clone(), Arc::clone(&entry_c)));
    assert_eq!(cache.len(), 2);
    assert!(cache.total_bytes() <= budget);
    assert!(cache.get(&scope_b).is_none());
    assert!(cache.get(&scope_a).is_some());
    assert!(cache.get(&scope_c).is_some());

    // An entry larger than the whole budget is skipped without evicting existing entries.
    let bytes_before = cache.total_bytes();
    assert!(!cache.put(scope_big.clone(), Arc::clone(&entry_oversized)));
    assert!(cache.get(&scope_big).is_none());
    assert_eq!(cache.len(), 2);
    assert_eq!(cache.total_bytes(), bytes_before);
    assert!(cache.get(&scope_a).is_some());
    assert!(cache.get(&scope_c).is_some());

    // Re-inserting an existing key replaces its byte weight cleanly without leaking.
    let smaller_a = make_reachable(1, 1, None);
    assert!(cache.put(scope_a.clone(), Arc::clone(&smaller_a)));
    assert_eq!(cache.len(), 2);
    assert_eq!(
        cache.total_bytes(),
        smaller_a.estimated_bytes() + entry_c.estimated_bytes()
    );
}

struct GatedWalkMeta {
    inner: crate::store::MemoryMetadataStore,
    tree_fetches: std::sync::atomic::AtomicUsize,
    symlink_fetches: std::sync::atomic::AtomicUsize,
    pause_next_fetch: std::sync::atomic::AtomicBool,
    fail_next_fetch: std::sync::atomic::AtomicBool,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    active_block: std::sync::Mutex<Option<Arc<tokio::sync::Notify>>>,
    after_write: std::sync::Mutex<AfterWrite>,
    /// Another caller registers a project right after the next lookup found it missing.
    register_after_lookup: std::sync::atomic::AtomicBool,
}

/// What a write that is logged for audit does once it is committed.
#[derive(Clone, Copy, Debug, PartialEq)]
enum AfterWrite {
    Answer,
    /// The answer never comes, and the caller gives up.
    Hang,
    /// The connection breaks before the answer.
    LoseAnswer,
}

impl GatedWalkMeta {
    fn new() -> Self {
        Self {
            inner: crate::store::MemoryMetadataStore::new(),
            tree_fetches: std::sync::atomic::AtomicUsize::new(0),
            symlink_fetches: std::sync::atomic::AtomicUsize::new(0),
            pause_next_fetch: std::sync::atomic::AtomicBool::new(false),
            fail_next_fetch: std::sync::atomic::AtomicBool::new(false),
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
            active_block: std::sync::Mutex::new(None),
            after_write: std::sync::Mutex::new(AfterWrite::Answer),
            register_after_lookup: std::sync::atomic::AtomicBool::new(false),
        }
    }

    fn arm_pause(&self) {
        *self.active_block.lock().unwrap() = Some(Arc::clone(&self.release));
        self.pause_next_fetch
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    async fn after_write<T>(&self, answer: T) -> crate::store::StoreResult<T> {
        let after = *self.after_write.lock().unwrap();
        match after {
            AfterWrite::Answer => Ok(answer),
            AfterWrite::Hang => std::future::pending().await,
            AfterWrite::LoseAnswer => Err(crate::store::StoreError::Unavailable(
                "connection reset".into(),
            )),
        }
    }
}

#[tonic::async_trait]
impl MetadataStore for GatedWalkMeta {
    fn backend_name(&self) -> &'static str {
        "gated-walk-memory"
    }
    async fn ping(&self) -> crate::store::StoreResult<()> {
        self.inner.ping().await
    }
    async fn register_project(
        &self,
        project_id: &str,
        name: Option<&str>,
    ) -> crate::store::StoreResult<()> {
        self.inner.register_project(project_id, name).await?;
        self.after_write(()).await
    }
    async fn register_project_without_rename(
        &self,
        project_id: &str,
        name: &str,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .register_project_without_rename(project_id, name)
            .await
    }
    async fn is_project_registered(&self, project_id: &str) -> crate::store::StoreResult<bool> {
        let registered = self.inner.is_project_registered(project_id).await?;
        if self
            .register_after_lookup
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            self.inner.register_project(project_id, None).await?;
        }
        Ok(registered)
    }
    async fn get_repo_project_id(
        &self,
        repo_id: &str,
    ) -> crate::store::StoreResult<Option<String>> {
        self.inner.get_repo_project_id(repo_id).await
    }
    async fn get_repo_project_and_op_heads(
        &self,
        repo_id: &str,
    ) -> crate::store::StoreResult<(String, Vec<crate::store::OpId>)> {
        self.inner.get_repo_project_and_op_heads(repo_id).await
    }
    async fn register_repo_in_project(
        &self,
        repo_id: &str,
        project_id: &str,
        name: Option<&str>,
    ) -> crate::store::StoreResult<String> {
        let project = self
            .inner
            .register_repo_in_project(repo_id, project_id, name)
            .await?;
        self.after_write(project).await
    }
    async fn delete_repository(
        &self,
        repo_id: &str,
        expected_project_id: Option<&str>,
    ) -> crate::store::StoreResult<bool> {
        let existed = self
            .inner
            .delete_repository(repo_id, expected_project_id)
            .await?;
        self.after_write(existed).await
    }
    async fn get_commit(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::backend::Commit>> {
        self.inner.get_commit(project_id, commit_id).await
    }
    async fn get_commit_generation(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> crate::store::StoreResult<Option<u64>> {
        self.inner
            .get_commit_generation(project_id, commit_id)
            .await
    }
    async fn put_commit(
        &self,
        project_id: &str,
        commit_id: &[u8],
        commit: &jj_server_common::backend::Commit,
        generation: u64,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_commit(project_id, commit_id, commit, generation)
            .await
    }
    async fn list_commit_ids(
        &self,
        project_id: &str,
        after_commit_id: Option<&[u8]>,
        limit: usize,
    ) -> crate::store::StoreResult<Vec<crate::store::CommitId>> {
        self.inner
            .list_commit_ids(project_id, after_commit_id, limit)
            .await
    }
    async fn current_commit_watermark(
        &self,
        project_id: &str,
    ) -> crate::store::StoreResult<Vec<u8>> {
        self.inner.current_commit_watermark(project_id).await
    }
    async fn list_commit_ids_since(
        &self,
        project_id: &str,
        since_token: &[u8],
        limit: usize,
    ) -> crate::store::StoreResult<(Vec<crate::store::CommitId>, Vec<u8>, bool)> {
        self.inner
            .list_commit_ids_since(project_id, since_token, limit)
            .await
    }
    async fn resolve_commit_id_prefix(
        &self,
        project_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::CommitId>> {
        self.inner
            .resolve_commit_id_prefix(project_id, min_id, max_id)
            .await
    }
    async fn get_tree(
        &self,
        project_id: &str,
        tree_id: &[u8],
    ) -> crate::store::StoreResult<Option<Vec<jj_server_common::backend::TreeEntry>>> {
        use std::sync::atomic::Ordering;
        self.tree_fetches.fetch_add(1, Ordering::SeqCst);
        if self.fail_next_fetch.swap(false, Ordering::SeqCst) {
            return Err(crate::store::StoreError::Unavailable(
                "injected transient fault".into(),
            ));
        }
        if self.pause_next_fetch.swap(false, Ordering::SeqCst) {
            let gate = self.active_block.lock().unwrap().clone();
            self.entered.notify_one();
            if let Some(gate) = gate {
                gate.notified().await;
            }
        }
        self.inner.get_tree(project_id, tree_id).await
    }
    async fn put_tree(
        &self,
        project_id: &str,
        tree_id: &[u8],
        entries: &[jj_server_common::backend::TreeEntry],
    ) -> crate::store::StoreResult<()> {
        self.inner.put_tree(project_id, tree_id, entries).await
    }
    async fn find_existing_trees(
        &self,
        project_id: &str,
        tree_ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<std::collections::HashSet<Vec<u8>>> {
        self.inner.find_existing_trees(project_id, tree_ids).await
    }
    async fn get_symlink(
        &self,
        project_id: &str,
        symlink_id: &[u8],
    ) -> crate::store::StoreResult<Option<String>> {
        self.symlink_fetches
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.get_symlink(project_id, symlink_id).await
    }
    async fn put_symlink(
        &self,
        project_id: &str,
        symlink_id: &[u8],
        target: &str,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_symlink(project_id, symlink_id, target).await
    }
    async fn find_existing_symlinks(
        &self,
        project_id: &str,
        symlink_ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<std::collections::HashSet<Vec<u8>>> {
        self.inner
            .find_existing_symlinks(project_id, symlink_ids)
            .await
    }
    async fn get_blob_record(
        &self,
        project_id: &str,
        blob_id: &[u8],
    ) -> crate::store::StoreResult<Option<crate::store::BlobRecord>> {
        self.inner.get_blob_record(project_id, blob_id).await
    }
    async fn get_blob_sizes_batch(
        &self,
        project_id: &str,
        blob_ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<std::collections::HashMap<Vec<u8>, u64>> {
        self.inner.get_blob_sizes_batch(project_id, blob_ids).await
    }
    async fn get_global_blob_record(
        &self,
        blob_id: &[u8],
    ) -> crate::store::StoreResult<Option<crate::store::BlobRecord>> {
        self.inner.get_global_blob_record(blob_id).await
    }
    async fn put_blob_record(
        &self,
        project_id: &str,
        record: &crate::store::BlobRecord,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_blob_record(project_id, record).await
    }
    async fn add_blob_replica_location(
        &self,
        blob_id: &[u8],
        location: &str,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .add_blob_replica_location(blob_id, location)
            .await
    }
    async fn get_operation(
        &self,
        repo_id: &str,
        op_id: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::op_store::Operation>> {
        self.inner.get_operation(repo_id, op_id).await
    }
    async fn get_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        op_id: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::op_store::Operation>> {
        self.inner
            .get_operation_for_project(repo_id, expected_project_id, op_id)
            .await
    }
    async fn put_operation(
        &self,
        repo_id: &str,
        op_id: &[u8],
        op: &jj_server_common::op_store::Operation,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_operation(repo_id, op_id, op).await
    }
    async fn put_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        op_id: &[u8],
        op: &jj_server_common::op_store::Operation,
        require_dependencies_exist: bool,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_operation_for_project(
                repo_id,
                expected_project_id,
                op_id,
                op,
                require_dependencies_exist,
            )
            .await
    }
    async fn resolve_operation_id_prefix(
        &self,
        repo_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .resolve_operation_id_prefix(repo_id, min_id, max_id)
            .await
    }
    async fn resolve_operation_id_prefix_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .resolve_operation_id_prefix_for_project(repo_id, expected_project_id, min_id, max_id)
            .await
    }
    async fn get_view(
        &self,
        repo_id: &str,
        view_id: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::op_store::View>> {
        self.inner.get_view(repo_id, view_id).await
    }
    async fn get_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::op_store::View>> {
        self.inner
            .get_view_for_project(repo_id, expected_project_id, view_id)
            .await
    }
    async fn has_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
    ) -> crate::store::StoreResult<bool> {
        self.inner
            .has_view_for_project(repo_id, expected_project_id, view_id)
            .await
    }
    async fn put_view(
        &self,
        repo_id: &str,
        view_id: &[u8],
        view: &jj_server_common::op_store::View,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_view(repo_id, view_id, view).await
    }
    async fn put_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
        view: &jj_server_common::op_store::View,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_view_for_project(repo_id, expected_project_id, view_id, view)
            .await
    }
    async fn get_op_heads(
        &self,
        repo_id: &str,
    ) -> crate::store::StoreResult<Option<Vec<crate::store::OpId>>> {
        self.inner.get_op_heads(repo_id).await
    }
    async fn update_op_heads(
        &self,
        repo_id: &str,
        old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> crate::store::StoreResult<crate::store::HeadsUpdate> {
        let answer = self.inner.update_op_heads(repo_id, old_ids, new_id).await?;
        self.after_write(answer).await
    }
    async fn update_op_heads_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        old_head_ids: &[Vec<u8>],
        new_head_id: &[u8],
        require_op_exists: bool,
    ) -> crate::store::StoreResult<crate::store::HeadsUpdate> {
        let answer = self
            .inner
            .update_op_heads_for_project(
                repo_id,
                expected_project_id,
                old_head_ids,
                new_head_id,
                require_op_exists,
            )
            .await?;
        self.after_write(answer).await
    }
    async fn publish_operation_atomic(
        &self,
        repo_id: &str,
        view_id: &[u8],
        view: &jj_server_common::op_store::View,
        op_id: &[u8],
        op: &jj_server_common::op_store::Operation,
        old_ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<crate::store::HeadsUpdate> {
        let answer = self
            .inner
            .publish_operation_atomic(repo_id, view_id, view, op_id, op, old_ids)
            .await?;
        self.after_write(answer).await
    }
    async fn publish_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
        view: &jj_server_common::op_store::View,
        op_id: &[u8],
        op: &jj_server_common::op_store::Operation,
        old_op_head_ids: &[Vec<u8>],
        require_dependencies_exist: bool,
    ) -> crate::store::StoreResult<crate::store::HeadsUpdate> {
        let answer = self
            .inner
            .publish_operation_for_project(
                repo_id,
                expected_project_id,
                view_id,
                view,
                op_id,
                op,
                old_op_head_ids,
                require_dependencies_exist,
            )
            .await?;
        self.after_write(answer).await
    }
    async fn compare_and_swap_op_heads(
        &self,
        repo_id: &str,
        expected_old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> crate::store::StoreResult<()> {
        let answer = self
            .inner
            .compare_and_swap_op_heads(repo_id, expected_old_ids, new_id)
            .await?;
        self.after_write(answer).await
    }
    async fn update_op_heads_cas_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        expected_exact_heads: &[Vec<u8>],
        new_head_id: &[u8],
        require_op_exists: bool,
    ) -> crate::store::StoreResult<()> {
        let answer = self
            .inner
            .update_op_heads_cas_for_project(
                repo_id,
                expected_project_id,
                expected_exact_heads,
                new_head_id,
                require_op_exists,
            )
            .await?;
        self.after_write(answer).await
    }
    async fn get_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> crate::store::StoreResult<Option<jj_server_common::workspace::WorkspaceState>> {
        self.inner.get_workspace(repo_id, workspace_name).await
    }
    async fn get_repo_project_and_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> crate::store::StoreResult<
        Option<(String, Option<jj_server_common::workspace::WorkspaceState>)>,
    > {
        self.inner
            .get_repo_project_and_workspace(repo_id, workspace_name)
            .await
    }
    async fn put_workspace_cas(
        &self,
        workspace: &jj_server_common::workspace::WorkspaceState,
        expected_operation_id: Option<&[u8]>,
    ) -> crate::store::StoreResult<()> {
        let answer = self
            .inner
            .put_workspace_cas(workspace, expected_operation_id)
            .await?;
        self.after_write(answer).await
    }
    async fn put_workspace_cas_for_project(
        &self,
        expected_project_id: &str,
        workspace: &jj_server_common::workspace::WorkspaceState,
        expected_operation_id: Option<&[u8]>,
        require_operation_exists: bool,
        receipt: Option<&crate::store::RequestReceipt>,
    ) -> crate::store::StoreResult<crate::store::Receipted<()>> {
        let answer = self
            .inner
            .put_workspace_cas_for_project(
                expected_project_id,
                workspace,
                expected_operation_id,
                require_operation_exists,
                receipt,
            )
            .await?;
        self.after_write(answer).await
    }
    async fn list_workspaces(
        &self,
        repo_id: &str,
    ) -> crate::store::StoreResult<Vec<jj_server_common::workspace::WorkspaceState>> {
        self.inner.list_workspaces(repo_id).await
    }
    async fn list_workspaces_page_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        after_workspace_name: Option<&str>,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> crate::store::StoreResult<(Vec<jj_server_common::workspace::WorkspaceState>, bool)> {
        self.inner
            .list_workspaces_page_for_project(
                repo_id,
                expected_project_id,
                after_workspace_name,
                limit,
                max_bytes,
            )
            .await
    }
    async fn delete_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> crate::store::StoreResult<bool> {
        let answer = self.inner.delete_workspace(repo_id, workspace_name).await?;
        self.after_write(answer).await
    }
    async fn delete_workspace_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        workspace_name: &str,
        receipt: Option<&crate::store::RequestReceipt>,
    ) -> crate::store::StoreResult<crate::store::Receipted<bool>> {
        let answer = self
            .inner
            .delete_workspace_for_project(repo_id, expected_project_id, workspace_name, receipt)
            .await?;
        self.after_write(answer).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commit_scope_singleflight_coalesces_cold_walks_and_recovers_on_leader_cancel() {
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use bytes::Bytes;
    use jj_server_common::backend::{File, TreeEntry, TreeValue, tree_value};
    use jj_server_common::v1::{ReadBlobRequest, ReadTreeRequest};
    use tokio_stream::StreamExt as _;

    use crate::auth::{CommitTokenAuthority, CommitTokenScope};
    use crate::hash_utils::{compute_git_tree_hash, try_compute_git_blob_hash};

    let meta = Arc::new(GatedWalkMeta::new());
    let store = Arc::new(CompositeStore::new(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    ));
    let h = harness(store);

    let authority =
        CommitTokenAuthority::from_secret(b"0123456789abcdef0123456789abcdef", 600).unwrap();
    let root_hex = hex::encode(jj_server_common::ROOT_COMMIT_ID_BYTES);

    async fn seed_nested_project(
        store: &CompositeStore,
        project: &str,
        payload: &'static [u8],
    ) -> (Vec<u8>, Vec<u8>, Vec<u8>) {
        store.register_project(project, None).await.unwrap();
        let blob_id = try_compute_git_blob_hash(payload).unwrap();
        store
            .put_file(project, &blob_id, Bytes::from_static(payload))
            .await
            .unwrap();
        let sub_entries = vec![TreeEntry {
            name: "leaf.txt".into(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: blob_id.clone(),
                    executable: false,
                    copy_id: Vec::new(),
                    size_bytes: Some(payload.len() as u64),
                })),
            }),
            ..Default::default()
        }];
        let sub_tree_id = compute_git_tree_hash(&sub_entries).unwrap();
        store
            .put_tree(project, &sub_tree_id, &sub_entries)
            .await
            .unwrap();
        let root_entries = vec![TreeEntry {
            name: "dir".into(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::TreeId(sub_tree_id.clone())),
            }),
            ..Default::default()
        }];
        let root_tree_id = compute_git_tree_hash(&root_entries).unwrap();
        store
            .put_tree(project, &root_tree_id, &root_entries)
            .await
            .unwrap();
        (root_tree_id, sub_tree_id, blob_id)
    }

    // 1. Concurrent cold-token ReadBlob + slow-path ReadTree coalesce into a single DAG walk.
    let proj_sf = unique("proj-sf-coalesce");
    let (root_sf, sub_sf, blob_sf) =
        seed_nested_project(&h.store, &proj_sf, b"coalesced-bytes").await;
    let (tok_sf, _) = authority
        .mint(
            &proj_sf,
            &root_hex,
            Some(&hex::encode(&root_sf)),
            None,
            Some(300),
            "bot",
        )
        .unwrap();
    let scope_sf = CommitTokenScope::from(&authority.verify(&tok_sf).unwrap());

    meta.tree_fetches.store(0, Ordering::SeqCst);
    meta.arm_pause();

    let svc = h.svc.clone();
    let p = proj_sf.clone();
    let bhex = hex::encode(&blob_sf);
    let sc = scope_sf.clone();
    let leader = tokio::spawn(async move {
        let mut req = Request::new(ReadBlobRequest {
            project_id: p,
            object_id: bhex,
            offset: 0,
            length: 0,
            path: None,
        });
        req.extensions_mut().insert(sc);
        let mut s = svc.read_blob(req).await.unwrap().into_inner();
        let frame = s.next().await.unwrap().unwrap();
        frame.chunk
    });

    tokio::time::timeout(Duration::from_secs(5), meta.entered.notified())
        .await
        .expect("leader should enter first get_tree");

    let mut blob_waiters = Vec::new();
    for _ in 0..6 {
        let svc = h.svc.clone();
        let p = proj_sf.clone();
        let bhex = hex::encode(&blob_sf);
        let sc = scope_sf.clone();
        blob_waiters.push(tokio::spawn(async move {
            let mut req = Request::new(ReadBlobRequest {
                project_id: p,
                object_id: bhex,
                offset: 0,
                length: 0,
                path: None,
            });
            req.extensions_mut().insert(sc);
            let mut s = svc.read_blob(req).await.unwrap().into_inner();
            let frame = s.next().await.unwrap().unwrap();
            frame.chunk
        }));
    }
    let tree_waiter = {
        let svc = h.svc.clone();
        let p = proj_sf.clone();
        let shex = hex::encode(&sub_sf);
        let sc = scope_sf.clone();
        tokio::spawn(async move {
            let mut req = Request::new(ReadTreeRequest {
                project_id: p,
                tree_id: shex,
                path: None,
            });
            req.extensions_mut().insert(sc);
            svc.read_tree(req).await.unwrap().into_inner()
        })
    };

    // Give waiters time to hit the singleflight map; no second DAG walk may start.
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        meta.tree_fetches.load(Ordering::SeqCst),
        1,
        "concurrent cold-scope callers must wait on the in-flight walk"
    );

    meta.release.notify_waiters();

    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), leader)
            .await
            .unwrap()
            .unwrap(),
        b"coalesced-bytes"
    );
    for waiter in blob_waiters {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), waiter)
                .await
                .unwrap()
                .unwrap(),
            b"coalesced-bytes"
        );
    }
    let tree_resp = tokio::time::timeout(Duration::from_secs(5), tree_waiter)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(tree_resp.entries.len(), 1);
    assert_eq!(
        meta.tree_fetches.load(Ordering::SeqCst),
        3,
        "expected exactly 2 get_tree calls for 1 DAG walk (root + sub) plus 1 for ReadTree response"
    );
    assert!(
        h.svc
            .inner
            .commit_scope_in_flight
            .lock()
            .unwrap()
            .is_empty()
    );

    // 2. Cancelling the leader cleanly unblocks waiting callers to elect a new leader and succeed.
    let proj_cancel = unique("proj-sf-cancel");
    let (root_cancel, _sub_cancel, blob_cancel) =
        seed_nested_project(&h.store, &proj_cancel, b"after-cancel").await;
    let (tok_cancel, _) = authority
        .mint(
            &proj_cancel,
            &root_hex,
            Some(&hex::encode(&root_cancel)),
            None,
            Some(300),
            "bot",
        )
        .unwrap();
    let scope_cancel = CommitTokenScope::from(&authority.verify(&tok_cancel).unwrap());

    meta.tree_fetches.store(0, Ordering::SeqCst);
    meta.arm_pause();

    let cancelled_leader = {
        let svc = h.svc.clone();
        let p = proj_cancel.clone();
        let bhex = hex::encode(&blob_cancel);
        let sc = scope_cancel.clone();
        tokio::spawn(async move {
            let mut req = Request::new(ReadBlobRequest {
                project_id: p,
                object_id: bhex,
                offset: 0,
                length: 0,
                path: None,
            });
            req.extensions_mut().insert(sc);
            let _ = svc.read_blob(req).await;
        })
    };

    tokio::time::timeout(Duration::from_secs(5), meta.entered.notified())
        .await
        .expect("leader should block inside first get_tree");

    let mut recovering_waiters = Vec::new();
    for _ in 0..2 {
        let svc = h.svc.clone();
        let p = proj_cancel.clone();
        let bhex = hex::encode(&blob_cancel);
        let sc = scope_cancel.clone();
        recovering_waiters.push(tokio::spawn(async move {
            let mut req = Request::new(ReadBlobRequest {
                project_id: p,
                object_id: bhex,
                offset: 0,
                length: 0,
                path: None,
            });
            req.extensions_mut().insert(sc);
            let mut s = svc.read_blob(req).await.unwrap().into_inner();
            let frame = s.next().await.unwrap().unwrap();
            frame.chunk
        }));
    }

    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(meta.tree_fetches.load(Ordering::SeqCst), 1);

    // Cancel the leader without releasing its gate; waiters must unblock and complete the walk.
    cancelled_leader.abort();
    let join_err = cancelled_leader.await.unwrap_err();
    assert!(join_err.is_cancelled());

    for waiter in recovering_waiters {
        let chunk = tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .expect("waiter must unblock after leader cancellation")
            .unwrap();
        assert_eq!(chunk, b"after-cancel");
    }
    assert!(
        h.svc
            .inner
            .commit_scope_in_flight
            .lock()
            .unwrap()
            .is_empty()
    );

    // 3. Errors during a walk are never cached; the next request retries and succeeds.
    let proj_err = unique("proj-sf-err");
    let (root_err, _sub_err, blob_err) =
        seed_nested_project(&h.store, &proj_err, b"after-transient-err").await;
    let (tok_err, _) = authority
        .mint(
            &proj_err,
            &root_hex,
            Some(&hex::encode(&root_err)),
            None,
            Some(300),
            "bot",
        )
        .unwrap();
    let scope_err = CommitTokenScope::from(&authority.verify(&tok_err).unwrap());

    meta.fail_next_fetch.store(true, Ordering::SeqCst);
    let mut first_req = Request::new(ReadBlobRequest {
        project_id: proj_err.clone(),
        object_id: hex::encode(&blob_err),
        offset: 0,
        length: 0,
        path: None,
    });
    first_req.extensions_mut().insert(scope_err.clone());
    assert_eq!(
        h.svc.read_blob(first_req).await.unwrap_err().code(),
        Code::Unavailable
    );

    let mut retry_req = Request::new(ReadBlobRequest {
        project_id: proj_err,
        object_id: hex::encode(&blob_err),
        offset: 0,
        length: 0,
        path: None,
    });
    retry_req.extensions_mut().insert(scope_err);
    let mut s = h.svc.read_blob(retry_req).await.unwrap().into_inner();
    assert_eq!(
        s.next().await.unwrap().unwrap().chunk,
        b"after-transient-err"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_tree_rejects_repeated_symlink_amplification_under_max_message_bytes() {
    use jj_server_common::backend::{TreeEntry, TreeValue, tree_value};
    use jj_server_common::v1::ReadTreeRequest;

    use crate::hash_utils::try_compute_git_blob_hash;

    let store = Arc::new(CompositeStore::in_memory());
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig {
            max_message_bytes: 2048,
            ..WorkspacesConfig::default()
        },
    );

    let project = unique("proj-rt-sym-cap");
    store.register_project(&project, None).await.unwrap();

    let target = "t".repeat(1024);
    let sym_id = try_compute_git_blob_hash(target.as_bytes()).unwrap();
    store.put_symlink(&project, &sym_id, &target).await.unwrap();

    // A single symlink entry fits comfortably inside the 2048-byte limit.
    let small_tree_id = vec![0x61; jj_server_common::TREE_ID_LENGTH];
    store
        .put_tree(
            &project,
            &small_tree_id,
            &[TreeEntry {
                name: "one".into(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::SymlinkId(sym_id.clone())),
                }),
                ..Default::default()
            }],
        )
        .await
        .unwrap();
    let ok = svc
        .read_tree(Request::new(ReadTreeRequest {
            project_id: project.clone(),
            tree_id: hex::encode(&small_tree_id),
            path: None,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(ok.entries.len(), 1);
    assert_eq!(ok.entries[0].symlink_target.len(), 1024);

    // Repeated references to the same symlink target must fail fast with ResourceExhausted.
    let big_tree_id = vec![0x62; jj_server_common::TREE_ID_LENGTH];
    let repeated_entries: Vec<TreeEntry> = (0..8)
        .map(|i| TreeEntry {
            name: format!("link-{i}"),
            value: Some(TreeValue {
                value: Some(tree_value::Value::SymlinkId(sym_id.clone())),
            }),
            ..Default::default()
        })
        .collect();
    store
        .put_tree(&project, &big_tree_id, &repeated_entries)
        .await
        .unwrap();

    let err = svc
        .read_tree(Request::new(ReadTreeRequest {
            project_id: project.clone(),
            tree_id: hex::encode(&big_tree_id),
            path: None,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);

    // Distinct large symlinks (>32) must also fail fast with ResourceExhausted during incremental
    // prefetch and short-circuit before fetching every symlink.
    let meta = Arc::new(GatedWalkMeta::new());
    let counted_store = Arc::new(CompositeStore::new(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    ));
    let counted_svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(counted_store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig {
            max_message_bytes: 10_000,
            ..WorkspacesConfig::default()
        },
    );
    let distinct_project = unique("proj-rt-distinct-sym-cap");
    counted_store
        .register_project(&distinct_project, None)
        .await
        .unwrap();

    const NUM_DISTINCT_SYMLINKS: usize = 80;
    let mut distinct_entries = Vec::with_capacity(NUM_DISTINCT_SYMLINKS);
    for i in 0..NUM_DISTINCT_SYMLINKS {
        let distinct_target = format!("target-{i:04}-{}", "z".repeat(1024));
        let distinct_sym_id = try_compute_git_blob_hash(distinct_target.as_bytes()).unwrap();
        counted_store
            .put_symlink(&distinct_project, &distinct_sym_id, &distinct_target)
            .await
            .unwrap();
        distinct_entries.push(TreeEntry {
            name: format!("sym-{i:02}"),
            value: Some(TreeValue {
                value: Some(tree_value::Value::SymlinkId(distinct_sym_id)),
            }),
            ..Default::default()
        });
    }
    let distinct_tree_id = vec![0x63; jj_server_common::TREE_ID_LENGTH];
    counted_store
        .put_tree(&distinct_project, &distinct_tree_id, &distinct_entries)
        .await
        .unwrap();

    meta.symlink_fetches
        .store(0, std::sync::atomic::Ordering::SeqCst);
    let distinct_err = counted_svc
        .read_tree(Request::new(ReadTreeRequest {
            project_id: distinct_project,
            tree_id: hex::encode(&distinct_tree_id),
            path: None,
        }))
        .await
        .unwrap_err();
    assert_eq!(distinct_err.code(), Code::ResourceExhausted);
    let fetches = meta
        .symlink_fetches
        .load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        fetches > 0 && fetches < NUM_DISTINCT_SYMLINKS,
        "expected incremental symlink prefetch to short-circuit before all {NUM_DISTINCT_SYMLINKS} fetches, got {fetches}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_scoped_caller_without_scope_rejected_on_read_rpcs() {
    use jj_server_common::v1::{ReadBlobRequest, ReadTreeRequest};

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-missing-scope");
    h.store.register_project(&project, None).await.unwrap();

    let commit_identity = TestIdentity {
        subject: "bot".into(),
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: true,
        kind: CallerKind::CommitScoped,
        ..TestIdentity::default()
    }
    .build();

    let mut tree_req = Request::new(ReadTreeRequest {
        project_id: project.clone(),
        tree_id: jj_server_common::EMPTY_TREE_ID_HEX.to_string(),
        path: None,
    });
    tree_req.extensions_mut().insert(commit_identity.clone());
    assert_eq!(
        h.svc.read_tree(tree_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    let mut blob_req = Request::new(ReadBlobRequest {
        project_id: project.clone(),
        object_id: "aa".repeat(jj_server_common::FILE_ID_LENGTH),
        offset: 0,
        length: 0,
        path: None,
    });
    blob_req.extensions_mut().insert(commit_identity.clone());
    assert_eq!(
        h.svc.read_blob(blob_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    let mut checkout_req = Request::new(CheckoutRequest {
        project_id: project,
        repo_id: String::new(),
        from_tree_id: String::new(),
        to_commit_id: hex::encode(jj_server_common::ROOT_COMMIT_ID_BYTES),
    });
    checkout_req.extensions_mut().insert(commit_identity);
    assert_eq!(
        h.svc.checkout(checkout_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repo_cache_defaults_to_disabled_and_invalidates_on_delete_when_enabled() {
    assert_eq!(WorkspacesConfig::default().repo_cache_entries, 0);

    let store = Arc::new(CompositeStore::in_memory());
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig {
            repo_cache_entries: 16,
            ..WorkspacesConfig::default()
        },
    );
    let admin = svc.admin_service(memory_info());
    let project = unique("proj-rc");
    let repo = unique("repo-rc");
    store.register_project(&project, None).await.unwrap();

    let ws = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;
    svc.query(Request::new(QueryRequest {
        workspace_id: ws.clone(),
        min_seq: 0,
        command: "status".into(),
        args: vec![],
        max_bytes: 0,
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    }))
    .await
    .unwrap();

    // Delete via Admin, recreate, and ensure no stale index ENOENT occurs.
    admin
        .delete_repository(Request::new(DeleteRepositoryRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
        }))
        .await
        .unwrap();
    let reopened = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project,
            repo_id: repo,
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reopened.workspace_id, ws);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repo_cache_isolates_callers_handles_consecutive_actions_and_backend_delete() {
    use jj_server_common::backend::DeleteRepositoryRequest as BackendDeleteRequest;
    use jj_server_common::backend::backend_service_server::BackendService as _;

    let store = Arc::new(CompositeStore::in_memory());
    let authorizer =
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled);
    let svc = JjServerWorkspacesService::new(
        authorizer.clone(),
        ServerMetrics::new(),
        WorkspacesConfig {
            repo_cache_entries: 16,
            ..WorkspacesConfig::default()
        },
    );
    let backend = crate::backend::JjServerBackendService::with_authorized_store(
        authorizer,
        ServerMetrics::new(),
    )
    .with_workspace_repo_cleanup(svc.repo_cleanup());

    let project = unique("proj-rc-iso");
    let repo = unique("repo-rc-iso");
    store.register_project(&project, None).await.unwrap();

    let caller_a = TestIdentity {
        subject: "actor/ns/alice".into(),
        actor_uid: Some("uid-a1".into()),
        actor_name: Some("alice".into()),
        atespace: Some("ns".into()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
        ..TestIdentity::default()
    }
    .build();
    // Same subject, author_name, and atespace as caller_a, differing only in actor_uid.
    let caller_diff_uid = TestIdentity {
        actor_uid: Some("uid-a2".into()),
        ..caller_a.to_test()
    }
    .build();
    // Same subject, actor_uid, and atespace as caller_diff_uid, differing only in actor_name.
    let caller_diff_name = TestIdentity {
        actor_name: Some("alice-alt".into()),
        ..caller_diff_uid.to_test()
    }
    .build();
    // Same author_name ("alice") and actor_uid as caller_a, differing in subject.
    let caller_same_author_diff_sub = TestIdentity {
        subject: "actor/ns/alice-other".into(),
        ..caller_a.to_test()
    }
    .build();

    let mut open_req = Request::new(OpenWorkspaceRequest {
        project_id: project.clone(),
        repo_id: repo.clone(),
        name: "default".into(),
        base_commit_id: String::new(),
    });
    open_req.extensions_mut().insert(caller_a.clone());
    let ws = svc
        .open_workspace(open_req)
        .await
        .unwrap()
        .into_inner()
        .workspace_id;

    let run_commit = |caller: CallerIdentity, msg: &str| {
        let svc = svc.clone();
        let ws = ws.clone();
        let msg = msg.to_string();
        async move {
            let mut req = Request::new(RunActionsRequest {
                workspace_id: ws,
                min_seq: 0,
                actions: vec![act(action::Action::Commit(CommitAction {
                    message: msg,
                    paths: vec![],
                }))],
                inline_changes: vec![],
                expected_wc_commit_id: String::new(),
            });
            req.extensions_mut().insert(caller);
            svc.run_actions(req).await.unwrap().into_inner()
        }
    };

    // Consecutive RunActions by the same caller hit RepoCache, advance CasOpHeadsStore,
    // and overwrite their LRU slots without leaking dead operation heads.
    let r1 = run_commit(caller_a.clone(), "alice 1").await;
    // Each publish caches the write entry and seeds the read entry: two slots per caller.
    assert_eq!(svc.inner.repo_cache.len(), 2);
    assert_eq!(svc.inner.repo_cache.hits(), 0);

    let r2 = run_commit(caller_a.clone(), "alice 2").await;
    assert_eq!(
        svc.inner.repo_cache.hits(),
        1,
        "2nd RunActions must hit RepoCache"
    );
    assert_eq!(
        svc.inner.repo_cache.len(),
        2,
        "advancing op_id must overwrite the LRU entries instead of leaking dead heads"
    );
    assert_ne!(r1.operation_id, r2.operation_id);

    let r3 = run_commit(caller_a.clone(), "alice 3").await;
    assert_eq!(
        svc.inner.repo_cache.hits(),
        2,
        "3rd RunActions must hit RepoCache"
    );
    assert_eq!(svc.inner.repo_cache.len(), 2);
    assert_ne!(r2.operation_id, r3.operation_id);

    let live_heads = store.get_op_heads(&repo).await.unwrap();
    assert_eq!(live_heads.len(), 1);
    assert_eq!(hex::encode(&live_heads[0]), r3.operation_id);
    let stored_c2 = store
        .get_commit(&project, &hex::decode(&r2.created_commit_id).unwrap())
        .await
        .unwrap();
    assert_eq!(
        stored_c2.parent_commit_ids,
        vec![hex::decode(&r1.created_commit_id).unwrap()],
        "cached commit must chain onto the previous commit via CasOpHeadsStore"
    );
    let stored_c3 = store
        .get_commit(&project, &hex::decode(&r3.created_commit_id).unwrap())
        .await
        .unwrap();
    assert_eq!(
        stored_c3.parent_commit_ids,
        vec![hex::decode(&r2.created_commit_id).unwrap()]
    );

    // Caller differing only in actor_uid must miss caller_a's entry and stamp its own actor_uid.
    let r_uid = run_commit(caller_diff_uid.clone(), "diff uid 1").await;
    assert_eq!(svc.inner.repo_cache.hits(), 2);
    assert_eq!(svc.inner.repo_cache.len(), 4);
    let r_uid_2 = run_commit(caller_diff_uid, "diff uid 2").await;
    assert_eq!(svc.inner.repo_cache.hits(), 3);
    assert_eq!(svc.inner.repo_cache.len(), 4);
    assert_ne!(r_uid.operation_id, r_uid_2.operation_id);

    // Caller differing only in actor_name must miss and stamp its own author name.
    let r_name = run_commit(caller_diff_name, "diff actor_name").await;
    assert_eq!(svc.inner.repo_cache.hits(), 3);
    assert_eq!(svc.inner.repo_cache.len(), 6);

    // Caller sharing author_name ("alice") with a different subject must miss and stamp its own actor-sub.
    let r_sub = run_commit(caller_same_author_diff_sub, "same author diff sub").await;
    assert_eq!(svc.inner.repo_cache.hits(), 3);
    assert_eq!(svc.inner.repo_cache.len(), 8);

    // Identities that differ only in their verified email (which will feed the Git author) or only
    // in their issuer (the same `sub` from another identity provider) never share a cached
    // repository.
    let caller_diff_email = TestIdentity {
        email: Some("alice@example.com".into()),
        ..caller_a.to_test()
    }
    .build();
    let _ = run_commit(caller_diff_email, "diff email").await;
    assert_eq!(svc.inner.repo_cache.hits(), 3);
    assert_eq!(svc.inner.repo_cache.len(), 10);
    let caller_diff_issuer = TestIdentity {
        issuer: Some("https://other-idp.example".into()),
        ..caller_a.to_test()
    }
    .build();
    let _ = run_commit(caller_diff_issuer, "diff issuer").await;
    assert_eq!(svc.inner.repo_cache.hits(), 3);
    assert_eq!(svc.inner.repo_cache.len(), 12);

    let stored_r1 = store
        .get_commit(&project, &hex::decode(&r1.created_commit_id).unwrap())
        .await
        .unwrap();
    let stored_r_uid = store
        .get_commit(&project, &hex::decode(&r_uid.created_commit_id).unwrap())
        .await
        .unwrap();
    let stored_r_name = store
        .get_commit(&project, &hex::decode(&r_name.created_commit_id).unwrap())
        .await
        .unwrap();
    let stored_r_sub = store
        .get_commit(&project, &hex::decode(&r_sub.created_commit_id).unwrap())
        .await
        .unwrap();

    assert_eq!(
        stored_r1
            .external_ids
            .get(ACTOR_UID_EXTERNAL_ID_KEY)
            .map(Vec::as_slice),
        Some(b"uid-a1".as_slice())
    );
    assert_eq!(
        stored_r_uid
            .external_ids
            .get(ACTOR_UID_EXTERNAL_ID_KEY)
            .map(Vec::as_slice),
        Some(b"uid-a2".as_slice())
    );
    let stored_r_name_wc = store
        .get_commit(&project, &hex::decode(&r_name.wc_commit_id).unwrap())
        .await
        .unwrap();
    assert_eq!(
        stored_r_name.committer.as_ref().map(|c| c.name.as_str()),
        Some("alice-alt")
    );
    assert_eq!(
        stored_r_name_wc.author.as_ref().map(|a| a.name.as_str()),
        Some("alice-alt")
    );
    assert_eq!(
        stored_r_sub
            .external_ids
            .get(ACTOR_SUB_EXTERNAL_ID_KEY)
            .map(Vec::as_slice),
        Some(b"actor/ns/alice-other".as_slice())
    );

    // BackendService::delete_repository invokes WorkspaceRepoCleanup, evicts all callers,
    // and lets a subsequent reopen succeed cleanly.
    backend
        .delete_repository(Request::new(BackendDeleteRequest {
            repo_id: repo.clone(),
            project_id: Some(project.clone()),
        }))
        .await
        .unwrap();
    assert_eq!(svc.inner.repo_cache.len(), 0);
    let reopened = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project,
            repo_id: repo,
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reopened.workspace_id, ws);
}

// Note: When `expected_project` is `None` and `live_project` is `Ok(None)`,
// `cleanup_deleted_repo_locked` calls `RepoCache::invalidate_repo` unconditionally (evicting all
// cached projects for `repo_id`), whereas `candidate_projects` disambiguates same-project vs
// cross-project re-registration when `live_project` is `Ok(Some(live))`. This test verifies that
// both delete services re-resolve the rebound project under the repo lock, delete the rebound
// repo, and leave `RepoCache` clean.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_repository_reresolves_rebound_project_under_lock() {
    use jj_server_common::backend::DeleteRepositoryRequest as BackendDeleteRequest;
    use jj_server_common::backend::backend_service_server::BackendService as _;

    let store = Arc::new(CompositeStore::in_memory());
    let authorizer =
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled);
    let svc = JjServerWorkspacesService::new(
        authorizer.clone(),
        ServerMetrics::new(),
        WorkspacesConfig {
            repo_cache_entries: 16,
            ..WorkspacesConfig::default()
        },
    );
    let admin = svc.admin_service(memory_info());
    let cleanup = svc.repo_cleanup();
    let backend = crate::backend::JjServerBackendService::with_authorized_store(
        authorizer,
        ServerMetrics::new(),
    )
    .with_workspace_repo_cleanup(cleanup.clone());

    let proj_a = unique("proj-rebind-a");
    let proj_b = unique("proj-rebind-b");
    store.register_project(&proj_a, None).await.unwrap();
    store.register_project(&proj_b, None).await.unwrap();

    // 1) BackendService::delete_repository re-resolves project after acquiring delete lock
    // and evicts the rebound project's RepoCache entry.
    let repo_backend = unique("repo-rebind-be");
    store
        .register_repo_in_project(&repo_backend, Some(&proj_a), None)
        .await
        .unwrap();
    let guard = cleanup.lock_repo_for_delete(&repo_backend).await.unwrap();
    let backend_clone = backend.clone();
    let repo_be_clone = repo_backend.clone();
    let del_task = tokio::spawn(async move {
        backend_clone
            .delete_repository(Request::new(BackendDeleteRequest {
                repo_id: repo_be_clone,
                project_id: None,
            }))
            .await
    });
    // Let the spawned delete run its pre-lock resolve_repo_project and park on the mutex.
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;
    assert!(!del_task.is_finished());

    // Rebind the repo to proj_b and populate proj_b's RepoCache entry via read-only load.
    assert!(
        store
            .delete_repository(&repo_backend, Some(&proj_a))
            .await
            .unwrap()
    );
    store
        .register_repo_in_project(&repo_backend, Some(&proj_b), None)
        .await
        .unwrap();
    let ctx_be_b = svc
        .read_context(None, &repo_backend, "seed rebound cache")
        .await
        .unwrap();
    super::engine::run_jj_blocking(move || async move {
        ctx_be_b.load_single_head_readonly().await?;
        Ok(())
    })
    .await
    .unwrap();
    assert!(
        svc.inner
            .repo_cache
            .contains_repo_project(&proj_b, &repo_backend)
    );
    drop(guard);

    let resp = del_task.await.unwrap().unwrap().into_inner();
    assert!(resp.existed);
    assert!(
        !svc.inner
            .repo_cache
            .contains_repo_project(&proj_b, &repo_backend),
        "BackendService::delete_repository must evict the rebound project's RepoCache entry"
    );

    // 2) JjServerAdminService::delete_repository re-resolves project after acquiring write lock
    // and evicts the rebound project's RepoCache entry.
    let repo_admin = unique("repo-rebind-adm");
    store
        .register_repo_in_project(&repo_admin, Some(&proj_a), None)
        .await
        .unwrap();
    let guard = svc
        .inner
        .repo_write_locks
        .lock_repo_write(&repo_admin)
        .await
        .unwrap();
    let admin_clone = admin.clone();
    let repo_adm_clone = repo_admin.clone();
    let admin_del_task = tokio::spawn(async move {
        admin_clone
            .delete_repository(Request::new(DeleteRepositoryRequest {
                repo_id: repo_adm_clone,
                project_id: String::new(),
            }))
            .await
    });
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;
    assert!(!admin_del_task.is_finished());

    assert!(
        store
            .delete_repository(&repo_admin, Some(&proj_a))
            .await
            .unwrap()
    );
    store
        .register_repo_in_project(&repo_admin, Some(&proj_b), None)
        .await
        .unwrap();
    let ctx_adm_b = svc
        .read_context(None, &repo_admin, "seed rebound cache")
        .await
        .unwrap();
    super::engine::run_jj_blocking(move || async move {
        ctx_adm_b.load_single_head_readonly().await?;
        Ok(())
    })
    .await
    .unwrap();
    assert!(
        svc.inner
            .repo_cache
            .contains_repo_project(&proj_b, &repo_admin)
    );
    drop(guard);

    let admin_resp = admin_del_task.await.unwrap().unwrap().into_inner();
    assert!(admin_resp.deleted);
    assert!(
        !svc.inner
            .repo_cache
            .contains_repo_project(&proj_b, &repo_admin),
        "Admin::delete_repository must evict the rebound project's RepoCache entry"
    );
}

#[test]
fn args_may_contain_commit_hex_matches_only_full_length_hex_runs() {
    let full_lower = "0123456789abcdef".repeat(2) + "01234567";
    let full_upper = full_lower.to_ascii_uppercase();
    assert_eq!(full_lower.len(), jj_server_common::COMMIT_ID_LENGTH * 2);

    assert!(!super::args_may_contain_commit_hex(&[]));
    assert!(!super::args_may_contain_commit_hex(&[
        "status".into(),
        "-r".into(),
        "@ | main".into(),
    ]));
    assert!(!super::args_may_contain_commit_hex(&[
        "-r".into(),
        full_lower[..full_lower.len() - 1].into(),
    ]));
    // Non-hex character splitting two 20-char runs must not match.
    assert!(!super::args_may_contain_commit_hex(&[format!(
        "{}g{}",
        &full_lower[..20],
        &full_lower[20..]
    )]));

    assert!(super::args_may_contain_commit_hex(std::slice::from_ref(
        &full_lower
    )));
    assert!(super::args_may_contain_commit_hex(std::slice::from_ref(
        &full_upper
    )));
    assert!(super::args_may_contain_commit_hex(&[
        "-r".into(),
        format!("ancestors({full_lower}, 2)"),
    ]));
    assert!(super::args_may_contain_commit_hex(&[format!(
        "--from={full_upper}"
    )]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repo_cache_respects_epoch_in_cache_repo() {
    let store = Arc::new(CompositeStore::in_memory());
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig {
            repo_cache_entries: 16,
            ..WorkspacesConfig::default()
        },
    );
    let project = unique("proj-epoch");
    let repo = unique("repo-epoch");
    store.register_project(&project, None).await.unwrap();

    let ws = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;

    let run_commit = |msg: &str| {
        let svc = svc.clone();
        let ws = ws.clone();
        let msg = msg.to_string();
        async move {
            svc.run_actions(Request::new(RunActionsRequest {
                workspace_id: ws,
                min_seq: 0,
                actions: vec![act(action::Action::Commit(CommitAction {
                    message: msg,
                    paths: vec![],
                }))],
                inline_changes: vec![],
                expected_wc_commit_id: String::new(),
            }))
            .await
        }
    };

    // Populate RepoCache and verify steady-state hit.
    run_commit("first commit").await.unwrap();
    assert_eq!(svc.inner.repo_cache.len(), 2);
    let hits_before = svc.inner.repo_cache.hits();
    run_commit("steady state hit").await.unwrap();
    assert_eq!(svc.inner.repo_cache.hits(), hits_before + 1);

    // Verify ctx.cache_repo refuses to re-insert across an invalidation epoch bump.
    let ctx = svc.write_context(None, &repo, "epoch check").await.unwrap();
    let stale_epoch = ctx.cache_epoch();
    let loaded = super::engine::run_jj_blocking({
        let ctx = ctx.clone();
        move || async move {
            let r = ctx.load_single_head_readonly().await?;
            // Bump epoch while holding the loaded repo.
            ctx.repo_cache().invalidate_repo(ctx.repo_id());
            assert_eq!(ctx.repo_cache().len(), 0);
            ctx.cache_repo(&r, stale_epoch);
            assert_eq!(
                ctx.repo_cache().len(),
                0,
                "cache_repo must not re-insert after epoch bump"
            );
            Ok(())
        }
    })
    .await;
    loaded.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_repository_cleanup_scopes_projects_and_guards_metrics_on_nonexistent() {
    use jj_server_common::backend::DeleteRepositoryRequest as BackendDeleteRequest;
    use jj_server_common::backend::backend_service_server::BackendService as _;

    let store = Arc::new(CompositeStore::in_memory());
    let authorizer =
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled);
    let metrics = ServerMetrics::new();
    let svc = JjServerWorkspacesService::new(
        authorizer.clone(),
        metrics.clone(),
        WorkspacesConfig {
            repo_cache_entries: 16,
            ..WorkspacesConfig::default()
        },
    );
    let admin = svc.admin_service(memory_info());
    let cleanup = svc.repo_cleanup();
    let backend_metrics = ServerMetrics::new();
    let backend = crate::backend::JjServerBackendService::with_authorized_store(
        authorizer,
        backend_metrics.clone(),
    )
    .with_workspace_repo_cleanup(cleanup.clone());

    let proj_a = unique("proj-scope-a");
    let proj_b = unique("proj-scope-b");
    store.register_project(&proj_a, None).await.unwrap();
    store.register_project(&proj_b, None).await.unwrap();

    // 1) Admin & Backend delete_repository on a non-existent repo must not clear active_workspaces.
    let ghost_repo = unique("repo-ghost");
    metrics.record_workspace_upsert(&ghost_repo, "default");
    backend_metrics.record_workspace_upsert(&ghost_repo, "default");
    assert_eq!(metrics.snapshot().active_workspaces, 1);
    assert_eq!(backend_metrics.snapshot().active_workspaces, 1);
    let resp = admin
        .delete_repository(Request::new(DeleteRepositoryRequest {
            project_id: proj_a.clone(),
            repo_id: ghost_repo.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(!resp.deleted);
    assert_eq!(
        metrics.snapshot().active_workspaces,
        1,
        "Admin deleted=false must not invoke record_repository_deleted"
    );
    let backend_ghost = backend
        .delete_repository(Request::new(BackendDeleteRequest {
            repo_id: ghost_repo,
            project_id: Some(proj_a.clone()),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(!backend_ghost.existed);
    assert_eq!(
        backend_metrics.snapshot().active_workspaces,
        1,
        "Backend existed=false must not invoke record_repository_deleted"
    );

    // 2) Project mismatch on Admin & Backend delete must preserve live proj_b cache.
    let repo_mismatch = unique("repo-mismatch");
    let ws_b = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: proj_b.clone(),
            repo_id: repo_mismatch.clone(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;
    svc.query(Request::new(QueryRequest {
        workspace_id: ws_b.clone(),
        min_seq: 0,
        command: "status".into(),
        args: vec![],
        max_bytes: 0,
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    }))
    .await
    .unwrap();
    let cache_len_before = svc.inner.repo_cache.len();
    assert!(cache_len_before >= 1);
    assert!(
        svc.inner
            .repo_cache
            .contains_repo_project(&proj_b, &repo_mismatch)
    );

    let err_admin = admin
        .delete_repository(Request::new(DeleteRepositoryRequest {
            project_id: proj_a.clone(),
            repo_id: repo_mismatch.clone(),
        }))
        .await
        .expect_err("Admin delete with mismatched project_id must fail");
    assert_eq!(err_admin.code(), Code::FailedPrecondition);
    assert!(
        svc.inner
            .repo_cache
            .contains_repo_project(&proj_b, &repo_mismatch),
        "mismatched Admin delete must not evict proj_b live cache entry"
    );
    assert_eq!(svc.inner.repo_cache.len(), cache_len_before);

    let err_backend = backend
        .delete_repository(Request::new(BackendDeleteRequest {
            repo_id: repo_mismatch.clone(),
            project_id: Some(proj_a.clone()),
        }))
        .await
        .expect_err("Backend delete with mismatched project_id must fail");
    assert_eq!(err_backend.code(), Code::FailedPrecondition);
    assert!(
        svc.inner
            .repo_cache
            .contains_repo_project(&proj_b, &repo_mismatch),
        "mismatched Backend delete must not evict proj_b live cache entry"
    );
    assert_eq!(svc.inner.repo_cache.len(), cache_len_before);

    // 3) Cleanup must evict stale proj_a RepoCache entries without evicting a live proj_b
    // RepoCache entry when the repo was concurrently re-registered under proj_b.
    let repo_rereg = unique("repo-rereg");
    let ws_rereg_a = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: proj_a.clone(),
            repo_id: repo_rereg.clone(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;
    svc.query(Request::new(QueryRequest {
        workspace_id: ws_rereg_a,
        min_seq: 0,
        command: "status".into(),
        args: vec![],
        max_bytes: 0,
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    }))
    .await
    .unwrap();
    assert!(
        svc.inner
            .repo_cache
            .contains_repo_project(&proj_a, &repo_rereg)
    );
    // Simulate remote deletion in proj_a + re-registration in proj_b (bypassing local cleanup).
    assert!(
        store
            .delete_repository(&repo_rereg, Some(&proj_a))
            .await
            .unwrap()
    );
    let ws_rereg_b = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: proj_b.clone(),
            repo_id: repo_rereg.clone(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;
    svc.query(Request::new(QueryRequest {
        workspace_id: ws_rereg_b,
        min_seq: 0,
        command: "status".into(),
        args: vec![],
        max_bytes: 0,
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    }))
    .await
    .unwrap();
    assert!(
        svc.inner
            .repo_cache
            .contains_repo_project(&proj_a, &repo_rereg)
    );
    assert!(
        svc.inner
            .repo_cache
            .contains_repo_project(&proj_b, &repo_rereg)
    );

    let guard = cleanup.lock_repo_for_delete(&repo_rereg).await.unwrap();
    cleanup
        .cleanup_deleted_repo_locked(
            &guard,
            &repo_rereg,
            true,
            Some(&proj_a),
            &[proj_a.clone(), proj_b.clone()],
        )
        .await;
    drop(guard);
    assert!(
        !svc.inner
            .repo_cache
            .contains_repo_project(&proj_a, &repo_rereg),
        "stale proj_a cache entry must be evicted"
    );
    assert!(
        svc.inner
            .repo_cache
            .contains_repo_project(&proj_b, &repo_rereg),
        "live proj_b cache entry must NOT be evicted during proj_a cleanup"
    );

    // Same protection when expected_project is None and repo is currently live in proj_b.
    let stale_ctx_a = super::engine::RepoContext::for_test(
        store.clone(),
        proj_a.clone(),
        repo_rereg.clone(),
        None,
        Arc::clone(&svc.inner.repo_cache),
        crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        ServerMetrics::new(),
    );
    let live_ctx_b = svc
        .read_context(None, &repo_rereg, "grab handle for stale seed")
        .await
        .unwrap();
    let epoch_now = live_ctx_b.cache_epoch();
    super::engine::run_jj_blocking(move || async move {
        let live_repo = live_ctx_b.load_single_head_readonly().await?;
        stale_ctx_a.cache_repo(&live_repo, epoch_now);
        Ok(())
    })
    .await
    .unwrap();
    assert!(
        svc.inner
            .repo_cache
            .contains_repo_project(&proj_a, &repo_rereg)
    );

    let guard = cleanup.lock_repo_for_delete(&repo_rereg).await.unwrap();
    cleanup
        .cleanup_deleted_repo_locked(
            &guard,
            &repo_rereg,
            true,
            None,
            std::slice::from_ref(&proj_a),
        )
        .await;
    drop(guard);
    assert!(
        !svc.inner
            .repo_cache
            .contains_repo_project(&proj_a, &repo_rereg),
        "stale proj_a cache entry must be evicted when expected_project is None"
    );
    assert!(
        svc.inner
            .repo_cache
            .contains_repo_project(&proj_b, &repo_rereg),
        "live proj_b cache entry must NOT be evicted when repo is currently live in proj_b"
    );

    // 4) Idempotent Backend delete with explicit expected_project_id still evicts stale RepoCache
    // entry when repo was already deleted on another replica (pre_lock=None, post_lock=None).
    let repo_idem = unique("repo-idem");
    let ws_idem = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: proj_a.clone(),
            repo_id: repo_idem.clone(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;
    svc.query(Request::new(QueryRequest {
        workspace_id: ws_idem,
        min_seq: 0,
        command: "status".into(),
        args: vec![],
        max_bytes: 0,
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    }))
    .await
    .unwrap();
    assert!(
        svc.inner
            .repo_cache
            .contains_repo_project(&proj_a, &repo_idem)
    );
    // Delete directly in store (simulating another replica deleting it).
    assert!(
        store
            .delete_repository(&repo_idem, Some(&proj_a))
            .await
            .unwrap()
    );
    let idem_resp = backend
        .delete_repository(Request::new(BackendDeleteRequest {
            repo_id: repo_idem.clone(),
            project_id: Some(proj_a.clone()),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(!idem_resp.existed);
    assert!(
        !svc.inner
            .repo_cache
            .contains_repo_project(&proj_a, &repo_idem),
        "idempotent Backend delete with expected_project_id must evict stale RepoCache entry"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repo_cache_divergent_merge_rebinds_operation_to_bounded_op_store() {
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo::Repo as _;

    let store = Arc::new(CompositeStore::in_memory());
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig {
            repo_cache_entries: 16,
            ..WorkspacesConfig::default()
        },
    );
    let project = unique("proj-div-rebind");
    let repo = unique("repo-div-rebind");
    store.register_project(&project, None).await.unwrap();

    svc.open_workspace(Request::new(OpenWorkspaceRequest {
        project_id: project.clone(),
        repo_id: repo.clone(),
        name: "default".into(),
        base_commit_id: String::new(),
    }))
    .await
    .unwrap();

    let ctx = svc
        .write_context(None, &repo, "divergent merge rebind check")
        .await
        .unwrap();

    super::engine::run_jj_blocking(move || async move {
        let base = ctx.load_single_head_readonly().await?;
        let root_id = base.store().root_commit_id().clone();
        let empty_tree =
            MergedTree::resolved(base.store().clone(), base.store().empty_tree_id().clone());

        let mut tx1 = base.start_transaction();
        tx1.repo_mut()
            .new_commit(vec![root_id.clone()], empty_tree.clone())
            .set_description("divergent side 1")
            .write()
            .await
            .unwrap();
        let _repo1 = tx1.commit("side 1").await.unwrap();

        let mut tx2 = base.start_transaction();
        tx2.repo_mut()
            .new_commit(vec![root_id], empty_tree)
            .set_description("divergent side 2")
            .write()
            .await
            .unwrap();
        let repo2 = tx2.write("side 2").await.unwrap().leave_unpublished();
        ctx.raw_store_for_test()
            .update_op_heads_for_project(
                ctx.repo_id(),
                ctx.project_id(),
                &[],
                repo2.op_id().as_bytes(),
            )
            .await
            .unwrap();

        assert_eq!(
            ctx.raw_store_for_test()
                .get_op_heads_for_project(ctx.repo_id(), ctx.project_id())
                .await
                .unwrap()
                .len(),
            2,
            "precondition: repository must have 2 divergent operation heads"
        );

        let merged = ctx.load_at_single_head().await?;
        assert_eq!(
            ctx.raw_store_for_test()
                .get_op_heads_for_project(ctx.repo_id(), ctx.project_id())
                .await
                .unwrap()
                .len(),
            1,
            "load_at_single_head must merge divergent heads down to 1"
        );
        assert!(
            Arc::ptr_eq(&merged.operation().op_store(), merged.op_store()),
            "merged repo operation must be rebound to pinned_loader's bounded op_store"
        );

        let hits_before = ctx.repo_cache().hits();
        let cached = ctx.load_single_head_readonly().await?;
        assert_eq!(
            ctx.repo_cache().hits(),
            hits_before + 1,
            "divergent merge must populate RepoCache for subsequent loads"
        );
        assert!(Arc::ptr_eq(&cached, &merged));
        assert!(
            Arc::ptr_eq(&cached.operation().op_store(), cached.op_store()),
            "cached repo operation must point to pinned_loader's bounded op_store"
        );
        Ok(())
    })
    .await
    .unwrap();
}

struct SilentReadGate {
    armed: std::sync::atomic::AtomicBool,
    released: std::sync::atomic::AtomicBool,
    entered: tokio::sync::Notify,
    waker: std::sync::Mutex<Option<std::task::Waker>>,
}

impl SilentReadGate {
    fn new() -> Self {
        Self {
            armed: std::sync::atomic::AtomicBool::new(false),
            released: std::sync::atomic::AtomicBool::new(false),
            entered: tokio::sync::Notify::new(),
            waker: std::sync::Mutex::new(None),
        }
    }

    fn arm(&self) {
        self.waker.lock().unwrap().take();
        self.released
            .store(false, std::sync::atomic::Ordering::SeqCst);
        self.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn release_and_wake(&self) {
        self.released
            .store(true, std::sync::atomic::Ordering::SeqCst);
        if let Some(waker) = self.waker.lock().unwrap().take() {
            waker.wake();
        }
    }

    async fn maybe_pause(&self) {
        use std::sync::atomic::Ordering;
        if !self.armed.swap(false, Ordering::SeqCst) {
            return;
        }
        let mut notified = false;
        std::future::poll_fn(|cx| {
            if self.released.load(Ordering::SeqCst) {
                return std::task::Poll::Ready(());
            }
            *self.waker.lock().unwrap() = Some(cx.waker().clone());
            if !notified {
                notified = true;
                self.entered.notify_one();
            }
            std::task::Poll::Pending
        })
        .await;
    }
}

struct GatedSqliteMeta {
    inner: SqliteMetadataStore,
    commit_gate: SilentReadGate,
    tree_gate: SilentReadGate,
}

#[tonic::async_trait]
impl MetadataStore for GatedSqliteMeta {
    fn backend_name(&self) -> &'static str {
        "gated-sqlite"
    }
    async fn ping(&self) -> crate::store::StoreResult<()> {
        self.inner.ping().await
    }
    async fn register_project(
        &self,
        project_id: &str,
        name: Option<&str>,
    ) -> crate::store::StoreResult<()> {
        self.inner.register_project(project_id, name).await
    }
    async fn is_project_registered(&self, project_id: &str) -> crate::store::StoreResult<bool> {
        self.inner.is_project_registered(project_id).await
    }
    async fn get_repo_project_id(
        &self,
        repo_id: &str,
    ) -> crate::store::StoreResult<Option<String>> {
        self.inner.get_repo_project_id(repo_id).await
    }
    async fn get_repo_project_and_op_heads(
        &self,
        repo_id: &str,
    ) -> crate::store::StoreResult<(String, Vec<crate::store::OpId>)> {
        self.inner.get_repo_project_and_op_heads(repo_id).await
    }
    async fn register_repo_in_project(
        &self,
        repo_id: &str,
        project_id: &str,
        name: Option<&str>,
    ) -> crate::store::StoreResult<String> {
        self.inner
            .register_repo_in_project(repo_id, project_id, name)
            .await
    }
    async fn delete_repository(
        &self,
        repo_id: &str,
        expected_project_id: Option<&str>,
    ) -> crate::store::StoreResult<bool> {
        self.inner
            .delete_repository(repo_id, expected_project_id)
            .await
    }
    async fn get_commit(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::backend::Commit>> {
        self.commit_gate.maybe_pause().await;
        self.inner.get_commit(project_id, commit_id).await
    }
    async fn get_commit_generation(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> crate::store::StoreResult<Option<u64>> {
        self.inner
            .get_commit_generation(project_id, commit_id)
            .await
    }
    async fn put_commit(
        &self,
        project_id: &str,
        commit_id: &[u8],
        commit: &jj_server_common::backend::Commit,
        generation: u64,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_commit(project_id, commit_id, commit, generation)
            .await
    }
    async fn list_commit_ids(
        &self,
        project_id: &str,
        after_commit_id: Option<&[u8]>,
        limit: usize,
    ) -> crate::store::StoreResult<Vec<crate::store::CommitId>> {
        self.inner
            .list_commit_ids(project_id, after_commit_id, limit)
            .await
    }
    async fn current_commit_watermark(
        &self,
        project_id: &str,
    ) -> crate::store::StoreResult<Vec<u8>> {
        self.inner.current_commit_watermark(project_id).await
    }
    async fn list_commit_ids_since(
        &self,
        project_id: &str,
        since_token: &[u8],
        limit: usize,
    ) -> crate::store::StoreResult<(Vec<crate::store::CommitId>, Vec<u8>, bool)> {
        self.inner
            .list_commit_ids_since(project_id, since_token, limit)
            .await
    }
    async fn resolve_commit_id_prefix(
        &self,
        project_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::CommitId>> {
        self.inner
            .resolve_commit_id_prefix(project_id, min_id, max_id)
            .await
    }
    async fn get_tree(
        &self,
        project_id: &str,
        tree_id: &[u8],
    ) -> crate::store::StoreResult<Option<Vec<jj_server_common::backend::TreeEntry>>> {
        self.tree_gate.maybe_pause().await;
        self.inner.get_tree(project_id, tree_id).await
    }
    async fn put_tree(
        &self,
        project_id: &str,
        tree_id: &[u8],
        entries: &[jj_server_common::backend::TreeEntry],
    ) -> crate::store::StoreResult<()> {
        self.inner.put_tree(project_id, tree_id, entries).await
    }
    async fn find_existing_trees(
        &self,
        project_id: &str,
        tree_ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<std::collections::HashSet<Vec<u8>>> {
        self.inner.find_existing_trees(project_id, tree_ids).await
    }
    async fn get_symlink(
        &self,
        project_id: &str,
        symlink_id: &[u8],
    ) -> crate::store::StoreResult<Option<String>> {
        self.inner.get_symlink(project_id, symlink_id).await
    }
    async fn put_symlink(
        &self,
        project_id: &str,
        symlink_id: &[u8],
        target: &str,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_symlink(project_id, symlink_id, target).await
    }
    async fn find_existing_symlinks(
        &self,
        project_id: &str,
        symlink_ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<std::collections::HashSet<Vec<u8>>> {
        self.inner
            .find_existing_symlinks(project_id, symlink_ids)
            .await
    }
    async fn get_blob_record(
        &self,
        project_id: &str,
        blob_id: &[u8],
    ) -> crate::store::StoreResult<Option<crate::store::BlobRecord>> {
        self.inner.get_blob_record(project_id, blob_id).await
    }
    async fn get_blob_sizes_batch(
        &self,
        project_id: &str,
        blob_ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<std::collections::HashMap<Vec<u8>, u64>> {
        self.inner.get_blob_sizes_batch(project_id, blob_ids).await
    }
    async fn get_global_blob_record(
        &self,
        blob_id: &[u8],
    ) -> crate::store::StoreResult<Option<crate::store::BlobRecord>> {
        self.inner.get_global_blob_record(blob_id).await
    }
    async fn put_blob_record(
        &self,
        project_id: &str,
        record: &crate::store::BlobRecord,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_blob_record(project_id, record).await
    }
    async fn add_blob_replica_location(
        &self,
        blob_id: &[u8],
        location: &str,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .add_blob_replica_location(blob_id, location)
            .await
    }
    async fn get_operation(
        &self,
        repo_id: &str,
        op_id: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::op_store::Operation>> {
        self.inner.get_operation(repo_id, op_id).await
    }
    async fn get_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        op_id: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::op_store::Operation>> {
        self.inner
            .get_operation_for_project(repo_id, expected_project_id, op_id)
            .await
    }
    async fn put_operation(
        &self,
        repo_id: &str,
        op_id: &[u8],
        op: &jj_server_common::op_store::Operation,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_operation(repo_id, op_id, op).await
    }
    async fn put_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        op_id: &[u8],
        op: &jj_server_common::op_store::Operation,
        require_dependencies_exist: bool,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_operation_for_project(
                repo_id,
                expected_project_id,
                op_id,
                op,
                require_dependencies_exist,
            )
            .await
    }
    async fn resolve_operation_id_prefix(
        &self,
        repo_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .resolve_operation_id_prefix(repo_id, min_id, max_id)
            .await
    }
    async fn resolve_operation_id_prefix_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .resolve_operation_id_prefix_for_project(repo_id, expected_project_id, min_id, max_id)
            .await
    }
    async fn get_view(
        &self,
        repo_id: &str,
        view_id: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::op_store::View>> {
        self.inner.get_view(repo_id, view_id).await
    }
    async fn get_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
    ) -> crate::store::StoreResult<Option<jj_server_common::op_store::View>> {
        self.inner
            .get_view_for_project(repo_id, expected_project_id, view_id)
            .await
    }
    async fn has_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
    ) -> crate::store::StoreResult<bool> {
        self.inner
            .has_view_for_project(repo_id, expected_project_id, view_id)
            .await
    }
    async fn put_view(
        &self,
        repo_id: &str,
        view_id: &[u8],
        view: &jj_server_common::op_store::View,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_view(repo_id, view_id, view).await
    }
    async fn put_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
        view: &jj_server_common::op_store::View,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_view_for_project(repo_id, expected_project_id, view_id, view)
            .await
    }
    async fn get_op_heads(
        &self,
        repo_id: &str,
    ) -> crate::store::StoreResult<Option<Vec<crate::store::OpId>>> {
        self.inner.get_op_heads(repo_id).await
    }
    async fn update_op_heads(
        &self,
        repo_id: &str,
        old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> crate::store::StoreResult<crate::store::HeadsUpdate> {
        self.inner.update_op_heads(repo_id, old_ids, new_id).await
    }
    async fn update_op_heads_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        old_head_ids: &[Vec<u8>],
        new_head_id: &[u8],
        require_op_exists: bool,
    ) -> crate::store::StoreResult<crate::store::HeadsUpdate> {
        self.inner
            .update_op_heads_for_project(
                repo_id,
                expected_project_id,
                old_head_ids,
                new_head_id,
                require_op_exists,
            )
            .await
    }
    async fn publish_operation_atomic(
        &self,
        repo_id: &str,
        view_id: &[u8],
        view: &jj_server_common::op_store::View,
        op_id: &[u8],
        op: &jj_server_common::op_store::Operation,
        old_ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<crate::store::HeadsUpdate> {
        self.inner
            .publish_operation_atomic(repo_id, view_id, view, op_id, op, old_ids)
            .await
    }
    async fn publish_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
        view: &jj_server_common::op_store::View,
        op_id: &[u8],
        op: &jj_server_common::op_store::Operation,
        old_op_head_ids: &[Vec<u8>],
        require_dependencies_exist: bool,
    ) -> crate::store::StoreResult<crate::store::HeadsUpdate> {
        self.inner
            .publish_operation_for_project(
                repo_id,
                expected_project_id,
                view_id,
                view,
                op_id,
                op,
                old_op_head_ids,
                require_dependencies_exist,
            )
            .await
    }
    async fn compare_and_swap_op_heads(
        &self,
        repo_id: &str,
        expected_old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> crate::store::StoreResult<()> {
        self.inner
            .compare_and_swap_op_heads(repo_id, expected_old_ids, new_id)
            .await
    }
    async fn update_op_heads_cas_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        expected_exact_heads: &[Vec<u8>],
        new_head_id: &[u8],
        require_op_exists: bool,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .update_op_heads_cas_for_project(
                repo_id,
                expected_project_id,
                expected_exact_heads,
                new_head_id,
                require_op_exists,
            )
            .await
    }
    async fn get_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> crate::store::StoreResult<Option<jj_server_common::workspace::WorkspaceState>> {
        self.inner.get_workspace(repo_id, workspace_name).await
    }
    async fn get_repo_project_and_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> crate::store::StoreResult<
        Option<(String, Option<jj_server_common::workspace::WorkspaceState>)>,
    > {
        self.inner
            .get_repo_project_and_workspace(repo_id, workspace_name)
            .await
    }
    async fn put_workspace_cas(
        &self,
        workspace: &jj_server_common::workspace::WorkspaceState,
        expected_operation_id: Option<&[u8]>,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_workspace_cas(workspace, expected_operation_id)
            .await
    }
    async fn put_workspace_cas_for_project(
        &self,
        expected_project_id: &str,
        workspace: &jj_server_common::workspace::WorkspaceState,
        expected_operation_id: Option<&[u8]>,
        require_operation_exists: bool,
        receipt: Option<&crate::store::RequestReceipt>,
    ) -> crate::store::StoreResult<crate::store::Receipted<()>> {
        self.inner
            .put_workspace_cas_for_project(
                expected_project_id,
                workspace,
                expected_operation_id,
                require_operation_exists,
                receipt,
            )
            .await
    }
    async fn list_workspaces(
        &self,
        repo_id: &str,
    ) -> crate::store::StoreResult<Vec<jj_server_common::workspace::WorkspaceState>> {
        self.inner.list_workspaces(repo_id).await
    }
    async fn list_workspaces_page_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        after_workspace_name: Option<&str>,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> crate::store::StoreResult<(Vec<jj_server_common::workspace::WorkspaceState>, bool)> {
        self.inner
            .list_workspaces_page_for_project(
                repo_id,
                expected_project_id,
                after_workspace_name,
                limit,
                max_bytes,
            )
            .await
    }
    async fn delete_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> crate::store::StoreResult<bool> {
        self.inner.delete_workspace(repo_id, workspace_name).await
    }
    async fn delete_workspace_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        workspace_name: &str,
        receipt: Option<&crate::store::RequestReceipt>,
    ) -> crate::store::StoreResult<crate::store::Receipted<bool>> {
        self.inner
            .delete_workspace_for_project(repo_id, expected_project_id, workspace_name, receipt)
            .await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repo_cache_shared_store_reads_do_not_inherit_short_waiter_deadline() {
    use std::time::{Duration, Instant};

    use jj_lib::backend::{CopyId, TreeValue};
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;
    use jj_lib::repo::Repo as _;
    use jj_lib::repo_path::{RepoPath, RepoPathBuf};

    let dir = tempfile::tempdir().unwrap();
    let sqlite = SqliteMetadataStore::open(&dir.path().join("meta.db")).unwrap();
    let meta = Arc::new(GatedSqliteMeta {
        inner: sqlite,
        commit_gate: SilentReadGate::new(),
        tree_gate: SilentReadGate::new(),
    });
    let blobs = Arc::new(crate::store::MemoryBlobStore::new());
    let store = Arc::new(CompositeStore::new(meta.clone(), blobs));
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig {
            repo_cache_entries: 16,
            ..WorkspacesConfig::default()
        },
    );
    let project = unique("proj-cached-dl");
    let repo = unique("repo-cached-dl");
    store.register_project(&project, None).await.unwrap();

    svc.open_workspace(Request::new(OpenWorkspaceRequest {
        project_id: project.clone(),
        repo_id: repo.clone(),
        name: "default".into(),
        base_commit_id: String::new(),
    }))
    .await
    .unwrap();

    let ctx = svc
        .write_context(None, &repo, "cached store deadline isolation check")
        .await
        .unwrap();

    let (commit_id, tree_id) = {
        let base = ctx.load_at_single_head().await.unwrap();
        let mut tx = base.start_transaction();
        let jj_store = tx.repo().store().clone();
        let root_id = jj_store.root_commit_id().clone();
        let path = RepoPath::from_internal_string("hello.txt").unwrap();
        let file_id = jj_store
            .write_file(path, &mut &b"hello world\n"[..])
            .await
            .unwrap();
        let mut builder = MergedTreeBuilder::new(MergedTree::resolved(
            jj_store.clone(),
            jj_store.empty_tree_id().clone(),
        ));
        builder.set_or_remove(
            path.to_owned(),
            Some(TreeValue::File {
                id: file_id,
                executable: false,
                copy_id: CopyId::placeholder(),
            }),
        );
        let tree = builder.write_tree().await.unwrap();
        let tree_id = tree.tree_ids().as_resolved().unwrap().clone();
        let commit = tx
            .repo_mut()
            .new_commit(vec![root_id], tree)
            .set_description("seed commit with file")
            .write()
            .await
            .unwrap();
        let cid = commit.id().clone();
        tx.commit("seed commit").await.unwrap();
        (cid, tree_id)
    };

    let repo_a = ctx.load_single_head_readonly().await.unwrap();
    let repo_b = ctx.load_single_head_readonly().await.unwrap();
    assert!(Arc::ptr_eq(&repo_a, &repo_b));
    assert!(ctx.repo_cache().hits() >= 1);
    assert_ne!(tree_id, *repo_a.store().empty_tree_id());

    let long_deadline = Instant::now() + Duration::from_secs(30);
    let expired_deadline = Instant::now()
        .checked_sub(Duration::from_secs(1))
        .unwrap_or_else(Instant::now);

    // 1) Deterministic handoff for read_commit: starter with long deadline parks in
    //    GatedSqliteMeta::get_commit, then an expired-deadline waiter joins CachedLoader.
    //    `ServerBackend::read_commit` runs `get_commit` on a spawned Tokio task rather than inline
    //    on a waiter's poll, so wake the parked task after the expired-deadline waiter joins.
    repo_a.store().clear_caches();
    meta.commit_gate.arm();
    let mut commit_long = Box::pin(crate::resilience::with_rpc_deadline(
        Some(long_deadline),
        repo_a.store().get_commit_async(&commit_id),
    ));
    {
        let entered = meta.commit_gate.entered.notified();
        tokio::pin!(entered);
        tokio::select! {
            biased;
            () = &mut entered => {}
            res = &mut commit_long => panic!("expected commit read to pause at gate, got {res:?}"),
        }
    }
    let mut waiter_commit = Box::pin(crate::resilience::with_rpc_deadline(
        Some(expired_deadline),
        repo_b.store().get_commit_async(&commit_id),
    ));
    tokio::select! {
        biased;
        res = &mut waiter_commit => panic!("expected waiter to join paused commit read, got {res:?}"),
        () = tokio::task::yield_now() => {}
    }
    meta.commit_gate.release_and_wake();
    let waiter_commit = waiter_commit.await;
    let starter_commit = commit_long
        .await
        .expect("long-deadline starter must not fail with DEADLINE_EXCEEDED from waiter poll");
    assert_eq!(starter_commit.id(), &commit_id);
    assert_eq!(
        waiter_commit
            .expect("detached cached commit read must not fail under expired waiter deadline")
            .id(),
        &commit_id
    );

    // Cold cached `read_commit` started directly under an expired deadline also detaches `RPC_DEADLINE`.
    repo_a.store().clear_caches();
    let cold_expired_commit = crate::resilience::with_rpc_deadline(
        Some(expired_deadline),
        repo_b.store().get_commit_async(&commit_id),
    )
    .await
    .expect("detached cached commit read started under expired deadline must succeed");
    assert_eq!(cold_expired_commit.id(), &commit_id);

    // 2) Deterministic handoff for read_tree: same check for tree_cache CachedLoader.
    repo_a.store().clear_caches();
    meta.tree_gate.arm();
    let mut tree_long = Box::pin(crate::resilience::with_rpc_deadline(
        Some(long_deadline),
        repo_a.store().get_tree(RepoPathBuf::root(), &tree_id),
    ));
    {
        let entered = meta.tree_gate.entered.notified();
        tokio::pin!(entered);
        tokio::select! {
            biased;
            () = &mut entered => {}
            res = &mut tree_long => panic!("expected tree read to pause at gate, got {res:?}"),
        }
    }
    // `ServerBackend::read_tree` runs `get_tree` on a spawned Tokio task rather than inline on a
    // waiter's poll, so wake the parked task after the expired-deadline waiter joins `CachedLoader`.
    let mut waiter_tree = Box::pin(crate::resilience::with_rpc_deadline(
        Some(expired_deadline),
        repo_b.store().get_tree(RepoPathBuf::root(), &tree_id),
    ));
    tokio::select! {
        biased;
        res = &mut waiter_tree => panic!("expected waiter to join paused tree read, got {res:?}"),
        () = tokio::task::yield_now() => {}
    }
    meta.tree_gate.release_and_wake();
    let waiter_tree = waiter_tree.await;
    let starter_tree = tree_long
        .await
        .expect("long-deadline tree starter must not fail with DEADLINE_EXCEEDED from waiter poll");
    assert_eq!(starter_tree.id(), &tree_id);
    assert_eq!(
        waiter_tree
            .expect("detached cached tree read must not fail under expired waiter deadline")
            .id(),
        &tree_id
    );

    // Cold cached `read_tree` started directly under an expired deadline also detaches `RPC_DEADLINE`.
    repo_a.store().clear_caches();
    let cold_expired_tree = crate::resilience::with_rpc_deadline(
        Some(expired_deadline),
        repo_b.store().get_tree(RepoPathBuf::root(), &tree_id),
    )
    .await
    .expect("detached cached tree read started under expired deadline must succeed");
    assert_eq!(cold_expired_tree.id(), &tree_id);

    // 3) Concurrent run_jj_blocking callers: a short-deadline waiter still times out cleanly
    //    via run_jj_blocking's own deadline guard while the long-deadline caller succeeds once
    //    storage finishes.
    for test_tree in [false, true] {
        repo_a.store().clear_caches();
        let gate = if test_tree {
            &meta.tree_gate
        } else {
            &meta.commit_gate
        };
        gate.arm();

        let ctx_long = ctx.clone();
        let commit_id_long = commit_id.clone();
        let tree_id_long = tree_id.clone();
        let long_task = tokio::spawn(crate::resilience::with_rpc_deadline(
            Some(Instant::now() + Duration::from_secs(30)),
            super::engine::run_jj_blocking(move || async move {
                let r = ctx_long.load_single_head_readonly().await?;
                if test_tree {
                    let t = r
                        .store()
                        .get_tree(RepoPathBuf::root(), &tree_id_long)
                        .await
                        .map_err(|e| super::engine::backend_status("read tree", e))?;
                    assert_eq!(t.id(), &tree_id_long);
                } else {
                    let c = r
                        .store()
                        .get_commit_async(&commit_id_long)
                        .await
                        .map_err(|e| super::engine::backend_status("read commit", e))?;
                    assert_eq!(c.id(), &commit_id_long);
                }
                Ok(())
            }),
        ));

        gate.entered.notified().await;

        let ctx_short = ctx.clone();
        let commit_id_short = commit_id.clone();
        let tree_id_short = tree_id.clone();
        let short_err = crate::resilience::with_rpc_deadline(
            Some(Instant::now() + Duration::from_millis(40)),
            super::engine::run_jj_blocking(move || async move {
                let r = ctx_short.load_single_head_readonly().await?;
                if test_tree {
                    r.store()
                        .get_tree(RepoPathBuf::root(), &tree_id_short)
                        .await
                        .map_err(|e| super::engine::backend_status("read tree", e))?;
                } else {
                    r.store()
                        .get_commit_async(&commit_id_short)
                        .await
                        .map_err(|e| super::engine::backend_status("read commit", e))?;
                }
                Ok(())
            }),
        )
        .await
        .expect_err("short-deadline waiter must still time out via run_jj_blocking");
        assert_eq!(short_err.code(), tonic::Code::DeadlineExceeded);

        gate.release_and_wake();
        long_task
            .await
            .unwrap()
            .expect("long-deadline caller must succeed after short-deadline waiter expires");
    }

    // 4) Uncached RepoCache (repo_cache_entries == 0) keeps direct RPC_DEADLINE propagation.
    let uncached_svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig {
            repo_cache_entries: 0,
            ..WorkspacesConfig::default()
        },
    );
    let uncached_ctx = uncached_svc
        .read_context(None, &repo, "uncached deadline propagation check")
        .await
        .unwrap();
    let uncached_repo = uncached_ctx.load_single_head_readonly().await.unwrap();
    uncached_repo.store().clear_caches();
    let uncached_err = crate::resilience::with_rpc_deadline(
        Some(expired_deadline),
        uncached_repo.store().get_commit_async(&commit_id),
    )
    .await
    .expect_err("uncached store must still propagate RPC_DEADLINE into storage");
    assert_eq!(
        super::engine::backend_status("uncached read commit", uncached_err).code(),
        tonic::Code::DeadlineExceeded
    );
}

#[tokio::test]
async fn inline_changes_commit_query_and_preuploaded_file_id() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj");
    let repo = unique("repo");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    // Pre-upload a > 1 MiB blob directly into project storage (simulating BackendService.WriteFileStream).
    let large_payload = vec![b'x'; super::MAX_INLINE_FILE_BYTES + 128];
    let large_blob_id = crate::hash_utils::try_compute_git_blob_hash(&large_payload).unwrap();
    h.store
        .put_file(
            &project,
            &large_blob_id,
            bytes::Bytes::from(large_payload.clone()),
        )
        .await
        .unwrap();

    // Commit small inline file, executable, symlink, and pre-uploaded large file in one RPC.
    let c1 = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "inline commit".into(),
                paths: vec![],
            }))],
            inline_changes: vec![
                file("README.md", "hello inline\n", 0),
                ChangeEntry {
                    path: "bin/run.sh".into(),
                    kind: ChangeKind::Executable as i32,
                    content: b"#!/bin/sh\necho ok\n".to_vec(),
                    executable: true,
                    ..Default::default()
                },
                ChangeEntry {
                    path: "latest".into(),
                    kind: ChangeKind::Symlink as i32,
                    symlink_target: "README.md".into(),
                    ..Default::default()
                },
                ChangeEntry {
                    path: "assets/large.bin".into(),
                    kind: ChangeKind::File as i32,
                    file_id: large_blob_id.clone(),
                    ..Default::default()
                },
            ],
            expected_wc_commit_id: String::new(),
        }))
        .await;
    assert_eq!(c1.created_commit_id.len(), 40);
    assert!(c1.working_copy_changes.is_empty());

    // Inline Query snapshots a modification and deletion into `@` and returns the diff.
    let q = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            command: "diff".into(),
            args: vec!["--name-only".into()],
            max_bytes: 0,
            inline_changes: vec![
                file("README.md", "updated via query\n", 0),
                ChangeEntry {
                    path: "latest".into(),
                    kind: ChangeKind::Delete as i32,
                    ..Default::default()
                },
            ],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(q.exit_code, 0);
    assert!(q.output.contains("README.md"), "diff was: {}", q.output);
    assert!(q.output.contains("latest"), "diff was: {}", q.output);

    // Checkout of c1 returns all four committed entries with exact bytes.
    let co = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project,
            repo_id: repo,
            from_tree_id: String::new(),
            to_commit_id: c1.created_commit_id,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(co.changes.len(), 4);
    let large_entry = co
        .changes
        .iter()
        .find(|e| e.path == "assets/large.bin")
        .expect("large.bin should be checked out");
    assert_eq!(large_entry.content.len(), large_payload.len());
}

#[tokio::test]
async fn inline_changes_validation_and_limits() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj");
    let repo = unique("repo");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    // Oversized inline file (> 1 MiB) fails with RESOURCE_EXHAUSTED.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![ChangeEntry {
                path: "big.bin".into(),
                kind: ChangeKind::File as i32,
                content: vec![0u8; super::MAX_INLINE_FILE_BYTES + 1],
                ..Default::default()
            }],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);

    // Missing pre-uploaded file_id fails with FAILED_PRECONDITION.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![ChangeEntry {
                path: "missing.bin".into(),
                kind: ChangeKind::File as i32,
                file_id: vec![0xab; jj_server_common::FILE_ID_LENGTH],
                ..Default::default()
            }],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);

    // Duplicate paths fail with INVALID_ARGUMENT.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![file("dup.txt", "a", 0), file("dup.txt", "b", 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // Mixing content and file_id fails with INVALID_ARGUMENT.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![ChangeEntry {
                path: "both.txt".into(),
                kind: ChangeKind::File as i32,
                content: b"abc".to_vec(),
                file_id: vec![0x11; jj_server_common::FILE_ID_LENGTH],
                ..Default::default()
            }],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // Mixing min_seq > 0 with inline_changes fails with INVALID_ARGUMENT.
    let err = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws.clone(),
            min_seq: 1,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
            inline_changes: vec![file("a.txt", "x", 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // Inline Query on an unopened workspace returns NOT_FOUND rather than creating `@`.
    let err = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: format!("{repo}/never-opened"),
            min_seq: 0,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
            inline_changes: vec![file("a.txt", "x", 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);

    // Empty symlink_target fails with INVALID_ARGUMENT.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![ChangeEntry {
                path: "empty_link".into(),
                kind: ChangeKind::Symlink as i32,
                symlink_target: String::new(),
                ..Default::default()
            }],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // Oversized symlink_target (> MAX_REPO_PATH_BYTES) fails with INVALID_ARGUMENT,
    // while exactly MAX_REPO_PATH_BYTES is accepted.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![ChangeEntry {
                path: "too_long_link".into(),
                kind: ChangeKind::Symlink as i32,
                symlink_target: "t".repeat(jj_server_common::MAX_REPO_PATH_BYTES + 1),
                ..Default::default()
            }],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let max_target = "t".repeat(jj_server_common::MAX_REPO_PATH_BYTES);
    let snap = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![
                ChangeEntry {
                    path: "max_link".into(),
                    kind: ChangeKind::Symlink as i32,
                    symlink_target: max_target.clone(),
                    ..Default::default()
                },
                // Executable OR-precedence: File+executable=true and Executable+executable=false
                // both persist as executable.
                ChangeEntry {
                    path: "exec_by_flag.sh".into(),
                    kind: ChangeKind::File as i32,
                    content: b"#!/bin/sh\n".to_vec(),
                    executable: true,
                    ..Default::default()
                },
                ChangeEntry {
                    path: "exec_by_kind.sh".into(),
                    kind: ChangeKind::Executable as i32,
                    content: b"#!/bin/sh\n".to_vec(),
                    executable: false,
                    ..Default::default()
                },
            ],
            expected_wc_commit_id: String::new(),
        }))
        .await;
    let wc_co = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project,
            repo_id: repo,
            from_tree_id: String::new(),
            to_commit_id: snap.wc_commit_id,
        }))
        .await
        .unwrap()
        .into_inner();
    let max_link = wc_co
        .changes
        .iter()
        .find(|c| c.path == "max_link")
        .expect("missing max_link");
    assert_eq!(max_link.kind, ChangeKind::Symlink as i32);
    assert_eq!(max_link.symlink_target, max_target);
    for path in ["exec_by_flag.sh", "exec_by_kind.sh"] {
        let entry = wc_co
            .changes
            .iter()
            .find(|c| c.path == path)
            .unwrap_or_else(|| panic!("missing {path}"));
        assert!(entry.executable, "{path} should be executable");
        assert_eq!(entry.kind, ChangeKind::Executable as i32);
    }
    let _ = ws;
}

#[tokio::test]
async fn inline_changes_rejects_oversized_paths_and_cross_project_file_id() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project_a = unique("proj-a");
    let project_b = unique("proj-b");
    let repo_a = unique("repo-a");
    let ws_a = h.open(&project_a, &repo_a, "").await.workspace_id;
    h.store.register_project(&project_b, None).await.unwrap();

    // Path exceeding MAX_REPO_PATH_BYTES (4,096) across valid-length segments fails with
    // INVALID_ARGUMENT on both RunActions and Query.
    let deep_oversized = vec!["a".repeat(20); 200].join("/");
    assert!(deep_oversized.len() > jj_server_common::MAX_REPO_PATH_BYTES);
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_a.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![file(&deep_oversized, "x", 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let err = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws_a.clone(),
            min_seq: 0,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
            inline_changes: vec![file(&deep_oversized, "x", 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // Single component exceeding Spanner's 1,024-byte ceiling fails with INVALID_ARGUMENT,
    // while a multi-component path totaling exactly MAX_REPO_PATH_BYTES is accepted.
    let long_component = "x".repeat(1_025);
    assert!(long_component.len() < jj_server_common::MAX_REPO_PATH_BYTES);
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_a.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![file(&long_component, "x", 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let max_valid_path = format!(
        "{}/{}/{}/{}",
        "a".repeat(1_023),
        "b".repeat(1_023),
        "c".repeat(1_023),
        "d".repeat(1_024)
    );
    assert_eq!(max_valid_path.len(), jj_server_common::MAX_REPO_PATH_BYTES);
    assert!(super::revset_eval::parse_safe_repo_path(&max_valid_path).is_ok());

    // Pre-uploaded file_id belonging to project_b cannot be referenced from project_a.
    let secret_payload = b"secret blob in project_b";
    let secret_id = crate::hash_utils::try_compute_git_blob_hash(secret_payload).unwrap();
    h.store
        .put_file(
            &project_b,
            &secret_id,
            bytes::Bytes::from_static(secret_payload),
        )
        .await
        .unwrap();
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_a,
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![ChangeEntry {
                path: "stolen.txt".into(),
                kind: ChangeKind::File as i32,
                file_id: secret_id,
                ..Default::default()
            }],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_query_rejects_worker_for_actor_quarantine_and_unsupported_command() {
    let store = Arc::new(CompositeStore::in_memory());
    let h = harness(store.clone());
    let project = unique("proj-iq");
    let repo = unique("repo-iq");
    let ws = h.open(&project, &repo, "").await.workspace_id;
    let initial_heads = store.get_op_heads(&repo).await.unwrap();

    // worker-for-actor cannot mutate via inline_changes on Query.
    let worker_id = TestIdentity {
        subject: "worker/ns/bot".into(),
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: true,
        kind: CallerKind::OidcActor,
        ..TestIdentity::default()
    }
    .build();
    let mut worker_req = Request::new(QueryRequest {
        workspace_id: ws.clone(),
        min_seq: 0,
        command: "status".into(),
        args: vec![],
        max_bytes: 0,
        inline_changes: vec![file("denied.txt", "nope\n", 0)],
        expected_wc_commit_id: String::new(),
    });
    worker_req.extensions_mut().insert(worker_id);
    let err = h.svc.query(worker_req).await.unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    assert_eq!(store.get_op_heads(&repo).await.unwrap(), initial_heads);

    // CommitScoped callers cannot call Query with inline_changes either.
    let commit_scoped_id = TestIdentity {
        subject: "commit-reader".into(),
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: false,
        kind: CallerKind::CommitScoped,
        ..TestIdentity::default()
    }
    .build();
    let mut commit_scoped_req = Request::new(QueryRequest {
        workspace_id: ws.clone(),
        min_seq: 0,
        command: "status".into(),
        args: vec![],
        max_bytes: 0,
        inline_changes: vec![file("commit-scoped.txt", "nope\n", 0)],
        expected_wc_commit_id: String::new(),
    });
    commit_scoped_req.extensions_mut().insert(commit_scoped_id);
    let err = h.svc.query(commit_scoped_req).await.unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    assert_eq!(store.get_op_heads(&repo).await.unwrap(), initial_heads);

    // Mismatched-suffix OidcActor cannot mutate via inline_changes on Query when
    // actor repo-suffix enforcement is enabled, while read-only Query still succeeds.
    let suffix_svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled)
            .with_actor_repo_suffix_enforcement(true),
        ServerMetrics::new(),
        WorkspacesConfig::default(),
    );
    let mismatched_actor = TestIdentity {
        subject: "oidc-actor/ns/alice".into(),
        actor_uid: Some("uid-alice".into()),
        actor_name: Some("alice".into()),
        atespace: Some("ns".into()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
        ..TestIdentity::default()
    }
    .build();
    let mut suffix_ro_req = Request::new(QueryRequest {
        workspace_id: ws.clone(),
        min_seq: 0,
        command: "status".into(),
        args: vec![],
        max_bytes: 0,
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    });
    suffix_ro_req
        .extensions_mut()
        .insert(mismatched_actor.clone());
    assert_eq!(
        suffix_svc
            .query(suffix_ro_req)
            .await
            .unwrap()
            .into_inner()
            .exit_code,
        0
    );

    let mut suffix_mut_req = Request::new(QueryRequest {
        workspace_id: ws.clone(),
        min_seq: 0,
        command: "status".into(),
        args: vec![],
        max_bytes: 0,
        inline_changes: vec![file("wrong-suffix.txt", "nope\n", 0)],
        expected_wc_commit_id: String::new(),
    });
    suffix_mut_req.extensions_mut().insert(mismatched_actor);
    let err = suffix_svc.query(suffix_mut_req).await.unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    assert_eq!(store.get_op_heads(&repo).await.unwrap(), initial_heads);

    // Unsupported Query commands must reject before publishing any inline snapshot.
    for (cmd, args) in [("push", vec![]), ("op", vec!["restore".to_string()])] {
        let err = h
            .svc
            .query(Request::new(QueryRequest {
                workspace_id: ws.clone(),
                min_seq: 0,
                command: cmd.into(),
                args,
                max_bytes: 0,
                inline_changes: vec![file("uncommitted.txt", "should not snapshot\n", 0)],
                expected_wc_commit_id: String::new(),
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
        assert_eq!(store.get_op_heads(&repo).await.unwrap(), initial_heads);
    }
    let status = h.query(&ws, 0, "status", &[]).await;
    assert!(
        status.contains("The working copy has no changes."),
        "unexpected status after rejected Query: {status}"
    );

    // Quarantined repo allows read-only Query (empty inline_changes) but rejects mutating
    // inline Query with FAILED_PRECONDITION.
    let ks = crate::reconcile_op_heads::ReconcileKillSwitch::try_from_repo_lists(
        Vec::<&str>::new(),
        [repo.as_str()],
    )
    .unwrap();
    let quar_svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig {
            kill_switch: ks,
            ..WorkspacesConfig::default()
        },
    );
    let ro_resp = quar_svc
        .query(Request::new(QueryRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(ro_resp.exit_code, 0);

    let quar_err = quar_svc
        .query(Request::new(QueryRequest {
            workspace_id: ws,
            min_seq: 0,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
            inline_changes: vec![file("blocked.txt", "quarantined\n", 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(quar_err.code(), Code::FailedPrecondition);
    assert_eq!(store.get_op_heads(&repo).await.unwrap(), initial_heads);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_changes_directory_file_replacement_and_file_dir_conflict_preservation() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-df");
    let repo = unique("repo-df");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    // 1. Directory `a/{b,c}` replaced by file `a`.
    h.run_req(Request::new(RunActionsRequest {
        workspace_id: ws.clone(),
        min_seq: 0,
        actions: vec![act(action::Action::Commit(CommitAction {
            message: "dir a".into(),
            paths: vec![],
        }))],
        inline_changes: vec![file("a/b", "b\n", 0), file("a/c", "c\n", 0)],
        expected_wc_commit_id: String::new(),
    }))
    .await;

    let dir_to_file = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "file a".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file("a", "now a file\n", 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await;
    let co = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            from_tree_id: String::new(),
            to_commit_id: dir_to_file.created_commit_id,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(co.changes.len(), 1);
    assert_eq!(co.changes[0].path, "a");
    assert_eq!(co.changes[0].content, b"now a file\n");

    // 2. File `a` replaced by directory `a/b`.
    let file_to_dir = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "dir a/b".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file("a/b", "back to dir\n", 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await;
    let co = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            from_tree_id: String::new(),
            to_commit_id: file_to_dir.created_commit_id,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(co.changes.len(), 1);
    assert_eq!(co.changes[0].path, "a/b");
    assert_eq!(co.changes[0].content, b"back to dir\n");

    // 3. Same-batch transitions: Delete("a") + File("a/new"), File("d") + File("d/x"),
    //    File("e/x") + File("e").
    let same_batch = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "same batch".into(),
                paths: vec![],
            }))],
            inline_changes: vec![
                ChangeEntry {
                    path: "a".into(),
                    kind: ChangeKind::Delete as i32,
                    ..Default::default()
                },
                file("a/new", "fresh\n", 0),
                file("d", "discarded\n", 0),
                file("d/x", "wins over d\n", 0),
                file("e/x", "discarded\n", 0),
                file("e", "wins over e/x\n", 0),
            ],
            expected_wc_commit_id: String::new(),
        }))
        .await;
    let co = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            from_tree_id: String::new(),
            to_commit_id: same_batch.created_commit_id.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    let paths: Vec<&str> = co.changes.iter().map(|c| c.path.as_str()).collect();
    assert_eq!(paths, vec!["a/new", "d/x", "e"]);

    // 4. Base-tree file/dir conflict preservation: side 1 has file `node`, side 2 has dir
    //    `node/{keep,edit}`. Writing `node/edit` inline must not wipe sibling `node/keep`.
    let base = same_batch.created_commit_id;
    h.run(
        &ws,
        0,
        vec![act(action::Action::New(NewAction {
            parent_revisions: vec![base.clone()],
            message: String::new(),
            no_edit: false,
        }))],
    )
    .await;
    let side_file = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "side file".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file("node", "file side\n", 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .created_commit_id;

    h.run(
        &ws,
        0,
        vec![act(action::Action::New(NewAction {
            parent_revisions: vec![base],
            message: String::new(),
            no_edit: false,
        }))],
    )
    .await;
    let side_dir = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "side dir".into(),
                paths: vec![],
            }))],
            inline_changes: vec![
                file("node/keep", "preserve me\n", 0),
                file("node/edit", "v1\n", 0),
            ],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .created_commit_id;

    h.run(
        &ws,
        0,
        vec![act(action::Action::Merge(MergeAction {
            parent_revisions: vec![side_file, side_dir],
            message: "file/dir conflict".into(),
            bookmark_name: String::new(),
        }))],
    )
    .await;

    let snap = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws,
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![file("node/edit", "v2\n", 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await;
    // Algebraic merge of ({edit: v2} - {edit: v2} + {keep, edit: v2}) preserves sibling
    // `node/keep` under the directory side instead of wiping it.
    let co = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project,
            repo_id: repo,
            from_tree_id: String::new(),
            to_commit_id: snap.wc_commit_id,
        }))
        .await
        .unwrap()
        .into_inner();
    let keep =
        co.changes.iter().find(|c| c.path == "node/keep").expect(
            "sibling node/keep under directory side of file/dir conflict must be preserved",
        );
    assert_eq!(keep.content, b"preserve me\n");
    let edit = co
        .changes
        .iter()
        .find(|c| c.path == "node/edit")
        .expect("node/edit must be present");
    assert_eq!(edit.content, b"v2\n");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_changes_conflicted_file_preserves_per_side_executable_bits_and_ancestor_delete() {
    use jj_server_common::backend::tree_value;

    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-conf");
    let repo = unique("repo-conf");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    let base_script = "hunk1: base\nc1\nc2\nc3\nc4\nc5\nhunk2: base\n";
    let side1_script = "hunk1: side1\nc1\nc2\nc3\nc4\nc5\nhunk2: side1\n";
    let side2_script = "hunk1: side2\nc1\nc2\nc3\nc4\nc5\nhunk2: side2\n";

    let base = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "base".into(),
                paths: vec![],
            }))],
            inline_changes: vec![
                file("script.sh", base_script, 0),
                file("dir/conflict.txt", "base\n", 0),
            ],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .created_commit_id;

    // Side 1: script.sh is executable; dir/conflict.txt modified.
    h.run(
        &ws,
        0,
        vec![act(action::Action::New(NewAction {
            parent_revisions: vec![base.clone()],
            message: String::new(),
            no_edit: false,
        }))],
    )
    .await;
    let side1 = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "side1".into(),
                paths: vec![],
            }))],
            inline_changes: vec![
                ChangeEntry {
                    path: "script.sh".into(),
                    kind: ChangeKind::Executable as i32,
                    content: side1_script.as_bytes().to_vec(),
                    executable: true,
                    ..Default::default()
                },
                file("dir/conflict.txt", "side1\n", 0),
            ],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .created_commit_id;

    // Side 2: script.sh is non-executable; dir/conflict.txt modified differently.
    h.run(
        &ws,
        0,
        vec![act(action::Action::New(NewAction {
            parent_revisions: vec![base],
            message: String::new(),
            no_edit: false,
        }))],
    )
    .await;
    let side2 = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "side2".into(),
                paths: vec![],
            }))],
            inline_changes: vec![
                file("script.sh", side2_script, 0),
                file("dir/conflict.txt", "side2\n", 0),
            ],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .created_commit_id;

    let merged = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![side1, side2],
                message: "merge".into(),
                bookmark_name: String::new(),
            }))],
        )
        .await;
    assert!(merged.conflicted_paths.contains(&"script.sh".to_string()));
    assert!(
        merged
            .conflicted_paths
            .contains(&"dir/conflict.txt".to_string())
    );

    // Fetch materialized conflict markers for both conflicted files.
    let co = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project.clone(),
            repo_id: repo,
            from_tree_id: String::new(),
            to_commit_id: merged.wc_commit_id,
        }))
        .await
        .unwrap()
        .into_inner();
    let script_mat = String::from_utf8(
        co.changes
            .iter()
            .find(|c| c.path == "script.sh")
            .unwrap()
            .content
            .clone(),
    )
    .unwrap();
    let dir_conflict_mat = co
        .changes
        .iter()
        .find(|c| c.path == "dir/conflict.txt")
        .unwrap()
        .content
        .clone();

    // Replace only the first conflict block (hunk 1), leaving hunk 2 conflicted.
    let first_start = script_mat.find("<<<<<<<").expect("first conflict start");
    let first_end_marker = script_mat[first_start..]
        .find(">>>>>>>")
        .expect("first conflict end")
        + first_start;
    let first_end_nl = script_mat[first_end_marker..]
        .find('\n')
        .expect("first conflict end newline")
        + first_end_marker
        + 1;
    let partial_script = format!(
        "{}hunk1: resolved\n{}",
        &script_mat[..first_start],
        &script_mat[first_end_nl..]
    );
    assert!(
        partial_script.contains("<<<<<<<"),
        "hunk 2 markers must remain"
    );

    // Snapshot partial resolution of script.sh (as non-executable) and delete+recreate `dir`
    // with the raw marker bytes of dir/conflict.txt.
    let partial_snap = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![
                file("script.sh", &partial_script, 0),
                ChangeEntry {
                    path: "dir".into(),
                    kind: ChangeKind::Delete as i32,
                    ..Default::default()
                },
                ChangeEntry {
                    path: "dir/conflict.txt".into(),
                    kind: ChangeKind::File as i32,
                    content: dir_conflict_mat,
                    ..Default::default()
                },
            ],
            expected_wc_commit_id: String::new(),
        }))
        .await;
    assert!(
        partial_snap
            .conflicted_paths
            .contains(&"script.sh".to_string()),
        "script.sh must remain conflicted"
    );
    assert!(
        !partial_snap
            .conflicted_paths
            .contains(&"dir/conflict.txt".to_string()),
        "dir/conflict.txt under deleted ancestor dir must skip marker merging and resolve"
    );

    // Verify per-side executable bits on unresolved script.sh are preserved:
    // side1 = true, base = false, side2 = false.
    let wc_commit = h
        .store
        .get_commit(&project, &hex::decode(&partial_snap.wc_commit_id).unwrap())
        .await
        .unwrap();
    assert_eq!(wc_commit.root_tree_id.len(), 3);
    let mut exec_bits = Vec::new();
    for root_tid in &wc_commit.root_tree_id {
        let entries = h.store.get_tree(&project, root_tid).await.unwrap();
        let entry = entries
            .iter()
            .find(|e| e.name == "script.sh")
            .expect("script.sh in side tree");
        match entry.value.as_ref().and_then(|v| v.value.as_ref()) {
            Some(tree_value::Value::File(f)) => {
                exec_bits.push(f.executable);
                let bytes = h
                    .store
                    .get_file_range(&project, &f.id, 0, None)
                    .await
                    .unwrap();
                let text = String::from_utf8(bytes.to_vec()).unwrap();
                assert!(
                    text.starts_with("hunk1: resolved\n"),
                    "resolved hunk1 should propagate to every side: {text:?}"
                );
            }
            other => panic!("expected File for script.sh, got {other:?}"),
        }
    }
    assert_eq!(exec_bits, vec![true, false, false]);

    // Fully resolving script.sh clears the conflict and applies the caller's executable bit.
    let resolved_snap = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws,
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![ChangeEntry {
                path: "script.sh".into(),
                kind: ChangeKind::Executable as i32,
                content: b"fully resolved\n".to_vec(),
                executable: true,
                ..Default::default()
            }],
            expected_wc_commit_id: String::new(),
        }))
        .await;
    assert!(
        resolved_snap.conflicted_paths.is_empty(),
        "resolved snapshot should have no conflicts: {:?}",
        resolved_snap.conflicted_paths
    );
    let final_commit = h
        .store
        .get_commit(&project, &hex::decode(&resolved_snap.wc_commit_id).unwrap())
        .await
        .unwrap();
    assert_eq!(final_commit.root_tree_id.len(), 1);
    let entries = h
        .store
        .get_tree(&project, &final_commit.root_tree_id[0])
        .await
        .unwrap();
    let entry = entries.iter().find(|e| e.name == "script.sh").unwrap();
    match entry.value.as_ref().and_then(|v| v.value.as_ref()) {
        Some(tree_value::Value::File(f)) => assert!(f.executable),
        other => panic!("expected resolved executable File, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_inline_run_actions_cas_retry_on_sqlite() {
    use std::collections::{HashMap, HashSet};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::future::BoxFuture;
    use jj_lib::ref_name::WorkspaceNameBuf;
    use jj_server_common::backend::{Commit, TreeEntry};
    use jj_server_common::op_store::{Operation, View};
    use jj_server_common::workspace::WorkspaceState;

    use crate::store::{BlobRecord, CommitId, OpId, StoreResult};

    type PreCasHook = Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>;

    struct OneShotRaceMetadataStore {
        inner: Arc<SqliteMetadataStore>,
        cas_attempts: AtomicUsize,
        before_first_cas: Mutex<Option<PreCasHook>>,
    }

    #[tonic::async_trait]
    impl MetadataStore for OneShotRaceMetadataStore {
        fn backend_name(&self) -> &'static str {
            self.inner.backend_name()
        }
        async fn ping(&self) -> StoreResult<()> {
            self.inner.ping().await
        }
        async fn register_project(&self, project_id: &str, name: Option<&str>) -> StoreResult<()> {
            self.inner.register_project(project_id, name).await
        }
        async fn is_project_registered(&self, project_id: &str) -> StoreResult<bool> {
            self.inner.is_project_registered(project_id).await
        }
        async fn get_repo_project_id(&self, repo_id: &str) -> StoreResult<Option<String>> {
            self.inner.get_repo_project_id(repo_id).await
        }
        async fn get_repo_project_and_op_heads(
            &self,
            repo_id: &str,
        ) -> StoreResult<(String, Vec<OpId>)> {
            self.inner.get_repo_project_and_op_heads(repo_id).await
        }
        async fn register_repo_in_project(
            &self,
            repo_id: &str,
            project_id: &str,
            name: Option<&str>,
        ) -> StoreResult<String> {
            self.inner
                .register_repo_in_project(repo_id, project_id, name)
                .await
        }
        async fn delete_repository(
            &self,
            repo_id: &str,
            expected_project_id: Option<&str>,
        ) -> StoreResult<bool> {
            self.inner
                .delete_repository(repo_id, expected_project_id)
                .await
        }
        async fn get_commit(
            &self,
            project_id: &str,
            commit_id: &[u8],
        ) -> StoreResult<Option<Commit>> {
            self.inner.get_commit(project_id, commit_id).await
        }
        async fn get_commit_generation(
            &self,
            project_id: &str,
            commit_id: &[u8],
        ) -> StoreResult<Option<u64>> {
            self.inner
                .get_commit_generation(project_id, commit_id)
                .await
        }
        async fn put_commit(
            &self,
            project_id: &str,
            commit_id: &[u8],
            commit: &Commit,
            generation: u64,
        ) -> StoreResult<()> {
            self.inner
                .put_commit(project_id, commit_id, commit, generation)
                .await
        }
        async fn list_commit_ids(
            &self,
            project_id: &str,
            after_commit_id: Option<&[u8]>,
            limit: usize,
        ) -> StoreResult<Vec<CommitId>> {
            self.inner
                .list_commit_ids(project_id, after_commit_id, limit)
                .await
        }
        async fn current_commit_watermark(&self, project_id: &str) -> StoreResult<Vec<u8>> {
            self.inner.current_commit_watermark(project_id).await
        }
        async fn list_commit_ids_since(
            &self,
            project_id: &str,
            since_token: &[u8],
            limit: usize,
        ) -> StoreResult<(Vec<CommitId>, Vec<u8>, bool)> {
            self.inner
                .list_commit_ids_since(project_id, since_token, limit)
                .await
        }
        async fn resolve_commit_id_prefix(
            &self,
            project_id: &str,
            min_id: &[u8],
            max_id: &[u8],
        ) -> StoreResult<Vec<CommitId>> {
            self.inner
                .resolve_commit_id_prefix(project_id, min_id, max_id)
                .await
        }
        async fn get_tree(
            &self,
            project_id: &str,
            tree_id: &[u8],
        ) -> StoreResult<Option<Vec<TreeEntry>>> {
            self.inner.get_tree(project_id, tree_id).await
        }
        async fn put_tree(
            &self,
            project_id: &str,
            tree_id: &[u8],
            entries: &[TreeEntry],
        ) -> StoreResult<()> {
            self.inner.put_tree(project_id, tree_id, entries).await
        }
        async fn find_existing_trees(
            &self,
            project_id: &str,
            tree_ids: &[Vec<u8>],
        ) -> StoreResult<HashSet<Vec<u8>>> {
            self.inner.find_existing_trees(project_id, tree_ids).await
        }
        async fn get_symlink(
            &self,
            project_id: &str,
            symlink_id: &[u8],
        ) -> StoreResult<Option<String>> {
            self.inner.get_symlink(project_id, symlink_id).await
        }
        async fn put_symlink(
            &self,
            project_id: &str,
            symlink_id: &[u8],
            target: &str,
        ) -> StoreResult<()> {
            self.inner.put_symlink(project_id, symlink_id, target).await
        }
        async fn find_existing_symlinks(
            &self,
            project_id: &str,
            symlink_ids: &[Vec<u8>],
        ) -> StoreResult<HashSet<Vec<u8>>> {
            self.inner
                .find_existing_symlinks(project_id, symlink_ids)
                .await
        }
        async fn get_blob_record(
            &self,
            project_id: &str,
            blob_id: &[u8],
        ) -> StoreResult<Option<BlobRecord>> {
            self.inner.get_blob_record(project_id, blob_id).await
        }
        async fn get_blob_sizes_batch(
            &self,
            project_id: &str,
            blob_ids: &[Vec<u8>],
        ) -> StoreResult<HashMap<Vec<u8>, u64>> {
            self.inner.get_blob_sizes_batch(project_id, blob_ids).await
        }
        async fn get_global_blob_record(&self, blob_id: &[u8]) -> StoreResult<Option<BlobRecord>> {
            self.inner.get_global_blob_record(blob_id).await
        }
        async fn put_blob_record(&self, project_id: &str, record: &BlobRecord) -> StoreResult<()> {
            self.inner.put_blob_record(project_id, record).await
        }
        async fn add_blob_replica_location(
            &self,
            blob_id: &[u8],
            location: &str,
        ) -> StoreResult<()> {
            self.inner
                .add_blob_replica_location(blob_id, location)
                .await
        }
        async fn get_operation(
            &self,
            repo_id: &str,
            op_id: &[u8],
        ) -> StoreResult<Option<Operation>> {
            self.inner.get_operation(repo_id, op_id).await
        }
        async fn get_operation_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            op_id: &[u8],
        ) -> StoreResult<Option<Operation>> {
            self.inner
                .get_operation_for_project(repo_id, expected_project_id, op_id)
                .await
        }
        async fn put_operation(
            &self,
            repo_id: &str,
            op_id: &[u8],
            op: &Operation,
        ) -> StoreResult<()> {
            self.inner.put_operation(repo_id, op_id, op).await
        }
        async fn put_operation_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            op_id: &[u8],
            op: &Operation,
            require_dependencies_exist: bool,
        ) -> StoreResult<()> {
            self.inner
                .put_operation_for_project(
                    repo_id,
                    expected_project_id,
                    op_id,
                    op,
                    require_dependencies_exist,
                )
                .await
        }
        async fn resolve_operation_id_prefix(
            &self,
            repo_id: &str,
            min_id: &[u8],
            max_id: &[u8],
        ) -> StoreResult<Vec<OpId>> {
            self.inner
                .resolve_operation_id_prefix(repo_id, min_id, max_id)
                .await
        }
        async fn resolve_operation_id_prefix_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            min_id: &[u8],
            max_id: &[u8],
        ) -> StoreResult<Vec<OpId>> {
            self.inner
                .resolve_operation_id_prefix_for_project(
                    repo_id,
                    expected_project_id,
                    min_id,
                    max_id,
                )
                .await
        }
        async fn get_view(&self, repo_id: &str, view_id: &[u8]) -> StoreResult<Option<View>> {
            self.inner.get_view(repo_id, view_id).await
        }
        async fn get_view_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            view_id: &[u8],
        ) -> StoreResult<Option<View>> {
            self.inner
                .get_view_for_project(repo_id, expected_project_id, view_id)
                .await
        }
        async fn has_view_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            view_id: &[u8],
        ) -> StoreResult<bool> {
            self.inner
                .has_view_for_project(repo_id, expected_project_id, view_id)
                .await
        }
        async fn put_view(&self, repo_id: &str, view_id: &[u8], view: &View) -> StoreResult<()> {
            self.inner.put_view(repo_id, view_id, view).await
        }
        async fn put_view_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            view_id: &[u8],
            view: &View,
        ) -> StoreResult<()> {
            self.inner
                .put_view_for_project(repo_id, expected_project_id, view_id, view)
                .await
        }
        async fn get_op_heads(&self, repo_id: &str) -> StoreResult<Option<Vec<OpId>>> {
            self.inner.get_op_heads(repo_id).await
        }
        async fn update_op_heads(
            &self,
            repo_id: &str,
            old_ids: &[Vec<u8>],
            new_id: &[u8],
        ) -> StoreResult<crate::store::HeadsUpdate> {
            self.inner.update_op_heads(repo_id, old_ids, new_id).await
        }
        async fn update_op_heads_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            old_head_ids: &[Vec<u8>],
            new_head_id: &[u8],
            require_op_exists: bool,
        ) -> StoreResult<crate::store::HeadsUpdate> {
            self.inner
                .update_op_heads_for_project(
                    repo_id,
                    expected_project_id,
                    old_head_ids,
                    new_head_id,
                    require_op_exists,
                )
                .await
        }
        async fn publish_operation_atomic(
            &self,
            repo_id: &str,
            view_id: &[u8],
            view: &View,
            op_id: &[u8],
            op: &Operation,
            old_ids: &[Vec<u8>],
        ) -> StoreResult<crate::store::HeadsUpdate> {
            self.inner
                .publish_operation_atomic(repo_id, view_id, view, op_id, op, old_ids)
                .await
        }
        async fn publish_operation_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            view_id: &[u8],
            view: &View,
            op_id: &[u8],
            op: &Operation,
            old_op_head_ids: &[Vec<u8>],
            require_dependencies_exist: bool,
        ) -> StoreResult<crate::store::HeadsUpdate> {
            self.inner
                .publish_operation_for_project(
                    repo_id,
                    expected_project_id,
                    view_id,
                    view,
                    op_id,
                    op,
                    old_op_head_ids,
                    require_dependencies_exist,
                )
                .await
        }
        async fn compare_and_swap_op_heads(
            &self,
            repo_id: &str,
            expected_old_ids: &[Vec<u8>],
            new_id: &[u8],
        ) -> StoreResult<()> {
            self.inner
                .compare_and_swap_op_heads(repo_id, expected_old_ids, new_id)
                .await
        }
        async fn update_op_heads_cas_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            expected_exact_heads: &[Vec<u8>],
            new_head_id: &[u8],
            require_op_exists: bool,
        ) -> StoreResult<()> {
            self.cas_attempts.fetch_add(1, Ordering::SeqCst);
            let hook = self.before_first_cas.lock().unwrap().take();
            if let Some(hook) = hook {
                hook().await;
            }
            self.inner
                .update_op_heads_cas_for_project(
                    repo_id,
                    expected_project_id,
                    expected_exact_heads,
                    new_head_id,
                    require_op_exists,
                )
                .await
        }
        async fn get_workspace(
            &self,
            repo_id: &str,
            workspace_name: &str,
        ) -> StoreResult<Option<WorkspaceState>> {
            self.inner.get_workspace(repo_id, workspace_name).await
        }
        async fn get_repo_project_and_workspace(
            &self,
            repo_id: &str,
            workspace_name: &str,
        ) -> StoreResult<Option<(String, Option<WorkspaceState>)>> {
            self.inner
                .get_repo_project_and_workspace(repo_id, workspace_name)
                .await
        }
        async fn put_workspace_cas(
            &self,
            workspace: &WorkspaceState,
            expected_operation_id: Option<&[u8]>,
        ) -> StoreResult<()> {
            self.inner
                .put_workspace_cas(workspace, expected_operation_id)
                .await
        }
        async fn put_workspace_cas_for_project(
            &self,
            expected_project_id: &str,
            workspace: &WorkspaceState,
            expected_operation_id: Option<&[u8]>,
            require_operation_exists: bool,
            receipt: Option<&crate::store::RequestReceipt>,
        ) -> StoreResult<crate::store::Receipted<()>> {
            self.inner
                .put_workspace_cas_for_project(
                    expected_project_id,
                    workspace,
                    expected_operation_id,
                    require_operation_exists,
                    receipt,
                )
                .await
        }
        async fn list_workspaces(&self, repo_id: &str) -> StoreResult<Vec<WorkspaceState>> {
            self.inner.list_workspaces(repo_id).await
        }
        async fn list_workspaces_page_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            after_workspace_name: Option<&str>,
            limit: usize,
            max_bytes: Option<usize>,
        ) -> StoreResult<(Vec<WorkspaceState>, bool)> {
            self.inner
                .list_workspaces_page_for_project(
                    repo_id,
                    expected_project_id,
                    after_workspace_name,
                    limit,
                    max_bytes,
                )
                .await
        }
        async fn delete_workspace(&self, repo_id: &str, workspace_name: &str) -> StoreResult<bool> {
            self.inner.delete_workspace(repo_id, workspace_name).await
        }
        async fn delete_workspace_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            workspace_name: &str,
            receipt: Option<&crate::store::RequestReceipt>,
        ) -> StoreResult<crate::store::Receipted<bool>> {
            self.inner
                .delete_workspace_for_project(repo_id, expected_project_id, workspace_name, receipt)
                .await
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("cas-retry.db");
    let blobs: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::new());
    let spy_meta = Arc::new(OneShotRaceMetadataStore {
        inner: Arc::new(SqliteMetadataStore::open(&db).unwrap()),
        cas_attempts: AtomicUsize::new(0),
        before_first_cas: Mutex::new(None),
    });
    let replica_a = harness(Arc::new(CompositeStore::new(
        spy_meta.clone(),
        blobs.clone(),
    )));

    let project = unique("proj-cas");
    let repo = unique("repo-cas");
    let opened_a = replica_a
        .svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            name: "ws-a".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    let ws_a = opened_a.workspace_id;
    let wc_a0 = opened_a.wc_commit_id;
    let ws_b = replica_a
        .svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            name: "ws-b".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;

    // Reset CAS counter after workspace opens, then arm a one-shot hook simulating a second
    // stateless replica advancing SQLite OpHeads right before replica A's first CAS publish.
    spy_meta.cas_attempts.store(0, Ordering::SeqCst);
    let replica_b_commit: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let replica_b_commit_slot = Arc::clone(&replica_b_commit);
    let db_b = db.clone();
    let blobs_b = blobs.clone();
    let project_b = project.clone();
    let repo_b = repo.clone();
    let ws_b_id = ws_b.clone();
    *spy_meta.before_first_cas.lock().unwrap() = Some(Box::new(move || {
        Box::pin(async move {
            let store_b = Arc::new(CompositeStore::new(
                Arc::new(SqliteMetadataStore::open(&db_b).unwrap()),
                blobs_b,
            ));
            let ctx_b = super::engine::RepoContext::for_test(
                store_b.clone(),
                project_b,
                repo_b,
                None,
                Arc::new(super::engine::RepoCache::new(0)),
                crate::reconcile_op_heads::ReconcileKillSwitch::new(),
                ServerMetrics::new(),
            );
            let prepared_b = super::validate_and_persist_inline_changes(
                &ctx_b,
                vec![file("b.txt", "from replica b\n", 0)],
            )
            .await
            .unwrap();
            let req_b = RunActionsRequest {
                workspace_id: ws_b_id,
                min_seq: 0,
                actions: vec![act(action::Action::Commit(CommitAction {
                    message: "commit from replica b".into(),
                    paths: vec![],
                }))],
                inline_changes: vec![],
                expected_wc_commit_id: String::new(),
            };
            let metrics_b = ServerMetrics::new();
            let res_b = super::engine::run_jj_blocking(move || async move {
                let ws_name = WorkspaceNameBuf::from("ws-b".to_string());
                super::run_actions_once(
                    &ctx_b,
                    &metrics_b,
                    &ws_name,
                    &req_b,
                    jj_server_common::MAX_GRPC_MESSAGE_BYTES,
                    &prepared_b,
                    None,
                    false,
                )
                .await
            })
            .await
            .unwrap()
            .expect("replica b intervening inline commit must win first CAS");
            *replica_b_commit_slot.lock().unwrap() = Some(res_b.response.created_commit_id);
        })
    }));

    let res_a = replica_a
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws_a.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "commit from replica a".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file("a.txt", "from replica a\n", 0)],
            expected_wc_commit_id: wc_a0,
        }))
        .await;
    let commit_b = replica_b_commit
        .lock()
        .unwrap()
        .clone()
        .expect("replica b hook must have run");

    assert_eq!(
        spy_meta.cas_attempts.load(Ordering::SeqCst),
        2,
        "replica A must fail first SQLite CAS with CasConflict and succeed on retry"
    );
    assert_eq!(replica_a.store.get_op_heads(&repo).await.unwrap().len(), 1);

    let log = replica_a
        .query(&ws_a, 0, "log", &["--no-graph", "-r", "all()"])
        .await;
    assert!(log.contains("commit from replica a"), "{log}");
    assert!(log.contains("commit from replica b"), "{log}");

    let co_a = replica_a
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            from_tree_id: String::new(),
            to_commit_id: res_a.created_commit_id,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(
        co_a.changes
            .iter()
            .any(|c| c.path == "a.txt" && c.content == b"from replica a\n")
    );

    let co_b = replica_a
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            from_tree_id: String::new(),
            to_commit_id: commit_b,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(
        co_b.changes
            .iter()
            .any(|c| c.path == "b.txt" && c.content == b"from replica b\n")
    );

    // Same-workspace CAS race: when another replica advances `ws-a`'s `@` before replica A's
    // first CAS publish, replica A's retry must re-check `expected_wc_commit_id` and fail with
    // `FAILED_PRECONDITION` instead of mutating the moved `@`.
    let wc_a1 = res_a.wc_commit_id;
    spy_meta.cas_attempts.store(0, Ordering::SeqCst);
    let intervening_wc: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let intervening_wc_slot = Arc::clone(&intervening_wc);
    let db_race = db.clone();
    let blobs_race = blobs.clone();
    let project_race = project.clone();
    let repo_race = repo.clone();
    let ws_a_race = ws_a.clone();
    let wc_a1_race = wc_a1.clone();
    *spy_meta.before_first_cas.lock().unwrap() = Some(Box::new(move || {
        Box::pin(async move {
            let store_b = Arc::new(CompositeStore::new(
                Arc::new(SqliteMetadataStore::open(&db_race).unwrap()),
                blobs_race,
            ));
            let ctx_b = super::engine::RepoContext::for_test(
                store_b,
                project_race,
                repo_race,
                None,
                Arc::new(super::engine::RepoCache::new(0)),
                crate::reconcile_op_heads::ReconcileKillSwitch::new(),
                ServerMetrics::new(),
            );
            let prepared_b = super::validate_and_persist_inline_changes(
                &ctx_b,
                vec![file("race.txt", "from winning replica\n", 0)],
            )
            .await
            .unwrap();
            let req_b = RunActionsRequest {
                workspace_id: ws_a_race,
                min_seq: 0,
                actions: vec![act(action::Action::Commit(CommitAction {
                    message: "winning same-workspace commit".into(),
                    paths: vec![],
                }))],
                inline_changes: vec![],
                expected_wc_commit_id: wc_a1_race.clone(),
            };
            let expected_id = super::parse_optional_expected_wc_commit_id(&wc_a1_race).unwrap();
            let metrics_b = ServerMetrics::new();
            let res_b = super::engine::run_jj_blocking(move || async move {
                let ws_name = WorkspaceNameBuf::from("ws-a".to_string());
                super::run_actions_once(
                    &ctx_b,
                    &metrics_b,
                    &ws_name,
                    &req_b,
                    jj_server_common::MAX_GRPC_MESSAGE_BYTES,
                    &prepared_b,
                    expected_id.as_ref(),
                    false,
                )
                .await
            })
            .await
            .unwrap()
            .expect("winning same-workspace commit must succeed");
            *intervening_wc_slot.lock().unwrap() = Some(res_b.response.wc_commit_id);
        })
    }));

    let stale_err = replica_a
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_a.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "losing same-workspace commit".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file("loser.txt", "must not land\n", 0)],
            expected_wc_commit_id: wc_a1.clone(),
        }))
        .await
        .unwrap_err();
    assert_eq!(stale_err.code(), Code::FailedPrecondition);
    assert!(
        stale_err
            .message()
            .starts_with(jj_server_common::STALE_WC_ERROR_PREFIX),
        "unexpected same-workspace CAS race error: {}",
        stale_err.message()
    );
    assert_eq!(
        spy_meta.cas_attempts.load(Ordering::SeqCst),
        1,
        "retry must abort before attempting a second CAS publish once @ moved"
    );
    let winning_wc = intervening_wc
        .lock()
        .unwrap()
        .clone()
        .expect("same-workspace race hook must have run");
    let after_race = replica_a
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws_a.clone(),
            min_seq: 0,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(after_race.wc_commit_id, winning_wc);
    assert!(
        !after_race.output.contains("loser.txt"),
        "{}",
        after_race.output
    );

    // Same-workspace CAS race for dirty `Query` (`snapshot_for_query`): when another replica
    // advances `ws-a`'s `@` before replica A's first snapshot CAS publish, replica A's retry must
    // re-check `expected_wc_commit_id` and fail with `FAILED_PRECONDITION` instead of snapshotting
    // onto the moved `@`.
    spy_meta.cas_attempts.store(0, Ordering::SeqCst);
    let query_intervening_wc: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let query_intervening_wc_slot = Arc::clone(&query_intervening_wc);
    let db_qrace = db.clone();
    let blobs_qrace = blobs.clone();
    let project_qrace = project.clone();
    let repo_qrace = repo.clone();
    let ws_a_qrace = ws_a.clone();
    let wc_qrace = winning_wc.clone();
    *spy_meta.before_first_cas.lock().unwrap() = Some(Box::new(move || {
        Box::pin(async move {
            let store_b = Arc::new(CompositeStore::new(
                Arc::new(SqliteMetadataStore::open(&db_qrace).unwrap()),
                blobs_qrace,
            ));
            let ctx_b = super::engine::RepoContext::for_test(
                store_b,
                project_qrace,
                repo_qrace,
                None,
                Arc::new(super::engine::RepoCache::new(0)),
                crate::reconcile_op_heads::ReconcileKillSwitch::new(),
                ServerMetrics::new(),
            );
            let prepared_b = super::validate_and_persist_inline_changes(
                &ctx_b,
                vec![file("query-race-winner.txt", "from winning replica\n", 0)],
            )
            .await
            .unwrap();
            let req_b = RunActionsRequest {
                workspace_id: ws_a_qrace,
                min_seq: 0,
                actions: vec![act(action::Action::Commit(CommitAction {
                    message: "winning commit during dirty query race".into(),
                    paths: vec![],
                }))],
                inline_changes: vec![],
                expected_wc_commit_id: wc_qrace.clone(),
            };
            let expected_id = super::parse_optional_expected_wc_commit_id(&wc_qrace).unwrap();
            let metrics_b = ServerMetrics::new();
            let res_b = super::engine::run_jj_blocking(move || async move {
                let ws_name = WorkspaceNameBuf::from("ws-a".to_string());
                super::run_actions_once(
                    &ctx_b,
                    &metrics_b,
                    &ws_name,
                    &req_b,
                    jj_server_common::MAX_GRPC_MESSAGE_BYTES,
                    &prepared_b,
                    expected_id.as_ref(),
                    false,
                )
                .await
            })
            .await
            .unwrap()
            .expect("winning same-workspace commit during query race must succeed");
            *query_intervening_wc_slot.lock().unwrap() = Some(res_b.response.wc_commit_id);
        })
    }));

    let stale_q_err = replica_a
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws_a.clone(),
            min_seq: 0,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
            inline_changes: vec![file("query-loser.txt", "must not land\n", 0)],
            expected_wc_commit_id: winning_wc.clone(),
        }))
        .await
        .unwrap_err();
    assert_eq!(stale_q_err.code(), Code::FailedPrecondition);
    assert!(
        stale_q_err
            .message()
            .starts_with(jj_server_common::STALE_WC_ERROR_PREFIX),
        "unexpected dirty Query same-workspace CAS race error: {}",
        stale_q_err.message()
    );
    assert_eq!(
        spy_meta.cas_attempts.load(Ordering::SeqCst),
        1,
        "dirty Query retry must abort before attempting a second CAS publish once @ moved"
    );
    let query_winning_wc = query_intervening_wc
        .lock()
        .unwrap()
        .clone()
        .expect("dirty Query same-workspace race hook must have run");
    let after_q_race = replica_a
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws_a,
            min_seq: 0,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(after_q_race.wc_commit_id, query_winning_wc);
    assert!(
        !after_q_race.output.contains("query-loser.txt"),
        "{}",
        after_q_race.output
    );
    let _ = ws_b;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_changes_conflicted_file_with_marker_like_content_preserves_long_markers() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj-long-markers");
    let repo = unique("repo-long-markers");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    // Content lines containing 7-char `-------` and `=======` force jj_lib to materialize
    // conflicts with longer (11-char) markers.
    let base_doc =
        "-------\nhunk1: base\n=======\nc1\nc2\nc3\nc4\nc5\n-------\nhunk2: base\n=======\n";
    let side1_doc =
        "-------\nhunk1: side1\n=======\nc1\nc2\nc3\nc4\nc5\n-------\nhunk2: side1\n=======\n";
    let side2_doc =
        "-------\nhunk1: side2\n=======\nc1\nc2\nc3\nc4\nc5\n-------\nhunk2: side2\n=======\n";

    let base = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "base".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file("notes.md", base_doc, 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .created_commit_id;

    h.run(
        &ws,
        0,
        vec![act(action::Action::New(NewAction {
            parent_revisions: vec![base.clone()],
            message: String::new(),
            no_edit: false,
        }))],
    )
    .await;
    let side1 = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "side1".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file("notes.md", side1_doc, 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .created_commit_id;

    h.run(
        &ws,
        0,
        vec![act(action::Action::New(NewAction {
            parent_revisions: vec![base],
            message: String::new(),
            no_edit: false,
        }))],
    )
    .await;
    let side2 = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "side2".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file("notes.md", side2_doc, 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .created_commit_id;

    let merged = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![side1, side2],
                message: "merge".into(),
                bookmark_name: String::new(),
            }))],
        )
        .await;
    assert!(merged.conflicted_paths.contains(&"notes.md".to_string()));

    let co = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project.clone(),
            repo_id: repo,
            from_tree_id: String::new(),
            to_commit_id: merged.wc_commit_id,
        }))
        .await
        .unwrap()
        .into_inner();
    let mat = String::from_utf8(
        co.changes
            .iter()
            .find(|c| c.path == "notes.md")
            .unwrap()
            .content
            .clone(),
    )
    .unwrap();
    assert!(
        mat.contains("<<<<<<<<<<<"),
        "expected 11-char conflict markers, got:\n{mat}"
    );

    // Snapshotting the unchanged materialized conflict must keep notes.md conflicted
    // rather than silently resolving it into a plain file with raw markers.
    let unchanged_snap = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![file("notes.md", &mat, 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await;
    assert!(
        unchanged_snap
            .conflicted_paths
            .contains(&"notes.md".to_string()),
        "unchanged long-marker conflict must remain conflicted"
    );

    // Partially resolving hunk 1 while leaving hunk 2's 11-char markers intact must
    // preserve the conflict and propagate hunk 1's resolution to every side.
    let first_start = mat.find("<<<<<<<<<<<").expect("hunk 1 start");
    let first_end = mat[first_start..].find(">>>>>>>>>>>").expect("hunk 1 end") + first_start;
    let first_end_nl = mat[first_end..].find('\n').expect("hunk 1 newline") + first_end + 1;
    let partial = format!(
        "{}hunk1: resolved\n{}",
        &mat[..first_start],
        &mat[first_end_nl..]
    );
    assert!(
        partial.contains("<<<<<<<<<<<"),
        "hunk 2 markers must remain"
    );

    let partial_snap = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws,
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![file("notes.md", &partial, 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await;
    assert!(
        partial_snap
            .conflicted_paths
            .contains(&"notes.md".to_string()),
        "partially resolved long-marker conflict must remain conflicted"
    );

    let wc_commit = h
        .store
        .get_commit(&project, &hex::decode(&partial_snap.wc_commit_id).unwrap())
        .await
        .unwrap();
    assert_eq!(wc_commit.root_tree_id.len(), 3);
    for root_tid in &wc_commit.root_tree_id {
        let entries = h.store.get_tree(&project, root_tid).await.unwrap();
        let entry = entries.iter().find(|e| e.name == "notes.md").unwrap();
        match entry.value.as_ref().and_then(|v| v.value.as_ref()) {
            Some(jj_server_common::backend::tree_value::Value::File(f)) => {
                let bytes = h
                    .store
                    .get_file_range(&project, &f.id, 0, None)
                    .await
                    .unwrap();
                let text = String::from_utf8(bytes.to_vec()).unwrap();
                assert!(
                    text.contains("hunk1: resolved\n"),
                    "hunk 1 resolution should propagate to every conflict side: {text:?}"
                );
            }
            other => panic!("expected File for notes.md, got {other:?}"),
        }
    }
}

struct InlineConflictCountingBlobStore {
    inner: Arc<MemoryBlobStore>,
    read_ids: std::sync::Mutex<Vec<Vec<u8>>>,
}

impl InlineConflictCountingBlobStore {
    fn new() -> Self {
        Self {
            inner: Arc::new(MemoryBlobStore::new()),
            read_ids: std::sync::Mutex::new(Vec::new()),
        }
    }
    fn take_read_ids(&self) -> Vec<Vec<u8>> {
        std::mem::take(&mut *self.read_ids.lock().unwrap())
    }
}

#[tonic::async_trait]
impl BlobStore for InlineConflictCountingBlobStore {
    fn location_id(&self) -> &str {
        self.inner.location_id()
    }
    async fn put_blob(&self, blob_id: &[u8], data: bytes::Bytes) -> crate::store::StoreResult<()> {
        self.inner.put_blob(blob_id, data).await
    }
    async fn get_blob(&self, blob_id: &[u8]) -> crate::store::StoreResult<Option<bytes::Bytes>> {
        self.read_ids.lock().unwrap().push(blob_id.to_vec());
        self.inner.get_blob(blob_id).await
    }
    async fn get_blob_range(
        &self,
        blob_id: &[u8],
        offset: u64,
        length: Option<u64>,
    ) -> crate::store::StoreResult<Option<bytes::Bytes>> {
        self.read_ids.lock().unwrap().push(blob_id.to_vec());
        self.inner.get_blob_range(blob_id, offset, length).await
    }
    async fn get_blob_range_with_record(
        &self,
        record: &crate::store::BlobRecord,
        offset: u64,
        length: Option<u64>,
    ) -> crate::store::StoreResult<Option<bytes::Bytes>> {
        self.read_ids.lock().unwrap().push(record.blob_id.clone());
        self.inner
            .get_blob_range_with_record(record, offset, length)
            .await
    }
    async fn get_blob_range_stream(
        self: Arc<Self>,
        record: crate::store::BlobRecord,
        offset: u64,
        length: Option<u64>,
    ) -> crate::store::StoreResult<
        Option<tokio::sync::mpsc::Receiver<crate::store::StoreResult<bytes::Bytes>>>,
    > {
        self.read_ids.lock().unwrap().push(record.blob_id.clone());
        self.inner
            .clone()
            .get_blob_range_stream(record, offset, length)
            .await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_changes_conflict_scan_guards_oversized_sides_and_total_budget() {
    use bytes::Bytes;

    use crate::store::MemoryMetadataStore;

    let blobs = Arc::new(InlineConflictCountingBlobStore::new());
    let store = Arc::new(CompositeStore::new(
        Arc::new(MemoryMetadataStore::new()),
        blobs.clone(),
    ));
    let h = harness(store.clone());
    let project = unique("proj-cguard");
    let repo = unique("repo-cguard");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    // Part 1: Existing conflict side exceeding MAX_INLINE_FILE_BYTES falls back to plain()
    // without reading the oversized conflict-side blobs from BlobStore.
    let big_pad = "x".repeat(super::MAX_INLINE_FILE_BYTES + 128);
    let big_base = format!("{big_pad}\nbase\n").into_bytes();
    let big_s1 = format!("{big_pad}\nside1\n").into_bytes();
    let big_s2 = format!("{big_pad}\nside2\n").into_bytes();
    let big_base_id = crate::hash_utils::try_compute_git_blob_hash(&big_base).unwrap();
    let big_s1_id = crate::hash_utils::try_compute_git_blob_hash(&big_s1).unwrap();
    let big_s2_id = crate::hash_utils::try_compute_git_blob_hash(&big_s2).unwrap();
    for (id, data) in [
        (&big_base_id, big_base),
        (&big_s1_id, big_s1),
        (&big_s2_id, big_s2),
    ] {
        store
            .put_file(&project, id, Bytes::from(data))
            .await
            .unwrap();
    }

    let base_c = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "big base".into(),
                paths: vec![],
            }))],
            inline_changes: vec![ChangeEntry {
                path: "big.txt".into(),
                kind: ChangeKind::File as i32,
                file_id: big_base_id.clone(),
                ..Default::default()
            }],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .created_commit_id;

    h.run(
        &ws,
        0,
        vec![act(action::Action::New(NewAction {
            parent_revisions: vec![base_c.clone()],
            message: String::new(),
            no_edit: false,
        }))],
    )
    .await;
    let s1_c = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "big s1".into(),
                paths: vec![],
            }))],
            inline_changes: vec![ChangeEntry {
                path: "big.txt".into(),
                kind: ChangeKind::File as i32,
                file_id: big_s1_id.clone(),
                ..Default::default()
            }],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .created_commit_id;

    h.run(
        &ws,
        0,
        vec![act(action::Action::New(NewAction {
            parent_revisions: vec![base_c],
            message: String::new(),
            no_edit: false,
        }))],
    )
    .await;
    let s2_c = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "big s2".into(),
                paths: vec![],
            }))],
            inline_changes: vec![ChangeEntry {
                path: "big.txt".into(),
                kind: ChangeKind::File as i32,
                file_id: big_s2_id.clone(),
                ..Default::default()
            }],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .created_commit_id;

    let big_merge = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![s1_c, s2_c],
                message: "big merge".into(),
                bookmark_name: String::new(),
            }))],
        )
        .await;
    assert!(big_merge.conflicted_paths.contains(&"big.txt".to_string()));

    let _ = blobs.take_read_ids();
    let marker_payload = "<<<<<<< conflict 1 of 1\n+++++++\nside1\n-------\nbase\n+++++++\nside2\n>>>>>>> conflict 1 of 1 ends\n";
    let big_snap = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![file("big.txt", marker_payload, 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await;
    let reads = blobs.take_read_ids();
    assert!(
        !big_snap.conflicted_paths.contains(&"big.txt".to_string()),
        "oversized conflict sides must fall back to plain file replacement"
    );
    assert!(
        !reads.contains(&big_base_id) && !reads.contains(&big_s1_id) && !reads.contains(&big_s2_id),
        "oversized conflict-side blobs must never be read from BlobStore"
    );

    // Part 2: Cumulative 16 MiB conflict-scan budget across multiple conflicted paths.
    // Each 2-way conflict (3 terms) charges 3 x ~600 KiB replicated incoming + 3 x ~600 KiB
    // sides (~3.52 MiB per path): 4 files (~14.1 MiB <= 16 MiB) stay conflicted; the 5th
    // (~17.6 MiB > 16 MiB) falls back to plain() without reading its conflict-side blobs.
    let pad_a = "a".repeat(600 * 1024);
    let pad_b = "b".repeat(600 * 1024);
    let a_base = format!("{pad_a}\nbase\n");
    let a_s1 = format!("{pad_a}\nside1\n");
    let a_s2 = format!("{pad_a}\nside2\n");
    let b_base = format!("{pad_b}\nbase\n");
    let b_s1 = format!("{pad_b}\nside1\n");
    let b_s2 = format!("{pad_b}\nside2\n");
    let b_base_id = crate::hash_utils::try_compute_git_blob_hash(b_base.as_bytes()).unwrap();
    let b_s1_id = crate::hash_utils::try_compute_git_blob_hash(b_s1.as_bytes()).unwrap();
    let b_s2_id = crate::hash_utils::try_compute_git_blob_hash(b_s2.as_bytes()).unwrap();

    let bud_base = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "budget base".into(),
                paths: vec![],
            }))],
            inline_changes: vec![
                file("b0.txt", &a_base, 0),
                file("b1.txt", &a_base, 0),
                file("b2.txt", &a_base, 0),
                file("b3.txt", &a_base, 0),
                file("b4.txt", &b_base, 0),
            ],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .created_commit_id;

    h.run(
        &ws,
        0,
        vec![act(action::Action::New(NewAction {
            parent_revisions: vec![bud_base.clone()],
            message: String::new(),
            no_edit: false,
        }))],
    )
    .await;
    let bud_s1 = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "budget s1".into(),
                paths: vec![],
            }))],
            inline_changes: vec![
                file("b0.txt", &a_s1, 0),
                file("b1.txt", &a_s1, 0),
                file("b2.txt", &a_s1, 0),
                file("b3.txt", &a_s1, 0),
                file("b4.txt", &b_s1, 0),
            ],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .created_commit_id;

    h.run(
        &ws,
        0,
        vec![act(action::Action::New(NewAction {
            parent_revisions: vec![bud_base],
            message: String::new(),
            no_edit: false,
        }))],
    )
    .await;
    let bud_s2 = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "budget s2".into(),
                paths: vec![],
            }))],
            inline_changes: vec![
                file("b0.txt", &a_s2, 0),
                file("b1.txt", &a_s2, 0),
                file("b2.txt", &a_s2, 0),
                file("b3.txt", &a_s2, 0),
                file("b4.txt", &b_s2, 0),
            ],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .created_commit_id;

    let bud_merge = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![bud_s1, bud_s2],
                message: "budget merge".into(),
                bookmark_name: String::new(),
            }))],
        )
        .await;
    assert_eq!(bud_merge.conflicted_paths.len(), 5);

    let co = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project,
            repo_id: repo,
            from_tree_id: String::new(),
            to_commit_id: bud_merge.wc_commit_id,
        }))
        .await
        .unwrap()
        .into_inner();
    let mut inline_entries = Vec::new();
    for path in ["b0.txt", "b1.txt", "b2.txt", "b3.txt", "b4.txt"] {
        let content = co
            .changes
            .iter()
            .find(|c| c.path == path)
            .unwrap()
            .content
            .clone();
        assert!(content.len() <= super::MAX_INLINE_FILE_BYTES);
        inline_entries.push(ChangeEntry {
            path: path.into(),
            kind: ChangeKind::File as i32,
            content,
            ..Default::default()
        });
    }

    let _ = blobs.take_read_ids();
    let bud_snap = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws,
            min_seq: 0,
            actions: vec![],
            inline_changes: inline_entries,
            expected_wc_commit_id: String::new(),
        }))
        .await;
    let reads = blobs.take_read_ids();
    for path in ["b0.txt", "b1.txt", "b2.txt", "b3.txt"] {
        assert!(
            bud_snap.conflicted_paths.contains(&path.to_string()),
            "{path} should remain conflicted within 16 MiB budget"
        );
    }
    assert!(
        !bud_snap.conflicted_paths.contains(&"b4.txt".to_string()),
        "b4.txt exceeding 16 MiB cumulative budget must fall back to plain()"
    );
    assert!(
        !reads.contains(&b_base_id) && !reads.contains(&b_s1_id) && !reads.contains(&b_s2_id),
        "over-budget conflict-side blobs for b4.txt must not be read from BlobStore"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_changes_conflict_scan_caps_arity_and_replicated_input_bytes() {
    use crate::store::MemoryMetadataStore;

    let blobs = Arc::new(InlineConflictCountingBlobStore::new());
    let store = Arc::new(CompositeStore::new(
        Arc::new(MemoryMetadataStore::new()),
        blobs.clone(),
    ));
    let h = harness(store.clone());
    let project = unique("proj-carity");
    let repo = unique("repo-carity");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    let base_text = "base\n";
    let mut side_blob_ids =
        vec![crate::hash_utils::try_compute_git_blob_hash(base_text.as_bytes()).unwrap()];
    let base_c = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "base".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file("conflict.txt", base_text, 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .created_commit_id;

    // Build 18 tiny divergent branches off `base_c` so merging 17 yields 33 simplified terms
    // (exactly MAX_CONFLICT_SCAN_TERMS) and merging 18 yields 35 simplified terms (> 33).
    let mut side_commits = Vec::with_capacity(18);
    for i in 0..18 {
        let content = format!("side-{i}\n");
        side_blob_ids
            .push(crate::hash_utils::try_compute_git_blob_hash(content.as_bytes()).unwrap());
        h.run(
            &ws,
            0,
            vec![act(action::Action::New(NewAction {
                parent_revisions: vec![base_c.clone()],
                message: String::new(),
                no_edit: false,
            }))],
        )
        .await;
        let cid = h
            .run_req(Request::new(RunActionsRequest {
                workspace_id: ws.clone(),
                min_seq: 0,
                actions: vec![act(action::Action::Commit(CommitAction {
                    message: format!("side {i}"),
                    paths: vec![],
                }))],
                inline_changes: vec![file("conflict.txt", &content, 0)],
                expected_wc_commit_id: String::new(),
            }))
            .await
            .created_commit_id;
        side_commits.push(cid);
    }

    // 1. 17-side (33-term) conflict is at MAX_CONFLICT_SCAN_TERMS:
    //    - small materialized markers keep the conflict algebraic;
    //    - an incoming file whose `size_bytes * 33` exceeds MAX_CONFLICT_SCAN_TOTAL_BYTES (16 MiB)
    //      falls back to plain() with zero conflict-side blob reads even though every conflict-side
    //      blob is only a few bytes.
    let merge17 = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Merge(MergeAction {
                parent_revisions: side_commits[..17].to_vec(),
                message: "merge 17 sides".into(),
                bookmark_name: String::new(),
            }))],
        )
        .await;
    assert!(
        merge17
            .conflicted_paths
            .contains(&"conflict.txt".to_string())
    );
    let wc17 = store
        .get_commit(&project, &hex::decode(&merge17.wc_commit_id).unwrap())
        .await
        .unwrap();
    assert_eq!(
        wc17.root_tree_id.len(),
        super::snapshot::MAX_CONFLICT_SCAN_TERMS
    );

    let co17 = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            from_tree_id: String::new(),
            to_commit_id: merge17.wc_commit_id,
        }))
        .await
        .unwrap()
        .into_inner();
    let mat17 = String::from_utf8(
        co17.changes
            .iter()
            .find(|c| c.path == "conflict.txt")
            .unwrap()
            .content
            .clone(),
    )
    .unwrap();

    let small_snap17 = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![file("conflict.txt", &mat17, 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await;
    assert!(
        small_snap17
            .conflicted_paths
            .contains(&"conflict.txt".to_string()),
        "33-term conflict with small incoming content should stay conflicted"
    );

    let replicated_over_budget = format!("{}\n{mat17}", "p".repeat(600 * 1024));
    assert!(replicated_over_budget.len() <= super::MAX_INLINE_FILE_BYTES);
    assert!(
        (replicated_over_budget.len() as u64) * (super::snapshot::MAX_CONFLICT_SCAN_TERMS as u64)
            > super::snapshot::MAX_CONFLICT_SCAN_TOTAL_BYTES
    );

    let _ = blobs.take_read_ids();
    let big_in_snap17 = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![file("conflict.txt", &replicated_over_budget, 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await;
    let reads17 = blobs.take_read_ids();
    assert!(
        !big_in_snap17
            .conflicted_paths
            .contains(&"conflict.txt".to_string()),
        "incoming size_bytes * term_count > 16 MiB must fall back to plain()"
    );
    assert!(
        side_blob_ids.iter().all(|id| !reads17.contains(id)),
        "over-budget replicated incoming content must not read any conflict-side blobs"
    );

    // 2. 18-side (35-term > MAX_CONFLICT_SCAN_TERMS) conflict falls back to plain() with zero
    //    conflict-side blob reads even when incoming content and all sides are tiny.
    let merge18 = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Merge(MergeAction {
                parent_revisions: side_commits,
                message: "merge 18 sides".into(),
                bookmark_name: String::new(),
            }))],
        )
        .await;
    assert!(
        merge18
            .conflicted_paths
            .contains(&"conflict.txt".to_string())
    );
    let wc18 = store
        .get_commit(&project, &hex::decode(&merge18.wc_commit_id).unwrap())
        .await
        .unwrap();
    assert_eq!(
        wc18.root_tree_id.len(),
        super::snapshot::MAX_CONFLICT_SCAN_TERMS + 2
    );

    let co18 = h
        .svc
        .checkout(Request::new(CheckoutRequest {
            project_id: project,
            repo_id: repo,
            from_tree_id: String::new(),
            to_commit_id: merge18.wc_commit_id,
        }))
        .await
        .unwrap()
        .into_inner();
    let mat18 = String::from_utf8(
        co18.changes
            .iter()
            .find(|c| c.path == "conflict.txt")
            .unwrap()
            .content
            .clone(),
    )
    .unwrap();
    assert!(
        (mat18.len() as u64) * (wc18.root_tree_id.len() as u64)
            < super::snapshot::MAX_CONFLICT_SCAN_TOTAL_BYTES
    );

    let _ = blobs.take_read_ids();
    let snap18 = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws,
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![file("conflict.txt", &mat18, 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await;
    let reads18 = blobs.take_read_ids();
    assert!(
        !snap18
            .conflicted_paths
            .contains(&"conflict.txt".to_string()),
        "high-arity conflict (> 33 terms) must fall back to plain()"
    );
    assert!(
        side_blob_ids.iter().all(|id| !reads18.contains(id)),
        "high-arity conflict (> 33 terms) must read zero conflict-side blobs"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wide_tree_diffs_avoid_pool_deadlock_and_batch_file_sizes() {
    use jj_lib::backend::TreeValue;
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo::Repo as _;
    use jj_lib::repo_path::RepoPath;

    use super::engine::{RepoContext, run_jj_blocking};
    use super::snapshot::{DIFF_SIZE_BATCH_ENTRIES, diff_trees_to_changes};
    use crate::jj_lib_adapters::tests::PooledMetadataStore;
    use crate::store::{CompositeStoreConfig, MemoryBlobStore};

    const SUBDIRS: usize = 24;

    async fn seed_wide_repo(
        pool_permits: usize,
    ) -> (
        Arc<PooledMetadataStore>,
        Arc<CompositeStore>,
        Harness,
        String,
        String,
        String,
        String,
        String,
    ) {
        let meta = Arc::new(PooledMetadataStore::new(
            pool_permits,
            std::time::Duration::from_millis(2),
        ));
        let store = Arc::new(CompositeStore::with_config(
            meta.clone(),
            Arc::new(MemoryBlobStore::new()),
            CompositeStoreConfig {
                inline_blob_threshold: 0,
                ..Default::default()
            },
        ));
        let h = harness(store.clone());
        let project = unique("proj-wide-diff");
        let repo = unique("repo-wide-diff");
        let ws = h.open(&project, &repo, "").await.workspace_id;

        let ctx = RepoContext::for_test(
            store.clone(),
            project.clone(),
            repo.clone(),
            None,
            Arc::new(super::engine::RepoCache::new(0)),
            crate::reconcile_op_heads::ReconcileKillSwitch::new(),
            ServerMetrics::new(),
        );
        let (base_tree_hex, wide_commit_hex) = run_jj_blocking(move || async move {
            let loaded = ctx.load_at_single_head().await?;
            let mut tx = loaded.start_transaction();
            let jj_store = tx.repo().store().clone();
            let empty = MergedTree::resolved(jj_store.clone(), jj_store.empty_tree_id().clone());

            let del_path = RepoPath::from_internal_string("old/to_delete.txt").unwrap();
            let del_fid = jj_store
                .write_file(del_path, &mut b"old content\n".as_slice())
                .await
                .unwrap();
            let mut b0 = MergedTreeBuilder::new(empty.clone());
            b0.set_or_remove(
                del_path.to_owned(),
                Some(TreeValue::File {
                    id: del_fid,
                    executable: false,
                    copy_id: jj_lib::backend::CopyId::placeholder(),
                }),
            );
            let t0 = b0.write_tree().await.unwrap();
            let c0 = tx
                .repo_mut()
                .new_commit(vec![jj_store.root_commit_id().clone()], t0.clone())
                .set_description("base commit")
                .write()
                .await
                .unwrap();

            let mut b1 = MergedTreeBuilder::new(empty);
            for i in 0..SUBDIRS {
                let path_str = format!("dir_{i:02}/file.txt");
                let p = RepoPath::from_internal_string(&path_str).unwrap();
                let payload = format!("subdir {i:02} line one\nsubdir {i:02} line two\n");
                let fid = jj_store
                    .write_file(p, &mut payload.as_bytes())
                    .await
                    .unwrap();
                b1.set_or_remove(
                    p.to_owned(),
                    Some(TreeValue::File {
                        id: fid,
                        executable: i % 2 == 0,
                        copy_id: jj_lib::backend::CopyId::placeholder(),
                    }),
                );
            }
            let sym_path = RepoPath::from_internal_string("dir_00/link").unwrap();
            let sid = jj_store.write_symlink(sym_path, "file.txt").await.unwrap();
            b1.set_or_remove(sym_path.to_owned(), Some(TreeValue::Symlink(sid)));
            let t1 = b1.write_tree().await.unwrap();
            let c1 = tx
                .repo_mut()
                .new_commit(vec![c0.id().clone()], t1)
                .set_description("wide commit")
                .write()
                .await
                .unwrap();
            tx.commit("seed wide diff fixture").await.unwrap();
            Ok((t0.tree_ids().as_resolved().unwrap().hex(), c1.id().hex()))
        })
        .await
        .unwrap();

        (
            meta,
            store,
            h,
            project,
            repo,
            ws,
            base_tree_hex,
            wide_commit_hex,
        )
    }

    // 1) Single-permit pool (`max_conns = 1`): wide `diff_trees_to_changes` (`Checkout`) and
    // `render_tree_diff` (`Query` unified, `--stat`, and early `max_bytes` break) all complete
    // without deadlock or mid-flight `get_tree` drops, and `diff_trees_to_changes` batches sizes.
    let (meta1, store1, h1, proj1, repo1, ws1, base_tree_hex1, wide_commit_hex1) =
        seed_wide_repo(1).await;

    meta1.reset_counters();
    let co = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        h1.svc.checkout(Request::new(CheckoutRequest {
            project_id: proj1.clone(),
            repo_id: repo1.clone(),
            from_tree_id: base_tree_hex1.clone(),
            to_commit_id: wide_commit_hex1.clone(),
        })),
    )
    .await
    .expect("1-permit Checkout must not deadlock")
    .unwrap()
    .into_inner();
    assert_eq!(co.changes.len(), SUBDIRS + 2);
    assert_eq!(co.changes[0].path, "old/to_delete.txt");
    assert_eq!(co.changes[0].kind, ChangeKind::Delete as i32);
    assert!(
        meta1.started_tree_reads() >= SUBDIRS,
        "cold store must read all {SUBDIRS} subdir trees, got {}",
        meta1.started_tree_reads()
    );
    assert_eq!(meta1.blob_size_calls(), 1);
    assert_eq!(meta1.blob_size_batch_lens(), vec![SUBDIRS]);
    meta1.wait_for_tree_reads_settled().await;
    assert_eq!(meta1.dropped_in_flight_tree_reads(), 0);
    assert_eq!(meta1.pool_available_permits(), 1);

    for (args, max_bytes, expect_truncated) in [
        (vec!["-r".into(), wide_commit_hex1.clone()], 65_536, false),
        (
            vec!["-r".into(), wide_commit_hex1.clone(), "--stat".into()],
            65_536,
            false,
        ),
        // Tiny `max_bytes` breaks out of `render_tree_diff` mid-stream while other `read_tree`
        // tasks are in flight; detached tasks must finish cleanly with zero mid-flight drops.
        (vec!["-r".into(), wide_commit_hex1.clone()], 128, true),
    ] {
        meta1.reset_counters();
        let resp = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            h1.svc.query(Request::new(QueryRequest {
                workspace_id: ws1.clone(),
                min_seq: 0,
                command: "diff".into(),
                args,
                max_bytes,
                inline_changes: vec![],
                expected_wc_commit_id: String::new(),
            })),
        )
        .await
        .expect("1-permit Query diff must not deadlock")
        .unwrap()
        .into_inner();
        assert_eq!(resp.exit_code, 0);
        assert_eq!(resp.truncated, expect_truncated);
        assert!(resp.output.contains("dir_00/file.txt"), "{}", resp.output);
        if !expect_truncated {
            assert!(resp.output.contains("dir_23/file.txt"), "{}", resp.output);
        }
        meta1.wait_for_tree_reads_settled().await;
        assert_eq!(meta1.dropped_in_flight_tree_reads(), 0);
        assert_eq!(meta1.completed_tree_reads(), meta1.started_tree_reads());
        assert_eq!(meta1.pool_available_permits(), 1);
    }

    // 2) Early `max_bytes` fail-fast and multi-chunk (> 256) batching in `diff_trees_to_changes`.
    let ctx1 = RepoContext::for_test(
        store1.clone(),
        proj1.clone(),
        repo1.clone(),
        None,
        Arc::new(super::engine::RepoCache::new(0)),
        crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        ServerMetrics::new(),
    );
    let meta1_for_chunks = meta1.clone();
    let wide_cid = jj_lib::backend::CommitId::from_bytes(&hex::decode(&wide_commit_hex1).unwrap());
    run_jj_blocking(move || async move {
        let cold_store = ctx1.standalone_store()?;
        let commit = cold_store.get_commit_async(&wide_cid).await.unwrap();
        let empty = MergedTree::resolved(cold_store.clone(), cold_store.empty_tree_id().clone());
        let wide_tree = commit.tree();

        meta1_for_chunks.reset_counters();
        let err = diff_trees_to_changes(&cold_store, &empty, &wide_tree, 128, 10_000)
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
        meta1_for_chunks.wait_for_tree_reads_settled().await;
        assert_eq!(meta1_for_chunks.dropped_in_flight_tree_reads(), 0);
        assert_eq!(meta1_for_chunks.pool_available_permits(), 1);

        // Seed > `DIFF_SIZE_BATCH_ENTRIES` files (270 across 27 subdirs, 10 files per subdir) so
        // `chunk_26` is still in flight when chunk 1 pauses at 256 entries, and reuse one shared
        // payload across two files in chunk 1 to verify `FileId` deduplication in
        // `get_blob_sizes_batch` while both files materialize with full byte accounting.
        let extra_files = 14usize;
        let total_files = DIFF_SIZE_BATCH_ENTRIES + extra_files;
        let shared_payload = "shared-chunk-payload\n";
        let mut builder = MergedTreeBuilder::new(empty.clone());
        for i in 0..total_files {
            let p_str = format!("chunk_{:02}/f_{i:03}.txt", i / 10);
            let p = RepoPath::from_internal_string(&p_str).unwrap();
            let data = if i < 2 {
                shared_payload.to_string()
            } else {
                format!("payload-{i:03}\n")
            };
            let fid = cold_store
                .write_file(p, &mut data.as_bytes())
                .await
                .unwrap();
            builder.set_or_remove(
                p.to_owned(),
                Some(TreeValue::File {
                    id: fid,
                    executable: false,
                    copy_id: jj_lib::backend::CopyId::placeholder(),
                }),
            );
        }
        let multi_chunk_tree = builder.write_tree().await.unwrap();
        let multi_chunk_tid = multi_chunk_tree.tree_ids().as_resolved().unwrap().clone();

        let fresh_store = ctx1.standalone_store()?;
        let fresh_empty =
            MergedTree::resolved(fresh_store.clone(), fresh_store.empty_tree_id().clone());
        let fresh_target = MergedTree::resolved(fresh_store.clone(), multi_chunk_tid.clone());
        meta1_for_chunks.reset_counters();
        let entries = diff_trees_to_changes(
            &fresh_store,
            &fresh_empty,
            &fresh_target,
            1024 * 1024,
            10_000,
        )
        .await?;
        assert_eq!(entries.len(), total_files);
        assert!(entries.windows(2).all(|w| w[0].path < w[1].path));
        assert_eq!(entries[0].path, "chunk_00/f_000.txt");
        assert_eq!(entries[1].path, "chunk_00/f_001.txt");
        assert_eq!(entries[0].content, shared_payload.as_bytes());
        assert_eq!(entries[1].content, shared_payload.as_bytes());
        assert_eq!(meta1_for_chunks.blob_size_calls(), 2);
        assert_eq!(
            meta1_for_chunks.blob_size_batch_lens(),
            vec![DIFF_SIZE_BATCH_ENTRIES - 1, extra_files]
        );
        meta1_for_chunks.wait_for_tree_reads_settled().await;
        assert_eq!(meta1_for_chunks.dropped_in_flight_tree_reads(), 0);

        // Verify both duplicate-FileId entries are charged in full against `max_bytes`.
        let exact_total_bytes: usize = entries.iter().map(|e| e.path.len() + e.content.len()).sum();
        let exact_store = ctx1.standalone_store()?;
        let exact_empty =
            MergedTree::resolved(exact_store.clone(), exact_store.empty_tree_id().clone());
        let exact_target = MergedTree::resolved(exact_store.clone(), multi_chunk_tid.clone());
        let exact_entries = diff_trees_to_changes(
            &exact_store,
            &exact_empty,
            &exact_target,
            exact_total_bytes,
            10_000,
        )
        .await?;
        assert_eq!(exact_entries.len(), total_files);
        let under_budget_store = ctx1.standalone_store()?;
        let under_empty = MergedTree::resolved(
            under_budget_store.clone(),
            under_budget_store.empty_tree_id().clone(),
        );
        let under_target = MergedTree::resolved(under_budget_store.clone(), multi_chunk_tid);
        meta1_for_chunks.reset_counters();
        let under_err = diff_trees_to_changes(
            &under_budget_store,
            &under_empty,
            &under_target,
            exact_total_bytes - 1,
            10_000,
        )
        .await
        .unwrap_err();
        assert_eq!(under_err.code(), Code::ResourceExhausted);
        meta1_for_chunks.wait_for_tree_reads_settled().await;
        assert_eq!(meta1_for_chunks.dropped_in_flight_tree_reads(), 0);
        Ok(())
    })
    .await
    .unwrap();

    // 3) Concurrent `Checkout` (`diff_trees_to_changes`) and `Query` (`render_tree_diff`) RPCs
    // competing over a 2-permit pool all complete without deadlock or connection drops.
    let (meta2, _store2, h2, proj2, repo2, ws2, base_tree_hex2, wide_commit_hex2) =
        seed_wide_repo(2).await;
    meta2.reset_counters();
    let f1 = h2.svc.checkout(Request::new(CheckoutRequest {
        project_id: proj2.clone(),
        repo_id: repo2.clone(),
        from_tree_id: base_tree_hex2.clone(),
        to_commit_id: wide_commit_hex2.clone(),
    }));
    let f2 = h2.svc.checkout(Request::new(CheckoutRequest {
        project_id: proj2,
        repo_id: repo2,
        from_tree_id: base_tree_hex2,
        to_commit_id: wide_commit_hex2.clone(),
    }));
    let f3 = h2.svc.query(Request::new(QueryRequest {
        workspace_id: ws2.clone(),
        min_seq: 0,
        command: "diff".into(),
        args: vec!["-r".into(), wide_commit_hex2.clone()],
        max_bytes: 65_536,
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    }));
    let f4 = h2.svc.query(Request::new(QueryRequest {
        workspace_id: ws2,
        min_seq: 0,
        command: "diff".into(),
        args: vec!["-r".into(), wide_commit_hex2, "--stat".into()],
        max_bytes: 65_536,
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    }));
    let (r1, r2, r3, r4) = tokio::time::timeout(std::time::Duration::from_secs(10), async move {
        tokio::join!(f1, f2, f3, f4)
    })
    .await
    .expect("concurrent wide diffs against 2-permit pool must not deadlock");
    assert_eq!(r1.unwrap().into_inner().changes.len(), SUBDIRS + 2);
    assert_eq!(r2.unwrap().into_inner().changes.len(), SUBDIRS + 2);
    assert!(r3.unwrap().into_inner().output.contains("dir_23/file.txt"));
    assert!(r4.unwrap().into_inner().output.contains("dir_23/file.txt"));
    meta2.wait_for_tree_reads_settled().await;
    assert_eq!(meta2.dropped_in_flight_tree_reads(), 0);
    assert_eq!(meta2.pool_available_permits(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn evolog_patch_and_revset_commits_avoid_pool_deadlock() {
    use jj_lib::backend::TreeValue;
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo::Repo as _;
    use jj_lib::repo_path::RepoPath;

    use super::engine::{RepoContext, run_jj_blocking};
    use crate::jj_lib_adapters::tests::PooledMetadataStore;
    use crate::store::{CompositeStoreConfig, MemoryBlobStore};

    const REWRITES: usize = 12;

    let meta = Arc::new(PooledMetadataStore::new(
        1,
        std::time::Duration::from_millis(2),
    ));
    let store = Arc::new(CompositeStore::with_config(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            ..Default::default()
        },
    ));
    let h = harness(store.clone());
    let project = unique("proj-evolog-pool");
    let repo = unique("repo-evolog-pool");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    let ctx = RepoContext::for_test(
        store.clone(),
        project.clone(),
        repo.clone(),
        None,
        Arc::new(super::engine::RepoCache::new(0)),
        crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        ServerMetrics::new(),
    );

    // Build:
    // - a 13-commit evolution history (`evolog -p` drives `walk_predecessors` `.buffered(8)`
    //   interleaved with `parent_tree` + `render_tree_diff`), including a multi-predecessor
    //   rewrite so multiple `read_commit` futures are concurrently in flight,
    // - a pure linear 4-rewrite evolution chain at the latest head operations so `c_tip` is
    //   already cached by `evaluate_single_commit` while parent ops `op_{n-1} -> op_{n-2}` are
    //   cold in `ServerOpStore::operation_cache` when `Buffered::poll_next` yields `entry_0`, and
    // - a 12-commit linear branch so `log -r all() -n 3 -p` drives `RevsetStreamExt::commits`
    //   `.buffered(8)` with early `.take(cap)` cancellation.
    let (tip_hex, linear_tip_hex) = run_jj_blocking(move || async move {
        let mut loaded = ctx.load_at_single_head().await?;
        let jj_store = loaded.store().clone();
        let empty = MergedTree::resolved(jj_store.clone(), jj_store.empty_tree_id().clone());

        // 1) Seed a linear chain of 12 commits for `log -r all() -n 3 -p`.
        let mut tx = loaded.start_transaction();
        let mut parent_id = jj_store.root_commit_id().clone();
        for i in 0..REWRITES {
            let p_str = format!("hist_{i:02}/item.txt");
            let p = RepoPath::from_internal_string(&p_str).unwrap();
            let payload = format!("branch commit {i:02}\n");
            let fid = jj_store
                .write_file(p, &mut payload.as_bytes())
                .await
                .unwrap();
            let mut b = MergedTreeBuilder::new(empty.clone());
            b.set_or_remove(
                p.to_owned(),
                Some(TreeValue::File {
                    id: fid,
                    executable: false,
                    copy_id: jj_lib::backend::CopyId::placeholder(),
                }),
            );
            let tree = b.write_tree().await.unwrap();
            let c = tx
                .repo_mut()
                .new_commit(vec![parent_id], tree)
                .set_description(format!("branch commit {i:02}"))
                .write()
                .await
                .unwrap();
            parent_id = c.id().clone();
        }
        loaded = tx.commit("seed branch history").await.unwrap();

        // 2) Create a commit and rewrite it `REWRITES` times across separate operations so
        //    `walk_predecessors` traverses a deep predecessor graph with buffered `read_commit`
        //    and cold parent `read_operation` lookups.
        let mut tx = loaded.start_transaction();
        let mut current = tx
            .repo_mut()
            .new_commit(vec![parent_id.clone()], empty.clone())
            .set_description("evo rev 00")
            .write()
            .await
            .unwrap();
        let mut prior_ids = vec![current.id().clone()];
        loaded = tx.commit("evo rev 00").await.unwrap();

        for i in 1..=REWRITES {
            let mut tx = loaded.start_transaction();
            let mut b = MergedTreeBuilder::new(empty.clone());
            for s in 0..4 {
                let p_str = format!("evo_{s:02}/file.txt");
                let p = RepoPath::from_internal_string(&p_str).unwrap();
                let payload = format!("evo rev {i:02} subdir {s:02}\n");
                let fid = jj_store
                    .write_file(p, &mut payload.as_bytes())
                    .await
                    .unwrap();
                b.set_or_remove(
                    p.to_owned(),
                    Some(TreeValue::File {
                        id: fid,
                        executable: false,
                        copy_id: jj_lib::backend::CopyId::placeholder(),
                    }),
                );
            }
            let tree = b.write_tree().await.unwrap();
            let mut builder = tx
                .repo_mut()
                .rewrite_commit(&current)
                .await
                .set_tree(tree)
                .set_description(format!("evo rev {i:02}"));
            if i == REWRITES {
                // Attach multiple predecessors on the final rewrite so `walk_predecessors`
                // fans out concurrent `read_commit` fetches immediately.
                builder = builder.set_predecessors(prior_ids.clone());
            }
            current = builder.write().await.unwrap();
            prior_ids.push(current.id().clone());
            tx.repo_mut().rebase_descendants().await.unwrap();
            loaded = tx.commit(format!("evo rev {i:02}")).await.unwrap();
        }
        let multi_tip = current.id().hex();

        // 3) Create a pure linear 4-rewrite chain recorded purely in operation `commit_predecessors`
        //    at the latest operations so `evolog -p` starts with `linear_tip` already cached in
        //    `Store::commit_cache` and cold parent ops in `ServerOpStore`.
        let mut tx = loaded.start_transaction();
        let mut linear = tx
            .repo_mut()
            .new_commit(vec![parent_id], empty.clone())
            .set_description("linear evo 0")
            .write()
            .await
            .unwrap();
        loaded = tx.commit("linear evo 0").await.unwrap();
        for i in 1..=4usize {
            let mut tx = loaded.start_transaction();
            let mut b = MergedTreeBuilder::new(empty.clone());
            for s in 0..3 {
                let p_str = format!("lin_{s:02}/file.txt");
                let p = RepoPath::from_internal_string(&p_str).unwrap();
                let payload = format!("linear evo {i} subdir {s:02}\n");
                let fid = jj_store
                    .write_file(p, &mut payload.as_bytes())
                    .await
                    .unwrap();
                b.set_or_remove(
                    p.to_owned(),
                    Some(TreeValue::File {
                        id: fid,
                        executable: false,
                        copy_id: jj_lib::backend::CopyId::placeholder(),
                    }),
                );
            }
            let tree = b.write_tree().await.unwrap();
            linear = tx
                .repo_mut()
                .rewrite_commit(&linear)
                .await
                .set_tree(tree)
                .set_description(format!("linear evo {i}"))
                .write()
                .await
                .unwrap();
            tx.repo_mut().rebase_descendants().await.unwrap();
            loaded = tx.commit(format!("linear evo {i}")).await.unwrap();
        }
        Ok((multi_tip, linear.id().hex()))
    })
    .await
    .unwrap();

    // Pure linear cold-parent-op `evolog -p`, full multi-predecessor `evolog -p`, early
    // `max_bytes` truncation, and `-n 3` early break on a 1-permit pool.
    for (args, max_bytes, expect_truncated, min_commits, min_ops, expected_substr) in [
        (
            vec!["-r".into(), linear_tip_hex.clone(), "-p".into()],
            65_536,
            false,
            5,
            4,
            "linear evo",
        ),
        (
            vec!["-r".into(), linear_tip_hex, "-p".into()],
            256,
            true,
            1,
            2,
            "linear evo",
        ),
        (
            vec!["-r".into(), tip_hex.clone(), "-p".into()],
            65_536,
            false,
            REWRITES,
            REWRITES,
            "evo rev",
        ),
        (
            vec!["-r".into(), tip_hex.clone(), "-p".into()],
            256,
            true,
            1,
            2,
            "evo rev",
        ),
        (
            vec!["-r".into(), tip_hex, "-n".into(), "3".into(), "-p".into()],
            65_536,
            false,
            3,
            2,
            "evo rev",
        ),
    ] {
        meta.reset_counters();
        let resp = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            h.svc.query(Request::new(QueryRequest {
                workspace_id: ws.clone(),
                min_seq: 0,
                command: "evolog".into(),
                args,
                max_bytes,
                inline_changes: vec![],
                expected_wc_commit_id: String::new(),
            })),
        )
        .await
        .expect("1-permit Query evolog -p must not deadlock")
        .unwrap()
        .into_inner();
        assert_eq!(resp.exit_code, 0);
        assert_eq!(resp.truncated, expect_truncated);
        assert!(resp.output.contains(expected_substr), "{}", resp.output);
        assert!(
            meta.started_commit_reads() >= min_commits,
            "expected at least {min_commits} commit reads, got {}",
            meta.started_commit_reads()
        );
        assert!(
            meta.started_op_reads() >= min_ops,
            "expected at least {min_ops} op reads, got {}",
            meta.started_op_reads()
        );
        meta.wait_for_reads_settled().await;
        assert_eq!(meta.dropped_in_flight_op_reads(), 0);
        assert_eq!(meta.dropped_in_flight_commit_reads(), 0);
        assert_eq!(meta.dropped_in_flight_tree_reads(), 0);
        assert_eq!(meta.completed_op_reads(), meta.started_op_reads());
        assert_eq!(meta.completed_commit_reads(), meta.started_commit_reads());
        assert_eq!(meta.completed_tree_reads(), meta.started_tree_reads());
        assert_eq!(meta.pool_available_permits(), 1);
    }

    // `log -r all() -n 3 -p` exercises `RevsetStreamExt::commits` `.buffered(8)` dropped early
    // via `.take(cap)` on a 1-permit pool with zero deadlock and zero dropped `get_commit` calls.
    meta.reset_counters();
    let log_resp = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        h.svc.query(Request::new(QueryRequest {
            workspace_id: ws,
            min_seq: 0,
            command: "log".into(),
            args: vec![
                "-r".into(),
                "all()".into(),
                "-n".into(),
                "3".into(),
                "-p".into(),
            ],
            max_bytes: 65_536,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        })),
    )
    .await
    .expect("1-permit Query log -n 3 -p must not deadlock")
    .unwrap()
    .into_inner();
    assert_eq!(log_resp.exit_code, 0);
    assert_eq!(log_resp.resolved_commit_ids.len(), 3);
    meta.wait_for_reads_settled().await;
    assert_eq!(meta.dropped_in_flight_op_reads(), 0);
    assert_eq!(meta.dropped_in_flight_commit_reads(), 0);
    assert_eq!(meta.dropped_in_flight_tree_reads(), 0);
    assert_eq!(meta.completed_op_reads(), meta.started_op_reads());
    assert_eq!(meta.completed_commit_reads(), meta.started_commit_reads());
    assert_eq!(meta.completed_tree_reads(), meta.started_tree_reads());
    assert_eq!(meta.pool_available_permits(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn diff_trees_to_changes_chunks_conflict_file_sizes_and_fails_fast_before_blob_reads() {
    use jj_lib::backend::TreeValue;
    use jj_lib::conflict_labels::ConflictLabels;
    use jj_lib::merge::Merge;
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;
    use jj_lib::repo_path::RepoPath;

    use super::engine::{RepoContext, run_jj_blocking};
    use super::snapshot::{DIFF_SIZE_BATCH_ENTRIES, diff_trees_to_changes};
    use crate::jj_lib_adapters::tests::PooledMetadataStore;
    use crate::store::{CompositeStoreConfig, MemoryBlobStore};

    let meta = Arc::new(PooledMetadataStore::new(1, std::time::Duration::ZERO));
    let store = Arc::new(CompositeStore::with_config(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            ..Default::default()
        },
    ));
    let h = harness(store.clone());
    let project = unique("proj-conflict-batch");
    let repo = unique("repo-conflict-batch");
    let _ws = h.open(&project, &repo, "").await.workspace_id;

    let ctx = RepoContext::for_test(
        store.clone(),
        project,
        repo,
        None,
        Arc::new(super::engine::RepoCache::new(0)),
        crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        ServerMetrics::new(),
    );

    let meta_worker = meta.clone();
    run_jj_blocking(move || async move {
        let jj_store = ctx.standalone_store()?;
        let empty = MergedTree::resolved(jj_store.clone(), jj_store.empty_tree_id().clone());

        // 1) A single < 256-entry diff chunk of 100 3-way `FileConflict` entries carries 299
        // unique `FileId`s (100 * 3 sides with one shared base blob across two files).
        // `get_file_sizes` must chunk those IDs at `DIFF_SIZE_BATCH_ENTRIES` (`[256, 43]`).
        const CONFLICT_FILES: usize = 100;
        let mut b_left = MergedTreeBuilder::new(empty.clone());
        let mut b_base = MergedTreeBuilder::new(empty.clone());
        let mut b_right = MergedTreeBuilder::new(empty.clone());
        for i in 0..CONFLICT_FILES {
            let path_str = format!("c_{i:03}.txt");
            let p = RepoPath::from_internal_string(&path_str).unwrap();
            let base_data = if i < 2 {
                "shared-base\n".to_string()
            } else {
                format!("base-{i:03}\n")
            };
            let left_data = format!("left-{i:03}\n");
            let right_data = format!("right-{i:03}\n");
            let base_id = jj_store
                .write_file(p, &mut base_data.as_bytes())
                .await
                .unwrap();
            let left_id = jj_store
                .write_file(p, &mut left_data.as_bytes())
                .await
                .unwrap();
            let right_id = jj_store
                .write_file(p, &mut right_data.as_bytes())
                .await
                .unwrap();
            for (builder, id) in [
                (&mut b_left, left_id),
                (&mut b_base, base_id),
                (&mut b_right, right_id),
            ] {
                builder.set_or_remove(
                    p.to_owned(),
                    Some(TreeValue::File {
                        id,
                        executable: false,
                        copy_id: jj_lib::backend::CopyId::placeholder(),
                    }),
                );
            }
        }
        let t_left = b_left.write_tree().await.unwrap();
        let t_base = b_base.write_tree().await.unwrap();
        let t_right = b_right.write_tree().await.unwrap();
        let conflict_tree = MergedTree::new(
            jj_store.clone(),
            Merge::from_vec(vec![
                t_left.tree_ids().as_resolved().unwrap().clone(),
                t_base.tree_ids().as_resolved().unwrap().clone(),
                t_right.tree_ids().as_resolved().unwrap().clone(),
            ]),
            ConflictLabels::unlabeled(),
        );

        meta_worker.reset_counters();
        let entries =
            diff_trees_to_changes(&jj_store, &empty, &conflict_tree, 1024 * 1024, 10_000).await?;
        assert_eq!(entries.len(), CONFLICT_FILES);
        assert!(
            entries
                .iter()
                .all(|e| String::from_utf8_lossy(&e.content).contains("<<<<<<<"))
        );
        let expected_unique_ids = CONFLICT_FILES * 3 - 1;
        assert_eq!(meta_worker.blob_size_calls(), 2);
        assert_eq!(
            meta_worker.blob_size_batch_lens(),
            vec![
                DIFF_SIZE_BATCH_ENTRIES,
                expected_unique_ids - DIFF_SIZE_BATCH_ENTRIES,
            ]
        );
        assert!(
            meta_worker
                .blob_size_batch_lens()
                .iter()
                .all(|&n| n <= DIFF_SIZE_BATCH_ENTRIES)
        );
        meta_worker.wait_for_reads_settled().await;
        assert_eq!(meta_worker.dropped_in_flight_tree_reads(), 0);
        assert_eq!(meta_worker.pool_available_permits(), 1);

        // 2) An oversized trailing file in a chunk must fail fast in pre-validation with ZERO
        // `get_blob_record` calls on earlier files in that chunk (even though all paths and
        // earlier files fit comfortably under `max_bytes`).
        let mut b_trailing = MergedTreeBuilder::new(empty.clone());
        for i in 0..5usize {
            let p_str = format!("a_{i:02}.txt");
            let p = RepoPath::from_internal_string(&p_str).unwrap();
            let data = vec![b'x'; 32];
            let fid = jj_store.write_file(p, &mut data.as_slice()).await.unwrap();
            b_trailing.set_or_remove(
                p.to_owned(),
                Some(TreeValue::File {
                    id: fid,
                    executable: false,
                    copy_id: jj_lib::backend::CopyId::placeholder(),
                }),
            );
        }
        let z_path = RepoPath::from_internal_string("z_oversized.txt").unwrap();
        let z_data = vec![b'Z'; 2_048];
        let z_fid = jj_store
            .write_file(z_path, &mut z_data.as_slice())
            .await
            .unwrap();
        b_trailing.set_or_remove(
            z_path.to_owned(),
            Some(TreeValue::File {
                id: z_fid,
                executable: false,
                copy_id: jj_lib::backend::CopyId::placeholder(),
            }),
        );
        let trailing_tree = b_trailing.write_tree().await.unwrap();

        meta_worker.reset_counters();
        let err = diff_trees_to_changes(&jj_store, &empty, &trailing_tree, 1_024, 10_000)
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
        assert_eq!(meta_worker.blob_size_calls(), 1);
        assert_eq!(
            meta_worker.blob_record_calls(),
            0,
            "oversized trailing file must fail fast in pre-validation with zero get_blob_record calls"
        );

        // 3) Cumulative byte overrun across files that each individually fit under `max_bytes`
        // also fails fast during pre-validation with zero `get_blob_record` calls.
        let mut b_cum = MergedTreeBuilder::new(empty.clone());
        for i in 0..5usize {
            let p_str = format!("m_{i:02}.txt");
            let p = RepoPath::from_internal_string(&p_str).unwrap();
            let data = vec![b'a' + (i as u8); 100];
            let fid = jj_store.write_file(p, &mut data.as_slice()).await.unwrap();
            b_cum.set_or_remove(
                p.to_owned(),
                Some(TreeValue::File {
                    id: fid,
                    executable: false,
                    copy_id: jj_lib::backend::CopyId::placeholder(),
                }),
            );
        }
        let cum_tree = b_cum.write_tree().await.unwrap();
        meta_worker.reset_counters();
        let err = diff_trees_to_changes(&jj_store, &empty, &cum_tree, 450, 10_000)
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
        assert_eq!(meta_worker.blob_size_calls(), 1);
        assert_eq!(meta_worker.blob_record_calls(), 0);

        // 4) An oversized trailing `FileConflict` (both single-side > remaining and 5-term
        // combined sum > 3 * remaining) preceded by a small normal file fails fast in
        // pre-validation via `check_conflict_blob_sizes` with zero `get_blob_record` calls.
        let small_path = RepoPath::from_internal_string("a_small.txt").unwrap();
        let small_fid = jj_store
            .write_file(small_path, &mut b"small earlier!!\n".as_slice())
            .await
            .unwrap();
        let conflict_path = RepoPath::from_internal_string("z_conflict.txt").unwrap();
        let build_side = |store: Arc<jj_lib::store::Store>,
                          small: jj_lib::backend::FileId,
                          data: Vec<u8>| async move {
            let empty_t = MergedTree::resolved(store.clone(), store.empty_tree_id().clone());
            let mut b = MergedTreeBuilder::new(empty_t);
            b.set_or_remove(
                RepoPath::from_internal_string("a_small.txt")
                    .unwrap()
                    .to_owned(),
                Some(TreeValue::File {
                    id: small,
                    executable: false,
                    copy_id: jj_lib::backend::CopyId::placeholder(),
                }),
            );
            let fid = store
                .write_file(conflict_path, &mut data.as_slice())
                .await
                .unwrap();
            b.set_or_remove(
                conflict_path.to_owned(),
                Some(TreeValue::File {
                    id: fid,
                    executable: false,
                    copy_id: jj_lib::backend::CopyId::placeholder(),
                }),
            );
            b.write_tree()
                .await
                .unwrap()
                .tree_ids()
                .as_resolved()
                .unwrap()
                .clone()
        };

        // 4a) Single conflict side (500 bytes) > remaining (~359 bytes).
        let s1 = build_side(jj_store.clone(), small_fid.clone(), vec![b'1'; 100]).await;
        let s2 = build_side(jj_store.clone(), small_fid.clone(), vec![b'2'; 100]).await;
        let s3 = build_side(jj_store.clone(), small_fid.clone(), vec![b'3'; 500]).await;
        let single_side_conflict = MergedTree::new(
            jj_store.clone(),
            Merge::from_vec(vec![s1, s2, s3]),
            ConflictLabels::unlabeled(),
        );
        meta_worker.reset_counters();
        let err = diff_trees_to_changes(&jj_store, &empty, &single_side_conflict, 400, 10_000)
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
        assert_eq!(meta_worker.blob_size_calls(), 1);
        assert_eq!(meta_worker.blob_record_calls(), 0);

        // 4b) 5-term conflict where each side is 200 bytes (<= remaining ~309) but sum is
        // 1,000 bytes > 3 * remaining (~927).
        let mut five_sides = Vec::with_capacity(5);
        for b in 0..5u8 {
            five_sides
                .push(build_side(jj_store.clone(), small_fid.clone(), vec![b'A' + b; 200]).await);
        }
        let five_term_conflict = MergedTree::new(
            jj_store.clone(),
            Merge::from_vec(five_sides),
            ConflictLabels::unlabeled(),
        );
        meta_worker.reset_counters();
        let err = diff_trees_to_changes(&jj_store, &empty, &five_term_conflict, 350, 10_000)
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
        assert_eq!(meta_worker.blob_size_calls(), 1);
        assert_eq!(meta_worker.blob_record_calls(), 0);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn expected_wc_commit_id_precondition_guards_run_actions_and_query() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("stale-proj");
    let repo = unique("stale-repo");
    let opened = h.open(&project, &repo, "").await;
    let ws = opened.workspace_id.clone();
    let wc0 = opened.wc_commit_id.clone();

    // 1. Malformed non-empty `expected_wc_commit_id` fails with INVALID_ARGUMENT on both RPCs.
    for bad in ["not-hex", "   ", "abcd", &"a".repeat(42), &"g".repeat(40)] {
        let ra_err = h
            .svc
            .run_actions(Request::new(RunActionsRequest {
                workspace_id: ws.clone(),
                min_seq: 0,
                actions: vec![],
                inline_changes: vec![file("bad.txt", "nope\n", 0)],
                expected_wc_commit_id: bad.to_string(),
            }))
            .await
            .unwrap_err();
        assert_eq!(
            ra_err.code(),
            Code::InvalidArgument,
            "RunActions should reject malformed expected_wc_commit_id {bad:?}: {ra_err}"
        );

        let q_err = h
            .svc
            .query(Request::new(QueryRequest {
                workspace_id: ws.clone(),
                min_seq: 0,
                command: "status".into(),
                args: vec![],
                max_bytes: 0,
                inline_changes: vec![],
                expected_wc_commit_id: bad.to_string(),
            }))
            .await
            .unwrap_err();
        assert_eq!(
            q_err.code(),
            Code::InvalidArgument,
            "Query should reject malformed expected_wc_commit_id {bad:?}: {q_err}"
        );
    }

    // 2. Matching `expected_wc_commit_id` (case-insensitive hex) succeeds and advances `@`.
    let committed = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "v1".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file("a.txt", "v1\n", 0)],
            expected_wc_commit_id: wc0.to_uppercase(),
        }))
        .await;
    let wc1 = committed.wc_commit_id.clone();
    assert_ne!(wc1, wc0);

    // Clean and dirty Query both succeed when `expected_wc_commit_id` matches `@`.
    let clean_q = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
            inline_changes: vec![],
            expected_wc_commit_id: wc1.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(clean_q.wc_commit_id, wc1);

    let dirty_q = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            command: "diff".into(),
            args: vec!["--name-only".into()],
            max_bytes: 0,
            inline_changes: vec![file("b.txt", "from query\n", 0)],
            expected_wc_commit_id: wc1.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    let wc2 = dirty_q.wc_commit_id.clone();
    assert_ne!(wc2, wc1);
    assert!(dirty_q.output.contains("b.txt"), "{}", dirty_q.output);

    // 3. Stale `expected_wc_commit_id` fails with FAILED_PRECONDITION without mutating `@` or
    //    persisting orphan inline blobs.
    let stale_ra_payload = b"must not land from stale RunActions\n";
    let stale_q_payload = b"must not land from stale Query\n";
    let stale_ra_blob = crate::hash_utils::try_compute_git_blob_hash(stale_ra_payload).unwrap();
    let stale_q_blob = crate::hash_utils::try_compute_git_blob_hash(stale_q_payload).unwrap();

    let stale_ra_dirty = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "stale commit".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file(
                "stale.txt",
                std::str::from_utf8(stale_ra_payload).unwrap(),
                0,
            )],
            expected_wc_commit_id: wc0.clone(),
        }))
        .await
        .unwrap_err();
    assert_eq!(stale_ra_dirty.code(), Code::FailedPrecondition);
    assert!(
        stale_ra_dirty
            .message()
            .starts_with(jj_server_common::STALE_WC_ERROR_PREFIX)
            && stale_ra_dirty.message().contains(&wc0)
            && stale_ra_dirty.message().contains(&wc2),
        "unexpected stale RunActions error: {}",
        stale_ra_dirty.message()
    );

    let stale_ra_clean = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Describe(DescribeAction {
                revision: "@".into(),
                message: "stale describe".into(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: wc1.clone(),
        }))
        .await
        .unwrap_err();
    assert_eq!(stale_ra_clean.code(), Code::FailedPrecondition);
    assert!(
        stale_ra_clean
            .message()
            .starts_with(jj_server_common::STALE_WC_ERROR_PREFIX)
    );

    let stale_q_dirty = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
            inline_changes: vec![file(
                "stale_q.txt",
                std::str::from_utf8(stale_q_payload).unwrap(),
                0,
            )],
            expected_wc_commit_id: wc0.clone(),
        }))
        .await
        .unwrap_err();
    assert_eq!(stale_q_dirty.code(), Code::FailedPrecondition);
    assert!(
        stale_q_dirty
            .message()
            .starts_with(jj_server_common::STALE_WC_ERROR_PREFIX)
    );

    let stale_q_clean = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
            inline_changes: vec![],
            expected_wc_commit_id: wc0.clone(),
        }))
        .await
        .unwrap_err();
    assert_eq!(stale_q_clean.code(), Code::FailedPrecondition);
    assert!(
        stale_q_clean
            .message()
            .starts_with(jj_server_common::STALE_WC_ERROR_PREFIX)
    );

    // Precheck must reject stale dirty RPCs before persisting inline blobs.
    let persisted = h
        .store
        .get_blob_sizes_batch(&project, &[stale_ra_blob, stale_q_blob])
        .await
        .unwrap();
    assert!(
        persisted.is_empty(),
        "stale dirty RPCs should fail before persisting inline blobs: {persisted:?}"
    );

    // Verify `@` stayed untouched at `wc2` with no stale files or description.
    let after = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            command: "diff".into(),
            args: vec!["--name-only".into()],
            max_bytes: 0,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(after.wc_commit_id, wc2);
    assert!(after.output.contains("b.txt"), "{}", after.output);
    assert!(!after.output.contains("stale.txt"), "{}", after.output);
    assert!(!after.output.contains("stale_q.txt"), "{}", after.output);

    let show_wc = h.query(&ws, 0, "show", &["@"]).await;
    assert!(!show_wc.contains("stale describe"), "{show_wc}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deep_chain_cold_workspace_avoids_full_history_scan() {
    use jj_server_common::v1::SquashAction;

    let (meta, lookups) = CountingCommitLookupMeta::new();
    let store = Arc::new(CompositeStore::new(
        Arc::new(meta),
        Arc::new(MemoryBlobStore::new()),
    ));
    let h = harness(store.clone());
    let project = unique("proj-deep-1000");
    let repo = unique("repo-deep-1000");
    store.register_project(&project, None).await.unwrap();

    // Seed a 1,000-commit linear chain directly in the project's Commits table.
    let empty_tree_id = jj_server_common::EMPTY_TREE_ID_BYTES.to_vec();
    let mut parent_id = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut chain_ids: Vec<Vec<u8>> = Vec::with_capacity(1_000);
    for i in 1..=1_000u64 {
        let sig = jj_server_common::backend::Signature {
            name: "Chain Bot".into(),
            email: "chain@example.com".into(),
            timestamp: Some(jj_server_common::backend::Timestamp {
                millis_since_epoch: 1_700_000_000_000 + (i as i64) * 1_000,
                tz_offset: 0,
            }),
        };
        let mut proto = jj_server_common::backend::Commit {
            parent_commit_ids: vec![parent_id],
            root_tree_id: vec![empty_tree_id.clone()],
            change_id: (i as u128).to_be_bytes().to_vec(),
            description: format!("chain commit {i:04}"),
            author: Some(sig.clone()),
            committer: Some(sig),
            ..Default::default()
        };
        let cid = verify_or_compute_git_commit_hash(&mut proto).unwrap();
        store.put_commit(&project, &cid, &proto).await.unwrap();
        parent_id = cid.clone();
        chain_ids.push(cid);
    }
    let tip_hex = hex::encode(chain_ids.last().unwrap());
    let c998_hex = hex::encode(&chain_ids[997]);

    // 1) Cold OpenWorkspace on top of the 1,000-commit chain must NOT walk all 1,000 commits.
    lookups.lock().unwrap().clear();
    let opened = h.open(&project, &repo, &tip_hex).await;
    let open_unique: std::collections::HashSet<Vec<u8>> =
        lookups.lock().unwrap().iter().cloned().collect();
    assert!(
        open_unique.len() < 32,
        "cold OpenWorkspace on 1,000-commit chain read {} distinct commits (expected < 32)",
        open_unique.len()
    );
    let ws = opened.workspace_id;

    // 2) Cold Query(log -n 10) must stream only the top 10 commits, never reading all 1,000.
    lookups.lock().unwrap().clear();
    let log_out = h.query(&ws, 0, "log", &["-n", "10"]).await;
    let log_unique: std::collections::HashSet<Vec<u8>> =
        lookups.lock().unwrap().iter().cloned().collect();
    assert!(
        log_out.contains("chain commit 1000"),
        "expected tip commit in log output:\n{log_out}"
    );
    assert!(
        log_out.contains("chain commit 0992"),
        "expected 9th parent commit in log -n 10 output:\n{log_out}"
    );
    assert!(
        !log_out.contains("chain commit 0001"),
        "log -n 10 must not return root-adjacent commits:\n{log_out}"
    );
    assert!(
        log_unique.len() < 32,
        "cold Query(log -n 10) read {} distinct commits out of 1,000 (expected < 32)",
        log_unique.len()
    );

    // 3) Cold Query(status) must touch only the working-copy commit and its immediate parent.
    lookups.lock().unwrap().clear();
    let status_out = h.query(&ws, 0, "status", &[]).await;
    let status_unique: std::collections::HashSet<Vec<u8>> =
        lookups.lock().unwrap().iter().cloned().collect();
    assert!(
        status_out.contains("The working copy has no changes."),
        "unexpected status: {status_out}"
    );
    assert!(
        status_unique.len() < 16,
        "cold Query(status) read {} distinct commits (expected < 16)",
        status_unique.len()
    );

    // 4) RunActions(commit, describe, rebase, squash) on the 1,000-commit chain stay bounded.
    lookups.lock().unwrap().clear();
    let committed1 = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "work 1".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file("a.txt", "alpha\n", 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await;
    assert!(!committed1.created_commit_id.is_empty());
    let commit_unique: std::collections::HashSet<Vec<u8>> =
        lookups.lock().unwrap().iter().cloned().collect();
    assert!(
        commit_unique.len() < 64,
        "RunActions(commit) read {} distinct commits (expected < 64)",
        commit_unique.len()
    );

    lookups.lock().unwrap().clear();
    h.run_req(Request::new(RunActionsRequest {
        workspace_id: ws.clone(),
        min_seq: 0,
        actions: vec![act(action::Action::Describe(DescribeAction {
            revision: "@-".into(),
            message: "work 1 described".into(),
        }))],
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    }))
    .await;
    let describe_unique: std::collections::HashSet<Vec<u8>> =
        lookups.lock().unwrap().iter().cloned().collect();
    assert!(
        describe_unique.len() < 64,
        "RunActions(describe) read {} distinct commits (expected < 64)",
        describe_unique.len()
    );

    // Add a second commit and rebase it onto commit 0998, then squash a follow-up edit into it.
    h.run_req(Request::new(RunActionsRequest {
        workspace_id: ws.clone(),
        min_seq: 0,
        actions: vec![act(action::Action::Commit(CommitAction {
            message: "work 2".into(),
            paths: vec![],
        }))],
        inline_changes: vec![file("b.txt", "beta-1\n", 0)],
        expected_wc_commit_id: String::new(),
    }))
    .await;

    lookups.lock().unwrap().clear();
    h.run_req(Request::new(RunActionsRequest {
        workspace_id: ws.clone(),
        min_seq: 0,
        actions: vec![act(action::Action::Rebase(RebaseAction {
            revisions: vec!["@-".into()],
            destinations: vec![c998_hex],
            ..Default::default()
        }))],
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    }))
    .await;
    let rebase_unique: std::collections::HashSet<Vec<u8>> =
        lookups.lock().unwrap().iter().cloned().collect();
    assert!(
        rebase_unique.len() < 128,
        "RunActions(rebase) read {} distinct commits (expected < 128)",
        rebase_unique.len()
    );

    lookups.lock().unwrap().clear();
    h.run_req(Request::new(RunActionsRequest {
        workspace_id: ws.clone(),
        min_seq: 0,
        actions: vec![act(action::Action::Squash(SquashAction {
            sources: vec!["@".into()],
            destination: "@-".into(),
            message: "work 2 squashed".into(),
            ..Default::default()
        }))],
        inline_changes: vec![file("b.txt", "beta-2\n", 0)],
        expected_wc_commit_id: String::new(),
    }))
    .await;
    let squash_unique: std::collections::HashSet<Vec<u8>> =
        lookups.lock().unwrap().iter().cloned().collect();
    assert!(
        squash_unique.len() < 128,
        "RunActions(squash) read {} distinct commits (expected < 128)",
        squash_unique.len()
    );
    let final_log = h.query(&ws, 0, "log", &["-n", "5"]).await;
    assert!(
        final_log.contains("work 2 squashed"),
        "expected squashed commit in log:\n{final_log}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repo_cache_repeat_calls_reset_index_walk_budget_per_rpc() {
    use jj_lib::ref_name::WorkspaceName;

    use super::revset_eval::evaluate_commits;
    use crate::jj_lib_adapters::{
        IndexWalkBudget, IndexWalkLimits, ServerIndex, with_index_walk_budget,
    };

    let store = Arc::new(CompositeStore::in_memory());
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig {
            repo_cache_entries: 16,
            ..WorkspacesConfig::default()
        },
    );
    let project = unique("proj-rc-budget");
    let repo = unique("repo-rc-budget");
    store.register_project(&project, None).await.unwrap();

    // Seed a 40-commit chain in the project.
    let empty_tree_id = jj_server_common::EMPTY_TREE_ID_BYTES.to_vec();
    let mut parent_id = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    for i in 1..=40u64 {
        let sig = jj_server_common::backend::Signature {
            name: "Cache Bot".into(),
            email: "cache@example.com".into(),
            timestamp: Some(jj_server_common::backend::Timestamp {
                millis_since_epoch: 1_700_000_000_000 + (i as i64) * 1_000,
                tz_offset: 0,
            }),
        };
        let mut proto = jj_server_common::backend::Commit {
            parent_commit_ids: vec![parent_id],
            root_tree_id: vec![empty_tree_id.clone()],
            change_id: (10_000 + i as u128).to_be_bytes().to_vec(),
            description: format!("cached chain {i:02}"),
            author: Some(sig.clone()),
            committer: Some(sig),
            ..Default::default()
        };
        let cid = verify_or_compute_git_commit_hash(&mut proto).unwrap();
        store.put_commit(&project, &cid, &proto).await.unwrap();
        parent_id = cid;
    }

    let ws = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            name: "default".into(),
            base_commit_id: hex::encode(&parent_id),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;

    // Repeated Query and RunActions RPCs hit RepoCache and verify bounded cache capacity.
    for round in 0..10 {
        let q = svc
            .query(Request::new(QueryRequest {
                workspace_id: ws.clone(),
                min_seq: 0,
                command: "log".into(),
                args: vec!["-n".into(), "25".into()],
                max_bytes: 0,
                inline_changes: vec![],
                expected_wc_commit_id: String::new(),
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(q.exit_code, 0, "round {round} log failed: {}", q.output);
    }
    assert!(
        svc.inner.repo_cache.hits() >= 9,
        "expected >= 9 RepoCache hits across 10 read queries, got {}",
        svc.inner.repo_cache.hits()
    );

    for step in 0..5 {
        svc.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: format!("cached step {step}"),
                paths: vec![],
            }))],
            inline_changes: vec![file(&format!("f{step}.txt"), "data\n", 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap();
    }
    svc.run_actions(Request::new(RunActionsRequest {
        workspace_id: ws.clone(),
        min_seq: 0,
        actions: vec![act(action::Action::New(NewAction {
            message: "cached follow-up new".into(),
            ..Default::default()
        }))],
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    }))
    .await
    .unwrap();

    // Verify directly on the cached ReadonlyRepo handle that:
    // 1) ServerIndex uses the bounded cached capacity (16,384) and flushes persisted overlay
    //    commits out of `overlay` so repeated mutations never accumulate overlays.
    // 2) Repeated per-RPC task-local budgets reset cleanly on the SAME cached ReadonlyRepo, so
    //    cumulative visits far exceeding a single budget never exhaust subsequent calls.
    let ctx = svc
        .read_context(None, &repo, "inspect cached server index")
        .await
        .unwrap();
    super::engine::run_jj_blocking(move || async move {
        let cached_repo = ctx.load_single_head_readonly().await?;
        let server_idx = cached_repo
            .readonly_index()
            .downcast_ref::<ServerIndex>()
            .expect("workspace_actions must use ServerIndex");
        assert_eq!(server_idx.commit_graph_cache_capacity(), 16_384);
        assert_eq!(
            server_idx.overlay_len(),
            0,
            "cached ReadonlyRepo must flush persisted overlay commits into commit_graph_cache"
        );

        let tight_limits = IndexWalkLimits {
            max_walk_commits: 64,
            max_total_walk_visits: 64,
            ..IndexWalkLimits::default()
        };
        // Each call evaluates `ancestors(@, 12)` (~12 visits). Running 10 sequential calls on
        // the SAME cached ReadonlyRepo totals ~120 visits (> 64), which would fail if visits
        // accumulated on the cached ServerIndex instead of resetting per RPC.
        for call in 0..10 {
            let commits = with_index_walk_budget(
                IndexWalkBudget::new(tight_limits),
                evaluate_commits(
                    cached_repo.as_ref(),
                    WorkspaceName::DEFAULT,
                    "ancestors(@, 12)",
                ),
            )
            .await
            .unwrap_or_else(|e| panic!("per-RPC call {call} unexpectedly failed: {e}"));
            assert_eq!(commits.len(), 12);
        }
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn divergent_op_heads_with_concurrent_rewrite_and_descendant_fail_closed() {
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo::Repo as _;

    let store = Arc::new(CompositeStore::in_memory());
    let h = harness(store.clone());
    let project = unique("proj-div-rewrite");
    let repo = unique("repo-div-rewrite");
    let opened = h.open(&project, &repo, "").await;
    let ws = opened.workspace_id;

    // Create base commit C1 on the workspace.
    let c1_resp = h
        .run_req(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "base commit C1".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file("base.txt", "v1\n", 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await;
    let c1_id_bytes = hex::decode(&c1_resp.created_commit_id).unwrap();

    // Fork two divergent op heads off the single head after C1:
    // - Branch A rewrites C1 -> C1' (with updated description)
    // - Branch B adds a new descendant C2 on top of original C1
    let ctx = h
        .svc
        .write_context(None, &repo, "setup divergent rewrite race")
        .await
        .unwrap();
    let (op_a, op_b) = super::engine::run_jj_blocking(move || async move {
        let base = ctx.load_single_head_readonly().await?;
        let c1_id = jj_lib::backend::CommitId::from_bytes(&c1_id_bytes);
        let c1 = base.store().get_commit_async(&c1_id).await.unwrap();
        let empty_tree =
            MergedTree::resolved(base.store().clone(), base.store().empty_tree_id().clone());

        // Branch A: rewrite C1 -> C1' and commit to advance the sole head to op_a.
        let mut tx_a = base.start_transaction();
        tx_a.repo_mut()
            .rewrite_commit(&c1)
            .await
            .set_description("rewritten C1 on branch A")
            .write()
            .await
            .unwrap();
        tx_a.repo_mut().rebase_descendants().await.unwrap();
        let repo_a = tx_a.commit("branch A rewrite C1").await.unwrap();

        // Branch B: add descendant C2 of original C1 and append op_b as a second head.
        let mut tx_b = base.start_transaction();
        tx_b.repo_mut()
            .new_commit(vec![c1_id], empty_tree)
            .set_description("descendant C2 on branch B")
            .write()
            .await
            .unwrap();
        let repo_b = tx_b
            .write("branch B descendant C2")
            .await
            .unwrap()
            .leave_unpublished();
        ctx.raw_store_for_test()
            .update_op_heads_for_project(
                ctx.repo_id(),
                ctx.project_id(),
                &[],
                repo_b.op_id().as_bytes(),
            )
            .await
            .unwrap();
        Ok((
            repo_a.op_id().as_bytes().to_vec(),
            repo_b.op_id().as_bytes().to_vec(),
        ))
    })
    .await
    .unwrap();

    let heads_before: std::collections::HashSet<Vec<u8>> = store
        .get_op_heads_for_project(&repo, &project)
        .await
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(
        heads_before,
        std::collections::HashSet::from([op_a.clone(), op_b.clone()]),
        "precondition: repo must have both divergent op heads"
    );

    // RunActions must fail closed with FAILED_PRECONDITION instead of dropping rewrites.
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws,
            min_seq: 0,
            actions: vec![act(action::Action::New(NewAction {
                message: "should not merge unsafe rewrite race".into(),
                ..Default::default()
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .expect_err("divergent op heads with rewrite + descendant must fail closed");
    assert_eq!(
        err.code(),
        Code::FailedPrecondition,
        "expected FailedPrecondition for rewrite race, got: {err}"
    );
    let heads_after: std::collections::HashSet<Vec<u8>> = store
        .get_op_heads_for_project(&repo, &project)
        .await
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(
        heads_after, heads_before,
        "failed-closed rewrite guard must leave divergent op heads untouched"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn index_walk_budget_exceeded_maps_to_resource_exhausted() {
    use jj_lib::backend::BackendError;
    use jj_lib::index::IndexError;
    use jj_lib::ref_name::WorkspaceName;
    use jj_lib::repo::RepoLoaderError;
    use jj_lib::revset::{RevsetEvaluationError, RevsetResolutionError};
    use jj_lib::transaction::TransactionCommitError;

    use super::engine::{backend_status, is_storage_or_index_error};
    use super::revset_eval::{
        evaluate_commits, revset_evaluation_status, revset_resolution_status,
    };
    use crate::jj_lib_adapters::{
        IndexWalkBudget, IndexWalkBudgetExceeded, IndexWalkLimits, with_index_walk_budget,
    };

    // 1) Unit error-mapping across every transparent jj_lib error wrapper.
    let raw = IndexWalkBudgetExceeded::commit_visits(128);
    assert!(is_storage_or_index_error(&raw));
    let prefix_raw = IndexWalkBudgetExceeded::prefix_lookups(16);
    assert!(is_storage_or_index_error(&prefix_raw));
    let prefix_status = backend_status("prefix", IndexError::Other(Box::new(prefix_raw)));
    assert_eq!(prefix_status.code(), Code::ResourceExhausted);
    assert!(
        prefix_status
            .message()
            .contains("commit prefix lookup exceeded budget of 16 lookups"),
        "unexpected prefix budget message: {}",
        prefix_status.message()
    );
    assert_eq!(
        backend_status("index", IndexError::Other(Box::new(raw.clone()))).code(),
        Code::ResourceExhausted
    );
    assert_eq!(
        backend_status(
            "repo loader",
            RepoLoaderError::Index(IndexError::Other(Box::new(raw.clone())))
        )
        .code(),
        Code::ResourceExhausted
    );
    assert_eq!(
        backend_status(
            "tx commit",
            TransactionCommitError::Index(IndexError::Other(Box::new(raw.clone())))
        )
        .code(),
        Code::ResourceExhausted
    );
    assert_eq!(
        backend_status("backend", BackendError::Other(Box::new(raw.clone()))).code(),
        Code::ResourceExhausted
    );
    let rev_eval_status =
        revset_evaluation_status("log", RevsetEvaluationError::Other(Box::new(raw.clone())));
    assert_eq!(rev_eval_status.code(), Code::ResourceExhausted);
    assert_ne!(rev_eval_status.code(), Code::Internal);
    assert_ne!(rev_eval_status.code(), Code::DeadlineExceeded);
    let rev_res_status = revset_resolution_status(
        "log",
        RevsetResolutionError::Other(Box::new(IndexError::Other(Box::new(raw)))),
    );
    assert_eq!(rev_res_status.code(), Code::ResourceExhausted);
    assert!(is_storage_or_index_error(&RevsetEvaluationError::Other(
        Box::new(IndexWalkBudgetExceeded::commit_visits(64)),
    )));

    // 2) End-to-end revset evaluation exceeding task-local IndexWalkBudget returns
    // RESOURCE_EXHAUSTED (never INTERNAL or DEADLINE_EXCEEDED).
    let store = Arc::new(CompositeStore::in_memory());
    let h = harness(store.clone());
    let project = unique("proj-budget-err");
    let repo = unique("repo-budget-err");
    store.register_project(&project, None).await.unwrap();

    let empty_tree_id = jj_server_common::EMPTY_TREE_ID_BYTES.to_vec();
    let mut parent_id = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    for i in 1..=30u64 {
        let sig = jj_server_common::backend::Signature {
            name: "Budget Bot".into(),
            email: "budget@example.com".into(),
            timestamp: Some(jj_server_common::backend::Timestamp {
                millis_since_epoch: 1_700_000_000_000 + (i as i64) * 1_000,
                tz_offset: 0,
            }),
        };
        let mut proto = jj_server_common::backend::Commit {
            parent_commit_ids: vec![parent_id],
            root_tree_id: vec![empty_tree_id.clone()],
            change_id: (20_000 + i as u128).to_be_bytes().to_vec(),
            description: format!("budget chain {i:02}"),
            author: Some(sig.clone()),
            committer: Some(sig),
            ..Default::default()
        };
        let cid = verify_or_compute_git_commit_hash(&mut proto).unwrap();
        store.put_commit(&project, &cid, &proto).await.unwrap();
        parent_id = cid;
    }

    h.open(&project, &repo, &hex::encode(&parent_id)).await;
    let ctx = h
        .svc
        .read_context(None, &repo, "budget exhaustion check")
        .await
        .unwrap();
    let status = super::engine::run_jj_blocking(move || async move {
        let loaded = ctx.load_single_head_readonly().await?;
        let tiny_budget = IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 5,
            max_total_walk_visits: 5,
            ..IndexWalkLimits::default()
        });
        let _ = with_index_walk_budget(
            tiny_budget,
            evaluate_commits(loaded.as_ref(), WorkspaceName::new("main"), "::@"),
        )
        .await?;
        Ok(())
    })
    .await
    .expect_err("walking 30-commit chain with budget=5 must fail with ResourceExhausted");
    assert_eq!(status.code(), Code::ResourceExhausted);
    assert_ne!(status.code(), Code::Internal);
    assert_ne!(status.code(), Code::DeadlineExceeded);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_short_hex_prefix_fanout_fails_closed_with_resource_exhausted() {
    use std::sync::atomic::Ordering;

    use crate::jj_lib_adapters::MAX_COMMIT_PREFIX_LOOKUPS;

    fn balanced_union(terms: &[String]) -> String {
        if terms.len() == 1 {
            return terms[0].clone();
        }
        let mid = terms.len() / 2;
        format!(
            "({}|{})",
            balanced_union(&terms[..mid]),
            balanced_union(&terms[mid..])
        )
    }

    let (meta, _commit_lookups, prefix_lookups) =
        CountingCommitLookupMeta::new_with_prefix_counter();
    let store = Arc::new(CompositeStore::new(
        Arc::new(meta),
        Arc::new(crate::store::MemoryBlobStore::new()),
    ));
    let h = harness(store);
    let project = unique("proj-prefix-budget");
    let repo = unique("repo-prefix-budget");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    let term_count = MAX_COMMIT_PREFIX_LOOKUPS + 44;
    let terms: Vec<String> = (1..=term_count)
        .map(|i| format!("present({i:04x})"))
        .collect();
    let revset = balanced_union(&terms);

    prefix_lookups.store(0, Ordering::SeqCst);
    let err = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws,
            min_seq: 0,
            command: "log".into(),
            args: vec!["-r".into(), revset],
            max_bytes: 0,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .expect_err("revset with > MAX_COMMIT_PREFIX_LOOKUPS short hex prefixes must fail closed");
    assert_eq!(
        err.code(),
        Code::ResourceExhausted,
        "expected ResourceExhausted for prefix lookup fanout, got: {err}"
    );
    let db_prefix_calls = prefix_lookups.load(Ordering::SeqCst);
    assert!(
        db_prefix_calls <= MAX_COMMIT_PREFIX_LOOKUPS,
        "DB prefix scans ({db_prefix_calls}) must be capped at MAX_COMMIT_PREFIX_LOOKUPS ({MAX_COMMIT_PREFIX_LOOKUPS})"
    );
    assert_eq!(
        db_prefix_calls, MAX_COMMIT_PREFIX_LOOKUPS,
        "expected exactly MAX_COMMIT_PREFIX_LOOKUPS DB prefix scans before tripping budget"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cached_full_commit_id_prefix_hits_commit_graph_cache_without_db_prefix_scan() {
    use std::sync::atomic::Ordering;

    use jj_lib::backend::CommitId;
    use jj_lib::object_id::{HexPrefix, ObjectId as _, PrefixResolution};

    use crate::jj_lib_adapters::{
        IndexWalkBudget, IndexWalkBudgetExceeded, IndexWalkLimits, with_index_walk_budget,
    };

    let (meta, commit_lookups, prefix_lookups) =
        CountingCommitLookupMeta::new_with_prefix_counter();
    let store = Arc::new(CompositeStore::new(
        Arc::new(meta),
        Arc::new(crate::store::MemoryBlobStore::new()),
    ));
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig {
            repo_cache_entries: 16,
            ..WorkspacesConfig::default()
        },
    );
    let project = unique("proj-exact-prefix");
    let repo = unique("repo-exact-prefix");
    store.register_project(&project, None).await.unwrap();

    let ws = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project,
            repo_id: repo.clone(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;

    let created = svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "cached exact prefix target".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file("exact.txt", "hello\n", 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    let target_hex = created.created_commit_id;
    let target_id = CommitId::from_bytes(&hex::decode(&target_hex).unwrap());

    // 1) Directly on the cached ReadonlyRepo, resolving the full 40-char hex hits
    //    `commit_graph_cache` (populated by `ServerMutableIndex::add_commit` for persisted
    //    commits and `cache_repo` flushing any remaining overlay entries) with zero DB prefix
    //    scans and zero DB commit reads.
    commit_lookups.lock().unwrap().clear();
    prefix_lookups.store(0, Ordering::SeqCst);
    // The writes cached the repo under a write context's key; read contexts never share it.
    let ctx = svc
        .write_context(None, &repo, "inspect exact commit prefix cache")
        .await
        .unwrap();
    let target_id_for_check = target_id.clone();
    super::engine::run_jj_blocking(move || async move {
        let cached_repo = ctx.load_single_head_readonly().await?;
        let resolved = cached_repo
            .readonly_index()
            .as_index()
            .resolve_commit_id_prefix(&HexPrefix::from_id(&target_id_for_check))
            .await
            .map_err(|e| super::engine::backend_status("resolve cached exact commit id", e))?;
        assert_eq!(resolved, PrefixResolution::SingleMatch(target_id_for_check));

        // Cache-missed 40-char hex still charges the prefix lookup budget (using a point read,
        // never a prefix range scan) and fails closed once exhausted, while over-length hex
        // prefixes (41-char odd and 42-char even) short-circuit to `NoMatch` without touching
        // storage or consuming prefix-lookup budget.
        let one_lookup_budget = IndexWalkBudget::new(IndexWalkLimits {
            max_prefix_lookups: 1,
            ..IndexWalkLimits::default()
        });
        with_index_walk_budget(one_lookup_budget.clone(), async {
            let over_len_odd = HexPrefix::try_from_hex("a".repeat(41)).unwrap();
            let over_len_even = HexPrefix::try_from_hex("a".repeat(42)).unwrap();
            assert_eq!(
                cached_repo
                    .readonly_index()
                    .as_index()
                    .resolve_commit_id_prefix(&over_len_odd)
                    .await
                    .unwrap(),
                PrefixResolution::NoMatch,
                "41-char odd hex prefix must return NoMatch via length guard"
            );
            assert_eq!(
                cached_repo
                    .readonly_index()
                    .as_index()
                    .resolve_commit_id_prefix(&over_len_even)
                    .await
                    .unwrap(),
                PrefixResolution::NoMatch,
                "42-char even hex prefix must return NoMatch via length guard"
            );
            assert_eq!(
                one_lookup_budget.prefix_lookups(),
                0,
                "over-length hex prefixes must not consume prefix lookup budget"
            );

            let miss_a =
                HexPrefix::try_from_hex("1111111111111111111111111111111111111111").unwrap();
            let miss_b =
                HexPrefix::try_from_hex("2222222222222222222222222222222222222222").unwrap();
            let first = cached_repo
                .readonly_index()
                .as_index()
                .resolve_commit_id_prefix(&miss_a)
                .await
                .unwrap();
            assert_eq!(first, PrefixResolution::NoMatch);

            let err = cached_repo
                .readonly_index()
                .as_index()
                .resolve_commit_id_prefix(&miss_b)
                .await
                .expect_err("second uncached 40-char lookup must exceed max_prefix_lookups=1");
            let exceeded = super::engine::find_typed_error::<IndexWalkBudgetExceeded>(&err)
                .expect("expected IndexWalkBudgetExceeded");
            assert_eq!(exceeded.limit, 1);
            assert_eq!(
                exceeded.kind,
                crate::jj_lib_adapters::IndexWalkBudgetKind::PrefixLookups
            );
            assert_eq!(
                exceeded.to_string(),
                "commit prefix lookup exceeded budget of 1 lookups"
            );
        })
        .await;
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(
        prefix_lookups.load(Ordering::SeqCst),
        0,
        "40-char exact commit ID lookups must never trigger DB prefix range scans"
    );
    {
        let recorded_lookups = commit_lookups.lock().unwrap();
        assert!(
            !recorded_lookups.contains(&target_id.as_bytes().to_vec()),
            "cached 40-char commit ID must hit commit_graph_cache without a DB point read"
        );
        assert!(
            !recorded_lookups
                .contains(&hex::decode("2222222222222222222222222222222222222222").unwrap()),
            "over-budget miss_b must fail closed before issuing a DB point read"
        );
    }

    // 2) End-to-end `Query(log -r <40-char-hex>)` resolves from cache with 0 DB prefix scans.
    prefix_lookups.store(0, Ordering::SeqCst);
    let q = svc
        .query(Request::new(QueryRequest {
            workspace_id: ws,
            min_seq: 0,
            command: "log".into(),
            args: vec!["-r".into(), target_hex],
            max_bytes: 0,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(q.exit_code, 0, "log -r <40-char> failed: {}", q.output);
    assert!(
        q.output.contains("cached exact prefix target"),
        "expected commit message in output:\n{}",
        q.output
    );
    assert_eq!(
        prefix_lookups.load(Ordering::SeqCst),
        0,
        "end-to-end Query(log -r <40-char>) must not trigger DB prefix range scans"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cleanup_deleted_repo_evicts_same_project_reregistration_and_transient_lookup_errors() {
    use std::sync::atomic::Ordering;

    let (meta, _commit_lookups, _prefix_lookups, fail_repo_project_lookup, _cas_conflicts) =
        CountingCommitLookupMeta::new_with_controls();
    let store = Arc::new(CompositeStore::new(
        Arc::new(meta),
        Arc::new(MemoryBlobStore::new()),
    ));
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig {
            repo_cache_entries: 16,
            ..WorkspacesConfig::default()
        },
    );
    let cleanup = svc.repo_cleanup();
    let proj_a = unique("proj-cleanup-edge");
    store.register_project(&proj_a, None).await.unwrap();

    // (a) Confirmed deletion (deleted == true) with immediate re-registration under the SAME
    // project `proj_a` must still evict the pre-delete cached ReadonlyRepo and advance epoch.
    let repo_same = unique("repo-same-proj-rereg");
    let ws_same = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: proj_a.clone(),
            repo_id: repo_same.clone(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;
    svc.query(Request::new(QueryRequest {
        workspace_id: ws_same,
        min_seq: 0,
        command: "status".into(),
        args: vec![],
        max_bytes: 0,
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    }))
    .await
    .unwrap();
    assert!(
        svc.inner
            .repo_cache
            .contains_repo_project(&proj_a, &repo_same)
    );
    let epoch_before_same = svc.inner.repo_cache.epoch();

    // Simulate delete followed immediately by same-project re-registration before cleanup runs.
    assert!(
        store
            .delete_repository(&repo_same, Some(&proj_a))
            .await
            .unwrap()
    );
    store
        .register_repo_in_project(&repo_same, Some(&proj_a), None)
        .await
        .unwrap();

    let guard = cleanup.lock_repo_for_delete(&repo_same).await.unwrap();
    cleanup
        .cleanup_deleted_repo_locked(&guard, &repo_same, true, Some(&proj_a), &[])
        .await;
    drop(guard);
    assert!(
        !svc.inner
            .repo_cache
            .contains_repo_project(&proj_a, &repo_same),
        "confirmed delete with same-project re-registration must evict pre-delete RepoCache entry"
    );
    assert!(
        svc.inner.repo_cache.epoch() > epoch_before_same,
        "confirmed delete with same-project re-registration must advance RepoCache::epoch"
    );

    // (b) `deleted == false` when `get_repo_project_id_uncached` returns `Err(_)` must fail safe
    // by evicting `exp` and advancing `RepoCache::epoch`.
    let repo_err = unique("repo-lookup-err");
    let ws_err = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: proj_a.clone(),
            repo_id: repo_err.clone(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;
    svc.query(Request::new(QueryRequest {
        workspace_id: ws_err,
        min_seq: 0,
        command: "status".into(),
        args: vec![],
        max_bytes: 0,
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    }))
    .await
    .unwrap();
    assert!(
        svc.inner
            .repo_cache
            .contains_repo_project(&proj_a, &repo_err)
    );
    let epoch_before_err = svc.inner.repo_cache.epoch();

    fail_repo_project_lookup.store(true, Ordering::SeqCst);
    let guard = cleanup.lock_repo_for_delete(&repo_err).await.unwrap();
    cleanup
        .cleanup_deleted_repo_locked(&guard, &repo_err, false, Some(&proj_a), &[])
        .await;
    drop(guard);
    fail_repo_project_lookup.store(false, Ordering::SeqCst);
    assert!(
        !svc.inner
            .repo_cache
            .contains_repo_project(&proj_a, &repo_err),
        "transient get_repo_project_id_uncached error must fail safe by evicting expected project"
    );
    assert!(
        svc.inner.repo_cache.epoch() > epoch_before_err,
        "transient get_repo_project_id_uncached error must advance RepoCache::epoch"
    );

    // (c) `expected_project == None` with `deleted == true` and immediate same-project
    // re-registration (`live` in `candidate_projects`) must evict the pre-delete cached
    // ReadonlyRepo and advance `RepoCache::epoch` symmetrically with `expected_project = Some`.
    let repo_none_same = unique("repo-none-same-rereg");
    let ws_none_same = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: proj_a.clone(),
            repo_id: repo_none_same.clone(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;
    svc.query(Request::new(QueryRequest {
        workspace_id: ws_none_same,
        min_seq: 0,
        command: "status".into(),
        args: vec![],
        max_bytes: 0,
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    }))
    .await
    .unwrap();
    assert!(
        svc.inner
            .repo_cache
            .contains_repo_project(&proj_a, &repo_none_same)
    );
    let epoch_before_none_same = svc.inner.repo_cache.epoch();

    assert!(
        store
            .delete_repository(&repo_none_same, None)
            .await
            .unwrap()
    );
    store
        .register_repo_in_project(&repo_none_same, Some(&proj_a), None)
        .await
        .unwrap();

    let guard = cleanup.lock_repo_for_delete(&repo_none_same).await.unwrap();
    cleanup
        .cleanup_deleted_repo_locked(
            &guard,
            &repo_none_same,
            true,
            None,
            std::slice::from_ref(&proj_a),
        )
        .await;
    drop(guard);
    assert!(
        !svc.inner
            .repo_cache
            .contains_repo_project(&proj_a, &repo_none_same),
        "expected_project=None confirmed delete with same-project re-registration must evict pre-delete RepoCache entry"
    );
    assert!(
        svc.inner.repo_cache.epoch() > epoch_before_none_same,
        "expected_project=None confirmed delete with same-project re-registration must advance RepoCache::epoch"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn divergent_rewrite_precheck_charges_and_clamps_outer_budgets_across_retries() {
    use std::collections::HashSet;
    use std::sync::atomic::Ordering;

    use jj_lib::merged_tree::MergedTree;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo::Repo as _;

    use crate::jj_lib_adapters::{
        IndexWalkBudget, IndexWalkLimits, OpWalkBudget, with_index_walk_budget, with_op_walk_budget,
    };

    let (meta, _commit_lookups, _prefix_lookups, _fail_lookup, cas_conflicts_remaining) =
        CountingCommitLookupMeta::new_with_controls();
    let store = Arc::new(CompositeStore::new(
        Arc::new(meta),
        Arc::new(MemoryBlobStore::new()),
    ));
    let h = harness(store.clone());

    async fn setup_safe_divergent_repo(
        h: &Harness,
        store: &Arc<CompositeStore>,
        tag: &str,
    ) -> (String, String, HashSet<Vec<u8>>) {
        let project = unique(&format!("proj-div-budget-{tag}"));
        let repo = unique(&format!("repo-div-budget-{tag}"));
        let ws = h.open(&project, &repo, "").await.workspace_id;
        let c1_resp = h
            .run_req(Request::new(RunActionsRequest {
                workspace_id: ws,
                min_seq: 0,
                actions: vec![act(action::Action::Commit(CommitAction {
                    message: "base commit C1".into(),
                    paths: vec![],
                }))],
                inline_changes: vec![file("base.txt", "v1\n", 0)],
                expected_wc_commit_id: String::new(),
            }))
            .await;
        // Parent C2 and C3 on the working-copy head commit `wc_id` (not its parent C1) so both
        // branches advance the repository head past `wc_id`, making `bv.heads() \ branch.heads()`
        // non-empty and exercising `collect_exclusive_commits` index visits inside the precheck.
        let wc_id_bytes = hex::decode(&c1_resp.wc_commit_id).unwrap();

        let ctx = h
            .svc
            .write_context(None, &repo, "setup safe divergent heads")
            .await
            .unwrap();
        let (op_a, op_b) = super::engine::run_jj_blocking(move || async move {
            let base = ctx.load_single_head_readonly().await?;
            let wc_id = jj_lib::backend::CommitId::from_bytes(&wc_id_bytes);
            assert!(
                base.view().heads().contains(&wc_id),
                "precondition: base view head must contain wc_id"
            );
            let empty_tree =
                MergedTree::resolved(base.store().clone(), base.store().empty_tree_id().clone());

            let mut tx_a = base.start_transaction();
            tx_a.repo_mut()
                .new_commit(vec![wc_id.clone()], empty_tree.clone())
                .set_description("branch A commit C2")
                .write()
                .await
                .unwrap();
            let repo_a = tx_a.commit("branch A add C2").await.unwrap();
            assert!(!repo_a.view().heads().contains(&wc_id));

            let mut tx_b = base.start_transaction();
            tx_b.repo_mut()
                .new_commit(vec![wc_id.clone()], empty_tree)
                .set_description("branch B commit C3")
                .write()
                .await
                .unwrap();
            let repo_b = tx_b
                .write("branch B add C3")
                .await
                .unwrap()
                .leave_unpublished();
            assert!(!repo_b.view().heads().contains(&wc_id));
            ctx.raw_store_for_test()
                .update_op_heads_for_project(
                    ctx.repo_id(),
                    ctx.project_id(),
                    &[],
                    repo_b.op_id().as_bytes(),
                )
                .await
                .unwrap();
            Ok((
                repo_a.op_id().as_bytes().to_vec(),
                repo_b.op_id().as_bytes().to_vec(),
            ))
        })
        .await
        .unwrap();
        let heads = HashSet::from([op_a, op_b]);
        let stored: HashSet<Vec<u8>> = store
            .get_op_heads_for_project(&repo, &project)
            .await
            .unwrap()
            .into_iter()
            .collect();
        assert_eq!(stored, heads);
        (project, repo, heads)
    }

    async fn setup_rewrite_conflicting_divergent_repo(
        h: &Harness,
        store: &Arc<CompositeStore>,
        tag: &str,
    ) -> (String, String, HashSet<Vec<u8>>) {
        let project = unique(&format!("proj-div-conflict-{tag}"));
        let repo = unique(&format!("repo-div-conflict-{tag}"));
        let ws = h.open(&project, &repo, "").await.workspace_id;
        let c1_resp = h
            .run_req(Request::new(RunActionsRequest {
                workspace_id: ws,
                min_seq: 0,
                actions: vec![act(action::Action::Commit(CommitAction {
                    message: "base commit C1".into(),
                    paths: vec![],
                }))],
                inline_changes: vec![file("base.txt", "v1\n", 0)],
                expected_wc_commit_id: String::new(),
            }))
            .await;
        let c1_id_bytes = hex::decode(&c1_resp.created_commit_id).unwrap();

        let ctx = h
            .svc
            .write_context(None, &repo, "setup rewrite-conflicting divergent heads")
            .await
            .unwrap();
        let (op_a, op_b) = super::engine::run_jj_blocking(move || async move {
            let base = ctx.load_single_head_readonly().await?;
            let c1_id = jj_lib::backend::CommitId::from_bytes(&c1_id_bytes);
            let c1 = base.store().get_commit_async(&c1_id).await.unwrap();
            let empty_tree =
                MergedTree::resolved(base.store().clone(), base.store().empty_tree_id().clone());

            let mut tx_a = base.start_transaction();
            tx_a.repo_mut()
                .rewrite_commit(&c1)
                .await
                .set_description("rewritten C1 on branch A")
                .write()
                .await
                .unwrap();
            tx_a.repo_mut().rebase_descendants().await.unwrap();
            let repo_a = tx_a.commit("branch A rewrite C1").await.unwrap();

            let mut tx_b = base.start_transaction();
            tx_b.repo_mut()
                .new_commit(vec![c1_id], empty_tree)
                .set_description("descendant C2 on branch B")
                .write()
                .await
                .unwrap();
            let repo_b = tx_b
                .write("branch B descendant C2")
                .await
                .unwrap()
                .leave_unpublished();
            ctx.raw_store_for_test()
                .update_op_heads_for_project(
                    ctx.repo_id(),
                    ctx.project_id(),
                    &[],
                    repo_b.op_id().as_bytes(),
                )
                .await
                .unwrap();
            Ok((
                repo_a.op_id().as_bytes().to_vec(),
                repo_b.op_id().as_bytes().to_vec(),
            ))
        })
        .await
        .unwrap();
        let heads = HashSet::from([op_a, op_b]);
        let stored: HashSet<Vec<u8>> = store
            .get_op_heads_for_project(&repo, &project)
            .await
            .unwrap()
            .into_iter()
            .collect();
        assert_eq!(stored, heads);
        (project, repo, heads)
    }

    // 1) Baseline single-attempt divergent merge charges both outer OpWalkBudget and
    //    IndexWalkBudget for the rewrite precheck plus merge work.
    let (_p1, r1, _) = setup_safe_divergent_repo(&h, &store, "single").await;
    let ctx1 = h
        .svc
        .write_context(None, &r1, "merge single")
        .await
        .unwrap();
    let (single_op_reads, single_idx_visits) = super::engine::run_jj_blocking(move || async move {
        let outer_op = OpWalkBudget::new(10_000);
        let outer_idx = IndexWalkBudget::new(super::engine::WORKSPACE_INDEX_WALK_LIMITS);
        with_op_walk_budget(
            outer_op.clone(),
            with_index_walk_budget(outer_idx.clone(), ctx1.load_at_single_head()),
        )
        .await?;
        Ok((outer_op.reads(), outer_idx.total_visits()))
    })
    .await
    .unwrap();
    assert!(
        single_op_reads > 0,
        "divergent precheck + merge must charge outer OpWalkBudget"
    );
    assert!(
        single_idx_visits > 0,
        "divergent precheck + merge must charge outer IndexWalkBudget"
    );

    // 2) Forced CAS retry inside `load_at_single_head` runs the precheck twice and charges BOTH
    //    attempts cumulatively against the outer budgets.
    let (_p2, r2, _) = setup_safe_divergent_repo(&h, &store, "retry-ok").await;
    let ctx2 = h.svc.write_context(None, &r2, "merge retry").await.unwrap();
    cas_conflicts_remaining.store(1, Ordering::SeqCst);
    let (retry_op_reads, retry_idx_visits) = super::engine::run_jj_blocking(move || async move {
        let outer_op = OpWalkBudget::new(10_000);
        let outer_idx = IndexWalkBudget::new(super::engine::WORKSPACE_INDEX_WALK_LIMITS);
        with_op_walk_budget(
            outer_op.clone(),
            with_index_walk_budget(outer_idx.clone(), ctx2.load_at_single_head()),
        )
        .await?;
        Ok((outer_op.reads(), outer_idx.total_visits()))
    })
    .await
    .unwrap();
    assert_eq!(cas_conflicts_remaining.load(Ordering::SeqCst), 0);
    assert!(
        retry_op_reads > single_op_reads,
        "CAS retry ({retry_op_reads}) must charge more outer op reads than single attempt ({single_op_reads})"
    );
    assert!(
        retry_idx_visits > single_idx_visits,
        "CAS retry ({retry_idx_visits}) must charge more outer index visits than single attempt ({single_idx_visits})"
    );

    // 3) When outer OpWalkBudget headroom is enough for attempt 0 but NOT attempt 1 after CAS
    //    retry, attempt 1's precheck is clamped to the remaining outer headroom and fails closed
    //    with RESOURCE_EXHAUSTED inside the precheck instead of resetting to MAX_OP_WALK_VISITED.
    let (p3, r3, heads3) = setup_safe_divergent_repo(&h, &store, "retry-op-cap").await;
    let ctx3 = h
        .svc
        .write_context(None, &r3, "merge retry op cap")
        .await
        .unwrap();
    cas_conflicts_remaining.store(1, Ordering::SeqCst);
    let op_budget_cap = single_op_reads;
    let op_err_budget = OpWalkBudget::new(op_budget_cap);
    let op_err_budget_check = op_err_budget.clone();
    let op_status = super::engine::run_jj_blocking(move || async move {
        let outer_idx = IndexWalkBudget::new(super::engine::WORKSPACE_INDEX_WALK_LIMITS);
        with_op_walk_budget(
            op_err_budget,
            with_index_walk_budget(outer_idx, ctx3.load_at_single_head()),
        )
        .await?;
        Ok(())
    })
    .await
    .expect_err("retry exceeding clamped outer OpWalkBudget headroom must fail closed");
    assert_eq!(
        op_status.code(),
        Code::ResourceExhausted,
        "expected ResourceExhausted when retry exhausts outer OpWalkBudget, got: {op_status}"
    );
    assert!(
        op_status
            .message()
            .contains("check divergent operation heads"),
        "expected exhaustion during rewrite precheck, got: {}",
        op_status.message()
    );
    assert!(
        op_err_budget_check.reads() > op_budget_cap,
        "outer OpWalkBudget must record reads past its cap ({} > {op_budget_cap})",
        op_err_budget_check.reads()
    );
    let heads3_after: HashSet<Vec<u8>> = store
        .get_op_heads_for_project(&r3, &p3)
        .await
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(
        heads3_after, heads3,
        "clamped op-budget exhaustion must leave divergent op heads untouched"
    );

    // 4) When outer IndexWalkBudget headroom is tighter than IndexWalkLimits::default(), the
    //    precheck clamps its index budget to remaining outer headroom and fails closed with
    //    RESOURCE_EXHAUSTED inside the precheck (charging consumed visits back to outer).
    let (p4, r4, heads4) = setup_safe_divergent_repo(&h, &store, "idx-cap").await;
    let ctx4 = h
        .svc
        .write_context(None, &r4, "merge idx cap")
        .await
        .unwrap();
    let tight_idx_outer = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 64,
        max_total_walk_visits: 1,
        ..IndexWalkLimits::default()
    });
    let tight_idx_check = tight_idx_outer.clone();
    let idx_status = super::engine::run_jj_blocking(move || async move {
        let outer_op = OpWalkBudget::new(10_000);
        with_op_walk_budget(
            outer_op,
            with_index_walk_budget(tight_idx_outer, ctx4.load_at_single_head()),
        )
        .await?;
        Ok(())
    })
    .await
    .expect_err("precheck exceeding clamped outer IndexWalkBudget headroom must fail closed");
    assert_eq!(
        idx_status.code(),
        Code::ResourceExhausted,
        "expected ResourceExhausted when precheck exhausts outer IndexWalkBudget, got: {idx_status}"
    );
    assert!(
        idx_status
            .message()
            .contains("check divergent operation heads"),
        "expected index budget exhaustion during rewrite precheck (not load_at_head), got: {}",
        idx_status.message()
    );
    assert!(
        tight_idx_check.total_visits() > 1,
        "outer IndexWalkBudget must record visits charged back from precheck (got {})",
        tight_idx_check.total_visits()
    );
    let heads4_after: HashSet<Vec<u8>> = store
        .get_op_heads_for_project(&r4, &p4)
        .await
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(
        heads4_after, heads4,
        "clamped index-budget exhaustion must leave divergent op heads untouched"
    );

    // 5) Rewrite-conflicting divergent repo where `loader.load_at_head` is NEVER reached:
    //    (a) ample outer budgets return FAILED_PRECONDITION while charging both outer budgets;
    //    (b) tight outer OpWalkBudget or IndexWalkBudget returns RESOURCE_EXHAUSTED from
    //        `check divergent operation heads` instead of FAILED_PRECONDITION.
    let (p5, r5, heads5) = setup_rewrite_conflicting_divergent_repo(&h, &store, "conflict").await;
    let ctx5a = h
        .svc
        .write_context(None, &r5, "conflict ample budgets")
        .await
        .unwrap();
    let ample_op = OpWalkBudget::new(10_000);
    let ample_idx = IndexWalkBudget::new(super::engine::WORKSPACE_INDEX_WALK_LIMITS);
    let ample_op_check = ample_op.clone();
    let ample_idx_check = ample_idx.clone();
    let conflict_status = super::engine::run_jj_blocking(move || async move {
        with_op_walk_budget(
            ample_op,
            with_index_walk_budget(ample_idx, ctx5a.load_at_single_head()),
        )
        .await?;
        Ok(())
    })
    .await
    .expect_err("rewrite-conflicting divergent heads must fail closed with FailedPrecondition");
    assert_eq!(conflict_status.code(), Code::FailedPrecondition);
    assert!(
        ample_op_check.reads() > 0,
        "precheck must charge outer OpWalkBudget even when load_at_head is never reached"
    );
    assert!(
        ample_idx_check.total_visits() > 0,
        "precheck must charge outer IndexWalkBudget even when load_at_head is never reached"
    );

    let ctx5b = h
        .svc
        .write_context(None, &r5, "conflict tight op budget")
        .await
        .unwrap();
    let tight_op_conflict = super::engine::run_jj_blocking(move || async move {
        with_op_walk_budget(
            OpWalkBudget::new(1),
            with_index_walk_budget(
                IndexWalkBudget::new(super::engine::WORKSPACE_INDEX_WALK_LIMITS),
                ctx5b.load_at_single_head(),
            ),
        )
        .await?;
        Ok(())
    })
    .await
    .expect_err("tight outer OpWalkBudget must override FailedPrecondition with ResourceExhausted");
    assert_eq!(tight_op_conflict.code(), Code::ResourceExhausted);
    assert!(
        tight_op_conflict
            .message()
            .contains("check divergent operation heads"),
        "expected precheck op-budget exhaustion message, got: {}",
        tight_op_conflict.message()
    );

    let ctx5c = h
        .svc
        .write_context(None, &r5, "conflict tight index budget")
        .await
        .unwrap();
    let tight_idx_conflict = super::engine::run_jj_blocking(move || async move {
        with_op_walk_budget(
            OpWalkBudget::new(10_000),
            with_index_walk_budget(
                IndexWalkBudget::new(IndexWalkLimits {
                    max_walk_commits: 64,
                    max_total_walk_visits: 1,
                    ..IndexWalkLimits::default()
                }),
                ctx5c.load_at_single_head(),
            ),
        )
        .await?;
        Ok(())
    })
    .await
    .expect_err(
        "tight outer IndexWalkBudget must override FailedPrecondition with ResourceExhausted",
    );
    assert_eq!(tight_idx_conflict.code(), Code::ResourceExhausted);
    assert!(
        tight_idx_conflict
            .message()
            .contains("check divergent operation heads"),
        "expected precheck index-budget exhaustion message, got: {}",
        tight_idx_conflict.message()
    );
    let heads5_after: HashSet<Vec<u8>> = store
        .get_op_heads_for_project(&r5, &p5)
        .await
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(heads5_after, heads5);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_over_budget_commit_id_refs_with_inline_changes_fails_fast_without_snapshot() {
    use super::revset_eval::MAX_FOREIGN_COMMIT_CANDIDATES;

    let store = Arc::new(CompositeStore::in_memory());
    let h = harness(store.clone());
    let project = unique("proj-query-fastfail");
    let repo = unique("repo-query-fastfail");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    let heads_before = store
        .get_op_heads_for_project(&repo, &project)
        .await
        .unwrap();
    let inline_content = "must never be persisted or snapshotted\n";
    let inline_blob_id =
        crate::hash_utils::try_compute_git_blob_hash(inline_content.as_bytes()).unwrap();

    let over_budget_revset = (0..=MAX_FOREIGN_COMMIT_CANDIDATES)
        .map(|i| format!("{i:040x}"))
        .collect::<Vec<_>>()
        .join(" | ");

    let err = h
        .svc
        .query(Request::new(QueryRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            command: "log".into(),
            args: vec!["-r".into(), over_budget_revset],
            max_bytes: 0,
            inline_changes: vec![file("must_not_snapshot.txt", inline_content, 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .expect_err("over-budget commit-ID revset must fail fast with INVALID_ARGUMENT");
    assert_eq!(
        err.code(),
        Code::InvalidArgument,
        "expected InvalidArgument for over-budget commit-ID revset, got: {err}"
    );

    let heads_after = store
        .get_op_heads_for_project(&repo, &project)
        .await
        .unwrap();
    assert_eq!(
        heads_after, heads_before,
        "over-budget Query with inline_changes must not publish any snapshot or op head"
    );
    assert!(
        matches!(
            store
                .get_file_range(&project, &inline_blob_id, 0, None)
                .await,
            Err(crate::store::StoreError::ObjectNotFound { .. })
        ),
        "over-budget Query must fail fast before persisting inline_changes blobs"
    );
    let status = h.query(&ws, 0, "status", &[]).await;
    assert!(
        status.contains("The working copy has no changes."),
        "working copy must remain untouched after fast-failed Query, got:\n{status}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_actions_short_hex_prefix_fanout_fails_closed_with_resource_exhausted() {
    use std::sync::atomic::Ordering;

    use crate::jj_lib_adapters::MAX_COMMIT_PREFIX_LOOKUPS;

    fn balanced_union(terms: &[String]) -> String {
        if terms.len() == 1 {
            return terms[0].clone();
        }
        let mid = terms.len() / 2;
        format!(
            "({}|{})",
            balanced_union(&terms[..mid]),
            balanced_union(&terms[mid..])
        )
    }

    let (meta, _commit_lookups, prefix_lookups) =
        CountingCommitLookupMeta::new_with_prefix_counter();
    let store = Arc::new(CompositeStore::new(
        Arc::new(meta),
        Arc::new(crate::store::MemoryBlobStore::new()),
    ));
    let h = harness(store.clone());
    let project = unique("proj-ra-prefix-budget");
    let repo = unique("repo-ra-prefix-budget");
    let ws = h.open(&project, &repo, "").await.workspace_id;
    let heads_before = store
        .get_op_heads_for_project(&repo, &project)
        .await
        .unwrap();

    let term_count = MAX_COMMIT_PREFIX_LOOKUPS + 44;
    let terms: Vec<String> = (1..=term_count)
        .map(|i| format!("present({i:04x})"))
        .collect();
    let revset = balanced_union(&terms);

    prefix_lookups.store(0, Ordering::SeqCst);
    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws,
            min_seq: 0,
            actions: vec![act(action::Action::Describe(DescribeAction {
                revision: revset,
                message: "should fail closed on prefix cap".into(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .expect_err(
            "RunActions revset with > MAX_COMMIT_PREFIX_LOOKUPS short hex prefixes must fail closed",
        );
    assert_eq!(
        err.code(),
        Code::ResourceExhausted,
        "expected ResourceExhausted for mutable-index prefix lookup fanout, got: {err}"
    );
    let db_prefix_calls = prefix_lookups.load(Ordering::SeqCst);
    assert!(
        db_prefix_calls <= MAX_COMMIT_PREFIX_LOOKUPS,
        "DB prefix scans ({db_prefix_calls}) must be capped at MAX_COMMIT_PREFIX_LOOKUPS ({MAX_COMMIT_PREFIX_LOOKUPS})"
    );
    assert_eq!(
        db_prefix_calls, MAX_COMMIT_PREFIX_LOOKUPS,
        "expected exactly MAX_COMMIT_PREFIX_LOOKUPS DB prefix scans before tripping budget"
    );
    let heads_after = store
        .get_op_heads_for_project(&repo, &project)
        .await
        .unwrap();
    assert_eq!(
        heads_after, heads_before,
        "failed RunActions must not publish any operation"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_actions_over_budget_commit_id_refs_with_inline_changes_fails_fast_without_snapshot() {
    use super::revset_eval::MAX_FOREIGN_COMMIT_CANDIDATES;

    let store = Arc::new(CompositeStore::in_memory());
    let h = harness(store.clone());
    let project = unique("proj-ra-fastfail");
    let repo = unique("repo-ra-fastfail");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    let heads_before = store
        .get_op_heads_for_project(&repo, &project)
        .await
        .unwrap();
    let inline_content = "must never be persisted or snapshotted by RunActions\n";
    let inline_blob_id =
        crate::hash_utils::try_compute_git_blob_hash(inline_content.as_bytes()).unwrap();

    // Split > MAX_FOREIGN_COMMIT_CANDIDATES distinct 40-char hex commit IDs across two actions
    // so the test proves both the pre-persistence fast-fail and the shared per-RPC budget.
    let half = MAX_FOREIGN_COMMIT_CANDIDATES / 2;
    let first_revset = (0..half)
        .map(|i| format!("{i:040x}"))
        .collect::<Vec<_>>()
        .join(" | ");
    let second_revset = (half..=MAX_FOREIGN_COMMIT_CANDIDATES)
        .map(|i| format!("{i:040x}"))
        .collect::<Vec<_>>()
        .join(" | ");

    let err = h
        .svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws.clone(),
            min_seq: 0,
            actions: vec![
                act(action::Action::New(NewAction {
                    parent_revisions: vec![first_revset],
                    message: "should fail fast".into(),
                    ..Default::default()
                })),
                act(action::Action::Describe(DescribeAction {
                    revision: second_revset,
                    message: "should also be rejected upfront".into(),
                })),
            ],
            inline_changes: vec![file("must_not_snapshot_ra.txt", inline_content, 0)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .expect_err("over-budget RunActions commit-ID refs must fail fast with INVALID_ARGUMENT");
    assert_eq!(
        err.code(),
        Code::InvalidArgument,
        "expected InvalidArgument for over-budget RunActions commit-ID refs, got: {err}"
    );

    let heads_after = store
        .get_op_heads_for_project(&repo, &project)
        .await
        .unwrap();
    assert_eq!(
        heads_after, heads_before,
        "over-budget RunActions with inline_changes must not publish any snapshot or op head"
    );
    assert!(
        matches!(
            store
                .get_file_range(&project, &inline_blob_id, 0, None)
                .await,
            Err(crate::store::StoreError::ObjectNotFound { .. })
        ),
        "over-budget RunActions must fail fast before persisting inline_changes blobs"
    );
    let status = h.query(&ws, 0, "status", &[]).await;
    assert!(
        status.contains("The working copy has no changes."),
        "working copy must remain untouched after fast-failed RunActions, got:\n{status}"
    );
}

/// Builds a tree whose only entry `path` has one term per element of `terms`. Building each term
/// as its own tree keeps terms that cancel out (for example a symlink both added and removed) in
/// the path value instead of simplifying them away.
async fn single_path_conflict_tree(
    jj_store: &Arc<jj_lib::store::Store>,
    path: &jj_lib::repo_path::RepoPath,
    terms: Vec<Option<jj_lib::backend::TreeValue>>,
) -> jj_lib::merged_tree::MergedTree {
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::merged_tree_builder::MergedTreeBuilder;

    let mut tree_ids = Vec::with_capacity(terms.len());
    for term in terms {
        let mut builder = MergedTreeBuilder::new(MergedTree::resolved(
            jj_store.clone(),
            jj_store.empty_tree_id().clone(),
        ));
        builder.set_or_remove(path.to_owned(), term);
        let tree = builder.write_tree().await.unwrap();
        tree_ids.push(tree.tree_ids().as_resolved().unwrap().clone());
    }
    MergedTree::new(
        jj_store.clone(),
        jj_lib::merge::Merge::from_vec(tree_ids),
        jj_lib::conflict_labels::ConflictLabels::unlabeled(),
    )
}

/// Runs `f` against a fresh in-memory repository, passing its store and project ID.
async fn with_snapshot_test_repo<F, Fut>(name: &str, f: F)
where
    F: FnOnce(Arc<CompositeStore>, String, Arc<jj_lib::store::Store>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    use jj_lib::repo::Repo as _;

    use super::engine::{RepoContext, run_jj_blocking};

    let store = Arc::new(CompositeStore::in_memory());
    let h = harness(store.clone());
    let project = unique(&format!("proj-{name}"));
    let repo = unique(&format!("repo-{name}"));
    h.open(&project, &repo, "").await;

    let ctx = RepoContext::for_test(
        store.clone(),
        project.clone(),
        repo,
        None,
        Arc::new(super::engine::RepoCache::new(0)),
        crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        ServerMetrics::new(),
    );
    run_jj_blocking(move || async move {
        let loaded = ctx.load_at_single_head().await?;
        let jj_store = loaded.store().clone();
        f(store, project, jj_store).await;
        Ok(())
    })
    .await
    .unwrap();
}

async fn write_test_file(
    jj_store: &Arc<jj_lib::store::Store>,
    path: &jj_lib::repo_path::RepoPath,
    content: &[u8],
) -> jj_lib::backend::FileId {
    jj_store.write_file(path, &mut &content[..]).await.unwrap()
}

fn test_file_value(id: jj_lib::backend::FileId) -> Option<jj_lib::backend::TreeValue> {
    Some(jj_lib::backend::TreeValue::File {
        id,
        executable: false,
        copy_id: jj_lib::backend::CopyId::placeholder(),
    })
}

async fn test_symlink_value(
    jj_store: &Arc<jj_lib::store::Store>,
    path: &jj_lib::repo_path::RepoPath,
) -> Option<jj_lib::backend::TreeValue> {
    let id = jj_store.write_symlink(path, "target").await.unwrap();
    Some(jj_lib::backend::TreeValue::Symlink(id))
}

const CANCELED_SYMLINK_BASE: &[u8] = b"h1 base\nc1\nc2\nc3\nc4\nc5\nh2 base\n";
const CANCELED_SYMLINK_SIDE1: &[u8] = b"h1 side1\nc1\nc2\nc3\nc4\nc5\nh2 side1\n";
const CANCELED_SYMLINK_SIDE2: &[u8] = b"h1 side2\nc1\nc2\nc3\nc4\nc5\nh2 side2\n";

/// `[side1, symlink, symlink, base, side2]`: a file conflict plus a symlink term that is both
/// added and removed.
async fn canceled_symlink_conflict_tree(
    jj_store: &Arc<jj_lib::store::Store>,
    path: &jj_lib::repo_path::RepoPath,
) -> jj_lib::merged_tree::MergedTree {
    let side1 = write_test_file(jj_store, path, CANCELED_SYMLINK_SIDE1).await;
    let base = write_test_file(jj_store, path, CANCELED_SYMLINK_BASE).await;
    let side2 = write_test_file(jj_store, path, CANCELED_SYMLINK_SIDE2).await;
    let symlink = test_symlink_value(jj_store, path).await;
    single_path_conflict_tree(
        jj_store,
        path,
        vec![
            test_file_value(side1),
            symlink.clone(),
            symlink,
            test_file_value(base),
            test_file_value(side2),
        ],
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn diff_trees_to_changes_materializes_file_conflict_with_canceled_symlink_terms() {
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::repo_path::RepoPath;

    use super::snapshot::diff_trees_to_changes;

    with_snapshot_test_repo("diff-canceled", |_store, _project, jj_store| async move {
        let path = RepoPath::from_internal_string("f.txt").unwrap();
        let empty = MergedTree::resolved(jj_store.clone(), jj_store.empty_tree_id().clone());
        let tree = canceled_symlink_conflict_tree(&jj_store, path).await;

        let changes = diff_trees_to_changes(&jj_store, &empty, &tree, 1 << 20, 100)
            .await
            .unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].kind, ChangeKind::File as i32);
        let text = String::from_utf8(changes[0].content.clone()).unwrap();
        assert!(text.contains("<<<<<<<"), "{text}");
        assert!(
            text.contains("h1 side1") && text.contains("h1 side2"),
            "{text}"
        );
        assert!(!text.contains("Conflict:"), "{text}");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_change_partially_resolves_conflict_with_canceled_symlink_terms() {
    use jj_lib::backend::TreeValue;
    use jj_lib::merged_tree::MergedTree;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo_path::RepoPath;

    use super::snapshot::{
        InlineChangeKind, PreparedInlineChange, apply_inline_changes_to_tree, diff_trees_to_changes,
    };

    with_snapshot_test_repo("inline-canceled", |store, project, jj_store| async move {
        let path = RepoPath::from_internal_string("f.txt").unwrap();
        let empty = MergedTree::resolved(jj_store.clone(), jj_store.empty_tree_id().clone());
        let base_tree = canceled_symlink_conflict_tree(&jj_store, path).await;

        let materialized = diff_trees_to_changes(&jj_store, &empty, &base_tree, 1 << 20, 100)
            .await
            .unwrap()
            .remove(0)
            .content;
        let materialized = String::from_utf8(materialized).unwrap();
        // Resolve the first conflict block only, leaving the second one conflicted.
        let start = materialized.find("<<<<<<<").unwrap();
        let end_marker = materialized[start..].find(">>>>>>>").unwrap() + start;
        let end = materialized[end_marker..].find('\n').unwrap() + end_marker + 1;
        let edited = format!(
            "{}h1 resolved\n{}",
            &materialized[..start],
            &materialized[end..]
        );
        assert!(edited.contains("<<<<<<<"), "{edited}");

        let edited_id = write_test_file(&jj_store, path, edited.as_bytes()).await;
        let change = PreparedInlineChange {
            path: path.to_owned(),
            kind: InlineChangeKind::File,
            object_id: Some(edited_id.to_bytes()),
            size_bytes: edited.len() as u64,
        };
        let new_tree = apply_inline_changes_to_tree(
            &crate::workspace_actions::engine::RepoContext::for_test(
                Arc::clone(&store),
                project.clone(),
                project.clone(),
                None,
                Arc::new(super::engine::RepoCache::new(0)),
                crate::reconcile_op_heads::ReconcileKillSwitch::new(),
                ServerMetrics::new(),
            ),
            &jj_store,
            &base_tree,
            &[change],
        )
        .await
        .unwrap();

        let value = new_tree.path_value(path).await.unwrap();
        assert!(
            !value.is_resolved(),
            "partial resolution must stay conflicted"
        );
        assert!(
            value
                .iter()
                .all(|term| !matches!(term, Some(TreeValue::Symlink(_)))),
            "canceled symlink terms are dropped: {value:?}"
        );
        let rematerialized = diff_trees_to_changes(&jj_store, &empty, &new_tree, 1 << 20, 100)
            .await
            .unwrap()
            .remove(0)
            .content;
        let rematerialized = String::from_utf8(rematerialized).unwrap();
        assert!(
            rematerialized.starts_with("h1 resolved\n"),
            "{rematerialized}"
        );
        assert!(rematerialized.contains("h2 side1"), "{rematerialized}");
    })
    .await;
}

/// `[absent, symlink, symlink, base, side]` simplifies to `[absent, base, side]`, but the absent
/// side maps back to a symlink term. Writing content into that side must not reach
/// `with_new_file_ids` (which panics on a symlink receiving a file ID); the change is stored as a
/// plain file instead.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inline_change_into_side_backed_by_canceled_symlink_falls_back_to_plain_file() {
    use jj_lib::backend::TreeValue;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo_path::RepoPath;

    use super::snapshot::{InlineChangeKind, PreparedInlineChange, apply_inline_changes_to_tree};

    with_snapshot_test_repo("inline-panic", |store, project, jj_store| async move {
        let path = RepoPath::from_internal_string("f.txt").unwrap();
        let base = write_test_file(&jj_store, path, b"base\n").await;
        let side = write_test_file(&jj_store, path, b"side\n").await;
        let symlink = test_symlink_value(&jj_store, path).await;
        let base_tree = single_path_conflict_tree(
            &jj_store,
            path,
            vec![
                None,
                symlink.clone(),
                symlink,
                test_file_value(base),
                test_file_value(side),
            ],
        )
        .await;

        let edited = "<<<<<<< conflict 1 of 1\n\
                      +++++++ side #1\n\
                      new\n\
                      ------- base\n\
                      base\n\
                      +++++++ side #2\n\
                      side\n\
                      >>>>>>> conflict 1 of 1 ends\n";
        let edited_id = write_test_file(&jj_store, path, edited.as_bytes()).await;
        let change = PreparedInlineChange {
            path: path.to_owned(),
            kind: InlineChangeKind::File,
            object_id: Some(edited_id.to_bytes()),
            size_bytes: edited.len() as u64,
        };
        let new_tree = apply_inline_changes_to_tree(
            &crate::workspace_actions::engine::RepoContext::for_test(
                Arc::clone(&store),
                project.clone(),
                project.clone(),
                None,
                Arc::new(super::engine::RepoCache::new(0)),
                crate::reconcile_op_heads::ReconcileKillSwitch::new(),
                ServerMetrics::new(),
            ),
            &jj_store,
            &base_tree,
            &[change],
        )
        .await
        .unwrap();

        let value = new_tree.path_value(path).await.unwrap();
        match value.as_resolved() {
            Some(Some(TreeValue::File { id, .. })) => assert_eq!(id, &edited_id),
            other => panic!("expected a plain file with the written content, got {other:?}"),
        }
    })
    .await;
}

/// `GetServerInfo` reports the `ServerInfo` it was given and the service's message cap, with
/// the Admin cap at most 4 MiB.
#[tokio::test]
async fn get_server_info_reports_the_configured_store_and_limits() {
    let ddl = "CREATE TABLE IF NOT EXISTS t (x INTEGER);";
    let store = Arc::new(CompositeStore::in_memory());
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store, crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig {
            max_message_bytes: 2 * 1024 * 1024,
            ..WorkspacesConfig::default()
        },
    );
    let admin = svc.admin_service(ServerInfo {
        metadata_store: "postgres",
        schema_ddl: Some(ddl),
        max_file_bytes: 64 * 1024 * 1024,
    });
    let info = admin
        .get_server_info(Request::new(GetServerInfoRequest::default()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(info.metadata_store, "postgres");
    // `sha256sum` of the DDL above.
    assert_eq!(
        info.expected_schema_digest,
        "1dbff59b1ed4285029bbd40b6168908b05c55b8f4340a6090b8897958203c8c9"
    );
    let limits = info.limits.unwrap();
    assert_eq!(limits.max_message_bytes, 2 * 1024 * 1024);
    assert_eq!(limits.admin_max_message_bytes, 2 * 1024 * 1024);
    assert_eq!(limits.max_file_bytes, 64 * 1024 * 1024);
}

/// `GetServerInfo.object_formats` lists exactly the formats `RegisterProject` and
/// `RegisterRepository` accept.
#[tokio::test]
async fn get_server_info_lists_the_object_formats_registration_accepts() {
    let store = Arc::new(CompositeStore::in_memory());
    let backend = crate::backend::JjServerBackendService::new(store.clone());
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store, crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig::default(),
    );
    let admin = svc.admin_service(memory_info());
    let reported = admin
        .get_server_info(Request::new(GetServerInfoRequest::default()))
        .await
        .unwrap()
        .into_inner()
        .object_formats;

    let mut project_formats = Vec::new();
    let mut repository_formats = Vec::new();
    // 0 is UNSPECIFIED, which both RPCs take as the default. The first value the enum does
    // not have ends the loop, so a new format is covered without a change here.
    for value in (1..).take_while(|v| ObjectFormat::try_from(*v).is_ok()) {
        let name = ObjectFormat::try_from(value).unwrap().as_str_name();
        let hash_algorithm =
            HashAlgorithm::from_str_name(&name.replace("OBJECT_FORMAT_", "HASH_ALGORITHM_"))
                .unwrap_or_else(|| panic!("HashAlgorithm has no counterpart of {name}"));
        let project = admin
            .register_project(Request::new(RegisterProjectRequest {
                project_id: format!("project-{value}"),
                object_format: value,
            }))
            .await;
        match project {
            Ok(_) => project_formats.push(value),
            Err(status) => assert_eq!(status.code(), Code::Unimplemented, "{name}"),
        }
        let repository = backend
            .register_repository(Request::new(RegisterRepositoryRequest {
                project_id: String::new(),
                repo_id: Some(format!("repo-{value}")),
                name: None,
                hash_algorithm: hash_algorithm as i32,
            }))
            .await;
        match repository {
            Ok(_) => repository_formats.push(value),
            Err(status) => assert_eq!(status.code(), Code::Unimplemented, "{name}"),
        }
    }
    assert_eq!(reported, project_formats);
    assert_eq!(reported, repository_formats);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_revset_resolution_appends_change_id_truncation_hint_only_when_truncated() {
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::revset::RevsetResolutionError;

    use super::revset_eval::{evaluate_commits, evaluate_single_commit, revset_resolution_status};
    use crate::jj_lib_adapters::{IndexWalkBudget, IndexWalkLimits, with_index_walk_budget};
    use crate::store::{CompositeStoreConfig, MemoryBlobStore, MemoryMetadataStore, MetadataStore};

    // 1. Unit checks on `revset_resolution_status`:
    //    - No hint when budget was not truncated.
    //    - No hint when only `change_id_truncated` (e.g. `divergent()`) was flagged without a
    //      change-ID prefix lookup truncation.
    //    - Actionable hint for reverse-hex names (`"zzzz"`, `"zzzz/0"`) when a prefix lookup
    //      truncated, and NO hint for non-reverse-hex names (`"nonexistent_bookmark"`, `"deadbeef"`).
    let fresh_budget = IndexWalkBudget::default();
    let without_hint = with_index_walk_budget(fresh_budget.clone(), async {
        revset_resolution_status(
            "zzzz",
            RevsetResolutionError::NoSuchRevision {
                name: "zzzz".into(),
                candidates: vec![],
            },
        )
    })
    .await;
    assert_eq!(without_hint.code(), Code::InvalidArgument);
    assert!(
        !without_hint.message().contains("4,096"),
        "non-truncated budget must not emit truncation hint: {}",
        without_hint.message()
    );

    fresh_budget.record_change_id_truncated();
    let divergent_only_no_hint = with_index_walk_budget(fresh_budget.clone(), async {
        revset_resolution_status(
            "zzzz",
            RevsetResolutionError::NoSuchRevision {
                name: "zzzz".into(),
                candidates: vec![],
            },
        )
    })
    .await;
    assert_eq!(divergent_only_no_hint.code(), Code::InvalidArgument);
    assert!(
        !divergent_only_no_hint.message().contains("4,096"),
        "non-prefix change-ID truncation must not emit prefix lookup hint: {}",
        divergent_only_no_hint.message()
    );

    fresh_budget.record_change_id_prefix_truncation();
    for change_like in ["zzzz", "zzzz/0"] {
        let with_hint = with_index_walk_budget(fresh_budget.clone(), async {
            revset_resolution_status(
                change_like,
                RevsetResolutionError::NoSuchRevision {
                    name: change_like.into(),
                    candidates: vec![],
                },
            )
        })
        .await;
        assert_eq!(with_hint.code(), Code::InvalidArgument);
        assert!(
            with_hint.message().contains("4,096") && with_hint.message().contains("full commit ID"),
            "truncated prefix budget must append actionable hint for {change_like:?}: {}",
            with_hint.message()
        );
    }
    for non_change in ["nonexistent_bookmark", "deadbeef", "zzzz/notnum", "zzzz/"] {
        let no_hint = with_index_walk_budget(fresh_budget.clone(), async {
            revset_resolution_status(
                non_change,
                RevsetResolutionError::NoSuchRevision {
                    name: non_change.into(),
                    candidates: vec![],
                },
            )
        })
        .await;
        assert_eq!(no_hint.code(), Code::InvalidArgument);
        assert!(
            !no_hint.message().contains("4,096"),
            "non-change-ID symbol {non_change:?} must not emit spurious hint: {}",
            no_hint.message()
        );
    }

    // 2. End-to-end checks on a >4,096-commit repo:
    //    - Looking up an ancient commit by change ID (or change ID with `/0` offset, or
    //      `present(...)` via `evaluate_single_commit`) fails with `INVALID_ARGUMENT` containing
    //      the truncation hint, whereas its full commit ID succeeds.
    //    - Subsequent `"nonexistent_bookmark"` and `"divergent() & @"` evaluations sharing the
    //      SAME `IndexWalkBudget` do NOT receive spurious truncation hints.
    //    - Evaluating `"divergent()"` and `"~divergent()"` fails closed with
    //      `Code::ResourceExhausted` carrying the actionable `"4096-commit change-ID index window"`
    //      and `"narrow the revset"` message (NOT generic storage backend exhaustion).
    let meta = Arc::new(MemoryMetadataStore::new());
    let store = Arc::new(CompositeStore::with_config(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            validate_dependencies: false,
            ..Default::default()
        },
    ));
    let project = unique("proj-trunc-hint");
    let repo = unique("repo-trunc-hint");
    store
        .register_repo_in_project(&repo, Some(&project), None)
        .await
        .unwrap();

    let empty_tree_id = jj_server_common::EMPTY_TREE_ID_BYTES.to_vec();
    let mut parent = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let mut oldest_cid = Vec::new();
    let mut oldest_chid = Vec::new();
    for g in 1..=4_110u32 {
        let mut cid = vec![0x22u8; jj_server_common::COMMIT_ID_LENGTH];
        cid[0..4].copy_from_slice(&g.to_be_bytes());
        cid[16..20].copy_from_slice(&g.to_be_bytes());
        let mut chid = vec![0x44u8; jj_server_common::CHANGE_ID_LENGTH];
        chid[0..4].copy_from_slice(&g.to_be_bytes());
        chid[12..16].copy_from_slice(&g.to_be_bytes());
        let proto = jj_server_common::backend::Commit {
            commit_id: cid.clone(),
            change_id: chid.clone(),
            parent_commit_ids: vec![parent],
            root_tree_id: vec![empty_tree_id.clone()],
            description: format!("commit {g}\n"),
            author: Some(jj_server_common::backend::Signature {
                name: "Hint Bot".into(),
                email: "hint@example.com".into(),
                timestamp: Some(jj_server_common::backend::Timestamp {
                    millis_since_epoch: 1_700_000_000_000 + i64::from(g) * 1_000,
                    tz_offset: 0,
                }),
            }),
            committer: Some(jj_server_common::backend::Signature {
                name: "Hint Bot".into(),
                email: "hint@example.com".into(),
                timestamp: Some(jj_server_common::backend::Timestamp {
                    millis_since_epoch: 1_700_000_000_000 + i64::from(g) * 1_000,
                    tz_offset: 0,
                }),
            }),
            ..Default::default()
        };
        meta.put_commit(&project, &cid, &proto, u64::from(g))
            .await
            .unwrap();
        if g == 1 {
            oldest_cid = cid.clone();
            oldest_chid = chid;
        }
        parent = cid;
    }

    let tip_cid = parent;
    let view = jj_server_common::op_store::View {
        head_ids: vec![tip_cid.clone()],
        wc_commit_ids: std::collections::HashMap::from([("default".to_string(), tip_cid)]),
        local_bookmarks: Default::default(),
        remote_bookmarks: Default::default(),
    };
    let view_id = crate::hash_utils::hash_view(&view).unwrap();
    let op = jj_server_common::op_store::Operation {
        view_id: view_id.clone(),
        parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        metadata: None,
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };
    let op_id = crate::hash_utils::hash_operation(&op).unwrap();
    store
        .publish_operation(
            &repo,
            &view_id,
            &view,
            &op_id,
            &op,
            &[jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        )
        .await
        .unwrap();

    let h = harness(store.clone());
    let ctx = h
        .svc
        .read_context(None, &repo, "truncation hint check")
        .await
        .unwrap();
    let oldest_change_revhex = jj_lib::backend::ChangeId::from_bytes(&oldest_chid).reverse_hex();
    let oldest_commit_hex = jj_lib::backend::CommitId::from_bytes(&oldest_cid).hex();

    let (
        change_err,
        change_offset_err,
        present_err,
        bookmark_err,
        divergent_at_err,
        divergent_all_err,
        not_divergent_all_err,
        commit_ok,
    ) = super::engine::run_jj_blocking(move || async move {
        let budget = IndexWalkBudget::new(IndexWalkLimits {
            max_walk_commits: 16_384,
            max_total_walk_visits: 65_536,
            ..IndexWalkLimits::default()
        });
        with_index_walk_budget(budget, async move {
            let loaded = ctx.load_single_head_readonly().await?;
            let ws_name = jj_lib::ref_name::WorkspaceNameBuf::from("default");
            let err = evaluate_commits(loaded.as_ref(), &ws_name, &oldest_change_revhex)
                .await
                .expect_err("ancient change ID beyond 4,096 commits must return NoSuchRevision");
            let offset_expr = format!("{oldest_change_revhex}/0");
            let offset_err = evaluate_commits(loaded.as_ref(), &ws_name, &offset_expr)
                .await
                .expect_err("ancient change ID with /0 offset must return NoSuchRevision");
            let present_expr = format!("present({oldest_change_revhex})");
            let present_err = evaluate_single_commit(loaded.as_ref(), &ws_name, &present_expr)
                .await
                .expect_err("present(ancient_change_id) must resolve to 0 commits");
            let bookmark_err = evaluate_commits(loaded.as_ref(), &ws_name, "nonexistent_bookmark")
                .await
                .expect_err("unknown bookmark must return NoSuchRevision");
            let divergent_at_err =
                evaluate_single_commit(loaded.as_ref(), &ws_name, "divergent() & @")
                    .await
                    .expect_err("divergent() & @ on non-divergent tip must resolve to 0 commits");
            let divergent_all_err = evaluate_commits(loaded.as_ref(), &ws_name, "divergent()")
                .await
                .expect_err("divergent() on >4,096-commit repo must fail closed");
            let not_divergent_all_err = evaluate_commits(loaded.as_ref(), &ws_name, "~divergent()")
                .await
                .expect_err("~divergent() on >4,096-commit repo must fail closed");
            let found = evaluate_commits(loaded.as_ref(), &ws_name, &oldest_commit_hex)
                .await
                .expect("full commit ID must still resolve ancient commits");
            Ok((
                err,
                offset_err,
                present_err,
                bookmark_err,
                divergent_at_err,
                divergent_all_err,
                not_divergent_all_err,
                found.len(),
            ))
        })
        .await
    })
    .await
    .unwrap();

    for (label, err) in [
        ("ancient change ID", &change_err),
        ("ancient change ID with /0 offset", &change_offset_err),
        ("present(ancient change ID)", &present_err),
    ] {
        assert_eq!(err.code(), Code::InvalidArgument, "{label}: {err}");
        assert!(
            err.message().contains("4,096") && err.message().contains("full commit ID"),
            "expected actionable truncation hint for {label}, got: {}",
            err.message()
        );
    }

    assert_eq!(bookmark_err.code(), Code::InvalidArgument);
    assert!(
        !bookmark_err.message().contains("4,096")
            && !bookmark_err.message().contains("full commit ID"),
        "nonexistent_bookmark must NOT get spurious truncation hint after prior truncated lookup: {}",
        bookmark_err.message()
    );

    assert_eq!(divergent_at_err.code(), Code::InvalidArgument);
    assert!(
        !divergent_at_err.message().contains("4,096")
            && !divergent_at_err.message().contains("full commit ID"),
        "divergent() & @ must NOT get spurious truncation hint after prior truncated lookup: {}",
        divergent_at_err.message()
    );

    for (label, err) in [
        ("divergent()", &divergent_all_err),
        ("~divergent()", &not_divergent_all_err),
    ] {
        assert_eq!(err.code(), Code::ResourceExhausted, "{label}: {err}");
        assert!(
            err.message().contains("4096-commit change-ID index window")
                && err.message().contains("narrow the revset"),
            "{label} must surface actionable ChangeIdWindow message, got: {}",
            err.message()
        );
        assert!(
            !err.message().contains("storage backend resource exhausted"),
            "{label} must NOT be redacted as a storage backend error: {}",
            err.message()
        );
    }

    assert_eq!(commit_ok, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_commit_graph_cache_reuses_entries_across_resolve_change_prefix_and_workspaces_query()
 {
    use jj_server_common::backend::backend_service_server::BackendService as _;
    use jj_server_common::backend::{ObjectPrefixStatus, ResolveChangePrefixRequest};

    use crate::auth::CallerKind;
    use crate::backend::JjServerBackendService;
    use crate::jj_lib_adapters::SharedCommitGraphCache;
    use crate::jj_lib_adapters::index::tests::CountingMetadataStore;

    assert_eq!(
        WorkspacesConfig::default().shared_commit_graph_cache_entries,
        0
    );
    assert!(
        WorkspacesConfig::default()
            .shared_commit_graph_cache
            .is_none()
    );

    let meta = Arc::new(CountingMetadataStore::new());
    let store = Arc::new(CompositeStore::new(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    ));
    let authorizer =
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled);
    let metrics = ServerMetrics::new();
    let shared_cache = Arc::new(SharedCommitGraphCache::new(1024));

    let backend_svc =
        JjServerBackendService::with_authorized_store(authorizer.clone(), metrics.clone())
            .with_shared_commit_graph_cache(Some(Arc::clone(&shared_cache)));
    let ws_svc = JjServerWorkspacesService::new(
        authorizer,
        metrics.clone(),
        WorkspacesConfig {
            repo_cache_entries: 0,
            shared_commit_graph_cache_entries: 1024,
            shared_commit_graph_cache: Some(Arc::clone(&shared_cache)),
            ..WorkspacesConfig::default()
        },
    );

    let project = "proj-shared-l2".to_string();
    let repo = "repo-shared-l2".to_string();
    store.register_project(&project, None).await.unwrap();
    let open = ws_svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    let ws_id = open.workspace_id;

    // Create a chain of 4 commits so ResolveChangePrefix and Workspaces.Query traverse multiple
    // commit-graph nodes.
    let mut tip_change_id = String::new();
    for i in 1..=4 {
        let ra = ws_svc
            .run_actions(Request::new(RunActionsRequest {
                workspace_id: ws_id.clone(),
                min_seq: 0,
                actions: vec![Action {
                    action: Some(action::Action::Commit(CommitAction {
                        message: format!("shared-cache-commit-{i}"),
                        paths: vec![],
                    })),
                }],
                inline_changes: vec![ChangeEntry {
                    path: format!("f{i}.txt"),
                    kind: ChangeKind::File as i32,
                    content: format!("payload-{i}\n").into_bytes(),
                    ..Default::default()
                }],
                expected_wc_commit_id: String::new(),
            }))
            .await
            .unwrap()
            .into_inner();
        tip_change_id = ra.wc_change_id;
    }

    let alice = TestIdentity {
        subject: "alice@example.com".to_string(),
        actor_uid: Some("uid-alice".to_string()),
        actor_name: None,
        atespace: None,
        is_worker_for_actor: false,
        kind: CallerKind::OidcUser,
        ..TestIdentity::default()
    }
    .build();
    let bob = TestIdentity {
        subject: "bob@example.com".to_string(),
        actor_uid: Some("uid-bob".to_string()),
        actor_name: None,
        atespace: None,
        is_worker_for_actor: false,
        kind: CallerKind::OidcUser,
        ..TestIdentity::default()
    }
    .build();

    // 1) Alice calls ResolveChangePrefix (cold): fetches graph nodes from MetadataStore and warms L2.
    meta.reset_commit_reads();
    let mut req1 = Request::new(ResolveChangePrefixRequest {
        project_id: project.clone(),
        prefix: tip_change_id[..8].to_string(),
        max_results: 16,
        repo_id: Some(repo.clone()),
        visible_head_ids: vec![],
    });
    req1.extensions_mut().insert(alice.clone());
    let resp1 = backend_svc
        .resolve_change_prefix(req1)
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp1.status(), ObjectPrefixStatus::ObjectPrefixSingleMatch);
    assert!(
        meta.batch_commit_reads() >= 1,
        "cold ResolveChangePrefix must read from MetadataStore"
    );
    assert!(shared_cache.stats().misses() >= 4);

    // 2) Alice calls ResolveChangePrefix again: 100% L2 hits, 0 MetadataStore batch reads!
    meta.reset_commit_reads();
    let mut req2 = Request::new(ResolveChangePrefixRequest {
        project_id: project.clone(),
        prefix: tip_change_id[..8].to_string(),
        max_results: 16,
        repo_id: Some(repo.clone()),
        visible_head_ids: vec![],
    });
    req2.extensions_mut().insert(alice.clone());
    let resp2 = backend_svc
        .resolve_change_prefix(req2)
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp2.status(), ObjectPrefixStatus::ObjectPrefixSingleMatch);
    assert_eq!(resp2.commit_ids, resp1.commit_ids);
    assert_eq!(
        meta.batch_commit_reads(),
        0,
        "warm ResolveChangePrefix for same caller must hit SharedCommitGraphCache with 0 DB batch reads"
    );
    let hits_after_resolve = shared_cache.stats().hits();
    assert!(hits_after_resolve >= 4);

    // 3) Alice runs Workspaces.Query (`log -r ::@`) with RepoCache disabled: the fresh per-request
    //    ServerIndex reuses Alice's L2 commit-graph entries warmed by ResolveChangePrefix with 0
    //    commit-graph batch reads!
    meta.reset_commit_reads();
    let mut q_alice = Request::new(QueryRequest {
        workspace_id: ws_id.clone(),
        min_seq: 0,
        command: "log".into(),
        args: vec!["-r".into(), "::@".into()],
        max_bytes: 0,
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    });
    q_alice.extensions_mut().insert(alice.clone());
    let q_alice_resp = ws_svc.query(q_alice).await.unwrap().into_inner();
    assert_eq!(
        q_alice_resp.exit_code, 0,
        "query failed: {}",
        q_alice_resp.output
    );
    assert!(q_alice_resp.output.contains("shared-cache-commit-1"));
    assert!(q_alice_resp.output.contains("shared-cache-commit-4"));
    assert_eq!(
        meta.batch_commit_reads(),
        0,
        "Workspaces.Query for Alice must reuse L2 commit-graph nodes warmed by ResolveChangePrefix"
    );
    assert!(shared_cache.stats().hits() > hits_after_resolve);

    // 4) Bob (distinct principal) runs ResolveChangePrefix: must NOT hit Alice's L2 partition!
    meta.reset_commit_reads();
    let mut req_bob = Request::new(ResolveChangePrefixRequest {
        project_id: project.clone(),
        prefix: tip_change_id[..8].to_string(),
        max_results: 16,
        repo_id: Some(repo.clone()),
        visible_head_ids: vec![],
    });
    req_bob.extensions_mut().insert(bob.clone());
    let resp_bob = backend_svc
        .resolve_change_prefix(req_bob)
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        resp_bob.status(),
        ObjectPrefixStatus::ObjectPrefixSingleMatch
    );
    assert!(
        meta.batch_commit_reads() >= 1,
        "distinct principal Bob must miss Alice's SharedCommitGraphCache partition"
    );

    // Metrics snapshot reflects live shared commit-graph cache counters.
    let snap = metrics.snapshot();
    assert_eq!(snap.commit_graph_cache_hits, shared_cache.stats().hits());
    assert_eq!(
        snap.commit_graph_cache_misses,
        shared_cache.stats().misses()
    );

    // Standalone `shared_commit_graph_cache_entries > 0` without pre-built `shared_commit_graph_cache`
    // also constructs an enabled L2 cache and reuses entries across requests for the same caller.
    let standalone_metrics = ServerMetrics::new();
    let standalone_ws = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        standalone_metrics.clone(),
        WorkspacesConfig {
            repo_cache_entries: 0,
            shared_commit_graph_cache_entries: 128,
            ..WorkspacesConfig::default()
        },
    );
    meta.reset_commit_reads();
    let mut sq1 = Request::new(QueryRequest {
        workspace_id: ws_id.clone(),
        min_seq: 0,
        command: "log".into(),
        args: vec!["-r".into(), "::@".into()],
        max_bytes: 0,
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    });
    sq1.extensions_mut().insert(alice.clone());
    assert_eq!(
        standalone_ws
            .query(sq1)
            .await
            .unwrap()
            .into_inner()
            .exit_code,
        0
    );
    assert!(meta.batch_commit_reads() >= 1);

    meta.reset_commit_reads();
    let mut sq2 = Request::new(QueryRequest {
        workspace_id: ws_id,
        min_seq: 0,
        command: "log".into(),
        args: vec!["-r".into(), "::@".into()],
        max_bytes: 0,
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    });
    sq2.extensions_mut().insert(alice);
    assert_eq!(
        standalone_ws
            .query(sq2)
            .await
            .unwrap()
            .into_inner()
            .exit_code,
        0
    );
    assert_eq!(meta.batch_commit_reads(), 0);
    assert!(standalone_metrics.snapshot().commit_graph_cache_hits >= 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repo_cache_and_shared_commit_graph_cache_reregister_and_project_acl_denial() {
    use jj_server_common::v1::DeleteRepositoryRequest;
    use jj_server_common::v1::admin_server::Admin as _;

    use crate::auth::{CallerKind, ProjectAccessPolicy};
    use crate::jj_lib_adapters::SharedCommitGraphCache;
    use crate::jj_lib_adapters::index::tests::CountingMetadataStore;

    let meta = Arc::new(CountingMetadataStore::new());
    let store = Arc::new(CompositeStore::new(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    ));

    // Explicit `Some(disabled_cache)` overrides non-zero `shared_commit_graph_cache_entries`.
    let override_disabled = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig {
            repo_cache_entries: 0,
            shared_commit_graph_cache_entries: 128,
            shared_commit_graph_cache: Some(Arc::new(SharedCommitGraphCache::new(0))),
            ..WorkspacesConfig::default()
        },
    );
    assert!(
        override_disabled.inner.shared_commit_graph_cache.is_none(),
        "explicit disabled SharedCommitGraphCache override must not fall back to shared_commit_graph_cache_entries"
    );

    let proj_a = unique("proj-combo-a");
    let proj_b = unique("proj-combo-b");
    let repo_id = unique("repo-combo");
    store.register_project(&proj_a, None).await.unwrap();
    store.register_project(&proj_b, None).await.unwrap();

    let policy = Arc::new(
        ProjectAccessPolicy::parse(&format!(
            "{proj_a}=ns/sa-both,ns/sa-a-only;{proj_b}=ns/sa-both"
        ))
        .unwrap(),
    );
    let authorizer =
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled)
            .with_project_access_policy(Some(policy));
    let metrics = ServerMetrics::new();
    let svc = JjServerWorkspacesService::new(
        authorizer,
        metrics.clone(),
        WorkspacesConfig {
            repo_cache_entries: 16,
            shared_commit_graph_cache_entries: 1024,
            shared_commit_graph_cache: None,
            ..WorkspacesConfig::default()
        },
    );
    let admin = svc.admin_service(memory_info());

    let sa_both = TestIdentity {
        subject: "system:serviceaccount:ns:sa-both".to_string(),
        actor_uid: Some("uid-sa-both".to_string()),
        actor_name: None,
        atespace: None,
        is_worker_for_actor: false,
        kind: CallerKind::K8sServiceAccount,
        ..TestIdentity::default()
    }
    .build();
    let sa_a_only = TestIdentity {
        subject: "system:serviceaccount:ns:sa-a-only".to_string(),
        actor_uid: Some("uid-sa-a-only".to_string()),
        actor_name: None,
        atespace: None,
        is_worker_for_actor: false,
        kind: CallerKind::K8sServiceAccount,
        ..TestIdentity::default()
    }
    .build();
    let sa_denied = TestIdentity {
        subject: "system:serviceaccount:ns:sa-denied".to_string(),
        actor_uid: Some("uid-sa-denied".to_string()),
        actor_name: None,
        atespace: None,
        is_worker_for_actor: false,
        kind: CallerKind::K8sServiceAccount,
        ..TestIdentity::default()
    }
    .build();

    // 1) Open workspace in `proj_a`, write two commits, and warm BOTH RepoCache and
    //    SharedCommitGraphCache for `sa_both` and `sa_a_only`.
    let mut open_a = Request::new(OpenWorkspaceRequest {
        project_id: proj_a.clone(),
        repo_id: repo_id.clone(),
        name: "default".into(),
        base_commit_id: String::new(),
    });
    open_a.extensions_mut().insert(sa_both.clone());
    let ws_id = svc
        .open_workspace(open_a)
        .await
        .unwrap()
        .into_inner()
        .workspace_id;

    for i in 1..=2 {
        let mut ra = Request::new(RunActionsRequest {
            workspace_id: ws_id.clone(),
            min_seq: 0,
            actions: vec![Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: format!("combo-proj-a-commit-{i}"),
                    paths: vec![],
                })),
            }],
            inline_changes: vec![ChangeEntry {
                path: format!("a{i}.txt"),
                kind: ChangeKind::File as i32,
                content: format!("proj-a-{i}\n").into_bytes(),
                ..Default::default()
            }],
            expected_wc_commit_id: String::new(),
        });
        ra.extensions_mut().insert(sa_both.clone());
        svc.run_actions(ra).await.unwrap();
    }

    for (label, id) in [("sa_both", &sa_both), ("sa_a_only", &sa_a_only)] {
        let mut q = Request::new(QueryRequest {
            workspace_id: ws_id.clone(),
            min_seq: 0,
            command: "log".into(),
            args: vec!["-r".into(), "::@".into()],
            max_bytes: 0,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        });
        q.extensions_mut().insert(id.clone());
        let resp = svc.query(q).await.unwrap().into_inner();
        assert_eq!(resp.exit_code, 0, "{label} query failed: {}", resp.output);
        assert!(resp.output.contains("combo-proj-a-commit-1"));
        assert!(resp.output.contains("combo-proj-a-commit-2"));
    }
    assert!(
        svc.inner
            .repo_cache
            .contains_repo_project(&proj_a, &repo_id)
    );
    assert!(svc.inner.shared_commit_graph_cache.as_ref().unwrap().len() >= 2);

    // 2) Delete repository in `proj_a` and re-register the SAME `repo_id` under `proj_b`.
    let mut del_req = Request::new(DeleteRepositoryRequest {
        project_id: proj_a.clone(),
        repo_id: repo_id.clone(),
    });
    del_req.extensions_mut().insert(sa_both.clone());
    let del_resp = admin.delete_repository(del_req).await.unwrap().into_inner();
    assert!(del_resp.deleted);
    assert!(
        !svc.inner
            .repo_cache
            .contains_repo_project(&proj_a, &repo_id),
        "delete_repository must evict proj_a RepoCache entries"
    );

    let mut open_b = Request::new(OpenWorkspaceRequest {
        project_id: proj_b.clone(),
        repo_id: repo_id.clone(),
        name: "default".into(),
        base_commit_id: String::new(),
    });
    open_b.extensions_mut().insert(sa_both.clone());
    let ws_id_b = svc
        .open_workspace(open_b)
        .await
        .unwrap()
        .into_inner()
        .workspace_id;
    assert_eq!(ws_id_b, ws_id);

    let mut ra_b = Request::new(RunActionsRequest {
        workspace_id: ws_id_b.clone(),
        min_seq: 0,
        actions: vec![Action {
            action: Some(action::Action::Commit(CommitAction {
                message: "combo-proj-b-commit-1".into(),
                paths: vec![],
            })),
        }],
        inline_changes: vec![ChangeEntry {
            path: "b1.txt".into(),
            kind: ChangeKind::File as i32,
            content: b"proj-b-1\n".to_vec(),
            ..Default::default()
        }],
        expected_wc_commit_id: String::new(),
    });
    ra_b.extensions_mut().insert(sa_both.clone());
    svc.run_actions(ra_b).await.unwrap();

    // 3) `sa_both` queries re-registered `repo_id` in `proj_b`: sees ONLY `proj_b` history (never
    //    stale `proj_a` RepoCache or SharedCommitGraphCache entries), and warms `proj_b` caches.
    let mut q_b1 = Request::new(QueryRequest {
        workspace_id: ws_id_b.clone(),
        min_seq: 0,
        command: "log".into(),
        args: vec!["-r".into(), "::@".into()],
        max_bytes: 0,
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    });
    q_b1.extensions_mut().insert(sa_both.clone());
    let resp_b1 = svc.query(q_b1).await.unwrap().into_inner();
    assert_eq!(resp_b1.exit_code, 0);
    assert!(resp_b1.output.contains("combo-proj-b-commit-1"));
    assert!(!resp_b1.output.contains("combo-proj-a-commit-1"));
    assert!(
        svc.inner
            .repo_cache
            .contains_repo_project(&proj_b, &repo_id)
    );
    assert!(
        !svc.inner
            .repo_cache
            .contains_repo_project(&proj_a, &repo_id)
    );

    // 4) `sa_a_only` (who previously warmed BOTH caches for `repo_id` in `proj_a`) and `sa_denied`
    //    must BOTH fail closed with PermissionDenied under ProjectAccessPolicy now that `repo_id`
    //    is bound to `proj_b`.
    for (label, denied_id) in [("sa_a_only", &sa_a_only), ("sa_denied", &sa_denied)] {
        let mut q_denied = Request::new(QueryRequest {
            workspace_id: ws_id_b.clone(),
            min_seq: 0,
            command: "log".into(),
            args: vec!["-r".into(), "::@".into()],
            max_bytes: 0,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        });
        q_denied.extensions_mut().insert(denied_id.clone());
        let err = svc.query(q_denied).await.expect_err(&format!(
            "{label} must be denied on re-registered proj_b repo"
        ));
        assert_eq!(err.code(), Code::PermissionDenied, "{label}: {err}");
    }

    // 5) Denials are never cached: `sa_both` still hits `proj_b` cleanly right afterward.
    let repo_hits_before = svc.inner.repo_cache.hits();
    let mut q_b2 = Request::new(QueryRequest {
        workspace_id: ws_id_b,
        min_seq: 0,
        command: "log".into(),
        args: vec!["-r".into(), "::@".into()],
        max_bytes: 0,
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    });
    q_b2.extensions_mut().insert(sa_both);
    let resp_b2 = svc.query(q_b2).await.unwrap().into_inner();
    assert_eq!(resp_b2.exit_code, 0);
    assert!(resp_b2.output.contains("combo-proj-b-commit-1"));
    assert!(!resp_b2.output.contains("combo-proj-a-commit-1"));
    assert!(
        svc.inner.repo_cache.hits() > repo_hits_before,
        "RepoCache hit should succeed for authorized sa_both after denied callers"
    );
    assert!(metrics.snapshot().commit_graph_cache_misses > 0);
}

/// Verifies operator ceilings (`latest()`, `exactly()`, `fork_point()`, `merge_point()`) map to
/// gRPC `RESOURCE_EXHAUSTED` with actionable messages (never redacted as storage overload or
/// `INTERNAL`), and verifies the opt-in `--revset-reject-unbounded-scans` policy rejects bare
/// `all()`, `~@`, `~main`, `latest(all(), 5)`, `all() & author("a")`, `present(all())`, static
/// bypasses (`::heads(visible_heads())`, `ancestors(visible_heads(), 999999999)`, `root()+::`,
/// `merge_point(root())`, `(none()..root())..`, `~(root() | ~root())`,
/// `all() ~ (root() | ~root())`), 35-level nested `connected(...)`, filtered/eager `log`, and
/// zero-limit unbounded `log` (`-n 0`) while allowing `::@`, `::main`, `mutable()`, `trunk()..@`,
/// `trunk()::`, `coalesce(none(), main)`, `main--..main & ~empty()`, bare `Query(Log)`,
/// `Query(Log, <path>)`, `Query(Log, -n 10, "all()")`, and `RunActions` (`new`, `rebase`,
/// `squash`).
#[tokio::test]
async fn test_revset_operator_ceilings_and_reject_unbounded_scans_policy() {
    use std::time::{Duration, Instant};

    use jj_lib::ref_name::WorkspaceNameBuf;
    use jj_lib::repo::Repo as _;
    use jj_lib::revset::RevsetExpression;
    use jj_server_common::v1::SquashAction;

    use super::engine::{RepoContext, run_jj_blocking};
    use super::revset_eval::{
        RevsetScanPolicy, evaluate_commits, validate_resolved_revset_bounded,
        validate_user_revset_bounded,
    };
    use crate::jj_lib_adapters::{IndexWalkBudget, IndexWalkLimits, with_index_walk_budget};

    let store = Arc::new(CompositeStore::new(
        Arc::new(crate::store::MemoryMetadataStore::new()),
        Arc::new(MemoryBlobStore::new()),
    ));
    let strict_svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig {
            reject_unbounded_scans: true,
            ..WorkspacesConfig::default()
        },
    );
    let default_svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig::default(),
    );

    let proj = unique("scan-proj");
    let repo = unique("scan-repo");
    store.register_project(&proj, None).await.unwrap();
    store
        .register_repo_in_project(&repo, Some(&proj), None)
        .await
        .unwrap();

    let ws_id = strict_svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: proj.clone(),
            repo_id: repo.clone(),
            name: "main".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;

    // Build a 3-commit chain under bookmark `main` plus a mutable working-copy child.
    let mut seq = 1i64;
    for i in 1..=3 {
        strict_svc
            .run_actions(Request::new(RunActionsRequest {
                workspace_id: ws_id.clone(),
                min_seq: 0,
                actions: vec![act(action::Action::Commit(CommitAction {
                    message: format!("commit {i}"),
                    paths: vec![],
                }))],
                inline_changes: vec![file(&format!("f{i}.txt"), &format!("v{i}\n"), seq)],
                expected_wc_commit_id: String::new(),
            }))
            .await
            .unwrap();
        seq += 1;
    }
    strict_svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_id.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::BookmarkSet(BookmarkSetAction {
                name: "main".into(),
                revision: "@-".into(),
                allow_backwards: false,
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap();

    async fn query_with(
        svc: &JjServerWorkspacesService,
        ws_id: &str,
        cmd: &str,
        args: Vec<&str>,
    ) -> Result<tonic::Response<jj_server_common::v1::QueryResponse>, tonic::Status> {
        svc.query(Request::new(QueryRequest {
            workspace_id: ws_id.to_string(),
            min_seq: 0,
            command: cmd.to_string(),
            args: args.into_iter().map(str::to_string).collect(),
            max_bytes: 0,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
    }

    // 1) Operator ceilings fail closed with ResourceExhausted and actionable, unredacted messages.
    let latest_err = query_with(&default_svc, &ws_id, "revset", vec!["latest(@, 1001)"])
        .await
        .expect_err("latest(@, 1001) must hit operator ceiling");
    assert_eq!(latest_err.code(), Code::ResourceExhausted);
    assert!(
        latest_err.message().contains("latest()") && latest_err.message().contains("1000"),
        "expected unredacted latest() ceiling message, got: {}",
        latest_err.message()
    );

    let exactly_err = query_with(&default_svc, &ws_id, "revset", vec!["exactly(@, 1001)"])
        .await
        .expect_err("exactly(@, 1001) must hit operator ceiling");
    assert_eq!(exactly_err.code(), Code::ResourceExhausted);
    assert!(
        exactly_err.message().contains("exactly()") && exactly_err.message().contains("1000"),
        "expected unredacted exactly() ceiling message, got: {}",
        exactly_err.message()
    );

    // `fork_point()` and `merge_point()` input ceilings map to `Code::ResourceExhausted` with
    // unredacted operator messages through `evaluate_commits` / `revset_evaluation_status`.
    let ceiling_ctx = RepoContext::for_test(
        store.clone(),
        proj.clone(),
        repo.clone(),
        None,
        Arc::new(super::engine::RepoCache::new(0)),
        crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        ServerMetrics::new(),
    );
    let (fork_err, merge_err) = run_jj_blocking(move || async move {
        let loaded = ceiling_ctx.load_at_single_head().await?;
        let ws_name = WorkspaceNameBuf::from("main");
        let tight_limits = IndexWalkLimits {
            max_fork_merge_point_inputs: 2,
            ..IndexWalkLimits::default()
        };
        let fork_err = with_index_walk_budget(
            IndexWalkBudget::new(tight_limits),
            evaluate_commits(loaded.as_ref(), &ws_name, "fork_point(::@)"),
        )
        .await
        .expect_err("fork_point(::@) over 5 commits must hit max_fork_merge_point_inputs=2");
        let merge_err = with_index_walk_budget(
            IndexWalkBudget::new(tight_limits),
            evaluate_commits(loaded.as_ref(), &ws_name, "merge_point(::@)"),
        )
        .await
        .expect_err("merge_point(::@) over 5 commits must hit max_fork_merge_point_inputs=2");
        Ok((fork_err, merge_err))
    })
    .await
    .unwrap();
    assert_eq!(fork_err.code(), Code::ResourceExhausted);
    assert!(
        fork_err.message().contains("fork_point()") && fork_err.message().contains('2'),
        "expected unredacted fork_point() ceiling message, got: {}",
        fork_err.message()
    );
    assert_eq!(merge_err.code(), Code::ResourceExhausted);
    assert!(
        merge_err.message().contains("merge_point()") && merge_err.message().contains('2'),
        "expected unredacted merge_point() ceiling message, got: {}",
        merge_err.message()
    );

    // 2) Default service (`reject_unbounded_scans: false`) still permits `all()` and `~@`.
    assert!(
        query_with(&default_svc, &ws_id, "revset", vec!["all()"])
            .await
            .is_ok()
    );
    assert!(
        query_with(&default_svc, &ws_id, "revset", vec!["~@"])
            .await
            .is_ok()
    );

    // Seed a local bookmark `root_bm` pointing directly at `ROOT_COMMIT_ID` (simulating a
    // thick client pushing a root-pointing bookmark in an operation), plus a pre-1970 commit
    // (`committer_timestamp_millis = -1000`) bookmarked as `neg_ts` (child of `main`), and capture
    // `root_op_hex`, `current_op_hex`, and `main`'s commit/change ID prefixes for end-to-end
    // post-resolution validation tests.
    let root_bm_ctx = RepoContext::for_test(
        store.clone(),
        proj.clone(),
        repo.clone(),
        None,
        Arc::new(super::engine::RepoCache::new(0)),
        crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        ServerMetrics::new(),
    );
    let (root_op_hex, current_op_hex, main_commit_prefix, main_change_prefix) =
        run_jj_blocking(move || async move {
            use jj_lib::object_id::ObjectId as _;

            let loaded = root_bm_ctx.load_at_single_head().await?;
            let root_op_hex = loaded.op_store().root_operation_id().hex();
            let main_id = loaded
                .view()
                .get_local_bookmark(jj_lib::ref_name::RefName::new("main"))
                .as_normal()
                .expect("main bookmark must exist")
                .clone();
            let main_commit = loaded
                .store()
                .get_commit(&main_id)
                .map_err(|e| tonic::Status::internal(e.to_string()))?;
            let main_commit_prefix = main_id.hex()[..8].to_string();
            let main_change_prefix = main_commit.change_id().reverse_hex()[..8].to_string();
            let empty_tree = jj_lib::merged_tree::MergedTree::resolved(
                loaded.store().clone(),
                loaded.store().empty_tree_id().clone(),
            );
            let mut tx = loaded.start_transaction();
            let root_id =
                jj_lib::backend::CommitId::from_bytes(&jj_server_common::ROOT_COMMIT_ID_BYTES);
            tx.repo_mut().set_local_bookmark_target(
                jj_lib::ref_name::RefName::new("root_bm"),
                jj_lib::op_store::RefTarget::normal(root_id),
            );
            let pre_epoch_sig = jj_lib::backend::Signature {
                name: "Test".into(),
                email: "test@example.com".into(),
                timestamp: jj_lib::backend::Timestamp {
                    timestamp: jj_lib::backend::MillisSinceEpoch(-1_000),
                    tz_offset: 0,
                },
            };
            let neg_ts_commit = tx
                .repo_mut()
                .new_commit(vec![main_id], empty_tree)
                .set_description("pre-1970 commit")
                .set_author(pre_epoch_sig.clone())
                .set_committer(pre_epoch_sig)
                .write()
                .await
                .map_err(|e| tonic::Status::internal(e.to_string()))?;
            tx.repo_mut().set_local_bookmark_target(
                jj_lib::ref_name::RefName::new("neg_ts"),
                jj_lib::op_store::RefTarget::normal(neg_ts_commit.id().clone()),
            );
            let updated = tx
                .commit("seed root_bm and neg_ts")
                .await
                .map_err(|e| tonic::Status::internal(e.to_string()))?;
            let current_op_hex = updated.op_id().hex();
            Ok((
                root_op_hex,
                current_op_hex,
                main_commit_prefix,
                main_change_prefix,
            ))
        })
        .await
        .unwrap();

    // 3) Strict service (`reject_unbounded_scans: true`) rejects unbounded scans and all static
    //    and post-resolution bypasses with actionable hint.
    let nested_connected_35 = format!("{}all(){}", "connected(".repeat(35), ")".repeat(35));
    let at_root_op_desc = format!("at_operation({root_op_hex}, visible_heads())::");
    let at_root_op_range = format!("at_operation({root_op_hex}, visible_heads())..visible_heads()");
    let at_root_op_range_filtered =
        format!(r#"at_operation({root_op_hex}, visible_heads())..visible_heads() & author("a")"#);
    let at_root_op_latest =
        format!("latest(root() | at_operation({root_op_hex}, visible_heads()), 1)::");
    let at_root_op_all_visible = format!("at_operation({root_op_hex}, all()) & visible()");
    let at_root_op_all_minus_anc_wc = format!("at_operation({root_op_hex}, all()) ~ ::@");
    let at_root_op_all_and_not_anc_wc = format!("at_operation({root_op_hex}, all()) & ~::@");
    let visible_and_not_at_cur_anc_wc = format!("visible() & ~at_operation({current_op_hex}, ::@)");
    let at_root_op_only = format!("at_operation({root_op_hex}, visible_heads())");
    let at_current_op_range =
        format!("at_operation({current_op_hex}, visible_heads())..visible_heads()");
    let at_current_op_main_range = format!("at_operation({current_op_hex}, main)..");
    let main_commit_range = format!(r#"commit_id("{main_commit_prefix}").."#);
    let main_change_range = format!(r#"change_id("{main_change_prefix}").."#);
    for (cmd, args) in [
        ("revset", vec!["all()"]),
        ("revset", vec!["~@"]),
        ("revset", vec!["~main"]),
        ("revset", vec!["present(all())"]),
        ("revset", vec!["latest(all(), 5)"]),
        ("revset", vec![r#"all() & author("a")"#]),
        ("revset", vec!["::heads(visible_heads())"]),
        ("revset", vec!["..heads(visible_heads())"]),
        ("revset", vec!["ancestors(visible_heads(), 4097)"]),
        ("revset", vec!["ancestors(visible_heads(), 999999999)"]),
        (
            "revset",
            vec!["ancestors(ancestors(visible_heads(), 4096), 2)"],
        ),
        (
            "revset",
            vec!["parents(parents(visible_heads(), 4095), 4095)"],
        ),
        ("revset", vec!["root() & visible()"]),
        ("revset", vec!["coalesce(root(), all()) & visible()"]),
        ("revset", vec![at_root_op_all_visible.as_str()]),
        ("revset", vec!["root() ~ visible()"]),
        ("revset", vec!["root() & (main | ~@)"]),
        ("revset", vec!["root()+"]),
        ("revset", vec!["root()+::"]),
        ("revset", vec!["descendants(root(), 999999999)"]),
        ("revset", vec!["heads(root())::"]),
        ("revset", vec!["latest(root(), 1)::"]),
        ("revset", vec!["latest(root() | @, 2)::"]),
        ("revset", vec!["(root() | @)::"]),
        ("revset", vec!["(::@)::"]),
        ("revset", vec!["immutable()::"]),
        ("revset", vec!["(root() | @)::visible_heads()"]),
        ("revset", vec!["roots(::@)::"]),
        ("revset", vec!["roots(::@).."]),
        ("revset", vec!["roots(root() | @).."]),
        ("revset", vec!["fork_point(root() | @).."]),
        ("revset", vec!["bisect(root() | @).."]),
        ("revset", vec!["heads(roots(::@))::"]),
        ("revset", vec!["latest(roots(::@), 1)::"]),
        ("revset", vec!["(@..)..visible_heads()"]),
        ("revset", vec!["heads(root() | (@..))::"]),
        ("revset", vec!["parents(@, 999999999).."]),
        ("revset", vec!["heads(root() | parents(@, 999999999))::"]),
        ("revset", vec!["ancestors(ancestors(@, 4096), 4096)::"]),
        ("revset", vec!["parents(parents(@, 4095), 4095)::"]),
        ("revset", vec!["ancestors(@, 4096)::"]),
        ("revset", vec!["ancestors(@, 10)::"]),
        ("revset", vec!["merge_point(ancestors(@, 4096))"]),
        ("revset", vec!["roots(ancestors(@, 10)).."]),
        ("revset", vec![r#"tags("nonexistent").."#]),
        ("revset", vec![r#"bookmarks("nonexistent").."#]),
        ("revset", vec![r#"tags("nonexistent")..visible_heads()"#]),
        ("revset", vec![r#"tags("nonexistent").. & author("a")"#]),
        ("revset", vec![r#"latest(tags("nonexistent").., 5)"#]),
        ("revset", vec![r#"(tags("nonexistent")..@)::"#]),
        ("revset", vec![r#"heads(root() | tags("nonexistent"))::"#]),
        (
            "revset",
            vec![r#"latest(root() | tags("nonexistent"), 1)::"#],
        ),
        (
            "revset",
            vec![r#"trunk() | latest(root() | tags("nonexistent"), 1)::"#],
        ),
        ("revset", vec!["root_bm.."]),
        ("revset", vec![r#"root_bm.. & author("a")"#]),
        ("revset", vec!["latest(root_bm.., 5)"]),
        ("revset", vec!["heads(root_bm)::"]),
        ("revset", vec!["roots(root_bm)::"]),
        ("revset", vec!["bisect(root_bm)::"]),
        ("revset", vec!["fork_point(root_bm)::"]),
        ("revset", vec!["exactly(root_bm, 1)::"]),
        ("revset", vec!["coalesce(none(), root_bm)::"]),
        ("revset", vec!["ancestors(root_bm, 1)::"]),
        ("revset", vec!["(root_bm & root_bm)::"]),
        ("revset", vec!["merge_point(heads(root_bm))"]),
        ("revset", vec!["latest(root_bm, 1)::"]),
        ("revset", vec!["trunk() | latest(root_bm, 1)::"]),
        ("revset", vec!["trunk() | latest(root() | root_bm, 1)::"]),
        ("revset", vec!["0000000000000000000000000000000000000000::"]),
        ("revset", vec!["0000000000000000000000000000000000000000.."]),
        ("revset", vec![r#"commit_id("00000000")::"#]),
        ("revset", vec![r#"commit_id("0000").."#]),
        ("revset", vec![r#"commit_id("").."#]),
        ("revset", vec!["zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz::"]),
        ("revset", vec![r#"change_id("zzzzzzzz")::"#]),
        ("revset", vec![r#"change_id("zzzz").."#]),
        ("revset", vec![r#"change_id("").."#]),
        ("revset", vec![r#"commit_id("ffffffff").."#]),
        ("revset", vec![r#"change_id("mmmmmmmm").."#]),
        ("revset", vec!["(root()::@)::"]),
        ("revset", vec!["(root()::present(@))::"]),
        ("revset", vec!["reachable(@, ::@)::"]),
        ("revset", vec!["reachable(present(@), ::@)::"]),
        ("revset", vec!["(..@)::"]),
        ("revset", vec!["(root()..@)::"]),
        ("revset", vec!["(..@)::visible_heads()"]),
        ("revset", vec!["merge_point(..@)"]),
        ("revset", vec![r#"(..@):: & author("a")"#]),
        ("revset", vec!["latest((..@)::, 5)"]),
        ("revset", vec!["(@ ~ all()).."]),
        ("revset", vec!["(@ ~ @).."]),
        ("revset", vec!["(@..@).."]),
        ("revset", vec!["(@ & ~@).."]),
        ("revset", vec!["present(nonexistent).."]),
        ("revset", vec![r#"present(nonexistent).. & author("a")"#]),
        ("revset", vec!["present(root()).."]),
        ("revset", vec!["present(root())::"]),
        ("revset", vec!["present(root_bm).."]),
        ("revset", vec!["present(root_bm)::"]),
        ("revset", vec![at_root_op_desc.as_str()]),
        ("revset", vec![at_root_op_range.as_str()]),
        ("revset", vec![at_root_op_range_filtered.as_str()]),
        ("revset", vec![at_root_op_latest.as_str()]),
        ("revset", vec!["latest(root() | neg_ts, 1)::"]),
        ("revset", vec!["latest(root() | neg_ts, 1).."]),
        (
            "revset",
            vec![r#"latest(root() | neg_ts, 1).. & author("a")"#],
        ),
        ("revset", vec!["latest(root() | heads(main | neg_ts), 1)::"]),
        ("revset", vec!["exactly(@, 0).."]),
        ("revset", vec!["heads(root() | (@ ~ all()))::"]),
        ("revset", vec!["heads(root() | @+)::"]),
        ("revset", vec!["latest(root() | @+, 1)::"]),
        ("revset", vec!["merge_point(root())"]),
        ("revset", vec!["merge_point(root() | main)"]),
        ("revset", vec!["(none()..root()).."]),
        ("revset", vec!["(none()::main).."]),
        ("revset", vec!["reachable(none(), main).."]),
        ("revset", vec![r#"root() ~ (author("a") ~ main)"#]),
        ("revset", vec![r#"root() & at_operation(@, author("a"))"#]),
        ("revset", vec!["root() & at_operation(@, all())"]),
        ("revset", vec!["root() & at_operation(@, ~main)"]),
        ("revset", vec!["~at_operation(@, ::main)"]),
        ("revset", vec!["~coalesce(::main, ::@)"]),
        ("revset", vec!["root()::mutable()"]),
        ("revset", vec!["root()::(trunk()::)"]),
        ("revset", vec!["::mutable()"]),
        ("revset", vec!["..mutable()"]),
        ("revset", vec!["ancestors(mutable(), 999999999)"]),
        ("revset", vec!["~(root() | ~root())"]),
        ("revset", vec!["all() ~ (root() | ~root())"]),
        // Post-`jj_lib::revset::optimize` `fold_heads_range` bypass shapes:
        ("revset", vec!["heads(root() & root()..)"]),
        ("revset", vec![r#"heads(@ & root().. & author("nobody"))"#]),
        ("revset", vec!["heads(main ~ ::root())"]),
        ("revset", vec!["::(main & root()..)"]),
        ("revset", vec!["::(main ~ ::root())"]),
        ("revset", vec![r#"heads(@ & tags("nonexistent")..)"#]),
        ("revset", vec!["heads(@ & present(nonexistent)..)"]),
        ("revset", vec!["heads(@ & root_bm..)"]),
        ("revset", vec!["heads(@ & none()..)"]),
        (
            "revset",
            vec![r#"heads(@ & root().. & tags("nonexistent")..)"#],
        ),
        ("revset", vec!["heads(trunk() & root()..)"]),
        (
            "revset",
            vec![r#"heads(root() & latest(tags("nonexistent") | root(), 1)..)"#],
        ),
        (
            "revset",
            vec![r#"trunk() | heads(root() & latest(tags("nonexistent") | root(), 1)..)"#],
        ),
        ("revset", vec![nested_connected_35.as_str()]),
        ("log", vec!["-n", "0"]),
        ("log", vec!["-n", "0", "-r", "all()"]),
        ("log", vec!["-n", "0", "f1.txt"]),
        ("log", vec!["-r", r#"all() & author("a")"#]),
        ("log", vec!["-r", r#"all() & author("a")"#, "f1.txt"]),
        ("log", vec!["-n", "10", "-r", "latest(all(), 5)"]),
        ("log", vec!["-n", "10", "-r", r#"all() & author("a")"#]),
        (
            "log",
            vec!["-n", "10", "-r", r#"tags("nonexistent").. & author("a")"#],
        ),
        (
            "log",
            vec!["-n", "10", "-r", r#"latest(tags("nonexistent").., 5)"#],
        ),
        (
            "log",
            vec!["-n", "10", "-r", r#"(tags("nonexistent")..@)::"#],
        ),
        (
            "log",
            vec!["-n", "10", "-r", r#"heads(root() | tags("nonexistent"))::"#],
        ),
        ("log", vec!["-n", "10", "-r", r#"root_bm.. & author("a")"#]),
        ("log", vec!["-n", "10", "-r", "latest(root_bm.., 5)"]),
        ("log", vec!["-n", "10", "-r", "heads(root_bm)::"]),
        ("log", vec!["-n", "10", "-r", "merge_point(heads(root_bm))"]),
        (
            "log",
            vec!["-n", "10", "-r", "ancestors(ancestors(@, 4096), 4096)::"],
        ),
        (
            "log",
            vec!["-n", "10", "-r", "parents(parents(@, 4095), 4095)::"],
        ),
        ("log", vec!["-n", "10", "-r", "ancestors(@, 4096)::"]),
        ("log", vec!["-n", "10", "-r", "ancestors(@, 10)::"]),
        (
            "log",
            vec!["-n", "10", "-r", "merge_point(ancestors(@, 4096))"],
        ),
        ("log", vec!["-n", "10", "-r", "root() & visible()"]),
        (
            "log",
            vec!["-n", "10", "-r", "coalesce(root(), all()) & visible()"],
        ),
        (
            "log",
            vec!["-n", "10", "-r", at_root_op_all_visible.as_str()],
        ),
        ("log", vec!["-n", "10", "-r", "root() ~ visible()"]),
        ("log", vec!["-n", "10", "-r", "root() & (main | ~@)"]),
        (
            "log",
            vec![
                "-n",
                "10",
                "-r",
                "parents(parents(visible_heads(), 4095), 4095)",
            ],
        ),
        ("log", vec!["-n", "10", "-r", "root()+::"]),
        (
            "log",
            vec!["-n", "10", "-r", "descendants(root(), 999999999)"],
        ),
        ("log", vec!["-n", "10", "-r", "(root() | @)::"]),
        ("log", vec!["-n", "10", "-r", "(::@)::"]),
        ("log", vec!["-n", "10", "-r", "immutable()::"]),
        (
            "log",
            vec!["-n", "10", "-r", "(root() | @)::visible_heads()"],
        ),
        ("log", vec!["-n", "10", "-r", "roots(::@)::"]),
        ("log", vec!["-n", "10", "-r", "heads(roots(::@))::"]),
        ("log", vec!["-n", "10", "-r", "latest(roots(::@), 1)::"]),
        ("log", vec!["-n", "10", "-r", "heads(root() | (@..))::"]),
        (
            "log",
            vec!["-n", "10", "-r", "heads(root() | parents(@, 999999999))::"],
        ),
        (
            "log",
            vec![
                "-n",
                "10",
                "-r",
                "0000000000000000000000000000000000000000::",
            ],
        ),
        ("log", vec!["-n", "10", "-r", r#"commit_id("00000000")::"#]),
        (
            "log",
            vec!["-n", "10", "-r", "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz::"],
        ),
        ("log", vec!["-n", "10", "-r", r#"change_id("zzzzzzzz")::"#]),
        ("log", vec!["-n", "10", "-r", "(root()::present(@))::"]),
        (
            "log",
            vec!["-n", "10", "-r", "reachable(present(@), ::@)::"],
        ),
        ("log", vec!["-n", "10", "-r", "(..@)::"]),
        ("log", vec!["-n", "10", "-r", "(root()..@)::"]),
        ("log", vec!["-n", "10", "-r", "(..@)::visible_heads()"]),
        ("log", vec!["-n", "10", "-r", "merge_point(..@)"]),
        ("log", vec!["-n", "10", "-r", r#"(..@):: & author("a")"#]),
        ("log", vec!["-n", "10", "-r", "latest((..@)::, 5)"]),
        (
            "log",
            vec!["-n", "10", "-r", "heads(root() | (@ ~ all()))::"],
        ),
        ("log", vec!["-n", "10", "-r", "heads(root() | @+)::"]),
        ("log", vec!["-n", "10", "-r", "latest(root() | @+, 1)::"]),
        ("log", vec!["-n", "10", "-r", "merge_point(root())"]),
        ("log", vec!["-n", "10", "-r", "merge_point(root() | main)"]),
        (
            "log",
            vec!["-n", "10", "-r", r#"root() ~ (author("a") ~ main)"#],
        ),
        (
            "log",
            vec!["-n", "10", "-r", r#"root() & at_operation(@, author("a"))"#],
        ),
        (
            "log",
            vec!["-n", "10", "-r", "root() & at_operation(@, all())"],
        ),
        (
            "log",
            vec!["-n", "10", "-r", "root() & at_operation(@, ~main)"],
        ),
        ("log", vec!["-n", "10", "-r", "root()::mutable()"]),
        ("log", vec!["-n", "10", "-r", "root()::(trunk()::)"]),
        ("log", vec!["-n", "10", "-r", "~(root() | ~root())"]),
        ("log", vec!["-n", "10", "-r", "all() ~ (root() | ~root())"]),
        ("log", vec!["-n", "10", "-r", nested_connected_35.as_str()]),
        ("log", vec!["-n", "10", "-r", at_root_op_desc.as_str()]),
        (
            "log",
            vec!["-n", "10", "-r", at_root_op_range_filtered.as_str()],
        ),
        (
            "log",
            vec!["-n", "10", "-r", "latest(root() | neg_ts, 1)::"],
        ),
        (
            "log",
            vec![
                "-n",
                "10",
                "-r",
                r#"latest(root() | neg_ts, 1).. & author("a")"#,
            ],
        ),
        (
            "log",
            vec!["-n", "10", "-r", r#"present(nonexistent).. & author("a")"#],
        ),
        ("log", vec!["-n", "10", "-r", "present(root())::"]),
        ("log", vec!["-n", "10", "-r", "heads(root() & root()..)"]),
        (
            "log",
            vec![
                "-n",
                "10",
                "-r",
                r#"heads(@ & root().. & author("nobody"))"#,
            ],
        ),
        ("log", vec!["-n", "10", "-r", "heads(main ~ ::root())"]),
        ("log", vec!["-n", "10", "-r", "::(main & root()..)"]),
        ("log", vec!["-n", "10", "-r", "::(main ~ ::root())"]),
        (
            "log",
            vec!["-n", "10", "-r", r#"heads(@ & tags("nonexistent")..)"#],
        ),
        (
            "log",
            vec!["-n", "10", "-r", "heads(@ & present(nonexistent)..)"],
        ),
        ("log", vec!["-n", "10", "-r", "heads(@ & root_bm..)"]),
        (
            "log",
            vec![
                "-n",
                "10",
                "-r",
                r#"heads(@ & root().. & tags("nonexistent")..)"#,
            ],
        ),
        ("log", vec!["-n", "10", "-r", "heads(trunk() & root()..)"]),
        (
            "log",
            vec![
                "-n",
                "10",
                "-r",
                r#"trunk() | heads(root() & latest(tags("nonexistent") | root(), 1)..)"#,
            ],
        ),
        // Non-foldable stream-subtraction bypass classes (F1): rejected under both strict `revset`
        // and streaming `Query(Log, -n 1)`.
        ("revset", vec!["~(..@)"]),
        ("revset", vec!["all() ~ ..@"]),
        ("revset", vec!["visible() & ~(..@)"]),
        ("revset", vec!["~first_ancestors(@)"]),
        ("revset", vec!["all() ~ first_ancestors(@)"]),
        ("revset", vec!["~ancestors(@, 999999999)"]),
        ("revset", vec![r#"~(::@ & description(""))"#]),
        ("revset", vec![r#"all() ~ (::@ & description(""))"#]),
        ("revset", vec![r#"~(::@ & ~files("nonexistent"))"#]),
        ("revset", vec!["~(root()::@)"]),
        (
            "revset",
            vec![r#"~(root() & (description("nope") | (root()::@)))"#],
        ),
        ("revset", vec!["~(root() & ::@)"]),
        ("revset", vec!["~(root() ~ ::@)"]),
        ("revset", vec![at_root_op_all_minus_anc_wc.as_str()]),
        ("revset", vec![at_root_op_all_and_not_anc_wc.as_str()]),
        ("revset", vec!["coalesce(root(), all()) ~ ::@"]),
        ("revset", vec!["coalesce(root(), all()) & ~::@"]),
        ("revset", vec![visible_and_not_at_cur_anc_wc.as_str()]),
        ("revset", vec!["visible() ~ (mutable() | @)"]),
        ("revset", vec!["~(main::)"]),
        ("revset", vec!["~ancestors(visible_heads(), 4096)"]),
        ("log", vec!["-n", "1", "-r", "~(..@)"]),
        ("log", vec!["-n", "1", "-r", "all() ~ ..@"]),
        ("log", vec!["-n", "1", "-r", "visible() & ~(..@)"]),
        ("log", vec!["-n", "1", "-r", "~first_ancestors(@)"]),
        ("log", vec!["-n", "1", "-r", "all() ~ first_ancestors(@)"]),
        ("log", vec!["-n", "1", "-r", "~ancestors(@, 999999999)"]),
        ("log", vec!["-n", "1", "-r", r#"~(::@ & description(""))"#]),
        (
            "log",
            vec!["-n", "1", "-r", r#"all() ~ (::@ & description(""))"#],
        ),
        (
            "log",
            vec!["-n", "1", "-r", r#"~(::@ & ~files("nonexistent"))"#],
        ),
        ("log", vec!["-n", "1", "-r", "~(root()::@)"]),
        (
            "log",
            vec![
                "-n",
                "1",
                "-r",
                r#"~(root() & (description("nope") | (root()::@)))"#,
            ],
        ),
        ("log", vec!["-n", "1", "-r", "~(root() & ::@)"]),
        ("log", vec!["-n", "1", "-r", "~(root() ~ ::@)"]),
        (
            "log",
            vec!["-n", "1", "-r", at_root_op_all_minus_anc_wc.as_str()],
        ),
        (
            "log",
            vec!["-n", "1", "-r", at_root_op_all_and_not_anc_wc.as_str()],
        ),
        (
            "log",
            vec!["-n", "1", "-r", "coalesce(root(), all()) ~ ::@"],
        ),
        (
            "log",
            vec!["-n", "1", "-r", "coalesce(root(), all()) & ~::@"],
        ),
        (
            "log",
            vec!["-n", "1", "-r", visible_and_not_at_cur_anc_wc.as_str()],
        ),
        ("log", vec!["-n", "1", "-r", "visible() ~ (mutable() | @)"]),
        ("log", vec!["-n", "1", "-r", "~(main::)"]),
        (
            "log",
            vec!["-n", "1", "-r", "~ancestors(visible_heads(), 4096)"],
        ),
        // `merge_point(...)` lowers over `visible_heads_or_referenced()`, so unbounded ancestor
        // walks over `merge_point(...)` are tainted like `Descendants` (`::merge_point(...)` fails
        // under strict mode; filtered/eager variants fail under both strict and streaming `log -n 1`).
        ("revset", vec!["::merge_point(main | @)"]),
        (
            "revset",
            vec![r#"::merge_point(main | @) & author("nobody")"#],
        ),
        (
            "revset",
            vec![r#"::merge_point(main | @) & diff_contains("x")"#],
        ),
        (
            "revset",
            vec![r#"heads(::merge_point(main | @) & author("nobody"))"#],
        ),
        ("revset", vec!["latest(::merge_point(main | @), 1)"]),
        (
            "revset",
            vec![r#"ancestors(merge_point(main | @), 999999999) & author("nobody")"#],
        ),
        (
            "log",
            vec![
                "-n",
                "1",
                "-r",
                r#"::merge_point(main | @) & author("nobody")"#,
            ],
        ),
        (
            "log",
            vec![
                "-n",
                "1",
                "-r",
                r#"::merge_point(main | @) & diff_contains("x")"#,
            ],
        ),
        (
            "log",
            vec![
                "-n",
                "1",
                "-r",
                r#"heads(::merge_point(main | @) & author("nobody"))"#,
            ],
        ),
        (
            "log",
            vec!["-n", "1", "-r", "latest(::merge_point(main | @), 1)"],
        ),
        (
            "log",
            vec![
                "-n",
                "1",
                "-r",
                r#"ancestors(merge_point(main | @), 999999999) & author("nobody")"#,
            ],
        ),
        // `DagRange` / `connected(...)` root-anchor and outer-walk regressions:
        ("revset", vec!["root()::visible_heads()"]),
        ("log", vec!["-n", "1", "-r", "root()::visible_heads()"]),
        ("revset", vec!["root()::merge_point(main | @)"]),
        (
            "log",
            vec!["-n", "1", "-r", "root()::merge_point(main | @)"],
        ),
        (
            "revset",
            vec!["connected(ancestors(visible_heads(), 4096))"],
        ),
        (
            "log",
            vec![
                "-n",
                "1",
                "-r",
                "connected(ancestors(visible_heads(), 4096))",
            ],
        ),
        ("revset", vec!["::connected(mutable())"]),
        (
            "revset",
            vec![r#"::connected(mutable()) & author("nobody")"#],
        ),
        (
            "log",
            vec![
                "-n",
                "1",
                "-r",
                r#"::connected(mutable()) & author("nobody")"#,
            ],
        ),
        ("revset", vec!["connected(mutable()).."]),
        ("log", vec!["-n", "1", "-r", "connected(mutable()).."]),
        // F1: `roots(...)` root-anchored `visible_heads()` walks and non-shallow subtraction:
        ("revset", vec!["roots(root() | visible_heads())"]),
        (
            "log",
            vec!["-n", "1", "-r", "roots(root() | visible_heads())"],
        ),
        ("revset", vec!["roots(root() | mutable())"]),
        ("log", vec!["-n", "1", "-r", "roots(root() | mutable())"]),
        ("revset", vec!["roots(root() | main::)"]),
        ("log", vec!["-n", "1", "-r", "roots(root() | main::)"]),
        ("revset", vec!["roots(root() | merge_point(main | @))"]),
        (
            "log",
            vec!["-n", "1", "-r", "roots(root() | merge_point(main | @))"],
        ),
        ("revset", vec!["roots(ancestors(visible_heads(), 4096))"]),
        (
            "log",
            vec!["-n", "1", "-r", "roots(ancestors(visible_heads(), 4096))"],
        ),
        ("revset", vec!["~roots(root() | @)"]),
        ("log", vec!["-n", "1", "-r", "~roots(root() | @)"]),
        ("revset", vec!["all() ~ roots(root() | @)"]),
        ("log", vec!["-n", "1", "-r", "all() ~ roots(root() | @)"]),
        ("revset", vec!["visible() & ~roots(root() | @)"]),
        (
            "log",
            vec!["-n", "1", "-r", "visible() & ~roots(root() | @)"],
        ),
        // F2: `fork_point(...)` root-anchored `visible_heads()` walks (including Stage 2/3):
        ("revset", vec!["fork_point(root() | visible_heads())"]),
        (
            "log",
            vec!["-n", "1", "-r", "fork_point(root() | visible_heads())"],
        ),
        ("revset", vec!["fork_point(root() | mutable())"]),
        (
            "log",
            vec!["-n", "1", "-r", "fork_point(root() | mutable())"],
        ),
        ("revset", vec!["fork_point(root() | main::)"]),
        ("log", vec!["-n", "1", "-r", "fork_point(root() | main::)"]),
        ("revset", vec!["fork_point(root() | merge_point(main | @))"]),
        (
            "log",
            vec![
                "-n",
                "1",
                "-r",
                "fork_point(root() | merge_point(main | @))",
            ],
        ),
        (
            "revset",
            vec!["fork_point(ancestors(visible_heads(), 4096))"],
        ),
        (
            "log",
            vec![
                "-n",
                "1",
                "-r",
                "fork_point(ancestors(visible_heads(), 4096))",
            ],
        ),
        // F3: non-shallow eager `roots` in streaming `Range`, `NotIn`, and `Difference`:
        ("revset", vec!["connected(mutable())..visible_heads()"]),
        (
            "log",
            vec!["-n", "1", "-r", "connected(mutable())..visible_heads()"],
        ),
        ("revset", vec!["(main::)..visible_heads()"]),
        ("log", vec!["-n", "1", "-r", "(main::)..visible_heads()"]),
        ("revset", vec!["merge_point(main | @)..visible_heads()"]),
        (
            "log",
            vec!["-n", "1", "-r", "merge_point(main | @)..visible_heads()"],
        ),
        (
            "revset",
            vec!["parents(visible_heads(), 4095)..visible_heads()"],
        ),
        (
            "log",
            vec![
                "-n",
                "1",
                "-r",
                "parents(visible_heads(), 4095)..visible_heads()",
            ],
        ),
        ("revset", vec![r#"(::@ & description("")).."#]),
        ("log", vec!["-n", "1", "-r", r#"(::@ & description("")).."#]),
        ("revset", vec![r#"(::@ & diff_contains("never")).."#]),
        (
            "log",
            vec!["-n", "1", "-r", r#"(::@ & diff_contains("never")).."#],
        ),
        ("revset", vec!["(root()::@).."]),
        ("log", vec!["-n", "1", "-r", "(root()::@).."]),
        ("log", vec!["-n", "1", "-r", "parents(@, 999999999).."]),
        ("log", vec!["-n", "1", "-r", "roots(::@).."]),
        ("log", vec!["-n", "1", "-r", "fork_point(root() | @).."]),
        ("revset", vec!["visible() ~ ::(root()::@)"]),
        ("log", vec!["-n", "1", "-r", "visible() ~ ::(root()::@)"]),
        ("revset", vec![r#"all() ~ ::(::@ & description(""))"#]),
        (
            "log",
            vec!["-n", "1", "-r", r#"all() ~ ::(::@ & description(""))"#],
        ),
        ("revset", vec!["(root()::@)..visible_heads()"]),
        ("log", vec!["-n", "1", "-r", "(root()::@)..visible_heads()"]),
        // F4: `heads(...)` is never a shallow stream-subtrahend:
        ("revset", vec!["~heads(main | @)"]),
        ("log", vec!["-n", "1", "-r", "~heads(main | @)"]),
        ("revset", vec!["all() ~ heads(main | @)"]),
        ("log", vec!["-n", "1", "-r", "all() ~ heads(main | @)"]),
        ("revset", vec!["visible() & ~heads(main | @)"]),
        ("log", vec!["-n", "1", "-r", "visible() & ~heads(main | @)"]),
        // `heads(...)` root-anchored `visible_heads()` walks (including Stage 2/3 `min_gen`):
        ("revset", vec!["heads(root() | visible_heads())"]),
        (
            "log",
            vec!["-n", "1", "-r", "heads(root() | visible_heads())"],
        ),
        ("revset", vec!["heads(root() | mutable())"]),
        ("log", vec!["-n", "1", "-r", "heads(root() | mutable())"]),
        ("revset", vec!["heads(root() | main::)"]),
        ("log", vec!["-n", "1", "-r", "heads(root() | main::)"]),
        ("revset", vec!["heads(root() | merge_point(main | @))"]),
        (
            "log",
            vec!["-n", "1", "-r", "heads(root() | merge_point(main | @))"],
        ),
        ("revset", vec!["heads(ancestors(visible_heads(), 4096))"]),
        (
            "log",
            vec!["-n", "1", "-r", "heads(ancestors(visible_heads(), 4096))"],
        ),
        ("revset", vec!["heads(root() | visible_heads())::"]),
        (
            "log",
            vec!["-n", "1", "-r", "heads(root() | visible_heads())::"],
        ),
        ("revset", vec!["heads(root() | visible_heads()).."]),
        (
            "log",
            vec!["-n", "1", "-r", "heads(root() | visible_heads()).."],
        ),
        // Empty-generation and zero-count root-anchor and stream-subtraction bypasses:
        ("revset", vec!["descendants(root(), 0)"]),
        ("log", vec!["-n", "1", "-r", "descendants(root(), 0)"]),
        (
            "revset",
            vec![r#"~exactly(::@ & diff_contains("never"), 0)"#],
        ),
        (
            "log",
            vec![
                "-n",
                "1",
                "-r",
                r#"~exactly(::@ & diff_contains("never"), 0)"#,
            ],
        ),
        (
            "revset",
            vec![r#"exactly(::@ & diff_contains("never"), 0).."#],
        ),
        (
            "log",
            vec![
                "-n",
                "1",
                "-r",
                r#"exactly(::@ & diff_contains("never"), 0).."#,
            ],
        ),
        ("revset", vec!["~ancestors(..@, 0)"]),
        ("log", vec!["-n", "1", "-r", "~ancestors(..@, 0)"]),
        ("revset", vec!["ancestors(..@, 0).."]),
        ("log", vec!["-n", "1", "-r", "ancestors(..@, 0).."]),
        ("revset", vec!["~descendants(root()::@, 0)"]),
        ("log", vec!["-n", "1", "-r", "~descendants(root()::@, 0)"]),
        ("revset", vec!["~descendants(@, 0)"]),
        ("log", vec!["-n", "1", "-r", "~descendants(@, 0)"]),
        ("revset", vec!["descendants(@, 0).."]),
        ("log", vec!["-n", "1", "-r", "descendants(@, 0).."]),
        ("revset", vec!["~latest(root()::@, 0)"]),
        ("log", vec!["-n", "1", "-r", "~latest(root()::@, 0)"]),
        ("revset", vec!["latest(root()::@, 0).."]),
        ("log", vec!["-n", "1", "-r", "latest(root()::@, 0).."]),
        ("revset", vec!["~exactly(none(), 0)"]),
    ] {
        let err = query_with(&strict_svc, &ws_id, cmd, args.clone())
            .await
            .expect_err(&format!("expected strict policy to reject {cmd} {args:?}"));
        assert_eq!(err.code(), Code::ResourceExhausted, "{cmd} {args:?}: {err}");
        assert!(
            err.message().contains("unbounded revset scan") && err.message().contains("mutable()"),
            "expected actionable policy hint for {cmd} {args:?}, got: {}",
            err.message()
        );
    }

    // Shallow 1-commit repo regression: `@` is at generation 1, so `@-` IS `root()` and
    // `@-::` must be rejected by post-resolution generation validation.
    let shallow_repo = unique("scan-shallow-repo");
    store
        .register_repo_in_project(&shallow_repo, Some(&proj), None)
        .await
        .unwrap();
    let shallow_ws_id = strict_svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: proj.clone(),
            repo_id: shallow_repo,
            name: "main".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;
    let shallow_err = query_with(&strict_svc, &shallow_ws_id, "revset", vec!["@-::"])
        .await
        .expect_err("@-:: on a 1-commit repo reaches root() and must be rejected");
    assert_eq!(shallow_err.code(), Code::ResourceExhausted);
    strict_svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: shallow_ws_id.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::BookmarkSet(BookmarkSetAction {
                name: "main".into(),
                revision: "@".into(),
                allow_backwards: false,
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap();
    for (cmd, args) in [
        ("revset", vec!["heads(@ ~ ::(main-))"]),
        ("log", vec!["-n", "10", "-r", "heads(@ ~ ::(main-))"]),
        ("revset", vec!["heads(@ ~ ::(@-))"]),
        ("revset", vec!["@-::visible_heads()"]),
        ("log", vec!["-n", "10", "-r", "@-::visible_heads()"]),
        ("revset", vec!["descendants(@-, 0)"]),
        ("log", vec!["-n", "1", "-r", "descendants(@-, 0)"]),
    ] {
        let err = query_with(&strict_svc, &shallow_ws_id, cmd, args.clone())
            .await
            .expect_err(&format!(
                "1-commit repo must reject optimizer-folded {cmd} {args:?}"
            ));
        assert_eq!(err.code(), Code::ResourceExhausted, "{cmd} {args:?}: {err}");
    }

    // Memoization regression: 35-level nested `connected(...)` builds a DAG of shared `Arc`
    // subtrees (2^35 paths without memoization) and must be rejected in O(|V|) (< 10ms).
    let mut deep_connected = RevsetExpression::all();
    for _ in 0..35 {
        deep_connected = deep_connected.connected();
    }
    let start = Instant::now();
    let deep_err = validate_user_revset_bounded(
        &deep_connected,
        RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: true,
        },
    )
    .expect_err("35-level nested connected(all()) must be rejected");
    let elapsed = start.elapsed();
    assert_eq!(deep_err.code(), Code::ResourceExhausted);
    assert!(
        elapsed < Duration::from_millis(10),
        "memoized 35-level connected(...) validation should finish in < 10ms, took {elapsed:?}"
    );

    // Direct `Commits(ids)` root/empty classification regression: explicit root commit ID acts as
    // a root anchor (not a non-root stop), and an empty commit list has neither flag set.
    let root_commit_id =
        jj_lib::backend::CommitId::from_bytes(&jj_server_common::ROOT_COMMIT_ID_BYTES);
    let root_commits_desc = RevsetExpression::commits(vec![root_commit_id.clone()]).descendants();
    assert_eq!(
        validate_user_revset_bounded(
            &root_commits_desc,
            RevsetScanPolicy {
                reject_unbounded_scans: true,
                allow_streaming_unbounded: true,
            },
        )
        .expect_err("Commits([root]):: must be rejected as root-anchored")
        .code(),
        Code::ResourceExhausted
    );
    let empty_commits_range =
        RevsetExpression::commits(vec![]).range(&RevsetExpression::visible_heads());
    assert_eq!(
        validate_user_revset_bounded(
            &empty_commits_range,
            RevsetScanPolicy {
                reject_unbounded_scans: true,
                allow_streaming_unbounded: false,
            },
        )
        .expect_err("Commits([])..visible_heads() must be rejected")
        .code(),
        Code::ResourceExhausted
    );

    // Post-resolution validation on `ResolvedRevsetExpression`: `Descendants`, `DagRange` to
    // `VisibleHeads`, `MergePoint`, and `Range` to `VisibleHeads` rooted at `ROOT_COMMIT_ID` or
    // `None` are rejected, while `Range` bounded above by a concrete commit (such as `..@`) stays
    // allowed.
    let non_root_commit_id = jj_lib::backend::CommitId::from_bytes(&[0x11; 20]);
    let strict_policy = RevsetScanPolicy {
        reject_unbounded_scans: true,
        allow_streaming_unbounded: false,
    };
    let resolved_root = jj_lib::revset::ResolvedRevsetExpression::commits(vec![root_commit_id]);
    let resolved_non_root =
        jj_lib::revset::ResolvedRevsetExpression::commits(vec![non_root_commit_id]);
    for resolved_reject in [
        resolved_root.descendants(),
        resolved_root
            .union(&resolved_non_root)
            .dag_range_to(&jj_lib::revset::ResolvedRevsetExpression::visible_heads()),
        resolved_root.merge_point(),
        jj_lib::revset::ResolvedRevsetExpression::none()
            .range(&jj_lib::revset::ResolvedRevsetExpression::visible_heads()),
    ] {
        assert_eq!(
            validate_resolved_revset_bounded(
                &resolved_reject,
                strict_policy,
                None,
                None,
                None,
                false,
            )
            .expect_err("resolved unbounded/root-anchored expression must be rejected")
            .code(),
            Code::ResourceExhausted
        );
    }
    let resolved_range_from_root = resolved_root.range(&resolved_non_root);
    validate_resolved_revset_bounded(
        &resolved_range_from_root,
        strict_policy,
        None,
        None,
        None,
        false,
    )
    .expect("resolved Range rooted at ROOT_COMMIT_ID (such as ..@) must stay allowed");

    // 4) Strict service allows bounded expressions and capped streaming `log` (including bare
    //    `log` and `log <path>`).
    for (cmd, args) in [
        ("revset", vec!["::@"]),
        ("revset", vec!["..@"]),
        ("revset", vec![r#"tags("nonexistent")..@"#]),
        ("revset", vec!["::main"]),
        ("revset", vec!["present(@)"]),
        ("revset", vec!["::@ & empty() ~ main"]),
        ("revset", vec!["mutable()"]),
        ("revset", vec!["immutable()"]),
        ("revset", vec!["builtin_log()"]),
        ("revset", vec!["trunk()"]),
        ("revset", vec!["trunk()..@"]),
        ("revset", vec!["trunk()::"]),
        ("revset", vec!["(@-)+"]),
        ("revset", vec!["main-::"]),
        ("revset", vec!["fork_point(trunk() | @)"]),
        ("revset", vec!["fork_point(trunk() | @)..@"]),
        ("revset", vec!["fork_point(main | @)"]),
        ("revset", vec!["fork_point(visible_heads())"]),
        ("revset", vec!["fork_point(mutable())"]),
        ("revset", vec!["fork_point(root() | @)"]),
        ("revset", vec!["roots(mutable())"]),
        ("revset", vec!["roots(main..)"]),
        ("revset", vec!["roots(main::)"]),
        ("revset", vec!["roots(::@)"]),
        ("revset", vec!["roots(root() | @)"]),
        ("revset", vec!["::@ & ~roots(root() | @)"]),
        ("revset", vec!["heads(::@)"]),
        ("revset", vec!["heads(main | @)"]),
        ("revset", vec!["heads(root() | @)"]),
        ("revset", vec!["heads(immutable())"]),
        ("revset", vec!["heads(visible_heads())"]),
        ("revset", vec!["heads(mutable())"]),
        ("revset", vec!["::@ & ~heads(main | @)"]),
        ("revset", vec!["::(mutable() & ::@)"]),
        ("revset", vec!["heads(::@)::"]),
        ("revset", vec!["heads(::@).."]),
        ("revset", vec!["descendants(@, 0)"]),
        ("revset", vec!["heads(::@ & ~main & ~empty())"]),
        ("revset", vec!["::(::@ & ~main)"]),
        ("revset", vec!["heads(main.. & ~@ & ~empty())"]),
        ("revset", vec!["heads(main.. & @)"]),
        ("revset", vec!["heads(root()..@)"]),
        ("revset", vec!["::(root()..@)"]),
        ("revset", vec!["coalesce(none(), main)"]),
        ("revset", vec!["::coalesce(none(), main)"]),
        ("revset", vec!["merge_point(trunk() | @)"]),
        ("revset", vec!["merge_point(main | @)"]),
        ("revset", vec!["ancestors(merge_point(main | @), 10)"]),
        ("revset", vec!["trunk()..merge_point(main | @)"]),
        ("revset", vec!["connected(mutable())"]),
        ("revset", vec![r#"connected(main.. & author("Test"))"#]),
        ("revset", vec!["connected(merge_point(main | @))"]),
        ("revset", vec!["connected(main::)"]),
        ("revset", vec!["merge_point(main | @)::visible_heads()"]),
        ("revset", vec!["mutable()::visible_heads()"]),
        ("revset", vec!["ancestors(visible_heads(), 2)"]),
        ("revset", vec!["::@ & ~main"]),
        ("revset", vec!["::@ & .."]),
        ("revset", vec!["::@ & ~first_ancestors(@)"]),
        ("revset", vec!["::@ & all()"]),
        ("revset", vec!["~::main"]),
        ("revset", vec!["main--..main & ~empty()"]),
        ("revset", vec!["ancestors(main, 2) & ~empty()"]),
        ("revset", vec!["latest(root() | main, 1).."]),
        ("revset", vec!["latest(root() | main, 1)::"]),
        ("revset", vec![main_commit_range.as_str()]),
        ("revset", vec![main_change_range.as_str()]),
        ("revset", vec!["present(main).."]),
        ("revset", vec!["present(main)::"]),
        ("revset", vec![at_root_op_only.as_str()]),
        ("revset", vec![at_current_op_range.as_str()]),
        ("revset", vec![at_current_op_main_range.as_str()]),
        ("log", vec!["-n", "10", "-r", "all()"]),
        ("log", vec!["-n", "10", "-r", "visible()"]),
        ("log", vec!["-n", "10", "-r", ".."]),
        ("log", vec!["-n", "10", "-r", "root().."]),
        ("log", vec!["-n", "1", "-r", "none().."]),
        ("log", vec!["-n", "1", "-r", r#"tags("nonexistent").."#]),
        ("log", vec!["-n", "1", "-r", "root_bm.."]),
        ("log", vec!["-n", "10", "-r", "~@"]),
        ("log", vec!["-n", "10", "-r", "~main"]),
        ("log", vec!["-n", "10", "-r", "all() ~ @"]),
        ("log", vec!["-n", "10", "-r", "visible() & ~@"]),
        ("log", vec!["-n", "10", "-r", "~@ & ~main"]),
        ("log", vec!["-n", "10", "-r", "all() & visible()"]),
        ("log", vec!["-n", "10", "-r", "visible() & ~::main"]),
        ("log", vec!["-n", "10", "-r", "visible() ~ ::main"]),
        ("log", vec!["-n", "1", "-r", "visible() ~ ::trunk()"]),
        ("log", vec!["-n", "1", "-r", "visible() ~ immutable()"]),
        ("log", vec!["-n", "10", "-r", "~::main"]),
        ("log", vec!["-n", "10", "-r", "heads(::@)::"]),
        ("log", vec!["-n", "10", "-r", "heads(::@).."]),
        ("log", vec!["-n", "10", "-r", "::@ & .."]),
        ("log", vec!["-n", "10", "-r", "::@ & ~first_ancestors(@)"]),
        ("log", vec!["-n", "10", "-r", "present(all())"]),
        ("log", vec!["-n", "1", "-r", "::merge_point(main | @)"]),
        ("log", vec!["-n", "10", "-r", "connected(mutable())"]),
        (
            "log",
            vec!["-n", "10", "-r", r#"connected(main.. & author("Test"))"#],
        ),
        (
            "log",
            vec!["-n", "10", "-r", "connected(merge_point(main | @))"],
        ),
        ("log", vec!["-n", "10", "-r", "connected(main::)"]),
        (
            "log",
            vec!["-n", "10", "-r", "merge_point(main | @)::visible_heads()"],
        ),
        ("log", vec!["-n", "10", "-r", "mutable()::visible_heads()"]),
        ("log", vec!["-n", "1", "-r", "~exactly(none(), 0)"]),
        ("log", vec!["-n", "10"]),
        ("log", vec![]),
        ("log", vec!["-r", "all()"]),
        ("log", vec!["f1.txt"]),
        ("log", vec!["-n", "10", "f1.txt"]),
        ("log", vec!["-n", "10", "-r", "all()", "f1.txt"]),
        ("log", vec!["-n", "0", "-r", "@"]),
    ] {
        let resp = query_with(&strict_svc, &ws_id, cmd, args.clone())
            .await
            .unwrap_or_else(|e| panic!("expected strict policy to allow {cmd} {args:?}, got {e}"))
            .into_inner();
        assert_eq!(resp.exit_code, 0, "{cmd} {args:?}");
    }

    // 4b) Shortest-path merge-commit generation, `fork_point` root reachability, and exact 6-bit
    //     subtree-scoped `trunk()` regressions on both local-only and `origin/main` repos.
    // Merge `m` has parents `[main (c3, gen 3), main-- (c1, gen 1 -> root)]`: `m.generation` is 4
    // and neither parent is `root()`, but `m--` reaches `root()` in 2 steps.
    let merge_m_id = strict_svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_id.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::New(NewAction {
                parent_revisions: vec!["main".into(), "main--".into()],
                message: "merge c3 and c1".into(),
                no_edit: true,
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;
    let orphan_id = strict_svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_id.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::New(NewAction {
                parent_revisions: vec!["root()".into()],
                message: "orphan root child".into(),
                no_edit: true,
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;
    strict_svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_id.clone(),
            min_seq: 0,
            actions: vec![
                act(action::Action::BookmarkSet(BookmarkSetAction {
                    name: "m".into(),
                    revision: merge_m_id,
                    allow_backwards: false,
                })),
                act(action::Action::BookmarkSet(BookmarkSetAction {
                    name: "orphan".into(),
                    revision: orphan_id,
                    allow_backwards: false,
                })),
            ],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap();

    for (cmd, args) in [
        ("revset", vec!["m--::"]),
        ("revset", vec![r#"m--:: & author("nobody")"#]),
        ("revset", vec!["merge_point(m--)"]),
        ("log", vec!["-n", "10", "-r", "m--::"]),
        ("revset", vec!["fork_point(main | orphan)::"]),
        ("revset", vec!["merge_point(fork_point(main | orphan))"]),
        ("log", vec!["-n", "10", "-r", "fork_point(main | orphan)::"]),
        (
            "log",
            vec!["-n", "10", "-r", "merge_point(fork_point(main | orphan))"],
        ),
        (
            "revset",
            vec![r#"latest(remote_bookmarks(exact:"trunk", exact:"upstream") | root(), 1)::"#],
        ),
        (
            "revset",
            vec![r#"trunk() | latest(tags("nonexistent") | root(), 1).. & author("a")"#],
        ),
        (
            "log",
            vec![
                "-n",
                "10",
                "-r",
                r#"trunk() | latest(tags("nonexistent") | root(), 1).. & author("a")"#,
            ],
        ),
    ] {
        let err = query_with(&strict_svc, &ws_id, cmd, args.clone())
            .await
            .expect_err(&format!(
                "expected strict policy on local-only repo to reject {cmd} {args:?}"
            ));
        assert_eq!(err.code(), Code::ResourceExhausted, "{cmd} {args:?}: {err}");
    }
    for (cmd, args) in [
        ("revset", vec!["m-::"]),
        ("revset", vec!["(@-)+"]),
        ("revset", vec!["main-::"]),
        ("revset", vec!["fork_point(trunk() | @)"]),
        ("revset", vec!["fork_point(trunk() | @)..@"]),
        ("revset", vec!["trunk()"]),
        ("revset", vec!["trunk()::"]),
        ("revset", vec!["mutable()"]),
        ("revset", vec!["connected(mutable())"]),
        ("revset", vec!["connected(merge_point(trunk() | @))"]),
        ("revset", vec!["immutable()"]),
        ("revset", vec!["builtin_log()"]),
    ] {
        let resp = query_with(&strict_svc, &ws_id, cmd, args.clone())
            .await
            .unwrap_or_else(|e| {
                panic!("expected strict policy on local-only repo to allow {cmd} {args:?}, got {e}")
            })
            .into_inner();
        assert_eq!(resp.exit_code, 0, "{cmd} {args:?}");
    }

    // Repo with an `origin/main` remote bookmark: partial remote-bookmark `latest(... | root(), 1)`
    // and sibling `latest(tags("nonexistent") | root(), 1)..` next to `trunk()` must still be
    // rejected while built-in `trunk()`, `trunk()::`, `mutable()`, `immutable()`, `builtin_log()`
    // stay allowed.
    let origin_repo = unique("scan-origin-repo");
    store
        .register_repo_in_project(&origin_repo, Some(&proj), None)
        .await
        .unwrap();
    let origin_ws_id = strict_svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: proj.clone(),
            repo_id: origin_repo.clone(),
            name: "main".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;
    let origin_main_commit_hex = strict_svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: origin_ws_id.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "origin main commit".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file("origin.txt", "origin\n", 1)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;
    let origin_ctx = RepoContext::for_test(
        store.clone(),
        proj.clone(),
        origin_repo,
        None,
        Arc::new(super::engine::RepoCache::new(0)),
        crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        ServerMetrics::new(),
    );
    let (origin_root_op_hex, origin_current_op_hex) = run_jj_blocking(move || async move {
        use jj_lib::object_id::ObjectId as _;

        let loaded = origin_ctx.load_at_single_head().await?;
        let root_op_hex = loaded.op_store().root_operation_id().hex();
        let mut tx = loaded.start_transaction();
        let origin_main_id =
            jj_lib::backend::CommitId::from_bytes(&hex::decode(&origin_main_commit_hex).unwrap());
        tx.repo_mut().set_remote_bookmark(
            jj_lib::ref_name::RemoteRefSymbol {
                name: jj_lib::ref_name::RefName::new("main"),
                remote: jj_lib::ref_name::RemoteName::new("origin"),
            },
            jj_lib::op_store::RemoteRef {
                target: jj_lib::op_store::RefTarget::normal(origin_main_id),
                state: jj_lib::op_store::RemoteRefState::Tracked,
            },
        );
        let updated = tx
            .commit("seed origin/main")
            .await
            .map_err(|e| tonic::Status::internal(e.to_string()))?;
        Ok((root_op_hex, updated.op_id().hex()))
    })
    .await
    .unwrap();

    let origin_at_root_trunk_desc = format!("at_operation({origin_root_op_hex}, trunk())::");
    let origin_at_root_trunk_range_filtered =
        format!(r#"at_operation({origin_root_op_hex}, trunk()).. & author("a")"#);
    let origin_at_root_trunk_merge_point =
        format!("merge_point(at_operation({origin_root_op_hex}, trunk()))");
    let origin_at_root_immutable_heads_desc =
        format!("at_operation({origin_root_op_hex}, immutable_heads())::");
    let origin_at_root_trunk_heads_bypass =
        format!("heads(@ & at_operation({origin_root_op_hex}, trunk())..)");
    let origin_at_root_trunk_only = format!("at_operation({origin_root_op_hex}, trunk())");
    let origin_at_current_trunk_desc = format!("at_operation({origin_current_op_hex}, trunk())::");
    for (cmd, args) in [
        (
            "revset",
            vec![r#"latest(remote_bookmarks(exact:"trunk", exact:"upstream") | root(), 1)::"#],
        ),
        (
            "log",
            vec![
                "-n",
                "10",
                "-r",
                r#"latest(remote_bookmarks(exact:"trunk", exact:"upstream") | root(), 1)::"#,
            ],
        ),
        (
            "revset",
            vec![
                r#"latest(remote_bookmarks(exact:"trunk", exact:"upstream") | root(), 1).. & author("a")"#,
            ],
        ),
        (
            "revset",
            vec![r#"trunk() | latest(tags("nonexistent") | root(), 1).. & author("a")"#],
        ),
        (
            "log",
            vec![
                "-n",
                "10",
                "-r",
                r#"trunk() | latest(tags("nonexistent") | root(), 1).. & author("a")"#,
            ],
        ),
        ("revset", vec![origin_at_root_trunk_desc.as_str()]),
        (
            "log",
            vec!["-n", "10", "-r", origin_at_root_trunk_desc.as_str()],
        ),
        ("revset", vec![origin_at_root_trunk_range_filtered.as_str()]),
        (
            "log",
            vec![
                "-n",
                "10",
                "-r",
                origin_at_root_trunk_range_filtered.as_str(),
            ],
        ),
        ("revset", vec![origin_at_root_trunk_merge_point.as_str()]),
        (
            "log",
            vec!["-n", "10", "-r", origin_at_root_trunk_merge_point.as_str()],
        ),
        ("revset", vec![origin_at_root_immutable_heads_desc.as_str()]),
        (
            "log",
            vec![
                "-n",
                "10",
                "-r",
                origin_at_root_immutable_heads_desc.as_str(),
            ],
        ),
        ("revset", vec!["heads(trunk() & root()..)"]),
        ("revset", vec![origin_at_root_trunk_heads_bypass.as_str()]),
        (
            "log",
            vec!["-n", "10", "-r", origin_at_root_trunk_heads_bypass.as_str()],
        ),
    ] {
        let err = query_with(&strict_svc, &origin_ws_id, cmd, args.clone())
            .await
            .expect_err(&format!(
                "expected strict policy on origin/main repo to reject {cmd} {args:?}"
            ));
        assert_eq!(err.code(), Code::ResourceExhausted, "{cmd} {args:?}: {err}");
    }
    for (cmd, args) in [
        ("revset", vec!["trunk()"]),
        ("revset", vec!["trunk()..@"]),
        ("revset", vec!["trunk()::"]),
        ("revset", vec!["merge_point(trunk() | @)"]),
        ("revset", vec!["ancestors(merge_point(trunk() | @), 10)"]),
        ("revset", vec!["trunk()..merge_point(trunk() | @)"]),
        ("revset", vec!["mutable()"]),
        ("revset", vec!["connected(mutable())"]),
        ("revset", vec!["connected(merge_point(trunk() | @))"]),
        ("revset", vec!["immutable()"]),
        ("revset", vec!["builtin_log()"]),
        ("revset", vec![origin_at_root_trunk_only.as_str()]),
        ("revset", vec![origin_at_current_trunk_desc.as_str()]),
        ("log", vec!["-n", "1", "-r", "visible() ~ ::trunk()"]),
        ("log", vec!["-n", "1", "-r", "visible() ~ immutable()"]),
    ] {
        let resp = query_with(&strict_svc, &origin_ws_id, cmd, args.clone())
            .await
            .unwrap_or_else(|e| {
                panic!(
                    "expected strict policy on origin/main repo to allow {cmd} {args:?}, got {e}"
                )
            })
            .into_inner();
        assert_eq!(resp.exit_code, 0, "{cmd} {args:?}");
    }

    // Repo whose `origin/main` points to a pre-1970 commit (`committer_timestamp_millis < 0`):
    // `trunk()` evaluates to `root()`, so `trunk()::` and `trunk().. & author("a")` must fail
    // closed instead of applying the local-only `trunk()` fallback exemption.
    let pre_epoch_origin_repo = unique("scan-pre-epoch-origin-repo");
    store
        .register_repo_in_project(&pre_epoch_origin_repo, Some(&proj), None)
        .await
        .unwrap();
    let pre_epoch_origin_ws_id = strict_svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: proj.clone(),
            repo_id: pre_epoch_origin_repo.clone(),
            name: "main".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;
    let pre_epoch_origin_ctx = RepoContext::for_test(
        store.clone(),
        proj.clone(),
        pre_epoch_origin_repo,
        None,
        Arc::new(super::engine::RepoCache::new(0)),
        crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        ServerMetrics::new(),
    );
    let (pre_epoch_root_op_hex, pre_epoch_current_op_hex) = run_jj_blocking(move || async move {
        use jj_lib::object_id::ObjectId as _;

        let loaded = pre_epoch_origin_ctx.load_at_single_head().await?;
        let root_op_hex = loaded.op_store().root_operation_id().hex();
        let empty_tree = jj_lib::merged_tree::MergedTree::resolved(
            loaded.store().clone(),
            loaded.store().empty_tree_id().clone(),
        );
        let root_id =
            jj_lib::backend::CommitId::from_bytes(&jj_server_common::ROOT_COMMIT_ID_BYTES);
        let pre_epoch_sig = jj_lib::backend::Signature {
            name: "Test".into(),
            email: "test@example.com".into(),
            timestamp: jj_lib::backend::Timestamp {
                timestamp: jj_lib::backend::MillisSinceEpoch(-1_000),
                tz_offset: 0,
            },
        };
        let mut tx = loaded.start_transaction();
        let pre_epoch_main = tx
            .repo_mut()
            .new_commit(vec![root_id], empty_tree)
            .set_description("pre-1970 origin/main")
            .set_author(pre_epoch_sig.clone())
            .set_committer(pre_epoch_sig)
            .write()
            .await
            .map_err(|e| tonic::Status::internal(e.to_string()))?;
        tx.repo_mut().set_remote_bookmark(
            jj_lib::ref_name::RemoteRefSymbol {
                name: jj_lib::ref_name::RefName::new("main"),
                remote: jj_lib::ref_name::RemoteName::new("origin"),
            },
            jj_lib::op_store::RemoteRef {
                target: jj_lib::op_store::RefTarget::normal(pre_epoch_main.id().clone()),
                state: jj_lib::op_store::RemoteRefState::Tracked,
            },
        );
        let updated = tx
            .commit("seed pre-1970 origin/main")
            .await
            .map_err(|e| tonic::Status::internal(e.to_string()))?;
        Ok((root_op_hex, updated.op_id().hex()))
    })
    .await
    .unwrap();
    let pre_epoch_at_root_trunk_desc = format!("at_operation({pre_epoch_root_op_hex}, trunk())::");
    let pre_epoch_at_root_trunk_range_filtered =
        format!(r#"at_operation({pre_epoch_root_op_hex}, trunk()).. & author("a")"#);
    let pre_epoch_at_root_trunk_merge_point =
        format!("merge_point(at_operation({pre_epoch_root_op_hex}, trunk()))");
    let pre_epoch_at_root_immutable_heads_desc =
        format!("at_operation({pre_epoch_root_op_hex}, immutable_heads())::");
    let pre_epoch_at_current_trunk_desc =
        format!("at_operation({pre_epoch_current_op_hex}, trunk())::");
    let pre_epoch_at_root_trunk_only = format!("at_operation({pre_epoch_root_op_hex}, trunk())");
    for (cmd, args) in [
        ("revset", vec!["trunk()::"]),
        ("revset", vec![r#"trunk().. & author("a")"#]),
        ("log", vec!["-n", "10", "-r", "trunk()::"]),
        ("log", vec!["-n", "10", "-r", r#"trunk().. & author("a")"#]),
        ("revset", vec![pre_epoch_at_root_trunk_desc.as_str()]),
        (
            "log",
            vec!["-n", "10", "-r", pre_epoch_at_root_trunk_desc.as_str()],
        ),
        (
            "revset",
            vec![pre_epoch_at_root_trunk_range_filtered.as_str()],
        ),
        (
            "log",
            vec![
                "-n",
                "10",
                "-r",
                pre_epoch_at_root_trunk_range_filtered.as_str(),
            ],
        ),
        ("revset", vec![pre_epoch_at_root_trunk_merge_point.as_str()]),
        (
            "log",
            vec![
                "-n",
                "10",
                "-r",
                pre_epoch_at_root_trunk_merge_point.as_str(),
            ],
        ),
        (
            "revset",
            vec![pre_epoch_at_root_immutable_heads_desc.as_str()],
        ),
        (
            "log",
            vec![
                "-n",
                "10",
                "-r",
                pre_epoch_at_root_immutable_heads_desc.as_str(),
            ],
        ),
        ("revset", vec![pre_epoch_at_current_trunk_desc.as_str()]),
        ("revset", vec!["heads(@ & trunk()..)"]),
        ("log", vec!["-n", "10", "-r", "heads(@ & trunk()..)"]),
    ] {
        let err = query_with(&strict_svc, &pre_epoch_origin_ws_id, cmd, args.clone())
            .await
            .expect_err(&format!(
                "expected strict policy on pre-1970 origin/main repo to reject {cmd} {args:?}"
            ));
        assert_eq!(err.code(), Code::ResourceExhausted, "{cmd} {args:?}: {err}");
    }
    for (cmd, args) in [
        ("revset", vec![pre_epoch_at_root_trunk_only.as_str()]),
        ("revset", vec!["trunk()..@"]),
    ] {
        let resp = query_with(&strict_svc, &pre_epoch_origin_ws_id, cmd, args.clone())
            .await
            .unwrap_or_else(|e| {
                panic!(
                    "expected strict policy on pre-1970 origin/main repo to allow {cmd} {args:?}, got {e}"
                )
            })
            .into_inner();
        assert_eq!(resp.exit_code, 0, "{cmd} {args:?}");
    }

    // 5) Internal jj_lib calls inside RunActions (`new`, `rebase`, `squash`) keep working cleanly.
    strict_svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_id.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::New(NewAction {
                parent_revisions: vec!["main".into()],
                message: "branch a".into(),
                no_edit: false,
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap();
    strict_svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_id.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::New(NewAction {
                parent_revisions: vec!["@".into()],
                message: "branch b".into(),
                no_edit: false,
            }))],
            inline_changes: vec![file("branch_a.txt", "a\n", seq)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap();
    seq += 1;
    strict_svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_id.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Rebase(RebaseAction {
                sources: vec!["@-".into()],
                revisions: vec![],
                destinations: vec!["main-".into()],
                insert_after: vec![],
                insert_before: vec![],
                skip_emptied: false,
            }))],
            inline_changes: vec![file("branch_b.txt", "b\n", seq)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap();
    strict_svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_id.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Squash(SquashAction {
                sources: vec!["@".into()],
                destination: "@-".into(),
                message: "squashed branch".into(),
                keep_emptied: false,
                paths: vec![],
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap();
}

/// Regression test verifying `collect_validation_commit_ids` does not eagerly fetch or charge
/// `IndexWalkBudget` for unrelated `Commits(ids)` ref sets (such as `bookmarks()` in an unused
/// `coalesce` arm or alongside `trunk()`) when validating queries under
/// `--revset-reject-unbounded-scans`.
#[tokio::test]
async fn test_revset_validation_skips_unrelated_ref_sets_for_trunk() {
    use jj_lib::ref_name::WorkspaceNameBuf;

    use super::engine::{RepoContext, run_jj_blocking};
    use super::revset_eval::{RevsetScanPolicy, evaluate_commits_with_policy};
    use crate::jj_lib_adapters::{IndexWalkBudget, IndexWalkLimits, with_index_walk_budget};

    let store = Arc::new(CompositeStore::new(
        Arc::new(crate::store::MemoryMetadataStore::new()),
        Arc::new(MemoryBlobStore::new()),
    ));
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig {
            reject_unbounded_scans: true,
            ..WorkspacesConfig::default()
        },
    );

    let proj = unique("trunk-budget-proj");
    let repo = unique("trunk-budget-repo");
    store.register_project(&proj, None).await.unwrap();
    store
        .register_repo_in_project(&repo, Some(&proj), None)
        .await
        .unwrap();

    let ws_id = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: proj.clone(),
            repo_id: repo.clone(),
            name: "main".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;

    // Seed 6 distinct commits and point local bookmarks `b1`..`b6` at them so eagerly fetching
    // `bookmarks()` during `commit_validation_info` would immediately exceed `max_walk_commits = 2`.
    let mut bookmarked_ids = Vec::new();
    for i in 1..=6i64 {
        let created = svc
            .run_actions(Request::new(RunActionsRequest {
                workspace_id: ws_id.clone(),
                min_seq: 0,
                actions: vec![act(action::Action::Commit(CommitAction {
                    message: format!("bookmarked commit {i}"),
                    paths: vec![],
                }))],
                inline_changes: vec![file(&format!("b{i}.txt"), &format!("v{i}\n"), i)],
                expected_wc_commit_id: String::new(),
            }))
            .await
            .unwrap()
            .into_inner()
            .created_commit_id;
        bookmarked_ids.push(created);
    }

    let ctx = RepoContext::for_test(
        store.clone(),
        proj,
        repo,
        None,
        Arc::new(super::engine::RepoCache::new(0)),
        crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        ServerMetrics::new(),
    );
    run_jj_blocking(move || async move {
        let loaded = ctx.load_at_single_head().await?;
        let mut tx = loaded.start_transaction();
        for (idx, hex_id) in bookmarked_ids.iter().enumerate() {
            let cid = jj_lib::backend::CommitId::from_bytes(&hex::decode(hex_id).unwrap());
            tx.repo_mut().set_local_bookmark_target(
                jj_lib::ref_name::RefName::new(&format!("b{}", idx + 1)),
                jj_lib::op_store::RefTarget::normal(cid),
            );
        }
        let updated = tx
            .commit("seed 6 local bookmarks")
            .await
            .map_err(|e| tonic::Status::internal(format!("{e:?}")))?;

        let ws_name = WorkspaceNameBuf::from("main");
        let strict = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: false,
        };
        let permissive = RevsetScanPolicy::default();

        // Unused `coalesce` arm `bookmarks()` (6 commits) must not be fetched or charged against
        // a cap smaller than the 6 bookmarked commits.
        let tight_limits = IndexWalkLimits {
            max_walk_commits: 2,
            max_total_walk_visits: 4,
            ..IndexWalkLimits::default()
        };
        let coalesce_commits = with_index_walk_budget(
            IndexWalkBudget::new(tight_limits),
            evaluate_commits_with_policy(
                updated.as_ref(),
                &ws_name,
                "coalesce(@, bookmarks()) | trunk()",
                strict,
            ),
        )
        .await?;
        assert!(
            !coalesce_commits.is_empty(),
            "coalesce(@, bookmarks()) | trunk() should succeed under max_walk_commits=2"
        );

        // Neither `coalesce(@, bookmarks()) | trunk()` nor `bookmarks() | trunk()` should incur
        // any extra `IndexWalkBudget` visits under strict policy vs permissive policy.
        for expr in [
            "coalesce(@, bookmarks()) | trunk()",
            "bookmarks() | trunk()",
        ] {
            let strict_budget = IndexWalkBudget::new(IndexWalkLimits::default());
            let strict_commits = with_index_walk_budget(
                strict_budget.clone(),
                evaluate_commits_with_policy(updated.as_ref(), &ws_name, expr, strict),
            )
            .await?;
            let permissive_budget = IndexWalkBudget::new(IndexWalkLimits::default());
            let permissive_commits = with_index_walk_budget(
                permissive_budget.clone(),
                evaluate_commits_with_policy(updated.as_ref(), &ws_name, expr, permissive),
            )
            .await?;
            assert_eq!(strict_commits.len(), permissive_commits.len(), "{expr}");
            assert_eq!(
                strict_budget.total_visits(),
                permissive_budget.total_visits(),
                "strict policy must not eagerly fetch or double-charge unrelated refs for {expr}"
            );
        }
        Ok(())
    })
    .await
    .unwrap();
}

/// Regression test verifying `evaluate_expression_bounded` fails closed when
/// `repo.base_repo().readonly_index().downcast_ref::<ServerIndex>()` returns `None` (for example
/// on a `DefaultIndexStore` repository) and `metadata_needs.any()` is true.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_revset_validation_fails_closed_for_non_server_index() {
    use jj_lib::default_index::DefaultIndexStore;
    use jj_lib::ref_name::WorkspaceNameBuf;
    use jj_lib::repo::{Repo as _, RepoLoader};

    use super::engine::{RepoContext, run_jj_blocking};
    use super::revset_eval::{RevsetScanPolicy, evaluate_commits_with_policy};
    use crate::jj_lib_adapters::{ServerSubmoduleStore, ServerWorkspaceStore};

    let store = Arc::new(CompositeStore::new(
        Arc::new(crate::store::MemoryMetadataStore::new()),
        Arc::new(MemoryBlobStore::new()),
    ));
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig {
            reject_unbounded_scans: true,
            ..WorkspacesConfig::default()
        },
    );

    let proj = unique("non-si-proj");
    let repo = unique("non-si-repo");
    store.register_project(&proj, None).await.unwrap();
    store
        .register_repo_in_project(&repo, Some(&proj), None)
        .await
        .unwrap();
    let ws_id = svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: proj.clone(),
            repo_id: repo.clone(),
            name: "main".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;

    // Create 2 commits so `@` is at generation 3 (`@-::` would succeed on `ServerIndex`, but must
    // fail closed when `downcast_ref::<ServerIndex>()` returns `None`).
    for i in 1..=2i64 {
        svc.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_id.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: format!("commit {i}"),
                paths: vec![],
            }))],
            inline_changes: vec![file(&format!("f{i}.txt"), &format!("v{i}\n"), i)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap();
    }

    let ctx = RepoContext::for_test(
        store.clone(),
        proj,
        repo,
        None,
        Arc::new(super::engine::RepoCache::new(0)),
        crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        ServerMetrics::new(),
    );
    let index_dir = tempfile::tempdir().unwrap();
    let index_path = index_dir.path().to_path_buf();
    run_jj_blocking(move || async move {
        let loaded = ctx.load_at_single_head().await?;
        let default_loader = RepoLoader::new(
            loaded.settings().clone(),
            loaded.store().clone(),
            Arc::new(ServerWorkspaceStore),
            loaded.op_store().clone(),
            loaded.op_heads_store().clone(),
            Arc::new(DefaultIndexStore::init(&index_path).unwrap()),
            Arc::new(ServerSubmoduleStore),
        );
        let default_repo = default_loader
            .load_at_head(None)
            .await
            .map_err(|e| tonic::Status::internal(format!("{e:?}")))?;
        assert!(
            default_repo
                .readonly_index()
                .downcast_ref::<crate::jj_lib_adapters::ServerIndex>()
                .is_none(),
            "sanity check: DefaultIndexStore repo must not downcast to ServerIndex"
        );

        let ws_name = WorkspaceNameBuf::from("main");
        let strict = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: false,
        };
        let streaming = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: true,
        };

        for expr in ["@-::", "latest(root() | @, 1)::"] {
            for policy in [strict, streaming] {
                let err =
                    evaluate_commits_with_policy(default_repo.as_ref(), &ws_name, expr, policy)
                        .await
                        .expect_err(&format!(
                            "non-ServerIndex repo must fail closed for {expr} under {policy:?}"
                        ));
                assert_eq!(err.code(), Code::ResourceExhausted, "{expr}: {err}");
            }
        }

        // Expressions that do not require `ServerIndex` commit metadata still succeed.
        let commits =
            evaluate_commits_with_policy(default_repo.as_ref(), &ws_name, "::@", strict).await?;
        assert!(!commits.is_empty());
        Ok(())
    })
    .await
    .unwrap();
}

/// Verifies bare `Query(Log)` (no `-r`, no `-n`) and `Query(Log, <path>)` succeed under
/// `--revset-reject-unbounded-scans` (since `query_log` already caps them with
/// `DEFAULT_LOG_LIMIT` / `MAX_QUERY_LIST_LIMIT` + `diff_budget`), while `log -r 'all() &
/// author("...")'` and zero-limit unbounded `log -n 0` remain rejected with `RESOURCE_EXHAUSTED`.
#[tokio::test]
async fn test_query_log_bare_path_and_filtered_under_reject_unbounded_scans() {
    let store = Arc::new(CompositeStore::new(
        Arc::new(crate::store::MemoryMetadataStore::new()),
        Arc::new(MemoryBlobStore::new()),
    ));
    let strict_svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig {
            reject_unbounded_scans: true,
            ..WorkspacesConfig::default()
        },
    );
    let default_svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig::default(),
    );

    let proj = unique("log-policy-proj");
    let repo = unique("log-policy-repo");
    store.register_project(&proj, None).await.unwrap();
    store
        .register_repo_in_project(&repo, Some(&proj), None)
        .await
        .unwrap();
    let ws_id = strict_svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: proj.clone(),
            repo_id: repo.clone(),
            name: "main".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;

    let mut created_ids = Vec::new();
    for (i, path) in [(1i64, "a.txt"), (2i64, "b.txt"), (3i64, "a.txt")] {
        let resp = strict_svc
            .run_actions(Request::new(RunActionsRequest {
                workspace_id: ws_id.clone(),
                min_seq: 0,
                actions: vec![act(action::Action::Commit(CommitAction {
                    message: format!("commit {i} ({path})"),
                    paths: vec![],
                }))],
                inline_changes: vec![file(path, &format!("v{i}\n"), i)],
                expected_wc_commit_id: String::new(),
            }))
            .await
            .unwrap()
            .into_inner();
        created_ids.push(resp.created_commit_id);
    }

    async fn run_log(
        svc: &JjServerWorkspacesService,
        ws_id: &str,
        args: &[&str],
    ) -> Result<jj_server_common::v1::QueryResponse, tonic::Status> {
        svc.query(Request::new(QueryRequest {
            workspace_id: ws_id.to_string(),
            min_seq: 0,
            command: "log".into(),
            args: args.iter().map(|s| (*s).to_string()).collect(),
            max_bytes: 0,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .map(|r| r.into_inner())
    }

    // Bare `Query(Log)` (no `-r`, no `-n`) succeeds and matches permissive output.
    let bare_strict = run_log(&strict_svc, &ws_id, &[])
        .await
        .expect("bare Query(Log) must succeed under reject_unbounded_scans");
    let bare_default = run_log(&default_svc, &ws_id, &[]).await.unwrap();
    assert_eq!(bare_strict.exit_code, 0);
    assert_eq!(
        bare_strict.resolved_commit_ids,
        bare_default.resolved_commit_ids
    );
    assert_eq!(bare_strict.output, bare_default.output);
    assert!(
        bare_strict.resolved_commit_ids.len() >= 4,
        "expected wc + 3 commits + root, got {:?}",
        bare_strict.resolved_commit_ids
    );

    // `Query(Log)` with `<path>` succeeds, returns only commits touching `a.txt`, and matches
    // permissive output.
    let path_strict = run_log(&strict_svc, &ws_id, &["a.txt"])
        .await
        .expect("Query(Log, <path>) must succeed under reject_unbounded_scans");
    let path_default = run_log(&default_svc, &ws_id, &["a.txt"]).await.unwrap();
    assert_eq!(path_strict.exit_code, 0);
    assert_eq!(
        path_strict.resolved_commit_ids,
        path_default.resolved_commit_ids
    );
    assert_eq!(path_strict.output, path_default.output);
    assert_eq!(
        path_strict.resolved_commit_ids,
        vec![created_ids[2].clone(), created_ids[0].clone()],
        "log a.txt must match only the two commits touching a.txt in reverse topo order"
    );

    // `Query(Log)` with `-n 0` on a bounded revset succeeds with 0 commits, while `-n 0` with
    // default/unbounded `all()` stays rejected.
    let zero_bounded = run_log(&strict_svc, &ws_id, &["-n", "0", "-r", "@"])
        .await
        .expect("log -n 0 -r @ must stay allowed");
    assert!(zero_bounded.resolved_commit_ids.is_empty());
    for rejected_args in [
        &["-n", "0"][..],
        &["-n", "0", "-r", "all()"][..],
        &["-n", "0", "a.txt"][..],
        &["-r", r#"all() & author("x")"#][..],
        &["-n", "10", "-r", r#"all() & author("x")"#][..],
        &["-r", r#"all() & author("x")"#, "a.txt"][..],
        &["-n", "10", "-r", r#"all() & author("x")"#, "a.txt"][..],
    ] {
        let err = run_log(&strict_svc, &ws_id, rejected_args)
            .await
            .expect_err(&format!(
                "strict policy must still reject Query(Log, {rejected_args:?})"
            ));
        assert_eq!(
            err.code(),
            Code::ResourceExhausted,
            "Query(Log, {rejected_args:?}): {err}"
        );
    }
    // Sanity check: permissive service still accepts `all() & author("x")` in `log`.
    let filtered_default = run_log(&default_svc, &ws_id, &["-r", r#"all() & author("x")"#])
        .await
        .expect("permissive service must accept filtered unbounded log");
    assert_eq!(filtered_default.exit_code, 0);
}

/// Differential test verifying that `reject_unbounded_scans: true` (three-stage validation,
/// `simplify_builtin_trunk_nodes`, explicit `revset::optimize`, and `other_repos` index merging)
/// evaluates accepted revsets to the exact same ordered commit lists as
/// `reject_unbounded_scans: false` (`resolved.evaluate()`).
#[tokio::test]
async fn test_revset_reject_unbounded_scans_differential_on_vs_off() {
    use jj_lib::backend::{CommitId, MillisSinceEpoch, Signature, Timestamp};
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::ref_name::WorkspaceNameBuf;
    use jj_lib::repo::Repo as _;

    use super::engine::{RepoContext, run_jj_blocking};
    use super::revset_eval::{
        RevsetScanPolicy, evaluate_commits_bounded_with_policy, evaluate_commits_with_policy,
    };

    let store = Arc::new(CompositeStore::new(
        Arc::new(crate::store::MemoryMetadataStore::new()),
        Arc::new(MemoryBlobStore::new()),
    ));
    let strict_svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig {
            reject_unbounded_scans: true,
            ..WorkspacesConfig::default()
        },
    );
    let default_svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig::default(),
    );

    let proj = unique("diff-scan-proj");
    let repo = unique("diff-scan-repo");
    store.register_project(&proj, None).await.unwrap();
    store
        .register_repo_in_project(&repo, Some(&proj), None)
        .await
        .unwrap();
    let ws_id = default_svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: proj.clone(),
            repo_id: repo.clone(),
            name: "main".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;

    // Seed linear history `c1 (a.txt) -> c2 (b.txt)` and point `main` at `c2`.
    let c1_hex = default_svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_id.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "c1 alice".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file("a.txt", "a1\n", 1)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;
    let c2_hex = default_svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_id.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "c2 bob".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file("b.txt", "b1\n", 2)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;
    default_svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_id.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::BookmarkSet(BookmarkSetAction {
                name: "main".into(),
                revision: "@-".into(),
                allow_backwards: false,
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap();

    // Rewrite `c1` (Alice) and `c2` (Bob), seed `origin/main`, and capture `mid_op_hex` so
    // `at_operation(mid_op_hex, ...)` exercises the `other_repos` merged-index branch.
    let mk_sig = |name: &str, email: &str, ts_ms: i64| Signature {
        name: name.into(),
        email: email.into(),
        timestamp: Timestamp {
            timestamp: MillisSinceEpoch(ts_ms),
            tz_offset: 0,
        },
    };
    let repo_ctx = RepoContext::for_test(
        store.clone(),
        proj.clone(),
        repo.clone(),
        None,
        Arc::new(super::engine::RepoCache::new(0)),
        crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        ServerMetrics::new(),
    );
    let ctx_mid = repo_ctx.clone();
    let mid_op_hex = run_jj_blocking(move || async move {
        let loaded = ctx_mid.load_at_single_head().await?;
        let mut tx = loaded.start_transaction();
        let c1_id = CommitId::from_bytes(&hex::decode(&c1_hex).unwrap());
        let c2_id = CommitId::from_bytes(&hex::decode(&c2_hex).unwrap());
        let c1 = loaded.store().get_commit(&c1_id).unwrap();
        let c2 = loaded.store().get_commit(&c2_id).unwrap();
        let alice = mk_sig("Alice", "alice@example.com", 1_700_000_001_000);
        let bob = mk_sig("Bob", "bob@example.com", 1_700_000_002_000);
        tx.repo_mut()
            .rewrite_commit(&c1)
            .await
            .set_author(alice.clone())
            .set_committer(alice)
            .write()
            .await
            .unwrap();
        tx.repo_mut()
            .rewrite_commit(&c2)
            .await
            .set_author(bob.clone())
            .set_committer(bob)
            .write()
            .await
            .unwrap();
        tx.repo_mut().rebase_descendants().await.unwrap();
        let main_id = tx
            .repo()
            .view()
            .get_local_bookmark(jj_lib::ref_name::RefName::new("main"))
            .as_normal()
            .unwrap()
            .clone();
        tx.repo_mut().set_remote_bookmark(
            jj_lib::ref_name::RemoteRefSymbol {
                name: jj_lib::ref_name::RefName::new("main"),
                remote: jj_lib::ref_name::RemoteName::new("origin"),
            },
            jj_lib::op_store::RemoteRef {
                target: jj_lib::op_store::RefTarget::normal(main_id),
                state: jj_lib::op_store::RemoteRefState::Tracked,
            },
        );
        let updated = tx
            .commit("set authors and origin/main")
            .await
            .map_err(|e| tonic::Status::internal(format!("{e:?}")))?;
        Ok(updated.op_id().hex())
    })
    .await
    .unwrap();

    // Build two branches `b1` (`c3`, a.txt) and `b2` (`c4`, b.txt) off `main`, then merge `m`
    // (`[b1, b2]`, merge.txt) with an empty working-copy child `@`.
    let c3_hex = default_svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_id.clone(),
            min_seq: 0,
            actions: vec![
                act(action::Action::New(NewAction {
                    parent_revisions: vec!["main".into()],
                    message: "c3 alice branch1".into(),
                    no_edit: false,
                })),
                act(action::Action::Commit(CommitAction {
                    message: "c3 alice branch1".into(),
                    paths: vec![],
                })),
                act(action::Action::BookmarkSet(BookmarkSetAction {
                    name: "b1".into(),
                    revision: "@-".into(),
                    allow_backwards: false,
                })),
            ],
            inline_changes: vec![file("a.txt", "a2\n", 3)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;
    let c4_hex = default_svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_id.clone(),
            min_seq: 0,
            actions: vec![
                act(action::Action::New(NewAction {
                    parent_revisions: vec!["main".into()],
                    message: "c4 bob branch2".into(),
                    no_edit: false,
                })),
                act(action::Action::Commit(CommitAction {
                    message: "c4 bob branch2".into(),
                    paths: vec![],
                })),
                act(action::Action::BookmarkSet(BookmarkSetAction {
                    name: "b2".into(),
                    revision: "@-".into(),
                    allow_backwards: false,
                })),
            ],
            inline_changes: vec![file("b.txt", "b2\n", 4)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;
    let m_hex = default_svc
        .run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_id.clone(),
            min_seq: 0,
            actions: vec![
                act(action::Action::New(NewAction {
                    parent_revisions: vec!["b1".into(), "b2".into()],
                    message: "merge b1 and b2".into(),
                    no_edit: false,
                })),
                act(action::Action::Commit(CommitAction {
                    message: "merge b1 and b2".into(),
                    paths: vec![],
                })),
            ],
            inline_changes: vec![file("merge.txt", "merged\n", 5)],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;

    let ctx_eval = repo_ctx.clone();
    let mid_op_for_eval = mid_op_hex.clone();
    run_jj_blocking(move || async move {
        let loaded = ctx_eval.load_at_single_head().await?;
        let mut tx = loaded.start_transaction();
        let c3 = loaded
            .store()
            .get_commit(&CommitId::from_bytes(&hex::decode(&c3_hex).unwrap()))
            .unwrap();
        let c4 = loaded
            .store()
            .get_commit(&CommitId::from_bytes(&hex::decode(&c4_hex).unwrap()))
            .unwrap();
        let m = loaded
            .store()
            .get_commit(&CommitId::from_bytes(&hex::decode(&m_hex).unwrap()))
            .unwrap();
        let alice_c3 = mk_sig("Alice", "alice@example.com", 1_700_000_003_000);
        let bob_c4 = mk_sig("Bob", "bob@example.com", 1_700_000_004_000);
        let alice_m = mk_sig("Alice", "alice@example.com", 1_700_000_005_000);
        tx.repo_mut()
            .rewrite_commit(&c3)
            .await
            .set_author(alice_c3.clone())
            .set_committer(alice_c3)
            .write()
            .await
            .unwrap();
        tx.repo_mut()
            .rewrite_commit(&c4)
            .await
            .set_author(bob_c4.clone())
            .set_committer(bob_c4)
            .write()
            .await
            .unwrap();
        tx.repo_mut()
            .rewrite_commit(&m)
            .await
            .set_author(alice_m.clone())
            .set_committer(alice_m)
            .write()
            .await
            .unwrap();
        tx.repo_mut().rebase_descendants().await.unwrap();
        let updated = tx
            .commit("set branch/merge authors")
            .await
            .map_err(|e| tonic::Status::internal(format!("{e:?}")))?;

        let ws_name = WorkspaceNameBuf::from("main");
        let off = RevsetScanPolicy {
            reject_unbounded_scans: false,
            allow_streaming_unbounded: false,
        };
        let on_strict = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: false,
        };
        let on_streaming = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: true,
        };

        let at_mid_main = format!("at_operation({mid_op_for_eval}, ::main)");
        let at_mid_trunk = format!("at_operation({mid_op_for_eval}, trunk())");
        let at_mid_trunk_desc = format!("at_operation({mid_op_for_eval}, trunk()::)");

        // 1) Representative strict-accepted revsets: `reject_unbounded_scans: false` vs `true`.
        for expr in [
            "@",
            "@-",
            "::@",
            "..@",
            "trunk()",
            "trunk()..@",
            "trunk()::",
            "mutable()",
            "immutable()",
            "builtin_log()",
            r#"::@ & author("Alice")"#,
            r#"::@ & author("Bob")"#,
            "::@ & ~empty()",
            r#"::@ & files("a.txt")"#,
            "latest(::@, 2)",
            "heads(::@)",
            "heads(mutable())",
            "roots(mutable())",
            "fork_point(b1 | b2)",
            "merge_point(b1 | b2)",
            "connected(mutable())",
            "ancestors(@, 3)",
            "ancestors(visible_heads(), 2)",
            "coalesce(none(), main)",
            "~::main",
            at_mid_main.as_str(),
            at_mid_trunk.as_str(),
            at_mid_trunk_desc.as_str(),
        ] {
            let expected: Vec<CommitId> =
                evaluate_commits_with_policy(updated.as_ref(), &ws_name, expr, off)
                    .await?
                    .into_iter()
                    .map(|c| c.id().clone())
                    .collect();
            let actual: Vec<CommitId> =
                evaluate_commits_with_policy(updated.as_ref(), &ws_name, expr, on_strict)
                    .await?
                    .into_iter()
                    .map(|c| c.id().clone())
                    .collect();
            assert!(
                !expected.is_empty(),
                "test fixture revset {expr} should be non-empty"
            );
            assert_eq!(
                actual, expected,
                "differential mismatch (strict on vs off) for revset {expr:?}"
            );
        }

        // 2) Streaming-capped unbounded revsets (`all()`, `visible()`, `~@`, `..`, etc.).
        for expr in [
            "all()",
            "visible()",
            "~@",
            "..",
            "all() ~ main",
            "visible() ~ ::trunk()",
        ] {
            for cap in [2usize, 4, 100] {
                let expected: Vec<CommitId> = evaluate_commits_bounded_with_policy(
                    updated.as_ref(),
                    &ws_name,
                    expr,
                    cap,
                    off,
                )
                .await?
                .into_iter()
                .map(|c| c.id().clone())
                .collect();
                let actual: Vec<CommitId> = evaluate_commits_bounded_with_policy(
                    updated.as_ref(),
                    &ws_name,
                    expr,
                    cap,
                    on_streaming,
                )
                .await?
                .into_iter()
                .map(|c| c.id().clone())
                .collect();
                assert!(
                    !expected.is_empty(),
                    "streaming fixture revset {expr} (cap={cap}) should be non-empty"
                );
                assert_eq!(
                    actual, expected,
                    "differential mismatch (streaming on vs off) for revset {expr:?} (cap={cap})"
                );
            }
        }
        Ok(())
    })
    .await
    .unwrap();

    // 3) End-to-end `Query(Log)` differential checks through `JjServerWorkspacesService`.
    for args in [
        vec![],
        vec!["a.txt"],
        vec!["-n", "2", "a.txt"],
        vec!["-n", "3"],
        vec!["-r", "mutable()"],
        vec!["-r", "all()"],
    ] {
        let req = || {
            Request::new(QueryRequest {
                workspace_id: ws_id.clone(),
                min_seq: 0,
                command: "log".into(),
                args: args.iter().map(|s| (*s).to_string()).collect(),
                max_bytes: 0,
                inline_changes: vec![],
                expected_wc_commit_id: String::new(),
            })
        };
        let off_resp = default_svc.query(req()).await.unwrap().into_inner();
        let on_resp = strict_svc.query(req()).await.unwrap().into_inner();
        assert!(!off_resp.resolved_commit_ids.is_empty(), "log {args:?}");
        assert_eq!(
            on_resp.resolved_commit_ids, off_resp.resolved_commit_ids,
            "Query(Log, {args:?}) commit list mismatch (on vs off)"
        );
        assert_eq!(
            on_resp.output, off_resp.output,
            "Query(Log, {args:?}) output mismatch (on vs off)"
        );
    }

    // 4) Local-only repo (no `origin/main`) differential check for the `trunk()` -> `root()`
    //    fallback simplification path (`simplify_builtin_trunk_nodes`).
    let local_repo = unique("diff-scan-local-repo");
    store
        .register_repo_in_project(&local_repo, Some(&proj), None)
        .await
        .unwrap();
    let local_ws_id = default_svc
        .open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: proj.clone(),
            repo_id: local_repo.clone(),
            name: "main".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;
    for i in 1..=2i64 {
        default_svc
            .run_actions(Request::new(RunActionsRequest {
                workspace_id: local_ws_id.clone(),
                min_seq: 0,
                actions: vec![act(action::Action::Commit(CommitAction {
                    message: format!("local commit {i}"),
                    paths: vec![],
                }))],
                inline_changes: vec![file(&format!("local_{i}.txt"), &format!("v{i}\n"), i)],
                expected_wc_commit_id: String::new(),
            }))
            .await
            .unwrap();
    }
    let local_ctx = RepoContext::for_test(
        store.clone(),
        proj,
        local_repo,
        None,
        Arc::new(super::engine::RepoCache::new(0)),
        crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        ServerMetrics::new(),
    );
    run_jj_blocking(move || async move {
        let loaded = local_ctx.load_at_single_head().await?;
        let ws_name = WorkspaceNameBuf::from("main");
        let off = RevsetScanPolicy {
            reject_unbounded_scans: false,
            allow_streaming_unbounded: false,
        };
        let on_strict = RevsetScanPolicy {
            reject_unbounded_scans: true,
            allow_streaming_unbounded: false,
        };
        for expr in [
            "trunk()",
            "trunk()..@",
            "trunk()::",
            "mutable()",
            "immutable()",
            "builtin_log()",
        ] {
            let expected: Vec<CommitId> =
                evaluate_commits_with_policy(loaded.as_ref(), &ws_name, expr, off)
                    .await?
                    .into_iter()
                    .map(|c| c.id().clone())
                    .collect();
            let actual: Vec<CommitId> =
                evaluate_commits_with_policy(loaded.as_ref(), &ws_name, expr, on_strict)
                    .await?
                    .into_iter()
                    .map(|c| c.id().clone())
                    .collect();
            assert!(
                !expected.is_empty(),
                "local-only fixture revset {expr} should be non-empty"
            );
            assert_eq!(
                actual, expected,
                "local-only differential mismatch (on vs off) for revset {expr:?}"
            );
        }
        Ok(())
    })
    .await
    .unwrap();
}

fn with_caller<T>(identity: &CallerIdentity, msg: T) -> Request<T> {
    let mut req = Request::new(msg);
    req.extensions_mut().insert(identity.clone());
    req
}

fn reason_of(status: &tonic::Status) -> Option<&str> {
    status
        .metadata()
        .get(jj_server_common::AUTH_REASON_HEADER)
        .and_then(|v| v.to_str().ok())
}

fn workspace_member(subject: &str) -> CallerIdentity {
    TestIdentity {
        kind: CallerKind::OidcUser,
        subject: subject.into(),
        issuer: Some("https://idp.example.test".into()),
        role: crate::auth::ServerRole::Member,
        ..TestIdentity::default()
    }
    .build()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workspace_paths_need_the_capability_to_create_projects() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let admin_svc = h.svc.admin_service(memory_info());
    let member = workspace_member("member");
    let creator = TestIdentity {
        create_projects: Some(true),
        ..workspace_member("creator").to_test()
    }
    .build();
    let admin = TestIdentity {
        role: crate::auth::ServerRole::Admin,
        ..workspace_member("admin").to_test()
    }
    .build();
    let legacy = TestIdentity::default().build();
    let register = |id: &CallerIdentity, project: &str| {
        admin_svc.register_project(with_caller(
            id,
            RegisterProjectRequest {
                project_id: project.into(),
                object_format: 0,
            },
        ))
    };
    let open = |id: &CallerIdentity, project: &str, repo: &str| {
        h.svc.open_workspace(with_caller(
            id,
            OpenWorkspaceRequest {
                project_id: project.into(),
                repo_id: repo.into(),
                name: "main".into(),
                base_commit_id: String::new(),
            },
        ))
    };

    let project = unique("proj");
    let err = register(&member, &project).await.unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    assert_eq!(
        reason_of(&err),
        Some(jj_server_common::AUTH_REASON_NOT_AUTHORIZED)
    );
    let err = open(&member, &project, &unique("repo")).await.unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    assert_eq!(
        reason_of(&err),
        Some(jj_server_common::AUTH_REASON_NOT_AUTHORIZED)
    );
    assert!(!h.store.is_project_registered(&project).await.unwrap());

    for allowed in [&creator, &admin, &legacy] {
        let p = unique("proj");
        assert!(register(allowed, &p).await.unwrap().into_inner().created);
        open(allowed, &unique("proj"), &unique("repo"))
            .await
            .unwrap();
    }

    // An existing project needs no creation check, on either path.
    let existing = unique("proj");
    register(&admin, &existing).await.unwrap();
    assert!(
        !register(&member, &existing)
            .await
            .unwrap()
            .into_inner()
            .created
    );
    open(&member, &existing, &unique("repo"))
        .await
        .expect("members open workspaces in existing projects");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn admin_delete_repository_requires_the_admin_role() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let admin_svc = h.svc.admin_service(memory_info());
    let project = unique("proj");
    let repo = unique("repo");
    h.open(&project, &repo, "").await;
    let delete = |id: &CallerIdentity| {
        admin_svc.delete_repository(with_caller(
            id,
            DeleteRepositoryRequest {
                project_id: project.clone(),
                repo_id: repo.clone(),
            },
        ))
    };
    let member = TestIdentity {
        create_projects: Some(true),
        ..workspace_member("member").to_test()
    }
    .build();
    let err = delete(&member).await.unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    assert_eq!(
        reason_of(&err),
        Some(jj_server_common::AUTH_REASON_NOT_AUTHORIZED)
    );
    let admin = TestIdentity {
        role: crate::auth::ServerRole::Admin,
        ..workspace_member("admin").to_test()
    }
    .build();
    assert!(delete(&admin).await.unwrap().into_inner().deleted);
}

#[test]
fn workspace_users_author_commits_with_their_verified_email() {
    let identity = crate::auth::TestIdentity {
        kind: crate::auth::CallerKind::OidcUser,
        subject: "112233445566778899001".into(),
        issuer: Some("https://accounts.google.com".into()),
        email: Some("alice@example.com".into()),
        hosted_domain: Some("example.com".into()),
        ..crate::auth::TestIdentity::default()
    }
    .build();
    assert_eq!(
        super::engine::author_for_identity(Some(&identity)),
        ("alice".to_string(), "alice@example.com".to_string())
    );
    // Without a verified email, the subject-based fallback is unchanged.
    let generic = crate::auth::TestIdentity {
        email: None,
        ..identity.to_test()
    }
    .build();
    assert_eq!(
        super::engine::author_for_identity(Some(&generic)),
        (
            "112233445566778899001".to_string(),
            "112233445566778899001@users.jj-server.local".to_string()
        )
    );
}

#[test]
fn google_service_accounts_author_commits_with_their_email() {
    let identity = crate::auth::TestIdentity {
        kind: crate::auth::CallerKind::OidcServiceAccount,
        subject: "109876543210987654321".into(),
        issuer: Some("https://accounts.google.com".into()),
        email: Some("ci@proj.iam.gserviceaccount.com".into()),
        ..crate::auth::TestIdentity::default()
    }
    .build();
    assert_eq!(
        super::engine::author_for_identity(Some(&identity)),
        (
            "ci".to_string(),
            "ci@proj.iam.gserviceaccount.com".to_string()
        )
    );
}

#[tokio::test]
async fn a_read_grant_builds_a_context_whose_adapters_refuse_every_write() {
    use super::engine::{RepoContext, run_jj_blocking};
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::repo::Repo as _;

    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(CompositeStore::new(
        Arc::new(SqliteMetadataStore::open(&dir.path().join("meta.db")).unwrap()),
        Arc::new(crate::store::MemoryBlobStore::new()),
    ));
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig::default(),
    );
    let project = unique("proj-read-ctx");
    let repo = unique("repo-read-ctx");
    store.register_project(&project, None).await.unwrap();
    svc.open_workspace(Request::new(OpenWorkspaceRequest {
        project_id: project.clone(),
        repo_id: repo.clone(),
        name: "default".into(),
        base_commit_id: String::new(),
    }))
    .await
    .unwrap();

    let project_only = RepoContext::new(
        svc.inner
            .authorizer
            .authorize_read_identity(None)
            .project_commit_access(&project, &repo, None)
            .await
            .unwrap(),
        Arc::new(super::engine::RepoCache::new(0)),
        crate::reconcile_op_heads::ReconcileKillSwitch::new(),
        ServerMetrics::new(),
    );
    let read = svc.read_context(None, &repo, "read").await.unwrap();
    let write = svc.write_context(None, &repo, "write").await.unwrap();
    let (store_for_check, project_for_check) = (store.clone(), project.clone());
    run_jj_blocking(move || async move {
        let err = project_only
            .load_single_head_readonly()
            .await
            .expect_err("project-only context");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
        // A project-only context reads commits but writes none; a tree it writes while reading
        // stays in its memory.
        let objects = project_only.standalone_store()?;
        let tree = jj_lib::backend::Tree::from_sorted_entries(vec![(
            jj_lib::repo_path::RepoPathComponentBuf::new("f".to_string()).unwrap(),
            jj_lib::backend::TreeValue::Symlink(jj_lib::backend::SymlinkId::from_bytes(&[7; 20])),
        )]);
        let tree_id = objects
            .write_tree(jj_lib::repo_path::RepoPath::root(), tree)
            .await
            .map_err(|e| super::engine::backend_status("write tree", e))?;
        assert!(
            store_for_check
                .get_tree(&project_for_check, tree_id.id().as_bytes())
                .await
                .is_err(),
            "a project-only context stored a tree"
        );

        // A read context's adapters refuse every write: a commit, and publishing an operation.
        let loaded = read.load_single_head_readonly().await?;
        let root_id = loaded.store().root_commit_id().clone();
        let root_tree = loaded.store().get_commit(&root_id).unwrap().tree();
        let mut tx = loaded.start_transaction();
        let refused = tx
            .repo_mut()
            .new_commit(vec![root_id], root_tree)
            .set_description("from a read grant")
            .write()
            .await;
        let status = super::engine::backend_status(
            "write commit",
            refused.expect_err("a read context wrote a commit"),
        );
        assert_eq!(status.code(), tonic::Code::PermissionDenied);
        assert_eq!(
            status
                .metadata()
                .get(jj_server_common::AUTH_REASON_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("not-authorized")
        );
        let refused = loaded.start_transaction().commit("from a read grant").await;
        let err = refused.expect_err("a read context published an operation");
        assert!(
            is_access_denied(&err),
            "publishing an operation must fail as an access denial: {err:?}"
        );
        // The operation store refuses on its own: the commit above would also be refused by the
        // op-heads store, after storing its view and operation.
        let op_store = loaded.op_store();
        let view = op_store
            .read_view(loaded.operation().view_id())
            .await
            .unwrap();
        let err = op_store
            .write_view(&view)
            .await
            .expect_err("a read context stored a view");
        assert!(is_access_denied(&err), "write_view: {err:?}");
        let operation = op_store.read_operation(loaded.op_id()).await.unwrap();
        let err = op_store
            .write_operation(&operation)
            .await
            .expect_err("a read context stored an operation");
        assert!(is_access_denied(&err), "write_operation: {err:?}");
        // The op-heads store refuses on its own too; the commit above already fails earlier,
        // at the view write, so call it directly.
        let op_id = loaded.op_id().clone();
        let err = loaded
            .op_heads_store()
            .update_op_heads(std::slice::from_ref(&op_id), &op_id)
            .await
            .expect_err("a read context moved its operation heads");
        assert!(
            is_access_denied(&err),
            "moving operation heads must fail as an access denial: {err:?}"
        );

        // `load_at_single_head` and the workspace, file and symlink writes exist only on
        // `RepoContext<WriteAccess>`, so `read` cannot call them: that is checked by the compiler.
        // The writable context still writes.
        write.load_at_single_head().await?;
        Ok(())
    })
    .await
    .unwrap();
}

/// Whether `err` or an error it wraps is the store's typed access denial. jj-lib's `Other`
/// variants are transparent, so their `source()` skips the boxed error; look inside them too.
fn is_access_denied(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut cur = Some(err);
    while let Some(e) = cur {
        if matches!(
            e.downcast_ref::<crate::store::StoreError>(),
            Some(crate::store::StoreError::AccessDenied(_))
        ) {
            return true;
        }
        let boxed: Option<&(dyn std::error::Error + Send + Sync + 'static)> =
            match e.downcast_ref::<jj_lib::op_store::OpStoreError>() {
                Some(jj_lib::op_store::OpStoreError::Other(inner)) => Some(inner.as_ref()),
                _ => match e.downcast_ref::<jj_lib::op_heads_store::OpHeadsStoreError>() {
                    Some(jj_lib::op_heads_store::OpHeadsStoreError::Write { source, .. }) => {
                        Some(source.as_ref())
                    }
                    _ => None,
                },
            };
        if boxed.is_some_and(|inner| is_access_denied(inner)) {
            return true;
        }
        cur = e.source();
    }
    false
}

#[tokio::test]
async fn a_repo_context_reads_workspaces_only_in_its_granted_project() {
    use super::engine::RepoContext;

    let store = Arc::new(CompositeStore::in_memory());
    let project = unique("proj-ws-bound");
    let repo = unique("repo-ws-bound");
    store
        .register_repo_in_project(&repo, Some(&project), None)
        .await
        .unwrap();
    let context = |project_id: &str| {
        RepoContext::for_test(
            store.clone(),
            project_id.to_string(),
            repo.clone(),
            None,
            Arc::new(super::engine::RepoCache::new(0)),
            crate::reconcile_op_heads::ReconcileKillSwitch::new(),
            ServerMetrics::new(),
        )
    };
    assert!(
        context(&project)
            .workspace("default")
            .await
            .unwrap()
            .is_none()
    );
    let err = context("another-project")
        .workspace("default")
        .await
        .expect_err("a context bound to another project read the repository's workspace");
    assert!(
        matches!(err, crate::store::StoreError::FailedPrecondition(_)),
        "{err:?}"
    );
}

/// Sums `jj_server_storage_duration_seconds_count` over every storage operation that writes.
fn storage_write_calls(metrics: &ServerMetrics) -> Vec<(String, u64)> {
    const WRITE_PREFIXES: &[&str] = &[
        "put_",
        "register_",
        "delete_",
        "update_",
        "compare_and_swap",
        "publish_",
        "add_blob_replica",
        "notify_blob",
    ];
    let text = metrics.render_prometheus();
    let mut writes = Vec::new();
    for line in text.lines() {
        let Some(rest) = line.strip_prefix("jj_server_storage_duration_seconds_count{") else {
            continue;
        };
        let Some(op) = rest.split("op=\"").nth(1).and_then(|r| r.split('"').next()) else {
            continue;
        };
        if WRITE_PREFIXES.iter().any(|p| op.starts_with(p)) {
            let count = line
                .rsplit(' ')
                .next()
                .and_then(|n| n.parse::<f64>().ok())
                .unwrap_or_default() as u64;
            writes.push((op.to_string(), count));
        }
    }
    writes.sort();
    writes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_only_worker_driving_every_read_rpc_writes_nothing() {
    use crate::store::timed::{TimedBlobStore, TimedMetadataStore};
    use crate::store::{MemoryBlobStore, MemoryMetadataStore};

    let storage_metrics = ServerMetrics::new();
    let store = Arc::new(CompositeStore::new(
        Arc::new(TimedMetadataStore::new(
            Arc::new(MemoryMetadataStore::new()),
            storage_metrics.clone(),
        )),
        Arc::new(TimedBlobStore::new(
            Arc::new(MemoryBlobStore::new()),
            "memory",
            storage_metrics.clone(),
        )),
    ));
    let h = harness(store);
    let project = unique("proj-ro-rpc");
    let repo = unique("repo-ro-rpc");
    let ws = h.open(&project, &repo, "").await.workspace_id;
    let mut commit_ids = Vec::new();
    for (seq, content) in [(1, "first\n"), (2, "second\n")] {
        let resp = h
            .run_req(Request::new(RunActionsRequest {
                workspace_id: ws.clone(),
                min_seq: 0,
                actions: vec![act(action::Action::Commit(CommitAction {
                    message: format!("commit {seq}"),
                    paths: vec![],
                }))],
                inline_changes: vec![file("a.txt", content, seq)],
                expected_wc_commit_id: String::new(),
            }))
            .await;
        commit_ids.push(resp.created_commit_id);
    }
    let first_tree = field(
        &h.query(&ws, 0, "show", &[&commit_ids[0], "--summary"])
            .await,
        "Tree ID:",
    )
    .to_string();
    let blob_hex = hex::encode(crate::hash_utils::try_compute_git_blob_hash(b"second\n").unwrap());

    let worker = TestIdentity {
        subject: "worker/ns/bot".into(),
        is_worker_for_actor: true,
        kind: CallerKind::OidcActor,
        ..TestIdentity::default()
    }
    .build();
    fn as_worker<T>(worker: &CallerIdentity, mut req: Request<T>) -> Request<T> {
        req.extensions_mut().insert(worker.clone());
        req
    }
    let before = storage_write_calls(&storage_metrics);
    assert!(
        before
            .iter()
            .any(|(op, n)| op.starts_with("put_commit") && *n > 0),
        "the setup's writes must be counted: {before:?}"
    );

    for (command, args) in [
        ("log", vec!["--no-graph"]),
        ("status", vec![]),
        ("show", vec!["@-", "--git"]),
        ("diff", vec!["-r", "@-", "--summary"]),
    ] {
        h.svc
            .query(as_worker(
                &worker,
                Request::new(QueryRequest {
                    workspace_id: ws.clone(),
                    min_seq: 0,
                    command: command.into(),
                    args: args.into_iter().map(str::to_string).collect(),
                    max_bytes: 0,
                    inline_changes: vec![],
                    expected_wc_commit_id: String::new(),
                }),
            ))
            .await
            .unwrap_or_else(|err| panic!("query {command}: {err:?}"));
    }
    for (repo_id, to_commit, from_tree) in [
        (String::new(), commit_ids[1].clone(), String::new()),
        (String::new(), commit_ids[1].clone(), first_tree.clone()),
        (
            repo.clone(),
            commit_ids[1][..12].to_string(),
            first_tree.clone(),
        ),
    ] {
        h.svc
            .checkout(as_worker(
                &worker,
                Request::new(CheckoutRequest {
                    project_id: project.clone(),
                    repo_id,
                    from_tree_id: from_tree,
                    to_commit_id: to_commit.clone(),
                }),
            ))
            .await
            .unwrap_or_else(|err| panic!("checkout {to_commit}: {err:?}"));
    }
    h.svc
        .read_tree(as_worker(
            &worker,
            Request::new(jj_server_common::v1::ReadTreeRequest {
                project_id: project.clone(),
                tree_id: first_tree.clone(),
                path: Some(String::new()),
            }),
        ))
        .await
        .unwrap();
    h.svc
        .read_blob(as_worker(
            &worker,
            Request::new(jj_server_common::v1::ReadBlobRequest {
                project_id: project.clone(),
                object_id: blob_hex,
                offset: 0,
                length: 0,
                path: Some("a.txt".into()),
            }),
        ))
        .await
        .unwrap();

    assert_eq!(
        storage_write_calls(&storage_metrics),
        before,
        "a read-only credential caused storage writes"
    );
}

impl Harness {
    /// Commits `changes` on top of `@` with `message` and returns the new commit's ID.
    async fn commit_files(&self, ws: &str, changes: Vec<ChangeEntry>, message: &str) -> String {
        self.run_req(Request::new(RunActionsRequest {
            workspace_id: ws.into(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: message.into(),
                paths: vec![],
            }))],
            inline_changes: changes,
            expected_wc_commit_id: String::new(),
        }))
        .await
        .created_commit_id
    }
}

/// A read-only `Query` diffs a merge whose parents' trees differ. jj-lib merges the parent trees
/// (`Commit::parent_tree`) and writes the result; a read context keeps those trees and files in
/// memory instead of refusing the write, so `show`, `diff` and `log -p` work on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn read_query_diffs_a_merge_of_differing_trees() {
    let h = harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("proj");
    let repo = unique("repo");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    let base = h
        .commit_files(&ws, vec![file("base.txt", "1\n2\n3\n4\n5\n", 1)], "base")
        .await;
    // Both sides change base.txt on different lines, so the merge also writes a merged file.
    let left = h
        .commit_files(
            &ws,
            vec![
                file("a.txt", "a\n", 2),
                file("base.txt", "one\n2\n3\n4\n5\n", 2),
            ],
            "left",
        )
        .await;
    h.run(
        &ws,
        0,
        vec![act(action::Action::New(NewAction {
            parent_revisions: vec![base],
            message: String::new(),
            no_edit: false,
        }))],
    )
    .await;
    let right = h
        .commit_files(
            &ws,
            vec![
                file("b.txt", "b\n", 3),
                file("base.txt", "1\n2\n3\n4\nfive\n", 3),
            ],
            "right",
        )
        .await;
    let merged = h
        .run(
            &ws,
            0,
            vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![left, right],
                message: "merge".into(),
                bookmark_name: "main".into(),
            }))],
        )
        .await;

    let show = h.query(&ws, 0, "show", &["main"]).await;
    assert_eq!(field(&show, "Commit ID:"), merged.created_commit_id);
    let diff = h.query(&ws, 0, "diff", &["-r", "main"]).await;
    assert!(!diff.contains("diff --git"), "{diff}");
    let log = h
        .query(&ws, 0, "log", &["-p", "--no-graph", "-r", "::main"])
        .await;
    for path in ["a.txt", "b.txt", "base.txt"] {
        assert!(
            log.contains(&format!("diff --git a/{path} b/{path}")),
            "{log}"
        );
    }
}

/// With the repository cache on, a read entry never serves a write: `RunActions` after a
/// `Query` loads its own writable repository, and the published repository also seeds the read
/// entry, so the next `Query` is a cache hit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repo_cache_keeps_read_and_write_entries_apart() {
    let store = Arc::new(CompositeStore::in_memory());
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig {
            repo_cache_entries: 16,
            ..WorkspacesConfig::default()
        },
    );
    let h = Harness {
        svc,
        store,
        metrics: ServerMetrics::new(),
    };
    let project = unique("proj-rw");
    let repo = unique("repo-rw");
    let ws = h.open(&project, &repo, "").await.workspace_id;

    // The read entry is cached first.
    h.query(&ws, 0, "status", &[]).await;
    h.query(&ws, 0, "status", &[]).await;
    let after_reads = h.svc.inner.repo_cache.hits();
    assert!(after_reads >= 1, "the second Query must hit the read entry");

    // A write after the read: it must not reuse the read entry, whose adapters refuse writes.
    let committed = h
        .commit_files(&ws, vec![file("f.txt", "f\n", 1)], "after a read")
        .await;
    assert_eq!(committed.len(), 40);

    // The publish seeded the read entry at the new operation.
    let hits_before = h.svc.inner.repo_cache.hits();
    let show = h.query(&ws, 0, "show", &["@-", "--summary"]).await;
    assert_eq!(field(&show, "Commit ID:"), committed);
    assert_eq!(h.svc.inner.repo_cache.hits(), hits_before + 1);
}

/// Two queries that share a cached repository each keep what they merged: together they pass the
/// bound of one read-only backend, and neither may drop the other's objects. The cached
/// repository itself keeps none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queries_on_a_cached_repository_do_not_drop_each_others_merged_files() {
    let store = Arc::new(CompositeStore::in_memory());
    let svc = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
        WorkspacesConfig {
            repo_cache_entries: 16,
            ..WorkspacesConfig::default()
        },
    );
    let h = Harness {
        svc,
        store,
        metrics: ServerMetrics::new(),
    };
    let repo = unique("repo-own");
    h.open(&unique("proj-own"), &repo, "").await;
    let read = h.svc.read_context(None, &repo, "read").await.unwrap();
    let hits = h.svc.inner.repo_cache.hits();
    super::run_jj_blocking(move || async move {
        use jj_lib::repo::Repo as _;
        let root = jj_lib::repo_path::RepoPath::root();
        let loads = [
            read.load_single_head_readonly().await?,
            read.load_single_head_readonly().await?,
            read.load_single_head_readonly().await?,
        ];
        assert_eq!(loads[0].op_id(), loads[1].op_id());
        let mut files = Vec::new();
        for (load, byte) in loads.iter().zip(*b"abc") {
            let contents = vec![byte; 40 * 1024 * 1024];
            let id = load
                .store()
                .write_file(root, &mut contents.as_slice())
                .await
                .unwrap();
            files.push(id);
        }
        for (load, id) in loads.iter().zip(&files) {
            assert!(load.store().read_file(root, id).await.is_ok());
        }
        let later = read.load_single_head_readonly().await?;
        assert!(later.store().read_file(root, &files[0]).await.is_err());
        Ok(())
    })
    .await
    .unwrap();
    assert!(h.svc.inner.repo_cache.hits() >= hits + 3);
}

/// The same for a change to operation heads or a workspace record: the line is not lost with the
/// call that would have written it.
#[tokio::test]
async fn changes_to_heads_and_workspaces_with_a_lost_answer_are_logged_as_unknown() {
    use jj_server_common::op_store::{Operation, View};
    use jj_server_common::{ROOT_COMMIT_ID_BYTES, ROOT_OPERATION_ID_BYTES};

    let (logs, _guard) = crate::backend::tests::capture_audit_logs();
    let meta = Arc::new(GatedWalkMeta::new());
    let store = Arc::new(CompositeStore::new(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    ));
    let project = unique("proj");
    // A caller under a project policy takes other store calls than one without.
    let policy = crate::auth::ProjectAccessPolicy::parse(&format!("{project}=ns/sa")).unwrap();
    let factory = AuthorizedStoreFactory::new(store.clone(), crate::auth::AuthLayerMode::Disabled)
        .with_project_access_policy(Some(Arc::new(policy)));
    let bound = TestIdentity {
        kind: CallerKind::K8sServiceAccount,
        subject: "system:serviceaccount:ns:sa".to_string(),
        ..TestIdentity::default()
    }
    .build();
    let callers = [None, Some(&bound)];
    let hang_up = std::time::Duration::from_millis(50);
    let (view_id, op_id) = (vec![0xaa; 64], vec![0xbb; 64]);
    let view = View {
        head_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
        ..View::default()
    };
    let op = Operation {
        view_id: view_id.clone(),
        parents: vec![ROOT_OPERATION_ID_BYTES.to_vec()],
        ..Operation::default()
    };
    let old = [ROOT_OPERATION_ID_BYTES.to_vec()];

    for (after, caller) in [AfterWrite::Hang, AfterWrite::LoseAnswer]
        .into_iter()
        .flat_map(|after| callers.map(|caller| (after, caller)))
    {
        for (call, event) in [
            ("update heads", "op_heads_changed"),
            ("publish", "op_heads_changed"),
            ("publish in project", "op_heads_changed"),
            ("update workspace", "workspace_updated"),
            ("delete workspace", "workspace_deleted"),
        ] {
            let repo = unique("repo");
            store
                .register_repo_in_project(&repo, Some(&project), None)
                .await
                .unwrap();
            let record = jj_server_common::workspace::WorkspaceState {
                repo_id: repo.clone(),
                user: "alice".to_string(),
                workspace_name: "ws".to_string(),
                operation_id: ROOT_OPERATION_ID_BYTES.to_vec(),
                tree_ids: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
                ..Default::default()
            };
            let handle = factory.authorize_write_identity(caller).unwrap();
            match call {
                "update heads" => {
                    store.put_view(&repo, &view_id, &view).await.unwrap();
                    store.put_operation(&repo, &op_id, &op).await.unwrap();
                }
                "delete workspace" => {
                    handle
                        .put_workspace_cas_for_project(&project, &record, Some(&[]), None)
                        .await
                        .unwrap();
                }
                _ => {}
            }
            let before = logs.text().len();
            *meta.after_write.lock().unwrap() = after;
            let answer = async {
                match call {
                    "update heads" => handle.update_op_heads(&repo, &old, &op_id).await.map(drop),
                    "publish" => handle
                        .publish_operation(&repo, &view_id, &view, &op_id, &op, &old)
                        .await
                        .map(drop),
                    "publish in project" => handle
                        .publish_operation_for_project(
                            &repo, &project, &view_id, &view, &op_id, &op, &old,
                        )
                        .await
                        .map(drop),
                    "update workspace" => handle
                        .put_workspace_cas_for_project(&project, &record, Some(&[]), None)
                        .await
                        .map(drop),
                    _ => handle.delete_workspace(&repo, "ws", None).await.map(drop),
                }
            };
            // Dropping the call is what a hang-up does to a handler.
            match (after, tokio::time::timeout(hang_up, answer).await) {
                (AfterWrite::Hang, Err(_)) => {}
                (AfterWrite::LoseAnswer, Ok(Err(status))) => {
                    assert_eq!(status.code(), Code::Unavailable, "{call}");
                }
                (_, other) => panic!("{call} {after:?}: {other:?}"),
            }
            *meta.after_write.lock().unwrap() = AfterWrite::Answer;
            let text = logs.text().split_off(before);
            let lines: Vec<&str> = text.lines().filter(|l| l.contains(&repo)).collect();
            assert_eq!(lines.len(), 1, "{call} {after:?}: {lines:#?}");
            for field in [
                format!("event=\"{event}\""),
                "outcome=\"unknown\"".to_string(),
            ] {
                assert!(lines[0].contains(&field), "{call} {after:?}: {lines:?}");
            }
        }
    }
}

/// A caller that hangs up, or a lost database answer, after a deletion or a registration was
/// committed leaves a line that says the outcome is unknown, never none and never a rejection.
/// The calls go over a socket, so the hang-up is a real one.
#[tokio::test]
async fn deletions_and_registrations_with_a_lost_answer_are_logged_as_unknown() {
    use jj_server_common::backend::backend_service_client::BackendServiceClient;
    use jj_server_common::backend::backend_service_server::BackendServiceServer;
    use jj_server_common::v1::admin_client::AdminClient;
    use jj_server_common::v1::admin_server::AdminServer;

    let (logs, _guard) = crate::backend::tests::capture_audit_logs();
    let meta = Arc::new(GatedWalkMeta::new());
    let h = harness(Arc::new(CompositeStore::new(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    )));
    let backend = crate::backend::JjServerBackendService::with_authorized_store(
        AuthorizedStoreFactory::new(h.store.clone(), crate::auth::AuthLayerMode::Disabled),
        ServerMetrics::new(),
    )
    .with_workspace_repo_cleanup(h.svc.repo_cleanup());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(BackendServiceServer::new(backend))
            .add_service(AdminServer::new(h.svc.admin_service(memory_info())))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let channel = tonic::transport::Endpoint::from_shared(url)
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut backend = BackendServiceClient::new(channel.clone());
    let mut admin = AdminClient::new(channel);
    let project = unique("proj");
    let hang_up = std::time::Duration::from_millis(200);

    for after in [AfterWrite::Hang, AfterWrite::LoseAnswer] {
        for call in ["register", "backend delete", "admin delete"] {
            let repo = unique("repo");
            if call != "register" {
                h.store
                    .register_repo_in_project(&repo, Some(&project), None)
                    .await
                    .unwrap();
            }
            *meta.after_write.lock().unwrap() = after;
            let answer = async {
                match call {
                    "register" => backend
                        .register_repository(RegisterRepositoryRequest {
                            project_id: project.clone(),
                            repo_id: Some(repo.clone()),
                            name: None,
                            hash_algorithm: HashAlgorithm::Sha1 as i32,
                        })
                        .await
                        .map(drop),
                    "backend delete" => backend
                        .delete_repository(jj_server_common::backend::DeleteRepositoryRequest {
                            repo_id: repo.clone(),
                            project_id: None,
                        })
                        .await
                        .map(drop),
                    _ => admin
                        .delete_repository(DeleteRepositoryRequest {
                            repo_id: repo.clone(),
                            project_id: String::new(),
                        })
                        .await
                        .map(drop),
                }
            };
            match (after, tokio::time::timeout(hang_up, answer).await) {
                (AfterWrite::Hang, Err(_)) => {}
                (AfterWrite::LoseAnswer, Ok(Err(status))) => {
                    assert_eq!(status.code(), Code::Unavailable, "{call}");
                }
                (_, other) => panic!("{call} {after:?}: {other:?}"),
            }
            let event = match call {
                "register" => "event=\"register_repository\"",
                _ => "event=\"delete_repository\"",
            };
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            let text = loop {
                let text = logs.text();
                if text.contains(&repo) || std::time::Instant::now() > deadline {
                    break text;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            };
            let lines: Vec<&str> = text.lines().filter(|l| l.contains(&repo)).collect();
            assert_eq!(lines.len(), 1, "{call} {after:?}: {lines:#?}");
            assert!(lines[0].contains(event), "{call} {after:?}: {lines:?}");
            assert!(
                lines[0].contains("outcome=\"unknown\""),
                "{call} {after:?}: {lines:?}"
            );
            *meta.after_write.lock().unwrap() = AfterWrite::Answer;
        }
    }

    // An answered registration says whether it also created the project.
    let (repo, other) = (unique("repo"), unique("repo"));
    let fresh = unique("proj");
    for repo in [&repo, &other] {
        backend
            .register_repository(RegisterRepositoryRequest {
                project_id: fresh.clone(),
                repo_id: Some(repo.clone()),
                name: None,
                hash_algorithm: HashAlgorithm::Sha1 as i32,
            })
            .await
            .unwrap();
    }
    let text = logs.text();
    for (repo, project_created) in [(&repo, true), (&other, false)] {
        let line = text.lines().find(|l| l.contains(repo.as_str())).unwrap();
        assert!(line.contains("outcome=\"ok\""), "{line}");
        assert!(line.contains(" created=true"), "{line}");
        assert!(
            line.contains(&format!("project_created={project_created}")),
            "{line}"
        );
    }
    server.abort();
}
