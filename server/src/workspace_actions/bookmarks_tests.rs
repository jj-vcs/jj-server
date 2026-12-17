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

//! End-to-end tests for `jj_server.v1.Bookmarks`, Project Main (`default_bookmark`) integration
//! with `Workspaces` (`OpenWorkspace`, `Query`, `RunActions`), `LandCommit` concurrent rebase
//! convergence, `SyncGlobalBookmarks`, and caller auth/provenance enforcement.
//!
//! # Authority and Crash-Safety Ordering
//! Exercises the full gRPC handler stack against both `MemoryMetadataStore` and on-disk
//! `SqliteMetadataStore` to confirm policy validation, CAS pinning, immutability guards, and
//! actor attribution hold across single-repo and sibling-repo workflows.

use std::collections::BTreeSet;
use std::sync::Arc;

use jj_lib::backend::CommitId;
use jj_lib::op_store::{RefTarget, RemoteRefState};
use jj_lib::ref_name::{RefName, RemoteName, RemoteRefSymbol, WorkspaceName};
use jj_lib::repo::Repo as _;
use jj_server_common::v1::bookmarks_server::Bookmarks as _;
use jj_server_common::v1::workspaces_server::Workspaces as _;
use jj_server_common::v1::{
    AbandonAction, Action, BookmarkSetAction, ChangeEntry, ChangeKind, CheckoutRequest,
    CloseWorkspaceRequest, CommitAction, DeleteGlobalBookmarkRequest, DescribeAction, EditAction,
    GetGlobalBookmarkRequest, GetProjectMainRequest, GlobalBookmarkEventKind, GlobalBookmarkPolicy,
    LandCommitRequest, ListGlobalBookmarkHistoryRequest, ListGlobalBookmarksRequest, MergeAction,
    NewAction, OpenWorkspaceRequest, QueryRequest, RebaseAction, RestoreAction, RunActionsRequest,
    SetGlobalBookmarkRequest, SetProjectDefaultBookmarkRequest, SquashAction,
    SyncGlobalBookmarksRequest, UpdateGlobalBookmarkPolicyRequest, action,
};
use tonic::{Code, Request};

use super::engine::{RepoContext, run_jj_blocking};
use super::{JjServerBookmarksService, JjServerWorkspacesService, WorkspacesConfig, publish};
use crate::auth::{
    ACTOR_SUB_EXTERNAL_ID_KEY, ACTOR_UID_EXTERNAL_ID_KEY, AuthorizedStoreFactory,
    BearerAuthInterceptor, COMMIT_TOKEN_HEADER, CallerIdentity, CallerKind, CommitTokenAuthority,
    CommitTokenScope, OidcAuthConfig, ProjectAccessPolicy, ServerAuthConfig, ServerAuthLayer,
};
use crate::hash_utils::verify_or_compute_git_commit_hash;
use crate::metrics::{MetricsLayer, ServerMetrics};
use crate::reconcile_op_heads::{ReconcileKillSwitch, ReconcileRepoMode};
use crate::resilience::{ResilienceLayer, with_rpc_deadline};
use crate::store::{CompositeStore, MemoryBlobStore, SqliteMetadataStore};

struct BookmarkHarness {
    ws: JjServerWorkspacesService,
    bm: JjServerBookmarksService,
    store: Arc<CompositeStore>,
}

fn new_harness(store: Arc<CompositeStore>) -> BookmarkHarness {
    new_harness_with_authorizer(store.clone(), AuthorizedStoreFactory::new(store))
}

fn new_harness_with_authorizer(
    store: Arc<CompositeStore>,
    authorizer: AuthorizedStoreFactory,
) -> BookmarkHarness {
    new_harness_with_config(store, authorizer, WorkspacesConfig::default())
}

fn new_harness_with_config(
    store: Arc<CompositeStore>,
    authorizer: AuthorizedStoreFactory,
    config: WorkspacesConfig,
) -> BookmarkHarness {
    let ws = JjServerWorkspacesService::new(authorizer, ServerMetrics::new(), config);
    let bm = ws.bookmarks_service();
    BookmarkHarness { ws, bm, store }
}

fn unique(prefix: &str) -> String {
    format!("{prefix}-{:08x}", rand::random::<u32>())
}

fn file_entry(path: &str, content: &str) -> ChangeEntry {
    ChangeEntry {
        path: path.to_string(),
        kind: ChangeKind::File as i32,
        content: content.as_bytes().to_vec(),
        ..Default::default()
    }
}

fn act(a: action::Action) -> Action {
    Action { action: Some(a) }
}

fn show_field<'a>(output: &'a str, prefix: &str) -> &'a str {
    output
        .lines()
        .find_map(|line| line.strip_prefix(prefix))
        .unwrap_or_else(|| panic!("missing {prefix:?} in:\n{output}"))
        .trim()
}

fn with_identity<T>(payload: T, identity: CallerIdentity) -> Request<T> {
    let mut req = Request::new(payload);
    req.extensions_mut().insert(identity);
    req
}

impl BookmarkHarness {
    async fn open(&self, project: &str, repo: &str, base: &str) -> String {
        self.ws
            .open_workspace(Request::new(OpenWorkspaceRequest {
                project_id: project.into(),
                repo_id: repo.into(),
                name: "default".into(),
                base_commit_id: base.into(),
            }))
            .await
            .unwrap()
            .into_inner()
            .workspace_id
    }

    async fn commit_files(&self, ws_id: &str, msg: &str, files: Vec<ChangeEntry>) -> String {
        self.ws
            .run_actions(Request::new(RunActionsRequest {
                workspace_id: ws_id.into(),
                min_seq: 0,
                actions: vec![act(action::Action::Commit(CommitAction {
                    message: msg.into(),
                    paths: vec![],
                }))],
                inline_changes: files,
                expected_wc_commit_id: String::new(),
            }))
            .await
            .unwrap()
            .into_inner()
            .created_commit_id
    }

    async fn query(&self, ws_id: &str, cmd: &str, args: &[&str]) -> String {
        self.ws
            .query(Request::new(QueryRequest {
                workspace_id: ws_id.into(),
                min_seq: 0,
                command: cmd.into(),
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

    async fn checkout_files(&self, project: &str, commit_id: &str) -> BTreeSet<(String, String)> {
        let resp = self
            .ws
            .checkout(Request::new(CheckoutRequest {
                project_id: project.into(),
                to_commit_id: commit_id.into(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        resp.changes
            .into_iter()
            .map(|c| (c.path, String::from_utf8_lossy(&c.content).into_owned()))
            .collect()
    }
}

async fn exercise_lifecycle_and_policies(h: &BookmarkHarness) {
    let project = unique("bm-proj");
    let repo = unique("bm-repo");
    let ws_id = h.open(&project, &repo, "").await;

    // 1. Uninitialized Project Main defaults to "main" with initialized=false.
    let initial_main =
        h.bm.get_project_main(Request::new(GetProjectMainRequest {
            project_id: project.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(initial_main.default_bookmark, "main");
    assert!(!initial_main.initialized);
    assert!(initial_main.bookmark.is_none());

    // Build commits: c1 -> c2 (linear), plus c1 -> side_a & side_b for merge/conflict tests.
    let c1 = h
        .commit_files(&ws_id, "c1", vec![file_entry("a.txt", "base\n")])
        .await;
    let c2 = h
        .commit_files(&ws_id, "c2", vec![file_entry("b.txt", "second\n")])
        .await;

    // 2. Initialize "main" at c1: mainline defaults apply automatically.
    let set_c1 =
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "main".into(),
            commit_id: c1.clone(),
            expected_version: Some(0),
            expected_commit_id: Some(String::new()),
            allow_non_fast_forward: false,
            initial_policy: None,
            description: Some("project main".into()),
            reason: "init main".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(set_c1.changed);
    let bm1 = set_c1.bookmark.unwrap();
    assert_eq!(bm1.version, 1);
    assert!(bm1.is_default);
    let pol1 = bm1.policy.unwrap();
    assert!(pol1.fast_forward_only);
    assert!(pol1.disallow_delete);
    assert!(pol1.reject_conflicted_commits);
    assert!(!pol1.require_linear_history);

    let main_after =
        h.bm.get_project_main(Request::new(GetProjectMainRequest {
            project_id: project.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(main_after.initialized);
    assert_eq!(main_after.bookmark.unwrap().commit_id, c1);

    // 3. Fast-forward c1 -> c2 succeeds.
    let set_c2 =
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "main".into(),
            commit_id: c2.clone(),
            expected_version: Some(1),
            expected_commit_id: Some(c1.clone()),
            allow_non_fast_forward: false,
            initial_policy: None,
            description: None,
            reason: "ff to c2".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(set_c2.changed);
    assert_eq!(set_c2.bookmark.unwrap().version, 2);

    // 4. Non-FF move c2 -> c1 fails because fast_forward_only=true, even with allow_non_fast_forward.
    let non_ff_err =
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "main".into(),
            commit_id: c1.clone(),
            expected_version: Some(2),
            expected_commit_id: None,
            allow_non_fast_forward: true,
            initial_policy: None,
            description: None,
            reason: "rewind blocked".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(non_ff_err.code(), Code::FailedPrecondition, "{non_ff_err}");

    // 5. Create a non-FF-protected bookmark "dev" at c2: blind force-push fails INVALID_ARGUMENT,
    //    explicit CAS + allow_non_fast_forward succeeds.
    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "dev".into(),
        commit_id: c2.clone(),
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: Some(GlobalBookmarkPolicy {
            fast_forward_only: false,
            disallow_delete: false,
            reject_conflicted_commits: true,
            require_linear_history: true,
        }),
        description: Some("dev branch".into()),
        reason: "init dev".into(),
    }))
    .await
    .unwrap();

    let blind_force =
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "dev".into(),
            commit_id: c1.clone(),
            expected_version: None,
            expected_commit_id: None,
            allow_non_fast_forward: true,
            initial_policy: None,
            description: None,
            reason: "blind rewind".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(blind_force.code(), Code::InvalidArgument, "{blind_force}");

    let pinned_rewind =
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "dev".into(),
            commit_id: c1.clone(),
            expected_version: Some(1),
            expected_commit_id: Some(c2.clone()),
            allow_non_fast_forward: true,
            initial_policy: None,
            description: None,
            reason: "pinned rewind".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(pinned_rewind.changed);
    assert_eq!(pinned_rewind.bookmark.unwrap().commit_id, c1);

    // 6. Test require_linear_history and reject_conflicted_commits using real merge commits.
    let side_repo = unique("bm-side");
    let side_ws = h.open(&project, &side_repo, &c1).await;
    let side_clean = h
        .commit_files(&side_ws, "side clean", vec![file_entry("c.txt", "side\n")])
        .await;
    let clean_merge =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: side_ws.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![c2.clone(), side_clean],
                message: "clean merge".into(),
                bookmark_name: String::new(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;

    // "dev" has require_linear_history=true -> rejects clean 2-parent merge.
    let linear_err =
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "dev".into(),
            commit_id: clean_merge,
            expected_version: Some(2),
            expected_commit_id: None,
            allow_non_fast_forward: false,
            initial_policy: None,
            description: None,
            reason: "merge blocked".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(linear_err.code(), Code::FailedPrecondition, "{linear_err}");

    // Build a genuinely conflicted merge commit: side1 edits a.txt="one", side2 edits a.txt="two".
    let ws_s1 = h.open(&project, &unique("bm-c1"), &c1).await;
    let s1 = h
        .commit_files(&ws_s1, "s1", vec![file_entry("a.txt", "one\n")])
        .await;
    let ws_s2 = h.open(&project, &unique("bm-c2"), &c1).await;
    let s2 = h
        .commit_files(&ws_s2, "s2", vec![file_entry("a.txt", "two\n")])
        .await;
    let conflicted_merge =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_s2,
            min_seq: 0,
            actions: vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![s1, s2],
                message: "conflicted merge".into(),
                bookmark_name: String::new(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;

    // "main" has reject_conflicted_commits=true -> rejects conflicted merge.
    let conflict_err =
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "main".into(),
            commit_id: conflicted_merge,
            expected_version: Some(2),
            expected_commit_id: None,
            allow_non_fast_forward: false,
            initial_policy: None,
            description: None,
            reason: "conflict blocked".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(
        conflict_err.code(),
        Code::FailedPrecondition,
        "{conflict_err}"
    );

    // 7. Deleting default bookmark is refused; switching default to "dev" with
    //    apply_mainline_policy=true hardens "dev" and allows deleting old "main" after relaxing.
    let del_main_err =
        h.bm.delete_global_bookmark(Request::new(DeleteGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "main".into(),
            expected_version: None,
            expected_commit_id: None,
            reason: "nope".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(
        del_main_err.code(),
        Code::FailedPrecondition,
        "{del_main_err}"
    );

    let bad_switch =
        h.bm.set_project_default_bookmark(Request::new(SetProjectDefaultBookmarkRequest {
            project_id: project.clone(),
            default_bookmark: "dev".into(),
            expected_default_bookmark: Some("wrong".into()),
            apply_mainline_policy: true,
        }))
        .await
        .unwrap_err();
    assert_eq!(bad_switch.code(), Code::FailedPrecondition);

    let switched =
        h.bm.set_project_default_bookmark(Request::new(SetProjectDefaultBookmarkRequest {
            project_id: project.clone(),
            default_bookmark: "dev".into(),
            expected_default_bookmark: Some("main".into()),
            apply_mainline_policy: true,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(switched.previous_default_bookmark, "main");
    assert_eq!(switched.default_bookmark, "dev");
    assert!(switched.initialized);
    let dev_bm = switched.bookmark.unwrap();
    assert!(dev_bm.is_default);
    assert!(dev_bm.policy.unwrap().fast_forward_only);
    assert!(dev_bm.policy.unwrap().disallow_delete);

    // Relax "main" policy and delete it.
    let relaxed =
        h.bm.update_global_bookmark_policy(Request::new(UpdateGlobalBookmarkPolicyRequest {
            project_id: project.clone(),
            name: "main".into(),
            policy: Some(GlobalBookmarkPolicy::default()),
            description: Some("retired main".into()),
            expected_version: Some(2),
            reason: "retire".into(),
        }))
        .await
        .unwrap()
        .into_inner()
        .bookmark
        .unwrap();
    assert_eq!(relaxed.version, 3);
    assert!(!relaxed.is_default);

    let del_resp =
        h.bm.delete_global_bookmark(Request::new(DeleteGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "main".into(),
            expected_version: Some(3),
            expected_commit_id: Some(c2.clone()),
            reason: "cleanup".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(del_resp.deleted);
    assert_eq!(del_resp.tombstone_version, 4);

    // History reverse pagination on "main" returns versions [4, 3, 2, 1] with valid UUIDv4 IDs.
    let h1 =
        h.bm.list_global_bookmark_history(Request::new(ListGlobalBookmarkHistoryRequest {
            project_id: project.clone(),
            name: "main".into(),
            page_size: 2,
            before_version: 0,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        h1.entries.iter().map(|e| e.version).collect::<Vec<_>>(),
        vec![4, 3]
    );
    assert_eq!(
        h1.entries[0].event_kind,
        GlobalBookmarkEventKind::Delete as i32
    );
    assert_eq!(h1.next_before_version, 3);
    for entry in &h1.entries {
        assert!(
            uuid::Uuid::parse_str(&entry.entry_id).is_ok(),
            "entry_id must be valid UUID: {}",
            entry.entry_id
        );
    }

    let h2 =
        h.bm.list_global_bookmark_history(Request::new(ListGlobalBookmarkHistoryRequest {
            project_id: project.clone(),
            name: "main".into(),
            page_size: 2,
            before_version: h1.next_before_version,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        h2.entries.iter().map(|e| e.version).collect::<Vec<_>>(),
        vec![2, 1]
    );
    assert_eq!(h2.next_before_version, 0);

    // Seed prefix bookmarks and test ListGlobalBookmarks pagination.
    for name in ["release/1", "release/2", "release/3"] {
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: name.into(),
            commit_id: c1.clone(),
            expected_version: Some(0),
            expected_commit_id: None,
            allow_non_fast_forward: false,
            initial_policy: None,
            description: None,
            reason: "seed".into(),
        }))
        .await
        .unwrap();
    }
    let p1 =
        h.bm.list_global_bookmarks(Request::new(ListGlobalBookmarksRequest {
            project_id: project.clone(),
            prefix: "release/".into(),
            page_size: 2,
            page_token: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(p1.default_bookmark, "dev");
    assert_eq!(
        p1.bookmarks
            .iter()
            .map(|b| b.name.as_str())
            .collect::<Vec<_>>(),
        vec!["release/1", "release/2"]
    );
    assert!(!p1.next_page_token.is_empty());

    let p2 =
        h.bm.list_global_bookmarks(Request::new(ListGlobalBookmarksRequest {
            project_id: project.clone(),
            prefix: "release/".into(),
            page_size: 2,
            page_token: p1.next_page_token,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        p2.bookmarks
            .iter()
            .map(|b| b.name.as_str())
            .collect::<Vec<_>>(),
        vec!["release/3"]
    );
    assert!(p2.next_page_token.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bookmarks_lifecycle_and_policies_on_memory_store() {
    let h = new_harness(Arc::new(CompositeStore::in_memory()));
    exercise_lifecycle_and_policies(&h).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bookmarks_lifecycle_and_policies_on_sqlite_store() {
    let dir = tempfile::tempdir().unwrap();
    let meta = SqliteMetadataStore::open(&dir.path().join("bm.db")).unwrap();
    let store = Arc::new(CompositeStore::new(
        Arc::new(meta),
        Arc::new(MemoryBlobStore::new()),
    ));
    let h = new_harness(store);
    exercise_lifecycle_and_policies(&h).await;
}

async fn exercise_land_commit_and_concurrency(h: &BookmarkHarness) {
    let project = unique("land-proj");

    // Seed repo A and initialize project main via LandCommit.
    let ws_a = h.open(&project, &unique("repo-a"), "").await;
    let base = h
        .commit_files(
            &ws_a,
            "initial base",
            vec![file_entry("shared.txt", "v1\n")],
        )
        .await;
    let init_land =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: base.clone(),
            target_bookmark: String::new(),
            rebase: false,
            expected_base_commit_id: Some(String::new()),
            reason: "bootstrap main".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(init_land.changed);
    assert!(!init_land.rebased);
    assert_eq!(init_land.landed_commit_id, base);
    assert_eq!(init_land.bookmark.as_ref().unwrap().name, "main");
    assert_eq!(init_land.bookmark.as_ref().unwrap().version, 1);

    // Repeating LandCommit at the exact tip is an idempotent no-op.
    let noop_land =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: base.clone(),
            target_bookmark: "main".into(),
            rebase: true,
            expected_base_commit_id: None,
            reason: "noop".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(!noop_land.changed);
    assert!(!noop_land.rebased);

    // Fast-forward land from repo A.
    let ff_commit = h
        .commit_files(&ws_a, "ff change", vec![file_entry("from_a.txt", "a\n")])
        .await;
    let ff_land =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: ff_commit.clone(),
            target_bookmark: String::new(),
            rebase: false,
            expected_base_commit_id: Some(base.clone()),
            reason: "fast forward".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(ff_land.changed);
    assert!(!ff_land.rebased);
    assert_eq!(ff_land.rebased_commit_count, 0);
    assert_eq!(ff_land.landed_commit_id, ff_commit);

    // Sibling repo B starts from stale `base`, writes a 2-commit linear stack on disjoint files.
    let ws_b = h.open(&project, &unique("repo-b"), &base).await;
    let _b1 = h
        .commit_files(&ws_b, "b1", vec![file_entry("from_b1.txt", "b1\n")])
        .await;
    let b2 = h
        .commit_files(&ws_b, "b2", vec![file_entry("from_b2.txt", "b2\n")])
        .await;

    // Without rebase=true, non-FF LandCommit fails FAILED_PRECONDITION.
    let no_rebase_err =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: b2.clone(),
            target_bookmark: String::new(),
            rebase: false,
            expected_base_commit_id: None,
            reason: "needs rebase".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(no_rebase_err.code(), Code::FailedPrecondition);

    // With wrong expected_base_commit_id, LandCommit fails FAILED_PRECONDITION even with rebase=true.
    let wrong_base_err =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: b2.clone(),
            target_bookmark: String::new(),
            rebase: true,
            expected_base_commit_id: Some(base.clone()),
            reason: "stale expected base".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(wrong_base_err.code(), Code::FailedPrecondition);

    // Server-side conflict-free rebase of 2-commit stack onto moved main.
    let stack_land =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: b2.clone(),
            target_bookmark: String::new(),
            rebase: true,
            expected_base_commit_id: None,
            reason: "land 2-commit stack".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(stack_land.changed);
    assert!(stack_land.rebased);
    assert_eq!(stack_land.rebased_commit_count, 2);
    assert_eq!(stack_land.original_commit_id, b2);
    assert_ne!(stack_land.landed_commit_id, b2);
    let main_after_stack = stack_land.landed_commit_id.clone();

    let files_after_stack = h.checkout_files(&project, &main_after_stack).await;
    assert_eq!(
        files_after_stack,
        BTreeSet::from([
            ("from_a.txt".into(), "a\n".into()),
            ("from_b1.txt".into(), "b1\n".into()),
            ("from_b2.txt".into(), "b2\n".into()),
            ("shared.txt".into(), "v1\n".into()),
        ])
    );

    // Conflict rejection: repo C edits shared.txt off `base` after main already changed shared.txt.
    let ws_a2 = h
        .open(&project, &unique("repo-a2"), &main_after_stack)
        .await;
    let main_mod_shared = h
        .commit_files(
            &ws_a2,
            "modify shared on main",
            vec![file_entry("shared.txt", "main-v2\n")],
        )
        .await;
    let landed_shared =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: main_mod_shared.clone(),
            target_bookmark: String::new(),
            rebase: false,
            expected_base_commit_id: None,
            reason: "update shared".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    let tip_before_conflict = landed_shared.landed_commit_id;
    let ver_before_conflict = landed_shared.bookmark.unwrap().version;

    let ws_c = h.open(&project, &unique("repo-c"), &base).await;
    let conflict_commit = h
        .commit_files(
            &ws_c,
            "conflicting shared edit",
            vec![file_entry("shared.txt", "agent-c-v2\n")],
        )
        .await;
    let conflict_err =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: conflict_commit,
            target_bookmark: String::new(),
            rebase: true,
            expected_base_commit_id: None,
            reason: "should conflict".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(conflict_err.code(), Code::FailedPrecondition);
    assert!(
        conflict_err.message().contains("shared.txt"),
        "conflict error must list conflicting path: {}",
        conflict_err.message()
    );
    let main_unchanged =
        h.bm.get_project_main(Request::new(GetProjectMainRequest {
            project_id: project.clone(),
        }))
        .await
        .unwrap()
        .into_inner()
        .bookmark
        .unwrap();
    assert_eq!(main_unchanged.commit_id, tip_before_conflict);
    assert_eq!(main_unchanged.version, ver_before_conflict);

    // Concurrent LandCommit race convergence: 4 sibling agents commit disjoint files off the
    // exact same base and land concurrently with rebase=true; all 4 must converge cleanly!
    let mut agent_commits = Vec::new();
    for i in 0..4 {
        let ws_agent = h
            .open(
                &project,
                &unique(&format!("agent-{i}")),
                &tip_before_conflict,
            )
            .await;
        let cid = h
            .commit_files(
                &ws_agent,
                &format!("agent {i} work"),
                vec![file_entry(
                    &format!("agent_{i}.txt"),
                    &format!("done-{i}\n"),
                )],
            )
            .await;
        agent_commits.push(cid);
    }

    let results =
        futures::future::join_all(agent_commits.into_iter().enumerate().map(|(i, cid)| {
            let bm = h.bm.clone();
            let proj = project.clone();
            async move {
                bm.land_commit(Request::new(LandCommitRequest {
                    project_id: proj,
                    commit_id: cid,
                    target_bookmark: String::new(),
                    rebase: true,
                    expected_base_commit_id: None,
                    reason: format!("concurrent agent {i}"),
                }))
                .await
            }
        }))
        .await;

    let mut rebased_winners = 0usize;
    for (i, res) in results.into_iter().enumerate() {
        let resp = res
            .unwrap_or_else(|e| panic!("concurrent agent {i} LandCommit failed: {e}"))
            .into_inner();
        assert!(resp.changed);
        if resp.rebased {
            rebased_winners += 1;
        }
    }
    assert!(
        rebased_winners >= 3,
        "at least 3 of 4 concurrent racers should rebase onto winners, got {rebased_winners}"
    );

    let final_main =
        h.bm.get_project_main(Request::new(GetProjectMainRequest {
            project_id: project.clone(),
        }))
        .await
        .unwrap()
        .into_inner()
        .bookmark
        .unwrap();
    assert_eq!(final_main.version, ver_before_conflict + 4);

    let final_files = h.checkout_files(&project, &final_main.commit_id).await;
    for i in 0..4 {
        assert!(
            final_files.contains(&(format!("agent_{i}.txt"), format!("done-{i}\n"))),
            "missing agent_{i}.txt in final main tree: {final_files:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn land_commit_and_concurrent_race_on_memory_store() {
    let h = new_harness(Arc::new(CompositeStore::in_memory()));
    exercise_land_commit_and_concurrency(&h).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn land_commit_and_concurrent_race_on_sqlite_store() {
    let dir = tempfile::tempdir().unwrap();
    let meta = SqliteMetadataStore::open(&dir.path().join("land.db")).unwrap();
    let store = Arc::new(CompositeStore::new(
        Arc::new(meta),
        Arc::new(MemoryBlobStore::new()),
    ));
    let h = new_harness(store);
    exercise_land_commit_and_concurrency(&h).await;
}

async fn exercise_project_main_workspace_integration(h: &BookmarkHarness) {
    let project = unique("trunk-proj");
    let root_hex = "0".repeat(40);
    let repo_a = unique("repo-a");
    let repo_b = unique("repo-b");

    // Before main is initialized, OpenWorkspace starts on root and trunk() resolves to root.
    let ws_a = h.open(&project, &repo_a, "").await;
    let show_pre = h.query(&ws_a, "show", &["@", "--no-patch"]).await;
    assert_eq!(show_field(&show_pre, "Parents:"), root_hex);
    let pre_trunk =
        h.ws.query(Request::new(QueryRequest {
            workspace_id: ws_a.clone(),
            min_seq: 0,
            command: "revset".into(),
            args: vec!["trunk()".into()],
            max_bytes: 0,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(pre_trunk.resolved_commit_ids, vec![root_hex.clone()]);

    // Create c1 -> c2 in repo A and land c2 as project main.
    let c1 = h
        .commit_files(&ws_a, "c1", vec![file_entry("base.txt", "1\n")])
        .await;
    let c2 = h
        .commit_files(&ws_a, "c2", vec![file_entry("main.txt", "2\n")])
        .await;
    h.bm.land_commit(Request::new(LandCommitRequest {
        project_id: project.clone(),
        commit_id: c2.clone(),
        target_bookmark: String::new(),
        rebase: false,
        expected_base_commit_id: None,
        reason: "init main".into(),
    }))
    .await
    .unwrap();

    // Opening a brand-new workspace in sibling repo B with empty base_commit_id starts on main.
    let ws_b = h.open(&project, &repo_b, "").await;
    let show_b_parent = h.query(&ws_b, "show", &["@-", "--no-patch"]).await;
    assert_eq!(
        show_field(&show_b_parent, "Commit ID:"),
        c2,
        "sibling workspace must open on project main ({c2}), got:\n{show_b_parent}"
    );

    // Create a local commit in repo B on top of main.
    let local_b = h
        .commit_files(&ws_b, "local work", vec![file_entry("b.txt", "work\n")])
        .await;

    // Query evaluates trunk(), trunk()..@, immutable(), and mutable() accurately across repos.
    let trunk_log = h
        .query(&ws_b, "log", &["--no-graph", "-r", "trunk()"])
        .await;
    assert!(
        trunk_log.contains(&c2[..8]),
        "trunk() must resolve to project main {c2}: {trunk_log}"
    );

    let pending_log = h
        .query(&ws_b, "log", &["--no-graph", "-r", "trunk()..@"])
        .await;
    assert!(pending_log.contains(&local_b[..8]), "{pending_log}");
    assert!(!pending_log.contains(&c2[..8]), "{pending_log}");

    let immut_log = h
        .query(&ws_b, "log", &["--no-graph", "-r", "immutable()"])
        .await;
    assert!(immut_log.contains(&c2[..8]), "{immut_log}");
    assert!(immut_log.contains(&c1[..8]), "{immut_log}");
    assert!(!immut_log.contains(&local_b[..8]), "{immut_log}");

    let mut_log = h
        .query(&ws_b, "log", &["--no-graph", "-r", "mutable()"])
        .await;
    assert!(mut_log.contains(&local_b[..8]), "{mut_log}");
    assert!(!mut_log.contains(&c2[..8]), "{mut_log}");
    assert!(!mut_log.contains(&c1[..8]), "{mut_log}");

    // Even when repo A advances project main to c3 outside repo B's local heads,
    // repo B's trunk() immediately resolves to c3 via GlobalBookmarks + ServerIndex.
    let c3 = h
        .commit_files(&ws_a, "c3 on main", vec![file_entry("c3.txt", "3\n")])
        .await;
    h.bm.land_commit(Request::new(LandCommitRequest {
        project_id: project.clone(),
        commit_id: c3.clone(),
        target_bookmark: String::new(),
        rebase: false,
        expected_base_commit_id: Some(c2.clone()),
        reason: "advance main to c3".into(),
    }))
    .await
    .unwrap();
    let trunk_after_c3 = h
        .query(&ws_b, "log", &["--no-graph", "-r", "trunk()"])
        .await;
    assert!(
        trunk_after_c3.contains(&c3[..8]),
        "trunk() in sibling repo B must immediately track new project main {c3}: {trunk_after_c3}"
    );

    // Explicit OpenWorkspace(base_commit_id = "trunk()") boots on c3.
    let ws_c = h.open(&project, &unique("repo-c"), "trunk()").await;
    let show_c_parent = h.query(&ws_c, "show", &["@-", "--no-patch"]).await;
    assert_eq!(show_field(&show_c_parent, "Commit ID:"), c3);

    // Checkout(to_commit_id = "trunk()") resolves c3 via revset evaluation with repo_id.
    let co_trunk =
        h.ws.checkout(Request::new(CheckoutRequest {
            project_id: project.clone(),
            repo_id: repo_b.clone(),
            from_tree_id: String::new(),
            to_commit_id: "trunk()".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(co_trunk.commit_id, c3);
    assert!(
        co_trunk
            .changes
            .iter()
            .any(|e| e.path == "c3.txt" && e.content == b"3\n"),
        "Checkout(trunk()) must materialize c3.txt, got {:?}",
        co_trunk.changes
    );

    // A local bookmark named `<trunk_hex>` must NOT shadow trunk(), immutable_heads(),
    // immutable(), or mutable().
    h.ws.run_actions(Request::new(RunActionsRequest {
        workspace_id: ws_b.clone(),
        min_seq: 0,
        actions: vec![act(action::Action::BookmarkSet(BookmarkSetAction {
            name: c3.clone(),
            revision: local_b.clone(),
            allow_backwards: true,
        }))],
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    }))
    .await
    .unwrap();

    let eval_revset = |ws_id: &str, expr: &str| {
        let ws_id = ws_id.to_string();
        let expr = expr.to_string();
        async move {
            h.ws.query(Request::new(QueryRequest {
                workspace_id: ws_id,
                min_seq: 0,
                command: "revset".into(),
                args: vec![expr],
                max_bytes: 0,
                inline_changes: vec![],
                expected_wc_commit_id: String::new(),
            }))
            .await
            .unwrap()
            .into_inner()
            .resolved_commit_ids
        }
    };

    assert_eq!(eval_revset(&ws_b, "trunk()").await, vec![c3.clone()]);
    assert_eq!(
        eval_revset(&ws_b, "immutable_heads()").await,
        vec![c3.clone()]
    );
    let immut_ids = eval_revset(&ws_b, "immutable()").await;
    assert!(immut_ids.contains(&c3), "{immut_ids:?}");
    assert!(immut_ids.contains(&c2), "{immut_ids:?}");
    assert!(immut_ids.contains(&c1), "{immut_ids:?}");
    assert!(immut_ids.contains(&root_hex), "{immut_ids:?}");
    assert!(!immut_ids.contains(&local_b), "{immut_ids:?}");
    let mut_ids = eval_revset(&ws_b, "mutable()").await;
    assert!(mut_ids.contains(&local_b), "{mut_ids:?}");
    assert!(!mut_ids.contains(&c3), "{mut_ids:?}");
    assert!(!mut_ids.contains(&c2), "{mut_ids:?}");

    // Helper asserting that an action on ws_b fails with FAILED_PRECONDITION.
    let assert_rejected = |ws_id: &str, a: action::Action, label: &'static str| {
        let ws_id = ws_id.to_string();
        async move {
            let err =
                h.ws.run_actions(Request::new(RunActionsRequest {
                    workspace_id: ws_id,
                    min_seq: 0,
                    actions: vec![act(a)],
                    inline_changes: vec![],
                    expected_wc_commit_id: String::new(),
                }))
                .await
                .unwrap_err();
            assert_eq!(
                err.code(),
                Code::FailedPrecondition,
                "{label} must reject immutable ::trunk() mutation: {err}"
            );
        }
    };

    // RunActions refuses to describe, abandon, edit, rebase, squash, or restore into ::trunk().
    assert_rejected(
        &ws_b,
        action::Action::Describe(DescribeAction {
            revision: "trunk()".into(),
            message: "tamper trunk".into(),
        }),
        "Describe(trunk())",
    )
    .await;
    assert_rejected(
        &ws_b,
        action::Action::Abandon(AbandonAction {
            revisions: vec![c1.clone()],
        }),
        "Abandon(c1)",
    )
    .await;
    assert_rejected(
        &ws_b,
        action::Action::Edit(EditAction {
            revision: "trunk()".into(),
        }),
        "Edit(trunk())",
    )
    .await;
    assert_rejected(
        &ws_b,
        action::Action::Edit(EditAction {
            revision: c1.clone(),
        }),
        "Edit(c1)",
    )
    .await;
    assert_rejected(
        &ws_b,
        action::Action::Rebase(RebaseAction {
            revisions: vec![c2.clone()],
            destinations: vec!["root()".into()],
            ..Default::default()
        }),
        "Rebase(revisions=c2)",
    )
    .await;
    assert_rejected(
        &ws_b,
        action::Action::Rebase(RebaseAction {
            sources: vec![c2.clone()],
            destinations: vec!["root()".into()],
            ..Default::default()
        }),
        "Rebase(sources=c2)",
    )
    .await;
    assert_rejected(
        &ws_b,
        action::Action::Rebase(RebaseAction {
            revisions: vec![local_b.clone()],
            insert_before: vec![c2.clone()],
            ..Default::default()
        }),
        "Rebase(insert_before=c2)",
    )
    .await;
    assert_rejected(
        &ws_b,
        action::Action::Rebase(RebaseAction {
            revisions: vec![local_b.clone()],
            insert_after: vec![c1.clone()],
            ..Default::default()
        }),
        "Rebase(insert_after=c1 with immutable child c2)",
    )
    .await;
    assert_rejected(
        &ws_b,
        action::Action::Squash(SquashAction {
            sources: vec!["trunk()".into()],
            destination: local_b.clone(),
            ..Default::default()
        }),
        "Squash(sources=trunk())",
    )
    .await;
    assert_rejected(
        &ws_b,
        action::Action::Squash(SquashAction {
            sources: vec![local_b.clone()],
            destination: "trunk()".into(),
            ..Default::default()
        }),
        "Squash(destination=trunk())",
    )
    .await;
    assert_rejected(
        &ws_b,
        action::Action::Restore(RestoreAction {
            from_revision: local_b.clone(),
            into_revision: "trunk()".into(),
            paths: vec![],
        }),
        "Restore(into_revision=trunk())",
    )
    .await;
    assert_rejected(
        &ws_b,
        action::Action::Abandon(AbandonAction {
            revisions: vec![local_b.clone(), c1.clone()],
        }),
        "Abandon(disconnected roots: mutable local_b + immutable c1)",
    )
    .await;
    assert_rejected(
        &ws_b,
        action::Action::Abandon(AbandonAction {
            revisions: vec![c1.clone(), c2.clone()],
        }),
        "Abandon(contiguous immutable stack c1..c2)",
    )
    .await;

    // RestoreAction reading FROM trunk() into mutable `@` is allowed and copies c3.txt.
    let restore_resp =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_b.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Restore(RestoreAction {
                from_revision: "trunk()".into(),
                into_revision: "@".into(),
                paths: vec!["c3.txt".into()],
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    let restored_files = h.checkout_files(&project, &restore_resp.wc_commit_id).await;
    assert!(
        restored_files.contains(&("c3.txt".into(), "3\n".into())),
        "Restore(from=trunk()) must copy c3.txt into @, got {restored_files:?}"
    );

    // Rebase(revisions=[local_b], destinations=["trunk()"]) succeeds even though c3 was landed
    // in sibling repo A outside repo B's local View.head_ids.
    let rebase_resp =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_b.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Rebase(RebaseAction {
                revisions: vec![local_b.clone()],
                destinations: vec!["trunk()".into()],
                ..Default::default()
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(
        rebase_resp.conflicted_paths.is_empty(),
        "Rebase onto sibling trunk() must succeed cleanly, got conflicts {:?}",
        rebase_resp.conflicted_paths
    );
    let rebased_ids = eval_revset(&ws_b, "children(trunk()) & mutable()").await;
    assert_eq!(
        rebased_ids.len(),
        1,
        "expected exactly one rebased local_b child of trunk(), got {rebased_ids:?}"
    );
    let rebased_local_b = rebased_ids[0].clone();
    assert_ne!(rebased_local_b, local_b);
    let show_rebased = h
        .query(&ws_b, "show", &[&rebased_local_b, "--no-patch"])
        .await;
    assert_eq!(
        show_field(&show_rebased, "Parents:"),
        c3,
        "rebased local_b must parent on trunk() ({c3}), got:\n{show_rebased}"
    );
    let rebased_files = h.checkout_files(&project, &rebased_local_b).await;
    assert!(rebased_files.contains(&("b.txt".into(), "work\n".into())));
    assert!(rebased_files.contains(&("c3.txt".into(), "3\n".into())));

    // When `@` itself lands onto project main, inline_changes snapshotting on RunActions/Query
    // and both direct and path-filtered CommitAction must refuse to mutate `@`.
    let c4_wc =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_a.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![file_entry("landed_wc.txt", "v1\n")],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .wc_commit_id;
    h.bm.land_commit(Request::new(LandCommitRequest {
        project_id: project.clone(),
        commit_id: c4_wc.clone(),
        target_bookmark: String::new(),
        rebase: false,
        expected_base_commit_id: Some(c3.clone()),
        reason: "land active @ onto main".into(),
    }))
    .await
    .unwrap();

    // Open a workspace while main is at c4_wc so we can verify empty vs explicit "trunk()"
    // reopen behavior once main advances again below.
    let repo_reopen = unique("repo-reopen");
    let reopen_initial =
        h.ws.open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project.clone(),
            repo_id: repo_reopen.clone(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    let ws_reopen = reopen_initial.workspace_id;
    let reopen_wc_before = reopen_initial.wc_commit_id;
    let show_reopen_parent = h.query(&ws_reopen, "show", &["@-", "--no-patch"]).await;
    assert_eq!(show_field(&show_reopen_parent, "Commit ID:"), c4_wc);

    // Merge(parent_revisions=["@", "trunk()"]) in repo B succeeds when trunk() was advanced to
    // c4_wc in sibling repo A outside repo B's local View.head_ids.
    let ws_b_before_merge =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_b.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![file_entry("ws_b_side.txt", "side-b\n")],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .wc_commit_id;
    let merge_resp =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_b.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec!["@".into(), "trunk()".into()],
                message: "merge sibling trunk".into(),
                bookmark_name: String::new(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(
        merge_resp.conflicted_paths.is_empty(),
        "Merge([@, trunk()]) must succeed cleanly, got conflicts {:?}",
        merge_resp.conflicted_paths
    );
    let merge_commit = merge_resp.created_commit_id;
    let show_merge = h.query(&ws_b, "show", &[&merge_commit, "--no-patch"]).await;
    assert_eq!(
        show_field(&show_merge, "Parents:"),
        format!("{ws_b_before_merge} {c4_wc}"),
        "Merge([@, trunk()]) must parent on [@, trunk()], got:\n{show_merge}"
    );
    let merged_files = h.checkout_files(&project, &merge_commit).await;
    assert!(merged_files.contains(&("ws_b_side.txt".into(), "side-b\n".into())));
    assert!(merged_files.contains(&("landed_wc.txt".into(), "v1\n".into())));

    // While ws_a's `@` is immutable (c4_wc == trunk()), read-only Query (both non-revset
    // status/op log and revset log) and empty RunActions still succeed.
    let status_immut =
        h.ws.query(Request::new(QueryRequest {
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
    assert_eq!(status_immut.wc_commit_id, c4_wc);
    let oplog_immut = h.query(&ws_a, "op log", &["-n", "2"]).await;
    assert!(!oplog_immut.is_empty());
    let log_immut = h
        .query(&ws_a, "log", &["--no-graph", "-r", "trunk()"])
        .await;
    assert!(log_immut.contains(&c4_wc[..8]), "{log_immut}");
    let noop_ra =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_a.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(noop_ra.wc_commit_id, c4_wc);

    let snap_ra_err =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_a.clone(),
            min_seq: 0,
            actions: vec![],
            inline_changes: vec![file_entry("landed_wc.txt", "tamper\n")],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(
        snap_ra_err.code(),
        Code::FailedPrecondition,
        "RunActions inline_changes snapshot onto immutable @ must fail: {snap_ra_err}"
    );

    let snap_q_err =
        h.ws.query(Request::new(QueryRequest {
            workspace_id: ws_a.clone(),
            min_seq: 0,
            command: "status".into(),
            args: vec![],
            max_bytes: 0,
            inline_changes: vec![file_entry("landed_wc.txt", "tamper\n")],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(
        snap_q_err.code(),
        Code::FailedPrecondition,
        "Query inline_changes snapshot onto immutable @ must fail: {snap_q_err}"
    );

    assert_rejected(
        &ws_a,
        action::Action::Commit(CommitAction {
            message: "direct commit without inline on trunk".into(),
            paths: vec![],
        }),
        "direct CommitAction (no inline_changes) on immutable @",
    )
    .await;

    let direct_commit_err =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_a.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Commit(CommitAction {
                message: "direct commit on trunk".into(),
                paths: vec![],
            }))],
            inline_changes: vec![file_entry("landed_wc.txt", "tamper\n")],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(
        direct_commit_err.code(),
        Code::FailedPrecondition,
        "direct CommitAction on immutable @ must fail: {direct_commit_err}"
    );

    assert_rejected(
        &ws_a,
        action::Action::Commit(CommitAction {
            message: "path commit on trunk".into(),
            paths: vec!["landed_wc.txt".into()],
        }),
        "path-filtered CommitAction on immutable @",
    )
    .await;

    // Recover ws_a from its landed immutable `@` via New(parent_revisions=["@"]), then verify
    // the new `@` is mutable by committing and landing c5 onto main.
    let recover_resp =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_a.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::New(NewAction {
                parent_revisions: vec!["@".into()],
                message: String::new(),
                no_edit: false,
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_ne!(recover_resp.wc_commit_id, c4_wc);
    let show_recovered_parent = h.query(&ws_a, "show", &["@-", "--no-patch"]).await;
    assert_eq!(show_field(&show_recovered_parent, "Commit ID:"), c4_wc);
    let c5 = h
        .commit_files(
            &ws_a,
            "c5 after recovery",
            vec![file_entry("recovered.txt", "ok\n")],
        )
        .await;
    h.bm.land_commit(Request::new(LandCommitRequest {
        project_id: project.clone(),
        commit_id: c5.clone(),
        target_bookmark: String::new(),
        rebase: false,
        expected_base_commit_id: Some(c4_wc.clone()),
        reason: "advance main to c5".into(),
    }))
    .await
    .unwrap();

    // After main advances to c5, reopening an existing workspace with base_commit_id="" keeps
    // its existing `@`, whereas base_commit_id="trunk()" creates a new `@` on updated trunk()
    // (and a subsequent "trunk()" reopen reuses that fresh mutable empty `@`).
    let reopen_empty =
        h.ws.open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project.clone(),
            repo_id: repo_reopen.clone(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        reopen_empty.wc_commit_id, reopen_wc_before,
        "empty-base OpenWorkspace must keep existing @"
    );
    let show_reopen_still_c4 = h.query(&ws_reopen, "show", &["@-", "--no-patch"]).await;
    assert_eq!(show_field(&show_reopen_still_c4, "Commit ID:"), c4_wc);

    let reopen_trunk =
        h.ws.open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project.clone(),
            repo_id: repo_reopen.clone(),
            name: "default".into(),
            base_commit_id: "trunk()".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_ne!(
        reopen_trunk.wc_commit_id, reopen_wc_before,
        "OpenWorkspace(trunk()) must create a new @ on updated trunk()"
    );
    let show_reopen_c5 = h.query(&ws_reopen, "show", &["@-", "--no-patch"]).await;
    assert_eq!(show_field(&show_reopen_c5, "Commit ID:"), c5);
    let reopen_files = h.checkout_files(&project, &reopen_trunk.wc_commit_id).await;
    assert!(reopen_files.contains(&("recovered.txt".into(), "ok\n".into())));

    let reopen_trunk_again =
        h.ws.open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project.clone(),
            repo_id: repo_reopen.clone(),
            name: "default".into(),
            base_commit_id: "trunk()".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        reopen_trunk_again.wc_commit_id, reopen_trunk.wc_commit_id,
        "OpenWorkspace(trunk()) must reuse an already-mutable empty @ on trunk()"
    );

    // Abandoning two disconnected mutable roots succeeds (exercises the multi-root intersection
    // check in reject_if_any_immutable_commit returning no immutable hit).
    let m1 = h
        .commit_files(&ws_reopen, "m1", vec![file_entry("m1.txt", "1\n")])
        .await;
    h.ws.run_actions(Request::new(RunActionsRequest {
        workspace_id: ws_reopen.clone(),
        min_seq: 0,
        actions: vec![act(action::Action::New(NewAction {
            parent_revisions: vec!["trunk()".into()],
            message: String::new(),
            no_edit: false,
        }))],
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    }))
    .await
    .unwrap();
    let m2 = h
        .commit_files(&ws_reopen, "m2", vec![file_entry("m2.txt", "2\n")])
        .await;
    h.ws.run_actions(Request::new(RunActionsRequest {
        workspace_id: ws_reopen.clone(),
        min_seq: 0,
        actions: vec![act(action::Action::Abandon(AbandonAction {
            revisions: vec![m1, m2],
        }))],
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    }))
    .await
    .unwrap();

    // OpenWorkspace(base_commit_id = ...) must NOT reuse an empty `@` that was landed onto main.
    let repo_empty_land = unique("repo-empty-land");
    let opened_empty =
        h.ws.open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project.clone(),
            repo_id: repo_empty_land.clone(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    let ws_empty_land = opened_empty.workspace_id;
    let empty_wc_id = opened_empty.wc_commit_id;
    h.bm.land_commit(Request::new(LandCommitRequest {
        project_id: project.clone(),
        commit_id: empty_wc_id.clone(),
        target_bookmark: String::new(),
        rebase: false,
        expected_base_commit_id: Some(c5.clone()),
        reason: "land empty @ onto main".into(),
    }))
    .await
    .unwrap();
    let reopen_not_immut =
        h.ws.open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project.clone(),
            repo_id: repo_empty_land.clone(),
            name: "default".into(),
            base_commit_id: c5.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_ne!(
        reopen_not_immut.wc_commit_id, empty_wc_id,
        "OpenWorkspace(base_commit_id) must not reuse an immutable empty @"
    );
    let show_new_empty_parent = h.query(&ws_empty_land, "show", &["@-", "--no-patch"]).await;
    assert_eq!(show_field(&show_new_empty_parent, "Commit ID:"), c5);
    assert_eq!(
        eval_revset(&ws_empty_land, "trunk()").await,
        vec![empty_wc_id]
    );
    h.ws.run_actions(Request::new(RunActionsRequest {
        workspace_id: ws_empty_land,
        min_seq: 0,
        actions: vec![],
        inline_changes: vec![file_entry("fresh_mutable.txt", "ok\n")],
        expected_wc_commit_id: String::new(),
    }))
    .await
    .unwrap();

    // Switching the project default bookmark via SetProjectDefaultBookmark retargets
    // OpenWorkspace bootstrapping, trunk() resolution, and ::trunk() immutability guards.
    let rel1 = h
        .commit_files(
            &ws_c,
            "release branch commit",
            vec![file_entry("rel.txt", "r1\n")],
        )
        .await;
    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "release".into(),
        commit_id: rel1.clone(),
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: None,
        description: Some("custom default".into()),
        reason: "init release".into(),
    }))
    .await
    .unwrap();
    h.bm.set_project_default_bookmark(Request::new(SetProjectDefaultBookmarkRequest {
        project_id: project.clone(),
        default_bookmark: "release".into(),
        expected_default_bookmark: Some("main".into()),
        apply_mainline_policy: true,
    }))
    .await
    .unwrap();

    let ws_d = h.open(&project, &unique("repo-d"), "").await;
    let show_d_parent = h.query(&ws_d, "show", &["@-", "--no-patch"]).await;
    assert_eq!(show_field(&show_d_parent, "Commit ID:"), rel1);
    assert_eq!(eval_revset(&ws_b, "trunk()").await, vec![rel1.clone()]);
    assert_rejected(
        &ws_c,
        action::Action::Describe(DescribeAction {
            revision: rel1.clone(),
            message: "tamper release trunk".into(),
        }),
        "Describe(custom default bookmark)",
    )
    .await;
    // c4_wc (on old "main", not an ancestor of rel1) is now mutable again.
    h.ws.run_actions(Request::new(RunActionsRequest {
        workspace_id: ws_a,
        min_seq: 0,
        actions: vec![act(action::Action::Describe(DescribeAction {
            revision: c4_wc,
            message: "re-described after default switch".into(),
        }))],
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    }))
    .await
    .unwrap();

    // Rewriting mutable commit `rebased_local_b` still succeeds cleanly.
    h.ws.run_actions(Request::new(RunActionsRequest {
        workspace_id: ws_b,
        min_seq: 0,
        actions: vec![act(action::Action::Describe(DescribeAction {
            revision: rebased_local_b,
            message: "updated local work".into(),
        }))],
        inline_changes: vec![],
        expected_wc_commit_id: String::new(),
    }))
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn project_main_open_workspace_trunk_revsets_and_immutability_guards() {
    let h = new_harness(Arc::new(CompositeStore::in_memory()));
    exercise_project_main_workspace_integration(&h).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn project_main_open_workspace_trunk_revsets_and_immutability_guards_on_sqlite_store() {
    let dir = tempfile::tempdir().unwrap();
    let meta = SqliteMetadataStore::open(&dir.path().join("trunk.db")).unwrap();
    let store = Arc::new(CompositeStore::new(
        Arc::new(meta),
        Arc::new(MemoryBlobStore::new()),
    ));
    let h = new_harness(store);
    exercise_project_main_workspace_integration(&h).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn edit_sibling_descendant_of_landed_empty_wc_does_not_rewrite_trunk() {
    let h = new_harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("edit-landed-empty-proj");
    let ws_seed = h.open(&project, &unique("repo-seed"), "").await;
    let c5 = h
        .commit_files(&ws_seed, "c5", vec![file_entry("base.txt", "base\n")])
        .await;
    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "main".into(),
        commit_id: c5.clone(),
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: None,
        description: None,
        reason: "init main".into(),
    }))
    .await
    .unwrap();

    // repo_a has an empty, descriptionless @ on c5, which is then landed onto main.
    let opened_a =
        h.ws.open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: project.clone(),
            repo_id: unique("repo-a"),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    let ws_a = opened_a.workspace_id;
    let empty_wc = opened_a.wc_commit_id;
    h.bm.land_commit(Request::new(LandCommitRequest {
        project_id: project.clone(),
        commit_id: empty_wc.clone(),
        target_bookmark: String::new(),
        rebase: false,
        expected_base_commit_id: Some(c5.clone()),
        reason: "land empty_wc".into(),
    }))
    .await
    .unwrap();

    // Sibling repo_b lands c6 on top of empty_wc and creates a mutable child m.
    let ws_b = h.open(&project, &unique("repo-b"), "").await;
    let c6 = h
        .commit_files(&ws_b, "c6", vec![file_entry("c6.txt", "c6\n")])
        .await;
    h.bm.land_commit(Request::new(LandCommitRequest {
        project_id: project.clone(),
        commit_id: c6.clone(),
        target_bookmark: String::new(),
        rebase: false,
        expected_base_commit_id: Some(empty_wc.clone()),
        reason: "land c6".into(),
    }))
    .await
    .unwrap();
    let m = h
        .commit_files(&ws_b, "m", vec![file_entry("m.txt", "m\n")])
        .await;

    // Editing m from repo_a must not abandon empty_wc or rewrite c6 and m.
    let edit_resp =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_a.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Edit(EditAction {
                revision: m.clone(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(edit_resp.wc_commit_id, m);
    assert!(
        edit_resp.touched_commit_ids.is_empty(),
        "expected no rewritten commits, got {:?}",
        edit_resp.touched_commit_ids
    );

    let chain =
        h.ws.query(Request::new(QueryRequest {
            workspace_id: ws_a,
            min_seq: 0,
            command: "revset".into(),
            args: vec![format!("{c5}::@")],
            max_bytes: 0,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .resolved_commit_ids;
    assert_eq!(chain, vec![m, c6, empty_wc, c5]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn moving_off_landed_empty_wc_to_non_descendant_preserves_head() {
    let h = new_harness(Arc::new(CompositeStore::in_memory()));

    struct Case {
        project: String,
        repo_a: String,
        ws_a: String,
        c4: String,
        c5: String,
        sib1: String,
        sib2: String,
        empty_wc: String,
    }

    let setup = |label: &str, advance_trunk: bool| {
        let h = &h;
        let label = label.to_string();
        async move {
            let project = unique(&format!("landed-empty-{label}"));
            let ws_seed = h.open(&project, &unique("repo-seed"), "").await;
            let c4 = h
                .commit_files(&ws_seed, "c4", vec![file_entry("base.txt", "c4\n")])
                .await;
            let c5 = h
                .commit_files(&ws_seed, "c5", vec![file_entry("c5.txt", "c5\n")])
                .await;
            let ws_sib1 = h.open(&project, &unique("repo-sib1"), &c4).await;
            let sib1 = h
                .commit_files(&ws_sib1, "sib1", vec![file_entry("sib1.txt", "s1\n")])
                .await;
            let ws_sib2 = h.open(&project, &unique("repo-sib2"), &c4).await;
            let sib2 = h
                .commit_files(&ws_sib2, "sib2", vec![file_entry("sib2.txt", "s2\n")])
                .await;
            h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
                project_id: project.clone(),
                name: "main".into(),
                commit_id: c5.clone(),
                expected_version: Some(0),
                expected_commit_id: None,
                allow_non_fast_forward: false,
                initial_policy: None,
                description: None,
                reason: "init main".into(),
            }))
            .await
            .unwrap();

            let repo_a = unique("repo-a");
            let opened =
                h.ws.open_workspace(Request::new(OpenWorkspaceRequest {
                    project_id: project.clone(),
                    repo_id: repo_a.clone(),
                    name: "default".into(),
                    base_commit_id: String::new(),
                }))
                .await
                .unwrap()
                .into_inner();
            let ws_a = opened.workspace_id;
            let empty_wc = opened.wc_commit_id;
            h.bm.land_commit(Request::new(LandCommitRequest {
                project_id: project.clone(),
                commit_id: empty_wc.clone(),
                target_bookmark: String::new(),
                rebase: false,
                expected_base_commit_id: Some(c5.clone()),
                reason: "land empty_wc".into(),
            }))
            .await
            .unwrap();

            if advance_trunk {
                // Advance main from a sibling repo so empty_wc is a strict ancestor of trunk()
                // while remaining a head in repo_a's local view.
                let ws_adv = h.open(&project, &unique("repo-adv"), "").await;
                let c6 = h
                    .commit_files(&ws_adv, "c6", vec![file_entry("c6.txt", "c6\n")])
                    .await;
                h.bm.land_commit(Request::new(LandCommitRequest {
                    project_id: project.clone(),
                    commit_id: c6,
                    target_bookmark: String::new(),
                    rebase: false,
                    expected_base_commit_id: Some(empty_wc.clone()),
                    reason: "land c6".into(),
                }))
                .await
                .unwrap();
            }

            Case {
                project,
                repo_a,
                ws_a,
                c4,
                c5,
                sib1,
                sib2,
                empty_wc,
            }
        }
    };

    let check_head = |label: &str, case: &Case, new_wc: &str, expect_retained: bool| {
        let h = &h;
        let label = label.to_string();
        let project = case.project.clone();
        let repo_a = case.repo_a.clone();
        let ws_a = case.ws_a.clone();
        let empty_wc = case.empty_wc.clone();
        let new_wc = new_wc.to_string();
        async move {
            assert_ne!(new_wc, empty_wc, "{label}: expected @ to move off empty_wc");
            let visible_heads =
                h.ws.query(Request::new(QueryRequest {
                    workspace_id: ws_a,
                    min_seq: 0,
                    command: "revset".into(),
                    args: vec!["visible_heads()".into()],
                    max_bytes: 0,
                    inline_changes: vec![],
                    expected_wc_commit_id: String::new(),
                }))
                .await
                .unwrap()
                .into_inner()
                .resolved_commit_ids;
            let empty_wc_id = CommitId::from_bytes(&hex::decode(&empty_wc).unwrap());
            let ctx = RepoContext {
                store: Arc::clone(&h.store),
                project_id: project,
                repo_id: repo_a,
                identity: None,
                repo_cache: Arc::clone(&h.ws.inner.repo_cache),
                kill_switch: h.ws.inner.kill_switch.clone(),
                metrics: h.ws.inner.metrics.clone(),
            };
            let in_view_heads = run_jj_blocking(move || async move {
                let repo = ctx.load_at_single_head().await?;
                Ok(repo.view().store_view().head_ids.contains(&empty_wc_id))
            })
            .await
            .unwrap();
            let in_visible_heads = visible_heads.iter().any(|id| id == &empty_wc);
            let mut errs = Vec::new();
            if in_visible_heads != expect_retained {
                errs.push(format!(
                    "{label}: visible_heads() contains empty_wc={in_visible_heads} (expected {expect_retained}); heads={visible_heads:?}"
                ));
            }
            if in_view_heads != expect_retained {
                errs.push(format!(
                    "{label}: View.head_ids contains empty_wc={in_view_heads} (expected {expect_retained})"
                ));
            }
            errs
        }
    };

    let mut failures = Vec::new();

    // 1. OpenWorkspace(base_commit_id = c4) where c4 != empty_wc's parent c5.
    let c = setup("open", false).await;
    let reopened =
        h.ws.open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: c.project.clone(),
            repo_id: c.repo_a.clone(),
            name: "default".into(),
            base_commit_id: c.c4.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    failures.extend(
        check_head(
            "OpenWorkspace(other_base)",
            &c,
            &reopened.wc_commit_id,
            true,
        )
        .await,
    );

    // 2. Edit(sibling) with empty_wc as a strict ancestor of trunk().
    let c = setup("edit", true).await;
    let edited =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: c.ws_a.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Edit(EditAction {
                revision: c.sib1.clone(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(edited.wc_commit_id, c.sib1);
    failures.extend(check_head("Edit(sibling)", &c, &edited.wc_commit_id, true).await);

    // 3. New(parent_revisions = [c5]) creating a sibling of empty_wc.
    let c = setup("new", false).await;
    let new_resp =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: c.ws_a.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::New(NewAction {
                parent_revisions: vec![c.c5.clone()],
                message: String::new(),
                no_edit: false,
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    failures.extend(check_head("New(other_parent)", &c, &new_resp.wc_commit_id, true).await);

    // Moving off that new mutable empty @ must still auto-abandon it.
    let mutable_case = Case {
        empty_wc: new_resp.wc_commit_id,
        ..c
    };
    let moved_off_mutable =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: mutable_case.ws_a.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Edit(EditAction {
                revision: mutable_case.sib1.clone(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    failures.extend(
        check_head(
            "Edit(sibling) from mutable empty @",
            &mutable_case,
            &moved_off_mutable.wc_commit_id,
            false,
        )
        .await,
    );

    // 4. Merge over non-descendant parents with empty_wc as a strict ancestor of trunk().
    let c = setup("merge", true).await;
    let merged =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: c.ws_a.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![c.sib1.clone(), c.sib2.clone()],
                message: "merge siblings".into(),
                bookmark_name: String::new(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    failures.extend(check_head("Merge(non_descendants)", &c, &merged.wc_commit_id, true).await);

    // 5. CloseWorkspace must preserve a landed empty @ (both at trunk() and strict ancestor of
    //    trunk()) while still auto-abandoning a mutable empty @.
    for (slug, label, advance_trunk) in [
        ("close-trunk", "CloseWorkspace(at_trunk)", false),
        ("close-anc", "CloseWorkspace(ancestor_of_trunk)", true),
    ] {
        let c = setup(slug, advance_trunk).await;
        let closed =
            h.ws.close_workspace(Request::new(CloseWorkspaceRequest {
                workspace_id: c.ws_a.clone(),
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(closed.closed, "{label}: expected CloseWorkspace to close");
        let empty_wc_id = CommitId::from_bytes(&hex::decode(&c.empty_wc).unwrap());
        let ctx = RepoContext {
            store: Arc::clone(&h.store),
            project_id: c.project.clone(),
            repo_id: c.repo_a.clone(),
            identity: None,
            repo_cache: Arc::clone(&h.ws.inner.repo_cache),
            kill_switch: h.ws.inner.kill_switch.clone(),
            metrics: h.ws.inner.metrics.clone(),
        };
        let (has_ws, in_view_heads) = run_jj_blocking(move || async move {
            let repo = ctx.load_at_single_head().await?;
            Ok((
                repo.view()
                    .get_wc_commit_id(WorkspaceName::DEFAULT)
                    .is_some(),
                repo.view().store_view().head_ids.contains(&empty_wc_id),
            ))
        })
        .await
        .unwrap();
        if has_ws {
            failures.push(format!(
                "{label}: workspace still present in View after CloseWorkspace"
            ));
        }
        if !in_view_heads {
            failures.push(format!(
                "{label}: View.head_ids dropped landed empty_wc after CloseWorkspace"
            ));
        }
    }

    // Closing a workspace with a mutable empty @ must still auto-abandon it.
    let c = setup("close-mutable", false).await;
    let mutable_repo = unique("repo-close-mutable");
    let opened_mutable =
        h.ws.open_workspace(Request::new(OpenWorkspaceRequest {
            project_id: c.project.clone(),
            repo_id: mutable_repo.clone(),
            name: "default".into(),
            base_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    let mutable_empty_id =
        CommitId::from_bytes(&hex::decode(&opened_mutable.wc_commit_id).unwrap());
    let trunk_id = CommitId::from_bytes(&hex::decode(&c.empty_wc).unwrap());
    let closed_mutable =
        h.ws.close_workspace(Request::new(CloseWorkspaceRequest {
            workspace_id: opened_mutable.workspace_id,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(closed_mutable.closed);
    let ctx = RepoContext {
        store: Arc::clone(&h.store),
        project_id: c.project.clone(),
        repo_id: mutable_repo,
        identity: None,
        repo_cache: Arc::clone(&h.ws.inner.repo_cache),
        kill_switch: h.ws.inner.kill_switch.clone(),
        metrics: h.ws.inner.metrics.clone(),
    };
    let (has_ws, mutable_in_heads, trunk_in_heads) = run_jj_blocking(move || async move {
        let repo = ctx.load_at_single_head().await?;
        Ok((
            repo.view()
                .get_wc_commit_id(WorkspaceName::DEFAULT)
                .is_some(),
            repo.view()
                .store_view()
                .head_ids
                .contains(&mutable_empty_id),
            repo.view().store_view().head_ids.contains(&trunk_id),
        ))
    })
    .await
    .unwrap();
    if has_ws {
        failures.push("CloseWorkspace(mutable): workspace still present after close".into());
    }
    if mutable_in_heads {
        failures
            .push("CloseWorkspace(mutable): expected mutable empty @ to be auto-abandoned".into());
    }
    if !trunk_in_heads {
        failures.push(
            "CloseWorkspace(mutable): expected parent trunk commit to remain in View.head_ids"
                .into(),
        );
    }

    assert!(
        failures.is_empty(),
        "landed empty @ retention failures:\n{}",
        failures.join("\n")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sync_global_bookmarks_projects_remote_refs_and_prunes() {
    let h = new_harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("sync-proj");
    let repo_a = unique("sync-a");
    let repo_b = unique("sync-b");

    let ws_a = h.open(&project, &repo_a, "").await;
    let c1 = h
        .commit_files(&ws_a, "c1", vec![file_entry("a.txt", "1\n")])
        .await;
    let c2 = h
        .commit_files(&ws_a, "c2", vec![file_entry("b.txt", "2\n")])
        .await;

    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "main".into(),
        commit_id: c1.clone(),
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: None,
        description: None,
        reason: "init main".into(),
    }))
    .await
    .unwrap();
    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "release/v1".into(),
        commit_id: c2.clone(),
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: None,
        description: None,
        reason: "init release".into(),
    }))
    .await
    .unwrap();

    // Open sibling repo B and project global bookmarks into @project.
    let ws_b = h.open(&project, &repo_b, "").await;
    let sync1 =
        h.bm.sync_global_bookmarks(Request::new(SyncGlobalBookmarksRequest {
            project_id: project.clone(),
            repo_id: repo_b.clone(),
            remote_name: String::new(),
            names: vec![],
            prune: false,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(sync1.changed);
    assert_eq!(sync1.remote_name, "project");
    assert_eq!(sync1.updated_count, 2);
    assert_eq!(sync1.pruned_count, 0);

    // Second sync is a no-op.
    let sync_noop =
        h.bm.sync_global_bookmarks(Request::new(SyncGlobalBookmarksRequest {
            project_id: project.clone(),
            repo_id: repo_b.clone(),
            remote_name: "project".into(),
            names: vec![],
            prune: true,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(!sync_noop.changed);
    assert_eq!(sync_noop.updated_count, 0);
    assert_eq!(sync_noop.pruned_count, 0);

    // Verify newly projected remote refs are written as untracked (`RemoteRefState::New`) and
    // leave local bookmarks untouched.
    let ctx_b = RepoContext {
        store: Arc::clone(&h.store),
        project_id: project.clone(),
        repo_id: repo_b.clone(),
        identity: None,
        repo_cache: Arc::clone(&h.ws.inner.repo_cache),
        kill_switch: h.ws.inner.kill_switch.clone(),
        metrics: h.ws.inner.metrics.clone(),
    };
    let (main_state, rel_state, local_main_present) = {
        let ctx = ctx_b.clone();
        run_jj_blocking(move || async move {
            let repo = ctx.load_at_single_head().await?;
            let remote = RemoteName::new("project");
            let main_ref = repo.view().get_remote_bookmark(RemoteRefSymbol {
                name: RefName::new("main"),
                remote,
            });
            let rel_ref = repo.view().get_remote_bookmark(RemoteRefSymbol {
                name: RefName::new("release/v1"),
                remote,
            });
            let local_main = repo
                .view()
                .get_local_bookmark(RefName::new("main"))
                .is_present();
            Ok((main_ref.state, rel_ref.state, local_main))
        })
        .await
        .unwrap()
    };
    assert_eq!(main_state, RemoteRefState::New);
    assert_eq!(rel_state, RemoteRefState::New);
    assert!(!local_main_present);

    // Query resolves main@project and release/v1@project.
    let show_main = h
        .query(&ws_b, "show", &["main@project", "--no-patch"])
        .await;
    assert_eq!(show_field(&show_main, "Commit ID:"), c1);
    let show_rel = h
        .query(&ws_b, "show", &["\"release/v1\"@project", "--no-patch"])
        .await;
    assert_eq!(show_field(&show_rel, "Commit ID:"), c2);

    // Explicitly track `main@project` in repo B, advance global `main` to c2, and verify
    // SyncGlobalBookmarks preserves `RemoteRefState::Tracked` and merges local `main` cleanly.
    {
        let ctx = ctx_b.clone();
        run_jj_blocking(move || async move {
            let repo = ctx.load_at_single_head().await?;
            let mut tx = repo.start_transaction();
            tx.repo_mut()
                .track_remote_bookmark(RemoteRefSymbol {
                    name: RefName::new("main"),
                    remote: RemoteName::new("project"),
                })
                .await
                .unwrap();
            let published = publish(tx, "track main@project".into()).await?.unwrap();
            ctx.cache_repo(&published, ctx.cache_epoch());
            Ok(())
        })
        .await
        .unwrap();
    }

    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "main".into(),
        commit_id: c2.clone(),
        expected_version: Some(1),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: None,
        description: None,
        reason: "ff main".into(),
    }))
    .await
    .unwrap();

    let sync_tracked =
        h.bm.sync_global_bookmarks(Request::new(SyncGlobalBookmarksRequest {
            project_id: project.clone(),
            repo_id: repo_b.clone(),
            remote_name: "project".into(),
            names: vec![],
            prune: false,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(sync_tracked.changed);
    assert_eq!(sync_tracked.updated_count, 1);

    let (tracked_state, tracked_remote_target, tracked_local_target) = {
        let ctx = ctx_b.clone();
        run_jj_blocking(move || async move {
            let repo = ctx.load_at_single_head().await?;
            let main_ref = repo.view().get_remote_bookmark(RemoteRefSymbol {
                name: RefName::new("main"),
                remote: RemoteName::new("project"),
            });
            let local_target = repo.view().get_local_bookmark(RefName::new("main")).clone();
            Ok((main_ref.state, main_ref.target.clone(), local_target))
        })
        .await
        .unwrap()
    };
    let c2_target = RefTarget::normal(CommitId::from_bytes(&hex::decode(&c2).unwrap()));
    assert_eq!(tracked_state, RemoteRefState::Tracked);
    assert_eq!(tracked_remote_target, c2_target);
    assert_eq!(tracked_local_target, c2_target);

    // Track a second bookmark `ephemeral`, delete it globally, and verify `prune = true`
    // merges the deletion into the local bookmark and removes the remote ref cleanly.
    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "ephemeral".into(),
        commit_id: c1.clone(),
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: None,
        description: None,
        reason: "init ephemeral".into(),
    }))
    .await
    .unwrap();
    h.bm.sync_global_bookmarks(Request::new(SyncGlobalBookmarksRequest {
        project_id: project.clone(),
        repo_id: repo_b.clone(),
        remote_name: "project".into(),
        names: vec!["ephemeral".into()],
        prune: false,
    }))
    .await
    .unwrap();
    {
        let ctx = ctx_b.clone();
        run_jj_blocking(move || async move {
            let repo = ctx.load_at_single_head().await?;
            let mut tx = repo.start_transaction();
            tx.repo_mut()
                .track_remote_bookmark(RemoteRefSymbol {
                    name: RefName::new("ephemeral"),
                    remote: RemoteName::new("project"),
                })
                .await
                .unwrap();
            let published = publish(tx, "track ephemeral@project".into())
                .await?
                .unwrap();
            ctx.cache_repo(&published, ctx.cache_epoch());
            Ok(())
        })
        .await
        .unwrap();
    }
    h.bm.delete_global_bookmark(Request::new(DeleteGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "ephemeral".into(),
        expected_version: None,
        expected_commit_id: None,
        reason: "remove ephemeral".into(),
    }))
    .await
    .unwrap();
    let sync_prune_tracked =
        h.bm.sync_global_bookmarks(Request::new(SyncGlobalBookmarksRequest {
            project_id: project.clone(),
            repo_id: repo_b.clone(),
            remote_name: "project".into(),
            names: vec!["ephemeral".into()],
            prune: true,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(sync_prune_tracked.changed);
    assert_eq!(sync_prune_tracked.pruned_count, 1);
    let (eph_remote_absent, eph_local_absent) = {
        let ctx = ctx_b.clone();
        run_jj_blocking(move || async move {
            let repo = ctx.load_at_single_head().await?;
            let remote_absent = repo
                .view()
                .get_remote_bookmark(RemoteRefSymbol {
                    name: RefName::new("ephemeral"),
                    remote: RemoteName::new("project"),
                })
                .is_absent();
            let local_absent = repo
                .view()
                .get_local_bookmark(RefName::new("ephemeral"))
                .is_absent();
            Ok((remote_absent, local_absent))
        })
        .await
        .unwrap()
    };
    assert!(eph_remote_absent);
    assert!(eph_local_absent);

    // Delete untracked release/v1 globally, verify prune=false keeps it and prune=true removes it.
    h.bm.delete_global_bookmark(Request::new(DeleteGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "release/v1".into(),
        expected_version: None,
        expected_commit_id: None,
        reason: "remove release".into(),
    }))
    .await
    .unwrap();

    let sync_no_prune =
        h.bm.sync_global_bookmarks(Request::new(SyncGlobalBookmarksRequest {
            project_id: project.clone(),
            repo_id: repo_b.clone(),
            remote_name: String::new(),
            names: vec![],
            prune: false,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(!sync_no_prune.changed);
    assert_eq!(sync_no_prune.pruned_count, 0);

    let sync_prune =
        h.bm.sync_global_bookmarks(Request::new(SyncGlobalBookmarksRequest {
            project_id: project.clone(),
            repo_id: repo_b.clone(),
            remote_name: String::new(),
            names: vec![],
            prune: true,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(sync_prune.changed);
    assert_eq!(sync_prune.pruned_count, 1);

    let pruned_lookup =
        h.ws.query(Request::new(QueryRequest {
            workspace_id: ws_b,
            min_seq: 0,
            command: "show".into(),
            args: vec!["\"release/v1\"@project".into(), "--no-patch".into()],
            max_bytes: 0,
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(pruned_lookup.code(), Code::InvalidArgument);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bookmarks_auth_provenance_worker_for_actor_and_commit_scoped() {
    let store = Arc::new(CompositeStore::in_memory());
    let project = unique("auth-proj");
    let acl =
        ProjectAccessPolicy::parse(&format!("{project}=system:serviceaccount:team:allowed-sa"))
            .unwrap();
    let authorizer =
        AuthorizedStoreFactory::new(store.clone()).with_project_access_policy(Some(Arc::new(acl)));
    let h = new_harness_with_authorizer(store, authorizer);

    let alice = CallerIdentity {
        subject: "oidc-actor-alice".to_string(),
        actor_uid: Some("uid-alice".to_string()),
        actor_name: Some("alice".to_string()),
        atespace: Some("ns".to_string()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
    };
    let worker_ro = CallerIdentity {
        subject: "oidc-worker-alice".to_string(),
        actor_uid: None,
        actor_name: Some("alice".to_string()),
        atespace: Some("ns".to_string()),
        is_worker_for_actor: true,
        kind: CallerKind::OidcActor,
    };
    let commit_scoped = CallerIdentity {
        subject: "commit-token".to_string(),
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: false,
        kind: CallerKind::CommitScoped,
    };
    let denied_sa = CallerIdentity {
        subject: "system:serviceaccount:team:intruder-sa".to_string(),
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: false,
        kind: CallerKind::K8sServiceAccount,
    };

    let repo_a = unique("auth-a");
    let ws_a = h.open(&project, &repo_a, "").await;
    let c1 = h
        .commit_files(&ws_a, "c1", vec![file_entry("a.txt", "1\n")])
        .await;
    let c2 = h
        .commit_files(&ws_a, "c2", vec![file_entry("b.txt", "2\n")])
        .await;

    // Authenticated actor stamps updated_by on bookmark + history.
    let set_resp =
        h.bm.set_global_bookmark(with_identity(
            SetGlobalBookmarkRequest {
                project_id: project.clone(),
                name: "main".into(),
                commit_id: c1.clone(),
                expected_version: Some(0),
                expected_commit_id: None,
                allow_non_fast_forward: false,
                initial_policy: None,
                description: None,
                reason: "init by alice".into(),
            },
            alice.clone(),
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(set_resp.bookmark.unwrap().updated_by, "oidc-actor-alice");

    // Advance main via c2, then rebase a sibling commit as `alice` via LandCommit and verify
    // the newly created rebased commit carries verified `actor-sub = oidc-actor-alice`.
    h.bm.land_commit(with_identity(
        LandCommitRequest {
            project_id: project.clone(),
            commit_id: c2.clone(),
            target_bookmark: String::new(),
            rebase: false,
            expected_base_commit_id: None,
            reason: "ff".into(),
        },
        alice.clone(),
    ))
    .await
    .unwrap();

    let ws_b = h.open(&project, &unique("auth-b"), &c1).await;
    let c_side = h
        .commit_files(&ws_b, "side", vec![file_entry("side.txt", "s\n")])
        .await;
    let landed =
        h.bm.land_commit(with_identity(
            LandCommitRequest {
                project_id: project.clone(),
                commit_id: c_side,
                target_bookmark: String::new(),
                rebase: true,
                expected_base_commit_id: None,
                reason: "rebase as alice".into(),
            },
            alice.clone(),
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(landed.rebased);
    let landed_bytes = hex::decode(&landed.landed_commit_id).unwrap();
    let stored_commit = h
        .store
        .get_commit_in_project(&project, &landed_bytes)
        .await
        .unwrap()
        .expect("rebased commit must be stored");
    assert_eq!(
        stored_commit
            .external_ids
            .get(ACTOR_SUB_EXTERNAL_ID_KEY)
            .map(Vec::as_slice),
        Some(b"oidc-actor-alice".as_slice())
    );

    // worker-for-actor: read-only RPCs succeed, mutating RPCs fail PERMISSION_DENIED.
    h.bm.get_project_main(with_identity(
        GetProjectMainRequest {
            project_id: project.clone(),
        },
        worker_ro.clone(),
    ))
    .await
    .unwrap();
    h.bm.get_global_bookmark(with_identity(
        GetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "main".into(),
        },
        worker_ro.clone(),
    ))
    .await
    .unwrap();
    h.bm.list_global_bookmarks(with_identity(
        ListGlobalBookmarksRequest {
            project_id: project.clone(),
            prefix: String::new(),
            page_size: 10,
            page_token: String::new(),
        },
        worker_ro.clone(),
    ))
    .await
    .unwrap();
    h.bm.list_global_bookmark_history(with_identity(
        ListGlobalBookmarkHistoryRequest {
            project_id: project.clone(),
            name: "main".into(),
            page_size: 10,
            before_version: 0,
        },
        worker_ro.clone(),
    ))
    .await
    .unwrap();

    assert_eq!(
        h.bm.set_global_bookmark(with_identity(
            SetGlobalBookmarkRequest {
                project_id: project.clone(),
                name: "ro-denied".into(),
                commit_id: c1.clone(),
                expected_version: None,
                expected_commit_id: None,
                allow_non_fast_forward: false,
                initial_policy: None,
                description: None,
                reason: String::new(),
            },
            worker_ro.clone(),
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        h.bm.land_commit(with_identity(
            LandCommitRequest {
                project_id: project.clone(),
                commit_id: c1.clone(),
                target_bookmark: String::new(),
                rebase: false,
                expected_base_commit_id: None,
                reason: String::new(),
            },
            worker_ro.clone(),
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        h.bm.sync_global_bookmarks(with_identity(
            SyncGlobalBookmarksRequest {
                project_id: project.clone(),
                repo_id: repo_a.clone(),
                remote_name: String::new(),
                names: vec![],
                prune: false,
            },
            worker_ro,
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );

    // CommitScoped token denied on both read and write bookmark RPCs.
    let mut scoped_read = with_identity(
        GetProjectMainRequest {
            project_id: project.clone(),
        },
        commit_scoped.clone(),
    );
    scoped_read.extensions_mut().insert(CommitTokenScope {
        project_id: project.clone(),
        commit_id: c1.clone(),
        base_commit_id: None,
        base_tree_id: None,
    });
    assert_eq!(
        h.bm.get_project_main(scoped_read).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    assert_eq!(
        h.bm.set_project_default_bookmark(with_identity(
            SetProjectDefaultBookmarkRequest {
                project_id: project.clone(),
                default_bookmark: "trunk".into(),
                expected_default_bookmark: None,
                apply_mainline_policy: false,
            },
            commit_scoped,
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );

    // Project ACL denies unauthorized K8s ServiceAccount.
    assert_eq!(
        h.bm.get_project_main(with_identity(
            GetProjectMainRequest {
                project_id: project.clone(),
            },
            denied_sa.clone(),
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        h.bm.set_global_bookmark(with_identity(
            SetGlobalBookmarkRequest {
                project_id: project,
                name: "acl-denied".into(),
                commit_id: c1,
                expected_version: None,
                expected_commit_id: None,
                allow_non_fast_forward: false,
                initial_policy: None,
                description: None,
                reason: String::new(),
            },
            denied_sa,
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bookmarks_confined_oidc_actor_restrictions() {
    let store = Arc::new(CompositeStore::in_memory());
    let authorizer =
        AuthorizedStoreFactory::new(store.clone()).with_actor_repo_suffix_enforcement(true);
    let h = new_harness_with_authorizer(store, authorizer);

    let project = unique("confined-proj");
    let admin = CallerIdentity {
        subject: "system:serviceaccount:team:admin".to_string(),
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: false,
        kind: CallerKind::K8sServiceAccount,
    };
    let actor = CallerIdentity {
        subject: "oidc-actor-bob".to_string(),
        actor_uid: Some("uid-bob".to_string()),
        actor_name: Some("bob".to_string()),
        atespace: Some("ns".to_string()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
    };

    let ws_id = h.open(&project, &unique("setup"), "").await;
    let c1 = h
        .commit_files(&ws_id, "c1", vec![file_entry("a.txt", "1\n")])
        .await;
    let c2 = h
        .commit_files(&ws_id, "c2", vec![file_entry("b.txt", "2\n")])
        .await;
    let c3 = h
        .commit_files(&ws_id, "c3", vec![file_entry("c.txt", "3\n")])
        .await;

    // Denied: SetGlobalBookmark with initial_policy (prevents stripping mainline_defaults).
    assert_eq!(
        h.bm.set_global_bookmark(with_identity(
            SetGlobalBookmarkRequest {
                project_id: project.clone(),
                name: "main".into(),
                commit_id: c1.clone(),
                expected_version: Some(0),
                expected_commit_id: None,
                allow_non_fast_forward: false,
                initial_policy: Some(GlobalBookmarkPolicy::default()),
                description: None,
                reason: "strip policy attempt".into(),
            },
            actor.clone(),
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );

    // Allowed: SetGlobalBookmark without initial_policy creates main with mainline_defaults,
    // and fast-forward update succeeds.
    let created =
        h.bm.set_global_bookmark(with_identity(
            SetGlobalBookmarkRequest {
                project_id: project.clone(),
                name: "main".into(),
                commit_id: c1.clone(),
                expected_version: Some(0),
                expected_commit_id: None,
                allow_non_fast_forward: false,
                initial_policy: None,
                description: None,
                reason: "init main".into(),
            },
            actor.clone(),
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(created.bookmark.unwrap().policy.unwrap().fast_forward_only);

    let ff =
        h.bm.set_global_bookmark(with_identity(
            SetGlobalBookmarkRequest {
                project_id: project.clone(),
                name: "main".into(),
                commit_id: c2.clone(),
                expected_version: Some(1),
                expected_commit_id: None,
                allow_non_fast_forward: false,
                initial_policy: None,
                description: None,
                reason: "ff main".into(),
            },
            actor.clone(),
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(ff.changed);

    // Allowed: LandCommit succeeds for confined OidcActor.
    let landed =
        h.bm.land_commit(with_identity(
            LandCommitRequest {
                project_id: project.clone(),
                commit_id: c3.clone(),
                target_bookmark: String::new(),
                rebase: true,
                expected_base_commit_id: None,
                reason: "land c3".into(),
            },
            actor.clone(),
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(landed.changed);
    assert_eq!(landed.landed_commit_id, c3);

    // Admin creates a non-FF-protected bookmark "dev" at c2 to verify OidcActor is still denied
    // non-fast-forward SetGlobalBookmark, policy changes, default changes, and deletion.
    h.bm.set_global_bookmark(with_identity(
        SetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "dev".into(),
            commit_id: c2.clone(),
            expected_version: Some(0),
            expected_commit_id: None,
            allow_non_fast_forward: false,
            initial_policy: Some(GlobalBookmarkPolicy::default()),
            description: None,
            reason: "admin init dev".into(),
        },
        admin,
    ))
    .await
    .unwrap();

    assert_eq!(
        h.bm.set_project_default_bookmark(with_identity(
            SetProjectDefaultBookmarkRequest {
                project_id: project.clone(),
                default_bookmark: "dev".into(),
                expected_default_bookmark: None,
                apply_mainline_policy: false,
            },
            actor.clone(),
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        h.bm.update_global_bookmark_policy(with_identity(
            UpdateGlobalBookmarkPolicyRequest {
                project_id: project.clone(),
                name: "dev".into(),
                policy: Some(GlobalBookmarkPolicy::default()),
                description: None,
                expected_version: Some(1),
                reason: "policy change".into(),
            },
            actor.clone(),
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        h.bm.delete_global_bookmark(with_identity(
            DeleteGlobalBookmarkRequest {
                project_id: project.clone(),
                name: "dev".into(),
                expected_version: Some(1),
                expected_commit_id: None,
                reason: "delete attempt".into(),
            },
            actor.clone(),
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    // Ordinary stale fast-forward attempt (allow_non_fast_forward=false) by a confined OidcActor
    // returns FAILED_PRECONDITION rather than PERMISSION_DENIED.
    assert_eq!(
        h.bm.set_global_bookmark(with_identity(
            SetGlobalBookmarkRequest {
                project_id: project.clone(),
                name: "dev".into(),
                commit_id: c1.clone(),
                expected_version: Some(1),
                expected_commit_id: Some(c2.clone()),
                allow_non_fast_forward: false,
                initial_policy: None,
                description: None,
                reason: "ordinary stale fast-forward".into(),
            },
            actor.clone(),
        ))
        .await
        .unwrap_err()
        .code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        h.bm.set_global_bookmark(with_identity(
            SetGlobalBookmarkRequest {
                project_id: project,
                name: "dev".into(),
                commit_id: c1,
                expected_version: Some(1),
                expected_commit_id: Some(c2),
                allow_non_fast_forward: true,
                initial_policy: None,
                description: None,
                reason: "non-ff rewind attempt".into(),
            },
            actor,
        ))
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bookmarks_list_and_history_byte_cap_pagination() {
    let store = Arc::new(CompositeStore::in_memory());
    let config = WorkspacesConfig {
        max_message_bytes: 2_048,
        ..WorkspacesConfig::default()
    };
    let h = new_harness_with_config(store.clone(), AuthorizedStoreFactory::new(store), config);

    let project = unique("bytecap-proj");
    let ws_id = h.open(&project, &unique("repo"), "").await;
    let mut commits = Vec::new();
    for i in 0..5 {
        commits.push(
            h.commit_files(
                &ws_id,
                &format!("c{i}"),
                vec![file_entry(&format!("f{i}.txt"), &format!("v{i}\n"))],
            )
            .await,
        );
    }

    // Seed 5 bookmarks with ~600-byte descriptions; byte cap (2048 / 2 = 1024 bytes) forces
    // partial pages even when caller requests page_size=100.
    let big_desc = "d".repeat(600);
    for i in 0..5 {
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: format!("bm-{i}"),
            commit_id: commits[0].clone(),
            expected_version: Some(0),
            expected_commit_id: None,
            allow_non_fast_forward: false,
            initial_policy: None,
            description: Some(big_desc.clone()),
            reason: "r".repeat(600),
        }))
        .await
        .unwrap();
    }

    let mut collected_names = Vec::new();
    let mut token = String::new();
    let mut list_pages = 0usize;
    loop {
        let resp =
            h.bm.list_global_bookmarks(Request::new(ListGlobalBookmarksRequest {
                project_id: project.clone(),
                prefix: String::new(),
                page_size: 100,
                page_token: token,
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(!resp.bookmarks.is_empty());
        assert!(
            resp.bookmarks.len() < 5,
            "byte cap must split 5 large bookmarks across multiple pages"
        );
        list_pages += 1;
        collected_names.extend(resp.bookmarks.into_iter().map(|b| b.name));
        if resp.next_page_token.is_empty() {
            break;
        }
        token = resp.next_page_token;
    }
    assert!(list_pages >= 3);
    assert_eq!(
        collected_names,
        vec!["bm-0", "bm-1", "bm-2", "bm-3", "bm-4"]
    );

    // Build 5 history entries on bm-0 with ~600-byte reasons and paginate with page_size=100.
    for (idx, cid) in commits.iter().enumerate().skip(1) {
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "bm-0".into(),
            commit_id: cid.clone(),
            expected_version: Some(idx as u64),
            expected_commit_id: None,
            allow_non_fast_forward: false,
            initial_policy: None,
            description: None,
            reason: "r".repeat(600),
        }))
        .await
        .unwrap();
    }

    let mut collected_versions = Vec::new();
    let mut before_version = 0u64;
    let mut hist_pages = 0usize;
    loop {
        let resp =
            h.bm.list_global_bookmark_history(Request::new(ListGlobalBookmarkHistoryRequest {
                project_id: project.clone(),
                name: "bm-0".into(),
                page_size: 100,
                before_version,
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(!resp.entries.is_empty());
        assert!(
            resp.entries.len() < 5,
            "byte cap must split 5 large history entries across multiple pages"
        );
        hist_pages += 1;
        collected_versions.extend(resp.entries.into_iter().map(|e| e.version));
        if resp.next_before_version == 0 {
            break;
        }
        before_version = resp.next_before_version;
    }
    assert!(hist_pages >= 3);
    assert_eq!(collected_versions, vec![5, 4, 3, 2, 1]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bookmarks_validation_edge_cases_and_linear_history_policies() {
    let h = new_harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("val-proj");
    let repo = unique("val-repo");
    let ws = h.open(&project, &repo, "").await;
    let c1 = h
        .commit_files(&ws, "c1", vec![file_entry("a.txt", "1\n")])
        .await;
    let c2 = h
        .commit_files(&ws, "c2", vec![file_entry("b.txt", "2\n")])
        .await;
    let root_hex = hex::encode(jj_server_common::ROOT_COMMIT_ID_BYTES);

    // Invalid bookmark names: "foo/.bar", "@".
    for bad_name in ["foo/.bar", "@"] {
        assert_eq!(
            h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
                project_id: project.clone(),
                name: bad_name.into(),
                commit_id: c1.clone(),
                expected_version: None,
                expected_commit_id: None,
                allow_non_fast_forward: false,
                initial_policy: None,
                description: None,
                reason: String::new(),
            }))
            .await
            .unwrap_err()
            .code(),
            Code::InvalidArgument,
            "expected INVALID_ARGUMENT for bookmark name {bad_name:?}"
        );
    }

    // Reserved "git" remote name rejected.
    assert_eq!(
        h.bm.sync_global_bookmarks(Request::new(SyncGlobalBookmarksRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            remote_name: "git".into(),
            names: vec![],
            prune: false,
        }))
        .await
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );

    // ROOT_COMMIT_ID rejected on SetGlobalBookmark and LandCommit.
    assert_eq!(
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "main".into(),
            commit_id: root_hex.clone(),
            expected_version: None,
            expected_commit_id: None,
            allow_non_fast_forward: false,
            initial_policy: None,
            description: None,
            reason: String::new(),
        }))
        .await
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: root_hex,
            target_bookmark: String::new(),
            rebase: false,
            expected_base_commit_id: None,
            reason: String::new(),
        }))
        .await
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );

    // Whitespace target_bookmark fails INVALID_ARGUMENT instead of silently falling back to main.
    assert_eq!(
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: c1.clone(),
            target_bookmark: "   ".into(),
            rebase: false,
            expected_base_commit_id: None,
            reason: String::new(),
        }))
        .await
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );

    // Explicit names.len() > 1000 rejected with INVALID_ARGUMENT.
    let too_many_names: Vec<String> = (0..1_001).map(|i| format!("b-{i}")).collect();
    assert_eq!(
        h.bm.sync_global_bookmarks(Request::new(SyncGlobalBookmarksRequest {
            project_id: project.clone(),
            repo_id: repo,
            remote_name: String::new(),
            names: too_many_names,
            prune: false,
        }))
        .await
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );

    // Hidden merge commit behind a single-parent child under require_linear_history = true:
    //   c1 -> c2
    //   c1 -> side
    //   merge(c2, side) -> merge_child (1 parent!)
    let ws_side = h.open(&project, &unique("side"), &c1).await;
    let side = h
        .commit_files(&ws_side, "side", vec![file_entry("side.txt", "s\n")])
        .await;
    let merge_commit =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_side,
            min_seq: 0,
            actions: vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![c2.clone(), side.clone()],
                message: "hidden merge".into(),
                bookmark_name: String::new(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;
    let ws_after_merge = h
        .open(&project, &unique("after-merge"), &merge_commit)
        .await;
    let merge_child = h
        .commit_files(
            &ws_after_merge,
            "child of merge",
            vec![file_entry("after.txt", "ok\n")],
        )
        .await;

    // Create linear bookmark at c1 (fast_forward_only=false, require_linear_history=true).
    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "linear".into(),
        commit_id: c1.clone(),
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: Some(GlobalBookmarkPolicy {
            fast_forward_only: false,
            disallow_delete: false,
            reject_conflicted_commits: true,
            require_linear_history: true,
        }),
        description: None,
        reason: "init linear".into(),
    }))
    .await
    .unwrap();

    // Fast-forward c1 -> merge_child must fail FAILED_PRECONDITION because merge_commit is in range.
    assert_eq!(
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "linear".into(),
            commit_id: merge_child.clone(),
            expected_version: Some(1),
            expected_commit_id: None,
            allow_non_fast_forward: false,
            initial_policy: None,
            description: None,
            reason: "ff across hidden merge".into(),
        }))
        .await
        .unwrap_err()
        .code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: merge_child.clone(),
            target_bookmark: "linear".into(),
            rebase: false,
            expected_base_commit_id: None,
            reason: "land across hidden merge".into(),
        }))
        .await
        .unwrap_err()
        .code(),
        Code::FailedPrecondition
    );

    // Advance linear c1 -> c2 (purely linear), then test non-FF moves:
    // 1) Non-FF move to a branch with a hidden merge in ::tip ~ ::c2 fails FAILED_PRECONDITION.
    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "linear".into(),
        commit_id: c2.clone(),
        expected_version: Some(1),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: None,
        description: None,
        reason: "linear ff to c2".into(),
    }))
    .await
    .unwrap();

    let ws_s2 = h.open(&project, &unique("side2"), &c1).await;
    let side2 = h
        .commit_files(&ws_s2, "side2", vec![file_entry("side2.txt", "s2\n")])
        .await;
    let side_merge =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_s2,
            min_seq: 0,
            actions: vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![side, side2],
                message: "side merge".into(),
                bookmark_name: String::new(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;
    let ws_side_child = h.open(&project, &unique("side-child"), &side_merge).await;
    let side_merge_child = h
        .commit_files(
            &ws_side_child,
            "child of side merge",
            vec![file_entry("sc.txt", "sc\n")],
        )
        .await;
    assert_eq!(
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "linear".into(),
            commit_id: side_merge_child,
            expected_version: Some(2),
            expected_commit_id: Some(c2.clone()),
            allow_non_fast_forward: true,
            initial_policy: None,
            description: None,
            reason: "non-ff across hidden side merge".into(),
        }))
        .await
        .unwrap_err()
        .code(),
        Code::FailedPrecondition
    );

    // 2) Non-FF rollback c2 -> c1 has empty ::c1 ~ ::c2 and succeeds under require_linear_history.
    let rollback =
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "linear".into(),
            commit_id: c1.clone(),
            expected_version: Some(2),
            expected_commit_id: Some(c2),
            allow_non_fast_forward: true,
            initial_policy: None,
            description: None,
            reason: "rollback to c1".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(rollback.changed);
    assert_eq!(rollback.bookmark.unwrap().commit_id, c1);

    // Fast-forward over a historical resolved conflict succeeds when only reject_conflicted_commits
    // is enabled (mainline_defaults has require_linear_history = false).
    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "main".into(),
        commit_id: c1.clone(),
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: None,
        description: None,
        reason: "init main".into(),
    }))
    .await
    .unwrap();
    let ws_ca = h.open(&project, &unique("ca"), &c1).await;
    let ca = h
        .commit_files(&ws_ca, "ca", vec![file_entry("a.txt", "ca\n")])
        .await;
    let ws_cb = h.open(&project, &unique("cb"), &c1).await;
    let cb = h
        .commit_files(&ws_cb, "cb", vec![file_entry("a.txt", "cb\n")])
        .await;
    let conflicted =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_cb,
            min_seq: 0,
            actions: vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![ca, cb],
                message: "conflicted".into(),
                bookmark_name: String::new(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;
    let ws_res = h.open(&project, &unique("resolve"), &conflicted).await;
    let resolved = h
        .commit_files(&ws_res, "resolved", vec![file_entry("a.txt", "resolved\n")])
        .await;
    let ff_resolved =
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project,
            name: "main".into(),
            commit_id: resolved.clone(),
            expected_version: Some(1),
            expected_commit_id: None,
            allow_non_fast_forward: false,
            initial_policy: None,
            description: None,
            reason: "ff over historical resolved conflict".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(ff_resolved.changed);
    assert_eq!(ff_resolved.bookmark.unwrap().commit_id, resolved);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn land_commit_rejects_already_ancestor_nonlinear_and_oversized_stacks() {
    let h = new_harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("land-edge-proj");

    let ws_main = h.open(&project, &unique("main"), "").await;
    let c1 = h
        .commit_files(&ws_main, "c1", vec![file_entry("a.txt", "1\n")])
        .await;
    let c2 = h
        .commit_files(&ws_main, "c2", vec![file_entry("b.txt", "2\n")])
        .await;
    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "main".into(),
        commit_id: c2,
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: None,
        description: None,
        reason: "init main at c2".into(),
    }))
    .await
    .unwrap();

    // 1. Already-ancestor commit (c1 is an ancestor of main=c2) fails FAILED_PRECONDITION.
    let anc_err =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: c1.clone(),
            target_bookmark: "main".into(),
            rebase: true,
            expected_base_commit_id: None,
            reason: "already ancestor".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(anc_err.code(), Code::FailedPrecondition, "{anc_err}");
    assert!(
        anc_err.message().contains("already an ancestor"),
        "unexpected error: {anc_err}"
    );

    // 2. Non-linear stack (merge commit with 2 parents inside the rebased range) fails.
    let ws_s1 = h.open(&project, &unique("nl-1"), &c1).await;
    let s1 = h
        .commit_files(&ws_s1, "s1", vec![file_entry("s1.txt", "1\n")])
        .await;
    let ws_s2 = h.open(&project, &unique("nl-2"), &c1).await;
    let s2 = h
        .commit_files(&ws_s2, "s2", vec![file_entry("s2.txt", "2\n")])
        .await;
    let nl_merge =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_s2,
            min_seq: 0,
            actions: vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![s1, s2],
                message: "non-linear stack merge".into(),
                bookmark_name: String::new(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;
    let nl_err =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: nl_merge,
            target_bookmark: "main".into(),
            rebase: true,
            expected_base_commit_id: None,
            reason: "non-linear rebase".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(nl_err.code(), Code::FailedPrecondition, "{nl_err}");
    assert!(
        nl_err.message().contains("merge commit"),
        "unexpected error: {nl_err}"
    );

    // 3. Oversized stack (> 64 commits) off c1 fails FAILED_PRECONDITION.
    let ws_tall = h.open(&project, &unique("tall"), &c1).await;
    let mut tip = c1;
    for i in 0..65 {
        tip = h
            .commit_files(
                &ws_tall,
                &format!("tall-{i}"),
                vec![file_entry(&format!("tall_{i}.txt"), &format!("{i}\n"))],
            )
            .await;
    }
    let tall_err =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project,
            commit_id: tip,
            target_bookmark: "main".into(),
            rebase: true,
            expected_base_commit_id: None,
            reason: "oversized rebase".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(tall_err.code(), Code::FailedPrecondition, "{tall_err}");
    assert!(
        tall_err.message().contains("64"),
        "unexpected error: {tall_err}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn land_commit_rebase_rejects_merge_commits_with_outside_parents() {
    let h = new_harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("land-outside-merge-proj");

    let ws_main = h.open(&project, &unique("main"), "").await;
    let m0 = h
        .commit_files(&ws_main, "m0", vec![file_entry("m0.txt", "0\n")])
        .await;
    let m1 = h
        .commit_files(&ws_main, "m1", vec![file_entry("m1.txt", "1\n")])
        .await;
    let m2 = h
        .commit_files(&ws_main, "m2", vec![file_entry("m2.txt", "2\n")])
        .await;
    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "main".into(),
        commit_id: m2.clone(),
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: None,
        description: None,
        reason: "init main at m2".into(),
    }))
    .await
    .unwrap();

    // Merge commit with one parent in main..C (s1) and one parent already in ::main (m1).
    let ws_side = h.open(&project, &unique("side"), &m0).await;
    let s1 = h
        .commit_files(&ws_side, "s1", vec![file_entry("s1.txt", "s1\n")])
        .await;
    let merge_from_main =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_side,
            min_seq: 0,
            actions: vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![s1, m1.clone()],
                message: "merge m1 into side".into(),
                bookmark_name: String::new(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;
    let err =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: merge_from_main,
            target_bookmark: "main".into(),
            rebase: true,
            expected_base_commit_id: None,
            reason: "rebase merge-from-main".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
    assert!(
        err.message().contains("merge commit"),
        "unexpected error: {err}"
    );
    assert_eq!(
        h.bm.get_global_bookmark(Request::new(GetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "main".into(),
        }))
        .await
        .unwrap()
        .into_inner()
        .bookmark
        .unwrap()
        .commit_id,
        m2
    );

    // Advance main across a merge so b1 and m1 are both incomparable ancestors of main,
    // then verify a distinct merge commit with both parents in ::main is rejected.
    let ws_b1 = h.open(&project, &unique("b1"), &m0).await;
    let b1 = h
        .commit_files(&ws_b1, "b1", vec![file_entry("b1.txt", "b1\n")])
        .await;
    let m3 =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_b1.clone(),
            min_seq: 0,
            actions: vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![m2, b1.clone()],
                message: "merge b1 into m2".into(),
                bookmark_name: String::new(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;
    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "main".into(),
        commit_id: m3.clone(),
        expected_version: Some(1),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: None,
        description: None,
        reason: "advance main to m3".into(),
    }))
    .await
    .unwrap();
    let merge_of_ancestors =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_b1,
            min_seq: 0,
            actions: vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![b1, m1],
                message: "merge two ancestors of main".into(),
                bookmark_name: String::new(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;
    let err2 =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: merge_of_ancestors,
            target_bookmark: "main".into(),
            rebase: true,
            expected_base_commit_id: None,
            reason: "rebase merge of two main ancestors".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err2.code(), Code::FailedPrecondition, "{err2}");
    assert!(
        err2.message().contains("merge commit"),
        "unexpected error: {err2}"
    );
    assert_eq!(
        h.bm.get_global_bookmark(Request::new(GetGlobalBookmarkRequest {
            project_id: project,
            name: "main".into(),
        }))
        .await
        .unwrap()
        .into_inner()
        .bookmark
        .unwrap()
        .commit_id,
        m3
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn set_global_bookmark_same_commit_noop_succeeds_after_tightening_policy() {
    let h = new_harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("noop-policy-proj");
    let ws = h.open(&project, &unique("repo"), "").await;
    let c1 = h
        .commit_files(&ws, "c1", vec![file_entry("a.txt", "base\n")])
        .await;
    let c2 = h
        .commit_files(&ws, "c2", vec![file_entry("b.txt", "b\n")])
        .await;

    let ws_side = h.open(&project, &unique("side"), &c1).await;
    let side_clean = h
        .commit_files(&ws_side, "side", vec![file_entry("c.txt", "c\n")])
        .await;
    let clean_merge =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_side,
            min_seq: 0,
            actions: vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![c2.clone(), side_clean],
                message: "clean merge".into(),
                bookmark_name: String::new(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;

    // Build a second distinct merge commit to verify moving to a new merge is still rejected.
    let ws_side2 = h.open(&project, &unique("side2"), &c1).await;
    let side_clean2 = h
        .commit_files(&ws_side2, "side2", vec![file_entry("d.txt", "d\n")])
        .await;
    let other_merge =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_side2,
            min_seq: 0,
            actions: vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![c2, side_clean2],
                message: "other merge".into(),
                bookmark_name: String::new(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;

    // Build a genuinely conflicted merge commit.
    let ws_s1 = h.open(&project, &unique("cf1"), &c1).await;
    let s1 = h
        .commit_files(&ws_s1, "s1", vec![file_entry("a.txt", "one\n")])
        .await;
    let ws_s2 = h.open(&project, &unique("cf2"), &c1).await;
    let s2 = h
        .commit_files(&ws_s2, "s2", vec![file_entry("a.txt", "two\n")])
        .await;
    let conflicted_merge =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_s2,
            min_seq: 0,
            actions: vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![s1, s2],
                message: "conflicted merge".into(),
                bookmark_name: String::new(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;

    // 1. Bookmark at merge commit, then tighten require_linear_history = true:
    //    same-commit repeat succeeds with changed = false, while moving to a new merge fails.
    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "b-merge".into(),
        commit_id: clean_merge.clone(),
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: Some(GlobalBookmarkPolicy::default()),
        description: None,
        reason: "init at merge".into(),
    }))
    .await
    .unwrap();
    h.bm.update_global_bookmark_policy(Request::new(UpdateGlobalBookmarkPolicyRequest {
        project_id: project.clone(),
        name: "b-merge".into(),
        policy: Some(GlobalBookmarkPolicy {
            fast_forward_only: false,
            disallow_delete: false,
            reject_conflicted_commits: false,
            require_linear_history: true,
        }),
        description: None,
        expected_version: Some(1),
        reason: "tighten linear".into(),
    }))
    .await
    .unwrap();

    let merge_noop =
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "b-merge".into(),
            commit_id: clean_merge.clone(),
            expected_version: Some(2),
            expected_commit_id: Some(clean_merge),
            allow_non_fast_forward: false,
            initial_policy: None,
            description: None,
            reason: "idempotent repeat".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(!merge_noop.changed);
    assert_eq!(merge_noop.bookmark.unwrap().version, 2);

    assert_eq!(
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "b-merge".into(),
            commit_id: other_merge,
            expected_version: Some(2),
            expected_commit_id: None,
            allow_non_fast_forward: true,
            initial_policy: None,
            description: None,
            reason: "move to new merge must fail".into(),
        }))
        .await
        .unwrap_err()
        .code(),
        Code::FailedPrecondition
    );

    // 2. Bookmark at conflicted commit, then tighten reject_conflicted_commits = true:
    //    same-commit repeat succeeds with changed = false.
    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "b-conflict".into(),
        commit_id: conflicted_merge.clone(),
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: Some(GlobalBookmarkPolicy::default()),
        description: None,
        reason: "init at conflict".into(),
    }))
    .await
    .unwrap();
    h.bm.update_global_bookmark_policy(Request::new(UpdateGlobalBookmarkPolicyRequest {
        project_id: project.clone(),
        name: "b-conflict".into(),
        policy: Some(GlobalBookmarkPolicy {
            fast_forward_only: false,
            disallow_delete: false,
            reject_conflicted_commits: true,
            require_linear_history: false,
        }),
        description: None,
        expected_version: Some(1),
        reason: "tighten conflict".into(),
    }))
    .await
    .unwrap();

    let conflict_noop =
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project,
            name: "b-conflict".into(),
            commit_id: conflicted_merge.clone(),
            expected_version: Some(2),
            expected_commit_id: Some(conflicted_merge),
            allow_non_fast_forward: false,
            initial_policy: None,
            description: None,
            reason: "idempotent repeat".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(!conflict_noop.changed);
    assert_eq!(conflict_noop.bookmark.unwrap().version, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn linear_history_validation_honors_expired_rpc_deadline_and_batches_non_ff() {
    let h = new_harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("lin-batch-proj");
    let ws_a = h.open(&project, &unique("repo-a"), "").await;
    let c1 = h
        .commit_files(&ws_a, "c1", vec![file_entry("a.txt", "1\n")])
        .await;
    let c2 = h
        .commit_files(&ws_a, "c2", vec![file_entry("b.txt", "2\n")])
        .await;
    let c3 = h
        .commit_files(&ws_a, "c3", vec![file_entry("c.txt", "3\n")])
        .await;

    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "lin".into(),
        commit_id: c1.clone(),
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: Some(GlobalBookmarkPolicy {
            fast_forward_only: false,
            disallow_delete: false,
            reject_conflicted_commits: true,
            require_linear_history: true,
        }),
        description: None,
        reason: "init lin".into(),
    }))
    .await
    .unwrap();

    // Fast-forward linear-history walk must fail with DEADLINE_EXCEEDED when RPC deadline expired.
    let expired_err = with_rpc_deadline(
        Some(std::time::Instant::now()),
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "lin".into(),
            commit_id: c3.clone(),
            expected_version: Some(1),
            expected_commit_id: None,
            allow_non_fast_forward: false,
            initial_policy: None,
            description: None,
            reason: "expired ff".into(),
        })),
    )
    .await
    .unwrap_err();
    assert_eq!(expired_err.code(), Code::DeadlineExceeded, "{expired_err}");

    // Advance lin -> c3 normally.
    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "lin".into(),
        commit_id: c3.clone(),
        expected_version: Some(1),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: None,
        description: None,
        reason: "ff to c3".into(),
    }))
    .await
    .unwrap();

    // Build a 70-commit linear branch off c1 (spanning >1 chunk of 64 commits) and move non-FF.
    let ws_b = h.open(&project, &unique("repo-b"), &c1).await;
    let mut b_tip = c1.clone();
    for i in 0..70 {
        b_tip = h
            .commit_files(
                &ws_b,
                &format!("b-{i}"),
                vec![file_entry(&format!("b_{i}.txt"), &format!("{i}\n"))],
            )
            .await;
    }
    let moved =
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "lin".into(),
            commit_id: b_tip.clone(),
            expected_version: Some(2),
            expected_commit_id: Some(c3),
            allow_non_fast_forward: true,
            initial_policy: None,
            description: None,
            reason: "batched non-ff linear move".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(moved.changed);
    assert_eq!(moved.bookmark.unwrap().commit_id, b_tip);

    // Build another 66-commit branch sitting atop a hidden merge commit so batched lookup detects
    // the merge in a later chunk and fails FAILED_PRECONDITION.
    let ws_m = h.open(&project, &unique("repo-m"), &c1).await;
    let m_side = h
        .commit_files(&ws_m, "m-side", vec![file_entry("ms.txt", "ms\n")])
        .await;
    let hidden_merge =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_m,
            min_seq: 0,
            actions: vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![c2, m_side],
                message: "hidden merge in batch".into(),
                bookmark_name: String::new(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;
    let ws_m_tail = h
        .open(&project, &unique("repo-m-tail"), &hidden_merge)
        .await;
    let mut m_tip = hidden_merge;
    for i in 0..66 {
        m_tip = h
            .commit_files(
                &ws_m_tail,
                &format!("mt-{i}"),
                vec![file_entry(&format!("mt_{i}.txt"), &format!("{i}\n"))],
            )
            .await;
    }
    let merge_err =
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project,
            name: "lin".into(),
            commit_id: m_tip,
            expected_version: Some(3),
            expected_commit_id: Some(b_tip),
            allow_non_fast_forward: true,
            initial_policy: None,
            description: None,
            reason: "batched non-ff across merge".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(merge_err.code(), Code::FailedPrecondition, "{merge_err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stored_corrupt_commit_id_length_returns_data_loss() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("corrupt-bm.db");
    let meta = SqliteMetadataStore::open(&db_path).unwrap();
    let store = Arc::new(CompositeStore::new(
        Arc::new(meta),
        Arc::new(MemoryBlobStore::new()),
    ));
    let h = new_harness(store);

    let project = unique("corrupt-proj");
    let repo_a = unique("corrupt-a");
    let repo_b = unique("corrupt-b");
    let ws_a = h.open(&project, &repo_a, "").await;
    let c1 = h
        .commit_files(&ws_a, "c1", vec![file_entry("a.txt", "1\n")])
        .await;
    let c2 = h
        .commit_files(&ws_a, "c2", vec![file_entry("b.txt", "2\n")])
        .await;
    let _ws_b = h.open(&project, &repo_b, "").await;

    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "main".into(),
        commit_id: c1,
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: None,
        description: None,
        reason: "init".into(),
    }))
    .await
    .unwrap();

    // Corrupt stored commit_id bytes directly in SQLite (4 bytes instead of 20).
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute(
            "UPDATE global_bookmarks SET commit_id = X'deadbeef' WHERE project_id = ?1 AND name = 'main'",
            rusqlite::params![&project],
        )
        .unwrap();
        conn.execute(
            "UPDATE global_bookmark_history SET new_commit_id = X'cafe' WHERE project_id = ?1 AND name = 'main'",
            rusqlite::params![&project],
        )
        .unwrap();
    }

    assert_eq!(
        h.bm.get_project_main(Request::new(GetProjectMainRequest {
            project_id: project.clone(),
        }))
        .await
        .unwrap_err()
        .code(),
        Code::DataLoss
    );
    assert_eq!(
        h.bm.get_global_bookmark(Request::new(GetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "main".into(),
        }))
        .await
        .unwrap_err()
        .code(),
        Code::DataLoss
    );
    assert_eq!(
        h.bm.list_global_bookmarks(Request::new(ListGlobalBookmarksRequest {
            project_id: project.clone(),
            prefix: String::new(),
            page_size: 10,
            page_token: String::new(),
        }))
        .await
        .unwrap_err()
        .code(),
        Code::DataLoss
    );
    assert_eq!(
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "main".into(),
            commit_id: c2.clone(),
            expected_version: None,
            expected_commit_id: None,
            allow_non_fast_forward: false,
            initial_policy: None,
            description: None,
            reason: "update corrupt".into(),
        }))
        .await
        .unwrap_err()
        .code(),
        Code::DataLoss
    );
    assert_eq!(
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: c2,
            target_bookmark: "main".into(),
            rebase: false,
            expected_base_commit_id: None,
            reason: "land corrupt".into(),
        }))
        .await
        .unwrap_err()
        .code(),
        Code::DataLoss
    );
    assert_eq!(
        h.bm.sync_global_bookmarks(Request::new(SyncGlobalBookmarksRequest {
            project_id: project.clone(),
            repo_id: repo_b.clone(),
            remote_name: String::new(),
            names: vec![],
            prune: false,
        }))
        .await
        .unwrap_err()
        .code(),
        Code::DataLoss
    );
    assert_eq!(
        h.bm.sync_global_bookmarks(Request::new(SyncGlobalBookmarksRequest {
            project_id: project.clone(),
            repo_id: repo_b,
            remote_name: String::new(),
            names: vec!["main".into()],
            prune: false,
        }))
        .await
        .unwrap_err()
        .code(),
        Code::DataLoss
    );
    assert_eq!(
        h.bm.list_global_bookmark_history(Request::new(ListGlobalBookmarkHistoryRequest {
            project_id: project,
            name: "main".into(),
            page_size: 10,
            before_version: 0,
        }))
        .await
        .unwrap_err()
        .code(),
        Code::DataLoss
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sync_global_bookmarks_enforces_oidc_actor_repo_suffix_and_quarantine() {
    let store = Arc::new(CompositeStore::in_memory());
    let project = unique("sync-guard-proj");
    let repo_bob = "r1_ns_bob".to_string();
    let repo_alice = "r1_ns_alice".to_string();
    let repo_plain = unique("plain");
    let repo_quarantined = "r2_ns_bob".to_string();

    let metrics = ServerMetrics::new();
    let kill_switch = ReconcileKillSwitch::new();
    let authorizer =
        AuthorizedStoreFactory::new(store.clone()).with_actor_repo_suffix_enforcement(true);
    let config = WorkspacesConfig {
        kill_switch: kill_switch.clone(),
        ..WorkspacesConfig::default()
    };
    let ws = JjServerWorkspacesService::new(authorizer, metrics.clone(), config);
    let bm = ws.bookmarks_service();
    let h = BookmarkHarness { ws, bm, store };

    let ws_seed = h.open(&project, &repo_plain, "").await;
    let c1 = h
        .commit_files(&ws_seed, "c1", vec![file_entry("a.txt", "1\n")])
        .await;
    let _ws_bob = h.open(&project, &repo_bob, "").await;
    let _ws_alice = h.open(&project, &repo_alice, "").await;
    let _ws_quar = h.open(&project, &repo_quarantined, "").await;
    kill_switch
        .set_mode(&repo_quarantined, ReconcileRepoMode::Quarantine)
        .unwrap();

    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "main".into(),
        commit_id: c1,
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: None,
        description: None,
        reason: "init main".into(),
    }))
    .await
    .unwrap();

    let bob = CallerIdentity {
        subject: "oidc-actor-bob".to_string(),
        actor_uid: Some("uid-bob".to_string()),
        actor_name: Some("bob".to_string()),
        atespace: Some("ns".to_string()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
    };

    // OIDC actor cannot sync into another actor's repo or an unsuffixed repo.
    for forbidden_repo in [&repo_alice, &repo_plain] {
        assert_eq!(
            h.bm.sync_global_bookmarks(with_identity(
                SyncGlobalBookmarksRequest {
                    project_id: project.clone(),
                    repo_id: forbidden_repo.clone(),
                    remote_name: String::new(),
                    names: vec![],
                    prune: false,
                },
                bob.clone(),
            ))
            .await
            .unwrap_err()
            .code(),
            Code::PermissionDenied,
            "expected PERMISSION_DENIED syncing into {forbidden_repo:?}"
        );
    }

    // OIDC actor can sync into its own matching `<alnum>_<atespace>_<actorName>` repo.
    let ok_sync =
        h.bm.sync_global_bookmarks(with_identity(
            SyncGlobalBookmarksRequest {
                project_id: project.clone(),
                repo_id: repo_bob,
                remote_name: String::new(),
                names: vec![],
                prune: false,
            },
            bob.clone(),
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(ok_sync.changed);
    assert_eq!(ok_sync.updated_count, 1);

    // Quarantined repo is rejected with FAILED_PRECONDITION and increments quarantine counter.
    let quar_before = metrics.snapshot().reconcile_kill_switch_quarantine_total;
    let quar_err =
        h.bm.sync_global_bookmarks(with_identity(
            SyncGlobalBookmarksRequest {
                project_id: project,
                repo_id: repo_quarantined,
                remote_name: String::new(),
                names: vec![],
                prune: false,
            },
            bob,
        ))
        .await
        .unwrap_err();
    assert_eq!(quar_err.code(), Code::FailedPrecondition, "{quar_err}");
    assert_eq!(
        metrics.snapshot().reconcile_kill_switch_quarantine_total,
        quar_before + 1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn land_commit_rebase_strips_secure_sig_and_records_actor_uid() {
    let h = new_harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("sig-uid-proj");
    let ws_main = h.open(&project, &unique("main"), "").await;
    let c1 = h
        .commit_files(&ws_main, "c1", vec![file_entry("a.txt", "1\n")])
        .await;
    let c2 = h
        .commit_files(&ws_main, "c2", vec![file_entry("b.txt", "2\n")])
        .await;

    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "main".into(),
        commit_id: c2,
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: None,
        description: None,
        reason: "init main at c2".into(),
    }))
    .await
    .unwrap();

    // Create a clean side commit off c1, then persist an identical signed copy with `secure_sig`.
    let ws_side = h.open(&project, &unique("side"), &c1).await;
    let unsigned_side_hex = h
        .commit_files(
            &ws_side,
            "signed side",
            vec![file_entry("signed.txt", "s\n")],
        )
        .await;
    let unsigned_side_bytes = hex::decode(&unsigned_side_hex).unwrap();
    let mut signed_commit = h
        .store
        .get_commit_in_project(&project, &unsigned_side_bytes)
        .await
        .unwrap()
        .unwrap();
    signed_commit.commit_id.clear();
    signed_commit.change_id = vec![0x5a; jj_server_common::CHANGE_ID_LENGTH];
    signed_commit.secure_sig = Some(jj_server_common::backend::SecureSig {
        data: Vec::new(),
        sig: b"-----BEGIN PGP SIGNATURE-----\nfake-sig\n-----END PGP SIGNATURE-----".to_vec(),
    });
    let signed_id = verify_or_compute_git_commit_hash(&mut signed_commit).unwrap();
    signed_commit.commit_id = signed_id.clone();
    h.store
        .put_commit(&project, &signed_id, &signed_commit)
        .await
        .unwrap();
    let stored_signed = h
        .store
        .get_commit_in_project(&project, &signed_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        stored_signed.secure_sig.is_some(),
        "precondition: input commit must carry secure_sig"
    );

    let alice = CallerIdentity {
        subject: "oidc-actor-alice".to_string(),
        actor_uid: Some("uid-alice-42".to_string()),
        actor_name: Some("alice".to_string()),
        atespace: Some("ns".to_string()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
    };

    let landed =
        h.bm.land_commit(with_identity(
            LandCommitRequest {
                project_id: project.clone(),
                commit_id: hex::encode(&signed_id),
                target_bookmark: String::new(),
                rebase: true,
                expected_base_commit_id: None,
                reason: "rebase signed commit".into(),
            },
            alice,
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(landed.rebased);
    assert_eq!(landed.rebased_commit_count, 1);

    let landed_bytes = hex::decode(&landed.landed_commit_id).unwrap();
    let rebased_commit = h
        .store
        .get_commit_in_project(&project, &landed_bytes)
        .await
        .unwrap()
        .expect("rebased commit must be stored");
    assert!(
        rebased_commit.secure_sig.is_none(),
        "rebased commit must strip original secure_sig"
    );
    assert_eq!(
        rebased_commit
            .external_ids
            .get(ACTOR_SUB_EXTERNAL_ID_KEY)
            .map(Vec::as_slice),
        Some(b"oidc-actor-alice".as_slice())
    );
    assert_eq!(
        rebased_commit
            .external_ids
            .get(ACTOR_UID_EXTERNAL_ID_KEY)
            .map(Vec::as_slice),
        Some(b"uid-alice-42".as_slice())
    );

    let files = h.checkout_files(&project, &landed.landed_commit_id).await;
    assert_eq!(
        files,
        BTreeSet::from([
            ("a.txt".into(), "1\n".into()),
            ("b.txt".into(), "2\n".into()),
            ("signed.txt".into(), "s\n".into()),
        ])
    );
}

fn prometheus_rpc_duration_count(metrics: &ServerMetrics) -> u64 {
    let body = metrics.render_prometheus();
    body.lines()
        .filter_map(|line| {
            line.strip_prefix("jj_server_rpc_duration_seconds_count{")
                .and_then(|rest| rest.rsplit_once(' '))
                .map(|(_, value)| value.parse::<u64>().expect("numeric rpc_duration count"))
        })
        .sum()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bookmarks_spawned_server_e2e_health_auth_and_metrics() {
    use aws_lc_rs::rand::SystemRandom;
    use aws_lc_rs::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair};
    use axum::routing::get;
    use axum::{Json, Router};
    use jj_server_common::v1::bookmarks_client::BookmarksClient;
    use jj_server_common::v1::bookmarks_server::BookmarksServer;
    use jj_server_common::v1::workspaces_client::WorkspacesClient;
    use jj_server_common::v1::workspaces_server::WorkspacesServer;
    use jsonwebtoken::jwk::{Jwk, JwkSet, PublicKeyUse};
    use jsonwebtoken::{Algorithm, EncodingKey, Header};
    use serde_json::json;
    use std::time::{SystemTime, UNIX_EPOCH};
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::metadata::MetadataValue;
    use tonic::transport::{Endpoint, Server};
    use tonic_health::pb::HealthCheckRequest;
    use tonic_health::pb::health_check_response::ServingStatus;
    use tonic_health::pb::health_client::HealthClient;

    let _ = jsonwebtoken::crypto::aws_lc::DEFAULT_PROVIDER.install_default();
    let rng = SystemRandom::new();
    let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng).unwrap();
    let encoding_key = EncodingKey::from_ec_der(pkcs8.as_ref());
    let mut jwk = Jwk::from_encoding_key(&encoding_key, Algorithm::ES256).unwrap();
    jwk.common.key_id = Some("e2e-es256".to_string());
    jwk.common.public_key_use = Some(PublicKeyUse::Signature);
    let jwks = JwkSet { keys: vec![jwk] };

    // Spin up a loopback mock OIDC Discovery + JWKS HTTP server for worker-for-actor JWTs.
    let oidc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let oidc_addr = oidc_listener.local_addr().unwrap();
    let issuer = format!("http://{oidc_addr}");
    let issuer_for_disc = issuer.clone();
    let jwks_for_route = jwks.clone();
    let oidc_router = Router::new()
        .route(
            "/.well-known/openid-configuration",
            get(move || {
                let iss = issuer_for_disc.clone();
                async move {
                    Json(json!({
                        "issuer": iss,
                        "jwks_uri": format!("{iss}/jwks.json"),
                    }))
                }
            }),
        )
        .route(
            "/jwks.json",
            get(move || {
                let set = jwks_for_route.clone();
                async move { Json(set) }
            }),
        );
    let (oidc_shutdown_tx, oidc_shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let oidc_task = tokio::spawn(async move {
        let _ = axum::serve(oidc_listener, oidc_router)
            .with_graceful_shutdown(async move {
                let _ = oidc_shutdown_rx.await;
            })
            .await;
    });

    let audience = "jj-server-e2e";
    let static_secret = "e2e-static-secret-token";
    let commit_authority = Arc::new(
        CommitTokenAuthority::from_secret(b"0123456789abcdef0123456789abcdef".to_vec(), 600)
            .unwrap(),
    );
    let auth_config = ServerAuthConfig {
        static_tokens: BearerAuthInterceptor::from_tokens(vec![static_secret.to_string()]),
        oidc: Some(OidcAuthConfig::new(issuer.clone(), audience)),
        k8s_tokenreview: None,
    };
    let auth_layer =
        ServerAuthLayer::new_with_commit_tokens(auth_config.clone(), Arc::clone(&commit_authority))
            .unwrap();

    let store = Arc::new(CompositeStore::in_memory());
    let metrics = ServerMetrics::new();
    let authorizer = AuthorizedStoreFactory::from_auth_config(store, &auth_config);
    let workspaces_svc =
        JjServerWorkspacesService::new(authorizer, metrics.clone(), WorkspacesConfig::default());
    let bookmarks_svc = workspaces_svc.bookmarks_service();

    let (mut health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter
        .set_service_status("", tonic_health::ServingStatus::Serving)
        .await;
    health_reporter
        .set_serving::<BookmarksServer<JjServerBookmarksService>>()
        .await;

    let grpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = grpc_listener.local_addr().unwrap();
    let incoming = TcpListenerStream::new(grpc_listener);
    let (grpc_shutdown_tx, grpc_shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let server_metrics = metrics.clone();
    let grpc_task = tokio::spawn(async move {
        let _ = Server::builder()
            .layer(MetricsLayer::new(server_metrics.clone()))
            .layer(ResilienceLayer::new(server_metrics))
            .layer(auth_layer)
            .add_service(health_service)
            .add_service(WorkspacesServer::new(workspaces_svc))
            .add_service(BookmarksServer::new(bookmarks_svc))
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = grpc_shutdown_rx.await;
            })
            .await;
    });

    let channel = Endpoint::from_shared(format!("http://{grpc_addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut health_client = HealthClient::new(channel.clone());
    let mut ws_client = WorkspacesClient::new(channel.clone());
    let mut bm_client = BookmarksClient::new(channel);

    fn with_bearer<T>(req_body: T, token: &str) -> Request<T> {
        let mut req = Request::new(req_body);
        let val = tonic::metadata::MetadataValue::try_from(format!("Bearer {token}")).unwrap();
        req.metadata_mut().insert("authorization", val);
        req
    }

    // 1. Health check for `jj_server.v1.Bookmarks` succeeds unauthenticated and is not counted.
    let health_resp = health_client
        .check(HealthCheckRequest {
            service: "jj_server.v1.Bookmarks".to_string(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(health_resp.status, ServingStatus::Serving as i32);
    assert_eq!(prometheus_rpc_duration_count(&metrics), 0);

    // 2. Unauthenticated Bookmarks RPC fails UNAUTHENTICATED and is not counted in metrics.
    let project = unique("e2e-proj");
    let unauth_err = bm_client
        .get_project_main(Request::new(GetProjectMainRequest {
            project_id: project.clone(),
        }))
        .await
        .unwrap_err();
    assert_eq!(unauth_err.code(), Code::Unauthenticated, "{unauth_err}");
    assert_eq!(prometheus_rpc_duration_count(&metrics), 0);

    // 3. Seed two commits via authenticated WorkspacesClient, then exercise BookmarksClient
    //    writes + reads and confirm MetricsLayer counts every `/jj_server.v1.Bookmarks/*` call.
    let ws_id = ws_client
        .open_workspace(with_bearer(
            OpenWorkspaceRequest {
                project_id: project.clone(),
                repo_id: unique("e2e-repo"),
                name: "default".into(),
                base_commit_id: String::new(),
            },
            static_secret,
        ))
        .await
        .unwrap()
        .into_inner()
        .workspace_id;
    let c1 = ws_client
        .run_actions(with_bearer(
            RunActionsRequest {
                workspace_id: ws_id.clone(),
                min_seq: 0,
                actions: vec![act(action::Action::Commit(CommitAction {
                    message: "c1".into(),
                    paths: vec![],
                }))],
                inline_changes: vec![file_entry("a.txt", "1\n")],
                expected_wc_commit_id: String::new(),
            },
            static_secret,
        ))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;
    let c2 = ws_client
        .run_actions(with_bearer(
            RunActionsRequest {
                workspace_id: ws_id,
                min_seq: 0,
                actions: vec![act(action::Action::Commit(CommitAction {
                    message: "c2".into(),
                    paths: vec![],
                }))],
                inline_changes: vec![file_entry("b.txt", "2\n")],
                expected_wc_commit_id: String::new(),
            },
            static_secret,
        ))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;

    let count_before_bm = prometheus_rpc_duration_count(&metrics);
    let set_resp = bm_client
        .set_global_bookmark(with_bearer(
            SetGlobalBookmarkRequest {
                project_id: project.clone(),
                name: "main".into(),
                commit_id: c1.clone(),
                expected_version: Some(0),
                expected_commit_id: None,
                allow_non_fast_forward: false,
                initial_policy: None,
                description: None,
                reason: "init".into(),
            },
            static_secret,
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(set_resp.changed);
    assert!(set_resp.bookmark.as_ref().unwrap().is_default);

    let land_resp = bm_client
        .land_commit(with_bearer(
            LandCommitRequest {
                project_id: project.clone(),
                commit_id: c2.clone(),
                target_bookmark: String::new(),
                rebase: false,
                expected_base_commit_id: Some(c1.clone()),
                reason: "land c2".into(),
            },
            static_secret,
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(land_resp.changed);
    assert_eq!(land_resp.landed_commit_id, c2);

    let main_resp = bm_client
        .get_project_main(with_bearer(
            GetProjectMainRequest {
                project_id: project.clone(),
            },
            static_secret,
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(main_resp.initialized);
    assert_eq!(main_resp.bookmark.unwrap().commit_id, c2);

    let list_resp = bm_client
        .list_global_bookmarks(with_bearer(
            ListGlobalBookmarksRequest {
                project_id: project.clone(),
                prefix: String::new(),
                page_size: 10,
                page_token: String::new(),
            },
            static_secret,
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(list_resp.bookmarks.len(), 1);
    assert_eq!(
        prometheus_rpc_duration_count(&metrics),
        count_before_bm + 4,
        "MetricsLayer must record all 4 authenticated /jj_server.v1.Bookmarks/* calls"
    );
    let prom = metrics.render_prometheus();
    for method in [
        "SetGlobalBookmark",
        "LandCommit",
        "GetProjectMain",
        "ListGlobalBookmarks",
    ] {
        let expected = format!(
            "jj_server_rpc_duration_seconds_count{{grpc_service=\"jj_server.v1.Bookmarks\",grpc_method=\"{method}\"}} 1\n"
        );
        assert!(prom.contains(&expected), "missing {expected:?} in:\n{prom}");
    }

    // 4. CommitScoped token is rejected by ServerAuthLayer on Bookmarks reads.
    let (commit_tok, _) = commit_authority
        .mint(&project, &c1, None, None, None, "commit-reader")
        .unwrap();
    let mut scoped_req = Request::new(GetProjectMainRequest {
        project_id: project.clone(),
    });
    scoped_req.metadata_mut().insert(
        COMMIT_TOKEN_HEADER,
        MetadataValue::try_from(commit_tok).unwrap(),
    );
    let scoped_err = bm_client.get_project_main(scoped_req).await.unwrap_err();
    assert_eq!(scoped_err.code(), Code::PermissionDenied, "{scoped_err}");

    // 5. worker-for-actor OIDC JWT: read-only Bookmarks RPCs succeed, writes fail PERMISSION_DENIED.
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let mut header = Header::new(Algorithm::ES256);
    header.kid = Some("e2e-es256".to_string());
    let worker_jwt = jsonwebtoken::encode(
        &header,
        &json!({
            "iss": issuer,
            "aud": audience,
            "sub": "oidc-worker-alice",
            "exp": now + 600,
            "iat": now,
            "actor.ate.dev": {
                "atespace": "ns",
                "actorName": "alice",
                "actorUID": "uid-alice",
            },
            "worker-for-actor": true,
        }),
        &encoding_key,
    )
    .unwrap();

    let worker_read = bm_client
        .get_project_main(with_bearer(
            GetProjectMainRequest {
                project_id: project.clone(),
            },
            &worker_jwt,
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(worker_read.bookmark.unwrap().commit_id, c2);

    let worker_write_err = bm_client
        .set_global_bookmark(with_bearer(
            SetGlobalBookmarkRequest {
                project_id: project.clone(),
                name: "worker-denied".into(),
                commit_id: c1.clone(),
                expected_version: None,
                expected_commit_id: None,
                allow_non_fast_forward: false,
                initial_policy: None,
                description: None,
                reason: String::new(),
            },
            &worker_jwt,
        ))
        .await
        .unwrap_err();
    assert_eq!(
        worker_write_err.code(),
        Code::PermissionDenied,
        "{worker_write_err}"
    );

    let worker_land_err = bm_client
        .land_commit(with_bearer(
            LandCommitRequest {
                project_id: project,
                commit_id: c1,
                target_bookmark: String::new(),
                rebase: false,
                expected_base_commit_id: None,
                reason: String::new(),
            },
            &worker_jwt,
        ))
        .await
        .unwrap_err();
    assert_eq!(
        worker_land_err.code(),
        Code::PermissionDenied,
        "{worker_land_err}"
    );

    let _ = grpc_shutdown_tx.send(());
    let _ = oidc_shutdown_tx.send(());
    let _ = grpc_task.await;
    let _ = oidc_task.await;
}

type PreSetCasHook = Box<dyn FnOnce() -> futures::future::BoxFuture<'static, ()> + Send>;

enum SetCasHook {
    RunThenProceed(PreSetCasHook),
    FailTransientCasConflict,
    RunThenFailCasConflict(PreSetCasHook),
}

struct BookmarkCasHookMeta {
    inner: Arc<crate::store::MemoryMetadataStore>,
    set_cas_calls: std::sync::atomic::AtomicUsize,
    batch_commit_calls: std::sync::atomic::AtomicUsize,
    db_read_calls: std::sync::atomic::AtomicUsize,
    list_bookmarks_calls: std::sync::atomic::AtomicUsize,
    hooks: std::sync::Mutex<std::collections::VecDeque<SetCasHook>>,
    op_heads_cas_hooks: std::sync::Mutex<std::collections::VecDeque<SetCasHook>>,
}

impl BookmarkCasHookMeta {
    fn new(inner: Arc<crate::store::MemoryMetadataStore>) -> Self {
        Self {
            inner,
            set_cas_calls: std::sync::atomic::AtomicUsize::new(0),
            batch_commit_calls: std::sync::atomic::AtomicUsize::new(0),
            db_read_calls: std::sync::atomic::AtomicUsize::new(0),
            list_bookmarks_calls: std::sync::atomic::AtomicUsize::new(0),
            hooks: std::sync::Mutex::new(std::collections::VecDeque::new()),
            op_heads_cas_hooks: std::sync::Mutex::new(std::collections::VecDeque::new()),
        }
    }

    fn push_hook(&self, hook: SetCasHook) {
        self.hooks.lock().unwrap().push_back(hook);
    }

    fn push_op_heads_cas_hook(&self, hook: SetCasHook) {
        self.op_heads_cas_hooks.lock().unwrap().push_back(hook);
    }

    async fn run_hook(
        queue: &std::sync::Mutex<std::collections::VecDeque<SetCasHook>>,
    ) -> crate::store::StoreResult<()> {
        let hook = queue.lock().unwrap().pop_front();
        match hook {
            Some(SetCasHook::RunThenProceed(f)) => f().await,
            Some(SetCasHook::FailTransientCasConflict) => {
                return Err(crate::store::StoreError::CasConflict(
                    "simulated transient Spanner abort".to_string(),
                ));
            }
            Some(SetCasHook::RunThenFailCasConflict(f)) => {
                f().await;
                return Err(crate::store::StoreError::CasConflict(
                    "simulated final-attempt CAS race".to_string(),
                ));
            }
            None => {}
        }
        Ok(())
    }

    fn reset_counters(&self) {
        use std::sync::atomic::Ordering;
        self.set_cas_calls.store(0, Ordering::SeqCst);
        self.batch_commit_calls.store(0, Ordering::SeqCst);
        self.db_read_calls.store(0, Ordering::SeqCst);
        self.list_bookmarks_calls.store(0, Ordering::SeqCst);
    }
}

#[tonic::async_trait]
impl crate::store::MetadataStore for BookmarkCasHookMeta {
    fn backend_name(&self) -> &'static str {
        self.inner.backend_name()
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
        self.db_read_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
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
    async fn get_commits_with_generations_batch(
        &self,
        project_id: &str,
        commit_ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<
        std::collections::HashMap<Vec<u8>, (jj_server_common::backend::Commit, u64)>,
    > {
        self.batch_commit_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner
            .get_commits_with_generations_batch(project_id, commit_ids)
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
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner.update_op_heads(repo_id, old_ids, new_id).await
    }
    async fn update_op_heads_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        old_head_ids: &[Vec<u8>],
        new_head_id: &[u8],
        require_op_exists: bool,
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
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
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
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
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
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
        Self::run_hook(&self.op_heads_cas_hooks).await?;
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
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_workspace_cas_for_project(
                expected_project_id,
                workspace,
                expected_operation_id,
                require_operation_exists,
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
    async fn get_project_default_bookmark(
        &self,
        project_id: &str,
    ) -> crate::store::StoreResult<Option<String>> {
        self.db_read_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.get_project_default_bookmark(project_id).await
    }
    async fn set_project_default_bookmark(
        &self,
        project_id: &str,
        default_bookmark: &str,
        expected: Option<&str>,
        apply_mainline_policy: bool,
        updated_by: &str,
        updated_at_ms: i64,
    ) -> crate::store::StoreResult<(String, Option<crate::store::GlobalBookmarkRecord>)> {
        Self::run_hook(&self.hooks).await?;
        self.inner
            .set_project_default_bookmark(
                project_id,
                default_bookmark,
                expected,
                apply_mainline_policy,
                updated_by,
                updated_at_ms,
            )
            .await
    }
    async fn get_global_bookmark(
        &self,
        project_id: &str,
        name: &str,
    ) -> crate::store::StoreResult<Option<crate::store::GlobalBookmarkRecord>> {
        self.db_read_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.get_global_bookmark(project_id, name).await
    }
    async fn list_global_bookmarks(
        &self,
        project_id: &str,
        prefix: Option<&str>,
        after_name: Option<&str>,
        limit: usize,
    ) -> crate::store::StoreResult<Vec<crate::store::GlobalBookmarkRecord>> {
        self.list_bookmarks_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner
            .list_global_bookmarks(project_id, prefix, after_name, limit)
            .await
    }
    async fn set_global_bookmark_cas(
        &self,
        input: &crate::store::SetGlobalBookmarkInput,
    ) -> crate::store::StoreResult<crate::store::SetGlobalBookmarkOutcome> {
        self.set_cas_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Self::run_hook(&self.hooks).await?;
        self.inner.set_global_bookmark_cas(input).await
    }
    async fn update_global_bookmark_policy_cas(
        &self,
        input: &crate::store::UpdateGlobalBookmarkPolicyInput,
    ) -> crate::store::StoreResult<crate::store::GlobalBookmarkRecord> {
        Self::run_hook(&self.hooks).await?;
        self.inner.update_global_bookmark_policy_cas(input).await
    }
    async fn delete_global_bookmark_cas(
        &self,
        input: &crate::store::DeleteGlobalBookmarkInput,
    ) -> crate::store::StoreResult<Option<u64>> {
        Self::run_hook(&self.hooks).await?;
        self.inner.delete_global_bookmark_cas(input).await
    }
    async fn list_global_bookmark_history(
        &self,
        project_id: &str,
        name: &str,
        before_version: Option<u64>,
        limit: usize,
    ) -> crate::store::StoreResult<Vec<crate::store::GlobalBookmarkHistoryRecord>> {
        self.inner
            .list_global_bookmark_history(project_id, name, before_version, limit)
            .await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn land_commit_expected_base_retries_internal_cas_races_and_rejects_commit_moves() {
    use std::sync::atomic::Ordering;

    use crate::store::{
        GlobalBookmarkCasExpectation, GlobalBookmarkPolicy as StorePolicy, MemoryMetadataStore,
        MetadataStore as _, SetGlobalBookmarkInput, UpdateGlobalBookmarkPolicyInput,
    };

    let inner_meta = Arc::new(MemoryMetadataStore::new());
    let hooked_meta = Arc::new(BookmarkCasHookMeta::new(Arc::clone(&inner_meta)));
    let store = Arc::new(CompositeStore::new(
        hooked_meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    ));
    let metrics = ServerMetrics::new();
    let ws = JjServerWorkspacesService::new(
        AuthorizedStoreFactory::new(Arc::clone(&store)),
        metrics.clone(),
        WorkspacesConfig::default(),
    );
    let h = BookmarkHarness {
        bm: ws.bookmarks_service(),
        ws,
        store,
    };

    let project = unique("land-cas-proj");
    let ws_a = h.open(&project, &unique("repo-a"), "").await;
    let base = h
        .commit_files(&ws_a, "base", vec![file_entry("base.txt", "0\n")])
        .await;
    let ff1 = h
        .commit_files(&ws_a, "ff1", vec![file_entry("a1.txt", "1\n")])
        .await;

    // Sibling repo B writes a 2-commit stack off `base` needing rebase onto `ff1`.
    let ws_b = h.open(&project, &unique("repo-b"), &base).await;
    let _b1 = h
        .commit_files(&ws_b, "b1", vec![file_entry("b1.txt", "1\n")])
        .await;
    let b2 = h
        .commit_files(&ws_b, "b2", vec![file_entry("b2.txt", "2\n")])
        .await;

    // Bootstrap `main` at `ff1` (version 1).
    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "main".into(),
        commit_id: ff1.clone(),
        expected_version: Some(0),
        expected_commit_id: Some(String::new()),
        allow_non_fast_forward: false,
        initial_policy: None,
        description: None,
        reason: "init main".into(),
    }))
    .await
    .unwrap();

    // 1. Concurrent UpdateGlobalBookmarkPolicy bumps `main` version 1 -> 2 while `commit_id`
    //    stays `ff1`. LandCommit(expected_base_commit_id = Some(ff1)) must retry and succeed,
    //    batch-fetch the rebase stack, and record the 2 rebased commits in ServerMetrics.
    let meta_for_policy = Arc::clone(&inner_meta);
    let proj_for_policy = project.clone();
    hooked_meta.reset_counters();
    hooked_meta.push_hook(SetCasHook::RunThenProceed(Box::new(move || {
        Box::pin(async move {
            meta_for_policy
                .update_global_bookmark_policy_cas(&UpdateGlobalBookmarkPolicyInput {
                    project_id: proj_for_policy,
                    name: "main".into(),
                    policy: StorePolicy::mainline_defaults(),
                    description: Some("policy bump".into()),
                    expected_version: Some(1),
                    updated_by: "admin".into(),
                    updated_at_ms: 100,
                    reason: "concurrent policy update".into(),
                })
                .await
                .unwrap();
        })
    })));
    let commits_before = metrics.snapshot().total_commits;
    let landed =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: b2,
            target_bookmark: "main".into(),
            rebase: true,
            expected_base_commit_id: Some(ff1.clone()),
            reason: "land across policy race".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(landed.changed);
    assert!(landed.rebased);
    assert_eq!(landed.rebased_commit_count, 2);
    assert_eq!(landed.bookmark.as_ref().unwrap().version, 3);
    assert_eq!(
        hooked_meta.set_cas_calls.load(Ordering::SeqCst),
        2,
        "LandCommit must retry after internal version-only CasConflict"
    );
    assert!(
        hooked_meta.batch_commit_calls.load(Ordering::SeqCst) >= 1,
        "collect_linear_rebase_stack must batch-fetch range commits"
    );
    assert_eq!(
        metrics.snapshot().total_commits,
        commits_before + 2,
        "LandCommit must record each landed rebased commit once"
    );
    let cur_main = landed.landed_commit_id;

    // 2. Concurrent default-bookmark flip while creating a new bookmark with
    //    expected_base_commit_id = Some("") must retry and apply the updated default policy.
    let meta_for_default = Arc::clone(&inner_meta);
    let proj_for_default = project.clone();
    hooked_meta.reset_counters();
    hooked_meta.push_hook(SetCasHook::RunThenProceed(Box::new(move || {
        Box::pin(async move {
            meta_for_default
                .set_project_default_bookmark(&proj_for_default, "release", None, false, "admin", 2)
                .await
                .unwrap();
        })
    })));
    let created_release =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: cur_main.clone(),
            target_bookmark: "release".into(),
            rebase: false,
            expected_base_commit_id: Some(String::new()),
            reason: "init release across default flip".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    let rel_bm = created_release.bookmark.unwrap();
    assert!(rel_bm.is_default);
    assert!(rel_bm.policy.unwrap().fast_forward_only);
    assert_eq!(hooked_meta.set_cas_calls.load(Ordering::SeqCst), 2);

    // 3. Genuine concurrent commit move on `main` still fails with FAILED_PRECONDITION.
    let ws_c = h.open(&project, &unique("repo-c"), &cur_main).await;
    let moved_main = h
        .commit_files(&ws_c, "moved", vec![file_entry("c1.txt", "1\n")])
        .await;
    let ws_d = h.open(&project, &unique("repo-d"), &cur_main).await;
    let d_change = h
        .commit_files(&ws_d, "d", vec![file_entry("d1.txt", "1\n")])
        .await;

    let meta_for_move = Arc::clone(&inner_meta);
    let proj_for_move = project.clone();
    let moved_main_bytes = hex::decode(&moved_main).unwrap();
    hooked_meta.reset_counters();
    hooked_meta.push_hook(SetCasHook::RunThenProceed(Box::new(move || {
        Box::pin(async move {
            meta_for_move
                .set_global_bookmark_cas(&SetGlobalBookmarkInput {
                    project_id: proj_for_move,
                    name: "main".into(),
                    commit_id: moved_main_bytes,
                    cas: GlobalBookmarkCasExpectation::default(),
                    create_policy: None,
                    expected_is_default: None,
                    description: None,
                    updated_by: "other".into(),
                    updated_at_ms: 200,
                    reason: "concurrent move".into(),
                })
                .await
                .unwrap();
        })
    })));
    let move_err =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: d_change.clone(),
            target_bookmark: "main".into(),
            rebase: true,
            expected_base_commit_id: Some(cur_main),
            reason: "should fail precondition on real commit move".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(move_err.code(), Code::FailedPrecondition, "{move_err}");

    // 4. Genuine commit move on the final retry attempt (attempt 8) still returns
    //    FAILED_PRECONDITION via the post-loop precheck.
    let ws_e = h.open(&project, &unique("repo-e"), &moved_main).await;
    let moved_on_final = h
        .commit_files(&ws_e, "moved final", vec![file_entry("e1.txt", "1\n")])
        .await;
    for _ in 0..7 {
        hooked_meta.push_hook(SetCasHook::FailTransientCasConflict);
    }
    let meta_for_final = Arc::clone(&inner_meta);
    let proj_for_final = project.clone();
    let moved_final_bytes = hex::decode(&moved_on_final).unwrap();
    hooked_meta.push_hook(SetCasHook::RunThenFailCasConflict(Box::new(move || {
        Box::pin(async move {
            meta_for_final
                .set_global_bookmark_cas(&SetGlobalBookmarkInput {
                    project_id: proj_for_final,
                    name: "main".into(),
                    commit_id: moved_final_bytes,
                    cas: GlobalBookmarkCasExpectation::default(),
                    create_policy: None,
                    expected_is_default: None,
                    description: None,
                    updated_by: "other".into(),
                    updated_at_ms: 300,
                    reason: "final attempt move".into(),
                })
                .await
                .unwrap();
        })
    })));
    let final_move_err =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: d_change.clone(),
            target_bookmark: "main".into(),
            rebase: true,
            expected_base_commit_id: Some(moved_main),
            reason: "final attempt moved".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(
        final_move_err.code(),
        Code::FailedPrecondition,
        "{final_move_err}"
    );

    // 5. Exhausting all retries with only transient CasConflicts while commit_id still matches
    //    returns ABORTED (retryable).
    for _ in 0..8 {
        hooked_meta.push_hook(SetCasHook::FailTransientCasConflict);
    }
    let aborted_err =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project,
            commit_id: d_change,
            target_bookmark: "main".into(),
            rebase: true,
            expected_base_commit_id: Some(moved_on_final),
            reason: "transient aborts".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(aborted_err.code(), Code::Aborted, "{aborted_err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn set_global_bookmark_cas_conflict_classification_and_fast_fail_admin_auth() {
    use std::sync::atomic::Ordering;

    use crate::store::{
        GlobalBookmarkCasExpectation, GlobalBookmarkPolicy as StorePolicy, MemoryMetadataStore,
        MetadataStore as _, SetGlobalBookmarkInput, UpdateGlobalBookmarkPolicyInput,
    };

    let inner_meta = Arc::new(MemoryMetadataStore::new());
    let hooked_meta = Arc::new(BookmarkCasHookMeta::new(Arc::clone(&inner_meta)));
    let store = Arc::new(CompositeStore::new(
        hooked_meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    ));
    let authorizer =
        AuthorizedStoreFactory::new(Arc::clone(&store)).with_actor_repo_suffix_enforcement(true);
    let h = new_harness_with_authorizer(store, authorizer);

    let project = unique("set-cas-proj");
    let ws = h.open(&project, &unique("repo"), "").await;
    let c1 = h
        .commit_files(&ws, "c1", vec![file_entry("a.txt", "1\n")])
        .await;
    let c2 = h
        .commit_files(&ws, "c2", vec![file_entry("b.txt", "2\n")])
        .await;
    let c3 = h
        .commit_files(&ws, "c3", vec![file_entry("c.txt", "3\n")])
        .await;

    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "main".into(),
        commit_id: c1.clone(),
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: None,
        description: None,
        reason: "init".into(),
    }))
    .await
    .unwrap();

    // 1. Caller pins expected_commit_id = Some(c1) only; concurrent policy update bumps version
    //    1 -> 2 while commit_id stays c1 -> must return ABORTED (retryable), not FAILED_PRECONDITION.
    let meta_for_policy = Arc::clone(&inner_meta);
    let proj_for_policy = project.clone();
    hooked_meta.push_hook(SetCasHook::RunThenProceed(Box::new(move || {
        Box::pin(async move {
            meta_for_policy
                .update_global_bookmark_policy_cas(&UpdateGlobalBookmarkPolicyInput {
                    project_id: proj_for_policy,
                    name: "main".into(),
                    policy: StorePolicy::mainline_defaults(),
                    description: Some("policy bump".into()),
                    expected_version: Some(1),
                    updated_by: "admin".into(),
                    updated_at_ms: 100,
                    reason: "policy bump".into(),
                })
                .await
                .unwrap();
        })
    })));
    let policy_race_err =
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "main".into(),
            commit_id: c2.clone(),
            expected_version: None,
            expected_commit_id: Some(c1.clone()),
            allow_non_fast_forward: false,
            initial_policy: None,
            description: None,
            reason: "ff across policy bump".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(policy_race_err.code(), Code::Aborted, "{policy_race_err}");

    // 2. Caller pins expected_version = Some(2); concurrent policy update bumps version 2 -> 3
    //    -> caller's own expected_version failed, so must return FAILED_PRECONDITION.
    let meta_for_ver = Arc::clone(&inner_meta);
    let proj_for_ver = project.clone();
    hooked_meta.push_hook(SetCasHook::RunThenProceed(Box::new(move || {
        Box::pin(async move {
            meta_for_ver
                .update_global_bookmark_policy_cas(&UpdateGlobalBookmarkPolicyInput {
                    project_id: proj_for_ver,
                    name: "main".into(),
                    policy: StorePolicy::mainline_defaults(),
                    description: Some("policy bump 2".into()),
                    expected_version: Some(2),
                    updated_by: "admin".into(),
                    updated_at_ms: 101,
                    reason: "policy bump 2".into(),
                })
                .await
                .unwrap();
        })
    })));
    let ver_race_err =
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "main".into(),
            commit_id: c2.clone(),
            expected_version: Some(2),
            expected_commit_id: None,
            allow_non_fast_forward: false,
            initial_policy: None,
            description: None,
            reason: "ff with stale version".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(
        ver_race_err.code(),
        Code::FailedPrecondition,
        "{ver_race_err}"
    );

    // 3. Transient Spanner abort while caller's expected_version + expected_commit_id still hold
    //    must return ABORTED.
    hooked_meta.push_hook(SetCasHook::FailTransientCasConflict);
    let transient_err =
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "main".into(),
            commit_id: c2.clone(),
            expected_version: Some(3),
            expected_commit_id: Some(c1.clone()),
            allow_non_fast_forward: false,
            initial_policy: None,
            description: None,
            reason: "transient abort".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(transient_err.code(), Code::Aborted, "{transient_err}");

    // 4. Caller pins expected_commit_id = Some(c1); concurrent writer moves commit_id to c2
    //    -> must return FAILED_PRECONDITION.
    let meta_for_move = Arc::clone(&inner_meta);
    let proj_for_move = project.clone();
    let c2_bytes = hex::decode(&c2).unwrap();
    hooked_meta.push_hook(SetCasHook::RunThenProceed(Box::new(move || {
        Box::pin(async move {
            meta_for_move
                .set_global_bookmark_cas(&SetGlobalBookmarkInput {
                    project_id: proj_for_move,
                    name: "main".into(),
                    commit_id: c2_bytes,
                    cas: GlobalBookmarkCasExpectation::default(),
                    create_policy: None,
                    expected_is_default: None,
                    description: None,
                    updated_by: "other".into(),
                    updated_at_ms: 102,
                    reason: "concurrent move".into(),
                })
                .await
                .unwrap();
        })
    })));
    let move_err =
        h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "main".into(),
            commit_id: c3,
            expected_version: None,
            expected_commit_id: Some(c1.clone()),
            allow_non_fast_forward: false,
            initial_policy: None,
            description: None,
            reason: "stale commit".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(move_err.code(), Code::FailedPrecondition, "{move_err}");

    // 5. Confined OidcActor calling SetGlobalBookmark with initial_policy or
    //    allow_non_fast_forward=true fails fast with PERMISSION_DENIED before any DB reads.
    let actor = CallerIdentity {
        subject: "oidc-actor-fastfail".to_string(),
        actor_uid: Some("uid-fastfail".to_string()),
        actor_name: Some("fastfail".to_string()),
        atespace: Some("ns".to_string()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
    };
    hooked_meta.reset_counters();
    let fast_fail_err =
        h.bm.set_global_bookmark(with_identity(
            SetGlobalBookmarkRequest {
                project_id: "nonexistent-project".into(),
                name: "main".into(),
                commit_id: c1.clone(),
                expected_version: Some(0),
                expected_commit_id: None,
                allow_non_fast_forward: false,
                initial_policy: Some(GlobalBookmarkPolicy::default()),
                description: None,
                reason: "unauthorized initial_policy".into(),
            },
            actor.clone(),
        ))
        .await
        .unwrap_err();
    assert_eq!(
        fast_fail_err.code(),
        Code::PermissionDenied,
        "{fast_fail_err}"
    );
    assert_eq!(
        hooked_meta.db_read_calls.load(Ordering::SeqCst),
        0,
        "unauthorized SetGlobalBookmark(initial_policy) must fail before any DB reads"
    );

    hooked_meta.reset_counters();
    let force_fast_fail_err =
        h.bm.set_global_bookmark(with_identity(
            SetGlobalBookmarkRequest {
                project_id: "nonexistent-project".into(),
                name: "main".into(),
                commit_id: c1,
                expected_version: Some(1),
                expected_commit_id: None,
                allow_non_fast_forward: true,
                initial_policy: None,
                description: None,
                reason: "unauthorized force push".into(),
            },
            actor,
        ))
        .await
        .unwrap_err();
    assert_eq!(
        force_fast_fail_err.code(),
        Code::PermissionDenied,
        "{force_fast_fail_err}"
    );
    assert_eq!(
        hooked_meta.db_read_calls.load(Ordering::SeqCst),
        0,
        "unauthorized SetGlobalBookmark(allow_non_fast_forward=true) must fail before any DB reads"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sync_global_bookmarks_honors_expired_rpc_deadline() {
    let h = new_harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("sync-deadline-proj");
    let repo = unique("sync-deadline-repo");
    let ws = h.open(&project, &repo, "").await;
    let c1 = h
        .commit_files(&ws, "c1", vec![file_entry("a.txt", "1\n")])
        .await;
    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "main".into(),
        commit_id: c1,
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: None,
        description: None,
        reason: "init".into(),
    }))
    .await
    .unwrap();

    // Full-sync pagination loop must fail immediately when RPC deadline is expired.
    let full_err = with_rpc_deadline(
        Some(std::time::Instant::now()),
        h.bm.sync_global_bookmarks(Request::new(SyncGlobalBookmarksRequest {
            project_id: project.clone(),
            repo_id: repo.clone(),
            remote_name: String::new(),
            names: vec![],
            prune: false,
        })),
    )
    .await
    .unwrap_err();
    assert_eq!(full_err.code(), Code::DeadlineExceeded, "{full_err}");

    // Explicit-names fetch loop must also fail immediately when RPC deadline is expired.
    let explicit_err = with_rpc_deadline(
        Some(std::time::Instant::now()),
        h.bm.sync_global_bookmarks(Request::new(SyncGlobalBookmarksRequest {
            project_id: project,
            repo_id: repo,
            remote_name: String::new(),
            names: vec!["main".into()],
            prune: false,
        })),
    )
    .await
    .unwrap_err();
    assert_eq!(
        explicit_err.code(),
        Code::DeadlineExceeded,
        "{explicit_err}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sync_global_bookmarks_prune_preserves_tracking_tombstone_on_local_divergence() {
    let h = new_harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("sync-tombstone-proj");
    let repo_a = unique("sync-tombstone-a");
    let repo_b = unique("sync-tombstone-b");

    let ws_a = h.open(&project, &repo_a, "").await;
    let c1 = h
        .commit_files(&ws_a, "c1", vec![file_entry("a.txt", "1\n")])
        .await;
    let ws_local = h.open(&project, &unique("sync-tombstone-local"), &c1).await;
    let c_local = h
        .commit_files(&ws_local, "local diverge", vec![file_entry("l.txt", "l\n")])
        .await;
    let ws_recreate = h
        .open(&project, &unique("sync-tombstone-recreate"), &c1)
        .await;
    let c_recreated = h
        .commit_files(&ws_recreate, "recreated", vec![file_entry("r.txt", "r\n")])
        .await;

    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "feat".into(),
        commit_id: c1.clone(),
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: None,
        description: None,
        reason: "init feat".into(),
    }))
    .await
    .unwrap();

    let _ws_b = h.open(&project, &repo_b, "").await;
    h.bm.sync_global_bookmarks(Request::new(SyncGlobalBookmarksRequest {
        project_id: project.clone(),
        repo_id: repo_b.clone(),
        remote_name: "project".into(),
        names: vec!["feat".into()],
        prune: false,
    }))
    .await
    .unwrap();

    let ctx_b = RepoContext {
        store: Arc::clone(&h.store),
        project_id: project.clone(),
        repo_id: repo_b.clone(),
        identity: None,
        repo_cache: Arc::clone(&h.ws.inner.repo_cache),
        kill_switch: h.ws.inner.kill_switch.clone(),
        metrics: h.ws.inner.metrics.clone(),
    };
    let c_local_id = CommitId::from_bytes(&hex::decode(&c_local).unwrap());
    let c_recreated_id = CommitId::from_bytes(&hex::decode(&c_recreated).unwrap());

    // Track `feat@project` in repo B, then move local `feat` to `c_local` so local diverges.
    {
        let ctx = ctx_b.clone();
        let local_id = c_local_id.clone();
        run_jj_blocking(move || async move {
            let repo = ctx.load_at_single_head().await?;
            let mut tx = repo.start_transaction();
            tx.repo_mut()
                .track_remote_bookmark(RemoteRefSymbol {
                    name: RefName::new("feat"),
                    remote: RemoteName::new("project"),
                })
                .await
                .unwrap();
            let commit = tx.repo().store().get_commit_async(&local_id).await.unwrap();
            tx.repo_mut().add_head(&commit).await.unwrap();
            tx.repo_mut()
                .set_local_bookmark_target(RefName::new("feat"), RefTarget::normal(local_id));
            let published = publish(tx, "track and diverge local feat".into())
                .await?
                .unwrap();
            ctx.cache_repo(&published, ctx.cache_epoch());
            Ok(())
        })
        .await
        .unwrap();
    }

    // Delete global `feat` and sync with prune=true.
    h.bm.delete_global_bookmark(Request::new(DeleteGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "feat".into(),
        expected_version: None,
        expected_commit_id: None,
        reason: "delete feat".into(),
    }))
    .await
    .unwrap();

    let pruned =
        h.bm.sync_global_bookmarks(Request::new(SyncGlobalBookmarksRequest {
            project_id: project.clone(),
            repo_id: repo_b.clone(),
            remote_name: "project".into(),
            names: vec!["feat".into()],
            prune: true,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(pruned.changed);
    assert_eq!(pruned.pruned_count, 1);

    // Tracking tombstone must be preserved (target absent, state still Tracked, local still present).
    let (tombstone_absent, tombstone_state, local_present) = {
        let ctx = ctx_b.clone();
        run_jj_blocking(move || async move {
            let repo = ctx.load_at_single_head().await?;
            let r = repo.view().get_remote_bookmark(RemoteRefSymbol {
                name: RefName::new("feat"),
                remote: RemoteName::new("project"),
            });
            let local_present = repo
                .view()
                .get_local_bookmark(RefName::new("feat"))
                .is_present();
            Ok((r.is_absent(), r.state, local_present))
        })
        .await
        .unwrap()
    };
    assert!(tombstone_absent);
    assert_eq!(tombstone_state, RemoteRefState::Tracked);
    assert!(local_present);

    // Repeating prune=true sync must be an idempotent no-op.
    let pruned_again =
        h.bm.sync_global_bookmarks(Request::new(SyncGlobalBookmarksRequest {
            project_id: project.clone(),
            repo_id: repo_b.clone(),
            remote_name: "project".into(),
            names: vec!["feat".into()],
            prune: true,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(!pruned_again.changed);
    assert_eq!(pruned_again.pruned_count, 0);

    // Recreating global `feat` later must still sync as Tracked and merge into local `feat`.
    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "feat".into(),
        commit_id: c_recreated.clone(),
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: None,
        description: None,
        reason: "recreate feat".into(),
    }))
    .await
    .unwrap();

    let resynced =
        h.bm.sync_global_bookmarks(Request::new(SyncGlobalBookmarksRequest {
            project_id: project,
            repo_id: repo_b,
            remote_name: "project".into(),
            names: vec!["feat".into()],
            prune: true,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(resynced.changed);
    assert_eq!(resynced.updated_count, 1);
    assert_eq!(resynced.pruned_count, 0);

    let (recreated_state, recreated_remote, recreated_local) = {
        let ctx = ctx_b;
        run_jj_blocking(move || async move {
            let repo = ctx.load_at_single_head().await?;
            let r = repo.view().get_remote_bookmark(RemoteRefSymbol {
                name: RefName::new("feat"),
                remote: RemoteName::new("project"),
            });
            let local = repo.view().get_local_bookmark(RefName::new("feat")).clone();
            Ok((r.state, r.target.clone(), local))
        })
        .await
        .unwrap()
    };
    assert_eq!(recreated_state, RemoteRefState::Tracked);
    assert_eq!(recreated_remote, RefTarget::normal(c_recreated_id.clone()));
    assert!(
        recreated_local
            .present_adds()
            .any(|id| id == &c_recreated_id)
            && recreated_local.present_adds().any(|id| id == &c_local_id),
        "local bookmark must merge recreated tracked target with diverged local target: {recreated_local:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sync_global_bookmarks_refreshes_desired_under_lock_and_on_op_head_cas_conflict() {
    use crate::store::{
        GlobalBookmarkCasExpectation, MemoryMetadataStore, MetadataStore as _,
        SetGlobalBookmarkInput,
    };

    let inner_meta = Arc::new(MemoryMetadataStore::new());
    let hooked_meta = Arc::new(BookmarkCasHookMeta::new(Arc::clone(&inner_meta)));
    let store = Arc::new(CompositeStore::new(
        hooked_meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    ));
    let h = new_harness(store);

    let project = unique("sync-cas-proj");
    let repo_a = unique("sync-cas-a");
    let repo_b = unique("sync-cas-b");
    let ws_a = h.open(&project, &repo_a, "").await;
    let c1 = h
        .commit_files(&ws_a, "c1", vec![file_entry("a.txt", "1\n")])
        .await;
    let c2 = h
        .commit_files(&ws_a, "c2", vec![file_entry("b.txt", "2\n")])
        .await;
    let c3 = h
        .commit_files(&ws_a, "c3", vec![file_entry("c.txt", "3\n")])
        .await;
    let ws_b = h.open(&project, &repo_b, "").await;

    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "main".into(),
        commit_id: c1.clone(),
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: None,
        description: None,
        reason: "init main".into(),
    }))
    .await
    .unwrap();

    // 1. Simulate op-head CAS conflict during publish while GlobalBookmarks advances `main` -> c2
    //    and creates a new bookmark `fresh` -> c2. Retry must refresh `desired` and publish both.
    let meta_for_cas = Arc::clone(&inner_meta);
    let proj_for_cas = project.clone();
    let c2_bytes = hex::decode(&c2).unwrap();
    hooked_meta.push_op_heads_cas_hook(SetCasHook::RunThenFailCasConflict(Box::new(move || {
        Box::pin(async move {
            meta_for_cas
                .set_global_bookmark_cas(&SetGlobalBookmarkInput {
                    project_id: proj_for_cas.clone(),
                    name: "main".into(),
                    commit_id: c2_bytes.clone(),
                    cas: GlobalBookmarkCasExpectation::default(),
                    create_policy: None,
                    expected_is_default: None,
                    description: None,
                    updated_by: "concurrent".into(),
                    updated_at_ms: 100,
                    reason: "advance main during cas".into(),
                })
                .await
                .unwrap();
            meta_for_cas
                .set_global_bookmark_cas(&SetGlobalBookmarkInput {
                    project_id: proj_for_cas,
                    name: "fresh".into(),
                    commit_id: c2_bytes,
                    cas: GlobalBookmarkCasExpectation::default(),
                    create_policy: None,
                    expected_is_default: None,
                    description: None,
                    updated_by: "concurrent".into(),
                    updated_at_ms: 101,
                    reason: "create fresh during cas".into(),
                })
                .await
                .unwrap();
        })
    })));

    let sync_cas =
        h.bm.sync_global_bookmarks(Request::new(SyncGlobalBookmarksRequest {
            project_id: project.clone(),
            repo_id: repo_b.clone(),
            remote_name: "project".into(),
            names: vec![],
            prune: true,
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(sync_cas.changed);
    assert_eq!(sync_cas.updated_count, 2);
    assert_eq!(sync_cas.pruned_count, 0);

    let show_main = h
        .query(&ws_b, "show", &["main@project", "--no-patch"])
        .await;
    assert_eq!(show_field(&show_main, "Commit ID:"), c2);
    let show_fresh = h
        .query(&ws_b, "show", &["fresh@project", "--no-patch"])
        .await;
    assert_eq!(show_field(&show_fresh, "Commit ID:"), c2);

    // 2. Snapshot must happen AFTER acquiring `repo_write_locks`: hold the lock while spawning
    //    SyncGlobalBookmarks, confirm it reaches the lock without listing GlobalBookmarks, advance
    //    GlobalBookmarks to c3 + add `postlock`, then release the lock.
    use std::sync::atomic::Ordering;
    hooked_meta.reset_counters();
    let held_guard =
        h.ws.inner
            .repo_write_locks
            .lock_repo_write(&repo_b)
            .await
            .unwrap();
    let bm_clone = h.bm.clone();
    let proj_clone = project.clone();
    let repo_clone = repo_b.clone();
    let sync_task = tokio::spawn(async move {
        bm_clone
            .sync_global_bookmarks(Request::new(SyncGlobalBookmarksRequest {
                project_id: proj_clone,
                repo_id: repo_clone,
                remote_name: "project".into(),
                names: vec![],
                prune: true,
            }))
            .await
    });
    for _ in 0..200 {
        if hooked_meta.db_read_calls.load(Ordering::SeqCst) > 0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    assert_eq!(
        hooked_meta.list_bookmarks_calls.load(Ordering::SeqCst),
        0,
        "SyncGlobalBookmarks must not snapshot GlobalBookmarks before acquiring repo_write_locks"
    );
    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "main".into(),
        commit_id: c3.clone(),
        expected_version: None,
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: None,
        description: None,
        reason: "advance while lock held".into(),
    }))
    .await
    .unwrap();
    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project,
        name: "postlock".into(),
        commit_id: c3.clone(),
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: None,
        description: None,
        reason: "create while lock held".into(),
    }))
    .await
    .unwrap();
    drop(held_guard);

    let sync_after_lock = sync_task.await.unwrap().unwrap().into_inner();
    assert!(sync_after_lock.changed);
    assert_eq!(sync_after_lock.updated_count, 2);
    assert_eq!(sync_after_lock.pruned_count, 0);
    assert!(
        hooked_meta.list_bookmarks_calls.load(Ordering::SeqCst) >= 1,
        "SyncGlobalBookmarks must list GlobalBookmarks after acquiring repo_write_locks"
    );
    let show_main2 = h
        .query(&ws_b, "show", &["main@project", "--no-patch"])
        .await;
    assert_eq!(show_field(&show_main2, "Commit ID:"), c3);
    let show_postlock = h
        .query(&ws_b, "show", &["postlock@project", "--no-patch"])
        .await;
    assert_eq!(show_field(&show_postlock, "Commit ID:"), c3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn land_commit_rebase_retry_and_stacked_descendant_skip_already_landed_commits() {
    let h = new_harness(Arc::new(CompositeStore::in_memory()));
    let project = unique("land-dedup-proj");

    let ws_main = h.open(&project, &unique("main"), "").await;
    let base = h
        .commit_files(&ws_main, "base", vec![file_entry("base.txt", "0\n")])
        .await;
    let m2 = h
        .commit_files(&ws_main, "m2", vec![file_entry("m2.txt", "m2\n")])
        .await;
    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "main".into(),
        commit_id: m2.clone(),
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: None,
        description: None,
        reason: "init main at m2".into(),
    }))
    .await
    .unwrap();

    // Sibling repo builds a 2-commit linear stack C -> D off stale `base`.
    let ws_stack = h.open(&project, &unique("stack"), &base).await;
    let c = h
        .commit_files(&ws_stack, "commit C", vec![file_entry("c.txt", "c\n")])
        .await;
    let d = h
        .commit_files(&ws_stack, "commit D", vec![file_entry("d.txt", "d\n")])
        .await;

    // 1. Land C via rebase onto m2 -> produces C'.
    let land_c =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: c.clone(),
            target_bookmark: "main".into(),
            rebase: true,
            expected_base_commit_id: None,
            reason: "land C".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(land_c.changed);
    assert!(land_c.rebased);
    assert_eq!(land_c.rebased_commit_count, 1);
    let c_prime = land_c.landed_commit_id.clone();
    let ver_after_c = land_c.bookmark.as_ref().unwrap().version;

    // 2. Retry LandCommit(commit = C, rebase = true) -> idempotent no-op pointing at C',
    //    writing zero duplicate empty commits and creating zero divergent change IDs.
    let retry_c =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: c.clone(),
            target_bookmark: "main".into(),
            rebase: true,
            expected_base_commit_id: None,
            reason: "retry C".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(!retry_c.changed);
    assert!(!retry_c.rebased);
    assert_eq!(retry_c.rebased_commit_count, 0);
    assert_eq!(retry_c.landed_commit_id, c_prime);
    assert_eq!(retry_c.bookmark.as_ref().unwrap().version, ver_after_c);

    // 3. Land stacked descendant D (parent is pre-rebase C) with rebase=true -> skips C,
    //    replays only D onto C' with rebased_commit_count = 1 and parent = C'.
    let land_d =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: d,
            target_bookmark: "main".into(),
            rebase: true,
            expected_base_commit_id: None,
            reason: "land stacked D".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(land_d.changed);
    assert!(land_d.rebased);
    assert_eq!(land_d.rebased_commit_count, 1);
    let d_prime = land_d.landed_commit_id.clone();
    let d_prime_commit = h
        .store
        .get_commit_in_project(&project, &hex::decode(&d_prime).unwrap())
        .await
        .unwrap()
        .expect("d_prime must exist");
    assert_eq!(
        d_prime_commit.parent_commit_ids,
        vec![hex::decode(&c_prime).unwrap()],
        "D' must sit directly on C' with no duplicate empty C'' in between"
    );
    let files_after_d = h.checkout_files(&project, &d_prime).await;
    assert_eq!(
        files_after_d,
        BTreeSet::from([
            ("base.txt".into(), "0\n".into()),
            ("m2.txt".into(), "m2\n".into()),
            ("c.txt".into(), "c\n".into()),
            ("d.txt".into(), "d\n".into()),
        ])
    );

    // 4. Originally-empty commit E: first rebase lands E', immediate retry is an idempotent no-op.
    let ws_empty = h.open(&project, &unique("empty"), &base).await;
    let empty_c = h.commit_files(&ws_empty, "intentional empty", vec![]).await;
    let land_empty =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: empty_c.clone(),
            target_bookmark: "main".into(),
            rebase: true,
            expected_base_commit_id: None,
            reason: "land empty".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(land_empty.changed);
    assert!(land_empty.rebased);
    assert_eq!(land_empty.rebased_commit_count, 1);
    let empty_prime = land_empty.landed_commit_id;
    let ver_after_empty = land_empty.bookmark.unwrap().version;

    let retry_empty =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: empty_c,
            target_bookmark: "main".into(),
            rebase: true,
            expected_base_commit_id: None,
            reason: "retry empty".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(!retry_empty.changed);
    assert!(!retry_empty.rebased);
    assert_eq!(retry_empty.rebased_commit_count, 0);
    assert_eq!(retry_empty.landed_commit_id, empty_prime);
    assert_eq!(retry_empty.bookmark.unwrap().version, ver_after_empty);

    // 5. Intermediate conflicted commit in M..tip fails cleanly under reject_conflicted_commits.
    let ws_ca = h.open(&project, &unique("mid-ca"), &base).await;
    let ca = h
        .commit_files(&ws_ca, "ca", vec![file_entry("base.txt", "side-a\n")])
        .await;
    let ws_cb = h.open(&project, &unique("mid-cb"), &base).await;
    let cb = h
        .commit_files(&ws_cb, "cb", vec![file_entry("base.txt", "side-b\n")])
        .await;
    let conflicted_mid =
        h.ws.run_actions(Request::new(RunActionsRequest {
            workspace_id: ws_cb,
            min_seq: 0,
            actions: vec![act(action::Action::Merge(MergeAction {
                parent_revisions: vec![ca, cb],
                message: "conflicted mid".into(),
                bookmark_name: String::new(),
            }))],
            inline_changes: vec![],
            expected_wc_commit_id: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .created_commit_id;
    let ws_res = h.open(&project, &unique("mid-res"), &conflicted_mid).await;
    let resolved_tip = h
        .commit_files(
            &ws_res,
            "resolved tip",
            vec![file_entry("base.txt", "resolved\n")],
        )
        .await;
    let mid_conflict_err =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project,
            commit_id: resolved_tip,
            target_bookmark: "main".into(),
            rebase: true,
            expected_base_commit_id: None,
            reason: "rebase across conflicted mid".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(
        mid_conflict_err.code(),
        Code::FailedPrecondition,
        "{mid_conflict_err}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cas_conflict_classification_for_default_policy_and_delete() {
    use crate::store::{
        DeleteGlobalBookmarkInput, GlobalBookmarkCasExpectation,
        GlobalBookmarkPolicy as StorePolicy, MemoryMetadataStore, MetadataStore as _,
        UpdateGlobalBookmarkPolicyInput,
    };

    let inner_meta = Arc::new(MemoryMetadataStore::new());
    let hooked_meta = Arc::new(BookmarkCasHookMeta::new(Arc::clone(&inner_meta)));
    let store = Arc::new(CompositeStore::new(
        hooked_meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    ));
    let h = new_harness(store);

    let project = unique("cas-all-proj");
    let ws = h.open(&project, &unique("repo"), "").await;
    let c1 = h
        .commit_files(&ws, "c1", vec![file_entry("a.txt", "1\n")])
        .await;

    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "dev".into(),
        commit_id: c1.clone(),
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: Some(GlobalBookmarkPolicy::default()),
        description: None,
        reason: "init dev".into(),
    }))
    .await
    .unwrap();

    // 1. SetProjectDefaultBookmark: transient abort while expected_default_bookmark holds -> ABORTED;
    //    real mismatch -> FAILED_PRECONDITION.
    hooked_meta.push_hook(SetCasHook::FailTransientCasConflict);
    let def_aborted =
        h.bm.set_project_default_bookmark(Request::new(SetProjectDefaultBookmarkRequest {
            project_id: project.clone(),
            default_bookmark: "trunk".into(),
            expected_default_bookmark: Some("main".into()),
            apply_mainline_policy: false,
        }))
        .await
        .unwrap_err();
    assert_eq!(def_aborted.code(), Code::Aborted, "{def_aborted}");

    let meta_def = Arc::clone(&inner_meta);
    let proj_def = project.clone();
    hooked_meta.push_hook(SetCasHook::RunThenProceed(Box::new(move || {
        Box::pin(async move {
            meta_def
                .set_project_default_bookmark(&proj_def, "trunk", None, false, "other", 1)
                .await
                .unwrap();
        })
    })));
    let def_mismatch =
        h.bm.set_project_default_bookmark(Request::new(SetProjectDefaultBookmarkRequest {
            project_id: project.clone(),
            default_bookmark: "dev".into(),
            expected_default_bookmark: Some("main".into()),
            apply_mainline_policy: false,
        }))
        .await
        .unwrap_err();
    assert_eq!(
        def_mismatch.code(),
        Code::FailedPrecondition,
        "{def_mismatch}"
    );

    // 2. UpdateGlobalBookmarkPolicy: transient abort -> ABORTED; concurrent version bump ->
    //    FAILED_PRECONDITION; concurrent delete -> NOT_FOUND.
    hooked_meta.push_hook(SetCasHook::FailTransientCasConflict);
    let pol_aborted =
        h.bm.update_global_bookmark_policy(Request::new(UpdateGlobalBookmarkPolicyRequest {
            project_id: project.clone(),
            name: "dev".into(),
            policy: Some(GlobalBookmarkPolicy::default()),
            description: None,
            expected_version: Some(1),
            reason: "transient policy abort".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(pol_aborted.code(), Code::Aborted, "{pol_aborted}");

    let meta_pol = Arc::clone(&inner_meta);
    let proj_pol = project.clone();
    hooked_meta.push_hook(SetCasHook::RunThenProceed(Box::new(move || {
        Box::pin(async move {
            meta_pol
                .update_global_bookmark_policy_cas(&UpdateGlobalBookmarkPolicyInput {
                    project_id: proj_pol,
                    name: "dev".into(),
                    policy: StorePolicy::default(),
                    description: Some("bumped".into()),
                    expected_version: Some(1),
                    updated_by: "other".into(),
                    updated_at_ms: 2,
                    reason: "concurrent bump".into(),
                })
                .await
                .unwrap();
        })
    })));
    let pol_mismatch =
        h.bm.update_global_bookmark_policy(Request::new(UpdateGlobalBookmarkPolicyRequest {
            project_id: project.clone(),
            name: "dev".into(),
            policy: Some(GlobalBookmarkPolicy::default()),
            description: None,
            expected_version: Some(1),
            reason: "stale version".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(
        pol_mismatch.code(),
        Code::FailedPrecondition,
        "{pol_mismatch}"
    );

    // 3. DeleteGlobalBookmark: transient abort while CAS holds -> ABORTED; version mismatch ->
    //    FAILED_PRECONDITION.
    hooked_meta.push_hook(SetCasHook::FailTransientCasConflict);
    let del_aborted =
        h.bm.delete_global_bookmark(Request::new(DeleteGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "dev".into(),
            expected_version: Some(2),
            expected_commit_id: Some(c1.clone()),
            reason: "transient delete abort".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(del_aborted.code(), Code::Aborted, "{del_aborted}");

    let del_mismatch =
        h.bm.delete_global_bookmark(Request::new(DeleteGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "dev".into(),
            expected_version: Some(1),
            expected_commit_id: None,
            reason: "stale delete version".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(
        del_mismatch.code(),
        Code::FailedPrecondition,
        "{del_mismatch}"
    );

    // UpdateGlobalBookmarkPolicy encountering a CasConflict when concurrently deleted -> NOT_FOUND.
    let meta_del = Arc::clone(&inner_meta);
    let proj_del = project.clone();
    hooked_meta.push_hook(SetCasHook::RunThenFailCasConflict(Box::new(move || {
        Box::pin(async move {
            meta_del
                .delete_global_bookmark_cas(&DeleteGlobalBookmarkInput {
                    project_id: proj_del,
                    name: "dev".into(),
                    cas: GlobalBookmarkCasExpectation::default(),
                    updated_by: "other".into(),
                    updated_at_ms: 3,
                    reason: "concurrent delete".into(),
                })
                .await
                .unwrap();
        })
    })));
    let pol_deleted =
        h.bm.update_global_bookmark_policy(Request::new(UpdateGlobalBookmarkPolicyRequest {
            project_id: project,
            name: "dev".into(),
            policy: Some(GlobalBookmarkPolicy::default()),
            description: None,
            expected_version: Some(2),
            reason: "deleted during race".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(pol_deleted.code(), Code::NotFound, "{pol_deleted}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn land_commit_empty_target_follows_default_bookmark_across_retries() {
    use crate::store::{MemoryMetadataStore, MetadataStore as _};

    let inner_meta = Arc::new(MemoryMetadataStore::new());
    let hooked_meta = Arc::new(BookmarkCasHookMeta::new(Arc::clone(&inner_meta)));
    let store = Arc::new(CompositeStore::new(
        hooked_meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    ));
    let h = new_harness(store);

    let project = unique("land-def-retry-proj");
    let ws = h.open(&project, &unique("repo"), "").await;
    let c1 = h
        .commit_files(&ws, "c1", vec![file_entry("a.txt", "1\n")])
        .await;

    // On attempt 0, Projects.default_bookmark flips from "main" to "trunk" right before CAS.
    // LandCommit(target_bookmark = "") must follow the updated default bookmark on retry.
    let meta_flip = Arc::clone(&inner_meta);
    let proj_flip = project.clone();
    hooked_meta.push_hook(SetCasHook::RunThenProceed(Box::new(move || {
        Box::pin(async move {
            meta_flip
                .set_project_default_bookmark(&proj_flip, "trunk", None, false, "admin", 10)
                .await
                .unwrap();
        })
    })));

    let landed =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: c1.clone(),
            target_bookmark: String::new(),
            rebase: false,
            expected_base_commit_id: Some(String::new()),
            reason: "bootstrap default across rename".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    let bm = landed.bookmark.unwrap();
    assert_eq!(bm.name, "trunk");
    assert!(bm.is_default);
    assert!(bm.policy.unwrap().fast_forward_only);
    assert_eq!(landed.landed_commit_id, c1);
    assert!(
        h.bm.get_global_bookmark(Request::new(GetGlobalBookmarkRequest {
            project_id: project.clone(),
            name: "main".into(),
        }))
        .await
        .is_err(),
        "stale 'main' bookmark must not be created after default switched to 'trunk'"
    );

    // Same guarantee on the existing-bookmark update path: "trunk" is already initialized at c1,
    // and default flips to initialized "main" (at m1) right before CAS. LandCommit must reject
    // updating retired "trunk" and retry by rebasing c2 onto "main".
    let ws_main = h.open(&project, &unique("main-repo"), &c1).await;
    let m1 = h
        .commit_files(&ws_main, "m1", vec![file_entry("m1.txt", "m1\n")])
        .await;
    h.bm.set_global_bookmark(Request::new(SetGlobalBookmarkRequest {
        project_id: project.clone(),
        name: "main".into(),
        commit_id: m1,
        expected_version: Some(0),
        expected_commit_id: None,
        allow_non_fast_forward: false,
        initial_policy: None,
        description: None,
        reason: "init main at m1".into(),
    }))
    .await
    .unwrap();
    let c2 = h
        .commit_files(&ws, "c2", vec![file_entry("b.txt", "2\n")])
        .await;

    let meta_flip_update = Arc::clone(&inner_meta);
    let proj_flip_update = project.clone();
    hooked_meta.push_hook(SetCasHook::RunThenProceed(Box::new(move || {
        Box::pin(async move {
            meta_flip_update
                .set_project_default_bookmark(&proj_flip_update, "main", None, false, "admin", 20)
                .await
                .unwrap();
        })
    })));

    let updated =
        h.bm.land_commit(Request::new(LandCommitRequest {
            project_id: project.clone(),
            commit_id: c2,
            target_bookmark: String::new(),
            rebase: true,
            expected_base_commit_id: None,
            reason: "update default across rename".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    let updated_bm = updated.bookmark.unwrap();
    assert_eq!(updated_bm.name, "main");
    assert!(updated_bm.is_default);
    assert_eq!(updated_bm.version, 2);
    assert!(updated.changed);
    assert!(updated.rebased);
    assert_eq!(updated.rebased_commit_count, 1);

    let retired_trunk =
        h.bm.get_global_bookmark(Request::new(GetGlobalBookmarkRequest {
            project_id: project,
            name: "trunk".into(),
        }))
        .await
        .unwrap()
        .into_inner()
        .bookmark
        .unwrap();
    assert_eq!(
        retired_trunk.commit_id, c1,
        "retired 'trunk' bookmark must not advance after default switched to 'main'"
    );
    assert_eq!(retired_trunk.version, 1);
    assert!(!retired_trunk.is_default);
}
