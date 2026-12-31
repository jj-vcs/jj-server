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

use super::super::*;

/// The answer of a call that changed the heads.
fn moved(heads: Vec<OpId>) -> HeadsUpdate {
    HeadsUpdate {
        heads,
        changed: true,
    }
}

/// The answer of a call that found its operation published already.
fn unmoved(heads: Vec<OpId>) -> HeadsUpdate {
    HeadsUpdate::unchanged(heads)
}

/// The receipt that `PublishOperation` derives for a call without a request id.
fn publish_receipt(op_id: &[u8], ws: &WorkspaceState) -> RequestReceipt {
    use prost::Message as _;
    RequestReceipt::derived("PublishOperation", &[op_id, &ws.encode_to_vec()])
}

#[tokio::test]
async fn test_concurrent_op_heads_preserve_siblings_even_after_race() {
    let store = CompositeStore::in_memory();
    store.register_repo("repo-1", None).await.unwrap();

    let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let view_id = vec![0xaa; 16];
    store
        .put_view(
            "repo-1",
            &view_id,
            &View {
                head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                wc_commit_ids: Default::default(),
                local_bookmarks: Default::default(),
                remote_bookmarks: Default::default(),
            },
        )
        .await
        .unwrap();

    let make_op = || Operation {
        view_id: view_id.clone(),
        parents: vec![root_op.clone()],
        metadata: None,
        commit_predecessors: vec![],
        commit_predecessors_set: false,
    };
    let op_a = vec![0x10; 16];
    let op_b = vec![0x20; 16];
    store
        .put_operation("repo-1", &op_a, &make_op())
        .await
        .unwrap();
    store
        .put_operation("repo-1", &op_b, &make_op())
        .await
        .unwrap();

    // Agent A advances from [root] -> [op_a].
    let heads_after_a = store
        .update_op_heads("repo-1", std::slice::from_ref(&root_op), &op_a)
        .await
        .unwrap();
    assert_eq!(heads_after_a.heads, vec![op_a.clone()]);

    // Agent B concurrently started from [root] and submits [op_b]; both [op_a, op_b] survive.
    let heads_after_b = store
        .update_op_heads("repo-1", std::slice::from_ref(&root_op), &op_b)
        .await
        .unwrap();
    assert_eq!(heads_after_b.heads, vec![op_a.clone(), op_b.clone()]);

    // Reconciling [op_a, op_b] -> [op_c] collapses heads back to [op_c].
    let op_c = vec![0x30; 16];
    store
        .put_operation("repo-1", &op_c, &make_op())
        .await
        .unwrap();
    let heads_after_c = store
        .update_op_heads("repo-1", &[op_a, op_b], &op_c)
        .await
        .unwrap();
    assert_eq!(heads_after_c.heads, vec![op_c]);
}

#[tokio::test]
async fn test_update_op_heads_retry_does_not_resurrect_superseded_and_preserves_ancestor_pruning() {
    let dir = tempfile::tempdir().unwrap();
    let stores: [Arc<dyn MetadataStore>; 2] = [
        Arc::new(MemoryMetadataStore::new()),
        Arc::new(SqliteMetadataStore::open(&dir.path().join("op_heads_retry.db")).unwrap()),
    ];

    for meta in stores {
        meta.register_repo("repo-retry", None).await.unwrap();
        let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
        let view_id = vec![0xaa; 16];
        let view = View {
            head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            wc_commit_ids: HashMap::new(),
            local_bookmarks: HashMap::new(),
            remote_bookmarks: HashMap::new(),
        };
        meta.put_view("repo-retry", &view_id, &view).await.unwrap();

        let make_op = |parents: Vec<Vec<u8>>| Operation {
            view_id: view_id.clone(),
            parents,
            metadata: None,
            commit_predecessors: Vec::new(),
            commit_predecessors_set: true,
        };

        let op_a = vec![0x11; 16];
        let op_b = vec![0x22; 16];
        meta.put_operation("repo-retry", &op_a, &make_op(vec![root_op.clone()]))
            .await
            .unwrap();
        meta.put_operation("repo-retry", &op_b, &make_op(vec![op_a.clone()]))
            .await
            .unwrap();

        // [root] -> [op_a] -> [op_b]
        let heads_a = meta
            .update_op_heads("repo-retry", std::slice::from_ref(&root_op), &op_a)
            .await
            .unwrap();
        assert_eq!(heads_a.heads, vec![op_a.clone()], "{}", meta.backend_name());

        let heads_b = meta
            .update_op_heads("repo-retry", std::slice::from_ref(&op_a), &op_b)
            .await
            .unwrap();
        assert_eq!(heads_b.heads, vec![op_b.clone()], "{}", meta.backend_name());

        // Retrying update_op_heads([root], op_a) after op_a was superseded by op_b must NOT
        // resurrect op_a as a divergent head.
        let retry_a = meta
            .update_op_heads("repo-retry", std::slice::from_ref(&root_op), &op_a)
            .await
            .unwrap();
        assert_eq!(retry_a.heads, vec![op_b.clone()], "{}", meta.backend_name());
        assert_eq!(
            meta.get_op_heads("repo-retry").await.unwrap(),
            Some(vec![op_b.clone()]),
            "{}",
            meta.backend_name()
        );

        // Ancestor pruning: when both an ancestor (op_anc) and descendant (op_desc) are
        // concurrently present in current_heads and already published, calling
        // update_op_heads([op_anc, op_desc], op_desc) must still prune op_anc to [op_desc].
        meta.register_repo("repo-prune", None).await.unwrap();
        meta.put_view("repo-prune", &view_id, &view).await.unwrap();

        let op_anc = vec![0x33; 16];
        let op_desc = vec![0x44; 16];
        meta.put_operation("repo-prune", &op_anc, &make_op(vec![root_op.clone()]))
            .await
            .unwrap();
        meta.put_operation("repo-prune", &op_desc, &make_op(vec![op_anc.clone()]))
            .await
            .unwrap();

        meta.update_op_heads("repo-prune", std::slice::from_ref(&root_op), &op_anc)
            .await
            .unwrap();
        let divergent = meta
            .update_op_heads("repo-prune", &[], &op_desc)
            .await
            .unwrap();
        assert_eq!(
            divergent.heads,
            vec![op_anc.clone(), op_desc.clone()],
            "{}",
            meta.backend_name()
        );

        let pruned = meta
            .update_op_heads("repo-prune", &[op_anc.clone(), op_desc.clone()], &op_desc)
            .await
            .unwrap();
        assert_eq!(
            pruned.heads,
            vec![op_desc.clone()],
            "{}",
            meta.backend_name()
        );
        assert_eq!(
            meta.get_op_heads("repo-prune").await.unwrap(),
            Some(vec![op_desc]),
            "{}",
            meta.backend_name()
        );
    }
}

#[test]
fn test_check_workspace_cas_precondition_normalizes_legacy_empty_operation_id_on_retry() {
    #[allow(deprecated)]
    let legacy_existing = WorkspaceState {
        repo_id: "repo-ws".to_string(),
        user: "alice".to_string(),
        workspace_name: "default".to_string(),
        commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
        operation_id: Vec::new(),
        tree_id: jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
        sparse_patterns: vec![String::new()],
        tree_ids: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
        conflict_labels: Vec::new(),
        sparse_patterns_set: true,
    };
    let mut normalized_retry = legacy_existing.clone();
    normalized_retry.operation_id = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();

    // Retried create (`expected_operation_id = Some(&[])`) against a legacy empty-op row
    // must succeed idempotently (`Ok(true)`) instead of raising CasConflict.
    assert!(
        check_workspace_cas_precondition(Some(&legacy_existing), &normalized_retry, Some(&[]))
            .unwrap()
    );

    // Retried CAS update with a stale expected_operation_id against an identical normalized
    // target also returns `Ok(true)` idempotently.
    assert!(
        check_workspace_cas_precondition(
            Some(&legacy_existing),
            &normalized_retry,
            Some(&[0x99; 16])
        )
        .unwrap()
    );

    // A genuinely different target (commit_id or mutable non-key user) with create-only
    // precondition still conflicts.
    let mut different_target = normalized_retry.clone();
    different_target.commit_id = vec![0xab; 20];
    assert!(matches!(
        check_workspace_cas_precondition(Some(&legacy_existing), &different_target, Some(&[])),
        Err(StoreError::CasConflict(_))
    ));

    let mut different_user = normalized_retry.clone();
    different_user.user = "agent-42".to_string();
    assert!(matches!(
        check_workspace_cas_precondition(Some(&legacy_existing), &different_user, Some(&[])),
        Err(StoreError::CasConflict(_))
    ));
    assert!(matches!(
        check_workspace_cas_precondition(
            Some(&legacy_existing),
            &different_user,
            Some(&[0x99; 16])
        ),
        Err(StoreError::CasConflict(_))
    ));
    // Updating `user` with a matching expected_operation_id proceeds with the write (`Ok(false)`).
    assert!(
        !check_workspace_cas_precondition(
            Some(&legacy_existing),
            &different_user,
            Some(&jj_server_common::ROOT_OPERATION_ID_BYTES),
        )
        .unwrap()
    );
}

#[tokio::test]
async fn test_composite_store_rejects_root_operation_id_as_new_op_head() {
    let dir = tempfile::tempdir().unwrap();
    let stores = [
        CompositeStore::in_memory(),
        CompositeStore::with_config(
            Arc::new(SqliteMetadataStore::open(&dir.path().join("root_guard.db")).unwrap()),
            Arc::new(MemoryBlobStore::new()),
            CompositeStoreConfig {
                inline_blob_threshold: 0,
                validate_dependencies: false,
                ..Default::default()
            },
        ),
    ];

    let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let op_a = vec![0x11; jj_server_common::OPERATION_ID_LENGTH];
    for store in stores {
        store.register_repo("repo-root-guard", None).await.unwrap();
        store
            .put_operation(
                "repo-root-guard",
                &op_a,
                &Operation {
                    view_id: jj_server_common::ROOT_VIEW_ID_BYTES.to_vec(),
                    parents: vec![root_op.clone()],
                    metadata: None,
                    commit_predecessors: Vec::new(),
                    commit_predecessors_set: true,
                },
            )
            .await
            .unwrap();
        let advanced = store
            .update_op_heads("repo-root-guard", std::slice::from_ref(&root_op), &op_a)
            .await
            .unwrap();
        assert_eq!(advanced.heads, vec![op_a.clone()]);

        assert!(matches!(
            store
                .update_op_heads("repo-root-guard", std::slice::from_ref(&op_a), &root_op)
                .await,
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(matches!(
            store
                .update_op_heads("repo-root-guard", &[], &root_op)
                .await,
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(matches!(
            store
                .compare_and_swap_op_heads(
                    "repo-root-guard",
                    std::slice::from_ref(&op_a),
                    &root_op,
                )
                .await,
            Err(StoreError::InvalidArgument(_))
        ));
        let root_view = View {
            head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            wc_commit_ids: HashMap::new(),
            local_bookmarks: HashMap::new(),
            remote_bookmarks: HashMap::new(),
        };
        let root_op_msg = Operation {
            view_id: jj_server_common::ROOT_VIEW_ID_BYTES.to_vec(),
            parents: vec![op_a.clone()],
            metadata: None,
            commit_predecessors: Vec::new(),
            commit_predecessors_set: true,
        };
        assert!(matches!(
            store
                .publish_operation(
                    "repo-root-guard",
                    &jj_server_common::ROOT_VIEW_ID_BYTES,
                    &root_view,
                    &root_op,
                    &root_op_msg,
                    std::slice::from_ref(&op_a),
                )
                .await,
            Err(StoreError::InvalidArgument(_))
        ));
        assert_eq!(
            store.get_op_heads("repo-root-guard").await.unwrap(),
            vec![op_a.clone()]
        );
    }
}
/// Parameterized contract suite exercising views, operations, atomic op-head transitions,
/// CAS, and workspace CRUD/pagination against any [`MetadataStore`] implementation.
pub(crate) async fn run_op_and_workspace_metadata_contract_tests(meta: &dyn MetadataStore) {
    let tag = uuid::Uuid::new_v4().simple().to_string();
    let proj_id = format!("ct-ops-proj-{}", &tag[..8]);
    let repo_id = format!("ct-ops-repo-{}", &tag[..8]);
    let missing_repo = format!("ct-ops-missing-{}", &tag[..8]);
    meta.register_repo_in_project(&repo_id, &proj_id, None)
        .await
        .unwrap();

    let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let view_id = vec![0xaa; jj_server_common::VIEW_ID_LENGTH];
    let view = View {
        head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };
    assert!(!meta.has_view(&repo_id, &view_id).await.unwrap());
    meta.put_view(&repo_id, &view_id, &view).await.unwrap();
    assert!(meta.has_view(&repo_id, &view_id).await.unwrap());
    assert_eq!(
        meta.get_view(&repo_id, &view_id).await.unwrap(),
        Some(view.clone())
    );

    let make_op = |parents: Vec<Vec<u8>>, desc: &str| Operation {
        view_id: view_id.clone(),
        parents,
        metadata: Some(OperationMetadata {
            description: desc.to_string(),
            ..Default::default()
        }),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };

    // Unregistered repo returns RepoNotFound on all op-head mutations.
    let op_a = vec![0x11; jj_server_common::OPERATION_ID_LENGTH];
    let op_b = vec![0x11, 0x22, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
    let op_m = vec![0x33; jj_server_common::OPERATION_ID_LENGTH];
    let op_a_msg = make_op(vec![root_op.clone()], "op_a");
    let op_b_msg = make_op(vec![root_op.clone()], "op_b");
    let op_m_msg = make_op(vec![op_a.clone(), op_b.clone()], "op_m");

    assert!(matches!(
        meta.update_op_heads(&missing_repo, std::slice::from_ref(&root_op), &op_a)
            .await,
        Err(StoreError::RepoNotFound { .. })
    ));
    assert!(matches!(
        meta.publish_operation_atomic(
            &missing_repo,
            &view_id,
            &view,
            &op_a,
            &op_a_msg,
            std::slice::from_ref(&root_op),
        )
        .await,
        Err(StoreError::RepoNotFound { .. })
    ));
    assert!(matches!(
        meta.compare_and_swap_op_heads(&missing_repo, std::slice::from_ref(&root_op), &op_a)
            .await,
        Err(StoreError::RepoNotFound { .. })
    ));

    // Atomic publish_operation_atomic persists op and advances heads; sibling update preserves both.
    let heads1 = meta
        .publish_operation_atomic(
            &repo_id,
            &view_id,
            &view,
            &op_a,
            &op_a_msg,
            std::slice::from_ref(&root_op),
        )
        .await
        .unwrap();
    assert_eq!(heads1, moved(vec![op_a.clone()]));
    assert_eq!(
        meta.get_operation(&repo_id, &op_a).await.unwrap(),
        Some(op_a_msg.clone())
    );

    meta.put_operation(&repo_id, &op_b, &op_b_msg)
        .await
        .unwrap();
    let heads2 = meta
        .update_op_heads(&repo_id, std::slice::from_ref(&root_op), &op_b)
        .await
        .unwrap();
    assert_eq!(
        HashSet::<Vec<u8>>::from_iter(heads2.heads),
        HashSet::from([op_a.clone(), op_b.clone()])
    );

    // Operation prefix resolution: ambiguous (`11`) vs single (`1122`).
    let (min_11, max_11) = hex_prefix_byte_bounds("11", jj_server_common::OPERATION_ID_LENGTH)
        .unwrap()
        .unwrap();
    assert_eq!(
        meta.resolve_operation_id_prefix(&repo_id, &min_11, &max_11)
            .await
            .unwrap()
            .len(),
        2
    );
    let (min_1122, max_1122) =
        hex_prefix_byte_bounds("1122", jj_server_common::OPERATION_ID_LENGTH)
            .unwrap()
            .unwrap();
    assert_eq!(
        meta.resolve_operation_id_prefix(&repo_id, &min_1122, &max_1122)
            .await
            .unwrap(),
        vec![op_b.clone()]
    );

    // Compare-and-swap op heads succeeds regardless of expected_old_ids order and rejects stale CAS.
    meta.put_operation(&repo_id, &op_m, &op_m_msg)
        .await
        .unwrap();
    assert!(matches!(
        meta.compare_and_swap_op_heads(&repo_id, std::slice::from_ref(&op_a), &op_m)
            .await,
        Err(StoreError::CasConflict(_))
    ));
    meta.compare_and_swap_op_heads(&repo_id, &[op_b.clone(), op_a.clone()], &op_m)
        .await
        .unwrap();
    let (p_check, heads_check) = meta.get_repo_project_and_op_heads(&repo_id).await.unwrap();
    assert_eq!(p_check, proj_id);
    assert_eq!(heads_check, vec![op_m.clone()]);

    // Retrying publish_operation_atomic on superseded op_a must not resurrect op_a.
    let retry_heads = meta
        .publish_operation_atomic(
            &repo_id,
            &view_id,
            &view,
            &op_a,
            &op_a_msg,
            std::slice::from_ref(&root_op),
        )
        .await
        .unwrap();
    assert_eq!(retry_heads, unmoved(vec![op_m.clone()]));
    // Nor does a repeated head update, of the current head or a superseded one, change anything.
    for (old, new) in [(&op_a, &op_m), (&root_op, &op_a)] {
        let repeat = meta
            .update_op_heads(&repo_id, std::slice::from_ref(old), new)
            .await
            .unwrap();
        assert_eq!(repeat, unmoved(vec![op_m.clone()]));
    }

    // Workspaces: create-only CAS, idempotent retry, CAS mismatch, update, pagination, delete.
    let make_ws = |name: &str, user: &str, op_id: &[u8]| {
        #[allow(deprecated)]
        WorkspaceState {
            repo_id: repo_id.clone(),
            user: user.to_string(),
            workspace_name: name.to_string(),
            commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
            operation_id: op_id.to_vec(),
            tree_id: jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
            tree_ids: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
            conflict_labels: Vec::new(),
            sparse_patterns: vec![String::new()],
            sparse_patterns_set: true,
        }
    };
    let ws1 = make_ws("ws-1", "alice", &op_a);
    let ws2 = make_ws("ws-2", "bob", &op_b);
    meta.put_workspace_cas(&ws1, Some(&[])).await.unwrap();
    // Idempotent retry with create-only precondition succeeds.
    meta.put_workspace_cas(&ws1, Some(&[])).await.unwrap();
    // Conflicting create-only fails with CasConflict.
    let ws1_v2 = make_ws("ws-1", "alice", &op_m);
    assert!(matches!(
        meta.put_workspace_cas(&ws1_v2, Some(&[])).await,
        Err(StoreError::CasConflict(_))
    ));
    // Matching expected_operation_id advances workspace state.
    meta.put_workspace_cas(&ws1_v2, Some(&op_a)).await.unwrap();
    meta.put_workspace_cas(&ws2, Some(&[])).await.unwrap();

    assert_eq!(
        meta.get_workspace(&repo_id, "ws-1").await.unwrap(),
        Some(ws1_v2.clone())
    );
    let (p1, more1) = meta
        .list_workspaces_page(&repo_id, None, 1, None)
        .await
        .unwrap();
    assert!(more1);
    assert_eq!(p1, vec![ws1_v2.clone()]);
    let (p2, more2) = meta
        .list_workspaces_page(&repo_id, Some("ws-1"), 10, None)
        .await
        .unwrap();
    assert!(!more2);
    assert_eq!(p2, vec![ws2.clone()]);

    // Atomic `*_for_project` reads and workspace deletion enforce project binding in-store.
    let other_proj = format!("ct-ops-other-{}", &tag[..8]);
    let absent_view = vec![0xef; jj_server_common::VIEW_ID_LENGTH];
    let absent_op = vec![0xef; jj_server_common::OPERATION_ID_LENGTH];

    assert_eq!(
        meta.get_view_for_project(&repo_id, &proj_id, &view_id)
            .await
            .unwrap(),
        Some(view.clone())
    );
    assert_eq!(
        meta.get_view_for_project(&repo_id, &proj_id, &absent_view)
            .await
            .unwrap(),
        None
    );
    assert!(
        meta.has_view_for_project(&repo_id, &proj_id, &view_id)
            .await
            .unwrap()
    );
    assert!(
        !meta
            .has_view_for_project(&repo_id, &proj_id, &absent_view)
            .await
            .unwrap()
    );
    assert_eq!(
        meta.get_operation_for_project(&repo_id, &proj_id, &op_a)
            .await
            .unwrap(),
        Some(op_a_msg.clone())
    );
    assert_eq!(
        meta.get_operation_for_project(&repo_id, &proj_id, &absent_op)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        meta.resolve_operation_id_prefix_for_project(&repo_id, &proj_id, &min_1122, &max_1122)
            .await
            .unwrap(),
        vec![op_b.clone()]
    );
    let (fp1, fmore1) = meta
        .list_workspaces_page_for_project(&repo_id, &proj_id, None, 1, None)
        .await
        .unwrap();
    assert!(fmore1);
    assert_eq!(fp1, vec![ws1_v2.clone()]);
    let (fp2, fmore2) = meta
        .list_workspaces_page_for_project(&repo_id, &proj_id, Some("ws-1"), 10, None)
        .await
        .unwrap();
    assert!(!fmore2);
    assert_eq!(fp2, vec![ws2.clone()]);
    let (fp0, fmore0) = meta
        .list_workspaces_page_for_project(&repo_id, &proj_id, None, 0, None)
        .await
        .unwrap();
    assert!(fp0.is_empty() && !fmore0);

    // Wrong project must fail with FailedPrecondition and never mutate workspaces.
    assert!(matches!(
        meta.get_view_for_project(&repo_id, &other_proj, &view_id)
            .await,
        Err(StoreError::FailedPrecondition(_))
    ));
    assert!(matches!(
        meta.has_view_for_project(&repo_id, &other_proj, &view_id)
            .await,
        Err(StoreError::FailedPrecondition(_))
    ));
    assert!(matches!(
        meta.get_operation_for_project(&repo_id, &other_proj, &op_a)
            .await,
        Err(StoreError::FailedPrecondition(_))
    ));
    assert!(matches!(
        meta.resolve_operation_id_prefix_for_project(&repo_id, &other_proj, &min_1122, &max_1122)
            .await,
        Err(StoreError::FailedPrecondition(_))
    ));
    assert!(matches!(
        meta.list_workspaces_page_for_project(&repo_id, &other_proj, None, 10, None)
            .await,
        Err(StoreError::FailedPrecondition(_))
    ));
    assert!(matches!(
        meta.list_workspaces_page_for_project(&repo_id, &other_proj, None, 0, None)
            .await,
        Err(StoreError::FailedPrecondition(_))
    ));
    assert!(matches!(
        meta.delete_workspace_for_project(&repo_id, &other_proj, "ws-2", None)
            .await,
        Err(StoreError::FailedPrecondition(_))
    ));
    assert_eq!(
        meta.get_workspace(&repo_id, "ws-2").await.unwrap(),
        Some(ws2)
    );

    // Missing repo must fail with RepoNotFound on all `*_for_project` methods.
    assert!(matches!(
        meta.get_view_for_project(&missing_repo, &proj_id, &view_id)
            .await,
        Err(StoreError::RepoNotFound { .. })
    ));
    assert!(matches!(
        meta.has_view_for_project(&missing_repo, &proj_id, &view_id)
            .await,
        Err(StoreError::RepoNotFound { .. })
    ));
    assert!(matches!(
        meta.get_operation_for_project(&missing_repo, &proj_id, &op_a)
            .await,
        Err(StoreError::RepoNotFound { .. })
    ));
    assert!(matches!(
        meta.resolve_operation_id_prefix_for_project(&missing_repo, &proj_id, &min_1122, &max_1122)
            .await,
        Err(StoreError::RepoNotFound { .. })
    ));
    assert!(matches!(
        meta.list_workspaces_page_for_project(&missing_repo, &proj_id, None, 10, None)
            .await,
        Err(StoreError::RepoNotFound { .. })
    ));
    assert!(matches!(
        meta.list_workspaces_page_for_project(&missing_repo, &proj_id, None, 0, None)
            .await,
        Err(StoreError::RepoNotFound { .. })
    ));
    assert!(matches!(
        meta.delete_workspace_for_project(&missing_repo, &proj_id, "ws-2", None)
            .await,
        Err(StoreError::RepoNotFound { .. })
    ));

    // Atomic `get_repo_project_and_workspace` contract: returns `Some((proj_id, Some(ws)))`
    // for existing workspace, `Some((proj_id, None))` for absent workspace on live repo, and
    // `None` for unregistered repo.
    assert_eq!(
        meta.get_repo_project_and_workspace(&repo_id, "ws-1")
            .await
            .unwrap(),
        Some((proj_id.clone(), Some(ws1_v2.clone())))
    );
    assert_eq!(
        meta.get_repo_project_and_workspace(&repo_id, "absent-ws")
            .await
            .unwrap(),
        Some((proj_id.clone(), None))
    );
    assert_eq!(
        meta.get_repo_project_and_workspace(&missing_repo, "ws-1")
            .await
            .unwrap(),
        None
    );

    assert!(
        meta.delete_workspace_for_project(&repo_id, &proj_id, "ws-2", None)
            .await
            .unwrap()
            .answer
    );
    assert!(
        !meta
            .delete_workspace_for_project(&repo_id, &proj_id, "ws-2", None)
            .await
            .unwrap()
            .answer
    );
    assert_eq!(
        meta.get_repo_project_and_workspace(&repo_id, "ws-2")
            .await
            .unwrap(),
        Some((proj_id.clone(), None))
    );
    assert!(meta.delete_workspace(&repo_id, "ws-1").await.unwrap());
    assert!(!meta.delete_workspace(&repo_id, "ws-1").await.unwrap());
    assert!(
        meta.delete_repository(&repo_id, Some(&proj_id))
            .await
            .unwrap()
    );
    assert_eq!(
        meta.get_repo_project_and_workspace(&repo_id, "ws-1")
            .await
            .unwrap(),
        None
    );
    meta.register_repo_in_project(&repo_id, &other_proj, None)
        .await
        .unwrap();
    assert_eq!(
        meta.get_repo_project_and_workspace(&repo_id, "ws-1")
            .await
            .unwrap(),
        Some((other_proj, None))
    );
}

#[tokio::test]
async fn test_op_heads_tx_rejects_dangling_head_when_operation_missing_or_repo_recreated() {
    use std::sync::atomic::{AtomicBool, Ordering};

    /// Intercepts `put_operation_for_project`, `update_op_heads_for_project`,
    /// `update_op_heads_cas_for_project`, `publish_operation_for_project`, and
    /// `put_workspace_cas_for_project` right before the serializable write transaction runs
    /// (and optionally `get_operation*` / `get_view*` / `has_view_for_project` during validation)
    /// to simulate concurrent `DeleteRepository` (+ optional same- or cross-project
    /// re-registration).
    struct RecreateSameProjectBeforeHeadTx {
        inner: Arc<dyn MetadataStore>,
        repo_id: String,
        project_id: String,
        armed: AtomicBool,
        validation_race: std::sync::Mutex<Option<Option<String>>>,
    }

    impl RecreateSameProjectBeforeHeadTx {
        async fn maybe_recreate(&self) -> StoreResult<()> {
            if self.armed.swap(false, Ordering::SeqCst) {
                self.inner
                    .delete_repository(&self.repo_id, Some(&self.project_id))
                    .await?;
                self.inner
                    .register_repo_in_project(&self.repo_id, &self.project_id, None)
                    .await?;
            }
            Ok(())
        }

        async fn maybe_trigger_validation_race(&self) -> StoreResult<()> {
            let action = self.validation_race.lock().unwrap().take();
            if let Some(rebind_project) = action {
                self.inner
                    .delete_repository(&self.repo_id, Some(&self.project_id))
                    .await?;
                if let Some(target_proj) = rebind_project {
                    self.inner
                        .register_repo_in_project(&self.repo_id, &target_proj, None)
                        .await?;
                }
            }
            Ok(())
        }
    }

    #[async_trait]
    impl MetadataStore for RecreateSameProjectBeforeHeadTx {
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
            self.maybe_trigger_validation_race().await?;
            self.inner.get_operation(repo_id, op_id).await
        }
        async fn get_operation_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            op_id: &[u8],
        ) -> StoreResult<Option<Operation>> {
            self.maybe_trigger_validation_race().await?;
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
            self.maybe_recreate().await?;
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
            self.maybe_trigger_validation_race().await?;
            self.inner.get_view(repo_id, view_id).await
        }
        async fn get_view_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            view_id: &[u8],
        ) -> StoreResult<Option<View>> {
            self.maybe_trigger_validation_race().await?;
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
            self.maybe_trigger_validation_race().await?;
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
            self.maybe_recreate().await?;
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
        #[allow(clippy::too_many_arguments)]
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
            self.maybe_recreate().await?;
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
            self.maybe_recreate().await?;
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
            self.maybe_recreate().await?;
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
    let db_path = dir.path().join("dangling_head_guard.db");
    let backends: Vec<(&str, Arc<dyn MetadataStore>)> = vec![
        ("memory", Arc::new(MemoryMetadataStore::new())),
        (
            "sqlite",
            Arc::new(SqliteMetadataStore::open(&db_path).unwrap()),
        ),
    ];

    let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let op_id = vec![0xab; jj_server_common::OPERATION_ID_LENGTH];
    let op = Operation {
        view_id: jj_server_common::ROOT_VIEW_ID_BYTES.to_vec(),
        parents: vec![root_op.clone()],
        metadata: None,
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };

    for (label, raw_meta) in backends {
        let wrapped = Arc::new(RecreateSameProjectBeforeHeadTx {
            inner: raw_meta.clone(),
            repo_id: "repo-dangling".to_string(),
            project_id: "proj-same".to_string(),
            armed: AtomicBool::new(false),
            validation_race: std::sync::Mutex::new(None),
        });
        let store = CompositeStore::new(wrapped.clone(), Arc::new(MemoryBlobStore::new()));
        store
            .register_repo_in_project("repo-dangling", Some("proj-same"), None)
            .await
            .unwrap();

        // Direct transaction check rejects an absent operation row with MissingDependency.
        let direct_upd_err = raw_meta
            .update_op_heads_for_project(
                "repo-dangling",
                "proj-same",
                std::slice::from_ref(&root_op),
                &op_id,
                true,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(
                direct_upd_err,
                StoreError::MissingDependency {
                    parent_kind: "op_heads",
                    missing_kind: "operation",
                    ..
                }
            ),
            "{label}: expected MissingDependency on direct update_op_heads_for_project, got {direct_upd_err:?}"
        );
        let direct_cas_err = raw_meta
            .update_op_heads_cas_for_project(
                "repo-dangling",
                "proj-same",
                std::slice::from_ref(&root_op),
                &op_id,
                true,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(
                direct_cas_err,
                StoreError::MissingDependency {
                    parent_kind: "op_heads",
                    missing_kind: "operation",
                    ..
                }
            ),
            "{label}: expected MissingDependency on direct update_op_heads_cas_for_project, got {direct_cas_err:?}"
        );

        // Concurrent DeleteRepository + re-register under the same project right before
        // `update_op_heads` commits must reject with MissingDependency instead of committing
        // a dangling head.
        store
            .put_operation("repo-dangling", &op_id, &op)
            .await
            .unwrap();
        wrapped.armed.store(true, Ordering::SeqCst);
        let race_upd_err = store
            .update_op_heads("repo-dangling", std::slice::from_ref(&root_op), &op_id)
            .await
            .unwrap_err();
        assert!(
            matches!(
                race_upd_err,
                StoreError::MissingDependency {
                    parent_kind: "op_heads",
                    missing_kind: "operation",
                    ..
                }
            ),
            "{label}: expected MissingDependency on same-project recreate race (update_op_heads), got {race_upd_err:?}"
        );
        assert_eq!(
            store.get_op_heads("repo-dangling").await.unwrap(),
            vec![root_op.clone()],
            "{label}: op_heads must remain [root] after rejected update_op_heads"
        );

        // Same-project DeleteRepository + re-register right before
        // `compare_and_swap_op_heads` commits must also reject with MissingDependency.
        store
            .put_operation("repo-dangling", &op_id, &op)
            .await
            .unwrap();
        wrapped.armed.store(true, Ordering::SeqCst);
        let race_cas_err = store
            .compare_and_swap_op_heads("repo-dangling", std::slice::from_ref(&root_op), &op_id)
            .await
            .unwrap_err();
        assert!(
            matches!(
                race_cas_err,
                StoreError::MissingDependency {
                    parent_kind: "op_heads",
                    missing_kind: "operation",
                    ..
                }
            ),
            "{label}: expected MissingDependency on same-project recreate race (compare_and_swap_op_heads), got {race_cas_err:?}"
        );
        assert_eq!(
            store.get_op_heads("repo-dangling").await.unwrap(),
            vec![root_op.clone()],
            "{label}: op_heads must remain [root] after rejected compare_and_swap_op_heads"
        );

        // Same-project DeleteRepository + re-register right before `publish_operation`
        // commits must reject dangling parent ops AND dangling external views atomically.
        let view1_id = vec![0x31; jj_server_common::VIEW_ID_LENGTH];
        let view2_id = vec![0x32; jj_server_common::VIEW_ID_LENGTH];
        let view_payload = View {
            head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            ..Default::default()
        };
        let op2_id = vec![0xac; jj_server_common::OPERATION_ID_LENGTH];
        let op2_with_parent = Operation {
            view_id: view2_id.clone(),
            parents: vec![op_id.clone()],
            metadata: None,
            commit_predecessors: Vec::new(),
            commit_predecessors_set: true,
        };
        store
            .put_operation("repo-dangling", &op_id, &op)
            .await
            .unwrap();
        wrapped.armed.store(true, Ordering::SeqCst);
        let race_pub_parent_err = store
            .publish_operation(
                "repo-dangling",
                &view2_id,
                &view_payload,
                &op2_id,
                &op2_with_parent,
                std::slice::from_ref(&op_id),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(
                race_pub_parent_err,
                StoreError::MissingDependency {
                    parent_kind: "operation",
                    missing_kind: "parent operation",
                    ..
                }
            ),
            "{label}: expected MissingDependency(parent operation) on publish_operation recreate race, got {race_pub_parent_err:?}"
        );
        assert_eq!(
            store.get_op_heads("repo-dangling").await.unwrap(),
            vec![root_op.clone()],
            "{label}: op_heads must remain [root] after rejected publish_operation"
        );
        assert!(
            raw_meta
                .get_operation("repo-dangling", &op2_id)
                .await
                .unwrap()
                .is_none(),
            "{label}: rejected publish_operation must not write op row"
        );
        assert!(
            raw_meta
                .get_view("repo-dangling", &view2_id)
                .await
                .unwrap()
                .is_none(),
            "{label}: rejected publish_operation must not write view row"
        );

        // External `op.view_id != view_id` race:
        store
            .put_view("repo-dangling", &view1_id, &view_payload)
            .await
            .unwrap();
        let op_ext_view = Operation {
            view_id: view1_id.clone(),
            parents: vec![root_op.clone()],
            metadata: None,
            commit_predecessors: Vec::new(),
            commit_predecessors_set: true,
        };
        wrapped.armed.store(true, Ordering::SeqCst);
        let race_pub_view_err = store
            .publish_operation(
                "repo-dangling",
                &view2_id,
                &view_payload,
                &op2_id,
                &op_ext_view,
                std::slice::from_ref(&root_op),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(
                race_pub_view_err,
                StoreError::MissingDependency {
                    parent_kind: "operation",
                    missing_kind: "view",
                    ..
                }
            ),
            "{label}: expected MissingDependency(view) on publish_operation external-view race, got {race_pub_view_err:?}"
        );
        assert_eq!(
            store.get_op_heads("repo-dangling").await.unwrap(),
            vec![root_op.clone()],
            "{label}: op_heads must remain [root] after rejected external-view publish_operation"
        );

        // Concurrent deletion or cross-project re-bind during `publish_operation`
        // validation returns RepoNotFound / FailedPrecondition rather than MissingDependency.
        *wrapped.validation_race.lock().unwrap() = Some(None);
        let del_during_val = store
            .publish_operation(
                "repo-dangling",
                &view2_id,
                &view_payload,
                &op2_id,
                &op2_with_parent,
                std::slice::from_ref(&op_id),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(del_during_val, StoreError::RepoNotFound { .. }),
            "{label}: delete during publish_operation parent validation must return RepoNotFound, got {del_during_val:?}"
        );

        store
            .register_repo_in_project("repo-dangling", Some("proj-same"), None)
            .await
            .unwrap();
        store.register_project("proj-other", None).await.unwrap();
        *wrapped.validation_race.lock().unwrap() = Some(Some("proj-other".to_string()));
        let rebind_during_val = store
            .publish_operation(
                "repo-dangling",
                &view2_id,
                &view_payload,
                &op2_id,
                &op_ext_view,
                std::slice::from_ref(&root_op),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(rebind_during_val, StoreError::FailedPrecondition(_)),
            "{label}: cross-project rebind during publish_operation view validation must return FailedPrecondition, got {rebind_during_val:?}"
        );
        assert!(
            raw_meta
                .delete_repository("repo-dangling", Some("proj-other"))
                .await
                .unwrap()
        );
        store
            .register_repo_in_project("repo-dangling", Some("proj-same"), None)
            .await
            .unwrap();

        // 5b. Same-project DeleteRepository + re-register right before `put_operation`
        // commits must reject dangling view and parent-operation references atomically.
        store
            .put_view("repo-dangling", &view1_id, &view_payload)
            .await
            .unwrap();
        wrapped.armed.store(true, Ordering::SeqCst);
        let race_put_op_view_err = store
            .put_operation("repo-dangling", &op2_id, &op_ext_view)
            .await
            .unwrap_err();
        assert!(
            matches!(
                race_put_op_view_err,
                StoreError::MissingDependency {
                    parent_kind: "operation",
                    missing_kind: "view",
                    ..
                }
            ),
            "{label}: expected MissingDependency(view) on put_operation recreate race, got {race_put_op_view_err:?}"
        );
        assert!(
            raw_meta
                .get_operation("repo-dangling", &op2_id)
                .await
                .unwrap()
                .is_none(),
            "{label}: rejected put_operation must not write op row"
        );

        store
            .put_operation("repo-dangling", &op_id, &op)
            .await
            .unwrap();
        let op_root_view_with_parent = Operation {
            view_id: jj_server_common::ROOT_VIEW_ID_BYTES.to_vec(),
            parents: vec![op_id.clone()],
            metadata: None,
            commit_predecessors: Vec::new(),
            commit_predecessors_set: true,
        };
        wrapped.armed.store(true, Ordering::SeqCst);
        let race_put_op_parent_err = store
            .put_operation("repo-dangling", &op2_id, &op_root_view_with_parent)
            .await
            .unwrap_err();
        assert!(
            matches!(
                race_put_op_parent_err,
                StoreError::MissingDependency {
                    parent_kind: "operation",
                    missing_kind: "parent operation",
                    ..
                }
            ),
            "{label}: expected MissingDependency(parent operation) on put_operation recreate race, got {race_put_op_parent_err:?}"
        );
        assert!(
            raw_meta
                .get_operation("repo-dangling", &op2_id)
                .await
                .unwrap()
                .is_none(),
            "{label}: rejected put_operation must not write op row"
        );

        // 5c. Same-project DeleteRepository + re-register right before `put_workspace`
        // commits must reject dangling non-root `operation_id` atomically.
        store
            .put_operation("repo-dangling", &op_id, &op)
            .await
            .unwrap();
        #[allow(deprecated)]
        let ws_with_op = WorkspaceState {
            repo_id: "repo-dangling".to_string(),
            user: "alice".to_string(),
            workspace_name: "ws-race".to_string(),
            commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
            operation_id: op_id.clone(),
            tree_id: jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
            tree_ids: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
            conflict_labels: Vec::new(),
            sparse_patterns: vec![String::new()],
            sparse_patterns_set: true,
        };
        wrapped.armed.store(true, Ordering::SeqCst);
        let race_ws_err = store.put_workspace(&ws_with_op).await.unwrap_err();
        assert!(
            matches!(
                race_ws_err,
                StoreError::MissingDependency {
                    parent_kind: "workspace",
                    missing_kind: "operation",
                    ..
                }
            ),
            "{label}: expected MissingDependency(workspace, operation) on put_workspace recreate race, got {race_ws_err:?}"
        );
        assert!(
            raw_meta
                .get_workspace("repo-dangling", "ws-race")
                .await
                .unwrap()
                .is_none(),
            "{label}: rejected put_workspace must not persist dangling workspace row"
        );

        // With `validate_dependencies = false`, `require_op_exists = false`,
        // `require_dependencies_exist = false`, and `require_operation_exists = false` allow
        // writing operations, workspaces, and op_heads without pre-existing rows.
        let relaxed = CompositeStore::with_config(
            raw_meta.clone(),
            Arc::new(MemoryBlobStore::new()),
            CompositeStoreConfig {
                inline_blob_threshold: 0,
                validate_dependencies: false,
                ..Default::default()
            },
        );
        relaxed
            .put_operation("repo-dangling", &op2_id, &op_ext_view)
            .await
            .unwrap();
        relaxed.put_workspace(&ws_with_op).await.unwrap();
        assert!(
            raw_meta
                .get_workspace("repo-dangling", "ws-race")
                .await
                .unwrap()
                .is_some(),
            "{label}: relaxed store should permit writing workspace without existing op"
        );
        relaxed
            .publish_operation(
                "repo-dangling",
                &view2_id,
                &view_payload,
                &op2_id,
                &op2_with_parent,
                std::slice::from_ref(&root_op),
            )
            .await
            .unwrap();
        assert_eq!(
            relaxed.get_op_heads("repo-dangling").await.unwrap(),
            vec![op2_id.clone()],
            "{label}: relaxed store should permit publishing op without existing parent"
        );
        relaxed
            .compare_and_swap_op_heads("repo-dangling", std::slice::from_ref(&op2_id), &op_id)
            .await
            .unwrap();
        assert_eq!(
            relaxed.get_op_heads("repo-dangling").await.unwrap(),
            vec![op_id.clone()],
            "{label}: relaxed store should permit advancing head"
        );
    }
}

/// Contract for [`MetadataStore::publish_operation_with_workspace_for_project`]: the operation
/// is published and the workspace record moved together, or neither happens.
pub(crate) async fn run_publish_with_workspace_contract_tests(meta: &dyn MetadataStore) {
    let tag = uuid::Uuid::new_v4().simple().to_string();
    let proj_id = format!("ct-pubws-proj-{}", &tag[..8]);
    let repo_id = format!("ct-pubws-repo-{}", &tag[..8]);
    meta.register_repo_in_project(&repo_id, &proj_id, None)
        .await
        .unwrap();
    let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let view_id = vec![0xab; jj_server_common::VIEW_ID_LENGTH];
    let view = View {
        head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };
    let make_op = |parent: &[u8], desc: &str| Operation {
        view_id: view_id.clone(),
        parents: vec![parent.to_vec()],
        metadata: Some(OperationMetadata {
            description: desc.to_string(),
            ..Default::default()
        }),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };
    let make_ws = |op_id: &[u8]| {
        #[allow(deprecated)]
        WorkspaceState {
            repo_id: repo_id.clone(),
            user: "alice".to_string(),
            workspace_name: "ws".to_string(),
            commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
            operation_id: op_id.to_vec(),
            tree_id: jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
            tree_ids: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
            conflict_labels: Vec::new(),
            sparse_patterns: vec![String::new()],
            sparse_patterns_set: true,
        }
    };
    let op_a = vec![0x41; jj_server_common::OPERATION_ID_LENGTH];
    let op_b = vec![0x42; jj_server_common::OPERATION_ID_LENGTH];
    let op_c = vec![0x43; jj_server_common::OPERATION_ID_LENGTH];
    let op_a_msg = make_op(&root_op, "op_a");
    let op_b_msg = make_op(&op_a, "op_b");
    let op_c_msg = make_op(&op_a, "op_c");
    let publish = |op_id: &[u8], op: &Operation, old: &[u8], ws_op: &[u8], expected: &[u8]| {
        let (op_id, op, old, ws, expected) = (
            op_id.to_vec(),
            op.clone(),
            old.to_vec(),
            make_ws(ws_op),
            expected.to_vec(),
        );
        let (repo_id, proj_id, view_id, view) = (
            repo_id.clone(),
            proj_id.clone(),
            view_id.clone(),
            view.clone(),
        );
        async move {
            meta.publish_operation_with_workspace_for_project(
                &repo_id,
                &proj_id,
                &view_id,
                &view,
                &op_id,
                &op,
                &[old],
                true,
                &ws,
                &expected,
                &publish_receipt(&op_id, &ws),
            )
            .await
        }
    };

    // Create-only: no record yet.
    let heads = publish(&op_a, &op_a_msg, &root_op, &op_a, &[])
        .await
        .unwrap();
    assert_eq!(heads, Receipted::fresh(moved(vec![op_a.clone()])));
    assert_eq!(
        meta.get_workspace(&repo_id, "ws").await.unwrap(),
        Some(make_ws(&op_a))
    );
    // A retry after an unknown outcome is idempotent.
    let heads = publish(&op_a, &op_a_msg, &root_op, &op_a, &[])
        .await
        .unwrap();
    assert_eq!(heads, Receipted::replay(unmoved(vec![op_a.clone()])));

    // A failed check publishes nothing and leaves the record.
    assert!(matches!(
        publish(&op_b, &op_b_msg, &op_a, &op_b, &root_op).await,
        Err(StoreError::CasConflict(_))
    ));
    assert_eq!(
        meta.get_op_heads(&repo_id).await.unwrap(),
        Some(vec![op_a.clone()])
    );
    assert_eq!(meta.get_operation(&repo_id, &op_b).await.unwrap(), None);
    assert_eq!(
        meta.get_workspace(&repo_id, "ws").await.unwrap(),
        Some(make_ws(&op_a))
    );

    // A matching check publishes and moves the record together.
    let heads = publish(&op_b, &op_b_msg, &op_a, &op_b, &op_a)
        .await
        .unwrap();
    assert_eq!(heads, Receipted::fresh(moved(vec![op_b.clone()])));
    assert_eq!(
        meta.get_workspace(&repo_id, "ws").await.unwrap(),
        Some(make_ws(&op_b))
    );

    // A sibling built on the record's old operation is refused, as another machine's would be.
    assert!(matches!(
        publish(&op_c, &op_c_msg, &op_a, &op_c, &op_a).await,
        Err(StoreError::CasConflict(_))
    ));
    assert_eq!(
        meta.get_op_heads(&repo_id).await.unwrap(),
        Some(vec![op_b.clone()])
    );
    assert_eq!(meta.get_operation(&repo_id, &op_c).await.unwrap(), None);
    assert_eq!(
        meta.get_workspace(&repo_id, "ws").await.unwrap(),
        Some(make_ws(&op_b))
    );

    // Another project: refused before anything is written.
    assert!(
        meta.publish_operation_with_workspace_for_project(
            &repo_id,
            "another-project",
            &view_id,
            &view,
            &op_c,
            &op_c_msg,
            std::slice::from_ref(&op_b),
            true,
            &make_ws(&op_c),
            &op_b,
            &publish_receipt(&op_c, &make_ws(&op_c)),
        )
        .await
        .is_err()
    );
    assert_eq!(meta.get_operation(&repo_id, &op_c).await.unwrap(), None);
}

/// Edge cases of [`MetadataStore::publish_operation_with_workspace_for_project`]: an operation
/// written before the call, an operation already published, a superseded operation, and
/// concurrent publishes (except on the Spanner emulator, which can't run concurrent
/// read-write transactions).
pub(crate) async fn run_publish_with_workspace_edge_contract_tests(meta: &dyn MetadataStore) {
    let tag = uuid::Uuid::new_v4().simple().to_string();
    let proj_id = format!("ct-pubwse-proj-{}", &tag[..8]);
    let repo_id = format!("ct-pubwse-repo-{}", &tag[..8]);
    meta.register_repo_in_project(&repo_id, &proj_id, None)
        .await
        .unwrap();
    let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let view = View {
        head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };
    let view_id = |n: u8| vec![n; jj_server_common::VIEW_ID_LENGTH];
    let op_id = |n: u8| vec![n; jj_server_common::OPERATION_ID_LENGTH];
    let make_op = |view: u8, parent: &[u8], desc: &str| Operation {
        view_id: view_id(view),
        parents: vec![parent.to_vec()],
        metadata: Some(OperationMetadata {
            description: desc.to_string(),
            ..Default::default()
        }),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };
    let make_ws = |name: &str, op: &[u8]| {
        #[allow(deprecated)]
        WorkspaceState {
            repo_id: repo_id.clone(),
            user: "alice".to_string(),
            workspace_name: name.to_string(),
            commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
            operation_id: op.to_vec(),
            tree_id: jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
            tree_ids: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
            conflict_labels: Vec::new(),
            sparse_patterns: vec![String::new()],
            sparse_patterns_set: true,
        }
    };
    // Publishes the operation `n` (view `n`, parent `parent`, replacing the heads `old`) and
    // moves `name`'s record to it from `expected`.
    let publish = |n: u8, parent: &[u8], old: &[u8], name: &str, expected: &[u8]| {
        let (op, ws, old, expected) = (
            make_op(n, parent, &format!("op {n}")),
            make_ws(name, &op_id(n)),
            old.to_vec(),
            expected.to_vec(),
        );
        let (repo_id, proj_id, view) = (repo_id.clone(), proj_id.clone(), view.clone());
        async move {
            meta.publish_operation_with_workspace_for_project(
                &repo_id,
                &proj_id,
                &view_id(n),
                &view,
                &op_id(n),
                &op,
                &[old],
                true,
                &ws,
                &expected,
                &publish_receipt(&op_id(n), &ws),
            )
            .await
        }
    };
    let heads = || async { meta.get_op_heads(&repo_id).await.unwrap().unwrap() };
    let record_op = |name: &str| {
        let (name, repo_id) = (name.to_string(), repo_id.clone());
        async move {
            meta.get_workspace(&repo_id, &name)
                .await
                .unwrap()
                .map(|ws| ws.operation_id)
        }
    };

    // op 0x11 published, "ws" at it.
    publish(0x11, &root_op, &root_op, "ws", &[]).await.unwrap();

    // A failed check persists nothing: not an operation written before the call (as the client
    // writes it), not a new view.
    meta.put_view(&repo_id, &view_id(0x12), &view)
        .await
        .unwrap();
    meta.put_operation(
        &repo_id,
        &op_id(0x12),
        &make_op(0x12, &op_id(0x11), "op 18"),
    )
    .await
    .unwrap();
    assert!(matches!(
        publish(0x12, &op_id(0x11), &op_id(0x11), "ws", &root_op).await,
        Err(StoreError::CasConflict(_))
    ));
    assert!(matches!(
        publish(0x13, &op_id(0x11), &op_id(0x11), "ws", &root_op).await,
        Err(StoreError::CasConflict(_))
    ));
    assert_eq!(meta.get_view(&repo_id, &view_id(0x13)).await.unwrap(), None);
    assert_eq!(
        meta.get_operation(&repo_id, &op_id(0x13)).await.unwrap(),
        None
    );
    assert_eq!(heads().await, vec![op_id(0x11)]);
    assert_eq!(record_op("ws").await, Some(op_id(0x11)));
    // 0x12 is still unpublished: a plain publish makes it a head.
    assert_eq!(
        meta.publish_operation_for_project(
            &repo_id,
            &proj_id,
            &view_id(0x12),
            &view,
            &op_id(0x12),
            &make_op(0x12, &op_id(0x11), "op 18"),
            &[op_id(0x11)],
            true,
        )
        .await
        .unwrap()
        .heads,
        vec![op_id(0x12)]
    );

    // Published without a workspace (no receipt), and the check fails: the operation is in the
    // log, so this is not "nothing was published".
    assert!(matches!(
        publish(0x12, &op_id(0x11), &op_id(0x11), "ws", &root_op).await,
        Err(StoreError::PublishedWorkspaceMoved(_))
    ));
    assert_eq!(record_op("ws").await, Some(op_id(0x11)));

    // Already published, record behind it: only the record moves.
    assert_eq!(
        publish(0x12, &op_id(0x11), &op_id(0x11), "ws", &op_id(0x11))
            .await
            .unwrap(),
        Receipted::fresh(unmoved(vec![op_id(0x12)]))
    );
    assert_eq!(record_op("ws").await, Some(op_id(0x12)));

    // A retry of 0x11's first publish, after the record moved on: a replay (0x11's publish left a
    // receipt for "ws"), which changes nothing, with or without a check that matches now.
    for expected in [Vec::new(), op_id(0x12)] {
        assert_eq!(
            publish(0x11, &root_op, &root_op, "ws", &expected)
                .await
                .unwrap(),
            Receipted::replay(unmoved(vec![op_id(0x12)]))
        );
        assert_eq!(heads().await, vec![op_id(0x12)]);
        assert_eq!(record_op("ws").await, Some(op_id(0x12)));
    }

    // A superseded operation moves another workspace's record, but doesn't come back as a head.
    assert_eq!(
        publish(0x11, &root_op, &root_op, "ws2", &[]).await.unwrap(),
        Receipted::fresh(unmoved(vec![op_id(0x12)]))
    );
    assert_eq!(record_op("ws2").await, Some(op_id(0x11)));

    // Already published, record already at it (no receipt for that): nothing is written.
    meta.put_workspace_cas_for_project(
        &proj_id,
        &make_ws("ws3", &op_id(0x12)),
        Some(&[]),
        true,
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        publish(0x12, &op_id(0x11), &op_id(0x11), "ws3", &[])
            .await
            .unwrap(),
        Receipted::ran(unmoved(vec![op_id(0x12)]), false)
    );

    if meta.backend_name() == "spanner" {
        return;
    }

    // Concurrent publishes from the same record: exactly one wins, and the others leave no
    // operation and no view.
    publish(0x20, &op_id(0x12), &op_id(0x12), "cw", &[])
        .await
        .unwrap();
    let results = futures::future::join_all(
        (0x21..0x29).map(|n| publish(n, &op_id(0x20), &op_id(0x20), "cw", &op_id(0x20))),
    )
    .await;
    let winners: Vec<u8> = (0x21..0x29u8)
        .zip(&results)
        .filter(|(_, res)| res.is_ok())
        .map(|(n, _)| n)
        .collect();
    assert_eq!(winners.len(), 1, "{results:?}");
    for (n, res) in (0x21..0x29u8).zip(&results) {
        if res.is_err() {
            assert!(matches!(res, Err(StoreError::CasConflict(_))), "{res:?}");
            assert_eq!(meta.get_operation(&repo_id, &op_id(n)).await.unwrap(), None);
            assert_eq!(meta.get_view(&repo_id, &view_id(n)).await.unwrap(), None);
        }
    }
    assert_eq!(heads().await, vec![op_id(winners[0])]);
    assert_eq!(record_op("cw").await, Some(op_id(winners[0])));

    // Concurrent creations of one record: exactly one wins.
    let parent = op_id(winners[0]);
    let results =
        futures::future::join_all((0x31..0x39).map(|n| publish(n, &parent, &parent, "cc", &[])))
            .await;
    assert_eq!(
        results.iter().filter(|res| res.is_ok()).count(),
        1,
        "{results:?}"
    );

    // Concurrent publishes for different workspaces: all win, as sibling heads.
    let base = heads().await;
    let results = futures::future::join_all(
        (0x41..0x49u8).map(|n| publish(n, &base[0], &base[0], &format!("d{n}"), &[])),
    )
    .await;
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    let mut all_heads = heads().await;
    all_heads.sort();
    assert_eq!(all_heads, (0x41..0x49u8).map(op_id).collect::<Vec<_>>());
}

/// Replays of [`MetadataStore::publish_operation_with_workspace_for_project`] after the record's
/// precondition holds again: a receipt for the earlier publish makes the replay change nothing,
/// instead of moving (or recreating) a record that another client has moved (or deleted) since.
pub(crate) async fn run_publish_with_workspace_replay_contract_tests(meta: &dyn MetadataStore) {
    let tag = uuid::Uuid::new_v4().simple().to_string();
    let proj_id = format!("ct-pubwsr-proj-{}", &tag[..8]);
    let repo_id = format!("ct-pubwsr-repo-{}", &tag[..8]);
    meta.register_repo_in_project(&repo_id, &proj_id, None)
        .await
        .unwrap();
    let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let view = View {
        head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };
    let view_id = |n: u8| vec![n; jj_server_common::VIEW_ID_LENGTH];
    let op_id = |n: u8| vec![n; jj_server_common::OPERATION_ID_LENGTH];
    let make_ws = |op: &[u8]| {
        #[allow(deprecated)]
        WorkspaceState {
            repo_id: repo_id.clone(),
            user: "alice".to_string(),
            workspace_name: "ws".to_string(),
            commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
            operation_id: op.to_vec(),
            tree_id: jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
            tree_ids: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
            conflict_labels: Vec::new(),
            sparse_patterns: vec![String::new()],
            sparse_patterns_set: true,
        }
    };
    // Publishes the operation `n` (view `n`, parent and replaced head `parent`) and moves "ws"'s
    // record to it from `expected`, with `receipt` or else the derived one.
    let publish_with = |n: u8, parent: &[u8], expected: &[u8], receipt: Option<RequestReceipt>| {
        let op = Operation {
            view_id: view_id(n),
            parents: vec![parent.to_vec()],
            metadata: Some(OperationMetadata {
                description: format!("op {n}"),
                ..Default::default()
            }),
            commit_predecessors: Vec::new(),
            commit_predecessors_set: true,
        };
        let (ws, old, expected) = (make_ws(&op_id(n)), parent.to_vec(), expected.to_vec());
        let (repo_id, proj_id, view) = (repo_id.clone(), proj_id.clone(), view.clone());
        let receipt = receipt.unwrap_or_else(|| publish_receipt(&op_id(n), &ws));
        async move {
            meta.publish_operation_with_workspace_for_project(
                &repo_id,
                &proj_id,
                &view_id(n),
                &view,
                &op_id(n),
                &op,
                &[old],
                true,
                &ws,
                &expected,
                &receipt,
            )
            .await
        }
    };
    let publish = |n: u8, parent: &[u8], expected: &[u8]| publish_with(n, parent, expected, None);
    let record = || async { meta.get_workspace(&repo_id, "ws").await.unwrap() };

    // A create-only publish commits, and its answer is lost. Another client deletes the
    // workspace. The retry must not recreate it.
    assert_eq!(
        publish(0x11, &root_op, &[]).await.unwrap(),
        Receipted::fresh(moved(vec![op_id(0x11)]))
    );
    assert!(meta.delete_workspace(&repo_id, "ws").await.unwrap());
    assert_eq!(
        publish(0x11, &root_op, &[]).await.unwrap(),
        Receipted::replay(unmoved(vec![op_id(0x11)]))
    );
    assert_eq!(record().await, None);

    // The same for a move: 0x11 -> 0x12 commits, and its answer is lost. Another client moves
    // the record back to 0x11. The retry must not move it again.
    meta.put_workspace_cas(&make_ws(&op_id(0x11)), Some(&[]))
        .await
        .unwrap();
    assert_eq!(
        publish(0x12, &op_id(0x11), &op_id(0x11)).await.unwrap(),
        Receipted::fresh(moved(vec![op_id(0x12)]))
    );
    meta.put_workspace_cas(&make_ws(&op_id(0x11)), Some(&op_id(0x12)))
        .await
        .unwrap();
    assert_eq!(
        publish(0x12, &op_id(0x11), &op_id(0x11)).await.unwrap(),
        Receipted::replay(unmoved(vec![op_id(0x12)]))
    );
    assert_eq!(record().await, Some(make_ws(&op_id(0x11))));

    // A request id used for another call is refused when it comes with a publish of a new
    // operation too, and the publish changes nothing. The other call's retry still replays.
    let bob_at_11 = {
        let mut ws = make_ws(&op_id(0x11));
        ws.user = "bob".to_string();
        ws
    };
    let update_id = RequestReceipt::new(
        vec![0xb1; 16],
        "UpdateWorkspace",
        &[&prost::Message::encode_to_vec(&bob_at_11)],
    );
    meta.put_workspace_cas_for_project(&proj_id, &bob_at_11, None, false, Some(&update_id))
        .await
        .unwrap();
    let reused_update_id = RequestReceipt::new(vec![0xb1; 16], "PublishOperation", &[&op_id(0x13)]);
    assert!(matches!(
        publish_with(0x13, &op_id(0x12), &op_id(0x11), Some(reused_update_id)).await,
        Err(StoreError::InvalidArgument(_))
    ));
    let reused_publish_id = RequestReceipt {
        fingerprint: vec![0x13; 32],
        ..publish_receipt(&op_id(0x11), &make_ws(&op_id(0x11)))
    };
    assert!(matches!(
        publish_with(0x13, &op_id(0x12), &op_id(0x11), Some(reused_publish_id)).await,
        Err(StoreError::InvalidArgument(_))
    ));
    assert_eq!(record().await, Some(bob_at_11.clone()));
    assert_eq!(
        meta.get_op_heads(&repo_id).await.unwrap(),
        Some(vec![op_id(0x12)])
    );
    meta.put_workspace_cas(&make_ws(&op_id(0x11)), None)
        .await
        .unwrap();
    meta.put_workspace_cas_for_project(&proj_id, &bob_at_11, None, false, Some(&update_id))
        .await
        .unwrap();
    assert_eq!(record().await, Some(make_ws(&op_id(0x11))));

    // Receipts go with the repository: a repository registered again under the same id starts
    // without them.
    assert!(meta.delete_repository(&repo_id, None).await.unwrap());
    meta.register_repo_in_project(&repo_id, &proj_id, None)
        .await
        .unwrap();
    assert_eq!(
        publish(0x11, &root_op, &[]).await.unwrap(),
        Receipted::fresh(moved(vec![op_id(0x11)]))
    );
    assert_eq!(record().await, Some(make_ws(&op_id(0x11))));
}

/// Lost-reply retries of `UpdateWorkspace` (`put_workspace_cas_for_project`) and
/// `DeleteWorkspace` (`delete_workspace_for_project`) after another client changed the record
/// in between. Without a receipt, the store can't tell the retry from a new call, so it acts a
/// second time and undoes the other client's change; with one, it replays the first answer.
pub(crate) async fn run_workspace_lost_reply_retry_contract_tests(meta: &dyn MetadataStore) {
    use prost::Message as _;

    let tag = uuid::Uuid::new_v4().simple().to_string();
    let proj_id = format!("ct-wsretry-proj-{}", &tag[..8]);
    let repo_id = format!("ct-wsretry-repo-{}", &tag[..8]);
    meta.register_repo_in_project(&repo_id, &proj_id, None)
        .await
        .unwrap();
    let op_id = |n: u8| vec![n; jj_server_common::OPERATION_ID_LENGTH];
    let make_ws = |op: &[u8], user: &str| {
        #[allow(deprecated)]
        WorkspaceState {
            repo_id: repo_id.clone(),
            user: user.to_string(),
            workspace_name: "ws".to_string(),
            commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
            operation_id: op.to_vec(),
            tree_id: jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
            tree_ids: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
            conflict_labels: Vec::new(),
            sparse_patterns: vec![String::new()],
            sparse_patterns_set: true,
        }
    };
    let update_receipt = |id: u8, ws: &WorkspaceState| {
        RequestReceipt::new(vec![id; 16], "UpdateWorkspace", &[&ws.encode_to_vec()])
    };
    let delete_receipt =
        |id: u8| RequestReceipt::new(vec![id; 16], "DeleteWorkspace", &[b"ws".as_slice()]);
    let update =
        |ws: &WorkspaceState, expected: Option<Vec<u8>>, receipt: Option<RequestReceipt>| {
            let (ws, proj_id) = (ws.clone(), proj_id.clone());
            async move {
                meta.put_workspace_cas_for_project(
                    &proj_id,
                    &ws,
                    expected.as_deref(),
                    false,
                    receipt.as_ref(),
                )
                .await
            }
        };
    let delete = |receipt: Option<RequestReceipt>| {
        let (repo_id, proj_id) = (repo_id.clone(), proj_id.clone());
        async move {
            meta.delete_workspace_for_project(&repo_id, &proj_id, "ws", receipt.as_ref())
                .await
        }
    };
    let record = || async { meta.get_workspace(&repo_id, "ws").await.unwrap() };

    // Without a receipt, a create-only retry after bob deleted "ws" recreates it.
    // Before that, the same call finds its own record and says that it wrote nothing.
    let alice_create = make_ws(&op_id(0x11), "alice");
    for written in [true, false] {
        assert_eq!(
            update(&alice_create, Some(Vec::new()), None).await.unwrap(),
            Receipted::ran((), written)
        );
    }
    assert!(delete(None).await.unwrap().answer);
    update(&alice_create, Some(Vec::new()), None).await.unwrap();
    assert_eq!(record().await, Some(alice_create.clone()));
    assert!(delete(None).await.unwrap().answer);

    // With one, alice's retry replays her answer and leaves "ws" deleted.
    let create = update_receipt(0xa1, &alice_create);
    assert_eq!(
        update(&alice_create, Some(Vec::new()), Some(create.clone()))
            .await
            .unwrap(),
        Receipted::fresh(())
    );
    assert!(delete(None).await.unwrap().answer);
    assert_eq!(
        update(&alice_create, Some(Vec::new()), Some(create.clone()))
            .await
            .unwrap(),
        Receipted::replay(())
    );
    assert_eq!(record().await, None);

    // The project is checked before the receipt: a replay for another project fails like the
    // call itself, and doesn't answer from the receipt.
    assert!(matches!(
        meta.put_workspace_cas_for_project(
            "ct-wsretry-other-proj",
            &alice_create,
            Some(&[]),
            false,
            Some(&create),
        )
        .await,
        Err(StoreError::FailedPrecondition(_))
    ));

    // A move 0x11 -> 0x12 whose answer is lost; bob moves "ws" back to 0x11. The retry, even
    // with a precondition re-read from the record (0x11), leaves bob's move in place.
    let bob_at_11 = make_ws(&op_id(0x11), "bob");
    update(&bob_at_11, None, None).await.unwrap();
    let alice_move = make_ws(&op_id(0x12), "alice");
    let mv = update_receipt(0xa2, &alice_move);
    assert_eq!(
        update(&alice_move, Some(op_id(0x11)), Some(mv.clone()))
            .await
            .unwrap(),
        Receipted::fresh(())
    );
    update(&bob_at_11, Some(op_id(0x12)), None).await.unwrap();
    assert_eq!(
        update(&alice_move, Some(op_id(0x11)), Some(mv.clone()))
            .await
            .unwrap(),
        Receipted::replay(())
    );
    assert_eq!(record().await, Some(bob_at_11.clone()));

    // A delete whose answer is lost; bob creates a new "ws". The retry returns the first
    // answer (`true`) and leaves bob's workspace.
    let del = delete_receipt(0xa3);
    assert_eq!(
        delete(Some(del.clone())).await.unwrap(),
        Receipted::fresh(true)
    );
    let bob_create = make_ws(&op_id(0x13), "bob");
    update(&bob_create, Some(Vec::new()), None).await.unwrap();
    assert_eq!(
        delete(Some(del.clone())).await.unwrap(),
        Receipted::replay(true)
    );
    assert_eq!(record().await, Some(bob_create.clone()));

    // A delete that found nothing replays `false`, even after the workspace appears.
    assert!(delete(None).await.unwrap().answer);
    let del_absent = delete_receipt(0xa4);
    assert_eq!(
        delete(Some(del_absent.clone())).await.unwrap(),
        Receipted::fresh(false)
    );
    update(&bob_create, None, None).await.unwrap();
    assert_eq!(
        delete(Some(del_absent)).await.unwrap(),
        Receipted::replay(false)
    );
    assert_eq!(record().await, Some(bob_create.clone()));

    // A request id used for another call is refused, whatever the method.
    let other_ws = make_ws(&op_id(0x14), "alice");
    assert!(matches!(
        update(&other_ws, None, Some(update_receipt(0xa2, &other_ws))).await,
        Err(StoreError::InvalidArgument(_))
    ));
    assert!(matches!(
        delete(Some(delete_receipt(0xa2))).await,
        Err(StoreError::InvalidArgument(_))
    ));
    assert_eq!(record().await, Some(bob_create.clone()));

    // Receipts go with the repository: one registered again under the same id runs the call.
    // This comes before the expiry case, whose pruning could delete receipt 0xa1 first.
    assert!(meta.delete_repository(&repo_id, None).await.unwrap());
    meta.register_repo_in_project(&repo_id, &proj_id, None)
        .await
        .unwrap();
    assert_eq!(
        update(&alice_create, Some(Vec::new()), Some(create))
            .await
            .unwrap(),
        Receipted::fresh(())
    );
    assert_eq!(record().await, Some(alice_create));

    // An expired receipt replays nothing: the retry runs again.
    let expired = RequestReceipt {
        max_age: std::time::Duration::ZERO,
        ..delete_receipt(0xa5)
    };
    assert_eq!(
        delete(Some(expired.clone())).await.unwrap(),
        Receipted::fresh(true)
    );
    update(&bob_create, None, None).await.unwrap();
    assert_eq!(delete(Some(expired)).await.unwrap(), Receipted::fresh(true));
    assert_eq!(record().await, None);
}

/// A call racing its own retry: two copies of the same receipted call run at once. Whatever
/// the interleaving, both answer like the first call and exactly one of them is a replay,
/// because the receipt is claimed (or read) in the same transaction as the write. Without a
/// receipt, the copy that runs second fails or answers differently: a create-only
/// `UpdateWorkspace` finds the record already there, and a `DeleteWorkspace` finds nothing to
/// delete. Several rounds give the two copies a chance to overlap on stores that run them
/// concurrently.
pub(crate) async fn run_workspace_retry_race_contract_tests(meta: &dyn MetadataStore) {
    use prost::Message as _;

    let tag = uuid::Uuid::new_v4().simple().to_string();
    let proj_id = format!("ct-wsrace-proj-{}", &tag[..8]);
    let repo_id = format!("ct-wsrace-repo-{}", &tag[..8]);
    meta.register_repo_in_project(&repo_id, &proj_id, None)
        .await
        .unwrap();
    let make_ws = |name: &str| {
        #[allow(deprecated)]
        WorkspaceState {
            repo_id: repo_id.clone(),
            user: "alice".to_string(),
            workspace_name: name.to_string(),
            commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
            operation_id: vec![0x11; jj_server_common::OPERATION_ID_LENGTH],
            tree_id: jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
            tree_ids: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
            conflict_labels: Vec::new(),
            sparse_patterns: vec![String::new()],
            sparse_patterns_set: true,
        }
    };
    // A request id of its own for each call of each round.
    let request_id = |round: u8, call: u8| {
        let mut id = vec![call; 16];
        id[0] = round;
        id
    };
    let create = |ws: WorkspaceState, receipt: RequestReceipt| {
        let proj_id = proj_id.clone();
        async move {
            meta.put_workspace_cas_for_project(&proj_id, &ws, Some(&[]), false, Some(&receipt))
                .await
        }
    };
    let delete = |name: String, receipt: RequestReceipt| {
        let (repo_id, proj_id) = (repo_id.clone(), proj_id.clone());
        async move {
            meta.delete_workspace_for_project(&repo_id, &proj_id, &name, Some(&receipt))
                .await
        }
    };

    for round in 0..8u8 {
        let name = format!("ws-{round}");
        let ws = make_ws(&name);

        let created = RequestReceipt::new(
            request_id(round, 0xc1),
            "UpdateWorkspace",
            &[&ws.encode_to_vec()],
        );
        let (first, second) = tokio::join!(
            create(ws.clone(), created.clone()),
            create(ws.clone(), created)
        );
        // Exactly one of the two runs; the other replays it.
        assert!(
            matches!(
                (&first, &second),
                (Ok(a), Ok(b)) if a.replayed != b.replayed
            ),
            "round {round}: a create-only update racing its retry: {first:?}, {second:?}"
        );
        assert_eq!(meta.get_workspace(&repo_id, &name).await.unwrap(), Some(ws));

        let deleted = RequestReceipt::new(
            request_id(round, 0xd1),
            "DeleteWorkspace",
            &[name.as_bytes()],
        );
        let (first, second) = tokio::join!(
            delete(name.clone(), deleted.clone()),
            delete(name.clone(), deleted)
        );
        assert!(
            matches!(
                (&first, &second),
                (Ok(a), Ok(b)) if a.answer && b.answer && a.replayed != b.replayed
            ),
            "round {round}: a delete racing its retry: {first:?}, {second:?}"
        );
        assert_eq!(meta.get_workspace(&repo_id, &name).await.unwrap(), None);
    }
}
