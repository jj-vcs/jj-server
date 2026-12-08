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

//! Backend-agnostic `MetadataStore` contract tests for project default bookmarks, global
//! bookmarks, CAS transitions, delete protections, pagination, and monotonic UUIDv4 history.
//!
//! # Authority and Crash-Safety Ordering
//! Verifies that project and commit existence checks, CAS preconditions, mainline policy
//! hardening, and history appends commit atomically on every `MetadataStore` backend.
//!
//! # Concurrency and Merge Invariants
//! Covers delete-and-recreate monotonic version progression, unique 16-byte UUIDv4 `entry_id`
//! allocation, and reverse `before_version` cursor pagination.

use std::collections::HashSet;
use std::sync::Arc;

use futures::future::join_all;
use jj_server_common::backend::Commit;
use tokio::sync::Barrier;

use crate::store::{
    CompositeStore, DeleteGlobalBookmarkInput, GlobalBookmarkCasExpectation,
    GlobalBookmarkEventKind, GlobalBookmarkPolicy, MAX_GLOBAL_BOOKMARK_NAME_BYTES,
    MemoryMetadataStore, MetadataStore, SetGlobalBookmarkInput, SqliteMetadataStore, StoreError,
    UpdateGlobalBookmarkPolicyInput, effective_default_bookmark,
};

fn dummy_commit(parent: Vec<u8>, desc: &str) -> Commit {
    Commit {
        parent_commit_ids: vec![parent],
        predecessors: vec![],
        root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
        change_id: vec![0x42; jj_server_common::CHANGE_ID_LENGTH],
        description: desc.to_string(),
        ..Default::default()
    }
}

pub(crate) async fn run_global_bookmark_metadata_contract_tests(meta: &dyn MetadataStore) {
    let suffix = format!("{:08x}", rand::random::<u32>());
    let project_id = format!("bm-contract-proj-{suffix}");
    let missing_project = format!("bm-contract-missing-{suffix}");

    // Unknown project fails closed with ObjectNotFound.
    assert!(matches!(
        meta.get_project_default_bookmark(&missing_project).await,
        Err(StoreError::ObjectNotFound { .. })
    ));
    assert!(matches!(
        meta.get_project_default_bookmark_record(&missing_project)
            .await,
        Err(StoreError::ObjectNotFound { .. })
    ));

    meta.register_project(&project_id, Some("Bookmark Contract Project"))
        .await
        .unwrap();

    // Newly registered project defaults to NULL (effective "main").
    let raw_default = meta
        .get_project_default_bookmark(&project_id)
        .await
        .unwrap();
    assert_eq!(raw_default, None);
    assert_eq!(effective_default_bookmark(raw_default.as_deref()), "main");
    assert_eq!(
        meta.get_project_default_bookmark_record(&project_id)
            .await
            .unwrap(),
        ("main".to_string(), None)
    );

    let c1_id = vec![0x11; jj_server_common::COMMIT_ID_LENGTH];
    let c2_id = vec![0x22; jj_server_common::COMMIT_ID_LENGTH];
    let c3_id = vec![0x33; jj_server_common::COMMIT_ID_LENGTH];
    let missing_commit_id = vec![0x99; jj_server_common::COMMIT_ID_LENGTH];
    let root_id = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();

    meta.put_commit(&project_id, &c1_id, &dummy_commit(root_id.clone(), "c1"), 1)
        .await
        .unwrap();
    meta.put_commit(&project_id, &c2_id, &dummy_commit(c1_id.clone(), "c2"), 2)
        .await
        .unwrap();
    meta.put_commit(&project_id, &c3_id, &dummy_commit(c2_id.clone(), "c3"), 3)
        .await
        .unwrap();

    // Missing project or missing commit rejected cleanly.
    let err = meta
        .set_global_bookmark_cas(&SetGlobalBookmarkInput {
            project_id: missing_project.clone(),
            name: "main".to_string(),
            commit_id: c1_id.clone(),
            cas: GlobalBookmarkCasExpectation::default(),
            create_policy: None,
            expected_is_default: None,
            description: None,
            updated_by: "alice".to_string(),
            updated_at_ms: 1000,
            reason: "init".to_string(),
        })
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::ObjectNotFound { .. }), "{err:?}");

    let err = meta
        .set_global_bookmark_cas(&SetGlobalBookmarkInput {
            project_id: project_id.clone(),
            name: "main".to_string(),
            commit_id: missing_commit_id,
            cas: GlobalBookmarkCasExpectation::default(),
            create_policy: None,
            expected_is_default: None,
            description: None,
            updated_by: "alice".to_string(),
            updated_at_ms: 1000,
            reason: "missing commit".to_string(),
        })
        .await
        .unwrap_err();
    assert!(
        matches!(err, StoreError::MissingDependency { .. }),
        "{err:?}"
    );

    // `expected_is_default: Some(false)` conflicts when targeting the effective default ("main").
    let err = meta
        .set_global_bookmark_cas(&SetGlobalBookmarkInput {
            project_id: project_id.clone(),
            name: "main".to_string(),
            commit_id: c1_id.clone(),
            cas: GlobalBookmarkCasExpectation {
                expected_version: Some(0),
                expected_commit_id: Some(Vec::new()),
            },
            create_policy: None,
            expected_is_default: Some(false),
            description: None,
            updated_by: "alice".to_string(),
            updated_at_ms: 1000,
            reason: "wrong expected_is_default".to_string(),
        })
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::CasConflict(_)), "{err:?}");

    // Create default bookmark "main" with expected_version = Some(0) and `create_policy: None`:
    // backend must atomically resolve `mainline_defaults()` and report `is_default = true`.
    let created = meta
        .set_global_bookmark_cas(&SetGlobalBookmarkInput {
            project_id: project_id.clone(),
            name: "main".to_string(),
            commit_id: c1_id.clone(),
            cas: GlobalBookmarkCasExpectation {
                expected_version: Some(0),
                expected_commit_id: Some(Vec::new()),
            },
            create_policy: None,
            expected_is_default: Some(true),
            description: Some("primary branch".to_string()),
            updated_by: "alice".to_string(),
            updated_at_ms: 1001,
            reason: "bootstrap main".to_string(),
        })
        .await
        .unwrap();
    assert!(created.changed);
    assert!(created.is_default);
    assert_eq!(created.bookmark.version, 1);
    assert_eq!(created.bookmark.commit_id, c1_id);
    assert_eq!(created.bookmark.description, "primary branch");
    assert_eq!(created.bookmark.updated_by, "alice");
    assert_eq!(
        created.bookmark.policy,
        GlobalBookmarkPolicy::mainline_defaults()
    );
    assert_eq!(
        meta.get_project_default_bookmark_record(&project_id)
            .await
            .unwrap(),
        ("main".to_string(), Some(created.bookmark.clone()))
    );

    // Idempotent no-op: same commit_id and no description change returns changed=false without
    // bumping version or adding history, while still reporting `is_default` and enforcing
    // `expected_is_default`.
    let noop_mismatch = meta
        .set_global_bookmark_cas(&SetGlobalBookmarkInput {
            project_id: project_id.clone(),
            name: "main".to_string(),
            commit_id: c1_id.clone(),
            cas: GlobalBookmarkCasExpectation {
                expected_version: Some(1),
                expected_commit_id: Some(c1_id.clone()),
            },
            create_policy: None,
            expected_is_default: Some(false),
            description: None,
            updated_by: "bob".to_string(),
            updated_at_ms: 1002,
            reason: "noop mismatch".to_string(),
        })
        .await
        .unwrap_err();
    assert!(
        matches!(noop_mismatch, StoreError::CasConflict(_)),
        "{noop_mismatch:?}"
    );

    let noop = meta
        .set_global_bookmark_cas(&SetGlobalBookmarkInput {
            project_id: project_id.clone(),
            name: "main".to_string(),
            commit_id: c1_id.clone(),
            cas: GlobalBookmarkCasExpectation {
                expected_version: Some(1),
                expected_commit_id: Some(c1_id.clone()),
            },
            create_policy: None,
            expected_is_default: Some(true),
            description: None,
            updated_by: "bob".to_string(),
            updated_at_ms: 1002,
            reason: "idempotent retry".to_string(),
        })
        .await
        .unwrap();
    assert!(!noop.changed);
    assert!(noop.is_default);
    assert_eq!(noop.bookmark.version, 1);
    assert_eq!(noop.bookmark.updated_by, "alice");
    let hist = meta
        .list_global_bookmark_history(&project_id, "main", None, 10)
        .await
        .unwrap();
    assert_eq!(hist.len(), 1);
    assert_eq!(hist[0].version, 1);
    assert_eq!(hist[0].event_kind, GlobalBookmarkEventKind::Create);

    // CAS conflict on wrong version or wrong commit_id.
    let err = meta
        .set_global_bookmark_cas(&SetGlobalBookmarkInput {
            project_id: project_id.clone(),
            name: "main".to_string(),
            commit_id: c2_id.clone(),
            cas: GlobalBookmarkCasExpectation {
                expected_version: Some(99),
                expected_commit_id: None,
            },
            create_policy: None,
            expected_is_default: None,
            description: None,
            updated_by: "bob".to_string(),
            updated_at_ms: 1003,
            reason: "stale version".to_string(),
        })
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::CasConflict(_)), "{err:?}");

    let err = meta
        .set_global_bookmark_cas(&SetGlobalBookmarkInput {
            project_id: project_id.clone(),
            name: "main".to_string(),
            commit_id: c2_id.clone(),
            cas: GlobalBookmarkCasExpectation {
                expected_version: None,
                expected_commit_id: Some(c3_id.clone()),
            },
            create_policy: None,
            expected_is_default: None,
            description: None,
            updated_by: "bob".to_string(),
            updated_at_ms: 1003,
            reason: "stale commit".to_string(),
        })
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::CasConflict(_)), "{err:?}");

    // Advance main to c2.
    let updated = meta
        .set_global_bookmark_cas(&SetGlobalBookmarkInput {
            project_id: project_id.clone(),
            name: "main".to_string(),
            commit_id: c2_id.clone(),
            cas: GlobalBookmarkCasExpectation {
                expected_version: Some(1),
                expected_commit_id: Some(c1_id.clone()),
            },
            create_policy: None,
            expected_is_default: None,
            description: None,
            updated_by: "bob".to_string(),
            updated_at_ms: 1004,
            reason: "land c2".to_string(),
        })
        .await
        .unwrap();
    assert!(updated.changed);
    assert!(updated.is_default);
    assert_eq!(updated.bookmark.version, 2);
    assert_eq!(updated.bookmark.commit_id, c2_id);
    assert_eq!(updated.bookmark.description, "primary branch");

    // Deleting the effective default bookmark is always refused (even after relaxing policy).
    let relaxed = meta
        .update_global_bookmark_policy_cas(&UpdateGlobalBookmarkPolicyInput {
            project_id: project_id.clone(),
            name: "main".to_string(),
            policy: GlobalBookmarkPolicy::default(),
            description: Some("relaxed".to_string()),
            expected_version: Some(2),
            updated_by: "admin".to_string(),
            updated_at_ms: 1005,
            reason: "relax for test".to_string(),
        })
        .await
        .unwrap();
    assert_eq!(relaxed.version, 3);
    assert!(!relaxed.policy.disallow_delete);

    let del_default_err = meta
        .delete_global_bookmark_cas(&DeleteGlobalBookmarkInput {
            project_id: project_id.clone(),
            name: "main".to_string(),
            cas: GlobalBookmarkCasExpectation::default(),
            updated_by: "admin".to_string(),
            updated_at_ms: 1006,
            reason: "try delete default".to_string(),
        })
        .await
        .unwrap_err();
    assert!(
        matches!(del_default_err, StoreError::FailedPrecondition(_)),
        "{del_default_err:?}"
    );

    // Switch default bookmark to "trunk" (not yet created) with CAS check.
    let wrong_expected = meta
        .set_project_default_bookmark(&project_id, "trunk", Some("other"), false, "admin", 1007)
        .await
        .unwrap_err();
    assert!(
        matches!(wrong_expected, StoreError::CasConflict(_)),
        "{wrong_expected:?}"
    );

    let (prev, current_bm) = meta
        .set_project_default_bookmark(&project_id, "trunk", Some("main"), true, "admin", 1008)
        .await
        .unwrap();
    assert_eq!(prev, "main");
    assert_eq!(current_bm, None);
    assert_eq!(
        meta.get_project_default_bookmark(&project_id)
            .await
            .unwrap()
            .as_deref(),
        Some("trunk")
    );
    assert_eq!(
        meta.get_project_default_bookmark_record(&project_id)
            .await
            .unwrap(),
        ("trunk".to_string(), None)
    );

    // Create a non-default bookmark "release/v1" with `create_policy: None` (resolves to
    // `GlobalBookmarkPolicy::default()` and `is_default = false`), verify `expected_is_default:
    // Some(true)` conflicts on non-default, then switch default to it with
    // apply_mainline_policy=true to verify atomic policy hardening + history entry.
    let non_default_mismatch = meta
        .set_global_bookmark_cas(&SetGlobalBookmarkInput {
            project_id: project_id.clone(),
            name: "release/v1".to_string(),
            commit_id: c1_id.clone(),
            cas: GlobalBookmarkCasExpectation {
                expected_version: Some(0),
                expected_commit_id: None,
            },
            create_policy: None,
            expected_is_default: Some(true),
            description: Some("rel".to_string()),
            updated_by: "alice".to_string(),
            updated_at_ms: 1009,
            reason: "expected default mismatch".to_string(),
        })
        .await
        .unwrap_err();
    assert!(
        matches!(non_default_mismatch, StoreError::CasConflict(_)),
        "{non_default_mismatch:?}"
    );

    let rel = meta
        .set_global_bookmark_cas(&SetGlobalBookmarkInput {
            project_id: project_id.clone(),
            name: "release/v1".to_string(),
            commit_id: c1_id.clone(),
            cas: GlobalBookmarkCasExpectation {
                expected_version: Some(0),
                expected_commit_id: None,
            },
            create_policy: None,
            expected_is_default: Some(false),
            description: Some("rel".to_string()),
            updated_by: "alice".to_string(),
            updated_at_ms: 1009,
            reason: "create release".to_string(),
        })
        .await
        .unwrap();
    assert!(!rel.is_default);
    assert_eq!(rel.bookmark.version, 1);
    assert_eq!(rel.bookmark.policy, GlobalBookmarkPolicy::default());

    let (prev2, hardened_bm) = meta
        .set_project_default_bookmark(
            &project_id,
            "release/v1",
            Some("trunk"),
            true,
            "admin",
            1010,
        )
        .await
        .unwrap();
    assert_eq!(prev2, "trunk");
    let hardened = hardened_bm.expect("existing bookmark must be returned");
    assert_eq!(hardened.version, 2);
    assert!(hardened.policy.fast_forward_only);
    assert!(hardened.policy.disallow_delete);
    assert!(hardened.policy.reject_conflicted_commits);
    assert_eq!(
        meta.get_project_default_bookmark_record(&project_id)
            .await
            .unwrap(),
        ("release/v1".to_string(), Some(hardened.clone()))
    );
    let rel_hist = meta
        .list_global_bookmark_history(&project_id, "release/v1", None, 10)
        .await
        .unwrap();
    assert_eq!(rel_hist.len(), 2);
    assert_eq!(rel_hist[0].version, 2);
    assert_eq!(
        rel_hist[0].event_kind,
        GlobalBookmarkEventKind::PolicyUpdate
    );

    // Non-default bookmark with explicit `disallow_delete=true` refuses deletion.
    let protected = meta
        .set_global_bookmark_cas(&SetGlobalBookmarkInput {
            project_id: project_id.clone(),
            name: "protected".to_string(),
            commit_id: c1_id.clone(),
            cas: GlobalBookmarkCasExpectation::default(),
            create_policy: Some(GlobalBookmarkPolicy {
                disallow_delete: true,
                ..Default::default()
            }),
            expected_is_default: Some(false),
            description: None,
            updated_by: "alice".to_string(),
            updated_at_ms: 1011,
            reason: "create protected".to_string(),
        })
        .await
        .unwrap();
    assert!(!protected.is_default);
    assert_eq!(protected.bookmark.version, 1);
    let err = meta
        .delete_global_bookmark_cas(&DeleteGlobalBookmarkInput {
            project_id: project_id.clone(),
            name: "protected".to_string(),
            cas: GlobalBookmarkCasExpectation::default(),
            updated_by: "alice".to_string(),
            updated_at_ms: 1012,
            reason: "attempt delete".to_string(),
        })
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::FailedPrecondition(_)), "{err:?}");

    // Delete "main" (now non-default and disallow_delete=false), verify tombstone, idempotent
    // re-delete, and delete-and-recreate strictly monotonic versions + unique UUIDv4 entry_ids.
    let stale_del = meta
        .delete_global_bookmark_cas(&DeleteGlobalBookmarkInput {
            project_id: project_id.clone(),
            name: "main".to_string(),
            cas: GlobalBookmarkCasExpectation {
                expected_version: Some(99),
                expected_commit_id: None,
            },
            updated_by: "admin".to_string(),
            updated_at_ms: 1013,
            reason: "bad cas".to_string(),
        })
        .await
        .unwrap_err();
    assert!(
        matches!(stale_del, StoreError::CasConflict(_)),
        "{stale_del:?}"
    );

    let tombstone = meta
        .delete_global_bookmark_cas(&DeleteGlobalBookmarkInput {
            project_id: project_id.clone(),
            name: "main".to_string(),
            cas: GlobalBookmarkCasExpectation {
                expected_version: Some(3),
                expected_commit_id: Some(c2_id.clone()),
            },
            updated_by: "admin".to_string(),
            updated_at_ms: 1014,
            reason: "delete main".to_string(),
        })
        .await
        .unwrap();
    assert_eq!(tombstone, Some(4));
    assert_eq!(
        meta.get_global_bookmark(&project_id, "main").await.unwrap(),
        None
    );

    // Deleting again with no CAS is an idempotent no-op.
    assert_eq!(
        meta.delete_global_bookmark_cas(&DeleteGlobalBookmarkInput {
            project_id: project_id.clone(),
            name: "main".to_string(),
            cas: GlobalBookmarkCasExpectation::default(),
            updated_by: "admin".to_string(),
            updated_at_ms: 1015,
            reason: "delete again".to_string(),
        })
        .await
        .unwrap(),
        None
    );

    // Recreate "main" with expected_version=Some(0): version MUST advance to 5 (monotonic).
    let recreated = meta
        .set_global_bookmark_cas(&SetGlobalBookmarkInput {
            project_id: project_id.clone(),
            name: "main".to_string(),
            commit_id: c3_id.clone(),
            cas: GlobalBookmarkCasExpectation {
                expected_version: Some(0),
                expected_commit_id: Some(Vec::new()),
            },
            create_policy: Some(GlobalBookmarkPolicy::mainline_defaults()),
            expected_is_default: Some(false),
            description: Some("recreated".to_string()),
            updated_by: "carol".to_string(),
            updated_at_ms: 1016,
            reason: "recreate main".to_string(),
        })
        .await
        .unwrap();
    assert!(recreated.changed);
    assert!(!recreated.is_default);
    assert_eq!(recreated.bookmark.version, 5);
    assert_eq!(recreated.bookmark.commit_id, c3_id);

    // History reverse pagination: versions [5, 4, 3, 2, 1], all unique UUIDv4 entry_ids.
    let page1 = meta
        .list_global_bookmark_history(&project_id, "main", None, 2)
        .await
        .unwrap();
    assert_eq!(
        page1.iter().map(|e| e.version).collect::<Vec<_>>(),
        vec![5, 4]
    );
    assert_eq!(page1[0].event_kind, GlobalBookmarkEventKind::Create);
    assert_eq!(page1[1].event_kind, GlobalBookmarkEventKind::Delete);
    assert_eq!(page1[1].old_commit_id.as_deref(), Some(c2_id.as_slice()));
    assert_eq!(page1[1].new_commit_id, None);

    let page2 = meta
        .list_global_bookmark_history(&project_id, "main", Some(4), 2)
        .await
        .unwrap();
    assert_eq!(
        page2.iter().map(|e| e.version).collect::<Vec<_>>(),
        vec![3, 2]
    );
    let page3 = meta
        .list_global_bookmark_history(&project_id, "main", Some(2), 2)
        .await
        .unwrap();
    assert_eq!(page3.iter().map(|e| e.version).collect::<Vec<_>>(), vec![1]);

    let all_ids: HashSet<[u8; 16]> = page1
        .iter()
        .chain(page2.iter())
        .chain(page3.iter())
        .map(|e| e.entry_id)
        .collect();
    assert_eq!(
        all_ids.len(),
        5,
        "every history row must have a unique UUIDv4"
    );

    // Prefix filtering and UTF-8 byte-order (`COLLATE "C"`) keyset pagination, including
    // uppercase vs lowercase and punctuation (`"Zeta" < "a-b" < "a_b" < "alpha"`).
    for extra in [
        "release/v2",
        "release/v3",
        "alpha",
        "zeta",
        "Zeta",
        "a-b",
        "a_b",
    ] {
        meta.set_global_bookmark_cas(&SetGlobalBookmarkInput {
            project_id: project_id.clone(),
            name: extra.to_string(),
            commit_id: c1_id.clone(),
            cas: GlobalBookmarkCasExpectation::default(),
            create_policy: None,
            expected_is_default: None,
            description: None,
            updated_by: "alice".to_string(),
            updated_at_ms: 1020,
            reason: "seed".to_string(),
        })
        .await
        .unwrap();
    }
    let rel_p1 = meta
        .list_global_bookmarks(&project_id, Some("release/"), None, 2)
        .await
        .unwrap();
    assert_eq!(
        rel_p1.iter().map(|b| b.name.as_str()).collect::<Vec<_>>(),
        vec!["release/v1", "release/v2"]
    );
    let rel_p2 = meta
        .list_global_bookmarks(&project_id, Some("release/"), Some("release/v2"), 2)
        .await
        .unwrap();
    assert_eq!(
        rel_p2.iter().map(|b| b.name.as_str()).collect::<Vec<_>>(),
        vec!["release/v3"]
    );
    let case_boundary_page = meta
        .list_global_bookmarks(&project_id, None, Some("Zeta"), 3)
        .await
        .unwrap();
    assert_eq!(
        case_boundary_page
            .iter()
            .map(|b| b.name.as_str())
            .collect::<Vec<_>>(),
        vec!["a-b", "a_b", "alpha"]
    );
    let all_bms = meta
        .list_global_bookmarks(&project_id, None, None, 100)
        .await
        .unwrap();
    assert_eq!(
        all_bms.iter().map(|b| b.name.as_str()).collect::<Vec<_>>(),
        vec![
            "Zeta",
            "a-b",
            "a_b",
            "alpha",
            "main",
            "protected",
            "release/v1",
            "release/v2",
            "release/v3",
            "zeta",
        ]
    );

    // Invalid bookmark names (empty, overlength, bare `@`, ref syntax violations) and invalid
    // commit IDs (empty, wrong length, virtual root) are rejected fast with InvalidArgument
    // without mutating stored state.
    let prev_default = meta
        .get_project_default_bookmark(&project_id)
        .await
        .unwrap();
    let overlong_name = "a".repeat(MAX_GLOBAL_BOOKMARK_NAME_BYTES + 1);
    for invalid_name in [
        "",
        overlong_name.as_str(),
        "@",
        "/leading",
        "trailing/",
        "trailing.",
        "a..b",
        "a//b",
        "foo@{0}",
        "bad name",
        "bad\x01ctrl",
        "bad~ref",
        "bad^ref",
        "bad:ref",
        "bad?ref",
        "bad*ref",
        "bad[ref",
        "bad\\ref",
        ".hidden",
        "a/.hidden",
        "foo.lock",
        "a/foo.lock",
    ] {
        assert!(
            matches!(
                meta.set_project_default_bookmark(
                    &project_id,
                    invalid_name,
                    None,
                    true,
                    "admin",
                    1030,
                )
                .await,
                Err(StoreError::InvalidArgument(_))
            ),
            "expected InvalidArgument for default_bookmark {invalid_name:?}"
        );
        assert!(
            matches!(
                meta.set_global_bookmark_cas(&SetGlobalBookmarkInput {
                    project_id: project_id.clone(),
                    name: invalid_name.to_string(),
                    commit_id: c1_id.clone(),
                    cas: GlobalBookmarkCasExpectation::default(),
                    create_policy: None,
                    expected_is_default: None,
                    description: None,
                    updated_by: "alice".to_string(),
                    updated_at_ms: 1031,
                    reason: "invalid name".to_string(),
                })
                .await,
                Err(StoreError::InvalidArgument(_))
            ),
            "expected InvalidArgument for bookmark name {invalid_name:?}"
        );
    }
    assert!(matches!(
        meta.set_project_default_bookmark(&project_id, "main", Some(""), false, "admin", 1030)
            .await,
        Err(StoreError::InvalidArgument(_))
    ));
    assert_eq!(
        meta.get_project_default_bookmark(&project_id)
            .await
            .unwrap(),
        prev_default
    );
    for invalid_commit_id in [
        Vec::new(),
        vec![0x11; jj_server_common::COMMIT_ID_LENGTH - 1],
        vec![0x11; jj_server_common::COMMIT_ID_LENGTH + 1],
        root_id.clone(),
    ] {
        assert!(
            matches!(
                meta.set_global_bookmark_cas(&SetGlobalBookmarkInput {
                    project_id: project_id.clone(),
                    name: "invalid-target".to_string(),
                    commit_id: invalid_commit_id.clone(),
                    cas: GlobalBookmarkCasExpectation::default(),
                    create_policy: None,
                    expected_is_default: None,
                    description: None,
                    updated_by: "alice".to_string(),
                    updated_at_ms: 1031,
                    reason: "invalid commit_id".to_string(),
                })
                .await,
                Err(StoreError::InvalidArgument(_))
            ),
            "expected InvalidArgument for commit_id len={}",
            invalid_commit_id.len()
        );
    }
    assert!(matches!(
        meta.update_global_bookmark_policy_cas(&UpdateGlobalBookmarkPolicyInput {
            project_id: project_id.clone(),
            name: String::new(),
            policy: GlobalBookmarkPolicy::default(),
            description: None,
            expected_version: None,
            updated_by: "alice".to_string(),
            updated_at_ms: 1031,
            reason: "empty name".to_string(),
        })
        .await,
        Err(StoreError::InvalidArgument(_))
    ));
    assert!(matches!(
        meta.delete_global_bookmark_cas(&DeleteGlobalBookmarkInput {
            project_id: project_id.clone(),
            name: String::new(),
            cas: GlobalBookmarkCasExpectation::default(),
            updated_by: "alice".to_string(),
            updated_at_ms: 1031,
            reason: "empty name".to_string(),
        })
        .await,
        Err(StoreError::InvalidArgument(_))
    ));

    // Reject invalid CAS expectations (bad `expected_commit_id` length, virtual root, or
    // contradictory `expected_version`/`expected_commit_id` pairs) upfront with InvalidArgument.
    for invalid_cas in [
        GlobalBookmarkCasExpectation {
            expected_version: None,
            expected_commit_id: Some(vec![0x11; jj_server_common::COMMIT_ID_LENGTH - 1]),
        },
        GlobalBookmarkCasExpectation {
            expected_version: None,
            expected_commit_id: Some(vec![0x11; jj_server_common::COMMIT_ID_LENGTH + 1]),
        },
        GlobalBookmarkCasExpectation {
            expected_version: None,
            expected_commit_id: Some(root_id.clone()),
        },
        GlobalBookmarkCasExpectation {
            expected_version: Some(0),
            expected_commit_id: Some(c1_id.clone()),
        },
        GlobalBookmarkCasExpectation {
            expected_version: Some(1),
            expected_commit_id: Some(Vec::new()),
        },
    ] {
        assert!(
            matches!(
                meta.set_global_bookmark_cas(&SetGlobalBookmarkInput {
                    project_id: project_id.clone(),
                    name: "main".to_string(),
                    commit_id: c1_id.clone(),
                    cas: invalid_cas.clone(),
                    create_policy: None,
                    expected_is_default: None,
                    description: None,
                    updated_by: "alice".to_string(),
                    updated_at_ms: 1031,
                    reason: "invalid cas".to_string(),
                })
                .await,
                Err(StoreError::InvalidArgument(_))
            ),
            "expected InvalidArgument for set_global_bookmark_cas with {invalid_cas:?}"
        );
        assert!(
            matches!(
                meta.delete_global_bookmark_cas(&DeleteGlobalBookmarkInput {
                    project_id: project_id.clone(),
                    name: "main".to_string(),
                    cas: invalid_cas.clone(),
                    updated_by: "alice".to_string(),
                    updated_at_ms: 1031,
                    reason: "invalid cas".to_string(),
                })
                .await,
                Err(StoreError::InvalidArgument(_))
            ),
            "expected InvalidArgument for delete_global_bookmark_cas with {invalid_cas:?}"
        );
    }

    // Cross-project commit isolation: a commit persisted only in another project must fail
    // with MissingDependency when targeted from `project_id`.
    let other_project = format!("bm-contract-other-{suffix}");
    meta.register_project(&other_project, Some("Other Bookmark Project"))
        .await
        .unwrap();
    let other_only_commit = vec![0x77; jj_server_common::COMMIT_ID_LENGTH];
    meta.put_commit(
        &other_project,
        &other_only_commit,
        &dummy_commit(root_id.clone(), "other-only"),
        1,
    )
    .await
    .unwrap();
    let cross_proj_err = meta
        .set_global_bookmark_cas(&SetGlobalBookmarkInput {
            project_id: project_id.clone(),
            name: "cross-proj".to_string(),
            commit_id: other_only_commit.clone(),
            cas: GlobalBookmarkCasExpectation::default(),
            create_policy: None,
            expected_is_default: None,
            description: None,
            updated_by: "alice".to_string(),
            updated_at_ms: 1032,
            reason: "cross project commit".to_string(),
        })
        .await
        .unwrap_err();
    assert!(
        matches!(
            cross_proj_err,
            StoreError::MissingDependency {
                parent_kind: "global_bookmark",
                missing_kind: "commit",
                ..
            }
        ),
        "{cross_proj_err:?}"
    );

    // Description-only update (same commit_id, new description) bumps version and appends an
    // Update history entry, and accepts full-length (339-char) Kubernetes ServiceAccount subjects.
    let long_sa_subject = format!(
        "system:serviceaccount:{}:{}",
        "n".repeat(63),
        "s".repeat(253)
    );
    let desc_v1 = meta
        .set_global_bookmark_cas(&SetGlobalBookmarkInput {
            project_id: project_id.clone(),
            name: "desc-only".to_string(),
            commit_id: c1_id.clone(),
            cas: GlobalBookmarkCasExpectation {
                expected_version: Some(0),
                expected_commit_id: None,
            },
            create_policy: None,
            expected_is_default: None,
            description: Some("initial description".to_string()),
            updated_by: long_sa_subject.clone(),
            updated_at_ms: 1033,
            reason: "create desc-only".to_string(),
        })
        .await
        .unwrap();
    assert!(desc_v1.changed);
    assert_eq!(desc_v1.bookmark.version, 1);
    assert_eq!(desc_v1.bookmark.updated_by, long_sa_subject);

    let desc_v2 = meta
        .set_global_bookmark_cas(&SetGlobalBookmarkInput {
            project_id: project_id.clone(),
            name: "desc-only".to_string(),
            commit_id: c1_id.clone(),
            cas: GlobalBookmarkCasExpectation {
                expected_version: Some(1),
                expected_commit_id: Some(c1_id.clone()),
            },
            create_policy: None,
            expected_is_default: None,
            description: Some("updated description".to_string()),
            updated_by: long_sa_subject.clone(),
            updated_at_ms: 1034,
            reason: "description only update".to_string(),
        })
        .await
        .unwrap();
    assert!(desc_v2.changed);
    assert_eq!(desc_v2.bookmark.version, 2);
    assert_eq!(desc_v2.bookmark.commit_id, c1_id);
    assert_eq!(desc_v2.bookmark.description, "updated description");
    let desc_hist = meta
        .list_global_bookmark_history(&project_id, "desc-only", None, 10)
        .await
        .unwrap();
    assert_eq!(desc_hist.len(), 2);
    assert_eq!(desc_hist[0].version, 2);
    assert_eq!(desc_hist[0].event_kind, GlobalBookmarkEventKind::Update);
    assert_eq!(
        desc_hist[0].old_commit_id.as_deref(),
        Some(c1_id.as_slice())
    );
    assert_eq!(
        desc_hist[0].new_commit_id.as_deref(),
        Some(c1_id.as_slice())
    );
    assert_eq!(desc_hist[0].updated_by, long_sa_subject);

    // `update_global_bookmark_policy_cas` returns ObjectNotFound for missing project or
    // bookmark and CasConflict on version mismatch without mutating stored state.
    assert!(matches!(
        meta.update_global_bookmark_policy_cas(&UpdateGlobalBookmarkPolicyInput {
            project_id: missing_project.clone(),
            name: "desc-only".to_string(),
            policy: GlobalBookmarkPolicy::mainline_defaults(),
            description: None,
            expected_version: None,
            updated_by: "admin".to_string(),
            updated_at_ms: 1035,
            reason: "missing project".to_string(),
        })
        .await,
        Err(StoreError::ObjectNotFound { .. })
    ));
    assert!(matches!(
        meta.update_global_bookmark_policy_cas(&UpdateGlobalBookmarkPolicyInput {
            project_id: project_id.clone(),
            name: "does-not-exist".to_string(),
            policy: GlobalBookmarkPolicy::mainline_defaults(),
            description: None,
            expected_version: None,
            updated_by: "admin".to_string(),
            updated_at_ms: 1035,
            reason: "missing bookmark".to_string(),
        })
        .await,
        Err(StoreError::ObjectNotFound { .. })
    ));
    assert!(matches!(
        meta.update_global_bookmark_policy_cas(&UpdateGlobalBookmarkPolicyInput {
            project_id: project_id.clone(),
            name: "desc-only".to_string(),
            policy: GlobalBookmarkPolicy::mainline_defaults(),
            description: Some("should not apply".to_string()),
            expected_version: Some(99),
            updated_by: "admin".to_string(),
            updated_at_ms: 1035,
            reason: "cas mismatch".to_string(),
        })
        .await,
        Err(StoreError::CasConflict(_))
    ));
    let desc_after_mismatch = meta
        .get_global_bookmark(&project_id, "desc-only")
        .await
        .unwrap()
        .expect("desc-only must remain intact");
    assert_eq!(desc_after_mismatch.version, 2);
    assert_eq!(desc_after_mismatch.policy, GlobalBookmarkPolicy::default());
    assert_eq!(desc_after_mismatch.description, "updated description");

    // `set_project_default_bookmark(..., apply_mainline_policy = true)` preserves
    // `require_linear_history = true` when hardening and is an idempotent no-op (no version
    // bump or extra history entry) once already hardened.
    let linear_initial = meta
        .set_global_bookmark_cas(&SetGlobalBookmarkInput {
            project_id: other_project.clone(),
            name: "linear-trunk".to_string(),
            commit_id: other_only_commit.clone(),
            cas: GlobalBookmarkCasExpectation {
                expected_version: Some(0),
                expected_commit_id: None,
            },
            create_policy: Some(GlobalBookmarkPolicy {
                require_linear_history: true,
                ..Default::default()
            }),
            expected_is_default: Some(false),
            description: Some("linear".to_string()),
            updated_by: "admin".to_string(),
            updated_at_ms: 1036,
            reason: "create linear-trunk".to_string(),
        })
        .await
        .unwrap();
    assert_eq!(linear_initial.bookmark.version, 1);

    let (prev_other, hardened_linear) = meta
        .set_project_default_bookmark(
            &other_project,
            "linear-trunk",
            Some("main"),
            true,
            "admin",
            1037,
        )
        .await
        .unwrap();
    assert_eq!(prev_other, "main");
    let hardened_linear = hardened_linear.expect("linear-trunk must be returned");
    assert_eq!(hardened_linear.version, 2);
    assert_eq!(
        hardened_linear.policy,
        GlobalBookmarkPolicy {
            fast_forward_only: true,
            disallow_delete: true,
            reject_conflicted_commits: true,
            require_linear_history: true,
        }
    );

    let (prev_repeat, repeat_linear) = meta
        .set_project_default_bookmark(
            &other_project,
            "linear-trunk",
            Some("linear-trunk"),
            true,
            "admin2",
            1038,
        )
        .await
        .unwrap();
    assert_eq!(prev_repeat, "linear-trunk");
    let repeat_linear = repeat_linear.expect("already-hardened linear-trunk must be returned");
    assert_eq!(repeat_linear.version, 2);
    assert!(repeat_linear.policy.require_linear_history);
    assert_eq!(repeat_linear.updated_by, "admin");
    let linear_hist = meta
        .list_global_bookmark_history(&other_project, "linear-trunk", None, 10)
        .await
        .unwrap();
    assert_eq!(linear_hist.len(), 2);

    // `before_version > i64::MAX` returns OutOfRange uniformly across all backends.
    let overflow_before = (i64::MAX as u64) + 1;
    assert!(matches!(
        meta.list_global_bookmark_history(&project_id, "main", Some(overflow_before), 10)
            .await,
        Err(StoreError::OutOfRange(_))
    ));

    // Concurrent CAS create race (`expected_version = Some(0)`) and update race
    // (`expected_version = Some(1)`): exactly one racer wins each round and the rest observe
    // `CasConflict`.
    const RACERS: usize = 8;
    let create_barrier = Arc::new(Barrier::new(RACERS));
    let create_results = join_all((0..RACERS).map(|idx| {
        let barrier = Arc::clone(&create_barrier);
        let project_id = project_id.clone();
        let commit_id = if idx % 2 == 0 {
            c1_id.clone()
        } else {
            c2_id.clone()
        };
        async move {
            barrier.wait().await;
            meta.set_global_bookmark_cas(&SetGlobalBookmarkInput {
                project_id,
                name: "race-cas".to_string(),
                commit_id,
                cas: GlobalBookmarkCasExpectation {
                    expected_version: Some(0),
                    expected_commit_id: None,
                },
                create_policy: None,
                expected_is_default: None,
                description: Some(format!("creator-{idx}")),
                updated_by: format!("racer-{idx}"),
                updated_at_ms: 2000 + idx as i64,
                reason: format!("create race {idx}"),
            })
            .await
        }
    }))
    .await;
    let mut create_winners = 0usize;
    let mut create_conflicts = 0usize;
    for res in create_results {
        match res {
            Ok(outcome) => {
                assert!(outcome.changed);
                assert_eq!(outcome.bookmark.version, 1);
                create_winners += 1;
            }
            Err(StoreError::CasConflict(_)) => create_conflicts += 1,
            Err(other) => panic!("unexpected create race error: {other:?}"),
        }
    }
    assert_eq!(create_winners, 1);
    assert_eq!(create_conflicts, RACERS - 1);

    let update_barrier = Arc::new(Barrier::new(RACERS));
    let update_results = join_all((0..RACERS).map(|idx| {
        let barrier = Arc::clone(&update_barrier);
        let project_id = project_id.clone();
        let commit_id = c3_id.clone();
        async move {
            barrier.wait().await;
            meta.set_global_bookmark_cas(&SetGlobalBookmarkInput {
                project_id,
                name: "race-cas".to_string(),
                commit_id,
                cas: GlobalBookmarkCasExpectation {
                    expected_version: Some(1),
                    expected_commit_id: None,
                },
                create_policy: None,
                expected_is_default: None,
                description: Some(format!("updater-{idx}")),
                updated_by: format!("racer-{idx}"),
                updated_at_ms: 2100 + idx as i64,
                reason: format!("update race {idx}"),
            })
            .await
        }
    }))
    .await;
    let mut update_winners = 0usize;
    let mut update_conflicts = 0usize;
    for res in update_results {
        match res {
            Ok(outcome) => {
                assert!(outcome.changed);
                assert_eq!(outcome.bookmark.version, 2);
                update_winners += 1;
            }
            Err(StoreError::CasConflict(_)) => update_conflicts += 1,
            Err(other) => panic!("unexpected update race error: {other:?}"),
        }
    }
    assert_eq!(update_winners, 1);
    assert_eq!(update_conflicts, RACERS - 1);

    let race_hist = meta
        .list_global_bookmark_history(&project_id, "race-cas", None, 10)
        .await
        .unwrap();
    assert_eq!(
        race_hist.iter().map(|e| e.version).collect::<Vec<_>>(),
        vec![2, 1]
    );

    // Unconstrained concurrent create race (`cas = GlobalBookmarkCasExpectation::default()`):
    // every task performs a distinct write (unique description), ALL tasks must succeed with
    // zero `CasConflict` errors, and the final version must equal the number of tasks.
    const UNCONSTRAINED_RACERS: usize = 6;
    let unconstrained_barrier = Arc::new(Barrier::new(UNCONSTRAINED_RACERS));
    let unconstrained_results = join_all((0..UNCONSTRAINED_RACERS).map(|idx| {
        let barrier = Arc::clone(&unconstrained_barrier);
        let project_id = project_id.clone();
        let commit_id = if idx % 2 == 0 {
            c1_id.clone()
        } else {
            c2_id.clone()
        };
        async move {
            barrier.wait().await;
            meta.set_global_bookmark_cas(&SetGlobalBookmarkInput {
                project_id,
                name: "race-unconstrained".to_string(),
                commit_id,
                cas: GlobalBookmarkCasExpectation::default(),
                create_policy: None,
                expected_is_default: None,
                description: Some(format!("unconstrained-{idx}")),
                updated_by: format!("writer-{idx}"),
                updated_at_ms: 2200 + idx as i64,
                reason: format!("unconstrained create {idx}"),
            })
            .await
        }
    }))
    .await;
    let mut seen_versions = HashSet::new();
    for res in unconstrained_results {
        let outcome =
            res.expect("unconstrained concurrent create must never fail with CasConflict");
        assert!(outcome.changed);
        assert!(
            seen_versions.insert(outcome.bookmark.version),
            "duplicate version {} returned in unconstrained create race",
            outcome.bookmark.version
        );
    }
    let expected_versions: HashSet<u64> = (1..=UNCONSTRAINED_RACERS as u64).collect();
    assert_eq!(seen_versions, expected_versions);
    let final_unconstrained = meta
        .get_global_bookmark(&project_id, "race-unconstrained")
        .await
        .unwrap()
        .expect("unconstrained bookmark must exist");
    assert_eq!(final_unconstrained.version, UNCONSTRAINED_RACERS as u64);
    let unconstrained_hist = meta
        .list_global_bookmark_history(&project_id, "race-unconstrained", None, 20)
        .await
        .unwrap();
    assert_eq!(unconstrained_hist.len(), UNCONSTRAINED_RACERS);
    assert_eq!(
        unconstrained_hist
            .last()
            .expect("create history entry")
            .event_kind,
        GlobalBookmarkEventKind::Create
    );
    assert!(
        unconstrained_hist[..UNCONSTRAINED_RACERS - 1]
            .iter()
            .all(|e| e.event_kind == GlobalBookmarkEventKind::Update)
    );

    // Concurrent `set_project_default_bookmark` racing against `delete_global_bookmark_cas`
    // and `set_global_bookmark_cas`: newly elected default bookmarks must never be deleted or
    // left created without mainline defaults.
    for round in 0..4usize {
        let bm_del = format!("race-def-del-{round}");
        meta.set_global_bookmark_cas(&SetGlobalBookmarkInput {
            project_id: other_project.clone(),
            name: bm_del.clone(),
            commit_id: other_only_commit.clone(),
            cas: GlobalBookmarkCasExpectation::default(),
            create_policy: Some(GlobalBookmarkPolicy::default()),
            expected_is_default: Some(false),
            description: None,
            updated_by: "seed".to_string(),
            updated_at_ms: 2300 + round as i64,
            reason: "seed del race".to_string(),
        })
        .await
        .unwrap();

        let del_barrier = Arc::new(Barrier::new(2));
        let (set_def_res, del_res) = tokio::join!(
            async {
                del_barrier.wait().await;
                meta.set_project_default_bookmark(
                    &other_project,
                    &bm_del,
                    None,
                    true,
                    "admin",
                    2310 + round as i64,
                )
                .await
            },
            async {
                del_barrier.wait().await;
                meta.delete_global_bookmark_cas(&DeleteGlobalBookmarkInput {
                    project_id: other_project.clone(),
                    name: bm_del.clone(),
                    cas: GlobalBookmarkCasExpectation::default(),
                    updated_by: "deleter".to_string(),
                    updated_at_ms: 2311 + round as i64,
                    reason: "race delete".to_string(),
                })
                .await
            }
        );
        let (_, elected_rec) = set_def_res.unwrap();
        let live_del = meta
            .get_global_bookmark(&other_project, &bm_del)
            .await
            .unwrap();
        match (elected_rec, del_res) {
            (None, Ok(Some(_))) => {
                assert!(live_del.is_none(), "deleted bookmark must remain absent");
            }
            (Some(rec), Err(StoreError::FailedPrecondition(_))) => {
                assert_eq!(rec.policy, GlobalBookmarkPolicy::mainline_defaults());
                let live = live_del.expect("newly elected default bookmark must not be deleted");
                assert_eq!(live.policy, GlobalBookmarkPolicy::mainline_defaults());
            }
            (elected, del) => panic!(
                "non-serializable default-vs-delete race on round {round}: elected={elected:?}, del={del:?}, live={live_del:?}"
            ),
        }

        let bm_set = format!("race-def-set-{round}");
        let set_barrier = Arc::new(Barrier::new(2));
        let (set_def_res, set_bm_res) = tokio::join!(
            async {
                set_barrier.wait().await;
                meta.set_project_default_bookmark(
                    &other_project,
                    &bm_set,
                    None,
                    true,
                    "admin",
                    2320 + round as i64,
                )
                .await
            },
            async {
                set_barrier.wait().await;
                meta.set_global_bookmark_cas(&SetGlobalBookmarkInput {
                    project_id: other_project.clone(),
                    name: bm_set.clone(),
                    commit_id: other_only_commit.clone(),
                    cas: GlobalBookmarkCasExpectation::default(),
                    create_policy: None,
                    expected_is_default: None,
                    description: Some("race create".to_string()),
                    updated_by: "creator".to_string(),
                    updated_at_ms: 2321 + round as i64,
                    reason: "race create".to_string(),
                })
                .await
            }
        );
        let (_, elected_rec) = set_def_res.unwrap();
        let set_out = set_bm_res.unwrap();
        let live_set = meta
            .get_global_bookmark(&other_project, &bm_set)
            .await
            .unwrap()
            .expect("created bookmark must exist");
        assert_eq!(
            live_set.policy,
            GlobalBookmarkPolicy::mainline_defaults(),
            "newly elected default bookmark must always end with mainline defaults"
        );
        if set_out.is_default {
            assert!(elected_rec.is_none());
            assert_eq!(
                set_out.bookmark.policy,
                GlobalBookmarkPolicy::mainline_defaults()
            );
        } else {
            let hardened =
                elected_rec.expect("set_project_default_bookmark must harden earlier create");
            assert_eq!(hardened.policy, GlobalBookmarkPolicy::mainline_defaults());
        }
    }
}

#[tokio::test]
async fn composite_store_rejects_empty_bookmark_and_default_bookmark_names() {
    let store = CompositeStore::in_memory();
    store
        .register_project("proj-empty-check", None)
        .await
        .unwrap();
    let c1_id = vec![0x11; jj_server_common::COMMIT_ID_LENGTH];

    assert!(matches!(
        store
            .set_project_default_bookmark("proj-empty-check", "", None, true, "admin", 1)
            .await,
        Err(StoreError::InvalidArgument(_))
    ));
    assert!(matches!(
        store
            .set_project_default_bookmark("proj-empty-check", "main", Some(""), false, "admin", 1)
            .await,
        Err(StoreError::InvalidArgument(_))
    ));
    assert_eq!(
        store
            .get_project_default_bookmark("proj-empty-check")
            .await
            .unwrap(),
        None
    );
    assert!(matches!(
        store
            .set_global_bookmark_cas(&SetGlobalBookmarkInput {
                project_id: "proj-empty-check".to_string(),
                name: String::new(),
                commit_id: c1_id.clone(),
                cas: GlobalBookmarkCasExpectation::default(),
                create_policy: None,
                expected_is_default: None,
                description: None,
                updated_by: "alice".to_string(),
                updated_at_ms: 1,
                reason: "empty".to_string(),
            })
            .await,
        Err(StoreError::InvalidArgument(_))
    ));
    assert!(matches!(
        store
            .set_global_bookmark_cas(&SetGlobalBookmarkInput {
                project_id: "proj-empty-check".to_string(),
                name: "main".to_string(),
                commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
                cas: GlobalBookmarkCasExpectation::default(),
                create_policy: None,
                expected_is_default: None,
                description: None,
                updated_by: "alice".to_string(),
                updated_at_ms: 1,
                reason: "root commit".to_string(),
            })
            .await,
        Err(StoreError::InvalidArgument(_))
    ));
    assert!(matches!(
        store
            .set_global_bookmark_cas(&SetGlobalBookmarkInput {
                project_id: "proj-empty-check".to_string(),
                name: "a..b".to_string(),
                commit_id: c1_id,
                cas: GlobalBookmarkCasExpectation::default(),
                create_policy: None,
                expected_is_default: None,
                description: None,
                updated_by: "alice".to_string(),
                updated_at_ms: 1,
                reason: "invalid ref".to_string(),
            })
            .await,
        Err(StoreError::InvalidArgument(_))
    ));
    assert!(matches!(
        store
            .update_global_bookmark_policy_cas(&UpdateGlobalBookmarkPolicyInput {
                project_id: "proj-empty-check".to_string(),
                name: String::new(),
                policy: GlobalBookmarkPolicy::default(),
                description: None,
                expected_version: None,
                updated_by: "alice".to_string(),
                updated_at_ms: 1,
                reason: "empty".to_string(),
            })
            .await,
        Err(StoreError::InvalidArgument(_))
    ));
    assert!(matches!(
        store
            .delete_global_bookmark_cas(&DeleteGlobalBookmarkInput {
                project_id: "proj-empty-check".to_string(),
                name: String::new(),
                cas: GlobalBookmarkCasExpectation::default(),
                updated_by: "alice".to_string(),
                updated_at_ms: 1,
                reason: "empty".to_string(),
            })
            .await,
        Err(StoreError::InvalidArgument(_))
    ));
    let valid_cid = vec![0x11; jj_server_common::COMMIT_ID_LENGTH];
    for bad_cas in [
        GlobalBookmarkCasExpectation {
            expected_version: None,
            expected_commit_id: Some(vec![0x11; 3]),
        },
        GlobalBookmarkCasExpectation {
            expected_version: Some(0),
            expected_commit_id: Some(valid_cid.clone()),
        },
        GlobalBookmarkCasExpectation {
            expected_version: Some(1),
            expected_commit_id: Some(Vec::new()),
        },
    ] {
        assert!(matches!(
            store
                .set_global_bookmark_cas(&SetGlobalBookmarkInput {
                    project_id: "proj-empty-check".to_string(),
                    name: "main".to_string(),
                    commit_id: valid_cid.clone(),
                    cas: bad_cas.clone(),
                    create_policy: None,
                    expected_is_default: None,
                    description: None,
                    updated_by: "alice".to_string(),
                    updated_at_ms: 1,
                    reason: "bad cas".to_string(),
                })
                .await,
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(matches!(
            store
                .delete_global_bookmark_cas(&DeleteGlobalBookmarkInput {
                    project_id: "proj-empty-check".to_string(),
                    name: "main".to_string(),
                    cas: bad_cas,
                    updated_by: "alice".to_string(),
                    updated_at_ms: 1,
                    reason: "bad cas".to_string(),
                })
                .await,
            Err(StoreError::InvalidArgument(_))
        ));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_global_bookmark_cas_race_allows_single_winner() {
    let dir = tempfile::tempdir().unwrap();
    let backends: Vec<Arc<dyn MetadataStore>> = vec![
        Arc::new(MemoryMetadataStore::new()),
        Arc::new(SqliteMetadataStore::open(&dir.path().join("cas_race.db")).unwrap()),
    ];

    for meta in backends {
        let project_id = format!("race-proj-{}", meta.backend_name());
        meta.register_project(&project_id, None).await.unwrap();
        let root_id = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
        let c1_id = vec![0x41; jj_server_common::COMMIT_ID_LENGTH];
        let c2_id = vec![0x42; jj_server_common::COMMIT_ID_LENGTH];
        meta.put_commit(&project_id, &c1_id, &dummy_commit(root_id, "c1"), 1)
            .await
            .unwrap();
        meta.put_commit(&project_id, &c2_id, &dummy_commit(c1_id.clone(), "c2"), 2)
            .await
            .unwrap();
        meta.set_global_bookmark_cas(&SetGlobalBookmarkInput {
            project_id: project_id.clone(),
            name: "main".to_string(),
            commit_id: c1_id,
            cas: GlobalBookmarkCasExpectation {
                expected_version: Some(0),
                expected_commit_id: None,
            },
            create_policy: None,
            expected_is_default: None,
            description: Some("v1".to_string()),
            updated_by: "seed".to_string(),
            updated_at_ms: 100,
            reason: "seed".to_string(),
        })
        .await
        .unwrap();

        const TASKS: usize = 12;
        let barrier = Arc::new(Barrier::new(TASKS));
        let mut handles = Vec::with_capacity(TASKS);
        for idx in 0..TASKS {
            let meta = Arc::clone(&meta);
            let barrier = Arc::clone(&barrier);
            let project_id = project_id.clone();
            let c2_id = c2_id.clone();
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                meta.set_global_bookmark_cas(&SetGlobalBookmarkInput {
                    project_id,
                    name: "main".to_string(),
                    commit_id: c2_id,
                    cas: GlobalBookmarkCasExpectation {
                        expected_version: Some(1),
                        expected_commit_id: None,
                    },
                    create_policy: None,
                    expected_is_default: None,
                    description: Some(format!("winner-{idx}")),
                    updated_by: format!("worker-{idx}"),
                    updated_at_ms: 200 + idx as i64,
                    reason: format!("race-{idx}"),
                })
                .await
            }));
        }

        let mut winners = 0usize;
        let mut conflicts = 0usize;
        for h in handles {
            match h.await.unwrap() {
                Ok(outcome) => {
                    assert!(outcome.changed);
                    assert_eq!(outcome.bookmark.version, 2);
                    winners += 1;
                }
                Err(StoreError::CasConflict(_)) => conflicts += 1,
                Err(other) => panic!(
                    "backend {} returned unexpected race error: {other:?}",
                    meta.backend_name()
                ),
            }
        }
        assert_eq!(winners, 1, "backend {}", meta.backend_name());
        assert_eq!(conflicts, TASKS - 1, "backend {}", meta.backend_name());
    }
}
