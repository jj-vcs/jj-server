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

//! Tests of the rule that limits which op heads an update may remove
//! (`CompositeStore::check_old_op_heads`), at rule level and through
//! `update_op_heads` / `publish_operation` on the in-memory and SQLite metadata backends.

use super::super::composite::MAX_OP_HEADS_ANCESTOR_WALK;
use super::super::*;

const REPO: &str = "repo-rule";

fn root() -> Vec<u8> {
    jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()
}

fn op_id(n: u32) -> Vec<u8> {
    let mut id = vec![0u8; 16];
    id[..4].copy_from_slice(&(n + 1).to_be_bytes());
    id
}

fn view_id(n: u8) -> Vec<u8> {
    vec![n; 16]
}

fn view() -> View {
    View {
        head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        wc_commit_ids: Default::default(),
        local_bookmarks: Default::default(),
        remote_bookmarks: Default::default(),
    }
}

fn op(parents: &[Vec<u8>], view_byte: u8) -> Operation {
    Operation {
        view_id: view_id(view_byte),
        parents: parents.to_vec(),
        metadata: None,
        commit_predecessors: vec![],
        commit_predecessors_set: false,
    }
}

async fn stores() -> Vec<CompositeStore> {
    let dir = Box::leak(Box::new(tempfile::tempdir().unwrap()));
    let sqlite = CompositeStore::new(
        Arc::new(SqliteMetadataStore::open(&dir.path().join("rule.db")).unwrap()),
        Arc::new(MemoryBlobStore::new()),
    );
    let mut out = vec![CompositeStore::in_memory(), sqlite];
    for store in &mut out {
        store.register_repo(REPO, None).await.unwrap();
        for v in 1..=9 {
            store.put_view(REPO, &view_id(v), &view()).await.unwrap();
        }
    }
    out
}

/// Stores operation `n` (without touching the heads) and returns its id.
async fn put(store: &CompositeStore, n: u32, parents: &[Vec<u8>], view_byte: u8) -> Vec<u8> {
    let id = op_id(n);
    store
        .put_operation(REPO, &id, &op(parents, view_byte))
        .await
        .unwrap();
    id
}

fn is_invalid(res: StoreResult<impl std::fmt::Debug>) -> String {
    match res {
        Err(StoreError::InvalidArgument(msg)) => msg,
        other => panic!("expected InvalidArgument, got {other:?}"),
    }
}

async fn check(store: &CompositeStore, old: &[Vec<u8>], new: u32) -> StoreResult<()> {
    store
        .check_old_op_heads_for_stored_op(REPO, old, &op_id(new))
        .await
}

#[tokio::test]
async fn test_rule_accepts_root_parent_self_and_merge_parents() {
    for store in stores().await {
        let w = put(&store, 1, &[root()], 1).await;
        let x = put(&store, 2, std::slice::from_ref(&w), 2).await;
        let y = put(&store, 3, std::slice::from_ref(&w), 3).await;
        put(&store, 4, &[x.clone(), y.clone()], 4).await;
        put(&store, 5, std::slice::from_ref(&x), 5).await;
        check(&store, &[root()], 1).await.unwrap();
        check(&store, std::slice::from_ref(&w), 2).await.unwrap();
        check(&store, &[x.clone(), y.clone()], 4).await.unwrap();
        check(&store, std::slice::from_ref(&x), 5).await.unwrap();
        // The new op itself, as sent by pinned CAS-style callers.
        check(&store, &[op_id(5)], 5).await.unwrap();
        check(&store, &[], 5).await.unwrap();
    }
}

#[tokio::test]
async fn test_rule_accepts_ancestors_several_hops_back() {
    for store in stores().await {
        let mut prev = root();
        // Distinct views so the same-view clause cannot be what accepts them.
        for n in 1..=5u32 {
            prev = put(&store, n, &[prev], n as u8).await;
        }
        // op 5 has parent op 4; op 1 and op 2 are 4 and 3 hops back.
        check(&store, &[op_id(1), op_id(2), op_id(4)], 5)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn test_rule_accepts_same_view_reparented_copy() {
    // The `jj op abandon` shape: a rewritten copy of a head that is not its child but keeps the
    // view. This is the only test that changes if the same-view clause is removed.
    for store in stores().await {
        let w = put(&store, 1, &[root()], 1).await;
        let old_head = put(&store, 2, std::slice::from_ref(&w), 2).await;
        put(&store, 3, &[root()], 2).await; // same view as old_head, unrelated parents
        check(&store, &[old_head], 3).await.unwrap();
    }
}

#[tokio::test]
async fn test_rule_rejects_unrelated_unknown_and_mixed() {
    for store in stores().await {
        let w = put(&store, 1, &[root()], 1).await;
        let x = put(&store, 2, std::slice::from_ref(&w), 2).await;
        put(&store, 3, std::slice::from_ref(&w), 3).await; // Y
        // The scenario: Y claims to replace X, which is not related to it.
        let msg = is_invalid(check(&store, &[w.clone(), x.clone()], 3).await);
        assert!(msg.contains(&hex::encode(&x)), "{msg}");
        // Unknown op id.
        let msg = is_invalid(check(&store, &[op_id(99)], 3).await);
        assert!(msg.contains("not an operation of this repository"), "{msg}");
        // Valid + invalid in one request is rejected as a whole.
        is_invalid(check(&store, &[w.clone(), x.clone(), op_id(99)], 3).await);
        // Unknown new op.
        let msg = is_invalid(check(&store, std::slice::from_ref(&w), 98).await);
        assert!(msg.contains("does not exist"), "{msg}");
    }
}

#[tokio::test]
async fn test_rule_ancestor_walk_is_bounded() {
    let store = CompositeStore::in_memory();
    store.register_repo(REPO, None).await.unwrap();
    for v in 1..=9 {
        store.put_view(REPO, &view_id(v), &view()).await.unwrap();
    }
    let total = MAX_OP_HEADS_ANCESTOR_WALK as u32 + 10;
    let mut prev = root();
    for n in 1..=total {
        prev = put(&store, n, &[prev], 1).await;
    }
    let tip = put(&store, total + 1, &[prev], 2).await;
    assert_eq!(tip, op_id(total + 1));
    // Near enough: found within the bound.
    check(&store, &[op_id(total - 100)], total + 1)
        .await
        .unwrap();
    // Too far: refused, and the message says the bound was hit.
    let msg = is_invalid(check(&store, &[op_id(1)], total + 1).await);
    assert!(
        msg.contains(&MAX_OP_HEADS_ANCESTOR_WALK.to_string()),
        "{msg}"
    );
}

#[tokio::test]
async fn test_update_op_heads_rejects_dropping_unrelated_head() {
    for store in stores().await {
        let w = put(&store, 1, &[root()], 1).await;
        let x = put(&store, 2, std::slice::from_ref(&w), 2).await;
        let y = put(&store, 3, std::slice::from_ref(&w), 3).await;
        store.update_op_heads(REPO, &[root()], &w).await.unwrap();
        // A publishes X.
        assert_eq!(
            store
                .update_op_heads(REPO, std::slice::from_ref(&w), &x)
                .await
                .unwrap(),
            vec![x.clone()]
        );
        // (a) B, based on the older head W, tries to also drop X: rejected, heads unchanged.
        is_invalid(
            store
                .update_op_heads(REPO, &[w.clone(), x.clone()], &y)
                .await,
        );
        assert_eq!(store.get_op_heads(REPO).await.unwrap(), vec![x.clone()]);
        // (b) With only its own parent in old_ids it diverges instead.
        assert_eq!(
            store
                .update_op_heads(REPO, std::slice::from_ref(&w), &y)
                .await
                .unwrap(),
            vec![x.clone(), y.clone()]
        );
        // (c) A merge of both heads collapses them.
        let m = put(&store, 4, &[x.clone(), y.clone()], 4).await;
        assert_eq!(
            store
                .update_op_heads(REPO, &[x.clone(), y.clone()], &m)
                .await
                .unwrap(),
            vec![m]
        );
        // An unknown new op is refused.
        is_invalid(store.update_op_heads(REPO, &[], &op_id(77)).await);
    }
}

#[tokio::test]
async fn test_update_op_heads_rejects_unknown_new_op_without_dependency_validation() {
    let store = CompositeStore::with_config(
        Arc::new(MemoryMetadataStore::new()),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            validate_dependencies: false,
            ..Default::default()
        },
    );
    store.register_repo(REPO, None).await.unwrap();
    is_invalid(store.update_op_heads(REPO, &[root()], &op_id(5)).await);
    assert_eq!(store.get_op_heads(REPO).await.unwrap(), vec![root()]);
}

#[tokio::test]
async fn test_publish_operation_rejects_dropping_unrelated_head() {
    for store in stores().await {
        let w = put(&store, 1, &[root()], 1).await;
        let x = put(&store, 2, std::slice::from_ref(&w), 2).await;
        store.update_op_heads(REPO, &[root()], &w).await.unwrap();
        store
            .update_op_heads(REPO, std::slice::from_ref(&w), &x)
            .await
            .unwrap();

        // Y has the view stored under `view_id(3)`; its parent is W.
        let y_op = op(std::slice::from_ref(&w), 3);
        let y = op_id(3);
        // (a) rejected; nothing stored as a head.
        is_invalid(
            store
                .publish_operation(
                    REPO,
                    &view_id(3),
                    &view(),
                    &y,
                    &y_op,
                    &[w.clone(), x.clone()],
                )
                .await,
        );
        assert_eq!(store.get_op_heads(REPO).await.unwrap(), vec![x.clone()]);
        // (b) accepted with only its parent.
        assert_eq!(
            store
                .publish_operation(
                    REPO,
                    &view_id(3),
                    &view(),
                    &y,
                    &y_op,
                    std::slice::from_ref(&w)
                )
                .await
                .unwrap(),
            vec![x.clone(), y.clone()]
        );
        // (c) merge of both heads.
        let m_op = op(&[x.clone(), y.clone()], 4);
        let m = op_id(4);
        assert_eq!(
            store
                .publish_operation(REPO, &view_id(4), &view(), &m, &m_op, &[x, y])
                .await
                .unwrap(),
            vec![m]
        );
    }
}
