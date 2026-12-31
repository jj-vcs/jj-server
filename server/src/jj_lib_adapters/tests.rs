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

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use jj_lib::backend::{
    Backend, BackendError, ChangeId, Commit, CommitId, MillisSinceEpoch, Signature, SymlinkId,
    Timestamp, TreeId,
};
use jj_lib::index::{Index, IndexError};
use jj_lib::object_id::ObjectId;
use jj_lib::op_store::{OpStore, OpStoreError, OperationId, ViewId};
use jj_lib::repo_path::RepoPath;

use crate::hash_utils::hash_operation;
use crate::store::StoreError;
use jj_server_common::backend::Commit as ProtoCommit;
use jj_server_common::op_store::{Operation as ProtoOperation, View as ProtoView};

use super::*;
use crate::store::{
    CompositeStore, CompositeStoreConfig, MemoryBlobStore, MemoryMetadataStore, MetadataStore,
};

fn dummy_proto_commit(cid: &[u8], parents: Vec<Vec<u8>>) -> ProtoCommit {
    ProtoCommit {
        commit_id: cid.to_vec(),
        change_id: cid[..16].to_vec(),
        parent_commit_ids: parents,
        root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
        description: "test\n".to_string(),
        author: None,
        committer: None,
        predecessors: vec![],
        conflict_labels: vec![],
        secure_sig: None,
        raw_git_commit: vec![],
        external_ids: Default::default(),
    }
}

#[tokio::test]
async fn test_server_backend_write_commit_sets_commit_id_and_read_commit_rejects_corrupt_rows() {
    let meta = Arc::new(MemoryMetadataStore::new());
    let blobs = Arc::new(MemoryBlobStore::new());
    let store = Arc::new(CompositeStore::with_config(
        meta.clone(),
        blobs,
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            validate_dependencies: false,
            ..Default::default()
        },
    ));
    store
        .register_repo_in_project("repo-adapter", Some("proj-adapter"), None)
        .await
        .unwrap();
    let backend = ServerBackend::new(store.clone(), "repo-adapter".to_string());

    let commit = Commit {
        parents: vec![CommitId::from_bytes(
            &jj_server_common::ROOT_COMMIT_ID_BYTES,
        )],
        predecessors: Vec::new(),
        root_tree: jj_lib::merge::Merge::resolved(TreeId::from_bytes(
            &jj_server_common::EMPTY_TREE_ID_BYTES,
        )),
        conflict_labels: jj_lib::merge::Merge::resolved(String::new()),
        change_id: ChangeId::from_bytes(&[0x33; jj_server_common::CHANGE_ID_LENGTH]),
        description: "adapter roundtrip".to_string(),
        author: Signature {
            name: "Alice".to_string(),
            email: "alice@example.com".to_string(),
            timestamp: Timestamp {
                timestamp: MillisSinceEpoch(1_700_000_000_000),
                tz_offset: 0,
            },
        },
        committer: Signature {
            name: "Alice".to_string(),
            email: "alice@example.com".to_string(),
            timestamp: Timestamp {
                timestamp: MillisSinceEpoch(1_700_000_000_000),
                tz_offset: 0,
            },
        },
        secure_sig: None,
    };
    let (written_id, _) = backend.write_commit(commit.clone(), None).await.unwrap();
    let stored = store
        .get_commit("proj-adapter", written_id.as_bytes())
        .await
        .unwrap();
    assert_eq!(stored.commit_id, written_id.as_bytes());
    let read_back = backend.read_commit(&written_id).await.unwrap();
    assert_eq!(read_back.description, commit.description);

    // Legacy all-empty per-tree conflict_labels (`["", "", ""]`) on a 3-tree conflicted
    // commit must succeed and canonicalize to unlabeled (`Merge::resolved("")`).
    let legacy_conflict_id = vec![0xc0; jj_server_common::COMMIT_ID_LENGTH];
    store
        .put_commit(
            "proj-adapter",
            &legacy_conflict_id,
            &ProtoCommit {
                commit_id: legacy_conflict_id.clone(),
                change_id: vec![0x11; jj_server_common::CHANGE_ID_LENGTH],
                parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                root_tree_id: vec![
                    vec![0x11; jj_server_common::TREE_ID_LENGTH],
                    vec![0x22; jj_server_common::TREE_ID_LENGTH],
                    vec![0x33; jj_server_common::TREE_ID_LENGTH],
                ],
                conflict_labels: vec![String::new(), String::new(), String::new()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let legacy_read = backend
        .read_commit(&CommitId::from_bytes(&legacy_conflict_id))
        .await
        .expect("legacy all-empty per-tree conflict_labels must succeed");
    assert_eq!(
        legacy_read.conflict_labels,
        jj_lib::merge::Merge::resolved(String::new())
    );

    // Corrupt rows must return BackendError::Other(StoreError::Corruption) instead of panicking.
    let corrupt_cases = [
        // Empty root_tree_id
        ProtoCommit {
            change_id: vec![0x11; jj_server_common::CHANGE_ID_LENGTH],
            parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            root_tree_id: Vec::new(),
            ..Default::default()
        },
        // Even-length root_tree_id
        ProtoCommit {
            change_id: vec![0x11; jj_server_common::CHANGE_ID_LENGTH],
            parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            root_tree_id: vec![
                jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
                jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
            ],
            ..Default::default()
        },
        // Wrong-length tree ID
        ProtoCommit {
            change_id: vec![0x11; jj_server_common::CHANGE_ID_LENGTH],
            parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            root_tree_id: vec![vec![0xaa; 19]],
            ..Default::default()
        },
        // Even-length conflict_labels
        ProtoCommit {
            change_id: vec![0x11; jj_server_common::CHANGE_ID_LENGTH],
            parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
            conflict_labels: vec!["a".to_string(), "b".to_string()],
            ..Default::default()
        },
        // Wrong-length all-empty conflict_labels on 3-tree commit
        ProtoCommit {
            change_id: vec![0x11; jj_server_common::CHANGE_ID_LENGTH],
            parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            root_tree_id: vec![
                jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
                jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
                jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
            ],
            conflict_labels: vec![String::new(), String::new()],
            ..Default::default()
        },
        // Wrong-length mixed conflict_labels on 3-tree commit
        ProtoCommit {
            change_id: vec![0x11; jj_server_common::CHANGE_ID_LENGTH],
            parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            root_tree_id: vec![
                jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
                jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
                jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
            ],
            conflict_labels: vec!["left".to_string(), String::new()],
            ..Default::default()
        },
        // Non-empty conflict label on resolved commit
        ProtoCommit {
            change_id: vec![0x11; jj_server_common::CHANGE_ID_LENGTH],
            parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
            conflict_labels: vec!["unexpected".to_string()],
            ..Default::default()
        },
        // Newline inside conflict label
        ProtoCommit {
            change_id: vec![0x11; jj_server_common::CHANGE_ID_LENGTH],
            parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            root_tree_id: vec![
                jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
                jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
                jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
            ],
            conflict_labels: vec!["a\nb".to_string(), "base".to_string(), "c".to_string()],
            ..Default::default()
        },
        // Wrong-length change_id
        ProtoCommit {
            change_id: vec![0x11; jj_server_common::CHANGE_ID_LENGTH - 1],
            parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
            ..Default::default()
        },
        // Empty parent_commit_ids on non-root commit
        ProtoCommit {
            change_id: vec![0x11; jj_server_common::CHANGE_ID_LENGTH],
            parent_commit_ids: Vec::new(),
            root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
            ..Default::default()
        },
        // Wrong-length parent_commit_id
        ProtoCommit {
            change_id: vec![0x11; jj_server_common::CHANGE_ID_LENGTH],
            parent_commit_ids: vec![vec![0xaa; jj_server_common::COMMIT_ID_LENGTH - 1]],
            root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
            ..Default::default()
        },
        // Mixed ROOT_COMMIT_ID with another parent
        ProtoCommit {
            change_id: vec![0x11; jj_server_common::CHANGE_ID_LENGTH],
            parent_commit_ids: vec![
                jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
                vec![0xaa; jj_server_common::COMMIT_ID_LENGTH],
            ],
            root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
            ..Default::default()
        },
        // Wrong-length predecessor
        ProtoCommit {
            change_id: vec![0x11; jj_server_common::CHANGE_ID_LENGTH],
            parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
            predecessors: vec![vec![0xbb; jj_server_common::COMMIT_ID_LENGTH - 1]],
            ..Default::default()
        },
    ];

    for (i, bad_commit) in corrupt_cases.into_iter().enumerate() {
        let bad_id_bytes = vec![0xd0 + (i as u8); jj_server_common::COMMIT_ID_LENGTH];
        meta.put_commit("proj-adapter", &bad_id_bytes, &bad_commit, 1)
            .await
            .unwrap();
        let err = backend
            .read_commit(&CommitId::from_bytes(&bad_id_bytes))
            .await
            .unwrap_err();
        match err {
            BackendError::Other(source) => {
                assert!(
                    matches!(
                        source.downcast_ref::<StoreError>(),
                        Some(StoreError::Corruption(_))
                    ),
                    "corrupt case {i} must wrap StoreError::Corruption, got {source:?}"
                );
            }
            other => {
                panic!("corrupt case {i} should return BackendError::Other, got {other:?}")
            }
        }
    }
}

#[tokio::test]
async fn test_server_op_store_rejects_corrupt_operation_and_view_digests() {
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
    store.register_repo("corrupt-op-repo", None).await.unwrap();
    let op_store = ServerOpStore::new(store, "corrupt-op-repo".to_string());

    let bad_op_id = vec![0xe1; jj_server_common::OPERATION_ID_LENGTH];
    meta.put_operation(
        "corrupt-op-repo",
        &bad_op_id,
        &ProtoOperation {
            view_id: vec![0x01; 4],
            parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
            metadata: None,
            commit_predecessors: Vec::new(),
            commit_predecessors_set: true,
        },
    )
    .await
    .unwrap();
    let op_err = op_store
        .read_operation(&OperationId::from_bytes(&bad_op_id))
        .await
        .unwrap_err();
    match op_err {
        OpStoreError::Other(source) => {
            assert!(matches!(
                source.downcast_ref::<StoreError>(),
                Some(StoreError::Corruption(_))
            ));
        }
        other => panic!("expected OpStoreError::Other(Corruption), got {other:?}"),
    }

    let bad_view_id = vec![0xe2; jj_server_common::VIEW_ID_LENGTH];
    meta.put_view(
        "corrupt-op-repo",
        &bad_view_id,
        &ProtoView {
            head_ids: vec![vec![0xaa; 5]],
            wc_commit_ids: HashMap::new(),
            local_bookmarks: HashMap::new(),
            remote_bookmarks: HashMap::new(),
        },
    )
    .await
    .unwrap();
    let view_err = op_store
        .read_view(&ViewId::from_bytes(&bad_view_id))
        .await
        .unwrap_err();
    match view_err {
        OpStoreError::Other(source) => {
            assert!(matches!(
                source.downcast_ref::<StoreError>(),
                Some(StoreError::Corruption(_))
            ));
        }
        other => panic!("expected OpStoreError::Other(Corruption), got {other:?}"),
    }
}

#[tokio::test]
async fn test_server_index_prunes_by_generation_and_errors_on_missing_parents() {
    let meta = Arc::new(MemoryMetadataStore::new());
    let blobs = Arc::new(MemoryBlobStore::new());
    let store = Arc::new(CompositeStore::with_config(
        meta.clone(),
        blobs,
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            validate_dependencies: false,
            ..Default::default()
        },
    ));
    store.register_repo("prune-repo", None).await.unwrap();

    let missing_anc = vec![0xaa; 20];
    let c1 = vec![0x01; 20];
    let c198 = vec![0xc6; 20];
    let c199 = vec![0xc7; 20];

    // Persist `c1` (gen 1), `c198` (gen 199 -> parent `missing_anc`), and `c199` (gen 200 ->
    // parent `c198`), intentionally leaving `missing_anc` absent from storage.
    meta.put_commit(
        "prune-repo",
        &c1,
        &dummy_proto_commit(&c1, vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()]),
        1,
    )
    .await
    .unwrap();
    meta.put_commit(
        "prune-repo",
        &c198,
        &dummy_proto_commit(&c198, vec![missing_anc.clone()]),
        199,
    )
    .await
    .unwrap();
    meta.put_commit(
        "prune-repo",
        &c199,
        &dummy_proto_commit(&c199, vec![c198.clone()]),
        200,
    )
    .await
    .unwrap();

    let jj_c1 = CommitId::from_bytes(&c1);
    let jj_c198 = CommitId::from_bytes(&c198);
    let jj_c199 = CommitId::from_bytes(&c199);

    let idx = ServerIndex::new(store.clone(), "prune-repo".to_string());
    // `heads([c198, c199])` and `is_ancestor(c198, c199)` stop at generation 199 without
    // walking into `missing_anc`.
    assert!(idx.is_ancestor(&jj_c198, &jj_c199).await.unwrap());
    assert!(!idx.is_ancestor(&jj_c199, &jj_c198).await.unwrap());
    assert_eq!(
        idx.heads(&mut [&jj_c198, &jj_c199].into_iter())
            .await
            .unwrap(),
        vec![jj_c199.clone()]
    );

    // Walking past generation 199 toward `c1` (gen 1) encounters `missing_anc` and surfaces
    // a corruption error instead of silently treating `c198` as a root.
    let err = idx.is_ancestor(&jj_c1, &jj_c199).await.unwrap_err();
    assert!(
        err.to_string().contains("corrupt commit graph"),
        "expected corruption error for missing parent, got: {err}"
    );
}

#[tokio::test]
async fn test_per_request_caches_isolate_requests_and_enforce_op_walk_budget_on_hits() {
    let store = Arc::new(CompositeStore::in_memory());
    store.register_repo("cache-repo", None).await.unwrap();

    let cid = vec![0x44; 20];
    store
        .put_commit(
            "cache-repo",
            &cid,
            &dummy_proto_commit(&cid, vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()]),
        )
        .await
        .unwrap();

    let op_proto = ProtoOperation {
        view_id: jj_server_common::ROOT_VIEW_ID_BYTES.to_vec(),
        parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        metadata: None,
        commit_predecessors: vec![],
        commit_predecessors_set: true,
    };
    let op_id_bytes = hash_operation(&op_proto).unwrap();
    store
        .put_operation("cache-repo", &op_id_bytes, &op_proto)
        .await
        .unwrap();

    // Cloned `ServerIndex` within one request shares its per-request commit graph cache.
    let idx1 = ServerIndex::new(store.clone(), "cache-repo".to_string());
    let idx1_clone = idx1.clone();
    let jj_cid = CommitId::from_bytes(&cid);
    assert!(idx1.has_id(&jj_cid).await.unwrap());
    assert!(idx1_clone.has_id(&jj_cid).await.unwrap());

    // `ServerOpStore` caches within one request AND enforces `OpWalkBudget` on every read
    // including cache hits.
    let budget = OpWalkBudget::new(2);
    let op_store1 = ServerOpStore::with_budget(store.clone(), "cache-repo".to_string(), budget);
    let jj_op_id = OperationId::from_bytes(&op_id_bytes);
    let read1 = op_store1.read_operation(&jj_op_id).await.unwrap();
    let read2 = op_store1.read_operation(&jj_op_id).await.unwrap();
    assert_eq!(read1.view_id, read2.view_id);
    assert_eq!(op_store1.walk_budget().reads(), 2);

    // Third read (even though it hits the per-request cache) trips `OpWalkCapExceeded`.
    let cap_err = op_store1.read_operation(&jj_op_id).await.unwrap_err();
    match cap_err {
        OpStoreError::Other(source) => {
            let exceeded = source
                .downcast_ref::<OpWalkCapExceeded>()
                .expect("expected OpWalkCapExceeded");
            assert_eq!(exceeded.limit, 2);
        }
        other => panic!("expected OpStoreError::Other(OpWalkCapExceeded), got {other:?}"),
    }

    // A fresh per-request `ServerOpStore` gets its own clean budget and cache.
    let op_store2 = ServerOpStore::new(store, "cache-repo".to_string());
    let read3 = op_store2.read_operation(&jj_op_id).await.unwrap();
    assert_eq!(read1.view_id, read3.view_id);
}

#[derive(Clone, Copy)]
#[allow(clippy::enum_variant_names)]
enum FaultMode {
    CommitNoneGenErr,
    CommitErrGenNone,
    CommitSomeGenNone,
    CommitNoneGenSome,
}

struct FaultyCommitMeta {
    inner: MemoryMetadataStore,
    fault_commit_id: Vec<u8>,
    mode: FaultMode,
}

#[async_trait]
impl MetadataStore for FaultyCommitMeta {
    fn backend_name(&self) -> &'static str {
        "faulty_memory"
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
    ) -> crate::store::StoreResult<Option<ProtoCommit>> {
        if commit_id == self.fault_commit_id.as_slice() {
            return match self.mode {
                FaultMode::CommitNoneGenErr | FaultMode::CommitNoneGenSome => Ok(None),
                FaultMode::CommitErrGenNone => {
                    Err(StoreError::Backend("injected commit read failure".into()))
                }
                FaultMode::CommitSomeGenNone => Ok(Some(dummy_proto_commit(
                    commit_id,
                    vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                ))),
            };
        }
        self.inner.get_commit(project_id, commit_id).await
    }
    async fn get_commit_generation(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> crate::store::StoreResult<Option<u64>> {
        if commit_id == self.fault_commit_id.as_slice() {
            return match self.mode {
                FaultMode::CommitNoneGenErr => {
                    Err(StoreError::Unavailable("injected gen unavailable".into()))
                }
                FaultMode::CommitErrGenNone | FaultMode::CommitSomeGenNone => Ok(None),
                FaultMode::CommitNoneGenSome => Ok(Some(7)),
            };
        }
        self.inner
            .get_commit_generation(project_id, commit_id)
            .await
    }
    async fn put_commit(
        &self,
        project_id: &str,
        commit_id: &[u8],
        commit: &ProtoCommit,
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
    ) -> crate::store::StoreResult<HashSet<Vec<u8>>> {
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
    ) -> crate::store::StoreResult<HashSet<Vec<u8>>> {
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
    ) -> crate::store::StoreResult<HashMap<Vec<u8>, u64>> {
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
    ) -> crate::store::StoreResult<Option<ProtoOperation>> {
        self.inner.get_operation(repo_id, op_id).await
    }
    async fn get_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        op_id: &[u8],
    ) -> crate::store::StoreResult<Option<ProtoOperation>> {
        self.inner
            .get_operation_for_project(repo_id, expected_project_id, op_id)
            .await
    }
    async fn put_operation(
        &self,
        repo_id: &str,
        op_id: &[u8],
        op: &ProtoOperation,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_operation(repo_id, op_id, op).await
    }
    async fn put_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        op_id: &[u8],
        op: &ProtoOperation,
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
    ) -> crate::store::StoreResult<Option<ProtoView>> {
        self.inner.get_view(repo_id, view_id).await
    }
    async fn get_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
    ) -> crate::store::StoreResult<Option<ProtoView>> {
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
        view: &ProtoView,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_view(repo_id, view_id, view).await
    }
    async fn put_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
        view: &ProtoView,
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
        view: &ProtoView,
        op_id: &[u8],
        op: &ProtoOperation,
        old_ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<crate::store::HeadsUpdate> {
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
        view: &ProtoView,
        op_id: &[u8],
        op: &ProtoOperation,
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

#[tokio::test]
async fn test_server_index_has_id_propagates_errors_and_detects_inconsistent_rows() {
    let target_bytes = vec![0x91; jj_server_common::COMMIT_ID_LENGTH];
    let target_id = CommitId::from_bytes(&target_bytes);
    let absent_id = CommitId::from_bytes(&[0x92; jj_server_common::COMMIT_ID_LENGTH]);

    let cases = [
        (FaultMode::CommitNoneGenErr, "unavailable"),
        (FaultMode::CommitErrGenNone, "backend"),
        (FaultMode::CommitSomeGenNone, "corruption"),
        (FaultMode::CommitNoneGenSome, "corruption"),
    ];
    for (mode, expected_kind) in cases {
        let meta = Arc::new(FaultyCommitMeta {
            inner: MemoryMetadataStore::new(),
            fault_commit_id: target_bytes.clone(),
            mode,
        });
        let store = Arc::new(CompositeStore::new(meta, Arc::new(MemoryBlobStore::new())));
        store.register_repo("fault-repo", None).await.unwrap();
        let idx = ServerIndex::new(store, "fault-repo".to_string());

        assert!(!idx.has_id(&absent_id).await.unwrap());

        let err = idx.has_id(&target_id).await.unwrap_err();
        match err {
            IndexError::Other(source) => {
                let store_err = source
                    .downcast_ref::<StoreError>()
                    .expect("expected StoreError");
                match expected_kind {
                    "unavailable" => assert!(
                        matches!(store_err, StoreError::Unavailable(_)),
                        "{store_err:?}"
                    ),
                    "backend" => {
                        assert!(matches!(store_err, StoreError::Backend(_)), "{store_err:?}")
                    }
                    "corruption" => assert!(
                        matches!(store_err, StoreError::Corruption(_)),
                        "{store_err:?}"
                    ),
                    _ => unreachable!(),
                }
            }
            other => panic!("expected IndexError::Other, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn test_server_backend_read_tree_rejects_duplicate_entry_names() {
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
    store.register_repo("dup-tree-repo", None).await.unwrap();

    let make_entry = |name: &str, fill: u8| jj_server_common::backend::TreeEntry {
        name: name.to_string(),
        value: Some(jj_server_common::backend::TreeValue {
            value: Some(jj_server_common::backend::tree_value::Value::File(
                jj_server_common::backend::File {
                    id: vec![fill; jj_server_common::FILE_ID_LENGTH],
                    executable: false,
                    copy_id: Vec::new(),
                    size_bytes: None,
                },
            )),
        }),
        ..Default::default()
    };

    let dup_tree_id = vec![0xab; jj_server_common::TREE_ID_LENGTH];
    meta.put_tree(
        "dup-tree-repo",
        &dup_tree_id,
        &[
            make_entry("dup.txt", 0x11),
            make_entry("other.txt", 0x22),
            make_entry("dup.txt", 0x33),
        ],
    )
    .await
    .unwrap();

    let backend = ServerBackend::new(store, "dup-tree-repo".to_string());
    let err = backend
        .read_tree(RepoPath::root(), &TreeId::from_bytes(&dup_tree_id))
        .await
        .unwrap_err();
    match err {
        BackendError::Other(source) => {
            let store_err = source
                .downcast_ref::<StoreError>()
                .expect("expected StoreError::Corruption");
            assert!(
                matches!(store_err, StoreError::Corruption(msg) if msg.contains("duplicate entry")),
                "expected duplicate-entry Corruption error, got {store_err:?}"
            );
        }
        other => panic!("expected BackendError::Other(Corruption), got {other:?}"),
    }
}

#[tokio::test]
async fn test_server_backend_symlink_nul_rejection() {
    let store = Arc::new(CompositeStore::in_memory());
    store.register_repo("sym-adapter-repo", None).await.unwrap();
    let backend = ServerBackend::new(store.clone(), "sym-adapter-repo".to_string());

    let write_err = backend
        .write_symlink(RepoPath::root(), "bad\0target")
        .await
        .unwrap_err();
    match write_err {
        BackendError::Other(source) => {
            let store_err = source
                .downcast_ref::<StoreError>()
                .expect("expected StoreError::InvalidArgument");
            assert!(
                matches!(store_err, StoreError::InvalidArgument(_)),
                "expected InvalidArgument, got {store_err:?}"
            );
        }
        other => panic!("expected BackendError::Other(InvalidArgument), got {other:?}"),
    }

    let corrupt_id = [0x9bu8; jj_server_common::SYMLINK_ID_LENGTH];
    store
        .metadata()
        .put_symlink("sym-adapter-repo", &corrupt_id, "corrupt\0target")
        .await
        .unwrap();
    let read_err = backend
        .read_symlink(RepoPath::root(), &SymlinkId::from_bytes(&corrupt_id))
        .await
        .unwrap_err();
    match read_err {
        BackendError::Other(source) => {
            let store_err = source
                .downcast_ref::<StoreError>()
                .expect("expected StoreError::Corruption");
            assert!(
                matches!(store_err, StoreError::Corruption(_)),
                "expected Corruption, got {store_err:?}"
            );
        }
        other => panic!("expected BackendError::Other(Corruption), got {other:?}"),
    }
}
#[tokio::test]
async fn test_server_index_is_ancestor_heads_and_common_ancestors_walk_budgets() {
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
    store.register_repo("budget-repo", None).await.unwrap();

    let root = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let c0 = vec![0x10; 20];
    let c1 = vec![0x11; 20];
    let c2 = vec![0x12; 20];
    let c3 = vec![0x13; 20];
    let c_side = vec![0x1f; 20];
    for (cid, parent, gen_num) in [
        (&c0, &root, 1u64),
        (&c1, &c0, 2u64),
        (&c2, &c1, 3u64),
        (&c3, &c2, 4u64),
        (&c_side, &root, 1u64),
    ] {
        meta.put_commit(
            "budget-repo",
            cid,
            &dummy_proto_commit(cid, vec![parent.clone()]),
            gen_num,
        )
        .await
        .unwrap();
    }

    // Legacy commits with unknown generation (`u64::MAX`) must still respect walk caps.
    let u0 = vec![0x20; 20];
    let u1 = vec![0x21; 20];
    let u2 = vec![0x22; 20];
    let u_side = vec![0x2f; 20];
    for (cid, parent) in [(&u0, &root), (&u1, &u0), (&u2, &u1), (&u_side, &root)] {
        meta.insert_commit_raw_generation_for_test(
            "budget-repo",
            cid,
            &dummy_proto_commit(cid, vec![parent.clone()]),
            u64::MAX,
        );
    }

    let jj_c0 = CommitId::from_bytes(&c0);
    let jj_c1 = CommitId::from_bytes(&c1);
    let jj_c3 = CommitId::from_bytes(&c3);
    let jj_c_side = CommitId::from_bytes(&c_side);
    let jj_u2 = CommitId::from_bytes(&u2);
    let jj_u_side = CommitId::from_bytes(&u_side);

    let assert_budget_err = |err: IndexError, expected_limit: usize| match err {
        IndexError::Other(source) => {
            let budget_err = source
                .downcast_ref::<IndexWalkBudgetExceeded>()
                .unwrap_or_else(|| panic!("expected IndexWalkBudgetExceeded, got {source:?}"));
            assert_eq!(budget_err.limit, expected_limit);
        }
        other => panic!("expected IndexError::Other, got {other:?}"),
    };

    // Per-walk budget fails closed on deep independent branch and legacy u64::MAX commits.
    let tight = ServerIndex::with_walk_limits(
        store.clone(),
        "budget-repo".to_string(),
        IndexWalkLimits {
            max_walk_commits: 2,
            max_total_walk_visits: 100,
            ..IndexWalkLimits::default()
        },
    );
    assert_budget_err(tight.is_ancestor(&jj_c_side, &jj_c3).await.unwrap_err(), 2);
    assert_budget_err(tight.is_ancestor(&jj_u_side, &jj_u2).await.unwrap_err(), 2);
    assert_budget_err(
        tight
            .heads(&mut [&jj_c3, &jj_c_side].into_iter())
            .await
            .unwrap_err(),
        2,
    );
    assert_budget_err(
        tight
            .heads(&mut [&jj_u2, &jj_u_side].into_iter())
            .await
            .unwrap_err(),
        2,
    );
    assert_budget_err(
        tight
            .common_ancestors(
                std::slice::from_ref(&jj_c3),
                std::slice::from_ref(&jj_c_side),
            )
            .await
            .unwrap_err(),
        2,
    );

    // Ample budget succeeds for the exact same queries.
    let ample = ServerIndex::with_walk_limits(
        store.clone(),
        "budget-repo".to_string(),
        IndexWalkLimits {
            max_walk_commits: 16,
            max_total_walk_visits: 100,
            ..IndexWalkLimits::default()
        },
    );
    assert!(!ample.is_ancestor(&jj_c_side, &jj_c3).await.unwrap());
    assert!(ample.is_ancestor(&jj_c0, &jj_c3).await.unwrap());
    assert!(!ample.is_ancestor(&jj_u_side, &jj_u2).await.unwrap());
    assert_eq!(
        ample
            .heads(&mut [&jj_c3, &jj_c_side, &jj_c0].into_iter())
            .await
            .unwrap(),
        vec![jj_c3.clone(), jj_c_side.clone()]
    );
    assert_eq!(
        ample
            .common_ancestors(
                std::slice::from_ref(&jj_c3),
                std::slice::from_ref(&jj_c_side)
            )
            .await
            .unwrap(),
        vec![CommitId::from_bytes(&root)]
    );

    // Aggregate visit budget caps repeated walks even when commits hit COMMIT_GRAPH_CACHE
    // and is shared across cloned ServerIndex instances.
    let shared_budget = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 16,
        max_total_walk_visits: 3,
        ..IndexWalkLimits::default()
    });
    let idx_a = ServerIndex::with_budget(
        store.clone(),
        "budget-repo".to_string(),
        shared_budget.clone(),
    );
    let idx_b = ServerIndex::with_budget(store, "budget-repo".to_string(), shared_budget);
    // First walk visits c1 and c0 (2 aggregate visits); second visits c1 (3rd) and c0 (4th -> err).
    assert!(!idx_a.is_ancestor(&jj_c_side, &jj_c1).await.unwrap());
    assert_budget_err(idx_b.is_ancestor(&jj_c_side, &jj_c1).await.unwrap_err(), 3);
}

#[tokio::test]
async fn test_server_backend_with_project_uses_pinned_project_directly() {
    let store = Arc::new(CompositeStore::in_memory());
    store.register_project("pinned-proj", None).await.unwrap();

    // `repo_id` is deliberately unregistered so any fallback to `resolve_repo_project`
    // would fail with `RepoNotFound`.
    let backend = ServerBackend::with_project(
        store.clone(),
        "unregistered-repo".to_string(),
        "pinned-proj".to_string(),
    );
    let mut payload = futures::io::Cursor::new(b"pinned project blob".to_vec());
    let file_id = backend
        .write_file(RepoPath::root(), &mut payload)
        .await
        .unwrap();
    let stored = store
        .get_file_range("pinned-proj", file_id.as_bytes(), 0, None)
        .await
        .unwrap();
    assert_eq!(stored.as_ref(), b"pinned project blob");

    let mut reader = backend.read_file(RepoPath::root(), &file_id).await.unwrap();
    let mut read_back = Vec::new();
    futures::AsyncReadExt::read_to_end(&mut reader, &mut read_back)
        .await
        .unwrap();
    assert_eq!(read_back, b"pinned project blob");
}

#[tokio::test]
async fn test_server_op_store_per_request_cache_isolated_across_delete_and_project_rebind() {
    let meta = Arc::new(MemoryMetadataStore::new());
    let store = Arc::new(CompositeStore::with_config(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            registered_projects_cache_capacity: 16,
            ..Default::default()
        },
    ));
    store.register_project("proj-a", None).await.unwrap();
    store.register_project("proj-b", None).await.unwrap();
    store
        .register_repo_in_project("cache-del-repo", Some("proj-a"), None)
        .await
        .unwrap();

    let op_proto = ProtoOperation {
        view_id: jj_server_common::ROOT_VIEW_ID_BYTES.to_vec(),
        parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        metadata: None,
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };
    let op_id_bytes = hash_operation(&op_proto).unwrap();
    let jj_op_id = OperationId::from_bytes(&op_id_bytes);
    let root_op_id = OperationId::from_bytes(&jj_server_common::ROOT_OPERATION_ID_BYTES);
    store
        .put_operation("cache-del-repo", &op_id_bytes, &op_proto)
        .await
        .unwrap();

    // Pre-delete request populates its own per-request operation cache.
    let pre_unpinned = ServerOpStore::new(store.clone(), "cache-del-repo".to_string());
    let pre_pinned_a = ServerOpStore::with_project_id(
        store.clone(),
        "cache-del-repo".to_string(),
        "proj-a".to_string(),
    );
    pre_unpinned.read_operation(&jj_op_id).await.unwrap();
    pre_unpinned.read_operation(&root_op_id).await.unwrap();
    pre_pinned_a.read_operation(&jj_op_id).await.unwrap();

    // A rejected DeleteRepository (mismatched project_id -> FailedPrecondition) must leave
    // the repository intact and readable by subsequent requests.
    assert!(matches!(
        store
            .delete_repository("cache-del-repo", Some("proj-b"))
            .await,
        Err(StoreError::FailedPrecondition(_))
    ));
    assert_eq!(
        store
            .resolve_repo_project("cache-del-repo", "check")
            .await
            .unwrap(),
        "proj-a"
    );
    ServerOpStore::new(store.clone(), "cache-del-repo".to_string())
        .read_operation(&jj_op_id)
        .await
        .unwrap();

    // After DeleteRepository, fresh per-request ServerOpStore instances (both unpinned and
    // pinned) never serve deleted operations or synthesized root ops, and the opt-in
    // `repo_projects` cache is invalidated.
    assert!(
        store
            .delete_repository("cache-del-repo", Some("proj-a"))
            .await
            .unwrap()
    );
    let post_unpinned = ServerOpStore::new(store.clone(), "cache-del-repo".to_string());
    let post_pinned_a = ServerOpStore::with_project_id(
        store.clone(),
        "cache-del-repo".to_string(),
        "proj-a".to_string(),
    );
    for (label, res) in [
        ("unpinned op", post_unpinned.read_operation(&jj_op_id).await),
        (
            "unpinned root",
            post_unpinned.read_operation(&root_op_id).await,
        ),
        ("pinned op", post_pinned_a.read_operation(&jj_op_id).await),
        (
            "pinned root",
            post_pinned_a.read_operation(&root_op_id).await,
        ),
    ] {
        let err = res.expect_err(&format!("{label} must fail after DeleteRepository"));
        match err {
            OpStoreError::Other(source) => {
                assert!(
                    matches!(
                        source.downcast_ref::<StoreError>(),
                        Some(StoreError::RepoNotFound { .. })
                    ),
                    "{label}: expected RepoNotFound, got {source:?}"
                );
            }
            other => {
                panic!("{label}: expected OpStoreError::Other(RepoNotFound), got {other:?}")
            }
        }
    }

    // Re-registering under the same project must NOT serve any deleted operation.
    store
        .register_repo_in_project("cache-del-repo", Some("proj-a"), None)
        .await
        .unwrap();
    assert!(matches!(
        ServerOpStore::new(store.clone(), "cache-del-repo".to_string())
            .read_operation(&jj_op_id)
            .await,
        Err(OpStoreError::ObjectNotFound { .. })
    ));
    assert!(matches!(
        ServerOpStore::with_project_id(
            store.clone(),
            "cache-del-repo".to_string(),
            "proj-a".to_string(),
        )
        .read_operation(&jj_op_id)
        .await,
        Err(OpStoreError::ObjectNotFound { .. })
    ));

    // Even if another replica deletes directly in MetadataStore and re-registers under proj-b,
    // fresh per-request adapters never leak proj-a's operations into proj-b, and a proj-a
    // pinned adapter fails closed with FailedPrecondition.
    store
        .put_operation("cache-del-repo", &op_id_bytes, &op_proto)
        .await
        .unwrap();
    ServerOpStore::new(store.clone(), "cache-del-repo".to_string())
        .read_operation(&jj_op_id)
        .await
        .unwrap();

    assert!(
        meta.delete_repository("cache-del-repo", Some("proj-a"))
            .await
            .unwrap()
    );
    meta.register_repo_in_project("cache-del-repo", "proj-b", None)
        .await
        .unwrap();
    assert!(matches!(
        ServerOpStore::new(store.clone(), "cache-del-repo".to_string())
            .read_operation(&jj_op_id)
            .await,
        Err(OpStoreError::ObjectNotFound { .. })
    ));
    let pinned_b = ServerOpStore::with_project_id(
        store.clone(),
        "cache-del-repo".to_string(),
        "proj-b".to_string(),
    );
    assert!(matches!(
        pinned_b.read_operation(&jj_op_id).await,
        Err(OpStoreError::ObjectNotFound { .. })
    ));
    let stale_pinned_a = ServerOpStore::with_project_id(
        store.clone(),
        "cache-del-repo".to_string(),
        "proj-a".to_string(),
    );
    match stale_pinned_a.read_operation(&jj_op_id).await.unwrap_err() {
        OpStoreError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::FailedPrecondition(_))
                ),
                "expected FailedPrecondition for stale pinned project, got {source:?}"
            );
        }
        other => panic!("expected OpStoreError::Other(FailedPrecondition), got {other:?}"),
    }

    // Even when pre-verified (as in reconciliation), read_operation and read_view enforce
    // pinned_project_id on every backend read.
    let stale_verified_a = ServerOpStore::with_project_id_and_budget_verified(
        store.clone(),
        "cache-del-repo".to_string(),
        "proj-a".to_string(),
        OpWalkBudget::default(),
    );
    match stale_verified_a
        .read_operation(&jj_op_id)
        .await
        .unwrap_err()
    {
        OpStoreError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::FailedPrecondition(_))
                ),
                "expected FailedPrecondition on pre-verified read_operation, got {source:?}"
            );
        }
        other => panic!("expected OpStoreError::Other(FailedPrecondition), got {other:?}"),
    }
    let root_view_id = ViewId::from_bytes(&jj_server_common::ROOT_VIEW_ID_BYTES);
    match stale_verified_a.read_view(&root_view_id).await.unwrap_err() {
        OpStoreError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::FailedPrecondition(_))
                ),
                "expected FailedPrecondition on pre-verified read_view, got {source:?}"
            );
        }
        other => panic!("expected OpStoreError::Other(FailedPrecondition), got {other:?}"),
    }

    // ServerBackend::with_project stays strictly pinned to proj-a even after
    // cache-del-repo is re-bound to proj-b, never writing proj-a's objects into proj-b.
    let pinned_backend = ServerBackend::with_project(
        store.clone(),
        "cache-del-repo".to_string(),
        "proj-a".to_string(),
    );
    let mut content = futures::io::Cursor::new(b"pinned proj-a payload".to_vec());
    let file_id = pinned_backend
        .write_file(RepoPath::root(), &mut content)
        .await
        .unwrap();
    assert_eq!(
        store
            .get_file_range("proj-a", file_id.as_bytes(), 0, None)
            .await
            .unwrap()
            .as_ref(),
        b"pinned proj-a payload"
    );
    assert!(matches!(
        store
            .get_file_range("proj-b", file_id.as_bytes(), 0, None)
            .await,
        Err(StoreError::ObjectNotFound { .. })
    ));
}

#[tokio::test]
async fn test_server_op_store_checks_rpc_deadline_before_operation_cache_hit() {
    use std::time::{Duration, Instant};

    use jj_lib::object_id::{HexPrefix, PrefixResolution};

    let store = Arc::new(CompositeStore::in_memory());
    store
        .register_repo_in_project("dl-op-repo", Some("dl-op-proj"), None)
        .await
        .unwrap();

    let view_proto = jj_server_common::op_store::View {
        head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };
    let view_id_bytes = crate::hash_utils::hash_view(&view_proto).unwrap();
    let jj_view_id = ViewId::from_bytes(&view_id_bytes);
    store
        .put_view("dl-op-repo", &view_id_bytes, &view_proto)
        .await
        .unwrap();

    let op_proto = ProtoOperation {
        view_id: view_id_bytes.clone(),
        parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        metadata: None,
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };
    let op_id_bytes = hash_operation(&op_proto).unwrap();
    let jj_op_id = OperationId::from_bytes(&op_id_bytes);
    let op_prefix = HexPrefix::try_from_hex(&jj_op_id.hex()[..8]).unwrap();
    store
        .put_operation("dl-op-repo", &op_id_bytes, &op_proto)
        .await
        .unwrap();

    let op_store = ServerOpStore::with_project_id(
        store.clone(),
        "dl-op-repo".to_string(),
        "dl-op-proj".to_string(),
    );
    // Warm `operation_cache` with a successful read before deadline expires.
    let warmed_op = op_store.read_operation(&jj_op_id).await.unwrap();
    let warmed_view = op_store.read_view(&jj_view_id).await.unwrap();
    assert_eq!(
        op_store
            .resolve_operation_id_prefix(&op_prefix)
            .await
            .unwrap(),
        PrefixResolution::SingleMatch(jj_op_id.clone())
    );
    let reads_before_expired = op_store.walk_budget().reads();

    let expired = Instant::now()
        .checked_sub(Duration::from_millis(10))
        .unwrap_or_else(Instant::now);

    let assert_deadline_err = |label: &str, err: OpStoreError| match err {
        OpStoreError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::DeadlineExceeded(_))
                ),
                "{label}: expected StoreError::DeadlineExceeded, got {source:?}"
            );
        }
        other => panic!("{label}: expected OpStoreError::Other(DeadlineExceeded), got {other:?}"),
    };

    // Cached operation must fail with DeadlineExceeded rather than returning a cache hit.
    let read_op_err =
        crate::resilience::with_rpc_deadline(Some(expired), op_store.read_operation(&jj_op_id))
            .await
            .unwrap_err();
    assert_deadline_err("cached read_operation", read_op_err);
    assert_eq!(
        op_store.walk_budget().reads(),
        reads_before_expired,
        "expired deadline check must run before consuming OpWalkBudget"
    );

    let read_view_err =
        crate::resilience::with_rpc_deadline(Some(expired), op_store.read_view(&jj_view_id))
            .await
            .unwrap_err();
    assert_deadline_err("read_view", read_view_err);

    let write_op_err =
        crate::resilience::with_rpc_deadline(Some(expired), op_store.write_operation(&warmed_op))
            .await
            .unwrap_err();
    assert_deadline_err("write_operation", write_op_err);

    let write_view_err =
        crate::resilience::with_rpc_deadline(Some(expired), op_store.write_view(&warmed_view))
            .await
            .unwrap_err();
    assert_deadline_err("write_view", write_view_err);

    let resolve_prefix_err = crate::resilience::with_rpc_deadline(
        Some(expired),
        op_store.resolve_operation_id_prefix(&op_prefix),
    )
    .await
    .unwrap_err();
    assert_deadline_err("resolve_operation_id_prefix", resolve_prefix_err);
}

#[tokio::test]
async fn test_server_index_checks_rpc_deadline_before_commit_cache_hit() {
    use std::time::{Duration, Instant};

    let store = Arc::new(CompositeStore::in_memory());
    store
        .register_repo_in_project("dl-idx-repo", Some("dl-idx-proj"), None)
        .await
        .unwrap();

    let root = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let c1 = vec![0x51; jj_server_common::COMMIT_ID_LENGTH];
    let c2 = vec![0x52; jj_server_common::COMMIT_ID_LENGTH];
    let c3 = vec![0x53; jj_server_common::COMMIT_ID_LENGTH];
    let c_side = vec![0x54; jj_server_common::COMMIT_ID_LENGTH];
    for (cid, parent) in [(&c1, &root), (&c2, &c1), (&c3, &c2), (&c_side, &c1)] {
        store
            .put_commit(
                "dl-idx-proj",
                cid,
                &dummy_proto_commit(cid, vec![parent.clone()]),
            )
            .await
            .unwrap();
    }

    let jj_c1 = CommitId::from_bytes(&c1);
    let jj_c2 = CommitId::from_bytes(&c2);
    let jj_c3 = CommitId::from_bytes(&c3);
    let jj_c_side = CommitId::from_bytes(&c_side);

    let idx =
        ServerIndex::with_project_id(store, "dl-idx-repo".to_string(), "dl-idx-proj".to_string());

    // Warm `commit_graph_cache` across all index operations before the deadline expires.
    assert!(idx.has_id(&jj_c1).await.unwrap());
    assert!(idx.has_id(&jj_c2).await.unwrap());
    assert!(idx.has_id(&jj_c3).await.unwrap());
    assert!(idx.has_id(&jj_c_side).await.unwrap());
    assert!(idx.is_ancestor(&jj_c1, &jj_c3).await.unwrap());
    assert_eq!(
        idx.heads(&mut [&jj_c1, &jj_c2, &jj_c3, &jj_c_side].into_iter())
            .await
            .unwrap(),
        vec![jj_c3.clone(), jj_c_side.clone()]
    );
    assert_eq!(
        idx.common_ancestors(
            std::slice::from_ref(&jj_c3),
            std::slice::from_ref(&jj_c_side),
        )
        .await
        .unwrap(),
        vec![jj_c1.clone()]
    );

    let visits_before_expired = idx.walk_budget().total_visits();
    assert!(
        visits_before_expired > 0,
        "warmup calls must have exercised IndexWalkBudget"
    );

    let expired = Instant::now()
        .checked_sub(Duration::from_millis(10))
        .unwrap_or_else(Instant::now);

    let assert_deadline_err = |label: &str, err: IndexError| match err {
        IndexError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::DeadlineExceeded(_))
                ),
                "{label}: expected StoreError::DeadlineExceeded, got {source:?}"
            );
        }
        other => panic!("{label}: expected IndexError::Other(DeadlineExceeded), got {other:?}"),
    };

    let has_id_err = crate::resilience::with_rpc_deadline(Some(expired), idx.has_id(&jj_c3))
        .await
        .unwrap_err();
    assert_deadline_err("cached has_id", has_id_err);

    let is_anc_err =
        crate::resilience::with_rpc_deadline(Some(expired), idx.is_ancestor(&jj_c1, &jj_c3))
            .await
            .unwrap_err();
    assert_deadline_err("cached is_ancestor", is_anc_err);

    let common_anc_err = crate::resilience::with_rpc_deadline(
        Some(expired),
        idx.common_ancestors(
            std::slice::from_ref(&jj_c3),
            std::slice::from_ref(&jj_c_side),
        ),
    )
    .await
    .unwrap_err();
    assert_deadline_err("cached common_ancestors", common_anc_err);

    let single_head_err =
        crate::resilience::with_rpc_deadline(Some(expired), idx.heads(&mut [&jj_c3].into_iter()))
            .await
            .unwrap_err();
    assert_deadline_err("cached single-candidate heads", single_head_err);

    let multi_head_err = crate::resilience::with_rpc_deadline(
        Some(expired),
        idx.heads(&mut [&jj_c3, &jj_c_side].into_iter()),
    )
    .await
    .unwrap_err();
    assert_deadline_err("cached multi-candidate heads", multi_head_err);

    assert_eq!(
        idx.walk_budget().total_visits(),
        visits_before_expired,
        "expired deadline checks must run before consuming IndexWalkBudget visits"
    );
}

#[tokio::test]
async fn test_server_op_store_view_cache_hits_and_enforces_deadline() {
    let store = Arc::new(CompositeStore::in_memory());
    store
        .register_repo_in_project("view-cache-repo", Some("view-cache-proj"), None)
        .await
        .unwrap();

    let op_store = ServerOpStore::with_project_id(
        store.clone(),
        "view-cache-repo".to_string(),
        "view-cache-proj".to_string(),
    );

    let root_view_id = ViewId::from_bytes(&jj_server_common::ROOT_VIEW_ID_BYTES);
    let root_view = op_store.read_view(&root_view_id).await.unwrap();
    let written_id = op_store.write_view(&root_view).await.unwrap();

    // Deleting the repository removes the backing store entry, proving the subsequent read is
    // served from `op_store`'s per-request `view_cache`.
    assert!(
        store
            .delete_repository("view-cache-repo", Some("view-cache-proj"))
            .await
            .unwrap()
    );
    let cached_view = op_store.read_view(&written_id).await.unwrap();
    assert_eq!(cached_view, root_view);

    // Even when a view is cached, an expired RPC deadline must fail fast with DeadlineExceeded.
    let expired = std::time::Instant::now() - std::time::Duration::from_millis(1);
    let err = crate::resilience::with_rpc_deadline(Some(expired), op_store.read_view(&written_id))
        .await
        .unwrap_err();
    match err {
        OpStoreError::Other(inner) => {
            let store_err = inner
                .downcast_ref::<StoreError>()
                .expect("expected StoreError::DeadlineExceeded");
            assert!(matches!(store_err, StoreError::DeadlineExceeded(_)));
        }
        other => panic!("expected OpStoreError::Other(DeadlineExceeded), got {other:?}"),
    }
}

#[tokio::test]
async fn test_server_op_store_view_cache_fills_on_read_and_is_per_request() {
    let store = Arc::new(CompositeStore::in_memory());
    store
        .register_repo_in_project("view-read-cache-repo", Some("view-read-cache-proj"), None)
        .await
        .unwrap();

    let writer = ServerOpStore::with_project_id(
        store.clone(),
        "view-read-cache-repo".to_string(),
        "view-read-cache-proj".to_string(),
    );
    let root_view_id = ViewId::from_bytes(&jj_server_common::ROOT_VIEW_ID_BYTES);
    let view = writer.read_view(&root_view_id).await.unwrap();
    let view_id = writer.write_view(&view).await.unwrap();
    assert_ne!(view_id, root_view_id);

    // Warm the cache on a separate ServerOpStore via read_view.
    let reader = ServerOpStore::with_project_id(
        store.clone(),
        "view-read-cache-repo".to_string(),
        "view-read-cache-proj".to_string(),
    );
    assert_eq!(reader.read_view(&view_id).await.unwrap(), view);

    // Delete the repo so backing-store reads fail.
    assert!(
        store
            .delete_repository("view-read-cache-repo", Some("view-read-cache-proj"))
            .await
            .unwrap()
    );

    // The warmed instance still serves the view from its cache.
    assert_eq!(reader.read_view(&view_id).await.unwrap(), view);

    // A fresh ServerOpStore has an empty cache and fails with RepoNotFound.
    let fresh = ServerOpStore::with_project_id(
        store.clone(),
        "view-read-cache-repo".to_string(),
        "view-read-cache-proj".to_string(),
    );
    let err = fresh.read_view(&view_id).await.unwrap_err();
    match err {
        OpStoreError::Other(inner) => {
            let store_err = inner
                .downcast_ref::<StoreError>()
                .expect("expected StoreError::RepoNotFound");
            assert!(matches!(store_err, StoreError::RepoNotFound { .. }));
        }
        other => panic!("expected OpStoreError::Other(RepoNotFound), got {other:?}"),
    }
}

#[tokio::test]
async fn test_server_op_store_write_view_caches_canonical_view() {
    use jj_lib::op_store::{RefTarget, RemoteView};
    use jj_lib::ref_name::{RefNameBuf, RemoteNameBuf};

    let store = Arc::new(CompositeStore::in_memory());
    store
        .register_repo_in_project("view-canon-repo", Some("view-canon-proj"), None)
        .await
        .unwrap();

    let writer = ServerOpStore::with_project_id(
        store.clone(),
        "view-canon-repo".to_string(),
        "view-canon-proj".to_string(),
    );
    let root_view_id = ViewId::from_bytes(&jj_server_common::ROOT_VIEW_ID_BYTES);
    let mut view = writer.read_view(&root_view_id).await.unwrap();
    let root_commit_id = view.head_ids.iter().next().unwrap().clone();
    // Add an empty RemoteView and a redundant conflict RefTarget, both of which
    // `view_from_proto` drops/simplifies on read.
    view.remote_views
        .insert(RemoteNameBuf::from("origin"), RemoteView::default());
    view.local_bookmarks.insert(
        RefNameBuf::from("main"),
        RefTarget::from_legacy_form(
            [root_commit_id.clone()],
            [root_commit_id.clone(), root_commit_id],
        ),
    );

    let view_id = writer.write_view(&view).await.unwrap();
    let cached = writer.read_view(&view_id).await.unwrap();

    let fresh_reader = ServerOpStore::with_project_id(
        store.clone(),
        "view-canon-repo".to_string(),
        "view-canon-proj".to_string(),
    );
    let uncached = fresh_reader.read_view(&view_id).await.unwrap();

    assert_ne!(
        view, uncached,
        "test input must differ from canonicalized view_from_proto output"
    );
    assert_eq!(
        cached, uncached,
        "write_view cache hit must match uncached read_view output"
    );
}

#[tokio::test]
async fn test_server_backend_read_file_streams_without_buffering_full_blob_and_preserves_store_error()
 {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use bytes::Bytes;
    use futures::AsyncReadExt as _;
    use jj_lib::backend::FileId;
    use tokio::sync::mpsc;

    use crate::store::{BlobRecord, BlobStore, StoreResult};

    struct SpyStreamingBlobStore {
        large_id: Vec<u8>,
        failing_id: Vec<u8>,
        chunks_sent: Arc<AtomicUsize>,
        range_calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl BlobStore for SpyStreamingBlobStore {
        fn location_id(&self) -> &str {
            "spy-stream"
        }

        async fn put_blob(&self, _blob_id: &[u8], _data: Bytes) -> StoreResult<()> {
            Ok(())
        }

        async fn get_blob(&self, _blob_id: &[u8]) -> StoreResult<Option<Bytes>> {
            self.range_calls.fetch_add(1, Ordering::SeqCst);
            panic!("ServerBackend::read_file must stream instead of calling get_blob")
        }

        async fn get_blob_range(
            &self,
            _blob_id: &[u8],
            _offset: u64,
            _length: Option<u64>,
        ) -> StoreResult<Option<Bytes>> {
            self.range_calls.fetch_add(1, Ordering::SeqCst);
            panic!("ServerBackend::read_file must stream instead of calling get_blob_range")
        }

        async fn get_blob_range_stream(
            self: Arc<Self>,
            record: BlobRecord,
            _offset: u64,
            _length: Option<u64>,
        ) -> StoreResult<Option<mpsc::Receiver<StoreResult<Bytes>>>> {
            let (tx, rx) = mpsc::channel(2);
            if record.blob_id == self.large_id {
                let chunks_sent = self.chunks_sent.clone();
                tokio::spawn(async move {
                    let chunk = Bytes::from(vec![b'Z'; jj_server_common::FILE_STREAM_CHUNK_SIZE]);
                    for _ in 0..1024 {
                        if tx.send(Ok(chunk.clone())).await.is_err() {
                            return;
                        }
                        chunks_sent.fetch_add(1, Ordering::SeqCst);
                    }
                });
                return Ok(Some(rx));
            }
            if record.blob_id == self.failing_id {
                tokio::spawn(async move {
                    let _ = tx.send(Ok(Bytes::from_static(b"partial-prefix!!"))).await;
                    let _ = tx
                        .send(Err(StoreError::Unavailable(
                            "mid-stream blob backend outage".into(),
                        )))
                        .await;
                });
                return Ok(Some(rx));
            }
            Ok(None)
        }
    }

    let large_id = vec![0xaa; jj_server_common::FILE_ID_LENGTH];
    let failing_id = vec![0xbb; jj_server_common::FILE_ID_LENGTH];
    let chunks_sent = Arc::new(AtomicUsize::new(0));
    let range_calls = Arc::new(AtomicUsize::new(0));

    let meta = Arc::new(MemoryMetadataStore::new());
    let blobs = Arc::new(SpyStreamingBlobStore {
        large_id: large_id.clone(),
        failing_id: failing_id.clone(),
        chunks_sent: chunks_sent.clone(),
        range_calls: range_calls.clone(),
    });
    let store = Arc::new(CompositeStore::new(meta.clone(), blobs));
    store
        .register_repo_in_project("stream-repo", Some("stream-proj"), None)
        .await
        .unwrap();

    let large_size = (1024 * jj_server_common::FILE_STREAM_CHUNK_SIZE) as u64;
    meta.put_blob_record(
        "stream-proj",
        &BlobRecord {
            blob_id: large_id.clone(),
            content_size: large_size,
            inline_content: None,
            primary_location: Some("spy-stream".into()),
            replicated_locations: vec!["spy-stream".into()],
        },
    )
    .await
    .unwrap();
    meta.put_blob_record(
        "stream-proj",
        &BlobRecord {
            blob_id: failing_id.clone(),
            content_size: 1024,
            inline_content: None,
            primary_location: Some("spy-stream".into()),
            replicated_locations: vec!["spy-stream".into()],
        },
    )
    .await
    .unwrap();

    let backend =
        ServerBackend::with_project(store, "stream-repo".to_string(), "stream-proj".to_string());
    let large_fid = FileId::from_bytes(&large_id);
    let failing_fid = FileId::from_bytes(&failing_id);

    // Metadata size lookup returns exact sizes without touching BlobStore.
    let sizes = backend
        .get_file_sizes(&[large_fid.clone(), failing_fid.clone()])
        .await
        .unwrap();
    assert_eq!(sizes.get(&large_fid), Some(&large_size));
    assert_eq!(sizes.get(&failing_fid), Some(&1024));
    assert_eq!(chunks_sent.load(Ordering::SeqCst), 0);

    // Bounded read stops early and drops the stream without buffering the 64 MiB blob.
    let path = RepoPath::from_internal_string("huge.bin").unwrap();
    let reader = backend.read_file(path, &large_fid).await.unwrap();
    let mut prefix = Vec::new();
    reader.take(16).read_to_end(&mut prefix).await.unwrap();
    assert_eq!(prefix, vec![b'Z'; 16]);
    tokio::task::yield_now().await;
    assert!(
        chunks_sent.load(Ordering::SeqCst) < 16,
        "stream must stop promptly after drop, sent {} chunks",
        chunks_sent.load(Ordering::SeqCst)
    );
    assert_eq!(range_calls.load(Ordering::SeqCst), 0);

    // Mid-stream StoreError is preserved inside std::io::Error::other for typed unwrapping.
    let mut failing_reader = backend.read_file(path, &failing_fid).await.unwrap();
    let mut buf = Vec::new();
    let io_err = failing_reader.read_to_end(&mut buf).await.unwrap_err();
    assert_eq!(buf, b"partial-prefix!!");
    let inner = io_err
        .get_ref()
        .and_then(|e| e.downcast_ref::<StoreError>())
        .expect("io::Error must preserve typed StoreError");
    assert!(
        matches!(inner, StoreError::Unavailable(_)),
        "expected StoreError::Unavailable, got {inner:?}"
    );
}

#[tokio::test]
async fn test_with_op_walk_budget_resets_per_request_and_bounds_view_cache() {
    let store = Arc::new(CompositeStore::in_memory());
    store
        .register_repo_in_project("budget-reset-repo", Some("budget-reset-proj"), None)
        .await
        .unwrap();

    // 1) with_op_walk_budget overrides the embedded budget per scope so a cached ServerOpStore
    // gets a fresh read cap on every request without accumulating across requests.
    let op_store = ServerOpStore::with_project_id_budget_and_cache_capacities(
        store.clone(),
        "budget-reset-repo".to_string(),
        "budget-reset-proj".to_string(),
        OpWalkBudget::new(1),
        512,
        64,
    );
    assert_eq!(op_store.cache_capacities(), (512, 64));

    let root_op_id = OperationId::from_bytes(&jj_server_common::ROOT_OPERATION_ID_BYTES);
    for _request_round in 0..2 {
        let budget = OpWalkBudget::new(2);
        with_op_walk_budget(budget.clone(), async {
            assert!(op_store.read_operation(&root_op_id).await.is_ok());
            assert!(op_store.read_operation(&root_op_id).await.is_ok());
            let err = op_store.read_operation(&root_op_id).await.unwrap_err();
            match err {
                OpStoreError::Other(inner) => {
                    assert_eq!(
                        inner.downcast_ref::<OpWalkCapExceeded>(),
                        Some(&OpWalkCapExceeded { limit: 2 })
                    );
                }
                other => panic!("expected OpWalkCapExceeded, got {other:?}"),
            }
        })
        .await;
    }
    // Embedded budget was untouched while task-local overrides were active, and still enforces 1 read.
    assert_eq!(op_store.walk_budget().reads(), 0);
    assert!(op_store.read_operation(&root_op_id).await.is_ok());
    let embedded_err = op_store.read_operation(&root_op_id).await.unwrap_err();
    match embedded_err {
        OpStoreError::Other(inner) => {
            assert_eq!(
                inner.downcast_ref::<OpWalkCapExceeded>(),
                Some(&OpWalkCapExceeded { limit: 1 })
            );
        }
        other => panic!("expected embedded OpWalkCapExceeded, got {other:?}"),
    }

    // 2) Full-capacity constructor keeps default operation and view cache capacities;
    // explicit capacities apply directly without any threshold jump.
    let default_store = ServerOpStore::with_project_id_and_budget(
        store.clone(),
        "budget-reset-repo".to_string(),
        "budget-reset-proj".to_string(),
        OpWalkBudget::default(),
    );
    assert_eq!(default_store.cache_capacities(), (16_384, 1_024));

    let explicit_store = ServerOpStore::with_project_id_budget_and_cache_capacities(
        store.clone(),
        "budget-reset-repo".to_string(),
        "budget-reset-proj".to_string(),
        OpWalkBudget::default(),
        1_024,
        64,
    );
    assert_eq!(explicit_store.cache_capacities(), (1_024, 64));

    let zero_store = ServerOpStore::with_project_id_budget_and_cache_capacities(
        store.clone(),
        "budget-reset-repo".to_string(),
        "budget-reset-proj".to_string(),
        OpWalkBudget::default(),
        0,
        0,
    );
    assert_eq!(zero_store.cache_capacities(), (0, 0));

    let small_store = ServerOpStore::with_project_id_budget_and_cache_capacities(
        store.clone(),
        "budget-reset-repo".to_string(),
        "budget-reset-proj".to_string(),
        OpWalkBudget::default(),
        2,
        2,
    );
    assert_eq!(small_store.cache_capacities(), (2, 2));

    let root_view_id = ViewId::from_bytes(&jj_server_common::ROOT_VIEW_ID_BYTES);
    let base_view = small_store.read_view(&root_view_id).await.unwrap();
    let root_commit_id = CommitId::from_bytes(&jj_server_common::ROOT_COMMIT_ID_BYTES);
    let mut written_views = Vec::new();
    for i in 0..3u8 {
        let mut v = base_view.clone();
        v.local_bookmarks.insert(
            jj_lib::ref_name::RefNameBuf::from(format!("bm-{i}")),
            jj_lib::op_store::RefTarget::normal(root_commit_id.clone()),
        );
        written_views.push(small_store.write_view(&v).await.unwrap());
    }
    // Also populate zero_store before deleting the repo.
    let _ = zero_store.read_view(&written_views[2]).await.unwrap();

    assert!(
        store
            .delete_repository("budget-reset-repo", Some("budget-reset-proj"))
            .await
            .unwrap()
    );

    // zero_store cached nothing, so reading after repo deletion fails.
    assert!(zero_store.read_view(&written_views[2]).await.is_err());

    // small_store had view_cache capacity 2, so the oldest view was evicted while the 2 newest hit.
    assert!(small_store.read_view(&written_views[0]).await.is_err());
    assert!(small_store.read_view(&written_views[1]).await.is_ok());
    assert!(small_store.read_view(&written_views[2]).await.is_ok());
}

/// Deterministic gate allowing tests to pause a storage read after it acquires a pool permit,
/// observe entry via `entered.notified()`, and release it without timing-sensitive sleeps.
pub(crate) struct ReadGate {
    armed: std::sync::atomic::AtomicBool,
    pub(crate) entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl ReadGate {
    fn new() -> Self {
        Self {
            armed: std::sync::atomic::AtomicBool::new(false),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        }
    }

    pub(crate) fn arm(&self) {
        self.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    pub(crate) fn release(&self) {
        self.armed.store(false, std::sync::atomic::Ordering::SeqCst);
        self.release.notify_waiters();
    }

    async fn wait_if_armed(&self) {
        if !self.armed.load(std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        let notified = self.release.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if !self.armed.load(std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        self.entered.notify_waiters();
        notified.await;
    }
}

struct InFlightReadGuard<'a> {
    active: &'a std::sync::atomic::AtomicUsize,
    dropped: &'a std::sync::atomic::AtomicUsize,
    started: bool,
    completed: bool,
}

impl Drop for InFlightReadGuard<'_> {
    fn drop(&mut self) {
        use std::sync::atomic::Ordering;
        if self.started && !self.completed {
            self.dropped.fetch_add(1, Ordering::SeqCst);
        }
        self.active.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Semaphore-backed `MemoryMetadataStore` wrapper simulating a tiny pooled DB (`max_conns = 1..2`)
/// to deterministically catch pool self-deadlocks, mid-flight `get_tree`/`get_commit`/
/// `get_commit_with_generation`/`get_commits_with_generations_batch`/`get_operation`/
/// `get_blob_record`/`get_symlink` drops, and unbatched `get_blob_sizes_batch` calls.
pub(crate) struct PooledMetadataStore {
    inner: MemoryMetadataStore,
    pool: Arc<tokio::sync::Semaphore>,
    read_delay: std::time::Duration,
    tree_gate: ReadGate,
    commit_gate: ReadGate,
    pub(crate) index_gate: ReadGate,
    op_gate: ReadGate,
    pub(crate) blob_gate: ReadGate,
    pub(crate) symlink_gate: ReadGate,
    pub(crate) repo_lookup_gate: ReadGate,
    panic_on_tree_id: std::sync::Mutex<Option<Vec<u8>>>,
    pub(crate) panic_on_commit_id: std::sync::Mutex<Option<Vec<u8>>>,
    panic_on_op_id: std::sync::Mutex<Option<Vec<u8>>>,
    pub(crate) panic_on_blob_id: std::sync::Mutex<Option<Vec<u8>>>,
    pub(crate) panic_on_symlink_id: std::sync::Mutex<Option<Vec<u8>>>,
    pub(crate) observed_deadlines: std::sync::Mutex<Vec<Option<std::time::Instant>>>,
    pub(crate) observed_metrics_present: std::sync::Mutex<Vec<bool>>,
    active_tree_reads: std::sync::atomic::AtomicUsize,
    started_tree_reads: std::sync::atomic::AtomicUsize,
    completed_tree_reads: std::sync::atomic::AtomicUsize,
    dropped_in_flight_tree_reads: std::sync::atomic::AtomicUsize,
    active_commit_reads: std::sync::atomic::AtomicUsize,
    started_commit_reads: std::sync::atomic::AtomicUsize,
    started_index_reads: std::sync::atomic::AtomicUsize,
    completed_commit_reads: std::sync::atomic::AtomicUsize,
    dropped_in_flight_commit_reads: std::sync::atomic::AtomicUsize,
    active_op_reads: std::sync::atomic::AtomicUsize,
    started_op_reads: std::sync::atomic::AtomicUsize,
    completed_op_reads: std::sync::atomic::AtomicUsize,
    dropped_in_flight_op_reads: std::sync::atomic::AtomicUsize,
    active_blob_reads: std::sync::atomic::AtomicUsize,
    started_blob_reads: std::sync::atomic::AtomicUsize,
    completed_blob_reads: std::sync::atomic::AtomicUsize,
    dropped_in_flight_blob_reads: std::sync::atomic::AtomicUsize,
    active_symlink_reads: std::sync::atomic::AtomicUsize,
    started_symlink_reads: std::sync::atomic::AtomicUsize,
    completed_symlink_reads: std::sync::atomic::AtomicUsize,
    dropped_in_flight_symlink_reads: std::sync::atomic::AtomicUsize,
    blob_record_calls: std::sync::atomic::AtomicUsize,
    blob_size_calls: std::sync::atomic::AtomicUsize,
    blob_size_batch_lens: std::sync::Mutex<Vec<usize>>,
    op_prefix_lookups: std::sync::atomic::AtomicUsize,
    active_op_prefix_lookups: std::sync::atomic::AtomicUsize,
    max_active_op_prefix_lookups: std::sync::atomic::AtomicUsize,
}

impl PooledMetadataStore {
    pub(crate) fn new(pool_permits: usize, read_delay: std::time::Duration) -> Self {
        Self {
            inner: MemoryMetadataStore::new(),
            pool: Arc::new(tokio::sync::Semaphore::new(pool_permits)),
            read_delay,
            tree_gate: ReadGate::new(),
            commit_gate: ReadGate::new(),
            index_gate: ReadGate::new(),
            op_gate: ReadGate::new(),
            blob_gate: ReadGate::new(),
            symlink_gate: ReadGate::new(),
            repo_lookup_gate: ReadGate::new(),
            panic_on_tree_id: std::sync::Mutex::new(None),
            panic_on_commit_id: std::sync::Mutex::new(None),
            panic_on_op_id: std::sync::Mutex::new(None),
            panic_on_blob_id: std::sync::Mutex::new(None),
            panic_on_symlink_id: std::sync::Mutex::new(None),
            observed_deadlines: std::sync::Mutex::new(Vec::new()),
            observed_metrics_present: std::sync::Mutex::new(Vec::new()),
            active_tree_reads: std::sync::atomic::AtomicUsize::new(0),
            started_tree_reads: std::sync::atomic::AtomicUsize::new(0),
            completed_tree_reads: std::sync::atomic::AtomicUsize::new(0),
            dropped_in_flight_tree_reads: std::sync::atomic::AtomicUsize::new(0),
            active_commit_reads: std::sync::atomic::AtomicUsize::new(0),
            started_commit_reads: std::sync::atomic::AtomicUsize::new(0),
            started_index_reads: std::sync::atomic::AtomicUsize::new(0),
            completed_commit_reads: std::sync::atomic::AtomicUsize::new(0),
            dropped_in_flight_commit_reads: std::sync::atomic::AtomicUsize::new(0),
            active_op_reads: std::sync::atomic::AtomicUsize::new(0),
            started_op_reads: std::sync::atomic::AtomicUsize::new(0),
            completed_op_reads: std::sync::atomic::AtomicUsize::new(0),
            dropped_in_flight_op_reads: std::sync::atomic::AtomicUsize::new(0),
            active_blob_reads: std::sync::atomic::AtomicUsize::new(0),
            started_blob_reads: std::sync::atomic::AtomicUsize::new(0),
            completed_blob_reads: std::sync::atomic::AtomicUsize::new(0),
            dropped_in_flight_blob_reads: std::sync::atomic::AtomicUsize::new(0),
            active_symlink_reads: std::sync::atomic::AtomicUsize::new(0),
            started_symlink_reads: std::sync::atomic::AtomicUsize::new(0),
            completed_symlink_reads: std::sync::atomic::AtomicUsize::new(0),
            dropped_in_flight_symlink_reads: std::sync::atomic::AtomicUsize::new(0),
            blob_record_calls: std::sync::atomic::AtomicUsize::new(0),
            blob_size_calls: std::sync::atomic::AtomicUsize::new(0),
            blob_size_batch_lens: std::sync::Mutex::new(Vec::new()),
            op_prefix_lookups: std::sync::atomic::AtomicUsize::new(0),
            active_op_prefix_lookups: std::sync::atomic::AtomicUsize::new(0),
            max_active_op_prefix_lookups: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    pub(crate) fn reset_counters(&self) {
        use std::sync::atomic::Ordering;
        self.started_tree_reads.store(0, Ordering::SeqCst);
        self.completed_tree_reads.store(0, Ordering::SeqCst);
        self.dropped_in_flight_tree_reads.store(0, Ordering::SeqCst);
        self.started_commit_reads.store(0, Ordering::SeqCst);
        self.started_index_reads.store(0, Ordering::SeqCst);
        self.completed_commit_reads.store(0, Ordering::SeqCst);
        self.dropped_in_flight_commit_reads
            .store(0, Ordering::SeqCst);
        self.started_op_reads.store(0, Ordering::SeqCst);
        self.completed_op_reads.store(0, Ordering::SeqCst);
        self.dropped_in_flight_op_reads.store(0, Ordering::SeqCst);
        self.started_blob_reads.store(0, Ordering::SeqCst);
        self.completed_blob_reads.store(0, Ordering::SeqCst);
        self.dropped_in_flight_blob_reads.store(0, Ordering::SeqCst);
        self.started_symlink_reads.store(0, Ordering::SeqCst);
        self.completed_symlink_reads.store(0, Ordering::SeqCst);
        self.dropped_in_flight_symlink_reads
            .store(0, Ordering::SeqCst);
        self.blob_record_calls.store(0, Ordering::SeqCst);
        self.blob_size_calls.store(0, Ordering::SeqCst);
        self.blob_size_batch_lens.lock().unwrap().clear();
        self.observed_deadlines.lock().unwrap().clear();
        self.observed_metrics_present.lock().unwrap().clear();
    }

    pub(crate) fn op_prefix_lookups(&self) -> usize {
        self.op_prefix_lookups
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn max_active_op_prefix_lookups(&self) -> usize {
        self.max_active_op_prefix_lookups
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn pool_available_permits(&self) -> usize {
        self.pool.available_permits()
    }

    pub(crate) fn started_tree_reads(&self) -> usize {
        self.started_tree_reads
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn completed_tree_reads(&self) -> usize {
        self.completed_tree_reads
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn dropped_in_flight_tree_reads(&self) -> usize {
        self.dropped_in_flight_tree_reads
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn started_commit_reads(&self) -> usize {
        self.started_commit_reads
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn started_index_reads(&self) -> usize {
        self.started_index_reads
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn completed_commit_reads(&self) -> usize {
        self.completed_commit_reads
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn dropped_in_flight_commit_reads(&self) -> usize {
        self.dropped_in_flight_commit_reads
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn started_op_reads(&self) -> usize {
        self.started_op_reads
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn completed_op_reads(&self) -> usize {
        self.completed_op_reads
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn dropped_in_flight_op_reads(&self) -> usize {
        self.dropped_in_flight_op_reads
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn started_blob_reads(&self) -> usize {
        self.started_blob_reads
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn completed_blob_reads(&self) -> usize {
        self.completed_blob_reads
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn dropped_in_flight_blob_reads(&self) -> usize {
        self.dropped_in_flight_blob_reads
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn started_symlink_reads(&self) -> usize {
        self.started_symlink_reads
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn completed_symlink_reads(&self) -> usize {
        self.completed_symlink_reads
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn dropped_in_flight_symlink_reads(&self) -> usize {
        self.dropped_in_flight_symlink_reads
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn blob_record_calls(&self) -> usize {
        self.blob_record_calls
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn blob_size_calls(&self) -> usize {
        self.blob_size_calls
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn blob_size_batch_lens(&self) -> Vec<usize> {
        self.blob_size_batch_lens.lock().unwrap().clone()
    }

    pub(crate) async fn wait_for_tree_reads_settled(&self) {
        self.wait_for_reads_settled().await;
    }

    pub(crate) async fn wait_for_reads_settled(&self) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while self
            .active_tree_reads
            .load(std::sync::atomic::Ordering::SeqCst)
            > 0
            || self
                .active_commit_reads
                .load(std::sync::atomic::Ordering::SeqCst)
                > 0
            || self
                .active_op_reads
                .load(std::sync::atomic::Ordering::SeqCst)
                > 0
            || self
                .active_blob_reads
                .load(std::sync::atomic::Ordering::SeqCst)
                > 0
            || self
                .active_symlink_reads
                .load(std::sync::atomic::Ordering::SeqCst)
                > 0
        {
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for detached metadata reads to settle"
            );
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    }

    async fn run_pooled_commit_read<T, P, F, Fut>(
        &self,
        gate: &ReadGate,
        is_index_read: bool,
        should_panic: P,
        fetch: F,
    ) -> crate::store::StoreResult<T>
    where
        P: FnOnce() -> bool,
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = crate::store::StoreResult<T>>,
    {
        use std::sync::atomic::Ordering;
        self.active_commit_reads.fetch_add(1, Ordering::SeqCst);
        let mut guard = InFlightReadGuard {
            active: &self.active_commit_reads,
            dropped: &self.dropped_in_flight_commit_reads,
            started: false,
            completed: false,
        };
        let _permit = self.acquire_pool_permit().await?;
        guard.started = true;
        self.started_commit_reads.fetch_add(1, Ordering::SeqCst);
        if is_index_read {
            self.started_index_reads.fetch_add(1, Ordering::SeqCst);
        }
        self.observed_deadlines
            .lock()
            .unwrap()
            .push(crate::resilience::current_rpc_deadline());
        self.observed_metrics_present
            .lock()
            .unwrap()
            .push(crate::resilience::current_rpc_metrics().is_some());
        gate.wait_if_armed().await;
        if should_panic() {
            panic!("injected get_commit panic");
        }
        self.simulate_pooled_read_io().await;
        let res = fetch().await;
        guard.completed = true;
        self.completed_commit_reads.fetch_add(1, Ordering::SeqCst);
        res
    }

    async fn run_pooled_op_read<F, Fut>(
        &self,
        id: &[u8],
        fetch: F,
    ) -> crate::store::StoreResult<Option<ProtoOperation>>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = crate::store::StoreResult<Option<ProtoOperation>>>,
    {
        use std::sync::atomic::Ordering;
        self.active_op_reads.fetch_add(1, Ordering::SeqCst);
        let mut guard = InFlightReadGuard {
            active: &self.active_op_reads,
            dropped: &self.dropped_in_flight_op_reads,
            started: false,
            completed: false,
        };
        let _permit = self.acquire_pool_permit().await?;
        guard.started = true;
        self.started_op_reads.fetch_add(1, Ordering::SeqCst);
        self.observed_deadlines
            .lock()
            .unwrap()
            .push(crate::resilience::current_rpc_deadline());
        self.observed_metrics_present
            .lock()
            .unwrap()
            .push(crate::resilience::current_rpc_metrics().is_some());
        self.op_gate.wait_if_armed().await;
        if self.panic_on_op_id.lock().unwrap().as_deref() == Some(id) {
            panic!("injected get_operation panic");
        }
        self.simulate_pooled_read_io().await;
        let res = fetch().await;
        guard.completed = true;
        self.completed_op_reads.fetch_add(1, Ordering::SeqCst);
        res
    }

    async fn simulate_pooled_read_io(&self) {
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        if !self.read_delay.is_zero() {
            tokio::time::sleep(self.read_delay).await;
        } else {
            tokio::task::yield_now().await;
        }
    }

    async fn acquire_pool_permit(
        &self,
    ) -> crate::store::StoreResult<tokio::sync::OwnedSemaphorePermit> {
        if tokio::runtime::Handle::try_current().is_err() {
            return self.pool.clone().try_acquire_owned().map_err(|_| {
                StoreError::ResourceExhausted("simulated pool exhausted (non-tokio)".to_string())
            });
        }
        match tokio::time::timeout(
            std::time::Duration::from_secs(5),
            self.pool.clone().acquire_owned(),
        )
        .await
        {
            Ok(Ok(permit)) => Ok(permit),
            Ok(Err(_)) => Err(StoreError::Unavailable("simulated pool closed".to_string())),
            Err(_) => Err(StoreError::ResourceExhausted(
                "simulated pool timed out waiting for connection (deadlock)".to_string(),
            )),
        }
    }
}

#[async_trait]
impl MetadataStore for PooledMetadataStore {
    fn backend_name(&self) -> &'static str {
        "pooled_memory"
    }
    async fn ping(&self) -> crate::store::StoreResult<()> {
        self.inner.ping().await
    }
    async fn register_project(&self, p: &str, name: Option<&str>) -> crate::store::StoreResult<()> {
        self.inner.register_project(p, name).await
    }
    async fn is_project_registered(&self, p: &str) -> crate::store::StoreResult<bool> {
        self.inner.is_project_registered(p).await
    }
    async fn get_repo_project_id(&self, r: &str) -> crate::store::StoreResult<Option<String>> {
        let _permit = self.acquire_pool_permit().await?;
        self.repo_lookup_gate.wait_if_armed().await;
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
    async fn delete_repository(&self, r: &str, p: Option<&str>) -> crate::store::StoreResult<bool> {
        self.inner.delete_repository(r, p).await
    }
    async fn get_commit(
        &self,
        p: &str,
        id: &[u8],
    ) -> crate::store::StoreResult<Option<ProtoCommit>> {
        self.run_pooled_commit_read(
            &self.commit_gate,
            false,
            || self.panic_on_commit_id.lock().unwrap().as_deref() == Some(id),
            || self.inner.get_commit(p, id),
        )
        .await
    }
    async fn get_commit_with_generation(
        &self,
        p: &str,
        id: &[u8],
    ) -> crate::store::StoreResult<Option<(ProtoCommit, u64)>> {
        self.run_pooled_commit_read(
            &self.index_gate,
            true,
            || self.panic_on_commit_id.lock().unwrap().as_deref() == Some(id),
            || self.inner.get_commit_with_generation(p, id),
        )
        .await
    }
    async fn get_commits_with_generations_batch(
        &self,
        p: &str,
        ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<HashMap<Vec<u8>, (ProtoCommit, u64)>> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        self.run_pooled_commit_read(
            &self.index_gate,
            true,
            || {
                self.panic_on_commit_id
                    .lock()
                    .unwrap()
                    .as_deref()
                    .is_some_and(|target| ids.iter().any(|id| id.as_slice() == target))
            },
            || self.inner.get_commits_with_generations_batch(p, ids),
        )
        .await
    }
    async fn get_commit_generation(
        &self,
        p: &str,
        id: &[u8],
    ) -> crate::store::StoreResult<Option<u64>> {
        self.inner.get_commit_generation(p, id).await
    }
    async fn put_commit(
        &self,
        p: &str,
        id: &[u8],
        c: &ProtoCommit,
        g: u64,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_commit(p, id, c, g).await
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
        min: &[u8],
        max: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::CommitId>> {
        self.inner.resolve_commit_id_prefix(p, min, max).await
    }
    async fn get_tree(
        &self,
        project_id: &str,
        tree_id: &[u8],
    ) -> crate::store::StoreResult<Option<Vec<jj_server_common::backend::TreeEntry>>> {
        use std::sync::atomic::Ordering;
        self.active_tree_reads.fetch_add(1, Ordering::SeqCst);
        let mut guard = InFlightReadGuard {
            active: &self.active_tree_reads,
            dropped: &self.dropped_in_flight_tree_reads,
            started: false,
            completed: false,
        };
        let _permit = self.acquire_pool_permit().await?;
        guard.started = true;
        self.started_tree_reads.fetch_add(1, Ordering::SeqCst);
        self.observed_deadlines
            .lock()
            .unwrap()
            .push(crate::resilience::current_rpc_deadline());
        self.observed_metrics_present
            .lock()
            .unwrap()
            .push(crate::resilience::current_rpc_metrics().is_some());
        self.tree_gate.wait_if_armed().await;
        if self.panic_on_tree_id.lock().unwrap().as_deref() == Some(tree_id) {
            panic!("injected get_tree panic");
        }
        self.simulate_pooled_read_io().await;
        let res = self.inner.get_tree(project_id, tree_id).await;
        guard.completed = true;
        self.completed_tree_reads.fetch_add(1, Ordering::SeqCst);
        res
    }
    async fn put_tree(
        &self,
        p: &str,
        id: &[u8],
        entries: &[jj_server_common::backend::TreeEntry],
    ) -> crate::store::StoreResult<()> {
        self.inner.put_tree(p, id, entries).await
    }
    async fn find_existing_trees(
        &self,
        p: &str,
        ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<HashSet<Vec<u8>>> {
        self.inner.find_existing_trees(p, ids).await
    }
    async fn get_symlink(&self, p: &str, id: &[u8]) -> crate::store::StoreResult<Option<String>> {
        use std::sync::atomic::Ordering;
        self.active_symlink_reads.fetch_add(1, Ordering::SeqCst);
        let mut guard = InFlightReadGuard {
            active: &self.active_symlink_reads,
            dropped: &self.dropped_in_flight_symlink_reads,
            started: false,
            completed: false,
        };
        let _permit = self.acquire_pool_permit().await?;
        guard.started = true;
        self.started_symlink_reads.fetch_add(1, Ordering::SeqCst);
        self.observed_deadlines
            .lock()
            .unwrap()
            .push(crate::resilience::current_rpc_deadline());
        self.observed_metrics_present
            .lock()
            .unwrap()
            .push(crate::resilience::current_rpc_metrics().is_some());
        self.symlink_gate.wait_if_armed().await;
        if self.panic_on_symlink_id.lock().unwrap().as_deref() == Some(id) {
            panic!("injected get_symlink panic");
        }
        self.simulate_pooled_read_io().await;
        let res = self.inner.get_symlink(p, id).await;
        guard.completed = true;
        self.completed_symlink_reads.fetch_add(1, Ordering::SeqCst);
        res
    }
    async fn put_symlink(&self, p: &str, id: &[u8], t: &str) -> crate::store::StoreResult<()> {
        self.inner.put_symlink(p, id, t).await
    }
    async fn find_existing_symlinks(
        &self,
        p: &str,
        ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<HashSet<Vec<u8>>> {
        self.inner.find_existing_symlinks(p, ids).await
    }
    async fn get_blob_record(
        &self,
        p: &str,
        id: &[u8],
    ) -> crate::store::StoreResult<Option<crate::store::BlobRecord>> {
        use std::sync::atomic::Ordering;
        self.active_blob_reads.fetch_add(1, Ordering::SeqCst);
        let mut guard = InFlightReadGuard {
            active: &self.active_blob_reads,
            dropped: &self.dropped_in_flight_blob_reads,
            started: false,
            completed: false,
        };
        let _permit = self.acquire_pool_permit().await?;
        guard.started = true;
        self.started_blob_reads.fetch_add(1, Ordering::SeqCst);
        self.blob_record_calls.fetch_add(1, Ordering::SeqCst);
        self.observed_deadlines
            .lock()
            .unwrap()
            .push(crate::resilience::current_rpc_deadline());
        self.observed_metrics_present
            .lock()
            .unwrap()
            .push(crate::resilience::current_rpc_metrics().is_some());
        self.blob_gate.wait_if_armed().await;
        if self.panic_on_blob_id.lock().unwrap().as_deref() == Some(id) {
            panic!("injected get_blob_record panic");
        }
        self.simulate_pooled_read_io().await;
        let res = self.inner.get_blob_record(p, id).await;
        guard.completed = true;
        self.completed_blob_reads.fetch_add(1, Ordering::SeqCst);
        res
    }
    async fn get_blob_sizes_batch(
        &self,
        p: &str,
        ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<HashMap<Vec<u8>, u64>> {
        let _permit = self.acquire_pool_permit().await?;
        self.blob_size_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.blob_size_batch_lens.lock().unwrap().push(ids.len());
        self.simulate_pooled_read_io().await;
        self.inner.get_blob_sizes_batch(p, ids).await
    }
    async fn get_global_blob_record(
        &self,
        id: &[u8],
    ) -> crate::store::StoreResult<Option<crate::store::BlobRecord>> {
        self.inner.get_global_blob_record(id).await
    }
    async fn put_blob_record(
        &self,
        p: &str,
        r: &crate::store::BlobRecord,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_blob_record(p, r).await
    }
    async fn add_blob_replica_location(
        &self,
        id: &[u8],
        loc: &str,
    ) -> crate::store::StoreResult<()> {
        self.inner.add_blob_replica_location(id, loc).await
    }
    async fn get_operation(
        &self,
        r: &str,
        id: &[u8],
    ) -> crate::store::StoreResult<Option<ProtoOperation>> {
        self.run_pooled_op_read(id, || self.inner.get_operation(r, id))
            .await
    }
    async fn get_operation_for_project(
        &self,
        r: &str,
        p: &str,
        id: &[u8],
    ) -> crate::store::StoreResult<Option<ProtoOperation>> {
        self.run_pooled_op_read(id, || self.inner.get_operation_for_project(r, p, id))
            .await
    }
    async fn put_operation(
        &self,
        r: &str,
        id: &[u8],
        op: &ProtoOperation,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_operation(r, id, op).await
    }
    async fn put_operation_for_project(
        &self,
        r: &str,
        p: &str,
        id: &[u8],
        op: &ProtoOperation,
        req: bool,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_operation_for_project(r, p, id, op, req)
            .await
    }
    async fn resolve_operation_id_prefix(
        &self,
        r: &str,
        min: &[u8],
        max: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner.resolve_operation_id_prefix(r, min, max).await
    }
    async fn resolve_operation_id_prefix_for_project(
        &self,
        r: &str,
        p: &str,
        min: &[u8],
        max: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        use std::sync::atomic::Ordering;
        self.op_prefix_lookups.fetch_add(1, Ordering::SeqCst);
        let active = self.active_op_prefix_lookups.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_active_op_prefix_lookups
            .fetch_max(active, Ordering::SeqCst);
        self.simulate_pooled_read_io().await;
        let res = self
            .inner
            .resolve_operation_id_prefix_for_project(r, p, min, max)
            .await;
        self.active_op_prefix_lookups.fetch_sub(1, Ordering::SeqCst);
        res
    }
    async fn get_view(&self, r: &str, id: &[u8]) -> crate::store::StoreResult<Option<ProtoView>> {
        let _permit = self.acquire_pool_permit().await?;
        self.simulate_pooled_read_io().await;
        self.inner.get_view(r, id).await
    }
    async fn get_view_for_project(
        &self,
        r: &str,
        p: &str,
        id: &[u8],
    ) -> crate::store::StoreResult<Option<ProtoView>> {
        let _permit = self.acquire_pool_permit().await?;
        self.simulate_pooled_read_io().await;
        self.inner.get_view_for_project(r, p, id).await
    }
    async fn has_view_for_project(
        &self,
        r: &str,
        p: &str,
        id: &[u8],
    ) -> crate::store::StoreResult<bool> {
        self.inner.has_view_for_project(r, p, id).await
    }
    async fn put_view(&self, r: &str, id: &[u8], v: &ProtoView) -> crate::store::StoreResult<()> {
        self.inner.put_view(r, id, v).await
    }
    async fn put_view_for_project(
        &self,
        r: &str,
        p: &str,
        id: &[u8],
        v: &ProtoView,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_view_for_project(r, p, id, v).await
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
        old: &[Vec<u8>],
        new: &[u8],
    ) -> crate::store::StoreResult<crate::store::HeadsUpdate> {
        self.inner.update_op_heads(r, old, new).await
    }
    async fn update_op_heads_for_project(
        &self,
        r: &str,
        p: &str,
        old: &[Vec<u8>],
        new: &[u8],
        req: bool,
    ) -> crate::store::StoreResult<crate::store::HeadsUpdate> {
        self.inner
            .update_op_heads_for_project(r, p, old, new, req)
            .await
    }
    async fn publish_operation_atomic(
        &self,
        r: &str,
        vid: &[u8],
        v: &ProtoView,
        oid: &[u8],
        op: &ProtoOperation,
        old: &[Vec<u8>],
    ) -> crate::store::StoreResult<crate::store::HeadsUpdate> {
        self.inner
            .publish_operation_atomic(r, vid, v, oid, op, old)
            .await
    }
    async fn publish_operation_for_project(
        &self,
        r: &str,
        p: &str,
        vid: &[u8],
        v: &ProtoView,
        oid: &[u8],
        op: &ProtoOperation,
        old: &[Vec<u8>],
        req: bool,
    ) -> crate::store::StoreResult<crate::store::HeadsUpdate> {
        self.inner
            .publish_operation_for_project(r, p, vid, v, oid, op, old, req)
            .await
    }
    async fn compare_and_swap_op_heads(
        &self,
        r: &str,
        old: &[Vec<u8>],
        new: &[u8],
    ) -> crate::store::StoreResult<()> {
        self.inner.compare_and_swap_op_heads(r, old, new).await
    }
    async fn update_op_heads_cas_for_project(
        &self,
        r: &str,
        p: &str,
        old: &[Vec<u8>],
        new: &[u8],
        req: bool,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .update_op_heads_cas_for_project(r, p, old, new, req)
            .await
    }
    async fn get_workspace(
        &self,
        r: &str,
        w: &str,
    ) -> crate::store::StoreResult<Option<jj_server_common::workspace::WorkspaceState>> {
        self.inner.get_workspace(r, w).await
    }
    async fn get_repo_project_and_workspace(
        &self,
        r: &str,
        w: &str,
    ) -> crate::store::StoreResult<
        Option<(String, Option<jj_server_common::workspace::WorkspaceState>)>,
    > {
        self.inner.get_repo_project_and_workspace(r, w).await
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
        p: &str,
        ws: &jj_server_common::workspace::WorkspaceState,
        exp: Option<&[u8]>,
        req: bool,
        rc: Option<&crate::store::RequestReceipt>,
    ) -> crate::store::StoreResult<crate::store::Receipted<()>> {
        self.inner
            .put_workspace_cas_for_project(p, ws, exp, req, rc)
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
        p: &str,
        after: Option<&str>,
        limit: usize,
        max_b: Option<usize>,
    ) -> crate::store::StoreResult<(Vec<jj_server_common::workspace::WorkspaceState>, bool)> {
        self.inner
            .list_workspaces_page_for_project(r, p, after, limit, max_b)
            .await
    }
    async fn delete_workspace(&self, r: &str, w: &str) -> crate::store::StoreResult<bool> {
        self.inner.delete_workspace(r, w).await
    }
    async fn delete_workspace_for_project(
        &self,
        r: &str,
        p: &str,
        w: &str,
        rc: Option<&crate::store::RequestReceipt>,
    ) -> crate::store::StoreResult<crate::store::Receipted<bool>> {
        self.inner.delete_workspace_for_project(r, p, w, rc).await
    }
}

#[tokio::test]
async fn test_server_backend_read_tree_spawn_isolation_context_and_panic_handling() {
    use jj_lib::backend::{CopyId, Tree, TreeValue};
    use jj_lib::repo_path::RepoPathComponentBuf;

    let meta = Arc::new(PooledMetadataStore::new(2, std::time::Duration::ZERO));
    let store = Arc::new(CompositeStore::with_config(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            validate_dependencies: false,
            ..Default::default()
        },
    ));
    store
        .register_repo_in_project("tree-iso-repo", Some("tree-iso-proj"), None)
        .await
        .unwrap();

    let backend = ServerBackend::new(store.clone(), "tree-iso-repo".to_string());
    assert_eq!(backend.concurrency(), 8);

    let fid = backend
        .write_file(
            RepoPath::from_internal_string("a.txt").unwrap(),
            &mut b"hello".as_slice(),
        )
        .await
        .unwrap();
    let tree = Tree::from_sorted_entries(vec![(
        RepoPathComponentBuf::new("a.txt".to_string()).unwrap(),
        TreeValue::File {
            id: fid,
            executable: false,
            copy_id: CopyId::placeholder(),
        },
    )]);
    let tree_id = backend.write_tree(RepoPath::root(), &tree).await.unwrap();

    // 1) Deadline and metrics propagate into the spawned read_tree task, and
    // `detached_cached_read_deadline` detaches only the deadline while keeping metrics.
    let metrics = crate::metrics::ServerMetrics::new();
    let dl = std::time::Instant::now() + std::time::Duration::from_secs(30);
    meta.reset_counters();
    let loaded = crate::resilience::with_rpc_context(
        Some(dl),
        Some(metrics.clone()),
        backend.read_tree(RepoPath::root(), &tree_id),
    )
    .await
    .unwrap();
    assert_eq!(loaded.entries().count(), 1);
    assert_eq!(*meta.observed_deadlines.lock().unwrap(), vec![Some(dl)]);
    assert_eq!(*meta.observed_metrics_present.lock().unwrap(), vec![true]);

    let detached_backend = ServerBackend::with_project(
        store.clone(),
        "tree-iso-repo".to_string(),
        "tree-iso-proj".to_string(),
    )
    .with_detached_cached_read_deadline(true);
    meta.reset_counters();
    let _ = crate::resilience::with_rpc_context(
        Some(dl),
        Some(metrics.clone()),
        detached_backend.read_tree(RepoPath::root(), &tree_id),
    )
    .await
    .unwrap();
    assert_eq!(*meta.observed_deadlines.lock().unwrap(), vec![None]);
    assert_eq!(*meta.observed_metrics_present.lock().unwrap(), vec![true]);

    // 2) Dropping a started `read_tree` future (deterministically paused at `tree_gate`) lets
    // the spawned fetch finish cleanly without dropping `MetadataStore::get_tree` mid-flight.
    meta.reset_counters();
    meta.tree_gate.arm();
    {
        let entered = meta.tree_gate.entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let mut fut = Box::pin(detached_backend.read_tree(RepoPath::root(), &tree_id));
        tokio::select! {
            biased;
            () = &mut entered => {}
            res = &mut fut => panic!("gated tree read should pause at tree_gate, got {res:?}"),
        }
        assert_eq!(meta.started_tree_reads(), 1);
    }
    meta.tree_gate.release();
    meta.wait_for_tree_reads_settled().await;
    assert_eq!(meta.completed_tree_reads(), 1);
    assert_eq!(meta.dropped_in_flight_tree_reads(), 0);

    // 3) Dropping a `read_tree` future while queued on `tree_read_slots` cancels before calling
    // `MetadataStore::get_tree`. Fill the 1-slot FIFO semaphore with `fut1` parked at `tree_gate`,
    // queue and drop `fut2`, release `fut1`, then run `fut3` to verify `fut2` never started.
    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let gated_backend = ServerBackend::with_project(
        store.clone(),
        "tree-iso-repo".to_string(),
        "tree-iso-proj".to_string(),
    )
    .with_tree_read_slots(slots.clone());
    meta.reset_counters();
    meta.tree_gate.arm();
    let entered = meta.tree_gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    let mut fut1 = Box::pin(gated_backend.read_tree(RepoPath::root(), &tree_id));
    tokio::select! {
        biased;
        () = &mut entered => {}
        res = &mut fut1 => panic!("first gated tree read must pause at tree_gate, got {res:?}"),
    }
    assert_eq!(slots.available_permits(), 0);
    assert_eq!(meta.started_tree_reads(), 1);
    {
        let mut fut2 = Box::pin(gated_backend.read_tree(RepoPath::root(), &tree_id));
        tokio::select! {
            biased;
            res = &mut fut2 => panic!("queued tree read must wait on semaphore slot, got {res:?}"),
            () = tokio::task::yield_now() => {}
        }
    }
    meta.tree_gate.release();
    fut1.await.unwrap();
    gated_backend
        .read_tree(RepoPath::root(), &tree_id)
        .await
        .unwrap();
    meta.wait_for_tree_reads_settled().await;
    assert_eq!(meta.started_tree_reads(), 2);
    assert_eq!(meta.completed_tree_reads(), 2);
    assert_eq!(meta.dropped_in_flight_tree_reads(), 0);
    assert_eq!(slots.available_permits(), 1);

    // 4) Attached AND detached panics inside the spawned `read_tree` task are caught in-task,
    // return `BackendError::Other(Backend)` when attached, record `panics_total`, and release
    // the semaphore permit without unwinding into the caller.
    let panic_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let panic_backend = ServerBackend::with_project(
        store.clone(),
        "tree-iso-repo".to_string(),
        "tree-iso-proj".to_string(),
    )
    .with_detached_cached_read_deadline(true)
    .with_tree_read_slots(panic_slots.clone());

    *meta.panic_on_tree_id.lock().unwrap() = Some(tree_id.as_bytes().to_vec());
    let panic_err = crate::resilience::with_rpc_context(
        None,
        Some(metrics.clone()),
        panic_backend.read_tree(RepoPath::root(), &tree_id),
    )
    .await
    .unwrap_err();
    *meta.panic_on_tree_id.lock().unwrap() = None;
    match panic_err {
        BackendError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::Backend(_))
                ),
                "expected StoreError::Backend on spawned panic, got {source:?}"
            );
        }
        other => panic!("expected BackendError::Other on spawned panic, got {other:?}"),
    }
    assert_eq!(metrics.snapshot().panics_total, 1);
    assert_eq!(panic_slots.available_permits(), 1);

    // Detached panic: caller drops `read_tree` while paused at `tree_gate`, then the task panics
    // after release. The in-task `catch_unwind` still increments `panics_total` and frees the slot.
    meta.tree_gate.arm();
    {
        let entered = meta.tree_gate.entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let mut fut = Box::pin(crate::resilience::with_rpc_context(
            None,
            Some(metrics.clone()),
            panic_backend.read_tree(RepoPath::root(), &tree_id),
        ));
        tokio::select! {
            biased;
            () = &mut entered => {}
            res = &mut fut => panic!("expected tree read to pause at tree_gate, got {res:?}"),
        }
        assert_eq!(panic_slots.available_permits(), 0);
    }
    *meta.panic_on_tree_id.lock().unwrap() = Some(tree_id.as_bytes().to_vec());
    meta.tree_gate.release();
    let permit = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        panic_slots.clone().acquire_owned(),
    )
    .await
    .expect("detached panicking tree read must release its semaphore permit")
    .unwrap();
    drop(permit);
    *meta.panic_on_tree_id.lock().unwrap() = None;
    meta.wait_for_tree_reads_settled().await;
    assert_eq!(metrics.snapshot().panics_total, 2);

    // 5) Non-Tokio fallback executes `read_tree` inline when no Tokio runtime is entered.
    let sync_meta = Arc::new(PooledMetadataStore::new(1, std::time::Duration::ZERO));
    let sync_store = Arc::new(CompositeStore::with_config(
        sync_meta,
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            validate_dependencies: false,
            ..Default::default()
        },
    ));
    sync_store
        .register_repo_in_project("sync-repo", Some("sync-proj"), None)
        .await
        .unwrap();
    let sync_backend =
        ServerBackend::with_project(sync_store, "sync-repo".to_string(), "sync-proj".to_string());
    let sync_tid = sync_backend
        .write_tree(RepoPath::root(), &tree)
        .await
        .unwrap();
    let count = std::thread::spawn(move || {
        futures::executor::block_on(sync_backend.read_tree(RepoPath::root(), &sync_tid))
            .unwrap()
            .entries()
            .count()
    })
    .join()
    .unwrap();
    assert_eq!(count, 1);
}

#[tokio::test]
async fn test_server_backend_read_commit_isolation_and_detached_timeout_caps() {
    use jj_lib::backend::{CopyId, Tree, TreeValue};
    use jj_lib::repo_path::RepoPathComponentBuf;

    let meta = Arc::new(PooledMetadataStore::new(2, std::time::Duration::ZERO));
    let store = Arc::new(CompositeStore::with_config(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            validate_dependencies: false,
            ..Default::default()
        },
    ));
    store
        .register_repo_in_project("commit-iso-repo", Some("commit-iso-proj"), None)
        .await
        .unwrap();

    let backend = ServerBackend::new(store.clone(), "commit-iso-repo".to_string());
    let fid = backend
        .write_file(
            RepoPath::from_internal_string("a.txt").unwrap(),
            &mut b"commit iso".as_slice(),
        )
        .await
        .unwrap();
    let tree = Tree::from_sorted_entries(vec![(
        RepoPathComponentBuf::new("a.txt".to_string()).unwrap(),
        TreeValue::File {
            id: fid,
            executable: false,
            copy_id: CopyId::placeholder(),
        },
    )]);
    let tree_id = backend.write_tree(RepoPath::root(), &tree).await.unwrap();
    let commit = Commit {
        parents: vec![CommitId::from_bytes(
            &jj_server_common::ROOT_COMMIT_ID_BYTES,
        )],
        predecessors: Vec::new(),
        root_tree: jj_lib::merge::Merge::resolved(tree_id.clone()),
        conflict_labels: jj_lib::merge::Merge::resolved(String::new()),
        change_id: ChangeId::from_bytes(&[0x55; jj_server_common::CHANGE_ID_LENGTH]),
        description: "isolated commit read\n".to_string(),
        author: Signature {
            name: "Alice".to_string(),
            email: "alice@example.com".to_string(),
            timestamp: Timestamp {
                timestamp: MillisSinceEpoch(1_700_000_000_000),
                tz_offset: 0,
            },
        },
        committer: Signature {
            name: "Alice".to_string(),
            email: "alice@example.com".to_string(),
            timestamp: Timestamp {
                timestamp: MillisSinceEpoch(1_700_000_000_000),
                tz_offset: 0,
            },
        },
        secure_sig: None,
    };
    let (commit_id, _) = backend.write_commit(commit, None).await.unwrap();

    // 1) Context propagation and detached deadline for `read_commit`.
    let metrics = crate::metrics::ServerMetrics::new();
    let dl = std::time::Instant::now() + std::time::Duration::from_secs(30);
    meta.reset_counters();
    let loaded = crate::resilience::with_rpc_context(
        Some(dl),
        Some(metrics.clone()),
        backend.read_commit(&commit_id),
    )
    .await
    .unwrap();
    assert_eq!(loaded.description, "isolated commit read\n");
    assert_eq!(*meta.observed_deadlines.lock().unwrap(), vec![Some(dl)]);
    assert_eq!(*meta.observed_metrics_present.lock().unwrap(), vec![true]);

    let detached_backend = ServerBackend::with_project(
        store.clone(),
        "commit-iso-repo".to_string(),
        "commit-iso-proj".to_string(),
    )
    .with_detached_cached_read_deadline(true);
    meta.reset_counters();
    let _ = crate::resilience::with_rpc_context(
        Some(dl),
        Some(metrics.clone()),
        detached_backend.read_commit(&commit_id),
    )
    .await
    .unwrap();
    assert_eq!(*meta.observed_deadlines.lock().unwrap(), vec![None]);
    assert_eq!(*meta.observed_metrics_present.lock().unwrap(), vec![true]);

    // 2) Dropping a started `read_commit` future lets `get_commit` finish cleanly with zero drops.
    meta.reset_counters();
    meta.commit_gate.arm();
    {
        let entered = meta.commit_gate.entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let mut fut = Box::pin(detached_backend.read_commit(&commit_id));
        tokio::select! {
            biased;
            () = &mut entered => {}
            res = &mut fut => panic!("gated commit read must pause at commit_gate, got {res:?}"),
        }
        assert_eq!(meta.started_commit_reads(), 1);
    }
    meta.commit_gate.release();
    meta.wait_for_reads_settled().await;
    assert_eq!(meta.completed_commit_reads(), 1);
    assert_eq!(meta.dropped_in_flight_commit_reads(), 0);

    // 3) Separate semaphores: saturating `commit_read_slots` never starves `read_tree`, and
    // saturating `tree_read_slots` never starves `read_commit`. Also verify FIFO queued-slot
    // cancellation on `commit_read_slots`.
    let tree_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let commit_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let split_backend = ServerBackend::with_project(
        store.clone(),
        "commit-iso-repo".to_string(),
        "commit-iso-proj".to_string(),
    )
    .with_tree_read_slots(tree_slots.clone())
    .with_commit_read_slots(commit_slots.clone());

    meta.reset_counters();
    meta.commit_gate.arm();
    let entered = meta.commit_gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    let mut c1 = Box::pin(split_backend.read_commit(&commit_id));
    tokio::select! {
        biased;
        () = &mut entered => {}
        res = &mut c1 => panic!("first commit read must pause at commit_gate, got {res:?}"),
    }
    assert_eq!(commit_slots.available_permits(), 0);

    // `read_tree` succeeds immediately even while `commit_read_slots` is completely saturated.
    let tree_while_commits_full = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        split_backend.read_tree(RepoPath::root(), &tree_id),
    )
    .await
    .expect("saturating commit_read_slots must not starve read_tree")
    .unwrap();
    assert_eq!(tree_while_commits_full.entries().count(), 1);

    // Queue and drop `c2` behind `c1` on `commit_read_slots`, then release `c1` and run `c3`.
    {
        let mut c2 = Box::pin(split_backend.read_commit(&commit_id));
        tokio::select! {
            biased;
            res = &mut c2 => panic!("queued commit read must wait on commit_read_slots, got {res:?}"),
            () = tokio::task::yield_now() => {}
        }
    }
    meta.commit_gate.release();
    c1.await.unwrap();
    split_backend.read_commit(&commit_id).await.unwrap();
    meta.wait_for_reads_settled().await;
    assert_eq!(meta.started_commit_reads(), 2);
    assert_eq!(meta.completed_commit_reads(), 2);
    assert_eq!(meta.dropped_in_flight_commit_reads(), 0);
    assert_eq!(commit_slots.available_permits(), 1);

    // Conversely, saturating `tree_read_slots` never starves `read_commit`.
    let held_tree_slot = tree_slots.clone().acquire_owned().await.unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        split_backend.read_commit(&commit_id),
    )
    .await
    .expect("saturating tree_read_slots must not starve read_commit")
    .unwrap();
    drop(held_tree_slot);

    // 4) Stalled detached `read_tree` and `read_commit` time out cleanly at `detached_read_timeout`
    // and release their semaphore permits (both attached and caller-dropped), and `acquire_read_slot`
    // is likewise bounded by `detached_read_timeout` (not an expired caller deadline).
    let timeout_tree_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let timeout_commit_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let timeout_backend = ServerBackend::with_project(
        store.clone(),
        "commit-iso-repo".to_string(),
        "commit-iso-proj".to_string(),
    )
    .with_detached_cached_read_deadline(true)
    .with_tree_read_slots(timeout_tree_slots.clone())
    .with_commit_read_slots(timeout_commit_slots.clone())
    .with_detached_read_timeout(std::time::Duration::from_millis(50));

    // 4a) Attached stalled detached `read_tree` -> StoreError::Unavailable, permit released.
    meta.tree_gate.arm();
    let tree_timeout_err = timeout_backend
        .read_tree(RepoPath::root(), &tree_id)
        .await
        .unwrap_err();
    match tree_timeout_err {
        BackendError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::Unavailable(_))
                ),
                "expected StoreError::Unavailable on detached read_tree timeout, got {source:?}"
            );
        }
        other => panic!("expected BackendError::Other on detached timeout, got {other:?}"),
    }
    assert_eq!(timeout_tree_slots.available_permits(), 1);
    meta.wait_for_reads_settled().await;

    // 4b) Caller-dropped stalled detached `read_tree` still times out and releases its permit
    // without `tree_gate` ever being released.
    {
        let entered = meta.tree_gate.entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let mut fut = Box::pin(timeout_backend.read_tree(RepoPath::root(), &tree_id));
        tokio::select! {
            biased;
            () = &mut entered => {}
            res = &mut fut => panic!("expected tree read to stall at tree_gate, got {res:?}"),
        }
        assert_eq!(timeout_tree_slots.available_permits(), 0);
    }
    let freed = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        timeout_tree_slots.clone().acquire_owned(),
    )
    .await
    .expect("orphaned stalled read_tree must time out and release its semaphore permit")
    .unwrap();
    drop(freed);
    meta.wait_for_reads_settled().await;
    meta.tree_gate.release();

    // 4c) Attached stalled detached `read_commit` -> StoreError::Unavailable, permit released.
    meta.commit_gate.arm();
    let commit_timeout_err = timeout_backend.read_commit(&commit_id).await.unwrap_err();
    match commit_timeout_err {
        BackendError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::Unavailable(_))
                ),
                "expected StoreError::Unavailable on detached read_commit timeout, got {source:?}"
            );
        }
        other => panic!("expected BackendError::Other on detached commit timeout, got {other:?}"),
    }
    assert_eq!(timeout_commit_slots.available_permits(), 1);
    meta.wait_for_reads_settled().await;
    meta.commit_gate.release();

    // 4d) Saturated slot wait under `detached_cached_read_deadline = true` with an already-expired
    // caller deadline does NOT fail immediately on the caller's deadline; instead it waits up to
    // `detached_read_timeout` and fails with `StoreError::Unavailable`.
    let held_for_slot_cap = timeout_tree_slots.clone().acquire_owned().await.unwrap();
    let expired = std::time::Instant::now()
        .checked_sub(std::time::Duration::from_secs(1))
        .unwrap_or_else(std::time::Instant::now);
    let slot_start = std::time::Instant::now();
    let slot_err = crate::resilience::with_rpc_deadline(
        Some(expired),
        timeout_backend.read_tree(RepoPath::root(), &tree_id),
    )
    .await
    .unwrap_err();
    assert!(
        slot_start.elapsed() >= std::time::Duration::from_millis(35),
        "detached slot wait must use detached_read_timeout rather than caller's expired deadline"
    );
    match slot_err {
        BackendError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::Unavailable(_))
                ),
                "expected StoreError::Unavailable on detached slot timeout, got {source:?}"
            );
        }
        other => panic!("expected BackendError::Other on detached slot timeout, got {other:?}"),
    }
    drop(held_for_slot_cap);

    // 4e) Non-detached `deadline == Some(d)` bounds stalled reads via `timeout_at` with
    // `StoreError::DeadlineExceeded` and releases the semaphore permit.
    let dl_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let dl_backend = ServerBackend::with_project(
        store.clone(),
        "commit-iso-repo".to_string(),
        "commit-iso-proj".to_string(),
    )
    .with_tree_read_slots(dl_slots.clone());
    meta.tree_gate.arm();
    let short_dl = std::time::Instant::now() + std::time::Duration::from_millis(50);
    let dl_err = crate::resilience::with_rpc_deadline(
        Some(short_dl),
        dl_backend.read_tree(RepoPath::root(), &tree_id),
    )
    .await
    .unwrap_err();
    match dl_err {
        BackendError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::DeadlineExceeded(_))
                ),
                "expected StoreError::DeadlineExceeded on RPC deadline timeout, got {source:?}"
            );
        }
        other => panic!("expected BackendError::Other on RPC deadline timeout, got {other:?}"),
    }
    assert_eq!(dl_slots.available_permits(), 1);
    meta.wait_for_reads_settled().await;
    meta.tree_gate.release();

    // 5) Detached panic in `read_commit` is caught in-task, increments `panics_total`, and
    // releases its semaphore permit.
    let panic_commit_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let panic_commit_backend = ServerBackend::with_project(
        store.clone(),
        "commit-iso-repo".to_string(),
        "commit-iso-proj".to_string(),
    )
    .with_detached_cached_read_deadline(true)
    .with_commit_read_slots(panic_commit_slots.clone());
    meta.commit_gate.arm();
    {
        let entered = meta.commit_gate.entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let mut fut = Box::pin(crate::resilience::with_rpc_context(
            None,
            Some(metrics.clone()),
            panic_commit_backend.read_commit(&commit_id),
        ));
        tokio::select! {
            biased;
            () = &mut entered => {}
            res = &mut fut => panic!("expected commit read to pause at commit_gate, got {res:?}"),
        }
        assert_eq!(panic_commit_slots.available_permits(), 0);
    }
    *meta.panic_on_commit_id.lock().unwrap() = Some(commit_id.as_bytes().to_vec());
    meta.commit_gate.release();
    let permit = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        panic_commit_slots.clone().acquire_owned(),
    )
    .await
    .expect("detached panicking commit read must release its semaphore permit")
    .unwrap();
    drop(permit);
    *meta.panic_on_commit_id.lock().unwrap() = None;
    meta.wait_for_reads_settled().await;
    assert_eq!(metrics.snapshot().panics_total, 1);

    // 6) Non-Tokio fallback executes `read_commit` inline when no Tokio runtime is entered.
    let sync_backend = ServerBackend::with_project(
        store.clone(),
        "commit-iso-repo".to_string(),
        "commit-iso-proj".to_string(),
    );
    let sync_cid = commit_id.clone();
    let desc = std::thread::spawn(move || {
        futures::executor::block_on(sync_backend.read_commit(&sync_cid))
            .unwrap()
            .description
    })
    .join()
    .unwrap();
    assert_eq!(desc, "isolated commit read\n");
}

#[tokio::test]
async fn test_server_op_store_read_operation_spawn_isolation_timeout_and_panic_handling() {
    use jj_lib::backend::{CopyId, Tree, TreeValue};
    use jj_lib::repo_path::RepoPathComponentBuf;

    let meta = Arc::new(PooledMetadataStore::new(2, std::time::Duration::ZERO));
    let store = Arc::new(CompositeStore::with_config(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            validate_dependencies: false,
            ..Default::default()
        },
    ));
    store
        .register_repo_in_project("op-iso-repo", Some("op-iso-proj"), None)
        .await
        .unwrap();

    let make_op = |desc: &str| {
        let proto = ProtoOperation {
            view_id: jj_server_common::ROOT_VIEW_ID_BYTES.to_vec(),
            parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
            metadata: Some(jj_server_common::op_store::OperationMetadata {
                start_time_millis: 1,
                end_time_millis: 2,
                description: desc.to_string(),
                hostname: String::new(),
                username: String::new(),
                is_snapshot: false,
                workspace_name: None,
                attributes: HashMap::new(),
            }),
            commit_predecessors: vec![],
            commit_predecessors_set: true,
        };
        let id = hash_operation(&proto).unwrap();
        (OperationId::from_bytes(&id), id, proto)
    };

    let (op_id_1, op_bytes_1, op_proto_1) = make_op("op-iso-1");
    let (op_id_2, op_bytes_2, op_proto_2) = make_op("op-iso-2");
    let (op_id_3, op_bytes_3, op_proto_3) = make_op("op-iso-3");
    for (id_bytes, proto) in [
        (&op_bytes_1, &op_proto_1),
        (&op_bytes_2, &op_proto_2),
        (&op_bytes_3, &op_proto_3),
    ] {
        store
            .put_operation_for_project("op-iso-repo", "op-iso-proj", id_bytes, proto)
            .await
            .unwrap();
    }

    // 1) RPC deadline and metrics propagate into spawned `read_operation` for both pinned-project
    // and unpinned `ServerOpStore` instances.
    let metrics = crate::metrics::ServerMetrics::new();
    let dl = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let pinned_op_store = ServerOpStore::with_project_id(
        store.clone(),
        "op-iso-repo".to_string(),
        "op-iso-proj".to_string(),
    );
    meta.reset_counters();
    let op1 = crate::resilience::with_rpc_context(
        Some(dl),
        Some(metrics.clone()),
        pinned_op_store.read_operation(&op_id_1),
    )
    .await
    .unwrap();
    assert_eq!(op1.metadata.description, "op-iso-1");
    assert_eq!(*meta.observed_deadlines.lock().unwrap(), vec![Some(dl)]);
    assert_eq!(*meta.observed_metrics_present.lock().unwrap(), vec![true]);

    let unpinned_op_store = ServerOpStore::new(store.clone(), "op-iso-repo".to_string());
    meta.reset_counters();
    let op2 = crate::resilience::with_rpc_context(
        Some(dl),
        Some(metrics.clone()),
        unpinned_op_store.read_operation(&op_id_2),
    )
    .await
    .unwrap();
    assert_eq!(op2.metadata.description, "op-iso-2");
    assert_eq!(*meta.observed_deadlines.lock().unwrap(), vec![Some(dl)]);
    assert_eq!(*meta.observed_metrics_present.lock().unwrap(), vec![true]);

    // 2) Dropping a started `read_operation` future lets `get_operation_for_project` finish
    // cleanly without dropping the DB future mid-flight.
    let drop_op_store = ServerOpStore::with_project_id(
        store.clone(),
        "op-iso-repo".to_string(),
        "op-iso-proj".to_string(),
    );
    meta.reset_counters();
    meta.op_gate.arm();
    {
        let entered = meta.op_gate.entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let mut fut = Box::pin(drop_op_store.read_operation(&op_id_1));
        tokio::select! {
            biased;
            () = &mut entered => {}
            res = &mut fut => panic!("gated op read must pause at op_gate, got {res:?}"),
        }
        assert_eq!(meta.started_op_reads(), 1);
    }
    meta.op_gate.release();
    meta.wait_for_reads_settled().await;
    assert_eq!(meta.completed_op_reads(), 1);
    assert_eq!(meta.dropped_in_flight_op_reads(), 0);

    // 3) Queued-slot cancellation on `op_read_slots` (FIFO proof using distinct op IDs so
    // `operation_cache` never intercepts) AND separate-semaphore non-starvation against
    // `read_tree` and `read_commit`.
    let op_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let gated_op_store = ServerOpStore::with_project_id(
        store.clone(),
        "op-iso-repo".to_string(),
        "op-iso-proj".to_string(),
    )
    .with_op_read_slots(op_slots.clone());

    let backend = ServerBackend::with_project(
        store.clone(),
        "op-iso-repo".to_string(),
        "op-iso-proj".to_string(),
    );
    let fid = backend
        .write_file(
            RepoPath::from_internal_string("f.txt").unwrap(),
            &mut b"ok".as_slice(),
        )
        .await
        .unwrap();
    let tree = Tree::from_sorted_entries(vec![(
        RepoPathComponentBuf::new("f.txt".to_string()).unwrap(),
        TreeValue::File {
            id: fid,
            executable: false,
            copy_id: CopyId::placeholder(),
        },
    )]);
    let tree_id = backend.write_tree(RepoPath::root(), &tree).await.unwrap();
    let (commit_id, _) = backend
        .write_commit(
            Commit {
                parents: vec![CommitId::from_bytes(
                    &jj_server_common::ROOT_COMMIT_ID_BYTES,
                )],
                predecessors: Vec::new(),
                root_tree: jj_lib::merge::Merge::resolved(tree_id.clone()),
                conflict_labels: jj_lib::merge::Merge::resolved(String::new()),
                change_id: ChangeId::from_bytes(&[0x66; jj_server_common::CHANGE_ID_LENGTH]),
                description: "op non-starvation\n".to_string(),
                author: Signature {
                    name: "Alice".to_string(),
                    email: "alice@example.com".to_string(),
                    timestamp: Timestamp {
                        timestamp: MillisSinceEpoch(1_700_000_000_000),
                        tz_offset: 0,
                    },
                },
                committer: Signature {
                    name: "Alice".to_string(),
                    email: "alice@example.com".to_string(),
                    timestamp: Timestamp {
                        timestamp: MillisSinceEpoch(1_700_000_000_000),
                        tz_offset: 0,
                    },
                },
                secure_sig: None,
            },
            None,
        )
        .await
        .unwrap();

    meta.reset_counters();
    meta.op_gate.arm();
    let entered = meta.op_gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    let mut o1 = Box::pin(gated_op_store.read_operation(&op_id_1));
    tokio::select! {
        biased;
        () = &mut entered => {}
        res = &mut o1 => panic!("first op read must pause at op_gate, got {res:?}"),
    }
    assert_eq!(op_slots.available_permits(), 0);

    // Saturating `op_read_slots` must never starve `read_tree` or `read_commit`.
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        backend.read_tree(RepoPath::root(), &tree_id).await.unwrap();
        backend.read_commit(&commit_id).await.unwrap();
    })
    .await
    .expect("saturating op_read_slots must not starve read_tree or read_commit");

    // Queue and drop `o2` behind `o1`, then release `o1` and read distinct `op_id_3`.
    {
        let mut o2 = Box::pin(gated_op_store.read_operation(&op_id_2));
        tokio::select! {
            biased;
            res = &mut o2 => panic!("queued op read must wait on op_read_slots, got {res:?}"),
            () = tokio::task::yield_now() => {}
        }
    }
    meta.op_gate.release();
    o1.await.unwrap();
    gated_op_store.read_operation(&op_id_3).await.unwrap();
    meta.wait_for_reads_settled().await;
    assert_eq!(meta.started_op_reads(), 2);
    assert_eq!(meta.completed_op_reads(), 2);
    assert_eq!(meta.dropped_in_flight_op_reads(), 0);
    assert_eq!(op_slots.available_permits(), 1);

    // 4) Stalled `read_operation` times out cleanly under both `detached_read_timeout` (when
    // RPC_DEADLINE is unset, attached and caller-dropped) and active `RPC_DEADLINE`, releasing
    // its semaphore permit in every case.
    let timeout_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let timeout_op_store = ServerOpStore::with_project_id(
        store.clone(),
        "op-iso-repo".to_string(),
        "op-iso-proj".to_string(),
    )
    .with_op_read_slots(timeout_slots.clone())
    .with_detached_read_timeout(std::time::Duration::from_millis(50));

    meta.op_gate.arm();
    let detached_err = timeout_op_store.read_operation(&op_id_1).await.unwrap_err();
    match detached_err {
        OpStoreError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::Unavailable(_))
                ),
                "expected StoreError::Unavailable on detached op read timeout, got {source:?}"
            );
        }
        other => panic!("expected OpStoreError::Other on detached op timeout, got {other:?}"),
    }
    assert_eq!(timeout_slots.available_permits(), 1);
    meta.wait_for_reads_settled().await;

    // Caller-dropped stalled `read_operation` also times out and releases its permit.
    {
        let entered = meta.op_gate.entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let mut fut = Box::pin(timeout_op_store.read_operation(&op_id_1));
        tokio::select! {
            biased;
            () = &mut entered => {}
            res = &mut fut => panic!("expected op read to stall at op_gate, got {res:?}"),
        }
        assert_eq!(timeout_slots.available_permits(), 0);
    }
    let freed = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        timeout_slots.clone().acquire_owned(),
    )
    .await
    .expect("orphaned stalled read_operation must time out and release its semaphore permit")
    .unwrap();
    drop(freed);
    meta.wait_for_reads_settled().await;

    // Active `RPC_DEADLINE` bounds stalled `read_operation` with `DeadlineExceeded`.
    let short_dl = std::time::Instant::now() + std::time::Duration::from_millis(50);
    let dl_err = crate::resilience::with_rpc_deadline(
        Some(short_dl),
        timeout_op_store.read_operation(&op_id_1),
    )
    .await
    .unwrap_err();
    match dl_err {
        OpStoreError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::DeadlineExceeded(_))
                ),
                "expected StoreError::DeadlineExceeded on op read deadline, got {source:?}"
            );
        }
        other => panic!("expected OpStoreError::Other on op deadline, got {other:?}"),
    }
    assert_eq!(timeout_slots.available_permits(), 1);
    meta.wait_for_reads_settled().await;
    meta.op_gate.release();

    // 5) Attached AND detached panics in `read_operation` are caught in-task, increment
    // `panics_total`, and release the semaphore permit.
    let panic_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let panic_op_store = ServerOpStore::with_project_id(
        store.clone(),
        "op-iso-repo".to_string(),
        "op-iso-proj".to_string(),
    )
    .with_op_read_slots(panic_slots.clone());

    *meta.panic_on_op_id.lock().unwrap() = Some(op_bytes_1.clone());
    let panic_err = crate::resilience::with_rpc_context(
        None,
        Some(metrics.clone()),
        panic_op_store.read_operation(&op_id_1),
    )
    .await
    .unwrap_err();
    *meta.panic_on_op_id.lock().unwrap() = None;
    match panic_err {
        OpStoreError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::Backend(_))
                ),
                "expected StoreError::Backend on spawned op read panic, got {source:?}"
            );
        }
        other => panic!("expected OpStoreError::Other on spawned op panic, got {other:?}"),
    }
    assert_eq!(metrics.snapshot().panics_total, 1);
    assert_eq!(panic_slots.available_permits(), 1);

    meta.op_gate.arm();
    {
        let entered = meta.op_gate.entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let mut fut = Box::pin(crate::resilience::with_rpc_context(
            None,
            Some(metrics.clone()),
            panic_op_store.read_operation(&op_id_2),
        ));
        tokio::select! {
            biased;
            () = &mut entered => {}
            res = &mut fut => panic!("expected op read to pause at op_gate, got {res:?}"),
        }
        assert_eq!(panic_slots.available_permits(), 0);
    }
    *meta.panic_on_op_id.lock().unwrap() = Some(op_bytes_2.clone());
    meta.op_gate.release();
    let permit = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        panic_slots.clone().acquire_owned(),
    )
    .await
    .expect("detached panicking op read must release its semaphore permit")
    .unwrap();
    drop(permit);
    *meta.panic_on_op_id.lock().unwrap() = None;
    meta.wait_for_reads_settled().await;
    assert_eq!(metrics.snapshot().panics_total, 2);

    // 6) Non-Tokio fallback executes `read_operation` inline when no Tokio runtime is entered.
    let sync_op_store =
        ServerOpStore::with_project_id(store, "op-iso-repo".to_string(), "op-iso-proj".to_string());
    let sync_oid = op_id_3.clone();
    let desc = std::thread::spawn(move || {
        futures::executor::block_on(sync_op_store.read_operation(&sync_oid))
            .unwrap()
            .metadata
            .description
    })
    .join()
    .unwrap();
    assert_eq!(desc, "op-iso-3");
}

#[tokio::test(start_paused = true)]
async fn test_isolated_metadata_read_single_detached_deadline() {
    use jj_lib::backend::{CopyId, Tree, TreeValue};
    use jj_lib::repo_path::RepoPathComponentBuf;

    // DetachedCap shares a single absolute `tokio::time::Instant` deadline across slot
    // acquisition and fetch: under Tokio's paused virtual clock, holding the slot for 100ms +
    // a 150ms fetch deterministically enters `get_tree` at t=100ms and times out at t=200ms
    // even though each phase alone is shorter than the 200ms cap.
    let delayed_meta = Arc::new(PooledMetadataStore::new(
        2,
        std::time::Duration::from_millis(150),
    ));
    let delayed_store = Arc::new(CompositeStore::with_config(
        delayed_meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            validate_dependencies: false,
            ..Default::default()
        },
    ));
    delayed_store
        .register_repo_in_project("cap-repo", Some("cap-proj"), None)
        .await
        .unwrap();

    let seed_backend = ServerBackend::with_project(
        delayed_store.clone(),
        "cap-repo".to_string(),
        "cap-proj".to_string(),
    );
    let fid = seed_backend
        .write_file(
            RepoPath::from_internal_string("a.txt").unwrap(),
            &mut b"deadline-cap".as_slice(),
        )
        .await
        .unwrap();
    let tree = Tree::from_sorted_entries(vec![(
        RepoPathComponentBuf::new("a.txt".to_string()).unwrap(),
        TreeValue::File {
            id: fid,
            executable: false,
            copy_id: CopyId::placeholder(),
        },
    )]);
    let tree_id = seed_backend
        .write_tree(RepoPath::root(), &tree)
        .await
        .unwrap();

    let cap_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let cap_backend = ServerBackend::with_project(
        delayed_store.clone(),
        "cap-repo".to_string(),
        "cap-proj".to_string(),
    )
    .with_detached_cached_read_deadline(true)
    .with_tree_read_slots(cap_slots.clone())
    .with_detached_read_timeout(std::time::Duration::from_millis(200));

    delayed_meta.reset_counters();
    let held_slot = cap_slots.clone().acquire_owned().await.unwrap();
    let start = tokio::time::Instant::now();
    let release_handle = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        drop(held_slot);
    });
    let err = cap_backend
        .read_tree(RepoPath::root(), &tree_id)
        .await
        .unwrap_err();
    let elapsed = start.elapsed();
    release_handle.await.unwrap();
    match err {
        BackendError::Other(source) => {
            assert!(
                matches!(
                    source.downcast_ref::<StoreError>(),
                    Some(StoreError::Unavailable(_))
                ),
                "expected StoreError::Unavailable on combined detached cap, got {source:?}"
            );
        }
        other => panic!("expected BackendError::Other on combined detached cap, got {other:?}"),
    }
    assert_eq!(elapsed, std::time::Duration::from_millis(200));
    assert_eq!(cap_slots.available_permits(), 1);
    delayed_meta.wait_for_reads_settled().await;
    assert_eq!(delayed_meta.started_tree_reads(), 1);
}

#[tokio::test]
async fn test_isolated_metadata_read_cold_init_cancel() {
    use jj_lib::backend::{CopyId, Tree, TreeValue};
    use jj_lib::repo_path::RepoPathComponentBuf;

    // Dropping a cold unpinned `read_tree`, `read_commit`, or `read_operation` while paused
    // in `get_repo_project_id` lets the repo lookup finish cleanly and skips the second DB call.
    let meta = Arc::new(PooledMetadataStore::new(2, std::time::Duration::ZERO));
    let store = Arc::new(CompositeStore::with_config(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            inline_blob_threshold: 0,
            validate_dependencies: false,
            ..Default::default()
        },
    ));
    store
        .register_repo_in_project("cold-repo", Some("cold-proj"), None)
        .await
        .unwrap();

    let init_backend = ServerBackend::with_project(
        store.clone(),
        "cold-repo".to_string(),
        "cold-proj".to_string(),
    );
    let cold_fid = init_backend
        .write_file(
            RepoPath::from_internal_string("a.txt").unwrap(),
            &mut b"cold-cancel".as_slice(),
        )
        .await
        .unwrap();
    let cold_sym_id = init_backend
        .write_symlink(
            RepoPath::from_internal_string("link").unwrap(),
            "target/cold-cancel",
        )
        .await
        .unwrap();
    let cold_tree = Tree::from_sorted_entries(vec![(
        RepoPathComponentBuf::new("a.txt".to_string()).unwrap(),
        TreeValue::File {
            id: cold_fid.clone(),
            executable: false,
            copy_id: CopyId::placeholder(),
        },
    )]);
    let cold_tree_id = init_backend
        .write_tree(RepoPath::root(), &cold_tree)
        .await
        .unwrap();
    let (cold_commit_id, _) = init_backend
        .write_commit(
            Commit {
                parents: vec![CommitId::from_bytes(
                    &jj_server_common::ROOT_COMMIT_ID_BYTES,
                )],
                predecessors: Vec::new(),
                root_tree: jj_lib::merge::Merge::resolved(cold_tree_id.clone()),
                conflict_labels: jj_lib::merge::Merge::resolved(String::new()),
                change_id: ChangeId::from_bytes(&[0x77; jj_server_common::CHANGE_ID_LENGTH]),
                description: "cold cancel\n".to_string(),
                author: Signature {
                    name: "Alice".to_string(),
                    email: "alice@example.com".to_string(),
                    timestamp: Timestamp {
                        timestamp: MillisSinceEpoch(1_700_000_000_000),
                        tz_offset: 0,
                    },
                },
                committer: Signature {
                    name: "Alice".to_string(),
                    email: "alice@example.com".to_string(),
                    timestamp: Timestamp {
                        timestamp: MillisSinceEpoch(1_700_000_000_000),
                        tz_offset: 0,
                    },
                },
                secure_sig: None,
            },
            None,
        )
        .await
        .unwrap();
    let cold_op_proto = ProtoOperation {
        view_id: jj_server_common::ROOT_VIEW_ID_BYTES.to_vec(),
        parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        metadata: None,
        commit_predecessors: vec![],
        commit_predecessors_set: true,
    };
    let cold_op_bytes = hash_operation(&cold_op_proto).unwrap();
    store
        .put_operation_for_project("cold-repo", "cold-proj", &cold_op_bytes, &cold_op_proto)
        .await
        .unwrap();
    let cold_op_id = OperationId::from_bytes(&cold_op_bytes);

    // 2a) Cold `read_tree` cancelled during `resolve_repo_project` skips `get_tree`.
    let tree_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let cold_tree_backend = ServerBackend::new(store.clone(), "cold-repo".to_string())
        .with_tree_read_slots(tree_slots.clone());
    meta.reset_counters();
    meta.repo_lookup_gate.arm();
    {
        let entered = meta.repo_lookup_gate.entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let mut fut = Box::pin(cold_tree_backend.read_tree(RepoPath::root(), &cold_tree_id));
        tokio::select! {
            biased;
            () = &mut entered => {}
            res = &mut fut => panic!("cold read_tree must pause at repo_lookup_gate, got {res:?}"),
        }
        assert_eq!(tree_slots.available_permits(), 0);
    }
    meta.repo_lookup_gate.release();
    let p = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        tree_slots.clone().acquire_owned(),
    )
    .await
    .expect("cold cancelled read_tree must release semaphore slot")
    .unwrap();
    drop(p);
    assert_eq!(meta.started_tree_reads(), 0);

    // 2b) Cold `read_commit` cancelled during `resolve_repo_project` skips `get_commit`.
    let commit_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let cold_commit_backend = ServerBackend::new(store.clone(), "cold-repo".to_string())
        .with_commit_read_slots(commit_slots.clone());
    meta.reset_counters();
    meta.repo_lookup_gate.arm();
    {
        let entered = meta.repo_lookup_gate.entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let mut fut = Box::pin(cold_commit_backend.read_commit(&cold_commit_id));
        tokio::select! {
            biased;
            () = &mut entered => {}
            res = &mut fut => panic!("cold read_commit must pause at repo_lookup_gate, got {res:?}"),
        }
        assert_eq!(commit_slots.available_permits(), 0);
    }
    meta.repo_lookup_gate.release();
    let p = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        commit_slots.clone().acquire_owned(),
    )
    .await
    .expect("cold cancelled read_commit must release semaphore slot")
    .unwrap();
    drop(p);
    assert_eq!(meta.started_commit_reads(), 0);

    // 2c) Cold unpinned `read_operation` cancelled during `ensure_repo_registered` skips `get_operation`.
    let op_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let cold_op_store = ServerOpStore::new(store.clone(), "cold-repo".to_string())
        .with_op_read_slots(op_slots.clone());
    meta.reset_counters();
    meta.repo_lookup_gate.arm();
    {
        let entered = meta.repo_lookup_gate.entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let mut fut = Box::pin(cold_op_store.read_operation(&cold_op_id));
        tokio::select! {
            biased;
            () = &mut entered => {}
            res = &mut fut => panic!("cold read_operation must pause at repo_lookup_gate, got {res:?}"),
        }
        assert_eq!(op_slots.available_permits(), 0);
    }
    meta.repo_lookup_gate.release();
    let p = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        op_slots.clone().acquire_owned(),
    )
    .await
    .expect("cold cancelled read_operation must release semaphore slot")
    .unwrap();
    drop(p);
    assert_eq!(meta.started_op_reads(), 0);

    // 2d) Cold `read_file` cancelled during `resolve_repo_project` skips `get_blob_record`.
    let file_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let cold_file_backend = ServerBackend::new(store.clone(), "cold-repo".to_string())
        .with_file_read_slots(file_slots.clone());
    meta.reset_counters();
    meta.repo_lookup_gate.arm();
    {
        let entered = meta.repo_lookup_gate.entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let mut fut = Box::pin(
            cold_file_backend
                .read_file(RepoPath::from_internal_string("a.txt").unwrap(), &cold_fid),
        );
        tokio::select! {
            biased;
            () = &mut entered => {}
            res = &mut fut => panic!(
                "cold read_file must pause at repo_lookup_gate, got err={:?}",
                res.err()
            ),
        }
        assert_eq!(file_slots.available_permits(), 0);
    }
    meta.repo_lookup_gate.release();
    let p = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        file_slots.clone().acquire_owned(),
    )
    .await
    .expect("cold cancelled read_file must release semaphore slot")
    .unwrap();
    drop(p);
    assert_eq!(meta.started_blob_reads(), 0);

    // 2e) Cold `read_symlink` cancelled during `resolve_repo_project` skips `get_symlink`.
    let symlink_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let cold_symlink_backend = ServerBackend::new(store, "cold-repo".to_string())
        .with_symlink_read_slots(symlink_slots.clone());
    meta.reset_counters();
    meta.repo_lookup_gate.arm();
    {
        let entered = meta.repo_lookup_gate.entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let mut fut = Box::pin(cold_symlink_backend.read_symlink(
            RepoPath::from_internal_string("link").unwrap(),
            &cold_sym_id,
        ));
        tokio::select! {
            biased;
            () = &mut entered => {}
            res = &mut fut => panic!("cold read_symlink must pause at repo_lookup_gate, got {res:?}"),
        }
        assert_eq!(symlink_slots.available_permits(), 0);
    }
    meta.repo_lookup_gate.release();
    let p = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        symlink_slots.clone().acquire_owned(),
    )
    .await
    .expect("cold cancelled read_symlink must release semaphore slot")
    .unwrap();
    drop(p);
    assert_eq!(meta.started_symlink_reads(), 0);
}

#[tokio::test]
async fn test_server_backend_read_file_and_read_symlink_spawn_isolation() {
    use bytes::Bytes;
    use futures::AsyncReadExt as _;
    use jj_lib::backend::{CopyId, FileId, Tree, TreeValue};
    use jj_lib::repo_path::RepoPathComponentBuf;
    use tokio::sync::mpsc;

    use crate::store::{BlobRecord, BlobStore, StoreResult};

    struct GatedBlobStore {
        inner: MemoryBlobStore,
        stream_open_gate: ReadGate,
    }

    #[async_trait]
    impl BlobStore for GatedBlobStore {
        fn location_id(&self) -> &str {
            "gated-mem"
        }

        async fn put_blob(&self, blob_id: &[u8], data: Bytes) -> StoreResult<()> {
            self.inner.put_blob(blob_id, data).await
        }

        async fn get_blob(&self, blob_id: &[u8]) -> StoreResult<Option<Bytes>> {
            self.inner.get_blob(blob_id).await
        }

        async fn get_blob_range(
            &self,
            blob_id: &[u8],
            offset: u64,
            length: Option<u64>,
        ) -> StoreResult<Option<Bytes>> {
            self.inner.get_blob_range(blob_id, offset, length).await
        }

        async fn get_blob_range_stream(
            self: Arc<Self>,
            record: BlobRecord,
            offset: u64,
            length: Option<u64>,
        ) -> StoreResult<Option<mpsc::Receiver<StoreResult<Bytes>>>> {
            self.stream_open_gate.wait_if_armed().await;
            let Some(bytes) = self
                .inner
                .get_blob_range(&record.blob_id, offset, length)
                .await?
            else {
                return Ok(None);
            };
            let (tx, rx) = mpsc::channel(4);
            if !bytes.is_empty() {
                let _ = tx.send(Ok(bytes)).await;
            }
            Ok(Some(rx))
        }
    }

    let meta = Arc::new(PooledMetadataStore::new(1, std::time::Duration::ZERO));
    let blobs = Arc::new(GatedBlobStore {
        inner: MemoryBlobStore::new(),
        stream_open_gate: ReadGate::new(),
    });
    let store = Arc::new(CompositeStore::with_config(
        meta.clone(),
        blobs.clone(),
        CompositeStoreConfig {
            inline_blob_threshold: 16,
            validate_dependencies: false,
            ..Default::default()
        },
    ));
    store
        .register_repo_in_project("fs-iso-repo", Some("fs-iso-proj"), None)
        .await
        .unwrap();

    let seed = ServerBackend::with_project(
        store.clone(),
        "fs-iso-repo".to_string(),
        "fs-iso-proj".to_string(),
    );
    let inline_fid = seed
        .write_file(
            RepoPath::from_internal_string("inline.txt").unwrap(),
            &mut b"inline-ok".as_slice(),
        )
        .await
        .unwrap();
    let external_payload = b"external-blob-payload-exceeding-16-bytes";
    let external_fid = seed
        .write_file(
            RepoPath::from_internal_string("ext.txt").unwrap(),
            &mut external_payload.as_slice(),
        )
        .await
        .unwrap();
    let empty_fid = seed
        .write_file(
            RepoPath::from_internal_string("empty.txt").unwrap(),
            &mut b"".as_slice(),
        )
        .await
        .unwrap();
    let sym_id = seed
        .write_symlink(
            RepoPath::from_internal_string("sym").unwrap(),
            "dir/target.txt",
        )
        .await
        .unwrap();
    let tree = Tree::from_sorted_entries(vec![(
        RepoPathComponentBuf::new("inline.txt".to_string()).unwrap(),
        TreeValue::File {
            id: inline_fid.clone(),
            executable: false,
            copy_id: CopyId::placeholder(),
        },
    )]);
    let tree_id = seed.write_tree(RepoPath::root(), &tree).await.unwrap();
    let (commit_id, _) = seed
        .write_commit(
            Commit {
                parents: vec![CommitId::from_bytes(
                    &jj_server_common::ROOT_COMMIT_ID_BYTES,
                )],
                predecessors: Vec::new(),
                root_tree: jj_lib::merge::Merge::resolved(tree_id.clone()),
                conflict_labels: jj_lib::merge::Merge::resolved(String::new()),
                change_id: ChangeId::from_bytes(&[0x88; jj_server_common::CHANGE_ID_LENGTH]),
                description: "fs iso\n".to_string(),
                author: Signature {
                    name: "Alice".to_string(),
                    email: "alice@example.com".to_string(),
                    timestamp: Timestamp {
                        timestamp: MillisSinceEpoch(1_700_000_000_000),
                        tz_offset: 0,
                    },
                },
                committer: Signature {
                    name: "Alice".to_string(),
                    email: "alice@example.com".to_string(),
                    timestamp: Timestamp {
                        timestamp: MillisSinceEpoch(1_700_000_000_000),
                        tz_offset: 0,
                    },
                },
                secure_sig: None,
            },
            None,
        )
        .await
        .unwrap();

    // 1) Even with `with_detached_cached_read_deadline(true)`, `read_file` and `read_symlink`
    // keep `detached_cached_read_deadline = false` so active RPC deadlines & metrics propagate.
    let detached_backend = ServerBackend::with_project(
        store.clone(),
        "fs-iso-repo".to_string(),
        "fs-iso-proj".to_string(),
    )
    .with_detached_cached_read_deadline(true);
    let metrics = crate::metrics::ServerMetrics::new();
    let dl = std::time::Instant::now() + std::time::Duration::from_secs(30);

    meta.reset_counters();
    let mut reader = crate::resilience::with_rpc_context(
        Some(dl),
        Some(metrics.clone()),
        detached_backend.read_file(
            RepoPath::from_internal_string("inline.txt").unwrap(),
            &inline_fid,
        ),
    )
    .await
    .unwrap();
    let mut got = Vec::new();
    reader.read_to_end(&mut got).await.unwrap();
    assert_eq!(got, b"inline-ok");
    assert_eq!(*meta.observed_deadlines.lock().unwrap(), vec![Some(dl)]);
    assert_eq!(*meta.observed_metrics_present.lock().unwrap(), vec![true]);

    meta.reset_counters();
    let target = crate::resilience::with_rpc_context(
        Some(dl),
        Some(metrics.clone()),
        detached_backend.read_symlink(RepoPath::from_internal_string("sym").unwrap(), &sym_id),
    )
    .await
    .unwrap();
    assert_eq!(target, "dir/target.txt");
    assert_eq!(*meta.observed_deadlines.lock().unwrap(), vec![Some(dl)]);
    assert_eq!(*meta.observed_metrics_present.lock().unwrap(), vec![true]);

    // 2) Object-store HTTP/range-stream opening runs OUTSIDE the metadata-read semaphore and
    // DB pool: pausing `GatedBlobStore::get_blob_range_stream` leaves both `file_read_slots`
    // (capacity 1) and the 1-permit DB pool completely free for concurrent metadata reads.
    let file_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let sym_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let tree_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let commit_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let split_backend = ServerBackend::with_project(
        store.clone(),
        "fs-iso-repo".to_string(),
        "fs-iso-proj".to_string(),
    )
    .with_file_read_slots(file_slots.clone())
    .with_symlink_read_slots(sym_slots.clone())
    .with_tree_read_slots(tree_slots.clone())
    .with_commit_read_slots(commit_slots.clone());

    meta.reset_counters();
    blobs.stream_open_gate.arm();
    let stream_entered = blobs.stream_open_gate.entered.notified();
    tokio::pin!(stream_entered);
    stream_entered.as_mut().enable();
    let mut ext_fut = Box::pin(split_backend.read_file(
        RepoPath::from_internal_string("ext.txt").unwrap(),
        &external_fid,
    ));
    tokio::select! {
        biased;
        () = &mut stream_entered => {}
        res = &mut ext_fut => panic!(
            "external read_file must pause in BlobStore, got err={:?}",
            res.err()
        ),
    }
    assert_eq!(
        file_slots.available_permits(),
        1,
        "BlobStore I/O must not hold file_read_slots"
    );
    assert_eq!(
        meta.pool_available_permits(),
        1,
        "BlobStore I/O must not hold a DB pool connection"
    );
    // Another `read_file` (inline), `read_symlink`, `read_tree`, and `read_commit` all succeed
    // while `ext_fut` is stalled in object-store streaming.
    let mut inline_r = split_backend
        .read_file(
            RepoPath::from_internal_string("inline.txt").unwrap(),
            &inline_fid,
        )
        .await
        .unwrap();
    let mut inline_got = Vec::new();
    inline_r.read_to_end(&mut inline_got).await.unwrap();
    assert_eq!(inline_got, b"inline-ok");
    assert_eq!(
        split_backend
            .read_symlink(RepoPath::from_internal_string("sym").unwrap(), &sym_id)
            .await
            .unwrap(),
        "dir/target.txt"
    );
    split_backend
        .read_tree(RepoPath::root(), &tree_id)
        .await
        .unwrap();
    split_backend.read_commit(&commit_id).await.unwrap();

    blobs.stream_open_gate.release();
    let mut ext_r = ext_fut.await.unwrap();
    let mut ext_got = Vec::new();
    ext_r.read_to_end(&mut ext_got).await.unwrap();
    assert_eq!(ext_got, external_payload);

    // 3) Dropping started `read_file` and `read_symlink` mid-metadata-read completes cleanly with
    // zero drops, and separate semaphores never starve each other or tree/commit reads.
    let meta2 = Arc::new(PooledMetadataStore::new(2, std::time::Duration::ZERO));
    let store2 = Arc::new(CompositeStore::with_config(
        meta2.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            inline_blob_threshold: 16,
            validate_dependencies: false,
            ..Default::default()
        },
    ));
    store2
        .register_repo_in_project("fs-iso2-repo", Some("fs-iso2-proj"), None)
        .await
        .unwrap();
    let seed2 = ServerBackend::with_project(
        store2.clone(),
        "fs-iso2-repo".to_string(),
        "fs-iso2-proj".to_string(),
    );
    let f2 = seed2
        .write_file(
            RepoPath::from_internal_string("f.txt").unwrap(),
            &mut b"hello".as_slice(),
        )
        .await
        .unwrap();
    let s2 = seed2
        .write_symlink(RepoPath::from_internal_string("s").unwrap(), "dest")
        .await
        .unwrap();
    let t2 = seed2
        .write_tree(
            RepoPath::root(),
            &Tree::from_sorted_entries(vec![(
                RepoPathComponentBuf::new("f.txt".to_string()).unwrap(),
                TreeValue::File {
                    id: f2.clone(),
                    executable: false,
                    copy_id: CopyId::placeholder(),
                },
            )]),
        )
        .await
        .unwrap();

    let fs_file_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let fs_sym_slots = Arc::new(tokio::sync::Semaphore::new(1));
    let iso2 = ServerBackend::with_project(
        store2.clone(),
        "fs-iso2-repo".to_string(),
        "fs-iso2-proj".to_string(),
    )
    .with_file_read_slots(fs_file_slots.clone())
    .with_symlink_read_slots(fs_sym_slots.clone());

    meta2.reset_counters();
    meta2.blob_gate.arm();
    {
        let entered = meta2.blob_gate.entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let mut fut =
            Box::pin(iso2.read_file(RepoPath::from_internal_string("f.txt").unwrap(), &f2));
        tokio::select! {
            biased;
            () = &mut entered => {}
            res = &mut fut => panic!(
                "gated read_file must pause at blob_gate, got err={:?}",
                res.err()
            ),
        }
        assert_eq!(fs_file_slots.available_permits(), 0);
        // Saturating `file_read_slots` never starves `read_symlink` or `read_tree`.
        assert_eq!(
            iso2.read_symlink(RepoPath::from_internal_string("s").unwrap(), &s2)
                .await
                .unwrap(),
            "dest"
        );
        iso2.read_tree(RepoPath::root(), &t2).await.unwrap();
        // Queue and drop a second `read_file` waiting on `file_read_slots`.
        {
            let mut queued =
                Box::pin(iso2.read_file(RepoPath::from_internal_string("f.txt").unwrap(), &f2));
            tokio::select! {
                biased;
                res = &mut queued => panic!(
                    "queued read_file must wait on file_read_slots, got err={:?}",
                    res.err()
                ),
                () = tokio::task::yield_now() => {}
            }
        }
    }
    meta2.blob_gate.release();
    meta2.wait_for_reads_settled().await;
    assert_eq!(meta2.started_blob_reads(), 1);
    assert_eq!(meta2.completed_blob_reads(), 1);
    assert_eq!(meta2.dropped_in_flight_blob_reads(), 0);
    assert_eq!(fs_file_slots.available_permits(), 1);

    meta2.reset_counters();
    meta2.symlink_gate.arm();
    {
        let entered = meta2.symlink_gate.entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let mut fut =
            Box::pin(iso2.read_symlink(RepoPath::from_internal_string("s").unwrap(), &s2));
        tokio::select! {
            biased;
            () = &mut entered => {}
            res = &mut fut => panic!("gated read_symlink must pause at symlink_gate, got {res:?}"),
        }
        assert_eq!(fs_sym_slots.available_permits(), 0);
        // Saturating `symlink_read_slots` never starves `read_file` or `read_tree`.
        let _ = iso2
            .read_file(RepoPath::from_internal_string("f.txt").unwrap(), &f2)
            .await
            .unwrap();
        iso2.read_tree(RepoPath::root(), &t2).await.unwrap();
    }
    meta2.symlink_gate.release();
    meta2.wait_for_reads_settled().await;
    assert_eq!(meta2.started_symlink_reads(), 1);
    assert_eq!(meta2.completed_symlink_reads(), 1);
    assert_eq!(meta2.dropped_in_flight_symlink_reads(), 0);
    assert_eq!(fs_sym_slots.available_permits(), 1);

    // 4) Active RPC deadline -> DeadlineExceeded, panic -> Backend + panics_total, permits freed.
    meta2.blob_gate.arm();
    let short_dl = std::time::Instant::now() + std::time::Duration::from_millis(50);
    let file_dl_err = crate::resilience::with_rpc_deadline(
        Some(short_dl),
        iso2.read_file(RepoPath::from_internal_string("f.txt").unwrap(), &f2),
    )
    .await
    .err()
    .expect("stalled read_file must fail on RPC deadline");
    assert!(
        matches!(
            file_dl_err,
            BackendError::Other(ref s)
                if matches!(s.downcast_ref::<StoreError>(), Some(StoreError::DeadlineExceeded(_)))
        ),
        "expected DeadlineExceeded for stalled read_file, got {file_dl_err:?}"
    );
    meta2.blob_gate.release();
    meta2.wait_for_reads_settled().await;
    assert_eq!(fs_file_slots.available_permits(), 1);

    meta2.symlink_gate.arm();
    let short_dl = std::time::Instant::now() + std::time::Duration::from_millis(50);
    let sym_dl_err = crate::resilience::with_rpc_deadline(
        Some(short_dl),
        iso2.read_symlink(RepoPath::from_internal_string("s").unwrap(), &s2),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            sym_dl_err,
            BackendError::Other(ref s)
                if matches!(s.downcast_ref::<StoreError>(), Some(StoreError::DeadlineExceeded(_)))
        ),
        "expected DeadlineExceeded for stalled read_symlink, got {sym_dl_err:?}"
    );
    meta2.symlink_gate.release();
    meta2.wait_for_reads_settled().await;
    assert_eq!(fs_sym_slots.available_permits(), 1);

    *meta2.panic_on_blob_id.lock().unwrap() = Some(f2.as_bytes().to_vec());
    let file_panic_err = crate::resilience::with_rpc_context(
        None,
        Some(metrics.clone()),
        iso2.read_file(RepoPath::from_internal_string("f.txt").unwrap(), &f2),
    )
    .await
    .err()
    .expect("panicking read_file must return error");
    *meta2.panic_on_blob_id.lock().unwrap() = None;
    assert!(matches!(
        file_panic_err,
        BackendError::Other(ref s)
            if matches!(s.downcast_ref::<StoreError>(), Some(StoreError::Backend(_)))
    ));
    assert_eq!(fs_file_slots.available_permits(), 1);

    *meta2.panic_on_symlink_id.lock().unwrap() = Some(s2.as_bytes().to_vec());
    let sym_panic_err = crate::resilience::with_rpc_context(
        None,
        Some(metrics.clone()),
        iso2.read_symlink(RepoPath::from_internal_string("s").unwrap(), &s2),
    )
    .await
    .unwrap_err();
    *meta2.panic_on_symlink_id.lock().unwrap() = None;
    assert!(matches!(
        sym_panic_err,
        BackendError::Other(ref s)
            if matches!(s.downcast_ref::<StoreError>(), Some(StoreError::Backend(_)))
    ));
    assert_eq!(fs_sym_slots.available_permits(), 1);
    assert_eq!(metrics.snapshot().panics_total, 2);

    // 5) Missing file / missing symlink preserve `BackendError::ObjectNotFound`, and NUL-byte
    // symlink target preserves `StoreError::Corruption`.
    let missing_fid = FileId::from_bytes(&[0xfe; jj_server_common::FILE_ID_LENGTH]);
    assert!(matches!(
        iso2.read_file(RepoPath::root(), &missing_fid).await,
        Err(BackendError::ObjectNotFound { .. })
    ));
    let missing_sid = SymlinkId::from_bytes(&[0xfd; jj_server_common::SYMLINK_ID_LENGTH]);
    assert!(matches!(
        iso2.read_symlink(RepoPath::root(), &missing_sid).await,
        Err(BackendError::ObjectNotFound { .. })
    ));
    let corrupt_sid = [0xfc; jj_server_common::SYMLINK_ID_LENGTH];
    meta2
        .put_symlink("fs-iso2-proj", &corrupt_sid, "bad\0sym")
        .await
        .unwrap();
    let corrupt_err = iso2
        .read_symlink(RepoPath::root(), &SymlinkId::from_bytes(&corrupt_sid))
        .await
        .unwrap_err();
    assert!(matches!(
        corrupt_err,
        BackendError::Other(ref s)
            if matches!(s.downcast_ref::<StoreError>(), Some(StoreError::Corruption(_)))
    ));

    // 6) Non-Tokio inline fallback for `read_symlink` and empty `read_file`.
    let sync_backend =
        ServerBackend::with_project(store, "fs-iso-repo".to_string(), "fs-iso-proj".to_string());
    let sync_sym = sym_id.clone();
    let sync_empty = empty_fid.clone();
    let (got_sym, got_empty) = std::thread::spawn(move || {
        futures::executor::block_on(async {
            let sym = sync_backend
                .read_symlink(RepoPath::from_internal_string("sym").unwrap(), &sync_sym)
                .await
                .unwrap();
            let mut r = sync_backend
                .read_file(
                    RepoPath::from_internal_string("empty.txt").unwrap(),
                    &sync_empty,
                )
                .await
                .unwrap();
            let mut buf = Vec::new();
            r.read_to_end(&mut buf).await.unwrap();
            (sym, buf)
        })
    })
    .join()
    .unwrap();
    assert_eq!(got_sym, "dir/target.txt");
    assert!(got_empty.is_empty());
}

#[test]
fn test_walk_budget_clamp_and_charge_saturation() {
    let op = OpWalkBudget::new(10);
    assert_eq!(op.remaining(), 10);
    assert!(op.charge_reads(0).is_ok());
    assert!(op.charge_reads(4).is_ok());
    assert_eq!(op.remaining(), 6);
    assert!(op.charge_reads(6).is_ok());
    assert_eq!(op.remaining(), 0);
    assert!(op.charge_reads(0).is_ok());
    assert_eq!(
        op.charge_reads(1).unwrap_err(),
        OpWalkCapExceeded { limit: 10 }
    );
    assert_eq!(op.remaining(), 0);
    assert_eq!(
        op.charge_reads(usize::MAX).unwrap_err(),
        OpWalkCapExceeded { limit: 10 }
    );
    assert_eq!(op.reads(), usize::MAX);

    let outer = IndexWalkBudget::new(IndexWalkLimits {
        max_walk_commits: 50,
        max_total_walk_visits: 20,
        max_prefix_lookups: 5,
        max_latest_count: 50,
        max_has_size_count: 40,
        max_fork_merge_point_inputs: 30,
    });
    assert!(outer.charge_total_visits(12).is_ok());
    assert!(outer.charge_prefix_lookups(3).is_ok());
    assert_eq!(outer.remaining_total_visits(), 8);
    assert_eq!(outer.remaining_prefix_lookups(), 2);

    let clamped = outer.clamp_child_limits(IndexWalkLimits {
        max_walk_commits: 100,
        max_total_walk_visits: 100,
        max_prefix_lookups: 100,
        max_latest_count: 100,
        max_has_size_count: 100,
        max_fork_merge_point_inputs: 100,
    });
    assert_eq!(
        clamped,
        IndexWalkLimits {
            max_walk_commits: 50,
            max_total_walk_visits: 8,
            max_prefix_lookups: 2,
            max_latest_count: 50,
            max_has_size_count: 40,
            max_fork_merge_point_inputs: 30,
        }
    );

    // When ceiling is tighter than outer remaining headroom, ceiling wins on every field.
    let ceiling_tighter = outer.clamp_child_limits(IndexWalkLimits {
        max_walk_commits: 10,
        max_total_walk_visits: 4,
        max_prefix_lookups: 1,
        max_latest_count: 10,
        max_has_size_count: 9,
        max_fork_merge_point_inputs: 8,
    });
    assert_eq!(
        ceiling_tighter,
        IndexWalkLimits {
            max_walk_commits: 10,
            max_total_walk_visits: 4,
            max_prefix_lookups: 1,
            max_latest_count: 10,
            max_has_size_count: 9,
            max_fork_merge_point_inputs: 8,
        }
    );

    // Charging a child that overflows visits still charges its prefix lookups without short-circuiting.
    let child = IndexWalkBudget::new(clamped);
    for _ in 0..8 {
        child.record_aggregate_visit().unwrap();
    }
    assert!(child.record_aggregate_visit().is_err());
    child.record_prefix_lookup().unwrap();
    let visit_err = outer.charge_from(&child).unwrap_err();
    assert_eq!(visit_err, IndexWalkBudgetExceeded::commit_visits(20));
    assert_eq!(
        visit_err.to_string(),
        "commit ancestry walk exceeded budget of 20 commits"
    );
    assert_eq!(outer.total_visits(), 21);
    assert_eq!(outer.prefix_lookups(), 4);
    assert_eq!(outer.remaining_total_visits(), 0);
    assert_eq!(outer.remaining_prefix_lookups(), 1);
    let prefix_err = outer.charge_prefix_lookups(usize::MAX).unwrap_err();
    assert_eq!(prefix_err, IndexWalkBudgetExceeded::prefix_lookups(5));
    assert_eq!(
        prefix_err.to_string(),
        "commit prefix lookup exceeded budget of 5 lookups"
    );
    assert_eq!(outer.prefix_lookups(), usize::MAX);
}

/// Asserts `err` wraps the access denial a read-only adapter returns.
fn assert_write_refused(
    what: &str,
    inner: Option<&(dyn std::error::Error + Send + Sync + 'static)>,
) {
    let denied = inner.and_then(|e| e.downcast_ref::<StoreError>());
    assert!(
        matches!(denied, Some(StoreError::AccessDenied(_))),
        "{what}: {inner:?}"
    );
}

fn backend_inner(err: &BackendError) -> Option<&(dyn std::error::Error + Send + Sync + 'static)> {
    match err {
        BackendError::Other(e) => Some(e.as_ref()),
        _ => None,
    }
}

fn op_store_inner(err: &OpStoreError) -> Option<&(dyn std::error::Error + Send + Sync + 'static)> {
    match err {
        OpStoreError::Other(e) => Some(e.as_ref()),
        _ => None,
    }
}

#[tokio::test]
async fn a_full_read_overlay_drops_the_oldest_object_and_says_so() {
    let store = Arc::new(CompositeStore::in_memory());
    store
        .register_repo_in_project("ro-repo", Some("ro-proj"), None)
        .await
        .unwrap();
    let backend = ServerBackend::with_project(store, "ro-repo".into(), "ro-proj".into())
        .refusing_writes(true);
    // Two of these fit in the 64 MiB bound; the third pushes the first out.
    let mut ids = Vec::new();
    for byte in *b"abc" {
        let contents = vec![byte; 30 * 1024 * 1024];
        ids.push(
            backend
                .write_file(RepoPath::root(), &mut contents.as_slice())
                .await
                .unwrap(),
        );
    }
    for id in &ids[1..] {
        assert!(
            backend.read_file(RepoPath::root(), id).await.is_ok(),
            "the newest objects stay"
        );
    }
    let missing = |res: jj_lib::backend::BackendResult<_>| match res {
        Ok(_) => panic!("the object should be missing"),
        Err(e) => e,
    };
    let dropped = missing(backend.read_file(RepoPath::root(), &ids[0]).await);
    assert!(
        matches!(&dropped, jj_lib::backend::BackendError::Other(e)
            if matches!(e.downcast_ref(), Some(StoreError::ReadTooLarge(_)))),
        "{dropped:?}"
    );
    // The caller is told why, not only that something ran out.
    let reason = backend_inner(&dropped).and_then(|e| e.downcast_ref::<StoreError>());
    let status = tonic::Status::from(reason.unwrap().clone());
    assert_eq!(status.code(), tonic::Code::ResourceExhausted);
    assert!(
        status.message().contains("this merge is too large"),
        "{status}"
    );
    // An object that never was in memory is still reported as missing.
    let unknown = jj_lib::backend::FileId::new(vec![7; 20]);
    let unknown = missing(backend.read_file(RepoPath::root(), &unknown).await);
    assert!(
        matches!(
            unknown,
            jj_lib::backend::BackendError::ObjectNotFound { .. }
        ),
        "{unknown:?}"
    );
}

fn read_too_large(err: &jj_lib::backend::BackendError) -> Option<&str> {
    match backend_inner(err)?.downcast_ref::<StoreError>()? {
        StoreError::ReadTooLarge(reason) => Some(reason),
        _ => None,
    }
}

/// The merged file of a clean merge is stored with the merge commit, so a read that merges it
/// again works whatever its size. A merge resolved by hand has no such file in the store.
#[tokio::test]
async fn a_merged_file_over_the_bound_is_read_from_the_store() {
    let store = Arc::new(CompositeStore::in_memory());
    store
        .register_repo_in_project("ro-repo", Some("ro-proj"), None)
        .await
        .unwrap();
    let backend = || ServerBackend::with_project(store.clone(), "ro-repo".into(), "ro-proj".into());
    let reader = backend().refusing_writes(true);
    let contents = vec![b'm'; 65 * 1024 * 1024];
    let refused = reader
        .write_file(RepoPath::root(), &mut contents.as_slice())
        .await
        .unwrap_err();
    assert!(
        read_too_large(&refused).is_some_and(|reason| reason.contains("larger than")),
        "{refused:?}"
    );

    let stored = backend()
        .write_file(RepoPath::root(), &mut contents.as_slice())
        .await
        .unwrap();
    let id = reader
        .write_file(RepoPath::root(), &mut contents.as_slice())
        .await
        .unwrap();
    assert_eq!(id, stored);
    let mut read = Vec::new();
    let mut file = reader.read_file(RepoPath::root(), &id).await.unwrap();
    futures::AsyncReadExt::read_to_end(&mut file, &mut read)
        .await
        .unwrap();
    assert!(read == contents, "the file reads back whole");
}

/// All reads together keep a bounded amount: one that finds no room fails, says that it is
/// worth trying again, and has room once another read ends. Objects the store holds need none.
#[tokio::test]
async fn read_overlays_share_one_budget() {
    let store = Arc::new(CompositeStore::in_memory());
    store
        .register_repo_in_project("ro-repo", Some("ro-proj"), None)
        .await
        .unwrap();
    let budget = Arc::new(crate::jj_lib_adapters::backend::OverlayBudget::new(1000));
    let writable = ServerBackend::with_project(store.clone(), "ro-repo".into(), "ro-proj".into());
    let reader = || {
        ServerBackend::with_project(store.clone(), "ro-repo".into(), "ro-proj".into())
            .with_overlay_budget(Arc::clone(&budget))
            .refusing_writes(true)
    };
    let write = async |backend: &ServerBackend, byte: u8, len: usize| {
        backend
            .write_file(RepoPath::root(), &mut vec![byte; len].as_slice())
            .await
    };
    let (first, second) = (reader(), reader());
    write(&first, b'a', 800).await.unwrap();
    let refused = write(&second, b'b', 300).await.unwrap_err();
    assert!(
        read_too_large(&refused).is_some_and(|reason| reason.contains("try again later")),
        "{refused:?}"
    );

    // What the store holds needs no room: files, symlinks and trees.
    let stored = write(&writable, b'b', 300).await.unwrap();
    assert_eq!(write(&second, b'b', 300).await.unwrap(), stored);
    let target = "t".repeat(300);
    assert!(
        second
            .write_symlink(RepoPath::root(), &target)
            .await
            .is_err()
    );
    let link = writable
        .write_symlink(RepoPath::root(), &target)
        .await
        .unwrap();
    assert_eq!(
        second
            .write_symlink(RepoPath::root(), &target)
            .await
            .unwrap(),
        link
    );
    let entry = (
        jj_lib::repo_path::RepoPathComponentBuf::new("link").unwrap(),
        jj_lib::backend::TreeValue::Symlink(link),
    );
    let tree = jj_lib::backend::Tree::from_sorted_entries(vec![entry]);
    assert!(second.write_tree(RepoPath::root(), &tree).await.is_err());
    let tree_id = writable.write_tree(RepoPath::root(), &tree).await.unwrap();
    assert_eq!(
        second.write_tree(RepoPath::root(), &tree).await.unwrap(),
        tree_id
    );

    // A read that needs room drops its own objects first, and says why one is gone.
    let small = write(&second, b'c', 150).await.unwrap();
    write(&second, b'd', 180).await.unwrap();
    let Err(gone) = second.read_file(RepoPath::root(), &small).await else {
        panic!("the older object should be gone");
    };
    assert!(
        read_too_large(&gone).is_some_and(|reason| reason.contains("try again later")),
        "{gone:?}"
    );

    drop(first);
    write(&second, b'e', 800).await.unwrap();
}

#[tokio::test]
async fn an_object_written_again_is_dropped_last() {
    let store = Arc::new(CompositeStore::in_memory());
    store
        .register_repo_in_project("ro-repo", Some("ro-proj"), None)
        .await
        .unwrap();
    let backend = ServerBackend::with_project(store, "ro-repo".into(), "ro-proj".into())
        .refusing_writes(true);
    let write = async |byte: u8, mib: usize| {
        let contents = vec![byte; mib * 1024 * 1024];
        backend
            .write_file(RepoPath::root(), &mut contents.as_slice())
            .await
            .unwrap()
    };
    // An earlier merge wrote x and c. A later one writes x again, then y, which needs room:
    // c goes, and both objects of the later merge stay.
    let x = write(b'x', 20).await;
    let c = write(b'c', 30).await;
    assert_eq!(write(b'x', 20).await, x);
    let y = write(b'y', 20).await;
    for id in [&x, &y] {
        assert!(backend.read_file(RepoPath::root(), id).await.is_ok());
    }
    assert!(backend.read_file(RepoPath::root(), &c).await.is_err());
}

/// [`an_object_written_again_is_dropped_last`] for trees and symlinks: written again after the
/// oldest file, they outlive it when room is needed.
#[tokio::test]
async fn trees_and_symlinks_written_again_are_dropped_last() {
    let store = Arc::new(CompositeStore::in_memory());
    store
        .register_repo_in_project("ro-repo", Some("ro-proj"), None)
        .await
        .unwrap();
    let backend = ServerBackend::with_project(store, "ro-repo".into(), "ro-proj".into())
        .refusing_writes(true);
    let root = RepoPath::root();
    let link = async || backend.write_symlink(root, "target").await.unwrap();
    let tree = async || {
        let entries = vec![(
            jj_lib::repo_path::RepoPathComponentBuf::new("f".to_string()).unwrap(),
            jj_lib::backend::TreeValue::Symlink(jj_lib::backend::SymlinkId::from_bytes(&[7; 20])),
        )];
        let tree = jj_lib::backend::Tree::from_sorted_entries(entries);
        backend.write_tree(root, &tree).await.unwrap()
    };
    let file = async |byte: u8| {
        let contents = vec![byte; 40 * 1024 * 1024];
        let mut contents = contents.as_slice();
        backend.write_file(root, &mut contents).await.unwrap()
    };
    let (link_id, tree_id) = (link().await, tree().await);
    let old_file = file(b'a').await;
    assert_eq!(
        (link().await, tree().await),
        (link_id.clone(), tree_id.clone())
    );
    file(b'b').await;
    assert!(backend.read_file(root, &old_file).await.is_err());
    assert!(backend.read_symlink(root, &link_id).await.is_ok());
    assert!(backend.read_tree(root, &tree_id).await.is_ok());
}

#[tokio::test]
async fn a_backend_refusing_writes_refuses_commits_and_keeps_objects_in_memory() {
    use jj_lib::backend::{CopyHistory, CopyId, Tree, TreeValue};
    use jj_lib::repo_path::{RepoPathBuf, RepoPathComponentBuf};

    let store = Arc::new(CompositeStore::in_memory());
    store
        .register_repo_in_project("ro-repo", Some("ro-proj"), None)
        .await
        .unwrap();
    let writable = ServerBackend::with_project(store.clone(), "ro-repo".into(), "ro-proj".into());
    let file_id = writable
        .write_file(RepoPath::root(), &mut b"seed".as_slice())
        .await
        .unwrap();
    let backend = ServerBackend::with_project(store.clone(), "ro-repo".into(), "ro-proj".into())
        .refusing_writes(true);
    // The same commit written to a separate store gives the ID a refused commit write would
    // have stored under, so the test can check that nothing reached `store`.
    let probe_store = Arc::new(CompositeStore::in_memory());
    probe_store
        .register_repo_in_project("ro-repo", Some("ro-proj"), None)
        .await
        .unwrap();
    let probe = ServerBackend::with_project(probe_store, "ro-repo".into(), "ro-proj".into());

    // Files, symlinks and trees that jj-lib writes while reading (merging parent trees) are
    // served back from memory under their content-addressed IDs and never reach the store.
    let new_file = backend
        .write_file(RepoPath::root(), &mut b"new".as_slice())
        .await
        .unwrap();
    let mut read_back = Vec::new();
    futures::AsyncReadExt::read_to_end(
        &mut backend
            .read_file(RepoPath::root(), &new_file)
            .await
            .unwrap(),
        &mut read_back,
    )
    .await
    .unwrap();
    assert_eq!(read_back, b"new");
    assert_eq!(
        new_file,
        writable
            .write_file(RepoPath::root(), &mut b"new".as_slice())
            .await
            .unwrap(),
        "the in-memory ID is the store's ID"
    );
    let symlink = backend
        .write_symlink(RepoPath::root(), "target")
        .await
        .unwrap();
    assert_eq!(
        backend
            .read_symlink(RepoPath::root(), &symlink)
            .await
            .unwrap(),
        "target"
    );
    assert!(
        store
            .get_symlink("ro-proj", symlink.as_bytes())
            .await
            .is_err(),
        "a read-only backend stored a symlink"
    );
    let err = backend
        .write_copy(&CopyHistory {
            current_path: RepoPathBuf::from_internal_string("a").unwrap(),
            parents: Vec::new(),
            salt: Vec::new(),
        })
        .await
        .unwrap_err();
    assert_write_refused("write_copy", backend_inner(&err));
    let tree = Tree::from_sorted_entries(vec![(
        RepoPathComponentBuf::new("a.txt".to_string()).unwrap(),
        TreeValue::File {
            id: file_id,
            executable: false,
            copy_id: CopyId::placeholder(),
        },
    )]);
    let tree_id = backend.write_tree(RepoPath::root(), &tree).await.unwrap();
    assert_eq!(
        backend.read_tree(RepoPath::root(), &tree_id).await.unwrap(),
        tree
    );
    assert!(
        store.get_tree("ro-proj", tree_id.as_bytes()).await.is_err(),
        "a read-only backend stored a tree"
    );
    // Another backend never sees this one's objects.
    let other = ServerBackend::with_project(store.clone(), "ro-repo".into(), "ro-proj".into())
        .refusing_writes(true);
    assert!(other.read_tree(RepoPath::root(), &tree_id).await.is_err());
    let signature = Signature {
        name: "Alice".to_string(),
        email: "alice@example.com".to_string(),
        timestamp: Timestamp {
            timestamp: MillisSinceEpoch(1_700_000_000_000),
            tz_offset: 0,
        },
    };
    let commit = Commit {
        parents: vec![CommitId::from_bytes(
            &jj_server_common::ROOT_COMMIT_ID_BYTES,
        )],
        predecessors: Vec::new(),
        root_tree: jj_lib::merge::Merge::resolved(TreeId::from_bytes(
            &jj_server_common::EMPTY_TREE_ID_BYTES,
        )),
        conflict_labels: jj_lib::merge::Merge::resolved(String::new()),
        change_id: ChangeId::from_bytes(&[0x44; jj_server_common::CHANGE_ID_LENGTH]),
        description: "refused".to_string(),
        author: signature.clone(),
        committer: signature,
        secure_sig: None,
    };
    let err = backend
        .write_commit(commit.clone(), None)
        .await
        .unwrap_err();
    assert_write_refused("write_commit", backend_inner(&err));
    let (refused_commit, _) = probe.write_commit(commit, None).await.unwrap();
    assert!(
        writable.read_commit(&refused_commit).await.is_err(),
        "a refused commit write must store nothing"
    );

    // The refusal is the only difference: the same backend still reads.
    backend
        .read_tree(
            RepoPath::root(),
            &TreeId::from_bytes(&jj_server_common::EMPTY_TREE_ID_BYTES),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn an_op_store_refusing_writes_refuses_operations_and_views() {
    let store = Arc::new(CompositeStore::in_memory());
    store
        .register_repo_in_project("ro-op-repo", Some("ro-op-proj"), None)
        .await
        .unwrap();
    let op_store =
        ServerOpStore::with_project_id(store.clone(), "ro-op-repo".into(), "ro-op-proj".into())
            .refusing_writes(true);
    let root_op = op_store
        .read_operation(op_store.root_operation_id())
        .await
        .unwrap();
    let root_view = op_store.read_view(&root_op.view_id).await.unwrap();
    let err = op_store.write_view(&root_view).await.unwrap_err();
    assert_write_refused("write_view", op_store_inner(&err));
    let err = op_store.write_operation(&root_op).await.unwrap_err();
    assert_write_refused("write_operation", op_store_inner(&err));

    // A new operation, refused, is not stored: the ID a separate store gives it does not read
    // back from this one. (A new view would need new commits; the view refusal above is the
    // same check before the same store call.)
    let mut new_op = root_op.clone();
    new_op.metadata.description = "refused operation".to_string();
    let err = op_store.write_operation(&new_op).await.unwrap_err();
    assert_write_refused("write_operation (new)", op_store_inner(&err));
    let probe_store = Arc::new(CompositeStore::in_memory());
    probe_store
        .register_repo_in_project("ro-op-repo", Some("ro-op-proj"), None)
        .await
        .unwrap();
    let probe =
        ServerOpStore::with_project_id(probe_store, "ro-op-repo".into(), "ro-op-proj".into());
    let new_op_id = probe.write_operation(&new_op).await.unwrap();
    let reader =
        ServerOpStore::with_project_id(store.clone(), "ro-op-repo".into(), "ro-op-proj".into());
    assert!(
        reader.read_operation(&new_op_id).await.is_err(),
        "a refused operation write must store nothing"
    );
}

#[test]
fn test_bounded_cache_true_lru_eviction_and_update_promotion() {
    let mut cache: BoundedCache<&str, usize> = BoundedCache::with_capacity(3);
    assert_eq!(cache.capacity(), 3);
    assert_eq!(cache.len(), 0);

    cache.insert("a", 1);
    cache.insert("b", 2);
    cache.insert("c", 3);
    assert_eq!(cache.len(), 3);

    // Touching the oldest key ("a") promotes it to MRU, so inserting "d" evicts "b" (not "a",
    // which FIFO would have evicted).
    assert_eq!(cache.get(&"a"), Some(&1));
    cache.insert("d", 4);
    assert_eq!(cache.len(), 3);
    assert_eq!(cache.get(&"b"), None);
    assert_eq!(cache.get(&"a"), Some(&1));
    assert_eq!(cache.get(&"c"), Some(&3));
    assert_eq!(cache.get(&"d"), Some(&4));

    // Order from LRU -> MRU is now: a, c, d. Updating "a" in place replaces its value AND
    // promotes it to MRU, so inserting "e" evicts "c" while keeping updated "a".
    cache.insert("a", 10);
    cache.insert("e", 5);
    assert_eq!(cache.len(), 3);
    assert_eq!(cache.get(&"c"), None);
    assert_eq!(cache.get(&"a"), Some(&10));
    assert_eq!(cache.get(&"d"), Some(&4));
    assert_eq!(cache.get(&"e"), Some(&5));

    // Removing a present key returns its value and frees a slot so the next insert does not evict
    // the remaining entries.
    assert_eq!(cache.remove(&"d"), Some(4));
    assert_eq!(cache.remove(&"d"), None);
    assert_eq!(cache.len(), 2);
    cache.insert("f", 6);
    assert_eq!(cache.len(), 3);
    assert_eq!(cache.get(&"a"), Some(&10));
    assert_eq!(cache.get(&"e"), Some(&5));
    assert_eq!(cache.get(&"f"), Some(&6));
}

#[test]
fn test_bounded_cache_zero_capacity_is_noop() {
    let mut cache: BoundedCache<&str, usize> = BoundedCache::with_capacity(0);
    assert_eq!(cache.capacity(), 0);
    assert_eq!(cache.len(), 0);
    assert!(!cache.is_allocated());

    cache.insert("a", 1);
    assert_eq!(cache.len(), 0);
    assert!(!cache.is_allocated());
    assert_eq!(cache.get(&"a"), None);
}

#[test]
fn test_bounded_cache_defers_allocation_until_first_insert() {
    let mut cache: BoundedCache<u64, u64> = BoundedCache::with_capacity(65_536);
    assert_eq!(cache.capacity(), 65_536);
    assert_eq!(cache.len(), 0);
    assert!(
        !cache.is_allocated(),
        "BoundedCache must not eagerly allocate an LruCache before first insert"
    );
    assert_eq!(cache.get(&1), None);
    assert!(
        !cache.is_allocated(),
        "read misses must not allocate the backing LruCache"
    );

    cache.insert(1, 99);
    assert!(cache.is_allocated());
    assert_eq!(cache.len(), 1);
    assert_eq!(cache.get(&1), Some(&99));

    // Constructing and inserting into a usize::MAX-capped cache would panic with capacity overflow
    // if `LruCache::new(cap)` were used eagerly instead of `LruCache::unbounded()` + `resize(cap)`.
    let mut huge: BoundedCache<u64, u64> = BoundedCache::with_capacity(usize::MAX);
    assert_eq!(huge.capacity(), usize::MAX);
    assert!(!huge.is_allocated());
    huge.insert(42, 7);
    assert!(huge.is_allocated());
    assert_eq!(huge.len(), 1);
    assert_eq!(huge.get(&42), Some(&7));
}
