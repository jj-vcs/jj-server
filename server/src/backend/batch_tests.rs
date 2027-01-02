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

use std::collections::HashMap;
use std::sync::Arc;

use jj_server_common::backend::backend_service_server::BackendService;
use jj_server_common::backend::*;
use jj_server_common::op_store::{Operation, OperationMetadata, View};
use tokio_stream::StreamExt as _;
use tonic::Request;

use super::JjServerBackendService;
use crate::auth::{ACTOR_SUB_EXTERNAL_ID_KEY, ACTOR_UID_EXTERNAL_ID_KEY, CallerKind, TestIdentity};
use crate::hash_utils::{compute_git_tree_hash, try_compute_git_blob_hash};
use crate::metrics::ServerMetrics;
use crate::reconcile_op_heads::{ReconcileKillSwitch, ReconcileRepoMode};
use crate::store::{
    BlobStore, CompositeStore, MemoryBlobStore, MemoryMetadataStore, SqliteMetadataStore,
    StoreError, StoreResult,
};

fn test_commit(
    change_id_byte: u8,
    parents: Vec<Vec<u8>>,
    root_tree_id: Vec<u8>,
    description: &str,
) -> Commit {
    Commit {
        commit_id: Vec::new(),
        change_id: vec![change_id_byte; jj_server_common::CHANGE_ID_LENGTH],
        parent_commit_ids: parents,
        root_tree_id: vec![root_tree_id],
        description: description.to_string(),
        author: Some(Signature {
            name: "Alice".to_string(),
            email: "alice@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_700_000_000_000,
                tz_offset: 0,
            }),
        }),
        committer: Some(Signature {
            name: "Alice".to_string(),
            email: "alice@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_700_000_000_000,
                tz_offset: 0,
            }),
        }),
        predecessors: Vec::new(),
        conflict_labels: Vec::new(),
        secure_sig: None,
        raw_git_commit: Vec::new(),
        external_ids: HashMap::new(),
    }
}

fn file_entry(name: &str, id: Vec<u8>, executable: bool) -> TreeEntry {
    TreeEntry {
        name: name.to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(File {
                id,
                executable,
                copy_id: Vec::new(),
                size_bytes: None,
            })),
        }),
        ..Default::default()
    }
}

fn tree_entry(name: &str, id: Vec<u8>) -> TreeEntry {
    TreeEntry {
        name: name.to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::TreeId(id)),
        }),
        ..Default::default()
    }
}

fn symlink_entry(name: &str, id: Vec<u8>) -> TreeEntry {
    TreeEntry {
        name: name.to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::SymlinkId(id)),
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn write_files_persists_deduplicates_and_enforces_validation_and_limits() {
    let store = Arc::new(CompositeStore::in_memory());
    let svc = JjServerBackendService::new(store.clone());

    // Unregistered project fails closed even on an empty batch.
    let err = svc
        .write_files(Request::new(WriteFilesRequest {
            project_id: "missing-proj".to_string(),
            files: Vec::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);

    svc.register_project(Request::new(RegisterProjectRequest {
        project_id: Some("proj-wf".to_string()),
        name: None,
    }))
    .await
    .unwrap();

    // Empty batch on registered project returns OK with empty file_ids.
    let empty_resp = svc
        .write_files(Request::new(WriteFilesRequest {
            project_id: "proj-wf".to_string(),
            files: Vec::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(empty_resp.file_ids.is_empty());

    // Multi-file upload with duplicate payloads returns 1:1 positional IDs and readable blobs.
    let expected_a = try_compute_git_blob_hash(b"alpha").unwrap();
    let expected_b = try_compute_git_blob_hash(b"beta").unwrap();
    let resp = svc
        .write_files(Request::new(WriteFilesRequest {
            project_id: "proj-wf".to_string(),
            files: vec![
                WriteFileItem {
                    content: b"alpha".to_vec(),
                    path: "src/a.txt".to_string(),
                    expected_file_id: Some(expected_a.clone()),
                },
                WriteFileItem {
                    content: b"beta".to_vec(),
                    path: "src/b.txt".to_string(),
                    expected_file_id: None,
                },
                WriteFileItem {
                    content: b"alpha".to_vec(),
                    path: "src/a_copy.txt".to_string(),
                    expected_file_id: Some(expected_a.clone()),
                },
            ],
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        resp.file_ids,
        vec![expected_a.clone(), expected_b.clone(), expected_a.clone()]
    );

    let mut stream = svc
        .read_file(Request::new(ReadFileRequest {
            project_id: "proj-wf".to_string(),
            file_id: expected_b,
            offset: 0,
            max_bytes: 0,
            path: "src/b.txt".to_string(),
        }))
        .await
        .unwrap()
        .into_inner();
    let mut got = Vec::new();
    while let Some(chunk) = stream.next().await {
        got.extend_from_slice(&chunk.unwrap().chunk);
    }
    assert_eq!(got, b"beta");

    // Digest mismatch rejects upfront without writing earlier items.
    let never_written = try_compute_git_blob_hash(b"never-written").unwrap();
    let err = svc
        .write_files(Request::new(WriteFilesRequest {
            project_id: "proj-wf".to_string(),
            files: vec![
                WriteFileItem {
                    content: b"never-written".to_vec(),
                    path: "ok.txt".to_string(),
                    expected_file_id: None,
                },
                WriteFileItem {
                    content: b"bad".to_vec(),
                    path: "bad.txt".to_string(),
                    expected_file_id: Some(vec![0x99; jj_server_common::FILE_ID_LENGTH]),
                },
            ],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(
        store
            .get_file_range("proj-wf", &never_written, 0, None)
            .await
            .is_err(),
        "upfront validation failure must not persist earlier items"
    );

    // Malformed path rejected with INVALID_ARGUMENT.
    let err = svc
        .write_files(Request::new(WriteFilesRequest {
            project_id: "proj-wf".to_string(),
            files: vec![WriteFileItem {
                content: b"x".to_vec(),
                path: "../escape".to_string(),
                expected_file_id: None,
            }],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    // Count limit rejected with INVALID_ARGUMENT.
    let too_many: Vec<WriteFileItem> = (0..=jj_server_common::MAX_WRITE_FILES_COUNT)
        .map(|_| WriteFileItem {
            content: Vec::new(),
            path: String::new(),
            expected_file_id: None,
        })
        .collect();
    let err = svc
        .write_files(Request::new(WriteFilesRequest {
            project_id: "proj-wf".to_string(),
            files: too_many,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    // Byte limit rejected with RESOURCE_EXHAUSTED.
    let err = svc
        .write_files(Request::new(WriteFilesRequest {
            project_id: "proj-wf".to_string(),
            files: vec![WriteFileItem {
                content: vec![0u8; jj_server_common::MAX_BATCH_FILE_BYTES + 1],
                path: "huge.bin".to_string(),
                expected_file_id: None,
            }],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);
}

#[tokio::test]
async fn batch_write_topologically_orders_trees_commits_and_publishes_atomically() {
    let tmp = tempfile::tempdir().unwrap();
    let sqlite_meta = Arc::new(
        SqliteMetadataStore::open(&tmp.path().join("batch.db")).expect("open sqlite store"),
    );
    let store = Arc::new(CompositeStore::new(
        sqlite_meta,
        Arc::new(MemoryBlobStore::new()),
    ));
    let svc = JjServerBackendService::new(store.clone());

    svc.register_repository(Request::new(RegisterRepositoryRequest {
        project_id: "proj-bw".to_string(),
        repo_id: Some("repo-bw".to_string()),
        name: None,
        hash_algorithm: HashAlgorithm::Sha1 as i32,
    }))
    .await
    .unwrap();

    let file_bytes = b"hello batch world".to_vec();
    let file_id = try_compute_git_blob_hash(&file_bytes).unwrap();
    let sym_target = "../target.txt".to_string();
    let sym_id = try_compute_git_blob_hash(sym_target.as_bytes()).unwrap();

    let sub_entries = vec![
        file_entry("hello.txt", file_id.clone(), false),
        symlink_entry("link", sym_id.clone()),
    ];
    let sub_tree_id = compute_git_tree_hash(&sub_entries).unwrap();
    let root_entries = vec![tree_entry("dir", sub_tree_id.clone())];
    let root_tree_id = compute_git_tree_hash(&root_entries).unwrap();

    let c1 = test_commit(
        0x11,
        vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id.clone(),
        "first commit",
    );
    let c1_id = crate::hash_utils::compute_git_commit_hash(&c1).unwrap();
    let mut c2 = test_commit(
        0x22,
        vec![c1_id.clone()],
        root_tree_id.clone(),
        "second commit",
    );
    // Client-supplied actor-sub must be stripped and replaced with verified identity.
    c2.external_ids
        .insert(ACTOR_SUB_EXTERNAL_ID_KEY.to_string(), b"spoofed".to_vec());
    let c2_id = crate::hash_utils::compute_git_commit_hash(&c2).unwrap();

    let mut wc_commit_ids = HashMap::new();
    wc_commit_ids.insert("default".to_string(), c2_id.clone());
    let view = View {
        head_ids: vec![c2_id.clone()],
        wc_commit_ids,
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };
    let op = Operation {
        view_id: Vec::new(),
        parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        metadata: Some(OperationMetadata {
            start_time_millis: 1_700_000_000_000,
            end_time_millis: 1_700_000_000_100,
            description: "batch commit".to_string(),
            is_snapshot: false,
            workspace_name: Some("default".to_string()),
            hostname: "host".to_string(),
            username: "alice".to_string(),
            attributes: HashMap::new(),
        }),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };

    // Intentionally supply parent tree before child tree and child commit before parent commit.
    let mut req = Request::new(BatchWriteRequest {
        project_id: "proj-bw".to_string(),
        files: vec![WriteFileItem {
            content: file_bytes,
            path: "dir/hello.txt".to_string(),
            expected_file_id: Some(file_id.clone()),
        }],
        symlinks: vec![BatchSymlinkItem {
            target: sym_target,
            path: "dir/link".to_string(),
            expected_symlink_id: Some(sym_id.clone()),
        }],
        trees: vec![
            BatchTreeItem {
                path: String::new(),
                entries: root_entries,
                expected_tree_id: Some(root_tree_id.clone()),
            },
            BatchTreeItem {
                path: "dir".to_string(),
                entries: sub_entries,
                expected_tree_id: Some(sub_tree_id.clone()),
            },
        ],
        commits: vec![
            BatchCommitItem { commit: Some(c2) },
            BatchCommitItem { commit: Some(c1) },
        ],
        publish: Some(BatchPublishOperation {
            repo_id: "repo-bw".to_string(),
            view: Some(view),
            operation: Some(op),
            old_op_head_ids: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        }),
    });
    req.extensions_mut().insert(
        TestIdentity {
            kind: CallerKind::OidcUser,
            subject: "verified-user".to_string(),
            actor_uid: Some("uid-42".to_string()),
            actor_name: None,
            atespace: None,
            is_worker_for_actor: false,
            ..TestIdentity::default()
        }
        .build(),
    );

    let resp = svc.batch_write(req).await.unwrap().into_inner();
    assert_eq!(resp.file_ids, vec![file_id]);
    assert_eq!(resp.symlink_ids, vec![sym_id]);
    assert_eq!(resp.tree_ids, vec![root_tree_id, sub_tree_id]);
    assert_eq!(resp.commit_ids, vec![c2_id.clone(), c1_id]);

    let pub_resp = resp.publish.expect("publish response should be populated");
    assert_eq!(
        pub_resp.current_op_head_ids,
        vec![pub_resp.operation_id.clone()]
    );

    // Stored commit must carry server-verified actor attribution, not spoofed client input.
    let stored_c2 = store.get_commit("proj-bw", &c2_id).await.unwrap();
    assert_eq!(
        stored_c2
            .external_ids
            .get(ACTOR_SUB_EXTERNAL_ID_KEY)
            .map(Vec::as_slice),
        Some(b"verified-user".as_slice())
    );
    assert_eq!(
        stored_c2
            .external_ids
            .get(ACTOR_UID_EXTERNAL_ID_KEY)
            .map(Vec::as_slice),
        Some(b"uid-42".as_slice())
    );

    // Active op heads reflect the published operation.
    let heads = store.get_op_heads("repo-bw").await.unwrap();
    assert_eq!(heads, vec![pub_resp.operation_id]);
}

#[tokio::test]
async fn batch_write_publish_rejects_old_op_heads_unrelated_to_the_new_operation() {
    let store = Arc::new(CompositeStore::in_memory());
    let svc = JjServerBackendService::new(store.clone());
    svc.register_repository(Request::new(RegisterRepositoryRequest {
        project_id: "proj-r".to_string(),
        repo_id: Some("repo-r".to_string()),
        name: None,
        hash_algorithm: HashAlgorithm::Sha1 as i32,
    }))
    .await
    .unwrap();
    let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let view = View {
        head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };
    // Client A already published W then X (heads = [X]); their views differ from Y's.
    let mut ids = Vec::new();
    for (n, parent) in [(1u8, root_op.clone()), (2, vec![1u8; 16])] {
        let view_id = vec![0xd0 + n; 16];
        store.put_view("repo-r", &view_id, &view).await.unwrap();
        let id = vec![n; 16];
        store
            .put_operation(
                "repo-r",
                &id,
                &Operation {
                    view_id,
                    parents: vec![parent],
                    metadata: None,
                    commit_predecessors: Vec::new(),
                    commit_predecessors_set: true,
                },
            )
            .await
            .unwrap();
        ids.push(id);
    }
    let (w, x) = (ids[0].clone(), ids[1].clone());
    store
        .update_op_heads("repo-r", &[root_op], &w)
        .await
        .unwrap();
    store
        .update_op_heads("repo-r", std::slice::from_ref(&w), &x)
        .await
        .unwrap();

    let batch = |old: Vec<Vec<u8>>| BatchWriteRequest {
        project_id: "proj-r".to_string(),
        files: Vec::new(),
        symlinks: Vec::new(),
        trees: Vec::new(),
        commits: Vec::new(),
        publish: Some(BatchPublishOperation {
            repo_id: "repo-r".to_string(),
            view: Some(view.clone()),
            operation: Some(Operation {
                view_id: Vec::new(),
                parents: vec![w.clone()],
                metadata: Some(OperationMetadata::default()),
                commit_predecessors: Vec::new(),
                commit_predecessors_set: true,
            }),
            old_op_head_ids: old,
        }),
    };
    // Client B (based on W) also lists X: refused, heads unchanged.
    let err = svc
        .batch_write(Request::new(batch(vec![w.clone(), x.clone()])))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert_eq!(store.get_op_heads("repo-r").await.unwrap(), vec![x.clone()]);
    // Listing only its parent diverges instead.
    let resp = svc
        .batch_write(Request::new(batch(vec![w.clone()])))
        .await
        .unwrap()
        .into_inner();
    let y = resp.publish.unwrap().operation_id;
    assert_eq!(store.get_op_heads("repo-r").await.unwrap(), vec![x, y]);
}

#[tokio::test]
async fn batch_write_enforces_write_before_publish_cycles_binding_and_quarantine() {
    let store = Arc::new(CompositeStore::in_memory());
    let kill_switch = ReconcileKillSwitch::new();
    let svc =
        JjServerBackendService::new(store.clone()).with_reconcile_kill_switch(kill_switch.clone());

    svc.register_repository(Request::new(RegisterRepositoryRequest {
        project_id: "proj-a".to_string(),
        repo_id: Some("repo-a".to_string()),
        name: None,
        hash_algorithm: HashAlgorithm::Sha1 as i32,
    }))
    .await
    .unwrap();
    svc.register_repository(Request::new(RegisterRepositoryRequest {
        project_id: "proj-b".to_string(),
        repo_id: Some("repo-b".to_string()),
        name: None,
        hash_algorithm: HashAlgorithm::Sha1 as i32,
    }))
    .await
    .unwrap();

    // 1. Missing dependency on a commit fails with FAILED_PRECONDITION and never publishes OpHeads.
    let missing_tree = vec![0xaa; jj_server_common::TREE_ID_LENGTH];
    let bad_commit = test_commit(
        0x33,
        vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        missing_tree,
        "missing tree",
    );
    let bad_commit_id = crate::hash_utils::compute_git_commit_hash(&bad_commit).unwrap();
    let view = View {
        head_ids: vec![bad_commit_id.clone()],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };
    let op = Operation {
        view_id: Vec::new(),
        parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        metadata: Some(OperationMetadata::default()),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };
    let err = svc
        .batch_write(Request::new(BatchWriteRequest {
            project_id: "proj-a".to_string(),
            files: Vec::new(),
            symlinks: Vec::new(),
            trees: Vec::new(),
            commits: vec![BatchCommitItem {
                commit: Some(bad_commit),
            }],
            publish: Some(BatchPublishOperation {
                repo_id: "repo-a".to_string(),
                view: Some(view.clone()),
                operation: Some(op.clone()),
                old_op_head_ids: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        store.get_op_heads("repo-a").await.unwrap(),
        vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        "failed BatchWrite must never advance OpHeads"
    );

    // 2. Repo-to-project binding mismatch fails with FAILED_PRECONDITION before writing any file.
    let probe_file_id = try_compute_git_blob_hash(b"binding-probe").unwrap();
    let err = svc
        .batch_write(Request::new(BatchWriteRequest {
            project_id: "proj-a".to_string(),
            files: vec![WriteFileItem {
                content: b"binding-probe".to_vec(),
                path: "probe.txt".to_string(),
                expected_file_id: None,
            }],
            symlinks: Vec::new(),
            trees: Vec::new(),
            commits: Vec::new(),
            publish: Some(BatchPublishOperation {
                repo_id: "repo-b".to_string(),
                view: Some(view.clone()),
                operation: Some(op.clone()),
                old_op_head_ids: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert!(
        store
            .get_file_range("proj-a", &probe_file_id, 0, None)
            .await
            .is_err(),
        "repo-to-project mismatch must fail before persisting any files"
    );

    // 3. Quarantine kill switch rejects BatchWrite with publish before writing any files.
    kill_switch
        .set_mode("repo-a", ReconcileRepoMode::Quarantine)
        .unwrap();
    let q_file_id = try_compute_git_blob_hash(b"quarantine-probe").unwrap();
    let err = svc
        .batch_write(Request::new(BatchWriteRequest {
            project_id: "proj-a".to_string(),
            files: vec![WriteFileItem {
                content: b"quarantine-probe".to_vec(),
                path: "q.txt".to_string(),
                expected_file_id: None,
            }],
            symlinks: Vec::new(),
            trees: Vec::new(),
            commits: Vec::new(),
            publish: Some(BatchPublishOperation {
                repo_id: "repo-a".to_string(),
                view: Some(view),
                operation: Some(op),
                old_op_head_ids: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert!(
        store
            .get_file_range("proj-a", &q_file_id, 0, None)
            .await
            .is_err(),
        "quarantined repo must reject BatchWrite before writing files"
    );

    // 4. Exceeding MAX_BATCH_OBJECTS fails upfront with INVALID_ARGUMENT.
    let too_many_files: Vec<WriteFileItem> = (0..=jj_server_common::MAX_BATCH_OBJECTS)
        .map(|_| WriteFileItem {
            content: Vec::new(),
            path: String::new(),
            expected_file_id: None,
        })
        .collect();
    let err = svc
        .batch_write(Request::new(BatchWriteRequest {
            project_id: "proj-a".to_string(),
            files: too_many_files,
            symlinks: Vec::new(),
            trees: Vec::new(),
            commits: Vec::new(),
            publish: None,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    // 5. BatchWrite accepts 1,001 small files (above WriteFiles's 1,000 cap, within MAX_BATCH_OBJECTS).
    let over_1000_files: Vec<WriteFileItem> = (0..1_001usize)
        .map(|i| WriteFileItem {
            content: format!("f{i}").into_bytes(),
            path: format!("f{i}.txt"),
            expected_file_id: None,
        })
        .collect();
    let ok_resp = svc
        .batch_write(Request::new(BatchWriteRequest {
            project_id: "proj-a".to_string(),
            files: over_1000_files,
            symlinks: Vec::new(),
            trees: Vec::new(),
            commits: Vec::new(),
            publish: None,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(ok_resp.file_ids.len(), 1_001);

    // 6. Symlink target containing NUL byte fails upfront with INVALID_ARGUMENT without
    //    persisting valid sibling symlinks.
    let valid_sym_id = try_compute_git_blob_hash(b"../valid-sibling").unwrap();
    let err = svc
        .batch_write(Request::new(BatchWriteRequest {
            project_id: "proj-a".to_string(),
            files: Vec::new(),
            symlinks: vec![
                BatchSymlinkItem {
                    target: "../valid-sibling".to_string(),
                    path: "valid_link".to_string(),
                    expected_symlink_id: None,
                },
                BatchSymlinkItem {
                    target: "bad\0target".to_string(),
                    path: "bad_link".to_string(),
                    expected_symlink_id: None,
                },
            ],
            trees: Vec::new(),
            commits: Vec::new(),
            publish: None,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(
        store.get_symlink("proj-a", &valid_sym_id).await.is_err(),
        "NUL symlink rejection must happen before persisting sibling symlinks"
    );
}

#[test]
fn topological_waves_rejects_self_loops_and_multi_node_cycles() {
    let self_loop = super::batch::topological_waves(
        vec![(vec![1u8], vec![vec![1u8]])],
        |(id, _)| id.as_slice(),
        |(_, deps)| deps.clone(),
        "cycle",
    );
    assert_eq!(self_loop.unwrap_err().code(), tonic::Code::InvalidArgument);

    let two_cycle = super::batch::topological_waves(
        vec![(vec![1u8], vec![vec![2u8]]), (vec![2u8], vec![vec![1u8]])],
        |(id, _)| id.as_slice(),
        |(_, deps)| deps.clone(),
        "cycle",
    );
    assert_eq!(two_cycle.unwrap_err().code(), tonic::Code::InvalidArgument);
}

struct CappedBlobStore {
    inner: MemoryBlobStore,
    max_blob_bytes: u64,
}

#[async_trait::async_trait]
impl BlobStore for CappedBlobStore {
    fn location_id(&self) -> &str {
        self.inner.location_id()
    }

    fn max_blob_size_bytes(&self) -> Option<u64> {
        Some(self.max_blob_bytes)
    }

    async fn put_blob(&self, blob_id: &[u8], data: bytes::Bytes) -> StoreResult<()> {
        self.inner.put_blob(blob_id, data).await
    }

    async fn get_blob(&self, blob_id: &[u8]) -> StoreResult<Option<bytes::Bytes>> {
        self.inner.get_blob(blob_id).await
    }

    async fn has_blob(&self, blob_id: &[u8]) -> StoreResult<bool> {
        self.inner.has_blob(blob_id).await
    }
}

#[tokio::test]
async fn batch_write_enforces_shared_inline_symlink_and_max_blob_size_limits() {
    let store = Arc::new(CompositeStore::in_memory());
    let svc = JjServerBackendService::new(store.clone());

    svc.register_project(Request::new(RegisterProjectRequest {
        project_id: Some("proj-lim".to_string()),
        name: None,
    }))
    .await
    .unwrap();

    // 1. Symlink payload alone exceeding MAX_BATCH_FILE_BYTES fails upfront with RESOURCE_EXHAUSTED.
    let small_file_id = try_compute_git_blob_hash(b"kept-out").unwrap();
    let err = svc
        .batch_write(Request::new(BatchWriteRequest {
            project_id: "proj-lim".to_string(),
            files: vec![WriteFileItem {
                content: b"kept-out".to_vec(),
                path: "small.txt".to_string(),
                expected_file_id: None,
            }],
            symlinks: vec![BatchSymlinkItem {
                target: "s".repeat(jj_server_common::MAX_BATCH_FILE_BYTES + 1),
                path: "huge-link".to_string(),
                expected_symlink_id: None,
            }],
            trees: Vec::new(),
            commits: Vec::new(),
            publish: None,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);
    assert!(
        store
            .get_file_range("proj-lim", &small_file_id, 0, None)
            .await
            .is_err(),
        "oversized symlink batch must fail before writing files"
    );

    // 2. Combined file + symlink payload exceeding MAX_BATCH_FILE_BYTES fails upfront even when
    //    each individually fits within MAX_BATCH_FILE_BYTES.
    let half_plus = jj_server_common::MAX_BATCH_FILE_BYTES / 2 + 1;
    let half_file = vec![b'a'; half_plus];
    let half_file_id = try_compute_git_blob_hash(&half_file).unwrap();
    let half_sym = "b".repeat(half_plus);
    let half_sym_id = try_compute_git_blob_hash(half_sym.as_bytes()).unwrap();
    let err = svc
        .batch_write(Request::new(BatchWriteRequest {
            project_id: "proj-lim".to_string(),
            files: vec![WriteFileItem {
                content: half_file,
                path: "half.bin".to_string(),
                expected_file_id: None,
            }],
            symlinks: vec![BatchSymlinkItem {
                target: half_sym,
                path: "half-link".to_string(),
                expected_symlink_id: None,
            }],
            trees: Vec::new(),
            commits: Vec::new(),
            publish: None,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);
    assert!(
        store
            .get_file_range("proj-lim", &half_file_id, 0, None)
            .await
            .is_err(),
        "combined file+symlink overflow must fail before persisting files"
    );
    assert!(
        store.get_symlink("proj-lim", &half_sym_id).await.is_err(),
        "combined file+symlink overflow must fail before persisting symlinks"
    );

    // 3. Per-file store max_blob_size_bytes() < MAX_BATCH_FILE_BYTES rejects upfront in both
    //    WriteFiles and BatchWrite without persisting earlier items.
    let capped_store = Arc::new(CompositeStore::new(
        Arc::new(MemoryMetadataStore::new()),
        Arc::new(CappedBlobStore {
            inner: MemoryBlobStore::new(),
            max_blob_bytes: 64,
        }),
    ));
    let capped_svc = JjServerBackendService::new(capped_store.clone());
    capped_svc
        .register_project(Request::new(RegisterProjectRequest {
            project_id: Some("proj-cap".to_string()),
            name: None,
        }))
        .await
        .unwrap();

    let ok_bytes = b"under-cap".to_vec();
    let ok_id = try_compute_git_blob_hash(&ok_bytes).unwrap();
    let err = capped_svc
        .write_files(Request::new(WriteFilesRequest {
            project_id: "proj-cap".to_string(),
            files: vec![
                WriteFileItem {
                    content: ok_bytes.clone(),
                    path: "ok.txt".to_string(),
                    expected_file_id: None,
                },
                WriteFileItem {
                    content: vec![b'x'; 65],
                    path: "over.bin".to_string(),
                    expected_file_id: None,
                },
            ],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);
    assert!(
        capped_store
            .get_file_range("proj-cap", &ok_id, 0, None)
            .await
            .is_err(),
        "per-blob cap rejection in WriteFiles must happen before persisting earlier items"
    );

    let err = capped_svc
        .batch_write(Request::new(BatchWriteRequest {
            project_id: "proj-cap".to_string(),
            files: vec![
                WriteFileItem {
                    content: ok_bytes,
                    path: "ok.txt".to_string(),
                    expected_file_id: None,
                },
                WriteFileItem {
                    content: vec![b'y'; 65],
                    path: "over.bin".to_string(),
                    expected_file_id: None,
                },
            ],
            symlinks: Vec::new(),
            trees: Vec::new(),
            commits: Vec::new(),
            publish: None,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);
    assert!(
        capped_store
            .get_file_range("proj-cap", &ok_id, 0, None)
            .await
            .is_err(),
        "per-blob cap rejection in BatchWrite must happen before persisting earlier items"
    );
}

#[tokio::test]
async fn batch_write_records_commit_metrics_only_after_commit_batch_persists() {
    let store = Arc::new(CompositeStore::in_memory());
    let metrics = ServerMetrics::new();
    let svc = JjServerBackendService::with_metrics(store.clone(), metrics.clone());

    svc.register_repository(Request::new(RegisterRepositoryRequest {
        project_id: "proj-metrics".to_string(),
        repo_id: Some("repo-metrics".to_string()),
        name: None,
        hash_algorithm: HashAlgorithm::Sha1 as i32,
    }))
    .await
    .unwrap();

    let c_ok = test_commit(
        0x41,
        vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
        "persisted sibling",
    );
    let c_ok_id = crate::hash_utils::compute_git_commit_hash(&c_ok).unwrap();
    let c_bad = test_commit(
        0x42,
        vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        vec![0xee; jj_server_common::TREE_ID_LENGTH],
        "missing tree sibling",
    );

    // 1. Batch commit validation rejects before writing any commit in the batch, so neither
    //    commit persists and total_commits remains 0.
    let err = svc
        .batch_write(Request::new(BatchWriteRequest {
            project_id: "proj-metrics".to_string(),
            files: Vec::new(),
            symlinks: Vec::new(),
            trees: Vec::new(),
            commits: vec![
                BatchCommitItem {
                    commit: Some(c_ok.clone()),
                },
                BatchCommitItem {
                    commit: Some(c_bad),
                },
            ],
            publish: None,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert!(
        !store.has_commit("proj-metrics", &c_ok_id).await.unwrap(),
        "upfront commit batch validation must fail before persisting sibling commits"
    );
    assert_eq!(
        metrics.snapshot().total_commits,
        0,
        "unpersisted commit batch must not increment commit metrics"
    );

    // 2. When Stage 3 commit batch succeeds and Stage 4 publish fails (missing parent op),
    //    the persisted commit is counted in metrics immediately after Stage 3.
    let view = View {
        head_ids: vec![c_ok_id.clone()],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };
    let op_missing_parent = Operation {
        view_id: Vec::new(),
        parents: vec![vec![0xdd; jj_server_common::OPERATION_ID_LENGTH]],
        metadata: Some(OperationMetadata::default()),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };
    let err = svc
        .batch_write(Request::new(BatchWriteRequest {
            project_id: "proj-metrics".to_string(),
            files: Vec::new(),
            symlinks: Vec::new(),
            trees: Vec::new(),
            commits: vec![BatchCommitItem { commit: Some(c_ok) }],
            publish: Some(BatchPublishOperation {
                repo_id: "repo-metrics".to_string(),
                view: Some(view),
                operation: Some(op_missing_parent),
                old_op_head_ids: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert!(
        store.has_commit("proj-metrics", &c_ok_id).await.unwrap(),
        "Stage 3 commit should persist before Stage 4 publish fails"
    );
    assert_eq!(
        metrics.snapshot().total_commits,
        1,
        "persisted Stage 3 commit must be counted in metrics even when Stage 4 fails"
    );
}

#[tokio::test]
async fn batch_write_persists_500_commit_linear_chain_in_reverse_input_order() {
    let tmp = tempfile::tempdir().unwrap();
    let sqlite_meta = Arc::new(
        SqliteMetadataStore::open(&tmp.path().join("chain.db")).expect("open sqlite store"),
    );
    let store = Arc::new(CompositeStore::new(
        sqlite_meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    ));
    let metrics = ServerMetrics::new();
    let svc = JjServerBackendService::with_metrics(store.clone(), metrics.clone());

    svc.register_project(Request::new(RegisterProjectRequest {
        project_id: Some("proj-chain".to_string()),
        name: None,
    }))
    .await
    .unwrap();

    let mut commits = Vec::with_capacity(500);
    let mut expected_ids: Vec<Vec<u8>> = Vec::with_capacity(500);
    for i in 0usize..500 {
        let parent = if i == 0 {
            jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()
        } else {
            expected_ids[i - 1].clone()
        };
        let commit = test_commit(
            (i % 251) as u8,
            vec![parent],
            jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
            &format!("linear commit {i}"),
        );
        let cid = crate::hash_utils::compute_git_commit_hash(&commit).unwrap();
        expected_ids.push(cid);
        commits.push(commit);
    }

    // Supply commits in reverse (child-first) order to exercise topological flattening +
    // multi-row batch generation assignment.
    let items: Vec<BatchCommitItem> = commits
        .iter()
        .rev()
        .cloned()
        .map(|c| BatchCommitItem { commit: Some(c) })
        .collect();
    let resp = svc
        .batch_write(Request::new(BatchWriteRequest {
            project_id: "proj-chain".to_string(),
            files: Vec::new(),
            symlinks: Vec::new(),
            trees: Vec::new(),
            commits: items.clone(),
            publish: None,
        }))
        .await
        .unwrap()
        .into_inner();
    let expected_rev: Vec<Vec<u8>> = expected_ids.iter().rev().cloned().collect();
    assert_eq!(resp.commit_ids, expected_rev);
    assert_eq!(metrics.snapshot().total_commits, 500);

    let gens = crate::store::MetadataStore::get_commit_generations(
        sqlite_meta.as_ref(),
        "proj-chain",
        &expected_ids,
    )
    .await
    .unwrap();
    for (i, cid) in expected_ids.iter().enumerate() {
        assert_eq!(gens.get(cid.as_slice()).copied(), Some((i as u64) + 1));
    }

    // Repeat BatchWrite is idempotent.
    let replay = svc
        .batch_write(Request::new(BatchWriteRequest {
            project_id: "proj-chain".to_string(),
            files: Vec::new(),
            symlinks: Vec::new(),
            trees: Vec::new(),
            commits: items,
            publish: None,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(replay.commit_ids, expected_rev);
}

#[tokio::test]
async fn write_files_and_batch_write_resolve_project_once_and_batch_metadata_calls() {
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::auth::{AuthorizedStoreFactory, ProjectAccessPolicy};
    use crate::store::{BlobRecord, CommitId, MetadataStore, OpId};

    #[derive(Default)]
    struct BatchCallCounts {
        is_project_registered: AtomicUsize,
        put_blob_record: AtomicUsize,
        put_blob_records_batch: AtomicUsize,
        put_symlink: AtomicUsize,
        put_symlinks_batch: AtomicUsize,
        put_tree: AtomicUsize,
        put_trees_batch: AtomicUsize,
        put_commit: AtomicUsize,
        put_commits_batch: AtomicUsize,
    }

    struct CountingMeta {
        inner: MemoryMetadataStore,
        counts: Arc<BatchCallCounts>,
    }

    #[async_trait::async_trait]
    impl MetadataStore for CountingMeta {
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
            self.counts
                .is_project_registered
                .fetch_add(1, Ordering::Relaxed);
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
        async fn get_commit_generations(
            &self,
            project_id: &str,
            commit_ids: &[Vec<u8>],
        ) -> StoreResult<HashMap<Vec<u8>, u64>> {
            self.inner
                .get_commit_generations(project_id, commit_ids)
                .await
        }
        async fn put_commit(
            &self,
            project_id: &str,
            commit_id: &[u8],
            commit: &Commit,
            generation: u64,
        ) -> StoreResult<()> {
            self.counts.put_commit.fetch_add(1, Ordering::Relaxed);
            self.inner
                .put_commit(project_id, commit_id, commit, generation)
                .await
        }
        async fn put_commits_batch(
            &self,
            project_id: &str,
            commits: &[(&[u8], &Commit, u64)],
        ) -> StoreResult<()> {
            self.counts
                .put_commits_batch
                .fetch_add(1, Ordering::Relaxed);
            self.inner.put_commits_batch(project_id, commits).await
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
            self.counts.put_tree.fetch_add(1, Ordering::Relaxed);
            self.inner.put_tree(project_id, tree_id, entries).await
        }
        async fn put_trees_batch(
            &self,
            project_id: &str,
            trees: &[(&[u8], &[TreeEntry])],
        ) -> StoreResult<()> {
            self.counts.put_trees_batch.fetch_add(1, Ordering::Relaxed);
            self.inner.put_trees_batch(project_id, trees).await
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
            self.counts.put_symlink.fetch_add(1, Ordering::Relaxed);
            self.inner.put_symlink(project_id, symlink_id, target).await
        }
        async fn put_symlinks_batch(
            &self,
            project_id: &str,
            symlinks: &[(&[u8], &str)],
        ) -> StoreResult<()> {
            self.counts
                .put_symlinks_batch
                .fetch_add(1, Ordering::Relaxed);
            self.inner.put_symlinks_batch(project_id, symlinks).await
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
            self.counts.put_blob_record.fetch_add(1, Ordering::Relaxed);
            self.inner.put_blob_record(project_id, record).await
        }
        async fn put_blob_records_batch(
            &self,
            project_id: &str,
            records: &[BlobRecord],
        ) -> StoreResult<()> {
            self.counts
                .put_blob_records_batch
                .fetch_add(1, Ordering::Relaxed);
            self.inner.put_blob_records_batch(project_id, records).await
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
        ) -> StoreResult<Vec<OpId>> {
            self.inner.update_op_heads(repo_id, old_ids, new_id).await
        }
        async fn update_op_heads_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            old_head_ids: &[Vec<u8>],
            new_head_id: &[u8],
            require_op_exists: bool,
        ) -> StoreResult<Vec<OpId>> {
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
        ) -> StoreResult<Vec<OpId>> {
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
        ) -> StoreResult<Vec<OpId>> {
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
        ) -> StoreResult<Option<jj_server_common::workspace::WorkspaceState>> {
            self.inner.get_workspace(repo_id, workspace_name).await
        }
        async fn get_repo_project_and_workspace(
            &self,
            repo_id: &str,
            workspace_name: &str,
        ) -> StoreResult<Option<(String, Option<jj_server_common::workspace::WorkspaceState>)>>
        {
            self.inner
                .get_repo_project_and_workspace(repo_id, workspace_name)
                .await
        }
        async fn put_workspace_cas(
            &self,
            workspace: &jj_server_common::workspace::WorkspaceState,
            expected_operation_id: Option<&[u8]>,
        ) -> StoreResult<()> {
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
        async fn list_workspaces(
            &self,
            repo_id: &str,
        ) -> StoreResult<Vec<jj_server_common::workspace::WorkspaceState>> {
            self.inner.list_workspaces(repo_id).await
        }
        async fn list_workspaces_page_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            after_workspace_name: Option<&str>,
            limit: usize,
            max_bytes: Option<usize>,
        ) -> StoreResult<(Vec<jj_server_common::workspace::WorkspaceState>, bool)> {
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

    let counts = Arc::new(BatchCallCounts::default());
    let meta = Arc::new(CountingMeta {
        inner: MemoryMetadataStore::new(),
        counts: Arc::clone(&counts),
    });
    let store = Arc::new(CompositeStore::new(meta, Arc::new(MemoryBlobStore::new())));
    let policy =
        Arc::new(ProjectAccessPolicy::parse("proj-cnt=system:serviceaccount:ns:agent").unwrap());
    let authorizer =
        AuthorizedStoreFactory::new(store.clone()).with_project_access_policy(Some(policy));
    let svc = JjServerBackendService::with_authorized_store(authorizer, ServerMetrics::new());

    store.register_project("proj-cnt", None).await.unwrap();
    let sa_caller = TestIdentity {
        kind: CallerKind::K8sServiceAccount,
        subject: "system:serviceaccount:ns:agent".to_string(),
        actor_uid: Some("sa-uid".to_string()),
        actor_name: None,
        atespace: None,
        is_worker_for_actor: false,
        ..TestIdentity::default()
    }
    .build();

    // WriteFiles with 10 files: 1 `is_project_registered` lookup, 1 `put_blob_records_batch`,
    // 0 single-row `put_blob_record` calls.
    let mut wf_req = Request::new(WriteFilesRequest {
        project_id: "proj-cnt".to_string(),
        files: (0..10usize)
            .map(|i| WriteFileItem {
                content: format!("file-content-{i}").into_bytes(),
                path: format!("f{i}.txt"),
                expected_file_id: None,
            })
            .collect(),
    });
    wf_req.extensions_mut().insert(sa_caller.clone());
    svc.write_files(wf_req).await.unwrap();
    assert_eq!(counts.is_project_registered.load(Ordering::Relaxed), 1);
    assert_eq!(counts.put_blob_records_batch.load(Ordering::Relaxed), 1);
    assert_eq!(counts.put_blob_record.load(Ordering::Relaxed), 0);

    // BatchWrite with 5 files, 3 symlinks, 2 nested trees, 3 chained commits:
    // +1 `is_project_registered` lookup total, +1 batch call per stage, 0 single-row calls.
    let f_bytes: Vec<Vec<u8>> = (0..5)
        .map(|i| format!("bw-file-{i}").into_bytes())
        .collect();
    let f_ids: Vec<Vec<u8>> = f_bytes
        .iter()
        .map(|b| try_compute_git_blob_hash(b).unwrap())
        .collect();
    let s_targets: Vec<String> = (0..3).map(|i| format!("../sym-{i}")).collect();
    let s_ids: Vec<Vec<u8>> = s_targets
        .iter()
        .map(|t| try_compute_git_blob_hash(t.as_bytes()).unwrap())
        .collect();
    let sub_entries = vec![
        file_entry("a.txt", f_ids[0].clone(), false),
        symlink_entry("link", s_ids[0].clone()),
    ];
    let sub_id = compute_git_tree_hash(&sub_entries).unwrap();
    let root_entries = vec![
        file_entry("b.txt", f_ids[1].clone(), false),
        tree_entry("sub", sub_id.clone()),
    ];
    let root_id = compute_git_tree_hash(&root_entries).unwrap();
    let c1 = test_commit(
        0x61,
        vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        root_id.clone(),
        "c1",
    );
    let c1_id = crate::hash_utils::compute_git_commit_hash(&c1).unwrap();
    let c2 = test_commit(0x62, vec![c1_id.clone()], root_id.clone(), "c2");
    let c2_id = crate::hash_utils::compute_git_commit_hash(&c2).unwrap();
    let c3 = test_commit(0x63, vec![c2_id], root_id.clone(), "c3");

    let mut bw_req = Request::new(BatchWriteRequest {
        project_id: "proj-cnt".to_string(),
        files: f_bytes
            .into_iter()
            .enumerate()
            .map(|(i, content)| WriteFileItem {
                content,
                path: format!("bw{i}.txt"),
                expected_file_id: None,
            })
            .collect(),
        symlinks: s_targets
            .into_iter()
            .enumerate()
            .map(|(i, target)| BatchSymlinkItem {
                target,
                path: format!("s{i}"),
                expected_symlink_id: None,
            })
            .collect(),
        trees: vec![
            BatchTreeItem {
                path: String::new(),
                entries: root_entries,
                expected_tree_id: None,
            },
            BatchTreeItem {
                path: "sub".to_string(),
                entries: sub_entries,
                expected_tree_id: None,
            },
        ],
        commits: vec![
            BatchCommitItem { commit: Some(c3) },
            BatchCommitItem { commit: Some(c1) },
            BatchCommitItem { commit: Some(c2) },
        ],
        publish: None,
    });
    bw_req.extensions_mut().insert(sa_caller);
    svc.batch_write(bw_req).await.unwrap();

    assert_eq!(
        counts.is_project_registered.load(Ordering::Relaxed),
        2,
        "WriteFiles (1) + BatchWrite (1) must each resolve project_id exactly once"
    );
    assert_eq!(counts.put_blob_records_batch.load(Ordering::Relaxed), 2);
    assert_eq!(counts.put_symlinks_batch.load(Ordering::Relaxed), 1);
    assert_eq!(counts.put_trees_batch.load(Ordering::Relaxed), 1);
    assert_eq!(counts.put_commits_batch.load(Ordering::Relaxed), 1);
    assert_eq!(counts.put_blob_record.load(Ordering::Relaxed), 0);
    assert_eq!(counts.put_symlink.load(Ordering::Relaxed), 0);
    assert_eq!(counts.put_tree.load(Ordering::Relaxed), 0);
    assert_eq!(counts.put_commit.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn publish_operation_rejects_root_operation_id_before_repo_lookup() {
    let store = CompositeStore::in_memory();
    let view = View::default();
    let op = Operation::default();
    let err = store
        .publish_operation(
            "unregistered-repo",
            &[0x11; jj_server_common::VIEW_ID_LENGTH],
            &view,
            &jj_server_common::ROOT_OPERATION_ID_BYTES,
            &op,
            &[jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, StoreError::InvalidArgument(_)),
        "expected InvalidArgument before repo lookup, got {err:?}"
    );
}

struct QuarantineOnPutBlobStore {
    inner: MemoryBlobStore,
    kill_switch: ReconcileKillSwitch,
    repo_id: String,
}

#[async_trait::async_trait]
impl BlobStore for QuarantineOnPutBlobStore {
    fn location_id(&self) -> &str {
        self.inner.location_id()
    }

    async fn put_blob(&self, blob_id: &[u8], data: bytes::Bytes) -> StoreResult<()> {
        self.inner.put_blob(blob_id, data).await?;
        self.kill_switch
            .set_mode(&self.repo_id, ReconcileRepoMode::Quarantine)
            .unwrap();
        Ok(())
    }

    async fn get_blob(&self, blob_id: &[u8]) -> StoreResult<Option<bytes::Bytes>> {
        self.inner.get_blob(blob_id).await
    }

    async fn has_blob(&self, blob_id: &[u8]) -> StoreResult<bool> {
        self.inner.has_blob(blob_id).await
    }
}

#[tokio::test]
async fn batch_write_rechecks_quarantine_before_stage4_publish() {
    let kill_switch = ReconcileKillSwitch::new();
    let store = Arc::new(CompositeStore::new(
        Arc::new(MemoryMetadataStore::new()),
        Arc::new(QuarantineOnPutBlobStore {
            inner: MemoryBlobStore::new(),
            kill_switch: kill_switch.clone(),
            repo_id: "repo-q".to_string(),
        }),
    ));
    let svc = JjServerBackendService::new(store.clone()).with_reconcile_kill_switch(kill_switch);

    svc.register_repository(Request::new(RegisterRepositoryRequest {
        project_id: "proj-q".to_string(),
        repo_id: Some("repo-q".to_string()),
        name: None,
        hash_algorithm: HashAlgorithm::Sha1 as i32,
    }))
    .await
    .unwrap();

    let view = View {
        head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };
    let op = Operation {
        view_id: Vec::new(),
        parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        metadata: Some(OperationMetadata::default()),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };

    let trigger_id = try_compute_git_blob_hash(b"trigger-quarantine").unwrap();
    let err = svc
        .batch_write(Request::new(BatchWriteRequest {
            project_id: "proj-q".to_string(),
            files: vec![WriteFileItem {
                content: b"trigger-quarantine".to_vec(),
                path: "trigger.txt".to_string(),
                expected_file_id: None,
            }],
            symlinks: Vec::new(),
            trees: Vec::new(),
            commits: Vec::new(),
            publish: Some(BatchPublishOperation {
                repo_id: "repo-q".to_string(),
                view: Some(view),
                operation: Some(op),
                old_op_head_ids: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert!(
        err.message().to_ascii_lowercase().contains("quarantine"),
        "expected quarantine rejection message, got: {}",
        err.message()
    );
    assert!(
        store
            .get_file_range("proj-q", &trigger_id, 0, None)
            .await
            .is_ok(),
        "Stage 1 file upload should have persisted before Stage 4 quarantine recheck"
    );
    assert_eq!(
        store.get_op_heads("repo-q").await.unwrap(),
        vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        "mid-batch quarantine must block Stage 4 publish"
    );
}
